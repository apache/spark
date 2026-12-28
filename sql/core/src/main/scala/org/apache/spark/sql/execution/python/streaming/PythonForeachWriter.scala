/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.execution.python.streaming

import java.io.File
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock

import scala.util.control.NonFatal

import org.apache.spark.{JobArtifactSet, SparkEnv, SparkThrowable, TaskContext}
import org.apache.spark.api.python._
import org.apache.spark.internal.Logging
import org.apache.spark.memory.TaskMemoryManager
import org.apache.spark.sql.ForeachWriter
import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.sql.execution.python.{EvaluatePython, HybridRowQueue, PythonWorkerEnvironment}
import org.apache.spark.sql.execution.streaming.sources.ForeachUserFuncException
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType
import org.apache.spark.util.{NextIterator, Utils}

/**
 * Writes the rows buffered in [[UnsafeRowBuffer]] to the Python worker.
 * Any exceptions encountered will be cached to be read later by the parent thread.
 */
class WriterThread(outputIterator: Iterator[Array[Byte]])
  extends Thread(s"Thread streaming data to the Python worker") {

  @volatile var _exception: Throwable = _

  override def run(): Unit = {
    try {
      // [[PythonForEachWriter]] is a sink and thus the Python worker does not generate any output.
      // The `hasNext()` and `next()` call are an indirect way to ship the input data to the
      // Python worker. Consuming the Python worker's output iterator, as a side-effect, drives the
      // write of the input data to the Python worker through [[org.apache.spark.api.python.
      // BasePythonRunner.ReaderInputStream .writeAdditionalInputToPythonWorker]].
      if (outputIterator.hasNext) {
        outputIterator.next()
      }
    } catch {
      // Cache exceptions seen while evaluating the Python function on the streamed input. The
      // parent thread will throw this crashed exception eventually.
      case NonFatal(e) if !e.isInstanceOf[SparkThrowable] =>
        _exception = ForeachUserFuncException(e)
      case t: Throwable =>
        _exception = t
    }
  }
}

/**
 * The class proceeds as follows:
 *  - Rows streamed through a `process()` call on the
 * [[org.apache.spark.sql.execution.streaming.QueryExecutionThread]] are buffered in the
 * `UnsafeRowBuffer`.
 * - The [[WriterThread]] streams the buffered data to the Python worker.
 * - Once the streaming query ends, [[close()]] is called which signals the buffer to mark the
 * end of streaming input. The streaming query execution thread waits for the [[WriterThread]] to
 * complete and throws any exceptions seen by the [[WriterThread]].
 */
class PythonForeachWriter(func: PythonFunction, schema: StructType)
  extends ForeachWriter[UnsafeRow] {

  private lazy val context = TaskContext.get()
  private lazy val buffer = new PythonForeachWriter.UnsafeRowBuffer(
    context.taskMemoryManager(),
    new File(Utils.getLocalDir(SparkEnv.get.conf)),
    schema.fields.length)
  private lazy val inputRowIterator = buffer.iterator

  // TODO(SPARK-61997): Spark Connect builds this writer on the request thread, under the artifact
  //  state of the session that starts the query, so its Python worker does not see the files of
  //  the stream's session yet.
  private[this] val jobArtifactUUID = JobArtifactSet.getCurrentJobArtifactState.map(_.uuid)

  private lazy val inputByteIterator = {
    EvaluatePython.registerPicklers()
    val objIterator = inputRowIterator.map { row =>
      EvaluatePython.toJava(row, schema, SQLConf.get.pysparkBinaryAsBytes)
    }
    new SerDeUtil.AutoBatchedPickler(objIterator)
  }

  private lazy val pythonRunner = {
    new PythonRunner(Seq(ChainedPythonFunctions(Seq(func))), jobArtifactUUID) {
      // `writeStream.foreach` runs the user's `process` in this worker, so it takes the session
      // environment like any other worker running a session's Python function. Installed at
      // launch, which for this runner is inside the task that writes a partition.
      override val envVars: java.util.Map[String, String] =
        PythonWorkerEnvironment.mergeValidated(funcs.head.funcs.head.envVars, SQLConf.get)

      override val pythonExec: String =
        SQLConf.get.pysparkWorkerPythonExecutable.getOrElse(
          funcs.head.funcs.head.pythonExec)

      override val faultHandlerEnabled: Boolean = SQLConf.get.pythonUDFWorkerFaulthandlerEnabled
      override val idleTimeoutSeconds: Long = SQLConf.get.pythonUDFWorkerIdleTimeoutSeconds
      override val killOnIdleTimeout: Boolean = SQLConf.get.pythonUDFWorkerKillOnIdleTimeout
      override val tracebackDumpIntervalSeconds: Long =
        SQLConf.get.pythonUDFWorkerTracebackDumpIntervalSeconds
      override val killWorkerOnFlushFailure: Boolean =
        SQLConf.get.pythonUDFDaemonKillWorkerOnFlushFailure

      override val hideTraceback: Boolean = SQLConf.get.pysparkHideTraceback
      override val simplifiedTraceback: Boolean = SQLConf.get.pysparkSimplifiedTraceback
      override val tracebackWithLocals: Boolean = SQLConf.get.pysparkTracebackWithLocals
    }
  }

  private lazy val outputIterator =
    pythonRunner.compute(inputByteIterator, context.partitionId(), context)

  private lazy val writerThread = new WriterThread(outputIterator)

  override def open(partitionId: Long, version: Long): Boolean = {
    outputIterator  // initialize everything
    writerThread.start()
    TaskContext.get().addTaskCompletionListener[Unit] { _ => buffer.close() }
    true
  }

  override def process(value: UnsafeRow): Unit = {
    buffer.add(value)
  }

  /**
   * Waits for the writer thread to finish evaluating the Python function. Throws any exceptions
   * seen by the writer thread.
   */
  override def close(errorOrNull: Throwable): Unit = {
    buffer.allRowsAdded()
    writerThread.join()
    // Throw Python exception if there was one.
    if (writerThread._exception != null) throw writerThread._exception
  }
}

object PythonForeachWriter {

  /**
   * A buffer that is designed for the sole purpose of buffering UnsafeRows in PythonForeachWriter.
   * It is designed to be used with only two threads: the QueryExecutionThread which writes data
   * to the buffer and [[WriterThread]] thread that reads from the buffer and writes to the
   * Python worker stdin. Adds to the buffer are non-blocking, and reads through the buffer's
   * iterator are blocking, that is, it blocks until new data is available or all data has been
   * added.
   *
   * Internally, it uses a [[HybridRowQueue]] to buffer the rows in a practically unlimited queue
   * across memory and local disk. However, HybridRowQueue is designed to be used only with
   * EvalPythonExec where the buffer's consumer is always behind the buffer's populator, that is,
   * the [[WriterThread]] does not try to read n + 1 rows if the streaming thread has only
   * written n rows at any point of time. This assumption is not true for PythonForeachWriter
   * where rows may be added at a different rate as they are consumed by the Python worker.
   * Hence, to maintain the invariant of the reader being behind the writer while using
   * HybridRowQueue, the buffer does the following:
   * - Keeps a count of the rows in the HybridRowQueue
   * - Blocks the buffer's consuming iterator when the count is 0 so that the reader does not
   *   try to read more rows than what has been written.
   *
   * The implementation of the blocking iterator (ReentrantLock, Condition, etc.) has been borrowed
   * from that of ArrayBlockingQueue.
   */
  class UnsafeRowBuffer(taskMemoryManager: TaskMemoryManager, tempDir: File, numFields: Int)
      extends Logging {
    private val queue = HybridRowQueue(taskMemoryManager, tempDir, numFields)
    private val lock = new ReentrantLock()
    private val unblockRemove = lock.newCondition()

    // All of these are guarded by `lock`
    private var count = 0L
    private var allAdded = false
    private var exception: Throwable = null

    val iterator = new NextIterator[UnsafeRow] {
      override protected def getNext(): UnsafeRow = {
        val row = remove()
        if (row == null) finished = true
        row
      }
      override protected def close(): Unit = { }
    }

    def add(row: UnsafeRow): Unit = withLock {
      queue.add(row)
      count += 1
      unblockRemove.signal()
      logTrace(s"Added $row, $count left")
    }

    private def remove(): UnsafeRow = withLock {
      while (count == 0 && !allAdded && exception == null) {
        unblockRemove.await(100, TimeUnit.MILLISECONDS)
      }

      // If there was any error in the adding thread or the buffer was closed, then rethrow it in
      // the removing thread
      if (exception != null) throw exception

      if (count > 0) {
        val row = queue.remove()
        assert(row != null, "HybridRowQueue.remove() returned null " +
          s"[count = $count, allAdded = $allAdded, exception = $exception]")
        count -= 1
        logTrace(s"Removed $row, $count left")
        // The row points into a page of the queue, which `close()` can free while the removing
        // thread is still using the row.
        row.copy()
      } else {
        null
      }
    }

    def allRowsAdded(): Unit = withLock {
      allAdded = true
      unblockRemove.signal()
    }

    /**
     * Frees the buffered rows. A task completion listener calls this, possibly while the
     * removing thread is still running, e.g. when the task was killed while waiting for it in
     * `PythonForeachWriter.close()`. The lock keeps this from freeing a page in the middle of
     * `remove()`, and the error stops the removing thread instead of letting it read the freed
     * queue or wait for more rows forever.
     */
    def close(): Unit = {
      // Not interruptible, because the task thread can be interrupted when it calls this.
      lock.lock()
      try {
        if (exception == null) exception = new IllegalStateException("UnsafeRowBuffer is closed")
        unblockRemove.signal()
        queue.close()
      } finally {
        lock.unlock()
      }
    }

    private def withLock[T](f: => T): T = {
      lock.lockInterruptibly()
      try { f } catch {
        case e: Throwable =>
          if (exception == null) exception = e
          throw e
      } finally { lock.unlock() }
    }
  }
}

