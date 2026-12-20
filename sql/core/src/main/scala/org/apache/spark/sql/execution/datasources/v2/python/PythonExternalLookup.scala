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
package org.apache.spark.sql.execution.datasources.v2.python

import java.io.{DataOutputStream, InterruptedIOException, IOException}
import java.nio.ByteBuffer
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.locks.ReentrantLock

import scala.jdk.CollectionConverters._

import org.apache.arrow.vector.{IntVector, VectorSchemaRoot}
import org.apache.arrow.vector.ipc.{ArrowStreamReader, ArrowStreamWriter}

import org.apache.spark.{JobArtifactSet, SparkEnv, SparkException, TaskContext}
import org.apache.spark.api.python.{PythonException, PythonFunction, PythonWorkerUtils, SpecialLengths}
import org.apache.spark.internal.{Logging, LogKeys}
import org.apache.spark.internal.config.Python.PYTHON_TASK_KILL_TIMEOUT
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.connector.metric.CustomTaskMetric
import org.apache.spark.sql.connector.read.{ExternalLookup, ExternalLookupReader, ExternalLookupReaderFactory, ExternalLookupResultCursor}
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.arrow.ArrowWriter
import org.apache.spark.sql.execution.python.{ArrowPythonRunner, PythonExternalLookupProtocol, PythonExternalLookupWorker, WorkerReadTimeoutException}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, StructField, StructType}
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.sql.vectorized.{ArrowColumnVector, ColumnarBatch, ColumnVector}
import org.apache.spark.util.{ByteBufferOutputStream, ThreadUtils}

/**
 * The external lookup of a Python data source, planned on the driver by
 * [[PythonScanBuilder.selectLookupPredicates]].
 *
 * @param source the Python data source
 * @param plan the lookup planned in Python
 * @param readSchema the schema of the rows that the lookups return, the schema of the table
 */
class PythonExternalLookup(
    source: UserDefinedPythonDataSource,
    plan: PythonDataSourceLookupPlan,
    readSchema: StructType) extends ExternalLookup {
  // Captured on the driver, as `PythonBatch` does, for the Python workers on the executors. A
  // streaming query plans its micro-batches on the stream thread before `SQLExecution` sets the
  // job artifact state of its session, and the lookup is planned then, unlike the batch of a
  // scan. The stream thread has the artifact state of the stream's session then, except when
  // spark.sql.streaming.propagateArtifactState.enabled is false; the artifacts of the active
  // session, the session of the micro-batch jobs, then give the same state, so that
  // `SparkFiles.get` finds the files of a Spark Connect session.
  // TODO(SPARK-61959): Remove this fallback to the active session together with
  // spark.sql.streaming.propagateArtifactState.enabled.
  private val jobArtifactUUID = JobArtifactSet.getCurrentJobArtifactState
    .orElse(SparkSession.getActiveSession.flatMap(session => Option(session.artifactManager.state)))
    .map(_.uuid)
  private val sessionUUID = {
    SparkSession.getActiveSession.collect {
      case session if session.sessionState.conf.pythonWorkerLoggingEnabled =>
        session.sessionUUID
    }
  }

  override def maxParameterRowsPerRequest(): Int = plan.maxParameterRowsPerRequest

  override def createReaderFactory(): ExternalLookupReaderFactory = {
    val conf = SQLConf.get
    new PythonExternalLookupReaderFactory(
      source.createPythonFunction(plan.reader),
      plan.parameterTypes,
      readSchema,
      // 0 or less means no limit, as for the Arrow UDF runners.
      if (conf.arrowMaxRecordsPerBatch > 0) conf.arrowMaxRecordsPerBatch else Int.MaxValue,
      ArrowPythonRunner.getPythonRunnerConfMap(conf),
      jobArtifactUUID,
      sessionUUID)
  }
}

/**
 * Creates the readers that look up rows on the executors with the planned Python lookup reader.
 * The configurations of the Python worker are captured on the driver, when the lookup join is
 * planned, as the other Python runners capture theirs with `getPythonRunnerConfMap`.
 *
 * @param reader the planned lookup reader, pickled, with the Python environment of the source
 * @param parameterTypes the data type of each field of a parameter row
 * @param readSchema the schema of the rows that the lookups return
 * @param maxRecordsPerBatch the maximum number of rows of an Arrow batch
 * @param pythonRunnerConf the session configurations of the Python worker
 * @param jobArtifactUUID the artifacts of the session, for the Python worker
 * @param sessionUUID the session, when Python worker logging is enabled
 */
class PythonExternalLookupReaderFactory(
    val reader: PythonFunction,
    val parameterTypes: Seq[DataType],
    val readSchema: StructType,
    val maxRecordsPerBatch: Int,
    val pythonRunnerConf: Map[String, String],
    val jobArtifactUUID: Option[String],
    val sessionUUID: Option[String]) extends ExternalLookupReaderFactory {
  override def createReader(): ExternalLookupReader = new PythonExternalLookupReader(this)
}

/**
 * Looks up rows with the planned Python lookup reader, for one input partition of a lookup join.
 *
 * The reader starts one Python worker, a [[PythonExternalLookupWorker]], at its first request,
 * and keeps it for all its requests, so Python unpickles the planned lookup reader once and its
 * connections live for the whole partition. Each request is one Arrow batch of the parameter
 * rows; its cursor reads the response batch by batch, as Python writes it.
 *
 * A cursor that Spark closes before the end of its response sends a cancel and reads the rest of
 * the response, which Python then ends early, as a read waits for its next batch: a lookup that
 * does not stop is left to the task kill. During the task's completion, where no kill would end
 * that read, the cursor reads the rest within the wait bound below, before the join reports its
 * metrics, and its close fails on a timeout. The reader's close does the same for a cursor that
 * another thread closed.
 *
 * Closing the reader on the thread that made its last call, while the task is not interrupted,
 * ends the worker gracefully: the rest of a cancelled response is read, Python calls `close()` on
 * the lookup reader, and the worker is released for reuse when `spark.python.worker.reuse` is on.
 * If Python has not finished either within the wait bound, the reader destroys the worker, and
 * the close fails, as the reader's accumulator updates are then lost. The wait bound is
 * `spark.python.task.killTimeout` when it is positive, and the default of that setting, 2
 * seconds, otherwise. A close that fails while the task fails already is added to the task's
 * failure as suppressed, as for any task completion listener. Any other close destroys the
 * worker without waiting, and Python runs no `close()`: a close from another thread, while that
 * thread may still drive the join, does no I/O on the worker. A call that is in progress then
 * fails.
 *
 * The calls that use the worker or the Arrow memory hold `ioLock`, which a close from another
 * thread never waits for: when a call holds it, the close destroys the worker, which ends the
 * call, and leaves the rest to the call. Every release of `ioLock` goes through [[unlock]]:
 * after a close, it destroys the worker, also one that the call started after the close, and
 * releases the memory, and it checks for a close again after unlocking. Arrow memory is read and
 * freed only while `ioLock` is held: a cursor copies each row out of it in `next()`, so a close
 * from any thread, at any time, never frees the memory of a row that Spark may still read.
 *
 * The reader registers one interrupt listener, per reader, not per request, which destroys the
 * worker if the task has not completed within `spark.python.task.killTimeout` after it was killed,
 * also when the task thread is not interrupted. The lookup join closes the reader when the task
 * completes, as the `ExternalLookupReader` contract requires. A new worker is published to the
 * reader before its initialization, so that the listener, and a close from another thread, also
 * destroy a worker that is still starting.
 */
private class PythonExternalLookupReader(factory: PythonExternalLookupReaderFactory)
  extends ExternalLookupReader with Logging {
  import PythonExternalLookupProtocol._
  import PythonExternalLookupReader._

  private val context = Option(TaskContext.get()).getOrElse {
    throw SparkException.internalError("A Python external lookup reader runs only in a task")
  }
  private val killTimeoutMs = SparkEnv.get.conf.get(PYTHON_TASK_KILL_TIMEOUT)
  // The bound of each wait of the graceful close. A value of 0 or less would fail every close, or
  // remove the bound, so it falls back to the default of the setting.
  private val waitTimeoutMs =
    if (killTimeoutMs > 0) killTimeoutMs else PYTHON_TASK_KILL_TIMEOUT.defaultValue.get
  private val binaryAsBytes = factory.pythonRunnerConf
    .getOrElse(SQLConf.PYSPARK_BINARY_AS_BYTES.key,
      SQLConf.PYSPARK_BINARY_AS_BYTES.defaultValueString).toBoolean

  private val closed = new AtomicBoolean(false)
  private val ioLock = new ReentrantLock()

  // Written under `ioLock`. Three readers do not hold it: a close from another thread and the
  // scheduled kill of a killed task's worker, which destroy it, and `currentMetricsValues()`.
  @volatile private var worker: PythonExternalLookupWorker = null
  private var ownerThread: Thread = null
  private var activeCursor: PythonExternalLookupResultCursor = null
  private var memoryReleased = false

  // The bytes of the workers that this reader has replaced, which any thread may read.
  @volatile private var bytesSentBefore = 0L
  @volatile private var bytesReceivedBefore = 0L

  private val allocator = ArrowUtils.rootAllocator.newChildAllocator(
    s"Python external lookup reader of task ${context.taskAttemptId()}", 0, Long.MaxValue)
  private val parameterSchema = StructType(factory.parameterTypes.zipWithIndex.map {
    case (dataType, index) => StructField(s"param_$index", dataType)
  })
  private val parameterRoot = VectorSchemaRoot.create(
    ArrowUtils.toArrowSchema(
      parameterSchema, "UTC", errorOnDuplicatedFieldNames = true, largeVarTypes = false),
    allocator)
  private val parameterWriter = ArrowWriter.create(parameterRoot)

  context.addTaskInterruptListener((_: TaskContext, _: String) => scheduleKill())

  override def lookupBatch(uniqueParameters: Array[InternalRow]): ExternalLookupResultCursor =
    withIo {
      context.killTaskIfInterrupted()
      // Spark closes each cursor before its next request; a cursor that another thread closed
      // has not read its response, so it is read here.
      Option(activeCursor).foreach(_.finish())
      activeCursor = null
      if (worker == null || worker.isReleasedOrClosed) startWorker()
      // The parameter rows are copied into the request before this call returns.
      worker.send(request(uniqueParameters))
      val cursor = new PythonExternalLookupResultCursor(this, worker)
      activeCursor = cursor
      cursor
    }

  override def currentMetricsValues(): Array[CustomTaskMetric] = {
    val current = worker
    val sent = bytesSentBefore + (if (current == null) 0L else current.bytesSent)
    val received = bytesReceivedBefore + (if (current == null) 0L else current.bytesReceived)
    Array[CustomTaskMetric](
      new PythonCustomTaskMetric("pythonDataSent", sent),
      new PythonCustomTaskMetric("pythonDataReceived", received))
  }

  override def close(): Unit = if (closed.compareAndSet(false, true)) {
    if (ioLock.tryLock()) {
      try {
        val current = worker
        if (current != null && !current.isReleasedOrClosed) {
          if ((Thread.currentThread() eq ownerThread) && !context.isInterrupted()) {
            guarded(current) {
              Option(activeCursor).foreach(finishInTime)
              if (!current.isReleasedOrClosed) current.closeGracefully(waitTimeoutMs)
            }
          } else {
            current.destroy()
          }
        }
      } finally {
        unlock()
      }
    } else {
      // A call is in progress on another thread. Destroying the worker ends it, and the call
      // finishes the close when it releases `ioLock`.
      Option(worker).foreach(_.destroy())
    }
  }

  /** Runs a call that uses the worker or the Arrow memory, as the thread that drives the reader. */
  private[python] def withIo[T](call: => T): T = {
    ioLock.lock()
    try {
      if (closed.get()) {
        throw SparkException.internalError("External lookup reader used after it was closed")
      }
      ownerThread = Thread.currentThread()
      call
    } finally {
      unlock()
    }
  }

  /** Whether the calling thread made the last call, holding `ioLock`. */
  private[python] def isOwner: Boolean = ioLock.isHeldByCurrentThread &&
    (Thread.currentThread() eq ownerThread)

  private[python] def tryLock(): Boolean = ioLock.tryLock()

  /**
   * Releases `ioLock`, after finishing a close that another thread made while it was held. That
   * close sets `closed` before it tries the lock, so a close that this check misses either takes
   * the lock itself, or is finished by the check after unlocking, which finds `closed` set.
   */
  private[python] def unlock(): Unit = {
    try {
      if (closed.get()) finishClose()
    } finally {
      ioLock.unlock()
    }
    if (closed.get() && !ioLock.isHeldByCurrentThread && ioLock.tryLock()) {
      try finishClose() finally ioLock.unlock()
    }
  }

  private[python] def isClosed: Boolean = closed.get()
  private[python] def isTaskCompleting: Boolean = context.isCompleted()

  /**
   * Reads the rest of a cancelled response within the wait bound, holding `ioLock`, and fails on a
   * timeout, as the reader's accumulator updates are then lost.
   */
  private[python] def finishInTime(cursor: PythonExternalLookupResultCursor): Unit = {
    try {
      cursor.finish(waitTimeoutMs)
    } catch {
      case _: WorkerReadTimeoutException =>
        Option(worker).foreach(_.destroy())
        throw QueryExecutionErrors.pythonDataSourceExecutionError(
          action = "close",
          tpe = "lookup reader",
          msg = s"lookup() did not stop within $waitTimeoutMs ms after Spark stopped " +
            s"reading its result, the value of ${PYTHON_TASK_KILL_TIMEOUT.key}, or its " +
            "default when the value is not positive.")
    }
  }
  private[python] def readerAllocator = allocator
  private[python] def numValueColumns: Int = factory.readSchema.length

  /**
   * Runs `call` on the worker, and destroys the worker if it fails: its stream is then at an
   * unknown position. An I/O failure is reported as a crash of the worker, as
   * `PythonPlannerRunner` reports it.
   */
  private[python] def guarded[T](current: PythonExternalLookupWorker)(call: => T): T = {
    try {
      call
    } catch {
      case e: PythonException =>
        current.destroy()
        throw e
      case e @ (_: InterruptedIOException | _: WorkerReadTimeoutException) =>
        current.destroy()
        throw e
      case e: IOException =>
        // A close from another thread destroyed the worker first: the failure is that close,
        // not a crash.
        val destroyedByClose = closed.get() && current.isReleasedOrClosed
        current.destroy()
        if (destroyedByClose) throw e else throw current.ioError(e)
      case e: Throwable =>
        current.destroy()
        throw e
    }
  }

  private def startWorker(): Unit = {
    val previous = worker
    if (previous != null) {
      bytesSentBefore += previous.bytesSent
      bytesReceivedBefore += previous.bytesReceived
      worker = null
    }
    // The worker is published as soon as it is created, before its initialization, which can
    // take long, as when Python loads the planned reader.
    worker = PythonExternalLookupWorker.start(
      factory.reader, context, factory.pythonRunnerConf, factory.sessionUUID,
      factory.jobArtifactUUID, { created =>
        worker = created
        // A close from another thread that ran while the worker was created found none to destroy.
        // It sets `closed` before it reads `worker`, so it finds this worker, or this finds it.
        if (closed.get()) created.destroy()
      }) { dataOut =>
      PythonWorkerUtils.writeUTF(parameterSchema.json, dataOut)
      PythonWorkerUtils.writeUTF(factory.readSchema.json, dataOut)
      dataOut.writeInt(factory.maxRecordsPerBatch)
      dataOut.writeBoolean(binaryAsBytes)
    }
  }

  /** A request of the parameter rows: its tag, and one Arrow stream with one batch of them. */
  private def request(uniqueParameters: Array[InternalRow]): ByteBuffer = {
    val buffer = new ByteBufferOutputStream()
    val dataOut = new DataOutputStream(buffer)
    dataOut.writeInt(LOOKUP_REQUEST)
    try {
      uniqueParameters.foreach(parameterWriter.write)
      parameterWriter.finish()
      val writer = new ArrowStreamWriter(parameterRoot, null, dataOut)
      writer.start()
      writer.writeBatch()
      writer.end()
    } finally {
      parameterWriter.reset()
    }
    dataOut.close()
    buffer.toByteBuffer
  }

  private def scheduleKill(): Unit = {
    killScheduler.schedule(new Runnable {
      override def run(): Unit = if (!context.isCompleted()) {
        Option(worker).filterNot(_.isReleasedOrClosed).foreach { current =>
          logWarning(log"Destroying the Python lookup worker of a task that was killed and has " +
            log"not completed within ${MDC(LogKeys.TIMEOUT, killTimeoutMs)} ms")
          current.destroy()
        }
      }
    }, killTimeoutMs, TimeUnit.MILLISECONDS)
  }

  /** Destroys the worker, unless it is released, and releases the memory, holding `ioLock`. */
  private def finishClose(): Unit = {
    try Option(worker).foreach(_.destroy()) finally releaseMemory()
  }

  /** Releases the Arrow memory, once, holding `ioLock`. */
  private def releaseMemory(): Unit = if (!memoryReleased) {
    memoryReleased = true
    try {
      Option(activeCursor).foreach(_.releaseArrow())
      parameterRoot.close()
    } finally {
      allocator.close()
    }
  }
}

private object PythonExternalLookupReader {
  /** Destroys the workers of killed tasks that do not complete in time. */
  lazy val killScheduler =
    ThreadUtils.newDaemonSingleThreadScheduledExecutor("python-external-lookup-kill")
}

/**
 * A cursor over the response to one request, read batch by batch.
 *
 * [[next]] copies the ordinal and the values of the next row out of the Arrow batch, holding the
 * reader's `ioLock`, and [[inputOrdinal]] and [[get]] return the copies. The
 * `ExternalLookupReader` contract lets Spark call them, and read the row that [[get]] returned
 * last, while or after another thread closes the cursor and the reader, which frees the Arrow
 * memory; the copies stay readable then. The copy keeps every value as the Arrow row has it,
 * nulls included, so Spark's checks of the results are unchanged.
 */
private class PythonExternalLookupResultCursor(
    reader: PythonExternalLookupReader,
    worker: PythonExternalLookupWorker) extends ExternalLookupResultCursor {
  import PythonExternalLookupProtocol._

  // Guarded by the reader's `ioLock`.
  private var arrowReader: ArrowStreamReader = null
  private var ordinals: IntVector = null
  private var values: ColumnarBatch = null
  private var rowIndex = -1
  private var numRows = 0
  // The copies of the current row, which do not use Arrow memory.
  private var currentOrdinal = -1
  private var currentRow: InternalRow = null
  // Whether the response was read to its end, or will not be, because the worker is gone.
  private var finished = false
  @volatile private var closed = false

  override def next(): Boolean = reader.withIo {
    if (closed) throw SparkException.internalError("External lookup cursor used after it closed")
    reader.guarded(worker) {
      rowIndex += 1
      while (rowIndex >= numRows && !finished) loadNextBatch()
      if (!finished) {
        currentOrdinal = ordinals.get(rowIndex)
        currentRow = values.getRow(rowIndex).copy()
      }
      !finished
    }
  }

  override def inputOrdinal(): Int = currentOrdinal

  override def get(): InternalRow = currentRow

  /**
   * On the thread that drives the reader, reads the rest of the response, which it cancels.
   * Another thread does no I/O on the worker: it marks the cursor closed, and the reader's next
   * call, or its close, reads the rest or destroys the worker. A close during the task's
   * completion, where no task kill would end a read that does not finish, reads the rest within
   * the reader's wait bound, so that the join's metrics, which it reports next, count those bytes.
   */
  override def close(): Unit = if (!closed) {
    closed = true
    if (reader.tryLock()) {
      try {
        if (reader.isClosed) {
          releaseArrow()
        } else if (reader.isOwner) {
          if (reader.isTaskCompleting) reader.finishInTime(this) else finish()
        }
      } finally {
        reader.unlock()
      }
    }
  }

  /**
   * Reads the rest of the response, after a cancel, holding the reader's `ioLock`. A `timeoutMs`
   * that is not negative sets one deadline, `timeoutMs` after the call, for all of these reads:
   * the first read that has not ended by then fails with a [[WorkerReadTimeoutException]].
   */
  private[python] def finish(timeoutMs: Long = -1L): Unit = {
    if (!finished && !worker.isReleasedOrClosed) {
      reader.guarded(worker) {
        worker.setReadTimeout(timeoutMs)
        try {
          if (arrowReader == null) {
            // Python sends the start of the response once it has read the request, and its
            // schema only with the first batch, so the cancel goes out between the two.
            readResponseStart()
            worker.sendCancel()
            readResponseSchema()
          } else {
            worker.sendCancel()
          }
          while (!finished) loadNextBatch()
        } finally {
          worker.setReadTimeout(-1)
        }
      }
    }
    finished = true
    releaseArrow()
  }

  /** Releases the Arrow memory of the response, holding the reader's `ioLock`. */
  private[python] def releaseArrow(): Unit = if (arrowReader != null) {
    val current = arrowReader
    arrowReader = null
    current.close(false)
  }

  /** Reads the start of the response, once Python has read the request, and its schema. */
  private def startResponse(): Unit = {
    readResponseStart()
    readResponseSchema()
  }

  /** Reads the start of the response, which Python sends once it has read the request. */
  private def readResponseStart(): Unit = {
    worker.readReplyInt() match {
      case SpecialLengths.START_ARROW_STREAM =>
      case other => throw worker.protocolError(s"response start $other")
    }
  }

  /** Reads the schema of the response, which Python sends with its first batch, or its end. */
  private def readResponseSchema(): Unit = {
    arrowReader = new ArrowStreamReader(worker.dataIn, reader.readerAllocator)
    val root = arrowReader.getVectorSchemaRoot
    val vectors = root.getFieldVectors.asScala
    if (vectors.length != reader.numValueColumns + 1 || !vectors.head.isInstanceOf[IntVector]) {
      throw worker.protocolError(s"response schema ${root.getSchema}")
    }
    ordinals = vectors.head.asInstanceOf[IntVector]
    values = new ColumnarBatch(vectors.tail.map(new ArrowColumnVector(_)).toArray[ColumnVector])
  }

  /** Loads the next batch of the response, or reads its end. */
  private def loadNextBatch(): Unit = {
    if (arrowReader == null) startResponse()
    if (arrowReader.loadNextBatch()) {
      numRows = arrowReader.getVectorSchemaRoot.getRowCount
      values.setNumRows(numRows)
      rowIndex = 0
    } else {
      releaseArrow()
      endResponse()
    }
  }

  /** Reads the end of the response. */
  private def endResponse(): Unit = {
    worker.readReplyInt() match {
      case LOOKUP_RESPONSE_END =>
      case other => throw worker.protocolError(s"response end $other")
    }
    finished = true
  }
}
