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

package org.apache.spark.api.python

import java.io._
import java.net._
import java.nio.ByteBuffer
import java.nio.channels.{AsynchronousCloseException, Channels, ClosedChannelException, SelectionKey, ServerSocketChannel, SocketChannel}
import java.util.UUID
import java.util.concurrent.{CompletableFuture, ConcurrentHashMap, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import scala.jdk.CollectionConverters._
import scala.util.{Success, Try}
import scala.util.control.NonFatal

import com.fasterxml.jackson.core.{JsonParser, JsonProcessingException, StreamReadConstraints}
import com.fasterxml.jackson.databind.{DeserializationFeature, JsonNode, ObjectMapper}

import org.apache.spark._
import org.apache.spark.api.python.PythonFunction.PythonAccumulator
import org.apache.spark.internal.{Logging, MessageWithContext}
import org.apache.spark.internal.LogKeys
import org.apache.spark.internal.LogKeys.{COUNT, PYTHON_WORKER_IDLE_TIMEOUT, SIZE, TASK_NAME, THREAD_NAME, TIME, TOTAL_TIME}
import org.apache.spark.internal.config.{BUFFER_SIZE, EXECUTOR_CORES}
import org.apache.spark.internal.config.Python._
import org.apache.spark.rdd.InputFileBlockHolder
import org.apache.spark.resource.ResourceProfile
import org.apache.spark.resource.ResourceProfile.{EXECUTOR_CORES_LOCAL_PROPERTY, MAX_TASKS_PER_EXECUTOR_LOCAL_PROPERTY, PYSPARK_MEMORY_LOCAL_PROPERTY}
import org.apache.spark.security.SocketAuthHelper
import org.apache.spark.util._


/**
 * Enumerate the type of command that will be sent to the Python worker
 */
private[spark] object PythonEvalType {
  val NON_UDF = 0

  val SQL_BATCHED_UDF = 100
  val SQL_ARROW_BATCHED_UDF = 101
  // A scalar Python UDF applied element-wise over the elements of an array column, used to
  // support Python UDFs inside higher-order function lambdas. See ExtractPythonUDFFromLambda.
  // 102 lifts an Arrow-optimized row-at-a-time UDF (SQL_ARROW_BATCHED_UDF) and 107 a pickled one
  // (SQL_BATCHED_UDF), so that each keeps its own type conversion semantics; 103-106 lift the
  // vectorized scalar UDFs, preserving pandas- vs. Arrow-shaped batches and the iterator contract.
  val SQL_ARROW_ELEMENTWISE_UDF = 102
  val SQL_SCALAR_PANDAS_ELEMENTWISE_UDF = 103
  val SQL_SCALAR_PANDAS_ITER_ELEMENTWISE_UDF = 104
  val SQL_SCALAR_ARROW_ELEMENTWISE_UDF = 105
  val SQL_SCALAR_ARROW_ITER_ELEMENTWISE_UDF = 106
  val SQL_BATCHED_ELEMENTWISE_UDF = 107

  val SQL_SCALAR_PANDAS_UDF = 200
  val SQL_GROUPED_MAP_PANDAS_UDF = 201
  val SQL_GROUPED_AGG_PANDAS_UDF = 202
  val SQL_WINDOW_AGG_PANDAS_UDF = 203
  val SQL_SCALAR_PANDAS_ITER_UDF = 204
  val SQL_MAP_PANDAS_ITER_UDF = 205
  val SQL_COGROUPED_MAP_PANDAS_UDF = 206
  val SQL_MAP_ARROW_ITER_UDF = 207
  val SQL_GROUPED_MAP_PANDAS_UDF_WITH_STATE = 208
  val SQL_GROUPED_MAP_ARROW_UDF = 209
  val SQL_COGROUPED_MAP_ARROW_UDF = 210
  val SQL_TRANSFORM_WITH_STATE_PANDAS_UDF = 211
  val SQL_TRANSFORM_WITH_STATE_PANDAS_INIT_STATE_UDF = 212
  val SQL_TRANSFORM_WITH_STATE_PYTHON_ROW_UDF = 213
  val SQL_TRANSFORM_WITH_STATE_PYTHON_ROW_INIT_STATE_UDF = 214
  val SQL_GROUPED_MAP_ARROW_ITER_UDF = 215
  val SQL_GROUPED_MAP_PANDAS_ITER_UDF = 216
  val SQL_GROUPED_AGG_PANDAS_ITER_UDF = 217

  // Arrow UDFs
  val SQL_SCALAR_ARROW_UDF = 250
  val SQL_SCALAR_ARROW_ITER_UDF = 251
  val SQL_GROUPED_AGG_ARROW_UDF = 252
  val SQL_WINDOW_AGG_ARROW_UDF = 253
  val SQL_GROUPED_AGG_ARROW_ITER_UDF = 254

  // Incremental (partial + final) Arrow aggregator. Unlike the whole-group grouped-agg UDFs
  // above, these support true partial aggregation: the PARTIAL eval type folds input rows into a
  // per-group buffer (via the aggregator's `reduce`) on the map side, and the FINAL eval type
  // merges partial buffers across the shuffle (via `merge`) and produces the output (via `finish`).
  // See PythonIncrementalAggregateExec and the Python `Aggregator` API.
  val SQL_GROUPED_AGG_ARROW_INCREMENTAL_PARTIAL_UDF = 255
  val SQL_GROUPED_AGG_ARROW_INCREMENTAL_FINAL_UDF = 256

  // Window aggregation with an incremental Arrow aggregator. A window partition is evaluated within
  // one task after the exchange, so it needs neither the PARTIAL nor the FINAL eval type above and
  // never calls `merge`: the operator streams each partition, and the worker folds each frame with
  // `reduce` and produces its value with `finish`. An unbounded frame is the whole partition and is
  // folded once. For a bounded frame, the operator also sends per-row frame bounds, and the worker
  // folds each row's frame, extending the previous row's buffer while the lower bound stays fixed.
  val SQL_WINDOW_AGG_ARROW_INCREMENTAL_UDF = 257

  val SQL_TABLE_UDF = 300
  val SQL_ARROW_TABLE_UDF = 301
  val SQL_ARROW_UDTF = 302

  def toString(pythonEvalType: Int): String = pythonEvalType match {
    case NON_UDF => "NON_UDF"
    case SQL_BATCHED_UDF => "SQL_BATCHED_UDF"
    case SQL_ARROW_BATCHED_UDF => "SQL_ARROW_BATCHED_UDF"
    case SQL_ARROW_ELEMENTWISE_UDF => "SQL_ARROW_ELEMENTWISE_UDF"
    case SQL_BATCHED_ELEMENTWISE_UDF => "SQL_BATCHED_ELEMENTWISE_UDF"
    case SQL_SCALAR_PANDAS_ELEMENTWISE_UDF => "SQL_SCALAR_PANDAS_ELEMENTWISE_UDF"
    case SQL_SCALAR_PANDAS_ITER_ELEMENTWISE_UDF => "SQL_SCALAR_PANDAS_ITER_ELEMENTWISE_UDF"
    case SQL_SCALAR_ARROW_ELEMENTWISE_UDF => "SQL_SCALAR_ARROW_ELEMENTWISE_UDF"
    case SQL_SCALAR_ARROW_ITER_ELEMENTWISE_UDF => "SQL_SCALAR_ARROW_ITER_ELEMENTWISE_UDF"
    case SQL_SCALAR_PANDAS_UDF => "SQL_SCALAR_PANDAS_UDF"
    case SQL_GROUPED_MAP_PANDAS_UDF => "SQL_GROUPED_MAP_PANDAS_UDF"
    case SQL_GROUPED_AGG_PANDAS_UDF => "SQL_GROUPED_AGG_PANDAS_UDF"
    case SQL_WINDOW_AGG_PANDAS_UDF => "SQL_WINDOW_AGG_PANDAS_UDF"
    case SQL_SCALAR_PANDAS_ITER_UDF => "SQL_SCALAR_PANDAS_ITER_UDF"
    case SQL_MAP_PANDAS_ITER_UDF => "SQL_MAP_PANDAS_ITER_UDF"
    case SQL_COGROUPED_MAP_PANDAS_UDF => "SQL_COGROUPED_MAP_PANDAS_UDF"
    case SQL_MAP_ARROW_ITER_UDF => "SQL_MAP_ARROW_ITER_UDF"
    case SQL_GROUPED_MAP_PANDAS_UDF_WITH_STATE => "SQL_GROUPED_MAP_PANDAS_UDF_WITH_STATE"
    case SQL_GROUPED_MAP_ARROW_UDF => "SQL_GROUPED_MAP_ARROW_UDF"
    case SQL_COGROUPED_MAP_ARROW_UDF => "SQL_COGROUPED_MAP_ARROW_UDF"
    case SQL_TABLE_UDF => "SQL_TABLE_UDF"
    case SQL_ARROW_TABLE_UDF => "SQL_ARROW_TABLE_UDF"
    case SQL_ARROW_UDTF => "SQL_ARROW_UDTF"
    case SQL_TRANSFORM_WITH_STATE_PANDAS_UDF => "SQL_TRANSFORM_WITH_STATE_PANDAS_UDF"
    case SQL_TRANSFORM_WITH_STATE_PANDAS_INIT_STATE_UDF =>
      "SQL_TRANSFORM_WITH_STATE_PANDAS_INIT_STATE_UDF"
    case SQL_TRANSFORM_WITH_STATE_PYTHON_ROW_UDF => "SQL_TRANSFORM_WITH_STATE_PYTHON_ROW_UDF"
    case SQL_TRANSFORM_WITH_STATE_PYTHON_ROW_INIT_STATE_UDF =>
      "SQL_TRANSFORM_WITH_STATE_PYTHON_ROW_INIT_STATE_UDF"
    case SQL_GROUPED_MAP_ARROW_ITER_UDF => "SQL_GROUPED_MAP_ARROW_ITER_UDF"
    case SQL_GROUPED_MAP_PANDAS_ITER_UDF => "SQL_GROUPED_MAP_PANDAS_ITER_UDF"
    case SQL_GROUPED_AGG_PANDAS_ITER_UDF => "SQL_GROUPED_AGG_PANDAS_ITER_UDF"

    // Arrow UDFs
    case SQL_SCALAR_ARROW_UDF => "SQL_SCALAR_ARROW_UDF"
    case SQL_SCALAR_ARROW_ITER_UDF => "SQL_SCALAR_ARROW_ITER_UDF"
    case SQL_GROUPED_AGG_ARROW_UDF => "SQL_GROUPED_AGG_ARROW_UDF"
    case SQL_WINDOW_AGG_ARROW_UDF => "SQL_WINDOW_AGG_ARROW_UDF"
    case SQL_GROUPED_AGG_ARROW_ITER_UDF => "SQL_GROUPED_AGG_ARROW_ITER_UDF"
    case SQL_GROUPED_AGG_ARROW_INCREMENTAL_PARTIAL_UDF =>
      "SQL_GROUPED_AGG_ARROW_INCREMENTAL_PARTIAL_UDF"
    case SQL_GROUPED_AGG_ARROW_INCREMENTAL_FINAL_UDF =>
      "SQL_GROUPED_AGG_ARROW_INCREMENTAL_FINAL_UDF"
    case SQL_WINDOW_AGG_ARROW_INCREMENTAL_UDF => "SQL_WINDOW_AGG_ARROW_INCREMENTAL_UDF"
  }

  // The eval types produced by ExtractPythonUDFFromLambda: a scalar UDF lifted out of a
  // higher-order function's lambda, which receives each argument as an `array<T>` column and is
  // applied element-wise inside the Python worker. See ExtractPythonUDFFromLambda.
  def isElementwiseUDF(evalType: Int): Boolean = evalType match {
    case SQL_ARROW_ELEMENTWISE_UDF |
         SQL_BATCHED_ELEMENTWISE_UDF |
         SQL_SCALAR_PANDAS_ELEMENTWISE_UDF |
         SQL_SCALAR_PANDAS_ITER_ELEMENTWISE_UDF |
         SQL_SCALAR_ARROW_ELEMENTWISE_UDF |
         SQL_SCALAR_ARROW_ITER_ELEMENTWISE_UDF => true
    case _ => false
  }
}

private[spark] object BasePythonRunner extends Logging {

  /**
   * Shared thread pool for pipelined writer tasks. Using a cached thread pool ensures that
   * writer threads are reused across tasks, which keeps JIT-compiled code, branch prediction
   * history, and CPU caches warm.
   */
  private[python] lazy val pipelinedWriterThreadPool = {
    // Each running task uses at most one writer thread, so the pool size is naturally capped
    // by the scheduler's task concurrency -- which a fractional spark.task.cpus can push above
    // the host's processor count. Leave the pool unbounded: a cap below the concurrent task
    // count would queue writers behind running ones, which can deadlock a barrier stage (the
    // tasks whose workers already started wait at the barrier while the remaining tasks'
    // writers never run). Idle threads are still reused and reaped after the keep-alive.
    ThreadUtils.newDaemonCachedThreadPool("python-udf-pipelined-writer")
  }

  /** How often to log while task completion waits for a pipelined writer to exit. */
  private val pipelinedWriterExitWarnIntervalMs = 10000L

  /**
   * How long the reader waits for the pipelined writer to exit before it releases the worker
   * for reuse; see `ReaderIterator.pipelinedWriterLeftWorkerReusable`.
   */
  private val pipelinedWriterExitBeforeReleaseTimeoutMs = 10000L

  /**
   * Runs `writer` on [[pipelinedWriterThreadPool]] and registers a task pre-completion listener
   * that interrupts it and blocks until it has exited.
   *
   * Task completion listeners free memory that the writer may still read or write, e.g. the
   * pages of the HybridRowQueue that buffers the input rows, or the off-heap column vectors of a
   * vectorized reader. If the writer were still running at that point, it would be a
   * use-after-free that can crash the executor (SPARK-33277). The listener is added with
   * `addTaskPreCompletionListener` so that it runs before all of them, including the ones that
   * the writer thread adds lazily while it pulls the upstream iterator, which would run first if
   * this were an ordinary completion listener.
   *
   * The listener does not use the `Future` returned by the pool: interrupting the writer through
   * it takes `Future.cancel(true)`, after which `Future.get()` throws `CancellationException`
   * immediately instead of waiting for the runnable to return. [[PipelinedWriterTask]] records
   * the thread running the writer to interrupt it directly, and counts down a latch when the
   * writer exits or is stopped before it starts.
   *
   * The wait has no time bound, so a writer blocked in upstream I/O that ignores interrupts
   * (e.g. a socket read without a timeout) holds task completion until that I/O returns. This
   * includes I/O that only a close listener of the upstream reader would unblock, since that
   * listener now runs after the wait. If such a task is killed, `spark.task.reaper.enabled` with
   * a positive `spark.task.reaper.killTimeout` bounds how long it may stay in this state, by
   * killing the executor JVM, except in local mode, where the reaper only logs an error.
   */
  private[python] def startPipelinedWriter(
      writer: Runnable,
      context: TaskContext): PipelinedWriterTask = {
    val writerTask = new PipelinedWriterTask(writer, context, taskIdentifier(context))
    // The writer is submitted only if the task has not completed once the listener is added,
    // which can happen when this runs on a helper thread such as PipedRDD's stdin writer.
    // `completed` is set only after the pre-completion listeners have run, so if it is still
    // false here, the listener is a pre-completion one and stops the writer before any completion
    // listener runs. Otherwise the writer never starts: the listener may then only be queued
    // behind completion listeners that another thread is running, and would come too late.
    context.addTaskPreCompletionListener(new TaskCompletionListener {
      override def onTaskCompletion(context: TaskContext): Unit = writerTask.stopAndAwaitExit()
    })
    if (!context.isCompleted()) {
      pipelinedWriterThreadPool.submit(writerTask)
    }
    writerTask
  }

  /** The state of a [[PipelinedWriterTask]]. */
  private sealed trait PipelinedWriterState
  private case object PipelinedWriterNotStarted extends PipelinedWriterState
  private case class PipelinedWriterRunning(thread: Thread) extends PipelinedWriterState
  /** The writer has exited, or was stopped before it started and will never run. */
  private case object PipelinedWriterFinished extends PipelinedWriterState

  /**
   * Wraps a pipelined writer so that task completion can wait until the writer has either
   * exited or is guaranteed never to run.
   */
  private[python] class PipelinedWriterTask(
      writer: Runnable,
      context: TaskContext,
      taskName: String,
      warnIntervalMs: Long = pipelinedWriterExitWarnIntervalMs)
    extends Runnable {
    // Protected by `this`. NotStarted moves to Running when run() starts the writer, or to
    // Finished when stopAndAwaitExit() gets there first; Running moves to Finished when the
    // writer exits. `exited` is counted down whenever the state becomes Finished.
    private var state: PipelinedWriterState = PipelinedWriterNotStarted
    private val exited = new CountDownLatch(1)

    private def finish(): Unit = synchronized {
      state = PipelinedWriterFinished
      exited.countDown()
    }

    override def run(): Unit = {
      val start = synchronized {
        if (state == PipelinedWriterNotStarted) {
          state = PipelinedWriterRunning(Thread.currentThread())
          true
        } else {
          false
        }
      }
      if (start) {
        try {
          writer.run()
        } catch {
          case t: Throwable =>
            // The thread pool's FutureTask would keep this to itself, so log it here.
            logError(log"Pipelined Python writer of ${MDC(TASK_NAME, taskName)} failed", t)
            throw t
        } finally {
          finish()
        }
      }
    }

    /**
     * Waits up to `timeoutMs` for the writer to exit, or to be stopped before it starts, without
     * interrupting it. Returns whether it has. Once it has, stopping the writer does not
     * interrupt its thread anymore.
     */
    @throws[InterruptedException]
    def awaitExitWithoutInterrupt(timeoutMs: Long): Boolean =
      exited.await(timeoutMs, TimeUnit.MILLISECONDS)

    /**
     * Interrupts `thread`, the thread running the writer, unless it is the current thread, and
     * not while `context.interruptible()` is false, which `Task.kill` respects too. That flag is
     * task-wide: it is false while any thread of the task, not necessarily the writer, creates a
     * resource through `TaskContext.createResourceUninterruptibly`. Must hold the lock of `this`
     * and see `PipelinedWriterRunning(thread)`, so that the thread still runs the writer. Returns
     * a failure to interrupt the writer instead of throwing it, so that the caller keeps waiting.
     */
    private def interruptWriter(thread: Thread): Option[Throwable] = {
      if (thread eq Thread.currentThread()) {
        None
      } else {
        try {
          TaskContext.synchronized {
            if (context.interruptible()) {
              thread.interrupt()
            }
          }
          None
        } catch {
          case t: Throwable => Some(t)
        }
      }
    }

    /**
     * Stops the writer and waits until it has exited, or makes sure it never runs. Leaves the
     * interrupt status of the calling thread as it was on entry. A failure to interrupt the writer
     * or to log the wait does not end the wait; it is thrown once the writer has exited.
     */
    def stopAndAwaitExit(): Unit = {
      val wasInterrupted = Thread.interrupted()
      try {
        var failure: Option[Throwable] = None
        val runningThread = synchronized {
          state match {
            case PipelinedWriterNotStarted =>
              // The writer never started and now never will.
              finish()
              None
            case PipelinedWriterRunning(thread) =>
              // Interrupts the writer thread. This unblocks channel.write (the JDK closes the
              // channel and throws ClosedByInterruptException). Otherwise the writer sees the
              // interrupt only between calls to writeNextInputToStream, each of which can pull
              // and serialize a whole batch of input rows (e.g. for the Arrow runners). If
              // `context.interruptible()` is false, it is interrupted on a later warning instead.
              failure = interruptWriter(thread)
              Some(thread)
            case PipelinedWriterFinished => None
          }
        }
        runningThread.foreach { thread =>
          if (thread eq Thread.currentThread()) {
            // TaskContextImpl runs the pre-completion listeners on the thread that marks the task
            // completed, and a listener added from the writer thread meanwhile is only queued, so
            // this should not happen. If it does, the writer can only exit after this returns,
            // so waiting would never end. Nothing stops the writer either: once the remaining
            // listeners, which run on this thread right after this one, have freed the memory it
            // uses, the writer goes back to pulling and writing input until it fails.
            logError(log"Task completion listeners of ${MDC(TASK_NAME, taskName)} run on its " +
              log"pipelined Python writer thread while the writer is running; not waiting " +
              log"for the writer to exit, which may lead to a use-after-free.",
              new Exception("Stack trace of the pipelined Python writer thread"))
          } else {
            failure = awaitExit(thread, failure)
          }
        }
        failure.foreach(e => throw e)
      } finally {
        Thread.interrupted()
        if (wasInterrupted) {
          Thread.currentThread().interrupt()
        }
      }
    }

    /**
     * Waits until the writer running on `thread` has exited. Returns `firstFailure` if defined,
     * else the first failure of the periodic warnings and interrupts, which do not end the wait.
     */
    private def awaitExit(thread: Thread, firstFailure: Option[Throwable]): Option[Throwable] = {
      // Wait without a time bound. The completion listeners that run next free memory that
      // the writer may still access: even a writer blocked in upstream I/O that ignores
      // interrupts adds the row it gets next to the HybridRowQueue. Giving up here would allow
      // that use-after-free, and failing this listener would not stop those listeners either.
      // The price is that task completion is held for as long as such upstream I/O blocks.
      //
      // The writer is interrupted again on every warning, in case code it called consumed the
      // interrupt without stopping the writer, e.g. an upstream iterator that caught an
      // InterruptedException. The writer would then go on and block in channel.write, since
      // nothing reads the Python worker's output anymore. The warnings keep their own schedule,
      // so that interrupts of this thread do not put them off.
      //
      // An interrupt of this thread that arrives during the wait (e.g. a task kill) does not stop
      // it and is not passed on (see stopAndAwaitExit): the kill is already recorded in the
      // TaskContext, and the flag would make the blocking channel and lock operations of the
      // completion listeners that run next fail and skip cleanup (see also
      // TaskContextImpl.awaitListenerInvocationHandover, which passes interrupts on).
      val intervalNs = TimeUnit.MILLISECONDS.toNanos(warnIntervalMs)
      val startNs = System.nanoTime()
      var nextWarningNs = startNs + intervalNs
      var warned = false
      var failure = firstFailure
      while (exited.getCount > 0) {
        try {
          val remainingNs = nextWarningNs - System.nanoTime()
          if (remainingNs > 0) {
            exited.await(remainingNs, TimeUnit.NANOSECONDS)
          } else {
            // Best effort: a failure here, e.g. an OutOfMemoryError while logging, must not end
            // the wait, and a failing warning must not skip the interrupt. The wait itself is not
            // covered, so that a lasting failure does not spin.
            try {
              warnStillWaiting(thread, startNs, withStackTrace = !warned)
              warned = true
            } catch {
              case t: Throwable if !t.isInstanceOf[InterruptedException] =>
                failure = failure.orElse(Some(t))
            }
            try {
              val interruptFailure = synchronized {
                state match {
                  case PipelinedWriterRunning(_) => interruptWriter(thread)
                  case _ => None
                }
              }
              failure = failure.orElse(interruptFailure)
            } catch {
              case t: Throwable if !t.isInstanceOf[InterruptedException] =>
                failure = failure.orElse(Some(t))
            }
            nextWarningNs = System.nanoTime() + intervalNs
          }
        } catch {
          case _: InterruptedException => // Keep waiting; see above.
        }
      }
      failure
    }

    /**
     * Logs that the wait for the writer running on `thread` goes on. With `withStackTrace`, also
     * logs where the writer is, taken outside the lock and dropped if the writer exited
     * meanwhile, since the pool thread may already run something else.
     */
    private def warnStillWaiting(thread: Thread, startNs: Long, withStackTrace: Boolean): Unit = {
      val stackTrace = if (withStackTrace) Some(thread.getStackTrace) else None
      if (exited.getCount > 0) {
        val waitedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs)
        val message = log"Still waiting for the pipelined Python writer of " +
          log"${MDC(TASK_NAME, taskName)} on thread ${MDC(THREAD_NAME, thread.getName)} to " +
          log"exit after ${MDC(TOTAL_TIME, waitedMs)} ms; task completion cleanup is " +
          log"blocked until it does. A writer blocked in I/O that ignores interrupts keeps it " +
          log"blocked until that I/O returns."
        stackTrace match {
          case Some(trace) =>
            val writerStack = new Exception(s"Stack trace of thread ${thread.getName}")
            writerStack.setStackTrace(trace)
            logWarning(message, writerStack)
          case None =>
            logWarning(message)
        }
      }
    }
  }

  private[spark] lazy val faultHandlerLogDir = Utils.createTempDir(namePrefix = "faulthandler")

  /**
   * Splits the executor-wide pyspark memory allocation evenly across the executor's task slots.
   * The Python worker pool can grow to the number of tasks that run concurrently on the executor
   * (`maxConcurrentTasks`, the limiting resource across cores and custom resources), which a
   * fractional `spark.task.cpus` can push above the core count; dividing by the core count alone
   * would let the workers' aggregate limits exceed the executor-wide allocation.
   */
  private[spark] def getWorkerMemoryMb(
      mem: Option[Long],
      maxConcurrentTasks: Int): Option[Long] = {
    val taskSlots = math.max(1, maxConcurrentTasks)
    mem.map { m =>
      val perWorkerMb = m / taskSlots
      // An explicit spark.executor.pyspark.memory=0 means the limit is disabled
      // (setup_memory_limits treats a non-positive value as "no limit"). Only a *positive*
      // budget that rounds down to 0 MiB per worker is a problem: it would silently drop the
      // configured cap and let the workers' aggregate memory blow past it, so fail fast on
      // that unsatisfiable case rather than removing the limit.
      if (m > 0 && perWorkerMb <= 0) {
        throw new SparkException(
          s"Cannot honor spark.executor.pyspark.memory=${m}m split across $taskSlots concurrent " +
            "task slots: each worker would get less than 1 MiB. Increase " +
            "spark.executor.pyspark.memory, or reduce the executor's concurrent task capacity.")
      }
      perWorkerMb
    }
  }

  private lazy val workerJsonMapper = {
    val mapper = new ObjectMapper()
      .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
      .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
    // An init error carries the full worker traceback, which may exceed Jackson's default limit.
    mapper.getFactory.setStreamReadConstraints(
      StreamReadConstraints.builder().maxStringLength(Int.MaxValue).build())
    mapper
  }

  /** Decode every METRICS_DATA field as a named int64; reject other values. */
  private[python] def readWorkerMetrics(stream: DataInputStream): Map[String, Long] = {
    val length = stream.readInt()
    if (length <= 0) {
      throw new SparkException(s"Invalid Python worker report length: $length")
    }
    val json = PythonWorkerUtils.readUTF(length, stream)
    val report = try {
      workerJsonMapper.readTree(json)
    } catch {
      case e: JsonProcessingException =>
        throw new SparkException("Malformed Python worker report JSON", e)
    }
    if (report == null || !report.isObject) {
      throw new SparkException("Expected a Python worker JSON object")
    }

    report.fields().asScala.map { entry =>
      val value = entry.getValue
      if (!value.isIntegralNumber || !value.canConvertToLong) {
        throw new SparkException(s"Invalid Python worker metric: ${entry.getKey}")
      }
      entry.getKey -> value.longValue()
    }.toMap
  }

  /**
   * Decode the init response that follows START_OF_INIT_RESPONSE: a length-prefixed JSON object
   * that is `{}` once the worker is initialized, or carries an `error` if initialization failed.
   * Unknown fields are ignored.
   */
  private[python] def readInitResponse(stream: DataInputStream): Option[PythonWorkerInitError] = {
    val length = stream.readInt()
    if (length <= 0) {
      throw new SparkException(s"Invalid Python worker init response length: $length")
    }
    val json = PythonWorkerUtils.readUTF(length, stream)
    val response = try {
      workerJsonMapper.readTree(json)
    } catch {
      case e: JsonProcessingException =>
        throw new SparkException("Malformed Python worker init response JSON", e)
    }
    if (response == null || !response.isObject) {
      throw new SparkException("Expected a Python worker init response JSON object")
    }
    Option(response.get("error")).map { error =>
      def field(name: String, isValid: JsonNode => Boolean): JsonNode = {
        val value = error.get(name)
        if (value == null || !isValid(value)) {
          throw new SparkException(s"Invalid Python worker init error field: $name")
        }
        value
      }
      if (!error.isObject) {
        throw new SparkException("Expected a Python worker init error JSON object")
      }
      PythonWorkerInitError(
        message = field("message", _.isTextual).asText(),
        traceback = field("traceback", _.isTextual).asText(),
        errorClass = field("errorClass", _.isTextual).asText(),
        isPayloadError = field("isPayloadError", _.isBoolean).asBoolean())
    }
  }

  private[python] def readInitResponseFrame(
      stream: DataInputStream): Option[PythonWorkerInitError] = {
    stream.readInt() match {
      case SpecialLengths.START_OF_INIT_RESPONSE =>
        readInitResponse(stream)
      case other =>
        throw SparkException.internalError(
          s"Expected the Python worker init response, but got $other")
    }
  }

  /**
   * Creates a task identifier string for logging following Spark's standard format.
   * Format: "task <partition>.<attempt> in stage <stageId> (TID <taskAttemptId>)"
   */
  private[spark] def taskIdentifier(context: TaskContext): String = {
    s"task ${context.partitionId()}.${context.attemptNumber()} in stage ${context.stageId()} " +
    s"(TID ${context.taskAttemptId()})"
  }

  private[spark] def pythonWorkerStatusMessageWithContext(
      handle: Option[PythonWorkerHandle],
      worker: PythonWorker,
      hasInputs: Boolean): MessageWithContext = {
    log"handle.map(_.isAlive) = " +
    log"${MDC(LogKeys.PYTHON_WORKER_IS_ALIVE, handle.map(_.isAlive()))}, " +
    log"channel.isConnected = " +
    log"${MDC(LogKeys.PYTHON_WORKER_CHANNEL_IS_CONNECTED, worker.channel.isConnected)}, " +
    log"channel.isBlocking = " +
    log"${
      MDC(LogKeys.PYTHON_WORKER_CHANNEL_IS_BLOCKING_MODE,
        worker.channel.isBlocking)
    }, " +
      (if (!worker.channel.isBlocking) {
        log"selector.isOpen = " +
        log"${MDC(LogKeys.PYTHON_WORKER_SELECTOR_IS_OPEN, worker.selector.isOpen)}, " +
        log"selectionKey.isValid = " +
        log"${
          MDC(LogKeys.PYTHON_WORKER_SELECTION_KEY_IS_VALID,
            worker.selectionKey.isValid)
        }, " +
        (Try(worker.selectionKey.interestOps()) match {
          case Success(ops) =>
            log"selectionKey.interestOps = " +
              log"${MDC(LogKeys.PYTHON_WORKER_SELECTION_KEY_INTERESTS, ops)}, "
          case _ => log""
        })
      } else log"") +
    log"hasInputs = ${MDC(LogKeys.PYTHON_WORKER_HAS_INPUTS, hasInputs)}"
  }

  /**
   * Whether `e`, thrown by a read from or a write to the channel of a Python worker, can come
   * from the worker closing or resetting the connection. A ClosedChannelException, which
   * includes ClosedByInterruptException and AsynchronousCloseException, does not: it means
   * that this side closed the channel, shut down its output or interrupted the thread.
   */
  private[spark] def isFailureOfPeer(e: IOException): Boolean = {
    !e.isInstanceOf[ClosedChannelException]
  }

  /**
   * Returns `message`, followed by the post-mortem diagnostics of the terminated worker if
   * `handle` has any.
   */
  private[spark] def withTerminationDiagnostics(
      message: String,
      handle: Option[PythonWorkerHandle]): String = {
    handle.flatMap(_.terminationDiagnostics())
      .map(error => s"$message: $error")
      .getOrElse(message)
  }

  /**
   * Handles the idle timeout of a Python worker on behalf of one stream that reads from it:
   * logs every timeout, kills the worker if `killOnIdleTimeout` is set, trying again on later
   * timeouts until a termination request has been issued, and fails the read or the write once
   * the killed worker has closed or reset the connection.
   *
   * The caller decides how a timeout is detected. Streams that wait on the worker's selector
   * use `select`, and then `read` and `write` for the channel of the worker; a stream that
   * relies on the socket read timeout uses `readBlocking`, which handles the timeout. Either
   * way, every read from the worker, and every write to it on the same thread, goes through
   * this class, so that a read or a write that fails because the worker was killed is reported
   * as the idle timeout and not as a crash of the worker.
   *
   * This class is not thread-safe. Use an instance only from the thread that reads from the
   * worker.
   *
   * @param context the task that reads from the worker, or None on the driver. It only affects
   *                the log messages: with a task, they end with the task and separate the worker
   *                status with " - "; without one, the status follows ": ".
   * @param loggerName the name of the logger to use, so that the messages stay under the logger
   *                   of the runner that owns the stream.
   * @param workerName how the log messages refer to the worker.
   */
  private[spark] class IdleTimeoutHandler(
      worker: PythonWorker,
      handle: Option[PythonWorkerHandle],
      idleTimeoutSeconds: Long,
      killOnIdleTimeout: Boolean,
      context: Option[TaskContext],
      loggerName: String,
      workerName: String = "Python worker") extends Logging {

    private[this] val idleTimeoutMillis: Long = TimeUnit.SECONDS.toMillis(idleTimeoutSeconds)
    private[this] val workerNameMessage =
      MessageWithContext(workerName, java.util.Collections.emptyMap[String, String]())
    private[this] var pythonWorkerKilled: Boolean = false

    override protected def logName: String = loggerName

    /**
     * Waits on the selector of the worker for at most the idle timeout, or without a limit if
     * there is no idle timeout, and handles the idle timeout if the wait ran into it.
     *
     * @param hasInputs whether there is still input to send to the worker, for the log message.
     */
    def select(hasInputs: Boolean): Unit = {
      val start = System.currentTimeMillis()
      val selected = worker.selector.select(idleTimeoutMillis)
      val end = System.currentTimeMillis()
      if (selected == 0
        // Avoid logging if no timeout or the selector doesn't wait for the idle timeout
        // as it can return 0 in some case.
        && idleTimeoutMillis > 0 && (end - start) >= idleTimeoutMillis) {
        onIdleTimeout(hasInputs)
      }
    }

    /**
     * Called when no data arrived from the worker within the idle timeout.
     *
     * @param hasInputs whether there is still input to send to the worker, for the log message.
     */
    def onIdleTimeout(hasInputs: Boolean): Unit = {
      if (pythonWorkerKilled) {
        logWarning(
          log"Waiting for " + workerNameMessage +
          log" process to terminate after idle timeout: " +
          pythonWorkerStatusMessageWithContext(handle, worker, hasInputs))
      } else {
        logWarning(
          log"Idle timeout reached for " + workerNameMessage + log" (timeout: " +
          log"${MDC(PYTHON_WORKER_IDLE_TIMEOUT, idleTimeoutSeconds)} seconds). " +
          log"No data received from the worker process" +
          (context match {
            case Some(c) =>
              log" - " + pythonWorkerStatusMessageWithContext(handle, worker, hasInputs) +
              log" - ${MDC(TASK_NAME, taskIdentifier(c))}"
            case None =>
              log": " + pythonWorkerStatusMessageWithContext(handle, worker, hasInputs)
          }))
        if (killOnIdleTimeout) {
          handle.foreach { handle =>
            if (handle.isAlive()) {
              logWarning(
                log"Terminating " + workerNameMessage +
                log" process due to idle timeout (timeout: " +
                log"${MDC(PYTHON_WORKER_IDLE_TIMEOUT, idleTimeoutSeconds)} seconds)" +
                (context match {
                  case Some(c) => log" - ${MDC(TASK_NAME, taskIdentifier(c))}"
                  case None => log""
                }))
              pythonWorkerKilled = handle.destroy()
            }
          }
        }
      }
    }

    /**
     * Reads from the channel of the worker into `buf`, like `worker.channel.read(buf)`. Once
     * the worker has been killed because of the idle timeout, the end of the stream and an
     * IOException of the read that can come from the worker (see `isFailureOfPeer`) both throw
     * a [[PythonWorkerException]] for the idle timeout: the connection of a killed worker can
     * be reset instead of closed, for example when the worker had unread input. Any other
     * failure of the read, or one with no kill, is thrown as is.
     */
    def read(buf: ByteBuffer): Int = {
      val n = try {
        worker.channel.read(buf)
      } catch {
        case e: IOException if causedByKill(e) =>
          throw killedException(e)
      }
      throwIfKilledAtEndOfStream(n)
      n
    }

    /**
     * Writes `buf` to the channel of the worker, like `worker.channel.write(buf)`. Once the
     * worker has been killed because of the idle timeout, an IOException of the write that can
     * come from the worker (see `isFailureOfPeer`) throws a [[PythonWorkerException]] for the
     * idle timeout. Any other failure of the write, or one with no kill, is thrown as is.
     */
    def write(buf: ByteBuffer): Int = {
      try {
        worker.channel.write(buf)
      } catch {
        case e: IOException if causedByKill(e) =>
          throw killedException(e)
      }
    }

    /**
     * Runs `op`, a read from the blocking socket of the worker, and returns its result. If the
     * read times out, the idle timeout is handled and the read is tried again, also while the
     * killed worker is still terminating. Apart from that, it behaves like `read`.
     */
    def readBlocking(op: => Int): Int = {
      var n = 0
      var done = false
      while (!done) {
        try {
          n = op
          done = true
        } catch {
          // This case has to come first: SocketTimeoutException is an IOException as well.
          case _: SocketTimeoutException =>
            onIdleTimeout(hasInputs = true)
          case e: IOException if causedByKill(e) =>
            throw killedException(e)
        }
      }
      throwIfKilledAtEndOfStream(n)
      n
    }

    /**
     * The idle timeout error, if this handler has killed the worker. It is for a caller that
     * learns that the connection to the worker failed in another way than by a read or a write
     * through this handler.
     */
    def errorIfKilled(): Option[PythonWorkerException] = {
      if (pythonWorkerKilled) Some(killedException(null)) else None
    }

    /**
     * Whether `e`, thrown by a read from or a write to the worker, is attributed to the idle
     * timeout kill.
     */
    private def causedByKill(e: IOException): Boolean = {
      pythonWorkerKilled && isFailureOfPeer(e)
    }

    private def throwIfKilledAtEndOfStream(n: Int): Unit = {
      if (n == -1 && pythonWorkerKilled) {
        throw killedException(null)
      }
    }

    private def killedException(cause: Throwable): PythonWorkerException = {
      new PythonWorkerException(withTerminationDiagnostics(
        "Python worker process terminated due to idle timeout " +
          s"(timeout: $idleTimeoutSeconds seconds)", handle), cause)
    }
  }
}

/**
 * A helper class to run Python mapPartition/UDFs in Spark.
 *
 * funcs is a list of independent Python functions, each one of them is a list of chained Python
 * functions (from bottom to top).
 */
private[spark] abstract class BasePythonRunner[IN, OUT](
    protected val funcs: Seq[ChainedPythonFunctions],
    protected val evalType: Int,
    protected val argOffsets: Array[Array[Int]],
    protected val jobArtifactUUID: Option[String],
    protected val metrics: Map[String, AccumulatorV2[Long, Long]])
  extends Logging {
  import BasePythonRunner._

  require(funcs.length == argOffsets.length, "argOffsets should have the same length as funcs")

  private val conf = SparkEnv.get.conf
  protected val bufferSize: Int = conf.get(BUFFER_SIZE)
  protected val timelyFlushEnabled: Boolean = false
  protected val timelyFlushTimeoutNanos: Long = 0
  protected val authSocketTimeout = conf.get(PYTHON_AUTH_SOCKET_TIMEOUT)
  private val useDaemon = conf.get(PYTHON_USE_DAEMON)
  private val reuseWorker = conf.get(PYTHON_WORKER_REUSE)
  protected val faultHandlerEnabled: Boolean = conf.get(PYTHON_WORKER_FAULTHANLDER_ENABLED)
  protected val idleTimeoutSeconds: Long = conf.get(PYTHON_WORKER_IDLE_TIMEOUT_SECONDS)
  protected val killOnIdleTimeout: Boolean = conf.get(PYTHON_WORKER_KILL_ON_IDLE_TIMEOUT)
  // Unix domain socket channels have no java.net.Socket adapter, so socket()-based APIs
  // (setSoTimeout / getInputStream) are unavailable and SO_TIMEOUT-based idle detection
  // does not apply. See createPipelinedDataIn.
  private val isUnixDomainSock: Boolean = conf.get(PYTHON_UNIX_DOMAIN_SOCKET_ENABLED)
  protected val tracebackDumpIntervalSeconds: Long =
    conf.get(PYTHON_WORKER_TRACEBACK_DUMP_INTERVAL_SECONDS)
  protected val killWorkerOnFlushFailure: Boolean =
     conf.get(PYTHON_DAEMON_KILL_WORKER_ON_FLUSH_FAILURE)
  protected val pipelinedEnabled: Boolean = conf.get(PYTHON_UDF_PIPELINED_EXECUTION)
  protected val pipelinedQueueDepth: Int = conf.get(PYTHON_UDF_PIPELINED_QUEUE_DEPTH)
  protected val hideTraceback: Boolean = false
  protected val simplifiedTraceback: Boolean = false
  protected val tracebackWithLocals: Boolean = false

  protected def runnerConf: Map[String, String] = Map.empty
  protected def evalConf: Map[String, String] = Map.empty

  // All the Python functions should have the same exec, version and envvars.
  protected val envVars: java.util.Map[String, String] = funcs.head.funcs.head.envVars
  protected val pythonExec: String = funcs.head.funcs.head.pythonExec
  protected val pythonVer: String = funcs.head.funcs.head.pythonVer

  protected val batchSizeForPythonUDF: Int = 100

  // WARN: Both configurations, 'spark.python.daemon.module' and 'spark.python.worker.module' are
  // for very advanced users and they are experimental. This should be considered
  // as expert-only option, and shouldn't be used before knowing what it means exactly.

  // This configuration indicates the module to run the daemon to execute its Python workers.
  private val daemonModule =
    conf.get(PYTHON_DAEMON_MODULE).map { value =>
      logInfo(
        log"Python daemon module in PySpark is set to " +
        log"[${MDC(LogKeys.VALUE, value)}] in '${MDC(LogKeys.CONFIG,
          PYTHON_DAEMON_MODULE.key)}', using this to start the daemon up. Note that this " +
          log"configuration only has an effect when '${MDC(LogKeys.CONFIG2,
            PYTHON_USE_DAEMON.key)}' is enabled and the platform is not Windows.")
      value
    }.getOrElse("pyspark.daemon")

  // This configuration indicates the module to run each Python worker.
  private val workerModule =
    conf.get(PYTHON_WORKER_MODULE).map { value =>
      logInfo(
        log"Python worker module in PySpark is set to ${MDC(LogKeys.VALUE, value)} " +
        log"in ${MDC(LogKeys.CONFIG, PYTHON_WORKER_MODULE.key)}, " +
        log"using this to start the worker up. Note that this configuration only has " +
        log"an effect when ${MDC(LogKeys.CONFIG2, PYTHON_USE_DAEMON.key)} " +
        log"is disabled or the platform is Windows.")
      value
    }.getOrElse("pyspark.worker")

  // TODO: support accumulator in multiple UDF
  protected val accumulator: PythonAccumulator = funcs.head.funcs.head.accumulator

  // Python accumulator is always set in production except in tests. See SPARK-27893
  private val maybeAccumulator: Option[PythonAccumulator] = Option(accumulator)

  // Expose a ServerSocketChannel to support method calls via socket from Python side.
  // Only relevant for tasks that are a part of barrier stage, refer
  // `BarrierTaskContext` for details.
  private[spark] var serverSocketChannel: Option[ServerSocketChannel] = None

  // Authentication helper used when serving method calls via socket from Python side.
  private lazy val authHelper = new SocketAuthHelper(conf)

  def compute(
      inputIterator: Iterator[IN],
      partitionIndex: Int,
      context: TaskContext): Iterator[OUT] = {
    val startTime = System.currentTimeMillis
    val env = SparkEnv.get

    // Log task context information at the start of computation
    logInfo(log"Starting Python task execution - ${MDC(TASK_NAME, taskIdentifier(context))}")

    // Get the executor cores and pyspark memory, they are passed via the local properties when
    // the user specified them in a ResourceProfile.
    val execCoresProp = Option(context.getLocalProperty(EXECUTOR_CORES_LOCAL_PROPERTY))
    val memoryMb = Option(context.getLocalProperty(PYSPARK_MEMORY_LOCAL_PROPERTY)).map(_.toLong)
    val localdir = env.blockManager.diskBlockManager.localDirs.map(f => f.getPath()).mkString(",")
    // If OMP_NUM_THREADS is not explicitly set, override it with the number of task cpus.
    // See SPARK-42613 for details. Use the task's own cpu amount rather than the global
    // `spark.task.cpus` so stage-level resource profiles are honored; the amount may be
    // fractional, and `cpus()` returns its ceiling (always >= 1 since the amount is
    // validated to be positive).
    if (conf.getOption("spark.executorEnv.OMP_NUM_THREADS").isEmpty) {
      envVars.put("OMP_NUM_THREADS", context.cpus().toString)
    }
    envVars.put("SPARK_LOCAL_DIRS", localdir) // it's also used in monitor thread
    if (reuseWorker) {
      envVars.put("SPARK_REUSE_WORKER", "1")
    }
    if (hideTraceback) {
      envVars.put("SPARK_HIDE_TRACEBACK", "1")
    }
    if (simplifiedTraceback) {
      envVars.put("SPARK_SIMPLIFIED_TRACEBACK", "1")
    }
    if (tracebackWithLocals) {
      envVars.put("SPARK_TRACEBACK_WITH_LOCALS", "1")
    }
    // SPARK-30299 this could be wrong with standalone mode when executor
    // cores might not be correct because it defaults to all cores on the box.
    val execCores = execCoresProp.map(_.toInt).getOrElse(conf.get(EXECUTOR_CORES))
    // The Python worker pool grows to the number of tasks that run concurrently on this executor.
    // Prefer the resource profile's max concurrent tasks (the limiting resource across cores and
    // custom resources, e.g. GPUs); fall back to the cpu-based slot count when it isn't known
    // (standalone/local without an explicit spark.executor.cores).
    val maxConcurrentTasks = Option(context.getLocalProperty(MAX_TASKS_PER_EXECUTOR_LOCAL_PROPERTY))
      .map(_.toInt)
      .getOrElse(ResourceProfile.numTasksBasedOnCores(BigDecimal(execCores), context.cpuAmount()))
    val workerMemoryMb = BasePythonRunner.getWorkerMemoryMb(memoryMb, maxConcurrentTasks)
    if (workerMemoryMb.isDefined) {
      envVars.put("PYSPARK_EXECUTOR_MEMORY_MB", workerMemoryMb.get.toString)
    }
    envVars.put("SPARK_AUTH_SOCKET_TIMEOUT", authSocketTimeout.toString)
    envVars.put("SPARK_BUFFER_SIZE", bufferSize.toString)
    if (faultHandlerEnabled) {
      envVars.put("PYTHON_FAULTHANDLER_DIR", faultHandlerLogDir.toString)
    }
    if (tracebackDumpIntervalSeconds > 0L) {
      envVars.put("PYTHON_TRACEBACK_DUMP_INTERVAL_SECONDS", tracebackDumpIntervalSeconds.toString)
    }
    if (useDaemon && killWorkerOnFlushFailure) {
      envVars.put("PYTHON_DAEMON_KILL_WORKER_ON_FLUSH_FAILURE", "1")
    }
    // allow the user to set the batch size for the BatchedSerializer on UDFs
    envVars.put("PYTHON_UDF_BATCH_SIZE", batchSizeForPythonUDF.toString)

    envVars.put("SPARK_JOB_ARTIFACT_UUID", jobArtifactUUID.getOrElse("default"))
    envVars.put("SPARK_PYTHON_RUNTIME", "PYTHON_WORKER")
    // Pipelined mode is only for UDF eval types, not NON_UDF (mapPartitions/RDD path).
    val usePipelined = pipelinedEnabled && evalType != PythonEvalType.NON_UDF
    if (usePipelined) {
      envVars.put("SPARK_PIPELINED_UDF", "1")
      envVars.put("SPARK_PIPELINED_UDF_QUEUE_DEPTH", pipelinedQueueDepth.toString)
    }

    val (worker: PythonWorker, handle: Option[PythonWorkerHandle]) = env.createPythonWorker(
      pythonExec, workerModule, daemonModule, envVars.asScala.toMap, useDaemon)
    // Whether is the worker released into idle pool or closed. When any codes try to release or
    // close a worker, they should use `releasedOrClosed.compareAndSet` to flip the state to make
    // sure there is only one winner that is going to release or close the worker.
    val releasedOrClosed = new AtomicBoolean(false)

    // Start a thread to feed the process input from our parent's iterator
    val writer = newWriter(env, worker, inputIterator, partitionIndex, context)

    context.addTaskCompletionListener[Unit] { _ =>
      if (!reuseWorker || releasedOrClosed.compareAndSet(false, true)) {
        try {
          worker.stop()
        } catch {
          case e: Exception =>
            logWarning(log"Failed to stop worker", e)
        }
      }
    }

    if (reuseWorker) {
      val key = (worker, context.taskAttemptId())
      // SPARK-35009: avoid creating multiple monitor threads for the same python worker
      // and task context
      if (PythonRunner.runningMonitorThreads.add(key)) {
        new MonitorThread(SparkEnv.get, worker, context, releasedOrClosed).start()
      }
    } else {
      new MonitorThread(SparkEnv.get, worker, context, releasedOrClosed).start()
    }

    // Both modes withhold row input until successful init receipt, so worker initialization
    // no longer overlaps upstream input production. Python's init timestamp could preserve
    // overlap but would lose the JVM receipt boundary; allowing pipelined rows before receipt
    // would lose the guarantee that failed initialization pulls no rows. Accept this ordering
    // tradeoff to keep both properties.
    val readerInput = if (usePipelined) {
      None
    } else {
      Some(new ReaderInputStream(worker, writer, handle,
        idleTimeoutSeconds, killOnIdleTimeout, context, inputEnabled = false))
    }
    val dataIn = readerInput match {
      case Some(input) => new DataInputStream(new BufferedInputStream(input, bufferSize))
      case None => createPipelinedDataIn(worker, writer, handle, context)
    }
    val stdoutIterator = newReaderIterator(
      dataIn, writer, startTime, env, worker, handle, releasedOrClosed, context, readerInput)
    if (usePipelined) {
      initializePipelinedWorker(worker, writer, stdoutIterator, context)
    }
    // Return an iterator that reads the process's stdout after initialization.
    new InterruptibleIterator(context, stdoutIterator)
  }

  /** Send setup on the writer thread while the task thread waits for init before allowing rows. */
  private[python] def initializePipelinedWorker(
      worker: PythonWorker,
      writer: Writer,
      reader: ReaderIterator,
      context: TaskContext): Unit = {
    context.killTaskIfInterrupted()
    val initComplete = new CompletableFuture[Boolean]()
    try {
      // Enter the timed read while setup is being sent: SO_TIMEOUT does not bound writes.
      writer.pipelinedWriterTask = Some(BasePythonRunner.startPipelinedWriter(
        new PipelinedWriterRunnable(worker, writer, bufferSize, context, initComplete), context))
      initComplete.complete(reader.initialize())
    } finally {
      // Also release the writer if reading init fails or the task is interrupted.
      initComplete.complete(false)
    }
  }

  /**
   * Sets up pipelined mode: switches the socket to blocking mode and configures idle timeout.
   * Returns a DataInputStream for reading output. The writer thread sends the command while
   * the task thread reads init, then waits for successful receipt before producing rows.
   */
  private[python] def createPipelinedDataIn(
      worker: PythonWorker,
      writer: Writer,
      handle: Option[PythonWorkerHandle],
      context: TaskContext): DataInputStream = {
    // Switch the channel to blocking mode for true full-duplex I/O.
    // The channel is left in blocking mode after the task completes; with worker reuse
    // enabled the worker is returned to the idle pool, so PythonWorkerFactory.create()
    // normalizes it back to non-blocking before handing it to the next task
    // (SPARK-57931). Without that, a later task on the non-pipelined selector path would
    // NPE on worker.selector because refresh() only opens a selector in non-blocking mode.
    // Must close the selector first because configureBlocking() fails
    // if the channel is registered with a selector (IllegalBlockingModeException).
    if (worker.selectionKey != null) {
      worker.selectionKey.cancel()
    }
    if (worker.selector != null) {
      worker.selector.close()
    }
    worker.channel.configureBlocking(true)
    worker.refresh() // re-initializes (no selector in blocking mode)

    // Unix domain socket channels expose no java.net.Socket, so socket() throws
    // UnsupportedOperationException and SO_TIMEOUT-based idle detection is unavailable.
    // Fall back to reading straight from the channel (no idle timeout), matching how sync
    // mode also guards its setSoTimeout calls behind !isUnixDomainSock.
    if (isUnixDomainSock) {
      return new DataInputStream(new BufferedInputStream(
        Channels.newInputStream(worker.channel), bufferSize))
    }

    // Set socket read timeout for idle timeout detection in pipelined mode.
    // Always set explicitly (including 0 = no timeout) because reused workers may
    // retain a stale SO_TIMEOUT from a previous task that had a different setting.
    // The config limits the idle timeout to what fits in an Int of milliseconds; toIntExact
    // fails instead of wrapping around if that ever stops holding.
    worker.channel.socket().setSoTimeout(
      Math.toIntExact(TimeUnit.SECONDS.toMillis(idleTimeoutSeconds)))

    // Wrap the socket InputStream to handle idle timeout, matching sync mode behavior:
    // - Log warning on each timeout
    // - If killOnIdleTimeout=true: kill worker, then throw PythonWorkerException once the
    //   read ends or fails
    // - If killOnIdleTimeout=false: log only, retry read (continue waiting)
    val idleTimeoutHandler = new IdleTimeoutHandler(
      worker, handle, idleTimeoutSeconds, killOnIdleTimeout, Some(context), logName)
    // So that the reader can tell a writer that failed because of the kill; see
    // `ReaderIterator.throwIfWriterFailed`.
    writer.pipelinedIdleTimeoutHandler = Some(idleTimeoutHandler)
    val socketInput = new InputStream {
      private val inner = worker.channel.socket().getInputStream
      override def read(): Int = idleTimeoutHandler.readBlocking(inner.read())
      override def read(b: Array[Byte], off: Int, len: Int): Int =
        idleTimeoutHandler.readBlocking(inner.read(b, off, len))
    }
    new DataInputStream(new BufferedInputStream(socketInput, bufferSize))
  }

  protected def newWriter(
      env: SparkEnv,
      worker: PythonWorker,
      inputIterator: Iterator[IN],
      partitionIndex: Int,
      context: TaskContext): Writer

  protected def newReaderIterator(
      stream: DataInputStream,
      writer: Writer,
      startTime: Long,
      env: SparkEnv,
      worker: PythonWorker,
      handle: Option[PythonWorkerHandle],
      releasedOrClosed: AtomicBoolean,
      context: TaskContext,
      readerInput: Option[ReaderInputStream]): ReaderIterator

  /**
   * Responsible for writing the data from the PythonRDD's parent iterator to the
   * Python process.
   */
  abstract class Writer(
      env: SparkEnv,
      worker: PythonWorker,
      inputIterator: Iterator[IN],
      partitionIndex: Int,
      context: TaskContext) {

    @volatile private var _exception: Throwable = _
    @volatile private var _failedWritingToWorker: Boolean = false

    private val pythonIncludes = funcs.flatMap(_.funcs.flatMap(_.pythonIncludes.asScala)).toSet
    private val broadcastVars = funcs.flatMap(_.funcs.flatMap(_.broadcastVars.asScala))

    /** Contains the throwable thrown while writing the parent iterator to the Python process. */
    def exception: Option[Throwable] = Option(_exception)

    /**
     * Whether `exception` is an I/O failure of a write to the socket of the Python worker, as
     * opposed to a failure to produce the input or a write to a channel that this side closed.
     * Used to attribute pipelined writer failures to an idle-timeout kill.
     */
    def failedWritingToWorker: Boolean = _failedWritingToWorker

    /**
     * Records a throwable observed by an external collaborator (e.g. the pipelined writer).
     *
     * @param whileWritingToWorker whether `t` is an I/O failure of a write to the socket of the
     *                             Python worker.
     */
    private[python] def setException(t: Throwable, whileWritingToWorker: Boolean): Unit = {
      // Set the flag first, so that a reader that sees the exception also sees the flag.
      _failedWritingToWorker = whileWritingToWorker
      _exception = t
    }

    /**
     * The handler of the idle timeout of the stream that reads from the worker in pipelined
     * mode, if it has one. It is set and used only on the thread that reads from the worker.
     */
    private[python] var pipelinedIdleTimeoutHandler: Option[IdleTimeoutHandler] = None

    /**
     * The task that runs this writer in pipelined mode, on a thread of its own. It is set and
     * used only on the thread that reads from the worker.
     */
    private[python] var pipelinedWriterTask: Option[BasePythonRunner.PipelinedWriterTask] = None

    /**
     * Writes a command section to the stream connected to the Python worker.
     */
    protected def writeCommand(dataOut: DataOutputStream): Unit

    /**
     * Writes input data to the stream connected to the Python worker.
     * Returns true if any data was written to the stream, false if the input is exhausted.
     */
    def writeNextInputToStream(dataOut: DataOutputStream): Boolean

    def open(outputStream: DataOutputStream): Unit = Utils.logUncaughtExceptions {
      var writingToWorker = false
      val isUnixDomainSock = authHelper.conf.get(PYTHON_UNIX_DOMAIN_SOCKET_ENABLED)
      lazy val sockPath = new File(
        authHelper.conf.get(PYTHON_UNIX_DOMAIN_SOCKET_DIR)
          .getOrElse(System.getProperty("java.io.tmpdir")),
        s".${UUID.randomUUID()}.sock")
      try {
        // Buffer the initialization message, and send it together with its length.
        val buffer = new ByteArrayOutputStream()
        val dataOut = new DataOutputStream(buffer)

        // Partition index
        dataOut.writeInt(partitionIndex)

        PythonWorkerUtils.writePythonVersion(pythonVer, dataOut)

        // Init a ServerSocket to accept method calls from Python side.
        val isBarrier = context.isInstanceOf[BarrierTaskContext]
        if (isBarrier) {
          if (isUnixDomainSock) {
            serverSocketChannel = Some(ServerSocketChannel.open(StandardProtocolFamily.UNIX))
            sockPath.deleteOnExit()
            serverSocketChannel.get.bind(UnixDomainSocketAddress.of(sockPath.getPath))
          } else {
            serverSocketChannel = Some(ServerSocketChannel.open())
            serverSocketChannel.foreach(_.bind(
              new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 1))
            // A call to accept() for ServerSocket shall block infinitely.
            serverSocketChannel.foreach(_.socket().setSoTimeout(0))
          }

          new Thread("accept-connections") {
            setDaemon(true)

            override def run(): Unit = {
              while (serverSocketChannel.get.isOpen()) {
                var sock: SocketChannel = null
                try {
                  sock = serverSocketChannel.get.accept()
                  // Wait for function call from python side.
                  if (!isUnixDomainSock) sock.socket().setSoTimeout(10000)
                  authHelper.authClient(sock)
                  val input = new DataInputStream(Channels.newInputStream(sock))
                  val requestMethod = input.readInt()
                  // The BarrierTaskContext function may wait infinitely, socket shall not timeout
                  // before the function finishes.
                  if (!isUnixDomainSock) sock.socket().setSoTimeout(0)
                  requestMethod match {
                    case BarrierTaskContextMessageProtocol.BARRIER_FUNCTION =>
                      barrierAndServe(requestMethod, sock)
                    case BarrierTaskContextMessageProtocol.ALL_GATHER_FUNCTION =>
                      val message = PythonWorkerUtils.readUTF(input)
                      barrierAndServe(requestMethod, sock, message)
                    case _ =>
                      val out = new DataOutputStream(new BufferedOutputStream(
                        Channels.newOutputStream(sock)))
                      writeUTF(BarrierTaskContextMessageProtocol.ERROR_UNRECOGNIZED_FUNCTION, out)
                  }
                } catch {
                  case _: AsynchronousCloseException =>
                    // Ignore to make less noisy. These will be closed when tasks
                    // are finished by listeners.
                    if (isUnixDomainSock) sockPath.delete()
                } finally {
                  if (sock != null) {
                    sock.close()
                  }
                }
              }
            }
          }.start()
        }
        var boundPort: Int = -1
        if (isBarrier) {
          // Close ServerSocket on task completion.
          serverSocketChannel.foreach { server =>
            context.addTaskCompletionListener[Unit] { _ =>
              server.close()
              if (isUnixDomainSock) sockPath.delete()
            }
          }
          if (isUnixDomainSock) {
            logDebug(s"Started ServerSocket on with Unix Domain Socket $sockPath.")
          } else {
            boundPort = serverSocketChannel.map(_.socket().getLocalPort).getOrElse(-1)
            if (boundPort == -1) {
              val message = "ServerSocket failed to bind to Java side."
              logError(message)
              throw new SparkException(message)
            }
            logDebug(s"Started ServerSocket on port $boundPort.")
          }
        }

        // Write out the TaskContextInfo
        PythonWorkerUtils.writeTaskContext(
          context,
          if (isUnixDomainSock) Left(sockPath.getPath) else Right(boundPort),
          if (isUnixDomainSock) None else Some(authHelper.secret),
          dataOut
        )

        PythonWorkerUtils.writeSparkFiles(jobArtifactUUID, pythonIncludes, dataOut)
        PythonWorkerUtils.writeBroadcasts(broadcastVars, worker, env, dataOut)

        dataOut.writeInt(evalType)
        PythonWorkerUtils.writeConf(runnerConf, dataOut)
        PythonWorkerUtils.writeConf(evalConf, dataOut)
        writeCommand(dataOut)

        dataOut.flush()

        // The initialization message is complete, write it to the stream with its length.
        val messageBytes = buffer.toByteArray
        writingToWorker = true
        outputStream.writeInt(SpecialLengths.START_OF_INIT_MESSAGE)
        outputStream.writeInt(messageBytes.length)
        outputStream.write(messageBytes)
        outputStream.flush()
      } catch {
        case t: Throwable if NonFatal(t) || t.isInstanceOf[Exception] =>
          if (context.isCompleted() || context.isInterrupted()) {
            logDebug("Exception/NonFatal Error thrown after task completion (likely due to " +
              "cleanup)", t)
            if (worker.channel.isConnected) {
              Utils.tryLog(worker.channel.shutdownOutput())
            }
          } else {
            // We must avoid throwing exceptions/NonFatals here, because the thread uncaught
            // exception handler will kill the whole executor (see
            // org.apache.spark.executor.Executor).
            val peerFailure = t match {
              case e: IOException => writingToWorker && isFailureOfPeer(e)
              case _ => false
            }
            setException(t, whileWritingToWorker = peerFailure)
            if (worker.channel.isConnected) {
              Utils.tryLog(worker.channel.shutdownOutput())
            }
          }
      }
    }

    def close(dataOut: DataOutputStream): Unit = {
      dataOut.writeInt(SpecialLengths.END_OF_STREAM)
      dataOut.flush()
    }

    /**
     * Gateway to call BarrierTaskContext methods.
     */
    def barrierAndServe(requestMethod: Int, sock: SocketChannel, message: String = ""): Unit = {
      require(
        serverSocketChannel.isDefined,
        "No available ServerSocket to redirect the BarrierTaskContext method call."
      )
      val out = new DataOutputStream(new BufferedOutputStream(Channels.newOutputStream(sock)))
      try {
        val messages = requestMethod match {
          case BarrierTaskContextMessageProtocol.BARRIER_FUNCTION =>
            context.asInstanceOf[BarrierTaskContext].barrier()
            Array(BarrierTaskContextMessageProtocol.BARRIER_RESULT_SUCCESS)
          case BarrierTaskContextMessageProtocol.ALL_GATHER_FUNCTION =>
            context.asInstanceOf[BarrierTaskContext].allGather(message)
        }
        out.writeInt(messages.length)
        messages.foreach(writeUTF(_, out))
      } catch {
        case e: SparkException =>
          writeUTF(e.getMessage, out)
      } finally {
        out.close()
      }
    }

    def writeUTF(str: String, dataOut: DataOutputStream): Unit = {
      PythonWorkerUtils.writeUTF(str, dataOut)
    }
  }

  abstract class ReaderIterator(
      stream: DataInputStream,
      writer: Writer,
      startTime: Long,
      env: SparkEnv,
      worker: PythonWorker,
      handle: Option[PythonWorkerHandle],
      releasedOrClosed: AtomicBoolean,
      context: TaskContext,
      readerInput: Option[ReaderInputStream])
    extends Iterator[OUT] {

    private var nextObj: OUT = _
    private var eos = false
    private var initialized = false
    private var initResponseTimeMs = 0L

    private lazy val initResponse = Try {
      val error = BasePythonRunner.readInitResponseFrame(stream)
      initResponseTimeMs = System.currentTimeMillis()
      if (error.isEmpty) {
        readerInput.foreach(_.enableInput())
      }
      error
    }

    // Track batches and data size for logging
    protected var batchesProcessed: Long = 0
    protected var totalDataReceived: Long = 0

    override def hasNext: Boolean = nextObj != null || {
      if (!eos) {
        if (!initialized) {
          handleInitResponse()
        }
        nextObj = read()
        hasNext
      } else {
        false
      }
    }

    override def next(): OUT = {
      if (hasNext) {
        val obj = nextObj
        nextObj = null.asInstanceOf[OUT]
        obj
      } else {
        Iterator.empty.next()
      }
    }

    /**
     * Reads next object from the stream.
     * When the stream reaches end of data, needs to process the following sections,
     * and then returns null.
     */
    protected def read(): OUT

    /** Complete init before row production; report failures on the consumer's first pull. */
    private[python] def initialize(): Boolean = initResponse.toOption.exists(_.isEmpty)

    /**
     * Waits for the worker's init response, which precedes all of its output, and throws the
     * error the worker reports if it failed to initialize. No output follows an init error.
     */
    private def handleInitResponse(): Unit = {
      throwIfWriterFailed()
      try {
        initResponse.get.foreach { error =>
          logDebug(s"Python worker failed to initialize with ${error.errorClass} " +
            s"(payload error: ${error.isPayloadError}) - ${taskIdentifier(context)}")
          throw newPythonException(error.traceback)
        }
      } catch handleException
      initialized = true
    }

    protected def handleMetricsData(): Unit = {
      val workerMetrics = BasePythonRunner.readWorkerMetrics(stream)
      def requiredMetric(name: String): Long = workerMetrics.getOrElse(name,
        throw new SparkException(s"Missing Python worker metric: $name"))

      // Read required inputs before updating any SQL or task metrics.
      val bootTime = requiredMetric("bootTimestampMs")
      val initTime = requiredMetric("initTimestampMs")
      val finishTime = requiredMetric("finishTimestampMs")
      val pythonExecutionDurationMs = requiredMetric("pythonExecutionDurationMs")
      val memoryBytesSpilled = requiredMetric("memoryBytesSpilled")
      val diskBytesSpilled = requiredMetric("diskBytesSpilled")

      // A reused Python worker records bootTime before waiting for this task, so it can precede
      // startTime. Use the later timestamp to exclude the worker's idle time from initialization.
      val pythonWorkerInitializationStartTime = math.max(startTime, bootTime)
      val boot = pythonWorkerInitializationStartTime - startTime
      val init = initResponseTimeMs - pythonWorkerInitializationStartTime
      val total = finishTime - startTime
      val finish = finishTime - initTime
      val calculatedMetrics = Map(
        "pythonBootTime" -> boot,
        "pythonInitTime" -> init,
        "pythonTotalTime" -> total,
        "pythonProcessingTime" -> pythonExecutionDurationMs)
      // Select registered report values; calculated timings take precedence over raw aliases.
      val sqlMetrics = workerMetrics.filter { case (name, _) => metrics.contains(name) } ++
        calculatedMetrics

      // Format data size for readability
      val dataKB = totalDataReceived / 1024.0
      val dataMB = dataKB / 1024.0
      val dataStr = if (dataMB >= 1.0) {
        f"$dataMB%.2f MB"
      } else {
        f"$dataKB%.2f KB"
      }

      logInfo(log"Times: total = ${MDC(TOTAL_TIME, total)}, " +
        log"boot = ${MDC(TIME, boot)}, init = ${MDC(TIME, init)}, " +
        log"finish = ${MDC(TIME, finish)} - " +
        log"Batches: ${MDC(COUNT, batchesProcessed)}, Data: ${MDC(SIZE, dataStr)} - " +
        log"${MDC(TASK_NAME, taskIdentifier(context))}")
      sqlMetrics.foreach { case (name, value) =>
        metrics.get(name).foreach(_.add(value))
      }
      context.taskMetrics().incMemoryBytesSpilled(memoryBytesSpilled)
      context.taskMetrics().incDiskBytesSpilled(diskBytesSpilled)
    }

    protected def handlePythonException(): PythonException = {
      // Signals that an exception has been thrown in python
      newPythonException(PythonWorkerUtils.readUTF(stream))
    }

    private def newPythonException(traceback: String): PythonException = {
      val msg = "An exception was thrown from the Python worker"
      new PythonException(
        errorClass = "PYTHON_EXCEPTION",
        messageParameters = Map("msg" -> msg, "traceback" -> traceback),
        cause = writer.exception.orNull)
    }

    protected def handleEndOfDataSection(): Unit = {
      // We've finished the data section of the output, but we can still
      // read some accumulator updates:
      PythonWorkerUtils.receiveAccumulatorUpdates(maybeAccumulator, stream)

      // Check whether the worker is ready to be re-used.
      if (stream.readInt() == SpecialLengths.END_OF_STREAM) {
        if (reuseWorker && pipelinedWriterLeftWorkerReusable() &&
            releasedOrClosed.compareAndSet(false, true)) {
          env.releasePythonWorker(
            pythonExec, workerModule, daemonModule, envVars.asScala.toMap, worker)
        }
      }
      eos = true
    }

    /**
     * Whether the worker can be released for reuse as far as the pipelined writer is concerned.
     * Always true without a pipelined writer.
     *
     * The worker has read all its input at this point, but the thread of the pipelined writer
     * may not have returned from its last write to the channel of the worker yet. Task
     * completion interrupts a writer that is still running, and an interrupt during a write to
     * the channel closes the channel. If the worker were already in the idle pool, the next
     * task to take it, possibly a concurrent one that is already using it, would then fail
     * with a ClosedChannelException. So this waits for the writer to exit first, after which
     * it is not interrupted anymore, and checks that it left the channel open.
     *
     * The writer has nothing left to write, so it exits right away. If it does not, or if this
     * thread is interrupted, the worker is not released, and is stopped when the task completes.
     */
    private def pipelinedWriterLeftWorkerReusable(): Boolean = {
      writer.pipelinedWriterTask.forall { writerTask =>
        val exited = try {
          writerTask.awaitExitWithoutInterrupt(
            BasePythonRunner.pipelinedWriterExitBeforeReleaseTimeoutMs)
        } catch {
          case _: InterruptedException =>
            Thread.currentThread().interrupt()
            false
        }
        if (!exited) {
          logWarning(log"The pipelined Python writer of " +
            log"${MDC(TASK_NAME, taskIdentifier(context))} has not exited after the worker " +
            log"finished; not reusing the worker.")
        }
        exited && worker.channel.isOpen
      }
    }

    /**
     * Throws the failure of the writer, if it has recorded one. A `read()` calls this before
     * it reads from the worker, so that it does not read on after the writer failed: the
     * writer shuts down its output then, and a worker that takes the end of its input as the
     * end of the data could finish normally.
     *
     * No read has failed at this point, so the idle timeout kill cannot show up as the failure
     * of the reader the way it does in `handleException`. A read can also return output that
     * the worker sent just before it was killed. If the pipelined writer failed writing to the
     * worker and the idle timeout handler of the stream has killed the worker, this throws the
     * idle timeout error instead, with the failure of the writer as suppressed.
     */
    protected def throwIfWriterFailed(): Unit = {
      writer.exception.foreach { writerException =>
        // As in `handleException`, the flag is read only after the exception was seen.
        val idleTimeout = if (writer.failedWritingToWorker) {
          writer.pipelinedIdleTimeoutHandler.flatMap(_.errorIfKilled())
        } else {
          None
        }
        idleTimeout match {
          case Some(killed) =>
            killed.addSuppressed(writerException)
            throw killed
          case None =>
            throw writerException
        }
      }
    }

    protected val handleException: PartialFunction[Throwable, OUT] = {
      case e: Exception if context.isInterrupted() =>
        logDebug("Exception thrown after task interruption", e)
        throw new TaskKilledException(context.getKillReason().getOrElse("unknown reason"))

      case e: Exception if writer.exception.isDefined =>
        val writerException = writer.exception.get
        e match {
          // The flag is read only after the exception was seen, which makes this consistent
          // with a writer that fails concurrently; see `Writer.setException`.
          case killed: PythonWorkerException if writer.failedWritingToWorker =>
            // The worker was killed because of the idle timeout while the pipelined writer
            // was still sending input to it, so the writer failed as well. That failure is a
            // result of the kill and not its cause: report the idle timeout. A writer that
            // failed to produce the input takes precedence instead, since the worker may have
            // stopped responding because of it.
            // A read that calls itself passes the same exception through here once per level.
            if (!killed.getSuppressed.contains(writerException)) {
              killed.addSuppressed(writerException)
            }
            throw killed

          case _ =>
            logError(log"Python worker exited unexpectedly (crashed) - " +
              log"${MDC(TASK_NAME, taskIdentifier(context))}", e)
            logError(log"This may have been caused by a prior exception - " +
              log"${MDC(TASK_NAME, taskIdentifier(context))}",
              writerException)
            throw writerException
        }

      case e: IOException if !faultHandlerEnabled =>
        throw new SparkException(
          s"Python worker exited unexpectedly (crashed). " +
            "Consider setting 'spark.sql.execution.pyspark.udf.faulthandler.enabled' or" +
            s"'${PYTHON_WORKER_FAULTHANLDER_ENABLED.key}' configuration to 'true' for " +
            "the better Python traceback.", e)

      case e: IOException =>
        throw new SparkException(
          withTerminationDiagnostics("Python worker exited unexpectedly (crashed)", handle), e)
    }
  }

  /**
   * It is necessary to have a monitor thread for python workers if the user cancels with
   * interrupts disabled. In that case we will need to explicitly kill the worker, otherwise the
   * threads can block indefinitely.
   */
  class MonitorThread(
      env: SparkEnv,
      worker: PythonWorker,
      context: TaskContext,
      releasedOrClosed: AtomicBoolean)
    extends Thread(s"Worker Monitor for $pythonExec") {

    /** How long to wait before killing the python worker if a task cannot be interrupted. */
    private val taskKillTimeout = env.conf.get(PYTHON_TASK_KILL_TIMEOUT)

    setDaemon(true)

    private def monitorWorker(): Unit = {
      // Kill the worker if it is interrupted, checking until task completion.
      // TODO: This has a race condition if interruption occurs, as completed may still become true.
      while (!context.isInterrupted() && !context.isCompleted()) {
        Thread.sleep(2000)
      }
      if (!context.isCompleted()) {
        Thread.sleep(taskKillTimeout)
        if (!context.isCompleted() && releasedOrClosed.compareAndSet(false, true)) {
          try {
            logWarning(log"Incomplete task interrupted: Attempting to kill Python Worker - " +
              log"${MDC(TASK_NAME, taskIdentifier(context))}")
            env.destroyPythonWorker(
              pythonExec, workerModule, daemonModule, envVars.asScala.toMap, worker)
          } catch {
            case e: Exception =>
              logError(log"Exception when trying to kill worker - " +
                log"${MDC(TASK_NAME, taskIdentifier(context))}", e)
          }
        }
      }
    }

    override def run(): Unit = {
      try {
        monitorWorker()
      } finally {
        if (reuseWorker) {
          val key = (worker, context.taskAttemptId())
          PythonRunner.runningMonitorThreads.remove(key)
        }
      }
    }
  }

  class ReaderInputStream(
      worker: PythonWorker,
      writer: Writer,
      handle: Option[PythonWorkerHandle],
      idleTimeoutSeconds: Long,
      killOnIdleTimeout: Boolean,
      context: TaskContext,
      private var inputEnabled: Boolean = true) extends InputStream {
    private[this] var writerIfbhThreadLocalValue: Object = null
    private[this] val temp = new Array[Byte](1)
    private[this] val bufferStream = new DirectByteBufferOutputStream()
    // The writer gets `bufferStream` only through this stream. Arrow writers write through an
    // interruptible channel, so a task kill that interrupts this thread closes the stream they
    // write to on the killing thread; that must not free `bufferStream` under the writer. It is
    // freed only on this thread, by `writeAdditionalInputToPythonWorker()`, once all input is
    // sent or when writing fails. See `CloseShieldOutputStream`.
    private[this] val writerStream = new CloseShieldOutputStream(bufferStream)
    /**
     * Buffers data to be written to the Python worker until the socket is
     * available for write.
     * A best-effort attempt is made to not grow the buffer beyond "spark.buffer.size". See
     * `writeBufferedInputToPythonWorker()` for details.
     */
    private[this] var buffer: ByteBuffer = _
    private[this] var hasInput = true

    writer.open(new DataOutputStream(writerStream))
    buffer = bufferStream.toByteBuffer

    /** Allow row production after the caller finishes reading the init response. */
    private[python] def enableInput(): Unit = {
      inputEnabled = true
    }

    override def read(): Int = {
      val n = read(temp)
      if (n <= 0) {
        -1
      } else {
        // Signed byte to unsigned integer
        temp(0) & 0xff
      }
    }

    private[this] val idleTimeoutHandler = new IdleTimeoutHandler(
      worker, handle, idleTimeoutSeconds, killOnIdleTimeout, Some(context), logName)

    override def read(b: Array[Byte], off: Int, len: Int): Int = {
      // The code below manipulates the InputFileBlockHolder thread local in order
      // to prevent behavior changes in the input_file_name() expression due to the switch from
      // multi-threaded to single-threaded Python execution (SPARK-44705).
      //
      // Prior to that change, scan operations feeding into PythonRunner would be evaluated in
      // "writer" threads that were child threads of the main task thread. As a result, when
      // a scan operation hit end-of-input and called InputFileBlockHolder.unset(), the effects
      // of unset() would only occur in the writer thread and not the main task thread: this
      // meant that code "downstream" of a PythonRunner would continue to observe the writer's
      // last pre-unset() value (i.e. the last read filename).
      //
      // Switching to a single-threaded Python runner changed this behavior: now, unset() would
      // impact operators both upstream and downstream of the PythonRunner and this would cause
      // unset()'s effects to be immediately visible to downstream operators, in turn causing the
      // input_file_name() expression to return empty filenames in situations where it previously
      // would have returned the last non-empty filename.
      //
      // To avoid this behavior change, the code below simulates the behavior of the
      // InputFileBlockHolder's inheritable thread local:
      //
      //  - Detect whether code that previously would have run in the writer thread has changed
      //    the thread local value itself. Note that the thread local holds a mutable
      //    AtomicReference, so the thread local's value only changes objects when unset() is
      //    called.
      //  - If an object change was detected, then henceforth we will swap between the "main"
      //    and "writer" thread local values when context switching between upstream and
      //    downstream operator execution.
      //
      // This issue is subtle and several other alternative approaches were considered
      val buf = ByteBuffer.wrap(b, off, len)
      if (inputEnabled && hasInput &&
          (worker.selectionKey.interestOps() & SelectionKey.OP_WRITE) == 0) {
        worker.selectionKey.interestOps(SelectionKey.OP_READ | SelectionKey.OP_WRITE)
      }
      var n = 0
      while (n == 0) {
        idleTimeoutHandler.select(hasInput || buffer.hasRemaining)
        if (worker.selectionKey.isReadable) {
          n = idleTimeoutHandler.read(buf)
          if (!inputEnabled && n != 0) {
            worker.selectionKey.interestOps(SelectionKey.OP_READ)
          }
        }
        if (worker.selectionKey.isWritable && (inputEnabled ||
            (n == 0 && (worker.selectionKey.interestOps() & SelectionKey.OP_WRITE) != 0))) {
          val mainIfbhThreadLocalValue = InputFileBlockHolder.getThreadLocalValue()
          // Check whether the writer's thread local value has diverged from its parent's value:
          if (writerIfbhThreadLocalValue eq null) {
            // Default case (which is why it appears first): the writer's thread local value
            // is the same object as the main code, so no need to swap before executing the
            // writer code.
            try {
              // Execute the writer code:
              writeAdditionalInputToPythonWorker()
            } finally {
              // Check whether the writer code changed the thread local value:
              val maybeNewIfbh = InputFileBlockHolder.getThreadLocalValue()
              if (maybeNewIfbh ne mainIfbhThreadLocalValue) {
                // The writer thread change the thread local, so henceforth we need to
                // swap. Store the writer thread's value and restore the old main thread
                // value:
                writerIfbhThreadLocalValue = maybeNewIfbh
                InputFileBlockHolder.setThreadLocalValue(mainIfbhThreadLocalValue)
              }
            }
          } else {
            // The writer thread and parent thread have different values, so we must swap
            // them when switching between writer and parent code:
            try {
              // Swap in the writer value:
              InputFileBlockHolder.setThreadLocalValue(writerIfbhThreadLocalValue)
              try {
                // Execute the writer code:
                writeAdditionalInputToPythonWorker()
              } finally {
                // Store an updated writer thread value:
                writerIfbhThreadLocalValue = InputFileBlockHolder.getThreadLocalValue()
              }
            } finally {
              // Restore the main thread's value:
              InputFileBlockHolder.setThreadLocalValue(mainIfbhThreadLocalValue)
            }
          }
        }
      }
      n
    }

    private var lastFlushTime = System.nanoTime()

    /**
     * Returns false if `timelyFlushEnabled` is disabled.
     *
     * Otherwise, returns true if `buffer` should be flushed before any additional data is
     * written to it.
     * For small input rows the data might stay in the buffer for long before it is sent to the
     * Python worker. We should flush the buffer periodically so that the downstream can make
     * continued progress.
     */
    private def shouldFlush(): Boolean = {
      if (!timelyFlushEnabled) {
        false
      } else {
        val currentTime = System.nanoTime()
        if (currentTime - lastFlushTime > timelyFlushTimeoutNanos) {
          lastFlushTime = currentTime
          bufferStream.size() > 0
        } else {
          false
        }
      }
    }

    private def writeAdditionalInputToPythonWorker(): Unit = {
      try {
        if (!inputEnabled) {
          idleTimeoutHandler.write(buffer)
          if (!buffer.hasRemaining) {
            worker.selectionKey.interestOps(SelectionKey.OP_READ)
          }
        } else {
          writeBufferedInputToPythonWorker()
        }
      } catch {
        case t: Throwable =>
          // Writing failed or the task was killed mid-write, so the close at the end of
          // `writeBufferedInputToPythonWorker()` is never reached. Free the buffer here, on the
          // thread that writes into it, instead of leaving it to GC. `buffer` may be null or
          // still point into that memory, so replace it with an empty one: a later call then
          // fails fast in `bufferStream` instead of touching the freed memory.
          buffer = ByteBuffer.allocate(0)
          bufferStream.close()
          throw t
      }
    }

    /**
     * Reads input data from `writer.inputIterator` into `buffer` and writes the buffer to the
     * Python worker if the socket is available for writing.
     */
    private def writeBufferedInputToPythonWorker(): Unit = {
      var acceptsInput = true
      while (acceptsInput && (hasInput || buffer.hasRemaining)) {
        if (!buffer.hasRemaining && hasInput) {
          // No buffered data is available. Try to read input into the buffer.
          bufferStream.reset()
          // Set the `buffer` to null to make it eligible for GC
          buffer = null

          val dataOut = new DataOutputStream(writerStream)
          // Try not to grow the buffer much beyond `bufferSize`. This is inevitable for large
          // input rows.
          while (bufferStream.size() < bufferSize && hasInput && !shouldFlush()) {
            hasInput = writer.writeNextInputToStream(dataOut)
          }
          if (!hasInput) {
            // Reached the end of the input.
            writer.close(dataOut)
          }
          buffer = bufferStream.toByteBuffer
        }

        // Try to write as much buffered data as possible to the socket.
        while (buffer.hasRemaining && acceptsInput) {
          val n = idleTimeoutHandler.write(buffer)
          acceptsInput = n > 0
        }
      }

      if (!hasInput && !buffer.hasRemaining) {
        // We no longer have any data to write to the socket.
        worker.selectionKey.interestOps(SelectionKey.OP_READ)
        bufferStream.close()
      }
    }
  }

  /**
   * A dedicated thread that serializes input data and writes it directly to the Python worker
   * socket in blocking mode. The task main thread simultaneously reads output from the same
   * socket. TCP sockets are full-duplex, so concurrent read() and write() from different
   * threads is safe -- they operate on independent OS-level buffers.
   * This writer sends setup, then waits for the task thread's successful init receipt before rows.
   *
   * After initialization, input and output run in parallel without inter-thread queues or locks:
   *   Writer Thread:  serialize batch N  ->  channel.write(batch N)    [blocking]
   *   Reader Thread:  channel.read(output N-1)                        [blocking]
   *   Python:         read batch N-1  ->  compute  ->  write output  ->  read batch N
   *
   * Deadlock safety: Python's UDF loop is "read input -> compute -> write output -> repeat".
   * As long as the reader thread is consuming Python's output (freeing Python's send buffer),
   * Python will eventually consume input from the socket (freeing the JVM's send buffer for
   * the writer thread). The reader thread is always actively reading because the task's
   * downstream operators pull output on demand.
   *
   * Unlike the old WriterThread (removed in SPARK-44705), this design uses a blocking socket
   * in full-duplex mode rather than two threads competing on the same blocking socket with
   * shared mutable state. The old design's deadlocks were caused by complex interactions
   * with vectorized readers and monitor threads, not by the fundamental read/write split.
   */
  class PipelinedWriterRunnable(
      worker: PythonWorker,
      writer: Writer,
      bufferSize: Int,
      context: TaskContext,
      initComplete: CompletableFuture[Boolean])
    extends Runnable {

    // Capture InputFileBlockHolder from the task thread so we can propagate it
    // to the writer pool thread. This is needed because upstream scan operators
    // set InputFileBlockHolder via InheritableThreadLocal, but pool threads
    // don't inherit from the task thread.
    private val parentInputFileBlockHolder = InputFileBlockHolder.getThreadLocalValue()

    // Whether a write to the socket of the worker failed. Only the writer thread uses it.
    private var failedInSocketWrite = false

    override def run(): Unit = {
      var bufferStream: DirectByteBufferOutputStream = null
      try {
        // Propagate TaskContext and InputFileBlockHolder to the pool thread so that
        // upstream operators work correctly.
        TaskContext.setTaskContext(context)
        InputFileBlockHolder.setThreadLocalValue(parentInputFileBlockHolder)
        context.killTaskIfInterrupted()
        writer.open(new DataOutputStream(
          new BufferedOutputStream(Channels.newOutputStream(worker.channel), bufferSize)))
        if (writer.exception.isDefined || !initComplete.get() || context.isCompleted() ||
            context.isInterrupted()) {
          return
        }
        bufferStream = new DirectByteBufferOutputStream(bufferSize)
        // The writer writes through a stream that does not close bufferStream: the Arrow writers
        // write through an interruptible channel, which the thread stopping this writer would
        // otherwise close, freeing the buffer while this thread still copies into it (see
        // CloseShieldOutputStream). bufferStream is closed only in the finally below.
        val writerStream = new CloseShieldOutputStream(bufferStream)
        var dataOut = new DataOutputStream(writerStream)

        // Write input data in a loop, batching into buffers of ~bufferSize.
        var hasInput = true
        while (hasInput && !Thread.currentThread().isInterrupted) {
          hasInput = writer.writeNextInputToStream(dataOut)
          if (bufferStream.size() >= bufferSize || !hasInput) {
            if (!hasInput) {
              writer.close(dataOut)
            }
            flushToSocket(bufferStream)
            // Like ReaderInputStream, use a new stream for every buffer. The writers measure
            // pythonDataSent with DataOutputStream.size(), which saturates at Int.MaxValue.
            dataOut = new DataOutputStream(writerStream)
          }
        }
      } catch {
        case _: InterruptedException =>
          // Interrupted by the task completion listener that stops the writer.
          Thread.currentThread().interrupt()
        case _: java.nio.channels.ClosedByInterruptException =>
          // Interrupted the same way, during a write to an interruptible channel, which the JDK
          // closes: worker.channel in flushToSocket, or the Channels.newChannel(dataOut) that the
          // Arrow writers write through, in which case the socket stays open (see
          // CloseShieldOutputStream).
          Thread.currentThread().interrupt()
        case t: Throwable =>
          // InterruptedException and ClosedByInterruptException are matched above; what
          // remains here is genuine failure that needs to be propagated to the
          // reader through writer.exception + a socket EOF.
          writer.setException(t, whileWritingToWorker = failedInSocketWrite)
          // Shut down the socket output so Python receives EOF and terminates.
          // This unblocks the reader thread which is waiting on socket input:
          // Python will exit, closing its end of the socket, causing the reader's
          // read() to return -1. The ReaderIterator will then check writer.exception
          // and propagate the failure.
          if (worker.channel.isConnected) {
            Utils.tryLog(worker.channel.shutdownOutput())
          }
          // Also rethrow a fatal error (e.g. OutOfMemoryError) so that PipelinedWriterTask
          // logs it. It is then reported twice, by that log on this thread and by the reader
          // rethrowing it on the task thread; passing it to the reader is what keeps the task
          // from waiting for the Python worker with no cause recorded.
          if (!NonFatal(t)) {
            throw t
          }
      } finally {
        TaskContext.unset()
        InputFileBlockHolder.unset()
        if (bufferStream != null) {
          try {
            bufferStream.close()
          } catch {
            case _: Exception => // ignore
          }
        }
      }
    }

    /**
     * Writes all buffered data to the socket and resets the buffer for reuse.
     * Uses the DirectByteBufferOutputStream's direct buffer view for zero-copy
     * socket writes. The write() call is blocking -- it will wait until the OS
     * socket send buffer has room, which provides natural backpressure.
     */
    private def flushToSocket(bufferStream: DirectByteBufferOutputStream): Unit = {
      val buf = bufferStream.toByteBuffer
      try {
        while (buf.hasRemaining) {
          worker.channel.write(buf) // blocking write
        }
      } catch {
        case e: IOException if isFailureOfPeer(e) =>
          failedInSocketWrite = true
          throw e
      }
      bufferStream.reset()
    }
  }

}

private[spark] object PythonRunner {

  // already running worker monitor threads for worker and task attempts ID pairs
  val runningMonitorThreads = ConcurrentHashMap.newKeySet[(PythonWorker, Long)]()

  private val printPythonInfo: AtomicBoolean = new AtomicBoolean(true)

  def apply(func: PythonFunction, jobArtifactUUID: Option[String]): PythonRunner = {
    if (printPythonInfo.compareAndSet(true, false)) {
      PythonUtils.logPythonInfo(func.pythonExec)
    }
    new PythonRunner(Seq(ChainedPythonFunctions(Seq(func))), jobArtifactUUID)
  }
}

/**
 * A helper class to run Python mapPartition in Spark.
 */
private[spark] class PythonRunner(
    funcs: Seq[ChainedPythonFunctions], jobArtifactUUID: Option[String])
  extends BasePythonRunner[Array[Byte], Array[Byte]](
    funcs, PythonEvalType.NON_UDF, Array(Array(0)), jobArtifactUUID, Map.empty) {

  protected override def newWriter(
      env: SparkEnv,
      worker: PythonWorker,
      inputIterator: Iterator[Array[Byte]],
      partitionIndex: Int,
      context: TaskContext): Writer = {
    new Writer(env, worker, inputIterator, partitionIndex, context) {

      protected override def writeCommand(dataOut: DataOutputStream): Unit = {
        PythonWorkerUtils.writePythonFunction(funcs.head.funcs.head, dataOut)
      }

      override def writeNextInputToStream(dataOut: DataOutputStream): Boolean = {
        if (PythonRDD.writeNextElementToStream(inputIterator, dataOut)) {
          true
        } else {
          dataOut.writeInt(SpecialLengths.END_OF_DATA_SECTION)
          false
        }
      }
    }
  }

  protected override def newReaderIterator(
      stream: DataInputStream,
      writer: Writer,
      startTime: Long,
      env: SparkEnv,
      worker: PythonWorker,
      handle: Option[PythonWorkerHandle],
      releasedOrClosed: AtomicBoolean,
      context: TaskContext,
      readerInput: Option[ReaderInputStream]): ReaderIterator = {
    new ReaderIterator(
      stream, writer, startTime, env, worker, handle, releasedOrClosed, context, readerInput) {

      protected override def read(): Array[Byte] = {
        throwIfWriterFailed()
        try {
          stream.readInt() match {
            case length if length >= 0 =>
              val data = PythonWorkerUtils.readBytes(length, stream)
              batchesProcessed += 1
              totalDataReceived += length
              data
            case SpecialLengths.METRICS_DATA =>
              handleMetricsData()
              read()
            case SpecialLengths.PYTHON_EXCEPTION_THROWN =>
              throw handlePythonException()
            case SpecialLengths.END_OF_DATA_SECTION =>
              handleEndOfDataSection()
              null
          }
        } catch handleException
      }
    }
  }
}

class PythonWorkerException(msg: String, cause: Throwable)
  extends SparkException(msg, cause) {

  def this(msg: String) = this(msg, cause = null)
}

private[spark] object SpecialLengths {
  val END_OF_DATA_SECTION = -1
  val PYTHON_EXCEPTION_THROWN = -2
  val METRICS_DATA = -3
  val END_OF_STREAM = -4
  val NULL = -5
  val START_ARROW_STREAM = -6
  val END_OF_MICRO_BATCH = -7
  val START_OF_INIT_MESSAGE = -8
  val START_OF_INIT_RESPONSE = -9
}

/**
 * An initialization failure reported by the Python worker in its init response.
 *
 * @param message the exception message
 * @param traceback the formatted exception, as reported for a failure while processing data
 * @param errorClass the Python exception class name, e.g. "ValueError"
 * @param isPayloadError whether the worker could not deserialize the UDF payload (e.g. it does
 *                       not unpickle); setting up the task, including constructing the eval type
 *                       handler and its dependency and connection checks, is not payload loading
 */
private[spark] case class PythonWorkerInitError(
    message: String,
    traceback: String,
    errorClass: String,
    isPayloadError: Boolean)

private[spark] object BarrierTaskContextMessageProtocol {
  val BARRIER_FUNCTION = 1
  val ALL_GATHER_FUNCTION = 2
  val BARRIER_RESULT_SUCCESS = "success"
  val ERROR_UNRECOGNIZED_FUNCTION = "Not recognized function call from python side."
}
