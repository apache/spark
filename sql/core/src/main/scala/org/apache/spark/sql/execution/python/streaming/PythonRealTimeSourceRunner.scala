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

import java.io.{BufferedInputStream, BufferedOutputStream, DataInputStream, DataOutputStream, EOFException, InputStream}
import java.nio.channels.Channels
import java.util.HashMap
import java.util.concurrent.{TimeoutException, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ipc.{ArrowStreamReader, ReadChannel}
import org.apache.arrow.vector.ipc.message.{MessageChannelReader, MessageResult}

import org.apache.spark.{SparkEnv, TaskContext}
import org.apache.spark.api.python.{BasePythonRunner, PythonFunction, PythonWorker, PythonWorkerFactory, PythonWorkerUtils, SpecialLengths}
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.TASK_ATTEMPT_ID
import org.apache.spark.internal.config.{BUFFER_SIZE, EXECUTOR_CORES}
import org.apache.spark.internal.config.Python.{PYSPARK_EXECUTOR_MEMORY, PYTHON_AUTH_SOCKET_TIMEOUT, PYTHON_TASK_KILL_TIMEOUT}
import org.apache.spark.resource.ResourceProfile
import org.apache.spark.resource.ResourceProfile.{EXECUTOR_CORES_LOCAL_PROPERTY, MAX_TASKS_PER_EXECUTOR_LOCAL_PROPERTY, PYSPARK_MEMORY_LOCAL_PROPERTY}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.datasources.v2.LowLatencyClock
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.sql.vectorized.{ArrowColumnVector, ColumnarBatch, ColumnVector}

class PythonRealTimeSourceRunner(
    func: PythonFunction,
    outputSchema: StructType,
    maxRecordsPerBatch: Int,
    pickledPartition: Array[Byte],
    partitionIndex: Int,
    jobArtifactUUID: Option[String],
    workerEnvVars: Map[String, String],
    batchDelayNs: Long,
    sessionUUID: Option[String] = None) extends Logging {

  import PythonStreamingSourceRunner._

  private val env = SparkEnv.get
  private val context = TaskContext.get()
  require(context != null, "Python real-time readers require a task context")
  private val conf = env.conf
  private val taskKillTimeoutMs = conf.get(PYTHON_TASK_KILL_TIMEOUT)
  private val workerMonitorIntervalMs = 2000L
  private val bufferSize = conf.get(BUFFER_SIZE)
  private val envVars = new HashMap[String, String](workerEnvVars.asJava)
  private val pythonExec = func.pythonExec
  private val workerModule = "pyspark.sql.streaming.python_streaming_source_runner"
  private val stopped = new AtomicBoolean(false)
  private val workerKillInitiated = new AtomicBoolean(false)
  private val arrowResourcesClosed = new AtomicBoolean(false)
  private var initialized = false
  private var worker: Option[PythonWorker] = None
  private var workerFactory: Option[PythonWorkerFactory] = None
  private var dataOut: DataOutputStream = _
  private var dataIn: DataInputStream = _
  private var arrowRows: Option[IncrementalArrowRows] = None
  private var pollFailure: Option[Throwable] = None
  private var pollingStopped = false
  private var currentOffset: Option[String] = None
  private var responseInput: DataInputStream = _
  private val allocator = ArrowUtils.rootAllocator.newChildAllocator(
    "Python real-time source reader", 0, Long.MaxValue)

  private def startWorkerMonitor(pythonWorker: PythonWorker, factory: PythonWorkerFactory): Unit = {
    val monitor = new Thread(
      s"Python real-time source worker monitor for partition $partitionIndex") {
      setDaemon(true)
      override def run(): Unit = monitorWorker(pythonWorker, factory)
    }
    monitor.start()
  }

  private def monitorWorker(pythonWorker: PythonWorker, factory: PythonWorkerFactory): Unit = {
    while (!context.isInterrupted() && !context.isCompleted() && !stopped.get()) {
      Thread.sleep(workerMonitorIntervalMs)
    }
    if (context.isCompleted() || stopped.get() || !context.isInterrupted()) {
      return
    }
    Thread.sleep(taskKillTimeoutMs)
    if (
      !context.isCompleted() &&
      !stopped.get() &&
      workerKillInitiated.compareAndSet(false, true)
    ) {
      try {
        logWarning(
          log"Incomplete task interrupted. Attempting to kill Python real-time reader worker. " +
            log"taskAttemptId=${MDC(TASK_ATTEMPT_ID, context.taskAttemptId())}")
        factory.stopWorker(pythonWorker)
      } catch {
        case NonFatal(exception) =>
          logWarning("Error killing the Python real-time reader worker", exception)
      }
    }
  }

  private[streaming] def createWorkerFactory(): PythonWorkerFactory =
    new PythonWorkerFactory(pythonExec, workerModule, PythonWorkerFactory.defaultDaemonModule,
      envVars.asScala.toMap, false, isRealTimeSourceWorker = true)

  def init(): Unit = {
    envVars.put("SPARK_LOCAL_DIRS",
      env.blockManager.diskBlockManager.localDirs.map(_.getPath()).mkString(","))
    envVars.put("SPARK_AUTH_SOCKET_TIMEOUT", conf.get(PYTHON_AUTH_SOCKET_TIMEOUT).toString)
    envVars.put("SPARK_BUFFER_SIZE", bufferSize.toString)
    envVars.put("SPARK_PYTHON_RUNTIME", "PYTHON_WORKER")
    jobArtifactUUID.foreach { uuid =>
      envVars.put("SPARK_JOB_ARTIFACT_UUID", uuid)
    }
    val memory = Option(context.getLocalProperty(PYSPARK_MEMORY_LOCAL_PROPERTY))
      .map(_.toLong).orElse(conf.get(PYSPARK_EXECUTOR_MEMORY))
    val cores = Option(context.getLocalProperty(EXECUTOR_CORES_LOCAL_PROPERTY))
      .map(_.toInt).getOrElse(conf.get(EXECUTOR_CORES))
    val slots = Option(context.getLocalProperty(MAX_TASKS_PER_EXECUTOR_LOCAL_PROPERTY))
      .map(_.toInt).getOrElse(
        ResourceProfile.numTasksBasedOnCores(BigDecimal(cores), context.cpuAmount()))
    BasePythonRunner.getWorkerMemoryMb(memory, slots).foreach { memoryMb =>
      envVars.put("PYSPARK_EXECUTOR_MEMORY_MB", memoryMb.toString)
    }

    if (conf.getOption("spark.executorEnv.OMP_NUM_THREADS").isEmpty) {
      envVars.put("OMP_NUM_THREADS",
        context.cpuAmount().setScale(0, BigDecimal.RoundingMode.CEILING).intValue.toString)
    }
    val sqlConf = SQLConf.get
    if (sqlConf.pysparkHideTraceback) {
      envVars.put("SPARK_HIDE_TRACEBACK", "1")
    }
    if (sqlConf.pysparkSimplifiedTraceback) {
      envVars.put("SPARK_SIMPLIFIED_TRACEBACK", "1")
    }
    if (sqlConf.pysparkTracebackWithLocals) {
      envVars.put("SPARK_TRACEBACK_WITH_LOCALS", "1")
    }

    sessionUUID match {
      case Some(uuid) => envVars.put("PYSPARK_SPARK_SESSION_UUID", uuid)
      case None => envVars.remove("PYSPARK_SPARK_SESSION_UUID")
    }
    envVars.put(WORKER_ROLE_ENV_VAR, "executor")
    val factory = createWorkerFactory()
    workerFactory = Some(factory)
    val (pythonWorker, _) = factory.createSimpleWorker(blockingMode = true)
    worker = Some(pythonWorker)
    startWorkerMonitor(pythonWorker, factory)

    dataOut = new DataOutputStream(new BufferedOutputStream(
      Channels.newOutputStream(pythonWorker.channel), bufferSize))
    dataIn = new DataInputStream(new BufferedInputStream(
      Channels.newInputStream(pythonWorker.channel), bufferSize))
    PythonWorkerUtils.writePythonVersion(func.pythonVer, dataOut)
    PythonWorkerUtils.writeTaskContext(
      context, Right(-1), None, dataOut)
    PythonWorkerUtils.writeSparkFiles(
      jobArtifactUUID, func.pythonIncludes.asScala.toSet, dataOut)
    PythonWorkerUtils.writeBroadcasts(
      func.broadcastVars.asScala.toSeq, pythonWorker, env, dataOut)
    PythonWorkerUtils.writePythonFunction(func, dataOut)
    PythonWorkerUtils.writeUTF(outputSchema.json, dataOut)
    dataOut.writeInt(maxRecordsPerBatch)
    dataOut.writeLong(batchDelayNs)
    dataOut.flush()
    readExpectedStatus(dataIn, "initialize real-time reader", 0)

    dataOut.writeInt(INITIALIZE_REAL_TIME_PARTITION_FUNC_ID)
    PythonWorkerUtils.writeBytes(pickledPartition, dataOut)
    dataOut.flush()
    readExpectedStatus(dataIn, "initialize real-time partition", 0)
    initialized = true
  }

  def poll(deadlineMs: Long): Option[InternalRow] = {
    pollFailure.foreach(throw _)
    try {
      if (arrowRows.nonEmpty) {
        return readNextArrowRow()
      }
      val remainingMs = remainingPollBudget(deadlineMs)
      if (pollingStopped || remainingMs == 0) return None
      dataOut.writeInt(POLL_FUNC_ID)
      dataOut.writeLong(remainingMs)
      dataOut.flush()
      PythonRealTimePollCompletion.readResponseStart(dataIn)
      // Python fixes one window from this budget and does not ask again, so a later stop or
      // deadline change is applied only when the window ends and its admitted polls finish.
      responseInput = new DataInputStream(new PythonRealTimeArrowInput(dataIn))
      readStatus(responseInput, "poll") match {
        case EMPTY_PYARROW_RECORD_BATCHES =>
          completePoll(hadData = false)
          None
        case NON_EMPTY_PYARROW_RECORD_BATCHES =>
          startArrowResponse()
          readNextArrowRow()
        case status =>
          throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
            action = "poll", s"Unknown poll status $status")
      }
    } catch {
      case error: Throwable =>
        pollFailure = Some(error)
        throw error
    }
  }

  private def remainingPollBudget(deadlineMs: Long): Long = {
    if (pollingStopped) 0L else math.max(0L, deadlineMs - LowLatencyClock.getTimeMillis())
  }

  def stopPolling(): Unit = {
    pollingStopped = true
    pollFailure.foreach(throw _)
  }

  def hasPendingRecords: Boolean = arrowRows.nonEmpty

  def getOffset(): Option[String] = currentOffset.map { offset =>
    s"""{"partition":$partitionIndex,"offset":$offset}"""
  }

  private def startArrowResponse(): Unit = {
    readExpectedStatus(responseInput, "poll", SpecialLengths.START_ARROW_STREAM)
    arrowRows = Some(IncrementalArrowRows(responseInput, allocator, outputSchema))
  }

  private def readNextArrowRow(): Option[InternalRow] = {
    try {
      arrowRows.get.nextRow() match {
        case row @ Some(_) =>
          row
        case None =>
          arrowRows = None
          completePoll(hadData = true)
          None
      }
    } catch {
      case error: Throwable =>
        closeArrowResponse()
        throw error
    }
  }

  private def closeArrowResponse(): Unit = {
    val rowsToClose = arrowRows
    arrowRows = None
    responseInput = null
    rowsToClose.foreach(_.close())
  }

  private def completePoll(hadData: Boolean): Unit = {
    currentOffset =
      PythonRealTimePollCompletion.complete(responseInput, dataIn, hadData, currentOffset)
    responseInput = null
  }

  private def stopWorker(factory: PythonWorkerFactory): Unit = {
    worker.foreach { pythonWorker =>
      if (workerKillInitiated.compareAndSet(false, true)) {
        factory.stopWorker(pythonWorker)
      }
    }
  }

  private def stopGracefully(factory: PythonWorkerFactory): Unit = {
    val deadlineNs = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(WORKER_STOP_TIMEOUT_MS)
    val stopError = new AtomicReference[Throwable]()
    val stopThread = new Thread("python-real-time-partition-stop") {
      setDaemon(true)

      override def run(): Unit = {
        try {
          dataOut.writeInt(STOP_FUNC_ID)
          dataOut.writeInt(SpecialLengths.END_OF_STREAM)
          dataOut.flush()
          val updates = readNonnegativeCount(dataIn, "close partition", "accumulator-update count")
          (0 until updates).foreach { _ =>
            val update = PythonWorkerUtils.readBytes(dataIn)
            Option(func.accumulator).foreach(_.add(update))
          }
          readExpectedStatus(dataIn, "stop", SpecialLengths.END_OF_STREAM)
        } catch {
          case error: Throwable => stopError.set(error)
        }
      }
    }
    stopThread.start()
    PythonRealTimeStopUtils.awaitThreadUntil(
      stopThread,
      deadlineNs,
      () => stopWorker(factory))
    Option(stopError.get()).foreach(error => throw error)
    def keepWaiting(): Boolean = !context.isFailed() && !context.isInterrupted()
    if (keepWaiting()) {
      val outputComplete = PythonRealTimeStopUtils.awaitOutput(
        () => worker.forall(factory.awaitSimpleWorkerOutput(_, deadlineNs, () => keepWaiting())),
        () => stopWorker(factory))
      if (!outputComplete && keepWaiting()) {
        logWarning("Python real-time reader output delivery is incomplete or unconfirmed")
      }
    }
  }

  private def closeArrowResources(): Unit = {
    if (arrowResourcesClosed.compareAndSet(false, true)) {
      try {
        closeArrowResponse()
      } finally {
        allocator.close()
      }
    }
  }

  def stop(): Unit = {
    if (!stopped.compareAndSet(false, true)) return
    var stopFailure: Throwable = null
    def cleanupWorker(action: => Unit, message: String): Unit = {
      try action catch {
        case error: Throwable =>
          if (stopFailure != null) {
            if (error ne stopFailure) stopFailure.addSuppressed(error)
          } else if (!NonFatal(error)) {
            throw error
          }
          if (NonFatal(error)) logWarning(message, error)
      }
    }
    try {
      if (
        initialized &&
        arrowRows.isEmpty &&
        pollFailure.isEmpty &&
        !context.isInterrupted() &&
        !Thread.currentThread().isInterrupted
      ) {
        workerFactory.foreach(stopGracefully)
      }
    } catch {
      case error: Throwable =>
        stopFailure = error
        if (NonFatal(error)) logWarning("Error stopping the Python real-time reader", error)
        throw error
    } finally {
      try {
        workerFactory.foreach { factory =>
          try {
            cleanupWorker(stopWorker(factory), "Error stopping the Python real-time reader worker")
          } finally {
            cleanupWorker(factory.stop(),
              "Error stopping the Python real-time reader worker factory")
          }
        }
      } finally {
        try closeArrowResources() catch {
          case error: Throwable if stopFailure != null =>
            if (error ne stopFailure) stopFailure.addSuppressed(error)
        }
      }
    }
  }
}

private[streaming] final class PythonRealTimeArrowInput(
    input: DataInputStream) extends InputStream {
  import PythonStreamingSourceRunner._

  private var remaining = 0
  private var finished = false

  override def read(): Int = {
    val value = new Array[Byte](1)
    if (read(value, 0, 1) == -1) -1 else value(0) & 0xff
  }

  override def read(bytes: Array[Byte], offset: Int, length: Int): Int = {
    if (length == 0) return 0
    while (remaining == 0 && !finished) {
      readStatus(input, "poll data") match {
        case POLL_DATA =>
          remaining = readStatus(input, "poll data length")
          if (remaining <= 0) {
            throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
              "poll data length", s"Expected positive Arrow chunk length (> 0), got $remaining")
          }
        case POLL_DATA_END => finished = true
        case status =>
          throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
            action = "poll", s"Unknown real-time Arrow frame $status")
      }
    }
    if (finished) return -1
    val count = input.read(bytes, offset, math.min(length, remaining))
    if (count < 0) throw new EOFException("Incomplete real-time Arrow chunk")
    remaining -= count
    count
  }
}

private[streaming] object PythonRealTimePollCompletion {
  import PythonStreamingSourceRunner._

  /** Reads the start of a poll response. */
  def readResponseStart(dataIn: DataInputStream): Unit = {
    readExpectedStatus(dataIn, "poll", POLL_RESULT)
  }

  /**
   * Completes a poll response after its Arrow data was read, and returns the completed offset.
   * A window that ended before its first poll keeps the current offset, including None when
   * no completion was reported yet.
   */
  def complete(
      responseInput: InputStream,
      dataIn: DataInputStream,
      hadData: Boolean,
      current: Option[String]): Option[String] = {
    val trailing = responseInput.read()
    if (trailing != -1) {
      throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
        "complete poll", s"Expected end of framed Arrow response (-1), got trailing byte $trailing")
    }
    readWindow(dataIn, hadData).orElse(current)
  }

  /**
   * Reads the trailer of a poll window. Returns the offset of a completed window, or None when
   * the window ended before its first poll. Such a window has no data and reports no position.
   */
  def readWindow(dataIn: DataInputStream, hadData: Boolean): Option[String] = {
    readStatus(dataIn, "complete poll") match {
      case POLL_COMPLETED => Some(readOffset(dataIn))
      case POLL_SKIPPED =>
        if (hadData) {
          throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
            "complete poll", "Expected hadData=false for POLL_SKIPPED (1), got hadData=true")
        }
        None
      case status =>
        throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
          action = "poll", s"Unknown real-time poll completion $status")
    }
  }

  private def readOffset(dataIn: DataInputStream): String =
    PythonWorkerUtils.readUTF(readStatus(dataIn, "poll offset"), dataIn)
}

private[streaming] object PythonRealTimeStopUtils {
  def awaitOutput(waitForOutput: () => Boolean, stopWorker: () => Unit): Boolean = {
    try waitForOutput() catch {
      case interrupted: InterruptedException =>
        try stopWorker() catch {
          case stopError: Throwable =>
            if (stopError ne interrupted) interrupted.addSuppressed(stopError)
        }
        Thread.currentThread().interrupt()
        throw interrupted
    }
  }

  def awaitThreadUntil(
      stopThread: Thread,
      deadlineNs: Long,
      stopWorker: () => Unit): Unit = {
    try {
      val remainingNs = deadlineNs - System.nanoTime()
      if (stopThread.isAlive && remainingNs > 0) {
        TimeUnit.NANOSECONDS.timedJoin(stopThread, remainingNs)
      }
    } catch {
      case interrupted: InterruptedException =>
        if (stopThread.isAlive) {
          try {
            stopWorker()
          } catch {
            case stopError: Throwable => interrupted.addSuppressed(stopError)
          } finally {
            stopThread.interrupt()
          }
        }
        Thread.currentThread().interrupt()
        throw interrupted
    }
    if (stopThread.isAlive) {
      val timeout = new TimeoutException("Timed out stopping the Python real-time partition reader")
      try {
        stopWorker()
      } catch {
        case stopError: Throwable => timeout.addSuppressed(stopError)
      } finally {
        stopThread.interrupt()
      }
      throw timeout
    }
  }
}

private[streaming] object IncrementalArrowRows {
  def apply(
      input: InputStream,
      allocator: BufferAllocator,
      outputSchema: StructType): IncrementalArrowRows = {
    val messageReader = new StrictArrowMessageChannelReader(input, allocator)
    val reader = new ArrowStreamReader(messageReader, allocator)
    try {
      new IncrementalArrowRows(reader, reader.getVectorSchemaRoot(), outputSchema)
    } catch {
      case error: Throwable =>
        try {
          reader.close(false)
        } catch {
          case closeError: Throwable => error.addSuppressed(closeError)
        }
        try {
          messageReader.close()
        } catch {
          case closeError: Throwable => error.addSuppressed(closeError)
        }
        throw error
    }
  }
}

private final class StrictArrowMessageChannelReader(
    input: InputStream,
    allocator: BufferAllocator)
  extends MessageChannelReader(
    new ReadChannel(Channels.newChannel(input)), allocator) {

  override def readNext(): MessageResult = {
    val bytesReadBefore = bytesRead()
    try {
      val result = super.readNext()
      if (result == null) {
        val terminalBytesRead = bytesRead() - bytesReadBefore
        if (terminalBytesRead != 4L && terminalBytesRead != 8L) {
          throw new EOFException("Arrow stream ended without an IPC end marker")
        }
      }
      result
    } catch {
      case error: IllegalArgumentException
          if bytesRead() - bytesReadBefore >= 4L && bytesRead() - bytesReadBefore < 8L =>
        val eof = new EOFException("Arrow stream ended in an incomplete IPC end marker")
        eof.initCause(error)
        throw eof
    }
  }
}

private[streaming] final class IncrementalArrowRows private (
    reader: ArrowStreamReader,
    root: org.apache.arrow.vector.VectorSchemaRoot,
    outputSchema: StructType) extends AutoCloseable {
  private val closed = new AtomicBoolean(false)
  private val schema = ArrowUtils.fromArrowSchema(root.getSchema())
  if (!schema.sameType(outputSchema)) {
    throw QueryExecutionErrors.arrowDataTypeMismatchError(
      "Python real-time source read", Seq(outputSchema), Seq(schema))
  }
  private val vectors = root.getFieldVectors.asScala
    .map(vector => new ArrowColumnVector(vector)).toArray[ColumnVector]
  private var currentRows: Iterator[InternalRow] = Iterator.empty

  def nextRow(): Option[InternalRow] = {
    if (closed.get()) {
      throw new IllegalStateException("Cannot read a closed Arrow response")
    }
    try {
      while (!currentRows.hasNext) {
        if (!reader.loadNextBatch()) {
          close()
          return None
        }
        val batch = new ColumnarBatch(vectors)
        batch.setNumRows(root.getRowCount)
        currentRows = batch.rowIterator().asScala
      }
      Some(currentRows.next().copy())
    } catch {
      case error: Throwable =>
        try {
          close()
        } catch {
          case closeError: Throwable => error.addSuppressed(closeError)
        }
        throw error
    }
  }

  override def close(): Unit = {
    if (closed.compareAndSet(false, true)) {
      reader.close(false)
    }
  }
}
