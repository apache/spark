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
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ipc.{ArrowStreamReader, ReadChannel}
import org.apache.arrow.vector.ipc.message.{MessageChannelReader, MessageResult}

import org.apache.spark.{SparkEnv, TaskContext}
import org.apache.spark.api.python.{BasePythonRunner, PythonFunction, PythonWorker, PythonWorkerFactory, PythonWorkerUtils, SpecialLengths}
import org.apache.spark.internal.Logging
import org.apache.spark.internal.config.{BUFFER_SIZE, EXECUTOR_CORES}
import org.apache.spark.internal.config.Python.{PYSPARK_EXECUTOR_MEMORY, PYTHON_AUTH_SOCKET_TIMEOUT, PYTHON_TASK_KILL_TIMEOUT}
import org.apache.spark.resource.ResourceProfile
import org.apache.spark.resource.ResourceProfile.{EXECUTOR_CORES_LOCAL_PROPERTY, MAX_TASKS_PER_EXECUTOR_LOCAL_PROPERTY, PYSPARK_MEMORY_LOCAL_PROPERTY}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.datasources.v2.LowLatencyClock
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
    startOffset: String,
    batchDelayNs: Long) extends Logging {

  import PythonStreamingSourceRunner._

  private val env = SparkEnv.get
  private val context = TaskContext.get()
  require(context != null, "Python real-time readers require a task context")
  private val conf = env.conf
  private val taskKillTimeoutMs = conf.get(PYTHON_TASK_KILL_TIMEOUT)
  private val bufferSize = conf.get(BUFFER_SIZE)
  private val envVars = new HashMap[String, String](workerEnvVars.asJava)
  private val pythonExec = func.pythonExec
  private val workerModule = "pyspark.sql.streaming.python_streaming_source_runner"
  private val stopped = new AtomicBoolean(false)
  private val workerKillInitiated = new AtomicBoolean(false)
  private val arrowResourcesClosed = new AtomicBoolean(false)
  private val arrowResourceCleanupDeferred = new AtomicBoolean(false)
  private var initialized = false
  private var worker: Option[PythonWorker] = None
  private var workerFactory: Option[PythonWorkerFactory] = None
  private var dataOut: DataOutputStream = _
  private var dataIn: DataInputStream = _
  private var arrowRows: Option[IncrementalArrowRows] = None
  private var responseHasRows = false
  private var gracefulStopAllowed = true
  private var currentOffset: String = startOffset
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
      Thread.sleep(2000)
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
          s"Incomplete task interrupted. Attempting to kill Python real-time reader worker. " +
            s"taskAttemptId=${context.taskAttemptId()}")
        factory.stopWorker(pythonWorker)
      } catch {
        case NonFatal(exception) =>
          logWarning("Error killing the Python real-time reader worker", exception)
      }
    }
  }

  private[streaming] def createWorkerFactory(): PythonWorkerFactory =
    new PythonWorkerFactory(pythonExec, workerModule, envVars.asScala.toMap, false)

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
    require(readStatus(dataIn, "initialize real-time reader") == 0)

    dataOut.writeInt(INITIALIZE_REAL_TIME_PARTITION_FUNC_ID)
    PythonWorkerUtils.writeBytes(pickledPartition, dataOut)
    PythonWorkerUtils.writeUTF(startOffset, dataOut)
    dataOut.flush()
    require(readStatus(dataIn, "initialize real-time partition") == 0)
    initialized = true
  }

  def poll(deadlineMs: Long): Option[InternalRow] = {
    try {
      if (arrowRows.nonEmpty) {
        return readNextArrowRow()
      }
      val remainingMs = remainingPollBudget(deadlineMs)
      if (remainingMs == 0) return None
      dataOut.writeInt(POLL_FUNC_ID)
      dataOut.writeLong(remainingMs)
      dataOut.flush()
      require(readStatus(dataIn, "poll") == POLL_RESULT)
      responseInput = new DataInputStream(new PythonRealTimeArrowInput(
        dataIn, () => {
          dataOut.writeLong(remainingPollBudget(deadlineMs))
          dataOut.flush()
        }))
      readStatus(responseInput, "poll") match {
        case EMPTY_PYARROW_RECORD_BATCHES =>
          completePoll()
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
        gracefulStopAllowed = false
        throw error
    }
  }

  private def remainingPollBudget(deadlineMs: Long): Long = {
    val nowMs = LowLatencyClock.getTimeMillis()
    math.max(0L, deadlineMs - nowMs)
  }

  def hasPendingRecords: Boolean = arrowRows.nonEmpty

  def getOffset(): String =
    s"""{"partition":$partitionIndex,"offset":$currentOffset}"""

  private def startArrowResponse(): Unit = {
    try {
      require(readStatus(responseInput, "poll") == SpecialLengths.START_ARROW_STREAM)
      arrowRows = Some(IncrementalArrowRows(responseInput, allocator, outputSchema))
      responseHasRows = false
    } catch {
      case error: Throwable =>
        gracefulStopAllowed = false
        throw error
    }
  }

  private def readNextArrowRow(): Option[InternalRow] = {
    try {
      arrowRows.get.nextRow() match {
        case row @ Some(_) =>
          responseHasRows = true
          row
        case None =>
          arrowRows = None
          require(responseHasRows, "A non-empty real-time poll must return at least one row")
          completePoll()
          responseHasRows = false
          None
      }
    } catch {
      case error: Throwable =>
        gracefulStopAllowed = false
        closeArrowResponse()
        throw error
    }
  }

  private def closeArrowResponse(): Unit = {
    val rowsToClose = arrowRows
    arrowRows = None
    responseInput = null
    responseHasRows = false
    rowsToClose.foreach(_.close())
  }

  private def completePoll(): Unit = {
    try {
      require(responseInput.read() == -1, "Unexpected bytes after Arrow response")
      currentOffset = PythonRealTimePollCompletion.read(dataIn)
      responseInput = null
    } catch {
      case error: Throwable =>
        gracefulStopAllowed = false
        throw error
    }
  }

  private def stopWorker(factory: PythonWorkerFactory): Unit = {
    worker.foreach { pythonWorker =>
      if (workerKillInitiated.compareAndSet(false, true)) {
        factory.stopWorker(pythonWorker)
      }
    }
  }

  private def stopGracefully(factory: PythonWorkerFactory): Unit = {
    val stopError = new AtomicReference[Throwable]()
    val stopThread = new Thread("python-real-time-partition-stop") {
      setDaemon(true)

      override def run(): Unit = {
        try {
          dataOut.writeInt(STOP_FUNC_ID)
          dataOut.writeInt(SpecialLengths.END_OF_STREAM)
          dataOut.flush()
          val updates = readStatus(dataIn, "close partition")
          require(updates >= 0)
          (0 until updates).foreach { _ =>
            val update = PythonWorkerUtils.readBytes(dataIn)
            Option(func.accumulator).foreach(_.add(update))
          }
          require(readStatus(dataIn, "stop") == SpecialLengths.END_OF_STREAM)
        } catch {
          case error: Throwable => stopError.set(error)
        }
      }
    }
    stopThread.start()
    PythonRealTimeStopUtils.awaitThread(
      stopThread,
      WORKER_STOP_TIMEOUT_MS,
      () => stopWorker(factory),
      deferArrowResourceCleanup)
    Option(stopError.get()).foreach(error => throw error)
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

  private def deferArrowResourceCleanup(stopThread: Thread): Unit = {
    val cleanupThread = new Thread("python-real-time-partition-deferred-cleanup") {
      setDaemon(true)

      override def run(): Unit = {
        var interrupted = false
        try {
          while (stopThread.isAlive) {
            try {
              stopThread.join()
            } catch {
              case _: InterruptedException => interrupted = true
            }
          }
        } finally {
          try {
            closeArrowResources()
          } catch {
            case NonFatal(exception) =>
              logWarning("Error cleaning up the Python real-time reader", exception)
          } finally {
            if (interrupted) {
              Thread.currentThread().interrupt()
            }
          }
        }
      }
    }
    cleanupThread.start()
    arrowResourceCleanupDeferred.set(true)
  }

  def stop(): Unit = {
    if (!stopped.compareAndSet(false, true)) return
    try {
      if (
        initialized &&
        arrowRows.isEmpty &&
        gracefulStopAllowed &&
        !context.isInterrupted() &&
        !Thread.currentThread().isInterrupted
      ) {
        workerFactory.foreach(stopGracefully)
      }
    } catch {
      case NonFatal(exception) =>
        logWarning("Error stopping the Python real-time reader", exception)
        throw exception
    } finally {
      try {
        try {
          ()
        } finally {
          workerFactory.foreach { factory =>
            try {
              stopWorker(factory)
            } catch {
              case NonFatal(exception) =>
                logWarning("Error stopping the Python real-time reader worker", exception)
            } finally {
              try {
                factory.stop()
              } catch {
                case NonFatal(exception) =>
                  logWarning("Error stopping the Python real-time reader worker factory", exception)
              }
            }
          }
        }
      } finally {
        if (!arrowResourceCleanupDeferred.get()) {
          closeArrowResources()
        }
      }
    }
  }
}

private[streaming] final class PythonRealTimeArrowInput(
    input: DataInputStream,
    authorizeNextPoll: () => Unit) extends InputStream {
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
        case REQUEST_POLL_PERMISSION => authorizeNextPoll()
        case POLL_DATA =>
          remaining = readStatus(input, "poll data length")
          require(remaining > 0, s"Invalid real-time Arrow chunk length $remaining")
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
  def read(dataIn: DataInputStream): String = {
    require(PythonStreamingSourceRunner.readStatus(dataIn, "complete poll") == 0)
    PythonWorkerUtils.readUTF(
      PythonStreamingSourceRunner.readStatus(dataIn, "poll offset"), dataIn)
  }
}

private[streaming] object PythonRealTimeStopUtils {
  def awaitThread(
      stopThread: Thread,
      timeoutMs: Long,
      stopWorker: () => Unit,
      deferCleanup: Thread => Unit): Unit = {
    try {
      stopThread.join(timeoutMs)
    } catch {
      case interrupted: InterruptedException =>
        if (stopThread.isAlive) {
          deferCleanup(stopThread)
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
      deferCleanup(stopThread)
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
