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

import java.io.{BufferedInputStream, BufferedOutputStream, DataInputStream, DataOutputStream}
import java.nio.channels.Channels

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

import org.apache.arrow.vector.ipc.ArrowStreamReader

import org.apache.spark.{JobArtifactSet, SparkEnv}
import org.apache.spark.api.python.{PythonFunction, PythonWorker, PythonWorkerFactory, PythonWorkerUtils, SpecialLengths}
import org.apache.spark.internal.{Logging, LogKeys}
import org.apache.spark.internal.LogKeys.PYTHON_EXEC
import org.apache.spark.internal.config.BUFFER_SIZE
import org.apache.spark.internal.config.Python.PYTHON_AUTH_SOCKET_TIMEOUT
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.read.streaming.{Offset, ReadAllAvailable, ReadLimit}
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.execution.datasources.v2.python.PythonStreamingSourceReadLimit
import org.apache.spark.sql.execution.python.PythonWorkerEnvironment
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.sql.vectorized.{ArrowColumnVector, ColumnarBatch, ColumnVector}

object PythonStreamingSourceRunner {
  // When the python process for python_streaming_source_runner receives one of the
  // integers below, it will invoke the corresponding function of StreamReader instance.
  val INITIAL_OFFSET_FUNC_ID = 884
  val LATEST_OFFSET_FUNC_ID = 885
  val PARTITIONS_FUNC_ID = 886
  val COMMIT_FUNC_ID = 887
  val CHECK_SUPPORTED_FEATURES_ID = 888
  val PREPARE_FOR_TRIGGER_AVAILABLE_NOW_FUNC_ID = 889
  val LATEST_OFFSET_ADMISSION_CONTROL_FUNC_ID = 890
  val GET_DEFAULT_READ_LIMIT_FUNC_ID = 891
  val REPORT_LATEST_OFFSET_FUNC_ID = 892
  val MERGE_OFFSETS_FUNC_ID = 893
  val PREPARE_FOR_REAL_TIME_MODE_FUNC_ID = 894
  val POLL_FUNC_ID = 895
  val STOP_FUNC_ID = 897
  val PLAN_REAL_TIME_PARTITIONS_FUNC_ID = 898
  val INITIALIZE_REAL_TIME_PARTITION_FUNC_ID = 899

  // Real-time response frame and status codes.
  val POLL_RESULT = 0
  val POLL_DATA = 2
  val POLL_DATA_END = 3
  val POLL_COMPLETED = 0
  val POLL_SKIPPED = 1
  val WORKER_ROLE_ENV_VAR = "SPARK_PYTHON_STREAMING_SOURCE_ROLE"
  val WORKER_STOP_TIMEOUT_MS = 10000L

  private[streaming] def readStatus(in: DataInputStream, action: String): Int = {
    val status = in.readInt()
    if (status == SpecialLengths.PYTHON_EXCEPTION_THROWN) {
      throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
        action, PythonWorkerUtils.readUTF(in))
    }
    status
  }

  private[streaming] def readExpectedStatus(
      in: DataInputStream,
      action: String,
      expected: Int): Unit = {
    val status = readStatus(in, action)
    if (status != expected) {
      throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
        action, s"Expected status $expected, got $status")
    }
  }

  private[streaming] def readNonnegativeCount(
      in: DataInputStream,
      action: String,
      name: String): Int = {
    val count = readStatus(in, action)
    if (count < 0) {
      throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
        action, s"Expected nonnegative $name (>= 0), got $count")
    }
    count
  }

  private[streaming] def readRealTimePreparation(in: DataInputStream): Unit = {
    readExpectedStatus(in, "prepare real-time mode", 0)
  }

  private[streaming] def readRealTimePartitions(in: DataInputStream): Array[Array[Byte]] = {
    val count = readNonnegativeCount(in, "plan real-time partitions", "partition count")
    Array.fill(count) {
      PythonWorkerUtils.readBytes(in)
    }
  }

  // Status code for JVM to decide how to receive prefetched record batches
  // for simple stream reader.
  val PREFETCHED_RECORDS_NOT_FOUND = 0
  val NON_EMPTY_PYARROW_RECORD_BATCHES = 1
  val EMPTY_PYARROW_RECORD_BATCHES = 2
  val READ_ALL_AVAILABLE_JSON = """{"_type": "ReadAllAvailable"}"""

  case class SupportedFeatures(
      admissionControl: Boolean,
      triggerAvailableNow: Boolean,
      realTimeMode: Boolean)
}

/**
 * This class is a proxy to invoke methods in Python DataSourceStreamReader from JVM.
 * A runner spawns a python worker process. In the main function, set up communication
 * between JVM and python process through socket and create a DataSourceStreamReader instance.
 * In an infinite loop, the python worker process poll information(function name and parameters)
 * from the socket, invoke the corresponding method of StreamReader and send return value to JVM.
 */
class PythonStreamingSourceRunner(
    func: PythonFunction,
    outputSchema: StructType) extends Logging  {
  val workerModule = "pyspark.sql.streaming.python_streaming_source_runner"

  private val conf = SparkEnv.get.conf
  private val bufferSize: Int = conf.get(BUFFER_SIZE)
  private val authSocketTimeout = conf.get(PYTHON_AUTH_SOCKET_TIMEOUT)

  // Installed at worker launch. Unlike the task-side runners this one is a single worker for the
  // whole query, started on the driver when the source is created, so it keeps the values read
  // here for the query's lifetime.
  private val envVars: java.util.Map[String, String] =
    PythonWorkerEnvironment.mergeValidated(func.envVars, SQLConf.get)
  private val pythonExec: String = func.pythonExec
  private var pythonWorker: Option[PythonWorker] = None
  private var pythonWorkerFactory: Option[PythonWorkerFactory] = None
  private val pythonVer: String = func.pythonVer

  private var dataOut: DataOutputStream = null
  private var dataIn: DataInputStream = null

  import PythonStreamingSourceRunner._

  /**
   * Initializes the Python worker for running the streaming source.
   */
  def init(): Unit = {
    logInfo(log"Initializing Python runner pythonExec: ${MDC(PYTHON_EXEC, pythonExec)}")
    val env = SparkEnv.get

    val localdir = env.blockManager.diskBlockManager.localDirs.map(f => f.getPath()).mkString(",")
    envVars.put("SPARK_LOCAL_DIRS", localdir)

    envVars.put("SPARK_AUTH_SOCKET_TIMEOUT", authSocketTimeout.toString)
    envVars.put("SPARK_BUFFER_SIZE", bufferSize.toString)
    envVars.put("SPARK_PYTHON_RUNTIME", "PYTHON_WORKER")
    envVars.put(WORKER_ROLE_ENV_VAR, "driver")
    // The stream thread creates the source under the artifact state of the stream's session, so
    // that this worker sees the files of that session, as its executor-side readers do.
    val jobArtifactUUID =
      if (SQLConf.get.getConf(SQLConf.STREAMING_PROPAGATE_ARTIFACT_STATE_ENABLED)) {
        JobArtifactSet.getCurrentJobArtifactState.map(_.uuid)
      } else {
        None
      }
    jobArtifactUUID.foreach(envVars.put("SPARK_JOB_ARTIFACT_UUID", _))

    val workerFactory =
      new PythonWorkerFactory(pythonExec, workerModule, envVars.asScala.toMap, false)
    val (worker: PythonWorker, _) = workerFactory.createSimpleWorker(blockingMode = true)
    pythonWorker = Some(worker)
    pythonWorkerFactory = Some(workerFactory)

    val stream = new BufferedOutputStream(
      Channels.newOutputStream(pythonWorker.get.channel), bufferSize)
    dataOut = new DataOutputStream(stream)

    PythonWorkerUtils.writePythonVersion(pythonVer, dataOut)

    val pythonIncludes = func.pythonIncludes.asScala.toSet
    PythonWorkerUtils.writeSparkFiles(
      jobArtifactUUID.orElse(Some("streaming_job")), pythonIncludes, dataOut)

    // Send the user function to python process
    PythonWorkerUtils.writePythonFunction(func, dataOut)

    // Send output schema
    PythonWorkerUtils.writeUTF(outputSchema.json, dataOut)

    dataOut.writeInt(SQLConf.get.arrowMaxRecordsPerBatch)

    dataOut.flush()

    dataIn = new DataInputStream(
      new BufferedInputStream(Channels.newInputStream(pythonWorker.get.channel), bufferSize))

    val initStatus = dataIn.readInt()
    if (initStatus == SpecialLengths.PYTHON_EXCEPTION_THROWN) {
      val msg = PythonWorkerUtils.readUTF(dataIn)
      throw QueryCompilationErrors.pythonDataSourceError(
        action = "plan", tpe = "initialize source", msg = msg)
    }
  }

  def checkSupportedFeatures(): SupportedFeatures = {
    dataOut.writeInt(CHECK_SUPPORTED_FEATURES_ID)
    dataOut.flush()

    val featureBits = dataIn.readInt()
    if (featureBits == SpecialLengths.PYTHON_EXCEPTION_THROWN) {
      val msg = PythonWorkerUtils.readUTF(dataIn)
      throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
        action = "checkSupportedFeatures", msg)
    }
    val admissionControl = (featureBits & (1 << 0)) == 1
    val availableNow = (featureBits & (1 << 1)) == (1 << 1)

    val realTimeMode = (featureBits & (1 << 2)) != 0
    SupportedFeatures(admissionControl, availableNow, realTimeMode)
  }

  private var realTimeMode = false
  def isRealTimeMode: Boolean = realTimeMode

  def prepareForRealTimeMode(): Unit = {
    dataOut.writeInt(PREPARE_FOR_REAL_TIME_MODE_FUNC_ID)
    dataOut.flush()
    readRealTimePreparation(dataIn)
    realTimeMode = true
  }

  def planRealTimePartitions(start: String): Array[Array[Byte]] = {
    dataOut.writeInt(PLAN_REAL_TIME_PARTITIONS_FUNC_ID)
    PythonWorkerUtils.writeUTF(start, dataOut)
    dataOut.flush()
    readRealTimePartitions(dataIn)
  }

  def mergeOffsets(offsets: Array[String]): String = {
    dataOut.writeInt(MERGE_OFFSETS_FUNC_ID)
    PythonWorkerUtils.writeUTF(offsets.mkString("[", ",", "]"), dataOut)
    dataOut.flush()
    PythonWorkerUtils.readUTF(readStatus(dataIn, "merge offsets"), dataIn)
  }

  def getDefaultReadLimit(): String = {
    dataOut.writeInt(GET_DEFAULT_READ_LIMIT_FUNC_ID)
    dataOut.flush()

    val len = dataIn.readInt()
    if (len == SpecialLengths.PYTHON_EXCEPTION_THROWN) {
      val msg = PythonWorkerUtils.readUTF(dataIn)
      throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
        action = "getDefaultReadLimit", msg)
    }

    PythonWorkerUtils.readUTF(len, dataIn)
  }

  def reportLatestOffset(): String = {
    dataOut.writeInt(REPORT_LATEST_OFFSET_FUNC_ID)
    dataOut.flush()

    val len = dataIn.readInt()
    if (len == SpecialLengths.PYTHON_EXCEPTION_THROWN) {
      val msg = PythonWorkerUtils.readUTF(dataIn)
      throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
        action = "reportLatestOffset", msg)
    }

    if (len == 0) {
      null
    } else {
      PythonWorkerUtils.readUTF(len, dataIn)
    }
  }

  def prepareForTriggerAvailableNow(): Unit = {
    dataOut.writeInt(PREPARE_FOR_TRIGGER_AVAILABLE_NOW_FUNC_ID)
    dataOut.flush()
    val status = dataIn.readInt()
    if (status == SpecialLengths.PYTHON_EXCEPTION_THROWN) {
      val msg = PythonWorkerUtils.readUTF(dataIn)
      throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
        action = "prepareForTriggerAvailableNow", msg)
    }
  }

  /**
   * Invokes latestOffset() function of the stream reader and receive the return value.
   */
  def latestOffset(): String = {
    dataOut.writeInt(LATEST_OFFSET_FUNC_ID)
    dataOut.flush()
    val len = dataIn.readInt()
    if (len == SpecialLengths.PYTHON_EXCEPTION_THROWN) {
      val msg = PythonWorkerUtils.readUTF(dataIn)
      throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
        action = "latestOffset", msg)
    }
    PythonWorkerUtils.readUTF(len, dataIn)
  }

  def latestOffset(startOffset: Offset, limit: ReadLimit): String = {
    dataOut.writeInt(LATEST_OFFSET_ADMISSION_CONTROL_FUNC_ID)
    PythonWorkerUtils.writeUTF(startOffset.json, dataOut)
    limit match {
      case _: ReadAllAvailable =>
        // NOTE: we need to use a constant here to match the Python side given the engine can
        // decide by itself to use ReadAllAvailable and the Python side version of the instance
        // isn't available here.
        PythonWorkerUtils.writeUTF(READ_ALL_AVAILABLE_JSON, dataOut)

      case p: PythonStreamingSourceReadLimit =>
        PythonWorkerUtils.writeUTF(p.json, dataOut)

      case _ =>
        throw new UnsupportedOperationException("Unsupported ReadLimit type: " +
          s"${limit.getClass.getName}")
    }
    dataOut.flush()
    val len = dataIn.readInt()
    if (len == SpecialLengths.PYTHON_EXCEPTION_THROWN) {
      val msg = PythonWorkerUtils.readUTF(dataIn)
      throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
        action = "latestOffset", msg)
    }
    PythonWorkerUtils.readUTF(len, dataIn)
  }

  /**
   * Invokes initialOffset() function of the stream reader and receive the return value.
   */
  def initialOffset(): String = {
    dataOut.writeInt(INITIAL_OFFSET_FUNC_ID)
    dataOut.flush()
    val len = dataIn.readInt()
    if (len == SpecialLengths.PYTHON_EXCEPTION_THROWN) {
      val msg = PythonWorkerUtils.readUTF(dataIn)
      throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
        action = "initialOffset", msg)
    }
    PythonWorkerUtils.readUTF(len, dataIn)
  }

  /**
   * Invokes partitions(start, end) function of the stream reader and receive the return value.
   */
  def partitions(start: String, end: String): (Array[Array[Byte]], Option[Iterator[InternalRow]]) =
  {
    dataOut.writeInt(PARTITIONS_FUNC_ID)
    PythonWorkerUtils.writeUTF(start, dataOut)
    PythonWorkerUtils.writeUTF(end, dataOut)
    dataOut.flush()
    // Receive the list of partitions, if any.
    val pickledPartitions = ArrayBuffer.empty[Array[Byte]]
    val numPartitions = dataIn.readInt()
    if (numPartitions == SpecialLengths.PYTHON_EXCEPTION_THROWN) {
      val msg = PythonWorkerUtils.readUTF(dataIn)
      throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
        action = "planPartitions", msg)
    }
    for (_ <- 0 until numPartitions) {
      val pickledPartition: Array[Byte] = PythonWorkerUtils.readBytes(dataIn)
      pickledPartitions.append(pickledPartition)
    }
    val prefetchedRecordsStatus = dataIn.readInt()
    val iter: Option[Iterator[InternalRow]] = prefetchedRecordsStatus match {
      case NON_EMPTY_PYARROW_RECORD_BATCHES => Some(readArrowRecordBatches())
      case PREFETCHED_RECORDS_NOT_FOUND => None
      case EMPTY_PYARROW_RECORD_BATCHES => Some(Iterator.empty)
      case SpecialLengths.PYTHON_EXCEPTION_THROWN =>
        val msg = PythonWorkerUtils.readUTF(dataIn)
        throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
          action = "planPartitions", msg)
      case _ =>
        throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
          action = "planPartitions", s"unknown status code $prefetchedRecordsStatus")
    }
    (pickledPartitions.toArray, iter)
  }

  /**
   * Invokes commit(end) function of the stream reader and receive the return value.
   */
  def commit(end: String): Unit = {
    dataOut.writeInt(COMMIT_FUNC_ID)
    PythonWorkerUtils.writeUTF(end, dataOut)
    dataOut.flush()
    val status = dataIn.readInt()
    if (status == SpecialLengths.PYTHON_EXCEPTION_THROWN) {
      val msg = PythonWorkerUtils.readUTF(dataIn)
      throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
        action = "commitSource", msg)
    }
  }

  /**
   * Stop the python worker process and invoke stop() on stream reader.
   */
  def stop(): Unit = {
    logInfo(log"Stopping streaming runner for module: " +
      log"${MDC(LogKeys.MODULE_NAME, workerModule)}.")
    try {
      pythonWorkerFactory.foreach { factory =>
        pythonWorker.foreach { worker =>
          factory.stopWorker(worker)
          factory.stop()
        }
      }
    } catch {
      case e: Exception =>
        logError("Exception when trying to kill worker", e)
    }
  }

  private val allocator = ArrowUtils.rootAllocator.newChildAllocator(
    s"stream reader for $pythonExec", 0, Long.MaxValue)

  def readArrowRecordBatches(): Iterator[InternalRow] = {
    val status = dataIn.readInt()
    status match {
      case SpecialLengths.PYTHON_EXCEPTION_THROWN =>
        val msg = PythonWorkerUtils.readUTF(dataIn)
        throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
        action = "prefetchArrowBatches", msg)
      case SpecialLengths.START_ARROW_STREAM =>
      case _ =>
        throw QueryExecutionErrors.pythonStreamingDataSourceRuntimeError(
          action = "prefetchArrowBatches", s"unknown status code $status")
    }
    val reader = new ArrowStreamReader(dataIn, allocator)
    val root = reader.getVectorSchemaRoot()
    // When input is empty schema can't be read.
    val schema = ArrowUtils.fromArrowSchema(root.getSchema())
    if (schema != outputSchema) {
      throw QueryExecutionErrors.arrowDataTypeMismatchError(
        "Python streaming data source read", Seq(outputSchema), Seq(schema))
    }

    val vectors = root.getFieldVectors().asScala.map { vector =>
      new ArrowColumnVector(vector)
    }.toArray[ColumnVector]
    val rows = ArrayBuffer[InternalRow]()
    while (reader.loadNextBatch()) {
      val batch = new ColumnarBatch(vectors)
      batch.setNumRows(root.getRowCount)
      // Need to copy the row because the ColumnarBatch row iterator use
      // the same underlying Internal row.
      rows.appendAll(batch.rowIterator().asScala.map(_.copy()))
    }
    reader.close(false)
    rows.iterator
  }
}
