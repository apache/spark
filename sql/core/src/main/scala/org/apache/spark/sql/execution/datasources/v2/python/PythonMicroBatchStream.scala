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

import scala.jdk.CollectionConverters._
import scala.util.Try

import org.json4s.JString
import org.json4s.jackson.JsonMethods.parse

import org.apache.spark.{JobArtifactSet, SparkEnv, SparkUnsupportedOperationException}
import org.apache.spark.api.python.PythonFunction
import org.apache.spark.internal.Logging
import org.apache.spark.sql.connector.read.{InputPartition, PartitionReaderFactory}
import org.apache.spark.sql.connector.read.streaming.{AcceptsLatestSeenOffset, MicroBatchStream, Offset, PartitionOffset, ReadLimit, SupportsAdmissionControl, SupportsRealTimeMode, SupportsTriggerAvailableNow}
import org.apache.spark.sql.execution.datasources.v2.python.PythonMicroBatchStream.nextStreamId
import org.apache.spark.sql.execution.python.PythonWorkerEnvironment
import org.apache.spark.sql.execution.python.streaming.PythonStreamingSourceRunner
import org.apache.spark.sql.execution.streaming.runtime.QueryExecutionThread
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.storage.{PythonStreamBlockId, StorageLevel}

case class PythonStreamingSourceOffset(json: String) extends Offset

private[sql] case class PythonStreamingSourcePartitionOffset(json: String) extends PartitionOffset

case class PythonStreamingSourceReadLimit(json: String) extends ReadLimit

abstract class PythonMicroBatchStreamBase(
    ds: PythonDataSourceV2,
    shortName: String,
    outputSchema: StructType,
    options: CaseInsensitiveStringMap,
    protected val runner: PythonStreamingSourceRunner)
  extends MicroBatchStream
  with AcceptsLatestSeenOffset
  with Logging {

  private var realTimeReaderFactory: Option[PartitionReaderFactory] = None

  protected def prepareRealTimeReader(): Unit = {
    val conf = SQLConf.get
    val batchDelayNs = conf.getConf(SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY)
    val maxRecords = conf.arrowMaxRecordsPerBatch
    val function = ds.source.createPythonFunction(
      ds.getOrCreateDataSourceInPython(shortName, options, Some(outputSchema)).dataSource)
    val workerEnvVars = PythonWorkerEnvironment.mergeValidated(function.envVars, conf).asScala.toMap
    // Preparation runs on the stream thread, which holds the artifact state of the stream's
    // session, so that the executor-side readers see the files of that session.
    val jobArtifactUUID =
      if (conf.getConf(SQLConf.STREAMING_PROPAGATE_ARTIFACT_STATE_ENABLED)) {
        JobArtifactSet.getCurrentJobArtifactState.map(_.uuid)
      } else {
        None
      }
    // The session that started the query owns its worker logs.
    val sessionUUID = Thread.currentThread() match {
      case thread: QueryExecutionThread =>
        thread.originatingSession.collect {
          case session if session.sessionState.conf.pythonWorkerLoggingEnabled =>
            session.sessionUUID
        }
      case _ => None
    }
    realTimeReaderFactory = Some(new PythonRealTimePartitionReaderFactory(
      function, outputSchema, maxRecords, batchDelayNs, workerEnvVars, jobArtifactUUID,
      sessionUUID))
  }

  protected var currentRealTimeOffset: Option[Offset] = None

  private val streamId = nextStreamId
  private var nextBlockId = 0L

  // planInputPartitions() maybe be called multiple times for the current microbatch.
  // Cache the result of planInputPartitions() because it may involve sending data
  // from python to JVM.
  private var cachedInputPartition: Option[(String, String, PythonStreamingInputPartition)] = None

  private lazy val initialRealTimeOffset = PythonStreamingSourceOffset(runner.initialOffset())

  override def initialOffset(): Offset = {
    if (runner.isRealTimeMode) initialRealTimeOffset
    else PythonStreamingSourceOffset(runner.initialOffset())
  }

  override def setLatestSeenOffset(offset: Offset): Unit = {
    if (runner.isRealTimeMode) currentRealTimeOffset = Some(offset)
  }

  override def latestOffset(): Offset =
    currentRealTimeOffset.getOrElse(PythonStreamingSourceOffset(runner.latestOffset()))

  override def planInputPartitions(start: Offset, end: Offset): Array[InputPartition] = {
    val startOffsetJson = start.asInstanceOf[PythonStreamingSourceOffset].json
    val endOffsetJson = end.asInstanceOf[PythonStreamingSourceOffset].json

    if (cachedInputPartition.exists(p => p._1 == startOffsetJson && p._2 == endOffsetJson)) {
      return Array(cachedInputPartition.get._3)
    }

    val (partitions, rows) = runner.partitions(startOffsetJson, endOffsetJson)
    if (rows.isDefined) {
      // Only SimpleStreamReader without partitioning prefetch data.
      assert(partitions.length == 1)
      nextBlockId = nextBlockId + 1
      val blockId = PythonStreamBlockId(streamId, nextBlockId)
      SparkEnv.get.blockManager.putIterator(
        blockId, rows.get, StorageLevel.MEMORY_AND_DISK_SER, true)
      val partition = PythonStreamingInputPartition(0, partitions.head, Some(blockId))
      cachedInputPartition.foreach(_._3.dropCache())
      cachedInputPartition = Some((startOffsetJson, endOffsetJson, partition))
      Array(partition)
    } else {
      partitions.zipWithIndex
        .map(p => PythonStreamingInputPartition(p._2, p._1, None))
    }
  }

  private lazy val readInfo: PythonDataSourceReadInfo = {
    ds.getOrCreateReadInfo(shortName, options, outputSchema, isStreaming = true)
  }

  override def createReaderFactory(): PartitionReaderFactory = {
    if (runner.isRealTimeMode) {
      realTimeReaderFactory.get
    } else {
      val jobArtifactUUID =
        if (SQLConf.get.getConf(SQLConf.STREAMING_PROPAGATE_ARTIFACT_STATE_ENABLED)) {
          JobArtifactSet.getCurrentJobArtifactState.map(_.uuid)
        } else {
          None
        }
      new PythonStreamingPartitionReaderFactory(
        ds.source, readInfo.func, outputSchema, jobArtifactUUID, None)
    }
  }

  override def commit(end: Offset): Unit = {
    runner.commit(end.asInstanceOf[PythonStreamingSourceOffset].json)
  }

  override def stop(): Unit = {
    cachedInputPartition.foreach(_._3.dropCache())
    runner.stop()
  }

  override def deserializeOffset(json: String): Offset = PythonStreamingSourceOffset(json)
}

class PythonMicroBatchStream(
    ds: PythonDataSourceV2,
    shortName: String,
    outputSchema: StructType,
    options: CaseInsensitiveStringMap,
    runner: PythonStreamingSourceRunner)
  extends PythonMicroBatchStreamBase(ds, shortName, outputSchema, options, runner) {

  override def setLatestSeenOffset(offset: Offset): Unit = {
    if (runner.isRealTimeMode) {
      // Real-time mode resumes from the restored offset before any partitions are planned.
      super.setLatestSeenOffset(offset)
    } else {
      // Call planPartition on python with an empty offset range to initialize the start offset
      // for the prefetching of simple reader.
      runner.partitions(offset.json(), offset.json())
    }
  }
}

class PythonMicroBatchStreamWithAdmissionControl(
    ds: PythonDataSourceV2,
    shortName: String,
    outputSchema: StructType,
    options: CaseInsensitiveStringMap,
    runner: PythonStreamingSourceRunner)
  extends PythonMicroBatchStreamBase(ds, shortName, outputSchema, options, runner)
  with SupportsAdmissionControl {

  override def latestOffset(): Offset = {
    if (runner.isRealTimeMode) return super.latestOffset()
    throw new IllegalStateException("latestOffset without parameters is not expected to be " +
      "called. Please use latestOffset(startOffset: Offset, limit: ReadLimit) instead.")
  }

  override def latestOffset(startOffset: Offset, limit: ReadLimit): Offset = {
    if (runner.isRealTimeMode) {
      currentRealTimeOffset = Some(startOffset)
      startOffset
    } else PythonStreamingSourceOffset(runner.latestOffset(startOffset, limit))
  }

  override def getDefaultReadLimit: ReadLimit = {
    val readLimitJson = runner.getDefaultReadLimit()
    if (runner.isRealTimeMode) {
      // Real-time mode reads all available data and ignores read limits, so reject any other
      // limit instead of silently ignoring it.
      val readLimitType = Try(parse(readLimitJson) \ "_type").toOption match {
        case Some(JString(name)) => name
        case _ => "unknown"
      }
      if (readLimitType != "ReadAllAvailable") {
        throw new SparkUnsupportedOperationException(
          errorClass = "STREAMING_REAL_TIME_MODE.READ_LIMIT_NOT_SUPPORTED",
          messageParameters = Map("sourceName" -> shortName, "readLimit" -> readLimitType))
      }
    }
    PythonStreamingSourceReadLimit(readLimitJson)
  }

  override def reportLatestOffset(): Offset = {
    if (runner.isRealTimeMode) return super.latestOffset()
    val offsetJson = runner.reportLatestOffset()
    if (offsetJson == null) {
      null
    } else {
      PythonStreamingSourceOffset(offsetJson)
    }
  }
}

class PythonMicroBatchStreamWithTriggerAvailableNow(
    ds: PythonDataSourceV2,
    shortName: String,
    outputSchema: StructType,
    options: CaseInsensitiveStringMap,
    runner: PythonStreamingSourceRunner)
  extends PythonMicroBatchStreamWithAdmissionControl(ds, shortName, outputSchema, options, runner)
  with SupportsTriggerAvailableNow {

  override def prepareForTriggerAvailableNow(): Unit = {
    runner.prepareForTriggerAvailableNow()
  }
}

private[sql] trait PythonMicroBatchStreamWithRealTimeMode extends SupportsRealTimeMode {
  self: PythonMicroBatchStreamBase =>

  private var plannedStart: Offset = _
  override def prepareForRealTimeMode(): Unit = {
    prepareRealTimeReader()
    runner.prepareForRealTimeMode()
  }

  override def planInputPartitions(start: Offset): Array[InputPartition] = {
    val partitions: Array[InputPartition] =
      runner.planRealTimePartitions(start.json()).zipWithIndex.map {
        case (partition, index) =>
          PythonRealTimeInputPartition(index, partition)
      }
    plannedStart = start
    currentRealTimeOffset = Some(start)
    partitions
  }

  override def mergeOffsets(offsets: Array[PartitionOffset]): Offset = {
    require(plannedStart != null, "Real-time partitions must be planned before merging")
    val merged = if (offsets.isEmpty) plannedStart else PythonStreamingSourceOffset(
      runner.mergeOffsets(offsets.map(_.asInstanceOf[PythonStreamingSourcePartitionOffset].json)))
    currentRealTimeOffset = Some(merged)
    merged
  }
}

object PythonMicroBatchStream {
  private var currentId = 0
  def nextStreamId: Int = synchronized {
    currentId = currentId + 1
    currentId
  }

  def createPythonStreamingSourceRunner(
      ds: PythonDataSourceV2,
      shortName: String,
      outputSchema: StructType,
      options: CaseInsensitiveStringMap): PythonStreamingSourceRunner = {

    // Below methods were called during the construction of PythonMicroBatchStream, so there is no
    // timing/sequencing issue of calling them in here.
    def createDataSourceFunc: PythonFunction =
      ds.source.createPythonFunction(
        ds.getOrCreateDataSourceInPython(
          shortName,
          options,
          Some(outputSchema)).dataSource)

    new PythonStreamingSourceRunner(createDataSourceFunc, outputSchema)
  }
}
