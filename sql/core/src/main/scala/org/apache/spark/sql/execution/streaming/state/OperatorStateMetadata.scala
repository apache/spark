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

package org.apache.spark.sql.execution.streaming.state

import java.io.{BufferedReader, InputStreamReader}
import java.nio.charset.StandardCharsets

import scala.collection.immutable.ArraySeq
import scala.reflect.ClassTag

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FSDataInputStream, FSDataOutputStream, Path, PathFilter}
import org.json4s.{DefaultFormats, Formats, JBool, JObject, NoTypeHints}
import org.json4s.jackson.JsonMethods.{compact, parse, render}
import org.json4s.jackson.Serialization

import org.apache.spark.internal.{Logging, LogKeys}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.datasources.v2.state.StateDataSourceErrors
import org.apache.spark.sql.execution.streaming.checkpointing.{CheckpointFileManager, CommitLog, MetadataVersionUtil}
import org.apache.spark.sql.execution.streaming.checkpointing.CheckpointFileManager.CancellableFSDataOutputStream
import org.apache.spark.sql.execution.streaming.operators.stateful.StateStoreWriter
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinHelper.JoinStateOrder
import org.apache.spark.sql.execution.streaming.runtime.StreamingCheckpointConstants.DIR_NAME_OFFSETS
import org.apache.spark.sql.execution.streaming.runtime.StreamingQueryCheckpointMetadata
import org.apache.spark.sql.execution.streaming.state.OperatorStateMetadataUtils.{OperatorStateMetadataReader, OperatorStateMetadataWriter}

/**
 * Metadata for a state store instance.
 */
trait StateStoreMetadata {
  def storeName: String
  def numColsPrefixKey: Int
  def numPartitions: Int
}

case class StateStoreMetadataV1(storeName: String, numColsPrefixKey: Int, numPartitions: Int)
  extends StateStoreMetadata

case class StateStoreMetadataV2(
    storeName: String,
    numColsPrefixKey: Int,
    numPartitions: Int,
    stateSchemaFilePaths: List[String])
  extends StateStoreMetadata with Serializable

object StateStoreMetadataV2 {
  private implicit val formats: Formats = Serialization.formats(NoTypeHints)

  @scala.annotation.nowarn
  private implicit val manifest = Manifest
    .classType[StateStoreMetadataV2](implicitly[ClassTag[StateStoreMetadataV2]].runtimeClass)
}

/**
 * Information about a stateful operator.
 */
trait OperatorInfo {
  def operatorId: Long
  def operatorName: String
}

case class OperatorInfoV1(operatorId: Long, operatorName: String) extends OperatorInfo

trait OperatorStateMetadata {

  def version: Int

  def operatorInfo: OperatorInfo

  def stateStoresMetadata: Seq[StateStoreMetadata]
}

case class OperatorStateMetadataV1(
    operatorInfo: OperatorInfoV1,
    stateStoreInfo: Array[StateStoreMetadataV1]) extends OperatorStateMetadata {
  override def version: Int = 1

  override def stateStoresMetadata: Seq[StateStoreMetadata] =
    ArraySeq.unsafeWrapArray(stateStoreInfo)
}

case class OperatorStateMetadataV2(
    operatorInfo: OperatorInfoV1,
    stateStoreInfo: Array[StateStoreMetadataV2],
    operatorPropertiesJson: String) extends OperatorStateMetadata {
  override def version: Int = 2

  override def stateStoresMetadata: Seq[StateStoreMetadata] =
    ArraySeq.unsafeWrapArray(stateStoreInfo)
}

object OperatorStateMetadataUtils extends Logging {

  sealed trait OperatorStateMetadataReader {
    def version: Int

    def read(): Option[OperatorStateMetadata]
  }

  sealed trait OperatorStateMetadataWriter {
    def version: Int
    def write(operatorMetadata: OperatorStateMetadata): Unit
  }

  private implicit val formats: Formats = Serialization.formats(NoTypeHints)

  def readMetadata(
      inputStream: FSDataInputStream,
      expectedVersion: Int): Option[OperatorStateMetadata] = {
    val inputReader =
      new BufferedReader(new InputStreamReader(inputStream, StandardCharsets.UTF_8))
    try {
      val versionStr = inputReader.readLine()
      val version = MetadataVersionUtil.validateVersion(versionStr, 2)
      if (version != expectedVersion) {
        throw new IllegalArgumentException(s"Expected version $expectedVersion, but found $version")
      }
      Some(deserialize(version, inputReader))
    } finally {
      inputStream.close()
    }
  }

  def writeMetadata(
      outputStream: CancellableFSDataOutputStream,
      operatorMetadata: OperatorStateMetadata,
      metadataFilePath: Path): Unit = {
    try {
      outputStream.write(s"v${operatorMetadata.version}\n".getBytes(StandardCharsets.UTF_8))
      OperatorStateMetadataUtils.serialize(outputStream, operatorMetadata)
      outputStream.close()
    } catch {
      case e: Throwable =>
        logError(
          log"Fail to write state metadata file to ${MDC(LogKeys.META_FILE, metadataFilePath)}", e)
        outputStream.cancel()
        throw e
    }
  }

  def deserialize(
      version: Int,
      in: BufferedReader): OperatorStateMetadata = {
    version match {
      case 1 =>
        Serialization.read[OperatorStateMetadataV1](in)
      case 2 =>
        Serialization.read[OperatorStateMetadataV2](in)

      case _ =>
        throw new IllegalArgumentException(s"Failed to deserialize operator metadata with " +
          s"version=$version")
    }
  }

  def serialize(
      out: FSDataOutputStream,
      operatorStateMetadata: OperatorStateMetadata): Unit = {
    operatorStateMetadata.version match {
      case 1 =>
        Serialization.write(operatorStateMetadata.asInstanceOf[OperatorStateMetadataV1], out)
      case 2 =>
        Serialization.write(operatorStateMetadata.asInstanceOf[OperatorStateMetadataV2], out)
      case _ =>
        throw new IllegalArgumentException(s"Failed to serialize operator metadata with " +
          s"version=${operatorStateMetadata.version}")
    }
  }

  def getLastOffsetBatch(session: SparkSession, checkpointLocation: String): Long = {
    val offsetLog = new StreamingQueryCheckpointMetadata(
      session, checkpointLocation, readOnly = true).offsetLog
    offsetLog.getLatest().map(_._1).getOrElse(throw
      StateDataSourceErrors.offsetLogUnavailable(0, checkpointLocation))
  }

  def getLastCommittedBatch(session: SparkSession, checkpointLocation: String): Option[Long] = {
    val commitLog = new StreamingQueryCheckpointMetadata(
      session, checkpointLocation, readOnly = true).commitLog
    commitLog.getLatest().map(_._1)
  }
}

object OperatorStateMetadataReader {
  def createReader(
      stateCheckpointPath: Path,
      hadoopConf: Configuration,
      version: Int,
      batchId: Long,
      createMetadataDir: Boolean = true): OperatorStateMetadataReader = {
    version match {
      case 1 =>
        new OperatorStateMetadataV1Reader(stateCheckpointPath, hadoopConf)
      case 2 =>
        new OperatorStateMetadataV2Reader(stateCheckpointPath, hadoopConf, batchId,
          createMetadataDir)
      case _ =>
        throw new IllegalArgumentException(s"Failed to create reader for operator metadata " +
          s"with version=$version")
    }
  }
}

object OperatorStateMetadataWriter {
  /**
   * @param replaceExisting for version 2, replace a record that already exists for the batch
   *                        instead of keeping it, see [[OperatorStateMetadataV2Writer]]
   */
  def createWriter(
      stateCheckpointPath: Path,
      hadoopConf: Configuration,
      version: Int,
      currentBatchId: Option[Long] = None,
      replaceExisting: Boolean = false): OperatorStateMetadataWriter = {
    version match {
      case 1 =>
        new OperatorStateMetadataV1Writer(stateCheckpointPath, hadoopConf)
      case 2 =>
        if (currentBatchId.isEmpty) {
          throw new IllegalArgumentException("currentBatchId is required for version 2")
        }
        new OperatorStateMetadataV2Writer(
          stateCheckpointPath, hadoopConf, currentBatchId.get, replaceExisting)
      case _ =>
          throw new IllegalArgumentException(s"Failed to create writer for operator metadata " +
          s"with version=$version")
    }
  }
}

object OperatorStateMetadataV1 {
  def metadataFilePath(stateCheckpointPath: Path): Path =
    new Path(new Path(stateCheckpointPath, "_metadata"), "metadata")
}

object OperatorStateMetadataV2 {
  private implicit val formats: Formats = Serialization.formats(NoTypeHints)

  @scala.annotation.nowarn
  private implicit val manifest = Manifest
    .classType[OperatorStateMetadataV2](implicitly[ClassTag[OperatorStateMetadataV2]].runtimeClass)

  def metadataDirPath(stateCheckpointPath: Path): Path =
    new Path(new Path(stateCheckpointPath, "_metadata"), "v2")

  def metadataFilePath(stateCheckpointPath: Path, currentBatchId: Long): Path =
    new Path(metadataDirPath(stateCheckpointPath), currentBatchId.toString)
}

/**
 * Write OperatorStateMetadata into the state checkpoint directory.
 */
class OperatorStateMetadataV1Writer(
    stateCheckpointPath: Path,
    hadoopConf: Configuration)
  extends OperatorStateMetadataWriter with Logging {

  private val metadataFilePath = OperatorStateMetadataV1.metadataFilePath(stateCheckpointPath)

  private lazy val fm = CheckpointFileManager.create(stateCheckpointPath, hadoopConf)

  override def version: Int = 1

  def write(operatorMetadata: OperatorStateMetadata): Unit = {
    if (fm.exists(metadataFilePath)) return

    fm.mkdirs(metadataFilePath.getParent)
    val outputStream = fm.createAtomic(metadataFilePath, overwriteIfPossible = false)
    OperatorStateMetadataUtils.writeMetadata(outputStream, operatorMetadata, metadataFilePath)
  }
}

/**
 * Read OperatorStateMetadata from the state checkpoint directory. This class will only be
 * used to read OperatorStateMetadataV1.
 * OperatorStateMetadataV2 will be read by the OperatorStateMetadataLog.
 */
class OperatorStateMetadataV1Reader(
    stateCheckpointPath: Path,
    hadoopConf: Configuration) extends OperatorStateMetadataReader {
  override def version: Int = 1

  private val metadataFilePath = OperatorStateMetadataV1.metadataFilePath(stateCheckpointPath)

  private lazy val fm = CheckpointFileManager.create(stateCheckpointPath, hadoopConf)

  def read(): Option[OperatorStateMetadata] = {
    val inputStream = fm.open(metadataFilePath)
    OperatorStateMetadataUtils.readMetadata(inputStream, version)
  }
}

/**
 * Writes the record of a batch once: a record that already exists for the batch is kept, unless
 * `replaceExisting`, which only the first micro-batch of a run may set, as the record of that
 * batch can then only come from an earlier attempt that never committed.
 */
class OperatorStateMetadataV2Writer(
    stateCheckpointPath: Path,
    hadoopConf: Configuration,
    currentBatchId: Long,
    replaceExisting: Boolean = false) extends OperatorStateMetadataWriter {

  private val metadataFilePath = OperatorStateMetadataV2.metadataFilePath(
    stateCheckpointPath, currentBatchId)

  private lazy val fm = CheckpointFileManager.create(stateCheckpointPath, hadoopConf)

  override def version: Int = 2

  override def write(operatorMetadata: OperatorStateMetadata): Unit = {
    if (fm.exists(metadataFilePath)) {
      if (!replaceExisting) return
      // A checkpoint file manager may keep an existing file when it cannot overwrite it.
      fm.delete(metadataFilePath)
    }

    fm.mkdirs(metadataFilePath.getParent)
    val outputStream = fm.createAtomic(metadataFilePath, overwriteIfPossible = false)
    OperatorStateMetadataUtils.writeMetadata(outputStream, operatorMetadata, metadataFilePath)
  }
}

class OperatorStateMetadataV2Reader(
    stateCheckpointPath: Path,
    hadoopConf: Configuration,
    batchId: Long,
    createMetadataDir: Boolean = true) extends OperatorStateMetadataReader with Logging {

  // Check that the requested batchId is available in the checkpoint directory
  val baseCheckpointDir = stateCheckpointPath.getParent.getParent
  val lastAvailOffset = listOffsets(baseCheckpointDir).lastOption.getOrElse(-1L)
  if (batchId > lastAvailOffset) {
    throw StateDataSourceErrors.failedToReadOperatorMetadata(baseCheckpointDir.toString, batchId)
  }

  private val metadataDirPath = OperatorStateMetadataV2.metadataDirPath(stateCheckpointPath)
  private lazy val fm = CheckpointFileManager.create(metadataDirPath, hadoopConf)

  if (createMetadataDir && !fm.exists(metadataDirPath.getParent)) {
    fm.mkdirs(metadataDirPath.getParent)
  } else if (!createMetadataDir) {
    logInfo(log"Skipping metadata directory creation (createMetadataDir=false) " +
      log"at ${MDC(LogKeys.CHECKPOINT_LOCATION, baseCheckpointDir.toString)}")
  }

  override def version: Int = 2

  // List the available offsets in the offset directory
  private def listOffsets(baseCheckpointDir: Path): Array[Long] = {
    val offsetLog = new Path(baseCheckpointDir, DIR_NAME_OFFSETS)
    val fm = CheckpointFileManager.create(offsetLog, hadoopConf)
    if (!fm.exists(offsetLog)) {
      return Array.empty
    }
    // Offset Log files are numeric so we want to skip any files that don't
    // conform to this
    fm.list(offsetLog)
      .filter(f => !f.getPath.getName.startsWith(".")) // ignore hidden files
      .flatMap(f => scala.util.Try(f.getPath.getName.toLong).toOption)
      .sorted
  }

  // List the available batches in the operator metadata directory
  private def listOperatorMetadataBatches(): Array[Long] = {
    // If parent doesn't exist, return empty array rather than throwing an exception
    if (!fm.exists(metadataDirPath.getParent) || !fm.exists(metadataDirPath)) {
      return Array.empty
    }

    // filter out non-numeric file names (as OperatorStateMetadataV2 file names are numeric)
    fm.list(metadataDirPath)
      .flatMap(f => scala.util.Try(f.getPath.getName.toLong).toOption)
      .sorted
  }

  override def read(): Option[OperatorStateMetadata] = {
    val batches = listOperatorMetadataBatches()
    val lastBatchId = batches.filter(_ <= batchId).lastOption
    if (lastBatchId.isEmpty) {
      throw StateDataSourceErrors.failedToReadOperatorMetadata(stateCheckpointPath.toString,
        batchId)
    } else {
      val metadataFilePath = OperatorStateMetadataV2.metadataFilePath(
        stateCheckpointPath, lastBatchId.get)
      val inputStream = fm.open(metadataFilePath)
      OperatorStateMetadataUtils.readMetadata(inputStream, version)
    }
  }
}

/**
 * A helper class to manage the metadata files for the operator state checkpoint.
 * This class is used to manage the metadata files for OperatorStateMetadataV2, and
 * provides utils to purge the oldest files such that we only keep the metadata files
 * for which a commit log is present
 * @param checkpointLocation The root path of the checkpoint directory
 * @param sparkSession The sparkSession that is used to access the hadoopConf
 * @param stateStoreWriter The operator that this fileManager is being created for
 */
class OperatorStateMetadataV2FileManager(
    checkpointLocation: Path,
    sparkSession: SparkSession,
    stateStoreWriter: StateStoreWriter) extends Logging {

  private val hadoopConf = sparkSession.sessionState.newHadoopConf()
  private val stateCheckpointPath = new Path(checkpointLocation, "state")
  private val stateOpIdPath = new Path(
    stateCheckpointPath, stateStoreWriter.getStateInfo.operatorId.toString)
  private val commitLog =
    new CommitLog(sparkSession, new Path(checkpointLocation, "commits").toString)
  private val stateSchemaPath = stateStoreWriter.stateSchemaDirPath()
  private val metadataDirPath = OperatorStateMetadataV2.metadataDirPath(stateOpIdPath)
  private lazy val fm = CheckpointFileManager.create(metadataDirPath, hadoopConf)

  protected def isBatchFile(path: Path): Boolean = {
    try {
      path.getName.toLong
      true
    } catch {
      case _: NumberFormatException => false
    }
  }

  /**
   * A `PathFilter` to filter only batch files
   */
  protected val batchFilesFilter: PathFilter = (path: Path) => isBatchFile(path)

  private def pathToBatchId(path: Path): Long = {
    path.getName.toLong
  }

  def purgeMetadataFiles(): Unit = {
    val thresholdBatchId = findThresholdBatchId()
    if (thresholdBatchId != 0) {
      val earliestBatchIdKept = deleteMetadataFiles(thresholdBatchId)
      // we need to delete everything from 0 to (earliestBatchIdKept - 1), inclusive
      // TODO: [SPARK-50845]: Currently, deleteSchemaFiles is a no-op since earliestBatchIdKept
      // is always 0, and the earliest schema file to 'keep' is -1.
      deleteSchemaFiles(earliestBatchIdKept - 1)
    }
  }

  // We only want to keep the metadata and schema files for which the commit
  // log is present, so we will delete any file that precedes the batch for the oldest
  // commit log
  private def findThresholdBatchId(): Long = {
    commitLog.listBatchesOnDisk.headOption.getOrElse(0L)
  }

  // TODO: [SPARK-50845]: Currently, deleteSchemaFiles is a no-op since thresholdBatchId
  // is always -1
  private def deleteSchemaFiles(thresholdBatchId: Long): Unit = {
    if (thresholdBatchId <= 0) {
      return
    }
    // StateSchemaV3 filenames are of the format {batchId}_{UUID}
    // so we want to filter for files that do not have this format
    val schemaFiles = fm.list(stateSchemaPath).sorted.map(_.getPath)
    val filesBeforeThreshold = schemaFiles.filter { path =>
      scala.util.Try(path.getName.split("_").head.toLong)
        .toOption
        .exists(_ <= thresholdBatchId)
    }
    filesBeforeThreshold.foreach { path =>
      fm.delete(path)
    }
  }

  // Deletes all metadata files that are below a thresholdBatchId, except
  // for the latest metadata file so that we have at least 1 metadata and schema
  // file at all times per each stateful query
  // Returns the batchId of the earliest schema file we want to keep
  private def deleteMetadataFiles(thresholdBatchId: Long): Long = {
    val metadataFiles = fm.list(metadataDirPath, batchFilesFilter)

    if (metadataFiles.isEmpty) {
      return -1L // No files to delete
    }

    // get all the metadata files for which we don't have commit logs
    val sortedBatchIds = metadataFiles
      .map(file => pathToBatchId(file.getPath))
      .filter(_ <= thresholdBatchId)
      .sorted

    if (sortedBatchIds.isEmpty) {
      return -1L
    }

    // we don't want to delete the batchId right before the last one
    val latestBatchId = sortedBatchIds.last

    metadataFiles.foreach { batchFile =>
      val batchId = pathToBatchId(batchFile.getPath)
      if (batchId < latestBatchId) {
        fm.delete(batchFile.getPath)
      }
    }

    // TODO: [SPARK-50845]: Return earliest schema file we need after implementing
    // full-rewrite
    0
  }
}

/**
 * Case class used to store additional properties for join operation.
 *
 * @param leftStateOrder what state format version 4 orders the state of the left input by in
 *                       the run that wrote the record, which the next run checks its query
 *                       against. Only state format version 4 records it.
 * @param rightStateOrder the same for the right input
 */
case class StreamingJoinOperatorProperties(
    useVirtualColumnFamilies: Boolean,
    leftStateOrder: Option[JoinStateOrder] = None,
    rightStateOrder: Option[JoinStateOrder] = None) {
  def json: String = {
    val json = JObject(("useVirtualColumnFamilies" -> JBool(useVirtualColumnFamilies)) ::
      leftStateOrder.map("leftStateOrder" -> _.json).toList :::
      rightStateOrder.map("rightStateOrder" -> _.json).toList)
    compact(render(json))
  }
}

object StreamingJoinOperatorProperties {
  def fromJson(json: String): StreamingJoinOperatorProperties = {
    implicit val formats: Formats = DefaultFormats
    val parsed = parse(json)
    StreamingJoinOperatorProperties(
      (parsed \ "useVirtualColumnFamilies").extract[Boolean],
      (parsed \ "leftStateOrder").toOption.map(JoinStateOrder.fromJson),
      (parsed \ "rightStateOrder").toOption.map(JoinStateOrder.fromJson))
  }
}
