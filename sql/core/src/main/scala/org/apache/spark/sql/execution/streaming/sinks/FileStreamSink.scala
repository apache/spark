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

package org.apache.spark.sql.execution.streaming.sinks

import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}

import org.apache.spark.SparkException
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.{BATCH_ID, ERROR, PATH}
import org.apache.spark.internal.io.FileCommitProtocol
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.classic.ClassicConversions.castToImpl
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.execution.datasources.{BasicWriteJobStatsTracker, FileFormat, FileFormatWriter}
import org.apache.spark.sql.execution.streaming.{ManifestFileCommitProtocol, Sink}
import org.apache.spark.sql.execution.streaming.runtime.{MetadataLogFileIndex, StreamExecution}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.{SerializableConfiguration, Utils}

object FileStreamSink extends Logging {
  // The name of the subdirectory that is used to store metadata about which files are valid.
  val metadataDir = "_spark_metadata"

  /**
   * Internal option: a number added to every batch ID before it is checked against, and recorded
   * in, the sink log. A query that starts from a new checkpoint numbers its batches from 0 again,
   * so without it the sink would skip them as already committed by the previous checkpoint.
   */
  val BATCH_ID_OFFSET_OPTION = "__fileSinkBatchIdOffset"

  /** Returns the latest batch ID in the sink log under `path`, without creating the log. */
  def latestCommittedBatchId(sparkSession: SparkSession, path: Path): Option[Long] = {
    val hadoopConf = sparkSession.sessionState.newHadoopConf()
    val fs = path.getFileSystem(hadoopConf)
    val logPath = getMetadataLogPath(fs, fs.makeQualified(path), sparkSession.sessionState.conf)
    if (fs.exists(logPath)) {
      new FileStreamSinkLog(
        FileStreamSinkLog.VERSION, sparkSession, logPath.toString).getLatestBatchId()
    } else {
      None
    }
  }

  /**
   * Returns true if there is a single path that has a metadata log indicating which files should
   * be read.
   */
  def hasMetadata(path: Seq[String], hadoopConf: Configuration, sqlConf: SQLConf): Boolean = {
    // User explicitly configs to ignore sink metadata.
    if (sqlConf.fileStreamSinkMetadataIgnored) {
      return false
    }

    path match {
      case Seq(singlePath) =>
        try {
          val hdfsPath = new Path(singlePath)
          val fs = hdfsPath.getFileSystem(hadoopConf)
          if (fs.getFileStatus(hdfsPath).isDirectory) {
            val metadataPath = getMetadataLogPath(fs, hdfsPath, sqlConf)
            fs.exists(metadataPath)
          } else {
            false
          }
        } catch {
          case e: SparkException => throw e
          case NonFatal(e) =>
            logWarning(log"Assume no metadata directory. Error while looking for " +
              log"metadata directory in the path: ${MDC(PATH, singlePath)}.", e)
            false
        }
      case _ => false
    }
  }

  def getMetadataLogPath(fs: FileSystem, path: Path, sqlConf: SQLConf): Path = {
    val metadataDir = new Path(path, FileStreamSink.metadataDir)
    FileStreamSink.checkEscapedMetadataPath(fs, metadataDir, sqlConf)
    metadataDir
  }

  /**
   * Checks that the files committed to the sink log of the table at `path` have the partition
   * columns the sink is about to write with. Readers infer the partitioning from the logged
   * paths and skip the files outside of it, so appending files in another layout would hide the
   * files that are already committed. A log without readable files records no layout.
   */
  def checkPartitioningOfCommittedFiles(
      sparkSession: SparkSession,
      path: Path,
      tableName: String,
      partitionColumnNames: Seq[String]): Unit = {
    val sqlConf = sparkSession.sessionState.conf
    val fs = path.getFileSystem(sparkSession.sessionState.newHadoopConf())
    val logPath = getMetadataLogPath(fs, path, sqlConf)
    if (!sqlConf.fileStreamSinkMetadataIgnored && fs.exists(logPath)) {
      val fileIndex = new MetadataLogFileIndex(sparkSession, path, Map.empty, None)
      if (fileIndex.allFiles().nonEmpty) {
        val recordedColumnNames = fileIndex.partitionSpec().partitionColumns.fieldNames.toSeq
        if (recordedColumnNames.length != partitionColumnNames.length ||
            !recordedColumnNames.zip(partitionColumnNames).forall {
              case (recorded, expected) => sqlConf.resolver(recorded, expected)
            }) {
          throw QueryCompilationErrors.fileStreamSinkPartitioningMismatchError(
            tableName, partitionColumnNames, recordedColumnNames)
        }
      }
    }
  }

  def checkEscapedMetadataPath(fs: FileSystem, metadataPath: Path, sqlConf: SQLConf): Unit = {
    if (sqlConf.getConf(SQLConf.STREAMING_CHECKPOINT_ESCAPED_PATH_CHECK_ENABLED)
        && StreamExecution.containsSpecialCharsInPath(metadataPath)) {
      val legacyMetadataPath = new Path(metadataPath.toUri.toString)
      val legacyMetadataPathExists =
        try {
          fs.exists(legacyMetadataPath)
        } catch {
          case NonFatal(e) =>
            // We may not have access to this directory. Don't fail the query if that happens.
            logWarning(log"${MDC(ERROR, e.getMessage)}", e)
            false
        }
      if (legacyMetadataPathExists) {
        throw QueryExecutionErrors.legacyMetadataPathExistsError(metadataPath, legacyMetadataPath)
      }
    }
  }

  /**
   * Returns true if the path is the metadata dir or its ancestor is the metadata dir.
   * E.g.:
   *  - ancestorIsMetadataDirectory(/.../_spark_metadata) => true
   *  - ancestorIsMetadataDirectory(/.../_spark_metadata/0) => true
   *  - ancestorIsMetadataDirectory(/a/b/c) => false
   */
  def ancestorIsMetadataDirectory(path: Path, hadoopConf: Configuration): Boolean = {
    val fs = path.getFileSystem(hadoopConf)
    var currentPath = path.makeQualified(fs.getUri, fs.getWorkingDirectory)
    while (currentPath != null) {
      if (currentPath.getName == FileStreamSink.metadataDir) {
        return true
      } else {
        currentPath = currentPath.getParent
      }
    }
    false
  }
}

/**
 * A sink that writes out results to parquet files.  Each batch is written out to a unique
 * directory. After all of the files in a batch have been successfully written, the list of
 * file paths is appended to the log atomically. In the case of partial failures, some duplicate
 * data may be present in the target directory, but only one copy of each file will be present
 * in the log.
 */
class FileStreamSink(
    sparkSession: SparkSession,
    path: String,
    fileFormat: FileFormat,
    partitionColumnNames: Seq[String],
    options: Map[String, String]) extends Sink with Logging {

  import FileStreamSink._

  private val hadoopConf = sparkSession.sessionState.newHadoopConf()
  private val basePath = new Path(path)
  if (!basePath.isAbsolute) {
    throw QueryExecutionErrors.notAbsolutePathError(basePath)
  }
  private val logPath = getMetadataLogPath(basePath.getFileSystem(hadoopConf), basePath,
    sparkSession.sessionState.conf)
  private val retention = options.get("retention").map(Utils.timeStringAsMs)
  private val batchIdOffset = options.get(BATCH_ID_OFFSET_OPTION).map(_.toLong).getOrElse(0L)
  private val fileLog = new FileStreamSinkLog(FileStreamSinkLog.VERSION, sparkSession,
    logPath.toString, retention)

  private def basicWriteJobStatsTracker: BasicWriteJobStatsTracker = {
    val serializableHadoopConf = new SerializableConfiguration(hadoopConf)
    new BasicWriteJobStatsTracker(serializableHadoopConf, BasicWriteJobStatsTracker.metrics)
  }

  override def addBatch(batchId: Long, data: DataFrame): Unit = {
    val logBatchId = batchId + batchIdOffset
    if (logBatchId <= fileLog.getLatestBatchId().getOrElse(-1L)) {
      logInfo(log"Skipping already committed batch ${MDC(BATCH_ID, batchId)}")
    } else {
      val committer = FileCommitProtocol.instantiate(
        className = sparkSession.sessionState.conf.streamingFileCommitProtocolClass,
        jobId = logBatchId.toString,
        outputPath = path)

      committer match {
        case manifestCommitter: ManifestFileCommitProtocol =>
          manifestCommitter.setupManifestOptions(fileLog, logBatchId)
        case _ =>  // Do nothing
      }

      // Get the actual partition columns as attributes after matching them by name with
      // the given columns names.
      val partitionColumns: Seq[Attribute] = partitionColumnNames.map { col =>
        val nameEquality = data.sparkSession.sessionState.conf.resolver
        data.logicalPlan.output.find(f => nameEquality(f.name, col)).getOrElse {
          throw QueryExecutionErrors.partitionColumnNotFoundInSchemaError(col, data.schema)
        }
      }
      val qe = data.queryExecution

      FileFormatWriter.write(
        sparkSession = sparkSession,
        plan = qe.executedPlan,
        fileFormat = fileFormat,
        committer = committer,
        outputSpec = FileFormatWriter.OutputSpec(path, Map.empty, qe.analyzed.output),
        hadoopConf = hadoopConf,
        partitionColumns = partitionColumns,
        bucketSpec = None,
        statsTrackers = Seq(basicWriteJobStatsTracker),
        options = options)
    }
  }

  override def toString: String = s"FileSink[$path]"
}
