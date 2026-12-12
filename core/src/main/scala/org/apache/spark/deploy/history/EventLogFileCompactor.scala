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

package org.apache.spark.deploy.history

import java.io.IOException
import java.net.URI
import java.nio.charset.CharacterCodingException
import java.util.ServiceLoader

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, FileSystem, Path}

import org.apache.spark.SparkConf
import org.apache.spark.deploy.history.EventFilter.FilterStatistics
import org.apache.spark.internal.{Logging, MDC}
import org.apache.spark.internal.LogKeys
import org.apache.spark.internal.config.History
import org.apache.spark.scheduler.{ReplayListenerBus, SparkListenerEvent, SparkListenerInterface}
import org.apache.spark.util.Utils

/**
 * This class compacts the old event log files into one compact file, via two phases reading:
 *
 * 1) Initialize available [[EventFilterBuilder]] instances, and replay the old event log files with
 * builders, so that these builders can gather the information to create [[EventFilter]] instances.
 * 2) Initialize [[EventFilter]] instances from [[EventFilterBuilder]] instances, and replay the
 * old event log files with filters. Rewrite the events to the compact file which the filters decide
 * to accept.
 *
 * This class will calculate the score based on statistic from [[EventFilter]] instances, which
 * represents approximate rate of filtered-out events. Score is being calculated via applying
 * heuristic; task events tend to take most size in event log.
 */
class EventLogFileCompactor(
    sparkConf: SparkConf,
    hadoopConf: Configuration,
    fs: FileSystem,
    maxFilesToRetain: Int,
    compactionThresholdScore: Double) extends Logging {

  require(maxFilesToRetain > 0, "Max event log files to retain should be higher than 0.")

  /**
   * Compacts the old event log files into one compact file, and clean old event log files being
   * compacted away.
   *
   * This method assumes caller will provide the sorted list of files which are sorted by
   * the index of event log file, with at most one compact file placed first if it exists.
   *
   * When compacting the files, the range of compaction for given file list is determined as:
   * (first ~ the file where there're `maxFilesToRetain` files on the right side)
   *
   * This method skips compaction for some circumstances described below:
   * - not enough files on the range of compaction
   * - score is lower than the threshold of compaction (meaning compaction won't help much)
   * - replay does not fully read the files to compact (e.g. some lines exceed the event log
   *   line-length limit), so the filters cannot know whether the events are still needed
   * - an event filter builder fails to process an event, so its filter cannot know whether the
   *   events are still needed
   *
   * This method throws InterruptedException if the replay bus removes an event filter builder
   * because the thread is interrupted.
   *
   * If this method returns the compaction result as SUCCESS, caller needs to re-read the list
   * of event log files, as new compact file is available as well as old event log files are
   * removed.
   */
  def compact(eventLogFiles: Seq[FileStatus]): CompactionResult = {
    assertPrecondition(eventLogFiles)

    if (eventLogFiles.length < maxFilesToRetain) {
      return CompactionResult(CompactionResultCode.NOT_ENOUGH_FILES, None)
    }

    val filesToCompact = findFilesToCompact(eventLogFiles)
    if (filesToCompact.isEmpty) {
      CompactionResult(CompactionResultCode.NOT_ENOUGH_FILES, None)
    } else {
      initializeBuilders(fs, filesToCompact.map(_.getPath)) match {
        case None =>
          CompactionResult(CompactionResultCode.INCOMPLETE_REPLAY, None)

        case Some(builders) =>
          val filters = builders.map(_.createFilter())
          val minScore = filters.flatMap(_.statistics()).map(calculateScore).min

          if (minScore < compactionThresholdScore) {
            CompactionResult(CompactionResultCode.LOW_SCORE_FOR_COMPACTION, None)
          } else {
            // Replay read every line of these files within the line-length limit, so the
            // reads in rewrite stay within it as well.
            rewrite(filters, filesToCompact)
            cleanupCompactedFiles(filesToCompact)
            CompactionResult(CompactionResultCode.SUCCESS, Some(
              RollingEventLogFilesWriter.getEventLogFileIndex(filesToCompact.last.getPath.getName)))
          }
      }
    }
  }

  private def assertPrecondition(eventLogFiles: Seq[FileStatus]): Unit = {
    val idxCompactedFiles = eventLogFiles.zipWithIndex.filter { case (file, _) =>
      EventLogFileWriter.isCompacted(file.getPath)
    }
    require(idxCompactedFiles.size < 2 && idxCompactedFiles.headOption.forall(_._2 == 0),
      "The number of compact files should be at most 1, and should be placed first if exists.")
  }

  /**
   * Loads all available EventFilterBuilders in classloader via ServiceLoader, and initializes
   * them via replaying events in given files.
   *
   * Returns None if the builders do not see every event in the given files: a line over the
   * line-length limit is skipped, replay stops in the middle of a file on an error, or a builder
   * fails to process an event, which the bus only logs before going on. The builders have not
   * seen the missed events (e.g. the start of a live job), so filters created from them could
   * reject events that are still needed, and those events would be lost once the original files
   * are removed.
   *
   * Throws InterruptedException if the bus removes a builder because the thread is interrupted.
   */
  private def initializeBuilders(
      fs: FileSystem,
      files: Seq[Path]): Option[Seq[EventFilterBuilder]] = {
    val bus = new CompactionReplayListenerBus(ReplayListenerBus.maxLineLength(sparkConf))

    val builders = ServiceLoader.load(classOf[EventFilterBuilder],
      Utils.getContextOrSparkClassLoader).asScala.toSeq
    builders.foreach(bus.addListener)

    // Stop at the first file that is not fully replayed, as compaction will not proceed. The
    // check happens between files, so that file itself is still read to the end.
    val replayedAll = files.forall { log =>
      val completed = Utils.tryWithResource(EventLogFileReader.openEventLog(log, fs)) { in =>
        try {
          bus.replay(in, log.getName)
        } catch {
          case e: CharacterCodingException =>
            logWarning(log"Event log file ${MDC(LogKeys.PATH, log)} contains malformed input")
            throw e
        }
      }
      if (bus.listenerInterrupted) {
        throw new InterruptedException(s"Interrupted while replaying ${log.getName}")
      } else if (bus.numSkippedLines > 0) {
        logWarning(log"Skipping compaction of event log files in " +
          log"${MDC(LogKeys.PATH, log.getParent)}: ${MDC(LogKeys.FILE_NAME, log.getName)} has " +
          log"lines longer than ${MDC(LogKeys.CONFIG, History.EVENT_LOG_MAX_LINE_LENGTH.key)} " +
          log"(${MDC(LogKeys.MAX_SIZE, ReplayListenerBus.maxLineLength(sparkConf))} bytes). " +
          log"Compaction of this application stays skipped until the limit is increased and " +
          log"a new event log file is rolled.")
        false
      } else if (!completed) {
        logWarning(log"Skipping compaction of event log files in " +
          log"${MDC(LogKeys.PATH, log.getParent)}: failed to replay " +
          log"${MDC(LogKeys.FILE_NAME, log.getName)} entirely. Compaction of this application " +
          log"stays skipped.")
        false
      } else if (bus.listenerFailed) {
        logWarning(log"Skipping compaction of event log files in " +
          log"${MDC(LogKeys.PATH, log.getParent)}: an event filter builder failed while " +
          log"replaying ${MDC(LogKeys.FILE_NAME, log.getName)}.")
        false
      } else {
        true
      }
    }

    if (replayedAll) Some(builders) else None
  }

  private def calculateScore(stats: FilterStatistics): Double = {
    // For now it's simply measuring how many task events will be filtered out (rejected)
    // but it can be sophisticated later once we get more heuristic information and found
    // the case where this simple calculation doesn't work.
    (stats.totalTasks - stats.liveTasks) * 1.0 / stats.totalTasks
  }

  /**
   * This method rewrites the event log files into one compact file: the compact file will only
   * contain the events which pass the filters. Events will be dropped only when all filters
   * decide to reject the event or don't mind about the event. Otherwise, the original line for
   * the event is written to the compact file as it is.
   */
  private[history] def rewrite(
      filters: Seq[EventFilter],
      eventLogFiles: Seq[FileStatus]): String = {
    require(eventLogFiles.nonEmpty)

    val lastIndexEventLogPath = eventLogFiles.last.getPath
    val logWriter = new CompactedEventLogFileWriter(lastIndexEventLogPath, "dummy", None,
      lastIndexEventLogPath.getParent.toUri, sparkConf, hadoopConf)

    val startTime = System.currentTimeMillis()
    logWriter.start()
    eventLogFiles.foreach { file =>
      EventFilter.applyFilterToFile(fs, filters, file.getPath,
        onAccepted = (line, _) => logWriter.writeEvent(line, flushLogger = true),
        onRejected = (_, _) => {},
        onUnidentified = line => logWriter.writeEvent(line, flushLogger = true)
      )
    }
    logWriter.stop()
    val duration = System.currentTimeMillis() - startTime
    logInfo(log"Finished rewriting eventLog files to ${MDC(LogKeys.PATH, logWriter.logPath)}" +
      log" took ${MDC(LogKeys.TOTAL_TIME, duration)} ms.")

    logWriter.logPath
  }

  private def cleanupCompactedFiles(files: Seq[FileStatus]): Unit = {
    files.foreach { file =>
      var deleted = false
      try {
        deleted = fs.delete(file.getPath, true)
      } catch {
        case _: IOException =>
      }
      if (!deleted) {
        logWarning(log"Failed to remove ${MDC(LogKeys.PATH, file.getPath)} / skip removing.")
      }
    }
  }

  private def findFilesToCompact(eventLogFiles: Seq[FileStatus]): Seq[FileStatus] = {
    val numNormalEventLogFiles = {
      if (EventLogFileWriter.isCompacted(eventLogFiles.head.getPath)) {
        eventLogFiles.length - 1
      } else {
        eventLogFiles.length
      }
    }

    // This avoids compacting only compact file.
    if (numNormalEventLogFiles > maxFilesToRetain) {
      eventLogFiles.dropRight(maxFilesToRetain)
    } else {
      Seq.empty
    }
  }
}

/**
 * Describes the result of compaction.
 *
 * @param code The result of compaction.
 * @param compactIndex The index of compact file if the compaction is successful.
 *                     Otherwise it will be None.
 */
case class CompactionResult(code: CompactionResultCode.Value, compactIndex: Option[Long])

object CompactionResultCode extends Enumeration {
  val SUCCESS, NOT_ENOUGH_FILES, LOW_SCORE_FOR_COMPACTION, INCOMPLETE_REPLAY = Value
}

/**
 * This class helps to write compact file; to avoid reimplementing everything, it extends
 * [[SingleEventLogFileWriter]], but only `originalFilePath` is used to determine the
 * path of compact file.
 */
private class CompactedEventLogFileWriter(
    originalFilePath: Path,
    appId: String,
    appAttemptId: Option[String],
    logBaseDir: URI,
    sparkConf: SparkConf,
    hadoopConf: Configuration)
  extends SingleEventLogFileWriter(appId, appAttemptId, logBaseDir, sparkConf, hadoopConf) {

  override val logPath: String = originalFilePath.toUri.toString + EventLogFileWriter.COMPACTED
}

/**
 * A [[ReplayListenerBus]] which records whether a listener failed to process an event, or was
 * removed from the bus on an interrupt. The bus only logs these errors and goes on, so replay
 * still succeeds although the listener has missed events.
 */
private class CompactionReplayListenerBus(maxLineLength: Int)
  extends ReplayListenerBus(maxLineLength) {

  private var failed = false
  private var interrupted = false

  def listenerFailed: Boolean = failed

  def listenerInterrupted: Boolean = interrupted

  override protected def doPostEvent(
      listener: SparkListenerInterface,
      event: SparkListenerEvent): Unit = {
    try {
      super.doPostEvent(listener, event)
    } catch {
      case NonFatal(e) =>
        failed = true
        throw e
    }
  }

  override def removeListenerOnError(listener: SparkListenerInterface): Unit = {
    interrupted = true
    super.removeListenerOnError(listener)
  }
}
