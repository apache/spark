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

package org.apache.spark.sql.execution.streaming.runtime

import java.util.{Collections, IdentityHashMap}
import java.util.concurrent._
import java.util.concurrent.atomic.{AtomicLong, AtomicReference}

import scala.annotation.tailrec
import scala.util.control.NonFatal

import org.apache.spark.{SparkIllegalArgumentException, SparkRuntimeException, SparkThrowable}
import org.apache.spark.internal.LogKeys.{BATCH_ID, COUNT, PRETTY_ID_STRING}
import org.apache.spark.sql.catalyst.streaming.WriteToStream
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.datasources.v2.python.PythonMicroBatchStreamWithRealTimeMode
import org.apache.spark.sql.execution.python.streaming.PythonRealTimeDriverExchangeAbortedException
import org.apache.spark.sql.execution.streaming.{AvailableNowTrigger, OneTimeTrigger, ProcessingTimeTrigger, RealTimeTrigger, StreamingErrors}
import org.apache.spark.sql.execution.streaming.checkpointing.{AsyncCommitLog, AsyncOffsetSeqLog, CommitMetadataBase, OffsetSeqBase, OffsetSeqLog}
import org.apache.spark.sql.execution.streaming.operators.stateful.StateStoreWriter
import org.apache.spark.sql.streaming.{StreamingQueryException, Trigger}
import org.apache.spark.util.{Clock, ErrorNotifier, ThreadUtils}

/**
 * Class to execute micro-batches when async progress tracking is enabled
 */
class AsyncProgressTrackingMicroBatchExecution(
    sparkSession: SparkSession,
    trigger: Trigger,
    triggerClock: Clock,
    extraOptions: Map[String, String],
    plan: WriteToStream)
  extends MicroBatchExecution(sparkSession, trigger, triggerClock, extraOptions, plan) {

  import AsyncProgressTrackingMicroBatchExecution._

  protected val asyncProgressTrackingCheckpointingIntervalMs: Long =
    getAsyncProgressTrackingCheckpointingIntervalMs(extraOptions, trigger)

  // Offsets that are ready to be committed by the source.
  // This is needed so that we can call source commit in the same thread as micro-batch execution
  // to be thread safe
  private val sourceCommitQueue = new ConcurrentLinkedQueue[OffsetSeqBase]()

  // to cache the batch id of the last batch written to storage
  private val lastBatchPersistedToDurableStorage = new AtomicLong(-1)

  // Error that caused RTM to interrupt the query execution thread. ErrorNotifier retains the
  // first async error, which may instead be an earlier failure from a non-interrupting operation.
  private val interruptingAsyncError = new AtomicReference[Throwable]()

  // used to check during the first batch if the pipeline is stateful
  private var isFirstBatch: Boolean = true

  // thread pool is only one thread because we want offset
  // writes to execute in order in a serialized fashion
  protected val asyncWritesExecutorService
  = ThreadUtils.newDaemonSingleThreadExecutorWithRejectedExecutionHandler(
    AsyncProgressTrackingMicroBatchExecution.ASYNC_LOG_WRITE_THREAD_NAME,
    if (trigger.isInstanceOf[RealTimeTrigger]) {
      // Queue capacity 1; with the active task, at most 2 writes are in flight. This bounds
      // buffering so the completion commit of the last batch finishes before the offset commit
      // of the new batch starts.
      1
    } else {
      2 // One for offset commit and one for completion commit.
    },
    new RejectedExecutionHandler() {
      override def rejectedExecution(r: Runnable, executor: ThreadPoolExecutor): Unit = {
        try {
          if (!executor.isShutdown) {
            val start = System.currentTimeMillis()
            executor.getQueue.put(r)
            logDebug(
              s"Async write paused execution for " +
                s"${System.currentTimeMillis() - start} due to task queue being full."
            )
          }
        } catch {
          case e: InterruptedException =>
            Thread.currentThread.interrupt()
            if (hasPythonRealTimeSource) {
              throw e
            }
            throw new RejectedExecutionException("Producer interrupted", e)
          case e: Throwable =>
            logError("Encountered error in async write executor service", e)
            errorNotifier.markError(e)
        }
      }
    })

  /**
   * Manages the metadata from this checkpoint location with async write operations.
   */
  private val asyncCheckpointMetadata =
    new AsyncStreamingQueryCheckpointMetadata(
      sparkSessionForStream,
      resolvedCheckpointRoot,
      asyncWritesExecutorService,
      asyncProgressTrackingCheckpointingIntervalMs,
      triggerClock,
      errorNotifier
    )

  override lazy val offsetLog: AsyncOffsetSeqLog = asyncCheckpointMetadata.offsetLog

  override lazy val commitLog: AsyncCommitLog = asyncCheckpointMetadata.commitLog

  // perform quick validation to fail faster
  validateAndGetTrigger()

  override def validateOffsetLogAndGetPrevOffset(latestBatchId: Long): Option[OffsetSeqBase] = {
    /* Initialize committed offsets to a committed batch, which at this
     * is the second latest batch id in the offset log.
     * The offset log may not be contiguous */
    val prevBatchId = offsetLog.getPrevBatchFromStorage(latestBatchId)
    if (latestBatchId != 0 && prevBatchId.isDefined) {
      Some(offsetLog.get(prevBatchId.get).getOrElse({
        throw new IllegalStateException(s"Offset metadata for batch ${prevBatchId}" +
          s" cannot be found.  This should not happen.")
      }))
    } else {
      None
    }
  }

  override def markMicroBatchExecutionStart(execCtx: MicroBatchExecutionContext): Unit = {
    // check if streaming query is stateful
    checkNotStatefulStreamingQuery
  }

  override def cleanUpLastExecutedMicroBatch(execCtx: MicroBatchExecutionContext): Unit = {
    // this is a no op for async progress tracking since we only want to commit sources only
    // after the offset WAL commit has be successfully written
  }

  override def checkUnfinishedRepartitionBatch(
      latestStartedBatchId: Option[Long],
      lastCommittedBatchId: Long,
      offsetLog: OffsetSeqLog): Unit = {
    // No-op for async progress tracking since it doesn't support stateful streaming queries.
    // Hence, state repartitioning cannot happen.
  }

  private def interruptStreamExecutionWithError(th: Throwable): Unit = {
    logError(log"Interrupting stream execution due to error in async " +
      log"progress tracking for query ${MDC(PRETTY_ID_STRING, prettyIdString)}", th)
    if (interruptingAsyncError.compareAndSet(null, th)) {
      // Do not attach the primary error to an earlier retained error. The final wrapper points to
      // both, and sharing the primary across those branches breaks Throwable's rendered chain.
      errorNotifier.tryMarkError(th)
    } else {
      errorNotifier.markError(th)
    }

    beginPythonRealTimeSourceStop()
    // Immediately stop further processing.
    sparkSession.sparkContext.cancelJobGroup(runId.toString)
    // Cannot use stop() because of deadlock:
    //   stop() will not return until this async commit thread stops,
    //   but this thread cannot stop until stop() returns.
    queryExecutionThread.interrupt()

    // Codes after interrupt may never run, for critical cleanup, put them in cleanup().
    sparkSession.sparkContext.cancelJobGroup(runId.toString)
    asyncWritesExecutorService.shutdownNow()
  }

  private def enqueueLastPersistedBatchForCommit(
      batchId: Long, persistedToDurableStorage: Boolean): Unit = {
    if (persistedToDurableStorage) {
      // batch id cache not initialized
      if (lastBatchPersistedToDurableStorage.get == -1) {
        lastBatchPersistedToDurableStorage.set(
          offsetLog.getPrevBatchFromStorage(batchId).getOrElse(-1))
      }

      if (batchId != 0 && lastBatchPersistedToDurableStorage.get != -1) {
        // sanity check to make sure batch ids are monotonically increasing
        assert(lastBatchPersistedToDurableStorage.get < batchId)
        val prevBatchOff = offsetLog.get(lastBatchPersistedToDurableStorage.get())
        if (prevBatchOff.isDefined) {
          // Offset is ready to be committed by the source. Add to queue
          sourceCommitQueue.add(prevBatchOff.get)
        } else {
          throw new IllegalStateException(
            s"Failed to commit processed data in the source because batch " +
              s"${lastBatchPersistedToDurableStorage.get()} doesn't exist in the offset log." +
              s"  This should not happen.")
        }
      }
      lastBatchPersistedToDurableStorage.set(batchId)
    }
  }

  private def asyncAddToOffsetLog(execCtx: MicroBatchExecutionContext): Unit = {
    // Because we are using a thread pool with only one thread, async writes to the offset log
    // are still written in a serial / in order fashion
    logInfo(log"Submitting async offset log write for batch ${MDC(BATCH_ID, execCtx.batchId)}.")
    val offsetSeq = execCtx.endOffsets.toOffsets(
      sources, sourceIdMap, execCtx.offsetSeqMetadata)
    offsetLog.addAsync(execCtx.batchId, offsetSeq)
      .thenAccept { case (batchId, persistedToDurableStorage) =>
        enqueueLastPersistedBatchForCommit(batchId, persistedToDurableStorage)
        if (persistedToDurableStorage) {
          logInfo(log"Committed async offset log to disk for batch ${MDC(BATCH_ID, batchId)}.")
        } else {
          logInfo(log"Committed async offset log to memory for batch ${MDC(BATCH_ID, batchId)}.")
        }
      }
      .exceptionally((th: Throwable) => {
        logError(log"Encountered error while performing async offset write for batch " +
          log"${MDC(BATCH_ID, execCtx.batchId)}", th)
        handleAsyncLogWriteError(th, execCtx.batchId, StreamingErrors.offsetLogWriteFailure)
        null.asInstanceOf[Void]
      })
  }

  /**
   * Check if there are offsets that are ready to be committed by the source.
   */
  private def commitAllSources(): Unit = {
    var offset = sourceCommitQueue.poll()
    while (offset != null) {
      commitSources(offset)
      offset = sourceCommitQueue.poll()
    }
  }

  /**
   * Should not call super method as we need to do something completely different
   * in this method for async progress tracking
   */
  override def markMicroBatchStart(execCtx: MicroBatchExecutionContext): Unit = {
    if (!trigger.isInstanceOf[RealTimeTrigger]) {
      asyncAddToOffsetLog(execCtx)
    }

    commitAllSources()
  }

  override def markMicroBatchEnd(execCtx: MicroBatchExecutionContext): Unit = {
    watermarkTracker.updateWatermark(execCtx.executionPlan.executedPlan)

    if (trigger.isInstanceOf[RealTimeTrigger]) {
      populateBatchOffsetsForRTM(execCtx)
      execCtx.reportTimeTaken("walCommit") {
        asyncAddToOffsetLog(execCtx)
      }
    }

    // check if current batch there is a async write for the offset log is issued for this batch
    // if so, we should do the same for commit log.  However, if this is the first batch executed
    // in this run we should always persist to the commit log.  There can be situations in which
    // the offset log has more entries than the commit log and on restart we need to make sure
    // we write the missing entries to the commit log.  For example if the offset log is 0, 2, 5
    // and the commit log is 0, 2.  On restart we will re-process the data from batch 3 -> 5.
    // Batch 5 is already part of the offset log but we still need to write the entry to
    // the commit log
    execCtx.reportTimeTaken("commitOffsets") {
      logInfo(log"Submitting async commit log write for batch ${MDC(BATCH_ID, execCtx.batchId)}.")

      if (offsetLog.getAsyncOffsetWrite(execCtx.batchId).nonEmpty
        || isFirstBatch) {
        isFirstBatch = false
        commitLog
          .addAsync(execCtx.batchId, createAsyncCommitMetadata(execCtx))
          .thenAccept((batchId: Long) => {
            logInfo(log"Committed async commit log to disk for batch ${MDC(BATCH_ID, batchId)}.")
          })
          .exceptionally((th: Throwable) => {
            logError(log"Got exception during async write to commit log for batch " +
              log"${MDC(BATCH_ID, execCtx.batchId)}", th)
            handleAsyncLogWriteError(th, execCtx.batchId, StreamingErrors.commitLogWriteFailure)
            null.asInstanceOf[Void]
          })
      } else {
        if (!commitLog.addInMemory(
          execCtx.batchId, createAsyncCommitMetadata(execCtx))) {
          throw QueryExecutionErrors.concurrentStreamLogUpdate(execCtx.batchId)
        }
        logInfo(
          log"Committed async commit log to memory for batch ${MDC(BATCH_ID, execCtx.batchId)}.")
      }
      offsetLog.removeAsyncOffsetWrite(execCtx.batchId)
    }
    signalProcessAllAvailableIfRealTimeMode(execCtx)
    committedOffsets ++= execCtx.endOffsets
  }

  /**
   * Builds the commit log entry for an async batch at the version resolved for this run, so that a
   * Real-Time Mode query writes the commit log format its state store checkpoint format implies
   * (v2 for the RTM default) rather than always VERSION_1. Async progress tracking does not support
   * stateful queries, so there are no state store checkpoint ids to persist.
   */
  private def createAsyncCommitMetadata(
      execCtx: MicroBatchExecutionContext): CommitMetadataBase = {
    commitLog.createMetadata(
      nextBatchWatermarkMs = watermarkTracker.currentWatermark,
      stateUniqueIds = None,
      commitLogFormatVersion = execCtx.commitLogFormatVersionOpt.getOrElse(
        sparkSessionForStream.sessionState.conf.streamingCommitLogFormatVersion))
  }

  /**
   * Normalize and categorize a failure from an async log-write future, then route it through the
   * standard async error handling path.
   *
   * @param wrapAsLogWriteFailure factory for an uncategorized log-write failure
   */
  private[streaming] def handleAsyncLogWriteError(
      asyncWriteError: Throwable,
      batchId: Long,
      wrapAsLogWriteFailure: (Long, String, Throwable) => Throwable): Unit = {
    val seenWrappers = Collections.newSetFromMap(
      new IdentityHashMap[Throwable, java.lang.Boolean]())
    @tailrec
    def unwrapFutureFailure(error: Throwable): Throwable = {
      if (!seenWrappers.add(error)) {
        error
      } else {
        error match {
          case _: SparkThrowable => error
          case wrapper: CompletionException if wrapper.getCause != null =>
            unwrapFutureFailure(wrapper.getCause)
          case wrapper: ExecutionException if wrapper.getCause != null =>
            unwrapFutureFailure(wrapper.getCause)
          case other => other
        }
      }
    }
    val rootCause = unwrapFutureFailure(asyncWriteError)
    val categorized = if (rootCause.isInstanceOf[SparkThrowable]) {
      rootCause
    } else {
      wrapAsLogWriteFailure(batchId, resolvedCheckpointRoot, rootCause)
    }
    if (trigger.isInstanceOf[RealTimeTrigger]) {
      // For real time mode we need to interrupt the stream execution thread.
      interruptStreamExecutionWithError(categorized)
    } else {
      errorNotifier.markError(categorized)
    }
  }

  override protected def runActivatedStream(sparkSessionForStream: SparkSession): Unit = {
    try {
      super.runActivatedStream(sparkSessionForStream)
    } catch {
      case e: Throwable =>
        throw getAsyncOperationFailure(
          thrownError = e,
          isInterruption = StreamExecution.isInterruptionException(
            e, sparkSession.sparkContext) ||
            (hasPythonRealTimeSource &&
              e.isInstanceOf[PythonRealTimeDriverExchangeAbortedException]),
          interruptingError = Option(interruptingAsyncError.get()),
          notifierError = errorNotifier.getError()).getOrElse(e)
    }
  }

  // need to look at the number of files on disk
  override def purge(threshold: Long): Unit = {
    while (offsetLog.writtenToDurableStorage.size() > minLogEntriesToMaintain) {
      offsetLog.writtenToDurableStorage.poll()
    }
    offsetLog.purge(offsetLog.writtenToDurableStorage.peek())

    while (commitLog.writtenToDurableStorage.size() > minLogEntriesToMaintain) {
      commitLog.writtenToDurableStorage.poll()
    }
    commitLog.purge(commitLog.writtenToDurableStorage.peek())
  }

  private var asyncProgressStopped = false

  private def hasPythonRealTimeSource: Boolean = {
    trigger.isInstanceOf[RealTimeTrigger] && uniqueSources.keys.exists {
      _.isInstanceOf[PythonMicroBatchStreamWithRealTimeMode]
    }
  }

  override protected def stopSources(): Unit = {
    if (hasPythonRealTimeSource) {
      beginPythonRealTimeSourceStop()
      try {
        finishAsyncProgressTracking()
      } catch {
        case NonFatal(error) =>
          if (streamDeathCause == null) {
            cleanupFailureErrorClass = error match {
              case typed: SparkThrowable => Option(typed.getCondition)
              case _ => None
            }
            getLatestExecutionContext().updateStatusMessage(
              s"Terminated with exception: ${error.getMessage}")
            streamDeathCause = new StreamingQueryException(
              queryDebugString = "",
              cause = error,
              startOffset = "",
              endOffset = "",
              errorClass = "STREAM_FAILED",
              messageParameters = Map("id" -> id.toString, "runId" -> runId.toString,
                "message" -> Option(error.getMessage).getOrElse(error.toString)))
          }
          logError(log"Failed to finish Python real-time source commits", error)
      } finally {
        super.stopSources()
      }
    } else {
      super.stopSources()
    }
  }

  private def finishAsyncProgressTracking(): Unit = {
    var directFailure: Option[Throwable] = None
    val failures = try {
      stopAsyncProgressTracking()
    } catch {
      case NonFatal(error) =>
        directFailure = Some(error)
        Seq(error)
    }
    val existingPrimary = Option(streamDeathCause).map(_.cause)
    val primary = getCleanupFailure(existingPrimary, failures, error => {
      if (directFailure.isEmpty) {
        logWarning(log"Additional failure finishing Python real-time source commits", error)
      }
    })
    if (existingPrimary.isEmpty) {
      primary.foreach(throw _)
    } else {
      directFailure.foreach { error =>
        logError(log"Failed to finish Python real-time source commits", error)
      }
    }
  }

  private def stopAsyncProgressTracking(): Seq[Throwable] = {
    if (asyncProgressStopped) return Seq.empty
    asyncProgressStopped = true
    if (trigger.isInstanceOf[RealTimeTrigger] && errorNotifier.getError().isDefined) {
      // No pending tasks in the queue should be executed if there was an error.
      asyncWritesExecutorService.shutdownNow()
      // Waiting for at max 30s, which is aligned with ThreadUtils.shutdown.
      asyncWritesExecutorService.awaitTermination(30, TimeUnit.SECONDS)
      sparkSession.sparkContext.cancelJobGroup(runId.toString)
    } else {
      ThreadUtils.shutdown(asyncWritesExecutorService)
    }
    // Only warn if the executor has not terminated. An exception here would skip the rest of the
    // query termination in StreamExecution.runStream, such as unregistering the query.
    if (asyncWritesExecutorService.isTerminated) {
      logInfo(log"Async progress tracking executor for query " +
        log"${MDC(PRETTY_ID_STRING, prettyIdString)} has been shutdown")
    } else {
      logWarning(log"Async progress tracking executor for query " +
        log"${MDC(PRETTY_ID_STRING, prettyIdString)} did not terminate in 30 seconds")
    }
    if (hasPythonRealTimeSource && !asyncWritesExecutorService.isTerminated) {
      logWarning(log"Not starting Python source commits; " +
        log"${MDC(COUNT, sourceCommitQueue.size())} entries are currently queued")
      throw new TimeoutException("Async progress writes did not stop before Python source close")
    }
    if (hasPythonRealTimeSource) {
      val interruptingError = Option(interruptingAsyncError.get())
      val notifierError = errorNotifier.getError()
      val asyncFailure = notifierError.orElse(interruptingError).map { error =>
        getAsyncOperationFailure(error, isInterruption = true, interruptingError, notifierError)
          .getOrElse(error)
      }
      val commitFailure = try {
        commitAllSources()
        None
      } catch {
        case NonFatal(error) =>
          logWarning(log"Python source commit failed; " +
            log"${MDC(COUNT, sourceCommitQueue.size())} entries remain queued", error)
          Some(error)
      }
      asyncFailure.toSeq ++ commitFailure.toSeq
    } else {
      commitAllSources()
      Seq.empty
    }
  }

  override def cleanup(): Unit = {
    if (hasPythonRealTimeSource) finishAsyncProgressTracking() else stopAsyncProgressTracking()
    super.cleanup()
  }

  // used for testing
  def areWritesPendingOrInProgress(): Boolean = {
    !asyncWritesExecutorService.getQueue.isEmpty || asyncWritesExecutorService.getActiveCount > 0
  }

  override protected def getTrigger(): TriggerExecutor = validateAndGetTrigger()

  private def validateAndGetTrigger(): TriggerExecutor = {
    // validate that the pipeline is using a supported sink
    if (!extraOptions
      .getOrElse(ASYNC_PROGRESS_TRACKING_OVERRIDE_SINK_SUPPORT_CHECK, "false")
      .toBoolean) {
      try {
        plan.sink.name() match {
          case "noop-table" =>
          case "console" =>
          case "MemorySink" =>
          case "KafkaTable" =>
          case "ForeachSink" =>
          case "ContinuousMemorySink" =>
          case _ =>
            throw new IllegalArgumentException(
              s"Sink ${plan.sink.name()}" +
                s" does not support async progress tracking"
            )
        }
      } catch {
        case e: IllegalStateException =>
          // sink does not implement name() method
          if (e.getMessage.equals("should not be called.")) {
            throw new IllegalArgumentException(
              s"Sink ${plan.sink}" +
                s" does not support async progress tracking"
            )
          } else {
            throw e
          }
      }
    }

    trigger match {
      case t: ProcessingTimeTrigger => ProcessingTimeExecutor(t, triggerClock)
      case _: RealTimeTrigger =>
        if (asyncProgressTrackingCheckpointingIntervalMs != 0) {
          throw new SparkIllegalArgumentException(
            "STREAMING_REAL_TIME_MODE.ASYNC_PROGRESS_TRACKING_CHECKPOINTING_INTERVAL_NON_ZERO"
          )
        }
        ProcessingTimeExecutor(ProcessingTimeTrigger(0), triggerClock)
      case OneTimeTrigger =>
        throw new IllegalArgumentException(
          "Async progress tracking cannot be used with Once trigger")
      case AvailableNowTrigger =>
        throw new IllegalArgumentException(
          "Async progress tracking cannot be used with AvailableNow trigger"
        )
      case _ => throw new IllegalStateException(s"Unknown type of trigger: $trigger")
    }
  }

  private def checkNotStatefulStreamingQuery: Unit = {
    if (isFirstBatch) {
      lastExecution.executedPlan.collect {
        case p if p.isInstanceOf[StateStoreWriter] =>
          throw new IllegalArgumentException(
            "Stateful streaming queries does not support async progress tracking at this moment."
          )
      }
    }
  }
}

object AsyncProgressTrackingMicroBatchExecution {
  val ASYNC_PROGRESS_TRACKING_ENABLED = "asyncProgressTrackingEnabled"
  val ASYNC_PROGRESS_TRACKING_CHECKPOINTING_INTERVAL_MS =
    "asyncProgressTrackingCheckpointIntervalMs"

  // Thread-name prefix of the single-threaded executor that performs async offset/commit
  // log writes. Tests match on this to distinguish async writes from synchronous ones.
  val ASYNC_LOG_WRITE_THREAD_NAME = "async-log-write"

  // for testing purposes
  val ASYNC_PROGRESS_TRACKING_OVERRIDE_SINK_SUPPORT_CHECK =
    "_asyncProgressTrackingOverrideSinkSupportCheck"

  private[streaming] def getCleanupFailure(
      existingPrimary: Option[Throwable],
      failures: Seq[Throwable],
      onAdditionalFailure: Throwable => Unit = _ => ()): Option[Throwable] = {
    val primary = existingPrimary.orElse(failures.headOption)
    primary.foreach { error =>
      failures.filterNot(_ eq error).foreach { failure =>
        if (ErrorNotifier.haveDisjointThrowableGraphs(error, failure)) {
          error.addSuppressed(failure)
          if (existingPrimary.isDefined) {
            onAdditionalFailure(failure)
          }
        }
      }
    }
    primary
  }

  /**
   * @return an async-operation wrapper with the interrupting error as its cause and any
   *         independent earlier error as suppressed context, or None when the thrown error is
   *         unrelated or fatal
   */
  private[streaming] def getAsyncOperationFailure(
      thrownError: Throwable,
      isInterruption: Boolean,
      interruptingError: Option[Throwable],
      notifierError: Option[Throwable]): Option[SparkRuntimeException] = {
    val primaryError = interruptingError.orElse(notifierError)
    val shouldWrap = (isInterruption && primaryError.isDefined) ||
      (NonFatal(thrownError) && interruptingError.isDefined &&
        notifierError.exists(_ eq thrownError))

    primaryError.filter(_ => shouldWrap).map { error =>
      val failure = new SparkRuntimeException(
        errorClass = "STREAMING_ASYNC_OPERATION_FAILED",
        messageParameters = Map("message" -> error.getMessage),
        cause = error)
      notifierError
        .filterNot(_ eq error)
        // A shared node renders as [CIRCULAR REFERENCE] after the first branch prints it.
        .filter(ErrorNotifier.haveDisjointThrowableGraphs(error, _))
        .foreach(failure.addSuppressed)
      failure
    }
  }

  private def getAsyncProgressTrackingCheckpointingIntervalMs(
      extraOptions: Map[String, String],
      trigger: Trigger): Long = {
    extraOptions
      .getOrElse(
        ASYNC_PROGRESS_TRACKING_CHECKPOINTING_INTERVAL_MS,
        if (trigger.isInstanceOf[RealTimeTrigger]) {
          "0"
        } else {
          "1000"
        }
      )
      .toLong
  }
}
