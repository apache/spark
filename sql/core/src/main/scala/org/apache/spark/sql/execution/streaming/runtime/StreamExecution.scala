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

import java.io.{InterruptedIOException, UncheckedIOException}
import java.nio.channels.ClosedByInterruptException
import java.util.UUID
import java.util.concurrent.{CountDownLatch, ExecutionException, TimeoutException, TimeUnit}
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.ReentrantLock

import scala.collection.mutable.{Map => MutableMap}
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import com.google.common.util.concurrent.UncheckedExecutionException
import org.apache.hadoop.fs.Path
import org.apache.logging.log4j.CloseableThreadContext

import org.apache.spark.{JobArtifactSet, SparkContext, SparkException, SparkThrowable}
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.{CHECKPOINT_PATH, CHECKPOINT_ROOT, CONFIG, LOGICAL_PLAN, PATH, PRETTY_ID_STRING, QUERY_ID, RUN_ID, SPARK_DATA_STREAM}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.streaming.InternalOutputModes._
import org.apache.spark.sql.classic.{SparkSession, StreamingQuery}
import org.apache.spark.sql.connector.catalog.{SupportsWrite, Table}
import org.apache.spark.sql.connector.read.streaming.{Offset => OffsetV2, ReadLimit, SparkDataStream}
import org.apache.spark.sql.connector.write.{LogicalWriteInfoImpl, SupportsTruncate, Write}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.command.StreamingExplainCommand
import org.apache.spark.sql.execution.streaming.{ContinuousTrigger, RealTimeTrigger}
import org.apache.spark.sql.execution.streaming.checkpointing.{CheckpointFileManager, CommitLog, OffsetSeqLog, OffsetSeqMetadata}
import org.apache.spark.sql.execution.streaming.operators.stateful.{StatefulOperator, StateStoreWriter}
import org.apache.spark.sql.execution.streaming.sources.{ForeachBatchUserFuncException, ForeachUserFuncException}
import org.apache.spark.sql.execution.streaming.state.{RocksDBConf, RocksDBStateStoreProvider}
import org.apache.spark.sql.execution.streaming.state.OperatorStateMetadataV2FileManager
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.SupportsStreamingUpdateAsAppend
import org.apache.spark.sql.streaming.{OutputMode, StreamingQueryException, StreamingQueryListener, StreamingQueryProgress, StreamingQueryStatus, Trigger}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util.{Clock, UninterruptibleThread, Utils}

/** States for [[StreamExecution]]'s lifecycle. */
trait State
case object INITIALIZING extends State
case object ACTIVE extends State
case object TERMINATED extends State
case object RECONFIGURING extends State

/**
 * Manages the execution of a streaming Spark SQL query that is occurring in a separate thread.
 * Unlike a standard query, a streaming query executes repeatedly each time new data arrives at any
 * [[Source]] present in the query plan. Whenever new data arrives, a [[QueryExecution]] is created
 * and the results are committed transactionally to the given [[Sink]].
 *
 * @param deleteCheckpointOnStop whether to delete the checkpoint if the query is stopped without
 *                               errors. Checkpoint deletion can be forced with the appropriate
 *                               Spark configuration.
 */
abstract class StreamExecution(
    override val sparkSession: SparkSession,
    override val name: String,
    val resolvedCheckpointRoot: String,
    val analyzedPlan: LogicalPlan,
    val sink: Table,
    val trigger: Trigger,
    val triggerClock: Clock,
    val outputMode: OutputMode,
    deleteCheckpointOnStop: Boolean)
  extends StreamingQuery with Logging {

  import org.apache.spark.sql.streaming.StreamingQueryListener._

  protected val pollingDelayMs: Long = sparkSession.sessionState.conf.streamingPollingDelay

  protected val minLogEntriesToMaintain: Int = sparkSession.sessionState.conf.minBatchesToRetain

  /**
   * A lock used to wait/notify when batches complete. Use a fair lock to avoid thread starvation.
   */
  protected val awaitProgressLock = new ReentrantLock(true)
  protected val awaitProgressLockCondition = awaitProgressLock.newCondition()

  protected var loggingThreadContext: CloseableThreadContext.Instance = _

  private val initializationLatch = new CountDownLatch(1)
  private val startLatch = new CountDownLatch(1)
  private val terminationLatch = new CountDownLatch(1)

  /**
   * Tracks how much data we have processed and committed to the sink or state store from each
   * input source.
   * Only the scheduler thread should modify this field, and only in atomic steps.
   * Other threads should make a shallow copy if they are going to access this field more than
   * once, since the field's value may change at any time.
   */
  @volatile var committedOffsets = new StreamProgress

  /**
   * Get the latest execution context .
   */
  def getLatestExecutionContext(): StreamExecutionContext

  /**
   * Get the start offsets of the latest batch that has been planned
   */
  def getStartOffsetsOfLatestBatch: StreamProgress = {
    getLatestExecutionContext().startOffsets
  }

  /**
   * Get the end or formerly know as "available" offsets of the latest batch that has been planned
   */
  def availableOffsets: StreamProgress = {
    getLatestExecutionContext().endOffsets
  }

  def latestOffsets: StreamProgress = {
    getLatestExecutionContext().latestOffsets
  }

  override def status: StreamingQueryStatus = {
    getLatestExecutionContext().currentStatus
  }

  override def recentProgress: Array[StreamingQueryProgress] = progressReporter.recentProgress

  override def lastProgress: StreamingQueryProgress = progressReporter.lastProgress

  /**
   * The base logical plan which will be used across batch runs. Once the value is set, it should
   * not be modified.
   */
  def logicalPlan: LogicalPlan

  /**
   * The list of stream instances which will be used across batch runs. Once the value is set,
   * it should not be modified.
   */
  protected def sources: Seq[SparkDataStream]

  /**
   * Source-to-ID mapping for OffsetMap support.
   * Using index as sourceId initially, can be extended to support user-provided names.
   */
  protected def sourceToIdMap: Map[SparkDataStream, String]

  /** Isolated spark session to run the batches with. */
  protected[sql] val sparkSessionForStream: SparkSession = sparkSession.cloneSession()

  /**
   * Manages the metadata from this checkpoint location.
   */
  protected val checkpointMetadata =
    new StreamingQueryCheckpointMetadata(sparkSessionForStream, resolvedCheckpointRoot)

  private val streamMetadata: StreamMetadata = checkpointMetadata.streamMetadata

  lazy val offsetLog: OffsetSeqLog = checkpointMetadata.offsetLog

  lazy val commitLog: CommitLog = checkpointMetadata.commitLog

  /**
   * A map of current watermarks, keyed by the position of the watermark operator in the
   * physical plan.
   *
   * This state is 'soft state', which does not affect the correctness and semantics of watermarks
   * and is not persisted across query restarts.
   * The fault-tolerant watermark state is in offsetSeqMetadata.
   */
  protected val watermarkMsMap: MutableMap[Int, Long] = MutableMap()

  override val id: UUID = UUID.fromString(streamMetadata.id)

  override val runId: UUID = UUID.randomUUID

  protected val progressReporter = new ProgressReporter(sparkSession, triggerClock,
    () => logicalPlan)

  /**
   * Pretty identified string of printing in logs. Format is
   * If name is set "queryName [id = xyz, runId = abc]" else "[id = xyz, runId = abc]"
   */
  protected val prettyIdString =
    Option(name).map(_ + " ").getOrElse("") + s"[id = $id, runId = $runId]"

  /**
   * A list of unique sources in the query plan. This will be set when generating logical plan.
   */
  @volatile protected var uniqueSources: Map[SparkDataStream, ReadLimit] = Map.empty

  /** Defines the internal state of execution */
  protected val state = new AtomicReference[State](INITIALIZING)

  def lastExecution: IncrementalExecution = getLatestExecutionContext().executionPlan

  @volatile
  protected var streamDeathCause: StreamingQueryException = null

  /* Get the call site in the caller thread; will pass this into the micro batch thread */
  private val callSite = Utils.getCallSite()

  /* Make sure we propagate the ArtifactSet to the micro batch thread. */
  private val jobArtifactState = JobArtifactSet.getCurrentJobArtifactState.orNull

  /** Used to report metrics to coda-hale. This uses id for easier tracking across restarts. */
  lazy val streamMetrics = new MetricsReporter(
    this, s"spark.streaming.${Option(name).getOrElse(id)}")

  /**
   * The thread that runs the micro-batches of this stream. Note that this thread must be
   * [[org.apache.spark.util.UninterruptibleThread]] to workaround KAFKA-1894: interrupting a
   * running `KafkaConsumer` may cause endless loop.
   */
  val queryExecutionThread: QueryExecutionThread =
    new QueryExecutionThread(s"stream execution thread for $prettyIdString") {
      override def run(): Unit = {
        // To fix call site like "run at <unknown>:0", we bridge the call site from the caller
        // thread to this micro batch thread
        sparkSession.sparkContext.setCallSite(callSite)
        runStream()
      }
    }

  /** Whether all fields of the query have been initialized */
  private def isInitialized: Boolean = state.get != INITIALIZING

  /** Whether the query is currently active or not */
  override def isActive: Boolean = state.get != TERMINATED

  /** Returns the [[StreamingQueryException]] if the query was terminated by an exception. */
  override def exception: Option[StreamingQueryException] = Option(streamDeathCause)

  /** Returns the path of a file with `name` in the checkpoint directory. */
  protected def checkpointFile(name: String): String =
    new Path(new Path(resolvedCheckpointRoot), name).toString

  /** All checkpoint file operations should be performed through `CheckpointFileManager`. */
  private val fileManager = CheckpointFileManager.create(new Path(resolvedCheckpointRoot),
      sparkSession.sessionState.newHadoopConf())

  /**
   * Starts the execution. This returns only after the thread has started and [[QueryStartedEvent]]
   * has been posted to all the listeners.
   */
  def start(): Unit = {
    logInfo(log"Starting ${MDC(PRETTY_ID_STRING, prettyIdString)}. " +
      log"Use ${MDC(CHECKPOINT_ROOT, resolvedCheckpointRoot)} to store the query checkpoint.")
    queryExecutionThread.setDaemon(true)
    queryExecutionThread.start()
    startLatch.await()  // Wait until thread started and QueryStart event has been posted
  }

  /**
   * Run the activated stream until stopped.
   */
  protected def runActivatedStream(sparkSessionForStream: SparkSession): Unit

  /**
   * Activate the stream and then wrap a callout to runActivatedStream, handling start and stop.
   *
   * Note that this method ensures that [[QueryStartedEvent]] and [[QueryTerminatedEvent]] are
   * posted such that listeners are guaranteed to get a start event before a termination.
   * Furthermore, this method also ensures that [[QueryStartedEvent]] event is posted before the
   * `start()` method returns.
   */
  private def runStream(): Unit = {
    var errorClassOpt: Option[String] = None
    try {
      sparkSession.sparkContext.setJobGroup(runId.toString, getBatchDescriptionString,
        interruptOnCancel = true)
      sparkSession.sparkContext.setLocalProperty(StreamExecution.QUERY_ID_KEY, id.toString)
      loggingThreadContext = CloseableThreadContext.putAll(
        Map(
          QUERY_ID.name -> id.toString,
          RUN_ID.name -> runId.toString
        ).asJava)
      if (sparkSession.sessionState.conf.streamingMetricsEnabled) {
        sparkSession.sparkContext.env.metricsSystem.registerSource(streamMetrics)
      }

      // `postEvent` does not throw non fatal exception.
      val startTimestamp = triggerClock.getTimeMillis()
      postEvent(
        new QueryStartedEvent(
          id,
          runId,
          name,
          progressReporter.formatTimestamp(startTimestamp),
          sparkSession.sparkContext.getJobTags()
        )
      )

      // Unblock starting thread
      startLatch.countDown()

      // While active, repeatedly attempt to run batches.
      sparkSessionForStream.withActive {
        // Disable cost-based join optimization as we do not want stateful operations
        // to be rearranged
        sparkSessionForStream.conf.set(SQLConf.CBO_ENABLED.key, "false")
        // Disable any config affecting the required child distribution of stateful operators.
        // Please read through the NOTE on the classdoc of StatefulOpClusteredDistribution for
        // details.
        sparkSessionForStream.conf.set(SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_DISTRIBUTION.key,
          "false")

        if (trigger.isInstanceOf[ContinuousTrigger]) {
          // SPARK-53941: AQE does not make sense for continuous processing, disable it.
          logWarning("Disabling AQE since the query runs with continuous mode.")
          sparkSessionForStream.conf.set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "false")
        }

        if (trigger.isInstanceOf[RealTimeTrigger]) {
          setSparkSessionConfigsForRealTimeMode(sparkSessionForStream)
        }

        sparkSessionForStream.conf.get(SQLConf.STATEFUL_SHUFFLE_PARTITIONS_INTERNAL) match {
          case Some(_) => // no-op
          case None =>
            // Take the default value of `spark.sql.shuffle.partitions`.
            val shufflePartitionValue = sparkSessionForStream.conf.get(SQLConf.SHUFFLE_PARTITIONS)
            sparkSessionForStream.conf.set(
              SQLConf.STATEFUL_SHUFFLE_PARTITIONS_INTERNAL.key,
              shufflePartitionValue)
        }

        getLatestExecutionContext().updateStatusMessage("Initializing sources")
        // force initialization of the logical plan so that the sources can be created
        logicalPlan

        getLatestExecutionContext().offsetSeqMetadata = OffsetSeqMetadata(
          batchWatermarkMs = 0, batchTimestampMs = 0, sparkSessionForStream.conf)

        if (state.compareAndSet(INITIALIZING, ACTIVE)) {
          // Log logical plan at the start of the query to help debug issues related to
          // plan changes.
          logInfo(log"Finish initializing with logical plan:\n${MDC(LOGICAL_PLAN, logicalPlan)}")

          // Unblock `awaitInitialization`
          initializationLatch.countDown()
          runActivatedStream(sparkSessionForStream)
          getLatestExecutionContext().updateStatusMessage("Stopped")
        } else {
          // `stop()` is already called. Let `finally` finish the cleanup.
        }
      }
    } catch {
      case e if isInterruptedByStop(e, sparkSession.sparkContext) =>
        // interrupted by stop()
        getLatestExecutionContext().updateStatusMessage("Stopped")
      case e: Throwable =>
        val message = if (e.getMessage == null) "" else e.getMessage
        val cause = if (e.isInstanceOf[ForeachBatchUserFuncException] ||
          e.isInstanceOf[ForeachUserFuncException]) {
          // We want to maintain the current way users get the causing exception
          // from the StreamingQueryException.
          // Hence the ForeachBatch/Foreach exception is unwrapped here.
          e.getCause
        } else {
          e
        }

        try {
          streamDeathCause = detailedStreamDeathCause(cause, message)
        } catch {
          // If building the detailed exception fails (e.g. a source's `toString` throws), the
          // query failure must still be reported instead of the query looking stopped cleanly.
          case buildFailure: Throwable =>
            streamDeathCause = fallbackStreamDeathCause(cause, message, buildFailure)
            // Like a fatal `cause` below, hand fatal errors to the `UncaughtExceptionHandler`.
            if (!NonFatal(buildFailure)) {
              throw buildFailure
            }
        }

        errorClassOpt = e match {
          case t: SparkThrowable => Option(t.getCondition)
          case _ => None
        }

        logError(log"Query ${MDC(PRETTY_ID_STRING, prettyIdString)} terminated with error", e)
        getLatestExecutionContext().updateStatusMessage(s"Terminated with exception: $message")
        // Rethrow the fatal errors to allow the user using `Thread.UncaughtExceptionHandler` to
        // handle them
        if (!NonFatal(cause)) {
          throw cause
        }
    } finally queryExecutionThread.runUninterruptibly {
      // The whole `finally` block must run inside `runUninterruptibly` to avoid being interrupted
      // when a query is stopped by the user. We need to make sure the following codes finish
      // otherwise it may throw `InterruptedException` to `UncaughtExceptionHandler` (SPARK-21248).

      // Release latches to unblock the user codes since exception can happen in any place and we
      // may not get a chance to release them
      startLatch.countDown()
      initializationLatch.countDown()

      try {
        // Releasing the query's resources can fail, e.g. when committing a source. The failure
        // fails the query, but must not skip the rest of the termination, or the query would stay
        // registered as active and could not be restarted.
        val releaseFailures = Seq(() => stopSources(), () => cleanup()).flatMap { release =>
          try {
            release()
            None
          } catch {
            case t: Throwable => Some(t)
          }
        }
        releaseFailures.foreach { e =>
          logError(log"Query ${MDC(PRETTY_ID_STRING, prettyIdString)} failed to release its " +
            log"resources", e)
          if (streamDeathCause == null) {
            val message = if (e.getMessage == null) "" else e.getMessage
            streamDeathCause = try {
              detailedStreamDeathCause(e, message)
            } catch {
              case buildFailure: Throwable => fallbackStreamDeathCause(e, message, buildFailure)
            }
            errorClassOpt = e match {
              case t: SparkThrowable => Option(t.getCondition)
              case _ => None
            }
            getLatestExecutionContext().updateStatusMessage(s"Terminated with exception: $message")
          } else {
            streamDeathCause.addSuppressed(e)
          }
        }
        state.set(TERMINATED)
        getLatestExecutionContext().currentStatus =
          status.copy(isTriggerActive = false, isDataAvailable = false)

        // Update metrics and status
        sparkSession.sparkContext.env.metricsSystem.removeSource(streamMetrics)

        // Notify others
        sparkSession.streams.notifyQueryTermination(StreamExecution.this)
        postEvent(
          new QueryTerminatedEvent(id, runId, exception.map(_.cause).map(Utils.exceptionString),
            errorClassOpt))

        if (loggingThreadContext != null) {
          loggingThreadContext.close()
        }

        // Delete the temp checkpoint when either force delete enabled or the query didn't fail
        if (deleteCheckpointOnStop &&
            (sparkSession.sessionState.conf
              .getConf(SQLConf.FORCE_DELETE_TEMP_CHECKPOINT_LOCATION) || exception.isEmpty)) {
          val checkpointPath = new Path(resolvedCheckpointRoot)
          try {
            logInfo(log"Deleting checkpoint ${MDC(CHECKPOINT_PATH, checkpointPath)}.")
            fileManager.delete(checkpointPath)
          } catch {
            case NonFatal(e) =>
              // Deleting temp checkpoint folder is best effort, don't throw non fatal exceptions
              // when we cannot delete them.
              logWarning(log"Cannot delete ${MDC(PATH, checkpointPath)}", e)
          }
        }

        // Like a fatal query failure, hand fatal errors to the `UncaughtExceptionHandler`.
        releaseFailures.find(!NonFatal(_)).foreach(e => throw e)
      } finally {
        awaitProgressLock.lock()
        try {
          // Wake up any threads that are waiting for the stream to progress.
          awaitProgressLockCondition.signalAll()
        } finally {
          awaitProgressLock.unlock()
        }
        terminationLatch.countDown()
      }
    }
  }

  /**
   * Applies the configuration a Real-Time Mode query needs but that is not the engine-wide default,
   * because it is only the right choice for a low-latency, long-running batch. Runs once at query
   * start, before the logical plan is forced, so a config read during planning sees the final
   * value.
   *
   * Every setting here is a SOFT DEFAULT: applied only when the user has not set the key, so an
   * explicit choice always wins. The state store settings, `changelogCheckpointing`, and
   * `sortBeforeRepartition` are these. Except for checkpoint format v1 when its escape hatch is
   * enabled, an explicit value that is incompatible with Real-Time Mode is rejected up front by the
   * preflight in StreamingQueryManager (throwIfConfsAreRealTimeModeIncompatible). Therefore, an
   * explicit value that reaches this method is safe to keep or was explicitly allowed.
   *
   * Every default applied here is logged, so those changes are recoverable from the driver log.
   *
   * The Python/Pandas UDF latency knobs defaulted by Databricks Runtime do not exist in OSS.
   */
  private def setSparkSessionConfigsForRealTimeMode(sparkSessionForStream: SparkSession): Unit = {
    val conf = sparkSessionForStream.conf

    // SOFT DEFAULTS. Real-Time Mode benefits from state store checkpoint format v2: it gives each
    // batch run its own state store checkpoint ids, which prevents a re-executed batch from reusing
    // the state file names of a partially-written failed batch (see the v1 hazard described at the
    // fail-fast in MicroBatchExecution.initializeExecution). v2 requires the RocksDB state store
    // provider. These are defaulted with two INDEPENDENT guards, matching the Databricks runtime:
    // each key is set only if the user has not set that key. An explicit non-RocksDB provider has
    // already been rejected by the pre-flight in StreamingQueryManager
    // (throwIfConfsAreRealTimeModeIncompatible), so by the time this runs the provider is either
    // unset (defaulted to RocksDB just below) or already RocksDB; the version default is applied
    // independently of the provider default.
    val checkpointVersionKey = SQLConf.STATE_STORE_CHECKPOINT_FORMAT_VERSION.key
    if (!conf.contains(checkpointVersionKey)) {
      logInfo(log"Real-Time Mode: defaulting ${MDC(CONFIG, checkpointVersionKey)}=2")
      conf.set(checkpointVersionKey, CommitLog.VERSION_2.toString)
    }
    val providerKey = SQLConf.STATE_STORE_PROVIDER_CLASS.key
    if (!conf.contains(providerKey)) {
      logInfo(log"Real-Time Mode: defaulting " +
        log"${MDC(CONFIG, providerKey)}=RocksDBStateStoreProvider")
      conf.set(providerKey, classOf[RocksDBStateStoreProvider].getName)
    }

    // SOFT DEFAULT. Changelog checkpointing writes a changelog rather than a full snapshot on each
    // commit, which shortens the state-commit step at a batch boundary. That step is on the
    // critical path between batches in Real-Time Mode, so this is a latency optimization. It is
    // only meaningful with RocksDB, hence the check against the provider actually in force.
    val changelogKey = s"${RocksDBConf.ROCKSDB_SQL_CONF_NAME_PREFIX}.changelogCheckpointing.enabled"
    val usingRocksDb =
      conf.get(SQLConf.STATE_STORE_PROVIDER_CLASS.key,
        SQLConf.STATE_STORE_PROVIDER_CLASS.defaultValueString) ==
        classOf[RocksDBStateStoreProvider].getName
    if (usingRocksDb && !conf.contains(changelogKey)) {
      logInfo(log"Real-Time Mode: defaulting ${MDC(CONFIG, changelogKey)}=true")
      conf.set(changelogKey, "true")
    }

    // Spread eviction across the long-running batch to reduce cleanup latency at batch boundaries.
    val incrementalCleanupConf = SQLConf.STREAMING_STATE_INCREMENTAL_CLEANUP_FACTOR
    if (!conf.contains(incrementalCleanupConf.key)) {
      logInfo(log"Setting incremental cleanup factor to 2 for real-time mode")
      conf.set(incrementalCleanupConf, 2L)
    }

    // SOFT DEFAULT. `repartition(n)` uses RoundRobinPartitioning, and by default (SPARK-23207)
    // Spark inserts a local sort before a round-robin shuffle so the row-to-partition assignment is
    // deterministic -- otherwise a retried task could emit rows in a different order and lose data.
    // That sort is fully blocking: it drains its whole input before emitting a row. A Real-Time
    // Mode task reads an unbounded stream, so the input never ends, the producer never emits, and
    // the query makes no progress at all. Note this sort is not a SortExec node (it lives inside
    // ShuffleExchangeExec's RDD), so the Real-Time Mode operator allowlist cannot catch it.
    //
    // Determinism is not needed here: Real-Time Mode does not retry tasks (TaskSetManager caps a
    // pipelined task set at one attempt, and its group is aborted as a unit rather than
    // recomputed), so the hazard the sort guards against does not arise.
    //
    // This is a soft default rather than an override: an explicit `true` is rejected up front by
    // the pre-flight in StreamingQueryManager (throwIfConfsAreRealTimeModeIncompatible), so by the
    // time we get here an explicit value can only be `false`. Matches the Databricks runtime.
    if (!conf.contains(SQLConf.SORT_BEFORE_REPARTITION.key)) {
      logInfo(log"Real-Time Mode: defaulting " +
        log"${MDC(CONFIG, SQLConf.SORT_BEFORE_REPARTITION.key)}=false")
      conf.set(SQLConf.SORT_BEFORE_REPARTITION.key, "false")
    }
  }

  private def isInterruptedByStop(e: Throwable, sc: SparkContext): Boolean = {
    if (state.get == TERMINATED) {
      StreamExecution.isInterruptionException(e, sc)
    } else {
      false
    }
  }

  protected def postEvent(event: StreamingQueryListener.Event): Unit = {
    sparkSession.streams.postListenerEvent(event)
  }

  /** Stops all streaming sources safely. */
  protected def stopSources(): Unit = {
    uniqueSources.foreach { case (source, _) =>
      try {
        source.stop()
      } catch {
        case NonFatal(e) =>
          logWarning(log"Failed to stop streaming source: ${MDC(SPARK_DATA_STREAM, source)}. " +
            log"Resources may have leaked.", e)
      }
    }
  }


  /**
   * Any clean up that needs to happen when the query is stopped or exits
   */
  protected def cleanup(): Unit = {}

  /**
   * Interrupts the query execution thread and awaits its termination until until it exceeds the
   * timeout. The timeout can be set on "spark.sql.streaming.stopTimeout".
   *
   * @throws TimeoutException If the thread cannot be stopped within the timeout
   */
  @throws[TimeoutException]
  protected def interruptAndAwaitExecutionThreadTermination(): Unit = {
    val timeout = math.max(
      sparkSession.sessionState.conf.getConf(SQLConf.STREAMING_STOP_TIMEOUT), 0)
    queryExecutionThread.interrupt()
    queryExecutionThread.join(timeout)
    if (queryExecutionThread.isAlive) {
      val stackTraceException = new SparkException("The stream thread was last executing:")
      stackTraceException.setStackTrace(queryExecutionThread.getStackTrace)
      val timeoutException = new TimeoutException(
        s"Stream Execution thread for stream $prettyIdString failed to stop within $timeout " +
        s"milliseconds (specified by ${SQLConf.STREAMING_STOP_TIMEOUT.key}). See the cause on " +
        s"what was being executed in the streaming query thread.")
      timeoutException.initCause(stackTraceException)
      throw timeoutException
    }
  }

  /**
   * Blocks the current thread until processing for data from the given `source` has reached at
   * least the given `Offset`. This method is intended for use primarily when writing tests.
   */
  private[sql] def awaitOffset(sourceIndex: Int, newOffset: OffsetV2, timeoutMs: Long): Unit = {
    assertAwaitThread()
    def notDone = {
      val localCommittedOffsets = committedOffsets
      if (sources == null) {
        // sources might not be initialized yet
        false
      } else {
        val source = sources(sourceIndex)
        // SPARK-39242 For numeric increasing offsets, we could have called awaitOffset
        // after the stream has moved past the expected newOffset or if committedOffsets
        // changed after notify. In this case, its safe to exit, since at-least the given
        // Offset has been reached and the equality condition might never be met.
        (localCommittedOffsets.get(source), newOffset) match {
          case (Some(LongOffset(localOffVal)), LongOffset(newOffVal)) => localOffVal < newOffVal
          case (Some(localOff), newOff) => localOff != newOff
          case (None, newOff) => true
        }
      }
    }

    while (notDone) {
      awaitProgressLock.lock()
      try {
        awaitProgressLockCondition.await(timeoutMs, TimeUnit.MILLISECONDS)
        if (streamDeathCause != null) {
          throw streamDeathCause
        }
      } finally {
        awaitProgressLock.unlock()
      }
    }
    logDebug(s"Unblocked at $newOffset for ${sources(sourceIndex)}")
  }

  /** A flag to indicate that a batch has completed with no new data available. */
  @volatile protected var noNewData = false

  /**
   * Assert that the await APIs should not be called in the stream thread. Otherwise, it may cause
   * dead-lock, e.g., calling any await APIs in `StreamingQueryListener.onQueryStarted` will block
   * the stream thread forever.
   */
  private def assertAwaitThread(): Unit = {
    if (queryExecutionThread eq Thread.currentThread) {
      throw new IllegalStateException(
        "Cannot wait for a query state from the same thread that is running the query")
    }
  }

  /**
   * Await until all fields of the query have been initialized.
   */
  def awaitInitialization(timeoutMs: Long): Unit = {
    assertAwaitThread()
    require(timeoutMs > 0, "Timeout has to be positive")
    if (streamDeathCause != null) {
      throw streamDeathCause
    }
    initializationLatch.await(timeoutMs, TimeUnit.MILLISECONDS)
    if (streamDeathCause != null) {
      throw streamDeathCause
    }
  }

  override def processAllAvailable(): Unit = {
    assertAwaitThread()
    if (streamDeathCause != null) {
      throw streamDeathCause
    }
    if (!isActive) return
    awaitProgressLock.lock()
    try {
      noNewData = false
      while (true) {
        awaitProgressLockCondition.await(10000, TimeUnit.MILLISECONDS)
        if (streamDeathCause != null) {
          throw streamDeathCause
        }
        if (noNewData || !isActive) {
          return
        }
      }
    } finally {
      awaitProgressLock.unlock()
    }
  }

  override def awaitTermination(): Unit = {
    assertAwaitThread()
    terminationLatch.await()
    if (streamDeathCause != null) {
      throw streamDeathCause
    }
  }

  override def awaitTermination(timeoutMs: Long): Boolean = {
    assertAwaitThread()
    require(timeoutMs > 0, "Timeout has to be positive")
    terminationLatch.await(timeoutMs, TimeUnit.MILLISECONDS)
    if (streamDeathCause != null) {
      throw streamDeathCause
    } else {
      !isActive
    }
  }

  /** Expose for tests */
  def explainInternal(extended: Boolean): String = {
    if (lastExecution == null) {
      "No physical plan. Waiting for data."
    } else {
      val explain = StreamingExplainCommand(lastExecution, extended = extended)
      sparkSession.sessionState.executePlan(explain).executedPlan.executeCollect()
        .map(_.getString(0)).mkString("\n")
    }
  }

  override def explain(extended: Boolean): Unit = {
    // scalastyle:off println
    println(explainInternal(extended))
    // scalastyle:on println
  }

  override def explain(): Unit = explain(extended = false)

  override def toString: String = {
    s"Streaming Query $prettyIdString [state = $state]"
  }

  /** The query failure with the query debug string and its current offsets. */
  private def detailedStreamDeathCause(
      cause: Throwable,
      message: String): StreamingQueryException = {
    new StreamingQueryException(
      toDebugString(includeLogicalPlan = isInitialized),
      cause = cause,
      getLatestExecutionContext().startOffsets
        .toOffsets(sources.toSeq, sourceToIdMap.map(_.swap),
          getLatestExecutionContext().offsetSeqMetadata)
        .toString,
      getLatestExecutionContext().endOffsets
        .toOffsets(sources.toSeq, sourceToIdMap.map(_.swap),
          getLatestExecutionContext().offsetSeqMetadata)
        .toString,
      errorClass = "STREAM_FAILED",
      messageParameters = Map(
        "id" -> id.toString,
        "runId" -> runId.toString,
        "message" -> message))
  }

  /** The query failure without the debug string and offsets that could not be built. */
  private def fallbackStreamDeathCause(
      cause: Throwable,
      message: String,
      buildFailure: Throwable): StreamingQueryException = {
    logWarning(log"Failed to build the detailed exception for query " +
      log"${MDC(PRETTY_ID_STRING, prettyIdString)}", buildFailure)
    val fallback = new StreamingQueryException(
      queryDebugString = "",
      cause = cause,
      startOffset = "",
      endOffset = "",
      errorClass = "STREAM_FAILED",
      messageParameters = Map("id" -> id.toString, "runId" -> runId.toString, "message" -> message))
    fallback.addSuppressed(buildFailure)
    fallback
  }

  private def toDebugString(includeLogicalPlan: Boolean): String = {
    val debugString =
      s"""|=== Streaming Query ===
          |Identifier: $prettyIdString
          |Current Committed Offsets: ${getLatestExecutionContext().startOffsets}
          |Current Available Offsets: ${getLatestExecutionContext().endOffsets}
          |
          |Current State: $state
          |Thread State: ${queryExecutionThread.getState}""".stripMargin
    if (includeLogicalPlan) {
      debugString + s"\n\nLogical Plan:\n$logicalPlan"
    } else {
      debugString
    }
  }

  protected def getBatchDescriptionString: String = {
    val batchDescription = if (getLatestExecutionContext().batchId < 0) "init"
    else getLatestExecutionContext().batchId.toString
    s"""|${Option(name).getOrElse("")}
        |id = $id
        |runId = $runId
        |batch = $batchDescription""".stripMargin
  }

  protected def createWrite(
      table: SupportsWrite,
      options: Map[String, String],
      inputPlan: LogicalPlan): Write = {
    val info = LogicalWriteInfoImpl(
      queryId = id.toString,
      inputPlan.schema,
      new CaseInsensitiveStringMap(options.asJava),
      isStreaming = true)
    val writeBuilder = table.newWriteBuilder(info)
    outputMode match {
      case Append =>
        writeBuilder.build()

      case Complete =>
        // TODO: we should do this check earlier when we have capability API.
        require(writeBuilder.isInstanceOf[SupportsTruncate],
          table.name + " does not support Complete mode.")
        writeBuilder.asInstanceOf[SupportsTruncate].truncate().build()

      case Update =>
        require(writeBuilder.isInstanceOf[SupportsStreamingUpdateAsAppend],
          table.name + " does not support Update mode.")
        writeBuilder.asInstanceOf[SupportsStreamingUpdateAsAppend].build()
    }
  }

  protected def purge(threshold: Long): Unit = {
    logDebug(s"Purging metadata at threshold=$threshold")
    offsetLog.purge(threshold)
    commitLog.purge(threshold)
  }

  protected def purgeStatefulMetadata(plan: SparkPlan): Unit = {
    plan.collect { case statefulOperator: StatefulOperator =>
      statefulOperator match {
        case ssw: StateStoreWriter =>
          ssw.operatorStateMetadataVersion match {
            case 2 =>
              // checkpointLocation of the operator is runId/state, and commitLog path is
              // runId/commits, so we want the parent of the checkpointLocation to get the
              // commit log path.
              val parentCheckpointLocation =
                new Path(statefulOperator.getStateInfo.checkpointLocation).getParent

              val fileManager = new OperatorStateMetadataV2FileManager(
                parentCheckpointLocation,
                sparkSession,
                ssw
              )
              fileManager.purgeMetadataFiles()
            case _ =>
          }
        case _ =>
      }
    }
  }
}

object StreamExecution {
  val QUERY_ID_KEY = "sql.streaming.queryId"
  val RUN_ID_KEY = "sql.streaming.runId"
  val IS_CONTINUOUS_PROCESSING = "__is_continuous_processing"
  val IO_EXCEPTION_NAMES = Seq(
    classOf[InterruptedException].getName,
    classOf[InterruptedIOException].getName,
    classOf[ClosedByInterruptException].getName)
  val PROXY_ERROR = (
    "py4j.protocol.Py4JJavaError: An error occurred while calling" +
      s"((.|\\r\\n|\\r|\\n)*)(${IO_EXCEPTION_NAMES.mkString("|")})").r

  @scala.annotation.tailrec
  def isInterruptionException(e: Throwable, sc: SparkContext): Boolean = {
    def isCancelledJobGroup(errorMsg: String): Boolean = {
      val jobGroup = sc.getLocalProperty("spark.jobGroup.id")
      if (jobGroup == null) return false
      errorMsg.contains("cancelled") && errorMsg.contains(jobGroup)
    }

    e match {
      // InterruptedIOException - thrown when an I/O operation is interrupted
      // ClosedByInterruptException - thrown when an I/O operation upon a channel is interrupted
      case _: InterruptedException | _: InterruptedIOException | _: ClosedByInterruptException =>
        true
      // The cause of the following exceptions may be one of the above exceptions:
      //
      // UncheckedIOException - thrown by codes that cannot throw a checked IOException, such as
      //                        BiFunction.apply
      // ExecutionException - thrown by codes running in a thread pool and these codes throw an
      //                      exception
      // UncheckedExecutionException - thrown by codes that cannot throw a checked
      //                               ExecutionException, such as BiFunction.apply
      case e2 @ (_: UncheckedIOException | _: ExecutionException | _: UncheckedExecutionException)
          if e2.getCause != null =>
        isInterruptionException(e2.getCause, sc)
      case fe: ForeachBatchUserFuncException => isInterruptionException(fe.getCause, sc)
      case fes: ForeachUserFuncException => isInterruptionException(fes.getCause, sc)
      case se: SparkException =>
        if (se.getCause == null) {
          isCancelledJobGroup(se.getMessage)
        } else {
          isInterruptionException(se.getCause, sc)
        }
      // py4j.Py4JException - with pinned thread mode on, the exception can be interrupted by Py4J
      //                      access, for example, in `DataFrameWriter.foreachBatch`. See also
      //                      SPARK-39218.
      case e: py4j.Py4JException =>
        PROXY_ERROR.findFirstIn(e.getMessage).isDefined || (e.getMessage
          .contains("org.apache.spark.SparkException") && isCancelledJobGroup(e.getMessage))
      case _ =>
        false
    }
  }

  /** Whether the path contains special chars that will be escaped when converting to a `URI`. */
  def containsSpecialCharsInPath(path: Path): Boolean = {
    path.toUri.getPath != new Path(path.toUri.toString).toUri.getPath
  }
}

/**
 * A special thread to run the stream query. Some codes require to run in the QueryExecutionThread
 * and will use `classOf[QueryExecutionThread]` to check.
 */
abstract class QueryExecutionThread(name: String) extends UninterruptibleThread(name)
