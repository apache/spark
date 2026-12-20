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

package org.apache.spark.scheduler

import java.io.NotSerializableException
import java.util.Properties
import java.util.concurrent.{ConcurrentHashMap, ExecutorService, ScheduledFuture, TimeoutException, TimeUnit}
import java.util.concurrent.{Future => JFutrue}
import java.util.concurrent.atomic.AtomicInteger

import scala.annotation.tailrec
import scala.collection.Map
import scala.collection.mutable
import scala.collection.mutable.{HashMap, HashSet, ListBuffer}
import scala.concurrent.Promise
import scala.concurrent.duration._
import scala.util.control.NonFatal

import com.google.common.util.concurrent.{Futures, SettableFuture}

import org.apache.spark._
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.errors.SparkCoreErrors
import org.apache.spark.executor.{ExecutorMetrics, TaskMetrics}
import org.apache.spark.internal.{config, Logging, LogKeys}
import org.apache.spark.internal.LogKeys._
import org.apache.spark.internal.config.{LEGACY_ABORT_STAGE_AFTER_KILL_TASKS, RDD_CACHE_VISIBILITY_TRACKING_ENABLED}
import org.apache.spark.internal.config.Tests.TEST_NO_STAGE_RETRY
import org.apache.spark.network.shuffle.{BlockStoreClient, MergeFinalizerListener}
import org.apache.spark.network.shuffle.protocol.MergeStatuses
import org.apache.spark.network.util.JavaUtils
import org.apache.spark.partial.{ApproximateActionListener, ApproximateEvaluator, PartialResult}
import org.apache.spark.rdd.{DeterministicLevel, RDD, RDDCheckpointData, ReliableRDDCheckpointData, ShuffleReducePartitionMapping}
import org.apache.spark.resource.{CpuAmount, ResourceProfile, TaskResourceProfile}
import org.apache.spark.resource.ResourceProfile.{CPUS, DEFAULT_RESOURCE_PROFILE_ID, EXECUTOR_CORES_LOCAL_PROPERTY, MAX_TASKS_PER_EXECUTOR_LOCAL_PROPERTY, PYSPARK_MEMORY_LOCAL_PROPERTY}
import org.apache.spark.rpc.RpcTimeout
import org.apache.spark.rpc.RpcTimeoutException
import org.apache.spark.storage._
import org.apache.spark.storage.BlockManagerMessages.BlockManagerHeartbeat
import org.apache.spark.util._
import org.apache.spark.util.ArrayImplicits._

/**
 * The high-level scheduling layer that implements stage-oriented scheduling. It computes a DAG of
 * stages for each job, keeps track of which RDDs and stage outputs are materialized, and finds a
 * minimal schedule to run the job. It then submits stages as TaskSets to an underlying
 * TaskScheduler implementation that runs them on the cluster. A TaskSet contains fully independent
 * tasks that can run right away based on the data that's already on the cluster (e.g. map output
 * files from previous stages), though it may fail if this data becomes unavailable.
 *
 * Spark stages are created by breaking the RDD graph at shuffle boundaries. RDD operations with
 * "narrow" dependencies, like map() and filter(), are pipelined together into one set of tasks
 * in each stage, but operations with shuffle dependencies require multiple stages (one to write a
 * set of map output files, and another to read those files after a barrier). In the end, every
 * stage will have only shuffle dependencies on other stages, and may compute multiple operations
 * inside it. The actual pipelining of these operations happens in the RDD.compute() functions of
 * various RDDs
 *
 * In addition to coming up with a DAG of stages, the DAGScheduler also determines the preferred
 * locations to run each task on, based on the current cache status, and passes these to the
 * low-level TaskScheduler. Furthermore, it handles failures due to shuffle output files being
 * lost, in which case old stages may need to be resubmitted. Failures *within* a stage that are
 * not caused by shuffle file loss are handled by the TaskScheduler, which will retry each task
 * a small number of times before cancelling the whole stage.
 *
 * When looking through this code, there are several key concepts:
 *
 *  - Jobs (represented by [[ActiveJob]]) are the top-level work items submitted to the scheduler.
 *    For example, when the user calls an action, like count(), a job will be submitted through
 *    submitJob. Each Job may require the execution of multiple stages to build intermediate data.
 *
 *  - Stages ([[Stage]]) are sets of tasks that compute intermediate results in jobs, where each
 *    task computes the same function on partitions of the same RDD. Stages are separated at shuffle
 *    boundaries, which introduce a barrier (where we must wait for the previous stage to finish to
 *    fetch outputs). There are two types of stages: [[ResultStage]], for the final stage that
 *    executes an action, and [[ShuffleMapStage]], which writes map output files for a shuffle.
 *    Stages are often shared across multiple jobs, if these jobs reuse the same RDDs.
 *
 *  - Tasks are individual units of work, each sent to one machine.
 *
 *  - Cache tracking: the DAGScheduler figures out which RDDs are cached to avoid recomputing them
 *    and likewise remembers which shuffle map stages have already produced output files to avoid
 *    redoing the map side of a shuffle.
 *
 *  - Preferred locations: the DAGScheduler also computes where to run each task in a stage based
 *    on the preferred locations of its underlying RDDs, or the location of cached or shuffle data.
 *
 *  - Cleanup: all data structures are cleared when the running jobs that depend on them finish,
 *    to prevent memory leaks in a long-running application.
 *
 * To recover from failures, the same stage might need to run multiple times, which are called
 * "attempts". If the TaskScheduler reports that a task failed because a map output file from a
 * previous stage was lost, the DAGScheduler resubmits that lost stage. This is detected through a
 * CompletionEvent with FetchFailed, or an ExecutorLost event. The DAGScheduler will wait a small
 * amount of time to see whether other nodes or tasks fail, then resubmit TaskSets for any lost
 * stage(s) that compute the missing tasks. As part of this process, we might also have to create
 * Stage objects for old (finished) stages where we previously cleaned up the Stage object. Since
 * tasks from the old attempt of a stage could still be running, care must be taken to map any
 * events received in the correct Stage object.
 *
 * Here's a checklist to use when making or reviewing changes to this class:
 *
 *  - All data structures should be cleared when the jobs involving them end to avoid indefinite
 *    accumulation of state in long-running programs.
 *
 *  - When adding a new data structure, update `DAGSchedulerSuite.assertDataStructuresEmpty` to
 *    include the new structure. This will help to catch memory leaks.
 */
private[spark] class DAGScheduler(
    private[scheduler] val sc: SparkContext,
    private[scheduler] val taskScheduler: TaskScheduler,
    listenerBus: LiveListenerBus,
    mapOutputTracker: MapOutputTrackerMaster,
    blockManagerMaster: BlockManagerMaster,
    env: SparkEnv,
    clock: Clock = new SystemClock())
  extends Logging {

  def this(sc: SparkContext, taskScheduler: TaskScheduler) = {
    this(
      sc,
      taskScheduler,
      sc.listenerBus,
      sc.env.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster],
      sc.env.blockManager.master,
      sc.env)
  }

  def this(sc: SparkContext) = this(sc, sc.taskScheduler)

  private[spark] val metricsSource: DAGSchedulerSource = new DAGSchedulerSource(this)

  private[scheduler] val nextJobId = new AtomicInteger(0)
  private[scheduler] def numTotalJobs: Int = nextJobId.get()
  private val nextStageId = new AtomicInteger(0)

  private[scheduler] val jobIdToStageIds = new HashMap[Int, HashSet[Int]]
  private[scheduler] val stageIdToStage = new HashMap[Int, Stage]
  /**
   * Mapping from shuffle dependency ID to the ShuffleMapStage that will generate the data for
   * that dependency. Only includes stages that are part of currently running job (when the job(s)
   * that require the shuffle stage complete, the mapping will be removed, and the only record of
   * the shuffle data will be in the MapOutputTracker).
   */
  private[scheduler] val shuffleIdToMapStage = new HashMap[Int, ShuffleMapStage]
  private[scheduler] val jobIdToActiveJob = new HashMap[Int, ActiveJob]

  // Stages we need to run whose parents aren't done
  private[scheduler] val waitingStages = new HashSet[Stage]

  // Stages we are running right now
  private[scheduler] val runningStages = new HashSet[Stage]

  // Stages that must be resubmitted due to fetch failures
  private[scheduler] val failedStages = new HashSet[Stage]

  /**
   * Deferred completion for pipelined groups. When a stage (a "pipelined consumer") is co-scheduled
   * with a pipelined producer that is still running, the stage/job-completion decision from
   * its successful task-completion events must not be processed yet: doing so could finish the
   * consumer's job and cancel the still-running producer, or make the consumer's output observable
   * before the producer's. We buffer such events here and replay them once every pipelined producer
   * the consumer was waiting on has finished.
   *
   * Keyed by the consumer stage. `parents` is the set of its pipelined producer stages not yet
   * finished; `delayedTaskCompletionEvents` are its Success CompletionEvents held until then.
   * Entries exist only for stages that were co-scheduled with a not-yet-finished pipelined
   * producer, so this is empty for any job without a pipelined dependency.
   */
  private[scheduler] case class DependentStageInfo(
      parents: HashSet[Stage] = new HashSet[Stage],
      delayedTaskCompletionEvents: ListBuffer[CompletionEvent] = new ListBuffer[CompletionEvent])
  private[scheduler] val dependentStageMap = new HashMap[Stage, DependentStageInfo]

  // Released completions remain owned until their TaskEnd is posted. Queue only identifiers so
  // cancellation can drain notifications before StageCompleted/JobEnd and leave stale replays
  // inert.
  // The event loop serializes normal access; stop joins it before the final drain.
  private[scheduler] val pipelinedTaskCompletionReplays =
    new HashMap[Int, mutable.LinkedHashMap[Long, CompletionEvent]]
  private var nextPipelinedTaskCompletionReplayId = 0L

  // Whether we have already logged that the pipelined-group slot check is disabled. Only the
  // (single-threaded) event loop touches this, so a plain var is safe. Limits the warning to once
  // per scheduler rather than once per submitted batch job.
  private var warnedPipelinedSlotCheckDisabled = false

  private[scheduler] val activeJobs = new HashSet[ActiveJob]

  // Track all the jobs submitted by the same query execution, will clean up after
  // the query finishes. Use ConcurrentHashMap to allow thread-safe access from
  // different threads (e.g., SQLExecution during testing).
  private[spark] val activeQueryToJobs =
    new ConcurrentHashMap[Long, java.util.Set[ActiveJob]]()

  private[spark] val jobIdToQueryExecutionId = new ConcurrentHashMap[Int, java.lang.Long]()

  // The maps below back the test-only INJECT_SHUFFLE_FETCH_FAILURES machinery, keyed by the
  // globally-unique (never-reused) shuffleId. They are always allocated rather than gated on
  // `Utils.isTesting`: that helper reads the mutable `spark.testing` system property, so it can
  // return a different value when this DAGScheduler is constructed than at the later use-sites.
  // A construction-time `else null` would then be dereferenced by a use-site that re-checks
  // `Utils.isTesting` and sees `true`, throwing an NPE that crashes the event loop. The maps are
  // only ever populated inside the config-gated test paths, so in production they stay empty and
  // carry no behavioral cost beyond an empty map. Entries are evicted when the shuffle's map
  // outputs are unregistered (via the CleanerListener attached lazily in
  // ensureInjectShuffleFetchFailuresCleanerListenerForTest), not on stage removal: under AQE each
  // Exchange is materialized as its own map-stage job whose stage is removed before the consuming
  // stage runs, so evicting on stage removal would drop a pending corruption before its consumer
  // is ever submitted.

  // For INJECT_SHUFFLE_FETCH_FAILURES: per-shuffleId, the stage attempt whose partition-0 task
  // we corrupted. Read to (a) avoid re-corrupting that partition on recompute, and (b) decide
  // when to fire INJECT_SHUFFLE_FORCE_CHECKSUM_MISMATCH_ON_RECOMPUTE - the recompute is the
  // task whose stageAttemptId is not the recorded one.
  private val injectShuffleFetchFailuresCorruptedAttempt: ConcurrentHashMap[Int, Int] =
    new ConcurrentHashMap[Int, Int]()

  // For INJECT_SHUFFLE_FETCH_FAILURES_DOWNSTREAM_DELAY > 0: shuffles whose mapper-0 corruption
  // has been deferred until enough downstream consumer tasks succeed. The value is the mapId
  // we will eventually swap to an invalid BlockManagerId and the producing task's original
  // location - we keep that location's host/port so the consumer's locality-preferred host
  // is still a real one (only the executorId is INVALID_EXECUTOR_ID).
  private val injectShuffleFetchFailuresPendingDelayedCorruption
    : ConcurrentHashMap[Int, (Long, BlockManagerId)] =
    new ConcurrentHashMap[Int, (Long, BlockManagerId)]()

  // For INJECT_SHUFFLE_FETCH_FAILURES_DOWNSTREAM_DELAY: per-shuffle counter of consumer
  // task-success events observed so far.
  private val injectShuffleFetchFailuresDownstreamSuccessCount: ConcurrentHashMap[Int, Int] =
    new ConcurrentHashMap[Int, Int]()

  // Whether the CleanerListener that evicts the injectShuffleFetchFailures* maps on shuffle
  // cleanup has been attached. Attached lazily (not in the constructor) because sc.cleaner is
  // created after the DAGScheduler.
  @volatile private var injectShuffleFetchFailuresCleanerAttached = false

  // Lazily attach a CleanerListener that drops a shuffle's injectShuffleFetchFailures* entries
  // when its map outputs are unregistered. Called from the test-gated injection path only, so it
  // never runs in production. Runs on the single-threaded event loop, hence no extra locking.
  private def ensureInjectShuffleFetchFailuresCleanerListenerForTest(): Unit = {
    if (injectShuffleFetchFailuresCleanerAttached) return
    sc.cleaner.foreach { cleaner =>
      cleaner.attachListener(new CleanerListener {
        override def rddCleaned(rddId: Int): Unit = {}
        override def shuffleCleaned(shuffleId: Int): Unit = {
          injectShuffleFetchFailuresCorruptedAttempt.remove(shuffleId)
          injectShuffleFetchFailuresPendingDelayedCorruption.remove(shuffleId)
          injectShuffleFetchFailuresDownstreamSuccessCount.remove(shuffleId)
        }
        override def broadcastCleaned(broadcastId: Long): Unit = {}
        override def accumCleaned(accId: Long): Unit = {}
        override def checkpointCleaned(rddId: Long): Unit = {}
      })
      injectShuffleFetchFailuresCleanerAttached = true
    }
  }

  // Build the bogus BlockManagerId used by INJECT_SHUFFLE_FETCH_FAILURES to mark a corrupted
  // MapStatus: keeps the original host/port/topology so the consumer's locality preference
  // resolves to a real host; only the executorId is INVALID_EXECUTOR_ID, so any fetch from
  // this location fails with FetchFailed.
  private def injectShuffleFetchFailuresInvalidBlockManagerId(
      currentLocation: BlockManagerId): BlockManagerId = {
    BlockManagerId(
      BlockManagerId.INVALID_EXECUTOR_ID,
      currentLocation.host,
      currentLocation.port,
      currentLocation.topologyInfo)
  }

  // Job groups that are cancelled with `cancelFutureJobs` as true, with at most
  // `NUM_CANCELLED_JOB_GROUPS_TO_TRACK` stored. On a new job submission, if its job group is in
  // this set, the job will be immediately cancelled.
  private[scheduler] val cancelledJobGroups =
    new LimitedSizeFIFOSet[String](sc.conf.get(config.NUM_CANCELLED_JOB_GROUPS_TO_TRACK))

  /**
   * Contains the locations that each RDD's partitions are cached on.  This map's keys are RDD ids
   * and its values are arrays indexed by partition numbers. Each array value is the set of
   * locations where that RDD partition is cached.
   *
   * All accesses to this map should be guarded by synchronizing on it (see SPARK-4454).
   * If you need to access any RDD while synchronizing on the cache locations,
   * first synchronize on the RDD, and then synchronize on this map to avoid deadlocks. The RDD
   * could try to access the cache locations after synchronizing on the RDD.
   */
  private val cacheLocs = new HashMap[Int, IndexedSeq[Seq[TaskLocation]]]

  /**
   * Tracks the latest epoch of a fully processed error related to the given executor. (We use
   * the MapOutputTracker's epoch number, which is sent with every task.)
   *
   * When an executor fails, it can affect the results of many tasks, and we have to deal with
   * all of them consistently. We don't simply ignore all future results from that executor,
   * as the failures may have been transient; but we also don't want to "overreact" to follow-
   * on errors we receive. Furthermore, we might receive notification of a task success, after
   * we find out the executor has actually failed; we'll assume those successes are, in fact,
   * simply delayed notifications and the results have been lost, if the tasks started in the
   * same or an earlier epoch. In particular, we use this to control when we tell the
   * BlockManagerMaster that the BlockManager has been lost.
   */
  private val executorFailureEpoch = new HashMap[String, Long]

  /**
   * Tracks the latest epoch of a fully processed error where shuffle files have been lost from
   * the given executor.
   *
   * This is closely related to executorFailureEpoch. They only differ for the executor when
   * there is an external shuffle service serving shuffle files and we haven't been notified that
   * the entire worker has been lost. In that case, when an executor is lost, we do not update
   * the shuffleFileLostEpoch; we wait for a fetch failure. This way, if only the executor
   * fails, we do not unregister the shuffle data as it can still be served; but if there is
   * a failure in the shuffle service (resulting in fetch failure), we unregister the shuffle
   * data only once, even if we get many fetch failures.
   */
  private val shuffleFileLostEpoch = new HashMap[String, Long]

  /**
   * Per (executor, shuffleId) fence for reliably-stored shuffles: lets the first FetchFailed for
   * such a shuffle pass `shuffleFileLostEpoch` once, while still fencing its duplicates.
   */
  private val reliableShuffleFileLostEpoch = new HashMap[(String, Int), Long]

  /** VisibleForTest. Number of live reliable-loss fence entries. */
  private[scheduler] def reliableShuffleFileLostEpochSize: Int = reliableShuffleFileLostEpoch.size

  private [scheduler] val outputCommitCoordinator = env.outputCommitCoordinator

  // A closure serializer that we reuse.
  // This is only safe because DAGScheduler runs in a single thread.
  private val closureSerializer = SparkEnv.get.closureSerializer.newInstance()

  /** If enabled, FetchFailed will not cause stage retry, in order to surface the problem. */
  private val disallowStageRetryForTest = sc.conf.get(TEST_NO_STAGE_RETRY)

  private val shouldMergeResourceProfiles = sc.conf.get(config.RESOURCE_PROFILE_MERGE_CONFLICTS)

  /**
   * Whether to unregister all the outputs on the host in condition that we receive a FetchFailure,
   * this is set default to false, which means, we only unregister the outputs related to the exact
   * executor(instead of the host) on a FetchFailure.
   */
  private[scheduler] val unRegisterOutputOnHostOnFetchFailure =
    sc.conf.get(config.UNREGISTER_OUTPUT_ON_HOST_ON_FETCH_FAILURE)

  /**
   * Number of consecutive stage attempts allowed before a stage is aborted.
   * The consecutive counter is cleared when a stage succeeds, so failures from different
   * "runs" of the same stage do not accumulate against this limit.
   * See [[stageAbortReason]] for how this interacts with [[maxStageAttempts]].
   */
  private[scheduler] val maxConsecutiveStageAttempts =
    sc.conf.get(config.STAGE_MAX_CONSECUTIVE_ATTEMPTS)

  /**
   * Absolute ceiling on the total number of attempts ever made for a stage (consecutive or not).
   * Computed as the maximum of [[maxConsecutiveStageAttempts]] and the configured value of
   * [[config.STAGE_MAX_ATTEMPTS]], so that the total ceiling is never lower than the consecutive
   * limit. See [[stageAbortReason]] for how this interacts with [[maxConsecutiveStageAttempts]].
   */
  private[scheduler] val maxStageAttempts: Int = {
    Math.max(maxConsecutiveStageAttempts, sc.conf.get(config.STAGE_MAX_ATTEMPTS))
  }

  /**
   * If the stage must be aborted, returns `Some(abortMessage)` describing which limit was hit.
   * If the stage may be retried, returns `None`.
   *
   * Two independent limits are enforced; whichever triggers first causes the stage to be aborted:
   *  - [[maxConsecutiveStageAttempts]]: caps the number of *consecutive* failed attempts.
   *    This counter is reset when the stage succeeds, so transient failures in a long-running
   *    job do not permanently accumulate.
   *  - [[maxStageAttempts]]: an absolute ceiling on the *total* number of attempts ever made
   *    for a stage. The attempt counter it bounds (`nextAttemptId`) is never cleared.
   *
   * Additionally, if the test-only flag [[disallowStageRetryForTest]] is set, the stage is
   * aborted regardless of the above limits.
   */
  private def stageAbortReason(
      stage: Stage,
      failureMessage: String): Option[String] = {
    if (disallowStageRetryForTest) {
      Some(s"$stage (${stage.name}) will not retry due to testing config." +
        s" Most recent failure reason: $failureMessage")
    } else if (stage.failedAttemptIds.size >= maxConsecutiveStageAttempts) {
      Some(s"$stage (${stage.name}) has failed the maximum allowable" +
        s" number of times: $maxConsecutiveStageAttempts." +
        s" Most recent failure reason: $failureMessage")
    } else if (stage.getNextAttemptId >= maxStageAttempts) {
      Some(s"$stage (${stage.name}) has exceeded the maximum allowable" +
        s" total stage attempts: $maxStageAttempts." +
        s" Most recent failure reason: $failureMessage")
    } else {
      None
    }
  }

  /**
   * Whether ignore stage fetch failure caused by executor decommission when
   * count spark.stage.maxConsecutiveAttempts
   */
  private[scheduler] val ignoreDecommissionFetchFailure =
    sc.conf.get(config.STAGE_IGNORE_DECOMMISSION_FETCH_FAILURE)

  /**
   * Number of max concurrent tasks check failures for each barrier job.
   */
  private[scheduler] val barrierJobIdToNumTasksCheckFailures = new ConcurrentHashMap[Int, Int]

  /**
   * The barrier jobs deferred while their max concurrent tasks check is being retried (the
   * submission is re-posted on a timer), keyed by job id. A deferred job is registered nowhere
   * else, so this is what lets a cancellation fail it: the cancellation swaps in
   * `deferredJobCancelledMarker` and `handleJobSubmitted` drops the re-posted submission when
   * it finds the marker.
   */
  private[scheduler] val deferredBarrierJobs =
    new ConcurrentHashMap[Int, DAGScheduler.DeferredBarrierJob]

  /**
   * Marker left in `deferredBarrierJobs` when a deferred job is cancelled. The entry is
   * replaced rather than removed so that the decision to drop the pending re-post is made on
   * the event loop (in `handleJobSubmitted`), atomically with respect to the cancellation; the
   * re-post itself always fires and is what finally clears the entry.
   */
  private val deferredJobCancelledMarker = DAGScheduler.DeferredBarrierJob(null, null)

  /** (id, properties) of the deferred barrier jobs whose submission-time properties match `p`. */
  private def deferredJobsMatching(p: Properties => Boolean): Seq[(Int, Properties)] = {
    val matched = mutable.ArrayBuffer[(Int, Properties)]()
    deferredBarrierJobs.forEach { (jobId, deferred) =>
      if ((deferred ne deferredJobCancelledMarker) && p(deferred.properties)) {
        matched += ((jobId, deferred.properties))
      }
    }
    matched.toSeq
  }

  /**
   * Whether the executors are held (see `SparkContext.holdExecutors()`). While held, the
   * barrier slot check reads zero capacity, so its retry budget must not be consumed: the job
   * should wait for the resume. Extracted as a seam so tests can control the hold state.
   */
  protected def executorsHeld: Boolean = sc.executorsHeld

  /**
   * Time in seconds to wait between a max concurrent tasks check failure and the next check.
   */
  private val timeIntervalNumTasksCheck = sc.conf
    .get(config.BARRIER_MAX_CONCURRENT_TASKS_CHECK_INTERVAL)

  /**
   * Max number of max concurrent tasks check failures allowed for a job before fail the job
   * submission.
   */
  private val maxFailureNumTasksCheck = sc.conf
    .get(config.BARRIER_MAX_CONCURRENT_TASKS_CHECK_MAX_FAILURES)

  private val messageScheduler =
    ThreadUtils.newDaemonSingleThreadScheduledExecutor("dag-scheduler-message")

  private def scheduleResubmit(): Unit = {
    messageScheduler.schedule(
      new Runnable {
        override def run(): Unit = eventProcessLoop.post(ResubmitFailedStages)
      },
      DAGScheduler.RESUBMIT_TIMEOUT,
      TimeUnit.MILLISECONDS
    )
  }

  private[spark] var eventProcessLoop = new DAGSchedulerEventProcessLoop(this)
  // Used for test only. Some tests uses the same thread of the event poster to
  // process the events to ensure the deterministic behavior during the test.
  private[spark] def setEventProcessLoop(loop: DAGSchedulerEventProcessLoop): Unit = {
    eventProcessLoop = loop
  }

  taskScheduler.setDAGScheduler(this)

  private val pushBasedShuffleEnabled = Utils.isPushBasedShuffleEnabled(sc.conf, isDriver = true)

  private val blockManagerMasterDriverHeartbeatTimeout =
    sc.conf.get(config.STORAGE_BLOCKMANAGER_MASTER_DRIVER_HEARTBEAT_TIMEOUT).millis

  private val shuffleMergeResultsTimeoutSec =
    sc.conf.get(config.PUSH_BASED_SHUFFLE_MERGE_RESULTS_TIMEOUT)

  private val shuffleMergeFinalizeWaitSec =
    sc.conf.get(config.PUSH_BASED_SHUFFLE_MERGE_FINALIZE_TIMEOUT)

  private val shuffleMergeWaitMinSizeThreshold =
    sc.conf.get(config.PUSH_BASED_SHUFFLE_SIZE_MIN_SHUFFLE_SIZE_TO_WAIT)

  private val shufflePushMinRatio = sc.conf.get(config.PUSH_BASED_SHUFFLE_MIN_PUSH_RATIO)

  private val shuffleMergeFinalizeNumThreads =
    sc.conf.get(config.PUSH_BASED_SHUFFLE_MERGE_FINALIZE_THREADS)

  private val shuffleFinalizeRpcThreads = sc.conf.get(config.PUSH_SHUFFLE_FINALIZE_RPC_THREADS)

  // Since SparkEnv gets initialized after DAGScheduler, externalShuffleClient needs to be
  // initialized lazily
  private lazy val externalShuffleClient: Option[BlockStoreClient] =
    if (pushBasedShuffleEnabled) {
      Some(env.blockManager.blockStoreClient)
    } else {
      None
    }

  // When push-based shuffle is enabled, spark driver will submit a finalize task which will send
  // a finalize rpc to each merger ESS after the shuffle map stage is complete. The merge
  // finalization takes up to PUSH_BASED_SHUFFLE_MERGE_RESULTS_TIMEOUT.
  private val shuffleMergeFinalizeScheduler =
    ThreadUtils.newDaemonThreadPoolScheduledExecutor("shuffle-merge-finalizer",
      shuffleMergeFinalizeNumThreads)

  // Send finalize RPC tasks to merger ESS
  private val shuffleSendFinalizeRpcExecutor: ExecutorService =
    ThreadUtils.newDaemonFixedThreadPool(shuffleFinalizeRpcThreads, "shuffle-merge-finalize-rpc")

  /** Whether rdd cache visibility tracking is enabled. */
  private val trackingCacheVisibility: Boolean = sc.conf.get(RDD_CACHE_VISIBILITY_TRACKING_ENABLED)

  /** Whether to abort a stage after canceling all of its tasks. */
  private val legacyAbortStageAfterKillTasks = sc.conf.get(LEGACY_ABORT_STAGE_AFTER_KILL_TASKS)

  /**
   * Called by the TaskSetManager to report task's starting.
   */
  def taskStarted(task: Task[_], taskInfo: TaskInfo): Unit = {
    eventProcessLoop.post(BeginEvent(task, taskInfo))
  }

  /**
   * Called by the TaskSetManager to report that a task has completed
   * and results are being fetched remotely.
   */
  def taskGettingResult(taskInfo: TaskInfo): Unit = {
    eventProcessLoop.post(GettingResultEvent(taskInfo))
  }

  /**
   * Called by the TaskSetManager to report task completions or failures.
   */
  def taskEnded(
      task: Task[_],
      reason: TaskEndReason,
      result: Any,
      accumUpdates: Seq[AccumulatorV2[_, _]],
      metricPeaks: Array[Long],
      taskInfo: TaskInfo): Unit = {
    eventProcessLoop.post(
      CompletionEvent(task, reason, result, accumUpdates, metricPeaks, taskInfo))
  }

  /**
   * Update metrics for in-progress tasks and let the master know that the BlockManager is still
   * alive. Return true if the driver knows about the given block manager. Otherwise, return false,
   * indicating that the block manager should re-register.
   */
  def executorHeartbeatReceived(
      execId: String,
      // (taskId, stageId, stageAttemptId, accumUpdates)
      accumUpdates: Array[(Long, Int, Int, Seq[AccumulableInfo])],
      blockManagerId: BlockManagerId,
      // (stageId, stageAttemptId) -> metrics
      executorUpdates: mutable.Map[(Int, Int), ExecutorMetrics]): Boolean = {
    listenerBus.post(SparkListenerExecutorMetricsUpdate(execId, accumUpdates.toImmutableArraySeq,
      executorUpdates))
    blockManagerMaster.driverHeartbeatEndPoint.askSync[Boolean](
      BlockManagerHeartbeat(blockManagerId),
      new RpcTimeout(blockManagerMasterDriverHeartbeatTimeout, "BlockManagerHeartbeat"))
  }

  /**
   * Called by TaskScheduler implementation when an executor fails.
   */
  def executorLost(execId: String, reason: ExecutorLossReason): Unit = {
    eventProcessLoop.post(ExecutorLost(execId, reason))
  }

  /**
   * Called by TaskScheduler implementation when a worker is removed.
   */
  def workerRemoved(workerId: String, host: String, message: String): Unit = {
    eventProcessLoop.post(WorkerRemoved(workerId, host, message))
  }

  /**
   * Called by TaskScheduler implementation when a host is added.
   */
  def executorAdded(execId: String, host: String): Unit = {
    eventProcessLoop.post(ExecutorAdded(execId, host))
  }

  /**
   * Called by the TaskSetManager to cancel an entire TaskSet due to either repeated failures or
   * cancellation of the job itself.
   */
  def taskSetFailed(taskSet: TaskSet, reason: String, exception: Option[Throwable]): Unit = {
    eventProcessLoop.post(TaskSetFailed(taskSet, reason, exception))
  }

  /**
   * Called by the TaskSetManager when it decides a speculative task is needed.
   */
  def speculativeTaskSubmitted(task: Task[_], taskIndex: Int): Unit = {
    eventProcessLoop.post(SpeculativeTaskSubmitted(task, taskIndex))
  }

  /**
   * Called by the TaskSetManager when a taskset becomes unschedulable due to executors being
   * excluded because of too many task failures and dynamic allocation is enabled.
   */
  def unschedulableTaskSetAdded(
      stageId: Int,
      stageAttemptId: Int): Unit = {
    eventProcessLoop.post(UnschedulableTaskSetAdded(stageId, stageAttemptId))
  }

  /**
   * Called by the TaskSetManager when an unschedulable taskset becomes schedulable and dynamic
   * allocation is enabled.
   */
  def unschedulableTaskSetRemoved(
      stageId: Int,
      stageAttemptId: Int): Unit = {
    eventProcessLoop.post(UnschedulableTaskSetRemoved(stageId, stageAttemptId))
  }

  private[scheduler]
  def getCacheLocs(rdd: RDD[_]): IndexedSeq[Seq[TaskLocation]] = rdd.stateLock.synchronized {
    cacheLocs.synchronized {
      // Note: this doesn't use `getOrElse()` because this method is called O(num tasks) times
      if (!cacheLocs.contains(rdd.id)) {
        // Note: if the storage level is NONE, we don't need to get locations from block manager.
        val locs: IndexedSeq[Seq[TaskLocation]] = if (rdd.getStorageLevel == StorageLevel.NONE) {
          IndexedSeq.fill(rdd.partitions.length)(Nil)
        } else {
          val blockIds =
            rdd.partitions.indices.map(index => RDDBlockId(rdd.id, index)).toArray[BlockId]
          blockManagerMaster.getLocations(blockIds).map { bms =>
            bms.map(bm => TaskLocation(bm.host, bm.executorId))
          }
        }
        cacheLocs(rdd.id) = locs
      }
      cacheLocs(rdd.id)
    }
  }

  private def clearCacheLocs(): Unit = cacheLocs.synchronized {
    cacheLocs.clear()
  }

  /**
   * Gets a shuffle map stage if one exists in shuffleIdToMapStage. Otherwise, if the
   * shuffle map stage doesn't already exist, this method will create the shuffle map stage in
   * addition to any missing ancestor shuffle map stages.
   */
  private def getOrCreateShuffleMapStage(
      shuffleDep: ShuffleDependency[_, _, _],
      firstJobId: Int): ShuffleMapStage = {
    shuffleIdToMapStage.get(shuffleDep.shuffleId) match {
      case Some(stage) =>
        checkPipelinedShuffleOwnership(shuffleDep, stage, firstJobId)
        stage

      case None =>
        // Create stages for all missing ancestor shuffle dependencies.
        getMissingAncestorShuffleDependencies(shuffleDep.rdd).foreach { dep =>
          // Even though getMissingAncestorShuffleDependencies only returns shuffle dependencies
          // that were not already in shuffleIdToMapStage, it's possible that by the time we
          // get to a particular dependency in the foreach loop, it's been added to
          // shuffleIdToMapStage by the stage creation process for an earlier dependency. See
          // SPARK-13902 for more information.
          if (!shuffleIdToMapStage.contains(dep.shuffleId)) {
            createShuffleMapStage(dep, firstJobId)
          }
        }
        // Finally, create a stage for the given shuffle dependency.
        createShuffleMapStage(shuffleDep, firstJobId)
    }
  }

  private def checkPipelinedShuffleOwnership(
      shuffleDep: ShuffleDependency[_, _, _], stage: ShuffleMapStage, jobId: Int): Unit = {
    // A pipelined shuffle has no retained output for a second job to read. Returning a stage
    // already owned by this job is safe, but availability cannot authorize cross-job reuse.
    if (shuffleDep.isInstanceOf[PipelinedShuffleDependency[_, _, _]] &&
        !stage.jobIds.contains(jobId)) {
      throw new SparkException(
        errorClass = "PIPELINED_SHUFFLE_CROSS_JOB_REUSE",
        messageParameters = scala.collection.immutable.Map(
          "shuffleId" -> shuffleDep.shuffleId.toString),
        cause = null)
    }
  }

  private def checkBarrierStage(
      rdd: RDD[_], resourceProfile: ResourceProfile, numTasks: => Int): Unit = {
    checkBarrierStageWithDynamicAllocation(rdd)
    checkBarrierStageWithNumSlots(rdd, resourceProfile)
    checkBarrierStageWithRDDChainPattern(rdd, numTasks)
  }

  /**
   * Check to make sure we don't launch a barrier stage with unsupported RDD chain pattern. The
   * following patterns are not supported:
   * 1. Ancestor RDDs that have different number of partitions from the resulting RDD (e.g.
   * union()/coalesce()/first()/take()/PartitionPruningRDD);
   * 2. An RDD that depends on multiple barrier RDDs (e.g. barrierRdd1.zip(barrierRdd2)).
   */
  private def checkBarrierStageWithRDDChainPattern(rdd: RDD[_], numTasksInStage: Int): Unit = {
    if (rdd.isBarrier() &&
        !traverseParentRDDsWithinStage(rdd, (r: RDD[_]) =>
          r.getNumPartitions == numTasksInStage &&
          r.dependencies.count(_.rdd.isBarrier()) <= 1)) {
      throw SparkCoreErrors.barrierStageWithRDDChainPatternError()
    }
  }

  /**
   * Creates a ShuffleMapStage that generates the given shuffle dependency's partitions. If a
   * previously run stage generated the same shuffle data, this function will copy the output
   * locations that are still available from the previous shuffle to avoid unnecessarily
   * regenerating data.
   */
  def createShuffleMapStage[K, V, C](
      shuffleDep: ShuffleDependency[K, V, C], jobId: Int): ShuffleMapStage = {
    val rdd = shuffleDep.rdd
    val (shuffleDeps, resourceProfiles) = getShuffleDependenciesAndResourceProfiles(rdd)
    val resourceProfile = mergeResourceProfilesForStage(resourceProfiles)
    checkBarrierStage(rdd, resourceProfile, rdd.getNumPartitions)
    checkPipelinedProducerSupported(shuffleDep)
    // Resolve the tracker that owns this shuffle's output, by dependency type (see
    // outputTrackerMaster). Resolve it up front, BEFORE any stage-map mutation below, so that a
    // fail-loud on a misconfigured pipelined shuffle (no StreamingShuffleOutputTracker) leaves no
    // partial scheduler state and a re-submit re-throws the same error.
    val outputTracker = outputTrackerMaster(shuffleDep)
    val numTasks = rdd.partitions.length
    val parents = getOrCreateParentStages(shuffleDeps, jobId)
    val id = nextStageId.getAndIncrement()
    val stage = new ShuffleMapStage(
      id, rdd, numTasks, parents, jobId, rdd.creationSite, shuffleDep, mapOutputTracker,
      resourceProfile.id)

    stageIdToStage(id) = stage
    shuffleIdToMapStage(shuffleDep.shuffleId) = stage
    updateJobIdStageIdMaps(jobId, stage)

    // Register the shuffle with its own tracker (a pipelined shuffle in the
    // StreamingShuffleOutputTracker, a regular one in the MapOutputTracker -- split by dependency
    // type, no overlap). Self-guarded on the tracker's own membership: createShuffleMapStage runs
    // once per shuffleId via getOrCreateShuffleMapStage, but guard defensively against re-entry.
    // (A pipelined shuffle is never registered with the MapOutputTracker; its availability is
    // tracked on the stage via pipelinedCompletedPartitions and its writers are located through the
    // StreamingShuffleOutputTracker. jobId is used only by the streaming tracker.) The
    // MapOutputTracker.getStatistics paths, which WOULD throw ShuffleStatusNotFoundException on the
    // absent entry, are unreachable for a pipelined dependency: markMapStageJobsAsFinished calls it
    // only when mapStageJobs is non-empty, but handleMapStageSubmitted rejects a pipelined dep
    // before addActiveJob (its sole populator) runs, so a pipelined stage's mapStageJobs is always
    // empty; and checkAndScheduleShuffleMergeFinalize's getStatistics is on the push-based-merge
    // path, which a pipelined dependency rejects up front (checkPipelinedProducerSupported).
    // `outputTracker` is None only for a pipelined shuffle whose in-process manager needs no
    // tracker; such a shuffle registers with no output tracker (its availability lives on the
    // stage). Otherwise register as before.
    outputTracker.foreach { tracker =>
      if (!tracker.containsShuffle(shuffleDep.shuffleId)) {
        logInfo(log"Registering RDD ${MDC(RDD_ID, rdd.id)} " +
          log"(${MDC(CREATION_SITE, rdd.getCreationSite)}) as input to " +
          log"shuffle ${MDC(SHUFFLE_ID, shuffleDep.shuffleId)}")
        tracker.registerShuffle(shuffleDep.shuffleId, rdd.partitions.length,
          shuffleDep.partitioner.numPartitions, jobId,
          // Per-shuffle handle wins; empty falls back to the app-global flag.
          isReliablyStored = shuffleDep.shuffleHandle.reliablyStored.orElse(
            sc.shuffleDriverComponents.supportsReliableStorage()))
      }
    }
    stage
  }

  /**
   * The driver-side output tracker that owns a shuffle's outputs, selected by dependency type: the
   * StreamingShuffleOutputTracker for a pipelined shuffle, the MapOutputTracker otherwise. The two
   * are split with no overlap. A pipelined shuffle REQUIRES a StreamingShuffleOutputTracker
   * (created with a streaming-capable shuffle manager, see
   * SparkEnv.initializeStreamingShuffleOutputTracker), so fail loud if one is not configured rather
   * than silently register it nowhere (a consumer would then find no writer locations; the reader
   * enforces the same invariant, see StreamingShuffleReader).
   */
  private def outputTrackerMaster(
      shuffleDep: ShuffleDependency[_, _, _]): Option[ShuffleOutputTrackerMaster] = {
    if (shuffleDep.isInstanceOf[PipelinedShuffleDependency[_, _, _]]) {
      // A pipelined shuffle uses the StreamingShuffleOutputTracker only when its manager
      // discovers writers over RPC. An in-process transport declares it needs no tracker; such a
      // shuffle registers with no output tracker at all, and its map-stage availability is tracked
      // locally on the ShuffleMapStage.
      //
      // Key off the manager's flag, NOT merely off tracker PRESENCE: a tracker can exist even when
      // the pipelined (incremental) manager does not want one. SparkEnv.initialize-
      // StreamingShuffleOutputTracker creates the tracker when the incremental manager needs it OR
      // when the BLOCKING manager is a MultiShuffleManager (blockingIsMulti). In the latter case
      // (MultiShuffleManager blocking + in-process channel incremental) the tracker is present but
      // the channel manager reports usesStreamingShuffleOutputTracker = false, so a channel shuffle
      // must still register with NO tracker -- registering it there would be inert (the channel
      // reader/writer never consult it) but would contradict this invariant and the one
      // PipelinedShuffleRoutingSuite pins. When the manager DOES want a tracker but none exists,
      // that is a real misconfiguration (a consumer would find no writer locations), so fail loud.
      if (!sc.env.pipelinedShuffleManager.usesStreamingShuffleOutputTracker) {
        None
      } else {
        sc.env.streamingShuffleOutputTracker match {
          case some @ Some(_) => some.map(_.asInstanceOf[StreamingShuffleOutputTrackerMaster])
          case None =>
            throw new IllegalStateException(
              s"A pipelined shuffle (id ${shuffleDep.shuffleId}) requires a " +
                "StreamingShuffleOutputTracker, but none is configured")
        }
      }
    } else {
      Some(mapOutputTracker)
    }
  }

  private def pipelinedUnsupportedError(reason: String): PipelinedShuffleUnsupportedException =
    new PipelinedShuffleUnsupportedException(reason)

  /**
   * Fail-fast on producer-side idioms a pipelined shuffle cannot support, checked before job
   * registration and again at stage creation. A pipelined shuffle runs its member stages over a
   * transient, once-through stream that a group never recomputes in isolation (any failure aborts
   * the whole group), so mechanisms that recompute/roll back a single stage are moot, and features
   * that expose output only after a global barrier are incompatible with
   * incremental reads. Rejecting here (before the stage is used) keeps a misuse from silently
   * mis-scheduling. Inert for a regular ShuffleDependency.
   *
   * Group-level idioms are handled elsewhere, since they are properties of the group rather than a
   * single producer stage: fan-out (a producer with more than one consumer) and a group with a
   * non-default resource profile are rejected up front at job submission by
   * `checkPipelinedJobSupported` (before any stage is created). A regular shuffle
   * internal to a group does not arise for the all-pipelined job shape (groups are split at
   * regular-shuffle boundaries) and so is not checked.
   */
  private def checkPipelinedProducerSupported(shuffleDep: ShuffleDependency[_, _, _]): Unit = {
    if (!shuffleDep.isInstanceOf[PipelinedShuffleDependency[_, _, _]]) {
      return
    }
    val rdd: RDD[_] = shuffleDep.rdd
    // Barrier: exposes output only after a global sync, contradicting concurrent partial reads.
    if (rdd.isBarrier()) {
      throw pipelinedUnsupportedError("barrier execution in a pipelined-group member stage")
    }
    // Dynamic resource allocation: gang admission needs a stable slot set; reclaiming executors
    // from a pinned-open group can deadlock it.
    if (Utils.isDynamicAllocationEnabled(sc.conf)) {
      throw pipelinedUnsupportedError("dynamic resource allocation with a pipelined shuffle")
    }
    // Statically-indeterminate producer: its recovery is stage rollback-and-recompute, which a
    // group never performs (any failure aborts the whole group); reject rather than carry dead
    // machinery.
    if (rdd.outputDeterministicLevel == DeterministicLevel.INDETERMINATE) {
      throw pipelinedUnsupportedError("a statically-indeterminate pipelined producer")
    }
    // Checksum-mismatch full retry: the runtime counterpart to static indeterminism; it rolls back
    // and re-runs succeeding stages on a cross-attempt mismatch, which a group never keeps (moot).
    // A PipelinedShuffleDependency does not enable it (see its definition), so this is defensive.
    if (shuffleDep.checksumMismatchFullRetryEnabled) {
      throw pipelinedUnsupportedError("checksum-mismatch full retry with a pipelined shuffle")
    }
    // Push-based shuffle merge on a pipelined shuffle: exposes output only after a
    // post-completion finalize step, the opposite of incremental reads. A
    // PipelinedShuffleDependency disables merge in its constructor, so this is a defensive
    // backstop against that being bypassed.
    if (shuffleDep.shuffleMergeEnabled) {
      throw pipelinedUnsupportedError("push-based shuffle merge as a pipelined shuffle")
    }
    // Only the map output tracker honors reliablyStored, so reject a value it would ignore here.
    if (shuffleDep.shuffleHandle.reliablyStored.isPresent) {
      throw pipelinedUnsupportedError("an explicit reliablyStored value on a pipelined shuffle")
    }
    // A reliable RDD checkpoint in a member's within-stage chain (producer OR consumer side) is
    // rejected in checkPipelinedJobSupported, at job submission before any stage is
    // created -- so a reject leaves no partial stage state and both chain sides are covered.
  }

  /**
   * We don't support run a barrier stage with dynamic resource allocation enabled, it shall lead
   * to some confusing behaviors (e.g. with dynamic resource allocation enabled, it may happen that
   * we acquire some executors (but not enough to launch all the tasks in a barrier stage) and
   * later release them due to executor idle time expire, and then acquire again).
   *
   * We perform the check on job submit and fail fast if running a barrier stage with dynamic
   * resource allocation enabled.
   *
   * TODO SPARK-24942 Improve cluster resource management with jobs containing barrier stage
   */
  private def checkBarrierStageWithDynamicAllocation(rdd: RDD[_]): Unit = {
    if (rdd.isBarrier() && Utils.isDynamicAllocationEnabled(sc.conf)) {
      throw SparkCoreErrors.barrierStageWithDynamicAllocationError()
    }
  }

  /**
   * Check whether the barrier stage requires more slots (to be able to launch all tasks in the
   * barrier stage together) than the total number of active slots currently. Fail current check
   * if trying to submit a barrier stage that requires more slots than current total number. If
   * the check fails consecutively beyond a configured number for a job, then fail current job
   * submission.
   */
  private def checkBarrierStageWithNumSlots(rdd: RDD[_], rp: ResourceProfile): Unit = {
    if (rdd.isBarrier()) {
      val numPartitions = rdd.getNumPartitions
      val maxNumConcurrentTasks = sc.maxNumConcurrentTasks(rp)
      if (numPartitions > maxNumConcurrentTasks) {
        throw SparkCoreErrors.numPartitionsGreaterThanMaxNumConcurrentTasksError(numPartitions,
          maxNumConcurrentTasks)
      }
    }
  }

  private[scheduler] def mergeResourceProfilesForStage(
      stageResourceProfiles: HashSet[ResourceProfile]): ResourceProfile = {
    logDebug(s"Merging stage rdd profiles: $stageResourceProfiles")
    val resourceProfile = if (stageResourceProfiles.size > 1) {
      if (shouldMergeResourceProfiles) {
        val startResourceProfile = stageResourceProfiles.head
        val mergedProfile = stageResourceProfiles.drop(1)
          .foldLeft(startResourceProfile)((a, b) => mergeResourceProfiles(a, b))
        val defaultProfile = sc.resourceProfileManager.defaultResourceProfile
        if (stageResourceProfiles.exists(_ eq defaultProfile) &&
            defaultProfile.resourcesEqual(mergedProfile)) {
          // The default profile id has special meaning to cluster managers. Preserve it when the
          // actual default was an input and the merge did not add any requirements.
          defaultProfile
        } else {
          // Compare the merged profile with existing ones so we don't add it over and over again
          // if the user runs the same operation multiple times. The merged ResourceProfile could
          // be different from any existing one, in which case it is registered here.
          sc.resourceProfileManager.getOrAddEquivalentProfile(mergedProfile)
        }
      } else {
        throw new IllegalArgumentException("Multiple ResourceProfiles specified in the RDDs for " +
          "this stage, either resolve the conflicting ResourceProfiles yourself or enable " +
          s"${config.RESOURCE_PROFILE_MERGE_CONFLICTS.key} and understand how Spark handles " +
          "the merging them.")
      }
    } else {
      if (stageResourceProfiles.size == 1) {
        stageResourceProfiles.head
      } else {
        sc.resourceProfileManager.defaultResourceProfile
      }
    }
    resourceProfile
  }

  // This is a basic function to merge resource profiles that takes the max
  // value of the profiles. We may want to make this more complex in the future as
  // you may want to sum some resources (like memory).
  private[scheduler] def mergeResourceProfiles(
      r1: ResourceProfile,
      r2: ResourceProfile): ResourceProfile = {
    val mergedExecKeys = r1.executorResources ++ r2.executorResources
    val mergedExecReq = mergedExecKeys.map { case (k, v) =>
        val larger = r1.executorResources.get(k).map( x =>
          if (x.amount > v.amount) x else v).getOrElse(v)
        k -> larger
    }
    val mergedTaskKeys = r1.taskResources ++ r2.taskResources
    val mergedTaskReq = mergedTaskKeys.map { case (k, v) =>
      val larger = r1.taskResources.get(k).map( x =>
        if (x.amount > v.amount) x else v).getOrElse(v)
      k -> larger
    }

    if (mergedExecReq.isEmpty) {
      new TaskResourceProfile(mergedTaskReq)
    } else {
      new ResourceProfile(mergedExecReq, mergedTaskReq)
    }
  }

  /**
   * Create a ResultStage associated with the provided jobId.
   */
  private def createResultStage(
      rdd: RDD[_],
      func: (TaskContext, Iterator[_]) => _,
      partitions: Array[Int],
      jobId: Int,
      callSite: CallSite): ResultStage = {
    val (shuffleDeps, resourceProfiles) = getShuffleDependenciesAndResourceProfiles(rdd)
    val resourceProfile = mergeResourceProfilesForStage(resourceProfiles)
    checkBarrierStage(rdd, resourceProfile, partitions.toSet.size)
    val parents = getOrCreateParentStages(shuffleDeps, jobId)
    val id = nextStageId.getAndIncrement()
    val stage = new ResultStage(id, rdd, func, partitions, parents, jobId,
      callSite, resourceProfile.id)
    stageIdToStage(id) = stage
    updateJobIdStageIdMaps(jobId, stage)
    stage
  }

  /**
   * Get or create the list of parent stages for the given shuffle dependencies. The new
   * Stages will be created with the provided firstJobId.
   */
  private def getOrCreateParentStages(shuffleDeps: HashSet[ShuffleDependency[_, _, _]],
      firstJobId: Int): List[Stage] = {
    shuffleDeps.map { shuffleDep =>
      getOrCreateShuffleMapStage(shuffleDep, firstJobId)
    }.toList
  }

  /**
   * Like [[traverseRDDGraphUntil]], but does not support early termination. For each unvisited RDD,
   * calls `visitor(rdd, enqueue)` where `enqueue` can be called to schedule additional RDDs for
   * traversal.
   */
  private def traverseRDDGraph(rdd: RDD[_])(visitor: (RDD[_], RDD[_] => Unit) => Unit): Unit = {
    traverseRDDGraphUntil(rdd) { (r, enqueue) =>
      visitor(r, enqueue)
      true
    }
  }

  /**
   * Traverses the RDD dependency graph using a manually maintained stack to prevent
   * StackOverflowError caused by recursive traversal. For each unvisited RDD, calls
   * `visitor(rdd, enqueue)` where `enqueue` can be called to schedule additional RDDs for
   * traversal. If `visitor` returns `false`, the traversal stops immediately. Returns `true`
   * if the traversal completed normally, `false` if it was terminated early by the visitor.
   * A supplied visited set lets multiple roots share a search with the same visitor.
   */
  private def traverseRDDGraphUntil(
      rdd: RDD[_],
      visited: HashSet[RDD[_]] = new HashSet[RDD[_]])(
      visitor: (RDD[_], RDD[_] => Unit) => Boolean): Boolean = {
    val waitingForVisit = new ListBuffer[RDD[_]]
    waitingForVisit += rdd
    def enqueue(r: RDD[_]): Unit = waitingForVisit.prepend(r)
    while (waitingForVisit.nonEmpty) {
      val toVisit = waitingForVisit.remove(0)
      if (!visited(toVisit)) {
        visited += toVisit
        if (!visitor(toVisit, enqueue)) {
          return false
        }
      }
    }
    true
  }

  /** Find ancestor shuffle dependencies for which no stage has been registered or planned. */
  private def getMissingAncestorShuffleDependencies(
      rdd: RDD[_],
      isRegistered: Int => Boolean = shuffleIdToMapStage.contains):
      ListBuffer[ShuffleDependency[_, _, _]] = {
    val ancestors = new ListBuffer[ShuffleDependency[_, _, _]]
    traverseRDDGraph(rdd) { (toVisit, enqueue) =>
      val (shuffleDeps, _) = getShuffleDependenciesAndResourceProfiles(toVisit)
      shuffleDeps.foreach { shuffleDep =>
        if (!isRegistered(shuffleDep.shuffleId)) {
          ancestors.prepend(shuffleDep)
          enqueue(shuffleDep.rdd)
        } // Otherwise, the dependency and its ancestors have already been registered or planned.
      }
    }
    ancestors
  }

  /**
   * Returns shuffle dependencies that are immediate parents of the given RDD and the
   * ResourceProfiles associated with the RDDs for this stage.
   *
   * This function will not return more distant ancestors for shuffle dependencies. For example,
   * if C has a shuffle dependency on B which has a shuffle dependency on A:
   *
   * A <-- B <-- C
   *
   * calling this function with rdd C will only return the B <-- C dependency.
   *
   * This function is scheduler-visible for the purpose of unit testing.
   */
  private[scheduler] def getShuffleDependenciesAndResourceProfiles(
      rdd: RDD[_]): (HashSet[ShuffleDependency[_, _, _]], HashSet[ResourceProfile]) = {
    val parents = new HashSet[ShuffleDependency[_, _, _]]
    val resourceProfiles = new HashSet[ResourceProfile]
    traverseRDDGraph(rdd) { (toVisit, enqueue) =>
      Option(toVisit.getResourceProfile()).foreach(resourceProfiles += _)
      toVisit.dependencies.foreach {
        case shuffleDep: ShuffleDependency[_, _, _] =>
          parents += shuffleDep
        case dependency =>
          enqueue(dependency.rdd)
      }
    }
    (parents, resourceProfiles)
  }

  /**
   * Traverses unvisited RDDs in the given RDD's within-stage ancestry and checks whether they all
   * satisfy a given predicate.
   */
  private def traverseParentRDDsWithinStage(
      rdd: RDD[_],
      predicate: RDD[_] => Boolean,
      visited: HashSet[RDD[_]] = new HashSet[RDD[_]]): Boolean = {
    traverseRDDGraphUntil(rdd, visited) { (toVisit, enqueue) =>
      if (!predicate(toVisit)) {
        false
      } else {
        toVisit.dependencies.foreach {
          case _: ShuffleDependency[_, _, _] =>
            // Not within the same stage as the current RDD, do nothing.
          case dependency =>
            enqueue(dependency.rdd)
        }
        true
      }
    }
  }

  private def getMissingParentStages(stage: Stage): List[Stage] = {
    val missing = new HashSet[Stage]
    traverseRDDGraph(stage.rdd) { (rdd, enqueue) =>
      val rddHasUncachedPartitions = try {
        getCacheLocs(rdd).contains(Nil)
      } catch {
        case e: RpcTimeoutException =>
          logWarning(log"Failed to get cache locations for RDD ${MDC(RDD_ID, rdd.id)} due " +
            log"to rpc timeout, assuming not fully cached.", e)
          true
      }
      if (rddHasUncachedPartitions) {
        for (dep <- rdd.dependencies) {
          dep match {
            case shufDep: ShuffleDependency[_, _, _] =>
              val mapStage = getOrCreateShuffleMapStage(shufDep, stage.firstJobId)
              // Mark mapStage as available with shuffle outputs only after shuffle merge is
              // finalized with push based shuffle. If not, subsequent ShuffleMapStage won't
              // read from merged output as the MergeStatuses are not available.
              if (!mapStage.isAvailable || !mapStage.shuffleDep.shuffleMergeFinalized) {
                missing += mapStage
              } else {
                // Forward the nextAttemptId if skipped and visited for the first time.
                // Otherwise, once it gets retried:
                // 1) the stage info fields become skewed, e.g. task count, input bytes, etc.
                // 2) the first attempt starts from 0-idx, it will not be marked as a retry
                mapStage.increaseAttemptIdOnFirstSkip()
              }
            case narrowDep: NarrowDependency[_] =>
              enqueue(narrowDep.rdd)
          }
        }
      }
    }
    missing.toList
  }

  /**
   * Whether the RDD graph rooted at `finalRDD` contains a [[PipelinedShuffleDependency]] anywhere.
   * Walks the RDD dependency graph directly (not the stage graph), so it can be checked before any
   * stages are created -- letting a job be rejected up front without leaving partial scheduler
   * state behind.
   */
  private def rddGraphHasPipelinedDependency(finalRDD: RDD[_]): Boolean = {
    // traverseRDDGraphUntil stops and returns false as soon as the visitor returns false; we use
    // that to short-circuit on the first pipelined dependency found. It returns true if the whole
    // graph was visited without stopping (i.e. none found), so negate the result.
    !traverseRDDGraphUntil(finalRDD) { (rdd, enqueue) =>
      val hasPipelined = rdd.dependencies.exists {
        case _: PipelinedShuffleDependency[_, _, _] => true
        case dep =>
          enqueue(dep.rdd)
          false
      }
      !hasPipelined // keep traversing while none found; stop (return false) when one is found
    }
  }

  /**
   * Shape of the shuffle boundaries in the RDD graph rooted at a job's final RDD, computed
   * before any stage is created (so an unsupported job is rejected
   * fail-fast with no partial scheduler state).
   *
   * The supported shapes are:
   *  - all-regular (`hasPipelined` false, nothing pipelined anywhere);
   *  - all-pipelined (`hasPipelined` true, no regular boundary anywhere);
   *  - MATERIALIZED-PREFIX MIXED: pipelined shuffles in the region reachable from the final RDD
   *    without crossing a regular shuffle, where every regular boundary at the edge of that
   *    region is FULLY MATERIALIZED (all map outputs registered with the MapOutputTracker) and
   *    no pipelined shuffle sits below any regular boundary. The materialized prefix never
   *    re-runs, so the job executes exactly like an all-pipelined job whose leaves read
   *    already-materialized shuffle data; gang admission demand (final stage + suffix producers)
   *    is unchanged. This is the shape adaptive execution produces: prior map-stage jobs
   *    materialize the prefix stages, and the final job runs the pipelined tail.
   *
   * An UNMATERIALIZED regular boundary in a pipelined job stays rejected: its stage would have to
   * run while gang-admitted producers already hold slots (blocked on transport backpressure
   * waiting for consumers), and admission does not account for the prefix's slots -- the prefix
   * could be starved and deadlock the group. Sequencing the prefix before the gang is future
   * work. A pipelined shuffle BELOW a regular boundary is also rejected: it is not part of the
   * suffix group, and (if the boundary were unmaterialized) would have to run under a regime the
   * group machinery does not cover.
   */
  private[scheduler] case class JobShuffleShape(
      hasPipelined: Boolean,
      hasUnmaterializedRegularBoundary: Boolean,
      hasPipelinedBelowRegular: Boolean) {
    /** Mixed in a way the scheduler does not support (see class doc). */
    def isUnsupportedMix: Boolean =
      hasPipelinedBelowRegular || (hasPipelined && hasUnmaterializedRegularBoundary)
  }

  /**
   * Which KINDS of shuffle boundary the RDD graph rooted at `finalRDD` contains: any
   * [[PipelinedShuffleDependency]], and any regular (non-pipelined) `ShuffleDependency`. Narrow
   * dependencies are not boundaries and are ignored. Walks the RDD graph directly (before any stage
   * exists) over the shared `traverseRDDGraph`, whose visited set is keyed on the RDD alone -- so
   * this pass allocates nothing per visit.
   *
   * This is the cheap pre-pass for [[classifyJobShuffleShape]]: a job with only one kind cannot be
   * an unsupported mix, so the precise (and more expensive) below-regular analysis is only needed
   * when both kinds are present.
   */
  private[scheduler] def classifyJobShuffleKinds(finalRDD: RDD[_]): (Boolean, Boolean) = {
    var hasPipelined = false
    var hasRegular = false
    traverseRDDGraph(finalRDD) { (rdd, enqueue) =>
      rdd.dependencies.foreach { dep =>
        dep match {
          case _: PipelinedShuffleDependency[_, _, _] => hasPipelined = true
          case _: ShuffleDependency[_, _, _] => hasRegular = true
          case _ => // narrow dependency: not a boundary
        }
        // Descend through every edge (shuffle and narrow) so a pipelined boundary behind a regular
        // one -- or vice versa -- anywhere in the graph is still detected. traverseRDDGraph dedups.
        enqueue(dep.rdd)
      }
    }
    (hasPipelined, hasRegular)
  }

  /** Classify `finalRDD`'s shuffle graph; see [[JobShuffleShape]] for the shape semantics. */
  private[scheduler] def classifyJobShuffleShape(finalRDD: RDD[_]): JobShuffleShape = {
    // Cheap pre-pass first: which KINDS of boundary the graph has, over the shared
    // `traverseRDDGraph` (a HashSet[RDD] visited set, no per-visit allocation). Only a job with
    // BOTH kinds can be an unsupported mix, and only then are the two below-regular facts
    // meaningful:
    //   - all-regular  (no pipelined dep)  => nothing can be pipelined-below-regular;
    //   - all-pipelined (no regular dep)   => no regular boundary to be below, or to materialize.
    // So every job that is not mixed -- which is EVERY job on a deployment that never enables the
    // feature -- costs exactly what it costs without this feature, instead of paying for the
    // (RDD, Boolean)-keyed two-context walk and the boundary map below.
    val (hasPipelinedKind, hasRegularKind) = classifyJobShuffleKinds(finalRDD)
    if (!hasPipelinedKind || !hasRegularKind) {
      return JobShuffleShape(
        hasPipelined = hasPipelinedKind,
        hasUnmaterializedRegularBoundary = false,
        hasPipelinedBelowRegular = false)
    }
    var hasPipelined = false
    var pipelinedBelow = false
    // Frontier regular shuffle boundaries: those reachable from the final RDD WITHOUT crossing
    // another regular boundary, deduped by shuffle ID. Only these matter for the materialization
    // check (a regular boundary below another one is never a runnable suffix member).
    val regularBoundaries = new HashMap[Int, ShuffleDependency[_, _, _]]

    // ONE walk, carrying `belowRegular` (true once the path from the final RDD has crossed a
    // regular boundary), computes hasPipelined and pipelinedBelow together -- replacing the old
    // per-boundary rddGraphHasPipelinedDependency re-walks (O(K x graph) on shared ancestors).
    // A node reachable BOTH above and below a regular boundary must be explored in BOTH contexts:
    // a pipelined dep under it counts as pipelinedBelow on the below path but not on the above
    // path. So the visited set is keyed on (RDD, belowRegular), NOT on the RDD alone -- keying on
    // the RDD alone would let the first-reached context win and drop the other, missing a
    // pipelined-below-regular dep (a wrongly-accepted job). A node is thus visited at most twice,
    // keeping the cost O(graph) rather than O(K x graph). hasPipelined is set only above a regular
    // boundary, matching the old walk (which stopped at boundaries): a below-boundary pipelined
    // dep is the pipelinedBelow reject case, never a runnable group member.
    val visited = new HashSet[(RDD[_], Boolean)]
    val stack = new ListBuffer[(RDD[_], Boolean)]
    stack += ((finalRDD, false))
    while (stack.nonEmpty) {
      val entry = stack.remove(0)
      val rdd = entry._1
      val belowRegular = entry._2
      if (visited.add(entry)) {
        rdd.dependencies.foreach {
          case pd: PipelinedShuffleDependency[_, _, _] =>
            if (belowRegular) pipelinedBelow = true else hasPipelined = true
            stack.prepend((pd.rdd, belowRegular))
          case sd: ShuffleDependency[_, _, _] =>
            // A frontier boundary only when not already below one; descend with belowRegular set.
            if (!belowRegular) regularBoundaries.getOrElseUpdate(sd.shuffleId, sd)
            stack.prepend((sd.rdd, true))
          case narrowDep =>
            stack.prepend((narrowDep.rdd, belowRegular))
        }
      }
    }

    // The materialization check only matters for a pipelined job: `isUnsupportedMix` consumes
    // `hasUnmaterializedRegularBoundary` only when `hasPipelined` is true (a pipelined shuffle
    // below an unmaterialized regular boundary is the rejected shape). A job with no pipelined
    // dependency -- every job on a feature-off deployment -- would otherwise pay K
    // getNumAvailableOutputs lookups (a read-locked shuffleStatuses count) for a value never read,
    // on the single-threaded event loop. So skip the loop entirely unless the walk saw a pipelined
    // dependency; a non-pipelined job reports hasUnmaterialized = false (unused).
    var hasUnmaterialized = false
    if (hasPipelined) {
      regularBoundaries.values.foreach { sd =>
        // Materialized means every MAP partition has a registered output: the tracker counts map
        // outputs, so compare against the producer RDD's partition count (matching how
        // ShuffleMapStage.isAvailable derives completeness), not the reducer-side partitioner.
        // This is a point-in-time check at job submission. If a materialized prefix's output were
        // LOST after this classification but before the pipelined suffix finished (executor loss),
        // the prefix would need to re-run while the gang holds all slots -- the very deadlock this
        // shape check forbids. That is still safe here: in single-executor local mode executor
        // loss does not occur in normal operation, and in any deployment a FetchFailed on a
        // pipelined group member routes through handleTaskCompletion to a WHOLE-GROUP abort
        // (freeing the gang's slots), never a lone-stage resubmit into held slots. A caller that
        // retries must rematerialize lost prefixes or rerun with ordinary shuffles.
        if (mapOutputTracker.getNumAvailableOutputs(sd.shuffleId) != sd.rdd.partitions.length) {
          hasUnmaterialized = true
        }
      }
    }
    JobShuffleShape(hasPipelined, hasUnmaterialized, pipelinedBelow)
  }

  /**
   * Classify a job's shuffle shape, or fail it via `listener` if it uses a pipelined shuffle with
   * an incompatible cluster feature. Checked before any stage is created, so a rejection leaves
   * no partial scheduler state. The map-stage-job path rejects pipelined dependencies outright.
   *
   * Rejected combinations:
   *  - Speculation: a speculative copy of a producer would race a consumer already reading the
   *    producer's partial output, with no commit barrier protecting the read.
   *  - Dynamic allocation: a pipelined group is gang-scheduled (all member stages must run at
   *    once), and the free-slot admission check measures currently-active executors. Under dynamic
   *    allocation a job can start before any executor has spun up, so the group would be failed
   *    with CONCURRENT_SCHEDULER_INSUFFICIENT_SLOT against a transient 0-slot snapshot even though
   *    the cluster would soon have capacity. Barrier scheduling forbids the same combination
   *    (checkBarrierStageWithDynamicAllocation); pipelined groups do likewise.
   *
   * @return the shuffle shape, or None if the job was rejected for an incompatible feature
   */
  private def classifyJobShuffleShapeAndCheckFeatures(
      jobId: Int,
      finalRDD: RDD[_],
      listener: JobListener): Option[JobShuffleShape] = {
    val speculationOn = sc.conf.get(config.SPECULATION_ENABLED)
    val dynAllocOn = Utils.isDynamicAllocationEnabled(sc.conf)
    if ((speculationOn || dynAllocOn) && rddGraphHasPipelinedDependency(finalRDD)) {
      if (speculationOn) {
        logWarning(log"Rejecting job ${MDC(JOB_ID, jobId)}: speculation is incompatible with " +
          log"pipelined shuffle dependencies")
        listener.jobFailed(new SparkException(
          "Speculative execution is not supported for a job that uses a pipelined shuffle " +
            s"dependency. Disable ${config.SPECULATION_ENABLED.key} for such jobs."))
        return None
      }
      // dynAllocOn
      logWarning(log"Rejecting job ${MDC(JOB_ID, jobId)}: dynamic allocation is incompatible " +
        log"with pipelined shuffle dependencies")
      listener.jobFailed(new SparkException(
        "Dynamic allocation is not supported for a job that uses a pipelined shuffle dependency: " +
          "a pipelined stage group must be co-scheduled against a known cluster size. Disable " +
          s"${config.DYN_ALLOCATION_ENABLED.key} for such jobs."))
      return None
    }
    if (speculationOn || dynAllocOn) {
      // The negative feature check already proved there is no pipelined dependency anywhere.
      // Reuse that result instead of walking the graph again to classify its shuffle shape.
      Some(JobShuffleShape(
        hasPipelined = false,
        hasUnmaterializedRegularBoundary = false,
        hasPipelinedBelowRegular = false))
    } else {
      Some(classifyJobShuffleShape(finalRDD))
    }
  }

  /**
   * Reject unsupported producer, ownership, and group-level idioms for a pipelined result job.
   * Checked against the RDD graph before any stage is created, so a rejection fails the job
   * up front (via handleJobSubmitted's
   * listener.jobFailed) without leaving partial scheduler state behind, exactly like the
   * speculation check.
   *
   * Call only for a job that has a pipelined dependency (handleJobSubmitted gates on
   * hasPipelined): the resource-profile check below is not keyed on a pipelined dependency, so on a
   * regular job it would reject an ordinary RDD.withResources(...) use. Enforces:
   *  - Fan-out: a pipelined producer feeding more than one consumer. 1:N is a supported model not
   *    yet built (it needs multicast to N live readers), so it is rejected for now. A
   *    PipelinedShuffleDependency's producer is `dep.rdd`; a "consumer" is any RDD that lists that
   *    dependency. More than one distinct consumer RDD for the same pipelined shuffle is fan-out.
   *  - Repeated reads: a single consumer RDD can still read a transient shuffle partition more
   *    than once, for example through C.zipPartitions(C). Follow narrow partition dependencies
   *    from each stage root, preserving multiplicity, and reject repeated reads before scheduling.
   *    Shuffle boundaries start independent producer stages, rather than propagating consumer
   *    multiplicity into shared, materialized ancestry.
   *  - Reliable RDD checkpoint in a group member's within-stage chain (producer OR consumer side):
   *    a reliable `checkpoint()` writes a durable, lineage-truncated snapshot, which both
   *    reintroduces cross-time reuse of a transient edge and requires a post-success recompute
   *    of the member's transient input -- for a consumer, that input is the vanished pipelined
   *    shuffle. Checked here (not at stage creation) so a reject leaves no partial stage state, and
   *    so BOTH the producer chain (rooted at pd.rdd) and each consumer chain (rooted at a consuming
   *    RDD) are covered from the whole-graph view.
   *  - A non-default resource profile on any member. The gang slot check compares one demand
   *    against one profile's capacity and measures it against the default profile, so the whole
   *    group is required to run on the default profile; any member with an explicit non-default
   *    profile is rejected. Per-profile accounting is a follow-up.
   *
   * (The remaining group-level case -- a regular shuffle internal to a group -- is a structural
   * invariant that does not arise for the prefix -> pipelined-group -> suffix shapes targeted here:
   * groups are split at regular-shuffle boundaries. The producer-side idioms -- barrier, DRA,
   * indeterminate, checksum, push-merge -- and existing-stage ownership are checked after these
   * group-level restrictions, without registering any stages.)
   *
   * @throws PipelinedShuffleUnsupportedException for an unsupported pipelined idiom
   * @throws SparkException for cross-job reuse or an invalid barrier stage
   */
  private def checkPipelinedJobSupported(
      finalRDD: RDD[_], partitions: Array[Int], jobId: Int): Unit = {
    // Walk the whole RDD graph once, collecting for each pipelined shuffleId the distinct consumer
    // RDDs that read it (for the fan-out check), the producer RDDs that write it (roots of producer
    // member stages), and every reliably-checkpointed RDD (to locate ones inside a member stage).
    val consumersByShuffleId = new HashMap[Int, HashSet[Int]]
    val producerRoots = new HashSet[RDD[_]]           // RDDs that WRITE a pipelined shuffle
    val shuffleRoots = new HashMap[Int, RDD[_]]       // one execution root per shuffle stage
    val consumerRDDs = new HashSet[RDD[_]]            // RDDs that READ a pipelined shuffle
    val narrowChildren = new HashMap[RDD[_], ListBuffer[RDD[_]]]
    val reliablyCheckpointed = new HashSet[RDD[_]]     // RDDs with a reliable checkpoint pending
    traverseRDDGraph(finalRDD) { (rdd, enqueue) =>
      if (rdd.checkpointData.exists(_.isInstanceOf[ReliableRDDCheckpointData[_]])) {
        reliablyCheckpointed += rdd
      }
      rdd.dependencies.foreach {
        case pd: PipelinedShuffleDependency[_, _, _] =>
          consumersByShuffleId.getOrElseUpdate(pd.shuffleId, new HashSet[Int]) += rdd.id
          producerRoots += pd.rdd
          shuffleRoots.getOrElseUpdate(pd.shuffleId, pd.rdd)
          consumerRDDs += rdd
          enqueue(pd.rdd)
        case sd: ShuffleDependency[_, _, _] =>
          shuffleRoots.getOrElseUpdate(sd.shuffleId, sd.rdd)
          enqueue(sd.rdd)
        case nd: NarrowDependency[_] =>
          val parent = nd.rdd
          narrowChildren.getOrElseUpdate(parent, new ListBuffer[RDD[_]]) += rdd
          enqueue(parent)
        case dep =>
          enqueue(dep.rdd)
      }
    }
    if (consumersByShuffleId.values.exists(_.size > 1)) {
      throw pipelinedUnsupportedError(
        "a pipelined producer with more than one consumer (fan-out / branching)")
    }
    // Resource profile. The gang slot check compares one demand against one profile's capacity
    // (maxNumConcurrentTasks is defined per profile) and measures it against the DEFAULT profile,
    // so the whole group is required to run on the default profile and fails fast otherwise;
    // per-profile accounting is a follow-up. Reject if ANY member carries an explicit non-default
    // profile -- that both spans profiles (against the default the other members use) and would be
    // admitted against the wrong (default) capacity pool. This is a real check, not just a
    // documented assumption: nothing else enforces it.
    //
    // Check only the members' within-stage chains, rooted at the result stage and at each
    // pipelined producer, the only stages this job runs. A materialized regular prefix (see
    // JobShuffleShape) never runs, so its profile is not a member's. An RDD's EFFECTIVE profile is
    // its explicit one, or the default when unset.
    val usesDefaultProfile = (r: RDD[_]) => {
      val rp = r.getResourceProfile()
      rp == null || rp.id == ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID
    }
    val memberVisited = new HashSet[RDD[_]]
    val hasNonDefaultResourceProfile = (Iterator.single(finalRDD) ++ producerRoots).exists {
      root => !traverseParentRDDsWithinStage(root, usesDefaultProfile, memberVisited)
    }
    if (hasNonDefaultResourceProfile) {
      throw pipelinedUnsupportedError(
        "a pipelined group member with a non-default resource profile (the whole group must run " +
          "on the default profile)")
    }
    // Reject a reliable checkpoint anywhere in a pipelined-group MEMBER's within-stage chain.
    // Keyed on checkpointData being ReliableRDDCheckpointData, not isCheckpointed, since the
    // write has not happened yet. Persistence is checked separately before gang admission.
    // A reliably-checkpointed RDD `cp` is inside a member stage iff:
    //  - PRODUCER side: cp is within some producer root's own within-stage chain (walk parents from
    //    the producer root, stopping at shuffle boundaries), OR
    //  - CONSUMER side: cp's OWN within-stage chain reads a pipelined shuffle (walk parents from
    //    cp, stopping at shuffle boundaries, and check whether any stopped-at boundary is
    //    pipelined).
    // Rooting the consumer check at each checkpointed RDD (rather than at the PSD-reading RDD) is
    // what makes it cover a checkpoint anywhere DOWNSTREAM in the consumer stage, not just on the
    // reading RDD itself.
    val offending = reliablyCheckpointed.nonEmpty && {
      // Shared ancestry is visited once per search, not once per root. The two searches need
      // separate visited sets because they have different predicates, even when roots overlap.
      val consumerVisited = new HashSet[RDD[_]]
      val producerVisited = new HashSet[RDD[_]]
      reliablyCheckpointed.exists(rdd => rddChainReadsPipelinedShuffle(rdd, consumerVisited)) ||
        producerRoots.exists { root =>
          !traverseParentRDDsWithinStage(
            root, (r: RDD[_]) => !reliablyCheckpointed.contains(r), producerVisited)
        }
    }
    if (offending) {
      throw pipelinedUnsupportedError(
        "a reliable RDD checkpoint in a pipelined-group member's within-stage chain")
    }
    checkPipelinedShuffleRepeatedReads(
      finalRDD, partitions, shuffleRoots.values, consumerRDDs, narrowChildren)
    checkPipelinedStageCreation(finalRDD, partitions, jobId)
  }

  /** Reject persistence that could bypass a native pipelined shuffle reader. */
  private def checkPipelinedCacheSupported(finalRDD: RDD[_]): Unit = {
    // Cache locations cannot establish a stable cut: eviction can revive an upstream producer,
    // and a partial cache hit skips a reader whose producer still needs its termination ACK.
    // Check storage intent instead, including pending local checkpoints and narrow descendants.
    val searched = new HashSet[RDD[_]]
    traverseRDDGraph(finalRDD) { (rdd, enqueue) =>
      if ((rdd.getStorageLevel != StorageLevel.NONE || rdd.isLocallyCheckpointed) &&
          rddChainReadsPipelinedShuffle(rdd, searched)) {
        val recovery =
          if (rdd.checkpointData.exists(_.isInstanceOf[ReliableRDDCheckpointData[_]])) {
            "this RDD has a pending reliable checkpoint; rebuild it without checkpoint() and " +
              "persistence before submitting the job"
          } else if (rdd.isLocallyCheckpointed) {
            "this RDD has a pending local checkpoint, which unpersist() does not clear; " +
              "rebuild it without localCheckpoint() and persistence before submitting the job"
          } else {
            "unpersist this RDD before submitting the job"
          }
        throw pipelinedUnsupportedError(
          s"cache/persist/localCheckpoint on RDD $rdd in a pipelined consumer's " +
            s"within-stage chain ($recovery; " +
            "persist only RDDs that do not read a pipelined shuffle within their stage)")
      }
      rdd.dependencies.foreach {
        case pd: PipelinedShuffleDependency[_, _, _] => enqueue(pd.rdd)
        case _: ShuffleDependency[_, _, _] =>
          // Shape validation excludes pipelined readers below a regular boundary.
        case dep => enqueue(dep.rdd)
      }
    }
  }

  /**
   * Count potential reads of each transient shuffle partition through narrow dependencies. Only
   * RDDs downstream of a pipelined reader are relevant; a materialized prefix is not expanded.
   * Each (RDD, partition) is propagated at most twice, since two reads already violate the
   * single-reader contract. Work is linear in the reachable partition-dependency graph, without
   * enumerating paths through shared ancestry. This runs only for native pipelined jobs.
   * Consumer persistence is rejected separately by checkPipelinedCacheSupported.
   */
  private def checkPipelinedShuffleRepeatedReads(
      finalRDD: RDD[_],
      partitions: Array[Int],
      shuffleRoots: Iterable[RDD[_]],
      consumerRDDs: Iterable[RDD[_]],
      narrowChildren: HashMap[RDD[_], ListBuffer[RDD[_]]]): Unit = {
    val relevantRDDs = new HashSet[RDD[_]]
    val descendants = new ListBuffer[RDD[_]]
    descendants ++= consumerRDDs
    while (descendants.nonEmpty) {
      val rdd = descendants.remove(0)
      if (relevantRDDs.add(rdd)) {
        narrowChildren.get(rdd).foreach(descendants ++= _)
      }
    }

    val counts = new HashMap[(RDD[_], Int), Int]
    val pending = new ListBuffer[(RDD[_], Int)]
    // A known mapping identifies a reduce partition; an unknown one identifies a reader-RDD
    // partition. The distinct-consumer check above ensures there is only one such RDD per shuffle.
    val reads = new HashSet[(Int, Option[Int], Int)]
    def enqueue(rdd: RDD[_], partition: Int): Unit = {
      if (relevantRDDs.contains(rdd)) {
        val key: (RDD[_], Int) = (rdd, partition)
        val count = counts.getOrElse(key, 0)
        if (count < 2) {
          counts(key) = count + 1
          pending += key
        }
      }
    }
    partitions.foreach(enqueue(finalRDD, _))
    shuffleRoots.foreach { rdd =>
      if (relevantRDDs.contains(rdd)) {
        rdd.partitions.foreach(partition => enqueue(rdd, partition.index))
      }
    }
    while (pending.nonEmpty) {
      val entry = pending.remove(0)
      val rdd = entry._1
      val partition = entry._2
      rdd.dependencies.foreach {
        case pd: PipelinedShuffleDependency[_, _, _] =>
          val reducePartition = rdd match {
            case mapping: ShuffleReducePartitionMapping => mapping.reducePartitionIndex(partition)
            case _ => None
          }
          val readerPartition = if (reducePartition.isDefined) -1 else partition
          if (!reads.add((pd.shuffleId, reducePartition, readerPartition))) {
            throw pipelinedUnsupportedError(
              "a pipelined producer with more than one consumer invocation for transient " +
                s"shuffle ${pd.shuffleId} partition ${reducePartition.getOrElse(partition)} " +
                "(repeated consumption)")
          }
        case nd: NarrowDependency[_] =>
          nd.getParents(partition).foreach(enqueue(nd.rdd, _))
        case _ => // Each shuffle producer is seeded once, independently of its consumer paths.
      }
    }
  }

  /** Validate the stages a pipelined result job would create, without registering them. */
  private def checkPipelinedStageCreation(
      finalRDD: RDD[_], partitions: Array[Int], jobId: Int): Unit = {
    val checkedShuffleIds = new HashSet[Int]
    val pending = new ListBuffer[() => Unit]
    // RDDs a determinism warm-up has visited, each evaluated by the time it returns (a throw
    // aborts the whole preflight). A later warm-up of a stage sharing lineage stops at them.
    val warmedRDDs = new HashSet[RDD[_]]

    def isRegistered(shuffleId: Int): Boolean =
      checkedShuffleIds.contains(shuffleId) || shuffleIdToMapStage.contains(shuffleId)

    def checkStage(rdd: RDD[_], numTasks: => Int): HashSet[ShuffleDependency[_, _, _]] = {
      val (parents, profiles) = getShuffleDependenciesAndResourceProfiles(rdd)
      val profile = mergeResourceProfilesForStage(profiles)
      checkBarrierStage(rdd, profile, numTasks)
      parents
    }

    def enqueueParents(parents: HashSet[ShuffleDependency[_, _, _]]): Unit = {
      parents.toSeq.reverseIterator.foreach { dep =>
        pending.prepend(() => checkShuffle(dep))
      }
    }

    // Evaluate lazy determinism within one stage, parents first, without recursion. Shuffle
    // parents are skipped: a registered parent stage was warmed by its StageInfo, and a new
    // one by its own callback, which runs before this one.
    def warmOutputDeterministicLevels(root: RDD[_]): Unit = {
      // Entries are (rdd, parentsWarm): an RDD is evaluated the second time it is popped.
      val stack = new ListBuffer[(RDD[_], Boolean)]
      stack.prepend((root, false))
      while (stack.nonEmpty) {
        val entry = stack.remove(0)
        val rdd = entry._1
        val parentsWarm = entry._2
        if (parentsWarm) {
          rdd.outputDeterministicLevel
        } else if (warmedRDDs.add(rdd)) {
          stack.prepend((rdd, true))
          rdd.dependencies.foreach {
            case _: ShuffleDependency[_, _, _] =>
            case other => stack.prepend((other.rdd, false))
          }
        }
      }
    }

    def checkNewStage(dep: ShuffleDependency[_, _, _]): Unit = {
      val parents = checkStage(dep.rdd, dep.rdd.getNumPartitions)
      checkPipelinedProducerSupported(dep)
      outputTrackerMaster(dep)
      pending.prepend(() => {
        // Warm the determinism of this stage's RDDs, parents first, so neither this warm-up nor
        // a later pipelined producer check recurses through a cold materialized prefix. This must
        // happen after the parents have been checked, which leaves every shuffle parent warm.
        warmOutputDeterministicLevels(dep.rdd)
        checkedShuffleIds += dep.shuffleId
        ()
      })
      enqueueParents(parents)
    }

    def checkShuffle(dep: ShuffleDependency[_, _, _]): Unit = {
      if (!checkedShuffleIds.contains(dep.shuffleId)) {
        shuffleIdToMapStage.get(dep.shuffleId) match {
          case Some(stage) =>
            checkPipelinedShuffleOwnership(dep, stage, jobId)
          case None =>
            pending.prepend(() => checkNewStage(dep))
            val ancestors = getMissingAncestorShuffleDependencies(dep.rdd, isRegistered)
            ancestors.reverseIterator.foreach { ancestor =>
              pending.prepend(() => {
                if (!isRegistered(ancestor.shuffleId)) {
                  checkNewStage(ancestor)
                }
              })
            }
        }
      }
    }

    // Preserve construction order: result barrier checks first, cached-stage ownership at the
    // lookup frontier, then missing ancestors before descendants. In particular, checking a
    // descendant's lazy determinism first could recursively evaluate an unwarmed shuffle chain.
    // The explicit worklist also avoids recursive validation of shared shuffle ancestors.
    enqueueParents(checkStage(finalRDD, partitions.toSet.size))
    while (pending.nonEmpty) {
      pending.remove(0)()
    }
  }

  /** Whether an unvisited RDD in `rdd`'s within-stage ancestry reads a pipelined shuffle. */
  private def rddChainReadsPipelinedShuffle(
      rdd: RDD[_], visited: HashSet[RDD[_]] = new HashSet[RDD[_]]): Boolean = {
    !traverseRDDGraphUntil(rdd, visited) { (r, enqueue) =>
      val readsPipelined = r.dependencies.exists {
        case _: PipelinedShuffleDependency[_, _, _] => true
        case _: ShuffleDependency[_, _, _] => false // regular boundary: not within this stage
        case narrowDep =>
          enqueue(narrowDep.rdd)
          false
      }
      !readsPipelined
    }
  }

  /** Invoke `.partitions` on the given RDD and all of its ancestors  */
  private def eagerlyComputePartitionsForRddAndAncestors(rdd: RDD[_]): Unit = {
    val startTime = System.nanoTime
    traverseRDDGraph(rdd) { (toVisit, enqueue) =>
      // Eagerly compute:
      toVisit.partitions
      for (dep <- toVisit.dependencies) {
        enqueue(dep.rdd)
      }
    }
    logDebug("eagerlyComputePartitionsForRddAndAncestors for RDD %d took %f seconds"
      .format(rdd.id, (System.nanoTime - startTime) / 1e9))
  }

  /**
   * Registers the given jobId among the jobs that need the given stage and
   * all of that stage's ancestors.
   */
  private def updateJobIdStageIdMaps(jobId: Int, stage: Stage): Unit = {
    @tailrec
    def updateJobIdStageIdMapsList(stages: List[Stage]): Unit = {
      if (stages.nonEmpty) {
        val s = stages.head
        s.jobIds += jobId
        jobIdToStageIds.getOrElseUpdate(jobId, new HashSet[Int]()) += s.id
        val parentsWithoutThisJobId = s.parents.filter { ! _.jobIds.contains(jobId) }
        updateJobIdStageIdMapsList(parentsWithoutThisJobId ++ stages.tail)
      }
    }
    updateJobIdStageIdMapsList(List(stage))
  }

  /**
   * Removes the given job from every stage registered for it, unregistering each stage that no
   * other job needs. Unlike [[cleanupStateForJobAndIndependentStages]] this does not require an
   * `ActiveJob`: stage creation may register ancestor stages before a barrier slot check throws
   * (see SPARK-58887), and a job cancelled while deferred for the retry must still drop those
   * registrations.
   */
  private def cleanupStagesForJob(jobId: Int): Unit = {
    val registeredStages = jobIdToStageIds.get(jobId)
    if (registeredStages.isEmpty || registeredStages.get.isEmpty) {
      logError(log"No stages registered for job ${MDC(JOB_ID, jobId)}")
    } else {
      stageIdToStage.filter {
        case (stageId, _) => registeredStages.get.contains(stageId)
      }.foreach {
        case (stageId, stage) =>
          val jobSet = stage.jobIds
          if (!jobSet.contains(jobId)) {
            // scalastyle:off line.size.limit
            logError(log"Job ${MDC(JOB_ID, jobId)} not registered for stage ${MDC(STAGE_ID, stageId)} even though that stage was registered for the job")
            // scalastyle:on
          } else {
            def removeStage(stageId: Int): Unit = {
              // data structures based on Stage
              for (stage <- stageIdToStage.get(stageId)) {
                if (runningStages.contains(stage)) {
                  logDebug("Removing running stage %d".format(stageId))
                  runningStages -= stage
                }
                for ((k, v) <- shuffleIdToMapStage.find(_._2 == stage)) {
                  shuffleIdToMapStage.remove(k)
                  // Retire this shuffle's reliable-loss fences.
                  reliableShuffleFileLostEpoch.filterInPlace { case ((_, id), _) => id != k }
                }
                if (waitingStages.contains(stage)) {
                  logDebug("Removing stage %d from waiting set.".format(stageId))
                  waitingStages -= stage
                }
                if (failedStages.contains(stage)) {
                  logDebug("Removing stage %d from failed set.".format(stageId))
                  failedStages -= stage
                }
                // Backstop for stages skipped by cancellation (e.g. a producer in resubmit limbo).
                // Terminal stages normally drain notifications before their StageCompleted event.
                discardPipelinedTaskCompletions(stage)
                dependentStageMap.values.foreach(_.parents -= stage)
                if (isPipelinedGroupMember(stage)) {
                  taskScheduler match {
                    case impl: TaskSchedulerImpl => impl.clearPipelinedStageExecutorLoss(stageId)
                    case _ =>
                  }
                }
              }
              // data structures based on StageId
              stageIdToStage -= stageId
              logDebug("After removal of stage %d, remaining stages = %d"
                .format(stageId, stageIdToStage.size))
            }

            jobSet -= jobId
            if (jobSet.isEmpty) { // no other job needs this stage
              removeStage(stageId)
            }
          }
      }
    }
    jobIdToStageIds -= jobId
  }

  /**
   * Removes state for job and any stages that are not needed by any other job.  Does not
   * handle cancelling tasks or notifying the SparkListener about finished jobs/stages/tasks.
   *
   * @param job The job whose state to cleanup.
   */
  private def cleanupStateForJobAndIndependentStages(job: ActiveJob): Unit = {
    if (job.hasPipelinedDependency && pipelinedManagerWantsLiveReduceHints) {
      sc.env.pipelinedShuffleManager.endRun(job.jobId)
    }
    cleanupStagesForJob(job.jobId)
    jobIdToActiveJob -= job.jobId
    activeJobs -= job
    job.finalStage match {
      case r: ResultStage => r.removeActiveJob()
      case m: ShuffleMapStage => m.removeActiveJob(job)
    }
  }

  /**
   * Submit an action job to the scheduler.
   *
   * @param rdd target RDD to run tasks on
   * @param func a function to run on each partition of the RDD
   * @param partitions set of partitions to run on; some jobs may not want to compute on all
   *   partitions of the target RDD, e.g. for operations like first()
   * @param callSite where in the user program this job was called
   * @param resultHandler callback to pass each result to
   * @param properties scheduler properties to attach to this job, e.g. fair scheduler pool name
   *
   * @return a JobWaiter object that can be used to block until the job finishes executing
   *         or can be used to cancel the job.
   *
   * @throws IllegalArgumentException when partitions ids are illegal
   */
  def submitJob[T, U](
      rdd: RDD[T],
      func: (TaskContext, Iterator[T]) => U,
      partitions: Seq[Int],
      callSite: CallSite,
      resultHandler: (Int, U) => Unit,
      properties: Properties): JobWaiter[U] = {
    // Check to make sure we are not launching a task on a partition that does not exist.
    val maxPartitions = rdd.partitions.length
    partitions.find(p => p >= maxPartitions || p < 0).foreach { p =>
      throw new IllegalArgumentException(
        "Attempting to access a non-existent partition: " + p + ". " +
          "Total number of partitions: " + maxPartitions)
    }

    // SPARK-23626: `RDD.getPartitions()` can be slow, so we eagerly compute
    // `.partitions` on every RDD in the DAG to ensure that `getPartitions()`
    // is evaluated outside of the DAGScheduler's single-threaded event loop:
    eagerlyComputePartitionsForRddAndAncestors(rdd)

    val jobId = nextJobId.getAndIncrement()
    if (partitions.isEmpty) {
      val clonedProperties = Utils.cloneProperties(properties)
      if (sc.getLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION) == null) {
        clonedProperties.setProperty(SparkContext.SPARK_JOB_DESCRIPTION, callSite.shortForm)
      }
      val time = clock.getTimeMillis()
      listenerBus.post(
        SparkListenerJobStart(jobId, time, Seq.empty, clonedProperties))
      listenerBus.post(
        SparkListenerJobEnd(jobId, time, JobSucceeded))
      // Return immediately if the job is running 0 tasks
      return new JobWaiter[U](this, jobId, 0, resultHandler)
    }

    assert(partitions.nonEmpty)
    val func2 = func.asInstanceOf[(TaskContext, Iterator[_]) => _]
    val waiter = new JobWaiter[U](this, jobId, partitions.size, resultHandler)
    eventProcessLoop.post(JobSubmitted(
      jobId, rdd, func2, partitions.toArray, callSite, waiter,
      JobArtifactSet.getActiveOrDefault(sc),
      Utils.cloneProperties(properties)))
    waiter
  }

  /**
   * Run an action job on the given RDD and pass all the results to the resultHandler function as
   * they arrive.
   *
   * @param rdd target RDD to run tasks on
   * @param func a function to run on each partition of the RDD
   * @param partitions set of partitions to run on; some jobs may not want to compute on all
   *   partitions of the target RDD, e.g. for operations like first()
   * @param callSite where in the user program this job was called
   * @param resultHandler callback to pass each result to
   * @param properties scheduler properties to attach to this job, e.g. fair scheduler pool name
   *
   * @note Throws `Exception` when the job fails
   */
  def runJob[T, U](
      rdd: RDD[T],
      func: (TaskContext, Iterator[T]) => U,
      partitions: Seq[Int],
      callSite: CallSite,
      resultHandler: (Int, U) => Unit,
      properties: Properties): Unit = {
    val start = System.nanoTime
    val waiter = submitJob(rdd, func, partitions, callSite, resultHandler, properties)
    ThreadUtils.awaitReady(waiter.completionFuture, Duration.Inf)
    waiter.completionFuture.value.get match {
      case scala.util.Success(_) =>
        logInfo(log"Job ${MDC(LogKeys.JOB_ID, waiter.jobId)} finished: " +
          log"${MDC(LogKeys.CALL_SITE_SHORT_FORM, callSite.shortForm)}, took " +
          log"${MDC(LogKeys.TIME, (System.nanoTime - start) / 1e6)} ms")
      case scala.util.Failure(exception) =>
        logInfo(log"Job ${MDC(LogKeys.JOB_ID, waiter.jobId)} failed: " +
          log"${MDC(LogKeys.CALL_SITE_SHORT_FORM, callSite.shortForm)}, took " +
          log"${MDC(LogKeys.TIME, (System.nanoTime - start) / 1e6)} ms")
        // SPARK-8644: Include user stack trace in exceptions coming from DAGScheduler.
        val callerStackTrace = Thread.currentThread().getStackTrace.tail
        exception.setStackTrace(exception.getStackTrace ++ callerStackTrace)
        throw exception
    }
  }

  /**
   * Run an approximate job on the given RDD and pass all the results to an ApproximateEvaluator
   * as they arrive. Returns a partial result object from the evaluator.
   *
   * @param rdd target RDD to run tasks on
   * @param func a function to run on each partition of the RDD
   * @param evaluator `ApproximateEvaluator` to receive the partial results
   * @param callSite where in the user program this job was called
   * @param timeout maximum time to wait for the job, in milliseconds
   * @param properties scheduler properties to attach to this job, e.g. fair scheduler pool name
   */
  def runApproximateJob[T, U, R](
      rdd: RDD[T],
      func: (TaskContext, Iterator[T]) => U,
      evaluator: ApproximateEvaluator[U, R],
      callSite: CallSite,
      timeout: Long,
      properties: Properties): PartialResult[R] = {
    val jobId = nextJobId.getAndIncrement()
    val clonedProperties = Utils.cloneProperties(properties)
    if (rdd.partitions.isEmpty) {
      // Return immediately if the job is running 0 tasks
      val time = clock.getTimeMillis()
      listenerBus.post(SparkListenerJobStart(jobId, time, Seq[StageInfo](), clonedProperties))
      listenerBus.post(SparkListenerJobEnd(jobId, time, JobSucceeded))
      return new PartialResult(evaluator.currentResult(), true)
    }

    // SPARK-23626: `RDD.getPartitions()` can be slow, so we eagerly compute
    // `.partitions` on every RDD in the DAG to ensure that `getPartitions()`
    // is evaluated outside of the DAGScheduler's single-threaded event loop:
    eagerlyComputePartitionsForRddAndAncestors(rdd)

    val listener = new ApproximateActionListener(rdd, func, evaluator, timeout)
    val func2 = func.asInstanceOf[(TaskContext, Iterator[_]) => _]
    eventProcessLoop.post(JobSubmitted(
      jobId, rdd, func2, rdd.partitions.indices.toArray, callSite, listener,
      JobArtifactSet.getActiveOrDefault(sc), clonedProperties))
    listener.awaitResult()    // Will throw an exception if the job fails
  }

  /**
   * Submit a shuffle map stage to run independently and get a JobWaiter object back. The waiter
   * can be used to block until the job finishes executing or can be used to cancel the job.
   * This method is used for adaptive query planning, to run map stages and look at statistics
   * about their outputs before submitting downstream stages.
   *
   * @param dependency the ShuffleDependency to run a map stage for
   * @param callback function called with the result of the job, which in this case will be a
   *   single MapOutputStatistics object showing how much data was produced for each partition
   * @param callSite where in the user program this job was submitted
   * @param properties scheduler properties to attach to this job, e.g. fair scheduler pool name
   */
  def submitMapStage[K, V, C](
      dependency: ShuffleDependency[K, V, C],
      callback: MapOutputStatistics => Unit,
      callSite: CallSite,
      properties: Properties): JobWaiter[MapOutputStatistics] = {

    val rdd = dependency.rdd
    val jobId = nextJobId.getAndIncrement()
    if (rdd.partitions.length == 0) {
      throw SparkCoreErrors.cannotRunSubmitMapStageOnZeroPartitionRDDError()
    }

    // SPARK-23626: `RDD.getPartitions()` can be slow, so we eagerly compute
    // `.partitions` on every RDD in the DAG to ensure that `getPartitions()`
    // is evaluated outside of the DAGScheduler's single-threaded event loop:
    eagerlyComputePartitionsForRddAndAncestors(rdd)

    // We create a JobWaiter with only one "task", which will be marked as complete when the whole
    // map stage has completed, and will be passed the MapOutputStatistics for that stage.
    // This makes it easier to avoid race conditions between the user code and the map output
    // tracker that might result if we told the user the stage had finished, but then they queries
    // the map output tracker and some node failures had caused the output statistics to be lost.
    val waiter = new JobWaiter[MapOutputStatistics](
      this, jobId, 1,
      (_: Int, r: MapOutputStatistics) => callback(r))
    eventProcessLoop.post(MapStageSubmitted(
      jobId, dependency, callSite, waiter, JobArtifactSet.getActiveOrDefault(sc),
      Utils.cloneProperties(properties)))
    waiter
  }

  /**
   * Cancel a job that is running or waiting in the queue.
   */
  def cancelJob(jobId: Int, reason: Option[String]): Unit = {
    logInfo(log"Asked to cancel job ${MDC(JOB_ID, jobId)}")
    eventProcessLoop.post(JobCancelled(jobId, reason))
  }

  /**
   * Cancel all jobs in the given job group ID.
   * @param cancelFutureJobs if true, future submitted jobs in this job group will be cancelled
   */
  def cancelJobGroup(groupId: String, cancelFutureJobs: Boolean = false, reason: Option[String]): Unit = {
    logInfo(log"Asked to cancel job group ${MDC(GROUP_ID, groupId)} with " +
      log"cancelFutureJobs=${MDC(CANCEL_FUTURE_JOBS, cancelFutureJobs)}")
    eventProcessLoop.post(JobGroupCancelled(groupId, cancelFutureJobs, reason))
  }

  /**
   * Cancel all jobs with a given tag.
   *
   * @param tag The tag to be cancelled. Cannot contain ',' (comma) character.
   * @param reason reason for cancellation.
   * @param cancelledJobs a promise to be completed with operation IDs being cancelled.
   */
  def cancelJobsWithTag(
      tag: String,
      reason: Option[String],
      cancelledJobs: Option[Promise[Seq[CancelledJobInfo]]]): Unit = {
    SparkContext.throwIfInvalidTag(tag)
    logInfo(log"Asked to cancel jobs with tag ${MDC(TAG, tag)}")
    eventProcessLoop.post(JobTagCancelled(tag, reason, cancelledJobs))
  }

  /**
   * Cancel all jobs that are running or waiting in the queue.
   *
   * @param reason reason for cancellation. It is surfaced in the error of every cancelled job, so
   *               that a job aborted as collateral of a context-wide cancellation can be told
   *               apart from one that failed on its own.
   */
  def cancelAllJobs(reason: Option[String] = None): Unit = {
    logInfo(log"Asked to cancel all jobs${MDC(REASON, reason.map(" " + _).getOrElse(""))}")
    eventProcessLoop.post(AllJobsCancelled(reason))
  }

  /**
   * Cleanup the jobs of query execution tracked in the DAGScheduler.
   */
  def cleanupQueryJobs(executionId: Long): Unit = {
    logInfo(log"Asked to cleanup jobs for query execution ${MDC(EXECUTION_ID, executionId)}")
    eventProcessLoop.post(CleanupQueryJobs(executionId))
  }

  private[scheduler] def doCancelAllJobs(reason: Option[String] = None): Unit = {
    // Cancel all running jobs. A job caught here was healthy and is being aborted as collateral of
    // a context-wide cancellation, not because it failed on its own, so attribute the reason when
    // the caller supplied one.
    val updatedReason = reason.getOrElse(DAGScheduler.DEFAULT_CANCEL_ALL_JOBS_REASON)
    runningStages.map(_.firstJobId).foreach(handleJobCancellation(_, Option(updatedReason)))
    // Also fail the barrier jobs deferred for a slot-check retry: they are registered nowhere
    // else, and their pending re-posts are dropped once the entries are marked cancelled.
    deferredBarrierJobs.keySet().forEach { jobId =>
      handleJobCancellation(jobId, Option(updatedReason))
    }
    activeJobs.clear() // These should already be empty by this point,
    jobIdToActiveJob.clear() // but just in case we lost track of some jobs...
  }

  private[spark] def doCleanupQueryJobs(executionId: Long): Unit = {
    Option(activeQueryToJobs.remove(executionId)).foreach { jobs =>
      jobs.forEach(job => jobIdToQueryExecutionId.remove(job.jobId))
    }
  }

  /**
   * Cancel all jobs associated with a running or scheduled stage.
   */
  def cancelStage(stageId: Int, reason: Option[String]): Unit = {
    eventProcessLoop.post(StageCancelled(stageId, reason))
  }

  /**
   * Receives notification about shuffle push for a given shuffle from one map
   * task has completed
   */
  def shufflePushCompleted(shuffleId: Int, shuffleMergeId: Int, mapIndex: Int): Unit = {
    eventProcessLoop.post(ShufflePushCompleted(shuffleId, shuffleMergeId, mapIndex))
  }

  /**
   * Kill a given task. It will be retried, unless it is a task of a pipelined group, whose job
   * fails instead.
   *
   * @return Whether the task was successfully killed.
   */
  def killTaskAttempt(taskId: Long, interruptThread: Boolean, reason: String): Boolean = {
    taskScheduler.killTaskAttempt(taskId, interruptThread, reason)
  }

  /**
   * Resubmit any failed stages. Ordinarily called after a small amount of time has passed since
   * the last fetch failure.
   */
  private[scheduler] def resubmitFailedStages(): Unit = {
    if (failedStages.nonEmpty) {
      // Failed stages may be removed by job cancellation, so failed might be empty even if
      // the ResubmitFailedStages event has been scheduled.
      logInfo("Resubmitting failed stages")
      clearCacheLocs()
      val failedStagesCopy = failedStages.toArray
      failedStages.clear()
      for (stage <- failedStagesCopy.sortBy(_.firstJobId)) {
        submitStage(stage)
      }
    }
  }

  /**
   * Check for waiting stages which are now eligible for resubmission.
   * Submits stages that depend on the given parent stage. Called when the parent stage completes
   * successfully.
   */
  private def submitWaitingChildStages(parent: Stage): Unit = {
    logTrace(s"Checking if any dependencies of $parent are now runnable")
    logTrace("running: " + runningStages)
    logTrace("waiting: " + waitingStages)
    logTrace("failed: " + failedStages)
    val childStages = waitingStages.filter(_.parents.contains(parent)).toArray
    waitingStages --= childStages
    for (stage <- childStages.sortBy(_.firstJobId)) {
      submitStage(stage)
    }
  }

  /**
   * Reconsider waiting stages that read `runningParent` through a pipelined edge, now that it has
   * started running. A pipelined edge is non-sequencing, so such a consumer can be co-scheduled as
   * soon as its producer is running -- it need not wait for the producer to finish. This is the
   * "producer started" analog of `submitWaitingChildStages` (which fires on producer *completion*):
   * without it, a pipelined consumer parked because its producer was not yet runnable (e.g. the
   * producer sat behind a regular shuffle) would not be co-scheduled until the producer finished,
   * losing the pipelining. Inert unless `runningParent` is the pipelined producer of a waiting
   * stage.
   */
  private def submitWaitingPipelinedChildStages(runningParent: Stage): Unit = {
    if (!isPipelinedProducer(runningParent)) {
      return
    }
    val pipelinedChildren = waitingStages.filter { child =>
      child.parents.contains(runningParent)
    }.toArray
    // Remove them from waitingStages before resubmitting, or submitStage's `!waitingStages(stage)`
    // guard would treat them as already-scheduled and no-op (mirrors submitWaitingChildStages).
    waitingStages --= pipelinedChildren
    for (child <- pipelinedChildren.sortBy(_.firstJobId)) {
      logInfo(log"Reconsidering ${MDC(STAGE, child)} now that its pipelined producer " +
        log"${MDC(STAGE, runningParent)} is running")
      submitStage(child)
    }
  }

  /**
   * Whether `stage` produces its output through a [[PipelinedShuffleDependency]] -- i.e. it is a
   * pipelined producer, whose consumers may run concurrently with it. Callers that need the
   * producer/consumer relationship check `child.parents.contains(stage)` separately.
   */
  /**
   * Whether the configured pipelined manager consumes the driver's live-reduce-partition hint and
   * per-run epoch (see `PipelinedShuffleManager.supportsLiveReducePartitionHints`). False for the
   * RPC streaming transport, whose writer reads neither -- so for a Real-Time Mode job the
   * scheduler skips computing and stamping them, and skips the partial-read abort whose remedy
   * (disabling the batch SQL flag) does not apply to it.
   */
  private def pipelinedManagerWantsLiveReduceHints: Boolean = {
    val mgr = sc.env.pipelinedShuffleManager
    mgr != null && mgr.supportsLiveReducePartitionHints
  }

  private def isPipelinedProducer(stage: Stage): Boolean = stage match {
    case m: ShuffleMapStage => m.shuffleDep.isInstanceOf[PipelinedShuffleDependency[_, _, _]]
    case _ => false
  }

  /**
   * The set of reduce partitions of `targetShuffleId` that the result stage actually reads, given
   * the result RDD and the subset of ITS partitions the job runs (`liveResultPartitions`). Used to
   * tell a pipelined producer which of its reduce partitions have a consumer, so it can drop the
   * rest (a partial read -- LIMIT / executeTake -- runs only some result partitions).
   *
   * Walk from `rdd` toward the target shuffle, threading the live partition-index set. Each hop is
   * either a `NarrowDependency` -- map the live set through its generic `getParents(p)` contract
   * (OneToOne is identity, RangeDependency is an offset, a coalesce dependency is a range, etc.;
   * no per-operator special-casing) and recurse into the parent -- or the target
   * `ShuffleDependency` itself, at which point the reader RDD's partition index equals the reduce
   * partition index (the pipelined reader always uses a width-1 CoalescedPartitionSpec(i, i+1);
   * the count check below guards against a future offset spec). A node with several dependencies
   * (a join's ZippedPartitionsRDD) contributes from every branch that reaches the target shuffle.
   *
   * Returns None if an edge cannot be mapped (a non-target ShuffleDependency in the path -- which a
   * result-feeding producer never has, since pipelined-below-regular is rejected earlier -- or a
   * reader RDD whose partition count does not match the shuffle's, i.e. a non-identity spec).
   * The caller treats None as "cannot determine": safe to ignore for a full read, fail-fast for a
   * partial read.
   */
  private def liveReduceSet(
      rdd: RDD[_], liveResultPartitions: Set[Int], targetShuffleId: Int): Option[Set[Int]] = {
    // Precompute, ONCE, which RDDs reach the target shuffle (memoized, iterative -- see
    // rddReachesShuffle). The walk below queries this map instead of re-walking the subtree per
    // branch per level, which was O(n^2) on a deep narrow chain and exponential on a narrow
    // diamond (a shared ancestor reached by several branches, e.g. a self-join's zip).
    val reaches = rddReachesShuffle(rdd, targetShuffleId)

    // Explicit worklist (not recursion) so a chain thousands of operators deep does not overflow
    // the dag-scheduler event-loop's stack. The work unit is (rdd -> the live subset of ITS
    // partition indices on the path from the result RDD). A node reachable via several branches
    // with different live subsets is processed with the UNION of them: getParents distributes over
    // union (union(A,B).flatMap(f) == union(A.flatMap(f), B.flatMap(f))), so merging the live sets
    // at a node and mapping once equals the recursion's per-branch map + final union. Re-enqueue a
    // node only when its accumulated set actually GREW (set inequality, not size -- two distinct
    // sets can share a size); sets grow monotonically in a finite index domain, so it converges.
    val liveAt = new HashMap[RDD[_], Set[Int]]
    val worklist = new ListBuffer[RDD[_]]
    val resultReduce = scala.collection.mutable.Set.empty[Int]
    var unmappable = false
    liveAt(rdd) = liveResultPartitions
    worklist += rdd
    while (worklist.nonEmpty && !unmappable) {
      val cur = worklist.remove(0)
      val live = liveAt(cur)
      // A direct target dependency wins (matches the old collectFirst): the reader RDD's live
      // partition indices ARE the reduce indices, guarded by the partition-count identity check.
      cur.dependencies.collectFirst {
        case sd: ShuffleDependency[_, _, _] if sd.shuffleId == targetShuffleId => sd
      } match {
        case Some(sd) =>
          // Ask the reader RDD which reduce partition each live partition index reads, rather than
          // assuming index == reduce id when the counts happen to match: a reader that skew-splits
          // one reducer and coalesces two others has the same count and a different mapping, and
          // guessing wrong here is not a hang but SILENTLY DROPPED records (the producer skips
          // every partition outside the set it is told about). A reader that cannot name a single
          // reduce partition for some live index makes the whole mapping uncomputable, which the
          // caller treats as "keep everything live".
          cur match {
            case mapping: ShuffleReducePartitionMapping =>
              val mapped = live.map(mapping.reducePartitionIndex)
              if (mapped.exists(_.isEmpty)) unmappable = true
              else resultReduce ++= mapped.flatten
            case _ =>
              // An unknown reader RDD: no way to establish the mapping, so do not risk dropping.
              unmappable = true
          }
        case None =>
          // Follow every dependency whose subtree reaches the target, mapping the live set through
          // that (narrow) dependency's getParents. A reaching non-narrow edge (should not occur --
          // reachability does not cross a non-target shuffle) is unmappable. A node that reaches
          // nothing is a dead end -> unmappable (matches the old branches.isEmpty => None).
          val reachingDeps = cur.dependencies.filter {
            case nd: NarrowDependency[_] => reaches.getOrElse(nd.rdd, false)
            case _ => false
          }
          if (reachingDeps.isEmpty) {
            unmappable = true
          } else {
            reachingDeps.foreach { case nd: NarrowDependency[_] =>
              val parentLive = live.flatMap(nd.getParents)
              val merged = liveAt.get(nd.rdd).map(_ ++ parentLive).getOrElse(parentLive)
              if (!liveAt.get(nd.rdd).contains(merged)) {
                liveAt(nd.rdd) = merged
                worklist += nd.rdd
              }
            }
          }
      }
    }
    if (unmappable) None else Some(resultReduce.toSet)
  }

  /**
   * Whether the RDD graph rooted at `startRdd` reaches `targetShuffleId`: some dependency IS the
   * target shuffle, or some NarrowDependency's rdd reaches it. A non-target ShuffleDependency does
   * NOT propagate reachability (a regular boundary is not crossed). Memoized and computed
   * iteratively (a two-phase post-order over an explicit stack) so a shared ancestor is visited
   * once and a deep chain does not overflow the stack. Returns the full memo so a caller walking
   * the same graph can query any node.
   */
  private def rddReachesShuffle(
      startRdd: RDD[_], targetShuffleId: Int): HashMap[RDD[_], Boolean] = {
    val memo = new HashMap[RDD[_], Boolean]
    // Each stack entry is (rdd, childrenDone): the first visit pushes the node back as done and
    // pushes its unvisited narrow-dependency parents; the done visit computes from the (now
    // memoized) parents.
    val stack = new ListBuffer[(RDD[_], Boolean)]
    stack.prepend((startRdd, false))
    while (stack.nonEmpty) {
      val entry = stack.remove(0)
      val cur = entry._1
      val childrenDone = entry._2
      if (childrenDone) {
        memo(cur) = cur.dependencies.exists {
          case sd: ShuffleDependency[_, _, _] => sd.shuffleId == targetShuffleId
          case nd: NarrowDependency[_] => memo.getOrElse(nd.rdd, false)
          case _ => false
        }
      } else if (!memo.contains(cur)) {
        // Mark visited pre-emptively (guards a diamond from being scheduled twice) then compute on
        // the done pass; the value is overwritten there.
        memo(cur) = false
        stack.prepend((cur, true))
        cur.dependencies.foreach {
          case nd: NarrowDependency[_] if !memo.contains(nd.rdd) => stack.prepend((nd.rdd, false))
          case _ =>
        }
      }
    }
    memo
  }

  /**
   * The total concurrent-task demand of a pipelined job's group, computed from the RDD graph
   * BEFORE any stage is created (so a rejection based on it leaves no partial scheduler state,
   * exactly as the barrier slot check and the speculation/DA reject do). A pipelined job's group
   * is the final result stage plus every pipelined producer; a materialized-prefix mixed job (see
   * JobShuffleShape) contributes no additional members, since its regular prefix never re-runs
   * and (by the shape check) has no pipelined shuffle below it. Each member's task count is its
   * RDD's partition count (`rdd.partitions.length`), matching how `createShuffleMapStage` derives
   * `numTasks`. `finalNumPartitions` is the result stage's task count (the number of partitions
   * the job runs, which may be a subset of `finalRDD.partitions`).
   *
   * Count each producer once per SHUFFLE ID, matching what execution schedules: one stage is
   * created per shuffle ID (`getOrCreateShuffleMapStage`), not per dependency edge. A fan-out or
   * diamond graph references one `PipelinedShuffleDependency` from more than one consumer RDD, so
   * charging its producer per edge would over-count and could reject a group whose stages actually
   * fit. Dedup on `shuffleId`, not `pd.rdd`: two distinct dependencies can share a producer RDD yet
   * carry distinct shuffle IDs and produce distinct stages, and both must be counted.
   */
  private def pipelinedJobConcurrentTaskDemand(finalRDD: RDD[_], finalNumPartitions: Int): Int = {
    var demand = finalNumPartitions
    val countedShuffleIds = new HashSet[Int]
    traverseRDDGraph(finalRDD) { (rdd, enqueue) =>
      rdd.dependencies.foreach { dep =>
        dep match {
          case pd: PipelinedShuffleDependency[_, _, _] =>
            if (countedShuffleIds.add(pd.shuffleId)) {
              demand += pd.rdd.partitions.length
            }
          case _ => // narrow deps are not boundaries; a regular dep is a materialized prefix
                    // boundary (JobShuffleShape), whose stages never run and are not members
        }
        enqueue(dep.rdd)
      }
    }
    demand
  }

  /**
   * Up-front gang admission for a pipelined job, checked BEFORE any stage exists. A pipelined
   * job's runnable stage graph is one pipelined group (an unsupported mix is already rejected,
   * and a materialized-prefix mixed job's regular stages never run -- see JobShuffleShape), so
   * its full demand is known up front and the group is ready to admit immediately. Checking here
   * (rather than in `submitStage` once a producer is already running) is true all-or-nothing gang
   * admission: the whole group is admitted, or the job is failed before any member runs, so a
   * member is never left running while a sibling cannot get slots -- and, like the barrier slot
   * check, a rejection leaves no partial scheduler state.
   *
   * Free-slot accounting: demand vs. total capacity (`maxNumConcurrentTasks` for the default
   * profile -- a group is required to be single-profile) minus what OTHER work (other jobs) has
   * outstanding -- running plus enqueued -- in that profile. Counting enqueued, not just running,
   * tasks charges a busy neighbor's queued backlog against capacity too, so a group is not admitted
   * against slots other work is already committed to. A task that is running on a decommissioning
   * executor is not charged, because that executor's slots are no longer part of the capacity. If
   * its work has to run on another executor instead, it is charged again and competes with a group
   * admitted in between (see `TaskSchedulerImpl.outstandingTasksForOtherWorkInProfile`).
   * Fails the job via `listener` with no retry --
   * a transient shortfall is the caller's to retry (e.g. the streaming batch loop reruns it).
   * Returns true (job failed) if it does not fit.
   *
   * The likeness to barrier's slot check is only that both reject before any stage is created
   * (leaving no partial state) and compute demand from the RDD graph. Retry behavior differs
   * deliberately: barrier RE-POSTS the job and re-runs its check on a timer up to
   * `spark.scheduler.barrier.maxConcurrentTasksCheck.maxFailures` times; pipelined admission is
   * TERMINAL (one check, then fail), delegating transient-shortfall retry to the caller.
   *
   * The check can be turned off with `spark.scheduler.pipelinedGroup.slotCheck.enabled=false` (for
   * deployments that admit capacity out-of-band, e.g. via a slot reservation).
   */
  private def rejectUnadmittablePipelinedGroup(
      jobId: Int, finalRDD: RDD[_], partitions: Array[Int], listener: JobListener): Boolean = {
    if (!sc.conf.get(config.PIPELINED_GROUP_SLOT_CHECK_ENABLED)) {
      // The only deadlock-prevention check for gang admission is off. Legitimate only when the
      // deployment admits capacity out-of-band (e.g. a slot reservation); otherwise a pipelined
      // group that cannot co-fit will be gang-scheduled and can deadlock. Warn once so this is
      // never a silent state.
      if (!warnedPipelinedSlotCheckDisabled) {
        warnedPipelinedSlotCheckDisabled = true
        logWarning(log"${MDC(CONFIG, config.PIPELINED_GROUP_SLOT_CHECK_ENABLED.key)}=false: " +
          log"pipelined-group gang admission is NOT checking free slots. This is safe only if " +
          log"capacity is reserved out-of-band; otherwise a group that cannot co-fit may deadlock.")
      }
      return false
    }
    val rp = sc.resourceProfileManager.defaultResourceProfile
    val demand = pipelinedJobConcurrentTaskDemand(finalRDD, partitions.length)
    // No stage of this job exists yet, so it has no outstanding tasks of its own to exclude; only
    // other concurrent jobs' outstanding demand is charged, resource-profile-scoped.
    val freeSlots = pipelinedGroupFreeSlots(rp.id, Set.empty)
    if (demand > freeSlots) {
      logWarning(log"Rejecting job ${MDC(JOB_ID, jobId)}: pipelined stage group needs " +
        log"${MDC(NUM_TASKS, demand)} concurrent task slots but only " +
        log"${MDC(NUM_SLOTS, freeSlots)} are free")
      listener.jobFailed(new SparkException(
        errorClass = "CONCURRENT_SCHEDULER_INSUFFICIENT_SLOT",
        messageParameters = scala.collection.immutable.Map(
          "numTasks" -> demand.toString, "numSlots" -> freeSlots.toString),
        cause = null))
      true
    } else {
      false
    }
  }

  /**
   * The cluster's total concurrent-task capacity for the given resource profile. Extracted as a
   * seam so tests can control it without changing the cluster's core count. Production reads it
   * from the scheduler backend, exactly as barrier's slot check does.
   */
  protected def maxConcurrentTasksForProfile(rpId: Int): Int = {
    val rp = sc.resourceProfileManager.resourceProfileFromId(rpId)
    sc.maxNumConcurrentTasks(rp)
  }

  /**
   * Outstanding tasks (enqueued tasks, plus running tasks except those on a decommissioning
   * executor) in the given resource profile, for work OTHER than the stages in
   * `excludeStageIds`. Counting enqueued tasks, not just running ones, means a busy
   * neighbor's queued backlog is charged against capacity too, so a group is not admitted against
   * slots that other work is already committed to using. Resource-profile-scoped to match
   * `maxConcurrentTasksForProfile`. Extracted as a seam so tests can control occupancy without
   * launching real tasks; returns 0 for a non-TaskSchedulerImpl backend.
   */
  protected def outstandingTasksForOtherWork(rpId: Int, excludeStageIds: Set[Int]): Int =
    taskScheduler match {
      case impl: TaskSchedulerImpl =>
        impl.outstandingTasksForOtherWorkInProfile(rpId, excludeStageIds)
      case _ => 0
    }

  /**
   * The slots of the given resource profile that are free for a pipelined group: the total
   * capacity minus the outstanding tasks of work other than the stages in `excludeStageIds`.
   *
   * The outstanding tasks are read BEFORE the capacity, because an executor can start
   * decommissioning between the two reads. In this order its running tasks are then still charged
   * while its slots are already left out of the capacity, which understates the free slots. In the
   * other order its slots would still be counted while its tasks are already left out, which
   * overstates the free slots and could admit a group that does not fit. The order relies on
   * `CoarseGrainedSchedulerBackend.decommissionExecutors` recording a decommission in the task
   * scheduler and in the backend while it holds both locks, so each read sees both records or
   * neither.
   */
  private def pipelinedGroupFreeSlots(rpId: Int, excludeStageIds: Set[Int]): Int = {
    val outstandingForOthers = outstandingTasksForOtherWork(rpId, excludeStageIds)
    math.max(0, maxConcurrentTasksForProfile(rpId) - outstandingForOthers)
  }

  /**
   * Whether any non-driver executor with a live task in `stageIds` has gone inactive (or a stage
   * in `stageIds` already aborted on executor loss). Extracted as a seam for unit tests.
   */
  protected def hasLostExecutorWithLiveTask(stageIds: scala.collection.Set[Int]): Boolean =
    taskScheduler match {
      case impl: TaskSchedulerImpl => impl.hasLostExecutorWithLiveTask(stageIds)
      case _ => false
    }

  /**
   * Whether `stage` is a member of a pipelined group -- i.e. it is connected to another stage by a
   * [[PipelinedShuffleDependency]], either as the producer (it writes such a shuffle) or as a
   * consumer (one of its direct parent shuffle dependencies is pipelined). Members run
   * concurrently over a transient shuffle that cannot be re-read in isolation, so a member's task
   * failure must fail the whole group rather than resubmit one stage; the task scheduler keys its
   * fail-fast behavior off this (via TaskSet.isPipelined). False for any stage in a job with no
   * pipelined dependency.
   *
   * NOTE: this is deliberately defined here alongside the other group-topology helper
   * (`isPipelinedProducer`). Its call sites are the group-atomic failure handling: tagging the
   * member's `TaskSet.isPipelined` at submission and routing a member FetchFailed to a whole-group
   * abort.
   */
  private def isPipelinedGroupMember(stage: Stage): Boolean =
    // Producer side: it writes a pipelined shuffle. Consumer side: its within-stage chain reads
    // one. rddChainReadsPipelinedShuffle is the single source of truth for that within-stage walk
    // (descend narrow deps, stop at every shuffle boundary, look for a pipelined one) -- do not
    // re-inline it; the consumer walk here and that method used to be byte-identical copies.
    isPipelinedProducer(stage) || rddChainReadsPipelinedShuffle(stage.rdd)

  /** Finds the earliest-created active job that needs the stage */
  // TODO: Probably should actually find among the active jobs that need this
  // stage the one with the highest priority (highest-priority pool, earliest created).
  // That should take care of at least part of the priority inversion problem with
  // cross-job dependencies.
  private def activeJobForStage(stage: Stage): Option[Int] = {
    val jobsThatUseStage: Array[Int] = stage.jobIds.toArray.sorted
    jobsThatUseStage.find(jobIdToActiveJob.contains)
  }

  private[scheduler] def handleJobGroupCancelled(
      groupId: String,
      cancelFutureJobs: Boolean,
      reason: Option[String]): Unit = {
    // If cancelFutureJobs is true, store the cancelled job group id into internal states.
    // When a job belonging to this job group is submitted, skip running it.
    if (cancelFutureJobs) {
      logInfo(log"Add job group ${MDC(GROUP_ID, groupId)} into cancelled job groups")
      cancelledJobGroups.add(groupId)
    }

    // Cancel all jobs belonging to this job group.
    // First finds all active jobs with this group id, and then kill stages for them.
    val activeInGroup = activeJobs.filter { activeJob =>
      Option(activeJob.properties).exists {
        _.getProperty(SparkContext.SPARK_JOB_GROUP_ID) == groupId
      }
    }
    // A barrier job deferred for a slot-check retry is not in `activeJobs` yet, so match it by
    // the properties captured at submission.
    val deferredInGroup = deferredJobsMatching { properties =>
      Option(properties).exists(_.getProperty(SparkContext.SPARK_JOB_GROUP_ID) == groupId)
    }
    if (activeInGroup.isEmpty && deferredInGroup.isEmpty && !cancelFutureJobs) {
      logWarning(log"Failed to cancel job group ${MDC(GROUP_ID, groupId)}. " +
        log"Cannot find active jobs for it.")
    }
    val jobIds = activeInGroup.map(_.jobId) ++ deferredInGroup.map(_._1)
    val updatedReason = reason.getOrElse("part of cancelled job group %s".format(groupId))
    jobIds.foreach(handleJobCancellation(_, Option(updatedReason)))
  }

  private[scheduler] def handleJobTagCancelled(
      tag: String,
      reason: Option[String],
      cancelledJobs: Option[Promise[Seq[CancelledJobInfo]]]): Unit = {
    // Cancel all jobs that have all provided tags.
    // First finds all active jobs with this group id, and then kill stages for them.
    val jobsToBeCancelled = activeJobs.filter { activeJob =>
      hasJobTag(activeJob.properties, tag)
    }
    // A barrier job deferred for a slot-check retry is not in `activeJobs` yet, so match it by
    // the properties captured at submission.
    val deferredTagged = deferredJobsMatching(hasJobTag(_, tag))
    val updatedReason =
      reason.getOrElse("part of cancelled job tags %s".format(tag))
    (jobsToBeCancelled.map(_.jobId) ++ deferredTagged.map(_._1))
      .foreach(handleJobCancellation(_, Option(updatedReason)))
    // Report the deferred jobs too: they have no ActiveJob, but consumers (e.g. classic
    // SparkSession.interruptTag) read the SQL execution id from the properties.
    cancelledJobs.map(_.success(
      jobsToBeCancelled.toSeq.map(job => CancelledJobInfo(job.jobId, job.properties)) ++
        deferredTagged.map { case (jobId, properties) => CancelledJobInfo(jobId, properties) }))
  }

  /** Whether the job properties carry the given job tag. */
  private def hasJobTag(properties: Properties, tag: String): Boolean = {
    Option(properties).exists { props =>
      Option(props.getProperty(SparkContext.SPARK_JOB_TAGS)).getOrElse("")
        .split(SparkContext.SPARK_JOB_TAGS_SEP).filter(!_.isEmpty).toSet.contains(tag)
    }
  }

  private[scheduler] def handleBeginEvent(task: Task[_], taskInfo: TaskInfo): Unit = {
    listenerBus.post(SparkListenerTaskStart(task.stageId, task.stageAttemptId, taskInfo))
  }

  private[scheduler] def handleSpeculativeTaskSubmitted(task: Task[_], taskIndex: Int): Unit = {
    val speculativeTaskSubmittedEvent = new SparkListenerSpeculativeTaskSubmitted(
      task.stageId, task.stageAttemptId, taskIndex, task.partitionId)
    listenerBus.post(speculativeTaskSubmittedEvent)
  }

  private[scheduler] def handleUnschedulableTaskSetAdded(
      stageId: Int,
      stageAttemptId: Int): Unit = {
    listenerBus.post(SparkListenerUnschedulableTaskSetAdded(stageId, stageAttemptId))
  }

  private[scheduler] def handleUnschedulableTaskSetRemoved(
      stageId: Int,
      stageAttemptId: Int): Unit = {
    listenerBus.post(SparkListenerUnschedulableTaskSetRemoved(stageId, stageAttemptId))
  }

  private[scheduler] def handleStageFailed(
      stageId: Int,
      reason: String,
      exception: Option[Throwable]): Unit = {
    stageIdToStage.get(stageId).foreach { abortStage(_, reason, exception) }
  }

  private[scheduler] def handleTaskSetFailed(
      taskSet: TaskSet,
      reason: String,
      exception: Option[Throwable]): Unit = {
    stageIdToStage.get(taskSet.stageId).foreach { abortStage(_, reason, exception) }
  }

  private[scheduler] def cleanUpAfterSchedulerStop(): Unit = {
    // No replay can run after the event loop stops. Notify before any stage/job teardown instead
    // of leaving payloads in the scheduler or active tasks in listener accounting.
    dependentStageMap.keys.toArray.foreach(discardPipelinedTaskCompletions)
    pipelinedTaskCompletionReplays.keys.toArray.foreach { stageId =>
      pipelinedTaskCompletionReplays.remove(stageId).foreach(_.values.foreach(postTaskEnd))
    }
    for (job <- activeJobs) {
      val error =
        new SparkException(s"Job ${job.jobId} cancelled because SparkContext was shut down")
      job.listener.jobFailed(error)
      // Tell the listeners that all of the running stages have ended.  Don't bother
      // cancelling the stages because if the DAG scheduler is stopped, the entire application
      // is in the process of getting stopped.
      val stageFailedMessage = "Stage cancelled because SparkContext was shut down"
      // The `toArray` here is necessary so that we don't iterate over `runningStages` while
      // mutating it.
      runningStages.toArray.foreach { stage =>
        markStageAsFinished(stage, Some(stageFailedMessage))
      }
      listenerBus.post(SparkListenerJobEnd(job.jobId, clock.getTimeMillis(), JobFailed(error)))
    }
    // Also complete the waiters of the barrier jobs deferred for a slot-check retry: they are
    // in `activeJobs` above only once re-processed, which will never happen now.
    deferredBarrierJobs.forEach { (jobId, deferred) =>
      if (deferred ne deferredJobCancelledMarker) {
        deferred.listener.jobFailed(
          new SparkException(s"Job $jobId cancelled because SparkContext was shut down"))
      }
    }
    deferredBarrierJobs.clear()
  }

  private[scheduler] def handleGetTaskResult(taskInfo: TaskInfo): Unit = {
    listenerBus.post(SparkListenerTaskGettingResult(taskInfo))
  }

  private def getQueryExecutionIdFromProperties(properties: Properties): Option[Long] = {
    try {
      Option(properties)
        .flatMap(properties => Option(properties.getProperty(SparkContext.SQL_EXECUTION_ID_KEY)))
        .map(_.toLong)
    } catch {
      case e: Throwable =>
        logWarning(log"Failed to get query execution ID from job properties", e)
        None
    }
  }

  private[scheduler] def handleJobSubmitted(
      jobId: Int,
      finalRDD: RDD[_],
      func: (TaskContext, Iterator[_]) => _,
      partitions: Array[Int],
      callSite: CallSite,
      listener: JobListener,
      artifacts: JobArtifactSet,
      properties: Properties): Unit = {
    // The job is being (re-)processed, so it is no longer merely deferred. The marker means it
    // was cancelled while deferred: its listener has already been failed, so drop this re-post.
    if (deferredBarrierJobs.remove(jobId) eq deferredJobCancelledMarker) {
      return
    }
    // If this job belongs to a cancelled job group, skip running it
    val jobGroupIdOpt = Option(properties).map(_.getProperty(SparkContext.SPARK_JOB_GROUP_ID))
    if (jobGroupIdOpt.exists(cancelledJobGroups.contains(_))) {
      listener.jobFailed(
        SparkCoreErrors.sparkJobCancelledAsPartOfJobGroupError(jobId, jobGroupIdOpt.get))
      logInfo(log"Skip running a job that belongs to the cancelled job group ${MDC(GROUP_ID, jobGroupIdOpt.get)}")
      return
    }

    // A job that uses a pipelined shuffle co-schedules its producer and consumer stages, which is
    // incompatible with speculation (a speculative producer copy would race a consumer reading its
    // partial output) and with dynamic allocation (the gang-scheduling slot check would fail
    // against a not-yet-warmed cluster). Reject such a job up front -- before any stages are
    // created, so no partial scheduler state is left behind. (Inert for jobs without any pipelined
    // dependency.)
    val shape = classifyJobShuffleShapeAndCheckFeatures(jobId, finalRDD, listener) match {
      case Some(shape) => shape
      case None => return
    }

    // A job's shuffle graph must be all-regular, all-pipelined, or the materialized-prefix mixed
    // shape (every regular boundary fully materialized and below the pipelined suffix -- see
    // JobShuffleShape). Anything else is rejected up front (before any stage is created): an
    // unmaterialized regular stage would have to run while gang-admitted producers hold slots
    // blocked on transport backpressure, which admission does not account for and can deadlock.
    val hasPipelined = shape.hasPipelined
    if (shape.isUnsupportedMix) {
      logWarning(log"Rejecting job ${MDC(JOB_ID, jobId)}: a job mixing a pipelined shuffle with " +
        log"a regular shuffle is only supported when every regular shuffle is a materialized " +
        log"prefix below the pipelined shuffles")
      // Clear the slot-check retry count an earlier deferral may have left.
      barrierJobIdToNumTasksCheckFailures.remove(jobId)
      listener.jobFailed(new SparkException(
        "A job that mixes a pipelined shuffle dependency with a regular shuffle dependency is " +
          "only supported when every regular shuffle is a fully-materialized prefix below the " +
          "pipelined shuffles; otherwise a job must be either all-regular or all-pipelined."))
      return
    }

    var finalStage: ResultStage = null
    try {
      // Keep cache preflight and admission inside this try so exceptions fail only this job.
      if (hasPipelined) {
        // Validate cache semantics before counting tasks: a cached consumer could suppress
        // producers included in the demand, or skip readers needed by a running producer.
        checkPipelinedCacheSupported(finalRDD)
        if (rejectUnadmittablePipelinedGroup(jobId, finalRDD, partitions, listener)) {
          // Clear the slot-check retry count an earlier deferral may have left.
          barrierJobIdToNumTasksCheckFailures.remove(jobId)
          return
        }
        // Keep group restrictions, including resource profiles, specific to pipelined jobs.
        checkPipelinedJobSupported(finalRDD, partitions, jobId)
      }
      // New stage creation may throw an exception if, for example, jobs are run on a
      // HadoopRDD whose underlying HDFS files have been deleted.
      finalStage = createResultStage(finalRDD, func, partitions, jobId, callSite)
    } catch {
      case e: BarrierJobSlotsNumberCheckFailed =>
        // If jobId doesn't exist in the map, Scala coverts its value null to 0: Int automatically.
        // Do not consume the retry budget while the executors are held: the slot check sees
        // zero slots for the whole hold, and the job should wait for the resume like any
        // other job instead of failing when the retries run out.
        val numCheckFailures = if (executorsHeld) {
          barrierJobIdToNumTasksCheckFailures.getOrDefault(jobId, 0)
        } else {
          barrierJobIdToNumTasksCheckFailures.compute(jobId,
            (_: Int, value: Int) => value + 1)
        }

        logWarning(log"Barrier stage in job ${MDC(JOB_ID, jobId)} " +
          log"requires ${MDC(NUM_SLOTS, e.requiredConcurrentTasks)} slots, " +
          log"but only ${MDC(MAX_SLOTS, e.maxConcurrentTasks)} are available. " +
          log"Will retry up to ${MDC(NUM_RETRIES, maxFailureNumTasksCheck - numCheckFailures + 1)} " +
          log"more times")

        if (numCheckFailures <= maxFailureNumTasksCheck) {
          deferredBarrierJobs.put(jobId, DAGScheduler.DeferredBarrierJob(listener, properties))
          messageScheduler.schedule(
            new Runnable {
              override def run(): Unit = eventProcessLoop.post(JobSubmitted(jobId, finalRDD, func,
                partitions, callSite, listener, artifacts, properties))
            },
            timeIntervalNumTasksCheck,
            TimeUnit.SECONDS
          )
          return
        } else {
          // Job failed, clear internal data.
          barrierJobIdToNumTasksCheckFailures.remove(jobId)
          listener.jobFailed(e)
          return
        }

      case e: PipelinedShuffleUnsupportedException =>
        // An up-front idiom rejection (checkPipelinedJobSupported, checkPipelinedCacheSupported,
        // or a producer-side check in createShuffleMapStage), not a stage-creation failure (the
        // generic "Creating new stage failed" message below would be misleading). Matched by TYPE,
        // not by the error-condition string, so renaming the condition cannot misroute it.
        logWarning(log"Rejecting job ${MDC(JOB_ID, jobId)}: unsupported pipelined-shuffle idiom", e)
        // Clear the slot-check retry count an earlier deferral may have left.
        barrierJobIdToNumTasksCheckFailures.remove(jobId)
        listener.jobFailed(e)
        return

      case e: Exception =>
        logWarning(log"Creating new stage failed due to exception - job: ${MDC(JOB_ID, jobId)}", e)
        // Clear the slot-check retry count an earlier deferral may have left.
        barrierJobIdToNumTasksCheckFailures.remove(jobId)
        listener.jobFailed(e)
        return
    }
    // Job submitted, clear internal data.
    barrierJobIdToNumTasksCheckFailures.remove(jobId)

    // For a pipelined job, stamp the per-run epoch (the jobId) into the job's properties BEFORE
    // creating the ActiveJob, so submitMissingTasks -- which clones jobIdToActiveJob(jobId)
    // .properties per stage -- carries the SAME epoch to every stage's tasks. Both the producer
    // (writer) and the consumer (reader) of the one gang belong to this job, so both read one
    // value; a different run is a different job, hence a different epoch, which keys the
    // in-process channel rendezvous per run (see SPARK_PIPELINED_RUN_EPOCH). Copy the caller's
    // Properties rather than mutating it. Inert for a non-pipelined job (property never set,
    // never read).
    val jobProperties =
      if (hasPipelined && pipelinedManagerWantsLiveReduceHints) {
        val p = Utils.cloneProperties(if (properties == null) new Properties() else properties)
        p.setProperty(SparkContext.SPARK_PIPELINED_RUN_EPOCH, jobId.toString)
        p
      } else {
        properties
      }
    // Pass hasPipelined (computed above) into the job; see ActiveJob.hasPipelinedDependency.
    val job = new ActiveJob(jobId, finalStage, callSite, listener, artifacts, jobProperties,
      hasPipelinedDependency = hasPipelined)
    clearCacheLocs()
    logInfo(
      log"Got job ${MDC(JOB_ID, job.jobId)} (${MDC(CALL_SITE_SHORT_FORM, callSite.shortForm)}) " +
      log"with ${MDC(NUM_PARTITIONS, partitions.length)} output partitions")
    logInfo(log"Final stage: ${MDC(STAGE, finalStage)} " +
      log"(${MDC(STAGE_NAME, finalStage.name)})")
    logInfo(log"Parents of final stage: ${MDC(STAGES, finalStage.parents)}")
    logInfo(log"Missing parents: ${MDC(MISSING_PARENT_STAGES, getMissingParentStages(finalStage))}")

    val jobSubmissionTime = clock.getTimeMillis()
    jobIdToActiveJob(jobId) = job
    activeJobs += job
    getQueryExecutionIdFromProperties(properties).foreach { qeId =>
      activeQueryToJobs.computeIfAbsent(qeId, _ => ConcurrentHashMap.newKeySet()).add(job)
      jobIdToQueryExecutionId.put(jobId, qeId)
    }
    finalStage.setActiveJob(job)
    val stageIds = jobIdToStageIds(jobId).toArray
    val stageInfos =
      stageIds.flatMap(id => stageIdToStage.get(id).map(_.latestInfo)).toImmutableArraySeq
    listenerBus.post(
      SparkListenerJobStart(job.jobId, jobSubmissionTime, stageInfos,
        Utils.cloneProperties(properties)))
    if (hasPipelined && pipelinedManagerWantsLiveReduceHints) {
      sc.env.pipelinedShuffleManager.startRun(jobId)
    }
    submitStage(finalStage)
  }

  private[scheduler] def handleMapStageSubmitted(jobId: Int,
      dependency: ShuffleDependency[_, _, _],
      callSite: CallSite,
      listener: JobListener,
      artifacts: JobArtifactSet,
      properties: Properties): Unit = {
    // A map-stage job (SparkContext.submitMapStage, e.g. AQE's ShuffleExchangeExec) materializes a
    // shuffle to produce its map-output statistics. A PipelinedShuffleDependency cannot serve that:
    // it is transient with no durable, addressable map output, so it registers no map outputs and
    // getStatistics would return all-zero stats (misleading the map-stage/AQE consumer); and its
    // producer/consumer co-scheduling makes speculation unsafe. Reject a pipelined
    // dependency submitted as a map-stage job outright, up front, before any stage is created so no
    // partial scheduler state is left behind. Inert for a regular ShuffleDependency. (The
    // result-job path, handleJobSubmitted, rejects the speculation and dynamic-allocation cases via
    // classifyJobShuffleShapeAndCheckFeatures, but a pipelined dependency is otherwise a legitimate
    // internal edge there.)
    if (dependency.isInstanceOf[PipelinedShuffleDependency[_, _, _]]) {
      logWarning(log"Rejecting map-stage job ${MDC(JOB_ID, jobId)}: a pipelined shuffle dependency " +
        log"cannot be materialized as a map-stage job")
      listener.jobFailed(new SparkException(
        "A pipelined shuffle dependency cannot be submitted as a map-stage job: it has no durable " +
          "map output to produce statistics from. This is not supported."))
      return
    }
    // A map-stage job also runs its missing ancestor stages, and submitStage co-schedules a
    // pipelined producer with the stage reading it, but none of handleJobSubmitted's pipelined
    // setup applies here (shape check, gang admission, idiom checks, run epoch, group-atomic
    // failure). A pipelined shuffle anywhere below `dependency` is the pipelined-below-regular
    // shape that handleJobSubmitted rejects, so reject it here too, before any stage is created.
    if (rddGraphHasPipelinedDependency(dependency.rdd)) {
      val e = pipelinedUnsupportedError("a map-stage job that depends on a pipelined shuffle")
      logWarning(log"Rejecting map-stage job ${MDC(JOB_ID, jobId)}: unsupported " +
        log"pipelined-shuffle idiom", e)
      listener.jobFailed(e)
      return
    }
    // Submitting this map stage might still require the creation of some parent stages, so make
    // sure that happens.
    var finalStage: ShuffleMapStage = null
    try {
      // New stage creation may throw an exception if, for example, jobs are run on a
      // HadoopRDD whose underlying HDFS files have been deleted.
      finalStage = getOrCreateShuffleMapStage(dependency, jobId)
    } catch {
      case e: Exception =>
        logWarning(log"Creating new stage failed due to exception - job: ${MDC(JOB_ID, jobId)}", e)
        listener.jobFailed(e)
        return
    }

    val job = new ActiveJob(jobId, finalStage, callSite, listener, artifacts, properties)
    clearCacheLocs()
    logInfo(log"Got map stage job ${MDC(JOB_ID, jobId)} " +
      log"(${MDC(CALL_SITE_SHORT_FORM, callSite.shortForm)}) with " +
      log"${MDC(NUM_PARTITIONS, dependency.rdd.partitions.length)} output partitions")
    logInfo(log"Final stage: ${MDC(STAGE_ID, finalStage)} " +
      log"(${MDC(STAGE_NAME, finalStage.name)})")
    logInfo(log"Parents of final stage: ${MDC(PARENT_STAGES, finalStage.parents.toString)}")
    logInfo(log"Missing parents: ${MDC(MISSING_PARENT_STAGES, getMissingParentStages(finalStage))}")

    val jobSubmissionTime = clock.getTimeMillis()
    jobIdToActiveJob(jobId) = job
    activeJobs += job
    getQueryExecutionIdFromProperties(properties).foreach { qeId =>
      activeQueryToJobs.computeIfAbsent(qeId, _ => ConcurrentHashMap.newKeySet()).add(job)
      jobIdToQueryExecutionId.put(jobId, qeId)
    }
    finalStage.addActiveJob(job)
    val stageIds = jobIdToStageIds(jobId).toArray
    val stageInfos =
      stageIds.flatMap(id => stageIdToStage.get(id).map(_.latestInfo)).toImmutableArraySeq
    listenerBus.post(
      SparkListenerJobStart(job.jobId, jobSubmissionTime, stageInfos,
        Utils.cloneProperties(properties)))
    submitStage(finalStage)

    // If the whole stage has already finished, tell the listener and remove it
    if (finalStage.isAvailable) {
      markMapStageJobAsFinished(job, mapOutputTracker.getStatistics(dependency))
    }
  }

  /** Submits stage, but first recursively submits any missing parents. */
  private def submitStage(stage: Stage): Unit = {
    val jobId = activeJobForStage(stage)
    if (jobId.isDefined) {
      logDebug(s"submitStage($stage (name=${stage.name};" +
        s"jobs=${stage.jobIds.toSeq.sorted.mkString(",")}))")
      if (!waitingStages(stage) && !runningStages(stage) && !failedStages(stage)) {
        if (stage.getNextAttemptId >= maxStageAttempts) {
          val reason = s"$stage (name=${stage.name}) has been resubmitted for the maximum " +
            s"allowable number of times: ${maxStageAttempts}, which is the max value of " +
            s"config `${config.STAGE_MAX_ATTEMPTS.key}` and " +
            s"`${config.STAGE_MAX_CONSECUTIVE_ATTEMPTS.key}`."
          abortStage(stage, reason, None)
        } else {
          val missing = getMissingParentStages(stage).sortBy(_.id)
          logInfo(log"Missing parents found for ${MDC(STAGE, stage)}: ${MDC(MISSING_PARENT_STAGES, missing)}")
          if (missing.isEmpty) {
            logInfo(log"Submitting ${MDC(STAGE, stage)} (${MDC(RDD_ID, stage.rdd)}), " +
                    log"which has no missing parents")
            submitMissingTasks(stage, jobId.get)
            // If this stage is the pipelined producer of a waiting consumer, co-schedule it now.
            submitWaitingPipelinedChildStages(stage)
          } else {
            for (parent <- missing) {
              submitStage(parent)
            }

            // Submitting a parent can abort the job during this recursion (e.g. a parent that has
            // exhausted its stage attempts hits abortStage, which cleans up all of the job's stages
            // including this one and fails the job). If that happened, `stage` is no longer
            // registered; do not proceed to co-schedule or re-park it (re-parking would re-insert a
            // job-less stage into waitingStages -- a scheduler-state leak). Inert for a
            // non-aborting submit. (Pipelined group admission is decided up front in
            // handleJobSubmitted, so it cannot abort the group from within this recursion.)
            if (!stageIdToStage.contains(stage.id)) {
              logInfo(log"${MDC(STAGE, stage)} was removed during parent submission (its job was " +
                log"aborted); not co-scheduling or re-parking it")
              return
            }

            // A missing parent reached through a PipelinedShuffleDependency ("pipelined parent")
            // is incrementally readable: this stage may run before that parent materializes, so
            // the two are co-scheduled. `missing` already holds the direct parent shuffle-map
            // stages (from getMissingParentStages), so classify them by their shuffle dependency
            // type -- no extra graph walk. For a job with no pipelined dependency, pipelinedMissing
            // is empty and this stage simply parks in waitingStages, exactly as before.
            val (pipelinedMissing, regularMissing) = missing.partition(isPipelinedProducer)
            // Co-schedule only if EVERY missing parent is pipelined AND each is actually running
            // now. submitStage above may have parked a pipelined parent in waitingStages (e.g. it
            // has its own regular missing parent); running this stage against a not-yet-running
            // producer would strand it. If any parent is regular or not yet runnable, park this
            // stage. It is then resubmitted and co-scheduled once its parents become runnable --
            // via submitWaitingChildStages when a regular parent completes, or via
            // submitWaitingPipelinedChildStages when a pipelined parent starts running.
            val allPipelinedParentsRunning =
              pipelinedMissing.nonEmpty && pipelinedMissing.forall(runningStages.contains)

            if (regularMissing.isEmpty && allPipelinedParentsRunning) {
              // The whole group's capacity was already admitted up front (handleJobSubmitted ->
              // rejectUnadmittablePipelinedGroup) before any member was submitted, so the group is
              // known to fit; just co-schedule this consumer with its running producer(s). No slot
              // check here -- that would re-measure capacity against a mid-flight snapshot and is
              // unnecessary once admission is decided up front (gang admission). Group-level
              // idiom rejection (fan-out, internal regular shuffle) already happened at job
              // submission (checkPipelinedJobSupported + the all-pipelined check).
              logInfo(log"Submitting ${MDC(STAGE, stage)} concurrently with its running " +
                log"pipelined producer(s) ${MDC(MISSING_PARENT_STAGES, pipelinedMissing)}")
              // Record that this stage is co-scheduled with still-running pipelined producers,
              // so its successful completions are deferred until those producers finish.
              val deferral =
                dependentStageMap.getOrElseUpdate(stage, DependentStageInfo())
              deferral.parents ++= pipelinedMissing
              submitMissingTasks(stage, jobId.get)
              // This stage is now running; if it is itself the pipelined producer of a waiting
              // consumer, co-schedule that consumer too.
              submitWaitingPipelinedChildStages(stage)
            } else {
              waitingStages += stage
            }
          }
        }
      }
    } else {
      abortStage(stage, "No active job for stage " + stage.id, None)
    }
  }

  /**
   * `PythonRunner` needs to know what the pyspark memory and cores settings are for the profile
   * being run. Pass them in the local properties of the task if it's set for the stage profile.
   */
  private def addPySparkConfigsToProperties(stage: Stage, properties: Properties): Unit = {
    val rp = sc.resourceProfileManager.resourceProfileFromId(stage.resourceProfileId)
    // A profile that does not override pyspark memory runs its tasks on executors that were
    // provisioned with the default profile's allocation: a task-only profile declares no
    // executor resources at all, and getResourcesForClusterManager starts a full profile's
    // executor request from the default allocation, overriding only what the profile
    // specifies. Inherit the default value so the worker memory limit matches what the
    // executor was sized with. An explicit pysparkMemory(0) still disables the limit.
    val pysparkMem = rp.getPySparkMemory
      .orElse(sc.resourceProfileManager.defaultResourceProfile.getPySparkMemory)
    // use the getOption on EXECUTOR_CORES.key instead of using the EXECUTOR_CORES config reader
    // because the default for this config isn't correct for standalone mode. Here we want
    // to know if it was explicitly set or not. The default profile always has it set to either
    // what user specified or default so special case it here.
    val execCores = if (rp.id == DEFAULT_RESOURCE_PROFILE_ID) {
      sc.conf.getOption(config.EXECUTOR_CORES.key)
    } else {
      val profCores = rp.getExecutorCores.map(_.toString)
      if (profCores.isEmpty) sc.conf.getOption(config.EXECUTOR_CORES.key) else profCores
    }
    pysparkMem.map(mem => properties.setProperty(PYSPARK_MEMORY_LOCAL_PROPERTY, mem.toString))
    execCores.map(cores => properties.setProperty(EXECUTOR_CORES_LOCAL_PROPERTY, cores))
    // Pass the executor's max concurrent tasks so PySpark splits worker memory by real
    // concurrency rather than cpu slots alone. Which bound is safe depends on who can share
    // the executor:
    // - With dynamic allocation off, default-profile and task-only-profile tasks can run on
    //   one executor concurrently. A custom-resource limit (e.g. a single gpu) bounds only its
    //   own profile's tasks, not the executor's total worker count, so only the
    //   cpus-proportional cores split keeps the aggregate of all co-scheduled workers within
    //   the executor-wide budget: with shares of budget / ceil(cores / taskCpus), each worker
    //   holds at most budget * taskCpus / cores, and the co-scheduled task cpus sum to at
    //   most the executor cores. (Ceiling division keeps this true even when task cpus do not
    //   evenly divide the cores, at the cost of slightly sub-proportional shares there.)
    // - Otherwise executors serve a single profile and the profile's own limiting resource
    //   (across cores and custom resources) is the real concurrency. When the cores limit is
    //   unknown (standalone without an explicit spark.executor.cores, SPARK-30299), a
    //   custom-resource limit is still a valid upper bound on concurrency, capped by the cores
    //   bound derived from the profile's explicit executor cores when available: an uncapped
    //   overestimate would shrink -- or zero out, tripping the unsatisfiable-share fail-fast --
    //   every worker's memory share. Dividing by an upper bound under-allocates but never
    //   overcommits.
    // maxTasksPerExecutor() also populates isCoresLimitKnown.
    val maxTasks = rp.maxTasksPerExecutor(sc.conf)
    val taskCpus = ResourceProfile.getTaskCpusOrDefaultForProfile(rp, sc.conf)
    val knownCores = if (rp.isCoresLimitKnown) {
      Some(rp.getExecutorCores.getOrElse(sc.conf.get(config.EXECUTOR_CORES)))
    } else {
      rp.getExecutorCores
    }
    val limitedByCustomResource = {
      val limiting = rp.limitingResource(sc.conf)
      limiting.nonEmpty && limiting != CPUS
    }
    val sharedExecutor = !Utils.isDynamicAllocationEnabled(sc.conf) &&
      (rp.id == DEFAULT_RESOURCE_PROFILE_ID || rp.isInstanceOf[TaskResourceProfile])
    val maxTasksToPropagate = if (sharedExecutor) {
      knownCores.map { c =>
        ResourceProfile.numMemoryShareSlotsCeil(CpuAmount.normalize(BigDecimal(c)), taskCpus)
      }
    } else if (rp.isCoresLimitKnown) {
      Some(maxTasks)
    } else if (limitedByCustomResource) {
      val coresBasedMaxTasks = knownCores.map { c =>
        ResourceProfile.numTasksBasedOnCores(CpuAmount.normalize(BigDecimal(c)), taskCpus)
      }
      Some(coresBasedMaxTasks.fold(maxTasks)(math.min(maxTasks, _)))
    } else {
      None
    }
    maxTasksToPropagate.foreach { n =>
      properties.setProperty(MAX_TASKS_PER_EXECUTOR_LOCAL_PROPERTY, n.toString)
    }
  }

  /**
   * If push based shuffle is enabled, set the shuffle services to be used for the given
   * shuffle map stage for block push/merge.
   *
   * Even with dynamic resource allocation kicking in and significantly reducing the number
   * of available active executors, we would still be able to get sufficient shuffle service
   * locations for block push/merge by getting the historical locations of past executors.
   */
  private def prepareShuffleServicesForShuffleMapStage(stage: ShuffleMapStage): Unit = {
    assert(stage.shuffleDep.shuffleMergeAllowed && !stage.shuffleDep.isShuffleMergeFinalizedMarked)
    configureShufflePushMergerLocations(stage)

    val shuffleId = stage.shuffleDep.shuffleId
    val shuffleMergeId = stage.shuffleDep.shuffleMergeId
    if (stage.shuffleDep.shuffleMergeEnabled) {
      logInfo(log"Shuffle merge enabled before starting the stage for ${MDC(STAGE, stage)}" +
        log" with shuffle ${MDC(SHUFFLE_ID, shuffleId)} and shuffle merge" +
        log" ${MDC(SHUFFLE_MERGE_ID, shuffleMergeId)} with" +
        log" ${MDC(NUM_MERGER_LOCATIONS, stage.shuffleDep.getMergerLocs.size.toString)} merger locations")
    } else {
      logInfo(log"Shuffle merge disabled for ${MDC(STAGE, stage)} with " +
        log"shuffle ${MDC(SHUFFLE_ID, shuffleId)} and " +
        log"shuffle merge ${MDC(SHUFFLE_MERGE_ID, shuffleMergeId)}, " +
        log"but can get enabled later adaptively once enough " +
        log"mergers are available")
    }
  }

  /**
   * Returns true when this just-completed shuffle map task should have its output corrupted by
   * the test-only fetch-failure injection. We corrupt only the partition-0 task, and only on
   * the stage attempt that first successfully completes partition 0 - latched into
   * injectShuffleFetchFailuresCorruptedAttempt. Recomputes (later attempts) of that partition
   * are left clean so the consumer can make progress on its retry. The latch is per-shuffle,
   * so non-leaf stages whose earlier attempts failed on fetch from upstream are still
   * corrupted on their first successful attempt.
   */
  private def shouldCorruptShuffleOutputForTest(shuffleId: Int, task: Task[_]): Boolean = {
    if (task.partitionId != 0) return false
    ensureInjectShuffleFetchFailuresCleanerListenerForTest()
    val recorded = injectShuffleFetchFailuresCorruptedAttempt.computeIfAbsent(
      shuffleId, _ => task.stageAttemptId)
    recorded == task.stageAttemptId
  }

  /**
   * Apply the test-only fetch-failure injection to this just-completed map task: with
   * DOWNSTREAM_DELAY > 0 record the (mapId, original location) so
   * maybeApplyDelayedCorruptionForTest can corrupt it later, otherwise update the MapStatus
   * location to an invalid block manager id inline.
   */
  private def corruptShuffleOutputForTest(shuffleId: Int, status: MapStatus): Unit = {
    val downstreamDelay =
      sc.conf.get(config.Tests.INJECT_SHUFFLE_FETCH_FAILURES_DOWNSTREAM_DELAY)
    if (downstreamDelay > 0) {
      injectShuffleFetchFailuresPendingDelayedCorruption.put(
        shuffleId, (status.mapId, status.location))
    } else {
      status.updateLocation(injectShuffleFetchFailuresInvalidBlockManagerId(status.location))
    }
  }

  /**
   * For INJECT_SHUFFLE_FORCE_CHECKSUM_MISMATCH_ON_RECOMPUTE: returns true when this shuffle map
   * task is the recompute of a partition whose previous successful attempt was the one corrupted
   * by INJECT_SHUFFLE_FETCH_FAILURES. Forcing the mismatch on the recompute drives the rollback
   * path - downstream ShuffleMapStages get cleaned up and re-run fully, downstream ResultStages
   * are aborted.
   */
  private def isForcedChecksumMismatchForTest(shuffleId: Int, task: Task[_]): Boolean = {
    if (!sc.conf.get(config.Tests.INJECT_SHUFFLE_FORCE_CHECKSUM_MISMATCH_ON_RECOMPUTE)) return false
    if (task.partitionId != 0) return false
    val recorded =
      injectShuffleFetchFailuresCorruptedAttempt.getOrDefault(shuffleId, -1)
    recorded >= 0 && recorded != task.stageAttemptId
  }

  /**
   * Apply the deferred mapper-0 corruption (configured via
   * INJECT_SHUFFLE_FETCH_FAILURES_DOWNSTREAM_DELAY for ShuffleMapStage consumers and
   * INJECT_SHUFFLE_FETCH_FAILURES_RESULT_STAGE_DELAY for ResultStage consumers) when enough
   * consumer tasks have succeeded. Walks the just-completed stage's direct shuffle parents,
   * increments the per-shuffle consumer-success counter, and corrupts the registered MapStatus
   * when the counter reaches the configured delay.
   */
  private def maybeApplyDelayedCorruptionForTest(stage: Stage): Unit = {
    if (!sc.conf.get(config.Tests.INJECT_SHUFFLE_FETCH_FAILURES)) return
    if (injectShuffleFetchFailuresPendingDelayedCorruption.isEmpty) return
    val isResultStage = stage.isInstanceOf[ResultStage]
    val delay = if (isResultStage) {
      sc.conf.get(config.Tests.INJECT_SHUFFLE_FETCH_FAILURES_RESULT_STAGE_DELAY)
    } else {
      sc.conf.get(config.Tests.INJECT_SHUFFLE_FETCH_FAILURES_DOWNSTREAM_DELAY)
    }
    if (delay <= 0) return  // delay == 0 was already handled at submission time

    val parentShuffleIds = stage.parents.collect {
      case sms: ShuffleMapStage => sms.shuffleDep.shuffleId
    }
    parentShuffleIds.foreach { shuffleId =>
      if (injectShuffleFetchFailuresPendingDelayedCorruption.containsKey(shuffleId)) {
        val newCount = injectShuffleFetchFailuresDownstreamSuccessCount.merge(shuffleId, 1, _ + _)
        if (newCount >= delay) {
          val (mapId, originalLocation) =
            injectShuffleFetchFailuresPendingDelayedCorruption.remove(shuffleId)
          mapOutputTracker.updateMapOutput(
            shuffleId, mapId, injectShuffleFetchFailuresInvalidBlockManagerId(originalLocation))
          // Bump the epoch so any executor that already fetched this shuffle's statuses
          // re-fetches them; updateMapOutput on its own only invalidates the driver-side
          // serialized cache.
          mapOutputTracker.incrementEpoch()
          logInfo(log"Test injection: corrupted mapper-0 of shuffle " +
            log"${MDC(SHUFFLE_ID, shuffleId)} after ${MDC(COUNT, newCount)} downstream " +
            log"consumer successes")
        }
      }
    }
  }

  /**
   * For INJECT_SHUFFLE_FETCH_FAILURES_RESULT_STAGE_DELAY = 0: when a ResultStage is about to
   * dispatch tasks, fire any pending mapper-0 corruption for its direct shuffle parents
   * BEFORE result tasks start. This keeps the result stage at zero finished tasks when
   * INJECT_SHUFFLE_FORCE_CHECKSUM_MISMATCH_ON_RECOMPUTE later triggers `rollbackSucceedingStages`,
   * so the rollback path does not abort a partially-finished result stage.
   */
  private def maybePreemptiveCorruptionForResultStage(stage: Stage): Unit = {
    if (!stage.isInstanceOf[ResultStage]) return
    if (!sc.conf.get(config.Tests.INJECT_SHUFFLE_FETCH_FAILURES)) return
    if (sc.conf.get(config.Tests.INJECT_SHUFFLE_FETCH_FAILURES_RESULT_STAGE_DELAY) > 0) return
    if (injectShuffleFetchFailuresPendingDelayedCorruption.isEmpty) return

    val parentShuffleIds = stage.parents.collect {
      case sms: ShuffleMapStage => sms.shuffleDep.shuffleId
    }
    parentShuffleIds.foreach { shuffleId =>
      if (injectShuffleFetchFailuresPendingDelayedCorruption.containsKey(shuffleId)) {
        val (mapId, originalLocation) =
          injectShuffleFetchFailuresPendingDelayedCorruption.remove(shuffleId)
        mapOutputTracker.updateMapOutput(
          shuffleId, mapId, injectShuffleFetchFailuresInvalidBlockManagerId(originalLocation))
        // Bump the epoch so any executor that already fetched this shuffle's statuses
        // re-fetches them; updateMapOutput on its own only invalidates the driver-side
        // serialized cache.
        mapOutputTracker.incrementEpoch()
        logInfo(log"Test injection: corrupted mapper-0 of shuffle " +
          log"${MDC(SHUFFLE_ID, shuffleId)} before result-stage submission")
      }
    }
  }

  private def configureShufflePushMergerLocations(stage: ShuffleMapStage): Unit = {
    if (stage.shuffleDep.getMergerLocs.nonEmpty) return
    val mergerLocs = sc.schedulerBackend.getShufflePushMergerLocations(
      stage.shuffleDep.partitioner.numPartitions, stage.resourceProfileId)
    if (mergerLocs.nonEmpty) {
      stage.shuffleDep.setMergerLocs(mergerLocs)
      mapOutputTracker.registerShufflePushMergerLocations(stage.shuffleDep.shuffleId, mergerLocs)
      logDebug(s"Shuffle merge locations for shuffle ${stage.shuffleDep.shuffleId} with" +
        s" shuffle merge ${stage.shuffleDep.shuffleMergeId} is" +
        s" ${stage.shuffleDep.getMergerLocs.map(_.host).mkString(", ")}")
    }
  }

  /** Called when stage's parents are available and we can now do its task. */
  private def submitMissingTasks(stage: Stage, jobId: Int): Unit = {
    logDebug("submitMissingTasks(" + stage + ")")

    if (Utils.isTesting) {
      maybePreemptiveCorruptionForResultStage(stage)
    }

    // For statically indeterminate stages being retried, we trigger rollback BEFORE task
    // submission. This is more efficient than deferring to task completion because:
    // 1. It avoids submitting a partial stage that would need to be cancelled
    // 2. It ensures findMissingPartitions() returns ALL partitions for the retry
    //
    // For runtime detection (checksum mismatch), we must defer to task completion because
    // we don't know the stage is indeterminate until we see the checksum differ.
    stage match {
      case sms: ShuffleMapStage if !sms.isAvailable =>
        if (sms.isStaticallyIndeterminate &&
            !sms.shuffleDep.checksumMismatchFullRetryEnabled &&
            sms.getNextAttemptId > 0) {
          // The `rollbackCurrentStage = true` parameter ensures the current submitting stage
          // is included in the cleanup for a fresh start: clearing its shuffle outputs, marking
          // old task results to be ignored, and creating a new shuffle merge state for the
          // upcoming retry.
          rollbackSucceedingStages(sms, rollbackCurrentStage = true)
          if (!stageIdToStage.contains(stage.id)) {
            logInfo(log"All jobs depending on the indeterminate stage " +
              log"(${MDC(STAGE_ID, stage.id)}) were aborted so this stage is not needed anymore.")
            return
          }
        }
      case _ =>
    }

    // Figure out the indexes of partition ids to compute.
    val partitionsToCompute: Seq[Int] = stage.findMissingPartitions()

    // Use the scheduling pool, job group, description, etc. from an ActiveJob associated
    // with this Stage. Clone it per stage so the profile-specific values written by
    // addPySparkConfigsToProperties below don't leak -- through the shared, mutable job
    // Properties instance passed to every task and TaskSet of the job -- into sibling stages
    // of the same job that use a different resource profile. Job properties may be null when
    // a job is submitted to the scheduler directly (e.g. in tests); materialize an empty map
    // since the stage-local resource values are always written.
    val properties = Option(Utils.cloneProperties(jobIdToActiveJob(jobId).properties))
      .getOrElse(new Properties())
    addPySparkConfigsToProperties(stage, properties)

    // For a pipelined PRODUCER stage, tell its tasks which of its reduce partitions the job
    // actually reads. The in-process channel writer drops records routed to partitions no
    // consumer will drain -- otherwise a partial-read job (LIMIT / executeTake reads a subset)
    // fills the unread partitions' bounded queues and deadlocks the writer. The result stage
    // is created before submitStage, so its partitions are known here.
    //
    // The live set is per-SHUFFLE-EDGE, not per-job: it is the reduce partitions the consumer of
    // THIS shuffle reads. liveReduceSet computes it by walking the narrow chain from the result
    // RDD down to this shuffle, threading the read partition subset through each dependency's
    // getParents. A MIDDLE pipelined exchange in a chain (e.g. a subquery's hash below a
    // single-partition agg) is consumed by another map stage that reads ALL its partitions, and
    // its shuffle is not narrow-reachable from the result RDD (an intervening shuffle blocks the
    // walk), so liveReduceSet returns None and the property is left unset -- fully live -- which
    // is correct. See the None handling below for the fail-fast case.
    stage match {
      case sms: ShuffleMapStage
          if isPipelinedProducer(stage) && pipelinedManagerWantsLiveReduceHints =>
        val resultStage = jobIdToActiveJob.get(jobId).map(_.finalStage)
          .collect { case rs: ResultStage => rs }
        resultStage.foreach { rs =>
          // Tell this pipelined producer's tasks which of ITS reduce partitions the job's readers
          // will actually drain, so the writer can drop records routed to partitions no consumer
          // reads (a partial read -- LIMIT / executeTake -- runs only a subset of the result
          // stage's partitions; feeding the rest fills their bounded queues and deadlocks the
          // writer). This is the reduce-partition set the result stage's partition subset maps to
          // through the narrow chain down to this shuffle (see liveReduceSet).
          liveReduceSet(rs.rdd, rs.partitions.toSet, sms.shuffleDep.shuffleId) match {
            case Some(reduceSet) =>
              properties.setProperty(
                SparkContext.SPARK_PIPELINED_LIVE_REDUCE_PARTITIONS,
                reduceSet.toArray.sorted.mkString(","))
            case None =>
              // liveReduceSet is None in two very different situations:
              //
              //  (a) the result stage does NOT narrow-reach THIS shuffle -- a MIDDLE pipelined
              //      exchange in a chain, whose shuffle sits below an intervening shuffle the
              //      narrow walk cannot cross. Its consumer (the next map stage) reads ALL of its
              //      reduce partitions, so it must stay fully live. Leave the property unset
              //      regardless of partial vs full read -- never fail here.
              //
              //  (b) the result stage DOES narrow-reach this shuffle but the mapping is
              //      uncomputable (a non-identity reader spec, or an unrecognized narrow edge on
              //      the reaching path). For a FULL read that is safe (all partitions get a
              //      reader, all-live drops nothing). For a PARTIAL read it is the one unsafe
              //      case: the writer would feed reduce partitions with no reader and hang.
              //
              // Only (b) with a partial read fails fast; every other None leaves it fully live.
              val reaches =
                rddReachesShuffle(rs.rdd, sms.shuffleDep.shuffleId).getOrElse(rs.rdd, false)
              val partialRead = rs.partitions.length < rs.rdd.partitions.length
              if (reaches && partialRead) {
                abortStage(sms, "Pipelined shuffle cannot determine the live reduce-partition " +
                  "set for a partial read (LIMIT/take) through this plan shape; disable " +
                  "spark.sql.shuffle.localPipelined.enabled for this query.", None)
                return
              }
          }
        }
      case _ =>
    }

    runningStages += stage
    // SparkListenerStageSubmitted should be posted before testing whether tasks are
    // serializable. If tasks are not serializable, a SparkListenerStageCompleted event
    // will be posted, which should always come after a corresponding SparkListenerStageSubmitted
    // event.
    stage match {
      case s: ShuffleMapStage =>
        outputCommitCoordinator.stageStart(stage = s.id, maxPartitionId = s.numPartitions - 1)
        // Only generate merger location for a given shuffle dependency once.
        if (s.shuffleDep.shuffleMergeAllowed) {
          if (!s.shuffleDep.isShuffleMergeFinalizedMarked) {
            prepareShuffleServicesForShuffleMapStage(s)
          } else {
            // Disable Shuffle merge for the retry/reuse of the same shuffle dependency if it has
            // already been merge finalized. If the shuffle dependency was previously assigned
            // merger locations but the corresponding shuffle map stage did not complete
            // successfully, we would still enable push for its retry.
            s.shuffleDep.setShuffleMergeAllowed(false)
            logInfo(log"Push-based shuffle disabled for ${MDC(STAGE, stage)} " +
              log"(${MDC(STAGE_NAME, stage.name)}) since it is already shuffle merge finalized")
          }
        }
      case s: ResultStage =>
        outputCommitCoordinator.stageStart(
          stage = s.id, maxPartitionId = s.rdd.partitions.length - 1)
    }
    val taskIdToLocations: Map[Int, Seq[TaskLocation]] = try {
      stage match {
        case s: ShuffleMapStage =>
          partitionsToCompute.map { id => (id, getPreferredLocs(stage.rdd, id))}.toMap
        case s: ResultStage =>
          partitionsToCompute.map { id =>
            val p = s.partitions(id)
            (id, getPreferredLocs(stage.rdd, p))
          }.toMap
      }
    } catch {
      case NonFatal(e) =>
        stage.makeNewStageAttempt(partitionsToCompute.size)
        listenerBus.post(SparkListenerStageSubmitted(stage.latestInfo,
          Utils.cloneProperties(properties)))
        abortStage(stage, s"Task creation failed: $e\n${Utils.exceptionString(e)}", Some(e))
        runningStages -= stage
        return
    }

    stage.makeNewStageAttempt(partitionsToCompute.size, taskIdToLocations.values.toSeq)

    // If there are tasks to execute, record the submission time of the stage. Otherwise,
    // post the event without the submission time, which indicates that this stage was
    // skipped.
    if (partitionsToCompute.nonEmpty) {
      stage.latestInfo.submissionTime = Some(clock.getTimeMillis())
    }
    listenerBus.post(SparkListenerStageSubmitted(stage.latestInfo,
      Utils.cloneProperties(properties)))

    // TODO: Maybe we can keep the taskBinary in Stage to avoid serializing it multiple times.
    // Broadcasted binary for the task, used to dispatch tasks to executors. Note that we broadcast
    // the serialized copy of the RDD and for each task we will deserialize it, which means each
    // task gets a different copy of the RDD. This provides stronger isolation between tasks that
    // might modify state of objects referenced in their closures. This is necessary in Hadoop
    // where the JobConf/Configuration object is not thread-safe.
    var taskBinary: Broadcast[Array[Byte]] = null
    var partitions: Array[Partition] = null
    try {
      // For ShuffleMapTask, serialize and broadcast (rdd, shuffleDep).
      // For ResultTask, serialize and broadcast (rdd, func).
      var taskBinaryBytes: Array[Byte] = null
      // taskBinaryBytes and partitions are both effected by the checkpoint status. We need
      // this synchronization in case another concurrent job is checkpointing this RDD, so we get a
      // consistent view of both variables.
      RDDCheckpointData.synchronized {
        taskBinaryBytes = stage match {
          case stage: ShuffleMapStage =>
            JavaUtils.bufferToArray(
              closureSerializer.serialize((stage.rdd, stage.shuffleDep): AnyRef))
          case stage: ResultStage =>
            JavaUtils.bufferToArray(closureSerializer.serialize((stage.rdd, stage.func): AnyRef))
        }

        partitions = stage.rdd.partitions
      }

      if (taskBinaryBytes.length > TaskSetManager.TASK_SIZE_TO_WARN_KIB * 1024) {
        logWarning(log"Broadcasting large task binary with size " +
          log"${MDC(NUM_BYTES, Utils.bytesToString(taskBinaryBytes.length))}")
      }
      taskBinary = sc.broadcast(taskBinaryBytes)
    } catch {
      // In the case of a failure during serialization, abort the stage.
      case e: NotSerializableException =>
        abortStage(stage, "Task not serializable: " + e.toString, Some(e))
        runningStages -= stage

        // Abort execution
        return
      case e: OutOfMemoryError if Utils.isJavaArraySizeLimitExceeded(e) =>
        // The task binary is too large for a Java array. Report it with a user-facing error and
        // without the OutOfMemoryError as cause, so it is not mistaken for heap exhaustion.
        val failure = JavaArraySizeLimitExceeded.forTaskBinary(e, stage.id)
        logError(log"Failed to serialize the task binary of ${MDC(STAGE, stage)} because it " +
          log"exceeded Java's maximum array size: ${MDC(ERROR, failure.jvmMessage)}")
        abortStage(stage, failure.getMessage, Some(failure))
        runningStages -= stage

        // Abort execution
        return
      case e: Throwable =>
        abortStage(stage, s"Task serialization failed: $e\n${Utils.exceptionString(e)}", Some(e))
        runningStages -= stage

        // Abort execution
        return
    }

    val artifacts = jobIdToActiveJob(jobId).artifacts

    val tasks: Seq[Task[_]] = try {
      val serializedTaskMetrics = closureSerializer.serialize(stage.latestInfo.taskMetrics).array()
      stage match {
        case stage: ShuffleMapStage =>
          stage.pendingPartitions.clear()
          partitionsToCompute.map { id =>
            val locs = taskIdToLocations(id)
            val part = partitions(id)
            stage.pendingPartitions += id
            new ShuffleMapTask(stage.id, stage.latestInfo.attemptNumber(), taskBinary,
              part, stage.numPartitions, locs, artifacts, properties, serializedTaskMetrics,
              Option(jobId), Option(sc.applicationId), sc.applicationAttemptId,
              stage.rdd.isBarrier())
          }

        case stage: ResultStage =>
          partitionsToCompute.map { id =>
            val p: Int = stage.partitions(id)
            val part = partitions(p)
            val locs = taskIdToLocations(id)
            new ResultTask(stage.id, stage.latestInfo.attemptNumber(),
              taskBinary, part, stage.numPartitions, locs, id, artifacts, properties,
              serializedTaskMetrics, Option(jobId), Option(sc.applicationId),
              sc.applicationAttemptId, stage.rdd.isBarrier())
          }
      }
    } catch {
      case NonFatal(e) =>
        abortStage(stage, s"Task creation failed: $e\n${Utils.exceptionString(e)}", Some(e))
        runningStages -= stage
        return
    }

    if (tasks.nonEmpty) {
      logInfo(log"Submitting ${MDC(NUM_TASKS, tasks.size)} missing tasks from " +
        log"${MDC(STAGE, stage)} (${MDC(RDD_ID, stage.rdd)}) (first 15 tasks are " +
        log"for partitions ${MDC(PARTITION_IDS, tasks.take(15).map(_.partitionId))})")
      val shuffleId = stage match {
        case s: ShuffleMapStage => Some(s.shuffleDep.shuffleId)
        case _: ResultStage => None
      }

      // Only a job that uses a pipelined shuffle can have a pipelined-group member; gate the
      // group-membership graph walk on that cheap per-job flag so a regular job pays nothing here.
      val isPipelined = jobIdToActiveJob.get(jobId).exists(_.hasPipelinedDependency) &&
        isPipelinedGroupMember(stage)
      taskScheduler.submitTasks(new TaskSet(
        tasks.toArray, stage.id, stage.latestInfo.attemptNumber(), jobId, properties,
        stage.resourceProfileId, shuffleId, isPipelined = isPipelined))
    } else {
      // Because we posted SparkListenerStageSubmitted earlier, we should mark
      // the stage as completed here in case there are no tasks to run
      stage match {
        case stage: ShuffleMapStage =>
          logDebug(s"Stage ${stage} is actually done; " +
              s"(available: ${stage.isAvailable}," +
              s"available outputs: ${stage.numAvailableOutputs}," +
              s"partitions: ${stage.numPartitions})")
          if (!stage.shuffleDep.isShuffleMergeFinalizedMarked &&
            stage.shuffleDep.getMergerLocs.nonEmpty) {
            checkAndScheduleShuffleMergeFinalize(stage)
          } else {
            processShuffleMapStageCompletion(stage)
          }
        case stage : ResultStage =>
          logDebug(s"Stage ${stage} is actually done; (partitions: ${stage.numPartitions})")
          markStageAsFinished(stage)
          submitWaitingChildStages(stage)
      }
    }
  }

  /**
   * Merge local values from a task into the corresponding accumulators previously registered
   * here on the driver.
   *
   * Although accumulators themselves are not thread-safe, this method is called only from one
   * thread, the one that runs the scheduling loop. This means we only handle one task
   * completion event at a time so we don't need to worry about locking the accumulators.
   * This still doesn't stop the caller from updating the accumulator outside the scheduler,
   * but that's not our problem since there's nothing we can do about that.
   */
  private def updateAccumulators(event: CompletionEvent): Unit = {
    val task = event.task
    val stage = stageIdToStage(task.stageId)

    event.accumUpdates.foreach { updates =>
      val id = updates.id
      try {
        // Find the corresponding accumulator on the driver and update it
        val acc: AccumulatorV2[Any, Any] = {
          val accum = AccumulatorContext.getOrNull(id)
          if (accum == null) {
            throw SparkCoreErrors.accessNonExistentAccumulatorError(id)
          }
          accum.asInstanceOf[AccumulatorV2[Any, Any]]
        }
        acc.merge(updates.asInstanceOf[AccumulatorV2[Any, Any]])
        if (acc.isInstanceOf[LastAttemptAccumulator[_, _, _]]) {
          acc.asInstanceOf[LastAttemptAccumulator[_, _, _]].mergeLastAttempt(
            updates, stage.rdd, event.taskInfo,
            task.stageId, task.stageAttemptId, task.localProperties)
        }
        // To avoid UI cruft, ignore cases where value wasn't updated
        if (acc.name.isDefined && !updates.isZero) {
          stage.latestInfo.accumulables(id) = acc.toInfo(None, Some(acc.value))
          event.taskInfo.setAccumulables(
            acc.toInfo(Some(updates.value), Some(acc.value)) +: event.taskInfo.accumulables)
        }
      } catch {
        case NonFatal(e) =>
          // Log the class name to make it easy to find the bad implementation
          val accumClassName = AccumulatorContext.get(id) match {
            case Some(accum) => accum.getClass.getName
            case None => "Unknown class"
          }
              logError(
                log"Failed to update accumulator ${MDC(ACCUMULATOR_ID, id)} " +
                log"(${MDC(CLASS_NAME, accumClassName)}) for task " +
                log"${MDC(PARTITION_ID, task.partitionId)}", e)
      }
    }
  }

  private def postTaskEnd(event: CompletionEvent): Unit = {
    val taskMetrics: TaskMetrics =
      if (event.accumUpdates.nonEmpty) {
        try {
          TaskMetrics.fromAccumulators(event.accumUpdates)
        } catch {
          case NonFatal(e) =>
            val taskId = event.taskInfo.taskId
            logError(
              log"Error when attempting to reconstruct metrics for task ${MDC(TASK_ID, taskId)}",
              e)
            null
        }
      } else {
        null
      }

    listenerBus.post(SparkListenerTaskEnd(event.task.stageId, event.task.stageAttemptId,
      Utils.getFormattedClassName(event.task), event.reason, event.taskInfo,
      new ExecutorMetrics(event.metricPeaks), taskMetrics))
  }

  /**
   * Check [[SparkContext.SPARK_JOB_INTERRUPT_ON_CANCEL]] in job properties to see if we should
   * interrupt running tasks. Returns `false` if the property value is not a boolean value
   */
  private def shouldInterruptTaskThread(job: ActiveJob): Boolean = {
    if (job.properties == null) {
      false
    } else {
      val shouldInterruptThread =
        job.properties.getProperty(SparkContext.SPARK_JOB_INTERRUPT_ON_CANCEL, "false")
      try {
        shouldInterruptThread.toBoolean
      } catch {
        case e: IllegalArgumentException =>
          logWarning(log"${MDC(CONFIG, SparkContext.SPARK_JOB_INTERRUPT_ON_CANCEL)} " +
            log"in Job ${MDC(JOB_ID, job.jobId)} " +
            log"is invalid: ${MDC(CONFIG2, shouldInterruptThread)}. " +
            log"Using 'false' instead", e)
          false
      }
    }
  }

  private[scheduler] def checkAndScheduleShuffleMergeFinalize(
      shuffleStage: ShuffleMapStage): Unit = {
    // Check if a finalize task has already been scheduled. This is to prevent scenarios
    // where we don't schedule multiple shuffle merge finalization which can happen due to
    // stage retry or shufflePushMinRatio is already hit etc.
    if (shuffleStage.shuffleDep.getFinalizeTask.isEmpty) {
      // 1. Stage indeterminate and some map outputs are not available - finalize
      // immediately without registering shuffle merge results.
      // 2. Stage determinate and some map outputs are not available - decide to
      // register merge results based on map outputs size available and
      // shuffleMergeWaitMinSizeThreshold.
      // 3. All shuffle outputs available - decide to register merge results based
      // on map outputs size available and shuffleMergeWaitMinSizeThreshold.
      val totalSize = {
        lazy val computedTotalSize =
          mapOutputTracker.getStatistics(shuffleStage.shuffleDep).
            bytesByPartitionId.filter(_ > 0).sum
        if (shuffleStage.isAvailable) {
          computedTotalSize
        } else {
          // For indeterminate stages, don't use partial merge results as the stage output
          // may change on retry
          if (shuffleStage.isStaticallyIndeterminate) {
            0L
          } else {
            computedTotalSize
          }
        }
      }

      if (totalSize < shuffleMergeWaitMinSizeThreshold) {
        scheduleShuffleMergeFinalize(shuffleStage, delay = 0, registerMergeResults = false)
      } else {
        scheduleShuffleMergeFinalize(shuffleStage, shuffleMergeFinalizeWaitSec)
      }
    }
  }

  /**
   * If a map stage is non-deterministic, the map tasks of the stage may return different result
   * when re-try. To make sure data correctness, we need to clean up shuffles to make sure succeeding
   * stages will be resubmitted and re-try all the tasks, as the input data may be changed after
   * the map tasks are re-tried. For stages where rollback and retry all tasks are not possible,
   * we will need to abort the stages.
   *
   * @return true if the corresponding active jobs are not aborted and will continue to run after rollback, otherwise false
   */
  private[scheduler] def rollbackSucceedingStages(
      mapStage: ShuffleMapStage,
      rollbackCurrentStage: Boolean = false): Boolean = {
    val stagesToRollback = if (rollbackCurrentStage) {
      collectSucceedingStages(mapStage)
    } else {
      collectSucceedingStages(mapStage).filterNot(_ == mapStage)
    }
    logInfo(log"Found succeeding stages ${MDC(STAGES, stagesToRollback)} of " +
      log"shuffle checksum mismatch stage ${MDC(STAGE, mapStage)} in active jobs")
    val stagesCanRollback = filterAndAbortUnrollbackableStages(stagesToRollback)

    // stages which cannot be rolled back were aborted which leads to removing the
    // the dependant job(s) from the active jobs set, there could be no active jobs
    // left depending on the indeterminate stage and hence no need to roll back any stages.
    val numActiveJobsWithStageAfterRollback =
      activeJobs.count(job => stagesToRollback.contains(job.finalStage))
    val hasActiveJobs = numActiveJobsWithStageAfterRollback > 0
    if (!hasActiveJobs) {
      logInfo(log"All jobs depending on the indeterminate stage " +
        log"(${MDC(STAGE_ID, mapStage.id)}) were aborted.")
    } else {
      // Mark rollback attempt to identify elder attempts which could consume inconsistent data,
      // the results from these attempts should be ignored.
      // Rollback the running stages first to avoid triggering more fetch failures.
      stagesToRollback.toSeq.sortBy(!runningStages.contains(_)).foreach {
        case sms: ShuffleMapStage =>
          // Iterate over the stages to rollback and checking whether the stage has been rolled back
          // for the current attempt to avoid rolling back the same stage attempt multiple times.
          val alreadyRollingBack =
            sms.maxAttemptIdToIgnore.contains(sms.latestInfo.attemptNumber())
          if (sms.getNextAttemptId > 0 && !alreadyRollingBack) {
            rollbackShuffleMapStage(sms, "rolling back due to indeterminate " +
              s"output of shuffle map stage $mapStage")
            sms.markAsRollingBack()
          }

        case rs: ResultStage =>
          rs.markAsRollingBack()
      }

      logInfo(log"The shuffle map stage ${MDC(STAGE, mapStage)} with indeterminate output " +
        log"was retried, we will roll back and rerun its succeeding " +
        log"stages: ${MDC(STAGES, stagesCanRollback)}")
    }
    // Whether there are still active jobs which need to be processed
    hasActiveJobs
  }

  private def getCompletedJobsFromSameQuery(mapStage: ShuffleMapStage): Array[ActiveJob] = {
    import scala.jdk.CollectionConverters._
    val executionIds = mapStage
      .jobIds
      .flatMap(jobId => Option(jobIdToQueryExecutionId.get(jobId)))
    if (executionIds.size > 1) {
      logWarning(log"There are multiple queries reuse the same stage: ${MDC(STAGE, mapStage)}")
    }
    executionIds
      .flatMap(qeId => Option(activeQueryToJobs.get(qeId)).map(_.asScala).getOrElse(Set.empty))
      .diff(activeJobs)
      .toArray
      .sortBy(_.jobId)
  }

  private def abortSucceedingFinalStages(mapStage: ShuffleMapStage, reason: String): Unit = {
    val jobFinalStages = activeJobs.map(_.finalStage).toSet

    collectSucceedingStages(mapStage)
      .intersect(jobFinalStages)
      .foreach { stage =>
        // Abort stage will fail the jobs depending on it, cleaning up the stages for these jobs:
        // 1. cancel running stages
        // 2. clean up the stages from DAGScheduler if no active jobs depending on them, waiting
        //    stages will be removed and won't be submitted.
        // As we abort all the succeeding active jobs, all the succeeding stages should be
        // cleaned up.
        abortStage(stage, reason, exception = None)
      }
  }

  // In rollbackSucceedingStages, we assume that the jobs are independent even if they reuse
  // the same shuffle. If an active job hits fetch failure and keeps retrying upstream stages
  // cascadingly, and a shuffle checksum mismatch is detected, these retried stages will be
  // fully rolled back if possible, or the job will be aborted. However, we won't do anything for
  // the other active jobs.
  //
  // For SQL query execution, all the jobs from the same query are related as they all contribute
  // to the query result in some ways. For example, the jobs for subquery expressions are not part
  // of the main query RDD, but they are still related. We need to guarantee the consistency of all
  // the jobs, which means if a shuffle stage hits checksum mismatch, all its downstream stages in
  // all the jobs of the same query execution should be rolled back if possible.
  //
  // This method does:
  // 1. Find all the jobs triggered by the same query execution including the completed ones.
  // 2. Find all the succeeding stages of the checksum mismatch shuffle stage based on shuffle id
  //    as stage can be different in different jobs even they share the same shuffle.
  // 3. Abort succeeding stages if their leaf result stages have started running.
  // 4. Clean up shuffle outputs of the checksum mismatched shuffle stages which are available to
  //    make sure all these stages would be resubmitted and fully retied.
  // 5. Cancel running shuffle map stages and resubmit.
  private[scheduler] def rollbackSucceedingStagesForQuery(mapStage: ShuffleMapStage): Unit = {
    // Find the completed jobs triggered by the same query execution.
    val completedJobs = getCompletedJobsFromSameQuery(mapStage)
    val succeedingStagesInCompletedJobs =
      collectSucceedingStagesByShuffleId(mapStage, completedJobs)
    logInfo(log"Found succeeding stages ${MDC(STAGES, succeedingStagesInCompletedJobs)} of " +
      log"shuffle checksum mismatch stage ${MDC(STAGE, mapStage)} in completed jobs: (" +
      log"${MDC(JOB_IDS, completedJobs.map(_.jobId).mkString(","))})")

    // Abort all the succeeding final stages in active jobs to fail fast and avoid wasting
    // resources if there are succeeding result stages in completed jobs.
    val completedResultStages =
      succeedingStagesInCompletedJobs.collect { case r: ResultStage => r }
    if (completedResultStages.nonEmpty) {
      val reason = s"cannot rollback completed result stages ${completedResultStages}, " +
        s"please re-run the query to ensure data correctness"
      abortSucceedingFinalStages(mapStage, reason)
      return
    }

    // Rollback the succeeding stages in active jobs. If there are no active jobs left after
    // rollback, we can skip the rollback for completed jobs.
    val hasActiveJobs = rollbackSucceedingStages(mapStage)
    if (hasActiveJobs) {
      // Rollback the shuffle map stages in completed jobs to make sure the completed shuffle
      // map stages would be re-submitted and fully retried.
      succeedingStagesInCompletedJobs.collect { case s: ShuffleMapStage => s }
        .foreach(stage => rollbackShuffleMapStage(stage, "rolling back due to indeterminate " +
          s"output of shuffle map stage $mapStage"))
    } else {
      logInfo(log"All jobs depending on the checksum mismatch stage " +
        log"(${MDC(STAGE_ID, mapStage.id)}) were aborted, skip the rollback.")
    }
  }

  /**
   * Roll back the given shuffle map stage:
   * 1. If the stage is running, cancel the stage and kill all running tasks. Clean up the shuffle
   *    output resubmit it if it's not exceeded max retries.
   * 2. If the stage is not running but having output generated, clean up the shuffle output to
   *    ensure the stage will be re-executed with fully retry.
   *
   * @param sms the shuffle map stage to roll back
   * @param reason the reason for rolling back
   */
  private def rollbackShuffleMapStage(sms: ShuffleMapStage, reason: String): Unit = {
    logInfo(log"Rolling back ${MDC(STAGE, sms)} due to indeterminate rollback")
    val clearShuffle = if (runningStages.contains(sms)) {
      logInfo(log"Stage ${MDC(STAGE, sms)} is running, marking it as failed and " +
        log"resubmit if allowed")
      cancelStageAndTryResubmit(sms, reason)
    } else {
      true
    }

    // Clean up shuffle outputs in case the stage is not aborted to ensure the stage
    // will be re-executed.
    if (clearShuffle) {
      logInfo(log"Cleaning up shuffle for stage ${MDC(STAGE, sms)} to ensure re-execution")
      // A pipelined shuffle is not registered with the MapOutputTracker, so unregistering there
      // would throw ShuffleStatusNotFoundException. Not reachable today -- an indeterminate
      // pipelined producer is rejected up front (checkPipelinedProducerSupported), and a job is
      // all-regular or all-pipelined (mixed rejected), so a pipelined stage is never a succeeding
      // stage of a regular indeterminate producer that rolls back -- but guard defensively, like
      // the pipelined branch on the FetchFailed base path. (A transient pipelined producer cannot
      // be rolled back and recomputed anyway; a genuine member failure fails the group, not this.)
      if (!sms.isPipelined) {
        mapOutputTracker.unregisterAllMapAndMergeOutput(sms.shuffleDep.shuffleId)
        sms.shuffleDep.newShuffleMergeState()
      }
    }
  }

  /**
   * Cancel the give running shuffle map stage, killing all running tasks, resubmit if it doesn't
   * exceed max retries.
   *
   * @param stage the stage to cancel and resubmit
   * @param reason the reason for the operation
   * @return true if the stage is successfully cancelled and resubmitted, otherwise false
   */
  private def cancelStageAndTryResubmit(stage: ShuffleMapStage, reason: String): Boolean = {
    assert(runningStages.contains(stage), "stage must be running to be cancelled and resubmitted")
    try {
      // killAllTaskAttempts will fail if a SchedulerBackend does not implement killTask.
      val job = jobIdToActiveJob.get(stage.firstJobId)
      val shouldInterrupt = job.exists(j => shouldInterruptTaskThread(j))
      taskScheduler.killAllTaskAttempts(stage.id, shouldInterrupt, reason)
    } catch {
      case e: UnsupportedOperationException =>
        logWarning(log"Could not kill all tasks for stage ${MDC(STAGE_ID, stage.id)}", e)
        abortStage(stage, "Rollback failed due to: Not able to kill running tasks for stage " +
          s"$stage (${stage.name})", Some(e))
        return false
    }

    stage.failedAttemptIds.add(stage.latestInfo.attemptNumber())
    val abortReason = stageAbortReason(stage, reason)
    val shouldAbortStage = abortReason.isDefined
    markStageAsFinished(stage, Some(reason), willRetry = !shouldAbortStage)

    if (shouldAbortStage) {
      abortStage(stage,
        s"rollback failed due to: ${abortReason.get}", None)
    } else {
      // In case multiple task failures triggered for a single stage attempt, ensure we only
      // resubmit the failed stage once.
      val noResubmitEnqueued = !failedStages.contains(stage)
      failedStages += stage
      if (noResubmitEnqueued) {
        logInfo(log"Resubmitting ${MDC(FAILED_STAGE, stage)} " +
          log"(${MDC(FAILED_STAGE_NAME, stage.name)}) due to rollback.")
        scheduleResubmit()
      }
    }

    !shouldAbortStage
  }

  /**
   * Responds to a task finishing. This is called inside the event loop so it assumes that it can
   * modify the scheduler's internal state. Use taskEnded() to post a task end event from outside.
   */
  private[scheduler] def handleTaskCompletion(event: CompletionEvent): Unit = {
    handleTaskCompletion(event, replayId = None)
  }

  private[scheduler] def handlePipelinedTaskCompletionReplay(
      replay: PipelinedTaskCompletionReplay): Unit = {
    pipelinedTaskCompletionReplays.get(replay.stageId).flatMap(_.get(replay.replayId))
      .foreach { event =>
        handleTaskCompletion(event, replayId = Some(replay.replayId))
      }
  }

  private def removePipelinedTaskCompletionReplay(
      stageId: Int,
      replayId: Long): Option[CompletionEvent] = {
    pipelinedTaskCompletionReplays.get(stageId).flatMap { events =>
      val removed = events.remove(replayId)
      if (events.isEmpty) {
        pipelinedTaskCompletionReplays -= stageId
      }
      removed
    }
  }

  private def handleTaskCompletion(event: CompletionEvent, replayId: Option[Long]): Unit = {
    val task = event.task
    val stageId = task.stageId

    if (replayId.isEmpty) {
      outputCommitCoordinator.taskCompleted(
        stageId,
        task.stageAttemptId,
        task.partitionId,
        event.taskInfo.attemptNumber, // this is a task attempt number
        event.reason)
    }

    if (!stageIdToStage.contains(task.stageId)) {
      // The stage may have already finished when we get this event -- e.g. maybe it was a
      // speculative task. It is important that we send the TaskEnd event in any case, so listeners
      // are properly notified and can chose to handle it. For instance, some listeners are
      // doing their own accounting and if they don't get the task end event they think
      // tasks are still running when they really aren't.
      postTaskEnd(event)
      replayId.foreach(removePipelinedTaskCompletionReplay(stageId, _))

      // Skip all the actions if the stage has been cancelled.
      return
    }

    val stage = stageIdToStage(task.stageId)

    // Group-observable completion (spec S5): if this stage is a pipelined consumer co-scheduled
    // with a still-running pipelined producer, defer its *successful* completion in full until the
    // producer(s) finish. Buffer the whole CompletionEvent and return before ANY of its side
    // effects run. Buffering the whole event DEFERS all three of those effects -- the accumulator
    // update, the task-end listener event, and stage/job completion -- until the event is replayed;
    // it is NOT just the stage/job-completion bookkeeping that waits. (A listener-visible
    // consequence: a consumer task that finishes ahead of its producer emits no SparkListenerTaskEnd
    // until the producer finishes, so the Spark UI reports that already-succeeded task as still
    // running for the producer's remaining lifetime.) Else a consumer finishing ahead of its
    // producer would advance job completion and cancel the still-running producer (via
    // cancelRunningIndependentStages), or expose its output early.
    // Deferring the entire event is what makes the side effects run exactly ONCE, at replay:
    // releaseDeferredPipelinedConsumers transfers the buffered event to an owned replay once the
    // last producer completes (or drops it if a producer fails, S6). Its queue reference then
    // re-enters here and runs the side effects normally; teardown may claim it instead. This
    // deferral check must therefore precede updateAccumulators and postTaskEnd. Inert
    // for jobs with no pipelined dependency (the map is empty), so the regular path is unchanged.
    if (event.reason == Success && replayId.isEmpty) {
      dependentStageMap.get(stage) match {
        case Some(deferral) if deferral.parents.nonEmpty =>
          logInfo(log"Deferring completion of task ${MDC(TASK_ID, event.taskInfo.taskId)} in " +
            log"pipelined consumer ${MDC(STAGE, stage)} until its producer(s) " +
            log"${MDC(MISSING_PARENT_STAGES, deferral.parents.toSeq)} finish")
          deferral.delayedTaskCompletionEvents += event
          return
        case _ =>
      }
    }

    // Make sure the task's accumulators are updated before any other processing happens, so that
    // we can post a task end event before any jobs or stages are updated. The accumulators are
    // only updated in certain cases.
    event.reason match {
      case Success =>
        task match {
          case rt: ResultTask[_, _] =>
            val resultStage = stage.asInstanceOf[ResultStage]
            resultStage.activeJob match {
              case Some(job) =>
                // Only update the accumulator once for each result task.
                if (!job.finished(rt.outputId)) {
                  updateAccumulators(event)
                }
              case None => // Ignore update if task's job has finished.
            }
          case _ =>
            updateAccumulators(event)
        }
      case _: ExceptionFailure | _: TaskKilled => updateAccumulators(event)
      case _ =>
    }
    if (trackingCacheVisibility) {
      // Update rdd blocks' visibility status.
      blockManagerMaster.updateRDDBlockVisibility(
        event.taskInfo.taskId, visible = event.reason == Success)
    }

    postTaskEnd(event)
    // Retire only after notification, but before result callbacks or terminal stage bookkeeping
    // can drain the remaining completions. The current replay must not be notified twice.
    replayId.foreach(removePipelinedTaskCompletionReplay(stageId, _))

    event.reason match {
      case Success =>
        // An earlier attempt of a stage (which is zombie) may still have running tasks. If these
        // tasks complete, they still count and we can mark the corresponding partitions as
        // finished if the stage is determinate. Here we notify the task scheduler to skip running
        // tasks for the same partition to save resource.

        // Ignore task completion from attempts invalidated by rollback or barrier stage failure.
        val ignoreOldTaskAttempts =
          stage.maxAttemptIdToIgnore.exists(_ >= task.stageAttemptId) ||
            stage.latestFailedBarrierAttemptId.exists(_ >= task.stageAttemptId)

        if (!ignoreOldTaskAttempts && task.stageAttemptId < stage.latestInfo.attemptNumber()) {
          taskScheduler.notifyPartitionCompletion(stageId, task.partitionId)
        }

        if (Utils.isTesting && !ignoreOldTaskAttempts) {
          maybeApplyDelayedCorruptionForTest(stage)
        }

        task match {
          case rt: ResultTask[_, _] =>
            // Cast to ResultStage here because it's part of the ResultTask
            // TODO Refactor this out to a function that accepts a ResultStage
            val resultStage = stage.asInstanceOf[ResultStage]
            resultStage.activeJob match {
              case Some(job) =>
                if (!job.finished(rt.outputId)) {
                  if (ignoreOldTaskAttempts) {
                    val reason = "Task with indeterminate results from old attempt succeeded, " +
                      s"aborting the stage $resultStage to ensure data correctness."
                    abortStage(resultStage, reason, None)
                    return
                  }

                  job.finished(rt.outputId) = true
                  job.numFinished += 1
                  // If the whole job has finished, remove it
                  if (job.numFinished == job.numPartitions) {
                    markStageAsFinished(resultStage)
                    cancelRunningIndependentStages(job, s"Job ${job.jobId} is finished.")
                    cleanupStateForJobAndIndependentStages(job)
                    try {
                      // killAllTaskAttempts will fail if a SchedulerBackend does not implement
                      // killTask.
                      logInfo(log"Job ${MDC(JOB_ID, job.jobId)} is finished. Cancelling " +
                        log"potential speculative or zombie tasks for this job")
                      // ResultStage is only used by this job. It's safe to kill speculative or
                      // zombie tasks in this stage.
                      taskScheduler.killAllTaskAttempts(
                        stageId,
                        shouldInterruptTaskThread(job),
                        reason = "Stage finished")
                    } catch {
                      case e: UnsupportedOperationException =>
                        logWarning(log"Could not cancel tasks " +
                          log"for stage ${MDC(STAGE, stageId)}", e)
                    }
                    listenerBus.post(
                      SparkListenerJobEnd(job.jobId, clock.getTimeMillis(), JobSucceeded))
                  }

                  // taskSucceeded runs some user code that might throw an exception. Make sure
                  // we are resilient against that.
                  try {
                    job.listener.taskSucceeded(rt.outputId, event.result)
                  } catch {
                    case e: Throwable if !Utils.isFatalError(e) =>
                      // TODO: Perhaps we want to mark the resultStage as failed?
                      job.listener.jobFailed(new SparkDriverExecutionException(e))
                  }
                }
              case None =>
                logInfo(log"Ignoring result from ${MDC(RESULT, rt)} because its job has finished")
            }

          case smt: ShuffleMapTask =>
            val shuffleStage = stage.asInstanceOf[ShuffleMapStage]
            if (shuffleStage.isPipelined) {
              // A pipelined shuffle's completed partitions are tracked locally and monotonically on
              // the stage, not in the MapOutputTracker (the reader finds the producer via the
              // streaming transport, not the tracker). See ShuffleMapStage's
              // pipelinedCompletedPartitions scaladoc for why -- the crux of avoiding the
              // streaming-writer resubmit hang. Checksum-mismatch detection does not apply (a
              // dependency never enables checksum retry -- see PipelinedShuffleDependency).
              //
              // Record the partition and decrement pendingPartitions UNCONDITIONALLY -- outside the
              // `!ignoreOldTaskAttempts` and bogus-epoch guards that gate a regular shuffle. Both
              // guards exist only to avoid trusting a MapOutputTracker registration that a later
              // rollback (ignoreOldTaskAttempts, from an indeterminate/rolled-back stage) or an
              // executor-loss strip (bogus epoch) could invalidate. A pipelined stage never
              // registers there, and its completed set is monotonic and never rolled back (a
              // transient shuffle cannot be recomputed; any real group failure aborts the whole
              // group). Skipping the record for an "old" or "bogus" straggler would be actively
              // harmful: with pendingPartitions decremented but the partition unrecorded, a dropped
              // last partition leaves the stage "done but not available" -> processShuffleMapStage-
              // Completion resubmits the transient producer, reopening the streaming-writer hang.
              // An already-successful straggler is not a failure, so recording it is correct.
              shuffleStage.pendingPartitions -= task.partitionId
              shuffleStage.addPipelinedCompletedPartition(smt.partitionId)
            } else if (!ignoreOldTaskAttempts) {
              shuffleStage.pendingPartitions -= task.partitionId
              val status = event.result.asInstanceOf[MapStatus]
              val execId = status.location.executorId
              logDebug("ShuffleMapTask finished on " + execId)
              if (executorFailureEpoch.contains(execId) &&
                smt.epoch <= executorFailureEpoch(execId)) {
                logInfo(log"Ignoring possibly bogus ${MDC(STAGE, smt)} completion from " +
                  log"executor ${MDC(EXECUTOR_ID, execId)}")
              } else {
                // The epoch of the task is acceptable (i.e., the task was launched after the most
                // recent failure we're aware of for the executor), so mark the task's output as
                // available.
                if (Utils.isTesting &&
                    sc.conf.get(config.Tests.INJECT_SHUFFLE_FETCH_FAILURES) &&
                    shouldCorruptShuffleOutputForTest(shuffleStage.shuffleDep.shuffleId, task)) {
                  corruptShuffleOutputForTest(shuffleStage.shuffleDep.shuffleId, status)
                }
                val isChecksumMismatched = mapOutputTracker.registerMapOutput(
                    shuffleStage.shuffleDep.shuffleId, smt.partitionId, status) ||
                  (Utils.isTesting &&
                    isForcedChecksumMismatchForTest(shuffleStage.shuffleDep.shuffleId, task))
                if (isChecksumMismatched) {
                  shuffleStage.isChecksumMismatched = isChecksumMismatched
                  // Runtime detection of nondeterministic output via checksum mismatch.
                  // This is the trigger point for runtime detection - we only know the stage
                  // is indeterminate when we see different checksums from different attempts.
                  //
                  // Note: Static detection (isStaticallyIndeterminate) is triggered earlier
                  // in FetchFailed handler and submitMissingTasks for efficiency.
                  if (shuffleStage.shuffleDep.checksumMismatchFullRetryEnabled
                      && shuffleStage.isRuntimeIndeterminate) {
                    if (shuffleStage.maxChecksumMismatchedId < smt.stageAttemptId) {
                      shuffleStage.maxChecksumMismatchedId = smt.stageAttemptId
                      if (shuffleStage.shuffleDep.checksumMismatchQueryLevelRollbackEnabled) {
                        rollbackSucceedingStagesForQuery(shuffleStage)
                      } else {
                        rollbackSucceedingStages(shuffleStage)
                      }
                    }
                  }
                }
              }
            } else {
              logInfo(log"Ignoring ${MDC(TASK_NAME, smt)} completion from " +
                log"an invalidated stage attempt")
            }

            if (runningStages.contains(shuffleStage) && shuffleStage.pendingPartitions.isEmpty) {
              if (!shuffleStage.shuffleDep.isShuffleMergeFinalizedMarked &&
                shuffleStage.shuffleDep.getMergerLocs.nonEmpty) {
                checkAndScheduleShuffleMergeFinalize(shuffleStage)
              } else {
                processShuffleMapStageCompletion(shuffleStage)
              }
            }
        }

      case FetchFailed(bmAddress, shuffleId, _, mapIndex, reduceId, failureMessage) =>
        val failedStage = stageIdToStage(task.stageId)
        val mapStage = shuffleIdToMapStage(shuffleId)

        if (failedStage.latestInfo.attemptNumber() != task.stageAttemptId) {
          logInfo(log"Ignoring fetch failure from " +
            log"${MDC(TASK_ID, task)} as it's from " +
            log"${MDC(FAILED_STAGE, failedStage)} attempt " +
            log"${MDC(STAGE_ATTEMPT_ID, task.stageAttemptId)} and there is a more recent attempt for " +
            log"that stage (attempt " +
            log"${MDC(NUM_ATTEMPT, failedStage.latestInfo.attemptNumber())}) running")
        } else if (activeJobForStage(failedStage).flatMap(jobIdToActiveJob.get)
            .exists(_.hasPipelinedDependency) &&
            (isPipelinedGroupMember(failedStage) || isPipelinedGroupMember(mapStage))) {
          // Failure is group-atomic for a pipelined group. The base scheduler handles a
          // FetchFailed by resubmitting just the map stage in isolation and recomputing serially,
          // but a transient pipelined shuffle cannot be re-read and its members are co-scheduled,
          // so a lone-stage resubmit is never valid and would deadlock the group. Abort the
          // whole group instead: aborting the failed stage tears down its running co-scheduled
          // members and fails the job, and the caller (e.g. the streaming batch loop) reruns the
          // batch from scratch. This is distinct from the maxTaskFailures=1 lever (which handles
          // task failures the TaskSetManager counts): a FetchFailed is NOT counted there (the base
          // TaskSetManager marks the task successful and zombies the set), so the routing to group
          // failure must be enforced here.
          logInfo(log"Failing pipelined group containing ${MDC(FAILED_STAGE, failedStage)} " +
            log"(${MDC(FAILED_STAGE_NAME, failedStage.name)}) atomically due to a fetch failure " +
            log"from ${MDC(STAGE, mapStage)} (${MDC(STAGE_NAME, mapStage.name)})")
          failedStage.failedAttemptIds.add(task.stageAttemptId)
          // Still unregister the failed executor's outputs, exactly as the base FetchFailed path
          // does -- aborting the group tears down only THIS job's stages, but the FetchFailed is
          // authoritative evidence that the executor's shuffle data is gone, and other/concurrent
          // jobs sharing that executor must not keep stale MapOutputTracker entries (with an
          // external shuffle service, an ExecutorLost would NOT clean these, so this is the only
          // proactive channel). Safe for the pipelined shuffle itself: it registers no map outputs
          // in the tracker, so this can only strip regular/durable outputs.
          unregisterOutputsOnFetchFailedExecutor(bmAddress, task, shuffleId, mapIndex)
          val abortMessage =
            s"A pipelined group member failed with a fetch failure: $failureMessage"
          abortStage(
            failedStage, abortMessage, Some(new PipelinedGroupLostException(abortMessage)))
        } else {
          val ignoreStageFailure = ignoreDecommissionFetchFailure &&
            isExecutorDecommissioningOrDecommissioned(taskScheduler, bmAddress)
          if (ignoreStageFailure) {
            logInfo(log"Ignoring fetch failure from ${MDC(TASK_NAME, task)} of " +
              log"${MDC(FAILED_STAGE, failedStage)} attempt " +
              log"${MDC(STAGE_ATTEMPT_ID, task.stageAttemptId)} when count " +
              log"${MDC(MAX_ATTEMPTS, config.STAGE_MAX_CONSECUTIVE_ATTEMPTS.key)} " +
              log"as executor ${MDC(EXECUTOR_ID, bmAddress.executorId)} is decommissioned and " +
              log"${MDC(CONFIG, config.STAGE_IGNORE_DECOMMISSION_FETCH_FAILURE.key)}=true")
          } else {
            failedStage.failedAttemptIds.add(task.stageAttemptId)
          }

          val abortReason = stageAbortReason(failedStage, failureMessage)
          val shouldAbortStage = abortReason.isDefined

          // It is likely that we receive multiple FetchFailed for a single stage (because we have
          // multiple tasks running concurrently on different executors). In that case, it is
          // possible the fetch failure has already been handled by the scheduler.
          if (runningStages.contains(failedStage)) {
            logInfo(log"Marking ${MDC(FAILED_STAGE, failedStage)} " +
              log"(${MDC(FAILED_STAGE_NAME, failedStage.name)}) as failed " +
              log"due to a fetch failure from ${MDC(STAGE, mapStage)} " +
              log"(${MDC(STAGE_NAME, mapStage.name)})")
            markStageAsFinished(failedStage, errorMessage = Some(failureMessage),
              willRetry = !shouldAbortStage)
          } else {
            logDebug(s"Received fetch failure from $task, but it's from $failedStage which is no " +
              "longer running")
          }

          if (mapStage.isPipelined) {
            // Defense-in-depth for a pipelined-shuffle FetchFailed that reaches this base path
            // rather than the group-atomic branch above (e.g. a job whose hasPipelinedDependency
            // flag was not propagated through the group check). The base path is invalid for a
            // pipelined shuffle in two ways: (a) the MapOutputTracker invalidation below would
            // throw ShuffleStatusNotFoundException (a pipelined shuffle is never registered there,
            // see createShuffleMapStage); (b) the resubmit branch would enqueue a lone-stage
            // resubmit of the transient producer, which -- as the group-atomic branch's comment
            // explains -- is never valid and would deadlock the group. So abort the group here
            // instead, matching the group-atomic branch's outcome, and skip both.
            val abortMessage =
              s"A pipelined group member failed with a fetch failure: $failureMessage"
            abortStage(
              failedStage, abortMessage, Some(new PipelinedGroupLostException(abortMessage)))
          } else {
            if (mapStage.rdd.isBarrier()) {
              // Mark all the map as broken in the map stage, to ensure retry all the tasks on
              // resubmitted stage attempt.
              // TODO: SPARK-35547: Clean all push-based shuffle metadata like merge enabled and
              // TODO: finalized as we are clearing all the merge results.
              mapOutputTracker.unregisterAllMapAndMergeOutput(shuffleId)
            } else if (mapIndex != -1) {
              // Mark the map whose fetch failed as broken in the map stage
              mapOutputTracker.unregisterMapOutput(shuffleId, mapIndex, bmAddress)
              if (pushBasedShuffleEnabled) {
                // Possibly unregister the merge result <shuffleId, reduceId>, if the FetchFailed
                // mapIndex is part of the merge result of <shuffleId, reduceId>
                mapOutputTracker.
                  unregisterMergeResult(shuffleId, reduceId, bmAddress, Option(mapIndex))
              }
            } else {
              // Unregister the merge result of <shuffleId, reduceId> if there is a FetchFailed
              // event and is not a MetaDataFetchException (signified by bmAddress being null)
              if (bmAddress != null &&
                bmAddress.executorId.equals(BlockManagerId.SHUFFLE_MERGER_IDENTIFIER)) {
                assert(pushBasedShuffleEnabled, "Push based shuffle expected to " +
                  "be enabled when handling merge block fetch failure.")
                mapOutputTracker.
                  unregisterMergeResult(shuffleId, reduceId, bmAddress, None)
              }
            }

            if (failedStage.rdd.isBarrier()) {
              failedStage match {
                case failedMapStage: ShuffleMapStage =>
                  // Ignore late completions so the replacement barrier stage reruns every task.
                  failedMapStage.latestFailedBarrierAttemptId = Some(task.stageAttemptId)
                  // Mark all the map as broken in the map stage, to ensure retry all the tasks on
                  // resubmitted stage attempt.
                  mapOutputTracker.unregisterAllMapAndMergeOutput(
                    failedMapStage.shuffleDep.shuffleId)

                case failedResultStage: ResultStage =>
                  // Abort the failed result stage since we may have committed output for some
                  // partitions.
                  val reason = "Could not recover from a failed barrier ResultStage. Most recent " +
                    s"failure reason: $failureMessage"
                  abortStage(failedResultStage, reason, None)
              }
            }

            if (shouldAbortStage) {
              abortStage(failedStage, abortReason.get, None)
            } else { // update failedStages and make sure a ResubmitFailedStages event is enqueued
              // TODO: Cancel running tasks in the failed stage -- cf. SPARK-17064
              val noResubmitEnqueued = !failedStages.contains(failedStage)
              failedStages += failedStage
              failedStages += mapStage
              if (noResubmitEnqueued) {
                // For statically indeterminate stages, trigger rollback early (here and in
                // submitMissingTasks) rather than deferring to task completion. This is more
                // efficient because it clears shuffle outputs before the retry is submitted,
                // ensuring findMissingPartitions() returns all partitions.
                //
                // For runtime detection (checksum mismatch), rollback is triggered at task
                // completion when the mismatch is discovered.
                //
                // The `rollbackCurrentStage = true` parameter ensures the failed map stage is
                // included in the cleanup: clearing its shuffle outputs, marking old task results
                // to be ignored, and creating a new shuffle merge state for the upcoming retry.
                if (mapStage.isStaticallyIndeterminate &&
                    !mapStage.shuffleDep.checksumMismatchFullRetryEnabled) {
                  rollbackSucceedingStages(mapStage, rollbackCurrentStage = true)
                }

                // We expect one executor failure to trigger many FetchFailures in rapid succession,
                // but all of those task failures can typically be handled by a single resubmission
                // of the failed stage.  We avoid flooding the scheduler's event queue with resubmit
                // messages by checking whether a resubmit is already in the event queue for the
                // failed stage.  If there is already a resubmit enqueued for a different failed
                // stage, that event would also be sufficient to handle the current failed stage,
                // but producing a resubmit for each failed stage makes debugging and logging a
                // little simpler while not producing an overwhelming number of scheduler events.
                logInfo(
                  log"Resubmitting ${MDC(STAGE, mapStage)} " +
                  log"(${MDC(STAGE_NAME, mapStage.name)}) and ${MDC(FAILED_STAGE, failedStage)} " +
                  log"(${MDC(FAILED_STAGE_NAME, failedStage.name)}) due to fetch failure")
                scheduleResubmit()
              }
            }
          }

          // TODO: mark the executor as failed only if there were lots of fetch failures on it
          unregisterOutputsOnFetchFailedExecutor(bmAddress, task, shuffleId, mapIndex)
        }

      case failure: TaskFailedReason if task.isBarrier =>
        // Also handle the task failed reasons here.
        failure match {
          case Resubmitted =>
            handleResubmittedFailure(task, stage)

          case _ => // Do nothing.
        }

        // Always fail the current stage and retry all the tasks when a barrier task fail.
        val failedStage = stageIdToStage(task.stageId)
        if (failedStage.latestInfo.attemptNumber() != task.stageAttemptId) {
          logInfo(log"Ignoring task failure from ${MDC(TASK_NAME, task)} as it's from " +
            log"${MDC(FAILED_STAGE, failedStage)} attempt ${MDC(STAGE_ATTEMPT, task.stageAttemptId)} " +
            log"and there is a more recent attempt for that stage (attempt " +
            log"${MDC(NUM_ATTEMPT, failedStage.latestInfo.attemptNumber())}) running")
        } else {
              logInfo(log"Marking ${MDC(STAGE_ID, failedStage.id)} (${MDC(STAGE_NAME, failedStage.name)}) " +
                log"as failed due to a barrier task failed.")
          val message = s"Stage failed because barrier task $task finished unsuccessfully.\n" +
            failure.toErrorString
          try {
            // killAllTaskAttempts will fail if a SchedulerBackend does not implement killTask.
            val reason = s"Task $task from barrier stage $failedStage (${failedStage.name}) " +
              "failed."
            val job = jobIdToActiveJob.get(failedStage.firstJobId)
            val shouldInterrupt = job.exists(j => shouldInterruptTaskThread(j))
            taskScheduler.killAllTaskAttempts(stageId, shouldInterrupt, reason)
          } catch {
            case e: UnsupportedOperationException =>
              // Cannot continue with barrier stage if failed to cancel zombie barrier tasks.
              // TODO SPARK-24877 leave the zombie tasks and ignore their completion events.
              logWarning(log"Could not kill all tasks for stage ${MDC(STAGE_ID, stageId)}", e)
              abortStage(failedStage, "Could not kill zombie barrier tasks for stage " +
                s"$failedStage (${failedStage.name})", Some(e))
          }
          markStageAsFinished(failedStage, Some(message))

          failedStage.failedAttemptIds.add(task.stageAttemptId)
          // TODO Refactor the failure handling logic to combine similar code with that of
          // FetchFailed.
          val abortReason = stageAbortReason(failedStage, message)
          val shouldAbortStage = abortReason.isDefined

          if (shouldAbortStage) {
            abortStage(failedStage, abortReason.get, None)
          } else {
            failedStage match {
              case failedMapStage: ShuffleMapStage =>
                // Ignore late completions so the replacement barrier stage reruns every task.
                failedMapStage.latestFailedBarrierAttemptId = Some(task.stageAttemptId)
                // Mark all the map as broken in the map stage, to ensure retry all the tasks on
                // resubmitted stage attempt.
                mapOutputTracker.unregisterAllMapAndMergeOutput(failedMapStage.shuffleDep.shuffleId)

              case failedResultStage: ResultStage =>
                // Abort the failed result stage since we may have committed output for some
                // partitions.
                val reason = "Could not recover from a failed barrier ResultStage. Most recent " +
                  s"failure reason: $message"
                abortStage(failedResultStage, reason, None)
            }
            // In case multiple task failures triggered for a single stage attempt, ensure we only
            // resubmit the failed stage once.
            val noResubmitEnqueued = !failedStages.contains(failedStage)
            failedStages += failedStage
            if (noResubmitEnqueued) {
              logInfo(log"Resubmitting ${MDC(FAILED_STAGE, failedStage)} " +
                log"(${MDC(FAILED_STAGE_NAME, failedStage.name)}) due to barrier stage failure.")
              scheduleResubmit()
            }
          }
        }

      case Resubmitted =>
        handleResubmittedFailure(task, stage)

      case _: TaskCommitDenied =>
        // Do nothing here, left up to the TaskScheduler to decide how to handle denied commits

      case _: ExceptionFailure | _: TaskKilled =>
        // Nothing left to do, already handled above for accumulator updates.

      case TaskResultLost =>
        // Do nothing here; the TaskScheduler handles these failures and resubmits the task.

      case _: ExecutorLostFailure | _: ExecutorShutdownFailure | UnknownReason =>
        // Unrecognized failure - also do nothing. If the task fails repeatedly, the TaskScheduler
        // will abort the job.
    }
  }

  private def collectSucceedingStagesByShuffleId(
      mapStage: ShuffleMapStage, jobs: Array[ActiveJob]): HashSet[Stage] = {
    val succeedingStages = HashSet[Stage]()
    val shuffleId = mapStage.shuffleDep.shuffleId

    def getShuffleId(stage: Stage): Option[Int] = stage match {
      case s: ShuffleMapStage => Some(s.shuffleDep.shuffleId)
      case _ => None
    }

    def collectSucceedingStagesInternal(stageChain: List[Stage]): Unit = {
      val head = stageChain.head
      if (getShuffleId(head).contains(shuffleId)) {
        stageChain.drop(1).foreach { s =>
          succeedingStages += s
        }
      } else {
        head.parents.foreach { s =>
          collectSucceedingStagesInternal(s :: stageChain)
        }
      }
    }
    jobs.foreach(job => collectSucceedingStagesInternal(job.finalStage :: Nil))
    succeedingStages
  }

  private def collectSucceedingStages(mapStage: ShuffleMapStage): HashSet[Stage] = {
    // TODO: perhaps materialize this if we are going to compute it often enough ?
    // It's a little tricky to find all the succeeding stages of `mapStage`, because
    // each stage only know its parents not children. Here we traverse the stages from
    // the leaf nodes (the result stages of active jobs), and rollback all the stages
    // in the stage chains that connect to the `mapStage`. To speed up the stage
    // traversing, we collect the stages to rollback first. If a stage needs to
    // rollback, all its succeeding stages need to rollback to.
    val succeedingStages = HashSet[Stage](mapStage)

    def collectSucceedingStagesInternal(stageChain: List[Stage]): Unit = {
      if (succeedingStages.contains(stageChain.head)) {
        stageChain.drop(1).foreach(s => succeedingStages += s)
      } else {
        stageChain.head.parents.foreach { s =>
          collectSucceedingStagesInternal(s :: stageChain)
        }
      }
    }
    activeJobs.foreach(job => collectSucceedingStagesInternal(job.finalStage :: Nil))
    succeedingStages
  }

  /**
   * Abort stages where roll back is requested but cannot be completed.
   *
   * @param stagesToRollback stages to roll back
   * @return Shuffle map stages which need and can be rolled back
   */
  private def filterAndAbortUnrollbackableStages(
      stagesToRollback: HashSet[Stage]): HashSet[Stage] = {

    def generateErrorMessage(stage: Stage): String = {
      "A shuffle map stage with indeterminate output was failed and retried. " +
        s"However, Spark cannot rollback the $stage to re-process the input data, " +
        "and has to fail this job. Please eliminate the indeterminacy by " +
        "checkpointing the RDD before repartition and try again."
    }

    // The stages will be rolled back after checking
    val rollingBackStages = HashSet[Stage]()
    stagesToRollback.foreach {
      case mapStage: ShuffleMapStage =>
        if (mapStage.numAvailableOutputs > 0) {
          if (sc.conf.get(config.SHUFFLE_USE_OLD_FETCH_PROTOCOL)) {
            val reason = "A shuffle map stage with indeterminate output was failed " +
              "and retried. However, Spark can only do this while using the new " +
              "shuffle block fetching protocol. Please check the config " +
              "'spark.shuffle.useOldFetchProtocol', see more detail in " +
              "SPARK-27665 and SPARK-25341."
            // We should abort the final stages to make sure the job fails. Otherwise, nothing
            // would happen if the shuffle output are available since the job would be considered
            // as no longer depending on the stage.
            mapStage.jobIds.flatMap(jobIdToActiveJob.get)
              .map(_.finalStage)
              .foreach(abortStage(_, reason, None))
          } else {
            rollingBackStages += mapStage
          }
        } else if (runningStages.contains(mapStage)) {
          rollingBackStages += mapStage
        }

      case resultStage: ResultStage if resultStage.activeJob.isDefined =>
        val numMissingPartitions = resultStage.findMissingPartitions().length
        if (numMissingPartitions < resultStage.numTasks) {
          // TODO: support to rollback result tasks.
          abortStage(resultStage, generateErrorMessage(resultStage), None)
        } else if (runningStages.contains(resultStage)) {
          val reason = "cannot rollback a running result stage, please re-run the query " +
            "to ensure data correctness"
          abortStage(resultStage, reason, None)
        }

      case _ =>
    }

    rollingBackStages
  }

  /**
   * Whether executor is decommissioning or decommissioned.
   * Return true when:
   *  1. Waiting for decommission start
   *  2. Under decommission process
   *  3. Stopped or terminated after finishing decommission
   *  4. Under decommission process, then removed by driver with other reasons
   * Return false in case 3 and 4 when removed executors info are not retained.
   * The max size of removed executors is controlled by
   * spark.scheduler.maxRetainedRemovedExecutors
   */
  private[scheduler] def isExecutorDecommissioningOrDecommissioned(
      taskScheduler: TaskScheduler, bmAddress: BlockManagerId): Boolean = {
    if (bmAddress != null) {
      taskScheduler
        .getExecutorDecommissionState(bmAddress.executorId)
        .nonEmpty
    } else {
      false
    }
  }

  /**
   *
   * Schedules shuffle merge finalization.
   *
   * @param stage the stage to finalize shuffle merge
   * @param delay how long to wait before finalizing shuffle merge
   * @param registerMergeResults indicate whether DAGScheduler would register the received
   *                             MergeStatus with MapOutputTracker and wait to schedule the reduce
   *                             stage until MergeStatus have been received from all mergers or
   *                             reaches timeout. For very small shuffle, this could be set to
   *                             false to avoid impact to job runtime.
   */
  private[scheduler] def scheduleShuffleMergeFinalize(
      stage: ShuffleMapStage,
      delay: Long,
      registerMergeResults: Boolean = true): Unit = {
    val shuffleDep = stage.shuffleDep
    val scheduledTask: Option[ScheduledFuture[_]] = shuffleDep.getFinalizeTask
    scheduledTask match {
      case Some(task) =>
        // If we find an already scheduled task, check if the task has been triggered yet.
        // If it's already triggered, do nothing. Otherwise, cancel it and schedule a new
        // one for immediate execution. Note that we should get here only when
        // handleShufflePushCompleted schedules a finalize task after the shuffle map stage
        // completed earlier and scheduled a task with default delay.
        // The current task should be coming from handleShufflePushCompleted, thus the
        // delay should be 0 and registerMergeResults should be true.
        assert(delay == 0 && registerMergeResults)
        if (task.getDelay(TimeUnit.NANOSECONDS) > 0 && task.cancel(false)) {
          logInfo(log"${MDC(STAGE, stage)} (${MDC(STAGE_NAME, stage.name)}) scheduled " +
            log"for finalizing shuffle merge immediately after cancelling previously scheduled task.")
          shuffleDep.setFinalizeTask(
            shuffleMergeFinalizeScheduler.schedule(
              new Runnable {
                override def run(): Unit = finalizeShuffleMerge(stage, registerMergeResults)
              },
              0,
              TimeUnit.SECONDS
            )
          )
        } else {
          logInfo(
            log"${MDC(STAGE, stage)} (${MDC(STAGE_NAME, stage.name)}) existing scheduled task " +
            log"for finalizing shuffle merge would either be in-progress or finished. " +
            log"No need to schedule shuffle merge finalization again.")
        }
      case None =>
        // If no previous finalization task is scheduled, schedule the finalization task.
        logInfo(log"${MDC(STAGE, stage)} (${MDC(STAGE_NAME, stage.name)}) scheduled for " +
          log"finalizing shuffle merge in ${MDC(DELAY, delay * 1000L)} ms")
        shuffleDep.setFinalizeTask(
          shuffleMergeFinalizeScheduler.schedule(
            new Runnable {
              override def run(): Unit = finalizeShuffleMerge(stage, registerMergeResults)
            },
            delay,
            TimeUnit.SECONDS
          )
        )
    }
  }

  /**
   * DAGScheduler notifies all the remote shuffle services chosen to serve shuffle merge request for
   * the given shuffle map stage to finalize the shuffle merge process for this shuffle. This is
   * invoked in a separate thread to reduce the impact on the DAGScheduler main thread, as the
   * scheduler might need to talk to 1000s of shuffle services to finalize shuffle merge.
   *
   * @param stage ShuffleMapStage to finalize shuffle merge for
   * @param registerMergeResults indicate whether DAGScheduler would register the received
   *                             MergeStatus with MapOutputTracker and wait to schedule the reduce
   *                             stage until MergeStatus have been received from all mergers or
   *                             reaches timeout. For very small shuffle, this could be set to
   *                             false to avoid impact to job runtime.
   */
  private[scheduler] def finalizeShuffleMerge(
      stage: ShuffleMapStage,
      registerMergeResults: Boolean = true): Unit = {
    logInfo(
      log"${MDC(STAGE, stage)} (${MDC(STAGE_NAME, stage.name)}) finalizing the shuffle merge with" +
      log" registering merge results set to ${MDC(REGISTER_MERGE_RESULTS, registerMergeResults)}")
    val shuffleId = stage.shuffleDep.shuffleId
    val shuffleMergeId = stage.shuffleDep.shuffleMergeId
    val numMergers = stage.shuffleDep.getMergerLocs.length
    val results = (0 until numMergers).map(_ => SettableFuture.create[Boolean]())
    externalShuffleClient.foreach { shuffleClient =>
      val scheduledFutures =
        if (!registerMergeResults) {
          results.foreach(_.set(true))
          // Finalize in separate thread as shuffle merge is a no-op in this case
          stage.shuffleDep.getMergerLocs.map {
            case shuffleServiceLoc =>
              // Sends async request to shuffle service to finalize shuffle merge on that host.
              // Since merge statuses will not be registered in this case,
              // we pass a no-op listener.
              shuffleSendFinalizeRpcExecutor.submit(new Runnable() {
                override def run(): Unit = {
                  shuffleClient.finalizeShuffleMerge(shuffleServiceLoc.host,
                    shuffleServiceLoc.port, shuffleId, shuffleMergeId,
                    new MergeFinalizerListener {
                      override def onShuffleMergeSuccess(statuses: MergeStatuses): Unit = {
                      }

                      override def onShuffleMergeFailure(e: Throwable): Unit = {
                      }
                    })
                }
              })
          }
        } else {
          stage.shuffleDep.getMergerLocs.zipWithIndex.map {
            case (shuffleServiceLoc, index) =>
              // Sends async request to shuffle service to finalize shuffle merge on that host
              // TODO: SPARK-35536: Cancel finalizeShuffleMerge if the stage is cancelled
              // TODO: during shuffleMergeFinalizeWaitSec
              shuffleSendFinalizeRpcExecutor.submit(new Runnable() {
                override def run(): Unit = {
                  shuffleClient.finalizeShuffleMerge(shuffleServiceLoc.host,
                    shuffleServiceLoc.port, shuffleId, shuffleMergeId,
                    new MergeFinalizerListener {
                      override def onShuffleMergeSuccess(statuses: MergeStatuses): Unit = {
                        assert(shuffleId == statuses.shuffleId)
                        eventProcessLoop.post(RegisterMergeStatuses(stage, MergeStatus.
                          convertMergeStatusesToMergeStatusArr(statuses, shuffleServiceLoc)))
                        results(index).set(true)
                      }

                      override def onShuffleMergeFailure(e: Throwable): Unit = {
                        logWarning(log"Exception encountered when trying to finalize shuffle " +
                          log"merge on ${MDC(HOST_PORT, shuffleServiceLoc.host)} " +
                          log"for shuffle ${MDC(SHUFFLE_ID, shuffleId)}", e)
                        // Do not fail the future as this would cause dag scheduler to prematurely
                        // give up on waiting for merge results from the remaining shuffle services
                        // if one fails
                        results(index).set(false)
                      }
                    })
                }
              })
          }
        }
      // DAGScheduler only waits for a limited amount of time for the merge results.
      // It will attempt to submit the next stage(s) irrespective of whether merge results
      // from all shuffle services are received or not.
      var timedOut = false
      try {
        Futures.allAsList(results: _*).get(shuffleMergeResultsTimeoutSec, TimeUnit.SECONDS)
      } catch {
        case _: TimeoutException =>
          timedOut = true
              logInfo(log"Timed out on waiting for merge results from all " +
                log"${MDC(NUM_MERGERS, numMergers)} mergers for " +
                log"shuffle ${MDC(SHUFFLE_ID, shuffleId)}")
      } finally {
        if (timedOut || !registerMergeResults) {
          cancelFinalizeShuffleMergeFutures(scheduledFutures,
            if (timedOut) 0L else shuffleMergeResultsTimeoutSec)
        }
        eventProcessLoop.post(ShuffleMergeFinalized(stage))
      }
    }
  }

  private def cancelFinalizeShuffleMergeFutures(
      futures: Seq[JFutrue[_]],
      delayInSecs: Long): Unit = {

    def cancelFutures(): Unit = futures.foreach(_.cancel(true))

    if (delayInSecs > 0) {
      shuffleMergeFinalizeScheduler.schedule(new Runnable {
        override def run(): Unit = {
          cancelFutures()
        }
      }, delayInSecs, TimeUnit.SECONDS)
    } else {
      cancelFutures()
    }
  }

  private def processShuffleMapStageCompletion(shuffleStage: ShuffleMapStage): Unit = {
    markStageAsFinished(shuffleStage)
    logInfo("looking for newly runnable stages")
    logInfo(log"running: ${MDC(STAGES, runningStages)}")
    logInfo(log"waiting: ${MDC(STAGES, waitingStages)}")
    logInfo(log"failed: ${MDC(STAGES, failedStages)}")

    // This call to increment the epoch may not be strictly necessary, but it is retained
    // for now in order to minimize the changes in behavior from an earlier version of the
    // code. This existing behavior of always incrementing the epoch following any
    // successful shuffle map stage completion may have benefits by causing unneeded
    // cached map outputs to be cleaned up earlier on executors. In the future we can
    // consider removing this call, but this will require some extra investigation.
    // See https://github.com/apache/spark/pull/17955/files#r117385673 for more details.
    mapOutputTracker.incrementEpoch()

    clearCacheLocs()

    if (!shuffleStage.isAvailable) {
      // Some tasks had failed; let's resubmit this shuffleStage.
      // TODO: Lower-level scheduler should also deal with this
      logInfo(log"Resubmitting ${MDC(STAGE, shuffleStage)} " +
        log"(${MDC(STAGE_NAME, shuffleStage.name)}) " +
        log"because some of its tasks had failed: " +
        log"${MDC(PARTITION_IDS, shuffleStage.findMissingPartitions().mkString(", "))}")
      submitStage(shuffleStage)
    } else {
      markMapStageJobsAsFinished(shuffleStage)
      submitWaitingChildStages(shuffleStage)
    }
  }

  private[scheduler] def handleRegisterMergeStatuses(
      stage: ShuffleMapStage,
      mergeStatuses: Seq[(Int, MergeStatus)]): Unit = {
    // Register merge statuses if the stage is still running and shuffle merge is not finalized yet.
    // TODO: SPARK-35549: Currently merge statuses results which come after shuffle merge
    // TODO: is finalized is not registered.
    if (runningStages.contains(stage) && !stage.shuffleDep.isShuffleMergeFinalizedMarked) {
      mapOutputTracker.registerMergeResults(stage.shuffleDep.shuffleId, mergeStatuses)
    }
  }

  private[scheduler] def handleShuffleMergeFinalized(stage: ShuffleMapStage,
        shuffleMergeId: Int): Unit = {
    // Check if update is for the same merge id - finalization might have completed for an earlier
    // adaptive attempt while the stage might have failed/killed and shuffle id is getting
    // re-executing now.
    if (stage.shuffleDep.shuffleMergeId == shuffleMergeId) {
      // When it reaches here, there is a possibility that the stage will be resubmitted again
      // because of various reasons. Some of these could be:
      // a) Stage results are not available. All the tasks completed once so the
      // pendingPartitions is empty but due to an executor failure some of the map outputs are not
      // available any more, so the stage will be re-submitted.
      // b) Stage failed due to a task failure.
      // We should mark the stage as merged finalized irrespective of what state it is in.
      // This will prevent the push being enabled for the re-attempt.
      // Note: for indeterminate stages, this doesn't matter at all, since the merge finalization
      // related state is reset during the stage submission.
      stage.shuffleDep.markShuffleMergeFinalized()
      if (stage.pendingPartitions.isEmpty)
        if (runningStages.contains(stage)) {
          processShuffleMapStageCompletion(stage)
        } else if (stage.isStaticallyIndeterminate) {
          // There are 2 possibilities here - stage is either cancelled or it will be resubmitted.
          // If this is a statically indeterminate stage which is cancelled, we unregister all its
          // merge results here just to free up some memory. If the indeterminate stage is
          // resubmitted, merge results are cleared again when the newer attempt is submitted.
          mapOutputTracker.unregisterAllMergeResult(stage.shuffleDep.shuffleId)
          // For determinate stages, which have completed merge finalization, we don't need to
          // unregister merge results - since the stage retry, or any other stage computing the
          // same shuffle id, can use it.
        }
    }
  }

  private[scheduler] def handleShufflePushCompleted(
      shuffleId: Int, shuffleMergeId: Int, mapIndex: Int): Unit = {
    shuffleIdToMapStage.get(shuffleId) match {
      case Some(mapStage) =>
        val shuffleDep = mapStage.shuffleDep
        // Only update shufflePushCompleted events for the current active stage map tasks.
        // This is required to prevent shuffle merge finalization by dangling tasks of a
        // previous attempt in the case of indeterminate stage.
        if (shuffleDep.shuffleMergeId == shuffleMergeId) {
          if (!shuffleDep.isShuffleMergeFinalizedMarked &&
            shuffleDep.incPushCompleted(mapIndex).toDouble / shuffleDep.rdd.partitions.length
              >= shufflePushMinRatio) {
            scheduleShuffleMergeFinalize(mapStage, delay = 0)
          }
        }
      case None =>
    }
  }

  private def handleResubmittedFailure(task: Task[_], stage: Stage): Unit = {
              logInfo(log"Resubmitted ${MDC(TASK_NAME, task)}, so marking it as still running.")
    stage match {
      case sms: ShuffleMapStage =>
        sms.pendingPartitions += task.partitionId

      case _ =>
        throw SparkCoreErrors.sendResubmittedTaskStatusForShuffleMapStagesOnlyError()
    }
  }

  private[scheduler] def markMapStageJobsAsFinished(shuffleStage: ShuffleMapStage): Unit = {
    // Mark any map-stage jobs waiting on this stage as finished
    if (shuffleStage.isAvailable && shuffleStage.mapStageJobs.nonEmpty) {
      val stats = mapOutputTracker.getStatistics(shuffleStage.shuffleDep)
      for (job <- shuffleStage.mapStageJobs) {
        markMapStageJobAsFinished(job, stats)
      }
    }
  }

  /**
   * Responds to an executor being lost. This is called inside the event loop, so it assumes it can
   * modify the scheduler's internal state. Use executorLost() to post a loss event from outside.
   *
   * We will also assume that we've lost all non-reliably-stored shuffle blocks associated with the
   * executor if the executor serves its own blocks (i.e., we're not using an external shuffle
   * service), or the entire Standalone worker is lost.
   */
  private[scheduler] def handleExecutorLost(
      execId: String,
      workerHost: Option[String]): Unit = {
    // if the cluster manager explicitly tells us that the entire worker was lost, then
    // we know to unregister shuffle output.  (Note that "worker" specifically refers to the process
    // from a Standalone cluster, where the shuffle service lives in the Worker.)
    // Skip it if nothing is removable: the global flag is on, no host was lost under push-based
    // shuffle (its merge results must go), and every registered shuffle is reliably stored. The
    // cheap checks run first so the shuffle registry is walked only when it decides the outcome.
    // TODO(SPARK-61465): that host pass still bumps the epoch when the host held nothing.
    val fileLost = (workerHost.isDefined || !env.blockManager.externalShuffleServiceEnabled) &&
      !(sc.shuffleDriverComponents.supportsReliableStorage() &&
        (workerHost.isEmpty || !pushBasedShuffleEnabled) &&
        !mapOutputTracker.hasUnreliablyStoredShuffle)
    removeExecutorAndUnregisterOutputs(
      execId = execId,
      fileLost = fileLost,
      hostToUnregisterOutputs = workerHost,
      maybeEpoch = None,
      respectReliablyStored = true)
  }

  /**
   * On a FetchFailed, unregister the shuffle outputs of the executor (or its whole host) whose
   * fetch failed, treating the FetchFailed as authoritative evidence that its shuffle data is gone.
   * Extracted from the base FetchFailed handler so the pipelined-group-abort branch can also run
   * it: aborting the group fails only this job's stages, but a dead executor's REGULAR outputs must
   * still be cleaned up for other/concurrent jobs (with an external shuffle service, an
   * ExecutorLost does not clean them, so FetchFailed is the only proactive channel). No-op when
   * `bmAddress` is null. Safe for a pipelined shuffle: it registers no map outputs in the tracker,
   * so this can only strip regular/durable outputs.
   *
   * The failed shuffle is cleaned even if reliably stored, except on a merged-chunk failure at
   * the push merger (`mapIndex == -1`), which says nothing about the reliable map output.
   */
  private def unregisterOutputsOnFetchFailedExecutor(
      bmAddress: BlockManagerId,
      task: Task[_],
      shuffleId: Int,
      mapIndex: Int): Unit = {
    // TODO: mark the executor as failed only if there were lots of fetch failures on it
    if (bmAddress != null) {
      val isMergedChunkFailure = mapIndex == -1 &&
        bmAddress.executorId == BlockManagerId.SHUFFLE_MERGER_IDENTIFIER
      val failedShuffleId = if (isMergedChunkFailure) None else Some(shuffleId)
      val externalShuffleServiceEnabled = env.blockManager.externalShuffleServiceEnabled
      val isHostDecommissioned = taskScheduler
        .getExecutorDecommissionState(bmAddress.executorId)
        .exists(_.workerHost.isDefined)

      // Shuffle output of all executors on host `bmAddress.host` may be lost if:
      // - External shuffle service is enabled, so we assume that all shuffle data on node is bad.
      // - Host is decommissioned, thus all executors on that host will die.
      val shuffleOutputOfEntireHostLost = externalShuffleServiceEnabled || isHostDecommissioned
      val hostToUnregisterOutputs = if (shuffleOutputOfEntireHostLost
        && unRegisterOutputOnHostOnFetchFailure) {
        Some(bmAddress.host)
      } else {
        // Unregister shuffle data just for one executor (we don't have any
        // reason to believe shuffle data has been lost for the entire host).
        None
      }
      removeExecutorAndUnregisterOutputs(
        execId = bmAddress.executorId,
        fileLost = true,
        hostToUnregisterOutputs = hostToUnregisterOutputs,
        maybeEpoch = Some(task.epoch),
        // shuffleFileLostEpoch is ignored when a host is decommissioned because some
        // decommissioned executors on that host might have been removed before this fetch
        // failure and might have bumped up the shuffleFileLostEpoch. We ignore that, and
        // proceed with unconditional removal of shuffle outputs from all executors on that
        // host, including from those that we still haven't confirmed as lost due to heartbeat
        // delays.
        ignoreShuffleFileLostEpoch = isHostDecommissioned,
        respectReliablyStored = true,
        failedShuffleId = failedShuffleId)
    }
  }

  /**
   * Handles removing an executor from the BlockManagerMaster as well as unregistering shuffle
   * outputs for the executor or optionally its host.
   *
   * @param execId executor to be removed
   * @param fileLost If true, indicates that we assume we've lost all shuffle blocks associated
   *   with the executor; this happens if the executor serves its own blocks (i.e., we're not
   *   using an external shuffle service), the entire Standalone worker is lost, or a FetchFailed
   *   occurred (in which case we presume all shuffle data related to this executor to be lost).
   *   When `respectReliablyStored` is also true, reliably stored map output is kept and only the
   *   rest is treated as lost, except the failed shuffle on a map-output FetchFailed.
   * @param hostToUnregisterOutputs (optional) executor host if we're unregistering all the
   *   outputs on the host
   * @param maybeEpoch (optional) the epoch during which the failure was caught (this prevents
   *   reprocessing for follow-on fetch failures)
   * @param ignoreShuffleFileLostEpoch if true, skip the shuffleFileLostEpoch fence.
   * @param respectReliablyStored if true, keep reliably-stored shuffles' map output.
   * @param failedShuffleId (optional) on a FetchFailed, the shuffle to clean even if reliable.
   */
  private def removeExecutorAndUnregisterOutputs(
      execId: String,
      fileLost: Boolean,
      hostToUnregisterOutputs: Option[String],
      maybeEpoch: Option[Long] = None,
      ignoreShuffleFileLostEpoch: Boolean = false,
      respectReliablyStored: Boolean = false,
      failedShuffleId: Option[Int] = None): Unit = {
    val currentEpoch = maybeEpoch.getOrElse(mapOutputTracker.getEpoch)
    logDebug(s"Considering removal of executor $execId; " +
      s"fileLost: $fileLost, currentEpoch: $currentEpoch")
    // Check if the execId is a shuffle push merger. We do not remove the executor if it is,
    // and only remove the outputs on the host.
    val isShuffleMerger = execId.equals(BlockManagerId.SHUFFLE_MERGER_IDENTIFIER)
    if (isShuffleMerger && pushBasedShuffleEnabled) {
      hostToUnregisterOutputs.foreach(
        host => blockManagerMaster.removeShufflePushMergerLocation(host))
    }
    if (!isShuffleMerger &&
      (!executorFailureEpoch.contains(execId) || executorFailureEpoch(execId) < currentEpoch)) {
      executorFailureEpoch(execId) = currentEpoch
      logInfo(log"Executor lost: ${MDC(EXECUTOR_ID, execId)} (epoch ${MDC(EPOCH, currentEpoch)})")
      if (pushBasedShuffleEnabled) {
        // Remove fetchFailed host in the shuffle push merger list for push based shuffle
        hostToUnregisterOutputs.foreach(
          host => blockManagerMaster.removeShufflePushMergerLocation(host))
      }
      blockManagerMaster.removeExecutorAsync(execId)
      clearCacheLocs()
    }
    if (fileLost) {
      // A FetchFailed for a reliable shuffle may pass a rejecting executor fence once per epoch.
      // The cleanup that set the fence (an executor loss, or another shuffle's FetchFailed) kept
      // that shuffle, so it must still be cleaned when proven gone.
      val passesExecutorFence = ignoreShuffleFileLostEpoch ||
        !shuffleFileLostEpoch.contains(execId) ||
        shuffleFileLostEpoch(execId) < currentEpoch
      val reliableFetchFailedBypass = !passesExecutorFence && failedShuffleId.exists { id =>
        mapOutputTracker.isReliablyStored(id) &&
          reliableShuffleFileLostEpoch.get((execId, id)).forall(_ < currentEpoch)
      }
      if (passesExecutorFence || reliableFetchFailedBypass) {
        // A bypass cleans only the failed shuffle, so recomputed co-located output survives.
        val outcome = hostToUnregisterOutputs match {
          case Some(host) =>
            logInfo(log"Shuffle files lost for host: ${MDC(HOST, host)} (epoch " +
              log"${MDC(EPOCH, currentEpoch)}")
            failedShuffleId match {
              case None => mapOutputTracker.removeOutputsOnHost(host, respectReliablyStored)
              case failed =>
                mapOutputTracker.removeOutputsOnHost(host, respectReliablyStored, failed,
                  restrictToFailedShuffle = reliableFetchFailedBypass)
            }
          case None =>
            logInfo(log"Shuffle files lost for executor: ${MDC(EXECUTOR_ID, execId)} " +
              log"(epoch ${MDC(EPOCH, currentEpoch)})")
            failedShuffleId match {
              case None => mapOutputTracker.removeOutputsOnExecutor(execId, respectReliablyStored)
              case failed =>
                mapOutputTracker.removeOutputsOnExecutor(execId, respectReliablyStored, failed,
                  restrictToFailedShuffle = reliableFetchFailedBypass)
            }
        }
        // The no-bump rule is for executor and worker loss. A FetchFailed may have just stamped
        // executorFailureEpoch at this epoch, so without a bump, map output that later finishes
        // on that executor would be ignored as possibly bogus until the epoch moves.
        if (failedShuffleId.isDefined && !outcome.shouldBumpEpoch) {
          mapOutputTracker.incrementEpoch()
        }
        // Only a genuine cleanup advances the executor fence. Stamp the per-shuffle fence at the
        // executor fence so older stragglers stay fenced; skip it once the map stage is gone.
        if (!ignoreShuffleFileLostEpoch) {
          if (passesExecutorFence) {
            shuffleFileLostEpoch(execId) = currentEpoch
          }
          failedShuffleId.filter(shuffleIdToMapStage.contains)
            .filter(mapOutputTracker.isReliablyStored).foreach { id =>
              val key = (execId, id)
              val prev = reliableShuffleFileLostEpoch.getOrElse(key, Long.MinValue)
              reliableShuffleFileLostEpoch(key) = math.max(prev, shuffleFileLostEpoch(execId))
            }
        }
      }
    }
  }

  /**
   * Responds to a worker being removed. This is called inside the event loop, so it assumes it can
   * modify the scheduler's internal state. Use workerRemoved() to post a loss event from outside.
   *
   * We will assume that we've lost all non-reliably-stored shuffle blocks associated with the
   * host if a worker is removed, so we will remove them from MapStatus.
   *
   * @param workerId identifier of the worker that is removed.
   * @param host host of the worker that is removed.
   * @param message the reason why the worker is removed.
   */
  private[scheduler] def handleWorkerRemoved(
      workerId: String,
      host: String,
      message: String): Unit = {
    logInfo(log"Shuffle files lost for worker ${MDC(WORKER_ID, workerId)} " +
      log"on host ${MDC(HOST, host)}")
    mapOutputTracker.removeOutputsOnHost(host, respectReliablyStored = true)
    clearCacheLocs()
  }

  private[scheduler] def handleExecutorAdded(execId: String, host: String): Unit = {
    // remove from executorFailureEpoch(execId) ?
    if (executorFailureEpoch.contains(execId)) {
      logInfo(log"Host added was in lost list earlier: ${MDC(HOST, host)}")
      executorFailureEpoch -= execId
    }
    shuffleFileLostEpoch -= execId
    reliableShuffleFileLostEpoch.filterInPlace { case ((exec, _), _) => exec != execId }

    if (pushBasedShuffleEnabled) {
      // Only set merger locations for stages that are not yet finished and have empty mergers
      shuffleIdToMapStage.filter { case (_, stage) =>
        stage.shuffleDep.shuffleMergeAllowed && stage.shuffleDep.getMergerLocs.isEmpty &&
          runningStages.contains(stage)
      }.foreach { case (_, stage: ShuffleMapStage) =>
        configureShufflePushMergerLocations(stage)
        if (stage.shuffleDep.getMergerLocs.nonEmpty) {
          logInfo(log"Shuffle merge enabled adaptively for ${MDC(STAGE, stage)} with shuffle" +
            log" ${MDC(SHUFFLE_ID, stage.shuffleDep.shuffleId)} and shuffle merge" +
            log" ${MDC(SHUFFLE_MERGE_ID, stage.shuffleDep.shuffleMergeId)} with " +
            log"${MDC(NUM_MERGER_LOCATIONS, stage.shuffleDep.getMergerLocs.size)} merger locations")
        }
      }
    }
  }

  private[scheduler] def handleStageCancellation(stageId: Int, reason: Option[String]): Unit = {
    stageIdToStage.get(stageId) match {
      case Some(stage) =>
        val jobsThatUseStage: Array[Int] = stage.jobIds.toArray
        jobsThatUseStage.foreach { jobId =>
          val reasonStr = reason match {
            case Some(originalReason) =>
              s"because $originalReason"
            case None =>
              s"because Stage $stageId was cancelled"
          }
          handleJobCancellation(jobId, Option(reasonStr))
        }
      case None =>
        logInfo(log"No active jobs to kill for Stage ${MDC(STAGE_ID, stageId)}")
    }
  }

  private[scheduler] def handleJobCancellation(jobId: Int, reason: Option[String]): Unit = {
    val deferred = deferredBarrierJobs.get(jobId)
    if (deferred != null) {
      if (deferred ne deferredJobCancelledMarker) {
        // A barrier job deferred for a slot-check retry is registered nowhere else, so fail its
        // listener directly. Leave the marker in place instead of removing the entry: the
        // pending re-post always fires, and handleJobSubmitted drops it on finding the marker.
        deferredBarrierJobs.put(jobId, deferredJobCancelledMarker)
        barrierJobIdToNumTasksCheckFailures.remove(jobId)
        // Stage creation may have registered ancestor stages (e.g. an ordinary shuffle upstream
        // of the barrier stage) before the slot check threw. Drop this job from them, and
        // unregister the stages no other job needs, so the abandoned registrations cannot break
        // a later cancellation of this job id or pin the stages.
        if (jobIdToStageIds.contains(jobId)) {
          cleanupStagesForJob(jobId)
        }
        deferred.listener.jobFailed(
          SparkCoreErrors.sparkJobCancelled(jobId, reason.getOrElse(""), null))
      }
    } else if (!jobIdToStageIds.contains(jobId)) {
      logDebug("Trying to cancel unregistered job " + jobId)
    } else {
      failJobAndIndependentStages(
        job = jobIdToActiveJob(jobId),
        error = SparkCoreErrors.sparkJobCancelled(jobId, reason.getOrElse(""), null)
      )
    }
  }

  private[scheduler] def handleShuffleStatusNotFoundException(
      ex: ShuffleStatusNotFoundException): Unit = {
    val stage = shuffleIdToMapStage.get(ex.shuffleId)
    val reason = "exceptions encountered while invoking " +
      s"MapOutputTracker.${ex.methodName} with shuffleId=${ex.shuffleId}"
    if (stage.isDefined) {
      abortStage(stage.get, reason, Some(ex))
      logWarning(log"Aborting stage because of ${MDC(REASON, reason)}. It is possible that " +
        log"the stage is being cancelled.")
    } else {
      logWarning(log"Tried aborting stage because of ${MDC(REASON, reason)}, but the stage " +
        log"was not found. It is possible that the stage has been cancelled earlier.")
    }
  }

  /**
   * Marks a stage as finished and removes it from the list of running stages.
   *
   * `private[scheduler]` (not `private`) so tests can drive the pipelined-consumer release/retain
   * decision below directly, including the retained branch (a not-yet-available pipelined producer
   * about to resubmit), which is otherwise brittle to reach through the mock backend.
   */
  private[scheduler] def markStageAsFinished(
      stage: Stage,
      errorMessage: Option[String] = None,
      willRetry: Boolean = false): Unit = {
    val serviceTime = stage.latestInfo.submissionTime match {
      case Some(t) => clock.getTimeMillis() - t
      case _ => "Unknown"
    }
    if (errorMessage.isEmpty) {
      logInfo(log"${MDC(STAGE, stage)} (${MDC(STAGE_NAME, stage.name)}) " +
        log"finished in ${MDC(TIME_UNITS, serviceTime)} ms")
      stage.latestInfo.completionTime = Some(clock.getTimeMillis())

      // Clear failure count for this stage, now that it's succeeded.
      // We only limit consecutive failures of stage attempts,so that if a stage is
      // re-used many times in a long-running job, unrelated failures don't eventually cause the
      // stage to be aborted.
      stage.clearFailures()
    } else {
      stage.latestInfo.stageFailed(errorMessage.get)
      logInfo(log"${MDC(STAGE, stage)} (${MDC(STAGE_NAME, stage.name)}) failed in " +
        log"${MDC(TIME_UNITS, serviceTime)} ms due to ${MDC(ERROR, errorMessage.get)}")
    }
    updateStageInfoForPushBasedShuffle(stage)
    if (!willRetry) {
      outputCommitCoordinator.stageEnd(stage.id)
    }
    val producerFailed = errorMessage.isDefined
    val producerAboutToResubmit = stage match {
      case m: ShuffleMapStage => !producerFailed && !m.isAvailable
      case _ => false
    }
    if (!willRetry && !producerAboutToResubmit) {
      discardPipelinedTaskCompletions(stage)
    }
    listenerBus.post(SparkListenerStageCompleted(stage.latestInfo))
    runningStages -= stage

    // Release any pipelined consumers whose completion was deferred while this stage (a pipelined
    // producer) was running. Only act when the producer's outcome is final:
    //  - willRetry: the stage is being retried, not finished -- leave consumers deferred.
    //  - a ShuffleMapStage that finished "successfully" (no errorMessage) but is NOT yet available
    //    (e.g. a bogus-epoch task left an output missing) is about to be resubmitted by
    //    processShuffleMapStageCompletion -- it is not truly done, so do NOT replay its consumers
    //    against soon-to-be-recomputed output; the release happens when its reattempt completes and
    //    it becomes available.
    // Otherwise: producerFailed = the stage failed (errorMessage set) -> drop the consumers'
    // buffered successes; producer succeeded -> replay them.
    if (!willRetry) {
      if (!producerAboutToResubmit) {
        releaseDeferredPipelinedConsumers(stage, producerFailed = producerFailed)
      }
    }
  }

  /** Drop unapplied results while notifying all already-completed tasks before stage teardown. */
  private def discardPipelinedTaskCompletions(stage: Stage): Unit = {
    val buffered = dependentStageMap.remove(stage).toSeq
      .flatMap(_.delayedTaskCompletionEvents.toList)
    val released = pipelinedTaskCompletionReplays.remove(stage.id).toSeq
      .flatMap(_.values.toList)
    (buffered ++ released).foreach(postTaskEnd)
  }

  /**
   * Called when a stage finishes. If `finishedStage` is a pipelined producer that some co-scheduled
   * consumer was deferred on, resolve that consumer's deferral:
   *  - Producer FAILED: drop the consumer's buffered completions immediately, regardless of whether
   *    it still has other pending producers. A pipelined group is failed as a unit (S6), so once a
   *    producer fails the consumer's buffered successes must not be applied -- and dropping now,
   *    rather than remembering the failure until the last producer finishes, means no failure state
   *    outlives this call (a surviving producer that later finishes just finds the consumer gone).
   *  - Producer SUCCEEDED: remove it from the consumer's pending-producer set, and replay the
   *    buffered completions only once the LAST producer has succeeded (the set becomes empty).
   * Inert unless `finishedStage` is a tracked producer. Recovery from a drop, if any, is a caller
   * rerun of the whole group (a new job, S6) -- the scheduler does not rerun the group in place.
   */
  private def releaseDeferredPipelinedConsumers(
      finishedStage: Stage, producerFailed: Boolean): Unit = {
    if (dependentStageMap.isEmpty) {
      return
    }
    // Consumers waiting on this producer.
    val released = dependentStageMap.filter {
      case (_, d) => d.parents.contains(finishedStage)
    }.keys.toArray
    for (consumer <- released) {
      val deferral = dependentStageMap(consumer)
      deferral.parents -= finishedStage
      if (producerFailed) {
        // Drop immediately: the group is being failed as a unit, so this consumer's buffered
        // successes must not be applied no matter what its other producers do. Removing the entry
        // now leaves no deferral state to go stale for a later re-co-scheduling of this stage.
        // Treating producerFailed as terminal is sound because every failure path that reaches a
        // pipelined member's markStageAsFinished(errorMessage) here is terminal for the group: the
        // one base path that fails a stage and then resubmits it (a barrier task failure) cannot
        // occur, because a barrier member is rejected up front (rejectUnadmittablePipelinedGroup),
        // so a pipelined group never contains one.
        val events = deferral.delayedTaskCompletionEvents.toList
        logInfo(log"Dropping ${MDC(NUM_EVENTS, events.size.toLong)} deferred completion(s) for " +
          log"pipelined consumer ${MDC(STAGE, consumer)} because a producer failed; failing the " +
          log"group")
        // The buffered tasks genuinely succeeded, so still emit their TaskEnd events -- otherwise
        // listeners that track active tasks (e.g. AppStatusListener) would believe these tasks are
        // still running. We deliberately do NOT run the stage/job completion bookkeeping: the group
        // is being failed as a unit, so the consumer's results must not be applied.
        discardPipelinedTaskCompletions(consumer)
      } else if (deferral.parents.isEmpty) {
        dependentStageMap -= consumer
        val events = deferral.delayedTaskCompletionEvents.toList
        logInfo(log"Replaying ${MDC(NUM_EVENTS, events.size.toLong)} deferred completion(s) " +
          log"for pipelined consumer ${MDC(STAGE, consumer)} now that its producers finished")
        if (events.nonEmpty) {
          val ownedEvents = pipelinedTaskCompletionReplays.getOrElseUpdate(
            consumer.id, new mutable.LinkedHashMap[Long, CompletionEvent])
          events.foreach { event =>
            val replayId = nextPipelinedTaskCompletionReplayId
            nextPipelinedTaskCompletionReplayId += 1
            ownedEvents(replayId) = event
            eventProcessLoop.post(PipelinedTaskCompletionReplay(consumer.id, replayId))
          }
        }
      }
    }
  }

  /**
   * Called by the OutputCommitCoordinator to cancel stage due to data duplication may happen.
   */
  private[scheduler] def stageFailed(stageId: Int, reason: String): Unit = {
    eventProcessLoop.post(StageFailed(stageId, reason, None))
  }

  /**
   * Aborts all jobs depending on a particular Stage. This is called in response to a task set
   * being canceled by the TaskScheduler. Use taskSetFailed() to inject this event from outside.
   */
  private[scheduler] def abortStage(
      failedStage: Stage,
      reason: String,
      exception: Option[Throwable]): Unit = {
    if (!stageIdToStage.contains(failedStage.id)) {
      // Skip all the actions if the stage has been removed.
      return
    }
    val dependentJobs: Seq[ActiveJob] =
      activeJobs.filter(job => stageDependsOn(job.finalStage, failedStage)).toSeq
    val userException = exception.collect {
      // Expose user-facing errors without wrapping them in "Job aborted".
      case st: Exception with SparkThrowable if st.getCondition != null &&
          !SparkThrowableHelper.isInternalError(st.getCondition) =>
        st
    }
    val groupLost = exception.exists(_.isInstanceOf[PipelinedGroupLostException])
    val pipelined = dependentJobs.exists(_.hasPipelinedDependency) &&
      isPipelinedGroupMember(failedStage)
    // A peer may fail while another task's FINISHED or FAILED status is queued on the getter.
    // Retry the generic failure decision once the result type or failure reason is known.
    if (pipelined && userException.isEmpty && !groupLost) {
      taskScheduler match {
        case impl: TaskSchedulerImpl =>
          val failure = StageFailed(failedStage.id, reason, exception)
          val stageIds = dependentJobs.iterator.flatMap(job => jobIdToStageIds.get(job.jobId))
          if (stageIds.exists(impl.deferFailureForPendingResult(_, failure))) {
            return
          }
        case _ =>
      }
    }
    failedStage.latestInfo.completionTime = Some(clock.getTimeMillis())
    updateStageInfoForPushBasedShuffle(failedStage)
    for (job <- dependentJobs) {
      val finalException = userException.getOrElse {
        val message = s"Job aborted due to stage failure: $reason"
        if (groupLost || (pipelined && job.hasPipelinedDependency &&
            jobIdToStageIds.get(job.jobId).exists(hasLostExecutorWithLiveTask))) {
          new PipelinedGroupLostException(message, exception.orNull)
        } else {
          new SparkException(message, cause = exception.orNull)
        }
      }
      failJobAndIndependentStages(job, finalException)
    }
    if (dependentJobs.isEmpty) {
      logInfo(log"Ignoring failure of ${MDC(FAILED_STAGE, failedStage)} because all jobs " +
        log"depending on it are done")
    }
  }

  private def updateStageInfoForPushBasedShuffle(stage: Stage): Unit = {
    // With adaptive shuffle mergers, StageInfo's
    // isShufflePushEnabled and shuffleMergers need to be updated at the end.
    stage match {
      case s: ShuffleMapStage =>
        stage.latestInfo.setPushBasedShuffleEnabled(s.shuffleDep.shuffleMergeEnabled)
        if (s.shuffleDep.shuffleMergeEnabled) {
          stage.latestInfo.setShuffleMergerCount(s.shuffleDep.getMergerLocs.size)
        }
      case _ =>
    }
  }

  /** Cancel all independent, running stages that are only used by this job. */
  private def cancelRunningIndependentStages(job: ActiveJob, reason: String): Boolean = {
    var ableToCancelStages = true
    val stages = jobIdToStageIds(job.jobId)
    if (stages.isEmpty) {
      logError(log"No stages registered for job ${MDC(JOB_ID, job.jobId)}")
    }
    stages.foreach { stageId =>
      val jobsForStage: Option[HashSet[Int]] = stageIdToStage.get(stageId).map(_.jobIds)
      if (jobsForStage.isEmpty || !jobsForStage.get.contains(job.jobId)) {
        logError(log"Job ${MDC(JOB_ID, job.jobId)} not registered for stage " +
            log"${MDC(STAGE_ID, stageId)} even though that stage was registered for the job")
      } else if (jobsForStage.get.size == 1) {
        if (!stageIdToStage.contains(stageId)) {
          logError(log"Missing Stage for stage with id ${MDC(STAGE_ID, stageId)}")
        } else {
          // This stage is only used by the job, so finish the stage if it is running.
          val stage = stageIdToStage(stageId)
          // Stages with failedAttemptIds may have tasks that are running
          if (runningStages.contains(stage) || stage.failedAttemptIds.nonEmpty) {
            try { // killAllTaskAttempts will fail if a SchedulerBackend does not implement killTask
              taskScheduler.killAllTaskAttempts(stageId, shouldInterruptTaskThread(job), reason)
              if (legacyAbortStageAfterKillTasks) {
                stageFailed(stageId, reason)
              }
              markStageAsFinished(stage, Some(reason))
            } catch {
              case e: UnsupportedOperationException =>
                logWarning(log"Could not cancel tasks for stage ${MDC(STAGE_ID, stageId)}", e)
                ableToCancelStages = false
            }
          }
        }
      }
    }
    ableToCancelStages
  }

  /** Fails a job and all stages that are only used by that job, and cleans up relevant state. */
  private def failJobAndIndependentStages(
      job: ActiveJob,
      error: Exception): Unit = {
    if (cancelRunningIndependentStages(job, error.getMessage)) {
      // SPARK-15783 important to cleanup state first, just for tests where we have some asserts
      // against the state.  Otherwise we have a *little* bit of flakiness in the tests.
      cleanupStateForJobAndIndependentStages(job)
      job.listener.jobFailed(error)
      listenerBus.post(SparkListenerJobEnd(job.jobId, clock.getTimeMillis(), JobFailed(error)))
    }
  }

  /** Return true if one of stage's ancestors is target. */
  private def stageDependsOn(stage: Stage, target: Stage): Boolean = {
    if (stage == target) {
      return true
    }
    !traverseRDDGraphUntil(stage.rdd) { (rdd, enqueue) =>
      if (rdd == target.rdd) {
        false
      } else {
        for (dep <- rdd.dependencies) {
          dep match {
            case shufDep: ShuffleDependency[_, _, _] =>
              val mapStage = getOrCreateShuffleMapStage(shufDep, stage.firstJobId)
              if (!mapStage.isAvailable) {
                enqueue(mapStage.rdd)
              }  // Otherwise there's no need to follow the dependency back
            case narrowDep: NarrowDependency[_] =>
              enqueue(narrowDep.rdd)
          }
        }
        true
      }
    }
  }

  /**
   * Gets the locality information associated with a partition of a particular RDD.
   *
   * This method is thread-safe and is called from both DAGScheduler and SparkContext.
   *
   * @param rdd whose partitions are to be looked at
   * @param partition to lookup locality information for
   * @return list of machines that are preferred by the partition
   */
  private[spark]
  def getPreferredLocs(rdd: RDD[_], partition: Int): Seq[TaskLocation] = {
    getPreferredLocsInternal(rdd, partition, new HashSet)
  }

  /**
   * Recursive implementation for getPreferredLocs.
   *
   * This method is thread-safe because it only accesses DAGScheduler state through thread-safe
   * methods (getCacheLocs()); please be careful when modifying this method, because any new
   * DAGScheduler state accessed by it may require additional synchronization.
   */
  private def getPreferredLocsInternal(
      rdd: RDD[_],
      partition: Int,
      visited: HashSet[(RDD[_], Int)]): Seq[TaskLocation] = {
    // If the partition has already been visited, no need to re-visit.
    // This avoids exponential path exploration.  SPARK-695
    if (!visited.add((rdd, partition))) {
      // Nil has already been returned for previously visited partitions.
      return Nil
    }
    // If the partition is cached, return the cache locations
    val cached = getCacheLocs(rdd)(partition)
    if (cached.nonEmpty) {
      return cached
    }
    // If the RDD has some placement preferences (as is the case for input RDDs), get those
    val rddPrefs = rdd.preferredLocations(rdd.partitions(partition)).toList
    if (rddPrefs.nonEmpty) {
      return rddPrefs.filter(_ != null).map(TaskLocation(_))
    }

    // If the RDD has narrow dependencies, pick the first partition of the first narrow dependency
    // that has any placement preferences. Ideally we would choose based on transfer sizes,
    // but this will do for now.
    rdd.dependencies.foreach {
      case n: NarrowDependency[_] =>
        for (inPart <- n.getParents(partition)) {
          val locs = getPreferredLocsInternal(n.rdd, inPart, visited)
          if (locs != Nil) {
            return locs
          }
        }

      case _ =>
    }

    Nil
  }

  /** Mark a map stage job as finished with the given output stats, and report to its listener. */
  def markMapStageJobAsFinished(job: ActiveJob, stats: MapOutputStatistics): Unit = {
    // In map stage jobs, we only create a single "task", which is to finish all of the stage
    // (including reusing any previous map outputs, etc); so we just mark task 0 as done
    job.finished(0) = true
    job.numFinished += 1
    job.listener.taskSucceeded(0, stats)
    cleanupStateForJobAndIndependentStages(job)
    listenerBus.post(SparkListenerJobEnd(job.jobId, clock.getTimeMillis(), JobSucceeded))
  }

  def stop(exitCode: Int = 0): Unit = {
    Utils.tryLogNonFatalError {
      messageScheduler.shutdownNow()
    }
    Utils.tryLogNonFatalError {
      shuffleMergeFinalizeScheduler.shutdownNow()
    }
    Utils.tryLogNonFatalError {
      eventProcessLoop.stop()
    }
    Utils.tryLogNonFatalError {
      taskScheduler.stop(exitCode)
    }
  }

  eventProcessLoop.start()
}

private[scheduler] class DAGSchedulerEventProcessLoop(dagScheduler: DAGScheduler)
  extends EventLoop[DAGSchedulerEvent]("dag-scheduler-event-loop") with Logging {

  private[this] val timer = dagScheduler.metricsSource.messageProcessingTimer

  /**
   * The main event loop of the DAG scheduler.
   */
  override def onReceive(event: DAGSchedulerEvent): Unit = {
    val timerContext = timer.time()
    try {
      doOnReceive(event)
    } catch {
      case ex: ShuffleStatusNotFoundException =>
        dagScheduler.handleShuffleStatusNotFoundException(ex)
    } finally {
      timerContext.stop()
    }
  }

  private def doOnReceive(event: DAGSchedulerEvent): Unit = event match {
    case JobSubmitted(jobId, rdd, func, partitions, callSite, listener, artifacts, properties) =>
      dagScheduler.handleJobSubmitted(jobId, rdd, func, partitions, callSite, listener, artifacts,
        properties)

    case MapStageSubmitted(jobId, dependency, callSite, listener, artifacts, properties) =>
      dagScheduler.handleMapStageSubmitted(jobId, dependency, callSite, listener, artifacts,
        properties)

    case StageCancelled(stageId, reason) =>
      dagScheduler.handleStageCancellation(stageId, reason)

    case JobCancelled(jobId, reason) =>
      dagScheduler.handleJobCancellation(jobId, reason)

    case JobGroupCancelled(groupId, cancelFutureJobs, reason) =>
      dagScheduler.handleJobGroupCancelled(groupId, cancelFutureJobs, reason)

    case JobTagCancelled(tag, reason, cancelledJobs) =>
      dagScheduler.handleJobTagCancelled(tag, reason, cancelledJobs)

    case AllJobsCancelled(reason) =>
      dagScheduler.doCancelAllJobs(reason)

    case CleanupQueryJobs(executionId) =>
      dagScheduler.doCleanupQueryJobs(executionId)

    case ExecutorAdded(execId, host) =>
      dagScheduler.handleExecutorAdded(execId, host)

    case ExecutorLost(execId, reason) =>
      val workerHost = reason match {
        case ExecutorProcessLost(_, workerHost, _) => workerHost
        case ExecutorDecommission(workerHost, _) => workerHost
        case _ => None
      }
      dagScheduler.handleExecutorLost(execId, workerHost)

    case WorkerRemoved(workerId, host, message) =>
      dagScheduler.handleWorkerRemoved(workerId, host, message)

    case BeginEvent(task, taskInfo) =>
      dagScheduler.handleBeginEvent(task, taskInfo)

    case SpeculativeTaskSubmitted(task, taskIndex) =>
      dagScheduler.handleSpeculativeTaskSubmitted(task, taskIndex)

    case UnschedulableTaskSetAdded(stageId, stageAttemptId) =>
      dagScheduler.handleUnschedulableTaskSetAdded(stageId, stageAttemptId)

    case UnschedulableTaskSetRemoved(stageId, stageAttemptId) =>
      dagScheduler.handleUnschedulableTaskSetRemoved(stageId, stageAttemptId)

    case GettingResultEvent(taskInfo) =>
      dagScheduler.handleGetTaskResult(taskInfo)

    case completion: CompletionEvent =>
      dagScheduler.handleTaskCompletion(completion)

    case replay: PipelinedTaskCompletionReplay =>
      dagScheduler.handlePipelinedTaskCompletionReplay(replay)

    case StageFailed(stageId, reason, exception) =>
      dagScheduler.handleStageFailed(stageId, reason, exception)

    case TaskSetFailed(taskSet, reason, exception) =>
      dagScheduler.handleTaskSetFailed(taskSet, reason, exception)

    case ResubmitFailedStages =>
      dagScheduler.resubmitFailedStages()

    case RegisterMergeStatuses(stage, mergeStatuses) =>
      dagScheduler.handleRegisterMergeStatuses(stage, mergeStatuses)

    case ShuffleMergeFinalized(stage) =>
      dagScheduler.handleShuffleMergeFinalized(stage, stage.shuffleDep.shuffleMergeId)

    case ShufflePushCompleted(shuffleId, shuffleMergeId, mapIndex) =>
      dagScheduler.handleShufflePushCompleted(shuffleId, shuffleMergeId, mapIndex)
  }

  override def onError(e: Throwable): Unit = {
    logError("DAGSchedulerEventProcessLoop failed; shutting down SparkContext", e)
    try {
      dagScheduler.doCancelAllJobs(
        Option("because the DAGScheduler event loop failed and the SparkContext is shutting down"))
    } catch {
      case t: Throwable => logError("DAGScheduler failed to cancel all jobs.", t)
    }
    dagScheduler.sc.stopInNewThread()
  }

  override def onStop(): Unit = {
    // Cancel any active jobs in postStop hook
    dagScheduler.cleanUpAfterSchedulerStop()
  }
}

private[spark] object DAGScheduler {
  // The time, in millis, to wait for fetch failure events to stop coming in after one is detected;
  // this is a simplistic way to avoid resubmitting tasks in the non-fetchable map stage one by one
  // as more failure events come in
  val RESUBMIT_TIMEOUT = 200

  // Fallback reason used when a context-wide cancellation does not supply a more specific one.
  // Kept as the historical wording so existing log and error consumers are unaffected.
  val DEFAULT_CANCEL_ALL_JOBS_REASON = "as part of cancellation of all jobs"

  /**
   * A barrier job deferred while its max concurrent tasks check is being retried, tracked in
   * `deferredBarrierJobs`. The submission-time properties are kept so group/tag cancellations
   * can match the job.
   */
  private[scheduler] case class DeferredBarrierJob(listener: JobListener, properties: Properties)
}

/**
 * Metadata of a job cancelled by a tag cancellation, reported through the promise of
 * `SparkContext.cancelJobsWithTagWithFuture`. Not restricted to jobs with an `ActiveJob`: a
 * barrier job cancelled while deferred for its slot-check retry is reported too, and consumers
 * (e.g. classic `SparkSession.interruptTag`) read the SQL execution id from the submission-time
 * properties.
 */
private[spark] case class CancelledJobInfo(jobId: Int, properties: Properties)

/**
 * Signals unsupported pipelined-shuffle idioms: fan-out, repeated consumption, a map-stage
 * job with pipelined ancestry, a barrier / indeterminate / checksum-retry / push-merge producer,
 * a reliable checkpoint in a member's chain, cache/persist/localCheckpoint in a consumer's
 * within-stage chain, or a non-default resource profile on a member.
 * Result-job submission catches this type to distinguish up-front rejections from ordinary
 * stage-creation failures; map-stage submission reports it directly to the job listener.
 * Result-job routing depends on the type rather than the error-condition string. Carries the
 * `PIPELINED_SHUFFLE_UNSUPPORTED` error condition.
 */
private[scheduler] class PipelinedShuffleUnsupportedException(reason: String)
  extends SparkException(
    errorClass = "PIPELINED_SHUFFLE_UNSUPPORTED",
    messageParameters = scala.collection.immutable.Map("reason" -> reason),
    cause = null)

/**
 * Thrown when a pipelined stage group aborts due to executor loss, executor shutdown, or a shuffle
 * fetch failure -- transient infrastructure failures that ordinary shuffle retries. Callers that
 * own a replayable query (such as SQL's full-result batch collector) match on this type to fall
 * back to ordinary shuffle without catching user or task exceptions.
 */
private[spark] class PipelinedGroupLostException(message: String, cause: Throwable = null)
  extends SparkException(message, cause)

/**
 * A NOT thread-safe set that only keeps the last `capacity` elements added to it.
 */
private[scheduler] class LimitedSizeFIFOSet[T](val capacity: Int) {
  private val set = scala.collection.mutable.LinkedHashSet[T]()
  def add(t: T): Unit = {
    set += t
    if (set.size > capacity) {
      set -= set.head
    }
  }
  def contains(t: T): Boolean = set.contains(t)
}
