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

import java.util.{ArrayList => JArrayList, Collections => JCollections, Optional, Properties}
import java.util.concurrent.{CountDownLatch, Delayed, LinkedBlockingQueue, ScheduledFuture, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong, AtomicReference}

import scala.annotation.meta.param
import scala.collection.immutable
import scala.collection.mutable.{ArrayBuffer, HashMap, HashSet, Map}
import scala.concurrent.Promise
import scala.jdk.CollectionConverters._
import scala.jdk.OptionConverters._
import scala.language.reflectiveCalls
import scala.util.control.NonFatal

import com.google.common.util.concurrent.Uninterruptibles
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito._
import org.mockito.invocation.InvocationOnMock
import org.roaringbitmap.RoaringBitmap
import org.scalatest.concurrent.{Signaler, ThreadSignaler, TimeLimits}
import org.scalatest.concurrent.Eventually.{eventually, timeout => eventuallyTimeout}
import org.scalatest.exceptions.TestFailedException
import org.scalatest.time.SpanSugar._

import org.apache.spark._
import org.apache.spark.broadcast.BroadcastManager
import org.apache.spark.errors.SparkCoreErrors
import org.apache.spark.executor.ExecutorMetrics
import org.apache.spark.internal.config
import org.apache.spark.internal.config.{LEGACY_ABORT_STAGE_AFTER_KILL_TASKS, Tests}
import org.apache.spark.network.shuffle.ExternalBlockStoreClient
import org.apache.spark.rdd.{DeterministicLevel, PartitionCoalescer, PartitionGroup, PartitionPruningRDD, RDD, ReliableRDDCheckpointData, ShuffleReducePartitionMapping}
import org.apache.spark.resource.{ExecutorResourceRequests, ResourceProfile, ResourceProfileBuilder, TaskResourceProfile, TaskResourceRequests}
import org.apache.spark.resource.ResourceUtils.{FPGA, GPU}
import org.apache.spark.rpc.RpcTimeoutException
import org.apache.spark.scheduler.SchedulingMode.SchedulingMode
import org.apache.spark.scheduler.local.LocalSchedulerBackend
import org.apache.spark.shuffle.{BaseShuffleHandle, FetchFailedException, MetadataFetchFailedException, ShuffleHandle}
import org.apache.spark.storage.{BlockId, BlockManager, BlockManagerId, BlockManagerMaster, StorageLevel}
import org.apache.spark.util.{AccumulatorContext, AccumulatorV2, CallSite, Clock, LongAccumulator, SystemClock, ThreadUtils, Utils}
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.collection.Utils.createArray

class DAGSchedulerEventProcessLoopTester(dagScheduler: DAGScheduler)
  extends DAGSchedulerEventProcessLoop(dagScheduler) {

  dagScheduler.setEventProcessLoop(this)

  private val eventQueue = new LinkedBlockingQueue[DAGSchedulerEvent]()

  override def post(event: DAGSchedulerEvent): Unit = {
    // `DAGSchedulerEventProcessLoop` is guaranteed to process events sequentially in the main test
    // thread similarly as it is done in production using the "dag-scheduler-event-loop".
    // So we should buffer events for sequent processing later instead of executing them
    // on thread calling post() (which might be the "dag-scheduler-message" thread for some
    // events posted by the DAGScheduler itself)
    eventQueue.put(event)
  }

  def runEvents(): Unit = {
    var dagEvent = eventQueue.poll()
    while (dagEvent != null) {
      onReciveWithErrorHandler(dagEvent)
      dagEvent = eventQueue.poll()
    }
  }

  private def onReciveWithErrorHandler(event: DAGSchedulerEvent): Unit = {
    try {
      // Forward event to `onReceive` directly to avoid processing event asynchronously.
      onReceive(event)
    } catch {
      case NonFatal(e) => onError(e)
    }
  }

  override def onError(e: Throwable): Unit = {
    logError("Error in DAGSchedulerEventLoop: ", e)
    dagScheduler.stop()
    throw e
  }

}

class MyCheckpointRDD(
    sc: SparkContext,
    numPartitions: Int,
    dependencies: List[Dependency[_]],
    locations: Seq[Seq[String]] = Nil,
    @(transient @param) tracker: MapOutputTrackerMaster = null,
    indeterminate: Boolean = false)
  extends MyRDD(sc, numPartitions, dependencies, locations, tracker, indeterminate) {

  // Allow doCheckpoint() on this RDD.
  override def compute(split: Partition, context: TaskContext): Iterator[(Int, Int)] =
    Iterator.empty
}

/**
 * An RDD for passing to DAGScheduler. These RDDs will use the dependencies and
 * preferredLocations (if any) that are passed to them. They are deliberately not executable
 * so we can test that DAGScheduler does not try to execute RDDs locally.
 *
 * Optionally, one can pass in a list of locations to use as preferred locations for each task,
 * and a MapOutputTrackerMaster to enable reduce task locality. We pass the tracker separately
 * because, in this test suite, it won't be the same as sc.env.mapOutputTracker.
 */
class MyRDD(
    sc: SparkContext,
    numPartitions: Int,
    dependencies: List[Dependency[_]],
    locations: Seq[Seq[String]] = Nil,
    @(transient @param) tracker: MapOutputTrackerMaster = null,
    indeterminate: Boolean = false)
  extends RDD[(Int, Int)](sc, dependencies) with Serializable {

  override def compute(split: Partition, context: TaskContext): Iterator[(Int, Int)] =
    throw new RuntimeException("should not be reached")

  override def getPartitions: Array[Partition] = (0 until numPartitions).map(i => new Partition {
    override def index: Int = i
  }).toArray

  override protected def getOutputDeterministicLevel = {
    if (indeterminate) DeterministicLevel.INDETERMINATE else super.getOutputDeterministicLevel
  }

  override def getPreferredLocations(partition: Partition): Seq[String] = {
    if (locations.isDefinedAt(partition.index)) {
      locations(partition.index)
    } else if (tracker != null && dependencies.size == 1 &&
        dependencies(0).isInstanceOf[ShuffleDependency[_, _, _]]) {
      // If we have only one shuffle dependency, use the same code path as ShuffledRDD for locality
      val dep = dependencies(0).asInstanceOf[ShuffleDependency[_, _, _]]
      tracker.getPreferredLocationsForShuffle(dep, partition.index)
    } else {
      Nil
    }
  }

  override def toString: String = "DAGSchedulerSuiteRDD " + id
}

/** A ShuffleDependency whose handle reports a per-shuffle reliable-storage signal. */
class ReliablyStoredShuffleDependency(
    rdd: RDD[_ <: Product2[Int, Int]],
    partitioner: Partitioner,
    reliablyStoredSignal: Option[Boolean] = Some(true))
  extends ShuffleDependency[Int, Int, Int](rdd, partitioner) {
  override val shuffleHandle: ShuffleHandle =
    new BaseShuffleHandle(shuffleId, this) {
      override def reliablyStored: Optional[java.lang.Boolean] =
        reliablyStoredSignal.map(Boolean.box).toJava
    }
}

class DummyScheduledFuture(
    val delay: Long,
    val registerMergeResults: Boolean)
  extends ScheduledFuture[Int] {

  override def get(timeout: Long, unit: TimeUnit): Int =
    throw new IllegalStateException("should not be reached")

  override def getDelay(unit: TimeUnit): Long = delay

  override def compareTo(o: Delayed): Int =
    throw new IllegalStateException("should not be reached")

  override def cancel(mayInterruptIfRunning: Boolean): Boolean = true

  override def isCancelled: Boolean =
    throw new IllegalStateException("should not be reached")

  override def isDone: Boolean =
    throw new IllegalStateException("should not be reached")

  override def get(): Int =
    throw new IllegalStateException("should not be reached")
}

class DAGSchedulerSuiteDummyException extends Exception

class DAGSchedulerSuite extends SparkFunSuite with TempLocalSparkContext with TimeLimits {

  import DAGSchedulerSuite._

  // Necessary to make ScalaTest 3.x interrupt a thread on the JVM like ScalaTest 2.2.x
  implicit val defaultSignaler: Signaler = ThreadSignaler

  private var firstInit: Boolean = _
  /** Set of TaskSets the DAGScheduler has requested executed. */
  val taskSets = scala.collection.mutable.Buffer[TaskSet]()

  def taskSet(stageId: Int, attemptId: Int): TaskSet = {
    taskSets.find(ts => ts.stageId == stageId && ts.stageAttemptId == attemptId).get
  }

  /** Track running tasks, the key is the task's stageId , the value is the task's partitionId */
  var runningTaskInfos = new HashMap[Int, HashSet[Int]]()

  /** Stages for which the DAGScheduler has called TaskScheduler.killAllTaskAttempts(). */
  val cancelledStages = new HashSet[Int]()

  val tasksMarkedAsCompleted = new ArrayBuffer[Task[_]]()

  @volatile private var lostStageId: Option[Int] = None
  private val deferredStageIds = new HashSet[Int]()
  private val deferredReplays = new ArrayBuffer[StageFailed]()
  private val classifiedStageSets = new ArrayBuffer[Set[Int]]()

  val taskScheduler = new TaskScheduler() {
    val executorsPendingDecommission = new HashMap[String, ExecutorDecommissionState]
    override private[scheduler] def classifyPipelinedFailure(
        stageIds: scala.collection.Set[Int],
        failure: Option[StageFailed]): PipelinedFailure = {
      classifiedStageSets += stageIds.toSet
      if (lostStageId.exists(stageIds.contains)) {
        PipelinedFailure.GroupLost
      } else if (deferredStageIds.exists(stageIds.contains)) {
        failure.foreach(deferredReplays += _)
        PipelinedFailure.Deferred
      } else {
        PipelinedFailure.PlainFailure
      }
    }
    override def schedulingMode: SchedulingMode = SchedulingMode.FIFO
    override def rootPool: Pool = new Pool("", schedulingMode, 0, 0)
    override def start() = {}
    override def stop(exitCode: Int) = {}
    override def executorHeartbeatReceived(
        execId: String,
        accumUpdates: Array[(Long, Seq[AccumulatorV2[_, _]])],
        blockManagerId: BlockManagerId,
        executorUpdates: Map[(Int, Int), ExecutorMetrics]): Boolean = true
    override def submitTasks(taskSet: TaskSet) = {
      // normally done by TaskSetManager
      taskSet.tasks.foreach(_.epoch = mapOutputTracker.getEpoch)
      taskSets += taskSet
      runningTaskInfos.put(taskSet.stageId, new HashSet[Int]() ++ taskSet.tasks.map(_.partitionId))
    }
    override def killTaskAttempt(
      taskId: Long, interruptThread: Boolean, reason: String): Boolean = false
    override def killAllTaskAttempts(
      stageId: Int, interruptThread: Boolean, reason: String): Unit = {
      cancelledStages += stageId
      runningTaskInfos.remove(stageId)
    }
    override def notifyPartitionCompletion(stageId: Int, partitionId: Int): Unit = {
      taskSets.filter(_.stageId == stageId).lastOption.foreach { ts =>
        val tasks = ts.tasks.filter(_.partitionId == partitionId)
        assert(tasks.length == 1)
        tasksMarkedAsCompleted += tasks.head
      }
    }
    override def setDAGScheduler(dagScheduler: DAGScheduler) = {}
    override def defaultParallelism() = 2
    override def executorLost(executorId: String, reason: ExecutorLossReason): Unit = {}
    override def workerRemoved(workerId: String, host: String, message: String): Unit = {}
    override def applicationAttemptId(): Option[String] = None
    override def executorDecommission(
      executorId: String,
      decommissionInfo: ExecutorDecommissionInfo): Unit = {
      executorsPendingDecommission(executorId) =
        ExecutorDecommissionState(0, decommissionInfo.workerHost)
    }
    override def getExecutorDecommissionState(
      executorId: String): Option[ExecutorDecommissionState] = {
      executorsPendingDecommission.get(executorId)
    }
  }

  /**
   * Listeners which records some information to verify in UTs. Getter-kind methods in this class
   * ensures the value is returned after ensuring there's no event to process, as well as the
   * value is immutable: prevent showing odd result by race condition.
   */
  class EventInfoRecordingListener extends SparkListener {
    private val _submittedStageInfos = new HashSet[StageInfo]
    private val _successfulStages = new HashSet[Int]
    private val _failedStages = new ArrayBuffer[Int]
    private val _stageByOrderOfExecution = new ArrayBuffer[Int]
    private val _endedTasks = new HashSet[Long]

    override def onStageSubmitted(stageSubmitted: SparkListenerStageSubmitted): Unit = {
      _submittedStageInfos += stageSubmitted.stageInfo
    }

    override def onStageCompleted(stageCompleted: SparkListenerStageCompleted): Unit = {
      val stageInfo = stageCompleted.stageInfo
      _stageByOrderOfExecution += stageInfo.stageId
      if (stageInfo.failureReason.isEmpty) {
        _successfulStages += stageInfo.stageId
      } else {
        _failedStages += stageInfo.stageId
      }
    }

    override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
      _endedTasks += taskEnd.taskInfo.taskId
    }

    def submittedStageInfos: Set[StageInfo] = {
      waitForListeners()
      _submittedStageInfos.toSet
    }

    def successfulStages: Set[Int] = {
      waitForListeners()
      _successfulStages.toSet
    }

    def failedStages: List[Int] = {
      waitForListeners()
      _failedStages.toList
    }

    def stageByOrderOfExecution: List[Int] = {
      waitForListeners()
      _stageByOrderOfExecution.toList
    }

    def endedTasks: Set[Long] = {
      waitForListeners()
      _endedTasks.toSet
    }

    private def waitForListeners(): Unit = sc.listenerBus.waitUntilEmpty()
  }

  var sparkListener: EventInfoRecordingListener = null

  var blockManagerMaster: BlockManagerMaster = null
  var mapOutputTracker: MapOutputTrackerMaster = null
  var broadcastManager: BroadcastManager = null
  var securityMgr: SecurityManager = null
  var scheduler: DAGScheduler = null
  var dagEventProcessLoopTester: DAGSchedulerEventProcessLoopTester = null

  /**
   * Set of cache locations to return from our mock BlockManagerMaster.
   * Keys are (rdd ID, partition ID). Anything not present will return an empty
   * list of cache locations silently.
   */
  val cacheLocations = new HashMap[(Int, Int), Seq[BlockManagerId]]
  // stub out BlockManagerMaster.getLocations to use our cacheLocations
  class MyBlockManagerMaster(conf: SparkConf) extends BlockManagerMaster(null, null, conf, true) {
    override def getLocations(blockIds: Array[BlockId]): IndexedSeq[Seq[BlockManagerId]] = {
      blockIds.map {
        _.asRDDId.map { id => (id.rddId -> id.splitIndex)
        }.flatMap { key => cacheLocations.get(key)
        }.getOrElse(Seq())
      }.toIndexedSeq
    }
    override def removeExecutorAsync(execId: String): Unit = {
      // don't need to propagate to the driver, which we don't have
    }

    override def removeShufflePushMergerLocation(host: String): Unit = {
      // don't need to propagate to the driver, which we don't have
    }
  }

  /** The list of results that DAGScheduler has collected. */
  val results = new HashMap[Int, Any]()
  var failure: Exception = _
  val jobListener = new JobListener() {
    override def taskSucceeded(index: Int, result: Any) = results.put(index, result)
    override def jobFailed(exception: Exception) = { failure = exception }
  }

  /** A simple helper class for creating custom JobListeners */
  class SimpleListener extends JobListener {
    val results = new HashMap[Int, Any]
    var failure: Exception = null
    override def taskSucceeded(index: Int, result: Any): Unit = results.put(index, result)
    override def jobFailed(exception: Exception): Unit = { failure = exception }
  }

  class MyMapOutputTrackerMaster(
      conf: SparkConf,
      broadcastManager: BroadcastManager)
    extends MapOutputTrackerMaster(conf, broadcastManager, true) {

    override def sendTracker(message: Any): Unit = {
      // no-op, just so we can stop this to avoid leaking threads
    }
  }

  class MyDAGScheduler(
      sc: SparkContext,
      taskScheduler: TaskScheduler,
      listenerBus: LiveListenerBus,
      mapOutputTracker: MapOutputTrackerMaster,
      blockManagerMaster: BlockManagerMaster,
      env: SparkEnv,
      clock: Clock = new SystemClock(),
      shuffleMergeFinalize: Boolean = true,
      shuffleMergeRegister: Boolean = true
  ) extends DAGScheduler(
      sc, taskScheduler, listenerBus, mapOutputTracker, blockManagerMaster, env, clock) {

    // Capacity reported to the pipelined-group slot check. Defaults high so scheduling-logic tests
    // are not gated by the real (local[2]) backend capacity; a test can lower it to exercise the
    // fail-fast path.
    @volatile var maxConcurrentTasksForTest: Int = 1000
    override protected def maxConcurrentTasksForProfile(rpId: Int): Int = maxConcurrentTasksForTest

    // Seam for the free-slot admission check: outstanding (running + enqueued) task
    // demand of OTHER work. Default 0 so existing tests see a fully-free cluster; a test can set it
    // to model a busy neighbor.
    @volatile var outstandingTasksForOtherWorkForTest: (Int, Set[Int]) => Int = (_, _) => 0
    override protected def outstandingTasksForOtherWork(rpId: Int, excludeStageIds: Set[Int]): Int =
      outstandingTasksForOtherWorkForTest(rpId, excludeStageIds)

    // Seam for the hold state (SPARK-58828) read by the barrier retry-budget freeze. Default
    // false so existing tests are unaffected.
    @volatile var executorsHeldForTest: Boolean = false
    override protected def executorsHeld: Boolean = executorsHeldForTest

    /**
     * Schedules shuffle merge finalize.
     */
    override private[scheduler] def scheduleShuffleMergeFinalize(
        shuffleMapStage: ShuffleMapStage,
        delay: Long,
        registerMergeResults: Boolean = true): Unit = {
      if (shuffleMergeRegister && registerMergeResults) {
        for (part <- 0 until shuffleMapStage.shuffleDep.partitioner.numPartitions) {
          val mergeStatuses = Seq((part, makeMergeStatus("",
            shuffleMapStage.shuffleDep.shuffleMergeId)))
          handleRegisterMergeStatuses(shuffleMapStage, mergeStatuses)
        }
      }

      shuffleMapStage.shuffleDep.getFinalizeTask match {
        case Some(_) =>
          assert(delay == 0 && registerMergeResults)
        case None =>
      }

      shuffleMapStage.shuffleDep.setFinalizeTask(
          new DummyScheduledFuture(delay, registerMergeResults))
      if (shuffleMergeFinalize) {
        handleShuffleMergeFinalized(shuffleMapStage, shuffleMapStage.shuffleDep.shuffleMergeId)
      }
    }

    override private[scheduler] def handleTaskCompletion(event: CompletionEvent): Unit = {
      super.handleTaskCompletion(event)
      runningTaskInfos.get(event.task.stageId).foreach{ partitions =>
        partitions -= event.task.partitionId
        if (partitions.isEmpty) runningTaskInfos.remove(event.task.stageId)
      }
    }
  }

  override def beforeEach(): Unit = {
    super.beforeEach()
    firstInit = true
  }

  override def sc: SparkContext = {
    val sc = super.sc
    if (firstInit) {
      init(sc)
      firstInit = false
    }
    sc
  }

  private def init(sc: SparkContext): Unit = {
    sparkListener = new EventInfoRecordingListener
    failure = null
    sc.addSparkListener(sparkListener)
    taskSets.clear()
    tasksMarkedAsCompleted.clear()
    cancelledStages.clear()
    deferredStageIds.clear()
    deferredReplays.clear()
    classifiedStageSets.clear()
    cacheLocations.clear()
    results.clear()
    securityMgr = new SecurityManager(sc.getConf)
    broadcastManager = new BroadcastManager(true, sc.getConf)
    mapOutputTracker = spy[MyMapOutputTrackerMaster](
      new MyMapOutputTrackerMaster(sc.getConf, broadcastManager))
    blockManagerMaster = spy[MyBlockManagerMaster](new MyBlockManagerMaster(sc.getConf))
    doNothing().when(blockManagerMaster).updateRDDBlockVisibility(any(), any())
    scheduler = spy[MyDAGScheduler](new MyDAGScheduler(
      sc,
      taskScheduler,
      sc.listenerBus,
      mapOutputTracker,
      blockManagerMaster,
      sc.env))

    dagEventProcessLoopTester = new DAGSchedulerEventProcessLoopTester(scheduler)
  }

  override def afterEach(): Unit = {
    try {
      scheduler.stop()
      dagEventProcessLoopTester.stop()
      mapOutputTracker.stop()
      broadcastManager.stop()
    } finally {
      super.afterEach()
    }
  }

  override def afterAll(): Unit = {
    super.afterAll()
  }

  /**
   * Type of RDD we use for testing. Note that we should never call the real RDD compute methods.
   * This is a pair RDD type so it can always be used in ShuffleDependencies.
   */
  type PairOfIntsRDD = RDD[(Int, Int)]

  /**
   * Process the supplied event as if it were the top of the DAGScheduler event queue, expecting
   * the scheduler not to exit.
   *
   * After processing the event, submit waiting stages as is done on most iterations of the
   * DAGScheduler event loop.
   */
  private def runEvent(event: DAGSchedulerEvent): Unit = {
    // Ensure the initialization of various components
    sc
    dagEventProcessLoopTester.post(event)
    dagEventProcessLoopTester.runEvents()
  }

  /**
   * When we submit dummy Jobs, this is the compute function we supply. Except in a local test
   * below, we do not expect this function to ever be executed; instead, we will return results
   * directly through CompletionEvents.
   */
  private val jobComputeFunc = (context: TaskContext, it: Iterator[(_)]) =>
    it.next().asInstanceOf[Tuple2[_, _]]._1

  /** Send the given CompletionEvent messages for the tasks in the TaskSet. */
  private def complete(taskSet: TaskSet, taskEndInfos: Seq[(TaskEndReason, Any)]): Unit = {
    assert(taskSet.tasks.length >= taskEndInfos.size)
    for ((result, i) <- taskEndInfos.zipWithIndex) {
      if (i < taskSet.tasks.length) {
        runEvent(makeCompletionEvent(taskSet.tasks(i), result._1, result._2))
      }
    }
  }

  private def completeWithAccumulator(
      accumId: Long,
      taskSet: TaskSet,
      results: Seq[(TaskEndReason, Any)]): Unit = {
    assert(taskSet.tasks.length >= results.size)
    for ((result, i) <- results.zipWithIndex) {
      if (i < taskSet.tasks.length) {
        runEvent(makeCompletionEvent(
          taskSet.tasks(i),
          result._1,
          result._2,
          Seq(AccumulatorSuite.createLongAccum("", initValue = 1, id = accumId))))
      }
    }
  }

  /** Submits a job to the scheduler and returns the job id. */
  private def submit(
      rdd: RDD[_],
      partitions: Array[Int],
      func: (TaskContext, Iterator[_]) => _ = jobComputeFunc,
      listener: JobListener = jobListener,
      artifacts: JobArtifactSet = JobArtifactSet.getActiveOrDefault(sc),
      properties: Properties = null): Int = {
    val jobId = scheduler.nextJobId.getAndIncrement()
    runEvent(JobSubmitted(jobId, rdd, func, partitions, CallSite("", ""), listener, artifacts,
      properties))
    jobId
  }

  /** Submits a map stage to the scheduler and returns the job id. */
  private def submitMapStage(
      shuffleDep: ShuffleDependency[_, _, _],
      listener: JobListener = jobListener,
      artifacts: JobArtifactSet = JobArtifactSet.getActiveOrDefault(sc),
      properties: Properties = null): Int = {
    val jobId = scheduler.nextJobId.getAndIncrement()
    runEvent(MapStageSubmitted(jobId, shuffleDep, CallSite("", ""), listener, artifacts,
      properties))
    jobId
  }

  /** Sends TaskSetFailed to the scheduler. */
  private def failed(taskSet: TaskSet, message: String): Unit = {
    runEvent(TaskSetFailed(taskSet, message, None))
  }

  /** Sends JobCancelled to the DAG scheduler. */
  private def cancel(jobId: Int): Unit = {
    runEvent(JobCancelled(jobId, None))
  }

  /** Make some tasks in task set success and check results. */
  private def completeAndCheckAnswer(
      taskSet: TaskSet,
      taskEndInfos: Seq[(TaskEndReason, Any)],
      expected: Map[Int, Any]): Unit = {
    complete(taskSet, taskEndInfos)
    assert(this.results === expected)
  }

  /** Sends ShufflePushCompleted to the DAG scheduler. */
  private def pushComplete(
      shuffleId: Int, shuffleMergeId: Int, mapIndex: Int): Unit = {
    runEvent(ShufflePushCompleted(shuffleId, shuffleMergeId, mapIndex))
  }

  test("[SPARK-3353] parent stage should have lower stage id") {
    sc.parallelize(1 to 10).map(x => (x, x)).reduceByKey(_ + _, 4).count()
    val stageByOrderOfExecution = sparkListener.stageByOrderOfExecution
    assert(stageByOrderOfExecution.length === 2)
    assert(stageByOrderOfExecution(0) < stageByOrderOfExecution(1))
  }

  /**
   * This test ensures that DAGScheduler build stage graph correctly.
   *
   * Suppose you have the following DAG:
   *
   * [A] <--(s_A)-- [B] <--(s_B)-- [C] <--(s_C)-- [D]
   *             \                /
   *               <-------------
   *
   * Here, RDD B has a shuffle dependency on RDD A, and RDD C has shuffle dependency on both
   * B and A. The shuffle dependency IDs are numbers in the DAGScheduler, but to make the example
   * easier to understand, let's call the shuffled data from A shuffle dependency ID s_A and the
   * shuffled data from B shuffle dependency ID s_B.
   *
   * Note: [] means an RDD, () means a shuffle dependency.
   */
  test("[SPARK-13902] Ensure no duplicate stages are created") {
    val rddA = new MyRDD(sc, 1, Nil)
    val shuffleDepA = new ShuffleDependency(rddA, new HashPartitioner(1))
    val s_A = shuffleDepA.shuffleId

    val rddB = new MyRDD(sc, 1, List(shuffleDepA), tracker = mapOutputTracker)
    val shuffleDepB = new ShuffleDependency(rddB, new HashPartitioner(1))
    val s_B = shuffleDepB.shuffleId

    val rddC = new MyRDD(sc, 1, List(shuffleDepA, shuffleDepB), tracker = mapOutputTracker)
    val shuffleDepC = new ShuffleDependency(rddC, new HashPartitioner(1))
    val s_C = shuffleDepC.shuffleId

    val rddD = new MyRDD(sc, 1, List(shuffleDepC), tracker = mapOutputTracker)

    submit(rddD, Array(0))

    assert(scheduler.shuffleIdToMapStage.size === 3)
    assert(scheduler.activeJobs.size === 1)

    val mapStageA = scheduler.shuffleIdToMapStage(s_A)
    val mapStageB = scheduler.shuffleIdToMapStage(s_B)
    val mapStageC = scheduler.shuffleIdToMapStage(s_C)
    val finalStage = scheduler.activeJobs.head.finalStage

    assert(mapStageA.parents.isEmpty)
    assert(mapStageB.parents === List(mapStageA))
    assert(mapStageC.parents === List(mapStageA, mapStageB))
    assert(finalStage.parents === List(mapStageC))

    completeShuffleMapStageSuccessfully(0, 0, 1)
    completeShuffleMapStageSuccessfully(1, 0, 1)
    completeShuffleMapStageSuccessfully(2, 0, 1)
    completeAndCheckAnswer(taskSets(3), Seq((Success, 42)), Map(0 -> 42))
    assertDataStructuresEmpty()
  }

  // Note that this test is NOT perfectly reproducible when there is a deadlock as it uses
  // Thread.sleep, but it should never fail / flake when there is no deadlock.
  // If this test starts to flake, this shows that there is a deadlock!
  test("No Deadlock between getCacheLocs and CoalescedRDD") {
    val rdd = sc.parallelize(1 to 10, numSlices = 10)
    val coalescedRDD = rdd.coalesce(2)
    val executionContext = ThreadUtils.newDaemonFixedThreadPool(
      nThreads = 2, "test-getCacheLocs")
    // Used to only make progress on getCacheLocs after we acquired the lock to the RDD.
    val rddLock = new java.util.concurrent.Semaphore(0)
    val partitionsFuture = executionContext.submit(new Runnable {
      override def run(): Unit = {
        coalescedRDD.stateLock.synchronized {
          rddLock.release(1)
          // Try to access the partitions of the coalescedRDD. This will cause a call to
          // getCacheLocs internally.
          Thread.sleep(5000)
          coalescedRDD.partitions
        }
      }
    })
    val getCacheLocsFuture = executionContext.submit(new Runnable {
      override def run(): Unit = {
        rddLock.acquire()
        // Access the cache locations.
        // If the partition location cache is locked before the stateLock is locked,
        // we'll run into a deadlock.
        sc.dagScheduler.getCacheLocs(coalescedRDD)
      }
    })
    // If any of the futures throw a TimeOutException, this shows that there is a deadlock between
    // getCacheLocs and accessing partitions of an RDD.
    getCacheLocsFuture.get(120, TimeUnit.SECONDS)
    partitionsFuture.get(120, TimeUnit.SECONDS)
  }

  test("All shuffle files on the storage endpoint should be cleaned up when it is lost") {
    conf.set(config.SHUFFLE_SERVICE_ENABLED.key, "true")
    conf.set("spark.files.fetchFailure.unRegisterOutputOnHost", "true")
    runEvent(ExecutorAdded("hostA-exec1", "hostA"))
    runEvent(ExecutorAdded("hostA-exec2", "hostA"))
    runEvent(ExecutorAdded("hostB-exec", "hostB"))
    val firstRDD = new MyRDD(sc, 3, Nil)
    val firstShuffleDep = new ShuffleDependency(firstRDD, new HashPartitioner(3))
    val firstShuffleId = firstShuffleDep.shuffleId
    val shuffleMapRdd = new MyRDD(sc, 3, List(firstShuffleDep))
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(3))
    val secondShuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 1, List(shuffleDep))
    submit(reduceRdd, Array(0))
    // map stage1 completes successfully, with one task on each executor
    val uncompressedSizes = createArray(1, 2L)
    complete(taskSets(0), Seq(
      (Success,
        MapStatus(
          BlockManagerId("hostA-exec1", "hostA", 12345), uncompressedSizes, mapTaskId = 5)),
      (Success,
        MapStatus(
          BlockManagerId("hostA-exec2", "hostA", 12345), uncompressedSizes, mapTaskId = 6)),
      (Success, makeMapStatus("hostB", 1, mapTaskId = 7))
    ))
    // map stage2 completes successfully, with one task on each executor
    complete(taskSets(1), Seq(
      (Success,
        MapStatus(
          BlockManagerId("hostA-exec1", "hostA", 12345), uncompressedSizes, mapTaskId = 8)),
      (Success,
        MapStatus(
          BlockManagerId("hostA-exec2", "hostA", 12345), uncompressedSizes, mapTaskId = 9)),
      (Success, makeMapStatus("hostB", 1, mapTaskId = 10))
    ))
    // make sure our test setup is correct
    val initialMapStatus1 = mapOutputTracker.shuffleStatuses(firstShuffleId).mapStatuses
    //  val initialMapStatus1 = mapOutputTracker.mapStatuses.get(0).get
    assert(initialMapStatus1.count(_ != null) === 3)
    assert(initialMapStatus1.map{_.location.executorId}.toSet ===
      Set("hostA-exec1", "hostA-exec2", "hostB-exec"))
    assert(initialMapStatus1.map{_.mapId}.toSet === Set(5, 6, 7))

    val initialMapStatus2 = mapOutputTracker.shuffleStatuses(secondShuffleId).mapStatuses
    //  val initialMapStatus1 = mapOutputTracker.mapStatuses.get(0).get
    assert(initialMapStatus2.count(_ != null) === 3)
    assert(initialMapStatus2.map{_.location.executorId}.toSet ===
      Set("hostA-exec1", "hostA-exec2", "hostB-exec"))
    assert(initialMapStatus2.map{_.mapId}.toSet === Set(8, 9, 10))

    // reduce stage fails with a fetch failure from one host
    complete(taskSets(2), Seq(
      (FetchFailed(BlockManagerId("hostA-exec2", "hostA", 12345),
        firstShuffleId, 0L, 0, 0, "ignored"),
        null)
    ))

    // Here is the main assertion -- make sure that we de-register
    // the map outputs for both map stage from both executors on hostA

    val mapStatus1 = mapOutputTracker.shuffleStatuses(firstShuffleId).mapStatuses
    assert(mapStatus1.count(_ != null) === 1)
    assert(mapStatus1(2).location.executorId === "hostB-exec")
    assert(mapStatus1(2).location.host === "hostB")

    val mapStatus2 = mapOutputTracker.shuffleStatuses(secondShuffleId).mapStatuses
    assert(mapStatus2.count(_ != null) === 1)
    assert(mapStatus2(2).location.executorId === "hostB-exec")
    assert(mapStatus2(2).location.host === "hostB")
  }

  test("SPARK-32003: All shuffle files for executor should be cleaned up on fetch failure") {
    conf.set(config.SHUFFLE_SERVICE_ENABLED.key, "true")

    val shuffleMapRdd = new MyRDD(sc, 3, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(3))
    val shuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 3, List(shuffleDep), tracker = mapOutputTracker)

    submit(reduceRdd, Array(0, 1, 2))
    // Map stage completes successfully,
    // two tasks are run on an executor on hostA and one on an executor on hostB
    completeShuffleMapStageSuccessfully(0, 0, 3, Seq("hostA", "hostA", "hostB"))
    // Now the executor on hostA is lost
    runEvent(ExecutorLost("hostA-exec", ExecutorExited(-100, false, "Container marked as failed")))
    // Executor is removed but shuffle files are not unregistered
    verify(blockManagerMaster, times(1)).removeExecutorAsync("hostA-exec")
    verify(mapOutputTracker, times(0)).removeOutputsOnExecutor("hostA-exec", true)

    // The MapOutputTracker has all the shuffle files
    val mapStatuses = mapOutputTracker.shuffleStatuses(shuffleId).mapStatuses
    assert(mapStatuses.count(_ != null) === 3)
    assert(mapStatuses.count(s => s != null && s.location.executorId == "hostA-exec") === 2)
    assert(mapStatuses.count(s => s != null && s.location.executorId == "hostB-exec") === 1)

    // Now a fetch failure from the lost executor occurs
    complete(taskSets(1), Seq(
      (FetchFailed(makeBlockManagerId("hostA"), shuffleId, 0L, 0, 0, "ignored"), null)
    ))
    // blockManagerMaster.removeExecutorAsync is not called again
    // but shuffle files are unregistered
    verify(blockManagerMaster, times(1)).removeExecutorAsync("hostA-exec")
    verify(mapOutputTracker, times(1))
      .removeOutputsOnExecutor("hostA-exec", true, Some(shuffleId), false)

    // Shuffle files for hostA-exec should be lost
    assert(mapStatuses.count(_ != null) === 1)
    assert(mapStatuses.count(s => s != null && s.location.executorId == "hostA-exec") === 0)
    assert(mapStatuses.count(s => s != null && s.location.executorId == "hostB-exec") === 1)

    // Additional fetch failure from the executor does not result in further call to
    // mapOutputTracker.removeOutputsOnExecutor
    complete(taskSets(1), Seq(
      (FetchFailed(makeBlockManagerId("hostA"), shuffleId, 0L, 1, 0, "ignored"), null)
    ))
    verify(mapOutputTracker, times(1))
      .removeOutputsOnExecutor("hostA-exec", true, Some(shuffleId), false)
  }

  test("zero split job") {
    var numResults = 0
    var failureReason: Option[Exception] = None
    val fakeListener = new JobListener() {
      override def taskSucceeded(partition: Int, value: Any): Unit = numResults += 1
      override def jobFailed(exception: Exception): Unit = {
        failureReason = Some(exception)
      }
    }
    val jobId = submit(new MyRDD(sc, 0, Nil), Array(), listener = fakeListener)
    assert(numResults === 0)
    cancel(jobId)
    assert(failureReason.isDefined)
    checkError(
      exception = failureReason.get.asInstanceOf[SparkException],
      condition = "SPARK_JOB_CANCELLED",
      sqlState = "XXKDA",
      parameters = scala.collection.immutable.Map("jobId" -> "0", "reason" -> "")
    )
  }

  test("run trivial job") {
    submit(new MyRDD(sc, 1, Nil), Array(0))
    completeAndCheckAnswer(taskSets(0), Seq((Success, 42)), Map(0 -> 42))
    assertDataStructuresEmpty()
  }

  test("run trivial job w/ dependency") {
    val baseRdd = new MyRDD(sc, 1, Nil)
    val finalRdd = new MyRDD(sc, 1, List(new OneToOneDependency(baseRdd)))
    submit(finalRdd, Array(0))
    completeAndCheckAnswer(taskSets(0), Seq((Success, 42)), Map(0 -> 42))
    assertDataStructuresEmpty()
  }

  test("equals and hashCode AccumulableInfo") {
    val accInfo1 = new AccumulableInfo(
      1, Some("a1"), Some("delta1"), Some("val1"), internal = true, countFailedValues = false)
    val accInfo2 = new AccumulableInfo(
      1, Some("a1"), Some("delta1"), Some("val1"), internal = false, countFailedValues = false)
    val accInfo3 = new AccumulableInfo(
      1, Some("a1"), Some("delta1"), Some("val1"), internal = false, countFailedValues = false)
    assert(accInfo1 !== accInfo2)
    assert(accInfo2 === accInfo3)
    assert(accInfo2.hashCode() === accInfo3.hashCode())
  }

  test("cache location preferences w/ dependency") {
    val baseRdd = new MyRDD(sc, 1, Nil).cache()
    val finalRdd = new MyRDD(sc, 1, List(new OneToOneDependency(baseRdd)))
    cacheLocations(baseRdd.id -> 0) =
      Seq(makeBlockManagerId("hostA"), makeBlockManagerId("hostB"))
    submit(finalRdd, Array(0))
    val taskSet = taskSets(0)
    assertLocations(taskSet, Seq(Seq("hostA", "hostB")))
    completeAndCheckAnswer(taskSet, Seq((Success, 42)), Map(0 -> 42))
    assertDataStructuresEmpty()
  }

  test("regression test for getCacheLocs") {
    val rdd = new MyRDD(sc, 3, Nil).cache()
    cacheLocations(rdd.id -> 0) =
      Seq(makeBlockManagerId("hostA"), makeBlockManagerId("hostB"))
    cacheLocations(rdd.id -> 1) =
      Seq(makeBlockManagerId("hostB"), makeBlockManagerId("hostC"))
    cacheLocations(rdd.id -> 2) =
      Seq(makeBlockManagerId("hostC"), makeBlockManagerId("hostD"))
    val locs = scheduler.getCacheLocs(rdd).map(_.map(_.host))
    assert(locs === Seq(Seq("hostA", "hostB"), Seq("hostB", "hostC"), Seq("hostC", "hostD")))
  }

  /**
   * This test ensures that if a particular RDD is cached, RDDs earlier in the dependency chain
   * are not computed. It constructs the following chain of dependencies:
   * +---+ shuffle +---+    +---+    +---+
   * | A |<--------| B |<---| C |<---| D |
   * +---+         +---+    +---+    +---+
   * Here, B is derived from A by performing a shuffle, C has a one-to-one dependency on B,
   * and D similarly has a one-to-one dependency on C. If none of the RDDs were cached, this
   * set of RDDs would result in a two stage job: one ShuffleMapStage, and a ResultStage that
   * reads the shuffled data from RDD A. This test ensures that if C is cached, the scheduler
   * doesn't perform a shuffle, and instead computes the result using a single ResultStage
   * that reads C's cached data.
   */
  test("getMissingParentStages should consider all ancestor RDDs' cache statuses") {
    val rddA = new MyRDD(sc, 1, Nil)
    val rddB = new MyRDD(sc, 1, List(new ShuffleDependency(rddA, new HashPartitioner(1))),
      tracker = mapOutputTracker)
    val rddC = new MyRDD(sc, 1, List(new OneToOneDependency(rddB))).cache()
    val rddD = new MyRDD(sc, 1, List(new OneToOneDependency(rddC)))
    cacheLocations(rddC.id -> 0) =
      Seq(makeBlockManagerId("hostA"), makeBlockManagerId("hostB"))
    submit(rddD, Array(0))
    assert(scheduler.runningStages.size === 1)
    // Make sure that the scheduler is running the final result stage.
    // Because C is cached, the shuffle map stage to compute A does not need to be run.
    assert(scheduler.runningStages.head.isInstanceOf[ResultStage])
  }

  test("avoid exponential blowup when getting preferred locs list") {
    // Build up a complex dependency graph with repeated zip operations, without preferred locations
    var rdd: RDD[_] = new MyRDD(sc, 1, Nil)
    (1 to 30).foreach(_ => rdd = rdd.zip(rdd))
    // getPreferredLocs runs quickly, indicating that exponential graph traversal is avoided.
    failAfter(10.seconds) {
      val preferredLocs = scheduler.getPreferredLocs(rdd, 0)
      // No preferred locations are returned.
      assert(preferredLocs.length === 0)
    }
  }

  test("unserializable task") {
    val unserializableRdd = new MyRDD(sc, 1, Nil) {
      class UnserializableClass
      val unserializable = new UnserializableClass
    }
    submit(unserializableRdd, Array(0))
    assert(failure.getMessage.startsWith(
      "Job aborted due to stage failure: Task not serializable:"))
    assert(sparkListener.failedStages === Seq(0))
    assertDataStructuresEmpty()
  }

  test("trivial job failure") {
    submit(new MyRDD(sc, 1, Nil), Array(0))
    failed(taskSets(0), "some failure")
    assert(failure.getMessage === "Job aborted due to stage failure: some failure")
    assert(sparkListener.failedStages === Seq(0))
    assertDataStructuresEmpty()
  }

  test("trivial job cancellation") {
    val rdd = new MyRDD(sc, 1, Nil)
    val jobId = submit(rdd, Array(0))
    cancel(jobId)
    checkError(
      exception = failure.asInstanceOf[SparkException],
      condition = "SPARK_JOB_CANCELLED",
      sqlState = "XXKDA",
      parameters = scala.collection.immutable.Map("jobId" -> jobId.toString, "reason" -> "")
    )
    assert(sparkListener.failedStages === Seq(0))
    assertDataStructuresEmpty()
  }

  test("job cancellation no-kill backend") {
    // make sure that the DAGScheduler doesn't crash when the TaskScheduler
    // doesn't implement killTask()
    val noKillTaskScheduler = new TaskScheduler() {
      override def schedulingMode: SchedulingMode = SchedulingMode.FIFO
      override def rootPool: Pool = new Pool("", schedulingMode, 0, 0)
      override def start(): Unit = {}
      override def stop(exitCode: Int): Unit = {}
      override def submitTasks(taskSet: TaskSet): Unit = {
        taskSets += taskSet
      }
      override def killTaskAttempt(
          taskId: Long, interruptThread: Boolean, reason: String): Boolean = {
        throw new UnsupportedOperationException
      }
      override def killAllTaskAttempts(
        stageId: Int, interruptThread: Boolean, reason: String): Unit = {
        throw new UnsupportedOperationException
      }
      override def notifyPartitionCompletion(stageId: Int, partitionId: Int): Unit = {
        throw new UnsupportedOperationException
      }
      override def setDAGScheduler(dagScheduler: DAGScheduler): Unit = {}
      override def defaultParallelism(): Int = 2
      override def executorHeartbeatReceived(
          execId: String,
          accumUpdates: Array[(Long, Seq[AccumulatorV2[_, _]])],
          blockManagerId: BlockManagerId,
          executorUpdates: Map[(Int, Int), ExecutorMetrics]): Boolean = true
      override def executorLost(executorId: String, reason: ExecutorLossReason): Unit = {}
      override def workerRemoved(workerId: String, host: String, message: String): Unit = {}
      override def applicationAttemptId(): Option[String] = None
      override def executorDecommission(
        executorId: String,
        decommissionInfo: ExecutorDecommissionInfo): Unit = {}
      override def getExecutorDecommissionState(
        executorId: String): Option[ExecutorDecommissionState] = None
    }
    val noKillScheduler = new DAGScheduler(
      sc,
      noKillTaskScheduler,
      sc.listenerBus,
      mapOutputTracker,
      blockManagerMaster,
      sc.env)
    dagEventProcessLoopTester = new DAGSchedulerEventProcessLoopTester(noKillScheduler)
    val jobId = submit(new MyRDD(sc, 1, Nil), Array(0))
    cancel(jobId)
    // Because the job wasn't actually cancelled, we shouldn't have received a failure message.
    assert(failure === null)

    // When the task set completes normally, state should be correctly updated.
    completeAndCheckAnswer(taskSets(0), Seq((Success, 42)), Map(0 -> 42))
    assertDataStructuresEmpty()

    assert(sparkListener.failedStages.isEmpty)
    assert(sparkListener.successfulStages.contains(0))
  }

  test("run trivial shuffle") {
    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(1))
    val shuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 1, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0))
    completeShuffleMapStageSuccessfully(0, 0, 1)
    assert(mapOutputTracker.getMapSizesByExecutorId(shuffleId, 0).map(_._1).toSet ===
      HashSet(makeBlockManagerId("hostA"), makeBlockManagerId("hostB")))
    completeAndCheckAnswer(taskSets(1), Seq((Success, 42)), Map(0 -> 42))
    assertDataStructuresEmpty()
  }

  test("run trivial shuffle with fetch failure") {
    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val shuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0, 1))
    completeShuffleMapStageSuccessfully(0, 0, reduceRdd.partitions.length)
    // the 2nd ResultTask failed
    complete(taskSets(1), Seq(
      (Success, 42),
      (FetchFailed(makeBlockManagerId("hostA"), shuffleId, 0L, 0, 0, "ignored"), null)))
    verify(blockManagerMaster, times(1)).removeExecutorAsync("hostA-exec")
    // ask the scheduler to try it again
    scheduler.resubmitFailedStages()
    // have the 2nd attempt pass
    complete(taskSets(2), Seq((Success, makeMapStatus("hostA", reduceRdd.partitions.length))))
    // we can see both result blocks now
    assert(mapOutputTracker.getMapSizesByExecutorId(shuffleId, 0).map(_._1.host).toSet ===
      HashSet("hostA", "hostB"))
    completeAndCheckAnswer(taskSets(3), Seq((Success, 43)), Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  private val shuffleFileLossTests = Seq(
    ("executor process lost with shuffle service", ExecutorProcessLost("", None), true, false),
    ("worker lost with shuffle service", ExecutorProcessLost("", Some("hostA")), true, true),
    ("worker lost without shuffle service", ExecutorProcessLost("", Some("hostA")), false, true),
    ("executor failure with shuffle service", ExecutorKilled, true, false),
    ("executor failure without shuffle service", ExecutorKilled, false, true))

  for ((eventDescription, event, shuffleServiceOn, expectFileLoss) <- shuffleFileLossTests) {
    val maybeLost = if (expectFileLoss) {
      "lost"
    } else {
      "not lost"
    }
    test(s"shuffle files $maybeLost when $eventDescription") {
      conf.set(config.SHUFFLE_SERVICE_ENABLED.key, shuffleServiceOn.toString)
      assert(sc.env.blockManager.externalShuffleServiceEnabled == shuffleServiceOn)

      val shuffleMapRdd = new MyRDD(sc, 2, Nil)
      val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(1))
      val shuffleId = shuffleDep.shuffleId
      val reduceRdd = new MyRDD(sc, 1, List(shuffleDep), tracker = mapOutputTracker)
      submit(reduceRdd, Array(0))
      completeShuffleMapStageSuccessfully(0, 0, 1)
      val expectHostFileLoss = event match {
        case ExecutorProcessLost(_, workerHost, _) => workerHost.isDefined
        case _ => false
      }
      runEvent(ExecutorLost("hostA-exec", event))
      verify(blockManagerMaster, times(1)).removeExecutorAsync("hostA-exec")
      if (expectFileLoss) {
        if (expectHostFileLoss) {
          verify(mapOutputTracker, times(1)).removeOutputsOnHost("hostA", true)
        } else {
          verify(mapOutputTracker, times(1)).removeOutputsOnExecutor("hostA-exec", true)
        }
        intercept[MetadataFetchFailedException] {
          mapOutputTracker.getMapSizesByExecutorId(shuffleId, 0)
        }
      } else {
        verify(mapOutputTracker, times(0)).removeOutputsOnExecutor("hostA-exec", true)
        assert(mapOutputTracker.getMapSizesByExecutorId(shuffleId, 0).map(_._1).toSet ===
          HashSet(makeBlockManagerId("hostA"), makeBlockManagerId("hostB")))
      }
    }
  }

  test("SPARK-42689: worker loss with reliable shuffle storage") {
    // This is a variant of "worker lost without shuffle service" case from shuffleFileLossTests
    // except that spark is using a shuffle driver component which stores shuffle data reliably
    // outside of the executor - hence loss of executor does not result in any cleanup

    conf.set(config.SHUFFLE_IO_PLUGIN_CLASS.key,
      classOf[TestShuffleDataIOWithMockedComponents].getName)
    when(sc.shuffleDriverComponents.supportsReliableStorage()).thenReturn(true)

    val event = ExecutorProcessLost("", Some("hostA"))
    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(1))
    val shuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 1, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0))
    completeShuffleMapStageSuccessfully(0, 0, 1)
    runEvent(ExecutorLost("hostA-exec", event))
    verify(blockManagerMaster, times(1)).removeExecutorAsync("hostA-exec")
    verify(mapOutputTracker, times(0)).removeOutputsOnExecutor("hostA-exec", true)
    assert(mapOutputTracker.getMapSizesByExecutorId(shuffleId, 0).map(_._1).toSet ===
      HashSet(makeBlockManagerId("hostA"), makeBlockManagerId("hostB")))
  }

  /** Runs a job over one reliably-stored shuffle (service off) and completes its map stage. */
  private def submitReliableShuffleJob(
      numMaps: Int,
      numReduces: Int,
      hostNames: Seq[String] = Nil): (Int, ReliablyStoredShuffleDependency) = {
    conf.set(config.SHUFFLE_SERVICE_ENABLED.key, "false")
    val shuffleMapRdd = new MyRDD(sc, numMaps, Nil)
    val shuffleDep =
      new ReliablyStoredShuffleDependency(shuffleMapRdd, new HashPartitioner(numReduces))
    val reduceRdd = new MyRDD(sc, numReduces, List(shuffleDep), tracker = mapOutputTracker)
    val jobId = submit(reduceRdd, (0 until numReduces).toArray)
    val stageId = scheduler.shuffleIdToMapStage(shuffleDep.shuffleId).id
    completeShuffleMapStageSuccessfully(stageId, 0, numReduces, hostNames = hostNames)
    (jobId, shuffleDep)
  }

  test("SPARK-59138: executor loss keeps a reliably-stored shuffle but drops a local-disk one") {
    // No external shuffle service, so only the reliably-stored shuffle survives executor loss.
    conf.set(config.SHUFFLE_SERVICE_ENABLED.key, "false")

    val reliableRdd = new MyRDD(sc, 2, Nil)
    val reliableDep = new ReliablyStoredShuffleDependency(reliableRdd, new HashPartitioner(1))
    val localRdd = new MyRDD(sc, 2, Nil)
    val localDep = new ShuffleDependency(localRdd, new HashPartitioner(1))
    val reduceRdd = new MyRDD(sc, 1, List(reliableDep, localDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0))

    // Two independent map stages, one per shuffle; complete both on hostA / hostB.
    completeShuffleMapStageSuccessfully(0, 0, 1)
    completeShuffleMapStageSuccessfully(1, 0, 1)

    runEvent(ExecutorLost("hostA-exec", ExecutorKilled))
    verify(mapOutputTracker, times(1)).removeOutputsOnExecutor("hostA-exec", true)

    // Reliable shuffle keeps hostA's output; local-disk shuffle loses it.
    assert(mapOutputTracker.getMapSizesByExecutorId(reliableDep.shuffleId, 0).map(_._1).toSet ===
      HashSet(makeBlockManagerId("hostA"), makeBlockManagerId("hostB")))
    intercept[MetadataFetchFailedException] {
      mapOutputTracker.getMapSizesByExecutorId(localDep.shuffleId, 0)
    }
  }

  test("SPARK-59138: per-shuffle reliablyStored=false overrides a global supportsReliableStorage") {
    // Global flag true, but one shuffle reports Some(false); the per-shuffle value must win.
    conf.set(config.SHUFFLE_SERVICE_ENABLED.key, "false")
    conf.set(config.SHUFFLE_IO_PLUGIN_CLASS.key,
      classOf[TestShuffleDataIOWithMockedComponents].getName)
    when(sc.shuffleDriverComponents.supportsReliableStorage()).thenReturn(true)

    val reliableRdd = new MyRDD(sc, 2, Nil)
    val reliableDep = new ReliablyStoredShuffleDependency(reliableRdd, new HashPartitioner(1))
    val fallbackRdd = new MyRDD(sc, 2, Nil)
    val fallbackDep =
      new ReliablyStoredShuffleDependency(fallbackRdd, new HashPartitioner(1), Some(false))
    val reduceRdd = new MyRDD(sc, 1, List(reliableDep, fallbackDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0))

    completeShuffleMapStageSuccessfully(0, 0, 1)
    completeShuffleMapStageSuccessfully(1, 0, 1)

    runEvent(ExecutorLost("hostA-exec", ExecutorKilled))

    // Some(true) keeps hostA's output; Some(false) loses it despite the global flag.
    assert(mapOutputTracker.getMapSizesByExecutorId(reliableDep.shuffleId, 0).map(_._1).toSet ===
      HashSet(makeBlockManagerId("hostA"), makeBlockManagerId("hostB")))
    intercept[MetadataFetchFailedException] {
      mapOutputTracker.getMapSizesByExecutorId(fallbackDep.shuffleId, 0)
    }
  }

  /** Global flag on, two shuffles with empty reliablyStored, completed on hostA / hostB. */
  private def submitGlobalReliableEmptyHandleJob(shuffleServiceEnabled: Boolean = false)
      : (ShuffleDependency[Int, Int, Nothing], ShuffleDependency[Int, Int, Nothing]) = {
    conf.set(config.SHUFFLE_SERVICE_ENABLED.key, shuffleServiceEnabled.toString)
    conf.set(config.SHUFFLE_IO_PLUGIN_CLASS.key,
      classOf[TestShuffleDataIOWithMockedComponents].getName)
    when(sc.shuffleDriverComponents.supportsReliableStorage()).thenReturn(true)
    val depA = new ShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(1))
    val depB = new ShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(1))
    assert(!depA.shuffleHandle.reliablyStored.isPresent)
    submit(new MyRDD(sc, 1, List(depA, depB), tracker = mapOutputTracker), Array(0))
    completeShuffleMapStageSuccessfully(0, 0, 1)
    completeShuffleMapStageSuccessfully(1, 0, 1)
    (depA, depB)
  }

  test("SPARK-59138: with global supportsReliableStorage and empty handles, executor loss " +
    "neither scans nor bumps the epoch, and a later FetchFailed clears only the failed shuffle") {
    val (depA, depB) = submitGlobalReliableEmptyHandleJob()
    val epochBefore = mapOutputTracker.getEpoch
    runEvent(ExecutorLost("hostA-exec", ExecutorKilled))
    verify(mapOutputTracker, never()).removeOutputsOnExecutor("hostA-exec", true)
    assert(mapOutputTracker.getEpoch === epochBefore)
    assert(mapOutputTracker.getNumAvailableOutputs(depA.shuffleId) === 2)

    runEvent(makeCompletionEvent(taskSets(2).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), depA.shuffleId, 0L, 0, 0, "ignored"), null))
    assert(mapOutputTracker.getNumAvailableOutputs(depA.shuffleId) === 1)
    assert(mapOutputTracker.getNumAvailableOutputs(depB.shuffleId) === 2)
  }

  for (pushBased <- Seq(false, true)) {
    test("SPARK-59138: with global supportsReliableStorage and empty handles, worker-host loss " +
      s"keeps map output (pushBased=$pushBased)") {
      // With push-based shuffle the host pass still runs, to drop the host's merge results.
      if (pushBased) {
        initPushBasedShuffleConfs(conf)
        DAGSchedulerSuite.clearMergerLocs()
        DAGSchedulerSuite.addMergerLocs(Seq("hostA", "hostB"))
      }
      val (depA, depB) = submitGlobalReliableEmptyHandleJob()
      def hasMergeResultOnHostA: Boolean = mapOutputTracker.shuffleStatuses(depA.shuffleId)
        .mergeStatuses.exists(s => s != null && s.location.host == "hostA")
      if (pushBased) {
        mapOutputTracker.registerMergeResult(depA.shuffleId, 0,
          makeMergeStatus("hostA", depA.shuffleMergeId, isShufflePushMerger = true))
        assert(hasMergeResultOnHostA)
      }
      val epochBefore = mapOutputTracker.getEpoch

      runEvent(ExecutorLost("hostA-exec", ExecutorProcessLost("", Some("hostA"))))

      assert(mapOutputTracker.getNumAvailableOutputs(depA.shuffleId) === 2)
      assert(mapOutputTracker.getNumAvailableOutputs(depB.shuffleId) === 2)
      if (pushBased) {
        verify(mapOutputTracker, times(1)).removeOutputsOnHost("hostA", true)
        assert(!hasMergeResultOnHostA)
        assert(mapOutputTracker.getEpoch > epochBefore)
      } else {
        verify(mapOutputTracker, never()).removeOutputsOnHost("hostA", true)
        assert(mapOutputTracker.getEpoch === epochBefore)
      }
    }
  }

  test("SPARK-59138: with global supportsReliableStorage and empty handles, worker removal keeps " +
    "outputs and a FetchFailed clears only the failed shuffle") {
    val (depA, depB) = submitGlobalReliableEmptyHandleJob()
    val epochBefore = mapOutputTracker.getEpoch

    runEvent(WorkerRemoved("worker-hostA", "hostA", "ignored"))
    assert(mapOutputTracker.getNumAvailableOutputs(depA.shuffleId) === 2)
    assert(mapOutputTracker.getNumAvailableOutputs(depB.shuffleId) === 2)
    // Only reliable output on hostA and no merge result: nothing removed, so no epoch bump.
    assert(mapOutputTracker.getEpoch === epochBefore)

    runEvent(makeCompletionEvent(taskSets(2).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), depA.shuffleId, 0L, 0, 0, "ignored"), null))
    assert(mapOutputTracker.getNumAvailableOutputs(depA.shuffleId) === 1)
    assert(mapOutputTracker.getNumAvailableOutputs(depB.shuffleId) === 2)
  }

  test("SPARK-59138: a duplicate same-epoch FetchFailed for a reliable shuffle is fenced by the " +
    "per-shuffle bypass") {
    // The first reliable FetchFailed bypasses the executor fence; a same-epoch duplicate must be
    // fenced by the per-shuffle entry.
    val shuffleDep = submitReliableShuffleJob(numMaps = 2, numReduces = 2)._2
    val shuffleId = shuffleDep.shuffleId

    // Executor loss preserves the reliable shuffle and stamps the executor fence.
    runEvent(ExecutorLost("hostA-exec", ExecutorKilled))

    // First same-epoch reliable FetchFailed: fence rejects it, per-shuffle bypass cleans.
    runEvent(makeCompletionEvent(taskSets(1).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleId, 0L, 0, 0, "ignored"), null))

    // Duplicate at the same epoch: fenced by the per-shuffle entry, no re-clean.
    runEvent(makeCompletionEvent(taskSets(1).tasks(1),
      FetchFailed(makeBlockManagerId("hostA"), shuffleId, 0L, 0, 1, "ignored"), null))

    verify(mapOutputTracker, times(1))
      .removeOutputsOnExecutor("hostA-exec", true, Some(shuffleId), true)
  }

  test("SPARK-59138: map-output FetchFailed clears the failed shuffle's co-located maps in one " +
    "pass while an unrelated reliable shuffle on the same executor survives") {
    // A FetchFailed clears all of the failed reliable shuffle's maps on hostA; another reliable
    // shuffle there stays.
    conf.set(config.SHUFFLE_SERVICE_ENABLED.key, "false")

    val failedRdd = new MyRDD(sc, 2, Nil)
    val failedDep = new ReliablyStoredShuffleDependency(failedRdd, new HashPartitioner(1))
    val otherRdd = new MyRDD(sc, 1, Nil)
    val otherDep = new ReliablyStoredShuffleDependency(otherRdd, new HashPartitioner(1))
    val reduceRdd = new MyRDD(sc, 1, List(failedDep, otherDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0))

    // Both shuffles' maps land on hostA; the failed shuffle's two maps must clear, the other's not.
    completeShuffleMapStageSuccessfully(0, 0, 1, hostNames = Seq("hostA", "hostA"))
    completeShuffleMapStageSuccessfully(1, 0, 1, hostNames = Seq("hostA", "hostA"))

    complete(taskSets(2), Seq(
      (FetchFailed(makeBlockManagerId("hostA"), failedDep.shuffleId, 0L, 0, 0, "ignored"), null)))

    // The failed shuffle loses both hostA maps in one pass.
    assert(mapOutputTracker.getNumAvailableOutputs(failedDep.shuffleId) === 0)
    intercept[MetadataFetchFailedException] {
      mapOutputTracker.getMapSizesByExecutorId(failedDep.shuffleId, 0)
    }
    // The unrelated reliable shuffle keeps hostA's output.
    assert(mapOutputTracker.getMapSizesByExecutorId(otherDep.shuffleId, 0).map(_._1).toSet ===
      HashSet(makeBlockManagerId("hostA")))
  }

  test("SPARK-59138: a delayed same-epoch FetchFailed is fenced after a local shuffle's retry " +
    "re-registers output") {
    // A delayed same-epoch FetchFailed must be fenced, or it deletes the recomputed map 0.
    conf.set(config.SHUFFLE_SERVICE_ENABLED.key, "false")

    val localRdd = new MyRDD(sc, 2, Nil)
    val localDep = new ShuffleDependency(localRdd, new HashPartitioner(2))
    val localShuffleId = localDep.shuffleId
    val reduceRdd = new MyRDD(sc, 2, List(localDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0, 1))

    val localStageId = scheduler.shuffleIdToMapStage(localShuffleId).id
    completeShuffleMapStageSuccessfully(localStageId, 0, 2, hostNames = Seq("hostA", "hostA"))

    // First FetchFailed for L clears both hostA maps and stamps the executor fence; L resubmits.
    runEvent(makeCompletionEvent(taskSets(1).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), localShuffleId, 0L, 0, 0, "ignored"), null))
    assert(mapOutputTracker.getNumAvailableOutputs(localShuffleId) === 0)
    scheduler.resubmitFailedStages()

    // Retry re-registers L's map 0 on the still-live hostA; map 1 stays pending.
    val retry = taskSets.last
    assert(retry.stageId === localStageId)
    runEvent(makeCompletionEvent(retry.tasks(0), Success,
      makeMapStatus("hostA", reduceRdd.partitions.length)))
    assert(mapOutputTracker.getNumAvailableOutputs(localShuffleId) === 1)

    // Delayed same-epoch duplicate for map 1: fenced, so map 0 survives.
    runEvent(makeCompletionEvent(taskSets(1).tasks(1),
      FetchFailed(makeBlockManagerId("hostA"), localShuffleId, 1L, 1, 1, "ignored"), null))

    verify(mapOutputTracker, times(1))
      .removeOutputsOnExecutor("hostA-exec", true, Some(localShuffleId), false)
    assert(mapOutputTracker.getNumAvailableOutputs(localShuffleId) === 1)
  }

  test("SPARK-59138: a reliable-shuffle FetchFailed bypass cleans only the failed shuffle, " +
    "leaving a co-located shuffle's recomputed output intact") {
    // A delayed FetchFailed for reliable R bypasses the executor fence but clears only R.
    conf.set(config.SHUFFLE_SERVICE_ENABLED.key, "false")

    val reliableRdd = new MyRDD(sc, 2, Nil)
    val reliableDep = new ReliablyStoredShuffleDependency(reliableRdd, new HashPartitioner(2))
    val localRdd = new MyRDD(sc, 2, Nil)
    val localDep = new ShuffleDependency(localRdd, new HashPartitioner(2))
    val reduceRdd = new MyRDD(sc, 2, List(reliableDep, localDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0, 1))

    val reliableStageId = scheduler.shuffleIdToMapStage(reliableDep.shuffleId).id
    val localStageId = scheduler.shuffleIdToMapStage(localDep.shuffleId).id
    completeShuffleMapStageSuccessfully(reliableStageId, 0, 2, hostNames = Seq("hostA", "hostA"))
    completeShuffleMapStageSuccessfully(localStageId, 0, 2, hostNames = Seq("hostA", "hostA"))
    assert(mapOutputTracker.getNumAvailableOutputs(reliableDep.shuffleId) === 2)

    // L's FetchFailed clears its hostA maps and stamps the executor fence.
    runEvent(makeCompletionEvent(taskSets(2).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), localDep.shuffleId, 0L, 0, 0, "ignored"), null))
    assert(mapOutputTracker.getNumAvailableOutputs(localDep.shuffleId) === 0)
    scheduler.resubmitFailedStages()

    // L's retry re-registers map 0 on hostA; map 1 stays pending.
    val retry = taskSets.last
    assert(retry.stageId === localStageId)
    runEvent(makeCompletionEvent(retry.tasks(0), Success,
      makeMapStatus("hostA", reduceRdd.partitions.length)))
    assert(mapOutputTracker.getNumAvailableOutputs(localDep.shuffleId) === 1)

    // Delayed original-attempt FetchFailed for R bypasses the executor fence, restricted to R.
    taskSets(2).tasks(1).epoch = 0
    runEvent(makeCompletionEvent(taskSets(2).tasks(1),
      FetchFailed(makeBlockManagerId("hostA"), reliableDep.shuffleId, 0L, 0, 1, "ignored"), null))

    // Both R maps on hostA are cleared; L's recomputed map survives.
    assert(mapOutputTracker.getNumAvailableOutputs(reliableDep.shuffleId) === 0)
    assert(mapOutputTracker.getNumAvailableOutputs(localDep.shuffleId) === 1)
  }

  test("SPARK-59138: an older reliable-shuffle FetchFailed bypass does not lower the executor " +
    "fence, so a later same-epoch duplicate stays fenced") {
    // An older reliable bypass (E1 < E2) must not lower the executor fence L's cleanup set at E2,
    // or a duplicate L failure at E2 would clean again.
    conf.set(config.SHUFFLE_SERVICE_ENABLED.key, "false")

    val reliableRdd = new MyRDD(sc, 2, Nil)
    val reliableDep = new ReliablyStoredShuffleDependency(reliableRdd, new HashPartitioner(2))
    val localRdd = new MyRDD(sc, 2, Nil)
    val localDep = new ShuffleDependency(localRdd, new HashPartitioner(2))
    val localShuffleId = localDep.shuffleId
    val reduceRdd = new MyRDD(sc, 2, List(reliableDep, localDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0, 1))

    completeShuffleMapStageSuccessfully(0, 0, 2)
    completeShuffleMapStageSuccessfully(1, 0, 2)

    // Genuine executor-wide failure for L at epoch E2 stamps the fence at E2.
    taskSets(2).tasks(0).epoch = 100
    runEvent(makeCompletionEvent(taskSets(2).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), localShuffleId, 0L, 0, 0, "ignored"), null))

    // Older reliable failure for R at epoch E1 < E2 bypasses the fence but must not lower it.
    taskSets(2).tasks(1).epoch = 50
    runEvent(makeCompletionEvent(taskSets(2).tasks(1),
      FetchFailed(makeBlockManagerId("hostA"), reliableDep.shuffleId, 0L, 0, 1, "ignored"), null))

    // Duplicate L failure at E2: the fence is still E2, so it stays fenced (no second cleanup).
    taskSets(2).tasks(0).epoch = 100
    runEvent(makeCompletionEvent(taskSets(2).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), localShuffleId, 0L, 0, 0, "ignored"), null))

    verify(mapOutputTracker, times(1))
      .removeOutputsOnExecutor("hostA-exec", true, Some(localShuffleId), false)
    verify(mapOutputTracker, times(1))
      .removeOutputsOnExecutor("hostA-exec", true, Some(reliableDep.shuffleId), true)
  }

  test("SPARK-59138: a reliable-shuffle bypass records its fence at the executor fence, so an " +
    "older straggler for that shuffle stays fenced") {
    // L's cleanup at epoch 10 stamps the executor fence at 10. R's FetchFailed at epoch 7 bypasses
    // it. Another R FetchFailed at epoch 9 predates the same fence, so it must not bypass again.
    conf.set(config.SHUFFLE_SERVICE_ENABLED.key, "false")

    val reliableRdd = new MyRDD(sc, 2, Nil)
    val reliableDep = new ReliablyStoredShuffleDependency(reliableRdd, new HashPartitioner(2))
    val localRdd = new MyRDD(sc, 2, Nil)
    val localDep = new ShuffleDependency(localRdd, new HashPartitioner(2))
    val reduceRdd = new MyRDD(sc, 2, List(reliableDep, localDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0, 1))

    completeShuffleMapStageSuccessfully(0, 0, 2)
    completeShuffleMapStageSuccessfully(1, 0, 2)

    taskSets(2).tasks(0).epoch = 10
    runEvent(makeCompletionEvent(taskSets(2).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), localDep.shuffleId, 0L, 0, 0, "ignored"), null))

    taskSets(2).tasks(1).epoch = 7
    runEvent(makeCompletionEvent(taskSets(2).tasks(1),
      FetchFailed(makeBlockManagerId("hostA"), reliableDep.shuffleId, 0L, 0, 1, "ignored"), null))

    taskSets(2).tasks(1).epoch = 9
    runEvent(makeCompletionEvent(taskSets(2).tasks(1),
      FetchFailed(makeBlockManagerId("hostA"), reliableDep.shuffleId, 1L, 1, 1, "ignored"), null))

    verify(mapOutputTracker, times(1))
      .removeOutputsOnExecutor("hostA-exec", true, Some(reliableDep.shuffleId), true)
  }

  test("SPARK-59138: a FetchFailed for an ordinary shuffle records no reliable-loss fence entry") {
    conf.set(config.SHUFFLE_SERVICE_ENABLED.key, "false")
    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val reduceRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0, 1))
    completeShuffleMapStageSuccessfully(0, 0, 2)

    runEvent(makeCompletionEvent(taskSets(1).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleDep.shuffleId, 0L, 0, 0, "ignored"), null))

    assert(mapOutputTracker.getNumAvailableOutputs(shuffleDep.shuffleId) === 1)
    assert(scheduler.reliableShuffleFileLostEpochSize === 0)
  }

  test("SPARK-59138: reliable-loss fence entries are retired when their shuffle is cleaned up") {
    // Cleaning up a shuffle's map stage must drop its fence entries.
    val (jobId, reliableDep) =
      submitReliableShuffleJob(numMaps = 2, numReduces = 2, hostNames = Seq("hostA", "hostA"))

    // Reliable FetchFailed runs a genuine cleanup and records a per-shuffle fence entry.
    runEvent(makeCompletionEvent(taskSets(1).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), reliableDep.shuffleId, 0L, 0, 0, "ignored"), null))
    assert(scheduler.reliableShuffleFileLostEpochSize === 1)

    // Cancelling the job tears down its stages; the shuffle's fence entries must be retired.
    cancel(jobId)
    assert(scheduler.reliableShuffleFileLostEpochSize === 0)
  }

  for (reliable <- Seq(true, false)) {
    test(s"SPARK-59138: a FetchFailed that aborts the job leaves no fence entry " +
      s"(reliable=$reliable)") {
      // The abort retires the map stage's fences first; the handler must not re-create one.
      conf.set(config.STAGE_MAX_CONSECUTIVE_ATTEMPTS, 1)
      conf.set(config.SHUFFLE_SERVICE_ENABLED.key, "false")
      val shuffleMapRdd = new MyRDD(sc, 2, Nil)
      val partitioner = new HashPartitioner(2)
      val shuffleDep = if (reliable) {
        new ReliablyStoredShuffleDependency(shuffleMapRdd, partitioner)
      } else {
        new ShuffleDependency(shuffleMapRdd, partitioner)
      }
      val reduceRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
      submit(reduceRdd, Array(0, 1))
      completeShuffleMapStageSuccessfully(0, 0, 2)

      runEvent(makeCompletionEvent(taskSets(1).tasks(0),
        FetchFailed(makeBlockManagerId("hostA"), shuffleDep.shuffleId, 0L, 0, 0, "ignored"),
        null))

      assert(failure != null && failure.getMessage.contains("maximum allowable"))
      assert(!scheduler.shuffleIdToMapStage.contains(shuffleDep.shuffleId))
      assert(scheduler.reliableShuffleFileLostEpochSize === 0)
    }
  }

  test("SPARK-59138: a merged-chunk FetchFailed for a reliable shuffle keeps its reliable map " +
    "output") {
    // A merged-chunk failure (mapIndex == -1) must not clear reliable map output. Host-level
    // unregister is on so that, without the mapIndex guard, hostA's map output would be cleared.
    initPushBasedShuffleConfs(conf)
    conf.set(config.UNREGISTER_OUTPUT_ON_HOST_ON_FETCH_FAILURE, true)
    DAGSchedulerSuite.clearMergerLocs()
    DAGSchedulerSuite.addMergerLocs(Seq("host1", "host2", "host3", "host4", "host5"))
    scheduler = new MyDAGScheduler(
      sc, taskScheduler, sc.listenerBus, mapOutputTracker, blockManagerMaster, sc.env,
      shuffleMergeFinalize = false, shuffleMergeRegister = false)
    dagEventProcessLoopTester = new DAGSchedulerEventProcessLoopTester(scheduler)

    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ReliablyStoredShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val shuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0, 1))

    completeShuffleMapStageSuccessfully(0, 0, 2)
    val shuffleMapStage = scheduler.stageIdToStage(0).asInstanceOf[ShuffleMapStage]
    scheduler.handleRegisterMergeStatuses(shuffleMapStage,
      Seq((0, makeMergeStatus("hostA", shuffleDep.shuffleMergeId, isShufflePushMerger = true))))
    scheduler.handleShuffleMergeFinalized(shuffleMapStage, shuffleDep.shuffleMergeId)
    assert(mapOutputTracker.getNumAvailableMergeResults(shuffleId) == 1)
    assert(mapOutputTracker.getNumAvailableOutputs(shuffleId) === 2)

    // Drops the merge result but keeps the reliable map output.
    val mergerId = Some(BlockManagerId.SHUFFLE_MERGER_IDENTIFIER)
    runEvent(makeCompletionEvent(taskSets(1).tasks(0),
      FetchFailed(makeBlockManagerId("hostA", execId = mergerId),
        shuffleId, -1L, -1, 0, "corruption"), null))
    assert(mapOutputTracker.getNumAvailableMergeResults(shuffleId) == 0)
    assert(mapOutputTracker.getNumAvailableOutputs(shuffleId) === 2)
  }

  test("SPARK-59138: a FetchFailed with no map index from a real executor still cleans the " +
    "reliable shuffle there") {
    // Only a merged-chunk failure at the push merger keeps the failed shuffle's map output.
    val (_, shuffleDep) = submitReliableShuffleJob(numMaps = 2, numReduces = 1)
    runEvent(makeCompletionEvent(taskSets(1).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleDep.shuffleId, -1L, -1, 0, "ignored"),
      null))
    assert(mapOutputTracker.getNumAvailableOutputs(shuffleDep.shuffleId) === 1)
  }

  test("SPARK-59138: a FetchFailed cleanup that removes nothing still advances the epoch") {
    // Shuffle B has no output on hostA, and A's output there is reliable, so the cleanup removes
    // nothing. It still bumps the epoch, or a map task later finishing on hostA-exec at the old
    // epoch would be ignored as possibly bogus.
    conf.set(config.SHUFFLE_SERVICE_ENABLED.key, "false")
    conf.set(config.SHUFFLE_IO_PLUGIN_CLASS.key,
      classOf[TestShuffleDataIOWithMockedComponents].getName)
    when(sc.shuffleDriverComponents.supportsReliableStorage()).thenReturn(true)
    val depA = new ShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val depB = new ShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    submit(new MyRDD(sc, 2, List(depA, depB), tracker = mapOutputTracker), Array(0, 1))
    completeShuffleMapStageSuccessfully(0, 0, 2)
    completeShuffleMapStageSuccessfully(1, 0, 2, hostNames = Seq("hostB", "hostB"))

    val task0 = taskSets(2).tasks(0)
    val task1 = taskSets(2).tasks(1)
    val taskEpoch = task0.epoch
    assert(taskEpoch === mapOutputTracker.getEpoch && task1.epoch === taskEpoch)
    runEvent(makeCompletionEvent(task0,
      FetchFailed(makeBlockManagerId("hostA"), depB.shuffleId, -1L, -1, 0, "ignored"), null))
    assert(mapOutputTracker.getNumAvailableOutputs(depA.shuffleId) === 2)
    val epochAfterCleanup = mapOutputTracker.getEpoch
    assert(epochAfterCleanup > taskEpoch)

    // A stale FetchFailed from a task launched before that cleanup is still fenced.
    runEvent(makeCompletionEvent(task1,
      FetchFailed(makeBlockManagerId("hostA"), depB.shuffleId, -1L, -1, 1, "ignored"), null))
    verify(mapOutputTracker, times(1))
      .removeOutputsOnExecutor("hostA-exec", true, Some(depB.shuffleId), false)
    assert(mapOutputTracker.getEpoch === epochAfterCleanup)
  }

  test("SPARK-59138: with the external shuffle service on, executor loss skips the shuffle " +
    "registry walk") {
    val (depA, _) = submitGlobalReliableEmptyHandleJob(shuffleServiceEnabled = true)
    val epochBefore = mapOutputTracker.getEpoch
    runEvent(ExecutorLost("hostA-exec", ExecutorKilled))
    verify(mapOutputTracker, never()).hasUnreliablyStoredShuffle
    verify(mapOutputTracker, never()).removeOutputsOnExecutor("hostA-exec", true)
    assert(mapOutputTracker.getEpoch === epochBefore)
    assert(mapOutputTracker.getNumAvailableOutputs(depA.shuffleId) === 2)
  }

  test("SPARK-59138: a host-scope reliable-shuffle FetchFailed bypass cleans only the failed " +
    "shuffle on the host") {
    // Same as the executor-scope bypass test, but the service is on and host-level unregister is
    // set, so the bypass goes through removeOutputsOnHost.
    conf.set(config.SHUFFLE_SERVICE_ENABLED.key, "true")
    conf.set(config.UNREGISTER_OUTPUT_ON_HOST_ON_FETCH_FAILURE, true)
    scheduler = new MyDAGScheduler(
      sc, taskScheduler, sc.listenerBus, mapOutputTracker, blockManagerMaster, sc.env)
    dagEventProcessLoopTester = new DAGSchedulerEventProcessLoopTester(scheduler)

    val reliableDep =
      new ReliablyStoredShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val localDep = new ShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val reduceRdd = new MyRDD(sc, 2, List(reliableDep, localDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0, 1))
    val reliableStageId = scheduler.shuffleIdToMapStage(reliableDep.shuffleId).id
    val localStageId = scheduler.shuffleIdToMapStage(localDep.shuffleId).id
    completeShuffleMapStageSuccessfully(reliableStageId, 0, 2, hostNames = Seq("hostA", "hostA"))
    completeShuffleMapStageSuccessfully(localStageId, 0, 2, hostNames = Seq("hostA", "hostA"))

    // L's FetchFailed clears L on hostA and stamps the executor fence. L's retry re-registers
    // map 0 on hostA.
    runEvent(makeCompletionEvent(taskSets(2).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), localDep.shuffleId, 0L, 0, 0, "ignored"), null))
    assert(mapOutputTracker.getNumAvailableOutputs(localDep.shuffleId) === 0)
    scheduler.resubmitFailedStages()
    val retry = taskSets.last
    assert(retry.stageId === localStageId)
    runEvent(makeCompletionEvent(retry.tasks(0), Success,
      makeMapStatus("hostA", reduceRdd.partitions.length)))
    assert(mapOutputTracker.getNumAvailableOutputs(localDep.shuffleId) === 1)

    // Delayed FetchFailed for R bypasses the fence and clears only R on hostA.
    taskSets(2).tasks(1).epoch = 0
    runEvent(makeCompletionEvent(taskSets(2).tasks(1),
      FetchFailed(makeBlockManagerId("hostA"), reliableDep.shuffleId, 0L, 0, 1, "ignored"), null))
    verify(mapOutputTracker, times(1))
      .removeOutputsOnHost("hostA", true, Some(reliableDep.shuffleId), true)
    assert(mapOutputTracker.getNumAvailableOutputs(reliableDep.shuffleId) === 0)
    assert(mapOutputTracker.getNumAvailableOutputs(localDep.shuffleId) === 1)
  }

  test("SPARK-59138: a pipelined group's FetchFailed on a reliable regular prefix cleans that " +
    "prefix on the executor") {
    conf.set(config.SHUFFLE_SERVICE_ENABLED.key, "false")
    // Materialize two reliable shuffles with map 0 on hostA. Only `prefixDep` feeds the group.
    val prefixDep =
      new ReliablyStoredShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(3))
    val otherDep =
      new ReliablyStoredShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(1))
    submit(new MyRDD(sc, 1, List(prefixDep, otherDep), tracker = mapOutputTracker), Array(0))
    completeShuffleMapStageSuccessfully(
      scheduler.shuffleIdToMapStage(prefixDep.shuffleId).id, 0, 3)
    completeShuffleMapStageSuccessfully(
      scheduler.shuffleIdToMapStage(otherDep.shuffleId).id, 0, 1)
    complete(taskSets(2), Seq((Success, 1)))
    val taskSetsBefore = taskSets.size

    val producerRdd = new MyRDD(sc, 3, List(prefixDep), tracker = mapOutputTracker)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    submit(new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker), Array(0, 1))
    assert(taskSets.size === taskSetsBefore + 2, "producer and consumer gang-submitted")

    // The producer fails fetching hostA's map 0 of the prefix: the group aborts, and the prefix's
    // hostA output is unregistered while the other reliable shuffle's stays.
    runEvent(makeCompletionEvent(taskSets(taskSetsBefore).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), prefixDep.shuffleId, 0L, 0, 0, "ignored"), null))
    assert(failure != null)
    assert(mapOutputTracker.getNumAvailableOutputs(prefixDep.shuffleId) === 1)
    assert(mapOutputTracker.getNumAvailableOutputs(otherDep.shuffleId) === 2)
  }

  test("SPARK-28967 properties must be cloned before posting to listener bus for 0 partition") {
    val properties = new Properties()
    val func = (context: TaskContext, it: Iterator[(_)]) => 1
    val resultHandler = (taskIndex: Int, result: Int) => {}
    val assertionError = new AtomicReference[TestFailedException](
      new TestFailedException("Listener didn't receive expected JobStart event", 0))
    val listener = new SparkListener() {
      override def onJobStart(event: SparkListenerJobStart): Unit = {
        try {
          // spark.job.description can be implicitly set for 0 partition jobs.
          // So event.properties and properties can be different. See SPARK-29997.
          event.properties.remove(SparkContext.SPARK_JOB_DESCRIPTION)
          properties.remove(SparkContext.SPARK_JOB_DESCRIPTION)

          assert(event.properties.equals(properties), "Expected same content of properties, " +
            s"but got properties with different content. props in caller ${properties} /" +
            s" props in event ${event.properties}")
          assert(event.properties.ne(properties), "Expected instance with different identity, " +
            "but got same instance.")
          assertionError.set(null)
        } catch {
          case e: TestFailedException => assertionError.set(e)
        }
      }
    }
    sc.addSparkListener(listener)

    // 0 partition
    val testRdd = new MyRDD(sc, 0, Nil)
    val waiter = scheduler.submitJob(testRdd, func, Seq.empty, CallSite.empty,
      resultHandler, properties)
    sc.listenerBus.waitUntilEmpty()
    assert(assertionError.get() === null)
  }

  // Helper function to validate state when creating tests for task failures
  private def checkStageId(stageId: Int, attempt: Int, stageAttempt: TaskSet): Unit = {
    assert(stageAttempt.stageId === stageId)
    assert(stageAttempt.stageAttemptId == attempt)
  }

  // Helper functions to extract commonly used code in Fetch Failure test cases
  private def setupStageAbortTest(sc: SparkContext): Unit = {
    sc.listenerBus.addToSharedQueue(new EndListener())
    ended = false
    jobResult = null
  }

  // Create a new Listener to confirm that the listenerBus sees the JobEnd message
  // when we abort the stage. This message will also be consumed by the EventLoggingListener
  // so this will propagate up to the user.
  var ended = false
  var jobResult : JobResult = null

  class EndListener extends SparkListener {
    override def onJobEnd(jobEnd: SparkListenerJobEnd): Unit = {
      jobResult = jobEnd.jobResult
      ended = true
    }
  }

  /**
   * Common code to get the next stage attempt, confirm it's the one we expect, and complete it
   * successfully.
   *
   * @param stageId - The current stageId
   * @param attemptIdx - The current attempt count
   * @param numShufflePartitions - The number of partitions in the next stage
   * @param hostNames - Host on which each task in the task set is executed. In case no hostNames
   *                  are provided, the tasks will progressively complete on hostA, hostB, etc.
   */
  private def completeShuffleMapStageSuccessfully(
      stageId: Int,
      attemptIdx: Int,
      numShufflePartitions: Int,
      hostNames: Seq[String] = Seq.empty[String],
      checksumVal: Long = 0): Unit = {
    def compareStageAttempt(taskSet: TaskSet): Boolean = {
      taskSet.stageId == stageId && taskSet.stageAttemptId == attemptIdx
    }

    val stageAttemptOpt = taskSets.find(compareStageAttempt(_))
    assert(stageAttemptOpt.isDefined)
    val stageAttempt = stageAttemptOpt.get
    complete(stageAttempt, stageAttempt.tasks.zipWithIndex.map {
      case (task, idx) =>
        val hostName = if (idx < hostNames.size) {
          hostNames(idx)
        } else {
          s"host${('A' + idx).toChar}"
        }
        (Success, makeMapStatus(hostName, numShufflePartitions, checksumVal = checksumVal))
    }.toSeq)
  }

  /**
   * Common code to get the next stage attempt, confirm it's the one we expect, and complete it
   * with all FetchFailure.
   *
   * @param stageId - The current stageId
   * @param attemptIdx - The current attempt count
   * @param shuffleDep - The shuffle dependency of the stage with a fetch failure
   */
  private def completeNextStageWithFetchFailure(
      stageId: Int,
      attemptIdx: Int,
      shuffleDep: ShuffleDependency[_, _, _],
      srcHost: String = "hostA"): Unit = {
    val stageAttempt = taskSets.last
    checkStageId(stageId, attemptIdx, stageAttempt)
    complete(stageAttempt, stageAttempt.tasks.zipWithIndex.map { case (task, idx) =>
      (FetchFailed(makeBlockManagerId(srcHost), shuffleDep.shuffleId, 0L, 0, idx, "ignored"), null)
    }.toSeq)
  }

  /**
   * Common code to get the next result stage attempt, confirm it's the one we expect, and
   * complete it with a success where we return 42.
   *
   * @param stageId - The current stageId
   * @param attemptIdx - The current attempt count
   */
  private def completeNextResultStageWithSuccess(
      stageId: Int,
      attemptIdx: Int,
      partitionToResult: Int => Int = _ => 42): Unit = {
    val stageAttempt = taskSets.last
    checkStageId(stageId, attemptIdx, stageAttempt)
    assert(scheduler.stageIdToStage(stageId).isInstanceOf[ResultStage])
    val taskResults = stageAttempt.tasks.zipWithIndex.map { case (task, idx) =>
      (Success, partitionToResult(idx))
    }
    complete(stageAttempt, taskResults.toSeq)
  }

  /**
   * In this test, we simulate a job where many tasks in the same stage fail. We want to show
   * that many fetch failures inside a single stage attempt do not trigger an abort
   * on their own, but only when there are enough failing stage attempts.
   */
  test("Single stage fetch failure should not abort the stage.") {
    setupStageAbortTest(sc)

    val parts = 8
    val shuffleMapRdd = new MyRDD(sc, parts, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(parts))
    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, (0 until parts).toArray)

    completeShuffleMapStageSuccessfully(0, 0, numShufflePartitions = parts)

    completeNextStageWithFetchFailure(1, 0, shuffleDep)

    // Resubmit and confirm that now all is well
    scheduler.resubmitFailedStages()

    assert(scheduler.runningStages.nonEmpty)
    assert(!ended)

    // Complete stage 0 and then stage 1 with a "42"
    completeShuffleMapStageSuccessfully(0, 1, numShufflePartitions = parts)
    completeNextResultStageWithSuccess(1, 1)

    // Confirm job finished successfully
    sc.listenerBus.waitUntilEmpty()
    assert(ended)
    assert(results === (0 until parts).map { idx => idx -> 42 }.toMap)
    assertDataStructuresEmpty()
  }

  test("SPARK-40481: Multiple consecutive stage fetch failures from decommissioned executor " +
    "should not fail job when ignoreDecommissionFetchFailure is enabled.") {
    conf.set(config.STAGE_IGNORE_DECOMMISSION_FETCH_FAILURE.key, "true")

    setupStageAbortTest(sc)
    val parts = 2
    val shuffleMapRdd = new MyRDD(sc, parts, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(parts))
    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, (0 until parts).toArray)

    for (attempt <- 0 until scheduler.maxConsecutiveStageAttempts) {
      // Complete all the tasks for the current attempt of stage 0 successfully
      completeShuffleMapStageSuccessfully(0, attempt, numShufflePartitions = parts,
        Seq("hostA", "hostB"))

      // Only make first attempt fail due to executor decommission
      if (attempt == 0) {
        taskScheduler.executorDecommission("hostA-exec", ExecutorDecommissionInfo(""))
      } else {
        taskScheduler.executorsPendingDecommission.clear()
      }
      // Now we should have a new taskSet, for a new attempt of stage 1.
      // Fail all these tasks with FetchFailure
      completeNextStageWithFetchFailure(1, attempt, shuffleDep)

      // this will trigger a resubmission of stage 0, since we've lost some of its
      // map output, for the next iteration through the loop
      scheduler.resubmitFailedStages()
   }

    // Confirm job finished successfully
    sc.listenerBus.waitUntilEmpty()
    assert(scheduler.runningStages.nonEmpty)
    assert(!ended)
  }

  /**
   * In this test we simulate a job failure where the first stage completes successfully and
   * the second stage fails due to a fetch failure. Multiple successive fetch failures of a stage
   * trigger an overall job abort to avoid endless retries.
   */
  test("Multiple consecutive stage fetch failures should lead to job being aborted.") {
    setupStageAbortTest(sc)

    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val reduceRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0, 1))

    for (attempt <- 0 until scheduler.maxConsecutiveStageAttempts) {
      // Complete all the tasks for the current attempt of stage 0 successfully
      completeShuffleMapStageSuccessfully(0, attempt, numShufflePartitions = 2)

      // Now we should have a new taskSet, for a new attempt of stage 1.
      // Fail all these tasks with FetchFailure
      completeNextStageWithFetchFailure(1, attempt, shuffleDep)

      // this will trigger a resubmission of stage 0, since we've lost some of its
      // map output, for the next iteration through the loop
      scheduler.resubmitFailedStages()

      if (attempt < scheduler.maxConsecutiveStageAttempts - 1) {
        assert(scheduler.runningStages.nonEmpty)
        assert(!ended)
      } else {
        // Stage should have been aborted and removed from running stages
        assertDataStructuresEmpty()
        sc.listenerBus.waitUntilEmpty()
        assert(ended)
        jobResult match {
          case JobFailed(reason) =>
            assert(reason.getMessage.contains("ResultStage 1 () has failed the maximum"))
          case other => fail(s"expected JobFailed, not $other")
        }
      }
    }
  }

  /**
   * In this test, we create a job with two consecutive shuffles, and simulate 2 failures for each
   * shuffle fetch. In total In total, the job has had four failures overall but not four failures
   * for a particular stage, and as such should not be aborted.
   */
  test("Failures in different stages should not trigger an overall abort") {
    setupStageAbortTest(sc)

    val shuffleOneRdd = new MyRDD(sc, 2, Nil).cache()
    val shuffleDepOne = new ShuffleDependency(shuffleOneRdd, new HashPartitioner(2))
    val shuffleTwoRdd = new MyRDD(sc, 2, List(shuffleDepOne), tracker = mapOutputTracker).cache()
    val shuffleDepTwo = new ShuffleDependency(shuffleTwoRdd, new HashPartitioner(1))
    val finalRdd = new MyRDD(sc, 1, List(shuffleDepTwo), tracker = mapOutputTracker)
    submit(finalRdd, Array(0))

    // In the first two iterations, Stage 0 succeeds and stage 1 fails. In the next two iterations,
    // stage 2 fails.
    for (attempt <- 0 until scheduler.maxConsecutiveStageAttempts) {
      // Complete all the tasks for the current attempt of stage 0 successfully
      completeShuffleMapStageSuccessfully(0, attempt, numShufflePartitions = 2)

      if (attempt < scheduler.maxConsecutiveStageAttempts / 2) {
        // Now we should have a new taskSet, for a new attempt of stage 1.
        // Fail all these tasks with FetchFailure
        completeNextStageWithFetchFailure(1, attempt, shuffleDepOne)
      } else {
        completeShuffleMapStageSuccessfully(1, attempt, numShufflePartitions = 1)

        // Fail stage 2
        completeNextStageWithFetchFailure(2,
          attempt - scheduler.maxConsecutiveStageAttempts / 2, shuffleDepTwo)
      }

      // this will trigger a resubmission of stage 0, since we've lost some of its
      // map output, for the next iteration through the loop
      scheduler.resubmitFailedStages()
    }

    completeShuffleMapStageSuccessfully(0, 4, numShufflePartitions = 2)
    completeShuffleMapStageSuccessfully(1, 4, numShufflePartitions = 1)

    // Succeed stage2 with a "42"
    completeNextResultStageWithSuccess(2, scheduler.maxConsecutiveStageAttempts / 2)

    assert(results === Map(0 -> 42))
    assertDataStructuresEmpty()
  }

  /**
   * In this test we demonstrate that only consecutive failures trigger a stage abort. A stage may
   * fail multiple times, succeed, then fail a few more times (because its run again by downstream
   * dependencies). The total number of failed attempts for one stage will go over the limit,
   * but that doesn't matter, since they have successes in the middle.
   */
  test("Non-consecutive stage failures don't trigger abort") {
    setupStageAbortTest(sc)

    val shuffleOneRdd = new MyRDD(sc, 2, Nil).cache()
    val shuffleDepOne = new ShuffleDependency(shuffleOneRdd, new HashPartitioner(2))
    val shuffleTwoRdd = new MyRDD(sc, 2, List(shuffleDepOne), tracker = mapOutputTracker).cache()
    val shuffleDepTwo = new ShuffleDependency(shuffleTwoRdd, new HashPartitioner(1))
    val finalRdd = new MyRDD(sc, 1, List(shuffleDepTwo), tracker = mapOutputTracker)
    submit(finalRdd, Array(0))

    // First, execute stages 0 and 1, failing stage 1 up to MAX-1 times.
    for (attempt <- 0 until scheduler.maxConsecutiveStageAttempts - 1) {
      // Make each task in stage 0 success
      completeShuffleMapStageSuccessfully(0, attempt, numShufflePartitions = 2)

      // Now we should have a new taskSet, for a new attempt of stage 1.
      // Fail these tasks with FetchFailure
      completeNextStageWithFetchFailure(1, attempt, shuffleDepOne)

      scheduler.resubmitFailedStages()

      // Confirm we have not yet aborted
      assert(scheduler.runningStages.nonEmpty)
      assert(!ended)
    }

    // Rerun stage 0 and 1 to step through the task set
    completeShuffleMapStageSuccessfully(0, 3, numShufflePartitions = 2)
    completeShuffleMapStageSuccessfully(1, 3, numShufflePartitions = 1)

    // Fail stage 2 so that stage 1 is resubmitted when we call scheduler.resubmitFailedStages()
    completeNextStageWithFetchFailure(2, 0, shuffleDepTwo)

    scheduler.resubmitFailedStages()

    // Rerun stage 0 to step through the task set
    completeShuffleMapStageSuccessfully(0, 4, numShufflePartitions = 2)

    // Now again, fail stage 1 (up to MAX_FAILURES) but confirm that this doesn't trigger an abort
    // since we succeeded in between.
    completeNextStageWithFetchFailure(1, 4, shuffleDepOne)

    scheduler.resubmitFailedStages()

    // Confirm we have not yet aborted
    assert(scheduler.runningStages.nonEmpty)
    assert(!ended)

    // Next, succeed all and confirm output
    // Rerun stage 0 + 1
    completeShuffleMapStageSuccessfully(0, 5, numShufflePartitions = 2)
    completeShuffleMapStageSuccessfully(1, 5, numShufflePartitions = 1)

    // Succeed stage 2 and verify results
    completeNextResultStageWithSuccess(2, 1)

    assertDataStructuresEmpty()
    sc.listenerBus.waitUntilEmpty()
    assert(ended)
    assert(results === Map(0 -> 42))
  }

  test("trivial shuffle with multiple fetch failures") {
    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val shuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0, 1))
    completeShuffleMapStageSuccessfully(0, 0, reduceRdd.partitions.length)
    // The MapOutputTracker should know about both map output locations.
    assert(mapOutputTracker.getMapSizesByExecutorId(shuffleId, 0).map(_._1.host).toSet ===
      HashSet("hostA", "hostB"))

    // The first result task fails, with a fetch failure for the output from the first mapper.
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleId, 0L, 0, 0, "ignored"),
      null))
    assert(sparkListener.failedStages.contains(1))

    // The second ResultTask fails, with a fetch failure for the output from the second mapper.
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleId, 1L, 1, 1, "ignored"),
      null))
    // The SparkListener should not receive redundant failure events.
    assert(sparkListener.failedStages.size === 1)
  }

  test("Retry all the tasks on a resubmitted attempt of a barrier stage caused by FetchFailure") {
    val shuffleMapRdd = new MyRDD(sc, 2, Nil).barrier().mapPartitions(iter => iter)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val shuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0, 1))
    completeShuffleMapStageSuccessfully(0, 0, reduceRdd.partitions.length)
    assert(mapOutputTracker.findMissingPartitions(shuffleId) === Some(Seq.empty))

    // The first result task fails, with a fetch failure for the output from the first mapper.
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleId, 0L, 0, 0, "ignored"),
      null))
    assert(mapOutputTracker.findMissingPartitions(shuffleId) === Some(Seq(0, 1)))

    scheduler.resubmitFailedStages()
    // Complete the map stage.
    completeShuffleMapStageSuccessfully(0, 1, numShufflePartitions = 2)

    // Complete the result stage.
    completeNextResultStageWithSuccess(1, 1)

    sc.listenerBus.waitUntilEmpty()
    assertDataStructuresEmpty()
  }

  test("Retry all the tasks on a resubmitted attempt of a barrier stage caused by TaskKilled") {
    val shuffleMapRdd = new MyRDD(sc, 2, Nil).barrier().mapPartitions(iter => iter)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val shuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0, 1))
    complete(taskSets(0), Seq(
      (Success, makeMapStatus("hostA", reduceRdd.partitions.length))))
    assert(mapOutputTracker.findMissingPartitions(shuffleId) === Some(Seq(1)))

    // The second map task fails with TaskKilled.
    runEvent(makeCompletionEvent(
      taskSets(0).tasks(1),
      TaskKilled("test"),
      null))
    assert(sparkListener.failedStages === Seq(0))
    assert(mapOutputTracker.findMissingPartitions(shuffleId) === Some(Seq(0, 1)))

    scheduler.resubmitFailedStages()
    // Complete the map stage.
    completeShuffleMapStageSuccessfully(0, 1, numShufflePartitions = 2)

    // Complete the result stage.
    completeNextResultStageWithSuccess(1, 0)

    sc.listenerBus.waitUntilEmpty()
    assertDataStructuresEmpty()
  }

  for (completeBeforeRetry <- Seq(true, false); failedAttempts <- 1 to 2) {
    val completionTime = if (completeBeforeRetry) "before" else "after"
    test("SPARK-59094: Ignore successful tasks from failed barrier attempts " +
        s"$completionTime resubmission (failedAttempts=$failedAttempts)") {
      val mapRdd = new MyRDD(sc, 2, Nil).barrier().mapPartitions(iter => iter)
      val shuffleDep = new ShuffleDependency(mapRdd, new HashPartitioner(2))
      val resultRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
      submit(resultRdd, Array(0, 1))
      val mapStage = scheduler.shuffleIdToMapStage(shuffleDep.shuffleId)
      assert(!mapStage.isStaticallyIndeterminate)

      val originalAttempts = (0 until failedAttempts).map { attempt =>
        if (attempt > 0) {
          scheduler.resubmitFailedStages()
        }
        val taskSetToFail = taskSet(0, attempt)
        // Process completions directly so queued retry events cannot change their ordering.
        scheduler.handleTaskCompletion(makeCompletionEvent(taskSetToFail.tasks(0),
          new ExceptionFailure(new RuntimeException("barrier task failed"), Seq.empty), null))
        taskSetToFail
      }
      assert(mapOutputTracker.findMissingPartitions(shuffleDep.shuffleId) === Some(Seq(0, 1)))

      if (!completeBeforeRetry) {
        scheduler.resubmitFailedStages()
      }
      assert(mapStage.latestInfo.attemptNumber() ===
        (if (completeBeforeRetry) failedAttempts - 1 else failedAttempts))
      // The other task finished before cancellation, but its success reached the driver late.
      originalAttempts.foreach { originalAttempt =>
        scheduler.handleTaskCompletion(makeCompletionEvent(
          originalAttempt.tasks(1), Success, makeMapStatus("hostB", 2)))
      }
      assert(mapOutputTracker.findMissingPartitions(shuffleDep.shuffleId) === Some(Seq(0, 1)))
      assert(tasksMarkedAsCompleted.isEmpty)
      if (!completeBeforeRetry) {
        assert(mapStage.pendingPartitions.toSet === Set(0, 1))
      }

      if (completeBeforeRetry) {
        scheduler.resubmitFailedStages()
      }
      assert(taskSet(0, failedAttempts).tasks.map(_.partitionId).toSeq === Seq(0, 1))
      completeShuffleMapStageSuccessfully(0, failedAttempts, 2)
      assert(taskSets.count(_.stageId == 0) === failedAttempts + 1)
      completeNextResultStageWithSuccess(1, 0)
      assert(results === Map(0 -> 42, 1 -> 42))
      assertDataStructuresEmpty()
    }
  }

  for (barrier <- Seq(true, false); completeBeforeRetry <- Seq(true, false)) {
    val completionTime = if (completeBeforeRetry) "before" else "after"
    test(s"SPARK-59094: Late success $completionTime resubmission after a shuffle fetch failure " +
        s"in a barrier=$barrier map stage") {
      // The middle stage reads one shuffle and produces a different shuffle.
      val inputRdd = new MyRDD(sc, 2, Nil)
      val inputDep = new ShuffleDependency(inputRdd, new HashPartitioner(2))
      val middleRdd = new MyRDD(sc, 2, List(inputDep), tracker = mapOutputTracker)
      val mapRdd = if (barrier) middleRdd.barrier().mapPartitions(iter => iter) else middleRdd
      val outputDep = new ShuffleDependency(mapRdd, new HashPartitioner(2))
      val resultRdd = new MyRDD(sc, 2, List(outputDep), tracker = mapOutputTracker)
      submit(resultRdd, Array(0, 1))
      completeShuffleMapStageSuccessfully(0, 0, 2)
      val originalAttempt = taskSet(1, 0)
      assert(!scheduler.shuffleIdToMapStage(outputDep.shuffleId).isStaticallyIndeterminate)

      // Process completions directly so queued retry events cannot change their ordering.
      scheduler.handleTaskCompletion(makeCompletionEvent(originalAttempt.tasks(0),
        FetchFailed(makeBlockManagerId("hostA"), inputDep.shuffleId, 0L, 0, 0, "ignored"), null))

      def retryParentStage(): Unit = {
        scheduler.resubmitFailedStages()
        completeShuffleMapStageSuccessfully(0, 1, 2, Seq("hostD"))
      }
      if (!completeBeforeRetry) {
        retryParentStage()
      }
      assert(scheduler.shuffleIdToMapStage(outputDep.shuffleId).latestInfo.attemptNumber() ===
        (if (completeBeforeRetry) 0 else 1))
      // This output is on a healthy executor, so executor-loss filtering cannot hide the race.
      scheduler.handleTaskCompletion(makeCompletionEvent(
        originalAttempt.tasks(1), Success, makeMapStatus("hostC", 2)))
      val missingPartitions = if (barrier) Seq(0, 1) else Seq(0)
      assert(mapOutputTracker.findMissingPartitions(outputDep.shuffleId) ===
        Some(missingPartitions))
      if (barrier || completeBeforeRetry) {
        assert(tasksMarkedAsCompleted.isEmpty)
      } else {
        assert(tasksMarkedAsCompleted.toSeq ===
          Seq(taskSet(1, 1).tasks.find(_.partitionId == 1).get))
      }
      if (barrier && !completeBeforeRetry) {
        assert(scheduler.shuffleIdToMapStage(outputDep.shuffleId).pendingPartitions.toSet ===
          Set(0, 1))
      }

      if (completeBeforeRetry) {
        retryParentStage()
      }
      val retry = taskSet(1, 1)
      val submittedPartitions = if (completeBeforeRetry) missingPartitions else Seq(0, 1)
      assert(retry.tasks.map(_.partitionId).toSeq === submittedPartitions)
      // An ordinary determinate stage may reuse the old success. A barrier stage must rerun both.
      retry.tasks.filter(task => missingPartitions.contains(task.partitionId)).foreach { task =>
        runEvent(makeCompletionEvent(task, Success, makeMapStatus("hostD", 2)))
      }
      assert(taskSets.count(_.stageId == 1) === 2)
      completeNextResultStageWithSuccess(2, 0)
      assert(results === Map(0 -> 42, 1 -> 42))
      assertDataStructuresEmpty()
    }
  }

  test("SPARK-59094: accept barrier retry successes after a late consumer fetch failure") {
    val mapRdd = new MyRDD(sc, 2, Nil).barrier().mapPartitions(iter => iter)
    val shuffleDep = new ShuffleDependency(mapRdd, new HashPartitioner(2))
    val resultRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
    submit(resultRdd, Array(0, 1))
    completeShuffleMapStageSuccessfully(0, 0, 2)
    val originalResultAttempt = taskSet(1, 0)

    runEvent(makeCompletionEvent(originalResultAttempt.tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleDep.shuffleId, 0L, 0, 0, "ignored"), null))
    scheduler.resubmitFailedStages()
    assert(taskSet(0, 1).tasks.map(_.partitionId).toSeq === Seq(0, 1))

    // Another task from the same consumer attempt can fail while the producer is being retried.
    runEvent(makeCompletionEvent(originalResultAttempt.tasks(1),
      FetchFailed(makeBlockManagerId("hostB"), shuffleDep.shuffleId, 1L, 1, 1, "ignored"), null))
    scheduler.resubmitFailedStages()
    assert(taskSets.count(_.stageId == 0) === 2)

    completeShuffleMapStageSuccessfully(0, 1, 2, Seq("hostC", "hostD"))
    completeNextResultStageWithSuccess(1, 1)
    assert(results === Map(0 -> 42, 1 -> 42))
    assertDataStructuresEmpty()
  }

  for (fetchFailure <- Seq(false, true)) {
    val failureType = if (fetchFailure) "fetch failure" else "task failure"
    test(s"SPARK-59094: retry all indeterminate barrier tasks after $failureType and relocation") {
      val inputRdd = new MyRDD(sc, 2, Nil)
      val inputDep = new ShuffleDependency(inputRdd, new HashPartitioner(2))
      val mapRdd = new MyRDD(sc, 2, List(inputDep), tracker = mapOutputTracker,
        indeterminate = true).barrier().mapPartitions(iter => iter)
      val outputDep = new ShuffleDependency(mapRdd, new HashPartitioner(2))
      val resultRdd = new MyRDD(sc, 2, List(outputDep), tracker = mapOutputTracker)
      submit(resultRdd, Array(0, 1))
      assert(!scheduler.shuffleIdToMapStage(inputDep.shuffleId).isStaticallyIndeterminate)
      complete(taskSet(0, 0), Seq(
        (Success, makeMapStatus("hostA", 2, mapTaskId = 100L)),
        (Success, makeMapStatus("hostB", 2, mapTaskId = 101L))))
      val mapStage = scheduler.shuffleIdToMapStage(outputDep.shuffleId)
      assert(mapStage.isStaticallyIndeterminate)
      assert(!outputDep.checksumMismatchFullRetryEnabled)
      val originalAttempt = taskSet(1, 0)
      val completedStatus = makeMapStatus("hostC", 2, mapTaskId = 200L)

      // Keep the failure and relocation ahead of any queued retry event.
      scheduler.handleTaskCompletion(makeCompletionEvent(
        originalAttempt.tasks(0), Success, completedStatus))
      assert(mapOutputTracker.findMissingPartitions(outputDep.shuffleId) === Some(Seq(1)))
      val failureReason: TaskFailedReason = if (fetchFailure) {
        FetchFailed(makeBlockManagerId("hostA"), inputDep.shuffleId, 100L, 0, 1, "ignored")
      } else {
        new ExceptionFailure(new RuntimeException("barrier task failed"), Seq.empty)
      }
      scheduler.handleTaskCompletion(makeCompletionEvent(
        originalAttempt.tasks(1), failureReason, null))
      assert(mapOutputTracker.findMissingPartitions(outputDep.shuffleId) === Some(Seq(0, 1)))

      // The barrier failure invalidated the whole shuffle, so a delayed migration report does not
      // restore the cleared output.
      val relocatedHost = makeBlockManagerId("hostD")
      mapOutputTracker.updateMapOutput(outputDep.shuffleId, 200L, relocatedHost)
      assert(completedStatus.location === makeBlockManagerId("hostC"))
      assert(mapOutputTracker.findMissingPartitions(outputDep.shuffleId) === Some(Seq(0, 1)))
      assert(mapStage.latestInfo.attemptNumber() === 0)

      scheduler.resubmitFailedStages()
      if (fetchFailure) {
        val parentRetry = taskSet(0, 1)
        assert(parentRetry.tasks.map(_.partitionId).toSeq === Seq(0))
        complete(parentRetry, Seq((Success, makeMapStatus("hostE", 2, mapTaskId = 102L))))
      }
      val retry = taskSet(1, 1)
      assert(retry.tasks.map(_.partitionId).toSeq === Seq(0, 1))
      assert(retry.tasks.forall(task => task.isBarrier && task.numPartitions == 2))
      assert(mapStage.pendingPartitions.toSet === Set(0, 1))
      assert(mapOutputTracker.findMissingPartitions(outputDep.shuffleId) === Some(Seq(0, 1)))
      complete(retry, Seq(
        (Success, makeMapStatus("hostF", 2, mapTaskId = 201L)),
        (Success, makeMapStatus("hostG", 2, mapTaskId = 202L))))
      assert(taskSets.count(_.stageId == 1) === 2)
      completeNextResultStageWithSuccess(2, 0)
      assert(results === Map(0 -> 42, 1 -> 42))
      assertDataStructuresEmpty()
    }
  }

  test("SPARK-58887: a barrier job can be cancelled while its slot check is being retried") {
    // 3 barrier tasks on the local[2] backend fail the max concurrent tasks check, so the
    // submission enters the retry window during which the job is registered nowhere but
    // `deferredBarrierJobs`. A cancellation in that window must fail the job immediately
    // instead of silently no-oping until the retries run out.
    val barrierRdd = new MyRDD(sc, 3, Nil).barrier().mapPartitions(iter => iter)
    val failure = new AtomicReference[Exception]()
    val failListener = new JobListener {
      override def taskSucceeded(index: Int, result: Any): Unit = {}
      override def jobFailed(exception: Exception): Unit = failure.set(exception)
    }
    val jobId = submit(barrierRdd, Array(0, 1, 2), listener = failListener)
    assert(failure.get() === null, "a barrier job in its slot-check retry window must wait")
    assert(scheduler.deferredBarrierJobs.containsKey(jobId))
    assert(scheduler.barrierJobIdToNumTasksCheckFailures.containsKey(jobId))
    cancel(jobId)
    assert(failure.get() !== null, "cancelling a deferred barrier job must fail its listener")
    assert(failure.get().getMessage.contains(s"Job $jobId cancelled"),
      "the listener must fail with the cancellation error, not the exhausted-retries one")
    assert(!scheduler.barrierJobIdToNumTasksCheckFailures.containsKey(jobId),
      "a cancelled deferral must not leak its slot-check failure count")
    // The pending re-post fires regardless of the cancellation; simulate its arrival and check
    // it is dropped instead of resurrecting the cancelled job.
    runEvent(JobSubmitted(jobId, barrierRdd, jobComputeFunc, Array(0, 1, 2), CallSite("", ""),
      failListener, JobArtifactSet.getActiveOrDefault(sc), null))
    assert(scheduler.deferredBarrierJobs.isEmpty,
      "a re-post arriving after the cancellation must be dropped, not re-deferred")
    assert(scheduler.barrierJobIdToNumTasksCheckFailures.isEmpty)
    assertDataStructuresEmpty()
  }

  test("SPARK-58887: cancelAllJobs also fails a barrier job deferred for a slot-check retry") {
    val barrierRdd = new MyRDD(sc, 3, Nil).barrier().mapPartitions(iter => iter)
    val failure = new AtomicReference[Exception]()
    val failListener = new JobListener {
      override def taskSucceeded(index: Int, result: Any): Unit = {}
      override def jobFailed(exception: Exception): Unit = failure.set(exception)
    }
    val jobId = submit(barrierRdd, Array(0, 1, 2), listener = failListener)
    assert(failure.get() === null)
    assert(scheduler.deferredBarrierJobs.containsKey(jobId))
    runEvent(AllJobsCancelled())
    assert(failure.get() !== null, "cancelAllJobs must fail a deferred barrier job's listener")
    assert(failure.get().getMessage.contains(s"Job $jobId cancelled"))
    assert(!scheduler.barrierJobIdToNumTasksCheckFailures.containsKey(jobId))
    assertDataStructuresEmpty()
  }

  test("SPARK-58887: cancelJobGroup also fails a barrier job deferred for a slot-check retry") {
    val barrierRdd = new MyRDD(sc, 3, Nil).barrier().mapPartitions(iter => iter)
    val failure = new AtomicReference[Exception]()
    val failListener = new JobListener {
      override def taskSucceeded(index: Int, result: Any): Unit = {}
      override def jobFailed(exception: Exception): Unit = failure.set(exception)
    }
    val props = new Properties()
    props.setProperty(SparkContext.SPARK_JOB_GROUP_ID, "deferredGroup")
    val jobId = submit(barrierRdd, Array(0, 1, 2), listener = failListener, properties = props)
    assert(failure.get() === null)
    assert(scheduler.deferredBarrierJobs.containsKey(jobId))
    runEvent(JobGroupCancelled("deferredGroup", cancelFutureJobs = false, None))
    assert(failure.get() !== null, "cancelJobGroup must fail a deferred barrier job's listener")
    assert(failure.get().getMessage.contains(s"Job $jobId cancelled"))
    assert(!scheduler.barrierJobIdToNumTasksCheckFailures.containsKey(jobId))
    assertDataStructuresEmpty()
  }

  test("SPARK-58887: cancelJobsWithTag also fails a deferred barrier job") {
    val barrierRdd = new MyRDD(sc, 3, Nil).barrier().mapPartitions(iter => iter)
    val failure = new AtomicReference[Exception]()
    val failListener = new JobListener {
      override def taskSucceeded(index: Int, result: Any): Unit = {}
      override def jobFailed(exception: Exception): Unit = failure.set(exception)
    }
    val props = new Properties()
    props.setProperty(SparkContext.SPARK_JOB_TAGS, "deferredTag")
    val jobId = submit(barrierRdd, Array(0, 1, 2), listener = failListener, properties = props)
    assert(failure.get() === null)
    assert(scheduler.deferredBarrierJobs.containsKey(jobId))
    runEvent(JobTagCancelled("deferredTag", None, None))
    assert(failure.get() !== null,
      "cancelJobsWithTag must fail a deferred barrier job's listener")
    assert(failure.get().getMessage.contains(s"Job $jobId cancelled"))
    assert(!scheduler.barrierJobIdToNumTasksCheckFailures.containsKey(jobId))
    assertDataStructuresEmpty()
  }

  test("SPARK-58887: tag cancellation reports a deferred barrier job in its promise") {
    val barrierRdd = new MyRDD(sc, 3, Nil).barrier().mapPartitions(iter => iter)
    val failure = new AtomicReference[Exception]()
    val failListener = new JobListener {
      override def taskSucceeded(index: Int, result: Any): Unit = {}
      override def jobFailed(exception: Exception): Unit = failure.set(exception)
    }
    val props = new Properties()
    props.setProperty(SparkContext.SPARK_JOB_TAGS, "reportedTag")
    val jobId = submit(barrierRdd, Array(0, 1, 2), listener = failListener, properties = props)
    assert(scheduler.deferredBarrierJobs.containsKey(jobId))
    val cancelledJobs = Promise[Seq[CancelledJobInfo]]()
    runEvent(JobTagCancelled("reportedTag", None, Some(cancelledJobs)))
    assert(failure.get() !== null)
    // The handler completes the promise synchronously; the deferred job must be reported with
    // its submission-time properties (e.g. for SQL execution id extraction), even though it
    // never had an ActiveJob.
    val reported = cancelledJobs.future.value.get.get
    assert(reported.map(_.jobId) === Seq(jobId))
    assert(reported.head.properties.getProperty(SparkContext.SPARK_JOB_TAGS) === "reportedTag")
    assertDataStructuresEmpty()
  }

  test("SPARK-58887: cancelling a deferred barrier job drops its partial stage registrations") {
    // An ordinary shuffle upstream of the barrier stage is created and registered before the
    // barrier slot check throws, so the deferred job is NOT registered nowhere. Cancelling it
    // must drop those registrations too, or a later cancellation of the same job id finds
    // jobIdToStageIds populated without an ActiveJob and crashes the event loop.
    val ordinaryRdd = new MyRDD(sc, 2, Nil)
    val ordinaryDep = new ShuffleDependency(ordinaryRdd, new HashPartitioner(3))
    val barrierRdd = new MyRDD(sc, 3, List(ordinaryDep), tracker = mapOutputTracker)
      .barrier().mapPartitions(iter => iter)
    val barrierDep = new ShuffleDependency(barrierRdd, new HashPartitioner(2))
    val resultRdd = new MyRDD(sc, 2, List(barrierDep), tracker = mapOutputTracker)
    val failure = new AtomicReference[Exception]()
    val failListener = new JobListener {
      override def taskSucceeded(index: Int, result: Any): Unit = {}
      override def jobFailed(exception: Exception): Unit = failure.set(exception)
    }
    val jobId = submit(resultRdd, Array(0, 1), listener = failListener)
    assert(failure.get() === null)
    assert(scheduler.deferredBarrierJobs.containsKey(jobId))
    assert(scheduler.jobIdToStageIds.contains(jobId),
      "the ordinary ancestor stage must have been registered before the slot check threw")
    cancel(jobId)
    assert(failure.get() !== null)
    assert(!scheduler.jobIdToStageIds.contains(jobId),
      "cancelling a deferred job must drop its partial stage registrations")
    // The pending re-post arrives and is dropped; cancelling once more must then be a harmless
    // no-op instead of tripping over leftover registrations without an ActiveJob.
    runEvent(JobSubmitted(jobId, resultRdd, jobComputeFunc, Array(0, 1), CallSite("", ""),
      failListener, JobArtifactSet.getActiveOrDefault(sc), null))
    cancel(jobId)
    assertDataStructuresEmpty()
  }

  for (pipelinedRejection <- Seq(false, true)) {
    test("a barrier job rejected on its slot-check re-post clears its retry count " +
        s"(pipelinedRejection=$pipelinedRejection)") {
      conf.set(config.BARRIER_MAX_CONCURRENT_TASKS_CHECK_INTERVAL.key, "1h")
      // 3 barrier tasks on the local[2] backend fail the max concurrent tasks check.
      val barrierRdd = new MyRDD(sc, 3, Nil).barrier().mapPartitions(iter => iter)
      val listener = new SimpleListener
      val jobId = submit(barrierRdd, Array(0, 1, 2), listener = listener)
      assert(scheduler.deferredBarrierJobs.containsKey(jobId))
      assert(scheduler.barrierJobIdToNumTasksCheckFailures.get(jobId) === 1)
      // Slot capacity cannot grow on this backend, so the re-post carries a job the slot check no
      // longer defers, standing in for a re-post that finds enough slots. It is then rejected
      // before any stage is registered: a barrier job over a subset of partitions in the generic
      // handler, or an indeterminate pipelined producer as an unsupported idiom.
      val rejected = if (pipelinedRejection) {
        val producer = new MyRDD(sc, 1, Nil, indeterminate = true)
        new MyRDD(sc, 1, List(new PipelinedShuffleDependency(producer, new HashPartitioner(1))))
      } else {
        new MyRDD(sc, 2, Nil).barrier().mapPartitions(iter => iter)
      }
      runEvent(JobSubmitted(jobId, rejected, jobComputeFunc, Array(0), CallSite("", ""),
        listener, JobArtifactSet.getActiveOrDefault(sc), null))
      if (pipelinedRejection) {
        assertPipelinedUnsupported(listener.failure, "indeterminate")
      } else {
        assert(listener.failure.isInstanceOf[BarrierJobUnsupportedRDDChainException])
      }
      assert(scheduler.deferredBarrierJobs.isEmpty)
      assert(scheduler.barrierJobIdToNumTasksCheckFailures.isEmpty)
      assertDataStructuresEmpty()
    }
  }

  for (prefixLost <- Seq(false, true)) {
    test("a deferred pipelined barrier job rejected up front on re-post clears its retry count " +
        s"(prefixLost=$prefixLost)") {
      conf.set(config.BARRIER_MAX_CONCURRENT_TASKS_CHECK_INTERVAL.key, "1h")
      // A pipelined group with a barrier producer over a materialized regular prefix. The group
      // fits the 1000 slots the test scheduler reports, but its 3 barrier tasks exceed the
      // local[2] backend, so the barrier slot check defers the job.
      val prefix = new ShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(3))
      mapOutputTracker.registerShuffle(prefix.shuffleId, 2, 3)
      (0 until 2).foreach { mapIndex =>
        mapOutputTracker.registerMapOutput(prefix.shuffleId, mapIndex,
          makeMapStatus("hostA", 3, mapTaskId = mapIndex))
      }
      val producer = new MyRDD(sc, 3, List(prefix)).barrier().mapPartitions(iter => iter)
      val pipelined = new PipelinedShuffleDependency(producer, new HashPartitioner(3))
      val result = new MyRDD(sc, 3, List(pipelined))
      val listener = new SimpleListener
      val jobId = submit(result, Array(0, 1, 2), listener = listener)
      assert(scheduler.deferredBarrierJobs.containsKey(jobId))
      assert(scheduler.barrierJobIdToNumTasksCheckFailures.get(jobId) === 1)
      // Before the re-post, either the prefix loses its outputs, so the job is an unsupported mix,
      // or other work takes the free slots, so gang admission rejects it.
      val myScheduler = scheduler.asInstanceOf[MyDAGScheduler]
      try {
        if (prefixLost) {
          mapOutputTracker.unregisterAllMapAndMergeOutput(prefix.shuffleId)
        } else {
          myScheduler.outstandingTasksForOtherWorkForTest = (_, _) => 1000
        }
        runEvent(JobSubmitted(jobId, result, jobComputeFunc, Array(0, 1, 2), CallSite("", ""),
          listener, JobArtifactSet.getActiveOrDefault(sc), null))
      } finally {
        myScheduler.outstandingTasksForOtherWorkForTest = (_, _) => 0
      }
      val reason = if (prefixLost) "fully-materialized prefix" else "INSUFFICIENT_SLOT"
      assert(listener.failure.getMessage.contains(reason))
      assert(scheduler.deferredBarrierJobs.isEmpty)
      assert(scheduler.barrierJobIdToNumTasksCheckFailures.isEmpty)
      assertDataStructuresEmpty()
    }
  }

  test("Fail the job if a barrier ResultTask failed") {
    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val shuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
      .barrier()
      .mapPartitions(iter => iter)
    submit(reduceRdd, Array(0, 1))

    // Complete the map stage.
    completeShuffleMapStageSuccessfully(0, 0, 2, hostNames = Seq("hostA", "hostA"))
    assert(mapOutputTracker.findMissingPartitions(shuffleId) === Some(Seq.empty))

    // The first ResultTask fails
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(0),
      TaskKilled("test"),
      null))

    // Assert the stage has been cancelled.
    sc.listenerBus.waitUntilEmpty()
    assert(failure.getMessage.startsWith("Job aborted due to stage failure: Could not recover " +
      "from a failed barrier ResultStage."))
  }

  /**
   * This tests the case where another FetchFailed comes in while the map stage is getting
   * re-run.
   */
  test("late fetch failures don't cause multiple concurrent attempts for the same map stage") {
    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val shuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0, 1))

    val mapStageId = 0
    def countSubmittedMapStageAttempts(): Int = {
      sparkListener.submittedStageInfos.count(_.stageId == mapStageId)
    }

    // The map stage should have been submitted.
    assert(countSubmittedMapStageAttempts() === 1)

    completeShuffleMapStageSuccessfully(0, 0, 2)
    // The MapOutputTracker should know about both map output locations.
    assert(mapOutputTracker.getMapSizesByExecutorId(shuffleId, 0).map(_._1.host).toSet ===
      HashSet("hostA", "hostB"))
    assert(mapOutputTracker.getMapSizesByExecutorId(shuffleId, 1).map(_._1.host).toSet ===
      HashSet("hostA", "hostB"))

    // The first result task fails, with a fetch failure for the output from the first mapper.
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleId, 0L, 0, 0, "ignored"),
      null))
    assert(sparkListener.failedStages.contains(1))

    // Trigger resubmission of the failed map stage.
    runEvent(ResubmitFailedStages)

    // Another attempt for the map stage should have been submitted, resulting in 2 total attempts.
    assert(countSubmittedMapStageAttempts() === 2)

    // The second ResultTask fails, with a fetch failure for the output from the second mapper.
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(1),
      FetchFailed(makeBlockManagerId("hostB"), shuffleId, 1L, 1, 1, "ignored"),
      null))

    // Another ResubmitFailedStages event should not result in another attempt for the map
    // stage being run concurrently.
    // NOTE: the actual ResubmitFailedStages may get called at any time during this, but it
    // shouldn't effect anything -- our calling it just makes *SURE* it gets called between the
    // desired event and our check.
    runEvent(ResubmitFailedStages)
    assert(countSubmittedMapStageAttempts() === 2)

  }

  /**
   * This tests the case where a late FetchFailed comes in after the map stage has finished getting
   * retried and a new reduce stage starts running.
   */
  test("extremely late fetch failures don't cause multiple concurrent attempts for " +
    "the same stage") {
    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val shuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0, 1))

    def countSubmittedReduceStageAttempts(): Int = {
      sparkListener.submittedStageInfos.count(_.stageId == 1)
    }
    def countSubmittedMapStageAttempts(): Int = {
      sparkListener.submittedStageInfos.count(_.stageId == 0)
    }

    // The map stage should have been submitted.
    assert(countSubmittedMapStageAttempts() === 1)

    // Complete the map stage.
    completeShuffleMapStageSuccessfully(0, 0, 2)

    // The reduce stage should have been submitted.
    assert(countSubmittedReduceStageAttempts() === 1)

    // The first result task fails, with a fetch failure for the output from the first mapper.
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleId, 0L, 0, 0, "ignored"),
      null))

    // Trigger resubmission of the failed map stage and finish the re-started map task.
    runEvent(ResubmitFailedStages)
    complete(taskSets(2), Seq((Success, makeMapStatus("hostA", 1))))

    // Because the map stage finished, another attempt for the reduce stage should have been
    // submitted, resulting in 2 total attempts for each the map and the reduce stage.
    assert(countSubmittedMapStageAttempts() === 2)
    assert(countSubmittedReduceStageAttempts() === 2)

    // A late FetchFailed arrives from the second task in the original reduce stage.
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(1),
      FetchFailed(makeBlockManagerId("hostB"), shuffleId, 1L, 1, 1, "ignored"),
      null))

    // Running ResubmitFailedStages shouldn't result in any more attempts for the map stage, because
    // the FetchFailed should have been ignored
    runEvent(ResubmitFailedStages)

    // The FetchFailed from the original reduce stage should be ignored.
    assert(countSubmittedMapStageAttempts() === 2)
  }

  test("task events always posted in speculation / when stage is killed") {
    val baseRdd = new MyRDD(sc, 4, Nil)
    val finalRdd = new MyRDD(sc, 4, List(new OneToOneDependency(baseRdd)))
    submit(finalRdd, Array(0, 1, 2, 3))

    // complete two tasks
    runEvent(makeCompletionEvent(
      taskSets(0).tasks(0), Success, 42,
      Seq.empty, Array.empty, createFakeTaskInfoWithId(0)))
    runEvent(makeCompletionEvent(
      taskSets(0).tasks(1), Success, 42,
      Seq.empty, Array.empty, createFakeTaskInfoWithId(1)))
    // verify stage exists
    assert(scheduler.stageIdToStage.contains(0))
    assert(sparkListener.endedTasks.size === 2)

    // finish other 2 tasks
    runEvent(makeCompletionEvent(
      taskSets(0).tasks(2), Success, 42,
      Seq.empty, Array.empty, createFakeTaskInfoWithId(2)))
    runEvent(makeCompletionEvent(
      taskSets(0).tasks(3), Success, 42,
      Seq.empty, Array.empty, createFakeTaskInfoWithId(3)))
    assert(sparkListener.endedTasks.size === 4)

    // verify the stage is done
    assert(!scheduler.stageIdToStage.contains(0))

    // Stage should be complete. Finish one other Successful task to simulate what can happen
    // with a speculative task and make sure the event is sent out
    runEvent(makeCompletionEvent(
      taskSets(0).tasks(3), Success, 42,
      Seq.empty, Array.empty, createFakeTaskInfoWithId(5)))
    assert(sparkListener.endedTasks.size === 5)

    // make sure non successful tasks also send out event
    runEvent(makeCompletionEvent(
      taskSets(0).tasks(3), UnknownReason, 42,
      Seq.empty, Array.empty, createFakeTaskInfoWithId(6)))
    assert(sparkListener.endedTasks.size === 6)
  }

  test("ignore late map task completions") {
    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val shuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0, 1))

    // pretend we were told hostA went away
    val oldEpoch = mapOutputTracker.getEpoch
    runEvent(ExecutorLost("hostA-exec", ExecutorKilled))
    val newEpoch = mapOutputTracker.getEpoch
    assert(newEpoch > oldEpoch)

    // now start completing some tasks in the shuffle map stage, under different hosts
    // and epochs, and make sure scheduler updates its state correctly
    val taskSet = taskSets(0)
    val shuffleStage = scheduler.stageIdToStage(taskSet.stageId).asInstanceOf[ShuffleMapStage]
    assert(shuffleStage.numAvailableOutputs === 0)

    // should be ignored for being too old
    runEvent(makeCompletionEvent(
      taskSet.tasks(0),
      Success,
      makeMapStatus("hostA", reduceRdd.partitions.length)))
    assert(shuffleStage.numAvailableOutputs === 0)

    // should work because it's a non-failed host (so the available map outputs will increase)
    runEvent(makeCompletionEvent(
      taskSet.tasks(0),
      Success,
      makeMapStatus("hostB", reduceRdd.partitions.length)))
    assert(shuffleStage.numAvailableOutputs === 1)

    // should be ignored for being too old
    runEvent(makeCompletionEvent(
      taskSet.tasks(0),
      Success,
      makeMapStatus("hostA", reduceRdd.partitions.length)))
    assert(shuffleStage.numAvailableOutputs === 1)

    // should work because it's a new epoch, which will increase the number of available map
    // outputs, and also finish the stage
    taskSet.tasks(1).epoch = newEpoch
    runEvent(makeCompletionEvent(
      taskSet.tasks(1),
      Success,
      makeMapStatus("hostA", reduceRdd.partitions.length)))
    assert(shuffleStage.numAvailableOutputs === 2)
    assert(mapOutputTracker.getMapSizesByExecutorId(shuffleId, 0).map(_._1).toSet ===
      HashSet(makeBlockManagerId("hostB"), makeBlockManagerId("hostA")))

    // finish the next stage normally, which completes the job
    completeAndCheckAnswer(taskSets(1), Seq((Success, 42), (Success, 43)), Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("run shuffle with map stage failure") {
    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val reduceRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0, 1))

    // Fail the map stage.  This should cause the entire job to fail.
    val stageFailureMessage = "Exception failure in map stage"
    failed(taskSets(0), stageFailureMessage)
    assert(failure.getMessage === s"Job aborted due to stage failure: $stageFailureMessage")

    // Listener bus should get told about the map stage failing, but not the reduce stage
    // (since the reduce stage hasn't been started yet).
    assert(sparkListener.failedStages.toSet === Set(0))

    assertDataStructuresEmpty()
  }

  /**
   * Run two jobs, with a shared dependency.  We simulate a fetch failure in the second job, which
   * requires regenerating some outputs of the shared dependency.  One key aspect of this test is
   * that the second job actually uses a different stage for the shared dependency (a "skipped"
   * stage).
   */
  test("shuffle fetch failure in a reused shuffle dependency") {
    // Run the first job successfully, which creates one shuffle dependency

    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val reduceRdd = new MyRDD(sc, 2, List(shuffleDep))
    submit(reduceRdd, Array(0, 1))

    completeShuffleMapStageSuccessfully(0, 0, 2)
    completeNextResultStageWithSuccess(1, 0)
    assert(results === Map(0 -> 42, 1 -> 42))
    assertDataStructuresEmpty()

    // submit another job w/ the shared dependency, and have a fetch failure
    val reduce2 = new MyRDD(sc, 2, List(shuffleDep))
    submit(reduce2, Array(0, 1))
    // Note that the stage numbering here is only b/c the shared dependency produces a new, skipped
    // stage.  If instead it reused the existing stage, then this would be stage 2
    completeNextStageWithFetchFailure(3, 0, shuffleDep)
    scheduler.resubmitFailedStages()

    // the scheduler now creates a new task set to regenerate the missing map output, but this time
    // using a different stage, the "skipped" one

    // SPARK-9809 -- this stage is submitted without a task for each partition (because some of
    // the shuffle map output is still available from stage 0); make sure we've still got internal
    // accumulators setup
    assert(scheduler.stageIdToStage(2).latestInfo.taskMetrics != null)
    completeShuffleMapStageSuccessfully(2, 1, 2)
    completeNextResultStageWithSuccess(3, 1, idx => idx + 1234)
    assert(results === Map(0 -> 1234, 1 -> 1235))

    assertDataStructuresEmpty()
  }

  /**
   * This test runs a three stage job, with a fetch failure in stage 1.  but during the retry, we
   * have completions from both the first & second attempt of stage 1.  So all the map output is
   * available before we finish any task set for stage 1.  We want to make sure that we don't
   * submit stage 2 until the map output for stage 1 is registered
   */
  test("don't submit stage until its dependencies map outputs are registered (SPARK-5259)") {
    val firstRDD = new MyRDD(sc, 3, Nil)
    val firstShuffleDep = new ShuffleDependency(firstRDD, new HashPartitioner(3))
    val firstShuffleId = firstShuffleDep.shuffleId
    val shuffleMapRdd = new MyRDD(sc, 3, List(firstShuffleDep))
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(1))
    val reduceRdd = new MyRDD(sc, 1, List(shuffleDep))
    submit(reduceRdd, Array(0))

    // things start out smoothly, stage 0 completes with no issues
    completeShuffleMapStageSuccessfully(
      0, 0, shuffleMapRdd.partitions.length, Seq("hostB", "hostB", "hostA"))

    // then one executor dies, and a task fails in stage 1
    runEvent(ExecutorLost("hostA-exec", ExecutorKilled))
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(0),
      FetchFailed(null, firstShuffleId, 2L, 2, 0, "Fetch failed"),
      null))

    // so we resubmit stage 0, which completes happily
    scheduler.resubmitFailedStages()
    val stage0Resubmit = taskSets(2)
    assert(stage0Resubmit.stageId == 0)
    assert(stage0Resubmit.stageAttemptId === 1)
    val task = stage0Resubmit.tasks(0)
    assert(task.partitionId === 2)
    runEvent(makeCompletionEvent(
      task,
      Success,
      makeMapStatus("hostC", shuffleMapRdd.partitions.length)))

    // now here is where things get tricky : we will now have a task set representing
    // the second attempt for stage 1, but we *also* have some tasks for the first attempt for
    // stage 1 still going
    val stage1Resubmit = taskSets(3)
    assert(stage1Resubmit.stageId == 1)
    assert(stage1Resubmit.stageAttemptId === 1)
    assert(stage1Resubmit.tasks.length === 3)

    // we'll have some tasks finish from the first attempt, and some finish from the second attempt,
    // so that we actually have all stage outputs, though no attempt has completed all its
    // tasks
    runEvent(makeCompletionEvent(
      taskSets(3).tasks(0),
      Success,
      makeMapStatus("hostC", reduceRdd.partitions.length)))
    runEvent(makeCompletionEvent(
      taskSets(3).tasks(1),
      Success,
      makeMapStatus("hostC", reduceRdd.partitions.length)))
    // late task finish from the first attempt
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(2),
      Success,
      makeMapStatus("hostB", reduceRdd.partitions.length)))

    // What should happen now is that we submit stage 2.  However, we might not see an error
    // b/c of DAGScheduler's error handling (it tends to swallow errors and just log them).  But
    // we can check some conditions.
    // Note that the really important thing here is not so much that we submit stage 2 *immediately*
    // but that we don't end up with some error from these interleaved completions.  It would also
    // be OK (though sub-optimal) if stage 2 simply waited until the resubmission of stage 1 had
    // all its tasks complete

    // check that we have all the map output for stage 0 (it should have been there even before
    // the last round of completions from stage 1, but just to double check it hasn't been messed
    // up) and also the newly available stage 1
    val stageToReduceIdxs = Seq(
      0 -> (0 until 3),
      1 -> (0 until 1)
    )
    for {
      (stage, reduceIdxs) <- stageToReduceIdxs
      reduceIdx <- reduceIdxs
    } {
      // this would throw an exception if the map status hadn't been registered
      val statuses = mapOutputTracker.getMapSizesByExecutorId(stage, reduceIdx)
      // really we should have already thrown an exception rather than fail either of these
      // asserts, but just to be extra defensive let's double check the statuses are OK
      assert(statuses != null)
      assert(statuses.nonEmpty)
    }

    // and check that stage 2 has been submitted
    assert(taskSets.size == 5)
    val stage2TaskSet = taskSets(4)
    assert(stage2TaskSet.stageId == 2)
    assert(stage2TaskSet.stageAttemptId == 0)
  }

  /**
   * We lose an executor after completing some shuffle map tasks on it.  Those tasks get
   * resubmitted, and when they finish the job completes normally
   */
  test("register map outputs correctly after ExecutorLost and task Resubmitted") {
    val firstRDD = new MyRDD(sc, 3, Nil)
    val firstShuffleDep = new ShuffleDependency(firstRDD, new HashPartitioner(2))
    val reduceRdd = new MyRDD(sc, 5, List(firstShuffleDep))
    submit(reduceRdd, Array(0))

    // complete some of the tasks from the first stage, on one host
    runEvent(makeCompletionEvent(
      taskSets(0).tasks(0),
      Success,
      makeMapStatus("hostA", reduceRdd.partitions.length)))
    runEvent(makeCompletionEvent(
      taskSets(0).tasks(1),
      Success,
      makeMapStatus("hostA", reduceRdd.partitions.length)))

    // now that host goes down
    runEvent(ExecutorLost("hostA-exec", ExecutorKilled))

    // so we resubmit those tasks
    runEvent(makeCompletionEvent(taskSets(0).tasks(0), Resubmitted, null))
    runEvent(makeCompletionEvent(taskSets(0).tasks(1), Resubmitted, null))

    // now complete everything on a different host
    completeShuffleMapStageSuccessfully(
      0, 0, reduceRdd.partitions.length, Seq("hostB", "hostB", "hostB"))

    // now we should submit stage 1, and the map output from stage 0 should be registered

    // check that we have all the map output for stage 0
    reduceRdd.partitions.indices.foreach { reduceIdx =>
      val statuses = mapOutputTracker.getMapSizesByExecutorId(0, reduceIdx)
      // really we should have already thrown an exception rather than fail either of these
      // asserts, but just to be extra defensive let's double check the statuses are OK
      assert(statuses != null)
      assert(statuses.nonEmpty)
    }

    // and check that stage 1 has been submitted
    assert(taskSets.size == 2)
    val stage1TaskSet = taskSets(1)
    assert(stage1TaskSet.stageId == 1)
    assert(stage1TaskSet.stageAttemptId == 0)
  }

  /**
   * Makes sure that failures of stage used by multiple jobs are correctly handled.
   *
   * This test creates the following dependency graph:
   *
   * shuffleMapRdd1     shuffleMapRDD2
   *        |     \        |
   *        |      \       |
   *        |       \      |
   *        |        \     |
   *   reduceRdd1    reduceRdd2
   *
   * We start both shuffleMapRdds and then fail shuffleMapRdd1.  As a result, the job listeners for
   * reduceRdd1 and reduceRdd2 should both be informed that the job failed.  shuffleMapRDD2 should
   * also be cancelled, because it is only used by reduceRdd2 and reduceRdd2 cannot complete
   * without shuffleMapRdd1.
   */
  test("failure of stage used by two jobs") {
    val shuffleMapRdd1 = new MyRDD(sc, 2, Nil)
    val shuffleDep1 = new ShuffleDependency(shuffleMapRdd1, new HashPartitioner(2))
    val shuffleMapRdd2 = new MyRDD(sc, 2, Nil)
    val shuffleDep2 = new ShuffleDependency(shuffleMapRdd2, new HashPartitioner(2))

    val reduceRdd1 = new MyRDD(sc, 2, List(shuffleDep1), tracker = mapOutputTracker)
    val reduceRdd2 = new MyRDD(sc, 2, List(shuffleDep1, shuffleDep2), tracker = mapOutputTracker)

    // We need to make our own listeners for this test, since by default submit uses the same
    // listener for all jobs, and here we want to capture the failure for each job separately.
    class FailureRecordingJobListener() extends JobListener {
      var failureMessage: String = _
      override def taskSucceeded(index: Int, result: Any): Unit = {}
      override def jobFailed(exception: Exception): Unit = { failureMessage = exception.getMessage }
    }
    val listener1 = new FailureRecordingJobListener()
    val listener2 = new FailureRecordingJobListener()

    submit(reduceRdd1, Array(0, 1), listener = listener1)
    submit(reduceRdd2, Array(0, 1), listener = listener2)

    val stageFailureMessage = "Exception failure in map stage"
    failed(taskSets(0), stageFailureMessage)

    assert(cancelledStages.toSet === Set(0, 2))

    // Make sure the listeners got told about both failed stages.
    assert(sparkListener.successfulStages.isEmpty)
    assert(sparkListener.failedStages.toSet === Set(0, 2))

    assert(listener1.failureMessage === s"Job aborted due to stage failure: $stageFailureMessage")
    assert(listener2.failureMessage === s"Job aborted due to stage failure: $stageFailureMessage")
    assertDataStructuresEmpty()
  }

  def checkJobPropertiesAndPriority(taskSet: TaskSet, expected: String, priority: Int): Unit = {
    assert(taskSet.properties != null)
    assert(taskSet.properties.getProperty("testProperty") === expected)
    assert(taskSet.priority === priority)
  }

  def launchJobsThatShareStageAndCancelFirst(): ShuffleDependency[Int, Int, Nothing] = {
    val baseRdd = new MyRDD(sc, 1, Nil)
    val shuffleDep1 = new ShuffleDependency(baseRdd, new HashPartitioner(1))
    val intermediateRdd = new MyRDD(sc, 1, List(shuffleDep1))
    val shuffleDep2 = new ShuffleDependency(intermediateRdd, new HashPartitioner(1))
    val finalRdd1 = new MyRDD(sc, 1, List(shuffleDep2))
    val finalRdd2 = new MyRDD(sc, 1, List(shuffleDep2))
    val job1Properties = new Properties()
    val job2Properties = new Properties()
    job1Properties.setProperty("testProperty", "job1")
    job2Properties.setProperty("testProperty", "job2")

    // Run jobs 1 & 2, both referencing the same stage, then cancel job1.
    // Note that we have to submit job2 before we cancel job1 to have them actually share
    // *Stages*, and not just shuffle dependencies, due to skipped stages (at least until
    // we address SPARK-10193.)
    val jobId1 = submit(finalRdd1, Array(0), properties = job1Properties)
    val jobId2 = submit(finalRdd2, Array(0), properties = job2Properties)
    assert(scheduler.activeJobs.nonEmpty)
    val testProperty1 = scheduler.jobIdToActiveJob(jobId1).properties.getProperty("testProperty")

    // remove job1 as an ActiveJob
    cancel(jobId1)

    // job2 should still be running
    assert(scheduler.activeJobs.nonEmpty)
    val testProperty2 = scheduler.jobIdToActiveJob(jobId2).properties.getProperty("testProperty")
    assert(testProperty1 != testProperty2)
    // NB: This next assert isn't necessarily the "desired" behavior; it's just to document
    // the current behavior.  We've already submitted the TaskSet for stage 0 based on job1, but
    // even though we have cancelled that job and are now running it because of job2, we haven't
    // updated the TaskSet's properties.  Changing the properties to "job2" is likely the more
    // correct behavior.
    val job1Id = 0  // TaskSet priority for Stages run with "job1" as the ActiveJob
    checkJobPropertiesAndPriority(taskSets(0), "job1", job1Id)
    completeShuffleMapStageSuccessfully(0, 0, 1)

    shuffleDep1
  }

  /**
   * Makes sure that tasks for a stage used by multiple jobs are submitted with the properties of a
   * later, active job if they were previously run under a job that is no longer active
   */
  test("stage used by two jobs, the first no longer active (SPARK-6880)") {
    launchJobsThatShareStageAndCancelFirst()

    // The next check is the key for SPARK-6880.  For the stage which was shared by both job1 and
    // job2 but never had any tasks submitted for job1, the properties of job2 are now used to run
    // the stage.
    checkJobPropertiesAndPriority(taskSets(1), "job2", 1)

    completeShuffleMapStageSuccessfully(1, 0, 1)
    assert(taskSets(2).properties != null)
    complete(taskSets(2), Seq((Success, 42)))
    assert(results === Map(0 -> 42))
    assert(scheduler.activeJobs.isEmpty)

    assertDataStructuresEmpty()
  }

  /**
   * Makes sure that tasks for a stage used by multiple jobs are submitted with the properties of a
   * later, active job if they were previously run under a job that is no longer active, even when
   * there are fetch failures
   */
  test("stage used by two jobs, some fetch failures, and the first job no longer active " +
    "(SPARK-6880)") {
    val shuffleDep1 = launchJobsThatShareStageAndCancelFirst()
    val job2Id = 1  // TaskSet priority for Stages run with "job2" as the ActiveJob

    // lets say there is a fetch failure in this task set, which makes us go back and
    // run stage 0, attempt 1
    completeNextStageWithFetchFailure(1, 0, shuffleDep1)
    scheduler.resubmitFailedStages()

    // stage 0, attempt 1 should have the properties of job2
    assert(taskSets(2).stageId === 0)
    assert(taskSets(2).stageAttemptId === 1)
    checkJobPropertiesAndPriority(taskSets(2), "job2", job2Id)

    // run the rest of the stages normally, checking that they have the correct properties
    completeShuffleMapStageSuccessfully(0, 1, 1)
    checkJobPropertiesAndPriority(taskSets(3), "job2", job2Id)
    completeShuffleMapStageSuccessfully(1, 1, 1)
    checkJobPropertiesAndPriority(taskSets(4), "job2", job2Id)
    complete(taskSets(4), Seq((Success, 42)))
    assert(results === Map(0 -> 42))
    assert(scheduler.activeJobs.isEmpty)

    assertDataStructuresEmpty()
  }

  /**
   * In this test, we run a map stage where one of the executors fails but we still receive a
   * "zombie" complete message from a task that ran on that executor. We want to make sure the
   * stage is resubmitted so that the task that ran on the failed executor is re-executed, and
   * that the stage is only marked as finished once that task completes.
   */
  test("run trivial shuffle with out-of-band executor failure and retry") {
    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(1))
    val shuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 1, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0))
    // Tell the DAGScheduler that hostA was lost.
    runEvent(ExecutorLost("hostA-exec", ExecutorKilled))
    completeShuffleMapStageSuccessfully(0, 0, 1)

    // At this point, no more tasks are running for the stage (and the TaskSetManager considers the
    // stage complete), but the tasks that ran on HostA need to be re-run, so the DAGScheduler
    // should re-submit the stage with one task (the task that originally ran on HostA).
    assert(taskSets.size === 2)
    assert(taskSets(1).tasks.length === 1)

    // Make sure that the stage that was re-submitted was the ShuffleMapStage (not the reduce
    // stage, which shouldn't be run until all of the tasks in the ShuffleMapStage complete on
    // alive executors).
    assert(taskSets(1).tasks(0).isInstanceOf[ShuffleMapTask])

    // have hostC complete the resubmitted task
    complete(taskSets(1), Seq((Success, makeMapStatus("hostC", 1))))
    assert(mapOutputTracker.getMapSizesByExecutorId(shuffleId, 0).map(_._1).toSet ===
      HashSet(makeBlockManagerId("hostC"), makeBlockManagerId("hostB")))

    // Make sure that the reduce stage was now submitted.
    assert(taskSets.size === 3)
    assert(taskSets(2).tasks(0).isInstanceOf[ResultTask[_, _]])

    // Complete the reduce stage.
    complete(taskSets(2), Seq((Success, 42)))
    assert(results === Map(0 -> 42))
    assertDataStructuresEmpty()
  }

  test("recursive shuffle failures") {
    val shuffleOneRdd = new MyRDD(sc, 2, Nil)
    val shuffleDepOne = new ShuffleDependency(shuffleOneRdd, new HashPartitioner(2))
    val shuffleTwoRdd = new MyRDD(sc, 2, List(shuffleDepOne), tracker = mapOutputTracker)
    val shuffleDepTwo = new ShuffleDependency(shuffleTwoRdd, new HashPartitioner(1))
    val finalRdd = new MyRDD(sc, 1, List(shuffleDepTwo), tracker = mapOutputTracker)
    submit(finalRdd, Array(0))
    // have the first stage complete normally
    completeShuffleMapStageSuccessfully(0, 0, 2)
    // have the second stage complete normally
    completeShuffleMapStageSuccessfully(1, 0, 1, Seq("hostA", "hostC"))
    // fail the third stage because hostA went down
    completeNextStageWithFetchFailure(2, 0, shuffleDepTwo)
    // TODO assert this:
    // blockManagerMaster.removeExecutorAsync("hostA-exec")
    // have DAGScheduler try again
    scheduler.resubmitFailedStages()
    complete(taskSets(3), Seq((Success, makeMapStatus("hostA", 2))))
    complete(taskSets(4), Seq((Success, makeMapStatus("hostA", 1))))
    complete(taskSets(5), Seq((Success, 42)))
    assert(results === Map(0 -> 42))
    assertDataStructuresEmpty()
  }

  test("cached post-shuffle") {
    val shuffleOneRdd = new MyRDD(sc, 2, Nil).cache()
    val shuffleDepOne = new ShuffleDependency(shuffleOneRdd, new HashPartitioner(2))
    val shuffleTwoRdd = new MyRDD(sc, 2, List(shuffleDepOne), tracker = mapOutputTracker).cache()
    val shuffleDepTwo = new ShuffleDependency(shuffleTwoRdd, new HashPartitioner(1))
    val finalRdd = new MyRDD(sc, 1, List(shuffleDepTwo), tracker = mapOutputTracker)
    submit(finalRdd, Array(0))
    cacheLocations(shuffleTwoRdd.id -> 0) = Seq(makeBlockManagerId("hostD"))
    cacheLocations(shuffleTwoRdd.id -> 1) = Seq(makeBlockManagerId("hostC"))
    // complete stage 0
    completeShuffleMapStageSuccessfully(0, 0, 2)
    // complete stage 1
    completeShuffleMapStageSuccessfully(1, 0, 1)
    // pretend stage 2 failed because hostA went down
    completeNextStageWithFetchFailure(2, 0, shuffleDepTwo)
    // TODO assert this:
    // blockManagerMaster.removeExecutorAsync("hostA-exec")
    // DAGScheduler should notice the cached copy of the second shuffle and try to get it rerun.
    scheduler.resubmitFailedStages()
    assertLocations(taskSets(3), Seq(Seq("hostD")))
    // allow hostD to recover
    complete(taskSets(3), Seq((Success, makeMapStatus("hostD", 1))))
    complete(taskSets(4), Seq((Success, 42)))
    assert(results === Map(0 -> 42))
    assertDataStructuresEmpty()
  }

  test("SPARK-30388: shuffle fetch failed on speculative task, but original task succeed") {
    var completedStage: List[Int] = Nil
    val listener = new SparkListener() {
      override def onStageCompleted(event: SparkListenerStageCompleted): Unit = {
        completedStage = completedStage :+ event.stageInfo.stageId
      }
    }
    sc.addSparkListener(listener)

    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val reduceRdd = new MyRDD(sc, 2, List(shuffleDep))
    submit(reduceRdd, Array(0, 1))
    completeShuffleMapStageSuccessfully(0, 0, 2)
    sc.listenerBus.waitUntilEmpty()
    assert(completedStage === List(0))

    // result task 0.0 succeed
    runEvent(makeCompletionEvent(taskSets(1).tasks(0), Success, 42))
    // speculative result task 1.1 fetch failed
    val info = new TaskInfo(
      4, index = 1, attemptNumber = 1, partitionId = 1, 0L, "", "", TaskLocality.ANY, true)
    runEvent(makeCompletionEvent(
        taskSets(1).tasks(1),
        FetchFailed(makeBlockManagerId("hostA"), shuffleDep.shuffleId, 0L, 0, 1, "ignored"),
        null,
        Seq.empty,
        Array.empty,
        info
      )
    )
    sc.listenerBus.waitUntilEmpty()
    assert(completedStage === List(0, 1))

    Thread.sleep(DAGScheduler.RESUBMIT_TIMEOUT * 2)
    dagEventProcessLoopTester.runEvents()
    // map stage resubmitted
    assert(scheduler.runningStages.size === 1)
    val mapStage = scheduler.runningStages.head
    assert(mapStage.id === 0)
    assert(mapStage.latestInfo.failureReason.isEmpty)

    // original result task 1.0 succeed
    runEvent(makeCompletionEvent(taskSets(1).tasks(1), Success, 42))
    sc.listenerBus.waitUntilEmpty()
    assert(completedStage === List(0, 1, 1, 0))
    assert(scheduler.activeJobs.isEmpty)
  }

  test("SPARK-50648: when job is cancelled during shuffle retry in parent stage, " +
    "should kill all running tasks") {
    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val reduceRdd = new MyRDD(sc, 2, List(shuffleDep))
    submit(reduceRdd, Array(0, 1))
    completeShuffleMapStageSuccessfully(0, 0, 2)
    sc.listenerBus.waitUntilEmpty()

    val info = new TaskInfo(
      3, index = 1, attemptNumber = 1,
      partitionId = taskSets(1).tasks(0).partitionId, 0L, "", "", TaskLocality.ANY, true)
    // result task 0.0 fetch failed, but result task 1.0 is still running
    runEvent(makeCompletionEvent(taskSets(1).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleDep.shuffleId, 0L, 0, 1, "ignored"),
      null,
      Seq.empty,
      Array.empty,
      info))
    sc.listenerBus.waitUntilEmpty()

    Thread.sleep(DAGScheduler.RESUBMIT_TIMEOUT * 2)
    dagEventProcessLoopTester.runEvents()
    // map stage is running by resubmitted, result stage is waiting
    // map tasks and the origin result task 1.0 are running
    assert(scheduler.runningStages.size == 1, "Map stage should be running")
    val mapStage = scheduler.runningStages.head
    assert(mapStage.id === 0)
    assert(mapStage.latestInfo.failureReason.isEmpty)
    assert(scheduler.waitingStages.size == 1, "Result stage should be waiting")
    assert(runningTaskInfos.size == 2)
    assert(runningTaskInfos(taskSets(1).stageId).size == 1,
      "origin result task 1.0 should be running")

    scheduler.doCancelAllJobs()
    // all tasks should be killed
    assert(runningTaskInfos.isEmpty)
    assert(scheduler.runningStages.isEmpty)
    assert(scheduler.waitingStages.isEmpty)
  }

  test("SPARK-58616: cancelAllJobs surfaces the supplied reason in the job failure") {
    val jobId = submit(new MyRDD(sc, 1, Nil), Array(0))
    assert(scheduler.runningStages.size === 1)
    runEvent(AllJobsCancelled(Some("because the user requested cancellation")))
    checkError(
      exception = failure.asInstanceOf[SparkException],
      condition = "SPARK_JOB_CANCELLED",
      sqlState = "XXKDA",
      parameters = scala.collection.immutable.Map(
        "jobId" -> jobId.toString,
        "reason" -> "because the user requested cancellation"))
    assertDataStructuresEmpty()
  }

  test("SPARK-58616: cancelAllJobs falls back to the default reason when none is supplied") {
    val jobId = submit(new MyRDD(sc, 1, Nil), Array(0))
    assert(scheduler.runningStages.size === 1)
    runEvent(AllJobsCancelled())
    checkError(
      exception = failure.asInstanceOf[SparkException],
      condition = "SPARK_JOB_CANCELLED",
      sqlState = "XXKDA",
      parameters = scala.collection.immutable.Map(
        "jobId" -> jobId.toString,
        "reason" -> "as part of cancellation of all jobs"))
    assertDataStructuresEmpty()
  }

  test("misbehaved accumulator should not crash DAGScheduler and SparkContext") {
    val acc = new LongAccumulator {
      override def add(v: java.lang.Long): Unit = throw new DAGSchedulerSuiteDummyException
      override def add(v: Long): Unit = throw new DAGSchedulerSuiteDummyException
    }
    sc.register(acc)

    // Run this on executors
    sc.parallelize(1 to 10, 2).foreach { item => acc.add(1) }

    // Make sure we can still run commands
    assert(sc.parallelize(1 to 10, 2).count() === 10)
  }

  test("misbehaved accumulator should not impact other accumulators") {
    val bad = new LongAccumulator {
      override def merge(other: AccumulatorV2[java.lang.Long, java.lang.Long]): Unit = {
        throw new DAGSchedulerSuiteDummyException
      }
    }
    sc.register(bad, "bad")
    val good = sc.longAccumulator("good")

    sc.parallelize(1 to 10, 2).foreach { item =>
      bad.add(1)
      good.add(1)
    }

    // This is to ensure the `bad` accumulator did fail to update its value
    assert(bad.value == 0L)
    // Should be able to update the "good" accumulator
    assert(good.value == 10L)
  }

  /**
   * The job will be failed on first task throwing an error.
   *  Any subsequent task WILL throw a legitimate java.lang.UnsupportedOperationException.
   *  If multiple tasks, there exists a race condition between the SparkDriverExecutionExceptions
   *  and their differing causes as to which will represent result for job...
   */
  test("misbehaved resultHandler should not crash DAGScheduler and SparkContext") {
    failAfter(1.minute) { // If DAGScheduler crashes, the following test will hang forever
      for (error <- Seq(
        new DAGSchedulerSuiteDummyException,
        new AssertionError, // E.g., assert(foo == bar) fails
        new NotImplementedError // E.g., call a method with `???` implementation.
      )) {
        val e = intercept[SparkDriverExecutionException] {
          // Number of parallelized partitions implies number of tasks of job
          val rdd = sc.parallelize(1 to 10, 2)
          sc.runJob[Int, Int](
            rdd,
            (context: TaskContext, iter: Iterator[Int]) => iter.size,
            // For a robust test assertion, limit number of job tasks to 1; that is,
            // if multiple RDD partitions, use id of any one partition, say, first partition id=0
            Seq(0),
            (part: Int, result: Int) => throw error)
        }
        assert(e.getCause eq error)

        // Make sure we can still run commands on our SparkContext
        assert(sc.parallelize(1 to 10, 2).count() === 10)
      }
    }
  }

  test(s"invalid ${SparkContext.SPARK_JOB_INTERRUPT_ON_CANCEL} should not crash DAGScheduler") {
    sc.setLocalProperty(SparkContext.SPARK_JOB_INTERRUPT_ON_CANCEL, "invalid")
    try {
      intercept[SparkException] {
        sc.parallelize(1 to 1, 1).foreach { _ =>
          throw new DAGSchedulerSuiteDummyException
        }
      }
      // Verify the above job didn't crash DAGScheduler by running a simple job
      assert(sc.parallelize(1 to 10, 2).count() === 10)
    } finally {
      sc.setLocalProperty(SparkContext.SPARK_JOB_INTERRUPT_ON_CANCEL, null)
    }
  }

  test("getPartitions exceptions should not crash DAGScheduler and SparkContext (SPARK-8606)") {
    val e1 = intercept[DAGSchedulerSuiteDummyException] {
      val rdd = new MyRDD(sc, 2, Nil) {
        override def getPartitions: Array[Partition] = {
          throw new DAGSchedulerSuiteDummyException
        }
      }
      rdd.reduceByKey(_ + _, 1).count()
    }

    // Make sure we can still run commands
    assert(sc.parallelize(1 to 10, 2).count() === 10)
  }

  test("getPreferredLocations errors should not crash DAGScheduler and SparkContext (SPARK-8606)") {
    val e1 = intercept[SparkException] {
      val rdd = new MyRDD(sc, 2, Nil) {
        override def getPreferredLocations(split: Partition): Seq[String] = {
          throw new DAGSchedulerSuiteDummyException
        }
      }
      rdd.count()
    }
    assert(e1.getMessage.contains(classOf[DAGSchedulerSuiteDummyException].getName))

    // Make sure we can still run commands
    assert(sc.parallelize(1 to 10, 2).count() === 10)
  }

  test("accumulator not calculated for resubmitted result stage") {
    // just for register
    val accum = AccumulatorSuite.createLongAccum("a")
    val finalRdd = new MyRDD(sc, 1, Nil)
    submit(finalRdd, Array(0))
    completeWithAccumulator(accum.id, taskSets(0), Seq((Success, 42)))
    completeWithAccumulator(accum.id, taskSets(0), Seq((Success, 42)))
    assert(results === Map(0 -> 42))

    assert(accum.value === 1)
    assertDataStructuresEmpty()
  }

  test("accumulator not calculated for resubmitted task in result stage") {
    val accum = AccumulatorSuite.createLongAccum("a")
    val finalRdd = new MyRDD(sc, 2, Nil)
    submit(finalRdd, Array(0, 1))
    // finish the first task
    completeWithAccumulator(accum.id, taskSets(0), Seq((Success, 42)))
    // verify stage exists
    assert(scheduler.stageIdToStage.contains(0))

    // finish the first task again (simulate a speculative task or a resubmitted task)
    completeWithAccumulator(accum.id, taskSets(0), Seq((Success, 42)))
    assert(results === Map(0 -> 42))

    // The accumulator should only be updated once.
    assert(accum.value === 1)

    runEvent(makeCompletionEvent(taskSets(0).tasks(1), Success, 42))
    assertDataStructuresEmpty()
  }

  test("accumulators are updated on exception failures and task killed") {
    val acc1 = AccumulatorSuite.createLongAccum("ingenieur")
    val acc2 = AccumulatorSuite.createLongAccum("boulanger")
    val acc3 = AccumulatorSuite.createLongAccum("agriculteur")
    assert(AccumulatorContext.get(acc1.id).isDefined)
    assert(AccumulatorContext.get(acc2.id).isDefined)
    assert(AccumulatorContext.get(acc3.id).isDefined)
    val accUpdate1 = new LongAccumulator
    accUpdate1.metadata = acc1.metadata
    accUpdate1.setValue(15)
    val accUpdate2 = new LongAccumulator
    accUpdate2.metadata = acc2.metadata
    accUpdate2.setValue(13)
    val accUpdate3 = new LongAccumulator
    accUpdate3.metadata = acc3.metadata
    accUpdate3.setValue(18)

    val accumUpdates1 = Seq(accUpdate1, accUpdate2)
    val accumInfo1 = accumUpdates1.map(AccumulatorSuite.makeInfo)
    val exceptionFailure = new ExceptionFailure(
      new SparkException("fondue?"),
      accumInfo1).copy(accums = accumUpdates1)
    submit(new MyRDD(sc, 1, Nil), Array(0))
    runEvent(makeCompletionEvent(taskSets.head.tasks.head, exceptionFailure, "result"))

    assert(AccumulatorContext.get(acc1.id).get.value === 15L)
    assert(AccumulatorContext.get(acc2.id).get.value === 13L)

    val accumUpdates2 = Seq(accUpdate3)
    val accumInfo2 = accumUpdates2.map(AccumulatorSuite.makeInfo)

    val taskKilled = new TaskKilled( "test", accumInfo2, accums = accumUpdates2)
    runEvent(makeCompletionEvent(taskSets.head.tasks.head, taskKilled, "result"))

    assert(AccumulatorContext.get(acc3.id).get.value === 18L)
  }

  test("reduce tasks should be placed locally with map output") {
    // Create a shuffleMapRdd with 1 partition
    val shuffleMapRdd = new MyRDD(sc, 1, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(1))
    val shuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 1, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0))
    completeShuffleMapStageSuccessfully(0, 0, 1)
    assert(mapOutputTracker.getMapSizesByExecutorId(shuffleId, 0).map(_._1).toSet ===
      HashSet(makeBlockManagerId("hostA")))

    // Reducer should run on the same host that map task ran
    val reduceTaskSet = taskSets(1)
    assertLocations(reduceTaskSet, Seq(Seq("hostA")))
    complete(reduceTaskSet, Seq((Success, 42)))
    assert(results === Map(0 -> 42))
    assertDataStructuresEmpty()
  }

  test("reduce task locality preferences should only include machines with largest map outputs") {
    val numMapTasks = 4
    // Create a shuffleMapRdd with more partitions
    val shuffleMapRdd = new MyRDD(sc, numMapTasks, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(1))
    val shuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 1, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0))

    val statuses = (1 to numMapTasks).map { i =>
      (Success, makeMapStatus("host" + i, 1, (10*i).toByte))
    }
    complete(taskSets(0), statuses)

    // Reducer should prefer the last 3 hosts as they have 20%, 30% and 40% of data
    val hosts = (1 to numMapTasks).map(i => "host" + i).reverse.take(numMapTasks - 1)

    val reduceTaskSet = taskSets(1)
    assertLocations(reduceTaskSet, Seq(hosts))
    complete(reduceTaskSet, Seq((Success, 42)))
    assert(results === Map(0 -> 42))
    assertDataStructuresEmpty()
  }

  test("stages with both narrow and shuffle dependencies use narrow ones for locality") {
    // Create an RDD that has both a shuffle dependency and a narrow dependency (e.g. for a join)
    val rdd1 = new MyRDD(sc, 1, Nil)
    val rdd2 = new MyRDD(sc, 1, Nil, locations = Seq(Seq("hostB")))
    val shuffleDep = new ShuffleDependency(rdd1, new HashPartitioner(1))
    val narrowDep = new OneToOneDependency(rdd2)
    val shuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 1, List(shuffleDep, narrowDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0))
    completeShuffleMapStageSuccessfully(0, 0, 1)
    assert(mapOutputTracker.getMapSizesByExecutorId(shuffleId, 0).map(_._1).toSet ===
      HashSet(makeBlockManagerId("hostA")))

    // Reducer should run where RDD 2 has preferences, even though it also has a shuffle dep
    val reduceTaskSet = taskSets(1)
    assertLocations(reduceTaskSet, Seq(Seq("hostB")))
    complete(reduceTaskSet, Seq((Success, 42)))
    assert(results === Map(0 -> 42))
    assertDataStructuresEmpty()
  }

  test("Spark exceptions should include call site in stack trace") {
    val e = intercept[SparkException] {
      sc.parallelize(1 to 10, 2).map { _ => throw new RuntimeException("uh-oh!") }.count()
    }

    // Does not include message, ONLY stack trace.
    val stackTraceString = Utils.exceptionString(e)

    // should actually include the RDD operation that invoked the method:
    assert(stackTraceString.contains("org.apache.spark.rdd.RDD.count"))

    // should include the FunSuite setup:
    assert(stackTraceString.contains("org.scalatest.funsuite.AnyFunSuite"))
  }

  test("catch errors in event loop") {
    // this is a test of our testing framework -- make sure errors in event loop don't get ignored

    // just run some bad event that will throw an exception -- we'll give a null TaskEndReason
    val rdd1 = new MyRDD(sc, 1, Nil)
    submit(rdd1, Array(0))
    intercept[Exception] {
      complete(taskSets(0), Seq(
        (null, makeMapStatus("hostA", 1))))
    }
  }

  test("simple map stage submission") {
    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(1))
    val shuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 1, List(shuffleDep), tracker = mapOutputTracker)

    // Submit a map stage by itself
    submitMapStage(shuffleDep)
    assert(results.size === 0)  // No results yet
    completeShuffleMapStageSuccessfully(0, 0, 1)
    assert(results.size === 1)
    results.clear()
    assertDataStructuresEmpty()

    // Submit a reduce job that depends on this map stage; it should directly do the reduce
    submit(reduceRdd, Array(0))
    completeNextResultStageWithSuccess(2, 0)
    assert(results === Map(0 -> 42))
    results.clear()
    assertDataStructuresEmpty()

    // Check that if we submit the map stage again, no tasks run
    submitMapStage(shuffleDep)
    assert(results.size === 1)
    assertDataStructuresEmpty()
  }

  test("map stage submission with reduce stage also depending on the data") {
    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(1))
    val shuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 1, List(shuffleDep), tracker = mapOutputTracker)

    // Submit the map stage by itself
    submitMapStage(shuffleDep)

    // Submit a reduce job that depends on this map stage
    submit(reduceRdd, Array(0))

    // Complete tasks for the map stage
    completeShuffleMapStageSuccessfully(0, 0, 1)
    assert(results.size === 1)
    results.clear()

    // Complete tasks for the reduce stage
    completeNextResultStageWithSuccess(1, 0)
    assert(results === Map(0 -> 42))
    results.clear()
    assertDataStructuresEmpty()

    // Check that if we submit the map stage again, no tasks run
    submitMapStage(shuffleDep)
    assert(results.size === 1)
    assertDataStructuresEmpty()
  }

  test("map stage submission with fetch failure") {
    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val shuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)

    // Submit a map stage by itself
    submitMapStage(shuffleDep)
    completeShuffleMapStageSuccessfully(0, 0, reduceRdd.partitions.length)
    assert(results.size === 1)
    results.clear()
    assertDataStructuresEmpty()

    // Submit a reduce job that depends on this map stage, but where one reduce will fail a fetch
    submit(reduceRdd, Array(0, 1))
    complete(taskSets(1), Seq(
      (Success, 42),
      (FetchFailed(makeBlockManagerId("hostA"), shuffleId, 0L, 0, 0, "ignored"), null)))
    // Ask the scheduler to try it again; TaskSet 2 will rerun the map task that we couldn't fetch
    // from, then TaskSet 3 will run the reduce stage
    scheduler.resubmitFailedStages()
    complete(taskSets(2), Seq((Success, makeMapStatus("hostA", reduceRdd.partitions.length))))
    complete(taskSets(3), Seq((Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    results.clear()
    assertDataStructuresEmpty()

    // Run another reduce job without a failure; this should just work
    submit(reduceRdd, Array(0, 1))
    complete(taskSets(4), Seq(
      (Success, 44),
      (Success, 45)))
    assert(results === Map(0 -> 44, 1 -> 45))
    results.clear()
    assertDataStructuresEmpty()

    // Resubmit the map stage; this should also just work
    submitMapStage(shuffleDep)
    assert(results.size === 1)
    results.clear()
    assertDataStructuresEmpty()
  }

  /**
   * In this test, we have three RDDs with shuffle dependencies, and we submit map stage jobs
   * that are waiting on each one, as well as a reduce job on the last one. We test that all of
   * these jobs complete even if there are some fetch failures in both shuffles.
   */
  test("map stage submission with multiple shared stages and failures") {
    val rdd1 = new MyRDD(sc, 2, Nil)
    val dep1 = new ShuffleDependency(rdd1, new HashPartitioner(2))
    val rdd2 = new MyRDD(sc, 2, List(dep1), tracker = mapOutputTracker)
    val dep2 = new ShuffleDependency(rdd2, new HashPartitioner(2))
    val rdd3 = new MyRDD(sc, 2, List(dep2), tracker = mapOutputTracker)

    val listener1 = new SimpleListener
    val listener2 = new SimpleListener
    val listener3 = new SimpleListener

    submitMapStage(dep1, listener1)
    submitMapStage(dep2, listener2)
    submit(rdd3, Array(0, 1), listener = listener3)

    // Complete the first stage
    assert(taskSets(0).stageId === 0)
    completeShuffleMapStageSuccessfully(0, 0, rdd1.partitions.length)
    assert(mapOutputTracker.getMapSizesByExecutorId(dep1.shuffleId, 0).map(_._1).toSet ===
      HashSet(makeBlockManagerId("hostA"), makeBlockManagerId("hostB")))
    assert(listener1.results.size === 1)

    // When attempting the second stage, show a fetch failure
    assert(taskSets(1).stageId === 1)
    complete(taskSets(1), Seq(
      (Success, makeMapStatus("hostA", rdd2.partitions.length)),
      (FetchFailed(makeBlockManagerId("hostA"), dep1.shuffleId, 0L, 0, 0, "ignored"), null)))
    scheduler.resubmitFailedStages()
    assert(listener2.results.size === 0)    // Second stage listener should not have a result yet

    // Stage 0 should now be running as task set 2; make its task succeed
    assert(taskSets(2).stageId === 0)
    complete(taskSets(2), Seq(
      (Success, makeMapStatus("hostC", rdd2.partitions.length))))
    assert(mapOutputTracker.getMapSizesByExecutorId(dep1.shuffleId, 0).map(_._1).toSet ===
      HashSet(makeBlockManagerId("hostC"), makeBlockManagerId("hostB")))
    assert(listener2.results.size === 0)    // Second stage listener should still not have a result

    // Stage 1 should now be running as task set 3; make its first task succeed
    assert(taskSets(3).stageId === 1)
    complete(taskSets(3), Seq(
      (Success, makeMapStatus("hostB", rdd2.partitions.length)),
      (Success, makeMapStatus("hostD", rdd2.partitions.length))))
    assert(mapOutputTracker.getMapSizesByExecutorId(dep2.shuffleId, 0).map(_._1).toSet ===
      HashSet(makeBlockManagerId("hostB"), makeBlockManagerId("hostD")))
    assert(listener2.results.size === 1)

    // Finally, the reduce job should be running as task set 4; make it see a fetch failure,
    // then make it run again and succeed
    assert(taskSets(4).stageId === 2)
    complete(taskSets(4), Seq(
      (Success, 52),
      (FetchFailed(makeBlockManagerId("hostD"), dep2.shuffleId, 0L, 0, 0, "ignored"), null)))
    scheduler.resubmitFailedStages()

    // TaskSet 5 will rerun stage 1's lost task, then TaskSet 6 will rerun stage 2
    assert(taskSets(5).stageId === 1)
    complete(taskSets(5), Seq(
      (Success, makeMapStatus("hostE", rdd2.partitions.length))))
    complete(taskSets(6), Seq(
      (Success, 53)))
    assert(listener3.results === Map(0 -> 52, 1 -> 53))
    assertDataStructuresEmpty()
  }

  test("Trigger mapstage's job listener in submitMissingTasks") {
    val rdd1 = new MyRDD(sc, 2, Nil)
    val dep1 = new ShuffleDependency(rdd1, new HashPartitioner(2))
    val rdd2 = new MyRDD(sc, 2, List(dep1), tracker = mapOutputTracker)
    val dep2 = new ShuffleDependency(rdd2, new HashPartitioner(2))

    val listener1 = new SimpleListener
    val listener2 = new SimpleListener

    submitMapStage(dep1, listener1)
    submitMapStage(dep2, listener2)

    // Complete the stage0.
    assert(taskSets(0).stageId === 0)
    completeShuffleMapStageSuccessfully(0, 0, rdd1.partitions.length)
    assert(mapOutputTracker.getMapSizesByExecutorId(dep1.shuffleId, 0).map(_._1).toSet ===
        HashSet(makeBlockManagerId("hostA"), makeBlockManagerId("hostB")))
    assert(listener1.results.size === 1)

    // When attempting stage1, trigger a fetch failure.
    assert(taskSets(1).stageId === 1)
    complete(taskSets(1), Seq(
      (Success, makeMapStatus("hostC", rdd2.partitions.length)),
      (FetchFailed(makeBlockManagerId("hostA"), dep1.shuffleId, 0L, 0, 0, "ignored"), null)))
    scheduler.resubmitFailedStages()
    // Stage1 listener should not have a result yet
    assert(listener2.results.size === 0)

    // Speculative task succeeded in stage1.
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(1),
      Success,
      makeMapStatus("hostD", rdd2.partitions.length)))
    // stage1 listener still should not have a result, though there's no missing partitions
    // in it. Because stage1 has been failed and is not inside `runningStages` at this moment.
    assert(listener2.results.size === 0)

    // Stage0 should now be running as task set 2; make its task succeed
    assert(taskSets(2).stageId === 0)
    complete(taskSets(2), Seq(
      (Success, makeMapStatus("hostC", rdd2.partitions.length))))
    assert(mapOutputTracker.getMapSizesByExecutorId(dep1.shuffleId, 0).map(_._1).toSet ===
        Set(makeBlockManagerId("hostC"), makeBlockManagerId("hostB")))

    // After stage0 is finished, stage1 will be submitted and found there is no missing
    // partitions in it. Then listener got triggered.
    assert(listener2.results.size === 1)
    assertDataStructuresEmpty()
  }

  /**
   * In this test, we run a map stage where one of the executors fails but we still receive a
   * "zombie" complete message from that executor. We want to make sure the stage is not reported
   * as done until all tasks have completed.
   *
   * Most of the functionality in this test is tested in "run trivial shuffle with out-of-band
   * executor failure and retry".  However, that test uses ShuffleMapStages that are followed by
   * a ResultStage, whereas in this test, the ShuffleMapStage is tested in isolation, without a
   * ResultStage after it.
   */
  test("map stage submission with executor failure late map task completions") {
    val shuffleMapRdd = new MyRDD(sc, 3, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))

    submitMapStage(shuffleDep)

    val oldTaskSet = taskSets(0)
    runEvent(makeCompletionEvent(oldTaskSet.tasks(0), Success, makeMapStatus("hostA", 2)))
    assert(results.size === 0)    // Map stage job should not be complete yet

    // Pretend host A was lost. This will cause the TaskSetManager to resubmit task 0, because it
    // completed on hostA.
    val oldEpoch = mapOutputTracker.getEpoch
    runEvent(ExecutorLost("hostA-exec", ExecutorKilled))
    val newEpoch = mapOutputTracker.getEpoch
    assert(newEpoch > oldEpoch)

    // Suppose we also get a completed event from task 1 on the same host; this should be ignored
    runEvent(makeCompletionEvent(oldTaskSet.tasks(1), Success, makeMapStatus("hostA", 2)))
    assert(results.size === 0)    // Map stage job should not be complete yet

    // A completion from another task should work because it's a non-failed host
    runEvent(makeCompletionEvent(oldTaskSet.tasks(2), Success, makeMapStatus("hostB", 2)))

    // At this point, no more tasks are running for the stage (and the TaskSetManager considers
    // the stage complete), but the task that ran on hostA needs to be re-run, so the map stage
    // shouldn't be marked as complete, and the DAGScheduler should re-submit the stage.
    assert(results.size === 0)
    assert(taskSets.size === 2)

    // Now complete tasks in the second task set
    val newTaskSet = taskSets(1)
    // 2 tasks should have been re-submitted, for tasks 0 and 1 (which ran on hostA).
    assert(newTaskSet.tasks.length === 2)
    // Complete task 0 from the original task set (i.e., not the one that's currently active).
    // This should still be counted towards the job being complete (but there's still one
    // outstanding task).
    runEvent(makeCompletionEvent(newTaskSet.tasks(0), Success, makeMapStatus("hostB", 2)))
    assert(results.size === 0)

    // Complete the final task, from the currently active task set.  There's still one
    // running task, task 0 in the currently active stage attempt, but the success of task 0 means
    // the DAGScheduler can mark the stage as finished.
    runEvent(makeCompletionEvent(newTaskSet.tasks(1), Success, makeMapStatus("hostB", 2)))
    assert(results.size === 1)    // Map stage job should now finally be complete
    assertDataStructuresEmpty()

    // Also test that a reduce stage using this shuffled data can immediately run
    val reduceRDD = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
    results.clear()
    submit(reduceRDD, Array(0, 1))
    complete(taskSets(2), Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    results.clear()
    assertDataStructuresEmpty()
  }

  /**
   * Checks the DAGScheduler's internal logic for traversing an RDD DAG by making sure that
   * getShuffleDependenciesAndResourceProfiles correctly returns the direct shuffle dependencies
   * of a particular RDD. The test creates the following RDD graph (where n denotes a narrow
   * dependency and s denotes a shuffle dependency):
   *
   * A <------------s---------,
   *                           \
   * B <--s-- C <--s-- D <--n------ E
   *
   * Here, the direct shuffle dependency of C is just the shuffle dependency on B. The direct
   * shuffle dependencies of E are the shuffle dependency on A and the shuffle dependency on C.
   */
  test("getShuffleDependenciesAndResourceProfiles correctly returns only direct shuffle parents") {
    val rddA = new MyRDD(sc, 2, Nil)
    val shuffleDepA = new ShuffleDependency(rddA, new HashPartitioner(1))
    val rddB = new MyRDD(sc, 2, Nil)
    val shuffleDepB = new ShuffleDependency(rddB, new HashPartitioner(1))
    val rddC = new MyRDD(sc, 1, List(shuffleDepB))
    val shuffleDepC = new ShuffleDependency(rddC, new HashPartitioner(1))
    val rddD = new MyRDD(sc, 1, List(shuffleDepC))
    val narrowDepD = new OneToOneDependency(rddD)
    val rddE = new MyRDD(sc, 1, List(shuffleDepA, narrowDepD), tracker = mapOutputTracker)

    val (shuffleDepsA, _) = scheduler.getShuffleDependenciesAndResourceProfiles(rddA)
    assert(shuffleDepsA === Set())
    val (shuffleDepsB, _) = scheduler.getShuffleDependenciesAndResourceProfiles(rddB)
    assert(shuffleDepsB === Set())
    val (shuffleDepsC, _) = scheduler.getShuffleDependenciesAndResourceProfiles(rddC)
    assert(shuffleDepsC === Set(shuffleDepB))
    val (shuffleDepsD, _) = scheduler.getShuffleDependenciesAndResourceProfiles(rddD)
    assert(shuffleDepsD === Set(shuffleDepC))
    val (shuffleDepsE, _) = scheduler.getShuffleDependenciesAndResourceProfiles(rddE)
    assert(shuffleDepsE === Set(shuffleDepA, shuffleDepC))
  }

  test("SPARK-17644: After one stage is aborted for too many failed attempts, subsequent stages" +
    "still behave correctly on fetch failures") {
    // Runs a job that always encounters a fetch failure, so should eventually be aborted
    def runJobWithPersistentFetchFailure: Unit = {
      val rdd1 = sc.makeRDD(Array(1, 2, 3, 4).toImmutableArraySeq, 2).map(x => (x, 1)).groupByKey()
      val shuffleHandle =
        rdd1.dependencies.head.asInstanceOf[ShuffleDependency[_, _, _]].shuffleHandle
      rdd1.map {
        case (x, _) if (x == 1) =>
          throw new FetchFailedException(
            BlockManagerId("1", "1", 1), shuffleHandle.shuffleId, 0L, 0, 0, "test")
        case (x, _) => x
      }.count()
    }

    // Runs a job that encounters a single fetch failure but succeeds on the second attempt
    def runJobWithTemporaryFetchFailure: Unit = {
      val rdd1 = sc.makeRDD(Array(1, 2, 3, 4).toImmutableArraySeq, 2).map(x => (x, 1)).groupByKey()
      val shuffleHandle =
        rdd1.dependencies.head.asInstanceOf[ShuffleDependency[_, _, _]].shuffleHandle
      rdd1.map {
        case (x, _) if (x == 1) && FailThisAttempt._fail.getAndSet(false) =>
          throw new FetchFailedException(
            BlockManagerId("1", "1", 1), shuffleHandle.shuffleId, 0L, 0, 0, "test")
      }
    }

    failAfter(10.seconds) {
      val e = intercept[SparkException] {
        runJobWithPersistentFetchFailure
      }
      assert(e.getMessage.contains("org.apache.spark.shuffle.FetchFailedException"))
    }

    // Run a second job that will fail due to a fetch failure.
    // This job will hang without the fix for SPARK-17644.
    failAfter(10.seconds) {
      val e = intercept[SparkException] {
        runJobWithPersistentFetchFailure
      }
      assert(e.getMessage.contains("org.apache.spark.shuffle.FetchFailedException"))
    }

    failAfter(10.seconds) {
      try {
        runJobWithTemporaryFetchFailure
      } catch {
        case e: Throwable => fail("A job with one fetch failure should eventually succeed")
      }
    }
  }

  test("[SPARK-19263] DAGScheduler should not submit multiple active tasksets," +
      " even with late completions from earlier stage attempts") {
    // Create 3 RDDs with shuffle dependencies on each other: rddA <--- rddB <--- rddC
    val rddA = new MyRDD(sc, 2, Nil)
    val shuffleDepA = new ShuffleDependency(rddA, new HashPartitioner(2))
    val shuffleIdA = shuffleDepA.shuffleId

    val rddB = new MyRDD(sc, 2, List(shuffleDepA), tracker = mapOutputTracker)
    val shuffleDepB = new ShuffleDependency(rddB, new HashPartitioner(2))

    val rddC = new MyRDD(sc, 2, List(shuffleDepB), tracker = mapOutputTracker)

    submit(rddC, Array(0, 1))

    // Complete both tasks in rddA.
    assert(taskSets(0).stageId === 0 && taskSets(0).stageAttemptId === 0)
    completeShuffleMapStageSuccessfully(0, 0, 2, Seq("hostA", "hostA"))

    // Fetch failed for task(stageId=1, stageAttemptId=0, partitionId=0) running on hostA
    // and task(stageId=1, stageAttemptId=0, partitionId=1) is still running.
    assert(taskSets(1).stageId === 1 && taskSets(1).stageAttemptId === 0)
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleIdA, 0L, 0, 0,
        "Fetch failure of task: stageId=1, stageAttempt=0, partitionId=0"),
      result = null))

    // Both original tasks in rddA should be marked as failed, because they ran on the
    // failed hostA, so both should be resubmitted. Complete them on hostB successfully.
    scheduler.resubmitFailedStages()
    assert(taskSets(2).stageId === 0 && taskSets(2).stageAttemptId === 1
      && taskSets(2).tasks.length === 2)
    complete(taskSets(2), Seq(
      (Success, makeMapStatus("hostB", 2)),
      (Success, makeMapStatus("hostB", 2))))

    // Complete task(stageId=1, stageAttemptId=0, partitionId=1) running on failed hostA
    // successfully. The success should be ignored because the task started before the
    // executor failed, so the output may have been lost.
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(1), Success, makeMapStatus("hostA", 2)))

    // task(stageId=1, stageAttemptId=1, partitionId=1) should be marked completed when
    // task(stageId=1, stageAttemptId=0, partitionId=1) finished
    // ideally we would verify that but no way to get into task scheduler to verify

    // Both tasks in rddB should be resubmitted, because none of them has succeeded truly.
    // Complete the task(stageId=1, stageAttemptId=1, partitionId=0) successfully.
    // Task(stageId=1, stageAttemptId=1, partitionId=1) of this new active stage attempt
    // is still running.
    assert(taskSets(3).stageId === 1 && taskSets(3).stageAttemptId === 1
      && taskSets(3).tasks.length === 2)
    runEvent(makeCompletionEvent(
      taskSets(3).tasks(0), Success, makeMapStatus("hostB", 2)))

    // At this point there should be no active task set for stageId=1 and we need
    // to resubmit because the output from (stageId=1, stageAttemptId=0, partitionId=1)
    // was ignored due to executor failure
    assert(taskSets.size === 5)
    assert(taskSets(4).stageId === 1 && taskSets(4).stageAttemptId === 2
      && taskSets(4).tasks.length === 1)

    // Complete task(stageId=1, stageAttempt=2, partitionId=1) successfully.
    runEvent(makeCompletionEvent(
      taskSets(4).tasks(0), Success, makeMapStatus("hostB", 2)))

    // Now the ResultStage should be submitted, because all of the tasks of rddB have
    // completed successfully on alive executors.
    assert(taskSets.size === 6 && taskSets(5).tasks(0).isInstanceOf[ResultTask[_, _]])
    complete(taskSets(5), Seq(
      (Success, 1),
      (Success, 1)))
  }

  test("task end event should have updated accumulators (SPARK-20342)") {
    val tasks = 10

    val accumId = new AtomicLong()
    val foundCount = new AtomicLong()
    val listener = new SparkListener() {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit = {
        event.taskInfo.accumulables.find(_.id == accumId.get).foreach { _ =>
          foundCount.incrementAndGet()
        }
      }
    }
    sc.addSparkListener(listener)

    // Try a few times in a loop to make sure. This is not guaranteed to fail when the bug exists,
    // but it should at least make the test flaky. If the bug is fixed, this should always pass.
    (1 to 10).foreach { i =>
      foundCount.set(0L)

      val accum = sc.longAccumulator(s"accum$i")
      accumId.set(accum.id)

      sc.parallelize(1 to tasks, tasks).foreach { _ =>
        accum.add(1L)
      }
      sc.listenerBus.waitUntilEmpty()
      assert(foundCount.get() === tasks)
    }
  }

  test("Barrier task failures from the same stage attempt don't trigger multiple stage retries") {
    val shuffleMapRdd = new MyRDD(sc, 2, Nil).barrier().mapPartitions(iter => iter)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val reduceRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0, 1))

    val mapStageId = 0
    def countSubmittedMapStageAttempts(): Int = {
      sparkListener.submittedStageInfos.count(_.stageId == mapStageId)
    }

    // The map stage should have been submitted.
    assert(countSubmittedMapStageAttempts() === 1)

    // The first map task fails with TaskKilled.
    runEvent(makeCompletionEvent(
      taskSets(0).tasks(0),
      TaskKilled("test"),
      null))
    assert(sparkListener.failedStages === Seq(0))

    // The second map task fails with TaskKilled.
    runEvent(makeCompletionEvent(
      taskSets(0).tasks(1),
      TaskKilled("test"),
      null))

    // Trigger resubmission of the failed map stage.
    runEvent(ResubmitFailedStages)

    // Another attempt for the map stage should have been submitted, resulting in 2 total attempts.
    assert(countSubmittedMapStageAttempts() === 2)
  }

  test("Barrier task failures from a previous stage attempt don't trigger stage retry") {
    val shuffleMapRdd = new MyRDD(sc, 2, Nil).barrier().mapPartitions(iter => iter)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val reduceRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0, 1))

    val mapStageId = 0
    def countSubmittedMapStageAttempts(): Int = {
      sparkListener.submittedStageInfos.count(_.stageId == mapStageId)
    }

    // The map stage should have been submitted.
    assert(countSubmittedMapStageAttempts() === 1)

    // The first map task fails with TaskKilled.
    runEvent(makeCompletionEvent(
      taskSets(0).tasks(0),
      TaskKilled("test"),
      null))
    assert(sparkListener.failedStages === Seq(0))

    // Trigger resubmission of the failed map stage.
    runEvent(ResubmitFailedStages)

    // Another attempt for the map stage should have been submitted, resulting in 2 total attempts.
    assert(countSubmittedMapStageAttempts() === 2)

    // The second map task fails with TaskKilled.
    runEvent(makeCompletionEvent(
      taskSets(0).tasks(1),
      TaskKilled("test"),
      null))

    // The second map task failure doesn't trigger stage retry.
    runEvent(ResubmitFailedStages)
    assert(countSubmittedMapStageAttempts() === 2)
  }

  /**
   * This function creates the following dependency graph:
   *
   * (determinate)        (indeterminate)
   * shuffleMapRdd0       shuffleMapRDD1
   *              \       /
   *               \     /
   *               finalRdd
   *
   * Both ShuffleMapRdds will be ShuffleMapStages with 2 partitions executed on
   * hostA_exec and hostB_exec.
   */
  def constructMixedDeterminateDependencies():
    (ShuffleDependency[_, _, _], ShuffleDependency[_, _, _]) = {
    val numPartitions = 2
    val shuffleMapRdd0 = new MyRDD(sc, numPartitions, Nil, indeterminate = false)
    val shuffleDep0 = new ShuffleDependency(shuffleMapRdd0, new HashPartitioner(2))

    val shuffleMapRdd1 =
      new MyRDD(sc, numPartitions, Nil, tracker = mapOutputTracker, indeterminate = true)
    val shuffleDep1 = new ShuffleDependency(shuffleMapRdd1, new HashPartitioner(2))

    val finalRdd =
      new MyRDD(sc, numPartitions, List(shuffleDep0, shuffleDep1), tracker = mapOutputTracker)

    submit(finalRdd, Array(0, 1))

    // Finish the first shuffle map stage.
    completeShuffleMapStageSuccessfully(0, 0, numPartitions, Seq("hostA", "hostB"))
    completeShuffleMapStageSuccessfully(1, 0, numPartitions, Seq("hostA", "hostB"))
    assert(mapOutputTracker.findMissingPartitions(0) === Some(Seq.empty))
    assert(mapOutputTracker.findMissingPartitions(1) === Some(Seq.empty))

    (shuffleDep0, shuffleDep1)
  }

  test("SPARK-51272: re-submit of an indeterminate stage without partial result can succeed") {
    val shuffleDeps = constructMixedDeterminateDependencies()
    val resultStage = scheduler.stageIdToStage(2).asInstanceOf[ResultStage]

    // the fetch failure is from the determinate shuffle map stage but this leads to
    // executor lost and removing the shuffle files generated by the indeterminate stage too
    completeNextStageWithFetchFailure(resultStage.id, 0, shuffleDeps._1, "hostA")

    Thread.sleep(DAGScheduler.RESUBMIT_TIMEOUT * 2)
    dagEventProcessLoopTester.runEvents()
    assert(scheduler.runningStages.size === 2)
    assert(scheduler.runningStages.forall(_.isInstanceOf[ShuffleMapStage]))

    completeShuffleMapStageSuccessfully(0, 1, 2, Seq("hostA", "hostB"))
    completeShuffleMapStageSuccessfully(1, 1, 2, Seq("hostA", "hostB"))
    assert(scheduler.runningStages.size === 1)
    assert(scheduler.runningStages.head === resultStage)
    assert(resultStage.latestInfo.failureReason.isEmpty)

    completeNextResultStageWithSuccess(resultStage.id, 1)
  }

  test("SPARK-51272: re-submit of an indeterminate stage with partial result will fail") {
    val shuffleDeps = constructMixedDeterminateDependencies()
    val resultStage = scheduler.stageIdToStage(2).asInstanceOf[ResultStage]

    runEvent(makeCompletionEvent(taskSets(2).tasks(0), Success, 42))
    // the fetch failure is from the determinate shuffle map stage but this leads to
    // executor lost and removing the shuffle files generated by the indeterminate stage too
    runEvent(makeCompletionEvent(
      taskSets(2).tasks(1),
      FetchFailed(makeBlockManagerId("hostA"), shuffleDeps._1.shuffleId, 0L, 0, 0, "ignored"),
      null))

    dagEventProcessLoopTester.runEvents()
    // resubmission has not yet happened, so job is still running
    assert(scheduler.activeJobs.nonEmpty)
    Thread.sleep(DAGScheduler.RESUBMIT_TIMEOUT * 2)
    dagEventProcessLoopTester.runEvents()

    // all dependent jobs have been failed
    assert(scheduler.runningStages.size === 0)
    assert(scheduler.activeJobs.isEmpty)
    assert(resultStage.latestInfo.failureReason.isDefined)
    assert(resultStage.latestInfo.failureReason.get.
      contains("A shuffle map stage with indeterminate output was failed and retried. " +
        "However, Spark cannot rollback the ResultStage"))
    assert(scheduler.activeJobs.isEmpty, "Aborting the stage aborts the job as well.")
  }

  private def constructIndeterminateStageFetchFailed(): (Int, Int) = {
    val shuffleMapRdd1 = new MyRDD(sc, 2, Nil, indeterminate = true)

    val shuffleDep1 = new ShuffleDependency(shuffleMapRdd1, new HashPartitioner(2))
    val shuffleId1 = shuffleDep1.shuffleId
    val shuffleMapRdd2 = new MyRDD(sc, 2, List(shuffleDep1), tracker = mapOutputTracker)

    val shuffleDep2 = new ShuffleDependency(shuffleMapRdd2, new HashPartitioner(2))
    val shuffleId2 = shuffleDep2.shuffleId
    val finalRdd = new MyRDD(sc, 2, List(shuffleDep2), tracker = mapOutputTracker)

    submit(finalRdd, Array(0, 1))

    // Finish the first shuffle map stage.
    completeShuffleMapStageSuccessfully(0, 0, 2)
    assert(mapOutputTracker.findMissingPartitions(shuffleId1) === Some(Seq.empty))

    // Finish the second shuffle map stage.
    completeShuffleMapStageSuccessfully(1, 0, 2, Seq("hostC", "hostD"))
    assert(mapOutputTracker.findMissingPartitions(shuffleId2) === Some(Seq.empty))

    // The first task of the final stage failed with fetch failure
    runEvent(makeCompletionEvent(
      taskSets(2).tasks(0),
      FetchFailed(makeBlockManagerId("hostC"), shuffleId2, 0L, 0, 0, "ignored"),
      null))
    (shuffleId1, shuffleId2)
  }

  private def constructTwoIndeterminateStage(): (Int, Int) = {
    val shuffleMapRdd1 = new MyRDD(sc, 2, Nil, indeterminate = true)

    val shuffleDep1 = new ShuffleDependency(shuffleMapRdd1, new HashPartitioner(2))
    val shuffleId1 = shuffleDep1.shuffleId
    val shuffleMapRdd2 = new MyRDD(sc, 2, List(shuffleDep1), tracker = mapOutputTracker,
      indeterminate = true)

    val shuffleDep2 = new ShuffleDependency(shuffleMapRdd2, new HashPartitioner(2))
    val shuffleId2 = shuffleDep2.shuffleId
    val finalRdd = new MyRDD(sc, 2, List(shuffleDep2), tracker = mapOutputTracker)

    submit(finalRdd, Array(0, 1))

    // Finish the first shuffle map stage.
    completeShuffleMapStageSuccessfully(0, 0, 2)
    assert(mapOutputTracker.findMissingPartitions(shuffleId1) === Some(Seq.empty))

    (shuffleId1, shuffleId2)
  }

  test("SPARK-25341: abort stage while using old fetch protocol") {
    conf.set(config.SHUFFLE_USE_OLD_FETCH_PROTOCOL.key, "true")
    // Construct the scenario of indeterminate stage fetch failed.
    constructIndeterminateStageFetchFailed()
    // The job should fail because Spark can't rollback the shuffle map stage while
    // using old protocol.
    assert(failure != null && failure.getMessage.contains(
      "Spark can only do this while using the new shuffle block fetching protocol"))
  }

  test("SPARK-25341: retry all the succeeding stages when the map stage is indeterminate") {
    val (shuffleId1, shuffleId2) = constructIndeterminateStageFetchFailed()

    // Check status for all failedStages
    val failedStages = scheduler.failedStages.toSeq
    assert(failedStages.map(_.id) == Seq(1, 2))
    // Shuffle blocks of "hostC" is lost, rollback to do a fully-retry.
    assert(failedStages.collect {
      case stage: ShuffleMapStage if stage.shuffleDep.shuffleId == shuffleId2 => stage
    }.head.findMissingPartitions() == Seq(0, 1))
    // The result stage is still waiting for its 2 tasks to complete
    assert(failedStages.collect {
      case stage: ResultStage => stage
    }.head.findMissingPartitions() == Seq(0, 1))

    scheduler.resubmitFailedStages()

    // The first task of the `shuffleMapRdd2` failed with fetch failure
    runEvent(makeCompletionEvent(
      taskSets(3).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleId1, 0L, 0, 0, "ignored"),
      null))

    val newFailedStages = scheduler.failedStages.toSeq
    assert(newFailedStages.map(_.id) == Seq(0, 1))

    scheduler.resubmitFailedStages()

    // First shuffle map stage resubmitted and reran all tasks.
    assert(taskSets(4).stageId == 0)
    assert(taskSets(4).stageAttemptId == 1)
    assert(taskSets(4).tasks.length == 2)

    // Finish all stage.
    completeShuffleMapStageSuccessfully(0, 1, 2)
    assert(mapOutputTracker.findMissingPartitions(shuffleId1) === Some(Seq.empty))

    completeShuffleMapStageSuccessfully(1, 2, 2, Seq("hostC", "hostD"))
    assert(mapOutputTracker.findMissingPartitions(shuffleId2) === Some(Seq.empty))

    complete(taskSets(6), Seq((Success, 11), (Success, 12)))

    // Job successful ended.
    assert(results === Map(0 -> 11, 1 -> 12))
    results.clear()
    assertDataStructuresEmpty()
  }

  test("SPARK-54956: abort stage if ever executed while using old fetch protocol") {
    conf.set(config.SHUFFLE_USE_OLD_FETCH_PROTOCOL.key, "true")
    val shuffleMapRdd1 = new MyRDD(sc, 2, Nil)
    val shuffleDep1 = new ShuffleDependency(
      shuffleMapRdd1,
      new HashPartitioner(2),
      _checksumMismatchFullRetryEnabled = true)
    val shuffleMapRdd2 = new MyRDD(sc, 2, List(shuffleDep1), tracker = mapOutputTracker)
    val shuffleMapRdd3 = new MyRDD(sc, 2, List(shuffleDep1), tracker = mapOutputTracker)

    val shuffleDep2 = new ShuffleDependency(
      shuffleMapRdd2,
      new HashPartitioner(2),
      _checksumMismatchFullRetryEnabled = true)
    val shuffleDep3 = new ShuffleDependency(
      shuffleMapRdd3,
      new HashPartitioner(2),
      _checksumMismatchFullRetryEnabled = true)
    val finalRdd = new MyRDD(sc, 2, List(shuffleDep2, shuffleDep3), tracker = mapOutputTracker)

    submit(finalRdd, Array(0, 1))

    // Finish shuffle map stage 0 and 1
    completeShuffleMapStageSuccessfully(0, 0, 2, checksumVal = 100)
    assert(mapOutputTracker.findMissingPartitions(shuffleDep1.shuffleId) === Some(Seq.empty))
    completeShuffleMapStageSuccessfully(1, 0, 2, Seq("hostC", "hostD"), checksumVal = 200)
    assert(mapOutputTracker.findMissingPartitions(taskSet(1, 0).shuffleId.get) === Some(Seq.empty))

    // Fail a task in Stage 2 with fetch failure from Stage 0.
    runEvent(makeCompletionEvent(
      taskSet(2, 0).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleDep1.shuffleId, 0L, 0, 0, "ignored"),
      null))
    assert(scheduler.failedStages.map(_.id).toSeq == Seq(0, 2))
    scheduler.resubmitFailedStages()

    // Finish retry of stage 0 with different checksum values.
    completeShuffleMapStageSuccessfully(0, 1, 2, checksumVal = 101)

    // Expect failure
    assert(failure != null && failure.getMessage.contains(
      "Spark can only do this while using the new shuffle block fetching protocol"))
  }

  test("SPARK-54956: avoid redundant indeterminate stage rollback") {
    val shuffleMapRdd1 = new MyRDD(sc, 2, Nil, indeterminate = true)
    val shuffleDep1 = new ShuffleDependency(shuffleMapRdd1, new HashPartitioner(2))
    val shuffleId1 = shuffleDep1.shuffleId
    val shuffleMapRdd2 = new MyRDD(sc, 2, List(shuffleDep1), tracker = mapOutputTracker)
    val shuffleDep2 = new ShuffleDependency(shuffleMapRdd2, new HashPartitioner(2))
    val finalRdd = new MyRDD(sc, 2, List(shuffleDep2), tracker = mapOutputTracker)

    submit(finalRdd, Array(0, 1))

    // Finish the first shuffle map stage.
    completeShuffleMapStageSuccessfully(0, 0, 2)

    // Trigger failure in Stage 1 (attempt 0)
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleId1, 0L, 0, 0, "ignored"),
      null))
    assert(scheduler.failedStages.map(_.id).toSeq == Seq(0, 1))
    scheduler.resubmitFailedStages()

    // Verify shuffleMergeId is 1 (incremented once from 0).
    val stage0 = scheduler.stageIdToStage(0).asInstanceOf[ShuffleMapStage]
    assert(stage0.shuffleDep.shuffleMergeId == 1)
    val stage1 = scheduler.stageIdToStage(1).asInstanceOf[ShuffleMapStage]
    assert(stage1.shuffleDep.shuffleMergeId == 1)
  }

  test("SPARK-45182: Ignore task completion from old stage after retrying indeterminate stages") {
    val (shuffleId1, shuffleId2) = constructTwoIndeterminateStage()

    // shuffleMapStage0 -> shuffleId1 -> shuffleMapStage1 -> shuffleId2 -> resultStage
    val shuffleMapStage1 = scheduler.stageIdToStage(1).asInstanceOf[ShuffleMapStage]
    val resultStage = scheduler.stageIdToStage(2).asInstanceOf[ResultStage]

    // Shuffle map stage 0 is done
    assert(mapOutputTracker.findMissingPartitions(shuffleId1) == Some(Seq.empty))
    // Shuffle map stage 1 is still waiting for its 2 tasks to complete
    assert(mapOutputTracker.findMissingPartitions(shuffleId2) == Some(Seq(0, 1)))
    // The result stage is still waiting for its 2 tasks to complete
    assert(resultStage.findMissingPartitions() == Seq(0, 1))

    scheduler.resubmitFailedStages()

    // The first task of the shuffle map stage 1 fails with fetch failure
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleId1, 0L, 0, 0, "ignored"),
      null))

    // Both the stages should have been resubmitted
    val newFailedStages = scheduler.failedStages.toSeq
    assert(newFailedStages.map(_.id) == Seq(0, 1))

    scheduler.resubmitFailedStages()

    // Since shuffleId1 is indeterminate, all tasks of shuffle map stage 0 should be ran
    assert(taskSets(2).stageId == 0)
    assert(taskSets(2).stageAttemptId == 1)
    assert(taskSets(2).tasks.length == 2)

    // Complete the re-attempt of shuffle map stage 0
    completeShuffleMapStageSuccessfully(0, 1, 2)
    assert(mapOutputTracker.findMissingPartitions(shuffleId1) === Some(Seq.empty))

    // Since shuffleId2 is indeterminate, all tasks of shuffle map stage 1 should be ran
    assert(taskSets(3).stageId == 1)
    assert(taskSets(3).stageAttemptId == 1)
    assert(taskSets(3).tasks.length == 2)

    // The first task of the shuffle map stage 1 from 2nd attempt succeeds
    runEvent(makeCompletionEvent(
      taskSets(3).tasks(0),
      Success,
      makeMapStatus("hostB",
        2)))

    // The second task of the shuffle map stage 1 from 1st attempt succeeds
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(1),
      Success,
      makeMapStatus("hostC",
        2)))

    // Above task completion should not mark the partition 1 complete from 2nd attempt
    assert(!tasksMarkedAsCompleted.contains(taskSets(3).tasks(1)))

    // This task completion should get ignored and partition 1 should be missing
    // for shuffle map stage 1
    assert(mapOutputTracker.findMissingPartitions(shuffleId2) == Some(Seq(1)))

    // The second task of the shuffle map stage 1 from 2nd attempt succeeds
    runEvent(makeCompletionEvent(
      taskSets(3).tasks(1),
      Success,
      makeMapStatus("hostD",
        2)))

    // The shuffle map stage 1 should be done
    assert(mapOutputTracker.findMissingPartitions(shuffleId2) === Some(Seq.empty))

    // The shuffle map outputs for shuffleId1 should be from latest attempt of shuffle map stage 1
    assert(mapOutputTracker.getMapLocation(shuffleMapStage1.shuffleDep, 0, 2)
      === Seq("hostB", "hostD"))

    // Complete result stage
    complete(taskSets(4), Seq((Success, 11), (Success, 12)))

    // Job successfully ended
    assert(results === Map(0 -> 11, 1 -> 12))
    results.clear()
    assertDataStructuresEmpty()
  }

  test("SPARK-60548: abort stage if checksum mismatch detected in attempt 0 of a recreated " +
    "stage with succeeding result stage in completed jobs") {
    val executionId = 60548L
    val properties = new Properties()
    properties.setProperty(SparkContext.SQL_EXECUTION_ID_KEY, executionId.toString)
    try {
      val producerRdd = new MyRDD(sc, 2, Nil)
      val producerDep = new ShuffleDependency(
        producerRdd,
        new HashPartitioner(2),
        _checksumMismatchFullRetryEnabled = true,
        checksumMismatchQueryLevelRollbackEnabled = true)
      val firstResultRdd = new MyRDD(sc, 2, List(producerDep), tracker = mapOutputTracker)
      submit(firstResultRdd, Array(0, 1), properties = properties)
      completeShuffleMapStageSuccessfully(0, 0, 2, checksumVal = 100)
      completeNextResultStageWithSuccess(1, 0)
      assertDataStructuresEmpty()

      // Lose output before submitting the next job, so the recreated producer stage recomputes
      // the lost partition in its attempt 0 instead of being skipped.
      runEvent(ExecutorLost("hostA-exec", ExecutorExited(-100, false, "executor lost")))
      assert(mapOutputTracker.findMissingPartitions(producerDep.shuffleId) === Some(Seq(0)))
      val secondResultRdd = new MyRDD(sc, 2, List(producerDep), tracker = mapOutputTracker)
      submit(secondResultRdd, Array(0, 1), properties = properties)
      val recompute = taskSets(2)
      assert(recompute.stageId != 0)
      assert(recompute.stageAttemptId === 0)
      assert(recompute.tasks.map(_.partitionId).toSeq === Seq(0))
      completeShuffleMapStageSuccessfully(recompute.stageId, 0, 2, Seq("hostC"),
        checksumVal = 101)

      assert(failure != null && failure.getMessage.contains(
        "cannot rollback completed result stages"))
      assertDataStructuresEmpty()
    } finally {
      scheduler.cleanupQueryJobs(executionId)
    }
  }

  test("SPARK-60548: clean up shuffle data for the succeeding available shuffle map stages " +
    "in completed jobs if checksum mismatch detected in attempt 0 of a recreated stage") {
    val executionId = 60548L
    val properties = new Properties()
    properties.setProperty(SparkContext.SQL_EXECUTION_ID_KEY, executionId.toString)
    try {
      val producerRdd = new MyRDD(sc, 3, Nil)
      val producerDep = new ShuffleDependency(
        producerRdd,
        new HashPartitioner(2),
        _checksumMismatchFullRetryEnabled = true,
        checksumMismatchQueryLevelRollbackEnabled = true)
      val consumerRdd = new MyRDD(sc, 2, List(producerDep), tracker = mapOutputTracker)
      val consumerDep = new ShuffleDependency(consumerRdd, new HashPartitioner(2))
      submitMapStage(consumerDep, properties = properties)
      completeShuffleMapStageSuccessfully(0, 0, 2, Seq("hostA", "hostA", "hostB"),
        checksumVal = 100)
      completeShuffleMapStageSuccessfully(1, 0, 2, Seq("hostC", "hostD"), checksumVal = 200)
      assertDataStructuresEmpty()

      // Lose two of the three producer partitions, so attempt 0 of the recreated producer stage
      // detects two checksum mismatches, which must trigger only one rollback.
      runEvent(ExecutorLost("hostA-exec", ExecutorExited(-100, false, "executor lost")))
      assert(mapOutputTracker.findMissingPartitions(producerDep.shuffleId) === Some(Seq(0, 1)))
      val resultRdd = new MyRDD(sc, 2, List(producerDep), tracker = mapOutputTracker)
      submit(resultRdd, Array(0, 1), properties = properties)
      val recompute = taskSets(2)
      assert(recompute.stageId != 0)
      assert(recompute.stageAttemptId === 0)
      assert(recompute.tasks.map(_.partitionId).toSeq === Seq(0, 1))
      completeShuffleMapStageSuccessfully(recompute.stageId, 0, 2, Seq("hostE", "hostF"),
        checksumVal = 101)

      // The output of the completed consumer stage is cleaned up once, and the result stage
      // which has not started yet reads the recomputed data.
      assert(failure === null)
      assert(mapOutputTracker.getNumAvailableOutputs(consumerDep.shuffleId) === 0)
      verify(mapOutputTracker, times(1)).unregisterAllMapAndMergeOutput(consumerDep.shuffleId)
      completeAndCheckAnswer(taskSets(3), Seq((Success, 11), (Success, 12)),
        Map(0 -> 11, 1 -> 12))

      // A new job depending on the consumer shuffle reruns all of its tasks.
      submitMapStage(consumerDep, properties = properties)
      val consumerRetry = taskSets(4)
      assert(consumerRetry.shuffleId.contains(consumerDep.shuffleId))
      assert(consumerRetry.tasks.map(_.partitionId).toSeq === Seq(0, 1))
      completeShuffleMapStageSuccessfully(consumerRetry.stageId, consumerRetry.stageAttemptId,
        2, checksumVal = 200)
      assertDataStructuresEmpty()
    } finally {
      scheduler.cleanupQueryJobs(executionId)
    }
  }

  test("SPARK-60548: abort stage if a late task of a failed attempt 0 replaces the map " +
    "output with a different checksum") {
    val parentRdd = new MyRDD(sc, 2, Nil)
    val parentDep = new ShuffleDependency(parentRdd, new HashPartitioner(2))
    val producerRdd = new MyRDD(sc, 2, List(parentDep), tracker = mapOutputTracker)
    val producerDep = new ShuffleDependency(
      producerRdd,
      new HashPartitioner(2),
      _checksumMismatchFullRetryEnabled = true,
      checksumMismatchQueryLevelRollbackEnabled = false)
    val resultRdd = new MyRDD(sc, 2, List(producerDep), tracker = mapOutputTracker)
    submit(resultRdd, Array(0, 1))
    completeShuffleMapStageSuccessfully(0, 0, 2, Seq("hostA", "hostB"))

    // Attempt 0 of the producer stage fails while its task for partition 1 keeps running.
    val producerAttempt0 = taskSet(1, 0)
    assert(producerAttempt0.shuffleId.contains(producerDep.shuffleId))
    runEvent(makeCompletionEvent(
      producerAttempt0.tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), parentDep.shuffleId, 0L, 0, 0, "ignored"),
      null))
    scheduler.resubmitFailedStages()
    completeShuffleMapStageSuccessfully(0, 1, 2, Seq("hostC"))
    val producerAttempt1 = taskSet(1, 1)
    assert(producerAttempt1.tasks.map(_.partitionId).toSeq === Seq(0, 1))
    completeShuffleMapStageSuccessfully(1, 1, 2, Seq("hostC", "hostD"), checksumVal = 100)
    val resultAttempt = taskSet(2, 0)
    runEvent(makeCompletionEvent(resultAttempt.tasks(0), Success, 42))

    // The late task finishes after attempt 1 recomputed partition 1 and the result stage
    // finished partition 0, replacing the output of partition 1 with different data.
    runEvent(makeCompletionEvent(
      producerAttempt0.tasks(1), Success, makeMapStatus("hostB", 2, checksumVal = 101)))

    assert(failure != null && failure.getMessage.contains("cannot rollback the ResultStage"))
    assertDataStructuresEmpty()
  }

  test("SPARK-55064: abort stage if checksum mismatch detected with succeeding " +
    "result stage in completed jobs") {
    val executionId = 55064L
    val properties = new Properties()
    properties.setProperty(SparkContext.SQL_EXECUTION_ID_KEY, executionId.toString)
    try {
      val shuffleMapRdd1 = new MyRDD(sc, 2, Nil)
      val shuffleDep1 = new ShuffleDependency(
        shuffleMapRdd1,
        new HashPartitioner(2),
        _checksumMismatchFullRetryEnabled = true,
        checksumMismatchQueryLevelRollbackEnabled = true)
      val shuffleId1 = shuffleDep1.shuffleId

      // Submit and complete the 1st job depending on shuffleDep1
      val finalRdd1 = new MyRDD(sc, 2, List(shuffleDep1), tracker = mapOutputTracker)
      submit(finalRdd1, Array(0, 1), properties = properties)
      // Finish the first shuffle map stage.
      completeShuffleMapStageSuccessfully(
        0, 0, 2, Seq("hostA", "hostB"), checksumVal = 100)
      assert(mapOutputTracker.findMissingPartitions(shuffleId1) === Some(Seq.empty))
      // Finish the result stage.
      completeNextResultStageWithSuccess(1, 0)
      assertDataStructuresEmpty()

      // Submit the 2nd job depending on shuffleDep1, and fail it by checksum mismatch
      val finalRdd2 = new MyRDD(sc, 2, List(shuffleDep1), tracker = mapOutputTracker)
      submit(finalRdd2, Array(0, 1), properties = properties)
      // The first task failed with FetchFailed.
      runEvent(makeCompletionEvent(
        taskSets(2).tasks(0),
        FetchFailed(makeBlockManagerId("hostA"), shuffleId1, 0L, 0, 0, "ignored"),
        null))

      // Check status for all failedStages.
      val failedStages = scheduler.failedStages.toSeq
      assert(failedStages.map(_.id) == Seq(2, 3))
      scheduler.resubmitFailedStages()

      // Complete the re-attempt of shuffle map stage 2(shuffleId1) with a different checksum.
      completeShuffleMapStageSuccessfully(2, 1, 2, checksumVal = 101)
      assert(failure != null && failure.getMessage.contains(
        "cannot rollback completed result stages"))
    } finally {
      scheduler.cleanupQueryJobs(executionId)
    }
  }

  test("SPARK-55064: clean up shuffle data for the succeeding available shuffle map stages " +
    "in completed jobs if checksum mismatch detected") {
    val executionId = 55064L
    val properties = new Properties()
    properties.setProperty(SparkContext.SQL_EXECUTION_ID_KEY, executionId.toString)
    try {
      val shuffleMapRdd1 = new MyRDD(sc, 2, Nil)
      val shuffleDep1 = new ShuffleDependency(
        shuffleMapRdd1,
        new HashPartitioner(2),
        _checksumMismatchFullRetryEnabled = true,
        checksumMismatchQueryLevelRollbackEnabled = true)
      val shuffleId1 = shuffleDep1.shuffleId

      // Submit and complete the 1st shuffle map stage job depending on shuffleDep2
      val shuffleMapRdd2 = new MyRDD(
        sc, 2, List(shuffleDep1), tracker = mapOutputTracker)
      val shuffleDep2 = new ShuffleDependency(
        shuffleMapRdd2,
        new HashPartitioner(2),
        _checksumMismatchFullRetryEnabled = true,
        checksumMismatchQueryLevelRollbackEnabled = true)
      val shuffleId2 = shuffleDep2.shuffleId
      val mapStageJobId = submitMapStage(shuffleDep2)
      scheduler.activeQueryToJobs
        .computeIfAbsent(executionId, _ => java.util.concurrent.ConcurrentHashMap.newKeySet())
        .add(scheduler.jobIdToActiveJob(mapStageJobId))
      scheduler.jobIdToQueryExecutionId.put(mapStageJobId, executionId)

      // Finish the stages.
      completeShuffleMapStageSuccessfully(
        0, 0, 2, Seq("hostA", "hostB"), checksumVal = 100)
      completeShuffleMapStageSuccessfully(
        1, 0, 2, Seq("hostB", "hostC"), checksumVal = 200)

      assert(mapOutputTracker.findMissingPartitions(shuffleId1) === Some(Seq.empty))
      assert(mapOutputTracker.findMissingPartitions(shuffleId2) === Some(Seq.empty))

      // Submit the 2nd job depending on shuffleDep1, and fail it by checksum mismatch
      val finalRdd1 = new MyRDD(sc, 2, List(shuffleDep1), tracker = mapOutputTracker)
      submit(finalRdd1, Array(0, 1), properties = properties)
      // The first task failed with FetchFailed.
      val resultTaskSet = taskSets.last
      runEvent(makeCompletionEvent(
        resultTaskSet.tasks(0),
        FetchFailed(makeBlockManagerId("hostA"), shuffleId1, 0L, 0, 0, "ignored"),
        null))

      // Check status for all failedStages.
      val failedStages = scheduler.failedStages.toSeq
      assert(failedStages.exists {
        case stage: ShuffleMapStage => stage.shuffleDep.shuffleId == shuffleId1
        case _ => false
      })
      assert(failedStages.exists(_.isInstanceOf[ResultStage]))
      scheduler.resubmitFailedStages()

      assert(mapOutputTracker.getNumAvailableOutputs(shuffleId2) === 2)
      // Complete the re-attempt of shuffle map stage (shuffleId1) with a different checksum.
      val retryShuffleTaskSet = taskSets.last
      assert(retryShuffleTaskSet.shuffleId.contains(shuffleId1))
      completeShuffleMapStageSuccessfully(
        retryShuffleTaskSet.stageId,
        retryShuffleTaskSet.stageAttemptId,
        2,
        checksumVal = 101)
      // Output of shuffleId2 should be cleaned up and job on finalRdd1 will be resubmitted.
      assert(mapOutputTracker.getNumAvailableOutputs(shuffleId2) === 0)
      val expectedResults = Seq((Success, 11), (Success, 12))
      val expectedResultsMap: Map[Int, Any] = Map(0 -> 11, 1 -> 12)
      completeAndCheckAnswer(taskSets.last, expectedResults, expectedResultsMap)

      // Retry all tasks of shuffleId2 for the new jobs
      val finalRdd2 = new MyRDD(sc, 2, List(shuffleDep2), tracker = mapOutputTracker)
      submit(finalRdd2, Array(0, 1), properties = properties)
      val shuffleRetryTaskSet = taskSets.last
      assert(shuffleRetryTaskSet.shuffleId.contains(shuffleId2))
      completeShuffleMapStageSuccessfully(
        shuffleRetryTaskSet.stageId,
        shuffleRetryTaskSet.stageAttemptId,
        2,
        checksumVal = 200)
      completeAndCheckAnswer(taskSets.last, expectedResults, expectedResultsMap)
    } finally {
      scheduler.cleanupQueryJobs(executionId)
    }
  }

  test("SPARK-55064: clean up shuffle data for the succeeding available shuffle map stages " +
    "in active jobs if checksum mismatch detected") {
    val shuffleMapRdd1 = new MyRDD(sc, 2, Nil)
    val shuffleDep1 = new ShuffleDependency(
      shuffleMapRdd1,
      new HashPartitioner(2),
      _checksumMismatchFullRetryEnabled = true,
      checksumMismatchQueryLevelRollbackEnabled = true)
    val shuffleId1 = shuffleDep1.shuffleId

    val shuffleMapRdd2 = new MyRDD(
      sc, 2, List(shuffleDep1), tracker = mapOutputTracker)
    val shuffleMapRdd3 = new MyRDD(
      sc, 2, List(shuffleDep1), tracker = mapOutputTracker)

    val shuffleDep2 = new ShuffleDependency(
      shuffleMapRdd2,
      new HashPartitioner(2),
      _checksumMismatchFullRetryEnabled = true,
      checksumMismatchQueryLevelRollbackEnabled = true)
    val shuffleDep3 = new ShuffleDependency(
      shuffleMapRdd3,
      new HashPartitioner(2),
      _checksumMismatchFullRetryEnabled = true,
      checksumMismatchQueryLevelRollbackEnabled = true)

    val finalRdd = new MyRDD(sc, 2, List(shuffleDep2, shuffleDep3), tracker = mapOutputTracker)
    submit(finalRdd, Array(0, 1))

    // Finish shuffle map stage 0 and 1.
    completeShuffleMapStageSuccessfully(
      0, 0, 2, Seq("hostA", "hostB"), checksumVal = 100)
    completeShuffleMapStageSuccessfully(
      1, 0, 2, Seq("hostB", "hostC"), checksumVal = 200)
    assert(mapOutputTracker.findMissingPartitions(shuffleId1) === Some(Seq.empty))
    val shuffleId2 = taskSets(1).shuffleId.get
    assert(mapOutputTracker.findMissingPartitions(shuffleId2) === Some(Seq.empty))

    val shuffleId3 = taskSets(2).shuffleId.get
    // The first task of shuffle map stage 2 failed with FetchFailed.
    runEvent(makeCompletionEvent(
      taskSets(2).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleId1, 0L, 0, 0, "ignored"),
      null))

    // Check status for all failedStages.
    val failedStages = scheduler.failedStages.toSeq
    assert(failedStages.map(_.id) == Seq(0, 2))
    scheduler.resubmitFailedStages()

    assert(mapOutputTracker.getNumAvailableOutputs(shuffleId2) === 2)
    // Complete the re-attempt of shuffle map stage 0(shuffleId1) with a different checksum.
    checkAndCompleteRetryStage(3, 0, shuffleId1, 1, checksumVal = 101)
    // Output of shuffleId2 should be cleaned up and will be resubmitted.
    assert(mapOutputTracker.getNumAvailableOutputs(shuffleId2) === 0)
    checkAndCompleteRetryStage(4, 2, shuffleId3, 2, checksumVal = 300)
    checkAndCompleteRetryStage(5, 1, shuffleId2, 2, checksumVal = 200)
    completeAndCheckAnswer(taskSets(6), Seq((Success, 11), (Success, 12)), Map(0 -> 11, 1 -> 12))
  }

  test("SPARK-55064: cancel and resubmit running succeeding shuffle map stages " +
    "if checksum mismatch detected") {
    val shuffleMapRdd1 = new MyRDD(sc, 2, Nil)
    val shuffleDep1 = new ShuffleDependency(
      shuffleMapRdd1,
      new HashPartitioner(2),
      _checksumMismatchFullRetryEnabled = true,
      checksumMismatchQueryLevelRollbackEnabled = true)
    val shuffleId1 = shuffleDep1.shuffleId

    val shuffleMapRdd2 = new MyRDD(
      sc, 2, List(shuffleDep1), tracker = mapOutputTracker)
    val shuffleMapRdd3 = new MyRDD(
      sc, 2, List(shuffleDep1), tracker = mapOutputTracker)

    val shuffleDep2 = new ShuffleDependency(
      shuffleMapRdd2,
      new HashPartitioner(2),
      _checksumMismatchFullRetryEnabled = true,
      checksumMismatchQueryLevelRollbackEnabled = true)
    val shuffleDep3 = new ShuffleDependency(
      shuffleMapRdd3,
      new HashPartitioner(2),
      _checksumMismatchFullRetryEnabled = true,
      checksumMismatchQueryLevelRollbackEnabled = true)

    val finalRdd = new MyRDD(sc, 2, List(shuffleDep2, shuffleDep3), tracker = mapOutputTracker)
    submit(finalRdd, Array(0, 1))

    // Finish shuffle map stage 0
    completeShuffleMapStageSuccessfully(
      0, 0, 2, Seq("hostA", "hostB"), checksumVal = 100)
    assert(mapOutputTracker.findMissingPartitions(shuffleId1) === Some(Seq.empty))

    val shuffleId2 = taskSets(1).shuffleId.get
    val shuffleId3 = taskSets(2).shuffleId.get

    // The first task of shuffle map stage 2 failed with FetchFailed.
    runEvent(makeCompletionEvent(
      taskSets(2).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleId1, 0L, 0, 0, "ignored"),
      null))

    // Check status for all failedStages.
    val failedStages = scheduler.failedStages.toSeq
    assert(failedStages.map(_.id) == Seq(0, 2))
    scheduler.resubmitFailedStages()

    // Complete the re-attempt of shuffle map stage 0(shuffleId1) with a different checksum.
    checkAndCompleteRetryStage(3, 0, shuffleId1, 1, checksumVal = 101)
    // Shuffle map stage 1 should be cancelled and resubmitted.
    assert(scheduler.failedStages.map(_.id).toSeq == Seq(1))
    scheduler.resubmitFailedStages()

    checkAndCompleteRetryStage(4, 2, shuffleId3, 2, checksumVal = 200)
    checkAndCompleteRetryStage(5, 1, shuffleId2, 2, checksumVal = 300)
    completeAndCheckAnswer(taskSets(6), Seq((Success, 11), (Success, 12)), Map(0 -> 11, 1 -> 12))
  }

  test("SPARK-55064: abort stage if checksum mismatch detected with succeeding " +
    "running result stage in active jobs") {
    val executionId = 55064L
    val properties = new Properties()
    properties.setProperty(SparkContext.SQL_EXECUTION_ID_KEY, executionId.toString)
    try {
      val shuffleMapRdd1 = new MyRDD(sc, 2, Nil)
      val shuffleDep1 = new ShuffleDependency(
        shuffleMapRdd1,
        new HashPartitioner(2),
        _checksumMismatchFullRetryEnabled = true,
        checksumMismatchQueryLevelRollbackEnabled = true)
      val shuffleId1 = shuffleDep1.shuffleId

      // Submit 2 jobs depending on shuffleDep1
      val finalRdd1 = new MyRDD(
        sc, 2, List(shuffleDep1), tracker = mapOutputTracker)
      submit(finalRdd1, Array(0, 1), properties = properties)
      val finalRdd2 = new MyRDD(sc, 2, List(shuffleDep1), tracker = mapOutputTracker)
      submit(finalRdd2, Array(0, 1), properties = properties)

      // Finish the stages.
      completeShuffleMapStageSuccessfully(
        0, 0, 2, Seq("hostA", "hostB"), checksumVal = 100)
      assert(mapOutputTracker.findMissingPartitions(shuffleId1) === Some(Seq.empty))

      // The first task of result stage 2 failed with FetchFailed.
      runEvent(makeCompletionEvent(
        taskSets(2).tasks(0),
        FetchFailed(makeBlockManagerId("hostA"), shuffleId1, 0L, 0, 0, "ignored"),
        null))

      // Check status for all failedStages.
      val failedStages = scheduler.failedStages.toSeq
      assert(failedStages.map(_.id) == Seq(0, 2))
      scheduler.resubmitFailedStages()

      // Complete the re-attempt of shuffle map stage 0(shuffleId1) with a different checksum.
      completeShuffleMapStageSuccessfully(0, 1, 2, checksumVal = 101)
      assert(failure != null && failure.getMessage.contains(
        "cannot rollback a running result stage"))
    } finally {
      scheduler.cleanupQueryJobs(executionId)
    }
  }

  private def checkAndCompleteRetryStage(
      taskSetIndex: Int,
      stageId: Int,
      shuffleId: Int,
      numTasks: Int = 2,
      checksumVal: Long = 0,
      stageAttemptId: Int = 1): Unit = {
    assert(taskSets(taskSetIndex).stageId == stageId)
    assert(taskSets(taskSetIndex).stageAttemptId == stageAttemptId)
    assert(taskSets(taskSetIndex).shuffleId.contains(shuffleId))
    assert(taskSets(taskSetIndex).tasks.length == numTasks)
    completeShuffleMapStageSuccessfully(stageId, stageAttemptId, 2, checksumVal = checksumVal)
    assert(mapOutputTracker.findMissingPartitions(shuffleId) === Some(Seq.empty))
  }

  test("SPARK-25341: continuous indeterminate stage roll back") {
    // shuffleMapRdd1/2/3 are all indeterminate.
    val shuffleMapRdd1 = new MyRDD(sc, 2, Nil, indeterminate = true)
    val shuffleDep1 = new ShuffleDependency(shuffleMapRdd1, new HashPartitioner(2))
    val shuffleId1 = shuffleDep1.shuffleId

    val shuffleMapRdd2 = new MyRDD(
      sc, 2, List(shuffleDep1), tracker = mapOutputTracker, indeterminate = true)
    val shuffleDep2 = new ShuffleDependency(shuffleMapRdd2, new HashPartitioner(2))
    val shuffleId2 = shuffleDep2.shuffleId

    val shuffleMapRdd3 = new MyRDD(
      sc, 2, List(shuffleDep2), tracker = mapOutputTracker, indeterminate = true)
    val shuffleDep3 = new ShuffleDependency(shuffleMapRdd3, new HashPartitioner(2))
    val shuffleId3 = shuffleDep3.shuffleId
    val finalRdd = new MyRDD(sc, 2, List(shuffleDep3), tracker = mapOutputTracker)

    submit(finalRdd, Array(0, 1), properties = new Properties())

    // Finish the first shuffle map stages, with shuffle data on hostA and hostB.
    completeShuffleMapStageSuccessfully(0, 0, 2)
    assert(mapOutputTracker.findMissingPartitions(shuffleId1) === Some(Seq.empty))

    // Finish the second shuffle map stages, with shuffle data on hostB and hostD.
    completeShuffleMapStageSuccessfully(1, 0, 2, Seq("hostB", "hostD"))
    assert(mapOutputTracker.findMissingPartitions(shuffleId2) === Some(Seq.empty))

    // Executor lost on hostB, both of stage 0 and 1 should be rerun - as part of re-computation
    // of stage 2, as we have output on hostB for both stage 0 and stage 1 (see
    // completeShuffleMapStageSuccessfully).
    runEvent(makeCompletionEvent(
      taskSets(2).tasks(0),
      FetchFailed(makeBlockManagerId("hostB"), shuffleId2, 0L, 0, 0, "ignored"),
      null))
    mapOutputTracker.removeOutputsOnHost("hostB")

    assert(scheduler.failedStages.toSeq.map(_.id) == Seq(1, 2))
    scheduler.resubmitFailedStages()

    // Check all indeterminate stage roll back.
    checkAndCompleteRetryStage(3, 0, shuffleId1)
    checkAndCompleteRetryStage(4, 1, shuffleId2)
    checkAndCompleteRetryStage(5, 2, shuffleId3)

    // Result stage success, all job ended.
    complete(taskSets(6), Seq((Success, 11), (Success, 12)))
    assert(results === Map(0 -> 11, 1 -> 12))
    results.clear()
    assertDataStructuresEmpty()
  }

  // Construct the scenario of stages with checksum mismatches and FetchFailed.
  private def constructChecksumMismatchStageFetchFailed(): (Int, Int) = {
    val shuffleMapRdd1 = new MyRDD(sc, 2, Nil)

    val shuffleDep1 = new ShuffleDependency(
      shuffleMapRdd1,
      new HashPartitioner(2),
      _checksumMismatchFullRetryEnabled = true
    )
    val shuffleId1 = shuffleDep1.shuffleId
    val shuffleMapRdd2 = new MyRDD(sc, 2, List(shuffleDep1), tracker = mapOutputTracker)

    val shuffleDep2 = new ShuffleDependency(
      shuffleMapRdd2,
      new HashPartitioner(2),
      _checksumMismatchFullRetryEnabled = true
    )
    val shuffleId2 = shuffleDep2.shuffleId
    val finalRdd = new MyRDD(sc, 2, List(shuffleDep2), tracker = mapOutputTracker)

    submit(finalRdd, Array(0, 1))

    // Finish the first shuffle map stage.
    completeShuffleMapStageSuccessfully(
      0, 0, 2, Seq("hostA", "hostB"), checksumVal = 100)
    assert(mapOutputTracker.findMissingPartitions(shuffleId1) === Some(Seq.empty))

    // The first task of the second shuffle map stage failed with FetchFailed.
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleId1, 0L, 0, 0, "ignored"),
      null))

    // Finish the second task of the second shuffle map stage.
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(1), Success, makeMapStatus("hostB", 2),
      Seq.empty, Array.empty, createFakeTaskInfoWithId(1)))

    (shuffleId1, shuffleId2)
  }

  // Construct the scenario of stages with checksum mismatches and FetchFailed.
  // This function assumes that the input `mapRdd` has a single stage with 2 partitions.
  private def constructChecksumMismatchStageFetchFailed(mapRdd: MyRDD): Unit = {
    val shuffleDep = new ShuffleDependency(
      mapRdd,
      new HashPartitioner(2),
      _checksumMismatchFullRetryEnabled = true
    )
    val shuffleId = shuffleDep.shuffleId
    val finalRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)

    submit(finalRdd, Array(0, 1))

    completeShuffleMapStageSuccessfully(
      0, 0, numShufflePartitions = 2, Seq("hostA", "hostB"), checksumVal = 100)
    assert(mapOutputTracker.findMissingPartitions(shuffleId) === Some(Seq.empty))

    // Fail the first task of the result stage with FetchFailed.
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleId, 0L, 0, 0, "ignored"),
      null))

    // Finish the second task of the result stage.
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(1), Success, 42,
      Seq.empty, Array.empty, createFakeTaskInfoWithId(0)))

    // Check status for all failedStages.
    val failedStages = scheduler.failedStages.toSeq
    // Shuffle blocks of "hostA" is lost, so first task of the shuffle map stage and
    // result stage needs to retry.
    assert(failedStages.map(_.id) == Seq(0, 1))
    assert(failedStages.forall(_.findMissingPartitions() == Seq(0)))

    scheduler.resubmitFailedStages()

    // First shuffle map stage reran failed tasks with a different checksum.
    completeShuffleMapStageSuccessfully(0, 1, 2, checksumVal = 101)
  }

  private def assertChecksumMismatchResultStageFailToRollback(mapRdd: MyRDD): Unit = {
    constructChecksumMismatchStageFetchFailed(mapRdd)

    // The job should fail because Spark can't rollback the result stage.
    assert(failure != null && failure.getMessage.contains("Spark cannot rollback"))
  }

  private def assertChecksumMismatchResultStageNotRolledBack(mapRdd: MyRDD): Unit = {
    constructChecksumMismatchStageFetchFailed(mapRdd)

    assert(failure == null, "job should not fail")
    // Result stage success, all job ended.
    complete(taskSets(3), Seq((Success, 41)))
    assert(results === Map(0 -> 41, 1 -> 42))
    results.clear()
    assertDataStructuresEmpty()
  }

  test("SPARK-53575: abort stage while using old fetch protocol") {
    conf.set(config.SHUFFLE_USE_OLD_FETCH_PROTOCOL.key, "true")
    constructChecksumMismatchStageFetchFailed()

    scheduler.resubmitFailedStages()
    completeShuffleMapStageSuccessfully(0, 1, 2, checksumVal = 101)

    // The job should fail because Spark can't rollback the shuffle map stage while
    // using old protocol.
    assert(failure != null && failure.getMessage.contains(
      "Spark can only do this while using the new shuffle block fetching protocol"))
  }

  test("SPARK-53575: retry all the succeeding stages when the map stage has checksum mismatches") {
    val (shuffleId1, shuffleId2) =
      constructChecksumMismatchStageFetchFailed()

    // Check status for all failedStages.
    val failedStages = scheduler.failedStages.toSeq
    // Shuffle blocks of "hostA" is lost, so first task of the `shuffleMapRdd1` and
    // `shuffleMapRdd2` needs to retry.
    assert(failedStages.map(_.id) == Seq(0, 1))
    assert(failedStages.forall(_.findMissingPartitions() == Seq(0)))

    scheduler.resubmitFailedStages()

    // First shuffle map stage reran failed tasks with a different checksum.
    checkAndCompleteRetryStage(2, 0, shuffleId1, numTasks = 1, checksumVal = 101)

    // Second shuffle map stage reran all tasks.
    checkAndCompleteRetryStage(3, 1, shuffleId2, numTasks = 2)

    complete(taskSets(4), Seq((Success, 11), (Success, 12)))

    // Job successful ended.
    assert(results === Map(0 -> 11, 1 -> 12))
    results.clear()
    assertDataStructuresEmpty()
  }

  test("SPARK-62353: migration does not restore map outputs removed by a checksum mismatch " +
      "rollback") {
    val shuffleMapRdd1 = new MyRDD(sc, 2, Nil)
    val shuffleDep1 = new ShuffleDependency(
      shuffleMapRdd1, new HashPartitioner(2), _checksumMismatchFullRetryEnabled = true)
    val shuffleId1 = shuffleDep1.shuffleId
    val shuffleMapRdd2 = new MyRDD(sc, 2, List(shuffleDep1), tracker = mapOutputTracker)
    val shuffleDep2 = new ShuffleDependency(
      shuffleMapRdd2, new HashPartitioner(2), _checksumMismatchFullRetryEnabled = true)
    val shuffleId2 = shuffleDep2.shuffleId
    val finalRdd = new MyRDD(sc, 2, List(shuffleDep2), tracker = mapOutputTracker)
    submit(finalRdd, Array(0, 1))

    completeShuffleMapStageSuccessfully(0, 0, 2, Seq("hostA", "hostA"), checksumVal = 100)
    // The second stage's first task fails to fetch from hostA, losing both of its inputs there.
    // The failed attempt's other task then registers its output on hostB.
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleId1, 0L, 0, 0, "ignored"),
      null))
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(1), Success, makeMapStatus("hostB", 2, mapTaskId = 7),
      Seq.empty, Array.empty, createFakeTaskInfoWithId(1)))
    scheduler.resubmitFailedStages()

    // The first rerun task reports a different checksum, which rolls back the second stage.
    runEvent(makeCompletionEvent(
      taskSets(2).tasks(0), Success, makeMapStatus("hostC", 2, checksumVal = 101)))
    assert(mapOutputTracker.getNumAvailableOutputs(shuffleId2) == 0)

    // Graceful decommission of hostB finishes migrating the rolled-back output.
    mapOutputTracker.updateMapOutput(shuffleId2, 7L, makeBlockManagerId("hostD"))
    assert(mapOutputTracker.getNumAvailableOutputs(shuffleId2) == 0)

    runEvent(makeCompletionEvent(
      taskSets(2).tasks(1), Success, makeMapStatus("hostC", 2, checksumVal = 100)))
    // The second stage reruns every partition instead of reusing the migrated old output.
    checkAndCompleteRetryStage(3, 1, shuffleId2, numTasks = 2)

    complete(taskSets(4), Seq((Success, 11), (Success, 12)))
    assert(results === Map(0 -> 11, 1 -> 12))
    results.clear()
    assertDataStructuresEmpty()
  }

  test("SPARK-53575: continuous checksum mismatch stage roll back") {
    // shuffleMapRdd1/2 have checksum mismatches, and shuffleMapRdd2/3 requires full stage retries.
    val shuffleMapRdd1 = new MyRDD(sc, 2, Nil)
    val shuffleDep1 = new ShuffleDependency(
      shuffleMapRdd1,
      new HashPartitioner(2),
      _checksumMismatchFullRetryEnabled = true
    )
    val shuffleId1 = shuffleDep1.shuffleId

    val shuffleMapRdd2 = new MyRDD(
      sc, 2, List(shuffleDep1), tracker = mapOutputTracker)
    val shuffleDep2 = new ShuffleDependency(
      shuffleMapRdd2,
      new HashPartitioner(2),
      _checksumMismatchFullRetryEnabled = true
    )
    val shuffleId2 = shuffleDep2.shuffleId

    val shuffleMapRdd3 = new MyRDD(
      sc, 2, List(shuffleDep2), tracker = mapOutputTracker)
    val shuffleDep3 = new ShuffleDependency(
      shuffleMapRdd3,
      new HashPartitioner(2),
      _checksumMismatchFullRetryEnabled = true
    )
    val shuffleId3 = shuffleDep3.shuffleId
    val finalRdd = new MyRDD(sc, 2, List(shuffleDep3), tracker = mapOutputTracker)

    submit(finalRdd, Array(0, 1), properties = new Properties())

    // Finish the first 2 shuffle map stages.
    completeShuffleMapStageSuccessfully(0, 0, 2, Seq("hostA", "hostB"), checksumVal = 100)
    assert(mapOutputTracker.findMissingPartitions(shuffleId1) === Some(Seq.empty))
    completeShuffleMapStageSuccessfully(1, 0, 2, Seq("hostA", "hostB"), checksumVal = 200)
    assert(mapOutputTracker.findMissingPartitions(shuffleId2) === Some(Seq.empty))

    // Fail the first task of the third shuffle map stage with FetchFailed.
    runEvent(makeCompletionEvent(
      taskSets(2).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleId2, 0L, 0, 0, "ignored"),
      null))

    // Finish the second task of the third shuffle map stage.
    runEvent(makeCompletionEvent(
      taskSets(2).tasks(1), Success, makeMapStatus("hostB", 2),
      Seq.empty, Array.empty, createFakeTaskInfoWithId(1)))
    mapOutputTracker.removeOutputsOnHost("hostA")

    // Check status for all failedStages.
    val failedStages = scheduler.failedStages.toSeq
    // Shuffle blocks of "hostA" is lost, so first task of the `shuffleMapRdd2` and
    // `shuffleMapRdd3` needs to retry.
    assert(failedStages.map(_.id) == Seq(1, 2))
    assert(failedStages.forall(_.findMissingPartitions() == Seq(0)))

    scheduler.resubmitFailedStages()

    // First shuffle map stage reran failed tasks with a different checksum.
    checkAndCompleteRetryStage(3, 0, shuffleId1, numTasks = 1, checksumVal = 101)
    // Second and third shuffle map stages reran all tasks with a different checksum.
    checkAndCompleteRetryStage(4, 1, shuffleId2, numTasks = 2, checksumVal = 201)
    checkAndCompleteRetryStage(5, 2, shuffleId3, numTasks = 2, checksumVal = 301)
    // Result stage success, all job ended.
    complete(taskSets(6), Seq((Success, 11), (Success, 12)))
    assert(results === Map(0 -> 11, 1 -> 12))
    results.clear()
    assertDataStructuresEmpty()
  }

  test("SPARK-53575: cannot rollback a result stage") {
    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    assertChecksumMismatchResultStageFailToRollback(shuffleMapRdd)
  }

  test("SPARK-53575: local checkpoint fail to rollback (checkpointed before)") {
    val shuffleMapRdd = new MyCheckpointRDD(sc, 2, Nil)
    shuffleMapRdd.localCheckpoint()
    shuffleMapRdd.doCheckpoint()
    assertChecksumMismatchResultStageFailToRollback(shuffleMapRdd)
  }

  test("SPARK-53575: local checkpoint fail to rollback (checkpointing now)") {
    val shuffleMapRdd = new MyCheckpointRDD(sc, 2, Nil)
    shuffleMapRdd.localCheckpoint()
    assertChecksumMismatchResultStageFailToRollback(shuffleMapRdd)
  }

  test("SPARK-53575: reliable checkpoint can avoid rollback (checkpointed before)") {
    withTempDir { dir =>
      sc.setCheckpointDir(dir.getCanonicalPath)
      val shuffleMapRdd = new MyCheckpointRDD(sc, 2, Nil)
      shuffleMapRdd.checkpoint()
      shuffleMapRdd.doCheckpoint()
      assertChecksumMismatchResultStageNotRolledBack(shuffleMapRdd)
    }
  }

  test("SPARK-53575: reliable checkpoint fail to rollback (checkpointing now)") {
    withTempDir { dir =>
      sc.setCheckpointDir(dir.getCanonicalPath)
      val shuffleMapRdd = new MyCheckpointRDD(sc, 2, Nil)
      shuffleMapRdd.checkpoint()
      assertChecksumMismatchResultStageFailToRollback(shuffleMapRdd)
    }
  }

  test("SPARK-29042: Sampled RDD with unordered input should be indeterminate") {
    val shuffleMapRdd1 = new MyRDD(sc, 2, Nil, indeterminate = false)

    val shuffleDep1 = new ShuffleDependency(shuffleMapRdd1, new HashPartitioner(2))
    val shuffleMapRdd2 = new MyRDD(sc, 2, List(shuffleDep1), tracker = mapOutputTracker)

    assert(shuffleMapRdd2.outputDeterministicLevel == DeterministicLevel.UNORDERED)

    val sampledRdd = shuffleMapRdd2.sample(true, 0.3, 1000L)
    assert(sampledRdd.outputDeterministicLevel == DeterministicLevel.INDETERMINATE)
  }

  private def assertResultStageFailToRollback(mapRdd: MyRDD): Unit = {
    val shuffleDep = new ShuffleDependency(mapRdd, new HashPartitioner(2))
    val shuffleId = shuffleDep.shuffleId
    val finalRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)

    submit(finalRdd, Array(0, 1))

    completeShuffleMapStageSuccessfully(taskSets.length - 1, 0, numShufflePartitions = 2)
    assert(mapOutputTracker.findMissingPartitions(shuffleId) === Some(Seq.empty))

    // Finish the first task of the result stage
    runEvent(makeCompletionEvent(
      taskSets.last.tasks(0), Success, 42,
      Seq.empty, Array.empty, createFakeTaskInfoWithId(0)))

    // Fail the second task with FetchFailed.
    runEvent(makeCompletionEvent(
      taskSets.last.tasks(1),
      FetchFailed(makeBlockManagerId("hostA"), shuffleId, 0L, 0, 0, "ignored"),
      null))

    // The job should fail because Spark can't rollback the result stage.
    assert(failure != null && failure.getMessage.contains("Spark cannot rollback"))
  }

  test("SPARK-23207: cannot rollback a result stage") {
    val shuffleMapRdd = new MyRDD(sc, 2, Nil, indeterminate = true)
    assertResultStageFailToRollback(shuffleMapRdd)
  }

  test("SPARK-23207: local checkpoint fail to rollback (checkpointed before)") {
    val shuffleMapRdd = new MyCheckpointRDD(sc, 2, Nil, indeterminate = true)
    shuffleMapRdd.localCheckpoint()
    shuffleMapRdd.doCheckpoint()
    assertResultStageFailToRollback(shuffleMapRdd)
  }

  test("SPARK-23207: local checkpoint fail to rollback (checkpointing now)") {
    val shuffleMapRdd = new MyCheckpointRDD(sc, 2, Nil, indeterminate = true)
    shuffleMapRdd.localCheckpoint()
    assertResultStageFailToRollback(shuffleMapRdd)
  }

  private def assertResultStageNotRolledBack(mapRdd: MyRDD): Unit = {
    val shuffleDep = new ShuffleDependency(mapRdd, new HashPartitioner(2))
    val shuffleId = shuffleDep.shuffleId
    val finalRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)

    submit(finalRdd, Array(0, 1))

    completeShuffleMapStageSuccessfully(taskSets.length - 1, 0, numShufflePartitions = 2)
    assert(mapOutputTracker.findMissingPartitions(shuffleId) === Some(Seq.empty))

    // Finish the first task of the result stage
    runEvent(makeCompletionEvent(
      taskSets.last.tasks(0), Success, 42,
      Seq.empty, Array.empty, createFakeTaskInfoWithId(0)))

    // Fail the second task with FetchFailed.
    runEvent(makeCompletionEvent(
      taskSets.last.tasks(1),
      FetchFailed(makeBlockManagerId("hostA"), shuffleId, 0L, 0, 0, "ignored"),
      null))

    assert(failure == null, "job should not fail")
    val failedStages = scheduler.failedStages.toSeq
    assert(failedStages.length == 2)
    // Shuffle blocks of "hostA" is lost, so first task of the `mapRdd` needs to retry.
    assert(failedStages.collect {
      case stage: ShuffleMapStage if stage.shuffleDep.shuffleId == shuffleId => stage
    }.head.findMissingPartitions() == Seq(0))
    // The first task of result stage remains completed.
    assert(failedStages.collect {
      case stage: ResultStage => stage
    }.head.findMissingPartitions() == Seq(1))
  }

  test("SPARK-23207: reliable checkpoint can avoid rollback (checkpointed before)") {
    withTempDir { dir =>
      sc.setCheckpointDir(dir.getCanonicalPath)
      val shuffleMapRdd = new MyCheckpointRDD(sc, 2, Nil, indeterminate = true)
      shuffleMapRdd.checkpoint()
      shuffleMapRdd.doCheckpoint()
      assertResultStageNotRolledBack(shuffleMapRdd)
    }
  }

  test("SPARK-23207: reliable checkpoint fail to rollback (checkpointing now)") {
    withTempDir { dir =>
      sc.setCheckpointDir(dir.getCanonicalPath)
      val shuffleMapRdd = new MyCheckpointRDD(sc, 2, Nil, indeterminate = true)
      shuffleMapRdd.checkpoint()
      assertResultStageFailToRollback(shuffleMapRdd)
    }
  }

  test("SPARK-54556: ensure rollback all the succeeding stages and ignore stale task results " +
    "when shuffle checksum mismatch detected") {
    /**
     * Construct the following RDD graph:
     *
     *        ShuffleMapRdd1 (Indeterminate)
     *            /      \
     *    ShuffleMapRdd2  \
     *          /          |
     *    ShuffleMapRdd3  |
     *           \       |
     *           FinalRd
     *
     * While executing the result stage, shuffle fetch failed on shuffle1 and leading to executor
     * loss and some map output of shuffle2 lost.
     * Both stage 0 and stage 2 will be submitted.
     * Checksum mismatch is detected when retrying stage 0.
     * Retry task of stage 2 completed and should be ignored.
     */
    val shuffleMapRdd1 = new MyRDD(sc, 2, Nil)
    val shuffleDep1 = new ShuffleDependency(
      shuffleMapRdd1,
      new HashPartitioner(2),
      _checksumMismatchFullRetryEnabled = true)
    val shuffleId1 = shuffleDep1.shuffleId

    val shuffleMapRdd2 = new MyRDD(sc, 2, List(shuffleDep1), tracker = mapOutputTracker)
    val shuffleDep2 = new ShuffleDependency(
      shuffleMapRdd2,
      new HashPartitioner(2),
      _checksumMismatchFullRetryEnabled = true)
    val shuffleId2 = shuffleDep2.shuffleId

    val shuffleMapRdd3 = new MyRDD(sc, 2, List(shuffleDep2), tracker = mapOutputTracker)
    val shuffleDep3 = new ShuffleDependency(
      shuffleMapRdd3,
      new HashPartitioner(2),
      _checksumMismatchFullRetryEnabled = true)
    val shuffleId3 = shuffleDep3.shuffleId

    val finalRdd = new MyRDD(sc, 2, List(shuffleDep1, shuffleDep3), tracker = mapOutputTracker)

    // Submit the job and complete the shuffle stages
    submit(finalRdd, Array(0, 1))
    completeShuffleMapStageSuccessfully(
      0, 0, 2, Seq("hostA", "hostB"), checksumVal = 100)
    completeShuffleMapStageSuccessfully(
      1, 0, 2, Seq("hostC", "hostD"), checksumVal = 200)
    completeShuffleMapStageSuccessfully(
      2, 0, 2, Seq("hostB", "hostC"), checksumVal = 300)
    assert(mapOutputTracker.findMissingPartitions(shuffleId1) === Some(Seq.empty))
    assert(mapOutputTracker.findMissingPartitions(shuffleId2) === Some(Seq.empty))
    assert(mapOutputTracker.findMissingPartitions(shuffleId3) === Some(Seq.empty))

    // The first task of result stage 3 failed with FetchFailed.
    runEvent(makeCompletionEvent(
      taskSets(3).tasks(0),
      FetchFailed(makeBlockManagerId("hostB"), shuffleId1, 0L, 0, 0, "ignored"),
      null))
    assert(mapOutputTracker.findMissingPartitions(shuffleId3).nonEmpty)

    // Check status for all failedStages.
    val failedStages = scheduler.failedStages.toSeq
    assert(failedStages.map(_.id) === Seq(0, 3))
    scheduler.resubmitFailedStages()
    // Check status for runningStages.
    assert(scheduler.runningStages.map(_.id) === Set(0, 2))

    // Complete the re-attempt of shuffle map stage 0(shuffleId1) with a different checksum.
    completeShuffleMapStageSuccessfully(0, 1, 2, checksumVal = 101)
    completeShuffleMapStageSuccessfully(2, 1, 2, checksumVal = 300)
    // The result of stage 2 should be ignored
    assert(mapOutputTracker.getNumAvailableOutputs(shuffleId3) === 0)
    scheduler.resubmitFailedStages()
    assert(scheduler.runningStages.map(_.id) === Set(1))

    checkAndCompleteRetryStage(6, 1, shuffleId2, 2, checksumVal = 201)
    checkAndCompleteRetryStage(7, 2, shuffleId3, 2, checksumVal = 301, stageAttemptId = 2)
    completeAndCheckAnswer(taskSets(8), Seq((Success, 11), (Success, 12)), Map(0 -> 11, 1 -> 12))
  }

  test("SPARK-54556: abort stage if result task from old attempt with indeterminate " +
    "result succeeded") {
    val shuffleMapRdd1 = new MyRDD(sc, 2, Nil)
    val shuffleDep1 = new ShuffleDependency(
      shuffleMapRdd1,
      new HashPartitioner(2),
      _checksumMismatchFullRetryEnabled = true)
    val shuffleId1 = shuffleDep1.shuffleId

    // Submit a job depending on shuffleDep1
    val finalRdd1 = new MyRDD(
      sc, 2, List(shuffleDep1), tracker = mapOutputTracker)
    submit(finalRdd1, Array(0, 1))

    // Finish stage 0.
    completeShuffleMapStageSuccessfully(
      0, 0, 2, Seq("hostA", "hostB"), checksumVal = 100)
    assert(mapOutputTracker.findMissingPartitions(shuffleId1) === Some(Seq.empty))

    // The first task of result stage failed with FetchFailed.
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleId1, 0L, 0, 0, "ignored"),
      null))

    // Check status for all failedStages.
    val failedStages = scheduler.failedStages.toSeq
    assert(failedStages.map(_.id) == Seq(0, 1))
    scheduler.resubmitFailedStages()

    // Complete the shuffle map stage with a different checksum
    completeShuffleMapStageSuccessfully(0, 1, 2, checksumVal = 101)

    // Complete the second task of 1st attempt of result stage.
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(1),
      Success,
      42))
    assert(failure != null && failure.getMessage.contains(
      "Task with indeterminate results from old attempt succeeded"))
  }

  test("SPARK-27164: RDD.countApprox on empty RDDs schedules jobs which never complete") {
    val latch = new CountDownLatch(1)
    val jobListener = new SparkListener {
      override def onJobEnd(jobEnd: SparkListenerJobEnd): Unit = {
        latch.countDown()
      }
    }
    sc.addSparkListener(jobListener)
    sc.emptyRDD[Int].countApprox(10000).getFinalValue()
    assert(latch.await(10, TimeUnit.SECONDS))
  }

  test("Completions in zombie tasksets update status of non-zombie taskset") {
    val parts = 4
    val shuffleMapRdd = new MyRDD(sc, parts, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(parts))
    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, (0 until parts).toArray)
    assert(taskSets.length == 1)

    // Finish the first task of the shuffle map stage.
    runEvent(makeCompletionEvent(
      taskSets(0).tasks(0), Success, makeMapStatus("hostA", 4),
      Seq.empty, Array.empty, createFakeTaskInfoWithId(0)))

    // The second task of the shuffle map stage failed with FetchFailed.
    runEvent(makeCompletionEvent(
      taskSets(0).tasks(1),
      FetchFailed(makeBlockManagerId("hostB"), shuffleDep.shuffleId, 0L, 0, 0, "ignored"),
      null))

    scheduler.resubmitFailedStages()
    assert(taskSets.length == 2)
    // The first partition has completed already, so the new attempt only need to run 3 tasks.
    assert(taskSets(1).tasks.length == 3)

    // Finish the first task of the second attempt of the shuffle map stage.
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(0), Success, makeMapStatus("hostA", 4),
      Seq.empty, Array.empty, createFakeTaskInfoWithId(0)))

    // Finish the third task of the first attempt of the shuffle map stage.
    runEvent(makeCompletionEvent(
      taskSets(0).tasks(2), Success, makeMapStatus("hostA", 4),
      Seq.empty, Array.empty, createFakeTaskInfoWithId(0)))
    assert(tasksMarkedAsCompleted.length == 1)
    assert(tasksMarkedAsCompleted.head.partitionId == 2)

    // Finish the forth task of the first attempt of the shuffle map stage.
    runEvent(makeCompletionEvent(
      taskSets(0).tasks(3), Success, makeMapStatus("hostA", 4),
      Seq.empty, Array.empty, createFakeTaskInfoWithId(0)))
    assert(tasksMarkedAsCompleted.length == 2)
    assert(tasksMarkedAsCompleted.last.partitionId == 3)

    // Now the shuffle map stage is completed, and the next stage is submitted.
    assert(taskSets.length == 3)

    // Finish
    complete(taskSets(2), Seq((Success, 42), (Success, 42), (Success, 42), (Success, 42)))
    assertDataStructuresEmpty()
  }

  test("test default resource profile") {
    val rdd = sc.parallelize(1 to 10).map(x => (x, x))
    val (shuffledeps, resourceprofiles) = scheduler.getShuffleDependenciesAndResourceProfiles(rdd)
    val rp = scheduler.mergeResourceProfilesForStage(resourceprofiles)
    assert(rp.id == scheduler.sc.resourceProfileManager.defaultResourceProfile.id)
  }

  test("test 1 resource profile") {
    val ereqs = new ExecutorResourceRequests().cores(4)
    val treqs = new TaskResourceRequests().cpus(1)
    val rp1 = new ResourceProfileBuilder().require(ereqs).require(treqs).build()

    val rdd = sc.parallelize(1 to 10).map(x => (x, x)).withResources(rp1)
    val (shuffledeps, resourceprofiles) = scheduler.getShuffleDependenciesAndResourceProfiles(rdd)
    val rpMerged = scheduler.mergeResourceProfilesForStage(resourceprofiles)
    val expectedid = Option(rdd.getResourceProfile()).map(_.id)
    assert(expectedid.isDefined)
    assert(expectedid.get != ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID)
    assert(rpMerged.id == expectedid.get)
  }

  test("SPARK-58192: per-stage resource-profile properties do not mutate the shared job " +
      "Properties") {
    // An explicit executor cores makes the default profile's max-concurrency known, so
    // addPySparkConfigsToProperties writes the per-stage resource local properties.
    conf.set(config.EXECUTOR_CORES.key, "4")
    val jobProps = new Properties()
    val rdd = sc.parallelize(1 to 10, 2).map(x => (x, x))
    submit(rdd, Array(0, 1), properties = jobProps)

    // The submitted task set carries the profile's max concurrent tasks on its own copy ...
    val taskSetProps = taskSets.head.properties
    assert(taskSetProps.getProperty(ResourceProfile.MAX_TASKS_PER_EXECUTOR_LOCAL_PROPERTY) === "4")
    // ... while the shared job Properties instance is left untouched, so sibling stages of the
    // same job that use a different resource profile cannot clobber each other's value (e.g. a
    // GPU-limited stage and a CPU-limited sibling).
    assert(jobProps.getProperty(ResourceProfile.MAX_TASKS_PER_EXECUTOR_LOCAL_PROPERTY) === null)
    assert(jobProps.getProperty(ResourceProfile.EXECUTOR_CORES_LOCAL_PROPERTY) === null)

    complete(taskSets.head, Seq((Success, 42), (Success, 42)))
    assert(results === Map(0 -> 42, 1 -> 42))
  }

  test("SPARK-58192: custom-resource-limited max concurrent tasks is propagated even when the " +
      "cores limit is unknown") {
    // No explicit spark.executor.cores and a local master: the profile cannot use cores to bound
    // concurrency (isCoresLimitKnown is false), but the single gpu proves at most one task runs
    // at a time, which caps the pyspark memory split regardless of the unknown core count.
    val ereqs = new ExecutorResourceRequests().cores(64).resource(GPU, 1, "disc")
      .pysparkMemory("512m")
    val treqs = new TaskResourceRequests().cpus(0.1).resource(GPU, 1)
    val rp = new ResourceProfileBuilder().require(ereqs).require(treqs).build()

    val rdd = sc.parallelize(1 to 10, 2).map(x => (x, x)).withResources(rp)
    submit(rdd, Array(0, 1), properties = new Properties())

    // The single gpu admits at most one concurrent task no matter the core count, so the
    // worker memory split must use 1 slot, not the cpu-based floor(64 / 0.1) = 640.
    val taskSetProps = taskSets.head.properties
    assert(taskSetProps.getProperty(ResourceProfile.MAX_TASKS_PER_EXECUTOR_LOCAL_PROPERTY) === "1")
    assert(taskSetProps.getProperty(ResourceProfile.EXECUTOR_CORES_LOCAL_PROPERTY) === "64")
    assert(taskSetProps.getProperty(ResourceProfile.PYSPARK_MEMORY_LOCAL_PROPERTY) === "512")

    complete(taskSets.head, Seq((Success, 42), (Success, 42)))
    assert(results === Map(0 -> 42, 1 -> 42))
  }

  test("SPARK-58192: task-only stage profile inherits the default profile's pyspark memory") {
    conf.set(config.EXECUTOR_CORES.key, "4")
    conf.set(config.Python.PYSPARK_EXECUTOR_MEMORY.key, "2g")
    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val taskRp = new TaskResourceProfile(new TaskResourceRequests().cpus(2).requests)
    val reduceRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
      .withResources(taskRp)
    submit(reduceRdd, Array(0, 1), properties = new Properties())

    // The default-profile shuffle stage carries the executor-wide pyspark memory (2g = 2048 MiB)
    // and its cpu-slot concurrency floor(4 / 1) = 4.
    val parentProps = taskSets(0).properties
    assert(parentProps.getProperty(ResourceProfile.PYSPARK_MEMORY_LOCAL_PROPERTY) === "2048")
    assert(parentProps.getProperty(ResourceProfile.MAX_TASKS_PER_EXECUTOR_LOCAL_PROPERTY) === "4")

    complete(taskSets(0), Seq(
      (Success, makeMapStatus("hostA", 2)), (Success, makeMapStatus("hostB", 2))))

    // A task-only profile declares no executor resources, so its tasks run on executors created
    // from the default profile's executor requests: the child stage must inherit the default
    // profile's pyspark memory rather than dropping the limit, split across its own
    // floor(4 / 2) = 2 cpu slots.
    val childProps = taskSets(1).properties
    assert(childProps.getProperty(ResourceProfile.PYSPARK_MEMORY_LOCAL_PROPERTY) === "2048")
    assert(childProps.getProperty(ResourceProfile.MAX_TASKS_PER_EXECUTOR_LOCAL_PROPERTY) === "2")

    complete(taskSets(1), Seq((Success, 42), (Success, 42)))
    assert(results === Map(0 -> 42, 1 -> 42))
  }

  test("SPARK-58192: stage-local resource values are written when job properties are null") {
    // JobSubmitted and MapStageSubmitted permit null job properties; the per-stage snapshot
    // must materialize an empty map for them since the concurrency bound below is always
    // written for the default profile.
    val rdd = sc.parallelize(1 to 10, 2).map(x => (x, x))
    submit(rdd, Array(0, 1))

    val taskSetProps = taskSets.head.properties
    assert(taskSetProps !== null)
    assert(taskSetProps.getProperty(ResourceProfile.MAX_TASKS_PER_EXECUTOR_LOCAL_PROPERTY) === "1")

    complete(taskSets.head, Seq((Success, 42), (Success, 42)))
    assert(results === Map(0 -> 42, 1 -> 42))
  }

  test("SPARK-58192: a full resource profile without pyspark memory inherits the default " +
      "profile's allocation") {
    conf.set(config.EXECUTOR_CORES.key, "4")
    conf.set(config.Python.PYSPARK_EXECUTOR_MEMORY.key, "2g")
    val ereqs = new ExecutorResourceRequests().cores(8).memory("4g")
    val treqs = new TaskResourceRequests().cpus(1)
    val rp = new ResourceProfileBuilder().require(ereqs).require(treqs).build()
    val rdd = sc.parallelize(1 to 10, 2).map(x => (x, x)).withResources(rp)
    submit(rdd, Array(0, 1), properties = new Properties())

    // Executors for this profile are provisioned from the default allocation for everything
    // the profile does not specify -- including the 2g pyspark memory -- so the stage must
    // carry that value; its slots come from the profile's own 8 cores.
    val taskSetProps = taskSets.head.properties
    assert(taskSetProps.getProperty(ResourceProfile.PYSPARK_MEMORY_LOCAL_PROPERTY) === "2048")
    assert(taskSetProps.getProperty(ResourceProfile.MAX_TASKS_PER_EXECUTOR_LOCAL_PROPERTY) === "8")

    complete(taskSets.head, Seq((Success, 42), (Success, 42)))
    assert(results === Map(0 -> 42, 1 -> 42))
  }

  test("SPARK-58192: custom-resource concurrency bound is capped by explicit profile executor " +
      "cores when the cores limit is unknown") {
    // No spark.executor.cores in the conf and a local master, so isCoresLimitKnown is false.
    // The gpu bound alone admits (8 / 0.01) = 800 concurrent tasks, but the profile's explicit
    // 4 cores admit only floor(4 / 1) = 4; the memory split must use the tighter bound, since
    // dividing the budget 800 ways would shrink every worker's share 200x (or round it to
    // zero, tripping the unsatisfiable-share fail-fast).
    val ereqs = new ExecutorResourceRequests().cores(4).resource(GPU, 8, "disc")
    val treqs = new TaskResourceRequests().cpus(1).resource(GPU, 0.01)
    val rp = new ResourceProfileBuilder().require(ereqs).require(treqs).build()
    val rdd = sc.parallelize(1 to 10, 2).map(x => (x, x)).withResources(rp)
    submit(rdd, Array(0, 1), properties = new Properties())

    val taskSetProps = taskSets.head.properties
    assert(taskSetProps.getProperty(ResourceProfile.MAX_TASKS_PER_EXECUTOR_LOCAL_PROPERTY) === "4")

    complete(taskSets.head, Seq((Success, 42), (Success, 42)))
    assert(results === Map(0 -> 42, 1 -> 42))
  }

  test("SPARK-58192: shareable executors propagate the cpus-proportional bound, not the " +
      "custom-resource bound") {
    conf.set(config.EXECUTOR_CORES.key, "2")
    conf.set("spark.executor.resource.gpu.amount", "1")
    conf.set("spark.task.resource.gpu.amount", "1")
    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val taskRp = new TaskResourceProfile(new TaskResourceRequests().cpus(1).requests)
    val reduceRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
      .withResources(taskRp)
    submit(reduceRdd, Array(0, 1), properties = new Properties())

    // With dynamic allocation off, default-profile and task-only-profile tasks can run on one
    // executor concurrently, so both stages must get the cpus-proportional floor(2 / 1) = 2:
    // shares of the executor-wide pyspark memory budget then sum within it for any
    // core-feasible mix. The gpu-limited bound of 1 would hand every default-profile worker
    // the whole budget while task-only-profile workers hold their own shares of it.
    val parentProps = taskSets(0).properties
    assert(parentProps.getProperty(ResourceProfile.MAX_TASKS_PER_EXECUTOR_LOCAL_PROPERTY) === "2")

    complete(taskSets(0), Seq(
      (Success, makeMapStatus("hostA", 2)), (Success, makeMapStatus("hostB", 2))))

    val childProps = taskSets(1).properties
    assert(childProps.getProperty(ResourceProfile.MAX_TASKS_PER_EXECUTOR_LOCAL_PROPERTY) === "2")

    complete(taskSets(1), Seq((Success, 42), (Success, 42)))
    assert(results === Map(0 -> 42, 1 -> 42))
  }

  test("SPARK-58192: shareable-executor memory shares use ceiling division when task cpus " +
      "do not evenly divide the cores") {
    conf.set(config.EXECUTOR_CORES.key, "4")
    conf.set(config.Python.PYSPARK_EXECUTOR_MEMORY.key, "2g")
    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val taskRp = new TaskResourceProfile(new TaskResourceRequests().cpus(3).requests)
    val reduceRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
      .withResources(taskRp)
    submit(reduceRdd, Array(0, 1), properties = new Properties())

    // A 3-cpu task and a 1-cpu default task fit on one 4-core executor concurrently, so their
    // memory shares must sum within the 2048 MiB budget: the default stage divides by 4
    // (512 MiB each) and the task-only stage by ceil(4 / 3) = 2 (1024 MiB), for at most
    // 1536 MiB. Dividing by floor(4 / 3) = 1 would hand the 3-cpu worker the whole 2048 and
    // let the pair reach 2560.
    val parentProps = taskSets(0).properties
    assert(parentProps.getProperty(ResourceProfile.MAX_TASKS_PER_EXECUTOR_LOCAL_PROPERTY) === "4")

    complete(taskSets(0), Seq(
      (Success, makeMapStatus("hostA", 2)), (Success, makeMapStatus("hostB", 2))))

    val childProps = taskSets(1).properties
    assert(childProps.getProperty(ResourceProfile.PYSPARK_MEMORY_LOCAL_PROPERTY) === "2048")
    assert(childProps.getProperty(ResourceProfile.MAX_TASKS_PER_EXECUTOR_LOCAL_PROPERTY) === "2")

    complete(taskSets(1), Seq((Success, 42), (Success, 42)))
    assert(results === Map(0 -> 42, 1 -> 42))
  }

  test("test 2 resource profiles errors by default") {
    import org.apache.spark.resource._
    val ereqs = new ExecutorResourceRequests().cores(4)
    val treqs = new TaskResourceRequests().cpus(1)
    val rp1 = new ResourceProfileBuilder().require(ereqs).require(treqs).build()

    val ereqs2 = new ExecutorResourceRequests().cores(2)
    val treqs2 = new TaskResourceRequests().cpus(2)
    val rp2 = new ResourceProfileBuilder().require(ereqs2).require(treqs2).build()

    val rdd = sc.parallelize(1 to 10).withResources(rp1).map(x => (x, x)).withResources(rp2)
    val error = intercept[IllegalArgumentException] {
      val (shuffledeps, resourceprofiles) = scheduler.getShuffleDependenciesAndResourceProfiles(rdd)
      scheduler.mergeResourceProfilesForStage(resourceprofiles)
    }.getMessage()

    assert(error.contains("Multiple ResourceProfiles specified in the RDDs"))
  }

  test("test 2 resource profile with merge conflict config true") {
    conf.set(config.RESOURCE_PROFILE_MERGE_CONFLICTS.key, "true")

    val ereqs = new ExecutorResourceRequests().cores(4)
    val treqs = new TaskResourceRequests().cpus(1)
    val rp1 = new ResourceProfileBuilder().require(ereqs).require(treqs).build()

    val ereqs2 = new ExecutorResourceRequests().cores(2)
    val treqs2 = new TaskResourceRequests().cpus(2)
    val rp2 = new ResourceProfileBuilder().require(ereqs2).require(treqs2).build()

    val rdd = sc.parallelize(1 to 10).withResources(rp1).map(x => (x, x)).withResources(rp2)
    val (shuffledeps, resourceprofiles) = scheduler.getShuffleDependenciesAndResourceProfiles(rdd)
    val mergedRp = scheduler.mergeResourceProfilesForStage(resourceprofiles)
    assert(mergedRp.getTaskCpus.get == 2)
    assert(mergedRp.getExecutorCores.get == 4)
  }

  test("merge of default and no-op task-only resource profiles uses default profile") {
    conf.set(config.RESOURCE_PROFILE_MERGE_CONFLICTS.key, "true")
    conf.set(config.DYN_ALLOCATION_ENABLED, false)

    val defaultProfile = sc.resourceProfileManager.defaultResourceProfile
    val taskOnlyProfile = new ResourceProfileBuilder()
      .require(new TaskResourceRequests().cpus(1))
      .build()
    val rdd = sc.parallelize(1 to 10, 2)
      .withResources(defaultProfile)
      .map(x => (x, x))
      .withResources(taskOnlyProfile)

    submit(rdd, Array(0, 1))

    assert(taskSets.length === 1)
    assert(taskSets.head.resourceProfileId === ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID)
    assert(sc.resourceProfileManager.resourceProfileFromId(taskSets.head.resourceProfileId) eq
      defaultProfile)
  }

  test("test multiple resource profiles created from merging use same rp") {
    conf.set(config.RESOURCE_PROFILE_MERGE_CONFLICTS.key, "true")

    val ereqs = new ExecutorResourceRequests().cores(4)
    val treqs = new TaskResourceRequests().cpus(1)
    val rp1 = new ResourceProfileBuilder().require(ereqs).require(treqs).build()

    val ereqs2 = new ExecutorResourceRequests().cores(2)
    val treqs2 = new TaskResourceRequests().cpus(2)
    val rp2 = new ResourceProfileBuilder().require(ereqs2).require(treqs2).build()

    val rdd = sc.parallelize(1 to 10).withResources(rp1).map(x => (x, x)).withResources(rp2)
    val (_, resourceprofiles) = scheduler.getShuffleDependenciesAndResourceProfiles(rdd)
    val mergedRp = scheduler.mergeResourceProfilesForStage(resourceprofiles)
    assert(mergedRp.getTaskCpus.get == 2)
    assert(mergedRp.getExecutorCores.get == 4)

    // test that instead of creating a new merged profile, we use the already created one
    val rdd2 = sc.parallelize(1 to 10).withResources(rp1).map(x => (x, x)).withResources(rp2)
    val (_, resourceprofiles2) = scheduler.getShuffleDependenciesAndResourceProfiles(rdd2)
    val mergedRp2 = scheduler.mergeResourceProfilesForStage(resourceprofiles2)
    assert(mergedRp2.id === mergedRp.id)
    assert(mergedRp2.getTaskCpus.get == 2)
    assert(mergedRp2.getExecutorCores.get == 4)
  }

  test("test merge 2 resource profiles multiple configs") {
    val ereqs = new ExecutorResourceRequests().cores(4)
    val treqs = new TaskResourceRequests().cpus(2)
    val rp1 = new ResourceProfile(ereqs.requests, treqs.requests)
    val ereqs2 = new ExecutorResourceRequests().cores(2)
    val treqs2 = new TaskResourceRequests().cpus(1)
    val rp2 = new ResourceProfile(ereqs2.requests, treqs2.requests)
    var mergedRp = scheduler.mergeResourceProfiles(rp1, rp2)

    assert(mergedRp.getTaskCpus.get == 2)
    assert(mergedRp.getExecutorCores.get == 4)

    val ereqs3 = new ExecutorResourceRequests().cores(1).resource(GPU, 1, "disc")
    val treqs3 = new TaskResourceRequests().cpus(1).resource(GPU, 1)
    val rp3 = new ResourceProfile(ereqs3.requests, treqs3.requests)
    val ereqs4 = new ExecutorResourceRequests().cores(2)
    val treqs4 = new TaskResourceRequests().cpus(2)
    val rp4 = new ResourceProfile(ereqs4.requests, treqs4.requests)
    mergedRp = scheduler.mergeResourceProfiles(rp3, rp4)

    assert(mergedRp.getTaskCpus.get == 2)
    assert(mergedRp.getExecutorCores.get == 2)
    assert(mergedRp.executorResources.size == 2)
    assert(mergedRp.taskResources.size == 2)
    assert(mergedRp.executorResources.get(GPU).get.amount == 1)
    assert(mergedRp.executorResources.get(GPU).get.discoveryScript == "disc")
    assert(mergedRp.taskResources.get(GPU).get.amount == 1)

    val ereqs5 = new ExecutorResourceRequests().cores(1).memory("3g")
      .memoryOverhead("1g").pysparkMemory("2g").offHeapMemory("4g").resource(GPU, 1, "disc")
    val treqs5 = new TaskResourceRequests().cpus(1).resource(GPU, 1)
    val rp5 = new ResourceProfile(ereqs5.requests, treqs5.requests)
    val ereqs6 = new ExecutorResourceRequests().cores(8).resource(FPGA, 2, "fdisc")
    val treqs6 = new TaskResourceRequests().cpus(2).resource(FPGA, 1)
    val rp6 = new ResourceProfile(ereqs6.requests, treqs6.requests)
    mergedRp = scheduler.mergeResourceProfiles(rp5, rp6)

    assert(mergedRp.getTaskCpus.get == 2)
    assert(mergedRp.getExecutorCores.get == 8)
    assert(mergedRp.executorResources.size == 7)
    assert(mergedRp.taskResources.size == 3)
    assert(mergedRp.executorResources.get(GPU).get.amount == 1)
    assert(mergedRp.executorResources.get(GPU).get.discoveryScript == "disc")
    assert(mergedRp.taskResources.get(GPU).get.amount == 1)
    assert(mergedRp.executorResources.get(FPGA).get.amount == 2)
    assert(mergedRp.executorResources.get(FPGA).get.discoveryScript == "fdisc")
    assert(mergedRp.taskResources.get(FPGA).get.amount == 1)
    assert(mergedRp.executorResources.get(ResourceProfile.MEMORY).get.amount == 3072)
    assert(mergedRp.executorResources.get(ResourceProfile.PYSPARK_MEM).get.amount == 2048)
    assert(mergedRp.executorResources.get(ResourceProfile.OVERHEAD_MEM).get.amount == 1024)
    assert(mergedRp.executorResources.get(ResourceProfile.OFFHEAP_MEM).get.amount == 4096)

    val ereqs7 = new ExecutorResourceRequests().cores(1).memory("3g")
      .resource(GPU, 4, "disc")
    val treqs7 = new TaskResourceRequests().cpus(1).resource(GPU, 1)
    val rp7 = new ResourceProfile(ereqs7.requests, treqs7.requests)
    val ereqs8 = new ExecutorResourceRequests().cores(1).resource(GPU, 2, "fdisc")
    val treqs8 = new TaskResourceRequests().cpus(1).resource(GPU, 2)
    val rp8 = new ResourceProfile(ereqs8.requests, treqs8.requests)
    mergedRp = scheduler.mergeResourceProfiles(rp7, rp8)

    assert(mergedRp.getTaskCpus.get == 1)
    assert(mergedRp.getExecutorCores.get == 1)
    assert(mergedRp.executorResources.get(GPU).get.amount == 4)
    assert(mergedRp.executorResources.get(GPU).get.discoveryScript == "disc")
    assert(mergedRp.taskResources.get(GPU).get.amount == 2)
  }

  test("test merge 3 resource profiles") {
    conf.set(config.RESOURCE_PROFILE_MERGE_CONFLICTS.key, "true")
    val ereqs = new ExecutorResourceRequests().cores(4)
    val treqs = new TaskResourceRequests().cpus(1)
    val rp1 = new ResourceProfile(ereqs.requests, treqs.requests)
    val ereqs2 = new ExecutorResourceRequests().cores(2)
    val treqs2 = new TaskResourceRequests().cpus(1)
    val rp2 = new ResourceProfile(ereqs2.requests, treqs2.requests)
    val ereqs3 = new ExecutorResourceRequests().cores(3)
    val treqs3 = new TaskResourceRequests().cpus(2)
    val rp3 = new ResourceProfile(ereqs3.requests, treqs3.requests)
    val mergedRp = scheduler.mergeResourceProfilesForStage(HashSet(rp1, rp2, rp3))

    assert(mergedRp.getTaskCpus.get == 2)
    assert(mergedRp.getExecutorCores.get == 4)
  }

  test("test merge task resource profiles") {
    conf.set(config.RESOURCE_PROFILE_MERGE_CONFLICTS.key, "true")
    // Ensure the initialization of SparkEnv
    sc

    val treqs1 = new TaskResourceRequests().cpus(1)
    val rp1 = new TaskResourceProfile(treqs1.requests)
    val treqs2 = new TaskResourceRequests().cpus(1)
    val rp2 = new TaskResourceProfile(treqs2.requests)
    val treqs3 = new TaskResourceRequests().cpus(2)
    val rp3 = new TaskResourceProfile(treqs3.requests)
    val mergedRp = scheduler.mergeResourceProfilesForStage(HashSet(rp1, rp2, rp3))

    assert(mergedRp.isInstanceOf[TaskResourceProfile])
    assert(mergedRp.getTaskCpus.get == 2)
  }

  /**
   * Checks the DAGScheduler's internal logic for traversing an RDD DAG by making sure that
   * getShuffleDependenciesAndResourceProfiles correctly returns the direct shuffle dependencies
   * of a particular RDD. The test creates the following RDD graph (where n denotes a narrow
   * dependency and s denotes a shuffle dependency):
   *
   * A <------------s---------,
   *                           \
   * B <--s-- C <--s-- D <--n------ E
   *
   * Here, the direct shuffle dependency of C is just the shuffle dependency on B. The direct
   * shuffle dependencies of E are the shuffle dependency on A and the shuffle dependency on C.
   */
  test("getShuffleDependenciesAndResourceProfiles returns deps and profiles correctly") {
    import org.apache.spark.resource._
    val ereqs = new ExecutorResourceRequests().cores(4)
    val treqs = new TaskResourceRequests().cpus(1)
    val rp1 = new ResourceProfileBuilder().require(ereqs).require(treqs).build()
    val ereqs2 = new ExecutorResourceRequests().cores(6)
    val treqs2 = new TaskResourceRequests().cpus(2)
    val rp2 = new ResourceProfileBuilder().require(ereqs2).require(treqs2).build()

    val rddWithRp = new MyRDD(sc, 2, Nil).withResources(rp1)
    val rddA = new MyRDD(sc, 2, Nil).withResources(rp1)
    val shuffleDepA = new ShuffleDependency(rddA, new HashPartitioner(1))
    val rddB = new MyRDD(sc, 2, Nil)
    val shuffleDepB = new ShuffleDependency(rddB, new HashPartitioner(1))
    val rddWithRpDep = new OneToOneDependency(rddWithRp)
    val rddC = new MyRDD(sc, 1, List(rddWithRpDep, shuffleDepB)).withResources(rp2)
    val shuffleDepC = new ShuffleDependency(rddC, new HashPartitioner(1))
    val rddD = new MyRDD(sc, 1, List(shuffleDepC))
    val narrowDepD = new OneToOneDependency(rddD)
    val rddE = new MyRDD(sc, 1, List(shuffleDepA, narrowDepD), tracker = mapOutputTracker)

    val (shuffleDepsA, rprofsA) = scheduler.getShuffleDependenciesAndResourceProfiles(rddA)
    assert(shuffleDepsA === Set())
    assert(rprofsA === Set(rp1))
    val (shuffleDepsB, rprofsB) = scheduler.getShuffleDependenciesAndResourceProfiles(rddB)
    assert(shuffleDepsB === Set())
    assert(rprofsB === Set())
    val (shuffleDepsC, rprofsC) = scheduler.getShuffleDependenciesAndResourceProfiles(rddC)
    assert(shuffleDepsC === Set(shuffleDepB))
    assert(rprofsC === Set(rp1, rp2))
    val (shuffleDepsD, rprofsD) = scheduler.getShuffleDependenciesAndResourceProfiles(rddD)
    assert(shuffleDepsD === Set(shuffleDepC))
    assert(rprofsD === Set())
    val (shuffleDepsE, rprofsE) = scheduler.getShuffleDependenciesAndResourceProfiles(rddE)
    assert(shuffleDepsE === Set(shuffleDepA, shuffleDepC))
    assert(rprofsE === Set())
  }

  private def initPushBasedShuffleConfs(conf: SparkConf) = {
    conf.set(config.SHUFFLE_SERVICE_ENABLED, true)
    conf.set(config.PUSH_BASED_SHUFFLE_ENABLED, true)
    conf.set(config.PUSH_BASED_SHUFFLE_SIZE_MIN_SHUFFLE_SIZE_TO_WAIT, 1L)
    conf.set("spark.master", "pushbasedshuffleclustermanager")
    // Needed to run push-based shuffle tests in ad-hoc manner through IDE
    conf.set(Tests.IS_TESTING, true)
    // [SPARK-36705] Push-based shuffle does not work with Spark's default
    // JavaSerializer and will be disabled with it, as it does not support
    // object relocation
    conf.set(config.SERIALIZER, "org.apache.spark.serializer.KryoSerializer")
  }

  test("SPARK-32920: shuffle merge finalization") {
    initPushBasedShuffleConfs(conf)
    DAGSchedulerSuite.clearMergerLocs()
    DAGSchedulerSuite.addMergerLocs(Seq("host1", "host2", "host3", "host4", "host5"))
    val parts = 2
    val shuffleMapRdd = new MyRDD(sc, parts, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(parts))
    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep), tracker = mapOutputTracker)

    // Submit a reduce job that depends which will create a map stage
    submit(reduceRdd, (0 until parts).toArray)
    completeShuffleMapStageSuccessfully(0, 0, parts)
    assert(mapOutputTracker.getNumAvailableMergeResults(shuffleDep.shuffleId) == parts)
    completeNextResultStageWithSuccess(1, 0)
    assert(results === Map(0 -> 42, 1 -> 42))
    results.clear()
    assertDataStructuresEmpty()
  }

  test("SPARK-32920: merger locations not empty") {
    initPushBasedShuffleConfs(conf)
    conf.set(config.SHUFFLE_MERGER_LOCATIONS_MIN_STATIC_THRESHOLD, 3)
    DAGSchedulerSuite.clearMergerLocs()
    DAGSchedulerSuite.addMergerLocs(Seq("host1", "host2", "host3", "host4", "host5"))
    val parts = 2

    val shuffleMapRdd = new MyRDD(sc, parts, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(parts))
    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep), tracker = mapOutputTracker)

    // Submit a reduce job that depends which will create a map stage
    submit(reduceRdd, (0 until parts).toArray)
    completeShuffleMapStageSuccessfully(0, 0, parts)
    val shuffleStage = scheduler.stageIdToStage(0).asInstanceOf[ShuffleMapStage]
    assert(shuffleStage.shuffleDep.getMergerLocs.nonEmpty)

    assert(mapOutputTracker.getNumAvailableMergeResults(shuffleDep.shuffleId) == parts)
    completeNextResultStageWithSuccess(1, 0)
    assert(results === Map(0 -> 42, 1 -> 42))

    results.clear()
    assertDataStructuresEmpty()
  }

  test("SPARK-32920: merger locations reuse from shuffle dependency") {
    initPushBasedShuffleConfs(conf)
    conf.set(config.SHUFFLE_MERGER_MAX_RETAINED_LOCATIONS, 3)
    DAGSchedulerSuite.clearMergerLocs()
    DAGSchedulerSuite.addMergerLocs(Seq("host1", "host2", "host3", "host4", "host5"))
    val parts = 2

    val shuffleMapRdd = new MyRDD(sc, parts, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(parts))
    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0, 1))

    completeShuffleMapStageSuccessfully(0, 0, parts)
    assert(shuffleDep.getMergerLocs.nonEmpty)
    val mergerLocs = shuffleDep.getMergerLocs
    completeNextResultStageWithSuccess(1, 0 )

    // submit another job w/ the shared dependency, and have a fetch failure
    val reduce2 = new MyRDD(sc, 2, List(shuffleDep))
    submit(reduce2, Array(0, 1))
    // Note that the stage numbering here is only b/c the shared dependency produces a new, skipped
    // stage.  If instead it reused the existing stage, then this would be stage 2
    completeNextStageWithFetchFailure(3, 0, shuffleDep)
    scheduler.resubmitFailedStages()

    assert(scheduler.runningStages.nonEmpty)
    assert(scheduler.stageIdToStage(2)
      .asInstanceOf[ShuffleMapStage].shuffleDep.getMergerLocs.nonEmpty)
    val newMergerLocs = scheduler.stageIdToStage(2)
      .asInstanceOf[ShuffleMapStage].shuffleDep.getMergerLocs

    // Check if same merger locs is reused for the new stage with shared shuffle dependency
    assert(mergerLocs.zip(newMergerLocs).forall(x => x._1.host == x._2.host))
    completeShuffleMapStageSuccessfully(2, 1, 2)
    completeNextResultStageWithSuccess(3, 1, idx => idx + 1234)
    assert(results === Map(0 -> 1234, 1 -> 1235))

    assertDataStructuresEmpty()
  }

  test("SPARK-32920: Disable shuffle merge due to not enough mergers available") {
    initPushBasedShuffleConfs(conf)
    conf.set(config.SHUFFLE_MERGER_LOCATIONS_MIN_STATIC_THRESHOLD, 6)
    DAGSchedulerSuite.clearMergerLocs()
    DAGSchedulerSuite.addMergerLocs(Seq("host1", "host2", "host3", "host4", "host5"))
    val parts = 7

    val shuffleMapRdd = new MyRDD(sc, parts, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(parts))
    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep), tracker = mapOutputTracker)

    // Submit a reduce job that depends which will create a map stage
    submit(reduceRdd, (0 until parts).toArray)
    completeShuffleMapStageSuccessfully(0, 0, parts)
    val shuffleStage = scheduler.stageIdToStage(0).asInstanceOf[ShuffleMapStage]
    assert(!shuffleStage.shuffleDep.shuffleMergeEnabled)

    completeNextResultStageWithSuccess(1, 0)
    assert(results === Map(2 -> 42, 5 -> 42, 4 -> 42, 1 -> 42, 3 -> 42, 6 -> 42, 0 -> 42))

    results.clear()
    assertDataStructuresEmpty()
  }

  test("SPARK-32920: Ensure child stage should not start before all the" +
      " parent stages are completed with shuffle merge finalized for all the parent stages") {
    initPushBasedShuffleConfs(conf)
    DAGSchedulerSuite.clearMergerLocs()
    DAGSchedulerSuite.addMergerLocs(Seq("host1", "host2", "host3", "host4", "host5"))
    val parts = 1
    val shuffleMapRdd1 = new MyRDD(sc, parts, Nil)
    val shuffleDep1 = new ShuffleDependency(shuffleMapRdd1, new HashPartitioner(parts))

    val shuffleMapRdd2 = new MyRDD(sc, parts, Nil)
    val shuffleDep2 = new ShuffleDependency(shuffleMapRdd2, new HashPartitioner(parts))

    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep1, shuffleDep2), tracker = mapOutputTracker)

    // Submit a reduce job
    submit(reduceRdd, (0 until parts).toArray)

    complete(taskSets(0), Seq((Success, makeMapStatus("hostA", 1))))
    val shuffleStage1 = scheduler.stageIdToStage(0).asInstanceOf[ShuffleMapStage]
    assert(shuffleStage1.shuffleDep.getMergerLocs.nonEmpty)

    complete(taskSets(1), Seq((Success, makeMapStatus("hostA", 1))))
    val shuffleStage2 = scheduler.stageIdToStage(1).asInstanceOf[ShuffleMapStage]
    assert(shuffleStage2.shuffleDep.getMergerLocs.nonEmpty)

    assert(shuffleStage2.shuffleDep.isShuffleMergeFinalizedMarked)
    assert(shuffleStage1.shuffleDep.isShuffleMergeFinalizedMarked)
    assert(mapOutputTracker.getNumAvailableMergeResults(shuffleDep1.shuffleId) == parts)
    assert(mapOutputTracker.getNumAvailableMergeResults(shuffleDep2.shuffleId) == parts)

    completeNextResultStageWithSuccess(2, 0)
    assert(results === Map(0 -> 42))
    results.clear()
    assertDataStructuresEmpty()
  }

  test("SPARK-32920: Reused ShuffleDependency with Shuffle Merge disabled for the corresponding" +
      " ShuffleDependency should not cause DAGScheduler to hang") {
    initPushBasedShuffleConfs(conf)
    conf.set(config.SHUFFLE_MERGER_LOCATIONS_MIN_STATIC_THRESHOLD, 10)
    DAGSchedulerSuite.clearMergerLocs()
    DAGSchedulerSuite.addMergerLocs(Seq("host1", "host2", "host3", "host4", "host5"))
    val parts = 20

    val shuffleMapRdd = new MyRDD(sc, parts, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(parts))
    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep), tracker = mapOutputTracker)
    val partitions = (0 until parts).toArray
    submit(reduceRdd, partitions)

    completeShuffleMapStageSuccessfully(0, 0, parts)
    val shuffleStage = scheduler.stageIdToStage(0).asInstanceOf[ShuffleMapStage]
    assert(!shuffleStage.shuffleDep.shuffleMergeEnabled)

    completeNextResultStageWithSuccess(1, 0)
    val reduce2 = new MyRDD(sc, parts, List(shuffleDep))
    submit(reduce2, partitions)
    // Stage 2 should not be executed as it should reuse the already computed shuffle output
    assert(scheduler.stageIdToStage(2).latestInfo.taskMetrics == null)
    completeNextResultStageWithSuccess(3, 0, idx => idx + 1234)

    val expected = (0 until parts).map(idx => (idx, idx + 1234))
    assert(results === expected.toMap)

    assertDataStructuresEmpty()
  }

  test("SPARK-32920: Reused ShuffleDependency with Shuffle Merge disabled for the corresponding" +
      " ShuffleDependency with shuffle data loss should recompute missing partitions") {
    initPushBasedShuffleConfs(conf)
    conf.set(config.SHUFFLE_MERGER_LOCATIONS_MIN_STATIC_THRESHOLD, 10)
    DAGSchedulerSuite.clearMergerLocs()
    DAGSchedulerSuite.addMergerLocs(Seq("host1", "host2", "host3", "host4", "host5"))
    val parts = 20

    val shuffleMapRdd = new MyRDD(sc, parts, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(parts))
    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep), tracker = mapOutputTracker)
    val partitions = (0 until parts).toArray
    submit(reduceRdd, partitions)

    completeShuffleMapStageSuccessfully(0, 0, parts)
    val shuffleStage = scheduler.stageIdToStage(0).asInstanceOf[ShuffleMapStage]
    assert(shuffleStage.shuffleDep.mergerLocs.isEmpty)

    completeNextResultStageWithSuccess(1, 0)

    DAGSchedulerSuite.clearMergerLocs()
    val hosts = (6 to parts).map {x => s"Host$x" }
    DAGSchedulerSuite.addMergerLocs(hosts)

    val reduce2 = new MyRDD(sc, parts, List(shuffleDep))
    submit(reduce2, partitions)
    // Note that the stage numbering here is only b/c the shared dependency produces a new, skipped
    // stage. If instead it reused the existing stage, then this would be stage 2
    completeNextStageWithFetchFailure(3, 0, shuffleDep)
    scheduler.resubmitFailedStages()

    val stage2 = scheduler.stageIdToStage(2).asInstanceOf[ShuffleMapStage]
    assert(stage2.shuffleDep.shuffleMergeEnabled)

    // the scheduler now creates a new task set to regenerate the missing map output, but this time
    // using a different stage, the "skipped" one
    assert(scheduler.stageIdToStage(2).latestInfo.taskMetrics != null)
    completeShuffleMapStageSuccessfully(2, 1, parts)
    completeNextResultStageWithSuccess(3, 1, idx => idx + 1234)

    val expected = (0 until parts).map(idx => (idx, idx + 1234))
    assert(results === expected.toMap)
    assertDataStructuresEmpty()
  }

  test("SPARK-32920: Empty RDD should not be computed") {
    initPushBasedShuffleConfs(conf)
    val data = sc.emptyRDD[Int]
    data.sortBy(x => x).collect()
    assert(taskSets.isEmpty)
    assertDataStructuresEmpty()
  }

  test("SPARK-32920: Cancelled stage should be marked finalized after the shuffle merge " +
    "is finalized") {
    initPushBasedShuffleConfs(conf)
    DAGSchedulerSuite.clearMergerLocs()
    DAGSchedulerSuite.addMergerLocs(Seq("host1", "host2", "host3", "host4", "host5"))
    scheduler = new MyDAGScheduler(
      sc,
      taskScheduler,
      sc.listenerBus,
      mapOutputTracker,
      blockManagerMaster,
      sc.env,
      shuffleMergeFinalize = false)
    dagEventProcessLoopTester = new DAGSchedulerEventProcessLoopTester(scheduler)

    val parts = 2
    val shuffleMapRdd = new MyRDD(sc, parts, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(parts))
    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep), tracker = mapOutputTracker)

    // Submit a reduce job that depends which will create a map stage
    submit(reduceRdd, (0 until parts).toArray)
    // Complete shuffle map stage successfully on hostA
    complete(taskSets(0), taskSets(0).tasks.zipWithIndex.map {
      case (task, _) =>
        (Success, makeMapStatus("hostA", parts))
    }.toSeq)

    assert(mapOutputTracker.getNumAvailableMergeResults(shuffleDep.shuffleId) == parts)
    val shuffleMapStageToCancel = scheduler.stageIdToStage(0).asInstanceOf[ShuffleMapStage]
    runEvent(StageCancelled(0, Option("Explicit cancel check")))
    scheduler.handleShuffleMergeFinalized(shuffleMapStageToCancel,
      shuffleMapStageToCancel.shuffleDep.shuffleMergeId)
    assert(mapOutputTracker.getNumAvailableMergeResults(shuffleDep.shuffleId) == 2)
    assert(shuffleMapStageToCancel.shuffleDep.isShuffleMergeFinalizedMarked)
  }

  test("SPARK-32920: SPARK-35549: Merge results should not get registered" +
    " after shuffle merge finalization") {
    initPushBasedShuffleConfs(conf)
    DAGSchedulerSuite.clearMergerLocs()
    DAGSchedulerSuite.addMergerLocs(Seq("host1", "host2", "host3", "host4", "host5"))

    scheduler = new MyDAGScheduler(
      sc,
      taskScheduler,
      sc.listenerBus,
      mapOutputTracker,
      blockManagerMaster,
      sc.env,
      shuffleMergeFinalize = false,
      shuffleMergeRegister = false)
    dagEventProcessLoopTester = new DAGSchedulerEventProcessLoopTester(scheduler)

    val parts = 2
    val shuffleMapRdd = new MyRDD(sc, parts, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(parts))
    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep), tracker = mapOutputTracker)

    // Submit a reduce job that depends which will create a map stage
    submit(reduceRdd, (0 until parts).toArray)
    // Complete shuffle map stage successfully on hostA
    complete(taskSets(0), taskSets(0).tasks.zipWithIndex.map {
      case (task, _) =>
        (Success, makeMapStatus("hostA", parts))
    }.toSeq)
    val shuffleMapStage = scheduler.stageIdToStage(0).asInstanceOf[ShuffleMapStage]
    scheduler.handleRegisterMergeStatuses(shuffleMapStage, Seq((0, makeMergeStatus("hostA",
      shuffleDep.shuffleMergeId))))
    scheduler.handleShuffleMergeFinalized(shuffleMapStage,
      shuffleMapStage.shuffleDep.shuffleMergeId)
    scheduler.handleRegisterMergeStatuses(shuffleMapStage, Seq((1, makeMergeStatus("hostA",
      shuffleDep.shuffleMergeId))))
    assert(mapOutputTracker.getNumAvailableMergeResults(shuffleDep.shuffleId) == 1)
  }

  test("SPARK-32920: Disable push based shuffle in the case of a barrier stage") {
    initPushBasedShuffleConfs(conf)
    DAGSchedulerSuite.clearMergerLocs()
    DAGSchedulerSuite.addMergerLocs(Seq("host1", "host2", "host3", "host4", "host5"))

    val parts = 2
    val shuffleMapRdd = new MyRDD(sc, parts, Nil).barrier().mapPartitions(iter => iter)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(parts))
    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep), tracker = mapOutputTracker)

    // Submit a reduce job that depends which will create a map stage
    submit(reduceRdd, (0 until parts).toArray)
    completeShuffleMapStageSuccessfully(0, 0, reduceRdd.partitions.length)
    val shuffleMapStage = scheduler.stageIdToStage(0).asInstanceOf[ShuffleMapStage]
    assert(!shuffleMapStage.shuffleDep.shuffleMergeAllowed)
  }

  test("SPARK-32920: metadata fetch failure should not unregister map status") {
    initPushBasedShuffleConfs(conf)
    val parts = 2
    val shuffleMapRdd = new MyRDD(sc, parts, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(parts))

    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, (0 until parts).toArray)
    assert(taskSets.length == 1)

    // Complete shuffle map stage successfully on hostA
    complete(taskSets(0), taskSets(0).tasks.zipWithIndex.map {
      case (task, _) =>
        (Success, makeMapStatus("hostA", parts))
    }.toSeq)

    assert(mapOutputTracker.getNumAvailableOutputs(shuffleDep.shuffleId) == parts)

    // Finish the first task
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(0), Success, makeMapStatus("hostA", parts)))

    // The second task fails with Metadata Failed exception.
    val metadataFetchFailedEx = new MetadataFetchFailedException(
      shuffleDep.shuffleId, 1, "metadata failure");
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(1), metadataFetchFailedEx.toTaskFailedReason, null))
    assert(mapOutputTracker.getNumAvailableOutputs(shuffleDep.shuffleId) == parts)
  }

  test("SPARK-32923: handle stage failure for indeterminate map stage with push-based shuffle") {
    initPushBasedShuffleConfs(conf)
    DAGSchedulerSuite.clearMergerLocs()
    DAGSchedulerSuite.addMergerLocs(Seq("host1", "host2", "host3", "host4", "host5"))
    val (shuffleId1, shuffleId2) = constructIndeterminateStageFetchFailed()

    // Check status for all failedStages
    val failedStages = scheduler.failedStages.toSeq
    assert(failedStages.map(_.id) == Seq(1, 2))
    // Shuffle blocks of "hostC" is lost, rollback to do a fully-retry.
    assert(failedStages.collect {
      case stage: ShuffleMapStage if stage.shuffleDep.shuffleId == shuffleId2 => stage
    }.head.findMissingPartitions() == Seq(0, 1))
    // The result stage is still waiting for its 2 tasks to complete
    assert(failedStages.collect {
      case stage: ResultStage => stage
    }.head.findMissingPartitions() == Seq(0, 1))
    // shuffleMergeId for indeterminate stages would start from 1
    assert(failedStages.collect {
      case stage: ShuffleMapStage => stage.shuffleDep.shuffleMergeId
    }.forall(x => x == 1))
    scheduler.resubmitFailedStages()

    // The first task of the `shuffleMapRdd2` failed with fetch failure
    runEvent(makeCompletionEvent(
      taskSets(3).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleId1, 0L, 0, 0, "ignored"),
      null))

    val newFailedStages = scheduler.failedStages.toSeq
    assert(newFailedStages.map(_.id) == Seq(0, 1))
    // shuffleMergeId for indeterminate failed stages should be increased
    assert(newFailedStages.filter(_.id == 0)
      .exists(_.asInstanceOf[ShuffleMapStage].shuffleDep.shuffleMergeId == 1))
    assert(newFailedStages.filter(_.id == 1)
      .exists(_.asInstanceOf[ShuffleMapStage].shuffleDep.shuffleMergeId == 2))
    scheduler.resubmitFailedStages()

    // First shuffle map stage resubmitted and reran all tasks.
    assert(taskSets(4).stageId == 0)
    assert(taskSets(4).stageAttemptId == 1)
    assert(taskSets(4).tasks.length == 2)

    // Finish all stage.
    completeShuffleMapStageSuccessfully(0, 1, 2)
    assert(mapOutputTracker.findMissingPartitions(shuffleId1) === Some(Seq.empty))
    // shuffleMergeId should be 1 for the attempt number 1 for stage 0
    assert(mapOutputTracker.shuffleStatuses.get(shuffleId1).forall(
      _.mergeStatuses.forall(x => x.shuffleMergeId == 1)))
    assert(mapOutputTracker.getNumAvailableMergeResults(shuffleId1) == 2)

    completeShuffleMapStageSuccessfully(1, 2, 2, Seq("hostC", "hostD"))
    assert(mapOutputTracker.findMissingPartitions(shuffleId2) === Some(Seq.empty))
    // shuffleMergeId should be 2 for the attempt number 2 for stage 1
    assert(mapOutputTracker.shuffleStatuses.get(shuffleId2).forall(
      _.mergeStatuses.forall(x => x.shuffleMergeId == 2)))
    assert(mapOutputTracker.getNumAvailableMergeResults(shuffleId2) == 2)

    complete(taskSets(6), Seq((Success, 11), (Success, 12)))

    // Job successful ended.
    assert(results === Map(0 -> 11, 1 -> 12))
  }

  test("SPARK-33701: check adaptive shuffle merge finalization triggered after" +
    " stage completion") {
    initPushBasedShuffleConfs(conf)
    conf.set(config.SHUFFLE_MERGER_LOCATIONS_MIN_STATIC_THRESHOLD, 3)
    DAGSchedulerSuite.clearMergerLocs()
    DAGSchedulerSuite.addMergerLocs(Seq("host1", "host2", "host3", "host4", "host5"))
    val parts = 2

    val shuffleMapRdd1 = new MyRDD(sc, parts, Nil)
    val shuffleDep1 = new ShuffleDependency(shuffleMapRdd1, new HashPartitioner(parts))
    val shuffleMapRdd2 = new MyRDD(sc, parts, Nil)
    val shuffleDep2 = new ShuffleDependency(shuffleMapRdd2, new HashPartitioner(parts))
    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep1, shuffleDep2),
      tracker = mapOutputTracker)

    // Submit a reduce job that depends which will create a map stage
    submit(reduceRdd, (0 until parts).toArray)

    val taskResults = taskSets(0).tasks.zipWithIndex.map {
      case (_, idx) =>
        (Success, makeMapStatus("host" + ('A' + idx).toChar, parts))
    }.toSeq
    for ((result, i) <- taskResults.zipWithIndex) {
      runEvent(makeCompletionEvent(taskSets(0).tasks(i), result._1, result._2))
    }
    // Verify finalize task is set with default delay of 10s and merge results are marked
    // for registration
    val shuffleStage1 = scheduler.stageIdToStage(0).asInstanceOf[ShuffleMapStage]
    assert(shuffleStage1.shuffleDep.shuffleMergeEnabled)
    val finalizeTask1 = shuffleStage1.shuffleDep.getFinalizeTask.get
      .asInstanceOf[DummyScheduledFuture]
    assert(finalizeTask1.delay == 10 && finalizeTask1.registerMergeResults)
    assert(shuffleStage1.shuffleDep.isShuffleMergeFinalizedMarked)

    complete(taskSets(1), taskSets(1).tasks.zipWithIndex.map {
      case (_, idx) =>
        (Success, makeMapStatus("host" + ('A' + idx).toChar, parts, 10))
    }.toSeq)
    val shuffleStage2 = scheduler.stageIdToStage(1).asInstanceOf[ShuffleMapStage]
    assert(shuffleStage2.shuffleDep.getFinalizeTask.nonEmpty)
    val finalizeTask2 = shuffleStage2.shuffleDep.getFinalizeTask.get
      .asInstanceOf[DummyScheduledFuture]
    assert(finalizeTask2.delay == 10 && finalizeTask2.registerMergeResults)

    assert(mapOutputTracker.
      getNumAvailableMergeResults(shuffleStage1.shuffleDep.shuffleId) == parts)
    assert(mapOutputTracker.
      getNumAvailableMergeResults(shuffleStage2.shuffleDep.shuffleId) == parts)
    completeNextResultStageWithSuccess(2, 0)
    assert(results === Map(0 -> 42, 1 -> 42))

    results.clear()
    assertDataStructuresEmpty()
  }

  test("SPARK-33701: check adaptive shuffle merge finalization triggered after minimum" +
    " threshold push complete") {
    initPushBasedShuffleConfs(conf)
    conf.set(config.PUSH_BASED_SHUFFLE_SIZE_MIN_SHUFFLE_SIZE_TO_WAIT, 10L)
    conf.set(config.SHUFFLE_MERGER_LOCATIONS_MIN_STATIC_THRESHOLD, 5)
    conf.set(config.PUSH_BASED_SHUFFLE_MIN_PUSH_RATIO, 0.5)
    DAGSchedulerSuite.clearMergerLocs()
    DAGSchedulerSuite.addMergerLocs(Seq("host1", "host2", "host3", "host4", "host5"))
    val parts = 4

    val shuffleMapRdd1 = new MyRDD(sc, parts, Nil)
    val shuffleDep1 = new ShuffleDependency(shuffleMapRdd1, new HashPartitioner(parts))
    val shuffleMapRdd2 = new MyRDD(sc, parts, Nil)
    val shuffleDep2 = new ShuffleDependency(shuffleMapRdd2, new HashPartitioner(parts))
    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep1, shuffleDep2),
      tracker = mapOutputTracker)

    // Submit a reduce job that depends which will create a map stage
    submit(reduceRdd, (0 until parts).toArray)

    val taskResults = taskSets(0).tasks.zipWithIndex.map {
      case (_, idx) =>
        (Success, makeMapStatus("host" + ('A' + idx).toChar, parts))
    }.toSeq

    runEvent(makeCompletionEvent(taskSets(0).tasks(0), taskResults(0)._1, taskResults(0)._2))
    runEvent(makeCompletionEvent(taskSets(0).tasks(1), taskResults(0)._1, taskResults(0)._2))

    val shuffleStage1 = scheduler.stageIdToStage(0).asInstanceOf[ShuffleMapStage]
    assert(shuffleStage1.shuffleDep.shuffleMergeEnabled)

    pushComplete(shuffleStage1.shuffleDep.shuffleId, 0, 0)
    pushComplete(shuffleStage1.shuffleDep.shuffleId, 0, 1)

    // Minimum push complete for 2 tasks, should have scheduled merge finalization
    val finalizeTask = shuffleStage1.shuffleDep.getFinalizeTask.get
      .asInstanceOf[DummyScheduledFuture]
    assert(finalizeTask.registerMergeResults && finalizeTask.delay == 0)

    runEvent(makeCompletionEvent(taskSets(0).tasks(2), taskResults(0)._1, taskResults(0)._2))
    runEvent(makeCompletionEvent(taskSets(0).tasks(3), taskResults(0)._1, taskResults(0)._2))

    completeShuffleMapStageSuccessfully(1, 0, parts)

    completeNextResultStageWithSuccess(2, 0)
    assert(results === Map(0 -> 42, 1 -> 42, 2 -> 42, 3 -> 42))

    results.clear()
    assertDataStructuresEmpty()
  }

  // Test the behavior of stage cancellation during the spark.shuffle.push.finalize.timeout
  // wait for shuffle merge finalization
  test("SPARK-33701: check adaptive shuffle merge finalization behavior with stage " +
    "cancellation for determinate and indeterminate stages during " +
    "spark.shuffle.push.finalize.timeout wait") {
    initPushBasedShuffleConfs(conf)
    conf.set(config.PUSH_BASED_SHUFFLE_SIZE_MIN_SHUFFLE_SIZE_TO_WAIT, 10L)
    conf.set(config.SHUFFLE_MERGER_LOCATIONS_MIN_STATIC_THRESHOLD, 5)
    conf.set(config.PUSH_BASED_SHUFFLE_MIN_PUSH_RATIO, 0.5)
    DAGSchedulerSuite.clearMergerLocs()
    DAGSchedulerSuite.addMergerLocs(Seq("host1", "host2", "host3", "host4", "host5"))
    val parts = 4

    scheduler = new MyDAGScheduler(
      sc,
      taskScheduler,
      sc.listenerBus,
      mapOutputTracker,
      blockManagerMaster,
      sc.env,
      shuffleMergeFinalize = false)
    dagEventProcessLoopTester = new DAGSchedulerEventProcessLoopTester(scheduler)

    // Determinate stage
    val shuffleMapRdd1 = new MyRDD(sc, parts, Nil)
    val shuffleDep1 = new ShuffleDependency(shuffleMapRdd1, new HashPartitioner(parts))
    val shuffleMapRdd2 = new MyRDD(sc, parts, Nil)
    val shuffleDep2 = new ShuffleDependency(shuffleMapRdd2, new HashPartitioner(parts))
    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep1, shuffleDep2),
      tracker = mapOutputTracker)

    // Submit a reduce job that depends which will create a map stage
    submit(reduceRdd, (0 until parts).toArray)

    val taskResults = taskSets(0).tasks.zipWithIndex.map {
      case (_, idx) =>
        (Success, makeMapStatus("host" + ('A' + idx).toChar, parts))
    }.toSeq

    for ((result, i) <- taskResults.zipWithIndex) {
      runEvent(makeCompletionEvent(taskSets(0).tasks(i), result._1, result._2))
    }
    val shuffleStage1 = scheduler.stageIdToStage(0).asInstanceOf[ShuffleMapStage]
    runEvent(StageCancelled(0, Option("Explicit cancel check")))
    scheduler.handleShuffleMergeFinalized(shuffleStage1, shuffleStage1.shuffleDep.shuffleMergeId)

    assert(shuffleStage1.shuffleDep.mergerLocs.nonEmpty)
    assert(shuffleStage1.shuffleDep.isShuffleMergeFinalizedMarked)
    assert(mapOutputTracker.
      getNumAvailableMergeResults(shuffleStage1.shuffleDep.shuffleId) == 4)

    // Indeterminate stage
    val shuffleMapIndeterminateRdd1 = new MyRDD(sc, parts, Nil, indeterminate = true)
    val shuffleIndeterminateDep1 = new ShuffleDependency(
      shuffleMapIndeterminateRdd1, new HashPartitioner(parts))
    val shuffleMapIndeterminateRdd2 = new MyRDD(sc, parts, Nil, indeterminate = true)
    val shuffleIndeterminateDep2 = new ShuffleDependency(
      shuffleMapIndeterminateRdd2, new HashPartitioner(parts))
    val reduceIndeterminateRdd = new MyRDD(sc, parts, List(
      shuffleIndeterminateDep1, shuffleIndeterminateDep2), tracker = mapOutputTracker)

    // Submit a reduce job that depends which will create a map stage
    submit(reduceIndeterminateRdd, (0 until parts).toArray)

    val indeterminateResults = taskSets(0).tasks.zipWithIndex.map {
      case (_, idx) =>
        (Success, makeMapStatus("host" + ('A' + idx).toChar, parts))
    }.toSeq

    for ((result, i) <- indeterminateResults.zipWithIndex) {
      runEvent(makeCompletionEvent(taskSets(0).tasks(i), result._1, result._2))
    }

    val shuffleIndeterminateStage = scheduler.stageIdToStage(3).asInstanceOf[ShuffleMapStage]
    assert(shuffleIndeterminateStage.isStaticallyIndeterminate)
    scheduler.handleShuffleMergeFinalized(shuffleIndeterminateStage, 2)
    assert(shuffleIndeterminateStage.shuffleDep.shuffleMergeEnabled)
    assert(!shuffleIndeterminateStage.shuffleDep.isShuffleMergeFinalizedMarked)
  }

  // With Adaptive shuffle merge finalization, once minimum shuffle pushes complete after stage
  // completion, the existing shuffle merge finalization task with
  // delay = spark.shuffle.push.finalize.timeout should be replaced with a new shuffle merge
  // finalization task with delay = 0
  test("SPARK-33701: check adaptive shuffle merge finalization with minimum pushes complete" +
    " after the stage completion replacing the finalize task with delay = 0") {
    initPushBasedShuffleConfs(conf)
    conf.set(config.PUSH_BASED_SHUFFLE_SIZE_MIN_SHUFFLE_SIZE_TO_WAIT, 10L)
    conf.set(config.SHUFFLE_MERGER_LOCATIONS_MIN_STATIC_THRESHOLD, 5)
    conf.set(config.PUSH_BASED_SHUFFLE_MIN_PUSH_RATIO, 0.5)
    DAGSchedulerSuite.clearMergerLocs()
    DAGSchedulerSuite.addMergerLocs(Seq("host1", "host2", "host3", "host4", "host5"))
    val parts = 4

    scheduler = new MyDAGScheduler(
      sc,
      taskScheduler,
      sc.listenerBus,
      mapOutputTracker,
      blockManagerMaster,
      sc.env,
      shuffleMergeFinalize = false)
    dagEventProcessLoopTester = new DAGSchedulerEventProcessLoopTester(scheduler)

    // Determinate stage
    val shuffleMapRdd1 = new MyRDD(sc, parts, Nil)
    val shuffleDep1 = new ShuffleDependency(shuffleMapRdd1, new HashPartitioner(parts))
    val shuffleMapRdd2 = new MyRDD(sc, parts, Nil)
    val shuffleDep2 = new ShuffleDependency(shuffleMapRdd2, new HashPartitioner(parts))
    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep1, shuffleDep2),
      tracker = mapOutputTracker)

    // Submit a reduce job that depends which will create a map stage
    submit(reduceRdd, (0 until parts).toArray)

    val taskResults = taskSets(0).tasks.zipWithIndex.map {
      case (_, idx) =>
        (Success, makeMapStatus("host" + ('A' + idx).toChar, parts))
    }.toSeq

    for ((result, i) <- taskResults.zipWithIndex) {
      runEvent(makeCompletionEvent(taskSets(0).tasks(i), result._1, result._2))
    }
    val shuffleStage1 = scheduler.stageIdToStage(0).asInstanceOf[ShuffleMapStage]
    assert(shuffleStage1.shuffleDep.shuffleMergeEnabled)
    assert(!shuffleStage1.shuffleDep.isShuffleMergeFinalizedMarked)
    val finalizeTask1 = shuffleStage1.shuffleDep.getFinalizeTask.get.
      asInstanceOf[DummyScheduledFuture]
    assert(finalizeTask1.delay == 10 && finalizeTask1.registerMergeResults)

    // Minimum shuffle pushes complete, replace the finalizeTask with delay = 10
    // with a finalizeTask with delay = 0
    pushComplete(shuffleStage1.shuffleDep.shuffleId, 0, 0)
    pushComplete(shuffleStage1.shuffleDep.shuffleId, 0, 1)

    // Existing finalizeTask with delay = 10 should be replaced with finalizeTask
    // with delay = 0
    val finalizeTask2 = shuffleStage1.shuffleDep.getFinalizeTask.get.
      asInstanceOf[DummyScheduledFuture]
    assert(finalizeTask2.delay == 0 && finalizeTask2.registerMergeResults)
  }

  test("SPARK-34826: Adaptively fetch shuffle mergers") {
    initPushBasedShuffleConfs(conf)
    conf.set(config.SHUFFLE_MERGER_LOCATIONS_MIN_STATIC_THRESHOLD, 2)
    DAGSchedulerSuite.clearMergerLocs()
    DAGSchedulerSuite.addMergerLocs(Seq("host1"))
    val parts = 2

    val shuffleMapRdd = new MyRDD(sc, parts, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(parts))
    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep), tracker = mapOutputTracker)

    // Submit a reduce job that depends which will create a map stage
    submit(reduceRdd, (0 until parts).toArray)

    runEvent(makeCompletionEvent(
      taskSets(0).tasks(0), Success, makeMapStatus("hostA", parts),
      Seq.empty, Array.empty, createFakeTaskInfoWithId(0)))

    val shuffleStage1 = scheduler.stageIdToStage(0).asInstanceOf[ShuffleMapStage]
    assert(!shuffleStage1.shuffleDep.shuffleMergeEnabled)
    assert(mapOutputTracker.getShufflePushMergerLocations(0).isEmpty)

    DAGSchedulerSuite.addMergerLocs(Seq("host2", "host3"))

    // host2 executor added event to trigger registering of shuffle merger locations
    // as shuffle mergers are tracked separately for test
    runEvent(ExecutorAdded("exec2", "host2"))

    // Check if new shuffle merger locations are available for push or not
    assert(mapOutputTracker.getShufflePushMergerLocations(0).size == 2)
    assert(shuffleStage1.shuffleDep.getMergerLocs.size == 2)

    // Complete remaining tasks in ShuffleMapStage 0
    runEvent(makeCompletionEvent(taskSets(0).tasks(1), Success,
      makeMapStatus("host1", parts), Seq.empty, Array.empty, createFakeTaskInfoWithId(1)))

    completeNextResultStageWithSuccess(1, 0)
    assert(results === Map(0 -> 42, 1 -> 42))

    results.clear()
    assertDataStructuresEmpty()
  }

  test("SPARK-34826: Adaptively fetch shuffle mergers with stage retry") {
    initPushBasedShuffleConfs(conf)
    conf.set(config.SHUFFLE_MERGER_LOCATIONS_MIN_STATIC_THRESHOLD, 2)
    DAGSchedulerSuite.clearMergerLocs()
    DAGSchedulerSuite.addMergerLocs(Seq("host1"))
    val parts = 2

    val shuffleMapRdd1 = new MyRDD(sc, parts, Nil)
    val shuffleDep1 = new ShuffleDependency(shuffleMapRdd1, new HashPartitioner(parts))
    val shuffleMapRdd2 = new MyRDD(sc, parts, Nil)
    val shuffleDep2 = new ShuffleDependency(shuffleMapRdd2, new HashPartitioner(parts))
    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep1, shuffleDep2),
      tracker = mapOutputTracker)

    // Submit a reduce job that depends which will create a map stage
    submit(reduceRdd, (0 until parts).toArray)

    val taskResults = taskSets(0).tasks.zipWithIndex.map {
      case (_, idx) =>
        (Success, makeMapStatus("host" + idx, parts))
    }.toSeq

    val shuffleStage1 = scheduler.stageIdToStage(0).asInstanceOf[ShuffleMapStage]
    DAGSchedulerSuite.addMergerLocs(Seq("host2", "host3"))
    // host2 executor added event to trigger registering of shuffle merger locations
    // as shuffle mergers are tracked separately for test
    runEvent(ExecutorAdded("exec2", "host2"))
    // Check if new shuffle merger locations are available for push or not
    assert(mapOutputTracker.getShufflePushMergerLocations(0).size == 2)
    assert(shuffleStage1.shuffleDep.getMergerLocs.size == 2)
    val mergerLocsBeforeRetry = shuffleStage1.shuffleDep.getMergerLocs

    // Clear merger locations to check if new mergers are not getting set for the
    // retry of determinate stage
    DAGSchedulerSuite.clearMergerLocs()

    // Remove MapStatus on one of the host before the stage ends to trigger
    // a scenario where stage 0 needs to be resubmitted upon finishing all tasks.
    // Merge finalization should be scheduled in this case.
    for ((result, i) <- taskResults.zipWithIndex) {
      if (i == taskSets(0).tasks.length - 1) {
        mapOutputTracker.removeOutputsOnHost("host0")
      }
      runEvent(makeCompletionEvent(taskSets(0).tasks(i), result._1, result._2))
    }
    assert(shuffleStage1.shuffleDep.isShuffleMergeFinalizedMarked)

    DAGSchedulerSuite.addMergerLocs(Seq("host4", "host5"))
    // host4 executor added event shouldn't reset merger locations given merger locations
    // are already set
    runEvent(ExecutorAdded("exec4", "host4"))

    // Successfully completing the retry of stage 0.
    complete(taskSets(2), taskSets(2).tasks.zipWithIndex.map {
      case (_, idx) =>
        (Success, makeMapStatus("host" + idx, parts))
    }.toSeq)

    assert(shuffleStage1.shuffleDep.shuffleMergeId == 0)
    assert(shuffleStage1.shuffleDep.getMergerLocs.size == 2)
    assert(shuffleStage1.shuffleDep.isShuffleMergeFinalizedMarked)
    val newMergerLocs =
      scheduler.stageIdToStage(0).asInstanceOf[ShuffleMapStage].shuffleDep.getMergerLocs
    assert(mergerLocsBeforeRetry.sortBy(_.host) === newMergerLocs.sortBy(_.host))
    val shuffleStage2 = scheduler.stageIdToStage(1).asInstanceOf[ShuffleMapStage]
    complete(taskSets(1), taskSets(1).tasks.zipWithIndex.map {
      case (_, idx) =>
        (Success, makeMapStatus("host" + idx, parts, 10))
    }.toSeq)
    assert(shuffleStage2.shuffleDep.getMergerLocs.size == 2)
    completeNextResultStageWithSuccess(2, 0)
    assert(results === Map(0 -> 42, 1 -> 42))

    results.clear()
    assertDataStructuresEmpty()
  }

  test("SPARK-34826: Adaptively fetch shuffle mergers with stage retry for indeterminate stage") {
    initPushBasedShuffleConfs(conf)
    conf.set(config.SHUFFLE_MERGER_LOCATIONS_MIN_STATIC_THRESHOLD, 2)
    DAGSchedulerSuite.clearMergerLocs()
    DAGSchedulerSuite.addMergerLocs(Seq("host1"))
    val parts = 2

    val shuffleMapRdd1 = new MyRDD(sc, parts, Nil, indeterminate = true)
    val shuffleDep1 = new ShuffleDependency(shuffleMapRdd1, new HashPartitioner(parts))
    val shuffleMapRdd2 = new MyRDD(sc, parts, Nil, indeterminate = true)
    val shuffleDep2 = new ShuffleDependency(shuffleMapRdd2, new HashPartitioner(parts))
    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep1, shuffleDep2),
      tracker = mapOutputTracker)

    // Submit a reduce job that depends which will create a map stage
    submit(reduceRdd, (0 until parts).toArray)

    val taskResults = taskSets(0).tasks.zipWithIndex.map {
      case (_, idx) =>
        (Success, makeMapStatus("host" + idx, parts))
    }.toSeq

    val shuffleStage1 = scheduler.stageIdToStage(0).asInstanceOf[ShuffleMapStage]
    DAGSchedulerSuite.addMergerLocs(Seq("host2", "host3"))
    // host2 executor added event to trigger registering of shuffle merger locations
    // as shuffle mergers are tracked separately for test
    runEvent(ExecutorAdded("exec2", "host2"))
    // Check if new shuffle merger locations are available for push or not
    assert(mapOutputTracker.getShufflePushMergerLocations(0).size == 2)
    assert(shuffleStage1.shuffleDep.getMergerLocs.size == 2)
    val mergerLocsBeforeRetry = shuffleStage1.shuffleDep.getMergerLocs

    // Clear merger locations to check if new mergers are getting set for the
    // retry of indeterminate stage
    DAGSchedulerSuite.clearMergerLocs()

    // Remove MapStatus on one of the host before the stage ends to trigger
    // a scenario where stage 0 needs to be resubmitted upon finishing all tasks.
    // Merge finalization should be scheduled in this case.
    for ((result, i) <- taskResults.zipWithIndex) {
      if (i == taskSets(0).tasks.length - 1) {
        mapOutputTracker.removeOutputsOnHost("host0")
      }
      runEvent(makeCompletionEvent(taskSets(0).tasks(i), result._1, result._2))
    }

    // Indeterminate stage should recompute all partitions, hence
    // isShuffleMergeFinalizedMarked should be false here
    assert(!shuffleStage1.shuffleDep.isShuffleMergeFinalizedMarked)

    DAGSchedulerSuite.addMergerLocs(Seq("host4", "host5"))
    // host4 executor added event should reset merger locations given merger locations
    // are already reset
    runEvent(ExecutorAdded("exec4", "host4"))
    assert(shuffleStage1.shuffleDep.getMergerLocs.size == 2)
    // Successfully completing the retry of stage 0.
    complete(taskSets(2), taskSets(2).tasks.zipWithIndex.map {
      case (_, idx) =>
        (Success, makeMapStatus("host" + idx, parts))
    }.toSeq)

    assert(shuffleStage1.shuffleDep.shuffleMergeId == 1)
    assert(shuffleStage1.shuffleDep.isShuffleMergeFinalizedMarked)
    val newMergerLocs =
      scheduler.stageIdToStage(0).asInstanceOf[ShuffleMapStage].shuffleDep.getMergerLocs
    assert(mergerLocsBeforeRetry.sortBy(_.host) !== newMergerLocs.sortBy(_.host))
    val shuffleStage2 = scheduler.stageIdToStage(1).asInstanceOf[ShuffleMapStage]
    complete(taskSets(1), taskSets(1).tasks.zipWithIndex.map {
      case (_, idx) =>
        (Success, makeMapStatus("host" + idx, parts, 10))
    }.toSeq)
    assert(shuffleStage2.shuffleDep.getMergerLocs.size == 2)
    completeNextResultStageWithSuccess(2, 0)
    assert(results === Map(0 -> 42, 1 -> 42))

    results.clear()
    assertDataStructuresEmpty()
  }

  test("SPARK-38987: corrupted merged shuffle block FetchFailure should unregister merge results") {
    initPushBasedShuffleConfs(conf)
    DAGSchedulerSuite.clearMergerLocs()
    DAGSchedulerSuite.addMergerLocs(Seq("host1", "host2", "host3", "host4", "host5"))

    scheduler = new MyDAGScheduler(
      sc,
      taskScheduler,
      sc.listenerBus,
      mapOutputTracker,
      blockManagerMaster,
      sc.env,
      shuffleMergeFinalize = false,
      shuffleMergeRegister = false)
    dagEventProcessLoopTester = new DAGSchedulerEventProcessLoopTester(scheduler)

    val parts = 2
    val shuffleMapRdd = new MyRDD(sc, parts, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(parts))
    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep), tracker = mapOutputTracker)

    // Submit a reduce job that depends which will create a map stage
    submit(reduceRdd, (0 until parts).toArray)

    val shuffleMapStage = scheduler.stageIdToStage(0).asInstanceOf[ShuffleMapStage]
    scheduler.handleRegisterMergeStatuses(shuffleMapStage,
      Seq((0, makeMergeStatus("hostA", shuffleDep.shuffleMergeId, isShufflePushMerger = true))))
    scheduler.handleShuffleMergeFinalized(shuffleMapStage,
      shuffleMapStage.shuffleDep.shuffleMergeId)
    scheduler.handleRegisterMergeStatuses(shuffleMapStage,
      Seq((1, makeMergeStatus("hostA", shuffleDep.shuffleMergeId, isShufflePushMerger = true))))

    assert(mapOutputTracker.getNumAvailableMergeResults(shuffleDep.shuffleId) == 1)

    // Complete shuffle map stage with FetchFailed on hostA
    complete(taskSets(0), taskSets(0).tasks.zipWithIndex.map {
      case (task, _) =>
        (FetchFailed(
          makeBlockManagerId("hostA", execId = Some(BlockManagerId.SHUFFLE_MERGER_IDENTIFIER)),
          shuffleDep.shuffleId, -1L, -1, 0, "corruption fetch failure"), null)
    }.toSeq)
    assert(mapOutputTracker.getNumAvailableMergeResults(shuffleDep.shuffleId) == 0)
  }

  test("SPARK-38987: All shuffle outputs for a shuffle push" +
    " merger executor should be cleaned up on a fetch failure when" +
    "spark.files.fetchFailure.unRegisterOutputOnHost is true") {
    initPushBasedShuffleConfs(conf)
    conf.set("spark.files.fetchFailure.unRegisterOutputOnHost", "true")

    val shuffleMapRdd = new MyRDD(sc, 3, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(3))
    val shuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 3, List(shuffleDep), tracker = mapOutputTracker)

    submit(reduceRdd, Array(0, 1, 2))
    // Map stage completes successfully,
    // two tasks are run on an executor on hostA and one on an executor on hostB
    completeShuffleMapStageSuccessfully(0, 0, 3, Seq("hostA", "hostA", "hostB"))
    // Now the executor on hostA is lost
    runEvent(ExecutorLost(BlockManagerId.SHUFFLE_MERGER_IDENTIFIER,
      ExecutorExited(-100, false, "Container marked as failed")))

    // Shuffle push merger executor should not be removed and the shuffle files are not unregistered
    verify(blockManagerMaster, times(0))
      .removeExecutorAsync(BlockManagerId.SHUFFLE_MERGER_IDENTIFIER)
    verify(mapOutputTracker,
      times(0)).removeOutputsOnExecutor(BlockManagerId.SHUFFLE_MERGER_IDENTIFIER, true)

    // Now a fetch failure from the lost executor occurs
    complete(taskSets(1), Seq(
      (FetchFailed(BlockManagerId(BlockManagerId.SHUFFLE_MERGER_IDENTIFIER, "hostA", 12345),
        shuffleId, 0L, 0, 0, "ignored"), null)
    ))

    // Verify that we are not removing the executor,
    // and that we are only removing the outputs on the host
    verify(blockManagerMaster, times(0))
      .removeExecutorAsync(BlockManagerId.SHUFFLE_MERGER_IDENTIFIER)
    verify(blockManagerMaster, times(1)).removeShufflePushMergerLocation("hostA")
    verify(mapOutputTracker,
      times(1)).removeOutputsOnHost("hostA", true, Some(shuffleId), false)

    // There should be no map statuses or merge statuses on the host
    val shuffleStatuses = mapOutputTracker.shuffleStatuses(shuffleId)
    val mapStatuses = shuffleStatuses.mapStatuses
    val mergeStatuses = shuffleStatuses.mergeStatuses
    assert(mapStatuses.count(_ != null) === 1)
    assert(mapStatuses.count(s => s != null
      && s.location.executorId == BlockManagerId.SHUFFLE_MERGER_IDENTIFIER) === 0)
    assert(mergeStatuses.count(s => s != null
      && s.location.executorId == BlockManagerId.SHUFFLE_MERGER_IDENTIFIER) === 0)
    // hostB-exec should still have its shuffle files
    assert(mapStatuses.count(s => s != null && s.location.executorId == "hostB-exec") === 1)
  }

  /**
   * In this test, we simulate a job where some tasks in a stage fail, and it triggers the retry
   * of the task in its previous stage. The two attempts of the same task in the previous stage
   * produce different shuffle checksums.
   */
  test("Tasks that produce different checksum across retries") {
    setupStageAbortTest(sc)

    val parts = 8
    val shuffleMapRdd = new MyRDD(sc, parts, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(parts))
    val reduceRdd = new MyRDD(sc, parts, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, (0 until parts).toArray)

    // Complete stage 0 and then fail stage 1, and tasks in stage 0 produce a checksum of 100.
    completeShuffleMapStageSuccessfully(0, 0, numShufflePartitions = parts, checksumVal = 100)
    completeNextStageWithFetchFailure(1, 0, shuffleDep)

    // Resubmit and confirm that now all is well.
    scheduler.resubmitFailedStages()
    assert(scheduler.runningStages.nonEmpty)
    assert(!ended)

    // Complete stage 0 and then stage 1, and the retried task in stage 0 produces a different
    // checksum of 200.
    completeShuffleMapStageSuccessfully(0, 1, numShufflePartitions = parts, checksumVal = 200)
    completeNextResultStageWithSuccess(1, 1)

    // Confirm job finished successfully.
    sc.listenerBus.waitUntilEmpty()
    assert(ended)
    assert(results == (0 until parts).map { idx => idx -> 42 }.toMap)
    assert(
      mapOutputTracker.shuffleStatuses(shuffleDep.shuffleId).checksumMismatchIndices.size == 1)
    assertDataStructuresEmpty()
    mapOutputTracker.unregisterShuffle(shuffleDep.shuffleId)
  }

  Seq(true, false).foreach { registerMergeResults =>
    test("SPARK-40096: Send finalize events even if shuffle merger blocks indefinitely " +
      s"with registerMergeResults is ${registerMergeResults}") {
      initPushBasedShuffleConfs(conf)

      sc.conf.set("spark.shuffle.push.results.timeout", "1s")
      val scheduler = new DAGScheduler(
        sc,
        taskScheduler,
        sc.listenerBus,
        mapOutputTracker,
        blockManagerMaster,
        sc.env)

      val mergerLocs = Seq(makeBlockManagerId("hostA"), makeBlockManagerId("hostB"))
      val timeoutSecs = 1
      val sendRequestsLatch = new CountDownLatch(mergerLocs.size)
      val completeLatch = new CountDownLatch(mergerLocs.size)
      val canSendRequestLatch = new CountDownLatch(1)

      val blockStoreClient = mock(classOf[ExternalBlockStoreClient])
      val blockStoreClientField = classOf[BlockManager].getDeclaredField("blockStoreClient")
      blockStoreClientField.setAccessible(true)
      blockStoreClientField.set(sc.env.blockManager, blockStoreClient)

      val sentHosts = JCollections.synchronizedList(new JArrayList[String]())
      var hostAInterrupted = false
      doAnswer { (invoke: InvocationOnMock) =>
        val host = invoke.getArgument[String](0)
        try {
          if (host == "hostA") {
            sendRequestsLatch.countDown()
            canSendRequestLatch.await(timeoutSecs * 5, TimeUnit.SECONDS)
            // should not reach here, will get interrupted by DAGScheduler
            sentHosts.add(host)
          } else {
            sentHosts.add(host)
            sendRequestsLatch.countDown()
          }
        } catch {
          case _: InterruptedException => hostAInterrupted = true
        } finally {
          completeLatch.countDown()
        }
      }.when(blockStoreClient).finalizeShuffleMerge(any(), any(), any(), any(), any())

      val shuffleMapRdd = new MyRDD(sc, 1, Nil)
      val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
      shuffleDep.setMergerLocs(mergerLocs)
      val shuffleStage = scheduler.createShuffleMapStage(shuffleDep, 0)

      scheduler.finalizeShuffleMerge(shuffleStage, registerMergeResults)
      sendRequestsLatch.await()
      verify(blockStoreClient, times(2))
        .finalizeShuffleMerge(any(), any(), any(), any(), any())
      assert(1 == sentHosts.size())
      assert(sentHosts.asScala.toSeq === Seq("hostB"))
      completeLatch.await()
      assert(hostAInterrupted)
    }
  }

  test("SPARK-40082: recomputation of shuffle map stage with no pending partitions should " +
    "finalize the stage") {

    initPushBasedShuffleConfs(conf)
    conf.set(config.SHUFFLE_MERGER_LOCATIONS_MIN_STATIC_THRESHOLD, 3)
    DAGSchedulerSuite.clearMergerLocs()
    DAGSchedulerSuite.addMergerLocs(Seq("host1", "host2", "host3"))

    val rddA = new MyRDD(sc, 2, Nil)
    val shuffleDepA = new ShuffleDependency(rddA, new HashPartitioner(2))
    val shuffleIdA = shuffleDepA.shuffleId

    val rddB = new MyRDD(sc, 2, List(shuffleDepA), tracker = mapOutputTracker)
    val shuffleDepB = new ShuffleDependency(rddB, new HashPartitioner(2))

    val rddC = new MyRDD(sc, 2, List(shuffleDepB), tracker = mapOutputTracker)

    // stage0
    submitMapStage(shuffleDepA)

    completeShuffleMapStageSuccessfully(0, 0, 2, Seq("hostA", "hostB"))

    // stage2
    submitMapStage(shuffleDepB)

    sc.listenerBus.waitUntilEmpty()

    var taskIdCount = 2
    def createTaskInfo(speculative: Boolean): TaskInfo = {
      val taskInfo =
        new TaskInfo(taskIdCount, 0, 0, 0, 0L, "", "hostC", TaskLocality.ANY, speculative)
      taskIdCount += 1
      taskInfo
    }

    // stage2`s task0 Fetch failed
    val uncompressedSizes = createArray(2, 2L)
    runEvent(makeCompletionEvent(
      taskSets(1).tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), shuffleIdA, 0L, 0, 0,
        "Fetch failure of task: stageId=1, stageAttempt=0, partitionId=0"),
      result = null, Seq.empty, Array.empty, createTaskInfo(false)))

    // long running task complete
    runEvent(makeCompletionEvent(taskSets(1).tasks(1), Success,
      result = MapStatus(BlockManagerId("hostC-exec1", "hostC", 44399),
        uncompressedSizes, mapTaskId = taskIdCount),
      Seq.empty, Array.empty, createTaskInfo(false)))
    runEvent(makeCompletionEvent(taskSets(1).tasks(0), Success,
      result = MapStatus(BlockManagerId("hostD-exec1", "hostD", 44400),
        uncompressedSizes, mapTaskId = taskIdCount),
      Seq.empty, Array.empty, createTaskInfo(true)))


    sc.listenerBus.waitUntilEmpty()

    // stage2 can not be shuffleMergeFinalized
    assert(!shuffleDepB.shuffleMergeFinalized)

    // stage2`s tasks have all completed
    val shuffleStageB = scheduler.stageIdToStage(2).asInstanceOf[ShuffleMapStage]
    assert(shuffleStageB.pendingPartitions.isEmpty)

    // wait resubmit
    sc.listenerBus.waitUntilEmpty()
    Thread.sleep(DAGScheduler.RESUBMIT_TIMEOUT * 2)
    dagEventProcessLoopTester.runEvents()

    // stage0 retry
    val stage0Retry = taskSets.filter(_.stageId == 1)
    assert(stage0Retry.size === 1)
    runEvent(makeCompletionEvent(stage0Retry.head.tasks(0), Success,
      result = MapStatus(BlockManagerId("hostE-exec1", "hostE", 44401),
        uncompressedSizes, mapTaskId = taskIdCount)))

    // wait stage2 resubmit
    sc.listenerBus.waitUntilEmpty()

    // stage2 should be shuffleMergeFinalized
    assert(shuffleDepB.shuffleMergeFinalized)
  }

  for (pushBasedShuffleEnabled <- Seq(true, false)) {
    test("SPARK-40082: recomputation of shuffle map stage with no pending partitions should " +
      s"finalize the stage. pushBasedShuffleEnabled = $pushBasedShuffleEnabled") {

      if (pushBasedShuffleEnabled) {
        initPushBasedShuffleConfs(conf)
        DAGSchedulerSuite.clearMergerLocs()
        DAGSchedulerSuite.addMergerLocs(Seq("host1", "host2", "host3", "host4", "host5"))
      }

      var taskIdCount = 0

      var completedStage: List[Int] = Nil
      val listener = new SparkListener() {
        override def onStageCompleted(event: SparkListenerStageCompleted): Unit = {
          completedStage = completedStage :+ event.stageInfo.stageId
        }
      }
      sc.addSparkListener(listener)

      val fetchFailParentPartition = 0

      val shuffleMapRdd0 = new MyRDD(sc, 2, Nil)
      val shuffleDep0 = new ShuffleDependency(shuffleMapRdd0, new HashPartitioner(2))

      val shuffleMapRdd1 = new MyRDD(sc, 2, List(shuffleDep0), tracker = mapOutputTracker)
      val shuffleDep1 = new ShuffleDependency(shuffleMapRdd1, new HashPartitioner(2))

      val reduceRdd = new MyRDD(sc, 2, List(shuffleDep1), tracker = mapOutputTracker)

      // submit the initial mapper stage, generate shuffle output for first reducer stage.
      submitMapStage(shuffleDep0)

      // Map stage completes successfully,
      completeShuffleMapStageSuccessfully(0, 0, 3, Seq("hostA", "hostB"))
      taskIdCount += 2
      sc.listenerBus.waitUntilEmpty()
      assert(completedStage === List(0))

      // Now submit the first reducer stage
      submitMapStage(shuffleDep1)

      def createTaskInfo(speculative: Boolean): TaskInfo = {
        val taskInfo = new TaskInfo(
          taskId = taskIdCount,
          index = 0,
          attemptNumber = 0,
          partitionId = 0,
          launchTime = 0L,
          executorId = "",
          host = "hostC",
          TaskLocality.ANY,
          speculative = speculative)
        taskIdCount += 1
        taskInfo
      }

      val normalTask = createTaskInfo(speculative = false);
      val speculativeTask = createTaskInfo(speculative = true)

      // fail task 1.0 due to FetchFailed, and make 1.1 succeed.
      runEvent(makeCompletionEvent(taskSets(1).tasks(0),
        FetchFailed(makeBlockManagerId("hostA"), shuffleDep0.shuffleId, normalTask.taskId,
          fetchFailParentPartition, normalTask.index, "ignored"),
        result = null,
        Seq.empty,
        Array.empty,
        normalTask))

      // Make the speculative task succeed after initial task has failed
      val uncompressedSizes = createArray(2, 2L)
      runEvent(makeCompletionEvent(taskSets(1).tasks(0), Success,
        result = MapStatus(BlockManagerId("hostD-exec1", "hostD", 34512),
          uncompressedSizes, mapTaskId = speculativeTask.taskId),
        taskInfo = speculativeTask))

      // The second task, for partition 1 succeeds as well.
      runEvent(makeCompletionEvent(taskSets(1).tasks(1), Success,
        result = MapStatus(BlockManagerId("hostE-exec2", "hostE", 23456),
          createArray(2, 2L), mapTaskId = taskIdCount)))
      taskIdCount += 1

      sc.listenerBus.waitUntilEmpty()
      assert(completedStage === List(0, 2))

      // the stages will now get resubmitted due to the failure
      Thread.sleep(DAGScheduler.RESUBMIT_TIMEOUT * 2)
      dagEventProcessLoopTester.runEvents()

      // parent map stage resubmitted
      assert(scheduler.runningStages.size === 1)
      val mapStage = scheduler.runningStages.head

      // Stage 1 is same as Stage 0 - but created for the ShuffleMapTask 2, as it is a
      // different job
      assert(mapStage.id === 1)
      assert(mapStage.latestInfo.failureReason.isEmpty)
      // only the partition reported in fetch failure is resubmitted
      assert(mapStage.latestInfo.numTasks === 1)

      val stage0Retry = taskSets.filter(_.stageId == 1)
      assert(stage0Retry.size === 1)
      // make the original task succeed
      runEvent(makeCompletionEvent(stage0Retry.head.tasks(fetchFailParentPartition), Success,
        result = MapStatus(BlockManagerId("hostF-exec1", "hostF", 12345),
          createArray(2, 2L), mapTaskId = taskIdCount)))
      Thread.sleep(DAGScheduler.RESUBMIT_TIMEOUT * 2)
      dagEventProcessLoopTester.runEvents()

      // The retries should succeed
      sc.listenerBus.waitUntilEmpty()
      assert(completedStage === List(0, 2, 1, 2))

      // Now submit the entire dag again
      // This will add 3 new stages.
      submit(reduceRdd, Array(0, 1))
      Thread.sleep(DAGScheduler.RESUBMIT_TIMEOUT * 2)
      dagEventProcessLoopTester.runEvents()

      // Only the last stage needs to execute, and those tasks - so completed stages should not
      // change.
      sc.listenerBus.waitUntilEmpty()

      assert(completedStage === List(0, 2, 1, 2))

      // All other stages should be done, and only the final stage should be waiting
      assert(scheduler.runningStages.size === 1)
      assert(scheduler.runningStages.head.id === 5)
      assert(taskSets.count(_.stageId == 5) === 1)

      complete(taskSets.filter(_.stageId == 5).head, Seq((Success, 1), (Success, 2)))

      sc.listenerBus.waitUntilEmpty()
      assert(completedStage === List(0, 2, 1, 2, 5))
    }
  }

  test("SPARK-42577: fail the job if a shuffle map stage attempts beyond the limitation") {
    setupStageAbortTest(sc)
    doAnswer(_ => 2).when(scheduler).maxStageAttempts

    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(1))
    val shuffleId = shuffleDep.shuffleId
    val reduceRdd = new MyRDD(sc, 1, List(shuffleDep), tracker = mapOutputTracker)
    submit(reduceRdd, Array(0))

    // Stage 0 got scheduled with 2 tasks.
    assert(taskSets.size === 1 && taskSets(0).tasks.length === 2)
    assert(taskSets(0).stageId === 0)
    val stage0 = scheduler.stageIdToStage(0)

    // Task 0 of stage 0 finished successfully on hostA and then executor on hostA got killed and
    // shuffle data got lost. Then task 1 of stage 0 finished successfully on hostB.  Stage 0 will
    // be resubmitted due to shuffle data lost.
    runEvent(makeCompletionEvent(taskSets(0).tasks(0), Success,
      makeMapStatus("hostA", reduces = 1, mapTaskId = 0),
      Seq.empty, Array.empty, createFakeTaskInfoWithId(0)))
    runEvent(ExecutorLost("hostA-exec", ExecutorKilled))
    runEvent(makeCompletionEvent(taskSets(0).tasks(1), Success,
      makeMapStatus("hostB", reduces = 1, mapTaskId = 1),
      Seq.empty, Array.empty, createFakeTaskInfoWithId(1)))
    assert(taskSets.size === 2 && taskSets(1).tasks.length === 1)
    assert(taskSets(1).stageId === 0 && taskSets(1).stageAttemptId === 1)

    // Executor on hostB got killed so that shuffle data from task 1 will be lost, after the
    // resubmitted task completes stage 0 will be resubmitted again due to shuffle data missing.
    // While because of the 2 times stage max attempts limitation, the job should be aborted.
    runEvent(ExecutorLost("hostB-exec", ExecutorKilled))
    runEvent(makeCompletionEvent(taskSets(1).tasks(0), Success,
      makeMapStatus("hostC", reduces = 1, mapTaskId = 2),
      Seq.empty, Array.empty, createFakeTaskInfoWithId(2)))

    // Stage should have been aborted and removed from running stages
    assertDataStructuresEmpty()
    sc.listenerBus.waitUntilEmpty()
    assert(ended)

    val expectedMsg = s"$stage0 (name=${stage0.name}) has been resubmitted for the maximum " +
      s"allowable number of times: 2, which is the max value of " +
      s"config `spark.stage.maxAttempts` and `spark.stage.maxConsecutiveAttempts`."

    jobResult match {
      case JobFailed(reason) =>
        assert(reason.getMessage.contains(expectedMsg))
      case other => fail(s"expected JobFailed, not $other")
    }
  }

  test("SPARK-56496: maxStageAttempts enforced in failure path when " +
    "consecutive limit not reached") {
    // Verify that maxStageAttempts is checked in the failure-handling path (not only in
    // submitStage), so the stage is aborted as soon as the total-attempts ceiling is hit
    // even when the consecutive-failure counter has been cleared by an intervening success.
    setupStageAbortTest(sc)
    doAnswer(_ => 5).when(scheduler).maxStageAttempts

    // 3-stage pipeline: stage 0 -> stage 1 -> stage 2 (result)
    val shuffleOneRdd = new MyRDD(sc, 2, Nil).cache()
    val shuffleDepOne = new ShuffleDependency(shuffleOneRdd, new HashPartitioner(2))
    val shuffleTwoRdd = new MyRDD(sc, 2, List(shuffleDepOne), tracker = mapOutputTracker).cache()
    val shuffleDepTwo = new ShuffleDependency(shuffleTwoRdd, new HashPartitioner(1))
    val finalRdd = new MyRDD(sc, 1, List(shuffleDepTwo), tracker = mapOutputTracker)
    submit(finalRdd, Array(0))

    // Stage 1 fails 3 consecutive times due to fetch failures from stage 0.
    // maxConsecutiveStageAttempts = 4, so 3 failures do not yet trigger the consecutive limit.
    // maxStageAttempts = 5, so total nextAttemptId (= 3 at this point) is still under the limit.
    for (attempt <- 0 until 3) {
      completeShuffleMapStageSuccessfully(0, attempt, numShufflePartitions = 2)
      completeNextStageWithFetchFailure(1, attempt, shuffleDepOne)
      scheduler.resubmitFailedStages()
      assert(scheduler.runningStages.nonEmpty)
      assert(!ended)
    }

    // Stage 1 succeeds on attempt 3, clearing the consecutive failure counter.
    // Stage 1's nextAttemptId is now 4.
    completeShuffleMapStageSuccessfully(0, 3, numShufflePartitions = 2)
    completeShuffleMapStageSuccessfully(1, 3, numShufflePartitions = 1)

    // Stage 2 runs but fails due to a fetch failure from stage 1, triggering stage 1 to retry.
    completeNextStageWithFetchFailure(2, 0, shuffleDepTwo)
    scheduler.resubmitFailedStages()

    completeShuffleMapStageSuccessfully(0, 4, numShufflePartitions = 2)

    // Stage 1's 5th attempt (attempt 4) fails.
    // Consecutive failures = 1 (cleared by earlier success), well below
    // maxConsecutiveStageAttempts. However, nextAttemptId = 5 >= maxStageAttempts = 5,
    // so the job must be aborted in the failure handler (not submitStage).
    completeNextStageWithFetchFailure(1, 4, shuffleDepOne)

    sc.listenerBus.waitUntilEmpty()
    assert(ended)
    jobResult match {
      case JobFailed(reason) =>
        // The failure-path message should report the total-attempts limit, not the consecutive one.
        assert(reason.getMessage.contains("exceeded the maximum allowable total stage attempts: 5"),
          s"Unexpected failure reason: ${reason.getMessage}")
      case other => fail(s"expected JobFailed, not $other")
    }
  }

  test("SPARK-53564: RpcTimeout while submitting stage should not fail the job/application") {
    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    shuffleMapRdd.cache()
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(1))
    val reduceRdd = new MyRDD(sc, 1, List(shuffleDep), tracker = mapOutputTracker)

    val callCount = new AtomicInteger(0)
    doAnswer(invocation => {
      if (callCount.incrementAndGet() == 1) {
        // First call for finding missing parents, throw RpcTimeoutException
        throw new RpcTimeoutException("RpcTimeout", null)
      } else {
        invocation.callRealMethod()
      }
    }).when(blockManagerMaster)
      .getLocations(any(classOf[Array[BlockId]]))

    submit(reduceRdd, Array(0))
    assert(scheduler.stageIdToStage.size === 2)
    completeShuffleMapStageSuccessfully(0, 0, 2)
    completeAndCheckAnswer(taskSets(1), Seq((Success, 42)), Map(0 -> 42))
    assertDataStructuresEmpty()
    verify(blockManagerMaster, times(2))
      .getLocations(any(classOf[Array[BlockId]]))
  }

  test("SPARK-53564: Resubmit missing parent when failed to get cache locations") {
    val shuffleMapRdd = new MyRDD(sc, 2, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
    val shuffleMapRdd1 = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
    shuffleMapRdd1.cache()
    val shuffleDep1 = new ShuffleDependency(shuffleMapRdd1, new HashPartitioner(1))
    val reduceRdd = new MyRDD(sc, 1, List(shuffleDep1), tracker = mapOutputTracker)

    // Cache for shuffleMapRdd1 are available
    cacheLocations(shuffleMapRdd1.id -> 0) = Seq(makeBlockManagerId("hostA"))
    cacheLocations(shuffleMapRdd1.id -> 1) = Seq(makeBlockManagerId("hostB"))

    val callCount = new AtomicInteger(0)
    doAnswer(invocation => {
      if (callCount.incrementAndGet() == 1) {
        // First call for finding missing parents, throw RpcTimeoutException
        throw new RpcTimeoutException("RpcTimeout", null)
      } else {
        invocation.callRealMethod()
      }
    }).when(blockManagerMaster)
      .getLocations(any(classOf[Array[BlockId]]))

    submit(reduceRdd, Array(0))
    // All 3 stages should be submitted even though caches are available for shuffleMapRdd1
    // but failed to get cache locations.
    assert(scheduler.stageIdToStage.size === 3)
    completeShuffleMapStageSuccessfully(0, 0, 2)
    completeShuffleMapStageSuccessfully(1, 0, 2)
    completeAndCheckAnswer(taskSets(2), Seq((Success, 42)), Map(0 -> 42))
    assertDataStructuresEmpty()
    verify(blockManagerMaster, times(2))
      .getLocations(any(classOf[Array[BlockId]]))
  }

  /**
   * Assert that the supplied TaskSet has exactly the given hosts as its preferred locations.
   * Note that this checks only the host and not the executor ID.
   */
  private def assertLocations(taskSet: TaskSet, hosts: Seq[Seq[String]]): Unit = {
    assert(hosts.size === taskSet.tasks.length)
    for ((taskLocs, expectedLocs) <- taskSet.tasks.map(_.preferredLocations).zip(hosts)) {
      assert(taskLocs.map(_.host).toSet === expectedLocs.toSet)
    }
  }

  private def assertDataStructuresEmpty(): Unit = {
    assert(scheduler.activeJobs.isEmpty)
    assert(scheduler.failedStages.isEmpty)
    assert(scheduler.jobIdToActiveJob.isEmpty)
    assert(scheduler.jobIdToStageIds.isEmpty)
    assert(scheduler.stageIdToStage.isEmpty)
    assert(scheduler.runningStages.isEmpty)
    assert(scheduler.shuffleIdToMapStage.isEmpty)
    assert(scheduler.waitingStages.isEmpty)
    assert(scheduler.dependentStageMap.isEmpty)
    assert(scheduler.pipelinedTaskCompletionReplays.isEmpty)
    assert(scheduler.outputCommitCoordinator.isEmpty)
  }

  // Nothing in this test should break if the task info's fields are null, but
  // OutputCommitCoordinator requires the task info itself to not be null.
  private def createFakeTaskInfo(): TaskInfo = {
    val info = new TaskInfo(0, 0, 0, 0, 0L, "", "", TaskLocality.ANY, false)
    info.finishTime = 1
    info
  }

  private def createFakeTaskInfoWithId(taskId: Long): TaskInfo = {
    val info = new TaskInfo(taskId, 0, 0, 0, 0L, "", "", TaskLocality.ANY, false)
    info.finishTime = 1
    info
  }

  private def makeCompletionEvent(
      task: Task[_],
      reason: TaskEndReason,
      result: Any,
      extraAccumUpdates: Seq[AccumulatorV2[_, _]] = Seq.empty,
      metricPeaks: Array[Long] = Array.empty,
      taskInfo: TaskInfo = createFakeTaskInfo()): CompletionEvent = {
    val accumUpdates = reason match {
      case Success => task.metrics.accumulators()
      case ef: ExceptionFailure => ef.accums
      case tk: TaskKilled => tk.accums
      case _ => Seq.empty
    }
    CompletionEvent(task, reason, result, accumUpdates ++ extraAccumUpdates, metricPeaks, taskInfo)
  }

  // ==========================================================================================
  // Pipelined shuffle dependency: group formation + concurrent submission
  // ==========================================================================================

  for (withShuffle <- Seq(false, true)) {
    test(s"non-pipelined stage start skips waiting stages (withShuffle=$withShuffle)") {
      val producerRdd = new MyRDD(sc, 2, Nil)
      val finalRdd = if (withShuffle) {
        val dep = new ShuffleDependency(producerRdd, new HashPartitioner(2))
        new MyRDD(sc, 2, List(dep), tracker = mapOutputTracker)
      } else {
        producerRdd
      }
      val unrelatedWaitingStage = mock(classOf[Stage])
      when(unrelatedWaitingStage.id).thenReturn(Int.MaxValue)
      when(unrelatedWaitingStage.parents).thenReturn(Nil)
      scheduler.waitingStages += unrelatedWaitingStage
      try {
        submit(finalRdd, Array(0, 1))
        verify(unrelatedWaitingStage, never()).parents
        assert(scheduler.waitingStages.contains(unrelatedWaitingStage))
      } finally {
        scheduler.waitingStages -= unrelatedWaitingStage
      }

      if (withShuffle) {
        completeShuffleMapStageSuccessfully(taskSets(0).stageId, 0, 2)
      }
      val resultTaskSet = taskSets(if (withShuffle) 1 else 0)
      completeAndCheckAnswer(
        resultTaskSet, Seq((Success, 42), (Success, 43)), Map(0 -> 42, 1 -> 43))
      assertDataStructuresEmpty()
    }
  }

  test("pipelined shuffle: consumer stage is submitted concurrently with its producer") {
    // producer (shuffle map) --[pipelined]--> consumer (result)
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    submit(consumerRdd, Array(0, 1))

    // Both the producer's and the consumer's task sets must be submitted before the producer
    // completes: the pipelined edge is non-sequencing, so the consumer does not wait.
    assert(taskSets.size === 2,
      s"expected producer and consumer submitted concurrently, got ${taskSets.size} task sets")
    val producerStageId = taskSets.head.stageId
    val consumerStageId = taskSets(1).stageId
    assert(producerStageId != consumerStageId)
    // The consumer is actually running (not parked in waitingStages), co-resident with the
    // producer -- both are in runningStages.
    assert(!scheduler.waitingStages.exists(_.rdd eq consumerRdd),
      "consumer should not be waiting; it is co-scheduled with its pipelined producer")
    assert(scheduler.runningStages.exists(_.rdd eq consumerRdd))
    assert(scheduler.runningStages.exists(_.rdd eq producerRdd))

    // Now complete the producer, then the consumer, and the job finishes.
    completeShuffleMapStageSuccessfully(producerStageId, 0, 2)
    complete(taskSets(1), Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("regular shuffle still waits (pipelined change is inert without a pipelined dependency)") {
    // Identical shape but a REGULAR shuffle dependency: the consumer must NOT be submitted until
    // the producer materializes -- verifying the concurrent-submission path is inert here.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val regularDep = new ShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(regularDep), tracker = mapOutputTracker)
    submit(consumerRdd, Array(0, 1))

    // Only the producer is submitted initially; the consumer waits.
    assert(taskSets.size === 1, s"expected only the producer submitted, got ${taskSets.size}")
    val producerStageId = taskSets.head.stageId
    completeShuffleMapStageSuccessfully(producerStageId, 0, 2)
    // Now the consumer is submitted.
    assert(taskSets.size === 2)
    complete(taskSets(1), Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: a job mixing a pipelined and a regular shuffle is rejected up front") {
    // A consumer depending on BOTH a pipelined producer AND an UNMATERIALIZED regular producer
    // is an unsupported mix and must be rejected up front (before any stage is submitted),
    // leaving no scheduler state behind. (A fully-MATERIALIZED regular prefix is the supported
    // exception -- see the materialized-prefix test below.)
    val pipelinedProducerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(pipelinedProducerRdd, new HashPartitioner(2))
    val regularProducerRdd = new MyRDD(sc, 2, Nil)
    val regularDep = new ShuffleDependency(regularProducerRdd, new HashPartitioner(2))
    val consumerRdd =
      new MyRDD(sc, 2, List(pipelinedDep, regularDep), tracker = mapOutputTracker)
    val failure = new java.util.concurrent.atomic.AtomicReference[Exception]()
    val failListener = new JobListener {
      override def taskSucceeded(index: Int, result: Any): Unit = {}
      override def jobFailed(exception: Exception): Unit = failure.set(exception)
    }
    submit(consumerRdd, Array(0, 1), listener = failListener)

    assert(failure.get() != null, "a mixed pipelined+regular job must fail")
    assert(failure.get().getMessage.contains("all-regular or all-pipelined"),
      s"expected a mixed-job rejection, got: ${failure.get().getMessage}")
    assert(taskSets.isEmpty, "no stage should be submitted for a rejected mixed job")
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: a regular-shuffle prefix feeding a pipelined producer is rejected") {
    // An UNMATERIALIZED regular shuffle in the PREFIX that feeds a pipelined producer
    // (regularRoot --regular--> producer(pipelined) --pipelined--> consumer) is rejected: the
    // prefix stage would have to run while gang-admitted producers hold slots blocked on
    // transport backpressure, which admission does not account for. Once the prefix is
    // MATERIALIZED the same shape is accepted (see the materialized-prefix test below).
    val regularRoot = new MyRDD(sc, 2, Nil)
    val regularDep = new ShuffleDependency(regularRoot, new HashPartitioner(2))
    val producerRdd = new MyRDD(sc, 2, List(regularDep), tracker = mapOutputTracker)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    val failure = new java.util.concurrent.atomic.AtomicReference[Exception]()
    val failListener = new JobListener {
      override def taskSucceeded(index: Int, result: Any): Unit = {}
      override def jobFailed(exception: Exception): Unit = failure.set(exception)
    }
    submit(consumerRdd, Array(0, 1), listener = failListener)

    assert(failure.get() != null, "a pipelined job with a regular-shuffle prefix must fail")
    assert(failure.get().getMessage.contains("all-regular or all-pipelined"),
      s"expected a mixed-job rejection, got: ${failure.get().getMessage}")
    assert(taskSets.isEmpty, "no stage should be submitted for a rejected mixed job")
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: a fully-materialized regular prefix below the suffix is accepted") {
    // The materialized-prefix mixed shape (the one adaptive execution produces: prior jobs
    // materialize the prefix stages, the final job runs the pipelined tail). First job
    // materializes the regular shuffle; the second job's pipelined producer reads that
    // materialized output, so the prefix stage is skipped and only the gang runs. The prefix's
    // map side (2) and reduce side (3) are deliberately asymmetric: materialization
    // completeness must be measured in MAP outputs, and a symmetric count would hide a check
    // against the wrong side.
    val prefixEdgeReads = new AtomicInteger
    val prefixInput = new MyRDD(sc, 2, Nil).cache()
    val countedDependency = new OneToOneDependency(prefixInput) {
      override def rdd: RDD[(Int, Int)] = {
        prefixEdgeReads.incrementAndGet()
        super.rdd
      }
    }
    val regularRoot = new MyRDD(sc, 2, List(countedDependency))
    val regularDep = new ShuffleDependency(regularRoot, new HashPartitioner(3))
    val prefixReader = new MyRDD(sc, 3, List(regularDep), tracker = mapOutputTracker)
    submit(prefixReader, Array(0, 1, 2))
    completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 3)
    complete(taskSets(1), Seq((Success, 1), (Success, 2), (Success, 3)))
    assert(results === Map(0 -> 1, 1 -> 2, 2 -> 3))
    results.clear()
    val taskSetsBefore = taskSets.size

    // producer(reads materialized regular) --[pipelined]--> consumer (result stage).
    val producerRdd = new MyRDD(sc, 3, List(regularDep), tracker = mapOutputTracker)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    var prefixEdgeReadsAtAdmission = -1
    scheduler.asInstanceOf[MyDAGScheduler].outstandingTasksForOtherWorkForTest = (_, _) => {
      if (prefixEdgeReadsAtAdmission == -1) {
        prefixEdgeReadsAtAdmission = prefixEdgeReads.get()
      }
      0
    }
    prefixEdgeReads.set(0)
    submit(consumerRdd, Array(0, 1))

    // The two classification walks and admission visit the prefix; the cache preflight must not.
    assert(prefixEdgeReadsAtAdmission === 3)
    assert(prefixInput.getStorageLevel === StorageLevel.MEMORY_ONLY)

    // Not rejected; the prefix stage is available (not resubmitted); producer and consumer
    // gang-run concurrently.
    assert(taskSets.size === taskSetsBefore + 2,
      s"expected producer and consumer submitted concurrently, got ${taskSets.size} task sets")
    assert(scheduler.runningStages.exists(_.rdd eq producerRdd))
    assert(scheduler.runningStages.exists(_.rdd eq consumerRdd))
    assert(!scheduler.runningStages.exists(_.rdd eq regularRoot),
      "the materialized prefix stage must not re-run")

    completeShuffleMapStageSuccessfully(taskSets(taskSetsBefore).stageId, 0, 2)
    complete(taskSets(taskSetsBefore + 1), Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: losing a materialized prefix's output mid-group aborts the whole " +
      "group, not a lone prefix resubmit") {
    // The materialized-prefix mixed shape does not need a slot to re-run its prefix -- but if the
    // prefix's shuffle output is LOST while the gang is running (FetchFailed / executor loss), a
    // base-scheduler lone-stage resubmit of the prefix would deadlock: the gang holds all slots
    // (producers blocked on backpressure), leaving no slot for the prefix to recompute into. This
    // is the one FetchFailed path where the failing consumer reads OUTSIDE its group (the external
    // prefix), which the group-internal FetchFailed test does not exercise. It must still route to
    // a whole-group abort, because isPipelinedGroupMember keys off the FAILING STAGE (the pipelined
    // producer reading the prefix is a group member) regardless of which shuffle's fetch failed.
    val regularRoot = new MyRDD(sc, 2, Nil)
    val regularDep = new ShuffleDependency(regularRoot, new HashPartitioner(3))
    val prefixReader = new MyRDD(sc, 3, List(regularDep), tracker = mapOutputTracker)
    submit(prefixReader, Array(0, 1, 2))
    completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 3)
    complete(taskSets(1), Seq((Success, 1), (Success, 2), (Success, 3)))
    results.clear()
    val taskSetsBefore = taskSets.size

    // producer(reads the materialized regular prefix) --[pipelined]--> consumer (result stage).
    val producerRdd = new MyRDD(sc, 3, List(regularDep), tracker = mapOutputTracker)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    submit(consumerRdd, Array(0, 1))
    assert(taskSets.size === taskSetsBefore + 2, "producer and consumer gang-submitted")
    val producerTs = taskSets(taskSetsBefore)
    val taskSetsBeforeFetchFailure = taskSets.size

    // The pipelined PRODUCER task fails fetching the EXTERNAL materialized prefix (regularDep),
    // not the pipelined shuffle. Its output for mapIndex 0 was placed on hostA by
    // completeShuffleMapStageSuccessfully.
    runEvent(makeCompletionEvent(
      producerTs.tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), regularDep.shuffleId, 0L, 0, 0, "ignored"),
      null))

    // Whole-group abort: the job fails, and no lone stage (neither the pipelined producer nor the
    // materialized prefix's map stage) is resubmitted into the slot-starved gang.
    scheduler.resubmitFailedStages()
    assert(failure != null,
      "losing a materialized prefix's output under a running gang must fail the job")
    assert(taskSets.size === taskSetsBeforeFetchFailure,
      "no lone stage may be resubmitted after the group is aborted")
    assert(!scheduler.runningStages.exists(_.rdd eq regularRoot),
      "the prefix's map stage must not be resubmitted in isolation into the gang's held slots")
    sc.listenerBus.waitUntilEmpty()
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: an all-pipelined group with no regular prefix classifies identically " +
      "under the materialized-prefix relaxation (a previously-valid shape is unchanged)") {
    // The prefix relaxation (classifyJobShuffleShape) keys purely off dependency TYPE, so it is
    // open to any PipelinedShuffleDependency. But the materialized-prefix mixed shape it newly
    // admits is produced only by adaptive execution; an all-pipelined job (no regular boundary)
    // never hits the relaxed path, so it classifies identically before and after the relaxation
    // -- the relaxation is a strict superset that leaves every previously-valid shape unchanged.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    submit(consumerRdd, Array(0, 1))

    // Accepted and gang-scheduled exactly like the pre-relaxation all-pipelined path: producer and
    // consumer submitted concurrently, no rejection, no materialized-prefix machinery engaged.
    assert(taskSets.size === 2,
      s"all-pipelined job must gang-submit producer + consumer, got ${taskSets.size} task sets")
    assert(scheduler.runningStages.exists(_.rdd eq producerRdd))
    assert(scheduler.runningStages.exists(_.rdd eq consumerRdd))

    complete(taskSets.head, Seq(
      (Success, makeMapStatus("hostA", 2)),
      (Success, makeMapStatus("hostB", 2))))
    val consumerTs = taskSets.find { ts =>
      scheduler.stageIdToStage(ts.stageId).rdd eq consumerRdd
    }.get
    complete(consumerTs, Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: a non-mixed job is classified by the cheap kinds pre-pass") {
    // Shuffle-shape preflight runs on every job submission, including on deployments that never
    // enable this feature, so a non-mixed job must not pay the precise (RDD, belowRegular)-keyed
    // walk that only a pipelined/regular MIX needs.
    //
    // This is a COST property, not a behavioral one: for a non-mixed job both paths return the same
    // shape, so no assertion on the result can distinguish them. What is pinned here instead is the
    // contract the pre-pass rests on -- the kinds pre-pass alone determines the answer for a
    // non-mixed graph -- for each of the three non-mixed shapes. If a future change makes the
    // shape depend on the precise walk for these graphs, these equalities break.
    def shapeOf(rdd: MyRDD): (Boolean, Boolean, Boolean) = {
      val sh = scheduler.classifyJobShuffleShape(rdd)
      (sh.hasPipelined, sh.hasUnmaterializedRegularBoundary, sh.hasPipelinedBelowRegular)
    }

    // (1) all-regular, boundary unmaterialized: not a mix -> nothing to report.
    val regularDep = new ShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val overRegular = new MyRDD(sc, 2, List(regularDep), tracker = mapOutputTracker)
    assert(scheduler.classifyJobShuffleKinds(overRegular) === (false, true))
    assert(shapeOf(overRegular) === (false, false, false))

    // (2) all-pipelined: not a mix -> hasPipelined only.
    val pipelinedDep = new PipelinedShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val overPipelined = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    assert(scheduler.classifyJobShuffleKinds(overPipelined) === (true, false))
    assert(shapeOf(overPipelined) === (true, false, false))

    // (3) no shuffle at all.
    val noShuffle = new MyRDD(sc, 2, Nil)
    assert(scheduler.classifyJobShuffleKinds(noShuffle) === (false, false))
    assert(shapeOf(noShuffle) === (false, false, false))

    // And the MIX still gets the precise answer (the expensive walk does run when it matters):
    // a pipelined dep below an unmaterialized regular boundary must be detected.
    val deepPipelined =
      new PipelinedShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val belowRegular = new MyRDD(sc, 2, List(deepPipelined), tracker = mapOutputTracker)
    val regularOverPipelined = new ShuffleDependency(belowRegular, new HashPartitioner(2))
    val mixed = new MyRDD(sc, 2, List(regularOverPipelined), tracker = mapOutputTracker)
    assert(scheduler.classifyJobShuffleKinds(mixed) === (true, true), "this graph IS a mix")
    val mixedShape = scheduler.classifyJobShuffleShape(mixed)
    assert(mixedShape.hasPipelinedBelowRegular,
      "the precise walk must still detect a pipelined dependency below a regular boundary")
    assert(mixedShape.isUnsupportedMix, "and such a job must be rejected as an unsupported mix")
  }

  test("pipelined shuffle: a manager that does not consume the live-reduce hint gets no hint") {
    // The scheduler's live-reduce-partition hint and per-run epoch exist for a transport whose
    // writer PARKS on a partition nobody drains (the in-process channel's bounded queue). The RPC
    // streaming transport -- the default `spark.shuffle.manager.incremental`, and what Real-Time
    // Mode runs on -- reads neither property, so a pipelined job on it must be left exactly as it
    // is without this feature: no cloned Properties, no epoch, no live set, and no partial-read
    // abort whose remedy (disabling the batch SQL flag) does not even apply to it.
    assert(!sc.env.pipelinedShuffleManager.supportsLiveReducePartitionHints,
      "precondition: the default incremental manager does not consume the hint")

    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    // A PARTIAL read (one of two result partitions) is the shape that would compute and stamp the
    // hint -- and, if unmappable, abort the stage.
    submit(consumerRdd, Array(0))

    assert(taskSets.nonEmpty, "the pipelined group should have been submitted")
    taskSets.foreach { ts =>
      val props = Option(ts.properties)
      assert(props.forall(p =>
        p.getProperty(SparkContext.SPARK_PIPELINED_RUN_EPOCH) == null),
        s"no epoch may be stamped for a manager that does not consume it (stage ${ts.stageId})")
      assert(props.forall(p =>
        p.getProperty(SparkContext.SPARK_PIPELINED_LIVE_REDUCE_PARTITIONS) == null),
        s"no live-reduce set may be stamped for such a manager (stage ${ts.stageId})")
    }
    // And the job was not aborted by the partial-read fail-fast path.
    assert(failure == null, s"the job must not be aborted; got: $failure")
  }

  test("pipelined shuffle: deep chain A->B->C is submitted fully concurrently") {
    // A --pipelined--> B --pipelined--> C : all three co-scheduled (each edge is non-sequencing).
    val rddA = new MyRDD(sc, 2, Nil)
    val psdAB = new PipelinedShuffleDependency(rddA, new HashPartitioner(2))
    val rddB = new MyRDD(sc, 2, List(psdAB), tracker = mapOutputTracker)
    val psdBC = new PipelinedShuffleDependency(rddB, new HashPartitioner(2))
    val rddC = new MyRDD(sc, 2, List(psdBC), tracker = mapOutputTracker)
    submit(rddC, Array(0, 1))

    // All three stages must be running concurrently; none parked.
    assert(taskSets.size === 3, s"expected A, B, C co-scheduled, got ${taskSets.size}")
    assert(scheduler.waitingStages.isEmpty, "no stage should be waiting in an all-pipelined chain")
    Seq(rddA, rddB, rddC).foreach { rdd =>
      assert(scheduler.runningStages.exists(_.rdd eq rdd), s"stage for $rdd should be running")
    }

    // Drain in dependency order: A, then B, then the result stage C.
    val idA = taskSets.find(ts => scheduler.stageIdToStage(ts.stageId).rdd eq rddA).get.stageId
    completeShuffleMapStageSuccessfully(idA, 0, 2)
    val idB = taskSets.find(ts => scheduler.stageIdToStage(ts.stageId).rdd eq rddB).get.stageId
    completeShuffleMapStageSuccessfully(idB, 0, 2)
    val tsC = taskSets.find(ts => scheduler.stageIdToStage(ts.stageId).rdd eq rddC).get
    complete(tsC, Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: an explicit job cancellation cleans up a buffered consumer deferral") {
    // A buffered deferral is the only mutable state this feature adds; it must never outlive its
    // job. Job cancellation goes through failJobAndIndependentStages ->
    // cleanupStateForJobAndIndependentStages, which drops the entry (as a consumer key) and removes
    // the stage from every other consumer's pending-producer set. Verify a consumer whose
    // completion is buffered while its producer runs leaves NO deferral behind when the job is
    // cancelled, and no buffered success is later applied as a result.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    val jobId = submit(consumerRdd, Array(0, 1))
    val consumerTaskSet = taskSets.find { ts =>
      scheduler.stageIdToStage(ts.stageId).rdd eq consumerRdd
    }.get

    // Consumer finishes ahead of its producer -> its completion is buffered (a deferral exists).
    complete(consumerTaskSet, Seq((Success, 42), (Success, 43)))
    assert(scheduler.dependentStageMap.nonEmpty, "a deferral must exist while the producer runs")
    assert(results.isEmpty, "the consumer result must be deferred, not applied yet")

    // Cancel the job. The deferral must be torn down with everything else -- no stale entry, and
    // the buffered success must not be replayed as a result.
    cancel(jobId)
    assert(scheduler.dependentStageMap.isEmpty,
      "job cancellation must clean up the buffered consumer deferral (no state outlives the job)")
    assert(results.isEmpty, "a cancelled job's buffered consumer success must not be applied")
    assertDataStructuresEmpty()
  }

  for {
    speculation <- Seq(false, true)
    dynamicAllocation <- Seq(false, true)
    withShuffle <- Seq(false, true)
  } {
    test(s"ordinary job preflight traverses once (speculation=$speculation, " +
        s"dynamicAllocation=$dynamicAllocation, withShuffle=$withShuffle)") {
      val producerRdd = new MyRDD(sc, 2, Nil)
      val inputRdd = if (withShuffle) {
        val dep = new ShuffleDependency(producerRdd, new HashPartitioner(2))
        new MyRDD(sc, 2, List(dep), tracker = mapOutputTracker)
      } else {
        producerRdd
      }
      val edgeReads = new AtomicInteger
      val dep = new OneToOneDependency(inputRdd) {
        override def rdd: RDD[(Int, Int)] = {
          edgeReads.incrementAndGet()
          super.rdd
        }
      }
      val finalRdd = new MyRDD(sc, 2, List(dep))
      var preflightEdgeReads = -1
      doAnswer { invocation =>
        // Snapshot before stage discovery adds its own dependency traversals.
        if (preflightEdgeReads == -1) {
          preflightEdgeReads = edgeReads.get()
        }
        invocation.callRealMethod()
      }.when(scheduler).getShuffleDependenciesAndResourceProfiles(finalRdd)

      sc.conf.set(config.SPECULATION_ENABLED, speculation)
      sc.conf.set(config.DYN_ALLOCATION_ENABLED, dynamicAllocation)
      sc.conf.set(config.DYN_ALLOCATION_TESTING, true)
      try {
        edgeReads.set(0)
        submit(finalRdd, Array(0, 1))
        assert(preflightEdgeReads === 1)
        if (withShuffle) {
          completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
        }
        completeAndCheckAnswer(
          taskSets.last, Seq((Success, 42), (Success, 43)), Map(0 -> 42, 1 -> 43))
        assertDataStructuresEmpty()
      } finally {
        sc.conf.set(config.SPECULATION_ENABLED, false)
        sc.conf.set(config.DYN_ALLOCATION_ENABLED, false)
        sc.conf.set(config.DYN_ALLOCATION_TESTING, false)
      }
    }
  }

  for ((speculation, dynamicAllocation) <- Seq((true, false), (false, true), (true, true))) {
    val expectedError = if (speculation) {
      "Speculative execution is not supported"
    } else {
      "Dynamic allocation is not supported"
    }

    test(s"pipelined shuffle: feature rejection short-circuits (speculation=$speculation, " +
        s"dynamicAllocation=$dynamicAllocation)") {
      val producerRdd = new MyRDD(sc, 2, Nil)
      val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
      val untouchedRdd = new MyRDD(sc, 2, Nil) {
        override protected def getDependencies: Seq[Dependency[_]] =
          throw new IllegalStateException("this branch must not be visited")
      }
      val consumerRdd = new MyRDD(sc, 2,
        List(pipelinedDep, new OneToOneDependency(untouchedRdd)))
      sc.conf.set(config.SPECULATION_ENABLED, speculation)
      sc.conf.set(config.DYN_ALLOCATION_ENABLED, dynamicAllocation)
      sc.conf.set(config.DYN_ALLOCATION_TESTING, true)
      try {
        val failure = submitAndCaptureFailure(consumerRdd, Array(0, 1))
        assert(failure != null)
        assert(failure.getMessage.contains(expectedError))
        assert(taskSets.isEmpty)
        assertDataStructuresEmpty()
      } finally {
        sc.conf.set(config.SPECULATION_ENABLED, false)
        sc.conf.set(config.DYN_ALLOCATION_ENABLED, false)
        sc.conf.set(config.DYN_ALLOCATION_TESTING, false)
      }
    }

    test(s"pipelined shuffle: feature rejection precedes mixed-shape rejection " +
        s"(speculation=$speculation, dynamicAllocation=$dynamicAllocation)") {
      val producerRdd = new MyRDD(sc, 2, Nil)
      val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
      val middleRdd = new MyRDD(sc, 2, List(pipelinedDep))
      val regularDep = new ShuffleDependency(middleRdd, new HashPartitioner(2))
      val finalRdd = new MyRDD(sc, 2, List(regularDep))
      sc.conf.set(config.SPECULATION_ENABLED, speculation)
      sc.conf.set(config.DYN_ALLOCATION_ENABLED, dynamicAllocation)
      sc.conf.set(config.DYN_ALLOCATION_TESTING, true)
      try {
        val failure = submitAndCaptureFailure(finalRdd, Array(0, 1))
        assert(failure != null)
        assert(failure.getMessage.contains(expectedError))
        assert(taskSets.isEmpty)
        assertDataStructuresEmpty()
      } finally {
        sc.conf.set(config.SPECULATION_ENABLED, false)
        sc.conf.set(config.DYN_ALLOCATION_ENABLED, false)
        sc.conf.set(config.DYN_ALLOCATION_TESTING, false)
      }
    }
  }

  test("regular shuffle job with speculation enabled is NOT rejected (rejection path is inert)") {
    // The speculation fail-fast must apply only to jobs with a pipelined dependency; a plain
    // regular-shuffle job with speculation on runs normally.
    sc.conf.set(config.SPECULATION_ENABLED, true)
    try {
      val producerRdd = new MyRDD(sc, 2, Nil)
      val regularDep = new ShuffleDependency(producerRdd, new HashPartitioner(2))
      val consumerRdd = new MyRDD(sc, 2, List(regularDep), tracker = mapOutputTracker)
      submit(consumerRdd, Array(0, 1))
      // Not rejected: the producer is submitted and the job proceeds normally.
      assert(taskSets.nonEmpty, "regular-shuffle job must not be rejected under speculation")
      completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
      complete(taskSets(1), Seq((Success, 42), (Success, 43)))
      assert(results === Map(0 -> 42, 1 -> 43))
      assertDataStructuresEmpty()
    } finally {
      sc.conf.set(config.SPECULATION_ENABLED, false)
    }
  }

  test("pipelined shuffle: speculation is rejected for a job with a pipelined dependency") {
    // Speculation races a producer copy against a consumer reading its partial output; reject.
    // The scheduler reads sc.conf live, so toggling it here takes effect for the submit below.
    sc.conf.set(config.SPECULATION_ENABLED, true)
    try {
      val producerRdd = new MyRDD(sc, 2, Nil)
      val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
      val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
      val failure = new java.util.concurrent.atomic.AtomicReference[Exception]()
      val failListener = new JobListener {
        override def taskSucceeded(index: Int, result: Any): Unit = {}
        override def jobFailed(exception: Exception): Unit = failure.set(exception)
      }
      submit(consumerRdd, Array(0, 1), listener = failListener)
      assert(failure.get() != null,
        "job with pipelined dependency + speculation should be rejected")
      assert(failure.get().getMessage.contains("Speculative execution is not supported"))
      // No task sets were submitted for the rejected job.
      assert(taskSets.isEmpty)
      assertDataStructuresEmpty()
    } finally {
      sc.conf.set(config.SPECULATION_ENABLED, false)
    }
  }

  test("pipelined shuffle: dynamic allocation is rejected for a job with a pipelined dependency") {
    // A pipelined group is gang-scheduled and its slot check measures currently-active executors;
    // under dynamic allocation a job can start before any executor is up, so the check would fail
    // the group against a transient 0-slot snapshot. Reject the combo (barrier does the same).
    // DYN_ALLOCATION_TESTING lets isDynamicAllocationEnabled report true under a local master.
    sc.conf.set(config.DYN_ALLOCATION_ENABLED, true)
    sc.conf.set(config.DYN_ALLOCATION_TESTING, true)
    try {
      val producerRdd = new MyRDD(sc, 2, Nil)
      val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
      val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
      val failure = new java.util.concurrent.atomic.AtomicReference[Exception]()
      val failListener = new JobListener {
        override def taskSucceeded(index: Int, result: Any): Unit = {}
        override def jobFailed(exception: Exception): Unit = failure.set(exception)
      }
      submit(consumerRdd, Array(0, 1), listener = failListener)
      assert(failure.get() != null,
        "job with pipelined dependency + dynamic allocation should be rejected")
      assert(failure.get().getMessage.contains("Dynamic allocation is not supported"))
      assert(taskSets.isEmpty)
      assertDataStructuresEmpty()
    } finally {
      sc.conf.set(config.DYN_ALLOCATION_ENABLED, false)
      sc.conf.set(config.DYN_ALLOCATION_TESTING, false)
    }
  }

  test("pipelined shuffle: an explicit reliablyStored value on a pipelined dependency is " +
    "rejected") {
    // The streaming tracker ignores reliablyStored, so a pipelined handle setting it is rejected.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency[Int, Int, Int](producerRdd,
        new HashPartitioner(2)) {
      override val shuffleHandle: ShuffleHandle =
        new BaseShuffleHandle(shuffleId, this) {
          override def reliablyStored: Optional[java.lang.Boolean] =
            Optional.of(java.lang.Boolean.TRUE)
        }
    }
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    val failure = new java.util.concurrent.atomic.AtomicReference[Exception]()
    val failListener = new JobListener {
      override def taskSucceeded(index: Int, result: Any): Unit = {}
      override def jobFailed(exception: Exception): Unit = failure.set(exception)
    }
    submit(consumerRdd, Array(0, 1), listener = failListener)
    assert(failure.get() != null,
      "pipelined dependency with an explicit reliablyStored value should be rejected")
    assert(failure.get().getMessage.contains("reliablyStored"))
    assert(taskSets.isEmpty)
    assertDataStructuresEmpty()
  }

  test("regular shuffle job with dynamic allocation enabled is NOT rejected (path is inert)") {
    // The dynamic-allocation fail-fast must apply only to jobs with a pipelined dependency; a plain
    // regular-shuffle job with dynamic allocation on runs normally.
    sc.conf.set(config.DYN_ALLOCATION_ENABLED, true)
    sc.conf.set(config.DYN_ALLOCATION_TESTING, true)
    try {
      val shuffleMapRdd = new MyRDD(sc, 2, Nil)
      val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(2))
      val reduceRdd = new MyRDD(sc, 2, List(shuffleDep), tracker = mapOutputTracker)
      submit(reduceRdd, Array(0, 1))
      assert(taskSets.nonEmpty, "regular-shuffle job must not be rejected under dynamic allocation")
    } finally {
      sc.conf.set(config.DYN_ALLOCATION_ENABLED, false)
      sc.conf.set(config.DYN_ALLOCATION_TESTING, false)
    }
  }

  test("pipelined shuffle: submitting a pipelined dependency as a map-stage job is rejected") {
    // A map-stage job (SparkContext.submitMapStage, e.g. AQE's ShuffleExchangeExec) materializes a
    // shuffle to produce map-output statistics. A PipelinedShuffleDependency cannot serve that --
    // it
    // is transient with no durable map output (getStatistics would return all-zero stats), and its
    // producer/consumer co-scheduling makes speculation unsafe. It is rejected outright, regardless
    // of speculation. No partial scheduler state is left behind.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val failure = new java.util.concurrent.atomic.AtomicReference[Exception]()
    val failListener = new JobListener {
      override def taskSucceeded(index: Int, result: Any): Unit = {}
      override def jobFailed(exception: Exception): Unit = failure.set(exception)
    }
    submitMapStage(pipelinedDep, listener = failListener)
    assert(failure.get() != null,
      "submitMapStage with a pipelined dependency must be rejected")
    assert(failure.get().getMessage.contains("cannot be submitted as a map-stage job"),
      s"expected a map-stage-rejection error, got: ${failure.get().getMessage}")
    // No task sets were submitted for the rejected map-stage job, and no partial state remains.
    assert(taskSets.isEmpty)
    assertDataStructuresEmpty()
  }

  test("SPARK-60497: a map-stage job that depends on a pipelined shuffle is rejected") {
    // A map-stage job runs its missing ancestor stages, so a pipelined producer below its
    // dependency would be co-scheduled without any of the pipelined-group setup of a result job.
    // As in the result-job path, a pipelined shuffle below a regular one is rejected up front,
    // both when the map stage reads it directly and when it sits below another regular shuffle.
    // No stage is submitted and no partial state remains.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    // consumer --[regular, the map-stage job's dependency]-->
    val directDep = new ShuffleDependency(consumerRdd, new HashPartitioner(2))
    // consumer --[regular]--> mid --[regular, the map-stage job's dependency]-->
    val midRdd = new MyRDD(sc, 2, List(new ShuffleDependency(consumerRdd, new HashPartitioner(2))),
      tracker = mapOutputTracker)
    val deepDep = new ShuffleDependency(midRdd, new HashPartitioner(2))
    for (dep <- Seq(directDep, deepDep)) {
      val failure = new java.util.concurrent.atomic.AtomicReference[Exception]()
      val failListener = new JobListener {
        override def taskSucceeded(index: Int, result: Any): Unit = {}
        override def jobFailed(exception: Exception): Unit = failure.set(exception)
      }
      submitMapStage(dep, listener = failListener)
      assertPipelinedUnsupported(
        failure.get(), "a map-stage job that depends on a pipelined shuffle")
    }
    assert(taskSets.isEmpty)
    assertDataStructuresEmpty()
  }

  test("regular shuffle map-stage job with speculation enabled is NOT rejected (inertness)") {
    // The map-stage speculation fail-fast must be inert for a regular ShuffleDependency.
    sc.conf.set(config.SPECULATION_ENABLED, true)
    try {
      val producerRdd = new MyRDD(sc, 2, Nil)
      val regularDep = new ShuffleDependency(producerRdd, new HashPartitioner(2))
      submitMapStage(regularDep)
      // Not rejected: the map stage is submitted and runs normally.
      assert(taskSets.nonEmpty,
        "regular-shuffle map-stage job must not be rejected under speculation")
      completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
      assertDataStructuresEmpty()
    } finally {
      sc.conf.set(config.SPECULATION_ENABLED, false)
    }
  }

  // ==========================================================================================
  // Gang admission / slot check
  // ==========================================================================================

  test("pipelined shuffle: admission enumerates each dependency once") {
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val deps = List(pipelinedDep)
    val edgeVisits = new AtomicInteger
    val countingDeps = new scala.collection.immutable.AbstractSeq[Dependency[_]] {
      override def length: Int = deps.length
      override def apply(index: Int): Dependency[_] = deps(index)
      override def iterator: Iterator[Dependency[_]] = deps.iterator.map { dep =>
        edgeVisits.incrementAndGet()
        dep
      }
    }
    val consumerRdd = new MyRDD(sc, 2, Nil) {
      override protected def getDependencies: Seq[Dependency[_]] = countingDeps
    }
    val myScheduler = scheduler.asInstanceOf[MyDAGScheduler]
    myScheduler.maxConcurrentTasksForTest = 0
    try {
      val failure = submitAndCaptureFailure(consumerRdd, Array(0, 1))
      assert(failure.isInstanceOf[SparkException])
      checkError(
        exception = failure.asInstanceOf[SparkException],
        condition = "CONCURRENT_SCHEDULER_INSUFFICIENT_SLOT",
        parameters = scala.collection.immutable.Map("numTasks" -> "4", "numSlots" -> "0"))
      // Classification, cache preflight and admission each enumerate the edge once;
      // no stage was created.
      assert(edgeVisits.get() === 3)
      assert(taskSets.isEmpty)
      assertDataStructuresEmpty()
    } finally {
      myScheduler.maxConcurrentTasksForTest = 1000
    }
  }

  test("pipelined shuffle: an all-pipelined group that fits is admitted up front and runs") {
    // Whole-group demand producer(2) + consumer(2) = 4 <= capacity 4, other-work occupancy 0, so
    // the up-front gang admission check (handleJobSubmitted) admits the job before any stage runs,
    // and both stages are then co-scheduled and complete normally.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val myScheduler = scheduler.asInstanceOf[MyDAGScheduler]
    myScheduler.maxConcurrentTasksForTest = 4
    myScheduler.outstandingTasksForOtherWorkForTest = (_, _) => 0
    try {
      val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
      val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
      submit(consumerRdd, Array(0, 1))
      assert(taskSets.size === 2, "a group that fits must be admitted and co-scheduled")
      completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
      complete(taskSets(1), Seq((Success, 42), (Success, 43)))
      assert(results === Map(0 -> 42, 1 -> 43))
      assertDataStructuresEmpty()
    } finally {
      myScheduler.maxConcurrentTasksForTest = 1000
      myScheduler.outstandingTasksForOtherWorkForTest = (_, _) => 0
    }
  }

  test("pipelined shuffle: a group too large to co-fit fails fast with INSUFFICIENT_SLOT") {
    // Constrain reported capacity to 3 slots. A pipelined group of producer(2) + consumer(2) = 4
    // tasks exceeds it and can never be co-resident, so it must fail fast rather than deadlock.
    val producerRdd = new MyRDD(sc, 2, Nil) // touch sc first so `scheduler` is initialized
    scheduler.asInstanceOf[MyDAGScheduler].maxConcurrentTasksForTest = 3
    try {
      val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
      val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
      val failure = new java.util.concurrent.atomic.AtomicReference[Exception]()
      val failListener = new JobListener {
        override def taskSucceeded(index: Int, result: Any): Unit = {}
        override def jobFailed(exception: Exception): Unit = failure.set(exception)
      }
      submit(consumerRdd, Array(0, 1), listener = failListener)

      assert(failure.get() != null, "an over-large pipelined group must fail the job")
      assert(failure.get().getMessage.contains("CONCURRENT_SCHEDULER_INSUFFICIENT_SLOT") ||
        failure.get().getMessage.contains("concurrent task slots"),
        s"expected an insufficient-slot error, got: ${failure.get().getMessage}")
      assertDataStructuresEmpty()
    } finally {
      scheduler.asInstanceOf[MyDAGScheduler].maxConcurrentTasksForTest = 1000
    }
  }

  test("SPARK-58828: a barrier job does not consume its retry budget while held") {
    // 4 barrier tasks on a local[2] backend fail the slot check; while held that must not
    // count against spark.scheduler.barrier.maxConcurrentTasksCheck.maxFailures.
    val barrierRdd = new MyRDD(sc, 4, Nil).barrier().mapPartitions(iter => iter)
    val myScheduler = scheduler.asInstanceOf[MyDAGScheduler]
    myScheduler.executorsHeldForTest = true
    try {
      val failure = new java.util.concurrent.atomic.AtomicReference[Exception]()
      val failListener = new JobListener {
        override def taskSucceeded(index: Int, result: Any): Unit = {}
        override def jobFailed(exception: Exception): Unit = failure.set(exception)
      }
      submit(barrierRdd, Array(0, 1, 2, 3), listener = failListener)
      assert(failure.get() === null, "a barrier job submitted while held must wait, not fail")
      assert(scheduler.barrierJobIdToNumTasksCheckFailures.isEmpty,
        "the retry budget must not be consumed while held")
    } finally {
      myScheduler.executorsHeldForTest = false
    }
  }

  test("pipelined shuffle: an over-capacity 3-stage all-pipelined chain is rejected up front") {
    // A 3-stage all-pipelined chain A->B->C has whole-group demand 2+2+2 = 6. With capacity 3 it
    // cannot co-fit, so the up-front gang admission check (handleJobSubmitted) fails the job before
    // any stage is created -- leaving no scheduler state behind (assertDataStructuresEmpty). This
    // covers a multi-stage group in addition to the 2-stage "group too large" case.
    val rddA = new MyRDD(sc, 2, Nil) // touch sc first so `scheduler` is initialized
    scheduler.asInstanceOf[MyDAGScheduler].maxConcurrentTasksForTest = 3
    try {
      val depAB = new PipelinedShuffleDependency(rddA, new HashPartitioner(2))
      val rddB = new MyRDD(sc, 2, List(depAB), tracker = mapOutputTracker)
      val depBC = new PipelinedShuffleDependency(rddB, new HashPartitioner(2))
      val rddC = new MyRDD(sc, 2, List(depBC), tracker = mapOutputTracker)
      val failure = new java.util.concurrent.atomic.AtomicReference[Exception]()
      val failListener = new JobListener {
        override def taskSucceeded(index: Int, result: Any): Unit = {}
        override def jobFailed(exception: Exception): Unit = failure.set(exception)
      }
      submit(rddC, Array(0, 1), listener = failListener)

      assert(failure.get() != null, "an over-large 3-stage pipelined chain must fail the job")
      assert(failure.get().getMessage.contains("CONCURRENT_SCHEDULER_INSUFFICIENT_SLOT") ||
        failure.get().getMessage.contains("concurrent task slots"),
        s"expected an insufficient-slot error, got: ${failure.get().getMessage}")
      // No stage is created for a job rejected up front.
      assert(taskSets.isEmpty, "no stage should be submitted for an up-front-rejected group")
      assertDataStructuresEmpty()
    } finally {
      scheduler.asInstanceOf[MyDAGScheduler].maxConcurrentTasksForTest = 1000
    }
  }

  test("pipelined shuffle: a group that fits is co-scheduled (slot check passes)") {
    // Producer (2) + consumer (2) = 4 tasks <= 16 slots: co-scheduled normally, no abort.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    submit(consumerRdd, Array(0, 1))
    assert(taskSets.size === 2, "group fits, so producer and consumer are co-scheduled")
    completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
    complete(taskSets(1), Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: a group that fits total capacity but not FREE slots fails fast") {
    // Admission is decided against currently-FREE slots, not total capacity. A group of
    // producer(2) + consumer(2) = 4 tasks fits a 10-slot cluster in principle, but if 8 slots are
    // already occupied by OTHER work only 2 are free -- the group cannot co-fit right now and must
    // fail fast rather than queue forever. Under the old total-capacity check this would wrongly be
    // admitted (4 <= 10) and then hang. outstandingTasksForOtherWork already excludes the group's
    // own members, so we report 8 directly.
    val producerRdd = new MyRDD(sc, 2, Nil) // touch sc first so `scheduler` is initialized
    val myScheduler = scheduler.asInstanceOf[MyDAGScheduler]
    myScheduler.maxConcurrentTasksForTest = 10
    // 8 of 10 slots busy elsewhere -> 2 free
    myScheduler.outstandingTasksForOtherWorkForTest = (_, _) => 8
    try {
      val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
      val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
      val failure = new java.util.concurrent.atomic.AtomicReference[Exception]()
      val failListener = new JobListener {
        override def taskSucceeded(index: Int, result: Any): Unit = {}
        override def jobFailed(exception: Exception): Unit = failure.set(exception)
      }
      submit(consumerRdd, Array(0, 1), listener = failListener)

      assert(failure.get() != null,
        "a group that fits total but not free slots must fail the job (free-slot check)")
      assert(failure.get().getMessage.contains("CONCURRENT_SCHEDULER_INSUFFICIENT_SLOT") ||
        failure.get().getMessage.contains("currently free"),
        s"expected a free-slot insufficient-slot error, got: ${failure.get().getMessage}")
      assertDataStructuresEmpty()
    } finally {
      myScheduler.maxConcurrentTasksForTest = 1000
      myScheduler.outstandingTasksForOtherWorkForTest = (_, _) => 0
    }
  }

  test("pipelined shuffle: slot check can be disabled, admitting a group that exceeds capacity") {
    // With spark.scheduler.pipelinedGroup.slotCheck.enabled=false the admission check is skipped
    // entirely, so a group whose demand exceeds free slots is co-scheduled instead of failing fast.
    // Deployments that admit capacity out-of-band (e.g. a slot reservation) rely on this.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val myScheduler = scheduler.asInstanceOf[MyDAGScheduler]
    myScheduler.maxConcurrentTasksForTest = 2 // demand 4 > 2 slots: would fail if the check ran
    myScheduler.outstandingTasksForOtherWorkForTest = (_, _) => 0
    val prev = sc.conf.get(config.PIPELINED_GROUP_SLOT_CHECK_ENABLED)
    sc.conf.set(config.PIPELINED_GROUP_SLOT_CHECK_ENABLED, false)
    try {
      val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
      val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
      submit(consumerRdd, Array(0, 1))
      assert(taskSets.size === 2,
        "with the slot check disabled, the over-capacity group is co-scheduled, not rejected")
      completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
      complete(taskSets(1), Seq((Success, 42), (Success, 43)))
      assert(results === Map(0 -> 42, 1 -> 43))
      assertDataStructuresEmpty()
    } finally {
      myScheduler.maxConcurrentTasksForTest = 1000
      sc.conf.set(config.PIPELINED_GROUP_SLOT_CHECK_ENABLED, prev)
    }
  }

  test("pipelined shuffle: an invalid slot-check configuration fails only its job") {
    val dependency = new PipelinedShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val consumer = new MyRDD(sc, 2, List(dependency))
    val configKey = config.PIPELINED_GROUP_SLOT_CHECK_ENABLED.key
    sc.conf.set(configKey, "invalid")
    try {
      val error = submitAndCaptureFailure(consumer, Array(0, 1))
      assert(error.isInstanceOf[SparkIllegalArgumentException])
      checkError(
        exception = error.asInstanceOf[SparkIllegalArgumentException],
        condition = "INVALID_CONF_VALUE.TYPE_MISMATCH",
        parameters = immutable.Map(
          "confName" -> configKey,
          "confValue" -> "invalid",
          "confType" -> "boolean"))
      assertNoPipelinedSubmissionState(Seq(dependency.shuffleId))
      assert(taskSets.isEmpty)
      assert(results.isEmpty)
      assert(sparkListener.submittedStageInfos.isEmpty)
    } finally {
      sc.conf.remove(configKey)
    }

    submit(consumer, Array(0, 1))
    assert(failure === null)
    assert(taskSets.size === 2)
    completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
    complete(taskSets.last, Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: a group whose demand exactly equals free capacity is admitted") {
    // Boundary: demand == free capacity must be admitted, not rejected by an off-by-one (the check
    // is `demand > freeSlots`, not `>=`). 4 total slots, other-work occupancy 0 -> free 4 >= demand
    // 4 -> admitted. NOTE: the DAGScheduler up-front admission (rejectUnadmittablePipelinedGroup)
    // passes excludeStageIds = Set.empty (no job stage exists yet at admission time), so the
    // group's-own-members exclusion is NOT exercised here; that exclusion is genuinely covered by
    // TaskSchedulerImplSuite ("outstandingTasksForOtherWorkInProfile excludes the given stages").
    val producerRdd = new MyRDD(sc, 2, Nil)
    val myScheduler = scheduler.asInstanceOf[MyDAGScheduler]
    myScheduler.maxConcurrentTasksForTest = 4
    myScheduler.outstandingTasksForOtherWorkForTest = (_, _) => 0
    try {
      val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
      val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
      submit(consumerRdd, Array(0, 1))
      assert(taskSets.size === 2,
        "a group whose demand equals free capacity must be co-scheduled, not rejected")
      completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
      complete(taskSets(1), Seq((Success, 42), (Success, 43)))
      assert(results === Map(0 -> 42, 1 -> 43))
      assertDataStructuresEmpty()
    } finally {
      myScheduler.maxConcurrentTasksForTest = 1000
      myScheduler.outstandingTasksForOtherWorkForTest = (_, _) => 0
    }
  }

  test("SPARK-62875: pipelined shuffle: admission reads the outstanding tasks before the " +
      "capacity") {
    // An executor can start decommissioning while admission runs. The count of outstanding tasks
    // leaves out the tasks of a decommissioning executor, and the capacity leaves out its slots.
    // Reading the capacity first could count that executor's slots while its tasks are already
    // left out, and admit a group that does not fit. Here the capacity becomes sufficient only
    // when the outstanding tasks are read, so the group is admitted only if that read comes first.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val myScheduler = scheduler.asInstanceOf[MyDAGScheduler]
    myScheduler.maxConcurrentTasksForTest = 0
    myScheduler.outstandingTasksForOtherWorkForTest = (_, _) => {
      myScheduler.maxConcurrentTasksForTest = 4
      0
    }
    val prev = sc.conf.get(config.PIPELINED_GROUP_SLOT_CHECK_ENABLED)
    sc.conf.set(config.PIPELINED_GROUP_SLOT_CHECK_ENABLED, true)
    try {
      val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
      val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
      submit(consumerRdd, Array(0, 1))
      assert(taskSets.size === 2,
        "the group fits the capacity that is read after the outstanding tasks")
      completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
      complete(taskSets(1), Seq((Success, 42), (Success, 43)))
      assert(results === Map(0 -> 42, 1 -> 43))
      assertDataStructuresEmpty()
    } finally {
      myScheduler.maxConcurrentTasksForTest = 1000
      myScheduler.outstandingTasksForOtherWorkForTest = (_, _) => 0
      sc.conf.set(config.PIPELINED_GROUP_SLOT_CHECK_ENABLED, prev)
    }
  }

  test("pipelined shuffle: admission counts a reused producer once (diamond rejected for " +
      "fan-out, not for slots)") {
    // Fan-out/diamond: ONE PipelinedShuffleDependency (one producer, one shuffle id) is read by TWO
    // consumers that are then narrow-joined into the result. Fan-out is unsupported, so the group
    // is ultimately rejected -- but WHICH rejection it gets proves the admission demand is deduped.
    // The up-front slot admission (rejectUnadmittablePipelinedGroup) runs BEFORE the fan-out idiom
    // check (checkPipelinedJobSupported). Execution creates ONE producer stage
    // (getOrCreateShuffleMapStage keys on shuffle id), so the real concurrent demand is
    // producer(2) + result(2) = 4. Counting the producer once per consumer EDGE would inflate it
    // to 6. Pinning capacity to exactly 4: the deduped group PASSES the slot check and is then
    // rejected for fan-out (PIPELINED_SHUFFLE_UNSUPPORTED); a double-counted group (6 > 4) would
    // instead be rejected earlier for CONCURRENT_SCHEDULER_INSUFFICIENT_SLOT. So a dedup regression
    // flips the error class -- which this test detects.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val myScheduler = scheduler.asInstanceOf[MyDAGScheduler]
    myScheduler.maxConcurrentTasksForTest = 4
    myScheduler.outstandingTasksForOtherWorkForTest = (_, _) => 0
    try {
      val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
      val consumer1 = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
      val consumer2 = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
      // Narrow-join the two consumers into the result stage; the same pipelined dependency is thus
      // referenced from two distinct consumer RDDs, exercising the per-edge double-count.
      val resultRdd = new MyRDD(
        sc, 2, List(new OneToOneDependency(consumer1), new OneToOneDependency(consumer2)),
        tracker = mapOutputTracker)
      val failure = submitAndCaptureFailure(resultRdd, Array(0, 1))
      // Rejected for fan-out (demand fit within capacity 4), NOT for slots -- proving the reused
      // producer was counted once.
      assertPipelinedUnsupported(failure, "(fan-out / branching)")
      assert(!failure.getMessage.contains("CONCURRENT_SCHEDULER_INSUFFICIENT_SLOT"),
        s"a reused producer must be counted once (fit capacity 4), got a slot rejection: " +
          s"${failure.getMessage}")
      assertDataStructuresEmpty()
    } finally {
      myScheduler.maxConcurrentTasksForTest = 1000
      myScheduler.outstandingTasksForOtherWorkForTest = (_, _) => 0
    }
  }

  test("pipelined shuffle: admission counts a reused producer once across a wide fan-out " +
      "(rejected for fan-out, not for slots)") {
    // Wider fan-out: ONE producer feeds THREE consumers, all narrow-joined into the result. Real
    // demand is still producer(2) + result(2) = 4; a per-edge count would be 2 + 3*2 = 8. At
    // capacity 4 the deduped group passes the slot check and is rejected for fan-out; a
    // double-counted group (8 > 4) would be rejected first for insufficient slots. See the diamond
    // test above for the ordering rationale.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val myScheduler = scheduler.asInstanceOf[MyDAGScheduler]
    myScheduler.maxConcurrentTasksForTest = 4
    myScheduler.outstandingTasksForOtherWorkForTest = (_, _) => 0
    try {
      val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
      val consumers = (0 until 3).map { _ =>
        new OneToOneDependency(new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker))
      }.toList
      val resultRdd = new MyRDD(sc, 2, consumers, tracker = mapOutputTracker)
      val failure = submitAndCaptureFailure(resultRdd, Array(0, 1))
      assertPipelinedUnsupported(failure, "(fan-out / branching)")
      assert(!failure.getMessage.contains("CONCURRENT_SCHEDULER_INSUFFICIENT_SLOT"),
        s"a reused producer must be counted once (fit capacity 4), got a slot rejection: " +
          s"${failure.getMessage}")
      assertDataStructuresEmpty()
    } finally {
      myScheduler.maxConcurrentTasksForTest = 1000
      myScheduler.outstandingTasksForOtherWorkForTest = (_, _) => 0
    }
  }

  test("pipelined shuffle: two distinct shuffles over one producer RDD are both counted") {
    // Mirror case guarding against OVER-deduping. Two SEPARATE PipelinedShuffleDependency objects
    // are built over the SAME producer RDD; each calls newShuffleId() so they carry DISTINCT
    // shuffle ids and produce DISTINCT stages. Both must be counted: demand is producer1(2) +
    // producer2(2) + result(2) = 6. Deduping on producer RDD (instead of shuffle id) would drop one
    // and undercount to 4. Capacity 5 must REJECT the true 6-task group; if it were wrongly deduped
    // to 4 it would be admitted. The two producer stages share an RDD but are separate shuffles.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val myScheduler = scheduler.asInstanceOf[MyDAGScheduler]
    myScheduler.maxConcurrentTasksForTest = 5
    myScheduler.outstandingTasksForOtherWorkForTest = (_, _) => 0
    try {
      val dep1 = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
      val dep2 = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
      assert(dep1.shuffleId != dep2.shuffleId, "the two deps must carry distinct shuffle ids")
      val consumer1 = new MyRDD(sc, 2, List(dep1), tracker = mapOutputTracker)
      val consumer2 = new MyRDD(sc, 2, List(dep2), tracker = mapOutputTracker)
      val resultRdd = new MyRDD(
        sc, 2, List(new OneToOneDependency(consumer1), new OneToOneDependency(consumer2)),
        tracker = mapOutputTracker)
      val failure = new java.util.concurrent.atomic.AtomicReference[Exception]()
      val failListener = new JobListener {
        override def taskSucceeded(index: Int, result: Any): Unit = {}
        override def jobFailed(exception: Exception): Unit = failure.set(exception)
      }
      submit(resultRdd, Array(0, 1), listener = failListener)
      assert(failure.get() != null,
        "a 6-task group over 5 slots must fail fast; both distinct shuffles must be counted")
      assert(failure.get().getMessage.contains("CONCURRENT_SCHEDULER_INSUFFICIENT_SLOT") ||
        failure.get().getMessage.contains("concurrent task slots"),
        s"expected an insufficient-slot error, got: ${failure.get().getMessage}")
      assert(taskSets.isEmpty, "no stage should be submitted for an up-front-rejected group")
      assertDataStructuresEmpty()
    } finally {
      myScheduler.maxConcurrentTasksForTest = 1000
      myScheduler.outstandingTasksForOtherWorkForTest = (_, _) => 0
    }
  }

  // ==========================================================================================
  // Group-observable completion
  // ==========================================================================================

  test("pipelined shuffle: a consumer that finishes early does not end the job or cancel its " +
      "still-running producer") {
    // producer (shuffle map) --[pipelined]--> consumer (result). Consumer is co-scheduled; if its
    // result tasks finish before the producer, its completion MUST be deferred -- otherwise the job
    // would end and cancelRunningIndependentStages would cancel the still-running producer.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    submit(consumerRdd, Array(0, 1))
    assert(taskSets.size === 2)
    val producerStageId = taskSets.head.stageId
    val consumerTaskSet = taskSets(1)

    // Consumer finishes FIRST (both result tasks succeed) while the producer is still running.
    complete(consumerTaskSet, Seq((Success, 42), (Success, 43)))
    // The job must NOT be finished yet, and the producer must still be running (not cancelled).
    assert(results.isEmpty, "consumer completion must be deferred until the producer finishes")
    assert(scheduler.runningStages.exists(_.rdd eq producerRdd),
      "the still-running producer must not be cancelled by the early-finishing consumer")
    assert(cancelledStages.isEmpty)

    // Now the producer finishes -> the deferred consumer completions replay -> the job completes.
    completeShuffleMapStageSuccessfully(producerStageId, 0, 2)
    assert(results === Map(0 -> 42, 1 -> 43),
      "deferred consumer completions should replay once the producer finishes")
    assertDataStructuresEmpty()
  }

  gridTest("pipelined shuffle: cancellation notifies owned completions before stage and job end")(
      Seq("buffered", "released", "partially replayed")) { phase =>
    val notifications = new LinkedBlockingQueue[(String, Int, Long)]()
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit = {
        notifications.add(("task", event.stageId, event.taskInfo.taskId))
      }
      override def onStageCompleted(event: SparkListenerStageCompleted): Unit = {
        notifications.add(("stage", event.stageInfo.stageId, -1L))
      }
      override def onJobEnd(event: SparkListenerJobEnd): Unit = {
        notifications.add(("job", event.jobId, -1L))
      }
    }
    sc.addSparkListener(listener)
    try {
      val producer = new MyRDD(sc, 2, Nil)
      val dependency = new PipelinedShuffleDependency(producer, new HashPartitioner(2))
      val consumer = new MyRDD(sc, 2, List(dependency), tracker = mapOutputTracker)
      val jobId = submit(consumer, Array(0, 1))
      val producerTasks = taskSets.head
      val consumerTasks = taskSets(1)
      val accumulator = sc.longAccumulator("cancelled pipelined results")
      consumerTasks.tasks.zipWithIndex.foreach { case (task, index) =>
        runEvent(makeCompletionEvent(task, Success, 42 + index,
          extraAccumUpdates = Seq(AccumulatorSuite.createLongAccum(
            "", initValue = 1, id = accumulator.id)),
          taskInfo = createFakeTaskInfoWithId(100L + index)))
      }
      runEvent(makeCompletionEvent(producerTasks.tasks(0), Success, makeMapStatus("hostA", 2),
        taskInfo = createFakeTaskInfoWithId(200L)))
      val lastProducerCompletion = makeCompletionEvent(
        producerTasks.tasks(1), Success, makeMapStatus("hostA", 2),
        taskInfo = createFakeTaskInfoWithId(201L))
      phase match {
        case "buffered" =>
          cancel(jobId)
        case "released" =>
          // Replays posted by the producer land behind the already-queued cancellation.
          dagEventProcessLoopTester.post(lastProducerCompletion)
          dagEventProcessLoopTester.post(JobCancelled(jobId, None))
          dagEventProcessLoopTester.runEvents()
        case "partially replayed" =>
          // Process one released completion, then cancel while the remaining tokens are queued.
          scheduler.handleTaskCompletion(lastProducerCompletion)
          val replayId = scheduler.pipelinedTaskCompletionReplays(
            consumerTasks.stageId).keys.head
          scheduler.handlePipelinedTaskCompletionReplay(
            PipelinedTaskCompletionReplay(consumerTasks.stageId, replayId))
          assert(results === Map(0 -> 42))
          scheduler.handleJobCancellation(jobId, None)
          dagEventProcessLoopTester.runEvents()
        case other => fail(s"Unexpected completion phase: $other")
      }
      sc.listenerBus.waitUntilEmpty()
      val recorded = notifications.asScala.toSeq
      val stageEnd = recorded.indexOf(("stage", consumerTasks.stageId, -1L))
      val jobEnd = recorded.indexOf(("job", jobId, -1L))
      assert(stageEnd >= 0 && jobEnd > stageEnd)
      Seq(100L, 101L).foreach { taskId =>
        val taskEnd = ("task", consumerTasks.stageId, taskId)
        assert(recorded.count(_ == taskEnd) === 1)
        assert(recorded.indexOf(taskEnd) < stageEnd,
          s"$phase completion $taskId was notified after its stage ended: $recorded")
      }
      val expectedResults = if (phase == "partially replayed") Map(0 -> 42) else Map.empty
      assert(results === expectedResults)
      assert(accumulator.value === (if (phase == "partially replayed") 1L else 0L))
      assert(failure != null)
      assertDataStructuresEmpty()
    } finally {
      sc.removeSparkListener(listener)
    }
  }

  test("pipelined shuffle: duplicate replay tokens are inert after success") {
    val taskEnds = new LinkedBlockingQueue[Long]()
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit = {
        taskEnds.add(event.taskInfo.taskId)
      }
    }
    sc.addSparkListener(listener)
    try {
      val producer = new MyRDD(sc, 2, Nil)
      val dependency = new PipelinedShuffleDependency(producer, new HashPartitioner(2))
      val consumer = new MyRDD(sc, 2, List(dependency), tracker = mapOutputTracker)
      submit(consumer, Array(0, 1))
      val consumerTasks = taskSets(1)
      val accumulator = sc.longAccumulator("replayed pipelined results")
      consumerTasks.tasks.zipWithIndex.foreach { case (task, index) =>
        runEvent(makeCompletionEvent(task, Success, 42 + index,
          extraAccumUpdates = Seq(AccumulatorSuite.createLongAccum(
            "", initValue = 1, id = accumulator.id)),
          taskInfo = createFakeTaskInfoWithId(100L + index)))
      }
      // An extra successful attempt for an already-completed output must be notified even when
      // earlier replays finish the stage, but must not replace the output or run twice.
      runEvent(makeCompletionEvent(consumerTasks.tasks(0), Success, 999,
        extraAccumUpdates = Seq(AccumulatorSuite.createLongAccum(
          "", initValue = 1, id = accumulator.id)),
        taskInfo = createFakeTaskInfoWithId(102L)))
      runEvent(makeCompletionEvent(taskSets.head.tasks(0), Success, makeMapStatus("hostA", 2)))
      scheduler.handleTaskCompletion(makeCompletionEvent(
        taskSets.head.tasks(1), Success, makeMapStatus("hostA", 2)))
      val replayIds = scheduler.pipelinedTaskCompletionReplays(
        consumerTasks.stageId).keys.toSeq
      replayIds.foreach { replayId =>
        dagEventProcessLoopTester.post(
          PipelinedTaskCompletionReplay(consumerTasks.stageId, replayId))
      }
      dagEventProcessLoopTester.runEvents()
      sc.listenerBus.waitUntilEmpty()
      Seq(100L, 101L, 102L).foreach { taskId =>
        assert(taskEnds.asScala.count(_ == taskId) === 1)
      }
      assert(results === Map(0 -> 42, 1 -> 43))
      assert(accumulator.value === 2L)
      assertDataStructuresEmpty()
    } finally {
      sc.removeSparkListener(listener)
    }
  }

  gridTest("pipelined shuffle: scheduler stop drains buffered and released completions")(
      Seq(false, true)) { released =>
    val taskEnds = new LinkedBlockingQueue[Long]()
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit = {
        taskEnds.add(event.taskInfo.taskId)
      }
    }
    sc.addSparkListener(listener)
    try {
      val producer = new MyRDD(sc, 2, Nil)
      val dependency = new PipelinedShuffleDependency(producer, new HashPartitioner(2))
      val consumer = new MyRDD(sc, 2, List(dependency), tracker = mapOutputTracker)
      submit(consumer, Array(0, 1))
      val consumerTasks = taskSets(1)
      consumerTasks.tasks.zipWithIndex.foreach { case (task, index) =>
        runEvent(makeCompletionEvent(task, Success, 42 + index,
          taskInfo = createFakeTaskInfoWithId(100L + index)))
      }
      if (released) {
        runEvent(makeCompletionEvent(taskSets.head.tasks(0), Success, makeMapStatus("hostA", 2)))
        scheduler.handleTaskCompletion(makeCompletionEvent(
          taskSets.head.tasks(1), Success, makeMapStatus("hostA", 2)))
        assert(scheduler.pipelinedTaskCompletionReplays.nonEmpty)
      }
      scheduler.cleanUpAfterSchedulerStop()
      dagEventProcessLoopTester.runEvents()
      sc.listenerBus.waitUntilEmpty()
      Seq(100L, 101L).foreach { taskId =>
        assert(taskEnds.asScala.count(_ == taskId) === 1)
      }
      assert(results.isEmpty)
      assert(scheduler.dependentStageMap.isEmpty)
      assert(scheduler.pipelinedTaskCompletionReplays.isEmpty)
      assert(failure != null)
    } finally {
      sc.removeSparkListener(listener)
    }
  }

  test("pipelined shuffle: interrupted stop waits for an in-flight completion replay") {
    val notifications = new LinkedBlockingQueue[(String, Int, Long)]()
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit = {
        notifications.add(("task", event.stageId, event.taskInfo.taskId))
      }
      override def onStageCompleted(event: SparkListenerStageCompleted): Unit = {
        notifications.add(("stage", event.stageInfo.stageId, -1L))
      }
      override def onJobEnd(event: SparkListenerJobEnd): Unit = {
        notifications.add(("job", event.jobId, -1L))
      }
    }
    sc.addSparkListener(listener)
    val replayStarted = new CountDownLatch(1)
    val finishReplay = new CountDownLatch(1)
    val stopReturned = new CountDownLatch(1)
    val stopErrors = new LinkedBlockingQueue[Throwable]()
    @volatile var interruptedAfterStop = false
    val accumulator = new LongAccumulator {
      override def merge(other: AccumulatorV2[java.lang.Long, java.lang.Long]): Unit = {
        replayStarted.countDown()
        Uninterruptibles.awaitUninterruptibly(finishReplay)
        super.merge(other)
      }
    }
    sc.register(accumulator, "in-flight pipelined result")
    // DAGScheduler.stop() shuts down other services before it stops the event loop, and any of
    // them can briefly park the stop thread (e.g. a ThreadPoolExecutor's mainLock). Such a park
    // also reads as WAITING, and an uninterruptible lock wait clears the interrupt flag, so the
    // state checks below cannot tell it from the join. Releasing the replay then lets the loop
    // run the next one before stop() marks it stopped. Signal entry to EventLoop.stop() so the
    // checks below can only observe its join, which starts after the loop is marked stopped.
    val eventLoopStopEntered = new CountDownLatch(1)
    val eventLoop = new DAGSchedulerEventProcessLoop(scheduler) {
      override def stop(): Unit = {
        eventLoopStopEntered.countDown()
        super.stop()
      }
    }
    val stopThread = new Thread("stop-pipelined-scheduler") {
      override def run(): Unit = {
        try {
          scheduler.stop()
          interruptedAfterStop = isInterrupted
        } catch {
          case t: Throwable => stopErrors.add(t)
        } finally {
          stopReturned.countDown()
        }
      }
    }
    try {
      val producer = new MyRDD(sc, 2, Nil)
      val dependency = new PipelinedShuffleDependency(producer, new HashPartitioner(2))
      val consumer = new MyRDD(sc, 2, List(dependency), tracker = mapOutputTracker)
      val jobId = submit(consumer, Array(0, 1))
      val producerTasks = taskSets.head
      val consumerTasks = taskSets(1)
      consumerTasks.tasks.zipWithIndex.foreach { case (task, index) =>
        runEvent(makeCompletionEvent(task, Success, 42 + index,
          extraAccumUpdates = Seq(AccumulatorSuite.createLongAccum(
            "", initValue = 1, id = accumulator.id)),
          taskInfo = createFakeTaskInfoWithId(100L + index)))
      }
      runEvent(makeCompletionEvent(producerTasks.tasks(0), Success, makeMapStatus("hostA", 2)))
      scheduler.setEventProcessLoop(eventLoop)
      eventLoop.start()
      eventLoop.post(makeCompletionEvent(
        producerTasks.tasks(1), Success, makeMapStatus("hostA", 2)))
      assert(replayStarted.await(10, TimeUnit.SECONDS))

      stopThread.start()
      assert(eventLoopStopEntered.await(10, TimeUnit.SECONDS))
      eventually(eventuallyTimeout(10.seconds)) {
        assert(stopThread.getState === Thread.State.WAITING)
      }
      stopThread.interrupt()
      // Wait until the interrupted join has either returned or resumed waiting for the replay.
      eventually(eventuallyTimeout(10.seconds)) {
        // The join monitor keeps the wait-state and interrupt observations consistent.
        eventLoop.eventThread.synchronized {
          assert(stopReturned.getCount == 0 ||
            (stopThread.getState == Thread.State.WAITING && !stopThread.isInterrupted))
        }
      }
      val stoppedBeforeReplayFinished = stopReturned.getCount == 0
      finishReplay.countDown()
      assert(stopReturned.await(10, TimeUnit.SECONDS))
      eventLoop.eventThread.join(10000)
      assert(!eventLoop.isActive)
      assert(stopErrors.isEmpty)
      assert(interruptedAfterStop)
      sc.listenerBus.waitUntilEmpty()

      val recorded = notifications.asScala.toSeq
      val stageEnd = recorded.indexOf(("stage", consumerTasks.stageId, -1L))
      val jobEnd = recorded.indexOf(("job", jobId, -1L))
      assert(stageEnd >= 0 && jobEnd > stageEnd)
      Seq(100L, 101L).foreach { taskId =>
        val taskEnd = ("task", consumerTasks.stageId, taskId)
        assert(recorded.count(_ == taskEnd) === 1)
        assert(recorded.indexOf(taskEnd) < stageEnd)
      }
      assert(!stoppedBeforeReplayFinished)
      assert(results === Map(0 -> 42))
      assert(accumulator.value === 1L)
      assert(failure != null)
      assert(scheduler.dependentStageMap.isEmpty)
      assert(scheduler.pipelinedTaskCompletionReplays.isEmpty)
    } finally {
      finishReplay.countDown()
      stopThread.join(10000)
      eventLoop.stop()
      sc.removeSparkListener(listener)
    }
  }

  test("pipelined shuffle: producer-then-consumer ordering completes normally (no deferral " +
      "needed)") {
    // Sanity: when the producer finishes before the consumer's tasks complete, there is nothing to
    // defer and the job completes as usual.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    submit(consumerRdd, Array(0, 1))
    val producerStageId = taskSets.head.stageId
    val consumerTaskSet = taskSets(1)

    completeShuffleMapStageSuccessfully(producerStageId, 0, 2)
    complete(consumerTaskSet, Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: deferred consumer completions are dropped when the producer fails") {
    // If a producer fails while a co-scheduled consumer's completions are buffered, those buffered
    // successes must be DROPPED (not applied): the group is torn down / the job fails, and applying
    // a partial consumer success would be incorrect (S6). The buffered tasks genuinely succeeded,
    // so their TaskEnd events are still emitted on the drop path (otherwise listeners that track
    // active tasks would believe these tasks are still running); only the stage/job-completion
    // bookkeeping is withheld.
    val taskEndCount = new java.util.concurrent.atomic.AtomicInteger(0)
    val countingListener = new SparkListener {
      override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = taskEndCount.incrementAndGet()
    }
    sc.addSparkListener(countingListener)
    try {
      val producerRdd = new MyRDD(sc, 2, Nil)
      val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
      val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
      val failure = new java.util.concurrent.atomic.AtomicReference[Exception]()
      val failListener = new JobListener {
        override def taskSucceeded(index: Int, result: Any): Unit = results.put(index, result)
        override def jobFailed(exception: Exception): Unit = failure.set(exception)
      }
      submit(consumerRdd, Array(0, 1), listener = failListener)
      val producerTaskSet = taskSets.head
      val consumerTaskSet = taskSets(1)

      // Consumer finishes early -> its whole completion events are buffered (deferred): no result
      // and no TaskEnd yet, since the entire event is withheld until the producer's fate is known.
      complete(consumerTaskSet, Seq((Success, 42), (Success, 43)))
      assert(results.isEmpty, "consumer completions should be buffered while the producer runs")
      sc.listenerBus.waitUntilEmpty(10000)
      assert(taskEndCount.get() === 0,
        "buffered consumer completions must not fire TaskEnd until released; got " +
          taskEndCount.get())

      // The producer now FAILS its whole task set. The job fails; the buffered consumer successes
      // must NOT be applied as results, but their TaskEnd events ARE emitted on the drop path so
      // active-task-tracking listeners see the tasks finish.
      failed(producerTaskSet, "producer blew up")
      assert(failure.get() != null, "job should fail when the producer fails")
      assert(results.isEmpty,
        "buffered consumer successes must be dropped when the producer fails, not applied")
      sc.listenerBus.waitUntilEmpty(10000)
      assert(taskEndCount.get() === 2,
        "drop path must emit the buffered consumer TaskEnd events; got " + taskEndCount.get())
      assertDataStructuresEmpty()
    } finally {
      sc.removeSparkListener(countingListener)
    }
  }

  test("pipelined shuffle: a fan-in consumer's buffered successes are dropped as soon as one " +
      "producer fails, even if another later succeeds") {
    // Fan-in: a consumer co-scheduled with TWO pipelined producers (A and B). If A fails, the
    // consumer's buffered successes must be DROPPED -- they were computed against A's now-invalid
    // output, and the group is failed as a unit (S6). The drop happens immediately when A fails,
    // not deferred until the last producer finishes: so even if B later succeeds, the consumer has
    // already been dropped and B's completion is a clean no-op (it must NOT replay the successes).
    val producerA = new MyRDD(sc, 2, Nil)
    val psdA = new PipelinedShuffleDependency(producerA, new HashPartitioner(2))
    val producerB = new MyRDD(sc, 2, Nil)
    val psdB = new PipelinedShuffleDependency(producerB, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(psdA, psdB), tracker = mapOutputTracker)
    submit(consumerRdd, Array(0, 1))
    assert(taskSets.size === 3, s"A, B and the consumer must be co-scheduled; got ${taskSets.size}")
    val consumerTaskSet =
      taskSets.find(ts => scheduler.stageIdToStage(ts.stageId).rdd eq consumerRdd).get
    val stageA = scheduler.stageIdToStage(
      taskSets.find(ts => scheduler.stageIdToStage(ts.stageId).rdd eq producerA).get.stageId)
    val stageB = scheduler.stageIdToStage(
      taskSets.find(ts => scheduler.stageIdToStage(ts.stageId).rdd eq producerB).get.stageId)
    val consumerStage = scheduler.stageIdToStage(consumerTaskSet.stageId)

    // Consumer finishes early -> its successes are buffered against BOTH A and B.
    complete(consumerTaskSet, Seq((Success, 42), (Success, 43)))
    assert(results.isEmpty, "consumer completions should be buffered while its producers run")
    assert(scheduler.dependentStageMap.get(consumerStage).exists(_.parents.size == 2),
      "the consumer must be deferred against both producers")

    // A fails: the consumer is dropped immediately (not retained pending B), and no result applied.
    // (Driven via markStageAsFinished directly; the job-failure teardown that would normally follow
    // is exercised by the group-atomic-failure tests in a later PR -- here we assert only the
    // drop-vs-replay outcome.)
    scheduler.markStageAsFinished(stageA, errorMessage = Some("producer A blew up"))
    assert(!scheduler.dependentStageMap.contains(consumerStage),
      "the consumer's deferral must be dropped as soon as a producer fails")
    assert(results.isEmpty, "a fan-in consumer's buffered successes must not be applied on failure")

    // B now succeeds: the consumer is already gone, so this is a clean no-op -- it must NOT replay.
    scheduler.runningStages += stageB
    completeShuffleMapStageSuccessfully(stageB.id, 0, 2)
    assert(results.isEmpty,
      s"a dropped fan-in consumer must not replay when a surviving producer succeeds; got $results")
  }

  test("pipelined shuffle: a fan-in group leaks no scheduler state when a producer fails and the " +
      "job is torn down") {
    // Leak check for the multi-producer (fan-in) deferral: a consumer deferred against TWO
    // producers buffers its completions; when one producer fails and the job is torn down, ALL
    // scheduler state -- the consumer's dependentStageMap deferral keyed on both producers --
    // must be cleaned up. The sibling "dropped as soon as one producer fails" test stops at the
    // drop-vs-replay outcome; this one drives the failure to full job teardown and asserts no leak.
    val producerA = new MyRDD(sc, 2, Nil)
    val psdA = new PipelinedShuffleDependency(producerA, new HashPartitioner(2))
    val producerB = new MyRDD(sc, 2, Nil)
    val psdB = new PipelinedShuffleDependency(producerB, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(psdA, psdB), tracker = mapOutputTracker)
    val failure = new java.util.concurrent.atomic.AtomicReference[Exception]()
    val failListener = new JobListener {
      override def taskSucceeded(index: Int, result: Any): Unit = results.put(index, result)
      override def jobFailed(exception: Exception): Unit = failure.set(exception)
    }
    submit(consumerRdd, Array(0, 1), listener = failListener)
    assert(taskSets.size === 3, s"A, B and the consumer must be co-scheduled; got ${taskSets.size}")
    val consumerTaskSet =
      taskSets.find(ts => scheduler.stageIdToStage(ts.stageId).rdd eq consumerRdd).get
    val consumerStage = scheduler.stageIdToStage(consumerTaskSet.stageId)
    val producerATaskSet =
      taskSets.find(ts => scheduler.stageIdToStage(ts.stageId).rdd eq producerA).get

    // Consumer finishes early -> buffered (deferred) against BOTH producers.
    complete(consumerTaskSet, Seq((Success, 42), (Success, 43)))
    assert(results.isEmpty, "consumer completions should be buffered while its producers run")
    assert(scheduler.dependentStageMap.get(consumerStage).exists(_.parents.size == 2),
      "the consumer must be deferred against both producers")

    // Producer A fails its whole task set -> the job fails and the group is torn down.
    failed(producerATaskSet, "producer A blew up")
    assert(failure.get() != null, "the job must fail when a fan-in producer fails")
    assert(results.isEmpty, "buffered consumer successes must be dropped, not applied, on failure")
    sc.listenerBus.waitUntilEmpty(10000)
    // The whole point: no leak. Every scheduler map (including the two-parent deferral) empties.
    assertDataStructuresEmpty()
  }

  test("SPARK-63032: pending executor loss aborts the pipelined group before YARN reports " +
      "preemption but sends TaskEnd only with the final reason") {
    val dep = new PipelinedShuffleDependency(new MyRDD(sc, 1, Nil), new HashPartitioner(1))
    submit(new MyRDD(sc, 1, List(dep), tracker = mapOutputTracker), Array(0))
    val producer = taskSets.head
    val ends = new LinkedBlockingQueue[SparkListenerTaskEnd]()
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit = ends.add(event)
    }
    sc.addSparkListener(listener)
    // Launch the captured producer through the real loss and result handling paths.
    val tasks = new TaskSchedulerImpl(sc, maxTaskFailures = 4, isLocal = true)
    tasks.initialize(new org.apache.spark.scheduler.FakeSchedulerBackend)
    tasks.setDAGScheduler(scheduler)
    try {
      tasks.submitTasks(producer)
      val task = tasks.resourceOffers(IndexedSeq(WorkerOffer("exec", "host", 1))).flatten.head
      tasks.statusUpdate(task.taskId, TaskState.RUNNING, null)
      tasks.executorLost(task.executorId, LossReasonPending)
      dagEventProcessLoopTester.runEvents()
      assert(failure.isInstanceOf[PipelinedGroupLostException])
      assertDataStructuresEmpty()
      sc.listenerBus.waitUntilEmpty(10000)
      assert(ends.isEmpty)

      val preempted = ExecutorExited(-102, exitCausedByApp = false, "Container was preempted.")
      tasks.executorLost(task.executorId, preempted)
      dagEventProcessLoopTester.runEvents()
      sc.listenerBus.waitUntilEmpty(10000)
      assert(ends.asScala.map(_.reason).toList == List(
        ExecutorLostFailure(task.executorId, exitCausedByApp = false, Some(preempted.message))))
      assert(ends.element().taskInfo.taskId == task.taskId)
      assert(tasks.taskSetManagerForAttempt(producer.stageId, producer.stageAttemptId).isEmpty)
    } finally {
      tasks.stop()
      sc.removeSparkListener(listener)
    }
  }

  test("pipelined shuffle: peer failure after a group executor with a live task goes inactive " +
      "surfaces PipelinedGroupLostException") {
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    submit(consumerRdd, Array(0, 1))
    val producerTs = taskSets.head
    val consumerTs =
      taskSets.find(ts => scheduler.stageIdToStage(ts.stageId).rdd eq consumerRdd).get
    // stageDependsOn also finds the job reading the same RDD through a different shuffle.
    // Its group has not lost an executor, so it should see only the original peer failure.
    val otherDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val otherListener = new SimpleListener
    submit(new MyRDD(sc, 2, List(otherDep), tracker = mapOutputTracker), Array(0, 1),
      listener = otherListener)
    assert(otherListener.failure == null)
    lostStageId = Some(consumerTs.stageId)
    try {
      failed(producerTs, "Connection reset by peer")
      assert(failure.isInstanceOf[PipelinedGroupLostException],
        s"expected PipelinedGroupLostException when a group executor is lost, got: $failure")
      assert(otherListener.failure.getClass == classOf[SparkException])
      assert(otherListener.failure.getMessage.contains("Connection reset by peer"))
    } finally {
      lostStageId = None
    }
    sc.listenerBus.waitUntilEmpty(10000)
    assertDataStructuresEmpty()
  }

  for (lostVisitIdx <- 0 until 3) {
    test("SPARK-63032: pipelined peer failure deferral classifies all dependent jobs and " +
        s"preserves GroupLost on replay (lost visit index: $lostVisitIdx)") {
      // Three jobs share producerRdd across distinct pipelined shuffles. activeJobs is a HashSet
      // over identity hashCode, so pick the GroupLost job by abortStage's actual visit order to
      // cover GroupLost visited before, between, and after Deferred jobs, and assert the visit
      // sequence directly.
      val producerRdd = new MyRDD(sc, 2, Nil)
      val listeners = new HashMap[Int, SimpleListener]()
      for (_ <- 0 until 3) {
        val dep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
        val consumerRdd = new MyRDD(sc, 2, List(dep), tracker = mapOutputTracker)
        val listener = new SimpleListener
        listeners(submit(consumerRdd, Array(0, 1), listener = listener)) = listener
      }
      val producerTs = taskSets.head
      val visitOrder = scheduler.activeJobs.filter(j => listeners.contains(j.jobId)).toSeq
      assert(visitOrder.size === 3)
      val expectedSets = visitOrder.map(j => scheduler.jobIdToStageIds(j.jobId).toSet)
      val lostJob = visitOrder(lostVisitIdx)
      val deferredJobs = visitOrder.patch(lostVisitIdx, Nil, 1)
      lostStageId = Some(lostJob.finalStage.id)
      deferredStageIds ++= deferredJobs.map(_.finalStage.id)
      classifiedStageSets.clear()
      try {
        failed(producerTs, "Connection reset by peer")
        assert(listeners.values.forall(_.failure == null))
        assert(classifiedStageSets.toSeq === expectedSets)
        assert(deferredReplays.size === 1)
        lostStageId = None
        deferredStageIds.clear()
        classifiedStageSets.clear()
        runEvent(deferredReplays.head)
        assert(classifiedStageSets.toSeq === expectedSets.patch(lostVisitIdx, Nil, 1))
        assert(listeners(lostJob.jobId).failure.isInstanceOf[PipelinedGroupLostException])
        for (job <- deferredJobs) {
          assert(listeners(job.jobId).failure.getClass == classOf[SparkException])
          assert(listeners(job.jobId).failure.getMessage.contains("Connection reset by peer"))
        }
      } finally {
        lostStageId = None
        deferredStageIds.clear()
        deferredReplays.clear()
        classifiedStageSets.clear()
      }
      sc.listenerBus.waitUntilEmpty(10000)
      assertDataStructuresEmpty()
    }
  }

  test("pipelined shuffle: a multi-producer consumer's buffered successes are dropped when one " +
      "producer fails (no stale replay via a sibling)") {
    // Group-atomic drop across MULTIPLE producers. Consumer C reads TWO pipelined producers P1 and
    // P2 (a join; purely all-pipelined, no regular shuffle). C finishes early -> its successes are
    // buffered against BOTH producers. If P1 then fails, the whole group must be torn down and C's
    // successes DROPPED -- they depended on P1's (now-invalid) output. Note the release path
    // evaluates producerFailed per finishing producer, so a naive impl could remove P1
    // (parents still has P2, no drop), then later see P2 "succeed" and REPLAY. This asserts the
    // shipped stack drops instead: a member failure aborts the whole group, which tears C down.
    val rddP1 = new MyRDD(sc, 2, Nil)
    val psdP1 = new PipelinedShuffleDependency(rddP1, new HashPartitioner(2))
    val rddP2 = new MyRDD(sc, 2, Nil)
    val psdP2 = new PipelinedShuffleDependency(rddP2, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(psdP1, psdP2), tracker = mapOutputTracker)
    val failure = new java.util.concurrent.atomic.AtomicReference[Exception]()
    val failListener = new JobListener {
      override def taskSucceeded(index: Int, result: Any): Unit = results.put(index, result)
      override def jobFailed(exception: Exception): Unit = failure.set(exception)
    }
    submit(consumerRdd, Array(0, 1), listener = failListener)
    // P1, P2, and C are all co-scheduled (purely all-pipelined join, admitted up front).
    assert(taskSets.size === 3, s"expected P1, P2, consumer co-scheduled, got ${taskSets.size}")
    val tsP1 = taskSets.find(ts => scheduler.stageIdToStage(ts.stageId).rdd eq rddP1).get
    val tsC = taskSets.find(ts => scheduler.stageIdToStage(ts.stageId).rdd eq consumerRdd).get

    // Consumer finishes early -> buffered against both P1 and P2.
    complete(tsC, Seq((Success, 42), (Success, 43)))
    assert(results.isEmpty, "consumer completions should be buffered while producers run")
    assert(scheduler.dependentStageMap.keys.exists(_.rdd eq consumerRdd),
      "consumer should be deferred against its two producers")

    // P1 fails. The group is torn down; C's buffered successes must be DROPPED, never replayed --
    // even though P2 has not (and now will not) complete.
    failed(tsP1, "producer P1 blew up")
    assert(failure.get() != null, "the job must fail when a pipelined producer fails")
    assert(results.isEmpty,
      "a multi-producer consumer's buffered successes must be dropped when any producer fails")
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: a deferred consumer task fires its TaskEnd exactly once (at replay)") {
    // A deferred CompletionEvent must have its side effects (task-end listener event, accumulator
    // update) applied exactly once -- at replay -- not once when buffered and again when replayed.
    // The producer (2 tasks) and consumer (2 tasks) yield exactly 4 TaskEnd events total; a
    // buffer+replay double-post would inflate that count.
    val taskEndCount = new java.util.concurrent.atomic.AtomicInteger(0)
    val countingListener = new SparkListener {
      override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = taskEndCount.incrementAndGet()
    }
    sc.addSparkListener(countingListener)
    try {
      val producerRdd = new MyRDD(sc, 2, Nil)
      val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
      val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
      submit(consumerRdd, Array(0, 1))
      val producerStageId = taskSets.head.stageId
      val consumerTaskSet = taskSets(1)

      // Consumer finishes first -> its two completions are buffered (deferred, no TaskEnd yet).
      complete(consumerTaskSet, Seq((Success, 42), (Success, 43)))
      assert(results.isEmpty, "consumer job result must be deferred until the producer finishes")
      sc.listenerBus.waitUntilEmpty(10000)
      assert(taskEndCount.get() === 0,
        "deferred consumer completions must not fire TaskEnd until replay; got " +
          taskEndCount.get())

      // Producer finishes -> the two deferred consumer completions replay.
      completeShuffleMapStageSuccessfully(producerStageId, 0, 2)
      assert(results === Map(0 -> 42, 1 -> 43))
      sc.listenerBus.waitUntilEmpty(10000)

      // Exactly 4 TaskEnd events (2 producer + 2 consumer). A double-post from buffer+replay would
      // make it 6 (the 2 consumer tasks counted twice).
      assert(taskEndCount.get() === 4,
        s"expected 4 TaskEnd events (no buffer+replay duplication), got ${taskEndCount.get()}")
      assertDataStructuresEmpty()
    } finally {
      sc.removeSparkListener(countingListener)
    }
  }

  test("pipelined shuffle: releasing a deferral is gated on the producer being genuinely done") {
    // Regression for the "producer finished but not available -> resubmitted" hazard: a
    // ShuffleMapStage producer that reaches markStageAsFinished with no error but is NOT available
    // (some output missing, so it will be resubmitted) must NOT release/replay its deferred
    // consumers -- doing so would apply the consumer's results against soon-to-be-recomputed
    // output.
    // This drives BOTH branches of the gate: (1) the RETAINED branch -- markStageAsFinished on a
    // not-yet-available pipelined producer must leave the deferral in place; and (2) the RELEASED
    // branch -- once the producer is genuinely available, the deferral is released and results
    // applied.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    submit(consumerRdd, Array(0, 1))
    val producerStageId = taskSets.head.stageId
    val consumerTaskSet = taskSets(1)

    complete(consumerTaskSet, Seq((Success, 42), (Success, 43)))
    // Deferred while the producer runs.
    assert(scheduler.dependentStageMap.keys.exists(_.rdd eq consumerRdd))
    assert(results.isEmpty)

    val producerStage =
      scheduler.stageIdToStage(producerStageId).asInstanceOf[ShuffleMapStage]

    // (1) RETAINED branch: the producer has completed NO partitions yet, so it is not available.
    // markStageAsFinished with no error and willRetry=false hits the producerAboutToResubmit guard
    // (ShuffleMapStage && !producerFailed && !isAvailable) and must NOT release the consumer.
    assert(!producerStage.isAvailable, "precondition: producer not yet available")
    scheduler.markStageAsFinished(producerStage, errorMessage = None, willRetry = false)
    assert(scheduler.dependentStageMap.keys.exists(_.rdd eq consumerRdd),
      "a not-yet-available pipelined producer must NOT release its deferred consumers (it is " +
        "about to resubmit; releasing would apply results against soon-to-be-recomputed output)")
    assert(results.isEmpty,
      "consumer results must not be applied while the producer is not available")

    // (2) RELEASED branch: producer completes for real and IS available -> deferral released,
    // consumer results applied. (Re-add it to runningStages since (1) removed it, so the normal
    // completion path proceeds as in production.)
    scheduler.runningStages += producerStage
    completeShuffleMapStageSuccessfully(producerStageId, 0, 2)
    assert(producerStage.isAvailable)
    assert(!scheduler.dependentStageMap.keys.exists(_.rdd eq consumerRdd),
      "deferral released once the producer is genuinely done (available)")
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: job teardown flushes a buffered consumer's TaskEnds even when the " +
      "release path never drained it") {
    // A consumer's whole completion event is buffered while its producer runs (coarse model), so
    // its TaskEnds are held, not yet emitted. Normally releaseDeferredPipelinedConsumers drains
    // them (cancelRunningIndependentStages finishes each running producer before cleanup). But a
    // producer left in resubmit limbo -- finished with no error yet NOT available, so
    // producerAboutToResubmit held the deferral AND markStageAsFinished removed it from
    // runningStages -- is skipped by cancelRunningIndependentStages (neither running nor failed).
    // If the job is then cancelled, cleanup must still flush the buffered TaskEnds (results stay
    // dropped) so a listener tracking active tasks does not leak them as perpetually running.
    val taskEndCount = new java.util.concurrent.atomic.AtomicInteger(0)
    val countingListener = new SparkListener {
      override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = taskEndCount.incrementAndGet()
    }
    sc.addSparkListener(countingListener)
    try {
      val producerRdd = new MyRDD(sc, 2, Nil)
      val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
      val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
      val jobId = submit(consumerRdd, Array(0, 1))
      val producerStageId = taskSets.head.stageId
      val consumerTaskSet = taskSets(1)

      // Consumer finishes early -> whole completion buffered; no TaskEnd yet.
      complete(consumerTaskSet, Seq((Success, 42), (Success, 43)))
      sc.listenerBus.waitUntilEmpty()
      assert(taskEndCount.get() === 0, "buffered consumer TaskEnds are held while producer runs")

      // Drive the producer into resubmit limbo: finished, no error, but not available -> the
      // deferral is retained and the producer leaves runningStages. No task failed, so it also has
      // no failedAttemptIds -- cancelRunningIndependentStages will skip it.
      val producerStage = scheduler.stageIdToStage(producerStageId).asInstanceOf[ShuffleMapStage]
      assert(!producerStage.isAvailable, "precondition: producer not available")
      scheduler.markStageAsFinished(producerStage, errorMessage = None, willRetry = false)
      assert(scheduler.dependentStageMap.keys.exists(_.rdd eq consumerRdd),
        "precondition: the deferral is retained (producer about to resubmit)")
      assert(!scheduler.runningStages.contains(producerStage) &&
        producerStage.failedAttemptIds.isEmpty,
        "precondition: producer is neither running nor failed, so cancel will skip it")

      // Cancel the job. The release path never drains this consumer, so cleanup must flush it.
      cancel(jobId)
      sc.listenerBus.waitUntilEmpty()
      assert(scheduler.dependentStageMap.isEmpty, "the deferral must not outlive the job")
      assert(results.isEmpty, "a cancelled job's buffered consumer success must not be applied")
      assert(taskEndCount.get() === 2,
        s"teardown must flush the 2 buffered consumer TaskEnds (else active tasks leak); got " +
          taskEndCount.get())
      assertDataStructuresEmpty()
    } finally {
      sc.removeSparkListener(countingListener)
    }
  }

  test("pipelined shuffle: both producer and consumer task sets are marked isPipelined") {
    // The TaskSet.isPipelined flag drives group-atomic failure in the task scheduler; verify the
    // DAGScheduler sets it for both members of a pipelined group (producer and consumer).
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    submit(consumerRdd, Array(0, 1))
    assert(taskSets.size === 2)
    val producerTs =
      taskSets.find(ts => scheduler.stageIdToStage(ts.stageId).rdd eq producerRdd).get
    val consumerTs =
      taskSets.find(ts => scheduler.stageIdToStage(ts.stageId).rdd eq consumerRdd).get
    assert(producerTs.isPipelined, "the pipelined producer's task set must be marked isPipelined")
    assert(consumerTs.isPipelined, "the pipelined consumer's task set must be marked isPipelined")

    completeShuffleMapStageSuccessfully(producerTs.stageId, 0, 2)
    complete(consumerTs, Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("regular shuffle: task sets are NOT marked isPipelined (inertness)") {
    // A regular producer/consumer must not be marked isPipelined.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val regularDep = new ShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(regularDep), tracker = mapOutputTracker)
    submit(consumerRdd, Array(0, 1))
    assert(taskSets.head.isPipelined === false, "a regular producer must not be marked isPipelined")
    completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
    assert(taskSets(1).isPipelined === false, "a regular consumer must not be marked isPipelined")
    complete(taskSets(1), Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  // ==========================================================================================
  // Cross-job / cross-time reuse prevention at both layers: a consumed pipelined
  // producer whose executor is lost must not be resubmitted
  // ==========================================================================================

  test("pipelined shuffle: producer availability is tracked on the stage, not the" +
      "MapOutputTracker") {
    // A pipelined producer's completed partitions are tracked on ShuffleMapStage (monotonic), not
    // registered as durable outputs in the MapOutputTracker. Verify: after the producer's map tasks
    // succeed, the stage is available WITHOUT the shuffle having map outputs in the tracker.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val shuffleId = pipelinedDep.shuffleId
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    submit(consumerRdd, Array(0, 1))
    val producerStageId = taskSets.head.stageId
    val producerStage =
      scheduler.stageIdToStage(producerStageId).asInstanceOf[ShuffleMapStage]

    // Complete the producer's two map tasks.
    complete(taskSets.head, Seq(
      (Success, makeMapStatus("hostA", 2)),
      (Success, makeMapStatus("hostB", 2))))

    // The stage is available via its local completed-partition set...
    assert(producerStage.isAvailable,
      "pipelined producer should be available after its tasks finish")
    assert(producerStage.isPipelined)
    // ...but the pipelined shuffle has NO map outputs registered in the MapOutputTracker.
    assert(mapOutputTracker.getNumAvailableOutputs(shuffleId) === 0,
      "a pipelined shuffle must not register durable map outputs in the MapOutputTracker")

    complete(taskSets(1), Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: numAvailableOutputs/findMissingPartitions reflect the exact " +
      "incomplete partition set") {
    // Pin the availability CONTRACT for a partially-complete pipelined producer, not just the
    // all-done / none-done endpoints: numAvailableOutputs must be the count of completed partitions
    // and findMissingPartitions must return the exact ids still missing (identity, not just size).
    // Without this, a plausible refactor (revert the findMissingPartitions isPipelined branch to
    // the
    // tracker, use a bare counter, drop/take by size, or invert the filter) would silently break
    // the
    // contract yet pass every full-completion test.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    submit(consumerRdd, Array(0, 1))
    val producerTs = taskSets.head
    val producerStage =
      scheduler.stageIdToStage(producerTs.stageId).asInstanceOf[ShuffleMapStage]

    // Complete ONLY partition 1, leaving partition 0 missing.
    runEvent(makeCompletionEvent(producerTs.tasks(1), Success, makeMapStatus("hostB", 2)))
    assert(producerStage.numAvailableOutputs === 1)
    assert(!producerStage.isAvailable)
    assert(producerStage.findMissingPartitions() === Seq(0),
      "findMissingPartitions must name the exact missing partition, not just a right-sized set")

    // Complete partition 0; now nothing is missing.
    runEvent(makeCompletionEvent(producerTs.tasks(0), Success, makeMapStatus("hostA", 2)))
    assert(producerStage.numAvailableOutputs === 2)
    assert(producerStage.isAvailable)
    assert(producerStage.findMissingPartitions() === Seq.empty)

    // Drain the consumer cleanly.
    val consumerTs = taskSets.find { ts =>
      scheduler.stageIdToStage(ts.stageId).rdd eq consumerRdd
    }.get
    complete(consumerTs, Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: a post-executor-loss straggler success must not resubmit the producer " +
      "(bogus-epoch race)") {
    // A pipelined producer's map task can succeed on an executor whose loss is already recorded
    // (its StatusUpdate raced the executor-loss event). That completion hits the "possibly bogus
    // epoch" branch, which for a regular shuffle simply ignores it (a healthy reattempt will
    // re-register the output). But the same branch also runs `pendingPartitions -= partitionId`
    // first, so if it is the last pending partition and we do NOT record it in the pipelined
    // completed set, the stage looks "done but not available" and processShuffleMapStageCompletion
    // resubmits the transient producer -- the exact streaming-writer hang. A pipelined stage must
    // record the partition as completed even on the bogus-epoch path (its output is monotonic and
    // MapOutputTracker's executor-loss stripping does not apply to it).
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    submit(consumerRdd, Array(0, 1))
    val producerTs = taskSets.head
    val producerStage =
      scheduler.stageIdToStage(producerTs.stageId).asInstanceOf[ShuffleMapStage]

    // Partition 0 completes normally on executor "hostA-exec" (recorded). Note makeMapStatus(host)
    // builds executorId = host + "-exec", so pass host "hostA" to get executorId "hostA-exec".
    runEvent(makeCompletionEvent(producerTs.tasks(0), Success, makeMapStatus("hostA", 2)))
    assert(producerStage.numAvailableOutputs === 1)
    val taskSetsBefore = taskSets.size

    // Executor "hostA-exec" is lost: this records executorFailureEpoch("hostA-exec") = current
    // epoch.
    runEvent(ExecutorLost("hostA-exec", ExecutorExited(-100, false, "Container marked as failed")))

    // Now a delayed straggler Success for partition 1 arrives FROM the lost executor "hostA-exec".
    // Its task epoch is the default (-1) <= the recorded failure epoch, so it is treated as
    // possibly-bogus. It must still be recorded for a pipelined stage, so the producer becomes
    // available and is NOT resubmitted.
    runEvent(makeCompletionEvent(producerTs.tasks(1), Success, makeMapStatus("hostA", 2)))

    assert(producerStage.isAvailable,
      "a pipelined producer must be available after all partitions succeed, even via a " +
      "bogus-epoch " +
        "straggler")
    assert(producerStage.findMissingPartitions() === Seq.empty)
    assert(taskSets.size === taskSetsBefore,
      "the pipelined producer must NOT be resubmitted by a post-loss straggler success")

    // Consumer drains normally; no hang.
    val consumerTs = taskSets.find { ts =>
      scheduler.stageIdToStage(ts.stageId).rdd eq consumerRdd
    }.get
    complete(consumerTs, Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: a producer success with ignoreOldTaskAttempts set is still recorded " +
      "(no resubmit)") {
    // Sibling of the bogus-epoch case, for the OTHER guard that gates a regular shuffle's
    // recording:
    // ignoreOldTaskAttempts (set when a stage is rolled back, e.g. as a succeeding stage of an
    // indeterminate ancestor). A pipelined producer's completed set is monotonic and never rolled
    // back, so its success must be recorded even when ignoreOldTaskAttempts is true -- otherwise
    // the
    // last partition is dropped (pendingPartitions decremented, not recorded) -> "done but not
    // available" -> processShuffleMapStageCompletion resubmits the transient producer.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    submit(consumerRdd, Array(0, 1))
    val producerTs = taskSets.head
    val producerStage =
      scheduler.stageIdToStage(producerTs.stageId).asInstanceOf[ShuffleMapStage]

    runEvent(makeCompletionEvent(producerTs.tasks(0), Success, makeMapStatus("hostA", 2)))
    assert(producerStage.numAvailableOutputs === 1)
    val taskSetsBefore = taskSets.size

    // Force ignoreOldTaskAttempts=true for the next completion: maxAttemptIdToIgnore >= the task's
    // stageAttemptId (0). For a regular stage this would drop the completion; a pipelined stage
    // must
    // still record it.
    producerStage.maxAttemptIdToIgnore = Some(0)
    runEvent(makeCompletionEvent(producerTs.tasks(1), Success, makeMapStatus("hostB", 2)))

    assert(producerStage.isAvailable,
      "a pipelined producer success must be recorded even when ignoreOldTaskAttempts is set")
    assert(producerStage.findMissingPartitions() === Seq.empty)
    assert(taskSets.size === taskSetsBefore,
      "the pipelined producer must NOT be resubmitted when a success arrives under " +
        "ignoreOldTaskAttempts")

    val consumerTs = taskSets.find { ts =>
      scheduler.stageIdToStage(ts.stageId).rdd eq consumerRdd
    }.get
    complete(consumerTs, Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: losing an executor does NOT flip a completed producer to unavailable " +
      "or resubmit it") {
    // A completed, consumed pipelined producer whose executor is lost must NOT be
    // resubmitted (which would hang the streaming writer in awaitTerminationAcks). Because
    // pipelined
    // availability is tracked on the stage (monotonic) and not the MapOutputTracker, executor loss
    // cannot flip isAvailable, so the producer is not resubmitted.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    submit(consumerRdd, Array(0, 1))
    val producerStageId = taskSets.head.stageId
    val producerStage =
      scheduler.stageIdToStage(producerStageId).asInstanceOf[ShuffleMapStage]
    // Producer completes on hostA (both partitions). makeMapStatus("hostA") registers the output
    // under executor id "hostA-exec" (makeBlockManagerId appends "-exec"), so the ExecutorLost
    // below -- which loses executor id "hostA-exec" -- actually matches the registered output.
    complete(taskSets.head, Seq(
      (Success, makeMapStatus("hostA", 2)),
      (Success, makeMapStatus("hostA", 2))))
    assert(producerStage.isAvailable)
    val taskSetsAfterProducer = taskSets.size

    // Lose the executor that ran the producer ("hostA-exec"). For a regular shuffle this would
    // strip the outputs and flip isAvailable -> resubmit; for a pipelined shuffle it must be inert.
    runEvent(ExecutorLost("hostA-exec", ExecutorExited(-100, false, "Container marked as failed")))

    assert(producerStage.isAvailable,
      "a completed pipelined producer must remain available after executor loss (no tracker strip)")
    // Pin the underlying completed set directly (not just the derived isAvailable boolean):
    // executor
    // loss must not remove any completed partition, so nothing is missing.
    assert(producerStage.findMissingPartitions() === Seq.empty,
      "executor loss must not strip a pipelined producer's completed partitions (monotonic)")
    assert(taskSets.size === taskSetsAfterProducer,
      "the pipelined producer must NOT be resubmitted on executor loss")

    // The consumer completes normally; no hang, no extra producer attempt.
    val consumerTaskSet = taskSets.find { ts =>
      scheduler.stageIdToStage(ts.stageId).rdd eq consumerRdd
    }.get
    complete(consumerTaskSet, Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: binding a live producer stage to a second concurrent job fails fast") {
    // A pipelined shuffle is a once-through live stream with no retained output, so two concurrent
    // jobs cannot share one producer stage. While job 0 is still active its producer
    // stage stays cached in shuffleIdToMapStage bound to job 0; a second concurrent job that reuses
    // the SAME PipelinedShuffleDependency would bind that live stage to a second jobId, which is
    // the
    // forbidden cross-job reuse. Fail fast rather than let job 1 attach to job 0's live stream.
    // (A sequential re-run is NOT this case: after job 0 finishes, cleanup drops the stage from
    // shuffleIdToMapStage, so a later job gets a fresh producer bound to only its own job --
    // exactly how each streaming micro-batch reruns its producer.)
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))

    // Job 0: submit but leave it active (do not complete the producer or the result stage), so the
    // producer stage remains cached in shuffleIdToMapStage bound to job 0.
    val firstConsumer = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    submit(firstConsumer, Array(0, 1))
    val producerStage =
      scheduler.stageIdToStage(taskSets.head.stageId).asInstanceOf[ShuffleMapStage]
    assert(producerStage.jobIds === Set(0))
    val shuffleStagesBeforeJob1 = scheduler.shuffleIdToMapStage.size
    val stagesBeforeJob1 = scheduler.stageIdToStage.size

    // Job 1: a second concurrent job reusing the SAME pipelined dependency -> cross-job reuse of a
    // live producer stage -> fail fast.
    val secondConsumer = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    val failure = new java.util.concurrent.atomic.AtomicReference[Exception]()
    val failListener = new JobListener {
      override def taskSucceeded(index: Int, result: Any): Unit = {}
      override def jobFailed(exception: Exception): Unit = failure.set(exception)
    }
    submit(secondConsumer, Array(0, 1), listener = failListener)
    assert(failure.get() != null,
      "binding a live pipelined producer to a second concurrent job must fail the job")
    assert(failure.get().getMessage.contains("PIPELINED_SHUFFLE_CROSS_JOB_REUSE") ||
      failure.get().getMessage.contains("reused across jobs"),
      s"expected a cross-job-reuse error, got: ${failure.get().getMessage}")
    // Job 0's producer stage was never bound to job 1, and the failed job 1 left no scheduler
    // residue (the throw happened during stage creation, before any job-1 state was registered).
    assert(producerStage.jobIds === Set(0))
    assert(scheduler.shuffleIdToMapStage.size === shuffleStagesBeforeJob1,
      "the failed cross-job submission must not add a shuffle->stage mapping")
    assert(scheduler.stageIdToStage.size === stagesBeforeJob1,
      "the failed cross-job submission must not leave orphaned stages")

    // Job 0 can still complete normally -- the rejected job 1 did not corrupt its shared producer.
    completeShuffleMapStageSuccessfully(producerStage.id, 0, 2)
    val job0Consumer = taskSets.find { ts =>
      scheduler.stageIdToStage(ts.stageId).rdd eq firstConsumer
    }.get
    complete(job0Consumer, Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: sequential re-run of the same producer is sound (fresh stage per job)") {
    // Contrast with the concurrent case above: after a job using a pipelined dependency finishes,
    // cleanup removes its producer from shuffleIdToMapStage, so re-submitting a job on the SAME
    // dependency creates a fresh producer stage bound to only the new job. This is sound (it is how
    // a streaming micro-batch reruns) and must NOT trip the cross-job-reuse fail-fast.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))

    val consumer0 = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    submit(consumer0, Array(0, 1))
    complete(taskSets(0), Seq(
      (Success, makeMapStatus("hostA", 2)),
      (Success, makeMapStatus("hostB", 2))))
    complete(taskSets(1), Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
    results.clear()

    // Second, sequential job on the same dependency: a fresh producer stage, no fail-fast, no hang.
    // taskSets is a growing buffer across both jobs, so the second job's task sets are at index 2+.
    val consumer1 = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    submit(consumer1, Array(0, 1))
    complete(taskSets(2), Seq(
      (Success, makeMapStatus("hostA", 2)),
      (Success, makeMapStatus("hostB", 2))))
    complete(taskSets(3), Seq((Success, 4), (Success, 5)))
    assert(results === Map(0 -> 4, 1 -> 5))
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: a FetchFailed on a group member fails the group, not a single-stage " +
      "resubmit") {
    // A FetchFailed must fail a pipelined (streaming) query promptly rather than trigger the
    // base scheduler's single-stage resubmit -> serial recompute -> deadlock. The transient
    // pipelined shuffle cannot be re-read, and members are co-scheduled, so a lone-stage resubmit
    // is never valid. Any member's FetchFailed must abort the whole group (-> job abort ->
    // the caller reruns the batch). Note the base TaskSetManager does NOT count a FetchFailed (it
    // marks the task successful and zombies the set), so the group-atomic maxTaskFailures=1 lever
    // does not apply to FetchFailed; the routing must be enforced in the DAGScheduler.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    submit(consumerRdd, Array(0, 1))
    val producerTs = taskSets.head
    val producerStage =
      scheduler.stageIdToStage(producerTs.stageId).asInstanceOf[ShuffleMapStage]

    // Producer completes (its outputs are tracked locally on the pipelined stage).
    complete(producerTs, Seq(
      (Success, makeMapStatus("hostA", 2)),
      (Success, makeMapStatus("hostB", 2))))
    val consumerTs = taskSets.find { ts =>
      scheduler.stageIdToStage(ts.stageId).rdd eq consumerRdd
    }.get
    val taskSetsBeforeFetchFailure = taskSets.size

    // A consumer task hits a FetchFailed reading the pipelined shuffle.
    runEvent(makeCompletionEvent(
      consumerTs.tasks(0),
      FetchFailed(makeBlockManagerId("hostA"), pipelinedDep.shuffleId, 0L, 0, 0, "ignored"),
      null))

    // The job must be failed (group-atomic), and no single stage may be resubmitted: no new task
    // set is created, and the scheduler is not left waiting to recompute the producer in isolation.
    // scheduleResubmit posts ResubmitFailedStages on a timer, so drive any pending resubmit and
    // confirm nothing new is launched.
    scheduler.resubmitFailedStages()
    assert(failure != null, "a FetchFailed on a pipelined group member must fail the job")
    assert(failure.isInstanceOf[PipelinedGroupLostException],
      s"expected PipelinedGroupLostException on FetchFailed, got: $failure")
    assert(taskSets.size === taskSetsBeforeFetchFailure,
      "a pipelined group member's FetchFailed must NOT resubmit a single stage")
    assert(!scheduler.runningStages.exists(_.isInstanceOf[ShuffleMapStage]),
      "the pipelined producer must not be left running/resubmitted after the group fails")
    sc.listenerBus.waitUntilEmpty()
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: a consumer result task throwing aborts the whole group") {
    // Defense-in-depth for the group-atomic model at the DAGScheduler layer: a CONSUMER (result)
    // task failing must tear down the whole group, not just its own stage. Result and map tasks
    // share handleFailedTask / effectiveMaxTaskFailures=1, so the first consumer-task exception
    // makes the TaskSetManager abort the set (delivered here as TaskSetFailed, exactly as a
    // maxTaskFailures=1 abort surfaces to the DAGScheduler), which must abort the group and tear
    // down the still-running producer -- the caller then reruns the batch. Complements the
    // TaskSetManager-layer maxTaskFailures=1 tests and the producer-failure drop test.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    submit(consumerRdd, Array(0, 1))
    val consumerTs = taskSets.find { ts =>
      scheduler.stageIdToStage(ts.stageId).rdd eq consumerRdd
    }.get
    val producerStage = scheduler.stageIdToStage(taskSets.head.stageId)
    // The producer is STILL RUNNING (co-scheduled, not yet completed) when the consumer fails --
    // this is what gives the assertion teeth: group-atomic teardown must reach a running producer.
    assert(scheduler.runningStages.contains(producerStage),
      "the pipelined producer must be co-scheduled and running alongside the consumer")

    // The consumer's task set aborts on the first task exception (maxTaskFailures=1 for a pipelined
    // member). This must fail the whole group and tear down the still-running producer.
    failed(consumerTs, "consumer result task threw")
    assert(failure != null, "a consumer task failure must fail the group's job")
    assert(!failure.isInstanceOf[PipelinedGroupLostException],
      "a task exception must not be reported as PipelinedGroupLostException")
    assert(!scheduler.runningStages.contains(producerStage),
      "the still-running pipelined producer must be torn down when the consumer fails the group")
    sc.listenerBus.waitUntilEmpty()
    assertDataStructuresEmpty()
  }

  // ==========================================================================================
  // Group-atomic rerun resets per-partition commit authorization
  // ==========================================================================================

  test("pipelined shuffle: a group rerun resets per-partition commit authorization") {
    // A pipelined group is atomic, so a failure reruns the WHOLE group -- including a result
    // stage whose tasks already succeeded and committed. Those committed partitions are rerun and
    // must be allowed to commit again. OutputCommitCoordinator permanently denies re-commit for a
    // committed partition (a Success clears nothing; keyed by stage id). The rerun stays correct
    // two ways, both asserted here: (b) the group teardown runs the committed result stage through
    // markStageAsFinished -> stageEnd, clearing its committer state (so no stale authorization
    // survives); and (a) the caller's rerun is a NEW job whose stages get FRESH stage ids, so the
    // coordinator has no prior committer for them regardless.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    val failure = new java.util.concurrent.atomic.AtomicReference[Exception]()
    val failListener = new JobListener {
      override def taskSucceeded(index: Int, result: Any): Unit = {}
      override def jobFailed(exception: Exception): Unit = failure.set(exception)
    }
    submit(consumerRdd, Array(0, 1), listener = failListener)
    // Locate producer/consumer defensively by RDD identity (not task-set order).
    val producerTaskSet =
      taskSets.find(ts => scheduler.stageIdToStage(ts.stageId).rdd eq producerRdd).get
    val consumerTaskSet =
      taskSets.find(ts => scheduler.stageIdToStage(ts.stageId).rdd eq consumerRdd).get
    val firstConsumerStageId = consumerTaskSet.stageId

    // Both stages register OutputCommitCoordinator state at submission (stageStart), so the
    // coordinator holds per-stage commit-authorization state that a rerun must not inherit. (This
    // asserts stage state exists to be reset; it does not claim a committer was authorized -- that
    // needs a live canCommit RPC, which the mock backend does not drive.)
    assert(!scheduler.outputCommitCoordinator.isEmpty,
      "the coordinator must hold commit-authorization state for the submitted group's stages")

    // The producer now fails -> group-atomic failure -> the whole group is torn down and the job
    // fails; the caller will rerun the batch as a new job.
    failed(producerTaskSet, "producer blew up")
    assert(failure.get() != null, "the group must fail atomically when the producer fails")
    // Teardown ran the group's stages through markStageAsFinished -> stageEnd, clearing their
    // coordinator state: the commit-authorization state does not survive the failed attempt.
    // (isEmpty here proves stageEnd reached every stage the teardown covered.)
    assert(scheduler.outputCommitCoordinator.isEmpty,
      "group teardown must reset per-partition commit authorization; none may survive")
    assertDataStructuresEmpty()

    // The caller reruns the batch as a NEW job on the same dependency. Its stages get fresh ids, so
    // the coordinator has no prior committer, and the rerun's partition 0 can commit again. Only
    // the
    // task sets submitted from here on belong to the rerun (earlier ones' stages were cleaned up,
    // so
    // look them up defensively).
    val taskSetsBeforeRerun = taskSets.size
    val rerunConsumer = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    submit(rerunConsumer, Array(0, 1))
    val rerunTaskSets = taskSets.drop(taskSetsBeforeRerun)
    val rerunConsumerTaskSet = rerunTaskSets.find { ts =>
      scheduler.stageIdToStage.get(ts.stageId).exists(_.rdd eq rerunConsumer)
    }.get
    val rerunProducerTaskSet = rerunTaskSets.find { ts =>
      scheduler.stageIdToStage.get(ts.stageId).exists(_.rdd eq producerRdd)
    }.get
    assert(rerunConsumerTaskSet.stageId != firstConsumerStageId,
      "the rerun's result stage must get a fresh stage id (fresh coordinator state)")
    complete(rerunProducerTaskSet, Seq(
      (Success, makeMapStatus("hostA", 2)),
      (Success, makeMapStatus("hostB", 2))))
    complete(rerunConsumerTaskSet, Seq((Success, 7), (Success, 8)))
    assert(results === Map(0 -> 7, 1 -> 8), "the rerun must complete, re-committing its partitions")
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: a buffered consumer success is dropped on group abort, and its " +
      "TaskEnd is flushed so the stage is not leaked as running") {
    // A consumer's successful task has its whole completion event buffered while its producer runs
    // (coarse model) -- no TaskEnd yet. If the group is then torn down before the producer finishes
    // (here: the consumer's OTHER task hits a FetchFailed, which aborts the group), the buffered
    // success's result must NOT be applied, but its TaskEnd IS flushed on the drop path. A listener
    // that tracks active tasks (e.g. AppStatusListener, which removes a stage once activeTasks hits
    // 0) therefore does not leak the consumer stage as perpetually running: the success's TaskStart
    // was delivered, and its matching TaskEnd arrives at teardown even though the result is
    // dropped.
    val endedTaskIds = new java.util.concurrent.ConcurrentHashMap[Long, Boolean]()
    val recordingListener = new SparkListener {
      override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit =
        endedTaskIds.put(taskEnd.taskInfo.taskId, true)
    }
    sc.addSparkListener(recordingListener)
    try {
      val producerRdd = new MyRDD(sc, 2, Nil)
      val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
      val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
      val failure = new java.util.concurrent.atomic.AtomicReference[Exception]()
      val failListener = new JobListener {
        override def taskSucceeded(index: Int, result: Any): Unit = results.put(index, result)
        override def jobFailed(exception: Exception): Unit = failure.set(exception)
      }
      submit(consumerRdd, Array(0, 1), listener = failListener)
      // Identify the co-scheduled consumer (ResultStage over consumerRdd) and its still-running
      // pipelined producer by RDD identity rather than task-set order.
      val consumerTaskSet = taskSets.find { ts =>
        scheduler.stageIdToStage(ts.stageId).rdd eq consumerRdd
      }.get
      assert(scheduler.dependentStageMap.size === 1,
        "the consumer must be co-scheduled with a running producer (a deferral must exist)")

      // Consumer partition 0 succeeds. Its whole completion event is buffered (no job result and no
      // TaskEnd yet). Give it a known taskId so we can assert the drop path flushes it later.
      val bufferedTaskId = 7007L
      runEvent(makeCompletionEvent(consumerTaskSet.tasks(0), Success, 42,
        taskInfo = createFakeTaskInfoWithId(bufferedTaskId)))
      sc.listenerBus.waitUntilEmpty()
      assert(!endedTaskIds.containsKey(bufferedTaskId),
        "the buffered consumer success must not emit its TaskEnd while the producer still runs")
      assert(results.isEmpty, "the consumer's job result must still be deferred (producer running)")
      assert(scheduler.dependentStageMap.get(scheduler.stageIdToStage(consumerTaskSet.stageId))
        .exists(_.delayedTaskCompletionEvents.nonEmpty),
        "the consumer's completion event must be buffered while its producer runs")

      // The consumer's OTHER task now hits a FetchFailed. For a pipelined group member this aborts
      // the whole group (group-atomic failure) WITHOUT the producer ever finishing. The buffered
      // success is dropped (its result must not be applied), but its TaskEnd is flushed on the drop
      // path so active-task-tracking listeners see the task finish.
      runEvent(makeCompletionEvent(
        consumerTaskSet.tasks(1),
        FetchFailed(makeBlockManagerId("hostA"), pipelinedDep.shuffleId, 0L, 0, 0, "ignored"),
        null))
      scheduler.resubmitFailedStages()
      assert(failure.get() != null, "the job must fail")

      sc.listenerBus.waitUntilEmpty()
      assert(results.isEmpty,
        "the deferred consumer success must be dropped on abort, not applied as a result")
      assert(endedTaskIds.containsKey(bufferedTaskId),
        "the buffered consumer success's TaskEnd must be flushed on the drop path, so the stage " +
          "is not leaked as perpetually running")
      assertDataStructuresEmpty()
    } finally {
      sc.removeSparkListener(recordingListener)
    }
  }

  for (barrier <- Seq(false, true)) {
    test(s"pipelined preflight: reject an invalid producer before registering its ancestors " +
        s"(barrier=$barrier)") {
      val root = new MyRDD(sc, 2, Nil)
      val upstream = new PipelinedShuffleDependency(root, new HashPartitioner(2))
      val producer = if (barrier) {
        new MyRDD(sc, 2, List(upstream)).barrier().mapPartitions(iter => iter)
      } else {
        new MyRDD(sc, 2, List(upstream), indeterminate = true)
      }
      val downstream = new PipelinedShuffleDependency(producer, new HashPartitioner(2))
      val result = new MyRDD(sc, 2, List(downstream))
      val reason = if (barrier) "barrier" else "indeterminate"

      for (_ <- 0 until 2) {
        clearInvocations(scheduler, mapOutputTracker)
        assertPipelinedUnsupported(submitAndCaptureFailure(result, Array(0, 1)), reason)
        assertNoPipelinedStageRegistration(Seq(upstream.shuffleId, downstream.shuffleId))
        assert(taskSets.isEmpty)
        assertDataStructuresEmpty()
      }

      val validResult = new MyRDD(sc, 2, List(upstream))
      submit(validResult, Array(0, 1))
      completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
      complete(taskSets.last, Seq((Success, 42), (Success, 43)))
      assert(results === Map(0 -> 42, 1 -> 43))
      assertDataStructuresEmpty()
    }
  }

  test("pipelined preflight: ownership rejection does not register a fresh sibling") {
    val dependencies = (0 until 2).map { _ =>
      new PipelinedShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    }
    val result = new MyRDD(sc, 2, dependencies.toList)
    // Make the fresh sibling precede the foreign-owned stage in construction order.
    val ordered = scheduler.getShuffleDependenciesAndResourceProfiles(result)._1.toSeq
    val fresh = ordered.head
    val owned = ordered.last
    val ownerResult = new MyRDD(sc, 2, List(owned))
    val ownerJobId = submit(ownerResult, Array(0, 1))
    val tracker = sc.env.streamingShuffleOutputTracker.get
      .asInstanceOf[StreamingShuffleOutputTrackerMaster]
    val location = StreamingShuffleTaskLocation("executor", "host", 1234)
    assert(tracker.registerShuffleWriterTask(owned.shuffleId, 0L, location))
    val ownerStage = scheduler.shuffleIdToMapStage(owned.shuffleId)
    val producerTasks = taskSets.find(_.stageId == ownerStage.id).get
    val consumerTasks = taskSets.last
    runEvent(makeCompletionEvent(producerTasks.tasks(0), Success, makeMapStatus("hostA", 2)))
    runEvent(makeCompletionEvent(consumerTasks.tasks(0), Success, 42))

    def progress: immutable.Map[Int, (Int, Int, List[Int], Set[Int], Option[Int])] =
      scheduler.stageIdToStage.map { case (id, stage) =>
        id -> (stage.latestInfo.attemptNumber(), stage.getNextAttemptId,
          stage.findMissingPartitions().toList, stage.failedAttemptIds.toSet,
          stage.maxAttemptIdToIgnore)
      }.toMap
    def deferrals: immutable.Map[Int, (Set[Stage], List[CompletionEvent])] =
      scheduler.dependentStageMap.map { case (stage, info) =>
        stage.id -> (info.parents.toSet, info.delayedTaskCompletionEvents.toList)
      }.toMap

    val stagesBefore = scheduler.stageIdToStage.toMap
    val ownershipBefore = stagesBefore.map { case (id, stage) => id -> stage.jobIds.toSet }
    val jobsBefore = scheduler.jobIdToStageIds.map { case (id, stages) => id -> stages.toSet }.toMap
    val shufflesBefore = scheduler.shuffleIdToMapStage.toMap
    val runningBefore = scheduler.runningStages.toSet
    val taskSetsBefore = taskSets.toList
    val infoBefore = tracker.getShuffleInfo(owned.shuffleId)
    val locationsBefore = tracker.getAvailableShuffleWriterTaskLocations(owned.shuffleId)
    val progressBefore = progress
    val deferralsBefore = deferrals
    val pendingBefore = ownerStage.pendingPartitions.toSet
    assert(ownerStage.numAvailableOutputs === 1)
    assert(deferralsBefore.values.head._2.size === 1)

    for (_ <- 0 until 2) {
      clearInvocations(scheduler, mapOutputTracker)
      checkError(
        exception = submitAndCaptureFailure(result, Array(0, 1)).asInstanceOf[SparkException],
        condition = "PIPELINED_SHUFFLE_CROSS_JOB_REUSE",
        parameters = scala.collection.immutable.Map("shuffleId" -> owned.shuffleId.toString))
      assertNoPipelinedStageRegistration(Seq(fresh.shuffleId))
      assert(scheduler.stageIdToStage.toMap === stagesBefore)
      assert(scheduler.stageIdToStage.map { case (id, stage) =>
        id -> stage.jobIds.toSet
      }.toMap === ownershipBefore)
      assert(scheduler.jobIdToStageIds.map { case (id, stages) =>
        id -> stages.toSet
      }.toMap === jobsBefore)
      assert(scheduler.shuffleIdToMapStage.toMap === shufflesBefore)
      assert(scheduler.runningStages.toSet === runningBefore)
      assert(scheduler.jobIdToActiveJob.keySet.toSet === Set(ownerJobId))
      assert(taskSets.toList === taskSetsBefore)
      assert(tracker.getShuffleInfo(owned.shuffleId) === infoBefore)
      assert(tracker.getAvailableShuffleWriterTaskLocations(owned.shuffleId) === locationsBefore)
      assert(progress === progressBefore)
      assert(deferrals === deferralsBefore)
      assert(ownerStage.pendingPartitions.toSet === pendingBefore)
      assert(results.isEmpty)
    }

    runEvent(makeCompletionEvent(producerTasks.tasks(1), Success, makeMapStatus("hostB", 2)))
    runEvent(makeCompletionEvent(consumerTasks.tasks(1), Success, 43))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined preflight: an available producer still belongs to its existing job") {
    val dependency = new PipelinedShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val owner = new MyRDD(sc, 2, List(dependency))
    val jobId = submit(owner, Array(0, 1))
    val stage = scheduler.shuffleIdToMapStage(dependency.shuffleId)
    completeShuffleMapStageSuccessfully(stage.id, 0, 2)
    assert(stage.isAvailable)
    clearInvocations(scheduler, mapOutputTracker)

    val result = new MyRDD(sc, 2, List(dependency))
    checkError(
      exception = submitAndCaptureFailure(result, Array(0, 1)).asInstanceOf[SparkException],
      condition = "PIPELINED_SHUFFLE_CROSS_JOB_REUSE",
      parameters = scala.collection.immutable.Map("shuffleId" -> dependency.shuffleId.toString))
    assertNoPipelinedStageRegistration(Nil)
    assert(scheduler.shuffleIdToMapStage(dependency.shuffleId) eq stage)
    assert(stage.jobIds.toSet === Set(jobId))
    assert(stage.isAvailable)
    complete(taskSets.last, Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined preflight: existing stage ownership is checked before its ancestors") {
    val first = new PipelinedShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val second = new PipelinedShuffleDependency(
      new MyRDD(sc, 2, List(first)), new HashPartitioner(2))
    val owner = new MyRDD(sc, 2, List(second))
    val jobId = submit(owner, Array(0, 1))
    val result = new MyRDD(sc, 2, List(second))
    clearInvocations(scheduler, mapOutputTracker)
    checkError(
      exception = submitAndCaptureFailure(result, Array(0, 1)).asInstanceOf[SparkException],
      condition = "PIPELINED_SHUFFLE_CROSS_JOB_REUSE",
      parameters = scala.collection.immutable.Map("shuffleId" -> second.shuffleId.toString))
    assertNoPipelinedStageRegistration(Nil)
    assert(scheduler.shuffleIdToMapStage.values.forall(_.jobIds.toSet == Set(jobId)))
    cancel(jobId)
    assertDataStructuresEmpty()
  }

  test("pipelined preflight: an owned parent of a new stage is rejected before registration") {
    val owned = new PipelinedShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val ownerJobId = submit(new MyRDD(sc, 2, List(owned)), Array(0, 1))
    // The owned stage is not a parent of the result stage: only the check of the new frontier
    // stage reaches it. Construction builds the fresh sibling first, so a missed check would
    // register it before the frontier stage fails on its owned parent.
    val fresh = new PipelinedShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val frontier = new PipelinedShuffleDependency(
      new MyRDD(sc, 2, List(owned, fresh)), new HashPartitioner(2))
    val result = new MyRDD(sc, 2, List(frontier))
    val shufflesBefore = scheduler.shuffleIdToMapStage.toMap
    for (_ <- 0 until 2) {
      clearInvocations(scheduler, mapOutputTracker)
      checkError(
        exception = submitAndCaptureFailure(result, Array(0, 1)).asInstanceOf[SparkException],
        condition = "PIPELINED_SHUFFLE_CROSS_JOB_REUSE",
        parameters = scala.collection.immutable.Map("shuffleId" -> owned.shuffleId.toString))
      assertNoPipelinedStageRegistration(Seq(fresh.shuffleId, frontier.shuffleId))
      assert(scheduler.shuffleIdToMapStage.toMap === shufflesBefore)
      assert(scheduler.jobIdToActiveJob.keySet.toSet === Set(ownerJobId))
    }
    cancel(ownerJobId)
    assertDataStructuresEmpty()
  }

  test("pipelined preflight: result barrier validation precedes producer validation") {
    val producer = new MyRDD(sc, 2, Nil, indeterminate = true)
    val dependency = new PipelinedShuffleDependency(producer, new HashPartitioner(2))
    val result = new MyRDD(sc, 2, List(dependency)).barrier().mapPartitions(iter => iter)
    val error = submitAndCaptureFailure(result, Array(0))
    assert(error.getMessage === SparkCoreErrors.barrierStageWithRDDChainPatternError().getMessage)
    assertNoPipelinedStageRegistration(Seq(dependency.shuffleId))
    assertDataStructuresEmpty()
  }

  test("pipelined preflight: barrier slot retries and cancellation leave no registrations") {
    conf.set(config.PIPELINED_GROUP_SLOT_CHECK_ENABLED, false)
    conf.set(config.BARRIER_MAX_CONCURRENT_TASKS_CHECK_INTERVAL.key, "1h")
    val upstream = new PipelinedShuffleDependency(new MyRDD(sc, 3, Nil), new HashPartitioner(3))
    val producer = new MyRDD(sc, 3, List(upstream)).barrier().mapPartitions(iter => iter)
    val downstream = new PipelinedShuffleDependency(producer, new HashPartitioner(3))
    val result = new MyRDD(sc, 3, List(downstream))
    val listener = new SimpleListener
    val jobId = submit(result, Array(0, 1, 2), listener = listener)

    def assertDeferred(attempts: Int): Unit = {
      assert(listener.failure === null)
      assert(scheduler.deferredBarrierJobs.containsKey(jobId))
      assert(scheduler.barrierJobIdToNumTasksCheckFailures.get(jobId) === attempts)
      assertNoPipelinedStageRegistration(Seq(upstream.shuffleId, downstream.shuffleId))
      assert(taskSets.isEmpty)
      assertDataStructuresEmpty()
    }

    assertDeferred(1)
    val repost = JobSubmitted(jobId, result, jobComputeFunc, Array(0, 1, 2), CallSite("", ""),
      listener, JobArtifactSet.getActiveOrDefault(sc), null)
    runEvent(repost)
    assertDeferred(2)
    cancel(jobId)
    assert(listener.failure.getMessage.contains(s"Job $jobId cancelled"))
    runEvent(repost)
    assert(scheduler.deferredBarrierJobs.isEmpty)
    assert(scheduler.barrierJobIdToNumTasksCheckFailures.isEmpty)
    assertNoPipelinedStageRegistration(Seq(upstream.shuffleId, downstream.shuffleId))
    assertDataStructuresEmpty()
  }

  test("pipelined preflight: distinct shuffles with the same producer are both validated") {
    val producer = new MyRDD(sc, 2, Nil)
    var invalidShuffleId = -1
    val dependencies = (0 until 2).map { _ =>
      new PipelinedShuffleDependency(producer, new HashPartitioner(2)) {
        override def checksumMismatchFullRetryEnabled: Boolean = shuffleId == invalidShuffleId
      }
    }
    val result = new MyRDD(sc, 2, dependencies.toList)
    // An RDD-keyed deduplication would miss the second dependency after validating the first.
    invalidShuffleId = scheduler.getShuffleDependenciesAndResourceProfiles(result)._1.toSeq.last
      .shuffleId
    assertPipelinedUnsupported(
      submitAndCaptureFailure(result, Array(0, 1)), "checksum-mismatch")
    assertNoPipelinedStageRegistration(dependencies.map(_.shuffleId))
    assertDataStructuresEmpty()
  }

  for (invalidRoot <- Seq(false, true)) {
    test(s"pipelined preflight: evaluate an unwarmed deep chain in ancestor order " +
        s"(invalidRoot=$invalidRoot)") {
      conf.set(config.PIPELINED_GROUP_SLOT_CHECK_ENABLED, false)
      val evaluated = new ArrayBuffer[Int]
      val root = new MyRDD(sc, 1, Nil, indeterminate = invalidRoot) {
        override protected def getOutputDeterministicLevel = {
          evaluated += id
          super.getOutputDeterministicLevel
        }
      }
      var result: RDD[(Int, Int)] = root
      val dependencies = new ArrayBuffer[PipelinedShuffleDependency[Int, Int, Int]]
      val producerIds = new ArrayBuffer[Int]
      for (index <- 0 until 1000) {
        val dependency = new PipelinedShuffleDependency[Int, Int, Int](
          result, new HashPartitioner(1)) {
          override def checksumMismatchFullRetryEnabled: Boolean = !invalidRoot && index == 999
        }
        dependencies += dependency
        producerIds += result.id
        result = new MyRDD(sc, 1, List(dependency)) {
          override protected def getOutputDeterministicLevel = {
            evaluated += id
            super.getOutputDeterministicLevel
          }
        }
      }
      assert(evaluated.isEmpty)
      val reason = if (invalidRoot) "indeterminate" else "checksum-mismatch"
      assertPipelinedUnsupported(submitAndCaptureFailure(result, Array(0)), reason)
      assert(evaluated.toSeq === (if (invalidRoot) Seq(root.id) else producerIds.toSeq))
      assertNoPipelinedStageRegistration(dependencies.map(_.shuffleId).toSeq)
      assertDataStructuresEmpty()
    }
  }

  test("pipelined preflight: a cached stage already owned by the submitting job is accepted") {
    val dependency = new PipelinedShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val jobId = scheduler.nextJobId.get()
    val stage = scheduler.createShuffleMapStage(dependency, jobId)
    val result = new MyRDD(sc, 2, List(dependency))
    assert(submit(result, Array(0, 1)) === jobId)
    assert(scheduler.shuffleIdToMapStage(dependency.shuffleId) eq stage)
    assert(failure === null)
    completeShuffleMapStageSuccessfully(stage.id, 0, 2)
    complete(taskSets.last, Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined preflight: warm a cold regular prefix before pipelined producer validation") {
    val evaluated = new ArrayBuffer[Int]
    val root = new MyRDD(sc, 0, Nil, indeterminate = true) {
      override protected def getOutputDeterministicLevel = {
        evaluated += id
        super.getOutputDeterministicLevel
      }
    }
    val first = new ShuffleDependency(root, new HashPartitioner(0))
    val middle = new MyRDD(sc, 0, List(first)) {
      override protected def getOutputDeterministicLevel = {
        evaluated += id
        super.getOutputDeterministicLevel
      }
    }
    val second = new ShuffleDependency(middle, new HashPartitioner(1))
    val producer = new MyRDD(sc, 1, List(second)) {
      override protected def getOutputDeterministicLevel = {
        evaluated += id
        super.getOutputDeterministicLevel
      }
    }
    val pipelined = new PipelinedShuffleDependency(producer, new HashPartitioner(1))
    val result = new MyRDD(sc, 1, List(pipelined))
    // A zero-map regular prefix is already available even without registered outputs. Its
    // determinism is still cold, so evaluating the pipelined producer first would recurse into it.
    assert(evaluated.isEmpty)
    assertPipelinedUnsupported(submitAndCaptureFailure(result, Array(0)), "indeterminate")
    assert(evaluated.toSeq === Seq(root.id, middle.id, producer.id))
    assertNoPipelinedStageRegistration(Seq(first.shuffleId, second.shuffleId, pipelined.shuffleId))
    assertDataStructuresEmpty()
  }

  test("pipelined preflight: warm a cold regular prefix chain parents first") {
    val evaluated = new ArrayBuffer[Int]
    def recording(
        numPartitions: Int,
        deps: List[Dependency[_]],
        indeterminate: Boolean = false): MyRDD =
      new MyRDD(sc, numPartitions, deps, indeterminate = indeterminate) {
        override protected def getOutputDeterministicLevel = {
          evaluated += id
          super.getOutputDeterministicLevel
        }
      }
    // A zero-map regular stage counts as materialized, but its narrow chain is still cold.
    val root = recording(0, Nil, indeterminate = true)
    val chain = (1 to 3).scanLeft(root) { (parent, _) =>
      recording(0, List(new OneToOneDependency(parent)))
    }
    val regular = new ShuffleDependency(chain.last, new HashPartitioner(1))
    val producer = recording(1, List(regular))
    val pipelined = new PipelinedShuffleDependency(producer, new HashPartitioner(1))
    val result = new MyRDD(sc, 1, List(pipelined))
    assert(evaluated.isEmpty)
    assertPipelinedUnsupported(submitAndCaptureFailure(result, Array(0)), "indeterminate")
    // Each regular-stage RDD is evaluated after its parent, so the warm-up does not recurse
    // through the cold chain.
    assert(evaluated.toSeq === (chain :+ producer).map(_.id))
    assertNoPipelinedStageRegistration(Seq(regular.shuffleId, pipelined.shuffleId))
    assertDataStructuresEmpty()
  }

  test("pipelined preflight: warm shared regular prefix lineage parents first") {
    val evaluated = new ArrayBuffer[Int]
    def recording(
        numPartitions: Int,
        deps: List[Dependency[_]],
        indeterminate: Boolean = false): MyRDD =
      new MyRDD(sc, numPartitions, deps, indeterminate = indeterminate) {
        override protected def getOutputDeterministicLevel = {
          evaluated += id
          super.getOutputDeterministicLevel
        }
      }
    // Two zero-map regular stages share `root` and `left`, and `joined` closes a narrow diamond,
    // so a warm-up reaches some RDDs more than once whichever stage is checked first.
    val root = recording(0, Nil, indeterminate = true)
    val left = recording(0, List(new OneToOneDependency(root)))
    val right = recording(0, List(new OneToOneDependency(root)))
    val joined = recording(0, List(new OneToOneDependency(left), new OneToOneDependency(right)))
    val first = new ShuffleDependency(joined, new HashPartitioner(1))
    val second = new ShuffleDependency(left, new HashPartitioner(1))
    val producer = recording(1, List(first, second))
    val pipelined = new PipelinedShuffleDependency(producer, new HashPartitioner(1))
    val result = new MyRDD(sc, 1, List(pipelined))
    assertPipelinedUnsupported(submitAndCaptureFailure(result, Array(0)), "indeterminate")
    val position = evaluated.zipWithIndex.toMap
    assert(position.size === evaluated.size)
    for (rdd <- Seq(root, left, right, joined, producer)) {
      assert(position.contains(rdd.id))
      rdd.dependencies.foreach { dep =>
        assert(position(dep.rdd.id) < position(rdd.id))
      }
    }
    assertNoPipelinedStageRegistration(Seq(first.shuffleId, second.shuffleId, pipelined.shuffleId))
    assertDataStructuresEmpty()
  }

  test("pipelined preflight: direct stage construction retains producer validation") {
    val producer = new MyRDD(sc, 2, Nil, indeterminate = true)
    val dependency = new PipelinedShuffleDependency(producer, new HashPartitioner(2))
    assertPipelinedUnsupported(intercept[PipelinedShuffleUnsupportedException] {
      scheduler.createShuffleMapStage(dependency, 0)
    }, "indeterminate")
    assertDataStructuresEmpty()
  }

  test("pipelined preflight: direct stage construction retains parent ownership validation") {
    val parent = new PipelinedShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val owner = new MyRDD(sc, 2, List(parent))
    val jobId = submit(owner, Array(0, 1))
    val stagesBefore = scheduler.stageIdToStage.toMap
    val child = new PipelinedShuffleDependency(owner, new HashPartitioner(2))

    checkError(
      exception = intercept[SparkException] {
        scheduler.createShuffleMapStage(child, jobId + 1)
      },
      condition = "PIPELINED_SHUFFLE_CROSS_JOB_REUSE",
      parameters = scala.collection.immutable.Map("shuffleId" -> parent.shuffleId.toString))
    assert(scheduler.stageIdToStage.toMap === stagesBefore)
    assert(scheduler.stageIdToStage.values.forall(_.jobIds.toSet == Set(jobId)))
    assert(scheduler.jobIdToStageIds.keySet.toSet === Set(jobId))
    assert(scheduler.shuffleIdToMapStage.keySet.toSet === Set(parent.shuffleId))
    val tracker = sc.env.streamingShuffleOutputTracker.get
      .asInstanceOf[StreamingShuffleOutputTrackerMaster]
    assert(tracker.getShuffleInfo(child.shuffleId).isEmpty)
    assert(!mapOutputTracker.containsShuffle(child.shuffleId))

    completeShuffleMapStageSuccessfully(scheduler.shuffleIdToMapStage(parent.shuffleId).id, 0, 2)
    complete(taskSets.last, Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined preflight: shared available regular ancestors are constructed once") {
    val shared = new ShuffleDependency(new MyRDD(sc, 0, Nil), new HashPartitioner(0))
    val frontiers = (0 until 2).map { _ =>
      new ShuffleDependency(new MyRDD(sc, 0, List(shared)), new HashPartitioner(2))
    }
    val pipelined = frontiers.map { frontier =>
      new PipelinedShuffleDependency(new MyRDD(sc, 2, List(frontier)), new HashPartitioner(2))
    }
    val result = new MyRDD(sc, 2, pipelined.toList)
    val jobId = submit(result, Array(0, 1))
    assert(failure === null)
    assert(scheduler.shuffleIdToMapStage.size === 5)
    val sharedStage = scheduler.shuffleIdToMapStage(shared.shuffleId)
    assert(sharedStage.isAvailable)
    verify(scheduler, times(1)).createShuffleMapStage(shared, jobId)
    frontiers.foreach { frontier =>
      val stage = scheduler.shuffleIdToMapStage(frontier.shuffleId)
      assert(stage.parents === List(sharedStage))
      assert(stage.isAvailable)
    }
    assert(taskSets.size === 3)
    assert(taskSets.forall(_.isPipelined))
    pipelined.foreach { dep =>
      completeShuffleMapStageSuccessfully(scheduler.shuffleIdToMapStage(dep.shuffleId).id, 0, 2)
    }
    complete(taskSets.last, Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: a barrier producer stage is rejected") {
    // A barrier stage exposes output only after a global sync, incompatible with incremental reads.
    val producerRdd = new MyRDD(sc, 2, Nil).barrier().mapPartitions(iter => iter)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    assertPipelinedUnsupported(submitAndCaptureFailure(consumerRdd, Array(0, 1)), "barrier")
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: a statically-indeterminate producer is rejected") {
    // Indeterminate output's recovery is stage rollback-and-recompute, which a group never performs
    // (so it never applies); reject rather than carry dead machinery.
    val producerRdd = new MyRDD(sc, 2, Nil, indeterminate = true)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    assertPipelinedUnsupported(submitAndCaptureFailure(consumerRdd, Array(0, 1)), "indeterminate")
    assertDataStructuresEmpty()
  }

  for ((cacheState, cachedPartitions) <- Seq(
      "cold" -> Seq.empty[Int], "partial" -> Seq(0), "full" -> Seq(0, 1))) {
    test(s"pipelined cache preflight: reject a persisted consumer before admission " +
        s"(cache=$cacheState)") {
      val producer = new MyRDD(sc, 2, Nil)
      val dependency = new PipelinedShuffleDependency(producer, new HashPartitioner(2))
      val consumer = new MyRDD(sc, 2, List(dependency)).cache()
      cachedPartitions.foreach { partition =>
        cacheLocations(consumer.id -> partition) = Seq(makeBlockManagerId("hostA"))
      }
      scheduler.asInstanceOf[MyDAGScheduler].maxConcurrentTasksForTest = 3

      assertPersistedPipelinedConsumerRejected(consumer, consumer, Seq(dependency.shuffleId))
    }
  }

  test("pipelined cache preflight: reject persisted consumers with slot checking disabled") {
    conf.set(config.PIPELINED_GROUP_SLOT_CHECK_ENABLED, false)
    val dependency = new PipelinedShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val consumer = new MyRDD(sc, 2, List(dependency)).persist(StorageLevel.MEMORY_AND_DISK)

    assertPersistedPipelinedConsumerRejected(consumer, consumer, Seq(dependency.shuffleId))
  }

  test("pipelined cache preflight: reject a persisted narrow descendant inside a consumer stage") {
    val dependency = new PipelinedShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val reads = new MyRDD(sc, 2, List(dependency))
    val cached = new MyRDD(sc, 2, List(new OneToOneDependency(reads))).cache()
    val result = new MyRDD(sc, 2, List(new OneToOneDependency(cached)))

    assertPersistedPipelinedConsumerRejected(result, cached, Seq(dependency.shuffleId))
  }

  test("pipelined cache preflight: skip an allowed cache before naming the persisted consumer") {
    val input = new MyRDD(sc, 2, Nil).cache()
    val producer = new MyRDD(sc, 2, List(new OneToOneDependency(input))).cache()
    val dependency = new PipelinedShuffleDependency(producer, new HashPartitioner(2))
    val consumer = new MyRDD(sc, 2, List(dependency)).persist(StorageLevel.MEMORY_AND_DISK)
    val sibling = new MyRDD(sc, 2, Nil).cache()
    // The dependency walk prepends, so put the allowed cache last to visit it first.
    val result = new MyRDD(sc, 2,
      List(new OneToOneDependency(consumer), new OneToOneDependency(sibling)))

    assertPersistedPipelinedConsumerRejected(result, consumer, Seq(dependency.shuffleId))
    assert(input.getStorageLevel === StorageLevel.MEMORY_ONLY)
    assert(producer.getStorageLevel === StorageLevel.MEMORY_ONLY)
    assert(sibling.getStorageLevel === StorageLevel.MEMORY_ONLY)
  }

  test("pipelined cache preflight: name the first persisted offender in traversal order") {
    val dependency = new PipelinedShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    // Give the consumer the lower hash to catch unordered offender selection.
    val consumer = new MyRDD(sc, 2, List(dependency)) {
      override def equals(other: Any): Boolean = super.equals(other)
      override def hashCode(): Int = 0
    }.cache()
    val descendant = new MyRDD(sc, 2, List(new OneToOneDependency(consumer))) {
      override def equals(other: Any): Boolean = super.equals(other)
      override def hashCode(): Int = 1
    }.cache()
    val result = new MyRDD(sc, 2, List(new OneToOneDependency(descendant)))

    assertPersistedPipelinedConsumerRejected(result, descendant, Seq(dependency.shuffleId))
    descendant.unpersist(blocking = true)
    assertPersistedPipelinedConsumerRejected(result, consumer, Seq(dependency.shuffleId))
  }

  test("pipelined cache preflight: reject a persisted stage that consumes and produces shuffles") {
    val first = new PipelinedShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val middle = new MyRDD(sc, 2, List(first)).cache()
    val second = new PipelinedShuffleDependency(middle, new HashPartitioner(2))
    val result = new MyRDD(sc, 2, List(second))

    assertPersistedPipelinedConsumerRejected(
      result, middle, Seq(first.shuffleId, second.shuffleId))
  }

  test("pipelined cache preflight: reject a pending local checkpoint in a consumer") {
    val dependency = new PipelinedShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val consumer = new MyRDD(sc, 2, List(dependency)).localCheckpoint()
    assert(consumer.isLocallyCheckpointed)
    assert(!consumer.isCheckpointed)
    assert(consumer.getStorageLevel != StorageLevel.NONE)

    assertPersistedPipelinedConsumerRejected(consumer, consumer, Seq(dependency.shuffleId))
  }

  test("pipelined cache preflight: unpersisting a pending local checkpoint still requires " +
      "rebuilding the consumer") {
    val dependency = new PipelinedShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val consumer = new MyRDD(sc, 2, List(dependency)).localCheckpoint()
    consumer.unpersist(blocking = true)
    assert(consumer.getStorageLevel === StorageLevel.NONE)
    assert(consumer.isLocallyCheckpointed)
    assert(!consumer.isCheckpointed)

    assertPersistedPipelinedConsumerRejected(consumer, consumer, Seq(dependency.shuffleId))
  }

  test("pipelined cache preflight: rebuild a cached consumer with a pending reliable checkpoint") {
    withTempDir { dir =>
      sc.setCheckpointDir(dir.getCanonicalPath)
      val dependency = new PipelinedShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
      val consumer = new MyCheckpointRDD(sc, 2, List(dependency)).cache()
      consumer.checkpoint()
      val checkpointData = consumer.checkpointData
      assert(checkpointData.exists(_.isInstanceOf[ReliableRDDCheckpointData[_]]))
      assert(!consumer.isCheckpointed)
      scheduler.asInstanceOf[MyDAGScheduler].maxConcurrentTasksForTest = 4

      val reason =
        s"cache/persist/localCheckpoint on RDD $consumer in a pipelined consumer's within-stage " +
          "chain (this RDD has a pending reliable checkpoint; rebuild it without checkpoint() " +
          "and persistence before submitting the job; persist only RDDs that do not read a " +
          "pipelined shuffle within their stage)"
      assertPipelinedRejectedBeforeStageRegistration(consumer, reason, Seq(dependency.shuffleId))
      assert(consumer.getStorageLevel === StorageLevel.MEMORY_ONLY)
      assert(consumer.checkpointData === checkpointData)
      assert(!consumer.isCheckpointed)

      consumer.unpersist(blocking = true)
      assert(consumer.getStorageLevel === StorageLevel.NONE)
      assert(consumer.checkpointData === checkpointData)
      assert(!consumer.isCheckpointed)
      assertPipelinedRejectedBeforeStageRegistration(
        consumer,
        "a reliable RDD checkpoint in a pipelined-group member's within-stage chain",
        Seq(dependency.shuffleId))
      assert(consumer.checkpointData === checkpointData)
      assert(!consumer.isCheckpointed)
    }
  }

  for (cachedProducerRoot <- Seq(false, true)) {
    test(s"pipelined cache preflight: allow cached producer input " +
        s"(producerRoot=$cachedProducerRoot)") {
      val input = new MyRDD(sc, 2, Nil)
      val producer = new MyRDD(sc, 2, List(new OneToOneDependency(input)))
      val cached = if (cachedProducerRoot) producer else input
      cached.cache()
      for (partition <- 0 until 2) {
        cacheLocations(cached.id -> partition) = Seq(makeBlockManagerId("hostA"))
      }
      val dependency = new PipelinedShuffleDependency(producer, new HashPartitioner(2))
      val result = new MyRDD(sc, 2, List(dependency))
      scheduler.asInstanceOf[MyDAGScheduler].maxConcurrentTasksForTest = 4

      submit(result, Array(0, 1))
      assert(failure === null)
      assert(taskSets.size === 2)
      assert(taskSets.forall(_.isPipelined))
      completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
      complete(taskSets.last, Seq((Success, 42), (Success, 43)))
      assert(results === Map(0 -> 42, 1 -> 43))
      assertDataStructuresEmpty()
    }
  }

  test("pipelined cache preflight: persistence changes are checked on every submission") {
    val dependency = new PipelinedShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val consumer = new MyRDD(sc, 2, List(dependency))
    submit(consumer, Array(0, 1))
    completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
    complete(taskSets.last, Seq((Success, 42), (Success, 43)))
    assertDataStructuresEmpty()

    consumer.persist(StorageLevel.MEMORY_AND_DISK)
    clearInvocations(scheduler, mapOutputTracker)
    assertPipelinedUnsupportedExactly(
      submitAndCaptureFailure(consumer, Array(0, 1)), pipelinedCacheRejectionReason(consumer))
    assertNoPipelinedSubmissionState(Nil)
    assert(taskSets.size === 2, "the rejected submission must launch no additional tasks")

    consumer.unpersist(blocking = true)
    assert(consumer.getStorageLevel === StorageLevel.NONE)
    results.clear()
    submit(consumer, Array(0, 1))
    assert(taskSets.size === 4)
    assert(failure === null)
    completeShuffleMapStageSuccessfully(taskSets(2).stageId, 0, 2)
    complete(taskSets.last, Seq((Success, 44), (Success, 45)))
    assert(results === Map(0 -> 44, 1 -> 45))
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: a reliable RDD checkpoint in a PRODUCER's chain is rejected") {
    // A reliable checkpoint writes a durable, lineage-truncated snapshot -> reintroduces cross-time
    // reuse of a transient edge and needs a post-success recompute of the vanished input. Rejected
    // by walking the producer's within-stage chain for a ReliableRDDCheckpointData. Keyed on
    // checkpointData (not isCheckpointed): the write has not happened yet at group-creation time.
    withTempDir { dir =>
      sc.setCheckpointDir(dir.getCanonicalPath)
      val checkpointableRdd = new MyCheckpointRDD(sc, 2, Nil)
      checkpointableRdd.checkpoint() // sets checkpointData to a ReliableRDDCheckpointData
      assert(checkpointableRdd.checkpointData.exists(_.isInstanceOf[ReliableRDDCheckpointData[_]]))
      val pipelinedDep = new PipelinedShuffleDependency(checkpointableRdd, new HashPartitioner(2))
      val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
      assertPipelinedUnsupported(
        submitAndCaptureFailure(consumerRdd, Array(0, 1)), "reliable RDD checkpoint")
      assertDataStructuresEmpty()
    }
  }

  test("pipelined shuffle: a reliable RDD checkpoint in a CONSUMER's chain is rejected") {
    // The rejection must cover a consumer member's chain too, not just the producer's: a consumer's
    // transient input IS the pipelined shuffle, so a reliable checkpoint there would re-read the
    // vanished stream on recompute. Purely all-pipelined shape (no regular shuffle -- those are
    // rejected separately): producer --pipelined--> consumer(checkpointed, result). The consumer
    // reads the pipelined shuffle and its within-stage chain carries the reliable checkpoint.
    withTempDir { dir =>
      sc.setCheckpointDir(dir.getCanonicalPath)
      val producerRdd = new MyRDD(sc, 2, Nil)
      val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
      // The consumer RDD reads the pipelined shuffle AND is reliably checkpointed.
      val consumerRdd = new MyCheckpointRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
      consumerRdd.checkpoint()
      assert(consumerRdd.checkpointData.exists(_.isInstanceOf[ReliableRDDCheckpointData[_]]))
      assertPipelinedUnsupported(
        submitAndCaptureFailure(consumerRdd, Array(0, 1)), "reliable RDD checkpoint")
      assertDataStructuresEmpty()
    }
  }

  test("pipelined shuffle: a reliable checkpoint DOWNSTREAM in the consumer stage (not on the " +
      "reading RDD) is still rejected") {
    // Coverage for a checkpoint that is NOT on the RDD reading the pipelined shuffle, but on a
    // narrow-dep child of it WITHIN the same consumer stage. Purely all-pipelined shape:
    //   producer --pipelined--> reads --(narrow)--> checkpointed (result).
    // `reads` and `checkpointed` are one stage. Rooting the check at the pipelined-reading RDD and
    // walking parents would MISS this (the checkpoint is downstream of the read); the check must
    // instead recognize that `checkpointed`'s own within-stage chain reads a pipelined shuffle.
    withTempDir { dir =>
      sc.setCheckpointDir(dir.getCanonicalPath)
      val producerRdd = new MyRDD(sc, 2, Nil)
      val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
      val readsRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
      // A narrow-dep child of the reading RDD, in the SAME stage, that is reliably checkpointed,
      // and is the result RDD (no regular shuffle after -- that would be separately rejected).
      val checkpointedRdd = new MyCheckpointRDD(sc, 2, List(new OneToOneDependency(readsRdd)))
      checkpointedRdd.checkpoint()
      assert(checkpointedRdd.checkpointData.exists(_.isInstanceOf[ReliableRDDCheckpointData[_]]))
      assertPipelinedUnsupported(
        submitAndCaptureFailure(checkpointedRdd, Array(0, 1)), "reliable RDD checkpoint")
      assertDataStructuresEmpty()
    }
  }

  for {
    roots <- Seq("consumer", "producer", "no-checkpoint", "cache")
    numRoots <- Seq(1, 32)
  } {
    test(s"pipelined preflight: shared ancestry is visited once " +
        s"(roots=$roots, numRoots=$numRoots)") {
      withTempDir { dir =>
        sc.setCheckpointDir(dir.getCanonicalPath)
        val edgeReads = Seq.fill(8)(new AtomicInteger)
        var shared: RDD[(Int, Int)] = new MyRDD(sc, 2, Nil)
        edgeReads.foreach { counter =>
          val dependency = new OneToOneDependency(shared) {
            override def rdd: RDD[(Int, Int)] = {
              counter.incrementAndGet()
              super.rdd
            }
          }
          shared = new MyRDD(sc, 2, List(dependency))
        }
        val pipelined = if (roots == "consumer" || roots == "cache") {
          Seq(new PipelinedShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2)))
        } else {
          (0 until numRoots).map { _ =>
            val producer = new MyRDD(sc, 2, List(new OneToOneDependency(shared)))
            new PipelinedShuffleDependency(producer, new HashPartitioner(2))
          }
        }
        val checkpoints = roots match {
          case "consumer" =>
            (0 until numRoots).map { _ =>
              new MyCheckpointRDD(sc, 2, List(new OneToOneDependency(shared)))
            }
          case "producer" => Seq(new MyCheckpointRDD(sc, 2, Nil))
          case "no-checkpoint" | "cache" => Seq.empty[MyCheckpointRDD]
        }
        checkpoints.foreach(_.checkpoint())
        val cached = if (roots == "cache") {
          (0 until numRoots).map { _ =>
            val rdd = new MyRDD(sc, 2, List(new OneToOneDependency(shared))).cache()
            cacheLocations(rdd.id -> 0) = Seq(makeBlockManagerId("hostA"))
            rdd
          }
        } else {
          Seq.empty[RDD[(Int, Int)]]
        }
        val dependencies = pipelined.toList ++
          (checkpoints ++ cached).map(new OneToOneDependency(_)).toList
        val result = new MyRDD(sc, 2, dependencies)
        var preflightEdgeReads = Seq.empty[Int]
        doAnswer { invocation =>
          if (preflightEdgeReads.isEmpty) {
            preflightEdgeReads = edgeReads.map(_.get())
          }
          invocation.callRealMethod()
        }.when(scheduler).getShuffleDependenciesAndResourceProfiles(result)

        edgeReads.foreach(_.set(0))
        submit(result, Array(0, 1))
        assert(failure === null)
        // Classification, cache preflight, admission, group collection, and the member
        // resource-profile search each visit once. A checkpoint or cache search adds one visit,
        // regardless of the number of roots.
        val expected = if (roots == "no-checkpoint") 5 else 6
        assert(preflightEdgeReads === Seq.fill(edgeReads.size)(expected))
        pipelined.foreach { dep =>
          completeShuffleMapStageSuccessfully(
            scheduler.shuffleIdToMapStage(dep.shuffleId).id, 0, 2)
        }
        complete(taskSets.last, Seq((Success, 42), (Success, 43)))
        assert(results === Map(0 -> 42, 1 -> 43))
        assertDataStructuresEmpty()
      }
    }
  }

  for ((reliable, materialized) <- Seq((true, true), (false, false), (false, true))) {
    test(s"pipelined checkpoint preflight: preserve checkpoint marker semantics " +
        s"(reliable=$reliable, materialized=$materialized)") {
      withTempDir { dir =>
        sc.setCheckpointDir(dir.getCanonicalPath)
        val producer = new MyCheckpointRDD(sc, 2, Nil)
        if (reliable) producer.checkpoint() else producer.localCheckpoint()
        if (materialized) producer.doCheckpoint()
        assert(producer.isCheckpointed === materialized)
        val dependency = new PipelinedShuffleDependency(producer, new HashPartitioner(2))
        val result = new MyRDD(sc, 2, List(dependency))
        if (reliable) {
          assertPipelinedUnsupported(
            submitAndCaptureFailure(result, Array(0, 1)), "reliable RDD checkpoint")
          assertNoPipelinedStageRegistration(Seq(dependency.shuffleId))
        } else {
          submit(result, Array(0, 1))
          assert(failure === null)
          completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
          complete(taskSets.last, Seq((Success, 42), (Success, 43)))
          assert(results === Map(0 -> 42, 1 -> 43))
        }
        assertDataStructuresEmpty()
      }
    }
  }

  test("pipelined checkpoint preflight: a regular boundary separates a checkpoint from the group") {
    withTempDir { dir =>
      sc.setCheckpointDir(dir.getCanonicalPath)
      val prefix = new MyCheckpointRDD(sc, 0, Nil)
      prefix.checkpoint()
      val regular = new ShuffleDependency(prefix, new HashPartitioner(2))
      val producer = new MyRDD(sc, 2, List(regular))
      val dependency = new PipelinedShuffleDependency(producer, new HashPartitioner(2))
      val result = new MyRDD(sc, 2, List(dependency))
      submit(result, Array(0, 1))
      assert(failure === null)
      assert(!prefix.isCheckpointed)
      assert(scheduler.shuffleIdToMapStage(regular.shuffleId).isAvailable)
      assert(taskSets.size === 2)
      completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
      complete(taskSets.last, Seq((Success, 42), (Success, 43)))
      assert(results === Map(0 -> 42, 1 -> 43))
      assertDataStructuresEmpty()
    }
  }

  test("pipelined checkpoint preflight: checkpoint facts are local to each submission") {
    withTempDir { dir =>
      sc.setCheckpointDir(dir.getCanonicalPath)
      val producer = new MyCheckpointRDD(sc, 2, Nil)
      val dependency = new PipelinedShuffleDependency(producer, new HashPartitioner(2))
      val result = new MyRDD(sc, 2, List(dependency))
      submit(result, Array(0, 1))
      completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
      complete(taskSets.last, Seq((Success, 42), (Success, 43)))
      assertDataStructuresEmpty()

      producer.checkpoint()
      clearInvocations(scheduler, mapOutputTracker)
      assertPipelinedUnsupported(
        submitAndCaptureFailure(result, Array(0, 1)), "reliable RDD checkpoint")
      verify(scheduler, never()).createShuffleMapStage(any[ShuffleDependency[_, _, _]], any[Int])
      assertDataStructuresEmpty()
    }
  }

  test("pipelined checkpoint preflight: follow checkpoint-truncated dependencies") {
    withTempDir { dir =>
      sc.setCheckpointDir(dir.getCanonicalPath)
      val original = new MyCheckpointRDD(sc, 2, Nil)
      original.checkpoint()
      val producer = new MyCheckpointRDD(sc, 2, List(new OneToOneDependency(original)))
      producer.localCheckpoint()
      producer.doCheckpoint()
      assert(producer.isCheckpointed)
      assert(!producer.dependencies.exists(_.rdd eq original))
      val dependency = new PipelinedShuffleDependency(producer, new HashPartitioner(2))
      val result = new MyRDD(sc, 2, List(dependency))
      submit(result, Array(0, 1))
      assert(failure === null)
      completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
      complete(taskSets.last, Seq((Success, 42), (Success, 43)))
      assert(results === Map(0 -> 42, 1 -> 43))
      assertDataStructuresEmpty()
    }
  }

  test("pipelined shuffle: a producer feeding more than one consumer (fan-out) is rejected") {
    // 1:N fan-out is deferred to a later version and rejected up front here. Fan-out is
    // detected at the RDD level -- two DISTINCT RDDs listing the same pipelined shuffle as a
    // dependency -- so it is expressible in an all-pipelined job without any regular shuffle: two
    // consumer RDDs both read the same pipelined producer, unioned by a narrow dependency into the
    // result. checkPipelinedJobSupported counts 2 distinct consumers for the shuffle.
    val producerRdd = new MyRDD(sc, 2, Nil)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerA = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    val consumerB = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    val union = new MyRDD(sc, 2,
      List(new OneToOneDependency(consumerA), new OneToOneDependency(consumerB)),
      tracker = mapOutputTracker)
    assertPipelinedUnsupported(
      submitAndCaptureFailure(union, Array(0, 1)), "(fan-out / branching)")
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: distinct consumers reading disjoint partitions are rejected") {
    val dependency = new PipelinedShuffleDependency(
      new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val consumerA = new MyRDD(sc, 2, List(dependency))
    val consumerB = new MyRDD(sc, 2, List(dependency))
    val left = PartitionPruningRDD.create(consumerA, _ == 0)
    val right = PartitionPruningRDD.create(consumerB, _ == 1)
    // No partition is read twice, so only the distinct-consumer fan-out check rejects this shape.
    assertPipelinedRejectedBeforeStageRegistration(
      left.union(right),
      "a pipelined producer with more than one consumer (fan-out / branching)",
      Seq(dependency.shuffleId))
  }

  for (storage <- Seq("uncached", "persisted", "local checkpoint")) {
    val preflight = if (storage == "uncached") {
      "pipelined repeated consumption"
    } else {
      "pipelined cache preflight before repeated consumption"
    }
    test(s"$preflight: self zip is rejected ($storage)") {
      val dependency = new PipelinedShuffleDependency(
        new MyRDD(sc, 2, Nil), new HashPartitioner(2))
      val consumer = new MyRDD(sc, 2, List(dependency))
      storage match {
        case "persisted" => consumer.persist()
        case "local checkpoint" => consumer.localCheckpoint()
        case _ =>
      }
      val result = consumer.zipPartitions(consumer)((left, right) => left ++ right)
      if (storage == "uncached") {
        assertRepeatedPipelinedConsumptionRejected(result, dependency.shuffleId)
      } else {
        assertPersistedPipelinedConsumerRejected(result, consumer, Seq(dependency.shuffleId))
      }
    }
  }

  test("pipelined repeated consumption: a wrapped narrow diamond is rejected") {
    val dependency = new PipelinedShuffleDependency(
      new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val consumer = new MyRDD(sc, 2, List(dependency))
    val left = consumer.mapPartitions(iter => iter)
    val right = consumer.mapPartitions(iter => iter).mapPartitions(iter => iter)
    val result = left.zipPartitions(right)((a, b) => a ++ b)
    assertRepeatedPipelinedConsumptionRejected(result, dependency.shuffleId)
  }

  test("pipelined repeated consumption: duplicate native dependency edges are rejected") {
    val dependency = new PipelinedShuffleDependency(
      new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val result = new MyRDD(sc, 2, List(dependency, dependency))
    assertRepeatedPipelinedConsumptionRejected(result, dependency.shuffleId)
  }

  test("pipelined repeated consumption: duplicate parent indices are rejected") {
    val dependency = new PipelinedShuffleDependency(
      new MyRDD(sc, 1, Nil), new HashPartitioner(1))
    val consumer = new MyRDD(sc, 1, List(dependency))
    val coalescer = new PartitionCoalescer with Serializable {
      override def coalesce(maxPartitions: Int, parent: RDD[_]): Array[PartitionGroup] = {
        val group = new PartitionGroup()
        group.partitions += parent.partitions.head
        group.partitions += parent.partitions.head
        Array(group)
      }
    }
    val result = consumer.coalesce(1, partitionCoalescer = Some(coalescer))
    assert(result.dependencies.size === 1)
    assert(result.dependencies.head.asInstanceOf[NarrowDependency[_]]
      .getParents(0).toSeq === Seq(0, 0))
    assertRepeatedPipelinedConsumptionRejected(result, dependency.shuffleId)
  }

  test("pipelined repeated consumption: duplicate selected result partitions are rejected") {
    val dependency = new PipelinedShuffleDependency(
      new MyRDD(sc, 1, Nil), new HashPartitioner(1))
    val consumer = new MyRDD(sc, 1, List(dependency))
    assertRepeatedPipelinedConsumptionRejected(
      consumer, dependency.shuffleId, selectedPartitions = Some(Array(0, 0)))
  }

  test("pipelined repeated consumption: separate producer stages cannot reread a consumer") {
    val upstream = new PipelinedShuffleDependency(
      new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val consumer = new MyRDD(sc, 2, List(upstream))
    // Distinct shuffle IDs create distinct map stages even though both stages have the same
    // root RDD. Each stage would evaluate the consumer and reread the upstream stream.
    val first = new PipelinedShuffleDependency(consumer, new HashPartitioner(2))
    val second = new PipelinedShuffleDependency(consumer, new HashPartitioner(2))
    assert(first.shuffleId != second.shuffleId)
    val result = new MyRDD(sc, 2, List(first, second))
    assertRepeatedPipelinedConsumptionRejected(
      result, upstream.shuffleId, otherShuffleIds = Seq(first.shuffleId, second.shuffleId))
  }

  test("pipelined repeated consumption: overlapping pruned inputs are rejected") {
    val dependency = new PipelinedShuffleDependency(
      new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val consumer = new MyRDD(sc, 2, List(dependency))
    val left = PartitionPruningRDD.create(consumer, _ == 0)
    val right = PartitionPruningRDD.create(consumer, _ == 0)
    // The union sends distinct result tasks to the same consumer partition, so checking only
    // duplicates within one task misses this second read of reduce partition zero.
    assertRepeatedPipelinedConsumptionRejected(left.union(right), dependency.shuffleId)
  }

  test("pipelined repeated consumption: disjoint pruned inputs share one producer stage") {
    val producer = new MyRDD(sc, 2, Nil)
    val dependency = new PipelinedShuffleDependency(producer, new HashPartitioner(2))
    val consumer = new MyRDD(sc, 2, List(dependency))
    val left = PartitionPruningRDD.create(consumer, _ == 0)
    val right = PartitionPruningRDD.create(consumer, _ == 1)
    val result = left.union(right)

    submit(result, Array(0, 1))
    assert(failure === null)
    assert(taskSets.size === 2)
    assert(scheduler.shuffleIdToMapStage.keySet.toSet === Set(dependency.shuffleId))
    verify(scheduler, times(1)).createShuffleMapStage(
      any[ShuffleDependency[Int, Int, Int]](), any[Int]())
    assert(scheduler.waitingStages.isEmpty)
    assert(taskSets.forall(_.isPipelined))
    completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
    complete(taskSets.last, Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined repeated consumption: reader partitions aliasing one reducer are rejected") {
    val dependency = new PipelinedShuffleDependency(
      new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val consumer = new MyRDD(sc, 2, List(dependency)) with ShuffleReducePartitionMapping {
      override def reducePartitionIndex(partitionIndex: Int): Option[Int] = Some(0)
    }
    assertRepeatedPipelinedConsumptionRejected(
      consumer, dependency.shuffleId, expectedPartition = 0)
  }

  test("pipelined repeated consumption: a permuted reducer mapping remains schedulable") {
    val dependency = new PipelinedShuffleDependency(
      new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val consumer = new MyRDD(sc, 2, List(dependency)) with ShuffleReducePartitionMapping {
      override def reducePartitionIndex(partitionIndex: Int): Option[Int] =
        Some(1 - partitionIndex)
    }
    submit(consumer, Array(0, 1))
    assert(failure === null)
    assert(taskSets.size === 2)
    completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
    complete(taskSets.last, Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined repeated consumption: a partial action ignores an unscheduled duplicate") {
    val dependency = new PipelinedShuffleDependency(
      new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val consumer = new MyRDD(sc, 2, List(dependency)) with ShuffleReducePartitionMapping {
      override def reducePartitionIndex(partitionIndex: Int): Option[Int] = Some(partitionIndex)
    }
    val left = PartitionPruningRDD.create(consumer, _ == 0)
    val right = PartitionPruningRDD.create(consumer, _ == 0)
    val result = left.union(right)

    submit(result, Array(0))
    assert(failure === null)
    assert(taskSets.size === 2)
    assert(taskSets.last.tasks.map(_.partitionId).toSeq === Seq(0))
    completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
    complete(taskSets.last, Seq((Success, 42)))
    assert(results === Map(0 -> 42))
    assertDataStructuresEmpty()
  }

  test("pipelined repeated consumption: a deep diamond bounds partition dependency expansion") {
    val dependency = new PipelinedShuffleDependency(
      new MyRDD(sc, 1, Nil), new HashPartitioner(1))
    var result: RDD[(Int, Int)] = new MyRDD(sc, 1, List(dependency))
    val parentCalls = Seq.fill(24)(new AtomicInteger)
    parentCalls.foreach { counter =>
      val edge = new OneToOneDependency(result) {
        override def getParents(partitionId: Int): List[Int] = {
          counter.incrementAndGet()
          super.getParents(partitionId)
        }
      }
      result = new MyRDD(sc, 1, List(edge, edge))
    }

    assertRepeatedPipelinedConsumptionRejected(result, dependency.shuffleId)
    // There are 2^24 paths but only 24 dependency objects. Two submissions each propagate an
    // RDD partition at most twice and inspect its two edges, so every counter is bounded by 8.
    assert(parentCalls.forall(counter => counter.get() > 0 && counter.get() <= 8))
  }

  test("pipelined repeated consumption: separate producers can share ordinary narrow ancestry") {
    val source = new MyRDD(sc, 2, Nil)
    val firstProducer = source.mapPartitions(iter => iter)
    val secondProducer = source.mapPartitions(iter => iter)
    val first = new PipelinedShuffleDependency(firstProducer, new HashPartitioner(2))
    val second = new PipelinedShuffleDependency(secondProducer, new HashPartitioner(2))
    val result = new MyRDD(sc, 2, List(first, second))

    submit(result, Array(0, 1))
    assert(failure === null)
    assert(taskSets.size === 3)
    assert(scheduler.shuffleIdToMapStage.keySet.toSet === Set(first.shuffleId, second.shuffleId))
    assert(scheduler.waitingStages.isEmpty)
    val firstStage = scheduler.shuffleIdToMapStage(first.shuffleId)
    val secondStage = scheduler.shuffleIdToMapStage(second.shuffleId)
    assert(firstStage.id != secondStage.id)
    completeShuffleMapStageSuccessfully(firstStage.id, 0, 2)
    completeShuffleMapStageSuccessfully(secondStage.id, 0, 2)
    complete(taskSets.last, Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined repeated consumption: a materialized prefix can be read twice by a producer") {
    val regular = new ShuffleDependency(new MyRDD(sc, 2, Nil), new HashPartitioner(2))
    val prefix = new MyRDD(sc, 2, List(regular), tracker = mapOutputTracker)
    submit(prefix, Array(0, 1))
    completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
    complete(taskSets.last, Seq((Success, 1), (Success, 2)))
    assertDataStructuresEmpty()
    results.clear()
    val taskSetsBefore = taskSets.size

    val producer = prefix.zipPartitions(prefix)((left, right) => left ++ right)
    val dependency = new PipelinedShuffleDependency(producer, new HashPartitioner(2))
    val consumer = new MyRDD(sc, 2, List(dependency))
    submit(consumer, Array(0, 1))
    assert(failure === null)
    assert(taskSets.size === taskSetsBefore + 2)
    completeShuffleMapStageSuccessfully(taskSets(taskSetsBefore).stageId, 0, 2)
    complete(taskSets.last, Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("pipelined repeated consumption: ordinary self zip remains schedulable") {
    val consumer = new MyRDD(sc, 2, Nil)
    val result = consumer.zipPartitions(consumer)((left, right) => left ++ right)
    submit(result, Array(0, 1))
    assert(failure === null)
    assert(taskSets.size === 1)
    assert(!taskSets.head.isPipelined)
    complete(taskSets.head, Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  // Resource-profile rejection. The gang slot check measures capacity against the DEFAULT
  // resource profile, so the whole group must run on the default profile; any member with an
  // explicit non-default profile is rejected. The three shapes below must all be rejected; the
  // uniform-non-default and non-default-plus-default cases in particular would each pass a
  // "more than one DISTINCT profile" check yet still be admitted against the wrong (default) pool.
  private def rpWithCores(cores: Int, cpus: Int): ResourceProfile =
    new ResourceProfileBuilder()
      .require(new ExecutorResourceRequests().cores(cores))
      .require(new TaskResourceRequests().cpus(cpus)).build()

  test("pipelined shuffle: a group with two distinct non-default resource profiles is rejected") {
    val producerRdd = new MyRDD(sc, 2, Nil).withResources(rpWithCores(4, 1))
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
      .withResources(rpWithCores(8, 2))
    assertPipelinedUnsupported(
      submitAndCaptureFailure(consumerRdd, Array(0, 1)), "non-default resource profile")
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: a group uniformly on one non-default resource profile is rejected") {
    // Both members share ONE non-default profile -- a "distinct profile count" of 1, which a
    // more-than-one-distinct-profile check would wrongly admit, then measure against the default
    // profile's capacity (the wrong pool). Must be rejected: the whole group is off the default RP.
    val rp = rpWithCores(4, 1)
    val producerRdd = new MyRDD(sc, 2, Nil).withResources(rp)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
      .withResources(rp)
    assertPipelinedUnsupported(
      submitAndCaptureFailure(consumerRdd, Array(0, 1)), "non-default resource profile")
    assertDataStructuresEmpty()
  }

  test("pipelined shuffle: a group mixing a non-default profile with the default is rejected") {
    // The producer carries an explicit non-default profile; the consumer is left on the default.
    // The set of EXPLICIT profiles is again size 1, so a distinct-explicit-profile check would miss
    // it, but the group genuinely spans the non-default and default profiles. Must be rejected.
    val producerRdd = new MyRDD(sc, 2, Nil).withResources(rpWithCores(4, 1))
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    assertPipelinedUnsupported(
      submitAndCaptureFailure(consumerRdd, Array(0, 1)), "non-default resource profile")
    assertDataStructuresEmpty()
  }

  test("SPARK-60496: pipelined shuffle: a non-default resource profile on a materialized " +
      "regular prefix does not reject the pipelined suffix") {
    // The materialized prefix never runs in the pipelined job (see JobShuffleShape), so its
    // profile is not a group member's profile. A task-only profile is the only non-default kind
    // a pipelined job can use, since dynamic allocation is rejected for it.
    val taskRp = new TaskResourceProfile(new TaskResourceRequests().cpus(1).requests)
    val regularRoot = new MyRDD(sc, 2, Nil).withResources(taskRp)
    val regularDep = new ShuffleDependency(regularRoot, new HashPartitioner(3))
    val prefixReader = new MyRDD(sc, 3, List(regularDep), tracker = mapOutputTracker)
    // A non-default profile needs non-null job properties when its stage is submitted.
    submit(prefixReader, Array(0, 1, 2), properties = new Properties())
    completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 3)
    complete(taskSets(1), Seq((Success, 1), (Success, 2), (Success, 3)))
    assert(results === Map(0 -> 1, 1 -> 2, 2 -> 3))
    results.clear()
    val taskSetsBefore = taskSets.size

    // producer(reads the materialized regular prefix) --[pipelined]--> consumer (result stage).
    // Both members are on the default profile.
    val producerRdd = new MyRDD(sc, 3, List(regularDep), tracker = mapOutputTracker)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    submit(consumerRdd, Array(0, 1))

    assert(failure === null, s"the prefix's profile must not reject the job, got: $failure")
    assert(taskSets.size === taskSetsBefore + 2,
      s"expected producer and consumer submitted concurrently, got ${taskSets.size} task sets")
    assert(!scheduler.runningStages.exists(_.rdd eq regularRoot),
      "the materialized prefix stage must not re-run")
    completeShuffleMapStageSuccessfully(taskSets(taskSetsBefore).stageId, 0, 2)
    complete(taskSets(taskSetsBefore + 1), Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  test("SPARK-60496: pipelined shuffle: a non-default resource profile on an RDD shared by a " +
      "materialized prefix and a member stage is rejected") {
    // `shared` is the materialized prefix's map RDD and also a narrow parent of the pipelined
    // producer, so it runs inside that member stage too. The member check must reach it through
    // the narrow edge even though the prefix itself is not checked.
    val taskRp = new TaskResourceProfile(new TaskResourceRequests().cpus(1).requests)
    val shared = new MyRDD(sc, 2, Nil).withResources(taskRp)
    val regularDep = new ShuffleDependency(shared, new HashPartitioner(2))
    val prefixReader = new MyRDD(sc, 2, List(regularDep), tracker = mapOutputTracker)
    // A non-default profile needs non-null job properties when its stage is submitted.
    submit(prefixReader, Array(0, 1), properties = new Properties())
    completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
    complete(taskSets(1), Seq((Success, 1), (Success, 2)))
    assert(results === Map(0 -> 1, 1 -> 2))
    val taskSetsBefore = taskSets.size

    val producerRdd = new MyRDD(sc, 2, List(regularDep, new OneToOneDependency(shared)),
      tracker = mapOutputTracker)
    val pipelinedDep = new PipelinedShuffleDependency(producerRdd, new HashPartitioner(2))
    val consumerRdd = new MyRDD(sc, 2, List(pipelinedDep), tracker = mapOutputTracker)
    assertPipelinedUnsupported(
      submitAndCaptureFailure(consumerRdd, Array(0, 1)), "non-default resource profile")
    assert(taskSets.size === taskSetsBefore, "no stage should be submitted for a rejected job")
    assertDataStructuresEmpty()
  }

  test("regular shuffle idioms are NOT rejected (inertness of the pipelined fail-fast)") {
    // The pipelined fail-fast checks (indeterminate producer, reliable-checkpoint-in-chain) must be
    // inert for a job with NO pipelined dependency: a regular shuffle whose producer is BOTH
    // indeterminate AND reliably checkpointed -- the two idioms most likely to false-fire -- must
    // run exactly as before. (Actually exercise both, not just the flag.)
    withTempDir { dir =>
      sc.setCheckpointDir(dir.getCanonicalPath)
      val producerRdd = new MyCheckpointRDD(sc, 2, Nil, indeterminate = true)
      producerRdd.checkpoint()
      assert(producerRdd.checkpointData.exists(_.isInstanceOf[ReliableRDDCheckpointData[_]]))
      assert(producerRdd.outputDeterministicLevel == DeterministicLevel.INDETERMINATE)
      val regularDep = new ShuffleDependency(producerRdd, new HashPartitioner(2))
      val consumerRdd = new MyRDD(sc, 2, List(regularDep), tracker = mapOutputTracker)
      submit(consumerRdd, Array(0, 1))
      // The job proceeds normally (producer stage submitted), i.e. NOT failed by a pipelined check.
      assert(failure === null, "a regular shuffle must not be rejected by the pipelined fail-fast")
      completeShuffleMapStageSuccessfully(taskSets.head.stageId, 0, 2)
      complete(taskSets(1), Seq((Success, 42), (Success, 43)))
      assert(results === Map(0 -> 42, 1 -> 43))
      assertDataStructuresEmpty()
    }
  }

  test("regular job on a non-default resource profile is NOT rejected (RP check is pipelined)") {
    // The resource-profile rejection is not keyed on a pipelined dependency, so it must run ONLY
    // for a job that has one (handleJobSubmitted gates checkPipelinedJobSupported on
    // hasPipelined). A perfectly ordinary job that merely attaches a non-default profile via
    // RDD.withResources -- a GA stage-level-scheduling feature -- has NO pipelined dependency and
    // must run untouched. Without the gate the whole graph walk fires and rejects it with
    // PIPELINED_SHUFFLE_UNSUPPORTED, a regression on plain withResources jobs.
    val rdd = new MyRDD(sc, 2, Nil).withResources(rpWithCores(4, 2))
    // A non-default profile drives submitMissingTasks through addPySparkConfigsToProperties, which
    // needs a non-null Properties; pass one (the default submit() overload leaves it null).
    submit(rdd, Array(0, 1), properties = new Properties())
    assert(failure === null,
      "a regular job with a non-default resource profile must not be rejected by the pipelined " +
        "fail-fast")
    assert(taskSets.nonEmpty, "the job must proceed to task submission, not be failed up front")
    complete(taskSets(0), Seq((Success, 42), (Success, 43)))
    assert(results === Map(0 -> 42, 1 -> 43))
    assertDataStructuresEmpty()
  }

  private def assertNoPipelinedStageRegistration(shuffleIds: Seq[Int]): Unit = {
    // An empty final state alone would also accept registration followed by cleanup.
    verify(scheduler, never()).createShuffleMapStage(
      any[ShuffleDependency[Int, Int, Int]](), any[Int]())
    verify(mapOutputTracker, never())
      .registerShuffle(any[Int](), any[Int](), any[Int](), any[Int](), any[Boolean]())
    val tracker = sc.env.streamingShuffleOutputTracker.get
      .asInstanceOf[StreamingShuffleOutputTrackerMaster]
    shuffleIds.foreach { shuffleId =>
      assert(tracker.getShuffleInfo(shuffleId).isEmpty)
      assert(!mapOutputTracker.containsShuffle(shuffleId))
    }
  }

  private def assertNoPipelinedSubmissionState(shuffleIds: Seq[Int]): Unit = {
    assertNoPipelinedStageRegistration(shuffleIds)
    assertDataStructuresEmpty()
  }

  private def assertRepeatedPipelinedConsumptionRejected(
      result: RDD[_],
      expectedShuffleId: Int,
      expectedPartition: Int = 0,
      otherShuffleIds: Seq[Int] = Nil,
      selectedPartitions: Option[Array[Int]] = None): Unit = {
    val reason = "a pipelined producer with more than one consumer invocation for transient " +
      s"shuffle $expectedShuffleId partition $expectedPartition (repeated consumption)"
    assertPipelinedRejectedBeforeStageRegistration(
      result, reason, expectedShuffleId +: otherShuffleIds, selectedPartitions)
  }

  private def assertPipelinedRejectedBeforeStageRegistration(
      result: RDD[_],
      reason: String,
      shuffleIds: Seq[Int],
      selectedPartitions: Option[Array[Int]] = None): Unit = {
    val partitions = selectedPartitions.getOrElse(result.partitions.indices.toArray)
    for (_ <- 0 until 2) {
      clearInvocations(scheduler, mapOutputTracker)
      val failure = submitAndCaptureFailure(result, partitions)
      assertPipelinedUnsupportedExactly(failure, reason)
      assertNoPipelinedSubmissionState(shuffleIds)
      assert(taskSets.isEmpty)
      assert(results.isEmpty)
      assert(sparkListener.submittedStageInfos.isEmpty)
    }
  }

  private def submitAndCaptureFailure(finalRdd: RDD[_], partitions: Array[Int]): Exception = {
    val failure = new java.util.concurrent.atomic.AtomicReference[Exception]()
    val failListener = new JobListener {
      override def taskSucceeded(index: Int, result: Any): Unit = {}
      override def jobFailed(exception: Exception): Unit = failure.set(exception)
    }
    submit(finalRdd, partitions, listener = failListener)
    failure.get()
  }

  private def assertPipelinedUnsupported(failure: Exception, reasonSubstring: String): Unit = {
    assert(failure != null, "the job must fail fast on the unsupported pipelined idiom")
    failure match {
      // handleJobSubmitted matches on this type, so pin it along with the condition and reason.
      case e: PipelinedShuffleUnsupportedException =>
        checkError(
          exception = e,
          condition = "PIPELINED_SHUFFLE_UNSUPPORTED",
          parameters = scala.collection.immutable.Map(
            "reason" -> s".*${java.util.regex.Pattern.quote(reasonSubstring)}.*"),
          matchPVals = true)
      case other => fail(s"expected a PipelinedShuffleUnsupportedException, not $other")
    }
  }

  private def assertPipelinedUnsupportedExactly(failure: Exception, reason: String): Unit = {
    assertPipelinedUnsupported(failure, reason)
    checkError(
      exception = failure.asInstanceOf[PipelinedShuffleUnsupportedException],
      condition = "PIPELINED_SHUFFLE_UNSUPPORTED",
      sqlState = Some("0A000"),
      parameters = immutable.Map("reason" -> reason))
  }

  private def pipelinedCacheRejectionReason(rdd: RDD[_]): String = {
    val recovery = if (rdd.isLocallyCheckpointed) {
      "this RDD has a pending local checkpoint, which unpersist() does not clear; " +
        "rebuild it without localCheckpoint() and persistence before submitting the job"
    } else {
      "unpersist this RDD before submitting the job"
    }
    s"cache/persist/localCheckpoint on RDD $rdd in a pipelined consumer's within-stage chain " +
      s"($recovery; " +
      "persist only RDDs that do not read a pipelined shuffle within their stage)"
  }

  private def assertPersistedPipelinedConsumerRejected(
      result: RDD[_],
      persistedRdd: RDD[_],
      shuffleIds: Seq[Int]): Unit = {
    val storageLevel = persistedRdd.getStorageLevel
    val locallyCheckpointed = persistedRdd.isLocallyCheckpointed
    assert(storageLevel != StorageLevel.NONE || locallyCheckpointed)
    assertPipelinedRejectedBeforeStageRegistration(
      result, pipelinedCacheRejectionReason(persistedRdd), shuffleIds)
    assert(persistedRdd.getStorageLevel === storageLevel)
    assert(persistedRdd.isLocallyCheckpointed === locallyCheckpointed)
  }

  test("submitMapStage on an RDD with 0 partitions reports an internal error") {
    val shuffleMapRdd = new MyRDD(sc, 0, Nil)
    val shuffleDep = new ShuffleDependency(shuffleMapRdd, new HashPartitioner(1))
    // `ShuffleExchangeExec` guards this case, so reaching it means an internal invariant broke.
    checkError(
      exception = intercept[SparkException] {
        scheduler.submitMapStage(shuffleDep, (_: MapOutputStatistics) => (), CallSite("", ""),
          new Properties())
      },
      condition = "INTERNAL_ERROR",
      sqlState = Some("XX000"),
      parameters = scala.collection.immutable.Map(
        "message" -> "Can't run submitMapStage on RDD with 0 partitions."))
    assertDataStructuresEmpty()
  }

}

class DAGSchedulerAbortStageOffSuite extends DAGSchedulerSuite {
  override def conf: SparkConf = super.conf.set(LEGACY_ABORT_STAGE_AFTER_KILL_TASKS, false)
}

object DAGSchedulerSuite {
  val mergerLocs = ArrayBuffer[BlockManagerId]()

  def makeMapStatus(
      host: String,
      reduces: Int,
      sizes: Byte = 2,
      mapTaskId: Long = -1,
      checksumVal: Long = 0): MapStatus =
    MapStatus(makeBlockManagerId(host), Array.fill[Long](reduces)(sizes), mapTaskId, checksumVal)

  def makeBlockManagerId(host: String, execId: Option[String] = None): BlockManagerId = {
    BlockManagerId(execId.getOrElse(host + "-exec"), host, 12345)
  }

  def makeMergeStatus(host: String, shuffleMergeId: Int, size: Long = 1000,
    isShufflePushMerger: Boolean = false): MergeStatus = {
    val execId = if (isShufflePushMerger) {
      Some(BlockManagerId.SHUFFLE_MERGER_IDENTIFIER)
    } else {
      None
    }
    MergeStatus(makeBlockManagerId(host, execId),
      shuffleMergeId, mock(classOf[RoaringBitmap]), size)
  }

  def addMergerLocs(locs: Seq[String]): Unit = {
    locs.foreach { loc => mergerLocs.append(makeBlockManagerId(loc)) }
  }

  def clearMergerLocs(): Unit = mergerLocs.clear()

}

object FailThisAttempt {
  val _fail = new AtomicBoolean(true)
}

private class PushBasedSchedulerBackend(
    conf: SparkConf,
    scheduler: TaskSchedulerImpl,
    cores: Int) extends LocalSchedulerBackend(conf, scheduler, cores) {

  override def getShufflePushMergerLocations(
      numPartitions: Int,
      resourceProfileId: Int): Seq[BlockManagerId] = {
    val mergerLocations = Utils.randomize(DAGSchedulerSuite.mergerLocs).take(numPartitions)
    if (mergerLocations.size < numPartitions && mergerLocations.size <
      conf.getInt(config.SHUFFLE_MERGER_LOCATIONS_MIN_STATIC_THRESHOLD.key, 5)) {
      Seq.empty[BlockManagerId]
    } else {
      mergerLocations
    }
  }

  // Currently this is only used in tests specifically for Push based shuffle
  override def maxNumConcurrentTasks(rp: ResourceProfile): Int = {
    2
  }
}

private class PushBasedClusterManager extends ExternalClusterManager {
  def canCreate(masterURL: String): Boolean = masterURL == "pushbasedshuffleclustermanager"

  override def createSchedulerBackend(
      sc: SparkContext,
      masterURL: String,
      scheduler: TaskScheduler): SchedulerBackend = {
    new PushBasedSchedulerBackend(sc.conf, scheduler.asInstanceOf[TaskSchedulerImpl], 1)
  }

  override def createTaskScheduler(
      sc: SparkContext,
      masterURL: String): TaskScheduler = new TaskSchedulerImpl(sc, 1, isLocal = true) {
    override def applicationAttemptId(): Option[String] = Some("1")
  }

  override def initialize(scheduler: TaskScheduler, backend: SchedulerBackend): Unit = {
    val sc = scheduler.asInstanceOf[TaskSchedulerImpl]
    sc.initialize(backend)
  }
}
