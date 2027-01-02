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

import java.io.IOException
import java.nio.ByteBuffer
import java.util.Properties
import java.util.concurrent.{ConcurrentHashMap, CountDownLatch, ExecutorService,
  LinkedBlockingQueue, ThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

import scala.collection.mutable
import scala.collection.mutable.{ArrayBuffer, HashMap}
import scala.concurrent.duration._
import scala.language.implicitConversions
import scala.language.reflectiveCalls

import org.mockito.ArgumentMatchers.{any, anyInt, anyString, eq => meq}
import org.mockito.Mockito.{atLeast, atMost, never, spy, times, verify, when}
import org.scalatest.concurrent.Eventually
import org.scalatestplus.mockito.MockitoSugar

import org.apache.spark._
import org.apache.spark.internal.config
import org.apache.spark.resource.{CpuAmount, ExecutorResourceRequests, ResourceAmountUtils, ResourceProfile, TaskResourceProfile, TaskResourceRequests}
import org.apache.spark.resource.ResourceAmountUtils.ONE_ENTIRE_RESOURCE
import org.apache.spark.resource.ResourceUtils._
import org.apache.spark.resource.TestResourceIDs._
import org.apache.spark.scheduler.cluster.CoarseGrainedSchedulerBackend
import org.apache.spark.status.api.v1.ThreadStackTrace
import org.apache.spark.storage.{StorageLevel, TaskResultBlockId}
import org.apache.spark.util.{Clock, ManualClock, ThreadUtils}
import org.apache.spark.util.io.ChunkedByteBuffer

class FakeSchedulerBackend extends SchedulerBackend {
  def start(): Unit = {}
  def stop(): Unit = {}
  def reviveOffers(): Unit = {}
  def defaultParallelism(): Int = 1
  def maxNumConcurrentTasks(rp: ResourceProfile): Int = 0

  override def getTaskThreadDump(taskId: Long, executorId: String): Option[ThreadStackTrace] = None
}

class TaskSchedulerImplSuite extends SparkFunSuite with LocalSparkContext
  with MockitoSugar with Eventually {

  var failedTaskSetException: Option[Throwable] = None
  var failedTaskSetReason: String = null
  var failedTaskSet = false

  var healthTracker: HealthTracker = null
  var taskScheduler: TaskSchedulerImpl = null
  var dagScheduler: DAGScheduler = null

  val stageToMockTaskSetExcludelist = new HashMap[Int, TaskSetExcludelist]()
  val stageToMockTaskSetManager = new HashMap[Int, TaskSetManager]()

  override def beforeEach(): Unit = {
    super.beforeEach()
    failedTaskSet = false
    failedTaskSetException = None
    failedTaskSetReason = null
    stageToMockTaskSetExcludelist.clear()
    stageToMockTaskSetManager.clear()
  }

  override def afterEach(): Unit = {
    if (taskScheduler != null) {
      taskScheduler.stop()
      taskScheduler = null
    }
    if (dagScheduler != null) {
      dagScheduler.stop()
      dagScheduler = null
    }
    super.afterEach()
  }

  def setupScheduler(confs: (String, String)*): TaskSchedulerImpl = {
    setupSchedulerWithMaster("local", confs: _*)
  }

  def setupScheduler(numCores: Int, confs: (String, String)*): TaskSchedulerImpl = {
    setupSchedulerWithMaster(s"local[$numCores]", confs: _*)
  }

  def setupSchedulerWithMaster(master: String, confs: (String, String)*): TaskSchedulerImpl = {
    val conf = new SparkConf().setMaster(master).setAppName("TaskSchedulerImplSuite")
    confs.foreach { case (k, v) => conf.set(k, v) }
    sc = new SparkContext(conf)
    taskScheduler = new TaskSchedulerImpl(sc, sc.conf.get(config.TASK_MAX_FAILURES))
    setupHelper()
  }

  def setupSchedulerWithMockTaskSetExcludelist(confs: (String, String)*): TaskSchedulerImpl = {
    healthTracker = mock[HealthTracker]
    val conf = new SparkConf().setMaster("local").setAppName("TaskSchedulerImplSuite")
    conf.set(config.EXCLUDE_ON_FAILURE_ENABLED, true)
    confs.foreach { case (k, v) => conf.set(k, v) }

    sc = new SparkContext(conf)
    taskScheduler =
      new TaskSchedulerImpl(sc, sc.conf.get(config.TASK_MAX_FAILURES)) {
        override def createTaskSetManager(taskSet: TaskSet, maxFailures: Int): TaskSetManager = {
          val tsm = super.createTaskSetManager(taskSet, maxFailures)
          // we need to create a spied tsm just so we can set the TaskSetExcludelist
          val tsmSpy = spy[TaskSetManager](tsm)
          val taskSetExcludelist = mock[TaskSetExcludelist]
          when(tsmSpy.taskSetExcludelistHelperOpt).thenReturn(Some(taskSetExcludelist))
          stageToMockTaskSetManager(taskSet.stageId) = tsmSpy
          stageToMockTaskSetExcludelist(taskSet.stageId) = taskSetExcludelist
          tsmSpy
        }
      }
    setupHelper()
    taskScheduler.healthTrackerOpt = Some(healthTracker)
    taskScheduler
  }

  def setupHelper(backend: SchedulerBackend = new FakeSchedulerBackend): TaskSchedulerImpl = {
    taskScheduler.initialize(backend)
    // Need to initialize a DAGScheduler for the taskScheduler to use for callbacks.
    dagScheduler = new DAGScheduler(sc, taskScheduler) {
      override def taskStarted(task: Task[_], taskInfo: TaskInfo): Unit = {}
      override def executorAdded(execId: String, host: String): Unit = {}
      override def taskSetFailed(
          taskSet: TaskSet,
          reason: String,
          exception: Option[Throwable]): Unit = {
        // Normally the DAGScheduler puts this in the event loop, which will eventually fail
        // dependent jobs
        failedTaskSet = true
        failedTaskSetReason = reason
        failedTaskSetException = exception
      }
    }
    taskScheduler
  }

  // Convert resources to ExecutorResourcesAmounts automatically
  implicit def toExecutorResourcesAmounts(resources: Map[String, mutable.Buffer[String]]):
      ExecutorResourcesAmounts = {
    // convert the old resources to ExecutorResourcesAmounts
    new ExecutorResourcesAmounts(resources.map { case (rName, addresses) =>
      rName -> addresses.map(address => address -> ONE_ENTIRE_RESOURCE).toMap
    })
  }

  test("SPARK-32653: Decommissioned host/executor should be considered as inactive") {
    val scheduler = setupScheduler()
    val exec0 = "exec0"
    val exec1 = "exec1"
    val exec2 = "exec2"
    val host0 = "host0"
    val host1 = "host1"
    val workerOffers = IndexedSeq(
      WorkerOffer(exec0, host0, 1),
      WorkerOffer(exec1, host0, 1),
      WorkerOffer(exec2, host1, 1))
    scheduler.resourceOffers(workerOffers)
    assert(Seq(exec0, exec1, exec2).forall(scheduler.isExecutorAlive))
    assert(Seq(host0, host1).forall(scheduler.hasExecutorsAliveOnHost))
    assert(scheduler.getExecutorsAliveOnHost(host0)
      .exists(s => s.contains(exec0) && s.contains(exec1)))
    assert(scheduler.getExecutorsAliveOnHost(host1).exists(_.contains(exec2)))

    scheduler.executorDecommission(exec1, ExecutorDecommissionInfo("test", None))
    scheduler.executorDecommission(exec2, ExecutorDecommissionInfo("test", Some(host1)))

    assert(scheduler.isExecutorAlive(exec0))
    assert(!Seq(exec1, exec2).exists(scheduler.isExecutorAlive))
    assert(scheduler.hasExecutorsAliveOnHost(host0))
    assert(!scheduler.hasExecutorsAliveOnHost(host1))
  }

  test("Scheduler does not always schedule tasks on the same workers") {
    val taskScheduler = setupScheduler()
    val numFreeCores = 1
    val workerOffers = IndexedSeq(new WorkerOffer("executor0", "host0", numFreeCores),
      new WorkerOffer("executor1", "host1", numFreeCores))
    // Repeatedly try to schedule a 1-task job, and make sure that it doesn't always
    // get scheduled on the same executor. While there is a chance this test will fail
    // because the task randomly gets placed on the first executor all 1000 times, the
    // probability of that happening is 2^-1000 (so sufficiently small to be considered
    // negligible).
    val numTrials = 1000
    val selectedExecutorIds = 1.to(numTrials).map { _ =>
      val taskSet = FakeTask.createTaskSet(1)
      taskScheduler.submitTasks(taskSet)
      val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
      assert(1 === taskDescriptions.length)
      taskDescriptions(0).executorId
    }
    val count = selectedExecutorIds.count(_ == workerOffers(0).executorId)
    assert(count > 0)
    assert(count < numTrials)
    assert(!failedTaskSet)
  }

  test("SPARK-57878: Binpack assignment concentrates tasks onto a part of executors") {
    val taskScheduler = setupScheduler(config.TASK_ASSIGNMENT_STRATEGY.key -> "binpack")
    val workerOffers = IndexedSeq(
      WorkerOffer("executor0", "host0", 5),
      WorkerOffer("executor1", "host0", 4),
      WorkerOffer("executor2", "host1", 6))
    val taskSet = FakeTask.createTaskSet(6)
    taskScheduler.submitTasks(taskSet)
    val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(taskDescriptions.length === 6)
    val perExecutor = taskDescriptions.groupBy(_.executorId).view.mapValues(_.size).toMap
    // All executors are idle at the start, so they are visited fewest-free-cores first: executor1
    // (4 cores) is packed to its capacity, and the remaining 2 tasks land on executor0 (5 cores).
    assert(perExecutor.size === 2)
    assert(perExecutor.get("executor1").contains(4))
    assert(perExecutor.get("executor0").contains(2))
    assert(!perExecutor.contains("executor2"))
  }

  test("SPARK-57878: Balance assignment spreads tasks across executors") {
    val taskScheduler = setupScheduler(config.TASK_ASSIGNMENT_STRATEGY.key -> "balance")
    val workerOffers = IndexedSeq(
      WorkerOffer("executor0", "host0", 2),
      WorkerOffer("executor1", "host0", 4),
      WorkerOffer("executor2", "host1", 4))
    val taskSet = FakeTask.createTaskSet(4)
    taskScheduler.submitTasks(taskSet)
    val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(taskDescriptions.length === 4)
    val perExecutor = taskDescriptions.groupBy(_.executorId).view.mapValues(_.size).toMap
    assert(perExecutor.size === 2)
    assert(!perExecutor.contains("executor0"))
    assert(perExecutor.get("executor1").contains(2))
    assert(perExecutor.get("executor2").contains(2))
  }

  test("SPARK-57878: Binpack assignment still honors PROCESS_LOCAL preference over packing") {
    // The strategy is prepared once per resource-offer round and reset for each locality level in
    // resourceOfferSingleTaskSet, and TaskSetManager.resourceOffer gates each launch by locality.
    // So bin-packing only reorders which offers are tried within a locality tier; it must not
    // steal a task away from the executor it prefers.
    val taskScheduler = setupScheduler(config.TASK_ASSIGNMENT_STRATEGY.key -> "binpack")
    // executor2 has the fewest free cores, so binpack would try it first if locality did not
    // constrain placement. The single task prefers executor0 (which has more cores).
    val workerOffers = IndexedSeq(
      WorkerOffer("executor0", "host0", 4),
      WorkerOffer("executor1", "host1", 3),
      WorkerOffer("executor2", "host2", 1))
    val taskSet = FakeTask.createTaskSet(1,
      Seq(ExecutorCacheTaskLocation("host0", "executor0")))
    taskScheduler.submitTasks(taskSet)
    val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(taskDescriptions.length === 1)
    // The task lands on its preferred executor, not on the most-packed one.
    assert(taskDescriptions.head.executorId === "executor0")
    // ...and it is scheduled at PROCESS_LOCAL, i.e. binpack did not force a worse locality.
    val tsm = taskScheduler.taskSetManagerForAttempt(taskSet.stageId, 0).get
    assert(tsm.taskInfos(taskDescriptions.head.taskId).taskLocality === TaskLocality.PROCESS_LOCAL)
  }

  test("SPARK-57878: Balance assignment still honors PROCESS_LOCAL preference over spreading") {
    val taskScheduler = setupScheduler(config.TASK_ASSIGNMENT_STRATEGY.key -> "balance")
    // executor0 has the most free cores, so balance would try it first if locality did not
    // constrain placement. The single task prefers executor2 (which has the fewest cores).
    val workerOffers = IndexedSeq(
      WorkerOffer("executor0", "host0", 4),
      WorkerOffer("executor1", "host1", 3),
      WorkerOffer("executor2", "host2", 1))
    val taskSet = FakeTask.createTaskSet(1,
      Seq(ExecutorCacheTaskLocation("host2", "executor2")))
    taskScheduler.submitTasks(taskSet)
    val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(taskDescriptions.length === 1)
    // The task lands on its preferred executor, not on the one with the most free cores.
    assert(taskDescriptions.head.executorId === "executor2")
    // ...and it is scheduled at PROCESS_LOCAL, i.e. balance did not force a worse locality.
    val tsm = taskScheduler.taskSetManagerForAttempt(taskSet.stageId, 0).get
    assert(tsm.taskInfos(taskDescriptions.head.taskId).taskLocality === TaskLocality.PROCESS_LOCAL)
  }

  test("SPARK-57878: Rejects an unknown assignment strategy") {
    val conf = new SparkConf()
    // checkValues on the config entry rejects unknown values at get() time.
    val error = intercept[IllegalArgumentException] {
      conf.set(config.TASK_ASSIGNMENT_STRATEGY.key, "does-not-exist")
      conf.get(config.TASK_ASSIGNMENT_STRATEGY)
    }
    assert(error.getMessage.contains(
      "'does-not-exist' in the config \"spark.scheduler.taskAssignmentStrategy\" is invalid"))
  }

  test("SPARK-57878: Binpack assignment packs multiple tasksets onto the same executor") {
    // Two tasksets are offered in a single resource-offer round. Both executors start with the same
    // free cores, so the executor-id tie-break visits executor0 first; the first taskset uses one
    // slot there, and because binpack packs greedily by fewest-free-cores, the now-fuller executor0
    // stays ahead of executor1, so the second taskset keeps filling it before spilling over.
    val taskScheduler = setupScheduler(config.TASK_ASSIGNMENT_STRATEGY.key -> "binpack")
    val workerOffers = IndexedSeq(
      WorkerOffer("executor0", "host0", 2),
      WorkerOffer("executor1", "host1", 2))
    val taskSet0 = FakeTask.createTaskSet(1, stageId = 0, stageAttemptId = 0, priority = 0,
      rpId = ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID)
    val taskSet1 = FakeTask.createTaskSet(1, stageId = 1, stageAttemptId = 0, priority = 1,
      rpId = ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID)
    taskScheduler.submitTasks(taskSet0)
    taskScheduler.submitTasks(taskSet1)
    val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(taskDescriptions.length === 2)
    // Both tasks land on executor0, leaving executor1 idle so it can be reclaimed.
    assert(taskDescriptions.forall(_.executorId === "executor0"))
  }

  test("SPARK-57878: Binpack assignment schedules a barrier taskset after enough slots free up") {
    val taskScheduler = setupScheduler(config.TASK_ASSIGNMENT_STRATEGY.key -> "binpack")
    // Not enough free slots for all 3 barrier tasks: total capacity is 2, so the barrier taskset is
    // skipped this round without launching anything. A later round with more capacity launches all.
    val tightOffers = IndexedSeq(
      new WorkerOffer("executor0", "host0", 1, Some("192.168.0.101:49625")),
      new WorkerOffer("executor1", "host1", 1, Some("192.168.0.101:49627")))
    val barrier = FakeTask.createBarrierTaskSet(3)
    taskScheduler.submitTasks(barrier)
    val firstRound = taskScheduler.resourceOffers(tightOffers).flatten
    assert(firstRound.isEmpty)

    // A later round offers enough capacity; binpack packs all 3 onto executor0.
    val roomyOffers = IndexedSeq(
      new WorkerOffer("executor0", "host0", 3, Some("192.168.0.101:49625")),
      new WorkerOffer("executor1", "host1", 3, Some("192.168.0.101:49627")))
    val secondRound = taskScheduler.resourceOffers(roomyOffers).flatten
    assert(secondRound.length === 3)
    assert(secondRound.forall(_.executorId === "executor0"))
  }

  test("SPARK-57878: Balance assignment schedules a barrier taskset spreading across executors") {
    val taskScheduler = setupScheduler(config.TASK_ASSIGNMENT_STRATEGY.key -> "balance")
    val workerOffers = IndexedSeq(
      new WorkerOffer("executor0", "host0", 2, Some("192.168.0.101:49625")),
      new WorkerOffer("executor1", "host1", 2, Some("192.168.0.101:49627")),
      new WorkerOffer("executor2", "host2", 2, Some("192.168.0.101:49629")))
    val barrier = FakeTask.createBarrierTaskSet(3)
    taskScheduler.submitTasks(barrier)
    val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(taskDescriptions.length === 3)
    // balance spreads one task onto each executor rather than packing.
    val perExecutor = taskDescriptions.groupBy(_.executorId).view.mapValues(_.size).toMap
    assert(perExecutor.size === 3)
    assert(perExecutor.values.forall(_ === 1))
  }

  test("SPARK-57878: Binpack assignment accounts for custom resources") {
    val taskCpus = 1
    val taskGpus = 1
    val executorGpus = 4
    val executorCpus = 4
    val taskScheduler = setupScheduler(numCores = executorCpus,
      config.TASK_ASSIGNMENT_STRATEGY.key -> "binpack",
      config.CPUS_PER_TASK.key -> taskCpus.toString,
      TASK_GPU_ID.amountConf -> taskGpus.toString,
      EXECUTOR_GPU_ID.amountConf -> executorGpus.toString,
      config.EXECUTOR_CORES.key -> executorCpus.toString)
    // executor0 has only 1 GPU while executor1 has 4. Both offer 4 cores, so the executor-id
    // tie-break makes binpack try executor0 first and pack all 4 tasks there, but the GPU limit
    // caps it at 1 task; the remaining 3 spill to executor1.
    val workerOffers = IndexedSeq(
      new WorkerOffer("executor0", "host0", 4, None, Map(GPU -> ArrayBuffer("0"))),
      new WorkerOffer("executor1", "host1", 4, None, Map(GPU -> ArrayBuffer("0", "1", "2", "3"))))
    val taskSet = FakeTask.createTaskSet(4)
    taskScheduler.submitTasks(taskSet)
    val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(taskDescriptions.length === 4)
    val perExecutor = taskDescriptions.groupBy(_.executorId).view.mapValues(_.size).toMap
    assert(perExecutor.get("executor0").contains(1))
    assert(perExecutor.get("executor1").contains(3))
  }

  test("Scheduler correctly accounts for multiple CPUs per task") {
    val taskCpus = 2
    val taskScheduler = setupSchedulerWithMaster(
      s"local[$taskCpus]",
      config.CPUS_PER_TASK.key -> taskCpus.toString)
    // Give zero core offers. Should not generate any tasks
    val zeroCoreWorkerOffers = IndexedSeq(new WorkerOffer("executor0", "host0", 0),
      new WorkerOffer("executor1", "host1", 0))
    val taskSet = FakeTask.createTaskSet(1)
    taskScheduler.submitTasks(taskSet)
    var taskDescriptions = taskScheduler.resourceOffers(zeroCoreWorkerOffers).flatten
    assert(0 === taskDescriptions.length)

    // No tasks should run as we only have 1 core free.
    val numFreeCores = 1
    val singleCoreWorkerOffers = IndexedSeq(new WorkerOffer("executor0", "host0", numFreeCores),
      new WorkerOffer("executor1", "host1", numFreeCores))
    taskScheduler.submitTasks(taskSet)
    taskDescriptions = taskScheduler.resourceOffers(singleCoreWorkerOffers).flatten
    assert(0 === taskDescriptions.length)

    // Now change the offers to have 2 cores in one executor and verify if it
    // is chosen.
    val multiCoreWorkerOffers = IndexedSeq(new WorkerOffer("executor0", "host0", taskCpus),
      new WorkerOffer("executor1", "host1", numFreeCores))
    taskScheduler.submitTasks(taskSet)
    taskDescriptions = taskScheduler.resourceOffers(multiCoreWorkerOffers).flatten
    assert(1 === taskDescriptions.length)
    assert("executor0" === taskDescriptions(0).executorId)
    assert(!failedTaskSet)
  }

  test("SPARK-58192: Scheduler correctly accounts for fractional CPUs per task") {
    // With spark.task.cpus = 0.5, a single core can run 2 tasks concurrently.
    val taskScheduler = setupSchedulerWithMaster(
      "local[1]",
      config.CPUS_PER_TASK.key -> "0.5")
    val singleCoreOffers =
      IndexedSeq(WorkerOffer("executor0", "host0", 1))
    taskScheduler.submitTasks(FakeTask.createTaskSet(5))
    val taskDescriptions = taskScheduler.resourceOffers(singleCoreOffers).flatten
    assert(2 === taskDescriptions.length)
    assert(taskDescriptions.forall(_.executorId == "executor0"))
    assert(taskDescriptions.forall(td => td.cpus.toDouble == 0.5))
    assert(!failedTaskSet)
  }

  test("SPARK-58192: fractional CPUs (0.2) schedule the expected number of tasks") {
    // 1.0 / 0.2 would floor to 4 with naive Double arithmetic; BigDecimal computes it exactly
    // as 5, so all 5 task slots on a single core are used.
    val taskScheduler = setupSchedulerWithMaster(
      "local[1]",
      config.CPUS_PER_TASK.key -> "0.2")
    val singleCoreOffers =
      IndexedSeq(WorkerOffer("executor0", "host0", 1))
    taskScheduler.submitTasks(FakeTask.createTaskSet(10))
    val taskDescriptions = taskScheduler.resourceOffers(singleCoreOffers).flatten
    assert(5 === taskDescriptions.length)
    assert(!failedTaskSet)
  }

  test("SPARK-58192: fractional CPUs above 1 (1.5) schedule the expected number of tasks") {
    val taskScheduler = setupSchedulerWithMaster(
      "local[2]",
      config.CPUS_PER_TASK.key -> "1.5")
    val offers = IndexedSeq(WorkerOffer("executor0", "host0", 4))
    taskScheduler.submitTasks(FakeTask.createTaskSet(5))
    val taskDescriptions = taskScheduler.resourceOffers(offers).flatten
    // floor(4 / 1.5) == 2 tasks fit on a 4-core executor
    assert(2 === taskDescriptions.length)
    assert(taskDescriptions.forall(td => td.cpus.toDouble == 1.5))
    assert(!failedTaskSet)
  }

  test("SPARK-58192: calculateAvailableSlots saturates instead of overflowing Int") {
    val taskScheduler = setupSchedulerWithMaster(
      "local[1]",
      config.CPUS_PER_TASK.key -> "0.000000001")
    // Each 4-core executor contributes floor(4 / 1e-9) clamped to Int.MaxValue; the sum over
    // two executors must saturate at Int.MaxValue instead of wrapping negative.
    val rpId = ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID
    val fourCores = CpuAmount.normalize(BigDecimal(4))
    val slots = TaskSchedulerImpl.calculateAvailableSlots(taskScheduler, sc.conf,
      rpId, Array(rpId, rpId), Array(fourCores, fourCores),
      Array(Map.empty[String, Int], Map.empty[String, Int]))
    assert(slots === Int.MaxValue)
  }

  private def setupTaskSchedulerForLocalityTests(
      clock: ManualClock,
      conf: SparkConf = new SparkConf()): TaskSchedulerImpl = {
    conf.set(config.TASK_ASSIGNMENT_STRATEGY, "none")
    sc = new SparkContext("local", "TaskSchedulerImplSuite", conf)
    val taskScheduler = new TaskSchedulerImpl(sc,
      sc.conf.get(config.TASK_MAX_FAILURES),
      clock = clock) {
      override def createTaskSetManager(taskSet: TaskSet, maxTaskFailures: Int): TaskSetManager = {
        new TaskSetManager(this, taskSet, maxTaskFailures, healthTrackerOpt, clock)
      }
    }
    // Need to initialize a DAGScheduler for the taskScheduler to use for callbacks.
    new DAGScheduler(sc, taskScheduler) {
      override def taskStarted(task: Task[_], taskInfo: TaskInfo): Unit = {}

      override def executorAdded(execId: String, host: String): Unit = {}
    }
    taskScheduler.initialize(new FakeSchedulerBackend)
    val taskSet = FakeTask.createTaskSet(8, 1, 1,
      Seq(TaskLocation("host1", "exec1")),
      Seq(TaskLocation("host1", "exec1")),
      Seq(TaskLocation("host1", "exec1")),
      Seq(TaskLocation("host1", "exec1")),
      Seq(TaskLocation("host1", "exec1")),
      Seq(TaskLocation("host1", "exec1")),
      Seq(TaskLocation("host1", "exec1")),
      Seq(TaskLocation("host1", "exec1"))
    )

    // Offer resources first so that when the taskset is submitted it can initialize
    // with proper locality level. Otherwise, ANY would be the only locality level.
    // See TaskSetManager.computeValidLocalityLevels()
    // This begins the task set as PROCESS_LOCAL locality level
    taskScheduler.resourceOffers(IndexedSeq(WorkerOffer("exec1", "host1", 1)))
    taskScheduler.submitTasks(taskSet)
    taskScheduler
  }

  test("SPARK-18886 - partial offers (isAllFreeResources = false) reset timer before " +
    "any resources have been rejected") {
    val clock = new ManualClock()
    // All tasks created here are local to exec1, host1.
    // Locality level starts at PROCESS_LOCAL.
    val taskScheduler = setupTaskSchedulerForLocalityTests(clock)
    // Locality levels increase at 3000 ms.
    val advanceAmount = 3000

    // Advancing clock increases locality level to NODE_LOCAL.
    clock.advance(advanceAmount)

    // If there hasn't yet been any full resource offers,
    // partial resource (isAllFreeResources = false) offers reset delay scheduling
    // if this and previous offers were accepted.
    // This line resets the timer and locality level is reset to PROCESS_LOCAL.
    assert(taskScheduler
      .resourceOffers(
        IndexedSeq(WorkerOffer("exec1", "host1", 1)),
        isAllFreeResources = false)
      .flatten.length === 1)

    // This NODE_LOCAL task should not be accepted.
    assert(taskScheduler
      .resourceOffers(
        IndexedSeq(WorkerOffer("exec2", "host1", 1)),
        isAllFreeResources = false)
      .flatten.isEmpty)
  }

  test("SPARK-18886 - delay scheduling timer is reset when it accepts all resources offered when " +
    "isAllFreeResources = true") {
    val clock = new ManualClock()
    // All tasks created here are local to exec1, host1.
    // Locality level starts at PROCESS_LOCAL.
    val taskScheduler = setupTaskSchedulerForLocalityTests(clock)
    // Locality levels increase at 3000 ms.
    val advanceAmount = 3000

    // Advancing clock increases locality level to NODE_LOCAL.
    clock.advance(advanceAmount)

    // If there are no rejects on an all resource offer, delay scheduling is reset.
    // This line resets the timer and locality level is reset to PROCESS_LOCAL.
    assert(taskScheduler
      .resourceOffers(
        IndexedSeq(WorkerOffer("exec1", "host1", 1)),
        isAllFreeResources = true)
      .flatten.length === 1)

    // This NODE_LOCAL task should not be accepted.
    assert(taskScheduler
      .resourceOffers(
        IndexedSeq(WorkerOffer("exec2", "host1", 1)),
        isAllFreeResources = false)
      .flatten.isEmpty)
  }

  test("SPARK-18886 - task set with no locality requirements should not starve one with them") {
    val clock = new ManualClock()
    // All tasks created here are local to exec1, host1.
    // Locality level starts at PROCESS_LOCAL.
    val taskScheduler = setupTaskSchedulerForLocalityTests(clock)
    // Locality levels increase at 3000 ms.
    val advanceAmount = 2000

    val taskSet2 = FakeTask.createTaskSet(8, 2, 0)
    taskScheduler.submitTasks(taskSet2)

    // Stage 2 takes resource since it has no locality requirements
    assert(taskScheduler
      .resourceOffers(
        IndexedSeq(WorkerOffer("exec2", "host1", 1)),
        isAllFreeResources = false)
      .flatten
      .headOption
      .map(_.name)
      .getOrElse("")
      .contains("stage 2.0"))

    // Clock advances to 2s. No locality changes yet.
    clock.advance(advanceAmount)

    // Stage 2 takes resource since it has no locality requirements
    assert(taskScheduler
      .resourceOffers(
        IndexedSeq(WorkerOffer("exec2", "host1", 1)),
        isAllFreeResources = false)
      .flatten
      .headOption
      .map(_.name)
      .getOrElse("")
      .contains("stage 2.0"))

    // Simulates:
    // 1. stage 2 has taken all resource offers through single resource offers
    // 2. stage 1 is offered 0 cpus on allResourceOffer.
    // This should not reset timer.
    assert(taskScheduler
      .resourceOffers(
        IndexedSeq(WorkerOffer("exec2", "host1", 0)),
        isAllFreeResources = true)
      .flatten.length === 0)

    // This should move stage 1 to NODE_LOCAL.
    clock.advance(advanceAmount)

    // Stage 1 should now accept NODE_LOCAL resource.
    assert(taskScheduler
      .resourceOffers(
        IndexedSeq(WorkerOffer("exec2", "host1", 1)),
        isAllFreeResources = false)
      .flatten
      .headOption
      .map(_.name)
      .getOrElse("")
      .contains("stage 1.1"))
  }

  test("SPARK-18886 - partial resource offers (isAllFreeResources = false) reset " +
    "time if last full resource offer (isAllResources = true) was accepted as well as any " +
    "following partial resource offers") {
    val clock = new ManualClock()
    // All tasks created here are local to exec1, host1.
    // Locality level starts at PROCESS_LOCAL.
    val taskScheduler = setupTaskSchedulerForLocalityTests(clock)
    // Locality levels increase at 3000 ms.
    val advanceAmount = 3000

    // PROCESS_LOCAL full resource offer is not rejected due to locality.
    // It has 0 available cores, so no task is launched.
    // Timer is reset and locality level remains at PROCESS_LOCAL.
    assert(taskScheduler
      .resourceOffers(
        IndexedSeq(WorkerOffer("exec1", "host1", 0)),
        isAllFreeResources = true)
      .flatten.length === 0)

    // Advancing clock increases locality level to NODE_LOCAL.
    clock.advance(advanceAmount)

    // PROCESS_LOCAL partial resource is accepted.
    // Since all offers have been accepted since the last full resource offer
    // (this one and the previous one), delay scheduling is reset.
    // This line resets the timer and locality level is reset to PROCESS_LOCAL.
    assert(taskScheduler
      .resourceOffers(
        IndexedSeq(WorkerOffer("exec1", "host1", 1)),
        isAllFreeResources = false)
      .flatten.length === 1)

    // Advancing clock increases locality level to NODE_LOCAL
    clock.advance(advanceAmount)

    // PROCESS_LOCAL partial resource is accepted
    // Since all offers have been accepted since the last full resource offer
    // (one previous full offer, one previous partial offer, and this partial offer),
    // delay scheduling is reset.
    // This line resets the timer and locality level is reset to PROCESS_LOCAL.
    assert(taskScheduler
      .resourceOffers(
        IndexedSeq(WorkerOffer("exec1", "host1", 1)),
        isAllFreeResources = false)
      .flatten.length === 1)

    // This NODE_LOCAL task should not be accepted.
    assert(taskScheduler
      .resourceOffers(
        IndexedSeq(WorkerOffer("exec2", "host1", 1)),
        isAllFreeResources = false)
      .flatten.isEmpty)
  }

  // This tests two cases
  // 1. partial resource offer doesn't reset timer after full resource offer had rejected resources
  // 2. partial resource offer doesn't reset timer after partial resource offer
  //    had rejected resources
  test("SPARK-18886 - partial resource offers (isAllFreeResources = false) do not reset " +
    "time if any offer was rejected since last full offer was fully accepted") {
    val clock = new ManualClock()
    // All tasks created here are local to exec1, host1.
    // Locality level starts at PROCESS_LOCAL.
    val taskScheduler = setupTaskSchedulerForLocalityTests(clock)
    // Locality levels increase at 3000 ms.
    val advanceAmount = 3000

    // case 1 from test description above.
    // NODE_LOCAL full resource offer is rejected, so delay scheduling is not reset.
    assert(taskScheduler
      .resourceOffers(
        IndexedSeq(WorkerOffer("exec2", "host1", 1)),
        isAllFreeResources = true)
      .flatten.isEmpty)

    // Advancing clock increases locality level to NODE_LOCAL
    clock.advance(advanceAmount)

    // PROCESS_LOCAL partial resource is accepted,
    // but because preceding full resource offer was rejected, delay scheduling is not reset.
    // Locality level remains at NODE_LOCAL.
    assert(taskScheduler
      .resourceOffers(
        IndexedSeq(WorkerOffer("exec1", "host1", 1)),
        isAllFreeResources = false)
      .flatten.length === 1)

    // Even though we launched a local task above, we still utilize non-local exec2.
    // This is the behavior change to fix SPARK-18886.
    // Locality level remains NODE_LOCAL after this clock advance.
    assert(taskScheduler
      .resourceOffers(
        IndexedSeq(WorkerOffer("exec2", "host1", 1)),
        isAllFreeResources = false)
      .flatten.length === 1)


    // case 2 from test description above.
    // PROCESS_LOCAL full resource offer is accepted, resetting delay scheduling.
    // This line resets the timer and locality level is reset to PROCESS_LOCAL.
    assert(taskScheduler
      .resourceOffers(
        IndexedSeq(WorkerOffer("exec1", "host1", 1)),
        isAllFreeResources = true)
      .flatten.length === 1)

    // Partial resource offer: NODE_LOCAL exec 2 is rejected, PROCESS_LOCAL exec1 is accepted.
    // Since there were rejects, delay scheduling is not reset, and follow up partial offers
    // will not reset delay scheduling, even if they are accepted.
    assert(taskScheduler
      .resourceOffers(
        IndexedSeq(WorkerOffer("exec2", "host1", 1), WorkerOffer("exec1", "host1", 1)),
        isAllFreeResources = false)
      .flatten.size === 1)

    // Advancing clock increases locality level to NODE_LOCAL
    clock.advance(advanceAmount)

    // PROCESS_LOCAL partial resource is accepted, but does not reset delay scheduling
    // as described above.
    // Locality level remains at NODE_LOCAL.
    assert(taskScheduler
      .resourceOffers(
        IndexedSeq(WorkerOffer("exec1", "host1", 1)),
        isAllFreeResources = false)
      .flatten.length === 1)

    // NODE_LOCAL partial resource offer is accepted,
    // verifying locality level was not reset to PROCESS_LOCAL by above offer.
    assert(taskScheduler
      .resourceOffers(
        IndexedSeq(WorkerOffer("exec2", "host1", 1)),
        isAllFreeResources = false)
      .flatten.length === 1)
  }

  test("Scheduler does not crash when tasks are not serializable") {
    val taskCpus = 2
    val taskScheduler = setupSchedulerWithMaster(
      s"local[$taskCpus]",
      config.CPUS_PER_TASK.key -> taskCpus.toString)
    val numFreeCores = 1
    val taskSet = new TaskSet(
      Array(new NotSerializableFakeTask(1, 0), new NotSerializableFakeTask(0, 1)),
      0, 0, 0, null, ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID, None)
    val multiCoreWorkerOffers = IndexedSeq(new WorkerOffer("executor0", "host0", taskCpus),
      new WorkerOffer("executor1", "host1", numFreeCores))
    taskScheduler.submitTasks(taskSet)
    var taskDescriptions = taskScheduler.resourceOffers(multiCoreWorkerOffers).flatten
    assert(0 === taskDescriptions.length)
    assert(failedTaskSet)
    assert(failedTaskSetReason.contains("Failed to serialize task"))

    // Now check that we can still submit tasks
    // Even if one of the task sets has not-serializable tasks, the other task set should
    // still be processed without error
    taskScheduler.submitTasks(FakeTask.createTaskSet(1))
    val taskSet2 = new TaskSet(
      Array(new NotSerializableFakeTask(1, 0), new NotSerializableFakeTask(0, 1)),
      1, 0, 0, null, ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID, None)
    taskScheduler.submitTasks(taskSet2)
    taskDescriptions = taskScheduler.resourceOffers(multiCoreWorkerOffers).flatten
    assert(taskDescriptions.map(_.executorId) === Seq("executor0"))
  }

  test("concurrent attempts for the same stage only have one active taskset") {
    val taskScheduler = setupScheduler()
    def isTasksetZombie(taskset: TaskSet): Boolean = {
      taskScheduler.taskSetManagerForAttempt(taskset.stageId, taskset.stageAttemptId).get.isZombie
    }

    val attempt1 = FakeTask.createTaskSet(1, stageId = 0, stageAttemptId = 0)
    taskScheduler.submitTasks(attempt1)
    // The first submitted taskset is active
    assert(!isTasksetZombie(attempt1))

    val attempt2 = FakeTask.createTaskSet(1, stageId = 0, stageAttemptId = 1)
    taskScheduler.submitTasks(attempt2)
    // The first submitted taskset is zombie now
    assert(isTasksetZombie(attempt1))
    // The newly submitted taskset is active
    assert(!isTasksetZombie(attempt2))

    val attempt3 = FakeTask.createTaskSet(1, stageId = 0, stageAttemptId = 2)
    taskScheduler.submitTasks(attempt3)
    // The first submitted taskset remains zombie
    assert(isTasksetZombie(attempt1))
    // The second submitted taskset is zombie now
    assert(isTasksetZombie(attempt2))
    // The newly submitted taskset is active
    assert(!isTasksetZombie(attempt3))
  }

  test("don't schedule more tasks after a taskset is zombie") {
    val taskScheduler = setupScheduler()

    val numFreeCores = 1
    val workerOffers = IndexedSeq(new WorkerOffer("executor0", "host0", numFreeCores))
    val attempt1 = FakeTask.createTaskSet(10, stageId = 0, stageAttemptId = 0)

    // submit attempt 1, offer some resources, some tasks get scheduled
    taskScheduler.submitTasks(attempt1)
    val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(1 === taskDescriptions.length)

    // now mark attempt 1 as a zombie
    taskScheduler.taskSetManagerForAttempt(attempt1.stageId, attempt1.stageAttemptId)
      .get.isZombie = true

    // don't schedule anything on another resource offer
    val taskDescriptions2 = taskScheduler.resourceOffers(workerOffers).flatten
    assert(0 === taskDescriptions2.length)

    // if we schedule another attempt for the same stage, it should get scheduled
    val attempt2 = FakeTask.createTaskSet(10, stageId = 0, stageAttemptId = 1)

    // submit attempt 2, offer some resources, some tasks get scheduled
    taskScheduler.submitTasks(attempt2)
    val taskDescriptions3 = taskScheduler.resourceOffers(workerOffers).flatten
    assert(1 === taskDescriptions3.length)
    val mgr = Option(taskScheduler.taskIdToTaskSetManager.get(taskDescriptions3(0).taskId)).get
    assert(mgr.taskSet.stageAttemptId === 1)
    assert(!failedTaskSet)
  }

  test("if a zombie attempt finishes, continue scheduling tasks for non-zombie attempts") {
    val taskScheduler = setupScheduler()

    val numFreeCores = 10
    val workerOffers = IndexedSeq(new WorkerOffer("executor0", "host0", numFreeCores))
    val attempt1 = FakeTask.createTaskSet(10, stageId = 0, stageAttemptId = 0)

    // submit attempt 1, offer some resources, some tasks get scheduled
    taskScheduler.submitTasks(attempt1)
    val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(10 === taskDescriptions.length)

    // now mark attempt 1 as a zombie
    val mgr1 = taskScheduler.taskSetManagerForAttempt(attempt1.stageId, attempt1.stageAttemptId).get
    mgr1.isZombie = true

    // don't schedule anything on another resource offer
    val taskDescriptions2 = taskScheduler.resourceOffers(workerOffers).flatten
    assert(0 === taskDescriptions2.length)

    // submit attempt 2
    val attempt2 = FakeTask.createTaskSet(10, stageId = 0, stageAttemptId = 1)
    taskScheduler.submitTasks(attempt2)

    // attempt 1 finished (this can happen even if it was marked zombie earlier -- all tasks were
    // already submitted, and then they finish)
    taskScheduler.taskSetFinished(mgr1)

    // now with another resource offer, we should still schedule all the tasks in attempt2
    val taskDescriptions3 = taskScheduler.resourceOffers(workerOffers).flatten
    assert(10 === taskDescriptions3.length)

    taskDescriptions3.foreach { task =>
      val mgr = Option(taskScheduler.taskIdToTaskSetManager.get(task.taskId)).get
      assert(mgr.taskSet.stageAttemptId === 1)
    }
    assert(!failedTaskSet)
  }

  test("tasks are not re-scheduled while executor loss reason is pending") {
    val taskScheduler = setupScheduler()

    val e0Offers = IndexedSeq(new WorkerOffer("executor0", "host0", 1))
    val e1Offers = IndexedSeq(new WorkerOffer("executor1", "host0", 1))
    val attempt1 = FakeTask.createTaskSet(1)

    // submit attempt 1, offer resources, task gets scheduled
    taskScheduler.submitTasks(attempt1)
    val taskDescriptions = taskScheduler.resourceOffers(e0Offers).flatten
    assert(1 === taskDescriptions.length)

    // mark executor0 as dead but pending fail reason
    taskScheduler.executorLost("executor0", LossReasonPending)

    // offer some more resources on a different executor, nothing should change
    val taskDescriptions2 = taskScheduler.resourceOffers(e1Offers).flatten
    assert(0 === taskDescriptions2.length)

    // provide the actual loss reason for executor0
    taskScheduler.executorLost("executor0", ExecutorProcessLost("oops"))

    // executor0's tasks should have failed now that the loss reason is known, so offering more
    // resources should make them be scheduled on the new executor.
    val taskDescriptions3 = taskScheduler.resourceOffers(e1Offers).flatten
    assert(1 === taskDescriptions3.length)
    assert("executor1" === taskDescriptions3(0).executorId)
    assert(!failedTaskSet)
  }

  test("scheduled tasks obey task and stage excludelist") {
    taskScheduler = setupSchedulerWithMockTaskSetExcludelist()
    (0 to 2).foreach {stageId =>
      val taskSet = FakeTask.createTaskSet(numTasks = 2, stageId = stageId, stageAttemptId = 0)
      taskScheduler.submitTasks(taskSet)
    }

    // Setup our mock excludelist:
    // * stage 0 is excluded on node "host1"
    // * stage 1 is excluded on executor "executor3"
    // * stage 0, partition 0 is excluded on executor 0
    // (mocked methods default to returning false, ie. no excluding)
    when(stageToMockTaskSetExcludelist(0).isNodeExcludedForTaskSet("host1")).thenReturn(true)
    when(stageToMockTaskSetExcludelist(1).isExecutorExcludedForTaskSet("executor3"))
      .thenReturn(true)
    when(stageToMockTaskSetExcludelist(0).isExecutorExcludedForTask("executor0", 0))
      .thenReturn(true)

    val offers = IndexedSeq(
      new WorkerOffer("executor0", "host0", 1),
      new WorkerOffer("executor1", "host1", 1),
      new WorkerOffer("executor2", "host1", 1),
      new WorkerOffer("executor3", "host2", 10)
    )
    val firstTaskAttempts = taskScheduler.resourceOffers(offers).flatten
    // We should schedule all tasks.
    assert(firstTaskAttempts.size === 6)
    // Whenever we schedule a task, we must consult the node and executor excludelist.  (The test
    // doesn't check exactly what checks are made because the offers get shuffled.)
    (0 to 2).foreach { stageId =>
      verify(stageToMockTaskSetExcludelist(stageId), atLeast(1))
        .isNodeExcludedForTaskSet(anyString())
      verify(stageToMockTaskSetExcludelist(stageId), atLeast(1))
        .isExecutorExcludedForTaskSet(anyString())
    }

    def tasksForStage(stageId: Int): Seq[TaskDescription] = {
      firstTaskAttempts.filter{_.name.contains(s"stage $stageId")}
    }
    tasksForStage(0).foreach { task =>
      // executors 1 & 2 excluded for node
      // executor 0 excluded just for partition 0
      if (task.index == 0) {
        assert(task.executorId === "executor3")
      } else {
        assert(Set("executor0", "executor3").contains(task.executorId))
      }
    }
    tasksForStage(1).foreach { task =>
      // executor 3 excluded
      assert("executor3" != task.executorId)
    }
    // no restrictions on stage 2

    // Finally, just make sure that we can still complete tasks as usual with exclusion
    // in effect.  Finish each of the tasksets -- taskset 0 & 1 complete successfully, taskset 2
    // fails.
    (0 to 2).foreach { stageId =>
      val tasks = tasksForStage(stageId)
      val tsm = taskScheduler.taskSetManagerForAttempt(stageId, 0).get
      val valueSer = SparkEnv.get.serializer.newInstance()
      if (stageId == 2) {
        // Just need to make one task fail 4 times.
        var task = tasks(0)
        val taskIndex = task.index
        (0 until 4).foreach { attempt =>
          assert(task.attemptNumber === attempt)
          failTask(task.taskId, TaskState.FAILED, TaskResultLost, tsm)
          val nextAttempts =
            taskScheduler.resourceOffers(IndexedSeq(WorkerOffer("executor4", "host4", 1))).flatten
          if (attempt < 3) {
            assert(nextAttempts.size === 1)
            task = nextAttempts(0)
            assert(task.index === taskIndex)
          } else {
            assert(nextAttempts.size === 0)
          }
        }
        // End the other task of the taskset, doesn't matter whether it succeeds or fails.
        val otherTask = tasks(1)
        val result = new DirectTaskResult[Int](valueSer.serialize(otherTask.taskId), Seq(),
          Array[Long]())
        tsm.handleSuccessfulTask(otherTask.taskId, result)
      } else {
        tasks.foreach { task =>
          val result = new DirectTaskResult[Int](valueSer.serialize(task.taskId), Seq(),
            Array[Long]())
          tsm.handleSuccessfulTask(task.taskId, result)
        }
      }
      assert(tsm.isZombie)
    }

    // the tasksSets complete, so the tracker should be notified of the successful ones
    verify(healthTracker, times(1)).updateExcludedForSuccessfulTaskSet(
      stageId = 0,
      stageAttemptId = 0,
      failuresByExec = stageToMockTaskSetExcludelist(0).execToFailures)
    verify(healthTracker, times(1)).updateExcludedForSuccessfulTaskSet(
      stageId = 1,
      stageAttemptId = 0,
      failuresByExec = stageToMockTaskSetExcludelist(1).execToFailures)
    // but we shouldn't update for the failed taskset
    verify(healthTracker, never).updateExcludedForSuccessfulTaskSet(
      stageId = meq(2),
      stageAttemptId = anyInt(),
      failuresByExec = any())
  }

  test("scheduled tasks obey node and executor excludelists") {
    taskScheduler = setupSchedulerWithMockTaskSetExcludelist()
    (0 to 2).foreach { stageId =>
      val taskSet = FakeTask.createTaskSet(numTasks = 2, stageId = stageId, stageAttemptId = 0)
      taskScheduler.submitTasks(taskSet)
    }

    val offers = IndexedSeq(
      new WorkerOffer("executor0", "host0", 1),
      new WorkerOffer("executor1", "host1", 1),
      new WorkerOffer("executor2", "host1", 1),
      new WorkerOffer("executor3", "host2", 10),
      new WorkerOffer("executor4", "host3", 1)
    )

    // setup our mock excludelist:
    // host1, executor0 & executor3 are completely excluded
    // This covers everything *except* one core on executor4 / host3, so that everything is still
    // schedulable.
    when(healthTracker.isNodeExcluded("host1")).thenReturn(true)
    when(healthTracker.isExecutorExcluded("executor0")).thenReturn(true)
    when(healthTracker.isExecutorExcluded("executor3")).thenReturn(true)

    val stageToTsm = (0 to 2).map { stageId =>
      val tsm = taskScheduler.taskSetManagerForAttempt(stageId, 0).get
      stageId -> tsm
    }.toMap

    val firstTaskAttempts = taskScheduler.resourceOffers(offers).flatten
    firstTaskAttempts.foreach { task => logInfo(s"scheduled $task on ${task.executorId}") }
    assert(firstTaskAttempts.size === 1)
    assert(firstTaskAttempts.head.executorId === "executor4")
    ('0' until '2').foreach { hostNum =>
      verify(healthTracker, atLeast(1)).isNodeExcluded("host" + hostNum)
    }
  }

  test("abort stage when all executors are excluded and we cannot acquire new executor") {
    taskScheduler = setupSchedulerWithMockTaskSetExcludelist()
    val taskSet = FakeTask.createTaskSet(numTasks = 10)
    taskScheduler.submitTasks(taskSet)
    val tsm = stageToMockTaskSetManager(0)

    // first just submit some offers so the scheduler knows about all the executors
    taskScheduler.resourceOffers(IndexedSeq(
      WorkerOffer("executor0", "host0", 2),
      WorkerOffer("executor1", "host0", 2),
      WorkerOffer("executor2", "host0", 2),
      WorkerOffer("executor3", "host1", 2)
    ))

    // now say our health tracker updates to exclude a bunch of resources, but *not* everything
    when(healthTracker.isNodeExcluded("host1")).thenReturn(true)
    when(healthTracker.isExecutorExcluded("executor0")).thenReturn(true)

    // make an offer on the excluded resources.  We won't schedule anything, but also won't
    // abort yet, since we know of other resources that work
    assert(taskScheduler.resourceOffers(IndexedSeq(
      WorkerOffer("executor0", "host0", 2),
      WorkerOffer("executor3", "host1", 2)
    )).flatten.size === 0)
    assert(!tsm.isZombie)

    // now update the health tracker so that everything really is excluded
    when(healthTracker.isExecutorExcluded("executor1")).thenReturn(true)
    when(healthTracker.isExecutorExcluded("executor2")).thenReturn(true)
    assert(taskScheduler.resourceOffers(IndexedSeq(
      WorkerOffer("executor0", "host0", 2),
      WorkerOffer("executor3", "host1", 2)
    )).flatten.size === 0)
    assert(tsm.isZombie)
    verify(tsm).abort(anyString(), any())
  }

  test("SPARK-22148 abort timer should kick in when task is completely excluded & no new " +
      "executor can be acquired") {
    // set the abort timer to fail immediately
    taskScheduler = setupSchedulerWithMockTaskSetExcludelist(
      config.UNSCHEDULABLE_TASKSET_TIMEOUT.key -> "0")

    // We have only 1 task remaining with 1 executor
    val taskSet = FakeTask.createTaskSet(numTasks = 1)
    taskScheduler.submitTasks(taskSet)
    val tsm = stageToMockTaskSetManager(0)

    // submit an offer with one executor
    val firstTaskAttempts = taskScheduler.resourceOffers(IndexedSeq(
      WorkerOffer("executor0", "host0", 1)
    )).flatten

    // Fail the running task
    val failedTask = firstTaskAttempts.find(_.executorId == "executor0").get
    failTask(failedTask.taskId, TaskState.FAILED, UnknownReason, tsm)
    when(tsm.taskSetExcludelistHelperOpt.get.isExecutorExcludedForTask(
      "executor0", failedTask.index)).thenReturn(true)

    // make an offer on the excluded executor.  We won't schedule anything, and set the abort
    // timer to kick in immediately
    assert(taskScheduler.resourceOffers(IndexedSeq(
      WorkerOffer("executor0", "host0", 1)
    )).flatten.size === 0)
    // Wait for the abort timer to kick in. Even though we configure the timeout to be 0, there is a
    // slight delay as the abort timer is launched in a separate thread.
    eventually(timeout(500.milliseconds)) {
      assert(tsm.isZombie)
    }
  }

  test("SPARK-22148 try to acquire a new executor when task is unschedulable with 1 executor") {
    taskScheduler = setupSchedulerWithMockTaskSetExcludelist(
      config.UNSCHEDULABLE_TASKSET_TIMEOUT.key -> "10")

    // We have only 1 task remaining with 1 executor
    val taskSet = FakeTask.createTaskSet(numTasks = 1)
    taskScheduler.submitTasks(taskSet)
    val tsm = stageToMockTaskSetManager(0)

    // submit an offer with one executor
    val firstTaskAttempts = taskScheduler.resourceOffers(IndexedSeq(
      WorkerOffer("executor0", "host0", 1)
    )).flatten

    // Fail the running task
    val failedTask = firstTaskAttempts.head
    failTask(failedTask.taskId, TaskState.FAILED, UnknownReason, tsm)
    when(tsm.taskSetExcludelistHelperOpt.get.isExecutorExcludedForTask(
      "executor0", failedTask.index)).thenReturn(true)

    // make an offer on the excluded executor.  We won't schedule anything, and set the abort
    // timer to expire if no new executors could be acquired. We kill the existing idle excluded
    // executor and try to acquire a new one.
    assert(taskScheduler.resourceOffers(IndexedSeq(
      WorkerOffer("executor0", "host0", 1)
    )).flatten.size === 0)
    assert(taskScheduler.unschedulableTaskSetToExpiryTime.contains(tsm))
    assert(!tsm.isZombie)

    // Offer a new executor which should be accepted
    assert(taskScheduler.resourceOffers(IndexedSeq(
      WorkerOffer("executor1", "host0", 1)
    )).flatten.size === 1)
    assert(taskScheduler.unschedulableTaskSetToExpiryTime.isEmpty)
    assert(!tsm.isZombie)
  }

  // This is to test a scenario where we have two taskSets completely excluded and on acquiring
  // a new executor we don't want the abort timer for the second taskSet to expire and abort the job
  test("SPARK-22148 abort timer should clear unschedulableTaskSetToExpiryTime for all TaskSets") {
    taskScheduler = setupSchedulerWithMockTaskSetExcludelist()

    // We have 2 taskSets with 1 task remaining in each with 1 executor completely excluded
    val taskSet1 = FakeTask.createTaskSet(numTasks = 1, stageId = 0, stageAttemptId = 0)
    taskScheduler.submitTasks(taskSet1)
    val taskSet2 = FakeTask.createTaskSet(numTasks = 1, stageId = 1, stageAttemptId = 0)
    taskScheduler.submitTasks(taskSet2)
    val tsm = stageToMockTaskSetManager(0)

    // submit an offer with one executor
    val firstTaskAttempts = taskScheduler.resourceOffers(IndexedSeq(
      WorkerOffer("executor0", "host0", 1)
    )).flatten

    assert(taskScheduler.unschedulableTaskSetToExpiryTime.isEmpty)

    // Fail the running task
    val failedTask = firstTaskAttempts.head
    failTask(failedTask.taskId, TaskState.FAILED, UnknownReason, tsm)
    when(tsm.taskSetExcludelistHelperOpt.get.isExecutorExcludedForTask(
      "executor0", failedTask.index)).thenReturn(true)

    // make an offer. We will schedule the task from the second taskSet. Since a task was scheduled
    // we do not kick off the abort timer for taskSet1
    val secondTaskAttempts = taskScheduler.resourceOffers(IndexedSeq(
      WorkerOffer("executor0", "host0", 1)
    )).flatten

    assert(taskScheduler.unschedulableTaskSetToExpiryTime.isEmpty)

    val tsm2 = stageToMockTaskSetManager(1)
    val failedTask2 = secondTaskAttempts.head
    failTask(failedTask2.taskId, TaskState.FAILED, UnknownReason, tsm2)
    when(tsm2.taskSetExcludelistHelperOpt.get.isExecutorExcludedForTask(
      "executor0", failedTask2.index)).thenReturn(true)

    // make an offer on the excluded executor.  We won't schedule anything, and set the abort
    // timer for taskSet1 and taskSet2
    assert(taskScheduler.resourceOffers(IndexedSeq(
      WorkerOffer("executor0", "host0", 1)
    )).flatten.size === 0)
    assert(taskScheduler.unschedulableTaskSetToExpiryTime.contains(tsm))
    assert(taskScheduler.unschedulableTaskSetToExpiryTime.contains(tsm2))
    assert(taskScheduler.unschedulableTaskSetToExpiryTime.size == 2)

    // Offer a new executor which should be accepted
    assert(taskScheduler.resourceOffers(IndexedSeq(
      WorkerOffer("executor1", "host1", 1)
    )).flatten.size === 1)

    // Check if all the taskSets are cleared
    assert(taskScheduler.unschedulableTaskSetToExpiryTime.isEmpty)

    assert(!tsm.isZombie)
  }

  // this test is to check that we don't abort a taskSet which is not being scheduled on other
  // executors as it is waiting on locality timeout and not being aborted because it is still not
  // completely excluded.
  test("SPARK-22148 Ensure we don't abort the taskSet if we haven't been completely excluded") {
    taskScheduler = setupSchedulerWithMockTaskSetExcludelist(
      config.UNSCHEDULABLE_TASKSET_TIMEOUT.key -> "0",
      // This is to avoid any potential flakiness in the test because of large pauses in jenkins
      config.LOCALITY_WAIT.key -> "30s"
    )

    val preferredLocation = Seq(ExecutorCacheTaskLocation("host0", "executor0"))
    val taskSet1 = FakeTask.createTaskSet(numTasks = 1, stageId = 0, stageAttemptId = 0,
      preferredLocation)
    taskScheduler.submitTasks(taskSet1)

    val tsm = stageToMockTaskSetManager(0)

    // submit an offer with one executor
    val taskAttempts = taskScheduler.resourceOffers(IndexedSeq(
      WorkerOffer("executor0", "host0", 1)
    )).flatten

    // Fail the running task
    val failedTask = taskAttempts.head
    failTask(failedTask.taskId, TaskState.FAILED, UnknownReason, tsm)
    when(tsm.taskSetExcludelistHelperOpt.get.isExecutorExcludedForTask(
      "executor0", failedTask.index)).thenReturn(true)

    // make an offer but we won't schedule anything yet as scheduler locality is still PROCESS_LOCAL
    assert(taskScheduler.resourceOffers(IndexedSeq(
      WorkerOffer("executor1", "host0", 1)
    )).flatten.isEmpty)

    assert(taskScheduler.unschedulableTaskSetToExpiryTime.isEmpty)

    assert(!tsm.isZombie)
  }

  test("SPARK-31418 abort timer should kick in when task is completely excluded &" +
    "allocation manager could not acquire a new executor before the timeout") {
    // set the abort timer to fail immediately
    taskScheduler = setupSchedulerWithMockTaskSetExcludelist(
      config.UNSCHEDULABLE_TASKSET_TIMEOUT.key -> "0",
      config.DYN_ALLOCATION_ENABLED.key -> "true")

    // We have 2 tasks remaining with 1 executor
    val taskSet = FakeTask.createTaskSet(numTasks = 2)
    taskScheduler.submitTasks(taskSet)
    val tsm = stageToMockTaskSetManager(0)

    // submit an offer with one executor
    taskScheduler.resourceOffers(IndexedSeq(WorkerOffer("executor0", "host0", 2))).flatten

    // Fail the running task
    failTask(0, TaskState.FAILED, UnknownReason, tsm)
    when(tsm.taskSetExcludelistHelperOpt.get.isExecutorExcludedForTask(
      "executor0", 0)).thenReturn(true)

    // If the executor is busy, then dynamic allocation should kick in and try
    // to acquire additional executors to schedule the excluded task
    assert(taskScheduler.isExecutorBusy("executor0"))

    // make an offer on the excluded executor.  We won't schedule anything, and set the abort
    // timer to kick in immediately
    assert(taskScheduler.resourceOffers(IndexedSeq(
      WorkerOffer("executor0", "host0", 1)
    )).flatten.size === 0)
    // Wait for the abort timer to kick in. Even though we configure the timeout to be 0, there is a
    // slight delay as the abort timer is launched in a separate thread.
    eventually(timeout(500.milliseconds)) {
      assert(tsm.isZombie)
    }
  }

  test("SPARK-60474: stop should not wait for pending abort timer tasks") {
    // Keep the abort timer task pending much longer than the 30s grace period of
    // `ThreadUtils.shutdown`
    taskScheduler = setupSchedulerWithMockTaskSetExcludelist(
      config.UNSCHEDULABLE_TASKSET_TIMEOUT.key -> "1h")

    // We have only 1 task remaining with 1 executor
    val taskSet = FakeTask.createTaskSet(numTasks = 1)
    taskScheduler.submitTasks(taskSet)
    val tsm = stageToMockTaskSetManager(0)

    // submit an offer with one executor
    val firstTaskAttempts = taskScheduler.resourceOffers(IndexedSeq(
      WorkerOffer("executor0", "host0", 1)
    )).flatten

    // Fail the running task
    val failedTask = firstTaskAttempts.head
    failTask(failedTask.taskId, TaskState.FAILED, UnknownReason, tsm)
    when(tsm.taskSetExcludelistHelperOpt.get.isExecutorExcludedForTask(
      "executor0", failedTask.index)).thenReturn(true)

    // make an offer on the excluded executor. We won't schedule anything, and start the abort
    // timer for the task set
    assert(taskScheduler.resourceOffers(IndexedSeq(
      WorkerOffer("executor0", "host0", 1)
    )).flatten.isEmpty)
    assert(taskScheduler.unschedulableTaskSetToExpiryTime.contains(tsm))

    val startTime = System.nanoTime()
    taskScheduler.stop()
    assert(System.nanoTime() - startTime < 10.seconds.toNanos)
  }

  /**
   * Helper for performance tests.  Takes the explicitly excluded nodes and executors; verifies
   * that the excluded are used efficiently to ensure scheduling is not O(numPendingTasks).
   * Creates 1 offer on executor[1-3].  Executor1 & 2 are on host1, executor3 is on host2.  Passed
   * in nodes and executors should be on that list.
   */
  private def testExcludelistPerformance(
      testName: String,
      nodeExcludelist: Seq[String],
      execExcludelist: Seq[String]): Unit = {
    // Because scheduling involves shuffling the order of offers around, we run this test a few
    // times to cover more possibilities.  There are only 3 offers, which means 6 permutations,
    // so 10 iterations is pretty good.
    (0 until 10).foreach { testItr =>
      test(s"$testName: iteration $testItr") {
        // When an executor or node is excluded, we want to make sure that we don't try
        // scheduling each pending task, one by one, to discover they are all excluded.  This is
        // important for performance -- if we did check each task one-by-one, then responding to a
        // resource offer (which is usually O(1)-ish) would become O(numPendingTasks), which would
        // slow down scheduler throughput and slow down scheduling even on healthy executors.
        // Here, we check a proxy for the runtime -- we make sure the scheduling is short-circuited
        // at the node or executor excludelist, so we never check the per-task excludelist.  We also
        // make sure we don't check the node & executor excludelist for the entire taskset
        // O(numPendingTasks) times.

        taskScheduler = setupSchedulerWithMockTaskSetExcludelist()
        // we schedule 500 tasks so we can clearly distinguish anything that is O(numPendingTasks)
        val taskSet = FakeTask.createTaskSet(numTasks = 500, stageId = 0, stageAttemptId = 0)
        taskScheduler.submitTasks(taskSet)

        val offers = IndexedSeq(
          new WorkerOffer("executor1", "host1", 1),
          new WorkerOffer("executor2", "host1", 1),
          new WorkerOffer("executor3", "host2", 1)
        )
        // We should check the node & exec excludelists, but only O(numOffers),
        // not O(numPendingTasks) times.  In the worst case, after shuffling,
        // we offer our excluded resource first, and then offer other resources
        // which do get used.  The taskset excludelist is consulted repeatedly
        // as we offer resources to the taskset -- each iteration either schedules
        // something, or it terminates that locality level, so the maximum number of
        // checks is numCores + numLocalityLevels
        val numCoresOnAllOffers = offers.map(_.cores).sum.toInt
        val numLocalityLevels = TaskLocality.values.size
        val maxExcludelistChecks = numCoresOnAllOffers + numLocalityLevels

        // Setup the excludelist
        nodeExcludelist.foreach { node =>
          when(stageToMockTaskSetExcludelist(0).isNodeExcludedForTaskSet(node)).thenReturn(true)
        }
        execExcludelist.foreach { exec =>
          when(stageToMockTaskSetExcludelist(0).isExecutorExcludedForTaskSet(exec))
            .thenReturn(true)
        }

        // Figure out which nodes have any effective exclusions on them.  This means all nodes
        // that are explicitly excluded, plus those that have *any* executors excluded.
        val nodesForExcludedExecutors = offers.filter { offer =>
          execExcludelist.contains(offer.executorId)
        }.map(_.host).distinct
        val nodesWithAnyExclusions = (nodeExcludelist ++ nodesForExcludedExecutors).toSet
        // Similarly, figure out which executors have any exclusions.  This means all executors
        // that are explicitly excluded, plus all executors on nodes that are excluded.
        val execsForExcludedNodes = offers.filter { offer =>
          nodeExcludelist.contains(offer.host)
        }.map(_.executorId).toSeq
        val executorsWithAnyExclusions = (execExcludelist ++ execsForExcludedNodes).toSet

        // Schedule a taskset, and make sure our test setup is correct -- we are able to schedule
        // a task on all executors that aren't excluded (whether that executor is a explicitly
        // excluded, or implicitly excluded via the node excludeOnFailures).
        val firstTaskAttempts = taskScheduler.resourceOffers(offers).flatten
        assert(firstTaskAttempts.size === offers.size - executorsWithAnyExclusions.size)

        // Now check that we haven't made too many calls to any of the excludelist methods.
        // We should be checking our node excludelist, but it should be within the bound we defined
        // above.
        verify(stageToMockTaskSetExcludelist(0), atMost(maxExcludelistChecks))
          .isNodeExcludedForTaskSet(anyString())
        // We shouldn't ever consult the per-task excludelist for the nodes that have been excluded
        // for the entire taskset, since the taskset level exclusions should prevent scheduling
        // from ever looking at specific tasks.
        nodesWithAnyExclusions.foreach { node =>
          verify(stageToMockTaskSetExcludelist(0), never)
            .isNodeExcludedForTask(meq(node), anyInt())
        }
        executorsWithAnyExclusions.foreach { exec =>
          // We should be checking our executor excludelist, but it should be within the bound
          // defined above. Its possible that this will be significantly fewer calls, maybe even
          // 0, if there is also a node-excludelist which takes effect first. But this assert is
          // all we need to avoid an O(numPendingTask) slowdown.
          verify(stageToMockTaskSetExcludelist(0), atMost(maxExcludelistChecks))
            .isExecutorExcludedForTaskSet(exec)
          // We shouldn't ever consult the per-task excludelist for executors that have been
          // excluded for the entire taskset, since the taskset level exclusions should prevent
          // scheduling from ever looking at specific tasks.
          verify(stageToMockTaskSetExcludelist(0), never)
            .isExecutorExcludedForTask(meq(exec), anyInt())
        }
      }
    }
  }

  testExcludelistPerformance(
    testName = "Excluded node for entire task set prevents per-task exclusion checks",
    nodeExcludelist = Seq("host1"),
    execExcludelist = Seq())

  testExcludelistPerformance(
    testName = "Excluded executor for entire task set prevents per-task exclusion checks",
    nodeExcludelist = Seq(),
    execExcludelist = Seq("executor3")
  )

  test("abort stage if executor loss results in unschedulability from previously failed tasks") {
    // Make sure we can detect when a taskset becomes unschedulable from excludeOnFailure.  This
    // test explores a particular corner case -- you may have one task fail, but still be
    // schedulable on another executor.  However, that executor may fail later on, leaving the
    // first task with no place to run.
    val taskScheduler = setupScheduler(
      config.EXCLUDE_ON_FAILURE_ENABLED.key -> "true"
    )

    val taskSet = FakeTask.createTaskSet(2)
    taskScheduler.submitTasks(taskSet)
    val tsm = taskScheduler.taskSetManagerForAttempt(taskSet.stageId, taskSet.stageAttemptId).get

    val firstTaskAttempts = taskScheduler.resourceOffers(IndexedSeq(
      new WorkerOffer("executor0", "host0", 1),
      new WorkerOffer("executor1", "host1", 1)
    )).flatten
    assert(Set("executor0", "executor1") === firstTaskAttempts.map(_.executorId).toSet)

    // Fail one of the tasks, but leave the other running.
    val failedTask = firstTaskAttempts.find(_.executorId == "executor0").get
    failTask(failedTask.taskId, TaskState.FAILED, TaskResultLost, tsm)
    // At this point, our failed task could run on the other executor, so don't give up the task
    // set yet.
    assert(!failedTaskSet)

    // Now we fail our second executor.  The other task can still run on executor1, so make an offer
    // on that executor, and make sure that the other task (not the failed one) is assigned there.
    taskScheduler.executorLost("executor1", ExecutorProcessLost("oops"))
    val nextTaskAttempts =
      taskScheduler.resourceOffers(IndexedSeq(new WorkerOffer("executor0", "host0", 1))).flatten
    // Note: Its OK if some future change makes this already realize the taskset has become
    // unschedulable at this point (though in the current implementation, we're sure it will not).
    assert(nextTaskAttempts.size === 1)
    assert(nextTaskAttempts.head.executorId === "executor0")
    assert(nextTaskAttempts.head.attemptNumber === 1)
    assert(nextTaskAttempts.head.index != failedTask.index)

    // Now we should definitely realize that our task set is unschedulable, because the only
    // task left can't be scheduled on any executors due to the excludelist.
    taskScheduler.resourceOffers(IndexedSeq(new WorkerOffer("executor0", "host0", 1)))
    sc.listenerBus.waitUntilEmpty(100000)
    assert(tsm.isZombie)
    assert(failedTaskSet)
    val idx = failedTask.index
    assert(failedTaskSetReason === s"""
      |Aborting $taskSet because task $idx (partition $idx)
      |cannot run anywhere due to node and executor excludeOnFailure.
      |Most recent failure:
      |${tsm.taskSetExcludelistHelperOpt.get.getLatestFailureReason}
      |
      |ExcludeOnFailure behavior can be configured via spark.excludeOnFailure.*.
      |""".stripMargin)
  }

  test("don't abort if there is an executor available, though it hasn't had scheduled tasks yet") {
    // interaction of SPARK-15865 & SPARK-16106
    // if we have a small number of tasks, we might be able to schedule them all on the first
    // executor.  But if those tasks fail, we should still realize there is another executor
    // available and not bail on the job

    val taskScheduler = setupScheduler(
      config.EXCLUDE_ON_FAILURE_ENABLED.key -> "true"
    )

    val taskSet = FakeTask.createTaskSet(2, (0 until 2).map { _ => Seq(TaskLocation("host0")) }: _*)
    taskScheduler.submitTasks(taskSet)
    val tsm = taskScheduler.taskSetManagerForAttempt(taskSet.stageId, taskSet.stageAttemptId).get

    val offers = IndexedSeq(
      // each offer has more than enough free cores for the entire task set, so when combined
      // with the locality preferences, we schedule all tasks on one executor
      new WorkerOffer("executor0", "host0", 4),
      new WorkerOffer("executor1", "host1", 4)
    )
    val firstTaskAttempts = taskScheduler.resourceOffers(offers).flatten
    assert(firstTaskAttempts.size == 2)
    firstTaskAttempts.foreach { taskAttempt => assert("executor0" === taskAttempt.executorId) }

    // fail all the tasks on the bad executor
    firstTaskAttempts.foreach { taskAttempt =>
      failTask(taskAttempt.taskId, TaskState.FAILED, TaskResultLost, tsm)
    }

    // Here is the main check of this test -- we have the same offers again, and we schedule it
    // successfully.  Because the scheduler tries to schedule with locality in mind, at first
    // it won't schedule anything on executor1.  But despite that, we don't abort the job.
    val secondTaskAttempts = taskScheduler.resourceOffers(offers).flatten
    assert(secondTaskAttempts.isEmpty)
    assert(!failedTaskSet)
  }

  test("SPARK-16106 locality levels updated if executor added to existing host") {
    val taskScheduler = setupScheduler()

    taskScheduler.submitTasks(FakeTask.createTaskSet(2, stageId = 0, stageAttemptId = 0,
      (0 until 2).map { _ => Seq(TaskLocation("host0", "executor2")) }: _*
    ))

    val taskDescs = taskScheduler.resourceOffers(IndexedSeq(
      new WorkerOffer("executor0", "host0", 1),
      new WorkerOffer("executor1", "host1", 1)
    )).flatten
    // only schedule one task because of locality
    assert(taskDescs.size === 1)

    val mgr = Option(taskScheduler.taskIdToTaskSetManager.get(taskDescs(0).taskId)).get
    assert(mgr.myLocalityLevels.toSet === Set(TaskLocality.NODE_LOCAL, TaskLocality.ANY))
    // we should know about both executors, even though we only scheduled tasks on one of them
    assert(taskScheduler.getExecutorsAliveOnHost("host0") === Some(Set("executor0")))
    assert(taskScheduler.getExecutorsAliveOnHost("host1") === Some(Set("executor1")))

    // when executor2 is added, we should realize that we can run process-local tasks.
    // And we should know its alive on the host.
    val secondTaskDescs = taskScheduler.resourceOffers(
      IndexedSeq(new WorkerOffer("executor2", "host0", 1))).flatten
    assert(secondTaskDescs.size === 1)
    assert(mgr.myLocalityLevels.toSet ===
      Set(TaskLocality.PROCESS_LOCAL, TaskLocality.NODE_LOCAL, TaskLocality.ANY))
    assert(taskScheduler.getExecutorsAliveOnHost("host0") === Some(Set("executor0", "executor2")))
    assert(taskScheduler.getExecutorsAliveOnHost("host1") === Some(Set("executor1")))

    // And even if we don't have anything left to schedule, another resource offer on yet another
    // executor should also update the set of live executors
    val thirdTaskDescs = taskScheduler.resourceOffers(
      IndexedSeq(new WorkerOffer("executor3", "host1", 1))).flatten
    assert(thirdTaskDescs.size === 0)
    assert(taskScheduler.getExecutorsAliveOnHost("host1") === Some(Set("executor1", "executor3")))
  }

  test("scheduler checks for executors that can be expired from excludeOnFailure") {
    taskScheduler = setupScheduler()

    taskScheduler.submitTasks(FakeTask.createTaskSet(1, stageId = 0, stageAttemptId = 0))
    taskScheduler.resourceOffers(IndexedSeq(
      new WorkerOffer("executor0", "host0", 1)
    )).flatten

    verify(healthTracker).applyExcludeOnFailureTimeout()
  }

  test("SPARK-48870: HealthTracker uses the backend passed to initialize() as its " +
      "allocation client") {
    val conf = new SparkConf().setMaster("local").setAppName("TaskSchedulerImplSuite")
      .set(config.EXCLUDE_ON_FAILURE_ENABLED, true)
    sc = new SparkContext(conf)
    taskScheduler = new TaskSchedulerImpl(sc)
    // CoarseGrainedSchedulerBackend can make offers before initialize() is called. Such an offer
    // must not leave the tracker without an allocation client.
    taskScheduler.resourceOffers(IndexedSeq.empty)
    val backend = mock[CoarseGrainedSchedulerBackend]
    taskScheduler.initialize(backend)

    taskScheduler.healthTrackerOpt.get.killExcludedIdleExecutor("executor0")
    verify(backend).killExecutors(Seq("executor0"), adjustTargetNumExecutors = false,
      countFailures = false, force = true)
  }

  test("if an executor is lost then the state for its running tasks is cleaned up (SPARK-18553)") {
    sc = new SparkContext("local", "TaskSchedulerImplSuite")
    val taskScheduler = new TaskSchedulerImpl(sc)
    taskScheduler.initialize(new FakeSchedulerBackend)
    // Need to initialize a DAGScheduler for the taskScheduler to use for callbacks.
    new DAGScheduler(sc, taskScheduler) {
      override def taskStarted(task: Task[_], taskInfo: TaskInfo): Unit = {}
      override def executorAdded(execId: String, host: String): Unit = {}
    }

    val e0Offers = IndexedSeq(WorkerOffer("executor0", "host0", 1))
    val attempt1 = FakeTask.createTaskSet(1)

    // submit attempt 1, offer resources, task gets scheduled
    taskScheduler.submitTasks(attempt1)
    val taskDescriptions = taskScheduler.resourceOffers(e0Offers).flatten
    assert(1 === taskDescriptions.length)

    // mark executor0 as dead
    taskScheduler.executorLost("executor0", ExecutorProcessLost())
    assert(!taskScheduler.isExecutorAlive("executor0"))
    assert(!taskScheduler.hasExecutorsAliveOnHost("host0"))
    assert(taskScheduler.getExecutorsAliveOnHost("host0").isEmpty)


    // Check that state associated with the lost task attempt is cleaned up:
    assert(taskScheduler.taskIdToExecutorId.isEmpty)
    assert(taskScheduler.taskIdToTaskSetManager.isEmpty)
    assert(taskScheduler.runningTasksByExecutors.get("executor0").isEmpty)
  }

  test("Locality should be used for bulk offers even with delay scheduling off") {
    val conf = new SparkConf()
      .set(config.LOCALITY_WAIT.key, "0")
      .set(config.TASK_ASSIGNMENT_STRATEGY, "none")
    sc = new SparkContext("local", "TaskSchedulerImplSuite", conf)
    // we create a manual clock just so we can be sure the clock doesn't advance at all in this test
    val clock = new ManualClock()

    // We customize the task scheduler just to let us control the way offers are shuffled, so we
    // can be sure we try both permutations, and to control the clock on the tasksetmanager.
    val taskScheduler = new TaskSchedulerImpl(sc) {
      override def createTaskSetManager(taskSet: TaskSet, maxTaskFailures: Int): TaskSetManager = {
        new TaskSetManager(this, taskSet, maxTaskFailures, healthTrackerOpt, clock)
      }
    }
    // Need to initialize a DAGScheduler for the taskScheduler to use for callbacks.
    new DAGScheduler(sc, taskScheduler) {
      override def taskStarted(task: Task[_], taskInfo: TaskInfo): Unit = {}
      override def executorAdded(execId: String, host: String): Unit = {}
    }
    taskScheduler.initialize(new FakeSchedulerBackend)

    // Make two different offers -- one in the preferred location, one that is not.
    val offers = IndexedSeq(
      WorkerOffer("exec1", "host1", 1),
      WorkerOffer("exec2", "host2", 1)
    )
    Seq(false, true).foreach { swapOrder =>
      // Submit a taskset with locality preferences.
      val taskSet = FakeTask.createTaskSet(
        1, stageId = 1, stageAttemptId = 0, Seq(TaskLocation("host1", "exec1")))
      taskScheduler.submitTasks(taskSet)
      val shuffledOffers = if (swapOrder) offers.reverse else offers
      // Regardless of the order of the offers (after the task scheduler shuffles them), we should
      // always take advantage of the local offer.
      val taskDescs = taskScheduler.resourceOffers(shuffledOffers).flatten
      withClue(s"swapOrder = $swapOrder") {
        assert(taskDescs.size === 1)
        assert(taskDescs.head.executorId === "exec1")
      }
    }
  }

  test("With delay scheduling off, tasks can be run at any locality level immediately") {
    val conf = new SparkConf()
      .set(config.LOCALITY_WAIT.key, "0")
    sc = new SparkContext("local", "TaskSchedulerImplSuite", conf)

    // we create a manual clock just so we can be sure the clock doesn't advance at all in this test
    val clock = new ManualClock()
    val taskScheduler = new TaskSchedulerImpl(sc) {
      override def createTaskSetManager(taskSet: TaskSet, maxTaskFailures: Int): TaskSetManager = {
        new TaskSetManager(this, taskSet, maxTaskFailures, healthTrackerOpt, clock)
      }
    }
    // Need to initialize a DAGScheduler for the taskScheduler to use for callbacks.
    new DAGScheduler(sc, taskScheduler) {
      override def taskStarted(task: Task[_], taskInfo: TaskInfo): Unit = {}
      override def executorAdded(execId: String, host: String): Unit = {}
    }
    taskScheduler.initialize(new FakeSchedulerBackend)
    // make an offer on the preferred host so the scheduler knows its alive.  This is necessary
    // so that the taskset knows that it *could* take advantage of locality.
    taskScheduler.resourceOffers(IndexedSeq(WorkerOffer("exec1", "host1", 1)))

    // Submit a taskset with locality preferences.
    val taskSet = FakeTask.createTaskSet(
      1, stageId = 1, stageAttemptId = 0, Seq(TaskLocation("host1", "exec1")))
    taskScheduler.submitTasks(taskSet)
    val tsm = taskScheduler.taskSetManagerForAttempt(1, 0).get
    // make sure we've setup our test correctly, so that the taskset knows it *could* use local
    // offers.
    assert(tsm.myLocalityLevels.contains(TaskLocality.NODE_LOCAL))
    // make an offer on a non-preferred location.  Since the delay is 0, we should still schedule
    // immediately.
    val taskDescs =
      taskScheduler.resourceOffers(IndexedSeq(WorkerOffer("exec2", "host2", 1))).flatten
    assert(taskDescs.size === 1)
    assert(taskDescs.head.executorId === "exec2")
  }

  test("TaskScheduler should throw IllegalArgumentException when schedulingMode is not supported") {
    intercept[IllegalArgumentException] {
      val taskScheduler = setupScheduler(
        TaskSchedulerImpl.SCHEDULER_MODE_PROPERTY -> SchedulingMode.NONE.toString)
      taskScheduler.initialize(new FakeSchedulerBackend)
    }
  }

  test("don't schedule for a barrier taskSet if available slots are less than pending tasks") {
    val taskCpus = 2
    val taskScheduler = setupSchedulerWithMaster(
      s"local[$taskCpus]",
      config.CPUS_PER_TASK.key -> taskCpus.toString)

    val numFreeCores = 3
    val workerOffers = IndexedSeq(
      new WorkerOffer("executor0", "host0", numFreeCores, Some("192.168.0.101:49625")),
      new WorkerOffer("executor1", "host1", numFreeCores, Some("192.168.0.101:49627")))
    val attempt1 = FakeTask.createBarrierTaskSet(3)

    // submit attempt 1, offer some resources, since the available slots are less than pending
    // tasks, don't schedule barrier tasks on the resource offer.
    taskScheduler.submitTasks(attempt1)
    val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(0 === taskDescriptions.length)
  }

  test("don't schedule for a barrier taskSet if available slots are less than " +
    "pending tasks gpus limiting") {
    val taskCpus = 1
    val taskScheduler = setupSchedulerWithMaster(
      s"local[$taskCpus]", config.CPUS_PER_TASK.key -> taskCpus.toString,
      "spark.executor.resource.gpu.amount" -> "1", "spark.task.resource.gpu.amount" -> "1")

    val numFreeCores = 3
    val workerOffers = IndexedSeq(
      new WorkerOffer("executor0", "host0", numFreeCores, Some("192.168.0.101:49625"),
        Map("gpu" -> Seq("0").toBuffer)),
      new WorkerOffer("executor1", "host1", numFreeCores, Some("192.168.0.101:49627"),
        Map("gpu" -> Seq("0").toBuffer)))
    val attempt1 = FakeTask.createBarrierTaskSet(3)

    taskScheduler.submitTasks(attempt1)
    val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(0 === taskDescriptions.length)
  }

  test("schedule tasks for a barrier taskSet if all tasks can be launched together gpus") {
    val taskCpus = 1
    val taskScheduler = setupSchedulerWithMaster(
      s"local[$taskCpus]", config.CPUS_PER_TASK.key -> taskCpus.toString,
      "spark.executor.resource.gpu.amount" -> "1", "spark.task.resource.gpu.amount" -> "1")

    val numFreeCores = 3
    val workerOffers = IndexedSeq(
      new WorkerOffer("executor0", "host0", numFreeCores, Some("192.168.0.101:49625"),
        Map("gpu" -> Seq("0").toBuffer)),
      new WorkerOffer("executor1", "host1", numFreeCores, Some("192.168.0.101:49627"),
        Map("gpu" -> Seq("0").toBuffer)),
      new WorkerOffer("executor2", "host2", numFreeCores, Some("192.168.0.101:49629"),
        Map("gpu" -> Seq("0").toBuffer)))
    val attempt1 = FakeTask.createBarrierTaskSet(3)

    taskScheduler.submitTasks(attempt1)
    val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(3 === taskDescriptions.length)
  }

  // barrier scheduling doesn't yet work with dynamic allocation but test it with another
  // ResourceProfile anyway to make sure code path works when it is supported
  test("schedule tasks for a barrier taskSet if all tasks can be launched together " +
    "diff ResourceProfile") {
    val taskCpus = 1
    val taskScheduler = setupSchedulerWithMaster(
      s"local[$taskCpus]", config.CPUS_PER_TASK.key -> taskCpus.toString)
    val execReqs = new ExecutorResourceRequests().cores(2).resource("gpu", 2)
    val taskReqs = new TaskResourceRequests().cpus(1).resource("gpu", 1)
    val rp = new ResourceProfile(execReqs.requests, taskReqs.requests)
    taskScheduler.sc.resourceProfileManager.addResourceProfile(rp)

    val numFreeCores = 2
    val workerOffers = IndexedSeq(
      new WorkerOffer("executor0", "host0", numFreeCores, Some("192.168.0.101:49625"),
        Map("gpu" -> Seq("0", "1").toBuffer), rp.id),
      new WorkerOffer("executor1", "host1", numFreeCores, Some("192.168.0.101:49627"),
        Map("gpu" -> Seq("0", "1").toBuffer), rp.id))
    val attempt1 = FakeTask.createBarrierTaskSet(3, rpId = rp.id)

    taskScheduler.submitTasks(attempt1)
    val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(3 === taskDescriptions.length)
  }

  test("schedule tasks for a barrier taskSet if all tasks can be launched together " +
    "diff ResourceProfile, but not enough gpus") {
    val taskCpus = 1
    val taskScheduler = setupSchedulerWithMaster(
      s"local[$taskCpus]", config.CPUS_PER_TASK.key -> taskCpus.toString)
    val execReqs = new ExecutorResourceRequests().cores(2).resource("gpu", 2)
    val taskReqs = new TaskResourceRequests().cpus(1).resource("gpu", 1)
    val rp = new ResourceProfile(execReqs.requests, taskReqs.requests)
    taskScheduler.sc.resourceProfileManager.addResourceProfile(rp)

    val numFreeCores = 2
    // make each of the worker offers only have 1 GPU, thus making it not enough
    val workerOffers = IndexedSeq(
      new WorkerOffer("executor0", "host0", numFreeCores, Some("192.168.0.101:49625"),
        Map("gpu" -> Seq("0").toBuffer), rp.id),
      new WorkerOffer("executor1", "host1", numFreeCores, Some("192.168.0.101:49627"),
        Map("gpu" -> Seq("0").toBuffer), rp.id))
    val attempt1 = FakeTask.createBarrierTaskSet(3, rpId = rp.id)

    taskScheduler.submitTasks(attempt1)
    val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(0 === taskDescriptions.length)
  }

  test("schedule tasks for a barrier taskSet if all tasks can be launched together") {
    val taskCpus = 2
    val taskScheduler = setupSchedulerWithMaster(
      s"local[$taskCpus]",
      config.CPUS_PER_TASK.key -> taskCpus.toString)

    val numFreeCores = 3
    val workerOffers = IndexedSeq(
      new WorkerOffer("executor0", "host0", numFreeCores, Some("192.168.0.101:49625")),
      new WorkerOffer("executor1", "host1", numFreeCores, Some("192.168.0.101:49627")),
      new WorkerOffer("executor2", "host2", numFreeCores, Some("192.168.0.101:49629")))
    val attempt1 = FakeTask.createBarrierTaskSet(3)

    // submit attempt 1, offer some resources, all tasks get launched together
    taskScheduler.submitTasks(attempt1)
    val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(3 === taskDescriptions.length)
  }

  test("SPARK-29263: barrier TaskSet can't schedule when higher prio taskset takes the slots") {
    val taskCpus = 2
    val taskScheduler = setupSchedulerWithMaster(
      s"local[$taskCpus]",
      config.CPUS_PER_TASK.key -> taskCpus.toString)

    val numFreeCores = 3
    val workerOffers = IndexedSeq(
      new WorkerOffer("executor0", "host0", numFreeCores, Some("192.168.0.101:49625")),
      new WorkerOffer("executor1", "host1", numFreeCores, Some("192.168.0.101:49627")),
      new WorkerOffer("executor2", "host2", numFreeCores, Some("192.168.0.101:49629")))
    val barrier = FakeTask.createBarrierTaskSet(3, stageId = 0, stageAttemptId = 0, priority = 1,
      ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID)
    val highPrio = FakeTask.createTaskSet(1, stageId = 1, stageAttemptId = 0, priority = 0,
      rpId = ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID)

    // submit highPrio and barrier taskSet
    taskScheduler.submitTasks(highPrio)
    taskScheduler.submitTasks(barrier)
    val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    // it schedules the highPrio task first, and then will not have enough slots to schedule
    // the barrier taskset
    assert(1 === taskDescriptions.length)
  }

  test("killAllTaskAttempts shall kill all the running tasks") {
    val taskScheduler = setupScheduler()

    taskScheduler.initialize(new FakeSchedulerBackend {
      override def killTask(
          taskId: Long,
          executorId: String,
          interruptThread: Boolean,
          reason: String): Unit = {
        // Since we only submit one stage attempt, the following call is sufficient to mark the
        // task as killed.
        taskScheduler.taskSetManagerForAttempt(0, 0).get.runningTasksSet.remove(taskId)
        assert(reason == "Stage cancelled: test message")
      }
    })

    val attempt1 = FakeTask.createTaskSet(10)
    taskScheduler.submitTasks(attempt1)

    val workerOffers = IndexedSeq(new WorkerOffer("executor0", "host0", 1),
      new WorkerOffer("executor1", "host1", 1))
    val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(2 === taskDescriptions.length)
    val tsm = taskScheduler.taskSetManagerForAttempt(0, 0).get
    assert(2 === tsm.runningTasks)

    taskScheduler.killAllTaskAttempts(0, false, "test message")
    assert(0 === tsm.runningTasks)
    assert(tsm.isZombie)
    assert(taskScheduler.taskSetManagerForAttempt(0, 0).isEmpty)
  }

  test("mark taskset for a barrier stage as zombie in case a task fails") {
    val taskScheduler = setupScheduler()

    val attempt = FakeTask.createBarrierTaskSet(3)
    taskScheduler.submitTasks(attempt)

    val tsm = taskScheduler.taskSetManagerForAttempt(0, 0).get
    val offers = (0 until 3).map{ idx =>
      WorkerOffer(s"exec-$idx", s"host-$idx", 1, Some(s"192.168.0.101:4962$idx"))
    }
    taskScheduler.resourceOffers(offers)
    assert(tsm.runningTasks === 3)

    // Fail a task from the stage attempt.
    tsm.handleFailedTask(tsm.taskAttempts.head.head.taskId, TaskState.FAILED, TaskKilled("test"))
    assert(tsm.isZombie)
  }

  test("Scheduler correctly accounts for GPUs per task") {
    val taskCpus = 1
    val taskGpus = 1
    val executorGpus = 4
    val executorCpus = 4

    val taskScheduler = setupScheduler(numCores = executorCpus,
      config.CPUS_PER_TASK.key -> taskCpus.toString,
      TASK_GPU_ID.amountConf -> taskGpus.toString,
      EXECUTOR_GPU_ID.amountConf -> executorGpus.toString,
      config.EXECUTOR_CORES.key -> executorCpus.toString)
    val taskSet = FakeTask.createTaskSet(3)

    val numFreeCores = 2
    val resources = Map(GPU -> ArrayBuffer("0", "1", "2", "3"))
    val singleCoreWorkerOffers =
      IndexedSeq(new WorkerOffer("executor0", "host0", numFreeCores, None, resources))
    val zeroGpuWorkerOffers =
      IndexedSeq(new WorkerOffer("executor0", "host0", numFreeCores, None))
    taskScheduler.submitTasks(taskSet)
    // WorkerOffer doesn't contain GPU resource, don't launch any task.
    var taskDescriptions = taskScheduler.resourceOffers(zeroGpuWorkerOffers).flatten
    assert(0 === taskDescriptions.length)
    assert(!failedTaskSet)
    // Launch tasks on executor that satisfies resource requirements.
    taskDescriptions = taskScheduler.resourceOffers(singleCoreWorkerOffers).flatten
    assert(2 === taskDescriptions.length)
    assert(!failedTaskSet)
    assert(ArrayBuffer("0") === taskDescriptions(0).resources.get(GPU).get.keys.toArray.sorted)
    assert(ArrayBuffer("1") === taskDescriptions(1).resources.get(GPU).get.keys.toArray.sorted)
  }

  test("Scheduler correctly accounts for GPUs per task with fractional amount") {
    val taskCpus = 1
    val taskGpus = 0.33
    val executorGpus = 1
    val executorCpus = 4

    val taskScheduler = setupScheduler(numCores = executorCpus,
      config.CPUS_PER_TASK.key -> taskCpus.toString,
      TASK_GPU_ID.amountConf -> taskGpus.toString,
      EXECUTOR_GPU_ID.amountConf -> executorGpus.toString,
      config.EXECUTOR_CORES.key -> executorCpus.toString)
    val taskSet = FakeTask.createTaskSet(5)

    val numFreeCores = 4
    val resources = Map(GPU -> ArrayBuffer("0", "0", "0"))
    val singleCoreWorkerOffers =
      IndexedSeq(new WorkerOffer("executor0", "host0", numFreeCores, None, resources))

    taskScheduler.submitTasks(taskSet)
    // Launch tasks on executor that satisfies resource requirements.
    val taskDescriptions = taskScheduler.resourceOffers(singleCoreWorkerOffers).flatten
    assert(3 === taskDescriptions.length)
    assert(!failedTaskSet)
    assert(ArrayBuffer("0") === taskDescriptions(0).resources.get(GPU).get.keys.toArray.sorted)
    assert(ArrayBuffer("0") === taskDescriptions(1).resources.get(GPU).get.keys.toArray.sorted)
    assert(ArrayBuffer("0") === taskDescriptions(2).resources.get(GPU).get.keys.toArray.sorted)
  }

  test("Scheduler works with multiple ResourceProfiles and gpus") {
    val taskCpus = 1
    val taskGpus = 1
    val executorGpus = 4
    val executorCpus = 4

    val taskScheduler = setupScheduler(numCores = executorCpus,
      config.CPUS_PER_TASK.key -> taskCpus.toString,
      TASK_GPU_ID.amountConf -> taskGpus.toString,
      EXECUTOR_GPU_ID.amountConf -> executorGpus.toString,
      config.EXECUTOR_CORES.key -> executorCpus.toString)

    val ereqs = new ExecutorResourceRequests().cores(6).resource(GPU, 6)
    val treqs = new TaskResourceRequests().cpus(2).resource(GPU, 2)
    val rp = new ResourceProfile(ereqs.requests, treqs.requests)
    taskScheduler.sc.resourceProfileManager.addResourceProfile(rp)
    val taskSet = FakeTask.createTaskSet(3)
    val rpTaskSet = FakeTask.createTaskSet(5, stageId = 1, stageAttemptId = 0,
      priority = 0, rpId = rp.id)

    val resourcesDefaultProf = Map(GPU -> ArrayBuffer("0", "1", "2", "3"))
    val resources = Map(GPU -> ArrayBuffer("4", "5", "6", "7", "8", "9"))

    val workerOffers =
      IndexedSeq(new WorkerOffer("executor0", "host0", 2, None, resourcesDefaultProf),
      new WorkerOffer("executor1", "host1", 6, None, resources, rp.id))
    taskScheduler.submitTasks(taskSet)
    taskScheduler.submitTasks(rpTaskSet)
    // should have 2 for default profile and 2 for additional resource profile
    var taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(5 === taskDescriptions.length)
    var has2Gpus = 0
    var has1Gpu = 0
    for (tDesc <- taskDescriptions) {
      assert(tDesc.resources.contains(GPU))
      if (tDesc.resources(GPU).keys.size == 2) {
        has2Gpus += 1
      }
      if (tDesc.resources(GPU).keys.size == 1) {
        has1Gpu += 1
      }
    }
    assert(has2Gpus == 3)
    assert(has1Gpu == 2)

    val resources3 = Map(GPU -> ArrayBuffer("14", "15", "16", "17", "18", "19"))

    // clear the first 2 worker offers so they don't have any room and add a third
    // for the resource profile
    val workerOffers3 = IndexedSeq(
      new WorkerOffer("executor0", "host0", 0, None),
      new WorkerOffer("executor1", "host1", 0, None, ExecutorResourcesAmounts.empty, rp.id),
      new WorkerOffer("executor2", "host2", 6, None, resources3, rp.id))
    taskDescriptions = taskScheduler.resourceOffers(workerOffers3).flatten
    assert(2 === taskDescriptions.length)
    assert(taskDescriptions.head.resources.contains(GPU))
    assert(2 == taskDescriptions.head.resources(GPU).keys.size)
  }

  test("Scheduler works with task resource profiles") {
    val taskCpus = 1
    val taskGpus = 1
    val executorGpus = 4
    val executorCpus = 4

    val taskScheduler = setupScheduler(numCores = executorCpus,
      config.CPUS_PER_TASK.key -> taskCpus.toString,
      TASK_GPU_ID.amountConf -> taskGpus.toString,
      EXECUTOR_GPU_ID.amountConf -> executorGpus.toString,
      config.EXECUTOR_CORES.key -> executorCpus.toString
    )

    val treqs = new TaskResourceRequests().cpus(2).resource(GPU, 2)
    val rp = new TaskResourceProfile(treqs.requests)
    taskScheduler.sc.resourceProfileManager.addResourceProfile(rp)
    val taskSet = FakeTask.createTaskSet(3)
    val rpTaskSet = FakeTask.createTaskSet(5, stageId = 1, stageAttemptId = 0,
      priority = 0, rpId = rp.id)

    val resources0 = Map(GPU -> ArrayBuffer("0", "1", "2", "3"))
    val resources1 = Map(GPU -> ArrayBuffer("4", "5", "6", "7"))

    val workerOffers =
      IndexedSeq(WorkerOffer("executor0", "host0", 4, None, resources0),
        WorkerOffer("executor1", "host1", 4, None, resources1))

    taskScheduler.submitTasks(taskSet)
    taskScheduler.submitTasks(rpTaskSet)
    // should have 3 for default profile and 2 for additional resource profile
    var taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(5 === taskDescriptions.length)
    var has2Gpus = 0
    var has1Gpu = 0
    for (tDesc <- taskDescriptions) {
      assert(tDesc.resources.contains(GPU))
      if (tDesc.resources(GPU).keys.size == 2) {
        has2Gpus += 1
      }
      if (tDesc.resources(GPU).keys.size == 1) {
        has1Gpu += 1
      }
    }
    assert(has2Gpus == 2)
    assert(has1Gpu == 3)

    val resources3 = Map(GPU -> ArrayBuffer("8", "9", "10", "11"))

    // clear the first 2 worker offers so they don't have any room and add a third
    // for the resource profile
    val workerOffers3 = IndexedSeq(
      WorkerOffer("executor0", "host0", 0, None),
      WorkerOffer("executor1", "host1", 0, None),
      WorkerOffer("executor2", "host2", 4, None, resources3))
    taskDescriptions = taskScheduler.resourceOffers(workerOffers3).flatten
    assert(2 === taskDescriptions.length)
    assert(taskDescriptions.head.resources.contains(GPU))
    assert(2 == taskDescriptions.head.resources(GPU).keys.size)
  }

  test("Calculate available tasks slots for task resource profiles") {
    val taskCpus = 1
    val taskGpus = 1
    val executorGpus = 4
    val executorCpus = 4

    val taskScheduler = setupScheduler(numCores = executorCpus,
      config.CPUS_PER_TASK.key -> taskCpus.toString,
      TASK_GPU_ID.amountConf -> taskGpus.toString,
      EXECUTOR_GPU_ID.amountConf -> executorGpus.toString,
      config.EXECUTOR_CORES.key -> executorCpus.toString
    )

    val treqs = new TaskResourceRequests().cpus(2).resource(GPU, 2)
    val rp = new TaskResourceProfile(treqs.requests)
    taskScheduler.sc.resourceProfileManager.addResourceProfile(rp)

    val resources0 = Map(GPU -> ArrayBuffer("0", "1", "2", "3"))
    val resources1 = Map(GPU -> ArrayBuffer("4", "5", "6", "7"))

    val workerOffers =
      IndexedSeq(WorkerOffer("executor0", "host0", 4, None, resources0),
        WorkerOffer("executor1", "host1", 4, None, resources1))
    val availableResourcesAmount = workerOffers.map(_.resources).map { resAmounts =>
      // available addresses already takes into account if there are fractional
      // task resource requests
      resAmounts.resourceAddressAmount
    }

    val taskSlotsForRp = TaskSchedulerImpl.calculateAvailableSlots(
      taskScheduler, taskScheduler.conf, rp.id, workerOffers.map(_.resourceProfileId).toArray,
      workerOffers.map(_.cores).toArray, availableResourcesAmount.toArray)
    assert(taskSlotsForRp === 4)
  }

  private def setupSchedulerForDecommissionTests(clock: Clock, numTasks: Int,
    extraConf: Map[String, String] = Map.empty): TaskSchedulerImpl = {
    // one task per host
    val numHosts = numTasks
    val conf = new SparkConf()
      .setMaster(s"local[$numHosts]")
      .setAppName("TaskSchedulerImplSuite")
      .set(config.CPUS_PER_TASK.key, "1")
      .setAll(extraConf)
    sc = new SparkContext(conf)
    val maxTaskFailures = sc.conf.get(config.TASK_MAX_FAILURES)
    taskScheduler = new TaskSchedulerImpl(sc, maxTaskFailures, clock = clock) {
      override def createTaskSetManager(taskSet: TaskSet, maxFailures: Int): TaskSetManager = {
        val tsm = super.createTaskSetManager(taskSet, maxFailures)
        // we need to create a spied tsm so that we can see the copies running
        val tsmSpy = spy[TaskSetManager](tsm)
        stageToMockTaskSetManager(taskSet.stageId) = tsmSpy
        tsmSpy
      }
    }
    setupHelper()
    // Spawn the tasks on different executors/hosts
    taskScheduler.submitTasks(FakeTask.createTaskSet(numTasks))
    for (i <- 0 until numTasks) {
      val executorId = s"executor$i"
      val taskDescriptions = taskScheduler.resourceOffers(IndexedSeq(WorkerOffer(
         executorId, s"host$i", 1))).flatten
      assert(taskDescriptions.size === 1)
      assert(taskDescriptions(0).executorId == executorId)
      assert(taskDescriptions(0).index === i)
    }
    taskScheduler
  }

  test("scheduler should keep the decommission state where host was decommissioned") {
    val clock = new ManualClock(10000L)
    val scheduler = setupSchedulerForDecommissionTests(clock, 2)
    val decomTime = clock.getTimeMillis()
    scheduler.executorDecommission("executor0", ExecutorDecommissionInfo("0", None))
    scheduler.executorDecommission("executor1", ExecutorDecommissionInfo("1", Some("host1")))

    assert(scheduler.getExecutorDecommissionState("executor0")
      === Some(ExecutorDecommissionState(decomTime, None)))
    assert(scheduler.getExecutorDecommissionState("executor1")
      === Some(ExecutorDecommissionState(decomTime, Some("host1"))))
    assert(scheduler.getExecutorDecommissionState("executor2").isEmpty)
  }

  test("test full decommissioning flow") {
    val clock = new ManualClock(10000L)
    val scheduler = setupSchedulerForDecommissionTests(clock, 2)
    val manager = stageToMockTaskSetManager(0)
    // The task started should be running.
    assert(manager.copiesRunning.take(2) === Array(1, 1))

    // executor 0 is decommissioned after loosing
    assert(scheduler.getExecutorDecommissionState("executor0").isEmpty)
    scheduler.executorLost("executor0", ExecutorExited(0, false, "normal"))
    assert(scheduler.getExecutorDecommissionState("executor0").isEmpty)
    scheduler.executorDecommission("executor0", ExecutorDecommissionInfo("", None))
    assert(scheduler.getExecutorDecommissionState("executor0").isEmpty)

    // 0th task just died above
    assert(manager.copiesRunning.take(2) === Array(0, 1))

    assert(scheduler.executorsPendingDecommission.isEmpty)
    clock.advance(5000)

    // executor1 hasn't been decommissioned yet
    assert(scheduler.getExecutorDecommissionState("executor1").isEmpty)

    // executor 1 is decommissioned before loosing
    scheduler.executorDecommission("executor1", ExecutorDecommissionInfo("", None))
    assert(scheduler.getExecutorDecommissionState("executor1").isDefined)
    clock.advance(2000)

    // executor1 is eventually lost
    scheduler.executorLost("executor1", ExecutorExited(0, false, "normal"))
    assert(scheduler.executorsPendingDecommission.isEmpty)
    // So now both the tasks are no longer running
    assert(manager.copiesRunning.take(2) === Array(0, 0))
    clock.advance(2000)

    // Now give it some resources and both tasks should be rerun
    val taskDescriptions = taskScheduler.resourceOffers(IndexedSeq(
      WorkerOffer("executor2", "host2", 1), WorkerOffer("executor3", "host3", 1))).flatten
    assert(taskDescriptions.size === 2)
    assert(taskDescriptions.map(_.index).sorted == Seq(0, 1))
    assert(manager.copiesRunning.take(2) === Array(1, 1))
  }

  test("SPARK-40979: Keep removed executor info due to decommission") {
    val clock = new ManualClock(10000L)
    val scheduler = setupSchedulerForDecommissionTests(clock, 2,
      Map(config.SCHEDULER_MAX_RETAINED_REMOVED_EXECUTORS.key -> "1"))
    val manager = stageToMockTaskSetManager(0)
    // The task started should be running.
    assert(manager.copiesRunning.take(2) === Array(1, 1))

    // executor 1 is decommissioned before loosing
    scheduler.executorDecommission("executor1", ExecutorDecommissionInfo("", None))
    assert(scheduler.getExecutorDecommissionState("executor1").isDefined)

    // executor1 is eventually lost
    scheduler.executorLost("executor1", ExecutorExited(0, false, "normal"))
    assert(scheduler.getExecutorDecommissionState("executor1").isDefined)

    // executor 0 is decommissioned before loosing
    scheduler.executorDecommission("executor0", ExecutorDecommissionInfo("", None))
    scheduler.executorLost("executor0", ExecutorExited(0, false, "normal"))

    // Only last removed executor is kept as size of removed decommission executors is 1
    assert(scheduler.getExecutorDecommissionState("executor0").isDefined)
    assert(scheduler.getExecutorDecommissionState("executor1").isEmpty)

    // Now give it some resources and both tasks should be rerun
    val taskDescriptions = taskScheduler.resourceOffers(IndexedSeq(
      WorkerOffer("executor2", "host2", 1), WorkerOffer("executor3", "host3", 1))).flatten
    assert(taskDescriptions.size === 2)
    assert(taskDescriptions.map(_.index).sorted == Seq(0, 1))
    assert(manager.copiesRunning.take(2) === Array(1, 1))
  }

  test("SPARK-24818: test delay scheduling for barrier TaskSetManager") {
    val clock = new ManualClock()
    val conf = new SparkConf().set(config.LEGACY_LOCALITY_WAIT_RESET, false)
    val sched = setupTaskSchedulerForLocalityTests(clock, conf)

    // Call resourceOffers() first, so executor-0 can be used
    // to calculate the locality levels of the TaskSetManager later
    sched.resourceOffers(Seq(WorkerOffer("executor-0", "host1", 1, Some("host1"))).toIndexedSeq)

    val prefLocs = Seq(TaskLocation("host1", "executor-0"))
    val barrierTaskSet = FakeTask.createBarrierTaskSet(1, prefLocs)
    sched.submitTasks(barrierTaskSet)

    val tsm = sched.taskSetManagerForAttempt(0, 0).get
    assert(tsm.myLocalityLevels ===
      Array(TaskLocality.PROCESS_LOCAL, TaskLocality.NODE_LOCAL, TaskLocality.ANY))
    val offers = Seq(WorkerOffer("executor-1", "host1", 1, Some("host1"))).toIndexedSeq
    var tasks = sched.resourceOffers(offers).flatten
    // The TaskSetManager prefers executor-0 for the PROCESS_LOCAL location but there's no
    // available offer of executor-0 in this round, so task scheduling will be delayed first.
    assert(tasks.length === 0)
    // Advance the clock so the TaskSetManager can move to next locality level(NODE_LOCAL)
    clock.advance(4000)
    tasks = sched.resourceOffers(offers).flatten
    assert(tasks.length === 1)
    assert(tsm.taskInfos(tasks.head.taskId).taskLocality === TaskLocality.NODE_LOCAL)
  }

  test("SPARK-24818: test resource revert of barrier TaskSetManager") {
    val clock = new ManualClock()
    val conf = new SparkConf().set(config.LEGACY_LOCALITY_WAIT_RESET, false)
    val sched = setupTaskSchedulerForLocalityTests(clock, conf)

    // Call resourceOffers() first, so executors can be used
    // to calculate the locality levels of the TaskSetManager later
    sched.resourceOffers(Seq(WorkerOffer("executor-0", "host1", 1, Some("host1"))).toIndexedSeq)

    val barrierTaskSet =
      FakeTask.createBarrierTaskSet(2, 0, 0, 0, 0,
        Seq(TaskLocation("host1", "executor-0")), Seq(TaskLocation("host1", "executor-1")))
    val normalTaskSet = FakeTask.createTaskSet(2, 1, 0, 0, 0)

    // Submit barrier task set first, so we can schedule it before the normal task set in order to
    // test the resource revert behaviour of the barrier TaskSetManager
    sched.submitTasks(barrierTaskSet)
    sched.submitTasks(normalTaskSet)

    val barrierTSM = sched.taskSetManagerForAttempt(0, 0).get
    val normalTSM = sched.taskSetManagerForAttempt(1, 0).get
    assert(barrierTSM.myLocalityLevels ===
      Array(TaskLocality.PROCESS_LOCAL, TaskLocality.NODE_LOCAL, TaskLocality.ANY))
    assert(normalTSM.myLocalityLevels ===  Array(TaskLocality.NO_PREF, TaskLocality.ANY))

    // The barrier TaskSetManager can not launch all tasks because of delay scheduling.
    // So it will revert assigned resources and let the normal TaskSetManager to schedule first.
    var tasks = sched.resourceOffers(
      Seq(WorkerOffer("executor-0", "host1", 1, Some("host1")),
        WorkerOffer("executor-2", "host1", 1, Some("host1"))).toIndexedSeq).flatten
    assert(tasks.length === 2)
    var taskId = tasks.head.taskId
    assert(!barrierTSM.runningTasksSet.contains(taskId))
    assert(normalTSM.runningTasksSet.contains(taskId))

    // Advance the clock so the TaskSetManager can move to next locality level(NODE_LOCAL)
    // and launch all tasks.
    clock.advance(4000)
    tasks = sched.resourceOffers(
      Seq(WorkerOffer("executor-0", "host1", 1, Some("host1")),
        WorkerOffer("executor-2", "host1", 1, Some("host1"))).toIndexedSeq).flatten
    assert(tasks.length === 2)
    taskId = tasks.head.taskId
    assert(barrierTSM.runningTasksSet.contains(taskId))
    assert(!normalTSM.runningTasksSet.contains(taskId))
  }

  test("SPARK-37300: TaskSchedulerImpl should ignore task finished" +
    " event if its task was finished state") {
    val taskScheduler = setupScheduler()

    val latch = new CountDownLatch(2)
    val resultGetter = new TaskResultGetter(sc.env, taskScheduler) {
      override protected val getTaskResultExecutor: ExecutorService =
        new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue[Runnable],
          ThreadUtils.namedThreadFactory("task-result-getter")) {
          override def execute(command: Runnable): Unit = {
            super.execute(new Runnable {
              override def run(): Unit = {
                command.run()
                latch.countDown()
              }
            })
          }
        }
      def taskResultExecutor() : ExecutorService = getTaskResultExecutor
    }
    taskScheduler.taskResultGetter = resultGetter

    val workerOffers = IndexedSeq(new WorkerOffer("executor0", "host0", 1),
      new WorkerOffer("executor1", "host1", 1))
    val task1 = new ShuffleMapTask(1, 0, null, new Partition {
      override def index: Int = 0
    }, 1, Seq(TaskLocation("host0", "executor0")),
      JobArtifactSet.getActiveOrDefault(sc), new Properties, null)

    val task2 = new ShuffleMapTask(1, 0, null, new Partition {
      override def index: Int = 1
    }, 1, Seq(TaskLocation("host1", "executor1")),
      JobArtifactSet.getActiveOrDefault(sc), new Properties, null)

    val taskSet = new TaskSet(Array(task1, task2), 0, 0, 0, null, 0, Some(0))

    taskScheduler.submitTasks(taskSet)
    val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(2 === taskDescriptions.length)

    val ser = sc.env.serializer.newInstance()
    val directResult = new DirectTaskResult[Int](ser.serialize(1), Seq(), Array.empty[Long])
    val resultBytes = ser.serialize(directResult)

    val busyTask = new Runnable {
      val lock : Object = new Object
      val running: AtomicBoolean = new AtomicBoolean(false)
      override def run(): Unit = {
        lock.synchronized {
          running.set(true)
          lock.wait()
        }
      }
      def markTaskDone: Unit = {
        lock.synchronized {
          lock.notify()
        }
      }
    }
    // make getTaskResultExecutor busy
    resultGetter.taskResultExecutor().submit(busyTask)

    // task1 finished
    val tid = taskDescriptions(0).taskId
    taskScheduler.statusUpdate(
      tid = tid,
      state = TaskState.FINISHED,
      serializedData = resultBytes
    )

    // mark executor heartbeat timed out
    taskScheduler.executorLost(taskDescriptions(0).executorId, ExecutorProcessLost("Executor " +
      "heartbeat timed out"))

    // Wait busyTask begin running
    eventually(timeout(10.seconds)) {
      assert(busyTask.running.get())
    }

    busyTask.markTaskDone

    // Wait until all events are processed
    latch.await()

    val taskSetManager = taskScheduler.taskIdToTaskSetManager.get(taskDescriptions(1).taskId)
    assert(taskSetManager != null)
    assert(0 == taskSetManager.tasksSuccessful)
    assert(!taskSetManager.successful(taskDescriptions(0).index))
  }

  Seq(true, false).foreach { hasLaunched =>
    val testName = if (hasLaunched) {
      "executor lost could fail task set if task is running"
    } else {
      "executor lost should not fail task set if task is launching"
    }
    test(s"SPARK-39955: $testName") {
      val taskCpus = 2
      val taskScheduler = setupSchedulerWithMaster(
        s"local[$taskCpus]",
        config.TASK_MAX_FAILURES.key -> "1")
      taskScheduler.initialize(new FakeSchedulerBackend)
      // Need to initialize a DAGScheduler for the taskScheduler to use for callbacks.
      new DAGScheduler(sc, taskScheduler) {
        override def taskStarted(task: Task[_], taskInfo: TaskInfo): Unit = {}
        override def executorAdded(execId: String, host: String): Unit = {}
      }

      val workerOffer = IndexedSeq(
        WorkerOffer("executor0", "host0", 1))
      val taskSet = FakeTask.createTaskSet(1)
      // submit tasks, offer resources, task gets scheduled
      taskScheduler.submitTasks(taskSet)
      var tsm: Option[TaskSetManager] = None
      eventually(timeout(10.seconds)) {
        tsm = taskScheduler.taskSetManagerForAttempt(taskSet.stageId, taskSet.stageAttemptId)
        assert(tsm.isDefined && !tsm.get.isZombie)
      }
      val taskDescriptions = taskScheduler.resourceOffers(workerOffer)
      assert(1 === taskDescriptions.length)
      assert(taskScheduler.runningTasksByExecutors("executor0") === 1)
      if (hasLaunched) {
        taskScheduler.statusUpdate(
          0,
          TaskState.RUNNING,
          ByteBuffer.allocate(0))
        eventually(timeout(10.seconds)) {
          assert(!tsm.get.taskInfos(0).launching)
        }
      }
      taskScheduler.executorLost("executor0", ExecutorProcessLost())
      eventually(timeout(10.seconds)) {
        assert(tsm.get.isZombie === hasLaunched)
      }
    }
  }

  /**
   * Used by tests to simulate a task failure. This calls the failure handler explicitly, to ensure
   * that all the state is updated when this method returns. Otherwise, there's no way to know when
   * that happens, since the operation is performed asynchronously by the TaskResultGetter.
   */
  private def failTask(
      tid: Long,
      state: TaskState.TaskState,
      reason: TaskFailedReason,
      tsm: TaskSetManager): Unit = {
    taskScheduler.statusUpdate(tid, state, ByteBuffer.allocate(0))
    taskScheduler.handleFailedTask(tsm, tid, state, reason)
  }

  private implicit def toInternalResource(resources: Map[String, Double]): Map[String, Long] =
    resources.map { case (k, v) => k -> ResourceAmountUtils.toInternalResource(v) }

  // 1 executor with 4 GPUS
  Seq(true, false).foreach { barrierMode =>
    val barrier = if (barrierMode) "barrier" else ""
    scala.util.Random.shuffle((1 to 12).toList).take(3).foreach { taskNum =>
      val gpuTaskAmount = ResourceAmountUtils.toFractionalResource(ONE_ENTIRE_RESOURCE / taskNum)
      test(s"SPARK-45527 default rp with task.gpu.amount=${gpuTaskAmount} can " +
        s"restrict $taskNum $barrier tasks run in the same executor") {
        val taskCpus = 1
        val executorCpus = 50 // cpu will not limit the concurrent tasks number
        val executorGpus = 1

        val taskScheduler = setupScheduler(numCores = executorCpus,
          config.CPUS_PER_TASK.key -> taskCpus.toString,
          TASK_GPU_ID.amountConf -> gpuTaskAmount.toString,
          EXECUTOR_GPU_ID.amountConf -> executorGpus.toString,
          config.EXECUTOR_CORES.key -> executorCpus.toString)

        val taskSet = if (barrierMode) {
          FakeTask.createBarrierTaskSet(4 * taskNum)
        } else {
          FakeTask.createTaskSet(100)
        }

        val resources = new ExecutorResourcesAmounts(
          Map(GPU -> toInternalResource(Map("0" -> 1.0, "1" -> 1.0, "2" -> 1.0, "3" -> 1.0))))

        val workerOffers =
          IndexedSeq(WorkerOffer("executor0", "host0", executorCpus, Some("host0"), resources))

        taskScheduler.submitTasks(taskSet)
        // Launch tasks on executor that satisfies resource requirements.
        var taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
        taskDescriptions = taskDescriptions.sortBy(t => t.index)
        assert(4 * taskNum === taskDescriptions.length)
        assert(!failedTaskSet)
        for (task <- taskDescriptions) {
          // Spark offers the GPU resources in an ascending order starting from the lowest
          // GPU addresses and turns around to the next address until the current one is exhausted.
          assert(task.resources(GPU).keys.toArray === Array((task.index / taskNum).toString))
        }
      }
    }
  }

  // 4 executors, each of which has 1 GPU
  Seq(true, false).foreach { barrierMode =>
    val barrier = if (barrierMode) "barrier" else ""
    scala.util.Random.shuffle((1 to 12).toList).take(3).foreach { taskNum =>
      val gpuTaskAmount = ResourceAmountUtils.toFractionalResource(ONE_ENTIRE_RESOURCE / taskNum)
      test(s"SPARK-45527 default rp with task.gpu.amount=${gpuTaskAmount} can " +
        s"restrict $taskNum $barrier tasks run on the different executor") {
        val taskCpus = 1
        val executorCpus = 50 // cpu will not limit the concurrent tasks number
        val executorGpus = 1

        val taskScheduler = setupScheduler(numCores = executorCpus,
          config.CPUS_PER_TASK.key -> taskCpus.toString,
          TASK_GPU_ID.amountConf -> gpuTaskAmount.toString,
          EXECUTOR_GPU_ID.amountConf -> executorGpus.toString,
          config.EXECUTOR_CORES.key -> executorCpus.toString)

        val workerOffers =
          IndexedSeq(
            WorkerOffer("executor0", "host0", executorCpus, Some("host0"),
              new ExecutorResourcesAmounts(Map(GPU -> toInternalResource(Map("0" -> 1.0))))),
            WorkerOffer("executor1", "host1", executorCpus, Some("host1"),
              new ExecutorResourcesAmounts(Map(GPU -> toInternalResource(Map("1" -> 1.0))))),
            WorkerOffer("executor2", "host2", executorCpus, Some("host2"),
              new ExecutorResourcesAmounts(Map(GPU -> toInternalResource(Map("2" -> 1.0))))),
            WorkerOffer("executor3", "host3", executorCpus, Some("host3"),
              new ExecutorResourcesAmounts(Map(GPU -> toInternalResource(Map("3" -> 1.0))))))

        val executorNumber = workerOffers.length

        val taskSet = if (barrierMode) {
          FakeTask.createBarrierTaskSet(executorNumber * taskNum)
        } else {
          FakeTask.createTaskSet(100)
        }

        taskScheduler.submitTasks(taskSet)
        // Launch tasks on executor that satisfies resource requirements
        val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
        assert(executorNumber * taskNum === taskDescriptions.length)
        assert(!failedTaskSet)
        val assignedGpus: mutable.HashMap[String, Int] = mutable.HashMap.empty
        taskDescriptions.foreach { task =>
          val addresses = task.resources(GPU).keys.toArray
          assert(addresses.length == 1)
          assignedGpus.update(addresses(0), assignedGpus.getOrElseUpdate(addresses(0), 0) + 1)
        }
        assert(assignedGpus.toMap ===
          Map("0" -> taskNum, "1" -> taskNum, "2" -> taskNum, "3" -> taskNum))
      }
    }
  }

  // 1 executor with 4 GPUS
  Seq(true, false).foreach { barrierMode =>
    val barrier = if (barrierMode) "barrier" else ""
    scala.util.Random.shuffle((1 to 12).toList).take(3).foreach { taskNum =>
      val gpuTaskAmount = ResourceAmountUtils.toFractionalResource(ONE_ENTIRE_RESOURCE / taskNum)
      test(s"SPARK-45527 TaskResourceProfile with task.gpu.amount=${gpuTaskAmount} can " +
        s"restrict $taskNum $barrier tasks run in the same executor") {
        val executorCpus = 50 // cpu will not limit the concurrent tasks number

        val taskScheduler = setupScheduler(numCores = executorCpus,
          config.CPUS_PER_TASK.key -> "1",
          TASK_GPU_ID.amountConf -> "0.1",
          EXECUTOR_GPU_ID.amountConf -> "4",
          config.EXECUTOR_CORES.key -> executorCpus.toString)

        val treqs = new TaskResourceRequests().cpus(1).resource(GPU, gpuTaskAmount)
        val rp = new TaskResourceProfile(treqs.requests)
        taskScheduler.sc.resourceProfileManager.addResourceProfile(rp)

        val taskSet = if (barrierMode) {
          FakeTask.createBarrierTaskSet(4 * taskNum, 0, 1, 1, rp.id)
        } else {
          FakeTask.createTaskSet(100, 0, 1, 1, rp.id)
        }
        val resources = new ExecutorResourcesAmounts(
          Map(GPU -> toInternalResource(Map("0" -> 1.0, "1" -> 1.0, "2" -> 1.0, "3" -> 1.0))))

        val workerOffers = IndexedSeq(
          WorkerOffer("executor0", "host0", executorCpus, Some("host0"), resources, rp.id)
        )

        taskScheduler.submitTasks(taskSet)
        // Launch tasks on executor that satisfies resource requirements.
        var taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
        taskDescriptions = taskDescriptions.sortBy(t => t.index)
        assert(4 * taskNum === taskDescriptions.length)
        assert(!failedTaskSet)
        for (task <- taskDescriptions) {
          // Spark offers the GPU resources in an ascending order starting from the lowest
          // GPU addresses and turns around to the next address until the current one is exhausted.
          assert(task.resources(GPU).keys.toArray === Array((task.index / taskNum).toString))
        }
      }
    }
  }

  // 4 executors, each of which has 1 GPU
  Seq(true, false).foreach { barrierMode =>
    val barrier = if (barrierMode) "barrier" else ""
    scala.util.Random.shuffle((1 to 12).toList).take(3).foreach { taskNum =>
      val gpuTaskAmount = ResourceAmountUtils.toFractionalResource(ONE_ENTIRE_RESOURCE / taskNum)
      test(s"SPARK-45527 TaskResourceProfile with task.gpu.amount=${gpuTaskAmount} can " +
        s"restrict $taskNum $barrier tasks run on the different executor") {
        val executorCpus = 50 // cpu will not limit the concurrent tasks number

        val taskScheduler = setupScheduler(numCores = executorCpus,
          config.CPUS_PER_TASK.key -> "1",
          TASK_GPU_ID.amountConf -> "0.1",
          EXECUTOR_GPU_ID.amountConf -> "1",
          config.EXECUTOR_CORES.key -> executorCpus.toString)

        val treqs = new TaskResourceRequests().cpus(1).resource(GPU, gpuTaskAmount)
        val rp = new TaskResourceProfile(treqs.requests)
        taskScheduler.sc.resourceProfileManager.addResourceProfile(rp)

        val workerOffers =
          IndexedSeq(
            WorkerOffer("executor0", "host0", executorCpus, Some("host1"),
              new ExecutorResourcesAmounts(Map(GPU -> toInternalResource(Map("0" -> 1.0)))),
              rp.id),
            WorkerOffer("executor1", "host1", executorCpus, Some("host2"),
              new ExecutorResourcesAmounts(Map(GPU -> toInternalResource(Map("1" -> 1.0)))),
              rp.id),
            WorkerOffer("executor2", "host2", executorCpus, Some("host3"),
              new ExecutorResourcesAmounts(Map(GPU -> toInternalResource(Map("2" -> 1.0)))),
              rp.id),
            WorkerOffer("executor3", "host3", executorCpus, Some("host4"),
              new ExecutorResourcesAmounts(Map(GPU -> toInternalResource(Map("3" -> 1.0)))),
              rp.id)
          )

        val executorNumber = workerOffers.length

        val taskSet = if (barrierMode) {
          FakeTask.createBarrierTaskSet(executorNumber * taskNum, 0, 1, 1, rp.id)
        } else {
          FakeTask.createTaskSet(100, 0, 1, 1, rp.id)
        }

        taskScheduler.submitTasks(taskSet)
        // Launch tasks on executor that satisfies resource requirements

        val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
        assert(executorNumber * taskNum === taskDescriptions.length)
        assert(!failedTaskSet)

        val assignedGpus: mutable.HashMap[String, Int] = mutable.HashMap.empty
        taskDescriptions.foreach { task =>
          val addresses = task.resources(GPU).keys.toArray
          assert(addresses.length == 1)
          assignedGpus.update(addresses(0), assignedGpus.getOrElseUpdate(addresses(0), 0) + 1)
        }
        assert(assignedGpus.toMap ===
          Map("0" -> taskNum, "1" -> taskNum, "2" -> taskNum, "3" -> taskNum))
      }
    }
  }

  test("SPARK-45527 TaskResourceProfile: the left multiple gpu resources on 1 executor " +
    "can assign to other taskset") {
    val taskCpus = 1
    val lowerGpuTaskAmount = 0.3
    val executorGpus = 4
    val executorCpus = 20

    // each tasks require 0.3 gpu
    val taskScheduler = setupScheduler(numCores = executorCpus,
      config.CPUS_PER_TASK.key -> taskCpus.toString,
      TASK_GPU_ID.amountConf -> lowerGpuTaskAmount.toString,
      EXECUTOR_GPU_ID.amountConf -> executorGpus.toString,
      config.EXECUTOR_CORES.key -> executorCpus.toString
    )
    val lowerTaskSet = FakeTask.createTaskSet(100, stageId = 1, stageAttemptId = 0,
      priority = 1, ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID)

    // each task require 0.7 gpu
    val higherGpuTaskAmount = 0.7
    val treqs = new TaskResourceRequests().cpus(1).resource(GPU, higherGpuTaskAmount)
    val rp = new TaskResourceProfile(treqs.requests)
    taskScheduler.sc.resourceProfileManager.addResourceProfile(rp)

    val higherRpTaskSet = FakeTask.createTaskSet(1000, stageId = 2, stageAttemptId = 0,
      priority = 0, rpId = rp.id)

    val workerOffers =
      IndexedSeq(
        // cpu won't be a problem
        WorkerOffer("executor0", "host0", 1000, None, new ExecutorResourcesAmounts(
          Map(GPU -> toInternalResource(Map("0" -> 1.0, "1" -> 1.0, "2" -> 1.0, "3" -> 1.0)))))
      )

    taskScheduler.submitTasks(lowerTaskSet)
    taskScheduler.submitTasks(higherRpTaskSet)

    // Initially, offer the available resources to the higher priority task set, where each task
    //      requires 0.7 GPU, so Spark can assign the GPU resources to a maximum of 4 tasks, leaving
    //      0.3 GPU available for each remaining tasks.
    // Secondly, try to offer the available resources to the lower priority task set, where each
    //      task requires 0.3 GPU, so the left available GPU resources can be offered to a maximum
    //      of 4 lower priority tasks.
    val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(8 === taskDescriptions.length)
    var index = 0
    for (tDesc <- taskDescriptions) {
      assert(tDesc.resources.contains(GPU))
      val addresses = tDesc.resources(GPU).keys.toArray.sorted
      assert(addresses.length == 1)
      assert(addresses(0) == tDesc.index.toString)
      if (index < 4) { // the first 4 tasks will grab 0.7 gpu
        assert(ResourceAmountUtils.toFractionalResource(
          tDesc.resources(GPU)(tDesc.index.toString)) == higherGpuTaskAmount)
      } else {
        assert(ResourceAmountUtils.toFractionalResource(
          tDesc.resources(GPU)(tDesc.index.toString)) == lowerGpuTaskAmount)
      }
      index += 1
    }
  }

  test("SPARK-45527 TaskResourceProfile: the left gpu resources on multiple executors " +
    "can assign to other taskset") {
    val taskCpus = 1
    val lowerTaskGpuAmount = 0.3
    val executorGpus = 4
    val executorCpus = 20

    // each tasks require 0.3 gpu
    val taskScheduler = setupScheduler(numCores = executorCpus,
      config.CPUS_PER_TASK.key -> taskCpus.toString,
      TASK_GPU_ID.amountConf -> lowerTaskGpuAmount.toString,
      EXECUTOR_GPU_ID.amountConf -> executorGpus.toString,
      config.EXECUTOR_CORES.key -> executorCpus.toString
    )
    val lowerTaskSet = FakeTask.createTaskSet(30, 1, 0, 1,
      ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID)

    // each task require 0.7 gpu
    val higherTaskGpuAmount = 0.7
    val treqs = new TaskResourceRequests().cpus(1).resource(GPU, higherTaskGpuAmount)
    val rp = new TaskResourceProfile(treqs.requests)
    taskScheduler.sc.resourceProfileManager.addResourceProfile(rp)

    val higherRpTaskSet = FakeTask.createTaskSet(50, stageId = 2, stageAttemptId = 0,
      priority = 0, rpId = rp.id)

    val workerOffers =
      IndexedSeq(
        // cpu won't be a problem
        WorkerOffer("executor0", "host0", executorCpus, None, new ExecutorResourcesAmounts(
          Map(GPU -> toInternalResource(Map("0" -> 1.0))))),
        WorkerOffer("executor1", "host1", executorCpus, None, new ExecutorResourcesAmounts(
          Map(GPU -> toInternalResource(Map("1" -> 1.0))))),
        WorkerOffer("executor2", "host2", executorCpus, None, new ExecutorResourcesAmounts(
          Map(GPU -> toInternalResource(Map("2" -> 1.0))))),
        WorkerOffer("executor3", "host3", executorCpus, None, new ExecutorResourcesAmounts(
          Map(GPU -> toInternalResource(Map("3" -> 1.0)))))
      )

    taskScheduler.submitTasks(lowerTaskSet)
    taskScheduler.submitTasks(higherRpTaskSet)

    // Initially, offer the available resources to the higher priority task set, where each task
    //      requires 0.7 GPU, so Spark can assign the GPU resources to a maximum of 4 tasks, leaving
    //      0.3 GPU available for each remaining tasks.
    // Secondly, try to offer the available resources to the lower priority task set, where each
    //      task requires 0.3 GPU, so the left available GPU resources can be offered to a maximum
    //      of 4 lower priority tasks.
    var taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    // The original taskDescriptions is like below layout
    //    Executor 0,       executor 1,          executor 2,      executor 3
    // index 0,  index 0,  index 1, index 1   index 2, index 2,  index 3, index 3
    // task_0.7, task_03  task_0.7, task_03  task_0.7, task_03  task_0.7, task_03
    // After sorting, it should be
    //   Executor 0,       executor 1,          executor 2,      executor 3
    //  index 0             index 1               index 2         index 3
    // task_0.7,            task_0.7             task_0.7,       task_0.7
    // task_03,             task_03,              task_03,       task_03
    taskDescriptions = taskDescriptions.sortBy(_.taskId)
    assert(8 === taskDescriptions.length)

    var index = 0
    val higherAssignedExecutorsGpus = ArrayBuffer[(String, String)]()
    val lowerAssignedExecutorsGpus = ArrayBuffer[(String, String)]()

    for (tDesc <- taskDescriptions) {
      assert(tDesc.resources.contains(GPU))
      val addresses = tDesc.resources(GPU).keys.toArray.sorted
      assert(addresses.length == 1)
      val address = addresses(0)


      if (index / 4 == 0) {
        higherAssignedExecutorsGpus.append((tDesc.executorId, address))
        assert(ResourceAmountUtils.toFractionalResource(tDesc.resources(GPU)(address)) ==
          higherTaskGpuAmount)
      } else {
        lowerAssignedExecutorsGpus.append((tDesc.executorId, address))
        assert(ResourceAmountUtils.toFractionalResource(tDesc.resources(GPU)(address)) ==
          lowerTaskGpuAmount)
      }
      index += 1
    }

    assert(higherAssignedExecutorsGpus.sorted ==
      ArrayBuffer(("executor0", "0"), ("executor1", "1"), ("executor2", "2"), ("executor3", "3")))
    assert(lowerAssignedExecutorsGpus.sorted ==
      ArrayBuffer(("executor0", "0"), ("executor1", "1"), ("executor2", "2"), ("executor3", "3")))
  }

  test("SPARK-45527 TaskResourceProfile: the left multiple gpu resources on 1 executor " +
    "can't assign to other taskset due to not enough gpu resource") {
    val taskCpus = 1
    val taskGpus = 0.4
    val executorGpus = 4
    val executorCpus = 4

    // each tasks require 0.4 gpu
    val taskScheduler = setupScheduler(numCores = executorCpus,
      config.CPUS_PER_TASK.key -> taskCpus.toString,
      TASK_GPU_ID.amountConf -> taskGpus.toString,
      EXECUTOR_GPU_ID.amountConf -> executorGpus.toString,
      config.EXECUTOR_CORES.key -> executorCpus.toString
    )
    val lowerTaskSet = FakeTask.createTaskSet(100, 1, 0, 1,
      ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID)

    // each task requires 0.7 gpu
    val higherTaskGpuAmount = 0.7
    val treqs = new TaskResourceRequests().cpus(1).resource(GPU, higherTaskGpuAmount)
    val rp = new TaskResourceProfile(treqs.requests)
    taskScheduler.sc.resourceProfileManager.addResourceProfile(rp)

    val higherRpTaskSet = FakeTask.createTaskSet(1000, stageId = 2, stageAttemptId = 0,
      priority = 0, rpId = rp.id)

    val workerOffers =
      IndexedSeq(
        // cpu won't be a problem
        WorkerOffer("executor0", "host0", 1000, None, new ExecutorResourcesAmounts(
          Map(GPU -> toInternalResource(Map("0" -> 1.0, "1" -> 1.0, "2" -> 1.0, "3" -> 1.0)))))
      )

    taskScheduler.submitTasks(lowerTaskSet)
    taskScheduler.submitTasks(higherRpTaskSet)

    // Initially, offer the available resources to the higher priority task set, where each task
    //      requires 0.7 GPU, so Spark can assign the GPU resources to a maximum of 4 tasks, leaving
    //      0.3 GPU available for each remaining tasks.
    // Secondly, try to offer the available resources to the lower priority task set, where each
    //      task requires 0.4 GPU, while only 0.3 gpu of each address is available, so couldn't
    //      offer any resources for the lower tasks.
    val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(4 === taskDescriptions.length)
    for (tDesc <- taskDescriptions) {
      assert(tDesc.resources.contains(GPU))
      val addresses = tDesc.resources(GPU).keys.toArray.sorted
      assert(addresses.length == 1)
      assert(addresses(0) == tDesc.index.toString)
      assert(ResourceAmountUtils.toFractionalResource(
        tDesc.resources(GPU)(tDesc.index.toString)) == higherTaskGpuAmount)
    }
  }

  test("SPARK-45527 schedule tasks for a barrier taskSet if all tasks can be launched together") {
    val taskCpus = 2
    val taskScheduler = setupSchedulerWithMaster(
      s"local[$taskCpus]",
      config.CPUS_PER_TASK.key -> taskCpus.toString)

    val numFreeCores = 3
    val workerOffers = IndexedSeq(
      WorkerOffer("executor0", "host0", numFreeCores, Some("192.168.0.101:49625")),
      WorkerOffer("executor1", "host1", numFreeCores, Some("192.168.0.101:49627")),
      WorkerOffer("executor2", "host2", numFreeCores, Some("192.168.0.101:49629")))
    val attempt1 = FakeTask.createBarrierTaskSet(3)

    // submit attempt 1, offer some resources, all tasks get launched together
    taskScheduler.submitTasks(attempt1)
    val taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
    assert(3 === taskDescriptions.length)
  }

  // 1 executor with 4 GPUS
  Seq(true, false).foreach { barrierMode =>
    val barrier = if (barrierMode) "in barrier" else ""
    Seq(1, 2, 3, 4).foreach { gpuTaskAmount =>
      test(s"SPARK-47458 GPU fraction resource should work when " +
        s"gpu task amount = ${gpuTaskAmount} $barrier") {

        val executorCpus = 10 // cpu will not limit the concurrent tasks number

        val taskScheduler = setupScheduler(numCores = executorCpus,
          config.CPUS_PER_TASK.key -> "1",
          TASK_GPU_ID.amountConf -> gpuTaskAmount.toString,
          EXECUTOR_GPU_ID.amountConf -> "4",
          config.EXECUTOR_CORES.key -> executorCpus.toString)

        val taskNum = 4 / gpuTaskAmount
        val taskSet = if (barrierMode) {
          FakeTask.createBarrierTaskSet(taskNum)
        } else {
          FakeTask.createTaskSet(10)
        }
        val resources = new ExecutorResourcesAmounts(
          Map(GPU -> toInternalResource(Map("0" -> 1.0, "1" -> 1.0, "2" -> 1.0, "3" -> 1.0))))

        val workerOffers = IndexedSeq(
          WorkerOffer("executor0", "host0", executorCpus, Some("host0"), resources)
        )

        taskScheduler.submitTasks(taskSet)
        // Launch tasks on executor that satisfies resource requirements.
        var taskDescriptions = taskScheduler.resourceOffers(workerOffers).flatten
        taskDescriptions = taskDescriptions.sortBy(t => t.index)
        assert(taskNum === taskDescriptions.length)
        assert(!failedTaskSet)

        // The key is gpuTaskAmount
        // The values are the gpu addresses of each task.
        val gpuTaskAmountToExpected = Map(
          1 -> Seq(Array("0"), Array("1"), Array("2"), Array("3")),
          2 -> Seq(Array("0", "1"), Array("2", "3")),
          3 -> Seq(Array("0", "1", "2")),
          4 -> Seq(Array("0", "1", "2", "3"))
        )

        taskDescriptions.foreach { task =>
          val taskResources = task.resources(GPU).keys.toArray.sorted
          val expected = gpuTaskAmountToExpected(gpuTaskAmount)(task.index)
          assert(taskResources sameElements expected)
        }
      }
    }
  }

  test("SPARK-56326: Streaming TaskSet with queryId in properties " +
    "uses StructuredStreamingIdAwareSchedulerLogging") {
    setupScheduler()
    val testQueryId = "test-query-id-1234"
    val testBatchId = "42"
    // Create a TaskSet with a non-null Properties containing the streaming metadata.
    val properties = new Properties()
    properties.setProperty(StructuredStreamingIdAwareSchedulerLogging.QUERY_ID_KEY, testQueryId)
    properties.setProperty(StructuredStreamingIdAwareSchedulerLogging.BATCH_ID_KEY, testBatchId)
    val taskSet = new TaskSet(Array(new FakeTask(0, 0, Nil)),
    0, 0, 0, properties, ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID, None)

    val tsm = taskScheduler.createTaskSetManager(taskSet, 1)
    assert(tsm.isInstanceOf[StructuredStreamingIdAwareSchedulerLogging])
  }

  test("SPARK-56326: Streaming TaskSet without queryId in properties " +
    "does not use StructuredStreamingIdAwareSchedulerLogging") {
    setupScheduler()
    // create task with empty properties (using FakeTask will cause null properties)
    val properties = new Properties()
    val taskSet = new TaskSet(Array(new FakeTask(0, 0, Nil)),
      0, 0, 0, properties, ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID, None)

    val tsm = taskScheduler.createTaskSetManager(taskSet, 1)

    assert(!tsm.isInstanceOf[StructuredStreamingIdAwareSchedulerLogging])
  }

  test("SPARK-56326: Streaming TaskSet with null properties " +
    "does not use StructuredStreamingIdAwareSchedulerLogging") {
    setupScheduler()
    val taskSet = FakeTask.createTaskSet(10)

    val tsm = taskScheduler.createTaskSetManager(taskSet, 1)

    assert(!tsm.isInstanceOf[StructuredStreamingIdAwareSchedulerLogging])
  }

  test("outstandingTasksForOtherWorkInProfile counts running + enqueued, excludes given stages, " +
      "and is resource-profile-scoped") {
    // Backs the pipelined-group slot admission check (DAGScheduler): it must report the OUTSTANDING
    // (running + enqueued, i.e. numTasks - tasksSuccessful) task demand of OTHER work in a given
    // resource profile, excluding the group's own member stages.
    val taskScheduler = setupScheduler()
    // Only 3 total cores, but each stage has 4 tasks -> some tasks launch, the rest stay enqueued.
    val workerOffers = IndexedSeq(
      new WorkerOffer("executor0", "host0", 2),
      new WorkerOffer("executor1", "host1", 1))

    // Stage 0 and stage 1 both in the DEFAULT profile, 4 tasks each (8 total) but only 3 cores, so
    // 3 launch and 5 remain enqueued. Distinct stageIds let us exclude one and count the other.
    taskScheduler.submitTasks(FakeTask.createTaskSet(4, stageId = 0, stageAttemptId = 0))
    taskScheduler.submitTasks(FakeTask.createTaskSet(4, stageId = 1, stageAttemptId = 0))
    val launched = taskScheduler.resourceOffers(workerOffers).flatten
    assert(launched.length === 3, "only three tasks can run (3 cores); the other five are enqueued")

    val defaultRp = ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID
    // Nothing excluded: all 8 tasks are outstanding (3 running + 5 enqueued) though only 3 run.
    // The old running-only count would have reported 3 here; outstanding demand is what can hang a
    // co-scheduled group, so it must be 8.
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 8)
    // Exclude stage 0 (as if it were the group's own member): only stage 1's 4 tasks remain.
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set(0)) === 4)
    // Exclude both: zero "other" tasks.
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set(0, 1)) === 0)
    // A DIFFERENT (non-existent here) resource profile has no outstanding tasks -- other-profile
    // load must not be charged against this profile (RP-scoping).
    val otherRpId = defaultRp + 12345
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(otherRpId, Set.empty) === 0,
      "tasks in the default profile must not be counted against a different profile")
  }

  test("outstandingTasksForOtherWorkInProfile does not double-count a zombie + live attempt") {
    // A retried/killed stage can have both a zombie (superseded) attempt and a live attempt in the
    // map at once; the live attempt re-runs the zombie's outstanding tasks, so only the live
    // attempt's demand should count. Counting both would inflate occupancy and could spuriously
    // fail a pipelined group with CONCURRENT_SCHEDULER_INSUFFICIENT_SLOT.
    val taskScheduler = setupScheduler()
    val defaultRp = ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID

    // Attempt 0 of stage 0: 4 tasks, none started. Mark it zombie (as if superseded).
    val attempt0 = FakeTask.createTaskSet(4, stageId = 0, stageAttemptId = 0)
    taskScheduler.submitTasks(attempt0)
    taskScheduler.taskSetManagerForAttempt(0, 0).get.isZombie = true

    // Attempt 1 of the SAME stage: the live retry, also 4 tasks.
    val attempt1 = FakeTask.createTaskSet(4, stageId = 0, stageAttemptId = 1)
    taskScheduler.submitTasks(attempt1)

    // Both attempts are in the map, but only the live attempt's 4 tasks are outstanding -- not 8.
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 4,
      "a zombie attempt must not be counted alongside its live retry")
    // Excluding the stage (as the group's own member) drops both attempts.
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set(0)) === 0)
  }

  test("outstandingTasksForOtherWorkInProfile counts still-running tasks of a cancelled zombie " +
      "attempt") {
    val taskScheduler = setupScheduler(numCores = 4)
    val defaultRp = ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID

    // Launch 2 of 4 tasks in stage 0, then mark it zombie (as on cancelJobGroup where one task
    // ignores kill and keeps occupying its executor core).
    val attempt0 = FakeTask.createTaskSet(4, stageId = 0, stageAttemptId = 0)
    taskScheduler.submitTasks(attempt0)
    val tsm0 = taskScheduler.taskSetManagerForAttempt(0, 0).get
    val launched = taskScheduler.resourceOffers(
      IndexedSeq(new WorkerOffer("executor0", "host0", 2))).flatten
    assert(launched.length === 2)
    tsm0.suspend()
    assert(tsm0.isZombie && tsm0.runningTasks === 2)

    // Unlaunched tasks (2) are dropped, while the 2 running tasks still occupy physical cores.
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 2)

    // Once one killed task exits, only the remaining uncooperative task is charged.
    taskScheduler.statusUpdate(launched(0).taskId, TaskState.KILLED, ByteBuffer.allocate(0))
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 1)

    // Once the last zombie task exits, occupancy returns to zero.
    taskScheduler.statusUpdate(launched(1).taskId, TaskState.KILLED, ByteBuffer.allocate(0))
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 0)
  }

  test("outstandingTasksForOtherWorkInProfile counts zombie running tasks on active executors " +
      "but excludes those on decommissioning or lost executors") {
    val taskScheduler = setupScheduler(
      config.SCHEDULER_MAX_RETAINED_REMOVED_EXECUTORS.key -> "10")
    val defaultRp = ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID

    // 4 tasks in stage 0: one runs on executor0, one runs on executor1, and two stay unlaunched.
    taskScheduler.submitTasks(FakeTask.createTaskSet(4, stageId = 0, stageAttemptId = 0))
    val tsm0 = taskScheduler.taskSetManagerForAttempt(0, 0).get
    val launched = taskScheduler.resourceOffers(
      IndexedSeq(
        new WorkerOffer("executor0", "host0", 1),
        new WorkerOffer("executor1", "host1", 1))).flatten
    assert(launched.length === 2)
    val onExec1 = launched.find(_.executorId == "executor1").get
    tsm0.suspend()
    assert(tsm0.isZombie && tsm0.runningTasks === 2)

    // Both executors are active: the 2 running zombie tasks hold counted slots, while the 2
    // unlaunched zombie tasks are not counted.
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 2)

    // executor0 starts decommissioning: its slots leave active capacity, so the zombie task
    // running on executor0 is excluded while the zombie task on active executor1 remains counted.
    taskScheduler.executorDecommission("executor0", ExecutorDecommissionInfo("drain", None))
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 1)

    // executor0 is lost with LossReasonPending: unlike a live task set, a zombie task set never
    // re-enqueues its tasks when the loss reason arrives, so executor0's zombie task stays out.
    taskScheduler.executorLost("executor0", LossReasonPending)
    assert(tsm0.runningTasksSet.exists(tid => tsm0.taskInfos(tid).executorId == "executor0"))
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 1)

    // Once the remaining zombie task on active executor1 exits and executor0's loss completes,
    // occupancy returns to zero.
    taskScheduler.statusUpdate(onExec1.taskId, TaskState.KILLED, ByteBuffer.allocate(0))
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 0)
    taskScheduler.executorLost("executor0", ExecutorProcessLost("lost"))
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 0)
  }

  test("SPARK-62875: outstandingTasksForOtherWorkInProfile leaves out tasks running on a " +
      "decommissioning executor until the executor is lost") {
    // The slot admission check compares this count with a capacity that leaves out a
    // decommissioning executor. So a task running there must not be charged: it holds none of the
    // slots that the capacity counts.
    // Keep the decommission state of a removed executor (dropped at once by default), so that a
    // count keyed on that state, not on the executors this scheduler tracks, fails below.
    val taskScheduler = setupScheduler(
      config.SCHEDULER_MAX_RETAINED_REMOVED_EXECUTORS.key -> "10")
    val defaultRp = ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID
    // 4 tasks and 3 cores: two tasks run on executor0, one on executor1, and one stays enqueued.
    val workerOffers = IndexedSeq(
      new WorkerOffer("executor0", "host0", 2),
      new WorkerOffer("executor1", "host1", 1))
    taskScheduler.submitTasks(FakeTask.createTaskSet(4, stageId = 0, stageAttemptId = 0))
    val launched = taskScheduler.resourceOffers(workerOffers).flatten
    assert(launched.count(_.executorId == "executor0") === 2)
    assert(launched.count(_.executorId == "executor1") === 1)
    // No executor is decommissioning, so all 4 tasks are charged: 3 running and 1 enqueued.
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 4)

    // executor0 starts decommissioning. Its two tasks are left out, so only the task on executor1
    // and the enqueued task are charged: 4 - 2 = 2.
    taskScheduler.executorDecommission("executor0", ExecutorDecommissionInfo("test", None))
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 2)

    // executor1 starts decommissioning too, while executor0 still is. The tasks on both are left
    // out, so only the enqueued task is charged: 4 - 2 - 1 = 1. A count that leaves out the tasks
    // of only one decommissioning executor would give 2 or 3.
    taskScheduler.executorDecommission("executor1", ExecutorDecommissionInfo("test", None))
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 1)

    // The loss of executor0 is reported before its reason is known. Its two tasks will be
    // enqueued again when the reason arrives, so they are charged again from now on. executor1
    // is still decommissioning, so its task stays left out: 4 - 1 = 3.
    taskScheduler.executorLost("executor0", LossReasonPending)
    // The next count catches a count keyed on the retained decommission state only while
    // executor0's decommission state is on record and its two tasks still run in the task set.
    assert(taskScheduler.getExecutorDecommissionState("executor0").isDefined)
    val tsm = taskScheduler.taskSetManagerForAttempt(0, 0).get
    assert(tsm.runningTasksSet.count(tid => tsm.taskInfos(tid).executorId == "executor0") === 2)
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 3)

    // The reason arrives, and the two tasks are enqueued again. Three tasks are now enqueued, and
    // the task on executor1 stays left out: 4 - 1 = 3.
    taskScheduler.executorLost("executor0", ExecutorProcessLost("test"))
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 3)
  }

  for (coarseGrained <- Seq(true, false)) {
    val backendName = if (coarseGrained) "coarse-grained backend" else "non-coarse-grained backend"
    test(s"outstandingTasksForOtherWorkInProfile accounts for exclusions on $backendName") {
      val clock = new ManualClock()
      val scheduler = setupSchedulerForExclusionAccounting(coarseGrained, clock)
      val tracker = scheduler.healthTrackerOpt.get
      val defaultRp = ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID
      scheduler.submitTasks(FakeTask.createTaskSet(1, stageId = 0, stageAttemptId = 0))
      val offers = IndexedSeq(WorkerOffer("executor0", "host0", 1))
      assert(scheduler.resourceOffers(offers).flatten.size === 1)
      assert(scheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 1)

      excludeExecutorForAccounting(scheduler)
      val expected = if (coarseGrained) 0 else 1
      assert(scheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === expected)

      clock.advance(tracker.EXCLUDE_ON_FAILURE_TIMEOUT_MILLIS + 1)
      scheduler.synchronized {
        tracker.applyExcludeOnFailureTimeout()
      }
      assert(scheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 1)
    }
  }

  test("outstandingTasksForOtherWorkInProfile drops zombie tasks on excluded executors") {
    val scheduler = setupSchedulerForExclusionAccounting(coarseGrained = true)
    val defaultRp = ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID
    scheduler.submitTasks(FakeTask.createTaskSet(2, stageId = 0, stageAttemptId = 0))
    val launched = scheduler.resourceOffers(IndexedSeq(WorkerOffer("executor0", "host0", 1)))
      .flatten
    assert(launched.size === 1)
    val attempt = scheduler.taskSetManagerForAttempt(0, 0).get
    attempt.suspend()
    assert(attempt.isZombie && attempt.runningTasks === 1)
    assert(scheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 1)

    excludeExecutorForAccounting(scheduler)
    assert(scheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 0)
  }

  test("outstandingTasksForOtherWorkInProfile drops completed copies on excluded executors") {
    val scheduler = setupSchedulerForExclusionAccounting(coarseGrained = true)
    val defaultRp = ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID
    scheduler.submitTasks(FakeTask.createTaskSet(2, stageId = 0, stageAttemptId = 0))
    val launched = scheduler.resourceOffers(IndexedSeq(WorkerOffer("executor0", "host0", 1)))
      .flatten
    assert(launched.size === 1)
    val copy = launched.head
    val attempt = scheduler.taskSetManagerForAttempt(0, 0).get
    scheduler.notifyPartitionCompletion(0, attempt.tasks(copy.index).partitionId)
    eventually(timeout(10.seconds), interval(10.milliseconds)) {
      assert(attempt.successful(copy.index))
    }
    assert(!attempt.isZombie && attempt.runningTasksSet.contains(copy.taskId))
    assert(scheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 2)

    excludeExecutorForAccounting(scheduler)
    // Only the unlaunched partition still needs a counted slot.
    assert(scheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 1)
  }

  private def setupSchedulerForExclusionAccounting(
      coarseGrained: Boolean,
      clock: ManualClock = new ManualClock()): TaskSchedulerImpl = {
    val conf = new SparkConf()
      .set(config.CPUS_PER_TASK, BigDecimal(1))
      .set(config.EXCLUDE_ON_FAILURE_ENABLED, true)
      .set(config.EXCLUDE_ON_FAILURE_FETCH_FAILURE_ENABLED, true)
      .set(config.EXCLUDE_ON_FAILURE_KILL_ENABLED, false)
      .set(config.SHUFFLE_SERVICE_ENABLED, false)
    sc = new SparkContext("local", "TaskSchedulerImplSuite", conf)
    val tracker = new HealthTracker(sc.listenerBus, sc.conf, None, clock)
    taskScheduler = new TaskSchedulerImpl(sc, sc.conf.get(config.TASK_MAX_FAILURES))
    // Supply offers directly without starting a coarse-grained backend or its RPC endpoint.
    val backend = if (coarseGrained) {
      mock[CoarseGrainedSchedulerBackend]
    } else {
      new FakeSchedulerBackend
    }
    setupHelper(backend)
    taskScheduler.healthTrackerOpt = Some(tracker)
    taskScheduler
  }

  private def excludeExecutorForAccounting(scheduler: TaskSchedulerImpl): Unit =
    scheduler.synchronized {
      val tracker = scheduler.healthTrackerOpt.get
      tracker.updateExcludedForFetchFailure("host0", "executor0")
      assert(tracker.isExecutorExcluded("executor0") && scheduler.isExecutorAlive("executor0"))
    }

  test("SPARK-62875: outstandingTasksForOtherWorkInProfile leaves out only the tasks it would " +
      "have counted when an executor decommissions") {
    // executor0 runs a task of an excluded stage, a still-running task of a zombie attempt (which
    // also has an unlaunched task), and a task of another resource profile. In defaultRp only the
    // zombie attempt's actively running task on executor0 is part of the count while executor0 is
    // alive, so when executor0 starts decommissioning only that one task leaves the count -- tasks
    // of the excluded stage, unlaunched zombie tasks and the other profile must not be subtracted.
    val taskScheduler = setupScheduler()
    val defaultRp = ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID
    // Only a task-only resource profile can share an executor with the default profile.
    val otherRp = new TaskResourceProfile(new TaskResourceRequests().cpus(1).requests)
    taskScheduler.sc.resourceProfileManager.addResourceProfile(otherRp)
    def offer(executorId: String, cores: Int): Seq[TaskDescription] = {
      val host = "host" + executorId.last
      taskScheduler.resourceOffers(IndexedSeq(new WorkerOffer(executorId, host, cores))).flatten
    }

    // Stage 0, which the caller excludes: one task on executor0.
    taskScheduler.submitTasks(FakeTask.createTaskSet(1, stageId = 0, stageAttemptId = 0))
    assert(offer("executor0", 1).length === 1)
    // Stage 1, attempt 0: two tasks, one running on executor0 and one unlaunched, then zombie.
    taskScheduler.submitTasks(FakeTask.createTaskSet(2, stageId = 1, stageAttemptId = 0))
    assert(offer("executor0", 1).length === 1)
    taskScheduler.taskSetManagerForAttempt(1, 0).get.isZombie = true
    // Stage 2, in the other resource profile: one task on executor0.
    taskScheduler.submitTasks(FakeTask.createTaskSet(1, stageId = 2, stageAttemptId = 0,
      priority = 0, rpId = otherRp.id))
    assert(offer("executor0", 1).length === 1)
    // Live work elsewhere: the live attempt of stage 1 has one task on executor1, and stage 3 has
    // one task on executor1 and one enqueued task.
    taskScheduler.submitTasks(FakeTask.createTaskSet(1, stageId = 1, stageAttemptId = 1))
    taskScheduler.submitTasks(FakeTask.createTaskSet(2, stageId = 3, stageAttemptId = 0))
    assert(offer("executor1", 2).length === 2)

    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set(0)) === 4)
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(otherRp.id, Set.empty) === 1)

    taskScheduler.executorDecommission("executor0", ExecutorDecommissionInfo("test", None))
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set(0)) === 3,
      "only the zombie attempt's running task on executor0 leaves the count; tasks of an " +
        "excluded stage, unlaunched zombie tasks or another profile must not be subtracted")
    // The other profile's only task runs on the decommissioning executor.
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(otherRp.id, Set.empty) === 0)
  }

  test("SPARK-62875: outstandingTasksForOtherWorkInProfile counts a task again when it fails " +
      "or is killed on a decommissioning executor") {
    val taskScheduler = setupScheduler()
    val defaultRp = ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID
    taskScheduler.submitTasks(FakeTask.createTaskSet(2, stageId = 0, stageAttemptId = 0))
    val launched = taskScheduler.resourceOffers(
      IndexedSeq(new WorkerOffer("executor0", "host0", 2))).flatten
    assert(launched.length === 2)
    val tsm = taskScheduler.taskSetManagerForAttempt(0, 0).get

    taskScheduler.executorDecommission("executor0", ExecutorDecommissionInfo("test", None))
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 0)

    // A task that fails on the still-decommissioning executor is enqueued again, so it needs a
    // slot on another executor.
    failTask(launched(0).taskId, TaskState.FAILED, TaskResultLost, tsm)
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 1)
    // The same holds for a task that is killed there.
    failTask(launched(1).taskId, TaskState.KILLED, TaskKilled("test"), tsm)
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 2)
  }

  test("SPARK-62875: outstandingTasksForOtherWorkInProfile does not subtract a task twice when " +
      "another attempt completes it while its copy runs on a decommissioning executor") {
    val taskScheduler = setupScheduler()
    val defaultRp = ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID
    // 4 tasks: one runs on executor0, two run on executor1, and one stays enqueued. The count
    // stays above zero throughout, so a second subtraction cannot hide behind the clamp at zero.
    taskScheduler.submitTasks(FakeTask.createTaskSet(4, stageId = 0, stageAttemptId = 0))
    val onExecutor0 = taskScheduler.resourceOffers(
      IndexedSeq(new WorkerOffer("executor0", "host0", 1))).flatten
    assert(onExecutor0.length === 1)
    val onExecutor1 = taskScheduler.resourceOffers(
      IndexedSeq(new WorkerOffer("executor1", "host1", 2))).flatten
    assert(onExecutor1.length === 2)
    val tsm = taskScheduler.taskSetManagerForAttempt(0, 0).get
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 4)

    taskScheduler.executorDecommission("executor0", ExecutorDecommissionInfo("test", None))
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 3)

    // Another attempt of the stage completes the partition of the task on executor0. The task set
    // now counts that task as successful, while its copy is still running on executor0.
    val index = onExecutor0.head.index
    taskScheduler.notifyPartitionCompletion(0, tsm.tasks(index).partitionId)
    eventually(timeout(10.seconds), interval(10.milliseconds)) {
      assert(tsm.successful(index))
    }
    assert(tsm.runningTasksSet.contains(onExecutor0.head.taskId))
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 3,
      "the completed task left the count once; its running copy must not be subtracted again")

    // If another attempt also completes a partition whose copy is still running on active
    // executor1, that running copy continues to occupy a counted slot until it exits.
    val activeIndex = onExecutor1.head.index
    taskScheduler.notifyPartitionCompletion(0, tsm.tasks(activeIndex).partitionId)
    eventually(timeout(10.seconds), interval(10.milliseconds)) {
      assert(tsm.successful(activeIndex))
    }
    assert(tsm.runningTasksSet.contains(onExecutor1.head.taskId))
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 3)
    taskScheduler.statusUpdate(onExecutor1.head.taskId, TaskState.KILLED, ByteBuffer.allocate(0))
    assert(taskScheduler.outstandingTasksForOtherWorkInProfile(defaultRp, Set.empty) === 2)
  }

  /**
   * A TaskSet marked as a pipelined-group member. FakeTask.createTaskSet always leaves
   * `isPipelined` at its default (false), so build the TaskSet directly here.
   */
  private def pipelinedTaskSet(numTasks: Int, stageId: Int, stageAttemptId: Int = 0): TaskSet = {
    val tasks = Array.tabulate[Task[_]](numTasks)(i => new FakeTask(stageId, i, Nil))
    new TaskSet(tasks, stageId, stageAttemptId, priority = 0, null,
      ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID, None, isPipelined = true)
  }

  test("SPARK-58913: hasPipelinedTaskSets is true only while a pipelined-group member is live") {
    val taskScheduler = setupScheduler()
    assert(!taskScheduler.hasPipelinedTaskSets, "no task set has been submitted yet")

    // A regular task set leaves isPipelined at false and must not register as a group member.
    taskScheduler.submitTasks(FakeTask.createTaskSet(2, stageId = 0, stageAttemptId = 0))
    assert(!taskScheduler.hasPipelinedTaskSets,
      "a regular task set is not a pipelined-group member")

    // One pipelined member anywhere in the map is enough, even next to regular task sets.
    taskScheduler.submitTasks(pipelinedTaskSet(2, stageId = 1))
    assert(taskScheduler.hasPipelinedTaskSets,
      "a live pipelined task set must be reported even alongside regular ones")
  }

  test("SPARK-58913: hasPipelinedTaskSets ignores zombie attempts") {
    // A zombie (superseded by a retry/kill) attempt no longer schedules tasks, so a stale pipelined
    // attempt left in the map must not make the scheduler look like a group is still in flight.
    val taskScheduler = setupScheduler()
    taskScheduler.submitTasks(pipelinedTaskSet(2, stageId = 0, stageAttemptId = 0))
    assert(taskScheduler.hasPipelinedTaskSets)

    taskScheduler.taskSetManagerForAttempt(0, 0).get.isZombie = true
    assert(!taskScheduler.hasPipelinedTaskSets,
      "a zombie pipelined attempt must not count as a live group member")

    // The live retry of the same stage is a group member again.
    taskScheduler.submitTasks(pipelinedTaskSet(2, stageId = 0, stageAttemptId = 1))
    assert(taskScheduler.hasPipelinedTaskSets,
      "the live retry attempt must be reported even though the zombie attempt is skipped")
  }

  test("SPARK-58913: hasPipelinedTaskSets is false once every member's task set has finished") {
    // The task scheduler drops a task set once it finishes, so the flag goes false at that point
    // even though the job that owns the group is not done yet (the DAGScheduler has still to
    // process the final completion). This is the documented narrowing of the task-scheduler view.
    val taskScheduler = setupScheduler()
    taskScheduler.submitTasks(pipelinedTaskSet(1, stageId = 0, stageAttemptId = 0))
    assert(taskScheduler.hasPipelinedTaskSets)

    val tsm = taskScheduler.taskSetManagerForAttempt(0, 0).get
    taskScheduler.taskSetFinished(tsm)
    assert(!taskScheduler.hasPipelinedTaskSets,
      "a finished task set is no longer held by the task scheduler")
  }

  for (state <- Seq(TaskState.FINISHED, TaskState.FAILED)) {
    test(s"SPARK-63032: pending executor loss preserves a queued pipelined $state status") {
      val scheduler = setupScheduler()
      scheduler.submitTasks(pipelinedTaskSet(1, stageId = 0))
      val tsm = scheduler.taskSetManagerForAttempt(0, 0).get
      val task = scheduler.resourceOffers(IndexedSeq(WorkerOffer("exec", "host", 1))).flatten.head
      val serializer = sc.env.closureSerializer.newInstance()
      val data = if (state == TaskState.FINISHED) {
        val value = sc.env.serializer.newInstance().serialize(42)
        serializer.serialize(new DirectTaskResult[Int](value, Nil, Array.emptyLongArray))
      } else {
        val error = new SparkException("USER_RAISED_EXCEPTION", Map("errorMessage" -> "bad"), null)
        serializer.serialize(new ExceptionFailure(error, Nil))
      }

      // The result getter needs this lock to apply the decoded status to TaskInfo.
      scheduler.synchronized {
        scheduler.statusUpdate(task.taskId, state, data)
        assert(tsm.taskInfos(task.taskId).running)
        scheduler.executorLost(task.executorId, LossReasonPending)
        assert(!failedTaskSet)
        assert(!scheduler.hasLostExecutorWithLiveTask(Set(0)))
        scheduler.executorLost(task.executorId, ExecutorKilled)
        assert(!failedTaskSet)
      }

      eventually(timeout(10.seconds)) {
        assert(scheduler.taskSetManagerForAttempt(0, 0).isEmpty)
      }
      // Neither a direct result nor a decoded user failure should keep a peer waiting.
      assert(scheduler.classifyPipelinedFailure(Set(0), Some(StageFailed(0, "peer", None))) ==
        PipelinedFailure.PlainFailure)
      if (state == TaskState.FINISHED) {
        assert(tsm.tasksSuccessful == 1)
        assert(!failedTaskSet)
      } else {
        checkError(
          exception = failedTaskSetException.get.asInstanceOf[SparkException],
          condition = "USER_RAISED_EXCEPTION",
          parameters = Map("errorMessage" -> "bad"))
      }
    }
  }

  private def submitPipelinedJob(
      numProducers: Int,
      rdd: MyRDD = null,
      producerStageId: Int = 0): (JobWaiter[Unit], TaskSetManager) = {
    val input = Option(rdd).getOrElse(new MyRDD(sc, numProducers, Nil))
    val dep = new PipelinedShuffleDependency(input, new HashPartitioner(1))
    val job = dagScheduler.submitJob[(Int, Int), Unit](
      new MyRDD(sc, 1, List(dep)), (_, _) => (), Seq(0), sc.getCallSite(), (_, _) => (),
      new Properties())
    val producer = eventually(timeout(10.seconds)) {
      // Wait for the co-scheduled consumer stage too so its submission does not race the test.
      taskScheduler.taskSetManagerForAttempt(producerStageId + 1, 0).get
      taskScheduler.taskSetManagerForAttempt(producerStageId, 0).get
    }
    (job, producer)
  }

  private def checkPipelinedGroupLost(job: JobWaiter[Unit], tsm: TaskSetManager): Unit = {
    // Deliver the failure captured by setupHelper only after the loss has been handled.
    dagScheduler.eventProcessLoop.post(
      TaskSetFailed(tsm.taskSet, failedTaskSetReason, failedTaskSetException))
    val failure = ThreadUtils.awaitResult(job.completionFuture.failed, 10.seconds)
    assert(failure.isInstanceOf[PipelinedGroupLostException], s"Unexpected job failure: $failure")
  }

  for (reason <- Seq(LossReasonPending, ExecutorKilled)) {
    test(s"SPARK-63032: pipelined executor loss after a peer made the set a zombie: $reason") {
      val scheduler = setupScheduler(numCores = 3)
      val (job, tsm) = submitPipelinedJob(numProducers = 2)
      val tasks = scheduler.resourceOffers(
        IndexedSeq(WorkerOffer("A", "hostA", 1), WorkerOffer("B", "hostB", 1))).flatten
      val peer = tasks.find(_.executorId == "B").get
      val data = sc.env.closureSerializer.newInstance().serialize(
        new ExceptionFailure(new IOException("Connection reset by peer"), Nil))
      scheduler.statusUpdate(peer.taskId, TaskState.FAILED, data)
      eventually(timeout(10.seconds)) {
        scheduler.synchronized {
          assert(tsm.isZombie)
          assert(failedTaskSetException.exists(_.isInstanceOf[IOException]))
        }
      }

      scheduler.executorLost("A", reason)
      assert(failedTaskSetException.exists(_.isInstanceOf[IOException]))
      val producer = tasks.find(_.executorId == "A").get
      assert(tsm.taskInfos(producer.taskId).running == (reason == LossReasonPending))
      checkPipelinedGroupLost(job, tsm)
    }
  }

  test("SPARK-63032: queued ExecutorLostFailure on a pipelined zombie preserves the loss") {
    val scheduler = setupScheduler(numCores = 3)
    val (job, tsm) = submitPipelinedJob(numProducers = 2)
    val tasks = scheduler.resourceOffers(
      IndexedSeq(WorkerOffer("A", "hostA", 1), WorkerOffer("B", "hostB", 1))).flatten
    val producer = tasks.find(_.executorId == "A").get
    val peer = tasks.find(_.executorId == "B").get
    val error = new IOException("Connection reset by peer")
    val loss = ExecutorLostFailure("A", exitCausedByApp = false, Some(ExecutorKilled.toString))
    scheduler.synchronized {
      scheduler.statusUpdate(producer.taskId, TaskState.FAILED,
        sc.env.closureSerializer.newInstance().serialize(loss))
      failTask(peer.taskId, TaskState.FAILED, new ExceptionFailure(error, Nil), tsm)
      assert(tsm.isZombie)
    }
    eventually(timeout(10.seconds)) {
      scheduler.synchronized {
        assert(tsm.taskInfos(producer.taskId).finished)
      }
    }
    assert(failedTaskSetException.contains(error))
    checkPipelinedGroupLost(job, tsm)
  }

  for (liveExecutor <- Seq(false, true); zombie <- Seq(false, true)) {
    test(s"SPARK-63032: pipelined TaskResultLost, live executor=$liveExecutor, zombie=$zombie") {
      val numProducers = if (zombie) 2 else 1
      val scheduler = setupScheduler(numCores = numProducers + 1)
      val (job, tsm) = submitPipelinedJob(numProducers)
      val offers = IndexedSeq(WorkerOffer("A", "hostA", 1), WorkerOffer("B", "hostB", 1))
      val tasks = scheduler.resourceOffers(offers.take(numProducers)).flatten
      val producer = tasks.find(_.executorId == "A").get
      val result = IndirectTaskResult(TaskResultBlockId(producer.taskId), 1L)
      val data = sc.env.closureSerializer.newInstance().serialize(result)
      val error = new IOException("Connection reset by peer")

      // Hold the getter before classification. A flushed block need not imply executor loss.
      scheduler.synchronized {
        scheduler.statusUpdate(producer.taskId, TaskState.FINISHED, data)
        if (!liveExecutor) {
          scheduler.executorLost(producer.executorId, LossReasonPending)
          if (!zombie) scheduler.executorLost(producer.executorId, ExecutorKilled)
        }
        assert(!failedTaskSet)
        if (zombie) {
          val peer = tasks.find(_.executorId == "B").get
          failTask(peer.taskId, TaskState.FAILED, new ExceptionFailure(error, Nil), tsm)
        }
        assert(tsm.isZombie == zombie)
        assert(tsm.taskInfos(producer.taskId).running)
        assert(!scheduler.hasLostExecutorWithLiveTask(Set(tsm.stageId)))
      }
      // A peer can retire the manager before the getter reports the missing block.
      eventually(timeout(10.seconds)) {
        scheduler.synchronized {
          assert(tsm.taskInfos(producer.taskId).finished)
          assert(scheduler.taskSetManagerForAttempt(tsm.stageId, 0).isEmpty)
        }
      }
      assert(scheduler.isExecutorAlive(producer.executorId) == liveExecutor)
      if (zombie) {
        assert(failedTaskSetException.contains(error))
      } else {
        assert(failedTaskSetReason.contains(TaskResultLost.toErrorString))
        assert(failedTaskSetException.exists(_.isInstanceOf[PipelinedGroupLostException]))
      }
      checkPipelinedGroupLost(job, tsm)
    }
  }

  for (beforeCallback <- Seq(false, true)) {
    test("SPARK-63032: DAG processes a pipelined peer failure during an indirect result fetch " +
        s"(before getting-result callback: $beforeCallback)") {
      checkPeerFailureDuringFetch(beforeCallback)
    }
  }

  test("SPARK-63032: pipelined peer failure during a fetch on an executor pending removal") {
    checkPeerFailureDuringFetch(beforeCallback = true, pendingRemoval = true)
  }

  test("SPARK-63032: pipelined peer failure with X queued and Y finishing an indirect fetch") {
    val conf = new SparkConf().set("spark.resultGetter.threads", "3")
    sc = new SparkContext("local[4]", "TaskSchedulerImplSuite", conf)
    val classifyX = new CountDownLatch(1)
    val fetchingY = new CountDownLatch(1)
    val resumeY = new CountDownLatch(1)
    val succeededY = new CountDownLatch(1)
    @volatile var xId = -1L
    taskScheduler = new TaskSchedulerImpl(sc) {
      override private[scheduler] def classifyPipelinedResult(
          stageId: Int, tid: Long, indirect: Boolean): Unit = {
        if (tid == xId) assert(classifyX.await(30, TimeUnit.SECONDS))
        super.classifyPipelinedResult(stageId, tid, indirect)
      }

      override def handleTaskGettingResult(tsm: TaskSetManager, tid: Long): Unit = {
        super.handleTaskGettingResult(tsm, tid)
        if (tid != xId) {
          fetchingY.countDown()
          assert(resumeY.await(30, TimeUnit.SECONDS))
        }
      }

      override def handleSuccessfulTask(
          tsm: TaskSetManager, tid: Long, result: DirectTaskResult[_]): Unit = {
        super.handleSuccessfulTask(tsm, tid, result)
        succeededY.countDown()
      }
    }
    val backend = new FakeActiveBackend()
    taskScheduler.initialize(backend)
    // abortStage stamps the stage completion time between the former defer and loss checks.
    // Once it has seen Y inactive, let Y succeed at precisely that point, with X still queued.
    val sawInactiveY = new AtomicBoolean(false)
    val clock = new ManualClock() {
      override def getTimeMillis(): Long = {
        if (sawInactiveY.compareAndSet(true, false)) {
          resumeY.countDown()
          assert(succeededY.await(10, TimeUnit.SECONDS))
        }
        super.getTimeMillis()
      }
    }
    dagScheduler = new DAGScheduler(sc, taskScheduler, sc.listenerBus,
      sc.env.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster], sc.env.blockManager.master,
      sc.env, clock)
    val (job, tsm) = submitPipelinedJob(numProducers = 3)
    val tasks = taskScheduler.resourceOffers(
      IndexedSeq("X", "Y", "peer").map(id => WorkerOffer(id, s"host$id", 1))).flatten
    xId = tasks.find(_.executorId == "X").get.taskId
    val yId = tasks.find(_.executorId == "Y").get.taskId
    val peer = tasks.find(_.executorId == "peer").get
    val serializer = sc.env.closureSerializer.newInstance()
    val block = TaskResultBlockId(yId)
    val status = MapStatus(sc.env.blockManager.blockManagerId, Array(1L), yId)
    val value = sc.env.serializer.newInstance().serialize(status)
    val bytes = serializer.serialize(
      new DirectTaskResult[MapStatus](value, Nil, Array.emptyLongArray))
    assert(sc.env.blockManager.putBytes[Byte](
      block, new ChunkedByteBuffer(bytes), StorageLevel.MEMORY_ONLY_SER))
    try {
      taskScheduler.statusUpdate(xId, TaskState.FINISHED,
        serializer.serialize(IndirectTaskResult(TaskResultBlockId(xId), 1L)))
      taskScheduler.statusUpdate(yId, TaskState.FINISHED,
        serializer.serialize(IndirectTaskResult(block, bytes.remaining().toLong)))
      assert(fetchingY.await(10, TimeUnit.SECONDS))
      backend.markInactive("X")
      backend.onActiveCheck = id => if (id == "Y") sawInactiveY.set(true)
      backend.markInactive("Y")
      val error = new IOException("Connection reset by peer")
      taskScheduler.statusUpdate(peer.taskId, TaskState.FAILED,
        serializer.serialize(new ExceptionFailure(error, Nil)))
      val failure = ThreadUtils.awaitResult(job.completionFuture.failed, 10.seconds)
      assert(succeededY.getCount == 0)
      assert(tsm.taskInfos(xId).running)
      assert(failure.isInstanceOf[PipelinedGroupLostException], s"Unexpected job failure: $failure")
      assert(failure.getCause.getMessage == error.getMessage)
    } finally {
      resumeY.countDown()
      classifyX.countDown()
    }
    eventually(timeout(10.seconds)) {
      taskScheduler.synchronized { assert(tsm.taskInfos(xId).finished) }
    }
  }

  // Model killExecutors marking an executor inactive before the scheduler sees a disconnect,
  // without mutating Mockito stubs while background scheduler or getter threads call the backend.
  private class FakeActiveBackend extends FakeSchedulerBackend with ExecutorAllocationClient {
    private val inactive = ConcurrentHashMap.newKeySet[String]()
    val activeChecks = new AtomicInteger(0)
    @volatile var onActiveCheck: String => Unit = _ => ()

    def markInactive(executorId: String): Unit = inactive.add(executorId)

    override def isExecutorActive(id: String): Boolean = {
      activeChecks.incrementAndGet()
      onActiveCheck(id)
      !inactive.contains(id)
    }

    override def killTask(
        taskId: Long,
        executorId: String,
        interruptThread: Boolean,
        reason: String): Unit = ()
    override private[spark] def getExecutorIds(): Seq[String] = Seq.empty
    override private[spark] def requestTotalExecutors(
        resourceProfileIdToNumExecutors: Map[Int, Int],
        numLocalityAwareTasksPerResourceProfileId: Map[Int, Int],
        hostToLocalTaskCount: Map[Int, Map[String, Int]]): Boolean = false
    override def requestExecutors(numAdditionalExecutors: Int): Boolean = false
    override def killExecutors(
        executorIds: Seq[String],
        adjustTargetNumExecutors: Boolean,
        countFailures: Boolean,
        force: Boolean): Seq[String] = Seq.empty
    override def decommissionExecutorsOnHost(host: String): Boolean = false
    override def killExecutorsOnHost(host: String): Boolean = false
  }

  private def checkPeerFailureDuringFetch(
      beforeCallback: Boolean,
      pendingRemoval: Boolean = false): Unit = {
    val conf = new SparkConf().set("spark.resultGetter.threads", "2")
    sc = new SparkContext("local[3]", "TaskSchedulerImplSuite", conf)
    val fetching = new CountDownLatch(1)
    val resume = new CountDownLatch(1)
    taskScheduler = new TaskSchedulerImpl(sc) {
      override def handleTaskGettingResult(tsm: TaskSetManager, tid: Long): Unit = {
        if (!beforeCallback) super.handleTaskGettingResult(tsm, tid)
        // Pause the getter before getRemoteBytes, without holding the scheduler lock.
        fetching.countDown()
        assert(resume.await(30, TimeUnit.SECONDS))
        if (beforeCallback) super.handleTaskGettingResult(tsm, tid)
      }
    }
    val backend = new FakeActiveBackend()
    taskScheduler.initialize(backend)
    // Unlike setupHelper, let the event loop process TaskSetFailed as soon as B fails.
    dagScheduler = new DAGScheduler(sc, taskScheduler)
    val (job, tsm) = submitPipelinedJob(numProducers = 2)
    val tasks = taskScheduler.resourceOffers(
      IndexedSeq(WorkerOffer("A", "hostA", 1), WorkerOffer("B", "hostB", 1))).flatten
    val producer = tasks.find(_.executorId == "A").get
    val peer = tasks.find(_.executorId == "B").get
    val result = IndirectTaskResult(TaskResultBlockId(producer.taskId), 1L)
    val serializer = sc.env.closureSerializer.newInstance()
    val ends = new LinkedBlockingQueue[TaskEndReason]()
    sc.addSparkListener(new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit = {
        if (event.taskInfo.taskId == producer.taskId) ends.add(event.reason)
      }
    })

    try {
      taskScheduler.statusUpdate(producer.taskId, TaskState.FINISHED, serializer.serialize(result))
      assert(fetching.await(10, TimeUnit.SECONDS))
      if (pendingRemoval) {
        backend.markInactive(producer.executorId)
        assert(taskScheduler.isExecutorAlive(producer.executorId))
      } else {
        taskScheduler.executorLost(producer.executorId, LossReasonPending)
      }
      assert(!tsm.isZombie)
      val error = new IOException("Connection reset by peer")
      taskScheduler.statusUpdate(peer.taskId, TaskState.FAILED,
        serializer.serialize(new ExceptionFailure(error, Nil)))
      val failure = ThreadUtils.awaitResult(job.completionFuture.failed, 10.seconds)
      assert(failure.isInstanceOf[PipelinedGroupLostException], s"Unexpected job failure: $failure")
      assert(failure.getCause.isInstanceOf[IOException])
      assert(failure.getCause.getMessage == error.getMessage)
    } finally {
      resume.countDown()
    }
    assert(ends.poll(10, TimeUnit.SECONDS) == TaskResultLost)
    assert(!taskScheduler.hasLostExecutorWithLiveTask(Set(tsm.taskSet.stageId)))
  }

  private def trackPeerFailure(): CountDownLatch = {
    val processed = new CountDownLatch(1)
    dagScheduler = new DAGScheduler(sc, taskScheduler) {
      override private[scheduler] def handleTaskSetFailed(
          taskSet: TaskSet,
          reason: String,
          exception: Option[Throwable]): Unit = {
        super.handleTaskSetFailed(taskSet, reason, exception)
        processed.countDown()
      }
    }
    processed
  }

  for (queuedReason <- Seq(ExecutorShutdownFailure("A"), UnknownReason)) {
    test(s"SPARK-63032: pipelined peer failure while FAILED is pending: $queuedReason") {
      val conf = new SparkConf().set("spark.resultGetter.threads", "2")
      sc = new SparkContext("local[3]", "TaskSchedulerImplSuite", conf)
      val resume = new CountDownLatch(1)
      taskScheduler = new TaskSchedulerImpl(sc) {
        override def handleFailedTask(
            tsm: TaskSetManager,
            tid: Long,
            state: TaskState.TaskState,
            reason: TaskFailedReason): Unit = {
          if (reason == queuedReason) assert(resume.await(30, TimeUnit.SECONDS))
          super.handleFailedTask(tsm, tid, state, reason)
        }
      }
      taskScheduler.initialize(new FakeSchedulerBackend)
      val peerProcessed = trackPeerFailure()
      val (job, tsm) = submitPipelinedJob(numProducers = 2)
      val tasks = taskScheduler.resourceOffers(
        IndexedSeq(WorkerOffer("A", "hostA", 1), WorkerOffer("B", "hostB", 1))).flatten
      val producer = tasks.find(_.executorId == "A").get
      val peer = tasks.find(_.executorId == "B").get
      val serializer = sc.env.closureSerializer.newInstance()
      val error = new IOException("Connection reset by peer")
      try {
        taskScheduler.statusUpdate(producer.taskId, TaskState.FAILED,
          serializer.serialize(queuedReason))
        taskScheduler.executorLost(producer.executorId, LossReasonPending)
        taskScheduler.statusUpdate(peer.taskId, TaskState.FAILED,
          serializer.serialize(new ExceptionFailure(error, Nil)))
        assert(peerProcessed.await(10, TimeUnit.SECONDS))
        assert(tsm.isZombie)
        assert(!job.completionFuture.isCompleted)
      } finally {
        resume.countDown()
      }
      val failure = ThreadUtils.awaitResult(job.completionFuture.failed, 10.seconds)
      assert(failure.isInstanceOf[PipelinedGroupLostException] ==
        queuedReason.isInstanceOf[ExecutorShutdownFailure])
      assert(failure.getCause.isInstanceOf[IOException])
      assert(failure.getCause.getMessage == error.getMessage)
    }
  }

  for {
    indirectResult <- Seq(false, true)
    crossStage <- Seq(false, true)
    pendingRemoval <- Seq(false, true)
  } {
    test("SPARK-63032: pipelined peer failure before classification, " +
        s"indirect=$indirectResult, crossStage=$crossStage, pending removal=$pendingRemoval") {
      val conf = new SparkConf().set("spark.resultGetter.threads", "2")
      sc = new SparkContext("local[3]", "TaskSchedulerImplSuite", conf)
      val classify = new CountDownLatch(1)
      val resume = new CountDownLatch(1)
      taskScheduler = new TaskSchedulerImpl(sc) {
        override private[scheduler] def classifyPipelinedResult(
            stageId: Int,
            tid: Long,
            indirect: Boolean): Unit = {
          assert(classify.await(30, TimeUnit.SECONDS))
          super.classifyPipelinedResult(stageId, tid, indirect)
          // The decision must not wait for a block fetch or for direct value deserialization.
          assert(resume.await(30, TimeUnit.SECONDS))
        }
      }
      val backend = new FakeActiveBackend()
      taskScheduler.initialize(backend)
      val peerProcessed = trackPeerFailure()
      val (job, tsm) = submitPipelinedJob(numProducers = if (crossStage) 1 else 2)
      val peerSet = if (crossStage) {
        eventually(timeout(10.seconds)) { taskScheduler.taskSetManagerForAttempt(1, 0).get }
      } else {
        tsm
      }
      val tasks = taskScheduler.resourceOffers(
        IndexedSeq(WorkerOffer("A", "hostA", 1), WorkerOffer("B", "hostB", 1))).flatten
      val producer = tasks.find(t => tsm.taskInfos.contains(t.taskId)).get
      val peer = tasks.find(_.taskId != producer.taskId).get
      assert(peerSet.taskInfos.contains(peer.taskId))
      val serializer = sc.env.closureSerializer.newInstance()
      val result = if (indirectResult) {
        serializer.serialize(IndirectTaskResult(TaskResultBlockId(producer.taskId), 1L))
      } else {
        val value = sc.env.serializer.newInstance().serialize(42)
        serializer.serialize(new DirectTaskResult[Int](value, Nil, Array.emptyLongArray))
      }
      try {
        taskScheduler.statusUpdate(producer.taskId, TaskState.FINISHED, result)
        if (pendingRemoval) {
          backend.markInactive(producer.executorId)
          assert(taskScheduler.isExecutorAlive(producer.executorId))
        } else {
          taskScheduler.executorLost(producer.executorId, ExecutorKilled)
        }
        val error = new IOException("Connection reset by peer")
        taskScheduler.statusUpdate(peer.taskId, TaskState.FAILED,
          serializer.serialize(new ExceptionFailure(error, Nil)))
        assert(peerProcessed.await(10, TimeUnit.SECONDS))
        assert(!job.completionFuture.isCompleted)
        classify.countDown()
        val failure = ThreadUtils.awaitResult(job.completionFuture.failed, 10.seconds)
        assert(failure.isInstanceOf[PipelinedGroupLostException] == indirectResult)
        assert(failure.getCause.isInstanceOf[IOException])
        assert(failure.getCause.getMessage == error.getMessage)
      } finally {
        classify.countDown()
        resume.countDown()
      }
      // Let the getter deliver the terminal status before teardown stops its thread pool.
      eventually(timeout(10.seconds)) {
        taskScheduler.synchronized {
          assert(tsm.taskInfos(producer.taskId).finished)
          assert(!taskScheduler.hasLostExecutorWithLiveTask(Set(tsm.stageId)))
        }
      }
    }
  }

  test("SPARK-63032: queued pipelined result on an active executor does not defer peer failure") {
    val conf = new SparkConf().set("spark.resultGetter.threads", "2")
    sc = new SparkContext("local[3]", "TaskSchedulerImplSuite", conf)
    val classify = new CountDownLatch(1)
    taskScheduler = new TaskSchedulerImpl(sc) {
      override private[scheduler] def classifyPipelinedResult(
          stageId: Int,
          tid: Long,
          indirect: Boolean): Unit = {
        assert(classify.await(30, TimeUnit.SECONDS))
        super.classifyPipelinedResult(stageId, tid, indirect)
      }
    }
    val backend = new FakeActiveBackend()
    taskScheduler.initialize(backend)
    val peerProcessed = trackPeerFailure()
    val (job, tsm) = submitPipelinedJob(numProducers = 2)
    val tasks = taskScheduler.resourceOffers(
      IndexedSeq(WorkerOffer("A", "hostA", 1), WorkerOffer("B", "hostB", 1))).flatten
    val producer = tasks.find(_.executorId == "A").get
    val peer = tasks.find(_.executorId == "B").get
    val serializer = sc.env.closureSerializer.newInstance()
    val value = sc.env.serializer.newInstance().serialize(42)
    val result = serializer.serialize(new DirectTaskResult[Int](value, Nil, Array.emptyLongArray))
    val error = new IOException("Connection reset by peer")
    try {
      taskScheduler.statusUpdate(producer.taskId, TaskState.FINISHED, result)
      assert(taskScheduler.isExecutorAlive(producer.executorId))
      assert(backend.isExecutorActive(producer.executorId))
      taskScheduler.statusUpdate(peer.taskId, TaskState.FAILED,
        serializer.serialize(new ExceptionFailure(error, Nil)))
      assert(peerProcessed.await(10, TimeUnit.SECONDS))
      assert(tsm.taskInfos(producer.taskId).running)
      assert(job.completionFuture.isCompleted)
      val failure = ThreadUtils.awaitResult(job.completionFuture.failed, 10.seconds)
      assert(failure.getClass == classOf[SparkException])
      assert(failure.getCause.isInstanceOf[IOException])
      assert(failure.getCause.getMessage == error.getMessage)
    } finally {
      classify.countDown()
    }
    eventually(timeout(10.seconds)) {
      taskScheduler.synchronized { assert(tsm.taskInfos(producer.taskId).finished) }
    }
  }

  test("SPARK-63032: draining pipelined results without deferred failures skips pending scan") {
    val scheduler = setupScheduler(numCores = 2)
    val backend = new FakeActiveBackend()
    scheduler.backend = backend
    scheduler.submitTasks(pipelinedTaskSet(2, stageId = 0))
    val tsm = scheduler.taskSetManagerForAttempt(0, 0).get
    val tasks = scheduler.resourceOffers(
      IndexedSeq(WorkerOffer("A", "hostA", 1), WorkerOffer("B", "hostB", 1))).flatten
    val serializer = sc.env.closureSerializer.newInstance()
    val value = sc.env.serializer.newInstance().serialize(42)
    scheduler.synchronized {
      tasks.foreach { task =>
        val result = new DirectTaskResult[Int](value.duplicate(), Nil, Array.emptyLongArray)
        scheduler.statusUpdate(task.taskId, TaskState.FINISHED, serializer.serialize(result))
      }
    }
    eventually(timeout(10.seconds)) {
      assert(scheduler.taskSetManagerForAttempt(0, 0).isEmpty)
    }
    assert(tsm.tasksSuccessful == 2)
    assert(backend.activeChecks.get() == 0)
  }

  for (lossFirst <- Seq(false, true); pendingRemoval <- Seq(false, true)) {
    test("SPARK-63032: successful pipelined indirect fetch with " +
        s"executor loss first=$lossFirst, pending removal=$pendingRemoval") {
      val scheduler = setupScheduler()
      val backend = new FakeActiveBackend()
      scheduler.backend = backend
      scheduler.submitTasks(pipelinedTaskSet(1, stageId = 0))
      val tsm = scheduler.taskSetManagerForAttempt(0, 0).get
      val task = scheduler.resourceOffers(IndexedSeq(WorkerOffer("exec", "host", 1))).flatten.head
      val serializer = sc.env.closureSerializer.newInstance()
      val value = sc.env.serializer.newInstance().serialize(42)
      val bytes = serializer.serialize(new DirectTaskResult[Int](value, Nil, Array.emptyLongArray))
      val block = TaskResultBlockId(task.taskId)
      // Keep the result accessible even after the scheduler loses the simulated executor.
      assert(sc.env.blockManager.putBytes[Byte](
        block, new ChunkedByteBuffer(bytes), StorageLevel.MEMORY_ONLY_SER))
      val result = IndirectTaskResult(block, bytes.remaining().toLong)
      def loseExecutor(): Unit = {
        if (pendingRemoval) {
          backend.markInactive(task.executorId)
        } else {
          scheduler.executorLost(task.executorId, LossReasonPending)
        }
      }
      scheduler.synchronized {
        scheduler.statusUpdate(task.taskId, TaskState.FINISHED, serializer.serialize(result))
        if (lossFirst) loseExecutor()
      }
      eventually(timeout(10.seconds)) {
        assert(scheduler.taskSetManagerForAttempt(0, 0).isEmpty)
      }
      assert(tsm.tasksSuccessful == 1)
      if (!lossFirst) loseExecutor()
      assert(!failedTaskSet)
      assert(scheduler.hasLostExecutorWithLiveTask(Set(0)) == lossFirst)
    }
  }

  test("SPARK-63032: late executor loss does not restore a cleaned-up pipelined stage") {
    val scheduler = setupScheduler(numCores = 2)
    scheduler.submitTasks(pipelinedTaskSet(2, stageId = 0))
    val tasks = scheduler.resourceOffers(
      IndexedSeq(WorkerOffer("A", "hostA", 1), WorkerOffer("B", "hostB", 1))).flatten
    assert(tasks.size == 2)
    scheduler.executorLost("A", LossReasonPending)
    assert(scheduler.hasLostExecutorWithLiveTask(Set(0)))
    // DAGScheduler cleaned up the job before the other executor reported its loss.
    scheduler.clearPipelinedStageExecutorLoss(0)
    scheduler.executorLost("B", LossReasonPending)
    assert(!scheduler.hasLostExecutorWithLiveTask(Set(0)))
  }

  for (cancelSecondJob <- Seq(false, true)) {
    test("SPARK-63032: stage cleanup posts deferred pipelined failures " +
        s"(cancel second job: $cancelSecondJob)") {
      val conf = new SparkConf().set("spark.resultGetter.threads", "2")
      sc = new SparkContext("local[4]", "TaskSchedulerImplSuite", conf)
      val classify2 = new CountDownLatch(1)
      @volatile var prod2Id = -1L
      taskScheduler = new TaskSchedulerImpl(sc) {
        override private[scheduler] def classifyPipelinedResult(
            stageId: Int, tid: Long, indirect: Boolean): Unit = {
          if (tid == prod2Id) assert(classify2.await(30, TimeUnit.SECONDS))
          super.classifyPipelinedResult(stageId, tid, indirect)
        }
      }
      val backend = new FakeActiveBackend()
      taskScheduler.initialize(backend)
      val peerProcessed = trackPeerFailure()
      val sharedRdd = new MyRDD(sc, 1, Nil)
      val (job1, tsm1) = submitPipelinedJob(1, sharedRdd, producerStageId = 0)
      val (job2, tsm2) = submitPipelinedJob(1, sharedRdd, producerStageId = 2)
      val tasks = taskScheduler.resourceOffers(
        IndexedSeq("A", "B", "C", "D").map(id => WorkerOffer(id, s"host$id", 1))).flatten
      val peer1 = tasks.find(t => tsm1.taskInfos.contains(t.taskId)).get
      val prod2 = tasks.find(t => tsm2.taskInfos.contains(t.taskId)).get
      prod2Id = prod2.taskId
      val serializer = sc.env.closureSerializer.newInstance()
      val status = MapStatus(sc.env.blockManager.blockManagerId, Array(1L), prod2Id)
      val value = sc.env.serializer.newInstance().serialize(status)
      val direct = serializer.serialize(
        new DirectTaskResult[MapStatus](value, Nil, Array.emptyLongArray))
      val error = new IOException("Connection reset by peer")
      try {
        taskScheduler.statusUpdate(prod2Id, TaskState.FINISHED, direct)
        backend.markInactive(prod2.executorId)
        taskScheduler.statusUpdate(peer1.taskId, TaskState.FAILED,
          serializer.serialize(new ExceptionFailure(error, Nil)))
        assert(peerProcessed.await(10, TimeUnit.SECONDS))
        assert(tsm1.isZombie)
        assert(!job1.completionFuture.isCompleted)
        assert(!job2.completionFuture.isCompleted)
        if (cancelSecondJob) {
          dagScheduler.cancelJob(job2.jobId, None)
          ThreadUtils.awaitResult(job2.completionFuture.failed, 10.seconds)
        } else {
          classify2.countDown()
        }
        val failure1 = ThreadUtils.awaitResult(job1.completionFuture.failed, 10.seconds)
        assert(failure1.getClass == classOf[SparkException])
        assert(failure1.getCause.getMessage == error.getMessage)
        if (!cancelSecondJob) {
          val failure2 = ThreadUtils.awaitResult(job2.completionFuture.failed, 10.seconds)
          assert(failure2.getClass == classOf[SparkException])
          assert(failure2.getCause.getMessage == error.getMessage)
        }
      } finally {
        classify2.countDown()
      }
      eventually(timeout(10.seconds)) {
        taskScheduler.synchronized { assert(tsm2.taskInfos(prod2Id).finished) }
      }
    }
  }

  for (withSecondJob <- Seq(false, true)) {
    test("SPARK-63032: sibling deferral preserves pipelined group loss across a successful " +
        s"indirect fetch (with second job: $withSecondJob)") {
      val conf = new SparkConf().set("spark.resultGetter.threads", "3")
      sc = new SparkContext("local[6]", "TaskSchedulerImplSuite", conf)
      val fetching1 = new CountDownLatch(1)
      val resumeFetch1 = new CountDownLatch(1)
      val succeeded1 = new CountDownLatch(1)
      val classify2 = new CountDownLatch(1)
      @volatile var prod1Id = -1L
      @volatile var prod2Id = -1L
      taskScheduler = new TaskSchedulerImpl(sc) {
        override private[scheduler] def classifyPipelinedResult(
            stageId: Int, tid: Long, indirect: Boolean): Unit = {
          if (tid == prod2Id) assert(classify2.await(30, TimeUnit.SECONDS))
          super.classifyPipelinedResult(stageId, tid, indirect)
        }

        override def handleTaskGettingResult(tsm: TaskSetManager, tid: Long): Unit = {
          super.handleTaskGettingResult(tsm, tid)
          if (tid == prod1Id) {
            fetching1.countDown()
            assert(resumeFetch1.await(30, TimeUnit.SECONDS))
          }
        }

        override def handleSuccessfulTask(
            tsm: TaskSetManager, tid: Long, result: DirectTaskResult[_]): Unit = {
          super.handleSuccessfulTask(tsm, tid, result)
          if (tid == prod1Id) succeeded1.countDown()
        }
      }
      val backend = new FakeActiveBackend()
      taskScheduler.initialize(backend)
      val peerProcessed = trackPeerFailure()
      val sharedRdd = new MyRDD(sc, 2, Nil)
      val (job1, tsm1) = submitPipelinedJob(2, sharedRdd, producerStageId = 0)
      val job2Opt = Option.when(withSecondJob) {
        submitPipelinedJob(2, sharedRdd, producerStageId = 2)
      }
      val offers = (0 until 6).map(i => WorkerOffer(s"E$i", s"host$i", 1))
      val tasks = taskScheduler.resourceOffers(offers).flatten
      val stage0Tasks = tasks.filter(t => tsm1.taskInfos.contains(t.taskId))
      assert(stage0Tasks.size == 2)
      val prod1 = stage0Tasks(0)
      val peer1 = stage0Tasks(1)
      prod1Id = prod1.taskId
      val serializer = sc.env.closureSerializer.newInstance()
      val block1 = TaskResultBlockId(prod1Id)
      val status1 = MapStatus(sc.env.blockManager.blockManagerId, Array(1L), prod1Id)
      val value1 = sc.env.serializer.newInstance().serialize(status1)
      val bytes1 = serializer.serialize(
        new DirectTaskResult[MapStatus](value1, Nil, Array.emptyLongArray))
      assert(sc.env.blockManager.putBytes[Byte](
        block1, new ChunkedByteBuffer(bytes1), StorageLevel.MEMORY_ONLY_SER))
      val error = new IOException("Connection reset by peer")
      try {
        taskScheduler.statusUpdate(prod1Id, TaskState.FINISHED,
          serializer.serialize(IndirectTaskResult(block1, bytes1.remaining().toLong)))
        assert(fetching1.await(10, TimeUnit.SECONDS))
        backend.markInactive(prod1.executorId)
        job2Opt.foreach { case (_, tsm2) =>
          val prod2 = tasks.find(t => tsm2.taskInfos.contains(t.taskId)).get
          prod2Id = prod2.taskId
          val status2 = MapStatus(sc.env.blockManager.blockManagerId, Array(1L), prod2Id)
          val value2 = sc.env.serializer.newInstance().serialize(status2)
          val direct2 = serializer.serialize(
            new DirectTaskResult[MapStatus](value2, Nil, Array.emptyLongArray))
          taskScheduler.statusUpdate(prod2Id, TaskState.FINISHED, direct2)
          backend.markInactive(prod2.executorId)
        }
        taskScheduler.statusUpdate(peer1.taskId, TaskState.FAILED,
          serializer.serialize(new ExceptionFailure(error, Nil)))
        assert(peerProcessed.await(10, TimeUnit.SECONDS))
        if (withSecondJob) {
          assert(!job1.completionFuture.isCompleted)
          assert(!job2Opt.get._1.completionFuture.isCompleted)
          resumeFetch1.countDown()
          assert(succeeded1.await(10, TimeUnit.SECONDS))
          assert(!taskScheduler.hasLostExecutorWithLiveTask(Set(tsm1.stageId)))
          classify2.countDown()
        }
        val failure1 = ThreadUtils.awaitResult(job1.completionFuture.failed, 10.seconds)
        assert(failure1.isInstanceOf[PipelinedGroupLostException],
          s"Unexpected job 1 failure: $failure1")
        assert(failure1.getCause.getMessage == error.getMessage)
        job2Opt.foreach { case (job2, _) =>
          val failure2 = ThreadUtils.awaitResult(job2.completionFuture.failed, 10.seconds)
          assert(failure2.getClass == classOf[SparkException])
          assert(failure2.getCause.getMessage == error.getMessage)
        }
      } finally {
        resumeFetch1.countDown()
        classify2.countDown()
      }
      assert(succeeded1.await(10, TimeUnit.SECONDS))
      job2Opt.foreach { case (_, tsm2) =>
        eventually(timeout(10.seconds)) {
          taskScheduler.synchronized { assert(tsm2.taskInfos(prod2Id).finished) }
        }
      }
    }
  }

  test("LossReasonPending immediately aborts live pipelined task sets with " +
      "PipelinedGroupLostException while leaving regular task sets running") {
    val taskScheduler = setupScheduler(numCores = 2)
    taskScheduler.submitTasks(FakeTask.createTaskSet(1, stageId = 0, stageAttemptId = 0))
    taskScheduler.submitTasks(pipelinedTaskSet(1, stageId = 1, stageAttemptId = 0))
    val regularTsm = taskScheduler.taskSetManagerForAttempt(0, 0).get
    val pipelinedTsm = taskScheduler.taskSetManagerForAttempt(1, 0).get

    val launched = taskScheduler.resourceOffers(
      IndexedSeq(
        new WorkerOffer("executor0", "host0", 1),
        new WorkerOffer("executor1", "host1", 1))).flatten
    assert(launched.length === 2)
    val pipelinedExec = launched.find(_.name.contains("stage 1.0")).get.executorId

    taskScheduler.executorLost(pipelinedExec, LossReasonPending)
    assert(pipelinedTsm.isZombie)
    assert(failedTaskSet)
    assert(failedTaskSetException.exists(_.isInstanceOf[PipelinedGroupLostException]))
    assert(taskScheduler.hasLostExecutorWithLiveTask(Set(1)))
    taskScheduler.clearPipelinedStageExecutorLoss(1)
    assert(!taskScheduler.hasLostExecutorWithLiveTask(Set(1)))
    assert(!regularTsm.isZombie)
  }

  test("hasLostExecutorWithLiveTask checks live group tasks and ignores finished tasks") {
    val taskScheduler = setupScheduler(numCores = 2)
    taskScheduler.submitTasks(FakeTask.createTaskSet(2, stageId = 0, stageAttemptId = 0))
    val tsm = taskScheduler.taskSetManagerForAttempt(0, 0).get
    val launched = taskScheduler.resourceOffers(
      IndexedSeq(
        new WorkerOffer("executor0", "host0", 1),
        new WorkerOffer("executor1", "host1", 1))).flatten
    assert(launched.length === 2)
    val finishedOnExec0 = launched.find(_.executorId == "executor0").get
    val valueSer = SparkEnv.get.serializer.newInstance()
    tsm.handleSuccessfulTask(
      finishedOnExec0.taskId,
      new DirectTaskResult[Int](valueSer.serialize(0), Seq.empty, Array.emptyLongArray))

    // executor0's task in stage 0 already finished, so losing executor0 must not mark stage 0 as
    // having lost an executor with a live task.
    taskScheduler.executorDecommission("executor0", ExecutorDecommissionInfo("done", None))
    assert(!taskScheduler.hasLostExecutorWithLiveTask(Set(0)))

    // executor1 still has a running task in stage 0, so losing executor1 marks stage 0 lost.
    taskScheduler.executorDecommission("executor1", ExecutorDecommissionInfo("live", None))
    assert(taskScheduler.hasLostExecutorWithLiveTask(Set(0)))
  }

  test("error() with no active task sets reports a cluster manager failure") {
    val taskScheduler = setupScheduler()
    // No task set has been submitted, so `error` cannot abort anything and throws instead.
    checkError(
      exception = intercept[SparkException] {
        taskScheduler.error("Master removed our application: FAILED")
      },
      condition = "CLUSTER_MANAGER_APPLICATION_FAILURE",
      sqlState = Some("56000"),
      parameters = Map("message" -> "Master removed our application: FAILED"))
  }

  test("error() with an active task set aborts it instead of throwing") {
    val taskScheduler = setupScheduler()
    taskScheduler.submitTasks(FakeTask.createTaskSet(1))
    val tsm = taskScheduler.taskSetManagerForAttempt(0, 0).get
    taskScheduler.error("Master removed our application: FAILED")
    assert(tsm.isZombie)
    // The zombie flag cannot show whether the reason survived the trip, so assert that the
    // DAGScheduler was notified with the message verbatim.
    assert(failedTaskSet)
    assert(failedTaskSetReason === "Master removed our application: FAILED")
  }

}
