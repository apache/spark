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

package org.apache.spark.shuffle.local.pipelined

import java.util.concurrent.{Callable, ConcurrentLinkedQueue, CountDownLatch, ExecutionException, Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import scala.jdk.CollectionConverters._
import scala.reflect.ClassTag

import org.mockito.Mockito.{mock, when}
import org.scalatest.concurrent.Eventually._
import org.scalatest.time.SpanSugar._

import org.apache.spark.{HashPartitioner, Partitioner, PipelinedShuffleDependency, SparkConf, SparkContext, SparkEnv, SparkException, SparkFunSuite, TaskContext, TaskKilled, TaskKilledException}
import org.apache.spark.executor.TempShuffleReadMetrics
import org.apache.spark.internal.config.SHUFFLE_PIPELINED_CHANNEL_BATCH_SIZE
import org.apache.spark.rdd.{RDD, ShuffledRDD}
import org.apache.spark.scheduler.{JobFailed, SparkListener, SparkListenerJobEnd, SparkListenerStageCompleted, SparkListenerTaskEnd, SparkListenerTaskStart}
import org.apache.spark.shuffle.BaseShuffleHandle
import org.apache.spark.storage.{BlockId, RDDBlockId, StorageLevel}

/**
 * A [[ShuffledRDD]] that emits a [[PipelinedShuffleDependency]] instead of a regular
 * `ShuffleDependency`, so its shuffle is served by the pipelined manager and its stages are
 * co-scheduled. Test-only: in production the pipelined boundary would be emitted by the SQL
 * planner (a pipelined exchange), not by a hand-built RDD.
 */
private class PipelinedShuffledRDD[K: ClassTag, V: ClassTag, C: ClassTag](
    prev: RDD[_ <: Product2[K, V]],
    part: Partitioner)
  extends ShuffledRDD[K, V, C](prev, part) {

  override def getDependencies: Seq[org.apache.spark.Dependency[_]] =
    List(new PipelinedShuffleDependency[K, V, C](
      prev.asInstanceOf[RDD[_ <: Product2[K, V]]], part, SparkEnv.get.serializer))

  // A pipelined shuffle is not registered with the MapOutputTracker; skip locality hints,
  // whose inherited implementation casts to MapOutputTrackerMaster for a shuffle that is
  // not there.
  override def getPreferredLocations(partition: org.apache.spark.Partition): Seq[String] = Nil
}

class PipelinedChannelShuffleSuite extends SparkFunSuite {

  private def withPipelinedSparkContext(cores: Int)(body: SparkContext => Unit): Unit = {
    ChannelShuffleRendezvous.clear()
    val conf = new SparkConf()
      .setMaster(s"local[$cores]")
      .setAppName("pipelined-channel-shuffle-test")
      .set("spark.shuffle.manager.incremental",
        "org.apache.spark.shuffle.local.pipelined.PipelinedChannelShuffleManager")
      .set("spark.speculation", "false")
    val sc = new SparkContext(conf)
    try {
      body(sc)
    } finally {
      sc.stop()
      ChannelShuffleRendezvous.clear()
    }
  }

  /** Repartition `0 until n` to `numOut` partitions and return (partitionIndex, key, value). */
  private def repartition(
      sc: SparkContext, n: Int, numIn: Int, numOut: Int): Array[(Int, Int, Int)] = {
    val keyed: RDD[(Int, Int)] = sc.parallelize(0 until n, numIn).map(v => (v, v))
    val out = new PipelinedShuffledRDD[Int, Int, Int](keyed, new HashPartitioner(numOut))
    out.mapPartitionsWithIndex { (idx, it) =>
      it.map { case (k, v) => (idx, k, v) }
    }.collect()
  }

  /** Records the task, stage, and job events of a SparkContext. */
  private class JobEvents extends SparkListener {
    val taskStarts = new ConcurrentLinkedQueue[SparkListenerTaskStart]()
    val taskEnds = new ConcurrentLinkedQueue[SparkListenerTaskEnd]()
    val stageEnds = new ConcurrentLinkedQueue[SparkListenerStageCompleted]()
    val jobEnds = new ConcurrentLinkedQueue[SparkListenerJobEnd]()
    override def onTaskStart(start: SparkListenerTaskStart): Unit = taskStarts.add(start)
    override def onTaskEnd(end: SparkListenerTaskEnd): Unit = taskEnds.add(end)
    override def onStageCompleted(done: SparkListenerStageCompleted): Unit = stageEnds.add(done)
    override def onJobEnd(end: SparkListenerJobEnd): Unit = jobEnds.add(end)
  }

  /**
   * Run `rdd.collect()` in the background and, once `beforeKill` returns, kill the task waiting in
   * [[PipelinedChannelShuffleSuite.awaitKill]]. Check that the kill failed the job outright, with
   * no task or stage retried and no channel queue left behind. Returns the job's events and the
   * killed task's stage.
   */
  private def killDuringJob(sc: SparkContext, rdd: RDD[Int])(
      beforeKill: JobEvents => Unit): (JobEvents, Int) = {
    val events = new JobEvents
    sc.addSparkListener(events)
    PipelinedChannelShuffleSuite.armKill()
    val pool = Executors.newSingleThreadExecutor()
    val killed = try {
      val job = pool.submit(new Callable[Array[Int]] {
        override def call(): Array[Int] = rdd.collect()
      })
      val target = PipelinedChannelShuffleSuite.taskToKill()
      beforeKill(events)
      assert(sc.killTaskAttempt(target, interruptThread = true, reason = "manual kill"))
      val failure = intercept[ExecutionException](job.get(1, TimeUnit.MINUTES)).getCause
      assert(failure.isInstanceOf[SparkException])
      assert(failure.getMessage.contains("failed 1 times"), failure.getMessage)
      assert(failure.getMessage.contains(s"(TID $target)"), failure.getMessage)
      assert(failure.getMessage.contains("manual kill"), failure.getMessage)
      target
    } finally {
      PipelinedChannelShuffleSuite.releaseKill()
      pool.shutdownNow()
    }
    // Every started task ends. Drain the bus first, so that `started` holds every start: each task
    // started before the kill, and the scheduler posts a start before it fails the job. The
    // group's other running tasks are killed with it, and their ends, like the job's end, can be
    // posted after collect has thrown.
    sc.listenerBus.waitUntilEmpty()
    val started = events.taskStarts.asScala.map(_.taskInfo.taskId).toSet
    assert(started.contains(killed))
    eventually(timeout(1.minute)) {
      assert(events.taskEnds.asScala.map(_.taskInfo.taskId).toSet === started)
      assert(!events.jobEnds.isEmpty)
    }
    sc.listenerBus.waitUntilEmpty()
    // The job failed once, and nothing was retried: every task ran once, in the first attempt of
    // its stage.
    assert(events.jobEnds.size === 1)
    assert(events.jobEnds.peek().jobResult.isInstanceOf[JobFailed])
    assert(events.taskStarts.asScala.forall { start =>
      start.stageAttemptId == 0 && start.taskInfo.attemptNumber == 0
    })
    assert(sc.statusTracker.getActiveJobIds().isEmpty)
    assert(ChannelShuffleRendezvous.numQueuesForTesting === 0)
    val killedStage = events.taskStarts.asScala.find(_.taskInfo.taskId == killed).get.stageId
    assert(events.stageEnds.asScala.exists { done =>
      done.stageInfo.stageId == killedStage && done.stageInfo.failureReason.isDefined
    })
    (events, killedStage)
  }

  test("repartition through the channel transport loses no rows and routes correctly") {
    withPipelinedSparkContext(cores = 8) { sc =>
      val n = 1000
      val numOut = 4
      val out = repartition(sc, n, numIn = 3, numOut = numOut)
      // No row lost or duplicated.
      assert(out.map(_._3).toSet === (0 until n).toSet)
      // Every row landed in the partition its key hashes to.
      val part = new HashPartitioner(numOut)
      out.foreach { case (idx, k, _) =>
        assert(part.getPartition(k) === idx, s"key $k routed to partition $idx")
      }
    }
  }

  test("result matches a regular shuffle of the same workload") {
    // Ground-truth grouping from a plain (non-pipelined) repartition.
    val expected = {
      ChannelShuffleRendezvous.clear()
      val sc = new SparkContext(
        new SparkConf().setMaster("local[8]").setAppName("baseline"))
      try {
        sc.parallelize(0 until 1000, 3).map(v => (v, v))
          .partitionBy(new HashPartitioner(4))
          .mapPartitionsWithIndex((idx, it) => it.map { case (k, _) => (idx, k) })
          .collect().toSet
      } finally {
        sc.stop()
      }
    }
    withPipelinedSparkContext(cores = 8) { sc =>
      val actual = repartition(sc, 1000, numIn = 3, numOut = 4)
        .map { case (idx, k, _) => (idx, k) }.toSet
      assert(actual === expected)
    }
  }

  test("fan-in whose whole-group demand fits the slots repartitions correctly") {
    // Whole-group demand = producer parts + consumer parts must be <= free slots, since the
    // pipelined stages run concurrently. On local[8]: 5 + 2 = 7 <= 8, admissible.
    withPipelinedSparkContext(cores = 8) { sc =>
      val out = repartition(sc, n = 2000, numIn = 5, numOut = 2)
      assert(out.map(_._3).toSet === (0 until 2000).toSet)
    }
  }

  test("a group whose demand exceeds the slots is rejected up front") {
    // This is the single-machine ceiling of the pipelined model: all stages of the group
    // must hold a slot at once. On local[8], numIn=8 + numOut=2 = 10 > 8, so the scheduler
    // rejects the job before any task runs rather than deadlocking. Documented constraint,
    // pinned here so a future scheduler change that silently relaxes it is caught.
    withPipelinedSparkContext(cores = 8) { sc =>
      val ex = intercept[org.apache.spark.SparkException] {
        repartition(sc, n = 100, numIn = 8, numOut = 2)
      }
      assert(ex.getMessage.contains("CONCURRENT_SCHEDULER_INSUFFICIENT_SLOT") ||
        ex.getMessage.contains("concurrent task slots"),
        s"expected an insufficient-slot rejection, got: ${ex.getMessage}")
    }
  }

  test("a channel shuffle runs through job submission with no output tracker") {
    // The channel manager needs no output tracker (usesStreamingShuffleOutputTracker = false), so
    // the job's preflight and its stage construction must accept the shuffle without a tracker
    // and register it with none: it stays out of the MapOutputTracker, and no
    // StreamingShuffleOutputTracker exists.
    withPipelinedSparkContext(cores = 4) { sc =>
      val keyed: RDD[(Int, Int)] = sc.parallelize(0 until 100, 2).map(v => (v, v))
      val rdd = new PipelinedShuffledRDD[Int, Int, Int](keyed, new HashPartitioner(2))
      val shuffleId = rdd.dependencies.head
        .asInstanceOf[org.apache.spark.ShuffleDependency[_, _, _]].shuffleId
      assert(rdd.collect().map(_._2).toSet === (0 until 100).toSet)
      assert(sc.env.streamingShuffleOutputTracker.isEmpty)
      assert(!sc.env.mapOutputTracker.asInstanceOf[org.apache.spark.MapOutputTrackerMaster]
        .containsShuffle(shuffleId),
        "a channel shuffle must not be registered with the MapOutputTracker")
    }
  }

  for (indirect <- Seq(false, true)) {
    test(s"Repeated channel shuffle consumption is rejected (indirect=$indirect)") {
      withPipelinedSparkContext(cores = 4) { sc =>
        val input = sc.parallelize(0 until 100, 2).map(i => (i, i))
        val shuffled = new PipelinedShuffledRDD[Int, Int, Int](input, new HashPartitioner(1))
        val shuffleId = shuffled.dependencies.head
          .asInstanceOf[PipelinedShuffleDependency[_, _, _]].shuffleId
        val left = if (indirect) shuffled.map(identity) else shuffled
        val right = if (indirect) shuffled.map(identity).map(identity) else shuffled

        val error = intercept[SparkException] {
          left.zipPartitions(right)((a, b) => a ++ b).collect()
        }
        checkError(
          exception = error,
          condition = "PIPELINED_SHUFFLE_UNSUPPORTED",
          sqlState = Some("0A000"),
          parameters = Map("reason" ->
            ("a pipelined producer with more than one consumer invocation for transient " +
              s"shuffle $shuffleId partition 0 (repeated consumption)")))
        assert(ChannelShuffleRendezvous.numQueuesForTesting === 0)
        assert(!ChannelShuffleRendezvous.holdsShuffle(shuffleId))
        assert(!sc.isStopped)

        val fresh = repartition(sc, n = 100, numIn = 2, numOut = 2)
        assert(fresh.map(_._3).sorted === (0 until 100).toArray)
        assert(ChannelShuffleRendezvous.numQueuesForTesting === 0)
      }
    }
  }

  test("unregisterShuffle drops the shuffle's rendezvous queues across all epochs") {
    // Test the manager's cleanup contract directly rather than relying on the async
    // ContextCleaner + GC to fire (which would be flaky). Populate queues for a shuffle id under
    // TWO different epochs (a re-run), plus a different shuffle, then confirm unregisterShuffle
    // removes every epoch of shuffle 7 and leaves shuffle 9 alone.
    ChannelShuffleRendezvous.clear()
    try {
      ChannelShuffleRendezvous.queue(7, epoch = 1, 0).put("a")
      ChannelShuffleRendezvous.queue(7, epoch = 1, 1).put("b")
      ChannelShuffleRendezvous.queue(7, epoch = 2, 0).put("a2") // a re-run of shuffle 7
      ChannelShuffleRendezvous.queue(9, epoch = 1, 0).put("c")  // a different shuffle, must survive
      assert(ChannelShuffleRendezvous.numQueuesForTesting === 4)

      ChannelShuffleRendezvous.removeShuffle(7)
      assert(ChannelShuffleRendezvous.numQueuesForTesting === 1,
        "every epoch of shuffle 7's queues should be dropped")
      // Shuffle 9's queue is untouched.
      assert(ChannelShuffleRendezvous.queue(9, epoch = 1, 0).peek() === "c")
    } finally {
      ChannelShuffleRendezvous.clear()
    }
  }

  test("ContextCleaner frees the channel's queues for a tracker-less pipelined shuffle") {
    // Regression for the production leak (C1): a channel-manager shuffle registers in NO output
    // tracker (usesStreamingShuffleOutputTracker = false), so ContextCleaner.doCleanupShuffle
    // finds it in neither the MapOutputTracker nor the StreamingShuffleOutputTracker and takes
    // its tracker-less branch. That branch must still reach the manager's unregisterShuffle (->
    // ChannelShuffleRendezvous.removeShuffle) or the process-wide queues leak for the JVM's life.
    // The SQL suite cannot catch this: it runs under spark.sql.classic.shuffleDependency.
    // fileCleanup.enabled, whose default is Utils.isTesting = true, so the SQL path proactively
    // removes the shuffle in tests and masks the leak. Here we drive doCleanupShuffle directly
    // (the production GC path, minus the flaky GC) and assert the queues are freed.
    withPipelinedSparkContext(cores = 8) { sc =>
      val keyed: RDD[(Int, Int)] = sc.parallelize(0 until 1000, 3).map(v => (v, v))
      val rdd = new PipelinedShuffledRDD[Int, Int, Int](keyed, new HashPartitioner(4))
      val shuffleId = rdd.dependencies.head
        .asInstanceOf[org.apache.spark.ShuffleDependency[_, _, _]].shuffleId
      // Run it so the writer creates the rendezvous queues.
      rdd.collect()
      assert(ChannelShuffleRendezvous.numQueuesForTesting === 0)
      // The cleaner also handles state created outside a scheduler-managed run.
      ChannelShuffleRendezvous.queue(shuffleId, epoch = -1, 0)

      // The production cleanup path: ContextCleaner.doCleanupShuffle for this shuffle id. With the
      // fix, its tracker-less branch calls shuffleDriverComponents.removeShuffle, which routes to
      // the channel manager and frees the queues.
      sc.cleaner.get.doCleanupShuffle(shuffleId, blocking = true)
      assert(ChannelShuffleRendezvous.numQueuesForTesting === 0,
        "doCleanupShuffle must free the channel's queues for a tracker-less pipelined shuffle")
    }
  }

  test("the tracker-less cleanup arm is scoped to shuffles the rendezvous actually holds") {
    // The tracker-less arm of doCleanupShuffle must fire only for a shuffle the channel rendezvous
    // holds state for, not for any shuffle that happens to be in neither tracker while the manager
    // is active. The gating signal is ChannelShuffleRendezvous.holdsShuffle (NOT the manager's
    // registration), because a channel shuffle unregistered before its job runs recreates its
    // queues lazily even though the manager no longer lists it -- keying off the rendezvous frees
    // those recreated queues while staying false for a regular shuffle (never present here).
    withPipelinedSparkContext(cores = 8) { sc =>
      // A channel (pipelined) shuffle: after it runs, the rendezvous holds its queues...
      val keyed: RDD[(Int, Int)] = sc.parallelize(0 until 1000, 3).map(v => (v, v))
      val rdd = new PipelinedShuffledRDD[Int, Int, Int](keyed, new HashPartitioner(4))
      val pipelinedId = rdd.dependencies.head
        .asInstanceOf[org.apache.spark.ShuffleDependency[_, _, _]].shuffleId
      rdd.collect()
      assert(!ChannelShuffleRendezvous.holdsShuffle(pipelinedId))
      ChannelShuffleRendezvous.queue(pipelinedId, epoch = -1, 0)
      assert(ChannelShuffleRendezvous.holdsShuffle(pipelinedId))

      // A REGULAR shuffle in the same feature-on context routes to the DEFAULT manager and never
      // touches the rendezvous, so holdsShuffle is false -- the arm skips it (no duplicate RPC).
      val regular = sc.parallelize(0 until 1000, 3).map(v => (v, v)).reduceByKey(_ + _)
      val regularId = regular.dependencies.head
        .asInstanceOf[org.apache.spark.ShuffleDependency[_, _, _]].shuffleId
      regular.collect()
      assert(!ChannelShuffleRendezvous.holdsShuffle(regularId),
        "the rendezvous must NOT hold a regular shuffle")

      // Unregister frees the rendezvous state, so a later GC-time re-clean is a no-op.
      ChannelShuffleRendezvous.removeShuffle(pipelinedId)
      assert(!ChannelShuffleRendezvous.holdsShuffle(pipelinedId),
        "removeShuffle must clear the rendezvous state for the shuffle")
    }
  }

  test("cleanup frees a channel shuffle unregistered BEFORE it ran (re-run recreated its queues)") {
    // Regression for the unregister-before-run leak: a shuffle whose SQL scope ended (Dataset.rdd
    // under fileCleanup) unregisters it before any job runs, then the job runs and recreates the
    // rendezvous queues lazily. An earlier fix keyed cleanup off the manager's registration, which
    // was dropped at that unregister and never re-added, so holdsShuffle stayed false forever and
    // the recreated queues leaked. Keying off the rendezvous fixes that: the recreated queues make
    // holdsShuffle true again, so doCleanupShuffle's arm frees them.
    withPipelinedSparkContext(cores = 8) { sc =>
      val keyed: RDD[(Int, Int)] = sc.parallelize(0 until 1000, 3).map(v => (v, v))
      val rdd = new PipelinedShuffledRDD[Int, Int, Int](keyed, new HashPartitioner(4))
      val shuffleId = rdd.dependencies.head
        .asInstanceOf[org.apache.spark.ShuffleDependency[_, _, _]].shuffleId

      // Simulate the unregister-before-run: clear any state, then run so the writer/reader recreate
      // the queues -- WITHOUT any manager re-registration in between.
      ChannelShuffleRendezvous.removeShuffle(shuffleId)
      rdd.collect()
      assert(!ChannelShuffleRendezvous.holdsShuffle(shuffleId),
        "job cleanup must free state even when the shuffle was unregistered before running")

      // The cleanup arm must now free them (it keys off the rendezvous, not a stale registry).
      sc.cleaner.get.doCleanupShuffle(shuffleId, blocking = true)
      assert(!ChannelShuffleRendezvous.holdsShuffle(shuffleId),
        "doCleanupShuffle must free the recreated queues for a re-run channel shuffle")
    }
  }

  /**
   * Run a job over only SOME of `rdd`'s partitions -- a PARTIAL READ, the shape that makes the
   * DAGScheduler stamp a live reduce-partition set on a pipelined producer (see
   * DAGScheduler.liveReduceSet). Returns the rows the read partitions produced, under a deadline:
   * if the live set is mapped wrongly the producer keeps feeding a partition no reader will drain,
   * fills its bounded queue and parks forever, so a regression surfaces as a timeout, not a hang.
   *
   * These are RDD-level on purpose. The SQL LIMIT shapes that used to cover this now fall back to
   * a regular shuffle (a LIMIT operator builds a hidden regular shuffle in doExecute, so the
   * enabling rules refuse to pipeline a plan containing one), which would make a SQL-level partial
   * read test vacuous -- it would pass while exercising nothing.
   */
  private def partialReadWithin(
      sc: SparkContext, seconds: Int, rdd: RDD[_], partitions: Seq[Int]): Option[Long] = {
    val pool = java.util.concurrent.Executors.newSingleThreadExecutor()
    val fut = pool.submit(new java.util.concurrent.Callable[Long] {
      override def call(): Long = {
        // Count rows per read partition. `PipelinedChannelShuffleSuite.countRows` is a static
        // (companion) function so the job closure captures nothing from the suite instance --
        // a closure capturing the suite is not serializable.
        sc.runJob(rdd, PipelinedChannelShuffleSuite.countRows _, partitions).sum
      }
    })
    try {
      Some(fut.get(seconds.toLong, java.util.concurrent.TimeUnit.SECONDS))
    } catch {
      case _: java.util.concurrent.TimeoutException =>
        fut.cancel(true)
        None
    } finally {
      pool.shutdownNow()
    }
  }

  test("partial read of a pipelined shuffle completes (identity narrow chain)") {
    // The result RDD reads the shuffle through a 1:1 chain, so the live reduce set is the read
    // partition set itself. Only partition 0 is read; the writer must drop 1..3 rather than fill
    // their queues and park.
    withPipelinedSparkContext(cores = 8) { sc =>
      val keyed: RDD[(Int, Int)] = sc.parallelize(0 until 400000, 4).map(v => (v, v))
      val shuffled = new PipelinedShuffledRDD[Int, Int, Int](keyed, new HashPartitioner(4))
      // A 1:1 map keeps the chain narrow and same-index (OneToOneDependency).
      val mapped = shuffled.map { case (k, v) => (k, v) }
      // Read a NON-ZERO partition on purpose: a live-set bug that collapses to {0} (or to the
      // result-partition ids when they differ from the reduce ids) would starve this reader and
      // hang, instead of accidentally being right.
      val got = partialReadWithin(sc, 90, mapped, Seq(2))
      assert(got.isDefined,
        "partial read of a pipelined shuffle hung: the producer kept feeding partitions that " +
          "have no reader (the live reduce set was mapped wrongly)")
      assert(got.get > 0, "the read partition should have produced rows")
    }
  }

  test("partial read through a union of two pipelined shuffles completes") {
    // union() reaches each shuffle through a RangeDependency whose getParents applies a per-branch
    // offset, so liveReduceSet must map the read partition set through both branches' offsets.
    withPipelinedSparkContext(cores = 12) { sc =>
      def branch(): RDD[(Int, Int)] = {
        val keyed: RDD[(Int, Int)] = sc.parallelize(0 until 200000, 4).map(v => (v, v))
        new PipelinedShuffledRDD[Int, Int, Int](keyed, new HashPartitioner(4))
      }
      // Both branches share a HashPartitioner, so union() yields a PartitionerAwareUnionRDD whose
      // partition i draws from partition i of BOTH branches (4 partitions total, not 8). That is
      // exactly the fan-in shape under test: one read partition must contribute a live reduce
      // partition to EACH branch's shuffle.
      val unioned = branch().union(branch())
      val got = partialReadWithin(sc, 90, unioned, Seq(2))
      assert(got.isDefined,
        "partial read through a union of pipelined shuffles hung: the live set was not mapped " +
          "through the union's per-branch offsets")
    }
  }

  test("partial read through a zip of two pipelined shuffles completes") {
    // zip() fans in over a ZippedPartitionsRDD: one narrow branch per side down to that side's
    // shuffle, so liveReduceSet must contribute the live set from EVERY branch reaching a shuffle.
    withPipelinedSparkContext(cores = 12) { sc =>
      def branch(): RDD[(Int, Int)] = {
        val keyed: RDD[(Int, Int)] = sc.parallelize(0 until 200000, 4).map(v => (v, v))
        new PipelinedShuffledRDD[Int, Int, Int](keyed, new HashPartitioner(4))
      }
      val zipped = branch().zipPartitions(branch())((a, b) => a.zip(b))
      val got = partialReadWithin(sc, 90, zipped, Seq(2))
      assert(got.isDefined,
        "partial read through a zip of pipelined shuffles hung: the live set was not contributed " +
          "from both zip branches")
    }
  }

  test("a failing producer map task fails the job promptly, without parking the reader forever") {
    // If a producer map task throws before emitting end-of-stream, the reduce task for a
    // partition it never fed would park in the queue wait. The reader polls interruptibly and
    // checks the TaskContext interrupt flag (set when the group is aborted), so it wakes and the
    // job fails fast with the producer's error instead of pinning the executor slot forever.
    // Run on a background thread under a deadline: a regression (uninterruptible take) would hang
    // here rather than fail, and the deadline turns that into a test failure, not a stuck suite.
    val pool = java.util.concurrent.Executors.newSingleThreadExecutor()
    val fut = pool.submit(new Runnable {
      override def run(): Unit = withPipelinedSparkContext(cores = 8) { sc =>
        val keyed = sc.parallelize(0 until 1000, 3).map { v =>
          if (v == 500) throw new RuntimeException("boom in producer map task")
          (v, v)
        }
        val out = new PipelinedShuffledRDD[Int, Int, Int](keyed, new HashPartitioner(4))
        // The job must FAIL (the producer threw), not hang. intercept confirms it returned.
        intercept[org.apache.spark.SparkException](out.collect())
        assert(ChannelShuffleRendezvous.numQueuesForTesting === 0)
      }
    })
    try {
      fut.get(90, java.util.concurrent.TimeUnit.SECONDS)
    } catch {
      case _: java.util.concurrent.TimeoutException =>
        fut.cancel(true)
        fail("a failing producer hung the job: the reader parked in an uninterruptible wait")
    } finally {
      pool.shutdownNow()
    }
  }

  test("killing a producer task fails the whole group instead of retrying the task") {
    // A killed producer attempt has already handed rows to its consumer, so retrying it in the
    // same stage attempt would deliver those rows twice. The kill must fail the group, like any
    // other member failure; the caller reruns it as a fresh job. Kill the first producer attempt
    // once two batches are in the consumer's queue.
    withPipelinedSparkContext(cores = 4) { sc =>
      val batchSize = sc.conf.get(SHUFFLE_PIPELINED_CHANNEL_BATCH_SIZE)
      val numRows = 6 * batchSize
      val keyed = sc.parallelize(0 until numRows, 2).mapPartitionsWithIndex { (index, rows) =>
        rows.map { v =>
          // Producer 0 has filled two batches when it reaches this row.
          if (index == 0 && v == 2 * batchSize) PipelinedChannelShuffleSuite.awaitKill()
          (v, v)
        }
      }
      val values =
        new PipelinedShuffledRDD[Int, Int, Int](keyed, new HashPartitioner(1)).map(_._2)
      val (events, producerStage) = killDuringJob(sc, values) { recorded =>
        // Kill once the consumer runs too, so the group abort has a running task to clean up.
        eventually(timeout(1.minute)) {
          assert(recorded.taskStarts.asScala.map(_.stageId).toSet.size === 2)
        }
      }
      // The consumer's running task was killed with the group, and both stages ended as failed.
      val consumerEnds = events.taskEnds.asScala.filter(_.stageId != producerStage)
      assert(consumerEnds.nonEmpty && consumerEnds.forall(_.reason.isInstanceOf[TaskKilled]))
      assert(events.stageEnds.asScala.map(_.stageInfo.stageId).toSet ===
        events.taskStarts.asScala.map(_.stageId).toSet)
      assert(events.stageEnds.asScala.forall(_.stageInfo.failureReason.isDefined))
      // The caller recovers by rerunning the group as a fresh job.
      assert(values.collect().sorted === (0 until numRows).toArray)
    }
  }

  test("killing a consumer task fails the whole group instead of hanging") {
    // A killed consumer attempt has already taken rows off its queue, so retrying it in the same
    // stage attempt would wait for a stream that is gone. The kill must fail the group instead.
    // Kill the consumer once it has read two batches.
    withPipelinedSparkContext(cores = 4) { sc =>
      val batchSize = sc.conf.get(SHUFFLE_PIPELINED_CHANNEL_BATCH_SIZE)
      val numRows = 6 * batchSize
      val keyed = sc.parallelize(0 until numRows, 2).map(v => (v, v))
      val values = new PipelinedShuffledRDD[Int, Int, Int](keyed, new HashPartitioner(1))
        .mapPartitions { rows =>
          var read = 0
          rows.map { case (_, v) =>
            read += 1
            if (read == 2 * batchSize) PipelinedChannelShuffleSuite.awaitKill()
            v
          }
        }
      killDuringJob(sc, values)(_ => ())
      // The caller recovers by rerunning the group as a fresh job.
      assert(values.collect().sorted === (0 until numRows).toArray)
    }
  }

  test("the channel manager refuses to construct outside local mode") {
    // The rendezvous is JVM-local; on a multi-executor master every reader would hang on
    // data written in another JVM. A cluster misconfiguration must fail loudly at startup.
    val conf = new SparkConf().set("spark.master", "spark://example.invalid:7077")
    val ex = intercept[IllegalArgumentException] {
      new PipelinedChannelShuffleManager(conf)
    }
    assert(ex.getMessage.contains("requires local mode"), ex.getMessage)
    // And constructs fine for local masters.
    new PipelinedChannelShuffleManager(new SparkConf().set("spark.master", "local[4]"))
  }

  test("materialized regular prefix + pipelined suffix runs end-to-end") {
    // The materialized-prefix mixed shape: a regular shuffle materialized by an earlier job,
    // then a pipelined shuffle over its output in a second job. Previously rejected as a
    // mixed job; with the prefix relaxation the second job runs, reading the materialized
    // regular output at the gang's leaves. Demand: 3 (producer, over the prefix's 3
    // partitions) + 4 (consumer) = 7 <= 8.
    withPipelinedSparkContext(cores = 8) { sc =>
      val keyed: RDD[(Int, Int)] = sc.parallelize(0 until 1000, 2).map(v => (v % 10, v))
      val prefix = new ShuffledRDD[Int, Int, Int](keyed, new HashPartitioner(3))
      assert(prefix.count() === 1000) // materialize the regular shuffle

      val suffix = new PipelinedShuffledRDD[Int, Int, Int](prefix, new HashPartitioner(4))
      val out = suffix.collect()
      assert(out.map(_._2).toSet === (0 until 1000).toSet,
        "no row lost or duplicated through the prefix + pipelined suffix")
    }
  }

  test("an unmaterialized regular prefix below a pipelined suffix is still rejected") {
    withPipelinedSparkContext(cores = 8) { sc =>
      val keyed: RDD[(Int, Int)] = sc.parallelize(0 until 100, 2).map(v => (v % 10, v))
      val prefix = new ShuffledRDD[Int, Int, Int](keyed, new HashPartitioner(3))
      // No action on `prefix`: its shuffle is not materialized when the mixed job submits.
      val suffix = new PipelinedShuffledRDD[Int, Int, Int](prefix, new HashPartitioner(4))
      val ex = intercept[org.apache.spark.SparkException] {
        suffix.collect()
      }
      assert(ex.getMessage.contains("fully-materialized prefix"),
        s"expected the unmaterialized-prefix rejection, got: ${ex.getMessage}")
    }
  }

  test("SPARK-60497: a map-stage job that depends on a channel shuffle is rejected up front") {
    // A map-stage job gets no run epoch, so its channel tasks would be killed on their first
    // rendezvous access and relaunched forever. The scheduler rejects such a job before any task
    // runs; the same pipelined shuffle still runs as a result job afterwards.
    withPipelinedSparkContext(cores = 4) { sc =>
      val events = new JobEvents
      sc.addSparkListener(events)
      val keyed: RDD[(Int, Int)] = sc.parallelize(0 until 100, 2).map(v => (v, v))
      val consumer = new PipelinedShuffledRDD[Int, Int, Int](keyed, new HashPartitioner(2))
      val regularDep =
        new org.apache.spark.ShuffleDependency[Int, Int, Int](consumer, new HashPartitioner(2))
      val future = sc.submitMapStage(regularDep)
      org.apache.spark.util.ThreadUtils.awaitReady(
        future, scala.concurrent.duration.Duration(1, TimeUnit.MINUTES))
      checkError(
        exception = future.value.get.failed.get.asInstanceOf[SparkException],
        condition = "PIPELINED_SHUFFLE_UNSUPPORTED",
        sqlState = Some("0A000"),
        parameters = Map("reason" -> "a map-stage job that depends on a pipelined shuffle"))
      sc.listenerBus.waitUntilEmpty()
      assert(events.taskStarts.isEmpty)
      assert(ChannelShuffleRendezvous.numQueuesForTesting === 0)

      assert(consumer.map(_._2).collect().sorted === (0 until 100).toArray)
    }
  }

  test("unregister preserves an active run until its owner finishes") {
    ChannelShuffleRendezvous.clear()
    try {
      ChannelShuffleRendezvous.startRun(1)
      val q = ChannelShuffleRendezvous.queue(42, 1, 0)
      q.put("live")
      ChannelShuffleRendezvous.abandon(42, 1, 1)
      ChannelShuffleRendezvous.queue(42, 0, 0).put("idle")
      ChannelShuffleRendezvous.removeShuffle(42)
      assert(ChannelShuffleRendezvous.queue(42, 1, 0) eq q)
      assert(q.peek() === "live")
      assert(ChannelShuffleRendezvous.isAbandoned(42, 1, 1))
      assert(ChannelShuffleRendezvous.numQueuesForTesting === 1)
      ChannelShuffleRendezvous.endRun(1)
      assert(!ChannelShuffleRendezvous.holdsShuffle(42))
    } finally {
      ChannelShuffleRendezvous.clear()
    }
  }

  test("ending a run releases only its epoch and rejects late task accesses") {
    ChannelShuffleRendezvous.clear()
    val tc = TaskContext.empty()
    try {
      ChannelShuffleRendezvous.startRun(1)
      ChannelShuffleRendezvous.startRun(2)
      ChannelShuffleRendezvous.queue(42, 1, 0).put("old")
      ChannelShuffleRendezvous.abandon(42, 1, 1)
      ChannelShuffleRendezvous.queue(42, 2, 0).put("new")
      ChannelShuffleRendezvous.endRun(1)
      assert(ChannelShuffleRendezvous.numQueuesForTesting === 1)
      assert(!ChannelShuffleRendezvous.isAbandoned(42, 1, 1))
      assert(ChannelShuffleRendezvous.queue(42, 2, 0).peek() === "new")

      TaskContext.setTaskContext(tc)
      intercept[TaskKilledException] {
        ChannelShuffleRendezvous.queue(42, 1, 0)
      }
      ChannelShuffleRendezvous.abandon(42, 1, 0)
      assert(ChannelShuffleRendezvous.isAbandoned(42, 1, 0))
      ChannelShuffleRendezvous.endRun(2)
      assert(!ChannelShuffleRendezvous.holdsShuffle(42))
    } finally {
      TaskContext.unset()
      ChannelShuffleRendezvous.clear()
    }
  }

  test("repeated actions release queues while the shuffle dependency remains reachable") {
    withPipelinedSparkContext(cores = 8) { sc =>
      val input = sc.parallelize(0 until 1000, 2).map(i => (i, i))
      val shuffled = new PipelinedShuffledRDD[Int, Int, Int](input, new HashPartitioner(4))
      for (_ <- 0 until 5) {
        assert(shuffled.collect().map(_._1).sorted === (0 until 1000).toArray)
        assert(ChannelShuffleRendezvous.numQueuesForTesting === 0)
      }
    }
  }

  for (cachedPartitions <- Seq(0, 1, 2)) {
    test(s"consumer cache is rejected before channel tasks start (cached=$cachedPartitions)") {
      withPipelinedSparkContext(cores = 4) { sc =>
        val input = sc.parallelize(0 until 1000, 2).map(i => (i, i))
        val consumer = new PipelinedShuffledRDD[Int, Int, Int](input, new HashPartitioner(2))
          .cache()
        val blocks = consumer.partitions.indices.map(RDDBlockId(consumer.id, _))
        val blockManager = sc.env.blockManager
        // Populate blocks without running the shuffle so a partial cache cannot leave a
        // producer waiting for a reader during setup.
        blocks.take(cachedPartitions).foreach { block =>
          assert(blockManager.putIterator(
            block, Iterator((block.splitIndex, block.splitIndex)),
            StorageLevel.MEMORY_ONLY, tellMaster = true))
        }
        assert(blockManager.master.getLocations(blocks.toArray[BlockId]).map(_.nonEmpty).toSeq ===
          blocks.indices.map(_ < cachedPartitions))

        val events = new JobEvents
        sc.addSparkListener(events)
        val error = intercept[SparkException](consumer.collect())
        checkError(
          exception = error,
          condition = "PIPELINED_SHUFFLE_UNSUPPORTED",
          sqlState = Some("0A000"),
          parameters = Map("reason" ->
            (s"cache/persist/localCheckpoint on RDD $consumer in a pipelined consumer's " +
              "within-stage chain (unpersist this RDD or rebuild it without localCheckpoint " +
              "before submitting the job; persist only RDDs that do not read a pipelined " +
              "shuffle within their stage)")))
        sc.listenerBus.waitUntilEmpty()
        assert(events.taskStarts.isEmpty)
        assert(events.stageEnds.isEmpty)
        assert(ChannelShuffleRendezvous.numQueuesForTesting === 0)
        assert(consumer.getStorageLevel === StorageLevel.MEMORY_ONLY)

        consumer.unpersist(blocking = true)
        for (_ <- 0 until 2) {
          assert(consumer.collect().map(_._1).sorted === (0 until 1000).toArray)
          assert(ChannelShuffleRendezvous.numQueuesForTesting === 0)
        }
      }
    }
  }

  test("pipelined actions recompute an evicted producer-input cache") {
    withPipelinedSparkContext(cores = 4) { sc =>
      val input = sc.parallelize(0 until 1000, 2).map(i => (i, i)).cache()
      assert(input.count() === 1000)
      val shuffled = new PipelinedShuffledRDD[Int, Int, Int](input, new HashPartitioner(2))
      assert(shuffled.collect().map(_._1).sorted === (0 until 1000).toArray)
      val inputBlocks = input.partitions.indices.map(RDDBlockId(input.id, _)).toArray[BlockId]
      val blockManagerMaster = sc.env.blockManager.master
      assert(blockManagerMaster.getLocations(inputBlocks).forall(_.nonEmpty))
      blockManagerMaster.removeRdd(input.id, blocking = true)
      assert(blockManagerMaster.getLocations(inputBlocks).forall(_.isEmpty))
      assert(input.getStorageLevel === StorageLevel.MEMORY_ONLY)
      assert(shuffled.collect().map(_._1).sorted === (0 until 1000).toArray)
      assert(ChannelShuffleRendezvous.numQueuesForTesting === 0)
    }
  }

  test("abandon marks partition and drains its queue") {
    // abandon() sets an abandoned mark and drains the queue. The key contract:
    // when a writer is blocked on put() due to a full queue, abandon() drains
    // the queue so the put() unblocks (freeing capacity). This test verifies both
    // the mark is set and the queue is drained.
    ChannelShuffleRendezvous.clear()
    try {
      val q = ChannelShuffleRendezvous.queue(42, epoch = 1, 0)
      // Put a few batches into the queue.
      q.put("batch1")
      q.put("batch2")
      q.put("batch3")
      assert(!q.isEmpty, "queue should have elements")

      // Abandon the partition.
      ChannelShuffleRendezvous.abandon(42, epoch = 1, 0)

      // Both conditions must hold after abandon:
      // 1. The partition is marked abandoned (prevents new writes).
      assert(ChannelShuffleRendezvous.isAbandoned(42, epoch = 1, 0),
        "partition should be marked abandoned")
      // 2. The queue is drained (unblocks any parked put and cleans up).
      assert(q.isEmpty, "queue should be drained by abandon()")
    } finally {
      ChannelShuffleRendezvous.clear()
    }
  }

  test("a re-run's epoch isolates it from a prior run's leftover queue and marks") {
    // Finding B: a re-run of the same shuffleId must not see the previous run's leftovers. Two
    // runs of one shuffleId are two jobs, so two epochs; keying the rendezvous by epoch makes the
    // second run's queue and marks physically separate from the first's. This is the property
    // that prevents a new reader from draining stale batches / counting stale EndOfStream markers
    // (a silent wrong result) and a straggler writer of the aborted run from touching the new
    // run's queue.
    ChannelShuffleRendezvous.clear()
    try {
      val shuffleId = 55
      val pid = 0

      // Run epoch=1 leaves a batch, an EndOfStream, and an abandoned mark on pid (its reader
      // never fully drained -- e.g. the group aborted).
      ChannelShuffleRendezvous.queue(shuffleId, epoch = 1, pid).put("stale-batch")
      ChannelShuffleRendezvous.queue(shuffleId, epoch = 1, pid).put(
        ChannelShuffleRendezvous.EndOfStream)
      ChannelShuffleRendezvous.abandon(shuffleId, epoch = 1, pid)
      // abandon drains the queue, so re-add a leftover to model a partition whose reader never
      // started (no abandon, queue keeps its contents).
      val pid2 = 1
      ChannelShuffleRendezvous.queue(shuffleId, epoch = 1, pid2).put("stale-unread")

      // Run epoch=2 (the re-run) sees FRESH state for the same (shuffleId, pid): a new empty
      // queue and no abandoned mark, regardless of what epoch 1 left behind.
      assert(ChannelShuffleRendezvous.queue(shuffleId, epoch = 2, pid).isEmpty,
        "the re-run's queue must be empty, not the prior run's leftovers")
      assert(ChannelShuffleRendezvous.queue(shuffleId, epoch = 2, pid2).isEmpty,
        "the re-run's queue must be empty for an unread prior-run partition too")
      assert(!ChannelShuffleRendezvous.isAbandoned(shuffleId, epoch = 2, pid),
        "the re-run must not inherit the prior run's abandoned mark")

      // removeShuffle at cleanup drops every epoch for the shuffle.
      ChannelShuffleRendezvous.removeShuffle(shuffleId)
      assert(ChannelShuffleRendezvous.numQueuesForTesting === 0,
        "removeShuffle should drop queues of every epoch for this shuffle")
      assert(!ChannelShuffleRendezvous.isAbandoned(shuffleId, epoch = 1, pid),
        "removeShuffle should clear abandoned marks of every epoch")
    } finally {
      ChannelShuffleRendezvous.clear()
    }
  }

  test("reader stops after exactly numMaps EndOfStream markers") {
    // Drive the REAL ChannelShuffleReader.read() (not a reimplementation of its loop): pre-load
    // its partition queue with data batches interleaved with exactly numMaps EndOfStream markers,
    // then assert read() yields every data row IN ORDER and terminates -- it must not block
    // waiting for a further marker (would hang the test), nor stop early. The reader reads only
    // handle.shuffleId, so a mock handle suffices; TaskContext.get() is None here so no
    // completion listener is registered and the reader's epoch defaults to 0 -- so pre-load the
    // queue at epoch 0 to match. TempShuffleReadMetrics is a no-op reporter.
    ChannelShuffleRendezvous.clear()
    try {
      val shuffleId = 11
      val pid = 0
      val numMaps = 3
      val q = ChannelShuffleRendezvous.queue(shuffleId, epoch = 0, pid)
      // batch1, EOS, batch2, EOS, batch3, EOS (3 markers = numMaps). Rows are (k, v) pairs.
      q.put(Array[AnyRef]((1, 1), (2, 2)))
      q.put(ChannelShuffleRendezvous.EndOfStream)
      q.put(Array[AnyRef]((3, 3)))
      q.put(ChannelShuffleRendezvous.EndOfStream)
      q.put(Array[AnyRef]((4, 4), (5, 5), (6, 6)))
      q.put(ChannelShuffleRendezvous.EndOfStream)

      val handle = mock(classOf[BaseShuffleHandle[Int, Int, Int]])
      when(handle.shuffleId).thenReturn(shuffleId)
      val reader = new ChannelShuffleReader[Int, Int](
        handle, startPartition = pid, endPartition = pid + 1, numMaps = numMaps,
        readMetrics = new TempShuffleReadMetrics)

      val values = reader.read().map(_._2).toSeq
      assert(values === Seq(1, 2, 3, 4, 5, 6),
        s"reader must yield every data row in order and then stop, got $values")
      assert(q.isEmpty, "the reader should have drained the queue to empty")
    } finally {
      ChannelShuffleRendezvous.clear()
    }
  }
}

private object PipelinedChannelShuffleSuite {
  /** Row count of one partition; a top-level function so a job closure captures no suite state. */
  def countRows(it: Iterator[_]): Long = it.size.toLong

  // Lets a test kill a task mid-stream. The first task to call awaitKill after armKill, which
  // runs in this JVM in local mode, publishes its attempt ID and waits until it is killed. Each
  // armKill starts from fresh state, so a task left over from an earlier arming cannot affect it.
  private class KillTarget(armedAtStart: Boolean) {
    val armed = new AtomicBoolean(armedAtStart)
    val waiting = new CountDownLatch(1)
    val released = new CountDownLatch(1)
    @volatile var taskId = -1L
  }

  // Disarmed until the first armKill, so the helpers below are safe to call in any order.
  @volatile private var killTarget = new KillTarget(armedAtStart = false)

  def armKill(): Unit = {
    killTarget = new KillTarget(armedAtStart = true)
  }

  /** Run by the task to kill: publish its attempt ID, then wait to be killed or released. */
  def awaitKill(): Unit = {
    val target = killTarget
    if (target.armed.compareAndSet(true, false)) {
      val context = TaskContext.get()
      target.taskId = context.taskAttemptId()
      target.waiting.countDown()
      // Give up after a minute, so that a kill that never comes fails the test instead of hanging.
      val deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1)
      while (!target.released.await(10, TimeUnit.MILLISECONDS) && System.nanoTime() < deadline) {
        context.killTaskIfInterrupted()
      }
    }
  }

  /** The attempt ID of the armed task, once it is waiting to be killed. */
  def taskToKill(): Long = {
    val target = killTarget
    assert(target.waiting.await(1, TimeUnit.MINUTES), "no task started waiting to be killed")
    target.taskId
  }

  /** Let a waiting task continue if it was never killed, e.g. after a failed assertion. */
  def releaseKill(): Unit = {
    killTarget.released.countDown()
  }
}
