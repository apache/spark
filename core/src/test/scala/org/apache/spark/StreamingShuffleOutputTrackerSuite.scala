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

package org.apache.spark

import java.util.concurrent.{CompletableFuture, CountDownLatch, CyclicBarrier, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration._
import scala.reflect.ClassTag
import scala.util.control.NonFatal

import org.scalatest.BeforeAndAfter
import org.scalatest.concurrent.Eventually.{eventually, interval, timeout}
import org.scalatest.matchers.should.Matchers

import org.apache.spark.internal.config.SHUFFLE_MAPOUTPUT_DISPATCHER_NUM_THREADS
import org.apache.spark.rpc.{RpcAddress, RpcCallContext, RpcEndpointRef, RpcEnv, RpcTimeout}

class StreamingShuffleOutputTrackerSuite
  extends SparkFunSuite
  with LocalSparkContext
  with ThreadAudit
  with BeforeAndAfter
  with Matchers {

  before {
    doThreadPreAudit()
  }

  after {
    trackersToStop.foreach { t =>
      try t.stop() catch { case NonFatal(_) => }
    }
    trackersToStop.clear()
    rpcEnvsToShutdown.foreach { e =>
      try e.shutdown() catch { case NonFatal(_) => }
    }
    rpcEnvsToShutdown.clear()
    doThreadPostAudit()
  }

  protected val conf = new SparkConf

  private val trackersToStop = ArrayBuffer.empty[StreamingShuffleOutputTracker]
  private val rpcEnvsToShutdown = ArrayBuffer.empty[RpcEnv]

  protected def newTrackerMaster(sparkConf: SparkConf = conf) = {
    val tracker = new StreamingShuffleOutputTrackerMaster(sparkConf)
    trackersToStop += tracker
    tracker
  }

  protected def newTrackerWorker(
      sparkConf: SparkConf = conf): StreamingShuffleOutputTrackerWorker = {
    val tracker = new StreamingShuffleOutputTrackerWorker(sparkConf)
    trackersToStop += tracker
    tracker
  }

  def createRpcEnv(
      name: String,
      host: String = "localhost",
      port: Int = 0,
      securityManager: SecurityManager = new SecurityManager(conf)): RpcEnv = {
    val rpcEnv = RpcEnv.create(name, host, port, conf, securityManager)
    rpcEnvsToShutdown += rpcEnv
    rpcEnv
  }

  test("master start and stop") {
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster()
    tracker.trackerEndpoint = rpcEnv.setupEndpoint(
      StreamingShuffleOutputTracker.ENDPOINT_NAME,
      new StreamingShuffleOutputTrackerMasterEndpoint(rpcEnv, tracker, conf))
  }

  test("test tracker workflow") {
    val master = newTrackerMaster()
    val worker = newTrackerWorker()

    val rpcEnv = createRpcEnv("test")
    val rpcEndpoint = rpcEnv.setupEndpoint(
      StreamingShuffleOutputTracker.ENDPOINT_NAME,
      new StreamingShuffleOutputTrackerMasterEndpoint(rpcEnv, master, conf))

    master.trackerEndpoint = rpcEndpoint
    worker.trackerEndpoint = rpcEndpoint

    val shuffleId = 0
    val numMaps = 2
    val numReduces = 2
    val jobId = 0
    val taskMap =
      Map(
        0 -> StreamingShuffleTaskLocation("executor-1", "host-1", 0),
        1 -> StreamingShuffleTaskLocation("executor-2", "host-2", 0))
    master.registerShuffle(shuffleId, numMaps, numReduces, jobId)
    // register one shuffle write task
    worker.registerShuffleWriterTask(shuffleId, 0, taskMap(0))
    // Get all shuffle write task location information.  Should return None since
    // only one of the shuffle writers have registered
    worker.getAllShuffleWriterTaskLocations(shuffleId) should be(None)
    // register the next shuffle write task
    worker.registerShuffleWriterTask(shuffleId, 1, taskMap(1))
    // should get all the shuffle task location information now
    worker.getAllShuffleWriterTaskLocations(shuffleId) should be(Some(taskMap))

    // should be a no-op for the worker
    worker.unregisterShuffle(shuffleId)
    master.unregisterShuffle(shuffleId)

    master.getShuffleInfo(shuffleId) should be(None)
  }

  test("register task for shuffle that doesn't exist") {
    val master = newTrackerMaster()
    val worker = newTrackerWorker()

    val rpcEnv = createRpcEnv("test")
    val rpcEndpoint = rpcEnv.setupEndpoint(
      StreamingShuffleOutputTracker.ENDPOINT_NAME,
      new StreamingShuffleOutputTrackerMasterEndpoint(rpcEnv, master, conf))

    master.trackerEndpoint = rpcEndpoint
    worker.trackerEndpoint = rpcEndpoint

    worker.registerShuffleWriterTask(
      0,
      0,
      StreamingShuffleTaskLocation("executor-1", "host-1", 0)) should be(false)
  }

  test("get task location for shuffle that doesn't exist") {
    val master = newTrackerMaster()
    val worker = newTrackerWorker()

    val rpcEnv = createRpcEnv("test")
    val rpcEndpoint = rpcEnv.setupEndpoint(
      StreamingShuffleOutputTracker.ENDPOINT_NAME,
      new StreamingShuffleOutputTrackerMasterEndpoint(rpcEnv, master, conf))

    master.trackerEndpoint = rpcEndpoint
    worker.trackerEndpoint = rpcEndpoint

    worker.getAllShuffleWriterTaskLocations(0) should be(None)
  }

  test("StreamingShuffleOutputTrackerMaster - register shuffle") {
    val conf = new SparkConf(false)
    val tracker = newTrackerMaster(conf)

    // Register a shuffle with 3 mappers and 2 reducers
    tracker.registerShuffle(shuffleId = 0, numMaps = 3, numReduces = 2, jobId = 1)

    // Verify shuffle was registered
    val shuffleInfo = tracker.getShuffleInfo(0)
    assert(shuffleInfo.isDefined)
    assert(shuffleInfo.get.numMaps === 3)
    assert(shuffleInfo.get.numReduces === 2)
    assert(shuffleInfo.get.jobId === 1)
  }

  test("StreamingShuffleOutputTrackerMaster - registering same shuffle twice fails") {
    val conf = new SparkConf(false)
    val tracker = newTrackerMaster(conf)

    tracker.registerShuffle(shuffleId = 0, numMaps = 2, numReduces = 2, jobId = 1)

    intercept[IllegalArgumentException] {
      tracker.registerShuffle(shuffleId = 0, numMaps = 2, numReduces = 2, jobId = 1)
    }
  }

  test("StreamingShuffleOutputTrackerMaster - register and get writer task locations") {
    val conf = new SparkConf(false)
    val tracker = newTrackerMaster(conf)

    // Register a shuffle
    tracker.registerShuffle(shuffleId = 0, numMaps = 2, numReduces = 2, jobId = 1)

    // Register first writer task
    val location1 = StreamingShuffleTaskLocation("executor1", "host1", 8000)
    val success1 = tracker.registerShuffleWriterTask(shuffleId = 0, mapId = 0, location1)
    assert(success1)

    // getAllShuffleWriterTaskLocations should return None until all writers registered
    assert(tracker.getAllShuffleWriterTaskLocations(0).isEmpty)

    // Register second writer task
    val location2 = StreamingShuffleTaskLocation("executor2", "host2", 8001)
    val success2 = tracker.registerShuffleWriterTask(shuffleId = 0, mapId = 1, location2)
    assert(success2)

    // Now getAllShuffleWriterTaskLocations should return all locations
    val allLocations = tracker.getAllShuffleWriterTaskLocations(0)
    assert(allLocations.isDefined)
    assert(allLocations.get.size === 2)
    assert(allLocations.get(0L) === location1)
    assert(allLocations.get(1L) === location2)
  }

  test("StreamingShuffleOutputTrackerMaster - get available writer task locations") {
    val conf = new SparkConf(false)
    val tracker = newTrackerMaster(conf)

    // Register a shuffle
    tracker.registerShuffle(shuffleId = 0, numMaps = 3, numReduces = 2, jobId = 1)

    // Initially should return empty map with total count
    val response1 = tracker.getAvailableShuffleWriterTaskLocations(0)
    assert(response1.isDefined)
    assert(response1.get.shuffleTaskLocations.isEmpty)
    assert(response1.get.numShuffleWriterTasks === 3)

    // Register one writer task
    val location1 = StreamingShuffleTaskLocation("executor1", "host1", 8000)
    tracker.registerShuffleWriterTask(shuffleId = 0, mapId = 0, location1)

    // Should return partial locations
    val response2 = tracker.getAvailableShuffleWriterTaskLocations(0)
    assert(response2.isDefined)
    assert(response2.get.shuffleTaskLocations.size === 1)
    assert(response2.get.numShuffleWriterTasks === 3)
    assert(response2.get.shuffleTaskLocations(0L) === location1)

    // Register remaining writer tasks
    val location2 = StreamingShuffleTaskLocation("executor2", "host2", 8001)
    val location3 = StreamingShuffleTaskLocation("executor3", "host3", 8002)
    tracker.registerShuffleWriterTask(shuffleId = 0, mapId = 1, location2)
    tracker.registerShuffleWriterTask(shuffleId = 0, mapId = 2, location3)

    // Should return all locations
    val response3 = tracker.getAvailableShuffleWriterTaskLocations(0)
    assert(response3.isDefined)
    assert(response3.get.shuffleTaskLocations.size === 3)
    assert(response3.get.numShuffleWriterTasks === 3)
  }

  test("StreamingShuffleOutputTrackerMaster - unregister shuffle") {
    val conf = new SparkConf(false)
    val tracker = newTrackerMaster(conf)

    // Register a shuffle and a writer task
    tracker.registerShuffle(shuffleId = 0, numMaps = 1, numReduces = 1, jobId = 1)
    val location = StreamingShuffleTaskLocation("executor1", "host1", 8000)
    tracker.registerShuffleWriterTask(shuffleId = 0, mapId = 0, location)

    // Verify it exists
    assert(tracker.getShuffleInfo(0).isDefined)
    assert(tracker.getAllShuffleWriterTaskLocations(0).isDefined)

    // Unregister shuffle
    tracker.unregisterShuffle(0)

    // Verify it's removed
    assert(tracker.getShuffleInfo(0).isEmpty)
    assert(tracker.getAllShuffleWriterTaskLocations(0).isEmpty)
  }

  test("StreamingShuffleOutputTrackerMaster - containsShuffle reflects register/unregister") {
    val conf = new SparkConf(false)
    val tracker = newTrackerMaster(conf)

    // A shuffle that was never registered is absent.
    assert(!tracker.containsShuffle(0))

    tracker.registerShuffle(shuffleId = 0, numMaps = 1, numReduces = 1, jobId = 1)
    assert(tracker.containsShuffle(0))

    tracker.unregisterShuffle(0)
    assert(!tracker.containsShuffle(0))
  }

  test("StreamingShuffleOutputTrackerMaster - register writer before shuffle fails") {
    val conf = new SparkConf(false)
    val tracker = newTrackerMaster(conf)

    // Try to register writer task without registering shuffle first
    val location = StreamingShuffleTaskLocation("executor1", "host1", 8000)
    val success = tracker.registerShuffleWriterTask(shuffleId = 0, mapId = 0, location)

    // Should fail
    assert(!success)
  }

  test("StreamingShuffleOutputTrackerMaster - concurrent registration") {
    val conf = new SparkConf(false)
      .set(SHUFFLE_MAPOUTPUT_DISPATCHER_NUM_THREADS, 4)
    val tracker = newTrackerMaster(conf)

    // Register a shuffle with many mappers
    val numMaps = 100
    tracker.registerShuffle(shuffleId = 0, numMaps = numMaps, numReduces = 10, jobId = 1)

    // Register all writer tasks concurrently
    val threads = (0 until numMaps).map { mapId =>
      new Thread {
        override def run(): Unit = {
          val location = StreamingShuffleTaskLocation(
            s"executor$mapId",
            s"host$mapId",
            8000 + mapId)
          tracker.registerShuffleWriterTask(shuffleId = 0, mapId = mapId, location)
        }
      }
    }

    threads.foreach(_.start())
    threads.foreach(_.join())

    // Verify all were registered
    val allLocations = tracker.getAllShuffleWriterTaskLocations(0)
    assert(allLocations.isDefined)
    assert(allLocations.get.size === numMaps)
  }

  test("StreamingShuffleOutputTrackerMaster - multiple shuffles") {
    val conf = new SparkConf(false)
    val tracker = newTrackerMaster(conf)

    // Register multiple shuffles
    tracker.registerShuffle(shuffleId = 0, numMaps = 2, numReduces = 2, jobId = 1)
    tracker.registerShuffle(shuffleId = 1, numMaps = 3, numReduces = 3, jobId = 1)

    // Register writer tasks for both shuffles
    val location00 = StreamingShuffleTaskLocation("executor1", "host1", 8000)
    val location01 = StreamingShuffleTaskLocation("executor2", "host2", 8001)
    tracker.registerShuffleWriterTask(shuffleId = 0, mapId = 0, location00)
    tracker.registerShuffleWriterTask(shuffleId = 0, mapId = 1, location01)

    val location10 = StreamingShuffleTaskLocation("executor3", "host3", 8002)
    val location11 = StreamingShuffleTaskLocation("executor4", "host4", 8003)
    val location12 = StreamingShuffleTaskLocation("executor5", "host5", 8004)
    tracker.registerShuffleWriterTask(shuffleId = 1, mapId = 0, location10)
    tracker.registerShuffleWriterTask(shuffleId = 1, mapId = 1, location11)
    tracker.registerShuffleWriterTask(shuffleId = 1, mapId = 2, location12)

    // Verify both shuffles have correct locations
    val shuffle0Locations = tracker.getAllShuffleWriterTaskLocations(0)
    assert(shuffle0Locations.isDefined)
    assert(shuffle0Locations.get.size === 2)

    val shuffle1Locations = tracker.getAllShuffleWriterTaskLocations(1)
    assert(shuffle1Locations.isDefined)
    assert(shuffle1Locations.get.size === 3)
  }

  test("get available writer task locations through worker RPC") {
    val master = newTrackerMaster()
    val worker = newTrackerWorker()

    val rpcEnv = createRpcEnv("test")
    val rpcEndpoint = rpcEnv.setupEndpoint(
      StreamingShuffleOutputTracker.ENDPOINT_NAME,
      new StreamingShuffleOutputTrackerMasterEndpoint(rpcEnv, master, conf))

    master.trackerEndpoint = rpcEndpoint
    worker.trackerEndpoint = rpcEndpoint

    val shuffleId = 0
    val numMaps = 2
    val location = StreamingShuffleTaskLocation("executor-1", "host-1", 0)

    master.registerShuffle(shuffleId, numMaps = numMaps, numReduces = 2, jobId = 0)
    worker.registerShuffleWriterTask(shuffleId, 0, location)

    val response = worker.getAvailableShuffleWriterTaskLocations(shuffleId)
    assert(response.isDefined)
    assert(response.get.shuffleTaskLocations.size === 1)
    assert(response.get.numShuffleWriterTasks === numMaps)
    assert(response.get.shuffleTaskLocations(0L) === location)
  }

  test("get available writer task locations for shuffle that doesn't exist through worker RPC") {
    val master = newTrackerMaster()
    val worker = newTrackerWorker()

    val rpcEnv = createRpcEnv("test")
    val rpcEndpoint = rpcEnv.setupEndpoint(
      StreamingShuffleOutputTracker.ENDPOINT_NAME,
      new StreamingShuffleOutputTrackerMasterEndpoint(rpcEnv, master, conf))

    master.trackerEndpoint = rpcEndpoint
    worker.trackerEndpoint = rpcEndpoint

    worker.getAvailableShuffleWriterTaskLocations(0) should be(None)
  }

  test("StreamingShuffleOutputTrackerMaster - re-registering same mapId overwrites location") {
    val conf = new SparkConf(false)
    val tracker = newTrackerMaster(conf)

    tracker.registerShuffle(shuffleId = 0, numMaps = 1, numReduces = 1, jobId = 1)

    val location1 = StreamingShuffleTaskLocation("executor1", "host1", 8000)
    assert(tracker.registerShuffleWriterTask(shuffleId = 0, mapId = 0, location1))

    // Simulate a task retry: same mapId, different location.
    val location2 = StreamingShuffleTaskLocation("executor2", "host2", 8001)
    assert(tracker.registerShuffleWriterTask(shuffleId = 0, mapId = 0, location2))

    // The newer registration should overwrite the older one.
    val allLocations = tracker.getAllShuffleWriterTaskLocations(0)
    assert(allLocations.isDefined)
    assert(allLocations.get.size === 1)
    assert(allLocations.get(0L) === location2)
  }

  test("StreamingShuffleOutputTrackerMaster - " +
      "concurrent register/unregister leaves no orphan taskLocations") {
    val conf = new SparkConf(false)
      .set(SHUFFLE_MAPOUTPUT_DISPATCHER_NUM_THREADS, 4)
    val tracker = newTrackerMaster(conf)

    val numShuffles = 200
    val numMappersPerShuffle = 50
    // Use a CyclicBarrier so all 2*numShuffles threads release simultaneously,
    // maximizing the chance of hitting the race window between
    // registerShuffleWriterTask's outer containsKey check and its taskLocations.compute.
    val barrier = new CyclicBarrier(2 * numShuffles)

    // Pre-register all shuffles so registerShuffleWriterTask passes its outer
    // containsKey check and exercises the race window with unregisterShuffle.
    (0 until numShuffles).foreach { shuffleId =>
      tracker.registerShuffle(shuffleId, numMappersPerShuffle, 2, jobId = 1)
    }

    // Spawn one thread per shuffle that registers all its mapper tasks, and one
    // thread per shuffle that unregisters it. Barrier-aligned starts maximize the race.
    val registerThreads = (0 until numShuffles).map { shuffleId =>
      new Thread {
        override def run(): Unit = {
          barrier.await()
          (0 until numMappersPerShuffle).foreach { mapId =>
            tracker.registerShuffleWriterTask(
              shuffleId,
              mapId.toLong,
              StreamingShuffleTaskLocation(s"executor$mapId", s"host$mapId", 8000 + mapId))
          }
        }
      }
    }
    val unregisterThreads = (0 until numShuffles).map { shuffleId =>
      new Thread {
        override def run(): Unit = {
          barrier.await()
          tracker.unregisterShuffle(shuffleId)
        }
      }
    }

    (registerThreads ++ unregisterThreads).foreach(_.start())
    (registerThreads ++ unregisterThreads).foreach(_.join())

    // Every shuffle was unregistered; taskLocations should contain no orphan entries.
    assert(tracker.numShufflesWithTaskLocations === 0,
      s"Found orphan entries in taskLocations after concurrent register/unregister; " +
        s"size = ${tracker.numShufflesWithTaskLocations}")
  }

  test("awaitAvailableShuffleWriterTaskLocations coalesces executor RPCs and wakes on writer " +
      "registration") {
    val master = newTrackerMaster()
    val worker = newTrackerWorker()
    val awaitRpcCount = new AtomicInteger(0)

    val rpcEnv = createRpcEnv("test")
    val rpcEndpoint = rpcEnv.setupEndpoint(
      StreamingShuffleOutputTracker.ENDPOINT_NAME,
      new StreamingShuffleOutputTrackerMasterEndpoint(rpcEnv, master, conf) {
        override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] = {
          case msg: AwaitAvailableStreamingShuffleTaskLocations =>
            awaitRpcCount.incrementAndGet()
            super.receiveAndReply(context)(msg)
          case other =>
            super.receiveAndReply(context)(other)
        }
      })
    master.trackerEndpoint = rpcEndpoint
    worker.trackerEndpoint = rpcEndpoint

    val shuffleId = 0
    val numReaders = 16
    val loc0 = StreamingShuffleTaskLocation("executor-1", "host-1", 9001)
    val loc1 = StreamingShuffleTaskLocation("executor-2", "host-2", 9002)
    master.registerShuffle(shuffleId, numMaps = 2, numReduces = numReaders, jobId = 1)

    val wave1Results = Array.fill(numReaders)(
      new CompletableFuture[Option[VersionedShuffleLocationResponse]]())
    val wave1Started = new CountDownLatch(numReaders)
    val wave1Threads = (0 until numReaders).map { idx =>
      new Thread(() => {
        wave1Started.countDown()
        val res = worker.awaitAvailableShuffleWriterTaskLocations(
          shuffleId, afterVersion = 0L, timeoutMs = 30000L)
        wave1Results(idx).complete(res)
      })
    }
    wave1Threads.foreach(_.start())
    assert(wave1Started.await(5, TimeUnit.SECONDS))
    eventually(timeout(5.seconds), interval(10.milliseconds)) {
      assert(awaitRpcCount.get() === 1)
    }

    assert(worker.registerShuffleWriterTask(shuffleId, 0L, loc0))
    wave1Results.foreach { f =>
      val result = f.get(5, TimeUnit.SECONDS)
      assert(result.isDefined)
      assert(result.get.version === 1L)
      assert(result.get.response.shuffleTaskLocations === Map(0L -> loc0))
    }
    wave1Threads.foreach(_.join(5000L))
    assert(awaitRpcCount.get() === 1)

    // A lagging or later-scheduled reader on the same executor catches up from the worker's
    // snapshot cache without sending another RPC to the driver.
    val cachedWave1 = worker.awaitAvailableShuffleWriterTaskLocations(
      shuffleId, afterVersion = 0L, timeoutMs = 30000L)
    assert(cachedWave1.isDefined)
    assert(cachedWave1.get.version === 1L)
    assert(awaitRpcCount.get() === 1)

    val wave2Future = CompletableFuture.supplyAsync(() =>
      worker.awaitAvailableShuffleWriterTaskLocations(
        shuffleId, afterVersion = 1L, timeoutMs = 30000L))
    eventually(timeout(5.seconds), interval(10.milliseconds)) {
      assert(awaitRpcCount.get() === 2)
    }
    assert(worker.registerShuffleWriterTask(shuffleId, 1L, loc1))
    val wave2Result = wave2Future.get(5, TimeUnit.SECONDS)
    assert(wave2Result.isDefined)
    assert(wave2Result.get.version === 2L)
    assert(wave2Result.get.response.shuffleTaskLocations === Map(0L -> loc0, 1L -> loc1))
    assert(awaitRpcCount.get() === 2)

    // Once all numMaps writers are cached on the worker, subsequent readers on the same executor
    // resolve immediately from memory with zero additional driver RPCs until unregistered.
    val cachedAll = worker.awaitAvailableShuffleWriterTaskLocations(
      shuffleId, afterVersion = 0L, timeoutMs = 30000L)
    assert(cachedAll === wave2Result)
    assert(awaitRpcCount.get() === 2)

    worker.unregisterShuffle(shuffleId)
    master.unregisterShuffle(shuffleId)
    assert(worker.awaitAvailableShuffleWriterTaskLocations(
      shuffleId, afterVersion = 0L, timeoutMs = 30000L).isEmpty)
    assert(awaitRpcCount.get() === 3)
  }

  test("awaitAvailableShuffleWriterTaskLocations wakes with None when shuffle is unregistered") {
    val master = newTrackerMaster()
    val worker = newTrackerWorker()
    val watchRegistered = new CountDownLatch(1)

    val rpcEnv = createRpcEnv("test")
    val rpcEndpoint = rpcEnv.setupEndpoint(
      StreamingShuffleOutputTracker.ENDPOINT_NAME,
      new StreamingShuffleOutputTrackerMasterEndpoint(rpcEnv, master, conf) {
        override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] = {
          case msg: AwaitAvailableStreamingShuffleTaskLocations =>
            super.receiveAndReply(context)(msg)
            watchRegistered.countDown()
          case other =>
            super.receiveAndReply(context)(other)
        }
      })
    master.trackerEndpoint = rpcEndpoint
    worker.trackerEndpoint = rpcEndpoint

    master.registerShuffle(shuffleId = 0, numMaps = 2, numReduces = 1, jobId = 1)
    val resultFuture = new CompletableFuture[Option[VersionedShuffleLocationResponse]]()
    val waiterThread = new Thread(() => {
      resultFuture.complete(
        worker.awaitAvailableShuffleWriterTaskLocations(0, afterVersion = 0L, timeoutMs = 30000L))
    })
    waiterThread.start()
    assert(watchRegistered.await(5, TimeUnit.SECONDS))
    eventually(timeout(5.seconds), interval(10.milliseconds)) {
      assert(master.numShufflesWithTaskLocations === 1)
    }

    master.unregisterShuffle(0)
    assert(resultFuture.get(5, TimeUnit.SECONDS).isEmpty)
    waiterThread.join(5000L)
    assert(master.numShufflesWithTaskLocations === 0)
  }

  test("parked watches complete with None when unregisterShuffle races with watch and register") {
    val tracker = newTrackerMaster(new SparkConf(false))
    val numShuffles = 500
    val loc = StreamingShuffleTaskLocation("executor-0", "host-0", 9000)

    // Pre-park one watch per shuffle with afterVersion = 100L and numMaps = 10 so a single
    // concurrent writer registration cannot satisfy it; only unregisterShuffle can complete it
    // before the 60s timeout.
    val preParkedWatches = (0 until numShuffles).map { shuffleId =>
      tracker.registerShuffle(shuffleId, numMaps = 10, numReduces = 2, jobId = 1)
      val watch = tracker.watchAvailableLocations(
        shuffleId, afterVersion = 100L, timeoutMs = 60000L)
      assert(!watch.isDone)
      watch
    }

    val racingWatches =
      new Array[CompletableFuture[Option[VersionedShuffleLocationResponse]]](numShuffles)
    val barrier = new CyclicBarrier(3)

    val unregisterThread = new Thread(() => {
      (0 until numShuffles).foreach { shuffleId =>
        barrier.await()
        tracker.unregisterShuffle(shuffleId)
      }
    })
    val watchThread = new Thread(() => {
      (0 until numShuffles).foreach { shuffleId =>
        barrier.await()
        racingWatches(shuffleId) = tracker.watchAvailableLocations(
          shuffleId, afterVersion = 100L, timeoutMs = 60000L)
      }
    })
    val registerThread = new Thread(() => {
      (0 until numShuffles).foreach { shuffleId =>
        barrier.await()
        tracker.registerShuffleWriterTask(shuffleId, 0L, loc)
      }
    })

    Seq(unregisterThread, watchThread, registerThread).foreach(_.start())
    Seq(unregisterThread, watchThread, registerThread).foreach(_.join(10000L))

    preParkedWatches.foreach { watch =>
      assert(watch.get(5, TimeUnit.SECONDS).isEmpty)
    }
    racingWatches.foreach { watch =>
      assert(watch.get(5, TimeUnit.SECONDS).isEmpty)
    }
    assert(tracker.numShufflesWithTaskLocations === 0)
  }

  test("awaitAvailableShuffleWriterTaskLocations wakes when mapId location is overwritten") {
    val tracker = newTrackerMaster(new SparkConf(false))
    tracker.registerShuffle(shuffleId = 0, numMaps = 2, numReduces = 1, jobId = 1)

    val loc1 = StreamingShuffleTaskLocation("executor1", "host1", 8000)
    val loc2 = StreamingShuffleTaskLocation("executor2", "host2", 8001)
    assert(tracker.registerShuffleWriterTask(shuffleId = 0, mapId = 0L, loc1))

    val watchFuture = tracker.watchAvailableLocations(
      shuffleId = 0, afterVersion = 1L, timeoutMs = 30000L)
    assert(!watchFuture.isDone)

    assert(tracker.registerShuffleWriterTask(shuffleId = 0, mapId = 0L, loc2))
    val updated = watchFuture.get(5, TimeUnit.SECONDS)
    assert(updated.isDefined)
    assert(updated.get.version === 2L)
    assert(updated.get.response.shuffleTaskLocations(0L) === loc2)
  }

  test("worker snapshot cache serves lower afterVersion locally and fetches mapId overwrites") {
    val master = newTrackerMaster()
    val worker = newTrackerWorker()
    val awaitRpcCount = new AtomicInteger(0)

    val rpcEnv = createRpcEnv("test")
    val rpcEndpoint = rpcEnv.setupEndpoint(
      StreamingShuffleOutputTracker.ENDPOINT_NAME,
      new StreamingShuffleOutputTrackerMasterEndpoint(rpcEnv, master, conf) {
        override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] = {
          case msg: AwaitAvailableStreamingShuffleTaskLocations =>
            awaitRpcCount.incrementAndGet()
            super.receiveAndReply(context)(msg)
          case other =>
            super.receiveAndReply(context)(other)
        }
      })
    master.trackerEndpoint = rpcEndpoint
    worker.trackerEndpoint = rpcEndpoint

    val locOld = StreamingShuffleTaskLocation("exec-old", "host-1", 8000)
    val loc1 = StreamingShuffleTaskLocation("exec-1", "host-2", 8001)
    val locNew = StreamingShuffleTaskLocation("exec-new", "host-3", 8002)

    master.registerShuffle(shuffleId = 0, numMaps = 2, numReduces = 2, jobId = 1)
    assert(master.registerShuffleWriterTask(0, 0L, locOld))
    assert(master.registerShuffleWriterTask(0, 1L, loc1))

    // Initial lookup populates the complete snapshot at version 2 on the worker.
    val initial = worker.awaitAvailableShuffleWriterTaskLocations(
      0, afterVersion = 0L, timeoutMs = 5000L)
    assert(initial.isDefined)
    assert(initial.get.version === 2L)
    assert(initial.get.response.shuffleTaskLocations(0L) === locOld)
    assert(awaitRpcCount.get() === 1)

    // Master overwrites map 0 with a new location (version advances to 3).
    assert(master.registerShuffleWriterTask(0, 0L, locNew))

    // A caller asking for updates after version 2 must not be short-circuited by the worker's
    // cached version-2 snapshot even though all 2 mapIds were already present.
    val overwritten = worker.awaitAvailableShuffleWriterTaskLocations(
      0, afterVersion = 2L, timeoutMs = 5000L)
    assert(overwritten.isDefined)
    assert(overwritten.get.version === 3L)
    assert(overwritten.get.response.shuffleTaskLocations(0L) === locNew)
    assert(awaitRpcCount.get() === 2)

    // A later reader starting at afterVersion = 0 now hits the updated version-3 cache locally.
    val fromCache = worker.awaitAvailableShuffleWriterTaskLocations(
      0, afterVersion = 0L, timeoutMs = 5000L)
    assert(fromCache === overwritten)
    assert(awaitRpcCount.get() === 2)
  }

  test("worker snapshot cache stays within 256 entries across evictions and insertions") {
    val master = newTrackerMaster()
    val worker = newTrackerWorker()

    val rpcEnv = createRpcEnv("test")
    val rpcEndpoint = rpcEnv.setupEndpoint(
      StreamingShuffleOutputTracker.ENDPOINT_NAME,
      new StreamingShuffleOutputTrackerMasterEndpoint(rpcEnv, master, conf))
    master.trackerEndpoint = rpcEndpoint
    worker.trackerEndpoint = rpcEndpoint

    val loc = StreamingShuffleTaskLocation("exec-1", "host-1", 9000)
    (0 until 256).foreach { id =>
      master.registerShuffle(id, numMaps = 1, numReduces = 1, jobId = 1)
      assert(master.registerShuffleWriterTask(id, 0L, loc))
      assert(worker.awaitAvailableShuffleWriterTaskLocations(id, 0L, 1000L).isDefined)
    }
    assert(worker.numCachedShuffles === 256)

    // Unregister 20 shuffles on the driver and trigger worker-side None eviction on them.
    (100 until 120).foreach { id =>
      master.unregisterShuffle(id)
      assert(worker.getAvailableShuffleWriterTaskLocations(id).isEmpty)
    }
    assert(worker.numCachedShuffles === 236)

    // Caching 40 new shuffles must evict the oldest remaining entries and enforce <= 256.
    (256 until 296).foreach { id =>
      master.registerShuffle(id, numMaps = 1, numReduces = 1, jobId = 1)
      assert(master.registerShuffleWriterTask(id, 0L, loc))
      assert(worker.awaitAvailableShuffleWriterTaskLocations(id, 0L, 1000L).isDefined)
      assert(worker.numCachedShuffles <= 256)
    }
    assert(worker.numCachedShuffles === 256)
  }

  test("watch timeout racing with writer registration never returns version ahead of locations") {
    val tracker = newTrackerMaster(new SparkConf(false))
    val numMaps = 50
    tracker.registerShuffle(shuffleId = 0, numMaps = numMaps, numReduces = 1, jobId = 1)

    val writerThread = new Thread(() => {
      (0 until numMaps).foreach { mapId =>
        tracker.registerShuffleWriterTask(
          0,
          mapId.toLong,
          StreamingShuffleTaskLocation(s"exec-$mapId", "127.0.0.1", 10000 + mapId))
        Thread.sleep(1L)
      }
    })
    writerThread.start()

    var version = 0L
    var seenSize = 0
    while (seenSize < numMaps) {
      val snap = tracker.awaitAvailableShuffleWriterTaskLocations(
        0, afterVersion = version, timeoutMs = 1L)
      assert(snap.isDefined)
      val VersionedShuffleLocationResponse(resp, snapVersion) = snap.get
      // Distinct mapIds 0..numMaps-1 are registered once each, so version must equal map size.
      assert(snapVersion === resp.shuffleTaskLocations.size.toLong)
      version = snapVersion
      seenSize = resp.shuffleTaskLocations.size
    }
    writerThread.join(5000L)
  }

  test("awaitAvailableShuffleWriterTaskLocations handles zero-mapper shuffles before and after " +
      "registration") {
    val master = newTrackerMaster()
    val worker = newTrackerWorker()
    val awaitRpcCount = new AtomicInteger(0)

    val rpcEnv = createRpcEnv("test")
    val rpcEndpoint = rpcEnv.setupEndpoint(
      StreamingShuffleOutputTracker.ENDPOINT_NAME,
      new StreamingShuffleOutputTrackerMasterEndpoint(rpcEnv, master, conf) {
        override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] = {
          case msg: AwaitAvailableStreamingShuffleTaskLocations =>
            awaitRpcCount.incrementAndGet()
            super.receiveAndReply(context)(msg)
          case other =>
            super.receiveAndReply(context)(other)
        }
      })
    master.trackerEndpoint = rpcEndpoint
    worker.trackerEndpoint = rpcEndpoint

    val shuffleId = 0
    // Before registration, worker returns None immediately without parking or caching.
    assert(worker.awaitAvailableShuffleWriterTaskLocations(shuffleId, 0L, 5000L).isEmpty)
    assert(awaitRpcCount.get() === 1)
    assert(worker.numCachedShuffles === 0)

    // Register a zero-mapper shuffle; worker returns empty locations with numShuffleWriterTasks = 0
    // immediately without waiting for timeoutMs, and caches it for subsequent readers.
    master.registerShuffle(shuffleId, numMaps = 0, numReduces = 2, jobId = 1)
    val expected = Some(VersionedShuffleLocationResponse(ShuffleLocationResponse(Map.empty, 0), 0L))
    assert(worker.awaitAvailableShuffleWriterTaskLocations(shuffleId, 0L, 30000L) === expected)
    assert(awaitRpcCount.get() === 2)
    assert(worker.awaitAvailableShuffleWriterTaskLocations(shuffleId, 0L, 30000L) === expected)
    assert(awaitRpcCount.get() === 2)
  }

  test("in-flight awaitAvailableShuffleWriterTaskLocations does not re-cache after " +
      "unregisterShuffle") {
    val worker = newTrackerWorker()
    val firstRpcStarted = new CountDownLatch(1)
    val firstReply = Promise[Option[VersionedShuffleLocationResponse]]()
    val askCount = new AtomicInteger(0)

    // Hold the first driver reply until after worker.unregisterShuffle runs so the reply callback
    // races directly against cleanup; subsequent driver lookups return None as after cleanup.
    worker.trackerEndpoint = new RpcEndpointRef(conf) {
      override def address: RpcAddress = null
      override def name: String = StreamingShuffleOutputTracker.ENDPOINT_NAME
      override def send(message: Any): Unit = {}
      override def ask[T: ClassTag](message: Any, timeout: RpcTimeout): Future[T] = {
        if (askCount.incrementAndGet() == 1) {
          firstRpcStarted.countDown()
          firstReply.future.asInstanceOf[Future[T]]
        } else {
          Future.successful(None).asInstanceOf[Future[T]]
        }
      }
    }

    val shuffleId = 7
    val staleSnapshot = VersionedShuffleLocationResponse(
      ShuffleLocationResponse(
        Map(0L -> StreamingShuffleTaskLocation("exec-1", "host-1", 9000)), 1),
      1L)

    val inFlightResult = new CompletableFuture[Option[VersionedShuffleLocationResponse]]()
    val readerThread = new Thread(() => {
      inFlightResult.complete(
        worker.awaitAvailableShuffleWriterTaskLocations(shuffleId, 0L, 5000L))
    })
    readerThread.start()
    assert(firstRpcStarted.await(5, TimeUnit.SECONDS))

    // Unregister while the first await RPC is still in flight; a concurrent caller arriving after
    // unregister must not coalesce onto the pre-unregister watch either.
    worker.unregisterShuffle(shuffleId)
    assert(worker.awaitAvailableShuffleWriterTaskLocations(shuffleId, 0L, 5000L).isEmpty)
    assert(askCount.get() === 2)

    // Deliver the late pre-unregister reply and verify it does not repopulate latestSnapshots.
    firstReply.success(Some(staleSnapshot))
    assert(inFlightResult.get(5, TimeUnit.SECONDS).contains(staleSnapshot))
    readerThread.join(5000L)

    assert(worker.numCachedShuffles === 0)
    assert(worker.awaitAvailableShuffleWriterTaskLocations(shuffleId, 0L, 5000L).isEmpty)
    assert(askCount.get() === 3)
  }
}
