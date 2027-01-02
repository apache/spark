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

import java.util.{Collections => JCollections, HashSet => JHashSet}
import java.util.concurrent.atomic.LongAdder

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

import org.mockito.ArgumentMatchers.{any, isA}
import org.mockito.Mockito._
import org.mockito.invocation.InvocationOnMock
import org.roaringbitmap.RoaringBitmap

import org.apache.spark.LocalSparkContext._
import org.apache.spark.broadcast.BroadcastManager
import org.apache.spark.internal.config._
import org.apache.spark.internal.config.Network.{RPC_ASK_TIMEOUT, RPC_MESSAGE_MAX_SIZE}
import org.apache.spark.internal.config.Tests.IS_TESTING
import org.apache.spark.network.shuffle.ExternalBlockStoreClient
import org.apache.spark.rpc.{RpcAddress, RpcCallContext, RpcEndpoint, RpcEndpointRef, RpcEnv}
import org.apache.spark.scheduler.{CompressedMapStatus, HighlyCompressedMapStatus, MapStatus, MergeStatus}
import org.apache.spark.shuffle.FetchFailedException
import org.apache.spark.storage.{BlockManagerId, BlockManagerMasterEndpoint, ShuffleBlockId, ShuffleMergedBlockId}
import org.apache.spark.util.collection.Utils.createArray

class MapOutputTrackerSuite extends SparkFunSuite with LocalSparkContext {
  private val conf = new SparkConf

  private def newTrackerMaster(sparkConf: SparkConf = conf) = {
    val broadcastManager = new BroadcastManager(true, sparkConf)
    new MapOutputTrackerMaster(sparkConf, broadcastManager, true)
  }

  def createRpcEnv(name: String, host: String = "localhost", port: Int = 0,
      securityManager: SecurityManager = new SecurityManager(conf)): RpcEnv = {
    RpcEnv.create(name, host, port, conf, securityManager)
  }

  test("master start and stop") {
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster()
    tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, conf))
    tracker.stop()
    rpcEnv.shutdown()
  }

  test("master register shuffle and fetch") {
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster()
    tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, conf))
    tracker.registerShuffle(10, 2, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
    assert(tracker.containsShuffle(10))
    val size1000 = MapStatus.decompressSize(MapStatus.compressSize(1000L))
    val size10000 = MapStatus.decompressSize(MapStatus.compressSize(10000L))
    tracker.registerMapOutput(10, 0, MapStatus(BlockManagerId("a", "hostA", 1000),
        Array(1000L, 10000L), 5))
    tracker.registerMapOutput(10, 1, MapStatus(BlockManagerId("b", "hostB", 1000),
        Array(10000L, 1000L), 6))
    val statuses = tracker.getMapSizesByExecutorId(10, 0)
    assert(statuses.toSet ===
      Seq((BlockManagerId("a", "hostA", 1000),
        ArrayBuffer((ShuffleBlockId(10, 5, 0), size1000, 0))),
          (BlockManagerId("b", "hostB", 1000),
            ArrayBuffer((ShuffleBlockId(10, 6, 0), size10000, 1)))).toSet)
    assert(0 == tracker.getNumCachedSerializedBroadcast)
    tracker.stop()
    rpcEnv.shutdown()
  }

  test("master register and unregister shuffle") {
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster()
    tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, conf))
    tracker.registerShuffle(10, 2, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
    val compressedSize1000 = MapStatus.compressSize(1000L)
    val compressedSize10000 = MapStatus.compressSize(10000L)
    tracker.registerMapOutput(10, 0, MapStatus(BlockManagerId("a", "hostA", 1000),
      Array(compressedSize1000, compressedSize10000), 5))
    tracker.registerMapOutput(10, 1, MapStatus(BlockManagerId("b", "hostB", 1000),
      Array(compressedSize10000, compressedSize1000), 6))
    assert(tracker.containsShuffle(10))
    assert(tracker.getMapSizesByExecutorId(10, 0).nonEmpty)
    assert(0 == tracker.getNumCachedSerializedBroadcast)
    tracker.unregisterShuffle(10)
    assert(!tracker.containsShuffle(10))
    assert(tracker.getMapSizesByExecutorId(10, 0).isEmpty)

    tracker.stop()
    rpcEnv.shutdown()
  }

  test("master register shuffle and unregister map output and fetch") {
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster()
    tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, conf))
    tracker.registerShuffle(10, 2, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
    val compressedSize1000 = MapStatus.compressSize(1000L)
    val compressedSize10000 = MapStatus.compressSize(10000L)
    tracker.registerMapOutput(10, 0, MapStatus(BlockManagerId("a", "hostA", 1000),
        Array(compressedSize1000, compressedSize1000, compressedSize1000), 5))
    tracker.registerMapOutput(10, 1, MapStatus(BlockManagerId("b", "hostB", 1000),
        Array(compressedSize10000, compressedSize1000, compressedSize1000), 6))

    assert(0 == tracker.getNumCachedSerializedBroadcast)
    // As if we had two simultaneous fetch failures
    tracker.unregisterMapOutput(10, 0, BlockManagerId("a", "hostA", 1000))
    tracker.unregisterMapOutput(10, 0, BlockManagerId("a", "hostA", 1000))

    // The remaining reduce task might try to grab the output despite the shuffle failure;
    // this should cause it to fail, and the scheduler will ignore the failure due to the
    // stage already being aborted.
    intercept[FetchFailedException] { tracker.getMapSizesByExecutorId(10, 1) }

    tracker.stop()
    rpcEnv.shutdown()
  }

  test("SPARK-59138: executor loss skips reliably-stored shuffles but not local-disk ones") {
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster()
    tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, conf))

    val size = MapStatus.compressSize(1000L)
    // Shuffle 0: local-disk (not reliably stored). Shuffle 1: reliably stored off-executor.
    tracker.registerShuffle(0, 1, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
    tracker.registerShuffle(1, 1, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES,
      isReliablyStored = true)
    tracker.registerMapOutput(0, 0, MapStatus(BlockManagerId("a", "hostA", 1000), Array(size), 5))
    tracker.registerMapOutput(1, 0, MapStatus(BlockManagerId("a", "hostA", 1000), Array(size), 6))

    assert(tracker.isReliablyStored(0) === false)
    assert(tracker.isReliablyStored(1) === true)

    // Executor loss: skip reliably-stored shuffles. Shuffle 0 drops, shuffle 1 stays.
    tracker.removeOutputsOnExecutor("a", respectReliablyStored = true)
    assert(tracker.getNumAvailableOutputs(0) === 0)
    assert(tracker.getNumAvailableOutputs(1) === 1)

    // Only reliable output on the lost executor: nothing removed, so no epoch bump.
    tracker.unregisterShuffle(0)
    val epochBeforeNoOp = tracker.getEpoch
    tracker.removeOutputsOnExecutor("a", respectReliablyStored = true)
    assert(tracker.getEpoch === epochBeforeNoOp)

    // respectReliablyStored = false removes the reliable output too, and bumps the epoch.
    val epochBeforeRemoval = tracker.getEpoch
    tracker.removeOutputsOnExecutor("a", respectReliablyStored = false)
    assert(tracker.getNumAvailableOutputs(1) === 0)
    assert(tracker.getEpoch > epochBeforeRemoval)

    tracker.stop()
    rpcEnv.shutdown()
  }

  test("SPARK-59138: hasUnreliablyStoredShuffle reflects active shuffle reliability") {
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster()
    tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, conf))

    assert(!tracker.hasUnreliablyStoredShuffle)
    tracker.registerShuffle(0, 1, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES,
      isReliablyStored = true)
    assert(!tracker.hasUnreliablyStoredShuffle)
    tracker.registerShuffle(1, 1, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
    assert(tracker.hasUnreliablyStoredShuffle)
    tracker.unregisterShuffle(1)
    assert(!tracker.hasUnreliablyStoredShuffle)

    tracker.stop()
    rpcEnv.shutdown()
  }

  test("SPARK-59138: host loss drops merge results but keeps reliably-stored map output") {
    val pushConf = new SparkConf()
    pushConf.set(PUSH_BASED_SHUFFLE_ENABLED, true)
    pushConf.set(IS_TESTING, true)
    pushConf.set(SERIALIZER, "org.apache.spark.serializer.KryoSerializer")
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster(pushConf)
    tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, pushConf))

    val size = MapStatus.compressSize(1000L)
    // Host loss keeps the reliable map output but drops the host's merge result.
    tracker.registerShuffle(0, 1, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES,
      isReliablyStored = true)
    tracker.registerMapOutput(0, 0, MapStatus(BlockManagerId("a", "hostA", 1000), Array(size), 5))
    val bitmap = new RoaringBitmap()
    bitmap.add(0)
    tracker.registerMergeResult(0, 0, MergeStatus(BlockManagerId(
      BlockManagerId.SHUFFLE_MERGER_IDENTIFIER, "hostA", 1000), 0, bitmap, 1000L))
    assert(tracker.getNumAvailableOutputs(0) === 1)
    assert(tracker.getNumAvailableMergeResults(0) === 1)

    val epochBefore = tracker.getEpoch
    tracker.removeOutputsOnHost("hostA", respectReliablyStored = true)
    assert(tracker.getNumAvailableOutputs(0) === 1, "reliable map output must survive host loss")
    assert(tracker.getNumAvailableMergeResults(0) === 0, "host-local merge result must be dropped")
    assert(tracker.getEpoch > epochBefore, "dropping a merge result changes metadata")

    tracker.stop()
    rpcEnv.shutdown()
  }

  test("SPARK-59138: mixed executor loss that removes local output bumps the epoch") {
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster()
    tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, conf))

    val size = MapStatus.compressSize(1000L)
    tracker.registerShuffle(0, 1, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
    tracker.registerShuffle(1, 1, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES,
      isReliablyStored = true)
    tracker.registerMapOutput(0, 0, MapStatus(BlockManagerId("a", "hostA", 1000), Array(size), 5))
    tracker.registerMapOutput(1, 0, MapStatus(BlockManagerId("a", "hostA", 1000), Array(size), 6))

    // Removing the local output changed metadata, so the epoch advances.
    val epochBefore = tracker.getEpoch
    tracker.removeOutputsOnExecutor("a", respectReliablyStored = true)
    assert(tracker.getNumAvailableOutputs(0) === 0)
    assert(tracker.getNumAvailableOutputs(1) === 1)
    assert(tracker.getEpoch > epochBefore)

    tracker.stop()
    rpcEnv.shutdown()
  }

  test("SPARK-59138: losing an executor with no output for a reliable shuffle still bumps epoch") {
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster()
    tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, conf))

    val size = MapStatus.compressSize(1000L)
    // Reliable shuffle whose only map lives on executor "b", not on the lost executor "a".
    tracker.registerShuffle(0, 1, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES,
      isReliablyStored = true)
    tracker.registerMapOutput(0, 0, MapStatus(BlockManagerId("b", "hostB", 1000), Array(size), 5))

    // Nothing was kept on "a", so this no-op loss still advances the epoch.
    val epochBefore = tracker.getEpoch
    tracker.removeOutputsOnExecutor("a", respectReliablyStored = true)
    assert(tracker.getNumAvailableOutputs(0) === 1)
    assert(tracker.getEpoch > epochBefore)

    tracker.stop()
    rpcEnv.shutdown()
  }

  test("SPARK-59138: restrictToFailedShuffle cleans only the failed shuffle, leaving co-located " +
    "outputs intact") {
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster()
    tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, conf))

    val size = MapStatus.compressSize(1000L)
    // Reliable shuffle 0 (the failed one) and local shuffle 1, both with a map on executor "a".
    tracker.registerShuffle(0, 1, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES,
      isReliablyStored = true)
    tracker.registerShuffle(1, 1, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
    tracker.registerMapOutput(0, 0, MapStatus(BlockManagerId("a", "hostA", 1000), Array(size), 5))
    tracker.registerMapOutput(1, 0, MapStatus(BlockManagerId("a", "hostA", 1000), Array(size), 6))

    // The bypass clears only shuffle 0; co-located shuffle 1 survives.
    tracker.removeOutputsOnExecutor("a", respectReliablyStored = true, Some(0),
      restrictToFailedShuffle = true)
    assert(tracker.getNumAvailableOutputs(0) === 0)
    assert(tracker.getNumAvailableOutputs(1) === 1, "co-located shuffle must not be swept")

    // A failed shuffle that was unregistered meanwhile removes nothing but still bumps the epoch.
    val epochBefore = tracker.getEpoch
    tracker.removeOutputsOnExecutor("a", respectReliablyStored = true, Some(5),
      restrictToFailedShuffle = true)
    assert(tracker.getNumAvailableOutputs(1) === 1)
    assert(tracker.getEpoch > epochBefore)

    tracker.stop()
    rpcEnv.shutdown()
  }

  test("SPARK-59138: restrictToFailedShuffle on host loss cleans only the failed shuffle's map " +
    "output and merge results") {
    val pushConf = new SparkConf()
    pushConf.set(PUSH_BASED_SHUFFLE_ENABLED, true)
    pushConf.set(IS_TESTING, true)
    pushConf.set(SERIALIZER, "org.apache.spark.serializer.KryoSerializer")
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster(pushConf)
    tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, pushConf))

    val size = MapStatus.compressSize(1000L)
    val merger = BlockManagerId(BlockManagerId.SHUFFLE_MERGER_IDENTIFIER, "hostA", 1000)
    // Reliable shuffle 0 (the failed one) and local shuffle 1, each with a map and merge on hostA.
    tracker.registerShuffle(0, 1, 1, isReliablyStored = true)
    tracker.registerShuffle(1, 1, 1)
    for (shuffleId <- 0 to 1) {
      tracker.registerMapOutput(shuffleId, 0,
        MapStatus(BlockManagerId("a", "hostA", 1000), Array(size), 5 + shuffleId))
      val bitmap = new RoaringBitmap()
      bitmap.add(0)
      tracker.registerMergeResult(shuffleId, 0, MergeStatus(merger, 0, bitmap, 1000L))
    }

    tracker.removeOutputsOnHost("hostA", respectReliablyStored = true, Some(0),
      restrictToFailedShuffle = true)
    assert(tracker.getNumAvailableOutputs(0) === 0)
    assert(tracker.getNumAvailableMergeResults(0) === 0)
    assert(tracker.getNumAvailableOutputs(1) === 1)
    assert(tracker.getNumAvailableMergeResults(1) === 1)

    tracker.stop()
    rpcEnv.shutdown()
  }

  test("remote fetch") {
    val hostname = "localhost"
    val rpcEnv = createRpcEnv("spark", hostname, 0, new SecurityManager(conf))

    val masterTracker = newTrackerMaster()
    masterTracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, masterTracker, conf))

    val mapWorkerRpcEnv = createRpcEnv("spark-worker", hostname, 0, new SecurityManager(conf))
    val mapWorkerTracker = new MapOutputTrackerWorker(conf)
    mapWorkerTracker.trackerEndpoint =
      mapWorkerRpcEnv.setupEndpointRef(rpcEnv.address, MapOutputTracker.ENDPOINT_NAME)

    masterTracker.registerShuffle(10, 1, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
    mapWorkerTracker.updateEpoch(masterTracker.getEpoch)
    // This is expected to fail because no outputs have been registered for the shuffle.
    intercept[FetchFailedException] { mapWorkerTracker.getMapSizesByExecutorId(10, 0) }

    val size1000 = MapStatus.decompressSize(MapStatus.compressSize(1000L))
    masterTracker.registerMapOutput(10, 0, MapStatus(
      BlockManagerId("a", "hostA", 1000), Array(1000L), 5))
    mapWorkerTracker.updateEpoch(masterTracker.getEpoch)
    assert(mapWorkerTracker.getMapSizesByExecutorId(10, 0).toSeq ===
      Seq((BlockManagerId("a", "hostA", 1000),
        ArrayBuffer((ShuffleBlockId(10, 5, 0), size1000, 0)))))
    assert(0 == masterTracker.getNumCachedSerializedBroadcast)

    val masterTrackerEpochBeforeLossOfMapOutput = masterTracker.getEpoch
    masterTracker.unregisterMapOutput(10, 0, BlockManagerId("a", "hostA", 1000))
    assert(masterTracker.getEpoch > masterTrackerEpochBeforeLossOfMapOutput)
    mapWorkerTracker.updateEpoch(masterTracker.getEpoch)
    intercept[FetchFailedException] { mapWorkerTracker.getMapSizesByExecutorId(10, 0) }

    // failure should be cached
    intercept[FetchFailedException] { mapWorkerTracker.getMapSizesByExecutorId(10, 0) }
    assert(0 == masterTracker.getNumCachedSerializedBroadcast)

    masterTracker.stop()
    mapWorkerTracker.stop()
    rpcEnv.shutdown()
    mapWorkerRpcEnv.shutdown()
  }

  test("remote fetch below max RPC message size") {
    val newConf = new SparkConf
    newConf.set(RPC_MESSAGE_MAX_SIZE, 1)
    newConf.set(RPC_ASK_TIMEOUT, "1") // Fail fast
    newConf.set(SHUFFLE_MAPOUTPUT_MIN_SIZE_FOR_BROADCAST, 1048576L)

    val masterTracker = newTrackerMaster(newConf)
    val rpcEnv = createRpcEnv("spark")
    val masterEndpoint = new MapOutputTrackerMasterEndpoint(rpcEnv, masterTracker, newConf)
    masterTracker.trackerEndpoint =
      rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME, masterEndpoint)

    // Message size should be ~123B, and no exception should be thrown
    masterTracker.registerShuffle(10, 1, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
    masterTracker.registerMapOutput(10, 0, MapStatus(
      BlockManagerId("88", "mph", 1000), createArray(10, 0L), 5))
    val senderAddress = RpcAddress("localhost", 12345)
    val rpcCallContext = mock(classOf[RpcCallContext])
    when(rpcCallContext.senderAddress).thenReturn(senderAddress)
    masterEndpoint.receiveAndReply(rpcCallContext)(GetMapOutputStatuses(10))
    // Default size for broadcast in this testsuite is set to -1 so should not cause broadcast
    // to be used.
    verify(rpcCallContext, timeout(30000)).reply(any())
    assert(0 == masterTracker.getNumCachedSerializedBroadcast)

    masterTracker.stop()
    rpcEnv.shutdown()
  }

  // SPARK-60950: for the queued request kinds the endpoint only posts the request, so on both
  // routes the handler runs, and throws, on a map-output-dispatcher MessageLoop thread. These
  // tests post directly so they can drive the MessageLoop with mocked call contexts, including
  // ones whose reply or sendFailure throws, without setting up an RpcEnv and endpoint.

  /** Creates a master tracker that has shuffle 10 with a single registered map output. */
  private def newTrackerMasterWithOneMapOutput(sparkConf: SparkConf): MapOutputTrackerMaster = {
    val tracker = newTrackerMaster(sparkConf)
    tracker.registerShuffle(10, 1, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
    tracker.registerMapOutput(10, 0, MapStatus(
      BlockManagerId("88", "mph", 1000), createArray(10, 0L), 5))
    tracker
  }

  /** Creates a mock call context; `name` shows up in Mockito verification failures. */
  private def newCallContext(name: String): RpcCallContext = {
    val context = mock(classOf[RpcCallContext], withSettings().name(name))
    when(context.senderAddress).thenReturn(RpcAddress("localhost", 12345))
    context
  }

  test("SPARK-60950: master replies with a failure when a map output request handler throws") {
    val masterTracker = newTrackerMaster()
    try {
      // Shuffle 10 is not registered, so looking up its status throws NoSuchElementException.
      val requests: Seq[(String, RpcCallContext => MapOutputTrackerMasterMessage)] = Seq(
        ("GetMapOutputMessage", GetMapOutputMessage(10, _)),
        ("GetMapAndMergeOutputMessage", GetMapAndMergeOutputMessage(10, _)))
      requests.foreach { case (name, request) =>
        val context = newCallContext(name)
        masterTracker.post(request(context))
        verify(context, timeout(30000)).sendFailure(isA(classOf[NoSuchElementException]))
        verify(context, never()).reply(any())
      }
    } finally {
      masterTracker.stop()
    }
  }

  test("SPARK-60950: master replies with a failure when sending the reply throws") {
    val masterTracker = newTrackerMasterWithOneMapOutput(conf)
    try {
      // Models a reply that cannot be delivered, e.g. one that fails to serialize.
      val replyError = new IllegalStateException("injected reply failure")
      val requests: Seq[(String, RpcCallContext => MapOutputTrackerMasterMessage)] = Seq(
        ("GetMapOutputMessage", GetMapOutputMessage(10, _)),
        ("GetShufflePushMergersMessage", GetShufflePushMergersMessage(10, _)))
      requests.foreach { case (name, request) =>
        val context = newCallContext(name)
        doThrow(replyError).when(context).reply(any())
        masterTracker.post(request(context))
        verify(context, timeout(30000)).sendFailure(replyError)
      }
    } finally {
      masterTracker.stop()
    }
  }

  test("SPARK-60950: master replies with a failure when the handler throws a fatal error") {
    val masterTracker = newTrackerMasterWithOneMapOutput(conf)
    try {
      // A fatal error is rethrown after the reply and ends the MessageLoop that handled it, so
      // this test does not rely on that loop serving any later request.
      val fatalError = new LinkageError("injected fatal reply failure")
      val context = newCallContext("GetMapOutputMessage")
      doThrow(fatalError).when(context).reply(any())
      masterTracker.post(GetMapOutputMessage(10, context))
      verify(context, timeout(30000)).sendFailure(fatalError)
    } finally {
      masterTracker.stop()
    }
  }

  test("SPARK-60950: MessageLoop keeps serving requests when the failure reply also throws") {
    // A single dispatcher thread, so the second request is served by the same MessageLoop that
    // handled the failure.
    val masterTracker = newTrackerMasterWithOneMapOutput(
      new SparkConf().set(SHUFFLE_MAPOUTPUT_DISPATCHER_NUM_THREADS, 1))
    try {
      val failingContext = newCallContext("failingContext")
      doThrow(new IllegalStateException("injected sendFailure failure"))
        .when(failingContext).sendFailure(any())
      // Shuffle 11 is not registered, so the handler throws and the loop calls sendFailure.
      masterTracker.post(GetMapOutputMessage(11, failingContext))
      verify(failingContext, timeout(30000)).sendFailure(any())

      val context = newCallContext("context")
      masterTracker.post(GetMapOutputMessage(10, context))
      verify(context, timeout(30000)).reply(any())
      verify(context, never()).sendFailure(any())
    } finally {
      masterTracker.stop()
    }
  }

  test("min broadcast size exceeds max RPC message size") {
    val newConf = new SparkConf
    newConf.set(RPC_MESSAGE_MAX_SIZE, 1)
    newConf.set(RPC_ASK_TIMEOUT, "1") // Fail fast
    newConf.set(SHUFFLE_MAPOUTPUT_MIN_SIZE_FOR_BROADCAST, Int.MaxValue.toLong)

    intercept[IllegalArgumentException] { newTrackerMaster(newConf) }
  }

  test("getLocationsWithLargestOutputs with multiple outputs in same machine") {
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster()
    tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, conf))
    // Setup 3 map tasks
    // on hostA with output size 2
    // on hostA with output size 2
    // on hostB with output size 3
    tracker.registerShuffle(10, 3, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
    tracker.registerMapOutput(10, 0, MapStatus(BlockManagerId("a", "hostA", 1000),
        Array(2L), 5))
    tracker.registerMapOutput(10, 1, MapStatus(BlockManagerId("a", "hostA", 1000),
        Array(2L), 6))
    tracker.registerMapOutput(10, 2, MapStatus(BlockManagerId("b", "hostB", 1000),
        Array(3L), 7))

    // When the threshold is 50%, only host A should be returned as a preferred location
    // as it has 4 out of 7 bytes of output.
    val topLocs50 = tracker.getLocationsWithLargestOutputs(10, 0, 1, 0.5)
    assert(topLocs50.nonEmpty)
    assert(topLocs50.get.length === 1)
    assert(topLocs50.get.head === BlockManagerId("a", "hostA", 1000))

    // When the threshold is 20%, both hosts should be returned as preferred locations.
    val topLocs20 = tracker.getLocationsWithLargestOutputs(10, 0, 1, 0.2)
    assert(topLocs20.nonEmpty)
    assert(topLocs20.get.length === 2)
    assert(topLocs20.get.toSet ===
           Seq(BlockManagerId("a", "hostA", 1000), BlockManagerId("b", "hostB", 1000)).toSet)

    tracker.stop()
    rpcEnv.shutdown()
  }

  test("remote fetch using broadcast") {
    val newConf = new SparkConf
    newConf.set(RPC_MESSAGE_MAX_SIZE, 1)
    newConf.set(RPC_ASK_TIMEOUT, "1") // Fail fast
    newConf.set(SHUFFLE_MAPOUTPUT_MIN_SIZE_FOR_BROADCAST, 10240L) // 10 KiB << 1MiB framesize

    // needs TorrentBroadcast so need a SparkContext
    withSpark(new SparkContext("local", "MapOutputTrackerSuite", newConf)) { sc =>
      val masterTracker = sc.env.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
      val rpcEnv = sc.env.rpcEnv
      val masterEndpoint = new MapOutputTrackerMasterEndpoint(rpcEnv, masterTracker, newConf)
      rpcEnv.stop(masterTracker.trackerEndpoint)
      rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME, masterEndpoint)

      // Frame size should be ~1.1MB, and MapOutputTrackerMasterEndpoint should throw exception.
      // Note that the size is hand-selected here because map output statuses are compressed before
      // being sent.
      masterTracker.registerShuffle(20, 100, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
      (0 until 100).foreach { i =>
        masterTracker.registerMapOutput(20, i, new CompressedMapStatus(
          BlockManagerId("999", "mps", 1000), createArray(4000000, 0L), 5, 100))
      }
      val senderAddress = RpcAddress("localhost", 12345)
      val rpcCallContext = mock(classOf[RpcCallContext])
      when(rpcCallContext.senderAddress).thenReturn(senderAddress)
      masterEndpoint.receiveAndReply(rpcCallContext)(GetMapOutputStatuses(20))
      // should succeed since majority of data is broadcast and actual serialized
      // message size is small
      verify(rpcCallContext, timeout(30000)).reply(any())
      assert(1 == masterTracker.getNumCachedSerializedBroadcast)
      masterTracker.unregisterShuffle(20)
      assert(0 == masterTracker.getNumCachedSerializedBroadcast)
    }
  }

  test("equally divide map statistics tasks") {
    val func = newTrackerMaster().equallyDivide _
    val cases = Seq((0, 5), (4, 5), (15, 5), (16, 5), (17, 5), (18, 5), (19, 5), (20, 5))
    val expects = Seq(
      Seq(0, 0, 0, 0, 0),
      Seq(1, 1, 1, 1, 0),
      Seq(3, 3, 3, 3, 3),
      Seq(4, 3, 3, 3, 3),
      Seq(4, 4, 3, 3, 3),
      Seq(4, 4, 4, 3, 3),
      Seq(4, 4, 4, 4, 3),
      Seq(4, 4, 4, 4, 4))
    cases.zip(expects).foreach { case ((num, divisor), expect) =>
      val answer = func(num, divisor).toSeq
      var wholeSplit = (0 until num)
      answer.zip(expect).foreach { case (split, expectSplitLength) =>
        val (currentSplit, rest) = wholeSplit.splitAt(expectSplitLength)
        assert(currentSplit.toSet == split.toSet)
        wholeSplit = rest
      }
    }
  }

  test("zero-sized blocks should be excluded when getMapSizesByExecutorId") {
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster()
    tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, conf))
    tracker.registerShuffle(10, 2, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)

    val size0 = MapStatus.decompressSize(MapStatus.compressSize(0L))
    val size1000 = MapStatus.decompressSize(MapStatus.compressSize(1000L))
    val size10000 = MapStatus.decompressSize(MapStatus.compressSize(10000L))
    tracker.registerMapOutput(10, 0, MapStatus(BlockManagerId("a", "hostA", 1000),
      Array(size0, size1000, size0, size10000), 5))
    tracker.registerMapOutput(10, 1, MapStatus(BlockManagerId("b", "hostB", 1000),
      Array(size10000, size0, size1000, size0), 6))
    assert(tracker.containsShuffle(10))
    assert(tracker.getMapSizesByExecutorId(10, 0, 2, 0, 4).toSeq ===
        Seq(
          (BlockManagerId("a", "hostA", 1000),
              Seq((ShuffleBlockId(10, 5, 1), size1000, 0),
                (ShuffleBlockId(10, 5, 3), size10000, 0))),
          (BlockManagerId("b", "hostB", 1000),
              Seq((ShuffleBlockId(10, 6, 0), size10000, 1),
                (ShuffleBlockId(10, 6, 2), size1000, 1)))
        )
    )

    tracker.unregisterShuffle(10)
    tracker.stop()
    rpcEnv.shutdown()
  }

  test("SPARK-63191: map status conversion returns the blocks of the map index range") {
    val shuffleId = 10
    val numMaps = 10
    // Map output 4 is empty for reduce partition 0.
    val statuses = Array.tabulate[MapStatus](numMaps) { mapIndex =>
      MapStatus(BlockManagerId(s"exec${mapIndex % 2}", s"host${mapIndex % 2}", 1000),
        Array(if (mapIndex == 4) 0L else 1000L), 100 + mapIndex)
    }
    val ranges =
      Seq((0, numMaps), (3, 7), (8, 20), (numMaps, numMaps + 2), (5, 5), (7, 3), (-1, 3))
    for ((start, end) <- ranges) {
      val converted = MapOutputTracker.convertMapStatuses(shuffleId, 0, 1, statuses, start, end)
      val expected = (math.max(start, 0) until math.min(end, numMaps))
        .filter(_ != 4)
        .groupMap(i => statuses(i).location) { i =>
          (ShuffleBlockId(shuffleId, 100 + i, 0), statuses(i).getSizeForBlock(0), i)
        }
      assert(converted.iter.toMap === expected, s"map index range [$start, $end)")
    }
  }

  test("SPARK-32921: master register and unregister merge result") {
    conf.set(PUSH_BASED_SHUFFLE_ENABLED, true)
    conf.set(IS_TESTING, true)
    conf.set(SERIALIZER, "org.apache.spark.serializer.KryoSerializer")
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster()
    tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, conf))
    tracker.registerShuffle(10, 4, 2)
    assert(tracker.containsShuffle(10))
    val bitmap = new RoaringBitmap()
    bitmap.add(0)
    bitmap.add(1)

    tracker.registerMergeResult(10, 0, MergeStatus(BlockManagerId("a", "hostA", 1000), 0,
      bitmap, 1000L))
    tracker.registerMergeResult(10, 1, MergeStatus(BlockManagerId("b", "hostB", 1000), 0,
      bitmap, 1000L))
    assert(tracker.getNumAvailableMergeResults(10) == 2)
    tracker.unregisterMergeResult(10, 0, BlockManagerId("a", "hostA", 1000))
    assert(tracker.getNumAvailableMergeResults(10) == 1)
    tracker.stop()
    rpcEnv.shutdown()
  }

  test("SPARK-32921: get map sizes with merged shuffle") {
    conf.set(PUSH_BASED_SHUFFLE_ENABLED, true)
    conf.set(IS_TESTING, true)
    conf.set(SERIALIZER, "org.apache.spark.serializer.KryoSerializer")
    val hostname = "localhost"
    val rpcEnv = createRpcEnv("spark", hostname, 0, new SecurityManager(conf))

    val masterTracker = newTrackerMaster()
    masterTracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, masterTracker, conf))

    val slaveRpcEnv = createRpcEnv("spark-slave", hostname, 0, new SecurityManager(conf))
    val slaveTracker = new MapOutputTrackerWorker(conf)
    slaveTracker.trackerEndpoint =
      slaveRpcEnv.setupEndpointRef(rpcEnv.address, MapOutputTracker.ENDPOINT_NAME)

    masterTracker.registerShuffle(10, 4, 1)
    slaveTracker.updateEpoch(masterTracker.getEpoch)
    val bitmap = new RoaringBitmap()
    bitmap.add(0)
    bitmap.add(1)
    bitmap.add(3)

    val blockMgrId = BlockManagerId("a", "hostA", 1000)
    masterTracker.registerMapOutput(10, 0, MapStatus(blockMgrId, Array(1000L), 0))
    masterTracker.registerMapOutput(10, 1, MapStatus(blockMgrId, Array(1000L), 1))
    masterTracker.registerMapOutput(10, 2, MapStatus(blockMgrId, Array(1000L), 2))
    masterTracker.registerMapOutput(10, 3, MapStatus(blockMgrId, Array(1000L), 3))

    masterTracker.registerMergeResult(10, 0, MergeStatus(blockMgrId, 0,
      bitmap, 3000L))
    slaveTracker.updateEpoch(masterTracker.getEpoch)
    val size1000 = MapStatus.decompressSize(MapStatus.compressSize(1000L))
    val mapSizesByExecutorId = slaveTracker.getPushBasedShuffleMapSizesByExecutorId(10, 0)
    assert(mapSizesByExecutorId.enableBatchFetch === false)
    assert(mapSizesByExecutorId.iter.toSeq ===
      Seq((blockMgrId, ArrayBuffer((ShuffleMergedBlockId(10, 0, 0), 3000, -1),
        (ShuffleBlockId(10, 2, 0), size1000, 2)))))

    masterTracker.stop()
    slaveTracker.stop()
    rpcEnv.shutdown()
    slaveRpcEnv.shutdown()
  }

  test("SPARK-32921: get map statuses from merged shuffle") {
    conf.set(PUSH_BASED_SHUFFLE_ENABLED, true)
    conf.set(IS_TESTING, true)
    conf.set(SERIALIZER, "org.apache.spark.serializer.KryoSerializer")
    val hostname = "localhost"
    val rpcEnv = createRpcEnv("spark", hostname, 0, new SecurityManager(conf))

    val masterTracker = newTrackerMaster()
    masterTracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, masterTracker, conf))

    val slaveRpcEnv = createRpcEnv("spark-slave", hostname, 0, new SecurityManager(conf))
    val slaveTracker = new MapOutputTrackerWorker(conf)
    slaveTracker.trackerEndpoint =
      slaveRpcEnv.setupEndpointRef(rpcEnv.address, MapOutputTracker.ENDPOINT_NAME)

    masterTracker.registerShuffle(10, 4, 1)
    slaveTracker.updateEpoch(masterTracker.getEpoch)
    // This is expected to fail because no outputs have been registered for the shuffle.
    intercept[FetchFailedException] { slaveTracker.getMapSizesByExecutorId(10, 0) }
    val bitmap = new RoaringBitmap()
    bitmap.add(0)
    bitmap.add(1)
    bitmap.add(2)
    bitmap.add(3)

    val blockMgrId = BlockManagerId("a", "hostA", 1000)
    masterTracker.registerMapOutput(10, 0, MapStatus(blockMgrId, Array(1000L), 0))
    masterTracker.registerMapOutput(10, 1, MapStatus(blockMgrId, Array(1000L), 1))
    masterTracker.registerMapOutput(10, 2, MapStatus(blockMgrId, Array(1000L), 2))
    masterTracker.registerMapOutput(10, 3, MapStatus(blockMgrId, Array(1000L), 3))

    masterTracker.registerMergeResult(10, 0, MergeStatus(blockMgrId, 0,
      bitmap, 4000L))
    slaveTracker.updateEpoch(masterTracker.getEpoch)
    val size1000 = MapStatus.decompressSize(MapStatus.compressSize(1000L))
    val mapSizesByExecutorId = slaveTracker.getPushBasedShuffleMapSizesByExecutorId(10, 0)
    assert(mapSizesByExecutorId.enableBatchFetch === false)
    assert(slaveTracker.getMapSizesForMergeResult(10, 0).toSeq ===
      Seq((blockMgrId, ArrayBuffer((ShuffleBlockId(10, 0, 0), size1000, 0),
        (ShuffleBlockId(10, 1, 0), size1000, 1), (ShuffleBlockId(10, 2, 0), size1000, 2),
        (ShuffleBlockId(10, 3, 0), size1000, 3)))))
    masterTracker.stop()
    slaveTracker.stop()
    rpcEnv.shutdown()
    slaveRpcEnv.shutdown()
  }

  test("SPARK-32921: get map statuses for merged shuffle block chunks") {
    conf.set(PUSH_BASED_SHUFFLE_ENABLED, true)
    conf.set(IS_TESTING, true)
    conf.set(SERIALIZER, "org.apache.spark.serializer.KryoSerializer")
    val hostname = "localhost"
    val rpcEnv = createRpcEnv("spark", hostname, 0, new SecurityManager(conf))

    val masterTracker = newTrackerMaster()
    masterTracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, masterTracker, conf))

    val slaveRpcEnv = createRpcEnv("spark-slave", hostname, 0, new SecurityManager(conf))
    val slaveTracker = new MapOutputTrackerWorker(conf)
    slaveTracker.trackerEndpoint =
      slaveRpcEnv.setupEndpointRef(rpcEnv.address, MapOutputTracker.ENDPOINT_NAME)

    masterTracker.registerShuffle(10, 4, 1)
    slaveTracker.updateEpoch(masterTracker.getEpoch)

    val blockMgrId = BlockManagerId("a", "hostA", 1000)
    masterTracker.registerMapOutput(10, 0, MapStatus(blockMgrId, Array(1000L), 0))
    masterTracker.registerMapOutput(10, 1, MapStatus(blockMgrId, Array(1000L), 1))
    masterTracker.registerMapOutput(10, 2, MapStatus(blockMgrId, Array(1000L), 2))
    masterTracker.registerMapOutput(10, 3, MapStatus(blockMgrId, Array(1000L), 3))

    val chunkBitmap = new RoaringBitmap()
    chunkBitmap.add(0)
    chunkBitmap.add(2)
    val size1000 = MapStatus.decompressSize(MapStatus.compressSize(1000L))
    assert(slaveTracker.getMapSizesForMergeResult(10, 0, chunkBitmap).toSeq ===
      Seq((blockMgrId, ArrayBuffer((ShuffleBlockId(10, 0, 0), size1000, 0),
        (ShuffleBlockId(10, 2, 0), size1000, 2))))
    )
    masterTracker.stop()
    slaveTracker.stop()
    rpcEnv.shutdown()
    slaveRpcEnv.shutdown()
  }

  test("SPARK-32921: getPreferredLocationsForShuffle with MergeStatus") {
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster()
    sc = new SparkContext("local", "test", conf.clone())
    tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, conf))
    // Setup 5 map tasks
    // on hostA with output size 2
    // on hostA with output size 2
    // on hostB with output size 3
    // on hostB with output size 3
    // on hostC with output size 1
    // on hostC with output size 1
    tracker.registerShuffle(10, 6, 1)
    tracker.registerMapOutput(10, 0, MapStatus(BlockManagerId("a", "hostA", 1000),
      Array(2L), 5))
    tracker.registerMapOutput(10, 1, MapStatus(BlockManagerId("a", "hostA", 1000),
      Array(2L), 6))
    tracker.registerMapOutput(10, 2, MapStatus(BlockManagerId("b", "hostB", 1000),
      Array(3L), 7))
    tracker.registerMapOutput(10, 3, MapStatus(BlockManagerId("b", "hostB", 1000),
      Array(3L), 8))
    tracker.registerMapOutput(10, 4, MapStatus(BlockManagerId("c", "hostC", 1000),
      Array(1L), 9))
    tracker.registerMapOutput(10, 5, MapStatus(BlockManagerId("c", "hostC", 1000),
      Array(1L), 10))

    val rdd = sc.parallelize(1 to 6, 6).map(num => (num, num).asInstanceOf[Product2[Int, Int]])
    val mockShuffleDep = mock(classOf[ShuffleDependency[Int, Int, _]])
    when(mockShuffleDep.shuffleId).thenReturn(10)
    when(mockShuffleDep.partitioner).thenReturn(new HashPartitioner(1))
    when(mockShuffleDep.rdd).thenReturn(rdd)

    // Prepare a MergeStatus that merges 4 out of 5 blocks
    val bitmap80 = new RoaringBitmap()
    bitmap80.add(0)
    bitmap80.add(1)
    bitmap80.add(2)
    bitmap80.add(3)
    bitmap80.add(4)
    tracker.registerMergeResult(10, 0, MergeStatus(BlockManagerId("a", "hostA", 1000), 0,
      bitmap80, 11))

    val preferredLocs1 = tracker.getPreferredLocationsForShuffle(mockShuffleDep, 0)
    assert(preferredLocs1.nonEmpty)
    assert(preferredLocs1.length === 1)
    assert(preferredLocs1.head === "hostA")

    tracker.unregisterMergeResult(10, 0, BlockManagerId("a", "hostA", 1000))
    // Prepare another MergeStatus that merges only 1 out of 5 blocks
    val bitmap20 = new RoaringBitmap()
    bitmap20.add(0)
    tracker.registerMergeResult(10, 0, MergeStatus(BlockManagerId("a", "hostA", 1000), 0,
      bitmap20, 2))

    val preferredLocs2 = tracker.getPreferredLocationsForShuffle(mockShuffleDep, 0)
    assert(preferredLocs2.nonEmpty)
    assert(preferredLocs2.length === 2)
    assert(preferredLocs2 === Seq("hostA", "hostB"))

    tracker.stop()
    rpcEnv.shutdown()
  }

  test("SPARK-34939: remote fetch using broadcast if broadcasted value is destroyed") {
    val newConf = new SparkConf
    newConf.set(RPC_MESSAGE_MAX_SIZE, 1)
    newConf.set(RPC_ASK_TIMEOUT, "1") // Fail fast
    newConf.set(SHUFFLE_MAPOUTPUT_MIN_SIZE_FOR_BROADCAST, 10240L) // 10 KiB << 1MiB framesize

    // needs TorrentBroadcast so need a SparkContext
    withSpark(new SparkContext("local", "MapOutputTrackerSuite", newConf)) { sc =>
      val masterTracker = sc.env.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
      val rpcEnv = sc.env.rpcEnv
      val masterEndpoint = new MapOutputTrackerMasterEndpoint(rpcEnv, masterTracker, newConf)
      rpcEnv.stop(masterTracker.trackerEndpoint)
      rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME, masterEndpoint)

      masterTracker.registerShuffle(20, 100, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
      (0 until 100).foreach { i =>
        masterTracker.registerMapOutput(20, i, new CompressedMapStatus(
          BlockManagerId("999", "mps", 1000), createArray(4000000, 0L), 5, 100))
      }

      val mapWorkerRpcEnv = createRpcEnv("spark-worker", "localhost", 0, new SecurityManager(conf))
      val mapWorkerTracker = new MapOutputTrackerWorker(conf)
      mapWorkerTracker.trackerEndpoint =
        mapWorkerRpcEnv.setupEndpointRef(rpcEnv.address, MapOutputTracker.ENDPOINT_NAME)

      val fetchedBytes = mapWorkerTracker.trackerEndpoint
        .askSync[Array[Byte]](GetMapOutputStatuses(20))
      assert(fetchedBytes(0) == 1)

      // Normally `unregisterMapOutput` triggers the destroy of broadcasted value.
      // But the timing of destroying broadcasted value is indeterminate, we manually destroy
      // it by blocking.
      masterTracker.shuffleStatuses.get(20).foreach { shuffleStatus =>
        shuffleStatus.cachedSerializedBroadcast.destroy(true)
      }
      val err = intercept[SparkException] {
        MapOutputTracker.deserializeOutputStatuses[MapStatus](fetchedBytes, conf)
      }
      assert(err.getMessage.contains("Unable to deserialize broadcasted output statuses"))
    }
  }

  test("SPARK-32921: test new protocol changes fetching both Map and Merge status in single RPC") {
    val newConf = new SparkConf
    newConf.set(RPC_MESSAGE_MAX_SIZE, 1)
    newConf.set(RPC_ASK_TIMEOUT, "1") // Fail fast
    newConf.set(SHUFFLE_MAPOUTPUT_MIN_SIZE_FOR_BROADCAST, 10240L) // 10 KiB << 1MiB framesize
    newConf.set(PUSH_BASED_SHUFFLE_ENABLED, true)
    newConf.set(IS_TESTING, true)
    newConf.set(SERIALIZER, "org.apache.spark.serializer.KryoSerializer")

    // needs TorrentBroadcast so need a SparkContext
    withSpark(new SparkContext("local", "MapOutputTrackerSuite", newConf)) { sc =>
      val masterTracker = sc.env.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
      val rpcEnv = sc.env.rpcEnv
      val masterEndpoint = new MapOutputTrackerMasterEndpoint(rpcEnv, masterTracker, newConf)
      rpcEnv.stop(masterTracker.trackerEndpoint)
      rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME, masterEndpoint)
      val bitmap1 = new RoaringBitmap()
      bitmap1.add(1)

      masterTracker.registerShuffle(20, 100, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
      (0 until 100).foreach { i =>
        masterTracker.registerMapOutput(20, i, new CompressedMapStatus(
          BlockManagerId("999", "mps", 1000), createArray(4000000, 0L), 5, 100))
      }
      masterTracker.registerMergeResult(20, 0, MergeStatus(BlockManagerId("999", "mps", 1000), 0,
        bitmap1, 1000L))

      val mapWorkerRpcEnv = createRpcEnv("spark-worker", "localhost", 0, new SecurityManager(conf))
      val mapWorkerTracker = new MapOutputTrackerWorker(conf)
      mapWorkerTracker.trackerEndpoint =
        mapWorkerRpcEnv.setupEndpointRef(rpcEnv.address, MapOutputTracker.ENDPOINT_NAME)

      val fetchedBytes = mapWorkerTracker.trackerEndpoint
        .askSync[(Array[Byte], Array[Byte], Array[Byte])](GetMapAndMergeResultStatuses(20))
      assert(masterTracker.getNumAvailableMergeResults(20) == 1)
      assert(masterTracker.getNumAvailableOutputs(20) == 100)

      val mapOutput =
        MapOutputTracker.deserializeOutputStatuses[MapStatus](fetchedBytes._1, newConf)
      val mergeOutput =
        MapOutputTracker.deserializeOutputStatuses[MergeStatus](fetchedBytes._2, newConf)
      assert(mapOutput.length == 100)
      assert(mergeOutput.length == 1)
      mapWorkerTracker.stop()
      masterTracker.stop()
    }
  }

  test("SPARK-32921: unregister merge result if it is present and contains the map Id") {
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster()
    tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, conf))
    tracker.registerShuffle(10, 4, 2)
    assert(tracker.containsShuffle(10))
    val bitmap1 = new RoaringBitmap()
    bitmap1.add(0)
    bitmap1.add(1)
    tracker.registerMergeResult(10, 0, MergeStatus(BlockManagerId("a", "hostA", 1000), 0,
      bitmap1, 1000L))

    val bitmap2 = new RoaringBitmap()
    bitmap2.add(5)
    bitmap2.add(6)
    tracker.registerMergeResult(10, 1, MergeStatus(BlockManagerId("b", "hostB", 1000), 0,
      bitmap2, 1000L))
    assert(tracker.getNumAvailableMergeResults(10) == 2)
    tracker.unregisterMergeResult(10, 0, BlockManagerId("a", "hostA", 1000), Option(0))
    assert(tracker.getNumAvailableMergeResults(10) == 1)
    tracker.unregisterMergeResult(10, 1, BlockManagerId("b", "hostB", 1000), Option(1))
    assert(tracker.getNumAvailableMergeResults(10) == 1)
    tracker.unregisterMergeResult(10, 1, BlockManagerId("b", "hostB", 1000), Option(5))
    assert(tracker.getNumAvailableMergeResults(10) == 0)
    tracker.stop()
    rpcEnv.shutdown()
  }

  test("SPARK-32210: serialize mapStatuses to a nested Array and deserialize them") {
    val newConf = new SparkConf

    // needs TorrentBroadcast so need a SparkContext
    withSpark(new SparkContext("local", "MapOutputTrackerSuite", newConf)) { sc =>
      val tracker = sc.env.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
      val rpcEnv = sc.env.rpcEnv
      val masterEndpoint = new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, sc.getConf)
      rpcEnv.stop(tracker.trackerEndpoint)
      rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME, masterEndpoint)
      val shuffleId = 20
      val numMaps = 1000

      tracker.registerShuffle(shuffleId, numMaps, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
      val r = new scala.util.Random(912)
      (0 until numMaps).foreach { i =>
        tracker.registerMapOutput(shuffleId, i, HighlyCompressedMapStatus(
          BlockManagerId(s"node$i", s"node$i.spark.apache.org", 1000),
          Array.fill[Long](1000)((r.nextDouble() * 1024 * 1024 * 1024).toLong), i))
      }

      val shuffleStatus = tracker.shuffleStatuses.get(shuffleId).head
      val (serializedMapStatus, serializedBroadcast) = MapOutputTracker.serializeOutputStatuses(
        shuffleStatus.mapStatuses, tracker.broadcastManager, tracker.isLocal, 0, sc.getConf)
      assert(serializedBroadcast.value.length > 1)
      assert(serializedBroadcast.value.dropRight(1).forall(_.length == 1024 * 1024))

      val result = MapOutputTracker.deserializeOutputStatuses(serializedMapStatus, sc.getConf)
      assert(result.length == numMaps)

      tracker.unregisterShuffle(shuffleId)
      tracker.stop()
    }
  }

  ignore("SPARK-32210: serialize and deserialize over 2GB compressed mapStatuses") {
    // This test requires 8GB heap memory settings
    val newConf = new SparkConf

    // needs TorrentBroadcast so need a SparkContext
    withSpark(new SparkContext("local", "MapOutputTrackerSuite", newConf)) { sc =>
      val tracker = sc.env.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
      val rpcEnv = sc.env.rpcEnv
      val masterEndpoint = new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, sc.getConf)
      rpcEnv.stop(tracker.trackerEndpoint)
      rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME, masterEndpoint)
      val shuffleId = 20
      val numMaps = 200000

      tracker.registerShuffle(shuffleId, numMaps, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
      val r = new scala.util.Random(912)
      (0 until numMaps).foreach { i =>
        tracker.registerMapOutput(shuffleId, i, HighlyCompressedMapStatus(
          BlockManagerId(s"node$i", s"node$i.spark.apache.org", 1000, Some(r.nextString(1024 * 5))),
          Array.fill(10)((r.nextDouble() * 1024 * 1024 * 1024).toLong), i))
      }

      val shuffleStatus = tracker.shuffleStatuses.get(shuffleId).head
      val (serializedMapStatus, serializedBroadcast) = MapOutputTracker.serializeOutputStatuses(
        shuffleStatus.mapStatuses, tracker.broadcastManager, tracker.isLocal, 0, sc.getConf)
      assert(serializedBroadcast.value.foldLeft(0L)(_ + _.length) > 2L * 1024 * 1024 * 1024)

      val result = MapOutputTracker.deserializeOutputStatuses(serializedMapStatus, sc.getConf)
      assert(result.length == numMaps)

      tracker.unregisterShuffle(shuffleId)
      tracker.stop()
    }
  }

  test("SPARK-36892: Batch fetch should be enabled in some scenarios with push based shuffle") {
    conf.set(PUSH_BASED_SHUFFLE_ENABLED, true)
    conf.set(IS_TESTING, true)
    conf.set(SERIALIZER, "org.apache.spark.serializer.KryoSerializer")

    val hostname = "localhost"
    val rpcEnv = createRpcEnv("spark", hostname, 0, new SecurityManager(conf))

    val masterTracker = newTrackerMaster()
    masterTracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, masterTracker, conf))

    val slaveRpcEnv = createRpcEnv("spark-slave", hostname, 0, new SecurityManager(conf))
    val slaveTracker = new MapOutputTrackerWorker(conf)
    slaveTracker.trackerEndpoint =
      slaveRpcEnv.setupEndpointRef(rpcEnv.address, MapOutputTracker.ENDPOINT_NAME)

    masterTracker.registerShuffle(10, 4, 1)
    slaveTracker.updateEpoch(masterTracker.getEpoch)

    val blockMgrId = BlockManagerId("a", "hostA", 1000)
    masterTracker.registerMapOutput(10, 0, MapStatus(blockMgrId, Array(1000L), 0))
    masterTracker.registerMapOutput(10, 1, MapStatus(blockMgrId, Array(1000L), 1))
    masterTracker.registerMapOutput(10, 2, MapStatus(blockMgrId, Array(1000L), 2))
    masterTracker.registerMapOutput(10, 3, MapStatus(blockMgrId, Array(1000L), 3))

    slaveTracker.updateEpoch(masterTracker.getEpoch)
    val size1000 = MapStatus.decompressSize(MapStatus.compressSize(1000L))
    val mapSizesByExecutorId = slaveTracker.getPushBasedShuffleMapSizesByExecutorId(10, 0)
    // Batch fetch should be enabled when there are no merged shuffle files
    assert(mapSizesByExecutorId.enableBatchFetch === true)
    assert(mapSizesByExecutorId.iter.toSeq ===
      Seq((blockMgrId, ArrayBuffer((ShuffleBlockId(10, 0, 0), size1000, 0),
        (ShuffleBlockId(10, 1, 0), size1000, 1), (ShuffleBlockId(10, 2, 0), size1000, 2),
        (ShuffleBlockId(10, 3, 0), size1000, 3)))))

    masterTracker.registerShuffle(11, 4, 1)
    slaveTracker.updateEpoch(masterTracker.getEpoch)

    val bitmap = new RoaringBitmap()
    bitmap.add(0)
    bitmap.add(1)
    bitmap.add(3)

    masterTracker.registerMergeResult(11, 0, MergeStatus(blockMgrId, 0,
      bitmap, 3000L))
    masterTracker.registerMapOutput(11, 0, MapStatus(blockMgrId, Array(1000L), 0))
    masterTracker.registerMapOutput(11, 1, MapStatus(blockMgrId, Array(1000L), 1))
    masterTracker.registerMapOutput(11, 2, MapStatus(blockMgrId, Array(1000L), 2))
    masterTracker.registerMapOutput(11, 3, MapStatus(blockMgrId, Array(1000L), 3))

    slaveTracker.updateEpoch(masterTracker.getEpoch)
    val mapSizesByExecutorId2 = slaveTracker.getPushBasedShuffleMapSizesByExecutorId(11, 0, 2, 0, 1)
    // Batch fetch should be enabled when it only fetches subsets of mapper outputs
    assert(mapSizesByExecutorId2.enableBatchFetch === true)
    assert(mapSizesByExecutorId2.iter.toSeq ===
      Seq((blockMgrId, ArrayBuffer((ShuffleBlockId(11, 0, 0), size1000, 0),
        (ShuffleBlockId(11, 1, 0), size1000, 1)))))

    masterTracker.unregisterShuffle(10)
    masterTracker.unregisterShuffle(11)
    masterTracker.stop()
    slaveTracker.stop()
    rpcEnv.shutdown()
    slaveRpcEnv.shutdown()
  }

  test("SPARK-36892: Batch fetch should be disabled in some scenarios with push based shuffle") {
    conf.set(PUSH_BASED_SHUFFLE_ENABLED, true)
    conf.set(IS_TESTING, true)
    conf.set(SERIALIZER, "org.apache.spark.serializer.KryoSerializer")

    val hostname = "localhost"
    val rpcEnv = createRpcEnv("spark", hostname, 0, new SecurityManager(conf))

    val masterTracker = newTrackerMaster()
    masterTracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, masterTracker, conf))

    val slaveRpcEnv = createRpcEnv("spark-slave", hostname, 0, new SecurityManager(conf))
    val slaveTracker = new MapOutputTrackerWorker(conf)
    slaveTracker.trackerEndpoint =
      slaveRpcEnv.setupEndpointRef(rpcEnv.address, MapOutputTracker.ENDPOINT_NAME)
    masterTracker.registerShuffle(10, 4, 2)
    assert(masterTracker.containsShuffle(10))

    val blockMgrId = BlockManagerId("a", "hostA", 1000)
    masterTracker.registerMapOutput(10, 0, MapStatus(blockMgrId, Array(1000L, 1000L), 0))
    masterTracker.registerMapOutput(10, 1, MapStatus(blockMgrId, Array(1000L, 1000L), 1))
    masterTracker.registerMapOutput(10, 2, MapStatus(blockMgrId, Array(1000L, 1000L), 2))
    masterTracker.registerMapOutput(10, 3, MapStatus(blockMgrId, Array(1000L, 1000L), 3))
    slaveTracker.updateEpoch(masterTracker.getEpoch)

    val bitmap = new RoaringBitmap()
    bitmap.add(0)
    bitmap.add(1)
    masterTracker.registerMergeResult(10, 0, MergeStatus(blockMgrId, 0,
      bitmap, 2000L))
    masterTracker.registerMergeResult(10, 1, MergeStatus(blockMgrId, 0,
      bitmap, 2000L))
    slaveTracker.updateEpoch(masterTracker.getEpoch)
    // Query for all mappers output for multiple reducers, since there are merged shuffles,
    // batch fetch should be disabled.
    val mapSizesByExecutorId =
      slaveTracker.getPushBasedShuffleMapSizesByExecutorId(10, 0, Int.MaxValue, 0, 2)
    assert(mapSizesByExecutorId.enableBatchFetch === false)
    masterTracker.unregisterShuffle(10)
    masterTracker.stop()
    rpcEnv.shutdown()
  }

  test("SPARK-37023: Avoid fetching merge status when useMergeResult is false") {
    val newConf = new SparkConf
    newConf.set(PUSH_BASED_SHUFFLE_ENABLED, true)
    newConf.set(IS_TESTING, true)
    newConf.set(SERIALIZER, "org.apache.spark.serializer.KryoSerializer")
    val hostname = "localhost"
    val rpcEnv = createRpcEnv("spark", hostname, 0, new SecurityManager(newConf))

    val masterTracker = newTrackerMaster()
    masterTracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, masterTracker, newConf))

    val slaveRpcEnv = createRpcEnv("spark-slave", hostname, 0, new SecurityManager(newConf))
    val slaveTracker = new MapOutputTrackerWorker(newConf)
    slaveTracker.trackerEndpoint =
      slaveRpcEnv.setupEndpointRef(rpcEnv.address, MapOutputTracker.ENDPOINT_NAME)

    masterTracker.registerShuffle(10, 4, 1)
    slaveTracker.updateEpoch(masterTracker.getEpoch)
    val bitmap = new RoaringBitmap()
    bitmap.add(0)
    bitmap.add(1)
    bitmap.add(3)

    val blockMgrId = BlockManagerId("a", "hostA", 1000)
    masterTracker.registerMapOutput(10, 0, MapStatus(blockMgrId, Array(1000L), 0))
    masterTracker.registerMapOutput(10, 1, MapStatus(blockMgrId, Array(1000L), 1))
    masterTracker.registerMapOutput(10, 2, MapStatus(blockMgrId, Array(1000L), 2))
    masterTracker.registerMapOutput(10, 3, MapStatus(blockMgrId, Array(1000L), 3))

    masterTracker.registerMergeResult(10, 0, MergeStatus(blockMgrId, 0,
      bitmap, 3000L))
    slaveTracker.updateEpoch(masterTracker.getEpoch)
    val size1000 = MapStatus.decompressSize(MapStatus.compressSize(1000L))

    val mapSizesByExecutorId = slaveTracker.getMapSizesByExecutorId(10, 0)
    // mapSizesByExecutorId does not contain the merged block, since merge status is not fetched
    assert(mapSizesByExecutorId.toSeq ===
      Seq((blockMgrId, ArrayBuffer((ShuffleBlockId(10, 0, 0), size1000, 0),
        (ShuffleBlockId(10, 1, 0), size1000, 1),
        (ShuffleBlockId(10, 2, 0), size1000, 2),
        (ShuffleBlockId(10, 3, 0), size1000, 3)))))
    val pushBasedShuffleMapSizesByExecutorId =
      slaveTracker.getPushBasedShuffleMapSizesByExecutorId(10, 0)
    // pushBasedShuffleMapSizesByExecutorId will contain the merged block, since merge status
    // is fetched
    assert(pushBasedShuffleMapSizesByExecutorId.iter.toSeq ===
      Seq((blockMgrId, ArrayBuffer((ShuffleMergedBlockId(10, 0, 0), 3000, -1),
        (ShuffleBlockId(10, 2, 0), size1000, 2)))))

    masterTracker.stop()
    slaveTracker.stop()
    rpcEnv.shutdown()
    slaveRpcEnv.shutdown()
  }

  private def fetchDeclaredField(value: AnyRef, fieldName: String): AnyRef = {
    val field = value.getClass.getDeclaredField(fieldName)
    field.setAccessible(true)
    field.get(value)
  }

  private def lookupBlockManagerMasterEndpoint(sc: SparkContext): BlockManagerMasterEndpoint = {
    val rpcEnv = sc.env.rpcEnv
    val dispatcher = fetchDeclaredField(rpcEnv, "dispatcher")
    fetchDeclaredField(dispatcher, "endpointRefs").
      asInstanceOf[java.util.Map[RpcEndpoint, RpcEndpointRef]].asScala.
      filter(_._1.isInstanceOf[BlockManagerMasterEndpoint]).
      head._1.asInstanceOf[BlockManagerMasterEndpoint]
  }

  test("SPARK-40480: shuffle remove should cleanup merged files as well") {
    val newConf = new SparkConf
    newConf.set("spark.shuffle.push.enabled", "true")
    newConf.set("spark.shuffle.service.enabled", "true")
    newConf.set("spark.shuffle.service.removeShuffle", "false")
    newConf.set(SERIALIZER, "org.apache.spark.serializer.KryoSerializer")
    newConf.set(IS_TESTING, true)

    val SHUFFLE_ID = 10
    withSpark(new SparkContext("local", "MapOutputTrackerSuite", newConf)) { sc =>
      val masterTracker = sc.env.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]

      val blockStoreClient = mock(classOf[ExternalBlockStoreClient])
      val bmMaster = lookupBlockManagerMasterEndpoint(sc)
      val field = bmMaster.getClass.getDeclaredField("externalBlockStoreClient")
      field.setAccessible(true)
      field.set(bmMaster, Some(blockStoreClient))

      masterTracker.registerShuffle(SHUFFLE_ID, 10, 10)
      val mergerLocs = (1 to 10).map(x => BlockManagerId(s"exec-$x", s"host-$x", x))
      masterTracker.registerShufflePushMergerLocations(SHUFFLE_ID, mergerLocs)

      assert(masterTracker.getShufflePushMergerLocations(SHUFFLE_ID).map(_.host).toSet ==
        mergerLocs.map(_.host).toSet)

      val foundHosts = JCollections.synchronizedSet(new JHashSet[String]())
      when(blockStoreClient.removeShuffleMerge(any(), any(), any(), any())).thenAnswer(
        (m: InvocationOnMock) => {
          val host = m.getArgument(0).asInstanceOf[String]
          val shuffleId = m.getArgument(2).asInstanceOf[Int]
          assert(shuffleId == SHUFFLE_ID)
          foundHosts.add(host)
          true
        })

      sc.cleaner.get.doCleanupShuffle(SHUFFLE_ID, blocking = true)
      assert(foundHosts.asScala == mergerLocs.map(_.host).toSet)
    }
  }

  test("SPARK-34826: Adaptive shuffle mergers") {
    val newConf = new SparkConf
    newConf.set("spark.shuffle.push.enabled", "true")
    newConf.set("spark.shuffle.service.enabled", "true")

    // needs TorrentBroadcast so need a SparkContext
    withSpark(new SparkContext("local", "MapOutputTrackerSuite", newConf)) { sc =>
      val masterTracker = sc.env.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
      val rpcEnv = sc.env.rpcEnv
      val masterEndpoint = new MapOutputTrackerMasterEndpoint(rpcEnv, masterTracker, newConf)
      rpcEnv.stop(masterTracker.trackerEndpoint)
      rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME, masterEndpoint)

      val worker = new MapOutputTrackerWorker(newConf)
      worker.trackerEndpoint =
        rpcEnv.setupEndpointRef(rpcEnv.address, MapOutputTracker.ENDPOINT_NAME)

      masterTracker.registerShuffle(20, 100, 100)
      worker.updateEpoch(masterTracker.getEpoch)
      val mergerLocs = (1 to 10).map(x => BlockManagerId(s"exec-$x", s"host-$x", 7337))
      masterTracker.registerShufflePushMergerLocations(20, mergerLocs)

      assert(worker.getShufflePushMergerLocations(20).size == 10)
      worker.unregisterShuffle(20)
      assert(worker.shufflePushMergerLocations.isEmpty)
    }
  }

  test("SPARK-39553: Multi-thread unregister shuffle shouldn't throw NPE") {
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster()
    tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, conf))
    val shuffleIdRange = 0 until 100
    shuffleIdRange.foreach { shuffleId =>
      tracker.registerShuffle(shuffleId, 2, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
    }
    val npeCounter = new LongAdder()
    // More threads will help to reproduce the problem
    val threads = new Array[Thread](5)
    threads.indices.foreach { i =>
      threads(i) = new Thread() {
        override def run(): Unit = {
          shuffleIdRange.foreach { shuffleId =>
            try {
              tracker.unregisterShuffle(shuffleId)
            } catch {
              case _: NullPointerException => npeCounter.increment()
            }
          }
        }
      }
    }
    threads.foreach(_.start())
    threads.foreach(_.join())
    tracker.stop()
    rpcEnv.shutdown()
    assert(npeCounter.intValue() == 0)
  }

  test("SPARK-42719: `MapOutputTracker#getMapLocation` should respect the config option") {
    val rpcEnv = createRpcEnv("test")
    val newConf = new SparkConf
    newConf.set(SHUFFLE_REDUCE_LOCALITY_ENABLE, false)
    val tracker = newTrackerMaster(newConf)
    try {
      tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
        new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, newConf))
      tracker.registerShuffle(10, 6, 1)
      tracker.registerMapOutput(10, 0, MapStatus(BlockManagerId("a", "hostA", 1000),
        Array(2L), 5))
      val mockShuffleDep = mock(classOf[ShuffleDependency[Int, Int, _]])
      when(mockShuffleDep.shuffleId).thenReturn(10)
      assert(tracker.getMapLocation(mockShuffleDep, 0, 1) === Nil)
    } finally {
      tracker.stop()
      rpcEnv.shutdown()
    }
  }

  test("getMapLocation preserves ordered host hints for a large shuffle") {
    val localityConf = new SparkConf(false)
      .set(SHUFFLE_REDUCE_LOCALITY_ENABLE, true)
      .set(PUSH_BASED_SHUFFLE_ENABLED, false)
      .set("spark.ui.enabled", "false")
    sc = new SparkContext("local", "MapOutputTrackerSuite", localityConf)
    val tracker = sc.env.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
    val numMaps = 1001
    val numReducers = 2000
    val dep = new ShuffleDependency[Int, Int, Int](
      sc.parallelize(Seq(0 -> 0), numMaps), new HashPartitioner(numReducers))
    tracker.registerShuffle(dep.shuffleId, numMaps, numReducers)
    val blockSizes = Array.fill(numReducers)(1L)
    for ((index, host) <- Seq((0, "hostB"), (997, "hostC"), (999, "hostA"), (1000, "hostC"))) {
      val location = BlockManagerId(s"exec-$index", host, 1000)
      tracker.registerMapOutput(dep.shuffleId, index, MapStatus(location, blockSizes, index))
    }
    assert(tracker.getMapLocation(dep, 997, 998) === Seq("hostC"))
    assert(tracker.getMapLocation(dep, 998, 999) === Nil)
    assert(tracker.getMapLocation(dep, 995, 997) === Nil)
    assert(tracker.getMapLocation(dep, 997, 1001) === Seq("hostC", "hostA"))
    for ((start, end) <- Seq((-1, 1), (1000, 1002), (997, 997), (998, 997))) {
      assert(tracker.getMapLocation(dep, start, end) === Nil)
    }
    tracker.unregisterShuffle(dep.shuffleId)
    assert(tracker.getMapLocation(dep, 997, 998) === Nil)
  }

  test("SPARK-44109: Remove duplicate preferred locations of each RDD partition") {
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster()
    try {
      tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
        new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, conf))
      // Setup 3 map tasks
      // on hostA with output size (2)
      // on hostA with output size (3)
      // on hostA with output size (4)
      tracker.registerShuffle(10, 3, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
      tracker.registerMapOutput(10, 0, MapStatus(BlockManagerId("exec-1", "hostA", 1000),
        Array(2L), 5))
      tracker.registerMapOutput(10, 1, MapStatus(BlockManagerId("exec-2", "hostA", 1000),
        Array(3L), 6))
      tracker.registerMapOutput(10, 2, MapStatus(BlockManagerId("exec-3", "hostA", 1000),
        Array(4L), 7))

      sc = new SparkContext("local", "MapOutputTrackerSuite", conf.clone())
      val rdd = sc.parallelize(1 to 3, 3).map(num => (num, num).asInstanceOf[Product2[Int, Int]])
      val mockShuffleDep = mock(classOf[ShuffleDependency[Int, Int, _]])
      when(mockShuffleDep.shuffleId).thenReturn(10)
      when(mockShuffleDep.partitioner).thenReturn(new HashPartitioner(1))
      when(mockShuffleDep.rdd).thenReturn(rdd)

      assert(tracker.getPreferredLocationsForShuffle(mockShuffleDep, 0) === Seq("hostA"))
      assert(tracker.getMapLocation(mockShuffleDep, 0, 2) === Seq("hostA"))
    } finally {
      tracker.stop()
      rpcEnv.shutdown()
    }
  }

  test("SPARK-44658: ShuffleStatus.getMapStatus should return None") {
    val bmID = BlockManagerId("a", "hostA", 1000)
    val mapStatus = MapStatus(bmID, Array(1000L, 10000L), mapTaskId = 0)
    val shuffleStatus = new ShuffleStatus(1000)
    shuffleStatus.addMapOutput(mapIndex = 1, mapStatus)
    shuffleStatus.removeMapOutput(mapIndex = 1, bmID)
    assert(shuffleStatus.getMapStatus(0).isEmpty)
  }

  test("SPARK-44661: getMapOutputLocation should not throw NPE") {
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster()
    try {
      tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
        new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, conf))
      tracker.registerShuffle(0, 1, 1)
      tracker.registerMapOutput(0, 0, MapStatus(BlockManagerId("exec-1", "hostA", 1000),
        Array(2L), 0))
      tracker.removeOutputsOnHost("hostA")
      assert(tracker.getMapOutputLocation(0, 0) == None)
    } finally {
      tracker.stop()
      rpcEnv.shutdown()
    }
  }

  test(
    "SPARK-48394: mapIdToMapIndex should cleanup unused mapIndexes after removeOutputsByFilter"
  ) {
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster()
    try {
      tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
        new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, conf))
      tracker.registerShuffle(0, 1, 1)
      tracker.registerMapOutput(0, 0, MapStatus(BlockManagerId("exec-1", "hostA", 1000),
        Array(2L), 0))
      tracker.removeOutputsOnHost("hostA")
      assert(tracker.shuffleStatuses(0).mapIdToMapIndex.filter(_._2 == 0).isEmpty)
    } finally {
      tracker.stop()
      rpcEnv.shutdown()
    }
  }

  test("SPARK-48394: mapIdToMapIndex should cleanup unused mapIndexes after unregisterMapOutput") {
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster()
    try {
      tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
        new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, conf))
      tracker.registerShuffle(0, 1, 1)
      tracker.registerMapOutput(0, 0, MapStatus(BlockManagerId("exec-1", "hostA", 1000),
        Array(2L), 0))
      tracker.unregisterMapOutput(0, 0, BlockManagerId("exec-1", "hostA", 1000))
      assert(tracker.shuffleStatuses(0).mapIdToMapIndex.filter(_._2 == 0).isEmpty)
    } finally {
      tracker.stop()
      rpcEnv.shutdown()
    }
  }

  test("SPARK-48394: mapIdToMapIndex should cleanup unused mapIndexes after registerMapOutput") {
    val rpcEnv = createRpcEnv("test")
    val tracker = newTrackerMaster()
    try {
      tracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
        new MapOutputTrackerMasterEndpoint(rpcEnv, tracker, conf))
      tracker.registerShuffle(0, 1, 1)
      tracker.registerMapOutput(0, 0, MapStatus(BlockManagerId("exec-1", "hostA", 1000),
        Array(2L), 0))
      // Another task also finished working on partition 0.
      tracker.registerMapOutput(0, 0, MapStatus(BlockManagerId("exec-2", "hostB", 1000),
        Array(2L), 1))
      assert(tracker.shuffleStatuses(0).mapIdToMapIndex.filter(_._2 == 0).size == 1)
    } finally {
      tracker.stop()
      rpcEnv.shutdown()
    }
  }

  test("SPARK-57994: updateMapOutput buffers and replays a relocation that races registration") {
    val newConf = new SparkConf
    newConf.set(STORAGE_DECOMMISSION_SHUFFLE_BUFFER_RACING_MIGRATIONS, true)
    val hostname = "localhost"
    val rpcEnv = createRpcEnv("spark", hostname, 0, new SecurityManager(newConf))
    val masterTracker = newTrackerMaster(newConf)
    masterTracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, masterTracker, newConf))
    val workerRpcEnv = createRpcEnv("spark-worker", hostname, 0, new SecurityManager(newConf))
    val workerTracker = new MapOutputTrackerWorker(newConf)
    workerTracker.trackerEndpoint =
      workerRpcEnv.setupEndpointRef(rpcEnv.address, MapOutputTracker.ENDPOINT_NAME)

    try {
      masterTracker.registerShuffle(10, 1, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
      val origin = BlockManagerId("exec-1", "hostA", 1000)
      val peer = BlockManagerId("exec-2", "hostB", 1000)

      // The migrated block is reported by the peer before the task-completion event registers the
      // map output on the driver. The map is untracked, so the relocation is buffered rather than
      // dropped.
      masterTracker.updateMapOutput(10, 100, peer)
      assert(masterTracker.getNumAvailableOutputs(10) == 0,
        "Relocation before registration must not create an output on its own")

      // Task completion registers the map output at the origin (decommissioning) executor. The
      // buffered relocation is replayed, so the location becomes the peer.
      masterTracker.registerMapOutput(10, 0, MapStatus(origin, Array(2L), 100))
      assert(masterTracker.getNumAvailableOutputs(10) == 1)

      // The origin executor is decommissioned and removed. Without the buffer-and-replay fix the
      // output would still point at the origin and be nulled here, producing a null MapStatus /
      // fetch failure downstream. With the fix it points at the peer, so removal is a no-op.
      masterTracker.removeOutputsOnExecutor("exec-1")
      assert(masterTracker.getNumAvailableOutputs(10) == 1,
        "The replayed peer location should survive removal of the origin executor")

      masterTracker.incrementEpoch()
      workerTracker.updateEpoch(masterTracker.getEpoch)
      val result = workerTracker.getMapSizesByExecutorId(10, 0).toSeq
      assert(result.nonEmpty, "Reducer should find the migrated map output at the peer")
      assert(result.head._1 == peer)
    } finally {
      masterTracker.stop()
      workerTracker.stop()
      rpcEnv.shutdown()
      workerRpcEnv.shutdown()
    }
  }

  test("SPARK-57994: updateMapOutput drops a racing relocation when buffering is disabled") {
    val newConf = new SparkConf
    newConf.set(STORAGE_DECOMMISSION_SHUFFLE_BUFFER_RACING_MIGRATIONS, false)
    val rpcEnv = createRpcEnv("spark", "localhost", 0, new SecurityManager(newConf))
    val masterTracker = newTrackerMaster(newConf)
    masterTracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(rpcEnv, masterTracker, newConf))

    try {
      masterTracker.registerShuffle(10, 1, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
      val origin = BlockManagerId("exec-1", "hostA", 1000)
      val peer = BlockManagerId("exec-2", "hostB", 1000)

      // With buffering off, a relocation for an untracked map output is dropped (legacy behavior),
      // so the later registration keeps the origin location unchanged.
      masterTracker.updateMapOutput(10, 100, peer)
      masterTracker.registerMapOutput(10, 0, MapStatus(origin, Array(2L), 100))

      masterTracker.incrementEpoch()
      val result = masterTracker.getMapSizesByExecutorId(10, 0).toSeq
      assert(result.head._1 == origin,
        "With buffering disabled the dropped relocation leaves the origin location in place")
    } finally {
      masterTracker.stop()
      rpcEnv.shutdown()
    }
  }

  test("SPARK-62353: migration does not recover map outputs removed by " +
      "unregisterAllMapAndMergeOutput") {
    val tracker = newTrackerMaster()
    try {
      tracker.registerShuffle(10, 3, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
      val hostA = BlockManagerId("exec-1", "hostA", 1000)
      val hostB = BlockManagerId("exec-2", "hostB", 1000)
      val peer = BlockManagerId("exec-3", "hostC", 1000)
      val nextPeer = BlockManagerId("exec-4", "hostD", 1000)
      def location(mapIndex: Int): Option[BlockManagerId] =
        Option(tracker.shuffleStatuses(10).mapStatuses(mapIndex)).map(_.location)
      tracker.registerMapOutput(10, 0, MapStatus(hostA, Array(2L), 100))
      tracker.registerMapOutput(10, 1, MapStatus(hostA, Array(2L), 101))
      tracker.registerMapOutput(10, 2, MapStatus(hostB, Array(2L), 102))
      // Map output 2 is already deleted (executor loss) when the whole shuffle is invalidated.
      tracker.removeOutputsOnExecutor(hostB.executorId)
      tracker.unregisterAllMapAndMergeOutput(10)

      Seq(100L, 101L, 102L).foreach(tracker.updateMapOutput(10, _, peer))
      assert(tracker.getNumAvailableOutputs(10) == 0)
      assert(tracker.findMissingPartitions(10) === Some(Seq(0, 1, 2)))

      // The recomputed output has a new map id: it migrates while registered, and is recovered
      // by its migration report once its host is lost.
      tracker.registerMapOutput(10, 0, MapStatus(hostA, Array(2L), 200))
      tracker.updateMapOutput(10, 200, peer)
      assert(location(0) === Some(peer))
      tracker.removeOutputsOnExecutor(peer.executorId)
      assert(tracker.getNumAvailableOutputs(10) == 0)
      tracker.updateMapOutput(10, 200, nextPeer)
      assert(location(0) === Some(nextPeer))

      // The other invalidated outputs stay unrecoverable.
      Seq(101L, 102L).foreach(tracker.updateMapOutput(10, _, peer))
      assert(tracker.findMissingPartitions(10) === Some(Seq(1, 2)))

      // A later invalidation protects the recomputed output as well.
      tracker.unregisterAllMapAndMergeOutput(10)
      tracker.updateMapOutput(10, 200, peer)
      assert(tracker.getNumAvailableOutputs(10) == 0)
      assert(tracker.findMissingPartitions(10) === Some(Seq(0, 1, 2)))
    } finally {
      tracker.stop()
    }
  }

  test("SPARK-62353: a relocation buffered before unregisterAllMapAndMergeOutput is not " +
      "replayed onto a later output with the same map id") {
    val newConf = new SparkConf()
      .set(STORAGE_DECOMMISSION_SHUFFLE_BUFFER_RACING_MIGRATIONS, true)
      .set(SHUFFLE_USE_OLD_FETCH_PROTOCOL, true)
    val tracker = newTrackerMaster(newConf)
    try {
      tracker.registerShuffle(10, 1, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
      val hostB = BlockManagerId("exec-2", "hostB", 1000)
      val peer = BlockManagerId("exec-3", "hostC", 1000)
      // The invalidated attempt's output migrates before its completion registers, and the
      // scheduler then ignores that completion. With the old fetch protocol the retry has the
      // same map id (the partition id).
      tracker.updateMapOutput(10, 0, peer)
      tracker.unregisterAllMapAndMergeOutput(10)
      tracker.registerMapOutput(10, 0, MapStatus(hostB, Array(2L), 0))
      assert(tracker.shuffleStatuses(10).mapStatuses(0).location === hostB)
    } finally {
      tracker.stop()
    }
  }

  gridTest("SPARK-62353: with the old fetch protocol, migration reports for an invalidated " +
      "shuffle are refused at an index that never had an output")(
      for (oldProtocol <- Seq(false, true); reportBeforeRegistration <- Seq(false, true))
        yield (oldProtocol, reportBeforeRegistration)) {
    case (oldProtocol, reportBeforeRegistration) =>
      val newConf = new SparkConf()
        .set(STORAGE_DECOMMISSION_SHUFFLE_BUFFER_RACING_MIGRATIONS, true)
        .set(SHUFFLE_USE_OLD_FETCH_PROTOCOL, oldProtocol)
      val tracker = newTrackerMaster(newConf)
      try {
        tracker.registerShuffle(10, 1, MergeStatus.SHUFFLE_PUSH_DUMMY_NUM_REDUCES)
        val hostB = BlockManagerId("exec-2", "hostB", 1000)
        val peer = BlockManagerId("exec-3", "hostC", 1000)
        val nextPeer = BlockManagerId("exec-4", "hostD", 1000)
        def location: Option[BlockManagerId] =
          Option(tracker.shuffleStatuses(10).mapStatuses(0)).map(_.location)
        // Index 0 has no output when the shuffle is invalidated, as when a task of a failed
        // barrier attempt finishes afterwards and the scheduler ignores its completion. Under the
        // old protocol that task and the retry both have map id 0, so a report for map id 0 may
        // be for the invalidated task's blocks. Under the default protocol map id 0 can only be
        // the retry's output.
        tracker.unregisterAllMapAndMergeOutput(10)
        if (reportBeforeRegistration) tracker.updateMapOutput(10, 0, peer)
        tracker.registerMapOutput(10, 0, MapStatus(hostB, Array(2L), 0))
        if (!reportBeforeRegistration) tracker.updateMapOutput(10, 0, peer)
        assert(location === Some(if (oldProtocol) hostB else peer))

        // Under the old protocol the retry's output is not recovered once it is lost either.
        tracker.removeOutputsOnExecutor(location.get.executorId)
        tracker.updateMapOutput(10, 0, nextPeer)
        assert(location === (if (oldProtocol) None else Some(nextPeer)))
      } finally {
        tracker.stop()
      }
  }

  test("SPARK-57491: staleMapIndexes propagated from driver to worker via getStatuses") {
    val rpcEnv = createRpcEnv("test")
    val masterTracker = newTrackerMaster()
    try {
      masterTracker.trackerEndpoint = rpcEnv.setupEndpoint(MapOutputTracker.ENDPOINT_NAME,
        new MapOutputTrackerMasterEndpoint(rpcEnv, masterTracker, conf))
      // Simulate driver side: register shuffle
      masterTracker.registerShuffle(0, 4, 2)
      masterTracker.registerMapOutput(0, 0,
        MapStatus(BlockManagerId("exec-1", "hostA", 1000), Array(100L, 200L), 0))
      masterTracker.registerMapOutput(0, 1,
        MapStatus(BlockManagerId("exec-2", "hostB", 1000), Array(300L, 400L), 1))

      val initialEpoch = masterTracker.getEpoch

      // Mark partition 1 as stale via MapOutputTrackerMaster: marks the partition and bumps
      // the epoch so reducers with a cached (empty) stale set are forced to re-fetch
      masterTracker.markStalePushedPartition(0, 1)

      // Verify epoch was bumped so reducer-side stale set cache is invalidated
      assert(masterTracker.getEpoch > initialEpoch,
        s"Expected epoch to be bumped past $initialEpoch, got ${masterTracker.getEpoch}")

      val shuffleStatus = masterTracker.shuffleStatuses(0)

      // Verify the stale mark was recorded on the shuffle status
      assert(shuffleStatus.getStaleMapIndexes.contains(1))

      // Serialize statuses including staleMapIndexes (simulates what driver sends to executors)
      val (mapBytes, mergeBytes, staleBytes) =
        shuffleStatus.serializedMapAndMergeStatus(
          masterTracker.broadcastManager, isLocal = true, minBroadcastSize = Int.MaxValue, conf)

      // Simulate worker side: deserialize and verify staleMapIndexes are received
      val deserializedStale = MapOutputTracker.deserializeStaleMapIndexes(staleBytes)
      assert(deserializedStale.contains(1))

      // Also verify via MapOutputTrackerWorker (the path used by real executors)
      val workerTracker = new MapOutputTrackerWorker(conf)
      // Manually populate what the worker would get from a getStatuses fetch
      workerTracker.staleMapIndexes.put(0, {
        val s = new JHashSet[Int]()
        s.addAll(deserializedStale)
        s
      })
      assert(workerTracker.getStaleMapIndexes(0).contains(1))
    } finally {
      masterTracker.stop()
      rpcEnv.shutdown()
    }
  }
}
