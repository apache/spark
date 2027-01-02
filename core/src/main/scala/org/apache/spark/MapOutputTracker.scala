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

import java.io._
import java.nio.ByteBuffer
import java.util.concurrent.{ConcurrentHashMap, LinkedBlockingQueue, ThreadPoolExecutor, TimeUnit}
import java.util.concurrent.locks.ReentrantReadWriteLock

import scala.collection
import scala.collection.mutable.{ArrayBuilder, HashMap, HashSet, ListBuffer, Map, Set}
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.Duration
import scala.jdk.CollectionConverters._
import scala.reflect.ClassTag
import scala.util.control.NonFatal

import org.apache.commons.io.output.{ByteArrayOutputStream => ApacheByteArrayOutputStream}
import org.roaringbitmap.RoaringBitmap

import org.apache.spark.broadcast.{Broadcast, BroadcastManager}
import org.apache.spark.internal.{Logging, MessageWithContext}
import org.apache.spark.internal.LogKeys._
import org.apache.spark.internal.config._
import org.apache.spark.io.CompressionCodec
import org.apache.spark.rpc.{RpcCallContext, RpcEndpoint, RpcEndpointRef, RpcEnv}
import org.apache.spark.scheduler.{MapStatus, MergeStatus, ShuffleOutputStatus}
import org.apache.spark.shuffle.MetadataFetchFailedException
import org.apache.spark.storage.{BlockId, BlockManagerId, ShuffleBlockId, ShuffleMergedBlockId}
import org.apache.spark.util._
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.io.{ChunkedByteBuffer, ChunkedByteBufferOutputStream}

/**
 * Result of an executor/host cleanup. `metadataChanged`: some status was removed.
 * `preservedReliable`: reliable map output on the target was kept.
 */
private[spark] case class CleanupOutcome(metadataChanged: Boolean, preservedReliable: Boolean) {
  // A no-op that only kept reliable output skips the bump (DAGScheduler still bumps after a
  // FetchFailed cleanup); any other no-op bumps for fencing.
  def shouldBumpEpoch: Boolean = metadataChanged || !preservedReliable
}

/** Per-shuffle cleanup result; fields as in [[CleanupOutcome]]. */
private[spark] case class ShuffleRemovalResult(
    metadataChanged: Boolean,
    mapPreservedReliable: Boolean)

/**
 * Helper class used by the [[MapOutputTrackerMaster]] to perform bookkeeping for a single
 * ShuffleMapStage.
 *
 * This class maintains a mapping from map index to `MapStatus`. It also maintains a cache of
 * serialized map statuses in order to speed up tasks' requests for map output statuses.
 *
 * All public methods of this class are thread-safe.
 *
 * @param bufferRacingMigrations if true, a migration relocation ([[updateMapOutput]]) that
 *   arrives before this map id's output is registered is buffered and replayed on registration
 *   instead of being dropped. See [[pendingMigratedOutputs]]. Read once at construction time so
 *   the behavior is stable for the lifetime of this shuffle.
 * @param partitionIdAsMapId whether every map task uses its partition id as its map id, as with
 *   `spark.shuffle.useOldFetchProtocol=true`. See [[invalidatedDeletedMapIds]].
 */
private class ShuffleStatus(
    numPartitions: Int,
    numReducers: Int = -1,
    bufferRacingMigrations: Boolean = false,
    partitionIdAsMapId: Boolean = false,
    val isReliablyStored: Boolean = false) extends Logging {

  private val (readLock, writeLock) = {
    val lock = new ReentrantReadWriteLock()
    (lock.readLock(), lock.writeLock())
  }

  // All accesses to the following state must be guarded with `withReadLock` or `withWriteLock`.
  private def withReadLock[B](fn: => B): B = {
    readLock.lock()
    try {
      fn
    } finally {
      readLock.unlock()
    }
  }

  private def withWriteLock[B](fn: => B): B = {
    writeLock.lock()
    try {
      fn
    } finally {
      writeLock.unlock()
    }
  }

  /**
   * MapStatus for each partition. The index of the array is the map partition id.
   * Each value in the array is the MapStatus for a partition, or null if the partition
   * is not available. Even though in theory a task may run multiple times (due to speculation,
   * stage retries, etc.), in practice the likelihood of a map output being available at multiple
   * locations is so small that we choose to ignore that case and store only a single location
   * for each output.
   */
  // Exposed for testing
  val mapStatuses = new Array[MapStatus](numPartitions)

  /**
   * Keep the previous deleted MapStatus for recovery.
   */
  val mapStatusesDeleted = new Array[MapStatus](numPartitions)

  /**
   * For each map index, the map id [[invalidateAllMapOutputs]] recorded there when it last ran,
   * or `Long.MinValue`. A migration report ([[updateMapOutput]]) for a recorded map id must not
   * move a registered output or restore a deleted one, because the whole shuffle is being
   * recomputed. Allocated on the first invalidation.
   *
   * With the default fetch protocol a map id is the task attempt id. The record holds the map id
   * of the [[mapStatusesDeleted]] entry found at the index: the output the invalidation removed,
   * or one deleted earlier (e.g. with a lost executor). An output registered at the index
   * afterwards has another map id, so it can still be migrated, and recovered after it is lost.
   *
   * With `spark.shuffle.useOldFetchProtocol=true` ([[partitionIdAsMapId]]) a map id is the
   * partition id, so every attempt at an index has the same map id and writes blocks with the
   * same name, and a report for the invalidated attempt cannot be told apart from one for the
   * retry. Every index is then recorded, including one where a task of the invalidated attempt
   * finished without registering (e.g. a late completion of a failed barrier attempt, which the
   * scheduler ignores), and every later report for the shuffle is refused: it is not applied
   * while the retry is registered, not used to restore the retry after its output is lost, and
   * not buffered in [[pendingMigratedOutputs]]. A partition whose retry output is lost is
   * recomputed instead. Clearing the record, e.g. when the retry registers, would let a late
   * report for the invalidated attempt move the retry to, or restore, the invalidated data.
   */
  private[this] var invalidatedDeletedMapIds: Array[Long] = null

  /**
   * Keep the indices of the Map tasks whose checksums are different across retries.
   * Exposed for testing.
   */
  private[spark] val checksumMismatchIndices: Set[Int] = Set()

  /**
   * Set of stale pushed partition indexes for this shuffle. Each entry is a partitionId (which
   * equals mapIndex, not MapStatus.mapId). When task retry or speculation causes multiple
   * attempts for the same map output to push, the merger may include data from a stale attempt.
   * We record the stale partition indexes here so the reduce side can check chunkBitmaps and
   * fallback if stale data is present in a merged block.
   */
  private[this] val staleMapIndexes = new java.util.HashSet[Int]()

  /**
   * Mark a partition as having stale (redundant) push attempts. Called from TaskSetManager when it
   * detects that multiple task attempts for the same map output pushed data to the merger.
   * @param mapIndex the partition index (== mapIndex) of the stale (redundant) attempt;
   *                   this is NOT MapStatus.mapId
   */
  def markStalePushedPartition(mapIndex: Int): Unit = withWriteLock {
    staleMapIndexes.add(mapIndex)
  }

  /**
   * Get all stale pushed partition indexes for this shuffle. Returns empty set if none exist.
   */
  def getStaleMapIndexes: Set[Int] = withReadLock {
    new java.util.HashSet[Int](staleMapIndexes).asScala
  }

  /**
   * MergeStatus for each shuffle partition when push-based shuffle is enabled. The index of the
   * array is the shuffle partition id (reduce id). Each value in the array is the MergeStatus for
   * a shuffle partition, or null if not available. When push-based shuffle is enabled, this array
   * provides a reducer oriented view of the shuffle status specifically for the results of
   * merging shuffle partition blocks into per-partition merged shuffle files.
   */
  val mergeStatuses = if (numReducers > 0) {
    new Array[MergeStatus](numReducers)
  } else {
    Array.empty[MergeStatus]
  }

  /**
   * The cached result of serializing the map statuses array. This cache is lazily populated when
   * [[serializedMapStatus]] is called. The cache is invalidated when map outputs are removed.
   */
  private[this] var cachedSerializedMapStatus: Array[Byte] = _

  /**
   * Broadcast variable holding serialized map output statuses array. When [[serializedMapStatus]]
   * serializes the map statuses array it may detect that the result is too large to send in a
   * single RPC, in which case it places the serialized array into a broadcast variable and then
   * sends a serialized broadcast variable instead. This variable holds a reference to that
   * broadcast variable in order to keep it from being garbage collected and to allow for it to be
   * explicitly destroyed later on when the ShuffleMapStage is garbage-collected.
   */
  private[spark] var cachedSerializedBroadcast: Broadcast[Array[Array[Byte]]] = _

  /**
   * Similar to cachedSerializedMapStatus and cachedSerializedBroadcast, but for MergeStatus.
   */
  private[this] var cachedSerializedMergeStatus: Array[Byte] = _

  private[this] var cachedSerializedBroadcastMergeStatus: Broadcast[Array[Array[Byte]]] = _

  /**
   * Counter tracking the number of partitions that have output. This is a performance optimization
   * to avoid having to count the number of non-null entries in the `mapStatuses` array and should
   * be equivalent to`mapStatuses.count(_ ne null)`.
   */
  private[this] var _numAvailableMapOutputs: Int = 0

  /**
   * Counter tracking the number of MergeStatus results received so far from the shuffle services.
   */
  private[this] var _numAvailableMergeResults: Int = 0

  private[this] var shufflePushMergerLocations: Seq[BlockManagerId] = Seq.empty

  /**
   * Mapping from a mapId to the mapIndex, this is required to reduce the searching overhead within
   * the function updateMapOutput(mapId, bmAddress).
   *
   * Exposed for testing.
   */
  private[spark] val mapIdToMapIndex = new HashMap[Long, Int]()

  /**
   * Migration relocation reports (from executor decommission) that arrived before the map output
   * was registered on the driver, buffered here to be applied once registration happens.
   *
   * The relocation report and the task-completion registration for the same map file race on
   * separate threads: a migrated block is uploaded to a peer and reported back, routing to
   * [[updateMapOutput]], while the task-completion event that registers the map output travels
   * through the DAG scheduler independently. When the report wins the race the map output is not
   * tracked yet, so there is no map status to relocate. Rather than drop the relocation, it is
   * recorded here (keyed by mapId, the specific task attempt) and replayed by [[addMapOutput]]
   * right after registration, so the migrated (peer) location wins over the just-registered
   * origin location, which would otherwise be nulled when the decommissioned executor is removed.
   *
   * A buffered entry that never gets a matching registration (e.g. a superseded task attempt)
   * simply never replays and is freed when the shuffle is unregistered. Guarded by the write
   * lock, same as the canonical map-status state.
   */
  private[this] val pendingMigratedOutputs = new HashMap[Long, BlockManagerId]

  /**
   * Register a map output. If there is already a registered location for the map output then it
   * will be replaced by the new location. Returns true if the checksum in the new MapStatus is
   * different from a previous registered MapStatus. Otherwise, returns false.
   */
  def addMapOutput(mapIndex: Int, status: MapStatus): Boolean = withWriteLock {
    var isChecksumMismatch: Boolean = false
    val currentMapStatus = mapStatuses(mapIndex)
    if (currentMapStatus == null) {
      _numAvailableMapOutputs += 1
      invalidateSerializedMapOutputStatusCache()
    } else {
      mapIdToMapIndex.remove(currentMapStatus.mapId)
    }
    logDebug(s"Checksum of map output for task ${status.mapId} is ${status.checksumValue}")

    val preStatus =
      if (mapStatuses(mapIndex) != null) mapStatuses(mapIndex) else mapStatusesDeleted(mapIndex)
    if (preStatus != null && preStatus.checksumValue != status.checksumValue) {
      logInfo(log"Checksum of map output changes from " +
        log"${MDC(OLD_VALUE, preStatus.checksumValue)} to " +
        log"${MDC(NEW_VALUE, status.checksumValue)} for task ${MDC(MAP_ID, status.mapId)}.")
      checksumMismatchIndices.add(mapIndex)
      isChecksumMismatch = true
    }
    mapStatuses(mapIndex) = status
    mapIdToMapIndex(status.mapId) = mapIndex

    // If a migration relocation for this map output arrived before this registration (see
    // updateMapOutput), apply it now so the migrated (peer) location wins over the origin
    // location that was just registered and would otherwise be nulled when the decommissioned
    // executor is removed.
    if (pendingMigratedOutputs.nonEmpty) {
      pendingMigratedOutputs.remove(status.mapId).foreach { bmAddress =>
        status.updateLocation(bmAddress)
        invalidateSerializedMapOutputStatusCache()
        logInfo(log"Applied buffered migrated location ${MDC(BLOCK_MANAGER_ID, bmAddress)} " +
          log"for ${MDC(MAP_ID, status.mapId)} on registration.")
      }
    }
    isChecksumMismatch
  }

  /**
   * Get the map output that corresponding to a given mapId.
   */
  def getMapStatus(mapId: Long): Option[MapStatus] = withReadLock {
    mapIdToMapIndex.get(mapId).map(mapStatuses(_)) match {
      case Some(null) => None
      case m => m
    }
  }

  /**
   * Update the map output location following a shuffle-data migration (e.g. during executor
   * decommission).
   *
   * If the relocation report arrives before this map id's output has been registered by the
   * task-completion event in the DAG scheduler, the relocation is buffered in
   * [[pendingMigratedOutputs]] keyed by mapId and replayed by [[addMapOutput]] once registration
   * happens, so the migrated location is not lost. See [[pendingMigratedOutputs]].
   *
   * A report for a map id recorded by [[invalidateAllMapOutputs]] is refused, so it neither
   * restores an output removed for a full recomputation of the shuffle nor moves an output
   * registered afterwards. See [[invalidatedDeletedMapIds]].
   */
  def updateMapOutput(mapId: Long, bmAddress: BlockManagerId): Unit = withWriteLock {
    try {
      val mapIndex = mapIdToMapIndex.get(mapId)
      val mapStatusOpt = mapIndex.map(mapStatuses(_)).flatMap(Option(_))
      mapStatusOpt match {
        // Only under spark.shuffle.useOldFetchProtocol=true, where a retry reuses the invalidated
        // map id. With the default protocol a registered output never has the recorded map id.
        case Some(_) if mapIndex.exists(isInvalidatedMapId(_, mapId)) =>
          logInfo(log"Not moving map output ${MDC(MAP_ID, mapId)} to " +
            log"${MDC(BLOCK_MANAGER_ID, bmAddress)}: its map id was invalidated for a full " +
            log"recomputation of the shuffle, so the report may be for the invalidated attempt.")
        case Some(mapStatus) =>
          logInfo(log"Updating map output for ${MDC(MAP_ID, mapId)}" +
            log" to ${MDC(BLOCK_MANAGER_ID, bmAddress)}")
          mapStatus.updateLocation(bmAddress)
          invalidateSerializedMapOutputStatusCache()
        case None =>
          val index = mapStatusesDeleted.indexWhere(x => x != null && x.mapId == mapId)
          if (index >= 0 && mapStatuses(index) == null && isInvalidatedMapId(index, mapId)) {
            logInfo(log"Not recovering map output ${MDC(MAP_ID, mapId)} at " +
              log"${MDC(BLOCK_MANAGER_ID, bmAddress)}: it was removed for a full recomputation " +
              log"of the shuffle.")
          } else if (index >= 0 && mapStatuses(index) == null) {
            val mapStatus = mapStatusesDeleted(index)
            mapStatus.updateLocation(bmAddress)
            mapStatuses(index) = mapStatus
            _numAvailableMapOutputs += 1
            invalidateSerializedMapOutputStatusCache()
            mapStatusesDeleted(index) = null
            logInfo(log"Recover ${MDC(MAP_ID, mapStatus.mapId)}" +
              log" ${MDC(BLOCK_MANAGER_ID, mapStatus.location)}")
          } else if (isInvalidatedPartitionMapId(mapId)) {
            // Only under spark.shuffle.useOldFetchProtocol=true (see invalidatedDeletedMapIds).
            logInfo(log"Not buffering the migrated location ${MDC(BLOCK_MANAGER_ID, bmAddress)} " +
              log"of map output ${MDC(MAP_ID, mapId)}: its map id was invalidated for a full " +
              log"recomputation of the shuffle, so the report may be for the invalidated attempt.")
          } else if (bufferRacingMigrations) {
            // This map id's output is not committed/registered yet (e.g. the task-completion
            // event has not landed on the driver). Buffer the relocation so it is applied once
            // the map output is registered, instead of dropping it (which would leave the map
            // pointing at the dead origin executor). A later relocation for the same untracked
            // mapId overwrites the pending entry (latest migration wins).
            logInfo(log"Map output ${MDC(MAP_ID, mapId)} is not registered yet; buffering the " +
              log"migrated location ${MDC(BLOCK_MANAGER_ID, bmAddress)} to apply on registration.")
            pendingMigratedOutputs(mapId) = bmAddress
          } else {
            logWarning(log"Asked to update map output ${MDC(MAP_ID, mapId)} " +
              log"for untracked map status.")
          }
      }
    } catch {
      case e: java.lang.NullPointerException =>
        logWarning(log"Unable to update map output for ${MDC(MAP_ID, mapId)}, " +
          log"status removed in-flight")
    }
  }

  /**
   * Remove the map output which was served by the specified block manager.
   * This is a no-op if there is no registered map output or if the registered output is from a
   * different block manager.
   */
  def removeMapOutput(mapIndex: Int, bmAddress: BlockManagerId): Unit = withWriteLock {
    logDebug(s"Removing existing map output ${mapIndex} ${bmAddress}")
    val currentMapStatus = mapStatuses(mapIndex)
    if (currentMapStatus != null && currentMapStatus.location == bmAddress) {
      _numAvailableMapOutputs -= 1
      mapIdToMapIndex.remove(currentMapStatus.mapId)
      mapStatusesDeleted(mapIndex) = currentMapStatus
      mapStatuses(mapIndex) = null
      invalidateSerializedMapOutputStatusCache()
    }
  }

  /**
   * Register a merge result.
   */
  def addMergeResult(reduceId: Int, status: MergeStatus): Unit = withWriteLock {
    if (mergeStatuses(reduceId) != status) {
      _numAvailableMergeResults += 1
      invalidateSerializedMergeOutputStatusCache()
    }
    mergeStatuses(reduceId) = status
  }

  def registerShuffleMergerLocations(shuffleMergers: Seq[BlockManagerId]): Unit = withWriteLock {
    if (shufflePushMergerLocations.isEmpty) {
      shufflePushMergerLocations = shuffleMergers
    }
  }

  def removeShuffleMergerLocations(): Unit = withWriteLock {
    shufflePushMergerLocations = Nil
  }

  // TODO support updateMergeResult for similar use cases as updateMapOutput

  /**
   * Remove the merge result which was served by the specified block manager.
   */
  def removeMergeResult(reduceId: Int, bmAddress: BlockManagerId): Unit = withWriteLock {
    if (mergeStatuses(reduceId) != null && mergeStatuses(reduceId).location == bmAddress) {
      _numAvailableMergeResults -= 1
      mergeStatuses(reduceId) = null
      invalidateSerializedMergeOutputStatusCache()
    }
  }

  /**
   * Removes this shuffle's outputs on `host`, keeping map output if `respectReliablyStored` is set
   * and the shuffle is reliably stored. Merge results on the host are always removed. Note that
   * this will also remove outputs which are served by an external shuffle server (if one exists).
   */
  def removeOutputsOnHost(host: String, respectReliablyStored: Boolean): ShuffleRemovalResult =
    withWriteLock {
      logDebug(s"Removing outputs for host ${host}")
      val filter = (x: BlockManagerId) => x.host == host
      val mergeChanged = removeMergeResultsByFilter(filter)
      removeMapOutputsSelectively(filter, respectReliablyStored, mergeChanged)
    }

  /**
   * Removes this shuffle's map outputs on the executor, keeping them if `respectReliablyStored` is
   * set and the shuffle is reliably stored. Note that this will also remove outputs which are
   * served by an external shuffle server (if one exists), as they are still registered with that
   * execId.
   */
  def removeOutputsOnExecutor(
      execId: String,
      respectReliablyStored: Boolean): ShuffleRemovalResult = withWriteLock {
      logDebug(s"Removing outputs for execId ${execId}")
      removeMapOutputsSelectively(x => x.executorId == execId, respectReliablyStored,
        alreadyChanged = false)
    }

  /** Shared by the executor and host paths. `alreadyChanged`: the caller removed merge results. */
  private def removeMapOutputsSelectively(
      f: BlockManagerId => Boolean,
      respectReliablyStored: Boolean,
      alreadyChanged: Boolean): ShuffleRemovalResult = withWriteLock {
    if (respectReliablyStored && isReliablyStored) {
      val preserved = mapStatuses.exists(s => s != null && f(s.location))
      ShuffleRemovalResult(metadataChanged = alreadyChanged, mapPreservedReliable = preserved)
    } else {
      val mapChanged = removeOutputsByFilter(f)
      ShuffleRemovalResult(metadataChanged = mapChanged || alreadyChanged,
        mapPreservedReliable = false)
    }
  }

  /**
   * Removes all shuffle outputs which satisfies the filter, returning whether any was removed.
   * Note that this will also remove outputs which are served by an external
   * shuffle server (if one exists).
   */
  def removeOutputsByFilter(f: BlockManagerId => Boolean): Boolean = withWriteLock {
    var changed = false
    for (mapIndex <- mapStatuses.indices) {
      val currentMapStatus = mapStatuses(mapIndex)
      if (currentMapStatus != null && f(currentMapStatus.location)) {
        _numAvailableMapOutputs -= 1
        mapIdToMapIndex.remove(currentMapStatus.mapId)
        mapStatusesDeleted(mapIndex) = currentMapStatus
        mapStatuses(mapIndex) = null
        invalidateSerializedMapOutputStatusCache()
        changed = true
      }
    }
    changed
  }

  /**
   * Removes all map outputs, like `removeOutputsByFilter(_ => true)`, because the whole shuffle is
   * going to be recomputed (an indeterminate stage rollback or a barrier stage retry). Also keeps
   * every deleted map output of this shuffle, including ones removed earlier (e.g. with a lost
   * executor), from being recovered by a later migration report (see
   * [[invalidatedDeletedMapIds]] for what is recorded), and drops the relocations buffered in
   * [[pendingMigratedOutputs]].
   */
  def invalidateAllMapOutputs(): Unit = withWriteLock {
    removeOutputsByFilter(_ => true)
    if (invalidatedDeletedMapIds == null) {
      // Long.MinValue is never a map id (a task attempt id or a partition id).
      invalidatedDeletedMapIds = Array.fill(numPartitions)(Long.MinValue)
    }
    for (mapIndex <- invalidatedDeletedMapIds.indices) {
      if (partitionIdAsMapId) {
        // Every attempt at the index has this map id, including a task that never registered.
        invalidatedDeletedMapIds(mapIndex) = mapIndex
      } else if (mapStatusesDeleted(mapIndex) != null) {
        invalidatedDeletedMapIds(mapIndex) = mapStatusesDeleted(mapIndex).mapId
      }
    }
    // Each buffered relocation is for a task that ran before this call, so its data is replaced by
    // the recomputation. Drop them so none is replayed onto a later output with the same map id.
    pendingMigratedOutputs.clear()
  }

  /**
   * Whether `mapId` is the map id [[invalidateAllMapOutputs]] recorded at `mapIndex` (see
   * [[invalidatedDeletedMapIds]]). Must be called within the write lock.
   */
  private def isInvalidatedMapId(mapIndex: Int, mapId: Long): Boolean =
    invalidatedDeletedMapIds != null && invalidatedDeletedMapIds(mapIndex) == mapId

  /**
   * Whether `mapId` is recorded under [[partitionIdAsMapId]], where a map id is its map index, so
   * a report for it is refused without looking up an output. Must be called within the write
   * lock.
   */
  private def isInvalidatedPartitionMapId(mapId: Long): Boolean =
    partitionIdAsMapId && mapId >= 0 && mapId < numPartitions &&
      isInvalidatedMapId(mapId.toInt, mapId)

  /**
   * Removes all shuffle merge result which satisfies the filter, returning whether any was removed.
   */
  def removeMergeResultsByFilter(f: BlockManagerId => Boolean): Boolean = withWriteLock {
    var changed = false
    for (reduceId <- mergeStatuses.indices) {
      if (mergeStatuses(reduceId) != null && f(mergeStatuses(reduceId).location)) {
        _numAvailableMergeResults -= 1
        mergeStatuses(reduceId) = null
        invalidateSerializedMergeOutputStatusCache()
        changed = true
      }
    }
    changed
  }

  /**
   * Number of partitions that have shuffle map outputs.
   */
  def numAvailableMapOutputs: Int = withReadLock {
    _numAvailableMapOutputs
  }

  /**
   * Number of shuffle partitions that have already been merge finalized when push-based
   * is enabled.
   */
  def numAvailableMergeResults: Int = withReadLock {
    _numAvailableMergeResults
  }

  /**
   * Returns the sequence of partition ids that are missing (i.e. needs to be computed).
   */
  def findMissingPartitions(): Seq[Int] = withReadLock {
    val missing = (0 until numPartitions).filter(id => mapStatuses(id) == null)
    assert(missing.size == numPartitions - _numAvailableMapOutputs,
      s"${missing.size} missing, expected ${numPartitions - _numAvailableMapOutputs}")
    missing
  }

  /**
   * Serializes the mapStatuses array into an efficient compressed format. See the comments on
   * `MapOutputTracker.serializeOutputStatuses()` for more details on the serialization format.
   *
   * This method is designed to be called multiple times and implements caching in order to speed
   * up subsequent requests. If the cache is empty and multiple threads concurrently attempt to
   * serialize the map statuses then serialization will only be performed in a single thread and
   * all other threads will block until the cache is populated.
   */
  def serializedMapStatus(
      broadcastManager: BroadcastManager,
      isLocal: Boolean,
      minBroadcastSize: Int,
      conf: SparkConf): Array[Byte] = {
    var result: Array[Byte] = null
    withReadLock {
      if (cachedSerializedMapStatus != null) {
        result = cachedSerializedMapStatus
      }
    }

    if (result == null) withWriteLock {
      if (cachedSerializedMapStatus == null) {
        val serResult = MapOutputTracker.serializeOutputStatuses[MapStatus](
          mapStatuses, broadcastManager, isLocal, minBroadcastSize, conf)
        cachedSerializedMapStatus = serResult._1
        cachedSerializedBroadcast = serResult._2
      }
      // The following line has to be outside if statement since it's possible that another thread
      // initializes cachedSerializedMapStatus in-between `withReadLock` and `withWriteLock`.
      result = cachedSerializedMapStatus
    }
    result
  }

  /**
   * Serializes the mapStatuses and mergeStatuses array into an efficient compressed format.
   * See the comments on `MapOutputTracker.serializeOutputStatuses()` for more details
   * on the serialization format.
   *
   * This method is designed to be called multiple times and implements caching in order to speed
   * up subsequent requests. If the cache is empty and multiple threads concurrently attempt to
   * serialize the statuses array then serialization will only be performed in a single thread and
   * all other threads will block until the cache is populated.
   */
  def serializedMapAndMergeStatus(
      broadcastManager: BroadcastManager,
      isLocal: Boolean,
      minBroadcastSize: Int,
      conf: SparkConf): (Array[Byte], Array[Byte], Array[Byte]) = {
    val mapStatusesBytes: Array[Byte] =
      serializedMapStatus(broadcastManager, isLocal, minBroadcastSize, conf)
    var mergeStatusesBytes: Array[Byte] = null

    withReadLock {
      if (cachedSerializedMergeStatus != null) {
        mergeStatusesBytes = cachedSerializedMergeStatus
      }
    }

    if (mergeStatusesBytes == null) withWriteLock {
      if (cachedSerializedMergeStatus == null) {
        val serResult = MapOutputTracker.serializeOutputStatuses[MergeStatus](
          mergeStatuses, broadcastManager, isLocal, minBroadcastSize, conf)
        cachedSerializedMergeStatus = serResult._1
        cachedSerializedBroadcastMergeStatus = serResult._2
      }

      // The following line has to be outside if statement since it's possible that another
      // thread initializes cachedSerializedMergeStatus in-between `withReadLock` and
      // `withWriteLock`.
      mergeStatusesBytes = cachedSerializedMergeStatus
    }

    // Serialize staleMapIndexes set for reduce-side stale chunk-level detection.
    val staleMapIndexBytes = withReadLock {
      MapOutputTracker.serializeStaleMapIndexes(staleMapIndexes)
    }
    (mapStatusesBytes, mergeStatusesBytes, staleMapIndexBytes)
  }

  // Used in testing.
  def hasCachedSerializedBroadcast: Boolean = withReadLock {
    cachedSerializedBroadcast != null
  }

  /**
   * Helper function which provides thread-safe access to the mapStatuses array.
   * The function should NOT mutate the array.
   */
  def withMapStatuses[T](f: Array[MapStatus] => T): T = withReadLock {
    f(mapStatuses)
  }

  def withMergeStatuses[T](f: Array[MergeStatus] => T): T = withReadLock {
    f(mergeStatuses)
  }

  def getShufflePushMergerLocations: Seq[BlockManagerId] = withReadLock {
    shufflePushMergerLocations
  }

  /**
   * Clears the cached serialized map output statuses.
   */
  def invalidateSerializedMapOutputStatusCache(): Unit = withWriteLock {
    if (cachedSerializedBroadcast != null) {
      // Prevent errors during broadcast cleanup from crashing the DAGScheduler (see SPARK-21444)
      Utils.tryLogNonFatalError {
        // Use `blocking = false` so that this operation doesn't hang while trying to send cleanup
        // RPCs to dead executors.
        cachedSerializedBroadcast.destroy()
      }
      cachedSerializedBroadcast = null
    }
    cachedSerializedMapStatus = null
  }

  /**
   * Clears the cached serialized merge result statuses.
   */
  def invalidateSerializedMergeOutputStatusCache(): Unit = withWriteLock {
    if (cachedSerializedBroadcastMergeStatus != null) {
      Utils.tryLogNonFatalError {
        // Use `blocking = false` so that this operation doesn't hang while trying to send cleanup
        // RPCs to dead executors.
        cachedSerializedBroadcastMergeStatus.destroy()
      }
      cachedSerializedBroadcastMergeStatus = null
    }
    cachedSerializedMergeStatus = null
  }
}

private[spark] sealed trait MapOutputTrackerMessage
private[spark] case class GetMapOutputStatuses(shuffleId: Int)
  extends MapOutputTrackerMessage
private[spark] case class GetMapAndMergeResultStatuses(shuffleId: Int)
  extends MapOutputTrackerMessage
private[spark] case class GetShufflePushMergerLocations(shuffleId: Int)
  extends MapOutputTrackerMessage
private[spark] case object StopMapOutputTracker extends MapOutputTrackerMessage

private[spark] sealed trait MapOutputTrackerMasterMessage {
  def context: RpcCallContext
}
private[spark] case class GetMapOutputMessage(shuffleId: Int,
  context: RpcCallContext) extends MapOutputTrackerMasterMessage
private[spark] case class GetMapAndMergeOutputMessage(shuffleId: Int,
  context: RpcCallContext) extends MapOutputTrackerMasterMessage
private[spark] case class GetShufflePushMergersMessage(shuffleId: Int,
  context: RpcCallContext) extends MapOutputTrackerMasterMessage
private[spark] case class MapSizesByExecutorId(
  iter: Iterator[(BlockManagerId, collection.Seq[(BlockId, Long, Int)])], enableBatchFetch: Boolean)

/** RpcEndpoint class for MapOutputTrackerMaster */
private[spark] class MapOutputTrackerMasterEndpoint(
    override val rpcEnv: RpcEnv, tracker: MapOutputTrackerMaster, conf: SparkConf)
  extends RpcEndpoint with Logging {

  logDebug("init") // force eager creation of logger

  private def logInfoMsg(msg: MessageWithContext, shuffleId: Int, context: RpcCallContext): Unit = {
    val hostPort = context.senderAddress.hostPort
    logInfo(log"Asked to send " +
      msg +
      log" locations for shuffle ${MDC(SHUFFLE_ID, shuffleId)} to ${MDC(HOST_PORT, hostPort)}")
  }

  override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] = {
    case GetMapOutputStatuses(shuffleId: Int) =>
      logInfoMsg(log"map output", shuffleId, context)
      tracker.post(GetMapOutputMessage(shuffleId, context))

    case GetMapAndMergeResultStatuses(shuffleId: Int) =>
      logInfoMsg(log"map/merge result", shuffleId, context)
      tracker.post(GetMapAndMergeOutputMessage(shuffleId, context))

    case GetShufflePushMergerLocations(shuffleId: Int) =>
      logInfoMsg(log"shuffle push merger", shuffleId, context)
      tracker.post(GetShufflePushMergersMessage(shuffleId, context))

    case StopMapOutputTracker =>
      logInfo("MapOutputTrackerMasterEndpoint stopped!")
      context.reply(true)
      stop()
  }
}

/**
 * Class that keeps track of the location of the map output of a stage. This is abstract because the
 * driver and executor have different versions of the MapOutputTracker. In principle the driver-
 * and executor-side classes don't need to share a common base class; the current shared base class
 * is maintained primarily for backwards-compatibility in order to avoid having to update existing
 * test code.
*/
private[spark] abstract class MapOutputTracker(conf: SparkConf) extends Logging {
  /** Set to the MapOutputTrackerMasterEndpoint living on the driver. */
  var trackerEndpoint: RpcEndpointRef = _

  /**
   * The driver-side counter is incremented every time that a map output is lost. This value is sent
   * to executors as part of tasks, where executors compare the new epoch number to the highest
   * epoch number that they received in the past. If the new epoch number is higher then executors
   * will clear their local caches of map output statuses and will re-fetch (possibly updated)
   * statuses from the driver.
   */
  protected var epoch: Long = 0
  protected val epochLock = new AnyRef

  /**
   * Send a message to the trackerEndpoint and get its result within a default timeout, or
   * throw a SparkException if this fails.
   */
  protected def askTracker[T: ClassTag](message: Any): T = {
    try {
      trackerEndpoint.askSync[T](message)
    } catch {
      case e: Exception =>
        logError("Error communicating with MapOutputTracker", e)
        throw new SparkException("Error communicating with MapOutputTracker", e)
    }
  }

  /** Send a one-way message to the trackerEndpoint, to which we expect it to reply with true. */
  protected def sendTracker(message: Any): Unit = {
    val response = askTracker[Boolean](message)
    if (response != true) {
      throw new SparkException(
        "Error reply received from MapOutputTracker. Expecting true, got " + response.toString)
    }
  }

  // For testing
  def getMapSizesByExecutorId(shuffleId: Int, reduceId: Int)
      : Iterator[(BlockManagerId, collection.Seq[(BlockId, Long, Int)])] = {
    getMapSizesByExecutorId(shuffleId, 0, Int.MaxValue, reduceId, reduceId + 1)
  }

  // For testing
  def getPushBasedShuffleMapSizesByExecutorId(shuffleId: Int, reduceId: Int)
      : MapSizesByExecutorId = {
    getPushBasedShuffleMapSizesByExecutorId(shuffleId, 0, Int.MaxValue, reduceId, reduceId + 1)
  }

  /**
   * Called from executors to get the server URIs and output sizes for each shuffle block that
   * needs to be read from a given range of map output partitions (startPartition is included but
   * endPartition is excluded from the range) within a range of mappers (startMapIndex is included
   * but endMapIndex is excluded) when push based shuffle is not enabled for the specific shuffle
   * dependency. If endMapIndex=Int.MaxValue, the actual endMapIndex will be changed to the length
   * of total map outputs.
   *
   * @return A sequence of 2-item tuples, where the first item in the tuple is a BlockManagerId,
   *         and the second item is a sequence of (shuffle block id, shuffle block size, map index)
   *         tuples describing the shuffle blocks that are stored at that block manager.
   *         Note that zero-sized blocks are excluded in the result.
   */
  def getMapSizesByExecutorId(
      shuffleId: Int,
      startMapIndex: Int,
      endMapIndex: Int,
      startPartition: Int,
      endPartition: Int): Iterator[(BlockManagerId, collection.Seq[(BlockId, Long, Int)])]

  /**
   * Called from executors to get the server URIs and output sizes for each shuffle block that
   * needs to be read from a given range of map output partitions (startPartition is included but
   * endPartition is excluded from the range) within a range of mappers (startMapIndex is included
   * but endMapIndex is excluded) when push based shuffle is enabled for the specific shuffle
   * dependency. If endMapIndex=Int.MaxValue, the actual endMapIndex will be changed to the length
   * of total map outputs.
   *
   * @return A case class object which includes two attributes. The first attribute is a sequence
   *         of 2-item tuples, where the first item in the tuple is a BlockManagerId, and the
   *         second item is a sequence of (shuffle block id, shuffle block size, map index) tuples
   *         tuples describing the shuffle blocks that are stored at that block manager. Note that
   *         zero-sized blocks are excluded in the result. The second attribute is a boolean flag,
   *         indicating whether batch fetch can be enabled.
   */
  def getPushBasedShuffleMapSizesByExecutorId(
      shuffleId: Int,
      startMapIndex: Int,
      endMapIndex: Int,
      startPartition: Int,
      endPartition: Int): MapSizesByExecutorId

  /**
   * Called from executors upon fetch failure on an entire merged shuffle reduce partition.
   * Such failures can happen if the shuffle client fails to fetch the metadata for the given
   * merged shuffle partition. This method is to get the server URIs and output sizes for each
   * shuffle block that is merged in the specified merged shuffle block so fetch failure on a
   * merged shuffle block can fall back to fetching the unmerged blocks.
   *
   * @return A sequence of 2-item tuples, where the first item in the tuple is a BlockManagerId,
   *         and the second item is a sequence of (shuffle block ID, shuffle block size, map index)
   *         tuples describing the shuffle blocks that are stored at that block manager.
   */
  def getMapSizesForMergeResult(
      shuffleId: Int,
      partitionId: Int): Iterator[(BlockManagerId, collection.Seq[(BlockId, Long, Int)])]

  /**
   * Called from executors upon fetch failure on a merged shuffle reduce partition chunk. This is
   * to get the server URIs and output sizes for each shuffle block that is merged in the specified
   * merged shuffle partition chunk so fetch failure on a merged shuffle block chunk can fall back
   * to fetching the unmerged blocks.
   *
   * chunkBitMap tracks the mapIds which are part of the current merged chunk, this way if there is
   * a fetch failure on the merged chunk, it can fallback to fetching the corresponding original
   * blocks part of this merged chunk.
   *
   * @return A sequence of 2-item tuples, where the first item in the tuple is a BlockManagerId,
   *         and the second item is a sequence of (shuffle block ID, shuffle block size, map index)
   *         tuples describing the shuffle blocks that are stored at that block manager.
   */
  def getMapSizesForMergeResult(
      shuffleId: Int,
      partitionId: Int,
      chunkBitmap: RoaringBitmap): Iterator[(BlockManagerId, collection.Seq[(BlockId, Long, Int)])]

  /**
   * Called from executors whenever a task with push based shuffle is enabled doesn't have shuffle
   * mergers available. This typically happens when the initial stages doesn't have enough shuffle
   * mergers available since very few executors got registered. This is on a best effort basis,
   * if there is not enough shuffle mergers available for this stage then an empty sequence would
   * be returned indicating the task to avoid shuffle push.
   * @param shuffleId
   */
  def getShufflePushMergerLocations(shuffleId: Int): Seq[BlockManagerId]

  /**
   * Get all stale pushed partition indexes for a given shuffle.
   * Called from PushBasedFetchHelper on the reduce side for chunk-level detection.
   */
  def getStaleMapIndexes(shuffleId: Int): Set[Int]

  /**
   * Deletes map output status information for the specified shuffle stage.
   */
  def unregisterShuffle(shuffleId: Int): Unit

  def stop(): Unit = {}
}

/**
 * Driver-side class that keeps track of the location of the map output of a stage.
 *
 * The DAGScheduler uses this class to (de)register map output statuses and to look up statistics
 * for performing locality-aware reduce task scheduling.
 *
 * ShuffleMapStage uses this class for tracking available / missing outputs in order to determine
 * which tasks need to be run.
 */
private[spark] class MapOutputTrackerMaster(
    conf: SparkConf,
    private[spark] val broadcastManager: BroadcastManager,
    private[spark] val isLocal: Boolean)
  extends MapOutputTracker(conf) with ShuffleOutputTrackerMaster {

  // The size at which we use Broadcast to send the map output statuses to the executors
  private val minSizeForBroadcast = conf.get(SHUFFLE_MAPOUTPUT_MIN_SIZE_FOR_BROADCAST).toInt

  /** Whether to compute locality preferences for reduce tasks */
  private val shuffleLocalityEnabled = conf.get(SHUFFLE_REDUCE_LOCALITY_ENABLE)

  private val shuffleMigrationEnabled = conf.get(DECOMMISSION_ENABLED) &&
    conf.get(STORAGE_DECOMMISSION_ENABLED) && conf.get(STORAGE_DECOMMISSION_SHUFFLE_BLOCKS_ENABLED)

  // Whether to buffer a migration relocation that races map output registration and replay it on
  // registration, instead of dropping it (see ShuffleStatus.pendingMigratedOutputs). Read once
  // and passed to each ShuffleStatus at construction time.
  private val bufferRacingMigrations =
    conf.get(STORAGE_DECOMMISSION_SHUFFLE_BUFFER_RACING_MIGRATIONS)

  // Whether every map task uses its partition id as its map id (see ShuffleMapTask), which
  // changes what ShuffleStatus.invalidateAllMapOutputs records.
  private val partitionIdAsMapId = conf.get(SHUFFLE_USE_OLD_FETCH_PROTOCOL)

  // Number of map and reduce tasks above which we do not assign preferred locations based on map
  // output sizes. We limit the size of jobs for which assign preferred locations as computing the
  // top locations by size becomes expensive.
  private val SHUFFLE_PREF_MAP_THRESHOLD = 1000
  // NOTE: This should be less than 2000 as we use HighlyCompressedMapStatus beyond that
  private val SHUFFLE_PREF_REDUCE_THRESHOLD = 1000

  // Fraction of total map output that must be at a location for it to considered as a preferred
  // location for a reduce task. Making this larger will focus on fewer locations where most data
  // can be read locally, but may lead to more delay in scheduling if those locations are busy.
  private val REDUCER_PREF_LOCS_FRACTION = 0.2

  // HashMap for storing shuffleStatuses in the driver.
  // Statuses are dropped only by explicit de-registering.
  // Exposed for testing
  val shuffleStatuses = new ConcurrentHashMap[Int, ShuffleStatus]().asScala

  private val maxRpcMessageSize = RpcUtils.maxMessageSizeBytes(conf)

  // requests for MapOutputTrackerMasterMessages
  private val mapOutputTrackerMasterMessages =
    new LinkedBlockingQueue[MapOutputTrackerMasterMessage]

  private val pushBasedShuffleEnabled = Utils.isPushBasedShuffleEnabled(conf, isDriver = true)

  // Thread pool used for handling map output status requests. This is a separate thread pool
  // to ensure we don't block the normal dispatcher threads.
  private val threadpool: ThreadPoolExecutor = {
    val numThreads = conf.get(SHUFFLE_MAPOUTPUT_DISPATCHER_NUM_THREADS)
    val pool = ThreadUtils.newDaemonFixedThreadPool(numThreads, "map-output-dispatcher")
    for (i <- 0 until numThreads) {
      pool.execute(new MessageLoop)
    }
    pool
  }

  private val availableProcessors = Runtime.getRuntime.availableProcessors()

  // Make sure that we aren't going to exceed the max RPC message size by making sure
  // we use broadcast to send large map output statuses.
  if (minSizeForBroadcast > maxRpcMessageSize) {
    val logEntry = log"${MDC(CONFIG, SHUFFLE_MAPOUTPUT_MIN_SIZE_FOR_BROADCAST.key)} " +
      log"(${MDC(MIN_SIZE, minSizeForBroadcast)} bytes) " +
      log"must be <= spark.rpc.message.maxSize (${MDC(MAX_SIZE, maxRpcMessageSize)} " +
      log"bytes) to prevent sending an rpc message that is too large."
    logError(logEntry)
    throw new IllegalArgumentException(logEntry.message)
  }

  def post(message: MapOutputTrackerMasterMessage): Unit = {
    mapOutputTrackerMasterMessages.offer(message)
  }

  /** Message loop used for dispatching messages. */
  private class MessageLoop extends Runnable {
    private def handleStatusMessage(
        shuffleId: Int,
        context: RpcCallContext,
        needMergeOutput: Boolean): Unit = {
      val hostPort = context.senderAddress.hostPort
      val shuffleStatus = shuffleStatuses.get(shuffleId).head
      logDebug(s"Handling request to send ${if (needMergeOutput) "map/merge" else "map"}" +
        s" output locations for shuffle $shuffleId to $hostPort")
      if (needMergeOutput) {
        context.reply(
          shuffleStatus.
            serializedMapAndMergeStatus(broadcastManager, isLocal, minSizeForBroadcast, conf))
      } else {
        context.reply(
          shuffleStatus.serializedMapStatus(broadcastManager, isLocal, minSizeForBroadcast, conf))
      }
    }

    /**
     * Replies to `message` with `error` after its handler threw. Without this reply the caller's
     * ask stays pending until its RPC timeout expires. Never throws, so a failing reply cannot
     * kill the MessageLoop thread.
     */
    private def replyFailure(message: MapOutputTrackerMasterMessage, error: Throwable): Unit = {
      try {
        message.context.sendFailure(error)
      } catch {
        case NonFatal(e) =>
          logWarning(log"Failed to send the failure reply for " +
            log"${MDC(CLASS_NAME, message.getClass.getSimpleName)}", e)
      }
    }

    override def run(): Unit = {
      try {
        while (true) {
          // Taken outside the try below so that its catch can reply on the message's context.
          val data = mapOutputTrackerMasterMessages.take()
          if (data == PoisonPill) {
            // Put PoisonPill back so that other MessageLoops can see it.
            mapOutputTrackerMasterMessages.offer(PoisonPill)
            return
          }

          try {
            data match {
              case GetMapOutputMessage(shuffleId, context) =>
                handleStatusMessage(shuffleId, context, false)
              case GetMapAndMergeOutputMessage(shuffleId, context) =>
                handleStatusMessage(shuffleId, context, true)
              case GetShufflePushMergersMessage(shuffleId, context) =>
                logDebug(s"Handling request to send shuffle push merger locations for shuffle" +
                  s" $shuffleId to ${context.senderAddress.hostPort}")
                context.reply(shuffleStatuses.get(shuffleId).map(_.getShufflePushMergerLocations)
                  .getOrElse(Seq.empty[BlockManagerId]))
            }
          } catch {
            case NonFatal(e) =>
              logError(log"${MDC(ERROR, e.getMessage)}", e)
              replyFailure(data, e)
            case t: Throwable =>
              // Answer the request before rethrowing, as the RPC Inbox does, so the caller sees
              // the error instead of an RPC timeout. The rethrow ends this MessageLoop as before.
              logError(log"${MDC(ERROR, t.getMessage)}", t)
              replyFailure(data, t)
              throw t
          }
        }
      } catch {
        case ie: InterruptedException => // exit
      }
    }
  }

  /** A poison endpoint that indicates MessageLoop should exit its message loop. */
  private val PoisonPill = GetMapOutputMessage(-99, null)

  // Used only in unit tests.
  private[spark] def getNumCachedSerializedBroadcast: Int = {
    shuffleStatuses.valuesIterator.count(_.hasCachedSerializedBroadcast)
  }

  def registerShuffle(shuffleId: Int, numMaps: Int, numReduces: Int): Unit =
    registerShuffle(shuffleId, numMaps, numReduces, isReliablyStored = false)

  def registerShuffle(
      shuffleId: Int,
      numMaps: Int,
      numReduces: Int,
      isReliablyStored: Boolean): Unit = {
    if (pushBasedShuffleEnabled) {
      if (shuffleStatuses.put(shuffleId,
        new ShuffleStatus(numMaps, numReduces, bufferRacingMigrations,
          partitionIdAsMapId, isReliablyStored)).isDefined) {
        throw new IllegalArgumentException("Shuffle ID " + shuffleId + " registered twice")
      }
    } else {
      if (shuffleStatuses.put(shuffleId,
        new ShuffleStatus(numMaps, bufferRacingMigrations = bufferRacingMigrations,
          partitionIdAsMapId = partitionIdAsMapId,
          isReliablyStored = isReliablyStored)).isDefined) {
        throw new IllegalArgumentException("Shuffle ID " + shuffleId + " registered twice")
      }
    }
  }

  // ShuffleOutputTrackerMaster: a regular shuffle has no per-job registration, so jobId is ignored.
  override def registerShuffle(
      shuffleId: Int,
      numMaps: Int,
      numReduces: Int,
      jobId: Int,
      isReliablyStored: Boolean): Unit =
    registerShuffle(shuffleId, numMaps, numReduces, isReliablyStored)

  def updateMapOutput(shuffleId: Int, mapId: Long, bmAddress: BlockManagerId): Unit = {
    shuffleStatuses.get(shuffleId) match {
      case Some(shuffleStatus) =>
        shuffleStatus.updateMapOutput(mapId, bmAddress)
      case None if shuffleMigrationEnabled =>
        logWarning(log"Asked to update map output for unknown shuffle " +
          log"${MDC(SHUFFLE_ID, shuffleId)}")
      case None =>
        logError(log"Asked to update map output for unknown shuffle ${MDC(SHUFFLE_ID, shuffleId)}")
    }
  }

  private def getShuffleStatusOrError(shuffleId: Int, caller: String): ShuffleStatus = {
    shuffleStatuses.get(shuffleId) match {
      case Some(shuffleStatus) => shuffleStatus
      case None => throw new ShuffleStatusNotFoundException(shuffleId, caller)
    }
  }

  def registerMapOutput(shuffleId: Int, mapIndex: Int, status: MapStatus): Boolean = {
    getShuffleStatusOrError(shuffleId, "registerMapOutput").addMapOutput(mapIndex, status)
  }

  /** Unregister map output information of the given shuffle, mapper and block manager */
  def unregisterMapOutput(shuffleId: Int, mapIndex: Int, bmAddress: BlockManagerId): Unit = {
    getShuffleStatusOrError(shuffleId, "unregisterMapOutput").removeMapOutput(mapIndex, bmAddress)
    incrementEpoch()
  }

  /**
   * Unregister all map and merge output information of the given shuffle, because the whole
   * shuffle is going to be recomputed. A later shuffle migration report does not recover the
   * removed map outputs (see [[ShuffleStatus.invalidateAllMapOutputs]]).
   */
  def unregisterAllMapAndMergeOutput(shuffleId: Int): Unit = {
    val shuffleStatus = getShuffleStatusOrError(shuffleId, "unregisterAllMapAndMergeOutput")
    shuffleStatus.invalidateAllMapOutputs()
    shuffleStatus.removeMergeResultsByFilter(x => true)
    shuffleStatus.removeShuffleMergerLocations()
    incrementEpoch()
  }

  def registerMergeResult(shuffleId: Int, reduceId: Int, status: MergeStatus): Unit = {
    getShuffleStatusOrError(shuffleId, "registerMergeResult").addMergeResult(reduceId, status)
  }

  def registerMergeResults(shuffleId: Int, statuses: Seq[(Int, MergeStatus)]): Unit = {
    statuses.foreach {
      case (reduceId, status) => registerMergeResult(shuffleId, reduceId, status)
    }
  }

  def registerShufflePushMergerLocations(
      shuffleId: Int,
      shuffleMergers: Seq[BlockManagerId]): Unit = {
    getShuffleStatusOrError(shuffleId, "registerShufflePushMergerLocations")
      .registerShuffleMergerLocations(shuffleMergers)
  }

  /**
   * Unregisters a merge result corresponding to the reduceId if present. If the optional mapIndex
   * is specified, it will only unregister the merge result if the mapIndex is part of that merge
   * result.
   *
   * @param shuffleId the shuffleId.
   * @param reduceId  the reduceId.
   * @param bmAddress block manager address.
   * @param mapIndex  the optional mapIndex which should be checked to see it was part of the
   *                  merge result.
   */
  def unregisterMergeResult(
      shuffleId: Int,
      reduceId: Int,
      bmAddress: BlockManagerId,
      mapIndex: Option[Int] = None): Unit = {
    val shuffleStatus = getShuffleStatusOrError(shuffleId, "unregisterMergeResult")
    val mergeStatus = shuffleStatus.mergeStatuses(reduceId)
    if (mergeStatus != null &&
      (mapIndex.isEmpty || mergeStatus.tracker.contains(mapIndex.get))) {
      shuffleStatus.removeMergeResult(reduceId, bmAddress)
      incrementEpoch()
    }
  }

  def unregisterAllMergeResult(shuffleId: Int): Unit = {
    getShuffleStatusOrError(shuffleId, "unregisterAllMergeResult")
      .removeMergeResultsByFilter(x => true)
    incrementEpoch()
  }

  /** Unregister shuffle data */
  override def unregisterShuffle(shuffleId: Int): Unit = {
    shuffleStatuses.remove(shuffleId).foreach { shuffleStatus =>
      shuffleStatus.invalidateSerializedMapOutputStatusCache()
      shuffleStatus.invalidateSerializedMergeOutputStatusCache()
    }
  }

  /**
   * Removes all shuffle outputs associated with this host. Note that this will also remove
   * outputs which are served by an external shuffle server (if one exists).
   */
  def removeOutputsOnHost(host: String): Unit =
    removeOutputsOnHost(host, respectReliablyStored = false)

  /**
   * Removes all shuffle outputs associated with this executor. Note that this will also remove
   * outputs which are served by an external shuffle server (if one exists), as they are still
   * registered with this execId.
   */
  def removeOutputsOnExecutor(execId: String): Unit =
    removeOutputsOnExecutor(execId, respectReliablyStored = false)

  /** Like `removeOutputsOnHost(host)`, but keeps reliably-stored map output if asked. */
  def removeOutputsOnHost(host: String, respectReliablyStored: Boolean): CleanupOutcome =
    removeOutputsOnHost(host, respectReliablyStored, None)

  /** See `removeSelectively` for `failedShuffleId` and `restrictToFailedShuffle`. */
  def removeOutputsOnHost(
      host: String,
      respectReliablyStored: Boolean,
      failedShuffleId: Option[Int],
      restrictToFailedShuffle: Boolean = false): CleanupOutcome = {
    val outcome = removeSelectively(
      respectReliablyStored, failedShuffleId, restrictToFailedShuffle)(
      (status, respect) => status.removeOutputsOnHost(host, respect))
    if (outcome.shouldBumpEpoch) incrementEpoch()
    outcome
  }

  /** Like `removeOutputsOnExecutor(execId)`, but keeps reliably-stored map output if asked. */
  def removeOutputsOnExecutor(execId: String, respectReliablyStored: Boolean): CleanupOutcome =
    removeOutputsOnExecutor(execId, respectReliablyStored, None)

  /** See `removeSelectively` for `failedShuffleId` and `restrictToFailedShuffle`. */
  def removeOutputsOnExecutor(
      execId: String,
      respectReliablyStored: Boolean,
      failedShuffleId: Option[Int],
      restrictToFailedShuffle: Boolean = false): CleanupOutcome = {
    val outcome = removeSelectively(
      respectReliablyStored, failedShuffleId, restrictToFailedShuffle)(
      (status, respect) => status.removeOutputsOnExecutor(execId, respect))
    if (outcome.shouldBumpEpoch) incrementEpoch()
    outcome
  }

  /**
   * Applies `remove` to each shuffle and aggregates the results; the caller bumps the epoch.
   * `failedShuffleId` is cleaned even if reliable; `restrictToFailedShuffle` touches only it.
   */
  private def removeSelectively(
      respectReliablyStored: Boolean,
      failedShuffleId: Option[Int],
      restrictToFailedShuffle: Boolean = false)(
      remove: (ShuffleStatus, Boolean) => ShuffleRemovalResult): CleanupOutcome = {
    require(!restrictToFailedShuffle || failedShuffleId.isDefined,
      "restrictToFailedShuffle requires a failedShuffleId to restrict to")
    var metadataChanged = false
    var preservedReliable = false
    val targets = if (restrictToFailedShuffle) {
      failedShuffleId.flatMap(id => shuffleStatuses.get(id).map(id -> _)).iterator
    } else {
      shuffleStatuses.iterator
    }
    targets.foreach { case (shuffleId, status) =>
      val respect = respectReliablyStored && !failedShuffleId.contains(shuffleId)
      val result = remove(status, respect)
      if (result.metadataChanged) metadataChanged = true
      if (result.mapPreservedReliable) preservedReliable = true
    }
    CleanupOutcome(metadataChanged, preservedReliable)
  }

  /**
   * Mark a partition as having stale (redundant) push attempts and bump the epoch so that
   * reducers with a cached (empty) stale set are forced to re-fetch. Without the epoch bump,
   * a reducer that already fetched its merge statuses before this mark would keep its stale
   * set cached and never see the new mark, causing layer-3 fallback to silently not fire.
   *
   * @param shuffleId the shuffle id.
   * @param mapIndex the partition index (== mapIndex, not MapStatus.mapId) of the stale
   *                 (redundant) attempt; this is NOT MapStatus.mapId
   */
  def markStalePushedPartition(shuffleId: Int, mapIndex: Int): Unit = {
    shuffleStatuses.get(shuffleId).foreach { shuffleStatus =>
      shuffleStatus.markStalePushedPartition(mapIndex)
      // Bump the epoch so reducers with a cached stale set are forced to re-fetch.
      // A reducer that fetched its merge statuses before this mark otherwise keeps
      // its (empty) stale set and layer-3 fallback would not fire.
      incrementEpoch()
    }
  }

  /** Check if the given shuffle is being tracked */
  override def containsShuffle(shuffleId: Int): Boolean = shuffleStatuses.contains(shuffleId)

  /** Whether this shuffle's output survives executor or host loss. False for unknown shuffles. */
  def isReliablyStored(shuffleId: Int): Boolean = {
    shuffleStatuses.get(shuffleId).exists(_.isReliablyStored)
  }

  /** Whether any registered shuffle is not reliably stored. */
  def hasUnreliablyStoredShuffle: Boolean = {
    shuffleStatuses.valuesIterator.exists(!_.isReliablyStored)
  }

  def getNumAvailableOutputs(shuffleId: Int): Int = {
    shuffleStatuses.get(shuffleId).map(_.numAvailableMapOutputs).getOrElse(0)
  }

  /** VisibleForTest. Invoked in test only. */
  private[spark] def getNumAvailableMergeResults(shuffleId: Int): Int = {
    shuffleStatuses.get(shuffleId).map(_.numAvailableMergeResults).getOrElse(0)
  }

  /**
   * Returns the sequence of partition ids that are missing (i.e. needs to be computed), or None
   * if the MapOutputTrackerMaster doesn't know about this shuffle.
   */
  def findMissingPartitions(shuffleId: Int): Option[Seq[Int]] = {
    shuffleStatuses.get(shuffleId).map(_.findMissingPartitions())
  }

  /**
   * Grouped function of Range, this is to avoid traverse of all elements of Range using
   * IterableLike's grouped function.
   */
  def rangeGrouped(range: Range, size: Int): Seq[Range] = {
    val start = range.start
    val step = range.step
    val end = range.end
    for (i <- start.until(end, size * step)) yield {
      i.until(i + size * step, step)
    }
  }

  /**
   * To equally divide n elements into m buckets, basically each bucket should have n/m elements,
   * for the remaining n%m elements, add one more element to the first n%m buckets each.
   */
  def equallyDivide(numElements: Int, numBuckets: Int): Seq[Seq[Int]] = {
    val elementsPerBucket = numElements / numBuckets
    val remaining = numElements % numBuckets
    val splitPoint = (elementsPerBucket + 1) * remaining
    if (elementsPerBucket == 0) {
      rangeGrouped(0.until(splitPoint), elementsPerBucket + 1)
    } else {
      rangeGrouped(0.until(splitPoint), elementsPerBucket + 1) ++
        rangeGrouped(splitPoint.until(numElements), elementsPerBucket)
    }
  }

  /**
   * Return statistics about all of the outputs for a given shuffle.
   */
  def getStatistics(dep: ShuffleDependency[_, _, _]): MapOutputStatistics = {
    getShuffleStatusOrError(dep.shuffleId, "getStatistics").withMapStatuses { statuses =>
      val totalSizes = new Array[Long](dep.partitioner.numPartitions)
      val parallelAggThreshold = conf.get(
        SHUFFLE_MAP_OUTPUT_PARALLEL_AGGREGATION_THRESHOLD)
      val parallelism = math.min(
        availableProcessors,
        statuses.length.toLong * totalSizes.length / parallelAggThreshold + 1).toInt
      if (parallelism <= 1) {
        statuses.filter(_ != null).foreach { s =>
          for (i <- totalSizes.indices) {
            totalSizes(i) += s.getSizeForBlock(i)
          }
        }
      } else {
        val threadPool = ThreadUtils.newDaemonFixedThreadPool(parallelism, "map-output-aggregate")
        try {
          implicit val executionContext = ExecutionContext.fromExecutor(threadPool)
          val mapStatusSubmitTasks = equallyDivide(totalSizes.length, parallelism).map {
            reduceIds => Future {
              statuses.filter(_ != null).foreach { s =>
                reduceIds.foreach(i => totalSizes(i) += s.getSizeForBlock(i))
              }
            }
          }
          ThreadUtils.awaitResult(Future.sequence(mapStatusSubmitTasks), Duration.Inf)
        } finally {
          threadPool.shutdown()
        }
      }
      new MapOutputStatistics(dep.shuffleId, totalSizes)
    }
  }

  /**
   * Return the preferred hosts on which to run the given map output partition in a given shuffle,
   * i.e. the nodes that the most outputs for that partition are on. If the map output is
   * pre-merged, then return the node where the merged block is located if the merge ratio is
   * above the threshold.
   *
   * @param dep shuffle dependency object
   * @param partitionId map output partition that we want to read
   * @return a sequence of host names
   */
  def getPreferredLocationsForShuffle(dep: ShuffleDependency[_, _, _], partitionId: Int)
      : Seq[String] = {
    val shuffleStatus = shuffleStatuses.get(dep.shuffleId).orNull
    if (shuffleStatus != null) {
      // Check if the map output is pre-merged and if the merge ratio is above the threshold.
      // If so, the location of the merged block is the preferred location.
      val preferredLoc = if (pushBasedShuffleEnabled) {
        shuffleStatus.withMergeStatuses { statuses =>
          val status = statuses(partitionId)
          val numMaps = dep.rdd.partitions.length
          if (status != null && status.getNumMissingMapOutputs(numMaps).toDouble / numMaps
            <= (1 - REDUCER_PREF_LOCS_FRACTION)) {
            Seq(status.location.host)
          } else {
            Nil
          }
        }
      } else {
        Nil
      }
      if (preferredLoc.nonEmpty) {
        preferredLoc
      } else {
        if (shuffleLocalityEnabled && dep.rdd.partitions.length < SHUFFLE_PREF_MAP_THRESHOLD &&
          dep.partitioner.numPartitions < SHUFFLE_PREF_REDUCE_THRESHOLD) {
          val blockManagerIds = getLocationsWithLargestOutputs(dep.shuffleId, partitionId,
            dep.partitioner.numPartitions, REDUCER_PREF_LOCS_FRACTION)
          if (blockManagerIds.nonEmpty) {
            blockManagerIds.get.map(_.host).distinct.toImmutableArraySeq
          } else {
            Nil
          }
        } else {
          Nil
        }
      }
    } else {
      Nil
    }
  }

  /**
   * Return a list of locations that each have fraction of map output greater than the specified
   * threshold.
   *
   * @param shuffleId id of the shuffle
   * @param reducerId id of the reduce task
   * @param numReducers total number of reducers in the shuffle
   * @param fractionThreshold fraction of total map output size that a location must have
   *                          for it to be considered large.
   */
  def getLocationsWithLargestOutputs(
      shuffleId: Int,
      reducerId: Int,
      numReducers: Int,
      fractionThreshold: Double)
    : Option[Array[BlockManagerId]] = {

    val shuffleStatus = shuffleStatuses.get(shuffleId).orNull
    if (shuffleStatus != null) {
      shuffleStatus.withMapStatuses { statuses =>
        if (statuses.nonEmpty) {
          // HashMap to add up sizes of all blocks at the same location
          val locs = new HashMap[BlockManagerId, Long]
          var totalOutputSize = 0L
          var mapIdx = 0
          while (mapIdx < statuses.length) {
            val status = statuses(mapIdx)
            // status may be null here if we are called between registerShuffle, which creates an
            // array with null entries for each output, and registerMapOutputs, which populates it
            // with valid status entries. This is possible if one thread schedules a job which
            // depends on an RDD which is currently being computed by another thread.
            if (status != null) {
              val blockSize = status.getSizeForBlock(reducerId)
              if (blockSize > 0) {
                locs(status.location) = locs.getOrElse(status.location, 0L) + blockSize
                totalOutputSize += blockSize
              }
            }
            mapIdx = mapIdx + 1
          }
          val topLocs = locs.filter { case (loc, size) =>
            size.toDouble / totalOutputSize >= fractionThreshold
          }
          // Return if we have any locations which satisfy the required threshold
          if (topLocs.nonEmpty) {
            return Some(topLocs.keys.toArray)
          }
        }
      }
    }
    None
  }

  /**
   * Return the locations where the Mappers ran. The locations each includes both a host and an
   * executor id on that host.
   *
   * @param dep shuffle dependency object
   * @param startMapIndex the start map index
   * @param endMapIndex the end map index (exclusive)
   * @return a sequence of locations where task runs.
   */
  def getMapLocation(
      dep: ShuffleDependency[_, _, _],
      startMapIndex: Int,
      endMapIndex: Int): Seq[String] = {
    if (!shuffleLocalityEnabled) return Nil

    val shuffleStatus = shuffleStatuses.get(dep.shuffleId).orNull
    if (shuffleStatus != null) {
      shuffleStatus.withMapStatuses { statuses =>
        if (startMapIndex < 0 || endMapIndex > statuses.length || startMapIndex >= endMapIndex) {
          Nil
        } else if (endMapIndex - startMapIndex == 1) {
          val status = statuses(startMapIndex)
          if (status == null) Nil else List(status.location.host)
        } else {
          val seen = new HashSet[String]
          val hosts = new ArrayBuilder.ofRef[String]
          var i = startMapIndex
          while (i < endMapIndex) {
            val status = statuses(i)
            if (status != null) {
              val host = status.location.host
              if (seen.add(host)) {
                hosts += host
              }
            }
            i += 1
          }
          hosts.result().toImmutableArraySeq
        }
      }
    } else {
      Nil
    }
  }

  /**
   * Get map output location by (shuffleId, mapId)
   */
  def getMapOutputLocation(shuffleId: Int, mapId: Long): Option[BlockManagerId] = {
    shuffleStatuses.get(shuffleId).flatMap { shuffleStatus =>
      shuffleStatus.getMapStatus(mapId).map(_.location)
    }
  }

  def incrementEpoch(): Unit = {
    epochLock.synchronized {
      epoch += 1
      logDebug("Increasing epoch to " + epoch)
    }
  }

  /** Called to get current epoch number. */
  def getEpoch: Long = {
    epochLock.synchronized {
      return epoch
    }
  }

  // This method is only called in local-mode.
  override def getMapSizesByExecutorId(
      shuffleId: Int,
      startMapIndex: Int,
      endMapIndex: Int,
      startPartition: Int,
      endPartition: Int): Iterator[(BlockManagerId, collection.Seq[(BlockId, Long, Int)])] = {
    val mapSizesByExecutorId = getPushBasedShuffleMapSizesByExecutorId(
      shuffleId, startMapIndex, endMapIndex, startPartition, endPartition)
    assert(mapSizesByExecutorId.enableBatchFetch == true)
    mapSizesByExecutorId.iter
  }

  // This method is only called in local-mode.
  override def getPushBasedShuffleMapSizesByExecutorId(
      shuffleId: Int,
      startMapIndex: Int,
      endMapIndex: Int,
      startPartition: Int,
      endPartition: Int): MapSizesByExecutorId = {
    logDebug(s"Fetching outputs for shuffle $shuffleId")
    shuffleStatuses.get(shuffleId) match {
      case Some(shuffleStatus) =>
        shuffleStatus.withMapStatuses { statuses =>
          val actualEndMapIndex = if (endMapIndex == Int.MaxValue) statuses.length else endMapIndex
          logDebug(s"Convert map statuses for shuffle $shuffleId, " +
            s"mappers $startMapIndex-$actualEndMapIndex, partitions $startPartition-$endPartition")
          MapOutputTracker.convertMapStatuses(
            shuffleId, startPartition, endPartition, statuses, startMapIndex, actualEndMapIndex)
        }
      case None =>
        MapSizesByExecutorId(Iterator.empty, true)
    }
  }

  // This method is only called in local-mode. Since push based shuffle won't be
  // enabled in local-mode, this method returns empty list.
  override def getMapSizesForMergeResult(
      shuffleId: Int,
      partitionId: Int): Iterator[(BlockManagerId, Seq[(BlockId, Long, Int)])] = {
    Seq.empty.iterator
  }

  // This method is only called in local-mode. Since push based shuffle won't be
  // enabled in local-mode, this method returns empty list.
  override def getMapSizesForMergeResult(
      shuffleId: Int,
      partitionId: Int,
      chunkTracker: RoaringBitmap): Iterator[(BlockManagerId, Seq[(BlockId, Long, Int)])] = {
    Seq.empty.iterator
  }

  // This method is only called in local-mode.
  override def getShufflePushMergerLocations(shuffleId: Int): Seq[BlockManagerId] = {
    shuffleStatuses.get(shuffleId).map(_.getShufflePushMergerLocations).getOrElse(Seq.empty)
  }

  override def getStaleMapIndexes(shuffleId: Int): Set[Int] = {
    shuffleStatuses.get(shuffleId).map(_.getStaleMapIndexes).getOrElse(Set.empty)
  }

  override def stop(): Unit = {
    mapOutputTrackerMasterMessages.offer(PoisonPill)
    threadpool.shutdown()
    try {
      sendTracker(StopMapOutputTracker)
    } catch {
      case e: SparkException =>
        logError("Could not tell tracker we are stopping.", e)
    }
    trackerEndpoint = null
    shuffleStatuses.clear()
  }
}

case class ShuffleStatusNotFoundException(shuffleId: Int, methodName: String)
  extends SparkException(s"$methodName called for nonexistent shuffle ID $shuffleId.")

/**
 * Executor-side client for fetching map output info from the driver's MapOutputTrackerMaster.
 * Note that this is not used in local-mode; instead, local-mode Executors access the
 * MapOutputTrackerMaster directly (which is possible because the master and worker share a common
 * superclass).
 */
private[spark] class MapOutputTrackerWorker(conf: SparkConf) extends MapOutputTracker(conf) {

  val mapStatuses: Map[Int, Array[MapStatus]] =
    new ConcurrentHashMap[Int, Array[MapStatus]]().asScala

  val mergeStatuses: Map[Int, Array[MergeStatus]] =
    new ConcurrentHashMap[Int, Array[MergeStatus]]().asScala

  // This must be lazy to ensure that it is initialized when the first task is run and not at
  // executor startup time. At startup time, user-added libraries may not have been
  // downloaded to the executor, causing `isPushBasedShuffleEnabled` to fail when it tries to
  // instantiate a serializer. See the followup to SPARK-36705 for more details.
  private lazy val fetchMergeResult = Utils.isPushBasedShuffleEnabled(conf, isDriver = false)

  /**
   * [[shufflePushMergerLocations]] tracks shuffle push merger locations for the latest
   * shuffle execution
   *
   * Exposed for testing
   */
  val shufflePushMergerLocations = new ConcurrentHashMap[Int, Seq[BlockManagerId]]().asScala

  /**
   * Tracks stale pushed partition indexes per shuffle for speculation stale-push detection.
   * Populated during getStatuses fetch from driver, used by PushBasedFetchHelper
   * to check chunkBitmaps for stale data at chunk level.
   */
  private[spark] val staleMapIndexes =
    new ConcurrentHashMap[Int, java.util.HashSet[Int]]().asScala

  /**
   * Get all stale pushed partition indexes for a given shuffle. Returns empty set if none exist.
   * Called from PushBasedFetchHelper on the reduce side for chunk-level stale-data detection.
   */
  def getStaleMapIndexes(shuffleId: Int): Set[Int] = {
    val dupSetOpt = staleMapIndexes.get(shuffleId)
    dupSetOpt match {
      case Some(dupSet) =>
        val result = new java.util.HashSet[Int](dupSet) // defensive copy
        result.asScala
      case None => Set.empty[Int]
    }
  }

  /**
   * A [[KeyLock]] whose key is a shuffle id to ensure there is only one thread fetching
   * the same shuffle block.
   */
  private val fetchingLock = new KeyLock[Int]

  override def getMapSizesByExecutorId(
      shuffleId: Int,
      startMapIndex: Int,
      endMapIndex: Int,
      startPartition: Int,
      endPartition: Int): Iterator[(BlockManagerId, collection.Seq[(BlockId, Long, Int)])] = {
    val mapSizesByExecutorId = getMapSizesByExecutorIdImpl(
      shuffleId, startMapIndex, endMapIndex, startPartition, endPartition, useMergeResult = false)
    assert(mapSizesByExecutorId.enableBatchFetch == true)
    mapSizesByExecutorId.iter
  }

  override def getPushBasedShuffleMapSizesByExecutorId(
      shuffleId: Int,
      startMapIndex: Int,
      endMapIndex: Int,
      startPartition: Int,
      endPartition: Int): MapSizesByExecutorId = {
    getMapSizesByExecutorIdImpl(
      shuffleId, startMapIndex, endMapIndex, startPartition, endPartition, useMergeResult = true)
  }

  private def getMapSizesByExecutorIdImpl(
      shuffleId: Int,
      startMapIndex: Int,
      endMapIndex: Int,
      startPartition: Int,
      endPartition: Int,
      useMergeResult: Boolean): MapSizesByExecutorId = {
    logDebug(s"Fetching outputs for shuffle $shuffleId")
    val (mapOutputStatuses, mergedOutputStatuses) = getStatuses(shuffleId, conf,
      // enableBatchFetch can be set to false during stage retry when the
      // shuffleDependency.isShuffleMergeFinalizedMarked is set to false, and Driver
      // has already collected the mergedStatus for its shuffle dependency.
      // In this case, boolean check helps to ensure that the unnecessary
      // mergeStatus won't be fetched, thus mergedOutputStatuses won't be
      // passed to convertMapStatuses. See details in [SPARK-37023].
      if (useMergeResult) fetchMergeResult else false)
    try {
      val actualEndMapIndex =
        if (endMapIndex == Int.MaxValue) mapOutputStatuses.length else endMapIndex
      logDebug(s"Convert map statuses for shuffle $shuffleId, " +
        s"mappers $startMapIndex-$actualEndMapIndex, partitions $startPartition-$endPartition")
      MapOutputTracker.convertMapStatuses(
        shuffleId, startPartition, endPartition, mapOutputStatuses, startMapIndex,
        actualEndMapIndex, Option(mergedOutputStatuses))
    } catch {
      case e: MetadataFetchFailedException =>
        // We experienced a fetch failure so our mapStatuses cache is outdated; clear it:
        mapStatuses.clear()
        mergeStatuses.clear()
        staleMapIndexes.clear()
        throw e
    }
  }

  override def getMapSizesForMergeResult(
      shuffleId: Int,
      partitionId: Int): Iterator[(BlockManagerId, collection.Seq[(BlockId, Long, Int)])] = {
    logDebug(s"Fetching backup outputs for shuffle $shuffleId, partition $partitionId")
    // Fetch the map statuses and merge statuses again since they might have already been
    // cleared by another task running in the same executor.
    val (mapOutputStatuses, mergeResultStatuses) = getStatuses(shuffleId, conf, fetchMergeResult)
    try {
      val mergeStatus = mergeResultStatuses(partitionId)
      // If the original MergeStatus is no longer available, we cannot identify the list of
      // unmerged blocks to fetch in this case. Throw MetadataFetchFailedException in this case.
      MapOutputTracker.validateStatus(mergeStatus, shuffleId, partitionId)
      // Use the MergeStatus's partition level bitmap since we are doing partition level fallback
      MapOutputTracker.getMapStatusesForMergeStatus(shuffleId, partitionId,
        mapOutputStatuses, mergeStatus.tracker)
    } catch {
      // We experienced a fetch failure so our mapStatuses cache is outdated; clear it
      case e: MetadataFetchFailedException =>
        mapStatuses.clear()
        mergeStatuses.clear()
        staleMapIndexes.clear()
        throw e
    }
  }

  override def getMapSizesForMergeResult(
      shuffleId: Int,
      partitionId: Int,
      chunkTracker: RoaringBitmap
    ): Iterator[(BlockManagerId, collection.Seq[(BlockId, Long, Int)])] = {
    logDebug(s"Fetching backup outputs for shuffle $shuffleId, partition $partitionId")
    // Fetch the map statuses and merge statuses again since they might have already been
    // cleared by another task running in the same executor.
    val (mapOutputStatuses, _) = getStatuses(shuffleId, conf, fetchMergeResult)
    try {
      MapOutputTracker.getMapStatusesForMergeStatus(shuffleId, partitionId, mapOutputStatuses,
        chunkTracker)
    } catch {
      // We experienced a fetch failure so our mapStatuses cache is outdated; clear it:
      case e: MetadataFetchFailedException =>
        mapStatuses.clear()
        mergeStatuses.clear()
        staleMapIndexes.clear()
        throw e
    }
  }

  override def getShufflePushMergerLocations(shuffleId: Int): Seq[BlockManagerId] = {
    shufflePushMergerLocations.getOrElse(shuffleId, getMergerLocations(shuffleId))
  }

  private def getMergerLocations(shuffleId: Int): Seq[BlockManagerId] = {
    fetchingLock.withLock(shuffleId) {
      var fetchedMergers = shufflePushMergerLocations.get(shuffleId).orNull
      if (null == fetchedMergers) {
        fetchedMergers =
          askTracker[Seq[BlockManagerId]](GetShufflePushMergerLocations(shuffleId))
        if (fetchedMergers.nonEmpty) {
          shufflePushMergerLocations(shuffleId) = fetchedMergers
        } else {
          fetchedMergers = Seq.empty[BlockManagerId]
        }
      }
      fetchedMergers
    }
  }

  /**
   * Get or fetch the array of MapStatuses and MergeStatuses if push based shuffle enabled
   * for a given shuffle ID. NOTE: clients MUST synchronize
   * on this array when reading it, because on the driver, we may be changing it in place.
   *
   * (It would be nice to remove this restriction in the future.)
   */
  private def getStatuses(
      shuffleId: Int,
      conf: SparkConf,
      canFetchMergeResult: Boolean): (Array[MapStatus], Array[MergeStatus]) = {
    if (canFetchMergeResult) {
      val mapOutputStatuses = mapStatuses.get(shuffleId).orNull
      val mergeOutputStatuses = mergeStatuses.get(shuffleId).orNull

      if (mapOutputStatuses == null || mergeOutputStatuses == null) {
        logInfo(log"Don't have map/merge outputs for" +
          log" shuffle ${MDC(SHUFFLE_ID, shuffleId)}, fetching them")
        val startTimeNs = System.nanoTime()
        fetchingLock.withLock(shuffleId) {
          var fetchedMapStatuses = mapStatuses.get(shuffleId).orNull
          var fetchedMergeStatuses = mergeStatuses.get(shuffleId).orNull
          if (fetchedMapStatuses == null || fetchedMergeStatuses == null) {
            logInfo(log"Doing the fetch; tracker endpoint = " +
              log"${MDC(RPC_ENDPOINT_REF, trackerEndpoint)}")
            val fetchedBytes = askTracker[(Array[Byte], Array[Byte], Array[Byte])](
              GetMapAndMergeResultStatuses(shuffleId))
            try {
              fetchedMapStatuses =
                MapOutputTracker.deserializeOutputStatuses[MapStatus](fetchedBytes._1, conf)
              fetchedMergeStatuses =
                MapOutputTracker.deserializeOutputStatuses[MergeStatus](fetchedBytes._2, conf)
              // Deserialize staleMapIndexes set for speculation stale-push detection.
              val deserializedStale = MapOutputTracker.deserializeStaleMapIndexes(fetchedBytes._3)
              staleMapIndexes.put(shuffleId, deserializedStale)
              if (!deserializedStale.isEmpty) {
                logInfo(log"Got stale pushed partition indexes for shuffle " +
                  log"${MDC(SHUFFLE_ID, shuffleId)}: " +
                  log"${MDC(PARTITION_IDS, deserializedStale.asScala.mkString(","))}")
              }
            } catch {
              case e: SparkException =>
                throw new MetadataFetchFailedException(shuffleId, -1,
                  s"Unable to deserialize broadcasted map/merge statuses" +
                    s" for shuffle $shuffleId: " + e.getCause)
            }
            logInfo("Got the map/merge output locations")
            mapStatuses.put(shuffleId, fetchedMapStatuses)
            mergeStatuses.put(shuffleId, fetchedMergeStatuses)
          }
          logDebug(s"Fetching map/merge output statuses for shuffle $shuffleId took " +
            s"${TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTimeNs)} ms")
          (fetchedMapStatuses, fetchedMergeStatuses)
        }
      } else {
        (mapOutputStatuses, mergeOutputStatuses)
      }
    } else {
      val statuses = mapStatuses.get(shuffleId).orNull
      if (statuses == null) {
        logInfo(log"Don't have map outputs for shuffle ${MDC(SHUFFLE_ID, shuffleId)}," +
          log" fetching them")
        val startTimeNs = System.nanoTime()
        fetchingLock.withLock(shuffleId) {
          var fetchedStatuses = mapStatuses.get(shuffleId).orNull
          if (fetchedStatuses == null) {
            logInfo(log"Doing the fetch; tracker endpoint =" +
              log" ${MDC(RPC_ENDPOINT_REF, trackerEndpoint)}")
            val fetchedBytes = askTracker[Array[Byte]](GetMapOutputStatuses(shuffleId))
            try {
              fetchedStatuses =
                MapOutputTracker.deserializeOutputStatuses[MapStatus](fetchedBytes, conf)
            } catch {
              case e: SparkException =>
                throw new MetadataFetchFailedException(shuffleId, -1,
                  s"Unable to deserialize broadcasted map statuses for shuffle $shuffleId: " +
                    e.getCause)
            }
            logInfo("Got the map output locations")
            mapStatuses.put(shuffleId, fetchedStatuses)
          }
          logDebug(s"Fetching map output statuses for shuffle $shuffleId took " +
            s"${TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTimeNs)} ms")
          (fetchedStatuses, null)
        }
      } else {
        (statuses, null)
      }
    }
  }

  /** Unregister shuffle data. */
  def unregisterShuffle(shuffleId: Int): Unit = {
    mapStatuses.remove(shuffleId)
    mergeStatuses.remove(shuffleId)
    shufflePushMergerLocations.remove(shuffleId)
    staleMapIndexes.remove(shuffleId)
  }

  /**
   * Called from executors to update the epoch number, potentially clearing old outputs
   * because of a fetch failure. Each executor task calls this with the latest epoch
   * number on the driver at the time it was created.
   */
  def updateEpoch(newEpoch: Long): Unit = {
    epochLock.synchronized {
      if (newEpoch > epoch) {
        logInfo(log"Updating epoch to ${MDC(EPOCH, newEpoch)} and clearing cache")
        epoch = newEpoch
        mapStatuses.clear()
        mergeStatuses.clear()
        shufflePushMergerLocations.clear()
        staleMapIndexes.clear()
      }
    }
  }
}

private[spark] object MapOutputTracker extends Logging {

  val ENDPOINT_NAME = "MapOutputTracker"
  private val DIRECT = 0
  private val BROADCAST = 1

  val SHUFFLE_PUSH_MAP_ID = -1

  // Serialize an array of map/merge output locations into an efficient byte format so that we can
  // send it to reduce tasks. We do this by compressing the serialized bytes using Zstd. They will
  // generally be pretty compressible because many outputs will be on the same hostname.
  def serializeOutputStatuses[T <: ShuffleOutputStatus](
      statuses: Array[T],
      broadcastManager: BroadcastManager,
      isLocal: Boolean,
      minBroadcastSize: Int,
      conf: SparkConf): (Array[Byte], Broadcast[Array[Array[Byte]]]) = {
    // ByteArrayOutputStream has the 2GB limit so use ChunkedByteBufferOutputStream instead
    val out = new ChunkedByteBufferOutputStream(1024 * 1024, ByteBuffer.allocate)
    out.write(DIRECT)
    val codec = CompressionCodec.createCodec(conf, conf.get(MAP_STATUS_COMPRESSION_CODEC))
    val objOut = new ObjectOutputStream(codec.compressedOutputStream(out))
    Utils.tryWithSafeFinally {
      // Since statuses can be modified in parallel, sync on it
      statuses.synchronized {
        objOut.writeObject(statuses)
      }
    } {
      objOut.close()
    }
    val chunkedByteBuf = out.toChunkedByteBuffer
    val arrSize = out.size
    if (arrSize >= minBroadcastSize) {
      // Use broadcast instead.
      // Important arr(0) is the tag == DIRECT, ignore that while deserializing !
      // arr is a nested Array so that it can handle over 2GB serialized data
      val arr = chunkedByteBuf.getChunks().map(_.array())
      val bcast = broadcastManager.newBroadcast(arr, isLocal)
      // Using `org.apache.commons.io.output.ByteArrayOutputStream` instead of the standard one
      // This implementation doesn't reallocate the whole memory block but allocates
      // additional buffers. This way no buffers need to be garbage collected and
      // the contents don't have to be copied to the new buffer.
      val out = new ApacheByteArrayOutputStream()
      out.write(BROADCAST)
      val oos = new ObjectOutputStream(codec.compressedOutputStream(out))
      Utils.tryWithSafeFinally {
        oos.writeObject(bcast)
      } {
        oos.close()
      }
      val outArr = out.toByteArray
      logInfo(log"Broadcast outputstatuses size = " +
        log"${MDC(BROADCAST_OUTPUT_STATUS_SIZE, outArr.length)}," +
        log" actual size = ${MDC(BROADCAST_OUTPUT_STATUS_SIZE, arrSize)}")
      (outArr, bcast)
    } else {
      (chunkedByteBuf.toArray, null)
    }
  }

  // Opposite of serializeOutputStatuses.
  def deserializeOutputStatuses[T <: ShuffleOutputStatus](
      bytes: Array[Byte], conf: SparkConf): Array[T] = {
    assert (bytes.length > 0)

    def deserializeObject(in: InputStream): AnyRef = {
      val codec = CompressionCodec.createCodec(conf, conf.get(MAP_STATUS_COMPRESSION_CODEC))
      // The ZStd codec is wrapped in a `BufferedInputStream` which avoids overhead excessive
      // of JNI call while trying to decompress small amount of data for each element
      // of `MapStatuses`
      val objIn = new ObjectInputStream(codec.compressedInputStream(in))
      Utils.tryWithSafeFinally {
        objIn.readObject()
      } {
        objIn.close()
      }
    }

    val in = new ByteArrayInputStream(bytes, 1, bytes.length - 1)
    bytes(0) match {
      case DIRECT =>
        deserializeObject(in).asInstanceOf[Array[T]]
      case BROADCAST =>
        try {
          // deserialize the Broadcast, pull .value array out of it, and then deserialize that
          val bcast = deserializeObject(in).asInstanceOf[Broadcast[Array[Array[Byte]]]]
          val actualSize = bcast.value.foldLeft(0L)(_ + _.length)
          logInfo(log"Broadcast outputstatuses size =" +
            log" ${MDC(BROADCAST_OUTPUT_STATUS_SIZE, bytes.length)}" +
            log", actual size = ${MDC(BROADCAST_OUTPUT_STATUS_SIZE, actualSize)}")
          val bcastIn = new ChunkedByteBuffer(bcast.value.map(ByteBuffer.wrap)).toInputStream()
          // Important - ignore the DIRECT tag ! Start from offset 1
          bcastIn.skip(1)
          deserializeObject(bcastIn).asInstanceOf[Array[T]]
        } catch {
          case e: IOException =>
            logWarning("Exception encountered during deserializing broadcasted" +
              " output statuses: ", e)
            throw new SparkException("Unable to deserialize broadcasted" +
              " output statuses", e)
        }
      case _ => throw new IllegalArgumentException("Unexpected byte tag = " + bytes(0))
    }
  }

  /**
   * Serialize a set of stale pushed partition indexes into a compact byte array.
   * Uses DataOutputStream for a simple, efficient binary format:
   * [int: count][int: mapIndex1][int: mapIndex2]...
   * This is intentionally lightweight compared to serializeOutputStatuses because
   * the set is typically small (only non-empty during speculation retries).
   */
  def serializeStaleMapIndexes(
      mapIndexes: java.util.HashSet[Int]): Array[Byte] = {
    val out = new ApacheByteArrayOutputStream()
    val dataOut = new DataOutputStream(out)
    Utils.tryWithSafeFinally {
      dataOut.writeInt(mapIndexes.size())
      val iter = mapIndexes.iterator()
      while (iter.hasNext) {
        dataOut.writeInt(iter.next())
      }
    } {
      dataOut.close()
    }
    out.toByteArray
  }

  /**
   * Deserialize a byte array produced by [[serializeStaleMapIndexes]] back into a HashSet.
   */
  def deserializeStaleMapIndexes(bytes: Array[Byte]): java.util.HashSet[Int] = {
    val dupMapIdIn = new DataInputStream(new ByteArrayInputStream(bytes))
    Utils.tryWithSafeFinally {
      val numEntries = dupMapIdIn.readInt()
      val dupSet = new java.util.HashSet[Int]()
      var i = 0
      while (i < numEntries) {
        dupSet.add(dupMapIdIn.readInt())
        i += 1
      }
      dupSet
    } {
      dupMapIdIn.close()
    }
  }

  /**
   * Given an array of map statuses and a range of map output partitions, returns a sequence that,
   * for each block manager ID, lists the shuffle block IDs and corresponding shuffle block sizes
   * stored at that block manager.
   * Note that empty blocks are filtered in the result.
   *
   * If push-based shuffle is enabled and an array of merge statuses is available, prioritize
   * the locations of the merged shuffle partitions over unmerged shuffle blocks.
   *
   * If any of the statuses is null (indicating a missing location due to a failed mapper),
   * throws a FetchFailedException.
   *
   * @param shuffleId Identifier for the shuffle
   * @param startPartition Start of map output partition ID range (included in range)
   * @param endPartition End of map output partition ID range (excluded from range)
   * @param mapStatuses List of map statuses, indexed by map partition index.
   * @param startMapIndex Start Map index.
   * @param endMapIndex End Map index.
   * @param mergeStatuses List of merge statuses, index by reduce ID.
   * @return A sequence of 2-item tuples, where the first item in the tuple is a BlockManagerId,
   *         and the second item is a sequence of (shuffle block id, shuffle block size, map index)
   *         tuples describing the shuffle blocks that are stored at that block manager.
   */
  def convertMapStatuses(
      shuffleId: Int,
      startPartition: Int,
      endPartition: Int,
      mapStatuses: Array[MapStatus],
      startMapIndex : Int,
      endMapIndex: Int,
      mergeStatusesOpt: Option[Array[MergeStatus]] = None): MapSizesByExecutorId = {
    assert (mapStatuses != null)
    val splitsByAddress = new HashMap[BlockManagerId, ListBuffer[(BlockId, Long, Int)]]
    var enableBatchFetch = true
    // Only use MergeStatus for reduce tasks that fetch all map outputs. Since a merged shuffle
    // partition consists of blocks merged in random order, we are unable to serve map index
    // subrange requests. However, when a reduce task needs to fetch blocks from a subrange of
    // map outputs, it usually indicates skewed partitions which push-based shuffle delegates
    // to AQE to handle.
    // TODO: SPARK-35036: Instead of reading map blocks in case of AQE with Push based shuffle,
    // TODO: improve push based shuffle to read partial merged blocks satisfying the start/end
    // TODO: map indexes
    if (mergeStatusesOpt.exists(_.exists(_ != null)) && startMapIndex == 0
      && endMapIndex == mapStatuses.length) {
      enableBatchFetch = false
      logDebug(s"Disable shuffle batch fetch as Push based shuffle is enabled for $shuffleId.")
      val mergeStatuses = mergeStatusesOpt.get
      for (partId <- startPartition until endPartition) {
        val mergeStatus = mergeStatuses(partId)
        if (mergeStatus != null && mergeStatus.totalSize > 0) {
          // If MergeStatus is available for the given partition, add location of the
          // pre-merged shuffle partition for this partition ID. Here we create a
          // ShuffleMergedBlockId to indicate this is a merged shuffle block.
          splitsByAddress.getOrElseUpdate(mergeStatus.location, ListBuffer()) +=
            ((ShuffleMergedBlockId(shuffleId, mergeStatus.shuffleMergeId, partId),
              mergeStatus.totalSize, SHUFFLE_PUSH_MAP_ID))
        }
      }

      // Add location for the mapper shuffle partition blocks
      for ((mapStatus, mapIndex) <- mapStatuses.iterator.zipWithIndex) {
        validateStatus(mapStatus, shuffleId, startPartition)
        for (partId <- startPartition until endPartition) {
          // For the "holes" in this pre-merged shuffle partition, i.e., unmerged mapper
          // shuffle partition blocks, fetch the original map produced shuffle partition blocks
          val mergeStatus = mergeStatuses(partId)
          if (mergeStatus == null || mergeStatus.totalSize == 0 ||
            !mergeStatus.tracker.contains(mapIndex)) {
            val size = mapStatus.getSizeForBlock(partId)
            if (size != 0) {
              splitsByAddress.getOrElseUpdate(mapStatus.location, ListBuffer()) +=
                ((ShuffleBlockId(shuffleId, mapStatus.mapId, partId), size, mapIndex))
            }
          }
        }
      }
    } else {
      // Index the statuses directly, so that the work is proportional to the map index range.
      // The range is clamped to the bounds of mapStatuses; an empty or reversed range is a no-op.
      for (mapIndex <- math.max(startMapIndex, 0) until math.min(endMapIndex, mapStatuses.length)) {
        val status = mapStatuses(mapIndex)
        validateStatus(status, shuffleId, startPartition)
        for (part <- startPartition until endPartition) {
          val size = status.getSizeForBlock(part)
          if (size != 0) {
            splitsByAddress.getOrElseUpdate(status.location, ListBuffer()) +=
              ((ShuffleBlockId(shuffleId, status.mapId, part), size, mapIndex))
          }
        }
      }
    }

    MapSizesByExecutorId(splitsByAddress.iterator, enableBatchFetch)
  }

  /**
   * Given a shuffle ID, a partition ID, an array of map statuses, and bitmap corresponding
   * to either a merged shuffle partition or a merged shuffle partition chunk, identify
   * the metadata about the shuffle partition blocks that are merged into the merged shuffle
   * partition or partition chunk represented by the bitmap.
   *
   * @param shuffleId Identifier for the shuffle
   * @param partitionId The partition ID of the MergeStatus for which we look for the metadata
   *                    of the merged shuffle partition blocks
   * @param mapStatuses List of map statuses, indexed by map ID
   * @param tracker     bitmap containing mapIndexes that belong to the merged block or merged
   *                    block chunk.
   * @return A sequence of 2-item tuples, where the first item in the tuple is a BlockManagerId,
   *         and the second item is a sequence of (shuffle block ID, shuffle block size) tuples
   *         describing the shuffle blocks that are stored at that block manager.
   */
  def getMapStatusesForMergeStatus(
      shuffleId: Int,
      partitionId: Int,
      mapStatuses: Array[MapStatus],
      tracker: RoaringBitmap): Iterator[(BlockManagerId, collection.Seq[(BlockId, Long, Int)])] = {
    assert (mapStatuses != null && tracker != null)
    val splitsByAddress = new HashMap[BlockManagerId, ListBuffer[(BlockId, Long, Int)]]
    for ((status, mapIndex) <- mapStatuses.zipWithIndex) {
      // Only add blocks that are merged
      if (tracker.contains(mapIndex)) {
        MapOutputTracker.validateStatus(status, shuffleId, partitionId)
        splitsByAddress.getOrElseUpdate(status.location, ListBuffer()) +=
          ((ShuffleBlockId(shuffleId, status.mapId, partitionId),
            status.getSizeForBlock(partitionId), mapIndex))
      }
    }
    splitsByAddress.iterator
  }

  def validateStatus(status: ShuffleOutputStatus, shuffleId: Int, partition: Int) : Unit = {
    if (status == null) {
      // scalastyle:off line.size.limit
      val errorMessage = log"Missing an output location for shuffle ${MDC(SHUFFLE_ID, shuffleId)} partition ${MDC(PARTITION_ID, partition)}"
      // scalastyle:on
      logError(errorMessage)
      throw new MetadataFetchFailedException(shuffleId, partition, errorMessage.message)
    }
  }
}
