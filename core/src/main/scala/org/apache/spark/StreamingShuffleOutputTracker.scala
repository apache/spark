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

import java.util.concurrent.{
  CompletableFuture,
  ConcurrentHashMap,
  ConcurrentLinkedQueue,
  ExecutionException,
  LinkedBlockingQueue,
  RejectedExecutionException,
  ScheduledExecutorService,
  ScheduledFuture,
  ThreadPoolExecutor,
  TimeUnit
}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}

import scala.jdk.CollectionConverters._
import scala.reflect.ClassTag
import scala.util.{Failure, Success}
import scala.util.control.NonFatal

import org.apache.spark.internal.{Logging, LogKeys}
import org.apache.spark.internal.config.SHUFFLE_MAPOUTPUT_DISPATCHER_NUM_THREADS
import org.apache.spark.rpc.{RpcCallContext, RpcEndpoint, RpcEndpointRef, RpcEnv}
import org.apache.spark.util.{RpcUtils, ThreadUtils}

/**
 * The driver-side registry for a shuffle's output. A regular shuffle is served by the
 * `MapOutputTrackerMaster`, a pipelined (streaming) shuffle by the
 * `StreamingShuffleOutputTrackerMaster` -- split by dependency type, with no overlap. This is the
 * small common surface the DAGScheduler and ContextCleaner drive polymorphically, so they select
 * the right tracker by shuffle-dependency type (see `DAGScheduler.outputTrackerMaster`) rather than
 * special-casing pipelined shuffles at each call site.
 */
private[spark] trait ShuffleOutputTrackerMaster {
  /**
   * Register a shuffle so its outputs can be tracked. `jobId` is used only by the streaming
   * tracker, `isReliablyStored` only by the `MapOutputTrackerMaster`.
   */
  def registerShuffle(
      shuffleId: Int,
      numMaps: Int,
      numReduces: Int,
      jobId: Int,
      isReliablyStored: Boolean = false): Unit
  /** Whether the given shuffle is registered with this tracker. */
  def containsShuffle(shuffleId: Int): Boolean
  /** Unregister a shuffle and release its tracked state. */
  def unregisterShuffle(shuffleId: Int): Unit
}

private[spark] sealed trait StreamingShuffleTaskLocationTrackerMessage

private[spark] case class UpdateStreamingShuffleTaskLocation(
    shuffleId: Int,
    mapId: Long,
    location: StreamingShuffleTaskLocation)
  extends StreamingShuffleTaskLocationTrackerMessage

private[spark] case class GetAllStreamingShuffleTaskLocations(shuffleId: Int)
  extends StreamingShuffleTaskLocationTrackerMessage

private[spark] case class GetAvailableStreamingShuffleTaskLocations(shuffleId: Int)
  extends StreamingShuffleTaskLocationTrackerMessage

private[spark] case class AwaitAvailableStreamingShuffleTaskLocations(
    shuffleId: Int,
    afterVersion: Long,
    timeoutMs: Long)
  extends StreamingShuffleTaskLocationTrackerMessage

private[spark] case object StopStreamingShuffleOutputTracker
  extends StreamingShuffleTaskLocationTrackerMessage

private[spark] sealed trait StreamingShuffleTaskLocationTrackerMasterMessage

private[spark] case class UpdateStreamingShuffleTaskLocationMasterMessage(
    shuffleId: Int,
    mapId: Long,
    location: StreamingShuffleTaskLocation,
    context: RpcCallContext)
  extends StreamingShuffleTaskLocationTrackerMasterMessage

private[spark] case class GetAllStreamingShuffleTaskLocationsMasterMessage(
    shuffleId: Int,
    context: RpcCallContext)
  extends StreamingShuffleTaskLocationTrackerMasterMessage

private[spark] case class GetAvailableStreamingShuffleTaskLocationsMasterMessage(
  shuffleId: Int,
  context: RpcCallContext)
  extends StreamingShuffleTaskLocationTrackerMasterMessage

private[spark] case class AwaitAvailableStreamingShuffleTaskLocationsMasterMessage(
    shuffleId: Int,
    afterVersion: Long,
    timeoutMs: Long,
    context: RpcCallContext)
  extends StreamingShuffleTaskLocationTrackerMasterMessage

private[spark] case class StreamingShuffleTaskLocation(
    executorId: String,
    host: String,
    port: Int)

private[spark] class StreamingShuffleOutputTrackerMasterEndpoint(
    override val rpcEnv: RpcEnv,
    tracker: StreamingShuffleOutputTrackerMaster,
    conf: SparkConf)
  extends RpcEndpoint
  with Logging {

  logDebug("init") // force eager creation of logger

  override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] = {
    case GetAllStreamingShuffleTaskLocations(shuffleId) =>
      tracker.post(GetAllStreamingShuffleTaskLocationsMasterMessage(shuffleId, context))

    case GetAvailableStreamingShuffleTaskLocations(shuffleId) =>
      tracker.post(GetAvailableStreamingShuffleTaskLocationsMasterMessage(shuffleId, context))

    case AwaitAvailableStreamingShuffleTaskLocations(shuffleId, afterVersion, timeoutMs) =>
      tracker.post(
        AwaitAvailableStreamingShuffleTaskLocationsMasterMessage(
          shuffleId, afterVersion, timeoutMs, context))

    case UpdateStreamingShuffleTaskLocation(
          shuffleId: Int,
          mapId: Long,
          location: StreamingShuffleTaskLocation) =>
      tracker.post(
        UpdateStreamingShuffleTaskLocationMasterMessage(shuffleId, mapId, location, context))

    case StopStreamingShuffleOutputTracker =>
      logInfo(log"StreamingShuffleOutputTrackerMasterEndpoint stopped!")
      // Unregister the endpoint from the Dispatcher BEFORE completing the reply.
      // This avoids a race where the caller (e.g., initializeShuffleManager) is
      // unblocked by context.reply() and tries to register a new endpoint with the
      // same name before this handler has finished unregistering the old one.
      // stop() synchronously calls Dispatcher.stop(self) which removes the endpoint
      // name from the Dispatcher's endpoints map.
      // context.reply() just completes a local Promise (p.success(true)) and has no
      // dependency on the endpoint's registration state, so it is safe to call after
      // stop().
      stop()
      context.reply(true)
  }
}

private[spark] case class ShuffleLocationResponse(
  shuffleTaskLocations: Map[Long, StreamingShuffleTaskLocation],
  numShuffleWriterTasks: Int)

private[spark] case class VersionedShuffleLocationResponse(
    response: ShuffleLocationResponse,
    version: Long)

/**
 * The purpose of this class is to support get task location information for the streaming
 * shuffle. For the streaming shuffle to work, tasks need to figure out what where upstream tasks
 * are located so it can connect to them to get data. The general usage of the APIs are the
 * following
 *   1. The DAGScheduler will call registerShuffle for the tracker running on the driver to
 *      register the shuffle. This is when information like number of mappers will be passed into
 *      the driver.
 *   2. Mapper / Shuffle writer tasks will call registerShuffleWriterTask to
 *      register themselves with the tracker running on the driver and provide the information
 *      about where it is running
 *   3. Reduce / Shuffle reader tasks will call
 *      getAllShuffleWriterTaskLocations to get the location information of all the writers. The
 *      API "getAllShuffleWriterTaskLocations" returns all the writer task locations or nothing at
 *      all. Partial results will not be returned. Shuffle readers should keep polling this API
 *      until it returns a non-empty response.
 */
private[spark] abstract class StreamingShuffleOutputTracker(conf: SparkConf) extends Logging {

  /** Reference to the master endpoint living on the driver. */
  var trackerEndpoint: RpcEndpointRef = _

  /**
   * Send a message to the trackerEndpoint and get its result within a default timeout, or
   * throw a SparkException if this fails.
   */
  protected def askTracker[T: ClassTag](message: Any): T = {
    try {
      trackerEndpoint.askSync[T](message)
    } catch {
      case e: Exception =>
        logError(log"Error communicating with StreamingShuffleOutputTracker", e)
        throw new SparkException("Error communicating with StreamingShuffleOutputTracker", e)
    }
  }

  /** Send a one-way message to the trackerEndpoint, to which we expect it to reply with true. */
  protected def sendTracker(message: Any): Unit = {
    val response = askTracker[Boolean](message)
    if (response != true) {
      throw new SparkException(
        "Error reply received from StreamingShuffleOutputTracker. Expecting true, got " +
          response.toString)
    }
  }

  def unregisterShuffle(shuffleId: Int): Unit = {}

  def stop(): Unit = {}

  /**
   * Register a shuffle writer task (typically mapper task) for a shuffle and provide information
   * about where it is running. Will return false if the register is not completed successfully
   */
  def registerShuffleWriterTask(
      shuffleId: Int,
      mapId: Long,
      location: StreamingShuffleTaskLocation): Boolean

  /**
   * Get all shuffle writer tasks that are part of the shuffle. This API will return None until
   * all shuffle writer task location info is available.
   * @param shuffleId  The id of the shuffle to get the location information about writer tasks
   * @return A map in which the key is the shuffle writer task map id and the value
   *         is the location information of the task.
   */
  def getAllShuffleWriterTaskLocations(
      shuffleId: Int): Option[Map[Long, StreamingShuffleTaskLocation]]

  /**
   * Get the shuffle writer task locations that are currently available for a shuffle. Please note
   * that this function may not return all the shuffle writer locations if not all of them are
   * available. This contrast with the method "getAllShuffleWriterTaskLocations" in which all
   * locations will be returned or none with be returned.
   * @param shuffleId  The id of the shuffle to get the location information about writer tasks
   * @return ShuffleLocationResponse which contains a map shuffle writer task locations and the
   *         total number of shuffle writers to expect.
   */
  def getAvailableShuffleWriterTaskLocations(shuffleId: Int): Option[ShuffleLocationResponse]

  /**
   * Returns available writer task locations and a monotonically increasing registration version
   * for `shuffleId`. When `shuffleId` is registered, fewer than all writers have registered, and
   * the tracker version has not advanced past `afterVersion`, waits up to `timeoutMs` for a
   * writer registration or shuffle unregistration before returning. Returns `None` immediately
   * when `shuffleId` is not registered.
   */
  private[spark] def awaitAvailableShuffleWriterTaskLocations(
      shuffleId: Int,
      afterVersion: Long,
      timeoutMs: Long): Option[VersionedShuffleLocationResponse] = {
    getAvailableShuffleWriterTaskLocations(shuffleId) match {
      case Some(response) =>
        val size = response.shuffleTaskLocations.size
        if (size < response.numShuffleWriterTasks && size.toLong <= afterVersion &&
            timeoutMs > 0L) {
          Thread.sleep(math.min(timeoutMs, 10L))
        }
        Some(VersionedShuffleLocationResponse(response, size.toLong))
      case None =>
        None
    }
  }
}

private[spark] case class StreamingShuffleInfo(numMaps: Int, numReduces: Int, jobId: Int)

private[spark] class StreamingShuffleOutputTrackerMaster(conf: SparkConf)
  extends StreamingShuffleOutputTracker(conf) with ShuffleOutputTrackerMaster {

  private final class LocationWatch(
      val afterVersion: Long,
      val future: CompletableFuture[Option[VersionedShuffleLocationResponse]]) {
    private val claimed = new AtomicBoolean(false)
    @volatile var timeoutTask: ScheduledFuture[_] = _

    def complete(result: Option[VersionedShuffleLocationResponse]): Unit = {
      if (claimed.compareAndSet(false, true)) {
        val task = timeoutTask
        if (task != null) {
          task.cancel(false)
        }
        future.complete(result)
      }
    }
  }

  private final class ShuffleLocationsState {
    val locations = new ConcurrentHashMap[Long, StreamingShuffleTaskLocation]()
    val version = new AtomicLong(0L)
    val watches = new ConcurrentLinkedQueue[LocationWatch]()

    def completeAllWatches(result: Option[VersionedShuffleLocationResponse]): Unit = {
      var watch = watches.poll()
      while (watch != null) {
        watch.complete(result)
        watch = watches.poll()
      }
    }
  }

  // Per-shuffle writer locations, monotonic registration version, and parked async watches.
  private val taskLocations = new ConcurrentHashMap[Int, ShuffleLocationsState]()

  private val shuffleInfos = new ConcurrentHashMap[Int, StreamingShuffleInfo]()

  private val isStopped = new AtomicBoolean(false)
  private val watchTimeoutSchedulerLock = new Object
  @volatile private var watchTimeoutScheduler: ScheduledExecutorService = _

  private val trackerMasterMessages =
    new LinkedBlockingQueue[StreamingShuffleTaskLocationTrackerMasterMessage]

  // Thread pool used for handling map output status requests. This is a separate thread pool
  // to ensure we don't block the normal dispatcher threads.
  private val threadpool: ThreadPoolExecutor = {
    val numThreads = conf.get(SHUFFLE_MAPOUTPUT_DISPATCHER_NUM_THREADS)
    val pool =
      ThreadUtils.newDaemonFixedThreadPool(numThreads, "streaming-shuffle-location-dispatcher")
    for (i <- 0 until numThreads) {
      pool.execute(new MessageLoop)
    }
    pool
  }

  override def registerShuffle(
      shuffleId: Int,
      numMaps: Int,
      numReduces: Int,
      jobId: Int,
      isReliablyStored: Boolean): Unit = {
    logInfo(log"Registering shuffleId ${MDC(LogKeys.SHUFFLE_ID, shuffleId)} with ${
      MDC(LogKeys.NUM_MAPPERS, numMaps)} mappers and ${
      MDC(LogKeys.NUM_REDUCERS, numReduces)} reducers")
    if (shuffleInfos.putIfAbsent(
        shuffleId, StreamingShuffleInfo(numMaps, numReduces, jobId)) != null) {
      throw new IllegalArgumentException(s"Shuffle ID $shuffleId registered twice")
    }
  }

  override def containsShuffle(shuffleId: Int): Boolean = shuffleInfos.containsKey(shuffleId)

  // for testing purposes
  private[spark] def getShuffleInfo(shuffleId: Int): Option[StreamingShuffleInfo] = {
    Option(shuffleInfos.get(shuffleId))
  }

  // for testing purposes -- size of the per-shuffle taskLocations map, used to assert
  // the absence of orphan entries left behind by a register/unregister race.
  private[spark] def numShufflesWithTaskLocations: Int = taskLocations.size()

  override def unregisterShuffle(shuffleId: Int): Unit = {
    logInfo(log"Unregistering shuffleId ${MDC(LogKeys.SHUFFLE_ID, shuffleId)}")

    if (!shuffleInfos.containsKey(shuffleId)) {
      logWarning(log"Attempting to unregister a shuffle with id ${
        MDC(LogKeys.SHUFFLE_ID, shuffleId)} that hasn't been registered")
    }
    // Order matters here: remove from shuffleInfos BEFORE taskLocations.
    //
    // A concurrent registerShuffleWriterTask installs into taskLocations from inside a
    // compute() lambda that holds ConcurrentHashMap's per-key bucket lock. Our
    // taskLocations.remove below acquires the same lock, so the two operations are
    // strictly serialized for the same shuffleId. The lambda re-reads
    // shuffleInfos.containsKey, with two possible outcomes:
    //   - If that read happens after our shuffleInfos.remove, the lambda returns existing,
    //     installing no new entry and leaving any prior state and parked watches intact for our
    //     taskLocations.remove below to clear and drain.
    //   - If that read happens before our shuffleInfos.remove, the lambda installs the
    //     entry, but our taskLocations.remove then runs strictly after the lambda
    //     releases the bucket lock and clears the entry.
    // Either way, no orphan remains. See registerShuffleWriterTask.
    shuffleInfos.remove(shuffleId)
    val removed = taskLocations.remove(shuffleId)
    if (removed != null) {
      removed.completeAllWatches(None)
    }
  }

  def post(message: StreamingShuffleTaskLocationTrackerMasterMessage): Unit = {
    trackerMasterMessages.offer(message)
  }

  /** Message loop used for dispatching messages. */
  private class MessageLoop extends Runnable {

    override def run(): Unit = {
      try {
        while (true) {
          try {
            val data = trackerMasterMessages.take()
            if (data == PoisonPill) {
              // Put PoisonPill back so that other MessageLoops can see it.
              trackerMasterMessages.offer(PoisonPill)
              return
            }

            data match {
              case GetAllStreamingShuffleTaskLocationsMasterMessage(shuffleId, context) =>
                val ret = getAllShuffleWriterTaskLocations(shuffleId)
                context.reply(ret)

              case GetAvailableStreamingShuffleTaskLocationsMasterMessage(shuffleId, context) =>
                val ret = getAvailableShuffleWriterTaskLocations(shuffleId)
                context.reply(ret)

              case AwaitAvailableStreamingShuffleTaskLocationsMasterMessage(
                    shuffleId,
                    afterVersion,
                    timeoutMs,
                    context) =>
                watchAvailableLocations(shuffleId, afterVersion, timeoutMs).whenComplete {
                  (ret, err) =>
                    if (err != null) {
                      context.sendFailure(err)
                    } else {
                      context.reply(ret)
                    }
                }

              case UpdateStreamingShuffleTaskLocationMasterMessage(
                    shuffleId,
                    mapId,
                    location,
                    context) =>
                context.reply(registerShuffleWriterTask(shuffleId, mapId, location))

            }
          } catch {
            case NonFatal(e) => logError(log"${MDC(LogKeys.ERROR, e.getMessage)}", e)
          }
        }
      } catch {
        case ie: InterruptedException => // exit
      }
    }
  }

  /** A poison endpoint that indicates MessageLoop should exit its message loop. */
  private val PoisonPill =
    GetAllStreamingShuffleTaskLocationsMasterMessage(-99, null)

  override def registerShuffleWriterTask(
      shuffleId: Int,
      mapId: Long,
      location: StreamingShuffleTaskLocation): Boolean = {
    if (!shuffleInfos.containsKey(shuffleId)) {
      logWarning(
        log"Attempting to register shuffle writer task for shuffle with id ${
          MDC(LogKeys.SHUFFLE_ID, shuffleId)} that hasn't been registered. Map id ${
          MDC(LogKeys.MAP_ID, mapId)} location ${MDC(LogKeys.TASK_LOCATION, location)}")
      return false
    }
    // Re-check shuffleInfos from inside the compute lambda to make register/unregister
    // concurrency-safe. The lambda runs under ConcurrentHashMap's per-key bucket lock,
    // which serializes with unregisterShuffle's taskLocations.remove. Together with
    // unregisterShuffle's (shuffleInfos.remove, then taskLocations.remove) ordering,
    // any concurrent unregisterShuffle ends with no orphan entry in taskLocations:
    //   - If the lambda observes the already-cleared shuffleInfos, it returns existing,
    //     installing nothing new and leaving any prior state for taskLocations.remove to drain.
    //   - If the lambda observes shuffleInfos still present, it installs the entry, and
    //     the matching unregisterShuffle's taskLocations.remove (which had to wait for
    //     this bucket lock) clears it strictly after.
    var registered = true
    var completedWatches: java.util.ArrayList[LocationWatch] = null
    var snapshot: Option[VersionedShuffleLocationResponse] = null
    taskLocations.compute(
      shuffleId,
      (_: Int, existing: ShuffleLocationsState) => {
        val info = shuffleInfos.get(shuffleId)
        if (info == null) {
          registered = false
          existing
        } else {
          val state = if (existing == null) new ShuffleLocationsState() else existing
          state.locations.put(mapId, location)
          val newVersion = state.version.incrementAndGet()
          if (!state.watches.isEmpty) {
            snapshot = Some(VersionedShuffleLocationResponse(
              ShuffleLocationResponse(state.locations.asScala.toMap, info.numMaps),
              newVersion))
            completedWatches = new java.util.ArrayList[LocationWatch]()
            val it = state.watches.iterator()
            while (it.hasNext) {
              val w = it.next()
              if (w.afterVersion < newVersion) {
                it.remove()
                completedWatches.add(w)
              }
            }
          }
          state
        }
      })
    if (!registered) {
      logWarning(
        log"Shuffle ${MDC(LogKeys.SHUFFLE_ID, shuffleId)} was unregistered " +
          log"during registration of writer task ${MDC(LogKeys.MAP_ID, mapId)}")
    } else if (completedWatches != null) {
      completedWatches.forEach(_.complete(snapshot))
    }
    registered
  }

  override def getAllShuffleWriterTaskLocations(
      shuffleId: Int): Option[Map[Long, StreamingShuffleTaskLocation]] = {
    val shuffleInfo = shuffleInfos.get(shuffleId)
    if (shuffleInfo == null) {
      logWarning(log"Attempting to get shuffle writer task location information " +
        log"for shuffle with id ${MDC(LogKeys.SHUFFLE_ID, shuffleId)} that hasn't been registered.")
      return None
    }

    val state = taskLocations.get(shuffleId)
    if (state == null) {
      return if (shuffleInfo.numMaps == 0) Some(Map.empty) else None
    }

    // only return the mapper task location information if all mappers have registered
    if (shuffleInfo.numMaps == state.locations.size()) {
      Some(state.locations.asScala.toMap)
    } else {
      None
    }
  }

  override def stop(): Unit = {
    isStopped.set(true)
    val scheduler = watchTimeoutSchedulerLock.synchronized {
      val s = watchTimeoutScheduler
      watchTimeoutScheduler = null
      s
    }
    if (scheduler != null) {
      scheduler.shutdownNow()
      scheduler.awaitTermination(5, TimeUnit.SECONDS)
    }
    taskLocations.values().forEach(_.completeAllWatches(None))
    trackerMasterMessages.offer(PoisonPill)
    threadpool.shutdown()
    threadpool.awaitTermination(5, TimeUnit.SECONDS)
    if (trackerEndpoint != null) {
      try {
        sendTracker(StopStreamingShuffleOutputTracker)
      } catch {
        case e: SparkException =>
          logError(log"Could not tell tracker we are stopping.", e)
      }
      trackerEndpoint = null
    }
  }

  private def logMissingShuffleForAvailableLocations(shuffleId: Int): Unit = {
    logWarning(log"Attempting to get shuffle writer task location information for " +
      log"shuffle with id ${MDC(LogKeys.SHUFFLE_ID, shuffleId)} that hasn't been registered.")
  }

  private def getVersionedAvailableLocations(
      shuffleId: Int,
      logMissing: Boolean = true): Option[VersionedShuffleLocationResponse] = {
    if (!shuffleInfos.containsKey(shuffleId)) {
      if (logMissing) {
        logMissingShuffleForAvailableLocations(shuffleId)
      }
      return None
    }
    // Capture locations and version together under taskLocations's per-key bucket lock so a
    // racing writer registration cannot advance the returned version ahead of its map snapshot.
    var snapshot: Option[VersionedShuffleLocationResponse] = null
    taskLocations.computeIfPresent(
      shuffleId,
      (_: Int, state: ShuffleLocationsState) => {
        val info = shuffleInfos.get(shuffleId)
        if (info != null) {
          snapshot = Some(VersionedShuffleLocationResponse(
            ShuffleLocationResponse(state.locations.asScala.toMap, info.numMaps),
            state.version.get()))
        }
        state
      })
    if (snapshot != null) {
      snapshot
    } else {
      val shuffleInfo = shuffleInfos.get(shuffleId)
      if (shuffleInfo == null) {
        if (logMissing) {
          logMissingShuffleForAvailableLocations(shuffleId)
        }
        None
      } else {
        Some(VersionedShuffleLocationResponse(
          ShuffleLocationResponse(Map.empty, shuffleInfo.numMaps),
          0L))
      }
    }
  }

  override def getAvailableShuffleWriterTaskLocations(
      shuffleId: Int): Option[ShuffleLocationResponse] = {
    getVersionedAvailableLocations(shuffleId).map(_.response)
  }

  private def getOrCreateWatchTimeoutScheduler(): Option[ScheduledExecutorService] = {
    if (isStopped.get()) return None
    val current = watchTimeoutScheduler
    if (current != null) return Some(current)
    watchTimeoutSchedulerLock.synchronized {
      if (isStopped.get()) {
        None
      } else {
        if (watchTimeoutScheduler == null) {
          watchTimeoutScheduler = ThreadUtils.newDaemonSingleThreadScheduledExecutor(
            "streaming-shuffle-location-watch-timeout")
        }
        Some(watchTimeoutScheduler)
      }
    }
  }

  private def scheduleWatchTimeout(
      shuffleId: Int,
      state: ShuffleLocationsState,
      watch: LocationWatch,
      timeoutMs: Long): Unit = {
    getOrCreateWatchTimeoutScheduler() match {
      case Some(scheduler) =>
        try {
          watch.timeoutTask = scheduler.schedule(
            new Runnable {
              override def run(): Unit = {
                state.watches.remove(watch)
                watch.complete(getVersionedAvailableLocations(shuffleId, logMissing = false))
              }
            },
            timeoutMs,
            TimeUnit.MILLISECONDS)
          if (isStopped.get()) {
            state.watches.remove(watch)
            watch.complete(None)
          }
        } catch {
          case _: RejectedExecutionException =>
            state.watches.remove(watch)
            watch.complete(getVersionedAvailableLocations(shuffleId, logMissing = false))
        }
      case None =>
        state.watches.remove(watch)
        watch.complete(getVersionedAvailableLocations(shuffleId, logMissing = false))
    }
  }

  private[spark] def watchAvailableLocations(
      shuffleId: Int,
      afterVersion: Long,
      timeoutMs: Long): CompletableFuture[Option[VersionedShuffleLocationResponse]] = {
    if (!shuffleInfos.containsKey(shuffleId) || timeoutMs <= 0L || isStopped.get()) {
      return CompletableFuture.completedFuture(getVersionedAvailableLocations(shuffleId))
    }
    var immediate: Option[VersionedShuffleLocationResponse] = null
    var parkedWatch: LocationWatch = null
    var parkedState: ShuffleLocationsState = null
    taskLocations.compute(
      shuffleId,
      (_: Int, existing: ShuffleLocationsState) => {
        val info = shuffleInfos.get(shuffleId)
        if (info == null) {
          immediate = None
          existing
        } else {
          val currentVersion = if (existing == null) 0L else existing.version.get()
          val currentSize = if (existing == null) 0 else existing.locations.size()
          if (currentVersion > afterVersion || currentSize >= info.numMaps || isStopped.get()) {
            val locMap = if (existing == null) {
              Map.empty[Long, StreamingShuffleTaskLocation]
            } else {
              existing.locations.asScala.toMap
            }
            immediate = Some(VersionedShuffleLocationResponse(
              ShuffleLocationResponse(locMap, info.numMaps), currentVersion))
            existing
          } else {
            val state = if (existing == null) new ShuffleLocationsState() else existing
            parkedWatch = new LocationWatch(
              afterVersion,
              new CompletableFuture[Option[VersionedShuffleLocationResponse]]())
            state.watches.add(parkedWatch)
            parkedState = state
            state
          }
        }
      })
    if (parkedWatch == null) {
      if (immediate.isEmpty) {
        logMissingShuffleForAvailableLocations(shuffleId)
      }
      CompletableFuture.completedFuture(immediate)
    } else {
      scheduleWatchTimeout(shuffleId, parkedState, parkedWatch, timeoutMs)
      parkedWatch.future
    }
  }

  override private[spark] def awaitAvailableShuffleWriterTaskLocations(
      shuffleId: Int,
      afterVersion: Long,
      timeoutMs: Long): Option[VersionedShuffleLocationResponse] = {
    try {
      watchAvailableLocations(shuffleId, afterVersion, timeoutMs).get()
    } catch {
      case e: ExecutionException if e.getCause != null =>
        throw e.getCause
    }
  }
}

private[spark] class StreamingShuffleOutputTrackerWorker(conf: SparkConf)
  extends StreamingShuffleOutputTracker(conf) {

  private val defaultAskTimeoutMs = RpcUtils.askRpcTimeout(conf).duration.toMillis
  private val maxCachedShuffles = 256

  // Bounded per-executor cache of the newest writer-location snapshot per shuffleId so lagging
  // or later-scheduled readers on the same executor catch up from memory without extra RPCs.
  private val snapshotCacheLock = new Object
  private val latestSnapshots =
    new java.util.LinkedHashMap[Int, VersionedShuffleLocationResponse](16, 0.75f, false) {
      override def removeEldestEntry(
          eldest: java.util.Map.Entry[Int, VersionedShuffleLocationResponse]): Boolean = {
        size() > maxCachedShuffles
      }
    }

  // Coalesce concurrent reader waits on the same executor for the same (shuffleId, afterVersion)
  // into a single in-flight RPC to the driver. Guarded by snapshotCacheLock together with
  // latestSnapshots so unregisterShuffle can atomically evict cached state and invalidate any
  // in-flight watch before its reply callback can re-populate latestSnapshots.
  private val inFlightLocationWatches = new java.util.HashMap[
    (Int, Long),
    CompletableFuture[Option[VersionedShuffleLocationResponse]]]()

  private[spark] def numCachedShuffles: Int = snapshotCacheLock.synchronized {
    latestSnapshots.size()
  }

  private def evictSnapshot(shuffleId: Int): Unit = {
    snapshotCacheLock.synchronized {
      latestSnapshots.remove(shuffleId)
      inFlightLocationWatches.keySet().removeIf(_._1 == shuffleId)
    }
  }

  override def unregisterShuffle(shuffleId: Int): Unit = {
    evictSnapshot(shuffleId)
  }

  override def stop(): Unit = {
    snapshotCacheLock.synchronized {
      latestSnapshots.clear()
      inFlightLocationWatches.clear()
    }
  }

  override def registerShuffleWriterTask(
      shuffleId: Int,
      mapId: Long,
      location: StreamingShuffleTaskLocation): Boolean = {
    val registered =
      askTracker[Boolean](UpdateStreamingShuffleTaskLocation(shuffleId, mapId, location))
    if (!registered) {
      evictSnapshot(shuffleId)
    }
    registered
  }

  override def getAllShuffleWriterTaskLocations(
      shuffleId: Int): Option[Map[Long, StreamingShuffleTaskLocation]] = {
    askTracker[Option[Map[Long, StreamingShuffleTaskLocation]]](
      GetAllStreamingShuffleTaskLocations(shuffleId))
  }

  override def getAvailableShuffleWriterTaskLocations(
      shuffleId: Int): Option[ShuffleLocationResponse] = {
    val resp = askTracker[Option[ShuffleLocationResponse]](
      GetAvailableStreamingShuffleTaskLocations(shuffleId))
    if (resp.isEmpty) {
      evictSnapshot(shuffleId)
    }
    resp
  }

  override private[spark] def awaitAvailableShuffleWriterTaskLocations(
      shuffleId: Int,
      afterVersion: Long,
      timeoutMs: Long): Option[VersionedShuffleLocationResponse] = {
    var targetAfterVersion = afterVersion
    var key: (Int, Long) = null
    var createdFuture: CompletableFuture[Option[VersionedShuffleLocationResponse]] = null
    val sharedFuture: CompletableFuture[Option[VersionedShuffleLocationResponse]] =
      snapshotCacheLock.synchronized {
        // Serving from latestSnapshots assumes writer locations are write-once per
        // (shuffleId, mapId): once a cached snapshot already contains all writers, a new reader
        // stops polling without re-checking the driver for in-place mapId overwrites, which the
        // scheduler does not perform without unregistering the shuffle.
        val cached = latestSnapshots.get(shuffleId)
        if (cached != null &&
            (cached.version > afterVersion ||
              (cached.response.numShuffleWriterTasks == 0 && afterVersion <= 0L))) {
          return Some(cached)
        }
        targetAfterVersion = if (cached != null) {
          math.max(afterVersion, cached.version)
        } else {
          afterVersion
        }
        key = (shuffleId, targetAfterVersion)
        val existing = inFlightLocationWatches.get(key)
        if (existing != null) {
          existing
        } else {
          val f = new CompletableFuture[Option[VersionedShuffleLocationResponse]]()
          inFlightLocationWatches.put(key, f)
          createdFuture = f
          f
        }
      }
    val effectiveTimeoutMs =
      math.min(math.max(0L, timeoutMs), math.max(0L, defaultAskTimeoutMs / 2))
    if (createdFuture != null) {
      try {
        val rpcFuture = trackerEndpoint.ask[Option[VersionedShuffleLocationResponse]](
          AwaitAvailableStreamingShuffleTaskLocations(
            shuffleId, targetAfterVersion, effectiveTimeoutMs))
        rpcFuture.onComplete {
          case Success(value) =>
            snapshotCacheLock.synchronized {
              if (inFlightLocationWatches.remove(key, createdFuture)) {
                value match {
                  case Some(snapshot) =>
                    val prev = latestSnapshots.get(shuffleId)
                    if (prev == null || snapshot.version >= prev.version) {
                      latestSnapshots.put(shuffleId, snapshot)
                    }
                  case None =>
                    latestSnapshots.remove(shuffleId)
                    inFlightLocationWatches.keySet().removeIf(_._1 == shuffleId)
                }
              }
            }
            createdFuture.complete(value)
          case Failure(e) =>
            snapshotCacheLock.synchronized {
              inFlightLocationWatches.remove(key, createdFuture)
            }
            logError(log"Error communicating with StreamingShuffleOutputTracker", e)
            createdFuture.completeExceptionally(
              new SparkException("Error communicating with StreamingShuffleOutputTracker", e))
        }(ThreadUtils.sameThread)
      } catch {
        case NonFatal(e) =>
          snapshotCacheLock.synchronized {
            inFlightLocationWatches.remove(key, createdFuture)
          }
          logError(log"Error communicating with StreamingShuffleOutputTracker", e)
          createdFuture.completeExceptionally(
            new SparkException("Error communicating with StreamingShuffleOutputTracker", e))
      }
    }
    try {
      sharedFuture.get()
    } catch {
      case e: ExecutionException if e.getCause != null =>
        throw e.getCause
    }
  }
}

private[spark] object StreamingShuffleOutputTracker extends Logging {
  val ENDPOINT_NAME = "StreamingShuffleOutputTracker"
}
