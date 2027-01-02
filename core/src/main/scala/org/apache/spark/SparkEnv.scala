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

import java.io.File
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicReference

import scala.collection.concurrent
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Properties

import com.google.common.base.Preconditions
import com.google.common.cache.CacheBuilder
import org.apache.hadoop.conf.Configuration

import org.apache.spark.annotation.DeveloperApi
import org.apache.spark.api.python.{PythonWorker, PythonWorkerFactory, PythonWorkerHandle}
import org.apache.spark.broadcast.BroadcastManager
import org.apache.spark.executor.ExecutorBackend
import org.apache.spark.internal.{config, Logging}
import org.apache.spark.internal.LogKeys
import org.apache.spark.internal.config._
import org.apache.spark.memory.{MemoryManager, UnifiedMemoryManager}
import org.apache.spark.metrics.{MetricsSystem, MetricsSystemInstances}
import org.apache.spark.network.netty.{NettyBlockTransferService, SparkTransportConf}
import org.apache.spark.network.shuffle.ExternalBlockStoreClient
import org.apache.spark.rpc.{RpcEndpoint, RpcEndpointRef, RpcEnv}
import org.apache.spark.scheduler.{LiveListenerBus, OutputCommitCoordinator}
import org.apache.spark.scheduler.OutputCommitCoordinator.OutputCommitCoordinatorEndpoint
import org.apache.spark.security.CryptoStreamUtils
import org.apache.spark.serializer.{JavaSerializer, Serializer, SerializerManager}
import org.apache.spark.shuffle.{BlockingShuffleManager, PipelinedShuffleManager}
import org.apache.spark.shuffle.{ShuffleBlockResolver, ShuffleManager}
import org.apache.spark.shuffle.streaming.MultiShuffleManager
import org.apache.spark.storage._
import org.apache.spark.udf.worker.UDFWorkerSpecification
import org.apache.spark.udf.worker.core.{UDFDispatcherFactory, UDFDispatcherManager,
  WorkerDispatcher, WorkerLogger}
import org.apache.spark.util.{RpcUtils, Utils}
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.SparkUDFWorkerLogger

/**
 * :: DeveloperApi ::
 * Holds all the runtime environment objects for a running Spark instance (either master or worker),
 * including the serializer, RpcEnv, block manager, map output tracker, etc. Currently
 * Spark code finds the SparkEnv through a global variable, so all the threads can access the same
 * SparkEnv. It can be accessed by SparkEnv.get (e.g. after creating a SparkContext).
 */
@DeveloperApi
class SparkEnv (
    val executorId: String,
    private[spark] val rpcEnv: RpcEnv,
    val serializer: Serializer,
    val closureSerializer: Serializer,
    val serializerManager: SerializerManager,
    val mapOutputTracker: MapOutputTracker,
    val broadcastManager: BroadcastManager,
    val blockManager: BlockManager,
    val securityManager: SecurityManager,
    val metricsSystem: MetricsSystem,
    val outputCommitCoordinator: OutputCommitCoordinator,
    val conf: SparkConf) extends Logging {

  // The two shuffle managers are peers keyed by kind, not a default and an override: a shuffle is
  // routed to one or the other by its dependency type via `shuffleManagerFor`, so neither is ever
  // installed "behind" the other.
  //
  // The blocking manager (spark.shuffle.manager) serves all regular, materialized shuffles and owns
  // block-by-id resolution. It is always a BlockingShuffleManager -- initializeShuffleManager
  // rejects a non-blocking manager in this slot -- so block-resolution has a single, well-typed
  // source. We initialize it later in SparkContext and Executor to allow user jars to define custom
  // ShuffleManagers.
  @volatile private var _blockingShuffleManager: BlockingShuffleManager = _

  // The pipelined manager (spark.shuffle.manager.incremental) serves pipelined
  // (incrementally-readable) shuffle dependencies. It defaults to the built-in
  // StreamingShuffleManager -- just as the blocking manager defaults to sort -- and is always a
  // PipelinedShuffleManager (initializeShuffleManager rejects a blocking manager in this slot), so
  // its output is never expected to be reachable through the block-manager resolver. Like the
  // blocking manager, it is initialized later in SparkContext and Executor to allow user jars.
  @volatile private var _pipelinedShuffleManager: PipelinedShuffleManager = _

  // Latch to signal when the ShuffleManager has been initialized.
  // Used to allow callers to wait for initialization.
  private val shuffleManagerInitLatch = new CountDownLatch(1)

  /**
   * The `BlockingShuffleManager` (configured by spark.shuffle.manager), which serves all regular,
   * materialized shuffle dependencies and owns block-by-id resolution. Use this when the intent is
   * specifically the blocking manager -- e.g. inspecting its concrete type. To serve a specific
   * shuffle's reads/writes, use `shuffleManagerFor`, which routes by dependency type; to resolve a
   * block by id, use `shuffleBlockResolver`.
   */
  private[spark] def blockingShuffleManager: BlockingShuffleManager = _blockingShuffleManager

  /**
   * The `PipelinedShuffleManager` (configured by spark.shuffle.manager.incremental, defaulting to
   * the built-in streaming manager) that serves pipelined shuffle dependencies. A pipelined shuffle
   * is read incrementally and served out-of-band, so this manager never provides a
   * `ShuffleBlockResolver` of its own.
   */
  private[spark] def pipelinedShuffleManager: PipelinedShuffleManager = _pipelinedShuffleManager

  /**
   * The `ShuffleBlockResolver` used to resolve shuffle blocks by id (reads, push-merge, and
   * decommission migration), or `None` before the shuffle manager is initialized. Block resolution
   * is only ever needed for regular, materialized shuffles, so it always comes from the blocking
   * manager (the only manager that produces block-manager-addressed blocks); a pipelined shuffle is
   * served out-of-band and never resolved here. Callers that only need to resolve a block should
   * use this rather than reaching through a `ShuffleManager`.
   */
  private[spark] def shuffleBlockResolver: Option[ShuffleBlockResolver] =
    Option(_blockingShuffleManager).map(_.shuffleBlockResolver)

  /**
   * Retained for binary compatibility; returns the blocking manager. Prefer `shuffleManagerFor`
   * (route a shuffle by its dependency) or `blockingShuffleManager` (the blocking manager
   * explicitly), so the routing decision is explicit at the call site.
   */
  @deprecated("use shuffleManagerFor(dependency) to route a shuffle by type, or " +
    "blockingShuffleManager for the blocking manager explicitly", "4.3.0")
  def shuffleManager: ShuffleManager = _blockingShuffleManager

  /**
   * The `ShuffleManager` that serves the given shuffle, chosen by dependency type: a
   * [[PipelinedShuffleDependency]] is served by the pipelined manager
   * (spark.shuffle.manager.incremental, defaulting to the built-in streaming manager), every other
   * [[ShuffleDependency]] by the blocking manager (spark.shuffle.manager). This is the single
   * routing point for shuffle I/O; the decision is a pure function of the dependency, so the driver
   * (at `registerShuffle`) and every executor (at `getWriter` / `getReader`) agree without any
   * shared routing state or config re-read -- the dependency (a serialized field, deterministic on
   * driver and executors) is always in hand at these sites, so no shuffleId -> manager tracking is
   * needed.
   *
   * Whether a job may use a pipelined dependency at all is a separate, scheduler-level decision
   * (see the fail-fast checks in `DAGScheduler`); this method only picks the implementation.
   */
  private[spark] def shuffleManagerFor(dependency: ShuffleDependency[_, _, _]): ShuffleManager =
    dependency match {
      case _: PipelinedShuffleDependency[_, _, _] =>
        _pipelinedShuffleManager
      case _ => _blockingShuffleManager
    }

  /**
   * Unregisters the shuffle from every configured manager (default and, if present, incremental).
   * Used by the `RemoveShuffle` cleanup path, which holds only a shuffleId and cannot know which
   * manager owns it -- and must reach the owning manager on every node, including one that never
   * performed this shuffle's I/O. Notifying all managers is safe: `unregisterShuffle` for an
   * unknown id is a no-op. Returns true if any manager reports it removed metadata; false if no
   * manager is initialized yet (a RemoveShuffle can arrive before the deferred init runs).
   */
  private[spark] def unregisterShuffleFromAllManagers(shuffleId: Int): Boolean = {
    // Both managers are null until initializeShuffleManager runs (deferred to allow user jars), so
    // guard them; a RemoveShuffle before init is a no-op, as it was before routing.
    val blockingResult =
      _blockingShuffleManager != null && _blockingShuffleManager.unregisterShuffle(shuffleId)
    // OR the pipelined result in without short-circuiting, so both are always notified.
    val pipelinedResult =
      _pipelinedShuffleManager != null && _pipelinedShuffleManager.unregisterShuffle(shuffleId)
    blockingResult || pipelinedResult
  }

  /**
   * Wait for the ShuffleManager to be initialized within the specified timeout.
   *
   * @param timeoutMs Maximum time to wait in milliseconds
   * @return true if the ShuffleManager was initialized within the timeout, false otherwise
   */
  private[spark] def waitForShuffleManagerInit(timeoutMs: Long): Boolean = {
    shuffleManagerInitLatch.await(timeoutMs, TimeUnit.MILLISECONDS)
  }

  /**
   * Check if the ShuffleManager has been initialized.
   *
   * @return true if the ShuffleManager is initialized, false otherwise
   */
  private[spark] def isShuffleManagerInitialized: Boolean = {
    _blockingShuffleManager != null
  }

  // We initialize the MemoryManager later in SparkContext after DriverPlugin is loaded
  // to allow the plugin to overwrite executor memory configurations
  private var _memoryManager: MemoryManager = _

  def memoryManager: MemoryManager = _memoryManager

  @volatile private[spark] var isStopped = false

  /**
   * A key for PythonWorkerFactory cache.
   * @param pythonExec The python executable to run the Python worker.
   * @param workerModule The worker module to be called in the worker, e.g., "pyspark.worker".
   * @param daemonModule The daemon module name to reuse the worker, e.g., "pyspark.daemon".
   * @param envVars The environment variables for the worker.
   */
  private case class PythonWorkersKey(
      pythonExec: String,
      workerModule: String,
      daemonModule: String,
      envVars: Map[String, String]) {
    /** Whether the workers' environment carries `sessionUUID`, see [[releasePythonWorkers]]. */
    def belongsToSession(sessionUUID: String): Boolean =
      envVars.get("SPARK_JOB_ARTIFACT_UUID").contains(sessionUUID) ||
        envVars.get("PYSPARK_SPARK_SESSION_UUID").contains(sessionUUID)
  }
  private val pythonWorkers = mutable.HashMap[PythonWorkersKey, PythonWorkerFactory]()

  /**
   * :: Experimental ::
   * Dispatcher factory to generate UDF worker dispatchers
   * using the new UDF framework proposed in SPARK-55278.
   * Initialized on first use via [[getExternalUDFDispatcher]].
   */
  // Guarded by this SparkEnv's monitor, together with isStopped.
  private var udfDispatcherManager: Option[UDFDispatcherManager] = None

  /**
   * Builds the factory for this env. Overridable from tests so the shutdown race
   * can be exercised without a user-supplied class name.
   */
  private[spark] def createUDFDispatcherFactory(): UDFDispatcherFactory = {
    SparkEnv.resolveUDFDispatcherFactory()
  }

  private def createUDFDispatcherManager(): UDFDispatcherManager = {
    new UDFDispatcherManager(createUDFDispatcherFactory(), new SparkUDFWorkerLogger())
  }

  /**
   * :: Experimental ::
   * Returns the [[WorkerDispatcher]] for the given worker
   * specification via the [[UDFDispatcherManager]].
   */
  private[spark] def getExternalUDFDispatcher(
      workerSpec: UDFWorkerSpecification): WorkerDispatcher = {
    val manager = synchronized {
      if (isStopped) {
        throw new IllegalStateException("SparkEnv is stopped")
      }
      udfDispatcherManager.getOrElse {
        val created = createUDFDispatcherManager()
        udfDispatcherManager = Some(created)
        created
      }
    }
    manager.getDispatcher(workerSpec)
  }

  // A general, soft-reference map for metadata needed during HadoopRDD split computation
  // (e.g., HadoopFileRDD uses this to cache JobConfs and InputFormats).
  private[spark] val hadoopJobMetadata =
    CacheBuilder.newBuilder().maximumSize(1000).softValues().build[String, AnyRef]().asMap()

  private[spark] var driverTmpDir: Option[String] = None

  // Whether globalPythonModulesDirectory was made, so that stop() does not make it.
  @volatile private var globalPythonModulesDirectoryMade = false

  /**
   * SPARK-62000: A directory that holds copies of the Python modules that the application was
   * started with, for the Python workers of the sessions with artifact isolation, if it has
   * any. These modules do not change while the application runs, so it is made once, when a
   * worker factory first needs it, and deleted when this env stops.
   */
  private[spark] lazy val globalPythonModulesDirectory: Option[File] = {
    val rootDir = new File(driverTmpDir.getOrElse("."))
    val modules = PythonWorkerFactory.globalPythonFiles(conf, rootDir)
      .filter(_.getName.endsWith(".py"))
    val dir = Option.when(modules.nonEmpty)(
      PythonWorkerFactory.copyGlobalPythonModules(conf, modules))
    globalPythonModulesDirectoryMade = true
    dir
  }

  private[spark] var executorBackend: Option[ExecutorBackend] = None

  /**
   * Versioned credential store for OIDC-based user credentials on both driver and executors.
   * Updated via `UpdateUserCredentials` RPC and `TaskDescription` credential delivery.
   * Read by connector-specific credential providers (e.g., SparkOidcAwsCredentialsProvider).
   * Contains serialized `UserCredentials` (no raw identity token).
   *
   * The version field is a monotonically increasing counter assigned by `UserCredentialManager`
   * on each credential renewal. It is used to guard against stale credentials from delayed
   * `TaskDescription` delivery overwriting fresher credentials delivered via RPC broadcast.
   */
  private[spark] val userCredentials: AtomicReference[VersionedCredentials] =
    new AtomicReference[VersionedCredentials]()

  private[spark] def stop(): Unit = {
    // A worker given back during the stop can remove its stopped factory from `pythonWorkers`,
    // so the factories to stop are copied under the lock.
    val factoriesToStop = synchronized {
      if (isStopped) {
        None
      } else {
        isStopped = true
        Some(pythonWorkers.values.toSeq)
      }
    }
    factoriesToStop.foreach { factories =>
      factories.foreach(_.stop())
      // After the factories, whose workers import from it, have stopped.
      try {
        if (globalPythonModulesDirectoryMade) {
          globalPythonModulesDirectory.foreach(Utils.deleteRecursively)
        }
      } catch {
        case e: Exception =>
          logWarning("Exception while deleting the copies of the application's Python modules", e)
      }
      udfDispatcherManager.foreach(_.close())
      mapOutputTracker.stop()
      _streamingShuffleOutputTracker.foreach(_.stop())
      if (_blockingShuffleManager != null) {
        _blockingShuffleManager.stop()
      }
      if (_pipelinedShuffleManager != null) {
        _pipelinedShuffleManager.stop()
      }
      broadcastManager.stop()
      blockManager.stop()
      blockManager.master.stop()
      metricsSystem.stop()
      outputCommitCoordinator.stop()
      rpcEnv.shutdown()
      rpcEnv.awaitTermination()

      // If we only stop sc, but the driver process still run as a services then we need to delete
      // the tmp dir, if not, it will create too many tmp dirs.
      // We only need to delete the tmp dir create by driver
      driverTmpDir match {
        case Some(path) =>
          try {
            Utils.deleteRecursively(new File(path))
          } catch {
            case e: Exception =>
              logWarning(log"Exception while deleting Spark temp dir: " +
                log"${MDC(LogKeys.PATH, path)}", e)
          }
        case None => // We just need to delete tmp dir created by driver, so do nothing on executor
      }
    }
  }

  private[spark] def createPythonWorker(
      pythonExec: String,
      workerModule: String,
      daemonModule: String,
      envVars: Map[String, String],
      useDaemon: Boolean): (PythonWorker, Option[PythonWorkerHandle]) = {
    synchronized {
      val key = PythonWorkersKey(pythonExec, workerModule, daemonModule, envVars)
      val workerFactory = pythonWorkers.getOrElseUpdate(key, new PythonWorkerFactory(
          pythonExec, workerModule, daemonModule, envVars, useDaemon))
      if (workerFactory.useDaemonEnabled != useDaemon) {
        throw SparkException.internalError("PythonWorkerFactory is already created with " +
          s"useDaemon = ${workerFactory.useDaemonEnabled}, but now is requested with " +
          s"useDaemon = $useDaemon. This is not allowed to change after the PythonWorkerFactory " +
          s"is created given the same key: $key.")
      }
      workerFactory.create()
    }
  }

  private[spark] def createPythonWorker(
      pythonExec: String,
      workerModule: String,
      envVars: Map[String, String],
      useDaemon: Boolean): (PythonWorker, Option[PythonWorkerHandle]) = {
    createPythonWorker(
      pythonExec, workerModule, PythonWorkerFactory.defaultDaemonModule, envVars, useDaemon)
  }

  private[spark] def createPythonWorker(
      pythonExec: String,
      workerModule: String,
      daemonModule: String,
      envVars: Map[String, String]): (PythonWorker, Option[PythonWorkerHandle]) = {
    val useDaemon = conf.get(Python.PYTHON_USE_DAEMON)
    createPythonWorker(
      pythonExec, workerModule, daemonModule, envVars, useDaemon)
  }

  private[spark] def destroyPythonWorker(
      pythonExec: String,
      workerModule: String,
      daemonModule: String,
      envVars: Map[String, String],
      worker: PythonWorker): Unit = {
    returnPythonWorker(PythonWorkersKey(pythonExec, workerModule, daemonModule, envVars), worker) {
      _.stopWorker(worker)
    }
  }

  private[spark] def destroyPythonWorker(
      pythonExec: String,
      workerModule: String,
      envVars: Map[String, String],
      worker: PythonWorker): Unit = {
    destroyPythonWorker(
      pythonExec, workerModule, PythonWorkerFactory.defaultDaemonModule, envVars, worker)
  }

  private[spark] def releasePythonWorker(
      pythonExec: String,
      workerModule: String,
      daemonModule: String,
      envVars: Map[String, String],
      worker: PythonWorker): Unit = {
    returnPythonWorker(PythonWorkersKey(pythonExec, workerModule, daemonModule, envVars), worker) {
      _.releaseWorker(worker)
    }
  }

  private[spark] def releasePythonWorker(
      pythonExec: String,
      workerModule: String,
      envVars: Map[String, String],
      worker: PythonWorker): Unit = {
    releasePythonWorker(
      pythonExec, workerModule, PythonWorkerFactory.defaultDaemonModule, envVars, worker)
  }

  /**
   * Closes the connection to a worker from [[createPythonWorker]] that is given back neither
   * for reuse ([[releasePythonWorker]]) nor to be killed ([[destroyPythonWorker]]), as at the
   * end of a task that does not reuse its worker. Every worker comes back through at least one
   * of the three, so that its factory knows when none of its workers is in use (SPARK-61998). A
   * worker that was destroyed or closed may come back once more through [[destroyPythonWorker]]
   * or [[closePythonWorker]], as when a task that was killed has its worker destroyed and closed
   * in either order, and that only kills or closes it again.
   */
  private[spark] def closePythonWorker(
      pythonExec: String,
      workerModule: String,
      daemonModule: String,
      envVars: Map[String, String],
      worker: PythonWorker): Unit = {
    returnPythonWorker(PythonWorkersKey(pythonExec, workerModule, daemonModule, envVars), worker) {
      _.closeWorker(worker)
    }
  }

  /**
   * SPARK-61998: Stops the Python worker factories of the session with the given UUID and forgets
   * them. These are the factories whose workers' environment carries the UUID
   * as `SPARK_JOB_ARTIFACT_UUID`, which workers started under the session's artifact state do,
   * or as `PYSPARK_SPARK_SESSION_UUID`, which the SQL runners set with worker logging, so that
   * with worker logging a session gets factories of its own even where its workers start
   * without its artifact state. A factory with a worker in use stops when the last of them comes
   * back, and is kept until then so that the worker can come back to it. A worker requested for
   * that factory's environment after this call comes from it and cancels its stop; a later
   * worker of the session that finds no running factory for its environment, as after this call
   * stopped it, starts a new factory, which this call does not stop. Does nothing for the
   * "default" UUID, whose factories are shared by the Python workers started without a session's
   * artifact state.
   */
  private[spark] def releasePythonWorkers(sessionUUID: String): Unit = {
    if (sessionUUID != "default") {
      synchronized {
        if (!isStopped) {
          pythonWorkers.keys.filter(_.belongsToSession(sessionUUID)).toSeq.foreach { key =>
            Utils.tryLogNonFatalError(withPythonWorkerFactory(key)(_.stopWhenUnused()))
          }
        }
      }
    }
  }

  /**
   * The Python worker factories whose workers' environment carries the given UUID as
   * `SPARK_JOB_ARTIFACT_UUID` or `PYSPARK_SPARK_SESSION_UUID`. [[releasePythonWorkers]] requests
   * the stop of these for any UUID other than "default", for which it requests none. For tests.
   */
  private[spark] def pythonWorkerFactories(
      sessionUUID: String): Seq[PythonWorkerFactory] = synchronized {
    pythonWorkers.collect {
      case (key, factory) if key.belongsToSession(sessionUUID) => factory
    }.toSeq
  }

  /**
   * Gives `worker` back to the factory for `key` with `f`. Without the factory, which is
   * forgotten once it has stopped, this closes the worker's connection, so that no worker is
   * left open. After [[stop]], a stopped factory stays registered until a worker comes back to
   * it.
   *
   * Giving a worker back, and the factory stop it can cause, run under this object's lock, as
   * [[releasePythonWorkers]] does, so that a factory cannot stop or be forgotten while
   * [[createPythonWorker]] uses it. Callers can therefore wait for a concurrent worker creation,
   * such as a daemon start.
   */
  private def returnPythonWorker(key: PythonWorkersKey, worker: PythonWorker)(
      f: PythonWorkerFactory => Unit): Unit = synchronized {
    if (pythonWorkers.contains(key)) {
      withPythonWorkerFactory(key)(f)
    } else {
      worker.stop()
    }
  }

  /** Calls `f` on the factory for `key`, if any, and forgets the factory once it has stopped. */
  private def withPythonWorkerFactory(key: PythonWorkersKey)(
      f: PythonWorkerFactory => Unit): Unit = synchronized {
    pythonWorkers.get(key).foreach { factory =>
      try {
        f(factory)
      } finally {
        if (factory.isStopped) {
          pythonWorkers.remove(key)
        }
      }
    }
  }

  private[spark] def initializeShuffleManager(): Unit = {
    Preconditions.checkState(null == _blockingShuffleManager,
      "Shuffle manager already initialized to %s", _blockingShuffleManager)
    try {
      val isDriver = SparkContext.isDriver(executorId)
      // The blocking manager (spark.shuffle.manager) serves all regular, materialized shuffle
      // dependencies and owns block-by-id resolution, so it must be a BlockingShuffleManager. A
      // manager that declares neither kind, or a pipelined-only one, is rejected here rather than
      // silently failing block resolution later.
      _blockingShuffleManager = ShuffleManager.create(conf, isDriver) match {
        case blocking: BlockingShuffleManager => blocking
        case other =>
          throw new IllegalArgumentException(
            s"${config.SHUFFLE_MANAGER.key} must be a BlockingShuffleManager, but " +
              s"${other.getClass.getName} is not. A blocking manager serves regular, " +
              s"materialized shuffles and resolves blocks by id; configure a pipelined manager " +
              s"via ${config.SHUFFLE_MANAGER_INCREMENTAL.key} instead.")
      }
      // The pipelined manager (spark.shuffle.manager.incremental) serves pipelined shuffle
      // dependencies. It is a peer of the blocking manager -- see `shuffleManagerFor` -- not a
      // wrapper installed as the top-level manager, and is created the same way: it defaults to the
      // built-in streaming manager (just as the blocking manager defaults to sort) and must be a
      // PipelinedShuffleManager, since its output is read incrementally and served out-of-band and
      // so produces no block-manager blocks.
      _pipelinedShuffleManager = Utils.instantiateSerializerOrShuffleManager[ShuffleManager](
        // Resolve short aliases ("sort", "tungsten-sort", "streaming") the same way the blocking
        // manager does, so spark.shuffle.manager.incremental accepts the same values.
        ShuffleManager.resolveShortName(conf.get(config.SHUFFLE_MANAGER_INCREMENTAL)),
        conf, isDriver) match {
        case pipelined: PipelinedShuffleManager => pipelined
        case other =>
          throw new IllegalArgumentException(
            s"${config.SHUFFLE_MANAGER_INCREMENTAL.key} must be a PipelinedShuffleManager, but " +
              s"${other.getClass.getName} is not. Only a pipelined manager (output read " +
              s"incrementally and served out-of-band) belongs in this slot; a blocking manager " +
              s"belongs in ${config.SHUFFLE_MANAGER.key}.")
      }
    } finally {
      // Signal that the ShuffleManager has been initialized
      shuffleManagerInitLatch.countDown()
    }
    initializeStreamingShuffleOutputTracker()
  }

  // Holds the streaming shuffle output tracker, which is only present when the configured shuffle
  // managers require it (i.e., a StreamingShuffleManager as the pipelined manager, or a
  // MultiShuffleManager as the blocking manager).
  @volatile private var _streamingShuffleOutputTracker: Option[StreamingShuffleOutputTracker] =
    None

  private[spark] def streamingShuffleOutputTracker: Option[StreamingShuffleOutputTracker] =
    _streamingShuffleOutputTracker

  /**
   * Initialize the StreamingShuffleOutputTracker if the configured shuffle manager requires one
   * and one does not already exist. This method is idempotent -- calling it multiple times is safe.
   */
  private def initializeStreamingShuffleOutputTracker(): Unit = {
    if (_streamingShuffleOutputTracker.isDefined) {
      return
    }

    // The tracker is a transport directory of writer task locations; it is needed only by a
    // pipelined manager that discovers writers over RPC. The manager declares this via
    // usesStreamingShuffleOutputTracker (the RPC streaming manager returns true, the default;
    // an in-process transport returns false). Inspect the already-instantiated manager rather
    // than re-reading the config; this runs at the end of initializeShuffleManager, so the
    // manager is non-null here.
    val incrementalIsStreaming =
      _pipelinedShuffleManager.usesStreamingShuffleOutputTracker
    // It is also needed when a MultiShuffleManager is the blocking manager (spark.shuffle.manager):
    // it internally routes some shuffles to streaming. A bare StreamingShuffleManager cannot be the
    // blocking manager -- it is pipelined and rejected from that slot in initializeShuffleManager.
    // TODO: remove this MultiShuffleManager clause once MultiShuffleManager is removed and
    // streaming shuffles are served only through the incremental (pipelined) manager slot.
    val blockingIsMulti = _blockingShuffleManager.isInstanceOf[MultiShuffleManager]
    if (incrementalIsStreaming || blockingIsMulti) {
      createStreamingShuffleOutputTracker()
    }
  }

  private def createStreamingShuffleOutputTracker(): Unit = {
    val tracker = if (SparkContext.isDriver(executorId)) {
      new StreamingShuffleOutputTrackerMaster(conf)
    } else {
      new StreamingShuffleOutputTrackerWorker(conf)
    }

    if (SparkContext.isDriver(executorId)) {
      tracker.trackerEndpoint = rpcEnv.setupEndpoint(
        StreamingShuffleOutputTracker.ENDPOINT_NAME,
        new StreamingShuffleOutputTrackerMasterEndpoint(
          rpcEnv,
          tracker.asInstanceOf[StreamingShuffleOutputTrackerMaster],
          conf))
    } else {
      tracker.trackerEndpoint = RpcUtils.makeDriverRef(
        StreamingShuffleOutputTracker.ENDPOINT_NAME, conf, rpcEnv)
    }
    _streamingShuffleOutputTracker = Some(tracker)
  }

  private[spark] def initializeMemoryManager(
      numUsableCores: Int,
      offHeapAllowed: Boolean = true): Unit = {
    Preconditions.checkState(null == memoryManager,
      "Memory manager already initialized to %s", _memoryManager)
    val memoryManagerConf = if (offHeapAllowed) {
      conf
    } else {
      conf.clone.set(MEMORY_OFFHEAP_ENABLED, false).set(MEMORY_OFFHEAP_SIZE, 0L)
    }
    _memoryManager = UnifiedMemoryManager(
      memoryManagerConf,
      numUsableCores,
      isDriver = SparkContext.isDriver(executorId))
  }
}

object SparkEnv extends Logging {
  @volatile private var env: SparkEnv = _

  private[spark] val driverSystemName = "sparkDriver"
  private[spark] val executorSystemName = "sparkExecutor"

  /**
   * Spark-owned implementation of direct worker creation. A string, not a compile-time
   * reference: `core` depends on `udf-worker-proto` and `udf-worker-core` only, so the
   * gRPC runtime stays out of this module. This is not a user extension point.
   */
  private[spark] val DIRECT_DISPATCHER_FACTORY_CLASS =
    "org.apache.spark.udf.worker.grpc.DirectDispatcherFactory"

  /**
   * :: Experimental ::
   * Resolves the Spark-owned [[UDFDispatcherFactory]] for external UDF workers
   * (SPARK-55278). The factory routes from the closed `worker` oneof in
   * [[UDFWorkerSpecification]], rather than from a second configuration value.
   *
   * A user-supplied class name is never loaded.
   */
  private[spark] def resolveUDFDispatcherFactory(): UDFDispatcherFactory = {
    new UDFDispatcherFactory {
      override def createDispatcher(
          workerSpec: UDFWorkerSpecification,
          logger: WorkerLogger): WorkerDispatcher = {
        workerSpec.getWorkerCase match {
          case UDFWorkerSpecification.WorkerCase.DIRECT =>
            loadBuiltInDispatcherFactory(
              workerSpec.getWorkerCase.toString,
              DIRECT_DISPATCHER_FACTORY_CLASS).createDispatcher(workerSpec, logger)
          case workerCase =>
            throw new UnsupportedOperationException(
              s"No built-in UDF dispatcher is available for worker type $workerCase. " +
                "Worker creation must be selected by UDFWorkerSpecification.worker.")
        }
      }
    }
  }

  /**
   * Loads a Spark-owned factory. A missing runtime is reported against the worker
   * type, because `spark-udf-worker-grpc` is intentionally absent from the engine
   * classpath until its gRPC dependencies are shaded.
   */
  private def loadBuiltInDispatcherFactory(
      workerType: String,
      className: String): UDFDispatcherFactory = {
    val cls = try {
      classOf[SparkEnv].getClassLoader.loadClass(className)
    } catch {
      case _: ClassNotFoundException =>
        throw dispatcherRuntimeUnavailable(workerType, className)
      case _: LinkageError =>
        throw dispatcherRuntimeUnavailable(workerType, className)
    }
    if (!classOf[UDFDispatcherFactory].isAssignableFrom(cls)) {
      throw new SparkException(
        s"Worker type $workerType resolved to $className, which does not implement " +
          s"${classOf[UDFDispatcherFactory].getName}.")
    }
    try {
      cls.getConstructor().newInstance().asInstanceOf[UDFDispatcherFactory]
    } catch {
      case _: ClassNotFoundException =>
        throw dispatcherRuntimeUnavailable(workerType, className)
      case _: LinkageError =>
        throw dispatcherRuntimeUnavailable(workerType, className)
      case e: Exception =>
        throw new SparkException(
          s"Could not construct the built-in dispatcher factory $className for worker " +
            s"type $workerType.", e)
    }
  }

  private def dispatcherRuntimeUnavailable(
      workerType: String,
      className: String): SparkException = {
    new SparkException(
      s"Spark could not load the built-in dispatcher implementation ($className) for " +
        s"worker type $workerType. The direct dispatcher comes from the " +
        "spark-udf-worker-grpc module, which is not on the Spark runtime classpath yet.")
  }

  def set(e: SparkEnv): Unit = {
    env = e
  }

  /**
   * Returns the SparkEnv.
   */
  def get: SparkEnv = {
    env
  }

  /**
   * Create a SparkEnv for the driver.
   */
  private[spark] def createDriverEnv(
      conf: SparkConf,
      isLocal: Boolean,
      listenerBus: LiveListenerBus,
      numCores: Int,
      mockOutputCommitCoordinator: Option[OutputCommitCoordinator] = None): SparkEnv = {
    assert(conf.contains(DRIVER_HOST_ADDRESS),
      s"${DRIVER_HOST_ADDRESS.key} is not set on the driver!")
    assert(conf.contains(DRIVER_PORT), s"${DRIVER_PORT.key} is not set on the driver!")
    val bindAddress = conf.get(DRIVER_BIND_ADDRESS)
    val advertiseAddress = conf.get(DRIVER_HOST_ADDRESS)
    val port = conf.get(DRIVER_PORT)
    val ioEncryptionKey = if (conf.get(IO_ENCRYPTION_ENABLED)) {
      Some(CryptoStreamUtils.createKey(conf))
    } else {
      None
    }
    create(
      conf,
      SparkContext.DRIVER_IDENTIFIER,
      bindAddress,
      advertiseAddress,
      Option(port),
      isLocal,
      numCores,
      ioEncryptionKey,
      listenerBus = listenerBus,
      mockOutputCommitCoordinator = mockOutputCommitCoordinator
    )
  }

  /**
   * Create a SparkEnv for an executor.
   * In coarse-grained mode, the executor provides an RpcEnv that is already instantiated.
   */
  private[spark] def createExecutorEnv(
      conf: SparkConf,
      executorId: String,
      bindAddress: String,
      hostname: String,
      numCores: Int,
      ioEncryptionKey: Option[Array[Byte]],
      isLocal: Boolean): SparkEnv = {
    val env = create(
      conf,
      executorId,
      bindAddress,
      hostname,
      None,
      isLocal,
      numCores,
      ioEncryptionKey
    )
    // Set the memory manager since it needs to be initialized explicitly
    env.initializeMemoryManager(numCores)
    SparkEnv.set(env)
    env
  }

  /**
   * Helper method to create a SparkEnv for a driver or an executor.
   */
  private def create(
      conf: SparkConf,
      executorId: String,
      bindAddress: String,
      advertiseAddress: String,
      port: Option[Int],
      isLocal: Boolean,
      numUsableCores: Int,
      ioEncryptionKey: Option[Array[Byte]],
      listenerBus: LiveListenerBus = null,
      mockOutputCommitCoordinator: Option[OutputCommitCoordinator] = None): SparkEnv = {

    val isDriver = SparkContext.isDriver(executorId)

    // Listener bus is only used on the driver
    if (isDriver) {
      assert(listenerBus != null, "Attempted to create driver SparkEnv with null listener bus!")
    }
    val authSecretFileConf = if (isDriver) AUTH_SECRET_FILE_DRIVER else AUTH_SECRET_FILE_EXECUTOR
    val securityManager = new SecurityManager(conf, ioEncryptionKey, authSecretFileConf)
    if (isDriver) {
      securityManager.initializeAuth()
    }

    ioEncryptionKey.foreach { _ =>
      if (!(securityManager.isEncryptionEnabled() || securityManager.isSslRpcEnabled())) {
        logWarning("I/O encryption enabled without RPC encryption: keys will be visible on the " +
          "wire.")
      }
    }

    val systemName = if (isDriver) driverSystemName else executorSystemName
    val rpcEnv = RpcEnv.create(systemName, bindAddress, advertiseAddress, port.getOrElse(-1), conf,
      securityManager, numUsableCores, !isDriver)

    // Figure out which port RpcEnv actually bound to in case the original port is 0 or occupied.
    if (isDriver) {
      conf.set(DRIVER_PORT, rpcEnv.address.port)
    }

    val serializer = Utils.instantiateSerializerFromConf[Serializer](SERIALIZER, conf, isDriver)
    logDebug(s"Using serializer: ${serializer.getClass}")

    val serializerManager = new SerializerManager(serializer, conf, ioEncryptionKey)

    val closureSerializer = new JavaSerializer(conf)

    def registerOrLookupEndpoint(
        name: String, endpointCreator: => RpcEndpoint):
      RpcEndpointRef = {
      if (isDriver) {
        logInfo(log"Registering ${MDC(LogKeys.ENDPOINT_NAME, name)}")
        rpcEnv.setupEndpoint(name, endpointCreator)
      } else {
        RpcUtils.makeDriverRef(name, conf, rpcEnv)
      }
    }

    val broadcastManager = new BroadcastManager(isDriver, conf)

    val mapOutputTracker = if (isDriver) {
      new MapOutputTrackerMaster(conf, broadcastManager, isLocal)
    } else {
      new MapOutputTrackerWorker(conf)
    }

    // Have to assign trackerEndpoint after initialization as MapOutputTrackerEndpoint
    // requires the MapOutputTracker itself
    mapOutputTracker.trackerEndpoint = registerOrLookupEndpoint(MapOutputTracker.ENDPOINT_NAME,
      new MapOutputTrackerMasterEndpoint(
        rpcEnv, mapOutputTracker.asInstanceOf[MapOutputTrackerMaster], conf))

    val blockManagerPort = if (isDriver) {
      conf.get(DRIVER_BLOCK_MANAGER_PORT)
    } else {
      conf.get(BLOCK_MANAGER_PORT)
    }

    val externalShuffleClient = if (conf.get(config.SHUFFLE_SERVICE_ENABLED)) {
      val transConf = SparkTransportConf.fromSparkConf(
        conf,
        "shuffle",
        numUsableCores,
        sslOptions = Some(securityManager.getRpcSSLOptions())
      )
      Some(new ExternalBlockStoreClient(transConf, securityManager,
        securityManager.isAuthenticationEnabled(), conf.get(config.SHUFFLE_REGISTRATION_TIMEOUT)))
    } else {
      None
    }

    // Mapping from block manager id to the block manager's information.
    val blockManagerInfo = new concurrent.TrieMap[BlockManagerId, BlockManagerInfo]()
    val blockManagerMaster = new BlockManagerMaster(
      registerOrLookupEndpoint(
        BlockManagerMaster.DRIVER_ENDPOINT_NAME,
        new BlockManagerMasterEndpoint(
          rpcEnv,
          isLocal,
          conf,
          listenerBus,
          if (conf.get(config.SHUFFLE_SERVICE_ENABLED)) {
            externalShuffleClient
          } else {
            None
          }, blockManagerInfo,
          mapOutputTracker.asInstanceOf[MapOutputTrackerMaster],
          isDriver)),
      registerOrLookupEndpoint(
        BlockManagerMaster.DRIVER_HEARTBEAT_ENDPOINT_NAME,
        new BlockManagerMasterHeartbeatEndpoint(rpcEnv, isLocal, blockManagerInfo)),
      conf,
      isDriver)

    val blockTransferService =
      new NettyBlockTransferService(conf, securityManager, serializerManager, bindAddress,
        advertiseAddress, blockManagerPort, numUsableCores, blockManagerMaster.driverEndpoint)

    // NB: blockManager is not valid until initialize() is called later.
    //     SPARK-45762 introduces a change where the ShuffleManager is initialized later
    //     in the SparkContext and Executor, to allow for custom ShuffleManagers defined
    //     in user jars. The BlockManager uses a lazy val to obtain the
    //     shuffleManager from the SparkEnv.
    val blockManager = new BlockManager(
      executorId,
      rpcEnv,
      blockManagerMaster,
      serializerManager,
      conf,
      _memoryManager = null,
      mapOutputTracker,
      _shuffleManager = null,
      blockTransferService,
      securityManager,
      externalShuffleClient)

    val metricsSystem = if (isDriver) {
      // Don't start metrics system right now for Driver.
      // We need to wait for the task scheduler to give us an app ID.
      // Then we can start the metrics system.
      MetricsSystem.createMetricsSystem(MetricsSystemInstances.DRIVER, conf)
    } else {
      // We need to set the executor ID before the MetricsSystem is created because sources and
      // sinks specified in the metrics configuration file will want to incorporate this executor's
      // ID into the metrics they report.
      conf.set(EXECUTOR_ID, executorId)
      val ms = MetricsSystem.createMetricsSystem(MetricsSystemInstances.EXECUTOR, conf)
      ms.start(conf.get(METRICS_STATIC_SOURCES_ENABLED))
      ms
    }

    val outputCommitCoordinator = mockOutputCommitCoordinator.getOrElse {
      new OutputCommitCoordinator(conf, isDriver)
    }
    val outputCommitCoordinatorRef = registerOrLookupEndpoint("OutputCommitCoordinator",
      new OutputCommitCoordinatorEndpoint(rpcEnv, outputCommitCoordinator))
    outputCommitCoordinator.coordinatorRef = Some(outputCommitCoordinatorRef)

    val envInstance = new SparkEnv(
      executorId,
      rpcEnv,
      serializer,
      closureSerializer,
      serializerManager,
      mapOutputTracker,
      broadcastManager,
      blockManager,
      securityManager,
      metricsSystem,
      outputCommitCoordinator,
      conf)

    // Add a reference to tmp dir created by driver, we will delete this tmp dir when stop() is
    // called, and we only need to do it for driver. Because driver may run as a service, and if we
    // don't delete this tmp dir when sc is stopped, then will create too many tmp dirs.
    if (isDriver) {
      val sparkFilesDir = Utils.createTempDir(Utils.getLocalDir(conf), "userFiles").getAbsolutePath
      envInstance.driverTmpDir = Some(sparkFilesDir)
    }

    envInstance
  }

  /**
   * Return a map representation of jvm information, Spark properties, system properties, and
   * class paths. Map keys define the category, and map values represent the corresponding
   * attributes as a sequence of KV pairs. This is used mainly for SparkListenerEnvironmentUpdate.
   */
  private[spark] def environmentDetails(
      conf: SparkConf,
      hadoopConf: Configuration,
      schedulingMode: String,
      addedJars: Seq[String],
      addedFiles: Seq[String],
      addedArchives: Seq[String],
      metricsProperties: Map[String, String]): Map[String, Seq[(String, String)]] = {

    import Properties._
    val jvmInformation = Seq(
      ("Java Version", s"$javaVersion ($javaVendor)"),
      ("Java Home", javaHome),
      ("Scala Version", versionString)
    ).sorted

    // Spark properties
    // This includes the scheduling mode whether or not it is configured (used by SparkUI)
    val schedulerMode =
      if (!conf.contains(SCHEDULER_MODE)) {
        Seq((SCHEDULER_MODE.key, schedulingMode))
      } else {
        Seq.empty[(String, String)]
      }
    val sparkProperties = (conf.getAll ++ schedulerMode).sorted

    // System properties that are not java classpaths
    val systemProperties = Utils.getSystemProperties.toSeq
    val otherProperties = systemProperties.filter { case (k, _) =>
      k != "java.class.path" && !k.startsWith("spark.")
    }.sorted

    // Class paths including all added jars and files
    val classPathEntries = javaClassPath
      .split(File.pathSeparator)
      .filterNot(_.isEmpty)
      .map((_, "System Classpath"))
    val addedJarsAndFiles = (addedJars ++ addedFiles ++ addedArchives).map((_, "Added By User"))
    val classPaths = (addedJarsAndFiles ++ classPathEntries).sorted

    // Add Hadoop properties, it will not ignore configs including in Spark. Some spark
    // conf starting with "spark.hadoop" may overwrite it.
    val hadoopProperties = hadoopConf.asScala
      .map(entry => (entry.getKey, entry.getValue)).toSeq.sorted
    Map[String, Seq[(String, String)]](
      "JVM Information" -> jvmInformation,
      "Spark Properties" -> sparkProperties.toImmutableArraySeq,
      "Hadoop Properties" -> hadoopProperties,
      "System Properties" -> otherProperties,
      "Classpath Entries" -> classPaths,
      "Metrics Properties" -> metricsProperties.toSeq.sorted)
  }
}

/**
 * Container for versioned OIDC user credentials.
 *
 * @param version Monotonically increasing counter assigned by `UserCredentialManager` on each
 *                credential renewal. Used to prevent stale credentials from overwriting fresher
 *                ones on executors.
 * @param bytes   Serialized `UserCredentials` payload (no raw identity token).
 */
private[spark] case class VersionedCredentials(version: Long, bytes: Array[Byte])

private[spark] object VersionedCredentials {
  /**
   * Atomically update a credential store only if the given version is strictly newer
   * than what is currently stored. This prevents stale credentials (e.g., from a delayed
   * `TaskDescription`) from overwriting fresher credentials delivered via RPC broadcast.
   *
   * Uses `AtomicReference.updateAndGet` to ensure the check-and-set is atomic even
   * when called concurrently from multiple task threads and the RPC dispatcher thread.
   */
  def updateIfNewer(
      store: AtomicReference[VersionedCredentials],
      version: Long,
      bytes: Array[Byte]): Unit = {
    val newValue = VersionedCredentials(version, bytes)
    store.updateAndGet { current =>
      if (current == null || version > current.version) newValue else current
    }
  }
}
