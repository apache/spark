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
package org.apache.spark.scheduler.cluster.k8s

import java.util.Locale
import java.util.concurrent.{ScheduledExecutorService, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.{HashMap, HashSet}
import scala.concurrent.Future

import io.fabric8.kubernetes.api.model.Pod
import io.fabric8.kubernetes.api.model.PodBuilder
import io.fabric8.kubernetes.client.KubernetesClient
import io.fabric8.kubernetes.client.dsl.base.{PatchContext, PatchType}

import org.apache.spark.{LogUrlHandler, SparkContext}
import org.apache.spark.deploy.k8s.{KubernetesConf, KubernetesUtils}
import org.apache.spark.deploy.k8s.Config._
import org.apache.spark.deploy.k8s.Constants._
import org.apache.spark.deploy.k8s.submit.KubernetesClientUtils
import org.apache.spark.deploy.security.HadoopDelegationTokenManager
import org.apache.spark.internal.LogKeys.{COST, COUNT, EXECUTOR_IDS, TOTAL}
import org.apache.spark.internal.config.{SCHEDULER_MIN_REGISTERED_RESOURCES_RATIO, UI}
import org.apache.spark.resource.ResourceProfile
import org.apache.spark.rpc.{RpcAddress, RpcCallContext}
import org.apache.spark.scheduler.{ExecutorDecommission, ExecutorDecommissionInfo, ExecutorKilled, ExecutorLossReason,
  TaskSchedulerImpl}
import org.apache.spark.scheduler.cluster.{CoarseGrainedSchedulerBackend, SchedulerBackendUtils}
import org.apache.spark.scheduler.cluster.CoarseGrainedClusterMessages.RegisterExecutor
import org.apache.spark.util.{ThreadUtils, Utils}
import org.apache.spark.util.ArrayImplicits._

private[spark] class KubernetesClusterSchedulerBackend(
    scheduler: TaskSchedulerImpl,
    sc: SparkContext,
    private[k8s] val kubernetesClient: KubernetesClient,
    executorService: ScheduledExecutorService,
    snapshotsStore: ExecutorPodsSnapshotsStore,
    podAllocator: AbstractPodsAllocator,
    lifecycleManager: ExecutorPodsLifecycleManager,
    watchEvents: ExecutorPodsWatchSnapshotSource,
    pollEvents: ExecutorPodsPollingSnapshotSource)
    extends CoarseGrainedSchedulerBackend(scheduler, sc.env.rpcEnv) {

  protected override val minRegisteredRatio =
    if (conf.get(SCHEDULER_MIN_REGISTERED_RESOURCES_RATIO).isEmpty) {
      0.8
    } else {
      super.minRegisteredRatio
    }

  private val initialExecutors = SchedulerBackendUtils.getInitialTargetExecutorNumber(conf)

  private val minRegisteredExecutors = initialExecutors * minRegisteredRatio

  private val appId: String =
    conf.getOption("spark.app.id").getOrElse(KubernetesConf.getKubernetesAppId())

  private val namespace = conf.get(KUBERNETES_NAMESPACE)

  private val PATCH_CONTEXT = PatchContext.of(PatchType.STRATEGIC_MERGE)

  private[k8s] def doRemoveExecutor(executorId: String, reason: ExecutorLossReason): Unit = {
    removeExecutor(executorId, reason)
    podAllocator match {
      case allocator: ExecutorPodsAllocator if reason.message.contains("OOM") =>
        logWarning("OOM is detected.")
        allocator.setRecoveryMode()
      case _ => // no-op
    }
  }

  private def setUpExecutorConfigMap(driverPod: Option[Pod]): Unit = {
    val configMapName = KubernetesClientUtils.configMapNameExecutor
    val resolvedExecutorProperties =
      Map(KUBERNETES_NAMESPACE.key -> namespace)
    val confFilesMap = KubernetesClientUtils
      .buildSparkConfDirFilesMap(configMapName, conf, resolvedExecutorProperties) ++
      resolvedExecutorProperties
    val labels =
      Map(SPARK_APP_ID_LABEL -> applicationId(), SPARK_ROLE_LABEL -> SPARK_POD_EXECUTOR_ROLE)
    val configMap = KubernetesClientUtils.buildConfigMap(configMapName, confFilesMap, labels)
    KubernetesUtils.addOwnerReference(driverPod.orNull, Seq(configMap))
    kubernetesClient.configMaps().inNamespace(namespace).resource(configMap).create()
  }

  /**
   * Get an application ID associated with the job.
   * This returns the string value of spark.app.id if set, otherwise
   * a generated Kubernetes app ID.
   *
   * @return The application ID
   */
  override def applicationId(): String = appId

  // The driver's environment, which provides the SPARK_DRIVER_ATTRIBUTE_* attributes.
  private[k8s] def driverEnv: Map[String, String] = sys.env

  // Reported only together with driver log urls, because AppStatusListener keeps the driver
  // attributes only together with them.
  override def getDriverAttributes: Option[Map[String, String]] =
    driverLogUrls(driverEnv).map(_ => driverAttributes(driverEnv))

  override def getDriverLogUrls: Option[Map[String, String]] = driverLogUrls(driverEnv)

  /**
   * Returns the driver attributes for the `spark.ui.custom.driver.log.url` pattern. The built-in
   * attributes are `APP_ID` (the application ID), `KUBERNETES_NAMESPACE`
   * (`spark.kubernetes.namespace`), `KUBERNETES_POD_NAME` (only if
   * `spark.kubernetes.driver.pod.name` is set) and `LOG_FILES` (`log`, backs `{{FILE_NAME}}`).
   * User-defined `SPARK_DRIVER_ATTRIBUTE_<NAME>` variables of `env` are added with the prefix
   * removed and the name upper-cased, and take precedence over the built-in attributes.
   */
  private[k8s] def driverAttributes(env: Map[String, String]): Map[String, String] = {
    val builtInAttributes = Map(
      // Backs the {{FILE_NAME}} pattern; defaults to a single log entry named "log".
      "LOG_FILES" -> "log",
      "APP_ID" -> applicationId(),
      "KUBERNETES_NAMESPACE" -> namespace
    ) ++ conf.get(KUBERNETES_DRIVER_POD_NAME).map("KUBERNETES_POD_NAME" -> _)
    builtInAttributes ++ userDriverAttributes(env)
  }

  // One handler, so that a pattern that cannot be filled is logged once.
  private lazy val driverLogUrlHandler =
    new LogUrlHandler(conf.get(UI.CUSTOM_DRIVER_LOG_URL), UI.CUSTOM_DRIVER_LOG_URL.key)

  /** Returns None if the driver log url config is not set or its pattern cannot be filled. */
  private[k8s] def driverLogUrls(env: Map[String, String]): Option[Map[String, String]] =
    driverLogUrlHandler.tryApplyPattern(driverAttributes(env)).filter(_.nonEmpty)

  private def userDriverAttributes(env: Map[String, String]): Map[String, String] = {
    val prefix = "SPARK_DRIVER_ATTRIBUTE_"
    env.filter { case (k, _) => k.startsWith(prefix) }
      .map { case (k, v) => k.substring(prefix.length).toUpperCase(Locale.ROOT) -> v }
  }

  override def start(): Unit = {
    super.start()
    // Must be called before setting the executors
    podAllocator.start(applicationId(), this)
    // SPARK-38794: Create the executor ConfigMap before requesting executors. Executor
    // allocation is asynchronous (background thread pool), so requesting executors first
    // can race with ConfigMap creation, causing transient "configmap ... not found" mounts.
    if (!conf.get(KUBERNETES_EXECUTOR_DISABLE_CONFIGMAP)) {
      setUpExecutorConfigMap(podAllocator.driverPod)
    }
    val defaultProfile = scheduler.sc.resourceProfileManager.defaultResourceProfile
    val initExecs = Map(defaultProfile -> initialExecutors)
    podAllocator.setTotalExpectedExecutors(initExecs)
    lifecycleManager.start(this)
    watchEvents.start(applicationId())
    pollEvents.start(applicationId())
  }

  override def stop(): Unit = {
    // When `CoarseGrainedSchedulerBackend.stop` throws `SparkException`,
    // K8s cluster scheduler should log and proceed in order to delete the K8s cluster resources.
    Utils.tryLogNonFatalError {
      super.stop()
    }

    Utils.tryLogNonFatalError {
      snapshotsStore.stop()
    }

    Utils.tryLogNonFatalError {
      watchEvents.stop()
    }

    Utils.tryLogNonFatalError {
      pollEvents.stop()
    }

    if (conf.get(KUBERNETES_DRIVER_SERVICE_DELETE_ON_TERMINATION)) {
      Utils.tryLogNonFatalError {
        kubernetesClient
          .services()
          .inNamespace(namespace)
          .withLabel(SPARK_APP_ID_LABEL, applicationId())
          .delete()
      }
    }

    if (conf.get(KUBERNETES_DRIVER_OWN_PVC)) {
      Utils.tryLogNonFatalError {
        kubernetesClient
          .persistentVolumeClaims()
          .inNamespace(namespace)
          .withLabel(SPARK_APP_ID_LABEL, applicationId())
          .delete()
      }
    }

    if (conf.get(KUBERNETES_DELETE_EXECUTORS)) {

      podAllocator.stop(applicationId())

      if (!conf.get(KUBERNETES_EXECUTOR_DISABLE_CONFIGMAP)) {
        Utils.tryLogNonFatalError {
          kubernetesClient
            .configMaps()
            .inNamespace(namespace)
            .withLabel(SPARK_APP_ID_LABEL, applicationId())
            .withLabel(SPARK_ROLE_LABEL, SPARK_POD_EXECUTOR_ROLE)
            .delete()
        }
      }
    }

    Utils.tryLogNonFatalError {
      ThreadUtils.shutdown(executorService)
    }

    Utils.tryLogNonFatalError {
      kubernetesClient.close()
    }
  }

  override def doRequestTotalExecutors(
      resourceProfileToTotalExecs: Map[ResourceProfile, Int]): Future[Boolean] = {
    podAllocator.setTotalExpectedExecutors(resourceProfileToTotalExecs)
    Future.successful(true)
  }

  // The Deployment/StatefulSet allocators (and unknown custom ones) scale their controller
  // down on a zero requirement, which deletes running executor pods after the termination
  // grace period instead of letting them finish their tasks, so holding is supported only
  // with the direct allocator.
  private[spark] override def supportsExecutorHold: Boolean = {
    conf.get(KUBERNETES_ALLOCATION_PODS_ALLOCATOR) == "direct"
  }

  // A hold drains every executor, including the recovery-mode ones that replaced an
  // OOM-terminated executor, so a resumed application starts over with normal executors
  // instead of staying in the recovery mode the OOM turned on.
  private[spark] override def setExecutorsHeld(held: Boolean): Unit = {
    super.setExecutorsHeld(held)
    podAllocator match {
      case allocator: ExecutorPodsAllocator if !held => allocator.unsetRecoveryMode()
      case _ => // no-op
    }
  }

  override def sufficientResourcesRegistered(): Boolean = {
    totalRegisteredExecutors.get() >= minRegisteredExecutors
  }

  override def getExecutorIds(): Seq[String] = synchronized {
    super.getExecutorIds()
  }

  // KEP 2255: When a Deployment or Replicaset is scaled down, the pods will be deleted in the
  // order of the value of this annotation, ascending.
  private def annotateExecutorDeletionCost(execIds: Seq[String]): Unit = {
    conf.get(KUBERNETES_EXECUTOR_POD_DELETION_COST).foreach { cost =>
      logInfo(log"Annotating executor pod(s) ${MDC(EXECUTOR_IDS, execIds.mkString(","))} " +
        log"with deletion cost ${MDC(COST, cost)}")
      val annotateTask = new Runnable() {
        override def run(): Unit = Utils.tryLogNonFatalError {
          kubernetesClient
            .pods()
            .inNamespace(namespace)
            .withLabel(SPARK_APP_ID_LABEL, applicationId())
            .withLabel(SPARK_ROLE_LABEL, SPARK_POD_EXECUTOR_ROLE)
            .withLabelIn(SPARK_EXECUTOR_ID_LABEL, execIds: _*)
            .resources()
            .forEach { podResource =>
              podResource.patch(PATCH_CONTEXT, new PodBuilder()
                .withNewMetadata()
                .addToAnnotations(POD_DELETION_COST, cost.toString)
                .endMetadata()
                .build())
            }
        }
      }
      executorService.execute(annotateTask)
    }
  }

  private def labelDecommissioningExecs(execIds: Seq[String]) = {
    // Only kick off the labeling task if we have a label.
    conf.get(KUBERNETES_EXECUTOR_DECOMMISSION_LABEL).foreach { label =>
      val value = conf.get(KUBERNETES_EXECUTOR_DECOMMISSION_LABEL_VALUE).getOrElse("")
      val labelTask = new Runnable() {
        override def run(): Unit = Utils.tryLogNonFatalError {
          kubernetesClient.pods()
            .inNamespace(namespace)
            .withLabel(SPARK_APP_ID_LABEL, applicationId())
            .withLabel(SPARK_ROLE_LABEL, SPARK_POD_EXECUTOR_ROLE)
            .withLabelIn(SPARK_EXECUTOR_ID_LABEL, execIds: _*)
            .resources()
            .forEach { podResource =>
              podResource.patch(PATCH_CONTEXT, new PodBuilder()
                .withNewMetadata()
                .addToLabels(label, value)
                .endMetadata()
                .build())
            }
        }
      }
      executorService.execute(labelTask)
    }
  }

  override def decommissionExecutors(
      executorsAndDecomInfo: Array[(String, ExecutorDecommissionInfo)],
      adjustTargetNumExecutors: Boolean,
      triggeredByExecutor: Boolean): Seq[String] = {
    // If decommissioning is triggered by the executor the K8s cluster manager has already
    // picked the pod to evict so we don't need to update the labels.
    if (!triggeredByExecutor) {
      labelDecommissioningExecs(executorsAndDecomInfo.map(_._1).toImmutableArraySeq)
      if (conf.get(KUBERNETES_ALLOCATION_PODS_ALLOCATOR).equals("deployment")) {
        annotateExecutorDeletionCost(executorsAndDecomInfo.map(_._1).toImmutableArraySeq)
      }
    }
    super.decommissionExecutors(executorsAndDecomInfo, adjustTargetNumExecutors,
      triggeredByExecutor)
  }

  override def doKillExecutors(executorIds: Seq[String]): Future[Boolean] = {
    // If we've decided to remove some executors we should tell Kubernetes that we don't care.
    if (conf.get(KUBERNETES_ALLOCATION_PODS_ALLOCATOR).equals("deployment")) {
      annotateExecutorDeletionCost(executorIds)
    }
    labelDecommissioningExecs(executorIds)

    // Tell the executors to exit themselves.
    executorIds.foreach { id =>
      removeExecutor(id, ExecutorKilled)
    }

    // Give some time for the executors to shut themselves down, then forcefully kill any
    // remaining ones. This intentionally ignores the configuration about whether pods
    // should be deleted; only executors that shut down gracefully (and are then collected
    // by the ExecutorPodsLifecycleManager) will respect that configuration.
    val killTask = new Runnable() {
      override def run(): Unit = Utils.tryLogNonFatalError {
        val running = kubernetesClient
          .pods()
          .inNamespace(namespace)
          .withField("status.phase", "Running")
          .withLabel(SPARK_APP_ID_LABEL, applicationId())
          .withLabel(SPARK_ROLE_LABEL, SPARK_POD_EXECUTOR_ROLE)
          .withLabelIn(SPARK_EXECUTOR_ID_LABEL, executorIds: _*)

        if (!running.list().getItems.isEmpty) {
          logInfo(log"Forcefully deleting ${MDC(COUNT, running.list().getItems.size())} pods " +
            log"(out of ${MDC(TOTAL, executorIds.size)}) that are still running after graceful " +
            log"shutdown period.")
          running.delete()
        }
      }
    }
    executorService.schedule(killTask, conf.get(KUBERNETES_DYN_ALLOC_KILL_GRACE_PERIOD),
      TimeUnit.MILLISECONDS)

    // Return an immediate success, since we can't confirm or deny that executors have been
    // actually shut down without waiting too long and blocking the allocation thread, which
    // waits on this future to complete, blocking further allocations / deallocations.
    //
    // This relies a lot on the guarantees of Spark's RPC system, that a message will be
    // delivered to the destination unless there's an issue with the connection, in which
    // case the executor will shut itself down (and the driver, separately, will just declare
    // it as "lost"). Coupled with the allocation manager keeping track of which executors are
    // pending release, returning "true" here means that eventually all the requested executors
    // will be removed.
    //
    // The cleanup timer above is just an optimization to make sure that stuck executors don't
    // stick around in the k8s server. Normally it should never delete any pods at all.
    Future.successful(true)
  }

  override def createDriverEndpoint(): DriverEndpoint = {
    new KubernetesDriverEndpoint()
  }

  val execId = new AtomicInteger(0)

  override protected def createTokenManager(): Option[HadoopDelegationTokenManager] = {
    Some(new HadoopDelegationTokenManager(conf, sc.hadoopConfiguration, driverEndpoint))
  }

  // Accessed only on the driver endpoint, together with executor registration. Keeping these
  // IDs after pod deletion also rejects a registration delayed beyond the deletion event.
  private val registrationFailedExecutorIds = new HashSet[String]

  private[k8s] def excludeExecutorIfUnregistered(executorId: String): Boolean = {
    driverEndpoint.askSync[Boolean](
      KubernetesClusterSchedulerBackend.ExcludeUnregisteredExecutor(executorId))
  }

  override protected def isExecutorExcluded(executorId: String, hostname: String): Boolean = {
    registrationFailedExecutorIds.contains(executorId) || podAllocator.isDeleted(executorId)
  }

  private class KubernetesDriverEndpoint extends DriverEndpoint {

    protected val execIDRequester = new HashMap[RpcAddress, String]

    private def generateExecID(context: RpcCallContext): PartialFunction[Any, Unit] = {
      case x: GenerateExecID =>
        val newId = execId.incrementAndGet().toString
        context.reply(newId)
        val executorAddress = context.senderAddress
        execIDRequester(executorAddress) = newId
        // Generally this should complete quickly but safer to not block in-case we're in the
        // middle of an etcd fail over or otherwise slower writes.
        val labelTask = new Runnable() {
          override def run(): Unit = Utils.tryLogNonFatalError {
            // Label the pod with it's exec ID
            kubernetesClient.pods()
              .inNamespace(namespace)
              .withName(x.podName)
              .patch(PATCH_CONTEXT, new PodBuilder()
                .withNewMetadata()
                .addToLabels(SPARK_EXECUTOR_ID_LABEL, newId)
                .endMetadata()
                .build())
          }
        }
        executorService.execute(labelTask)
    }
    private def ignoreRegisterExecutorAtStoppedContext: PartialFunction[Any, Unit] = {
      case _: RegisterExecutor if sc.isStopped => // No-op
    }

    private def excludeUnregisteredExecutor(context: RpcCallContext): PartialFunction[Any, Unit] = {
      case KubernetesClusterSchedulerBackend.ExcludeUnregisteredExecutor(executorId) =>
        // This decision is serialized with RegisterExecutor on this endpoint.
        val unregistered = !getExecutorIds().contains(executorId)
        if (unregistered) {
          registrationFailedExecutorIds += executorId
        }
        context.reply(unregistered)
    }

    override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] =
      excludeUnregisteredExecutor(context).orElse(generateExecID(context)).orElse(
        ignoreRegisterExecutorAtStoppedContext.orElse(
          super.receiveAndReply(context)))

    override def onDisconnected(rpcAddress: RpcAddress): Unit = {
      val execId = addressToExecutorId.get(rpcAddress)
      execId match {
        case Some(id) =>
          executorsPendingDecommission.get(id) match {
            case Some(host) =>
              // We don't pass through the host because by convention the
              // host is only populated if the entire host is going away
              // and we don't know if that's the case or just one container.
              removeExecutor(id, ExecutorDecommission(None))
            case _ =>
              // Don't do anything besides disabling the executor - allow the K8s API events to
              // drive the rest of the lifecycle decisions.
              // If it's disconnected due to network issues eventually heartbeat will clear it up.
              disableExecutor(id)
          }
        case _ =>
          val newExecId = execIDRequester.get(rpcAddress)
          newExecId match {
            case Some(id) =>
              execIDRequester -= rpcAddress
              // Expected, executors re-establish a connection with an ID
            case _ =>
              logDebug(s"No executor found for ${rpcAddress}")
          }
      }
    }
  }

}

private[spark] object KubernetesClusterSchedulerBackend {
  private[k8s] case class ExcludeUnregisteredExecutor(executorId: String)
}
