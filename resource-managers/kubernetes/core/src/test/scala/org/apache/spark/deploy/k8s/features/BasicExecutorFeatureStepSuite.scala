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
package org.apache.spark.deploy.k8s.features

import java.util.Locale

import scala.jdk.CollectionConverters._

import com.google.common.net.InternetDomainName
import io.fabric8.kubernetes.api.model._
import org.scalatest.BeforeAndAfter

import org.apache.spark.{SecurityManager, SparkConf, SparkException, SparkFunSuite, SparkIllegalArgumentException, SSLOptions}
import org.apache.spark.deploy.k8s.{KubernetesExecutorConf, KubernetesTestConf, SecretVolumeUtils, SparkPod}
import org.apache.spark.deploy.k8s.Config._
import org.apache.spark.deploy.k8s.Constants._
import org.apache.spark.deploy.k8s.KubernetesConf
import org.apache.spark.deploy.k8s.features.KubernetesFeaturesTestUtils.TestResourceInformation
import org.apache.spark.internal.config
import org.apache.spark.internal.config._
import org.apache.spark.internal.config.Python._
import org.apache.spark.resource._
import org.apache.spark.resource.ResourceUtils._
import org.apache.spark.resource.TestResourceIDs._
import org.apache.spark.rpc.RpcEndpointAddress
import org.apache.spark.scheduler.cluster.CoarseGrainedSchedulerBackend
import org.apache.spark.util.Utils

class BasicExecutorFeatureStepSuite extends SparkFunSuite with BeforeAndAfter {

  private val DRIVER_HOSTNAME = "localhost"
  private val DRIVER_PORT = 7098
  private val DRIVER_ADDRESS = RpcEndpointAddress(
    DRIVER_HOSTNAME,
    DRIVER_PORT.toInt,
    CoarseGrainedSchedulerBackend.ENDPOINT_NAME)
  private val DRIVER_POD_NAME = "driver-pod"

  private val DRIVER_POD_UID = "driver-uid"
  private val RESOURCE_NAME_PREFIX = "base"
  private val EXECUTOR_IMAGE = "executor-image"
  private val CUSTOM_EXECUTOR_LABELS = Map("label1key" -> "label1value")
  private var defaultProfile: ResourceProfile = _
  private val TEST_IMAGE_PULL_SECRETS = Seq("my-1secret-1", "my-secret-2")
  private val TEST_IMAGE_PULL_SECRET_OBJECTS =
    TEST_IMAGE_PULL_SECRETS.map { secret =>
      new LocalObjectReferenceBuilder().withName(secret).build()
    }
  private val DRIVER_POD = new PodBuilder()
    .withNewMetadata()
      .withName(DRIVER_POD_NAME)
      .withUid(DRIVER_POD_UID)
      .endMetadata()
    .withNewSpec()
      .withNodeName("some-node")
      .endSpec()
    .withNewStatus()
      .withHostIP("192.168.99.100")
      .endStatus()
    .build()
  private var baseConf: SparkConf = _

  before {
    baseConf = new SparkConf(false)
      .set(KUBERNETES_DRIVER_POD_NAME, DRIVER_POD_NAME)
      .set(KUBERNETES_EXECUTOR_POD_NAME_PREFIX, RESOURCE_NAME_PREFIX)
      .set(CONTAINER_IMAGE, EXECUTOR_IMAGE)
      .set(KUBERNETES_DRIVER_SUBMIT_CHECK, true)
      .set(config.DRIVER_HOST_ADDRESS, DRIVER_HOSTNAME)
      .set(config.DRIVER_PORT, DRIVER_PORT)
      .set(IMAGE_PULL_SECRETS, TEST_IMAGE_PULL_SECRETS)
      .set("spark.kubernetes.resource.type", "java")
    initDefaultProfile(baseConf)
  }

  private def newExecutorConf(
      environment: Map[String, String] = Map.empty): KubernetesExecutorConf = {
    KubernetesTestConf.createExecutorConf(
      sparkConf = baseConf,
      driverPod = Some(DRIVER_POD),
      labels = CUSTOM_EXECUTOR_LABELS,
      environment = environment)
  }

  private def initDefaultProfile(baseConf: SparkConf): Unit = {
    ResourceProfile.clearDefaultProfile()
    defaultProfile = ResourceProfile.getOrCreateDefaultProfile(baseConf)
  }

  test("executor node name always comes from the Downward API") {
    initDefaultProfile(baseConf)
    val step = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
    val pod = step.configurePod(SparkPod.initialPod())
    val env = pod.container.getEnv.asScala.map(e => e.getName -> e).toMap
    assert(env(ENV_EXECUTOR_NODE_NAME).getValueFrom.getFieldRef.getFieldPath == "spec.nodeName")
    assert(env(ENV_EXECUTOR_POD_IP).getValueFrom.getFieldRef.getFieldPath == "status.podIP")
  }

  test("test spark resource missing vendor") {
    baseConf.set(EXECUTOR_GPU_ID.amountConf, "2")
    val error = intercept[SparkException] {
      initDefaultProfile(baseConf)
      val step = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
      val executor = step.configurePod(SparkPod.initialPod())
    }.getMessage()
    assert(error.contains("Resource: gpu was requested, but vendor was not specified"))
  }

  test("test spark resource missing amount") {
    baseConf.set(EXECUTOR_GPU_ID.vendorConf, "nvidia.com")
    val error = intercept[SparkException] {
      initDefaultProfile(baseConf)
      val step = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
      val executor = step.configurePod(SparkPod.initialPod())
    }.getMessage()
    assert(error.contains("You must specify an amount for gpu"))
  }

  test("SPARK-52933: Verify if the executor cpu request exceeds limit") {
    baseConf.set(KUBERNETES_EXECUTOR_REQUEST_CORES, "2")
    baseConf.set(KUBERNETES_EXECUTOR_LIMIT_CORES, "1")
    val error = intercept[IllegalArgumentException] {
      initDefaultProfile(baseConf)
      val step = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
      val executor = step.configurePod(SparkPod.initialPod())
    }.getMessage()
    assert(error.contains("cpu request (2) should be less than or equal to cpu limit (1)"))
  }

  test("SPARK-53096: Check the default value of terminationGracePeriodSeconds") {
    initDefaultProfile(baseConf)
    val step = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
    val executor = step.configurePod(SparkPod.initialPod())
    assert(executor.pod.getSpec.getTerminationGracePeriodSeconds === 30)
  }

  test("SPARK-53096: Support spark.kubernetes.executor.terminationGracePeriodSeconds") {
    val m = intercept[SparkIllegalArgumentException] {
      baseConf.set(KUBERNETES_EXECUTOR_TERMINATION_GRACE_PERIOD_SECONDS, -1L)
      initDefaultProfile(baseConf)
      new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
        .configurePod(SparkPod.initialPod())
    }.getMessage
    assert(m.contains("terminationGracePeriodSeconds must be non-negative"))

    baseConf.set(KUBERNETES_EXECUTOR_TERMINATION_GRACE_PERIOD_SECONDS, 0L)
    initDefaultProfile(baseConf)
    val step = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
    val executor = step.configurePod(SparkPod.initialPod())
    assert(executor.pod.getSpec.getTerminationGracePeriodSeconds === 0L)
  }

  test("Set allowPrivilegeEscalation to false on the executor container by default") {
    initDefaultProfile(baseConf)
    val step = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
    val executor = step.configurePod(SparkPod.initialPod())
    assert(executor.container.getSecurityContext.getAllowPrivilegeEscalation === false)
  }

  test("Support spark.kubernetes.executor.securityContext.allowPrivilegeEscalation") {
    baseConf.set(KUBERNETES_EXECUTOR_ALLOW_PRIVILEGE_ESCALATION, true)
    initDefaultProfile(baseConf)
    val step = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
    val executor = step.configurePod(SparkPod.initialPod())
    assert(executor.container.getSecurityContext.getAllowPrivilegeEscalation === true)
  }

  test("executor allowPrivilegeEscalation falls back to the shared config") {
    baseConf.set(KUBERNETES_ALLOW_PRIVILEGE_ESCALATION, true)
    initDefaultProfile(baseConf)
    val step = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
    val executor = step.configurePod(SparkPod.initialPod())
    assert(executor.container.getSecurityContext.getAllowPrivilegeEscalation === true)
  }

  test("basic executor pod with resources") {
    val fpgaResourceID = new ResourceID(SPARK_EXECUTOR_PREFIX, FPGA)
    val gpuExecutorResourceID = new ResourceID(SPARK_EXECUTOR_PREFIX, GPU)
    val gpuResources =
      Map(("nvidia.com/gpu" -> TestResourceInformation(gpuExecutorResourceID, "2", "nvidia.com")),
      ("foo.com/fpga" -> TestResourceInformation(fpgaResourceID, "1", "foo.com")))
    gpuResources.foreach { case (_, testRInfo) =>
      baseConf.set(testRInfo.rId.amountConf, testRInfo.count)
      baseConf.set(testRInfo.rId.vendorConf, testRInfo.vendor)
    }
    initDefaultProfile(baseConf)
    val step = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
    val executor = step.configurePod(SparkPod.initialPod())

    assert(executor.container.getResources.getLimits.size() === 3)
    assert(amountAndFormat(executor.container.getResources
      .getLimits.get("memory")) === "1408Mi")
    gpuResources.foreach { case (k8sName, testRInfo) =>
      assert(amountAndFormat(
        executor.container.getResources.getLimits.get(k8sName)) === testRInfo.count)
    }
  }

  test("basic executor pod has reasonable defaults") {
    val conf = newExecutorConf()
    val step = new BasicExecutorFeatureStep(conf, defaultProfile)
    val executor = step.configurePod(SparkPod.initialPod())

    // The executor pod name and default labels.
    assert(executor.pod.getMetadata.getName === s"$RESOURCE_NAME_PREFIX-exec-1")

    // Check custom and preset labels are as expected
    CUSTOM_EXECUTOR_LABELS.foreach { case (k, v) =>
      assert(executor.pod.getMetadata.getLabels.get(k) === v)
    }
    assert(executor.pod.getMetadata.getLabels === conf.labels.asJava)

    assert(executor.pod.getSpec.getImagePullSecrets.asScala === TEST_IMAGE_PULL_SECRET_OBJECTS)

    // There is exactly 1 container with 1 volume mount and default memory limits.
    // Default memory limit is 1024M + 384M (minimum overhead constant).
    assert(executor.container.getImage === EXECUTOR_IMAGE)
    assert(executor.container.getVolumeMounts.size() == 1)
    assert(executor.container.getResources.getLimits.size() === 1)
    assert(amountAndFormat(executor.container.getResources
      .getLimits.get("memory")) === "1408Mi")

    // The pod has no node selector, and 1 volume.
    assert(executor.pod.getSpec.getNodeSelector.isEmpty)
    assert(executor.pod.getSpec.getVolumes.size() == 1)

    checkEnv(executor, baseConf, Map())
    checkOwnerReferences(executor.pod, DRIVER_POD_UID)
  }

  def withPodNamePrefix(f: => Unit): Unit = {
    val namePrefixOld = baseConf.get(KUBERNETES_EXECUTOR_POD_NAME_PREFIX)
    try {
      f
    } finally {
      namePrefixOld.foreach(baseConf.set(KUBERNETES_EXECUTOR_POD_NAME_PREFIX, _))
    }
  }

  test("executor pod hostnames get truncated to 63 characters") {
    withPodNamePrefix {
      val longPodNamePrefix = "loremipsumdolorsitametvimatelitrefficiendisuscipianturvixlegeresple"
      baseConf.remove(KUBERNETES_EXECUTOR_POD_NAME_PREFIX)
      baseConf.set("spark.app.name", longPodNamePrefix)
      initDefaultProfile(baseConf)
      val step = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
      assert(step.configurePod(SparkPod.initialPod()).pod.getSpec.getHostname.length ===
        KUBERNETES_DNS_LABEL_NAME_MAX_LENGTH)
    }
  }

  test("SPARK-35460: invalid PodNamePrefixes") {
    withPodNamePrefix {
      Seq("_123", "spark_exec", "spark@", "a".repeat(238)).foreach { invalid =>
        baseConf.set(KUBERNETES_EXECUTOR_POD_NAME_PREFIX, invalid)
        checkError(
          exception = intercept[SparkIllegalArgumentException](newExecutorConf()),
          condition = "INVALID_CONF_VALUE.REQUIREMENT",
          parameters = Map(
              "confName" -> KUBERNETES_EXECUTOR_POD_NAME_PREFIX.key,
              "confValue" -> invalid,
              "confRequirement" -> ("must conform https://kubernetes.io/docs/concepts/overview/" +
                "working-with-objects/names/#dns-subdomain-names and the value length <= 237")))
      }
    }
  }

  test("hostname truncation generates valid host names") {
    withPodNamePrefix {
      val invalidPrefix = "abcdef-*_/[]{}+==.,;'\"-----------------------------------------------"
      baseConf.remove(KUBERNETES_EXECUTOR_POD_NAME_PREFIX)
      baseConf.set("spark.app.name", invalidPrefix)
      initDefaultProfile(baseConf)
      val step = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
      val hostname = step.configurePod(SparkPod.initialPod()).pod.getSpec().getHostname()
      assert(hostname.length <= KUBERNETES_DNS_LABEL_NAME_MAX_LENGTH)
      assert(InternetDomainName.isValid(hostname))
    }
  }

  test("deployment allocator uses restartPolicy Always and lowercase hostnames") {
    baseConf.set(KUBERNETES_ALLOCATION_PODS_ALLOCATOR, "deployment")
    initDefaultProfile(baseConf)
    val executorConf = KubernetesConf.createExecutorConf(
      sparkConf = baseConf,
      executorId = "EXECID",
      appId = KubernetesTestConf.APP_ID,
      driverPod = Some(DRIVER_POD),
      authSecret = None,
      sslRpcPasswordEnvs = Map.empty)
    val step = new BasicExecutorFeatureStep(executorConf, defaultProfile)
    val executor = step.configurePod(SparkPod.initialPod())

    val hostname = executor.pod.getSpec.getHostname
    assert(hostname === hostname.toLowerCase(Locale.ROOT))
    assert(InternetDomainName.isValid(hostname))
    assert(executor.pod.getSpec.getRestartPolicy === "Always")
  }

  test("classpath and extra java options get translated into environment variables") {
    baseConf.set(config.EXECUTOR_JAVA_OPTIONS, "foo=bar")
    baseConf.set(config.EXECUTOR_CLASS_PATH, "bar=baz")
    initDefaultProfile(baseConf)
    val kconf = newExecutorConf(environment = Map("qux" -> "quux"))
    val step = new BasicExecutorFeatureStep(kconf, defaultProfile)
    val executor = step.configurePod(SparkPod.initialPod())

    checkEnv(executor, baseConf,
      Map("SPARK_JAVA_OPT_0" -> "foo=bar",
        ENV_CLASSPATH -> "bar=baz",
        "qux" -> "quux"))
    checkOwnerReferences(executor.pod, DRIVER_POD_UID)
  }

  test("SPARK-59798: extra library path gets translated into an environment variable") {
    baseConf.set(config.EXECUTOR_LIBRARY_PATH, "/opt/lib1:/opt/lib2")
    initDefaultProfile(baseConf)
    val step = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
    val executor = step.configurePod(SparkPod.initialPod())

    checkEnv(executor, baseConf, Map(ENV_EXECUTOR_LIBRARY_PATH -> "/opt/lib1:/opt/lib2"))
  }

  test("SPARK-32655 Support appId/execId placeholder in SPARK_EXECUTOR_DIRS") {
    val kconf = newExecutorConf(environment = Map(ENV_EXECUTOR_DIRS ->
      "/p1/SPARK_APPLICATION_ID/SPARK_EXECUTOR_ID,/p2/SPARK_APPLICATION_ID/SPARK_EXECUTOR_ID"))
    val step = new BasicExecutorFeatureStep(kconf, defaultProfile)
    val executor = step.configurePod(SparkPod.initialPod())

    checkEnv(executor, baseConf, Map(ENV_EXECUTOR_DIRS ->
      s"/p1/${KubernetesTestConf.APP_ID}/1,/p2/${KubernetesTestConf.APP_ID}/1"))
  }

  test("SPARK-49190: Add SPARK_EXECUTOR_ATTRIBUTE_(APP|EXECUTOR)_ID if CUSTOM_EXECUTOR_LOG_URL" +
      " is defined") {
    val conf = baseConf.clone()
      .set(UI.CUSTOM_EXECUTOR_LOG_URL, "https://custom-executor-log-server/")
    val kconf = KubernetesTestConf.createExecutorConf(sparkConf = conf)
    val step = new BasicExecutorFeatureStep(kconf, defaultProfile)
    val executor = step.configurePod(SparkPod.initialPod())
    checkEnv(executor, conf, Map(
      ENV_EXECUTOR_ATTRIBUTE_APP_ID -> KubernetesTestConf.APP_ID,
      ENV_EXECUTOR_ATTRIBUTE_EXECUTOR_ID -> KubernetesTestConf.EXECUTOR_ID))
  }

  test("SPARK-62853: spark.executorEnv.* with $(VAR) references come after the others") {
    // Kubernetes expands $(VAR) only with the env vars defined earlier in the container.
    val env = Map(
      "REGION" -> "us-west-2",
      "ZONE" -> "us-west-2a",
      "SPARK_EXECUTOR_ATTRIBUTE_REGION" -> "$(REGION)",
      "SPARK_EXECUTOR_ATTRIBUTE_ZONE" -> "$(ZONE)")
    // The iteration order of SparkConf entries changes with their number.
    Seq(0, 20, 50, 100).foreach { numExtraConfs =>
      val conf = baseConf.clone()
      (0 until numExtraConfs).foreach(i => conf.set(s"spark.test.conf$i", "value"))
      val kconf = KubernetesTestConf.createExecutorConf(sparkConf = conf, environment = env)
      val executor = new BasicExecutorFeatureStep(kconf, defaultProfile)
        .configurePod(SparkPod.initialPod())
      assert(executor.container.getEnv.asScala.map(_.getName).filter(env.contains).toSeq === Seq(
        "REGION", "ZONE", "SPARK_EXECUTOR_ATTRIBUTE_REGION", "SPARK_EXECUTOR_ATTRIBUTE_ZONE"))
    }
  }

  test("SPARK-53944, SPARK-58748: Support spark.kubernetes.executor.useDriverPodIP") {
    Seq(
      (false, "10.138.148.230", "localhost"),
      (true, "10.138.148.230", "10.138.148.230"),
      (true, "bindAddress", "bindAddress"),
      (true, "2001:DB8:0:0::BEEF", "[2001:db8::beef]"),
      (true, "0.0.0.0", "localhost"),
      (true, "::", "localhost"),
      (true, "[::]", "localhost"),
      (true, "0:0:0:0:0:0:0:0", "localhost")).foreach {
      case (flag, bindAddress, address) =>
        val conf = baseConf.clone()
          .set(DRIVER_BIND_ADDRESS, bindAddress)
          .set(KUBERNETES_EXECUTOR_USE_DRIVER_POD_IP, flag)
        val kconf = KubernetesTestConf.createExecutorConf(sparkConf = conf)
        val step = new BasicExecutorFeatureStep(kconf, defaultProfile)
        val executor = step.configurePod(SparkPod.initialPod())
        checkEnv(executor, conf, Map(
          ENV_DRIVER_URL -> s"spark://CoarseGrainedScheduler@$address:7098"))
    }
  }

  test("test executor pyspark memory") {
    baseConf.set("spark.kubernetes.resource.type", "python")
    baseConf.set(PYSPARK_EXECUTOR_MEMORY, 42L)
    initDefaultProfile(baseConf)
    val step = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
    val executor = step.configurePod(SparkPod.initialPod())
    // This is checking that basic executor + executorMemory = 1408 + 42 = 1450
    assert(amountAndFormat(executor.container.getResources.getRequests.get("memory")) === "1450Mi")
  }

  test("auth secret propagation") {
    val conf = baseConf.clone()
      .set(config.NETWORK_AUTH_ENABLED, true)
      .set("spark.master", "k8s://127.0.0.1")

    val secMgr = new SecurityManager(conf)
    secMgr.initializeAuth()

    val step = new BasicExecutorFeatureStep(
      KubernetesTestConf.createExecutorConf(
        sparkConf = conf,
        authSecret = Option(secMgr.getSecretKey())),
      defaultProfile)

    val executor = step.configurePod(SparkPod.initialPod())
    checkEnv(executor, conf, Map(SecurityManager.ENV_AUTH_SECRET -> secMgr.getSecretKey()))
  }

  test("Auth secret shouldn't propagate if files are loaded.") {
    withSecretFile("some-secret") { secretFile =>
      val conf = baseConf.clone()
        .set(config.NETWORK_AUTH_ENABLED, true)
        .set(config.AUTH_SECRET_FILE, secretFile.getAbsolutePath)
        .set("spark.master", "k8s://127.0.0.1")
      val secMgr = new SecurityManager(conf)
      secMgr.initializeAuth()
      val step = new BasicExecutorFeatureStep(
        KubernetesTestConf.createExecutorConf(
          sparkConf = conf,
          authSecret = Option(secMgr.getSecretKey())),
        defaultProfile)

      val executor = step.configurePod(SparkPod.initialPod())
      assert(!KubernetesFeaturesTestUtils.containerHasEnvVar(
        executor.container, SecurityManager.ENV_AUTH_SECRET))
    }
  }

  test("auth secret propagation via KubernetesExecutorConf without SecurityManager") {
    val conf = baseConf.clone()
      .set(config.NETWORK_AUTH_ENABLED, true)
      .set("spark.master", "k8s://127.0.0.1")

    val k8sConf = KubernetesTestConf.createExecutorConf(
      sparkConf = conf,
      authSecret = Some("my-auth-secret"))
    val step = new BasicExecutorFeatureStep(k8sConf, defaultProfile)

    val executor = step.configurePod(SparkPod.initialPod())
    checkEnv(executor, conf, Map(SecurityManager.ENV_AUTH_SECRET -> "my-auth-secret"))
  }

  test("SPARK-58776: SSL RPC password propagation") {
    val conf = baseConf.clone()
      .set("spark.ssl.rpc.enabled", "true")
      .set("spark.ssl.rpc.keyStorePassword", "keyStorePass")
      .set("spark.ssl.rpc.keyPassword", "keyPass")
      .set("spark.ssl.rpc.privateKeyPassword", "privateKeyPass")
      .set("spark.ssl.rpc.trustStorePassword", "trustStorePass")

    val secMgr = new SecurityManager(conf)
    val step = new BasicExecutorFeatureStep(
      KubernetesTestConf.createExecutorConf(
        sparkConf = conf,
        sslRpcPasswordEnvs = secMgr.getEnvironmentForSslRpcPasswords),
      defaultProfile)

    val executor = step.configurePod(SparkPod.initialPod())
    checkEnv(executor, conf, Map(
      SSLOptions.ENV_RPC_SSL_KEY_STORE_PASSWORD -> "keyStorePass",
      SSLOptions.ENV_RPC_SSL_KEY_PASSWORD -> "keyPass",
      SSLOptions.ENV_RPC_SSL_PRIVATE_KEY_PASSWORD -> "privateKeyPass",
      SSLOptions.ENV_RPC_SSL_TRUST_STORE_PASSWORD -> "trustStorePass"))
  }

  test("SPARK-58776: SSL RPC passwords are escaped for Kubernetes env var expansion") {
    val conf = baseConf.clone()
      .set("spark.ssl.rpc.enabled", "true")
      .set("spark.ssl.rpc.keyStorePassword", "pa$$word$(SPARK_EXECUTOR_ID)")
      .set("spark.ssl.rpc.keyPassword", "keyPass")
      .set("spark.ssl.rpc.privateKeyPassword", "privateKeyPass")
      .set("spark.ssl.rpc.trustStorePassword", "trustStorePass")

    val secMgr = new SecurityManager(conf)
    val step = new BasicExecutorFeatureStep(
      KubernetesTestConf.createExecutorConf(
        sparkConf = conf,
        sslRpcPasswordEnvs = secMgr.getEnvironmentForSslRpcPasswords),
      defaultProfile)

    val executor = step.configurePod(SparkPod.initialPod())
    checkEnv(executor, conf, Map(
      SSLOptions.ENV_RPC_SSL_KEY_STORE_PASSWORD -> "pa$$$$word$$(SPARK_EXECUTOR_ID)",
      SSLOptions.ENV_RPC_SSL_KEY_PASSWORD -> "keyPass",
      SSLOptions.ENV_RPC_SSL_PRIVATE_KEY_PASSWORD -> "privateKeyPass",
      SSLOptions.ENV_RPC_SSL_TRUST_STORE_PASSWORD -> "trustStorePass"))
  }

  test("SPARK-58776: SSL RPC passwords shouldn't override an explicit secretKeyRef") {
    val conf = baseConf.clone()
      .set("spark.ssl.rpc.enabled", "true")
      .set("spark.ssl.rpc.keyStorePassword", "keyStorePass")
      .set("spark.ssl.rpc.trustStorePassword", "trustStorePass")

    val secMgr = new SecurityManager(conf)
    val step = new BasicExecutorFeatureStep(
      KubernetesTestConf.createExecutorConf(
        sparkConf = conf,
        secretEnvNamesToKeyRefs = Map(
          SSLOptions.ENV_RPC_SSL_KEY_STORE_PASSWORD -> "rpc-secret:keystore-password"),
        sslRpcPasswordEnvs = secMgr.getEnvironmentForSslRpcPasswords),
      defaultProfile)

    val executor = step.configurePod(SparkPod.initialPod())
    checkEnv(executor, conf, Map(
      SSLOptions.ENV_RPC_SSL_TRUST_STORE_PASSWORD -> "trustStorePass"))
  }

  test("SPARK-58776: SSL RPC passwords shouldn't override an explicit spark.executorEnv entry") {
    val conf = baseConf.clone()
      .set("spark.ssl.rpc.enabled", "true")
      .set("spark.ssl.rpc.keyStorePassword", "keyStorePass")
      .set("spark.ssl.rpc.trustStorePassword", "trustStorePass")
      .set(s"spark.executorEnv.${SSLOptions.ENV_RPC_SSL_KEY_STORE_PASSWORD}", "userKeyStorePass")

    val secMgr = new SecurityManager(conf)
    val step = new BasicExecutorFeatureStep(
      KubernetesTestConf.createExecutorConf(
        sparkConf = conf,
        sslRpcPasswordEnvs = secMgr.getEnvironmentForSslRpcPasswords),
      defaultProfile)

    val executor = step.configurePod(SparkPod.initialPod())
    checkEnv(executor, conf, Map(
      SSLOptions.ENV_RPC_SSL_KEY_STORE_PASSWORD -> "userKeyStorePass",
      SSLOptions.ENV_RPC_SSL_TRUST_STORE_PASSWORD -> "trustStorePass"))
  }

  test("SPARK-58776: SSL RPC passwords shouldn't override an env var predefined on the " +
    "pod template") {
    val conf = baseConf.clone()
      .set("spark.ssl.rpc.enabled", "true")
      .set("spark.ssl.rpc.keyStorePassword", "keyStorePass")
      .set("spark.ssl.rpc.trustStorePassword", "trustStorePass")

    val secMgr = new SecurityManager(conf)
    val step = new BasicExecutorFeatureStep(
      KubernetesTestConf.createExecutorConf(
        sparkConf = conf,
        sslRpcPasswordEnvs = secMgr.getEnvironmentForSslRpcPasswords),
      defaultProfile)

    val templatePod = SparkPod.initialPod()
    val templateContainer = new ContainerBuilder(templatePod.container)
      .addNewEnv()
        .withName(SSLOptions.ENV_RPC_SSL_KEY_STORE_PASSWORD)
        .withNewValueFrom()
          .withNewSecretKeyRef()
            .withKey("keystore-password")
            .withName("rpc-secret")
            .endSecretKeyRef()
          .endValueFrom()
        .endEnv()
      .build()

    val executor = step.configurePod(SparkPod(templatePod.pod, templateContainer))
    checkEnv(executor, conf, Map(
      SSLOptions.ENV_RPC_SSL_KEY_STORE_PASSWORD -> null,
      SSLOptions.ENV_RPC_SSL_TRUST_STORE_PASSWORD -> "trustStorePass"))
  }

  test("SPARK-58776: SSL RPC passwords aren't injected when the pod template uses envFrom") {
    BasicExecutorFeatureStep.sslRpcEnvFromWarned.set(false)
    val conf = baseConf.clone()
      .set("spark.ssl.rpc.enabled", "true")
      .set("spark.ssl.rpc.keyStorePassword", "keyStorePass")
      .set("spark.ssl.rpc.trustStorePassword", "trustStorePass")

    val secMgr = new SecurityManager(conf)
    val executorConf = KubernetesTestConf.createExecutorConf(
      sparkConf = conf,
      sslRpcPasswordEnvs = secMgr.getEnvironmentForSslRpcPasswords)

    val templatePod = SparkPod.initialPod()
    val templateContainer = new ContainerBuilder(templatePod.container)
      .addNewEnvFrom()
        .withNewSecretRef()
          .withName("rpc-secret")
          .endSecretRef()
        .endEnvFrom()
      .build()

    val logAppender = new LogAppender("SSL RPC passwords with envFrom")
    var executors: Seq[SparkPod] = Seq.empty
    withLogAppender(logAppender) {
      executors = Seq.fill(2) {
        new BasicExecutorFeatureStep(executorConf, defaultProfile)
          .configurePod(SparkPod(templatePod.pod, templateContainer))
      }
    }
    executors.foreach { executor =>
      SSLOptions.SPARK_RPC_SSL_PASSWORD_ENVS.foreach { env =>
        assert(!KubernetesFeaturesTestUtils.containerHasEnvVar(executor.container, env))
      }
      assert(executor.container.getEnvFrom.asScala.map(_.getSecretRef.getName) ===
        Seq("rpc-secret"))
    }
    val warnings = logAppender.loggingEvents
      .map(_.getMessage.getFormattedMessage)
      .filter(_.contains("envFrom"))
    assert(warnings.size === 1)
    assert(warnings.head.contains(SSLOptions.ENV_RPC_SSL_KEY_STORE_PASSWORD))
    assert(warnings.head.contains(SSLOptions.ENV_RPC_SSL_TRUST_STORE_PASSWORD))
    assert(!warnings.head.contains("keyStorePass"))
    assert(!warnings.head.contains("trustStorePass"))
  }

  test("SPARK-58776: SSL RPC passwords inherited from the global spark.ssl.* namespace propagate") {
    val conf = baseConf.clone()
      .set("spark.ssl.enabled", "true")
      .set("spark.ssl.keyStorePassword", "globalKeyStorePass")
      .set("spark.ssl.trustStorePassword", "globalTrustStorePass")
      .set("spark.ssl.rpc.enabled", "true")

    val secMgr = new SecurityManager(conf)
    val step = new BasicExecutorFeatureStep(
      KubernetesTestConf.createExecutorConf(
        sparkConf = conf,
        sslRpcPasswordEnvs = secMgr.getEnvironmentForSslRpcPasswords),
      defaultProfile)

    val executor = step.configurePod(SparkPod.initialPod())
    checkEnv(executor, conf, Map(
      SSLOptions.ENV_RPC_SSL_KEY_STORE_PASSWORD -> "globalKeyStorePass",
      SSLOptions.ENV_RPC_SSL_TRUST_STORE_PASSWORD -> "globalTrustStorePass"))
  }

  test("SPARK-32661 test executor offheap memory") {
    baseConf.set(MEMORY_OFFHEAP_ENABLED, true)
    baseConf.set("spark.memory.offHeap.size", "42m")
    initDefaultProfile(baseConf)

    val step = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
    val executor = step.configurePod(SparkPod.initialPod())
    // This is checking that basic executor + executorMemory = 1408 + 42 = 1450
    assert(amountAndFormat(executor.container.getResources.getRequests.get("memory")) === "1450Mi")
  }

  test("basic resourceprofile") {
    baseConf.set("spark.kubernetes.resource.type", "python")
    initDefaultProfile(baseConf)
    val rpb = new ResourceProfileBuilder()
    val ereq = new ExecutorResourceRequests()
    val treq = new TaskResourceRequests()
    ereq.cores(4).memory("2g").memoryOverhead("1g").pysparkMemory("3g")
    treq.cpus(2)
    rpb.require(ereq).require(treq)
    val rp = rpb.build()
    val step = new BasicExecutorFeatureStep(newExecutorConf(), rp)
    val executor = step.configurePod(SparkPod.initialPod())

    assert(amountAndFormat(executor.container.getResources
      .getRequests.get("cpu")) === "4")
    assert(amountAndFormat(executor.container.getResources
      .getLimits.get("memory")) === "6144Mi")
  }

  test("resourceprofile with gpus") {
    val rpb = new ResourceProfileBuilder()
    val ereq = new ExecutorResourceRequests()
    val treq = new TaskResourceRequests()
    ereq.cores(2).resource("gpu", 2, "/path/getGpusResources.sh", "nvidia.com")
    treq.cpus(1)
    rpb.require(ereq).require(treq)
    val rp = rpb.build()
    val step = new BasicExecutorFeatureStep(newExecutorConf(), rp)
    val executor = step.configurePod(SparkPod.initialPod())

    assert(amountAndFormat(executor.container.getResources
      .getLimits.get("memory")) === "1408Mi")
    assert(amountAndFormat(executor.container.getResources
      .getRequests.get("cpu")) === "2")

    assert(executor.container.getResources.getLimits.size() === 2)
    assert(amountAndFormat(executor.container.getResources.getLimits.get("nvidia.com/gpu")) === "2")
  }

  test("Verify spark conf dir is mounted as configmap volume on executor pod's container.") {
    val baseDriverPod = SparkPod.initialPod()
    val step = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
    val podConfigured = step.configurePod(baseDriverPod)
    assert(SecretVolumeUtils.containerHasVolume(podConfigured.container,
      SPARK_CONF_VOLUME_EXEC, SPARK_CONF_DIR_INTERNAL))
    assert(SecretVolumeUtils.podHasVolume(podConfigured.pod, SPARK_CONF_VOLUME_EXEC))
  }

  test("SPARK-34316 Disable configmap volume on executor pod's container") {
    baseConf.set(KUBERNETES_EXECUTOR_DISABLE_CONFIGMAP, true)
    val baseDriverPod = SparkPod.initialPod()
    val step = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
    val podConfigured = step.configurePod(baseDriverPod)
    assert(!SecretVolumeUtils.containerHasVolume(podConfigured.container,
      SPARK_CONF_VOLUME_EXEC, SPARK_CONF_DIR_INTERNAL))
    assert(!SecretVolumeUtils.podHasVolume(podConfigured.pod, SPARK_CONF_VOLUME_EXEC))
  }

  test("SPARK-40065 Mount configmap on executors with non-default profile as well") {
    val baseDriverPod = SparkPod.initialPod()
    val rp = new ResourceProfileBuilder().build()
    val step = new BasicExecutorFeatureStep(newExecutorConf(), rp)
    val podConfigured = step.configurePod(baseDriverPod)
    assert(SecretVolumeUtils.containerHasVolume(podConfigured.container,
      SPARK_CONF_VOLUME_EXEC, SPARK_CONF_DIR_INTERNAL))
    assert(SecretVolumeUtils.podHasVolume(podConfigured.pod, SPARK_CONF_VOLUME_EXEC))
  }

  test("SPARK-40065 Disable configmap volume on executor pod's container (non-default profile)") {
    baseConf.set(KUBERNETES_EXECUTOR_DISABLE_CONFIGMAP, true)
    val baseDriverPod = SparkPod.initialPod()
    val rp = new ResourceProfileBuilder().build()
    val step = new BasicExecutorFeatureStep(newExecutorConf(), rp)
    val podConfigured = step.configurePod(baseDriverPod)
    assert(!SecretVolumeUtils.containerHasVolume(podConfigured.container,
      SPARK_CONF_VOLUME_EXEC, SPARK_CONF_DIR_INTERNAL))
    assert(!SecretVolumeUtils.podHasVolume(podConfigured.pod, SPARK_CONF_VOLUME_EXEC))
  }

  test("SPARK-35482: user correct block manager port for executor pods") {
    try {
      val initPod = SparkPod.initialPod()
      val step1 = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
      val containerPort1 = step1.configurePod(initPod).container.getPorts.get(0)
      assert(containerPort1.getContainerPort === DEFAULT_BLOCKMANAGER_PORT,
        s"should use port no. $DEFAULT_BLOCKMANAGER_PORT as default")

      baseConf.set(BLOCK_MANAGER_PORT, 12345)
      val step2 = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
      val containerPort2 = step2.configurePod(initPod).container.getPorts.get(0)
      assert(containerPort2.getContainerPort === 12345)

      baseConf.set(BLOCK_MANAGER_PORT, 1000)
      val e = intercept[IllegalArgumentException] {
        new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
      }
      assert(e.getMessage.contains("port number must be 0 or in [1024, 65535]"))

      baseConf.set(BLOCK_MANAGER_PORT, 0)
      val step3 = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
      assert(step3.configurePod(initPod).container.getPorts.isEmpty, "random port")
    } finally {
      baseConf.remove(BLOCK_MANAGER_PORT)
    }
  }

  test("SPARK-35969: Make the pod prefix more readable and tallied with K8S DNS Label Names") {
    baseConf.remove(KUBERNETES_EXECUTOR_POD_NAME_PREFIX)
    baseConf.set("spark.app.name", "xyz.abc _i_am_a_app_name_w/_some_abbrs")
    val baseDriverPod = SparkPod.initialPod()
    val step1 = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
    val podConfigured1 = step1.configurePod(baseDriverPod)
    assert(podConfigured1.pod.getMetadata.getName
      .startsWith("xyz-abc-i-am-a-app-name-w-some-abbrs"))

    // scalastyle:off nonascii
    baseConf.set("spark.app.name", "time.is the#most￥valuable_—thing。it's&about?time.")
    // scalastyle:on

    val step2 = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)

    val podConfigured2 = step2.configurePod(baseDriverPod)
    assert(podConfigured2.pod.getMetadata.getName
      .startsWith("time-is-the-most-valuable-thing-it-s-about-time-"))

  }

  test("SPARK-36075: Check executor pod respects nodeSelector/executorNodeSelector") {
    val initPod = SparkPod.initialPod()
    val sparkConf = new SparkConf()
      .set(CONTAINER_IMAGE, "spark-driver:latest")
      .set(s"${KUBERNETES_NODE_SELECTOR_PREFIX}nodeLabelKey", "nodeLabelValue")
      .set(s"${KUBERNETES_EXECUTOR_NODE_SELECTOR_PREFIX}execNodeLabelKey", "execNodeLabelValue")
      .set(s"${KUBERNETES_DRIVER_NODE_SELECTOR_PREFIX}driverNodeLabelKey", "driverNodeLabelValue")

    val executorConf = KubernetesTestConf.createExecutorConf(sparkConf)
    val executor = new BasicExecutorFeatureStep(executorConf, defaultProfile).configurePod(initPod)
    assert(executor.pod.getSpec.getNodeSelector.asScala === Map(
      "nodeLabelKey" -> "nodeLabelValue",
      "execNodeLabelKey" -> "execNodeLabelValue"
    ))
  }

  test(s"SPARK-38194: memory overhead factor precendence") {
    // Choose an executor memory where the default memory overhead is > MEMORY_OVERHEAD_MIN_MIB
    val defaultFactor = EXECUTOR_MEMORY_OVERHEAD_FACTOR.defaultValue.get
    val executorMem = EXECUTOR_MIN_MEMORY_OVERHEAD.defaultValue.get / defaultFactor * 2

    // main app resource, overhead factor
    val sparkConf = new SparkConf(false)
      .set(CONTAINER_IMAGE, "spark-driver:latest")
      .set(EXECUTOR_MEMORY.key, s"${executorMem.toInt}m")

    // New config should take precedence
    val expectedFactor = 0.2
    sparkConf.set(EXECUTOR_MEMORY_OVERHEAD_FACTOR, expectedFactor)
    sparkConf.set(MEMORY_OVERHEAD_FACTOR, 0.3)

    val conf = KubernetesTestConf.createExecutorConf(
      sparkConf = sparkConf)
    ResourceProfile.clearDefaultProfile()
    val resourceProfile = ResourceProfile.getOrCreateDefaultProfile(sparkConf)
    val step = new BasicExecutorFeatureStep(conf, resourceProfile)
    val pod = step.configurePod(SparkPod.initialPod())
    val mem = amountAndFormat(pod.container.getResources.getRequests.get("memory"))
    val expected = (executorMem + executorMem * expectedFactor).toInt
    assert(mem === s"${expected}Mi")
  }

  test(s"SPARK-38194: old memory factor settings is applied if new one isn't given") {
    // Choose an executor memory where the default memory overhead is > MEMORY_OVERHEAD_MIN_MIB
    val defaultFactor = EXECUTOR_MEMORY_OVERHEAD_FACTOR.defaultValue.get
    val executorMem = EXECUTOR_MIN_MEMORY_OVERHEAD.defaultValue.get / defaultFactor * 2

    // main app resource, overhead factor
    val sparkConf = new SparkConf(false)
      .set(CONTAINER_IMAGE, "spark-driver:latest")
      .set(EXECUTOR_MEMORY.key, s"${executorMem.toInt}m")

    // New config should take precedence
    val expectedFactor = 0.3
    sparkConf.set(MEMORY_OVERHEAD_FACTOR, expectedFactor)

    val conf = KubernetesTestConf.createExecutorConf(
      sparkConf = sparkConf)
    ResourceProfile.clearDefaultProfile()
    val resourceProfile = ResourceProfile.getOrCreateDefaultProfile(sparkConf)
    val step = new BasicExecutorFeatureStep(conf, resourceProfile)
    val pod = step.configurePod(SparkPod.initialPod())
    val mem = amountAndFormat(pod.container.getResources.getRequests.get("memory"))
    val expected = (executorMem + executorMem * expectedFactor).toInt
    assert(mem === s"${expected}Mi")
  }

  test("SPARK-39546: Support ports definition in executor pod template") {
    val baseDriverPod = SparkPod.initialPod()
    val ports = new ContainerPortBuilder()
      .withName("port-from-template")
      .withContainerPort(1000)
      .build()
    baseDriverPod.container.setPorts(Seq(ports).asJava)
    val step1 = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
    val podConfigured1 = step1.configurePod(baseDriverPod)
    // port-from-template should exist after step1
    assert(podConfigured1.container.getPorts.contains(ports))
  }

  test("SPARK-47208: User can override the minimum memory overhead of the executor") {
    // main app resource, overriding the minimum oberhead to 500Mb
    val sparkConf = new SparkConf(false)
      .set(CONTAINER_IMAGE, "spark-driver:latest")
      .set(EXECUTOR_MIN_MEMORY_OVERHEAD, 500L)

    val conf = KubernetesTestConf.createExecutorConf(
      sparkConf = sparkConf)
    ResourceProfile.clearDefaultProfile()
    val resourceProfile = ResourceProfile.getOrCreateDefaultProfile(sparkConf)
    val step = new BasicExecutorFeatureStep(conf, resourceProfile)
    val executor = step.configurePod(SparkPod.initialPod())

    // memory = 1024M (default) + 500B (minimum overhead got overridden from the 384Mib)
    assert(amountAndFormat(executor.container.getResources
      .getLimits.get("memory")) === "1524Mi")
  }

  test("SPARK-47208: Explicit overhead takes precedence over minimum overhead") {
    // main app resource, explicit overhead of 150MiB
    val sparkConf = new SparkConf(false)
      .set(CONTAINER_IMAGE, "spark-driver:latest")
      .set(EXECUTOR_MEMORY_OVERHEAD, 150L)
      .set(EXECUTOR_MIN_MEMORY_OVERHEAD, 500L)

    val conf = KubernetesTestConf.createExecutorConf(
      sparkConf = sparkConf)
    ResourceProfile.clearDefaultProfile()
    val resourceProfile = ResourceProfile.getOrCreateDefaultProfile(sparkConf)
    val step = new BasicExecutorFeatureStep(conf, resourceProfile)
    val executor = step.configurePod(SparkPod.initialPod())

    // memory = 1024M  + 150MB (overrides any other overhead calculation)
    assert(amountAndFormat(executor.container.getResources
      .getLimits.get("memory")) === "1174Mi")
  }

  test("SPARK-55431: executor pod sets resizePolicy to NotRequired for cpu and memory") {
    val step = new BasicExecutorFeatureStep(newExecutorConf(), defaultProfile)
    val executor = step.configurePod(SparkPod.initialPod())

    val resizePolicies = executor.container.getResizePolicy.asScala
    assert(resizePolicies.size === 2)

    val cpuPolicy = resizePolicies.find(_.getResourceName == "cpu")
    assert(cpuPolicy.isDefined)
    assert(cpuPolicy.get.getRestartPolicy === "NotRequired")

    val memoryPolicy = resizePolicies.find(_.getResourceName == "memory")
    assert(memoryPolicy.isDefined)
    assert(memoryPolicy.get.getRestartPolicy === "NotRequired")
  }

  test("SPARK-55639: ENV_EXECUTOR_CORES is spark.task.cpus when recoveryMode is enabled") {
    val rpb = new ResourceProfileBuilder()
    val ereq = new ExecutorResourceRequests()
    val treq = new TaskResourceRequests()
    ereq.cores(4)
    treq.cpus(2)
    rpb.require(ereq).require(treq)
    val rp = rpb.build()

    var step = new BasicExecutorFeatureStep(newExecutorConf(), rp)
    var executor = step.configurePod(SparkPod.initialPod())
    var cores = executor.container.getEnv.asScala.find(_.getName == ENV_EXECUTOR_CORES).get.getValue
    assert(cores === "4")

    baseConf.set(KUBERNETES_ALLOCATION_RECOVERY_MODE_ENABLED, true)
    baseConf.set("spark.task.cpus", "2")
    step = new BasicExecutorFeatureStep(newExecutorConf(), rp)
    executor = step.configurePod(SparkPod.initialPod())
    cores = executor.container.getEnv.asScala.find(_.getName == ENV_EXECUTOR_CORES).get.getValue
    assert(cores === "2")
  }

  test("SPARK-58192: recovery-mode ENV_EXECUTOR_CORES rounds fractional spark.task.cpus up") {
    val rpb = new ResourceProfileBuilder()
    val ereq = new ExecutorResourceRequests()
    val treq = new TaskResourceRequests()
    ereq.cores(4)
    treq.cpus(0.5)
    rpb.require(ereq).require(treq)
    val rp = rpb.build()

    baseConf.set(KUBERNETES_ALLOCATION_RECOVERY_MODE_ENABLED, true)
    Seq("0.5" -> "1", "1.5" -> "2", "2.5" -> "3").foreach { case (taskCpus, expectedCores) =>
      baseConf.set("spark.task.cpus", taskCpus)
      val step = new BasicExecutorFeatureStep(newExecutorConf(), rp)
      val executor = step.configurePod(SparkPod.initialPod())
      val cores =
        executor.container.getEnv.asScala.find(_.getName == ENV_EXECUTOR_CORES).get.getValue
      assert(cores === expectedCores, s"for spark.task.cpus = $taskCpus")
    }
  }

  // There is always exactly one controller reference, and it points to the driver pod.
  private def checkOwnerReferences(executor: Pod, driverPodUid: String): Unit = {
    assert(executor.getMetadata.getOwnerReferences.size() === 1)
    assert(executor.getMetadata.getOwnerReferences.get(0).getUid === driverPodUid)
    assert(executor.getMetadata.getOwnerReferences.get(0).getController)
  }

  // Check that the expected environment variables are present.
  private def checkEnv(
      executorPod: SparkPod,
      conf: SparkConf,
      additionalEnvVars: Map[String, String]): Unit = {
    val defaultEnvs = Map(
      ENV_EXECUTOR_ID -> "1",
      ENV_DRIVER_URL -> DRIVER_ADDRESS.toString,
      ENV_EXECUTOR_CORES -> "1",
      ENV_EXECUTOR_MEMORY -> "1024m",
      ENV_APPLICATION_ID -> KubernetesTestConf.APP_ID,
      ENV_SPARK_CONF_DIR -> SPARK_CONF_DIR_INTERNAL,
      ENV_SPARK_USER -> Utils.getCurrentUserName(),
      ENV_RESOURCE_PROFILE_ID -> "0",
      // These are populated by K8s on scheduling
      ENV_EXECUTOR_POD_IP -> null,
      ENV_EXECUTOR_POD_NAME -> null,
      ENV_EXECUTOR_NODE_NAME -> null)

    val extraJavaOptsStart = additionalEnvVars.keys.count(_.startsWith(ENV_JAVA_OPT_PREFIX))
    val extraJavaOpts = Utils.sparkJavaOpts(conf, SparkConf.isExecutorStartupConf)
    val extraJavaOptsEnvs = extraJavaOpts.zipWithIndex.map { case (opt, ind) =>
      s"$ENV_JAVA_OPT_PREFIX${ind + extraJavaOptsStart}" -> opt
    }.toMap

    val duplicateEnvNames = executorPod.container.getEnv.asScala
      .groupBy(_.getName).filter(_._2.size > 1).keys
    assert(duplicateEnvNames.isEmpty, s"duplicate env names: ${duplicateEnvNames.mkString(", ")}")

    val containerEnvs = executorPod.container.getEnv.asScala.map {
      x => (x.getName, x.getValue)
    }.toMap

    val expectedEnvs = defaultEnvs ++ additionalEnvVars ++ extraJavaOptsEnvs
    assert(containerEnvs === expectedEnvs)
  }

  private def amountAndFormat(quantity: Quantity): String = quantity.getAmount + quantity.getFormat
}
