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
package org.apache.spark.scheduler.cluster

import java.net.URI
import java.util.concurrent.atomic.AtomicReference

import jakarta.servlet.http.{HttpServlet, HttpServletRequest, HttpServletResponse}
import org.mockito.Mockito.when
import org.scalatestplus.mockito.MockitoSugar

import org.apache.spark._
import org.apache.spark.deploy.yarn.config.EXECUTOR_REGISTRATION_TIMEOUT
import org.apache.spark.resource.{ResourceInformation, ResourceProfile}
import org.apache.spark.rpc.RpcEndpointRef
import org.apache.spark.scheduler.{ExecutorProcessLost, TaskSchedulerImpl}
import org.apache.spark.scheduler.cluster.CoarseGrainedClusterMessages.{IsExecutorAlive, RegisterExecutor, RemoveExecutor}
import org.apache.spark.scheduler.cluster.YarnSchedulerBackend.{ExpireUnregisteredExecutors, ReserveExecutorIds}
import org.apache.spark.serializer.JavaSerializer
import org.apache.spark.ui.TestFilter

class YarnSchedulerBackendSuite extends SparkFunSuite with MockitoSugar with LocalSparkContext {

  private var yarnSchedulerBackend: YarnSchedulerBackend = _

  override def afterEach(): Unit = {
    try {
      if (yarnSchedulerBackend != null) {
        yarnSchedulerBackend.stop()
      }
    } finally {
      super.afterEach()
    }
  }

  private class TestTaskSchedulerImpl(sc: SparkContext) extends TaskSchedulerImpl(sc) {
    val excludedNodesList = new AtomicReference[Set[String]]()
    def setNodeExcludeList(nodeExcludeList: Set[String]): Unit =
      excludedNodesList.set(nodeExcludeList)
    override def excludedNodes(): Set[String] = excludedNodesList.get()
  }

  private class TestYarnSchedulerBackend(scheduler: TaskSchedulerImpl, sc: SparkContext)
      extends YarnSchedulerBackend(scheduler, sc) {
    def setHostToLocalTaskCount(hostToLocalTaskCount: Map[Int, Map[String, Int]]): Unit = {
      this.rpHostToLocalTaskCount = hostToLocalTaskCount
    }
  }

  test("SPARK-55974: serialize expiry and registration and ignore a previous AM attempt") {
    val conf = new SparkConf(false).set(EXECUTOR_REGISTRATION_TIMEOUT, 10000L)
    sc = new SparkContext("local", "YarnSchedulerBackendSuite", conf)
    val scheduler = new TestTaskSchedulerImpl(sc)
    scheduler.setNodeExcludeList(Set.empty)
    yarnSchedulerBackend = new TestYarnSchedulerBackend(scheduler, sc)
    val schedulerRef = sc.env.rpcEnv.setupEndpointRef(
      sc.env.rpcEnv.address, YarnSchedulerBackend.ENDPOINT_NAME)
    // A stand-in for the executor RPC endpoint. The actual driver handles registration.
    val executor = mock[RpcEndpointRef]
    def register(id: String, resources: Map[String, ResourceInformation] = Map.empty): Boolean = {
      yarnSchedulerBackend.driverEndpoint.askSync[Boolean](
        RegisterExecutor(id, executor, "host", 1, Map.empty, Map.empty, resources,
          ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID))
    }

    def reserve(attempt: Int, through: Int): Int = {
      schedulerRef.askSync[Int](ReserveExecutorIds(attempt, through))
    }
    assert(reserve(1, 0) === 0)
    assert(reserve(1, 5) === 5)
    assert(schedulerRef.askSync[Seq[String]](ExpireUnregisteredExecutors(1, Nil)).isEmpty)
    assert(register("1"))
    val check = ExpireUnregisteredExecutors(1, Seq("1", "2"))
    assert(schedulerRef.askSync[Seq[String]](check) === Seq("2"))
    assert(schedulerRef.askSync[Seq[String]](check) === Seq("2"))
    val error = intercept[SparkException](register("2"))
    assert(error.getCause.getMessage.contains("Registration is closed"))
    assert(yarnSchedulerBackend.getExecutorIds() === Seq("1"))

    // The AM lost the reply. A disconnect cannot turn a successful registration into a timeout.
    val driver = yarnSchedulerBackend.driverEndpoint
    driver.send(RemoveExecutor("1", ExecutorProcessLost()))
    assert(!driver.askSync[Boolean](IsExecutorAlive("1")))
    assert(schedulerRef.askSync[Seq[String]](check) === Seq("2"))

    // Even a loss before the first check must not appear as a launch timeout.
    assert(register("3"))
    driver.send(RemoveExecutor("3", ExecutorProcessLost()))
    assert(!driver.askSync[Boolean](IsExecutorAlive("3")))
    assert(schedulerRef.askSync[Seq[String]](ExpireUnregisteredExecutors(1, Seq("3"))).isEmpty)
    scheduler.setNodeExcludeList(Set("host"))
    intercept[SparkException](register("4"))
    scheduler.setNodeExcludeList(Set.empty)
    assert(schedulerRef.askSync[Seq[String]](
      ExpireUnregisteredExecutors(1, Seq("4"))) === Seq("4"))

    // Old ID 5 never registered or timed out. Neither executor supplies CONTAINER_ID.
    assert(reserve(2, 0) === 5)
    assert(reserve(2, 6) === 6)
    intercept[SparkException](reserve(1, 8))
    assert(schedulerRef.askSync[Seq[String]](ExpireUnregisteredExecutors(1, Seq("6"))).isEmpty)
    intercept[SparkException](register("5"))
    assert(register("6"))
    // An old check or a delayed reservation cannot reopen retired IDs.
    assert(reserve(2, 5) === 6)
    assert(schedulerRef.askSync[Seq[String]](check).isEmpty)
    intercept[SparkException](register("5"))
    intercept[SparkException](register("7"))
    // A cancelled launch can be checked before the reservation is delivered.
    assert(schedulerRef.askSync[Seq[String]](
      ExpireUnregisteredExecutors(2, Seq("6", "7"))) === Seq("7"))
    assert(reserve(2, 7) === 7)
    intercept[SparkException](register("7"))
    assert(reserve(3, 0) === 7)

    // Fail after the driver records the address but before it accepts the registration.
    assert(reserve(3, 8) === 8)
    val resource = mock[ResourceInformation]
    when(resource.name).thenReturn("gpu")
    when(resource.addresses).thenThrow(new IllegalStateException("bad resource"))
    val failed = intercept[SparkException](register("8", Map("gpu" -> resource)))
    assert(failed.getCause.getMessage.contains("bad resource"))
    assert(!yarnSchedulerBackend.getExecutorIds().contains("8"))
    assert(schedulerRef.askSync[Seq[String]](
      ExpireUnregisteredExecutors(3, Seq("8"))) === Seq("8"))
  }

  test("RequestExecutors reflects node excludelist and is serializable") {
    sc = new SparkContext("local", "YarnSchedulerBackendSuite")
    // Subclassing the TaskSchedulerImpl here instead of using Mockito. For details see SPARK-26891.
    val sched = new TestTaskSchedulerImpl(sc)
    val yarnSchedulerBackendExtended = new TestYarnSchedulerBackend(sched, sc)
    yarnSchedulerBackend = yarnSchedulerBackendExtended
    val ser = new JavaSerializer(sc.conf).newInstance()
    val defaultResourceProf = ResourceProfile.getOrCreateDefaultProfile(sc.getConf)
    for {
      excludelist <- IndexedSeq(Set[String](), Set("a", "b", "c"))
      numRequested <- 0 until 10
      hostToLocalCount <- IndexedSeq(
        Map(defaultResourceProf.id -> Map.empty[String, Int]),
        Map(defaultResourceProf.id -> Map("a" -> 1, "b" -> 2))
      )
    } {
      yarnSchedulerBackendExtended.setHostToLocalTaskCount(hostToLocalCount)
      sched.setNodeExcludeList(excludelist)
      val request = Map(defaultResourceProf -> numRequested)
      val req = yarnSchedulerBackendExtended.prepareRequestExecutors(request)
      assert(req.resourceProfileToTotalExecs(defaultResourceProf) === numRequested)
      assert(req.excludedNodes === excludelist)
      val hosts =
        req.hostToLocalTaskCount(ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID).keySet
      assert(hosts.intersect(excludelist).isEmpty)
      // Serialize to make sure serialization doesn't throw an error
      ser.serialize(req)
    }
  }

  test("Respect user filters when adding AM IP filter") {
    val conf = new SparkConf(false)
      .set("spark.ui.filters", classOf[TestFilter].getName())
      .set(s"spark.${classOf[TestFilter].getName()}.param.responseCode",
        HttpServletResponse.SC_BAD_GATEWAY.toString)

    sc = new SparkContext("local", "YarnSchedulerBackendSuite", conf)
    val sched = mock[TaskSchedulerImpl]
    when(sched.sc).thenReturn(sc)

    val url = new URI(sc.uiWebUrl.get).toURL()
    // Before adding the "YARN" filter, should get the code from the filter in SparkConf.
    assert(TestUtils.httpResponseCode(url) === HttpServletResponse.SC_BAD_GATEWAY)

    yarnSchedulerBackend = new YarnSchedulerBackend(sched, sc) { }

    yarnSchedulerBackend.addWebUIFilter(classOf[TestFilter2].getName(),
      Map("responseCode" -> HttpServletResponse.SC_NOT_ACCEPTABLE.toString), "")

    sc.ui.get.getDelegatingHandlers.foreach { h =>
      // Two filters above + security filter.
      assert(h.filterCount() === 3)
    }

    // The filter should have been added first in the chain, so we should get SC_NOT_ACCEPTABLE
    // instead of SC_OK.
    assert(TestUtils.httpResponseCode(url) === HttpServletResponse.SC_NOT_ACCEPTABLE)

    // Add a new handler and make sure the added filter is properly registered.
    val servlet = new HttpServlet() {
      override def doGet(req: HttpServletRequest, res: HttpServletResponse): Unit = {
        res.sendError(HttpServletResponse.SC_CONFLICT)
      }
    }

    sc.ui.get.attachHandler("/new-handler", servlet, "/")

    val newUrl = new URI(sc.uiWebUrl.get + "/new-handler/").toURL()
    assert(TestUtils.httpResponseCode(newUrl) === HttpServletResponse.SC_NOT_ACCEPTABLE)

    val bypassUrl = new URI(sc.uiWebUrl.get + "/new-handler/?bypass").toURL()
    assert(TestUtils.httpResponseCode(bypassUrl) === HttpServletResponse.SC_CONFLICT)
  }

}

// Just extend the test filter so we can configure two of them.
class TestFilter2 extends TestFilter
