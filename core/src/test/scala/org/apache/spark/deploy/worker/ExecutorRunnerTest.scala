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

package org.apache.spark.deploy.worker

import java.io.File

import org.mockito.Mockito.mock
import org.scalatest.PrivateMethodTester
import org.scalatest.concurrent.Eventually.{eventually, interval, timeout}
import org.scalatest.time.SpanSugar._

import org.apache.spark.{SecurityManager, SparkConf, SparkFunSuite}
import org.apache.spark.deploy.{ApplicationDescription, Command, DeployTestUtils, ExecutorState}
import org.apache.spark.resource.ResourceProfile
import org.apache.spark.rpc.RpcEndpointRef
import org.apache.spark.util.ShutdownHookManager

class ExecutorRunnerTest extends SparkFunSuite with PrivateMethodTester {
  private val _shutdownHook = PrivateMethod[AnyRef](Symbol("shutdownHook"))

  private def startRunner(executorDir: File): ExecutorRunner = {
    val sparkHome = sys.props.getOrElse("spark.test.home", fail("spark.test.home is not set!"))
    val appDesc = new ApplicationDescription("app name", Some(8),
      Command("no.such.MainClass", Seq.empty, Map(), Seq(), Seq(), Seq()), "appUiUrl",
      DeployTestUtils.defaultResourceProfile)
    val runner = new ExecutorRunner("app-id", 1, appDesc, 1, 128, mock(classOf[RpcEndpointRef]),
      "worker-id", "http://", "host", 123, "publicAddr", new File(sparkHome), executorDir,
      "workerUrl", new SparkConf(), Seq("localDir"), ExecutorState.LAUNCHING,
      ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID)
    runner.start()
    runner
  }

  private def checkShutdownHookRemoved(
      runner: ExecutorRunner,
      expectedState: ExecutorState.Value): Unit = {
    eventually(timeout(30.seconds), interval(50.milliseconds)) {
      assert(runner.state === expectedState)
      val hook = runner invokePrivate _shutdownHook()
      assert(hook !== null)
      assert(!isRegistered(hook), "shutdown hook still references the finished executor")
    }
  }

  private def isRegistered(hook: AnyRef): Boolean = {
    val managerField = ShutdownHookManager.getClass.getDeclaredMethods
      .find(_.getName.endsWith("shutdownHooks")).get
    managerField.setAccessible(true)
    val manager = managerField.invoke(ShutdownHookManager)
    val hooksField = manager.getClass.getDeclaredField("hooks")
    hooksField.setAccessible(true)
    val hooks = hooksField.get(manager).asInstanceOf[java.util.PriorityQueue[AnyRef]]
    hooks.synchronized { hooks.contains(hook) }
  }

  test("command includes appId") {
    val appId = "12345-worker321-9876"
    val conf = new SparkConf()
    val sparkHome = sys.props.getOrElse("spark.test.home", fail("spark.test.home is not set!"))
    val appDesc = new ApplicationDescription("app name", Some(8),
      Command("foo", Seq(appId), Map(), Seq(), Seq(), Seq()), "appUiUrl",
      DeployTestUtils.defaultResourceProfile)
    val er = new ExecutorRunner(appId, 1, appDesc, 8, 1234, null, "blah", "http://", "worker321",
      123, "publicAddr", new File(sparkHome), new File("ooga"), "blah", conf, Seq("localDir"),
      ExecutorState.RUNNING, ResourceProfile.DEFAULT_RESOURCE_PROFILE_ID)
    val builder = CommandUtils.buildProcessBuilder(
      appDesc.command, new SecurityManager(conf), 1234, sparkHome, er.substituteVariables)
    val builderCommand = builder.command()
    assert(builderCommand.get(builderCommand.size() - 1) === appId)
  }

  test("SPARK-63089: remove shutdown hook when the executor process exits by itself") {
    withTempDir { dir =>
      checkShutdownHookRemoved(startRunner(dir), ExecutorState.EXITED)
    }
  }

  test("SPARK-63089: remove shutdown hook when the executor fails to launch") {
    withTempDir { dir =>
      checkShutdownHookRemoved(startRunner(new File(dir, "missing")), ExecutorState.FAILED)
    }
  }
}
