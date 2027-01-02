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

package org.apache.spark.deploy

import java.io.File
import java.util.UUID

import scala.util.Try

import org.apache.spark.{LocalRootDirsTest, SecurityManager, SparkConf, SparkContext, SparkFunSuite,
  TestUtils}
import org.apache.spark.internal.config.{
  SHUFFLE_SERVICE_DB_ENABLED,
  SHUFFLE_SERVICE_ENABLED,
  SHUFFLE_SERVICE_PORT,
  SHUFFLE_SERVICE_REQUIRE_APP_SCOPED_LOCAL_DIRS}
import org.apache.spark.network.shuffle.protocol.ExecutorShuffleInfo
import org.apache.spark.util.Utils

class ExternalShuffleServiceLocalDirsSuite extends SparkFunSuite with LocalRootDirsTest {

  test("validateLocalDirs only accepts localDirs under the configured local directories") {
    val sparkConf = new SparkConf()
      .set(SHUFFLE_SERVICE_ENABLED, true)
      .set(SHUFFLE_SERVICE_DB_ENABLED, false)
      .set("spark.local.dir", System.getProperty("java.io.tmpdir"))
    val service = new ExternalShuffleService(sparkConf, new SecurityManager(sparkConf))
    val handler = service.getBlockHandler

    // A localDir under one of the configured local directories is accepted.
    val root = new File(Utils.getConfiguredLocalDirs(sparkConf).head)
    val contained = new File(root, s"blockmgr-${UUID.randomUUID()}")
    assert(contained.mkdirs())
    try {
      handler.validateLocalDirs(Array(contained.getAbsolutePath), "app-contained")

      // A well-formed absolute localDir outside every configured root is rejected.
      intercept[IllegalArgumentException] {
        handler.validateLocalDirs(Array("/etc"), "app-outside")
      }
    } finally {
      Utils.deleteRecursively(contained)
    }
  }

  gridTest("requireAppScopedLocalDirs restricts localDirs to the registering app's directory")(
      Seq(false, true)) { dbEnabled =>
    withTempDir { root =>
      val sparkConf = new SparkConf()
        .set(SHUFFLE_SERVICE_ENABLED, true)
        .set(SHUFFLE_SERVICE_DB_ENABLED, dbEnabled)
        .set(SHUFFLE_SERVICE_REQUIRE_APP_SCOPED_LOCAL_DIRS, true)
        .set("spark.local.dir", root.getAbsolutePath)
      val service = new ExternalShuffleService(sparkConf, new SecurityManager(sparkConf))
      val handler = service.getBlockHandler

      val appId = s"app-${UUID.randomUUID()}"
      val otherAppId = s"app-${UUID.randomUUID()}"
      // The layout the Worker creates: <root>/spark-*/executor-*/<appId>.
      val workerRoot = new File(root, s"spark-${UUID.randomUUID()}")
      val executorRoot = new File(workerRoot, s"executor-${UUID.randomUUID()}")
      val appScoped = new File(executorRoot, appId)
      val otherAppScoped = new File(executorRoot, otherAppId)
      // Executors register the blockmgr-* directories below the leaf, not the leaf itself.
      val blockMgr = new File(appScoped, s"blockmgr-${UUID.randomUUID()}")
      val otherBlockMgr = new File(otherAppScoped, s"blockmgr-${UUID.randomUUID()}")
      // The pre-upgrade Worker layout has blockmgr in place of the app leaf.
      val unscoped = new File(executorRoot, s"blockmgr-${UUID.randomUUID()}")
      assert(blockMgr.mkdirs() && otherBlockMgr.mkdirs() && unscoped.mkdirs())
      try {
        // The application's own leaf and the blockmgr-* directory below it are accepted.
        handler.validateLocalDirs(
          Array(appScoped.getAbsolutePath, blockMgr.getAbsolutePath), appId)

        // Another application's leaf or blockmgr-* directory is rejected even though it is
        // contained under a configured root.
        Seq(otherAppScoped, otherBlockMgr).foreach { dir =>
          intercept[IllegalArgumentException] {
            handler.validateLocalDirs(Array(dir.getAbsolutePath), appId)
          }
        }

        // A contained directory outside the application's leaf (what a Worker without the
        // per-app layout would report) is rejected.
        intercept[IllegalArgumentException] {
          handler.validateLocalDirs(Array(unscoped.getAbsolutePath), appId)
        }

        // Root containment is still enforced with app scoping on.
        intercept[IllegalArgumentException] {
          val outside = new File(root.getParentFile, s"outside/appcache/$appId/blockmgr-x")
          handler.validateLocalDirs(Array(outside.getAbsolutePath), appId)
        }
      } finally {
        handler.close()
        Utils.deleteRecursively(workerRoot)
        Utils.deleteRecursively(unscoped)
      }
    }
  }

  test("requireAppScopedLocalDirs also applies to registrations restored from the DB") {
    withTempDir { root =>
      def newService(requireAppScoped: Boolean): ExternalShuffleService = {
        val conf = new SparkConf()
          .set(SHUFFLE_SERVICE_ENABLED, true)
          .set(SHUFFLE_SERVICE_DB_ENABLED, true)
          .set(SHUFFLE_SERVICE_REQUIRE_APP_SCOPED_LOCAL_DIRS, requireAppScoped)
          .set("spark.local.dir", root.getAbsolutePath)
        new ExternalShuffleService(conf, new SecurityManager(conf))
      }
      val appId = s"app-${UUID.randomUUID()}"
      val executorRoot = new File(root, s"spark-${UUID.randomUUID()}/executor-${UUID.randomUUID()}")
      // The layout of an upgraded Worker, and the one of a Worker without the per-app leaf.
      val scoped = new File(executorRoot, s"$appId/blockmgr-${UUID.randomUUID()}")
      val unscoped = new File(executorRoot, s"blockmgr-${UUID.randomUUID()}")
      assert(scoped.mkdirs() && unscoped.mkdirs())
      val execDirs = Map("scoped" -> scoped, "unscoped" -> unscoped)

      // Executors the restarted service serves.
      def reloadedExecutors(requireAppScoped: Boolean): Set[String] = {
        val handler = newService(requireAppScoped).getBlockHandler
        try {
          execDirs.keySet.filter { execId =>
            Try(handler.getBlockResolver.getLocalDirs(appId, java.util.Set.of(execId))).isSuccess
          }
        } finally {
          handler.close()
        }
      }

      // Both executors register while the flag is off.
      val handler = newService(requireAppScoped = false).getBlockHandler
      try {
        execDirs.foreach { case (execId, dir) =>
          handler.getBlockResolver.registerExecutor(appId, execId, new ExecutorShuffleInfo(
            Array(dir.getAbsolutePath), 64, "org.apache.spark.shuffle.sort.SortShuffleManager"))
        }
      } finally {
        handler.close()
      }

      // After a restart with the flag on, the unscoped executor is no longer served. Its DB entry
      // is kept, so a restart with the flag off serves it again.
      assert(reloadedExecutors(requireAppScoped = true) === Set("scoped"))
      assert(reloadedExecutors(requireAppScoped = false) === Set("scoped", "unscoped"))
    }
  }

  test("local-cluster executors register app-scoped local dirs end to end") {
    val root = Utils.createTempDir(namePrefix = "ess-e2e-root")
    val serviceConf = new SparkConf()
      .set(SHUFFLE_SERVICE_ENABLED, true)
      .set(SHUFFLE_SERVICE_DB_ENABLED, false)
      .set(SHUFFLE_SERVICE_REQUIRE_APP_SCOPED_LOCAL_DIRS, true)
      .set(SHUFFLE_SERVICE_PORT, 0)
      .set("spark.local.dir", root.getAbsolutePath)
    val service = new ExternalShuffleService(serviceConf, new SecurityManager(serviceConf))
    var sc: SparkContext = null
    try {
      service.start()
      val conf = new SparkConf()
        .setAppName("app-scoped-local-dirs-e2e")
        .setMaster("local-cluster[2,1,1024]")
        .set(SHUFFLE_SERVICE_ENABLED, true)
        .set(SHUFFLE_SERVICE_PORT, service.boundPort)
        .set("spark.local.dir", root.getAbsolutePath)
      sc = new SparkContext(conf)
      val appId = sc.applicationId
      // One core per worker, so the application's two executors land on different Workers.
      // A rejected shuffle registration makes an executor exit after driver registration,
      // so the shuffle job below fails even if the driver briefly reports both executors.
      TestUtils.waitUntilExecutorsUp(sc, 2, 60000)
      assert(sc.parallelize(1 to 100, 4).map(i => (i % 10, i)).groupByKey().count() === 10)

      val appDirs = root.listFiles().toSeq
        .filter(d => d.isDirectory && d.getName.startsWith("spark-"))
        .flatMap(_.listFiles())
        .filter(d => d.isDirectory && d.getName.startsWith("executor-"))
        .flatMap(_.listFiles())
        .filter(d => d.isDirectory && d.getName == appId)
      // Each executor has its own random directory above the application leaf.
      assert(appDirs.length == 2)
      assert(appDirs.map(_.getParentFile.getName).distinct.length == 2)
      // Executors register the blockmgr-* directories below each leaf; they satisfy the
      // app-scoping check for this application only.
      appDirs.foreach { d =>
        val blockMgrDirs = d.listFiles().filter(_.getName.startsWith("blockmgr-"))
        assert(blockMgrDirs.nonEmpty)
        (d +: blockMgrDirs).foreach { dir =>
          service.getBlockHandler.validateLocalDirs(Array(dir.getAbsolutePath), appId)
          intercept[IllegalArgumentException] {
            service.getBlockHandler.validateLocalDirs(Array(dir.getAbsolutePath), "other-app")
          }
        }
      }
    } finally {
      if (sc != null) {
        sc.stop()
      }
      service.stop()
      Utils.deleteRecursively(root)
    }
  }
}
