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

import java.net.InetAddress
import java.util.concurrent.{CyclicBarrier, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, FilterFileSystem}

import org.apache.spark.{SparkConf, SparkFunSuite, TaskContext}
import org.apache.spark.deploy.SparkHadoopUtil.{SET_TO_DEFAULT_VALUES, SOURCE_SPARK_HADOOP, SOURCE_SPARK_HIVE}
import org.apache.spark.internal.config.BUFFER_SIZE
import org.apache.spark.util.Utils

class SparkHadoopUtilSuite extends SparkFunSuite {

  /**
   * Verify that spark.hadoop options are propagated, and that
   * the default s3a options are set as expected.
   */
  test("appendSparkHadoopConfigs with propagation and defaults") {
    val sc = new SparkConf()
    val hadoopConf = new Configuration(false)
    sc.set("spark.hadoop.orc.filterPushdown", "true")
    new SparkHadoopUtil().appendSparkHadoopConfigs(sc, hadoopConf)
    assertConfigMatches(hadoopConf, "orc.filterPushdown", "true", SOURCE_SPARK_HADOOP)
    assertConfigMatches(hadoopConf, "fs.s3a.downgrade.syncable.exceptions", "true",
      SET_TO_DEFAULT_VALUES)
  }

  /**
   * Explicitly set the patched s3a options and verify that they are not overridden.
   */
  test("appendSparkHadoopConfigs with S3A options explicitly set") {
    val sc = new SparkConf()
    val hadoopConf = new Configuration(false)
    sc.set("spark.hadoop.fs.s3a.downgrade.syncable.exceptions", "false")
    new SparkHadoopUtil().appendSparkHadoopConfigs(sc, hadoopConf)
    assertConfigValue(hadoopConf, "fs.s3a.downgrade.syncable.exceptions", "false")
  }

  /**
   * spark.hive.* is passed to the hadoop config as hive.*.
   */
  test("SPARK-40640: spark.hive propagation") {
    val sc = new SparkConf()
    val hadoopConf = new Configuration(false)
    sc.set("spark.hive.hiveoption", "value")
    new SparkHadoopUtil().appendS3AndSparkHadoopHiveConfigurations(sc, hadoopConf)
    assertConfigMatches(hadoopConf, "hive.hiveoption", "value", SOURCE_SPARK_HIVE)
  }

  /**
   * The explicit buffer size propagation records this.
   */
  test("SPARK-40640: buffer size propagation") {
    val sc = new SparkConf()
    val hadoopConf = new Configuration(false)
    sc.set(BUFFER_SIZE.key, "123")
    new SparkHadoopUtil().appendS3AndSparkHadoopHiveConfigurations(sc, hadoopConf)
    assertConfigMatches(hadoopConf, "io.file.buffer.size", "123", BUFFER_SIZE.key)
  }

  test("SPARK-40640: aws credentials from environment variables") {
    val hadoopConf = new Configuration(false)
    SparkHadoopUtil.appendS3CredentialsFromEnvironment(hadoopConf,
      "endpoint", "access-key", "secret-key", "session-token")
    val source = "Set by Spark on " + InetAddress.getLocalHost + " from "
    assertConfigMatches(hadoopConf, "fs.s3a.endpoint", "endpoint", source)
    assertConfigMatches(hadoopConf, "fs.s3a.access.key", "access-key", source)
    assertConfigMatches(hadoopConf, "fs.s3a.secret.key", "secret-key", source)
    assertConfigMatches(hadoopConf, "fs.s3a.session.token", "session-token", source)
  }

  test("SPARK-19739: S3 session token propagation requires access and secret keys") {
    val hadoopConf = new Configuration(false)
    SparkHadoopUtil.appendS3CredentialsFromEnvironment(
      hadoopConf, null, null, null, "session-token")
    assertConfigValue(hadoopConf, "fs.s3a.session.token", null)
  }

  test("SPARK-45404: aws endpoint propagation requires access and secret keys") {
    val hadoopConf = new Configuration(false)
    SparkHadoopUtil.appendS3CredentialsFromEnvironment(
      hadoopConf, "endpoint", null, null, null)
    assertConfigValue(hadoopConf, "fs.s3a.endpoint", null)
  }

  test("substituteHadoopVariables") {
    val hadoopConf = new Configuration(false)
    hadoopConf.set("xxx", "yyy")

    val text1 = "${hadoopconf-xxx}"
    val result1 = new SparkHadoopUtil().substituteHadoopVariables(text1, hadoopConf)
    assert(result1 == "yyy")

    val text2 = "${hadoopconf-xxx"
    val result2 = new SparkHadoopUtil().substituteHadoopVariables(text2, hadoopConf)
    assert(result2 == "${hadoopconf-xxx")

    val text3 = "${hadoopconf-xxx}zzz"
    val result3 = new SparkHadoopUtil().substituteHadoopVariables(text3, hadoopConf)
    assert(result3 == "yyyzzz")

    val text4 = "www${hadoopconf-xxx}zzz"
    val result4 = new SparkHadoopUtil().substituteHadoopVariables(text4, hadoopConf)
    assert(result4 == "wwwyyyzzz")

    val text5 = "www${hadoopconf-xxx}"
    val result5 = new SparkHadoopUtil().substituteHadoopVariables(text5, hadoopConf)
    assert(result5 == "wwwyyy")

    val text6 = "www${hadoopconf-xxx"
    val result6 = new SparkHadoopUtil().substituteHadoopVariables(text6, hadoopConf)
    assert(result6 == "www${hadoopconf-xxx")

    val text7 = "www$hadoopconf-xxx}"
    val result7 = new SparkHadoopUtil().substituteHadoopVariables(text7, hadoopConf)
    assert(result7 == "www$hadoopconf-xxx}")

    val text8 = "www{hadoopconf-xxx}"
    val result8 = new SparkHadoopUtil().substituteHadoopVariables(text8, hadoopConf)
    assert(result8 == "www{hadoopconf-xxx}")
  }

  test("Redundant character escape '\\}' in RegExp ") {
    val HADOOP_CONF_PATTERN_1 = "(\\$\\{hadoopconf-[^}$\\s]+})".r.unanchored
    val HADOOP_CONF_PATTERN_2 = "(\\$\\{hadoopconf-[^}$\\s]+\\})".r.unanchored

    val text = "www${hadoopconf-xxx}zzz"
    val target1 = text match {
      case HADOOP_CONF_PATTERN_1(matched) => text.replace(matched, "yyy")
    }
    val target2 = text match {
      case HADOOP_CONF_PATTERN_2(matched) => text.replace(matched, "yyy")
    }
    assert(target1 == "wwwyyyzzz")
    assert(target2 == "wwwyyyzzz")
  }

  test("getFSBytesReadOnThreadCallback single-thread fast path and periodic refresh") {
    TaskContext.withTaskContext(TaskContext.empty()) {
      val stats = registerFreshFileSystemStatistics("testfastpath")
      // Seed a non-zero baseline before creating the callback.
      stats.incrementBytesRead(50L)

      val callback = SparkHadoopUtil.get.getFSBytesReadOnThreadCallback()
      // Call #1 refreshes and sees baseline delta 0.
      assert(callback() === 0L)

      stats.incrementBytesRead(100L)
      assert(callback() === 100L)

      // Register a brand-new FileSystem after call #1: cached through call 4095, picked up at 4096.
      val delayedStats = registerFreshFileSystemStatistics("testperiodic")
      delayedStats.incrementBytesRead(300L)

      // Calls 3..4095 use the cached snapshot without observing delayedStats yet.
      for (_ <- 3 to 4095) {
        assert(callback() === 100L)
      }
      // Call 4096 triggers the periodic refresh and includes delayedStats.
      assert(callback() === 400L)
    }
  }

  test("getFSBytesReadOnThreadCallback transitions cleanly from single-thread to multi-thread") {
    TaskContext.withTaskContext(TaskContext.empty()) {
      val stats = registerFreshFileSystemStatistics("testtransition")
      stats.incrementBytesRead(75L)

      val callback = SparkHadoopUtil.get.getFSBytesReadOnThreadCallback()

      // Parent thread reads first via fast path.
      stats.incrementBytesRead(100L)
      assert(callback() === 100L)

      // Child thread reads and calls callback; parent's fast-path reading must be preserved.
      var child1Observed = -1L
      runInChildThread {
        stats.incrementBytesRead(250L)
        child1Observed = callback()
      }
      assert(child1Observed === 350L)

      // Parent thread continues reading on multi-threaded path.
      stats.incrementBytesRead(50L)
      assert(callback() === 400L)

      // Spawn 4 more child threads to exercise threadIds/threadBytes array growth (> 4 threads).
      var expected = 400L
      for (i <- 1 to 4) {
        val inc = i * 25L
        expected += inc
        var observed = -1L
        runInChildThread {
          stats.incrementBytesRead(inc)
          observed = callback()
        }
        assert(observed === expected)
      }
    }
  }

  test("getFSBytesReadOnThreadCallback when child thread calls before parent thread") {
    TaskContext.withTaskContext(TaskContext.empty()) {
      val stats = registerFreshFileSystemStatistics("testchildfirst")
      stats.incrementBytesRead(500L)

      val callback = SparkHadoopUtil.get.getFSBytesReadOnThreadCallback()

      // Register a new FS after creation; multi-threaded call #1 must pick it up.
      val delayedStats = registerFreshFileSystemStatistics("testchilddelayed")
      var childObserved = -1L
      runInChildThread {
        stats.incrementBytesRead(300L)
        delayedStats.incrementBytesRead(40L)
        childObserved = callback()
      }
      assert(childObserved === 340L)

      stats.incrementBytesRead(120L)
      assert(callback() === 460L)
    }
  }

  test("getFSBytesReadOnThreadCallback picks up FileSystem registered after callback creation") {
    TaskContext.withTaskContext(TaskContext.empty()) {
      val callback = SparkHadoopUtil.get.getFSBytesReadOnThreadCallback()
      val delayedStats = registerFreshFileSystemStatistics("testdelayedcall1")
      delayedStats.incrementBytesRead(512L)
      assert(callback() === 512L)
    }
  }

  test("refreshFileSystemStatistics immediately exposes FileSystem registered after call 1") {
    TaskContext.withTaskContext(TaskContext.empty()) {
      val callback = SparkHadoopUtil.get.getFSBytesReadOnThreadCallback()
      // Consume call #1 before the new FileSystem is registered (e.g., empty first partition).
      assert(callback() === 0L)

      val lateStats = registerFreshFileSystemStatistics("testlaterefresh")
      lateStats.incrementBytesRead(1024L)
      assert(callback() === 0L)

      SparkHadoopUtil.refreshFileSystemStatistics()
      assert(callback() === 1024L)
    }
  }

  test("getFSBytesReadOnThreadCallback captures late FileSystem on helper thread after call 1") {
    TaskContext.withTaskContext(TaskContext.empty()) {
      val callback = SparkHadoopUtil.get.getFSBytesReadOnThreadCallback()
      runInChildThread {
        assert(callback() === 0L)
        registerFreshFileSystemStatistics("testchildlate").incrementBytesRead(512L)
        assert(callback() === 512L)
      }
      SparkHadoopUtil.refreshFileSystemStatistics()
      assert(callback() === 512L)
    }
  }

  test("getFSBytesReadOnThreadCallback captures late FileSystem when created on helper thread") {
    runInChildThread {
      val tc = TaskContext.empty()
      var callback: () => Long = null
      runInChildThread {
        TaskContext.withTaskContext(tc) {
          callback = SparkHadoopUtil.get.getFSBytesReadOnThreadCallback()
          assert(callback() === 0L)
          registerFreshFileSystemStatistics("testhelpercreatedlate").incrementBytesRead(512L)
          assert(callback() === 512L)
        }
      }
      SparkHadoopUtil.refreshFileSystemStatistics()
      assert(callback() === 512L)
    }
  }

  test("getFSBytesReadOnThreadCallback captures late FileSystem without active TaskContext") {
    runInChildThread {
      var callback: () => Long = null
      runInChildThread {
        assert(TaskContext.get() == null)
        callback = SparkHadoopUtil.get.getFSBytesReadOnThreadCallback()
        assert(callback() === 0L)
        registerFreshFileSystemStatistics("testnotaskcontext").incrementBytesRead(512L)
        assert(callback() === 512L)
      }
      SparkHadoopUtil.refreshFileSystemStatistics()
      assert(callback() === 512L)
    }
  }

  test("getFSBytesReadOnThreadCallback concurrent transition preserves all thread reads") {
    TaskContext.withTaskContext(TaskContext.empty()) {
      val stats = registerFreshFileSystemStatistics("testconcurrent")
      for (_ <- 1 to 50) {
        val callback = SparkHadoopUtil.get.getFSBytesReadOnThreadCallback()
        val barrier = new CyclicBarrier(2)
        val parentReads = 50
        val childReads = 50
        var childLast = -1L

        val childError = new AtomicReference[Throwable]()
        val child = new Thread(() => {
          try {
            barrier.await(10, TimeUnit.SECONDS)
            var prev = 0L
            for (i <- 1 to childReads) {
              stats.incrementBytesRead(2L)
              val observed = callback()
              assert(observed >= prev, s"non-monotonic child observation: $observed < $prev")
              assert(observed >= i * 2L, s"child missed own reads: $observed < ${i * 2L}")
              prev = observed
            }
            childLast = prev
          } catch {
            case t: Throwable => childError.set(t)
          }
        })
        child.start()
        barrier.await(10, TimeUnit.SECONDS)
        var parentPrev = 0L
        for (i <- 1 to parentReads) {
          stats.incrementBytesRead(3L)
          val observed = callback()
          assert(observed >= parentPrev,
            s"non-monotonic parent observation: $observed < $parentPrev")
          assert(observed >= i * 3L, s"parent missed own reads: $observed < ${i * 3L}")
          parentPrev = observed
        }
        child.join(10000L)
        assert(!child.isAlive, "child thread did not finish in time")
        Option(childError.get()).foreach(throw _)

        // Verify handoff from a third thread without calling callback() again on parent,
        // so a lost lastBaselineThreadBytes handoff cannot be masked by a trailing parent call.
        var finalObserved = -1L
        runInChildThread {
          finalObserved = callback()
        }
        assert(finalObserved === parentReads * 3L + childReads * 2L)
        assert(childLast <= finalObserved)
      }
    }
  }

  private def runInChildThread(body: => Unit): Unit = {
    val error = new AtomicReference[Throwable]()
    val thread = new Thread(() => {
      try {
        body
      } catch {
        case t: Throwable => error.set(t)
      }
    })
    thread.start()
    thread.join(10000L)
    assert(!thread.isAlive, "child thread did not finish in time")
    Option(error.get()).foreach(throw _)
  }

  private def registerFreshFileSystemStatistics(schemePrefix: String): FileSystem.Statistics = {
    SparkHadoopUtilSuite.registerFreshFileSystemStatistics(schemePrefix)
  }

  /**
   * Assert that a hadoop configuration option has the expected value.
   * @param hadoopConf configuration to query
   * @param key key to look up
   * @param expected expected value.
   */
  private def assertConfigValue(
      hadoopConf: Configuration,
      key: String,
      expected: String): Unit = {
    assert(hadoopConf.get(key) === expected,
      s"Mismatch in expected value of $key")
  }

  /**
   * Assert that a hadoop configuration option has the expected value
   * and has the expected source.
   *
   * @param hadoopConf configuration to query
   * @param key        key to look up
   * @param expected   expected value.
   * @param expectedSource string required to be in the property source string
   */
  private def assertConfigMatches(
      hadoopConf: Configuration,
      key: String,
      expected: String,
      expectedSource: String): Unit = {
    assertConfigValue(hadoopConf, key, expected)
    assertConfigSourceContains(hadoopConf, key, expectedSource)
  }

  /**
   * Assert that a source of a configuration matches a specific string.
   * @param hadoopConf hadoop configuration
   * @param key key to probe
   * @param expectedSource expected source
   */
  private def assertConfigSourceContains(
      hadoopConf: Configuration,
      key: String,
      expectedSource: String): Unit = {
    val v = hadoopConf.get(key)
    // get the source list
    val origin = SparkHadoopUtil.propertySources(hadoopConf, key)
    assert(origin.nonEmpty, s"Sources are missing for '$key' with value '$v'")
    assert(origin.contains(expectedSource),
      s"Expected source $key with value $v: and source $origin to contain $expectedSource")
  }
}

private[spark] object SparkHadoopUtilSuite {
  private val freshFsCounter = new AtomicInteger(0)

  def registerFreshFileSystemStatistics(schemePrefix: String): FileSystem.Statistics = {
    val targetName = classOf[TestBytesReadDelayedFS].getName
    val resourcePath = targetName.replace('.', '/') + ".class"
    val classBytes = Utils.tryWithResource(getClass.getClassLoader.getResourceAsStream(
      resourcePath)) { in =>
      assert(in != null, s"Missing class resource: $resourcePath")
      in.readAllBytes()
    }
    val loader = new ClassLoader(getClass.getClassLoader) {
      override def loadClass(name: String, resolve: Boolean): Class[_] = {
        if (name == targetName) {
          var cls = findLoadedClass(name)
          if (cls == null) {
            cls = defineClass(name, classBytes, 0, classBytes.length)
          }
          if (resolve) resolveClass(cls)
          cls
        } else {
          super.loadClass(name, resolve)
        }
      }
    }
    val fsClass = loader.loadClass(targetName).asSubclass(classOf[FileSystem])
    val scheme = s"$schemePrefix${freshFsCounter.incrementAndGet()}"
    FileSystem.getStatistics(scheme, fsClass)
  }
}

private class TestBytesReadDelayedFS extends FilterFileSystem
