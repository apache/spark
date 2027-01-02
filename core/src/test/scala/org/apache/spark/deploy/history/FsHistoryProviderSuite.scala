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

package org.apache.spark.deploy.history

import java.io._
import java.net.URLClassLoader
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, StandardOpenOption}
import java.util.{Date, Locale}
import java.util.concurrent.TimeUnit
import java.util.zip.{ZipInputStream, ZipOutputStream}

import scala.concurrent.duration._

import org.apache.hadoop.fs.{FileStatus, FileSystem, FSDataInputStream, Path}
import org.apache.hadoop.hdfs.{DFSInputStream, DistributedFileSystem}
import org.apache.hadoop.ipc.{CallerContext => HadoopCallerContext}
import org.apache.hadoop.security.AccessControlException
import org.apache.logging.log4j.Level
import org.mockito.ArgumentMatchers.{any, argThat}
import org.mockito.Mockito.{doThrow, mock, spy, verify, when}
import org.scalatest.PrivateMethodTester
import org.scalatest.concurrent.Eventually._
import org.scalatest.matchers.must.Matchers
import org.scalatest.matchers.should.Matchers._

import org.apache.spark.{JobExecutionStatus, SecurityManager, SPARK_VERSION, SparkConf, SparkContext, SparkFunSuite, SparkIllegalArgumentException}
import org.apache.spark.deploy.SparkHadoopUtil
import org.apache.spark.deploy.history.EventLogTestHelper._
import org.apache.spark.internal.config.{DRIVER_LOG_DFS_DIR, EVENT_LOG_COMPRESS}
import org.apache.spark.internal.config.History._
import org.apache.spark.internal.config.UI.{ADMIN_ACLS, ADMIN_ACLS_GROUPS, UI_VIEW_ACLS, UI_VIEW_ACLS_GROUPS, USER_GROUPS_MAPPING}
import org.apache.spark.io._
import org.apache.spark.scheduler._
import org.apache.spark.scheduler.cluster.ExecutorInfo
import org.apache.spark.security.GroupMappingServiceProvider
import org.apache.spark.status.{AppHistoryServerPlugin, AppStatusStore, ElementTrackingStore}
import org.apache.spark.status.KVUtils
import org.apache.spark.status.KVUtils.KVStoreScalaSerializer
import org.apache.spark.status.api.v1.{ApplicationAttemptInfo, ApplicationInfo}
import org.apache.spark.status.protobuf.KVStoreProtobufSerializer
import org.apache.spark.storage.BlockManagerId
import org.apache.spark.tags.ExtendedLevelDBTest
import org.apache.spark.ui.SparkUI
import org.apache.spark.util.{Clock, JsonProtocol, ManualClock, Utils}
import org.apache.spark.util.kvstore.{InMemoryStore, KVStore}
import org.apache.spark.util.logging.DriverLogger

abstract class FsHistoryProviderSuite extends SparkFunSuite with Matchers with PrivateMethodTester {

  private var testDir: File = null

  override def beforeEach(): Unit = {
    super.beforeEach()
    testDir = Utils.createTempDir(namePrefix = s"a b%20c+d")
  }

  override def afterEach(): Unit = {
    try {
      Utils.deleteRecursively(testDir)
    } finally {
      super.afterEach()
    }
  }

  protected def diskBackend: HybridStoreDiskBackend.Value

  protected def serializer: LocalStoreSerializer.Value = LocalStoreSerializer.JSON

  /** Create a fake log file using the new log format used in Spark 1.3+ */
  private def newLogFile(
      appId: String,
      appAttemptId: Option[String],
      inProgress: Boolean,
      codec: Option[String] = None,
      logDir: File = testDir): File = {
    val ip = if (inProgress) EventLogFileWriter.IN_PROGRESS else ""
    val logUri = SingleEventLogFileWriter.getLogPath(logDir.toURI, appId, appAttemptId, codec)
    val logPath = new Path(logUri).toUri.getPath + ip
    new File(logPath)
  }

  Seq(true, false).foreach { inMemory =>
    test(s"Parse application logs (inMemory = $inMemory)") {
      testAppLogParsing(inMemory)
    }
  }

  test("SPARK-31608: parse application logs with HybridStore") {
    testAppLogParsing(false, true)
  }

  test("SPARK-41685: Verify the configurable serializer for history server") {
    val conf = createTestConf()
    val serializerOfKVStore = KVUtils.serializerForHistoryServer(conf)
    assert(serializerOfKVStore.isInstanceOf[KVStoreScalaSerializer])
    if (serializer == LocalStoreSerializer.JSON) {
      assert(!serializerOfKVStore.isInstanceOf[KVStoreProtobufSerializer])
    } else {
      assert(serializerOfKVStore.isInstanceOf[KVStoreProtobufSerializer])
    }
  }

  private def testAppLogParsing(inMemory: Boolean, useHybridStore: Boolean = false): Unit = {
    val clock = new ManualClock(12345678)
    val conf = createTestConf(inMemory = inMemory, useHybridStore = useHybridStore)
    val provider = new FsHistoryProvider(conf, clock)

    // Write a new-style application log.
    val newAppComplete = newLogFile("new1", None, inProgress = false)
    writeFile(newAppComplete, None,
      SparkListenerApplicationStart(newAppComplete.getName(), Some("new-app-complete"), 1L, "test",
        None),
      SparkListenerApplicationEnd(5L, Some(1))
      )

    // Write a new-style application log.
    val newAppCompressedComplete = newLogFile("new1compressed", None, inProgress = false,
      Some(CompressionCodec.LZF))
    writeFile(
      newAppCompressedComplete, Some(CompressionCodec.createCodec(conf, CompressionCodec.LZF)),
      SparkListenerApplicationStart(newAppCompressedComplete.getName(), Some("new-complete-lzf"),
        1L, "test", None),
      SparkListenerApplicationEnd(4L))

    // Write an unfinished app, new-style.
    val newAppIncomplete = newLogFile("new2", None, inProgress = true)
    writeFile(newAppIncomplete, None,
      SparkListenerApplicationStart(newAppIncomplete.getName(), Some("new-incomplete"), 1L, "test",
        None)
      )

    // Force a reload of data from the log directory, and check that logs are loaded.
    // Take the opportunity to check that the offset checks work as expected.
    updateAndCheck(provider) { list =>
      list.size should be (3)
      list.count(_.attempts.head.completed) should be (2)

      def makeAppInfo(
          id: String,
          name: String,
          start: Long,
          end: Long,
          lastMod: Long,
          user: String,
          completed: Boolean,
          exitCode: Option[Int] = None): ApplicationInfo = {

        val duration = if (end > 0) end - start else 0
        // Get log dir info from the provider
        val logPath = new File(testDir, name).getAbsolutePath
        val (logSourceName, logSourceFullPath) = provider.getLogDirInfo(logPath)
        new ApplicationInfo(id, name, None, None, None, None,
          List(ApplicationAttemptInfo(None, new Date(start),
            new Date(end), new Date(lastMod), duration, user, completed, SPARK_VERSION, exitCode,
            Some(logSourceName), Some(logSourceFullPath))))
      }

      // For completed files, lastUpdated would be lastModified time.
      list(0) should be (makeAppInfo("new-app-complete", newAppComplete.getName(), 1L, 5L,
        newAppComplete.lastModified(), "test", true, Some(1)))
      list(1) should be (makeAppInfo("new-complete-lzf", newAppCompressedComplete.getName(),
        1L, 4L, newAppCompressedComplete.lastModified(), "test", true))

      // For Inprogress files, lastUpdated would be current loading time.
      list(2) should be (makeAppInfo("new-incomplete", newAppIncomplete.getName(), 1L, -1L,
        clock.getTimeMillis(), "test", false))

      // Make sure the UI can be rendered.
      list.foreach { info =>
        val appUi = provider.getAppUI(info.id, None)
        appUi should not be null
        appUi should not be None
      }
    }
  }

  test("SPARK-3697: ignore files that cannot be read.") {
    // setReadable(...) does not work on Windows. Please refer JDK-6728842.
    assume(!Utils.isWindows)

    class TestFsHistoryProvider extends FsHistoryProvider(createTestConf()) {
      var doMergeApplicationListingCall = 0
      override private[history] def doMergeApplicationListing(
          reader: EventLogFileReader,
          lastSeen: Long,
          enableSkipToEnd: Boolean,
          lastCompactionIndex: Option[Long]): Unit = {
        super.doMergeApplicationListing(reader, lastSeen, enableSkipToEnd, lastCompactionIndex)
        doMergeApplicationListingCall += 1
      }
    }
    val provider = new TestFsHistoryProvider

    val logFile1 = newLogFile("new1", None, inProgress = false)
    writeFile(logFile1, None,
      SparkListenerApplicationStart("app1-1", Some("app1-1"), 1L, "test", None),
      SparkListenerApplicationEnd(2L)
      )
    val logFile2 = newLogFile("new2", None, inProgress = false)
    writeFile(logFile2, None,
      SparkListenerApplicationStart("app1-2", Some("app1-2"), 1L, "test", None),
      SparkListenerApplicationEnd(2L)
      )
    logFile2.setReadable(false, false)
    // setReadable(false) is a no-op for root users since they bypass file
    // permission checks. Skip the test in that case.
    assume(!logFile2.canRead, "Test requires the file to be unreadable; " +
      "skipping when running as root.")

    updateAndCheck(provider) { list =>
      list.size should be (1)
    }

    provider.doMergeApplicationListingCall should be (1)
  }

  test("history file is renamed from inprogress to completed") {
    val provider = new FsHistoryProvider(createTestConf())

    val logFile1 = newLogFile("app1", None, inProgress = true)
    writeFile(logFile1, None,
      SparkListenerApplicationStart("app1", Some("app1"), 1L, "test", None),
      SparkListenerApplicationEnd(2L)
    )
    updateAndCheck(provider) { list =>
      list.size should be (1)
      provider.getAttempt("app1", None).logPath should endWith(EventLogFileWriter.IN_PROGRESS)
    }

    logFile1.renameTo(newLogFile("app1", None, inProgress = false))
    updateAndCheck(provider) { list =>
      list.size should be (1)
      provider.getAttempt("app1", None).logPath should not endWith(EventLogFileWriter.IN_PROGRESS)
    }
  }

  test("SPARK-39439: Check final file if in-progress event log file does not exist") {
    withTempDir { dir =>
      val conf = createTestConf()
      conf.set(HISTORY_LOG_DIR, dir.getAbsolutePath)
      conf.set(EVENT_LOG_ROLLING_MAX_FILES_TO_RETAIN, 1)
      conf.set(EVENT_LOG_COMPACTION_SCORE_THRESHOLD, 0.0d)
      val hadoopConf = SparkHadoopUtil.newConfiguration(conf)
      val fs = new Path(dir.getAbsolutePath).getFileSystem(hadoopConf)
      val provider = new FsHistoryProvider(conf)

      val mergeApplicationListing = PrivateMethod[Unit](Symbol("mergeApplicationListing"))

      val inProgressFile = newLogFile("app1", None, inProgress = true)
      val logAppender1 = new LogAppender("in-progress and final event log files does not exist")
      withLogAppender(logAppender1) {
        provider invokePrivate mergeApplicationListing(
          EventLogFileReader(fs, new Path(inProgressFile.toURI), None),
          System.currentTimeMillis,
          true
        )
      }
      val logs1 = logAppender1.loggingEvents.map(_.getMessage.getFormattedMessage)
        .filter(_.contains("In-progress event log file does not exist: "))
      assert(logs1.size === 1)

      writeFile(inProgressFile, None,
        SparkListenerApplicationStart("app1", Some("app1"), 1L, "test", None),
        SparkListenerApplicationEnd(2L))
      val finalFile = newLogFile("app1", None, inProgress = false)
      inProgressFile.renameTo(finalFile)
      val logAppender2 = new LogAppender("in-progress event log file has been renamed to final")
      withLogAppender(logAppender2) {
        provider invokePrivate mergeApplicationListing(
          EventLogFileReader(fs, new Path(inProgressFile.toURI), None),
          System.currentTimeMillis,
          true
        )
      }
      val logs2 = logAppender2.loggingEvents.map(_.getMessage.getFormattedMessage)
        .filter(_.contains("In-progress event log file does not exist: "))
      assert(logs2.isEmpty)
    }
  }

  test("Parse logs that application is not started") {
    val provider = new FsHistoryProvider(createTestConf())

    val logFile1 = newLogFile("app1", None, inProgress = true)
    writeFile(logFile1, None,
      SparkListenerLogStart("1.4")
    )
    updateAndCheck(provider) { list =>
      list.size should be (0)
    }
  }

  test("SPARK-5582: empty log directory") {
    val provider = new FsHistoryProvider(createTestConf())

    val logFile1 = newLogFile("app1", None, inProgress = true)
    writeFile(logFile1, None,
      SparkListenerApplicationStart("app1", Some("app1"), 1L, "test", None),
      SparkListenerApplicationEnd(2L))

    val oldLog = new File(testDir, "old1")
    oldLog.mkdir()

    provider.checkForLogs()
    val appListAfterRename = provider.getListing()
    appListAfterRename.size should be (1)
  }

  test("apps with multiple attempts with order") {
    val provider = new FsHistoryProvider(createTestConf())

    val attempt1 = newLogFile("app1", Some("attempt1"), inProgress = true)
    writeFile(attempt1, None,
      SparkListenerApplicationStart("app1", Some("app1"), 1L, "test", Some("attempt1"))
      )

    updateAndCheck(provider) { list =>
      list.size should be (1)
      list.head.attempts.size should be (1)
    }

    val attempt2 = newLogFile("app1", Some("attempt2"), inProgress = true)
    writeFile(attempt2, None,
      SparkListenerApplicationStart("app1", Some("app1"), 2L, "test", Some("attempt2"))
      )

    updateAndCheck(provider) { list =>
      list.size should be (1)
      list.head.attempts.size should be (2)
      list.head.attempts.head.attemptId should be (Some("attempt2"))
    }

    val attempt3 = newLogFile("app1", Some("attempt3"), inProgress = false)
    writeFile(attempt3, None,
      SparkListenerApplicationStart("app1", Some("app1"), 3L, "test", Some("attempt3")),
      SparkListenerApplicationEnd(4L)
      )

    updateAndCheck(provider) { list =>
      list.size should be (1)
      list.head.attempts.size should be (3)
      list.head.attempts.head.attemptId should be (Some("attempt3"))
    }

    val app2Attempt1 = newLogFile("app2", Some("attempt1"), inProgress = false)
    writeFile(app2Attempt1, None,
      SparkListenerApplicationStart("app2", Some("app2"), 5L, "test", Some("attempt1")),
      SparkListenerApplicationEnd(6L)
      )

    updateAndCheck(provider) { list =>
      list.size should be (2)
      list.head.attempts.size should be (1)
      list.last.attempts.size should be (3)
      list.head.attempts.head.attemptId should be (Some("attempt1"))

      list.foreach { app =>
        app.attempts.foreach { attempt =>
          val appUi = provider.getAppUI(app.id, attempt.attemptId)
          appUi should not be null
        }
      }

    }
  }

  test("log urls without customization") {
    val conf = createTestConf()
    val executorInfos = (1 to 5).map(createTestExecutorInfo("app1", "user1", _))

    val expected: Map[ExecutorInfo, Map[String, String]] = executorInfos.map { execInfo =>
      execInfo -> execInfo.logUrlMap
    }.toMap

    testHandlingExecutorLogUrl(conf, expected)
  }

  test("custom log urls, including FILE_NAME") {
    val conf = createTestConf()
      .set(CUSTOM_EXECUTOR_LOG_URL, getCustomExecutorLogUrl(includeFileName = true))

    // some of available attributes are not used in pattern which should be OK

    val executorInfos = (1 to 5).map(createTestExecutorInfo("app1", "user1", _))

    val expected: Map[ExecutorInfo, Map[String, String]] = executorInfos.map { execInfo =>
      val attr = execInfo.attributes
      val newLogUrlMap = attr("LOG_FILES").split(",").map { file =>
        val newLogUrl = getExpectedExecutorLogUrl(attr, Some(file))
        file -> newLogUrl
      }.toMap

      execInfo -> newLogUrlMap
    }.toMap

    testHandlingExecutorLogUrl(conf, expected)
  }

  test("custom log urls, excluding FILE_NAME") {
    val conf = createTestConf()
      .set(CUSTOM_EXECUTOR_LOG_URL, getCustomExecutorLogUrl(includeFileName = false))

    // some of available attributes are not used in pattern which should be OK

    val executorInfos = (1 to 5).map(createTestExecutorInfo("app1", "user1", _))

    val expected: Map[ExecutorInfo, Map[String, String]] = executorInfos.map { execInfo =>
      val attr = execInfo.attributes
      val newLogUrl = getExpectedExecutorLogUrl(attr, None)

      execInfo -> Map("log" -> newLogUrl)
    }.toMap

    testHandlingExecutorLogUrl(conf, expected)
  }

  test("custom log urls with invalid attribute") {
    // Here we are referring {{NON_EXISTING}} which is not available in attributes,
    // which Spark will fail back to provide origin log url with warning log.

    val conf = createTestConf()
      .set(CUSTOM_EXECUTOR_LOG_URL, getCustomExecutorLogUrl(includeFileName = true) +
        "/{{NON_EXISTING}}")

    val executorInfos = (1 to 5).map(createTestExecutorInfo("app1", "user1", _))

    val expected: Map[ExecutorInfo, Map[String, String]] = executorInfos.map { execInfo =>
      execInfo -> execInfo.logUrlMap
    }.toMap

    testHandlingExecutorLogUrl(conf, expected)
  }

  test("custom log urls, LOG_FILES not available while FILE_NAME is specified") {
    // For this case Spark will fail back to provide origin log url with warning log.

    val conf = createTestConf()
      .set(CUSTOM_EXECUTOR_LOG_URL, getCustomExecutorLogUrl(includeFileName = true))

    val executorInfos = (1 to 5).map(
      createTestExecutorInfo("app1", "user1", _, includingLogFiles = false))

    val expected: Map[ExecutorInfo, Map[String, String]] = executorInfos.map { execInfo =>
      execInfo -> execInfo.logUrlMap
    }.toMap

    testHandlingExecutorLogUrl(conf, expected)
  }

  test("custom log urls, app not finished, applyIncompleteApplication: true") {
    val conf = createTestConf()
      .set(CUSTOM_EXECUTOR_LOG_URL, getCustomExecutorLogUrl(includeFileName = true))
      .set(APPLY_CUSTOM_EXECUTOR_LOG_URL_TO_INCOMPLETE_APP, true)

    // ensure custom log urls are applied to incomplete application

    val executorInfos = (1 to 5).map(createTestExecutorInfo("app1", "user1", _))

    val expected: Map[ExecutorInfo, Map[String, String]] = executorInfos.map { execInfo =>
      val attr = execInfo.attributes
      val newLogUrlMap = attr("LOG_FILES").split(",").map { file =>
        val newLogUrl = getExpectedExecutorLogUrl(attr, Some(file))
        file -> newLogUrl
      }.toMap

      execInfo -> newLogUrlMap
    }.toMap

    testHandlingExecutorLogUrl(conf, expected, isCompletedApp = false)
  }

  test("custom log urls, app not finished, applyIncompleteApplication: false") {
    val conf = createTestConf()
      .set(CUSTOM_EXECUTOR_LOG_URL, getCustomExecutorLogUrl(includeFileName = true))
      .set(APPLY_CUSTOM_EXECUTOR_LOG_URL_TO_INCOMPLETE_APP, false)

    // ensure custom log urls are NOT applied to incomplete application

    val executorInfos = (1 to 5).map(createTestExecutorInfo("app1", "user1", _))

    val expected: Map[ExecutorInfo, Map[String, String]] = executorInfos.map { execInfo =>
      execInfo -> execInfo.logUrlMap
    }.toMap

    testHandlingExecutorLogUrl(conf, expected, isCompletedApp = false)
  }

  test("SPARK-62643: empty custom log url is not applied") {
    val conf = createTestConf()
      .set(CUSTOM_EXECUTOR_LOG_URL, "")
    val execInfo = createTestExecutorInfo("app1", "user1", 1)

    testHandlingExecutorLogUrl(conf, Map(execInfo -> execInfo.logUrlMap))
  }

  test("SPARK-62086: custom driver log url, no driver log urls recorded") {
    // Some cluster managers, e.g. Kubernetes without spark.ui.custom.driver.log.url, record
    // neither log urls nor attributes for the driver. APP_ID is provided from the application
    // info.
    val conf = createTestConf()
      .set(CUSTOM_DRIVER_LOG_URL, "http://newhost:9999/logs/{{APP_ID}}/driver")
    val execInfo = createTestExecutorInfo("app1", "user1", 1)

    // executors keep their original log urls
    testHandlingDriverLogUrl(conf, driverLogs = None, driverAttributes = None,
      expectedDriverLogs = Map("log" -> "http://newhost:9999/logs/app1/driver"),
      expectedExecutorLogUrlMap = Map(execInfo -> execInfo.logUrlMap))
  }

  test("SPARK-62086: custom driver log url with invalid attribute, no driver log urls recorded") {
    // {{NON_EXISTING}} is not available in the attributes, so the custom executor log url applies
    // to the driver. APP_ID is only provided for the custom driver log url, so the custom executor
    // log url cannot be filled either, and the driver keeps its original log urls, which are empty.
    val conf = createTestConf()
      .set(CUSTOM_EXECUTOR_LOG_URL, "http://newhost:9999/logs/{{APP_ID}}")
      .set(CUSTOM_DRIVER_LOG_URL, "http://newhost:9999/logs/{{APP_ID}}/{{NON_EXISTING}}")

    testHandlingDriverLogUrl(conf, driverLogs = None, driverAttributes = None,
      expectedDriverLogs = Map.empty)
  }

  test("SPARK-62086: custom driver log url, recorded driver attributes take precedence") {
    // The driver recorded an APP_ID attribute but no log urls, so the recorded APP_ID wins over
    // the application ID.
    val conf = createTestConf()
      .set(CUSTOM_DRIVER_LOG_URL, "http://newhost:9999/logs/{{APP_ID}}/{{CONTAINER_ID}}")

    testHandlingDriverLogUrl(conf, driverLogs = Some(Map.empty),
      driverAttributes = Some(Map("APP_ID" -> "recorded-app", "CONTAINER_ID" -> "container0")),
      expectedDriverLogs = Map("log" -> "http://newhost:9999/logs/recorded-app/container0"))
  }

  test("SPARK-62086: custom driver log url, " +
    "APP_ID is not provided if driver log urls are recorded") {
    // The driver recorded log urls but no APP_ID attribute, and no custom executor log url is set,
    // so Spark keeps the original driver log urls.
    val conf = createTestConf()
      .set(CUSTOM_DRIVER_LOG_URL, "http://newhost:9999/logs/{{APP_ID}}/driver")
    val driverLogs = Map("stdout" -> "http://driverhost:8888/stdout")

    testHandlingDriverLogUrl(conf, driverLogs = Some(driverLogs),
      driverAttributes = Some(Map("CONTAINER_ID" -> "container0")),
      expectedDriverLogs = driverLogs)
  }

  test("SPARK-62086: custom driver log url with invalid attribute " +
    "falls back to custom executor log url") {
    // {{NON_EXISTING}} is not available in the attributes, so the custom executor log url applies
    // to the driver, as if the custom driver log url were not set.
    val conf = createTestConf()
      .set(CUSTOM_EXECUTOR_LOG_URL, getCustomExecutorLogUrl(includeFileName = false))
      .set(CUSTOM_DRIVER_LOG_URL, "http://newhost:9999/logs/{{CONTAINER_ID}}/{{NON_EXISTING}}")
    // the driver records all the attributes that the custom executor log url needs
    val driverInfo = createTestExecutorInfo("app1", "user1", 0)
    val execInfo = createTestExecutorInfo("app1", "user1", 1)
    val expectedExecutorLogs = Map("log" -> getExpectedExecutorLogUrl(execInfo.attributes, None))

    testHandlingDriverLogUrl(conf, driverLogs = Some(driverInfo.logUrlMap),
      driverAttributes = Some(driverInfo.attributes),
      expectedDriverLogs = Map("log" -> getExpectedExecutorLogUrl(driverInfo.attributes, None)),
      expectedExecutorLogUrlMap = Map(execInfo -> expectedExecutorLogs))
  }

  test("SPARK-62086: custom driver log url using APP_ID " +
    "falls back to custom executor log url for a driver that recorded log urls") {
    // In a history server that reads the event logs of several cluster managers, a YARN
    // cluster-mode driver records log urls and attributes but no APP_ID attribute, and APP_ID is
    // not provided because it recorded log urls. So the driver pattern meant for Kubernetes cannot
    // be filled, and the driver gets the link from the custom executor log url.
    val conf = createTestConf()
      .set(CUSTOM_EXECUTOR_LOG_URL, getCustomExecutorLogUrl(includeFileName = false))
      .set(CUSTOM_DRIVER_LOG_URL, "http://newhost:9999/logs/{{APP_ID}}/driver")
    val driverInfo = createTestExecutorInfo("app1", "user1", 0)

    testHandlingDriverLogUrl(conf, driverLogs = Some(driverInfo.logUrlMap),
      driverAttributes = Some(driverInfo.attributes),
      expectedDriverLogs = Map("log" -> getExpectedExecutorLogUrl(driverInfo.attributes, None)))
  }

  test("SPARK-62086: neither custom driver log url nor custom executor log url " +
    "can be filled") {
    // Neither log url pattern can be filled, so the driver keeps its original log urls.
    val conf = createTestConf()
      .set(CUSTOM_EXECUTOR_LOG_URL, "http://newhost:9999/logs/{{NON_EXISTING}}")
      .set(CUSTOM_DRIVER_LOG_URL, "http://newhost:9999/logs/{{CONTAINER_ID}}/{{NON_EXISTING}}")
    val driverInfo = createTestExecutorInfo("app1", "user1", 0)

    testHandlingDriverLogUrl(conf, driverLogs = Some(driverInfo.logUrlMap),
      driverAttributes = Some(driverInfo.attributes), expectedDriverLogs = driverInfo.logUrlMap)
  }

  test("SPARK-62086: custom executor log url applies to the driver " +
    "if custom driver log url is not set") {
    // YARN cluster mode records log urls and attributes for the driver, and the custom executor
    // log url is applied to the driver as well.
    val conf = createTestConf()
      .set(CUSTOM_EXECUTOR_LOG_URL, getCustomExecutorLogUrl(includeFileName = true))
    val driverInfo = createTestExecutorInfo("app1", "user1", 0)
    val attr = driverInfo.attributes
    val expectedDriverLogs = attr("LOG_FILES").split(",").map { file =>
      file -> getExpectedExecutorLogUrl(attr, Some(file))
    }.toMap

    testHandlingDriverLogUrl(conf, driverLogs = Some(driverInfo.logUrlMap),
      driverAttributes = Some(attr), expectedDriverLogs = expectedDriverLogs)
  }

  test("SPARK-62086: APP_ID is not provided for the driver " +
    "if only custom executor log url is set") {
    // APP_ID is only provided for the custom driver log url. The driver recorded no log urls or
    // attributes, so it keeps its original log urls, which are empty. The executors recorded no
    // APP_ID attribute either, so they keep their original log urls too.
    val conf = createTestConf()
      .set(CUSTOM_EXECUTOR_LOG_URL, "http://newhost:9999/logs/{{APP_ID}}")
    val execInfo = createTestExecutorInfo("app1", "user1", 1)

    testHandlingDriverLogUrl(conf, driverLogs = None, driverAttributes = None,
      expectedDriverLogs = Map.empty,
      expectedExecutorLogUrlMap = Map(execInfo -> execInfo.logUrlMap))
  }

  test("SPARK-62086: custom driver log url takes precedence " +
    "over custom executor log url for the driver") {
    val conf = createTestConf()
      .set(CUSTOM_EXECUTOR_LOG_URL, getCustomExecutorLogUrl(includeFileName = false))
      .set(CUSTOM_DRIVER_LOG_URL, "http://newhost:9999/logs/{{USER}}/{{CONTAINER_ID}}")
    // the driver records all the attributes that the custom executor log url needs
    val driverInfo = createTestExecutorInfo("app1", "user1", 0)
    val execInfo = createTestExecutorInfo("app1", "user1", 1)
    val expectedExecutorLogs = Map("log" -> getExpectedExecutorLogUrl(execInfo.attributes, None))

    testHandlingDriverLogUrl(conf, driverLogs = Some(driverInfo.logUrlMap),
      driverAttributes = Some(driverInfo.attributes),
      expectedDriverLogs = Map("log" -> "http://newhost:9999/logs/user1/container0"),
      expectedExecutorLogUrlMap = Map(execInfo -> expectedExecutorLogs))
  }

  test("SPARK-62086: custom driver log url, app not finished, " +
    "driver applyIncompleteApplication: true") {
    val conf = createTestConf()
      .set(CUSTOM_EXECUTOR_LOG_URL, getCustomExecutorLogUrl(includeFileName = false))
      .set(APPLY_CUSTOM_EXECUTOR_LOG_URL_TO_INCOMPLETE_APP, false)
      .set(CUSTOM_DRIVER_LOG_URL, "http://newhost:9999/logs/{{APP_ID}}/driver")
      .set(APPLY_CUSTOM_DRIVER_LOG_URL_TO_INCOMPLETE_APP, true)
    val execInfo = createTestExecutorInfo("app1", "user1", 1)

    // the custom driver log url is applied, but the custom executor log url is not
    testHandlingDriverLogUrl(conf, driverLogs = None, driverAttributes = None,
      expectedDriverLogs = Map("log" -> "http://newhost:9999/logs/app1/driver"),
      expectedExecutorLogUrlMap = Map(execInfo -> execInfo.logUrlMap),
      isCompletedApp = false)
  }

  test("SPARK-62086: custom driver log url, app not finished, " +
    "driver applyIncompleteApplication: false") {
    val conf = createTestConf()
      .set(CUSTOM_EXECUTOR_LOG_URL, getCustomExecutorLogUrl(includeFileName = false))
      .set(APPLY_CUSTOM_EXECUTOR_LOG_URL_TO_INCOMPLETE_APP, true)
      .set(CUSTOM_DRIVER_LOG_URL, "http://newhost:9999/logs/{{USER}}/{{CONTAINER_ID}}")
      .set(APPLY_CUSTOM_DRIVER_LOG_URL_TO_INCOMPLETE_APP, false)
    // the driver records all the attributes that both custom log urls need
    val driverInfo = createTestExecutorInfo("app1", "user1", 0)
    val execInfo = createTestExecutorInfo("app1", "user1", 1)
    val expectedExecutorLogs = Map("log" -> getExpectedExecutorLogUrl(execInfo.attributes, None))

    // the driver is handled as if the custom driver log url were not set, so the custom executor
    // log url applies to the driver as well as to the executors
    testHandlingDriverLogUrl(conf, driverLogs = Some(driverInfo.logUrlMap),
      driverAttributes = Some(driverInfo.attributes),
      expectedDriverLogs = Map("log" -> getExpectedExecutorLogUrl(driverInfo.attributes, None)),
      expectedExecutorLogUrlMap = Map(execInfo -> expectedExecutorLogs),
      isCompletedApp = false)
  }

  test("SPARK-62086: custom driver log url, app not finished, " +
    "executor applyIncompleteApplication: false") {
    // spark.history.custom.driver.log.url.applyIncompleteApplication is not set, so it falls
    // back to spark.history.custom.executor.log.url.applyIncompleteApplication.
    val conf = createTestConf()
      .set(CUSTOM_DRIVER_LOG_URL, "http://newhost:9999/logs/{{APP_ID}}/driver")
      .set(APPLY_CUSTOM_EXECUTOR_LOG_URL_TO_INCOMPLETE_APP, false)

    testHandlingDriverLogUrl(conf, driverLogs = None, driverAttributes = None,
      expectedDriverLogs = Map.empty, isCompletedApp = false)
  }

  test("SPARK-62086: custom driver log url, app not finished, " +
    "applyIncompleteApplication not set") {
    // Neither spark.history.custom.driver.log.url.applyIncompleteApplication nor
    // spark.history.custom.executor.log.url.applyIncompleteApplication is set, so it falls back
    // to the default of the latter, which is true.
    val conf = createTestConf()
      .set(CUSTOM_DRIVER_LOG_URL, "http://newhost:9999/logs/{{APP_ID}}/driver")

    // ensure the custom driver log url is applied to incomplete application
    testHandlingDriverLogUrl(conf, driverLogs = None, driverAttributes = None,
      expectedDriverLogs = Map("log" -> "http://newhost:9999/logs/app1/driver"),
      isCompletedApp = false)
  }

  test("SPARK-62086: custom driver log url with invalid attribute, app not finished, " +
    "executor applyIncompleteApplication: false") {
    // The driver pattern cannot be filled, and the custom executor log url is not applied to
    // incomplete applications, so the driver keeps its original log urls.
    val conf = createTestConf()
      .set(CUSTOM_EXECUTOR_LOG_URL, getCustomExecutorLogUrl(includeFileName = false))
      .set(APPLY_CUSTOM_EXECUTOR_LOG_URL_TO_INCOMPLETE_APP, false)
      .set(CUSTOM_DRIVER_LOG_URL, "http://newhost:9999/logs/{{APP_ID}}/driver")
      .set(APPLY_CUSTOM_DRIVER_LOG_URL_TO_INCOMPLETE_APP, true)
    val driverInfo = createTestExecutorInfo("app1", "user1", 0)

    testHandlingDriverLogUrl(conf, driverLogs = Some(driverInfo.logUrlMap),
      driverAttributes = Some(driverInfo.attributes), expectedDriverLogs = driverInfo.logUrlMap,
      isCompletedApp = false)
  }

  test("SPARK-62086: driver applyIncompleteApplication has no effect " +
    "if custom driver log url is not set") {
    // spark.history.custom.driver.log.url is not set, so the driver follows
    // spark.history.custom.executor.log.url.applyIncompleteApplication, and the custom executor
    // log url applies to the driver of an incomplete application.
    val conf = createTestConf()
      .set(CUSTOM_EXECUTOR_LOG_URL, getCustomExecutorLogUrl(includeFileName = false))
      .set(APPLY_CUSTOM_EXECUTOR_LOG_URL_TO_INCOMPLETE_APP, true)
      .set(APPLY_CUSTOM_DRIVER_LOG_URL_TO_INCOMPLETE_APP, false)
    val driverInfo = createTestExecutorInfo("app1", "user1", 0)

    testHandlingDriverLogUrl(conf, driverLogs = Some(driverInfo.logUrlMap),
      driverAttributes = Some(driverInfo.attributes),
      expectedDriverLogs = Map("log" -> getExpectedExecutorLogUrl(driverInfo.attributes, None)),
      isCompletedApp = false)
  }

  test("SPARK-62643: empty custom driver log url falls back to custom executor log url") {
    // The empty custom driver log url is handled as if it were not set, so the custom executor
    // log url applies to the driver.
    val conf = createTestConf()
      .set(CUSTOM_EXECUTOR_LOG_URL, getCustomExecutorLogUrl(includeFileName = false))
      .set(CUSTOM_DRIVER_LOG_URL, "")
    val driverInfo = createTestExecutorInfo("app1", "user1", 0)

    testHandlingDriverLogUrl(conf, driverLogs = Some(driverInfo.logUrlMap),
      driverAttributes = Some(driverInfo.attributes),
      expectedDriverLogs = Map("log" -> getExpectedExecutorLogUrl(driverInfo.attributes, None)))
  }

  private def getCustomExecutorLogUrl(includeFileName: Boolean): String = {
    val baseUrl = "http://newhost:9999/logs/clusters/{{CLUSTER_ID}}/users/{{USER}}/containers/" +
      "{{CONTAINER_ID}}"
    if (includeFileName) baseUrl + "/{{FILE_NAME}}" else baseUrl
  }

  private def getExpectedExecutorLogUrl(
      attributes: Map[String, String],
      fileName: Option[String]): String = {
    val baseUrl = s"http://newhost:9999/logs/clusters/${attributes("CLUSTER_ID")}" +
      s"/users/${attributes("USER")}/containers/${attributes("CONTAINER_ID")}"

    fileName match {
      case Some(file) => baseUrl + s"/$file"
      case None => baseUrl
    }
  }

  private def testHandlingExecutorLogUrl(
      conf: SparkConf,
      expectedLogUrlMap: Map[ExecutorInfo, Map[String, String]],
      isCompletedApp: Boolean = true): Unit = {
    val provider = new FsHistoryProvider(conf)

    val attempt1 = newLogFile("app1", Some("attempt1"), inProgress = true)

    val executorAddedEvents = expectedLogUrlMap.keys.zipWithIndex.map { case (execInfo, idx) =>
      SparkListenerExecutorAdded(1 + idx, s"exec$idx", execInfo)
    }.toList.sortBy(_.time)
    val allEvents = List(SparkListenerApplicationStart("app1", Some("app1"), 1L,
      "test", Some("attempt1"))) ++ executorAddedEvents ++
      (if (isCompletedApp) List(SparkListenerApplicationEnd(1000L)) else Seq())

    writeFile(attempt1, None, allEvents: _*)

    updateAndCheck(provider) { list =>
      list.size should be (1)
      list.head.attempts.size should be (1)

      list.foreach { app =>
        app.attempts.foreach { attempt =>
          val appUi = provider.getAppUI(app.id, attempt.attemptId)
          appUi should not be null
          val executors = appUi.get.ui.store.executorList(false).iterator
          executors should not be null

          val iterForExpectation = expectedLogUrlMap.iterator

          var executorCount = 0
          while (executors.hasNext) {
            val executor = executors.next()
            val (expectedExecInfo, expectedLogs) = iterForExpectation.next()

            executor.hostPort should startWith(expectedExecInfo.executorHost)
            executor.executorLogs should be(expectedLogs)

            executorCount += 1
          }

          executorCount should be (expectedLogUrlMap.size)
        }
      }
    }
  }

  private def testHandlingDriverLogUrl(
      conf: SparkConf,
      driverLogs: Option[Map[String, String]],
      driverAttributes: Option[Map[String, String]],
      expectedDriverLogs: Map[String, String],
      expectedExecutorLogUrlMap: Map[ExecutorInfo, Map[String, String]] = Map.empty,
      isCompletedApp: Boolean = true): Unit = {
    val provider = new FsHistoryProvider(conf)
    try {
      val attempt1 = newLogFile("app1", Some("attempt1"), inProgress = true)

      // As SparkContext does, register the driver block manager, which adds the driver to the
      // executors, before posting the application start event with the driver log urls.
      val driverAdded = SparkListenerBlockManagerAdded(1L,
        BlockManagerId(SparkContext.DRIVER_IDENTIFIER, "driverhost", 7079), 100L)
      // Use an application name that differs from the application ID, to check that APP_ID is set
      // to the ID and not the name.
      val appStart = SparkListenerApplicationStart("test-app", Some("app1"), 1L, "test",
        Some("attempt1"), driverLogs, driverAttributes)
      val executors = expectedExecutorLogUrlMap.toSeq.zipWithIndex.map {
        case ((execInfo, expectedLogs), idx) => (s"exec$idx", execInfo, expectedLogs)
      }
      val executorAddedEvents = executors.map { case (execId, execInfo, _) =>
        SparkListenerExecutorAdded(2L, execId, execInfo)
      }
      val appEnd = if (isCompletedApp) Some(SparkListenerApplicationEnd(1000L)) else None
      val events = Seq(driverAdded, appStart) ++ executorAddedEvents ++ appEnd

      writeFile(attempt1, None, events: _*)

      updateAndCheck(provider) { list =>
        list.size should be (1)
        list.head.attempts.size should be (1)

        val appUi = provider.getAppUI(list.head.id, list.head.attempts.head.attemptId)
        appUi should not be None
        val store = appUi.get.ui.store
        val logsFromList =
          store.executorList(false).map(exec => exec.id -> exec.executorLogs).toMap
        // the extra entry is the driver
        logsFromList.size should be (executors.size + 1)

        store.executorSummary(SparkContext.DRIVER_IDENTIFIER).executorLogs should be (
          expectedDriverLogs)
        logsFromList.get(SparkContext.DRIVER_IDENTIFIER) should be (Some(expectedDriverLogs))
        executors.foreach { case (execId, _, expectedLogs) =>
          store.executorSummary(execId).executorLogs should be (expectedLogs)
          logsFromList.get(execId) should be (Some(expectedLogs))
        }
      }
    } finally {
      provider.stop()
    }
  }

  test("log cleaner") {
    val maxAge = TimeUnit.SECONDS.toMillis(10)
    val clock = new ManualClock(maxAge / 2)
    val provider = new FsHistoryProvider(
      createTestConf().set(MAX_LOG_AGE_S.key, s"${maxAge}ms"), clock)

    val log1 = newLogFile("app1", Some("attempt1"), inProgress = false)
    writeFile(log1, None,
      SparkListenerApplicationStart("app1", Some("app1"), 1L, "test", Some("attempt1")),
      SparkListenerApplicationEnd(2L)
      )
    log1.setLastModified(0L)

    val log2 = newLogFile("app1", Some("attempt2"), inProgress = false)
    writeFile(log2, None,
      SparkListenerApplicationStart("app1", Some("app1"), 3L, "test", Some("attempt2")),
      SparkListenerApplicationEnd(4L)
      )
    log2.setLastModified(clock.getTimeMillis())

    updateAndCheck(provider) { list =>
      list.size should be (1)
      list.head.attempts.size should be (2)
    }

    // Move the clock forward so log1 exceeds the max age.
    clock.advance(maxAge)

    updateAndCheck(provider) { list =>
      list.size should be (1)
      list.head.attempts.size should be (1)
      list.head.attempts.head.attemptId should be (Some("attempt2"))
    }
    assert(!log1.exists())

    // Do the same for the other log.
    clock.advance(maxAge)

    updateAndCheck(provider) { list =>
      list.size should be (0)
    }
    assert(!log2.exists())
  }

  test("should not clean inprogress application with lastUpdated time less than maxTime") {
    val firstFileModifiedTime = TimeUnit.DAYS.toMillis(1)
    val secondFileModifiedTime = TimeUnit.DAYS.toMillis(6)
    val maxAge = TimeUnit.DAYS.toMillis(7)
    val clock = new ManualClock(0)
    val provider = new FsHistoryProvider(
      createTestConf().set(MAX_LOG_AGE_S, maxAge / 1000), clock)
    val log = newLogFile("inProgressApp1", None, inProgress = true)
    writeFile(log, None,
      SparkListenerApplicationStart(
        "inProgressApp1", Some("inProgressApp1"), 3L, "test", Some("attempt1"))
    )
    clock.setTime(firstFileModifiedTime)
    log.setLastModified(clock.getTimeMillis())
    provider.checkForLogs()
    writeFile(log, None,
      SparkListenerApplicationStart(
        "inProgressApp1", Some("inProgressApp1"), 3L, "test", Some("attempt1")),
      SparkListenerJobStart(0, 1L, Nil, null)
    )

    clock.setTime(secondFileModifiedTime)
    log.setLastModified(clock.getTimeMillis())
    provider.checkForLogs()
    clock.setTime(TimeUnit.DAYS.toMillis(10))
    writeFile(log, None,
      SparkListenerApplicationStart(
        "inProgressApp1", Some("inProgressApp1"), 3L, "test", Some("attempt1")),
      SparkListenerJobStart(0, 1L, Nil, null),
      SparkListenerJobEnd(0, 1L, JobSucceeded)
    )
    log.setLastModified(clock.getTimeMillis())
    provider.checkForLogs()
    // This should not trigger any cleanup
    updateAndCheck(provider) { list =>
      list.size should be(1)
    }
  }

  test("log cleaner for inProgress files") {
    val firstFileModifiedTime = TimeUnit.SECONDS.toMillis(10)
    val secondFileModifiedTime = TimeUnit.SECONDS.toMillis(20)
    val maxAge = TimeUnit.SECONDS.toMillis(40)
    val clock = new ManualClock(0)
    val provider = new FsHistoryProvider(
      createTestConf().set(MAX_LOG_AGE_S.key, s"${maxAge}ms"), clock)

    val log1 = newLogFile("inProgressApp1", None, inProgress = true)
    writeFile(log1, None,
      SparkListenerApplicationStart(
        "inProgressApp1", Some("inProgressApp1"), 3L, "test", Some("attempt1"))
    )

    clock.setTime(firstFileModifiedTime)
    provider.checkForLogs()

    val log2 = newLogFile("inProgressApp2", None, inProgress = true)
    writeFile(log2, None,
      SparkListenerApplicationStart(
        "inProgressApp2", Some("inProgressApp2"), 23L, "test2", Some("attempt2"))
    )

    clock.setTime(secondFileModifiedTime)
    provider.checkForLogs()

    // This should not trigger any cleanup
    updateAndCheck(provider) { list =>
      list.size should be(2)
    }

    // Should trigger cleanup for first file but not second one
    clock.setTime(firstFileModifiedTime + maxAge + 1)
    updateAndCheck(provider) { list =>
      list.size should be(1)
    }
    assert(!log1.exists())
    assert(log2.exists())

    // Should cleanup the second file as well.
    clock.setTime(secondFileModifiedTime + maxAge + 1)
    updateAndCheck(provider) { list =>
      list.size should be(0)
    }
    assert(!log1.exists())
    assert(!log2.exists())
  }

  test("Event log copy") {
    val provider = new FsHistoryProvider(createTestConf())
    val logs = (1 to 2).map { i =>
      val log = newLogFile("downloadApp1", Some(s"attempt$i"), inProgress = false)
      writeFile(log, None,
        SparkListenerApplicationStart(
          "downloadApp1", Some("downloadApp1"), 5000L * i, "test", Some(s"attempt$i")),
        SparkListenerApplicationEnd(5001L * i)
      )
      log
    }
    provider.checkForLogs()

    (1 to 2).foreach { i =>
      val underlyingStream = new ByteArrayOutputStream()
      val outputStream = new ZipOutputStream(underlyingStream)
      provider.writeEventLogs("downloadApp1", Some(s"attempt$i"), outputStream)
      outputStream.close()
      val inputStream = new ZipInputStream(new ByteArrayInputStream(underlyingStream.toByteArray))
      var totalEntries = 0
      var entry = inputStream.getNextEntry
      entry should not be null
      while (entry != null) {
        val expected = Files.readString(logs.find(_.getName == entry.getName).get.toPath)
        Utils.toString(inputStream) should be (expected)
        totalEntries += 1
        entry = inputStream.getNextEntry
      }
      totalEntries should be (1)
      inputStream.close()
    }
  }

  test("driver log cleaner") {
    val firstFileModifiedTime = TimeUnit.SECONDS.toMillis(10)
    val secondFileModifiedTime = TimeUnit.SECONDS.toMillis(20)
    val maxAge = TimeUnit.SECONDS.toSeconds(40)
    val clock = new ManualClock(0)
    val testConf = new SparkConf()
    testConf.set(HISTORY_LOG_DIR, Utils.createTempDir(namePrefix = "eventLog").getAbsolutePath())
    testConf.set(DRIVER_LOG_DFS_DIR, testDir.getAbsolutePath())
    testConf.set(DRIVER_LOG_CLEANER_ENABLED, true)
    testConf.set(DRIVER_LOG_CLEANER_INTERVAL, maxAge / 4)
    testConf.set(MAX_DRIVER_LOG_AGE_S, maxAge)
    val provider = new FsHistoryProvider(testConf, clock)

    val log1 = Utils.getFile(testDir, "1" + DriverLogger.DRIVER_LOG_FILE_SUFFIX)
    createEmptyFile(log1)
    clock.setTime(firstFileModifiedTime)
    log1.setLastModified(clock.getTimeMillis())
    provider.cleanDriverLogs()

    val log2 = Utils.getFile(testDir, "2" + DriverLogger.DRIVER_LOG_FILE_SUFFIX)
    createEmptyFile(log2)
    val log3 = Utils.getFile(testDir, "3" + DriverLogger.DRIVER_LOG_FILE_SUFFIX)
    createEmptyFile(log3)
    clock.setTime(secondFileModifiedTime)
    log2.setLastModified(clock.getTimeMillis())
    log3.setLastModified(clock.getTimeMillis())
    // This should not trigger any cleanup
    provider.cleanDriverLogs()
    KVUtils.viewToSeq(provider.listing.view(classOf[LogInfo])).size should be(3)

    // Should trigger cleanup for first file but not second one
    clock.setTime(firstFileModifiedTime + TimeUnit.SECONDS.toMillis(maxAge) + 1)
    provider.cleanDriverLogs()
    KVUtils.viewToSeq(provider.listing.view(classOf[LogInfo])).size should be(2)
    assert(!log1.exists())
    assert(log2.exists())
    assert(log3.exists())

    // Update the third file length while keeping the original modified time
    Files.writeString(log3.toPath, "Add logs to file")
    log3.setLastModified(secondFileModifiedTime)
    // Should cleanup the second file but not the third file, as filelength changed.
    clock.setTime(secondFileModifiedTime + TimeUnit.SECONDS.toMillis(maxAge) + 1)
    provider.cleanDriverLogs()
    KVUtils.viewToSeq(provider.listing.view(classOf[LogInfo])).size should be(1)
    assert(!log1.exists())
    assert(!log2.exists())
    assert(log3.exists())

    // Should cleanup the third file as well.
    clock.setTime(secondFileModifiedTime + 2 * TimeUnit.SECONDS.toMillis(maxAge) + 2)
    provider.cleanDriverLogs()
    KVUtils.viewToSeq(provider.listing.view(classOf[LogInfo])).size should be(0)
    assert(!log3.exists())
  }

  test("SPARK-8372: new logs with no app ID are ignored") {
    val provider = new FsHistoryProvider(createTestConf())

    // Write a new log file without an app id, to make sure it's ignored.
    val logFile1 = newLogFile("app1", None, inProgress = true)
    writeFile(logFile1, None,
      SparkListenerLogStart("1.4")
    )

    updateAndCheck(provider) { list =>
      list.size should be (0)
    }
  }

  test("provider correctly checks whether fs is in safe mode") {
    val provider = spy[FsHistoryProvider](new FsHistoryProvider(createTestConf()))
    val dfs = mock(classOf[DistributedFileSystem])
    // Asserts that safe mode is false because we can't really control the return value of the mock,
    // since the API is different between hadoop 1 and 2.
    assert(!provider.isFsInSafeMode(dfs))
  }

  test("provider waits for safe mode to finish before initializing") {
    val clock = new ManualClock()
    val provider = new SafeModeTestProvider(createTestConf(), clock)
    val initThread = provider.initialize()
    try {
      provider.getConfig().keys should contain ("HDFS State")

      clock.setTime(5000)
      provider.getConfig().keys should contain ("HDFS State")

      provider.inSafeMode = false
      clock.setTime(10000)

      eventually(timeout(3.second), interval(10.milliseconds)) {
        provider.getConfig().keys should not contain ("HDFS State")
      }
    } finally {
      provider.stop()
    }
  }

  testRetry("provider reports error after FS leaves safe mode") {
    testDir.delete()
    val clock = new ManualClock()
    val provider = new SafeModeTestProvider(createTestConf(), clock)
    val errorHandler = mock(classOf[Thread.UncaughtExceptionHandler])
    provider.startSafeModeCheckThread(Some(errorHandler))
    try {
      provider.inSafeMode = false
      clock.setTime(10000)

      eventually(timeout(3.second), interval(10.milliseconds)) {
        verify(errorHandler).uncaughtException(any(), any())
      }
    } finally {
      provider.stop()
    }
  }

  test("ignore hidden files") {

    // FsHistoryProvider should ignore hidden files.  (It even writes out a hidden file itself
    // that should be ignored).

    // write out one totally bogus hidden file
    val hiddenGarbageFile = new File(testDir, ".garbage")
    Utils.tryWithResource(new PrintWriter(hiddenGarbageFile)) { out =>
      // scalastyle:off println
      out.println("GARBAGE")
      // scalastyle:on println
    }

    // also write out one real event log file, but since its a hidden file, we shouldn't read it
    val tmpNewAppFile = newLogFile("hidden", None, inProgress = false)
    val hiddenNewAppFile = new File(tmpNewAppFile.getParentFile, "." + tmpNewAppFile.getName)
    tmpNewAppFile.renameTo(hiddenNewAppFile)

    // and write one real file, which should still get picked up just fine
    val newAppComplete = newLogFile("real-app", None, inProgress = false)
    writeFile(newAppComplete, None,
      SparkListenerApplicationStart(newAppComplete.getName(), Some("new-app-complete"), 1L, "test",
        None),
      SparkListenerApplicationEnd(5L)
    )

    val provider = new FsHistoryProvider(createTestConf())
    updateAndCheck(provider) { list =>
      list.size should be (1)
      list(0).name should be ("real-app")
    }
  }

  test("support history server ui admin acls") {
    def createAndCheck(conf: SparkConf, properties: (String, String)*)
      (checkFn: SecurityManager => Unit): Unit = {
      // Empty the testDir for each test.
      if (testDir.exists() && testDir.isDirectory) {
        testDir.listFiles().foreach { f => if (f.isFile) f.delete() }
      }

      var provider: FsHistoryProvider = null
      try {
        provider = new FsHistoryProvider(conf)
        val log = newLogFile("app1", Some("attempt1"), inProgress = false)
        writeFile(log, None,
          SparkListenerApplicationStart("app1", Some("app1"), System.currentTimeMillis(),
            "test", Some("attempt1")),
          SparkListenerEnvironmentUpdate(Map(
            "Spark Properties" -> properties.toSeq,
            "Hadoop Properties" -> Seq.empty,
            "JVM Information" -> Seq.empty,
            "System Properties" -> Seq.empty,
            "Metrics Properties" -> Seq.empty,
            "Classpath Entries" -> Seq.empty
          )),
          SparkListenerApplicationEnd(System.currentTimeMillis()))

        provider.checkForLogs()
        val appUi = provider.getAppUI("app1", Some("attempt1"))

        assert(appUi.nonEmpty)
        val securityManager = appUi.get.ui.securityManager
        checkFn(securityManager)
      } finally {
        if (provider != null) {
          provider.stop()
        }
      }
    }

    // Test both history ui admin acls and application acls are configured.
    val conf1 = createTestConf()
      .set(HISTORY_SERVER_UI_ACLS_ENABLE, true)
      .set(HISTORY_SERVER_UI_ADMIN_ACLS, Seq("user1", "user2"))
      .set(HISTORY_SERVER_UI_ADMIN_ACLS_GROUPS, Seq("group1"))
      .set(USER_GROUPS_MAPPING, classOf[TestGroupsMappingProvider].getName)

    createAndCheck(conf1, (ADMIN_ACLS.key, "user"), (ADMIN_ACLS_GROUPS.key, "group")) {
      securityManager =>
        // Test whether user has permission to access UI.
        securityManager.checkUIViewPermissions("user1") should be (true)
        securityManager.checkUIViewPermissions("user2") should be (true)
        securityManager.checkUIViewPermissions("user") should be (true)
        securityManager.checkUIViewPermissions("abc") should be (false)

        // Test whether user with admin group has permission to access UI.
        securityManager.checkUIViewPermissions("user3") should be (true)
        securityManager.checkUIViewPermissions("user4") should be (true)
        securityManager.checkUIViewPermissions("user5") should be (true)
        securityManager.checkUIViewPermissions("user6") should be (false)
    }

    // Test only history ui admin acls are configured.
    val conf2 = createTestConf()
      .set(HISTORY_SERVER_UI_ACLS_ENABLE, true)
      .set(HISTORY_SERVER_UI_ADMIN_ACLS, Seq("user1", "user2"))
      .set(HISTORY_SERVER_UI_ADMIN_ACLS_GROUPS, Seq("group1"))
      .set(USER_GROUPS_MAPPING, classOf[TestGroupsMappingProvider].getName)
    createAndCheck(conf2) { securityManager =>
      // Test whether user has permission to access UI.
      securityManager.checkUIViewPermissions("user1") should be (true)
      securityManager.checkUIViewPermissions("user2") should be (true)
      // Check the unknown "user" should return false
      securityManager.checkUIViewPermissions("user") should be (false)

      // Test whether user with admin group has permission to access UI.
      securityManager.checkUIViewPermissions("user3") should be (true)
      securityManager.checkUIViewPermissions("user4") should be (true)
      // Check the "user5" without mapping relation should return false
      securityManager.checkUIViewPermissions("user5") should be (false)
    }

    // Test neither history ui admin acls nor application acls are configured.
     val conf3 = createTestConf()
      .set(HISTORY_SERVER_UI_ACLS_ENABLE, true)
      .set(USER_GROUPS_MAPPING, classOf[TestGroupsMappingProvider].getName)
    createAndCheck(conf3) { securityManager =>
      // Test whether user has permission to access UI.
      securityManager.checkUIViewPermissions("user1") should be (false)
      securityManager.checkUIViewPermissions("user2") should be (false)
      securityManager.checkUIViewPermissions("user") should be (false)

      // Test whether user with admin group has permission to access UI.
      // Check should be failed since we don't have acl group settings.
      securityManager.checkUIViewPermissions("user3") should be (false)
      securityManager.checkUIViewPermissions("user4") should be (false)
      securityManager.checkUIViewPermissions("user5") should be (false)
    }
  }

  test("mismatched version discards old listing") {
    val conf = createTestConf()
    val oldProvider = new FsHistoryProvider(conf)

    val logFile1 = newLogFile("app1", None, inProgress = false)
    writeFile(logFile1, None,
      SparkListenerLogStart("2.3"),
      SparkListenerApplicationStart("test", Some("test"), 1L, "test", None),
      SparkListenerApplicationEnd(5L)
    )

    updateAndCheck(oldProvider) { list =>
      list.size should be (1)
    }
    assert(oldProvider.listing.count(classOf[ApplicationInfoWrapper]) === 1)

    // Manually overwrite the version in the listing db; this should cause the new provider to
    // discard all data because the versions don't match.
    val meta = new FsHistoryProviderMetadata(FsHistoryProvider.CURRENT_LISTING_VERSION + 1,
      AppStatusStore.CURRENT_VERSION, conf.get(LOCAL_STORE_DIR).get)
    oldProvider.listing.setMetadata(meta)
    oldProvider.stop()

    val mismatchedVersionProvider = new FsHistoryProvider(conf)
    assert(mismatchedVersionProvider.listing.count(classOf[ApplicationInfoWrapper]) === 0)
  }

  test("discard version 2 UI stores without the disk spill write time index") {
    withTempDir { storeDir =>
      val conf = createTestConf(inMemory = true).set(LOCAL_STORE_DIR, storeDir.getAbsolutePath)
      val appId = "app1"
      val apps = new File(storeDir, "apps")
      val oldProvider = new FsHistoryProvider(conf)
      try {
        writeFile(newLogFile(appId, None, inProgress = false), None,
          SparkListenerApplicationStart(appId, Some(appId), 1L, "test", None),
          SparkListenerApplicationEnd(5L))
        oldProvider.checkForLogs()
        val ui = oldProvider.getAppUI(appId, None).get.ui
        oldProvider.onUIDetached(appId, None, ui)
        assert(apps.list().exists(_.startsWith(appId)))

        // Only the UI store version differs. The log directory and listing version still match.
        val metadata = oldProvider.listing.getMetadata(classOf[FsHistoryProviderMetadata])
        oldProvider.listing.setMetadata(metadata.copy(uiVersion = 2L))
      } finally {
        oldProvider.stop()
      }

      val provider = new FsHistoryProvider(conf)
      try {
        assert(!apps.exists() || !apps.list().exists(_.startsWith(appId)))
        provider.checkForLogs()
        assert(provider.getAppUI(appId, None).isDefined)
      } finally {
        provider.stop()
      }
    }
  }

  test("invalidate cached UI") {
    val provider = new FsHistoryProvider(createTestConf())
    val appId = "new1"

    // Write an incomplete app log.
    val appLog = newLogFile(appId, None, inProgress = true)
    writeFile(appLog, None,
      SparkListenerApplicationStart(appId, Some(appId), 1L, "test", None)
      )
    provider.checkForLogs()

    // Load the app UI.
    val oldUI = provider.getAppUI(appId, None)
    assert(oldUI.isDefined)
    intercept[NoSuchElementException] {
      oldUI.get.ui.store.job(0)
    }

    // Add more info to the app log, and trigger the provider to update things.
    writeFile(appLog, None,
      SparkListenerApplicationStart(appId, Some(appId), 1L, "test", None),
      SparkListenerJobStart(0, 1L, Nil, null)
      )
    provider.checkForLogs()

    // Manually detach the old UI; ApplicationCache would do this automatically in a real SHS
    // when the app's UI was requested.
    provider.onUIDetached(appId, None, oldUI.get.ui)

    // Load the UI again and make sure we can get the new info added to the logs.
    val freshUI = provider.getAppUI(appId, None)
    assert(freshUI.isDefined)
    assert(freshUI != oldUI)
    freshUI.get.ui.store.job(0)
  }

  test("stale disk store is rebuilt after app completes when UI was evicted from cache") {
    // Test for the following race condition:
    //
    // 1. An in-progress app's UI is loaded -> disk store built from the .inprogress snapshot.
    // 2. ApplicationCache evicts the UI entry (LRU pressure) -> onUIDetached() is called with
    //    loadedUI.valid == true (app not yet complete) -> dm.release(delete=false) -> disk store
    //    is kept on disk, entry removed from activeUIs.
    // 3. App completes, checkForLogs() detects the completed log, mergeApplicationListing() calls
    //    invalidateUI() but finds nothing in activeUIs -> the stale disk store is never deleted.
    // 4. Next getAppUI() reopens the stale disk store from the .inprogress snapshot, missing
    //    events written after the snapshot (e.g. JobStart, ApplicationEnd).
    //
    // The fix: when mergeApplicationListing() processes a completed log and the UI is not in
    // activeUIs, proactively call dm.release(delete=true) to delete the stale disk store.
    withTempDir { storeDir =>
      val conf = createTestConf().set(LOCAL_STORE_DIR, storeDir.getAbsolutePath())
      val provider = new FsHistoryProvider(conf)
      val appId = "new1"

      // Step 1: Write an in-progress log containing only ApplicationStart (no job).
      val inProgressLog = newLogFile(appId, None, inProgress = true)
      writeFile(inProgressLog, None,
        SparkListenerApplicationStart(appId, Some(appId), 1L, "test", None)
      )
      provider.checkForLogs()

      // Step 2: Load the app UI; this builds the disk store from the in-progress snapshot.
      val firstUI = provider.getAppUI(appId, None)
      assert(firstUI.isDefined)
      // No job exists in the in-progress snapshot.
      intercept[NoSuchElementException] { firstUI.get.ui.store.job(0) }

      // Step 3: Simulate ApplicationCache LRU eviction BEFORE the app completes.
      // onUIDetached() is called with loadedUI.valid == true -> dm.release(delete=false):
      // the disk store is kept but the entry is removed from activeUIs.
      provider.onUIDetached(appId, None, firstUI.get.ui)

      // Key invariant: after LRU eviction, valid is still true because the app has not
      // completed yet. This is the heart of the bug: onUIDetached called
      // dm.release(delete=false) because valid==true at eviction time.
      assert(firstUI.get.valid)

      // Step 4: Complete the app. Write a new log file (without .inprogress suffix) that
      // contains ApplicationStart + JobStart + ApplicationEnd, and delete the old one.
      val completedLog = newLogFile(appId, None, inProgress = false)
      writeFile(completedLog, None,
        SparkListenerApplicationStart(appId, Some(appId), 1L, "test", None),
        SparkListenerJobStart(0, 1L, Nil, null),
        SparkListenerApplicationEnd(5L)
      )
      inProgressLog.delete()

      // Step 5: checkForLogs() detects the completed log.
      // With the fix, mergeApplicationListing() proactively deletes the stale disk store
      // because activeUIs is empty (the entry was already evicted in step 3).
      provider.checkForLogs()

      // Step 6: Load the UI again.
      // WITHOUT the fix: loadDiskStore() would find the old .ldb dir and reopen it ->
      //   stale snapshot -> no job data -> ui.store.job(0) throws NoSuchElementException.
      // WITH the fix: the old disk store was deleted in step 5 -> rebuilt from the completed
      //   log -> job data is present.
      val freshUI = provider.getAppUI(appId, None)
      assert(freshUI.isDefined)

      // The refreshed UI must contain job data from the completed log.
      freshUI.get.ui.store.job(0)

      // The attempt must be marked as completed in the listing.
      val appInfo = provider.getListing().toSeq
      assert(appInfo.size === 1)
      assert(appInfo.head.attempts.head.completed)

      provider.onUIDetached(appId, None, freshUI.get.ui)
    }
  }

  for {
    storeType <- Seq("in-memory", "disk", "hybrid")
    completeDuringReplay <- Seq(true, false)
  } {
    val step = if (completeDuringReplay) "replaying the log" else "creating the UI"
    test(s"SPARK-63163: app completes while its UI is loading ($storeType store, $step)") {
      withUILoadTestProvider(storeType) { (provider, storeDir) =>
        val log = writeInProgressLog("app1")
        provider.checkForLogs()

        def completeApp(): Unit = {
          completeLog("app1", log)
          provider.checkForLogs()
          assert(provider.getListing().next().attempts.head.completed)
        }

        val loadingUI = if (completeDuringReplay) {
          provider.afterReplay = () => completeApp()
          provider.getAppUI("app1", None).get
        } else {
          withUISetupHook {
            completeApp()
            // The load has opened the store, so it must not be deleted yet.
            if (storeType == "disk") {
              assert(appStoreExists(storeDir, "app1"))
            }
          } {
            provider.getAppUI("app1", None).get
          }
        }
        assert(!loadingUI.valid)
        provider.onUIDetached("app1", None, loadingUI.ui)
        assert(!appStoreExists(storeDir, "app1"))

        val reloadedUI = provider.getAppUI("app1", None).get
        assert(reloadedUI.valid)
        assert(showsCompletedApp(reloadedUI))
        provider.onUIDetached("app1", None, reloadedUI.ui)
        // The store built from the final log is kept.
        assert(appStoreExists(storeDir, "app1") === (storeType != "in-memory"))
      }
    }
  }

  test("SPARK-63163: ApplicationCache reloads a UI once if its app completes meanwhile") {
    withUILoadTestProvider("disk") { (provider, _) =>
      val log = writeInProgressLog("app1")
      provider.checkForLogs()
      provider.afterReplay = () => {
        completeLog("app1", log)
        provider.checkForLogs()
      }

      var loads = 0
      val cache = newTestCache(provider, () => loads += 1)

      (1 to 2).foreach { _ =>
        cache.withSparkUI("app1", None) { ui =>
          assert(ui.store.applicationInfo().attempts.head.completed)
        }
        assert(loads === 2)
      }
    }
  }

  Seq(true, false).foreach { fastParsing =>
    test("SPARK-63163: a UI stays valid if the log of its in-progress app grows while it is " +
        s"loading (fastInProgressParsing = $fastParsing)") {
      // Otherwise a UI that takes longer to load than the scan interval would never be served.
      withUILoadTestProvider("disk", _.set(FAST_IN_PROGRESS_PARSING, fastParsing)) {
        (provider, _) =>
          val log = writeInProgressLog("app1")
          provider.checkForLogs()
          provider.afterReplay = () => {
            writeInProgressLog("app1", SparkListenerJobStart(0, 1L, Nil, null))
            provider.checkForLogs()
          }
          val ui = provider.getAppUI("app1", None).get
          assert(ui.valid)

          completeLog("app1", log)
          provider.checkForLogs()
          assert(!ui.valid)
          provider.onUIDetached("app1", None, ui.ui)

          // The store of a UI that misses the new events is not used again.
          writeInProgressLog("app2")
          provider.checkForLogs()
          provider.afterReplay = () => {
            writeInProgressLog("app2", SparkListenerJobStart(0, 1L, Nil, null))
            provider.checkForLogs()
          }
          val ui2 = provider.getAppUI("app2", None).get
          assert(ui2.valid)
          provider.onUIDetached("app2", None, ui2.ui)
          provider.getAppUI("app2", None).get.ui.store.job(0)
      }
    }
  }

  test("SPARK-63163: a UI stays valid if the log of its completed app is parsed again") {
    // Without fast parsing, an app is completed once its in-progress log has the end event.
    withUILoadTestProvider("disk", _.set(FAST_IN_PROGRESS_PARSING, false)) { (provider, _) =>
      writeInProgressLog("app1", SparkListenerApplicationEnd(5L))
      provider.checkForLogs()
      assert(provider.getListing().next().attempts.head.completed)
      provider.afterReplay = () => {
        writeInProgressLog(
          "app1", SparkListenerApplicationEnd(5L), SparkListenerJobStart(0, 1L, Nil, null))
        provider.checkForLogs()
      }
      assert(provider.getAppUI("app1", None).get.valid)
    }
  }

  Seq(true, false).foreach { fastParsing =>
    test("SPARK-63163: the log of an in-progress app grows after its UI is detached " +
        s"(fastInProgressParsing = $fastParsing)") {
      withUILoadTestProvider("disk", _.set(FAST_IN_PROGRESS_PARSING, fastParsing)) {
        (provider, storeDir) =>
          writeInProgressLog("app1")
          provider.checkForLogs()
          val oldUI = provider.getAppUI("app1", None).get
          provider.onUIDetached("app1", None, oldUI.ui)
          assert(appStoreExists(storeDir, "app1"))

          writeInProgressLog("app1", SparkListenerJobStart(0, 1L, Nil, null))
          provider.checkForLogs()
          provider.getAppUI("app1", None).get.ui.store.job(0)
      }
    }
  }

  test("SPARK-63163: app completes while a load of its UI that fails is in progress") {
    withUILoadTestProvider("disk") { (provider, storeDir) =>
      val log = writeInProgressLog("app1")
      provider.checkForLogs()
      withUISetupHook {
        completeLog("app1", log)
        provider.checkForLogs()
        throw new IllegalStateException("setup failed")
      } {
        intercept[IllegalStateException](provider.getAppUI("app1", None))
      }
      assert(!appStoreExists(storeDir, "app1"))

      val ui = provider.getAppUI("app1", None).get
      assert(ui.valid)
      assert(showsCompletedApp(ui))
    }
  }

  test("SPARK-63163: event log is deleted while the UI is loading") {
    withUILoadTestProvider("disk") { (provider, storeDir) =>
      val log = writeInProgressLog("app1")
      provider.checkForLogs()
      provider.afterReplay = () => {
        assert(log.delete())
        provider.clock.advance(1)
        provider.checkForLogs()
        assert(provider.getListing().isEmpty)
      }
      // The UI is still served, but its store is not kept.
      val ui = provider.getAppUI("app1", None).get
      assert(ui.valid)
      provider.onUIDetached("app1", None, ui.ui)
      assert(!appStoreExists(storeDir, "app1"))
      assert(provider.getAppUI("app1", None).isEmpty)
    }
  }

  test("SPARK-63163: final log is listed after the in-progress log is removed during a load") {
    withUILoadTestProvider("disk") { (provider, _) =>
      val log = writeInProgressLog("app1")
      provider.checkForLogs()
      provider.afterReplay = () => {
        // The app is not listed in between, as if the merge of the final log were still pending.
        assert(log.delete())
        provider.clock.advance(1)
        provider.checkForLogs()
        assert(provider.getListing().isEmpty)
        writeCompletedLog("app1")
        provider.checkForLogs()
      }
      val ui = provider.getAppUI("app1", None).get
      assert(!ui.valid)
      provider.onUIDetached("app1", None, ui.ui)
      assert(showsCompletedApp(provider.getAppUI("app1", None).get))
    }
  }

  test("SPARK-63163: app completes between nested requests of its UI") {
    withUILoadTestProvider("disk") { (provider, _) =>
      val log = writeInProgressLog("app1")
      provider.checkForLogs()
      val cache = newTestCache(provider)
      cache.withSparkUI("app1", None) { _ => }
      val loadedUI = cache.get("app1").loadedUI

      val scanThread = new Thread(() => provider.checkForLogs(), "test-scan")
      @volatile var nestedRequestDone = false
      val requestThread = new Thread(() => {
        cache.withSparkUI("app1", None) { _ =>
          completeLog("app1", log)
          scanThread.start()
          eventually(timeout(30.seconds), interval(10.milliseconds)) {
            assert(loadedUI.lock.hasQueuedThread(scanThread))
          }
          cache.withSparkUI("app1", None) { _ => nestedRequestDone = true }
        }
      }, "test-request")
      Seq(scanThread, requestThread).foreach(_.setDaemon(true))
      requestThread.start()
      requestThread.join(30000)
      assert(nestedRequestDone)
      scanThread.join(30000)
      assert(!scanThread.isAlive)

      cache.withSparkUI("app1", None) { ui =>
        assert(ui.store.applicationInfo().attempts.head.completed)
      }
    }
  }

  test("SPARK-63163: only loads that started before a rolling log is final are invalidated") {
    withUILoadTestProvider("disk") { (provider, storeDir) =>
      val conf = createTestConf()
      val hadoopConf = SparkHadoopUtil.newConfiguration(conf)
      val writers = Seq("app1", "app2").map { appId =>
        val writer = new RollingEventLogFilesWriter(appId, None, testDir.toURI, conf, hadoopConf)
        writer.start()
        writeEventsToRollingWriter(writer,
          Seq(SparkListenerApplicationStart(appId, Some(appId), 1L, "test", None)),
          rollFile = false)
        writer
      }
      provider.checkForLogs()

      def complete(writer: RollingEventLogFilesWriter): Unit = {
        writeEventsToRollingWriter(writer, Seq(SparkListenerApplicationEnd(5L)), rollFile = false)
        writer.stop()
      }

      // The load reads the log of an in-progress app.
      provider.afterReplay = () => {
        complete(writers.head)
        provider.checkForLogs()
      }
      val ui1 = provider.getAppUI("app1", None).get
      assert(!ui1.valid)

      // The load reads the final log before the app is listed as completed.
      complete(writers.last)
      provider.afterReplay = () => {
        provider.checkForLogs()
        assert(provider.getListing().forall(_.attempts.head.completed))
      }
      val ui2 = provider.getAppUI("app2", None).get
      assert(ui2.valid)
      assert(showsCompletedApp(ui2))
      provider.onUIDetached("app2", None, ui2.ui)
      assert(appStoreExists(storeDir, "app2"))
    }
  }

  test("SPARK-63163: second attempt completes while its UI is loading") {
    withUILoadTestProvider("disk") { (provider, _) =>
      def write(attempt: Int, inProgress: Boolean, events: SparkListenerEvent*): File = {
        val log = newLogFile("app1", Some(attempt.toString), inProgress)
        writeFile(log, None, SparkListenerApplicationStart(
          "app1", Some("app1"), attempt, "test", Some(attempt.toString)) +: events: _*)
        log
      }
      write(1, inProgress = false, SparkListenerApplicationEnd(1L))
      val log = write(2, inProgress = true)
      provider.checkForLogs()
      provider.afterReplay = () => {
        write(2, inProgress = false, SparkListenerApplicationEnd(5L))
        assert(log.delete())
        provider.checkForLogs()
      }
      assert(!provider.getAppUI("app1", Some("2")).get.valid)
    }
  }

  test("SPARK-63163: final log without an end event is listed while the UI is loading") {
    withUILoadTestProvider("disk") { (provider, _) =>
      val log = writeInProgressLog("app1")
      provider.checkForLogs()
      provider.afterReplay = () => {
        writeFile(newLogFile("app1", None, inProgress = false), None,
          SparkListenerApplicationStart("app1", Some("app1"), 1L, "test", None),
          SparkListenerJobStart(0, 1L, Nil, null))
        assert(log.delete())
        provider.checkForLogs()
      }
      val ui = provider.getAppUI("app1", None).get
      assert(!ui.valid)
      provider.onUIDetached("app1", None, ui.ui)
      provider.getAppUI("app1", None).get.ui.store.job(0)
    }
  }

  test("SPARK-63163: on-demand loading does not invalidate its own load") {
    withUILoadTestProvider("disk", _.set(EVENT_LOG_SINGLE_ON_DEMAND_LOAD_ENABLED, true)) {
      (provider, _) =>
        writeCompletedLog("app1")
        writeInProgressLog("app2")
        Seq("app1", "app2").foreach { appId =>
          assert(provider.getApplicationInfo(appId).isEmpty)
          assert(provider.getAppUI(appId, None).get.valid)
          assert(provider.getApplicationInfo(appId).isDefined)
        }
    }
  }

  test("SPARK-63163: on-demand loading does not open an outdated app store") {
    withUILoadTestProvider("disk", _.set(EVENT_LOG_SINGLE_ON_DEMAND_LOAD_ENABLED, true)) {
      (provider, storeDir) =>
        val log = writeInProgressLog("app1")
        provider.checkForLogs()
        provider.onUIDetached("app1", None, provider.getAppUI("app1", None).get.ui)
        assert(appStoreExists(storeDir, "app1"))
        // The app is not listed any more, but its store is still there.
        provider.listing.delete(classOf[ApplicationInfoWrapper], "app1")
        completeLog("app1", log)

        val ui = provider.getAppUI("app1", None).get
        assert(ui.valid)
        assert(showsCompletedApp(ui))
    }
  }

  test("SPARK-63163: hybrid store of an invalidated load is not written to disk") {
    withUILoadTestProvider("hybrid") { (provider, _) =>
      val log = writeInProgressLog("app1")
      provider.checkForLogs()
      provider.afterReplay = () => {
        completeLog("app1", log)
        provider.checkForLogs()
      }
      val ui = provider.getAppUI("app1", None).get
      assert(!ui.valid)
      // This waits for the switch to the disk store, if it was started.
      provider.onUIDetached("app1", None, ui.ui)
      assert(ui.ui.store.store.asInstanceOf[HybridStore].getStore().isInstanceOf[InMemoryStore])
    }
  }

  test("SPARK-63163: UI is loaded right before the listing of its completed app is updated") {
    withUILoadTestProvider("disk") { (provider, _) =>
      // Keep the in-progress log, as the load still uses it.
      writeInProgressLog("app1")
      provider.checkForLogs()
      writeCompletedLog("app1")

      val scanThread = new Thread(() => provider.checkForLogs(), "test-scan")
      scanThread.setDaemon(true)
      // Updating the listing needs this lock.
      val ui = provider.listing.synchronized {
        scanThread.start()
        eventually(timeout(30.seconds), interval(10.milliseconds)) {
          assert(scanThread.getState === Thread.State.BLOCKED)
          assert(scanThread.getStackTrace.exists(_.getMethodName.contains("addListing")))
        }
        provider.getAppUI("app1", None).get
      }
      scanThread.join(30000)
      assert(!scanThread.isAlive)
      assert(!ui.valid)
    }
  }

  test("SPARK-63163: app completes while its UI is being detached") {
    withUILoadTestProvider("disk") { (provider, storeDir) =>
      val log = writeInProgressLog("app1")
      provider.checkForLogs()
      val ui = provider.getAppUI("app1", None).get

      val detachThread =
        new Thread(() => provider.onUIDetached("app1", None, ui.ui), "test-detach")
      val scanThread = new Thread(() => provider.checkForLogs(), "test-scan")
      Seq(detachThread, scanThread).foreach(_.setDaemon(true))
      // A request that is still using the UI.
      ui.lock.readLock().lock()
      try {
        detachThread.start()
        eventually(timeout(30.seconds), interval(10.milliseconds)) {
          assert(ui.lock.hasQueuedThread(detachThread))
        }
        completeLog("app1", log)
        scanThread.start()
        eventually(timeout(30.seconds), interval(10.milliseconds)) {
          assert(!scanThread.isAlive || ui.lock.hasQueuedThread(scanThread))
        }
        assert(appStoreExists(storeDir, "app1"))
      } finally {
        ui.lock.readLock().unlock()
      }
      Seq(detachThread, scanThread).foreach { thread =>
        thread.join(30000)
        assert(!thread.isAlive)
      }
      assert(!ui.valid)
      assert(!appStoreExists(storeDir, "app1"))
      assert(showsCompletedApp(provider.getAppUI("app1", None).get))
    }
  }

  Seq("disk", "hybrid").foreach { storeType =>
    test(s"SPARK-63163: outdated app store does not survive a restart ($storeType store)") {
      withTempDir { storeDir =>
        val conf = createTestConf(useHybridStore = storeType == "hybrid")
          .set(LOCAL_STORE_DIR, storeDir.getAbsolutePath)
        val log = writeInProgressLog("app1")
        val provider = new FsHistoryProvider(conf)
        try {
          provider.checkForLogs()
          val ui = provider.getAppUI("app1", None).get
          completeLog("app1", log)
          provider.checkForLogs()
          assert(!ui.valid)
        } finally {
          // The invalidated UI is not detached before the History Server stops.
          provider.stop()
        }

        val restarted = new FsHistoryProvider(conf)
        try {
          restarted.checkForLogs()
          assert(showsCompletedApp(restarted.getAppUI("app1", None).get))
        } finally {
          restarted.stop()
        }
      }
    }
  }

  test("SPARK-62718: release the app store when creating the app UI fails") {
    withTempDir { storeDir =>
      // An invalid value that is read only when the UI of an incomplete app is created, after its
      // app store is loaded. The disk usage limit makes a new app store evict the unused ones.
      val conf = createTestConf()
        .set(LOCAL_STORE_DIR, storeDir.getAbsolutePath())
        .set(MAX_LOCAL_DISK_USAGE, 1L)
        .set(APPLY_CUSTOM_EXECUTOR_LOG_URL_TO_INCOMPLETE_APP.key, "yes")
      val provider = new FsHistoryProvider(conf)
      try {
        writeFile(newLogFile("app1", None, inProgress = true), None,
          SparkListenerApplicationStart("app1", Some("app1"), 1L, "test", None))
        writeFile(newLogFile("app2", None, inProgress = false), None,
          SparkListenerApplicationStart("app2", Some("app2"), 1L, "test", None),
          SparkListenerApplicationEnd(5L))
        provider.checkForLogs()

        // Every load fails with the error of creating the UI, not with an error caused by the app
        // store that the previous load left open.
        (1 to 2).foreach { _ =>
          checkError(
            exception = intercept[SparkIllegalArgumentException] {
              provider.getAppUI("app1", None)
            },
            condition = "INVALID_CONF_VALUE.TYPE_MISMATCH",
            parameters = Map(
              "confName" -> APPLY_CUSTOM_EXECUTOR_LOG_URL_TO_INCOMPLETE_APP.key,
              "confValue" -> "yes",
              "confType" -> "boolean"))
        }

        // The failed loads keep the app store of app1 on disk.
        assert(new File(storeDir, "apps").list().exists(_.startsWith("app1")))

        // The app store of app1 is not in use anymore, so the app store of app2 evicts it.
        assert(provider.getAppUI("app2", None).isDefined)
        assert(!new File(storeDir, "apps").list().exists(_.startsWith("app1")))
      } finally {
        provider.stop()
      }
    }
  }

  test("clean up stale app information") {
    withTempDir { storeDir =>
      val conf = createTestConf().set(LOCAL_STORE_DIR, storeDir.getAbsolutePath())
      val clock = new ManualClock()
      val provider = spy[FsHistoryProvider](new FsHistoryProvider(conf, clock))
      val appId = "new1"

      // Write logs for two app attempts.
      clock.advance(1)
      val attempt1 = newLogFile(appId, Some("1"), inProgress = false)
      writeFile(attempt1, None,
        SparkListenerApplicationStart(appId, Some(appId), 1L, "test", Some("1")),
        SparkListenerJobStart(0, 1L, Nil, null),
        SparkListenerApplicationEnd(5L)
      )
      val attempt2 = newLogFile(appId, Some("2"), inProgress = false)
      writeFile(attempt2, None,
        SparkListenerApplicationStart(appId, Some(appId), 1L, "test", Some("2")),
        SparkListenerJobStart(0, 1L, Nil, null),
        SparkListenerApplicationEnd(5L)
      )
      updateAndCheck(provider) { list =>
        assert(list.size === 1)
        assert(list(0).id === appId)
        assert(list(0).attempts.size === 2)
      }

      // Load the app's UI.
      val ui = provider.getAppUI(appId, Some("1"))
      assert(ui.isDefined)

      // Delete the underlying log file for attempt 1 and rescan. The UI should go away, but since
      // attempt 2 still exists, listing data should be there.
      clock.advance(1)
      attempt1.delete()
      updateAndCheck(provider) { list =>
        assert(list.size === 1)
        assert(list(0).id === appId)
        assert(list(0).attempts.size === 1)
      }
      assert(!ui.get.valid)
      assert(provider.getAppUI(appId, None) === None)

      // Delete the second attempt's log file. Now everything should go away.
      clock.advance(1)
      attempt2.delete()
      updateAndCheck(provider) { list =>
        assert(list.isEmpty)
      }
    }
  }

  test("SPARK-21571: clean up removes invalid history files") {
    val clock = new ManualClock()
    val conf = createTestConf().set(MAX_LOG_AGE_S.key, s"2d")
    val provider = new FsHistoryProvider(conf, clock)

    // Create 0-byte size inprogress and complete files
    var logCount = 0
    var validLogCount = 0

    val emptyInProgress = newLogFile("emptyInprogressLogFile", None, inProgress = true)
    emptyInProgress.createNewFile()
    emptyInProgress.setLastModified(clock.getTimeMillis())
    logCount += 1

    val slowApp = newLogFile("slowApp", None, inProgress = true)
    slowApp.createNewFile()
    slowApp.setLastModified(clock.getTimeMillis())
    logCount += 1

    val emptyFinished = newLogFile("emptyFinishedLogFile", None, inProgress = false)
    emptyFinished.createNewFile()
    emptyFinished.setLastModified(clock.getTimeMillis())
    logCount += 1

    // Create an incomplete log file, has an end record but no start record.
    val corrupt = newLogFile("nonEmptyCorruptLogFile", None, inProgress = false)
    writeFile(corrupt, None, SparkListenerApplicationEnd(0))
    corrupt.setLastModified(clock.getTimeMillis())
    logCount += 1

    provider.checkForLogs()
    provider.cleanLogs()
    assert(new File(testDir.toURI).listFiles().length === logCount)

    // Move the clock forward 1 day and scan the files again. They should still be there.
    clock.advance(TimeUnit.DAYS.toMillis(1))
    provider.checkForLogs()
    provider.cleanLogs()
    assert(new File(testDir.toURI).listFiles().length === logCount)

    // Update the slow app to contain valid info. Code should detect the change and not clean
    // it up.
    writeFile(slowApp, None,
      SparkListenerApplicationStart(slowApp.getName(), Some(slowApp.getName()), 1L, "test", None))
    slowApp.setLastModified(clock.getTimeMillis())
    validLogCount += 1

    // Move the clock forward another 2 days and scan the files again. This time the cleaner should
    // pick up the invalid files and get rid of them.
    clock.advance(TimeUnit.DAYS.toMillis(2))
    provider.checkForLogs()
    provider.cleanLogs()
    assert(new File(testDir.toURI).listFiles().length === validLogCount)
  }

  test("always find end event for finished apps") {
    // Create a log file where the end event is before the configure chunk to be reparsed at
    // the end of the file. The correct listing should still be generated.
    val log = newLogFile("end-event-test", None, inProgress = false)
    writeFile(log, None,
      Seq(
        SparkListenerApplicationStart("end-event-test", Some("end-event-test"), 1L, "test", None),
        SparkListenerEnvironmentUpdate(Map(
          "Spark Properties" -> Seq.empty,
          "Hadoop Properties" -> Seq.empty,
          "JVM Information" -> Seq.empty,
          "System Properties" -> Seq.empty,
          "Metrics Properties" -> Seq.empty,
          "Classpath Entries" -> Seq.empty
        )),
        SparkListenerApplicationEnd(5L)
      ) ++ (1 to 1000).map { i => SparkListenerJobStart(i, i, Nil) }: _*)

    val conf = createTestConf().set(END_EVENT_REPARSE_CHUNK_SIZE.key, s"1k")
    val provider = new FsHistoryProvider(conf)
    updateAndCheck(provider) { list =>
      assert(list.size === 1)
      assert(list(0).attempts.size === 1)
      assert(list(0).attempts(0).completed)
    }
  }

  test("end event reparse when the skip offset lands inside a multi-byte character") {
    val log = newLogFile("end-event-utf8", None, inProgress = false)
    val bytes = writeRawLog(log, endEventTestLines("end-event-utf8",
      jobStartLine(1, 0x4e2d.toChar.toString * 200)))
    // The job description is written as raw UTF-8. Target the third byte of a 3-byte character,
    // so that the line boundary scan, which starts one byte before the target, starts on a
    // continuation byte.
    val leadByte = bytes.indexWhere(b => (b & 0xF0) == 0xE0)
    assert(leadByte > 0)
    val conf = createTestConf().set(END_EVENT_REPARSE_CHUNK_SIZE, (bytes.length - leadByte - 2L))
    updateAndCheck(new FsHistoryProvider(conf)) { list =>
      assert(list.size === 1)
      assert(list(0).attempts.head.completed)
    }
  }

  test("end event reparse keeps a line that starts exactly at the skip offset") {
    val log = newLogFile("end-event-boundary", None, inProgress = false)
    // The whole-log fallback reparse fails on this malformed line, so the application can only
    // be listed as completed if the tail reparse finds the end event.
    val malformed = "{\"Event\":\"SparkListenerApplicationEnd\",\"Timestamp\":"
    val lines = endEventTestLines("end-event-boundary", malformed)
    writeRawLog(log, lines)
    // The application end event is the last line: skip exactly to its first byte.
    val conf = createTestConf()
      .set(END_EVENT_REPARSE_CHUNK_SIZE, lineBytes(lines.last).toLong)
    updateAndCheck(new FsHistoryProvider(conf)) { list =>
      assert(list.size === 1)
      assert(list(0).attempts.head.completed)
    }
  }

  test("end event reparse stops at the end of a stream shorter than the skip target") {
    val log = newLogFile("end-event-short", None, inProgress = false, Some(CompressionCodec.LZ4))
    val codec = CompressionCodec.createCodec(new SparkConf(), CompressionCodec.LZ4)
    val bytes = writeRawLog(log, Seq(JsonProtocol.sparkEventToJsonString(
      SparkListenerApplicationStart("a", Some("b"), 1L, "c", None))), Some(codec))
    // The lz4 framing makes this tiny log larger than its content, so with a 1-byte chunk the
    // skip target is past the end of the decompressed stream: skip() returns 0 there.
    assert(log.length() - 2 > bytes.length)
    val provider = new FsHistoryProvider(
      createTestConf().set(END_EVENT_REPARSE_CHUNK_SIZE, 1L))
    // Run the scan in a separate thread so that a skip loop that never ends fails the test.
    val scan = new Thread(() => provider.checkForLogs())
    scan.setDaemon(true)
    scan.start()
    scan.join(TimeUnit.MINUTES.toMillis(1))
    assert(!scan.isAlive, "the scan did not finish")
    assert(provider.getListing().toSeq.map(_.id) === Seq("b"))
  }

  Seq(None, Some(CompressionCodec.LZ4)).foreach { codecName =>
    test("end event reparse applies the line length limit and reports relative line numbers " +
        s"(codec = ${codecName.getOrElse("none")})") {
      val log = newLogFile("end-event-limit", None, inProgress = false, codecName)
      val tail = Seq(jobStartLine(2, "x" * 2048), jobStartLine(3, "y"))
      val lines = endEventTestLines("end-event-limit", tail: _*)
      val codec = codecName.map(CompressionCodec.createCodec(new SparkConf(), _))
      writeRawLog(log, lines, codec)
      // The skip runs on the uncompressed stream while the chunk size is subtracted from the
      // file length. Skip into the middle of the first line: replay then starts at the second
      // line, and the over-long line is at relative line `lines.indexOf(tail.head)`.
      val target = 5L
      val conf = createTestConf()
        .set(END_EVENT_REPARSE_CHUNK_SIZE, log.length() - target)
        .set(EVENT_LOG_MAX_LINE_LENGTH.key, "1k")
      val appender = new LogAppender("end event reparse")
      withLogAppender(appender) {
        updateAndCheck(new FsHistoryProvider(conf)) { list =>
          assert(list.size === 1)
          assert(list(0).attempts.head.completed)
        }
      }
      val offset = lineBytes(lines.head)
      val messages = appender.loggingEvents.map(_.getMessage.getFormattedMessage)
      assert(messages.exists(m => m.contains("Skipped event log lines longer than 1024 bytes") &&
        m.contains(s"${log.getName}; first skipped line: ${lines.indexOf(tail.head)} " +
          s"(lines counted from uncompressed byte offset $offset)")), messages)
    }
  }

  test("end event reparse reports JSON errors with the skip offset") {
    val log = newLogFile("end-event-malformed", None, inProgress = false)
    val malformed = "{\"Event\":\"SparkListenerApplicationEnd\",\"Timestamp\":"
    val tail = Seq(jobStartLine(2, "x"), malformed, jobStartLine(3, "y"))
    val lines = endEventTestLines("end-event-malformed", tail: _*)
    val bytes = writeRawLog(log, lines)
    val offset = lines.takeWhile(_ != tail.head).map(lineBytes).sum
    val conf = createTestConf().set(END_EVENT_REPARSE_CHUNK_SIZE, bytes.length - offset + 10L)
    val appender = new LogAppender("end event reparse")
    withLogAppender(appender) {
      // A completed log fails on a malformed line that is not the last one, so the application
      // is not listed.
      updateAndCheck(new FsHistoryProvider(conf)) { list =>
        assert(list.isEmpty)
      }
    }
    val messages = appender.loggingEvents.map(_.getMessage.getFormattedMessage)
    assert(messages.exists(_.contains(s"${log.getName} at line 2 " +
      s"(lines counted from uncompressed byte offset $offset)")), messages)
    assert(!messages.exists(_.contains(s"${log.getName} (lines")), messages)
  }

  test("skipToLineStart aligns to the first line starting at or after the target") {
    def alignStream(in: InputStream, target: Long): (String, Long) = {
      val (rest, offset) = FsHistoryProvider.skipToLineStart(in, target)
      (new String(rest.readAllBytes(), StandardCharsets.UTF_8), offset)
    }
    def align(data: String, target: Long): (String, Long) = {
      alignStream(new ByteArrayInputStream(data.getBytes(StandardCharsets.UTF_8)), target)
    }
    // Inside a line, at its '\n', and exactly at the start of the next line.
    assert(align("abc\ndef\n", 1) === (("def\n", 4L)))
    assert(align("abc\ndef\n", 3) === (("def\n", 4L)))
    assert(align("abc\ndef\n", 4) === (("def\n", 4L)))
    assert(align("abc\ndef\n", 5) === (("", 8L)))
    // CRLF line endings, and a target at the '\r'.
    assert(align("ab\r\ncd", 2) === (("cd", 4L)))
    assert(align("ab\r\ncd", 4) === (("cd", 4L)))
    // No line starts at or after the target, or the target is beyond the end of the stream.
    assert(align("abc", 1) === (("", 3L)))
    assert(align("abc\n", 10) === (("", 4L)))
    // Targets on each byte of a 3-byte character, and on the '\n' after it.
    val cjk = "a" + 0x4e2d.toChar + "\nb"
    (1 to 5).foreach { target =>
      assert(align(cjk, target) === (("b", 5L)), s"target = $target")
    }
    // A non-positive target leaves the stream unchanged.
    assert(align("abc\ndef", 0) === (("abc\ndef", 0L)))
    assert(align("abc\ndef", -1) === (("abc\ndef", 0L)))
    // A partial line longer than the read buffer.
    val long = "x" * 20000 + "\nnext"
    assert(align(long, 1) === (("next", 20001L)))
    // More than a read buffer of varied content after the boundary, so the rest of the
    // stream must follow the put-back bytes in order.
    val longTail = (1 to 3000).mkString(",")
    assert(longTail.length > 8192)
    assert(align("abc\n" + longTail, 1) === ((longTail, 4L)))
    // A stream whose skip() never advances, e.g. at the end of a decompressed stream.
    def noSkip(data: String): InputStream = {
      new FilterInputStream(new ByteArrayInputStream(data.getBytes(StandardCharsets.UTF_8))) {
        override def skip(n: Long): Long = 0L
      }
    }
    assert(alignStream(noSkip("abc\ndef"), 2) === (("def", 4L)))
    assert(alignStream(noSkip("abc\n"), 100) === (("", 4L)))
  }

  test("parse event logs with optimizations off") {
    val conf = createTestConf()
      .set(END_EVENT_REPARSE_CHUNK_SIZE, 0L)
      .set(FAST_IN_PROGRESS_PARSING, false)
    val provider = new FsHistoryProvider(conf)

    val complete = newLogFile("complete", None, inProgress = false)
    writeFile(complete, None,
      SparkListenerApplicationStart("complete", Some("complete"), 1L, "test", None),
      SparkListenerApplicationEnd(5L)
      )

    val incomplete = newLogFile("incomplete", None, inProgress = true)
    writeFile(incomplete, None,
      SparkListenerApplicationStart("incomplete", Some("incomplete"), 1L, "test", None)
      )

    updateAndCheck(provider) { list =>
      list.size should be (2)
      list.count(_.attempts.head.completed) should be (1)
    }
  }

  test("SPARK-24948: ignore files we don't have read permission on") {
    val clock = new ManualClock(1533132471)
    val provider = new FsHistoryProvider(createTestConf(), clock)
    val accessDenied = newLogFile("accessDenied", None, inProgress = false)
    writeFile(accessDenied, None,
      SparkListenerApplicationStart("accessDenied", Some("accessDenied"), 1L, "test", None))
    val accessGranted = newLogFile("accessGranted", None, inProgress = false)
    writeFile(accessGranted, None,
      SparkListenerApplicationStart("accessGranted", Some("accessGranted"), 1L, "test", None),
      SparkListenerApplicationEnd(5L))
    var isReadable = false
    val mockedFs = spy[FileSystem](provider.fs)
    doThrow(new AccessControlException("Cannot read accessDenied file")).when(mockedFs).open(
      argThat((path: Path) => path.getName.toLowerCase(Locale.ROOT) == "accessdenied" &&
        !isReadable))
    val mockedProvider = spy[FsHistoryProvider](provider)
    when(mockedProvider.fs).thenReturn(mockedFs)
    when(mockedProvider.logDirFs).thenReturn(provider.logDirFs.map {
      case (dir, _) => dir -> mockedFs
    })
    updateAndCheck(mockedProvider) { list =>
      list.size should be(1)
    }
    // Doing 2 times in order to check the inaccessibleList filter too
    updateAndCheck(mockedProvider) { list =>
      list.size should be(1)
    }
    val accessDeniedPath = new Path(accessDenied.getPath)
    assert(!mockedProvider.isAccessible(accessDeniedPath))
    clock.advance(24 * 60 * 60 * 1000 + 1) // add a bit more than 1d
    isReadable = true
    mockedProvider.cleanLogs()
    updateAndCheck(mockedProvider) { list =>
      assert(mockedProvider.isAccessible(accessDeniedPath))
      assert(list.exists(_.name == "accessDenied"))
      assert(list.exists(_.name == "accessGranted"))
      list.size should be(2)
    }
  }

  test("check in-progress event logs absolute length") {
    val path = new Path("testapp.inprogress")
    val provider = new FsHistoryProvider(createTestConf())
    val mockedProvider = spy[FsHistoryProvider](provider)
    val mockedFs = mock(classOf[FileSystem])
    val in = mock(classOf[FSDataInputStream])
    val dfsIn = mock(classOf[DFSInputStream])
    when(mockedProvider.fs).thenReturn(mockedFs)
    when(mockedFs.open(path)).thenReturn(in)
    when(in.getWrappedStream).thenReturn(dfsIn)
    when(dfsIn.getFileLength).thenReturn(200)

    // FileStatus.getLen is more than logInfo fileSize
    var fileStatus = new FileStatus(200, false, 0, 0, 0, path)
    when(mockedFs.getFileStatus(path)).thenReturn(fileStatus)
    var logInfo = new LogInfo(path.toString, 0, LogType.EventLogs, Some("appId"),
      Some("attemptId"), 100, None, None, false)
    var reader = EventLogFileReader(mockedFs, path)
    assert(reader.isDefined)
    assert(mockedProvider.shouldReloadLog(logInfo, reader.get))

    fileStatus = new FileStatus()
    fileStatus.setPath(path)
    when(mockedFs.getFileStatus(path)).thenReturn(fileStatus)
    // DFSInputStream.getFileLength is more than logInfo fileSize
    logInfo = new LogInfo(path.toString, 0, LogType.EventLogs, Some("appId"),
      Some("attemptId"), 100, None, None, false)
    reader = EventLogFileReader(mockedFs, path)
    assert(reader.isDefined)
    assert(mockedProvider.shouldReloadLog(logInfo, reader.get))

    // DFSInputStream.getFileLength is equal to logInfo fileSize
    logInfo = new LogInfo(path.toString, 0, LogType.EventLogs, Some("appId"),
      Some("attemptId"), 200, None, None, false)
    reader = EventLogFileReader(mockedFs, path)
    assert(reader.isDefined)
    assert(!mockedProvider.shouldReloadLog(logInfo, reader.get))

    // in.getWrappedStream returns other than DFSInputStream
    val bin = mock(classOf[BufferedInputStream])
    when(in.getWrappedStream).thenReturn(bin)
    reader = EventLogFileReader(mockedFs, path)
    assert(reader.isDefined)
    assert(!mockedProvider.shouldReloadLog(logInfo, reader.get))

    // fs.open throws exception
    when(mockedFs.open(path)).thenThrow(new IOException("Throwing intentionally"))
    reader = EventLogFileReader(mockedFs, path)
    assert(reader.isDefined)
    assert(!mockedProvider.shouldReloadLog(logInfo, reader.get))
  }

  test("log cleaner with the maximum number of log files") {
    val clock = new ManualClock(0)
    (5 to 0 by -1).foreach { num =>
      val log1_1 = newLogFile("app1", Some("attempt1"), inProgress = false)
      writeFile(log1_1, None,
        SparkListenerApplicationStart("app1", Some("app1"), 1L, "test", Some("attempt1")),
        SparkListenerApplicationEnd(2L)
      )
      log1_1.setLastModified(2L)

      val log2_1 = newLogFile("app2", Some("attempt1"), inProgress = false)
      writeFile(log2_1, None,
        SparkListenerApplicationStart("app2", Some("app2"), 3L, "test", Some("attempt1")),
        SparkListenerApplicationEnd(4L)
      )
      log2_1.setLastModified(4L)

      val log3_1 = newLogFile("app3", Some("attempt1"), inProgress = false)
      writeFile(log3_1, None,
        SparkListenerApplicationStart("app3", Some("app3"), 5L, "test", Some("attempt1")),
        SparkListenerApplicationEnd(6L)
      )
      log3_1.setLastModified(6L)

      val log1_2_incomplete = newLogFile("app1", Some("attempt2"), inProgress = false)
      writeFile(log1_2_incomplete, None,
        SparkListenerApplicationStart("app1", Some("app1"), 7L, "test", Some("attempt2"))
      )
      log1_2_incomplete.setLastModified(8L)

      val log3_2 = newLogFile("app3", Some("attempt2"), inProgress = false)
      writeFile(log3_2, None,
        SparkListenerApplicationStart("app3", Some("app3"), 9L, "test", Some("attempt2")),
        SparkListenerApplicationEnd(10L)
      )
      log3_2.setLastModified(10L)

      val provider = new FsHistoryProvider(createTestConf().set(MAX_LOG_NUM.key, s"$num"), clock)
      updateAndCheck(provider) { list =>
        assert(log1_1.exists() == (num > 4))
        assert(log1_2_incomplete.exists())  // Always exists for all configurations

        assert(log2_1.exists() == (num > 3))

        assert(log3_1.exists() == (num > 2))
        assert(log3_2.exists() == (num > 2))
      }
    }
  }

  test("SPARK-60581: log cleaner with both the max age and the maximum number of log files") {
    val maxAge = TimeUnit.SECONDS.toMillis(10)
    val clock = new ManualClock(maxAge)
    val conf = createTestConf()
      .set(CLEANER_ENABLED, true)
      .set(MAX_LOG_AGE_S.key, s"${maxAge}ms")
      .set(MAX_LOG_NUM, 2)
    val provider = new FsHistoryProvider(conf, clock)

    def newCompletedLogFile(appId: String, lastModified: Long): File = {
      val log = newLogFile(appId, None, inProgress = false)
      writeFile(log, None,
        SparkListenerApplicationStart(appId, Some(appId), 1L, "test", None),
        SparkListenerApplicationEnd(2L))
      log.setLastModified(lastModified)
      log
    }
    val log1 = newCompletedLogFile("app1", 1000L)
    val log2 = newCompletedLogFile("app2", 5000L)
    val log3 = newCompletedLogFile("app3", 6000L)

    // Load all logs while they are within the max age, before the cleaner runs.
    provider.checkForLogs()
    provider.getListing().size should be (3)

    // Only app1 exceeds the max age. Removing it leaves exactly the maximum number of logs,
    // so the max number policy should not remove anything more.
    clock.setTime(maxAge + 2000L)
    updateAndCheck(provider) { list =>
      list.map(_.id) should contain theSameElementsAs Seq("app2", "app3")
    }
    assert(!log1.exists())
    assert(log2.exists())
    assert(log3.exists())
    assert(provider.listing.count(classOf[LogInfo]) === 2)
  }

  test("backwards compatibility with LogInfo from Spark 2.4") {
    case class LogInfoV24(
         logPath: String,
         lastProcessed: Long,
         appId: Option[String],
         attemptId: Option[String],
         fileSize: Long)

    val oldObj = LogInfoV24("dummy", System.currentTimeMillis(), Some("hello"),
      Some("attempt1"), 100)

    val serializer = new KVStoreScalaSerializer()
    val serializedOldObj = serializer.serialize(oldObj)
    val deserializedOldObj = serializer.deserialize(serializedOldObj, classOf[LogInfo])
    assert(deserializedOldObj.logPath === oldObj.logPath)
    assert(deserializedOldObj.lastProcessed === oldObj.lastProcessed)
    assert(deserializedOldObj.appId === oldObj.appId)
    assert(deserializedOldObj.attemptId === oldObj.attemptId)
    assert(deserializedOldObj.fileSize === oldObj.fileSize)

    // SPARK-25118: added logType: LogType.Value - expected 'null' on old format
    assert(deserializedOldObj.logType === null)

    // SPARK-28869: added lastIndex: Option[Long], isComplete: Boolean - expected 'None' and
    // 'false' on old format. The default value for isComplete is wrong value for completed app,
    // but the value will be corrected once checkForLogs is called.
    assert(deserializedOldObj.lastIndex === None)
    assert(deserializedOldObj.isComplete === false)
  }

  test("SPARK-29755 LogInfo should be serialized/deserialized by jackson properly") {
    def assertSerDe(serializer: KVStoreScalaSerializer, info: LogInfo): Unit = {
      val infoAfterSerDe = serializer.deserialize(serializer.serialize(info), classOf[LogInfo])
      assert(infoAfterSerDe === info)
      assertOptionAfterSerde(infoAfterSerDe.lastIndex, info.lastIndex)
    }

    val serializer = new KVStoreScalaSerializer()
    val logInfoWithIndexAsNone = LogInfo("dummy", 0, LogType.EventLogs, Some("appId"),
      Some("attemptId"), 100, None, None, false)
    assertSerDe(serializer, logInfoWithIndexAsNone)

    val logInfoWithIndex = LogInfo("dummy", 0, LogType.EventLogs, Some("appId"),
      Some("attemptId"), 100, Some(3), None, false)
    assertSerDe(serializer, logInfoWithIndex)
  }

  test("SPARK-29755 AttemptInfoWrapper should be serialized/deserialized by jackson properly") {
    def assertSerDe(serializer: KVStoreScalaSerializer, attempt: AttemptInfoWrapper): Unit = {
      val attemptAfterSerDe = serializer.deserialize(serializer.serialize(attempt),
        classOf[AttemptInfoWrapper])
      assert(attemptAfterSerDe.info === attempt.info)
      // skip comparing some fields, as they've not triggered SPARK-29755
      assertOptionAfterSerde(attemptAfterSerDe.lastIndex, attempt.lastIndex)
    }

    val serializer = new KVStoreScalaSerializer()
    val appInfo = new ApplicationAttemptInfo(None, new Date(1), new Date(1), new Date(1),
      10, "spark", false, "dummy")
    val attemptInfoWithIndexAsNone = new AttemptInfoWrapper(appInfo, "dummyPath", 10, None,
      None, None, None, None, "test-cluster", "/test/path")
    assertSerDe(serializer, attemptInfoWithIndexAsNone)

    val attemptInfoWithIndex = new AttemptInfoWrapper(appInfo, "dummyPath", 10, Some(1),
      None, None, None, None, "test-cluster", "/test/path")
    assertSerDe(serializer, attemptInfoWithIndex)
  }

  test("SPARK-29043: clean up specified event log") {
    val clock = new ManualClock()
    val conf = createTestConf().set(MAX_LOG_AGE_S, 0L).set(CLEANER_ENABLED, true)
    val provider = new FsHistoryProvider(conf, clock)

    // create an invalid application log file
    val inValidLogFile = newLogFile("inValidLogFile", None, inProgress = true)
    inValidLogFile.createNewFile()
    writeFile(inValidLogFile, None,
      SparkListenerApplicationStart(inValidLogFile.getName, None, 1L, "test", None))
    inValidLogFile.setLastModified(clock.getTimeMillis())

    // create a valid application log file
    val validLogFile = newLogFile("validLogFile", None, inProgress = true)
    validLogFile.createNewFile()
    writeFile(validLogFile, None,
      SparkListenerApplicationStart(validLogFile.getName, Some("local_123"), 1L, "test", None))
    validLogFile.setLastModified(clock.getTimeMillis())

    provider.checkForLogs()
    // The invalid application log file would be cleaned by checkAndCleanLog().
    assert(new File(testDir.toURI).listFiles().length === 1)

    clock.advance(1)
    // cleanLogs() would clean the valid application log file.
    provider.cleanLogs()
    assert(new File(testDir.toURI).listFiles().length === 0)
  }

  private def assertOptionAfterSerde(opt: Option[Long], expected: Option[Long]): Unit = {
    if (expected.isEmpty) {
      assert(opt.isEmpty)
    } else {
      // The issue happens only when the value in Option is being unboxed. Here we ensure unboxing
      // to Long succeeds: even though IDE suggests `.toLong` is redundant, direct comparison
      // doesn't trigger unboxing and passes even without SPARK-29755, so don't remove
      // `.toLong` below. Please refer SPARK-29755 for more details.
      assert(opt.get.toLong === expected.get.toLong)
    }
  }

  test("compact event log files") {
    def verifyEventLogFiles(
        fs: FileSystem,
        rootPath: String,
        expectedIndexForCompact: Option[Long],
        expectedIndicesForNonCompact: Seq[Long]): Unit = {
      val reader = EventLogFileReader(fs, new Path(rootPath)).get
      var logFiles = reader.listEventLogFiles

      expectedIndexForCompact.foreach { idx =>
        val headFile = logFiles.head
        assert(EventLogFileWriter.isCompacted(headFile.getPath))
        assert(idx == RollingEventLogFilesWriter.getEventLogFileIndex(headFile.getPath.getName))
        logFiles = logFiles.drop(1)
      }

      assert(logFiles.size === expectedIndicesForNonCompact.size)

      logFiles.foreach { logFile =>
        assert(RollingEventLogFilesWriter.isEventLogFile(logFile))
        assert(!EventLogFileWriter.isCompacted(logFile.getPath))
      }

      val indices = logFiles.map { logFile =>
        RollingEventLogFilesWriter.getEventLogFileIndex(logFile.getPath.getName)
      }
      assert(expectedIndicesForNonCompact === indices)
    }

    withTempDir { dir =>
      val conf = createTestConf()
      conf.set(HISTORY_LOG_DIR, dir.getAbsolutePath)
      conf.set(EVENT_LOG_ROLLING_MAX_FILES_TO_RETAIN, 1)
      conf.set(EVENT_LOG_COMPACTION_SCORE_THRESHOLD, 0.0d)
      val hadoopConf = SparkHadoopUtil.newConfiguration(conf)
      val fs = new Path(dir.getAbsolutePath).getFileSystem(hadoopConf)

      val provider = new FsHistoryProvider(conf)

      val writer = new RollingEventLogFilesWriter("app", None, dir.toURI, conf, hadoopConf)
      writer.start()

      // writing event log file 1 - don't compact for now
      writeEventsToRollingWriter(writer, Seq(
        SparkListenerApplicationStart("app", Some("app"), 0, "user", None),
        SparkListenerJobStart(1, 0, Seq.empty)), rollFile = false)

      updateAndCheck(provider) { _ =>
        verifyEventLogFiles(fs, writer.logPath, None, Seq(1))
        val info = provider.listing.read(classOf[LogInfo], writer.logPath)
        assert(info.lastEvaluatedForCompaction === Some(1))
      }

      // writing event log file 2 - compact the event log file 1 into 1.compact
      writeEventsToRollingWriter(writer, Seq.empty, rollFile = true)
      writeEventsToRollingWriter(writer, Seq(SparkListenerUnpersistRDD(1),
        SparkListenerJobEnd(1, 1, JobSucceeded)), rollFile = false)

      updateAndCheck(provider) { _ =>
        verifyEventLogFiles(fs, writer.logPath, Some(1), Seq(2))
        val info = provider.listing.read(classOf[LogInfo], writer.logPath)
        assert(info.lastEvaluatedForCompaction === Some(2))
      }

      // writing event log file 3 - compact two files - 1.compact & 2 into one, 2.compact
      writeEventsToRollingWriter(writer, Seq.empty, rollFile = true)
      writeEventsToRollingWriter(writer, Seq(
        SparkListenerExecutorAdded(3, "exec1", new ExecutorInfo("host1", 1, Map.empty)),
        SparkListenerJobStart(2, 4, Seq.empty),
        SparkListenerJobEnd(2, 5, JobSucceeded)), rollFile = false)

      writer.stop()

      updateAndCheck(provider) { _ =>
        verifyEventLogFiles(fs, writer.logPath, Some(2), Seq(3))

        val info = provider.listing.read(classOf[LogInfo], writer.logPath)
        assert(info.lastEvaluatedForCompaction === Some(3))

        val store = new InMemoryStore
        val appStore = new AppStatusStore(store)

        val reader = EventLogFileReader(fs, new Path(writer.logPath)).get
        provider.rebuildAppStore(store, reader, 0L)

        // replayed store doesn't have any job, as events for job are removed while compacting
        intercept[NoSuchElementException] {
          appStore.job(1)
        }

        // but other events should be available even they were in original files to compact
        val appInfo = appStore.applicationInfo()
        assert(appInfo.id === "app")
        assert(appInfo.name === "app")

        // All events in retained file(s) should be available, including events which would have
        // been filtered out if compaction is applied. e.g. finished jobs, removed executors, etc.
        val exec1 = appStore.executorSummary("exec1")
        assert(exec1.hostPort === "host1")
        val job2 = appStore.job(2)
        assert(job2.status === JobExecutionStatus.SUCCEEDED)
      }
    }
  }

  test("SPARK-59747: don't retry compaction of event log files with malformed input") {
    withTempDir { dir =>
      val conf = createTestConf().set(FAST_IN_PROGRESS_PARSING, true)
      conf.set(HISTORY_LOG_DIR, dir.getAbsolutePath)
      conf.set(EVENT_LOG_ROLLING_MAX_FILES_TO_RETAIN, 1)
      conf.set(EVENT_LOG_COMPACTION_SCORE_THRESHOLD, 0.0d)
      // Keep the event log files uncompressed so that the bytes appended below are decoded as-is.
      conf.set(EVENT_LOG_COMPRESS, false)
      val hadoopConf = SparkHadoopUtil.newConfiguration(conf)
      val fs = new Path(dir.getAbsolutePath).getFileSystem(hadoopConf)

      val provider = new FsHistoryProvider(conf)

      val writer = new RollingEventLogFilesWriter("app", None, dir.toURI, conf, hadoopConf)
      writer.start()

      // Keep the writer running so fast listing replay halts after the environment update.
      // Pad the first file so the malformed bytes are not decoded by listing's read-ahead,
      // but are decoded when compaction replays the file in full.
      writeEventsToRollingWriter(writer, Seq(
        SparkListenerApplicationStart("app", Some("app"), 0, "user", None),
        SparkListenerEnvironmentUpdate(Map(
          "Spark Properties" -> Seq.empty,
          "Hadoop Properties" -> Seq.empty,
          "JVM Information" -> Seq.empty,
          "System Properties" -> Seq.empty,
          "Metrics Properties" -> Seq.empty,
          "Classpath Entries" -> Seq.empty))) ++
        (1 to 1000).map(SparkListenerJobStart(_, 0, Seq.empty)), rollFile = true)

      val firstFile = EventLogFileReader(fs, new Path(writer.logPath)).get.listEventLogFiles.head
      Files.write(new File(firstFile.getPath.toUri).toPath,
        Array[Byte](0xC3.toByte, 0x28.toByte, '\n'.toByte), StandardOpenOption.APPEND)

      writeEventsToRollingWriter(writer, Seq(SparkListenerJobEnd(1, 1, JobSucceeded)),
        rollFile = false)

      val logAppender = new LogAppender("malformed event log compaction")
      withLogAppender(logAppender, loggerNames = Seq(classOf[EventLogFileCompactor].getName)) {
        updateAndCheck(provider) { list =>
          assert(list.map(_.id) === Seq("app"))
          val logFiles = EventLogFileReader(fs, new Path(writer.logPath)).get.listEventLogFiles
          assert(!logFiles.exists(file => EventLogFileWriter.isCompacted(file.getPath)))
          assert(logFiles.map { file =>
            RollingEventLogFilesWriter.getEventLogFileIndex(file.getPath.getName)
          } === Seq(1, 2))
          val info = provider.listing.read(classOf[LogInfo], writer.logPath)
          assert(info.lastEvaluatedForCompaction === Some(2))
        }
      }
      assert(logAppender.loggingEvents.exists { event =>
        event.getLevel == Level.WARN && event.getMessage.getFormattedMessage ==
          s"Event log file ${firstFile.getPath} contains malformed input"
      })

      writer.stop()
      provider.stop()
    }
  }

  test("SPARK-33146: don't let one bad rolling log folder prevent loading other applications") {
    withTempDir { dir =>
      val conf = createTestConf(true)
      conf.set(HISTORY_LOG_DIR, dir.getAbsolutePath)
      val hadoopConf = SparkHadoopUtil.newConfiguration(conf)
      val fs = new Path(dir.getAbsolutePath).getFileSystem(hadoopConf)

      val provider = new FsHistoryProvider(conf)

      val writer = new RollingEventLogFilesWriter("app", None, dir.toURI, conf, hadoopConf)
      writer.start()

      writeEventsToRollingWriter(writer, Seq(
        SparkListenerApplicationStart("app", Some("app"), 0, "user", None),
        SparkListenerJobStart(1, 0, Seq.empty)), rollFile = false)
      provider.checkForLogs()
      provider.cleanLogs()
      assert(dir.listFiles().length === 1)
      assert(provider.getListing().length === 1)

      // Manually delete the appstatus file to make an invalid rolling event log
      val appStatusPath = RollingEventLogFilesWriter.getAppStatusFilePath(new Path(writer.logPath),
        "app", None, true)
      fs.delete(appStatusPath, false)
      provider.checkForLogs()
      provider.cleanLogs()
      assert(provider.getListing().length === 0)

      // Create a new application
      val writer2 = new RollingEventLogFilesWriter("app2", None, dir.toURI, conf, hadoopConf)
      writer2.start()
      writeEventsToRollingWriter(writer2, Seq(
        SparkListenerApplicationStart("app2", Some("app2"), 0, "user", None),
        SparkListenerJobStart(1, 0, Seq.empty)), rollFile = false)

      // Both folders exist but only one application found
      provider.checkForLogs()
      provider.cleanLogs()
      assert(provider.getListing().length === 1)
      assert(dir.listFiles().length === 2)

      // Make sure a new provider sees the valid application
      provider.stop()
      val newProvider = new FsHistoryProvider(conf)
      newProvider.checkForLogs()
      assert(newProvider.getListing().length === 1)
    }
  }

  test("SPARK-39225: Support spark.history.fs.update.batchSize") {
    withTempDir { dir =>
      val conf = createTestConf(true)
      conf.set(HISTORY_LOG_DIR, dir.getAbsolutePath)
      conf.set(UPDATE_BATCHSIZE, 1)
      val hadoopConf = SparkHadoopUtil.newConfiguration(conf)
      val provider = new FsHistoryProvider(conf)

      // Create 1st application
      val writer1 = new RollingEventLogFilesWriter("app1", None, dir.toURI, conf, hadoopConf)
      writer1.start()
      writeEventsToRollingWriter(writer1, Seq(
        SparkListenerApplicationStart("app1", Some("app1"), 0, "user", None),
        SparkListenerJobStart(1, 0, Seq.empty)), rollFile = false)
      writer1.stop()

      // Create 2nd application
      val writer2 = new RollingEventLogFilesWriter("app2", None, dir.toURI, conf, hadoopConf)
      writer2.start()
      writeEventsToRollingWriter(writer2, Seq(
        SparkListenerApplicationStart("app2", Some("app2"), 0, "user", None),
        SparkListenerJobStart(1, 0, Seq.empty)), rollFile = false)
      writer2.stop()

      // The 1st checkForLogs should scan/update app2 only since it is newer than app1
      provider.checkForLogs()
      assert(provider.getListing().length === 1)
      assert(dir.listFiles().length === 2)
      assert(provider.getListing().map(e => e.id).contains("app2"))
      assert(!provider.getListing().map(e => e.id).contains("app1"))

      // Create 3rd application
      val writer3 = new RollingEventLogFilesWriter("app3", None, dir.toURI, conf, hadoopConf)
      writer3.start()
      writeEventsToRollingWriter(writer3, Seq(
        SparkListenerApplicationStart("app3", Some("app3"), 0, "user", None),
        SparkListenerJobStart(1, 0, Seq.empty)), rollFile = false)
      writer3.stop()

      // The 2nd checkForLogs should scan/update app3 only since it is newer than app1
      provider.checkForLogs()
      assert(provider.getListing().length === 2)
      assert(dir.listFiles().length === 3)
      assert(provider.getListing().map(e => e.id).contains("app3"))
      assert(!provider.getListing().map(e => e.id).contains("app1"))

      provider.stop()
    }
  }

  test("SPARK-52914: Support spark.history.fs.eventLog.rolling.onDemandLoadEnabled") {
    Seq(true, false).foreach { onDemandEnabled =>
      withTempDir { dir =>
        val conf = createTestConf(true)
        conf.set(HISTORY_LOG_DIR, dir.getAbsolutePath)
        conf.set(EVENT_LOG_ROLLING_ON_DEMAND_LOAD_ENABLED, onDemandEnabled)
        conf.set(EVENT_LOG_SINGLE_ON_DEMAND_LOAD_ENABLED, false)
        val hadoopConf = SparkHadoopUtil.newConfiguration(conf)
        val provider = new FsHistoryProvider(conf)

        val writer1 = new RollingEventLogFilesWriter("app1", None, dir.toURI, conf, hadoopConf)
        writer1.start()
        writeEventsToRollingWriter(writer1, Seq(
          SparkListenerApplicationStart("app1", Some("app1"), 0, "user", None),
          SparkListenerJobStart(1, 0, Seq.empty)), rollFile = false)
        writer1.stop()

        assert(dir.listFiles().length === 1)
        assert(provider.getListing().length === 0)
        assert(provider.getAppUI("app1", None).isDefined == onDemandEnabled)
        assert(provider.getListing().length === (if (onDemandEnabled) 1 else 0))

        // The dummy entry should be protected from cleanLogs()
        provider.cleanLogs()
        assert(dir.listFiles().length === 1)

        assert(dir.listFiles().length === 1)
        assert(provider.getAppUI("nonexist", None).isEmpty)
        assert(provider.getListing().length === (if (onDemandEnabled) 1 else 0))

        provider.stop()
      }
    }
  }

  test("Support spark.history.fs.eventLog.onDemandLoadEnabled") {
    Seq(true, false).foreach { onDemandEnabled =>
      Seq(None, Some(CompressionCodec.LZF)).foreach { codecName =>
        withTempDir { dir =>
          val conf = createTestConf(true)
          conf.set(HISTORY_LOG_DIR, dir.getAbsolutePath)
          conf.set(EVENT_LOG_ROLLING_ON_DEMAND_LOAD_ENABLED, false)
          conf.set(EVENT_LOG_SINGLE_ON_DEMAND_LOAD_ENABLED, onDemandEnabled)
          val provider = new FsHistoryProvider(conf)
          val appId = s"app1-${codecName.getOrElse("none")}"
          val logFile = newLogFile(appId, None, inProgress = false, codecName, dir)
          val codec = codecName.map(CompressionCodec.createCodec(conf, _))
          writeFile(logFile, codec,
            SparkListenerApplicationStart(appId, Some(appId), 1000, "testuser", None),
            SparkListenerApplicationEnd(5000))

          assert(provider.getListing().isEmpty)
          assert(provider.getAppUI(appId, None).isDefined == onDemandEnabled)
          assert(provider.getListing().length === (if (onDemandEnabled) 1 else 0))

          if (onDemandEnabled) {
            val appInfo = provider.getListing().next()
            assert(appInfo.name === appId)
            assert(appInfo.attempts.head.sparkUser === "testuser")
            assert(appInfo.attempts.head.completed)
            assert(appInfo.attempts.head.duration === 4000)
          }

          assert(provider.getAppUI("nonexist", None).isEmpty)
          assert(provider.getListing().length === (if (onDemandEnabled) 1 else 0))

          provider.stop()
        }
      }
    }
  }

  test("Support on-demand loading for in-progress single event logs") {
    Seq(None, Some(CompressionCodec.LZF)).foreach { codecName =>
      withTempDir { dir =>
        val conf = createTestConf(true)
        conf.set(HISTORY_LOG_DIR, dir.getAbsolutePath)
        conf.set(EVENT_LOG_ROLLING_ON_DEMAND_LOAD_ENABLED, false)
        conf.set(EVENT_LOG_SINGLE_ON_DEMAND_LOAD_ENABLED, true)
        val provider = new FsHistoryProvider(conf)
        val appId = s"app1-${codecName.getOrElse("none")}"
        val logFile = newLogFile(appId, None, inProgress = true, codecName, dir)
        val codec = codecName.map(CompressionCodec.createCodec(conf, _))
        writeFile(logFile, codec,
          SparkListenerApplicationStart(appId, Some(appId), 1000, "testuser", None))

        assert(provider.getAppUI(appId, None).isDefined)
        assert(!provider.getListing().next().attempts.head.completed)

        provider.stop()
      }
    }
  }

  test("On-demand loading preserves in-progress single event logs during cleanup") {
    withTempDir { dir =>
      val clock = new ManualClock(0)
      val conf = createTestConf(true)
        .set(HISTORY_LOG_DIR, dir.getAbsolutePath)
        .set(CLEANER_ENABLED, true)
        .set(MAX_LOG_AGE_S, 0L)
        .set(EVENT_LOG_ROLLING_ON_DEMAND_LOAD_ENABLED, false)
        .set(EVENT_LOG_SINGLE_ON_DEMAND_LOAD_ENABLED, true)
      val provider = new FsHistoryProvider(conf, clock)
      val logFile = newLogFile("app1", None, inProgress = true, logDir = dir)
      writeFile(logFile, None,
        SparkListenerApplicationStart("app1", Some("app1"), 0, "testuser", None))

      assert(provider.getAppUI("app1", None).isDefined)
      assert(provider.getListing().next().attempts.head.appSparkVersion === SPARK_VERSION)
      assert(logFile.exists())

      provider.cleanLogs()
      assert(logFile.exists())

      provider.stop()
    }
  }

  test("On-demand loading respects single event log attempts") {
    withTempDir { dir =>
      val conf = createTestConf(true)
      conf.set(HISTORY_LOG_DIR, dir.getAbsolutePath)
      conf.set(EVENT_LOG_ROLLING_ON_DEMAND_LOAD_ENABLED, false)
      conf.set(EVENT_LOG_SINGLE_ON_DEMAND_LOAD_ENABLED, true)
      val provider = new FsHistoryProvider(conf)
      val logFile = newLogFile("app1", Some("attempt1"), inProgress = false, logDir = dir)
      writeFile(logFile, None,
        SparkListenerApplicationStart("app1", Some("app1"), 1000, "testuser", Some("attempt1")),
        SparkListenerApplicationEnd(5000))

      assert(provider.getAppUI("app1", None).isEmpty)
      assert(provider.getListing().isEmpty)
      assert(provider.getAppUI("app1", Some("attempt1")).isDefined)

      provider.stop()
    }
  }

  test("On-demand loading finds single event logs in all directories") {
    withTempDir { dir =>
      val conf = createTestConf(true)
      conf.set(HISTORY_LOG_DIR, s"${testDir.getAbsolutePath},${dir.getAbsolutePath}")
      conf.set(EVENT_LOG_ROLLING_ON_DEMAND_LOAD_ENABLED, false)
      conf.set(EVENT_LOG_SINGLE_ON_DEMAND_LOAD_ENABLED, true)
      val provider = new FsHistoryProvider(conf)
      val logFile = newLogFile("app1", None, inProgress = false, logDir = dir)
      writeFile(logFile, None,
        SparkListenerApplicationStart("app1", Some("app1"), 1000, "testuser", None),
        SparkListenerApplicationEnd(5000))

      assert(provider.getAppUI("app1", None).isDefined)
      assert(provider.getListing().next().attempts.head.logSourceFullPath ===
        Some(dir.getAbsolutePath))

      provider.stop()
    }
  }

  test("On-demand loading supports single event logs when scanning is disabled") {
    withTempDir { dir =>
      val conf = createTestConf(true)
      conf.set(HISTORY_LOG_DIR, dir.getAbsolutePath)
      conf.set(SCAN_DISABLED_PATH_PATTERNS, Seq("file:.*"))
      conf.set(EVENT_LOG_ROLLING_ON_DEMAND_LOAD_ENABLED, false)
      conf.set(EVENT_LOG_SINGLE_ON_DEMAND_LOAD_ENABLED, true)
      val provider = new FsHistoryProvider(conf)
      val logFile = newLogFile("app1", None, inProgress = false, logDir = dir)
      writeFile(logFile, None,
        SparkListenerApplicationStart("app1", Some("app1"), 1000, "testuser", None),
        SparkListenerApplicationEnd(5000))

      provider.checkForLogs()
      assert(provider.getListing().isEmpty)
      assert(provider.getAppUI("app1", None).isDefined)

      provider.checkForLogs()
      assert(provider.getListing().length === 1)

      provider.stop()
    }
  }

  test("On-demand loading supports rolling and single event logs together") {
    withTempDir { dir =>
      val conf = createTestConf(true)
      conf.set(HISTORY_LOG_DIR, dir.getAbsolutePath)
      conf.set(EVENT_LOG_ROLLING_ON_DEMAND_LOAD_ENABLED, true)
      conf.set(EVENT_LOG_SINGLE_ON_DEMAND_LOAD_ENABLED, true)
      val hadoopConf = SparkHadoopUtil.newConfiguration(conf)
      val provider = new FsHistoryProvider(conf)

      val rollingWriter = new RollingEventLogFilesWriter(
        "app-rolling", None, dir.toURI, conf, hadoopConf)
      rollingWriter.start()
      writeEventsToRollingWriter(rollingWriter, Seq(
        SparkListenerApplicationStart("app-rolling", Some("app-rolling"), 0, "user", None),
        SparkListenerJobStart(1, 0, Seq.empty)), rollFile = false)
      rollingWriter.stop()

      val singleLog = newLogFile("app-single", None, inProgress = false, logDir = dir)
      writeFile(singleLog, None,
        SparkListenerApplicationStart("app-single", Some("app-single"), 0, "user", None),
        SparkListenerApplicationEnd(1))

      assert(provider.getAppUI("app-rolling", None).isDefined)
      assert(provider.getAppUI("app-single", None).isDefined)
      assert(provider.getListing().length === 2)
      assert(provider.getAppUI("nonexist", None).isEmpty)
      assert(provider.getListing().length === 2)

      provider.stop()
    }
  }

  test("SPARK-56278: On-demand loading populates accurate metadata via mergeApplicationListing") {
    withTempDir { dir =>
      val conf = createTestConf(true)
      conf.set(HISTORY_LOG_DIR, dir.getAbsolutePath)
      conf.set(EVENT_LOG_ROLLING_ON_DEMAND_LOAD_ENABLED, true)
      val hadoopConf = SparkHadoopUtil.newConfiguration(conf)
      val provider = new FsHistoryProvider(conf)

      val writer = new RollingEventLogFilesWriter("app1", None, dir.toURI, conf, hadoopConf)
      writer.start()
      writeEventsToRollingWriter(writer, Seq(
        SparkListenerApplicationStart("app1", Some("app1"), 1000, "testuser", None),
        SparkListenerJobStart(1, 0, Seq.empty),
        SparkListenerApplicationEnd(5000)), rollFile = false)
      writer.stop()

      // On-demand load without prior scan
      assert(provider.getAppUI("app1", None).isDefined)

      // Listing should have accurate metadata from mergeApplicationListing,
      // not dummy values (sparkVersion="unknown", sparkUser="spark", etc.)
      val appInfo = provider.getListing().next()
      assert(appInfo.name === "app1")
      assert(appInfo.attempts.head.appSparkVersion !== "unknown")
      assert(appInfo.attempts.head.sparkUser === "testuser")
      assert(appInfo.attempts.head.completed)
      assert(appInfo.attempts.head.duration > 0)

      provider.stop()
    }
  }

  test("SPARK-36354: EventLogFileReader should skip rolling event log directories with no logs") {
    withTempDir { dir =>
      val conf = createTestConf(true)
      conf.set(HISTORY_LOG_DIR, dir.getAbsolutePath)
      val hadoopConf = SparkHadoopUtil.newConfiguration(conf)
      val fs = new Path(dir.getAbsolutePath).getFileSystem(hadoopConf)

      val provider = new FsHistoryProvider(conf)

      val writer = new RollingEventLogFilesWriter("app", None, dir.toURI, conf, hadoopConf)
      writer.start()

      writeEventsToRollingWriter(writer, Seq(
        SparkListenerApplicationStart("app", Some("app"), 0, "user", None),
        SparkListenerJobStart(1, 0, Seq.empty)), rollFile = false)
      provider.checkForLogs()
      provider.cleanLogs()
      assert(dir.listFiles().length === 1)
      assert(provider.getListing().length === 1)

      // Manually delete event log files and create event log file reader
      val eventLogDir = dir.listFiles().head
      eventLogDir.listFiles
        .filter(f => RollingEventLogFilesWriter.isEventLogFile(f.getName))
        .foreach(f => f.delete())
      EventLogFileReader(fs, new Path(eventLogDir.getAbsolutePath)).map(_.lastIndex)
    }
  }

  test("SPARK-33215: check ui view permissions without retrieving ui") {
    val conf = createTestConf()
      .set(HISTORY_SERVER_UI_ACLS_ENABLE, true)
      .set(HISTORY_SERVER_UI_ADMIN_ACLS, Seq("user1", "user2"))
      .set(HISTORY_SERVER_UI_ADMIN_ACLS_GROUPS, Seq("group1"))
      .set(USER_GROUPS_MAPPING, classOf[TestGroupsMappingProvider].getName)

    val provider = new FsHistoryProvider(conf)
    val log = newLogFile("app1", Some("attempt1"), inProgress = false)
    writeFile(log, None,
      SparkListenerApplicationStart("app1", Some("app1"), System.currentTimeMillis(),
        "test", Some("attempt1")),
      SparkListenerEnvironmentUpdate(Map(
        "Spark Properties" -> List((UI_VIEW_ACLS.key, "user"), (UI_VIEW_ACLS_GROUPS.key, "group")),
        "Hadoop Properties" -> Seq.empty,
        "JVM Information" -> Seq.empty,
        "System Properties" -> Seq.empty,
        "Metrics Properties" -> Seq.empty,
        "Classpath Entries" -> Seq.empty
      )),
      SparkListenerApplicationEnd(System.currentTimeMillis()))

    provider.checkForLogs()

    // attempt2 doesn't exist
    intercept[NoSuchElementException] {
      provider.checkUIViewPermissions("app1", Some("attempt2"), "user1")
    }
    // app2 doesn't exist
    intercept[NoSuchElementException] {
      provider.checkUIViewPermissions("app2", Some("attempt1"), "user1")
    }

    // user1 and user2 are admins
    assert(provider.checkUIViewPermissions("app1", Some("attempt1"), "user1"))
    assert(provider.checkUIViewPermissions("app1", Some("attempt1"), "user2"))
    // user3 is a member of admin group "group1"
    assert(provider.checkUIViewPermissions("app1", Some("attempt1"), "user3"))
    // test is the app owner
    assert(provider.checkUIViewPermissions("app1", Some("attempt1"), "test"))
    // user is in the app's view acls
    assert(provider.checkUIViewPermissions("app1", Some("attempt1"), "user"))
    // user5 is a member of the app's view acls group "group"
    assert(provider.checkUIViewPermissions("app1", Some("attempt1"), "user5"))

    // abc, user6, user7 don't have permissions
    assert(!provider.checkUIViewPermissions("app1", Some("attempt1"), "abc"))
    assert(!provider.checkUIViewPermissions("app1", Some("attempt1"), "user6"))
    assert(!provider.checkUIViewPermissions("app1", Some("attempt1"), "user7"))

    provider.stop()
  }

  test("SPARK-41447: Reduce the number of doMergeApplicationListing invocations") {
    class TestFsHistoryProvider(conf: SparkConf, clock: Clock)
      extends FsHistoryProvider(conf, clock) {
      var doMergeApplicationListingCall = 0
      override private[history] def doMergeApplicationListing(
          reader: EventLogFileReader,
          lastSeen: Long,
          enableSkipToEnd: Boolean,
          lastCompactionIndex: Option[Long]): Unit = {
        super.doMergeApplicationListing(reader, lastSeen, enableSkipToEnd, lastCompactionIndex)
        doMergeApplicationListingCall += 1
      }
    }

    val maxAge = TimeUnit.SECONDS.toMillis(10)
    val clock = new ManualClock(maxAge / 2)
    val conf = createTestConf().set(MAX_LOG_AGE_S.key, s"${maxAge}ms").set(CLEANER_ENABLED, true)
    val provider = new TestFsHistoryProvider(conf, clock)

    val log1 = newLogFile("app1", Some("attempt1"), inProgress = false)
    writeFile(log1, None,
      SparkListenerApplicationStart("app1", Some("app1"), 1L, "test", Some("attempt1")),
      SparkListenerApplicationEnd(2L)
    )
    log1.setLastModified(0L)

    val log2 = newLogFile("app1", Some("attempt2"), inProgress = false)
    writeFile(log2, None,
      SparkListenerApplicationStart("app1", Some("app1"), 2L, "test", Some("attempt2")),
      SparkListenerApplicationEnd(4L)
    )
    log2.setLastModified(clock.getTimeMillis())

    val log3 = newLogFile("app2", Some("attempt1"), inProgress = false)
    writeFile(log3, None,
      SparkListenerApplicationStart("app2", Some("app1"), 3L, "test", Some("attempt1")),
      SparkListenerApplicationEnd(4L)
    )
    log3.setLastModified(0L)

    provider.getListing().size should be (0)

    // Move the clock forward so log1 and log3 exceed the max age.
    clock.advance(maxAge)
    // Avoid unnecessary parse, the expired log files would be cleaned by checkForLogs().
    provider.checkForLogs()

    provider.doMergeApplicationListingCall should be (1)
    provider.getListing().size should be (1)

    assert(!log1.exists())
    assert(!log3.exists())
    assert(log2.exists())
  }

  test("SPARK-51136: FsHistoryProvider start should set Hadoop CallerContext") {
    val provider = new FsHistoryProvider(createTestConf())
    provider.start()

    try {
      val hadoopCallerContext = HadoopCallerContext.getCurrent()
      assert(hadoopCallerContext.getContext() === "SPARK_HISTORY")
    } finally {
      provider.stop()
    }
  }

  /**
   * Asks the provider to check for logs and calls a function to perform checks on the updated
   * app list. Example:
   *
   *     updateAndCheck(provider) { list =>
   *       // asserts
   *     }
   */
  private def updateAndCheck(provider: FsHistoryProvider)
      (checkFn: Seq[ApplicationInfo] => Unit): Unit = {
    provider.checkForLogs()
    provider.cleanLogs()
    checkFn(provider.getListing().toSeq)
  }

  private def writeFile(file: File, codec: Option[CompressionCodec],
    events: SparkListenerEvent*) = {
    val fstream = new FileOutputStream(file)
    val cstream = codec.map(_.compressedContinuousOutputStream(fstream)).getOrElse(fstream)
    val bstream = new BufferedOutputStream(cstream)

    val metadata = SparkListenerLogStart(org.apache.spark.SPARK_VERSION)
    val eventJsonString = JsonProtocol.sparkEventToJsonString(metadata)
    val metadataJson = eventJsonString + "\n"
    bstream.write(metadataJson.getBytes(StandardCharsets.UTF_8))

    val writer = new OutputStreamWriter(bstream, StandardCharsets.UTF_8)
    Utils.tryWithSafeFinally {
      events.foreach(e => writer.write(JsonProtocol.sparkEventToJsonString(e) + "\n"))
    } {
      writer.close()
    }
  }

  /** Writes the given lines as an event log and returns the uncompressed bytes. */
  private def writeRawLog(
      file: File,
      lines: Seq[String],
      codec: Option[CompressionCodec] = None): Array[Byte] = {
    val bytes = lines.map(_ + "\n").mkString.getBytes(StandardCharsets.UTF_8)
    Utils.tryWithResource(new FileOutputStream(file)) { out =>
      Utils.tryWithResource(codec.map(_.compressedContinuousOutputStream(out)).getOrElse(out)) {
        _.write(bytes)
      }
    }
    bytes
  }

  /** UTF-8 length of a line including its '\n'. */
  private def lineBytes(line: String): Int = line.getBytes(StandardCharsets.UTF_8).length + 1

  private def jobStartLine(jobId: Int, description: String): String = {
    val properties = new java.util.Properties()
    properties.setProperty("spark.job.description", description)
    JsonProtocol.sparkEventToJsonString(SparkListenerJobStart(jobId, 1L, Nil, properties))
  }

  /**
   * Event log lines with enough information for a listing entry, then a padding line, the given
   * tail lines and the application end event.
   */
  private def endEventTestLines(appId: String, tail: String*): Seq[String] = {
    Seq(
      SparkListenerLogStart(SPARK_VERSION),
      SparkListenerApplicationStart(appId, Some(appId), 1L, "test", None),
      SparkListenerEnvironmentUpdate(Map(
        "Spark Properties" -> Seq.empty,
        "Hadoop Properties" -> Seq.empty,
        "JVM Information" -> Seq.empty,
        "System Properties" -> Seq.empty,
        "Metrics Properties" -> Seq.empty,
        "Classpath Entries" -> Seq.empty))
    ).map(JsonProtocol.sparkEventToJsonString) ++
      Seq(jobStartLine(1, "padding")) ++ tail ++
      Seq(JsonProtocol.sparkEventToJsonString(SparkListenerApplicationEnd(5L)))
  }

  private def createEmptyFile(file: File) = {
    new FileOutputStream(file).close()
  }

  private def createTestConf(
      inMemory: Boolean = false,
      useHybridStore: Boolean = false): SparkConf = {
    val conf = new SparkConf()
      .set(HISTORY_LOG_DIR, testDir.getAbsolutePath())
      .set(FAST_IN_PROGRESS_PARSING, true)

    if (!inMemory) {
      conf.set(LOCAL_STORE_DIR, Utils.createTempDir().getAbsolutePath())
    }
    conf.set(HYBRID_STORE_ENABLED, useHybridStore)
    conf.set(HYBRID_STORE_DISK_BACKEND.key, diskBackend.toString)
    conf.set(LOCAL_STORE_SERIALIZER.key, serializer.toString)

    conf
  }

  private def createTestExecutorInfo(
      appId: String,
      user: String,
      executorSeqNum: Int,
      includingLogFiles: Boolean = true): ExecutorInfo = {
    val host = s"host$executorSeqNum"
    val container = s"container$executorSeqNum"
    val cluster = s"cluster$executorSeqNum"
    val logUrlPrefix = s"http://$host:8888/$appId/$container/origin"

    val executorLogUrlMap = Map("stdout" -> s"$logUrlPrefix/stdout",
      "stderr" -> s"$logUrlPrefix/stderr")

    val extraAttributes = if (includingLogFiles) Map("LOG_FILES" -> "stdout,stderr") else Map.empty
    val executorAttributes = Map("CONTAINER_ID" -> container, "CLUSTER_ID" -> cluster,
      "USER" -> user) ++ extraAttributes

    new ExecutorInfo(host, 1, executorLogUrlMap, executorAttributes)
  }

  test("SPARK-55793: applications from multiple log directories") {
    val dir2 = Utils.createTempDir(namePrefix = "logDir2")
    try {
      val conf = createTestConf()
        .set(HISTORY_LOG_DIR, s"${testDir.getAbsolutePath},${dir2.getAbsolutePath}")
      val provider = new FsHistoryProvider(conf)

      // Write app log in first directory
      val log1 = newLogFile("app1", None, inProgress = false)
      writeFile(log1, None,
        SparkListenerApplicationStart("app1", Some("app1-id"), 1L, "test", None),
        SparkListenerApplicationEnd(5L))

      // Write app log in second directory
      val logUri2 = SingleEventLogFileWriter.getLogPath(dir2.toURI, "app2", None, None)
      val log2 = new File(new Path(logUri2).toUri.getPath)
      writeFile(log2, None,
        SparkListenerApplicationStart("app2", Some("app2-id"), 2L, "test", None),
        SparkListenerApplicationEnd(6L))

      updateAndCheck(provider) { list =>
        list.size should be (2)
        list.map(_.id).toSet should be (Set("app1-id", "app2-id"))

        // Verify each app has the correct display name derived from its logDir
        val app1 = list.find(_.id == "app1-id").get
        val app2 = list.find(_.id == "app2-id").get
        app1.attempts.head.logSourceName.get should be (testDir.getAbsolutePath)
        app2.attempts.head.logSourceName.get should be (dir2.getAbsolutePath)
      }

      provider.stop()
    } finally {
      Utils.deleteRecursively(dir2)
    }
  }

  test("SPARK-55793: error in one directory does not affect others") {
    val dir2 = Utils.createTempDir(namePrefix = "logDir2")
    try {
      val conf = createTestConf()
        .set(HISTORY_LOG_DIR,
          s"${testDir.getAbsolutePath},/nonexistent/path,${dir2.getAbsolutePath}")
      val provider = new FsHistoryProvider(conf)

      val log1 = newLogFile("app1", None, inProgress = false)
      writeFile(log1, None,
        SparkListenerApplicationStart("app1", Some("app1-id"), 1L, "test", None),
        SparkListenerApplicationEnd(5L))

      val logUri2 = SingleEventLogFileWriter.getLogPath(dir2.toURI, "app2", None, None)
      val log2 = new File(new Path(logUri2).toUri.getPath)
      writeFile(log2, None,
        SparkListenerApplicationStart("app2", Some("app2-id"), 2L, "test", None),
        SparkListenerApplicationEnd(6L))

      updateAndCheck(provider) { list =>
        list.size should be (2)
      }

      provider.stop()
    } finally {
      Utils.deleteRecursively(dir2)
    }
  }

  test("SPARK-55793: empty name at head falls back to full path") {
    val dir2 = Utils.createTempDir(namePrefix = "logDir2")
    val dir3 = Utils.createTempDir(namePrefix = "logDir3")
    try {
      val conf = createTestConf()
        .set(HISTORY_LOG_DIR,
          s"${testDir.getAbsolutePath},${dir2.getAbsolutePath},${dir3.getAbsolutePath}")
        .set(HISTORY_LOG_DIR_NAMES, ",NameB,NameC")
      val provider = new FsHistoryProvider(conf)

      val log1 = newLogFile("app1", None, inProgress = false)
      writeFile(log1, None,
        SparkListenerApplicationStart("app1", Some("app1-id"), 1L, "test", None),
        SparkListenerApplicationEnd(5L))

      val logUri2 = SingleEventLogFileWriter.getLogPath(dir2.toURI, "app2", None, None)
      val log2 = new File(new Path(logUri2).toUri.getPath)
      writeFile(log2, None,
        SparkListenerApplicationStart("app2", Some("app2-id"), 2L, "test", None),
        SparkListenerApplicationEnd(6L))

      val logUri3 = SingleEventLogFileWriter.getLogPath(dir3.toURI, "app3", None, None)
      val log3 = new File(new Path(logUri3).toUri.getPath)
      writeFile(log3, None,
        SparkListenerApplicationStart("app3", Some("app3-id"), 3L, "test", None),
        SparkListenerApplicationEnd(7L))

      updateAndCheck(provider) { list =>
        val app1 = list.find(_.id == "app1-id").get
        val app2 = list.find(_.id == "app2-id").get
        val app3 = list.find(_.id == "app3-id").get
        app1.attempts.head.logSourceName.get should be (testDir.getAbsolutePath)
        app2.attempts.head.logSourceName.get should be ("NameB")
        app3.attempts.head.logSourceName.get should be ("NameC")
      }

      provider.stop()
    } finally {
      Utils.deleteRecursively(dir2)
      Utils.deleteRecursively(dir3)
    }
  }

  test("SPARK-55793: empty name at tail falls back to full path") {
    val dir2 = Utils.createTempDir(namePrefix = "logDir2")
    val dir3 = Utils.createTempDir(namePrefix = "logDir3")
    try {
      val conf = createTestConf()
        .set(HISTORY_LOG_DIR,
          s"${testDir.getAbsolutePath},${dir2.getAbsolutePath},${dir3.getAbsolutePath}")
        .set(HISTORY_LOG_DIR_NAMES, "NameA,NameB,")
      val provider = new FsHistoryProvider(conf)

      val log1 = newLogFile("app1", None, inProgress = false)
      writeFile(log1, None,
        SparkListenerApplicationStart("app1", Some("app1-id"), 1L, "test", None),
        SparkListenerApplicationEnd(5L))

      val logUri2 = SingleEventLogFileWriter.getLogPath(dir2.toURI, "app2", None, None)
      val log2 = new File(new Path(logUri2).toUri.getPath)
      writeFile(log2, None,
        SparkListenerApplicationStart("app2", Some("app2-id"), 2L, "test", None),
        SparkListenerApplicationEnd(6L))

      val logUri3 = SingleEventLogFileWriter.getLogPath(dir3.toURI, "app3", None, None)
      val log3 = new File(new Path(logUri3).toUri.getPath)
      writeFile(log3, None,
        SparkListenerApplicationStart("app3", Some("app3-id"), 3L, "test", None),
        SparkListenerApplicationEnd(7L))

      updateAndCheck(provider) { list =>
        val app1 = list.find(_.id == "app1-id").get
        val app2 = list.find(_.id == "app2-id").get
        val app3 = list.find(_.id == "app3-id").get
        app1.attempts.head.logSourceName.get should be ("NameA")
        app2.attempts.head.logSourceName.get should be ("NameB")
        app3.attempts.head.logSourceName.get should be (dir3.getAbsolutePath)
      }

      provider.stop()
    } finally {
      Utils.deleteRecursively(dir2)
      Utils.deleteRecursively(dir3)
    }
  }

  test("SPARK-55793: empty name in middle falls back to full path") {
    val dir2 = Utils.createTempDir(namePrefix = "logDir2")
    val dir3 = Utils.createTempDir(namePrefix = "logDir3")
    try {
      val conf = createTestConf()
        .set(HISTORY_LOG_DIR,
          s"${testDir.getAbsolutePath},${dir2.getAbsolutePath},${dir3.getAbsolutePath}")
        .set(HISTORY_LOG_DIR_NAMES, "NameA,,NameC")
      val provider = new FsHistoryProvider(conf)

      val log1 = newLogFile("app1", None, inProgress = false)
      writeFile(log1, None,
        SparkListenerApplicationStart("app1", Some("app1-id"), 1L, "test", None),
        SparkListenerApplicationEnd(5L))

      val logUri2 = SingleEventLogFileWriter.getLogPath(dir2.toURI, "app2", None, None)
      val log2 = new File(new Path(logUri2).toUri.getPath)
      writeFile(log2, None,
        SparkListenerApplicationStart("app2", Some("app2-id"), 2L, "test", None),
        SparkListenerApplicationEnd(6L))

      val logUri3 = SingleEventLogFileWriter.getLogPath(dir3.toURI, "app3", None, None)
      val log3 = new File(new Path(logUri3).toUri.getPath)
      writeFile(log3, None,
        SparkListenerApplicationStart("app3", Some("app3-id"), 3L, "test", None),
        SparkListenerApplicationEnd(7L))

      updateAndCheck(provider) { list =>
        val app1 = list.find(_.id == "app1-id").get
        val app2 = list.find(_.id == "app2-id").get
        val app3 = list.find(_.id == "app3-id").get
        app1.attempts.head.logSourceName.get should be ("NameA")
        app2.attempts.head.logSourceName.get should be (dir2.getAbsolutePath)
        app3.attempts.head.logSourceName.get should be ("NameC")
      }

      provider.stop()
    } finally {
      Utils.deleteRecursively(dir2)
      Utils.deleteRecursively(dir3)
    }
  }

  test("SPARK-55793: duplicate display names should fail") {
    val dir2 = Utils.createTempDir(namePrefix = "logDir2")
    try {
      val conf = createTestConf()
        .set(HISTORY_LOG_DIR, s"${testDir.getAbsolutePath},${dir2.getAbsolutePath}")
        .set(HISTORY_LOG_DIR_NAMES, "SameName,SameName")
      val e = intercept[IllegalArgumentException] {
        new FsHistoryProvider(conf)
      }
      assert(e.getMessage.contains("Duplicate display names"))
    } finally {
      Utils.deleteRecursively(dir2)
    }
  }

  test("SPARK-55793: same log file name across dirs resolves correctly with logSourceFullPath") {
    val dir2 = Utils.createTempDir(namePrefix = "logDir2")
    try {
      val conf = createTestConf().set(HISTORY_LOG_DIR,
        s"${testDir.getAbsolutePath},${dir2.getAbsolutePath}")
      val provider = new FsHistoryProvider(conf)

      val collidingLogName = "shared-event-log"
      val log1 = new File(testDir, collidingLogName)
      writeFile(log1, None,
        SparkListenerApplicationStart("app1", Some("app1-id"), 1L, "test", None),
        SparkListenerApplicationEnd(5L))
      val log2 = new File(dir2, collidingLogName)
      writeFile(log2, None,
        SparkListenerApplicationStart("app2", Some("app2-id"), 2L, "test", None),
        SparkListenerApplicationEnd(6L))

      updateAndCheck(provider) { list =>
        list.size should be(2)
        list.map(_.id).toSet should be(Set("app1-id", "app2-id"))
      }

      val attempt = provider.getAttempt("app2-id", None)
      attempt.logSourceFullPath should endWith(dir2.getAbsolutePath)

      val resolveLogPathMethod =
        PrivateMethod[(FileSystem, Path)](Symbol("resolveLogPath"))
      val (_, resolvedPath) = provider invokePrivate
        resolveLogPathMethod(attempt.logPath, attempt.logSourceFullPath)
      resolvedPath.toUri.getPath should be(log2.getAbsolutePath)

      provider.stop()
    } finally {
      Utils.deleteRecursively(dir2)
    }
  }

  test("SPARK-60580: listing entries without a log source from an older version") {
    val maxAge = TimeUnit.SECONDS.toMillis(10)
    val clock = new ManualClock(0)
    val provider = new FsHistoryProvider(
      createTestConf().set(MAX_LOG_AGE_S.key, s"${maxAge}ms"), clock)

    val log = newLogFile("app1", None, inProgress = false)
    writeFile(log, None,
      SparkListenerApplicationStart("app1", Some("app1-id"), 1L, "test", None),
      SparkListenerApplicationEnd(2L))
    log.setLastModified(0L)
    updateAndCheck(provider) { list =>
      list.size should be (1)
    }

    // A listing entry written before SPARK-55793 (Spark 4.1 and earlier) has no
    // logSourceName / logSourceFullPath. The wrapper's String fields are read back as null
    // and the ApplicationAttemptInfo Options as None. The store serializer omits null and None
    // fields (NON_ABSENT), so writing them stores the same JSON as such an entry.
    val app = provider.listing.read(classOf[ApplicationInfoWrapper], "app1-id")
    val oldAttempts = app.attempts.map { a =>
      new AttemptInfoWrapper(
        a.info.copy(logSourceName = None, logSourceFullPath = None),
        a.logPath, a.fileSize, a.lastIndex, a.adminAcls, a.viewAcls,
        a.adminAclsGroups, a.viewAclsGroups, null, null)
    }
    provider.listing.write(new ApplicationInfoWrapper(app.info, oldAttempts))
    assert(provider.getAttempt("app1-id", None).logSourceFullPath === null)

    // The event log can be downloaded.
    val bytes = new ByteArrayOutputStream()
    val zipOut = new ZipOutputStream(bytes)
    provider.writeEventLogs("app1-id", None, zipOut)
    zipOut.close()
    val zipIn = new ZipInputStream(new ByteArrayInputStream(bytes.toByteArray))
    try {
      zipIn.getNextEntry.getName should be (log.getName)
    } finally {
      zipIn.close()
    }

    // The UI can be loaded.
    provider.getAppUI("app1-id", None) should not be None

    // The cleaner deletes the expired log and its listing entry.
    clock.setTime(maxAge + 1)
    provider.cleanLogs()
    assert(!log.exists())
    intercept[NoSuchElementException] {
      provider.listing.read(classOf[ApplicationInfoWrapper], "app1-id")
    }

    provider.stop()
  }

  test("SPARK-55864: directory removed while SHS is running") {
    val dir2 = Utils.createTempDir(namePrefix = "logDir2")
    try {
      val conf = createTestConf().set(HISTORY_LOG_DIR,
        s"${testDir.getAbsolutePath},${dir2.getAbsolutePath}")
      val provider = new FsHistoryProvider(conf)

      val log1 = newLogFile("app1", None, inProgress = false)
      writeFile(log1, None,
        SparkListenerApplicationStart("app1", Some("app1-id"), 1L, "test", None),
        SparkListenerApplicationEnd(5L))
      val logUri2 = SingleEventLogFileWriter.getLogPath(dir2.toURI, "app2", None, None)
      val log2 = new File(new Path(logUri2).toUri.getPath)
      writeFile(log2, None,
        SparkListenerApplicationStart("app2", Some("app2-id"), 2L, "test", None),
        SparkListenerApplicationEnd(6L))

      updateAndCheck(provider) { list =>
        list.size should be(2)
      }

      // Remove dir2 while SHS is running
      Utils.deleteRecursively(dir2)

      // Next scan should not throw and should still list app1 from testDir
      updateAndCheck(provider) { list =>
        list.size should be(1)
        list.head.id should be("app1-id")
      }

      provider.stop()
    } finally {
      if (dir2.exists()) {
        Utils.deleteRecursively(dir2)
      }
    }
  }

  test("SPARK-55864: directory does not exist at startup but created later") {
    val dir2 = Utils.createTempDir(namePrefix = "logDir2")
    val dir2Path = dir2.getAbsolutePath
    Utils.deleteRecursively(dir2)

    try {
      val conf = createTestConf().set(HISTORY_LOG_DIR,
        s"${testDir.getAbsolutePath},${dir2Path}")
      val provider = new FsHistoryProvider(conf)

      val log1 = newLogFile("app1", None, inProgress = false)
      writeFile(log1, None,
        SparkListenerApplicationStart("app1", Some("app1-id"), 1L, "test", None),
        SparkListenerApplicationEnd(5L))

      // First scan: dir2 does not exist, but app1 from testDir should be listed
      updateAndCheck(provider) { list =>
        list.size should be(1)
        list.head.id should be("app1-id")
      }

      // Create dir2 and add a log file
      dir2.mkdirs()
      val logUri2 = SingleEventLogFileWriter.getLogPath(new File(dir2Path).toURI, "app2", None,
        None)
      val log2 = new File(new Path(logUri2).toUri.getPath)
      writeFile(log2, None,
        SparkListenerApplicationStart("app2", Some("app2-id"), 2L, "test", None),
        SparkListenerApplicationEnd(6L))

      // Next scan should pick up app2
      updateAndCheck(provider) { list =>
        list.size should be(2)
        list.map(_.id).toSet should be(Set("app1-id", "app2-id"))
      }

      provider.stop()
    } finally {
      if (new File(dir2Path).exists()) {
        Utils.deleteRecursively(new File(dir2Path))
      }
    }
  }

  test("SPARK-55864: directory temporarily inaccessible then recovers") {
    val dir2 = Utils.createTempDir(namePrefix = "logDir2")
    try {
      val conf = createTestConf().set(HISTORY_LOG_DIR,
        s"${testDir.getAbsolutePath},${dir2.getAbsolutePath}")
      val provider = new FsHistoryProvider(conf)

      val log1 = newLogFile("app1", None, inProgress = false)
      writeFile(log1, None,
        SparkListenerApplicationStart("app1", Some("app1-id"), 1L, "test", None),
        SparkListenerApplicationEnd(5L))
      val logUri2 = SingleEventLogFileWriter.getLogPath(dir2.toURI, "app2", None, None)
      val log2 = new File(new Path(logUri2).toUri.getPath)
      writeFile(log2, None,
        SparkListenerApplicationStart("app2", Some("app2-id"), 2L, "test", None),
        SparkListenerApplicationEnd(6L))

      updateAndCheck(provider) { list =>
        list.size should be(2)
      }

      // Make dir2 inaccessible by removing it
      val dir2Backup = Utils.createTempDir(namePrefix = "logDir2Backup")
      Utils.deleteRecursively(dir2Backup)
      assert(dir2.renameTo(dir2Backup))

      // Scan should still work for testDir
      updateAndCheck(provider) { list =>
        list.size should be(1)
        list.head.id should be("app1-id")
      }

      // Restore dir2
      assert(dir2Backup.renameTo(dir2))

      // Next scan should recover app2
      updateAndCheck(provider) { list =>
        list.size should be(2)
        list.map(_.id).toSet should be(Set("app1-id", "app2-id"))
      }

      provider.stop()
    } finally {
      if (dir2.exists()) {
        Utils.deleteRecursively(dir2)
      }
    }
  }

  test("SPARK-55864: all directories inaccessible does not crash") {
    val dir2 = Utils.createTempDir(namePrefix = "logDir2")
    try {
      val conf = createTestConf().set(HISTORY_LOG_DIR,
        s"${testDir.getAbsolutePath},${dir2.getAbsolutePath}")
      val provider = new FsHistoryProvider(conf)

      val log1 = newLogFile("app1", None, inProgress = false)
      writeFile(log1, None,
        SparkListenerApplicationStart("app1", Some("app1-id"), 1L, "test", None),
        SparkListenerApplicationEnd(5L))

      updateAndCheck(provider) { list =>
        list.size should be(1)
      }

      // Remove both directories
      val testDirBackup = Utils.createTempDir(namePrefix = "testDirBackup")
      Utils.deleteRecursively(testDirBackup)
      assert(testDir.renameTo(testDirBackup))
      Utils.deleteRecursively(dir2)

      try {
        // Should not throw
        provider.checkForLogs()
        // After all dirs gone, listing should return no apps
        provider.getListing().toSeq.size should be(0)
      } finally {
        // Always restore testDir so afterEach / subsequent tests are not affected
        assert(testDirBackup.renameTo(testDir))
      }
      provider.stop()
    } finally {
      if (dir2.exists()) {
        Utils.deleteRecursively(dir2)
      }
    }
  }

  test("SPARK-55864: config with empty entries between commas") {
    val dir2 = Utils.createTempDir(namePrefix = "logDir2")
    try {
      // "dir1,,dir2" - empty entry between commas
      val conf = createTestConf().set(HISTORY_LOG_DIR,
        s"${testDir.getAbsolutePath},,${dir2.getAbsolutePath}")
      val provider = new FsHistoryProvider(conf)

      val log1 = newLogFile("app1", None, inProgress = false)
      writeFile(log1, None,
        SparkListenerApplicationStart("app1", Some("app1-id"), 1L, "test", None),
        SparkListenerApplicationEnd(5L))
      val logUri2 = SingleEventLogFileWriter.getLogPath(dir2.toURI, "app2", None, None)
      val log2 = new File(new Path(logUri2).toUri.getPath)
      writeFile(log2, None,
        SparkListenerApplicationStart("app2", Some("app2-id"), 2L, "test", None),
        SparkListenerApplicationEnd(6L))

      updateAndCheck(provider) { list =>
        list.size should be(2)
        list.map(_.id).toSet should be(Set("app1-id", "app2-id"))
      }

      provider.stop()
    } finally {
      Utils.deleteRecursively(dir2)
    }
  }

  test("SPARK-55864: logDirectory.names count mismatch falls back to full paths") {
    val dir2 = Utils.createTempDir(namePrefix = "logDir2")
    try {
      val conf = createTestConf()
        .set(HISTORY_LOG_DIR,
          s"${testDir.getAbsolutePath},${dir2.getAbsolutePath}")
        .set(HISTORY_LOG_DIR_NAMES, "OnlyOneName")
      val provider = new FsHistoryProvider(conf)

      val log1 = newLogFile("app1", None, inProgress = false)
      writeFile(log1, None,
        SparkListenerApplicationStart("app1", Some("app1-id"), 1L, "test", None),
        SparkListenerApplicationEnd(5L))
      val logUri2 = SingleEventLogFileWriter.getLogPath(dir2.toURI, "app2", None, None)
      val log2 = new File(new Path(logUri2).toUri.getPath)
      writeFile(log2, None,
        SparkListenerApplicationStart("app2", Some("app2-id"), 2L, "test", None),
        SparkListenerApplicationEnd(6L))

      updateAndCheck(provider) { list =>
        list.size should be(2)
        // Names mismatch: should fall back to full paths
        val app1 = list.find(_.id == "app1-id").get
        val app2 = list.find(_.id == "app2-id").get
        app1.attempts.head.logSourceName should be(Some(testDir.getAbsolutePath))
        app2.attempts.head.logSourceName should be(Some(dir2.getAbsolutePath))
      }

      provider.stop()
    } finally {
      Utils.deleteRecursively(dir2)
    }
  }

  test("SPARK-56234: Skips scanning but on-demand loading still works") {
    withTempDir { dir =>
      val conf = createTestConf(true)
      conf.set(HISTORY_LOG_DIR, dir.getAbsolutePath)
      conf.set(SCAN_DISABLED_PATH_PATTERNS, Seq("file:.*"))
      conf.set(EVENT_LOG_ROLLING_ON_DEMAND_LOAD_ENABLED, true)
      val hadoopConf = SparkHadoopUtil.newConfiguration(conf)
      val provider = new FsHistoryProvider(conf)

      // Write a rolling event log
      val writer = new RollingEventLogFilesWriter("app1", None, dir.toURI, conf, hadoopConf)
      writer.start()
      writeEventsToRollingWriter(writer, Seq(
        SparkListenerApplicationStart("app1", Some("app1"), 0, "user", None),
        SparkListenerJobStart(1, 0, Seq.empty)), rollFile = false)
      writer.stop()

      // Scan should skip this directory -- listing remains empty
      provider.checkForLogs()
      assert(provider.getListing().length === 0)

      // On-demand loading should still work
      assert(provider.getAppUI("app1", None).isDefined)
      assert(provider.getListing().length === 1)

      // Metadata should be accurate (not dummy) since mergeApplicationListing runs
      // for scan-disabled directories
      val appInfo = provider.getListing().next()
      assert(appInfo.name === "app1")
      assert(appInfo.attempts.head.appSparkVersion !== "unknown")

      // Subsequent scan should NOT remove the on-demand loaded app (stale protection)
      provider.checkForLogs()
      assert(provider.getListing().length === 1)

      provider.stop()
    }
  }

  test("SPARK-56234: Scan disabled schemes do not affect directories with non-matching schemes") {
    withTempDir { dir =>
      val conf = createTestConf(true)
      conf.set(HISTORY_LOG_DIR, dir.getAbsolutePath)
      // Disable scanning for s3a/gs -- should not affect local file:// directories
      conf.set(SCAN_DISABLED_PATH_PATTERNS, Seq("s3a://.*", "gs://.*"))
      val provider = new FsHistoryProvider(conf)
      val hadoopConf = SparkHadoopUtil.newConfiguration(conf)

      val writer = new RollingEventLogFilesWriter("app1", None, dir.toURI, conf, hadoopConf)
      writer.start()
      writeEventsToRollingWriter(writer, Seq(
        SparkListenerApplicationStart("app1", Some("app1"), 0, "user", None),
        SparkListenerJobStart(1, 0, Seq.empty)), rollFile = false)
      writer.stop()

      // file:// scheme is not disabled, so scanning should work normally
      provider.checkForLogs()
      assert(provider.getListing().length === 1)

      provider.stop()
    }
  }

  test("SPARK-56234: Scan disabled with empty config does not disable any scheme") {
    withTempDir { dir =>
      val conf = createTestConf(true)
      conf.set(HISTORY_LOG_DIR, dir.getAbsolutePath)
      conf.set(SCAN_DISABLED_PATH_PATTERNS, Seq.empty[String])
      val provider = new FsHistoryProvider(conf)
      val hadoopConf = SparkHadoopUtil.newConfiguration(conf)

      val writer = new RollingEventLogFilesWriter("app1", None, dir.toURI, conf, hadoopConf)
      writer.start()
      writeEventsToRollingWriter(writer, Seq(
        SparkListenerApplicationStart("app1", Some("app1"), 0, "user", None),
        SparkListenerJobStart(1, 0, Seq.empty)), rollFile = false)
      writer.stop()

      provider.checkForLogs()
      assert(provider.getListing().length === 1)

      provider.stop()
    }
  }

  test("SPARK-56234: On-demand loading populates accurate metadata via mergeApplicationListing") {
    withTempDir { dir =>
      val conf = createTestConf(true)
      conf.set(HISTORY_LOG_DIR, dir.getAbsolutePath)
      conf.set(SCAN_DISABLED_PATH_PATTERNS, Seq("file:.*"))
      conf.set(EVENT_LOG_ROLLING_ON_DEMAND_LOAD_ENABLED, true)
      val hadoopConf = SparkHadoopUtil.newConfiguration(conf)
      val provider = new FsHistoryProvider(conf)

      val writer = new RollingEventLogFilesWriter("app1", None, dir.toURI, conf, hadoopConf)
      writer.start()
      writeEventsToRollingWriter(writer, Seq(
        SparkListenerApplicationStart("app1", Some("app1"), 1000, "testuser", None),
        SparkListenerJobStart(1, 0, Seq.empty),
        SparkListenerApplicationEnd(5000)), rollFile = false)
      writer.stop()

      // On-demand load without prior scan
      assert(provider.getAppUI("app1", None).isDefined)

      // Listing should have accurate metadata from mergeApplicationListing,
      // not dummy values (sparkVersion="unknown", sparkUser="spark", etc.)
      val appInfo = provider.getListing().next()
      assert(appInfo.name === "app1")
      assert(appInfo.attempts.head.appSparkVersion !== "unknown")
      assert(appInfo.attempts.head.sparkUser === "testuser")
      assert(appInfo.attempts.head.completed)
      assert(appInfo.attempts.head.duration > 0)

      provider.stop()
    }
  }

  test("SPARK-56234: Scan disabled by path pattern skips matching directories") {
    val dir2 = Utils.createTempDir(namePrefix = "logDir2")
    try {
      val conf = createTestConf(true)
      conf.set(HISTORY_LOG_DIR, s"${testDir.getAbsolutePath},${dir2.getAbsolutePath}")
      conf.set(SCAN_DISABLED_PATH_PATTERNS, Seq(s".*${dir2.getName}"))
      conf.set(EVENT_LOG_ROLLING_ON_DEMAND_LOAD_ENABLED, true)
      val hadoopConf = SparkHadoopUtil.newConfiguration(conf)
      val provider = new FsHistoryProvider(conf)

      // Write app in active dir (scan enabled)
      val writer1 = new RollingEventLogFilesWriter(
        "app1", None, testDir.toURI, conf, hadoopConf)
      writer1.start()
      writeEventsToRollingWriter(writer1, Seq(
        SparkListenerApplicationStart("app1", Some("app1"), 0, "user", None),
        SparkListenerJobStart(1, 0, Seq.empty)), rollFile = false)
      writer1.stop()

      // Write app in archive dir (scan disabled)
      val writer2 = new RollingEventLogFilesWriter(
        "app2", None, dir2.toURI, conf, hadoopConf)
      writer2.start()
      writeEventsToRollingWriter(writer2, Seq(
        SparkListenerApplicationStart("app2", Some("app2"), 0, "user", None),
        SparkListenerJobStart(2, 0, Seq.empty)), rollFile = false)
      writer2.stop()

      // Only app1 should be discovered by scan
      provider.checkForLogs()
      val listing = provider.getListing().toSeq
      assert(listing.size === 1)
      assert(listing.head.id === "app1")

      // app2 should be loadable on demand
      assert(provider.getAppUI("app2", None).isDefined)
      assert(provider.getListing().toSeq.size === 2)

      provider.stop()
    } finally {
      Utils.deleteRecursively(dir2)
    }
  }

  test("SPARK-62786: release the memory of a hybrid store that fails to switch to the disk store") {
    withTempDir { storeDir =>
      val logSizes = Seq("app1", "app2").map { appId =>
        val log = newLogFile(appId, None, inProgress = false)
        writeFile(log, None,
          SparkListenerApplicationStart(appId, Some(appId), 1L, "test", None),
          SparkListenerApplicationEnd(5L))
        log.length()
      }
      // The memory limit fits the in-memory store of one app (half the size of its log).
      val conf = createTestConf(useHybridStore = true)
        .set(LOCAL_STORE_DIR, storeDir.getAbsolutePath())
        .set(MAX_IN_MEMORY_STORE_USAGE, logSizes.max / 2)
      val provider = new FsHistoryProvider(conf)
      try {
        provider.checkForLogs()
        // A file at the store path of app1 makes the switch fail to move the store into place.
        val extension = if (diskBackend == HybridStoreDiskBackend.LEVELDB) "ldb" else "rdb"
        createEmptyFile(new File(storeDir, s"apps/app1.$extension"))

        val ui1 = provider.getAppUI("app1", None).get
        // Closing the store waits for the switch, which leaves the store of app1 in memory.
        provider.onUIDetached("app1", None, ui1.ui)
        assert(ui1.ui.store.store.asInstanceOf[HybridStore].getStore().isInstanceOf[InMemoryStore])

        val ui2 = provider.getAppUI("app2", None).get
        assert(ui2.ui.store.store.isInstanceOf[HybridStore])
      } finally {
        provider.stop()
      }
    }
  }

  test("SPARK-62786: closing a hybrid store again keeps the memory of a newer one leased") {
    withTempDir { storeDir =>
      val logSizes = Seq("app1", "app2").map { appId =>
        val log = newLogFile(appId, None, inProgress = false)
        writeFile(log, None,
          SparkListenerApplicationStart(appId, Some(appId), 1L, "test", None),
          SparkListenerApplicationEnd(5L))
        log.length()
      }
      // The memory limit fits the in-memory store of one app (half the size of its log).
      val conf = createTestConf(useHybridStore = true)
        .set(LOCAL_STORE_DIR, storeDir.getAbsolutePath())
        .set(MAX_IN_MEMORY_STORE_USAGE, logSizes.max / 2)
      val provider = new FsHistoryProvider(conf)
      try {
        provider.checkForLogs()
        // A file at the store path of app1 keeps every store of app1 in memory.
        val extension = if (diskBackend == HybridStoreDiskBackend.LEVELDB) "ldb" else "rdb"
        createEmptyFile(new File(storeDir, s"apps/app1.$extension"))

        val oldUI = provider.getAppUI("app1", None).get
        provider.onUIDetached("app1", None, oldUI.ui)
        val newUI = provider.getAppUI("app1", None).get
        assert(newUI.ui.store.store.isInstanceOf[HybridStore])
        // invalidateUI can close the old store again after the app is loaded again.
        oldUI.ui.store.close()

        val ui2 = provider.getAppUI("app2", None).get
        assert(!ui2.ui.store.store.isInstanceOf[HybridStore])
      } finally {
        provider.stop()
      }
    }
  }

  /** A provider that can run a function after the next replay of an event log for a UI. */
  private class UILoadTestProvider(conf: SparkConf, val clock: ManualClock)
    extends FsHistoryProvider(conf, clock) {

    var afterReplay: () => Unit = () => ()

    private[spark] override def rebuildAppStore(
        store: KVStore,
        reader: EventLogFileReader,
        lastUpdated: Long): Unit = {
      super.rebuildAppStore(store, reader, lastUpdated)
      val fn = afterReplay
      afterReplay = () => ()
      fn()
    }
  }

  /** Runs `body` with a provider that uses the given type of store, and the store directory. */
  private def withUILoadTestProvider(
      storeType: String,
      updateConf: SparkConf => SparkConf = identity)(
      body: (UILoadTestProvider, File) => Unit): Unit = {
    withTempDir { storeDir =>
      val conf = createTestConf(
        inMemory = storeType == "in-memory", useHybridStore = storeType == "hybrid")
      if (storeType != "in-memory") {
        conf.set(LOCAL_STORE_DIR, storeDir.getAbsolutePath)
      }
      val provider = new UILoadTestProvider(updateConf(conf), new ManualClock(1L))
      try {
        body(provider, storeDir)
      } finally {
        provider.stop()
      }
    }
  }

  private def newTestCache(
      provider: FsHistoryProvider,
      onLoad: () => Unit = () => ()): ApplicationCache = {
    new ApplicationCache(new ApplicationCacheOperations {
      override def getAppUI(appId: String, attemptId: Option[String]): Option[LoadedAppUI] = {
        onLoad()
        provider.getAppUI(appId, attemptId)
      }
      override def attachSparkUI(
          appId: String, attemptId: Option[String], ui: SparkUI, completed: Boolean): Unit = {}
      override def detachSparkUI(appId: String, attemptId: Option[String], ui: SparkUI): Unit =
        provider.onUIDetached(appId, attemptId, ui)
    }, 1, new ManualClock())
  }

  /** Runs `hook` when `body` loads a UI, after the app store is opened. */
  private def withUISetupHook[T](hook: => Unit)(body: => T): T = {
    var result: Option[T] = None
    withTempDir { dir =>
      val services = new File(dir, "META-INF/services")
      assert(services.mkdirs())
      Files.write(new File(services, classOf[AppHistoryServerPlugin].getName).toPath,
        classOf[UISetupHookPlugin].getName.getBytes(StandardCharsets.UTF_8))
      Utils.tryWithResource(new URLClassLoader(
          Array(dir.toURI.toURL), Utils.getContextOrSparkClassLoader)) { loader =>
        UISetupHookPlugin.hook = () => hook
        try {
          result = Some(Utils.withContextClassLoader(loader)(body))
        } finally {
          UISetupHookPlugin.hook = () => ()
        }
      }
    }
    result.get
  }

  private def writeInProgressLog(appId: String, events: SparkListenerEvent*): File = {
    val log = newLogFile(appId, None, inProgress = true)
    writeFile(log, None,
      SparkListenerApplicationStart(appId, Some(appId), 1L, "test", None) +: events: _*)
    log
  }

  private def writeCompletedLog(appId: String): Unit = {
    writeFile(newLogFile(appId, None, inProgress = false), None,
      SparkListenerApplicationStart(appId, Some(appId), 1L, "test", None),
      SparkListenerApplicationEnd(5L))
  }

  /** Replaces the in-progress log of an app with the log of the completed app. */
  private def completeLog(appId: String, inProgressLog: File): Unit = {
    writeCompletedLog(appId)
    assert(inProgressLog.delete())
  }

  private def appStoreExists(storeDir: File, appId: String): Boolean = {
    Option(new File(storeDir, "apps").list()).exists(_.exists(_.startsWith(appId)))
  }

  private def showsCompletedApp(ui: LoadedAppUI): Boolean = {
    ui.ui.store.applicationInfo().attempts.head.completed
  }

  private class SafeModeTestProvider(conf: SparkConf, clock: Clock)
    extends FsHistoryProvider(conf, clock) {

    @volatile var inSafeMode = true

    // Skip initialization so that we can manually start the safe mode check thread.
    private[history] override def initialize(): Thread = null

    private[history] override def isFsInSafeMode(): Boolean = inSafeMode

  }

}

/** Runs `UISetupHookPlugin.hook` when a UI is created. See `withUISetupHook`. */
class UISetupHookPlugin extends AppHistoryServerPlugin {
  override def createListeners(conf: SparkConf, store: ElementTrackingStore): Seq[SparkListener] =
    Nil

  override def setupUI(ui: SparkUI): Unit = UISetupHookPlugin.hook()
}

object UISetupHookPlugin {
  @volatile var hook: () => Unit = () => ()
}

class TestGroupsMappingProvider extends GroupMappingServiceProvider {
  private val mappings = Map(
    "user3" -> "group1",
    "user4" -> "group1",
    "user5" -> "group")

  override def getGroups(username: String): Set[String] = {
    mappings.get(username).map(Set(_)).getOrElse(Set.empty)
  }
}

@ExtendedLevelDBTest
class LevelDBBackendFsHistoryProviderSuite extends FsHistoryProviderSuite {
  override protected def diskBackend: HybridStoreDiskBackend.Value =
    HybridStoreDiskBackend.LEVELDB
}

@ExtendedLevelDBTest
class LevelDBBackendWithProtobufSerializerSuite extends LevelDBBackendFsHistoryProviderSuite {
  override protected def serializer: LocalStoreSerializer.Value = LocalStoreSerializer.PROTOBUF
}

class RocksDBBackendFsHistoryProviderSuite extends FsHistoryProviderSuite {
  override protected def diskBackend: HybridStoreDiskBackend.Value =
    HybridStoreDiskBackend.ROCKSDB
}

class RocksDBBackendWithProtobufSerializerSuite extends RocksDBBackendFsHistoryProviderSuite {
  override protected def serializer: LocalStoreSerializer.Value = LocalStoreSerializer.PROTOBUF
}
