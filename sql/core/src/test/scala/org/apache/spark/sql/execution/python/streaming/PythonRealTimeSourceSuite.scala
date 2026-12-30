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

package org.apache.spark.sql.execution.python.streaming

import java.io.{ByteArrayOutputStream, DataInputStream, File, OutputStream, PrintStream}
import java.nio.channels.Channels
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.util.{Collections, IdentityHashMap, UUID}
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicReference

import scala.collection.mutable
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Try
import scala.util.control.NonFatal

import org.json4s.JString
import org.json4s.jackson.JsonMethods.parse
import org.mockito.Mockito._

import org.apache.spark.{SparkConf, SparkException, SparkThrowable, SparkUnsupportedOperationException, TaskContext}
import org.apache.spark.api.python.{PythonFunction, PythonUtils, PythonWorker, PythonWorkerFactory, PythonWorkerUtils}
import org.apache.spark.rdd.BlockRDD
import org.apache.spark.sql.{DataFrame, ForeachWriter, Row}
import org.apache.spark.sql.IntegratedUDFTestUtils.{createUserDefinedPythonDataSource, shouldTestPandasUDFs, TestPythonUDF}
import org.apache.spark.sql.catalyst.expressions.{JsonToStructs, Literal, ScalaUDF}
import org.apache.spark.sql.catalyst.expressions.json.StructsToJsonEvaluator
import org.apache.spark.sql.catalyst.expressions.objects.Invoke
import org.apache.spark.sql.catalyst.optimizer.BuildRight
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.streaming.StreamingRelationV2
import org.apache.spark.sql.connector.read.streaming.{AcceptsLatestSeenOffset, PartitionOffset, ReadLimit, SupportsAdmissionControl, SupportsRealTimeMode, SupportsTriggerAvailableNow}
import org.apache.spark.sql.execution.GenerateExec
import org.apache.spark.sql.execution.aggregate.{HashAggregateExec, SortAggregateExec}
import org.apache.spark.sql.execution.datasources.v2.{DataSourceRDD, LowLatencyClock, LowLatencyReaderFactoryWrap, RealTimeBatchReaderWrap, RealTimeStreamScanExec, SupportsRealTimeBatchRead}
import org.apache.spark.sql.execution.datasources.v2.python._
import org.apache.spark.sql.execution.joins.BroadcastHashJoinExec
import org.apache.spark.sql.execution.python.PythonDataSourceSuiteBase
import org.apache.spark.sql.execution.streaming.RealTimeTrigger
import org.apache.spark.sql.execution.streaming.checkpointing.{CommitLog, OffsetSeqLog}
import org.apache.spark.sql.execution.streaming.runtime.{AsyncProgressTrackingMicroBatchExecution, StreamingQueryWrapper}
import org.apache.spark.sql.execution.streaming.state.{FailureInjectionCheckpointFileManager, FailureInjectionFileSystem, RocksDBStateStoreProvider}
import org.apache.spark.sql.functions.{broadcast, concat, from_json, lit, max, struct, to_json, udf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.PartitionOffsetWithIndex
import org.apache.spark.sql.streaming.{StreamingQuery, StreamingQueryException, StreamingQueryListener, StreamingQueryProgress, Trigger}
import org.apache.spark.sql.types.{ObjectType, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.storage.{LogBlockType, PythonWorkerLogBlockId, PythonWorkerLogLine}
import org.apache.spark.util.{Clock, CollectionAccumulator, ManualClock, SystemClock, UninterruptibleThread, Utils}

private object PythonRealTimeSinkGate {
  @volatile var firstRow = new CountDownLatch(1)
  @volatile var release = new CountDownLatch(1)
}

class PythonRealTimeSourceSuite extends PythonDataSourceSuiteBase {
  import testImplicits._

  override def sparkConf: SparkConf = super.sparkConf.set("spark.task.maxFailures", "1")

  private def assertUnconsumed(error: Throwable): Unit = {
    val seen = scala.collection.mutable.HashSet.empty[Throwable]
    def causes(t: Throwable): Seq[Throwable] = {
      if (!seen.add(t)) Seq.empty else Seq(t) ++
        Option(t.getCause).toSeq.flatMap(causes) ++ t.getSuppressed.toSeq.flatMap(causes)
    }
    val message = "Cannot complete real-time source partition 0 because its consumer left a " +
      "source row unread. The completed source offset will not be reported."
    val unread = causes(error).collectFirst {
      case e: SparkException
          if e.getCondition == "INTERNAL_ERROR" &&
            e.getMessageParameters.get("message") == message => e
    }
    assert(unread.nonEmpty, error.toString)
    checkError(
      exception = unread.get,
      condition = "INTERNAL_ERROR",
      sqlState = Some("XX000"),
      parameters = Map("message" -> message))
  }

  // LowLatencyClock is global, and a suite that ran earlier in this JVM can leave a manual clock
  // that never reaches a real-time batch deadline. Run each test on a real clock and restore the
  // clock that the test found.
  private var clockBeforeTest: Clock = _

  override def beforeEach(): Unit = {
    super.beforeEach()
    clockBeforeTest = LowLatencyClock.getClock
    LowLatencyClock.setClock(new SystemClock)
  }

  override def afterEach(): Unit = {
    try LowLatencyClock.setClock(clockBeforeTest) finally super.afterEach()
  }

  private val sourceName = "FinitePythonSource"
  private val sourceScript = s"""
    |import time
    |from pyspark.sql.datasource import DataSource, DataSourceStreamReader, InputPartition
    |from pyspark.sql.streaming.datasource import SupportsRealTimeMode
    |
    |class Reader(DataSourceStreamReader, SupportsRealTimeMode):
    |    def __init__(self, options):
    |        self.options = options
    |    def initialOffset(self):
    |        return {"0": 0}
    |    def read(self, partition):
    |        raise AssertionError("Use the real-time batch reader")
    |    def planInputPartitions(self, start):
    |        if start["0"] >= int(self.options.get("end", "3")):
    |            return []
    |        return [InputPartition(start["0"])]
    |    def open(self, partition):
    |        start = partition.value
    |        self.start = start
    |        self.polled = False
    |        self.idle = self.options.get("idle", "false") == "true"
    |    def poll(self, timeout):
    |        if self.polled and self.options.get("idleafter", "false") == "true":
    |            time.sleep(min(timeout, 0.01))
    |            return iter([]), self.start + 3
    |        if self.idle:
    |            self.idle = False
    |            time.sleep(0.02)
    |            return iter([]), self.start
    |        assert timeout <= float(self.options.get("maxpolltimeout", "1"))
    |        assert not self.polled, "A second poll was admitted"
    |        self.polled = True
    |        path = self.options.get("pollpath")
    |        if path:
    |            with open(path, "a") as f:
    |                f.write("poll" + chr(10))
    |        time.sleep(0.02)
    |        return iter([(self.start + i,) for i in (1, 2, 3)]), self.start + 3
    |
    |class $sourceName(DataSource):
    |    def schema(self):
    |        return "id INT"
    |    def streamReader(self, schema):
    |        return Reader(self.options)
    |""".stripMargin

  private def registerSource(script: String = sourceScript) = {
    assume(shouldTestPandasUDFs)
    val source = createUserDefinedPythonDataSource(sourceName, script)
    spark.dataSource.registerPython(sourceName, source)
    source
  }

  Seq((0, true), (1, true), (0, false)).foreach { case (ownerIndex, enabled) =>
    test(s"RTM output capture uses owner session $ownerIndex with logging=$enabled") {
      checkOutputCapture(ownerIndex, enabled)
    }
  }

  Seq((false, true), (true, false), (true, true)).foreach { case (creator, consumer) =>
    test(s"RTM output capture reused view creator=$creator consumer=$consumer") {
      checkOutputCapture(1, consumer, Some(creator), snapshot = creator && consumer)
    }
  }

  Seq((false, false), (false, true), (true, true)).foreach { case (enabled, function) =>
    test(s"RTM output capture stale environment enabled=$enabled function=$function") {
      checkOutputCapture(1, enabled, staleFunction = function)
    }
  }

  test("RTM output capture preserves legacy simple-worker parent inheritance") {
    assume(shouldTestPandasUDFs)
    val expected = Option(System.getenv("PYSPARK_SPARK_SESSION_UUID")).getOrElse("absent")
    sys.env.get("B1_EXPECTED_PARENT_UUID").foreach(seed => assert(expected == seed))
    val directory = Utils.createTempDir()
    Utils.tryWithSafeFinally {
      Files.writeString(new File(directory, "capture_parent_probe.py").toPath,
        """import os
          |from pyspark.serializers import write_with_length
          |from pyspark.worker_util import get_sock_file_to_executor
          |with get_sock_file_to_executor(timeout=None) as stream:
          |    value = os.environ.get("PYSPARK_SPARK_SESSION_UUID", "absent")
          |    write_with_length(value.encode("utf-8"), stream)
          |    stream.flush()
          |""".stripMargin)
      val environment = Map("PYTHONPATH" -> PythonUtils.mergePythonPaths(
        directory.getCanonicalPath,
        getWorkspaceFilePath("python").toFile.getCanonicalPath,
        getWorkspaceFilePath("python", "lib", PythonUtils.PY4J_ZIP_NAME).toFile.getCanonicalPath),
        "SPARK_PYTHON_RUNTIME" -> "PYTHON_WORKER")
      val python = org.apache.spark.sql.IntegratedUDFTestUtils.pythonExec
      Seq(4, 5).foreach { arity =>
        val factory = if (arity == 4) {
          new PythonWorkerFactory(python, "capture_parent_probe", environment, false)
        } else {
          new PythonWorkerFactory(
            python, "capture_parent_probe", "pyspark.daemon", environment, false)
        }
        withOwnedFactoryMonitor(factory) {
          val (worker, _) = factory.createSimpleWorker(blockingMode = true)
          Utils.tryWithSafeFinally {
            val reply = new AtomicReference[Either[Throwable, String]]()
            val reader = new Thread(() => {
              try {
                val input = new DataInputStream(Channels.newInputStream(worker.channel))
                reply.set(Right(new String(PythonWorkerUtils.readBytes(input),
                  StandardCharsets.UTF_8)))
              } catch {
                case error: Throwable => reply.set(Left(error))
              }
            }, "RTM legacy parent reply")
            reader.setDaemon(true)
            val observed = Utils.tryWithSafeFinally {
              reader.start()
              reader.join(10000L)
              assert(!reader.isAlive, "Legacy worker reply exceeded ten seconds")
              reply.get() match {
                case Right(value) => value
                case Left(error) => throw error
              }
            } {
              // SocketChannel.close also unblocks Unix-domain reads; SO_TIMEOUT does not.
              Utils.tryWithSafeFinally(worker.stop()) {
                reader.join(5000L)
                assert(!reader.isAlive, "Legacy reply reader did not terminate after close")
              }
            }
            assert(observed == expected)
            logInfo(s"RTM output capture legacy constructor=$arity parent=$observed")
          } {
            factory.stopWorker(worker)
          }
        }
      }
      waitForTasksToFinish()
    } {
      Utils.deleteRecursively(directory)
    }
  }

  test("RTM output capture preserves a rejected mixed block during cleanup") {
    assume(shouldTestPandasUDFs)
    val error = intercept[org.scalatest.exceptions.TestFailedException] {
      checkOutputCapture(0, enabled = true, mixedSample = true)
    }
    assert(error.message.exists(_.contains("Mixed records in fixture block")))
    assert(error.getSuppressed.isEmpty, "Verified-block cleanup and mixed-block survival must pass")
  }

  private def withOwnedFactoryMonitor(factory: PythonWorkerFactory)(body: => Unit): Unit = {
    var monitors = List.empty[Thread]
    def joinMonitors(remaining: List[Thread]): Unit = remaining match {
      case monitor :: rest =>
        Utils.tryWithSafeFinally {
          monitor.join(5000L)
          assert(!monitor.isAlive, "Owned factory monitor did not terminate")
          logInfo(s"RTM fixture terminated monitor identity=${System.identityHashCode(monitor)}")
        } {
          joinMonitors(rest)
        }
      case Nil =>
    }
    Utils.tryWithSafeFinally {
      // The inner monitor retains its factory. Match that object, never a shared thread name.
      Thread.getAllStackTraces.keySet().asScala.foreach { thread =>
        val isMonitor =
          thread.getClass.getName == classOf[PythonWorkerFactory].getName + "$MonitorThread"
        if (isMonitor && thread.getClass.getDeclaredFields.exists { field =>
            if (field.getType == classOf[PythonWorkerFactory]) {
              field.setAccessible(true)
              field.get(thread) eq factory
            } else false
          }) {
          monitors = thread :: monitors
        }
      }
      assert(monitors.size == 1, "Expected exactly one monitor owned by this factory")
      body
    } {
      Utils.tryWithSafeFinally(factory.stop()) {
        monitors.foreach(_.interrupt())
        joinMonitors(monitors)
      }
    }
  }

  private def taggedWorkerLogs(sessionId: String, tag: String): Seq[String] = {
    val sc = spark.sparkContext
    val blocks = sc.env.blockManager.master.getMatchingBlockIds(
      id => id.isInstanceOf[PythonWorkerLogBlockId] &&
        id.asInstanceOf[PythonWorkerLogBlockId].sessionId == sessionId,
      askStorageEndpoints = true)
    new BlockRDD[PythonWorkerLogLine](sc, blocks.toArray).map(_.message).collect().toSeq
      .filter(_.contains(tag))
  }

  private def checkOutputCapture(
      ownerIndex: Int,
      enabled: Boolean,
      creatorLogging: Option[Boolean] = None,
      snapshot: Boolean = false,
      staleFunction: Boolean = false,
      mixedSample: Boolean = false): Unit = {
    assume(shouldTestPandasUDFs)
    val sessions = Seq(spark.newSession(), spark.newSession())
    val owner = sessions(ownerIndex)
    val other = sessions(1 - ownerIndex)
    val creator = if (creatorLogging.isDefined) other else owner
    val viewName = s"rtm_capture_${UUID.randomUUID().toString.replace("-", "")}"
    val functionUUID = UUID.randomUUID().toString
    val parentUUID = Option(System.getenv("PYSPARK_SPARK_SESSION_UUID"))
    sys.env.get("B1_EXPECTED_PARENT_UUID").foreach { seed =>
      assert(parentUUID.getOrElse("absent") == seed)
    }
    logInfo(s"RTM output capture parent=${parentUUID.getOrElse("absent")} " +
      s"functionSeeded=$staleFunction enabled=$enabled")
    val tag = s"rtm-output-${UUID.randomUUID()}"
    val name = "OutputCaptureRealTimeSource"
    val script = s"""
      |import logging
      |import os
      |import sys
      |import time
      |from pyspark.sql.datasource import DataSource, DataSourceStreamReader, InputPartition
      |from pyspark.sql.streaming.datasource import SupportsRealTimeMode
      |
      |def emit(stage, events):
      |    if os.environ.get("SPARK_PYTHON_STREAMING_SOURCE_ROLE") == "executor":
      |        with open(os.path.join(events, str(os.getpid())), "a") as output:
      |            output.write(stage + chr(10))
      |        prefix = "$tag " + str(os.getpid()) + " " + stage
      |        print(prefix + " stdout", flush=True)
      |        print(prefix + " stderr", file=sys.stderr, flush=True)
      |        logging.getLogger("rtm_output_capture").warning(prefix + " warning")
      |
      |class Reader(DataSourceStreamReader, SupportsRealTimeMode):
      |    def __init__(self, options):
      |        self.events = options["events"]
      |        self.snapshot = options.get("snapshot", "false") == "true"
      |        emit("reader", self.events)
      |    def initialOffset(self):
      |        return {"0": 0}
      |    def planInputPartitions(self, start):
      |        return [InputPartition(start["0"])] if start["0"] < 2 else []
      |    def open(self, partition):
      |        self.position = partition.value
      |        self.start = partition.value
      |        emit("open", self.events)
      |    def poll(self, timeout):
      |        if self.snapshot and self.start == 0 and self.position == 1:
      |            time.sleep(min(timeout, 0.01))
      |            return iter([]), self.position
      |        if self.position >= 2:
      |            time.sleep(min(timeout, 0.01))
      |            return iter([]), self.position
      |        self.position += 1
      |        emit("poll" + str(self.position), self.events)
      |        if self.snapshot and self.position == 1:
      |            with open(os.path.join(self.events, "first-poll"), "w") as output:
      |                output.write(str(os.getpid()))
      |            deadline = time.monotonic() + 30
      |            while not os.path.exists(os.path.join(self.events, "release-second")):
      |                if time.monotonic() >= deadline:
      |                    raise ValueError("Timed out waiting for the snapshot test signal")
      |                time.sleep(0.01)
      |        row = (self.position,
      |               os.environ.get("PYSPARK_SPARK_SESSION_UUID", "missing"),
      |               os.environ.get("SPARK_JOB_ARTIFACT_UUID", "missing"), str(os.getpid()))
      |        return iter([row]), self.position
      |    def close(self):
      |        emit("close", self.events)
      |
      |class $name(DataSource):
      |    def __setstate__(self, state):
      |        self.__dict__.update(state)
      |        emit("deserialize", self.options["events"])
      |    def schema(self):
      |        return "id INT, logging_uuid STRING, artifact_uuid STRING, worker_pid STRING"
      |    def streamReader(self, schema):
      |        return Reader(self.options)
      |""".stripMargin
    sessions.foreach { session =>
      session.conf.set(SQLConf.PYTHON_WORKER_LOGGING_ENABLED.key, "true")
      session.conf.set(SQLConf.ARTIFACTS_SESSION_ISOLATION_ENABLED.key, "true")
      session.conf.set(SQLConf.STREAMING_PROPAGATE_ARTIFACT_STATE_ENABLED.key, "true")
      session.conf.set(SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key, "1000ms")
      session.conf.set(SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key, "0ms")
      session.conf.set(
        SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key,
        "false")
    }
    owner.conf.set(SQLConf.PYTHON_WORKER_LOGGING_ENABLED.key, enabled.toString)
    creatorLogging.foreach(value => creator.conf.set(
      SQLConf.PYTHON_WORKER_LOGGING_ENABLED.key, value.toString))
    val source = createUserDefinedPythonDataSource(name, script)
    if (staleFunction) source.dataSourceCls.envVars.put("PYSPARK_SPARK_SESSION_UUID", functionUUID)
    creator.dataSource.registerPython(name, source)
    val seen = spark.sparkContext.collectionAccumulator[String]
    val blockManager = spark.sparkContext.env.blockManager
    def workerLogBlocks(): Set[PythonWorkerLogBlockId] =
      blockManager.master.getMatchingBlockIds(_.isInstanceOf[PythonWorkerLogBlockId],
        askStorageEndpoints = true).map(_.asInstanceOf[PythonWorkerLogBlockId]).toSet
    val unrelatedTag = s"unrelated-${UUID.randomUUID()}"
    val unrelatedBlock = PythonWorkerLogBlockId(System.currentTimeMillis(),
      blockManager.executorId, parentUUID.getOrElse(owner.sessionUUID), unrelatedTag)
    val unrelatedLine = PythonWorkerLogLine(System.currentTimeMillis(), 0L,
      s"""{"level":"INFO","msg":"$unrelatedTag"}""")
    val previousBlocks = workerLogBlocks() + unrelatedBlock
    val ownedBlocks = mutable.Set.empty[PythonWorkerLogBlockId]
    var sentinelInstalled = false
    var mixedBlock: Option[(PythonWorkerLogBlockId, Seq[PythonWorkerLogLine])] = None
    // Try every cleanup action while retaining the first failure and suppressing later ones.
    def cleanupAll(actions: (() => Unit)*): Unit = {
      actions.headOption.foreach { action =>
        Utils.tryWithSafeFinally(action()) { cleanupAll(actions.tail: _*) }
      }
    }
    val rawOutput = new ByteArrayOutputStream()
    val previousErr = System.err
    // Observe real worker redirection, retaining the normal process output and restoring it.
    val observedErr = new PrintStream(new OutputStream {
      override def write(value: Int): Unit = {
        previousErr.write(value)
        rawOutput.write(value)
      }
      override def write(bytes: Array[Byte], offset: Int, length: Int): Unit = {
        previousErr.write(bytes, offset, length)
        rawOutput.write(bytes, offset, length)
      }
      override def flush(): Unit = previousErr.flush()
    }, true, StandardCharsets.UTF_8)
    System.setErr(observedErr)
    Utils.tryWithSafeFinally {
      val writer = blockManager.getLogBlockWriter(LogBlockType.PYTHON_WORKER)
      Utils.tryWithSafeFinally {
        writer.writeLog(unrelatedLine)
        writer.save(unrelatedBlock)
        sentinelInstalled = true
      } {
        writer.close()
      }
      assert(workerLogBlocks().contains(unrelatedBlock))
      val dir = Utils.createTempDir()
      Utils.tryWithSafeFinally {
        val checkpoint = new File(dir, "checkpoint").getCanonicalPath
        val events = Files.createDirectory(new File(dir, "events").toPath)
        // load() must resolve under the DataFrame's owner even when another session is active.
        val producer = other.withActive {
          creator.readStream.format(name).option("events", events.toString)
            .option("snapshot", snapshot.toString).load()
        }
        val input = if (creatorLogging.isDefined) {
          producer.createGlobalTempView(viewName)
          val consumer = other.withActive { owner.readStream.table(s"global_temp.$viewName") }
          val original = producer.queryExecution.analyzed.collect {
            case relation: StreamingRelationV2 => relation
          }.head
          val reused = consumer.queryExecution.analyzed.collect {
            case relation: StreamingRelationV2 => relation
          }.head
          assert(reused.table eq original.table)
          assert(reused.source.get eq original.source.get)
          consumer
        } else producer
        var cloneId: String = null
        val query = other.withActive {
          input.writeStream.outputMode("update").option("checkpointLocation", checkpoint)
            .option("mode", "atLeastOnce")
            .foreach(new ForeachWriter[Row] {
              override def open(partitionId: Long, epochId: Long): Boolean = true
              override def process(row: Row): Unit = seen.add(row.mkString("|"))
              override def close(errorOrNull: Throwable): Unit = {}
            }).trigger(RealTimeTrigger("1 second")).start()
        }
        Utils.tryWithSafeFinally {
          def awaitHealthyQuery(waitTime: FiniteDuration)(check: => Unit): Unit = {
            eventually(timeout(waitTime), interval(100.millis)) {
              if (query.exception.isEmpty) check
            }
            query.exception.foreach(throw _)
          }
          val execution = query.asInstanceOf[StreamingQueryWrapper].streamingQuery
          assert(execution.sparkSession eq owner)
          val cloneSession = execution.sparkSessionForStream
          cloneId = cloneSession.sessionUUID
          assert(cloneId != owner.sessionUUID)
          val commits = new CommitLog(owner, new File(checkpoint, "commits").getCanonicalPath)
          val offsets = new OffsetSeqLog(owner, new File(checkpoint, "offsets").getCanonicalPath)
          if (snapshot) {
            awaitHealthyQuery(30.seconds) { assert(Files.exists(events.resolve("first-poll"))) }
            owner.conf.set(SQLConf.PYTHON_WORKER_LOGGING_ENABLED.key, "false")
            logInfo("RTM output capture changed consumer logging after first executor callback")
            Files.writeString(events.resolve("release-second"), "continue")
          }
          awaitHealthyQuery(45.seconds) {
            val loggingId = if (enabled) owner.sessionUUID else "missing"
            val rows = seen.value.asScala.toSeq.map(_.split("\\|").toSeq)
            assert(rows.map(_.head).sorted == Seq("1", "2"))
            assert(rows.forall(_.slice(1, 3) == Seq(loggingId, cloneId)))
            assert(rows.forall(row => row.last.nonEmpty && row.last.forall(_.isDigit)))
            if (snapshot) assert(rows.map(_.last).distinct.size == 2)
            val committedBatch = commits.getLatest().get._1
            val committedOffsets = offsets.get(committedBatch).get.offsets.flatten
            assert(committedOffsets.length == 1)
            assert(parse(committedOffsets.head.json()) == parse("""{"0":2}"""))
            logInfo(s"RTM output capture committed batch=$committedBatch " +
              s"offset=${committedOffsets.head.json()}")
          }
          assert(execution.lastExecution.executedPlan.exists {
            case _: RealTimeStreamScanExec => true
            case _ => false
          })
          val rows = seen.value.asScala.toSeq.map(_.split("\\|").toSeq)
          logInfo(s"RTM output capture owner=${owner.sessionUUID} other=${other.sessionUUID}" +
            s" clone=$cloneId rows=${seen.value}")
          val levels = Seq(("stdout", "INFO"), ("stderr", "ERROR"), ("warning", "WARNING"))
          // Each numeric file records one PID's callbacks, including intervals without rows.
          // Compare the complete expected record list, retaining duplicate captured records.
          awaitHealthyQuery(30.seconds) {
            val eventFiles = Files.list(events)
            val emitted = try {
              eventFiles.iterator().asScala.filter { path =>
                path.getFileName.toString.forall(_.isDigit)
              }.toSeq.flatMap { path =>
                val pid = path.getFileName.toString
                val stages = Files.readAllLines(path).asScala.toSeq
                assert(stages.filterNot(_.startsWith("poll")) ==
                  Seq("deserialize", "reader", "open", "close"))
                stages.map(stage => (pid, stage))
              }
            } finally eventFiles.close()
            assert(emitted.filter(_._2.startsWith("poll")).sorted ==
              rows.map(row => (row.last, s"poll${row.head}")).sorted)
            val expected = for {
              (pid, stage) <- emitted
              (stream, level) <- levels
            } yield Row(level, s"$tag $pid $stage $stream")
            owner.conf.set(SQLConf.PYTHON_WORKER_LOGGING_ENABLED.key, "true")
            val records = owner.tvf.python_worker_logs().where(s"msg LIKE '$tag%'")
              .select("level", "msg").collect().toSeq
            assert(records.sortBy(_.getString(1)) ==
              (if (enabled) expected else Seq.empty).sortBy(_.getString(1)))
            other.conf.set(SQLConf.PYTHON_WORKER_LOGGING_ENABLED.key, "true")
            assert(other.tvf.python_worker_logs().where(s"msg LIKE '$tag%'").count() == 0)
            cloneSession.conf.set(SQLConf.PYTHON_WORKER_LOGGING_ENABLED.key, "true")
            assert(cloneSession.tvf.python_worker_logs().where(s"msg LIKE '$tag%'").count() == 0)
            assert(taggedWorkerLogs(functionUUID, tag).isEmpty)
            parentUUID.foreach(id => assert(taggedWorkerLogs(id, tag).isEmpty))
            if (!enabled) {
              val raw = rawOutput.toString(StandardCharsets.UTF_8)
              emitted.foreach { case (pid, stage) =>
                Seq("stdout", "stderr", "warning").foreach { stream =>
                  assert(raw.contains(s"$tag $pid $stage $stream"))
                }
                assert(!raw.contains(s"PYTHON_WORKER_LOGGING:$pid:"))
              }
            }
          }
          if (mixedSample) {
            val eventFiles = Files.list(events)
            val pid = Utils.tryWithSafeFinally {
              eventFiles.iterator().asScala.map(_.getFileName.toString)
                .find(_.forall(_.isDigit)).get
            } {
              eventFiles.close()
            }
            // A distinct post-snapshot block for a known worker must survive failed validation.
            val id = PythonWorkerLogBlockId(Long.MaxValue, blockManager.executorId,
              owner.sessionUUID, pid)
            val lines = Seq(
              PythonWorkerLogLine(0L, 0L,
                s"""{"level":"INFO","msg":"$tag $pid open stdout"}"""),
              PythonWorkerLogLine(1L, 1L,
                s"""{"level":"INFO","msg":"$unrelatedTag"}"""))
            val mixedWriter = blockManager.getLogBlockWriter(LogBlockType.PYTHON_WORKER)
            Utils.tryWithSafeFinally {
              lines.foreach(mixedWriter.writeLog)
              mixedWriter.save(id)
              mixedBlock = Some(id -> lines)
            } {
              mixedWriter.close()
            }
            assert(!previousBlocks.contains(id))
            assert(workerLogBlocks().contains(id))
          }
        } {
          Utils.tryWithSafeFinally(query.stop()) {
            val eventFiles = Files.list(events)
            val callbacks = Utils.tryWithSafeFinally {
              eventFiles.iterator().asScala.filter { path =>
                path.getFileName.toString.forall(_.isDigit)
              }.toSeq.map { path =>
                path.getFileName.toString -> Files.readAllLines(path).asScala.toSeq
              }.toMap
            } {
              eventFiles.close()
            }
            val expectedMessages = for {
              (pid, stages) <- callbacks.toSeq
              stage <- stages
              stream <- Seq("stdout", "stderr", "warning")
            } yield s"$tag $pid $stage $stream"
            val accounted = mutable.ArrayBuffer.empty[(PythonWorkerLogBlockId, String)]
            val candidates = (workerLogBlocks() -- previousBlocks)
              .filter(id => callbacks.contains(id.workerId))
            val accountBlocks: Seq[() => Unit] = candidates.toSeq.map { id =>
              () => {
                val messages = new BlockRDD[PythonWorkerLogLine](spark.sparkContext, Array(id))
                  .map(_.message).collect().toSeq
                val tagged = messages.filter(_.contains(tag))
                if (tagged.nonEmpty) {
                  assert(tagged.size == messages.size, s"Mixed records in fixture block $id")
                  val validated = tagged.map { message =>
                    val value = (parse(message) \ "msg") match {
                      case JString(text) => text
                      case _ => fail(s"Missing message in tagged block $id: $message")
                    }
                    assert(value.startsWith(s"$tag ${id.workerId} "),
                      s"Message PID does not match fixture block $id: $value")
                    value
                  }
                  // Register nothing until the entire block's JSON, PID and tag are valid.
                  ownedBlocks += id
                  accounted ++= validated.map(id -> _)
                }
                ()
              }
            }
            cleanupAll((accountBlocks :+ (() => {
              if (enabled) {
                assert(expectedMessages.nonEmpty)
                assert(ownedBlocks.nonEmpty, "Enabled capture must own tagged log blocks")
              }
              assert(accounted.map(_._2).sorted.toSeq ==
                (if (enabled) expectedMessages else Seq.empty).sorted)
              logInfo(s"RTM output capture accounted blocks=${ownedBlocks.toSeq} " +
                s"records=${accounted.size}")
            })): _*)
          }
        }
        waitForTasksToFinish()
      } {
        Utils.deleteRecursively(dir)
      }
    } {
      cleanupAll(
        () => System.setErr(previousErr),
        () => observedErr.flush(),
        () => {
          if (creatorLogging.isDefined) creator.catalog.dropGlobalTempView(viewName)
        },
        () => cleanupAll(ownedBlocks.toSeq.map { id =>
          () => blockManager.master.removeBlock(id)
        }: _*),
        () => eventually(timeout(10.seconds), interval(100.millis)) {
          assert(workerLogBlocks().intersect(ownedBlocks.toSet).isEmpty)
        },
        () => {
          if (sentinelInstalled) {
            assert(workerLogBlocks().contains(unrelatedBlock))
            val preserved = new BlockRDD[PythonWorkerLogLine](
              spark.sparkContext, Array(unrelatedBlock)).collect().toSeq
            assert(preserved == Seq(unrelatedLine))
            logInfo(s"RTM output capture preserved unrelated block=$unrelatedBlock")
          }
        },
        () => mixedBlock.foreach { case (id, expected) =>
          assert(!ownedBlocks.contains(id), "Rejected mixed block must never become capture-owned")
          assert(workerLogBlocks().contains(id), "Capture cleanup removed a rejected mixed block")
          val actual = new BlockRDD[PythonWorkerLogLine](
            spark.sparkContext, Array(id)).collect().toSeq
          assert(actual == expected)
          logInfo(s"RTM output capture preserved rejected mixed block=$id")
        },
        () => mixedBlock.foreach { case (id, _) =>
          // Dispose only the separately installed sample after its survival oracle has run.
          Utils.tryWithSafeFinally(blockManager.master.removeBlock(id)) {
            eventually(timeout(10.seconds), interval(100.millis)) {
              assert(!workerLogBlocks().contains(id))
            }
          }
        },
        () => Utils.tryWithSafeFinally(blockManager.master.removeBlock(unrelatedBlock)) {
          eventually(timeout(10.seconds), interval(100.millis)) {
            assert(!workerLogBlocks().contains(unrelatedBlock))
          }
        })
    }
  }

  test("RTM worker traceback environment follows the query SQL settings") {
    registerSource(PythonRealTimeWorkerEnv.script)
    Seq(false, true).foreach { hide =>
      withSQLConf(
        SQLConf.PYSPARK_HIDE_TRACEBACK.key -> hide.toString,
        SQLConf.PYSPARK_SIMPLIFIED_TRACEBACK.key -> (!hide).toString,
        SQLConf.PYSPARK_TRACEBACK_WITH_LOCALS.key -> (!hide).toString,
        SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
        SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "0ms",
        SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key ->
          "false") {
        withTempDir { directory =>
          val output = new File(directory, "output").getCanonicalPath
          val query = spark.readStream.format(sourceName).load()
            .writeStream.outputMode("update").option("mode", "atLeastOnce")
            .option("checkpointLocation", new File(directory, "checkpoint").getCanonicalPath)
            .foreach(new ForeachWriter[Row] {
              override def open(partitionId: Long, epochId: Long): Boolean = true
              override def process(row: Row): Unit = {
                val values = (1 to 3).map(index => Option(row.getString(index)))
                Files.writeString(new File(output).toPath, values.mkString(","))
              }
              override def close(errorOrNull: Throwable): Unit = {}
            }).trigger(RealTimeTrigger("1 second")).start()
          try {
            val expected = if (hide) "Some(1),None,None" else "None,Some(1),Some(1)"
            eventually(timeout(10.seconds)) {
              assert(query.exception.isDefined ||
                Files.readString(new File(output).toPath) == expected)
            }
            query.exception.foreach(throw _)
          } finally query.stop()
        }
      }
    }
  }

  test("RTM worker hides traceback while preserving the Python exception message") {
    registerSource(sourceScript.replace(
      "return iter([(self.start + i,) for i in (1, 2, 3)]), self.start + 3",
      "raise ValueError('boom-e4')"))
    Seq(true, false).foreach { hide =>
      withSQLConf(
        SQLConf.PYSPARK_HIDE_TRACEBACK.key -> hide.toString,
        SQLConf.PYSPARK_SIMPLIFIED_TRACEBACK.key -> "false",
        SQLConf.PYSPARK_TRACEBACK_WITH_LOCALS.key -> "false",
        SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
        SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "0ms",
        SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key ->
          "false") {
        withTempDir { directory =>
          val query = spark.readStream.format(sourceName).load()
            .writeStream.outputMode("update").option("mode", "atLeastOnce")
            .option("checkpointLocation", new File(directory, "checkpoint").getCanonicalPath)
            .foreach(new ForeachWriter[Row] {
              override def open(partitionId: Long, epochId: Long): Boolean = true
              override def process(row: Row): Unit = {}
              override def close(errorOrNull: Throwable): Unit = {}
            }).trigger(RealTimeTrigger("1 second")).start()
          try {
            val error = intercept[StreamingQueryException] { query.awaitTermination(10000) }
            assert(error.getMessage.contains("boom-e4"))
            assert(error.getMessage.contains("Traceback (most recent call last)") == !hide)
          } finally query.stop()
        }
      }
    }
  }

  for {
    realTime <- Seq(false, true)
    admissionControl <- Seq(false, true)
    availableNow <- Seq(false, true)
    if !availableNow || realTime == admissionControl
  } {
    test(s"Python source capability combinations - realTime=$realTime " +
        s"admission=$admissionControl availableNow=$availableNow") {
      val mixins = Seq(
        if (realTime) ", SupportsRealTimeMode" else "",
        if (availableNow) ", SupportsTriggerAvailableNow" else "").mkString
      val latestParameters = if (admissionControl) "self, start, limit" else "self"
      registerSource(s"""
        |from pyspark.sql.datasource import DataSource, DataSourceStreamReader, InputPartition
        |from pyspark.sql.streaming.datasource import (
        |    SupportsRealTimeMode, SupportsTriggerAvailableNow,
        |)
        |
        |class Reader(DataSourceStreamReader$mixins):
        |    def initialOffset(self):
        |        return {"0": 0}
        |    def latestOffset($latestParameters):
        |        return {"0": 1}
        |    def partitions(self, start, end):
        |        return [InputPartition(0)]
        |    def read(self, partition):
        |        return iter([(1,)])
        |    def prepareForTriggerAvailableNow(self):
        |        pass
        |    def planInputPartitions(self, start):
        |        return [InputPartition(start["0"])]
        |    def poll(self, timeout):
        |        return iter(()), None
        |
        |class $sourceName(DataSource):
        |    def schema(self):
        |        return "id INT"
        |    def streamReader(self, schema):
        |        return Reader()
        |""".stripMargin)
      val ds = new PythonDataSourceV2
      ds.setShortName(sourceName)
      val stream = new PythonScan(ds, sourceName, StructType.fromDDL("id INT"),
        CaseInsensitiveStringMap.empty(), Array.empty).toMicroBatchStream("")
      try {
        assert(stream.isInstanceOf[SupportsRealTimeMode] == realTime)
        assert(stream.isInstanceOf[SupportsTriggerAvailableNow] == availableNow)
        assert(stream.isInstanceOf[SupportsAdmissionControl] == (admissionControl || availableNow))
        val start = stream.initialOffset()
        val end = stream.deserializeOffset("""{"0": 1}""")
        val ordinaryPartitions = stream.planInputPartitions(start, end)
        assert(ordinaryPartitions.length == 1)
        if (realTime) {
          val reader = stream.asInstanceOf[SupportsRealTimeMode]
          reader.prepareForRealTimeMode()
          val realTimePartitions = reader.planInputPartitions(start)
          assert(realTimePartitions.length == 1)
        }
      } finally stream.stop()
    }
  }

  test("RTM executor settings are captured at preparation before factory creation") {
    registerSource(sourceScript.replace("    def open(self, partition):", """
      |    def open(self, partition):
      |        import os
      |        assert os.environ["RTM_SETUP_SNAPSHOT"] == "prepared"
      |""".stripMargin)
      .replace("        return Reader(self.options)", """
        |        assert schema.simpleString() == "struct<id:int>"
        |        return Reader(self.options)
        |""".stripMargin)
      .replace("return iter([(self.start + i,) for i in (1, 2, 3)]), self.start + 3", """
        |        def records():
        |            import os
        |            yield (self.start + 1,)
        |            yield (self.start + 2,)
        |            while not os.path.exists(self.options["releasepath"]):
        |                time.sleep(0.01)
        |            yield (self.start + 3,)
        |        return records(), self.start + 3
        |""".stripMargin))
    val delay = SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key
    val records = SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key
    val environment = "spark.pythonWorkerEnv.RTM_SETUP_SNAPSHOT"
    withTempDir { directory =>
      val releasePath = new File(directory, "release").getCanonicalPath
      withSQLConf(delay -> "100ms", records -> "100", environment -> "constructed") {
        val ds = new PythonDataSourceV2
        ds.setShortName(sourceName)
        val stream = new PythonScan(ds, sourceName, StructType.fromDDL("id INT"),
          new CaseInsensitiveStringMap(
            Map("maxPollTimeout" -> "0.002", "releasePath" -> releasePath).asJava), Array.empty)
          .toMicroBatchStream("")
        try {
          val realTime = stream.asInstanceOf[SupportsRealTimeMode]
          withSQLConf(delay -> "2ms", records -> "2", environment -> "prepared") {
            realTime.prepareForRealTimeMode()
          }
          withSQLConf(delay -> "200ms", records -> "200", environment -> "late") {
            val factory = stream.createReaderFactory()
            val partitions = realTime.planInputPartitions(stream.initialOffset())
            val result = spark.sparkContext.parallelize(partitions.toSeq, 1).map { partition =>
              val previousClock = LowLatencyClock.getClock
              LowLatencyClock.setClock(new ManualClock(0L))
              try {
                val reader = factory.createReader(partition).asInstanceOf[SupportsRealTimeBatchRead]
                val release = new File(releasePath)
                val firstBatch = new CountDownLatch(1)
                val fallback = new Thread(() => {
                  if (!firstBatch.await(10, TimeUnit.SECONDS)) release.createNewFile()
                })
                var primaryError: Throwable = null
                try {
                  fallback.setDaemon(true)
                  fallback.start()
                  val rows = Vector.newBuilder[Int]
                  val deadline = 1000L
                  val watchdog = System.nanoTime() + 30.seconds.toNanos
                  (1 to 2).foreach { _ =>
                    // A 2 ms window can end before its first poll; a skipped window reports
                    // nothing. Retry with a real watchdog independent of the admission clock.
                    while (!reader.readNext(deadline)) {
                      assert(!reader.hasPendingRecords)
                      assert(reader.completedOffset.isEmpty)
                      assert(System.nanoTime() < watchdog, "No row within 30 seconds")
                    }
                    rows += reader.get().getInt(0)
                  }
                  assert(!release.exists(), "Two rows must arrive before releasing the third")
                  firstBatch.countDown()
                  release.createNewFile()
                  while (reader.readNext(deadline)) rows += reader.get().getInt(0)
                  (rows.result(),
                    reader.completedOffset.get
                      .asInstanceOf[PythonStreamingSourcePartitionOffset].json)
                } catch {
                  case error: Throwable =>
                    primaryError = error
                    throw error
                } finally {
                  var cleanupError = primaryError
                  def cleanup(action: => Unit): Unit = {
                    try action catch {
                      case error: Throwable =>
                        if (cleanupError == null) cleanupError = error
                        else if (cleanupError ne error) cleanupError.addSuppressed(error)
                    }
                  }
                  cleanup { firstBatch.countDown() }
                  cleanup { release.createNewFile() }
                  cleanup { fallback.join(10000) }
                  cleanup { reader.close() }
                  if (primaryError == null && cleanupError != null) throw cleanupError
                }
              } finally LowLatencyClock.setClock(previousClock)
            }.collect().head
            assert(result._1 == Vector(1, 2, 3))
            assert(parse(result._2) == parse("""{"partition":0,"offset":3}"""))
          }
        } finally stream.stop()
      }
    }
  }

  Seq(false, true).foreach { admissionControl =>
    test(s"restored RTM progress is available before planning - admission=$admissionControl") {
      val parameters = if (admissionControl) "self, start, limit" else "self"
      registerSource(sourceScript.replace("    def read(self, partition):", s"""
        |    def latestOffset($parameters):
        |        raise AssertionError("RTM uses the restored start offset")
        |    def read(self, partition):""".stripMargin))
      val ds = new PythonDataSourceV2
      ds.setShortName(sourceName)
      val stream = new PythonScan(ds, sourceName, StructType.fromDDL("id INT"),
        CaseInsensitiveStringMap.empty(), Array.empty).toMicroBatchStream("")
      try {
        assert(stream.isInstanceOf[SupportsAdmissionControl] == admissionControl)
        stream.asInstanceOf[SupportsRealTimeMode].prepareForRealTimeMode()
        val initial = stream.latestOffset()
        assert(parse(initial.json()) == parse("""{"0":0}"""))
        assert(parse(stream.initialOffset().json()) == parse(initial.json()))
        val restored = stream.deserializeOffset("""{"0": 2}""")
        stream.asInstanceOf[AcceptsLatestSeenOffset].setLatestSeenOffset(restored)
        assert(parse(stream.latestOffset().json()) == parse(restored.json()))
        if (admissionControl) {
          val admission = stream.asInstanceOf[SupportsAdmissionControl]
          val nextStart = stream.deserializeOffset("""{"0": 3}""")
          assert(admission.latestOffset(nextStart, ReadLimit.allAvailable()) == nextStart)
          assert(stream.latestOffset() == nextStart)
          assert(admission.reportLatestOffset() == nextStart)
        }
        val realTime = stream.asInstanceOf[SupportsRealTimeMode]
        assert(realTime.planInputPartitions(restored).length == 1)
        val advanced = realTime.mergeOffsets(Array(
          PythonStreamingSourcePartitionOffset("""{"partition":0,"offset":5}""")))
        assert(parse(stream.latestOffset().json()) == parse(advanced.json()))
        assert(parse(stream.initialOffset().json()) == parse(initial.json()))
        assert(parse(stream.latestOffset().json()) == parse(advanced.json()))
      } finally stream.stop()
    }
  }

  test("Python RTM rejects invalid reports before invoking a custom merger") {
    registerSource(sourceScript.replace("    def read(self, partition):", """
      |    def mergeOffsets(self, start, offsets):
      |        with open(self.options["mergepath"], "w") as output:
      |            output.write("merged")
      |        return start
      |    def read(self, partition):""".stripMargin))
    withTempDir { directory =>
      val marker = new File(directory, "merge")
      val ds = new PythonDataSourceV2
      ds.setShortName(sourceName)
      val options = new CaseInsensitiveStringMap(Map("mergepath" -> marker.getCanonicalPath).asJava)
      Seq(
        """[{"partition":0,"offset":5},{"partition":0,"offset":5}]""",
        """[{"partition":0,"offset":5},{"partition":0,"offset":6}]""",
        """[{"partition":-1,"offset":5}]""",
        """[{"partition":1,"offset":5}]""").foreach { reports =>
        val stream = new PythonScan(ds, sourceName, StructType.fromDDL("id INT"),
          options, Array.empty).toMicroBatchStream("")
        try {
          val realTime = stream.asInstanceOf[SupportsRealTimeMode]
          realTime.prepareForRealTimeMode()
          assert(realTime.planInputPartitions(stream.deserializeOffset("""{"0":0}""")).length == 1)
          val offsets = parse(reports).children.map(report =>
            PythonStreamingSourcePartitionOffset(
              org.json4s.jackson.JsonMethods.compact(report))).toArray[PartitionOffset]
          val error = intercept[SparkException] { realTime.mergeOffsets(offsets) }
          assert(error.getMessage.contains("real-time partition report"))
          assert(!marker.exists(), "Invalid reports reached the connector's merger")
          assert(parse(stream.latestOffset().json()) == parse("""{"0":0}"""))
        } finally stream.stop()
      }
    }
  }

  Seq((false, false), (true, true)).foreach { case (codegen, admissionControl) =>
    test(s"finite poll reaches sink and checkpoint after deadline - " +
        s"codegen=$codegen admission=$admissionControl") {
      val parameters = if (admissionControl) "self, start, limit" else "self"
      registerSource(sourceScript.replace("    def read(self, partition):", s"""
        |    def latestOffset($parameters):
        |        raise AssertionError("RTM uses the restored start offset")
        |    def read(self, partition):""".stripMargin))
      withSQLConf(
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString,
        SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "1",
        SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "10ms",
        SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
        SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key ->
          "false") {
        withTempDir { directory =>
          val checkpoint = new File(directory, "checkpoint").getCanonicalPath
          val pollPath = new File(directory, "polls").getCanonicalPath
          val previousClock = LowLatencyClock.getClock
          try {
            Seq((0, 3), (3, 6)).foreach { case (start, end) =>
              LowLatencyClock.setClock(new ManualClock(0))
              PythonRealTimeSinkGate.firstRow = new CountDownLatch(1)
              PythonRealTimeSinkGate.release = new CountDownLatch(1)
              val delay = if (start == 0) "10ms" else "500us"
              withSQLConf(SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> delay) {
                val seen = spark.sparkContext.collectionAccumulator[java.lang.Integer]
                val commits = new CommitLog(spark, new File(checkpoint, "commits").getCanonicalPath)
                val committedBefore = commits.getLatest().map(_._1)
                val query = spark.readStream.format(sourceName).option("end", end)
                  .option("pollPath", pollPath).option("idle", start == 0)
                  .option("maxPollTimeout", if (start == 0) "0.01" else "0.0005")
                  .load().selectExpr("id + 0 AS id").filter("id > 0")
                  .writeStream.outputMode("update").option("checkpointLocation", checkpoint)
                  .option("mode", "atLeastOnce")
                  .foreach(new ForeachWriter[Row] {
                    override def open(partitionId: Long, epochId: Long): Boolean = true
                    override def process(row: Row): Unit = {
                      seen.add(row.getInt(0))
                      LowLatencyClock.getClock.asInstanceOf[ManualClock].setTime(2000)
                      if (row.getInt(0) == start + 1) {
                        PythonRealTimeSinkGate.firstRow.countDown()
                        require(PythonRealTimeSinkGate.release.await(30, TimeUnit.SECONDS))
                      }
                    }
                    override def close(errorOrNull: Throwable): Unit = {}
                  }).trigger(RealTimeTrigger("1 second")).start()
                val firstProgress = new AtomicReference[StreamingQueryProgress]()
                val listener = new StreamingQueryListener {
                  override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent)
                      : Unit = {}
                  override def onQueryProgress(event: StreamingQueryListener.QueryProgressEvent)
                      : Unit = {
                    if (event.progress.runId == query.runId) {
                      firstProgress.compareAndSet(null, event.progress)
                    }
                  }
                  override def onQueryTerminated(event: StreamingQueryListener.QueryTerminatedEvent)
                      : Unit = {}
                }
                spark.streams.addListener(listener)
                try {
                  assert(PythonRealTimeSinkGate.firstRow.await(30, TimeUnit.SECONDS))
                  assert(commits.getLatest().map(_._1) == committedBefore)
                  PythonRealTimeSinkGate.release.countDown()
                  eventually(timeout(60.seconds)) {
                    assert(query.exception.isEmpty, query.exception.toString)
                    assert(seen.value.asScala.map(_.intValue()).toVector ==
                      Vector(start + 1, start + 2, start + 3))
                    assert(commits.getLatest().map(_._1) != committedBefore)
                    val progress = firstProgress.get()
                    assert(progress != null)
                    assert(parse(progress.sources.head.endOffset) ==
                      parse(s"""{"0":$end}"""))
                    assert(parse(progress.sources.head.latestOffset) ==
                      parse(s"""{"0":$start}"""))
                    val scans = query.asInstanceOf[StreamingQueryWrapper].streamingQuery
                      .lastExecution.executedPlan.collect {
                        case scan: RealTimeStreamScanExec => scan
                      }
                    assert(scans.size == 1)
                    assert(scans.head.stream.isInstanceOf[PythonMicroBatchStreamBase])
                  }
                } finally {
                  PythonRealTimeSinkGate.release.countDown()
                  try query.stop() finally spark.streams.removeListener(listener)
                }
              }
            }
            val input = scala.io.Source.fromFile(pollPath)
            try assert(input.getLines().size == 2) finally input.close()
          } finally {
            LowLatencyClock.setClock(previousClock)
          }
        }
      }
    }
  }

  test("Python real-time source joins a grouped static relation") {
    registerSource()
    withSQLConf(
      SQLConf.STREAMING_REAL_TIME_MODE_ALLOWLIST_CHECK.key -> "true",
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
      SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "0ms",
      SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
      SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key ->
        "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "1",
      SQLConf.STREAMING_STOP_TIMEOUT.key -> "10s") {
      withTempDir { directory =>
        val checkpoint = new File(directory, "checkpoint").getCanonicalPath
        val commits = new CommitLog(spark, new File(checkpoint, "commits").getCanonicalPath)
        val offsets = new OffsetSeqLog(spark, new File(checkpoint, "offsets").getCanonicalPath)
        val seen = spark.sparkContext.collectionAccumulator[String]
        val staticDf = spark.range(1, 31, 1, 10)
          .selectExpr("id AS join_key", "id AS join_value")
          .groupBy("join_key")
          .agg(max($"join_value").as("join_value"))
        val input = spark.readStream.format(sourceName).option("end", 3)
          .option("idleAfter", "true").load().selectExpr("'a' AS key", "id AS value")
        val frame = input.join(broadcast(staticDf), $"value" === $"join_key", "inner")
          .selectExpr("concat(key, '-', value, '-', join_value) AS output")
        val query = frame.writeStream.outputMode("update").option("mode", "atLeastOnce")
          .option("checkpointLocation", checkpoint)
          .foreach(new ForeachWriter[Row] {
            override def open(partitionId: Long, epochId: Long): Boolean = true
            override def process(row: Row): Unit = seen.add(row.getString(0))
            override def close(errorOrNull: Throwable): Unit = {}
          }).trigger(RealTimeTrigger("1 second")).start()
        var primaryError: Throwable = null
        try {
          eventually(timeout(60.seconds)) {
            assert(query.exception.isDefined || {
              assert(seen.value.asScala.toVector.sorted == Vector("a-1-1", "a-2-2", "a-3-3"))
              val progress = query.lastProgress
              assert(progress != null)
              assert(progress.sources.length == 1)
              val expectedOffset = parse("""{"0":3}""")
              assert(parse(progress.sources.head.endOffset) == expectedOffset)
              val committedBatch = commits.getLatest().get._1
              val committedOffsets = offsets.get(committedBatch).get.offsets
              assert(committedOffsets.length == 1)
              assert(committedOffsets.head.exists(offset => parse(offset.json()) == expectedOffset))
              true
            })
          }
          query.exception.foreach(throw _)
          val plan = query.asInstanceOf[StreamingQueryWrapper].streamingQuery
            .lastExecution.executedPlan
          info(s"Python grouped-static join plan:\n${plan.treeString}")
          val scans = plan.collect { case scan: RealTimeStreamScanExec => scan }
          assert(scans.size == 1, plan.treeString)
          assert(scans.head.stream.isInstanceOf[PythonMicroBatchStreamBase])
          val joins = plan.collect { case join: BroadcastHashJoinExec => join }
          assert(joins.size == 1, plan.treeString)
          val join = joins.head
          assert(join.joinType == Inner && join.buildSide == BuildRight, join.treeString)
          assert(join.leftKeys.nonEmpty && join.rightKeys.nonEmpty)
          val aggregates = join.right.collect {
            case aggregate: HashAggregateExec
                if !aggregate.isStreaming && aggregate.groupingExpressions.nonEmpty => aggregate
            case aggregate: SortAggregateExec
                if !aggregate.isStreaming && aggregate.groupingExpressions.nonEmpty => aggregate
          }
          assert(aggregates.nonEmpty, join.right.treeString)
          assert(!join.right.exists(_.isInstanceOf[RealTimeStreamScanExec]), join.right.treeString)
        } catch {
          case error: Throwable =>
            primaryError = error
            throw error
        } finally {
          try {
            query.stop()
            assert(!query.isActive)
            assert(spark.streams.get(query.id) == null)
          } catch {
            case error: Throwable =>
              if (primaryError == null) throw error
              if (primaryError ne error) primaryError.addSuppressed(error)
          }
        }
        query.exception.foreach(throw _)
      }
    }
  }

  Seq(
    ("evaluates a Scala stateless UDF", "udf", Vector("a-2", "a-3", "a-4")),
    ("round-trips JSON", "json", Vector("a-1", "a-2", "a-3")),
    ("expands arrays", "explode", Vector("a-1", "a--1", "a-2", "a--2", "a-3", "a--3")))
    .foreach { case (description, operation, expected) =>
    test(s"Python real-time source $description") {
      registerSource()
      withSQLConf(
        SQLConf.STREAMING_REAL_TIME_MODE_ALLOWLIST_CHECK.key -> "true",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
        SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "0ms",
        SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
        SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key ->
          "false",
        SQLConf.STREAMING_STOP_TIMEOUT.key -> "10s") {
        withTempDir { directory =>
          val checkpoint = new File(directory, "checkpoint").getCanonicalPath
          val commits = new CommitLog(spark, new File(checkpoint, "commits").getCanonicalPath)
          val offsets = new OffsetSeqLog(spark, new File(checkpoint, "offsets").getCanonicalPath)
          val seen = spark.sparkContext.collectionAccumulator[String]
          val input = spark.readStream.format(sourceName).option("end", 3)
            .option("idleAfter", "true").load().selectExpr("'a' AS key", "id AS value")
          val transformed = operation match {
            case "udf" =>
              val increment = udf((value: Int) => value + 1)
              input.select($"key", increment($"value").as("value"))
            case "json" =>
              // Whitespace keeps the optimizer from removing the JSON round-trip.
              val json = concat(lit(" "), to_json(struct($"key", $"value")))
              input.select(from_json(json, StructType.fromDDL("key STRING, value INT"))
                .as("parsed")).select("parsed.*")
            case "explode" =>
              input.selectExpr("key", "explode(array(value, -value)) AS value")
          }
          val frame = transformed.selectExpr("concat(key, '-', value) AS output")
          val query = frame.writeStream.outputMode("update").option("mode", "atLeastOnce")
            .option("checkpointLocation", checkpoint)
            .foreach(new ForeachWriter[Row] {
              override def open(partitionId: Long, epochId: Long): Boolean = true
              override def process(row: Row): Unit = seen.add(row.getString(0))
              override def close(errorOrNull: Throwable): Unit = {}
            }).trigger(RealTimeTrigger("1 second")).start()
          var primaryError: Throwable = null
          try {
            eventually(timeout(60.seconds)) {
              assert(query.exception.isDefined || {
                assert(seen.value.asScala.toVector.sorted == expected.sorted)
                val progress = query.lastProgress
                assert(progress != null)
                assert(progress.sources.length == 1)
                val expectedOffset = parse("""{"0":3}""")
                assert(parse(progress.sources.head.endOffset) == expectedOffset)
                val committedBatch = commits.getLatest().get._1
                val committedOffsets = offsets.get(committedBatch).get.offsets
                assert(committedOffsets.length == 1)
                assert(committedOffsets.head.exists(o => parse(o.json()) == expectedOffset))
                true
              })
            }
            query.exception.foreach(throw _)
            val plan = query.asInstanceOf[StreamingQueryWrapper].streamingQuery
              .lastExecution.executedPlan
            info(s"Python $operation plan:\n${plan.treeString}")
            info(s"Python $operation progress: ${query.lastProgress.json}")
            val committedBatch = commits.getLatest().get._1
            info(s"Python $operation committed batch $committedBatch offsets: " +
              offsets.get(committedBatch).get.offsets.map(_.map(_.json())).mkString(","))
            info(s"Python $operation rows: ${seen.value.asScala.toVector.sorted}")
            val scans = plan.collect { case scan: RealTimeStreamScanExec => scan }
            assert(scans.size == 1, plan.treeString)
            assert(scans.head.stream.isInstanceOf[PythonMicroBatchStreamBase])
            val expressions = plan.flatMap(_.expressions)
            operation match {
              case "udf" =>
                assert(expressions.exists(_.exists(_.isInstanceOf[ScalaUDF])), plan.treeString)
              case "json" =>
                assert(expressions.exists(_.exists(_.isInstanceOf[JsonToStructs])), plan.treeString)
                // StructsToJson is replaced with its evaluator before physical planning.
                assert(expressions.exists(_.exists {
                  case invoke: Invoke if invoke.functionName == "evaluate" =>
                    invoke.targetObject match {
                      case Literal(_: StructsToJsonEvaluator, ObjectType(evaluatorClass)) =>
                        evaluatorClass == classOf[StructsToJsonEvaluator]
                      case _ => false
                    }
                  case _ => false
                }), plan.treeString)
              case "explode" =>
                assert(plan.exists(_.isInstanceOf[GenerateExec]), plan.treeString)
            }
          } catch {
            case error: Throwable =>
              primaryError = error
              throw error
          } finally {
            try {
              query.stop()
              assert(!query.isActive)
              assert(spark.streams.get(query.id) == null)
            } catch {
              case error: Throwable =>
                if (primaryError == null) throw error
                if (primaryError ne error) primaryError.addSuppressed(error)
            }
          }
          query.exception.foreach(throw _)
        }
      }
    }
  }

  Seq(
    ("project-filter", false, true), ("project-filter", true, true),
    ("pruned", true, true),
    ("empty-inner", true, false), ("empty-inner", true, true),
    ("aggregate", true, true), ("python-udf", true, true))
    .foreach { case (operation, realTime, codegen) =>
    test(s"Python source compatibility and restart - $operation " +
        s"realTime=$realTime codegen=$codegen") {
      val script = sourceScript.replace(
        "        raise AssertionError(\"Use the real-time batch reader\")",
        """        return iter([(partition.value + i,) for i in (1, 2, 3)])
          |    def latestOffset(self):
          |        return {"0": int(self.options.get("end", "3"))}
          |    def partitions(self, start, end):
          |        return [InputPartition(start["0"])] if end["0"] > start["0"] else []
          |""".stripMargin)
      registerSource(script)
      withSQLConf(
        SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
        SQLConf.STREAMING_REAL_TIME_MODE_ALLOWLIST_CHECK.key -> "true",
        SQLConf.PRUNE_FILTERS_CAN_PRUNE_STREAMING_SUBPLAN.key -> (operation == "pruned").toString,
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString,
        SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "0ms",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider].getName,
        SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key ->
          "false") {
        withTempDir { directory =>
          val checkpoint = new File(directory, "checkpoint").getCanonicalPath
          val seen = spark.sparkContext.collectionAccumulator[String]
          val pollPath = new File(directory, "polls")
          def start(end: Int): StreamingQuery = {
            val input = spark.readStream.format(sourceName).option("end", end)
              .option("idleAfter", "true").option("pollPath", pollPath.getCanonicalPath)
              .load()
            val frame: DataFrame = operation match {
              case "project-filter" => input.selectExpr("id + 1 AS id").filter("id % 2 = 0")
              case "python-udf" =>
                input.select(TestPythonUDF("identity").apply(input("id")).as("id"))
              case "empty-inner" =>
                val build = if (end == 3) spark.range(100, 101) else spark.range(0)
                input.join(broadcast(build.selectExpr("CAST(id AS INT) AS id")), Seq("id"),
                  "inner")
              case "pruned" => input.filter("false")
              case "aggregate" => input.selectExpr("id % 2 AS id").groupBy("id").count()
            }
            frame.writeStream.outputMode("update")
              .option("checkpointLocation", checkpoint).option("mode", "atLeastOnce")
              .foreach(new ForeachWriter[Row] {
                override def open(partitionId: Long, epochId: Long): Boolean = true
                override def process(row: Row): Unit = seen.add(row.toSeq.mkString(","))
                override def close(errorOrNull: Throwable): Unit = {}
              }).trigger(if (realTime) RealTimeTrigger("1 second")
                else Trigger.ProcessingTime("1 second")).start()
          }
          def expected(end: Int): Vector[String] = {
            val ids = (1 to end).toVector
            operation match {
              case "project-filter" => ids.map(_ + 1).filter(_ % 2 == 0).map(_.toString)
              case "pruned" | "empty-inner" => Vector.empty
              case "aggregate" => ids.map(id => s"${id % 2},${(id + 1) / 2}")
              case _ => ids.map(_.toString)
            }
          }
          val ends = if (operation == "python-udf") Seq(3) else Seq(3, 6)
          ends.foreach { end =>
            val offsets = new OffsetSeqLog(
              spark, new File(checkpoint, "offsets").getCanonicalPath)
            val commits = new CommitLog(
              spark, new File(checkpoint, "commits").getCanonicalPath)
            val durableStart = commits.getLatest().map { case (batchId, _) =>
              parse(offsets.get(batchId).get.offsets.flatten.head.json())
            }.getOrElse(parse("""{"0":0}"""))
            if (operation == "empty-inner" && end == 6) {
              assert(durableStart == parse("""{"0":3}"""))
            }
            val pollBytesBefore = pollPath.length()
            val query = start(end)
            try {
              if (operation == "python-udf") {
                val error = intercept[StreamingQueryException] { query.awaitTermination(60000) }
                assert(error.getMessage.contains("OPERATOR_OR_SINK_NOT_IN_ALLOWLIST"))
              } else eventually(timeout(45.seconds)) {
                assert(query.exception.isEmpty, query.exception.toString)
                assert(seen.value.asScala.toVector.sorted == expected(end).sorted)
                assert(query.lastProgress != null)
                val polled = pollPath.length() > pollBytesBefore
                val unread = operation == "pruned" ||
                  (operation == "empty-inner" && !polled)
                if (operation == "empty-inner" && end == 3) assert(polled)
                if (operation == "empty-inner" && end == 6 && !codegen) assert(!polled)
                val expectedOffset = if (realTime && unread) durableStart
                  else parse(s"""{"0":$end}""")
                assert(query.lastProgress.sources.forall(source =>
                  parse(source.endOffset) == expectedOffset))
                if (end == 3) {
                  val first = offsets.get(commits.getLatest().get._1).get.offsets.flatten
                  assert(first.nonEmpty)
                  assert(first.forall(offset =>
                    parse(offset.json()) == expectedOffset))
                }
              }
            } finally query.stop()
            if (operation == "empty-inner") {
              info(s"empty-inner codegen=$codegen end=$end polled=" +
                (pollPath.length() > pollBytesBefore))
            }
          }
        }
      }
    }
  }

  test("an unread response cannot advance a committed checkpoint and its suffix replays") {
    val pollMarker = """f.write("poll" + chr(10))"""
    assert(sourceScript.contains(pollMarker))
    val sourceWithOrigins = sourceScript.replace(
      pollMarker, "f.write(str(self.start) + chr(10))")
    assert(!sourceWithOrigins.contains(pollMarker))
    registerSource(sourceWithOrigins)
    withSQLConf(
      SQLConf.STREAMING_REAL_TIME_MODE_ALLOWLIST_CHECK.key -> "true",
      SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
      SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "0ms",
      SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "4",
      SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key ->
        "false") {
      withTempDir { directory =>
        val checkpoint = new File(directory, "checkpoint")
        val polls = new File(directory, "polls")
        val failedSink = new File(directory, "failed-sink").getCanonicalPath
        val seen = spark.sparkContext.collectionAccumulator[java.lang.Integer]
        def start(end: Int, takeOne: Boolean): StreamingQuery = {
          val input = spark.readStream.format(sourceName).option("end", end)
            .option("idleAfter", "true").option("pollPath", polls.getCanonicalPath)
            .load().as[Int]
          val output = if (takeOne) input.mapPartitions(_.take(1)) else input
          output.writeStream.outputMode("update").option("mode", "atLeastOnce")
            .option("checkpointLocation", checkpoint.getCanonicalPath)
            .foreach(new ForeachWriter[Int] {
              override def open(partitionId: Long, epochId: Long): Boolean = true
              override def process(row: Int): Unit = {
                if (takeOne) {
                  Files.writeString(Paths.get(failedSink), s"$row\n",
                    java.nio.file.StandardOpenOption.CREATE,
                    java.nio.file.StandardOpenOption.APPEND)
                } else seen.add(row)
              }
              override def close(errorOrNull: Throwable): Unit = {}
            }).trigger(RealTimeTrigger("1 second")).start()
        }
        def checkpointFiles: Map[String, Vector[Byte]] = {
          Seq("offsets", "commits").flatMap { name =>
            Option(new File(checkpoint, name).listFiles()).toSeq.flatten
              .filter(file => file.isFile && file.getName.forall(_.isDigit))
              .map(file => s"$name/${file.getName}" -> Files.readAllBytes(file.toPath).toVector)
          }.toMap
        }
        def committedPosition: org.json4s.JValue = {
          val commits = new CommitLog(spark, new File(checkpoint, "commits").getCanonicalPath)
          val offsets = new OffsetSeqLog(spark, new File(checkpoint, "offsets").getCanonicalPath)
          val committed = commits.getLatest().get._1
          val positions = offsets.get(committed).get.offsets.flatten
          assert(positions.length == 1)
          parse(positions.head.json())
        }
        val prefix = start(3, takeOne = false)
        try {
          eventually(timeout(45.seconds)) {
            assert(prefix.exception.isEmpty, prefix.exception.toString)
            assert(seen.value.asScala.map(_.intValue()).toSet == Set(1, 2, 3))
            assert(committedPosition == parse("""{"0":3}"""))
          }
        } finally prefix.stop()
        val before = checkpointFiles
        assert(before.nonEmpty)
        val prefixCommits = new CommitLog(spark, new File(checkpoint, "commits").getCanonicalPath)
        val prefixBatch = prefixCommits.getLatest().get._1
        def isCommitted(path: String): Boolean = {
          path.startsWith("commits/") || path.stripPrefix("offsets/").toLong <= prefixBatch
        }
        val committedBefore = before.filter { case (path, _) => isCommitted(path) }
        val uncommittedBefore = before -- committedBefore.keySet
        def assertPrefixRetained(phase: String): Unit = {
          val after = checkpointFiles
          assert(after.filter { case (path, _) => isCommitted(path) } == committedBefore)
          val uncommittedAfter = after.filterNot { case (path, _) => isCommitted(path) }
          // Restart may purge a preexisting uncommitted offset tail, but may not add or change it.
          assert(uncommittedAfter.forall { case (path, bytes) =>
            uncommittedBefore.get(path).contains(bytes)
          })
          assert(committedPosition == parse("""{"0":3}"""))
          val offsets = new OffsetSeqLog(spark, new File(checkpoint, "offsets").getCanonicalPath)
          val rawOffsets = after.keys.filter(_.startsWith("offsets/")).toVector.map { path =>
            val batch = path.stripPrefix("offsets/").toLong
            val positions = offsets.get(batch).get.offsets
            assert(positions.length == 1)
            positions.flatten.foreach { offset =>
              val position = parse(offset.json())
              assert(position == parse("""{"0":0}""") || position == parse("""{"0":3}"""),
                s"Unread suffix advanced raw offset $batch to ${offset.json()}")
            }
            batch -> positions.map(_.map(_.json()))
          }.sortBy(_._1)
          info(s"$phase committed batch=$prefixBatch raw offsets=$rawOffsets " +
            s"preexisting tail=${uncommittedBefore.keys.toVector.sorted} " +
            s"retained tail=${uncommittedAfter.keys.toVector.sorted}")
        }
        assertPrefixRetained("stopped prefix")
        seen.reset()
        // Abandoning an admitted suffix exercises checkpoint protection.
        val failing = start(6, takeOne = true)
        try {
          val error = intercept[StreamingQueryException] { failing.awaitTermination(60000) }
          assertUnconsumed(error)
          assert(Files.readAllLines(Paths.get(failedSink)).asScala.contains("4"))
          val execution = failing.asInstanceOf[StreamingQueryWrapper].streamingQuery
          val scans = execution.lastExecution.executedPlan.collect {
            case scan: RealTimeStreamScanExec => scan
          }
          assert(scans.size == 1)
          assert(scans.head.endOffsetsAccumulator.value.isEmpty)
          assertPrefixRetained("unread failure")
        } finally failing.stop()
        assertPrefixRetained("after failed query stop")
        val replay = start(6, takeOne = false)
        try {
          eventually(timeout(45.seconds)) {
            assert(replay.exception.isEmpty, replay.exception.toString)
            val rows = seen.value.asScala.map(_.intValue()).toVector
            assert(rows.toSet == Set(4, 5, 6))
            assert(committedPosition == parse("""{"0":6}"""))
          }
        } finally replay.stop()
        assert(Files.readAllLines(polls.toPath).asScala.toVector == Vector("0", "3", "3"))
      }
    }
  }

  Seq(false, true).foreach { admissionControl =>
    test(s"Python RTM start is durable without a scan and survives restart - " +
        s"admission=$admissionControl") {
      val parameters = if (admissionControl) "self, start, limit" else "self"
      val script = sourceScript.replace(
        "        raise AssertionError(\"Use the real-time batch reader\")",
        s"""        raise AssertionError("No scan may run")
          |    def latestOffset($parameters):
          |        raise AssertionError("RTM must report its current start")
          |""".stripMargin).replace(
        """        return {"0": 0}""",
        """        with open(self.options["initialpath"], "a") as output:
          |            output.write("initial" + chr(10))
          |        return {"0": int(self.options.get("initial", "42"))}""".stripMargin)
      registerSource(script)
      withSQLConf(
        SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
        SQLConf.PRUNE_FILTERS_CAN_PRUNE_STREAMING_SUBPLAN.key -> "true",
        SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "0ms",
        SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key ->
          "false") {
        withTempDir { directory =>
          val checkpoint = new File(directory, "checkpoint").getCanonicalPath
          val pollPath = new File(directory, "polls")
          val initialPath = new File(directory, "initial")
          val offsets = new OffsetSeqLog(spark, new File(checkpoint, "offsets").getCanonicalPath)
          val commits = new CommitLog(spark, new File(checkpoint, "commits").getCanonicalPath)
          val start42 = parse("""{"0":42}""")
          def start(initial: Int): StreamingQuery = {
            spark.readStream.format(sourceName).option("initial", initial)
              .option("pollPath", pollPath.getCanonicalPath)
              .option("initialPath", initialPath.getCanonicalPath).load()
              .filter("false")
              .writeStream.outputMode("update").option("checkpointLocation", checkpoint)
              .foreach(new ForeachWriter[Row] {
                override def open(partitionId: Long, epochId: Long): Boolean = true
                override def process(row: Row): Unit = {}
                override def close(errorOrNull: Throwable): Unit = {}
              }).trigger(RealTimeTrigger("1 second")).start()
          }
          def batchOffset(batchId: Long): Seq[org.json4s.JValue] =
            offsets.get(batchId).get.offsets.flatten.map(offset => parse(offset.json()))
          def progress(query: StreamingQuery, batchId: Long): StreamingQueryProgress =
            query.recentProgress.find(_.batchId == batchId).get

          val first = start(42)
          try {
            eventually(timeout(45.seconds)) {
              assert(first.exception.isEmpty, first.exception.toString)
              assert(commits.get(0).isDefined)
              assert(first.recentProgress.exists(_.batchId == 0))
            }
            assert(!pollPath.exists(), "Python polled although the scan was pruned")
            val scans = first.asInstanceOf[StreamingQueryWrapper].streamingQuery.lastExecution
              .executedPlan.collect { case scan: RealTimeStreamScanExec => scan }
            assert(scans.isEmpty)
            assert(batchOffset(0) == Seq(start42))
            val sources = progress(first, 0).sources
            assert(sources.length == 1)
            assert(parse(sources.head.endOffset) == start42)
            assert(parse(sources.head.latestOffset) == start42)
          } finally first.stop()

          val lastBefore = commits.getLatest().get._1
          val restarted = start(7)
          try {
            eventually(timeout(45.seconds)) {
              assert(restarted.exception.isEmpty, restarted.exception.toString)
              assert(commits.getLatest().get._1 > lastBefore)
              assert(restarted.recentProgress.exists(_.batchId > lastBefore))
            }
            val batchId = restarted.recentProgress.map(_.batchId).filter(_ > lastBefore).min
            assert(batchOffset(batchId) == Seq(start42))
            val source = progress(restarted, batchId).sources.head
            assert(parse(source.startOffset) == start42)
            assert(parse(source.endOffset) == start42)
            assert(parse(source.latestOffset) == start42)
            val scans = restarted.asInstanceOf[StreamingQueryWrapper].streamingQuery.lastExecution
              .executedPlan.collect { case scan: RealTimeStreamScanExec => scan }
            assert(scans.isEmpty)
            assert(!pollPath.exists(), "Python polled although the scan was pruned")
          } finally restarted.stop()
          val initialCalls = scala.io.Source.fromFile(initialPath)
          try assert(initialCalls.getLines().toVector == Vector("initial"))
          finally initialCalls.close()
        }
      }
    }
  }

  private def stopFailureGraph(error: Throwable): Vector[Throwable] = {
    val seen = Collections.newSetFromMap(new IdentityHashMap[Throwable, java.lang.Boolean]())
    val pending = mutable.Queue(error)
    val failures = Vector.newBuilder[Throwable]
    while (pending.nonEmpty) {
      val current = pending.dequeue()
      if (seen.add(current)) {
        failures += current
        Option(current.getCause).foreach(pending.enqueue(_))
        current.getSuppressed.foreach(pending.enqueue(_))
      }
    }
    failures.result()
  }

  test("close acknowledgement oracle traverses suppressed failures with identity cycles") {
    val listener = new RuntimeException("completion listener")
    val stop = new IllegalArgumentException("requirement failed")
    listener.addSuppressed(stop)
    stop.initCause(listener)
    assert(stopFailureGraph(listener) == Vector(listener, stop))
  }

  for {
    async <- Seq(false, true)
    failureMode <- Seq("initialize", "poll", "records", "footer", "merge", "sink",
      "close", "close-body", "close-ack")
    if !async || Set("footer", "merge", "sink").contains(failureMode)
  } {
    test(s"caught failures preserve the checkpoint - async=$async failure=$failureMode") {
      val script = if (failureMode == "initialize") {
        sourceScript.replace("start = partition.value",
          "raise RuntimeError('source initialization failed')")
      } else if (failureMode == "merge") {
        sourceScript.replace(s"class $sourceName(DataSource):", s"""
          |    def mergeOffsets(self, start, offsets):
          |        raise RuntimeError("source merge failed")
          |
          |class $sourceName(DataSource):""".stripMargin)
      } else if (failureMode == "poll") {
        sourceScript.replace(
          "return iter([(self.start + i,) for i in (1, 2, 3)]), self.start + 3",
          "raise RuntimeError('source poll failed')")
      } else if (failureMode == "sink") {
        sourceScript
      } else if (failureMode == "close-ack") {
        sourceScript.replace("import time", "import time\nimport sys")
          .replace(s"class $sourceName(DataSource):", s"""
            |    def close(self):
            |        worker = sys.modules["__main__"]
            |        original = worker.write_int
            |        def write(value, stream):
            |            original(99 if value == worker.SpecialLengths.END_OF_STREAM else value,
            |                     stream)
            |        worker.write_int = write
            |
            |class $sourceName(DataSource):""".stripMargin)
      } else if (failureMode.startsWith("close")) {
        sourceScript.replace(s"class $sourceName(DataSource):", s"""
          |    def close(self):
          |        raise RuntimeError('source close failed')
          |
          |class $sourceName(DataSource):""".stripMargin)
      } else if (failureMode == "footer") {
        sourceScript.replace("self.start + 3\n", "float('nan')\n")
      } else {
        sourceScript.replace(
          "return iter([(self.start + i,) for i in (1, 2, 3)]), self.start + 3",
          """def records():
            |            yield (1,)
            |            raise RuntimeError('source records failed')
            |        return records(), 3""".stripMargin)
      }
      registerSource(script)
      val previousClock = LowLatencyClock.getClock
      LowLatencyClock.setClock(new ManualClock(0L))
      try withSQLConf(
        SQLConf.STREAMING_REAL_TIME_MODE_ALLOWLIST_CHECK.key -> "true",
        SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
        SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "1",
        SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "0ms",
        SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key ->
          async.toString) {
        withTempDir { directory =>
          val checkpoint = new File(directory, "checkpoint").getCanonicalPath
          // Catching iterator errors exercises sticky failure and checkpoint protection.
          val query = spark.readStream.format(sourceName).option("idleAfter", "true")
            .load().as[Int].mapPartitions { input =>
            try {
              while (input.hasNext) {
                input.next()
                LowLatencyClock.getClock.asInstanceOf[ManualClock].setTime(2000L)
              }
            } catch {
              case NonFatal(_) =>
            }
            if (failureMode == "close-body") {
              throw new IllegalStateException("primary callback failed")
            }
            Iterator(1)
          }.writeStream.outputMode("update")
            .option("checkpointLocation", checkpoint).option("mode", "atLeastOnce")
            .foreach(new ForeachWriter[Int] {
              override def open(partitionId: Long, epochId: Long): Boolean = true
              override def process(row: Int): Unit = {
                if (failureMode == "sink") throw new IllegalStateException("primary sink failed")
              }
              override def close(errorOrNull: Throwable): Unit = {}
            }).trigger(RealTimeTrigger("1 second")).start()
          try {
            val error = intercept[StreamingQueryException] { query.awaitTermination(60000) }
            if (failureMode == "close-ack") {
              assert(stopFailureGraph(error).exists {
                case stop: SparkThrowable =>
                  stop.getCondition == "PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR" &&
                    stop.getMessageParameters.asScala.toMap == Map(
                      "action" -> "stop", "msg" -> "Expected status -4, got 99")
                case _ => false
              })
            } else {
              val expected = failureMode match {
                case "initialize" => "source initialization failed"
                case "poll" => "source poll failed"
                case "merge" => "source merge failed"
                case "sink" => "primary sink failed"
                case "records" => "source records failed"
                case "footer" => "Out of range float"
                case "close" => "source close failed"
                case "close-body" => "primary callback failed"
              }
              assert(error.getMessage.contains(expected), error.getMessage)
            }
            val commits = new CommitLog(spark, new File(checkpoint, "commits").getCanonicalPath)
            assert(commits.getLatest().isEmpty)
            val offsets = new OffsetSeqLog(
              spark, new File(checkpoint, "offsets").getCanonicalPath)
            assert(offsets.getLatest().isEmpty)
          } finally query.stop()
          registerSource()
          LowLatencyClock.setClock(new ManualClock(0L))
          val replayed = spark.sparkContext.collectionAccumulator[java.lang.Integer]
          val replay = spark.readStream.format(sourceName).option("idleAfter", "true").load()
            .writeStream.outputMode("update").option("checkpointLocation", checkpoint)
            .option("mode", "atLeastOnce").foreach(new ForeachWriter[Row] {
              override def open(partitionId: Long, epochId: Long): Boolean = true
              override def process(row: Row): Unit = {
                replayed.add(row.getInt(0))
                LowLatencyClock.getClock.asInstanceOf[ManualClock].setTime(2000L)
              }
              override def close(errorOrNull: Throwable): Unit = {}
            }).trigger(RealTimeTrigger("1 second")).start()
          try {
            eventually(timeout(30.seconds)) {
              assert(replay.exception.isEmpty, replay.exception.toString)
              assert(replayed.value.asScala.map(_.intValue()).toVector == Vector(1, 2, 3))
              assert(replay.lastProgress != null)
              assert(parse(replay.lastProgress.sources.head.endOffset) == parse("""{"0":3}"""))
            }
          } finally replay.stop()
        }
      } finally LowLatencyClock.setClock(previousClock)
    }
  }

  /**
   * Reads a file of a new session with the executor-side reader of a real-time Python source,
   * and returns the values that the query wrote.
   */
  private def readSessionFileWithRealTimeReader(propagateArtifactState: Boolean): Seq[String] = {
    val fileName = "real_time_reader_session_file.txt"
    val sessionSourceName = "SessionFileRealTimeSource"
    val script = s"""
      |from pyspark.sql.datasource import DataSource, DataSourceStreamReader, InputPartition
      |from pyspark.sql.streaming.datasource import SupportsRealTimeMode
      |
      |class Reader(DataSourceStreamReader, SupportsRealTimeMode):
      |    def initialOffset(self):
      |        return {"0": 0}
      |    def read(self, partition):
      |        raise AssertionError("Use the real-time batch reader")
      |    def planInputPartitions(self, start):
      |        return [InputPartition(start["0"])]
      |    def open(self, partition):
      |        from pyspark import SparkFiles
      |        with open(SparkFiles.get("$fileName")) as f:
      |            self.value = f.read()
      |        self.polled = False
      |    def poll(self, timeout):
      |        if self.polled:
      |            return iter([]), 1
      |        self.polled = True
      |        return iter([(self.value,)]), 1
      |
      |class $sessionSourceName(DataSource):
      |    def schema(self):
      |        return "value STRING"
      |    def streamReader(self, schema):
      |        return Reader()
      |""".stripMargin
    // A new session, so that its file is not visible to the other tests.
    val session = spark.newSession()
    session.conf.set(SQLConf.ARTIFACTS_SESSION_ISOLATION_ENABLED.key, "true")
    session.conf.set(
      SQLConf.STREAMING_PROPAGATE_ARTIFACT_STATE_ENABLED.key, propagateArtifactState.toString)
    // A new session does not inherit the settings of the suite, so allow the 1 second trigger.
    session.conf.set(SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key, "1000ms")
    val seen = spark.sparkContext.collectionAccumulator[String]
    withTempDir { dir =>
      val file = new File(dir, fileName)
      Files.writeString(file.toPath, "session file")
      session.artifactManager.addArtifact(Paths.get(s"files/$fileName"), file.toPath, None)
      session.dataSource.registerPython(
        sessionSourceName, createUserDefinedPythonDataSource(sessionSourceName, script))
      val query = session.readStream.format(sessionSourceName).load()
        .writeStream.outputMode("update")
        .option("checkpointLocation", new File(dir, "checkpoint").getCanonicalPath)
        .option("mode", "atLeastOnce")
        .foreach(new ForeachWriter[Row] {
          override def open(partitionId: Long, epochId: Long): Boolean = true
          override def process(row: Row): Unit = seen.add(row.getString(0))
          override def close(errorOrNull: Throwable): Unit = {}
        }).trigger(RealTimeTrigger("1 second")).start()
      try {
        eventually(timeout(30.seconds)) {
          assert(query.exception.isDefined || !seen.value.isEmpty)
        }
        query.exception.foreach(e => throw e)
      } finally query.stop()
    }
    seen.value.asScala.toSeq
  }

  test("SPARK-61959: Real-time reader reads the files of the session") {
    assume(shouldTestPandasUDFs)
    assert(readSessionFileWithRealTimeReader(propagateArtifactState = true).distinct ==
      Seq("session file"))
  }

  test("SPARK-61959: Real-time reader misses the files of the session without propagation") {
    assume(shouldTestPandasUDFs)
    // The previous behavior: the reader looks in the default files directory.
    val e = intercept[StreamingQueryException] {
      readSessionFileWithRealTimeReader(propagateArtifactState = false)
    }
    assert(e.getMessage.contains("FileNotFoundError"), e.getMessage)
  }

  Seq(
    "DataSourceStreamReader, SupportsRealTimeMode",
    "SupportsRealTimeMode, DataSourceStreamReader"
  ).foreach { bases =>
    test(s"real-time reader without read() runs a query - bases=($bases)") {
      assume(shouldTestPandasUDFs)
      val noReadSourceName = "NoReadRealTimeSource"
      val script = s"""
        |from pyspark.sql.datasource import DataSource, DataSourceStreamReader, InputPartition
        |from pyspark.sql.streaming.datasource import SupportsRealTimeMode
        |
        |class Reader($bases):
        |    def initialOffset(self):
        |        return {"0": 0}
        |    def planInputPartitions(self, start):
        |        if start["0"] >= 3:
        |            return []
        |        return [InputPartition(start["0"])]
        |    def open(self, partition):
        |        self.start = partition.value
        |        self.polled = False
        |    def poll(self, timeout):
        |        if self.polled:
        |            return iter([]), 3
        |        self.polled = True
        |        return iter([(i,) for i in range(self.start + 1, 4)]), 3
        |
        |assert Reader.read is DataSourceStreamReader.read
        |
        |class $noReadSourceName(DataSource):
        |    def schema(self):
        |        return "id INT"
        |    def streamReader(self, schema):
        |        return Reader()
        |""".stripMargin
      spark.dataSource.registerPython(
        noReadSourceName, createUserDefinedPythonDataSource(noReadSourceName, script))
      withSQLConf(SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms") {
        withTempDir { dir =>
          val checkpoint = new File(dir, "checkpoint").getCanonicalPath
          val seen = spark.sparkContext.collectionAccumulator[java.lang.Integer]
          val query = spark.readStream.format(noReadSourceName).load()
            .writeStream.outputMode("update").option("checkpointLocation", checkpoint)
            .option("mode", "atLeastOnce")
            .foreach(new ForeachWriter[Row] {
              override def open(partitionId: Long, epochId: Long): Boolean = true
              override def process(row: Row): Unit = seen.add(row.getInt(0))
              override def close(errorOrNull: Throwable): Unit = {}
            }).trigger(RealTimeTrigger("1 second")).start()
          val commits = new CommitLog(spark, new File(checkpoint, "commits").getCanonicalPath)
          try {
            eventually(timeout(60.seconds)) {
              query.exception.foreach(e => throw e)
              assert(seen.value.asScala.map(_.intValue).sorted == Seq(1, 2, 3))
              assert(commits.getLatest().isDefined)
            }
            assert(query.exception.isEmpty)
          } finally query.stop()
        }
      }
    }
  }

  test("union reports source partition ordinals independently of task partition ids") {
    registerSource()
    withSQLConf(
      SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
      SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "0") {
      withTempDir { directory =>
        val seen = spark.sparkContext.collectionAccumulator[java.lang.Integer]
        val left = spark.readStream.format(sourceName).option("tag", "left")
          .option("idleAfter", "true").load()
        val right = spark.readStream.format(sourceName).option("tag", "right")
          .option("idleAfter", "true").load()
        val query = left.union(right).writeStream.outputMode("update")
          .option("checkpointLocation", new File(directory, "checkpoint").getCanonicalPath)
          .option("mode", "atLeastOnce")
          .foreach(new ForeachWriter[Row] {
            override def open(partitionId: Long, epochId: Long): Boolean = true
            override def process(row: Row): Unit = seen.add(row.getInt(0))
            override def close(errorOrNull: Throwable): Unit = {}
          }).trigger(RealTimeTrigger("1 second")).start()
        try {
          eventually(timeout(30.seconds)) {
            assert(query.exception.isEmpty, query.exception.toString)
            assert(seen.value.asScala.map(_.intValue()).toVector.sorted == Vector(1, 1, 2, 2, 3, 3))
            assert(query.lastProgress.sources.length == 2)
            assert(query.lastProgress.sources.forall(source =>
              parse(source.endOffset) == parse("""{"0":3}""")))
          }
        } finally query.stop()
      }
    }
  }

  /**
   * A source whose window admits exactly two polls of three rows each. The Python clock stays at
   * zero until the second poll, then jumps past the window.
   */
  private val twoPollScript = {
    val pollResult = """values = [self.start + i for i in (1, 2, 3)]
      |        self.start += 3
      |        assert self.start <= 6, "An extra connector poll was admitted"
      |        if self.start == 6:
      |            time.monotonic = lambda: 1e9
      |            return iter([pa.record_batch([pa.array(values, type=pa.int32())],
      |                names=['id'])]), self.start
      |        return iter([(value,) for value in values]), self.start""".stripMargin
    sourceScript
      .replace("import time", "import time\nimport pyarrow as pa")
      .replace("self.start = start", "self.start = start\n        time.monotonic = lambda: 0.0")
      .replace("time.sleep(0.02)", "pass")
      .replace("assert not self.polled, \"A second poll was admitted\"", "pass")
      .replace("return iter([(self.start + i,) for i in (1, 2, 3)]), self.start + 3", pollResult)
  }

  private def withRealTimeDriver[T](script: String)(
      body: (PythonStreamingSourceRunner, PythonFunction, Array[Byte]) => T): T = {
    val source = registerSource(script)
    val ds = new PythonDataSourceV2
    ds.setShortName(sourceName)
    val schema = StructType.fromDDL("id INT")
    val options = CaseInsensitiveStringMap.empty()
    val driver = PythonMicroBatchStream.createPythonStreamingSourceRunner(
      ds, sourceName, schema, options)
    try {
      driver.init()
      driver.prepareForRealTimeMode()
      val pair = driver.planRealTimePartitions(driver.initialOffset()).head
      val function = source.createPythonFunction(
        ds.getOrCreateDataSourceInPython(sourceName, options, Some(schema)).dataSource)
      body(driver, function, pair)
    } finally driver.stop()
  }

  private def arrowResponseScript(batches: String, end: Int): String = {
    sourceScript.replace("import time", "import time\nimport pyarrow as pa")
      .replace("self.start = start", "self.start = start\n        time.monotonic = lambda: 0.0")
      .replace("return iter([(self.start + i,) for i in (1, 2, 3)]), self.start + 3",
        s"""time.monotonic = lambda: 1e9
           |        return iter([pa.record_batch([pa.array(a, type=pa.int32())], names=['id'])
           |            for a in $batches]), self.start + $end""".stripMargin)
  }

  Seq("current", "later", "trailer", "footer").foreach { mode =>
    test(s"real Arrow cleanup distinguishes an unread row from a trailer - $mode") {
      val batches = mode match {
        case "current" => "[[1, 2, 3]]"
        case "later" => "[[1], [2, 3]]"
        case "trailer" | "footer" => "[[1, 2, 3], [], []]"
      }
      val reports = spark.sparkContext.collectionAccumulator[PartitionOffsetWithIndex]
      val script = arrowResponseScript(batches, 3)
      val response = if (mode == "footer") {
        script.replace("self.start + 3", "float('nan')")
      } else script
      def run(): Vector[Int] = withRealTimeDriver(response) {
        (_, function, pair) =>
          val schema = StructType.fromDDL("id INT")
          spark.sparkContext.parallelize(Seq(pair), 1).map { input =>
            val reader = new PythonRealTimePartitionReaderFactory(
              function, schema, 4, 0L, function.envVars.asScala.toMap, None)
              .createReader(PythonRealTimeInputPartition(0, input))
              .asInstanceOf[SupportsRealTimeBatchRead]
            val wrapper = new RealTimeBatchReaderWrap(
              reader, LowLatencyClock.getTimeMillis() + 60000L, reports)
            try {
              val consumed = if (mode == "trailer" || mode == "footer") 3 else 1
              val rows = Vector.fill(consumed) {
                assert(wrapper.next())
                wrapper.get().getInt(0)
              }
              assert(reader.hasPendingRecords)
              rows
            } finally wrapper.close()
          }.collect().head
      }
      if (mode == "trailer") {
        assert(run() == Vector(1, 2, 3))
        assert(reports.value.size() == 1)
        assert(reports.value.get(0).partitionOffset
          .asInstanceOf[PythonStreamingSourcePartitionOffset].json ==
          """{"partition":0,"offset":3}""")
      } else {
        val error = intercept[SparkException](run())
        if (mode == "footer") {
          assert(error.getMessage.contains("JSON"), error.getMessage)
          assert(!error.getMessage.contains("consumer left a source row unread"))
        } else assertUnconsumed(error)
        assert(reports.value.isEmpty)
      }
    }
  }

  test("PartitionIterator hasNext cannot leave its prepared Python row unforwarded") {
    val reports = spark.sparkContext.collectionAccumulator[PartitionOffsetWithIndex]
    withRealTimeDriver(arrowResponseScript("[[1]]", 1)) { (_, function, pair) =>
      val factory = new PythonRealTimePartitionReaderFactory(
        function, StructType.fromDDL("id INT"), 1, 0L, function.envVars.asScala.toMap, None)
      val wrapped = LowLatencyReaderFactoryWrap(
        factory, LowLatencyClock.getTimeMillis() + 60000L, reports)
      val input = new DataSourceRDD(
        spark.sparkContext, Seq(Some(PythonRealTimeInputPartition(0, pair))), wrapped,
        columnarReads = false, customMetrics = Map.empty)
      val error = intercept[SparkException] {
        input.mapPartitions { rows =>
          assert(rows.hasNext)
          Iterator.single(1)
        }.collect()
      }
      assertUnconsumed(error)
      assert(reports.value.isEmpty)
    }
  }

  test("one window admits polls beyond the Arrow batch size without JVM grants") {
    val result = withRealTimeDriver(twoPollScript) { (_, function, pair) =>
      val schema = StructType.fromDDL("id INT")
      spark.sparkContext.parallelize(Seq(pair), 1).map { input =>
        val clock = new ManualClock(0L)
        val previous = LowLatencyClock.getClock
        try {
          LowLatencyClock.setClock(clock)
          val reader = new PythonRealTimePartitionReaderFactory(
            function, schema, 2, 1000000000L, function.envVars.asScala.toMap, None)
            .createReader(PythonRealTimeInputPartition(0, input))
            .asInstanceOf[SupportsRealTimeBatchRead]
          try {
            val rows = Vector.newBuilder[Int]
            while (reader.readNext(2000L)) {
              val row = reader.get().getInt(0)
              rows += row
              // The JVM deadline passes inside the window and is applied only after it.
              if (row == 4) clock.setTime(3000L)
            }
            (rows.result(),
              reader.completedOffset.get.asInstanceOf[PythonStreamingSourcePartitionOffset].json)
          } finally reader.close()
        } finally LowLatencyClock.setClock(previous)
      }.collect().head
    }
    assert(result._1 == Vector(1, 2, 3, 4, 5, 6))
    assert(parse(result._2) == parse("""{"partition":0,"offset":6}"""))
  }

  Seq("stop", "deadline").foreach { mode =>
    test(s"JVM $mode decisions apply after the window and its admitted polls finish") {
      val reports = spark.sparkContext.collectionAccumulator[PartitionOffsetWithIndex]
      def run(): Vector[Int] = withRealTimeDriver(twoPollScript) { (_, function, pair) =>
        val schema = StructType.fromDDL("id INT")
        spark.sparkContext.parallelize(Seq(pair), 1).map { input =>
          val clock = new ManualClock(0L)
          val previous = LowLatencyClock.getClock
          try {
            LowLatencyClock.setClock(clock)
            val reader = new PythonRealTimePartitionReaderFactory(
              function, schema, 1, 1000000000L, function.envVars.asScala.toMap, None)
              .createReader(PythonRealTimeInputPartition(0, input))
              .asInstanceOf[SupportsRealTimeBatchRead]
            if (mode == "stop") {
              // Returning successfully after one row must fail task pre-completion on the suffix.
              val wrapper = new RealTimeBatchReaderWrap(reader, 60000L, reports)
              assert(wrapper.next())
              Vector(wrapper.get().getInt(0))
            } else {
              try {
                val emitted = Vector.newBuilder[Int]
                assert(reader.readNext(2000L))
                emitted += reader.get().getInt(0)
                clock.setTime(3000L)
                while (reader.readNext(2000L)) emitted += reader.get().getInt(0)
                reports.add(PartitionOffsetWithIndex(0, reader.completedOffset.get))
                emitted.result()
              } finally reader.close()
            }
          } finally LowLatencyClock.setClock(previous)
        }.collect().head
      }
      if (mode == "stop") {
        assertUnconsumed(intercept[SparkException](run()))
        assert(reports.value.isEmpty)
      } else {
        assert(run() == Vector(1, 2, 3, 4, 5, 6))
        assert(reports.value.size() == 1)
        assert(reports.value.get(0).partitionOffset
          .asInstanceOf[PythonStreamingSourcePartitionOffset].json ==
          """{"partition":0,"offset":6}""")
      }
    }
  }

  Seq("missing", "completed-none", "completed-value").foreach { earlier =>
    test(s"a window that ends before its first poll reports nothing new - $earlier") {
      // Once ticking, each read of the Python clock advances it by one second, past any window.
      val poll = if (earlier == "missing") {
        """raise AssertionError("An expired window polled the connector")"""
      } else {
        val position = if (earlier == "completed-none") "None" else "7"
        s"""assert not self.polled, "A second poll was admitted"
          |        self.polled = True
          |        self.ticking = True
          |        return iter([]), $position""".stripMargin
      }
      val ticking = if (earlier == "missing") "True" else "False"
      val script = sourceScript
        .replace("self.start = start", s"""self.start = start
          |        import itertools
          |        self.ticking = $ticking
          |        ticks = itertools.count(1)
          |        time.monotonic = lambda: float(next(ticks)) if self.ticking else 0.0"""
          .stripMargin)
      val pollStart = script.indexOf("    def poll(self, timeout):")
      val pollEnd = script.indexOf("class ", pollStart)
      val withPoll = script.substring(0, pollStart) +
        s"    def poll(self, timeout):\n        $poll\n\n" + script.substring(pollEnd)
      val (offset, merged) = withRealTimeDriver(withPoll) { (driver, function, pair) =>
        val schema = StructType.fromDDL("id INT")
        val offset = spark.sparkContext.parallelize(Seq(pair), 1).map { input =>
          // A clock that only this task advances bounds the loop to exactly three windows.
          val clock = new ManualClock(0L)
          val previous = LowLatencyClock.getClock
          try {
            LowLatencyClock.setClock(clock)
            val reader = new PythonRealTimePartitionReaderFactory(
              function, schema, 1, 10000000L, function.envVars.asScala.toMap, None)
              .createReader(PythonRealTimeInputPartition(0, input))
              .asInstanceOf[SupportsRealTimeBatchRead]
            try {
              var windows = 0
              while (clock.getTimeMillis() < 300L) {
                assert(!reader.readNext(300L))
                windows += 1
                clock.advance(100L)
              }
              assert(windows == 3)
              reader.completedOffset.map(
                _.asInstanceOf[PythonStreamingSourcePartitionOffset].json)
            } finally reader.close()
          } finally LowLatencyClock.setClock(previous)
        }.collect().head
        // The driver merges only completed reports; nothing reported keeps the planned start.
        (offset, driver.mergeOffsets(offset.toArray))
      }
      earlier match {
        case "missing" =>
          assert(offset.isEmpty)
          assert(parse(merged) == parse("""{"0":0}"""))
        case "completed-none" =>
          assert(offset.map(parse(_)) == Some(parse("""{"partition":0,"offset":null}""")))
          assert(parse(merged) == parse("""{"0":null}"""))
        case "completed-value" =>
          assert(offset.map(parse(_)) == Some(parse("""{"partition":0,"offset":7}""")))
          assert(parse(merged) == parse("""{"0":7}"""))
      }
    }
  }

  Seq("success", "iterator", "offset", "cancel", "empty", "native-empty",
      "native-empty-data", "native-empty-offset").foreach { mode =>
    test(s"incremental executor response publishes only its completed footer - $mode") {
      val records = if (mode == "iterator") {
        """def records():
          |            yield (1,)
          |            yield (2,)
          |            raise RuntimeError("later records failed")
          |        return records(), 3""".stripMargin
      } else if (mode.startsWith("native-empty")) {
        val batches = if (mode == "native-empty-data") "[[], [1, 2, 3], []]" else "[[]]"
        val offset = if (mode == "native-empty-offset") "float('nan')" else "3"
        s"return iter([pa.record_batch([pa.array(a, type=pa.int32())], " +
          s"names=['id']) for a in $batches]), $offset"
      } else if (mode == "empty") {
        "return iter([(), (), ()]), 3"
      } else {
        val offset = if (mode == "offset") "float('nan')" else "3"
        s"return iter([(1,), (2,), (3,)]), $offset"
      }
      val source = registerSource(sourceScript.replace("import time",
        "import time\nimport pyarrow as pa").replace(
        "return iter([(self.start + i,) for i in (1, 2, 3)]), self.start + 3", records))
      val ds = new PythonDataSourceV2
      ds.setShortName(sourceName)
      val schema = if (mode == "empty") StructType(Nil) else StructType.fromDDL("id INT")
      val options = CaseInsensitiveStringMap.empty()
      val driver = PythonMicroBatchStream.createPythonStreamingSourceRunner(
        ds, sourceName, schema, options)
      try {
        driver.init()
        driver.prepareForRealTimeMode()
        val pair = driver.planRealTimePartitions(driver.initialOffset()).head
        val function = source.createPythonFunction(
          ds.getOrCreateDataSourceInPython(sourceName, options, Some(schema)).dataSource)
        val result = spark.sparkContext.parallelize(Seq(pair), 1).map { input =>
          val reader = new PythonRealTimePartitionReaderFactory(
            function, schema, if (mode == "empty") 2 else 1, 0L, function.envVars.asScala.toMap,
            None)
            .createReader(PythonRealTimeInputPartition(0, input))
            .asInstanceOf[SupportsRealTimeBatchRead]
          def position = reader.completedOffset.map(offset =>
            parse(offset.asInstanceOf[PythonStreamingSourcePartitionOffset].json))
          val start = position
          assert(start.isEmpty)
          try {
            val deadline = LowLatencyClock.getTimeMillis() + 10000L
            if (mode == "native-empty" || mode == "native-empty-offset") {
              if (mode == "native-empty-offset") {
                assert(Try(reader.readNext(deadline)).failed.get.getMessage.contains("JSON"))
                assert(position == start)
              } else {
                assert(!reader.readNext(deadline))
                assert(position.contains(parse("""{"partition":0,"offset":3}""")))
              }
              0
            } else {
              assert(reader.readNext(deadline))
              if (mode == "empty") assert(reader.get().numFields == 0)
              else assert(reader.get().getInt(0) == 1)
              assert(position == start)
              if (mode == "cancel") {
                reader.close()
                assert(position == start)
                1
              } else {
                assert(reader.readNext(deadline))
                if (mode == "empty") assert(reader.get().numFields == 0)
                else assert(reader.get().getInt(0) == 2)
                assert(position == start)
                if (mode == "iterator") {
                  assert(Try(reader.readNext(deadline)).failed.get.getMessage
                    .contains("later records failed"))
                  assert(position == start)
                  2
                } else {
                  assert(reader.readNext(deadline))
                  if (mode == "empty") assert(reader.get().numFields == 0)
                  else assert(reader.get().getInt(0) == 3)
                  assert(position == start)
                  if (mode == "offset") {
                    assert(Try(reader.readNext(deadline)).failed.get.getMessage
                      .contains("JSON"))
                    assert(position == start)
                  } else {
                    assert(!reader.readNext(deadline))
                    assert(position.contains(parse("""{"partition":0,"offset":3}""")))
                  }
                  3
                }
              }
            }
          } finally reader.close()
        }.collect().head
        val expected = if (mode == "native-empty" || mode == "native-empty-offset") 0
          else if (mode == "cancel") 1 else if (mode == "iterator") 2 else 3
        assert(result == expected)
      } finally driver.stop()
    }
  }

  for (async <- Seq(false, true)) {
    test(s"a live data-bearing commit failure reaches the query and termination event - " +
        s"async=$async") {
      val commit = s"""
        |    def commit(self, end):
        |        if end["0"] > 0:
        |            with open(self.options["commitpath"], "a") as output:
        |                output.write(str(os.getpid()) + ":" + str(end["0"]) + chr(10))
        |            raise RuntimeError("intentional live source commit failure")
        |
        |class $sourceName(DataSource):""".stripMargin
      registerSource(sourceScript.replace("import time", "import time\nimport os")
        .replace(s"class $sourceName(DataSource):", commit))
      withSQLConf(
        SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
        SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "0ms",
        SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key ->
          async.toString) {
        withTempDir { directory =>
          val callbackPath = new File(directory, "callbacks")
          val seen = spark.sparkContext.collectionAccumulator[Int]
          val event = new AtomicReference[StreamingQueryListener.QueryTerminatedEvent]()
          val listener = new StreamingQueryListener {
            override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent): Unit = {}
            override def onQueryProgress(
                event: StreamingQueryListener.QueryProgressEvent): Unit = {}
            override def onQueryTerminated(
                terminated: StreamingQueryListener.QueryTerminatedEvent): Unit =
              event.set(terminated)
          }
          spark.streams.addListener(listener)
          val previousClock = LowLatencyClock.getClock
          var query: StreamingQuery = null
          try {
            LowLatencyClock.setClock(new ManualClock(0))
            query = spark.readStream.format(sourceName).option("end", if (async) "12" else "6")
              .option("idleAfter", "true")
              .option("commitPath", callbackPath.getCanonicalPath).load()
              .writeStream.outputMode("update").option("mode", "atLeastOnce")
              .option("asyncProgressTrackingEnabled", async.toString)
              .option("asyncProgressTrackingCheckpointIntervalMs", "0")
              .option("checkpointLocation", new File(directory, "checkpoint").getCanonicalPath)
              .foreach(new ForeachWriter[Row] {
                override def open(partitionId: Long, epochId: Long): Boolean = true
                override def process(row: Row): Unit = {
                  seen.add(row.getInt(0))
                  if (row.getInt(0) % 3 == 0) {
                    LowLatencyClock.getClock.asInstanceOf[ManualClock].advance(1000)
                  }
                }
                override def close(errorOrNull: Throwable): Unit = {}
              }).trigger(RealTimeTrigger("1 second")).start()
            val execution = query.asInstanceOf[StreamingQueryWrapper].streamingQuery
            assert(execution.isInstanceOf[AsyncProgressTrackingMicroBatchExecution] == async)
            val uncaught = new AtomicReference[Throwable]()
            execution.queryExecutionThread.setUncaughtExceptionHandler(
              (_: Thread, error: Throwable) => uncaught.set(error))
            val failure = intercept[StreamingQueryException] { query.awaitTermination(30000) }
            assert(failure.cause.asInstanceOf[SparkThrowable].getCondition ==
              "PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR")
            assert(failure.getMessage.contains("intentional live source commit failure"))
            if (async) {
              assert(failure.cause.getStackTrace.exists(_.getMethodName == "markMicroBatchStart"))
              val rows = seen.value.asScala.toVector
              assert(rows.size >= 6 && rows.size <= 12 && rows.size % 3 == 0)
              assert(rows == (1 to rows.size).toVector)
            } else {
              assert(seen.value.asScala.toVector == Vector(1, 2, 3))
            }
            val input = scala.io.Source.fromFile(callbackPath)
            val callbacks = try input.getLines().toVector finally input.close()
            assert(callbacks.size == 1)
            val pid = callbacks.head.takeWhile(_ != ':').toLong
            assert(callbacks == Vector(s"$pid:3"))
            eventually(timeout(30.seconds)) {
              assert(!ProcessHandle.of(pid).isPresent || !ProcessHandle.of(pid).get().isAlive)
            }
            info(s"async=$async callbacks=$callbacks rows=${seen.value.asScala.toVector}")
            eventually(timeout(30.seconds)) {
              assert(!execution.queryExecutionThread.isAlive)
              assert(spark.streams.get(query.id) == null)
              assert(event.get() != null && event.get().runId == query.runId)
            }
            assert(event.get().errorClassOnException.contains(
              "PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR"))
            assert(event.get().exception.exists(
              _.contains("intentional live source commit failure")))
            assert(uncaught.get() == null)
          } finally {
            try {
              if (query != null) query.stop()
            } finally {
              try spark.streams.removeListener(listener)
              finally LowLatencyClock.setClock(previousClock)
            }
          }
        }
      }
    }

  }

  private val driverStopCases = for {
    stage <- Seq("header", "body", "ack")
    mode <- Seq("complete", "interrupt")
  } yield (stage, mode)

  (driverStopCases :+ (("response", "async-error"))).foreach { case (stage, stopMode) =>
    val name = if (stopMode == "async-error") {
      // Fail the first checkpoint while a later driver call is active, before commits are
      // eligible.
      "first offset-log failure during a later driver call fails the query and allows restart"
    } else {
      s"driver exchange completes or is interrupted - $stage $stopMode"
    }
    test(name) {
      val forceStop = stopMode != "complete"
      // Split actual socket writes to pause at deterministic protocol boundaries.
      val callbacks = s"""
        |    def pause(self, stream=None, prefix=b"", suffix=b""):
        |        if stream is not None:
        |            stream.write(prefix)
        |            stream.flush()
        |        path = self.options["gatepath"]
        |        release = self.options["releasepath"]
        |        with open(path, "w") as output:
        |            output.write(str(os.getpid()))
        |        while not os.path.exists(release):
        |            time.sleep(0.01)
        |        if stream is not None:
        |            stream.write(suffix)
        |            stream.flush()
        |    def split_stream(self, stream, selected):
        |        reader = self
        |        class ResponseStream:
        |            calls = 0
        |            def write(self, data):
        |                self.calls += 1
        |                if self.calls == selected:
        |                    reader.pause(stream, data[:2], data[2:])
        |                else:
        |                    stream.write(data)
        |            def flush(self):
        |                stream.flush()
        |        return ResponseStream()
        |    def split_int(self):
        |        worker = sys.modules["__main__"]
        |        original = worker.write_int
        |        def write(value, stream):
        |            worker.write_int = original
        |            original(value, self.split_stream(stream, 1))
        |        worker.write_int = write
        |    def commit(self, end):
        |        if "$stage" == "ack" and end["0"] == 0:
        |            return
        |        with open(self.options["commitpath"], "a") as output:
        |            output.write(str(os.getpid()) + ":" + str(end["0"]) + chr(10))
        |        if self.options.get("gated", "true") == "true" and "$stage" == "ack":
        |            self.split_int()
        |
        |class $sourceName(DataSource):""".stripMargin
      val gated = sourceScript.replace("import time", "import time\nimport os, sys, struct")
        .replace(s"class $sourceName(DataSource):", callbacks).replace(
          "def planInputPartitions(self, start):",
          s"""def planInputPartitions(self, start):
             |        if ("$stage" != "ack" and
             |                start["0"] >= (3 if "$stopMode" == "async-error" else 6) and
             |                self.options.get("gated", "true") == "true"):
             |            if "$stage" == "response":
             |                self.pause()
             |            elif "$stage" == "header":
             |                self.split_int()
             |            else:
             |                serializer = sys.modules["__main__"].pickleSer
             |                original = serializer._write_with_length
             |                def write(value, stream):
             |                    serializer._write_with_length = original
             |                    original(value, self.split_stream(stream, 2))
             |                serializer._write_with_length = write""".stripMargin)
      registerSource(gated)
      withSQLConf(
        SQLConf.STREAMING_STOP_TIMEOUT.key -> "0ms",
        SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "0ms",
        SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
        SQLConf.STREAMING_CHECKPOINT_FILE_MANAGER_CLASS.parent.key ->
          classOf[FailureInjectionCheckpointFileManager].getName,
        // Commit ACKs must start during normal execution while the Python worker is live.
        SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key ->
          (stopMode == "async-error").toString) {
        withTempDir { directory =>
          val entered = new File(directory, "entered")
          val release = new File(directory, "release")
          val callbackPath = new File(directory, "callbacks")
          val checkpoint = new File(directory, "checkpoint")
          val injection = FailureInjectionFileSystem.registerTempPath(checkpoint.getPath)
          val semaphore = FailureInjectionFileSystem.createAtomicDelaySemaphore
          if (stopMode == "async-error") injection.delayCreateAtomicRegex = Seq(".*/offsets/0")
          val event = new AtomicReference[StreamingQueryListener.QueryTerminatedEvent]()
          val listener = new StreamingQueryListener {
            override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent): Unit = {}
            override def onQueryProgress(
                event: StreamingQueryListener.QueryProgressEvent): Unit = {}
            override def onQueryTerminated(
                terminated: StreamingQueryListener.QueryTerminatedEvent): Unit = {
              event.set(terminated)
            }
          }
          spark.streams.addListener(listener)
          val previousClock = LowLatencyClock.getClock
          try {
            LowLatencyClock.setClock(new ManualClock(0))
            PythonRealTimeSinkGate.firstRow = new CountDownLatch(1)
            PythonRealTimeSinkGate.release = new CountDownLatch(1)
            def start(gate: Boolean): StreamingQuery = spark.readStream.format(sourceName)
              .option("gatePath", entered.getCanonicalPath).option("end", "9")
              .option("idleafter", "true").option("gated", gate)
              .option("releasePath", release.getCanonicalPath)
              .option("commitPath", callbackPath.getCanonicalPath).load()
              .writeStream.outputMode("update").option("mode", "atLeastOnce")
              .option("checkpointLocation", checkpoint.getCanonicalPath)
              .foreach(new ForeachWriter[Row] {
                override def open(partitionId: Long, epochId: Long): Boolean = true
                override def process(row: Row): Unit = {
                  if (row.getInt(0) % 3 == 0) {
                    LowLatencyClock.getClock.asInstanceOf[ManualClock].advance(1000)
                  }
                  if (gate && !forceStop && row.getInt(0) == 7) {
                    PythonRealTimeSinkGate.firstRow.countDown()
                    assert(PythonRealTimeSinkGate.release.await(180, TimeUnit.SECONDS),
                      "Timed out waiting to release the row 7 sink gate")
                  }
                }
                override def close(errorOrNull: Throwable): Unit = {}
              }).trigger(RealTimeTrigger("1 second")).start()
            val query = start(gate = true)
            val execution = query.asInstanceOf[StreamingQueryWrapper].streamingQuery
            val uncaught = new AtomicReference[Throwable]()
            execution.queryExecutionThread.setUncaughtExceptionHandler(
              (_: Thread, error: Throwable) => uncaught.set(error))
            val stopError = new AtomicReference[Throwable]()
            val stopper = new Thread(() => {
              try query.stop() catch { case error: Throwable => stopError.set(error) }
            })
            try {
              val firstWait = entered
              eventually(timeout(30.seconds)) { assert(firstWait.length() > 0) }
              def callbacks: Vector[String] = {
                if (!callbackPath.exists()) return Vector.empty
                val input = scala.io.Source.fromFile(callbackPath)
                try input.getLines().toVector finally input.close()
              }
              val input = scala.io.Source.fromFile(firstWait)
              val pid = try input.mkString.toLong finally input.close()
              val completedCallbacks = Vector(s"$pid:3", s"$pid:6")
              val heldCallbacks = if (stopMode == "async-error") {
                Vector.empty[String]
              } else if (stage == "ack") {
                Vector(s"$pid:3")
              } else {
                completedCallbacks
              }
              assert(callbacks == heldCallbacks)
              if (stage == "ack") {
                assert(callbackPath.exists())
                eventually(timeout(30.seconds)) {
                  val frames = execution.queryExecutionThread.getStackTrace.map(_.getMethodName)
                  assert(frames.contains("commit") && frames.contains("readInt"))
                }
                assert(ProcessHandle.of(pid).isPresent && ProcessHandle.of(pid).get().isAlive)
              } else {
                if (stopMode == "async-error") assert(semaphore.hasQueuedThreads)
                if (stopMode == "async-error") assert(!callbackPath.exists())
                eventually(timeout(30.seconds)) {
                  val frames = execution.queryExecutionThread.getStackTrace.map(_.getMethodName)
                  assert(frames.contains("planRealTimePartitions"))
                  assert(frames.contains(if (stage == "body") "readBytes" else "readStatus"))
                }
                if (stopMode == "async-error") {
                  injection.failureCreateAtomicRegex = Seq(".*/offsets/0")
                  injection.delayCreateAtomicRegex = Seq.empty
                  semaphore.release()
                }
              }
              if (!forceStop) {
                release.createNewFile()
                assert(PythonRealTimeSinkGate.firstRow.await(30, TimeUnit.SECONDS),
                  "held plan did not deliver row 7 before stop")
                assert(callbacks == completedCallbacks)
              }
              if (stopMode != "async-error") stopper.start()
              stopper.join(10000)
              assert(!stopper.isAlive)
              assert(stopError.get() == null)
              if (stopMode == "async-error") {
                eventually(timeout(30.seconds)) {
                  assert(query.exception.exists(_.cause.getMessage.contains(
                    "STREAMING_ASYNC_OPERATION_FAILED")))
                }
              }
              eventually(timeout(30.seconds)) {
                assert(!execution.queryExecutionThread.isAlive)
                assert(spark.streams.get(query.id) == null, s"uncaught=${uncaught.get()}")
                assert(event.get() != null && event.get().runId == query.runId)
              }
              assert(uncaught.get() == null)
              eventually(timeout(30.seconds)) {
                assert(!ProcessHandle.of(pid).isPresent || !ProcessHandle.of(pid).get().isAlive)
              }
              if (stopMode == "async-error") {
                assert(query.exception.exists(_.cause.getMessage.contains(
                  "STREAMING_ASYNC_OPERATION_FAILED")))
                assert(event.get().errorClassOnException.contains(
                  "STREAMING_ASYNC_OPERATION_FAILED"))
                assert(event.get().exception.exists(_.contains("Fake File System")))
              } else {
                assert(query.exception.isEmpty, query.exception.toString)
                assert(event.get().exception.isEmpty)
              }
              if (!forceStop) {
                assert(callbacks == completedCallbacks)
              } else {
                assert(callbacks == heldCallbacks)
              }
              injection.failureCreateAtomicRegex = Seq.empty
              val restart = Set(("header", "interrupt"), ("ack", "complete"),
                ("ack", "interrupt"), ("response", "async-error")).contains((stage, stopMode))
              if (restart) {
                val restarted = start(gate = false)
                try {
                  eventually(timeout(30.seconds)) {
                    assert(restarted.exception.isEmpty, restarted.exception.toString)
                    assert(restarted.lastProgress != null)
                  }
                } finally restarted.stop()
                assert(restarted.exception.isEmpty, restarted.exception.toString)
                assert(spark.streams.get(restarted.id) == null)
              }
            } finally {
              injection.delayCreateAtomicRegex = Seq.empty
              injection.failureCreateAtomicRegex = Seq.empty
              semaphore.release()
              release.createNewFile()
              PythonRealTimeSinkGate.release.countDown()
              stopper.join(10000)
              if (execution.queryExecutionThread.isAlive) query.stop()
              semaphore.drainPermits()
              spark.streams.removeListener(listener)
              FailureInjectionFileSystem.removePathFromTempToInjectionState(checkpoint.getPath)
            }
          } finally {
            LowLatencyClock.setClock(previousClock)
          }
        }
      }
    }
  }

  Seq("none", "stopWorker", "stop").foreach { firstFailure =>
    test(s"driver cleanup allows explicit retry: failure=$firstFailure") {
      spark.sparkContext
      // Mock process resources to inject cleanup failures without starting a Python process.
      val factory = mock(classOf[PythonWorkerFactory])
      val worker = mock(classOf[PythonWorker])
      val runner = new PythonStreamingSourceRunner(
        mock(classOf[PythonFunction]), StructType.fromDDL("id INT"))
      // These private fields have no public setters; init would launch a real worker.
      def setField(name: String, value: Any): Unit = {
        val field = classOf[PythonStreamingSourceRunner].getDeclaredField(name)
        field.setAccessible(true)
        field.set(runner, value)
      }
      setField("pythonWorkerFactory", Some(factory))
      setField("pythonWorker", Some(worker))
      firstFailure match {
        case "stopWorker" =>
          doThrow(new IllegalStateException("first worker stop failed")).doNothing()
            .when(factory).stopWorker(worker)
        case "stop" =>
          doThrow(new IllegalStateException("first factory stop failed")).doNothing()
            .when(factory).stop()
        case _ =>
      }
      try {
        runner.stop()
        verify(factory).stopWorker(worker)
        verify(factory, times(if (firstFailure == "stopWorker") 0 else 1)).stop()
        clearInvocations(factory)
        runner.stop()
        verify(factory).stopWorker(worker)
        verify(factory).stop()
      } finally {
        setField("pythonWorkerFactory", None)
        runner.stop()
      }
    }
  }

  test("a preinterrupted driver request closes its channel before a later commit") {
    val source = registerSource()
    val ds = new PythonDataSourceV2
    ds.setShortName(sourceName)
    val schema = StructType.fromDDL("id INT")
    val options = CaseInsensitiveStringMap.empty()
    val runner = new PythonStreamingSourceRunner(source.createPythonFunction(
      ds.getOrCreateDataSourceInPython(sourceName, options, Some(schema)).dataSource), schema)
    val failure = new AtomicReference[Throwable]()
    val thread = new UninterruptibleThread("python-rtm-preinterrupted-driver-test") {
      override def run(): Unit = {
        try {
          Thread.currentThread().interrupt()
          intercept[java.nio.channels.ClosedByInterruptException] {
            runner.planRealTimePartitions("""{"0":0}""")
          }
          assert(Thread.currentThread().isInterrupted)
          Thread.interrupted()
          intercept[java.nio.channels.ClosedChannelException] {
            runner.commit("""{"0":0}""")
          }
        } catch {
          case error: Throwable => failure.set(error)
        }
      }
    }
    try {
      runner.init()
      runner.prepareForRealTimeMode()
      thread.start()
      thread.join(10000)
      assert(!thread.isAlive)
      Option(failure.get()).foreach(error => throw error)
    } finally runner.stop()
  }

  test("an interrupted partial driver response rejects a later commit") {
    withTempDir { directory =>
      val marker = new File(directory, "driver")
      val partial = new File(directory, "partial")
      val source = registerSource(sourceScript.replace("import time", "import time\nimport os")
        .replace("self.options = options",
          """self.options = options
            |        with open(self.options["marker"], "w") as output:
            |            output.write(str(os.getpid()))""".stripMargin)
        .replace("def planInputPartitions(self, start):",
          """def planInputPartitions(self, start):
            |        import inspect
            |        stream = inspect.currentframe().f_back.f_locals["outfile"]
            |        stream.write(b"\x00\x00")
            |        stream.flush()
            |        with open(self.options["partial"], "w") as output:
            |            output.write("half header")
            |        time.sleep(600)""".stripMargin))
      val ds = new PythonDataSourceV2
      ds.setShortName(sourceName)
      val schema = StructType.fromDDL("id INT")
      val options = new CaseInsensitiveStringMap(Map(
        "marker" -> marker.getCanonicalPath, "partial" -> partial.getCanonicalPath).asJava)
      val runner = new PythonStreamingSourceRunner(source.createPythonFunction(
        ds.getOrCreateDataSourceInPython(sourceName, options, Some(schema)).dataSource), schema)
      val failure = new AtomicReference[Throwable]()
      val thread = new UninterruptibleThread("python-rtm-partial-driver-response-test") {
        override def run(): Unit = {
          try runner.planRealTimePartitions("""{"0":0}""")
          catch { case error: Throwable => failure.set(error) }
        }
      }
      try {
        runner.init()
        runner.prepareForRealTimeMode()
        thread.start()
        eventually(timeout(10.seconds)) {
          assert(partial.length() > 0)
          assert(thread.getStackTrace.exists(_.getMethodName == "readInt"))
        }
        thread.interrupt()
        thread.join(10000)
        assert(!thread.isAlive)
        assert(failure.get().isInstanceOf[java.nio.channels.ClosedByInterruptException])
        intercept[java.nio.channels.ClosedChannelException] {
          runner.commit("""{"0":0}""")
        }
        runner.stop()
        val input = scala.io.Source.fromFile(marker)
        val pid = try input.mkString.toLong finally input.close()
        eventually(timeout(30.seconds)) {
          assert(!ProcessHandle.of(pid).isPresent || !ProcessHandle.of(pid).get().isAlive)
        }
      } finally {
        thread.interrupt()
        runner.stop()
        thread.join(10000)
      }
    }
  }

  test("approved API preserves opaque and null offsets across checkpoint restart") {
    registerSource(s"""
      |from pyspark.sql.datasource import DataSource, DataSourceStreamReader, InputPartition
      |from pyspark.sql.streaming.datasource import SupportsRealTimeMode
      |
      |class Reader(DataSourceStreamReader, SupportsRealTimeMode):
      |    def __init__(self, options):
      |        self.end = int(options["end"])
      |    def initialOffset(self):
      |        return {"shards": {"a": {"cursor": 17}, "b": None}}
      |    def read(self, partition):
      |        raise AssertionError("Use poll")
      |    def planInputPartitions(self, start):
      |        if start["shards"]["a"]["cursor"] >= self.end:
      |            return []
      |        return [InputPartition({"id": key, "position": start["shards"][key]})
      |                for key in ("b", "a")]
      |    def open(self, partition):
      |        self.id = partition.value["id"]
      |        self.position = partition.value["position"]
      |        self.polled = False
      |    def poll(self, timeout):
      |        if self.polled:
      |            return iter([]), {"id": self.id, "position": self.position}
      |        self.polled = True
      |        value = -1 if self.position is None else self.position["cursor"] + 1
      |        if self.position is not None:
      |            self.position = {"cursor": value}
      |        return iter([(value,)]), {"id": self.id, "position": self.position}
      |    def mergeOffsets(self, start, offsets):
      |        return {"shards": {entry["offset"]["id"]: entry["offset"]["position"]
      |                           for entry in offsets}}
      |
      |class $sourceName(DataSource):
      |    def schema(self):
      |        return "id INT"
      |    def streamReader(self, schema):
      |        return Reader(self.options)
      |""".stripMargin)
    withSQLConf(
      SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
      SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "0ms",
      SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key -> "false") {
      withTempDir { directory =>
        val previousClock = LowLatencyClock.getClock
        val seen = spark.sparkContext.collectionAccumulator[java.lang.Integer]
        try {
          Seq(18, 19).foreach { end =>
            val clock = new ManualClock(0L)
            LowLatencyClock.setClock(clock)
            PythonRealTimeSinkGate.firstRow = new CountDownLatch(2)
            PythonRealTimeSinkGate.release = new CountDownLatch(1)
            val query = spark.readStream.format(sourceName).option("end", end).load()
              .writeStream.outputMode("update").option("checkpointLocation", directory.toString)
              .option("mode", "atLeastOnce").foreach(new ForeachWriter[Row] {
                override def open(partitionId: Long, epochId: Long): Boolean = true
                override def process(row: Row): Unit = {
                  seen.add(row.getInt(0))
                  PythonRealTimeSinkGate.firstRow.countDown()
                  require(PythonRealTimeSinkGate.release.await(90, TimeUnit.SECONDS))
                }
                override def close(errorOrNull: Throwable): Unit = {}
              }).trigger(RealTimeTrigger("1 second")).start()
            try {
              assert(PythonRealTimeSinkGate.firstRow.await(60, TimeUnit.SECONDS),
                query.exception.toString)
              clock.setTime(2000L)
              PythonRealTimeSinkGate.release.countDown()
              eventually(timeout(45.seconds)) {
                assert(query.exception.isEmpty, query.exception.toString)
                val expected = if (end == 18) Vector(-1, 18) else Vector(-1, -1, 18, 19)
                assert(seen.value.asScala.map(_.intValue()).toVector.sorted == expected.sorted)
                assert(query.lastProgress != null)
                assert(parse(query.lastProgress.sources.head.endOffset) ==
                  parse(s"""{"shards":{"a":{"cursor":$end},"b":null}}"""))
              }
            } finally {
              PythonRealTimeSinkGate.release.countDown()
              query.stop()
            }
          }
        } finally {
          LowLatencyClock.setClock(previousClock)
        }
      }
    }
  }

  Seq("rows", "empty", "iterator-error").foreach { mode =>
    test(s"positive-budget zero-delay response uses normal transport - $mode") {
      val response = mode match {
        case "empty" => "return iter([]), self.start"
        case "iterator-error" =>
          """def records():
            |            yield (1,)
            |            raise RuntimeError('initial iterator failed')
            |        return records(), 3""".stripMargin
        case _ => "return iter([(1,), (2,), (3,)]), 3"
      }
      val source = registerSource(sourceScript.replace(
        "assert timeout <= float(self.options.get(\"maxpolltimeout\", \"1\"))",
        "assert timeout == 0").replace(
        "return iter([(self.start + i,) for i in (1, 2, 3)]), self.start + 3", response))
      val ds = new PythonDataSourceV2
      ds.setShortName(sourceName)
      val schema = StructType.fromDDL("id INT")
      val options = new CaseInsensitiveStringMap(Map("end" -> "100").asJava)
      val driver = PythonMicroBatchStream.createPythonStreamingSourceRunner(
        ds, sourceName, schema, options)
      try {
        driver.init()
        driver.prepareForRealTimeMode()
        val partition = driver.planRealTimePartitions("""{"0":5}""").head
        val function = source.createPythonFunction(
          ds.getOrCreateDataSourceInPython(sourceName, options, Some(schema)).dataSource)
        val reports = spark.sparkContext.collectionAccumulator[PartitionOffsetWithIndex]
        def run(): Vector[Vector[Int]] =
          spark.sparkContext.parallelize(Seq(partition), 1).map { input =>
            val previousClock = LowLatencyClock.getClock
            LowLatencyClock.setClock(new ManualClock(0L))
            try {
              // Each replacement attempt receives a positive budget before its response overruns.
              (1 to 2).map { _ =>
                LowLatencyClock.getClock.asInstanceOf[ManualClock].setTime(0L)
                val reader = new PythonRealTimePartitionReaderFactory(
                  function, schema, 1, 0L, function.envVars.asScala.toMap, None)
                  .createReader(PythonRealTimeInputPartition(0, input))
                  .asInstanceOf[SupportsRealTimeBatchRead]
                val wrapper = new RealTimeBatchReaderWrap(reader, 20L, reports)
                try {
                  assert(reader.completedOffset.isEmpty)
                  val rows = Vector.newBuilder[Int]
                  val outcome = Try {
                    val first = reader.readNext(20L)
                    LowLatencyClock.getClock.asInstanceOf[ManualClock].setTime(1000L)
                    if (first) rows += reader.get().getInt(0)
                    while (wrapper.next()) rows += wrapper.get().getInt(0)
                  }
                  if (mode.endsWith("error")) {
                    val message = outcome.failed.get.getMessage
                    assert(message.contains("initial iterator failed"))
                    assert(reader.completedOffset.isEmpty)
                    assert(Try(wrapper.close()).isFailure)
                    assert(Try(reader.stopPolling()).isFailure)
                    throw outcome.failed.get
                  } else {
                    outcome.get
                    assert(!wrapper.next())
                    assert(reader.completedOffset.nonEmpty)
                    wrapper.close()
                  }
                  rows.result()
                } finally reader.close()
              }.toVector
            } finally LowLatencyClock.setClock(previousClock)
          }.collect().head
        if (mode.endsWith("error")) {
          val error = intercept[SparkException] { run() }
          assert(error.getMessage.contains("initial iterator failed"))
          assert(reports.value.isEmpty)
        } else {
          val expectedRows = if (mode == "rows") Vector(1, 2, 3) else Vector.empty
          assert(run() == Vector(expectedRows, expectedRows))
          val token = if (mode == "empty") "5" else "3"
          assert(reports.value.size() == 2)
          reports.value.asScala.foreach { report =>
            assert(parse(report.partitionOffset.asInstanceOf[PythonStreamingSourcePartitionOffset]
              .json) == parse(s"""{"partition":0,"offset":$token}"""))
          }
        }
      } finally driver.stop()
    }
  }


  Seq(false, true).foreach { expiresAtDispatch =>
    test(s"an expired first executor poll is declined on retry - race=$expiresAtDispatch") {
      val source = registerSource(sourceScript.replace(
        "assert timeout <= float(self.options.get(\"maxpolltimeout\", \"1\"))",
        "raise AssertionError('An expired poll was invoked')"))
      val ds = new PythonDataSourceV2
      ds.setShortName(sourceName)
      val schema = StructType.fromDDL("id INT")
      val options = new CaseInsensitiveStringMap(Map("end" -> "100").asJava)
      val driver = PythonMicroBatchStream.createPythonStreamingSourceRunner(
        ds, sourceName, schema, options)
      try {
        driver.init()
        driver.prepareForRealTimeMode()
        val planned = driver.planRealTimePartitions("""{"0":5}""")
        assert(planned.length == 1)
        val partition = planned.head
        val function = source.createPythonFunction(
          ds.getOrCreateDataSourceInPython(sourceName, options, Some(schema)).dataSource)
        val reports = spark.sparkContext.collectionAccumulator[PartitionOffsetWithIndex]
        spark.sparkContext.parallelize(Seq(partition), 1).foreach { input =>
          val previousClock = LowLatencyClock.getClock
          try {
            (1 to 2).foreach { _ =>
              val reader = new PythonRealTimePartitionReaderFactory(
                function, schema, 1, 0L, function.envVars.asScala.toMap, None)
                .createReader(PythonRealTimeInputPartition(0, input))
                .asInstanceOf[SupportsRealTimeBatchRead]
              val clock = new ManualClock(1000L) {
                private var reads = 0
                override def getTimeMillis(): Long = {
                  reads += 1
                  if (expiresAtDispatch && reads == 1) 0L else 1000L
                }
              }
              LowLatencyClock.setClock(clock)
              val wrapper = new RealTimeBatchReaderWrap(reader, 20L, reports)
              try {
                assert(reader.completedOffset.isEmpty)
                assert(!wrapper.next())
                assert(!wrapper.next())
                assert(!reader.readNext(20L))
                assert(reader.completedOffset.isEmpty)
              } finally wrapper.close()
            }
          } finally LowLatencyClock.setClock(previousClock)
        }
        assert(reports.value.isEmpty)
        assert(parse(driver.mergeOffsets(Array.empty)) == parse("""{"0":5}"""))
      } finally driver.stop()
    }
  }

  test("an expired unread peer retains its start alongside completed progress") {
    val source = registerSource(sourceScript.replace(
      "return [InputPartition(start[\"0\"])]",
      "return [InputPartition(value) for value in start.values()]").replace(
      "assert timeout <= float(self.options.get(\"maxpolltimeout\", \"1\"))",
      "assert timeout == 0").replace(
      "return iter([(self.start + i,) for i in (1, 2, 3)]), self.start + 3",
      "assert self.start != 9; return iter([(8,)]), 8"))
    val ds = new PythonDataSourceV2
    ds.setShortName(sourceName)
    val schema = StructType.fromDDL("id INT")
    val options = new CaseInsensitiveStringMap(Map("end" -> "100").asJava)
    val driver = PythonMicroBatchStream.createPythonStreamingSourceRunner(
      ds, sourceName, schema, options)
    try {
      driver.init()
      driver.prepareForRealTimeMode()
      val partitions = driver.planRealTimePartitions("""{"0":5,"1":9}""")
      val function = source.createPythonFunction(
        ds.getOrCreateDataSourceInPython(sourceName, options, Some(schema)).dataSource)
      val reports = spark.sparkContext.collectionAccumulator[PartitionOffsetWithIndex]
      val rows = spark.sparkContext.parallelize(partitions.zipWithIndex.toSeq, 1)
        .flatMap { case (partition, index) =>
          val reader = new PythonRealTimePartitionReaderFactory(
            function, schema, 1, 0L, function.envVars.asScala.toMap, None)
            .createReader(PythonRealTimeInputPartition(index, partition))
            .asInstanceOf[SupportsRealTimeBatchRead]
          val previousClock = LowLatencyClock.getClock
          LowLatencyClock.setClock(new ManualClock(if (index == 0) 0L else 1000L))
          val wrapper = new RealTimeBatchReaderWrap(reader, 20L, reports)
          try {
            val result = Vector.newBuilder[Int]
            val first = reader.readNext(20L)
            LowLatencyClock.getClock.asInstanceOf[ManualClock].setTime(1000L)
            if (first) result += reader.get().getInt(0)
            while (wrapper.next()) result += wrapper.get().getInt(0)
            result.result()
          } finally {
            try wrapper.close() finally LowLatencyClock.setClock(previousClock)
          }
        }.collect().toVector
      assert(rows == Vector(8))
      val positions = reports.value.asScala.map(_.partitionOffset
        .asInstanceOf[PythonStreamingSourcePartitionOffset].json).toArray
      assert(positions.length == 1)
      val merged = driver.mergeOffsets(positions)
      assert(parse(merged) == parse("""{"0":8,"1":9}"""))
      assert(driver.planRealTimePartitions(merged).length == 2)
    } finally driver.stop()
  }

  test("custom mergeOffsets receives the checkpointed start after restart") {
    val script = sourceScript.replace("import time", "import time\nimport json").replace(
      "    def open(self, partition):",
      """    def mergeOffsets(self, start, offsets):
        |        with open(self.options["mergepath"], "a") as output:
        |            output.write(json.dumps(start) + chr(10))
        |        merged = dict(start)
        |        merged.update({str(o["partition"]): o["offset"] for o in offsets})
        |        return merged
        |    def open(self, partition):""".stripMargin)
    registerSource(script)
    withSQLConf(
      SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
      SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key ->
        "false") {
      withTempDir { directory =>
        val checkpoint = new File(directory, "checkpoint").getCanonicalPath
        val merges = new File(directory, "merges")
        val offsets = new OffsetSeqLog(spark, new File(checkpoint, "offsets").getCanonicalPath)
        val commits = new CommitLog(spark, new File(checkpoint, "commits").getCanonicalPath)
        def start(): StreamingQuery = {
          spark.readStream.format(sourceName).option("end", "1000000")
            .option("idleafter", "true").option("mergepath", merges.getCanonicalPath).load()
            .writeStream.outputMode("update").option("checkpointLocation", checkpoint)
            .foreach(new ForeachWriter[Row] {
              override def open(partitionId: Long, epochId: Long): Boolean = true
              override def process(row: Row): Unit = {}
              override def close(errorOrNull: Throwable): Unit = {}
            }).trigger(RealTimeTrigger("1 second")).start()
        }
        def mergeStarts(): Seq[org.json4s.JValue] = {
          val input = scala.io.Source.fromFile(merges)
          try input.getLines().map(parse(_)).toVector finally input.close()
        }

        val first = start()
        try {
          eventually(timeout(45.seconds)) {
            assert(first.exception.isEmpty, first.exception.toString)
            assert(commits.getLatest().exists(_._1 >= 1))
          }
        } finally first.stop()
        val committed = parse(offsets.get(commits.getLatest().get._1).get.offsets.flatten.head
          .json())
        assert(committed != parse("""{"0":0}"""))
        val mergedBefore = mergeStarts().length

        val restarted = start()
        try {
          eventually(timeout(45.seconds)) {
            assert(restarted.exception.isEmpty, restarted.exception.toString)
            assert(mergeStarts().length > mergedBefore)
          }
        } finally restarted.stop()
        assert(mergeStarts()(mergedBefore) == committed)
      }
    }
  }

  private def modeSwitchScript(custom: Boolean): String = {
    val merge = if (custom) {
      """    def mergeOffsets(self, start, offsets):
        |        merged = dict(start, shards=dict(start["shards"]))
        |        for report in offsets:
        |            merged["shards"][str(report["partition"])] = report["offset"]
        |        return merged
        |""".stripMargin
    } else ""
    s"""
       |import json
       |import time
       |from pyspark.sql.datasource import DataSource, DataSourceStreamReader, InputPartition
       |from pyspark.sql.streaming.datasource import SupportsRealTimeMode
       |
       |class Reader(DataSourceStreamReader, SupportsRealTimeMode):
       |    def __init__(self, options):
       |        self.options = options
       |        self.end = int(options["end"])
       |    def shape(self, position):
       |        return ${if (custom) "{'shards': {'0': position}, 'version': 2}"
                         else "{'0': position}"}
       |    def position(self, offset):
       |        return ${if (custom) "offset['shards']['0']" else "offset['0']"}
       |    def record(self, method, start):
       |        with open(self.options["plannedpath"], "a") as output:
       |            output.write(json.dumps({"method": method, "start": start}) + chr(10))
       |    def initialOffset(self):
       |        return self.shape(0)
       |    def latestOffset(self):
       |        return self.shape(self.end)
       |    def partitions(self, start, end):
       |        self.record("partitions", start)
       |        s, e = self.position(start), self.position(end)
       |        return [InputPartition((s, e))] if e > s else []
       |    def read(self, partition):
       |        s, e = partition.value
       |        return iter((i,) for i in range(s + 1, e + 1))
       |    def planInputPartitions(self, start):
       |        self.record("planInputPartitions", start)
       |        s = self.position(start)
       |        return [InputPartition(s)] if s < self.end else []
       |    def open(self, partition):
       |        self.start = partition.value
       |        self.polled = False
       |    def poll(self, timeout):
       |        if self.polled:
       |            time.sleep(min(timeout, 0.01))
       |            return iter([]), self.end
       |        self.polled = True
       |        return iter((i,) for i in range(self.start + 1, self.end + 1)), self.end
       |$merge
       |class $sourceName(DataSource):
       |    def schema(self):
       |        return "id INT"
       |    def streamReader(self, schema):
       |        return Reader(self.options)
       |""".stripMargin
  }

  Seq(("MBM", false), ("RTM", false), ("MBM", true)).foreach { case (first, custom) =>
    val shapeName = if (custom) "custom" else "ordinal"
    test(s"Python source mode switch keeps durable offsets - first=$first offsets=$shapeName") {
      registerSource(modeSwitchScript(custom))
      def shape(position: Int): org.json4s.JValue = parse(if (custom) {
        s"""{"shards":{"0":$position},"version":2}"""
      } else {
        s"""{"0":$position}"""
      })
      // Leave these keys absent so RTM defaults and MBM checkpoint recovery are exercised.
      val defaultKeys = Seq(SQLConf.STATE_STORE_CHECKPOINT_FORMAT_VERSION.key,
        SQLConf.STATE_STORE_PROVIDER_CLASS.key, SQLConf.SORT_BEFORE_REPARTITION.key)
      val saved = defaultKeys.map { key =>
        key -> spark.sessionState.conf.getAllConfs.get(key)
      }.toMap
      try {
        defaultKeys.foreach(spark.conf.unset)
        withSQLConf(
          SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
          SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "0ms",
          SQLConf.STREAMING_REAL_TIME_MODE_ALLOWLIST_CHECK.key -> "true",
          SQLConf.STREAMING_OFFSET_LOG_FORMAT_VERSION.key -> "1",
          SQLConf.ENABLE_STREAMING_SOURCE_EVOLUTION.key -> "false",
          SQLConf.STREAMING_STOP_TIMEOUT.key -> "30000ms",
          SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key ->
            "false") {
          withTempDir { directory =>
            val checkpoint = new File(directory, "checkpoint")
            val commits = new CommitLog(spark, new File(checkpoint, "commits").getCanonicalPath)
            val offsets = new OffsetSeqLog(spark, new File(checkpoint, "offsets").getCanonicalPath)
            val seen = spark.sparkContext.collectionAccumulator[String]
            var allCommitted = Vector.empty[Int]
            (1 to 3).foreach { run =>
              val realTime = if (first == "RTM") run != 2 else run == 2
              val start = (run - 1) * 3
              val end = run * 3
              val previous = commits.getLatest().map(_._1).getOrElse(-1L)
              val plans = new File(directory, s"planned-$run.jsonl")
              val creationSettings = if (run == 1 && first == "MBM") {
                Seq(SQLConf.STATE_STORE_CHECKPOINT_FORMAT_VERSION.key -> "2",
                  SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider]
                    .getName)
              } else Seq.empty
              withSQLConf(creationSettings: _*) {
                if (!realTime && run > 1) {
                  assert(spark.sessionState.conf.stateStoreCheckpointFormatVersion == 1)
                }
                val terminated =
                  new AtomicReference[StreamingQueryListener.QueryTerminatedEvent]()
                val listener = new StreamingQueryListener {
                  override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent)
                      : Unit = {}
                  override def onQueryProgress(event: StreamingQueryListener.QueryProgressEvent)
                      : Unit = {}
                  override def onQueryTerminated(event: StreamingQueryListener.QueryTerminatedEvent)
                      : Unit = terminated.set(event)
                }
                spark.streams.addListener(listener)
                var query: StreamingQuery = null
                var primary: Throwable = null
                try {
                  query = spark.readStream.format(sourceName).option("end", end)
                    .option("plannedPath", plans.getCanonicalPath).load()
                    .writeStream.outputMode("update").option("mode", "atLeastOnce")
                    .option("asyncProgressTrackingEnabled", "false")
                    .option("checkpointLocation", checkpoint.getCanonicalPath)
                    .foreach(new ForeachWriter[Row] {
                      private var epoch = -1L
                      override def open(partitionId: Long, epochId: Long): Boolean = {
                        epoch = epochId
                        true
                      }
                      override def process(row: Row): Unit = {
                        seen.add(s"$run,$epoch,${row.getInt(0)}")
                      }
                      override def close(errorOrNull: Throwable): Unit = {}
                    }).trigger(if (realTime) RealTimeTrigger("1 second")
                      else Trigger.ProcessingTime("1 second")).start()
                  eventually(timeout(45.seconds)) {
                    assert(query.exception.isDefined || commits.getLatest().exists {
                      case (id, _) => id > previous && offsets.get(id).exists { entry =>
                        parse(entry.offsets.flatten.head.json()) == shape(end)
                      }
                    })
                  }
                  query.exception.foreach(throw _)
                  val execution = query.asInstanceOf[StreamingQueryWrapper].streamingQuery
                  assert(!execution.isInstanceOf[AsyncProgressTrackingMicroBatchExecution])
                  assert(execution.trigger.isInstanceOf[RealTimeTrigger] == realTime)
                  assert(execution.lastExecution.executedPlan.exists {
                    case _: RealTimeStreamScanExec => true
                    case _ => false
                  } == realTime)
                  val conf = execution.sparkSessionForStream.sessionState.conf
                  assert(conf.stateStoreCheckpointFormatVersion == 2)
                  assert(!conf.getConf(
                    SQLConf.STREAMING_REAL_TIME_MODE_DANGEROUSLY_ALLOW_CHECKPOINT_V1))
                  info(s"Mode switch run=$run realTime=$realTime provider=" +
                    conf.getConf(SQLConf.STATE_STORE_PROVIDER_CLASS))
                } catch {
                  case NonFatal(error) =>
                    primary = error
                    throw error
                } finally {
                  try {
                    if (query != null) {
                      try query.stop() catch {
                        case NonFatal(error) if primary != null => primary.addSuppressed(error)
                      }
                      if (primary == null) {
                        assert(!query.isActive)
                        query.exception.foreach(throw _)
                        spark.sparkContext.listenerBus.waitUntilEmpty(10000)
                        assert(terminated.get() != null)
                        assert(terminated.get().runId == query.runId)
                        assert(terminated.get().exception.isEmpty)
                      }
                    }
                  } finally spark.streams.removeListener(listener)
                }
              }
              val committed = commits.listBatchesOnDisk.filter(_ > previous).toSet
              assert(committed.nonEmpty)
              info(s"Mode switch run=$run commits=${commits.listBatchesOnDisk.toSeq} " +
                s"offsets=${offsets.listBatchesOnDisk.toSeq}")
              committed.foreach { id =>
                assert(Files.readString(new File(checkpoint, s"commits/$id").toPath)
                  .linesIterator.next() == "v2")
              }
              offsets.listBatchesOnDisk.filter(_ > previous).foreach { id =>
                assert(Files.readString(new File(checkpoint, s"offsets/$id").toPath)
                  .linesIterator.next() == "v1")
              }
              val durable = offsets.get(commits.getLatest().get._1).get.offsets.flatten
              assert(durable.length == 1)
              assert(parse(durable.head.json()) == shape(end))
              val planned = Files.readAllLines(plans.toPath).asScala.map(parse(_))
              assert(planned.nonEmpty)
              assert((planned.head \ "start") == shape(start))
              assert(planned.forall { entry =>
                val restored = entry \ "start"
                restored == shape(start) || restored == shape(end)
              })
              val ids = seen.value.asScala.toVector.flatMap { row =>
                val parts = row.split(",")
                if (parts(0).toInt == run && committed.contains(parts(1).toLong)) {
                  Some(parts(2).toInt)
                } else None
              }.sorted
              assert(ids == ((start + 1) to end).toVector)
              allCommitted ++= ids
            }
            assert(allCommitted.sorted == (1 to 9).toVector)
          }
        }
      } finally {
        saved.foreach {
          case (key, Some(value)) => spark.conf.set(key, value)
          case (key, None) => spark.conf.unset(key)
        }
      }
      assert(defaultKeys.map { key =>
        key -> spark.sessionState.conf.getAllConfs.get(key)
      }.toMap == saved)
    }
  }

  for {
    async <- Seq(false, true)
    startFormat <- Seq("ordinal", "mixed", "opaque")
  } {
    test(s"partial Python reports preserve the durable start and restart - " +
        s"async=$async start=$startFormat") {
      def offsetJson(position: Int): String = startFormat match {
        case "ordinal" => s"""{"0":$position,"1":9}"""
        case "mixed" => s"""{"0":$position,"1":9,"version":2}"""
        case "opaque" => s"""{"shards":{"0":$position,"1":9},"version":2}"""
      }
      val script = sourceScript.replace("import time", "import time\nimport json").replace(
        """return {"0": 0}""", """return {"0": 5, "1": 9}""").replace(
        """        if start["0"] >= int(self.options.get("end", "3")):
          |            return []
          |        return [InputPartition(start["0"])]""".stripMargin,
        """        with open(self.options["planpath"], "a") as output:
          |            output.write(json.dumps(start) + chr(10))
          |        if start["0"] >= int(self.options["end"]):
          |            return []
          |        return [InputPartition(start["0"]), InputPartition(start["1"])]""".stripMargin)
        .replace(
          "return iter([(self.start + i,) for i in (1, 2, 3)]), self.start + 3",
          """assert self.start != 9, "Unread peer was polled"
            |        return iter([(self.start + 5,)]), self.start + 5""".stripMargin)
      val nativeScript = if (startFormat == "ordinal") script else {
        val native = script.replace("""return {"0": 5, "1": 9}""",
          s"return ${offsetJson(5)}")
          .replace(s"class $sourceName(DataSource):", s"""
            |class CustomReader(Reader):
            |    def mergeOffsets(self, start, offsets):
            |        result = json.loads(json.dumps(start))
            |        target = result["shards"] if "shards" in result else result
            |        target.update({str(o["partition"]): o["offset"] for o in offsets})
            |        return result
            |
            |class $sourceName(DataSource):""".stripMargin)
          .replace("return Reader(self.options)",
            """return (Reader if self.options.get("inheriteddefault") == "true"
              |                else CustomReader)(self.options)""".stripMargin)
        if (startFormat == "opaque") {
          native.replace("""start["0"]""", """start["shards"]["0"]""")
            .replace("""start["1"]""", """start["shards"]["1"]""")
        } else native
      }
      registerSource(nativeScript)
      withSQLConf(
        SQLConf.STREAMING_REAL_TIME_MODE_ALLOWLIST_CHECK.key -> "true",
        SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
        SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "0ms",
        SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key ->
          async.toString) {
        withTempDir { directory =>
          val checkpoint = new File(directory, "checkpoint")
          val previousClock = LowLatencyClock.getClock
          try {
            Seq((5, 10), (10, 15)).foreach { case (start, end) =>
              LowLatencyClock.setClock(new ManualClock(0L))
              val plans = new File(directory, s"plan-$start")
              val seen = spark.sparkContext.collectionAccumulator[java.lang.Integer]
              PythonRealTimeSinkGate.firstRow = new CountDownLatch(1)
              PythonRealTimeSinkGate.release = new CountDownLatch(1)
              // An unprobed peer isolates missing-report protection.
              val query = spark.readStream.format(sourceName).option("end", end)
                .option("planpath", plans.getCanonicalPath).load().as[Int]
                .mapPartitions { input =>
                  // The unprobed peer has no admitted response or completion report.
                  if (TaskContext.get().partitionId() == 1) Iterator.empty else input
                }.writeStream
                .outputMode("update").option("checkpointLocation", checkpoint.getCanonicalPath)
                .option("mode", "atLeastOnce").option("asyncProgressTrackingEnabled", async)
                .foreach(new ForeachWriter[Int] {
                  override def open(partitionId: Long, epochId: Long): Boolean = true
                  override def process(row: Int): Unit = {
                    seen.add(row)
                    LowLatencyClock.getClock.asInstanceOf[ManualClock].setTime(2000L)
                    PythonRealTimeSinkGate.firstRow.countDown()
                    require(PythonRealTimeSinkGate.release.await(30, TimeUnit.SECONDS))
                  }
                  override def close(errorOrNull: Throwable): Unit = {}
                }).trigger(RealTimeTrigger("1 second")).start()
              val execution = query.asInstanceOf[StreamingQueryWrapper].streamingQuery
              try {
                assert(PythonRealTimeSinkGate.firstRow.await(30, TimeUnit.SECONDS),
                  query.exception.toString)
                val scans = execution.lastExecution.executedPlan.collect {
                  case scan: RealTimeStreamScanExec => scan
                }
                assert(scans.size == 1)
                assert(scans.head.inputPartitions.size == 2)
                PythonRealTimeSinkGate.release.countDown()
                val commits = new CommitLog(
                  spark, new File(checkpoint, "commits").getCanonicalPath)
                val offsets = new OffsetSeqLog(
                  spark, new File(checkpoint, "offsets").getCanonicalPath)
                eventually(timeout(45.seconds)) {
                  assert(query.exception.isEmpty, query.exception.toString)
                  assert(query.lastProgress != null)
                  assert(parse(query.lastProgress.sources.head.endOffset) ==
                    parse(offsetJson(end)))
                  assert(seen.value.asScala.map(_.intValue()).toVector == Vector(end))
                  val reported = scans.head.endOffsetsAccumulator.value.asScala.toVector
                  assert(reported.size == 1)
                  assert(reported.head.index == 0)
                  assert(parse(reported.head.partitionOffset
                    .asInstanceOf[PythonStreamingSourcePartitionOffset].json) ==
                    parse(s"""{"partition":0,"offset":$end}"""))
                  val committed = commits.getLatest().get._1
                  val durable = offsets.get(committed).get.offsets.flatten
                  assert(durable.length == 1)
                  assert(parse(durable.head.json()) == parse(offsetJson(end)))
                }
              } finally {
                PythonRealTimeSinkGate.release.countDown()
                query.stop()
              }
              val input = scala.io.Source.fromFile(plans)
              val first = try input.getLines().next() finally input.close()
              assert(parse(first) == parse(offsetJson(start)))

              if (end == 10) {
                val offsets = new OffsetSeqLog(
                  spark, new File(checkpoint, "offsets").getCanonicalPath)
                val commits = new CommitLog(
                  spark, new File(checkpoint, "commits").getCanonicalPath)
                val previousCommit = commits.getLatest().get
                val rawOffsetId = offsets.getLatest().get._1
                info(s"Raw offset head $rawOffsetId; committed head ${previousCommit._1}")
                val committed = offsets.get(previousCommit._1).get.offsets.flatten
                assert(committed.length == 1)
                assert(parse(committed.head.json()) == parse(offsetJson(10)))
                PythonRealTimeSinkGate.firstRow = new CountDownLatch(1)
                PythonRealTimeSinkGate.release = new CountDownLatch(1)
                val failedPlans = new File(directory, "failed-plan")
                LowLatencyClock.setClock(new ManualClock(0L))
                val failing = spark.readStream.format(sourceName).option("end", 15)
                  .option("inheriteddefault", (startFormat != "ordinal").toString)
                  .option("planpath", failedPlans.getCanonicalPath).load().as[Int]
                  .mapPartitions { input =>
                    if (TaskContext.get().partitionId() == 1) Iterator.empty else input
                  }.writeStream.outputMode("update")
                  .option("checkpointLocation", checkpoint.getCanonicalPath)
                  .option("mode", "atLeastOnce").option("asyncProgressTrackingEnabled", async)
                  .foreach(new ForeachWriter[Int] {
                    override def open(partitionId: Long, epochId: Long): Boolean = true
                    override def process(row: Int): Unit = {
                      assert(row == 15)
                      LowLatencyClock.getClock.asInstanceOf[ManualClock].setTime(2000L)
                      PythonRealTimeSinkGate.firstRow.countDown()
                      require(PythonRealTimeSinkGate.release.await(30, TimeUnit.SECONDS))
                      if (startFormat == "ordinal") {
                        throw new IllegalStateException(
                          "intentional preserved checkpoint sink failure")
                      }
                    }
                    override def close(errorOrNull: Throwable): Unit = {}
                  }).trigger(RealTimeTrigger("1 second")).start()
                try {
                  if (startFormat == "ordinal") {
                    assert(PythonRealTimeSinkGate.firstRow.await(30, TimeUnit.SECONDS),
                      failing.exception.toString)
                    val failedInput = scala.io.Source.fromFile(failedPlans)
                    val recoveredStart =
                      try failedInput.getLines().next() finally failedInput.close()
                    assert(parse(recoveredStart) == parse(offsetJson(10)))
                    val recoveredOffsets = new OffsetSeqLog(
                      spark, new File(checkpoint, "offsets").getCanonicalPath)
                    val recoveredCommits = new CommitLog(
                      spark, new File(checkpoint, "commits").getCanonicalPath)
                    assert(recoveredOffsets.getLatest().get._1 == previousCommit._1)
                    assert(recoveredCommits.getLatest().get._1 == previousCommit._1)
                    val recovered = recoveredOffsets.get(previousCommit._1).get.offsets.flatten
                    assert(recovered.length == 1)
                    assert(parse(recovered.head.json()) == parse(offsetJson(10)))
                    PythonRealTimeSinkGate.release.countDown()
                  }
                  val error = intercept[StreamingQueryException] {
                    failing.awaitTermination(60000)
                  }
                  val expected = if (startFormat == "ordinal") {
                    "intentional preserved checkpoint sink failure"
                  } else "Implement mergeOffsets() when using a custom starting offset format. " +
                    "The implementation must include a partition's starting offset if none of " +
                    "its poll() calls complete during the trigger interval."
                  assert(error.getMessage.contains(expected), error.getMessage)
                  if (startFormat != "ordinal") {
                    assert(PythonRealTimeSinkGate.firstRow.getCount == 1)
                  }
                } finally {
                  PythonRealTimeSinkGate.release.countDown()
                  failing.stop()
                }
                val failedOffsets = new OffsetSeqLog(
                  spark, new File(checkpoint, "offsets").getCanonicalPath)
                val failedCommits = new CommitLog(
                  spark, new File(checkpoint, "commits").getCanonicalPath)
                assert(failedOffsets.getLatest().get._1 == previousCommit._1)
                assert(failedCommits.getLatest().get._1 == previousCommit._1)
                val durable = failedOffsets.get(previousCommit._1).get.offsets.flatten
                assert(durable.length == 1)
                assert(parse(durable.head.json()) == parse(offsetJson(10)))
                if (startFormat == "ordinal") {
                  val failedInput = scala.io.Source.fromFile(failedPlans)
                  val failedStart = try failedInput.getLines().next() finally failedInput.close()
                  assert(parse(failedStart) == parse(offsetJson(10)))
                } else {
                  assert(!failedPlans.exists())
                }
              }
            }
          } finally LowLatencyClock.setClock(previousClock)
        }
      }
    }
  }

  test("missing completion and completed None remain distinct through worker transport") {
    val source = registerSource(sourceScript.replace(
      "return iter([(self.start + i,) for i in (1, 2, 3)]), self.start + 3",
      "return iter([]), None"))
    // A zero delay polls once per window, so the single read below always completes.
    withSQLConf(SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "0") {
      val ds = new PythonDataSourceV2
      ds.setShortName(sourceName)
      val schema = StructType.fromDDL("id INT")
      val options = CaseInsensitiveStringMap.empty()
      val runner = PythonMicroBatchStream.createPythonStreamingSourceRunner(
        ds, sourceName, schema, options)
      try {
        runner.init()
        runner.prepareForRealTimeMode()
        val pairs = runner.planRealTimePartitions("""{"0": 2}""")
        assert(pairs.length == 1)
        val function = source.createPythonFunction(
          ds.getOrCreateDataSourceInPython(sourceName, options, Some(schema)).dataSource)
        val positions = spark.sparkContext.parallelize(pairs.toSeq, 1).map { pair =>
          val previousClock = LowLatencyClock.getClock
          LowLatencyClock.setClock(new ManualClock(0L))
          try {
            val reader = new PythonRealTimePartitionReaderFactory(
              function, schema, 1, 0L, function.envVars.asScala.toMap, None)
              .createReader(PythonRealTimeInputPartition(0, pair))
              .asInstanceOf[SupportsRealTimeBatchRead]
            var primaryError: Throwable = null
            try {
              val start = reader.completedOffset
              assert(!reader.readNext(1000L))
              val end = reader.completedOffset.get
                .asInstanceOf[PythonStreamingSourcePartitionOffset].json
              (start, end)
            } catch {
              case error: Throwable =>
                primaryError = error
                throw error
            } finally {
              try reader.close() catch {
                case error: Throwable =>
                  if (primaryError == null) throw error
                  if (primaryError ne error) primaryError.addSuppressed(error)
              }
            }
          } finally LowLatencyClock.setClock(previousClock)
        }.collect()
        assert(positions.head._1.isEmpty)
        assert(parse(positions.head._2) == parse("""{"partition":0,"offset":null}"""))
        assert(parse(runner.mergeOffsets(Array(positions.head._2))) == parse("""{"0":null}"""))
        runner.planRealTimePartitions("""{"0": 3}""")
        assert(parse(runner.mergeOffsets(Array.empty)) == parse("""{"0":3}"""))
      } finally runner.stop()
    }
  }

  private val admissionSourceName = "AdmissionPythonSource"
  // The option `limit` selects the default read limit, `kind` the reader's capabilities, and
  // `markerdir` a directory where real-time planning and polling leave marker files.
  private val admissionSourceScript = s"""
    |import os
    |from dataclasses import dataclass
    |from pyspark.sql.datasource import DataSource, DataSourceStreamReader, InputPartition
    |from pyspark.sql.streaming.datasource import (
    |    ReadAllAvailable, ReadLimit, ReadMaxBytes, ReadMaxFiles, ReadMaxRows, ReadMinRows,
    |    SupportsRealTimeMode, SupportsTriggerAvailableNow)
    |
    |@dataclass
    |class CustomLimit(ReadLimit):
    |    n: int
    |
    |@dataclass
    |class MyAll(ReadAllAvailable):
    |    pass
    |
    |END = 3
    |LIMITS = {
    |    "minrows1": lambda: ReadMinRows(1),
    |    "maxrows1": lambda: ReadMaxRows(1),
    |    "maxfiles1": lambda: ReadMaxFiles(1),
    |    "maxbytes1": lambda: ReadMaxBytes(1),
    |    "minrows0": lambda: ReadMinRows(0),
    |    "maxrowsmax": lambda: ReadMaxRows(9223372036854775807),
    |    "custom": lambda: CustomLimit(1),
    |    "myall": lambda: MyAll(),
    |}
    |
    |def mark(options, name):
    |    directory = options.get("markerdir")
    |    if directory:
    |        open(os.path.join(directory, name), "a").close()
    |
    |class Reader(DataSourceStreamReader, SupportsRealTimeMode):
    |    def __init__(self, options):
    |        self.options = options
    |        self.limit_calls = 0
    |    def initialOffset(self):
    |        return {"0": 0}
    |    def latestOffset(self, start, limit):
    |        if isinstance(limit, ReadMaxRows):
    |            return {"0": min(start["0"] + limit.max_rows, END)}
    |        return {"0": END}
    |    def getDefaultReadLimit(self):
    |        self.limit_calls += 1
    |        name = self.options.get("limit", "default")
    |        if name == "default":
    |            return super().getDefaultReadLimit()
    |        if name == "dynamic":
    |            return ReadMaxRows(1) if self.limit_calls == 1 else ReadAllAvailable()
    |        return LIMITS[name]()
    |    def partitions(self, start, end):
    |        return [InputPartition([start["0"], end["0"]])]
    |    def read(self, partition):
    |        start, end = partition.value
    |        return iter([(i,) for i in range(start + 1, end + 1)])
    |    def planInputPartitions(self, start):
    |        mark(self.options, "planned")
    |        if start["0"] >= END:
    |            return []
    |        return [InputPartition(start["0"])]
    |    def open(self, partition):
    |        self.start = partition.value
    |        self.polled = False
    |    def poll(self, timeout):
    |        mark(self.options, "polled")
    |        if self.polled:
    |            return iter([]), END
    |        self.polled = True
    |        return iter([(i,) for i in range(self.start + 1, END + 1)]), END
    |
    |class AvailableNowReader(Reader, SupportsTriggerAvailableNow):
    |    def prepareForTriggerAvailableNow(self):
    |        pass
    |
    |class NoAdmissionReader(Reader):
    |    def latestOffset(self):
    |        return {"0": END}
    |
    |READERS = {
    |    "admission": Reader,
    |    "availablenow": AvailableNowReader,
    |    "noadmission": NoAdmissionReader,
    |}
    |
    |class $admissionSourceName(DataSource):
    |    def schema(self):
    |        return "id INT"
    |    def streamReader(self, schema):
    |        return READERS[self.options.get("kind", "admission")](self.options)
    |""".stripMargin

  private def registerAdmissionSource(): Unit = {
    assume(shouldTestPandasUDFs)
    spark.dataSource.registerPython(admissionSourceName,
      createUserDefinedPythonDataSource(admissionSourceName, admissionSourceScript))
  }

  private def startAdmissionRealTimeQuery(
      options: Map[String, String],
      checkpoint: String,
      seen: CollectionAccumulator[java.lang.Integer]): StreamingQuery = {
    spark.readStream.format(admissionSourceName).options(options).load()
      .writeStream.outputMode("update").option("checkpointLocation", checkpoint)
      .option("mode", "atLeastOnce")
      .foreach(new ForeachWriter[Row] {
        override def open(partitionId: Long, epochId: Long): Boolean = true
        override def process(row: Row): Unit = seen.add(row.getInt(0))
        override def close(errorOrNull: Throwable): Unit = {}
      }).trigger(RealTimeTrigger("1 second")).start()
  }

  private def latestBatchIds(checkpoint: String): (Option[Long], Option[Long]) = (
    new OffsetSeqLog(spark, new File(checkpoint, "offsets").getCanonicalPath)
      .getLatest().map(_._1),
    new CommitLog(spark, new File(checkpoint, "commits").getCanonicalPath).getLatest().map(_._1))

  /** Runs a real-time query until its rows reach the sink and a batch commits. */
  private def assertRealTimeQueryCommits(options: Map[String, String], checkpoint: String)
      : Unit = {
    withSQLConf(SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms") {
      val seen = spark.sparkContext.collectionAccumulator[java.lang.Integer]
      val query = startAdmissionRealTimeQuery(options, checkpoint, seen)
      try {
        eventually(timeout(60.seconds)) {
          query.exception.foreach(e => throw e)
          assert(seen.value.asScala.map(_.intValue).sorted == Seq(1, 2, 3))
          assert(latestBatchIds(checkpoint)._2.isDefined)
        }
        assert(query.exception.isEmpty)
      } finally query.stop()
    }
  }

  /** Starts a real-time query and checks that it fails at start with the read limit error. */
  private def assertReadLimitRejected(
      options: Map[String, String],
      checkpoint: String): Unit = {
    withSQLConf(SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms") {
      val seen = spark.sparkContext.collectionAccumulator[java.lang.Integer]
      val query = startAdmissionRealTimeQuery(options, checkpoint, seen)
      val failure = try {
        intercept[StreamingQueryException](query.awaitTermination(60000))
      } finally query.stop()
      val error = Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null)
        .collectFirst { case e: SparkUnsupportedOperationException => e }
        .getOrElse(fail("No SparkUnsupportedOperationException in the cause chain", failure))
      checkError(
        exception = error,
        condition = "STREAMING_REAL_TIME_MODE.READ_LIMIT_NOT_SUPPORTED",
        sqlState = Some("0A000"),
        parameters = Map("sourceName" -> admissionSourceName))
      assert(error.getMessage.contains(
        s"Data source $admissionSourceName specifies a per-batch read limit that is not " +
          "supported for Python data sources in real-time mode."))
      assert(seen.value.isEmpty)
    }
  }

  Seq("admission", "availablenow").foreach { kind =>
    test(s"RTM accepts the default read limit of an admission-control reader - $kind") {
      registerAdmissionSource()
      withTempDir { dir =>
        assertRealTimeQueryCommits(Map("kind" -> kind), new File(dir, "cp").getCanonicalPath)
      }
    }
  }

  Seq(
    "minrows1" -> "ReadMinRows",
    "maxrows1" -> "ReadMaxRows",
    "maxfiles1" -> "ReadMaxFiles",
    "maxbytes1" -> "ReadMaxBytes",
    "minrows0" -> "ReadMinRows",
    "maxrowsmax" -> "ReadMaxRows",
    "custom" -> "CustomLimit",
    "myall" -> "MyAll"
  ).foreach { case (limit, readLimit) =>
    test(s"RTM rejects the read limit $readLimit at start - $limit") {
      registerAdmissionSource()
      withTempDir { dir =>
        val checkpoint = new File(dir, "cp").getCanonicalPath
        val markers = new File(dir, "markers")
        assert(markers.mkdir())
        assertReadLimitRejected(
          Map("limit" -> limit, "markerdir" -> markers.getCanonicalPath), checkpoint)
        assert(markers.list().isEmpty, "Python planned or polled before the read limit failed")
        assert(latestBatchIds(checkpoint) == ((None, None)))
      }
    }
  }

  test("RTM rejects the read limit of an AvailableNow-capable reader") {
    registerAdmissionSource()
    withTempDir { dir =>
      val checkpoint = new File(dir, "cp").getCanonicalPath
      val markers = new File(dir, "markers")
      assert(markers.mkdir())
      assertReadLimitRejected(
        Map(
          "kind" -> "availablenow",
          "limit" -> "maxrows1",
          "markerdir" -> markers.getCanonicalPath),
        checkpoint)
      assert(markers.list().isEmpty, "Python planned or polled before the read limit failed")
      assert(latestBatchIds(checkpoint) == ((None, None)))
    }
  }

  test("RTM checks the read limit that the engine caches at start") {
    registerAdmissionSource()
    withTempDir { dir =>
      assertReadLimitRejected(
        Map("limit" -> "dynamic"), new File(dir, "cp").getCanonicalPath)
    }
  }

  test("RTM rejects a read limit added on restart without changing the checkpoint") {
    registerAdmissionSource()
    withTempDir { dir =>
      val checkpoint = new File(dir, "cp").getCanonicalPath
      assertRealTimeQueryCommits(Map.empty, checkpoint)
      val before = latestBatchIds(checkpoint)
      assert(before._2.isDefined)
      assertReadLimitRejected(Map("limit" -> "maxrows1"), checkpoint)
      assert(latestBatchIds(checkpoint) == before)
    }
  }

  test("RTM runs a reader without admission control") {
    registerAdmissionSource()
    withTempDir { dir =>
      assertRealTimeQueryCommits(
        Map("kind" -> "noadmission"), new File(dir, "cp").getCanonicalPath)
    }
  }

  test("micro-batch queries keep applying the read limit of a real-time capable reader") {
    registerAdmissionSource()
    val query = spark.readStream.format(admissionSourceName).option("limit", "maxrows1").load()
      .writeStream.format("memory").queryName("admission_micro_batch")
      .trigger(Trigger.ProcessingTime(0)).start()
    try {
      query.processAllAvailable()
      assert(query.exception.isEmpty)
      checkAnswer(spark.table("admission_micro_batch"), Seq(Row(1), Row(2), Row(3)))
      val rowsPerBatch = query.recentProgress.map(_.numInputRows).filter(_ > 0)
      assert(rowsPerBatch.toSeq == Seq(1L, 1L, 1L))
    } finally query.stop()
  }
}
