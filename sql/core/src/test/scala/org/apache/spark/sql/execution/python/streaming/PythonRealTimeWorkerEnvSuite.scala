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

import java.io.File
import java.nio.file.Files

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import org.json4s.{JBool, JInt, JNull, JString}

import org.apache.spark.{SparkConf, SparkContext, SparkEnv}
import org.apache.spark.api.python.{LocalPythonWorkerHandle, PythonFunction, PythonWorker, PythonWorkerHandle, SimplePythonFunction}
import org.apache.spark.sql.{ForeachWriter, QueryTest, Row}
import org.apache.spark.sql.IntegratedUDFTestUtils.{createUserDefinedPythonDataSource, shouldTestPandasUDFs}
import org.apache.spark.sql.execution.datasources.v2.LowLatencyClock
import org.apache.spark.sql.execution.streaming.RealTimeTrigger
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util.{SystemClock, Utils}

private[streaming] object PythonRealTimeWorkerEnv {
  val script: String = """
    |import os
    |import time
    |from pyspark import TaskContext
    |from pyspark.sql.datasource import DataSource, DataSourceStreamReader, InputPartition
    |from pyspark.sql.streaming.datasource import SupportsRealTimeMode
    |
    |class Reader(DataSourceStreamReader, SupportsRealTimeMode):
    |    def initialOffset(self):
    |        return {"0": 0}
    |    def planInputPartitions(self, start):
    |        return [InputPartition(start["0"])]
    |    def open(self, partition):
    |        self.offset = partition.value
    |    def poll(self, timeout):
    |        time.sleep(min(timeout, 0.01))
    |        self.offset += 1
    |        names = ("OMP_NUM_THREADS", "SPARK_HIDE_TRACEBACK",
    |                 "SPARK_SIMPLIFIED_TRACEBACK", "SPARK_TRACEBACK_WITH_LOCALS")
    |        values = tuple(os.environ.get(name) for name in names)
    |        return iter([values + (TaskContext.get().cpus(),)]), self.offset
    |
    |class FinitePythonSource(DataSource):
    |    def schema(self):
    |        return "omp STRING, hide STRING, simplified STRING, locals STRING, cpus INT"
    |    def streamReader(self, schema):
    |        return Reader()
    |""".stripMargin
}

private[streaming] object PythonRealTimeReuseTest {
  @volatile var interruptStarted = new java.util.concurrent.CountDownLatch(1)
  @volatile var interruptMayFinish = new java.util.concurrent.CountDownLatch(1)
  @volatile var interruptDone = new java.util.concurrent.CountDownLatch(1)

  val schema: StructType = StructType.fromDDL(
    "pid LONG, value INT, task_partition INT, attempt LONG, property STRING, resources STRING, " +
      "fresh_context BOOLEAN, fresh_source BOOLEAN, source_calls INT, registry_before INT")

  val script: String = """
    |import builtins
    |import json
    |import os
    |from pyspark import TaskContext
    |from pyspark.accumulators import Accumulator, AddingAccumulatorParam
    |from pyspark.sql.datasource import DataSource, DataSourceStreamReader, InputPartition
    |from pyspark.sql.streaming.datasource import SupportsRealTimeMode
    |
    |class Reader(DataSourceStreamReader, SupportsRealTimeMode):
    |    def __init__(self, source):
    |        self.source = source
    |    def planInputPartitions(self, start):
    |        return [InputPartition(start["0"])]
    |    def open(self, partition):
    |        from pyspark.accumulators import _accumulatorRegistry
    |        self.value = partition.value
    |        self.registry_before = len(_accumulatorRegistry)
    |        self.accumulator = Accumulator(88001, self.value, AddingAccumulatorParam(0))
    |    def poll(self, timeout):
    |        context = TaskContext.get()
    |        fresh_context = context is not getattr(builtins, "_rtm_previous_context", None)
    |        fresh_source = self.source is not getattr(builtins, "_rtm_previous_source", None)
    |        builtins._rtm_previous_context = context
    |        builtins._rtm_previous_source = self.source
    |        resources = {k: v.addresses for k, v in context.resources().items()}
    |        row = (os.getpid(), self.value, context.partitionId(), context.taskAttemptId(),
    |               context.getLocalProperty("rtm.reuse.task"), json.dumps(resources),
    |               fresh_context, fresh_source, self.source.calls, self.registry_before)
    |        return iter([row]), self.value
    |    def close(self):
    |        if self.value < 0:
    |            raise RuntimeError("reuse source close failed")
    |
    |class ReuseSource(DataSource):
    |    def schema(self):
    |        return "pid LONG, value INT, task_partition INT, attempt LONG, property STRING, " + \
    |               "resources STRING, fresh_context BOOLEAN, fresh_source BOOLEAN, " + \
    |               "source_calls INT, registry_before INT"
    |    def streamReader(self, schema):
    |        self.calls = getattr(self, "calls", 0) + 1
    |        return Reader(self)
    |""".stripMargin

  case class Result(
      pid: Long,
      value: Int,
      taskPartition: Int,
      attempt: Long,
      property: String,
      resources: String,
      freshContext: Boolean,
      freshSource: Boolean,
      sourceCalls: Int,
      registryBefore: Int,
      offset: String,
      blocking: Boolean,
      environment: Map[String, String],
      error: Option[String],
      destroys: Int = 0,
      releases: Int = 0)

  def prepare(values: Seq[Int]): (PythonFunction, Seq[Array[Byte]]) =
    prepareScript(values, script)

  private def prepareScript(
      values: Seq[Int], sourceScript: String): (PythonFunction, Seq[Array[Byte]]) = {
    val definition = createUserDefinedPythonDataSource("ReuseSource", sourceScript)
    val source = definition.createDataSourceInPython(
      "ReuseSource", new CaseInsensitiveStringMap(Map.empty[String, String].asJava), Some(schema))
    val function = definition.createPythonFunction(source.dataSource)
    val planner = new PythonStreamingSourceRunner(function, schema)
    try {
      planner.init()
      planner.prepareForRealTimeMode()
      val partitions = values.map { value =>
        planner.planRealTimePartitions(s"""{"0":$value}""").head
      }
      (function, partitions)
    } finally planner.stop()
  }

  def prepareDiagnostics(values: Seq[Int]): (PythonFunction, Seq[Array[Byte]]) = {
    val diagnosticScript = script
      .replace("        self.value = partition.value", """
        |        from pyspark.util import _faulthandler_helper as helper
        |        self.value = partition.value""".stripMargin)
      .replace("        resources = {k: v.addresses for k, v in context.resources().items()}", """
        |        import faulthandler
        |        from pyspark.util import _faulthandler_helper as helper
        |        resources = dict(enabled=faulthandler.is_enabled(), path=helper._log_path,
        |                         file=helper._log_path is not None and
        |                              os.path.isfile(helper._log_path),
        |                         periodic=helper._periodic_traceback,
        |                         depth=helper._reentry_depth)""".stripMargin)
    prepareScript(values, diagnosticScript)
  }

  def prepareDiagnosticExitFailure(): (PythonFunction, Seq[Array[Byte]]) = {
    val failureScript = script.replace("    def close(self):", """
      |    def close(self):
      |        from pyspark.util import _faulthandler_helper as helper
      |        def fail_cleanup():
      |            raise RuntimeError("diagnostic scope exit failed")
      |        helper.stop = fail_cleanup""".stripMargin)
    prepareScript(Seq(11), failureScript)
  }

  def prepareFailure(
      mode: String,
      port: Int): (PythonFunction, Seq[Array[Byte]]) = {
    val header = s"failure_mode = '$mode'\nfailure_port = $port\n"
    val failureScript = header + script
      .replace("return Reader(self)",
        "if TaskContext.get() is not None and failure_mode == 'init':\n" +
          "            raise RuntimeError('reuse initialization failed')\n" +
          "        return Reader(self)")
      .replace("        context = TaskContext.get()", """
        |        if failure_mode == "python-exception":
        |            raise RuntimeError("reuse poll failed")
        |        if failure_mode == "poll":
        |            return 17
        |        context = TaskContext.get()""".stripMargin)
      .replace("        return iter([row]), self.value", """
        |        if failure_mode == "partial":
        |            def records():
        |                yield row
        |                raise RuntimeError("partial Arrow response failed")
        |            return records(), self.value
        |        if failure_mode == "pending":
        |            return iter([row, row]), self.value
        |        return iter([row]), self.value""".stripMargin)
      .replace("    def close(self):", """
        |    def close(self):
        |        if failure_mode == "close":
        |            raise RuntimeError("reuse source close failed")
        |        if failure_mode == "timeout":
        |            import socket
        |            with socket.create_connection(("127.0.0.1", failure_port)) as control:
        |                control.settimeout(None)
        |                control.recv(1)
        |        from pyspark.sql.streaming import python_streaming_source_runner as module
        |        original = module.write_int
        |        if failure_mode in ("invalid-ack", "truncated-ack", "end-of-data"):
        |            def write(value, stream):
        |                if value == module.SpecialLengths.END_OF_STREAM:
        |                    if failure_mode == "truncated-ack":
        |                        stream.write(b"xx")
        |                        stream.flush()
        |                        os._exit(1)
        |                    value = 99 if failure_mode == "invalid-ack" else (
        |                        module.SpecialLengths.END_OF_DATA_SECTION)
        |                original(value, stream)
        |            module.write_int = write
        |        if failure_mode in ("negative-count", "partial-accumulator"):
        |            def send(stream):
        |                original(-1 if failure_mode == "negative-count" else 1, stream)
        |                if failure_mode == "partial-accumulator":
        |                    original(20, stream)
        |                    stream.write(b"xx")
        |                    stream.flush()
        |                    os._exit(1)
        |            module.send_accumulator_updates = send""".stripMargin)
    prepareScript(Seq(11), failureScript)
  }

  def run(
      sc: SparkContext,
      function: PythonFunction,
      partition: Array[Byte],
      value: Int,
      marker: String,
      artifact: Option[String] = None,
      targetPartition: Int = 0,
      ending: String = "clean",
      dispositionPath: Option[String] = None): Result = {
    val oldProperty = sc.getLocalProperty("rtm.reuse.task")
    sc.setLocalProperty("rtm.reuse.task", value.toString)
    try {
      sc.parallelize(Seq.fill(targetPartition + 1)(partition), targetPartition + 1)
        .mapPartitionsWithIndex { (index, partitions) =>
          if (index != targetPartition) {
            Iterator.empty
          } else {
            var acquired: PythonWorker = null
            var pid = -1L
            var destroys = 0
            var releases = 0
            val runner = new PythonRealTimeSourceRunner(
              function, schema, 1, partitions.next(), index, artifact,
              function.envVars.asScala.toMap ++ Map(
                "SPARK_RTM_REUSE_TEST" -> marker, "SPARK_REUSE_WORKER" -> "inherited"), 0L) {
              override private[streaming] def acquireWorker(
                  environment: Map[String, String]): (PythonWorker, Option[PythonWorkerHandle]) = {
                val result = super.acquireWorker(environment)
                acquired = result._1
                pid = result._2.collect { case local: LocalPythonWorkerHandle => local.pid }.get
                result
              }
              override private[streaming] def releaseWorker(worker: PythonWorker): Unit = {
                releases += 1
                super.releaseWorker(worker)
              }
              override private[streaming] def destroyWorker(worker: PythonWorker): Unit = {
                destroys += 1
                super.destroyWorker(worker)
              }
              override private[streaming] def closeArrowResources(): Unit = {
                super.closeArrowResources()
                if (ending == "arrow") throw new java.io.IOException("injected Arrow close failed")
              }
            }
            var result: Result = null
            try {
              runner.init()
              val row = runner.poll(System.currentTimeMillis() + 10000L).get.copy()
              if (ending != "pending") require(runner.poll(0L).isEmpty)
              runner.stopPolling()
              runner.onBatchReadCompletion(successful = true)
              result = Result(row.getLong(0), row.getInt(1), row.getInt(2), row.getLong(3),
                row.getUTF8String(4).toString, row.getUTF8String(5).toString,
                row.getBoolean(6), row.getBoolean(7), row.getInt(8), row.getInt(9),
                runner.getOffset().getOrElse(""), acquired.channel.isBlocking,
                runner.workerEnvironment, None)
              val context = org.apache.spark.TaskContext.get().asInstanceOf[
                org.apache.spark.TaskContextImpl]
              if (ending == "failed") context.markTaskFailed(new java.io.IOException("task failed"))
              if (ending == "interrupted") {
                interruptStarted.countDown()
                require(interruptMayFinish.await(10, java.util.concurrent.TimeUnit.SECONDS))
              }
            } catch {
              case error: Throwable if ending != "clean" =>
                result = Result(pid, value, index, -1L, "", "", false, false, 0, 0, "", false,
                  runner.workerEnvironment, Some(error.getMessage))
            } finally {
              try runner.stop() catch {
                case error: Throwable if result != null =>
                  result = result.copy(error = result.error.orElse(Some(error.getMessage)))
              }
              dispositionPath.foreach { path =>
                Files.writeString(java.nio.file.Path.of(path), s"$pid,$destroys,$releases")
              }
              if (ending == "interrupted") interruptDone.countDown()
            }
            Iterator(result.copy(destroys = destroys, releases = releases))
          }
        }.collect().head
    } finally sc.setLocalProperty("rtm.reuse.task", oldProperty)
  }

  def awaitExit(pid: Long): Unit = {
    val handle = ProcessHandle.of(pid)
    if (handle.isPresent) handle.get().onExit().get(10, java.util.concurrent.TimeUnit.SECONDS)
    assert(!ProcessHandle.of(pid).isPresent || !ProcessHandle.of(pid).get().isAlive)
  }
}

class PythonRealTimeWorkerEnvSuite extends QueryTest with SharedSparkSession {
  protected def expectedOmp: String = "2"

  override def sparkConf: SparkConf = super.sparkConf
    .remove("spark.executorEnv.OMP_NUM_THREADS")
    .set("spark.master", "local[2]")
    .set("spark.task.cpus", "2")

  private def effectiveDaemon(useDaemon: Boolean): Boolean = useDaemon && !Utils.isWindows

  private def withReuseSettings(
      reuse: Boolean,
      daemon: Boolean,
      daemonModule: String = "pyspark.daemon")(body: => Unit): Unit = {
    val conf = SparkEnv.get.conf
    val settings = Map("spark.python.worker.reuse" -> reuse.toString,
      "spark.python.use.daemon" -> daemon.toString,
      "spark.python.daemon.module" -> daemonModule)
    val previous = settings.keys.map(key => key -> conf.getOption(key)).toMap
    settings.foreach { case (key, value) => conf.set(key, value) }
    try body finally previous.foreach {
      case (key, Some(value)) => conf.set(key, value)
      case (key, None) => conf.remove(key)
    }
  }

  if (getClass == classOf[PythonRealTimeWorkerEnvSuite]) {
    test("RTM pooled workers reuse the PID with fresh task source offset and accumulator state") {
      assume(shouldTestPandasUDFs)
      assume(effectiveDaemon(useDaemon = true))
      withReuseSettings(reuse = true, daemon = true) {
        val updates = spark.sparkContext.collectionAccumulator[Array[Byte]]
        val (original, partitions) = PythonRealTimeReuseTest.prepare(Seq(11, 22))
        val function = original.asInstanceOf[SimplePythonFunction].copy(accumulator = updates)
        val marker = java.util.UUID.randomUUID().toString
        val first = PythonRealTimeReuseTest.run(
          spark.sparkContext, function, partitions.head, 11, marker)
        assert(first.environment.get("SPARK_REUSE_WORKER").contains("1"))
        val second = PythonRealTimeReuseTest.run(
          spark.sparkContext, function, partitions(1), 22, marker)
        assert(first.error.isEmpty && second.error.isEmpty)
        assert(first.pid == second.pid)
        assert(first.attempt != second.attempt)
        Seq(first, second).zip(Seq(11, 22)).foreach { case (result, value) =>
          assert(result.value == value && result.taskPartition == 0)
          assert(result.property == value.toString && result.resources == "{}")
          assert(result.freshContext && result.freshSource)
          assert(result.sourceCalls == 1 && result.registryBefore == 0)
          assert(result.offset == s"""{"partition":0,"offset":$value}""")
          assert(result.blocking)
        }
        assert(first.environment == second.environment)
        assert(!first.environment.keys.exists { key =>
          val normalized = key.toLowerCase(java.util.Locale.ROOT)
          normalized.contains("partition") || normalized.contains("attempt")
        })
        assert(updates.value.size() == 2)
      }
    }

    test("R2 daemon diagnostics retain entry state across same-key tasks " +
      "and isolate disabled keys") {
      assume(shouldTestPandasUDFs)
      assume(effectiveDaemon(useDaemon = true))
      withReuseSettings(reuse = true, daemon = true) {
        val updates = spark.sparkContext.collectionAccumulator[Array[Byte]]
        val (original, partitions) = PythonRealTimeReuseTest.prepareDiagnostics(Seq(11, 22))
        val function = original.asInstanceOf[SimplePythonFunction].copy(accumulator = updates)
        val marker = java.util.UUID.randomUUID().toString
        val context = spark.sparkContext
        val faultKey = "spark.sql.execution.pyspark.udf.faulthandler.enabled"
        val intervalKey = "spark.sql.execution.pyspark.udf.tracebackDumpIntervalSeconds"
        val previous = Seq(faultKey, intervalKey).map(key => key -> context.getLocalProperty(key))
        try {
          for (enabled <- Seq(false, true); interval <- Seq(0, 3600)) {
            context.setLocalProperty(faultKey, enabled.toString)
            context.setLocalProperty(intervalKey, interval.toString)
            val first = PythonRealTimeReuseTest.run(
              spark.sparkContext, function, partitions.head, 11, marker)
            val second = PythonRealTimeReuseTest.run(
              spark.sparkContext, function, partitions(1), 22, marker)
            assert(first.error.isEmpty && second.error.isEmpty)
            assert(first.pid == second.pid)
            assert(first.environment == second.environment)
            Seq(first, second).foreach { result =>
              assert(result.freshContext && result.freshSource && result.registryBefore == 0)
              assert(result.sourceCalls == 1 && result.releases == 1 && result.destroys == 0)
              val diagnostic = org.json4s.jackson.JsonMethods.parse(result.resources)
              assert((diagnostic \ "enabled") == JBool(enabled))
              assert((diagnostic \ "file") == JBool(enabled))
              assert((diagnostic \ "periodic") == JBool(interval > 0))
              assert((diagnostic \ "depth") == JInt(2))
              assert(result.environment.contains("PYTHON_FAULTHANDLER_DIR") == enabled)
              assert(result.environment.get("PYTHON_TRACEBACK_DUMP_INTERVAL_SECONDS") ==
                (if (interval > 0) Some(interval.toString) else None))
              result.environment.get("PYTHON_FAULTHANDLER_DIR") match {
                case Some(directory) =>
                  val path = new File(directory, result.pid.toString).getPath
                  assert((diagnostic \ "path") == JString(path))
                case None => assert((diagnostic \ "path") == JNull)
              }
            }
          }
          assert(updates.value.size() == 8)
        } finally previous.foreach {
          case (key, value) => context.setLocalProperty(key, value)
        }
      }
    }

    test("R2 diagnostic scope exit failure destroys the worker instead of releasing it") {
      assume(shouldTestPandasUDFs)
      withReuseSettings(reuse = true, daemon = true) {
        val (function, partitions) = PythonRealTimeReuseTest.prepareDiagnosticExitFailure()
        val result = PythonRealTimeReuseTest.run(spark.sparkContext, function, partitions.head,
          11, java.util.UUID.randomUUID().toString)
        assert(result.error.exists(_.contains("diagnostic scope exit failed")))
        assert(result.destroys == 1 && result.releases == 0,
          "Diagnostic cleanup failure must destroy once without release")
        PythonRealTimeReuseTest.awaitExit(result.pid)
      }
    }

    test("R2 simple workers balance enabled and disabled diagnostics before destruction") {
      assume(shouldTestPandasUDFs)
      withReuseSettings(reuse = true, daemon = false) {
        val (function, partitions) = PythonRealTimeReuseTest.prepareDiagnostics(Seq(11))
        val context = spark.sparkContext
        val faultKey = "spark.sql.execution.pyspark.udf.faulthandler.enabled"
        val intervalKey = "spark.sql.execution.pyspark.udf.tracebackDumpIntervalSeconds"
        val previous = Seq(faultKey, intervalKey).map(key => key -> context.getLocalProperty(key))
        try {
          context.setLocalProperty(intervalKey, "3600")
          for (enabled <- Seq(false, true)) {
            context.setLocalProperty(faultKey, enabled.toString)
            val result = PythonRealTimeReuseTest.run(spark.sparkContext, function,
              partitions.head, 11, java.util.UUID.randomUUID().toString)
            assert(result.error.isEmpty)
            assert(result.freshContext && result.freshSource && result.registryBefore == 0)
            val diagnostic = org.json4s.jackson.JsonMethods.parse(result.resources)
            assert((diagnostic \ "enabled") == JBool(enabled))
            assert((diagnostic \ "file") == JBool(enabled))
            assert((diagnostic \ "depth") == JInt(1))
            assert((diagnostic \ "periodic") == JBool(true))
            assert(result.destroys == 1 && result.releases == 0)
            PythonRealTimeReuseTest.awaitExit(result.pid)
            result.environment.get("PYTHON_FAULTHANDLER_DIR").foreach { directory =>
              assert(!new File(directory, result.pid.toString).exists(),
                "Simple-worker scope must remove its owned file before the final ACK")
            }
          }
        } finally previous.foreach {
          case (key, value) => context.setLocalProperty(key, value)
        }
      }
    }

    val fallbackModes = Seq((false, true), (true, false)) ++
      (if (Utils.isWindows) Seq((true, true)) else Seq.empty)
    for ((reuse, daemon) <- fallbackModes) {
      test(s"RTM pool fallback destroys workers - reuse=$reuse daemon=$daemon") {
        assume(shouldTestPandasUDFs)
        val daemonModule = if (daemon) "pyspark.daemon" else "unused.custom.rtm.daemon"
        withReuseSettings(reuse, daemon, daemonModule) {
          val (function, partitions) = PythonRealTimeReuseTest.prepare(Seq(11, 22))
          val marker = java.util.UUID.randomUUID().toString
          val first = PythonRealTimeReuseTest.run(
            spark.sparkContext, function, partitions.head, 11, marker)
          val second = PythonRealTimeReuseTest.run(
            spark.sparkContext, function, partitions(1), 22, marker)
          assert(first.error.isEmpty && second.error.isEmpty)
          assert(Seq(first, second).forall(result => result.destroys == 1 && result.releases == 0))
          PythonRealTimeReuseTest.awaitExit(first.pid)
          PythonRealTimeReuseTest.awaitExit(second.pid)
          if (!reuse) assert(!first.environment.contains("SPARK_REUSE_WORKER"))
          val field = classOf[SparkEnv].getDeclaredFields.find(_.getName == "pythonWorkers").get
          field.setAccessible(true)
          val matchingKeys = field.get(SparkEnv.get).asInstanceOf[
            scala.collection.Map[Any, Any]].keys.map(_.asInstanceOf[Product]).filter { key =>
            key.productElement(3).asInstanceOf[Map[String, String]] == first.environment
          }.toSeq
          assert(matchingKeys.size == 1)
          assert(matchingKeys.head.productElement(2) == daemonModule)
        }
      }
    }

    test("RTM artifact keys isolate pooled processes without including task identity") {
      assume(shouldTestPandasUDFs)
      assume(effectiveDaemon(useDaemon = true))
      withReuseSettings(reuse = true, daemon = true) {
        val (function, partitions) = PythonRealTimeReuseTest.prepare(Seq(11, 22))
        val marker = java.util.UUID.randomUUID().toString
        val firstArtifact = java.util.UUID.randomUUID().toString
        val secondArtifact = java.util.UUID.randomUUID().toString
        val first = PythonRealTimeReuseTest.run(
          spark.sparkContext, function, partitions.head, 11, marker, Some(firstArtifact))
        val second = PythonRealTimeReuseTest.run(
          spark.sparkContext, function, partitions(1), 22, marker, Some(firstArtifact),
          targetPartition = 1)
        val isolated = PythonRealTimeReuseTest.run(
          spark.sparkContext, function, partitions(1), 22, marker, Some(secondArtifact),
          targetPartition = 1)
        assert(first.error.isEmpty && second.error.isEmpty && isolated.error.isEmpty)
        assert(first.pid == second.pid, "Different task partitions must share the same launch key")
        assert(second.pid != isolated.pid)
        assert(first.environment("SPARK_JOB_ARTIFACT_UUID") == firstArtifact)
        assert(second.environment("SPARK_JOB_ARTIFACT_UUID") == firstArtifact)
        assert(isolated.environment("SPARK_JOB_ARTIFACT_UUID") == secondArtifact)
        assert(first.environment == second.environment,
          "Different task partitions must share the same launch key")
        assert(first.environment - "SPARK_JOB_ARTIFACT_UUID" ==
          isolated.environment - "SPARK_JOB_ARTIFACT_UUID")
      }
    }

    test("RTM source close failure destroys the process before the next acquisition") {
      assume(shouldTestPandasUDFs)
      withReuseSettings(reuse = true, daemon = true) {
        val (function, partitions) = PythonRealTimeReuseTest.prepare(Seq(-11, 22))
        val marker = java.util.UUID.randomUUID().toString
        val first = PythonRealTimeReuseTest.run(
          spark.sparkContext, function, partitions.head, -11, marker)
        assert(first.error.exists(_.contains("reuse source close failed")))
        PythonRealTimeReuseTest.awaitExit(first.pid)
        val second = PythonRealTimeReuseTest.run(
          spark.sparkContext, function, partitions(1), 22, marker)
        assert(second.error.isEmpty)
        assert(first.pid != second.pid)
      }
    }

    Seq("init", "poll", "python-exception", "partial", "pending", "timeout", "invalid-ack",
      "truncated-ack", "negative-count", "partial-accumulator", "end-of-data", "close",
      "arrow", "failed", "interrupted").foreach { mode =>
      test(s"RTM unhealthy real worker is destroyed and not reacquired - $mode") {
        assume(shouldTestPandasUDFs)
        withReuseSettings(reuse = true, daemon = true) {
          withTempDir { directory =>
            val metadata = new File(directory, "disposition").getCanonicalPath
            val marker = java.util.UUID.randomUUID().toString
            val server = new java.net.ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress)
            server.setSoTimeout(20000)
            val entered = new java.util.concurrent.CountDownLatch(1)
            val controlFailure = new java.util.concurrent.atomic.AtomicReference[Throwable]()
            val control = new Thread(() => {
              try {
                val connection = server.accept()
                try {
                  entered.countDown()
                  assert(connection.getInputStream.read() == -1)
                } finally connection.close()
              } catch { case error: Throwable => controlFailure.set(error) }
            }, "RTM close timeout control")
            control.setDaemon(true)
            if (mode == "timeout") control.start()
            try {
              val (badFunction, badPartitions) =
                PythonRealTimeReuseTest.prepareFailure(mode, server.getLocalPort)
              val bad = if (mode == "interrupted") {
                implicit val executionContext: ExecutionContext = ExecutionContext.global
                PythonRealTimeReuseTest.interruptStarted =
                  new java.util.concurrent.CountDownLatch(1)
                PythonRealTimeReuseTest.interruptMayFinish =
                  new java.util.concurrent.CountDownLatch(1)
                PythonRealTimeReuseTest.interruptDone = new java.util.concurrent.CountDownLatch(1)
                val job = Future {
                  spark.sparkContext.setJobGroup(marker, "RTM reuse cancellation", true)
                  scala.util.Try(PythonRealTimeReuseTest.run(spark.sparkContext,
                    badFunction, badPartitions.head, 11, marker, ending = mode,
                    dispositionPath = Some(metadata)))
                }
                try {
                  assert(PythonRealTimeReuseTest.interruptStarted.await(
                    10, java.util.concurrent.TimeUnit.SECONDS))
                  spark.sparkContext.cancelJobGroup(marker)
                  assert(PythonRealTimeReuseTest.interruptDone.await(
                    10, java.util.concurrent.TimeUnit.SECONDS))
                  org.apache.spark.util.ThreadUtils.awaitResult(job, 30.seconds)
                } finally {
                  PythonRealTimeReuseTest.interruptMayFinish.countDown()
                  spark.sparkContext.cancelJobGroup(marker)
                }
              } else scala.util.Try(PythonRealTimeReuseTest.run(spark.sparkContext,
                badFunction, badPartitions.head, 11, marker, ending = mode,
                dispositionPath = Some(metadata)))
              val parts = Files.readString(java.nio.file.Path.of(metadata)).split(",").map(_.toLong)
              val oldPid = parts(0)
              if (mode == "interrupted") {
                assert(bad.isFailure)
                val message = bad.failed.get.getMessage.toLowerCase(java.util.Locale.ROOT)
                assert(message.contains("kill") || message.contains("cancel"))
              } else {
                assert(bad.isSuccess, s"Failure observation must complete: $bad")
              }
              val (function, partitions) = PythonRealTimeReuseTest.prepare(Seq(22))
              val next = PythonRealTimeReuseTest.run(spark.sparkContext, function,
                partitions.head, 22, marker, ending = "observe-failure")
              assert(oldPid != next.pid, "An unhealthy worker must not be reacquired")
              assert(next.error.isEmpty)
              assert(parts(1) == 1 && parts(2) == 0,
                "An unhealthy worker must have one destroy and no release")
              PythonRealTimeReuseTest.awaitExit(oldPid)
              if (mode == "timeout") {
                assert(entered.getCount == 0)
                control.join(10000L)
                assert(!control.isAlive && controlFailure.get() == null)
              }
              info(s"RTM_DISPOSITION mode=$mode oldPid=$oldPid nextPid=${next.pid} " +
                s"destroys=${parts(1)} releases=${parts(2)}")
            } finally {
              server.close()
              if (mode == "timeout") control.join(10000L)
            }
          }
        }
      }
    }

  }

  test("RTM worker respects the executor OMP setting or defaults to task CPUs") {
    assume(shouldTestPandasUDFs)
    val source =
      createUserDefinedPythonDataSource("FinitePythonSource", PythonRealTimeWorkerEnv.script)
    // Copies spark.executorEnv entries into the function, as the Python client does.
    sparkConf.getExecutorEnv.foreach { case (name, value) =>
      source.dataSourceCls.envVars.put(name, value)
    }
    spark.dataSource.registerPython("FinitePythonSource", source)
    withSQLConf(
      SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
      SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "0ms",
      SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key ->
        "false") {
      withTempDir { directory =>
        val output = new File(directory, "output").getCanonicalPath
        val previousClock = LowLatencyClock.getClock
        LowLatencyClock.setClock(new SystemClock)
        try {
          val query = spark.readStream.format("FinitePythonSource").load()
            .writeStream.outputMode("update").option("mode", "atLeastOnce")
            .option("checkpointLocation", new File(directory, "checkpoint").getCanonicalPath)
            .foreach(new ForeachWriter[Row] {
              override def open(partitionId: Long, epochId: Long): Boolean = true
              override def process(row: Row): Unit = {
                val values = s"${row.getString(0)},${row.getInt(4)}"
                Files.writeString(new File(output).toPath, values)
              }
              override def close(errorOrNull: Throwable): Unit = {}
            }).trigger(RealTimeTrigger("1 second")).start()
          try {
            val expected = s"$expectedOmp,2"
            eventually(timeout(10.seconds)) {
              assert(query.exception.isDefined ||
                Files.readString(new File(output).toPath) == expected)
            }
            query.exception.foreach(throw _)
            info(s"Verified worker OMP and task CPUs: $expected")
          } finally query.stop()
        } finally LowLatencyClock.setClock(previousClock)
      }
    }
  }
}

class PythonRealTimeWorkerExplicitOmpSuite extends PythonRealTimeWorkerEnvSuite {
  override protected def expectedOmp: String = "7"

  override def sparkConf: SparkConf = super.sparkConf
    .set("spark.executorEnv.OMP_NUM_THREADS", "7")
}
