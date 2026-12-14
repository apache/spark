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
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong, AtomicReference}

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Try
import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.json4s.jackson.JsonMethods.parse
import org.mockito.Mockito._

import org.apache.spark.{SparkException, TaskContext}
import org.apache.spark.api.python.{PythonFunction, PythonWorker, PythonWorkerFactory}
import org.apache.spark.sql.{DataFrame, ForeachWriter, Row}
import org.apache.spark.sql.IntegratedUDFTestUtils.{createUserDefinedPythonDataSource, shouldTestPandasUDFs, TestPythonUDF, TestScalarPandasUDF}
import org.apache.spark.sql.connector.read.streaming.{AcceptsLatestSeenOffset, ReadLimit, SupportsAdmissionControl, SupportsRealTimeMode, SupportsTriggerAvailableNow}
import org.apache.spark.sql.execution.datasources.v2.{LowLatencyClock, RealTimeBatchReaderWrap, RealTimeStreamScanExec, SupportsRealTimeBatchRead}
import org.apache.spark.sql.execution.datasources.v2.python._
import org.apache.spark.sql.execution.python.PythonDataSourceSuiteBase
import org.apache.spark.sql.execution.streaming.RealTimeTrigger
import org.apache.spark.sql.execution.streaming.checkpointing.{CommitLog, OffsetSeqLog}
import org.apache.spark.sql.execution.streaming.checkpointing.CheckpointFileManager.CancellableFSDataOutputStream
import org.apache.spark.sql.execution.streaming.runtime.{AsyncProgressTrackingMicroBatchExecution, StreamingQueryWrapper}
import org.apache.spark.sql.execution.streaming.state.{FailureInjectionCheckpointFileManager, FailureInjectionFileSystem, RocksDBStateStoreProvider}
import org.apache.spark.sql.functions.{broadcast, udf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.PartitionOffsetWithIndex
import org.apache.spark.sql.streaming.{OutputMode, RunningCountStatefulProcessor, StreamingQuery, StreamingQueryException, StreamingQueryListener, StreamingQueryProgress, TimeMode, Trigger}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util.{ManualClock, UninterruptibleThread}

private object PythonRealTimeSinkGate {
  @volatile var firstRow = new CountDownLatch(1)
  @volatile var release = new CountDownLatch(1)
}

private object PythonRealTimeWriterStopGate {
  @volatile var entered = new CountDownLatch(1)
  @volatile var release = new CountDownLatch(1)
}

class PythonRealTimeBlockingCheckpointFileManager(path: Path, conf: Configuration)
  extends FailureInjectionCheckpointFileManager(path, conf) {

  override def createAtomic(
      path: Path,
      overwriteIfPossible: Boolean): CancellableFSDataOutputStream = {
    if (path.getParent.getName == "offsets" && path.getName == "1") {
      PythonRealTimeWriterStopGate.entered.countDown()
      var interrupted = false
      var released = false
      while (!released) {
        try {
          PythonRealTimeWriterStopGate.release.await()
          released = true
        } catch {
          case _: InterruptedException => interrupted = true
        }
      }
      if (interrupted) Thread.currentThread().interrupt()
    }
    super.createAtomic(path, overwriteIfPossible)
  }
}

class PythonRealTimeSourceSuite extends PythonDataSourceSuiteBase {
  import testImplicits._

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

  for {
    realTime <- Seq(false, true)
    admissionControl <- Seq(false, true)
    availableNow <- Seq(false, true)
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
        assert(ordinaryPartitions.head.isInstanceOf[PythonStreamingInputPartition])
        assert(stream.createReaderFactory().isInstanceOf[PythonStreamingPartitionReaderFactory])
        if (realTime) {
          val reader = stream.asInstanceOf[SupportsRealTimeMode]
          reader.prepareForRealTimeMode()
          val realTimePartitions = reader.planInputPartitions(start)
          assert(realTimePartitions.length == 1)
          assert(realTimePartitions.head.isInstanceOf[PythonRealTimeInputPartition])
          assert(stream.createReaderFactory().isInstanceOf[PythonRealTimePartitionReaderFactory])
        }
      } finally stream.stop()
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
        val restored = stream.deserializeOffset("""{"0": 2}""")
        stream.asInstanceOf[AcceptsLatestSeenOffset].setLatestSeenOffset(restored)
        assert(parse(stream.latestOffset().json()) == parse(restored.json()))
        if (admissionControl) {
          val admission = stream.asInstanceOf[SupportsAdmissionControl]
          val nextStart = stream.deserializeOffset("""{"0": 3}""")
          assert(admission.latestOffset(nextStart, ReadLimit.allAvailable()) == nextStart)
        }
        val realTime = stream.asInstanceOf[SupportsRealTimeMode]
        assert(realTime.planInputPartitions(restored).length == 1)
        val advanced = realTime.mergeOffsets(Array(
          PythonStreamingSourcePartitionOffset("""{"partition":0,"offset":5}""")))
        assert(parse(stream.latestOffset().json()) == parse(advanced.json()))
      } finally stream.stop()
    }
  }

  Seq(false, true).foreach { codegen =>
    test(s"finite poll reaches sink and checkpoint after deadline - codegen=$codegen") {
      registerSource(sourceScript.replace("    def read(self, partition):", """
        |    def latestOffset(self):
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
                    if (start > 0) {
                      val progress = firstProgress.get()
                      assert(progress != null)
                      assert(parse(progress.sources.head.endOffset) ==
                        parse(s"""{"0":$end}"""))
                      assert(parse(progress.sources.head.latestOffset) ==
                        parse(s"""{"0":$start}"""))
                    }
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

  for {
    operation <- Seq("project-filter", "map", "take", "take-none", "generate", "scala-udf",
      "python-udf", "pandas-udf", "union", "join", "empty-inner", "empty-semi", "empty-anti",
      "shuffle", "watermark", "dedup", "aggregate", "processor", "pruned")
    realTime <- Seq(false, true)
    codegen <- if (realTime && operation.startsWith("empty-")) Seq(false, true) else Seq(true)
  } {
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
          def start(end: Int): StreamingQuery = {
            val input = spark.readStream.format(sourceName).option("end", end)
              .option("idleAfter", "true").load()
            val frame: DataFrame = operation match {
              case "project-filter" => input.selectExpr("id + 1 AS id").filter("id % 2 = 0")
              case "map" => input.as[Int].mapPartitions(_.map(_ + 1)).toDF("id")
              case "take" => input.as[Int].mapPartitions(_.take(1)).toDF("id")
              case "take-none" => input.as[Int].mapPartitions(_.take(0)).toDF("id")
              case "generate" => input.selectExpr("explode(array(id, id)) AS id")
              case "scala-udf" => input.select(udf((id: Int) => id + 1).apply($"id").as("id"))
              case "python-udf" =>
                input.select(TestPythonUDF("identity").apply(input("id")).as("id"))
              case "pandas-udf" =>
                input.select(TestScalarPandasUDF("identity").apply(input("id")).as("id"))
              case "union" => input.union(spark.readStream.format(sourceName).option("end", end)
                .option("idleAfter", "true").option("tag", "right").load())
              case "join" => input.join(broadcast(spark.range(1, 7)
                .selectExpr("CAST(id AS INT) AS id")), "id")
              case "empty-inner" | "empty-semi" | "empty-anti" =>
                val kind = operation.stripPrefix("empty-") match {
                  case "semi" => "left_semi"
                  case "anti" => "left_anti"
                  case _ => "inner"
                }
                input.join(broadcast(spark.range(0).selectExpr("CAST(id AS INT) AS id")),
                  Seq("id"), kind)
              case "pruned" => input.filter("false")
              case "shuffle" => input.repartition(1, $"id")
              case "watermark" => input.selectExpr("id", "timestamp_seconds(id) AS time")
                .withWatermark("time", "1 second").select("id")
              case "dedup" => input.selectExpr("id % 2 AS id").dropDuplicates("id")
              case "aggregate" => input.selectExpr("id % 2 AS id").groupBy("id").count()
              case "processor" => input.filter("id % 3 = 1")
                .selectExpr("CAST(id % 3 AS STRING) AS value").as[String].groupByKey(identity)
                .transformWithState(new RunningCountStatefulProcessor,
                  TimeMode.None(), OutputMode.Update()).toDF("key", "count")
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
              case "map" | "scala-udf" => ids.map(id => (id + 1).toString)
              case "take" => ids.filter(_ % 3 == 1).map(_.toString)
              case "generate" | "union" => ids.flatMap(id => Vector(id.toString, id.toString))
              case "pruned" | "take-none" | "empty-inner" | "empty-semi" => Vector.empty
              case "processor" => if (end == 3) Vector("1,1") else Vector("1,1", "1,2")
              case "dedup" => Vector("0", "1")
              case "aggregate" if realTime => ids.map(id => s"${id % 2},${(id + 1) / 2}")
              case "aggregate" =>
                val first = Vector("0,1", "1,2")
                if (end == 3) first else first ++ Vector("0,3", "1,3")
              case _ => ids.map(_.toString)
            }
          }
          Seq(3, 6).foreach { end =>
            val query = start(end)
            try {
              if (realTime && (operation == "python-udf" || operation == "pandas-udf")) {
                val error = intercept[StreamingQueryException] { query.awaitTermination(60000) }
                val operator = if (operation == "python-udf") "BatchEvalPythonExec"
                  else "ArrowEvalPythonExec"
                assert(error.getMessage.contains("OPERATOR_OR_SINK_NOT_IN_ALLOWLIST"))
                assert(error.getMessage.contains(operator))
              } else eventually(timeout(45.seconds)) {
                assert(query.exception.isEmpty, query.exception.toString)
                assert(seen.value.asScala.toVector.sorted == expected(end).sorted)
                assert(query.lastProgress != null)
                val unread = operation == "pruned" || operation == "take-none" || (!codegen &&
                  (operation == "empty-inner" || operation == "empty-semi"))
                val expectedOffset = if (realTime && unread) 0 else end
                assert(query.lastProgress.sources.forall(source =>
                  parse(source.endOffset) == parse(s"""{"0":$expectedOffset}""")))
                if (end == 3) {
                  val offsets = new OffsetSeqLog(
                    spark, new File(checkpoint, "offsets").getCanonicalPath)
                  val first = offsets.get(0).get.offsets.flatten
                  assert(first.nonEmpty)
                  assert(first.forall(offset =>
                    parse(offset.json()) == parse(s"""{"0":$expectedOffset}""")))
                }
              }
            } finally query.stop()
          }
        }
      }
    }
  }

  for {
    async <- Seq(false, true)
    failureMode <- Seq("initialize", "poll", "records", "footer", "merge", "sink",
      "close", "close-body")
  } {
    test(s"caught failures preserve the checkpoint - async=$async failure=$failureMode") {
      val script = if (failureMode == "initialize") {
        sourceScript.replace("start = partition.value",
          "raise RuntimeError('source initialization failed')")
      } else if (failureMode == "merge") {
        sourceScript.replace(s"class $sourceName(DataSource):", s"""
          |    def mergeOffsets(self, offsets):
          |        raise RuntimeError("source merge failed")
          |
          |class $sourceName(DataSource):""".stripMargin)
      } else if (failureMode == "poll") {
        sourceScript.replace(
          "return iter([(self.start + i,) for i in (1, 2, 3)]), self.start + 3",
          "raise RuntimeError('source poll failed')")
      } else if (failureMode == "sink") {
        sourceScript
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
        SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
        SQLConf.ARROW_EXECUTION_MAX_RECORDS_PER_BATCH.key -> "1",
        SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "0ms",
        SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key ->
          async.toString) {
        withTempDir { directory =>
          val checkpoint = new File(directory, "checkpoint").getCanonicalPath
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
            val commits = new CommitLog(spark, new File(checkpoint, "commits").getCanonicalPath)
            assert(commits.getLatest().isEmpty)
            val offsets = new OffsetSeqLog(spark, new File(checkpoint, "offsets").getCanonicalPath)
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

  Seq(false, true).foreach { streamed =>
    test(s"the JVM engine clock grants each additional poll independently - streamed=$streamed") {
      val resultRecords = if (streamed) {
        "return iter([pa.record_batch([pa.array([1, 2, 3], type=pa.int32())], names=['id'])]), 1"
      } else {
        "return iter([(1,)]), 1"
      }
      val source = registerSource(sourceScript
        .replace("import time", "import time\nimport pyarrow as pa")
        .replace("time.sleep(0.02)", "pass")
        .replace("return iter([(self.start + i,) for i in (1, 2, 3)]), self.start + 3",
          resultRecords))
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
        val result = spark.sparkContext.parallelize(Seq(pair), 1).map { input =>
          val samples = new AtomicInteger()
          val clock = new ManualClock(0L) {
            override def getTimeMillis(): Long = {
              val sample = samples.getAndIncrement()
              if (streamed) super.getTimeMillis() else if (sample == 0) 0L else 3000L
            }
          }
          val previous = LowLatencyClock.getClock
          LowLatencyClock.setClock(clock)
          val reader = new PythonRealTimePartitionReaderFactory(
            function, schema, 2, 1000000000L, function.envVars.asScala.toMap)
            .createReader(PythonRealTimeInputPartition(0, input))
            .asInstanceOf[SupportsRealTimeBatchRead]
          try {
            val rows = Vector.newBuilder[Int]
            if (streamed) {
              assert(reader.readNext(2000L))
              rows += reader.get().getInt(0)
              assert(samples.get() == 1)
              clock.setTime(3000L)
            }
            while (reader.readNext(2000L)) rows += reader.get().getInt(0)
            (rows.result(),
              reader.completedOffset.get.asInstanceOf[PythonStreamingSourcePartitionOffset].json,
              samples.get())
          } finally {
            try reader.close() finally LowLatencyClock.setClock(previous)
          }
        }.collect().head
        assert(result._1 == (if (streamed) Vector(1, 2, 3) else Vector(1)))
        assert(result._2 == """{"partition":0,"offset":1}""")
        assert(result._3 == 2, "Expected one dispatch sample and one additional-poll grant sample")
      } finally driver.stop()
    }
  }

  for {
    firstNative <- Seq(false, true)
    secondNative <- Seq(false, true)
  } {
    test(s"JVM grants admit additional polls beyond the Arrow batch size - " +
        s"native=$firstNative,$secondNative") {
      def records(native: Boolean): String = if (native) {
        "iter([pa.record_batch([pa.array(values, type=pa.int32())], names=['id'])])"
      } else {
        "iter([(value,) for value in values])"
      }
      val pollResult = s"return (${records(firstNative)} if self.start == 3 " +
        s"else ${records(secondNative)}), self.start"
      // Freeze Python time to isolate the JVM permission decisions.
      val source = registerSource(sourceScript
        .replace("import time", "import time\nimport pyarrow as pa")
        .replace("self.start = start", "self.start = start\n        time.monotonic = lambda: 0.0")
        .replace("time.sleep(0.02)", "pass")
        .replace("assert not self.polled, \"A second poll was admitted\"", "pass")
        .replace("return iter([(self.start + i,) for i in (1, 2, 3)]), self.start + 3",
          "values = [self.start + i for i in (1, 2, 3)]\n        self.start += 3\n        " +
            pollResult))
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
        val result = spark.sparkContext.parallelize(Seq(pair), 1).map { input =>
          val samples = new AtomicInteger()
          val clock = new ManualClock(0L) {
            override def getTimeMillis(): Long = if (samples.getAndIncrement() < 2) 0L else 3000L
          }
          val previous = LowLatencyClock.getClock
          val reader = new PythonRealTimePartitionReaderFactory(
            function, schema, 2, 1000000000L, function.envVars.asScala.toMap)
            .createReader(PythonRealTimeInputPartition(0, input))
            .asInstanceOf[SupportsRealTimeBatchRead]
          LowLatencyClock.setClock(clock)
          try {
            val rows = Vector.newBuilder[Int]
            while (reader.readNext(2000L)) rows += reader.get().getInt(0)
            (rows.result(),
              reader.completedOffset.get.asInstanceOf[PythonStreamingSourcePartitionOffset].json,
              samples.get())
          } finally {
            try reader.close() finally LowLatencyClock.setClock(previous)
          }
        }.collect().head
        assert(result._1 == Vector(1, 2, 3, 4, 5, 6))
        assert(result._2 == """{"partition":0,"offset":6}""")
        assert(result._3 == 3, "Expected dispatch, one extra grant and one denied grant")
      } finally driver.stop()
    }
  }

  test("early successful finalization denies further polls and reports the completed response") {
    val source = registerSource(sourceScript
      .replace("time.sleep(0.02)", "pass")
      .replace("self.start = start", "self.start = start\n        time.monotonic = lambda: 0.0"))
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
      val reports = spark.sparkContext.collectionAccumulator[PartitionOffsetWithIndex]
      val result = spark.sparkContext.parallelize(Seq(pair), 1).map { input =>
        val reader = new PythonRealTimePartitionReaderFactory(
          function, schema, 1, 1000000000L, function.envVars.asScala.toMap)
          .createReader(PythonRealTimeInputPartition(0, input))
          .asInstanceOf[SupportsRealTimeBatchRead]
        val wrapper = new RealTimeBatchReaderWrap(
          reader, LowLatencyClock.getTimeMillis() + 60000L, reports)
        assert(wrapper.next())
        wrapper.get().getInt(0)
      }.collect().toVector
      assert(result == Vector(1))
      assert(reports.value.size() == 1)
      assert(reports.value.get(0).partitionOffset
        .asInstanceOf[PythonStreamingSourcePartitionOffset].json ==
        """{"partition":0,"offset":3}""")
    } finally driver.stop()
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
            function, schema, if (mode == "empty") 2 else 1, 0L, function.envVars.asScala.toMap)
            .createReader(PythonRealTimeInputPartition(0, input))
            .asInstanceOf[SupportsRealTimeBatchRead]
          def position: Option[String] = reader.completedOffset.map(
            _.asInstanceOf[PythonStreamingSourcePartitionOffset].json)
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
                assert(position.contains("""{"partition":0,"offset":3}"""))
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
                    assert(position.contains("""{"partition":0,"offset":3}"""))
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

  test("a failed sink leaves the Python source checkpoint uncommitted") {
    registerSource()
    withSQLConf(
      SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
      SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key ->
          "false") {
      withTempDir { directory =>
        val checkpoint = new File(directory, "checkpoint").getCanonicalPath
        val query = spark.readStream.format(sourceName).load().writeStream.outputMode("update")
          .option("checkpointLocation", checkpoint).option("mode", "atLeastOnce")
          .foreach(new ForeachWriter[Row] {
            override def open(partitionId: Long, epochId: Long): Boolean = true
            override def process(row: Row): Unit =
              throw new IllegalStateException("intentional sink failure")
            override def close(errorOrNull: Throwable): Unit = {}
          }).trigger(RealTimeTrigger("1 second")).start()
        try {
          val failure = intercept[StreamingQueryException] { query.awaitTermination(60000) }
          assert(failure.getMessage.contains("intentional sink failure"))
          val commits = new CommitLog(spark, new File(checkpoint, "commits").getCanonicalPath)
          assert(commits.getLatest().isEmpty)
        } finally query.stop()
      }
    }
  }

  // Async cases retain regression assertions for the shared MBM/RTM pending-commit issue.
  Seq((false, "none"), (true, "none"), (true, "commit"), (true, "write"),
      (true, "sink"), (true, "writer-wait"), (true, "writer-timeout"),
      (true, "queued-write"), (true, "queued-both"))
    .foreach { case (async, failure) =>
    test(s"source commits finish before worker stop - async=$async failure=$failure") {
      val failCommit = failure == "commit" || failure == "sink" || failure == "queued-both"
      val heldWriter = failure.startsWith("writer-")
      val callback = s"""
        |    def commit(self, end):
        |        with open(self.options["commitpath"], "a") as output:
        |            output.write(str(os.getpid()) + ":" + str(end["0"]) + chr(10))
        |        if self.options.get("failcommit", "false") == "true":
        |            raise RuntimeError("intentional source commit failure")
        |
        |class $sourceName(DataSource):""".stripMargin
      registerSource(sourceScript.replace("import time", "import time\nimport os")
        .replace(s"class $sourceName(DataSource):", callback)
        .replace("return {\"0\": 0}",
          """with open(self.options["driverpidpath"], "w") as output:
            |            output.write(str(os.getpid()))
            |        return {"0": 0}""".stripMargin))
      withSQLConf(
        SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
        SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "0ms",
        SQLConf.STREAMING_STOP_TIMEOUT.key -> (if (failure == "writer-wait") "2s" else "0ms"),
        SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key ->
          async.toString,
        SQLConf.STREAMING_CHECKPOINT_FILE_MANAGER_CLASS.parent.key ->
          (if (heldWriter) classOf[PythonRealTimeBlockingCheckpointFileManager].getName
           else classOf[FailureInjectionCheckpointFileManager].getName)) {
        withTempDir { directory =>
          val checkpoint = new File(directory, "checkpoint")
          val driverPid = new File(directory, "driver-pid")
          val callbackPath = new File(directory, "callbacks")
          val injection = FailureInjectionFileSystem.registerTempPath(checkpoint.getPath)
          val semaphore = FailureInjectionFileSystem.createAtomicDelaySemaphore
          if (async && !heldWriter) injection.delayCreateAtomicRegex = Seq(".*/offsets/1")
          PythonRealTimeWriterStopGate.entered = new CountDownLatch(1)
          PythonRealTimeWriterStopGate.release = new CountDownLatch(1)
          val events = new java.util.concurrent.ConcurrentHashMap[
            java.util.UUID, StreamingQueryListener.QueryTerminatedEvent]()
          val listener = new StreamingQueryListener {
            override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent): Unit = {}
            override def onQueryProgress(
                event: StreamingQueryListener.QueryProgressEvent): Unit = {}
            override def onQueryTerminated(
                event: StreamingQueryListener.QueryTerminatedEvent): Unit = {
              events.put(event.runId, event)
            }
          }
          spark.streams.addListener(listener)
          PythonRealTimeSinkGate.firstRow = new CountDownLatch(1)
          PythonRealTimeSinkGate.release = new CountDownLatch(1)
          def start(block: Boolean, fail: Boolean): StreamingQuery = {
            spark.readStream.format(sourceName).option("end", "9").option("idleafter", "true")
              .option("commitPath", callbackPath.getCanonicalPath).option("failCommit", fail)
              .option("driverPidPath", driverPid.getCanonicalPath)
              .load().writeStream.outputMode("update")
              .option("checkpointLocation", checkpoint.getCanonicalPath)
              .option("mode", "atLeastOnce").option("asyncProgressTrackingEnabled", async)
              .foreach(new ForeachWriter[Row] {
                override def open(partitionId: Long, epochId: Long): Boolean = true
                override def process(row: Row): Unit = {
                  if (block && row.getInt(0) == 7) {
                    PythonRealTimeSinkGate.firstRow.countDown()
                    if (failure == "sink") {
                      throw new IllegalStateException("intentional primary sink failure")
                    }
                    PythonRealTimeSinkGate.release.await()
                  }
                }
                override def close(errorOrNull: Throwable): Unit = {}
              }).trigger(RealTimeTrigger("1 second")).start()
          }
          val query = start(block = true, fail = failCommit)
          val execution = query.asInstanceOf[StreamingQueryWrapper].streamingQuery
          val uncaught = new AtomicReference[Throwable]()
          execution.queryExecutionThread.setUncaughtExceptionHandler(
            (_: Thread, error: Throwable) => uncaught.set(error))
          val stopError = new AtomicReference[Throwable]()
          val stopElapsedNs = new AtomicLong()
          val stopStartedNs = new AtomicLong()
          val stopper = new Thread(() => {
            val started = System.nanoTime()
            stopStartedNs.set(started)
            try query.stop() catch { case error: Throwable => stopError.set(error) }
            finally stopElapsedNs.set(System.nanoTime() - started)
          })
          try {
            assert(PythonRealTimeSinkGate.firstRow.await(30, TimeUnit.SECONDS))
            if (async) {
              if (heldWriter) assert(PythonRealTimeWriterStopGate.entered.getCount == 0)
              else assert(semaphore.hasQueuedThreads)
              assert(!callbackPath.exists())
            }
            if (failure == "sink") {
              eventually(timeout(30.seconds)) {
                assert(query.exception.exists(_.getMessage.contains("intentional primary sink")))
              }
            }
            stopper.start()
            if (async) {
              eventually(timeout(30.seconds)) {
                assert(execution.queryExecutionThread.getStackTrace.exists { frame =>
                  frame.getClassName == classOf[AsyncProgressTrackingMicroBatchExecution].getName &&
                    frame.getMethodName == "cleanup"
                })
              }
              if (failure == "write") {
                injection.failureCreateAtomicRegex = Seq(".*/offsets/1")
              } else if (failure.startsWith("queued-")) {
                injection.failureCreateAtomicRegex = Seq(".*/commits/1")
              }
              if (failure == "writer-wait") {
                stopper.join(10000)
                assert(!stopper.isAlive)
                assert(stopError.get().isInstanceOf[java.util.concurrent.TimeoutException])
                assert(stopElapsedNs.get() >= 2.seconds.toNanos)
                val input = scala.io.Source.fromFile(driverPid)
                val pid = try input.mkString.toLong finally input.close()
                assert(ProcessHandle.of(pid).isPresent && ProcessHandle.of(pid).get().isAlive)
                PythonRealTimeWriterStopGate.release.countDown()
              } else if (!heldWriter) {
                injection.delayCreateAtomicRegex = Seq.empty
                semaphore.release()
              }
            }
            stopper.join(60000)
            assert(!stopper.isAlive)
            if (failure != "writer-wait") assert(stopError.get() == null)
            assert(uncaught.get() == null)
            eventually(timeout(30.seconds)) {
              assert(spark.streams.get(query.id) == null)
              assert(!execution.queryExecutionThread.isAlive)
              assert(events.containsKey(query.runId))
            }
            assert(uncaught.get() == null)
            val event = events.get(query.runId)
            if (failure == "writer-timeout") {
              assert(query.exception.exists(_.cause.isInstanceOf[
                java.util.concurrent.TimeoutException]))
              assert(event.exception.exists(_.contains("Async progress writes did not stop")))
              assert(!callbackPath.exists())
            } else if (failure == "sink") {
              assert(query.exception.exists(_.getMessage.contains("intentional primary sink")))
              assert(event.exception.exists(_.contains("intentional primary sink")))
              assert(event.exception.exists(_.contains("intentional source commit")))
            } else if (failure == "write") {
              assert(query.exception.exists(_.getCondition == "STREAM_FAILED"))
              assert(event.exception.exists(_.contains("Fake File System Create Atomic Failure")))
              assert(event.errorClassOnException.contains("STREAMING_ASYNC_OPERATION_FAILED"))
              assert(!callbackPath.exists())
            } else if (failure.startsWith("queued-")) {
              assert(query.exception.exists(_.cause.getMessage.contains(
                "STREAMING_ASYNC_OPERATION_FAILED")))
              assert(event.exception.exists(_.contains("Fake File System Create Atomic Failure")))
              assert(event.errorClassOnException.contains("STREAMING_ASYNC_OPERATION_FAILED"))
              if (failCommit) {
                assert(event.exception.exists(_.contains("intentional source commit")))
              }
            } else if (failCommit) {
              assert(query.exception.exists(_.getMessage.contains("intentional source commit")))
              assert(event.exception.exists(_.contains("intentional source commit")))
              assert(event.errorClassOnException.contains(
                "PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR"))
            } else {
              assert(query.exception.isEmpty, query.exception.toString)
              assert(event.exception.isEmpty)
              assert(event.errorClassOnException.isEmpty)
            }
            val pidInput = scala.io.Source.fromFile(driverPid)
            val sourcePid = try pidInput.mkString.toLong finally pidInput.close()
            if (failure != "write" && failure != "writer-timeout") {
              val callbacks = scala.io.Source.fromFile(callbackPath)
              val completed = try callbacks.getLines().toVector finally callbacks.close()
              assert(completed.nonEmpty)
              if (failure.startsWith("queued-")) {
                assert(completed == Vector(s"$sourcePid:3"))
              }
              eventually(timeout(30.seconds)) {
                completed.foreach { line =>
                  val pid = line.takeWhile(_ != ':').toLong
                  assert(pid == sourcePid)
                  assert(!ProcessHandle.of(pid).isPresent || !ProcessHandle.of(pid).get().isAlive)
                }
              }
            }
            eventually(timeout(30.seconds)) {
              assert(!ProcessHandle.of(sourcePid).isPresent ||
                !ProcessHandle.of(sourcePid).get().isAlive)
            }
            PythonRealTimeWriterStopGate.release.countDown()
            if (heldWriter) {
              eventually(timeout(30.seconds)) {
                assert(!execution.asInstanceOf[AsyncProgressTrackingMicroBatchExecution]
                  .areWritesPendingOrInProgress())
              }
            }
            injection.failureCreateAtomicRegex = Seq.empty
            val restarted = start(block = false, fail = false)
            try {
              eventually(timeout(30.seconds)) {
                assert(restarted.exception.isEmpty, restarted.exception.toString)
                assert(restarted.lastProgress != null)
              }
            } finally restarted.stop()
            assert(spark.streams.get(restarted.id) == null)
            assert(restarted.exception.isEmpty, restarted.exception.toString)
            eventually(timeout(30.seconds)) { assert(events.containsKey(restarted.runId)) }
          } finally {
            injection.delayCreateAtomicRegex = Seq.empty
            injection.failureCreateAtomicRegex = Seq.empty
            semaphore.release()
            PythonRealTimeSinkGate.release.countDown()
            PythonRealTimeWriterStopGate.release.countDown()
            if (query.isActive) query.stop()
            stopper.join(60000)
            semaphore.drainPermits()
            spark.streams.removeListener(listener)
            FailureInjectionFileSystem.removePathFromTempToInjectionState(checkpoint.getPath)
          }
        }
      }
    }
  }

  private val driverStopCases = for {
    stage <- Seq("response", "header", "body", "ack")
    mode <- Seq("complete", "timeout")
  } yield (stage, mode)

  (driverStopCases ++ Seq(("response", "grace"), ("ack", "grace"),
      ("response", "async-error"))).foreach { case (stage, stopMode) =>
    test(s"driver exchange retains framing until completion or timeout - $stage $stopMode") {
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
             |        if ("$stage" != "ack" and start["0"] >= 6 and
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
        SQLConf.STREAMING_STOP_TIMEOUT.key -> (if (stopMode == "timeout") "2s" else "0ms"),
        SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "0ms",
        SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
        SQLConf.STREAMING_CHECKPOINT_FILE_MANAGER_CLASS.parent.key ->
          classOf[FailureInjectionCheckpointFileManager].getName,
        // The ACK must start during normal execution while its Python worker is live.
        SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key ->
          (stage != "ack").toString) {
        withTempDir { directory =>
          val entered = new File(directory, "entered")
          val release = new File(directory, "release")
          val callbackPath = new File(directory, "callbacks")
          val checkpoint = new File(directory, "checkpoint")
          val injection = FailureInjectionFileSystem.registerTempPath(checkpoint.getPath)
          val semaphore = FailureInjectionFileSystem.createAtomicDelaySemaphore
          if (stage != "ack") injection.delayCreateAtomicRegex = Seq(".*/offsets/1")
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
          def start(gate: Boolean): StreamingQuery = spark.readStream.format(sourceName)
            .option("gatePath", entered.getCanonicalPath).option("end", "9")
            .option("idleafter", "true").option("gated", gate)
            .option("releasePath", release.getCanonicalPath)
            .option("commitPath", callbackPath.getCanonicalPath).load()
            .writeStream.outputMode("update").option("mode", "atLeastOnce")
            .option("checkpointLocation", checkpoint.getCanonicalPath)
            .foreach(new ForeachWriter[Row] {
              override def open(partitionId: Long, epochId: Long): Boolean = true
              override def process(row: Row): Unit = {}
              override def close(errorOrNull: Throwable): Unit = {}
            }).trigger(RealTimeTrigger("1 second")).start()
          val query = start(gate = true)
          val execution = query.asInstanceOf[StreamingQueryWrapper].streamingQuery
          val uncaught = new AtomicReference[Throwable]()
          execution.queryExecutionThread.setUncaughtExceptionHandler(
            (_: Thread, error: Throwable) => uncaught.set(error))
          val stopError = new AtomicReference[Throwable]()
          val stopElapsedNs = new AtomicLong()
          val stopStartedNs = new AtomicLong()
          val stopper = new Thread(() => {
            val started = System.nanoTime()
            stopStartedNs.set(started)
            try query.stop() catch { case error: Throwable => stopError.set(error) }
            finally stopElapsedNs.set(System.nanoTime() - started)
          })
          try {
            val firstWait = entered
            eventually(timeout(30.seconds)) { assert(firstWait.length() > 0) }
            if (stage == "ack") {
              assert(callbackPath.exists())
              eventually(timeout(30.seconds)) {
                val frames = execution.queryExecutionThread.getStackTrace.map(_.getMethodName)
                assert(frames.contains("commit") && frames.contains("readInt"))
              }
              val input = scala.io.Source.fromFile(firstWait)
              val pid = try input.mkString.toLong finally input.close()
              assert(ProcessHandle.of(pid).isPresent && ProcessHandle.of(pid).get().isAlive)
              stopper.start()
              if (!forceStop) {
                eventually(timeout(10.seconds)) {
                  assert(stopper.getStackTrace.exists {
                    _.getMethodName == "interruptAndAwaitExecutionThreadTermination"
                  })
                }
                release.createNewFile()
              }
            } else {
              assert(semaphore.hasQueuedThreads)
              assert(!callbackPath.exists())
              eventually(timeout(30.seconds)) {
                val frames = execution.queryExecutionThread.getStackTrace.map(_.getMethodName)
                assert(frames.contains("planRealTimePartitions"))
                assert(frames.contains(if (stage == "body") "readBytes" else "readStatus"))
              }
              if (stopMode == "async-error") {
                injection.failureCreateAtomicRegex = Seq(".*/commits/1")
                injection.delayCreateAtomicRegex = Seq.empty
                semaphore.release()
              } else {
                stopper.start()
              }
              if (!forceStop) {
                release.createNewFile()
                eventually(timeout(30.seconds)) {
                  assert(execution.queryExecutionThread.getStackTrace.exists { frame =>
                    frame.getClassName ==
                      classOf[AsyncProgressTrackingMicroBatchExecution].getName &&
                      frame.getMethodName == "cleanup"
                  })
                }
                injection.delayCreateAtomicRegex = Seq.empty
                semaphore.release()
              }
              if (stopMode == "grace") {
                val input = scala.io.Source.fromFile(firstWait)
                val pid = try input.mkString.toLong finally input.close()
                eventually(timeout(20.seconds)) {
                  assert(!ProcessHandle.of(pid).isPresent || !ProcessHandle.of(pid).get().isAlive)
                }
                assert(System.nanoTime() - stopStartedNs.get() >= 10.seconds.toNanos)
                injection.delayCreateAtomicRegex = Seq.empty
                semaphore.release()
              }
            }
            stopper.join(if (stopMode == "grace") 30000 else 10000)
            assert(!stopper.isAlive)
            if (stopMode == "grace") {
              assert(stopElapsedNs.get() >= 10.seconds.toNanos)
            }
            if (stopMode == "timeout") {
              assert(stopError.get().isInstanceOf[java.util.concurrent.TimeoutException])
              assert(stopElapsedNs.get() >= 2.seconds.toNanos)
              assert(stopError.get().getMessage.contains(SQLConf.STREAMING_STOP_TIMEOUT.key))
            } else {
              assert(stopError.get() == null)
            }
            if (stopMode == "timeout" && stage != "ack") {
              injection.delayCreateAtomicRegex = Seq.empty
              semaphore.release()
            }
            eventually(timeout(30.seconds)) {
              assert(!execution.queryExecutionThread.isAlive)
              assert(spark.streams.get(query.id) == null)
              assert(event.get() != null && event.get().runId == query.runId)
            }
            assert(uncaught.get() == null)
            val input = scala.io.Source.fromFile(firstWait)
            val pid = try input.mkString.toLong finally input.close()
            eventually(timeout(30.seconds)) {
              assert(!ProcessHandle.of(pid).isPresent || !ProcessHandle.of(pid).get().isAlive)
            }
            if (!forceStop) {
              assert(query.exception.isEmpty, query.exception.toString)
              assert(event.get().exception.isEmpty)
            } else if (stopMode == "async-error") {
              assert(query.exception.exists(_.cause.getMessage.contains(
                "STREAMING_ASYNC_OPERATION_FAILED")))
              assert(event.get().errorClassOnException.contains("STREAMING_ASYNC_OPERATION_FAILED"))
              assert(event.get().exception.exists(_.contains("Fake File System")))
              assert(event.get().exception.exists(_.contains("unacknowledged")))
            } else {
              assert(query.exception.exists(_.getMessage.contains("unacknowledged")))
              assert(event.get().exception.exists(_.contains("unacknowledged")))
            }
            if (!forceStop || stage == "ack") {
              val input = scala.io.Source.fromFile(callbackPath)
              try assert(input.getLines().toVector == Vector(s"$pid:3")) finally input.close()
            } else {
              assert(!callbackPath.exists())
            }
            injection.failureCreateAtomicRegex = Seq.empty
            val restarted = start(gate = false)
            try {
              eventually(timeout(30.seconds)) {
                assert(restarted.exception.isEmpty, restarted.exception.toString)
                assert(restarted.lastProgress != null)
              }
            } finally restarted.stop()
            assert(restarted.exception.isEmpty, restarted.exception.toString)
            assert(spark.streams.get(restarted.id) == null)
          } finally {
            injection.delayCreateAtomicRegex = Seq.empty
            injection.failureCreateAtomicRegex = Seq.empty
            semaphore.release()
            release.createNewFile()
            stopper.join(10000)
            if (execution.queryExecutionThread.isAlive) query.stop()
            semaphore.drainPermits()
            spark.streams.removeListener(listener)
            FailureInjectionFileSystem.removePathFromTempToInjectionState(checkpoint.getPath)
          }
        }
      }
    }
  }

  Seq(false, true).foreach { async =>
    test(s"startup stop closes active and idle Python sources - async=$async") {
      val heldPrepare = sourceScript.replace("import time", "import time\nimport os, sys")
        .replace("self.options = options",
          """self.options = options
            |        with open(self.options["pidpath"], "w") as output:
            |            output.write(str(os.getpid()))
            |        if self.options.get("hold", "false") == "true":
            |            worker = sys.modules["__main__"]
            |            original = worker.read_int
            |            def read(stream):
            |                value = original(stream)
            |                if value == worker.PREPARE_FOR_REAL_TIME_MODE_FUNC_ID:
            |                    with open(self.options["marker"], "w") as output:
            |                        output.write("prepare")
            |                    time.sleep(600)
            |                return value
            |            worker.read_int = read""".stripMargin)
      registerSource(heldPrepare)
      val peerName = "IdlePythonSource"
      val peer = createUserDefinedPythonDataSource(peerName,
        heldPrepare.replace(s"class $sourceName(DataSource):", s"class $peerName(DataSource):"))
      spark.dataSource.registerPython(peerName, peer)
      withSQLConf(
        SQLConf.STREAMING_STOP_TIMEOUT.key -> "2s",
        SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
        SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key ->
          async.toString) {
        withTempDir { directory =>
          val marker = new File(directory, "prepare")
          val activePid = new File(directory, "active")
          val peerPid = new File(directory, "peer")
          val input = spark.readStream.format(sourceName).option("hold", "true")
            .option("marker", marker.getCanonicalPath).option("pidPath", activePid.getCanonicalPath)
            .load().union(spark.readStream.format(peerName)
              .option("pidPath", peerPid.getCanonicalPath).load())
          val terminated = new AtomicReference[StreamingQueryListener.QueryTerminatedEvent]()
          val listener = new StreamingQueryListener {
            override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent): Unit = {}
            override def onQueryProgress(
                event: StreamingQueryListener.QueryProgressEvent): Unit = {}
            override def onQueryTerminated(
                event: StreamingQueryListener.QueryTerminatedEvent): Unit = terminated.set(event)
          }
          spark.streams.addListener(listener)
          val query = input.writeStream.outputMode("update").option("mode", "atLeastOnce")
            .option("checkpointLocation", new File(directory, "checkpoint").getCanonicalPath)
            .foreach(new ForeachWriter[Row] {
              override def open(partitionId: Long, epochId: Long): Boolean = true
              override def process(row: Row): Unit = {}
              override def close(errorOrNull: Throwable): Unit = {}
            }).trigger(RealTimeTrigger("1 second")).start()
          val execution = query.asInstanceOf[StreamingQueryWrapper].streamingQuery
          val uncaught = new AtomicReference[Throwable]()
          execution.queryExecutionThread.setUncaughtExceptionHandler(
            (_: Thread, error: Throwable) => uncaught.set(error))
          val stopError = new AtomicReference[Throwable]()
          val elapsed = new AtomicLong()
          val stopper = new Thread(() => {
            val started = System.nanoTime()
            try query.stop() catch { case error: Throwable => stopError.set(error) }
            finally elapsed.set(System.nanoTime() - started)
          })
          try {
            eventually(timeout(30.seconds)) {
              assert(marker.length() > 0 && activePid.length() > 0 && peerPid.length() > 0)
              assert(execution.queryExecutionThread.getStackTrace.exists {
                _.getMethodName == "prepareForRealTimeMode"
              })
            }
            def readPid(path: File): Long = {
              val input = scala.io.Source.fromFile(path)
              try input.mkString.toLong finally input.close()
            }
            val active = readPid(activePid)
            val idle = readPid(peerPid)
            assert(active != idle)
            stopper.start()
            eventually(timeout(2.seconds)) {
              assert(stopper.getState == Thread.State.TIMED_WAITING)
            }
            assert(ProcessHandle.of(idle).isPresent && ProcessHandle.of(idle).get().isAlive)
            stopper.join(10000)
            assert(!stopper.isAlive)
            assert(stopError.get().isInstanceOf[java.util.concurrent.TimeoutException])
            assert(elapsed.get() >= 2.seconds.toNanos)
            eventually(timeout(30.seconds)) {
              assert(!execution.queryExecutionThread.isAlive)
              assert(spark.streams.get(query.id) == null)
              assert(terminated.get() != null && terminated.get().runId == query.runId)
              Seq(active, idle).foreach { pid =>
                assert(!ProcessHandle.of(pid).isPresent || !ProcessHandle.of(pid).get().isAlive)
              }
            }
            assert(uncaught.get() == null)
          } finally {
            stopper.join(10000)
            if (execution.queryExecutionThread.isAlive) query.stop()
            spark.streams.removeListener(listener)
          }
        }
      }
    }
  }

  for {
    realTime <- Seq(false, true)
    firstFailure <- Seq("none", "stopWorker", "stop")
  } {
    test(s"driver cleanup retries only in MBM: realTime=$realTime, failure=$firstFailure") {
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
      setField("realTimeMode", realTime)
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
        val retryCount = if (realTime) 0 else 1
        verify(factory, times(retryCount)).stopWorker(worker)
        verify(factory, times(retryCount)).stop()
        verifyNoMoreInteractions(factory)
      } finally {
        setField("pythonWorkerFactory", None)
        runner.stop()
      }
    }
  }

  test("driver exchanges preserve an interrupt set before their request") {
    val source = registerSource()
    val ds = new PythonDataSourceV2
    ds.setShortName(sourceName)
    val schema = StructType.fromDDL("id INT")
    val options = CaseInsensitiveStringMap.empty()
    val runner = new PythonStreamingSourceRunner(source.createPythonFunction(
      ds.getOrCreateDataSourceInPython(sourceName, options, Some(schema)).dataSource), schema)
    val failure = new AtomicReference[Throwable]()
    val restored = new AtomicBoolean(false)
    val thread = new UninterruptibleThread("python-rtm-preinterrupted-driver-test") {
      override def run(): Unit = {
        try {
          Thread.currentThread().interrupt()
          val pairs = runner.planRealTimePartitions("""{"0":0}""")
          restored.set(Thread.currentThread().isInterrupted)
          assert(pairs.length == 1)
          Thread.interrupted()
          assert(parse(runner.mergeOffsets(Array("""{"partition":0,"offset":3}"""))) ==
            parse("""{"0":3}"""))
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
      assert(restored.get())
      Option(failure.get()).foreach(error => throw error)
    } finally runner.stop()
  }

  test("an exchange begun after stop receives its own bounded grace") {
    withTempDir { directory =>
      val marker = new File(directory, "driver")
      val source = registerSource(sourceScript.replace("import time", "import time\nimport os")
        .replace("self.options = options",
          """self.options = options
            |        with open(self.options["marker"], "w") as output:
            |            output.write(str(os.getpid()))""".stripMargin)
        .replace("def planInputPartitions(self, start):",
          """def planInputPartitions(self, start):
            |        time.sleep(600)""".stripMargin))
      val ds = new PythonDataSourceV2
      ds.setShortName(sourceName)
      val schema = StructType.fromDDL("id INT")
      val options = new CaseInsensitiveStringMap(Map("marker" -> marker.getCanonicalPath).asJava)
      val runner = new PythonStreamingSourceRunner(source.createPythonFunction(
        ds.getOrCreateDataSourceInPython(sourceName, options, Some(schema)).dataSource), schema) {
        override protected def realTimeDriverStopGraceMs: Long = 200L
      }
      val failure = new AtomicReference[Throwable]()
      val thread = new UninterruptibleThread("python-rtm-late-driver-exchange-test") {
        override def run(): Unit = {
          try runner.planRealTimePartitions("""{"0":0}""")
          catch { case error: Throwable => failure.set(error) }
        }
      }
      try {
        runner.init()
        runner.prepareForRealTimeMode()
        runner.beginRealTimeStop()
        thread.start()
        thread.join(10000)
        assert(!thread.isAlive)
        assert(failure.get().isInstanceOf[java.io.InterruptedIOException])
        val poisoned = intercept[PythonRealTimeDriverExchangeAbortedException] {
          runner.commit("""{"0":0}""")
        }
        assert(poisoned.getMessage.contains("unacknowledged"))
        val input = scala.io.Source.fromFile(marker)
        val pid = try input.mkString.toLong finally input.close()
        eventually(timeout(30.seconds)) {
          assert(!ProcessHandle.of(pid).isPresent || !ProcessHandle.of(pid).get().isAlive)
        }
      } finally runner.stop()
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
      |    def mergeOffsets(self, offsets):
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

  Seq("rows", "empty", "null", "poll-error", "iterator-error", "offset-error").foreach { mode =>
    test(s"positive-grant zero-delay response uses normal transport - $mode") {
      val response = mode match {
        case "empty" => "return iter([]), self.start"
        case "null" => "return iter([]), None"
        case "poll-error" => "raise RuntimeError('initial poll failed')"
        case "iterator-error" =>
          """def records():
            |            yield (1,)
            |            raise RuntimeError('initial iterator failed')
            |        return records(), 3""".stripMargin
        case "offset-error" => "return iter([(1,)]), float('nan')"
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
              // Each replacement attempt receives a positive grant before its response overruns.
              (1 to 2).map { _ =>
                LowLatencyClock.getClock.asInstanceOf[ManualClock].setTime(0L)
                val reader = new PythonRealTimePartitionReaderFactory(
                  function, schema, 1, 0L, function.envVars.asScala.toMap)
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
                    assert(message.contains(if (mode == "offset-error") "JSON" else "initial"))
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
          assert(error.getMessage.contains(if (mode == "offset-error") "JSON" else "initial"))
          assert(reports.value.isEmpty)
        } else {
          val expectedRows = if (mode == "rows") Vector(1, 2, 3) else Vector.empty
          assert(run() == Vector(expectedRows, expectedRows))
          val token = if (mode == "null") "null" else if (mode == "empty") "5" else "3"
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
        val outcomes = spark.sparkContext.parallelize(Seq(partition), 1).map { input =>
          val previousClock = LowLatencyClock.getClock
          try {
            (1 to 2).map { _ =>
              val reader = new PythonRealTimePartitionReaderFactory(
                function, schema, 1, 0L, function.envVars.asScala.toMap)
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
                true
              } finally wrapper.close()
            }.toVector
          } finally LowLatencyClock.setClock(previousClock)
        }.collect().head
        assert(outcomes == Vector(true, true))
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
            function, schema, 1, 0L, function.envVars.asScala.toMap)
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

  test("default driver merge preserves an unread peer when replanning") {
    val source = registerSource(sourceScript.replace(
      "return [InputPartition(start[\"0\"])]",
      "return [InputPartition(value) for value in start.values()]"))
    val ds = new PythonDataSourceV2
    ds.setShortName(sourceName)
    val schema = StructType.fromDDL("id INT")
    val options = new CaseInsensitiveStringMap(Map("end" -> "100").asJava)
    val driver = PythonMicroBatchStream.createPythonStreamingSourceRunner(
      ds, sourceName, schema, options)
    try {
      driver.init()
      driver.prepareForRealTimeMode()
      val plan = driver.planRealTimePartitions("""{"0":17,"1":29}""")
      assert(plan.length == 2)
      val function = source.createPythonFunction(
        ds.getOrCreateDataSourceInPython(sourceName, options, Some(schema)).dataSource)
      // Only one planned partition runs; the driver retains its unreported peer.
      val position = spark.sparkContext.parallelize(Seq(plan.head), 1).map { partition =>
        val reader = new PythonRealTimePartitionReaderFactory(
          function, schema, 1, 0L, function.envVars.asScala.toMap)
          .createReader(PythonRealTimeInputPartition(0, partition))
          .asInstanceOf[SupportsRealTimeBatchRead]
        val previousClock = LowLatencyClock.getClock
        LowLatencyClock.setClock(new ManualClock(0L))
        try {
          while (reader.readNext(1000L)) {}
          assert(reader.completedOffset.nonEmpty)
          reader.completedOffset.get.asInstanceOf[PythonStreamingSourcePartitionOffset].json
        } finally {
          try reader.close() finally LowLatencyClock.setClock(previousClock)
        }
      }.collect().head
      val merged = driver.mergeOffsets(Array(position))
      assert(parse(merged) == parse("""{"0":20,"1":29}"""))
      assert(driver.planRealTimePartitions(merged).length == 2)
    } finally driver.stop()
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
          .replace("output.write(json.dumps(start) + chr(10))",
            "output.write(json.dumps(start) + chr(10))\n        self.planned_start = start")
          .replace(s"class $sourceName(DataSource):", s"""
            |class CustomReader(Reader):
            |    def mergeOffsets(self, offsets):
            |        result = json.loads(json.dumps(self.planned_start))
            |        target = result["shards"] if "shards" in result else result
            |        target.update(super().mergeOffsets(offsets))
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
              val query = spark.readStream.format(sourceName).option("end", end)
                .option("planpath", plans.getCanonicalPath).load().as[Int].mapPartitions { input =>
                  // Returning without probing B's input deterministically leaves it unread.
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
                val commits = new CommitLog(spark, new File(checkpoint, "commits").getCanonicalPath)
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
                  assert(PythonRealTimeSinkGate.firstRow.await(30, TimeUnit.SECONDS),
                    failing.exception.toString)
                  val failedInput = scala.io.Source.fromFile(failedPlans)
                  val recoveredStart = try failedInput.getLines().next() finally failedInput.close()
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
                  val error = intercept[StreamingQueryException] {
                    failing.awaitTermination(60000)
                  }
                  val expected = if (startFormat == "ordinal") {
                    "intentional preserved checkpoint sink failure"
                  } else "Implement mergeOffsets()"
                  assert(error.getMessage.contains(expected), error.getMessage)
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
                val failedInput = scala.io.Source.fromFile(failedPlans)
                val failedStart = try failedInput.getLines().next() finally failedInput.close()
                assert(parse(failedStart) == parse(offsetJson(10)))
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
    withSQLConf(SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "500us") {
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
          val reader = new PythonRealTimePartitionReaderFactory(
            function, schema, 1, 500000L, function.envVars.asScala.toMap)
            .createReader(PythonRealTimeInputPartition(0, pair))
            .asInstanceOf[SupportsRealTimeBatchRead]
          try {
            val start = reader.completedOffset
            assert(!reader.readNext(LowLatencyClock.getTimeMillis() + 1000L))
            val end = reader.completedOffset.get
              .asInstanceOf[PythonStreamingSourcePartitionOffset].json
            (start, end)
          } finally reader.close()
        }.collect()
        assert(positions.head == (None, """{"partition":0,"offset":null}"""))
        assert(runner.mergeOffsets(Array(positions.head._2,
          """{"partition":1,"offset":17}""")) == """{"0": null, "1": 17}""")
        runner.planRealTimePartitions("""{"0": 3}""")
        assert(runner.mergeOffsets(Array.empty) == """{"0": 3}""")
      } finally runner.stop()
    }
  }
}
