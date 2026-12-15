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
import java.util.concurrent.{CountDownLatch, ThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Try
import scala.util.control.NonFatal

import org.json4s.jackson.JsonMethods.parse
import org.mockito.Mockito._

import org.apache.spark.{SparkException, SparkThrowable, TaskContext}
import org.apache.spark.api.python.{PythonFunction, PythonWorker, PythonWorkerFactory}
import org.apache.spark.sql.{DataFrame, ForeachWriter, Row}
import org.apache.spark.sql.IntegratedUDFTestUtils.{createUserDefinedPythonDataSource, shouldTestPandasUDFs, TestPythonUDF}
import org.apache.spark.sql.connector.read.streaming.{AcceptsLatestSeenOffset, ReadLimit, SupportsAdmissionControl, SupportsRealTimeMode, SupportsTriggerAvailableNow}
import org.apache.spark.sql.execution.datasources.v2.{LowLatencyClock, RealTimeBatchReaderWrap, RealTimeStreamScanExec, SupportsRealTimeBatchRead}
import org.apache.spark.sql.execution.datasources.v2.python._
import org.apache.spark.sql.execution.python.PythonDataSourceSuiteBase
import org.apache.spark.sql.execution.streaming.RealTimeTrigger
import org.apache.spark.sql.execution.streaming.checkpointing.{CommitLog, OffsetSeqLog}
import org.apache.spark.sql.execution.streaming.runtime.{AsyncProgressTrackingMicroBatchExecution, StreamingQueryWrapper}
import org.apache.spark.sql.execution.streaming.state.{FailureInjectionCheckpointFileManager, FailureInjectionFileSystem, RocksDBStateStoreProvider}
import org.apache.spark.sql.functions.broadcast
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.PartitionOffsetWithIndex
import org.apache.spark.sql.streaming.{OutputMode, StreamingQuery, StreamingQueryException, StreamingQueryListener, StreamingQueryProgress, Trigger}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util.{ManualClock, UninterruptibleThread}

private object PythonRealTimeSinkGate {
  @volatile var firstRow = new CountDownLatch(1)
  @volatile var release = new CountDownLatch(1)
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

  Seq(
    ("project-filter", false, true), ("project-filter", true, true),
    ("take", true, true), ("take-none", true, true), ("pruned", true, true),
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
        SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key -> "false") {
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
              case "take" => input.as[Int].mapPartitions(_.take(1)).toDF("id")
              case "take-none" => input.as[Int].mapPartitions(_.take(0)).toDF("id")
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
              case "take" => ids.filter(_ % 3 == 1).map(_.toString)
              case "pruned" | "take-none" | "empty-inner" => Vector.empty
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
                val unread = operation == "pruned" || operation == "take-none" ||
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

  for {
    async <- Seq(false, true)
    failureMode <- Seq("initialize", "poll", "records", "footer", "merge", "sink",
      "close", "close-body")
    if !async || Set("footer", "merge", "sink").contains(failureMode)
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

  test("the JVM engine clock grants each additional poll independently") {
    val source = registerSource(sourceScript
      .replace("import time", "import time\nimport pyarrow as pa")
      .replace("time.sleep(0.02)", "pass")
      .replace("return iter([(self.start + i,) for i in (1, 2, 3)]), self.start + 3",
        "return iter([pa.record_batch([pa.array([1, 2, 3], type=pa.int32())], names=['id'])]), 1"))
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
        val clock = new ManualClock(0L)
        val previous = LowLatencyClock.getClock
        try {
          LowLatencyClock.setClock(clock)
          val reader = new PythonRealTimePartitionReaderFactory(
            function, schema, 2, 1000000000L, function.envVars.asScala.toMap)
            .createReader(PythonRealTimeInputPartition(0, input))
            .asInstanceOf[SupportsRealTimeBatchRead]
          try {
            val rows = Vector.newBuilder[Int]
            assert(reader.readNext(2000L))
            rows += reader.get().getInt(0)
            clock.setTime(3000L)
            while (reader.readNext(2000L)) rows += reader.get().getInt(0)
            (rows.result(),
              reader.completedOffset.get.asInstanceOf[PythonStreamingSourcePartitionOffset].json)
          } finally reader.close()
        } finally LowLatencyClock.setClock(previous)
      }.collect().head
      assert(result._1 == Vector(1, 2, 3))
      assert(parse(result._2) == parse("""{"partition":0,"offset":1}"""))
    } finally driver.stop()
  }

  test("JVM grants admit additional polls beyond the Arrow batch size") {
    val pollResult = """values = [self.start + i for i in (1, 2, 3)]
      |        self.start += 3
      |        assert self.start <= 6, "An extra connector poll was admitted"
      |        if self.start == 3:
      |            return iter([(value,) for value in values]), self.start
      |        return iter([pa.record_batch([pa.array(values, type=pa.int32())],
      |            names=['id'])]), self.start""".stripMargin
    val source = registerSource(sourceScript
      .replace("import time", "import time\nimport pyarrow as pa")
      .replace("self.start = start", "self.start = start\n        time.monotonic = lambda: 0.0")
      .replace("time.sleep(0.02)", "pass")
      .replace("assert not self.polled, \"A second poll was admitted\"", "pass")
      .replace("return iter([(self.start + i,) for i in (1, 2, 3)]), self.start + 3", pollResult))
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
        val clock = new ManualClock(0L)
        val previous = LowLatencyClock.getClock
        try {
          LowLatencyClock.setClock(clock)
          val reader = new PythonRealTimePartitionReaderFactory(
            function, schema, 2, 1000000000L, function.envVars.asScala.toMap)
            .createReader(PythonRealTimeInputPartition(0, input))
            .asInstanceOf[SupportsRealTimeBatchRead]
          try {
            val rows = Vector.newBuilder[Int]
            while (reader.readNext(2000L)) {
              val row = reader.get().getInt(0)
              rows += row
              if (row == 4) clock.setTime(3000L)
            }
            (rows.result(),
              reader.completedOffset.get.asInstanceOf[PythonStreamingSourcePartitionOffset].json)
          } finally reader.close()
        } finally LowLatencyClock.setClock(previous)
      }.collect().head
      assert(result._1 == Vector(1, 2, 3, 4, 5, 6))
      assert(parse(result._2) == parse("""{"partition":0,"offset":6}"""))
    } finally driver.stop()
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

  for (realTime <- Seq(false, true)) {
    test(s"stopping a saturated async checkpoint producer is cancellation - realTime=$realTime") {
      val gatedScript = sourceScript.replace("import time", "import time\nimport os")
        .replace("return {\"0\": 0}", """with open(self.options["entered"], "w") as output:
          |            output.write("initial")
          |        while not os.path.exists(self.options["release"]):
          |            time.sleep(0.01)
          |        return {"0": 0}""".stripMargin)
        .replace("raise AssertionError(\"Use the real-time batch reader\")",
          """return iter([(i,) for i in (1, 2, 3)])
          |    def partitions(self, start, end):
          |        return [InputPartition(start["0"])]
          |    def latestOffset(self):
          |        return {"0": 3}""".stripMargin)
      registerSource(gatedScript)
      withSQLConf(
        SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
        SQLConf.PYTHON_SOURCE_REAL_TIME_MODE_MAX_BATCH_DELAY.key -> "0ms") {
        withTempDir { directory =>
          val entered = new File(directory, "entered")
          val release = new File(directory, "release")
          val writerEntered = new CountDownLatch(1)
          val writerRelease = new CountDownLatch(1)
          val terminated = new AtomicReference[StreamingQueryListener.QueryTerminatedEvent]()
          val listener = new StreamingQueryListener {
            override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent): Unit = {}
            override def onQueryProgress(
                event: StreamingQueryListener.QueryProgressEvent): Unit = {}
            override def onQueryTerminated(
                event: StreamingQueryListener.QueryTerminatedEvent): Unit = terminated.set(event)
          }
          spark.streams.addListener(listener)
          var query: StreamingQuery = null
          var stopper: Thread = null
          val stopError = new AtomicReference[Throwable]()
          val uncaught = new AtomicReference[Throwable]()
          try {
            query = spark.readStream.format(sourceName).option("end", "3")
              .option("idleAfter", "true")
              .option("entered", entered.getCanonicalPath)
              .option("release", release.getCanonicalPath)
              .load().writeStream.outputMode("update").option("mode", "atLeastOnce")
              .option("asyncProgressTrackingEnabled", "true")
              .option("asyncProgressTrackingCheckpointIntervalMs", "0")
              .option("checkpointLocation", new File(directory, "checkpoint").getCanonicalPath)
              .foreach(new ForeachWriter[Row] {
                override def open(partitionId: Long, epochId: Long): Boolean = true
                override def process(row: Row): Unit = {}
                override def close(errorOrNull: Throwable): Unit = {}
              }).trigger(if (realTime) RealTimeTrigger("1 second")
                else Trigger.ProcessingTime("10 milliseconds")).start()
            val execution = query.asInstanceOf[StreamingQueryWrapper].streamingQuery
              .asInstanceOf[AsyncProgressTrackingMicroBatchExecution]
            execution.queryExecutionThread.setUncaughtExceptionHandler(
              (_: Thread, error: Throwable) => uncaught.set(error))
            eventually(timeout(30.seconds)) { assert(entered.isFile) }
            eventually(timeout(10.seconds)) { assert(!execution.areWritesPendingOrInProgress()) }
            // The writer executor has no public test accessor; occupy its real bounded queue.
            val accessor = classOf[AsyncProgressTrackingMicroBatchExecution]
              .getDeclaredMethod("asyncWritesExecutorService")
            accessor.setAccessible(true)
            val executor = accessor.invoke(execution).asInstanceOf[ThreadPoolExecutor]
            executor.execute(() => {
              writerEntered.countDown()
              writerRelease.await()
            })
            assert(writerEntered.await(10, TimeUnit.SECONDS))
            val capacity = executor.getQueue.remainingCapacity()
            (0 until capacity).foreach(_ => executor.execute(() => ()))
            assert(executor.getQueue.remainingCapacity() == 0)
            assert(release.createNewFile())
            eventually(timeout(30.seconds)) {
              val stack = execution.queryExecutionThread.getStackTrace
              assert(stack.exists(_.getMethodName == "rejectedExecution"))
              assert(stack.exists(_.getMethodName == "put"))
              assert(executor.getQueue.remainingCapacity() == 0)
              assert(executor.getActiveCount == 1)
            }
            info(s"saturated realTime=$realTime capacity=$capacity stack=" +
              execution.queryExecutionThread.getStackTrace.mkString(";"))
            stopper = new Thread(() => {
              try query.stop() catch { case error: Throwable => stopError.set(error) }
            })
            stopper.start()
            eventually(timeout(10.seconds)) {
              assert(!execution.queryExecutionThread.getStackTrace
                .exists(_.getMethodName == "rejectedExecution"))
            }
            writerRelease.countDown()
            stopper.join(10000)
            assert(!stopper.isAlive)
            eventually(timeout(10.seconds)) { assert(terminated.get() != null) }
            info(s"stopped realTime=$realTime queryError=${query.exception} " +
              s"eventError=${terminated.get().errorClassOnException} uncaught=${uncaught.get()}")
            assert(stopError.get() == null)
            assert(uncaught.get() == null)
            assert(query.exception.isEmpty)
            assert(terminated.get().exception.isEmpty)
            assert(terminated.get().runId == query.runId)
            assert(!execution.queryExecutionThread.isAlive)
            assert(spark.streams.get(query.id) == null)
          } finally {
            release.createNewFile()
            writerRelease.countDown()
            if (stopper != null) stopper.join(10000)
            try {
              if (query != null) query.stop()
            } finally spark.streams.removeListener(listener)
          }
        }
      }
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
            override def onQueryProgress(event: StreamingQueryListener.QueryProgressEvent): Unit = {}
            override def onQueryTerminated(
                terminated: StreamingQueryListener.QueryTerminatedEvent): Unit = event.set(terminated)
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
            assert(event.get().exception.exists(_.contains("intentional live source commit failure")))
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

  // Fail the first checkpoint while a later driver call is active, before commits are eligible.
  (driverStopCases :+ (("response", "async-error"))).foreach { case (stage, stopMode) =>
    test(s"driver exchange completes or is interrupted - $stage $stopMode") {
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
                    PythonRealTimeSinkGate.release.await()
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
          val stopper = new Thread(() => {
            try query.stop() catch { case error: Throwable => stopError.set(error) }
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
            stopper.join(10000)
            assert(!stopper.isAlive)
            assert(stopError.get() == null)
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

  Seq("rows", "empty", "iterator-error").foreach { mode =>
    test(s"positive-grant zero-delay response uses normal transport - $mode") {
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
        assert(positions.head._1.isEmpty)
        assert(parse(positions.head._2) == parse("""{"partition":0,"offset":null}"""))
        assert(parse(runner.mergeOffsets(Array(positions.head._2))) == parse("""{"0":null}"""))
        runner.planRealTimePartitions("""{"0": 3}""")
        assert(parse(runner.mergeOffsets(Array.empty)) == parse("""{"0":3}"""))
      } finally runner.stop()
    }
  }
}
