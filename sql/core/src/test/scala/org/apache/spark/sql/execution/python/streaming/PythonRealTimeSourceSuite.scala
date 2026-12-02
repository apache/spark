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

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.json4s.jackson.JsonMethods.parse

import org.apache.spark.sql.{ForeachWriter, Row}
import org.apache.spark.sql.IntegratedUDFTestUtils.{createUserDefinedPythonDataSource, shouldTestPandasUDFs}
import org.apache.spark.sql.connector.read.streaming.{AcceptsLatestSeenOffset, ReadLimit, SupportsAdmissionControl, SupportsRealTimeMode}
import org.apache.spark.sql.execution.datasources.v2.{LowLatencyClock, SupportsRealTimeBatchRead}
import org.apache.spark.sql.execution.datasources.v2.python._
import org.apache.spark.sql.execution.python.PythonDataSourceSuiteBase
import org.apache.spark.sql.execution.streaming.RealTimeTrigger
import org.apache.spark.sql.execution.streaming.checkpointing.CheckpointFileManager.CancellableFSDataOutputStream
import org.apache.spark.sql.execution.streaming.checkpointing.CommitLog
import org.apache.spark.sql.execution.streaming.runtime.{AsyncProgressTrackingMicroBatchExecution, StreamingQueryWrapper}
import org.apache.spark.sql.execution.streaming.state.{FailureInjectionCheckpointFileManager, FailureInjectionFileSystem}
import org.apache.spark.sql.functions.broadcast
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.{StreamingQuery, StreamingQueryException, StreamingQueryListener, StreamingQueryProgress}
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
    |        return [(InputPartition(start["0"]), start["0"])]
    |    def open(self, partition, start):
    |        assert partition.value == start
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
        SQLConf.PYTHON_SOURCE_MAX_BATCH_DELAY.key -> "10ms",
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
              withSQLConf(SQLConf.PYTHON_SOURCE_MAX_BATCH_DELAY.key -> delay) {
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

  Seq(false, true).foreach { genericCheck =>
    test(s"opaque iterator callback is rejected before poll - genericCheck=$genericCheck") {
      registerSource()
      withSQLConf(
        SQLConf.STREAMING_REAL_TIME_MODE_ALLOWLIST_CHECK.key -> genericCheck.toString,
        SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms") {
        withTempDir { directory =>
          val pollPath = new File(directory, "polls")
          val query = spark.readStream.format(sourceName)
            .option("pollPath", pollPath.getCanonicalPath).load()
            .as[Int].mapPartitions(_.take(1)).writeStream.outputMode("update")
            .option("checkpointLocation", new File(directory, "checkpoint").getCanonicalPath)
            .option("mode", "atLeastOnce")
            .foreach(new ForeachWriter[Int] {
              override def open(partitionId: Long, epochId: Long): Boolean = true
              override def process(row: Int): Unit = {}
              override def close(errorOrNull: Throwable): Unit = {}
            }).trigger(RealTimeTrigger("1 second")).start()
          try {
            val failure = intercept[StreamingQueryException] { query.awaitTermination(60000) }
            assert(failure.getMessage.contains("cannot guarantee consuming"))
            assert(!pollPath.exists())
          } finally {
            query.stop()
          }
        }
      }
    }
  }

  test("union reports source partition ordinals independently of task partition ids") {
    registerSource()
    withSQLConf(
      SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
      SQLConf.PYTHON_SOURCE_MAX_BATCH_DELAY.key -> "0") {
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
            function, schema, if (streamed) 4 else 2, 1000000000L,
            function.envVars.asScala.toMap)
            .createReader(PythonRealTimeInputPartition(0, input._1, input._2))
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
              reader.completedOffset.asInstanceOf[PythonStreamingSourcePartitionOffset].json,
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
            .createReader(PythonRealTimeInputPartition(0, input._1, input._2))
            .asInstanceOf[SupportsRealTimeBatchRead]
          def position: String = reader.completedOffset
            .asInstanceOf[PythonStreamingSourcePartitionOffset].json
          val start = position
          try {
            val deadline = LowLatencyClock.getTimeMillis() + 10000L
            if (mode == "native-empty" || mode == "native-empty-offset") {
              if (mode == "native-empty-offset") {
                assert(Try(reader.readNext(deadline)).failed.get.getMessage.contains("JSON"))
                assert(position == start)
              } else {
                assert(!reader.readNext(deadline))
                assert(position == """{"partition":0,"offset":3}""")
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
                    assert(position == """{"partition":0,"offset":3}""")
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

  Seq(false, true).foreach { skipInput =>
    test(s"zero admission is explicit or rejected before poll - emptyJoin=$skipInput") {
      registerSource()
      withSQLConf(
        SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
        SQLConf.STREAMING_REAL_TIME_MODE_ALLOWLIST_CHECK.key -> "false") {
        withTempDir { directory =>
          val checkpoint = new File(directory, "checkpoint").getCanonicalPath
          val pollPath = new File(directory, "polls")
          val input = spark.readStream.format(sourceName).option("end", if (skipInput) 3 else 0)
            .option("pollPath", pollPath.getCanonicalPath).load()
          val frame = if (skipInput) {
            input.join(broadcast(spark.range(0).selectExpr("CAST(id AS INT) AS id")), "id")
          } else input
          val query = frame.writeStream.outputMode("update")
            .option("checkpointLocation", checkpoint).option("mode", "atLeastOnce")
            .foreach(new ForeachWriter[Row] {
              override def open(partitionId: Long, epochId: Long): Boolean = true
              override def process(row: Row): Unit =
                throw new IllegalStateException("unexpected row")
              override def close(errorOrNull: Throwable): Unit = {}
            }).trigger(RealTimeTrigger("1 second")).start()
          try {
            if (skipInput) {
              val failure = intercept[StreamingQueryException] { query.awaitTermination(60000) }
              assert(failure.getMessage.contains("cannot guarantee consuming"))
            } else {
              val commits = new CommitLog(spark, new File(checkpoint, "commits").getCanonicalPath)
              eventually(timeout(30.seconds)) {
                assert(query.exception.isEmpty, query.exception.toString)
                assert(commits.getLatest().nonEmpty)
                assert(parse(query.lastProgress.sources.head.endOffset) == parse("""{"0":0}"""))
              }
            }
            assert(!pollPath.exists())
          } finally query.stop()
        }
      }
    }
  }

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
        SQLConf.PYTHON_SOURCE_MAX_BATCH_DELAY.key -> "0ms",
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
                assert(execution.queryExecutionThread.getStackTrace.exists {
                  _.getMethodName == "stopAsyncProgressTracking"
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
        |    def pause(self, stream=None, prefix=b"", suffix=b"", preliminary=False):
        |        if stream is not None:
        |            stream.write(prefix)
        |            stream.flush()
        |        path = self.options["prepath"] if preliminary else self.options["gatepath"]
        |        release = self.options["prerelease" if preliminary else "releasepath"]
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
             |        if start["0"] >= 6 and self.options.get("gated", "true") == "true":
             |            if "$stage" == "response":
             |                self.pause()
             |            elif "$stage" == "ack":
             |                self.pause(preliminary=True)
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
        SQLConf.PYTHON_SOURCE_MAX_BATCH_DELAY.key -> "0ms",
        SQLConf.STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION.key -> "1000ms",
        SQLConf.STREAMING_CHECKPOINT_FILE_MANAGER_CLASS.parent.key ->
          classOf[FailureInjectionCheckpointFileManager].getName,
        SQLConf.STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT.key -> "true") {
        withTempDir { directory =>
          val entered = new File(directory, "entered")
          val release = new File(directory, "release")
          val preliminary = new File(directory, "preliminary")
          val preRelease = new File(directory, "pre-release")
          val callbackPath = new File(directory, "callbacks")
          val checkpoint = new File(directory, "checkpoint")
          val injection = FailureInjectionFileSystem.registerTempPath(checkpoint.getPath)
          val semaphore = FailureInjectionFileSystem.createAtomicDelaySemaphore
          injection.delayCreateAtomicRegex = Seq(".*/offsets/1")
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
            .option("prePath", preliminary.getCanonicalPath)
            .option("preRelease", preRelease.getCanonicalPath)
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
            val firstWait = if (stage == "ack") preliminary else entered
            eventually(timeout(30.seconds)) { assert(firstWait.length() > 0) }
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
            if (stage == "ack") preRelease.createNewFile()
            if (!forceStop || stage == "ack") {
              if (stage != "ack") release.createNewFile()
              eventually(timeout(30.seconds)) {
                assert(execution.queryExecutionThread.getStackTrace.exists {
                  _.getMethodName == "stopAsyncProgressTracking"
                })
              }
              injection.delayCreateAtomicRegex = Seq.empty
              semaphore.release()
              if (stage == "ack") {
                eventually(timeout(30.seconds)) {
                  assert(entered.length() > 0)
                  val frames = execution.queryExecutionThread.getStackTrace.map(_.getMethodName)
                  assert(frames.contains("commit") && frames.contains("readInt"))
                }
                if (!forceStop) release.createNewFile()
              }
            }
            if (stopMode == "grace" && stage != "ack") {
              val input = scala.io.Source.fromFile(firstWait)
              val pid = try input.mkString.toLong finally input.close()
              eventually(timeout(20.seconds)) {
                assert(!ProcessHandle.of(pid).isPresent || !ProcessHandle.of(pid).get().isAlive)
              }
              assert(System.nanoTime() - stopStartedNs.get() >= 10.seconds.toNanos)
              injection.delayCreateAtomicRegex = Seq.empty
              semaphore.release()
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
            preRelease.createNewFile()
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
          assert(pairs.length == 1 && pairs.head._2 == "0")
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

  test("planned starts and completed None remain distinct through worker transport") {
    val source = registerSource(sourceScript.replace(
      "return iter([(self.start + i,) for i in (1, 2, 3)]), self.start + 3",
      "return iter([]), None"))
    withSQLConf(SQLConf.PYTHON_SOURCE_MAX_BATCH_DELAY.key -> "500us") {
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
        assert(pairs.length == 1 && pairs.head._2 == "2")
        val function = source.createPythonFunction(
          ds.getOrCreateDataSourceInPython(sourceName, options, Some(schema)).dataSource)
        val positions = spark.sparkContext.parallelize(pairs.toSeq, 1).map { pair =>
          val reader = new PythonRealTimePartitionReaderFactory(
            function, schema, 1, 500000L, function.envVars.asScala.toMap)
            .createReader(PythonRealTimeInputPartition(0, pair._1, pair._2))
            .asInstanceOf[SupportsRealTimeBatchRead]
          try {
            val start = reader.completedOffset
              .asInstanceOf[PythonStreamingSourcePartitionOffset].json
            assert(!reader.readNext(LowLatencyClock.getTimeMillis() + 1000L))
            val end = reader.completedOffset.asInstanceOf[PythonStreamingSourcePartitionOffset].json
            (start, end)
          } finally reader.close()
        }.collect()
        assert(positions.head == ("""{"partition":0,"offset":2}""",
          """{"partition":0,"offset":null}"""))
        assert(runner.mergeOffsets(Array(positions.head._2,
          """{"partition":1,"offset":17}""")) == """{"0": null, "1": 17}""")
        runner.planRealTimePartitions("""{"0": 3}""")
        assert(runner.mergeOffsets(Array.empty) == """{"0": 3}""")
      } finally runner.stop()
    }
  }
}
