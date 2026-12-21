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

package org.apache.spark.sql.streaming

import java.io.File
import java.sql.Timestamp

import org.apache.spark.SparkException
import org.apache.spark.sql.{AnalysisException, DataFrame, Dataset, SaveMode}
import org.apache.spark.sql.catalyst.streaming.InternalOutputModes.Append
import org.apache.spark.sql.execution.streaming.operators.stateful.{StatefulOperatorsUtils, StreamingDeduplicateWithinWatermarkExec}
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
import org.apache.spark.sql.functions.{expr, lit, struct, timestamp_seconds, when, window}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.util.StreamManualClock
import org.apache.spark.sql.types.{LongType, StringType, StructType}
import org.apache.spark.tags.SlowSQLTest
import org.apache.spark.util.Utils

object StreamingDeduplicationWithinWatermarkSuite {
  @volatile var failBeforeCommit = false
}

// A struct without a field named end, which transformWithState can set as the event time column.
case class EventTimeStructWithoutEnd(start: Timestamp, other: Timestamp)
case class EventTimeStructWithoutEndRow(id: String, w: EventTimeStructWithoutEnd)

// Emits w = (eventTime, eventTime + 10 seconds), or with a NULL second field if otherIsNull.
class EventTimeStructWithoutEndProcessor
  extends StatefulProcessor[String, (Timestamp, String, Boolean), EventTimeStructWithoutEndRow] {
  override def init(outputMode: OutputMode, timeMode: TimeMode): Unit = {}

  override def handleInputRows(
      key: String,
      inputRows: Iterator[(Timestamp, String, Boolean)],
      timerValues: TimerValues): Iterator[EventTimeStructWithoutEndRow] = {
    inputRows.map { case (eventTime, id, otherIsNull) =>
      val other = if (otherIsNull) null else new Timestamp(eventTime.getTime + 10000)
      EventTimeStructWithoutEndRow(id, EventTimeStructWithoutEnd(eventTime, other))
    }
  }
}

@SlowSQLTest
class StreamingDeduplicationWithinWatermarkSuite extends StateStoreMetricsTest
  with StreamingDeduplicationSuiteBase {

  import testImplicits._

  test("deduplicate in batch DataFrame") {
    def testAndVerify(df: Dataset[_]): Unit = {
      val exc = intercept[AnalysisException] {
        df.write.format("noop").mode(SaveMode.Append).save()
      }

      assert(exc.getMessage.contains("dropDuplicatesWithinWatermark is not supported"))
      assert(exc.getMessage.contains("batch DataFrames/DataSets"))
    }

    val result = spark.range(10).dropDuplicatesWithinWatermark()
    testAndVerify(result)

    val result2 = spark.range(10).withColumn("newcol", $"id")
      .dropDuplicatesWithinWatermark("newcol")
    testAndVerify(result2)
  }

  test("deduplicate without event time column should result in error") {
    def testAndVerify(df: Dataset[_]): Unit = {
      val exc = intercept[AnalysisException] {
        df.writeStream.format("noop").start()
      }

      assert(exc.getMessage.contains("dropDuplicatesWithinWatermark is not supported"))
      assert(exc.getMessage.contains("streaming DataFrames/DataSets without watermark"))
    }

    val inputData = MemoryStream[String]
    val result = inputData.toDS().dropDuplicatesWithinWatermark()
    testAndVerify(result)

    val result2 = inputData.toDS().withColumn("newcol", $"value")
      .dropDuplicatesWithinWatermark("newcol")
    testAndVerify(result2)

    val inputData2 = MemoryStream[(String, Int)]
    val otherSideForJoin = inputData2.toDF()
      .select($"_1" as "key", timestamp_seconds($"_2") as "time")
      .withWatermark("Time", "10 seconds")

    val result3 = inputData.toDS()
      .select($"value".as("key"))
      // there are two streams which one stream only defines the watermark. the stream which
      // contains dropDuplicatesWithinWatermark does not define the watermark, which is not
      // supported.
      .dropDuplicatesWithinWatermark()
      .join(otherSideForJoin, "key")
    testAndVerify(result3)
  }

  test("deduplicate with all columns with event time column in DataFrame") {
    val inputData = MemoryStream[Int]
    val result = inputData.toDS()
      .withColumn("eventTime", timestamp_seconds($"value"))
      .withWatermark("eventTime", "10 seconds")
      .dropDuplicatesWithinWatermark()
      .select($"eventTime".cast("long").as[Long])

    testStream(result, Append)(
      // Advance watermark to 5 secs, no-data-batch does not drop state rows
      AddData(inputData, (1 to 5).flatMap(_ => (10 to 15)): _*),
      CheckAnswer(10 to 15: _*),
      assertNumStateRows(total = 6, updated = 6),

      // Advance watermark to 7 secs, no-data-batch does not drop state rows
      AddData(inputData, (13 to 17): _*),
      // 13 to 15 are duplicated
      CheckNewAnswer(16, 17),
      assertNumStateRows(total = 8, updated = 2),

      AddData(inputData, 5), // Should not emit anything as data less than watermark
      CheckNewAnswer(),
      assertNumStateRows(total = 8, updated = 0, droppedByWatermark = 1),

      // Advance watermark to 25 secs, no-data-batch drops state rows having expired time <= 25
      AddData(inputData, 35),
      CheckNewAnswer(35),
      assertNumStateRows(total = 3, updated = 1),

      // Advance watermark to 45 seconds, no-data-batch drops state rows having expired time <= 45
      AddData(inputData, 55),
      CheckNewAnswer(55),
      assertNumStateRows(total = 1, updated = 1)
    )
  }

  test("deduplicate with subset of columns which event time column is not in subset") {
    val inputData = MemoryStream[(String, Int)]
    val result = inputData.toDS()
      .withColumn("eventTime", timestamp_seconds($"_2"))
      .withWatermark("eventTime", "2 seconds")
      .dropDuplicatesWithinWatermark("_1")
      .select($"_1", $"eventTime".cast("long").as[Long])

    testStream(result, Append)(
      // Advances watermark to 15
      AddData(inputData, "a" -> 17),
      CheckNewAnswer("a" -> 17),
      // expired time is set to 19
      assertNumStateRows(total = 1, updated = 1),

      // Watermark does not advance
      AddData(inputData, "a" -> 16),
      CheckNewAnswer(),
      assertNumStateRows(total = 1, updated = 0),

      // Watermark does not advance
      // Should not emit anything as data less than watermark
      AddData(inputData, "a" -> 13),
      CheckNewAnswer(),
      assertNumStateRows(total = 1, updated = 0, droppedByWatermark = 1),

      // Advances watermark to 20. no-data batch drops state row ("a" -> 19)
      AddData(inputData, "b" -> 22, "c" -> 21),
      CheckNewAnswer("b" -> 22, "c" -> 21),
      // expired time is set to 24 and 23
      assertNumStateRows(total = 2, updated = 2),

      // Watermark does not advance
      AddData(inputData, "a" -> 21),
      // "a" is identified as new event since previous batch dropped state row ("a" -> 19)
      CheckNewAnswer("a" -> 21),
      // expired time is set to 23
      assertNumStateRows(total = 3, updated = 1),

      // Advances watermark to 23. no-data batch drops state row ("a" -> 23), ("c" -> 23)
      AddData(inputData, "d" -> 25),
      CheckNewAnswer("d" -> 25),
      assertNumStateRows(total = 2, updated = 1)
    )
  }

  private def deduplicateWithinWatermark(input: MemoryStream[(String, Int)]): DataFrame = {
    input.toDS()
      .withColumn("eventTime", timestamp_seconds($"_2"))
      .withWatermark("eventTime", "10 seconds")
      .dropDuplicatesWithinWatermark("_1")
      .select($"_1", $"eventTime".cast("long").as[Long])
  }

  private def assertCleanupMetrics(
      removed: Long,
      incremental: Long,
      scanned: Option[Long] = None): AssertOnQuery = {
    AssertOnQuery(s"Check cleanup metrics: removed=$removed, incremental=$incremental") { q =>
      val operator = q.lastProgress.stateOperators.head
      assert(operator.numRowsRemoved === removed)
      assert(operator.customMetrics.get("numRowsIncrementallyRemoved").longValue() === incremental)
      val numScanned = operator.customMetrics.get("numRowsReadDuringEviction").longValue()
      assert(numScanned >= removed)
      scanned.foreach(expected => assert(numScanned === expected))
      true
    }
  }

  gridTest("micro-batch cleanup ignores the shared factor and protects within-window duplicates")(
      Seq(0L, 1L, 2L, 10L)) { factor =>
    withSQLConf(
      SQLConf.STREAMING_STATE_INCREMENTAL_CLEANUP_FACTOR.key -> factor.toString,
      SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      val inputData = MemoryStream[(String, Int)](1)
      val result = deduplicateWithinWatermark(inputData)

      testStream(result, Append)(
        AddData(inputData, "a" -> 15, "clock" -> 30),
        CheckNewAnswer("a" -> 15, "clock" -> 30),
        assertNumStateRows(total = 2, updated = 2),

        AddData(inputData, "advance" -> 40),
        CheckNewAnswer("advance" -> 40),
        assertNumStateRows(total = 3, updated = 1),

        // Late input is filtered at 20, but batch-end eviction can use 30. "a" expires at 25;
        // evicting it incrementally at 30 would let the non-late duplicate at 24 through.
        AddData(inputData, "probe" -> 40, "a" -> 24, "a" -> 20),
        CheckNewAnswer("probe" -> 40),
        assertNumStateRows(total = 3, updated = 1, droppedByWatermark = 1),
        assertCleanupMetrics(removed = 1, incremental = 0),
        Execute { q =>
          val operators = q.lastExecution.executedPlan.collect {
            case d: StreamingDeduplicateWithinWatermarkExec => d
          }
          assert(operators.nonEmpty && operators.forall(!_.isRealTimeMode))
          assert(q.sparkSessionForStream.conf.get(
            SQLConf.STREAMING_STATE_INCREMENTAL_CLEANUP_FACTOR.key) === factor.toString)
        }
      )
    }
  }

  gridTest("micro-batch cleanup retains batch-end eviction after checkpoint restart")(
      Seq(1L, 2L, 10L)) { factor =>
    withSQLConf(
      SQLConf.STREAMING_STATE_INCREMENTAL_CLEANUP_FACTOR.key -> factor.toString,
      SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      val inputData = MemoryStream[(String, Int)](1)
      val result = deduplicateWithinWatermark(inputData)

      testStream(result, Append)(
        AddData(inputData, "a" -> 1, "b" -> 10, "c" -> 21, "d" -> 30, "e" -> 42),
        CheckNewAnswer("a" -> 1, "b" -> 10, "c" -> 21, "d" -> 30, "e" -> 42),
        assertNumStateRows(total = 5, updated = 5),

        AddData(inputData, "g" -> 51),
        CheckNewAnswer("g" -> 51),
        assertNumStateRows(total = 3, updated = 1),
        assertCleanupMetrics(removed = 3, incremental = 0),
        StopStream,
        StartStream(),

        // The restored eviction watermark is 41. "d" (expiry 40) is removed at batch end,
        // regardless of the positive shared cleanup factor.
        AddData(inputData, "h" -> 51),
        CheckNewAnswer("h" -> 51),
        assertNumStateRows(total = 3, updated = 1),
        assertCleanupMetrics(removed = 1, incremental = 0),
        StopStream,
        StartStream(),

        // A removed key can be admitted again, but its next within-window duplicate is dropped.
        AddData(inputData, "a" -> 52, "a" -> 53),
        CheckNewAnswer("a" -> 52),
        assertNumStateRows(total = 4, updated = 1),
        assertCleanupMetrics(removed = 0, incremental = 0)
      )
    }
  }

  test("micro-batch cleanup uses the eviction watermark in a no-data batch") {
    withSQLConf(
      SQLConf.STREAMING_STATE_INCREMENTAL_CLEANUP_FACTOR.key -> "1",
      SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "true",
      SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      val inputData = MemoryStream[(String, Int)](1)
      val result = deduplicateWithinWatermark(inputData)
      val clock = new StreamManualClock

      testStream(result, Append)(
        AddData(inputData, "a" -> 10, "b" -> 15, "clock" -> 30),
        StartStream(Trigger.ProcessingTime("1 second"), clock),
        CheckNewAnswer("a" -> 10, "b" -> 15, "clock" -> 30),
        WaitUntilBatchProcessed(0),
        assertNumStateRows(total = 3, updated = 3),

        AddData(inputData, "advance" -> 40),
        AdvanceManualClock(1000L),
        WaitUntilBatchProcessed(1),
        CheckNewAnswer("advance" -> 40),
        assertNumStateRows(total = 3, updated = 1),
        assertCleanupMetrics(removed = 1, incremental = 0),

        // The empty batch has late watermark 20 and eviction watermark 30. "a" was already
        // removed at 20; "b" (expiry 25) is now removed using the newer eviction watermark.
        AdvanceManualClock(1000L),
        WaitUntilBatchProcessed(2),
        CheckNewAnswer(),
        Execute { q =>
          assert(q.lastProgress.batchId === 2)
          assert(q.lastProgress.numInputRows === 0)
        },
        assertNumStateRows(total = 2, updated = 0),
        assertCleanupMetrics(removed = 1, incremental = 0, scanned = Some(3L))
      )
    }
  }

  test("micro-batch cleanup ignores a positive factor with the legacy watermark propagator") {
    withSQLConf(
      SQLConf.STREAMING_STATE_INCREMENTAL_CLEANUP_FACTOR.key -> "1",
      SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false",
      SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      val inputData = MemoryStream[(String, Int)](1)
      val result = deduplicateWithinWatermark(inputData)

      testStream(result, Append)(
        AddData(inputData, "a" -> 10, "clock" -> 30),
        CheckNewAnswer("a" -> 10, "clock" -> 30),
        assertNumStateRows(total = 2, updated = 2),

        // Both watermark thresholds are 20 with the legacy propagator, so "a" can be evicted.
        AddData(inputData, "advance" -> 40),
        CheckNewAnswer("advance" -> 40),
        assertNumStateRows(total = 2, updated = 1),
        assertCleanupMetrics(removed = 1, incremental = 0),

        AddData(inputData, "a" -> 31, "a" -> 32),
        CheckNewAnswer("a" -> 31),
        assertNumStateRows(total = 3, updated = 1),
        assertCleanupMetrics(removed = 0, incremental = 0)
      )
    }
  }

  test("micro-batch cleanup with a positive shared factor rolls back an uncommitted batch") {
    withSQLConf(
      SQLConf.STREAMING_STATE_INCREMENTAL_CLEANUP_FACTOR.key -> "1",
      SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      val inputData = MemoryStream[(String, Int)](1)
      val result = deduplicateWithinWatermark(inputData).as[(String, Long)].map { row =>
        // Fail before batch-end eviction and commit to test replay with a positive shared factor.
        if (row._1 == "probe" && StreamingDeduplicationWithinWatermarkSuite.failBeforeCommit) {
          sys.error("injected failure before commit")
        }
        row
      }

      try {
        testStream(result, Append)(
          AddData(inputData, "expired" -> 1, "a" -> 15, "clock" -> 30),
          CheckNewAnswer("expired" -> 1, "a" -> 15, "clock" -> 30),
          assertNumStateRows(total = 3, updated = 3),
          AddData(inputData, "advance" -> 40),
          CheckNewAnswer("advance" -> 40),
          assertNumStateRows(total = 3, updated = 1),

          // "expired" was removed at batch end. "a" must survive until every non-late duplicate
          // in the replayed batch is processed, then be removed at the eviction watermark of 30.
          Execute { _ => StreamingDeduplicationWithinWatermarkSuite.failBeforeCommit = true },
          AddData(inputData, "probe" -> 40, "a" -> 24),
          ExpectFailure[SparkException] { error =>
            assert(error.getMessage.contains("injected failure before commit"))
          },
          Execute { _ => StreamingDeduplicationWithinWatermarkSuite.failBeforeCommit = false },
          StartStream(),
          CheckNewAnswer("probe" -> 40),
          assertNumStateRows(total = 3, updated = 1),
          assertCleanupMetrics(removed = 1, incremental = 0)
        )
      } finally {
        StreamingDeduplicationWithinWatermarkSuite.failBeforeCommit = false
      }
    }
  }

  gridTest("micro-batch cleanup expires entries at the eviction watermark boundary")(
      Seq(false, true)) { onlyLateInput =>
    withSQLConf(
      SQLConf.STREAMING_STATE_INCREMENTAL_CLEANUP_FACTOR.key -> "1",
      SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      val inputData = MemoryStream[(String, Int)](1)
      val result = deduplicateWithinWatermark(inputData)
      val lastInput = if (onlyLateInput) "a" -> 20 else "probe" -> 40
      val lastAnswer = if (onlyLateInput) CheckNewAnswer() else CheckNewAnswer("probe" -> 40)

      testStream(result, Append)(
        AddData(inputData, "a" -> 10, "clock" -> 30),
        CheckNewAnswer("a" -> 10, "clock" -> 30),
        assertNumStateRows(total = 2, updated = 2),
        AddData(inputData, "advance" -> 40),
        CheckNewAnswer("advance" -> 40),
        assertNumStateRows(total = 2, updated = 1),
        assertCleanupMetrics(removed = 1, incremental = 0),

        // "a" was removed at the eviction watermark of 20. The next batch must not count it
        // again, whether its input is all late or contains a new key.
        AddData(inputData, lastInput),
        lastAnswer,
        assertNumStateRows(
          total = if (onlyLateInput) 2 else 3,
          updated = if (onlyLateInput) 0 else 1,
          droppedByWatermark = if (onlyLateInput) 1 else 0),
        assertCleanupMetrics(
          removed = 0,
          incremental = 0,
          scanned = if (onlyLateInput) Some(2L) else None)
      )
    }
  }

  test("micro-batch cleanup keeps its policy when the shared factor changes across restarts") {
    val factorKey = SQLConf.STREAMING_STATE_INCREMENTAL_CLEANUP_FACTOR.key
    withSQLConf(
      factorKey -> "0",
      SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      val inputData = MemoryStream[(String, Int)](1)
      val result = deduplicateWithinWatermark(inputData)

      testStream(result, Append)(
        AddData(inputData, "a" -> 15, "clock" -> 30),
        CheckNewAnswer("a" -> 15, "clock" -> 30),
        assertNumStateRows(total = 2, updated = 2),
        AddData(inputData, "advance" -> 40),
        CheckNewAnswer("advance" -> 40),
        assertNumStateRows(total = 3, updated = 1),
        StopStream,

        // Setting a positive factor must not change this operator's micro-batch policy.
        // "a" (expiry 25) is removed at the eviction watermark of 30, at batch end.
        StartStream(additionalConfs = Map(factorKey -> "1")),
        AddData(inputData, "probe" -> 40),
        CheckNewAnswer("probe" -> 40),
        assertNumStateRows(total = 3, updated = 1),
        assertCleanupMetrics(removed = 1, incremental = 0),
        StopStream,

        // Returning the factor to 0 reads the same checkpoint without a state migration.
        StartStream(additionalConfs = Map(factorKey -> "0")),
        AddData(inputData, "tick" -> 50),
        CheckNewAnswer("tick" -> 50),
        assertNumStateRows(total = 4, updated = 1),
        assertCleanupMetrics(removed = 0, incremental = 0)
      )
    }
  }

  gridTest("micro-batch output outside the watermark delay does not depend on cleanup order")(
      Seq(false, true)) { duplicateFirst =>
    withSQLConf(
      SQLConf.STREAMING_STATE_INCREMENTAL_CLEANUP_FACTOR.key -> "1",
      SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      val inputData = MemoryStream[(String, Int)](1)
      val result = deduplicateWithinWatermark(inputData)
      val rows = if (duplicateFirst) {
        Seq("a" -> 28, "probe" -> 40)
      } else {
        Seq("probe" -> 40, "a" -> 28)
      }
      val expected = rows

      testStream(result, Append)(
        AddData(inputData, "a" -> 10, "clock" -> 35),
        CheckNewAnswer("a" -> 10, "clock" -> 35),
        assertNumStateRows(total = 2, updated = 2),
        AddData(inputData, "advance" -> 40),
        CheckNewAnswer("advance" -> 40),
        assertNumStateRows(total = 2, updated = 1),
        assertCleanupMetrics(removed = 1, incremental = 0),

        // The previous batch removed "a" at its eviction watermark of 25. Either input order
        // admits the new "a", even though the shared cleanup factor is positive.
        AddData(inputData, rows: _*),
        CheckNewAnswer(expected.head, expected.tail: _*),
        assertNumStateRows(total = 4, updated = 2),
        assertCleanupMetrics(removed = 0, incremental = 0),
        StopStream,
        StartStream(),

        // Reopening preserves the replacement entry in either input order.
        AddData(inputData, "a" -> 31, "a" -> 32),
        CheckNewAnswer(),
        assertNumStateRows(total = 4, updated = 0),
        assertCleanupMetrics(removed = 0, incremental = 0)
      )
    }
  }

  test("SPARK-39650: duplicate with specific keys should allow input to change schema") {
    withTempDir { checkpoint =>
      val dedupeInputData = MemoryStream[(String, Int)]
      val dedupe = dedupeInputData.toDS()
        .withColumn("eventTime", timestamp_seconds($"_2"))
        .withWatermark("eventTime", "10 second")
        .dropDuplicatesWithinWatermark("_1")
        .select($"_1", $"eventTime".cast("long").as[Long])

      testStream(dedupe, Append)(
        StartStream(checkpointLocation = checkpoint.getCanonicalPath),

        AddData(dedupeInputData, "a" -> 1),
        CheckNewAnswer("a" -> 1),

        AddData(dedupeInputData, "a" -> 2, "b" -> 3),
        CheckNewAnswer("b" -> 3)
      )

      val dedupeInputData2 = MemoryStream[(String, Int, String)]
      val dedupe2 = dedupeInputData2.toDS()
        .withColumn("eventTime", timestamp_seconds($"_2"))
        .withWatermark("eventTime", "10 second")
        .dropDuplicatesWithinWatermark(Seq("_1"))
        .select($"_1", $"eventTime".cast("long").as[Long], $"_3")

      // initialize new memory stream with previously executed batches
      dedupeInputData2.addData(("a", 1, "dummy"))
      dedupeInputData2.addData(Seq(("a", 2, "dummy"), ("b", 3, "dummy")))

      testStream(dedupe2, Append)(
        StartStream(checkpointLocation = checkpoint.getCanonicalPath),

        AddData(dedupeInputData2, ("a", 5, "a"), ("b", 2, "b"), ("c", 9, "c")),
        CheckNewAnswer(("c", 9, "c"))
      )
    }
  }

  gridTest("SPARK-46676: canonicalization of StreamingDeduplicateWithinWatermarkExec should work")(
      Seq(0L, 1L)) { factor =>
    withSQLConf(SQLConf.STREAMING_STATE_INCREMENTAL_CLEANUP_FACTOR.key -> factor.toString) {
      withTempDir { checkpoint =>
        val dedupeInputData = MemoryStream[(String, Int)]
        val dedupe = dedupeInputData.toDS()
          .withColumn("eventTime", timestamp_seconds($"_2"))
          .withWatermark("eventTime", "10 second")
          .dropDuplicatesWithinWatermark("_1")
          .select($"_1", $"eventTime".cast("long").as[Long])

        testStream(dedupe, Append)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(dedupeInputData, "a" -> 1),
          CheckNewAnswer("a" -> 1),
          Execute { q =>
            // This threw out error before SPARK-46676.
            q.lastExecution.executedPlan.canonicalized
          }
        )
      }
    }
  }

  test("SPARK-50492: drop event time column after dropDuplicatesWithinWatermark") {
    val inputData = MemoryStream[(Int, Int)]
    val result = inputData.toDS()
      .withColumn("first", timestamp_seconds($"_1"))
      .withWatermark("first", "10 seconds")
      .dropDuplicatesWithinWatermark("_2")
      .select("_2")

    testStream(result, Append)(
      AddData(inputData, (1, 2)),
      CheckAnswer(2)
    )
  }

  test("SPARK-62479: a watermark on a window column keeps a key until the window end + delay") {
    withSQLConf(SQLConf.STREAMING_WATERMARK_READ_WINDOW_END.key -> "true") {
      val inputData = MemoryStream[(String, Int)]
      val result = inputData.toDS()
        .select($"_1".as("id"), window(timestamp_seconds($"_2"), "10 seconds").as("w"))
        .withWatermark("w", "10 seconds")
        .dropDuplicatesWithinWatermark("id")
        .select($"id", $"w.end".cast("long").as[Long])

      // Real event times, far later than the time a struct reads as when taken for a timestamp.
      val t = 1700000000
      testStream(result, Append)(
        // Window [t, t + 10) ends at t + 10, so "a" expires at t + 20.
        AddData(inputData, "a" -> (t + 1)),
        CheckNewAnswer(("a", t + 10L)),
        // The watermark moves to t + 20 - 10 seconds, before "a" expires.
        AddData(inputData, "b" -> (t + 15)),
        CheckNewAnswer(("b", t + 20L)),
        // A duplicate of "a" within the delay is still dropped.
        AddData(inputData, "a" -> (t + 12)),
        CheckNewAnswer(),
        // The watermark moves to t + 30 - 10 seconds, when "a" expires, so "a" is new again.
        AddData(inputData, "c" -> (t + 25)),
        CheckNewAnswer(("c", t + 30L)),
        AddData(inputData, "a" -> (t + 21)),
        CheckNewAnswer(("a", t + 30L)))
    }
  }

  test("SPARK-62947: dropDuplicatesWithinWatermark keeps the readWindowEnd of its checkpoint") {
    val key = SQLConf.STREAMING_WATERMARK_READ_WINDOW_END.key
    def query(input: MemoryStream[(String, Int)]): Dataset[(String, Long)] = input.toDS()
      .select($"_1".as("id"), window(timestamp_seconds($"_2"), "10 seconds").as("w"))
      .withWatermark("w", "10 seconds")
      .dropDuplicatesWithinWatermark("id")
      .select($"id".as[String], $"w.end".cast("long").as[Long])
    val t = 1700000000

    withTempDir { dir =>
      val input = MemoryStream[(String, Int)]
      // Run with the old read: the key gets an expiry near 1970.
      testStream(query(input), Append)(
        StartStream(checkpointLocation = dir.getCanonicalPath,
          additionalConfs = Map(key -> "false")),
        AddData(input, "a" -> (t + 1)),
        CheckNewAnswer(("a", t + 10L)),
        StopStream)
      // The offset log records false, so the watermark stays near 1970 after the restart: the
      // key kept before the restart does not expire, and its duplicates are dropped.
      testStream(query(input), Append)(
        StartStream(checkpointLocation = dir.getCanonicalPath,
          additionalConfs = Map(key -> "true")),
        AddData(input, "a" -> (t + 3)),
        CheckNewAnswer(),
        AddData(input, "a" -> (t + 4)),
        CheckNewAnswer(),
        AddData(input, "a" -> (t + 5)),
        CheckNewAnswer())
    }

    withTempDir { dir =>
      val input = MemoryStream[(String, Int)]
      testStream(query(input), Append)(
        StartStream(checkpointLocation = dir.getCanonicalPath,
          additionalConfs = Map(key -> "true")),
        AddData(input, "a" -> (t + 1)),
        CheckNewAnswer(("a", t + 10L)),
        // The watermark moves to t + 20 - 10 seconds.
        AddData(input, "b" -> (t + 15)),
        CheckNewAnswer(("b", t + 20L)),
        StopStream)
      // The offset log records true, so a key stored after the restart still expires at the
      // end of its window plus the delay, and its duplicates are dropped.
      testStream(query(input), Append)(
        StartStream(checkpointLocation = dir.getCanonicalPath,
          additionalConfs = Map(key -> "false")),
        AddData(input, "c" -> (t + 16)),
        CheckNewAnswer(("c", t + 20L)),
        AddData(input, "c" -> (t + 17)),
        CheckNewAnswer(),
        AddData(input, "c" -> (t + 18)),
        CheckNewAnswer())
    }
  }

  // Spark 4.3.0 wrote this checkpoint with default configs and 1 shuffle partition, in two
  // micro-batches: a at t + 1 and b at t + 2, then c at t + 25 and a at t + 3, where
  // t = 1700000000. It stored expiries near 1970, and its watermark stayed near 1970. Its offset
  // log has no readWindowEnd, so the restart reads false and gives the 4.3.0 answer: the
  // duplicates of c are dropped. Reading the window end instead would move the watermark to
  // t + 30 and remove c, whose expiry is near 1970, so a duplicate of c would come out although
  // the end of its window plus the delay keeps c until t + 40.
  test("SPARK-62947: dropDuplicatesWithinWatermark on a window column restarts from a " +
      "Spark 4.3.0 checkpoint as Spark 4.3.0 does") {
    val t = 1700000000
    withTempDir { checkpoint =>
      val resource = getClass.getResource(
        "/structured-streaming/checkpoint-version-4.3.0-window-watermark-dedup/").toURI
      Utils.copyDirectory(new File(resource), checkpoint)
      val input = MemoryStream[(String, Int)]
      input.addData("a" -> (t + 1), "b" -> (t + 2))
      input.addData("c" -> (t + 25), "a" -> (t + 3))
      val result = input.toDS()
        .select($"_1".as("id"), window(timestamp_seconds($"_2"), "10 seconds").as("w"))
        .withWatermark("w", "10 seconds")
        .dropDuplicatesWithinWatermark("id")
        .select($"id".as[String], $"w.end".cast("long").as[Long])
      testStream(result, Append)(
        StartStream(checkpointLocation = checkpoint.getCanonicalPath),
        AddData(input, "x" -> (t + 35), "c" -> (t + 26)),
        CheckNewAnswer(("x", t + 40L)),
        AddData(input, "c" -> (t + 33)),
        CheckNewAnswer(),
        AddData(input, "c" -> (t + 36), "y" -> (t + 62)),
        CheckNewAnswer(("y", t + 70L)),
        AddData(input, "z" -> (t + 63)),
        CheckNewAnswer(("z", t + 70L)),
        Execute { q =>
          val metadata = q.offsetLog.getLatest().get._2.metadataOpt.get
          assert(metadata.conf.get(SQLConf.STREAMING_WATERMARK_READ_WINDOW_END.key)
            .contains("false"))
        })
    }
  }

  test("SPARK-62479: dropDuplicatesWithinWatermark keeps a key whose window end is NULL") {
    withSQLConf(SQLConf.STREAMING_WATERMARK_READ_WINDOW_END.key -> "true") {
      val input = MemoryStream[(String, Int, Boolean)]
      val start = timestamp_seconds($"_2")
      val windowCol = struct(start.as("start"),
        when($"_3", lit(null).cast("timestamp"))
          .otherwise(start + expr("INTERVAL 10 SECONDS")).as("end"))
      val result = input.toDF()
        .select($"_1".as("id"), windowCol.as("w"))
        .withWatermark("w", "10 seconds")
        .dropDuplicatesWithinWatermark("id")
        .select($"id".as[String], $"w.end".cast("long").as[Option[Long]])
      val t = 1700000000
      testStream(result, Append)(
        AddData(input, ("a", t + 100, false)),
        CheckNewAnswer(("a", Option(t + 110L))),
        // The watermark is t + 100. No watermark passes a NULL end, so the key of "n" never
        // expires, and its duplicates are dropped.
        AddData(input, ("n", t + 100, true)),
        CheckNewAnswer(("n", Option.empty[Long])),
        AddData(input, ("n", t + 101, true)),
        CheckNewAnswer(),
        // The watermark moves to t + 1000.
        AddData(input, ("b", t + 1000, false)),
        CheckNewAnswer(("b", Option(t + 1010L))),
        AddData(input, ("n", t + 1001, true)),
        CheckNewAnswer())
    }
  }

  test("SPARK-63077: dropDuplicatesWithinWatermark in foreachBatch that runs a batch in a job of " +
      "another session keeps a key whose window end is NULL") {
    val key = SQLConf.STREAMING_WATERMARK_READ_WINDOW_END.key
    val input = MemoryStream[(String, Int, Boolean)]
    val start = timestamp_seconds($"_2")
    val windowCol = struct(start.as("start"),
      when($"_3", lit(null).cast("timestamp"))
        .otherwise(start + expr("INTERVAL 10 SECONDS")).as("end"))
    val result = input.toDF()
      .select($"_1".as("id"), windowCol.as("w"))
      .withWatermark("w", "10 seconds")
      .dropDuplicatesWithinWatermark("id")
      .select($"id")
    val output = new java.util.concurrent.ConcurrentLinkedQueue[String]()
    val t = 1700000000
    withTempDir { checkpoint =>
      // A new query records true in its checkpoint.
      val query = withSQLConf(key -> "true") {
        result.writeStream
          .option("checkpointLocation", checkpoint.getCanonicalPath)
          .foreachBatch { (batch: DataFrame, _: Long) =>
            // The tasks of the batch run in a job of `spark`, which has the other value.
            spark.createDataFrame(batch.rdd, batch.schema).collect().foreach { row =>
              output.add(row.getString(0))
            }
          }
          .start()
      }
      try {
        withSQLConf(key -> "false") {
          Seq(("a", t + 100, false), ("n", t + 100, true), ("n", t + 101, true),
              ("b", t + 1000, false), ("n", t + 1001, true)).foreach { row =>
            input.addData(row)
            query.processAllAvailable()
          }
        }
      } finally {
        query.stop()
      }
    }
    // No watermark passes a NULL end, so the key of "n" never expires, and its duplicates are
    // dropped.
    assert(output.toArray.toSeq === Seq("a", "n", "b"))
  }

  test("SPARK-62479: dropDuplicatesWithinWatermark reads a NULL window as time 0") {
    withSQLConf(SQLConf.STREAMING_WATERMARK_READ_WINDOW_END.key -> "true") {
      val input = MemoryStream[(String, Int, Boolean)]
      val start = timestamp_seconds($"_2")
      val windowCol = when($"_3", lit(null)).otherwise(
        struct(start.as("start"), (start + expr("INTERVAL 10 SECONDS")).as("end")))
      val result = input.toDF()
        .select($"_1".as("id"), windowCol.as("w"))
        .withWatermark("w", "10 seconds")
        .dropDuplicatesWithinWatermark("id")
        .select($"id".as[String])
      val t = 1700000000
      testStream(result, Append)(
        AddData(input, ("a", t + 100, false)),
        CheckNewAnswer("a"),
        // As for a NULL timestamp, the key of a NULL window expires once the watermark passes the
        // delay, which the watermark t + 100 already has, so each later duplicate comes out.
        AddData(input, ("n", t + 100, true)),
        CheckNewAnswer("n"),
        AddData(input, ("n", t + 101, true)),
        CheckNewAnswer("n"))
    }
  }

  // transformWithState can set a struct without a TIMESTAMP field named end as the event time
  // column. Then the second field is read, and a NULL one reads as time 0, as a NULL timestamp
  // does: the key expires once the watermark passes the delay, as it did before a NULL end of a
  // window was kept. The test sets the RocksDB state store, as transformWithState needs it.
  test("SPARK-62479: dropDuplicatesWithinWatermark reads a NULL second field of a struct " +
      "without an end as time 0") {
    withSQLConf(
        SQLConf.STREAMING_WATERMARK_READ_WINDOW_END.key -> "true",
        SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider].getName) {
      val input = MemoryStream[(Timestamp, String, Boolean)]
      val result = input.toDF()
        .select($"_1".as("eventTime"), $"_2".as("id"), $"_3".as("otherIsNull"))
        .withWatermark("eventTime", "10 seconds")
        .as[(Timestamp, String, Boolean)]
        .groupByKey(_._2)
        .transformWithState[EventTimeStructWithoutEndRow](
          new EventTimeStructWithoutEndProcessor, "w", OutputMode.Append())
        .dropDuplicatesWithinWatermark("id")
        .select($"id".as[String])
      def at(seconds: Long): Timestamp = new Timestamp(seconds * 1000)
      val t = 1700000000L
      testStream(result, Append)(
        AddData(input, (at(t + 100), "a", false)),
        CheckNewAnswer("a"),
        // The watermark is t + 90, past the delay of 10 seconds, so the key of a NULL second
        // field is removed at the end of the micro-batch that stores it, and each later
        // duplicate comes out.
        AddData(input, (at(t + 100), "n", true)),
        CheckNewAnswer("n"),
        AddData(input, (at(t + 101), "n", true)),
        CheckNewAnswer("n"),
        AddData(input, (at(t + 102), "n", true)),
        CheckNewAnswer("n"))
    }
  }

  test("SPARK-62479: the expiry of a key on a window column follows readWindowEnd") {
    // The window is derived from a watermarked timestamp, so the watermark follows real time
    // whatever readWindowEnd is, and only the expiry of the key depends on it.
    val t = 1700000000
    Seq(true, false).foreach { readWindowEnd =>
      withSQLConf(SQLConf.STREAMING_WATERMARK_READ_WINDOW_END.key -> readWindowEnd.toString) {
        val input = MemoryStream[(String, Int)]
        val result = input.toDS()
          .select($"_1".as("id"), timestamp_seconds($"_2").as("ts"))
          .withWatermark("ts", "10 seconds")
          .select($"id", window($"ts", "10 seconds").as("w"))
          .dropDuplicatesWithinWatermark("id")
          .select($"id", $"w.end".cast("long").as[Long])
        testStream(result, Append)(
          AddData(input, "a" -> (t + 1)),
          CheckNewAnswer(("a", t + 10L)),
          // The watermark moves to t + 15 - 10 seconds.
          AddData(input, "b" -> (t + 15)),
          CheckNewAnswer(("b", t + 20L)),
          AddData(input, "a" -> (t + 12)),
          // With the window end, "a" expires at t + 20 and its duplicate is dropped. Without it,
          // its expiry is near 1970, so it was evicted and the duplicate is emitted.
          if (readWindowEnd) CheckNewAnswer() else CheckNewAnswer(("a", t + 20L)))
      }
    }
  }

  test("Partition key extraction - DedupeWithinWatermark") {
    val df = (input: Dataset[(String, Int)]) => {
      input.withColumn("eventTime", timestamp_seconds($"_2"))
        .withWatermark("eventTime", "10 seconds")
        .dropDuplicatesWithinWatermark("_1")
        .select($"_1", $"eventTime".cast("long").as[Long])
    }

    testPartitionKeyExtraction(
      StatefulOperatorsUtils.DEDUPLICATE_WITHIN_WATERMARK_EXEC_OP_NAME,
      inputData = Seq(("a", 17), ("b", 22), ("c", 21)),
      dedupeDF = df,
      // The key schema for dedup within watermark is just the _1 column (String)
      keySchema = new StructType().add("_1", StringType),
      // Value schema includes the expiration time
      valueSchema = new StructType().add("expiresAtMicros", LongType),
      sqlConf = spark.sessionState.conf
    )
  }
}

@SlowSQLTest
class RocksDBStateStoreStreamingDeduplicationWithinWatermarkSuite
  extends StreamingDeduplicationWithinWatermarkSuite with RocksDBStateStoreTest
