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
import java.util.UUID

import org.apache.hadoop.conf.Configuration

import org.apache.spark.SparkUnsupportedOperationException
import org.apache.spark.sql.{DataFrame, Dataset, Row}
import org.apache.spark.sql.catalyst.expressions.{GenericInternalRow, UnsafeProjection}
import org.apache.spark.sql.catalyst.streaming.InternalOutputModes._
import org.apache.spark.sql.execution.streaming.operators.stateful.StatefulOperatorsUtils
import org.apache.spark.sql.execution.streaming.operators.stateful.StatePartitionKeyExtractorFactory
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.execution.streaming.state._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{StringType, StructType}
import org.apache.spark.tags.SlowSQLTest
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.Utils

@SlowSQLTest
class StreamingDeduplicationSuite extends StateStoreMetricsTest
  with StreamingDeduplicationSuiteBase {

  import testImplicits._

  test("deduplicate with all columns") {
    val inputData = MemoryStream[String]
    val result = inputData.toDS().dropDuplicates()

    testStream(result, Append)(
      AddData(inputData, "a"),
      CheckLastBatch("a"),
      assertNumStateRows(total = 1, updated = 1),
      AddData(inputData, "a"),
      CheckLastBatch(),
      assertNumStateRows(total = 1, updated = 0),
      AddData(inputData, "b"),
      CheckLastBatch("b"),
      assertNumStateRows(total = 2, updated = 1)
    )
  }

  test("UUID checkpoint recovery for deduplication without a watermark") {
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.STREAMING_STATE_STORE_ENCODING_FORMAT.key -> "unsaferow",
        SQLConf.STATE_SCHEMA_CHECK_ENABLED.key -> "true") {
      val input = MemoryStream[String]
      val result = input.toDF().select($"value".cast("uuid").as("id")).dropDuplicates("id")
      val a = new UUID(Long.MinValue, 1L)
      val b = new UUID(Long.MinValue, 2L)

      withTempDir { dir =>
        val start = StartStream(checkpointLocation = dir.getAbsolutePath)
        testStream(result, Append)(
          start,
          AddData(input, a.toString, null, a.toString),
          CheckAnswer(Row(a), Row(null)))
        testStream(result, Append)(
          start,
          AddData(input, null, a.toString, b.toString, b.toString),
          CheckAnswer(Row(b)))

        val binary = input.toDF().selectExpr("unhex(replace(value, '-', '')) AS id")
        testStream(binary.dropDuplicates("id"), Append)(
          start,
          AddData(input, a.toString),
          ExpectFailure[StateStoreKeySchemaNotCompatible]())
      }
    }
  }

  // Canonical quiet NaN and a non-canonical NaN with a different bit pattern.
  // Both are NaN, but they have distinct raw bit representations.
  private val canonicalNaN = java.lang.Float.intBitsToFloat(0x7fc00000)
  private val nonCanonicalNaN = java.lang.Float.intBitsToFloat(0x7f800001)
  assert(java.lang.Float.isNaN(canonicalNaN) && java.lang.Float.isNaN(nonCanonicalNaN),
    "Both values must be NaN")
  assert(java.lang.Float.floatToRawIntBits(canonicalNaN) !=
    java.lang.Float.floatToRawIntBits(nonCanonicalNaN),
    "The two NaN values must have different bit patterns")

  test("same NaN bit pattern should be deduplicated") {
    val inputData = MemoryStream[(Float, Int)]
    val result = inputData.toDS().toDF("value", "id").dropDuplicates("value")

    testStream(result, Append)(
      AddData(inputData, (canonicalNaN, 1)),
      CheckLastBatch((canonicalNaN, 1)),
      assertNumStateRows(total = 1, updated = 1),

      AddData(inputData, (canonicalNaN, 2)),
      CheckLastBatch(),
      assertNumStateRows(total = 1, updated = 0),

      CheckAnswer((canonicalNaN, 1))
    )
  }

  /**
   * Tests that different NaN bit patterns are deduplicated for a given key type.
   * `buildKey` transforms the base DataFrame (columns: f, id) to add a "key" column.
   */
  private def testNaNDedup(keyDesc: String, buildKey: DataFrame => DataFrame): Unit = {
    test(s"NaN normalization in dedup key: $keyDesc") {
      val inputData = MemoryStream[(Float, Int)]
      val base = inputData.toDS().toDF("f", "id")
      val result = buildKey(base).dropDuplicates("key").select("f", "id")

      testStream(result, Append)(
        AddData(inputData, (canonicalNaN, 1)),
        CheckLastBatch((canonicalNaN, 1)),
        assertNumStateRows(total = 1, updated = 1),

        // Non-canonical NaN should be treated as a duplicate
        AddData(inputData, (nonCanonicalNaN, 2)),
        CheckLastBatch(),
        assertNumStateRows(total = 1, updated = 0),

        CheckAnswer((canonicalNaN, 1))
      )
    }
  }

  testNaNDedup("scalar float", _.withColumn("key", col("f")))
  testNaNDedup("struct containing float", _.withColumn("key", struct(col("f"))))
  testNaNDedup("array containing float", _.withColumn("key", array(col("f"))))

  test("negative zero and positive zero should be deduplicated") {
    val inputData = MemoryStream[(Float, Int)]
    val result = inputData.toDS().toDF("value", "id").dropDuplicates("value")

    testStream(result, Append)(
      AddData(inputData, (0.0f, 1)),
      CheckLastBatch((0.0f, 1)),
      assertNumStateRows(total = 1, updated = 1),

      AddData(inputData, (-0.0f, 2)),
      CheckLastBatch(),
      assertNumStateRows(total = 1, updated = 0),

      CheckAnswer((0.0f, 1))
    )
  }

  test("deduplicate with some columns") {
    val inputData = MemoryStream[(String, Int)]
    val result = inputData.toDS().dropDuplicates("_1")

    testStream(result, Append)(
      AddData(inputData, "a" -> 1),
      CheckLastBatch("a" -> 1),
      assertNumStateRows(total = 1, updated = 1, droppedByWatermark = 0),
      AddData(inputData, "a" -> 2), // Dropped
      CheckLastBatch(),
      assertNumStateRows(total = 1, updated = 0, droppedByWatermark = 0),
      AddData(inputData, "b" -> 1),
      CheckLastBatch("b" -> 1),
      assertNumStateRows(total = 2, updated = 1, droppedByWatermark = 0)
    )
  }

  test("multiple deduplicates") {
    val inputData = MemoryStream[(String, Int)]
    val result = inputData.toDS().dropDuplicates().dropDuplicates("_1")

    testStream(result, Append)(
      AddData(inputData, "a" -> 1),
      CheckLastBatch("a" -> 1),
      assertNumStateRows(total = Seq(1L, 1L), updated = Seq(1L, 1L)),

      AddData(inputData, "a" -> 2), // Dropped from the second `dropDuplicates`
      CheckLastBatch(),
      assertNumStateRows(total = Seq(1L, 2L), updated = Seq(0L, 1L)),

      AddData(inputData, "b" -> 1),
      CheckLastBatch("b" -> 1),
      assertNumStateRows(total = Seq(2L, 3L), updated = Seq(1L, 1L))
    )
  }

  test("SPARK-35896: metrics in StateOperatorProgress are output correctly") {
    val inputData = MemoryStream[Int]
    val result = inputData.toDS()
      .withColumn("eventTime", timestamp_seconds($"value"))
      .withWatermark("eventTime", "10 seconds")
      .dropDuplicates()
      .select($"eventTime".cast("long").as[Long])

    testStream(result, Append)(
      StartStream(additionalConfs = Map(SQLConf.SHUFFLE_PARTITIONS.key -> "2")),
      AddData(inputData, (1 to 5).flatMap(_ => (10 to 15)): _*),
      CheckAnswer(10 to 15: _*),
      assertNumStateRows(
        total = Seq(6), updated = Seq(6), droppedByWatermark = Seq(0), removed = Some(Seq(0))),

      AddData(inputData, 25), // Advance watermark to 15 secs, no-data-batch drops rows <= 15
      CheckNewAnswer(25),
      assertNumStateRows(
        total = Seq(1), updated = Seq(1), droppedByWatermark = Seq(0), removed = Some(Seq(6))),

      AddData(inputData, 10), // Should not emit anything as data less than watermark
      CheckNewAnswer(),
      assertNumStateRows(
        total = Seq(1), updated = Seq(0), droppedByWatermark = Seq(1), removed = Some(Seq(0))),

      AddData(inputData, 10),
      CheckNewAnswer(),
      assertStateOperatorProgressMetric(
        operatorName = "dedupe", numShufflePartitions = 2, numStateStoreInstances = 2)
    )
  }

  test("deduplicate with watermark") {
    val inputData = MemoryStream[Int]
    val result = inputData.toDS()
      .withColumn("eventTime", timestamp_seconds($"value"))
      .withWatermark("eventTime", "10 seconds")
      .dropDuplicates()
      .select($"eventTime".cast("long").as[Long])

    testStream(result, Append)(
      AddData(inputData, (1 to 5).flatMap(_ => (10 to 15)): _*),
      CheckAnswer(10 to 15: _*),
      assertNumStateRows(total = 6, updated = 6),

      AddData(inputData, 25), // Advance watermark to 15 secs, no-data-batch drops rows <= 15
      CheckNewAnswer(25),
      assertNumStateRows(total = 1, updated = 1),

      AddData(inputData, 10), // Should not emit anything as data less than watermark
      CheckNewAnswer(),
      assertNumStateRows(total = 1, updated = 0, droppedByWatermark = 1),

      AddData(inputData, 45), // Advance watermark to 35 seconds, no-data-batch drops row 25
      CheckNewAnswer(45),
      assertNumStateRows(total = 1, updated = 1)
    )
  }

  test("deduplicate with aggregate - append mode") {
    val inputData = MemoryStream[Int]
    val windowedaggregate = inputData.toDS()
      .withColumn("eventTime", timestamp_seconds($"value"))
      .withWatermark("eventTime", "10 seconds")
      .dropDuplicates()
      .groupBy(window($"eventTime", "5 seconds") as Symbol("window"))
      .agg(count("*") as Symbol("count"))
      .select($"window".getField("start").cast("long").as[Long], $"count".as[Long])

    testStream(windowedaggregate)(
      AddData(inputData, (1 to 5).flatMap(_ => (10 to 15)): _*),
      CheckLastBatch(),
      // states in aggregate in [10, 14), [15, 20) (2 windows)
      // states in deduplicate is 10 to 15
      assertNumStateRows(total = Seq(2L, 6L), updated = Seq(2L, 6L)),

      AddData(inputData, 25), // Advance watermark to 15 seconds
      CheckLastBatch((10 -> 5)), // 5 items (10 to 14) after deduplicate, emitted with no-data-batch
      // states in aggregate in [15, 20) and [25, 30); no-data-batch removed [10, 14)
      // states in deduplicate is 25, no-data-batch removed 10 to 14
      assertNumStateRows(total = Seq(2L, 1L), updated = Seq(1L, 1L)),

      AddData(inputData, 10), // Should not emit anything as data less than watermark
      CheckLastBatch(),
      assertNumStateRows(total = Seq(2L, 1L), updated = Seq(0L, 0L),
        droppedByWatermark = Seq(0L, 1L), None),

      AddData(inputData, 40), // Advance watermark to 30 seconds
      CheckLastBatch((15 -> 1), (25 -> 1)),
      // states in aggregate is [40, 45); no-data-batch removed [15, 20) and [25, 30)
      // states in deduplicate is 40; no-data-batch removed 25
      assertNumStateRows(total = Seq(1L, 1L), updated = Seq(1L, 1L))
    )
  }

  test("deduplicate with aggregate - update mode") {
    val inputData = MemoryStream[(String, Int)]
    val result = inputData.toDS()
      .select($"_1" as "str", $"_2" as "num")
      .dropDuplicates()
      .groupBy("str")
      .agg(sum("num"))
      .as[(String, Long)]

    testStream(result, Update)(
      AddData(inputData, "a" -> 1),
      CheckLastBatch("a" -> 1L),
      assertNumStateRows(total = Seq(1L, 1L), updated = Seq(1L, 1L)),
      AddData(inputData, "a" -> 1), // Dropped
      CheckLastBatch(),
      assertNumStateRows(total = Seq(1L, 1L), updated = Seq(0L, 0L)),
      AddData(inputData, "a" -> 2),
      CheckLastBatch("a" -> 3L),
      assertNumStateRows(total = Seq(1L, 2L), updated = Seq(1L, 1L)),
      AddData(inputData, "b" -> 1),
      CheckLastBatch("b" -> 1L),
      assertNumStateRows(total = Seq(2L, 3L), updated = Seq(1L, 1L))
    )
  }

  test("deduplicate with aggregate - complete mode") {
    val inputData = MemoryStream[(String, Int)]
    val result = inputData.toDS()
      .select($"_1" as "str", $"_2" as "num")
      .dropDuplicates()
      .groupBy("str")
      .agg(sum("num"))
      .as[(String, Long)]

    testStream(result, Complete)(
      AddData(inputData, "a" -> 1),
      CheckLastBatch("a" -> 1L),
      assertNumStateRows(total = Seq(1L, 1L), updated = Seq(1L, 1L)),
      AddData(inputData, "a" -> 1), // Dropped
      CheckLastBatch("a" -> 1L),
      assertNumStateRows(total = Seq(1L, 1L), updated = Seq(0L, 0L)),
      AddData(inputData, "a" -> 2),
      CheckLastBatch("a" -> 3L),
      assertNumStateRows(total = Seq(1L, 2L), updated = Seq(1L, 1L)),
      AddData(inputData, "b" -> 1),
      CheckLastBatch("a" -> 3L, "b" -> 1L),
      assertNumStateRows(total = Seq(2L, 3L), updated = Seq(1L, 1L))
    )
  }

  test("deduplicate with file sink") {
    withTempDir { output =>
      withTempDir { checkpointDir =>
        val outputPath = output.getAbsolutePath
        val inputData = MemoryStream[String]
        val result = inputData.toDS().dropDuplicates()
        val q = result.writeStream
          .format("parquet")
          .outputMode(Append)
          .option("checkpointLocation", checkpointDir.getPath)
          .start(outputPath)
        try {
          inputData.addData("a")
          q.processAllAvailable()
          checkDataset(spark.read.parquet(outputPath).as[String], "a")

          inputData.addData("a") // Dropped
          q.processAllAvailable()
          checkDataset(spark.read.parquet(outputPath).as[String], "a")

          inputData.addData("b")
          q.processAllAvailable()
          checkDataset(spark.read.parquet(outputPath).as[String], "a", "b")
        } finally {
          q.stop()
        }
      }
    }
  }

  test("SPARK-19841: watermarkPredicate should filter based on keys") {
    val input = MemoryStream[(Int, Int)]
    val df = input.toDS().toDF("time", "id")
      .withColumn("time", timestamp_seconds($"time"))
      .withWatermark("time", "1 second")
      .dropDuplicates("id", "time") // Change the column positions
      .select($"id")
    testStream(df)(
      AddData(input, 1 -> 1, 1 -> 1, 1 -> 2),
      CheckAnswer(1, 2),
      AddData(input, 1 -> 1, 2 -> 3, 2 -> 4),
      CheckNewAnswer(3, 4),
      AddData(input, 1 -> 0, 1 -> 1, 3 -> 5, 3 -> 6), // Drop (1 -> 0, 1 -> 1) due to watermark
      CheckNewAnswer(5, 6),
      AddData(input, 1 -> 0, 4 -> 7), // Drop (1 -> 0) due to watermark
      CheckNewAnswer(7)
    )
  }

  test("SPARK-21546: dropDuplicates should ignore watermark when it's not a key") {
    val input = MemoryStream[(Int, Int)]
    val df = input.toDS().toDF("id", "time")
      .withColumn("time", timestamp_seconds($"time"))
      .withWatermark("time", "1 second")
      .dropDuplicates("id")
      .select($"id", $"time".cast("long"))
    testStream(df)(
      AddData(input, 1 -> 1, 1 -> 2, 2 -> 2),
      CheckAnswer(1 -> 1, 2 -> 2)
    )
  }

  test("SPARK-58979: dedup event-time projected away") {
    val input = MemoryStream[(String, Long)]
    val result = input.toDF()
      .selectExpr("_1 AS id", "CAST(_2 AS TIMESTAMP) AS ts")
      .withWatermark("ts", "10 seconds")
      .dropDuplicates("id")
      .select("id")

    testStream(result, Append)(
      AddData(input, ("a", 1000000L)),
      CheckNewAnswer("a"),
      AddData(input, ("b", 1000L)),
      CheckNewAnswer()
    )
  }

  test("SPARK-58979: dedup event-time retained") {
    val input = MemoryStream[(String, Long)]
    val result = input.toDF()
      .selectExpr("_1 AS id", "CAST(_2 AS TIMESTAMP) AS ts")
      .withWatermark("ts", "10 seconds")
      .dropDuplicates("id")
      .selectExpr("id", "CAST(ts AS LONG) AS tsl")

    testStream(result, Append)(
      AddData(input, ("a", 1000000L)),
      CheckNewAnswer(("a", 1000000L)),
      AddData(input, ("b", 1000L)),
      CheckNewAnswer()
    )
  }

  test("test no-data flag") {
    val flagKey = SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key

    def testWithFlag(flag: Boolean): Unit = withClue(s"with $flagKey = $flag") {
      val inputData = MemoryStream[Int]
      val result = inputData.toDS()
        .withColumn("eventTime", timestamp_seconds($"value"))
        .withWatermark("eventTime", "10 seconds")
        .dropDuplicates()
        .select($"eventTime".cast("long").as[Long])

      testStream(result, Append)(
        StartStream(additionalConfs = Map(flagKey -> flag.toString)),
        AddData(inputData, 10, 11, 12, 13, 14, 15),
        CheckAnswer(10, 11, 12, 13, 14, 15),
        assertNumStateRows(total = 6, updated = 6),

        AddData(inputData, 25), // Advance watermark to 15 seconds
        CheckNewAnswer(25),
        { // State should have been cleaned if flag is set, otherwise should not have been cleaned
          if (flag) assertNumStateRows(total = 1, updated = 1)
          else assertNumStateRows(total = 7, updated = 1)
        },
        AssertOnQuery { q =>
          eventually(timeout(streamingTimeout)) {
            assert(q.lastProgress.sink.numOutputRows == 0L)
            true
          }
        }
      )
    }

    testWithFlag(true)
    testWithFlag(false)
  }

  test("SPARK-29438: ensure UNION doesn't lead streaming deduplication to use" +
    " shifted partition IDs") {
    def constructUnionDf(desiredPartitionsForInput1: Int)
      : (MemoryStream[Int], MemoryStream[Int], DataFrame) = {
      val input1 = MemoryStream[Int](spark, desiredPartitionsForInput1)
      val input2 = MemoryStream[Int]
      val df1 = input1.toDF().select($"value")
      val df2 = input2.toDF().dropDuplicates("value")

      // Unioned DF would have columns as (Int)
      (input1, input2, df1.union(df2))
    }

    withTempDir { checkpointDir =>
      val (input1, input2, unionDf) = constructUnionDf(2)
      testStream(unionDf, Append)(
        StartStream(checkpointLocation = checkpointDir.getAbsolutePath),
        MultiAddData(input1, 11, 12)(input2, 21, 22),
        CheckNewAnswer(11, 12, 21, 22),
        StopStream
      )

      // We're restoring the query with different number of partitions in left side of UNION,
      // which may lead right side of union to have mismatched partition IDs (e.g. if it relies on
      // TaskContext.partitionId()). This test will verify streaming deduplication doesn't have
      // such issue.

      val (newInput1, newInput2, newUnionDf) = constructUnionDf(3)

      newInput1.addData(11, 12)
      newInput2.addData(21, 22)

      testStream(newUnionDf, Append)(
        StartStream(checkpointLocation = checkpointDir.getAbsolutePath),
        MultiAddData(newInput1, 13, 14)(newInput2, 22, 23),
        CheckNewAnswer(13, 14, 23)
      )
    }
  }

  test("SPARK-35880: custom metric numDroppedDuplicateRows in state operator progress") {
    val dedupeInputData = MemoryStream[(String, Int)]
    val dedupe = dedupeInputData.toDS().dropDuplicates("_1")

    testStream(dedupe, Append)(
      AddData(dedupeInputData, "a" -> 1),
      CheckLastBatch("a" -> 1),
      assertStateOperatorCustomMetric("numDroppedDuplicateRows", expected = 0),

      AddData(dedupeInputData, "a" -> 2, "b" -> 3),
      CheckLastBatch("b" -> 3),
      assertStateOperatorCustomMetric("numDroppedDuplicateRows", expected = 1),

      AddData(dedupeInputData, "a" -> 5, "b" -> 2, "c" -> 9),
      CheckLastBatch("c" -> 9),
      assertStateOperatorCustomMetric("numDroppedDuplicateRows", expected = 2)
    )

    // with watermark
    val dedupeWithWMInputData = MemoryStream[Int]
    val dedupeWithWatermark = dedupeWithWMInputData.toDS()
      .withColumn("eventTime", timestamp_seconds($"value"))
      .withWatermark("eventTime", "10 seconds")
      .dropDuplicates()
      .select($"eventTime".cast("long").as[Long])

    testStream(dedupeWithWatermark, Append)(
      AddData(dedupeWithWMInputData, (1 to 5).flatMap(_ => (10 to 15)): _*),
      CheckAnswer(10 to 15: _*),
      assertStateOperatorCustomMetric("numDroppedDuplicateRows", expected = 24),

      AddData(dedupeWithWMInputData, 14),
      CheckNewAnswer(),
      assertStateOperatorCustomMetric("numDroppedDuplicateRows", expected = 1),

      // Advance watermark to 15 secs, no-data-batch drops rows <= 15
      AddData(dedupeWithWMInputData, 25),
      CheckNewAnswer(25),
      assertStateOperatorCustomMetric("numDroppedDuplicateRows", expected = 0),

      AddData(dedupeWithWMInputData, 10), // Should not emit anything as data less than watermark
      CheckNewAnswer(),
      assertStateOperatorCustomMetric("numDroppedDuplicateRows", expected = 0),

      AddData(dedupeWithWMInputData, 26, 26),
      CheckNewAnswer(26),
      assertStateOperatorCustomMetric("numDroppedDuplicateRows", expected = 1)
    )
  }

  test("SPARK-39650: duplicate with specific keys should allow input to change schema") {
    withTempDir { checkpoint =>
      val dedupeInputData = MemoryStream[(String, Int)]
      val dedupe = dedupeInputData.toDS().dropDuplicates("_1")

      testStream(dedupe, Append)(
        StartStream(checkpointLocation = checkpoint.getCanonicalPath),

        AddData(dedupeInputData, "a" -> 1),
        CheckLastBatch("a" -> 1),

        AddData(dedupeInputData, "a" -> 2, "b" -> 3),
        CheckLastBatch("b" -> 3)
      )

      val dedupeInputData2 = MemoryStream[(String, Int, String)]
      val dedupe2 = dedupeInputData2.toDS().dropDuplicates("_1")

      // initialize new memory stream with previously executed batches
      dedupeInputData2.addData(("a", 1, "dummy"))
      dedupeInputData2.addData(Seq(("a", 2, "dummy"), ("b", 3, "dummy")))

      testStream(dedupe2, Append)(
        StartStream(checkpointLocation = checkpoint.getCanonicalPath),

        AddData(dedupeInputData2, ("a", 5, "a"), ("b", 2, "b"), ("c", 9, "c")),
        CheckLastBatch(("c", 9, "c"))
      )
    }
  }

  Seq("3.3.0", "3.5.1").foreach { sparkVersion =>
    test("SPARK-39650: recovery from checkpoint having all columns as value schema " +
      s"with sparkVersion=$sparkVersion") {
      // NOTE: We are also changing the schema of input compared to the checkpoint.
      // In the checkpoint we define the input schema as (String, Int).
      val inputData = MemoryStream[(String, Int, String)]
      val dedupe = inputData.toDS().dropDuplicates("_1")

      val resourcePath = "/structured-streaming/checkpoint-version-" + sparkVersion +
        "-streaming-deduplication/"
      val resourceUri = this.getClass.getResource(resourcePath).toURI

      val checkpointDir = Utils.createTempDir().getCanonicalFile
      // Copy the checkpoint to a temp dir to prevent changes to the original.
      // Not doing this will lead to the test passing on the first run, but fail subsequent runs.
      Utils.copyDirectory(new File(resourceUri), checkpointDir)

      inputData.addData(("a", 1, "dummy"))
      inputData.addData(("a", 2, "dummy"), ("b", 3, "dummy"))

      testStream(dedupe, Append)(
        StartStream(checkpointLocation = checkpointDir.getAbsolutePath),
        /*
        Note: The checkpoint was generated using the following input in Spark version 3.3.0
        AddData(inputData, ("a", 1)),
        CheckLastBatch(("a", 1)),
        AddData(inputData, ("a", 2), ("b", 3)),
        CheckLastBatch(("b", 3))
       */

        AddData(inputData, ("a", 5, "a"), ("b", 2, "b"), ("c", 9, "c")),
        CheckLastBatch(("c", 9, "c"))
      )
    }
  }

  Seq("3.3.0", "3.5.1").foreach { sparkVersion =>
    test("SPARK-39650: recovery from checkpoint with changes on key schema " +
      s"are not allowed with sparkVersion=$sparkVersion") {
      // NOTE: We are also changing the schema of input compared to the checkpoint.
      // In the checkpoint we define the input schema as (String, Int).
      val inputData = MemoryStream[(String, Int, String)]
      val dedupe = inputData.toDS().dropDuplicates("_1", "_2")

      val resourcePath = "/structured-streaming/checkpoint-version-" + sparkVersion +
        "-streaming-deduplication/"
      val resourceUri = this.getClass.getResource(resourcePath).toURI

      val checkpointDir = Utils.createTempDir().getCanonicalFile
      // Copy the checkpoint to a temp dir to prevent changes to the original.
      // Not doing this will lead to the test passing on the first run, but fail subsequent runs.
      Utils.copyDirectory(new File(resourceUri), checkpointDir)

      inputData.addData(("a", 1, "dummy"))
      inputData.addData(("a", 2, "dummy"), ("b", 3, "dummy"))

      // trying to evolve the key schema is not allowed and should throw an exception
      val ex = intercept[StreamingQueryException] {
        testStream(dedupe, Append)(
          StartStream(checkpointLocation = checkpointDir.getAbsolutePath),
          AddData(inputData, ("a", 5, "a"), ("b", 2, "b"), ("c", 9, "c")),
          CheckLastBatch(("a", 5, "a"), ("b", 2, "b"), ("c", 9, "c"))
        )
      }

      // verify that the key schema not compatible error is thrown
      checkError(
        ex.getCause.asInstanceOf[SparkUnsupportedOperationException],
        condition = "STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE",
        parameters = Map("storedKeySchema" -> ".*",
          "newKeySchema" -> ".*"),
        matchPVals = true
      )
    }
  }

  test("collation aware deduplication") {
    val inputData = MemoryStream[(String, Int)]
    val result = inputData.toDF()
      .select(col("_1")
        .try_cast(StringType("UTF8_BINARY")).as("str"),
        col("_2").as("int"))
      .dropDuplicates("str")

    testStream(result, Append)(
      AddData(inputData, "a" -> 1),
      CheckLastBatch("a" -> 1),
      assertNumStateRows(total = 1, updated = 1, droppedByWatermark = 0),
      AddData(inputData, "a" -> 2), // Dropped
      CheckLastBatch(),
      assertNumStateRows(total = 1, updated = 0, droppedByWatermark = 0),
      // scalastyle:off
      AddData(inputData, "ä" -> 1),
      CheckLastBatch("ä" -> 1),
      // scalastyle:on
      assertNumStateRows(total = 2, updated = 1, droppedByWatermark = 0)
    )
  }

  test("non-binary collation aware deduplication not supported") {
    val inputData = MemoryStream[(String)]
    val result = inputData.toDF()
      .select(col("value")
        .try_cast(StringType("UTF8_LCASE")).as("str"))
      .dropDuplicates("str")

    val ex = intercept[StreamingQueryException] {
      testStream(result, Append)(
        AddData(inputData, "a"),
        CheckLastBatch("a"))
    }

    checkError(
      ex.getCause.asInstanceOf[SparkUnsupportedOperationException],
      condition = "STATE_STORE_UNSUPPORTED_OPERATION_BINARY_INEQUALITY",
      parameters = Map(
        "schema" -> ".+\"str\":\"spark.UTF8_LCASE\".+"
      ),
      matchPVals = true
    )
  }

  test("test that avro encoding is not supported") {
    val inputData = MemoryStream[String]
    val result = inputData.toDS().dropDuplicates()

    val ex = intercept[Exception] {
      withSQLConf(SQLConf.STREAMING_STATE_STORE_ENCODING_FORMAT.key -> "avro") {
        testStream(result, Append)(
          AddData(inputData, "a"),
          ProcessAllAvailable()
        )
      }
    }
    assert(ex.getMessage.contains("State store encoding format as avro is not supported"))
  }

  test("SPARK-63077: dropDuplicates in foreachBatch that runs a batch in a job of another " +
      "session keeps a key on an end-first window until its end passes the watermark") {
    val key = SQLConf.STREAMING_WATERMARK_READ_WINDOW_END.key
    val input = MemoryStream[Int]
    // The end comes first, so the old read takes the start as the event time.
    val time = timestamp_seconds($"value")
    val result = input.toDF()
      .select(struct((time + expr("INTERVAL 10 SECONDS")).as("end"), time.as("start")).as("w"))
      .withWatermark("w", "15 seconds")
      .dropDuplicates("w")
      .select($"w.start".cast("long"))
    // A new query records true in its checkpoint, and the tasks of each batch get false.
    val output = outputOfForeachBatchInAnotherSession(
        result, key, queryValue = "true", sessionValue = "false") { query =>
      Seq(100001, 100012, 100001).foreach { t =>
        input.addData(t)
        query.processAllAvailable()
      }
    }.map(row => row.getLong(0))
    // The batch at 100012 moves the watermark to 100007, before the end of window
    // [100001, 100011), so its key is kept and the last row is dropped as a duplicate.
    assert(output === Seq(100001L, 100012L))
  }

  test("SPARK-63110: dropDuplicates in foreachBatch that runs a batch in a job of another " +
      "session keeps the allowMultiple value of the query") {
    val key = SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key
    val input = MemoryStream[Int]
    // Two event time columns, which only the legacy mode allows.
    val time = timestamp_seconds($"value")
    val result = input.toDF()
      .select(time.as("t"))
      .withWatermark("t", "10 seconds")
      .select($"t", $"t".as("t2"))
      .dropDuplicates("t", "t2")
      .select($"t".cast("long"))
    // The legacy mode for the query, and the other value for the tasks of each batch.
    val output = outputOfForeachBatchInAnotherSession(
        result, key, queryValue = "false", sessionValue = "true") { query =>
      Seq(100, 101, 100).foreach { t =>
        input.addData(t)
        query.processAllAvailable()
      }
    }.map(row => row.getLong(0))
    // With the value of `spark`, the tasks would fail the query with MULTIPLE_EVENT_TIME_COLUMNS.
    assert(output === Seq(100L, 101L))
  }

  test("SPARK-63110: dropDuplicates in foreachBatch that runs a batch in a job of another " +
      "session rejects two event time columns when the query has allowMultiple set to true") {
    val key = SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key
    val input = MemoryStream[Int]
    val result = input.toDF()
      .select(timestamp_seconds($"value").as("t"))
      .withWatermark("t", "10 seconds")
      .select($"t", $"t".as("t2"))
      .dropDuplicates("t", "t2")
    // The default for the query, which rejects two event time columns, and the legacy mode for
    // the tasks of each batch, which would take the first one.
    val e = intercept[StreamingQueryException] {
      outputOfForeachBatchInAnotherSession(
          result, key, queryValue = "true", sessionValue = "false") { query =>
        input.addData(100)
        query.processAllAvailable()
      }
    }
    assert(e.getCondition === "STREAM_FAILED")
    assert(e.getMessage.contains("MULTIPLE_EVENT_TIME_COLUMNS"))
  }

  /** dropDuplicates over two event time columns, `t` and its copy `t2`. */
  private def dropDuplicatesOverTwoEventTimeColumns(input: MemoryStream[Int]): DataFrame =
    input.toDF()
      .select(timestamp_seconds($"value").as("t"))
      .withWatermark("t", "10 seconds")
      .select($"t", $"t".as("t2"))
      .dropDuplicates("t", "t2")
      .select($"t".cast("long"))

  /**
   * Writes a checkpoint as Spark 4.4 does for dropDuplicates over two event time columns: the
   * default for the query, and the legacy mode in the job of each batch, whose tasks take the
   * first event time column. Then removes the read-on-driver conf from the offset log, as in a
   * checkpoint written before it existed.
   */
  private def writeCheckpointBeforeReadOnDriver(
      input: MemoryStream[Int], checkpoint: File): Unit = {
    val key = SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key
    val readOnDriverKey = SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE_READ_ON_DRIVER.key
    val output = outputOfForeachBatchInAnotherSession(
        dropDuplicatesOverTwoEventTimeColumns(input), key, queryValue = "true",
        sessionValue = "false", otherQueryConfs = Seq(readOnDriverKey -> "false"),
        checkpointDir = Some(checkpoint)) { query =>
      Seq(100, 101).foreach { t =>
        input.addData(t)
        query.processAllAvailable()
      }
    }.map(row => row.getLong(0))
    assert(output === Seq(100L, 101L))
    removeConfFromOffsetLog(checkpoint, readOnDriverKey, "false")
  }

  test("SPARK-63443: dropDuplicates restarted from a checkpoint written before allowMultiple " +
      "was read on the driver keeps reading it in tasks") {
    val key = SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key
    val input = MemoryStream[Int]
    withTempDir { checkpoint =>
      writeCheckpointBeforeReadOnDriver(input, checkpoint)
      // The restart keeps the legacy mode of the tasks, as the checkpoint ran, rather than
      // failing with MULTIPLE_EVENT_TIME_COLUMNS. The restored state drops the second 100.
      val output = outputOfForeachBatchInAnotherSession(
          dropDuplicatesOverTwoEventTimeColumns(input), key, queryValue = "true",
          sessionValue = "false", checkpointDir = Some(checkpoint)) { query =>
        Seq(100, 200).foreach { t =>
          input.addData(t)
          query.processAllAvailable()
        }
      }.map(row => row.getLong(0))
      assert(output === Seq(200L))
    }
  }

  test("SPARK-63443: dropDuplicates restarted from a checkpoint written before allowMultiple " +
      "was read on the driver keeps the legacy mode of the query") {
    val key = SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key
    val input = MemoryStream[Int]
    withTempDir { checkpoint =>
      writeCheckpointBeforeReadOnDriver(input, checkpoint)
      // The legacy mode for the query and the default in the job of each batch. False on the
      // driver wins, so the tasks take the first event time column, as SPARK-63110 made them do,
      // rather than rejecting two event time columns, as earlier versions did. The restored
      // state drops the second 100.
      val output = outputOfForeachBatchInAnotherSession(
          dropDuplicatesOverTwoEventTimeColumns(input), key, queryValue = "false",
          sessionValue = "true", checkpointDir = Some(checkpoint)) { query =>
        Seq(100, 200).foreach { t =>
          input.addData(t)
          query.processAllAvailable()
        }
      }.map(row => row.getLong(0))
      assert(output === Seq(200L))
    }
  }

  test("SPARK-63443: dropDuplicates restarted from a checkpoint written before allowMultiple " +
      "was read on the driver rejects two event time columns when both values are true") {
    val key = SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key
    val input = MemoryStream[Int]
    withTempDir { checkpoint =>
      writeCheckpointBeforeReadOnDriver(input, checkpoint)
      // The default for the query and in the job of each batch: the tasks also read true where
      // they first use the conf, so the query rejects two event time columns, as on Spark 4.4.
      val e = intercept[StreamingQueryException] {
        outputOfForeachBatchInAnotherSession(
            dropDuplicatesOverTwoEventTimeColumns(input), key, queryValue = "true",
            sessionValue = "true", checkpointDir = Some(checkpoint)) { query =>
          input.addData(200)
          query.processAllAvailable()
        }
      }
      assert(e.getCondition === "STREAM_FAILED")
      assert(e.getMessage.contains("MULTIPLE_EVENT_TIME_COLUMNS"))
    }
  }

  test("SPARK-63443: dropDuplicates restarted from a new checkpoint keeps reading allowMultiple " +
      "on the driver") {
    val key = SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key
    val readOnDriverKey = SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE_READ_ON_DRIVER.key
    val input = MemoryStream[Int]
    withTempDir { checkpoint =>
      // The legacy mode for the query and the default in the job of each batch. The checkpoint
      // records the default, true, for the read on the driver.
      val output = outputOfForeachBatchInAnotherSession(
          dropDuplicatesOverTwoEventTimeColumns(input), key, queryValue = "false",
          sessionValue = "true", checkpointDir = Some(checkpoint)) { query =>
        Seq(100, 101).foreach { t =>
          input.addData(t)
          query.processAllAvailable()
        }
      }.map(row => row.getLong(0))
      assert(output === Seq(100L, 101L))
      // The default for the query and the legacy mode in the job of each batch, with the session
      // setting the read on the driver to false. The restart keeps the recorded true, so it uses
      // the query's true and rejects two event time columns. With the session's false, the tasks
      // would take the first event time column instead.
      val e = intercept[StreamingQueryException] {
        outputOfForeachBatchInAnotherSession(
            dropDuplicatesOverTwoEventTimeColumns(input), key, queryValue = "true",
            sessionValue = "false", otherQueryConfs = Seq(readOnDriverKey -> "false"),
            checkpointDir = Some(checkpoint)) { query =>
          input.addData(200)
          query.processAllAvailable()
        }
      }
      assert(e.getCondition === "STREAM_FAILED")
      assert(e.getMessage.contains("MULTIPLE_EVENT_TIME_COLUMNS"))
    }
  }

  test("Partition key extraction - Dedupe") {
    val df = (input: Dataset[(String, Int)]) => input.dropDuplicates("_1").toDF()

    testPartitionKeyExtraction(
      StatefulOperatorsUtils.DEDUPLICATE_EXEC_OP_NAME,
      inputData = Seq(("a", 1), ("b", 2), ("c", 3)),
      dedupeDF = df,
      // The key schema for dedup is just the _1 column (String)
      keySchema = new StructType().add("_1", StringType),
      // Empty value schema for dedup
      valueSchema = new StructType(),
      sqlConf = spark.sessionState.conf
    )
  }

  // Total incremental removals over the query's retained recent progress (recentProgress is
  // retention-bounded, so this is not the full batch history), read from the operator's
  // numRowsIncrementallyRemoved custom metric. Where a stateful operator ran (stateOperators is
  // non-empty) the metric must be present -- assert rather than default it to 0, so a regression
  // that stops emitting the metric fails the test instead of silently reading as zero.
  private def numRowsIncrementallyRemoved(q: StreamingQuery): Long = {
    q.recentProgress.flatMap(_.stateOperators.headOption).map { op =>
      assert(op.customMetrics.containsKey("numRowsIncrementallyRemoved"),
        s"numRowsIncrementallyRemoved custom metric missing; got ${op.customMetrics}")
      op.customMetrics.get("numRowsIncrementallyRemoved").toLong
    }.sum
  }

  // Total state rows removed over the query's retained recent progress (recentProgress is
  // retention-bounded, so this is not the full batch history), read from the operator's first-class
  // numRowsRemoved metric (the incremental removals are a subset of these). This asserts that
  // eviction actually removed state, which numRowsIncrementallyRemoved alone does not: a batch-end
  // drain removes rows without incrementing the incremental counter.
  private def totalStateRowsRemoved(q: StreamingQuery): Long =
    q.recentProgress.flatMap(_.stateOperators.headOption.map(_.numRowsRemoved)).sum

  test("deduplicate with watermark - incremental cleanup preserves dedup output") {
    // With a non-zero incremental cleanup factor, removal of watermark-expired state is spread
    // across input-record processing rather than occurring all at once at batch end. The
    // deduplicated OUTPUT must be unchanged. (State is evicted against the late-events watermark
    // under incremental cleanup, so the timing of state removal lags by a batch compared to the
    // factor-0 default -- this test asserts on output and on the late-event safety property, not
    // on per-batch state counts.)
    withSQLConf(SQLConf.STREAMING_STATE_INCREMENTAL_CLEANUP_FACTOR.key -> "10") {
      val inputData = MemoryStream[Int]
      val result = inputData.toDS()
        .withColumn("eventTime", timestamp_seconds($"value"))
        .withWatermark("eventTime", "10 seconds")
        .dropDuplicates()
        .select($"eventTime".cast("long").as[Long])

      testStream(result, Append)(
        // Duplicates within the batch are dropped; each distinct event time is emitted once.
        AddData(inputData, (1 to 5).flatMap(_ => (10 to 15)): _*),
        CheckAnswer(10 to 15: _*),

        AddData(inputData, 25), // Advances watermark; 25 is new and emitted.
        CheckNewAnswer(25),

        // A record at 10 is now below the watermark: it must be dropped, and crucially it must not
        // be re-emitted even though incremental cleanup may not yet have removed its key. This is
        // the safety property behind evicting against the late-events (not eviction) watermark.
        AddData(inputData, 10),
        CheckNewAnswer(),

        AddData(inputData, 45),
        CheckNewAnswer(45),

        // A duplicate of a surviving recent key (45) is still deduplicated.
        AddData(inputData, 45),
        CheckNewAnswer()
      )
    }
  }

  test("deduplicate with watermark - incremental cleanup evicts during record processing") {
    // A batch that carries input records AND has state eligible for eviction under the late-events
    // watermark should evict incrementally as those records are processed, so
    // numRowsIncrementallyRemoved is non-zero. (Eviction uses the late-events watermark under
    // incremental cleanup, which lags the eviction watermark by one batch.)
    withSQLConf(SQLConf.STREAMING_STATE_INCREMENTAL_CLEANUP_FACTOR.key -> "10") {
      val inputData = MemoryStream[Int]
      val result = inputData.toDS()
        .withColumn("eventTime", timestamp_seconds($"value"))
        .withWatermark("eventTime", "10 seconds")
        .dropDuplicates()
        .select($"eventTime".cast("long").as[Long])

      testStream(result, Append)(
        // Batch 0: three distinct keys at 10, 11, 12. Watermark is 0, nothing evictable yet.
        AddData(inputData, 10, 11, 12),
        CheckAnswer(10, 11, 12),
        assertNumStateRows(total = 3, updated = 3),
        AssertOnQuery(q => numRowsIncrementallyRemoved(q) == 0,
          "no incremental removal before any state is evictable"),

        // Batch 1: a new key at 100 advances the eviction watermark to 90, but the late-events
        // watermark used by incremental cleanup still lags (it is the previous batch's eviction
        // watermark). The keys [10, 11, 12] are not yet below the late-events watermark, so no
        // removal happens in this batch; it is deferred to batch 2.
        AddData(inputData, 100),
        CheckNewAnswer(100),

        // Batch 2: another new record. By now the late-events watermark has advanced past the
        // original keys, so processing this record incrementally evicts them.
        AddData(inputData, 101),
        CheckNewAnswer(101),
        AssertOnQuery(q => numRowsIncrementallyRemoved(q) > 0,
          "expired keys should be removed incrementally while processing input records"),
        // Assert the state was actually removed, not merely that the incremental counter moved:
        // the three original keys [10, 11, 12] must be gone, leaving only the recent keys. Reading
        // the first-class numRowsRemoved metric (rather than the output) is what catches a
        // regression that leaves state behind while still producing correct output.
        AssertOnQuery(q => totalStateRowsRemoved(q) >= 3,
          "expired keys must be removed from state, not just counted as incremental"),
        // The surviving state is only the most recent keys; correctness is unchanged.
        AddData(inputData, 10), // below watermark, dropped
        CheckNewAnswer()
      )
    }
  }
}

trait StreamingDeduplicationSuiteBase { self: StreamTest =>
  import testImplicits._

  protected def testPartitionKeyExtraction(
      operatorName: String,
      inputData: Seq[(String, Int)],
      dedupeDF: Dataset[(String, Int)] => DataFrame,
      keySchema: StructType,
      valueSchema: StructType,
      sqlConf: SQLConf): Unit = {
    withTempDir { checkpointDir =>
      // 1 partition to make verification easier
      val conf = Map(SQLConf.SHUFFLE_PARTITIONS.key -> "1")

      val inputStream = MemoryStream[(String, Int)]

      // Run streaming query to populate state
      testStream(dedupeDF(inputStream.toDS()), Append)(
        StartStream(checkpointLocation = checkpointDir.getAbsolutePath, additionalConfs = conf),
        AddData(inputStream, inputData: _*),
        ProcessAllAvailable(),
        StopStream
      )

      // Now access the state store to verify partition key extraction
      val storeConf = new StateStoreConf(sqlConf)
      val storeId = StateStoreId(checkpointDir.getAbsolutePath + "/state", 0, 0)
      val storeProviderId = StateStoreProviderId(storeId, UUID.randomUUID())

      val keyProjection = UnsafeProjection.create(keySchema)
      def createExpectedKeyRow(inputKey: String) = {
        val row = new GenericInternalRow(Array[Any](UTF8String.fromString(inputKey)))
        keyProjection.apply(row).copy()
      }

      val store = StateStore.getReadOnly(
        storeProviderId,
        keySchema,
        valueSchema,
        NoPrefixKeyStateEncoderSpec(keySchema),
        version = 1,
        stateStoreCkptId = None,
        stateSchemaBroadcast = None,
        useColumnFamilies = false,
        storeConf,
        new Configuration
      )

      try {
        val extractor = StatePartitionKeyExtractorFactory.create(
          operatorName,
          keySchema
        )

        // Verify partition key schema matches the key schema
        assert(extractor.partitionKeySchema === keySchema,
          "Partition key schema should match the dedup key schema")

        // Get all state keys written by the dedup query
        val stateKeys = store.iterator().map(_.key.copy()).toList
        assert(stateKeys.length === inputData.length,
          s"Should have ${inputData.length} unique keys, found ${stateKeys.length}")

        // Extract partition keys
        val partitionKeys = stateKeys.map(extractor.partitionKey(_).copy())
        // Verify each partition key equals its corresponding state key (for dedup)
        assert(partitionKeys === stateKeys,
          "Partition keys should match state keys")

        // Expected keys
        inputData.foreach { case (key, _) =>
          val keyRow = createExpectedKeyRow(key)
          assert(partitionKeys.count(_ === keyRow) == 1, s"Should have 1 partition key for $key")
        }
      } finally {
        store.abort()
      }
    }
  }
}

@SlowSQLTest
class RocksDBStateStoreStreamingDeduplicationSuite
  extends StreamingDeduplicationSuite with RocksDBStateStoreTest
