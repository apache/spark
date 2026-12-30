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

import org.scalatest.BeforeAndAfter

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.execution.streaming.operators.stateful.{EventTimeWatermarkExec, StateStoreSaveExec}
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinExec
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.execution.streaming.state.{HDFSBackedStateStoreProvider, RocksDBStateStoreProvider, StateStore}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.tags.SlowSQLTest
import org.apache.spark.util.Utils

// Tests for the multiple stateful operators support.
@SlowSQLTest
class MultiStatefulOperatorsSuite
  extends StreamTest with StateStoreMetricsTest with BeforeAndAfter {

  import testImplicits._

  before {
    SparkSession.setActiveSession(spark) // set this before force initializing 'joinExec'
    spark.streams.stateStoreCoordinator // initialize the lazy coordinator
  }

  after {
    StateStore.stop()
  }

  private def testWithAppendAndUpdate(testName: String)(
      testBody: OutputMode => Any): Unit = {
    Seq(OutputMode.Append(), OutputMode.Update()).foreach { outputMode =>
      test(s"$testName - $outputMode")(testBody(outputMode))
    }
  }

  Seq(true, false).foreach { reuseEnabled =>
    test("SPARK-60862: watermark propagates through reused exchange - " +
        s"exchange reuse enabled: $reuseEnabled") {
      withSQLConf(SQLConf.EXCHANGE_REUSE_ENABLED.key -> reuseEnabled.toString) {
        val inputData = MemoryStream[Int]

        val aggregated = inputData.toDF()
          .withColumn("eventTime", timestamp_seconds($"value"))
          .withWatermark("eventTime", "0 seconds")
          .groupBy(window($"eventTime", "5 seconds").as("window"), ($"value" % 2).as("key"))
          .agg(count("*").as("count"))
          .select($"window.start".cast("long").as("windowStart"), $"key", $"count")

        val stream = aggregated.select(lit("left").as("branch"), $"*")
          .union(aggregated.select(lit("right").as("branch"), $"*"))
          .as[(String, Long, Int, Long)]

        testStream(stream)(
          AddData(inputData, 0, 1, 2, 3, 4),
          CheckNewAnswer(),
          AddData(inputData, 10),
          CheckNewAnswer(
            ("left", 0L, 0, 3L), ("left", 0L, 1, 2L),
            ("right", 0L, 0, 3L), ("right", 0L, 1, 2L)),
          AssertOnQuery { query =>
            val plan = query.lastExecution.executedPlan
            val reusedExchanges = plan.collect { case r: ReusedExchangeExec => r }
            assert(reusedExchanges.nonEmpty === reuseEnabled,
              s"Expected ReusedExchangeExec only when reuse is enabled. Plan: $plan")

            val evictionWatermarks = plan.collect {
              case s: StateStoreSaveExec => s.eventTimeWatermarkForEviction
            }
            assert(evictionWatermarks === Seq(Some(10000L), Some(10000L)))
            true
          },
          assertNumStateRows(Seq(1, 1))
        )
      }
    }
  }

  test("SPARK-60862: independently applied watermarks remain distinct") {
    val inputData = MemoryStream[Int]
    val source = inputData.toDF()
      .withColumn("eventTime", timestamp_seconds($"value"))

    val left = source
      .withWatermark("eventTime", "0 seconds")
      .select($"value".as("leftValue"), $"eventTime".as("leftTime"))
    val right = source
      .withWatermark("eventTime", "0 seconds")
      .select($"value".as("rightValue"), $"eventTime".as("rightTime"))
    val stream = left.join(right,
      $"leftValue" === $"rightValue" && $"leftTime" === $"rightTime")
      .select($"leftValue", $"rightValue")
      .as[(Int, Int)]

    testStream(stream)(
      AddData(inputData, 1, 2),
      CheckNewAnswer((1, 1), (2, 2)),
      AssertOnQuery { query =>
        val plan = query.lastExecution.executedPlan
        val watermarkNodes = plan.collect { case w: EventTimeWatermarkExec => w }
        assert(watermarkNodes.size === 2, s"Expected two watermark nodes. Plan: $plan")
        assert(watermarkNodes.map(_.nodeId).distinct.size === 2,
          s"Expected distinct watermark node IDs. Plan: $plan")
        assert(!plan.exists(_.isInstanceOf[ReusedExchangeExec]),
          s"Exchange reuse must not cross distinct watermark nodes. Plan: $plan")
        true
      }
    )
  }

  test("window agg -> window agg, append mode") {
    val inputData = MemoryStream[Int]

    val stream = inputData.toDF()
      .withColumn("eventTime", timestamp_seconds($"value"))
      .withWatermark("eventTime", "0 seconds")
      .groupBy(window($"eventTime", "5 seconds").as("window"))
      .agg(count("*").as("count"))
      .groupBy(window($"window", "10 seconds"))
      .agg(count("*").as("count"), sum("count").as("sum"))
      .select($"window".getField("start").cast("long").as[Long],
        $"count".as[Long], $"sum".as[Long])

    testStream(stream)(
      AddData(inputData, 10 to 21: _*),
      // op1 W (0, 0)
      // agg: [10, 15) 5, [15, 20) 5, [20, 25) 2
      // output: None
      // state: [10, 15) 5, [15, 20) 5, [20, 25) 2
      // op2 W (0, 0)
      // agg: None
      // output: None
      // state: None

      // no-data batch triggered

      // op1 W (0, 21)
      // agg: None
      // output: [10, 15) 5, [15, 20) 5
      // state: [20, 25) 2
      // op2 W (0, 21)
      // agg: [10, 20) (2, 10)
      // output: [10, 20) (2, 10)
      // state: None
      CheckNewAnswer((10, 2, 10)),
      assertNumStateRows(Seq(0, 1)),
      assertNumRowsDroppedByWatermark(Seq(0, 0)),

      AddData(inputData, 10 to 29: _*),
      // op1 W (21, 21)
      // agg: [10, 15) 5 - late, [15, 20) 5 - late, [20, 25) 5, [25, 30) 5
      // output: None
      // state: [20, 25) 7, [25, 30) 5
      // op2 W (21, 21)
      // agg: None
      // output: None
      // state: None

      // no-data batch triggered

      // op1 W (21, 29)
      // agg: None
      // output: [20, 25) 7
      // state: [25, 30) 5
      // op2 W (21, 29)
      // agg: [20, 30) (1, 7)
      // output: None
      // state: [20, 30) (1, 7)
      CheckNewAnswer(),
      assertNumStateRows(Seq(1, 1)),
      assertNumRowsDroppedByWatermark(Seq(0, 2)),

      // Move the watermark.
      AddData(inputData, 30, 31),
      // op1 W (29, 29)
      // agg: [30, 35) 2
      // output: None
      // state: [25, 30) 5 [30, 35) 2
      // op2 W (29, 29)
      // agg: None
      // output: None
      // state: [20, 30) (1, 7)

      // no-data batch triggered

      // op1 W (29, 31)
      // agg: None
      // output: [25, 30) 5
      // state: [30, 35) 2
      // op2 W (29, 31)
      // agg: [20, 30) (2, 12)
      // output: [20, 30) (2, 12)
      // state: None
      CheckNewAnswer((20, 2, 12)),
      assertNumStateRows(Seq(0, 1)),
      assertNumRowsDroppedByWatermark(Seq(0, 0))
    )
  }

  test("agg -> agg -> agg, append mode") {
    val inputData = MemoryStream[Int]

    val stream = inputData.toDF()
      .withColumn("eventTime", timestamp_seconds($"value"))
      .withWatermark("eventTime", "0 seconds")
      .groupBy(window($"eventTime", "5 seconds").as("window"))
      .agg(count("*").as("count"))
      .groupBy(window(window_time($"window"), "10 seconds"))
      .agg(count("*").as("count"), sum("count").as("sum"))
      .groupBy(window(window_time($"window"), "20 seconds"))
      .agg(count("*").as("count"), sum("sum").as("sum"))
      .select(
        $"window".getField("start").cast("long").as[Long],
        $"window".getField("end").cast("long").as[Long],
        $"count".as[Long], $"sum".as[Long])

    testStream(stream)(
      AddData(inputData, 0 to 37: _*),
      // op1 W (0, 0)
      // agg: [0, 5) 5, [5, 10) 5, [10, 15) 5, [15, 20) 5, [20, 25) 5, [25, 30) 5, [30, 35) 5,
      //   [35, 40) 3
      // output: None
      // state: [0, 5) 5, [5, 10) 5, [10, 15) 5, [15, 20) 5, [20, 25) 5, [25, 30) 5, [30, 35) 5,
      //   [35, 40) 3
      // op2 W (0, 0)
      // agg: None
      // output: None
      // state: None
      // op3 W (0, 0)
      // agg: None
      // output: None
      // state: None

      // no-data batch triggered

      // op1 W (0, 37)
      // agg: None
      // output: [0, 5) 5, [5, 10) 5, [10, 15) 5, [15, 20) 5, [20, 25) 5, [25, 30) 5, [30, 35) 5
      // state: [35, 40) 3
      // op2 W (0, 37)
      // agg: [0, 10) (2, 10), [10, 20) (2, 10), [20, 30) (2, 10), [30, 40) (1, 5)
      // output: [0, 10) (2, 10), [10, 20) (2, 10), [20, 30) (2, 10)
      // state: [30, 40) (1, 5)
      // op3 W (0, 37)
      // agg: [0, 20) (2, 20), [20, 40) (1, 10)
      // output: [0, 20) (2, 20)
      // state: [20, 40) (1, 10)
      CheckNewAnswer((0, 20, 2, 20)),
      assertNumStateRows(Seq(1, 1, 1)),
      assertNumRowsDroppedByWatermark(Seq(0, 0, 0)),

      AddData(inputData, 30 to 60: _*),
      // op1 W (37, 37)
      // dropped rows: [30, 35), 1 row <= note that 35, 36, 37 are still in effect
      // agg: [35, 40) 8, [40, 45) 5, [45, 50) 5, [50, 55) 5, [55, 60) 5, [60, 65) 1
      // output: None
      // state: [35, 40) 8, [40, 45) 5, [45, 50) 5, [50, 55) 5, [55, 60) 5, [60, 65) 1
      // op2 W (37, 37)
      // output: None
      // state: [30, 40) (1, 5)
      // op3 W (37, 37)
      // output: None
      // state: [20, 40) (1, 10)

      // no-data batch
      // op1 W (37, 60)
      // output: [35, 40) 8, [40, 45) 5, [45, 50) 5, [50, 55) 5, [55, 60) 5
      // state: [60, 65) 1
      // op2 W (37, 60)
      // agg: [30, 40) (2, 13), [40, 50) (2, 10), [50, 60), (2, 10)
      // output: [30, 40) (2, 13), [40, 50) (2, 10), [50, 60), (2, 10)
      // state: None
      // op3 W (37, 60)
      // agg: [20, 40) (2, 23), [40, 60) (2, 20)
      // output: [20, 40) (2, 23), [40, 60) (2, 20)
      // state: None

      CheckNewAnswer((20, 40, 2, 23), (40, 60, 2, 20)),
      assertNumStateRows(Seq(0, 0, 1)),
      assertNumRowsDroppedByWatermark(Seq(0, 0, 1))
    )
  }

  // The upper aggregation sums the counts of the lower one, which CollapseGroupedSumOfCount
  // collapses to one aggregation in a batch query.
  private def windowCounts(input: DataFrame): DataFrame = {
    input.toDF("k", "s")
      .select($"k", timestamp_seconds($"s").as("t"))
      .withWatermark("t", "0 seconds")
      .groupBy(window($"t", "5 seconds").as("w"), $"k").count()
      .groupBy($"w").agg(sum($"count").as("n"))
      .select($"w.start".cast("long").as("start"), $"n")
  }

  private def assertNumAggregations(expected: Int): AssertOnQuery = AssertOnQuery { q =>
    val plan = q.lastExecution.executedPlan
    assert(plan.collect { case s: StateStoreSaveExec => s }.size === expected, plan)
    true
  }

  Seq(true -> 1, false -> 2).foreach { case (canCollapse, numAggregations) =>
    test("SPARK-63329: sum of grouped counts keeps its aggregations across a restart, append " +
        s"mode, canCollapse=$canCollapse") {
      val confKey = SQLConf.CAN_COLLAPSE_STREAMING_GROUPED_SUM_OF_COUNT.key
      withTempDir { checkpoint =>
        val input = MemoryStream[(Int, Int)]
        val stream = windowCounts(input.toDF())
        val closed = Seq((1, 1), (2, 1), (1, 2), (1, 6), (2, 7), (1, 8))
        val batchAnswer = windowCounts(closed.toDF()).collect().toSeq
        testStream(stream)(
          StartStream(
            checkpointLocation = checkpoint.getCanonicalPath,
            additionalConfs = Map(confKey -> canCollapse.toString)),
          AddData(input, closed.take(4): _*),
          CheckNewAnswer((0, 3)),
          assertNumAggregations(numAggregations),
          StopStream,
          // The offset log takes precedence over the session.
          StartStream(
            checkpointLocation = checkpoint.getCanonicalPath,
            additionalConfs = Map(confKey -> (!canCollapse).toString)),
          AddData(input, closed.drop(4): _*),
          CheckNewAnswer(),
          AddData(input, (1, 21)),
          ProcessAllAvailable(),
          assertNumAggregations(numAggregations),
          CheckAnswer(batchAnswer: _*))
      }
    }
  }

  /**
   * Restarts `windowCounts` from a checkpoint in the resources, which an earlier Spark version
   * wrote with default configs and 1 shuffle partition, in two micro-batches with data:
   * (1, 1), (2, 1), (1, 2), (1, 6), and then (2, 7), (1, 8). It emitted the window [0, 5), and
   * the window [5, 10) is in the state. The value of the conf in the session must not matter.
   */
  private def testRestartOfWindowCounts(
      resource: String,
      numAggregations: Int,
      rewrite: String => String = identity): Unit = {
    Seq(true, false).foreach { canCollapse =>
      withSQLConf(
          SQLConf.CAN_COLLAPSE_STREAMING_GROUPED_SUM_OF_COUNT.key -> canCollapse.toString) {
        withTempDir { checkpoint =>
          Utils.copyDirectory(
            new File(getClass.getResource(s"/structured-streaming/$resource/").toURI), checkpoint)
          rewriteOffsetLog(checkpoint)(rewrite)
          val input = MemoryStream[(Int, Int)]
          input.addData((1, 1), (2, 1), (1, 2), (1, 6))
          input.addData((2, 7), (1, 8))
          testStream(windowCounts(input.toDF()))(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(input, (1, 9), (2, 21)),
            CheckNewAnswer((5, 4)),
            assertNumAggregations(numAggregations),
            StopStream,
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(input, (1, 22), (1, 31)),
            CheckNewAnswer((20, 2)),
            assertNumAggregations(numAggregations))
        }
      }
    }
  }

  // The confs that Spark 4.3 added to the offset log. It records them as false for a query started
  // by an earlier version, and an earlier version does not record them.
  private val confsSince43 = Seq(
    SQLConf.DROP_DUPLICATES_DETERMINISTIC_KEY_ORDER.key,
    SQLConf.STATEFUL_OPERATOR_ALWAYS_NULLABLE_OUTPUT.key)

  test("SPARK-63329: sum of grouped counts restarts from a Spark 4.2.0 checkpoint with two " +
      "aggregations") {
    testRestartOfWindowCounts("checkpoint-version-4.2.0-sum-of-grouped-counts", 2)
  }

  test("SPARK-63329: sum of grouped counts restarts from a Spark 4.2.0 checkpoint with two " +
      "aggregations after a failed restart with Spark 4.3") {
    testRestartOfWindowCounts("checkpoint-version-4.2.0-sum-of-grouped-counts", 2,
      _.replace(""""conf":{""",
        confsSince43.map(key => s""""$key":"false",""").mkString(""""conf":{""", "", "")))
  }

  test("SPARK-63329: sum of grouped counts restarts from a Spark 4.3.0 checkpoint with one " +
      "aggregation") {
    testRestartOfWindowCounts("checkpoint-version-4.3.0-sum-of-grouped-counts", 1)
  }

  test("SPARK-63329: sum of grouped counts restarts from a Spark 4.3.0 checkpoint with one " +
      "aggregation whatever confs the last run recorded") {
    def rewriteConfs(f: String => String)(json: String): String = {
      confsSince43.foldLeft(json) { (result, key) =>
        val recorded = s""""$key":"true","""
        // The first line of an entry is its version.
        assert(!json.contains(""""conf":{""") || json.contains(recorded), json)
        result.replace(recorded, f(key))
      }
    }
    // A session turned them off.
    testRestartOfWindowCounts("checkpoint-version-4.3.0-sum-of-grouped-counts", 1,
      rewriteConfs(key => s""""$key":"false","""))
    // A failed restart with Spark 4.2 wrote the last entry.
    testRestartOfWindowCounts("checkpoint-version-4.3.0-sum-of-grouped-counts", 1,
      rewriteConfs(_ => ""))
  }

  test("stream deduplication -> aggregation, append mode") {
    val inputData = MemoryStream[Int]

    val deduplication = inputData.toDF()
      .withColumn("eventTime", timestamp_seconds($"value"))
      .withWatermark("eventTime", "10 seconds")
      .dropDuplicates("value", "eventTime")

    val windowedAggregation = deduplication
      .groupBy(window($"eventTime", "5 seconds").as("window"))
      .agg(count("*").as("count"), sum("value").as("sum"))
      .select($"window".getField("start").cast("long").as[Long],
        $"count".as[Long])

    testStream(windowedAggregation)(
      AddData(inputData, 1 to 15: _*),
      // op1 W (0, 0)
      // input: 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15
      // deduplicated: None
      // output: 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15
      // state: 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15
      // op2 W (0, 0)
      // agg: [0, 5) 4, [5, 10) 5 [10, 15) 5, [15, 20) 1
      // output: None
      // state: [0, 5) 4, [5, 10) 5 [10, 15) 5, [15, 20) 1

      // no-data batch triggered

      // op1 W (0, 5)
      // agg: None
      // output: None
      // state: 6, 7, 8, 9, 10, 11, 12, 13, 14, 15
      // op2 W (0, 5)
      // agg: None
      // output: [0, 5) 4
      // state: [5, 10) 5 [10, 15) 5, [15, 20) 1
      CheckNewAnswer((0, 4)),
      assertNumStateRows(Seq(3, 10)),
      assertNumRowsDroppedByWatermark(Seq(0, 0))
    )
  }

  test("join -> window agg, append mode") {
    val input1 = MemoryStream[Int]
    val inputDF1 = input1.toDF()
      .withColumnRenamed("value", "value1")
      .withColumn("eventTime1", timestamp_seconds($"value1"))
      .withWatermark("eventTime1", "0 seconds")

    val input2 = MemoryStream[Int]
    val inputDF2 = input2.toDF()
      .withColumnRenamed("value", "value2")
      .withColumn("eventTime2", timestamp_seconds($"value2"))
      .withWatermark("eventTime2", "0 seconds")

    val stream = inputDF1.join(inputDF2, expr("eventTime1 = eventTime2"), "inner")
      .groupBy(window($"eventTime1", "5 seconds").as("window"))
      .agg(count("*").as("count"))
      .select($"window".getField("start").cast("long").as[Long], $"count".as[Long])

    testStream(stream)(
      MultiAddData(input1, 1 to 4: _*)(input2, 1 to 4: _*),

      // op1 W (0, 0)
      // join output: (1, 1), (2, 2), (3, 3), (4, 4)
      // state: (1, 1), (2, 2), (3, 3), (4, 4)
      // op2 W (0, 0)
      // agg: [0, 5) 4
      // output: None
      // state: [0, 5) 4

      // no-data batch triggered

      // op1 W (0, 4)
      // join output: None
      // state: None
      // op2 W (0, 4)
      // agg: None
      // output: None
      // state: [0, 5) 4
      CheckNewAnswer(),
      assertNumStateRows(Seq(1, 0)),
      assertNumRowsDroppedByWatermark(Seq(0, 0)),

      // Move the watermark
      MultiAddData(input1, 5)(input2, 5),

      // op1 W (4, 4)
      // join output: (5, 5)
      // state: (5, 5)
      // op2 W (4, 4)
      // agg: [5, 10) 1
      // output: None
      // state: [0, 5) 4, [5, 10) 1

      // no-data batch triggered

      // op1 W (4, 5)
      // join output: None
      // state: None
      // op2 W (4, 5)
      // agg: None
      // output: [0, 5) 4
      // state: [5, 10) 1
      CheckNewAnswer((0, 4)),
      assertNumStateRows(Seq(1, 0)),
      assertNumRowsDroppedByWatermark(Seq(0, 0))
    )
  }

  test("aggregation -> stream deduplication, append mode") {
    val inputData = MemoryStream[Int]

    val aggStream = inputData.toDF()
      .withColumn("eventTime", timestamp_seconds($"value"))
      .withWatermark("eventTime", "0 seconds")
      .groupBy(window($"eventTime", "5 seconds").as("window"))
      .agg(count("*").as("count"))
      .withColumn("windowEnd", expr("window.end"))

    // dropDuplicates from aggStream without event time column for dropDuplicates - the
    // state does not get trimmed due to watermark advancement.
    val dedupNoEventTime = aggStream
      .dropDuplicates("count", "windowEnd")
      .select(
        $"windowEnd".cast("long").as[Long],
        $"count".as[Long])

    testStream(dedupNoEventTime)(
      AddData(inputData, 1, 5, 10, 15),

      // op1 W (0, 0)
      // agg: [0, 5) 1, [5, 10) 1, [10, 15) 1, [15, 20) 1
      // output: None
      // state: [0, 5) 1, [5, 10) 1, [10, 15) 1, [15, 20) 1
      // op2 W (0, 0)
      // output: None
      // state: None

      // no-data batch triggered

      // op1 W (0, 15)
      // agg: None
      // output: [0, 5) 1, [5, 10) 1, [10, 15) 1
      // state: [15, 20) 1
      // op2 W (0, 15)
      // output: (5, 1), (10, 1), (15, 1)
      // state: (5, 1), (10, 1), (15, 1)

      CheckNewAnswer((5, 1), (10, 1), (15, 1)),
      assertNumStateRows(Seq(3, 1)),
      assertNumRowsDroppedByWatermark(Seq(0, 0))
    )

    // Similar to the above but add event time. The dedup state will get trimmed.
    val dedupWithEventTime = aggStream
      .withColumn("windowTime", expr("window_time(window)"))
      .withColumn("windowTimeMicros", expr("unix_micros(windowTime)"))
      .dropDuplicates("count", "windowEnd", "windowTime")
      .select(
        $"windowEnd".cast("long").as[Long],
        $"windowTimeMicros".cast("long").as[Long],
        $"count".as[Long])

    testStream(dedupWithEventTime)(
      AddData(inputData, 1, 5, 10, 15),

      // op1 W (0, 0)
      // agg: [0, 5) 1, [5, 10) 1, [10, 15) 1, [15, 20) 1
      // output: None
      // state: [0, 5) 1, [5, 10) 1, [10, 15) 1, [15, 20) 1
      // op2 W (0, 0)
      // output: None
      // state: None

      // no-data batch triggered

      // op1 W (0, 15)
      // agg: None
      // output: [0, 5) 1, [5, 10) 1, [10, 15) 1
      // state: [15, 20) 1
      // op2 W (0, 15)
      // output: (5, 4999999, 1), (10, 9999999, 1), (15, 14999999, 1)
      // state: None - trimmed by watermark

      CheckNewAnswer((5, 4999999, 1), (10, 9999999, 1), (15, 14999999, 1)),
      assertNumStateRows(Seq(0, 1)),
      assertNumRowsDroppedByWatermark(Seq(0, 0))
    )
  }

  test("join with range join on non-time intervals -> window agg, append mode, shouldn't fail") {
    val input1 = MemoryStream[Int]
    val inputDF1 = input1.toDF()
      .withColumnRenamed("value", "value1")
      .withColumn("eventTime1", timestamp_seconds($"value1"))
      .withColumn("v1", timestamp_seconds($"value1"))
      .withWatermark("eventTime1", "0 seconds")

    val input2 = MemoryStream[(Int, Int)]
    val inputDF2 = input2.toDS().toDF("start", "end")
      .withColumn("eventTime2Start", timestamp_seconds($"start"))
      .withColumn("start2", timestamp_seconds($"start"))
      .withColumn("end2", timestamp_seconds($"end"))
      .withWatermark("eventTime2Start", "0 seconds")

    val stream = inputDF1.join(inputDF2,
      expr("v1 >= start2 AND v1 < end2 " +
        "AND eventTime1 = start2"), "inner")
      .groupBy(window($"eventTime1", "5 seconds") as Symbol("window"))
      .agg(count("*") as Symbol("count"))
      .select($"window".getField("start").cast("long").as[Long], $"count".as[Long])

    testStream(stream)(
      AddData(input1, 1, 2, 3, 4),
      AddData(input2, (1, 2), (2, 3), (3, 4), (4, 5)),
      CheckNewAnswer(),
      assertNumStateRows(Seq(1, 0)),
      assertNumRowsDroppedByWatermark(Seq(0, 0))
    )
  }

  test("stream-stream time interval left outer join -> aggregation, append mode") {
    // This test performs stream-stream time interval left outer join against two streams, and
    // applies tumble time window aggregation based on the event time column from the output of
    // stream-stream join.
    val input1 = MemoryStream[(String, Timestamp)]
    val input2 = MemoryStream[(String, Timestamp)]

    val s1 = input1.toDF()
      .toDF("id1", "timestamp1")
      .withWatermark("timestamp1", "0 seconds")
      .as("s1")

    val s2 = input2.toDF()
      .toDF("id2", "timestamp2")
      .withWatermark("timestamp2", "0 seconds")
      .as("s2")

    val s3 = s1.join(s2, expr("s1.id1 = s2.id2 AND (s1.timestamp1 BETWEEN " +
      "s2.timestamp2 - INTERVAL 1 hour AND s2.timestamp2 + INTERVAL 1 hour)"), "leftOuter")

    val agg = s3.groupBy(window($"timestamp1", "10 minutes"))
      .agg(count("*").as("cnt"))
      .selectExpr("CAST(window.start AS STRING) AS window_start",
        "CAST(window.end AS STRING) AS window_end", "cnt")

    // for ease of verification, we change the session timezone to UTC
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      testStream(agg)(
        MultiAddData(
          (input1, Seq(
            ("1", Timestamp.valueOf("2023-01-01 01:00:10")),
            ("2", Timestamp.valueOf("2023-01-01 01:00:30")))
          ),
          (input2, Seq(
            ("1", Timestamp.valueOf("2023-01-01 01:00:20"))))
        ),

        // < data batch >
        // global watermark (0, 0)
        // op1 (join)
        // -- IW (0, 0)
        // -- OW 0
        // -- left state
        // ("1", "2023-01-01 01:00:10", matched=true)
        // ("1", "2023-01-01 01:00:30", matched=false)
        // -- right state
        // ("1", "2023-01-01 01:00:20")
        // -- result
        // ("1", "2023-01-01 01:00:10", "1", "2023-01-01 01:00:20")
        // op2 (aggregation)
        // -- IW (0, 0)
        // -- OW 0
        // -- state row
        // ("2023-01-01 01:00:00", "2023-01-01 01:10:00", 1)
        // -- result
        // None

        // -- watermark calculation
        // watermark in left input: 2023-01-01 01:00:30
        // watermark in right input: 2023-01-01 01:00:20
        // origin watermark: 2023-01-01 01:00:20

        // < no-data batch >
        // global watermark (0, 2023-01-01 01:00:20)
        // op1 (join)
        // -- IW (0, 2023-01-01 01:00:20)
        // -- OW 2023-01-01 00:00:19.999999
        // -- left state
        // ("1", "2023-01-01 01:00:10", matched=true)
        // ("1", "2023-01-01 01:00:30", matched=false)
        // -- right state
        // ("1", "2023-01-01 01:00:20")
        // -- result
        // None
        // op2 (aggregation)
        // -- IW (0, 2023-01-01 00:00:19.999999)
        // -- OW 2023-01-01 00:00:19.999999
        // -- state row
        // ("2023-01-01 01:00:00", "2023-01-01 01:10:00", 1)
        // -- result
        // None
        CheckAnswer(),

        Execute { query =>
          val lastExecution = query.lastExecution
          val joinOperator = lastExecution.executedPlan.collect {
            case j: StreamingSymmetricHashJoinExec => j
          }.head
          val aggSaveOperator = lastExecution.executedPlan.collect {
            case j: StateStoreSaveExec => j
          }.head

          assert(joinOperator.eventTimeWatermarkForLateEvents === Some(0))
          assert(joinOperator.eventTimeWatermarkForEviction ===
            Some(Timestamp.valueOf("2023-01-01 01:00:20").getTime))

          assert(aggSaveOperator.eventTimeWatermarkForLateEvents === Some(0))
          assert(aggSaveOperator.eventTimeWatermarkForEviction ===
            Some(Timestamp.valueOf("2023-01-01 00:00:20").getTime - 1))
        },

        MultiAddData(
          (input1, Seq(("5", Timestamp.valueOf("2023-01-01 01:15:00")))),
          (input2, Seq(("6", Timestamp.valueOf("2023-01-01 01:15:00"))))
        ),

        // < data batch >
        // global watermark (2023-01-01 01:00:20, 2023-01-01 01:00:20)
        // op1 (join)
        // -- IW (2023-01-01 01:00:20, 2023-01-01 01:00:20)
        // -- OW 2023-01-01 00:00:19.999999
        // -- left state
        // ("1", "2023-01-01 01:00:10", matched=true)
        // ("1", "2023-01-01 01:00:30", matched=false)
        // ("5", "2023-01-01 01:15:00", matched=false)
        // -- right state
        // ("1", "2023-01-01 01:00:20")
        // ("6", "2023-01-01 01:15:00")
        // -- result
        // None
        // op2 (aggregation)
        // -- IW (2023-01-01 00:00:19.999999, 2023-01-01 00:00:19.999999)
        // -- OW 2023-01-01 00:00:19.999999
        // -- state row
        // ("2023-01-01 01:00:00", "2023-01-01 01:10:00", 1)
        // -- result
        // None

        // -- watermark calculation
        // watermark in left input: 2023-01-01 01:15:00
        // watermark in right input: 2023-01-01 01:15:00
        // origin watermark: 2023-01-01 01:15:00

        // < no-data batch >
        // global watermark (2023-01-01 01:00:20, 2023-01-01 01:15:00)
        // op1 (join)
        // -- IW (2023-01-01 01:00:20, 2023-01-01 01:15:00)
        // -- OW 2023-01-01 00:14:59.999999
        // -- left state
        // ("1", "2023-01-01 01:00:10", matched=true)
        // ("1", "2023-01-01 01:00:30", matched=false)
        // ("5", "2023-01-01 01:15:00", matched=false)
        // -- right state
        // ("1", "2023-01-01 01:00:20")
        // ("6", "2023-01-01 01:15:00")
        // -- result
        // None
        // op2 (aggregation)
        // -- IW (2023-01-01 00:00:19.999999, 2023-01-01 00:14:59.999999)
        // -- OW 2023-01-01 00:14:59.999999
        // -- state row
        // ("2023-01-01 01:00:00", "2023-01-01 01:10:00", 1)
        // -- result
        // None
        CheckAnswer(),

        Execute { query =>
          val lastExecution = query.lastExecution
          val joinOperator = lastExecution.executedPlan.collect {
            case j: StreamingSymmetricHashJoinExec => j
          }.head
          val aggSaveOperator = lastExecution.executedPlan.collect {
            case j: StateStoreSaveExec => j
          }.head

          assert(joinOperator.eventTimeWatermarkForLateEvents ===
            Some(Timestamp.valueOf("2023-01-01 01:00:20").getTime))
          assert(joinOperator.eventTimeWatermarkForEviction ===
            Some(Timestamp.valueOf("2023-01-01 01:15:00").getTime))

          assert(aggSaveOperator.eventTimeWatermarkForLateEvents ===
            Some(Timestamp.valueOf("2023-01-01 00:00:20").getTime - 1))
          assert(aggSaveOperator.eventTimeWatermarkForEviction ===
            Some(Timestamp.valueOf("2023-01-01 00:15:00").getTime - 1))
        },

        MultiAddData(
          (input1, Seq(
            ("5", Timestamp.valueOf("2023-01-01 02:16:00")))),
          (input2, Seq(
            ("6", Timestamp.valueOf("2023-01-01 02:16:00"))))
        ),

        // < data batch >
        // global watermark (2023-01-01 01:15:00, 2023-01-01 01:15:00)
        // op1 (join)
        // -- IW (2023-01-01 01:15:00, 2023-01-01 01:15:00)
        // -- OW 2023-01-01 00:14:59.999999
        // -- left state
        // ("1", "2023-01-01 01:00:10", matched=true)
        // ("1", "2023-01-01 01:00:30", matched=false)
        // ("5", "2023-01-01 01:15:00", matched=false)
        // ("5", "2023-01-01 02:16:00", matched=false)
        // -- right state
        // ("1", "2023-01-01 01:00:20")
        // ("6", "2023-01-01 01:15:00")
        // ("6", "2023-01-01 02:16:00")
        // -- result
        // None
        // op2 (aggregation)
        // -- IW (2023-01-01 00:14:59.999999, 2023-01-01 00:14:59.999999)
        // -- OW 2023-01-01 00:14:59.999999
        // -- state row
        // ("2023-01-01 01:00:00", "2023-01-01 01:10:00", 1)
        // -- result
        // None

        // -- watermark calculation
        // watermark in left input: 2023-01-01 02:16:00
        // watermark in right input: 2023-01-01 02:16:00
        // origin watermark: 2023-01-01 02:16:00

        // < no-data batch >
        // global watermark (2023-01-01 01:15:00, 2023-01-01 02:16:00)
        // op1 (join)
        // -- IW (2023-01-01 01:15:00, 2023-01-01 02:16:00)
        // -- OW 2023-01-01 01:15:59.999999
        // -- left state
        // ("5", "2023-01-01 02:16:00", matched=false)
        // -- right state
        // ("6", "2023-01-01 02:16:00")
        // -- result
        // ("1", "2023-01-01 01:00:30", null, null)
        // ("5", "2023-01-01 01:15:00", null, null)
        // op2 (aggregation)
        // -- IW (2023-01-01 00:14:59.999999, 2023-01-01 01:15:59.999999)
        // -- OW 2023-01-01 01:15:59.999999
        // -- state row
        // ("2023-01-01 01:10:00", "2023-01-01 01:20:00", 1)
        // -- result
        // ("2023-01-01 01:00:00", "2023-01-01 01:10:00", 2)
        CheckAnswer(
          ("2023-01-01 01:00:00", "2023-01-01 01:10:00", 2)
        ),

        Execute { query =>
          val lastExecution = query.lastExecution
          val joinOperator = lastExecution.executedPlan.collect {
            case j: StreamingSymmetricHashJoinExec => j
          }.head
          val aggSaveOperator = lastExecution.executedPlan.collect {
            case j: StateStoreSaveExec => j
          }.head

          assert(joinOperator.eventTimeWatermarkForLateEvents ===
            Some(Timestamp.valueOf("2023-01-01 01:15:00").getTime))
          assert(joinOperator.eventTimeWatermarkForEviction ===
            Some(Timestamp.valueOf("2023-01-01 02:16:00").getTime))

          assert(aggSaveOperator.eventTimeWatermarkForLateEvents ===
            Some(Timestamp.valueOf("2023-01-01 00:15:00").getTime - 1))
          assert(aggSaveOperator.eventTimeWatermarkForEviction ===
            Some(Timestamp.valueOf("2023-01-01 01:16:00").getTime - 1))
        }
      )
    }
  }

  // This test case simply swaps the left and right from the test case "stream-stream time interval
  // left outer join -> aggregation, append mode". This test case intends to verify the behavior
  // that both event time columns from both inputs are available to use after stream-stream join.
  // For explanation of the behavior, please refer to the test case "stream-stream time interval
  // left outer join -> aggregation, append mode".
  test("stream-stream time interval right outer join -> aggregation, append mode") {
    val input1 = MemoryStream[(String, Timestamp)]
    val input2 = MemoryStream[(String, Timestamp)]

    val s1 = input1.toDF()
      .toDF("id1", "timestamp1")
      .withWatermark("timestamp1", "0 seconds")
      .as("s1")

    val s2 = input2.toDF()
      .toDF("id2", "timestamp2")
      .withWatermark("timestamp2", "0 seconds")
      .as("s2")

    val s3 = s1.join(s2, expr("s1.id1 = s2.id2 AND (s1.timestamp1 BETWEEN " +
      "s2.timestamp2 - INTERVAL 1 hour AND s2.timestamp2 + INTERVAL 1 hour)"), "rightOuter")

    val agg = s3.groupBy(window($"timestamp2", "10 minutes"))
      .agg(count("*").as("cnt"))
      .selectExpr("CAST(window.start AS STRING) AS window_start",
        "CAST(window.end AS STRING) AS window_end", "cnt")

    // for ease of verification, we change the session timezone to UTC
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      testStream(agg)(
        MultiAddData(
          (input2, Seq(
            ("1", Timestamp.valueOf("2023-01-01 01:00:10")),
            ("2", Timestamp.valueOf("2023-01-01 01:00:30")))
          ),
          (input1, Seq(
            ("1", Timestamp.valueOf("2023-01-01 01:00:20"))))
        ),
        CheckAnswer(),

        Execute { query =>
          val lastExecution = query.lastExecution
          val joinOperator = lastExecution.executedPlan.collect {
            case j: StreamingSymmetricHashJoinExec => j
          }.head
          val aggSaveOperator = lastExecution.executedPlan.collect {
            case j: StateStoreSaveExec => j
          }.head

          assert(joinOperator.eventTimeWatermarkForLateEvents === Some(0))
          assert(joinOperator.eventTimeWatermarkForEviction ===
            Some(Timestamp.valueOf("2023-01-01 01:00:20").getTime))

          assert(aggSaveOperator.eventTimeWatermarkForLateEvents === Some(0))
          assert(aggSaveOperator.eventTimeWatermarkForEviction ===
            Some(Timestamp.valueOf("2023-01-01 00:00:20").getTime - 1))
        },

        MultiAddData(
          (input2, Seq(("5", Timestamp.valueOf("2023-01-01 01:15:00")))),
          (input1, Seq(("6", Timestamp.valueOf("2023-01-01 01:15:00"))))
        ),
        CheckAnswer(),

        Execute { query =>
          val lastExecution = query.lastExecution
          val joinOperator = lastExecution.executedPlan.collect {
            case j: StreamingSymmetricHashJoinExec => j
          }.head
          val aggSaveOperator = lastExecution.executedPlan.collect {
            case j: StateStoreSaveExec => j
          }.head

          assert(joinOperator.eventTimeWatermarkForLateEvents ===
            Some(Timestamp.valueOf("2023-01-01 01:00:20").getTime))
          assert(joinOperator.eventTimeWatermarkForEviction ===
            Some(Timestamp.valueOf("2023-01-01 01:15:00").getTime))

          assert(aggSaveOperator.eventTimeWatermarkForLateEvents ===
            Some(Timestamp.valueOf("2023-01-01 00:00:20").getTime - 1))
          assert(aggSaveOperator.eventTimeWatermarkForEviction ===
            Some(Timestamp.valueOf("2023-01-01 00:15:00").getTime - 1))
        },

        MultiAddData(
          (input2, Seq(
            ("5", Timestamp.valueOf("2023-01-01 02:16:00")))),
          (input1, Seq(
            ("6", Timestamp.valueOf("2023-01-01 02:16:00"))))
        ),
        CheckAnswer(
          ("2023-01-01 01:00:00", "2023-01-01 01:10:00", 2)
        ),

        Execute { query =>
          val lastExecution = query.lastExecution
          val joinOperator = lastExecution.executedPlan.collect {
            case j: StreamingSymmetricHashJoinExec => j
          }.head
          val aggSaveOperator = lastExecution.executedPlan.collect {
            case j: StateStoreSaveExec => j
          }.head

          assert(joinOperator.eventTimeWatermarkForLateEvents ===
            Some(Timestamp.valueOf("2023-01-01 01:15:00").getTime))
          assert(joinOperator.eventTimeWatermarkForEviction ===
            Some(Timestamp.valueOf("2023-01-01 02:16:00").getTime))

          assert(aggSaveOperator.eventTimeWatermarkForLateEvents ===
            Some(Timestamp.valueOf("2023-01-01 00:15:00").getTime - 1))
          assert(aggSaveOperator.eventTimeWatermarkForEviction ===
            Some(Timestamp.valueOf("2023-01-01 01:16:00").getTime - 1))
        }
      )
    }
  }

  test("stream-stream time interval join - output watermark for various intervals") {
    def testOutputWatermarkInJoin(
        df: DataFrame,
        input: MemoryStream[(String, Timestamp)],
        expectedOutputWatermark: Long): Unit = {
      testStream(df)(
        // dummy row to trigger execution
        AddData(input, ("1", Timestamp.valueOf("2023-01-01 01:00:10"))),
        CheckAnswer(),
        Execute { query =>
          val lastExecution = query.lastExecution
          val joinOperator = lastExecution.executedPlan.collect {
            case j: StreamingSymmetricHashJoinExec => j
          }.head

          val outputWatermark = joinOperator.produceOutputWatermark(0)
          assert(outputWatermark.get === expectedOutputWatermark)
        }
      )
    }

    val input1 = MemoryStream[(String, Timestamp)]
    val df1 = input1.toDF()
      .selectExpr("_1 as leftId", "_2 as leftEventTime")
      .withWatermark("leftEventTime", "5 minutes")

    val input2 = MemoryStream[(String, Timestamp)]
    val df2 = input2.toDF()
      .selectExpr("_1 as rightId", "_2 as rightEventTime")
      .withWatermark("rightEventTime", "10 minutes")

    val join1 = df1.join(df2,
      expr(
        """
          |leftId = rightId AND leftEventTime BETWEEN
          |  rightEventTime AND rightEventTime + INTERVAL 40 seconds
          |""".stripMargin))

    // right row should wait for additional 40 seconds (+ 1 ms) to be matched with left rows
    testOutputWatermarkInJoin(join1, input1, -40L * 1000 - 1)

    val join2 = df1.join(df2,
      expr(
        """
          |leftId = rightId AND leftEventTime BETWEEN
          |  rightEventTime - INTERVAL 30 seconds AND rightEventTime
          |""".stripMargin))

    // left row should wait for additional 30 seconds (+ 1 ms) to be matched with left rows
    testOutputWatermarkInJoin(join2, input1, -30L * 1000 - 1)

    val join3 = df1.join(df2,
      expr(
        """
          |leftId = rightId AND leftEventTime BETWEEN
          |  rightEventTime - INTERVAL 30 seconds AND rightEventTime + INTERVAL 40 seconds
          |""".stripMargin))

    // left row should wait for additional 30 seconds (+ 1 ms) to be matched with left rows
    // right row should wait for additional 40 seconds (+ 1 ms) to be matched with right rows
    // taking minimum of both criteria - 40 seconds (+ 1 ms)
    testOutputWatermarkInJoin(join3, input1, -40L * 1000 - 1)
  }

  Seq(
    (2, classOf[HDFSBackedStateStoreProvider], false),
    (2, classOf[RocksDBStateStoreProvider], false),
    (3, classOf[RocksDBStateStoreProvider], false),
    (3, classOf[RocksDBStateStoreProvider], true),
    (4, classOf[RocksDBStateStoreProvider], false),
    (4, classOf[RocksDBStateStoreProvider], true)
  ).foreach { case (stateFormatVersion, provider, changelogEnabled) =>
    test("left semi output watermark closes downstream windows across restart: " +
        s"state format=$stateFormatVersion, ${provider.getSimpleName}, " +
        s"changelog=$changelogEnabled") {
      val leftInput = MemoryStream[(Int, Int)]
      val rightInput = MemoryStream[(Int, Int)]
      val left = leftInput.toDF()
        .select($"_1".as("leftKey"), timestamp_seconds($"_2").as("leftTime"))
        .withWatermark("leftTime", "0 seconds")
      val right = rightInput.toDF()
        .select($"_1".as("rightKey"), timestamp_seconds($"_2").as("rightTime"))
        .withWatermark("rightTime", "0 seconds")
      val result = left.join(right, expr(
        "leftKey = rightKey AND leftTime > rightTime - INTERVAL 5 SECONDS AND " +
          "leftTime < rightTime + INTERVAL 30 SECONDS"), "left_semi")
        .groupBy(window($"leftTime", "10 seconds"))
        .count()
        .select($"window.start".cast("long"), $"count")

      withSQLConf(
          SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key -> stateFormatVersion.toString,
          SQLConf.STATE_STORE_PROVIDER_CLASS.key -> provider.getName,
          "spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled" ->
            changelogEnabled.toString,
          SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "true",
          SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
        withTempDir { checkpointDir =>
          // Watermarks below are in seconds and describe the bounds used in each batch.
          // inputW is the join's eviction watermark; leftW/rightW are its state bounds;
          // outputW is the downstream aggregation's eviction watermark.
          // Join rows are (key, event time); aggregation state is [window start, end): count.
          testStream(result)(
            StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
            // Batch 0: inputW=0, leftW=-5, rightW=-30; propagation starts at outputW=0.
            // Join emits (1, 105); aggregation buffers [100, 110): 1.
            MultiAddData(leftInput, (1, 105))(rightInput, (1, 105)),
            CheckNewAnswer(),
            // Batch 1: inputW=105, leftW=100, rightW=75, outputW=100.
            // Join emits (2, 120); aggregation buffers [100, 110): 1 and [120, 130): 1.
            MultiAddData(leftInput, (2, 120))(rightInput, (2, 120)),
            CheckNewAnswer(),
            StopStream,
            StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
            // Batch 2: inputW=120, leftW=115, rightW=90, outputW=115 (after restart).
            // Join emits nothing; aggregation emits [100, 110): 1 and keeps [120, 130): 1.
            AddData(rightInput, (9, 120)),
            CheckNewAnswer((100L, 1L)))
        }
      }
    }
  }

  test("SPARK-49829 time window agg per each source followed by stream-stream join") {
    val inputStream1 = MemoryStream[Long]
    val inputStream2 = MemoryStream[Long]

    val df1 = inputStream1.toDF()
      .selectExpr("value", "timestamp_seconds(value) AS ts")
      .withWatermark("ts", "5 seconds")

    val df2 = inputStream2.toDF()
      .selectExpr("value", "timestamp_seconds(value) AS ts")
      .withWatermark("ts", "5 seconds")

    val df1Window = df1.groupBy(
      window($"ts", "10 seconds")
    ).agg(sum("value").as("sum_df1"))

    val df2Window = df2.groupBy(
      window($"ts", "10 seconds")
    ).agg(sum("value").as("sum_df2"))

    val joined = df1Window.join(df2Window, "window", "inner")
      .selectExpr("CAST(window.end AS long) AS window_end", "sum_df1", "sum_df2")

    // The test verifies the case where both sides produce input as time window (append mode)
    // for stream-stream join having join condition for equality of time window.
    // Inputs are produced into stream-stream join when the time windows are completed, meaning
    // they will be evicted in this batch for stream-stream join as well. (NOTE: join condition
    // does not delay the state watermark in stream-stream join).
    // Before SPARK-49829, left side does not add the input to state store if it's going to evict
    // in this batch, which breaks the match between input from left side and input from right
    // side for this batch.
    testStream(joined)(
      MultiAddData(
        (inputStream1, Seq(1L, 2L, 3L, 4L, 5L)),
        (inputStream2, Seq(5L, 6L, 7L, 8L, 9L))
      ),
      // watermark: 5 - 5 = 0
      CheckNewAnswer(),
      MultiAddData(
        (inputStream1, Seq(11L, 12L, 13L, 14L, 15L)),
        (inputStream2, Seq(15L, 16L, 17L, 18L, 19L))
      ),
      // watermark: 15 - 5 = 10 (windows for [0, 10) are completed)
      // Before SPARK-49829, the test fails because this row is not produced.
      CheckNewAnswer((10L, 15L, 35L)),
      MultiAddData(
        (inputStream1, Seq(100L)),
        (inputStream2, Seq(101L))
      ),
      // watermark: 100 - 5 = 95 (windows for [0, 20) are completed)
      CheckNewAnswer((20L, 65L, 85L))
    )
  }

  testWithAppendAndUpdate("dedup on both sides -> stream-stream inner join") { outputMode =>
    val input1 = MemoryStream[Int]
    val inputDF1 = input1.toDF()
      .select($"value".as("value1"), timestamp_seconds($"value").as("eventTime1"))
      .withWatermark("eventTime1", "10 seconds")
      .dropDuplicates("value1", "eventTime1")

    val input2 = MemoryStream[Int]
    val inputDF2 = input2.toDF()
      .select($"value".as("value2"), timestamp_seconds($"value").as("eventTime2"))
      .withWatermark("eventTime2", "10 seconds")
      .dropDuplicates("value2", "eventTime2")

    val stream = inputDF1.join(inputDF2, expr("eventTime1 = eventTime2"), "inner")
      .select($"value1", $"value2")

    testStream(stream, outputMode)(
      MultiAddData(input1, 1, 2, 3, 1)(input2, 1, 2, 3, 2),
      CheckNewAnswer((1, 1), (2, 2), (3, 3)),

      MultiAddData(input1, 1, 2, 4)(input2, 2, 3, 4),
      CheckNewAnswer((4, 4))
    )
  }

  test("stream-stream inner join -> window agg, update mode") {
    val input1 = MemoryStream[Int]
    val inputDF1 = input1.toDF()
      .select($"value".as("value1"), timestamp_seconds($"value").as("eventTime1"))
      .withWatermark("eventTime1", "0 seconds")

    val input2 = MemoryStream[Int]
    val inputDF2 = input2.toDF()
      .select($"value".as("value2"), timestamp_seconds($"value").as("eventTime2"))
      .withWatermark("eventTime2", "0 seconds")

    val stream = inputDF1.join(inputDF2, expr("eventTime1 = eventTime2"), "inner")
      .groupBy(window($"eventTime1", "5 seconds").as("window"))
      .agg(count("*").as("count"))
      .select($"window".getField("start").cast("long").as[Long], $"count".as[Long])

    testStream(stream, OutputMode.Update())(
      MultiAddData(input1, 1, 2)(input2, 1, 2),
      // join output: (1, 1), (2, 2)
      // agg: [0, 5) count = 2
      CheckNewAnswer((0, 2)),

      // Add more data to the same window [0, 5)
      MultiAddData(input1, 3, 4)(input2, 3, 4),
      // join output: (3, 3), (4, 4)
      // agg: [0, 5) count = 2 + 2 = 4
      // Update mode re-emits the window with updated count
      CheckNewAnswer((0, 4)),

      MultiAddData(input1, 5 to 8: _*)(input2, 5 to 8: _*),
      // join output: (5, 5), (6, 6), (7, 7), (8, 8)
      // agg: [5, 10) count = 4
      // Only the new/updated window is emitted
      CheckNewAnswer((5, 4))
    )
  }

  private def assertNumStateRows(numTotalRows: Seq[Long]): AssertOnQuery = AssertOnQuery { q =>
    q.processAllAvailable()
    val progressWithData = q.recentProgress.lastOption.get
    val stateOperators = progressWithData.stateOperators
    assert(stateOperators.length === numTotalRows.size)
    assert(stateOperators.map(_.numRowsTotal).toSeq === numTotalRows)
    true
  }

  private def assertNumRowsDroppedByWatermark(
      numRowsDroppedByWatermark: Seq[Long]): AssertOnQuery = AssertOnQuery { q =>
    q.processAllAvailable()
    val progressWithData = q.recentProgress.filterNot { p =>
      // filter out batches which are falling into one of types:
      // 1) doesn't execute the batch run
      // 2) empty input batch
      p.numInputRows == 0
    }.lastOption.get
    val stateOperators = progressWithData.stateOperators
    assert(stateOperators.length === numRowsDroppedByWatermark.size)
    assert(stateOperators.map(_.numRowsDroppedByWatermark).toSeq === numRowsDroppedByWatermark)
    true
  }
}
