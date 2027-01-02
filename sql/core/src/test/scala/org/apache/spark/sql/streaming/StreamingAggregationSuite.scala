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
import java.util.{Locale, TimeZone, UUID}

import scala.annotation.tailrec

import org.scalatest.Assertions

import org.apache.spark.{SparkEnv, SparkException, SparkUnsupportedOperationException}
import org.apache.spark.rdd.BlockRDD
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.plans.logical.Aggregate
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, SinglePartition}
import org.apache.spark.sql.catalyst.util.DateTimeConstants._
import org.apache.spark.sql.classic.{DataFrame, Dataset, SparkSession}
import org.apache.spark.sql.execution.{SparkPlan, UnaryExecNode}
import org.apache.spark.sql.execution.exchange.Exchange
import org.apache.spark.sql.execution.python.PythonSQLMetrics
import org.apache.spark.sql.execution.streaming._
import org.apache.spark.sql.execution.streaming.operators.stateful.{StateStoreRestoreExec, StateStoreSaveExec, StreamingAggregationStateManager, StreamingGlobalLimitExec}
import org.apache.spark.sql.execution.streaming.runtime.{LongOffset, MemoryStream, StreamExecution}
import org.apache.spark.sql.execution.streaming.sources.MemorySink
import org.apache.spark.sql.execution.streaming.state.{StateStore, StateStoreValueSchemaNotCompatible}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.OutputMode._
import org.apache.spark.sql.streaming.util.{MockSourceProvider, StreamManualClock}
import org.apache.spark.sql.types.{StructType, TimestampType}
import org.apache.spark.storage.{BlockId, StorageLevel, TestBlockId}
import org.apache.spark.tags.SlowSQLTest
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.Utils

object FailureSingleton {
  var firstTime = true
}

@SlowSQLTest
class StreamingAggregationSuite extends StateStoreMetricsTest with Assertions {

  import testImplicits._

  def executeFuncWithStateVersionSQLConf(
      stateVersion: Int,
      confPairs: Seq[(String, String)],
      func: => Any): Unit = {
    withSQLConf(confPairs ++
      Seq(SQLConf.STREAMING_AGGREGATION_STATE_FORMAT_VERSION.key -> stateVersion.toString): _*) {
      func
    }
  }

  def testWithAllStateVersions(name: String, confPairs: (String, String)*)
                              (func: => Any): Unit = {
    for (version <- StreamingAggregationStateManager.supportedVersions) {
      test(s"$name - state format version $version") {
        executeFuncWithStateVersionSQLConf(version, confPairs, func)
      }
    }
  }

  def testQuietlyWithAllStateVersions(name: String, confPairs: (String, String)*)
                                     (func: => Any): Unit = {
    for (version <- StreamingAggregationStateManager.supportedVersions) {
      testQuietly(s"$name - state format version $version") {
        executeFuncWithStateVersionSQLConf(version, confPairs, func)
      }
    }
  }

  testWithAllStateVersions("simple count, update mode") {
    val inputData = MemoryStream[Int]

    val aggregated =
      inputData.toDF()
        .groupBy($"value")
        .agg(count("*"))
        .as[(Int, Long)]

    testStream(aggregated, Update)(
      AddData(inputData, 3),
      CheckLastBatch((3, 1)),
      AddData(inputData, 3, 2),
      CheckLastBatch((3, 2), (2, 1)),
      StopStream,
      StartStream(),
      AddData(inputData, 3, 2, 1),
      CheckLastBatch((3, 3), (2, 2), (1, 1)),
      // By default we run in new tuple mode.
      AddData(inputData, 4, 4, 4, 4),
      CheckLastBatch((4, 4))
    )
  }

  test("UUID checkpoint recovery for grouping keys and first values") {
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.STREAMING_STATE_STORE_ENCODING_FORMAT.key -> "unsaferow",
        SQLConf.STREAMING_AGGREGATION_STATE_FORMAT_VERSION.key -> "2",
        SQLConf.STATE_SCHEMA_CHECK_ENABLED.key -> "true") {
      val input = MemoryStream[(UUID, String)]
      val grouped = input.toDS().toDF("key", "raw").groupBy($"key")
      val result = grouped.agg(count("*"), first($"raw".cast("uuid")))
      val a = new UUID(Long.MinValue, 1L)
      val b = new UUID(Long.MinValue, 2L)
      val nil = new UUID(0L, 0L)

      withTempDir { dir =>
        val start = StartStream(checkpointLocation = dir.getAbsolutePath)
        // One row per key per batch makes first deterministic, including a saved null.
        testStream(result, Complete)(
          start,
          AddData(input, (a, b.toString), (b, null), (null, nil.toString)),
          CheckAnswer(Row(a, 1L, b), Row(b, 1L, null), Row(null, 1L, nil)))

        // testStream unloads the stores. Discard batch 0 so replay cannot rebuild the counts.
        input.commit(LongOffset(0L))
        testStream(result, Complete)(
          start,
          AddData(input, (a, nil.toString), (b, a.toString), (nil, a.toString)),
          CheckAnswer(Row(a, 2L, b), Row(b, 2L, null), Row(null, 1L, nil), Row(nil, 1L, a)))

        val binary = grouped.agg(count("*"), first(expr("unhex(replace(raw, '-', ''))")))
        testStream(binary, Complete)(
          start,
          AddData(input, (a, b.toString)),
          ExpectFailure[StateStoreValueSchemaNotCompatible]())
      }
    }
  }

  test("UUID checkpoint recovery for a struct key and an array value") {
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.STREAMING_STATE_STORE_ENCODING_FORMAT.key -> "unsaferow",
        SQLConf.STREAMING_AGGREGATION_STATE_FORMAT_VERSION.key -> "2",
        SQLConf.STATE_SCHEMA_CHECK_ENABLED.key -> "true") {
      val input = MemoryStream[(UUID, UUID)]
      val result = input.toDS().toDF("key", "id")
        .groupBy(struct(lit(7), $"key"))
        .agg(count("*"), first(array($"id", lit(null), $"id")))
      val a = new UUID(Long.MinValue, 1L)
      val b = new UUID(0L, 1L)

      withTempDir { dir =>
        val start = StartStream(checkpointLocation = dir.getAbsolutePath)
        testStream(result, Complete)(
          start,
          AddData(input, (a, b), (null, a)),
          CheckAnswer(
            Row(Row(7, a), 1L, Seq(b, null, b)),
            Row(Row(7, null), 1L, Seq(a, null, a))))

        // Only the checkpoint can supply the arrays saved in the first batch.
        input.commit(LongOffset(0L))
        testStream(result, Complete)(
          start,
          AddData(input, (a, a), (null, b)),
          CheckAnswer(
            Row(Row(7, a), 2L, Seq(b, null, b)),
            Row(Row(7, null), 2L, Seq(a, null, a))))
      }
    }
  }

  testWithAllStateVersions("approximate percentiles preserve existing streaming checkpoints") {
    withTempDir { checkpointDir =>
      val inputData = MemoryStream[(Int, Int)]
      val aggregated = inputData.toDF()
        .groupBy($"_1")
        .agg(
          expr("percentile_approx(_2, 0.5)").as("p50"),
          expr("percentile_approx(_2, 0.9)").as("p90"))
        .as[(Int, Int, Int)]

      // Create the two-digest checkpoint used before percentile fusion was introduced.
      testStream(aggregated, Update)(
        StartStream(
          checkpointLocation = checkpointDir.getAbsolutePath,
          additionalConfs = Map(
            SQLConf.COMBINE_APPROXIMATE_PERCENTILES_ENABLED.key -> "false")),
        AddData(inputData, (0, 1), (0, 2), (0, 3)),
        CheckLastBatch((0, 2, 3)),
        StopStream)

      // Restart with percentile fusion enabled to verify the existing checkpoint stays valid.
      testStream(aggregated, Update)(
        StartStream(
          checkpointLocation = checkpointDir.getAbsolutePath,
          additionalConfs = Map(
            SQLConf.COMBINE_APPROXIMATE_PERCENTILES_ENABLED.key -> "true")),
        AddData(inputData, (0, 4)),
        CheckLastBatch((0, 2, 4)),
        StopStream)
    }
  }

  testWithAllStateVersions("count distinct") {
    val inputData = MemoryStream[(Int, Seq[Int])]

    val aggregated =
      inputData.toDF()
        .select($"*", explode($"_2") as Symbol("value"))
        .groupBy($"_1")
        .agg(size(collect_set($"value")))
        .as[(Int, Int)]

    testStream(aggregated, Update)(
      AddData(inputData, (1, Seq(1, 2))),
      CheckLastBatch((1, 2))
    )
  }

  testWithAllStateVersions("simple count, complete mode") {
    val inputData = MemoryStream[Int]

    val aggregated =
      inputData.toDF()
        .groupBy($"value")
        .agg(count("*"))
        .as[(Int, Long)]

    testStream(aggregated, Complete)(
      AddData(inputData, 3),
      CheckLastBatch((3, 1)),
      AddData(inputData, 2),
      CheckLastBatch((3, 1), (2, 1)),
      StopStream,
      StartStream(),
      AddData(inputData, 3, 2, 1),
      CheckLastBatch((3, 2), (2, 2), (1, 1)),
      AddData(inputData, 4, 4, 4, 4),
      CheckLastBatch((4, 4), (3, 2), (2, 2), (1, 1))
    )
  }

  testWithAllStateVersions("simple count, append mode") {
    val inputData = MemoryStream[Int]

    val aggregated =
      inputData.toDF()
        .groupBy($"value")
        .agg(count("*"))
        .as[(Int, Long)]

    val e = intercept[AnalysisException] {
      testStream(aggregated, Append)()
    }
    Seq("append", "not supported").foreach { m =>
      assert(e.getMessage.toLowerCase(Locale.ROOT).contains(m.toLowerCase(Locale.ROOT)))
    }
  }

  testWithAllStateVersions("sort after aggregate in complete mode") {
    val inputData = MemoryStream[Int]

    val aggregated =
      inputData.toDF()
        .groupBy($"value")
        .agg(count("*"))
        .toDF("value", "count")
        .orderBy($"count".desc)
        .as[(Int, Long)]

    testStream(aggregated, Complete)(
      AddData(inputData, 3),
      CheckLastBatch(isSorted = true, (3, 1)),
      AddData(inputData, 2, 3),
      CheckLastBatch(isSorted = true, (3, 2), (2, 1)),
      StopStream,
      StartStream(),
      AddData(inputData, 3, 2, 1),
      CheckLastBatch(isSorted = true, (3, 3), (2, 2), (1, 1)),
      AddData(inputData, 4, 4, 4, 4),
      CheckLastBatch(isSorted = true, (4, 4), (3, 3), (2, 2), (1, 1))
    )
  }

  testWithAllStateVersions("state metrics - append mode") {
    val inputData = MemoryStream[Int]
    val aggWithWatermark = inputData.toDF()
      .withColumn("eventTime", timestamp_seconds($"value"))
      .withWatermark("eventTime", "10 seconds")
      .groupBy(window($"eventTime", "5 seconds") as Symbol("window"))
      .agg(count("*") as Symbol("count"))
      .select($"window".getField("start").cast("long").as[Long], $"count".as[Long])

    implicit class RichStreamExecution(query: StreamExecution) {
      // this could be either empty row batch or actual batch
      def stateNodes: Seq[SparkPlan] = {
        query.lastExecution.executedPlan.collect {
          case p if p.isInstanceOf[StateStoreSaveExec] => p
        }
      }

      // Pick the latest progress that actually ran a batch
      def lastExecutedBatch: StreamingQueryProgress = {
        query.recentProgress.filter(_.durationMs.containsKey("addBatch")).last
      }

      def stateOperatorProgresses: Seq[StateOperatorProgress] = {
        lastExecutedBatch.stateOperators.toImmutableArraySeq
      }
    }

    val clock = new StreamManualClock()

    testStream(aggWithWatermark)(
      // batchId 0
      AddData(inputData, 15),
      StartStream(Trigger.ProcessingTime("interval 1 second"), clock),
      CheckAnswer(), // watermark = 0
      AssertOnQuery { _.stateNodes.size === 1 },
      AssertOnQuery { _.stateNodes.head.metrics("numOutputRows").value === 0 },
      AssertOnQuery { _.stateOperatorProgresses.head.numRowsUpdated === 1 },
      AssertOnQuery { _.stateOperatorProgresses.head.numRowsTotal === 1 },
      AssertOnQuery { _.lastExecutedBatch.sink.numOutputRows == 0 },

      // batchId 1 without data
      AdvanceManualClock(1000L), // watermark = 5
      Execute { q =>             // wait for the no data batch to complete
        eventually(timeout(streamingTimeout)) { assert(q.lastProgress.batchId === 1) }
      },
      CheckAnswer(),
      AssertOnQuery { _.stateNodes.head.metrics("numOutputRows").value === 0 },
      AssertOnQuery { _.stateOperatorProgresses.head.numRowsUpdated === 0 },
      AssertOnQuery { _.stateOperatorProgresses.head.numRowsTotal === 1 },
      AssertOnQuery { _.lastExecutedBatch.sink.numOutputRows == 0 },

      // batchId 2 with data
      AddData(inputData, 10, 12, 14),
      AdvanceManualClock(1000L), // watermark = 5
      CheckAnswer(),
      AssertOnQuery { _.stateNodes.head.metrics("numOutputRows").value === 0 },
      AssertOnQuery { _.stateOperatorProgresses.head.numRowsUpdated === 1 },
      AssertOnQuery { _.stateOperatorProgresses.head.numRowsTotal === 2 },
      AssertOnQuery { _.lastExecutedBatch.sink.numOutputRows == 0 },

      // batchId 3 with data
      AddData(inputData, 25),
      AdvanceManualClock(1000L), // watermark = 5
      CheckAnswer(),
      AssertOnQuery { _.stateNodes.head.metrics("numOutputRows").value === 0 },
      AssertOnQuery { _.stateOperatorProgresses.head.numRowsUpdated === 1 },
      AssertOnQuery { _.stateOperatorProgresses.head.numRowsTotal === 3 },
      AssertOnQuery { _.lastExecutedBatch.sink.numOutputRows == 0 },

      // batchId 4 without data
      AdvanceManualClock(1000L), // watermark = 15
      Execute { q =>             // wait for the no data batch to complete
        eventually(timeout(streamingTimeout)) { assert(q.lastProgress.batchId === 4) }
      },
      CheckAnswer((10, 3)),
      AssertOnQuery { _.stateNodes.head.metrics("numOutputRows").value === 1 },
      AssertOnQuery { _.stateOperatorProgresses.head.numRowsUpdated === 0 },
      AssertOnQuery { _.stateOperatorProgresses.head.numRowsTotal === 2 },
      AssertOnQuery { _.lastExecutedBatch.sink.numOutputRows == 1 }
    )
  }

  testWithAllStateVersions("state metrics - update/complete mode") {
    val inputData = MemoryStream[Int]

    val aggregated =
      inputData.toDS()
        .flatMap(x => Seq(x, x + 1))
        .toDF("value")
        .groupBy($"value")
        .agg(count("*"))
        .as[(Int, Long)]

    implicit class RichStreamExecution(query: StreamExecution) {
      def stateNodes: Seq[SparkPlan] = {
        query.lastExecution.executedPlan.collect {
          case p if p.isInstanceOf[StateStoreSaveExec] => p
        }
      }
    }

    // Test with Update mode
    testStream(aggregated, Update)(
      AddData(inputData, 1),
      CheckLastBatch((1, 1), (2, 1)),
      AssertOnQuery { _.stateNodes.size === 1 },
      AssertOnQuery { _.stateNodes.head.metrics("numOutputRows").value === 2 },
      AssertOnQuery { _.stateNodes.head.metrics("numUpdatedStateRows").value === 2 },
      AssertOnQuery { _.stateNodes.head.metrics("numTotalStateRows").value === 2 },
      AddData(inputData, 2, 3),
      CheckLastBatch((2, 2), (3, 2), (4, 1)),
      AssertOnQuery { _.stateNodes.size === 1 },
      AssertOnQuery { _.stateNodes.head.metrics("numOutputRows").value === 3 },
      AssertOnQuery { _.stateNodes.head.metrics("numUpdatedStateRows").value === 3 },
      AssertOnQuery { _.stateNodes.head.metrics("numTotalStateRows").value === 4 }
    )

    // Test with Complete mode
    inputData.reset()
    testStream(aggregated, Complete)(
      AddData(inputData, 1),
      CheckLastBatch((1, 1), (2, 1)),
      AssertOnQuery { _.stateNodes.size === 1 },
      AssertOnQuery { _.stateNodes.head.metrics("numOutputRows").value === 2 },
      AssertOnQuery { _.stateNodes.head.metrics("numUpdatedStateRows").value === 2 },
      AssertOnQuery { _.stateNodes.head.metrics("numTotalStateRows").value === 2 },
      AddData(inputData, 2, 3),
      CheckLastBatch((1, 1), (2, 2), (3, 2), (4, 1)),
      AssertOnQuery { _.stateNodes.size === 1 },
      AssertOnQuery { _.stateNodes.head.metrics("numOutputRows").value === 4 },
      AssertOnQuery { _.stateNodes.head.metrics("numUpdatedStateRows").value === 3 },
      AssertOnQuery { _.stateNodes.head.metrics("numTotalStateRows").value === 4 }
    )
  }

  testWithAllStateVersions("multiple keys") {
    val inputData = MemoryStream[Int]

    val aggregated =
      inputData.toDF()
        .groupBy($"value", $"value" + 1)
        .agg(count("*"))
        .as[(Int, Int, Long)]

    testStream(aggregated, Update)(
      AddData(inputData, 1, 2),
      CheckLastBatch((1, 2, 1), (2, 3, 1)),
      AddData(inputData, 1, 2),
      CheckLastBatch((1, 2, 2), (2, 3, 2))
    )
  }

  testWithAllStateVersions("SPARK-29438: ensure UNION doesn't lead streaming aggregation to use" +
    " shifted partition IDs") {
    def constructUnionDf(desiredPartitionsForInput1: Int)
      : (MemoryStream[Int], MemoryStream[Int], DataFrame) = {
      val input1 = MemoryStream[Int](spark, desiredPartitionsForInput1)
      val input2 = MemoryStream[Int]
      val df1 = input1.toDF()
        .select($"value", $"value" + 1)
      val df2 = input2.toDF()
        .groupBy($"value")
        .agg(count("*"))

      // Unioned DF would have columns as (Int, Int)
      (input1, input2, df1.union(df2))
    }

    withTempDir { checkpointDir =>
      val (input1, input2, unionDf) = constructUnionDf(2)
      testStream(unionDf, Update)(
        StartStream(checkpointLocation = checkpointDir.getAbsolutePath),
        MultiAddData(input1, 11, 12)(input2, 21, 22),
        CheckNewAnswer(Row(11, 12), Row(12, 13), Row(21, 1), Row(22, 1)),
        StopStream
      )

      // We're restoring the query with different number of partitions in left side of UNION,
      // which may lead right side of union to have mismatched partition IDs (e.g. if it relies on
      // TaskContext.partitionId()). This test will verify streaming aggregation doesn't have
      // such issue.

      val (newInput1, newInput2, newUnionDf) = constructUnionDf(3)

      newInput1.addData(11, 12)
      newInput2.addData(21, 22)

      testStream(newUnionDf, Update)(
        StartStream(checkpointLocation = checkpointDir.getAbsolutePath),
        MultiAddData(newInput1, 13, 14)(newInput2, 22, 23),
        CheckNewAnswer(Row(13, 14), Row(14, 15), Row(22, 2), Row(23, 1))
      )
    }
  }

  testQuietlyWithAllStateVersions("midbatch failure") {
    val inputData = MemoryStream[Int]
    FailureSingleton.firstTime = true
    val aggregated =
      inputData.toDS()
          .map { i =>
            if (i == 4 && FailureSingleton.firstTime) {
              FailureSingleton.firstTime = false
              sys.error("injected failure")
            }

            i
          }
          .groupBy($"value")
          .agg(count("*"))
          .as[(Int, Long)]

    testStream(aggregated, Update)(
      StartStream(),
      AddData(inputData, 1, 2, 3, 4),
      ExpectFailure[SparkException](),
      StartStream(),
      CheckLastBatch((1, 1), (2, 1), (3, 1), (4, 1))
    )
  }

  testWithAllStateVersions("prune results by current_time or localtimestamp, complete mode") {
    import testImplicits._
    val inputDataOne = MemoryStream[Long]
    val aggregatedOne =
      inputDataOne.toDF()
        .groupBy($"value")
        .agg(count("*"))
        .where($"value" >= current_timestamp().cast("long") - 10L)
    val inputDataTwo = MemoryStream[Long]
    val aggregatedTwo =
      inputDataTwo.toDF()
        .groupBy($"value")
        .agg(count("*"))
        .where($"value" >= localtimestamp().cast(TimestampType).cast("long") - 10L)

    Seq((inputDataOne, aggregatedOne), (inputDataTwo, aggregatedTwo)).foreach { x =>
      val inputData = x._1
      val aggregated = x._2
      val clock = new StreamManualClock
      testStream(aggregated, Complete)(
        StartStream(Trigger.ProcessingTime("10 seconds"), triggerClock = clock),

        // advance clock to 10 seconds, all keys retained
        AddData(inputData, 0L, 5L, 5L, 10L),
        AdvanceManualClock(10 * 1000),
        CheckLastBatch((0L, 1), (5L, 2), (10L, 1)),

        // advance clock to 20 seconds, should retain keys >= 10
        AddData(inputData, 15L, 15L, 20L),
        AdvanceManualClock(10 * 1000),
        CheckLastBatch((10L, 1), (15L, 2), (20L, 1)),

        // advance clock to 30 seconds, should retain keys >= 20
        AddData(inputData, 0L, 85L),
        AdvanceManualClock(10 * 1000),
        CheckLastBatch((20L, 1), (85L, 1)),

        // bounce stream and ensure correct batch timestamp is used
        // i.e., we don't take it from the clock, which is at 90 seconds.
        StopStream,
        AssertOnQuery { q => // clear the sink
          q.sink.asInstanceOf[MemorySink].clear()
          q.commitLog.purge(3)
          // advance by a minute i.e., 90 seconds total
          clock.advance(60 * 1000L)
          true
        },
        StartStream(Trigger.ProcessingTime("10 seconds"), triggerClock = clock),
        // The commit log blown, causing the last batch to re-run
        CheckLastBatch((20L, 1), (85L, 1)),
        AssertOnQuery { q =>
          clock.getTimeMillis() == 90000L
        },

        // advance clock to 100 seconds, should retain keys >= 90
        AddData(inputData, 85L, 90L, 100L, 105L),
        AdvanceManualClock(10 * 1000),
        CheckLastBatch((90L, 1), (100L, 1), (105L, 1))
      )
    }
  }

  testWithAllStateVersions("prune results by current_date, complete mode") {
    import testImplicits._
    val clock = new StreamManualClock
    val tz = TimeZone.getDefault.getID
    val inputData = MemoryStream[Long]
    val aggregated =
      inputData.toDF()
        .select(to_utc_timestamp(from_unixtime($"value" * SECONDS_PER_DAY), tz))
        .toDF("value")
        .groupBy($"value")
        .agg(count("*"))
        .where($"value".cast("date") >= date_sub(current_date(), 10))
        .select(($"value".cast("long") / SECONDS_PER_DAY).cast("long"), $"count(1)")
    testStream(aggregated, Complete)(
      StartStream(Trigger.ProcessingTime("10 day"), triggerClock = clock),
      // advance clock to 10 days, should retain all keys
      AddData(inputData, 0L, 5L, 5L, 10L),
      AdvanceManualClock(MILLIS_PER_DAY * 10),
      CheckLastBatch((0L, 1), (5L, 2), (10L, 1)),
      // advance clock to 20 days, should retain keys >= 10
      AddData(inputData, 15L, 15L, 20L),
      AdvanceManualClock(MILLIS_PER_DAY * 10),
      CheckLastBatch((10L, 1), (15L, 2), (20L, 1)),
      // advance clock to 30 days, should retain keys >= 20
      AddData(inputData, 85L),
      AdvanceManualClock(MILLIS_PER_DAY * 10),
      CheckLastBatch((20L, 1), (85L, 1)),

      // bounce stream and ensure correct batch timestamp is used
      // i.e., we don't take it from the clock, which is at 90 days.
      StopStream,
      AssertOnQuery { q => // clear the sink
        q.sink.asInstanceOf[MemorySink].clear()
        q.commitLog.purge(3)
        // advance by 60 days i.e., 90 days total
        clock.advance(MILLIS_PER_DAY * 60)
        true
      },
      StartStream(Trigger.ProcessingTime("10 day"), triggerClock = clock),
      // Commit log blown, causing a re-run of the last batch
      CheckLastBatch((20L, 1), (85L, 1)),

      // advance clock to 100 days, should retain keys >= 90
      AddData(inputData, 85L, 90L, 100L, 105L),
      AdvanceManualClock(MILLIS_PER_DAY * 10),
      CheckLastBatch((90L, 1), (100L, 1), (105L, 1))
    )
  }

  testWithAllStateVersions("SPARK-19690: do not convert batch aggregation in streaming query " +
    "to streaming") {
    val streamInput = MemoryStream[Int]
    val batchDF = Seq(1, 2, 3, 4, 5)
        .toDF("value")
        .withColumn("parity", $"value" % 2)
        .groupBy($"parity")
        .agg(count("*") as Symbol("joinValue"))
    val joinDF = streamInput
        .toDF()
        .join(batchDF, $"value" === $"parity")

    // make sure we're planning an aggregate in the first place
    assert(batchDF.queryExecution.optimizedPlan match { case _: Aggregate => true })

    testStream(joinDF, Append)(
      AddData(streamInput, 0, 1, 2, 3),
      CheckLastBatch((0, 0, 2), (1, 1, 3)),
      AddData(streamInput, 0, 1, 2, 3),
      CheckLastBatch((0, 0, 2), (1, 1, 3)))
  }

  /**
   * This method verifies certain properties in the SparkPlan of a streaming aggregation.
   * First of all, it checks that the child of a `StateStoreRestoreExec` creates the desired
   * data distribution, where the child is a `HashAggregateExec` which already provides
   * the expected data distribution.
   *
   * The second thing it checks that the child provides the expected number of partitions.
   *
   * The third thing it checks that we don't add an unnecessary shuffle in-between
   * `StateStoreRestoreExec` and `StateStoreSaveExec`.
   */
  private def checkAggregationChain(
      se: StreamExecution,
      expectedPartition: Int): Boolean = {
    val executedPlan = se.lastExecution.executedPlan
    val restore = executedPlan
      .collect { case ss: StateStoreRestoreExec => ss }
      .head
    restore.child match {
      case node: UnaryExecNode =>
        node.outputPartitioning match {
          case HashPartitioning(_, numPartitions) =>
            assert(numPartitions === expectedPartition,
              "Didn't get the expected number of partitions.")

            // below case should only applied to no grouping key which leads to AllTuples
          case SinglePartition if expectedPartition == 1 => // OK

          case p =>
            fail("Expected a hash partitioning for child output partitioning, but has " +
              s"$p instead.")
        }

      case _ => fail("Expected no shuffling")
    }
    var reachedRestore = false
    // Check that there should be no exchanges after `StateStoreRestoreExec`
    executedPlan.foreachUp { p =>
      if (reachedRestore) {
        assert(!p.isInstanceOf[Exchange], "There should be no further exchanges")
      } else {
        reachedRestore = p.isInstanceOf[StateStoreRestoreExec]
      }
    }
    true
  }

  testWithAllStateVersions("SPARK-21977: coalesce(1) with 0 partition RDD should be " +
    "repartitioned to 1") {
    val inputSource = new BlockRDDBackedSource(spark)
    MockSourceProvider.withMockSources(inputSource) {
      // `coalesce(1)` changes the partitioning of data to `SinglePartition` which by default
      // satisfies the required distributions of all aggregations. Therefore in our SparkPlan, we
      // don't have any shuffling. However, `coalesce(1)` only guarantees that the RDD has at most 1
      // partition. Which means that if we have an input RDD with 0 partitions, nothing gets
      // executed. Therefore the StateStore's don't save any delta files for a given trigger. This
      // then leads to `FileNotFoundException`s in the subsequent batch.
      // This isn't the only problem though. Once we introduce a shuffle before
      // `StateStoreRestoreExec`, the input to the operator is an empty iterator. When performing
      // `groupBy().agg(...)`, `HashAggregateExec` returns a `0` value for all aggregations. If
      // we fail to restore the previous state in `StateStoreRestoreExec`, we save the 0 value in
      // `StateStoreSaveExec` losing all previous state.
      val aggregated: Dataset[Long] =
        spark.readStream.format((new MockSourceProvider).getClass.getCanonicalName)
        .load().coalesce(1).groupBy().count().as[Long]

      testStream(aggregated, Complete())(
        AddBlockData(inputSource, Seq(1)),
        CheckLastBatch(1),
        AssertOnQuery("Verify no shuffling") { se =>
          checkAggregationChain(se, 1)
        },
        AddBlockData(inputSource), // create an empty trigger
        CheckLastBatch(1),
        AssertOnQuery("Verify that no exchange is required") { se =>
          checkAggregationChain(se, 1)
        },
        AddBlockData(inputSource, Seq(2, 3)),
        CheckLastBatch(3),
        AddBlockData(inputSource),
        CheckLastBatch(3),
        StopStream
      )
    }
  }

  testWithAllStateVersions("SPARK-21977: coalesce(1) with aggregation should still be " +
    "repartitioned when it has non-empty grouping keys") {
    val inputSource = new BlockRDDBackedSource(spark)
    MockSourceProvider.withMockSources(inputSource) {
      withTempDir { tempDir =>

        // `coalesce(1)` changes the partitioning of data to `SinglePartition` which by default
        // satisfies the required distributions of all aggregations. However, when we have
        // non-empty grouping keys, in streaming, we must repartition to
        // `spark.sql.shuffle.partitions`, otherwise only a single StateStore is used to process
        // all keys. This may be fine, however, if the user removes the coalesce(1) or changes to
        // a `coalesce(2)` for example, then the default behavior is to shuffle to
        // `spark.sql.shuffle.partitions` many StateStores. When this happens, all StateStore's
        // except 1 will be missing their previous delta files, which causes the stream to fail
        // with FileNotFoundException.
        def createDf(partitions: Int): Dataset[(Long, Long)] = {
          spark.readStream
            .format((new MockSourceProvider).getClass.getCanonicalName)
            .load().coalesce(partitions).groupBy($"a" % 1).count().as[(Long, Long)]
        }

        testStream(createDf(1), Complete())(
          StartStream(checkpointLocation = tempDir.getAbsolutePath),
          AddBlockData(inputSource, Seq(1)),
          CheckLastBatch((0L, 1L)),
          AssertOnQuery("Verify addition of exchange operator") { se =>
            checkAggregationChain(se, spark.sessionState.conf.numShufflePartitions)
          },
          StopStream
        )

        testStream(createDf(2), Complete())(
          StartStream(checkpointLocation = tempDir.getAbsolutePath),
          Execute(se => se.processAllAvailable()),
          AddBlockData(inputSource, Seq(2), Seq(3), Seq(4)),
          CheckLastBatch((0L, 4L)),
          AssertOnQuery("Verify no exchange added") { se =>
            checkAggregationChain(se, spark.sessionState.conf.numShufflePartitions)
          },
          AddBlockData(inputSource),
          CheckLastBatch((0L, 4L)),
          StopStream
        )
      }
    }
  }

  testWithAllStateVersions("SPARK-22230: last should change with new batches") {
    val input = MemoryStream[Int]

    val aggregated = input.toDF().agg(last($"value"))
    testStream(aggregated, OutputMode.Complete())(
      AddData(input, 1, 2, 3),
      CheckLastBatch(3),
      AddData(input, 4, 5, 6),
      CheckLastBatch(6),
      AddData(input),
      CheckLastBatch(6),
      AddData(input, 0),
      CheckLastBatch(0)
    )
  }

  testWithAllStateVersions("SPARK-23004: Ensure that TypedImperativeAggregate functions " +
    "do not throw errors", SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
    // See the JIRA SPARK-23004 for more details. In short, this test reproduces the error
    // by ensuring the following.
    // - A streaming query with a streaming aggregation.
    // - Aggregation function 'collect_list' that is a subclass of TypedImperativeAggregate.
    // - Post shuffle partition has exactly 128 records (i.e. the threshold at which
    //   ObjectHashAggregateExec falls back to sort-based aggregation). This is done by having a
    //   micro-batch with 128 records that shuffle to a single partition.
    // This test throws the exact error reported in SPARK-23004 without the corresponding fix.
    val input = MemoryStream[Int]
    val df = input.toDF().toDF("value")
      .selectExpr("value as group", "value")
      .groupBy("group")
      .agg(collect_list("value"))
    testStream(df, outputMode = OutputMode.Update)(
      AddData(input, (1 to spark.sessionState.conf.objectAggSortBasedFallbackThreshold): _*),
      AssertOnQuery { q =>
        q.processAllAvailable()
        true
      }
    )
  }


  test("simple count, update mode - recovery from checkpoint uses state format version 1") {
    val inputData = MemoryStream[Int]

    val aggregated =
      inputData.toDF()
        .groupBy($"value")
        .agg(count("*"))
        .as[(Int, Long)]

    val resourceUri = this.getClass.getResource(
      "/structured-streaming/checkpoint-version-2.3.1-streaming-aggregate-state-format-1/").toURI

    val checkpointDir = Utils.createTempDir().getCanonicalFile
    // Copy the checkpoint to a temp dir to prevent changes to the original.
    // Not doing this will lead to the test passing on the first run, but fail subsequent runs.
    Utils.copyDirectory(new File(resourceUri), checkpointDir)

    inputData.addData(3)
    inputData.addData(3, 2)

    testStream(aggregated, Update)(
      StartStream(checkpointLocation = checkpointDir.getAbsolutePath,
        additionalConfs = Map(SQLConf.STREAMING_AGGREGATION_STATE_FORMAT_VERSION.key -> "2")),
      /*
        Note: The checkpoint was generated using the following input in Spark version 2.3.1
        AddData(inputData, 3),
        CheckLastBatch((3, 1)),
        AddData(inputData, 3, 2),
        CheckLastBatch((3, 2), (2, 1))
       */

      AddData(inputData, 3, 2, 1),
      CheckLastBatch((3, 3), (2, 2), (1, 1)),

      Execute { query =>
        // Verify state format = 1
        val stateVersions = query.lastExecution.executedPlan.collect {
          case f: StateStoreSaveExec => f.stateFormatVersion
          case f: StateStoreRestoreExec => f.stateFormatVersion
        }
        assert(stateVersions.size == 2)
        assert(stateVersions.forall(_ == 1))
      },

      // By default we run in new tuple mode.
      AddData(inputData, 4, 4, 4, 4),
      CheckLastBatch((4, 4))
    )
  }

  testQuietlyWithAllStateVersions("changing schema of state when restarting query",
    (SQLConf.STATE_STORE_FORMAT_VALIDATION_ENABLED.key, "false"),
    // Since we only do the check in partition 0 and other partitions still may fail with
    // different errors, we change the number of shuffle partitions to 1 to make the test
    // result to be deterministic.
    (SQLConf.SHUFFLE_PARTITIONS.key, "1")) {
    withTempDir { tempDir =>
      val (inputData, aggregated) = prepareTestForChangingSchemaOfState(tempDir)

      // if we don't have verification phase on state schema, modified query would throw NPE with
      // stack trace which end users would not easily understand

      testStream(aggregated, Update())(
        StartStream(checkpointLocation = tempDir.getAbsolutePath),
        AddData(inputData, 21),
        ExpectFailure[StateStoreValueSchemaNotCompatible] { e =>
          val stateSchemaExc = findStateSchemaNotCompatible(e)
          assert(stateSchemaExc.isDefined)
          val msg = stateSchemaExc.get.getMessage
          assert(msg.contains("does not match existing"))
          // other verifications are presented in StateStoreSuite
        }
      )
    }
  }

  testQuietlyWithAllStateVersions("changing schema of state when restarting query -" +
    " schema check off",
    (SQLConf.STATE_SCHEMA_CHECK_ENABLED.key, "false"),
    (SQLConf.STATE_STORE_FORMAT_VALIDATION_ENABLED.key, "false"),
    // Since we only do the check in partition 0 and other partitions still may fail with
    // different errors, we change the number of shuffle partitions to 1 to make the test
    // result to be deterministic.
    (SQLConf.SHUFFLE_PARTITIONS.key, "1")) {
    withTempDir { tempDir =>
      val (inputData, aggregated) = prepareTestForChangingSchemaOfState(tempDir)

      testStream(aggregated, Update())(
        StartStream(checkpointLocation = tempDir.getAbsolutePath),
        AddData(inputData, 21),
        ExpectFailure[SparkException] { e =>
          val stateSchemaExc = findStateSchemaNotCompatible(e)
          // it would bring other error in runtime, but it shouldn't check schema in any way
          assert(stateSchemaExc.isEmpty)
        }
      )
    }
  }

  test("SPARK-35896: metrics in StateOperatorProgress are output correctly") {
    val inputData = MemoryStream[Int]
    val aggregated =
      inputData.toDF()
        .groupBy($"value")
        .agg(count("*"))
        .as[(Int, Long)]

    testStream(aggregated, Update) (
      StartStream(additionalConfs = Map(SQLConf.SHUFFLE_PARTITIONS.key -> "3")),
      AddData(inputData, 3, 2, 1, 3),
      CheckLastBatch((3, 2), (2, 1), (1, 1)),
      Execute { query =>
        val stores = query.lastExecution.executedPlan.collect {
          case store: StateStoreSaveExec => store
        }
        assert(stores.nonEmpty)
        val phaseMetrics = PythonSQLMetrics.pythonPhaseTimingMetricsDesc.keySet ++
          PythonSQLMetrics.pythonPhaseCountMetricsDesc.keySet
        assert(stores.forall(_.metrics.contains("pythonDataSent")))
        assert(stores.forall(_.metrics.keySet.intersect(phaseMetrics).isEmpty))
      },
      assertNumStateRows(
        total = Seq(3), updated = Seq(3), droppedByWatermark = Seq(0), removed = Some(Seq(0))),

      AddData(inputData, 1, 4),
      CheckLastBatch((1, 2), (4, 1)),
      assertStateOperatorProgressMetric(
        operatorName = "stateStoreSave", numShufflePartitions = 3, numStateStoreInstances = 3)
    )

    inputData.reset() // reset the input to clear any data from prev test
    testStream(aggregated, Complete) (
      StartStream(additionalConfs = Map(SQLConf.SHUFFLE_PARTITIONS.key -> "3")),
      AddData(inputData, 3, 2, 1, 3),
      CheckLastBatch((3, 2), (2, 1), (1, 1)),
      assertNumStateRows(
        total = Seq(3), updated = Seq(3), droppedByWatermark = Seq(0), removed = Some(Seq(0))),

      AddData(inputData, 1, 4),
      CheckLastBatch((3, 2), (2, 1), (1, 2), (4, 1)),
      assertStateOperatorProgressMetric(
        operatorName = "stateStoreSave", numShufflePartitions = 3, numStateStoreInstances = 3)
    )

    // with watermark and append output mode
    val aggWithWatermark = inputData.toDF()
      .withColumn("eventTime", timestamp_seconds($"value"))
      .withWatermark("eventTime", "10 seconds")
      .groupBy(window($"eventTime", "5 seconds") as Symbol("window"))
      .agg(count("*") as Symbol("count"))
      .select($"window".getField("start").cast("long").as[Long], $"count".as[Long])

    inputData.reset() // reset the input to clear any data from prev test
    testStream(aggWithWatermark, Append) (
      StartStream(additionalConfs = Map(SQLConf.SHUFFLE_PARTITIONS.key -> "3")),
      AddData(inputData, 3, 2, 1, 9),
      CheckLastBatch(),
      assertStateOperatorProgressMetric(
        operatorName = "stateStoreSave", numShufflePartitions = 3, numStateStoreInstances = 3),

      AddData(inputData, 25), // Advance watermark to 15 secs, no-data-batch drops rows <= 15
      CheckLastBatch((0, 3), (5, 1)),
      assertNumStateRows(
        total = Seq(1), updated = Seq(1), droppedByWatermark = Seq(0), removed = Some(Seq(2)))
    )
  }

  testWithAllStateVersions("test that avro encoding is not supported") {
    val inputData = MemoryStream[Int]

    val aggregated =
      inputData.toDF()
        .groupBy($"value")
        .agg(count("*"))
        .as[(Int, Long)]

    val ex = intercept[Exception] {
      withSQLConf(SQLConf.STREAMING_STATE_STORE_ENCODING_FORMAT.key -> "avro") {
        testStream(aggregated, Update)(
          AddData(inputData, 3),
          ProcessAllAvailable()
        )
      }
    }
    assert(ex.getMessage.contains("State store encoding format as avro is not supported"))
  }

  private def prepareTestForChangingSchemaOfState(
      tempDir: File): (MemoryStream[Int], DataFrame) = {
    val inputData = MemoryStream[Int]
    val aggregated = inputData.toDF()
      .selectExpr("value % 10 AS id", "value")
      .groupBy($"id")
      .agg(
        sum("value").as("sum_value"),
        avg("value").as("avg_value"),
        max("value").as("max_value"))

    testStream(aggregated, Update())(
      StartStream(checkpointLocation = tempDir.getAbsolutePath),
      AddData(inputData, 1, 11),
      CheckLastBatch((1L, 12L, 6.0, 11)),
      StopStream
    )

    StateStore.unloadAll()

    val inputData2 = MemoryStream[Int]
    val aggregated2 = inputData2.toDF()
      .selectExpr("value % 10 AS id", "value")
      .groupBy($"id")
      .agg(
        sum("value").as("sum_value"),
        avg("value").as("avg_value"),
        collect_list("value").as("values"))

    inputData2.addData(1, 11)

    (inputData2, aggregated2)
  }

  // Streaming aggregation planned as StatefulStreamlineAggregateExec, which merges each input row
  // against the state store and emits as it goes, rather than the micro-batch operators that emit
  // once the batch ends. Real-Time Mode always plans it; here the config selects it so the operator
  // can be covered under a micro-batch trigger too. See StreamlineStreamingAggregationRealTimeSuite
  // for the Real-Time Mode coverage.
  private val streamlineEnabled =
    SQLConf.STREAMING_USE_STREAMLINE_AGGREGATOR.key -> "true"

  testWithAllStateVersions("streamline aggregation: update mode emits per input row",
    streamlineEnabled) {
    val inputData = MemoryStream[Int]

    val aggregated = inputData.toDF()
      .groupBy($"value")
      .agg(count("*"))
      .as[(Int, Long)]

    testStream(aggregated, Update)(
      AddData(inputData, 3),
      CheckLastBatch((3, 1)),
      AddData(inputData, 3, 2),
      CheckLastBatch((3, 2), (2, 1)),
      StopStream,
      StartStream(),
      AddData(inputData, 3, 2, 1),
      CheckLastBatch((3, 3), (2, 2), (1, 1)),
      // The distinguishing behaviour: four rows for the same key produce four outputs, one per
      // input. Micro-batch aggregation would emit only the final (4, 4) for this batch.
      AddData(inputData, 4, 4, 4, 4),
      CheckLastBatch((4, 1), (4, 2), (4, 3), (4, 4))
    )
  }

  testWithAllStateVersions("streamline aggregation: complete mode outputs the whole result table",
    streamlineEnabled) {
    val inputData = MemoryStream[Int]

    val aggregated = inputData.toDF()
      .groupBy($"value")
      .agg(count("*"))
      .as[(Int, Long)]

    testStream(aggregated, Complete)(
      AddData(inputData, 3),
      CheckLastBatch((3, 1)),
      AddData(inputData, 2),
      CheckLastBatch((3, 1), (2, 1)),
      StopStream,
      StartStream(),
      AddData(inputData, 3, 2),
      CheckLastBatch((3, 2), (2, 2))
    )
  }

  testWithAllStateVersions("streamline aggregation: sum, min, max and avg", streamlineEnabled) {
    val inputData = MemoryStream[Int]

    val aggregated = inputData.toDF()
      .selectExpr("value % 2 AS key", "value")
      .groupBy($"key")
      .agg(sum("value"), min("value"), max("value"), avg("value"))
      .as[(Int, Long, Int, Int, Double)]

    testStream(aggregated, Complete)(
      AddData(inputData, 1, 2, 3, 4),
      // key 1: values 1, 3 -> sum 4, min 1, max 3, avg 2.0
      // key 0: values 2, 4 -> sum 6, min 2, max 4, avg 3.0
      CheckLastBatch((1, 4L, 1, 3, 2.0), (0, 6L, 2, 4, 3.0)),
      AddData(inputData, 5, 6),
      // key 1 gains 5 -> sum 9, max 5, avg 3.0; key 0 gains 6 -> sum 12, max 6, avg 4.0
      CheckLastBatch((1, 9L, 1, 5, 3.0), (0, 12L, 2, 6, 4.0))
    )
  }

  testWithAllStateVersions("streamline aggregation: multiple grouping keys", streamlineEnabled) {
    val inputData = MemoryStream[Int]

    val aggregated = inputData.toDF()
      .selectExpr("value", "value % 2 AS k1", "value % 3 AS k2")
      .groupBy($"k1", $"k2")
      .agg(count("*"))
      .as[(Int, Int, Long)]

    testStream(aggregated, Complete)(
      AddData(inputData, 1, 2, 3, 4, 5, 6),
      CheckLastBatch(
        (1, 1, 1), // 1
        (0, 2, 1), // 2
        (1, 0, 1), // 3
        (0, 1, 1), // 4
        (1, 2, 1), // 5
        (0, 0, 1)) // 6
    )
  }

  testWithAllStateVersions("streamline aggregation: recovery from a restart keeps state",
    streamlineEnabled) {
    val inputData = MemoryStream[Int]

    val aggregated = inputData.toDF()
      .groupBy($"value")
      .agg(count("*"))
      .as[(Int, Long)]

    testStream(aggregated, Complete)(
      AddData(inputData, 1, 1, 2),
      CheckLastBatch((1, 2), (2, 1)),
      StopStream,
      StartStream(),
      // The counts continue from the committed state rather than restarting at 1.
      AddData(inputData, 1, 2),
      CheckLastBatch((1, 3), (2, 2))
    )
  }

  testWithAllStateVersions("streamline aggregation: computed grouping key", streamlineEnabled) {
    val inputData = MemoryStream[Int]
    // The grouping key is a COMPUTED expression, not a bare column reference. The final stage is
    // planned with the original groupingExpressions rather than the post-shuffle attributes, so if
    // that is wrong this is where it shows: the final stage would try to re-evaluate `value % 3`
    // against its child's output, which only carries the already-grouped attribute.
    val aggregated = inputData.toDF()
      .groupBy(($"value" % 3).as("k"))
      .agg(count("*"), sum("value"))
      .as[(Int, Long, Long)]

    testStream(aggregated, Complete)(
      AddData(inputData, 1, 2, 3, 4, 5, 6),
      // k=1: 1,4 -> count 2 sum 5 ; k=2: 2,5 -> count 2 sum 7 ; k=0: 3,6 -> count 2 sum 9
      CheckLastBatch((1, 2L, 5L), (2, 2L, 7L), (0, 2L, 9L))
    )
  }

  // A global aggregation (no grouping key) must return its initialized row for an executed batch
  // whose rows are all dropped upstream, so the aggregation's input is empty. The micro-batch plan
  // seeds that row for the empty grouping key in HashAggregateExec; the streamline plan must match.
  testWithAllStateVersions("streamline aggregation: global aggregation over empty input emits " +
    "the initialized result", streamlineEnabled) {
    val inputData = MemoryStream[Int]

    val aggregated = inputData.toDF()
      .filter($"value" < 0)
      .agg(count("*").as("count"), sum("value").as("sum"))

    testStream(aggregated, Complete)(
      AddData(inputData, 1, 2),
      // Every row is filtered out: count 0, sum null.
      CheckLastBatch((0L, null)),
      AddData(inputData, -5),
      CheckLastBatch((1L, -5L))
    )
  }

  testWithAllStateVersions("streamline aggregation: global aggregation over empty input emits " +
    "the initialized result in update mode", streamlineEnabled) {
    val inputData = MemoryStream[Int]

    val aggregated = inputData.toDF()
      .filter($"value" < 0)
      .agg(count("*").as("count"), sum("value").as("sum"))

    testStream(aggregated, Update)(
      AddData(inputData, 1, 2),
      CheckLastBatch((0L, null)),
      // Update mode emits an intermediate result per input row.
      AddData(inputData, -3, -4),
      CheckLastBatch((1L, -3L), (2L, -7L))
    )
  }

  testWithAllStateVersions("streamline aggregation: complete mode retains the accumulated global " +
    "result when a later batch has no input", streamlineEnabled) {
    val inputData = MemoryStream[Int]

    val aggregated = inputData.toDF()
      .filter($"value" < 0)
      .agg(count("*").as("count"), sum("value").as("sum"))

    testStream(aggregated, Complete)(
      AddData(inputData, -1, -2),
      CheckLastBatch((2L, -3L)),
      AddData(inputData, 3, 4),
      // The batch has no surviving rows; the accumulated result must be re-emitted unchanged.
      CheckLastBatch((2L, -3L))
    )
  }

  testWithAllStateVersions("streamline aggregation: update mode retains the accumulated global " +
    "result when a later batch has no input", streamlineEnabled) {
    val inputData = MemoryStream[Int]

    val aggregated = inputData.toDF()
      .filter($"value" < 0)
      .agg(count("*").as("count"), sum("value").as("sum"))

    testStream(aggregated, Update)(
      AddData(inputData, -1, -2),
      CheckLastBatch((1L, -1L), (2L, -3L)),
      AddData(inputData, 3, 4),
      CheckLastBatch((2L, -3L))
    )
  }

  testWithAllStateVersions("streamline aggregation: global aggregation with multiple partitions " +
    "over empty input emits a single initialized row", streamlineEnabled) {
    val inputData = MemoryStream[Int](2)

    val aggregated = inputData.toDF()
      .filter($"value" < 0)
      .agg(count("*").as("count"), sum("value").as("sum"))

    testStream(aggregated, Complete)(
      AddData(inputData, 1, 2, 3, 4),
      // Two partitions with no surviving rows must still produce one initialized global row.
      CheckLastBatch((0L, null))
    )
  }

  testWithAllStateVersions("streamline aggregation: multi-partition empty batch emits exactly " +
    "one initialized row in update mode", streamlineEnabled) {
    val inputData = MemoryStream[Int](2)

    val aggregated = inputData.toDF()
      .filter($"value" < 0)
      .agg(count("*").as("count"), sum("value").as("sum"))

    testStream(aggregated, Update)(
      AddData(inputData, 1, 2, 3, 4),
      // Both partitions have no surviving rows, and the batch must seed the global key exactly
      // once, not once per empty partition.
      CheckLastBatch((0L, null))
    )
  }

  testWithAllStateVersions("streamline aggregation: an empty sibling partition does not seed " +
    "a non-empty batch", streamlineEnabled) {
    val inputData = MemoryStream[Int](2)

    val aggregated = inputData.toDF()
      .filter($"value" < 0)
      .agg(count("*").as("count"), sum("value").as("sum"))

    testStream(aggregated, Update)(
      // Only one partition carries the surviving row; the empty sibling must not add a row.
      AddData(inputData, -5),
      CheckLastBatch((1L, -5L))
    )
  }

  testWithAllStateVersions("streamline aggregation: coalesce(1) with a 0 partition RDD still " +
    "initializes the global aggregate", streamlineEnabled) {
    val inputSource = new BlockRDDBackedSource(spark)
    MockSourceProvider.withMockSources(inputSource) {
      val aggregated: Dataset[Long] =
        spark.readStream.format((new MockSourceProvider).getClass.getCanonicalName)
          .load().coalesce(1).groupBy().count().as[Long]

      testStream(aggregated, Complete())(
        // The very first batch is an empty trigger with a 0-partition RDD: without an
        // initialization path for it, no state is written and Complete emits nothing.
        AddBlockData(inputSource),
        CheckLastBatch(0),
        AddBlockData(inputSource, Seq(1)),
        CheckLastBatch(1),
        AddBlockData(inputSource), // another empty trigger with a 0-partition RDD
        CheckLastBatch(1),
        AddBlockData(inputSource, Seq(2, 3)),
        CheckLastBatch(3),
        StopStream
      )
    }
  }

  testWithAllStateVersions("streamline aggregation: a 0 partition source batch still initializes " +
    "the global aggregate", streamlineEnabled) {
    val inputSource = new BlockRDDBackedSource(spark)
    MockSourceProvider.withMockSources(inputSource) {
      val aggregated: Dataset[Long] =
        spark.readStream.format((new MockSourceProvider).getClass.getCanonicalName)
          .load().groupBy().count().as[Long]

      testStream(aggregated, Complete())(
        // The first batch has no blocks at all: the source RDD has zero partitions.
        AddBlockData(inputSource),
        CheckLastBatch(0),
        AddBlockData(inputSource, Seq(1)),
        CheckLastBatch(1),
        StopStream
      )
    }
  }

  testWithAllStateVersions("streamline aggregation: grouped aggregation over empty input emits " +
    "no rows", streamlineEnabled) {
    val inputData = MemoryStream[Int]

    val aggregated = inputData.toDF()
      .filter($"value" < 0)
      .groupBy($"value")
      .agg(count("*").as("count"))

    testStream(aggregated, Update)(
      AddData(inputData, 1, 2),
      // No group is created for an empty input.
      CheckLastBatch(),
      AddData(inputData, -5),
      CheckLastBatch((-5, 1L))
    )
  }

  // Append mode is the one mode that drives the operator's eviction path: a windowed grouping key
  // is emitted only once the watermark passes it, via EvictionIterator.
  // Mirrors the stateStoreSave Append test above so the streamline operator is held to the same
  // watermark/eviction behaviour.
  testWithAllStateVersions("streamline aggregation: append mode emits windows past the watermark",
    streamlineEnabled) {
    val inputData = MemoryStream[Int]

    val aggWithWatermark = inputData.toDF()
      .withColumn("eventTime", timestamp_seconds($"value"))
      .withWatermark("eventTime", "10 seconds")
      .groupBy(window($"eventTime", "5 seconds") as Symbol("window"))
      .agg(count("*") as Symbol("count"))
      .select($"window".getField("start").cast("long").as[Long], $"count".as[Long])

    testStream(aggWithWatermark, Append)(
      StartStream(additionalConfs = Map(SQLConf.SHUFFLE_PARTITIONS.key -> "3")),
      AddData(inputData, 3, 2, 1, 9),
      // Nothing is emitted yet: no window has fallen fully below the watermark.
      CheckLastBatch(),
      AddData(inputData, 25), // Advance watermark to 15s; windows ending <= 15s are now evictable.
      // Both closed windows are emitted once, past the watermark, and then evicted:
      //   [0,5) has 1,2,3 -> count 3 ; [5,10) has 9 -> count 1.
      CheckLastBatch((0, 3), (5, 1))
    )
    // Note: state-row *metrics* (e.g. updated rows) are not asserted here because the streamline
    // operator writes state per input row rather than once per key per batch, so its counts
    // legitimately differ from the micro-batch stateStoreSave operator. Output correctness -- what
    // Append actually guarantees -- is covered by the CheckLastBatch assertions above.
  }

  test("SPARK-60150: streaming aggregations on float/double keys keep their stateful operators") {
    // As before, a DISTINCT below a duplicate-insensitive aggregation is removed, also with a
    // filter on the key, which stays below it. So these queries keep one stateful operator and can
    // restart from existing checkpoints.
    for (where <- Seq("", "WHERE cast(d AS STRING) = '0.0' ")) withTempView("s") {
      val input = MemoryStream[(Long, Double)]
      input.toDF().toDF("t", "d")
        .withColumn("ts", timestamp_seconds($"t"))
        .withWatermark("ts", "10 seconds")
        .createOrReplaceTempView("s")
      val query = spark.sql("SELECT w.start AS start, max(d) AS m FROM " +
        s"(SELECT DISTINCT window(ts, '1 minute') AS w, d FROM s) ${where}GROUP BY w")
      testStream(query, Append)(
        AddData(input, (0L, -0.0d), (1L, 0.0d)),
        ProcessAllAvailable(),
        AssertOnQuery { q =>
          q.lastExecution.executedPlan.collect { case s: StateStoreSaveExec => s }.size == 1
        })
    }
  }

  /** Runs `query` over a view of the positive values of `df`. */
  private def queryPositiveValues(df: DataFrame, query: String): DataFrame = {
    df.where("value > 0").createOrReplaceTempView("positive")
    spark.sql(query)
  }

  private def assertStatefulOperators(aggregates: Int, limits: Int): AssertOnQuery =
    AssertOnQuery { q =>
      val plan = q.lastExecution.executedPlan
      assert(plan.collect { case s: StateStoreSaveExec => s }.size == aggregates, plan)
      assert(plan.collect { case l: StreamingGlobalLimitExec => l }.size == limits, plan)
      true
    }

  test("SPARK-63328: LIMIT 1 over a group only aggregation in Complete mode") {
    withTempView("positive") {
      Seq(
        "SELECT value FROM positive GROUP BY value LIMIT 1",
        "SELECT DISTINCT value FROM positive LIMIT 1").foreach { query =>
        val inputData = MemoryStream[Int]
        val batchAnswer = queryPositiveValues(Seq(1, -1, -2, 1).toDF(), query).collect()
        testStream(queryPositiveValues(inputData.toDF(), query), Complete)(
          AddData(inputData, 1),
          CheckLastBatch(1),
          assertStatefulOperators(aggregates = 1, limits = 0),
          // No new row reaches the aggregation, whose group comes from the state.
          AddData(inputData, -1),
          CheckLastBatch(1),
          AddData(inputData, -2, 1),
          CheckLastBatch(batchAnswer.toSeq: _*),
          assertStatefulOperators(aggregates = 1, limits = 0))
      }
    }
  }

  test("SPARK-63328: group only aggregation over LIMIT 1 in Complete mode") {
    withTempView("positive") {
      val query = "SELECT DISTINCT value FROM (SELECT * FROM positive LIMIT 1)"
      val inputData = MemoryStream[Int]
      testStream(queryPositiveValues(inputData.toDF(), query), Complete)(
        AddData(inputData, 1),
        CheckLastBatch(1),
        assertStatefulOperators(aggregates = 1, limits = 1),
        // The limit is reached, so the group comes from the state in the next micro-batches.
        AddData(inputData, 2),
        CheckLastBatch(1),
        AddData(inputData, -1),
        CheckLastBatch(1),
        AddData(inputData, 1, 3),
        CheckLastBatch(1),
        assertStatefulOperators(aggregates = 1, limits = 1))
    }
  }

  test("SPARK-63328: group only aggregations in Append mode") {
    // For each query, the number of streaming aggregations and of streaming limits.
    val queries = Seq(
      ("SELECT w FROM windowed GROUP BY w LIMIT 1", 1, 1),
      ("SELECT DISTINCT w FROM (SELECT * FROM windowed LIMIT 1)", 1, 1),
      // The upper aggregation is redundant, as the lower one keeps the groups in its state.
      ("SELECT DISTINCT w, n FROM (SELECT w, count(*) AS n FROM windowed GROUP BY w)", 1, 0),
      // The lower aggregation is redundant, as the upper one keeps the groups in its state.
      ("SELECT w, max(k) FROM (SELECT DISTINCT w, k FROM windowed) GROUP BY w", 1, 0))
    def withWindows(df: DataFrame, query: String): DataFrame = {
      df.toDF("k", "s")
        .select($"k", timestamp_seconds($"s").as("t"))
        .withWatermark("t", "0 seconds")
        .select($"k", window($"t", "5 seconds").as("w"))
        .createOrReplaceTempView("windowed")
      spark.sql(query)
    }
    withTempView("windowed") {
      queries.foreach { case (query, aggregates, limits) =>
        val inputData = MemoryStream[(Int, Int)]
        // The windows [0, 5) and [5, 10) are closed by the watermark, and [20, 25) is not.
        val closed = Seq((1, 1), (2, 2), (1, 1), (3, 6))
        val batchAnswer = withWindows(closed.toDF(), query).collect().toSeq
        testStream(withWindows(inputData.toDF(), query))(
          AddData(inputData, closed.take(2): _*),
          // No window is closed yet.
          CheckNewAnswer(),
          assertStatefulOperators(aggregates, limits),
          AddData(inputData, closed.drop(2): _*),
          // In a micro-batch of its own, as a LIMIT 1 below the aggregation stops reading the input
          // after one row, and the watermark only advances by the rows that are read.
          AddData(inputData, (4, 20)),
          ProcessAllAvailable(),
          assertStatefulOperators(aggregates, limits),
          if (limits == 0) {
            CheckAnswer(batchAnswer: _*)
          } else {
            // Any closed window is a correct answer.
            CheckAnswerRowsByFunc(rows => assert(rows.size == 1 && Seq(0, 5).contains(
              rows.head.getStruct(0).getTimestamp(0).getTime / 1000), rows), lastOnly = false)
          })
      }
    }
  }

  test("SPARK-63328: a group only aggregation over another one does not need state") {
    // The upper aggregation would have m in its keys, which the state store does not support. For
    // each query, the number of streaming limits.
    val queries = Seq(
      ("SELECT DISTINCT w, m FROM (SELECT w, max(c) AS m FROM windowed GROUP BY w)", 0),
      ("SELECT DISTINCT w, m FROM " +
        "(SELECT w, max(c) AS m FROM windowed GROUP BY w DISTRIBUTE BY w)", 0),
      ("SELECT DISTINCT w, m FROM " +
        "(SELECT /*+ REPARTITION(2) */ w, max(c) AS m FROM windowed GROUP BY w)", 0),
      ("SELECT DISTINCT w, m FROM " +
        "(SELECT w, k, max(c) AS m FROM windowed GROUP BY w, k) LIMIT 1", 1))
    withTempView("windowed") {
      queries.foreach { case (query, limits) =>
        val inputData = MemoryStream[(String, Int, Int)]
        inputData.toDF().toDF("c", "k", "s")
          .select(expr("c COLLATE UTF8_LCASE").as("c"), $"k", timestamp_seconds($"s").as("t"))
          .withWatermark("t", "0 seconds")
          .select($"c", $"k", window($"t", "5 seconds").as("w"))
          .createOrReplaceTempView("windowed")
        testStream(spark.sql(query).select($"m"))(
          AddData(inputData, ("a", 1, 1), ("b", 1, 2)),
          AddData(inputData, ("c", 1, 20)),
          CheckAnswer("b"),
          assertStatefulOperators(aggregates = 1, limits))
      }
    }
  }

  test("SPARK-63328: EXCEPT over an aggregation in Complete mode returns the current rows") {
    withSQLConf(SQLConf.ALLOW_EXCEPT_ON_STREAMING_DATAFRAME.key -> "true") {
      val inputData = MemoryStream[Int]
      val counts = inputData.toDF().groupBy("value").count()
      testStream(counts.except(Seq((5, 5L)).toDF("value", "count")), Complete)(
        AddData(inputData, 1),
        CheckLastBatch((1, 1L)),
        AddData(inputData, 1),
        CheckLastBatch((1, 2L)),
        assertStatefulOperators(aggregates = 1, limits = 0))
    }
  }

  test("SPARK-63328: a checkpoint without the conf keeps replacing the aggregation") {
    val key = SQLConf.CAN_REPLACE_STREAMING_AGGREGATE_WITH_PROJECT.key
    withTempView("positive") {
      Seq(
        "SELECT DISTINCT value FROM positive LIMIT 1",
        "SELECT DISTINCT value FROM (SELECT * FROM positive LIMIT 1)").foreach { query =>
        withTempDir { checkpointDir =>
          val inputData = MemoryStream[Int]
          val df = queryPositiveValues(inputData.toDF(), query)
          // Write the checkpoint as earlier versions do.
          testStream(df, Complete)(
            StartStream(checkpointLocation = checkpointDir.getCanonicalPath,
              additionalConfs = Map(key -> "true")),
            AddData(inputData, 1),
            CheckLastBatch(1),
            assertStatefulOperators(aggregates = 0, limits = 1),
            StopStream)

          // Remove the conf from the offset log, as in a checkpoint written before it existed.
          removeConfFromOffsetLog(checkpointDir, key, "true")

          // The legacy value applies, so the limit finds its state. The aggregation would find
          // none of its own, and the result table loses the group, as in earlier versions.
          testStream(df, Complete)(
            StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
            AddData(inputData, 1),
            CheckLastBatch(Seq.empty[Row]: _*),
            assertStatefulOperators(aggregates = 0, limits = 1))
        }
      }
    }
  }

  test("SPARK-61368: kll_merge_agg keeps a group with only NULL inputs across a restart") {
    def sketchOf(k: Int, n: Int): Array[Byte] =
      spark.sql(s"SELECT kll_sketch_agg_bigint(id, $k) FROM range($n)").head().getAs[Array[Byte]](0)
    val inputData = MemoryStream[(Int, Option[Array[Byte]])]
    val aggregated = withSQLConf(SQLConf.LEGACY_KLL_MERGE_AGG_FIRST_INPUT_K.key -> "false") {
      inputData.toDF().toDF("g", "s")
        .groupBy("g")
        .agg(expr("kll_merge_agg_bigint(s)").as("m"))
        .select($"g", expr("kll_sketch_get_n_bigint(m)").as("n"),
          expr("CAST(regexp_extract(kll_sketch_to_string_bigint(m), 'K +: ([0-9]+)', 1) AS INT)")
            .as("k"))
    }
    val checkpointDir = Utils.createTempDir().getCanonicalFile
    // Group 1 has only NULL inputs, so its state holds the zero-byte buffer. After the restart, an
    // empty k 400 input keeps k 400, not the default k 200 of an empty state.
    testStream(aggregated, Complete)(
      StartStream(checkpointLocation = checkpointDir.getAbsolutePath),
      AddData(inputData, (1, None), (2, Some(sketchOf(1000, 10)))),
      CheckAnswer((1, 0L, 200), (2, 10L, 1000)),
      StopStream,
      StartStream(checkpointLocation = checkpointDir.getAbsolutePath),
      AddData(inputData, (1, Some(sketchOf(400, 0)))),
      CheckAnswer((1, 0L, 400), (2, 10L, 1000)),
      AddData(inputData, (1, Some(sketchOf(8, 3)))),
      CheckAnswer((1, 3L, 8), (2, 10L, 1000))
    )
  }

  // The micro-batch aggregation operator (stateStoreSave) and the streamline operator share the
  // same StreamingAggregationStateManager and state format, so a checkpoint written by one can be
  // read by the other. The operator-name check in IncrementalExecution must therefore treat the
  // switch as a supported transition rather than a changed stateful operator (which would abort the
  // query on restart). Both directions are exercised.
  test("switching between the micro-batch and streamline aggregation operators keeps state") {
    Seq(false -> true, true -> false).foreach { case (firstStreamline, secondStreamline) =>
      withTempDir { dir =>
        val inputData = MemoryStream[Int]
        val aggregated = inputData.toDF().groupBy($"value").agg(count("*")).as[(Int, Long)]
        spark.conf.set(
          SQLConf.STREAMING_USE_STREAMLINE_AGGREGATOR.key, firstStreamline.toString)
        testStream(aggregated, Complete)(
          StartStream(checkpointLocation = dir.getAbsolutePath),
          AddData(inputData, 1, 1, 2),
          CheckLastBatch((1, 2), (2, 1)),
          StopStream,
          Execute { _ =>
            spark.conf.set(
              SQLConf.STREAMING_USE_STREAMLINE_AGGREGATOR.key, secondStreamline.toString)
          },
          StartStream(checkpointLocation = dir.getAbsolutePath),
          // State survives the operator switch: the counts continue rather than resetting.
          AddData(inputData, 1, 2),
          CheckLastBatch((1, 3), (2, 2)),
          StopStream
        )
      }
    }
  }

  // Note: the streamline operator's Append branch asserts a watermark is present, but Append
  // aggregation WITHOUT a watermark is already rejected at analysis time by
  // UnsupportedOperationChecker (STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION), so that assert is a
  // defensive internal invariant no normal query reaches. The Append-WITH-watermark path is
  // covered by the test above.

  @tailrec
  private def findStateSchemaNotCompatible(exc: Throwable):
    Option[SparkUnsupportedOperationException] = {
    exc match {
      case e1: SparkUnsupportedOperationException => Some(e1)
      case e1 if e1.getCause != null => findStateSchemaNotCompatible(e1.getCause)
      case _ => None
    }
  }

  /** Add blocks of data to the `BlockRDDBackedSource`. */
  case class AddBlockData(source: BlockRDDBackedSource, data: Seq[Int]*) extends AddData {
    override def addData(query: Option[StreamExecution]): (Source, Offset) = {
      source.addBlocks(data: _*)
      (source, LongOffset(source.counter))
    }
  }

  /**
   * A Streaming Source that is backed by a BlockRDD and that can create RDDs with 0 blocks at will.
   */
  class BlockRDDBackedSource(spark: SparkSession) extends Source {
    var counter = 0L
    private val blockMgr = SparkEnv.get.blockManager
    private var blocks: Seq[BlockId] = Seq.empty

    def addBlocks(dataBlocks: Seq[Int]*): Unit = synchronized {
      dataBlocks.foreach { data =>
        val id = TestBlockId(counter.toString)
        blockMgr.putIterator(id, data.iterator, StorageLevel.MEMORY_ONLY)
        blocks ++= id :: Nil
        counter += 1
      }
      counter += 1
    }

    override def getOffset: Option[Offset] = synchronized {
      if (counter == 0) None else Some(LongOffset(counter))
    }

    override def getBatch(start: Option[Offset], end: Offset): DataFrame = synchronized {
      val rdd = new BlockRDD[Int](spark.sparkContext, blocks.toArray)
        .map(i => InternalRow(i)) // we don't really care about the values in this test
      blocks = Seq.empty
      spark.internalCreateDataFrame(rdd, schema, isStreaming = true).toDF()
    }
    override def schema: StructType = MockSourceProvider.fakeSchema
    override def stop(): Unit = {
      blockMgr.getMatchingBlockIds(_.isInstanceOf[TestBlockId]).foreach(blockMgr.removeBlock(_))
    }
  }
}

@SlowSQLTest
class RocksDBStateStoreStreamingAggregationSuite
  extends StreamingAggregationSuite with RocksDBStateStoreTest
