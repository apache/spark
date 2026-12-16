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

import java.time.{Instant, ZoneId}
import java.util.concurrent.TimeUnit.DAYS

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions.CurrentBatchTimestamp
import org.apache.spark.sql.catalyst.plans.logical.Aggregate
import org.apache.spark.sql.catalyst.trees.TreePattern.CURRENT_LIKE
import org.apache.spark.sql.classic.{DataFrame, Dataset}
import org.apache.spark.sql.execution.streaming.runtime.{MemoryStream, MicroBatchExecution}
import org.apache.spark.sql.execution.streaming.sources.MemorySink
import org.apache.spark.sql.functions.expr
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.util.StreamManualClock
import org.apache.spark.sql.types.{TimestampLTZNanosType, TimestampNTZNanosType, TimestampNTZType, TimestampType}
import org.apache.spark.tags.SlowSQLTest

@SlowSQLTest
class BatchTimeConversionsSuite extends StreamTest {
  import testImplicits._

  private val clockEntry = SQLConf.STREAMING_BATCH_TIME_CONVERSIONS_ENABLED
  private val batchTime = Instant.parse("2000-01-02T00:30:45.123Z").toEpochMilli

  // Exercise parsing, batch binding and evaluation separately from the streaming scheduler.
  // The streaming tests below also cover the optimizer barrier, persistence and recovery.
  private def atBatchTime(query: String, timestampMs: Long = batchTime): DataFrame = {
    val bound = MicroBatchExecution.withBatchTimestamp(sql(query).queryExecution.analyzed,
      timestampMs)
    val literals = bound.transformAllExpressionsWithPruning(_.containsPattern(CURRENT_LIKE)) {
      case timestamp: CurrentBatchTimestamp => timestamp.toLiteral
    }
    Dataset.ofRows(spark, literals)
  }

  test("batch time conversions agree with the selected batch date and timestamp") {
    Seq("UTC", "America/Los_Angeles").foreach { zone =>
      withSQLConf(
          clockEntry.key -> "true",
          SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_LTZ",
          SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone) {
        checkAnswer(atBatchTime(
          """SELECT
            |  CAST('now' AS TIMESTAMP) = current_timestamp(),
            |  CAST('now' AS TIMESTAMP_NTZ) = localtimestamp(),
            |  CAST('today' AS DATE) = current_date(),
            |  CAST(' tomorrow ' AS DATE) = date_add(current_date(), 1),
            |  CAST('YESTERDAY UTC' AS TIMESTAMP) =
            |    CAST(date_sub(current_date(), 1) AS TIMESTAMP),
            |  to_date(concat('to', 'day')) = current_date(),
            |  to_timestamp('now') = current_timestamp(),
            |  CAST('now' AS TIMESTAMP(9)) = current_timestamp(9),
            |  CAST('now' AS TIMESTAMP_NTZ(9)) = localtimestamp(9)
            |""".stripMargin), Row.fromSeq(Seq.fill(9)(true)))
      }
    }
  }

  test("batch time conversions preserve TIME precision and use the date in the session zone") {
    val targets = Seq(TimestampType, TimestampNTZType,
      TimestampLTZNanosType(7), TimestampLTZNanosType(9), TimestampNTZNanosType(9))
    for (zone <- Seq("UTC", "America/Los_Angeles"); target <- targets) {
      withSQLConf(
          clockEntry.key -> "true",
          SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone) {
        val date = Instant.ofEpochMilli(batchTime).atZone(ZoneId.of(zone)).toLocalDate
        checkAnswer(atBatchTime(
          s"""SELECT
             |  CAST(TIME '12:34:56.123456789' AS ${target.sql}) =
             |    CAST('$date 12:34:56.123456789' AS ${target.sql}),
             |  CAST(CAST(value AS TIME(9)) AS ${target.sql}) =
             |    CAST('$date 12:34:56.123456789' AS ${target.sql})
             |FROM VALUES ('12:34:56.123456789') AS t(value)
             |""".stripMargin), Row(true, true))
      }
    }
  }

  test("batch time conversions bind the implicit date of time-only timestamp strings") {
    for (zone <- Seq("UTC", "America/Los_Angeles");
         target <- Seq(TimestampType, TimestampLTZNanosType(9))) {
      withSQLConf(
          clockEntry.key -> "true",
          SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone) {
        val localDate = Instant.ofEpochMilli(batchTime).atZone(ZoneId.of(zone)).toLocalDate
        val offsetDate = Instant.ofEpochMilli(batchTime).atZone(ZoneId.of("+02:00")).toLocalDate
        checkAnswer(atBatchTime(
          s"""SELECT
             |  CAST('12:34:56.123456789' AS ${target.sql}) =
             |    CAST('$localDate 12:34:56.123456789' AS ${target.sql}),
             |  CAST('12:34:56.123456789+02:00' AS ${target.sql}) =
             |    CAST('$offsetDate 12:34:56.123456789+02:00' AS ${target.sql})
             |""".stripMargin), Row(true, true))
      }
    }
  }

  test("batch time conversions also bind nested static subqueries and sort expressions") {
    withSQLConf(
        clockEntry.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
      checkAnswer(atBatchTime(
        """SELECT
          |  (SELECT CAST('today' AS DATE)) = current_date(),
          |  (SELECT d FROM (SELECT (SELECT to_date('today')) AS d)
          |    ORDER BY CAST('now' AS TIMESTAMP), d LIMIT 1) = current_date()
          |""".stripMargin), Row(true, true))
    }
  }

  test("batch time conversions keep epoch constant and leave ordinary parsing unchanged") {
    withSQLConf(clockEntry.key -> "true", SQLConf.ANSI_ENABLED.key -> "true") {
      val plan = sql(
        """SELECT CAST(value AS DATE), to_date('today', 'yyyy-MM-dd'),
          |  DATE 'today', TIMESTAMP 'now', CAST('epoch' AS DATE),
          |  CAST('2000-01-01 12:34:56' AS TIMESTAMP)
          |FROM VALUES ('today') AS t(value)
          |""".stripMargin).queryExecution.analyzed
      comparePlans(MicroBatchExecution.withBatchTimestamp(plan, batchTime), plan)

      checkAnswer(atBatchTime(
        "SELECT IF(false, CAST('invalid' AS DATE), DATE '2000-01-01')"),
        Row(java.sql.Date.valueOf("2000-01-01")))
    }
  }

  test("batch time conversions preserve static-subquery filter results at date boundaries") {
    withSQLConf(
        clockEntry.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
      checkAnswer(atBatchTime(
        """SELECT value FROM VALUES (1), (2) AS t(value)
          |WHERE CAST('today' AS DATE) = current_date()
          |  AND value IN (SELECT 1 WHERE to_date('tomorrow') = date_add(current_date(), 1))
          |""".stripMargin), Row(1))
    }
  }

  test("batch time conversions do not change now() or current_time()") {
    withSQLConf(clockEntry.key -> "true") {
      val plan = sql("SELECT now(), current_time()").queryExecution.analyzed
      comparePlans(MicroBatchExecution.withBatchTimestamp(plan, batchTime), plan)
    }
  }

  test("batch time conversions keep join conditions and aggregate arguments deterministic") {
    withSQLConf(clockEntry.key -> "true", SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      val query =
        """SELECT count(CAST('today' AS DATE))
          |FROM VALUES (1) AS l(id) JOIN VALUES (1) AS r(id)
          |ON l.id = r.id AND CAST('today' AS DATE) = DATE '2000-01-02'
          |""".stripMargin
      val bound = MicroBatchExecution.withBatchTimestamp(sql(query).queryExecution.analyzed,
        batchTime)
      spark.sessionState.analyzer.checkAnalysis(bound)
      checkAnswer(atBatchTime(query), Row(1L))
    }
  }

  test("batch time conversions can retain the previous planning-time behavior") {
    withSQLConf(clockEntry.key -> "false") {
      val plan = sql("SELECT CAST('today' AS DATE), " +
        "CAST(TIME '12:34:56' AS TIMESTAMP)").queryExecution.analyzed
      comparePlans(MicroBatchExecution.withBatchTimestamp(plan, batchTime), plan)
    }
  }

  test("batch time conversions retain batch-dependent grouping keys through optimization") {
    withSQLConf(clockEntry.key -> "true") {
      val input = MemoryStream[Int]
      val plan = input.toDF().groupBy(expr("CAST('today' AS DATE)")).count()
        .queryExecution.analyzed
      val bound = MicroBatchExecution.withBatchTimestamp(plan, batchTime)
      val optimized = spark.sessionState.optimizer.execute(bound)
      val groups = optimized.collect { case aggregate: Aggregate => aggregate.groupingExpressions }
      assert(groups.nonEmpty && groups.forall(_.nonEmpty))
      assert(optimized.exists(_.expressions.exists(_.exists {
        case _: CurrentBatchTimestamp => true
        case _ => false
      })))
    }
  }

  test("batch time conversions preserve grouping and replay across midnight and restart") {
    withSQLConf(
        clockEntry.key -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      val input = MemoryStream[Int]
      val clock = new StreamManualClock
      val grouped = input.toDF().selectExpr("CAST('today' AS DATE) AS day")
        .groupBy("day").count().selectExpr("CAST(day AS STRING)", "count")
      testStream(grouped, OutputMode.Complete())(
        StartStream(Trigger.ProcessingTime("10 days"), triggerClock = clock),
        AddData(input, 1),
        AdvanceManualClock(DAYS.toMillis(10)),
        CheckLastBatch(("1970-01-11", 1L)),
        AddData(input, 2),
        AdvanceManualClock(DAYS.toMillis(10)),
        CheckLastBatch(("1970-01-11", 1L), ("1970-01-21", 1L)),
        StopStream,
        AssertOnQuery { query =>
          query.sink.asInstanceOf[MemorySink].clear()
          query.commitLog.purge(query.lastExecution.currentBatchId + 1)
          clock.advance(DAYS.toMillis(60))
          true
        },
        // The checkpoint's true value must win over the session's false, also during replay.
        StartStream(Trigger.ProcessingTime("10 days"), triggerClock = clock,
          additionalConfs = Map(clockEntry.key -> "false")),
        CheckLastBatch(("1970-01-11", 1L), ("1970-01-21", 1L)))
    }
  }

  test("a checkpoint with planning-time conversions does not change its state keys on restart") {
    withSQLConf(
        clockEntry.key -> "false",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      val input = MemoryStream[Int]
      val clock = new StreamManualClock
      val grouped = input.toDF().groupBy(expr("CAST('today' AS DATE)")).count().select("count")
      testStream(grouped, OutputMode.Complete())(
        StartStream(Trigger.ProcessingTime("10 days"), triggerClock = clock),
        AddData(input, 1),
        AdvanceManualClock(DAYS.toMillis(10)),
        CheckLastBatch(1L),
        StopStream,
        StartStream(Trigger.ProcessingTime("10 days"), triggerClock = clock,
          additionalConfs = Map(clockEntry.key -> "true")),
        AddData(input, 2),
        AdvanceManualClock(DAYS.toMillis(10)),
        CheckLastBatch(2L),
        AssertOnQuery { query =>
          query.offsetLog.getLatest().get._2.metadataOpt.get.conf(clockEntry.key) == "false"
        })
    }
  }
}
