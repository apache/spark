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
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files

import org.apache.hadoop.fs.Path
import org.apache.logging.log4j.Level
import org.json4s.{DefaultFormats, Formats, JString}
import org.json4s.jackson.JsonMethods.{compact, parse, render}

import org.apache.spark.sql.{AnalysisException, Column, DataFrame, Row}
import org.apache.spark.sql.catalyst.analysis.StreamingJoinHelper
import org.apache.spark.sql.execution.streaming.checkpointing.{OffsetMap, OffsetSeq, OffsetSeqLog}
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinExec
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinHelper.{JoinStateOrder, JoinStateValueWatermarkPredicate}
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.execution.streaming.state.{RocksDBStateStoreProvider, StreamingJoinOperatorProperties}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.tags.SlowSQLTest
import org.apache.spark.util.Utils

@SlowSQLTest
class StreamingJoinRangeEvictionSuite extends StateStoreMetricsTest {
  import testImplicits._

  private def withJoinConf(version: Int)(f: => Unit): Unit = {
    withSQLConf(
      SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key -> version.toString,
      SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider].getName,
      SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false")(f)
  }

  // The left input has the event time leftTime and another TIMESTAMP column expiry. A negative
  // start or end gives a NULL leftTime or expiry.
  private def joinWithExpiry(range: String, joinType: String)
      : (MemoryStream[(Int, Long, Long)], MemoryStream[(Int, Long)], DataFrame) = {
    val leftInput = MemoryStream[(Int, Long, Long)]
    val rightInput = MemoryStream[(Int, Long)]
    val left = leftInput.toDF().toDF("leftKey", "start", "end")
      .select($"leftKey", when($"start" >= 0, timestamp_seconds($"start")).as("leftTime"),
        when($"end" >= 0, timestamp_seconds($"end")).as("expiry"))
      .withWatermark("leftTime", "60 seconds")
    val right = rightInput.toDF().toDF("rightKey", "time")
      .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
      .withWatermark("rightTime", "60 seconds")
    val condition = expr(s"leftKey = rightKey AND $range")
    val joined = joinType match {
      case "right_outer" => right.join(left, condition, joinType)
      // Only the outer rows of the left input are checked: right key 9 never matches.
      case "full_outer" =>
        left.join(right, condition, joinType).where("coalesce(rightKey, 0) <> 9")
      case _ => left.join(right, condition, joinType)
    }
    val result = joined.select($"leftKey", $"rightTime".cast("long").as("matchTime"),
      $"leftTime".cast("long"))
    (leftInput, rightInput, result)
  }

  // State format 3 shares the eviction code of format 2. The outer joins also check the inner
  // matches. A full outer join needs a cutoff on both inputs, which only `between` gives.
  for {
    version <- Seq(2, 4)
    (joinType, shape) <- Seq("left_outer", "right_outer").flatMap { joinType =>
      Seq("between", "upper", "interval").map(joinType -> _)
    } :+ ("full_outer" -> "between")
  } {
    test(s"range eviction uses the bounded column, V$version $joinType $shape") {
      withJoinConf(version) {
        val range = shape match {
          case "between" => "rightTime BETWEEN leftTime AND expiry"
          case "interval" => "rightTime BETWEEN leftTime AND leftTime + INTERVAL 10 MINUTES"
          case _ => "rightTime <= expiry"
        }
        val (leftInput, rightInput, result) = joinWithExpiry(range, joinType)
        testStream(result)(
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (1, 100L, 700L), (2, 100L, 700L)), AddData(rightInput, (9, 100L)))),
          CheckNewAnswer(),
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (8, 400L, 1000L)), AddData(rightInput, (9, 400L)))),
          CheckNewAnswer(),
          AddData(rightInput, (9, 400L)),
          // The watermark has passed the start time, but the range has not expired.
          CheckNewAnswer(),
          Execute { query =>
            val join = query.lastExecution.executedPlan.collectFirst {
              case j: StreamingSymmetricHashJoinExec => j
            }.get
            assert(join.eventTimeWatermarkForEviction.contains(340000L))
          },
          AddData(rightInput, (1, 460L)),
          CheckNewAnswer(Row(1, 460L, 100L)),
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (8, 1000L, 1600L)), AddData(rightInput, (9, 1000L)))),
          CheckNewAnswer(),
          AddData(rightInput, (9, 1100L)),
          CheckNewAnswer(Row(2, null, 100L))
        )
      }
    }
  }

  for {
    version <- Seq(2, 4)
    joinType <- Seq("left_outer", "right_outer")
  } {
    test(s"range eviction includes newly admitted expired values, V$version $joinType") {
      withJoinConf(version) {
        val (leftInput, rightInput, result) = joinWithExpiry("rightTime <= expiry", joinType)
        testStream(result)(
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (8, 100L, 700L)), AddData(rightInput, (9, 100L)))),
          CheckNewAnswer(),
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (8, 400L, 1000L)), AddData(rightInput, (9, 400L)))),
          CheckNewAnswer(),
          AddData(rightInput, (9, 400L)), CheckNewAnswer(),
          // The start passes late filtering, but expiry is below the previous eviction cutoff.
          AddData(leftInput, (3, 460L, 200L)), CheckNewAnswer(Row(3, null, 460L)),
          AddData(rightInput, (9, 500L)), CheckNewAnswer())
      }
    }
  }

  // The left input is bounded only through a DATE column cast to TIMESTAMP. The cast takes the
  // session time zone, so the date of day 5 ends the range at day 5 08:00 UTC.
  private def joinWithCastDate(joinType: String, cast: String = "CAST(leftDate AS TIMESTAMP)")
      : (MemoryStream[(Int, Long, Int)], MemoryStream[(Int, Long)], DataFrame) = {
    val leftInput = MemoryStream[(Int, Long, Int)]
    val rightInput = MemoryStream[(Int, Long)]
    val left = leftInput.toDF().toDF("leftKey", "time", "day")
      .select($"leftKey", timestamp_seconds($"time").as("leftTime"),
        date_from_unix_date($"day").as("leftDate"))
      .withWatermark("leftTime", "1 hour")
    val right = rightInput.toDF().toDF("rightKey", "time")
      .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
      .withWatermark("rightTime", "1 hour")
    val condition = expr(s"leftKey = rightKey AND rightTime BETWEEN leftTime AND $cast")
    val result = left.join(right, condition, joinType)
      .select($"leftKey", $"rightTime".cast("long").as("matchTime"), $"leftTime".cast("long"))
    (leftInput, rightInput, result)
  }

  for {
    version <- Seq(2, 3, 4)
    joinType <- Seq("inner", "left_outer")
  } {
    test(s"range eviction uses the bounded cast, V$version $joinType") {
      withJoinConf(version) {
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
          val (day, hour) = (86400L, 3600L)
          val (leftInput, rightInput, result) = joinWithCastDate(joinType)
          testStream(result)(
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, day, 5), (2, day, 5)), AddData(rightInput, (9, day)))),
            CheckNewAnswer(),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (8, 5 * day + 3 * hour, 9)),
              AddData(rightInput, (9, 5 * day + 3 * hour)))),
            CheckNewAnswer(),
            // The watermark is day 5 02:00 UTC, past leftTime and the UTC midnight of day 5.
            AddData(rightInput, (9, 5 * day + 3 * hour)),
            CheckNewAnswer(),
            AddData(rightInput, (1, 5 * day + 5 * hour)),
            CheckNewAnswer(Row(1, 5 * day + 5 * hour, day)),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (8, 6 * day, 9)), AddData(rightInput, (9, 6 * day)))),
            CheckNewAnswer(),
            AddData(rightInput, (9, 6 * day)),
            CheckNewAnswer((if (joinType == "left_outer") Seq(Row(2, null, day)) else Nil): _*))
        }
      }
    }
  }

  // A cast that can fail is not picked, so eviction never evaluates it: a cast from STRING or
  // DOUBLE in ANSI mode, and one from VARIANT in any mode but TRY. Only that a stored row whose
  // value does not cast fails no batch is checked here. Which rows the input then keeps is the
  // behavior of earlier versions, see StreamingSymmetricHashJoinHelperSuite. By default the
  // optimizer moves a VARIANT cast below the join, where it is evaluated on every row whatever
  // eviction does, so these cases keep it in the condition.
  for {
    version <- Seq(2, 4)
    source <- Seq("string", "double", "variant")
    ansi <- Seq(true, false)
  } {
    test(s"a $source column cast to TIMESTAMP with ANSI mode $ansi is not evaluated by eviction, " +
        s"V$version") {
      withJoinConf(version) {
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi.toString,
            SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
            SQLConf.PUSH_VARIANT_INTO_SCAN_PULL_OUT_EXTRACTIONS.key -> "false") {
          val leftInput = MemoryStream[(Int, Long, String)]
          val rightInput = MemoryStream[(Int, Long)]
          val left = leftInput.toDF().toDF("leftKey", "start", "end")
            .select($"leftKey", timestamp_seconds($"start").as("leftTime"),
              (source match {
                case "string" => $"end"
                case "double" => $"end".cast("double")
                case _ => parse_json($"end")
              }).as("leftExpiry"))
            .withWatermark("leftTime", "60 seconds")
          val right = rightInput.toDF().toDF("rightKey", "time")
            .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
            .withWatermark("rightTime", "60 seconds")
          val result = left.join(right, expr("leftKey = rightKey AND " +
              "rightTime BETWEEN leftTime AND CAST(leftExpiry AS TIMESTAMP)"), "inner")
            .select($"leftKey", $"rightTime".cast("long"), $"leftTime".cast("long"))
          val (invalid, valid) = source match {
            case "string" => ("n/a", "1970-01-01 00:26:40")
            case "double" => ("NaN", "1600")
            case _ => ("{\"a\": 1}", "\"1970-01-01 00:26:40\"")
          }
          testStream(result)(
            // No right row has the key of the row whose value does not cast.
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (2, 100L, invalid)), AddData(rightInput, (9, 100L)))),
            CheckNewAnswer(),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (8, 1000L, valid)), AddData(rightInput, (9, 1000L)))),
            CheckNewAnswer(),
            // Eviction runs at the watermark of 940 s.
            AddData(rightInput, (9, 1000L)),
            CheckNewAnswer())
        }
      }
    }
  }

  // The left input is bounded only through `bound` of the string leftEnd, cast to TIMESTAMP.
  // Built under the session confs of each run, as a user's restarted query is.
  private def joinWithCastEnd(
      leftInput: MemoryStream[(Int, Long, String)],
      rightInput: MemoryStream[(Int, Long)],
      bound: Column,
      joinType: String = "left_outer",
      cast: String = "CAST(leftEnd AS TIMESTAMP)"): DataFrame = {
    val left = leftInput.toDF().toDF("leftKey", "start", "end")
      .select($"leftKey", timestamp_seconds($"start").as("leftTime"), bound.as("leftEnd"))
      .withWatermark("leftTime", "60 seconds")
    val right = rightInput.toDF().toDF("rightKey", "time")
      .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
      .withWatermark("rightTime", "60 seconds")
    left.join(right, expr(s"leftKey = rightKey AND rightTime BETWEEN leftTime AND $cast"),
        joinType)
      .select($"leftKey", $"rightTime".cast("long").as("matchTime"), $"leftTime".cast("long"))
  }

  // try_cast gives NULL for a malformed STRING in the condition as in eviction, whatever the ANSI
  // mode, so the cast is picked: the row of key 2 can never match and is emitted on arrival, and
  // the row of key 1 is kept until its bound.
  for {
    version <- Seq(2, 4)
    ansi <- Seq(true, false)
  } {
    test(s"range eviction uses a bounding try_cast from string, V$version ANSI $ansi") {
      withJoinConf(version) {
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
            SQLConf.ANSI_ENABLED.key -> ansi.toString) {
          val leftInput = MemoryStream[(Int, Long, String)]
          val rightInput = MemoryStream[(Int, Long)]
          testStream(joinWithCastEnd(leftInput, rightInput, $"end",
              cast = "try_cast(leftEnd AS TIMESTAMP)"))(
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, 100L, "1970-01-01 00:33:20"), (2, 100L, "n/a")),
              AddData(rightInput, (9, 100L)))),
            CheckNewAnswer(Row(2, null, 100L)),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (8, 400L, "1970-01-02 00:00:00")),
              AddData(rightInput, (9, 400L)))),
            CheckNewAnswer(),
            // The watermark is 340 s, past leftTime but below the bound of the row of key 1.
            AddData(rightInput, (9, 400L)),
            CheckNewAnswer(),
            AddData(rightInput, (1, 460L)),
            CheckNewAnswer(Row(1, 460L, 100L)))
        }
      }
    }
  }

  // A cast from STRING outside TRY mode gives the left input no cutoff, in either ANSI mode: an
  // inner join keeps the row and returns its match, and a left outer join, which would never emit
  // the row, fails.
  for (ansi <- Seq(true, false)) {
    test(s"a cast from string outside TRY mode gives no cutoff, ANSI $ansi") {
      withJoinConf(2) {
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
            SQLConf.ANSI_ENABLED.key -> ansi.toString) {
          val leftInput = MemoryStream[(Int, Long, String)]
          val rightInput = MemoryStream[(Int, Long)]
          testStream(joinWithCastEnd(leftInput, rightInput, $"end", "inner"))(
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, 100L, "1970-01-01 00:33:20")),
              AddData(rightInput, (9, 100L)))),
            CheckNewAnswer(),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (8, 400L, "1970-01-01 00:50:00")),
              AddData(rightInput, (9, 400L)))),
            CheckNewAnswer(),
            AddData(rightInput, (9, 400L)),
            CheckNewAnswer(),
            AddData(rightInput, (1, 460L)),
            CheckNewAnswer(Row(1, 460L, 100L)))
          val outerLeft = MemoryStream[(Int, Long, String)]
          val outerRight = MemoryStream[(Int, Long)]
          testStream(joinWithCastEnd(outerLeft, outerRight, $"end"))(
            AddData(outerLeft, (1, 100L, "1970-01-01 00:33:20")),
            expectNotEvicted("left", "LEFT OUTER"))
        }
      }
    }
  }

  // A TIMESTAMP_NTZ and a numeric source, besides the DATE of the tests above. The left rows match
  // right rows up to 2000 s.
  for {
    version <- Seq(2, 4)
    source <- Seq("timestamp_ntz", "bigint")
  } {
    test(s"range eviction uses the bounded cast from $source, V$version") {
      withJoinConf(version) {
        // A cast from a number to TIMESTAMP needs ANSI mode off.
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
            SQLConf.ANSI_ENABLED.key -> "false") {
          val leftInput = MemoryStream[(Int, Long, String)]
          val rightInput = MemoryStream[(Int, Long)]
          val (bound, end, never) = source match {
            case "timestamp_ntz" =>
              (to_timestamp_ntz($"end"), "1970-01-01 00:33:20", "1970-01-02 00:00:00")
            case _ => ($"end".cast("long"), "2000", "86400")
          }
          testStream(joinWithCastEnd(leftInput, rightInput, bound))(
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, 100L, end), (2, 100L, end)), AddData(rightInput, (9, 100L)))),
            CheckNewAnswer(),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (8, 400L, never)), AddData(rightInput, (9, 400L)))),
            CheckNewAnswer(),
            // The watermark is 340 s, past leftTime: eviction by the event time would emit both
            // left rows here and lose the next match.
            AddData(rightInput, (9, 400L)),
            CheckNewAnswer(),
            AddData(rightInput, (1, 460L)),
            CheckNewAnswer(Row(1, 460L, 100L)),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (8, 2200L, never)), AddData(rightInput, (9, 2200L)))),
            CheckNewAnswer(),
            // The watermark is 2140 s, past the bound of the left rows.
            AddData(rightInput, (9, 2200L)),
            CheckNewAnswer(Row(2, null, 100L)))
        }
      }
    }
  }

  // A cast from DATE to TIMESTAMP overflows for a date beyond the TIMESTAMP range in every eval
  // mode. Eviction reads such a date as the end of the range on its side: the row below the range
  // is evicted and emitted at once, and the row above it is never evicted.
  for {
    version <- Seq(2, 4)
    ansi <- Seq(false, true)
  } {
    test(s"a row whose cast overflows does not fail eviction, V$version ANSI $ansi") {
      withJoinConf(version) {
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles",
            SQLConf.ANSI_ENABLED.key -> ansi.toString) {
          val day = 86400L
          val (leftInput, rightInput, result) = joinWithCastDate("left_outer")
          testStream(result)(
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, day, 5)), AddData(rightInput, (9, day)))),
            CheckNewAnswer(),
            // The watermark is day 1 minus an hour.
            AddData(leftInput, (3, day, Int.MaxValue), (4, day, Int.MinValue)),
            CheckNewAnswer(Row(4, null, day)),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (8, 10 * day, 20)), AddData(rightInput, (9, 10 * day)))),
            CheckNewAnswer(),
            // The watermark is day 10 minus an hour, past the bound of the left row of key 1.
            AddData(rightInput, (9, 10 * day)),
            CheckNewAnswer(Row(1, null, day)))
        }
      }
    }
  }

  // The condition keeps its own cast, which raises when a right row meets a stored row whose cast
  // overflows, as for an input that is evicted by its event time.
  test("the condition's cast raises when a row whose cast overflows is met") {
    withJoinConf(2) {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
        val day = 86400L
        val (leftInput, rightInput, result) = joinWithCastDate("left_outer")
        testStream(result)(
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (3, day, Int.MaxValue)), AddData(rightInput, (9, day)))),
          CheckNewAnswer(),
          AddData(rightInput, (3, 2 * day)),
          ExpectFailure[Exception](e => assert(
            Iterator.iterate(e: Throwable)(_.getCause).takeWhile(_ != null)
              .exists(_.isInstanceOf[ArithmeticException])), typeIsSuperClass = true))
      }
    }
  }

  // The largest TIMESTAMP_NTZ lies beyond the TIMESTAMP range in Los Angeles: its cast to
  // TIMESTAMP there adds 8 hours to the largest local time.
  private val largestTimestampNtz = java.time.LocalDateTime.of(294247, 1, 10, 4, 0, 54, 775807000)

  for (version <- Seq(2, 4)) {
    test(s"a row whose cast from timestamp_ntz overflows is never evicted, V$version") {
      withJoinConf(version) {
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
          // A column, not a literal: try_cast of a non-null up-cast input is not nullable.
          assert(Seq(largestTimestampNtz).toDF("v")
            .selectExpr("try_cast(v AS TIMESTAMP)").head().isNullAt(0))
          val leftInput = MemoryStream[(Int, Long, String)]
          val rightInput = MemoryStream[(Int, Long)]
          val bound = when($"end" === "max", lit(largestTimestampNtz))
            .otherwise(to_timestamp_ntz($"end"))
          testStream(joinWithCastEnd(leftInput, rightInput, bound))(
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (3, 100L, "max")), AddData(rightInput, (9, 100L)))),
            CheckNewAnswer(),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (8, 1000L, "1970-01-02 00:00:00")),
              AddData(rightInput, (9, 1000L)))),
            CheckNewAnswer(),
            // Eviction runs at the watermark of 940 s, and keeps the row above the range.
            AddData(rightInput, (9, 1000L)),
            CheckNewAnswer())
        }
      }
    }
  }

  // try_cast gives NULL for a date beyond the TIMESTAMP range, in the condition as in eviction,
  // so the row can never match: it is emitted on arrival and not stored.
  for (version <- Seq(2, 4)) {
    test(s"a row whose try_cast from date overflows is emitted on arrival, V$version") {
      withJoinConf(version) {
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
          val day = 86400L
          val (leftInput, rightInput, result) =
            joinWithCastDate("left_outer", cast = "try_cast(leftDate AS TIMESTAMP)")
          testStream(result)(
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, day, 5), (3, day, Int.MaxValue)),
              AddData(rightInput, (1, 2 * day)))),
            CheckNewAnswer(Row(3, null, day), Row(1, 2 * day, day)),
            assertNumStateRows(total = 2, updated = 2))
        }
      }
    }
  }

  // A checkpoint that restores the earlier eviction keeps evicting an input bounded only through a
  // cast that can fail by its event time. A new checkpoint would not evict it, so the restart
  // warning names the remedy, try_cast included.
  test("V2 restart from the earlier eviction of an input bounded only through a cast that can " +
      "fail names try_cast") {
    withJoinConf(2) {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
        withTempDir { checkpoint =>
          val leftInput = MemoryStream[(Int, Long, String)]
          val rightInput = MemoryStream[(Int, Long)]
          withSQLConf(legacyEvictionKey -> "true") {
            testStream(joinWithCastEnd(leftInput, rightInput, $"end"))(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              StreamProgressLockedActions(Seq(
                AddData(leftInput, (1, 100L, "1970-01-01 00:33:20")),
                AddData(rightInput, (9, 100L)))),
              CheckNewAnswer(),
              StopStream)
          }
          val logAppender = new LogAppender("earlier eviction through a string cast")
          withLogAppender(logAppender, level = Some(Level.WARN)) {
            testStream(joinWithCastEnd(leftInput, rightInput, $"end"))(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              AddData(rightInput, (9, 100L)),
              CheckNewAnswer(),
              StopStream)
          }
          val earlierEviction = warnings(logAppender, earlierEvictionWarning)
          assert(earlierEviction.nonEmpty && earlierEviction.forall { w =>
            w.contains(unevaluableBoundRemedy) &&
              w.contains("use `try_cast` for a cast that can fail")
          })
        }
      }
    }
  }

  // A NULL leftDate makes the cast NULL, so the row can never match.
  for (version <- Seq(2, 4)) {
    test(s"a row whose cast is NULL is emitted on arrival, V$version") {
      withJoinConf(version) {
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
          val leftInput = MemoryStream[(Int, Long, String)]
          val rightInput = MemoryStream[(Int, Long)]
          testStream(joinWithCastEnd(leftInput, rightInput, to_date($"end")))(
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, 100L, null), (2, 100L, "1970-01-02")),
              AddData(rightInput, (2, 150L)))),
            CheckNewAnswer(Row(1, null, 100L), Row(2, 150L, 100L)),
            assertNumStateRows(total = 2, updated = 2))
        }
      }
    }
  }

  // The session time zone changes the value of a cast from DATE or TIMESTAMP_NTZ, so state format
  // 4, which orders the state by the value of the cast, cannot restart after it changes.
  for (source <- Seq("date", "timestamp_ntz")) {
    test(s"V4 restart fails after a change of the time zone of a cast from $source") {
      withJoinConf(4) {
        withTempDir { checkpoint =>
          val leftInput = MemoryStream[(Int, Long, String)]
          val rightInput = MemoryStream[(Int, Long)]
          val (bound, end) = source match {
            case "date" => (to_date($"end"), "1970-01-02")
            case _ => (to_timestamp_ntz($"end"), "1970-01-01 00:10:00")
          }
          withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
            testStream(joinWithCastEnd(leftInput, rightInput, bound))(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              StreamProgressLockedActions(Seq(
                AddData(leftInput, (1, 100L, end)), AddData(rightInput, (9, 100L)))),
              CheckNewAnswer(),
              StopStream)
          }
          withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
            testStream(joinWithCastEnd(leftInput, rightInput, bound))(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              AddData(rightInput, (9, 1000L)),
              ExpectFailure[AnalysisException] { e =>
                checkError(
                  e.asInstanceOf[AnalysisException],
                  condition = "STREAMING_JOIN_STATE_V4_CHECKPOINT_INCOMPATIBLE",
                  parameters = Map("side" -> "left",
                    "checkpointOrder" ->
                      s"the cast of `leftEnd` from $source to TIMESTAMP in the time zone UTC",
                    "queryOrder" -> (s"the cast of `leftEnd` from $source to TIMESTAMP in the " +
                      "time zone America/Los_Angeles")))
              })
          }
        }
      }
    }
  }

  test("a checkpoint that restores the earlier eviction of a cast-bounded input orders its V4 " +
      "state by the event time") {
    withJoinConf(4) {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC", legacyEvictionKey -> "true") {
        withTempDir { checkpoint =>
          val (leftInput, rightInput, result) = joinWithCastDate("left_outer")
          testStream(result)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, 86400L, 5)), AddData(rightInput, (9, 86400L)))),
            CheckNewAnswer(),
            StopStream)
          assert(stateOrders(checkpoint)._1 === byLeftTime)
        }
      }
    }
  }

  test("V4 restart in the legacy mode fails for an input that is evicted by a cast") {
    withJoinConf(4) {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
        withTempDir { checkpoint =>
          val (leftInput, rightInput, result) = joinWithCastDate("left_outer")
          testStream(result)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, 86400L, 5)), AddData(rightInput, (9, 86400L)))),
            CheckNewAnswer(),
            StopStream)
          withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false") {
            testStream(result)(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              AddData(rightInput, (9, 90000L)),
              ExpectFailure[AnalysisException] { e =>
                checkError(
                  e.asInstanceOf[AnalysisException],
                  condition = "STREAMING_JOIN_STATE_V4_CHECKPOINT_INCOMPATIBLE",
                  parameters = Map("side" -> "left",
                    "checkpointOrder" ->
                      "the cast of `leftDate` from date to TIMESTAMP in the time zone UTC",
                    "queryOrder" -> "the event time `leftTime`"))
              })
          }
        }
      }
    }
  }

  for {
    version <- Seq(2, 4)
    joinType <- Seq("left_outer", "right_outer")
  } {
    test(s"a row whose range-eviction column is NULL is emitted on arrival, V$version $joinType") {
      withJoinConf(version) {
        val (leftInput, rightInput, result) =
          joinWithExpiry("rightTime BETWEEN leftTime AND expiry", joinType)
        testStream(result)(
          // The row can never match, so it is not stored, although the next eviction would remove
          // it.
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (1, 100L, -1L), (2, 100L, 700L)), AddData(rightInput, (2, 150L)))),
          CheckNewAnswer(Row(1, null, 100L), Row(2, 150L, 100L)),
          assertNumStateRows(total = 2, updated = 2))
      }
    }
  }

  for (version <- Seq(2, 4)) {
    test(s"a row whose event time is NULL is emitted on arrival, V$version") {
      withJoinConf(version) {
        val (leftInput, rightInput, result) = joinWithExpiry(
          "rightTime BETWEEN leftTime AND leftTime + INTERVAL 10 MINUTES", "left_outer")
        testStream(result)(
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (1, -1L, 700L), (2, 100L, 700L)), AddData(rightInput, (2, 150L)))),
          CheckNewAnswer(Row(1, null, null), Row(2, 150L, 100L)),
          assertNumStateRows(total = 2, updated = 2))
      }
    }
  }

  // The condition bounds the left input only through leftDate cast to TIMESTAMP, so the left
  // input is evicted by that cast. A negative start gives a NULL leftTime, which the condition
  // does not reference.
  private def joinWithDate(joinType: String)
      : (MemoryStream[(Int, Long, Int)], MemoryStream[(Int, Long)], DataFrame) = {
    val leftInput = MemoryStream[(Int, Long, Int)]
    val rightInput = MemoryStream[(Int, Long)]
    val left = leftInput.toDF().toDF("leftKey", "start", "day")
      .select($"leftKey", when($"start" >= 0, timestamp_seconds($"start")).as("leftTime"),
        date_add(lit("1970-01-01").cast("date"), $"day").as("leftDate"))
      .withWatermark("leftTime", "60 seconds")
    val right = rightInput.toDF().toDF("rightKey", "time")
      .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
      .withWatermark("rightTime", "60 seconds")
    val result = left.join(right,
      expr("leftKey = rightKey AND CAST(leftDate AS TIMESTAMP) >= rightTime"), joinType)
      .select($"leftKey", $"rightTime".cast("long").as("matchTime"), $"leftTime".cast("long"))
    (leftInput, rightInput, result)
  }

  for {
    version <- Seq(2, 4)
    joinType <- Seq("inner", "left_outer")
  } {
    test(s"a row with a NULL event time of an input evicted by the cast keeps its matches, " +
        s"V$version $joinType") {
      withJoinConf(version) {
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
          val (leftInput, rightInput, result) = joinWithDate(joinType)
          testStream(result)(
            // The left row with a NULL leftTime and a leftDate of one day matches.
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, -1L, 1), (2, 100L, 0)), AddData(rightInput, (1, 100L)))),
            CheckNewAnswer(Row(1, 100L, null)),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (8, 400L, 0)), AddData(rightInput, (1, 400L)))),
            CheckNewAnswer(Row(1, 400L, null)),
            // The cutoff on the cast is 340 s, below every leftDate in Los Angeles, where day 0
            // casts to 28800 s, so no left row is evicted, and the row with a NULL leftTime
            // still matches.
            AddData(rightInput, (1, 500L)),
            CheckNewAnswer(Row(1, 500L, null)))
        }
      }
    }
  }

  private def expectNotEvicted(side: String, joinType: String): StreamAction =
    ExpectFailure[AnalysisException] { e =>
      checkError(
        e.asInstanceOf[AnalysisException],
        condition = "STREAMING_JOIN_OUTER_INPUT_NOT_EVICTED.UNEVALUABLE_BOUND",
        parameters = Map("side" -> side, "joinType" -> joinType))
    }

  // A left semi join processes its right input first. The right row and the left row of the
  // second batch match, and lie between the late-events watermark (0) and the eviction watermark
  // (10 h). The cutoff over the whole right input is 7 h, from rx, so the right row is stored.
  for (version <- Seq(2, 4)) {
    test(s"left semi join keeps a right row that the whole-input cutoff keeps, V$version") {
      withJoinConf(version) {
        val leftInput = MemoryStream[(Int, Long)]
        val rightInput = MemoryStream[(Int, Long, Long)]
        val left = leftInput.toDF().toDF("k", "t")
          .select($"k", timestamp_seconds($"t").as("lt"))
          .withWatermark("lt", "0 seconds")
        val right = rightInput.toDF().toDF("rk", "e", "x")
          .select($"rk", timestamp_seconds($"e").as("re"), timestamp_seconds($"x").as("rx"))
          .withWatermark("re", "0 seconds")
        val joined = left.join(right, expr("k = rk AND lt BETWEEN re - INTERVAL 1 HOUR AND re " +
          "AND rx >= lt - INTERVAL 3 HOURS"), "left_semi")
          .select($"k", $"lt".cast("long"))
        testStream(joined)(
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (9, 36000L)), AddData(rightInput, (9, 36000L, 36000L)))),
          CheckNewAnswer(Row(9, 36000L)),
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (1, 27000L)), AddData(rightInput, (1, 28800L, 28800L)))),
          CheckNewAnswer(Row(1, 27000L)))
      }
    }
  }

  // The legacy mode stores rows by the earlier rule: it evicts by the event time, with the cutoff
  // from expiry, and keeps a row whose event time is NULL.
  for (version <- Seq(2, 4)) {
    test(s"range eviction in the legacy mode keeps the earlier behavior, V$version") {
      withJoinConf(version) {
        withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false") {
          val (leftInput, rightInput, result) =
            joinWithExpiry("rightTime BETWEEN leftTime AND expiry", "left_outer")
          testStream(result)(
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, 100L, 700L), (2, 100L, 700L), (3, -1L, 700L)),
              AddData(rightInput, (9, 100L)))),
            CheckNewAnswer(),
            assertNumStateRows(total = 4, updated = 4),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (8, 400L, 1000L)), AddData(rightInput, (9, 400L)))),
            // State format 4 indexes a NULL event time as 0.
            CheckNewAnswer((if (version == 4) Seq(Row(3, null, null)) else Nil): _*),
            AddData(rightInput, (9, 400L)),
            CheckNewAnswer(Row(1, null, 100L), Row(2, null, 100L)),
            AddData(rightInput, (1, 460L)),
            CheckNewAnswer())
        }
      }
    }
  }

  // An earlier version, like the legacy mode, stored a row whose expiry is NULL and evicted it by
  // leftTime.
  for (version <- Seq(2, 3)) {
    test(s"a stored row whose range-eviction column is NULL is evicted, V$version") {
      withJoinConf(version) {
        withTempDir { checkpoint =>
          val (leftInput, rightInput, result) =
            joinWithExpiry("rightTime BETWEEN leftTime AND expiry", "left_outer")
          withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false") {
            testStream(result)(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              StreamProgressLockedActions(Seq(
                AddData(leftInput, (1, 100L, -1L)), AddData(rightInput, (9, 100L)))),
              CheckNewAnswer(),
              StreamProgressLockedActions(Seq(
                AddData(leftInput, (8, 400L, 1000L)), AddData(rightInput, (9, 400L)))),
              CheckNewAnswer(),
              StopStream)
          }
          testStream(result)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(rightInput, (9, 400L)),
            CheckNewAnswer(Row(1, null, 100L)))
        }
      }
    }
  }

  // In state format 4, the extra conjunct gives the right side a value predicate on rightTime, so
  // that the range scan of the right joiner solves the bound that shifts by a column.
  for {
    bound <- Seq("leftTime > rightTime + rightDelay",
      "CAST(leftTime AS BIGINT) + leftOffset > CAST(rightTime AS BIGINT)")
    version <- Seq(2, 4)
  } {
    test(s"range eviction does not log solver errors for other columns: $bound, V$version") {
      val logAppender = new LogAppender("stream-stream join state constraints")
      withLogAppender(logAppender,
          loggerNames = Seq(StreamingJoinHelper.getClass.getName.stripSuffix("$")),
          level = Some(Level.WARN)) {
        withJoinConf(version) {
          val leftInput = MemoryStream[(Int, Long, Long)]
          val rightInput = MemoryStream[(Int, Long, Int)]
          val left = leftInput.toDF().toDF("leftKey", "time", "leftOffset")
            .select($"leftKey", timestamp_seconds($"time").as("leftTime"), $"leftOffset")
            .withWatermark("leftTime", "0 seconds")
          val right = rightInput.toDF().toDF("rightKey", "time", "delay")
            .select($"rightKey", timestamp_seconds($"time").as("rightTime"),
              ($"delay" * expr("INTERVAL 1 SECOND")).as("rightDelay"))
            .withWatermark("rightTime", "0 seconds")
          val extra = if (version == 4) " AND leftTime < rightTime + INTERVAL 1 HOUR" else ""
          val joined = left.join(right, expr(s"leftKey = rightKey AND $bound$extra"))
            .select($"leftKey", $"leftTime".cast("long"), $"rightTime".cast("long"))
          testStream(joined)(
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, 20L, 0L)), AddData(rightInput, (1, 10L, 5)))),
            CheckNewAnswer(Row(1, 20L, 10L)),
            AddData(rightInput, (2, 30L, 1)),
            CheckNewAnswer())
        }
      }
      // A per-row column leaves the bound unknown, which is not an error.
      assert(!logAppender.loggingEvents.exists(
        _.getMessage.getFormattedMessage.contains("Error trying to extract state constraint")))
    }
  }

  // The files of the operator metadata of the join, which state format version 4 writes.
  private def operatorMetadataFiles(checkpoint: File): Seq[File] = {
    val dir = new File(checkpoint, "state/0/_metadata/v2")
    Option(dir.listFiles()).toSeq.flatten
      .filter(f => f.isFile && f.getName.forall(_.isDigit)).sortBy(_.getName.toLong)
  }

  private def operatorProperties(file: File): StreamingJoinOperatorProperties = {
    implicit val formats: Formats = DefaultFormats
    val lines = new String(Files.readAllBytes(file.toPath), UTF_8).split("\n")
    StreamingJoinOperatorProperties.fromJson(
      (parse(lines(1)) \ "operatorPropertiesJson").extract[String])
  }

  // The order of the state of each input that the latest operator metadata records.
  private def stateOrders(checkpoint: File): (Option[JoinStateOrder], Option[JoinStateOrder]) = {
    val properties = operatorProperties(operatorMetadataFiles(checkpoint).last)
    (properties.leftStateOrder, properties.rightStateOrder)
  }

  // Rewrites the recorded state orders in the operator metadata.
  private def rewriteStateOrders(checkpoint: File)(
      f: StreamingJoinOperatorProperties => StreamingJoinOperatorProperties): Unit = {
    operatorMetadataFiles(checkpoint).foreach { file =>
      val lines = new String(Files.readAllBytes(file.toPath), UTF_8).split("\n")
      val updated = parse(lines(1)).transformField {
        case ("operatorPropertiesJson", _) =>
          ("operatorPropertiesJson", JString(f(operatorProperties(file)).json))
      }
      Files.write(file.toPath, s"${lines(0)}\n${compact(render(updated))}".getBytes(UTF_8))
      new File(file.getParentFile, s".${file.getName}.crc").delete()
    }
  }

  // Removes the recorded state orders from the operator metadata, as earlier versions wrote it.
  private def removeStateOrders(checkpoint: File): Unit =
    rewriteStateOrders(checkpoint)(_.copy(leftStateOrder = None, rightStateOrder = None))

  private val legacyEvictionKey = SQLConf.STREAMING_JOIN_LEGACY_EVICT_BY_EVENT_TIME.key

  private val byLeftTime = Some(JoinStateOrder.ByEventTime(1)("leftTime"))
  private val byExpiry = Some(JoinStateOrder.ByColumn(2)("expiry"))

  // Removes confs from the latest offset log entry, as versions without them wrote it.
  private def removeConfs(checkpoint: File, keys: String*): Unit = {
    val offsetsPath = new File(checkpoint, "offsets").getCanonicalPath
    val log = new OffsetSeqLog(spark, offsetsPath)
    val (batchId, offsets) = log.getLatest().get
    val updated = offsets match {
      case o: OffsetSeq =>
        o.copy(metadataOpt = o.metadataOpt.map(m => m.copy(conf = m.conf -- keys)))
      case o: OffsetMap =>
        o.copy(metadata = o.metadata.copy(conf = o.metadata.conf -- keys))
    }
    val path = new Path(offsetsPath, batchId.toString)
    assert(path.getFileSystem(spark.sessionState.newHadoopConf()).delete(path, false))
    assert(log.add(batchId, updated))
  }

  // Copies a bundled checkpoint and points the copied operator metadata at the state schema files
  // of the copy. The bundled metadata names them under the placeholder directory /checkpoint.
  private def copyCheckpointFixture(name: String, checkpoint: File): Unit = {
    Utils.copyDirectory(
      new File(getClass.getResource(s"/structured-streaming/$name/").toURI), checkpoint)
    val metadataDir = new File(checkpoint, "state/0/_metadata/v2")
    metadataDir.listFiles().filter(f => f.isFile && !f.getName.startsWith(".")).foreach { file =>
      val metadata = new String(Files.readAllBytes(file.toPath), UTF_8)
      val updated = metadata.replace("file:/checkpoint/", new Path(checkpoint.toURI).toString + "/")
      assert(updated != metadata, s"No state schema file is named in $file")
      Files.write(file.toPath, updated.getBytes(UTF_8))
    }
  }

  test("V4 restart from a checkpoint without the recorded state order keeps evicting by the " +
      "event time") {
    withJoinConf(4) {
      withTempDir { checkpoint =>
        val (leftInput, rightInput, result) = joinWithExpiry(
          "rightTime BETWEEN leftTime AND leftTime + INTERVAL 10 MINUTES", "left_outer")
        testStream(result)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (1, 100L, 700L), (2, 100L, 700L)), AddData(rightInput, (9, 100L)))),
          CheckNewAnswer(),
          StopStream)
        assert(stateOrders(checkpoint)._1 === byLeftTime)
        removeStateOrders(checkpoint)
        assert(stateOrders(checkpoint)._1 === None)
        testStream(result)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(rightInput, (1, 160L)),
          CheckNewAnswer(Row(1, 160L, 100L)),
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (8, 1000L, 1600L)), AddData(rightInput, (9, 1000L)))),
          CheckNewAnswer(),
          // The cutoff on leftTime is 340 s.
          AddData(rightInput, (9, 1000L)),
          CheckNewAnswer(Row(2, null, 100L)),
          StopStream)
        // The restart records the order.
        assert(stateOrders(checkpoint)._1 === byLeftTime)
      }
    }
  }

  // The legacy mode orders the state by the event time.
  for (legacyFirst <- Seq(true, false)) {
    test("V4 restart fails when the legacy mode changes and the condition bounds another " +
        s"column, legacy first=$legacyFirst") {
      withJoinConf(4) {
        withTempDir { checkpoint =>
          val (leftInput, rightInput, result) =
            joinWithExpiry("rightTime BETWEEN leftTime AND expiry", "left_outer")
          withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> (!legacyFirst).toString) {
            testStream(result)(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              StreamProgressLockedActions(Seq(
                AddData(leftInput, (1, 100L, 700L)), AddData(rightInput, (9, 100L)))),
              CheckNewAnswer(),
              StopStream)
          }
          val (checkpointOrder, queryOrder) =
            if (legacyFirst) (byLeftTime, byExpiry) else (byExpiry, byLeftTime)
          assert(stateOrders(checkpoint)._1 === checkpointOrder)
          withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> legacyFirst.toString) {
            testStream(result)(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              AddData(rightInput, (9, 400L)),
              ExpectFailure[AnalysisException] { e =>
                checkError(
                  e.asInstanceOf[AnalysisException],
                  condition = "STREAMING_JOIN_STATE_V4_CHECKPOINT_INCOMPATIBLE",
                  parameters = Map("side" -> "left",
                    "checkpointOrder" -> checkpointOrder.get.sql,
                    "queryOrder" -> queryOrder.get.sql))
              })
          }
          // The failed restart keeps the recorded order.
          assert(stateOrders(checkpoint)._1 === checkpointOrder)
        }
      }
    }
  }

  // The legacy mode, like earlier versions, evicted left rows only up to the lower cutoff from
  // expiry, so the V4 scan after the restart must start at or below that cutoff.
  test("V4 restart evicts rows between the earlier and the new cutoff") {
    withJoinConf(4) {
      withTempDir { checkpoint =>
        val (leftInput, rightInput, result) = joinWithExpiry("leftTime >= " +
          "rightTime - INTERVAL 10 SECONDS AND expiry >= rightTime - INTERVAL 100 SECONDS",
          "left_outer")
        withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false") {
          testStream(result)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, 900L, 5000L), (8, 1000L, 5000L)),
              AddData(rightInput, (9, 1000L)))),
            CheckNewAnswer(),
            // The watermark is 940 s, and the cutoff from expiry keeps leftTime 900 s.
            AddData(rightInput, (9, 1000L)),
            CheckNewAnswer(),
            StopStream)
        }
        testStream(result)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(rightInput, (9, 1300L)),
          CheckNewAnswer(Row(1, null, 900L)))
      }
    }
  }

  // After the first batch of a run, the V4 scan of the left input starts at the event time's own
  // cutoff, which is above the cutoff from expiry.
  test("V4 range eviction by the event time over several batches of a run") {
    withJoinConf(4) {
      val (leftInput, rightInput, result) = joinWithExpiry("leftTime >= " +
        "rightTime - INTERVAL 10 SECONDS AND expiry >= rightTime - INTERVAL 100 SECONDS",
        "left_outer")
      testStream(result)(
        StreamProgressLockedActions(Seq(
          AddData(leftInput, (1, 900L, 5000L), (8, 1000L, 5000L)),
          AddData(rightInput, (9, 1000L)))),
        CheckNewAnswer(),
        // The watermark is 940 s, so the cutoff on leftTime is 930 s.
        AddData(rightInput, (9, 1000L)),
        CheckNewAnswer(Row(1, null, 900L)),
        StreamProgressLockedActions(Seq(
          AddData(leftInput, (2, 1200L, 5000L)), AddData(rightInput, (9, 1300L)))),
        CheckNewAnswer(),
        // The late-events watermark is 940 s. The previous batch evicted leftTime up to its own
        // cutoff at it, 930 s, so the scan starts there.
        Execute { q =>
          val join = q.lastExecution.executedPlan.collectFirst {
            case j: StreamingSymmetricHashJoinExec => j
          }.get
          assert(join.stateWatermarkPredicates.left.get
            .asInstanceOf[JoinStateValueWatermarkPredicate].prevStateWatermark === Some(929999L))
        },
        // The watermark is 1140 s, so the cutoff on leftTime is 1130 s.
        AddData(rightInput, (2, 1300L)),
        CheckNewAnswer(Row(8, null, 1000L)),
        AddData(rightInput, (9, 1300L)),
        CheckNewAnswer())
    }
  }

  // A legacy-mode restart of a checkpoint that orders the state by the event time works.
  test("V4 restart in the legacy mode of a join evicted by the event time") {
    withJoinConf(4) {
      withTempDir { checkpoint =>
        val (leftInput, rightInput, result) = joinWithExpiry(
          "rightTime BETWEEN leftTime AND leftTime + INTERVAL 10 MINUTES", "left_outer")
        testStream(result)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (1, 100L, 700L), (2, 100L, 700L)), AddData(rightInput, (9, 100L)))),
          CheckNewAnswer(),
          StopStream)
        assert(stateOrders(checkpoint)._1 === byLeftTime)
        withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false") {
          testStream(result)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(rightInput, (1, 160L)),
            CheckNewAnswer(Row(1, 160L, 100L)),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (8, 1000L, 1600L)), AddData(rightInput, (9, 1000L)))),
            CheckNewAnswer(),
            AddData(rightInput, (9, 1000L)),
            CheckNewAnswer(Row(2, null, 100L)))
        }
      }
    }
  }

  test("V4 restart in the legacy mode fails for the right input that is evicted by another " +
      "column") {
    withJoinConf(4) {
      withTempDir { checkpoint =>
        val (leftInput, rightInput, result) =
          joinWithExpiry("rightTime BETWEEN leftTime AND expiry", "right_outer")
        testStream(result)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (1, 100L, 700L)), AddData(rightInput, (9, 100L)))),
          CheckNewAnswer(),
          StopStream)
        withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false") {
          testStream(result)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(rightInput, (9, 400L)),
            ExpectFailure[AnalysisException] { e =>
              checkError(
                e.asInstanceOf[AnalysisException],
                condition = "STREAMING_JOIN_STATE_V4_CHECKPOINT_INCOMPATIBLE",
                parameters = Map("side" -> "right",
                  "checkpointOrder" -> "the column `expiry`",
                  "queryOrder" -> "the event time `leftTime`"))
            })
        }
      }
    }
  }

  // A checkpoint that restores the earlier eviction keeps evicting by the event time with state
  // format version 4, and orders the state by it, as the legacy mode does.
  for (joinType <- Seq("left_outer", "right_outer")) {
    test(s"V4 restart in the legacy mode of a checkpoint with the earlier eviction, $joinType") {
      withJoinConf(4) {
        withTempDir { checkpoint =>
          val (leftInput, rightInput, result) =
            joinWithExpiry("rightTime BETWEEN leftTime AND expiry", joinType)
          withSQLConf(legacyEvictionKey -> "true") {
            testStream(result)(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              StreamProgressLockedActions(Seq(
                AddData(leftInput, (1, 100L, 700L), (2, 100L, 700L)),
                AddData(rightInput, (9, 100L)))),
              CheckNewAnswer(),
              StopStream)
          }
          val orders = stateOrders(checkpoint)
          assert((if (joinType == "left_outer") orders._1 else orders._2) === byLeftTime)
          withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false") {
            testStream(result)(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              AddData(rightInput, (1, 160L)),
              CheckNewAnswer(Row(1, 160L, 100L)),
              StreamProgressLockedActions(Seq(
                AddData(leftInput, (8, 1000L, 1600L)), AddData(rightInput, (9, 1000L)))),
              CheckNewAnswer(),
              AddData(rightInput, (9, 1000L)),
              CheckNewAnswer(Row(2, null, 100L)))
          }
        }
      }
    }
  }

  // The condition bounds the event time, so a row with a NULL event time that the legacy mode
  // stored is evicted after the upgrade.
  test("a stored row whose event time is NULL is evicted after a restart from a checkpoint " +
      "of an earlier version") {
    withJoinConf(2) {
      withTempDir { checkpoint =>
        val (leftInput, rightInput, result) = joinWithExpiry(
          "rightTime BETWEEN leftTime AND leftTime + INTERVAL 10 MINUTES", "left_outer")
        withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false") {
          testStream(result)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, -1L, 700L)), AddData(rightInput, (9, 100L)))),
            CheckNewAnswer(),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (8, 400L, 1000L)), AddData(rightInput, (9, 400L)))),
            CheckNewAnswer(),
            StopStream)
        }
        removeConfs(checkpoint, legacyEvictionKey)
        testStream(result)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(rightInput, (9, 400L)),
          CheckNewAnswer(Row(1, null, null)))
      }
    }
  }

  // Only state format 4 orders the state by the column, and the check covers both inputs.
  for ((version, joinType) <- Seq((2, "left_outer"), (4, "right_outer"))) {
    test(s"restart from a checkpoint without the recorded state order, V$version $joinType") {
      withJoinConf(version) {
        withTempDir { checkpoint =>
          val (leftInput, rightInput, result) =
            joinWithExpiry("rightTime BETWEEN leftTime AND expiry", joinType)
          testStream(result)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, 100L, 700L)), AddData(rightInput, (9, 100L)))),
            CheckNewAnswer(),
            StopStream)
          // Such a checkpoint orders the state as the earlier rules do, by the event time.
          removeStateOrders(checkpoint)
          testStream(result)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(rightInput, (1, 460L)),
            if (version == 4) {
              ExpectFailure[AnalysisException] { e =>
                checkError(
                  e.asInstanceOf[AnalysisException],
                  condition = "STREAMING_JOIN_STATE_V4_CHECKPOINT_INCOMPATIBLE",
                  parameters = Map("side" -> "right",
                    "checkpointOrder" -> "the event time `leftTime`",
                    "queryOrder" -> "the column `expiry`"))
              }
            } else {
              CheckNewAnswer(Row(1, 460L, 100L))
            })
        }
      }
    }
  }

  // The checkpoint has no join output watermark check, so the join keeps the earlier eviction.
  test("V4 restart from an older checkpoint keeps evicting by the event time when the " +
      "condition bounds another column") {
    withJoinConf(4) {
      withTempDir { checkpoint =>
        // A version before this change, with the stream-stream join code of Spark 4.3, wrote this
        // checkpoint from the batches below.
        copyCheckpointFixture("checkpoint-streaming-join-v4-range-on-expiry", checkpoint)
        val (leftInput, rightInput, result) =
          joinWithExpiry("rightTime BETWEEN leftTime AND expiry", "left_outer")
        leftInput.addData((1, 100L, 700L), (2, 100L, 700L))
        rightInput.addData((9, 100L))
        leftInput.addData((8, 400L, 1000L))
        rightInput.addData((9, 400L))
        val logAppender = new LogAppender("earlier eviction by expiry")
        withLogAppender(logAppender, level = Some(Level.WARN)) {
          testStream(result)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            // The watermark is 340 s, which the cutoff from expiry applies to leftTime.
            AddData(rightInput, (9, 400L)),
            CheckNewAnswer(Row(1, null, 100L), Row(2, null, 100L)),
            AddData(rightInput, (1, 460L)),
            CheckNewAnswer(),
            StopStream)
        }
        // A new checkpoint would evict the left input by expiry, so no other bound is needed.
        val earlierEviction = warnings(logAppender, earlierEvictionWarning)
        assert(earlierEviction.nonEmpty &&
          !earlierEviction.exists(_.contains(unevaluableBoundRemedy)))
        assert(stateOrders(checkpoint) ===
          (byLeftTime, Some(JoinStateOrder.ByEventTime(1)("rightTime"))))
      }
    }
  }

  // The output keeps expiry, so that the state schema does not change with the condition.
  private def joinKeepingExpiry(
      leftInput: MemoryStream[(Int, Long, Long)],
      rightInput: MemoryStream[(Int, Long)],
      range: String): DataFrame = {
    val left = leftInput.toDF().toDF("leftKey", "start", "end")
      .select($"leftKey", timestamp_seconds($"start").as("leftTime"),
        timestamp_seconds($"end").as("expiry"))
      .withWatermark("leftTime", "60 seconds")
    val right = rightInput.toDF().toDF("rightKey", "time")
      .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
      .withWatermark("rightTime", "60 seconds")
    left.join(right, expr(s"leftKey = rightKey AND $range"), "left_outer")
      .select($"leftKey", $"rightTime".cast("long").as("matchTime"), $"leftTime".cast("long"),
        $"expiry".cast("long"))
  }

  // State format 4 indexed the left row by leftTime, which the new condition no longer bounds, so
  // evicting it by expiry through that index would lose the match at 460 s.
  for (version <- Seq(2, 4)) {
    test(s"restart after a condition change that orders the state by another column, V$version") {
      withJoinConf(version) {
        withTempDir { checkpoint =>
          val leftInput = MemoryStream[(Int, Long, Long)]
          val rightInput = MemoryStream[(Int, Long)]
          testStream(joinKeepingExpiry(leftInput, rightInput,
              "rightTime BETWEEN leftTime AND leftTime + INTERVAL 10 MINUTES"))(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, 100L, 2000L)), AddData(rightInput, (9, 100L)))),
            CheckNewAnswer(),
            StopStream)
          val restart = Seq(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (8, 400L, 3000L)), AddData(rightInput, (9, 400L)))))
          val afterRestart = if (version == 4) {
            Seq(ExpectFailure[AnalysisException] { e =>
              checkError(
                e.asInstanceOf[AnalysisException],
                condition = "STREAMING_JOIN_STATE_V4_CHECKPOINT_INCOMPATIBLE",
                parameters = Map("side" -> "left",
                  "checkpointOrder" -> "the event time `leftTime`",
                  "queryOrder" -> "the column `expiry`"))
            })
          } else {
            // The watermark is 340 s, below expiry.
            Seq(CheckNewAnswer(),
              AddData(rightInput, (9, 400L)), CheckNewAnswer(),
              AddData(rightInput, (1, 460L)), CheckNewAnswer(Row(1, 460L, 100L, 2000L)))
          }
          testStream(joinKeepingExpiry(leftInput, rightInput,
            "rightTime BETWEEN leftTime AND expiry"))(restart ++ afterRestart: _*)
          if (version == 4) {
            assert(stateOrders(checkpoint)._1 === byLeftTime)
          }
        }
      }
    }
  }

  // The event time of the left input is a window, which the condition does not bound. Earlier
  // versions applied the cutoff from expiry to the end of the window, and emitted (1, null) at the
  // watermark 340 s, before its match at 460 s. The output keeps the whole window: with only its
  // start, the optimizer would replace the window by its start below the join, and the input
  // would have no event time.
  for (version <- Seq(2, 4)) {
    test(s"range eviction uses the bounded column of an input with a window event time, " +
        s"V$version") {
      withJoinConf(version) {
        val leftInput = MemoryStream[(Int, Long, Long)]
        val rightInput = MemoryStream[(Int, Long)]
        val left = leftInput.toDF().toDF("leftKey", "start", "end")
          .select($"leftKey", window(timestamp_seconds($"start"), "10 seconds").as("leftWindow"),
            timestamp_seconds($"end").as("expiry"))
          .withWatermark("leftWindow", "60 seconds")
        val right = rightInput.toDF().toDF("rightKey", "time")
          .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
          .withWatermark("rightTime", "60 seconds")
        val result = left.join(right,
            expr("leftKey = rightKey AND rightTime BETWEEN leftWindow.start AND expiry"),
            "left_outer")
          .select($"leftKey", $"rightTime".cast("long"), $"leftWindow")
        val firstWindow = Row(new java.sql.Timestamp(100000L), new java.sql.Timestamp(110000L))
        testStream(result)(
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (1, 100L, 700L), (2, 100L, 700L)), AddData(rightInput, (9, 100L)))),
          CheckNewAnswer(),
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (8, 400L, 1000L)), AddData(rightInput, (9, 400L)))),
          CheckNewAnswer(),
          AddData(rightInput, (9, 400L)),
          CheckNewAnswer(),
          AddData(rightInput, (1, 460L)),
          CheckNewAnswer(Row(1, 460L, firstWindow)),
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (8, 1000L, 1600L)), AddData(rightInput, (9, 1000L)))),
          CheckNewAnswer(),
          AddData(rightInput, (9, 1100L)),
          CheckNewAnswer(Row(2, null, firstWindow)))
      }
    }
  }

  // A checkpoint of an earlier version restores the earlier eviction. State format version 2
  // orders nothing by the evicting column, so a join that feeds the sink directly switches to the
  // new eviction and keeps the match at 460 s. Under an aggregation it keeps the earlier eviction,
  // see StreamingJoinOutputWatermarkSuite.
  test("V2 restart of a join that feeds the sink from a checkpoint of an earlier version") {
    withJoinConf(2) {
      withTempDir { checkpoint =>
        val (leftInput, rightInput, result) =
          joinWithExpiry("rightTime BETWEEN leftTime AND expiry", "left_outer")
        withSQLConf(legacyEvictionKey -> "true") {
          testStream(result)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, 100L, 700L), (2, 100L, 700L)),
              AddData(rightInput, (9, 100L)))),
            CheckNewAnswer(),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (8, 400L, 1000L)), AddData(rightInput, (9, 400L)))),
            CheckNewAnswer(),
            StopStream)
        }
        removeConfs(checkpoint, legacyEvictionKey)
        testStream(result)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          // The watermark is 340 s, below expiry.
          AddData(rightInput, (9, 400L)),
          CheckNewAnswer(),
          AddData(rightInput, (1, 460L)),
          CheckNewAnswer(Row(1, 460L, 100L)))
      }
    }
  }

  // An inner join whose inputs have no watermark in the first run, so state format 4 stores their
  // rows in random buckets. The second run adds watermarks.
  private def joinAddingWatermarks(
      leftInput: MemoryStream[(Int, Long)],
      rightInput: MemoryStream[(Int, Long)],
      condition: String,
      leftWatermark: Boolean,
      rightWatermark: Boolean): DataFrame = {
    val left = leftInput.toDF().toDF("leftKey", "time")
      .select($"leftKey", timestamp_seconds($"time").as("leftTime"))
    val right = rightInput.toDF().toDF("rightKey", "time")
      .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
    (if (leftWatermark) left.withWatermark("leftTime", "0 seconds") else left)
      .join(if (rightWatermark) right.withWatermark("rightTime", "0 seconds") else right,
        expr(s"leftKey = rightKey AND $condition"))
      .select($"leftKey", $"leftTime".cast("long"), $"rightTime".cast("long"))
  }

  // The other input's range scan reads the left state only near each right row's time, so it
  // would never match the left row stored in a random bucket.
  test("V4 restart fails when a range scan would read the state that random buckets hold") {
    withJoinConf(4) {
      withTempDir { checkpoint =>
        val leftInput = MemoryStream[(Int, Long)]
        val rightInput = MemoryStream[(Int, Long)]
        val range = "leftTime BETWEEN rightTime - INTERVAL 10 MINUTES AND " +
          "rightTime + INTERVAL 10 MINUTES"
        testStream(joinAddingWatermarks(leftInput, rightInput, range, false, false))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(leftInput, (1, 1000L)),
          CheckNewAnswer(),
          StopStream)
        testStream(joinAddingWatermarks(leftInput, rightInput, range, true, true))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(rightInput, (1, 1100L)),
          ExpectFailure[AnalysisException] { e =>
            checkError(
              e.asInstanceOf[AnalysisException],
              condition = "STREAMING_JOIN_STATE_V4_CHECKPOINT_INCOMPATIBLE",
              parameters = Map("side" -> "left",
                "checkpointOrder" -> "random buckets",
                "queryOrder" -> "the event time `leftTime`"))
          })
      }
    }
  }

  // Even without a range, the left row stored in a random bucket sits at a bucket timestamp, which
  // the restarted query, ordering the left state by its event time, never reads.
  test("V4 restart from random buckets to an event-time order fails for a key-only join") {
    withJoinConf(4) {
      withTempDir { checkpoint =>
        val leftInput = MemoryStream[(Int, Long)]
        val rightInput = MemoryStream[(Int, Long)]
        testStream(joinAddingWatermarks(leftInput, rightInput, "true", false, false))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(leftInput, (1, 1000L)),
          CheckNewAnswer(),
          StopStream)
        testStream(joinAddingWatermarks(leftInput, rightInput, "true", true, false))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(rightInput, (1, 1100L)),
          ExpectFailure[AnalysisException] { e =>
            checkError(
              e.asInstanceOf[AnalysisException],
              condition = "STREAMING_JOIN_STATE_V4_CHECKPOINT_INCOMPATIBLE",
              parameters = Map("side" -> "left",
                "checkpointOrder" -> "random buckets",
                "queryOrder" -> "the event time `leftTime`"))
          })
      }
    }
  }

  // The other way, the restarted query reads every stored left row of a key, so it keeps the
  // match of the left row that the first run stored by its event time, which is never evicted.
  test("V4 restart from an event-time order to random buckets keeps the stored rows' matches") {
    withJoinConf(4) {
      withTempDir { checkpoint =>
        val leftInput = MemoryStream[(Int, Long)]
        val rightInput = MemoryStream[(Int, Long)]
        testStream(joinAddingWatermarks(leftInput, rightInput, "true", true, false))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(leftInput, (1, 1000L)),
          CheckNewAnswer(),
          StopStream)
        val logAppender = new LogAppender("restart to random buckets")
        withLogAppender(logAppender, level = Some(Level.WARN)) {
          testStream(joinAddingWatermarks(leftInput, rightInput, "true", false, false))(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(rightInput, (1, 1100L)),
            CheckNewAnswer(Row(1, 1000L, 1100L)))
        }
        assert(logAppender.loggingEvents.exists(_.getMessage.getFormattedMessage.contains(
          "orders the state of the left input of a stream-stream join by the event time")))
      }
    }
  }

  // The left input is bounded only through leftEnd, a number of seconds that eviction cannot
  // evaluate as a time, either directly or through arithmetic inside a cast. The left row
  // (1, leftTime 100 s, leftEnd 2000 s) still matches the right row at 460 s.
  private def joinBoundedThroughNumber(bound: String, joinType: String)
      : (MemoryStream[(Int, Long, Long)], MemoryStream[(Int, Long)], DataFrame) = {
    val leftInput = MemoryStream[(Int, Long, Long)]
    val rightInput = MemoryStream[(Int, Long)]
    val left = leftInput.toDF().toDF("leftKey", "start", "end")
      .select($"leftKey", timestamp_seconds($"start").as("leftTime"),
        (if (bound == "arithmetic") $"end" - 60 else $"end").as("leftEnd"))
      .withWatermark("leftTime", "60 seconds")
    val right = rightInput.toDF().toDF("rightKey", "time")
      .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
      .withWatermark("rightTime", "60 seconds")
    val range = if (bound == "arithmetic") {
      "rightTime <= CAST(leftEnd + 60 AS TIMESTAMP)"
    } else {
      "CAST(rightTime AS BIGINT) <= leftEnd"
    }
    val result = left.join(right,
        expr(s"leftKey = rightKey AND rightTime >= leftTime AND $range"), joinType)
      .select($"leftKey", $"rightTime".cast("long").as("matchTime"), $"leftTime".cast("long"))
    (leftInput, rightInput, result)
  }

  private def untilMatchAt460(
      leftInput: MemoryStream[(Int, Long, Long)],
      rightInput: MemoryStream[(Int, Long)],
      unmatched: Seq[Row],
      matches: Boolean): Seq[StreamAction] = Seq(
    StreamProgressLockedActions(Seq(
      AddData(leftInput, (1, 100L, 2000L)), AddData(rightInput, (9, 100L)))),
    CheckNewAnswer(),
    StreamProgressLockedActions(Seq(
      AddData(leftInput, (8, 400L, 2000L)), AddData(rightInput, (9, 400L)))),
    CheckNewAnswer(),
    // The watermark is 340 s.
    AddData(rightInput, (9, 400L)),
    CheckNewAnswer(unmatched: _*),
    AddData(rightInput, (1, 460L)),
    CheckNewAnswer((if (matches) Seq(Row(1, 460L, 100L)) else Nil): _*))

  private val neverEvictedWarning = "is never evicted, so its state grows without limit"
  private val earlierEvictionWarning = "The checkpoint keeps the earlier eviction of the left input"
  private val unevaluableBoundRemedy = "so also bound the event time of that input, or a " +
    "TIMESTAMP column of it, by the other input's watermark"

  private def warnings(logAppender: LogAppender, text: String): Seq[String] =
    logAppender.loggingEvents.map(_.getMessage.getFormattedMessage).filter(_.contains(text)).toSeq

  for {
    version <- Seq(2, 4)
    bound <- Seq("number", "arithmetic")
  } {
    test(s"an input bounded only through a $bound is not evicted, V$version") {
      withJoinConf(version) {
        val (leftInput, rightInput, result) = joinBoundedThroughNumber(bound, "inner")
        val logAppender = new LogAppender("never evicted input")
        withLogAppender(logAppender, level = Some(Level.WARN)) {
          testStream(result)(untilMatchAt460(leftInput, rightInput, Nil, matches = true): _*)
        }
        val neverEvicted = warnings(logAppender, neverEvictedWarning)
        assert(neverEvicted.size == 1 &&
          neverEvicted.head.contains("The left input of a stream-stream INNER join"))
      }
    }

    test(s"an outer join of an input bounded only through a $bound is rejected, V$version") {
      withJoinConf(version) {
        val (leftInput, _, result) = joinBoundedThroughNumber(bound, "left_outer")
        testStream(result)(
          AddData(leftInput, (1, 100L, 2000L)),
          expectNotEvicted("left", "LEFT OUTER"))
      }
    }
  }

  // An inner join with watermarks and no range condition was never evicted, and gets no warning.
  test("an input with no range condition logs no warning") {
    withJoinConf(2) {
      val leftInput = MemoryStream[(Int, Long)]
      val rightInput = MemoryStream[(Int, Long)]
      val left = leftInput.toDF().toDF("leftKey", "time")
        .select($"leftKey", timestamp_seconds($"time").as("leftTime"))
        .withWatermark("leftTime", "60 seconds")
      val right = rightInput.toDF().toDF("rightKey", "time")
        .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
        .withWatermark("rightTime", "60 seconds")
      val result = left.join(right, expr("leftKey = rightKey"))
        .select($"leftKey", $"leftTime".cast("long"), $"rightTime".cast("long"))
      val logAppender = new LogAppender("no range condition")
      withLogAppender(logAppender, level = Some(Level.WARN)) {
        testStream(result)(
          AddData(leftInput, (1, 100L)),
          CheckNewAnswer(),
          AddData(rightInput, (1, 500L)),
          CheckNewAnswer(Row(1, 100L, 500L)))
      }
      assert(warnings(logAppender, neverEvictedWarning).isEmpty)
      assert(warnings(logAppender, earlierEvictionWarning).isEmpty)
    }
  }

  // A checkpoint that restores the earlier eviction, with state format version 2 and no stateful
  // operator after the join: either join keeps the earlier eviction by leftTime, which loses the
  // match at 460 s, and the outer join emits (1, null) at 340 s. The restart logs a warning.
  for (joinType <- Seq("inner", "left_outer")) {
    test(s"V2 restart from the earlier eviction of an input bounded only through a number, " +
        s"$joinType") {
      withJoinConf(2) {
        withTempDir { checkpoint =>
          val (leftInput, rightInput, result) = joinBoundedThroughNumber("number", joinType)
          val actions = untilMatchAt460(leftInput, rightInput,
            if (joinType == "inner") Nil else Seq(Row(1, null, 100L)), matches = false)
          // As a checkpoint of an earlier version restores them.
          withSQLConf(legacyEvictionKey -> "true",
              SQLConf.STREAMING_JOIN_LEGACY_COUNT_INEXACT_CUTOFF_TERMS_AS_EXACT.key -> "true") {
            testStream(result)(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath) +:
                actions.take(2) :+ StopStream: _*)
          }
          val logAppender = new LogAppender("earlier eviction")
          withLogAppender(logAppender, level = Some(Level.WARN)) {
            testStream(result)(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath) +:
                actions.drop(2): _*)
          }
          // A new checkpoint would not evict the left input, so the warning names the remedy.
          val earlierEviction = warnings(logAppender, earlierEvictionWarning)
          assert(earlierEviction.nonEmpty &&
            earlierEviction.forall(_.contains(unevaluableBoundRemedy)))
          assert(warnings(logAppender, neverEvictedWarning).isEmpty)
        }
      }
    }
  }
}
