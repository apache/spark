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

import org.apache.spark.sql.{AnalysisException, Column, DataFrame, Row}
import org.apache.spark.sql.catalyst.analysis.StreamingJoinHelper
import org.apache.spark.sql.execution.streaming.checkpointing.{OffsetMap, OffsetSeq, OffsetSeqLog}
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinExec
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinHelper.JoinStateValueWatermarkPredicate
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.tags.StreamingSQLTest
import org.apache.spark.util.Utils

@StreamingSQLTest
class StreamingJoinRangeEvictionSuite extends StateStoreMetricsTest {
  import testImplicits._

  private def withJoinConf(version: Int, confs: (String, String)*)(f: => Unit): Unit = {
    withSQLConf(Seq(
      SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key -> version.toString,
      SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider].getName,
      SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") ++ confs: _*)(f)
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
  // matches. `between` and `interval` bound both inputs and `upper` bounds only the left one. The
  // full outer case uses `between`, which bounds both inputs and evicts the left one by expiry, not
  // by its event time.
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
  // session time zone, so the date of day 5 ends the range at day 5 08:00 UTC in
  // America/Los_Angeles and at day 5 00:00 UTC in UTC.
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

  // A cast that can fail, from STRING, DOUBLE or VARIANT, is not picked outside TRY mode, in either
  // ANSI mode, so eviction never evaluates it, and a new checkpoint does not evict such an input.
  // Only that a stored row whose value does not cast fails no batch is checked here. By default the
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

  // The left input is bounded only through `cast` of leftEnd, CAST(leftEnd AS TIMESTAMP) by
  // default, where `bound` computes leftEnd from the STRING column end. Built under the session
  // confs of each run, as a user's restarted query is.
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
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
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
  // warning names the remedy, as for any input that a new checkpoint would not evict.
  test("V2 restart from the earlier eviction of an input bounded only through a cast that can " +
      "fail names the remedy") {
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
          removeConfs(checkpoint, legacyEvictionKey)
          val logAppender = new LogAppender("earlier eviction through a string cast")
          withLogAppender(logAppender, level = Some(Level.WARN)) {
            testStream(joinWithCastEnd(leftInput, rightInput, $"end"))(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              AddData(rightInput, (9, 100L)),
              CheckNewAnswer(),
              StopStream)
          }
          val earlierEviction = warnings(logAppender, earlierEvictionWarning)
          assert(earlierEviction.nonEmpty &&
            earlierEviction.forall(_.contains(unevaluableBoundRemedy)))
        }
      }
    }
  }

  // A checkpoint of an earlier version keeps evicting an input bounded only through a DATE cast by
  // its event time, and says so. A new checkpoint evicts that input by the cast, so starting from
  // one is enough: the warning gives no advice to bound the event time too or to use try_cast.
  for (version <- Seq(2, 4)) {
    test(s"restart from the earlier eviction of an input bounded through a DATE cast needs " +
        s"only a new checkpoint, V$version") {
      withJoinConf(version) {
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
          withTempDir { checkpoint =>
            val (leftInput, rightInput, result) = joinWithCastDate("left_outer")
            withSQLConf(legacyEvictionKey -> "true") {
              testStream(result)(
                StartStream(checkpointLocation = checkpoint.getCanonicalPath),
                StreamProgressLockedActions(Seq(
                  AddData(leftInput, (1, 86400L, 5)), AddData(rightInput, (9, 86400L)))),
                CheckNewAnswer(),
                StopStream)
            }
            removeConfs(checkpoint, legacyEvictionKey)
            val logAppender = new LogAppender("earlier eviction through a DATE cast")
            withLogAppender(logAppender, level = Some(Level.WARN)) {
              testStream(result)(
                StartStream(checkpointLocation = checkpoint.getCanonicalPath),
                AddData(rightInput, (9, 86400L)),
                CheckNewAnswer(),
                StopStream)
            }
            val earlierEviction = warnings(logAppender, earlierEvictionWarning)
            assert(earlierEviction.nonEmpty &&
              earlierEviction.forall(w => !w.contains(unevaluableBoundRemedy)))
          }
        }
      }
    }
  }

  // A NULL leftEnd makes the cast NULL, so the row can never match.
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

  // The session time zone changes the value of a cast from DATE or TIMESTAMP_NTZ. A restart in
  // another zone joins and evicts by the cast in the new zone, with every state format: state
  // format 4 orders the state by the event time, and evicts by the cast by a scan of the state.
  for {
    version <- Seq(2, 4)
    source <- Seq("date", "timestamp_ntz")
  } {
    test(s"restart after a change of the time zone of a cast from $source joins and evicts by " +
        s"the new zone, V$version") {
      withJoinConf(version) {
        withTempDir { checkpoint =>
          val leftInput = MemoryStream[(Int, Long, String)]
          val rightInput = MemoryStream[(Int, Long)]
          // The end of key 1 and 2 casts to 86400 in UTC and 115200 in America/Los_Angeles for a
          // date, and to 600 and 29400 for a TIMESTAMP_NTZ. Key 8 ends later.
          val (bound, end, laterEnd, matchTime, between) = source match {
            case "date" => (to_date($"end"), "1970-01-02", "1970-01-10", 100000L, 105060L)
            case _ => (to_timestamp_ntz($"end"), "1970-01-01 00:10:00", "1970-01-10 00:00:00",
              20000L, 20060L)
          }
          withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
            testStream(joinWithCastEnd(leftInput, rightInput, bound))(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              StreamProgressLockedActions(Seq(
                AddData(leftInput, (1, 100L, end), (2, 100L, end)),
                AddData(rightInput, (9, 100L)))),
              CheckNewAnswer(),
              StopStream)
          }
          withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
            testStream(joinWithCastEnd(leftInput, rightInput, bound))(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              // Within the end of key 2 only in the new zone.
              AddData(rightInput, (2, matchTime)),
              CheckNewAnswer(Row(2, matchTime, 100L)),
              // A watermark between the end of key 1 in UTC and in the new zone: eviction reads
              // the cast in the new zone, so key 1 is not evicted yet.
              StreamProgressLockedActions(Seq(
                AddData(leftInput, (7, between, laterEnd)), AddData(rightInput, (9, between)))),
              CheckNewAnswer(),
              AddData(rightInput, (9, between)),
              CheckNewAnswer(),
              StreamProgressLockedActions(Seq(
                AddData(leftInput, (8, 200000L, laterEnd)), AddData(rightInput, (9, 200000L)))),
              CheckNewAnswer(),
              // The watermark passes the end of key 1 in the new zone, so its row is emitted.
              AddData(rightInput, (9, 200000L)),
              CheckNewAnswer(Row(1, null, 100L)))
          }
        }
      }
    }
  }

  // A checkpoint of Spark 4.4 or earlier records no evictByEventTime and restores it as true, so
  // it keeps evicting the input by its event time with the cutoff from the cast, with every state
  // format: the left row of key 1 is evicted and emitted once the watermark passes its leftTime,
  // and a later right row within its leftDate no longer matches it.
  for (version <- Seq(2, 4)) {
    test(s"restart from a checkpoint of Spark 4.4 or earlier keeps the earlier eviction of an " +
        s"input bounded through a cast, V$version") {
      withJoinConf(version) {
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
          withTempDir { checkpoint =>
            val (day, hour) = (86400L, 3600L)
            val (leftInput, rightInput, result) = joinWithCastDate("left_outer")
            withSQLConf(legacyEvictionKey -> "true") {
              testStream(result)(
                StartStream(checkpointLocation = checkpoint.getCanonicalPath),
                StreamProgressLockedActions(Seq(
                  AddData(leftInput, (1, day, 5)), AddData(rightInput, (9, day)))),
                CheckNewAnswer(),
                StopStream)
            }
            removeConfs(checkpoint, legacyEvictionKey)
            testStream(result)(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              StreamProgressLockedActions(Seq(
                AddData(leftInput, (8, 3 * day, 9)), AddData(rightInput, (9, 3 * day)))),
              CheckNewAnswer(),
              AddData(rightInput, (9, 3 * day)),
              CheckNewAnswer(Row(1, null, day)),
              AddData(rightInput, (1, 3 * day + 2 * hour)),
              CheckNewAnswer())
          }
        }
      }
    }
  }

  // The legacy mode evicts by the event time with the cutoff solved over the whole input, so a
  // restart in it of a join whose input a new checkpoint evicted by a cast keeps its answer with
  // every state format: state format 4 orders the state by the event time either way.
  for (version <- Seq(2, 4)) {
    test(s"restart in the legacy mode of an input that is evicted by a cast, V$version") {
      withJoinConf(version) {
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
                AddData(rightInput, (1, 90000L)),
                CheckNewAnswer(Row(1, 90000L, 86400L)))
            }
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

  // The right input is bounded only through its DATE column cast to TIMESTAMP, and the left one
  // by its event time, so the right input is evicted by the cast, and the right and full outer
  // joins emit its unmatched rows once the watermark passes their date.
  for (version <- Seq(2, 4); joinType <- Seq("right_outer", "full_outer")) {
    test(s"a $joinType join evicts a right input bounded only through a cast column by the " +
        s"cast, V$version") {
      withJoinConf(version, SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
        val leftInput = MemoryStream[(Int, Long)]
        val rightInput = MemoryStream[(Int, Long, Int)]
        val left = leftInput.toDF().toDF("leftKey", "time")
          .select($"leftKey", timestamp_seconds($"time").as("leftTime"))
          .withWatermark("leftTime", "60 seconds")
        val right = rightInput.toDF().toDF("rightKey", "time", "day")
          .select($"rightKey", timestamp_seconds($"time").as("rightTime"),
            date_add(lit("1970-01-01").cast("date"), $"day").as("rightDate"))
          .withWatermark("rightTime", "60 seconds")
        val result = left.join(right, expr("leftKey = rightKey AND " +
            "CAST(rightDate AS TIMESTAMP) >= leftTime AND " +
            "leftTime >= rightTime - INTERVAL 1 HOUR"), joinType)
          .select($"leftKey", $"rightKey")
        testStream(result)(
          AddData(rightInput, (1, 100L, 0)),
          CheckNewAnswer(),
          // The watermark becomes 29940 s, past the date of both right rows, which cast to 0.
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (9, 30000L)), AddData(rightInput, (2, 30000L, 0)))),
          CheckNewAnswer(),
          AddData(leftInput, (9, 30001L)),
          CheckNewAnswer(Row(null, 1), Row(null, 2)))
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

  // With both watermarks, the other input of a full outer join whose condition bounds only one
  // input is not evicted, so its unmatched rows are never emitted, as in earlier versions. The
  // watermark direction check rejects such a new join, so the test runs a new query that accepts
  // the unsafe watermark direction. With the left watermark only, the condition bounds the right
  // input, which has no watermark, and that query evicts it; a query restarted from a checkpoint
  // of an earlier version would evict neither input.
  for (version <- Seq(2, 4)) {
    Seq(true, false).foreach { rightWatermark =>
      test(s"full outer join whose condition bounds only one input, V$version, " +
          s"rightWatermark=$rightWatermark") {
        withJoinConf(version,
            SQLConf.STREAMING_JOIN_LEGACY_ACCEPT_UNSAFE_WATERMARK_DIRECTION.key -> "true") {
          val leftInput = MemoryStream[(Int, Long)]
          val rightInput = MemoryStream[(Int, Long)]
          val left = leftInput.toDF().toDF("leftKey", "time")
            .select($"leftKey", timestamp_seconds($"time").as("leftTime"))
            .withWatermark("leftTime", "10 seconds")
          val rightRows = rightInput.toDF().toDF("rightKey", "time")
            .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
          val right =
            if (rightWatermark) rightRows.withWatermark("rightTime", "10 seconds") else rightRows
          // With both watermarks, the condition bounds only the left input. With the left
          // watermark only, it bounds only the right input, which has no watermark.
          val range = if (rightWatermark) {
            "leftTime > rightTime - INTERVAL 10 MINUTES"
          } else {
            "rightTime > leftTime - INTERVAL 10 MINUTES"
          }
          val result = left.join(right, expr(s"leftKey = rightKey AND $range"), "full_outer")
            .select($"leftKey", $"leftTime".cast("long"), $"rightKey",
              $"rightTime".cast("long"))
          val laterBatches = if (rightWatermark) {
            Seq(
              StreamProgressLockedActions(Seq(
                AddData(leftInput, (5, 3000L)), AddData(rightInput, (5, 3000L)))),
              // The left row at 100 is evicted and emitted; the right rows stay in state.
              CheckNewAnswer(Row(1, 100L, null, null), Row(5, 3000L, 5, 3000L)),
              AddData(rightInput, (6, 3000L)),
              CheckNewAnswer(Row(3, 2000L, null, null)),
              assertNumStateRows(total = 5, updated = 7))
          } else {
            Seq(
              StreamProgressLockedActions(Seq(
                AddData(leftInput, (5, 3000L)), AddData(rightInput, (5, 3000L)))),
              // The right input, which has no watermark, is evicted by rightTime at the left
              // watermark minus 10 minutes, so its row at 100 is emitted (SPARK-61990).
              CheckNewAnswer(Row(5, 3000L, 5, 3000L), Row(null, null, 2, 100L)),
              // The left input is not evicted, so the left row at 100 still matches, and the right
              // row at 2000 is emitted at the next cutoff.
              AddData(rightInput, (1, 100L)),
              CheckNewAnswer(Row(1, 100L, 1, 100L), Row(null, null, 4, 2000L)))
          }
          testStream(result)(Seq[StreamAction](
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, 100L)), AddData(rightInput, (2, 100L)))),
            CheckNewAnswer(),
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (3, 2000L)), AddData(rightInput, (4, 2000L)))),
            CheckNewAnswer()) ++ laterBatches: _*)
        }
      }
    }
  }

  // A left semi join processes its right input first. The right row and the left row of the
  // second batch match, and lie between the late-events watermark (0) and the eviction watermark
  // (10 h). The condition bounds re itself through lt <= re, so the right input is evicted by re
  // at its own cutoff, 10 h, and the right row at 8 h is in the eviction range. The left semi
  // join still stores it: at the late-events watermark, no exact cutoff shows that the left row
  // of the same batch, which probes after it, cannot match it.
  for (version <- Seq(2, 4)) {
    test(s"left semi join stores a right row in the eviction range that a later left row of " +
        s"the batch matches, V$version") {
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

  // In state format 4, the extra conjunct gives the right input a value predicate on rightTime, so
  // that the right joiner asks for the offsets of a range scan. That solve skips both bounds, the
  // first because its length, a per-row day-time interval, is not known in advance and the
  // second because it casts an event time, so the joiner reads every stored left row of the key.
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

  private val legacyEvictionKey = SQLConf.STREAMING_JOIN_LEGACY_EVICT_BY_EVENT_TIME.key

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
    // Only state format versions 3 and 4 write version 2 operator metadata, which names the state
    // schema files.
    val metadataDir = new File(checkpoint, "state/0/_metadata/v2")
    Option(metadataDir.listFiles()).getOrElse(Array.empty[File])
      .filter(f => f.isFile && !f.getName.startsWith(".")).foreach { file =>
        val metadata = new String(Files.readAllBytes(file.toPath), UTF_8)
        val updated =
          metadata.replace("file:/checkpoint/", new Path(checkpoint.toURI).toString + "/")
        assert(updated != metadata, s"No state schema file is named in $file")
        Files.write(file.toPath, updated.getBytes(UTF_8))
      }
  }

  // State format version 4 orders the state by the event time in either mode, and evicts an input
  // by expiry by a scan of its state, so a change of the mode keeps the state and its matches. The
  // right outer join evicts its right input, the left DataFrame, by expiry too.
  for (joinType <- Seq("left_outer", "right_outer"); legacyFirst <- Seq(true, false)) {
    test("V4 restart keeps the state of an input evicted by another column when the legacy mode " +
        s"changes, $joinType, legacy first=$legacyFirst") {
      withJoinConf(4) {
        withTempDir { checkpoint =>
          val (leftInput, rightInput, result) =
            joinWithExpiry("rightTime BETWEEN leftTime AND expiry", joinType)
          withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> (!legacyFirst).toString) {
            testStream(result)(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              StreamProgressLockedActions(Seq(
                AddData(leftInput, (1, 100L, 700L), (2, 100L, 700L)),
                AddData(rightInput, (9, 100L)))),
              CheckNewAnswer(),
              StopStream)
          }
          withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> legacyFirst.toString) {
            testStream(result)(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              AddData(rightInput, (1, 160L)),
              CheckNewAnswer(Row(1, 160L, 100L)),
              StreamProgressLockedActions(Seq(
                AddData(leftInput, (8, 1000L, 1600L)), AddData(rightInput, (9, 1000L)))),
              CheckNewAnswer(),
              // Both modes evict the left rows at the watermark 940 s.
              AddData(rightInput, (9, 1000L)),
              CheckNewAnswer(Row(2, null, 100L)))
          }
        }
      }
    }
  }

  // State format 4 indexes the auctions by aTime and evicts them by expires, by a scan of their
  // state. The watermark 190 s evicts (1, 100 s, 150 s) but keeps (1, 100 s, 300 s), of the same
  // key and event time, so the bid at 250 s still matches it. It keeps (4, 100 s, 300 s) the same
  // way, with its matched flag, so the left outer join never emits it with NULLs, although no
  // later bid matches it. The result is the batch answer.
  for (version <- Seq(2, 4); joinType <- Seq("inner", "left_outer")) {
    test("eviction by another column keeps the other rows of a key and event time, " +
        s"V$version $joinType") {
      withJoinConf(version) {
        val auctionInput = MemoryStream[(Int, Long, Option[Long])]
        val bidInput = MemoryStream[(Int, Long)]
        val auctions = auctionInput.toDF().toDF("id", "start", "end")
          .select($"id", timestamp_seconds($"start").as("aTime"),
            timestamp_seconds($"end").as("expires"))
          .withWatermark("aTime", "10 seconds")
        val bids = bidInput.toDF().toDF("auction", "time")
          .select($"auction", timestamp_seconds($"time").as("bTime"))
          .withWatermark("bTime", "10 seconds")
        val result = auctions
          .join(bids, expr("id = auction AND bTime BETWEEN aTime AND expires"), joinType)
          .select($"id", $"expires".cast("long"), $"bTime".cast("long"))
        def batch(auctionRows: Seq[(Int, Long, Option[Long])], bids: (Int, Long)*): StreamAction =
          StreamProgressLockedActions(
            (if (auctionRows.isEmpty) Nil else Seq(AddData(auctionInput, auctionRows: _*))) :+
              AddData(bidInput, bids: _*))
        val matches = Seq(Row(1, 150L, 105L), Row(1, 300L, 105L), Row(1, 300L, 250L),
          Row(4, 150L, 105L), Row(4, 300L, 105L), Row(7, 1000L, 1000L), Row(6, 2000L, 2000L))
        val unmatched = if (joinType == "left_outer") {
          Seq(Row(2, 120L, null), Row(3, null, null), Row(5, 196L, null), Row(8, 210L, null))
        } else {
          Nil
        }
        testStream(result)(
          batch(Seq((1, 100L, Some(150L)), (1, 100L, Some(300L)), (2, 100L, Some(120L)),
            (3, 100L, None), (4, 100L, Some(150L)), (4, 100L, Some(300L))), (1, 105L), (4, 105L)),
          ProcessAllAvailable(),
          batch(Seq((8, 200L, Some(210L))), (9, 200L)),
          ProcessAllAvailable(),
          batch(Seq((5, 195L, Some(196L))), (9, 199L)),
          ProcessAllAvailable(),
          // The watermark is 190 s.
          batch(Nil, (1, 250L)),
          ProcessAllAvailable(),
          batch(Seq((7, 1000L, Some(1000L))), (7, 1000L)),
          ProcessAllAvailable(),
          batch(Seq((6, 2000L, Some(2000L))), (6, 2000L)),
          CheckAnswer(matches ++ unmatched: _*))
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

  // A checkpoint that restores the earlier eviction keeps evicting by the event time with state
  // format version 4, as the legacy mode does.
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

  // A restored checkpoint keeps the earlier handling of NULL values in every batch, so a row with
  // a NULL event time that the legacy mode stored stays in state after the upgrade, as before.
  test("a stored row whose event time is NULL stays after a restart from a checkpoint of an " +
      "earlier version") {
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
          CheckNewAnswer())
      }
    }
  }

  // State format 4 indexes the input that expiry evicts by its event time, and evicts it by a scan
  // of its state, also after a restart. The right outer join evicts its right input by expiry.
  for ((version, joinType) <- Seq((2, "left_outer"), (4, "left_outer"), (4, "right_outer"))) {
    test(s"restart of a join that evicts an input by another column keeps its matches, " +
        s"V$version $joinType") {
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
          testStream(result)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(rightInput, (1, 460L)),
            CheckNewAnswer(Row(1, 460L, 100L)))
        }
      }
    }
  }

  // The checkpoint records no spark.sql.streaming.join.legacy.evictByEventTime, so the restart
  // restores it as true and the join keeps the earlier eviction.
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

  // State format 4 indexes the left row by leftTime, which the new condition no longer bounds. It
  // evicts that row by expiry by a scan of its state, so it keeps the match at 460 s.
  for (version <- Seq(2, 4)) {
    test(s"restart after a condition change that evicts an input by another column, V$version") {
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
          // The watermark is 340 s, below expiry.
          val afterRestart = Seq(CheckNewAnswer(),
            AddData(rightInput, (9, 400L)), CheckNewAnswer(),
            AddData(rightInput, (1, 460L)), CheckNewAnswer(Row(1, 460L, 100L, 2000L)))
          testStream(joinKeepingExpiry(leftInput, rightInput,
            "rightTime BETWEEN leftTime AND expiry"))(restart ++ afterRestart: _*)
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

  // A checkpoint of an earlier version restores the earlier eviction, also when the join feeds
  // the sink directly, so that a batch that the restart runs again evicts what its first attempt
  // evicted: the cutoff from expiry applies to leftTime, so the match at 460 s is missed, as
  // before the upgrade.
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
          // The watermark is 340 s, which the cutoff from expiry applies to leftTime.
          AddData(rightInput, (9, 400L)),
          CheckNewAnswer(Row(1, null, 100L), Row(2, null, 100L)),
          AddData(rightInput, (1, 460L)),
          CheckNewAnswer())
      }
    }
  }

  // The left input is bounded only through leftEnd, a number of seconds that eviction cannot
  // evaluate as a time, either directly or through arithmetic inside a cast, plus the optional
  // `otherBound`, which a test appends to the condition as it is, such as a bound on leftTime
  // through a unix time function. The left row (1, leftTime 100 s, leftEnd 2000 s) still matches
  // the right row at 460 s.
  private def joinBoundedThroughNumber(bound: String, joinType: String, otherBound: String = "")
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
        expr(s"leftKey = rightKey AND rightTime >= leftTime AND $range$otherBound"), joinType)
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

  // The condition bounds the right input only through a number, or through a cast of a STRING to
  // TIMESTAMP outside TRY mode, which eviction does not accept, and the left input by its event
  // time. So a right or full outer join, which emits the unmatched right rows, fails at its first
  // micro-batch for the right input.
  for {
    version <- Seq(2, 4)
    joinType <- Seq("right_outer", "full_outer")
    bound <- Seq("CAST(leftTime AS LONG) <= rightNum", "leftTime <= CAST(rightStr AS TIMESTAMP)")
  } {
    test(s"a $joinType join of a right input bounded only through `$bound` is rejected, " +
        s"V$version") {
      withJoinConf(version, SQLConf.ANSI_ENABLED.key -> "true") {
        val leftInput = MemoryStream[(Int, Long)]
        val rightInput = MemoryStream[(Int, Long, Long)]
        val left = leftInput.toDF().toDF("leftKey", "time")
          .select($"leftKey", timestamp_seconds($"time").as("leftTime"))
          .withWatermark("leftTime", "60 seconds")
        val right = rightInput.toDF().toDF("rightKey", "time", "num")
          .select($"rightKey", timestamp_seconds($"time").as("rightTime"),
            $"num".as("rightNum"), timestamp_seconds($"num").cast("string").as("rightStr"))
          .withWatermark("rightTime", "60 seconds")
        val result = left.join(right, expr("leftKey = rightKey AND " +
            s"leftTime >= rightTime - INTERVAL 1 HOUR AND $bound"), joinType)
          .select($"leftKey", $"rightKey")
        testStream(result)(
          AddData(rightInput, (1, 100L, 200L)),
          expectNotEvicted("right", if (joinType == "right_outer") "RIGHT OUTER" else "FULL OUTER"))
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

  private val anyEarlierEvictionWarning = "The checkpoint keeps the earlier eviction of the"

  // The legacy mode evicts by the event time with the cutoff over the whole input, as earlier
  // versions did, so it logs neither warning.
  for (version <- Seq(2, 4)) {
    test(s"the legacy mode logs no eviction warning, V$version") {
      withJoinConf(version, SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false") {
        val (leftInput, rightInput, result) =
          joinWithExpiry("rightTime BETWEEN leftTime AND expiry", "left_outer")
        val logAppender = new LogAppender("legacy mode")
        withLogAppender(logAppender, level = Some(Level.WARN)) {
          testStream(result)(
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, 100L, 700L)), AddData(rightInput, (9, 100L)))),
            CheckNewAnswer(),
            AddData(rightInput, (1, 160L)),
            CheckNewAnswer(Row(1, 160L, 100L)))
        }
        assert(warnings(logAppender, anyEarlierEvictionWarning).isEmpty)
        assert(warnings(logAppender, neverEvictedWarning).isEmpty)
      }
    }
  }

  // The condition bounds the event time of both inputs, so the cutoff over the whole input that a
  // restored checkpoint evicts by is at or below the event time's own one, and the restart logs no
  // warning for either input.
  for (version <- Seq(2, 4)) {
    test(s"restart of a join that bounds the event times with the earlier eviction logs no " +
        s"warning, V$version") {
      withJoinConf(version) {
        withTempDir { checkpoint =>
          val (leftInput, rightInput, result) = joinWithExpiry(
            "rightTime BETWEEN leftTime AND leftTime + INTERVAL 10 MINUTES", "left_outer")
          // As a checkpoint of an earlier version restores it.
          withSQLConf(legacyEvictionKey -> "true") {
            testStream(result)(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              StreamProgressLockedActions(Seq(
                AddData(leftInput, (1, 100L, 700L)), AddData(rightInput, (9, 100L)))),
              CheckNewAnswer(),
              StopStream)
          }
          val logAppender = new LogAppender("restart of a time-interval join")
          withLogAppender(logAppender, level = Some(Level.WARN)) {
            testStream(result)(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              AddData(rightInput, (1, 160L)),
              CheckNewAnswer(Row(1, 160L, 100L)))
          }
          assert(warnings(logAppender, anyEarlierEvictionWarning).isEmpty)
        }
      }
    }
  }

  // The eviction checks run with the other checks of unsupported operations, so turning those off
  // runs the outer join of an input bounded only through a STRING column cast to TIMESTAMP outside
  // TRY mode. A new checkpoint never evicts that input, so with the checks on the join fails at its
  // first micro-batch.
  test("an outer join of an input bounded only through a cast column runs with unsupported " +
      "operation checks off") {
    withJoinConf(2, SQLConf.UNSUPPORTED_OPERATION_CHECK_ENABLED.key -> "false",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      val leftInput = MemoryStream[(Int, Long, String)]
      val rightInput = MemoryStream[(Int, Long)]
      testStream(joinWithCastEnd(leftInput, rightInput, $"end"))(
        AddData(leftInput, (1, 100L, "1970-01-01 00:33:20")),
        CheckNewAnswer(),
        AddData(rightInput, (1, 460L)),
        CheckNewAnswer(Row(1, 460L, 100L)))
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
              SQLConf.STREAMING_JOIN_LEGACY_COUNT_INEXACT_CUTOFF_TERMS_AS_EXACT.key -> "true",
              SQLConf.STREAMING_JOIN_LEGACY_DERIVE_NO_CUTOFF_THROUGH_UNIX_TIME_FUNCTIONS.key ->
                "true") {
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

  // A checkpoint of an earlier version restores the rules that give no cutoff through unix time
  // functions, or that take conjuncts of any sign. A new checkpoint sees through unix time
  // functions and takes only conjuncts whose bound rises, so the remedy follows its rules:
  //  - with a unix_seconds bound on leftTime, a new checkpoint evicts leftTime at its own cutoff,
  //    so the restart warns and names no other bound;
  //  - with only a negative-sign conjunct on expiry, a new checkpoint gives the left input no
  //    cutoff, so the restart warns and names the remedy.
  private type JoinInputs = (MemoryStream[(Int, Long, Long)], MemoryStream[(Int, Long)], DataFrame)
  for {
    (shape, join, restored, namesRemedy) <-
      Seq[(String, String => JoinInputs, Seq[String], Boolean)](
      ("a unix_seconds bound",
        joinType => joinBoundedThroughNumber("number", joinType,
          " AND unix_seconds(leftTime) >= unix_seconds(rightTime) - 600"),
        Seq(SQLConf.STREAMING_JOIN_LEGACY_DERIVE_NO_CUTOFF_THROUGH_UNIX_TIME_FUNCTIONS.key),
        false),
      ("a bound whose cutoff does not rise",
        joinType => joinWithExpiry(
          "rightTime >= leftTime AND CAST(expiry AS BIGINT) + CAST(rightTime AS BIGINT) > 100",
          joinType),
        Seq(SQLConf.STREAMING_JOIN_LEGACY_USE_ANY_SIGN_CUTOFFS.key),
        true))
  } {
    test(s"restart with the earlier rules names the remedy only when a new checkpoint needs it, " +
        shape) {
      withJoinConf(2) {
        withTempDir { checkpoint =>
          val (leftInput, rightInput, result) = join("inner")
          // As a checkpoint of an earlier version restores them.
          val restoredConfs = Seq(legacyEvictionKey -> "true",
            SQLConf.STREAMING_JOIN_LEGACY_COUNT_INEXACT_CUTOFF_TERMS_AS_EXACT.key -> "true") ++
            restored.map(_ -> "true")
          withSQLConf(restoredConfs: _*) {
            testStream(result)(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              StreamProgressLockedActions(Seq(
                AddData(leftInput, (1, 100L, 2000L)), AddData(rightInput, (9, 100L)))),
              CheckNewAnswer(),
              StopStream)
          }
          val logAppender = new LogAppender("earlier rules")
          withLogAppender(logAppender, level = Some(Level.WARN)) {
            testStream(result)(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              AddData(rightInput, (9, 400L)),
              ProcessAllAvailable(),
              StopStream)
          }
          val earlierEviction = warnings(logAppender, earlierEvictionWarning)
          assert(earlierEviction.nonEmpty)
          assert(earlierEviction.forall(_.contains(unevaluableBoundRemedy) == namesRemedy))
        }
      }
    }
  }

  // A checkpoint of an earlier version evicted the left input, and reported its state watermark,
  // at the cutoff over the whole input, 100 s below the other input's watermark. The restored
  // join keeps both, so the window aggregation after it does not drop the rows that the join
  // evicts after the upgrade. The window at 3000 s comes only from a no-data micro-batch after the
  // last input, so the test pins that conf instead of relying on the session default.
  test("restart of a join that a window aggregation follows keeps the earlier state watermark") {
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "true") {
      withTempDir { checkpoint =>
        // A version before this change wrote this checkpoint from the batches below, with one
        // shuffle partition and state format version 2.
        Utils.copyDirectory(new File(getClass.getResource(
          "/structured-streaming/checkpoint-streaming-join-window-agg-earlier-eviction/").toURI),
          checkpoint)
        val leftInput = MemoryStream[(Int, Long, Long)]
        val rightInput = MemoryStream[(Int, Long)]
        val left = leftInput.toDF().toDF("leftKey", "start", "end")
          .select($"leftKey", timestamp_seconds($"start").as("leftTime"),
            timestamp_seconds($"end").as("expiry"))
          .withWatermark("leftTime", "60 seconds")
        val right = rightInput.toDF().toDF("rightKey", "time")
          .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
          .withWatermark("rightTime", "60 seconds")
        val result = left.join(right, expr("leftKey = rightKey AND " +
            "leftTime >= rightTime - INTERVAL 10 SECONDS AND " +
            "expiry >= rightTime - INTERVAL 100 SECONDS"), "left_outer")
          .groupBy(window($"leftTime", "10 seconds"))
          .agg(count("*").as("count"))
          .select($"window.start".cast("long").as("windowStart"), $"count")
        // The left rows at 950 and 962 s are in state at the watermark of 1000 s.
        leftInput.addData((1, 950L, 2000L), (2, 962L, 2000L))
        rightInput.addData((9, 950L))
        leftInput.addData((5, 1060L, 2000L))
        rightInput.addData((9, 1060L))
        testStream(result)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          // The join evicts and emits the left rows at 950 and 962 s.
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (6, 1070L, 2000L)), AddData(rightInput, (9, 1070L)))),
          ProcessAllAvailable(),
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (7, 3000L, 4000L)), AddData(rightInput, (9, 3000L)))),
          ProcessAllAvailable(),
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (8, 5000L, 6000L)), AddData(rightInput, (9, 5000L)))),
          CheckAnswer(Row(950L, 1L), Row(960L, 1L), Row(1060L, 1L), Row(1070L, 1L),
            Row(3000L, 1L)),
          Execute { query =>
            assert(query.recentProgress.flatMap(_.stateOperators)
              .map(_.numRowsDroppedByWatermark).sum === 0)
          })
      }
    }
  }

  // Both inputs come from one source, so that each addData is one micro-batch of both inputs:
  // side 0 is the left input (key, time, end), side 1 the right one (key, time); a negative time
  // or end gives NULL.
  private def joinFromOneSource(
      input: MemoryStream[(Int, Int, Long, Long)], range: String): DataFrame = {
    val rows = input.toDF().toDF("side", "key", "time", "end")
    val left = rows.where($"side" === 0)
      .select($"key".as("leftKey"), when($"time" >= 0, timestamp_seconds($"time")).as("leftTime"),
        when($"end" >= 0, timestamp_seconds($"end")).as("expiry"))
      .withWatermark("leftTime", "60 seconds")
    val right = rows.where($"side" === 1)
      .select($"key".as("rightKey"), timestamp_seconds($"time").as("rightTime"))
      .withWatermark("rightTime", "60 seconds")
    left.join(right, expr(s"leftKey = rightKey AND $range"), "left_outer")
      .select($"leftKey", $"leftTime".cast("long").as("lt"), $"rightTime".cast("long").as("rt"))
  }

  private val pickRange =
    "leftTime >= rightTime - INTERVAL 10 SECONDS AND expiry >= rightTime - INTERVAL 100 SECONDS"
  private val pickBatches = Seq(
    Seq((0, 1, 950L, 2000L), (0, 2, 962L, 2000L), (1, 9, 950L, 0L)),
    Seq((0, 5, 1060L, 2000L), (1, 9, 1060L, 0L)),
    Seq((0, 6, 1070L, 2000L), (1, 9, 1070L, 0L)),
    Seq((0, 7, 3000L, 4000L), (1, 9, 3000L, 0L)),
    Seq((1, 9, 5000L, 0L)),
    Seq((1, 9, 7000L, 0L)))
  private val boundedColumnBatches = Seq(
    Seq((0, 1, 100L, 2000L), (0, 3, 1050L, -1L), (1, 9, 100L, 0L)),
    Seq((0, 5, 1000L, 3000L), (1, 9, 1000L, 0L)),
    Seq((0, 6, 1100L, 3000L), (1, 9, 1100L, 0L)),
    Seq((1, 1, 1500L, 0L)),
    Seq((0, 20, 5000L, 9000L), (1, 9, 5000L, 0L)),
    Seq((0, 21, 7000L, 9000L), (1, 9, 7000L, 0L)),
    Seq((0, 22, 9000L, 20000L), (1, 9, 9000L, 0L)))

  // A version before this change wrote each fixture from the first three batches, with one
  // shuffle partition and no no-data micro-batches, and an idempotent sink committed batch 2, but
  // the driver stopped before the commit log recorded it (its entry is removed). The restart runs
  // batch 2 again into the same sink, which keeps a batch's output only once: the file sink skips
  // the batch without running it, and the other sink runs it and drops its output, as a sink with
  // an idempotent commit does. Either way the unmatched rows that the first attempt kept
  // in state must reach the sink in a later batch.
  for ((fixture, range, batches, sinkRunsBatch, expected) <- Seq(
      ("pick-v2", pickRange, pickBatches, true, Seq(950L, 962L, 1060L, 1070L)),
      ("pick-v4", pickRange, pickBatches, false, Seq(950L, 962L, 1060L, 1070L)),
      ("pick-v4", pickRange, pickBatches, true, Seq(950L, 962L, 1060L, 1070L)),
      ("bounded-column-v2", "rightTime BETWEEN leftTime AND expiry", boundedColumnBatches, true,
        Seq(1000L, 1050L, 1100L, 5000L)))) {
    val sink = if (sinkRunsBatch) "runs and drops" else "skips"
    test(s"restart from $fixture of an earlier version runs its uncommitted batch again as its " +
        s"first attempt did, sink that $sink a committed batch") {
      withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
        withTempDir { checkpoint =>
          copyCheckpointFixture(s"checkpoint-streaming-join-rerun-$fixture", checkpoint)
          val input = MemoryStream[(Int, Int, Long, Long)]
          batches.take(3).foreach(b => input.addData(b: _*))
          StreamingJoinRangeEvictionSuite.keptRows.clear()
          val sinkDir = new File(checkpoint, "sink")
          val writer = joinFromOneSource(input, range).writeStream
            .option("checkpointLocation", checkpoint.getCanonicalPath)
          val query = if (sinkRunsBatch) {
            writer.foreachBatch { (df: DataFrame, batchId: Long) =>
              val rows = df.collect()
              if (batchId > 2) rows.foreach(StreamingJoinRangeEvictionSuite.keptRows.add)
              ()
            }.start()
          } else {
            // The file sink committed batches 0 to 2, which wrote no rows.
            val sinkLog = new File(sinkDir, "_spark_metadata")
            sinkLog.mkdirs()
            (0 to 2).foreach(i => Files.write(new File(sinkLog, i.toString).toPath,
              "v1".getBytes(UTF_8)))
            writer.format("json").start(sinkDir.getCanonicalPath)
          }
          try {
            query.processAllAvailable()
            batches.drop(3).foreach { b => input.addData(b: _*); query.processAllAvailable() }
          } finally {
            query.stop()
          }
          import scala.jdk.CollectionConverters._
          val kept = if (sinkRunsBatch) {
            StreamingJoinRangeEvictionSuite.keptRows.asScala.toSeq
          } else {
            spark.read.schema("leftKey INT, lt LONG, rt LONG").json(sinkDir.getCanonicalPath)
              .collect().toSeq
          }
          // Every left row is emitted once, with nulls, as the earlier version does.
          assert(kept.forall(_.isNullAt(2)), kept)
          assert(kept.map(_.getLong(1)).sorted === expected)
        }
      }
    }
  }

  // A restored checkpoint evicts a left input by its event time with the cutoff over the whole
  // input and keeps rows whose event time is NULL, which state format 4 indexes at time 0. When
  // that cutoff is ahead of the late-events watermark, the scan starts at the beginning of the
  // index, as in earlier versions, so such a row is evicted and emitted.
  test("V4 restart with the earlier eviction emits a stored row whose event time is NULL") {
    withJoinConf(4) {
      withSQLConf(legacyEvictionKey -> "true") {
        val input = MemoryStream[(Int, Int, Long, Long)]
        testStream(joinFromOneSource(input, "leftTime > rightTime + INTERVAL 10 SECONDS"))(
          AddData(input, (0, 2, 100L, 0L), (1, 9, 100L, 0L)),
          CheckNewAnswer(),
          // Not the first micro-batch of the run, so it has a late-events watermark (0 s), below
          // the cutoff at it (10 s).
          AddData(input, (0, 1, -1L, 0L), (0, 3, 200L, 0L), (1, 9, 200L, 0L)),
          CheckNewAnswer(Row(1, null, null)),
          AddData(input, (0, 4, 300L, 0L), (1, 9, 300L, 0L)),
          CheckNewAnswer(Row(2, 100L, null)))
      }
    }
  }
}

object StreamingJoinRangeEvictionSuite {
  // The rows that the idempotent sink of the re-run tests keeps.
  val keptRows = new java.util.concurrent.ConcurrentLinkedQueue[Row]()
}
