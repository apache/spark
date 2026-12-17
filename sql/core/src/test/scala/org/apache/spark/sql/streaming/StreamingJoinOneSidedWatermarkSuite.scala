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

import org.apache.hadoop.fs.Path
import org.apache.logging.log4j.Level

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.streaming.checkpointing.{OffsetMap, OffsetSeq, OffsetSeqLog}
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.tags.SlowSQLTest

@SlowSQLTest
class StreamingJoinOneSidedWatermarkSuite extends StateStoreMetricsTest {
  import testImplicits._

  private def withJoinConf(version: Int)(f: => Unit): Unit = {
    withSQLConf(
      SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key -> version.toString,
      SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider].getName,
      SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false")(f)
  }

  for {
    version <- Seq(2, 3, 4)
    // A full outer join with a watermark on one input only is rejected at query start
    // (SPARK-61987), as the input without a watermark can always still match the other one.
    joinType <- Seq("left_outer", "right_outer")
  } {
    test(s"range eviction needs only the opposite watermark, V$version $joinType") {
      withSQLConf(
        SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key -> version.toString,
        SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider].getName,
        SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
        val leftInput = MemoryStream[(Int, Int)]
        val rightInput = MemoryStream[(Int, Int)]
        val leftData = leftInput.toDF().toDF("leftKey", "time")
          .select($"leftKey", timestamp_seconds($"time").as("leftTime"))
        val rightData = rightInput.toDF().toDF("rightKey", "time")
          .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
        // Only one input has a watermark: the one whose rows are not preserved.
        val watermarkOnLeft = joinType == "right_outer"
        val left = if (watermarkOnLeft) leftData.withWatermark("leftTime", "10 seconds") else {
          leftData
        }
        val right = if (watermarkOnLeft) rightData else {
          rightData.withWatermark("rightTime", "10 seconds")
        }
        val joined = left.join(right, expr("leftKey = rightKey AND " +
          "leftTime BETWEEN rightTime - INTERVAL 5 SECONDS AND " +
          "rightTime + INTERVAL 5 SECONDS"), joinType)
          .select($"leftKey", $"rightKey", $"leftTime".cast("int"), $"rightTime".cast("int"))
        val stateInput = if (watermarkOnLeft) rightInput else leftInput
        val watermarkInput = if (watermarkOnLeft) leftInput else rightInput
        def unmatched(key: Int): Row = {
          if (watermarkOnLeft) Row(null, key, null, 5) else Row(key, null, 5, null)
        }
        withTempDir { checkpoint =>
          testStream(joined)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(stateInput, (1, 5)), CheckNewAnswer(),
            AddData(watermarkInput, (2, 30)), CheckNewAnswer(),
            AddData(watermarkInput, (2, 40)), CheckNewAnswer(unmatched(1)),
            StopStream,
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            // The input without a watermark can add rows below an earlier eviction cutoff.
            AddData(stateInput, (3, 5)), CheckNewAnswer(unmatched(3)),
            AddData(watermarkInput, (3, 5)), CheckNewAnswer(),
            AddData(watermarkInput, (4, 50)), CheckNewAnswer(),
            // The watermarked input keeps its state for arbitrarily old rows of the other input.
            AddData(stateInput, (2, 30)), CheckNewAnswer(Row(2, 2, 30, 30)))
        }
      }
    }
  }

  // The input without a watermark is evicted, and its matches within the range are kept.
  for {
    version <- Seq(2, 4)
    (joinType, watermarkOnLeft) <- Seq(("inner", false), ("inner", true), ("left_semi", false))
  } {
    test(s"range eviction needs only the opposite watermark, V$version $joinType " +
        s"watermarkOnLeft=$watermarkOnLeft") {
      withJoinConf(version) {
        val leftInput = MemoryStream[(Int, Int)]
        val rightInput = MemoryStream[(Int, Int)]
        val leftData = leftInput.toDF().toDF("leftKey", "time")
          .select($"leftKey", timestamp_seconds($"time").as("leftTime"))
        val rightData = rightInput.toDF().toDF("rightKey", "time")
          .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
        val left =
          if (watermarkOnLeft) leftData.withWatermark("leftTime", "10 seconds") else leftData
        val right =
          if (watermarkOnLeft) rightData else rightData.withWatermark("rightTime", "10 seconds")
        val joined = left.join(right, expr("leftKey = rightKey AND " +
          "leftTime BETWEEN rightTime - INTERVAL 5 SECONDS AND " +
          "rightTime + INTERVAL 5 SECONDS"), joinType)
        val result = if (joinType == "left_semi") {
          joined.select($"leftKey", $"leftTime".cast("int"))
        } else {
          joined.select($"leftKey", $"rightKey", $"leftTime".cast("int"), $"rightTime".cast("int"))
        }
        val stateInput = if (watermarkOnLeft) rightInput else leftInput
        val watermarkInput = if (watermarkOnLeft) leftInput else rightInput
        // A match of a row of stateInput at time s with a row of watermarkInput at time w.
        def matched(key: Int, s: Int, w: Int): Row = {
          if (joinType == "left_semi") {
            Row(key, s)
          } else if (watermarkOnLeft) {
            Row(key, key, w, s)
          } else {
            Row(key, key, s, w)
          }
        }
        withTempDir { checkpoint =>
          testStream(result)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            // The row with key 4 never matches.
            AddData(stateInput, (1, 5), (4, 5)), CheckNewAnswer(),
            AddData(watermarkInput, (1, 8)), CheckNewAnswer(matched(1, 5, 8)),
            AddData(watermarkInput, (2, 30)), CheckNewAnswer(),
            // At watermark 20 the rows at 5 s of the input without a watermark are evicted.
            AddData(watermarkInput, (2, 40)), CheckNewAnswer(),
            Execute { q =>
              val numRows = q.lastProgress.stateOperators.head.numRowsTotal
              assert(numRows === 3)
            },
            StopStream,
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(stateInput, (3, 5)), CheckNewAnswer(),
            AddData(stateInput, (2, 30)), CheckNewAnswer(matched(2, 30, 30)))
        }
      }
    }
  }

  // A cast to a whole number of seconds rounds 14.2 s and 19.6 s down, so the solver lowers the
  // cutoff through it by a second, and the left row at 14.2 s still meets the right row at 19.6 s.
  for {
    version <- Seq(2, 4)
    joinType <- Seq("inner", "left_outer")
    leftCast <- Seq("LONG", "DOUBLE")
  } {
    test(s"an input without its own watermark keeps its matches through an inexact cast, " +
        s"V$version $joinType $leftCast") {
      withJoinConf(version) {
        val leftInput = MemoryStream[(Int, Double)]
        val rightInput = MemoryStream[(Int, Double)]
        val left = leftInput.toDF().toDF("leftKey", "time")
          .select($"leftKey", timestamp_seconds($"time").as("lt"))
        val right = rightInput.toDF().toDF("rightKey", "time")
          .select($"rightKey", timestamp_seconds($"time").as("rt"))
          .withWatermark("rt", "1 second")
        val joined = left.join(right,
            expr(s"leftKey = rightKey AND CAST(lt AS $leftCast) >= CAST(rt AS LONG) - 5"), joinType)
          .select($"leftKey", $"lt".cast("double"), $"rt".cast("double"))
        testStream(joined)(
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (1, 14.2)), AddData(rightInput, (9, 14.2)))),
          CheckNewAnswer(),
          // The watermark becomes 19.5 s.
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (8, 20.5)), AddData(rightInput, (9, 20.5)))),
          CheckNewAnswer(),
          AddData(rightInput, (9, 20.6)),
          CheckNewAnswer(),
          AddData(rightInput, (1, 19.6)),
          CheckNewAnswer(Row(1, 14.2, 19.6)))
      }
    }
  }

  // A legacy calendar interval of one day is added in the session time zone, where the day
  // before 2026-11-01 12:00 PST lasts 25 hours, so the solver lowers the cutoff through it by the
  // zone's range of UTC offsets. Spark adds the whole day of a day-time interval in that zone
  // too, so the solver lowers it the same way. Either way the left row still meets the right
  // row.
  for {
    version <- Seq(2, 4)
    legacyInterval <- Seq(false, true)
  } {
    test(s"an input without its own watermark keeps its matches through a day across a " +
        s"daylight-saving change, V$version legacy interval $legacyInterval") {
      withJoinConf(version) {
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles",
            SQLConf.LEGACY_INTERVAL_ENABLED.key -> legacyInterval.toString) {
          val leftInput = MemoryStream[(Int, Long)]
          val rightInput = MemoryStream[(Int, Long)]
          val left = leftInput.toDF().toDF("leftKey", "time")
            .select($"leftKey", timestamp_seconds($"time").as("lt"))
          val right = rightInput.toDF().toDF("rightKey", "time")
            .select($"rightKey", timestamp_seconds($"time").as("rt"))
            .withWatermark("rt", "10 minutes")
          val joined = left.join(right,
              expr("leftKey = rightKey AND lt BETWEEN rt - INTERVAL 1 DAY AND rt"), "left_outer")
            .select($"leftKey", $"lt".cast("long"), $"rt".cast("long"))
          // 2026-10-31 12:30 PDT, 2026-11-01 11:55 PST and 2026-11-01 12:00 PST.
          val (start, later, end) = (1793475000L, 1793562900L, 1793563200L)
          testStream(joined)(
            StreamProgressLockedActions(Seq(
              AddData(leftInput, (1, start)), AddData(rightInput, (9, later)))),
            CheckNewAnswer(),
            // The watermark is 11:45 PST, more than 24 hours but less than the 25-hour local day
            // after the left row.
            AddData(rightInput, (9, later)),
            CheckNewAnswer(),
            AddData(rightInput, (1, end)),
            CheckNewAnswer(Row(1, start, end)))
        }
      }
    }
  }

  // A cast to DOUBLE keeps every digit, so such an input is evicted through it.
  for (version <- Seq(2, 4)) {
    test(s"an input without its own watermark is evicted through an exact cast, V$version") {
      withJoinConf(version) {
        val leftInput = MemoryStream[(Int, Double)]
        val rightInput = MemoryStream[(Int, Double)]
        val left = leftInput.toDF().toDF("leftKey", "time")
          .select($"leftKey", timestamp_seconds($"time").as("lt"))
        val right = rightInput.toDF().toDF("rightKey", "time")
          .select($"rightKey", timestamp_seconds($"time").as("rt"))
          .withWatermark("rt", "1 second")
        val joined = left.join(right,
            expr("leftKey = rightKey AND CAST(lt AS DOUBLE) >= CAST(rt AS DOUBLE) - 5"),
            "left_outer")
          .select($"leftKey", $"lt".cast("double"), $"rt".cast("double"))
        testStream(joined)(
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (1, 14.2)), AddData(rightInput, (9, 14.2)))),
          CheckNewAnswer(),
          // The watermark becomes 19.5 s, so the cutoff is 14.5 s.
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (8, 20.5)), AddData(rightInput, (9, 20.5)))),
          CheckNewAnswer(),
          AddData(rightInput, (9, 20.6)),
          CheckNewAnswer(Row(1, 14.2, null)))
      }
    }
  }

  // An earlier version, like the legacy mode, kept every row of such an input, including one
  // whose bounded column is NULL.
  test("a stored row of an input without its own watermark whose column is NULL is evicted") {
    withJoinConf(2) {
      val leftInput = MemoryStream[(Int, Int)]
      val rightInput = MemoryStream[(Int, Int)]
      val left = leftInput.toDF().toDF("leftKey", "time")
        .select($"leftKey", when($"time" >= 0, timestamp_seconds($"time")).as("leftTime"))
      val right = rightInput.toDF().toDF("rightKey", "time")
        .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
        .withWatermark("rightTime", "10 seconds")
      val joined = left.join(right, expr("leftKey = rightKey AND " +
        "leftTime BETWEEN rightTime - INTERVAL 5 SECONDS AND rightTime + INTERVAL 5 SECONDS"),
        "left_outer")
        .select($"leftKey", $"rightKey", $"leftTime".cast("int"), $"rightTime".cast("int"))
      withTempDir { checkpoint =>
        withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false") {
          testStream(joined)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            MultiAddData(leftInput, (1, -1), (2, 5))(rightInput, (9, 30)),
            CheckNewAnswer(),
            StopStream)
        }
        testStream(joined)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(rightInput, (9, 40)),
          CheckNewAnswer(Row(1, null, null, null), Row(2, null, 5, null)))
      }
    }
  }

  // In UTC, a day-time interval of 24 hours is exact, so the left row, which no right row within
  // the next 24 hours matches, is evicted and emitted once the watermark passes it.
  for (version <- Seq(2, 4)) {
    test(s"an input without its own watermark is evicted through INTERVAL 24 HOURS in UTC, " +
        s"V$version") {
      withJoinConf(version) {
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
          val (leftInput, rightInput, joined) = oneSidedJoin(
            "lt BETWEEN rt - INTERVAL 24 HOURS AND rt", "left_outer")
          val day = 86400
          val logAppender = new LogAppender("evicted input without its own watermark")
          withLogAppender(logAppender, level = Some(Level.WARN)) {
            testStream(joined)(
              AddData(leftInput, (1, 5)), CheckNewAnswer(),
              AddData(rightInput, (9, day + 100)), CheckNewAnswer(),
              AddData(rightInput, (9, day + 200)), CheckNewAnswer(Row(1, null, 5, null)))
          }
          // The input is evicted, so the first micro-batch logs no warning that it is not.
          assert(!warnings(logAppender).exists(_.contains("state eviction never removes")))
        }
      }
    }
  }

  // A left outer join whose left input has no watermark and that only a conjunct whose bound
  // does not rise with the right watermark bounds: eviction never removes a left row, so the
  // join never emits its unmatched rows, and it says so at its first micro-batch.
  test("warn when an input without its own watermark is never evicted") {
    withJoinConf(2) {
      val (leftInput, _, joined) = oneSidedJoin(
        "CAST(lt AS LONG) + CAST(rt AS LONG) > 100", "left_outer")
      val logAppender = new LogAppender("input without its own watermark")
      withLogAppender(logAppender, level = Some(Level.WARN)) {
        testStream(joined)(AddData(leftInput, (1, 5)), CheckNewAnswer())
      }
      assert(warnings(logAppender).exists(w => w.contains(
        "The left input of a stream-stream LEFT OUTER join has no watermark, and state " +
          "eviction never removes its rows") && w.contains("rises with the watermark")))
    }
  }

  // A run whose cutoff rules are those of earlier versions, as a checkpoint written before this
  // change restores them, never evicts such an input, and neither would a new checkpoint for this
  // condition, whose only bound does not rise with the watermark. So the warning names a rising
  // time range, not a new checkpoint. The legacy mode never evicts such an input either, so the
  // warning names a watermark on that input.
  test("the warning of a never-evicted input names the remedy that takes effect") {
    def warning(bound: String, confs: (String, String)*): String = {
      var logged = Seq.empty[String]
      withJoinConf(2) {
        withSQLConf(confs: _*) {
          val (leftInput, _, joined) = oneSidedJoin(bound, "left_outer")
          val logAppender = new LogAppender("never-evicted input")
          withLogAppender(logAppender, level = Some(Level.WARN)) {
            testStream(joined)(AddData(leftInput, (1, 5)), CheckNewAnswer())
          }
          logged = warnings(logAppender).filter(_.contains("state eviction never removes"))
        }
      }
      assert(logged.size == 1, logged)
      logged.head
    }
    val anySign = warning("CAST(lt AS LONG) + CAST(rt AS LONG) > 100",
      anySignKey -> "true")
    assert(anySign.contains("rises with the watermark") &&
      !anySign.contains("Start the query from a new checkpoint"))
    val legacy = warning("lt BETWEEN rt - INTERVAL 5 SECONDS AND rt + INTERVAL 5 SECONDS",
      SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false")
    assert(legacy.contains("The legacy mode never evicts such an input, so add a watermark to " +
      "that input.") && !legacy.contains("rises with the watermark"))
  }

  // A checkpoint written by a released version has neither cutoff conf, so it restores both as
  // true, records them, and keeps never evicting the left input, with a warning that names the
  // remedy. The test removes both keys from the offset log, as such a version wrote it.
  for (version <- Seq(2, 4)) {
    test(s"restart from a checkpoint without the cutoff confs keeps the input, V$version") {
      withJoinConf(version) {
        val (leftInput, rightInput, joined) = oneSidedJoin(
          "lt BETWEEN rt - INTERVAL 5 SECONDS AND rt + INTERVAL 5 SECONDS", "left_outer")
        withTempDir { checkpoint =>
          withSQLConf(anySignKey -> "true", inexactKey -> "true") {
            testStream(joined)(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              AddData(leftInput, (1, 5)), CheckNewAnswer(),
              StopStream)
          }
          removeConf(checkpoint, anySignKey)
          removeConf(checkpoint, inexactKey)
          val logAppender = new LogAppender("restored input without its own watermark")
          withLogAppender(logAppender, level = Some(Level.WARN)) {
            testStream(joined)(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              AddData(rightInput, (9, 30)), CheckNewAnswer(),
              AddData(rightInput, (9, 40)), CheckNewAnswer())
          }
          assert(latestConf(checkpoint, anySignKey) === Some("true"))
          assert(latestConf(checkpoint, inexactKey) === Some("true"))
          assert(warnings(logAppender).exists(_.contains(
            "Start the query from a new checkpoint to evict it.")))
        }
      }
    }
  }

  private val anySignKey = SQLConf.STREAMING_JOIN_LEGACY_USE_ANY_SIGN_CUTOFFS.key
  private val inexactKey = SQLConf.STREAMING_JOIN_LEGACY_COUNT_INEXACT_CUTOFF_TERMS_AS_EXACT.key

  // The condition bounds the left input, which has no watermark, only through its DATE column cast
  // to TIMESTAMP. A new checkpoint evicts it by the cast. With ignoreCastBounds, which a restored
  // checkpoint keeps, eviction does not use a cast, so the input is not evicted, as for an input
  // with its own watermark.
  for {
    version <- Seq(2, 4)
    (ignoreCastBounds, emitted) <- Seq("false" -> true, "true" -> false)
  } {
    test(s"an input without a watermark bounded only through a cast is evicted by it only " +
        s"without ignoreCastBounds, V$version ignoreCastBounds=$ignoreCastBounds") {
      withJoinConf(version) {
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
            "spark.sql.streaming.join.legacy.ignoreCastBounds" -> ignoreCastBounds) {
          val leftInput = MemoryStream[(Int, Int)]
          val rightInput = MemoryStream[(Int, Long)]
          val left = leftInput.toDF().toDF("leftKey", "day")
            .select($"leftKey", date_add(lit("1970-01-01").cast("date"), $"day").as("leftDate"))
          val right = rightInput.toDF().toDF("rightKey", "time")
            .select($"rightKey", timestamp_seconds($"time").as("rt"))
            .withWatermark("rt", "10 seconds")
          val joined = left.join(right, expr("leftKey = rightKey AND " +
              "CAST(leftDate AS TIMESTAMP) >= rt - INTERVAL 1 DAY AND " +
              "CAST(leftDate AS TIMESTAMP) <= rt + INTERVAL 1 DAY"), "left_outer")
            .select($"leftKey", $"leftDate".cast("string"), $"rightKey")
          val expected = if (emitted) Seq(Row(1, "1970-01-01", null)) else Nil
          testStream(joined)(
            AddData(leftInput, (1, 0)), AddData(rightInput, (9, 100L)),
            CheckAnswer(),
            // The right watermark passes the day of the left row plus a day.
            AddData(rightInput, (9, 400000L)),
            CheckAnswer(),
            AddData(rightInput, (9, 400001L)),
            CheckAnswer(expected: _*))
        }
      }
    }
  }

  // A join of `leftKey = rightKey AND <bound>` of a left input without a watermark and a right
  // input with a watermark of 10 seconds, on rows (key, seconds).
  private def oneSidedJoin(bound: String, joinType: String)
      : (MemoryStream[(Int, Int)], MemoryStream[(Int, Int)], DataFrame) = {
    val leftInput = MemoryStream[(Int, Int)]
    val rightInput = MemoryStream[(Int, Int)]
    val left = leftInput.toDF().toDF("leftKey", "time")
      .select($"leftKey", timestamp_seconds($"time").as("lt"))
    val right = rightInput.toDF().toDF("rightKey", "time")
      .select($"rightKey", timestamp_seconds($"time").as("rt"))
      .withWatermark("rt", "10 seconds")
    val joined = left.join(right, expr(s"leftKey = rightKey AND $bound"), joinType)
      .select($"leftKey", $"rightKey", $"lt".cast("int"), $"rt".cast("int"))
    (leftInput, rightInput, joined)
  }

  private def warnings(logAppender: LogAppender): Seq[String] =
    logAppender.loggingEvents.filter(_.getLevel == Level.WARN)
      .map(_.getMessage.getFormattedMessage).toSeq

  // Removes `key` from the latest offset log entry, as a version without it wrote that entry.
  private def removeConf(checkpoint: File, key: String): Unit = {
    val offsetsPath = new File(checkpoint, "offsets").getCanonicalPath
    val log = new OffsetSeqLog(spark, offsetsPath)
    val (batchId, offsets) = log.getLatest().get
    val updated = offsets match {
      case o: OffsetSeq =>
        o.copy(metadataOpt = o.metadataOpt.map(m => m.copy(conf = m.conf - key)))
      case o: OffsetMap =>
        o.copy(metadata = o.metadata.copy(conf = o.metadata.conf - key))
    }
    val path = new Path(offsetsPath, batchId.toString)
    assert(path.getFileSystem(spark.sessionState.newHadoopConf()).delete(path, false))
    assert(log.add(batchId, updated))
  }

  private def latestConf(checkpoint: File, key: String): Option[String] = {
    val log = new OffsetSeqLog(spark, new File(checkpoint, "offsets").getCanonicalPath)
    log.getLatest().get._2 match {
      case o: OffsetSeq => o.metadataOpt.flatMap(_.conf.get(key))
      case o: OffsetMap => o.metadata.conf.get(key)
    }
  }
}
