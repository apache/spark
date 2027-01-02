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

import java.time.Instant

import org.apache.hadoop.fs.Path

import org.apache.spark.sql.{AnalysisException, DataFrame, Row}
import org.apache.spark.sql.catalyst.optimizer.ConstantFolding
import org.apache.spark.sql.execution.streaming.checkpointing.{OffsetMap, OffsetSeq, OffsetSeqLog}
import org.apache.spark.sql.execution.streaming.operators.stateful.StateStoreSaveExec
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.tags.StreamingSQLTest

/**
 * Stream-stream joins whose range condition adds whole days to an event time, casts it to a
 * number, or bounds it through a unix time function such as unix_seconds. The earlier rules count
 * a whole day or a cast as exact, which can put the cutoff above a row that a later row of the
 * other input still matches, and derive no cutoff through those functions. A checkpoint written
 * without the legacy confs keeps the earlier rules after a restart, and a new checkpoint keeps the
 * new ones.
 */
@StreamingSQLTest
class StreamingJoinInexactCutoffSuite extends StreamTest {
  import testImplicits._

  private val legacyConf = SQLConf.STREAMING_JOIN_LEGACY_COUNT_INEXACT_CUTOFF_TERMS_AS_EXACT.key
  private val unixLegacyConf =
    SQLConf.STREAMING_JOIN_LEGACY_DERIVE_NO_CUTOFF_THROUGH_UNIX_TIME_FUNCTIONS.key

  private def millis(instant: String): Long = Instant.parse(instant).toEpochMilli

  private def testWithStateFormats(name: String)(body: => Unit): Unit = {
    Seq(2, 4).foreach { version =>
      test(s"$name (state format version $version)") {
        withSQLConf(
            SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key -> version.toString,
            SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider].getName,
            SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
            legacyConf -> "false",
            unixLegacyConf -> "false") {
          body
        }
      }
    }
  }

  /** A left outer join of (key, time in ms) inputs, each with a 0 second watermark. */
  private def leftOuterJoin(
      leftInput: MemoryStream[(Int, Long)],
      rightInput: MemoryStream[(Int, Long)],
      condition: String): DataFrame = {
    val left = leftInput.toDF().toDF("lk", "ms")
      .select($"lk", timestamp_millis($"ms").as("lt"))
      .withWatermark("lt", "0 seconds")
    val right = rightInput.toDF().toDF("rk", "ms")
      .select($"rk", timestamp_millis($"ms").as("rt"))
      .withWatermark("rt", "0 seconds")
    left.join(right, expr(s"lk = rk AND $condition"), "left_outer")
      .select($"lk", unix_millis($"lt"), $"rk", unix_millis($"rt"))
  }

  testWithStateFormats("a whole day across a daylight saving change keeps the match") {
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
      val leftInput = MemoryStream[(Int, Long)]
      val rightInput = MemoryStream[(Int, Long)]
      val joined = leftOuterJoin(leftInput, rightInput,
        "rt BETWEEN lt AND lt + INTERVAL 1 DAY")
      // Clocks fall back on 2024-11-03, so the day after 2024-11-02 12:00 PDT lasts 25 hours:
      // the left row matches right rows until 2024-11-03T20:00Z.
      val leftTime = millis("2024-11-02T19:00:00Z")
      val rightTime = millis("2024-11-03T19:30:00Z")
      testStream(joined)(
        MultiAddData(
          (leftInput, Seq((1, leftTime), (7, millis("2024-11-03T19:10:00Z")))),
          (rightInput, Seq((9, millis("2024-11-03T19:10:00Z"))))),
        CheckNewAnswer(),
        // The watermark is 2024-11-03T19:10Z. Counting the day as 24 hours puts the left cutoff
        // above the left row.
        AddData(rightInput, (8, millis("2024-11-03T19:11:00Z"))),
        CheckNewAnswer(),
        AddData(rightInput, (1, rightTime)),
        CheckNewAnswer(Row(1, leftTime, 1, rightTime)))
    }
  }

  testWithStateFormats("a cast to BIGINT that drops a fraction of a second keeps the match") {
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      val leftInput = MemoryStream[(Int, Long)]
      val rightInput = MemoryStream[(Int, Long)]
      val joined = leftOuterJoin(leftInput, rightInput,
        "CAST(lt AS BIGINT) >= CAST(rt AS BIGINT) + 5")
      testStream(joined)(
        MultiAddData((leftInput, Seq((1, 15500L), (7, 20000L))), (rightInput, Seq((9, 10900L)))),
        CheckNewAnswer(),
        // The watermark is 10.9 s. Counting the casts as exact would put the left cutoff at
        // 15.899 s and evict the left row at 15.5 s; each cast lowers it by a second, to 13.899 s.
        AddData(rightInput, (8, 10910L)),
        CheckNewAnswer(),
        // CAST(15.5 s AS BIGINT) = 15 >= CAST(10.95 s AS BIGINT) + 5 = 15.
        AddData(rightInput, (1, 10950L)),
        CheckNewAnswer(Row(1, 15500L, 1, 10950L)))
    }
  }

  testWithStateFormats("SPARK-62888: a cast to DOUBLE far from 1970 keeps the match") {
    val leftInput = MemoryStream[(Int, Long)]
    val rightInput = MemoryStream[(Int, Long)]
    val left = leftInput.toDF().toDF("lk", "us")
      .select($"lk", timestamp_micros($"us").as("lt"))
      .withWatermark("lt", "0 seconds")
    val right = rightInput.toDF().toDF("rk", "us")
      .select($"rk", timestamp_micros($"us").as("rt"))
      .withWatermark("rt", "0 seconds")
    val joined = left.join(right,
        expr("lk = rk AND CAST(rt AS DOUBLE) > CAST(lt AS DOUBLE) - 0.005999"), "right_outer")
      .select($"lk", unix_micros($"lt"), $"rk", unix_micros($"rt"))
    // In the year 2831, where DOUBLE rounds seconds to a multiple of about 4 us.
    val watermark = 27170975960239000L
    val rightTime = 27170975960232998L
    testStream(joined)(
      MultiAddData(
        (leftInput, Seq((8, watermark))),
        (rightInput, Seq((1, rightTime), (9, watermark)))),
      CheckNewAnswer(),
      // Counting the casts as exact puts the right cutoff at 27170975960233 ms, above the right row
      // of key 1, which this batch would evict and emit with nulls.
      AddData(rightInput, (9, watermark + 1)),
      CheckNewAnswer(),
      // The exact difference of the times is -6003 us, but -0.0059967 s in DOUBLE.
      AddData(leftInput, (1, watermark + 1)),
      CheckNewAnswer(Row(1, watermark + 1, 1, rightTime)))
  }

  private val day = 24L * 60 * 60 * 1000
  // The UTC offsets of America/Los_Angeles span one hour, so each whole-day addition there lowers
  // the cutoff by an hour. A day in UTC is always 24 hours.
  private val hour = 60L * 60 * 1000

  /** Moves the watermark of both inputs to `watermark` ms, with rows that match nothing. */
  private def moveWatermark(
      leftInput: MemoryStream[(Int, Long)],
      rightInput: MemoryStream[(Int, Long)],
      watermark: Long): StreamAction =
    MultiAddData((leftInput, Seq((8, watermark))), (rightInput, Seq((9, watermark))))

  Seq("UTC" -> 0L, "America/Los_Angeles" -> hour).foreach { case (zone, margin) =>
    val when = if (margin == 0L) "at the exact cutoff" else "an hour after the exact cutoff"
    testWithStateFormats(s"INTERVAL 24 HOURS in $zone evicts $when") {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone) {
        val leftInput = MemoryStream[(Int, Long)]
        val rightInput = MemoryStream[(Int, Long)]
        val joined = leftOuterJoin(leftInput, rightInput,
          "rt BETWEEN lt AND lt + INTERVAL 24 HOURS")
        // The left cutoff is the watermark less a day, the margin and 1 ms.
        val leftTime = 1000000L
        val evicted = leftTime + day + margin + 1
        testStream(joined)(
          AddData(leftInput, (1, leftTime)),
          CheckNewAnswer(),
          moveWatermark(leftInput, rightInput, evicted - 1),
          CheckNewAnswer(),
          moveWatermark(leftInput, rightInput, evicted),
          // This batch runs at a watermark 1 ms before the one that evicts the left row.
          CheckNewAnswer(),
          AddData(rightInput, (9, evicted + 1)),
          CheckNewAnswer(Row(1, leftTime, null, null)))
      }
    }
  }

  testWithStateFormats("a unix_micros bound evicts the input that a later window reads") {
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      val leftInput = MemoryStream[(Int, Long)]
      val rightInput = MemoryStream[(Int, Long)]
      val left = leftInput.toDF().toDF("lk", "ms")
        .select($"lk", timestamp_millis($"ms").as("lt"))
        .withWatermark("lt", "0 seconds")
      val right = rightInput.toDF().toDF("rk", "ms")
        .select($"rk", timestamp_millis($"ms").as("rt"))
        .withWatermark("rt", "0 seconds")
      val counts = left.join(right, expr("lk = rk AND unix_micros(rt) > unix_micros(lt)"))
        .groupBy(window($"rt", "10 seconds")).count()
        .select(unix_millis($"window.start"), $"count")
      testStream(counts, OutputMode.Append())(
        MultiAddData((leftInput, Seq((1, 1000L))), (rightInput, Seq((1, 5000L)))),
        CheckNewAnswer(),
        MultiAddData((leftInput, Seq((2, 20000L))), (rightInput, Seq((2, 25000L)))),
        CheckNewAnswer(),
        // At a watermark of 20 s, every left row of a later batch is above 20 s, and the right
        // row at 5 s matches only left rows below 5 s, so it is evicted.
        AddData(leftInput, (3, 30000L)),
        CheckNewAnswer(Row(0L, 1L)),
        Execute { query =>
          val join = query.lastProgress.stateOperators
            .find(_.operatorName == "symmetricHashJoin").get
          assert(join.numRowsRemoved == 1)
          assert(join.numRowsTotal == 4)
        })
    }
  }

  // The solver rows cover the unit and the margin of each function; the join runs the same way
  // for all of them.
  Seq("unix_micros" -> 1000000L, "unix_timestamp" -> 1L).foreach {
    case (function, perSecond) =>
      testWithStateFormats(s"a left outer join bounded through $function emits unmatched rows") {
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
          val leftInput = MemoryStream[(Int, Long)]
          val rightInput = MemoryStream[(Int, Long)]
          val joined = leftOuterJoin(leftInput, rightInput, s"$function(rt) >= $function(lt) " +
            s"AND $function(rt) <= $function(lt) + ${10 * perSecond}")
          testStream(joined)(
            AddData(leftInput, (1, 1000L)),
            CheckNewAnswer(),
            moveWatermark(leftInput, rightInput, 100000L),
            CheckNewAnswer(),
            // At a watermark of 100 s, a right row can match only a left row above 90 s.
            AddData(rightInput, (9, 100001L)),
            CheckNewAnswer(Row(1, 1000L, null, null)))
        }
      }
  }

  /** Inputs of (key, time in ms), each with a 0 second watermark on its time, lt or rt. */
  private def watermarkedInputs(
      leftInput: MemoryStream[(Int, Long)],
      rightInput: MemoryStream[(Int, Long)]): (DataFrame, DataFrame) = {
    val left = leftInput.toDF().toDF("lk", "ms")
      .select($"lk", timestamp_millis($"ms").as("lt"))
      .withWatermark("lt", "0 seconds")
    val right = rightInput.toDF().toDF("rk", "ms")
      .select($"rk", timestamp_millis($"ms").as("rt"))
      .withWatermark("rt", "0 seconds")
    (left, right)
  }

  private val sameSignBound = "lk = rk AND unix_seconds(lt) + unix_seconds(rt) > 100"

  testWithStateFormats("an inner join bounded by unix_seconds of both times keeps its matches") {
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      val leftInput = MemoryStream[(Int, Long)]
      val rightInput = MemoryStream[(Int, Long)]
      val (left, right) = watermarkedInputs(leftInput, rightInput)
      val joined = left.join(right, expr(sameSignBound))
        .select($"lk", unix_millis($"lt"), unix_millis($"rt"))
      testStream(joined)(
        MultiAddData((leftInput, Seq((1, 35000L), (8, 60000L))), (rightInput, Seq((9, 60000L)))),
        CheckNewAnswer(),
        // At a watermark of 60 s, a later right row can be far above it, so it can match a left
        // row of any time.
        AddData(rightInput, (7, 61000L)),
        CheckNewAnswer(),
        AddData(rightInput, (1, 70000L)),
        CheckNewAnswer(Row(1, 35000L, 70000L)))
    }
  }

  testWithStateFormats("a left outer join bounded only by unix_seconds of both times fails") {
    val (left, right) = watermarkedInputs(MemoryStream[(Int, Long)], MemoryStream[(Int, Long)])
    val joined = left.join(right, expr(sameSignBound), "left_outer")
    try {
      val e = intercept[AnalysisException] {
        joined.writeStream.format("memory").queryName("sameSignOuterJoin").start()
      }
      assert(e.getMessage.contains("is not supported without a watermark in the join keys"))
    } finally {
      spark.streams.active.foreach(_.stop())
    }
  }

  Seq(true, false).foreach { oldCheckpoint =>
    val rules = if (oldCheckpoint) "the earlier" else "the conservative"
    testWithStateFormats(s"the join hands $rules cutoff on to the operator after it") {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
        withTempDir { checkpointDir =>
          val checkpoint = checkpointDir.getCanonicalPath
          val leftInput = MemoryStream[(Int, Long)]
          val rightInput = MemoryStream[(Int, Long)]
          val (left, right) = watermarkedInputs(leftInput, rightInput)
          val counts = left
            .join(right, expr("lk = rk AND rt BETWEEN lt AND lt + INTERVAL 1 DAY"), "left_outer")
            .groupBy(window($"lt", "1 hour")).count()
          val leftTime = 1000000L
          testStream(counts)(
            StartStream(
              additionalConfs = Map(legacyConf -> "false"),
              checkpointLocation = checkpoint),
            AddData(leftInput, (1, leftTime)),
            CheckNewAnswer(),
            StopStream)

          if (oldCheckpoint) removeConfFromOffsetLog(checkpoint, legacyConf)

          // The left cutoff is below the right one and the input watermark, so it is the output
          // watermark of the join.
          val watermark = leftTime + 3 * day
          val outputWatermark = watermark - day - (if (oldCheckpoint) 0L else hour) - 1
          testStream(counts)(
            StartStream(
              additionalConfs = Map(legacyConf -> (!oldCheckpoint).toString),
              checkpointLocation = checkpoint),
            moveWatermark(leftInput, rightInput, watermark),
            ProcessAllAvailable(),
            AddData(rightInput, (9, watermark + 1)),
            ProcessAllAvailable(),
            Execute { query =>
              val aggregation = query.lastExecution.executedPlan.collect {
                case s: StateStoreSaveExec => s
              }.head
              assert(aggregation.eventTimeWatermarkForEviction === Some(outputWatermark))
            },
            StopStream)
        }
      }
    }
  }

  // These tests spell out >= and <= rather than BETWEEN: a BETWEEN whose input is not an
  // attribute hides that input in a common expression, which the solver does not see through.
  // That is handled separately.
  private val unixMillisBound =
    "lk = rk AND unix_millis(rt) >= unix_millis(lt) AND unix_millis(rt) <= unix_millis(lt) + 10000"

  testWithStateFormats("a join bounded only through unix_millis fails under the earlier rules") {
    val (left, right) = watermarkedInputs(MemoryStream[(Int, Long)], MemoryStream[(Int, Long)])
    val joined = left.join(right, expr(unixMillisBound), "left_outer")
    withSQLConf(unixLegacyConf -> "true") {
      try {
        val e = intercept[AnalysisException] {
          joined.writeStream.format("memory").queryName("unixLegacyOuterJoin").start()
        }
        assert(e.getMessage.contains("is not supported without a watermark in the join keys"))
      } finally {
        spark.streams.active.foreach(_.stop())
      }
    }
  }

  Seq(true, false).foreach { oldCheckpoint =>
    val name = if (oldCheckpoint) {
      "a checkpoint without the unix conf fails at restart when bounded only through unix_seconds"
    } else {
      "a new checkpoint keeps a bound only through unix_seconds after a restart"
    }
    testWithStateFormats(name) {
      withTempDir { checkpointDir =>
        val checkpoint = checkpointDir.getCanonicalPath
        val leftInput = MemoryStream[(Int, Long)]
        val rightInput = MemoryStream[(Int, Long)]
        val (left, right) = watermarkedInputs(leftInput, rightInput)
        val unixBound = "lk = rk AND unix_seconds(rt) >= unix_seconds(lt) AND " +
          "unix_seconds(rt) <= unix_seconds(lt) + 10"
        val intervalBound = "lk = rk AND rt BETWEEN lt AND lt + INTERVAL 10 SECONDS"
        def start(condition: String): StreamingQuery =
          // The memory sink does not recover from a checkpoint in Append mode.
          left.join(right, expr(condition), "left_outer").writeStream.format("noop")
            .option("checkpointLocation", checkpoint)
            .start()
        try {
          // The old checkpoint gets the key removed below, and the restart changes its join
          // condition to one bounded only through unix_seconds.
          val first = start(if (oldCheckpoint) intervalBound else unixBound)
          leftInput.addData((1, 1000L))
          first.processAllAvailable()
          first.stop()

          if (oldCheckpoint) {
            removeConfFromOffsetLog(checkpoint, unixLegacyConf)
            // The checkpoint restores the earlier rules, which give the left input no cutoff.
            val e = intercept[AnalysisException](start(unixBound))
            assert(e.getMessage.contains("is not supported without a watermark in the join keys"))
          } else {
            // The checkpoint pins the new rules, whatever the session sets.
            withSQLConf(unixLegacyConf -> "true") {
              val restarted = start(unixBound)
              rightInput.addData((9, 100000L))
              restarted.processAllAvailable()
              assert(restarted.isActive)
            }
          }
        } finally {
          spark.streams.active.foreach(_.stop())
        }
      }
    }
  }

  /** Removes `key` from the confs in every offset log entry of the checkpoint. */
  private def removeConfFromOffsetLog(checkpoint: String, key: String): Unit = {
    val offsetsPath = checkpoint + "/offsets"
    val offsetLog = new OffsetSeqLog(spark, offsetsPath)
    (0L to offsetLog.getLatest().get._1).foreach { batchId =>
      val updated = offsetLog.get(batchId).get match {
        case offsets: OffsetSeq =>
          offsets.copy(metadataOpt = offsets.metadataOpt.map { metadata =>
            metadata.copy(conf = metadata.conf - key)
          })
        case offsets: OffsetMap =>
          offsets.copy(metadata = offsets.metadata.copy(conf = offsets.metadata.conf - key))
      }
      val batchFile = new Path(offsetsPath, batchId.toString)
      val fs = batchFile.getFileSystem(spark.sessionState.newHadoopConf())
      assert(fs.delete(batchFile, false))
      assert(offsetLog.add(batchId, updated))
    }
  }

  Seq(true, false).foreach { oldCheckpoint =>
    val name = if (oldCheckpoint) {
      "a checkpoint without the legacy conf keeps the earlier cutoff after a restart"
    } else {
      "a new checkpoint keeps the conservative cutoff after a restart"
    }
    testWithStateFormats(name) {
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
        withTempDir { checkpointDir =>
          val checkpoint = checkpointDir.getCanonicalPath
          val leftInput = MemoryStream[(Int, Long)]
          val rightInput = MemoryStream[(Int, Long)]
          val joined = leftOuterJoin(leftInput, rightInput,
            "rt BETWEEN lt AND lt + INTERVAL 24 HOURS")
          val leftTime = 1000000L
          testStream(joined)(
            StartStream(
              additionalConfs = Map(legacyConf -> "false"),
              checkpointLocation = checkpoint),
            AddData(leftInput, (1, leftTime)),
            CheckNewAnswer(),
            moveWatermark(leftInput, rightInput, leftTime + day + 1),
            CheckNewAnswer(),
            StopStream)

          if (oldCheckpoint) removeConfFromOffsetLog(checkpoint, legacyConf)

          // The restarted run asks for the opposite of what the checkpoint records.
          val expected = if (oldCheckpoint) Seq(Row(1, leftTime, null, null)) else Seq.empty
          testStream(joined)(
            StartStream(
              additionalConfs = Map(legacyConf -> (!oldCheckpoint).toString),
              checkpointLocation = checkpoint),
            AddData(rightInput, (9, leftTime + day + 2)),
            CheckNewAnswer(expected: _*),
            Execute { query =>
              assert(query.sparkSessionForStream.conf.get(legacyConf) == oldCheckpoint.toString)
            },
            StopStream)
        }
      }
    }
  }

  Seq(
    "cast" -> ("CAST(lt AS DOUBLE) > CAST(rt AS DOUBLE) - " +
      "CAST(TIMESTAMP '1970-01-01 00:00:10 UTC' AS DOUBLE)"),
    "unix_seconds" -> ("unix_seconds(lt) > unix_seconds(rt) - " +
      "unix_seconds(TIMESTAMP '1970-01-01 00:00:10 UTC')")
  ).foreach { case (label, condition) =>
    Seq(true, false).foreach { excludeConstantFolding =>
      val optimizer =
        if (excludeConstantFolding) "without ConstantFolding" else "default optimizer"
      testWithStateFormats(
          s"SPARK-62899: TIMESTAMP literal in range condition under $label, $optimizer") {
        val excluded = if (excludeConstantFolding) {
          Seq(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> ConstantFolding.ruleName)
        } else {
          Nil
        }
        withSQLConf((SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") +: excluded: _*) {
          val leftInput = MemoryStream[(Int, Long)]
          val rightInput = MemoryStream[(Int, Long)]
          val joined = leftOuterJoin(leftInput, rightInput, condition)
          testStream(joined)(
            MultiAddData(
              (leftInput, Seq((1, 10000L), (2, 20000L), (7, 25000L))),
              (rightInput, Seq((9, 25000L)))),
            CheckNewAnswer(),
            // Watermark is 25 s, so the left cutoff is 14.999 s (cast), 12 s (unix_seconds without
            // ConstantFolding), or 13 s (unix_seconds with the default optimizer, where the
            // folded literal adds no rounding margin). Key 1 at 10 s is evicted and emitted as
            // unmatched; key 2 at 20 s stays in state.
            AddData(rightInput, (8, 26000L)),
            CheckNewAnswer(Row(1, 10000L, null, null)),
            AddData(rightInput, (2, 26000L)),
            CheckNewAnswer(Row(2, 20000L, 2, 26000L)))
        }
      }
    }
  }
}
