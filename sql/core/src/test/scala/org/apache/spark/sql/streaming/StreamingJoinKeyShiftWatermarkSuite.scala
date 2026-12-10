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
import java.nio.file.Files

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinExec
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf

/**
 * A stream-stream join evicted by a watermarked join key that is an input's event time plus a
 * constant, as in `leftTime = rightTime + INTERVAL 1 SECOND`, keeps rows of that input with the
 * event time down to the watermark minus the shift. Its output watermark must not be above them,
 * or a later stateful operator drops the joined rows as late.
 */
class StreamingJoinKeyShiftWatermarkSuite extends StreamTest {
  import testImplicits._

  private val legacyConf = SQLConf.STREAMING_JOIN_LEGACY_IGNORE_KEY_SHIFT_IN_STATE_WATERMARK.key

  private def input(side: String): (MemoryStream[(Int, Long)], DataFrame) = {
    val stream = MemoryStream[(Int, Long)]
    (stream, stream.toDF().toDF(s"${side}Key", "millis")
      .select(col(s"${side}Key"), timestamp_millis($"millis").as(s"${side}Time"))
      .withWatermark(s"${side}Time", "10 seconds"))
  }

  // A count per window of `windowOn`, after the join.
  private def windowCountAfterJoin(
      condition: String,
      joinType: String = "inner",
      windowOn: String = "rightTime",
      filter: Option[String] = None)
      : (MemoryStream[(Int, Long)], MemoryStream[(Int, Long)], DataFrame) = {
    val (leftInput, left) = input("left")
    val (rightInput, right) = input("right")
    val joined = left.join(right, expr(condition), joinType)
    val counts = filter.map(f => joined.where(f)).getOrElse(joined)
      .groupBy(window(col(windowOn), "10 seconds")).count()
      .select($"window.start".cast("long"), $"count")
    (leftInput, rightInput, counts)
  }

  private val shiftedKey = "leftKey = rightKey AND leftTime = rightTime + INTERVAL 1 SECOND"

  private def outputWatermarkAt(watermarkMs: Long, expected: Long): StreamAction =
    AssertOnQuery { q =>
      val join = q.lastExecution.executedPlan.collect {
        case j: StreamingSymmetricHashJoinExec => j
      }.head
      assert(join.produceOutputWatermark(watermarkMs).contains(expected))
      true
    }

  // Removes the conf from the offset log, as in a checkpoint written before it existed.
  private def removeConfFromOffsetLog(checkpoint: File): Unit = {
    new File(checkpoint, "offsets").listFiles().foreach { file =>
      if (file.getName.endsWith(".crc")) {
        assert(file.delete())
      } else {
        val content = Files.readString(file.toPath)
        val updated = content.replace(s""""$legacyConf":"false",""", "")
          .replace(s""","$legacyConf":"false"""", "")
        assert(content.contains(legacyConf) && !updated.contains(legacyConf))
        Files.writeString(file.toPath, updated)
      }
    }
  }

  // Adds each micro-batch of (left rows, right rows) and checks that only the last one emits,
  // `expected`. A micro-batch drops late rows by the watermark of the one before it.
  private def runBatches(
      leftInput: MemoryStream[(Int, Long)],
      rightInput: MemoryStream[(Int, Long)],
      batches: Seq[(Seq[(Int, Long)], Seq[(Int, Long)])],
      expected: Seq[Row]): Seq[StreamAction] = {
    batches.zipWithIndex.flatMap { case ((leftRows, rightRows), i) =>
      val add = if (leftRows.isEmpty) {
        AddData(rightInput, rightRows: _*)
      } else if (rightRows.isEmpty) {
        AddData(leftInput, leftRows: _*)
      } else {
        MultiAddData(leftInput, leftRows: _*)(rightInput, rightRows: _*)
      }
      Seq(add, if (i == batches.length - 1) CheckNewAnswer(expected: _*) else CheckNewAnswer())
    }
  }

  // The batches run with the global watermark at 0, 9.5 s, 20 s, 20 s, 20 s and 50 s. The
  // right row (1, 19.5 s) stays in state while its key, 20.5 s, is above the watermark, and
  // matches the left row (1, 20.5 s), which arrives when the watermark is 20 s. Each data batch
  // checks its new output: with the shift counted, only the last one emits a window, and the
  // legacy run emits none.
  private def runRepro(
      leftInput: MemoryStream[(Int, Long)],
      rightInput: MemoryStream[(Int, Long)],
      checkpoint: String,
      atRestart: Seq[StreamAction],
      expectedOutputWatermark: Long,
      expected: Seq[Row]): Seq[StreamAction] = Seq(
    StartStream(checkpointLocation = checkpoint),
    MultiAddData(rightInput, (1, 19500L))(leftInput, (2, 19500L)),
    CheckNewAnswer(),
    MultiAddData(leftInput, (3, 30000L))(rightInput, (4, 30000L)),
    CheckNewAnswer(),
    MultiAddData(leftInput, (8, 25000L))(rightInput, (9, 25000L)),
    CheckNewAnswer(),
    StopStream) ++ atRestart ++ Seq(
    StartStream(checkpointLocation = checkpoint),
    AddData(leftInput, (1, 20500L)),
    CheckNewAnswer(),
    MultiAddData(leftInput, (5, 60000L))(rightInput, (6, 60000L)),
    CheckNewAnswer(),
    AddData(leftInput, (7, 61000L)),
    CheckNewAnswer(expected: _*),
    outputWatermarkAt(50000L, expectedOutputWatermark))

  private def withNoDataBatchesOff(body: => Unit): Unit =
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false")(body)

  // The output watermark does not depend on the state format, so one format is enough.
  test("a window after a join on a key shifted forward from the right event time keeps the " +
      "rows that the right state holds") {
    withNoDataBatchesOff {
      withTempDir { checkpoint =>
        val (leftInput, rightInput, counts) = windowCountAfterJoin(shiftedKey)
        testStream(counts, OutputMode.Append)(runRepro(leftInput, rightInput,
          checkpoint.getCanonicalPath, atRestart = Nil, expectedOutputWatermark = 49000L,
          expected = Seq(Row(10L, 1L))): _*)
      }
    }
  }

  test("a checkpoint written without the key shift in the state watermark keeps the " +
      "watermark and its output") {
    withNoDataBatchesOff {
      withTempDir { checkpoint =>
        val (leftInput, rightInput, counts) = windowCountAfterJoin(shiftedKey)
        // As before this conf: the joined row is below the output watermark and dropped. The
        // restored checkpoint keeps that, so that a window it emitted is not emitted again.
        testStream(counts, OutputMode.Append)(runRepro(leftInput, rightInput,
          checkpoint.getCanonicalPath,
          atRestart = Seq(Execute(_ => removeConfFromOffsetLog(checkpoint))),
          expectedOutputWatermark = 50000L, expected = Nil): _*)
      }
    }
  }

  test("the batch answer of the window after the join is window 10 s with count 1") {
    val left = Seq((2, 19500L), (3, 30000L), (8, 25000L), (1, 20500L), (5, 60000L), (7, 61000L))
      .toDF("leftKey", "millis").select($"leftKey", timestamp_millis($"millis").as("leftTime"))
    val right = Seq((1, 19500L), (4, 30000L), (9, 25000L), (6, 60000L))
      .toDF("rightKey", "millis").select($"rightKey", timestamp_millis($"millis").as("rightTime"))
    val counts = left.join(right, expr(shiftedKey))
      .groupBy(window($"rightTime", "10 seconds")).count()
      .select($"window.start".cast("long"), $"count")
    assert(counts.collect().toSeq === Seq(Row(10L, 1L)))
  }

  // The right row (1, 19.5 s) never matches. The watermark is 20 s in the third micro-batch
  // and 20.6 s in the fourth, which evicts the row, as its key 20.5 s is at or below 20.6 s,
  // and emits it padded with NULLs. That micro-batch drops late rows by the join's output
  // watermark at 20 s: the row is at 19.5 s, below 20 s but above 20 s minus the shift.
  test("a window after a right outer join on a shifted right key keeps the NULL-padded rows " +
      "that eviction emits") {
    val batches = Seq(
      (Seq((2, 20500L)), Seq((1, 19500L))),
      (Seq((3, 31000L)), Seq((3, 30000L))),
      (Seq((5, 31600L)), Seq((5, 30600L))),
      (Seq((7, 31700L)), Seq((7, 30700L))),
      (Seq((8, 61000L)), Seq((8, 60000L))),
      (Seq((9, 61100L)), Seq((9, 60100L))))
    val unmatched = "leftKey IS NULL"
    withNoDataBatchesOff {
      val (leftInput, rightInput, counts) =
        windowCountAfterJoin(shiftedKey, "right_outer", filter = Some(unmatched))
      testStream(counts, OutputMode.Append)(
        runBatches(leftInput, rightInput, batches, Seq(Row(10L, 1L))): _*)
    }
    val left = batches.flatMap(_._1).toDF("leftKey", "millis")
      .select($"leftKey", timestamp_millis($"millis").as("leftTime"))
    val right = batches.flatMap(_._2).toDF("rightKey", "millis")
      .select($"rightKey", timestamp_millis($"millis").as("rightTime"))
    val batchAnswer = left.join(right, expr(shiftedKey), "right_outer").where(unmatched)
      .groupBy(window($"rightTime", "10 seconds")).count()
      .select($"window.start".cast("long"), $"count")
    assert(batchAnswer.collect().toSeq === Seq(Row(10L, 1L)))
  }

  // As the inner join case with the inputs swapped: the left row (1, 19.5 s), with key 20.5 s,
  // matches the right row (1, 20.5 s) when the watermark is 20 s. A left semi join's output
  // watermark comes from the left state watermark only.
  test("a window after a left semi join on a shifted left key keeps the rows that the left " +
      "state holds") {
    val condition = "leftKey = rightKey AND leftTime + INTERVAL 1 SECOND = rightTime"
    val batches = Seq(
      (Seq((1, 19500L)), Seq((2, 19500L))),
      (Seq((4, 30000L)), Seq((3, 30000L))),
      (Seq((9, 25000L)), Seq((8, 25000L))),
      (Seq.empty, Seq((1, 20500L))),
      (Seq((6, 60000L)), Seq((5, 60000L))),
      (Seq.empty, Seq((7, 61000L))))
    withNoDataBatchesOff {
      val (leftInput, rightInput, counts) =
        windowCountAfterJoin(condition, "left_semi", windowOn = "leftTime")
      testStream(counts, OutputMode.Append)(
        runBatches(leftInput, rightInput, batches, Seq(Row(10L, 1L))): _*)
    }
  }

  // In America/Los_Angeles, one day after 2026-10-31 19:00 UTC (12:00 PDT) is 2026-11-01 20:00
  // UTC (12:00 PST), 25 hours later. The right row at T0 stays in state while its key T0 + 25 h
  // is above the watermark, and matches the left row at T0 + 25 h, which arrives when the
  // watermark is T0 + 24.5 h - 10 s. Counting the day as 24 hours would put the output
  // watermark at T0 + 0.5 h - 10 s, above the end of the joined row's window [T0, T0 + 10 s),
  // and the window aggregation would drop the row.
  test("a window after a join on a key shifted by a day keeps the rows that the right state " +
      "holds across a daylight saving time change") {
    val t0 = 1793473200000L // 2026-10-31T19:00:00Z
    val hour = 3600000L
    val condition = "leftKey = rightKey AND leftTime = rightTime + INTERVAL 1 DAY"
    val batches = Seq(
      (Seq((2, t0)), Seq((1, t0))),
      (Seq((3, t0 + 24 * hour + hour / 2)), Seq((4, t0 + 24 * hour + hour / 2))),
      (Seq((8, t0 + 24 * hour)), Seq((9, t0 + 24 * hour))),
      (Seq((1, t0 + 25 * hour)), Seq.empty),
      (Seq((5, t0 + 30 * hour)), Seq((6, t0 + 30 * hour))),
      (Seq((7, t0 + 30 * hour + 1000)), Seq.empty))
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
      withNoDataBatchesOff {
        val (leftInput, rightInput, counts) =
          windowCountAfterJoin(condition)
        testStream(counts, OutputMode.Append)(
          runBatches(leftInput, rightInput, batches, Seq(Row(t0 / 1000, 1L))): _*)
      }
      val left = batches.flatMap(_._1).toDF("leftKey", "millis")
        .select($"leftKey", timestamp_millis($"millis").as("leftTime"))
      val right = batches.flatMap(_._2).toDF("rightKey", "millis")
        .select($"rightKey", timestamp_millis($"millis").as("rightTime"))
      val batchAnswer = left.join(right, expr(condition))
        .groupBy(window($"rightTime", "10 seconds")).count()
        .select($"window.start".cast("long"), $"count")
      assert(batchAnswer.collect().toSeq === Seq(Row(t0 / 1000, 1L)))
    }
  }
}
