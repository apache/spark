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
import org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf

/**
 * A stream-stream join evicted by a watermarked join key that shifts an input's event time
 * forward, as in `leftTime = rightTime + INTERVAL 1 SECOND`, keeps rows of that input with the
 * event time down to the watermark minus the shift. Its output watermark must not be above them,
 * or a later stateful operator drops the joined rows as late.
 */
class StreamingJoinKeyShiftWatermarkSuite extends StreamTest {
  import testImplicits._

  private val legacyConf = SQLConf.STREAMING_JOIN_LEGACY_IGNORE_KEY_SHIFT_IN_STATE_WATERMARK.key

  private val stateFormats = Seq(
    "2" -> Seq(SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key -> "2"),
    "4" -> Seq(SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key -> "4",
      SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider].getName))

  private def input(side: String): (MemoryStream[(Int, Long)], DataFrame) = {
    val stream = MemoryStream[(Int, Long)]
    (stream, stream.toDF().toDF(s"${side}Key", "millis")
      .select(col(s"${side}Key"), timestamp_millis($"millis").as(s"${side}Time"))
      .withWatermark(s"${side}Time", "10 seconds"))
  }

  // A count per 10-second window of the right input's time, after the join. Only the joined row
  // of left (1, 20.5 s) and right (1, 19.5 s) matches, so the batch answer is window 10 s with
  // count 1.
  private def windowCountAfterJoin(condition: String)
      : (MemoryStream[(Int, Long)], MemoryStream[(Int, Long)], DataFrame) = {
    val (leftInput, left) = input("left")
    val (rightInput, right) = input("right")
    val counts = left.join(right, expr(condition))
      .groupBy(window($"rightTime", "10 seconds")).count()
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

  // The batches run with the global watermark at 9.5 s, 20 s, 20 s, 20 s, 50 s and 50 s. The
  // right row (1, 19.5 s) stays in state while its key, 20.5 s, is above the watermark, and
  // matches the left row (1, 20.5 s), which arrives when the watermark is 20 s. Each data batch
  // checks its new output: only the last one emits a window.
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

  for ((format, formatConfs) <- stateFormats) {
    test(s"a window after a join on a key shifted forward from the right event time keeps the " +
        s"rows that the right state holds, state format $format") {
      withSQLConf(formatConfs :+
          (SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false"): _*) {
        withTempDir { checkpoint =>
          val (leftInput, rightInput, counts) = windowCountAfterJoin(shiftedKey)
          testStream(counts, OutputMode.Append)(runRepro(leftInput, rightInput,
            checkpoint.getCanonicalPath, atRestart = Nil, expectedOutputWatermark = 49000L,
            expected = Seq(Row(10L, 1L))): _*)
        }
      }
    }

    test(s"a checkpoint written without the key shift in the state watermark keeps the " +
        s"watermark and its output, state format $format") {
      withSQLConf(formatConfs :+
          (SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false"): _*) {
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
  }

  test("the join on a zero-width range of the shifted right event time gives the same answer") {
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      withTempDir { checkpoint =>
        val (leftInput, rightInput, counts) = windowCountAfterJoin("leftKey = rightKey AND " +
          "leftTime BETWEEN rightTime + INTERVAL 1 SECOND AND rightTime + INTERVAL 1 SECOND")
        testStream(counts, OutputMode.Append)(runRepro(leftInput, rightInput,
          checkpoint.getCanonicalPath, atRestart = Nil, expectedOutputWatermark = 48999L,
          expected = Seq(Row(10L, 1L))): _*)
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
}
