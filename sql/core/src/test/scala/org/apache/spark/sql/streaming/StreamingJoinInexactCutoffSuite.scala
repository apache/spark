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

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.streaming.checkpointing.{OffsetMap, OffsetSeq, OffsetSeqLog}
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.tags.SlowSQLTest

/**
 * Stream-stream joins whose range condition adds whole days or casts an event time to a number.
 * The solver counts such a term as exact, so the cutoff it derives can be above a row that a
 * later row of the other input still matches.
 */
@SlowSQLTest
class StreamingJoinInexactCutoffSuite extends StreamTest {
  import testImplicits._

  private val legacyConf = SQLConf.STREAMING_JOIN_LEGACY_INEXACT_CUTOFF_TERMS_AS_EXACT.key

  private def millis(instant: String): Long = Instant.parse(instant).toEpochMilli

  private def testWithStateFormats(name: String)(body: => Unit): Unit = {
    Seq(2, 4).foreach { version =>
      test(s"$name (state format version $version)") {
        withSQLConf(
            SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key -> version.toString,
            SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider].getName,
            SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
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
        // The watermark is 10.9 s, so the solver puts the left cutoff at 15.899 s.
        AddData(rightInput, (8, 10910L)),
        CheckNewAnswer(),
        // CAST(15.5 s AS BIGINT) = 15 >= CAST(10.95 s AS BIGINT) + 5 = 15.
        AddData(rightInput, (1, 10950L)),
        CheckNewAnswer(Row(1, 15500L, 1, 10950L)))
    }
  }

  private val day = 24L * 60 * 60 * 1000
  private val margin = 36L * 60 * 60 * 1000

  /** Moves the watermark of both inputs to `watermark` ms, with rows that match nothing. */
  private def moveWatermark(
      leftInput: MemoryStream[(Int, Long)],
      rightInput: MemoryStream[(Int, Long)],
      watermark: Long): StreamAction =
    MultiAddData((leftInput, Seq((8, watermark))), (rightInput, Seq((9, watermark))))

  testWithStateFormats("INTERVAL 24 HOURS in UTC evicts 36 hours after the exact cutoff") {
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      val leftInput = MemoryStream[(Int, Long)]
      val rightInput = MemoryStream[(Int, Long)]
      val joined = leftOuterJoin(leftInput, rightInput,
        "rt BETWEEN lt AND lt + INTERVAL 24 HOURS")
      // The left cutoff is the watermark less a day, 36 hours and 1 ms.
      val leftTime = 1000000L
      val evicted = leftTime + day + margin + 1
      testStream(joined)(
        AddData(leftInput, (1, leftTime)),
        CheckNewAnswer(),
        moveWatermark(leftInput, rightInput, leftTime + day + 1),
        CheckNewAnswer(),
        moveWatermark(leftInput, rightInput, evicted - 1),
        // This batch runs at a watermark of a day and 1 ms past the left row, where the exact
        // cutoff reaches it.
        CheckNewAnswer(),
        moveWatermark(leftInput, rightInput, evicted),
        CheckNewAnswer(),
        AddData(rightInput, (9, evicted + 1)),
        CheckNewAnswer(Row(1, leftTime, null, null)))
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
        // At a watermark of 20 s, a right row can match only a left row above it, so the right
        // row at 5 s is evicted.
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

  Seq("unix_seconds" -> 1L, "unix_millis" -> 1000L, "unix_micros" -> 1000000L).foreach {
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
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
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
}
