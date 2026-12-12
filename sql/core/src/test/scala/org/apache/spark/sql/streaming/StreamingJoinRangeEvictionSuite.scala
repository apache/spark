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

import org.apache.spark.sql.{AnalysisException, DataFrame, Row}
import org.apache.spark.sql.catalyst.analysis.StreamingJoinHelper
import org.apache.spark.sql.execution.streaming.checkpointing.{OffsetMap, OffsetSeq, OffsetSeqLog}
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinExec
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinHelper.JoinStateValueWatermarkPredicate
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.tags.SlowSQLTest
import org.apache.spark.util.Utils

@SlowSQLTest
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

  // The condition bounds the left input only through leftDate cast to TIMESTAMP, which eviction
  // does not accept, so the left input is not evicted; earlier versions evicted it by leftTime
  // with the cutoff from leftDate. A negative start gives a NULL leftTime, which the condition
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

  // The condition bounds the left input only through a DATE column cast to TIMESTAMP, which
  // eviction does not accept, so the left input is not evicted. Earlier versions applied that
  // cutoff to leftTime. An outer join would then never emit the unmatched left rows.
  for (version <- Seq(2, 4)) {
    test(s"an input bounded only through a cast column is not evicted, V$version") {
      withJoinConf(version) {
        val (leftInput, rightInput, result) = joinWithDate("inner")
        testStream(result)(
          // The left row with a NULL leftTime and a leftDate of one day matches.
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (1, -1L, 1), (2, 100L, 0)), AddData(rightInput, (1, 100L)))),
          CheckNewAnswer(Row(1, 100L, null)),
          StreamProgressLockedActions(Seq(
            AddData(leftInput, (8, 400L, 0)), AddData(rightInput, (1, 400L)))),
          CheckNewAnswer(Row(1, 400L, null)),
          AddData(rightInput, (1, 500L)),
          CheckNewAnswer(Row(1, 500L, null)))
      }
    }

    test(s"an outer join of an input bounded only through a cast column is rejected, " +
        s"V$version") {
      withJoinConf(version) {
        val (leftInput, _, result) = joinWithDate("left_outer")
        testStream(result)(
          AddData(leftInput, (1, 100L, 1)),
          expectNotEvicted("left", "LEFT OUTER"))
      }
    }
  }

  // The right input is bounded only through its DATE column cast to TIMESTAMP, and the left one
  // by its event time, so the right and full outer joins fail for the right input.
  for (version <- Seq(2, 4); joinType <- Seq("right_outer", "full_outer")) {
    test(s"a $joinType join of a right input bounded only through a cast column is rejected, " +
        s"V$version") {
      withJoinConf(version) {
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
          AddData(rightInput, (1, 100L, 1)),
          expectNotEvicted("right", if (joinType == "right_outer") "RIGHT OUTER" else "FULL OUTER"))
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

  // The other input of a full outer join whose condition bounds only one input is not evicted,
  // so its unmatched rows are never emitted, as in earlier versions. The watermark direction
  // check rejects such a new join, so the test runs it as a query restarted from a checkpoint of
  // an earlier version, which only warns.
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
              CheckNewAnswer(Row(5, 3000L, 5, 3000L)),
              // Neither input is evicted, so the left row at 100 still matches.
              AddData(rightInput, (1, 100L)),
              CheckNewAnswer(Row(1, 100L, 1, 100L)),
              assertNumStateRows(total = 7, updated = 7))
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
  // first because its non-foldable interval may add months and the second because it casts an
  // event time, so the joiner reads every stored left row of the key.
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
  // evaluate as a time, either directly or through arithmetic inside a cast. The left row
  // (1, leftTime 100 s, leftEnd 2000 s) still matches the right row at 460 s.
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
  // runs the outer join of an input bounded only through a cast column, which is never evicted.
  test("an outer join of an input bounded only through a cast column runs with unsupported " +
      "operation checks off") {
    withJoinConf(2, SQLConf.UNSUPPORTED_OPERATION_CHECK_ENABLED.key -> "false") {
      val (leftInput, rightInput, result) = joinWithDate("left_outer")
      testStream(result)(
        AddData(leftInput, (1, 100L, 1)),
        CheckNewAnswer(),
        AddData(rightInput, (1, 100L)),
        CheckNewAnswer(Row(1, 100L, 100L)))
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

  // A checkpoint of an earlier version restores the rules that give no cutoff through unix time
  // functions. A new checkpoint sees through them, so it evicts leftTime at its own cutoff, from
  // the unix time bound: the restart warns, and names no other bound. Without that bound, a new
  // checkpoint would not evict the left input, so the warning also names the remedy.
  for {
    (shape, otherBound, namesRemedy) <- Seq(
      ("no other bound", "", true),
      ("unix_seconds", " AND unix_seconds(leftTime) >= unix_seconds(rightTime) - 600", false),
      ("unix_millis", " AND unix_millis(leftTime) >= unix_millis(rightTime) - 600000", false))
    joinType <- Seq("inner", "left_outer")
  } {
    test(s"restart with the earlier rules names the remedy only when a new checkpoint needs it, " +
        s"$shape, $joinType") {
      withJoinConf(2) {
        withTempDir { checkpoint =>
          val (leftInput, rightInput, result) =
            joinBoundedThroughNumber("number", joinType, otherBound)
          // As a checkpoint of an earlier version restores them.
          withSQLConf(legacyEvictionKey -> "true",
              SQLConf.STREAMING_JOIN_LEGACY_COUNT_INEXACT_CUTOFF_TERMS_AS_EXACT.key -> "true",
              SQLConf.STREAMING_JOIN_LEGACY_DERIVE_NO_CUTOFF_THROUGH_UNIX_TIME_FUNCTIONS.key ->
                "true") {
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
