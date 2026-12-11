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

import org.apache.spark.SparkException
import org.apache.spark.sql.{AnalysisException, DataFrame, Row}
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
  // matches. Only `between` bounds both inputs, so only it evicts both inputs of a full outer
  // join.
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
    // State format versions 1 to 3 write no version 2 operator metadata.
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

  // An inner join whose inputs have no watermark in the first run, so state format 4 stores their
  // rows in random buckets. The second run adds watermarks.
  private def joinAddingWatermarks(
      leftInput: MemoryStream[(Int, Long)],
      rightInput: MemoryStream[(Int, Long)],
      condition: String,
      leftWatermark: Boolean,
      rightWatermark: Boolean,
      joinType: String = "inner",
      failWhileSet: Boolean = false): DataFrame = {
    val leftRows = leftInput.toDF().toDF("leftKey", "time")
      .select($"leftKey", timestamp_seconds($"time").as("leftTime"))
    val left = if (failWhileSet) leftRows.where(failWhileSetFilter($"leftKey")) else leftRows
    val right = rightInput.toDF().toDF("rightKey", "time")
      .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
    (if (leftWatermark) left.withWatermark("leftTime", "0 seconds") else left)
      .join(if (rightWatermark) right.withWatermark("rightTime", "0 seconds") else right,
        expr(s"leftKey = rightKey AND $condition"), joinType)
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

  private val failWhileSetFilter = udf { (_: Int) =>
    if (StreamingJoinRangeEvictionSuite.failRows) {
      throw new IllegalStateException("injected failure")
    }
    true
  }.asNondeterministic()

  // Stops the run with the injected failure while StreamingJoinRangeEvictionSuite.failRows is
  // set, so that its first micro-batch is planned but never commits.
  private def runFailingBeforeFirstCommit(checkpoint: File, query: DataFrame)(
      actions: StreamAction*): Unit = {
    StreamingJoinRangeEvictionSuite.failRows = true
    try {
      testStream(query)(Seq[StreamAction](
        StartStream(checkpointLocation = checkpoint.getCanonicalPath)) ++ actions ++ Seq(
        ExpectFailure[SparkException](
          e => assert(Utils.exceptionString(e).contains("injected failure")),
          typeIsSuperClass = true)): _*)
    } finally {
      StreamingJoinRangeEvictionSuite.failRows = false
    }
    assert(!new File(checkpoint, "commits/0").exists())
  }

  test("V4 restart replaces the state order that a first micro-batch that never committed " +
      "recorded") {
    withJoinConf(4) {
      withTempDir { checkpoint =>
        val leftInput = MemoryStream[(Int, Long, Long)]
        val rightInput = MemoryStream[(Int, Long)]
        def query(range: String): DataFrame = {
          val left = leftInput.toDF().toDF("leftKey", "start", "end")
            .select($"leftKey", timestamp_seconds($"start").as("leftTime"),
              timestamp_seconds($"end").as("expiry"))
            .withWatermark("leftTime", "60 seconds")
            .where(failWhileSetFilter($"leftKey"))
          val right = rightInput.toDF().toDF("rightKey", "time")
            .select($"rightKey", timestamp_seconds($"time").as("rightTime"))
            .withWatermark("rightTime", "60 seconds")
          left.join(right, expr(s"leftKey = rightKey AND $range"), "left_outer")
            .select($"leftKey", $"expiry".cast("long"), $"rightTime".cast("long"))
        }
        runFailingBeforeFirstCommit(checkpoint,
            query("rightTime BETWEEN leftTime AND leftTime + INTERVAL 10 MINUTES"))(
          AddData(leftInput, (1, 100L, 700L)))
        assert(stateOrders(checkpoint)._1 === byLeftTime)
        // The next run runs the batch again, ordering the left state by expiry.
        val byExpiryQuery = query("rightTime BETWEEN leftTime AND expiry")
        testStream(byExpiryQuery)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(rightInput, (1, 200L)),
          CheckNewAnswer(Row(1, 700L, 200L)),
          StopStream)
        assert(stateOrders(checkpoint)._1 === byExpiry)
        testStream(byExpiryQuery)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(rightInput, (1, 300L)),
          CheckNewAnswer(Row(1, 700L, 300L)))
      }
    }
  }

  test("V4 restart checks the order of the committed state, not of a first micro-batch that " +
      "never committed") {
    withJoinConf(4) {
      withTempDir { checkpoint =>
        val leftInput = MemoryStream[(Int, Long)]
        val rightInput = MemoryStream[(Int, Long)]
        def query(watermarks: Boolean): DataFrame = joinAddingWatermarks(
          leftInput, rightInput, "true", watermarks, watermarks, failWhileSet = true)
        runFailingBeforeFirstCommit(checkpoint, query(watermarks = true))(
          AddData(leftInput, (1, 1000L)))
        // The next run stores the left row in random buckets.
        testStream(query(watermarks = false))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(rightInput, (2, 1100L)),
          CheckNewAnswer(),
          StopStream)
        assert(stateOrders(checkpoint)._1 === Some(JoinStateOrder.Unordered))
        testStream(query(watermarks = true))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(rightInput, (1, 1200L)),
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

  // The left outer join emits the unmatched left rows, which a query that orders them by random
  // buckets would never evict, so the move to random buckets fails instead of warning.
  test("V4 restart from an event-time order to random buckets fails for an outer input") {
    withJoinConf(4) {
      withTempDir { checkpoint =>
        val leftInput = MemoryStream[(Int, Long)]
        val rightInput = MemoryStream[(Int, Long)]
        val range =
          "leftTime BETWEEN rightTime - INTERVAL 10 MINUTES AND rightTime + INTERVAL 10 MINUTES"
        testStream(joinAddingWatermarks(leftInput, rightInput, range, true, true, "left_outer"))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(leftInput, (1, 1000L)),
          CheckNewAnswer(),
          StopStream)
        testStream(joinAddingWatermarks(leftInput, rightInput, range, false, true, "left_outer"))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(rightInput, (1, 1100L)),
          ExpectFailure[AnalysisException] { e =>
            checkError(
              e.asInstanceOf[AnalysisException],
              condition = "STREAMING_JOIN_STATE_V4_CHECKPOINT_INCOMPATIBLE",
              parameters = Map("side" -> "left",
                "checkpointOrder" -> "the event time `leftTime`",
                "queryOrder" -> "random buckets"))
          })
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
  // Fails every left row that reaches failWhileSetFilter while set.
  @volatile var failRows = false
  // The rows that the idempotent sink of the re-run tests keeps.
  val keptRows = new java.util.concurrent.ConcurrentLinkedQueue[Row]()
}
