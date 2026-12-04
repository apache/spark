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
import java.sql.Timestamp

import org.apache.hadoop.fs.Path
import org.apache.logging.log4j.Level

import org.apache.spark.sql.{AnalysisException, DataFrame, Row}
import org.apache.spark.sql.execution.streaming.checkpointing.{OffsetMap, OffsetSeq, OffsetSeqLog}
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf

/**
 * A stateful operator after a stream-stream join whose state of an input has no cutoff. The join's
 * output watermark ignores that input, so the operator would drop the old rows the join emits.
 * The check reads only the optimized plan, so these tests use the default state format, and
 * cover what needs a running query: the optimized plan, the output mode and the checkpoint. The
 * shapes that the check traces are tested in `UnsupportedOperationsSuite`.
 */
class StreamingJoinOutputWatermarkSuite extends StreamTest {
  import testImplicits._

  private def withJoinConf(f: => Unit): Unit = withSQLConf(
    SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider].getName,
    SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false")(f)

  private def input(side: String): (MemoryStream[(Int, Long)], DataFrame) = {
    val stream = MemoryStream[(Int, Long)]
    (stream, stream.toDF().toDF(s"${side}Key", "seconds")
      .select(col(s"${side}Key"), timestamp_seconds($"seconds").as(s"${side}Time"))
      .withWatermark(s"${side}Time", "10 seconds"))
  }

  // A window count over the join of the two inputs.
  private def countJoined(condition: String, time: String, where: String = "true")
      : (MemoryStream[(Int, Long)], MemoryStream[(Int, Long)], DataFrame) = {
    val (leftInput, left) = input("left")
    val (rightInput, right) = input("right")
    val result = left.join(right, expr(condition)).where(where)
      .groupBy(window(col(time), "10 seconds")).count()
      .select($"window.start".cast("long"), $"count")
    (leftInput, rightInput, result)
  }

  private val keyOnly = "leftKey = rightKey"
  private val oneSidedRange = "leftKey = rightKey AND rightTime <= leftTime + INTERVAL 10 SECONDS"

  private def expectRejected(side: String): StreamAction = ExpectFailure[AnalysisException](
    e => assert(e.getMessage.contains(
      s"the state of the $side input of a stream-stream join has no cutoff")),
    typeIsSuperClass = true)

  // Only the right input has no cutoff. A window on the left time, which the output watermark
  // bounds, gives the batch answer; a window on the right time is rejected.
  test("a range join bounded on one side only before a window aggregation") {
    withJoinConf {
      val (leftInput, rightInput, accepted) = countJoined(oneSidedRange, "leftTime")
      testStream(accepted)(
        MultiAddData(leftInput, (1, 5L))(rightInput, (1, 8L)), CheckNewAnswer(),
        MultiAddData(leftInput, (2, 40L))(rightInput, (2, 40L)), CheckNewAnswer(),
        AddData(rightInput, (2, 41L)), CheckNewAnswer((0L, 1L)),
        MultiAddData(leftInput, (3, 100L))(rightInput, (3, 100L)), CheckNewAnswer(),
        AddData(rightInput, (3, 101L)), CheckNewAnswer((40L, 2L)))
      val (otherLeftInput, _, rejected) = countJoined(oneSidedRange, "rightTime")
      testStream(rejected)(AddData(otherLeftInput, (1, 5L)), expectRejected("right"))
    }
  }

  // The traced window column leads through the Expand of a sliding window, and through a second
  // window aggregation that groups by the window of the first, to the join's time columns. Each
  // shape runs with the batch answer on the left time, and is rejected on the right time.
  Seq[(String, (DataFrame, String) => DataFrame, Seq[Row], Seq[Row])](
    ("a sliding window", (joined, t) => joined
      .groupBy(window(col(t), "10 seconds", "5 seconds")).count()
      .select($"window.start".cast("long"), $"count"),
      Seq(Row(0L, 1L), Row(5L, 1L)), Seq(Row(35L, 2L), Row(40L, 2L))),
    ("two window aggregations", (joined, t) => joined
      .groupBy(window(col(t), "5 seconds").as("w")).count()
      .groupBy(window($"w", "10 seconds")).agg(sum("count").as("count"))
      .select($"window.start".cast("long"), $"count"),
      Seq(Row(0L, 1L)), Seq(Row(40L, 2L))),
    // A generated column keeps the watermark of the struct field it comes from.
    ("a generator", (joined, t) => joined.select(inline(array(struct(col(t)))))
      .groupBy(window(col(t), "10 seconds")).count()
      .select($"window.start".cast("long"), $"count"),
      Seq(Row(0L, 1L)), Seq(Row(40L, 2L)))
  ).foreach { case (shape, query, firstWindows, secondWindows) =>
    test(s"a range join bounded on one side only before $shape") {
      withJoinConf {
        val (leftInput, left) = input("left")
        val (rightInput, right) = input("right")
        testStream(query(left.join(right, expr(oneSidedRange)), "leftTime"))(
          MultiAddData(leftInput, (1, 5L))(rightInput, (1, 8L)), CheckNewAnswer(),
          MultiAddData(leftInput, (2, 40L))(rightInput, (2, 40L)), CheckNewAnswer(),
          AddData(rightInput, (2, 41L)), CheckNewAnswer(firstWindows: _*),
          MultiAddData(leftInput, (3, 100L))(rightInput, (3, 100L)), CheckNewAnswer(),
          AddData(rightInput, (3, 101L)), CheckNewAnswer(secondWindows: _*))
        val (otherLeftInput, otherLeft) = input("left")
        val (_, otherRight) = input("right")
        testStream(query(otherLeft.join(otherRight, expr(oneSidedRange)), "rightTime"))(
          AddData(otherLeftInput, (1, 5L)), expectRejected("right"))
      }
    }
  }

  // The window reads the event-time column that transformWithState names, which Spark checks
  // against the watermark, so the query runs and counts every joined row.
  test("a range join bounded on one side only before transformWithState with an event-time " +
      "column") {
    withJoinConf {
      val (leftInput, left) = input("left")
      val (rightInput, right) = input("right")
      val result = left.join(right, expr(oneSidedRange)).select($"leftKey", $"leftTime")
        .as[(Int, Timestamp)].groupByKey(_._1)
        .transformWithState(new EmitInputRowsProcessor, "_2", OutputMode.Append())
        .groupBy(window($"_2", "10 seconds")).count()
        .select($"window.start".cast("long"), $"count")
      testStream(result)(
        MultiAddData(leftInput, (1, 5L))(rightInput, (1, 8L)), CheckNewAnswer(),
        MultiAddData(leftInput, (2, 40L))(rightInput, (2, 40L)), CheckNewAnswer(),
        AddData(rightInput, (2, 41L)), CheckNewAnswer((0L, 1L)),
        MultiAddData(leftInput, (3, 100L))(rightInput, (3, 100L)), CheckNewAnswer(),
        AddData(rightInput, (3, 101L)), CheckNewAnswer((40L, 2L)))
    }
  }

  // A typed map computes its rows only from the joined rows of the same micro-batch, so its
  // time comes from the bounded left input here, and the union's first input gives it the
  // watermark the window reads. The same map over the right input is rejected.
  test("a stream unioned with a typed map over a range join bounded on one side only") {
    withJoinConf {
      def query(key: String, time: String)
          : (MemoryStream[(Int, Long)], MemoryStream[(Int, Long)], MemoryStream[(Int, Long)],
            DataFrame) = {
        val (leftInput, left) = input("left")
        val (rightInput, right) = input("right")
        val (otherInput, other) = input("other")
        val mapped = left.join(right, expr(oneSidedRange)).select(col(key), col(time))
          .as[(Int, Timestamp)].map(identity).toDF("otherKey", "otherTime")
        (leftInput, rightInput, otherInput, other.union(mapped)
          .groupBy(window($"otherTime", "10 seconds")).count()
          .select($"window.start".cast("long"), $"count"))
      }
      val (leftInput, rightInput, otherInput, accepted) = query("leftKey", "leftTime")
      def addAll(other: Long, left: Long, right: Long): StreamAction =
        StreamProgressLockedActions(Seq(AddData(otherInput, (7, other)),
          AddData(leftInput, (left.toInt, left)), AddData(rightInput, (left.toInt, right))))
      testStream(accepted)(
        addAll(6L, 5L, 8L), CheckNewAnswer(),
        addAll(40L, 40L, 40L), CheckNewAnswer(),
        AddData(rightInput, (40, 41L)), CheckNewAnswer((0L, 2L)),
        addAll(100L, 100L, 100L), CheckNewAnswer(),
        AddData(rightInput, (100, 101L)), CheckNewAnswer((40L, 3L)))
      val (otherLeftInput, _, _, rejected) = query("rightKey", "rightTime")
      testStream(rejected)(AddData(otherLeftInput, (1, 5L)), expectRejected("right"))
    }
  }

  // The left watermark is on a join key, so eviction removes right rows by their key rightTs,
  // which does not bound their event time rightTime.
  test("reject a join with a watermark in its keys before a window on another time") {
    withJoinConf {
      val (leftInput, left) = input("left")
      val (_, right) = input("right")
      val joined = left.join(
        right.withColumn("rightTs", $"rightTime" + expr("INTERVAL 1 SECOND")),
        expr("leftKey = rightKey AND leftTime = rightTs"))
      val result = joined.groupBy(window($"rightTime", "10 seconds")).count()
      testStream(result)(AddData(leftInput, (1, 5L)), ExpectFailure[AnalysisException](
        e => assert(e.getMessage.contains("Its state is evicted by its join key rightTs")),
        typeIsSuperClass = true))
    }
  }

  // An aggregation drops late rows in update mode too, so a joined row of a stored old left row
  // would be lost the same way as in append mode.
  test("reject a key-only join before a window aggregation in update mode") {
    withJoinConf {
      val (leftInput, _, result) = countJoined(keyOnly, "leftTime")
      testStream(result, OutputMode.Update())(AddData(leftInput, (1, 5L)), expectRejected("left"))
    }
  }

  // The optimizer moves the range into the join condition, which eviction uses.
  test("accept a time-interval join with its range in a filter above it") {
    withJoinConf {
      val (leftInput, rightInput, result) = countJoined(keyOnly, "leftTime",
        where = "rightTime BETWEEN leftTime AND leftTime + INTERVAL 10 SECONDS")
      testStream(result)(
        MultiAddData(leftInput, (1, 5L))(rightInput, (1, 8L)), CheckNewAnswer(),
        MultiAddData(leftInput, (2, 40L))(rightInput, (2, 40L)), CheckNewAnswer(),
        AddData(rightInput, (2, 41L)), CheckNewAnswer((0L, 1L)))
    }
  }

  test("reject a key-only join in a SQL CTE before a window aggregation") {
    withJoinConf {
      val (leftInput, left) = input("left")
      val (_, right) = input("right")
      withTempView("l", "r") {
        left.createOrReplaceTempView("l")
        right.createOrReplaceTempView("r")
        val result = spark.sql("WITH j AS (SELECT * FROM l JOIN r ON leftKey = rightKey) " +
          "SELECT count(*) FROM j GROUP BY window(leftTime, '10 seconds')")
        testStream(result)(AddData(leftInput, (1, 5L)), expectRejected("left"))
      }
    }
  }

  test("a range join bounded on one side only in a MATERIALIZED CTE before a window aggregation") {
    withJoinConf {
      withTempView("l", "r") {
        def query(time: String)
            : (MemoryStream[(Int, Long)], MemoryStream[(Int, Long)], DataFrame) = {
          val (leftInput, left) = input("left")
          val (rightInput, right) = input("right")
          left.createOrReplaceTempView("l")
          right.createOrReplaceTempView("r")
          (leftInput, rightInput, spark.sql(
            s"WITH j AS MATERIALIZED (SELECT * FROM l JOIN r ON $oneSidedRange) " +
            "SELECT CAST(w.start AS BIGINT), count(*) FROM " +
            s"(SELECT window($time, '10 seconds') AS w FROM j) GROUP BY w"))
        }
        val (leftInput, rightInput, accepted) = query("leftTime")
        testStream(accepted)(
          MultiAddData(leftInput, (1, 5L))(rightInput, (1, 8L)), CheckNewAnswer(),
          MultiAddData(leftInput, (2, 40L))(rightInput, (2, 40L)), CheckNewAnswer(),
          AddData(rightInput, (2, 41L)), CheckNewAnswer((0L, 1L)))
        val (otherLeftInput, _, rejected) = query("rightTime")
        testStream(rejected)(AddData(otherLeftInput, (1, 5L)), expectRejected("right"))
      }
    }
  }

  // Needs SPARK-61381, which lets eviction solve a range through unix_micros. A right row can only
  // join a left row with a smaller time, so an old right row such as (2, 3) never joins a new left
  // row, and the window on the right time gets every joined row.
  test("accept a range join bounded through unix_micros before a window on the bounded time") {
    withJoinConf {
      val (leftInput, rightInput, result) = countJoined(
        "leftKey = rightKey AND unix_micros(rightTime) > unix_micros(leftTime)", "rightTime")
      testStream(result)(
        MultiAddData(leftInput, (1, 5L), (2, 5L))(rightInput, (1, 8L), (2, 3L)), CheckNewAnswer(),
        MultiAddData(leftInput, (3, 30L))(rightInput, (3, 31L)), CheckNewAnswer(),
        AddData(rightInput, (9, 32L)), CheckNewAnswer((0L, 1L)),
        AddData(leftInput, (2, 40L)), CheckNewAnswer(),
        MultiAddData(leftInput, (4, 100L))(rightInput, (4, 101L)), CheckNewAnswer(),
        AddData(rightInput, (9, 102L)), CheckNewAnswer((30L, 1L)))
    }
  }

  // The join evicts the left input by expiry, so its state keeps rows of any leftTime.
  private def countJoinedByExpiry(joinType: String = "inner")
      : (MemoryStream[(Int, Long)], MemoryStream[(Int, Long)], DataFrame) = {
    val (leftInput, left) = input("left")
    val (rightInput, right) = input("right")
    val result = left.withColumn("expiry", expr("leftTime + INTERVAL 10 MINUTES"))
      .join(right, expr("leftKey = rightKey AND rightTime BETWEEN leftTime AND expiry"), joinType)
      .groupBy(window($"leftTime", "10 seconds")).count()
      .select($"window.start".cast("long"), $"count")
    (leftInput, rightInput, result)
  }

  test("reject a join evicted by another column before a window aggregation") {
    withJoinConf {
      val (leftInput, _, result) = countJoinedByExpiry()
      testStream(result)(AddData(leftInput, (1, 5L)), expectRejected("left"))
    }
  }

  // The left input is bounded only through a DATE column cast to TIMESTAMP, so the join keeps
  // evicting it by its event time.
  test("accept a join bounded through a cast column before a window aggregation") {
    withJoinConf {
      val (leftInput, left) = input("left")
      val (rightInput, right) = input("right")
      val result = left.withColumn("leftDate", expr("date_add(to_date(leftTime), 1)"))
        .join(right, expr("leftKey = rightKey AND " +
          "rightTime BETWEEN leftTime AND CAST(leftDate AS TIMESTAMP)"))
        .groupBy(window($"leftTime", "10 seconds")).count()
        .select($"window.start".cast("long"), $"count")
      testStream(result)(
        MultiAddData(leftInput, (1, 5L))(rightInput, (1, 8L)), CheckNewAnswer(),
        MultiAddData(leftInput, (2, 40L))(rightInput, (2, 40L)), CheckNewAnswer(),
        AddData(rightInput, (2, 41L)), CheckNewAnswer((0L, 1L)))
    }
  }

  // An earlier version evicted the left input by leftTime and emitted its outer row at the
  // watermark 390 s, which the aggregation counted. A restarted query keeps that eviction, because
  // an aggregation follows the join, so the check does not flag the left input.
  test("a join evicted by another column keeps the earlier eviction from an older checkpoint") {
    withJoinConf {
      withSQLConf(SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key -> "2") {
        withTempDir { checkpoint =>
          val (leftInput, rightInput, result) = countJoinedByExpiry("left_outer")
          val start = StartStream(checkpointLocation = checkpoint.getCanonicalPath)
          withSQLConf(SQLConf.UNSUPPORTED_OPERATION_CHECK_ENABLED.key -> "false") {
            testStream(result)(start,
              MultiAddData(leftInput, (1, 100L))(rightInput, (9, 100L)), CheckNewAnswer(),
              StopStream)
          }
          removeLegacyConf(checkpoint)
          removeLegacyConf(checkpoint, SQLConf.STREAMING_JOIN_LEGACY_EVICT_BY_EVENT_TIME.key)
          val logAppender = new LogAppender("join output watermark")
          withLogAppender(logAppender, level = Some(Level.WARN)) {
            testStream(result)(start,
              MultiAddData(leftInput, (8, 400L))(rightInput, (9, 400L)), CheckNewAnswer(),
              AddData(rightInput, (9, 400L)), CheckNewAnswer((100L, 1L)),
              AddData(rightInput, (1, 460L)), CheckNewAnswer())
          }
          assert(!logAppender.loggingEvents.exists(_.getMessage.getFormattedMessage.contains(
            "the state of the left input of a stream-stream join has no cutoff")))
        }
      }
    }
  }

  test("a join evicted by another column before a window aggregation runs in the legacy mode") {
    withJoinConf {
      withSQLConf(SQLConf.STATEFUL_OPERATOR_ALLOW_MULTIPLE.key -> "false") {
        val (leftInput, rightInput, result) = countJoinedByExpiry()
        testStream(result)(
          MultiAddData(leftInput, (1, 5L))(rightInput, (1, 8L)), CheckNewAnswer())
      }
    }
  }

  test("a key-only join before a window aggregation runs with unsupported operation checks off") {
    withJoinConf {
      withSQLConf(SQLConf.UNSUPPORTED_OPERATION_CHECK_ENABLED.key -> "false") {
        val (leftInput, rightInput, result) = countJoined(keyOnly, "leftTime")
        val logAppender = new LogAppender("join output watermark")
        withLogAppender(logAppender, level = Some(Level.WARN)) {
          testStream(result)(
            MultiAddData(leftInput, (1, 5L))(rightInput, (1, 5L)), CheckNewAnswer())
        }
        assert(!logAppender.loggingEvents.exists(_.getMessage.getFormattedMessage.contains(
          "the state of the left input of a stream-stream join has no cutoff")))
      }
    }
  }

  test("a key-only join before a window aggregation keeps running from an older checkpoint") {
    withJoinConf {
      withTempDir { checkpoint =>
        val (leftInput, rightInput, result) = countJoined(keyOnly, "leftTime")
        val start = StartStream(checkpointLocation = checkpoint.getCanonicalPath)
        // Writes a checkpoint of this version, which the check would otherwise reject.
        withSQLConf(SQLConf.UNSUPPORTED_OPERATION_CHECK_ENABLED.key -> "false") {
          testStream(result)(start,
            MultiAddData(leftInput, (1, 5L))(rightInput, (1, 5L)), CheckNewAnswer(), StopStream)
        }
        // The checkpoint of this version records false, so the query fails when it restarts.
        testStream(result)(start,
          MultiAddData(leftInput, (2, 40L))(rightInput, (2, 40L)), expectRejected("left"))
        removeLegacyConf(checkpoint)
        val logAppender = new LogAppender("join output watermark")
        withLogAppender(logAppender, level = Some(Level.WARN)) {
          testStream(result)(start,
            MultiAddData(leftInput, (3, 50L))(rightInput, (3, 50L)), ProcessAllAvailable())
        }
        // The check runs only on the first micro-batch of a run, here the replayed one.
        assert(logAppender.loggingEvents.count(_.getMessage.getFormattedMessage.contains(
          "the state of the left input of a stream-stream join has no cutoff")) == 1)
      }
    }
  }

  // Removes the conf from the latest offset log entry, as versions without it wrote it.
  private def removeLegacyConf(
      checkpoint: File,
      key: String = SQLConf.STREAMING_JOIN_LEGACY_ALLOW_LATE_ROW_DROP_AFTER_JOIN.key): Unit = {
    val offsetsPath = new File(checkpoint, "offsets").getCanonicalPath
    val log = new OffsetSeqLog(spark, offsetsPath)
    val (batchId, offsets) = log.getLatest().get
    val updated = offsets match {
      case o: OffsetSeq =>
        assert(o.metadataOpt.exists(_.conf.get(key).contains("false")))
        o.copy(metadataOpt = o.metadataOpt.map(m => m.copy(conf = m.conf - key)))
      case o: OffsetMap =>
        assert(o.metadata.conf.get(key).contains("false"))
        o.copy(metadata = o.metadata.copy(conf = o.metadata.conf - key))
    }
    val path = new Path(offsetsPath, batchId.toString)
    assert(path.getFileSystem(spark.sessionState.newHadoopConf()).delete(path, false))
    assert(log.add(batchId, updated))
  }
}

/** Emits each input row as it arrives. */
class EmitInputRowsProcessor
  extends StatefulProcessor[Int, (Int, Timestamp), (Int, Timestamp)] {
  override def init(outputMode: OutputMode, timeMode: TimeMode): Unit = {}

  override def handleInputRows(
      key: Int,
      rows: Iterator[(Int, Timestamp)],
      timerValues: TimerValues): Iterator[(Int, Timestamp)] = rows
}
