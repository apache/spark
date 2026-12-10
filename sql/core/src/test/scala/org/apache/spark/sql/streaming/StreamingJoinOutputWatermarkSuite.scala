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
    e => checkError(e.asInstanceOf[AnalysisException],
      condition = "STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF.NO_CUTOFF",
      sqlState = Some("0A000"), parameters = Map("side" -> side)),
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

  // The traced window column leads through the Expand of a sliding window to the join's time
  // columns. With two window aggregations, the later aggregation's path ends at the earlier one,
  // whose own check traces its window to the join's time columns. Each shape runs with the batch
  // answer on the left time, and is rejected on the right time.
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

  private def windowSum(df: DataFrame): DataFrame =
    df.groupBy(window($"t", "10 seconds")).agg(sum($"k").as("sum"))
      .select($"window.start".cast("long"), $"sum")

  // The later operator's time is computed from columns of both inputs: a field of a struct, or
  // an element of an array, that the query builds from both, or a session window whose gap reads
  // the other input. The check cannot tell which input's value such a time carries, so it counts
  // no input there, and each query runs with the batch answer on the bounded left input's time
  // with a column of the right input next to it. Built from the right input's columns only, the
  // same query counts the right input, and is rejected.
  Seq[(String, (DataFrame, String, String) => DataFrame, Seq[Row], Seq[Row])](
    ("a session window whose gap reads the other input", (joined, time, other) => joined
      .groupBy($"leftKey",
        session_window(col(time), when(col(other) === 1, "5 seconds").otherwise("10 seconds")))
      .count().select($"leftKey", $"session_window.start".cast("long"), $"count"),
      Seq(Row(1, 5L, 1L)), Seq(Row(2, 40L, 2L))),
    ("explode of a struct of both inputs", (joined, time, other) => joined
      .select(explode(array(struct(col(time), col(other)))).as("s"))
      .select(col(s"s.$time").as("t"), col(s"s.$other").as("k")).transform(windowSum),
      Seq(Row(0L, 1L)), Seq(Row(40L, 4L))),
    ("explode of an array that a projection builds", (joined, time, other) => joined
      .select(array(struct(col(time), col(other))).as("a")).select(explode($"a").as("s"))
      .select(col(s"s.$time").as("t"), col(s"s.$other").as("k")).transform(windowSum),
      Seq(Row(0L, 1L)), Seq(Row(40L, 4L))),
    ("posexplode of an array that a projection builds", (joined, time, other) => joined
      .select(array(struct(col(time), col(other))).as("a"))
      .select(posexplode($"a").as(Seq("p", "s")))
      .select(col(s"s.$time").as("t"), col(s"s.$other").as("k")).transform(windowSum),
      Seq(Row(0L, 1L)), Seq(Row(40L, 4L))),
    ("a struct of both inputs through a deduplication without an event time",
      (joined, time, other) => joined
        .select($"leftKey", struct(col(time), col(other)).as("payload"))
        .dropDuplicates("leftKey").select(col(s"payload.$time").as("t"))
        .groupBy(window($"t", "10 seconds")).count()
        .select($"window.start".cast("long"), $"count"),
      Seq(Row(0L, 1L)), Seq(Row(40L, 1L)))
  ).foreach { case (shape, query, firstAnswer, secondAnswer) =>
    test(s"a range join bounded on one side only before $shape") {
      withJoinConf {
        val (leftInput, left) = input("left")
        val (rightInput, right) = input("right")
        testStream(query(left.join(right, expr(oneSidedRange)), "leftTime", "rightKey"))(
          MultiAddData(leftInput, (1, 5L))(rightInput, (1, 8L)), CheckNewAnswer(),
          MultiAddData(leftInput, (2, 40L))(rightInput, (2, 40L)), CheckNewAnswer(),
          AddData(rightInput, (2, 41L)), CheckNewAnswer(firstAnswer: _*),
          MultiAddData(leftInput, (3, 100L))(rightInput, (3, 100L)), CheckNewAnswer(),
          AddData(rightInput, (3, 101L)), CheckNewAnswer(secondAnswer: _*))
        val (otherLeftInput, otherLeft) = input("left")
        val (_, otherRight) = input("right")
        testStream(query(otherLeft.join(otherRight, expr(oneSidedRange)), "rightTime", "rightKey"))(
          AddData(otherLeftInput, (1, 5L)), expectRejected("right"))
      }
    }
  }

  // A time computed from a value of both inputs counts no input, also when a generator keeps the
  // two computations apart and the later one reads the right time directly, so the query runs: the
  // time is never below the left time. Computed from the right input's columns only, it counts the
  // right input, and the query is rejected. The time is watermarked again above the join, as a
  // computed column has no watermark.
  test("a time computed through a generator from a value of both inputs") {
    withJoinConf {
      def query(inner: org.apache.spark.sql.Column)
          : (MemoryStream[(Int, Long)], MemoryStream[(Int, Long)], DataFrame) = {
        val (leftInput, left) = input("left")
        val (rightInput, right) = input("right")
        (leftInput, rightInput, left.join(right, expr(oneSidedRange))
          .select(explode(array(inner)).as("x"), $"rightTime")
          .select(greatest($"x", $"rightTime").as("t")).withWatermark("t", "10 seconds")
          .groupBy(window($"t", "10 seconds")).count())
      }
      val (leftInput, rightInput, accepted) = query(greatest($"leftTime", $"rightTime"))
      testStream(accepted)(
        MultiAddData(leftInput, (1, 5L))(rightInput, (1, 8L)), ProcessAllAvailable())
      val (otherLeftInput, _, rejected) = query($"rightTime" + expr("INTERVAL 1 SECOND"))
      testStream(rejected)(AddData(otherLeftInput, (1, 5L)), expectRejected("right"))
    }
  }

  // An unwatermarked copy of the right time still reaches the window through a union with a
  // watermarked stream, so the query is rejected.
  test("a stream unioned with an unwatermarked copy of the unbounded time") {
    withJoinConf {
      val (leftInput, left) = input("left")
      val (rightInput, right) = input("right")
      val (_, other) = input("other")
      val copied = left.join(right, expr(oneSidedRange))
        .select($"leftKey", timestamp_seconds(unix_seconds($"rightTime")).as("copy"))
      val result = other.union(copied).groupBy(window($"otherTime", "10 seconds")).count()
      testStream(result)(
        MultiAddData(leftInput, (1, 5L))(rightInput, (1, 8L)), expectRejected("right"))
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

  // The check cannot see which input a typed map's output time comes from, so the map counts no
  // input of the join, and the query runs as before. Here the map reads the bounded left input,
  // and the union's first input gives the window its watermark, so the window gets every joined
  // row. The same map over the right input also runs, as before this check.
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
      val (otherLeftInput, _, _, unchecked) = query("rightKey", "rightTime")
      testStream(unchecked)(AddData(otherLeftInput, (1, 5L)), CheckNewAnswer())
    }
  }

  // transformWithState without a time mode is a stateful operator that the check does not follow,
  // so the path through it counts no input of the join, and the query runs as before: here it
  // reads only the bounded left input, and the window gets every joined row.
  test("a stream unioned with transformWithState over a range join bounded on one side only") {
    withJoinConf {
      val (leftInput, left) = input("left")
      val (rightInput, right) = input("right")
      val (otherInput, other) = input("other")
      val emitted = left.join(right, expr(oneSidedRange)).select($"leftKey", $"leftTime")
        .as[(Int, Timestamp)].groupByKey(_._1)
        .transformWithState(new EmitInputRowsProcessor, TimeMode.None(), OutputMode.Append())
        .toDF("otherKey", "otherTime")
      val result = other.union(emitted).groupBy(window($"otherTime", "10 seconds")).count()
        .select($"window.start".cast("long"), $"count")
      def addAll(other: Long, left: Long, right: Long): StreamAction =
        StreamProgressLockedActions(Seq(AddData(otherInput, (7, other)),
          AddData(leftInput, (left.toInt, left)), AddData(rightInput, (left.toInt, right))))
      testStream(result)(
        addAll(6L, 5L, 8L), CheckNewAnswer(),
        addAll(40L, 40L, 40L), CheckNewAnswer(),
        AddData(rightInput, (40, 41L)), CheckNewAnswer((0L, 2L)),
        addAll(100L, 100L, 100L), CheckNewAnswer(),
        AddData(rightInput, (100, 101L)), CheckNewAnswer((40L, 3L)))
    }
  }

  // The range of zero width that the key warning suggests matches the same rows as the equality,
  // but the join evicts by the range, so its output watermark covers the shift. A right row at 19
  // seconds is stored, the watermark reaches 20 seconds, and an on-time left row at 21 seconds
  // matches it: the window [10, 20) gets that row, as in the batch answer. The query logs no key
  // warning, and the watermark direction check accepts it too, as no equality key is watermarked.
  // For a key that adds a timestampadd quantity, the warning gives the bound as an interval, the
  // second one here, as state eviction derives no cutoff from timestampadd.
  Seq("rightTime + INTERVAL 2 SECONDS", "rightTime + INTERVAL '02' SECOND").foreach { shifted =>
    test(s"the range of zero width that the key warning suggests, on $shifted, runs with the " +
        "batch answer") {
      withJoinConf {
        val (leftInput, left) = input("left")
        val (rightInput, right) = input("right")
        val result = left.join(right,
            expr(s"leftKey = rightKey AND leftTime BETWEEN $shifted AND $shifted"))
          .groupBy(window($"rightTime", "10 seconds")).count()
          .select($"window.start".cast("long"), $"count")
        val logAppender = new LogAppender("join output watermark")
        withLogAppender(logAppender, level = Some(Level.WARN)) {
          testStream(result)(
            MultiAddData(leftInput, (2, 19L))(rightInput, (1, 19L)), ProcessAllAvailable(),
            MultiAddData(leftInput, (3, 30L))(rightInput, (4, 30L)), ProcessAllAvailable(),
            MultiAddData(leftInput, (8, 25L))(rightInput, (9, 25L)), ProcessAllAvailable(),
            AddData(leftInput, (1, 21L)), ProcessAllAvailable(),
            MultiAddData(leftInput, (5, 60L))(rightInput, (6, 60L)), ProcessAllAvailable(),
            AddData(leftInput, (7, 61L)), CheckAnswer((10L, 1L)))
        }
        assert(!logAppender.loggingEvents.exists(
          _.getMessage.getFormattedMessage.contains("is evicted by its join key")))
      }
    }
  }

  // inline generates leftTime only from the left time, so the window gets every joined row,
  // although the other field of the struct reads the right input, which has no cutoff.
  test("a range join bounded on one side only before inline over a struct of both inputs") {
    withJoinConf {
      val (leftInput, left) = input("left")
      val (rightInput, right) = input("right")
      val result = left.join(right, expr(oneSidedRange))
        .select(inline(array(struct($"leftTime", $"rightKey"))))
        .groupBy(window($"leftTime", "10 seconds")).agg(sum($"rightKey").as("keys"))
        .select($"window.start".cast("long"), $"keys")
      testStream(result)(
        MultiAddData(leftInput, (1, 5L))(rightInput, (1, 8L)), CheckNewAnswer(),
        MultiAddData(leftInput, (2, 40L))(rightInput, (2, 40L)), CheckNewAnswer(),
        AddData(rightInput, (2, 41L)), CheckNewAnswer((0L, 1L)),
        MultiAddData(leftInput, (3, 100L))(rightInput, (3, 100L)), CheckNewAnswer(),
        AddData(rightInput, (3, 101L)), CheckNewAnswer((40L, 4L)))
    }
  }

  // The left watermark is on a join key, so eviction removes right rows by their key. The query
  // runs whatever the key. It logs a warning, once, only for a key that is rightTime plus a
  // positive constant, as the optimizer leaves the condition, with the range of zero width to
  // write instead. It logs none for rightTime itself, a key that the right input computes, or
  // another column, which the check does not decide.
  Seq(
    ("rightTime plus an interval", "rightTime + INTERVAL 1 SECOND",
      Some("join on leftTime BETWEEN rightTime + INTERVAL '01' SECOND AND rightTime + " +
        "INTERVAL '01' SECOND instead of leftTime = rightTime + INTERVAL '01' SECOND. This " +
        "changes the join's keys, so start the changed query from a new checkpoint location.")),
    ("rightTime plus a timestampadd quantity", "timestampadd(SECOND, 1, rightTime)",
      Some("join on leftTime BETWEEN rightTime + INTERVAL '01' SECOND AND rightTime + " +
        "INTERVAL '01' SECOND instead of leftTime = timestampadd(SECOND, 1L, rightTime). This " +
        "changes the join's keys, so start the changed query from a new checkpoint location.")),
    ("rightTime", "rightTime", None),
    ("a key the right input computes", "rightTs", None),
    ("another column", "rightOther", None)
  ).foreach { case (name, key, rewrite) =>
    test(s"a join with a watermark in its keys on $name before a window runs" +
        rewrite.map(_ => " and logs a warning").getOrElse(" without a warning")) {
      withJoinConf {
        val (leftInput, left) = input("left")
        val (rightInput, right) = input("right")
        val joined = left.join(
          right.withColumn("rightTs", $"rightTime" + expr("INTERVAL 1 SECOND"))
            .withColumn("rightOther", timestamp_seconds($"rightKey")),
          expr(s"leftKey = rightKey AND leftTime = $key"))
        val result = joined.groupBy(window($"rightTime", "10 seconds")).count()
        val logAppender = new LogAppender("join output watermark")
        withLogAppender(logAppender, level = Some(Level.WARN)) {
          testStream(result)(
            MultiAddData(leftInput, (1, 5L))(rightInput, (1, 5L)), CheckNewAnswer(),
            MultiAddData(leftInput, (2, 40L))(rightInput, (2, 40L)), CheckNewAnswer())
        }
        val warnings = logAppender.loggingEvents.map(_.getMessage.getFormattedMessage)
          .filter(_.contains("of a stream-stream join is evicted by its join key"))
        rewrite match {
          case Some(fix) =>
            assert(warnings.size == 1 && warnings.head.contains(
              "The state of the right input of a stream-stream join is evicted by its join key") &&
              warnings.head.contains("That key is above the event time rightTime") &&
              warnings.head.contains(fix), warnings)
          case None => assert(warnings.isEmpty, warnings)
        }
      }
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

  // Needs SPARK-62662, which lets eviction solve a range through unix_micros. A right row can only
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
        // The check runs only on the first micro-batch of a run, here the replayed one, and says
        // how to fix the query.
        assert(logAppender.loggingEvents.count(_.getMessage.getFormattedMessage.contains(
          "the state of the left input of a stream-stream join has no cutoff")) == 1)
        assert(logAppender.loggingEvents.exists(_.getMessage.getFormattedMessage.contains(
          "change the query as described and start it from a new checkpoint location.")))
      }
    }
  }

  // Removes the conf from the latest offset log entry, as versions without it wrote it.
  private def removeLegacyConf(checkpoint: File): Unit = {
    val key = SQLConf.STREAMING_JOIN_LEGACY_ALLOW_LATE_ROW_DROP_AFTER_JOIN.key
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
