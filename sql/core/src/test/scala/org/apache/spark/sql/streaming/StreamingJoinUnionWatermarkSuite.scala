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
 * A stream-stream left semi join over a streaming union whose inputs have their watermarks on
 * different columns. The union's columns carry the first input's watermark only, so one join over
 * the union evicts every input by the first input's watermarked column. A new query keeps one left
 * semi join per union input, as earlier versions planned it, when one join over the union would
 * evict an input by a column that the condition does not bound and one join per input evicts no
 * input worse.
 */
class StreamingJoinUnionWatermarkSuite extends StreamTest {
  import testImplicits._

  private val canPushKey = SQLConf.CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_UNION.key

  // (input, k, t1, t2) in seconds; input 0 is a, 1 is b, 2 is the right side.
  private def side(events: MemoryStream[(Int, Int, Long, Long)], i: Int): DataFrame =
    events.toDF().filter($"_1" === i)
      .select($"_2".as("k"), timestamp_seconds($"_3").as("t1"), timestamp_seconds($"_4").as("t2"))

  private def withWatermarkOn(df: DataFrame, column: Option[String]): DataFrame =
    column.fold(df)(df.withWatermark(_, "0 seconds"))

  // a, with its watermark on `aWatermark`, UNION b, with its watermark on `bWatermark`, joined
  // with the right side on `k = rk AND rt < bound`.
  private def query(
      events: MemoryStream[(Int, Int, Long, Long)],
      joinType: String,
      aWatermark: Option[String] = Some("t1"),
      bWatermark: Option[String] = Some("t2"),
      bound: String = "t2"): DataFrame = {
    val a = withWatermarkOn(side(events, 0), aWatermark)
    val b = withWatermarkOn(side(events, 1), bWatermark)
    val right =
      side(events, 2).select($"k".as("rk"), $"t1".as("rt")).withWatermark("rt", "0 seconds")
    a.union(b).join(right, expr(s"k = rk AND rt < $bound"), joinType)
      .select($"k", $"t1".cast("long"), $"t2".cast("long"))
  }

  private def joins(n: Int): StreamAction = AssertOnQuery { q =>
    val found = q.lastExecution.executedPlan.collect {
      case j: StreamingSymmetricHashJoinExec => j
    }.size
    assert(found == n, s"$found stream-stream joins")
    true
  }

  private def recordsCanPush(checkpoint: File, value: Boolean): StreamAction = AssertOnQuery { _ =>
    val entries = new File(checkpoint, "offsets").listFiles().filterNot(_.getName.startsWith("."))
    assert(entries.nonEmpty)
    entries.foreach { file =>
      assert(Files.readString(file.toPath).contains(s""""$canPushKey":"$value""""), file)
    }
    true
  }

  private def withNoDataBatchesOff(body: => Unit): Unit =
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false")(body)

  test("a left semi join over a union whose inputs have their watermarks on different columns " +
      "keeps the later input's matches") {
    withNoDataBatchesOff {
      val events = MemoryStream[(Int, Int, Long, Long)]
      testStream(query(events, "left_semi"))(
        // b's row (1, t1 = 150, t2 = 400) waits for a right row with rt < 400.
        AddData(events, (0, 8, 200L, 200L), (1, 1, 150L, 400L), (2, 9, 200L, 0L)),
        CheckNewAnswer(),
        // The watermark is now 200: one join over the union would evict b's row by t1 here.
        AddData(events, (0, 6, 210L, 210L), (1, 2, 210L, 500L), (2, 10, 210L, 0L)),
        CheckNewAnswer(),
        // The watermark is now 210. The right row (1, rt = 350) matches b's row, as 350 < 400.
        AddData(events, (2, 1, 350L, 0L)),
        CheckNewAnswer((1, 150L, 400L)),
        joins(2))
    }
  }

  test("a new query records the pushdown in its offset log, and keeps it at a restart") {
    withNoDataBatchesOff {
      withTempDir { checkpoint =>
        val events = MemoryStream[(Int, Int, Long, Long)]
        testStream(query(events, "left_semi"))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(events, (0, 8, 200L, 200L), (1, 1, 150L, 400L), (2, 9, 200L, 0L)),
          CheckNewAnswer(),
          recordsCanPush(checkpoint, value = true),
          StopStream,
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          // The watermark is 200, at which one join over the union would evict b's row by t1.
          AddData(events, (0, 6, 210L, 210L), (1, 2, 210L, 500L), (2, 10, 210L, 0L)),
          CheckNewAnswer(),
          AddData(events, (2, 1, 350L, 0L)),
          CheckNewAnswer((1, 150L, 400L)),
          joins(2),
          recordsCanPush(checkpoint, value = true))
      }
    }
  }

  test("a query that sets the pushdown off keeps one join") {
    withNoDataBatchesOff {
      withSQLConf(canPushKey -> "false") {
        withTempDir { checkpoint =>
          val events = MemoryStream[(Int, Int, Long, Long)]
          testStream(query(events, "left_semi"))(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(events, (0, 8, 200L, 200L), (1, 1, 150L, 400L), (2, 9, 200L, 0L)),
            CheckNewAnswer(),
            joins(1),
            recordsCanPush(checkpoint, value = false))
        }
      }
    }
  }

  // A checkpoint that recorded one join keeps it: the change only applies to a new query.
  test("a restart of a checkpoint that recorded one join keeps one join") {
    withNoDataBatchesOff {
      withTempDir { checkpoint =>
        val events = MemoryStream[(Int, Int, Long, Long)]
        withSQLConf(canPushKey -> "false") {
          testStream(query(events, "left_semi"))(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(events, (0, 8, 200L, 200L), (2, 9, 200L, 0L)),
            CheckNewAnswer(),
            StopStream)
        }
        testStream(query(events, "left_semi"))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(events, (0, 3, 300L, 300L), (2, 3, 250L, 0L)),
          CheckNewAnswer((3, 300L, 300L)),
          joins(1),
          recordsCanPush(checkpoint, value = false))
      }
    }
  }

  // An inner or left outer join over a union is only pushed down with
  // spark.sql.optimizer.pushDownJoinThroughUnion.enabled, so the change leaves it alone.
  Seq("inner", "left_outer").foreach { joinType =>
    test(s"$joinType join over such a union keeps one join") {
      withNoDataBatchesOff {
        withTempDir { checkpoint =>
          val events = MemoryStream[(Int, Int, Long, Long)]
          testStream(query(events, joinType))(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(events, (0, 8, 200L, 200L), (2, 9, 200L, 0L)),
            CheckNewAnswer(),
            joins(1),
            recordsCanPush(checkpoint, value = false))
        }
      }
    }
  }

  test("a left semi join over a union whose inputs have their watermarks on the same column " +
      "keeps one join") {
    withNoDataBatchesOff {
      withTempDir { checkpoint =>
        val events = MemoryStream[(Int, Int, Long, Long)]
        def side(i: Int): DataFrame = events.toDF().filter($"_1" === i)
          .select($"_2".as("k"), timestamp_seconds($"_3").as("t1"),
            timestamp_seconds($"_4").as("t2"))
        val left = side(0).withWatermark("t1", "0 seconds")
          .union(side(1).withWatermark("t1", "0 seconds"))
        val right = side(2).select($"k".as("rk"), $"t1".as("rt"))
          .withWatermark("rt", "0 seconds")
        val joined = left.join(right, expr("k = rk AND rt < t1"), "left_semi")
          .select($"k", $"t1".cast("long"))
        testStream(joined)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(events, (0, 8, 200L, 200L), (2, 9, 200L, 0L)),
          CheckNewAnswer(),
          joins(1),
          recordsCanPush(checkpoint, value = false))
      }
    }
  }

  // The pushdown of an inner or left outer join, and the pruning of empty union inputs, can change
  // the number of joins between micro-batches, so the change does not apply with either on.
  Seq(SQLConf.PUSH_DOWN_JOIN_THROUGH_UNION_ENABLED.key,
      SQLConf.PROPAGATE_EMPTY_RELATION_CAN_PRUNE_STREAMING_UNION_CHILDREN.key).foreach { key =>
    test(s"a left semi join over such a union keeps one join with $key on") {
      withNoDataBatchesOff {
        withSQLConf(key -> "true") {
          withTempDir { checkpoint =>
            val events = MemoryStream[(Int, Int, Long, Long)]
            testStream(query(events, "left_semi"))(
              StartStream(checkpointLocation = checkpoint.getCanonicalPath),
              AddData(events, (0, 8, 200L, 200L), (1, 7, 200L, 400L), (2, 9, 200L, 0L)),
              CheckNewAnswer(),
              joins(1),
              recordsCanPush(checkpoint, value = false))
          }
        }
      }
    }
  }

  // Registers a, b and the right side of the events as temp views, with their watermarks, and
  // a view `c` whose watermark is on t1 like a's.
  private def withInputViews(events: MemoryStream[(Int, Int, Long, Long)])(body: => Unit): Unit = {
    def side(i: Int): DataFrame = events.toDF().filter($"_1" === i)
      .select($"_2".as("k"), timestamp_seconds($"_3").as("t1"), timestamp_seconds($"_4").as("t2"))
    side(0).withWatermark("t1", "0 seconds").createOrReplaceTempView("a")
    side(1).withWatermark("t2", "0 seconds").createOrReplaceTempView("b")
    side(3).withWatermark("t1", "0 seconds").createOrReplaceTempView("c")
    side(2).select($"k".as("rk"), $"t1".as("rt")).withWatermark("rt", "0 seconds")
      .createOrReplaceTempView("r")
    try body finally {
      Seq("a", "b", "c", "r", "u").foreach(spark.catalog.dropTempView)
    }
  }

  // Input 3, the view c, moves its watermark with a's, so that the watermark passes b's t1.
  private def keepsLaterInputsMatch(
      joined: DataFrame,
      events: MemoryStream[(Int, Int, Long, Long)],
      unionInputs: Int = 2): Unit = testStream(joined)(
    AddData(events, (0, 8, 200L, 200L), (1, 1, 150L, 400L), (2, 9, 200L, 0L), (3, 5, 200L, 200L)),
    CheckNewAnswer(),
    AddData(events, (0, 6, 210L, 210L), (1, 2, 210L, 500L), (2, 10, 210L, 0L), (3, 4, 210L, 210L)),
    CheckNewAnswer(),
    AddData(events, (2, 1, 350L, 0L)),
    CheckNewAnswer((1, 150L, 400L)),
    joins(unionInputs))

  // The analyzed plan refers to the union through CTERelationRef, with the union under WithCTE.
  test("a left semi join over such a union in a WITH clause keeps the later input's matches") {
    withNoDataBatchesOff {
      val events = MemoryStream[(Int, Int, Long, Long)]
      withInputViews(events) {
        val joined = spark.sql(
          """WITH u AS (SELECT k, t1, t2 FROM a UNION ALL SELECT k, t1, t2 FROM b)
            |SELECT k, CAST(t1 AS LONG), CAST(t2 AS LONG)
            |FROM u LEFT SEMI JOIN r ON k = rk AND rt < t2""".stripMargin)
        keepsLaterInputsMatch(joined, events)
      }
    }
  }

  test("a left semi join over such a union behind a temp view keeps the later input's matches") {
    withNoDataBatchesOff {
      val events = MemoryStream[(Int, Int, Long, Long)]
      withInputViews(events) {
        spark.sql("SELECT k, t1, t2 FROM a UNION ALL SELECT k, t1, t2 FROM b")
          .createOrReplaceTempView("u")
        val joined = spark.sql(
          """SELECT k, CAST(t1 AS LONG), CAST(t2 AS LONG)
            |FROM u LEFT SEMI JOIN r ON k = rk AND rt < t2""".stripMargin)
        keepsLaterInputsMatch(joined, events)
      }
    }
  }

  // Only the third input has its watermark on t2; the first two have theirs on t1.
  test("a left semi join over a three-way union keeps the third input's matches") {
    withNoDataBatchesOff {
      val events = MemoryStream[(Int, Int, Long, Long)]
      withInputViews(events) {
        val joined = spark.sql(
          """SELECT k, CAST(t1 AS LONG), CAST(t2 AS LONG)
            |FROM (SELECT k, t1, t2 FROM a UNION ALL SELECT k, t1, t2 FROM c
            |      UNION ALL SELECT k, t1, t2 FROM b)
            |LEFT SEMI JOIN r ON k = rk AND rt < t2""".stripMargin)
        keepsLaterInputsMatch(joined, events, unionInputs = 3)
      }
    }
  }

  // Dataset.union flattens the unions into one with three inputs.
  test("a left semi join over a three-input union keeps the third input's matches") {
    withNoDataBatchesOff {
      val events = MemoryStream[(Int, Int, Long, Long)]
      val a = side(events, 0).withWatermark("t1", "0 seconds")
      val b = side(events, 1).withWatermark("t2", "0 seconds")
      val c = side(events, 3).withWatermark("t1", "0 seconds")
      val right =
        side(events, 2).select($"k".as("rk"), $"t1".as("rt")).withWatermark("rt", "0 seconds")
      val joined = a.union(c).union(b).join(right, expr("k = rk AND rt < t2"), "left_semi")
        .select($"k", $"t1".cast("long"), $"t2".cast("long"))
      keepsLaterInputsMatch(joined, events, unionInputs = 3)
    }
  }

  // b has no watermark, so one join per input does not evict b's rows, while one join over the
  // union evicts them by a's t1.
  test("a left semi join over a union whose later input has no watermark keeps its matches") {
    withNoDataBatchesOff {
      val events = MemoryStream[(Int, Int, Long, Long)]
      testStream(query(events, "left_semi", bWatermark = None))(
        AddData(events, (0, 8, 200L, 200L), (1, 1, 150L, 400L), (2, 9, 200L, 0L)),
        CheckNewAnswer(),
        AddData(events, (0, 6, 210L, 210L), (1, 2, 210L, 500L), (2, 10, 210L, 0L)),
        CheckNewAnswer(),
        AddData(events, (2, 1, 350L, 0L)),
        CheckNewAnswer((1, 150L, 400L)),
        joins(2))
    }
  }

  // In each of these unions, one join over the union evicts every input correctly, or no worse
  // than one join per input would: one join per input would evict b's row by t1 or t2 below the
  // watermark 210 although it matches, so the query keeps one join, as Spark 4.4 plans it.
  //  - swapped: a's watermark is on t2, which the condition bounds, and b's on t1;
  //  - no watermark on a: one join over the union does not evict, and one join per input would
  //    evict b by t1;
  //  - a condition on t1: one join over the union evicts by a's t1, which the condition bounds,
  //    and one join per input would evict b by t2.
  Seq(
    ("a on t2 and b on t1", Some("t2"), Some("t1"), "t2", (1, 150L, 400L)),
    ("no watermark on a and b on t1", None, Some("t1"), "t2", (1, 150L, 400L)),
    ("a on t1, b on t2 and a condition on t1", Some("t1"), Some("t2"), "t1", (1, 400L, 150L))
  ).foreach { case (shape, aWatermark, bWatermark, bound, bRow) =>
    test(s"a left semi join over a union with $shape keeps one join and its matches") {
      withNoDataBatchesOff {
        withTempDir { checkpoint =>
          val events = MemoryStream[(Int, Int, Long, Long)]
          testStream(query(events, "left_semi", aWatermark, bWatermark, bound))(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(events, (0, 8, 200L, 200L), (1, bRow._1, bRow._2, bRow._3), (2, 9, 200L, 0L)),
            CheckNewAnswer(),
            AddData(events, (0, 6, 210L, 210L), (1, 2, 210L, 500L), (2, 10, 210L, 0L)),
            CheckNewAnswer(),
            AddData(events, (2, 1, 350L, 0L)),
            CheckNewAnswer(bRow),
            joins(1),
            recordsCanPush(checkpoint, value = false))
        }
      }
    }
  }

  // c's watermark is on t3, which the condition does not bound: one join per input would evict
  // c by t3, not by a's t1 as one join over the union does, so the query keeps one join.
  test("a left semi join over a union whose third input has its watermark on a third column " +
      "keeps one join") {
    withNoDataBatchesOff {
      withTempDir { checkpoint =>
        val events = MemoryStream[(Int, Int, Long, Long)]
        def withT3(i: Int): DataFrame = side(events, i).withColumn("t3", $"t1")
        val a = withT3(0).withWatermark("t1", "0 seconds")
        val b = withT3(1).withWatermark("t2", "0 seconds")
        val c = withT3(3).withWatermark("t3", "0 seconds")
        val right =
          side(events, 2).select($"k".as("rk"), $"t1".as("rt")).withWatermark("rt", "0 seconds")
        val joined = a.union(b).union(c).join(right, expr("k = rk AND rt < t2"), "left_semi")
          .select($"k", $"t1".cast("long"))
        testStream(joined)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(events, (0, 8, 200L, 200L), (2, 9, 200L, 0L)),
          CheckNewAnswer(),
          joins(1),
          recordsCanPush(checkpoint, value = false))
      }
    }
  }

  // The conf applies to every left semi join over a streaming union in the query. One join over
  // c and d evicts both by c's watermarked column, which the second condition bounds, so the
  // query keeps one join for each union when one join per input would evict d worse:
  //  - by t1, which the second condition does not bound;
  //  - not at all, as d has no watermark, which would keep d's rows in state without limit.
  Seq(
    ("by another column", Some("t1"), "t2", "t2"),
    ("not at all", None, "t1", "t1")
  ).foreach { case (dEviction, dWatermark, cWatermark, bound) =>
    test("a query keeps one join over each union when one join per input would evict an input " +
        s"of another left semi join $dEviction") {
      withNoDataBatchesOff {
        withTempDir { checkpoint =>
          val events = MemoryStream[(Int, Int, Long, Long)]
          val right =
            side(events, 2).select($"k".as("rk"), $"t1".as("rt")).withWatermark("rt", "0 seconds")
          val first = side(events, 0).withWatermark("t1", "0 seconds")
            .union(side(events, 1).withWatermark("t2", "0 seconds"))
            .join(right, expr("k = rk AND rt < t2"), "left_semi")
          val second = side(events, 3).withWatermark(cWatermark, "0 seconds")
            .union(withWatermarkOn(side(events, 4), dWatermark))
            .join(right, expr(s"k = rk AND rt < $bound"), "left_semi")
          val joined = first.union(second).select($"k", $"t1".cast("long"))
          testStream(joined)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(events, (0, 8, 200L, 200L), (2, 9, 200L, 0L)),
            CheckNewAnswer(),
            joins(2),
            recordsCanPush(checkpoint, value = false))
        }
      }
    }
  }

  // Each input computes expiry = t2 + 100 seconds after its watermark. A join over an input reads
  // that projection's output, so one join per input would evict b by its watermarked t2 at the
  // cutoff solved for expiry, losing b's row (t1 = 300, t2 = 150) at the watermark 150. One join
  // over the union evicts b by a's t1 and keeps it, so the query keeps one join.
  test("a left semi join over a union whose inputs compute the bounded column keeps one join " +
      "and its matches") {
    withNoDataBatchesOff {
      withTempDir { checkpoint =>
        val events = MemoryStream[(Int, Int, Long, Long)]
        def withExpiry(df: DataFrame): DataFrame =
          df.withColumn("expiry", $"t2" + expr("INTERVAL 100 SECONDS"))
        val a = withExpiry(side(events, 0).withWatermark("t1", "0 seconds"))
        val b = withExpiry(side(events, 1).withWatermark("t2", "0 seconds"))
        val right =
          side(events, 2).select($"k".as("rk"), $"t1".as("rt")).withWatermark("rt", "0 seconds")
        val joined = a.union(b).join(right, expr("k = rk AND rt < expiry"), "left_semi")
          .select($"k", $"t1".cast("long"), $"t2".cast("long"))
        testStream(joined)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(events, (0, 8, 200L, 200L), (1, 1, 300L, 150L), (2, 9, 200L, 0L)),
          CheckNewAnswer(),
          AddData(events, (0, 6, 210L, 210L), (1, 2, 210L, 500L), (2, 10, 210L, 0L)),
          CheckNewAnswer(),
          // The watermark is 210 here, and was 150 in the micro-batch before.
          AddData(events, (2, 1, 220L, 0L)),
          CheckNewAnswer((1, 300L, 150L)),
          joins(1),
          recordsCanPush(checkpoint, value = false))
      }
    }
  }

  // The reproducer's events, with the watermark passing b's t1 before the right row arrives, for
  // a query whose output is (k, t1, t2) or (k, t1).
  private def keepsReproducersMatch(
      joined: DataFrame,
      events: MemoryStream[(Int, Int, Long, Long)],
      checkpoint: File,
      joinCount: Int,
      matchRow: Product,
      extraInputs: Seq[Int] = Nil): Unit = {
    def fed(rows: (Int, Int, Long, Long)*)(time: Long): Seq[(Int, Int, Long, Long)] =
      rows ++ extraInputs.map(i => (i, 5, time, time))
    testStream(joined)(
      StartStream(checkpointLocation = checkpoint.getCanonicalPath),
      AddData(events, fed((0, 8, 200L, 200L), (1, 1, 150L, 400L), (2, 9, 200L, 0L))(200L): _*),
      CheckNewAnswer(),
      AddData(events, fed((0, 6, 210L, 210L), (1, 2, 210L, 500L), (2, 10, 210L, 0L))(210L): _*),
      CheckNewAnswer(),
      AddData(events, (2, 1, 350L, 0L)),
      CheckNewAnswer(Row.fromTuple(matchRow)),
      joins(joinCount),
      recordsCanPush(checkpoint, value = joinCount > 1))
  }

  private def rightSide(events: MemoryStream[(Int, Int, Long, Long)]): DataFrame =
    side(events, 2).select($"k".as("rk"), $"t1".as("rt")).withWatermark("rt", "0 seconds")

  // The join is pushed through a filter and a projection that renames columns to the union.
  Seq(
    ("a filter", (u: DataFrame) => u.where($"k" > 0), "t2", "t2"),
    ("a renaming projection", (u: DataFrame) => u.withColumnRenamed("t2", "bound"), "bound",
      "bound")
  ).foreach { case (between, above, bound, t2) =>
    test(s"a left semi join over such a union behind $between keeps the later input's matches") {
      withNoDataBatchesOff {
        withTempDir { checkpoint =>
          val events = MemoryStream[(Int, Int, Long, Long)]
          val union = side(events, 0).withWatermark("t1", "0 seconds")
            .union(side(events, 1).withWatermark("t2", "0 seconds"))
          val joined = above(union)
            .join(rightSide(events), expr(s"k = rk AND rt < $bound"), "left_semi")
            .select($"k", $"t1".cast("long"), col(t2).cast("long"))
          keepsReproducersMatch(joined, events, checkpoint, 2, (1, 150L, 400L))
        }
      }
    }
  }

  // A join over an input reads the projection that computes x, whose output keeps the input's
  // watermarked column, so one join per input still evicts b by t2.
  test("a left semi join over a union whose inputs compute a column from the key keeps the " +
      "later input's matches") {
    withNoDataBatchesOff {
      withTempDir { checkpoint =>
        val events = MemoryStream[(Int, Int, Long, Long)]
        val joined = side(events, 0).withWatermark("t1", "0 seconds").withColumn("x", $"k" * 2)
          .union(side(events, 1).withWatermark("t2", "0 seconds").withColumn("x", $"k" * 2))
          .join(rightSide(events), expr("k = rk AND rt < t2"), "left_semi")
          .select($"k", $"t1".cast("long"), $"t2".cast("long"))
        keepsReproducersMatch(joined, events, checkpoint, 2, (1, 150L, 400L))
      }
    }
  }

  // The decision does not follow a projection that computes a column above the union, which the
  // optimizer can copy onto each input, so the query keeps one join over the union.
  test("a left semi join over a union below a projection that computes a column keeps one join") {
    withNoDataBatchesOff {
      withTempDir { checkpoint =>
        val events = MemoryStream[(Int, Int, Long, Long)]
        val joined = side(events, 0).withWatermark("t1", "0 seconds")
          .union(side(events, 1).withWatermark("t2", "0 seconds"))
          .withColumn("x", $"k" * 2)
          .join(rightSide(events), expr("k = rk AND rt < t2"), "left_semi")
          .select($"k", $"x")
        testStream(joined)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(events, (0, 8, 200L, 200L), (1, 3, 300L, 300L), (2, 3, 250L, 0L)),
          CheckNewAnswer((3, 6)),
          joins(1),
          recordsCanPush(checkpoint, value = false))
      }
    }
  }

  // The optimizer copies the projection that computes x onto c and d, and the join is then pushed
  // to each of them, so the join over d would evict d by t1, which the second condition does not
  // bound. The decision does not follow that projection, so the second join counts as worse and
  // the query keeps one join over each union.
  test("a query keeps one join over each union when another left semi join reads a union " +
      "below a projection that computes a column") {
    withNoDataBatchesOff {
      withTempDir { checkpoint =>
        val events = MemoryStream[(Int, Int, Long, Long)]
        val right = rightSide(events)
        val first = side(events, 0).withWatermark("t1", "0 seconds")
          .union(side(events, 1).withWatermark("t2", "0 seconds"))
          .join(right, expr("k = rk AND rt < t2"), "left_semi")
          .select($"k", ($"k" * 2).as("x"))
        val second = side(events, 3).withWatermark("t2", "0 seconds")
          .union(side(events, 4).withWatermark("t1", "0 seconds"))
          .withColumn("x", $"k" * 2)
          .join(right, expr("k = rk AND rt < t2"), "left_semi")
          .select($"k", $"x")
        testStream(first.union(second))(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(events, (0, 8, 200L, 200L), (2, 9, 200L, 0L)),
          CheckNewAnswer(),
          joins(2),
          recordsCanPush(checkpoint, value = false))
      }
    }
  }

  // The second union input computes x over a union of b and c, to which the join could be pushed
  // further, so the decision does not compare it, and the query keeps one join over the union.
  // Treated as a plain union input, it would count as watermarked on b's t2, while the join over
  // c would evict c by t1, which the condition does not bound.
  test("a left semi join over a union whose input computes a column over another union keeps " +
      "one join") {
    withNoDataBatchesOff {
      withTempDir { checkpoint =>
        val events = MemoryStream[(Int, Int, Long, Long)]
        withInputViews(events) {
          val joined = spark.sql(
            """SELECT k, CAST(t1 AS LONG)
              |FROM (SELECT k, t1, t2, k * 2 AS x FROM a
              |      UNION ALL
              |      SELECT k, t1, t2, k * 2 AS x
              |      FROM (SELECT k, t1, t2 FROM b UNION ALL SELECT k, t1, t2 FROM c))
              |LEFT SEMI JOIN r ON k = rk AND rt < t2""".stripMargin)
          testStream(joined)(
            StartStream(checkpointLocation = checkpoint.getCanonicalPath),
            AddData(events, (0, 8, 200L, 200L), (2, 9, 200L, 0L)),
            CheckNewAnswer(),
            joins(1),
            recordsCanPush(checkpoint, value = false))
        }
      }
    }
  }

  // Both plans evict c and d by t1, which the second condition bounds, so that join compares the
  // same and the reproducer's join still gets one join per input.
  test("a left semi join that gets one join per input keeps it beside a join that both plans " +
      "evict alike") {
    withNoDataBatchesOff {
      withTempDir { checkpoint =>
        val events = MemoryStream[(Int, Int, Long, Long)]
        val right = rightSide(events)
        val first = side(events, 0).withWatermark("t1", "0 seconds")
          .union(side(events, 1).withWatermark("t2", "0 seconds"))
          .join(right, expr("k = rk AND rt < t2"), "left_semi")
        val second = side(events, 3).withWatermark("t1", "0 seconds")
          .union(side(events, 4).withWatermark("t1", "0 seconds"))
          .join(right, expr("k = rk AND rt < t1"), "left_semi")
        val joined = first.union(second).select($"k", $"t1".cast("long"))
        keepsReproducersMatch(joined, events, checkpoint, 4, (1, 150L), extraInputs = Seq(3, 4))
      }
    }
  }

  // The middle input's projection outputs its watermarked t1 also as t2 and computes x, and a
  // join over it reads that projection: one join per input would fail it with
  // MULTIPLE_EVENT_TIME_COLUMNS, so the query keeps one join over the union.
  test("a left semi join over a union whose input outputs its event time twice keeps one join") {
    withNoDataBatchesOff {
      withTempDir { checkpoint =>
        val events = MemoryStream[(Int, Int, Long, Long)]
        val a = side(events, 0).withWatermark("t1", "0 seconds").withColumn("x", $"k" * 2)
        val twice = side(events, 3).withWatermark("t1", "0 seconds")
          .select($"k", $"t1", $"t1".as("t2"), ($"k" * 2).as("x"))
        val c = side(events, 1).withWatermark("t2", "0 seconds").withColumn("x", $"k" * 2)
        val joined = a.union(twice).union(c)
          .join(rightSide(events), expr("k = rk AND rt < t2"), "left_semi")
          .select($"t1".cast("long"), $"x")
        testStream(joined)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(events, (0, 8, 200L, 200L), (3, 7, 200L, 200L), (2, 9, 200L, 0L)),
          CheckNewAnswer(),
          AddData(events, (0, 3, 300L, 300L), (2, 3, 250L, 0L)),
          CheckNewAnswer((300L, 6)),
          joins(1),
          recordsCanPush(checkpoint, value = false))
      }
    }
  }

  // A join evicts its right side by rt, its watermarked column, at a cutoff solved over all of its
  // columns, with the join's left columns that carry a watermark. The union's columns carry a's
  // watermark on t1, and b's own columns carry b's on t2, so the two plans can evict the right
  // side at different cutoffs. The right side here also has rb, a timestamp without a watermark.
  // Every input's watermark moves to W in the first micro-batch, the second evicts at W, and the
  // third adds b's row (1, t1 = W + 20 minutes, t2 = W + 5 minutes), which matches the right row
  // (1, rt, rb = W + 1 hour).
  private val w = 10000L
  private def rightSideEviction(condition: String, rt: Long, joinCount: Int): Unit = {
    withNoDataBatchesOff {
      withTempDir { checkpoint =>
        val events = MemoryStream[(Int, Int, Long, Long)]
        val right = side(events, 2).select($"k".as("rk"), $"t1".as("rt"), $"t2".as("rb"))
          .withWatermark("rt", "0 seconds")
        val joined = side(events, 0).withWatermark("t1", "0 seconds")
          .union(side(events, 1).withWatermark("t2", "0 seconds"))
          .join(right, expr(condition), "left_semi")
          .select($"k", $"t1".cast("long"), $"t2".cast("long"))
        testStream(joined)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          AddData(events, (0, 8, w, w), (1, 7, w, w), (2, 9, w, 0L), (2, 1, rt, w + 3600)),
          CheckNewAnswer(),
          AddData(events, (0, 6, w, w), (2, 10, w, 0L)),
          CheckNewAnswer(),
          AddData(events, (1, 1, w + 1200, w + 300)),
          CheckNewAnswer((1, w + 1200, w + 300)),
          joins(joinCount),
          recordsCanPush(checkpoint, value = joinCount > 1))
      }
    }
  }

  // One join over the union evicts the right side at W - 1 hour, solved for rt from t1, and b's
  // own join at W - 10 minutes, solved for rb from t2, so b's own join would lose the right row
  // (rt = W - 30 minutes), and the query keeps one join.
  test("a left semi join over a union keeps one join when the later input's own join would " +
      "evict the right side by a cutoff solved for another column") {
    rightSideEviction(
      "k = rk AND t1 <= rt + INTERVAL 1 HOUR AND t2 >= rt - INTERVAL 10 MINUTES " +
        "AND t2 < rb + INTERVAL 10 MINUTES",
      rt = w - 1800, joinCount = 1)
  }

  // Both plans evict the right side at a cutoff solved for rb: one join over the union at
  // W - 30 minutes from t1, and b's own join at W - 10 minutes from t2, which would lose the right
  // row (rt = W - 20 minutes), so the query keeps one join.
  test("a left semi join over a union keeps one join when the later input's own join would " +
      "evict the right side at a higher cutoff solved for another column") {
    rightSideEviction(
      "k = rk AND rt < t2 AND t1 < rb + INTERVAL 30 MINUTES AND t2 < rb + INTERVAL 10 MINUTES",
      rt = w - 1200, joinCount = 1)
  }

  // b's own join does not evict the right side, so one join per input keeps b's matches.
  test("a left semi join over a union gets one join per input when the later input's own join " +
      "does not evict the right side") {
    rightSideEviction(
      "k = rk AND t1 <= rt + INTERVAL 1 HOUR AND t2 >= rt - INTERVAL 10 MINUTES",
      rt = w - 1800, joinCount = 2)
  }

  // a's own join evicts the right side at the cutoff, solved for rb, that one join over the union
  // applies, as a has its watermark on the union's watermarked column; b's own join does not
  // evict the right side.
  test("a left semi join over a union gets one join per input when only the first input's own " +
      "join evicts the right side by a cutoff solved for another column") {
    rightSideEviction(
      "k = rk AND rt < t2 AND t1 < rb + INTERVAL 30 MINUTES",
      rt = w - 1200, joinCount = 2)
  }

  // The decision stops at the first projection that computes a column, so its cost does not
  // grow with what the projections compute: each rewrite reads s three times.
  test("a left semi join after a long chain of projections that each read a column several " +
      "times starts") {
    withNoDataBatchesOff {
      val events = MemoryStream[(Int, Int, Long, Long)]
      val chained = (1 to 30).foldLeft(
          side(events, 0).withWatermark("t1", "0 seconds").withColumn("s", $"k")) { (df, i) =>
        df.withColumn("s", when($"s" > i, $"s" - i).otherwise($"s" + i))
      }
      val joined = chained.join(rightSide(events), expr("k = rk AND rt < t1"), "left_semi")
        .select($"k", $"t1".cast("long"))
      testStream(joined)(
        AddData(events, (0, 3, 300L, 300L), (2, 3, 250L, 0L)),
        CheckNewAnswer((3, 300L)),
        joins(1))
    }
  }
}
