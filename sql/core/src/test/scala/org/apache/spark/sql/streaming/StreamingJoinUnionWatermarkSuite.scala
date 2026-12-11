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

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinExec
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf

/**
 * A stream-stream join over a streaming union whose later input has its watermark on a column
 * that the first input has none on. The union's columns carry the first input's watermark only,
 * so one join over the union evicts the later input's rows by the first input's watermarked
 * column. A new query keeps one left semi join per union input, as earlier versions planned it.
 */
class StreamingJoinUnionWatermarkSuite extends StreamTest {
  import testImplicits._

  private val canPushKey = SQLConf.CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_UNION.key

  // (input, k, t1, t2) in seconds; input 0 is a, 1 is b, 2 is the right side.
  private def query(events: MemoryStream[(Int, Int, Long, Long)], joinType: String)
      : DataFrame = {
    def side(i: Int): DataFrame = events.toDF().filter($"_1" === i)
      .select($"_2".as("k"), timestamp_seconds($"_3").as("t1"), timestamp_seconds($"_4").as("t2"))
    val a = side(0).withWatermark("t1", "0 seconds")
    val b = side(1).withWatermark("t2", "0 seconds")
    val right = side(2).select($"k".as("rk"), $"t1".as("rt")).withWatermark("rt", "0 seconds")
    a.union(b).join(right, expr("k = rk AND rt < t2"), joinType)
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

  private def keepsLaterInputsMatch(
      joined: DataFrame,
      events: MemoryStream[(Int, Int, Long, Long)],
      unionInputs: Int = 2): Unit = testStream(joined)(
    AddData(events, (0, 8, 200L, 200L), (1, 1, 150L, 400L), (2, 9, 200L, 0L)),
    CheckNewAnswer(),
    AddData(events, (0, 6, 210L, 210L), (1, 2, 210L, 500L), (2, 10, 210L, 0L)),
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
}
