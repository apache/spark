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

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinExec
import org.apache.spark.sql.execution.streaming.runtime.{MemoryStream, StreamExecution}
import org.apache.spark.sql.execution.streaming.sources.MemorySink
import org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.tags.StreamingSQLTest

/**
 * A stream-stream join condition that uses `With` common expressions, such as BETWEEN over an
 * expression of an input's event time, must keep reading the input columns, so that the join
 * evicts the state of both inputs by the watermarked columns that the condition bounds.
 */
@StreamingSQLTest
class StreamingJoinCommonExprSuite extends StateStoreMetricsTest {
  import testImplicits._

  private val inlineConf = SQLConf.STREAMING_JOIN_INLINE_COMMON_EXPR.key

  // Event times start here, as a row at the initial watermark of 0 is dropped as late.
  private val epoch = 1000000L

  private val between =
    "oTs + INTERVAL 10 MINUTES BETWEEN pTs AND pTs + INTERVAL 1 HOUR"
  private val explicit =
    "oTs + INTERVAL 10 MINUTES >= pTs AND oTs + INTERVAL 10 MINUTES <= pTs + INTERVAL 1 HOUR"

  private def withJoinConf(version: Int, confs: (String, String)*)(f: => Unit): Unit = {
    withSQLConf(Seq(
      SQLConf.STREAMING_JOIN_STATE_FORMAT_VERSION.key -> version.toString,
      SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider].getName,
      SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") ++ confs: _*)(f)
  }

  // Orders and payments, each with an id and an event time in seconds, with a watermark of one
  // minute. Order 1 matches payment 1, order 2 and payment 7 never match.
  private def inputs(condition: String, joinType: String)
      : (MemoryStream[(Int, Long)], MemoryStream[(Int, Long)], DataFrame) = {
    val orders = MemoryStream[(Int, Long)]
    val payments = MemoryStream[(Int, Long)]
    val o = orders.toDF().toDF("oId", "secs")
      .select($"oId", timestamp_seconds($"secs" + epoch).as("oTs"))
      .withWatermark("oTs", "1 minute")
    val p = payments.toDF().toDF("pId", "secs")
      .select($"pId", timestamp_seconds($"secs" + epoch).as("pTs"))
      .withWatermark("pTs", "1 minute")
    val joined = o.join(p, expr(s"oId = pId AND $condition"), joinType)
    val result = if (joinType == "left_semi") {
      joined.select($"oId", ($"oTs".cast("long") - epoch).as("oSecs"))
    } else {
      joined.select($"oId", $"pId", ($"oTs".cast("long") - epoch).as("oSecs"),
        ($"pTs".cast("long") - epoch).as("pSecs"))
    }
    (orders, payments, result)
  }

  private val minute = 60L

  // Each micro-batch adds (orders, payments). The watermark moves forward with each of them.
  private val batches: Seq[(Seq[(Int, Long)], Seq[(Int, Long)])] = Seq(
    (Seq((1, 0L), (2, 0L)), Seq((1, 5 * minute), (7, 0L))),
    (Seq((3, 100 * minute)), Seq((4, 100 * minute))),
    (Seq((5, 200 * minute)), Seq((6, 200 * minute))),
    (Seq((8, 201 * minute)), Seq((8, 202 * minute))),
    (Seq((9, 500 * minute)), Seq((10, 500 * minute))),
    (Seq((11, 700 * minute)), Seq((12, 700 * minute))),
    (Seq((13, 900 * minute)), Seq((14, 900 * minute))))

  private case class Result(answer: Seq[Row], stateRows: Seq[Long])

  private def totalStateRows(q: StreamExecution): Long = {
    q.processAllAvailable()
    q.lastProgress.stateOperators.map(_.numRowsTotal).sum
  }

  private def joinOf(q: StreamExecution): StreamingSymmetricHashJoinExec = {
    q.lastExecution.executedPlan.collectFirst {
      case j: StreamingSymmetricHashJoinExec => j
    }.get
  }

  // Whether the join reads a column that a projection below it computed for a common expression.
  private def hoistsCommonExpr(q: StreamExecution): Boolean = {
    joinOf(q).condition.full.get.references.exists(_.name.startsWith("_common_expr"))
  }

  private def hoistedAfterEachBatch(hoisted: Boolean): StreamAction =
    AssertOnQuery(s"the condition reads a hoisted column: $hoisted") { q =>
      q.processAllAvailable()
      assert(hoistsCommonExpr(q) === hoisted, joinOf(q).condition.full.toString)
      true
    }

  private def run(
      condition: String,
      joinType: String,
      version: Int,
      confs: (String, String)*): Result = {
    var result: Result = null
    withJoinConf(version, confs: _*) {
      val (orders, payments, joined) = inputs(condition, joinType)
      val stateRows = ArrayBuffer.empty[Long]
      val perBatch = batches.map { case (o, p) =>
        Seq[StreamAction](
          MultiAddData(orders, o: _*)(payments, p: _*),
          AssertOnQuery { q => stateRows += totalStateRows(q); true })
      }
      testStream(joined)(perBatch.flatten ++ Seq[StreamAction](
        AssertOnQuery { q =>
          result = Result(q.sink.asInstanceOf[MemorySink].allData, stateRows.toSeq)
          true
        }): _*)
    }
    result
  }

  private def checkFailsWithoutInlining(
      condition: String,
      joinType: String,
      version: Int): Unit = {
    withJoinConf(version, inlineConf -> "false") {
      val (orders, payments, joined) = inputs(condition, joinType)
      val messages = ArrayBuffer.empty[String]
      try {
        val query = joined.writeStream.format("memory")
          .queryName(s"commonExpr${System.nanoTime()}").start()
        try {
          orders.addData(batches.head._1: _*)
          payments.addData(batches.head._2: _*)
          query.processAllAvailable()
        } finally {
          query.stop()
        }
      } catch {
        case e: Throwable =>
          var cause: Throwable = e
          while (cause != null) {
            messages += cause.getMessage
            cause = cause.getCause
          }
      }
      val errorClass = "STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE"
      assert(messages.exists(m => m != null && m.contains(errorClass)),
        s"expected the join to be rejected, got $messages")
    }
  }

  for {
    version <- Seq(2, 4)
    joinType <- Seq("inner", "left_outer", "right_outer", "full_outer")
  } {
    test(s"BETWEEN over an expression evicts both inputs as the explicit range does, " +
        s"V$version $joinType") {
      val reference = run(explicit, joinType, version)
      val inlined = run(between, joinType, version)
      assert(inlined.answer.sortBy(_.toString) === reference.answer.sortBy(_.toString))
      assert(inlined.stateRows === reference.stateRows)
      // Both inputs are evicted: the state does not grow with the 14 rows that the batches add.
      assert(inlined.stateRows.last <= 4)
      // The unmatched rows come out once the state they sit in is evicted.
      val unmatched = reference.answer.filter(r => r.isNullAt(0) || r.isNullAt(1))
      val expectedUnmatched = joinType match {
        case "inner" => 0
        case "left_outer" => reference.answer.count(_.isNullAt(1))
        case "right_outer" => reference.answer.count(_.isNullAt(0))
        case _ => unmatched.size
      }
      assert(unmatched.size === expectedUnmatched)
      assert(reference.answer.exists(r => !r.isNullAt(0) && !r.isNullAt(1)))
      if (joinType != "inner") assert(unmatched.nonEmpty)
    }

    test(s"BETWEEN over an expression without the inlining keeps today's plan, " +
        s"V$version $joinType") {
      if (joinType == "right_outer" || joinType == "full_outer") {
        checkFailsWithoutInlining(between, joinType, version)
      } else {
        val reference = run(explicit, joinType, version)
        val legacy = run(between, joinType, version, inlineConf -> "false")
        assert(legacy.answer.sortBy(_.toString) === reference.answer.sortBy(_.toString))
        // The right input is never evicted.
        assert(legacy.stateRows.last > reference.stateRows.last)
      }
    }
  }

  test("the operand on the right side of BETWEEN and the interval form are inlined") {
    val operand = "pTs + INTERVAL 1 SECOND BETWEEN oTs AND oTs + INTERVAL 10 MINUTES"
    val reference = run(
      "pTs + INTERVAL 1 SECOND >= oTs AND pTs + INTERVAL 1 SECOND <= oTs + INTERVAL 10 MINUTES",
      "left_outer", 4)
    val inlined = run(operand, "left_outer", 4)
    assert(inlined.answer.sortBy(_.toString) === reference.answer.sortBy(_.toString))
    assert(inlined.stateRows === reference.stateRows)
    assert(inlined.stateRows.last <= 4)
  }

  test("NULLIF in a join condition is inlined") {
    // NULLIF reads its first argument twice, so without the inlining a projection below the join
    // computes the argument. The state is not evicted either way, as no cutoff comes out of NULLIF.
    val condition =
      "NULLIF(oTs + INTERVAL 10 MINUTES, TIMESTAMP'1970-01-01 00:00:00') >= pTs"
    Seq(true, false).foreach { inline =>
      withJoinConf(4, inlineConf -> inline.toString) {
        val (orders, payments, joined) = inputs(condition, "inner")
        testStream(joined)(
          MultiAddData(orders, batches.head._1: _*)(payments, batches.head._2: _*),
          CheckNewAnswer(Row(1, 1, 0L, 5 * minute)),
          hoistedAfterEachBatch(!inline))
      }
    }
  }

  test("a join with a batch input or a static input keeps its common expressions in a " +
      "projection") {
    withJoinConf(4) {
      val orders = MemoryStream[(Int, Long)]
      val o = orders.toDF().toDF("oId", "secs")
        .select($"oId", timestamp_seconds($"secs").as("oTs"))
      val staticP = Seq((1, 5 * minute)).toDF("pId", "secs")
        .select($"pId", timestamp_seconds($"secs").as("pTs"))
      val joined = o.join(staticP, expr(s"oId = pId AND $between"))
        .select($"oId", $"pId")
      testStream(joined)(
        AddData(orders, (1, 0L)),
        CheckNewAnswer(Row(1, 1)),
        AssertOnQuery { q =>
          val plan = q.lastExecution.optimizedPlan
          assert(plan.exists(_.expressions.exists(_.exists(_.toString.contains("_common_expr")))) ||
            plan.exists(_.output.exists(_.name.startsWith("_common_expr"))))
          true
        })
    }
  }

  test("a left semi join evicts its state as the explicit range does") {
    Seq(2, 4).foreach { version =>
      val reference = run(explicit, "left_semi", version)
      val inlined = run(between, "left_semi", version)
      assert(inlined.answer.sortBy(_.toString) === reference.answer.sortBy(_.toString))
      assert(reference.answer.nonEmpty)
      assert(inlined.stateRows === reference.stateRows)
    }
  }

  test("a nested common expression in the condition is inlined") {
    // NULLIF is inside the operand of BETWEEN, so one With is nested in the other.
    val condition = "NULLIF(oTs + INTERVAL 10 MINUTES, TIMESTAMP'1970-01-01 00:00:00') " +
      "BETWEEN pTs AND pTs + INTERVAL 1 HOUR"
    Seq(true, false).foreach { inline =>
      withJoinConf(4, inlineConf -> inline.toString) {
        val (orders, payments, joined) = inputs(condition, "inner")
        testStream(joined)(
          MultiAddData(orders, batches.head._1: _*)(payments, batches.head._2: _*),
          CheckNewAnswer(Row(1, 1, 0L, 5 * minute)),
          hoistedAfterEachBatch(!inline))
      }
    }
  }

  // aes_encrypt without an IV is deterministic but draws a new IV on each evaluation, so two
  // copies of it can disagree about one row. No single value is between '9' and '8'.
  for {
    (wholeStage, subExpressions, guarded) <- Seq((true, true, true), (false, false, false))
    inline <- Seq(true, false)
  } {
    test(s"a definition that is not pure per row is evaluated once, codegen=$wholeStage, " +
        s"subexpression elimination=$subExpressions, guarded=$guarded, inline=$inline") {
      withJoinConf(4, inlineConf -> inline.toString,
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage.toString,
          SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> subExpressions.toString) {
        val orders = MemoryStream[Int]
        val payments = MemoryStream[(Int, String, String)]
        val left = orders.toDF().toDF("oId")
        val right = payments.toDF().toDF("pId", "lowerBound", "upperBound")
        val operand = "hex(aes_encrypt(cast(oId AS string), 'abcdefghijklmnop'))"
        val range = s"$operand BETWEEN lowerBound AND upperBound"
        val condition = if (guarded) s"IF(pId > 0, $range, false)" else range
        val joined = left.join(right, expr(s"oId = pId AND $condition")).select("oId", "pId")
        val impossible = (1 to 256).map(id => (id, "9", "8"))
        val always = (1001 to 1010).map(id => (id, "0", "G"))
        testStream(joined)(
          AddData(orders, ((1 to 256) ++ (1001 to 1010)): _*),
          AddData(payments, (impossible ++ always): _*),
          CheckAnswer((1001 to 1010).map(id => Row(id, id)): _*))
      }
    }
  }

  test("a new query records the setting as true in the offset log") {
    withTempDir { checkpoint =>
      withJoinConf(4) {
        val (orders, payments, joined) = inputs(between, "inner")
        testStream(joined)(
          StartStream(checkpointLocation = checkpoint.getCanonicalPath),
          MultiAddData(orders, batches.head._1: _*)(payments, batches.head._2: _*),
          CheckNewAnswer(Row(1, 1, 0L, 5 * minute)),
          hoistedAfterEachBatch(false),
          AssertOnQuery { q =>
            assert(q.offsetLog.get(0).get.metadataOpt.get.conf(inlineConf) === "true")
            true
          })
      }
    }
  }

  // A checkpoint written with the setting off, or without it, keeps the plan with the projection
  // below the join, whatever the session says at the restart: its state holds the computed
  // column, and a plan without it fails the restart.
  for {
    version <- Seq(2, 4)
    keyAbsent <- Seq(false, true)
  } {
    test(s"a checkpoint written ${if (keyAbsent) "without the setting" else "with it off"} " +
        s"keeps hoisting at a restart, V$version") {
      withTempDir { checkpoint =>
        withJoinConf(version) {
          val (orders, payments, joined) = inputs(between, "inner")
          val location = checkpoint.getCanonicalPath
          testStream(joined)(
            StartStream(checkpointLocation = location,
              additionalConfs = Map(inlineConf -> "false")),
            AddData(orders, (1, 0L)),
            CheckNewAnswer(),
            hoistedAfterEachBatch(true),
            StopStream,
            Execute { _ =>
              if (keyAbsent) removeConfFromOffsetLog(checkpoint, inlineConf, "false")
            },
            StartStream(checkpointLocation = location),
            // The order of the first batch is in the restored state.
            AddData(payments, (1, 5 * minute)),
            CheckNewAnswer(Row(1, 1, 0L, 5 * minute)),
            hoistedAfterEachBatch(true),
            AssertOnQuery { q =>
              assert(q.offsetLog.get(1).get.metadataOpt.get.conf.get(inlineConf) ===
                Some("false"))
              true
            })
        }
      }
    }
  }

  test("a restart of a checkpoint written with the inlining keeps it") {
    withTempDir { checkpoint =>
      withJoinConf(4) {
        val (orders, payments, joined) = inputs(between, "inner")
        val location = checkpoint.getCanonicalPath
        testStream(joined)(
          StartStream(checkpointLocation = location),
          AddData(orders, (1, 0L)),
          CheckNewAnswer(),
          hoistedAfterEachBatch(false),
          StopStream,
          StartStream(checkpointLocation = location,
            additionalConfs = Map(inlineConf -> "false")),
          AddData(payments, (1, 5 * minute)),
          CheckNewAnswer(Row(1, 1, 0L, 5 * minute)),
          hoistedAfterEachBatch(false))
      }
    }
  }
}
