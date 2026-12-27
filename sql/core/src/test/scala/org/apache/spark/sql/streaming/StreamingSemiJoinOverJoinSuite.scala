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

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.plans.{Inner, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical.{Join, LogicalPlan}
import org.apache.spark.sql.execution.streaming.operators.stateful.join.StreamingSymmetricHashJoinExec
import org.apache.spark.sql.execution.streaming.runtime.{MemoryStream, StaticSidePushdownStartupCheck}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf

/**
 * Tests for a stream-stream left semi join whose left input is a join (SPARK-63326).
 */
class StreamingSemiJoinOverJoinSuite extends StreamTest {
  import testImplicits._

  // Checks the optimized plan of the last micro-batch.
  private def assertOptimizedPlan(check: LogicalPlan => Unit): StreamAction = {
    AssertOnQuery { q =>
      check(q.lastExecution.optimizedPlan)
      true
    }
  }

  private def leftSemiJoins(plan: LogicalPlan): Seq[Join] = {
    plan.collect { case j: Join if j.joinType == LeftSemi => j }
  }

  private val key = SQLConf.CAN_PUSH_STATEFUL_JOIN_TO_STATIC_SIDE.key

  /**
   * A stream-stream left semi join of `a` joined with a static table and a right input `r`
   * with a watermark. The condition, which each test passes, can read the columns `k` and `t`
   * that the left input takes from the static table and the columns `rk` and `rt` of `r`.
   */
  private def semiJoinOverStaticJoin(
      a: MemoryStream[(Int, Long)],
      r: MemoryStream[(Int, Long)],
      condition: String,
      static: DataFrame = Seq((1, 100L)).toDF("sk", "sv")
        .select($"sk", timestamp_seconds($"sv").as("st")),
      literalRightKey: Boolean = false): DataFrame = {
    val left = a.toDF().toDF("k", "ts")
      .join(static, $"k" === $"sk").select($"sk".as("k"), $"st".as("t"))
    val rightKey = if (literalRightKey) lit(1).as("rk") else $"rk"
    val right = r.toDF().toDF("rk", "rts")
      .select(rightKey, timestamp_seconds($"rts").as("rt"))
      .withWatermark("rt", "10 seconds")
    left.join(right, expr(condition), "left_semi").select($"k", $"t".cast("long"))
  }

  private val withEquality = "k = rk AND rt >= t AND rt <= t + interval 20 seconds"

  // Checks whether the left semi join of the last micro-batch is below the join of the static
  // table, where it keeps no state (the plan of Spark 4.4 and earlier), or above it, where it is
  // a stream-stream join.
  private def semiJoinKeepsNoState(expected: Boolean): StreamAction = {
    assertOptimizedPlan { plan =>
      val semiJoins = leftSemiJoins(plan)
      assert(semiJoins.size === 1)
      assert(semiJoins.head.isStateful === !expected)
    }
  }

  test("SPARK-63326: a stream-stream left semi join over a stream-static join " +
    "outputs each left row once") {
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      val a = MemoryStream[(Int, Long)]
      val r = MemoryStream[(Int, Long)]
      val query = semiJoinOverStaticJoin(a, r, withEquality)

      // The right rows are on time and have the same key in every micro-batch.
      testStream(query)(
        AddData(a, (1, 50L)),
        AddData(r, (1, 105L)),
        CheckNewAnswer((1, 100L)),
        AddData(r, (1, 106L)),
        CheckNewAnswer(),
        AddData(r, (1, 107L)),
        CheckNewAnswer(),
        AddData(r, (1, 108L)),
        CheckNewAnswer(),
        // The static side must not get the stateful join: it would keep no state and emit its row
        // in each micro-batch in which r has the key.
        semiJoinKeepsNoState(expected = false),
        assertOptimizedPlan { plan =>
          assert(leftSemiJoins(plan).head.left.exists(_.isInstanceOf[Join]))
        }
      )
    }
  }

  test("SPARK-63326: a new query records the setting as false") {
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      val a = MemoryStream[(Int, Long)]
      val r = MemoryStream[(Int, Long)]
      testStream(semiJoinOverStaticJoin(a, r, withEquality))(
        AddData(a, (1, 50L)),
        AddData(r, (1, 105L)),
        CheckNewAnswer((1, 100L)),
        AssertOnQuery { q =>
          q.offsetLog.getLatest().get._2.metadataOpt.get.conf.get(key) === Some("false")
        })
    }
  }

  test("SPARK-63326: a checkpoint without the setting keeps the join on the static side") {
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      withTempDir { checkpointDir =>
        val a = MemoryStream[(Int, Long)]
        val r = MemoryStream[(Int, Long)]
        val query = semiJoinOverStaticJoin(a, r, withEquality)
        // Write the checkpoint as Spark 4.4 does: the semi join is on the static side, and the
        // inner join above it keeps the state.
        testStream(query)(
          StartStream(checkpointLocation = checkpointDir.getCanonicalPath,
            additionalConfs = Map(key -> "true")),
          AddData(a, (1, 50L)),
          AddData(r, (1, 105L)),
          CheckNewAnswer((1, 100L)),
          semiJoinKeepsNoState(expected = true),
          StopStream)

        // Remove the setting from the offset log, as in a checkpoint written before it existed.
        removeConfFromOffsetLog(checkpointDir, key, "true")

        // The value of an older checkpoint applies, so the plan keeps the join that wrote the
        // state, and the inner join joins the new left row with the row it stored before the
        // restart. A new query would keep the semi join above the join of the static table.
        testStream(query)(
          StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
          AddData(a, (1, 60L)),
          CheckNewAnswer((1, 100L)),
          semiJoinKeepsNoState(expected = true))
      }
    }
  }

  test("SPARK-63326: a join whose equalities are all with constants keeps the earlier plan") {
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      val a = MemoryStream[(Int, Long)]
      val r = MemoryStream[(Int, Long)]
      // The static side defines both columns that the semi join reads as literals, so the
      // optimizer moves the equalities into filters, and a stream-stream join that stays above
      // would have no key and stop the query at its first micro-batch.
      val static = spark.range(3)
        .select(lit(1).as("sk"), timestamp_seconds(lit(100L)).as("st"))
      testStream(semiJoinOverStaticJoin(a, r, withEquality, static))(
        AddData(a, (1, 50L)),
        AddData(r, (1, 100L)),
        // The three rows of the static side match, as in Spark 4.4.
        CheckNewAnswer((1, 100L), (1, 100L), (1, 100L)),
        semiJoinKeepsNoState(expected = true))
    }
  }

  // A static key column that is a literal only after a later rule has folded it: the start-time
  // check, which optimizes the whole plan, sees the equalities with it become filters, which would
  // leave a stream-stream join above without a key, and keeps the earlier plan.
  Seq[(String, () => DataFrame)](
    "a null check of a non-nullable column" -> (() =>
      spark.range(3).select($"id".isNotNull.cast("int").as("sk"),
        timestamp_seconds(lit(100L)).as("st"))),
    "a coalesce with a literal first" -> (() =>
      spark.range(3).select(coalesce(lit(1), $"id".cast("int")).as("sk"),
        timestamp_seconds(lit(100L)).as("st")))).foreach { case (name, static) =>
    test(s"SPARK-63326: a key that is $name keeps the earlier plan") {
      withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
        val a = MemoryStream[(Int, Long)]
        val r = MemoryStream[(Int, Long)]
        testStream(semiJoinOverStaticJoin(a, r, withEquality, static()))(
          AddData(a, (1, 50L)),
          AddData(r, (1, 100L)),
          CheckNewAnswer((1, 100L), (1, 100L), (1, 100L)),
          semiJoinKeepsNoState(expected = true))
      }
    }
  }

  test("SPARK-63326: a join with a plain key and a computed time gets the fix") {
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      withTable("static_t") {
        Seq((1, 100L)).toDF("sk", "sv").write.saveAsTable("static_t")
        // The key is a column of the table, and the time is computed from one.
        val static = spark.table("static_t").select($"sk", timestamp_seconds($"sv").as("st"))
        val a = MemoryStream[(Int, Long)]
        val r = MemoryStream[(Int, Long)]
        testStream(semiJoinOverStaticJoin(a, r, withEquality, static))(
          AddData(a, (1, 50L)),
          AddData(r, (1, 100L)),
          CheckNewAnswer((1, 100L)),
          AddData(r, (1, 101L)),
          CheckNewAnswer(),
          AddData(r, (1, 102L)),
          CheckNewAnswer(),
          semiJoinKeepsNoState(expected = false))
      }
    }
  }

  // The start of the query checks the plan that keeps the join above, so a key that the query
  // computes gets the fix when the optimizer leaves it as a key, with `abs(sk)`, or reduces it to
  // the column, with `sk + 0`.
  Seq[(String, () => org.apache.spark.sql.Column)](
    "sk + 0" -> (() => $"sk" + 0),
    "abs(sk)" -> (() => abs($"sk"))).foreach { case (name, key) =>
    test(s"SPARK-63326: a join whose key is $name gets the fix") {
      withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
        withTable("static_t") {
          Seq((1, 100L)).toDF("sk", "sv").write.saveAsTable("static_t")
          val static = spark.table("static_t")
            .select(key().as("sk"), timestamp_seconds($"sv").as("st"))
          val a = MemoryStream[(Int, Long)]
          val r = MemoryStream[(Int, Long)]
          testStream(semiJoinOverStaticJoin(a, r, withEquality, static))(
            AddData(a, (1, 50L)),
            AddData(r, (1, 100L)),
            CheckNewAnswer((1, 100L)),
            AddData(r, (1, 101L)),
            CheckNewAnswer(),
            semiJoinKeepsNoState(expected = false))
        }
      }
    }
  }

  test("SPARK-63326: a key of a collated string, which the optimizer wraps, gets the fix") {
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      val a = MemoryStream[(String, Long)]
      val r = MemoryStream[(String, Long)]
      val static = Seq(("a", 100L)).toDF("sk", "sv")
        .select(collate($"sk", "UTF8_LCASE").as("sk"), timestamp_seconds($"sv").as("st"))
      val left = a.toDF().toDF("k", "ts")
        .select(collate($"k", "UTF8_LCASE").as("k"), $"ts")
        .join(static, $"k" === $"sk").select($"sk".as("k"), $"st".as("t"))
      val right = r.toDF().toDF("rk", "rts")
        .select(collate($"rk", "UTF8_LCASE").as("rk"), timestamp_seconds($"rts").as("rt"))
        .withWatermark("rt", "10 seconds")
      val query = left.join(right, expr(withEquality), "left_semi")
        .select($"k".cast("string"), $"t".cast("long"))
      testStream(query)(
        AddData(a, ("A", 50L)),
        AddData(r, ("a", 105L)),
        CheckNewAnswer(("a", 100L)),
        AddData(r, ("A", 106L)),
        CheckNewAnswer(),
        AddData(r, ("a", 107L)),
        CheckNewAnswer(),
        semiJoinKeepsNoState(expected = false))
    }
  }

  test("SPARK-63326: a null-safe key of columns of different types gets the fix") {
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      val a = MemoryStream[(Int, Long)]
      val r = MemoryStream[(Long, Long)]
      val static = Seq((1, 100L)).toDF("sk", "sv")
        .select($"sk", timestamp_seconds($"sv").as("st"))
      val left = a.toDF().toDF("k", "ts")
        .join(static, $"k" === $"sk").select($"sk".as("k"), $"st".as("t"))
      val right = r.toDF().toDF("rk", "rts")
        .select($"rk", timestamp_seconds($"rts").as("rt")).withWatermark("rt", "10 seconds")
      val query = left.join(right,
        expr("k <=> rk AND rt >= t AND rt <= t + interval 20 seconds"), "left_semi")
        .select($"k", $"t".cast("long"))
      testStream(query)(
        AddData(a, (1, 50L)),
        AddData(r, (1L, 105L)),
        CheckNewAnswer((1, 100L)),
        AddData(r, (1L, 106L)),
        CheckNewAnswer(),
        AddData(r, (1L, 107L)),
        CheckNewAnswer(),
        semiJoinKeepsNoState(expected = false))
    }
  }

  test("SPARK-63326: caching and uncaching the static side does not change the stateful join") {
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      withTable("static_t") {
        Seq((1, 100L)).toDF("sk", "sv").write.saveAsTable("static_t")
        // A computed key: the cached relation hides its expression, and the optimizer sees the
        // key as a column of it, while the plan without the cache sees the expression.
        val static = spark.table("static_t")
          .select(abs($"sk").as("sk"), timestamp_seconds($"sv").as("st"))
        static.cache()
        try {
          val a = MemoryStream[(Int, Long)]
          val r = MemoryStream[(Int, Long)]
          testStream(semiJoinOverStaticJoin(a, r, withEquality, static))(
            AddData(a, (1, 50L)),
            AddData(r, (1, 100L)),
            CheckNewAnswer((1, 100L)),
            pinnedStatefulJoin,
            Execute { _ => static.unpersist(blocking = true) },
            AddData(r, (1, 101L)),
            CheckNewAnswer(),
            pinnedStatefulJoin,
            // The left row finds the right rows that the join stored before.
            AddData(a, (1, 60L)),
            CheckNewAnswer((1, 100L)),
            pinnedStatefulJoin,
            Execute { _ => static.cache() },
            AddData(r, (1, 102L)),
            CheckNewAnswer(),
            pinnedStatefulJoin)
        } finally {
          static.unpersist(blocking = true)
        }
      }
    }
  }

  test("SPARK-63326: the start-time decision equals what the plan that keeps the join above " +
      "does in the first micro-batch") {
    val noEquality = "rt >= t AND rt <= t + interval 20 seconds"
    val local = Seq((1, 100L)).toDF("sk", "sv")
    // The static side, the condition and whether the query keeps the earlier plan.
    val shapes = Seq[(String, () => DataFrame, String, Boolean)](
      ("a plain key", () => local.select($"sk", timestamp_seconds($"sv").as("st")),
        withEquality, false),
      ("an abs key", () => local.select(abs($"sk").as("sk"), timestamp_seconds($"sv").as("st")),
        withEquality, false),
      ("literal keys", () => spark.range(3).select(lit(1).as("sk"),
        timestamp_seconds(lit(100L)).as("st")), withEquality, true),
      ("a null check key", () => spark.range(3).select($"id".isNotNull.cast("int").as("sk"),
        timestamp_seconds(lit(100L)).as("st")), withEquality, true),
      ("a coalesce key", () => spark.range(3).select(coalesce(lit(1), $"id".cast("int")).as("sk"),
        timestamp_seconds(lit(100L)).as("st")), withEquality, true),
      ("no equality", () => local.select($"sk", timestamp_seconds($"sv").as("st")),
        noEquality, true))
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      shapes.foreach { case (name, static, condition, expected) =>
        withTempDir { dir =>
          val a = MemoryStream[(Int, Long)]
          val r = MemoryStream[(Int, Long)]
          val query = semiJoinOverStaticJoin(a, r, condition, static())
          val verdict = StaticSidePushdownStartupCheck.keepsEarlierPlan(
            spark.asInstanceOf[org.apache.spark.sql.classic.SparkSession],
            query.queryExecution.analyzed, System.currentTimeMillis())
          assert(verdict === expected, name)
          def run(): Boolean = {
            val q = query.writeStream.option("checkpointLocation", dir.getCanonicalPath)
              .foreachBatch { (d: DataFrame, _: Long) => d.collect(); () }.start()
            try {
              a.addData((1, 50L))
              r.addData((1, 100L))
              q.processAllAvailable()
              true
            } catch {
              case _: StreamingQueryException => false
            } finally {
              q.stop()
            }
          }
          assert(run(), name)
          // The query recorded the decision. Record false, so that a restart plans the join above
          // in its first micro-batch, as the plan that the decision is about, and see whether
          // the plan runs.
          val recorded = if (expected) "true" else "false"
          rewriteOffsetLog(dir) { content =>
            content.replace(s""""$key":"$recorded"""", s""""$key":"false"""")
          }
          assert(run() === !expected, name)
        }
      }
    }
  }

  // Checks that the last micro-batch has one stateful join, a left semi join with the operator
  // id 0, as in every micro-batch of the query.
  private def pinnedStatefulJoin: StreamAction = AssertOnQuery { q =>
    val joins = q.lastExecution.executedPlan.collect { case j: StreamingSymmetricHashJoinExec => j }
    val actual = joins.map(j => (j.joinType, j.stateInfo.map(_.operatorId)))
    assert(actual === Seq((LeftSemi, Some(0L))))
    true
  }

  test("SPARK-63326: the stateful join is the same in a micro-batch in which a source has " +
      "no data") {
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      val a = MemoryStream[(Int, Long)]
      val r = MemoryStream[(Int, Long)]
      testStream(semiJoinOverStaticJoin(a, r, withEquality))(
        AddData(a, (1, 50L)),
        AddData(r, (1, 105L)),
        CheckNewAnswer((1, 100L)),
        pinnedStatefulJoin,
        // The left stream has no data.
        AddData(r, (1, 106L)),
        CheckNewAnswer(),
        pinnedStatefulJoin,
        // The right stream has no data, and the left row finds the right row that is stored.
        AddData(a, (1, 60L)),
        CheckNewAnswer((1, 100L)),
        pinnedStatefulJoin)
    }
  }

  test("SPARK-63326: a literal key of the right input does not change the join between " +
      "micro-batches") {
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      val a = MemoryStream[(Int, Long)]
      val r = MemoryStream[(Int, Long)]
      // The plan of r in a micro-batch in which it has no data has the literal folded into an
      // empty relation, so a decision that read it would change the stateful join then.
      testStream(semiJoinOverStaticJoin(a, r, withEquality, literalRightKey = true))(
        AddData(a, (1, 50L)),
        AddData(r, (1, 100L)),
        CheckNewAnswer((1, 100L)),
        semiJoinKeepsNoState(expected = false),
        // r has no data.
        AddData(a, (1, 60L)),
        CheckNewAnswer((1, 100L)),
        semiJoinKeepsNoState(expected = false),
        AddData(r, (1, 100L)),
        CheckNewAnswer(),
        semiJoinKeepsNoState(expected = false))
    }
  }

  test("SPARK-63326: a join without an equality between its inputs keeps the earlier plan") {
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      val a = MemoryStream[(Int, Long)]
      val r = MemoryStream[(Int, Long)]
      // A stream-stream join without an equality can't be planned, so the join stays on the
      // static side as before and the query runs. It can repeat rows, as it did.
      testStream(semiJoinOverStaticJoin(a, r,
        "rt >= t AND rt <= t + interval 20 seconds"))(
        AddData(a, (1, 50L)),
        AddData(r, (1, 105L)),
        CheckNewAnswer((1, 100L)),
        semiJoinKeepsNoState(expected = true))
    }
  }

  test("SPARK-63326: a stream-stream left semi join over a stream-stream join " +
    "is still pushed down") {
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      val a = MemoryStream[(Int, Long)]
      val b = MemoryStream[(Int, Int)]
      val r = MemoryStream[(Int, Long)]
      val inner = a.toDF().toDF("k", "ts")
        .select($"k", timestamp_seconds($"ts").as("t"))
        .join(b.toDF().toDF("bk", "bv"), $"k" === $"bk")
      val right = r.toDF().toDF("rk", "rts")
        .select($"rk", timestamp_seconds($"rts").as("rt"))
        .withWatermark("rt", "10 seconds")
      val query = inner
        .join(right, expr("k = rk AND rt >= t AND rt <= t + interval 20 seconds"), "left_semi")
        .select($"k", $"t".cast("long"), $"bv")

      testStream(query)(
        AddData(a, (1, 50L)),
        AddData(b, (1, 20)),
        AddData(r, (1, 55L)),
        CheckNewAnswer((1, 50L, 20)),
        // The semi join is pushed below the inner join, onto the streaming input a.
        assertOptimizedPlan { plan =>
          val semiJoins = leftSemiJoins(plan)
          assert(semiJoins.size === 1)
          assert(!semiJoins.head.left.exists(_.isInstanceOf[Join]))
          assert(plan.exists(j => j.isInstanceOf[Join] && j.asInstanceOf[Join].joinType == Inner))
        }
      )
    }
  }
}
