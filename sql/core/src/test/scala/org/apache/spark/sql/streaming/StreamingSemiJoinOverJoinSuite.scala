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

import org.apache.spark.sql.catalyst.plans.{Inner, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical.{Join, LogicalPlan}
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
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

  test("SPARK-63326: a stream-stream left semi join over a stream-static join " +
    "outputs each left row once") {
    withSQLConf(SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      val a = MemoryStream[(Int, Long)]
      val r = MemoryStream[(Int, Long)]
      val static = Seq((1, 100L)).toDF("sk", "sv")
        .select($"sk", timestamp_seconds($"sv").as("st"))
      val left = a.toDF().toDF("k", "ts")
        .join(static, $"k" === $"sk").select($"sk".as("k"), $"st".as("t"))
      val right = r.toDF().toDF("rk", "rts")
        .select($"rk", timestamp_seconds($"rts").as("rt"))
        .withWatermark("rt", "10 seconds")
      val query = left
        .join(right, expr("k = rk AND rt >= t AND rt <= t + interval 20 seconds"), "left_semi")
        .select($"k", $"t".cast("long"))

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
        assertOptimizedPlan { plan =>
          val semiJoins = leftSemiJoins(plan)
          assert(semiJoins.size === 1)
          assert(semiJoins.head.left.isStreaming && semiJoins.head.right.isStreaming)
          assert(semiJoins.head.left.exists(_.isInstanceOf[Join]))
        }
      )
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
