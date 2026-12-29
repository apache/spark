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
import org.apache.spark.sql.execution.joins.SortMergeJoinExec
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.internal.SQLConf

/**
 * Tests that a stateful operator commits its state in every micro-batch when the operator above
 * it does not read all of its output. A sort-merge join with a static left side does not read its
 * right side in a shuffle partition in which the static side has no rows.
 */
class StatefulOperatorUnreadOutputSuite extends StreamTest {
  import testImplicits._

  // The static table has one key, so with 5 shuffle partitions at most one partition of the static
  // side has rows. The broadcast threshold is off so that the join is a sort-merge join.
  private def withSortMergeJoin(f: => Unit): Unit = {
    withSQLConf(
        SQLConf.SHUFFLE_PARTITIONS.key -> "5",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.STREAMING_NO_DATA_MICRO_BATCHES_ENABLED.key -> "false") {
      f
    }
  }

  private def static: DataFrame = Seq((1, 100L)).toDF("sk", "sv")

  test("SPARK-63433: streaming aggregation below the right side of a sort-merge join") {
    withSortMergeJoin {
      val a = MemoryStream[(Int, Long)]
      val df = static.join(a.toDF().toDF("k", "v").groupBy("k").count(), $"sk" === $"k")
      testStream(df, OutputMode.Update)(
        AddData(a, (1, 1L)),
        CheckNewAnswer((1, 100L, 1, 1L)),
        assertJoinIsSortMerge,
        AddData(a, (1, 2L)),
        CheckNewAnswer((1, 100L, 1, 2L)),
        AddData(a, (1, 3L)),
        CheckNewAnswer((1, 100L, 1, 3L)))
    }
  }

  test("SPARK-63433: streaming deduplication below the right side of a sort-merge join") {
    withSortMergeJoin {
      val a = MemoryStream[(Int, Long)]
      val df = static.join(a.toDF().toDF("k", "v").dropDuplicates("k"), $"sk" === $"k")
      testStream(df)(
        AddData(a, (1, 1L)),
        CheckNewAnswer((1, 100L, 1, 1L)),
        assertJoinIsSortMerge,
        AddData(a, (1, 2L)),
        CheckNewAnswer(),
        AddData(a, (1, 3L)),
        CheckNewAnswer())
    }
  }

  test("SPARK-63433: stream-stream join below the right side of a sort-merge join") {
    withSortMergeJoin {
      val a = MemoryStream[(Int, Long)]
      val b = MemoryStream[(Int, Long)]
      val streamJoin = a.toDF().toDF("k", "v").join(b.toDF().toDF("k2", "v2"), $"k" === $"k2")
        .select($"k", $"v", $"v2")
      val df = static.join(streamJoin, $"sk" === $"k")
      testStream(df)(
        AddData(a, (1, 1L)),
        AddData(b, (1, 10L)),
        CheckNewAnswer((1, 100L, 1, 1L, 10L)),
        assertJoinIsSortMerge,
        AddData(a, (1, 2L)),
        CheckNewAnswer((1, 100L, 1, 2L, 10L)),
        AddData(a, (1, 3L)),
        CheckNewAnswer((1, 100L, 1, 3L, 10L)))
    }
  }

  test("SPARK-63433: a static side on the right of the join is not affected") {
    withSortMergeJoin {
      val a = MemoryStream[(Int, Long)]
      val df = a.toDF().toDF("k", "v").dropDuplicates("k").join(static, $"k" === $"sk")
      testStream(df)(
        AddData(a, (1, 1L)),
        CheckNewAnswer((1, 1L, 1, 100L)),
        AddData(a, (1, 2L)),
        CheckNewAnswer())
    }
  }

  private def assertJoinIsSortMerge: AssertOnQuery = Execute("assert a sort-merge join") { q =>
    val joins = q.lastExecution.executedPlan.collect {
      case j: SortMergeJoinExec => j
    }
    assert(joins.size == 1, q.lastExecution.executedPlan.toString)
  }
}
