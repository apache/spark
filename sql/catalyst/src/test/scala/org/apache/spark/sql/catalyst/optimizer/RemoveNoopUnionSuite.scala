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

package org.apache.spark.sql.catalyst.optimizer

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions.{Alias, CurrentBatchTimestamp, Literal, Rand}
import org.apache.spark.sql.catalyst.plans.{LeftSemi, PlanTest}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.TimestampType

class RemoveNoopUnionSuite extends PlanTest {

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches =
      Batch("CollapseProject", Once,
        CollapseProject) ::
        Batch("RemoveNoopUnion", Once,
          RemoveNoopUnion) :: Nil
  }

  val testRelation = LocalRelation($"a".int, $"b".int)
  val testRelation2 = LocalRelation(output = Seq($"a".int, $"b".int), data = Seq(InternalRow(1, 2)))

  test("SPARK-34474: Remove redundant Union under Distinct") {
    val union = Union(testRelation :: testRelation :: Nil)
    val distinct = Distinct(union)
    val optimized = Optimize.execute(distinct)
    comparePlans(optimized, Distinct(testRelation))
  }

  test("SPARK-34474: Remove redundant Union under Deduplicate") {
    val union = Union(testRelation :: testRelation :: Nil)
    val deduplicate = Deduplicate(testRelation.output, union)
    val optimized = Optimize.execute(deduplicate)
    comparePlans(optimized, Deduplicate(testRelation.output, testRelation))
  }

  test("SPARK-34474: Do not remove necessary Project 1") {
    val child1 = Project(Seq(testRelation.output(0), testRelation.output(1),
      (testRelation.output(0) + 1).as("expr")), testRelation)
    val child2 = Project(Seq(testRelation.output(0), testRelation.output(1),
      (testRelation.output(0) + 2).as("expr")), testRelation)
    val union = Union(child1 :: child2 :: Nil)
    val distinct = Distinct(union)
    val optimized = Optimize.execute(distinct)
    comparePlans(optimized, distinct)
  }

  test("SPARK-34474: Do not remove necessary Project 2") {
    val child1 = Project(Seq(testRelation.output(0), testRelation.output(1)), testRelation)
    val child2 = Project(Seq(testRelation.output(1), testRelation.output(0)), testRelation)
    val union = Union(child1 :: child2 :: Nil)
    val distinct = Distinct(union)
    val optimized = Optimize.execute(distinct)
    comparePlans(optimized, distinct)
  }

  test("SPARK-34548: Remove unnecessary children from Union") {
    val union = Union(testRelation :: testRelation :: testRelation2 :: Nil)
    val distinct = Distinct(union)
    val optimized1 = Optimize.execute(distinct)
    comparePlans(optimized1, Distinct(Union(testRelation :: testRelation2 :: Nil)))

    val deduplicate = Deduplicate(testRelation.output, union)
    val optimized2 = Optimize.execute(deduplicate)
    comparePlans(optimized2,
      Deduplicate(testRelation.output, Union(testRelation :: testRelation2 :: Nil)))
  }

  test("SPARK-62903: keep the stateful children of a streaming Union") {
    // Two stream-stream joins of sources without data in a micro-batch are equal plans, but each
    // owns its own state, so removing one changes the stateful operators between micro-batches.
    val left1 = LocalRelation(Seq($"a".int, $"b".int), Nil, isStreaming = true)
    val left2 = LocalRelation(Seq($"a".int, $"b".int), Nil, isStreaming = true)
    val right = LocalRelation(Seq($"c".int), Nil, isStreaming = true)
    def joinWith(left: LocalRelation): LogicalPlan =
      Join(left, right, LeftSemi, Some(left.output.head === right.output.head), JoinHint.NONE)
    val union = Union(joinWith(left1) :: joinWith(left2) :: Nil)
    val deduplicate = Deduplicate(union.output, union)
    comparePlans(Optimize.execute(deduplicate), deduplicate)
    // A checkpoint written before SPARK-62903 keeps the earlier rule.
    withSQLConf(SQLConf.KEEP_STATEFUL_STREAMING_UNION_CHILDREN.key -> "false") {
      comparePlans(Optimize.execute(deduplicate), Deduplicate(union.output, joinWith(left1)))
    }
  }

  test("SPARK-62903: a query that has a Union child with different copies merges equal children") {
    // Keeping both would give rows that removing one does not, so such a query keeps one copy.
    // It decides this once, when it first starts, and records it in the conf, which is all the
    // optimizer follows.
    val left = LocalRelation(Seq($"a".int, $"b".int), Nil, isStreaming = true)
    val right = LocalRelation(Seq($"c".int), Nil, isStreaming = true)
    val joined =
      Join(left, right, LeftSemi, Some(left.output.head === right.output.head), JoinHint.NONE)
    Seq(
      Project(Seq(left.output.head, Alias(Rand(Literal(1L)) > 0.5, "flag")()), joined),
      Sample(0.0, 0.5, withReplacement = false, Some(1L), joined),
      Limit(Literal(1), joined)).foreach { child =>
      val union = Union(child :: child :: Nil)
      val deduplicate = Deduplicate(union.output, union)
      assert(RemoveNoopUnion.hasStreamingUnionChildWithDifferentCopies(deduplicate), child)
      withSQLConf(SQLConf.KEEP_STATEFUL_STREAMING_UNION_CHILDREN.key -> "false") {
        comparePlans(Optimize.execute(deduplicate), Deduplicate(union.output, child))
      }
      // The conf is all that the optimizer follows, so that no micro-batch decides differently.
      comparePlans(Optimize.execute(deduplicate), deduplicate)
    }
    // The current time, as a micro-batch reads it, is the same in every copy.
    val withTime = Project(Seq(left.output.head,
      Alias(CurrentBatchTimestamp(0L, TimestampType, Some("UTC")), "now")()), joined)
    val union = Union(withTime :: withTime :: Nil)
    val deduplicate = Deduplicate(union.output, union)
    assert(!RemoveNoopUnion.hasStreamingUnionChildWithDifferentCopies(deduplicate))
    comparePlans(Optimize.execute(deduplicate), deduplicate)
    // A Union of a batch plan, or one with deterministic children, is not affected.
    val batch = LocalRelation(Seq($"a".int))
    assert(!RemoveNoopUnion.hasStreamingUnionChildWithDifferentCopies(
      Union(Sample(0.0, 0.5, withReplacement = false, Some(1L), batch) :: batch :: Nil)))
    assert(!RemoveNoopUnion.hasStreamingUnionChildWithDifferentCopies(
      Union(joined :: joined :: Nil)))
  }
}
