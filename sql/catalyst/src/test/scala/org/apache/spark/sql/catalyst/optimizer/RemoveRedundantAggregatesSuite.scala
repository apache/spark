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

import org.apache.spark.api.python.PythonEvalType
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, CurrentRow, DenseRank, Expression, ExternalUserDefinedFunction, Literal, NTile, PythonUDAF, PythonUDF, Rank, RowFrame, RowNumber, ScalaUDF, SpecifiedWindowFrame, UnboundedFollowing, UnboundedPreceding}
import org.apache.spark.sql.catalyst.expressions.Literal.TrueLiteral
import org.apache.spark.sql.catalyst.plans.{LeftAnti, LeftSemi, PlanTest}
import org.apache.spark.sql.catalyst.plans.logical.{Distinct, LocalRelation, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BinaryType, IntegerType, StringType}
import org.apache.spark.udf.worker.UDFWorkerSpecification

class RemoveRedundantAggregatesSuite extends PlanTest {

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches = Batch("RemoveRedundantAggregates", FixedPoint(10),
      RemoveRedundantAggregates,
      RemoveNoopOperators) :: Nil
  }

  private val relation = LocalRelation($"a".int, $"b".int)
  private val x = relation.subquery("x")
  private val y = relation.subquery("y")

  private def aggregates(e: Expression): Seq[Expression] = {
    Seq(
      count(e),
      PythonUDAF("pyUDAF", null, IntegerType, Seq(e), udfDeterministic = true)
        .toAggregateExpression()
    )
  }

  private def externalUdf(
      child: Expression,
      deterministic: Boolean = true): ExternalUserDefinedFunction = {
    ExternalUserDefinedFunction(
      name = Some("extUDF"),
      workerSpec = UDFWorkerSpecification.getDefaultInstance,
      payload = Array.emptyByteArray,
      dataType = IntegerType,
      children = Seq(child),
      udfDeterministic = deterministic,
      udfNullable = true)
  }

  test("Remove redundant aggregate") {
    for (agg <- aggregates($"b")) {
      val query = relation
        .groupBy($"a")($"a", agg)
        .groupBy($"a")($"a")
        .analyze
      val expected = relation
        .select($"a")
        .groupBy($"a")($"a")
        .analyze
      val optimized = Optimize.execute(query)
      comparePlans(optimized, expected)
    }
  }

  test("Remove 2 redundant aggregates") {
    for (agg <- aggregates($"b")) {
      val query = relation
        .groupBy($"a")($"a", agg)
        .groupBy($"a")($"a")
        .groupBy($"a")($"a")
        .analyze
      val expected = relation
        .select($"a")
        .groupBy($"a")($"a")
        .analyze
      val optimized = Optimize.execute(query)
      comparePlans(optimized, expected)
    }
  }

  test("Remove redundant aggregate with different grouping") {
    val query = relation
      .groupBy($"a", $"b")($"a")
      .groupBy($"a")($"a")
      .analyze
    val expected = relation
      .select($"a")
      .groupBy($"a")($"a")
      .analyze
    val optimized = Optimize.execute(query)
    comparePlans(optimized, expected)
  }

  test("Remove redundant aggregate with aliases") {
    for (agg <- aggregates($"b")) {
      val query = relation
        .groupBy($"a" + $"b")(($"a" + $"b") as "c", agg)
        .groupBy($"c")($"c")
        .analyze
      val expected = relation
        .select(($"a" + $"b") as "c")
        .groupBy($"c")($"c")
        .analyze
      val optimized = Optimize.execute(query)
      comparePlans(optimized, expected)
    }
  }

  test("Remove redundant aggregate with non-deterministic upper") {
    val query = relation
      .groupBy($"a")($"a")
      .groupBy($"a")($"a", rand(0) as "c")
      .analyze
    val expected = relation
      .select($"a")
      .groupBy($"a")($"a", rand(0) as "c")
      .analyze
    val optimized = Optimize.execute(query)
    comparePlans(optimized, expected)
  }

  test("Remove redundant aggregate with non-deterministic lower") {
    // An integer key: the lower aggregate normalizes a float/double key, so it would be kept.
    val nondeterministic = (rand(0) * 10).cast(IntegerType)
    val query = relation
      .groupBy($"a", $"c")($"a", nondeterministic as "c")
      .groupBy($"a", $"c")($"a", $"c")
      .analyze
    val expected = relation
      .select($"a", $"b", rand(0) as "_nondeterministic")
      .select($"a", ($"_nondeterministic" * 10).cast(IntegerType) as "c")
      .groupBy($"a", $"c")($"a", $"c")
      .analyze
    val optimized = Optimize.execute(query)
    comparePlans(optimized, expected)
  }

  test("Keep non-redundant aggregate - upper has duplicate sensitive agg expression") {
    for (agg <- aggregates($"b")) {
      val query = relation
        .groupBy($"a", $"b")($"a", $"b")
        // The count would change if we remove the first aggregate
        .groupBy($"a")($"a", agg)
        .analyze
      val optimized = Optimize.execute(query)
      comparePlans(optimized, query)
    }
  }

  test("Remove redundant aggregate - upper has duplicate agnostic agg expression") {
    val query = relation
      .groupBy($"a", $"b")($"a", $"b")
      // The max and countDistinct does not change if there are duplicate values
      .groupBy($"a")($"a", max($"b"), countDistinct($"b"))
      .analyze
    val expected = relation
      .groupBy($"a")($"a", max($"b"), countDistinct($"b"))
      .analyze
    val optimized = Optimize.execute(query)
    comparePlans(optimized, expected)
  }

  test("Remove redundant aggregate - upper has contains foldable expressions") {
    val originalQuery = x.groupBy($"a", $"b")($"a", $"b").groupBy($"a")($"a", TrueLiteral).analyze
    val correctAnswer = x.select($"a").groupBy($"a")($"a", TrueLiteral).analyze
    val optimized = Optimize.execute(originalQuery)
    comparePlans(optimized, correctAnswer)
  }

  test("Keep non-redundant aggregate - upper references agg expression") {
    for (agg <- aggregates($"b")) {
      val query = relation
        .groupBy($"a")($"a", agg as "c")
        .groupBy($"c")($"c")
        .analyze
      val optimized = Optimize.execute(query)
      comparePlans(optimized, query)
    }
  }

  test("Remove non-redundant aggregate - upper references non-deterministic non-grouping") {
    // An integer c: an upper aggregate on a float/double key c would be kept.
    val c = (($"a" + rand(0)) * 10).cast(IntegerType)
    val query = relation
      .groupBy($"a")($"a", c as "c")
      .groupBy($"a", $"c")($"a", $"c")
      .analyze
    val expected = relation
      .groupBy($"a")($"a", c as "c")
      .analyze
    val optimized = Optimize.execute(query)
    comparePlans(optimized, expected)
  }

  test("SPARK-60150: Keep upper aggregate on a non-deterministic double key") {
    // The upper aggregate normalizes the double key c, which a project would not.
    val query = relation
      .groupBy($"a")($"a", ($"a" + rand(0)) as "c")
      .groupBy($"a", $"c")($"a", $"c")
      .analyze
    comparePlans(Optimize.execute(query), query)
  }

  test("SPARK-36194: Remove aggregation from left semi/anti join if aggregation the same") {
    Seq(LeftSemi, LeftAnti).foreach { joinType =>
      val originalQuery = x.groupBy($"a", $"b")($"a", $"b")
        .join(y, joinType, Some("x.a".attr === "y.a".attr && "x.b".attr === "y.b".attr))
        .groupBy("x.a".attr, "x.b".attr)("x.a".attr, "x.b".attr)
      val correctAnswer = x.groupBy($"a", $"b")($"a", $"b")
        .join(y, joinType, Some("x.a".attr === "y.a".attr && "x.b".attr === "y.b".attr))

      val optimized = Optimize.execute(originalQuery.analyze)
      comparePlans(optimized, correctAnswer.analyze)
    }
  }

  test("SPARK-36194: Remove aggregation from left semi/anti join with alias") {
    Seq(LeftSemi, LeftAnti).foreach { joinType =>
      val originalQuery = x.groupBy($"a", $"b")($"a", $"b".as("d"))
        .join(y, joinType, Some("x.a".attr === "y.a".attr && "d".attr === "y.b".attr))
        .groupBy("x.a".attr, "d".attr)("x.a".attr, "d".attr)
      val correctAnswer = x.groupBy($"a", $"b")($"a", $"b".as("d"))
        .join(y, joinType, Some("x.a".attr === "y.a".attr && "d".attr === "y.b".attr))

      val optimized = Optimize.execute(originalQuery.analyze)
      comparePlans(optimized, correctAnswer.analyze)
    }
  }

  test("SPARK-36194: Remove aggregation from left semi/anti join if it is the sub aggregateExprs") {
    Seq(LeftSemi, LeftAnti).foreach { joinType =>
      val originalQuery = x.groupBy($"a", $"b")($"a", $"b")
        .join(y, joinType, Some("x.a".attr === "y.a".attr && "x.b".attr === "y.b".attr))
        .groupBy("x.a".attr, "x.b".attr)("x.a".attr)
      val correctAnswer = x.groupBy($"a", $"b")($"a", $"b")
        .join(y, joinType, Some("x.a".attr === "y.a".attr && "x.b".attr === "y.b".attr))
        .select("x.a".attr)

      val optimized = Optimize.execute(originalQuery.analyze)
      comparePlans(optimized, correctAnswer.analyze)
    }
  }

  test("SPARK-36194: Transform down to remove more aggregates") {
    Seq(LeftSemi, LeftAnti).foreach { joinType =>
      val originalQuery = x.groupBy($"a", $"b")($"a", $"b")
        .join(y, joinType, Some("x.a".attr === "y.a".attr && "x.b".attr === "y.b".attr))
        .groupBy("x.a".attr, "x.b".attr)("x.a".attr, "x.b".attr)
        .join(y, joinType, Some("x.a".attr === "y.a".attr && "x.b".attr === "y.b".attr))
        .groupBy("x.a".attr, "x.b".attr)("x.a".attr)
      val correctAnswer = x.groupBy($"a", $"b")($"a", $"b")
        .join(y, joinType, Some("x.a".attr === "y.a".attr && "x.b".attr === "y.b".attr))
        .join(y, joinType, Some("x.a".attr === "y.a".attr && "x.b".attr === "y.b".attr))
        .select("x.a".attr)

      val optimized = Optimize.execute(originalQuery.analyze)
      comparePlans(optimized, correctAnswer.analyze)
    }
  }

  test("SPARK-36194: Child distinct keys is the subset of required keys") {
    val originalQuery = relation
      .groupBy($"a")($"a", count($"b").as("cnt"))
      .groupBy($"a", $"cnt")($"a", $"cnt")
      .analyze
    val correctAnswer = relation
      .groupBy($"a")($"a", count($"b").as("cnt"))
      .analyze
    val optimized = Optimize.execute(originalQuery)
    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-60150: Lower aggregate on a float key is kept only if the upper one reads it raw") {
    val d = $"d".double
    val a = $"a".int
    val doubles = LocalRelation(d, a)
    val lower = doubles.groupBy(d, a)(d, a)
    // Grouped by directly, the key is normalized by the upper aggregate itself.
    comparePlans(
      Optimize.execute(lower.groupBy(d)(d, max(a).as("m")).analyze),
      doubles.groupBy(d)(d, max(a).as("m")).analyze)
    // Inside an aggregate function or a computed grouping expression, the upper aggregate would
    // read the raw key without the lower one.
    val inFunction = lower.groupBy(a)(a, max(d).as("m")).analyze
    comparePlans(Optimize.execute(inFunction), inFunction)
    val inGrouping = lower.groupBy(d.cast(StringType))(d.cast(StringType).as("s")).analyze
    comparePlans(Optimize.execute(inGrouping), inGrouping)
    // So would an output of the lower aggregate computed from the key.
    val computed = doubles.groupBy(d)(d.cast(StringType).as("s"))
    val readsComputed = computed.groupBy($"s")($"s").analyze
    comparePlans(Optimize.execute(readsComputed), readsComputed)
    // Removed when the upper aggregate does not read the float key.
    comparePlans(
      Optimize.execute(lower.groupBy(a)(a).analyze),
      doubles.select(a).groupBy(a)(a).analyze)
  }

  test("SPARK-60150: Streaming aggregates on a float key are removed as before") {
    val d = $"d".double
    val a = $"a".int
    val streaming = LocalRelation(Seq(d, a), isStreaming = true)
    // Keeping them would add stateful operators, which existing checkpoints cannot restore.
    comparePlans(
      Optimize.execute(streaming.groupBy(d, a)(d, a).groupBy(a)(a, max(d).as("m")).analyze),
      streaming.groupBy(a)(a, max(d).as("m")).analyze)
    val lower = streaming.groupBy(d)(d, count(a).as("cnt"))
    val cnt = lower.analyze.output(1)
    comparePlans(Optimize.execute(lower.groupBy(d, cnt)(d, cnt).analyze), lower.analyze)
  }

  test("SPARK-60150: Keep group only aggregate that normalizes a float key") {
    val d = $"d".double
    val lower = LocalRelation(d, $"b".int).groupBy(d)(d, count($"b").as("cnt"))
    val cnt = lower.analyze.output(1)
    // The rule only sees that the upper aggregate outputs the float key normalized. It does not
    // check whether the child already does, so it keeps the upper aggregate.
    val originalQuery = lower.groupBy(d, cnt)(d, cnt).analyze
    comparePlans(Optimize.execute(originalQuery), originalQuery)
    // Removed when the float key is not output.
    comparePlans(Optimize.execute(lower.groupBy(d, cnt)(cnt).analyze), lower.select(cnt).analyze)
  }

  test("SPARK-36194: Child distinct keys are subsets and aggregateExpressions are foldable") {
    val originalQuery = x.groupBy($"a", $"b")($"a", $"b")
      .join(y, LeftSemi, Some("x.a".attr === "y.a".attr && "x.b".attr === "y.b".attr))
      .groupBy("x.a".attr, "x.b".attr)(TrueLiteral)
      .analyze
    val correctAnswer = x.groupBy($"a", $"b")($"a", $"b")
      .join(y, LeftSemi, Some("x.a".attr === "y.a".attr && "x.b".attr === "y.b".attr))
      .select(TrueLiteral)
      .analyze
    val optimized = Optimize.execute(originalQuery)
    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-36194: Negative case: child distinct keys is not the subset of required keys") {
    Seq(LeftSemi, LeftAnti).foreach { joinType =>
      val originalQuery1 = x.groupBy($"a", $"b")($"a", $"b")
        .join(y, joinType, Some("x.a".attr === "y.a".attr && "x.b".attr === "y.b".attr))
        .groupBy("x.a".attr)("x.a".attr)
        .analyze
      comparePlans(Optimize.execute(originalQuery1), originalQuery1)

      val originalQuery2 = x.groupBy($"a", $"b")($"a", $"b")
        .join(y, joinType, Some("x.a".attr === "y.a".attr && "x.b".attr === "y.b".attr))
        .groupBy("x.a".attr)(count("x.b".attr))
        .analyze
      comparePlans(Optimize.execute(originalQuery2), originalQuery2)
    }
  }

  test("SPARK-36194: Negative case: child distinct keys is empty") {
    val originalQuery = Distinct(x.groupBy($"a", $"b")($"a", TrueLiteral)).analyze
    comparePlans(Optimize.execute(originalQuery), originalQuery)
  }

  test("SPARK-53155: global lower aggregation should not be removed") {
    object OptimizeNonRemovedRedundantAgg extends RuleExecutor[LogicalPlan] {
      val batches = Batch("RemoveRedundantAggregates", FixedPoint(10),
        PropagateEmptyRelation,
        RemoveRedundantAggregates) :: Nil
    }

    val query = relation
      .groupBy()(Literal(1).as("col1"), Literal(2).as("col2"), Literal(3).as("col3"))
      .groupBy($"col1")(max($"col1"))
      .analyze
    val expected = relation
      .groupBy()(Literal(1).as("col1"), Literal(2).as("col2"), Literal(3).as("col3"))
      .groupBy($"col1")(max($"col1"))
      .analyze
    val optimized = OptimizeNonRemovedRedundantAgg.execute(query)
    comparePlans(optimized, expected)
  }

  test("Remove redundant aggregate under top-1 RowNumber window") {
    val wide = LocalRelation($"a".int, $"b".int, $"c".int, $"d".double)
    val rowFrame = SpecifiedWindowFrame(RowFrame, UnboundedPreceding, CurrentRow)
    val rnSpec = windowSpec(Seq($"a"), Seq($"b".desc), rowFrame)
    val rnExpr = windowExpr(RowNumber(), rnSpec).as("rn")

    withSQLConf(SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100") {
      // Wide DISTINCT projecting only a subset, including payload columns not in partition/order.
      Seq($"rn" === 1, $"rn" <= 1, $"rn" < 2, $"rn" === 1 && $"c" > 0).foreach { cond =>
        val q = wide
          .groupBy($"a", $"b", $"c", $"d")($"a", $"b", $"c")
          .window(Seq(rnExpr), Seq($"a"), Seq($"b".desc))
          .where(cond)
          .analyze
        val e = wide
          .select($"a", $"b", $"c")
          .window(Seq(rnExpr), Seq($"a"), Seq($"b".desc))
          .where(cond)
          .analyze
        comparePlans(Optimize.execute(q), e)
      }

      // Aliased grouping columns and deterministic computed / constant outputs.
      val kSpec = windowSpec(Seq($"k"), Seq($"ord".desc), rowFrame)
      val kRn = windowExpr(RowNumber(), kSpec).as("rn")
      val q2 = wide
        .groupBy($"a", $"b", $"c")($"a".as("k"), ($"b" + 1).as("ord"), Literal(1).as("tag"))
        .window(Seq(kRn), Seq($"k"), Seq($"ord".desc))
        .where($"rn" === 1)
        .analyze
      val e2 = wide
        .select($"a".as("k"), ($"b" + 1).as("ord"), Literal(1).as("tag"))
        .window(Seq(kRn), Seq($"k"), Seq($"ord".desc))
        .where($"rn" === 1)
        .analyze
      comparePlans(Optimize.execute(q2), e2)

      // Unpartitioned top-1 RowNumber window over non-global distinct aggregate.
      val unpartSpec = windowSpec(Nil, Seq($"b".desc), rowFrame)
      val unpartRn = windowExpr(RowNumber(), unpartSpec).as("rn")
      val q3 = wide
        .groupBy($"a", $"b", $"c")($"a", $"b")
        .window(Seq(unpartRn), Nil, Seq($"b".desc))
        .where($"rn" === 1)
        .analyze
      val e3 = wide
        .select($"a", $"b")
        .window(Seq(unpartRn), Nil, Seq($"b".desc))
        .where($"rn" === 1)
        .analyze
      comparePlans(Optimize.execute(q3), e3)

      // Unused double and collated grouping keys are not output, so removing the aggregate
      // preserves semantics.
      val collated = LocalRelation(
        $"a".int, $"b".int, $"d".double, AttributeReference("cs", StringType("UTF8_LCASE"))())
      val q4 = collated
        .groupBy($"a", $"b", $"d", $"cs")($"a", $"b")
        .window(Seq(rnExpr), Seq($"a"), Seq($"b".desc))
        .where($"rn" === 1)
        .analyze
      val e4 = collated
        .select($"a", $"b")
        .window(Seq(rnExpr), Seq($"a"), Seq($"b".desc))
        .where($"rn" === 1)
        .analyze
      comparePlans(Optimize.execute(q4), e4)

      // Stacked redundant distinct aggregates under top-1 RowNumber window.
      val q5 = wide
        .groupBy($"a", $"b", $"c")($"a", $"b")
        .groupBy($"a", $"b")($"a", $"b")
        .window(Seq(rnExpr), Seq($"a"), Seq($"b".desc))
        .where($"rn" === 1)
        .analyze
      val e5 = wide
        .select($"a", $"b")
        .window(Seq(rnExpr), Seq($"a"), Seq($"b".desc))
        .where($"rn" === 1)
        .analyze
      comparePlans(Optimize.execute(q5), e5)

      // Additional expanding row-frame window expression in the same Window is also safe
      // for partitioned windows.
      val runningSum = windowExpr(sum($"c"), rnSpec).as("s")
      val q6 = wide
        .groupBy($"a", $"b", $"c")($"a", $"b", $"c")
        .window(Seq(rnExpr, runningSum), Seq($"a"), Seq($"b".desc))
        .where($"rn" === 1)
        .analyze
      val e6 = wide
        .select($"a", $"b", $"c")
        .window(Seq(rnExpr, runningSum), Seq($"a"), Seq($"b".desc))
        .where($"rn" === 1)
        .analyze
      comparePlans(Optimize.execute(q6), e6)

      // Unpartitioned top-1 RowNumber window with Rank or DenseRank is still safe because
      // LimitPushDownThroughWindow supports rank-like functions.
      val b = wide.output(1)
      val unpartRank = windowExpr(Rank(Seq(b)), unpartSpec).as("rk")
      val unpartDenseRank = windowExpr(DenseRank(Seq(b)), unpartSpec).as("drk")
      val q7 = wide
        .groupBy($"a", $"b", $"c")($"a", $"b")
        .window(Seq(unpartRn, unpartRank, unpartDenseRank), Nil, Seq($"b".desc))
        .where($"rn" === 1)
        .analyze
      val e7 = wide
        .select($"a", $"b")
        .window(Seq(unpartRn, unpartRank, unpartDenseRank), Nil, Seq($"b".desc))
        .where($"rn" === 1)
        .analyze
      comparePlans(Optimize.execute(q7), e7)
    }
  }

  test("Keep non-redundant aggregate under top-1 RowNumber window") {
    val wide = LocalRelation($"a".int, $"b".int, $"d".double)
    val b = wide.output(1)
    val rowFrame = SpecifiedWindowFrame(RowFrame, UnboundedPreceding, CurrentRow)
    val fullFrame = SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing)
    val rnSpec = windowSpec(Seq($"a"), Seq($"b".desc), rowFrame)
    val rnExpr = windowExpr(RowNumber(), rnSpec).as("rn")

    withSQLConf(SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100") {
      // With a limit above 1 (rn <= 2, rn = 2), an exact duplicate of the first row could take
      // row number 2 once DISTINCT is removed, and an OR condition does not limit rn to 1.
      Seq($"rn" <= 2, $"rn" === 2, $"rn" === 1 || $"b" > 0).foreach { cond =>
        val q = wide
          .groupBy($"a", $"b")($"a", $"b")
          .window(Seq(rnExpr), Seq($"a"), Seq($"b".desc))
          .where(cond)
          .analyze
        comparePlans(Optimize.execute(q), q)
      }

      // Rank and DenseRank with limit = 1 can emit duplicate tied rows if DISTINCT is dropped.
      Seq(Rank(Seq(b)), DenseRank(Seq(b))).foreach { fn =>
        val expr = windowExpr(fn, rnSpec).as("rn")
        val q = wide
          .groupBy($"a", $"b")($"a", $"b")
          .window(Seq(expr), Seq($"a"), Seq($"b".desc))
          .where($"rn" === 1)
          .analyze
        comparePlans(Optimize.execute(q), q)
      }

      // Non-expanding window expression (full-partition frame) or SizeBasedWindowFunction.
      val fullCnt = windowExpr(count($"b"), windowSpec(Seq($"a"), Seq($"b".desc), fullFrame))
        .as("cnt")
      val withFullFrame = wide
        .groupBy($"a", $"b")($"a", $"b")
        .window(Seq(rnExpr, fullCnt), Seq($"a"), Seq($"b".desc))
        .where($"rn" === 1)
        .analyze
      comparePlans(Optimize.execute(withFullFrame), withFullFrame)

      val ntileExpr = windowExpr(new NTile(), rnSpec).as("nt")
      val withSizeBased = wide
        .groupBy($"a", $"b")($"a", $"b")
        .window(Seq(rnExpr, ntileExpr), Seq($"a"), Seq($"b".desc))
        .where($"rn" === 1)
        .analyze
      comparePlans(Optimize.execute(withSizeBased), withSizeBased)

      // Empty orderSpec: InferWindowGroupLimit does not insert partial WindowGroupLimit.
      val analyzedAgg = wide.groupBy($"a", $"b")($"a", $"b").analyze
      val unorderedRn = windowExpr(
        RowNumber(), windowSpec(Seq(analyzedAgg.output.head), Nil, rowFrame)).as("rn")
      val unordered = analyzedAgg
        .window(Seq(unorderedRn), Seq(analyzedAgg.output.head), Nil)
        .where(unorderedRn.toAttribute === 1)
      comparePlans(Optimize.execute(unordered), unordered)

      // Global aggregate (empty grouping keys) returns 1 row on empty input, unlike Project.
      val globalAgg = wide
        .groupBy()(Literal(1).as("a"), Literal(2).as("b"))
        .window(Seq(rnExpr), Seq($"a"), Seq($"b".desc))
        .where($"rn" === 1)
        .analyze
      comparePlans(Optimize.execute(globalAgg), globalAgg)

      // Aggregate with actual aggregate functions must be kept.
      for (agg <- aggregates($"b")) {
        val cntSpec = windowSpec(Seq($"a"), Seq($"cnt".desc), rowFrame)
        val cntRn = windowExpr(RowNumber(), cntSpec).as("rn")
        val withAggFn = wide
          .groupBy($"a")($"a", agg.as("cnt"))
          .window(Seq(cntRn), Seq($"a"), Seq($"cnt".desc))
          .where($"rn" === 1)
          .analyze
        comparePlans(Optimize.execute(withAggFn), withAggFn)
      }

      // Non-deterministic output expression must be kept.
      val nondet = wide
        .groupBy($"a", $"b")($"a", $"b", (rand(0) * 10).cast(IntegerType).as("r"))
        .window(Seq(rnExpr), Seq($"a"), Seq($"b".desc))
        .where($"rn" === 1)
        .analyze
      comparePlans(Optimize.execute(nondet), nondet)

      // Scalar PythonUDF and ExternalUserDefinedFunction in aggregate output must be kept so they
      // are not evaluated pre-dedup.
      val pyUdf = PythonUDF(
        "pyUDF", null, IntegerType, Seq($"b"), PythonEvalType.SQL_BATCHED_UDF, true)
      Seq[Expression](pyUdf, externalUdf($"b")).foreach { udfExpr =>
        val withUdf = wide
          .groupBy($"a", $"b")($"a", $"b", udfExpr.as("u"))
          .window(Seq(rnExpr), Seq($"a"), Seq($"b".desc))
          .where($"rn" === 1)
          .analyze
        comparePlans(Optimize.execute(withUdf), withUdf)
      }

      // Deterministic ScalaUDF (marked expensive) in aggregate output must be kept so it is not
      // evaluated pre-dedup.
      val scalaUdf = ScalaUDF((i: Int) => i + 1, IntegerType, Seq($"b"), udfName = Some("inc"))
      val withScalaUdf = wide
        .groupBy($"a", $"b")($"a", $"b", scalaUdf.as("u"))
        .window(Seq(rnExpr), Seq($"a"), Seq($"b".desc))
        .where($"rn" === 1)
        .analyze
      comparePlans(Optimize.execute(withScalaUdf), withScalaUdf)

      // Scalar PythonUDF or ExternalUserDefinedFunction in the top-1 filter keeps the aggregate
      // because Extract UDFs lifts it into an evaluation node between the filter and the window.
      val nondetPyUdf = PythonUDF(
        "nondetPyUDF", null, IntegerType, Seq($"b"), PythonEvalType.SQL_BATCHED_UDF, false)
      val nondetExtUdf = externalUdf($"b", deterministic = false)
      Seq[Expression](pyUdf, nondetPyUdf, externalUdf($"b"), nondetExtUdf).foreach { udfExpr =>
        val q = wide
          .groupBy($"a", $"b")($"a", $"b")
          .window(Seq(rnExpr), Seq($"a"), Seq($"b".desc))
          .where($"rn" === 1 && udfExpr > 0)
          .analyze
        comparePlans(Optimize.execute(q), q)
      }

      // Unpartitioned or constant-partitioned top-1 RowNumber window with a non-rank expanding
      // function (e.g. running SUM) must keep the aggregate because LimitPushDownThroughWindow
      // only pushes Limit(1) below windows whose functions are all ROW_NUMBER, RANK or DENSE_RANK.
      Seq(Nil, Seq(Literal(1))).foreach { partSpec =>
        val spec = windowSpec(partSpec, Seq($"b".desc), rowFrame)
        val rn = windowExpr(RowNumber(), spec).as("rn")
        val runningSum = windowExpr(sum($"a"), spec).as("s")
        val q = wide
          .groupBy($"a", $"b")($"a", $"b")
          .window(Seq(rn, runningSum), partSpec, Seq($"b".desc))
          .where($"rn" === 1)
          .analyze
        comparePlans(Optimize.execute(q), q)
      }

      // Partition key referencing a foldable column from the aggregate (not yet propagated by
      // FoldablePropagation) also becomes unpartitioned and must keep the aggregate.
      val kSpec = windowSpec(Seq($"k"), Seq($"b".desc), rowFrame)
      val kRn = windowExpr(RowNumber(), kSpec).as("rn")
      val kRunningSum = windowExpr(sum($"a"), kSpec).as("s")
      val foldablePart = wide
        .select(Literal(1).as("k"), $"a", $"b")
        .groupBy($"k", $"a", $"b")($"k", $"a", $"b")
        .window(Seq(kRn, kRunningSum), Seq($"k"), Seq($"b".desc))
        .where($"rn" === 1)
        .analyze
      comparePlans(Optimize.execute(foldablePart), foldablePart)

      // Output reading a float/double grouping key (directly or in a computed expression) must keep
      // the aggregate so -0.0 / NaN normalization is preserved.
      val dSpec = windowSpec(Seq($"a"), Seq($"d".desc), rowFrame)
      val dRn = windowExpr(RowNumber(), dSpec).as("rn")
      val directFloat = wide
        .groupBy($"a", $"d")($"a", $"d")
        .window(Seq(dRn), Seq($"a"), Seq($"d".desc))
        .where($"rn" === 1)
        .analyze
      comparePlans(Optimize.execute(directFloat), directFloat)

      val sSpec = windowSpec(Seq($"a"), Seq($"s".desc), rowFrame)
      val sRn = windowExpr(RowNumber(), sSpec).as("rn")
      val computedFloat = wide
        .groupBy($"a", $"d")($"a", $"d".cast(StringType).as("s"))
        .window(Seq(sRn), Seq($"a"), Seq($"s".desc))
        .where($"rn" === 1)
        .analyze
      comparePlans(Optimize.execute(computedFloat), computedFloat)

      // Output reading a non-binary-stable collated grouping key (directly or via cast) must
      // keep the aggregate so downstream binary-sensitive partitioning sees deduplicated rows.
      val collated = LocalRelation(
        $"a".int, $"b".int, AttributeReference("cs", StringType("UTF8_LCASE"))())
      val csSpec = windowSpec(Seq($"cs".cast(BinaryType)), Seq($"b".desc), rowFrame)
      val csRn = windowExpr(RowNumber(), csSpec).as("rn")
      val directCollated = collated
        .groupBy($"cs", $"b")($"cs", $"b")
        .window(Seq(csRn), Seq($"cs".cast(BinaryType)), Seq($"b".desc))
        .where($"rn" === 1)
        .analyze
      comparePlans(Optimize.execute(directCollated), directCollated)

      val castCollatedSpec = windowSpec(Seq($"cs_bin"), Seq($"b".desc), rowFrame)
      val castCollatedRn = windowExpr(RowNumber(), castCollatedSpec).as("rn")
      val castCollated = collated
        .groupBy($"cs", $"b")($"cs".cast(BinaryType).as("cs_bin"), $"b")
        .window(Seq(castCollatedRn), Seq($"cs_bin"), Seq($"b".desc))
        .where($"rn" === 1)
        .analyze
      comparePlans(Optimize.execute(castCollated), castCollated)

      // Non-deterministic PARTITION BY or ORDER BY in the window must keep the aggregate.
      val nondetPart = (rand(0) * 2).cast(IntegerType)
      val nondetPartRn = windowExpr(
        RowNumber(), windowSpec(Seq(nondetPart), Seq($"b".desc), rowFrame)).as("rn")
      val withNondetPart = wide
        .groupBy($"a", $"b")($"a", $"b")
        .window(Seq(nondetPartRn), Seq(nondetPart), Seq($"b".desc))
        .where($"rn" === 1)
        .analyze
      comparePlans(Optimize.execute(withNondetPart), withNondetPart)

      val nondetOrderRn = windowExpr(
        RowNumber(), windowSpec(Seq($"a"), Seq(rand(0).desc), rowFrame)).as("rn")
      val withNondetOrder = wide
        .groupBy($"a", $"b")($"a", $"b")
        .window(Seq(nondetOrderRn), Seq($"a"), Seq(rand(0).desc))
        .where($"rn" === 1)
        .analyze
      comparePlans(Optimize.execute(withNondetOrder), withNondetOrder)

      // Streaming aggregate must be kept.
      val streaming = LocalRelation(Seq($"a".int, $"b".int), isStreaming = true)
      val streamingPlan = streaming
        .groupBy($"a", $"b")($"a", $"b")
        .window(Seq(rnExpr), Seq($"a"), Seq($"b".desc))
        .where($"rn" === 1)
        .analyze
      comparePlans(Optimize.execute(streamingPlan), streamingPlan)
    }

    // Disabled when WINDOW_GROUP_LIMIT_THRESHOLD < 1 (both -1 and 0).
    Seq("-1", "0").foreach { threshold =>
      withSQLConf(SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> threshold) {
        val q = wide
          .groupBy($"a", $"b")($"a", $"b")
          .window(Seq(rnExpr), Seq($"a"), Seq($"b".desc))
          .where($"rn" === 1)
          .analyze
        comparePlans(Optimize.execute(q), q)
      }
    }
  }
}
