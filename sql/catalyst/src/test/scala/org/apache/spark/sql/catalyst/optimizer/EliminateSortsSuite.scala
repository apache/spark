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

import scala.PartialFunction.cond

import org.apache.spark.api.python.PythonEvalType
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.analysis.AnalysisTest
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.encoders.ExpressionEncoder
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules._
import org.apache.spark.sql.internal.SQLConf.{CASE_SENSITIVE, LEGACY_OFFSET_INHERITS_LOCAL_ORDERING, OPTIMIZER_EXCLUDED_RULES, ORDER_BY_ORDINAL}
import org.apache.spark.sql.types.IntegerType

class EliminateSortsSuite extends AnalysisTest {
  val analyzer = getAnalyzer

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches =
      Batch("Default", FixedPoint(10),
        FoldablePropagation,
        LimitPushDown) ::
      Batch("Eliminate Sorts", Once,
        EliminateSorts,
        RemoveRedundantSorts) ::
      Batch("Collapse Project", Once,
        CollapseProject) :: Nil
  }

  // The batches of Optimize, as the optimizer runs them while RemoveRedundantSorts is excluded.
  object OptimizeWithoutRemoveRedundantSorts extends RuleExecutor[LogicalPlan] {
    val batches = Batch("Default", FixedPoint(10), FoldablePropagation, LimitPushDown) ::
      Batch("Eliminate Sorts", Once, EliminateSorts) ::
      Batch("Collapse Project", Once, CollapseProject) :: Nil
  }

  object PushDownOptimizer extends RuleExecutor[LogicalPlan] {
    val batches =
      Batch("Limit PushDown", FixedPoint(10), LimitPushDown) :: Nil
  }

  val testRelation = LocalRelation.fromExternalRows(
    Seq("a".attr.int, "b".attr.int, "c".attr.int),
    1.to(12).map(_ => Row(1, 2, 3))
  )
  val testRelationB = LocalRelation.fromExternalRows(
    Seq("d".attr.int),
    1.to(12).map(_ => Row(1))
  )

  test("Empty order by clause") {
    val x = testRelation

    val query = x.orderBy()
    val optimized = Optimize.execute(query.analyze)
    val correctAnswer = x.analyze

    comparePlans(optimized, correctAnswer)
  }

  test("All the SortOrder are no-op") {
    withSQLConf(CASE_SENSITIVE.key -> "true", ORDER_BY_ORDINAL.key -> "false") {
      val x = testRelation
      val analyzer = getAnalyzer

      val query = x.orderBy(SortOrder(3, Ascending), SortOrder(-1, Ascending))
      val optimized = Optimize.execute(analyzer.execute(query))
      val correctAnswer = analyzer.execute(x)

      comparePlans(optimized, correctAnswer)
    }
  }

  test("Partial order-by clauses contain no-op SortOrder") {
    withSQLConf(CASE_SENSITIVE.key -> "true", ORDER_BY_ORDINAL.key -> "false") {
      val x = testRelation
      val analyzer = getAnalyzer

      val query = x.orderBy(SortOrder(3, Ascending), $"a".asc)
      val optimized = Optimize.execute(analyzer.execute(query))
      val correctAnswer = analyzer.execute(x.orderBy($"a".asc))

      comparePlans(optimized, correctAnswer)
    }
  }

  test("Remove no-op alias") {
    val x = testRelation

    val query = x.select($"a".as("x"), Literal(1).as("y"), $"b")
      .orderBy($"x".asc, $"y".asc, $"b".desc)
    val optimized = Optimize.execute(analyzer.execute(query))
    val correctAnswer = analyzer.execute(
      x.select($"a".as("x"), Literal(1).as("y"), $"b")
        .orderBy($"x".asc, $"b".desc))

    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-33183: remove consecutive no-op sorts") {
    val plan = testRelation.orderBy().orderBy().orderBy()
    val optimized = Optimize.execute(plan.analyze)
    val correctAnswer = testRelation.analyze
    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-33183: remove redundant sort by") {
    val orderedPlan = testRelation.select($"a", $"b").orderBy($"a".asc, $"b".desc_nullsFirst)
    val unnecessaryReordered = LocalLimit(2, orderedPlan).select($"a")
      .sortBy($"a".asc, $"b".desc_nullsFirst)
    val optimized = Optimize.execute(unnecessaryReordered.analyze)
    val correctAnswer = LocalLimit(2, orderedPlan).select($"a").analyze
    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-33183: remove all redundant local sorts") {
    val orderedPlan = testRelation.sortBy($"a".asc).orderBy($"a".asc).sortBy($"a".asc)
    val optimized = Optimize.execute(orderedPlan.analyze)
    val correctAnswer = testRelation.orderBy($"a".asc).analyze
    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-33183: should not remove global sort") {
    val orderedPlan = testRelation.select($"a", $"b").orderBy($"a".asc, $"b".desc_nullsFirst)
    val reordered = orderedPlan.limit(2).select($"a").orderBy($"a".asc, $"b".desc_nullsFirst)
    val optimized = Optimize.execute(reordered.analyze)
    val correctAnswer = reordered.analyze
    comparePlans(optimized, correctAnswer)
  }

  test("do not remove sort if the order is different") {
    val orderedPlan = testRelation.select($"a", $"b").orderBy($"a".asc, $"b".desc_nullsFirst)
    val reorderedDifferently = orderedPlan.limit(2).select($"a").orderBy($"a".asc, $"b".desc)
    val optimized = Optimize.execute(reorderedDifferently.analyze)
    val correctAnswer = reorderedDifferently.analyze
    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-33183: remove top level local sort with filter operators") {
    val orderedPlan = testRelation.select($"a", $"b").orderBy($"a".asc, $"b".desc)
    val filteredAndReordered = orderedPlan.where($"a" > Literal(10)).sortBy($"a".asc, $"b".desc)
    val optimized = Optimize.execute(filteredAndReordered.analyze)
    val correctAnswer = orderedPlan.where($"a" > Literal(10)).analyze
    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-33183: keep top level global sort with filter operators") {
    val projectPlan = testRelation.select($"a", $"b")
    val orderedPlan = projectPlan.orderBy($"a".asc, $"b".desc)
    val filteredAndReordered = orderedPlan.where($"a" > Literal(10)).orderBy($"a".asc, $"b".desc)
    val optimized = Optimize.execute(filteredAndReordered.analyze)
    val correctAnswer = projectPlan.where($"a" > Literal(10)).orderBy($"a".asc, $"b".desc).analyze
    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-33183: local limits should not affect order for local sort") {
    val orderedPlan = testRelation.select($"a", $"b").orderBy($"a".asc, $"b".desc)
    val filteredAndReordered = LocalLimit(10, orderedPlan).sortBy($"a".asc, $"b".desc)
    val optimized = Optimize.execute(filteredAndReordered.analyze)
    val correctAnswer = LocalLimit(10, orderedPlan).analyze
    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-33183: should not remove global sort with limit operators") {
    val orderedPlan = testRelation.select($"a", $"b").orderBy($"a".asc, $"b".desc)
    val filteredAndReordered = orderedPlan.limit(Literal(10)).orderBy($"a".asc, $"b".desc)
    val optimized = Optimize.execute(filteredAndReordered.analyze)
    val correctAnswer = filteredAndReordered.analyze
    comparePlans(optimized, correctAnswer)
  }

  test("different sorts are not simplified if limit is in between") {
    val orderedPlan = testRelation.select($"a", $"b").orderBy($"b".desc).limit(Literal(10))
      .orderBy($"a".asc)
    val optimized = Optimize.execute(orderedPlan.analyze)
    val correctAnswer = orderedPlan.analyze
    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-33183: should not remove global sort with range operator") {
    val inputPlan = Range(1L, 1000L, 1, 10)
    val orderedPlan = inputPlan.orderBy($"id".asc)
    val optimized = Optimize.execute(orderedPlan.analyze)
    val correctAnswer = orderedPlan.analyze
    comparePlans(optimized, correctAnswer)

    val reversedPlan = inputPlan.orderBy($"id".desc)
    val reversedOptimized = Optimize.execute(reversedPlan.analyze)
    val reversedCorrectAnswer = reversedPlan.analyze
    comparePlans(reversedOptimized, reversedCorrectAnswer)

    val negativeStepInputPlan = Range(10L, 1L, -1, 10)
    val negativeStepOrderedPlan = negativeStepInputPlan.orderBy($"id".desc)
    val negativeStepOptimized = Optimize.execute(negativeStepOrderedPlan.analyze)
    val negativeStepCorrectAnswer = negativeStepOrderedPlan.analyze
    comparePlans(negativeStepOptimized, negativeStepCorrectAnswer)
  }

  test("SPARK-33183: remove local sort with range operator") {
    val inputPlan = Range(1L, 1000L, 1, 10)
    val orderedPlan = inputPlan.sortBy($"id".asc)
    val optimized = Optimize.execute(orderedPlan.analyze)
    val correctAnswer = inputPlan.analyze
    comparePlans(optimized, correctAnswer)
  }

  test("sort should not be removed when there is a node which doesn't guarantee any order") {
    val orderedPlan = testRelation.select($"a", $"b")
    val groupedAndResorted = orderedPlan.groupBy($"a")(sum($"a")).orderBy($"a".asc)
    val optimized = Optimize.execute(groupedAndResorted.analyze)
    val correctAnswer = groupedAndResorted.analyze
    comparePlans(optimized, correctAnswer)
  }

  test("remove two consecutive sorts") {
    val orderedTwice = testRelation.orderBy($"a".asc).orderBy($"b".desc)
    val optimized = Optimize.execute(orderedTwice.analyze)
    val correctAnswer = testRelation.orderBy($"b".desc).analyze
    comparePlans(optimized, correctAnswer)
  }

  test("remove sorts separated by Filter/Project operators") {
    val orderedTwiceWithProject = testRelation.orderBy($"a".asc).select($"b").orderBy($"b".desc)
    val optimizedWithProject = Optimize.execute(orderedTwiceWithProject.analyze)
    val correctAnswerWithProject = testRelation.select($"b").orderBy($"b".desc).analyze
    comparePlans(optimizedWithProject, correctAnswerWithProject)

    val orderedTwiceWithFilter =
      testRelation.orderBy($"a".asc).where($"b" > Literal(0)).orderBy($"b".desc)
    val optimizedWithFilter = Optimize.execute(orderedTwiceWithFilter.analyze)
    val correctAnswerWithFilter = testRelation.where($"b" > Literal(0)).orderBy($"b".desc).analyze
    comparePlans(optimizedWithFilter, correctAnswerWithFilter)

    val orderedTwiceWithBoth =
      testRelation.orderBy($"a".asc).select($"b").where($"b" > Literal(0)).orderBy($"b".desc)
    val optimizedWithBoth = Optimize.execute(orderedTwiceWithBoth.analyze)
    val correctAnswerWithBoth =
      testRelation.select($"b").where($"b" > Literal(0)).orderBy($"b".desc).analyze
    comparePlans(optimizedWithBoth, correctAnswerWithBoth)

    val orderedThrice = orderedTwiceWithBoth.select(($"b" + 1).as("c")).orderBy($"c".asc)
    val optimizedThrice = Optimize.execute(orderedThrice.analyze)
    val correctAnswerThrice = testRelation.select($"b").where($"b" > Literal(0))
      .select(($"b" + 1).as("c")).orderBy($"c".asc).analyze
    comparePlans(optimizedThrice, correctAnswerThrice)
  }

  test("remove orderBy in groupBy clause with order irrelevant aggs") {
    Seq(
      (e : Expression) => min(e),
      (e : Expression) => minDistinct(e),
      (e : Expression) => max(e),
      (e : Expression) => maxDistinct(e),
      (e : Expression) => count(e),
      (e : Expression) => countDistinct(e),
      (e : Expression) => bitAnd(e),
      (e : Expression) => bitOr(e),
      (e : Expression) => bitXor(e)
    ).foreach(agg => {
      val projectPlan = testRelation.select($"a", $"b")
      val unnecessaryOrderByPlan = projectPlan.orderBy($"a".asc, $"b".desc)
      val groupByPlan = unnecessaryOrderByPlan.groupBy($"a")(agg($"b"))
      val optimized = Optimize.execute(groupByPlan.analyze)
      val correctAnswer = projectPlan.groupBy($"a")(agg($"b")).analyze
      comparePlans(optimized, correctAnswer)
    })
  }

  test("remove orderBy in groupBy clause with sum aggs") {
    val projectPlan = testRelation.select($"a", $"b")
    val unnecessaryOrderByPlan = projectPlan.orderBy($"a".asc, $"b".desc)
    val groupByPlan = unnecessaryOrderByPlan.groupBy($"a")(sum($"a") + 10 as "sum")
    val optimized = Optimize.execute(groupByPlan.analyze)
    val correctAnswer = projectPlan.groupBy($"a")(sum($"a") + 10 as "sum").analyze
    comparePlans(optimized, correctAnswer)
  }

  test("should not remove orderBy in groupBy clause with first aggs") {
    val projectPlan = testRelation.select($"a", $"b")
    val orderByPlan = projectPlan.orderBy($"a".asc, $"b".desc)
    val groupByPlan = orderByPlan.groupBy($"a")(first($"a"))
    val optimized = Optimize.execute(groupByPlan.analyze)
    val correctAnswer = groupByPlan.analyze
    comparePlans(optimized, correctAnswer)
  }

  test("should not remove orderBy in groupBy clause with first and count aggs") {
    val projectPlan = testRelation.select($"a", $"b")
    val orderByPlan = projectPlan.orderBy($"a".asc, $"b".desc)
    val groupByPlan = orderByPlan.groupBy($"a")(first($"a"), count(1))
    val optimized = Optimize.execute(groupByPlan.analyze)
    val correctAnswer = groupByPlan.analyze
    comparePlans(optimized, correctAnswer)
  }

  test("should not remove orderBy in groupBy clause with PythonUDF as aggs") {
    val pythonUdf = PythonUDF("pyUDF", null,
      IntegerType, Seq.empty, PythonEvalType.SQL_BATCHED_UDF, true)
    val projectPlan = testRelation.select($"a", $"b")
    val orderByPlan = projectPlan.orderBy($"a".asc, $"b".desc)
    val groupByPlan = orderByPlan.groupBy($"a")(pythonUdf)
    val optimized = Optimize.execute(groupByPlan.analyze)
    val correctAnswer = groupByPlan.analyze
    comparePlans(optimized, correctAnswer)
  }

  test("should not remove orderBy in groupBy clause with ScalaUDF as aggs") {
    val scalaUdf = ScalaUDF((s: Int) => s, IntegerType, $"a" :: Nil,
      Option(ExpressionEncoder[Int]()) :: Nil)
    val projectPlan = testRelation.select($"a", $"b")
    val orderByPlan = projectPlan.orderBy($"a".asc, $"b".desc)
    val groupByPlan = orderByPlan.groupBy($"a")(scalaUdf)
    val optimized = Optimize.execute(groupByPlan.analyze)
    val correctAnswer = groupByPlan.analyze
    comparePlans(optimized, correctAnswer)
  }

  test("should not remove orderBy with limit in groupBy clause") {
    val projectPlan = testRelation.select($"a", $"b")
    val orderByPlan = projectPlan.orderBy($"a".asc, $"b".desc).limit(10)
    val groupByPlan = orderByPlan.groupBy($"a")(count(1))
    val optimized = Optimize.execute(groupByPlan.analyze)
    val correctAnswer = groupByPlan.analyze
    comparePlans(optimized, correctAnswer)
  }

  test("remove orderBy in join clause") {
    val projectPlan = testRelation.select($"a", $"b")
    val unnecessaryOrderByPlan = projectPlan.orderBy($"a".asc, $"b".desc)
    val projectPlanB = testRelationB.select($"d")
    val joinPlan = unnecessaryOrderByPlan.join(projectPlanB).select($"a", $"d")
    val optimized = Optimize.execute(joinPlan.analyze)
    val correctAnswer = projectPlan.join(projectPlanB).select($"a", $"d").analyze
    comparePlans(optimized, correctAnswer)
  }

  test("should not remove orderBy with limit in join clause") {
    val projectPlan = testRelation.select($"a", $"b")
    val orderByPlan = projectPlan.orderBy($"a".asc, $"b".desc).limit(10)
    val projectPlanB = testRelationB.select($"d")
    val joinPlan = orderByPlan.join(projectPlanB).select($"a", $"d")
    val optimized = Optimize.execute(joinPlan.analyze)
    val correctAnswer = joinPlan.analyze
    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-32318: should not remove orderBy in distribute statement") {
    val projectPlan = testRelation.select($"a", $"b")
    val orderByPlan = projectPlan.orderBy($"b".desc)
    val distributedPlan = orderByPlan.distribute($"a")(1)
    val optimized = Optimize.execute(distributedPlan.analyze)
    val correctAnswer = distributedPlan.analyze
    comparePlans(optimized, correctAnswer)
  }

  test("Remove orderBy in left join clause if there is an outer limit") {
    val projectPlan = testRelation.select($"a", $"b")
    val orderByPlan = projectPlan.orderBy($"a".asc, $"b".desc)
    val projectPlanB = testRelationB.select($"d")
    val joinPlan = orderByPlan
      .join(projectPlanB, LeftOuter)
      .limit(10)
    val optimized = Optimize.execute(joinPlan.analyze)
    val correctAnswer = LocalLimit(10, projectPlan)
      .join(LocalLimit(10, projectPlanB), LeftOuter)
      .limit(10).analyze
    comparePlans(optimized, correctAnswer)
  }

  test("remove orderBy in right join clause event if there is an outer limit") {
    val projectPlan = testRelation.select($"a", $"b")
    val orderByPlan = projectPlan.orderBy($"a".asc, $"b".desc)
    val projectPlanB = testRelationB.select($"d")
    val joinPlan = orderByPlan
      .join(projectPlanB, RightOuter)
      .limit(10)
    val optimized = Optimize.execute(joinPlan.analyze)
    val noOrderByPlan = projectPlan
      .join(projectPlanB, RightOuter)
      .limit(10)
    val correctAnswer = PushDownOptimizer.execute(noOrderByPlan.analyze)
    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-33183: remove consecutive global sorts with the same ordering") {
    Seq(
      (testRelation.orderBy($"a".asc).orderBy($"a".asc), testRelation.orderBy($"a".asc)),
      (testRelation.orderBy($"a".asc, $"b".desc).orderBy($"a".asc), testRelation.orderBy($"a".asc))
    ).foreach { case (ordered, answer) =>
      val optimized = Optimize.execute(ordered.analyze)
      comparePlans(optimized, answer.analyze)
    }
  }

  test("SPARK-33183: remove consecutive local sorts with the same ordering") {
    val orderedPlan = testRelation.sortBy($"a".asc).sortBy($"a".asc).sortBy($"a".asc)
    val optimized = Optimize.execute(orderedPlan.analyze)
    val correctAnswer = testRelation.sortBy($"a".asc).analyze
    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-33183: remove consecutive local sorts with different ordering") {
    val orderedPlan = testRelation.sortBy($"b".asc).sortBy($"a".desc).sortBy($"a".asc)
    val optimized = Optimize.execute(orderedPlan.analyze)
    val correctAnswer = testRelation.sortBy($"a".asc).analyze
    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-33183: should keep global sort when child is a local sort with the same ordering") {
    val correctAnswer = testRelation.orderBy($"a".asc).analyze
    Seq(
      testRelation.sortBy($"a".asc).orderBy($"a".asc),
      testRelation.orderBy($"a".asc).sortBy($"a".asc).orderBy($"a".asc)
    ).foreach { ordered =>
      val optimized = Optimize.execute(ordered.analyze)
      comparePlans(optimized, correctAnswer)
    }
  }

  test("SPARK-39835: Fix EliminateSorts remove global sort below the local sort") {
    // global -> local
    val plan = testRelation.orderBy($"a".asc).sortBy($"c".asc).analyze
    val expect = RepartitionByExpression($"a".asc :: Nil, testRelation, None)
      .sortBy($"c".asc).analyze
    comparePlans(Optimize.execute(plan), expect)

    // global -> global -> local
    val plan2 = testRelation.orderBy($"a".asc).orderBy($"b".asc).sortBy($"c".asc).analyze
    val expected2 = RepartitionByExpression($"b".asc :: Nil, testRelation, None)
      .sortBy($"c".asc).analyze
    comparePlans(Optimize.execute(plan2), expected2)

    // local -> global -> local
    val plan3 = testRelation.sortBy($"a".asc).orderBy($"b".asc).sortBy($"c".asc).analyze
    val expected3 = RepartitionByExpression($"b".asc :: Nil, testRelation, None)
      .sortBy($"c".asc).analyze
    comparePlans(Optimize.execute(plan3), expected3)
  }

  test("SPARK-39867: Global limit should not inherit OrderPreservingUnaryNode") {
    val plan = testRelation.sortBy($"a".asc).limit(2).sortBy($"a".asc).analyze
    comparePlans(Optimize.execute(plan), plan)
  }

  private val range = Range(0, 12, 1, 3)
  private val rangeByA = RepartitionByExpression(Seq($"a".asc), testRelation, None)
  private val rangeByAB = RepartitionByExpression(Seq($"a".asc, $"b".asc), testRelation, None)
  private val explodeBC = Explode(CreateArray(Seq($"b", $"c")))
  // A window of the running count of `b` in the order of `b`, partitioned by `partitionSpec`.
  private def windowOf(partitionSpec: Seq[Expression]): LogicalPlan = testRelation.window(
    windowExpr(count($"b"), windowSpec(partitionSpec, Seq($"b".asc), UnspecifiedFrame))
      .as("w") :: Nil, partitionSpec, Seq($"b".asc))
  private val keylessWindow = windowOf(Nil)
  private val windowByA = windowOf(Seq($"a"))
  private val keylessAggregate = testRelation.groupBy()(count(Literal(1)).as("cnt"))
  private def metrics(plan: LogicalPlan): LogicalPlan =
    CollectMetrics("m", Seq(count(Literal(1)).as("cnt")), plan, 0L)
  private def halfSample(plan: LogicalPlan): LogicalPlan =
    plan.sample(0.0, 0.5, withReplacement = false, 1L)
  private val sortedByA = testRelation.orderBy($"a".asc)
  private val projectedRange = range.select($"id", $"id".as("x"), ($"id" % 3).as("p"))
  // `plan` sorted locally by `order`, with `order` for the sort above an offset of it.
  private def sortedBy(plan: LogicalPlan, order: SortOrder*): (LogicalPlan, Seq[SortOrder]) =
    plan.sortBy(order: _*) -> order

  // Inputs with an ordering across partitions, and the order of a sort above an offset of them.
  private val orderedAcrossPartitions: Seq[(LogicalPlan, Seq[SortOrder])] = Seq(
    sortedByA -> Seq($"a".asc), testRelation.orderBy($"a".desc) -> Seq($"a".desc),
    range -> Seq($"id".asc), Range(12, 0, -1, 3) -> Seq($"id".desc),
    // A local sort that the global sort satisfies, also by a prefix of its keys.
    sortedBy(sortedByA, $"a".asc),
    testRelation.orderBy($"a".asc, $"b".asc).sortBy($"a".asc) -> Seq($"a".asc),
    // A local sort by exact range keys, also extending them, behind a Project, also with aliases.
    sortedBy(rangeByA, $"a".asc, $"b".asc),
    sortedBy(range.select($"id", ($"id" % 3).as("b")), $"id".asc, $"b".asc),
    sortedBy(rangeByA, $"a".asc), sortedBy(rangeByA.select($"a", $"b"), $"a".asc),
    sortedBy(rangeByA.select($"a".as("x"), $"b"), $"x".asc),
    sortedBy(projectedRange, $"id".asc, $"p".asc), sortedBy(projectedRange, $"x".asc, $"p".asc),
    sortedBy(rangeByA.select($"a", $"a".as("x"), $"b"), $"a".asc, $"b".asc),
    sortedBy(rangeByA.select($"a", $"a".as("x"), $"b"), $"x".asc, $"b".asc),
    // A local sort by the keys of a global sort, behind a Project or a generator.
    sortedBy(sortedByA.select($"a", $"a".as("x"), $"b"), $"x".asc),
    sortedBy(sortedByA.generate(explodeBC, outputNames = Seq("e")), $"a".asc),
    // Order-preserving operators, a Project with an alias and an offset.
    sortedByA.where($"b" > 0) -> Seq($"a".asc), sortedByA.localLimit(5) -> Seq($"a".asc),
    sortedByA.subquery("t") -> Seq($"a".asc), sortedByA.offset(2) -> Seq($"a".asc),
    sortedByA.select($"a".as("x"), $"b") -> Seq($"x".asc),
    // A local sort of one partition, also through operators that keep it; an offset of rows, a
    // keyless aggregate or window return one, and an offset of 0 rows is planned as its child.
    sortedBy(testRelation.coalesce(1), $"b".asc), sortedBy(testRelation.repartition(1), $"b".asc),
    sortedBy(testRelation.distribute($"a")(1), $"b".asc),
    sortedBy(RepartitionByExpression(Seq($"a".asc), testRelation, Some(1)), $"b".asc),
    sortedBy(halfSample(testRelation.coalesce(1).select($"b", $"c").where($"c" > 0)), $"b".asc),
    sortedBy(testRelation.coalesce(1).generate(explodeBC, outputNames = Seq("e")), $"e".asc),
    sortedBy(Range(0, 12, 1, 1).select(($"id" % 3).as("p")), $"p".asc),
    sortedBy(testRelation.offset(2), $"b".asc), sortedBy(keylessAggregate, $"cnt".asc),
    sortedBy(testRelation.coalesce(1).offset(0), $"b".asc), sortedBy(keylessWindow, $"c".asc))

  // Inputs with an ordering only within each partition, and the order of a sort above an offset.
  private val orderedWithinPartitions: Seq[(LogicalPlan, Seq[SortOrder])] = Seq(
    sortedBy(testRelation, $"a".asc), sortedBy(testRelation.repartition(4), $"a".asc),
    // Sorted by a column that is not the range key, also next to two spellings of that key.
    sortedBy(range.select($"id", ($"id" % 3).as("p")), $"p".asc),
    sortedBy(projectedRange, $"p".asc, $"id".asc),
    sortedBy(testRelation.distribute($"a")(4), $"a".asc),
    sortedBy(halfSample(testRelation.distribute($"a")(4)), $"a".asc),
    // Not compatible with the range keys, also by the null ordering only (they put nulls first).
    sortedBy(rangeByA, $"b".asc), sortedBy(rangeByA, $"a".desc),
    sortedBy(rangeByA, $"a".asc_nullsLast), sortedBy(sortedByA, $"b".asc),
    // Extends range keys of which a Project does not output the last one.
    sortedBy(rangeByAB.select($"a", $"c"), $"a".asc, $"c".asc),
    // Across partitions only by a prefix of the range keys: no ordering rather than that prefix.
    rangeByAB.sortBy($"a".asc, $"c".asc) -> Seq($"a".asc),
    // Extends the keys of a global sort not directly under it, which can keep longer range keys.
    sortedBy(sortedByA.select($"a", $"a".as("x"), $"b"), $"a".asc, $"b".asc),
    sortedBy(sortedByA.select($"a", $"a".as("x"), $"b"), $"x".asc, $"b".asc),
    sortedBy(rangeByAB.orderBy($"a".asc).select($"a", $"c"), $"a".asc, $"c".asc),
    sortedBy(halfSample(sortedByA), $"a".asc, $"b".asc),
    sortedBy(sortedByA.sample(0.0, 2.0, withReplacement = true, 1L), $"a".asc, $"b".asc),
    sortedBy(metrics(sortedByA), $"a".asc, $"b".asc),
    sortedBy(metrics(rangeByAB.orderBy($"a".asc)), $"a".asc, $"c".asc),
    sortedBy(sortedByA.generate(explodeBC, outputNames = Seq("e")), $"a".asc, $"e".asc),
    // A limit (AQE can remove it), an offset of 0 rows of several partitions, a keyed window.
    sortedBy(testRelation.limit(5), $"a".asc),
    testRelation.sortBy($"a".asc).offset(2) -> Seq($"a".asc),
    sortedBy(testRelation.repartition(4).offset(0), $"a".asc), sortedBy(windowByA, $"c".asc))

  // Local sorts that extend the keys of a global sort directly under them: within each partition
  // only, until RemoveRedundantSorts turns the global sort into a range repartition by its keys.
  private val localSortsExtendingGlobalSorts: Seq[(LogicalPlan, Seq[SortOrder])] = Seq(
    sortedBy(sortedByA, $"a".asc, $"b".asc),
    sortedBy(rangeByAB.orderBy($"a".asc), $"a".asc, $"c".asc))

  // LocalLimit is an OrderPreservingUnaryNode, as Offset was, so it reports what Offset did.
  private def inheritedOrdering(child: LogicalPlan): Seq[SortOrder] =
    child.localLimit(1).outputOrdering

  // An offset of `child` reports its ordering, and only the sort by `order` above it is removed.
  private def checkReported(child: LogicalPlan, order: Seq[SortOrder]): Unit = {
    val analyzed = child.analyze
    assert(inheritedOrdering(analyzed).nonEmpty &&
      analyzed.offset(1).outputOrdering == inheritedOrdering(analyzed), analyzed)
    comparePlans(
      Optimize.execute(child.offset(1).sortBy(order: _*).analyze),
      Optimize.execute(child.offset(1).analyze))
  }

  // With the legacy flag, an offset reports the output ordering of its child as it is.
  private def checkLegacyReported(child: LogicalPlan, order: Seq[SortOrder]): Unit =
    withSQLConf(LEGACY_OFFSET_INHERITS_LOCAL_ORDERING.key -> "true") {
      checkReported(child, order)
      val analyzed = child.analyze
      assert(analyzed.offset(1).outputOrdering == analyzed.outputOrdering, analyzed)
    }

  private def checkSortStays(child: LogicalPlan, order: Seq[SortOrder]): Unit = {
    val optimized = Optimize.execute(child.offset(1).sortBy(order: _*).analyze)
    assert(cond(optimized) { case Sort(_, false, _: Offset, _) => true },
      s"The sort above the offset must stay:\n$optimized")
  }

  test("Offset.layout tells how the rows of a plan are laid out across partitions") {
    import Offset.{OnePartition, RangeKeys}
    val Seq(a, b, _) = testRelation.output
    def layoutOf(plan: LogicalPlan): Option[Offset.PartitionLayout] = Offset.layout(plan.analyze)
    // Each slice of a range holds the next consecutive values; a single slice is one partition.
    assert(range.partitionLayout.contains(RangeKeys(range.outputOrdering, exact = true)))
    assert(Range(0, 12, 1, 1).partitionLayout.contains(OnePartition))
    assert(testRelation.partitionLayout.isEmpty && layoutOf(testRelation).isEmpty)
    // Ascending range keys and whether exact: a global sort can keep longer keys, also under a
    // local sort; Projects and generators keep the keys up to the first one they do not output;
    // an offset of 0 rows, or of rows not a literal yet, has the layout of its child.
    Seq(
      sortedByA -> (Seq(a), false), sortedByA.sortBy($"a".asc, $"b".asc) -> (Seq(a), false),
      testRelation.orderBy($"a".asc, $"b".asc).sortBy($"a".asc) -> (Seq(a, b), false),
      sortedByA.select($"a", $"b").sortBy($"a".asc, $"b".asc) -> (Seq(a), false),
      rangeByAB -> (Seq(a, b), true), rangeByAB.select($"a", $"b", $"c") -> (Seq(a, b), true),
      rangeByAB.select($"a", $"c") -> (Seq(a), false),
      rangeByAB.generate(explodeBC, outputNames = Seq("e")) -> (Seq(a, b), true),
      rangeByAB.generate(explodeBC, unrequiredChildIndex = Seq(1), outputNames = Seq("e")) ->
        (Seq(a), false),
      rangeByAB.offset(0) -> (Seq(a, b), true), sortedByA.offset(0) -> (Seq(a), false),
      Offset(Literal(1) + Literal(1), rangeByAB) -> (Seq(a, b), true)
    ).foreach { case (plan, (keys, exact)) =>
      val layout = layoutOf(plan)
      assert(cond(layout) { case Some(RangeKeys(k, e)) =>
        k.forall(_.direction == Ascending) && k.map(_.child) == keys && e == exact
      }, s"Expected ascending range keys $keys, exact $exact, got $layout for\n$plan")
    }
    // One partition, also through operators that keep it; an offset, keyless aggregate or window.
    Seq(testRelation.coalesce(1), testRelation.repartition(1), testRelation.distribute($"a")(1),
      RepartitionByExpression(Seq($"a".asc), testRelation, Some(1)), testRelation.offset(2),
      testRelation.repartition(4).offset(2), keylessAggregate, keylessWindow,
      testRelation.coalesce(1).select($"b").where($"b" > 0).sortBy($"b".asc),
      testRelation.coalesce(1).generate(explodeBC, outputNames = Seq("e")),
      metrics(testRelation.coalesce(1)), testRelation.coalesce(1).offset(0)
    ).foreach(plan => assert(layoutOf(plan).contains(OnePartition), plan))
    // Unknown: several partitions, also behind an offset of 0 rows, a limit, which AQE can remove,
    // operators that move rows between partitions, and a Project or generator without the keys.
    Seq(testRelation.repartition(4), testRelation.repartition(4).offset(0),
      testRelation.distribute($"a")(4), testRelation.limit(5),
      testRelation.groupBy($"a")(count(Literal(1)).as("cnt")), windowByA,
      rangeByAB.union(rangeByAB), rangeByAB.select($"b", $"c"),
      rangeByAB.generate(explodeBC, unrequiredChildIndex = Seq(0), outputNames = Seq("e"))
    ).foreach(plan => assert(layoutOf(plan).isEmpty, plan))
  }

  test("Offset reports the ordering of its child when it holds across partitions") {
    // Also of an operator that lays out its own rows over an IN or correlated EXISTS subquery.
    (orderedAcrossPartitions ++ orderedAcrossPartitionsOverSubqueries).foreach {
      case (child, order) => checkReported(child, order)
    }
  }

  test("Offset does not report the ordering of its child when it holds within each partition") {
    orderedWithinPartitions.foreach { case (child, order) =>
      val analyzed = child.analyze
      assert(analyzed.offset(1).outputOrdering.isEmpty, analyzed)
      checkSortStays(child, order)
    }
    // A non-root offset reads its input through a single-partition shuffle in any block order.
    val plan = testRelation.sortBy($"a".asc).offset(1).sortBy($"a".asc).analyze
    comparePlans(Optimize.execute(plan), plan)
  }

  test("The legacy flag restores the ordering that Offset inherited from its child") {
    (orderedAcrossPartitions ++ orderedWithinPartitions ++ localSortsExtendingGlobalSorts)
      .foreach { case (child, order) => checkLegacyReported(child, order) }
  }

  test("An Offset of a local sort that extends a global sort reports its ordering only after " +
      "RemoveRedundantSorts turns the global sort into a range repartition, in the same run") {
    localSortsExtendingGlobalSorts.foreach { case (child, order) =>
      val analyzed = child.analyze
      val (localOrder, globalOrder, globalChild) = analyzed match {
        case Sort(local, false, Sort(global, true, grandChild, _), _) => (local, global, grandChild)
        case other => fail(s"Expected a local sort directly over a global sort:\n$other")
      }
      // The rule keeps the local sort, and makes the global sort a range repartition by its keys.
      val rewritten = RemoveRedundantSorts(analyzed)
      comparePlans(rewritten,
        Sort(localOrder, false, RepartitionByExpression(globalOrder, globalChild, None)))
      val a = analyzed.output.head
      def keysOf(plan: LogicalPlan): Option[(Seq[Expression], Boolean)] =
        Offset.layout(plan).collect { case Offset.RangeKeys(k, exact) => (k.map(_.child), exact) }
      // Each offset describes the plan it is given, whatever the excluded rules, also after they
      // change: before the rewrite the rows equal by the keys can be in several partitions.
      val beforeRewrite = Offset(Literal(1), analyzed)
      val afterRewrite = Offset(Literal(1), rewritten)
      Seq(true, false, true).foreach { excluded =>
        withSQLConf(
            OPTIMIZER_EXCLUDED_RULES.key -> (if (excluded) RemoveRedundantSorts.ruleName else "")) {
          withClue(s"RemoveRedundantSorts excluded $excluded: ") {
            assert(keysOf(analyzed).contains((Seq(a), false)), analyzed)
            assert(beforeRewrite.outputOrdering.isEmpty, analyzed)
            assert(keysOf(rewritten).contains((Seq(a), true)), rewritten)
            assert(inheritedOrdering(rewritten).nonEmpty &&
              afterRewrite.outputOrdering == inheritedOrdering(rewritten), rewritten)
          }
        }
      }
      // The rule rewrites the global sort before it removes redundant sorts, so in the same run.
      val withSortAbove = child.offset(1).sortBy(order: _*).analyze
      val optimized = Optimize.execute(withSortAbove)
      comparePlans(optimized, Optimize.execute(child.offset(1).analyze))
      assert(cond(optimized) {
        case Offset(_, Sort(_, false, _: RepartitionByExpression, _)) => true
      }, s"Expected the offset of a local sort over a range repartition at the root:\n$optimized")
      // Without the rule, the global sort and the sort above the offset stay.
      comparePlans(OptimizeWithoutRemoveRedundantSorts.execute(withSortAbove), withSortAbove)
    }
  }

  test("RemoveRedundantSorts turns a global sort into a range repartition only directly under a " +
      "local sort that it does not satisfy") {
    val withProject = sortedByA.select($"a", $"b")
    Seq(
      // A local sort that the global sort below it satisfies is removed; the global sort stays.
      testRelation.orderBy($"a".asc, $"b".asc).sortBy($"a".asc) ->
        testRelation.orderBy($"a".asc, $"b".asc),
      // Otherwise the local sort stays, and the global sort becomes a range repartition.
      sortedByA.sortBy($"a".asc, $"b".asc) -> rangeByA.sortBy($"a".asc, $"b".asc),
      sortedByA.sortBy($"b".asc) -> rangeByA.sortBy($"b".asc),
      // Nested pairs are decided each on its own.
      sortedByA.sortBy($"a".asc, $"b".asc).orderBy($"c".asc).sortBy($"c".asc, $"a".asc) ->
        RepartitionByExpression(Seq($"c".asc), rangeByA.sortBy($"a".asc, $"b".asc), None)
          .sortBy($"c".asc, $"a".asc),
      testRelation.orderBy($"b".asc, $"a".asc).sortBy($"b".asc).orderBy($"c".asc)
        .sortBy($"c".asc, $"a".asc) -> RepartitionByExpression(Seq($"c".asc),
          testRelation.orderBy($"b".asc, $"a".asc), None).sortBy($"c".asc, $"a".asc),
      // A Project between the sorts keeps the global sort, and the local sort unless satisfied.
      withProject.sortBy($"a".asc, $"b".asc) -> withProject.sortBy($"a".asc, $"b".asc),
      withProject.sortBy($"a".asc) -> withProject
    ).foreach { case (plan, expected) =>
      comparePlans(RemoveRedundantSorts(plan.analyze), expected.analyze)
    }
  }

  // The subqueries below read `subqueryInput`: RewritePredicateSubquery turns an IN or a correlated
  // EXISTS subquery of the ids of `range` into a join, but not a scalar subquery.
  private val subqueryInput = LocalRelation($"x".long)
  private def idInSubquery: Expression = $"id".in(ListQuery(subqueryInput.select($"x")))
  private def idExistsSubquery: Expression = Exists(subqueryInput.where($"x" === $"id"))
  private def maxXSubquery: Expression = ScalarSubquery(subqueryInput.groupBy()(max($"x")))
  private def aInSubquery: Expression = $"a".in(ListQuery(testRelationB.select($"d")))

  // Ordered across partitions only until RewritePredicateSubquery, after RemoveRedundantSorts,
  // turns a subquery of an operator that follows its child into a join, which can move rows.
  private val orderedUntilSubqueriesAreJoins: Seq[(LogicalPlan, Seq[SortOrder])] = Seq(
    range.where(idInSubquery) -> Seq($"id".asc), range.where(Not(idInSubquery)) -> Seq($"id".asc),
    range.where($"id" < 3L || idInSubquery) -> Seq($"id".asc),
    range.where(idExistsSubquery) -> Seq($"id".asc),
    range.where(Not(idExistsSubquery)) -> Seq($"id".asc),
    range.select($"id", idInSubquery.as("in")) -> Seq($"id".asc),
    // Also behind an aliasing Project, below a local sort, over a global sort, range or partition.
    range.where(idInSubquery).select($"id".as("y")) -> Seq($"y".asc),
    sortedBy(range.where(idInSubquery), $"id".asc), sortedByA.where(aInSubquery) -> Seq($"a".asc),
    sortedBy(rangeByA.where(aInSubquery), $"a".asc),
    sortedBy(testRelation.coalesce(1).where(aInSubquery), $"b".asc))

  // Operators that lay out their own rows above such a subquery, or a filter by a scalar subquery.
  private val orderedAcrossPartitionsOverSubqueries: Seq[(LogicalPlan, Seq[SortOrder])] = Seq(
    range.where(idInSubquery).orderBy($"id".asc) -> Seq($"id".asc),
    range.where(idExistsSubquery).orderBy($"id".desc) -> Seq($"id".desc),
    sortedBy(RepartitionByExpression(Seq($"id".asc), range.where(idInSubquery), None), $"id".asc),
    sortedBy(range.where(idInSubquery).coalesce(1), $"id".asc),
    sortedBy(range.where(idInSubquery).groupBy()(count(Literal(1)).as("cnt")), $"cnt".asc),
    range.where($"id" < maxXSubquery) -> Seq($"id".asc))

  test("Offset does not report an ordering that holds across partitions only until an IN or " +
      "correlated EXISTS subquery becomes a join") {
    orderedUntilSubqueriesAreJoins.foreach { case (child, order) =>
      val analyzed = child.analyze
      assert(Offset.layout(analyzed).isEmpty, analyzed)
      assert(analyzed.offset(1).outputOrdering.isEmpty, analyzed)
      checkSortStays(child, order)
      // With each IN and EXISTS subquery replaced by a literal, the ordering is reported.
      val withoutSubqueries = analyzed.transformAllExpressions {
        case _: InSubquery | _: Exists => Literal(true)
      }
      assert(Offset.layout(withoutSubqueries).nonEmpty, withoutSubqueries)
      checkReported(withoutSubqueries, order)
      checkLegacyReported(child, order)
    }
  }

  test("Offset does not follow the layout of its child through a local sort by an IN subquery") {
    // The local sort takes the analyzed IN subquery of a filter, which would become a join below.
    val idIn = range.where(idInSubquery).analyze.collectFirst { case f: Filter => f.condition }.get
    val id = range.output.head
    Seq(idIn -> false, (id < 6L) -> true).foreach { case (secondKey, reported) =>
      val offset = Offset(Literal(1), Sort(Seq(id.asc, secondKey.asc), global = false, range))
      assert(offset.outputOrdering.nonEmpty == reported, offset)
      val optimized = Optimize.execute(Sort(Seq(id.asc), global = false, offset))
      if (reported) {
        comparePlans(optimized, Optimize.execute(offset))
      } else {
        assert(cond(optimized) { case Sort(_, false, _: Offset, _) => true },
          s"The sort above the offset must stay:\n$optimized")
      }
    }
  }

  test("SPARK-40050: Remove Sort if there is a LocalLimit between Join and Sort") {
    val localLimitPlanA = LocalLimit(Literal(2), testRelation.orderBy($"a".asc))
    val localLimitPlanB = LocalLimit(Literal(2), testRelationB.orderBy($"d".asc))

    Seq(LeftOuter, RightOuter, Inner, Cross).foreach { joinType =>
      val joinPlan = localLimitPlanA.join(localLimitPlanB, joinType)
      val correctAnswer =
        LocalLimit(Literal(2), testRelation).join(LocalLimit(Literal(2), testRelationB), joinType)
      comparePlans(Optimize.execute(joinPlan.analyze), correctAnswer.analyze)
    }
  }

  test("SPARK-40050: Remove Sort if there is a LocalLimit between Aggregate and Sort") {
    val originalPlan =
      LocalLimit(Literal(2), testRelation.orderBy($"a".asc)).groupBy($"a")(min($"b"))
    val correctAnswer = LocalLimit(Literal(2), testRelation).groupBy($"a")(min($"b"))

    comparePlans(Optimize.execute(originalPlan.analyze), correctAnswer.analyze)
  }

  test("SPARK-40050: Remove Sort if there is a LocalLimit between Sort and Sort") {
    val originalPlan = LocalLimit(Literal(2), testRelation.orderBy($"a".asc)).orderBy($"b".asc)
    val correctAnswer = LocalLimit(Literal(2), testRelation).orderBy($"b".asc)

    comparePlans(Optimize.execute(originalPlan.analyze), correctAnswer.analyze)
  }

  test("SPARK-46378: Still remove Sort after converting Aggregate to Project") {
    val originalPlan = testRelation.orderBy($"a".asc)
      .groupBy($"a")($"a")
      .limit(1)

    val correctAnswer = testRelation.localLimit(1)
      .select($"a")
      .limit(1)

    comparePlans(Optimize.execute(originalPlan.analyze), correctAnswer.analyze)
  }
}
