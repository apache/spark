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
    val batches =
      Batch("Default", FixedPoint(10),
        FoldablePropagation,
        LimitPushDown) ::
      Batch("Eliminate Sorts", Once,
        EliminateSorts) ::
      Batch("Collapse Project", Once,
        CollapseProject) :: Nil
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

  test("Offset should not report an ordering that holds only within each partition") {
    // Like a global limit, a non-root offset reads its input through a single-partition shuffle
    // whose reader fetches the blocks in random order, so the outer local sort must stay.
    val plan = testRelation.sortBy($"a".asc).offset(1).sortBy($"a".asc).analyze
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

  // Inputs whose ordering holds across partitions, with the ordering of a sort above an offset of
  // them that this ordering satisfies.
  private val orderedAcrossPartitions: Seq[(LogicalPlan, Seq[SortOrder])] = Seq(
    testRelation.orderBy($"a".asc) -> Seq($"a".asc),
    testRelation.orderBy($"a".desc) -> Seq($"a".desc),
    range -> Seq($"id".asc),
    Range(12, 0, -1, 3) -> Seq($"id".desc),
    // A local sort satisfied by the global order, also on a prefix of its keys.
    testRelation.orderBy($"a".asc).sortBy($"a".asc) -> Seq($"a".asc),
    testRelation.orderBy($"a".asc, $"b".asc).sortBy($"a".asc) -> Seq($"a".asc),
    // A local sort whose keys extend those of a range repartition, which RemoveRedundantSorts turns
    // a global sort under such a local sort into, and of a range.
    rangeByA.sortBy($"a".asc, $"b".asc) -> Seq($"a".asc, $"b".asc),
    range.select($"id", ($"id" % 3).as("b")).sortBy($"id".asc, $"b".asc) ->
      Seq($"id".asc, $"b".asc),
    // A local sort over a range repartition, also behind a Project, with or without an alias.
    rangeByA.sortBy($"a".asc) -> Seq($"a".asc),
    rangeByA.select($"a", $"b").sortBy($"a".asc) -> Seq($"a".asc),
    rangeByA.select($"a".as("x"), $"b").sortBy($"x".asc) -> Seq($"x".asc),
    // A key that a Project outputs both as it is and under an alias, extended by a local sort
    // through either spelling.
    range.select($"id", $"id".as("x"), ($"id" % 3).as("p")).sortBy($"id".asc, $"p".asc) ->
      Seq($"id".asc, $"p".asc),
    range.select($"id", $"id".as("x"), ($"id" % 3).as("p")).sortBy($"x".asc, $"p".asc) ->
      Seq($"x".asc, $"p".asc),
    rangeByA.select($"a", $"a".as("x"), $"b").sortBy($"a".asc, $"b".asc) ->
      Seq($"a".asc, $"b".asc),
    rangeByA.select($"a", $"a".as("x"), $"b").sortBy($"x".asc, $"b".asc) ->
      Seq($"x".asc, $"b".asc),
    // A local sort by the keys of a global sort, behind a Project or a generator.
    testRelation.orderBy($"a".asc).select($"a", $"a".as("x"), $"b").sortBy($"x".asc) ->
      Seq($"x".asc),
    testRelation.orderBy($"a".asc).generate(explodeBC, outputNames = Seq("e"))
      .sortBy($"a".asc) -> Seq($"a".asc),
    // Through order-preserving operators, a Project with an alias and an offset.
    testRelation.orderBy($"a".asc).where($"b" > 0) -> Seq($"a".asc),
    testRelation.orderBy($"a".asc).localLimit(5) -> Seq($"a".asc),
    testRelation.orderBy($"a".asc).subquery("t") -> Seq($"a".asc),
    testRelation.orderBy($"a".asc).select($"a".as("x"), $"b") -> Seq($"x".asc),
    testRelation.orderBy($"a".asc).offset(2) -> Seq($"a".asc),
    // A local sort of one partition, also through operators that keep the rows in it.
    testRelation.coalesce(1).sortBy($"b".asc) -> Seq($"b".asc),
    testRelation.repartition(1).sortBy($"b".asc) -> Seq($"b".asc),
    testRelation.distribute($"a")(1).sortBy($"b".asc) -> Seq($"b".asc),
    RepartitionByExpression(Seq($"a".asc), testRelation, Some(1)).sortBy($"b".asc) ->
      Seq($"b".asc),
    testRelation.coalesce(1).select($"b", $"c").where($"c" > 0)
      .sample(0.0, 0.5, withReplacement = false, 1L).sortBy($"b".asc) -> Seq($"b".asc),
    testRelation.coalesce(1).generate(explodeBC, outputNames = Seq("e"))
      .sortBy($"e".asc) -> Seq($"e".asc),
    Range(0, 12, 1, 1).select(($"id" % 3).as("p")).sortBy($"p".asc) -> Seq($"p".asc),
    // An offset of a positive number of rows returns one partition. An offset of 0 rows is
    // planned as its child, here one partition.
    testRelation.offset(2).sortBy($"b".asc) -> Seq($"b".asc),
    testRelation.coalesce(1).offset(0).sortBy($"b".asc) -> Seq($"b".asc),
    // An aggregate without grouping keys and a window without partition keys read all the rows
    // of their child as one partition.
    keylessAggregate.sortBy($"cnt".asc) -> Seq($"cnt".asc),
    keylessWindow.sortBy($"c".asc) -> Seq($"c".asc))

  // Inputs whose ordering holds only within each partition, with the ordering of a sort above an
  // offset of them that this ordering satisfies.
  private val orderedWithinPartitions: Seq[(LogicalPlan, Seq[SortOrder])] = Seq(
    testRelation.sortBy($"a".asc) -> Seq($"a".asc),
    // Sorted by a column that is not the range key, also next to two spellings of that key.
    range.select($"id", ($"id" % 3).as("p")).sortBy($"p".asc) -> Seq($"p".asc),
    range.select($"id", $"id".as("x"), ($"id" % 3).as("p")).sortBy($"p".asc, $"id".asc) ->
      Seq($"p".asc, $"id".asc),
    testRelation.distribute($"a")(4).sortBy($"a".asc) -> Seq($"a".asc),
    testRelation.distribute($"a")(4).sample(0.0, 0.5, withReplacement = false, 1L)
      .sortBy($"a".asc) -> Seq($"a".asc),
    testRelation.repartition(4).sortBy($"a".asc) -> Seq($"a".asc),
    // Not compatible with the range keys, also by the null ordering only: the range keys put the
    // nulls first, in the first partitions.
    rangeByA.sortBy($"b".asc) -> Seq($"b".asc),
    rangeByA.sortBy($"a".desc) -> Seq($"a".desc),
    rangeByA.sortBy($"a".asc_nullsLast) -> Seq($"a".asc_nullsLast),
    testRelation.orderBy($"a".asc).sortBy($"b".asc) -> Seq($"b".asc),
    // Extends range keys of which a Project does not output the last one.
    rangeByAB.select($"a", $"c").sortBy($"a".asc, $"c".asc) -> Seq($"a".asc, $"c".asc),
    // Holds across the partitions only by its first key, a prefix of the range keys. The offset
    // reports no ordering rather than that leading part, so a sort by it above the offset stays.
    rangeByAB.sortBy($"a".asc, $"c".asc) -> Seq($"a".asc),
    // Extends the keys of a global sort that is not directly under the local sort. The global
    // sort can keep rows range partitioned by longer keys, so the rows that are equal by its keys
    // can be in several partitions.
    testRelation.orderBy($"a".asc).select($"a", $"a".as("x"), $"b")
      .sortBy($"a".asc, $"b".asc) -> Seq($"a".asc, $"b".asc),
    testRelation.orderBy($"a".asc).select($"a", $"a".as("x"), $"b")
      .sortBy($"x".asc, $"b".asc) -> Seq($"x".asc, $"b".asc),
    rangeByAB.orderBy($"a".asc).select($"a", $"c").sortBy($"a".asc, $"c".asc) ->
      Seq($"a".asc, $"c".asc),
    testRelation.orderBy($"a".asc).sample(0.0, 0.5, withReplacement = false, 1L)
      .sortBy($"a".asc, $"b".asc) -> Seq($"a".asc, $"b".asc),
    testRelation.orderBy($"a".asc).sample(0.0, 2.0, withReplacement = true, 1L)
      .sortBy($"a".asc, $"b".asc) -> Seq($"a".asc, $"b".asc),
    CollectMetrics("m", Seq(count(Literal(1)).as("cnt")), testRelation.orderBy($"a".asc), 0L)
      .sortBy($"a".asc, $"b".asc) -> Seq($"a".asc, $"b".asc),
    CollectMetrics("m", Seq(count(Literal(1)).as("cnt")), rangeByAB.orderBy($"a".asc), 0L)
      .sortBy($"a".asc, $"c".asc) -> Seq($"a".asc, $"c".asc),
    testRelation.orderBy($"a".asc).generate(explodeBC, outputNames = Seq("e"))
      .sortBy($"a".asc, $"e".asc) -> Seq($"a".asc, $"e".asc),
    // A limit returns one partition, but AQE can remove it at run time, when it keeps every row.
    testRelation.limit(5).sortBy($"a".asc) -> Seq($"a".asc),
    testRelation.sortBy($"a".asc).offset(2) -> Seq($"a".asc),
    // An offset of 0 rows is planned as its child, here several partitions.
    testRelation.repartition(4).offset(0).sortBy($"a".asc) -> Seq($"a".asc),
    // A window with partition keys reads its child clustered by them.
    windowByA.sortBy($"c".asc) -> Seq($"c".asc))

  // Local sorts whose keys extend those of a global sort directly under them, also when the global
  // sort reads rows range partitioned by longer keys, with the ordering of a sort above an offset
  // of them that this ordering satisfies. The global sort can keep the partitions of its child, so
  // the ordering holds only within each partition until RemoveRedundantSorts turns the global sort
  // into a range repartition by exactly its keys.
  private val localSortsExtendingGlobalSorts: Seq[(LogicalPlan, Seq[SortOrder])] = Seq(
    testRelation.orderBy($"a".asc).sortBy($"a".asc, $"b".asc) -> Seq($"a".asc, $"b".asc),
    rangeByAB.orderBy($"a".asc).sortBy($"a".asc, $"c".asc) -> Seq($"a".asc, $"c".asc))

  // LocalLimit is an OrderPreservingUnaryNode, as Offset was, so it reports what Offset did.
  private def inheritedOrdering(child: LogicalPlan): Seq[SortOrder] =
    child.localLimit(1).outputOrdering

  test("Offset.layout tells how the rows of a plan are laid out across partitions") {
    import Offset.{OnePartition, RangeKeys}
    val Seq(a, b, _) = testRelation.output
    // The expressions of the ascending range keys of `plan`, and whether they are exact.
    def keysOf(plan: LogicalPlan): Option[(Seq[Expression], Boolean)] =
      Offset.layout(plan.analyze) match {
        case Some(RangeKeys(keys, exact)) if keys.forall(_.direction == Ascending) =>
          Some((keys.map(_.child), exact))
        case other => fail(s"Expected ascending range keys, got $other for\n$plan")
      }
    def layoutOf(plan: LogicalPlan): Option[Offset.PartitionLayout] = Offset.layout(plan.analyze)

    // Each slice of a range holds the next consecutive values; a single slice is one partition.
    assert(range.partitionLayout.contains(RangeKeys(range.outputOrdering, exact = true)))
    assert(Range(0, 12, 1, 1).partitionLayout.contains(OnePartition))
    assert(testRelation.partitionLayout.isEmpty && layoutOf(testRelation).isEmpty)

    // A global sort can keep rows range partitioned by longer keys, also directly under a local
    // sort that it does not satisfy, until RemoveRedundantSorts turns it into a range repartition.
    assert(keysOf(testRelation.orderBy($"a".asc)).contains((Seq(a), false)))
    assert(keysOf(testRelation.orderBy($"a".asc).sortBy($"a".asc, $"b".asc))
      .contains((Seq(a), false)))
    assert(keysOf(testRelation.orderBy($"a".asc, $"b".asc).sortBy($"a".asc))
      .contains((Seq(a, b), false)))
    assert(keysOf(testRelation.orderBy($"a".asc).select($"a", $"b").sortBy($"a".asc, $"b".asc))
      .contains((Seq(a), false)))
    assert(keysOf(rangeByAB).contains((Seq(a, b), true)))
    // Projections and generators keep the keys up to the first one they do not output.
    assert(keysOf(rangeByAB.select($"a", $"b", $"c")).contains((Seq(a, b), true)))
    assert(keysOf(rangeByAB.select($"a", $"c")).contains((Seq(a), false)))
    assert(layoutOf(rangeByAB.select($"b", $"c")).isEmpty)
    assert(keysOf(rangeByAB.generate(explodeBC, outputNames = Seq("e")))
      .contains((Seq(a, b), true)))
    assert(keysOf(rangeByAB.generate(explodeBC, unrequiredChildIndex = Seq(1),
      outputNames = Seq("e"))).contains((Seq(a), false)))
    assert(layoutOf(rangeByAB.generate(explodeBC, unrequiredChildIndex = Seq(0),
      outputNames = Seq("e"))).isEmpty)

    // One partition, also through the operators that keep the rows in it. An offset of a positive
    // number of rows, an aggregate without grouping keys and a window without partition keys
    // return one partition.
    Seq(
      testRelation.coalesce(1),
      testRelation.repartition(1),
      testRelation.distribute($"a")(1),
      RepartitionByExpression(Seq($"a".asc), testRelation, Some(1)),
      testRelation.offset(2),
      testRelation.repartition(4).offset(2),
      keylessAggregate,
      keylessWindow,
      testRelation.coalesce(1).select($"b").where($"b" > 0).sortBy($"b".asc),
      testRelation.coalesce(1).generate(explodeBC, outputNames = Seq("e")),
      CollectMetrics("m", Seq(count(Literal(1)).as("cnt")), testRelation.coalesce(1), 0L)
    ).foreach { plan =>
      assert(layoutOf(plan).contains(OnePartition), plan)
    }

    // An offset of 0 rows is planned as its child, so it has the layout of its child, and so has
    // an offset whose number of rows is not a literal yet.
    assert(keysOf(rangeByAB.offset(0)).contains((Seq(a, b), true)))
    assert(keysOf(testRelation.orderBy($"a".asc).offset(0)).contains((Seq(a), false)))
    assert(layoutOf(testRelation.coalesce(1).offset(0)).contains(OnePartition))
    assert(keysOf(Offset(Literal(1) + Literal(1), rangeByAB)).contains((Seq(a, b), true)))

    // Unknown: several partitions, also behind an offset of 0 rows, a limit, which adaptive
    // execution can remove at run time, and operators that move rows between partitions.
    Seq(
      testRelation.repartition(4),
      testRelation.repartition(4).offset(0),
      testRelation.distribute($"a")(4),
      testRelation.limit(5),
      testRelation.groupBy($"a")(count(Literal(1)).as("cnt")),
      windowByA,
      rangeByAB.union(rangeByAB)
    ).foreach { plan =>
      assert(layoutOf(plan).isEmpty, plan)
    }
  }

  test("Offset reports the ordering of its child when it holds across partitions") {
    orderedAcrossPartitions.foreach { case (child, order) =>
      val analyzed = child.analyze
      assert(inheritedOrdering(analyzed).nonEmpty &&
        analyzed.offset(1).outputOrdering == inheritedOrdering(analyzed), analyzed)
      // The sort above the offset is removed, and nothing else changes.
      comparePlans(
        Optimize.execute(child.offset(1).sortBy(order: _*).analyze),
        Optimize.execute(child.offset(1).analyze))
    }
  }

  test("Offset does not report the ordering of its child when it holds within each partition") {
    orderedWithinPartitions.foreach { case (child, order) =>
      val analyzed = child.analyze
      assert(analyzed.offset(1).outputOrdering.isEmpty, analyzed)
      val optimized = Optimize.execute(child.offset(1).sortBy(order: _*).analyze)
      assert(optimized match {
        case Sort(_, false, _: Offset, _) => true
        case _ => false
      }, s"The sort above the offset must stay:\n$optimized")
    }
  }

  test("The legacy flag restores the ordering that Offset inherited from its child") {
    withSQLConf(LEGACY_OFFSET_INHERITS_LOCAL_ORDERING.key -> "true") {
      val inputs =
        orderedAcrossPartitions ++ orderedWithinPartitions ++ localSortsExtendingGlobalSorts
      inputs.foreach { case (child, order) =>
        val analyzed = child.analyze
        // That is the output ordering of the child as it is.
        assert(inheritedOrdering(analyzed).nonEmpty &&
          analyzed.offset(1).outputOrdering == inheritedOrdering(analyzed) &&
          analyzed.offset(1).outputOrdering == analyzed.outputOrdering, analyzed)
        comparePlans(
          Optimize.execute(child.offset(1).sortBy(order: _*).analyze),
          Optimize.execute(child.offset(1).analyze))
      }
    }
  }

  private def withRemoveRedundantSortsExcluded[T](excluded: Boolean)(f: => T): T =
    withSQLConf(OPTIMIZER_EXCLUDED_RULES.key ->
      (if (excluded) RemoveRedundantSorts.ruleName else ""))(f)

  test("An Offset of a local sort that extends a global sort reports its ordering only after " +
      "RemoveRedundantSorts turns the global sort into a range repartition") {
    localSortsExtendingGlobalSorts.foreach { case (child, _) =>
      val analyzed = child.analyze
      val (localOrder, globalOrder, globalChild) = analyzed match {
        case Sort(local, false, Sort(global, true, grandChild, _), _) =>
          (local, global, grandChild)
        case other => fail(s"Expected a local sort directly over a global sort:\n$other")
      }
      // The rule keeps the local sort and turns the global sort into a range repartition by
      // exactly its keys.
      val rewritten = RemoveRedundantSorts(analyzed)
      comparePlans(rewritten,
        Sort(localOrder, false, RepartitionByExpression(globalOrder, globalChild, None)))
      val a = analyzed.output.head
      def keysOf(plan: LogicalPlan): Option[(Seq[Expression], Boolean)] =
        Offset.layout(plan).collect { case Offset.RangeKeys(keys, exact) =>
          (keys.map(_.child), exact)
        }
      // Each offset answers the same while the rule is excluded and while it is not, also when it
      // is asked again after the excluded rules change: it describes the plan that it is given.
      val beforeRewrite = Offset(Literal(1), analyzed)
      val afterRewrite = Offset(Literal(1), rewritten)
      Seq(true, false, true).foreach { excluded =>
        withRemoveRedundantSortsExcluded(excluded) {
          withClue(s"RemoveRedundantSorts excluded $excluded: ") {
            // Before the rewrite, the global sort can keep the partitions of its child, which can
            // be range partitioned by longer keys, so the rows that are equal by its keys can be
            // in several partitions, and the local sort sorts each partition only.
            assert(keysOf(analyzed).contains((Seq(a), false)), analyzed)
            assert(beforeRewrite.outputOrdering.isEmpty, analyzed)
            // After it, the rows that are equal by the keys share a partition.
            assert(keysOf(rewritten).contains((Seq(a), true)), rewritten)
            assert(inheritedOrdering(rewritten).nonEmpty &&
              afterRewrite.outputOrdering == inheritedOrdering(rewritten), rewritten)
          }
        }
      }
    }
  }

  test("RemoveRedundantSorts removes a sort above an Offset of a local sort that extends a " +
      "global sort in the same run") {
    localSortsExtendingGlobalSorts.foreach { case (child, order) =>
      val withSortAbove = child.offset(1).sortBy(order: _*).analyze
      // The rule turns the global sort into a range repartition before it removes the sorts that
      // it finds redundant, so in its one run it finds the sort above the offset redundant.
      val optimized = Optimize.execute(withSortAbove)
      comparePlans(optimized, Optimize.execute(child.offset(1).analyze))
      assert(optimized match {
        case Offset(_, Sort(_, false, _: RepartitionByExpression, _)) => true
        case _ => false
      }, s"Expected the offset of a local sort over a range repartition at the root:\n$optimized")
      // Without the rule, the global sort and the sort above the offset stay.
      comparePlans(OptimizeWithoutRemoveRedundantSorts.execute(withSortAbove), withSortAbove)
    }
  }

  test("RemoveRedundantSorts turns a global sort into a range repartition only directly under a " +
      "local sort that it does not satisfy") {
    def removeRedundantSorts(plan: LogicalPlan): LogicalPlan = RemoveRedundantSorts(plan.analyze)
    // A local sort that the global sort below it satisfies is removed, and the global sort stays.
    comparePlans(
      removeRedundantSorts(testRelation.orderBy($"a".asc, $"b".asc).sortBy($"a".asc)),
      testRelation.orderBy($"a".asc, $"b".asc).analyze)
    // A local sort that the global sort below it does not satisfy stays, and the global sort
    // becomes a range repartition by its keys.
    comparePlans(
      removeRedundantSorts(testRelation.orderBy($"a".asc).sortBy($"a".asc, $"b".asc)),
      rangeByA.sortBy($"a".asc, $"b".asc).analyze)
    comparePlans(
      removeRedundantSorts(testRelation.orderBy($"a".asc).sortBy($"b".asc)),
      rangeByA.sortBy($"b".asc).analyze)
    // Nested pairs are decided each on its own.
    comparePlans(
      removeRedundantSorts(testRelation.orderBy($"a".asc).sortBy($"a".asc, $"b".asc)
        .orderBy($"c".asc).sortBy($"c".asc, $"a".asc)),
      RepartitionByExpression(Seq($"c".asc), rangeByA.sortBy($"a".asc, $"b".asc), None)
        .sortBy($"c".asc, $"a".asc).analyze)
    comparePlans(
      removeRedundantSorts(testRelation.orderBy($"b".asc, $"a".asc).sortBy($"b".asc)
        .orderBy($"c".asc).sortBy($"c".asc, $"a".asc)),
      RepartitionByExpression(Seq($"c".asc), testRelation.orderBy($"b".asc, $"a".asc), None)
        .sortBy($"c".asc, $"a".asc).analyze)
    // A Project between the sorts keeps the global sort. The local sort stays too, as the Project
    // reports the ordering of the global sort, which does not satisfy it.
    val withProject =
      testRelation.orderBy($"a".asc).select($"a", $"b").sortBy($"a".asc, $"b".asc)
    comparePlans(removeRedundantSorts(withProject), withProject.analyze)
    // A local sort above a Project of a global sort that satisfies it is removed.
    comparePlans(
      removeRedundantSorts(testRelation.orderBy($"a".asc).select($"a", $"b").sortBy($"a".asc)),
      testRelation.orderBy($"a".asc).select($"a", $"b").analyze)
  }

  // A relation that the subqueries below read: an IN and a correlated EXISTS subquery of the ids of
  // `range`, which RewritePredicateSubquery turns into joins, and a scalar subquery, which it does
  // not. An IN subquery of the column `a` of `testRelation` reads `testRelationB`.
  private val subqueryInput = LocalRelation($"x".long)
  private def idInSubquery: Expression = $"id".in(ListQuery(subqueryInput.select($"x")))
  private def idExistsSubquery: Expression = Exists(subqueryInput.where($"x" === $"id"))
  private def maxXSubquery: Expression = ScalarSubquery(subqueryInput.groupBy()(max($"x")))
  private def aInSubquery: Expression = $"a".in(ListQuery(testRelationB.select($"d")))

  // Inputs whose ordering holds across partitions only until RewritePredicateSubquery, which runs
  // after RemoveRedundantSorts, turns an IN or correlated EXISTS subquery of an operator in them
  // that follows the layout of its child into a join that replaces that operator or sits below it,
  // with the ordering of a sort above an offset of them that this ordering satisfies. The planning
  // of the join can move the rows between partitions.
  private val orderedUntilSubqueriesAreJoins: Seq[(LogicalPlan, Seq[SortOrder])] = Seq(
    range.where(idInSubquery) -> Seq($"id".asc),
    range.where(Not(idInSubquery)) -> Seq($"id".asc),
    range.where($"id" < 3L || idInSubquery) -> Seq($"id".asc),
    range.where(idExistsSubquery) -> Seq($"id".asc),
    range.where(Not(idExistsSubquery)) -> Seq($"id".asc),
    range.select($"id", idInSubquery.as("in")) -> Seq($"id".asc),
    // Also behind a Project with an alias and below a local sort, and over operators that lay out
    // their own rows, whose layout the join does not keep.
    range.where(idInSubquery).select($"id".as("y")) -> Seq($"y".asc),
    range.where(idInSubquery).sortBy($"id".asc) -> Seq($"id".asc),
    testRelation.orderBy($"a".asc).where(aInSubquery) -> Seq($"a".asc),
    rangeByA.where(aInSubquery).sortBy($"a".asc) -> Seq($"a".asc),
    testRelation.coalesce(1).where(aInSubquery).sortBy($"b".asc) -> Seq($"b".asc))

  // Inputs whose IN or correlated EXISTS subqueries sit below an operator that lays out its own
  // rows, which stays above the joins that they become, or whose filter has a scalar subquery,
  // with the ordering of a sort above an offset of them that their ordering satisfies.
  private val orderedAcrossPartitionsOverSubqueries: Seq[(LogicalPlan, Seq[SortOrder])] = Seq(
    range.where(idInSubquery).orderBy($"id".asc) -> Seq($"id".asc),
    range.where(idExistsSubquery).orderBy($"id".desc) -> Seq($"id".desc),
    RepartitionByExpression(Seq($"id".asc), range.where(idInSubquery), None)
      .sortBy($"id".asc) -> Seq($"id".asc),
    range.where(idInSubquery).coalesce(1).sortBy($"id".asc) -> Seq($"id".asc),
    range.where(idInSubquery).groupBy()(count(Literal(1)).as("cnt"))
      .sortBy($"cnt".asc) -> Seq($"cnt".asc),
    range.where($"id" < maxXSubquery) -> Seq($"id".asc))

  // `plan` with each of its IN and EXISTS subqueries replaced by a literal.
  private def withoutPredicateSubqueries(plan: LogicalPlan): LogicalPlan =
    plan.transformAllExpressions {
      case _: InSubquery | _: Exists => Literal(true)
    }

  test("Offset does not report an ordering that holds across partitions only until an IN or " +
      "correlated EXISTS subquery becomes a join") {
    orderedUntilSubqueriesAreJoins.foreach { case (child, order) =>
      val analyzed = child.analyze
      assert(Offset.layout(analyzed).isEmpty, analyzed)
      assert(analyzed.offset(1).outputOrdering.isEmpty, analyzed)
      val optimized = Optimize.execute(child.offset(1).sortBy(order: _*).analyze)
      assert(optimized match {
        case Sort(_, false, _: Offset, _) => true
        case _ => false
      }, s"The sort above the offset must stay:\n$optimized")
      // Without the subqueries, the offset reports the ordering, and the sort above it is removed.
      val withoutSubqueries = withoutPredicateSubqueries(analyzed)
      assert(Offset.layout(withoutSubqueries).nonEmpty, withoutSubqueries)
      assert(inheritedOrdering(withoutSubqueries).nonEmpty &&
        withoutSubqueries.offset(1).outputOrdering == inheritedOrdering(withoutSubqueries),
        withoutSubqueries)
      comparePlans(
        Optimize.execute(withoutSubqueries.offset(1).sortBy(order: _*).analyze),
        Optimize.execute(withoutSubqueries.offset(1).analyze))
      // The legacy flag restores the ordering that the offset inherited from its child.
      withSQLConf(LEGACY_OFFSET_INHERITS_LOCAL_ORDERING.key -> "true") {
        assert(analyzed.outputOrdering.nonEmpty &&
          analyzed.offset(1).outputOrdering == analyzed.outputOrdering, analyzed)
        comparePlans(
          Optimize.execute(child.offset(1).sortBy(order: _*).analyze),
          Optimize.execute(child.offset(1).analyze))
      }
    }
  }

  test("Offset does not follow the layout of its child through a local sort by an IN subquery") {
    // Analysis allows an IN subquery only in a filter, a projection, an aggregate, a window, a join
    // or a command that supports subqueries, so the local sort takes the analyzed subquery of a
    // filter. Its ordering extends the exact range keys of the range, but RewritePredicateSubquery
    // would put a join below it.
    val idIn = range.where(idInSubquery).analyze.collectFirst { case f: Filter => f.condition }.get
    val id = range.output.head
    Seq(idIn -> false, (id < 6L) -> true).foreach { case (secondKey, reported) =>
      val offset = Offset(Literal(1), Sort(Seq(id.asc, secondKey.asc), global = false, range))
      assert(offset.outputOrdering.nonEmpty == reported, offset)
      val optimized = Optimize.execute(Sort(Seq(id.asc), global = false, offset))
      if (reported) {
        comparePlans(optimized, Optimize.execute(offset))
      } else {
        assert(optimized match {
          case Sort(_, false, _: Offset, _) => true
          case _ => false
        }, s"The sort above the offset must stay:\n$optimized")
      }
    }
  }

  test("Offset reports the ordering of an operator that lays out its own rows over an IN or " +
      "correlated EXISTS subquery") {
    orderedAcrossPartitionsOverSubqueries.foreach { case (child, order) =>
      val analyzed = child.analyze
      assert(inheritedOrdering(analyzed).nonEmpty &&
        analyzed.offset(1).outputOrdering == inheritedOrdering(analyzed), analyzed)
      // The sort above the offset is removed, and nothing else changes.
      comparePlans(
        Optimize.execute(child.offset(1).sortBy(order: _*).analyze),
        Optimize.execute(child.offset(1).analyze))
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
