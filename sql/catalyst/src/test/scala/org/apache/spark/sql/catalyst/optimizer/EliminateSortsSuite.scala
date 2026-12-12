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
import org.apache.spark.sql.internal.SQLConf.{CASE_SENSITIVE, ORDER_BY_ORDINAL}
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

  test("OFFSET output ordering: keep a local sort above OFFSET") {
    withSQLConf(CASE_SENSITIVE.key -> "true", ORDER_BY_ORDINAL.key -> "false") {
      val plan = testRelation.sortBy($"a".asc).offset(1).sortBy($"a".asc).analyze
      comparePlans(Optimize.execute(plan), plan)
    }
  }

  test("OFFSET output ordering: do not advertise the child's ordering") {
    withSQLConf(CASE_SENSITIVE.key -> "true", ORDER_BY_ORDINAL.key -> "false") {
      val offset = testRelation.sortBy($"a".asc).offset(1).analyze
      assert(offset.outputOrdering.isEmpty, s"Unexpected ordering: ${offset.outputOrdering}")
    }
  }

  test("OFFSET output ordering: preserve a global sort") {
    withSQLConf(CASE_SENSITIVE.key -> "true", ORDER_BY_ORDINAL.key -> "false") {
      val offset = testRelation.orderBy($"a".asc).offset(1).analyze
      assert(offset.children.head.outputOrdering.nonEmpty)
      assert(offset.outputOrdering == offset.children.head.outputOrdering)
      comparePlans(Optimize.execute(offset.sortBy($"a".asc).analyze), offset)
    }
  }

  for ((start, end, step) <- Seq((0L, 20L, 1L), (20L, 0L, -1L))) {
    test(s"OFFSET output ordering: preserve a range with step $step") {
      withSQLConf(CASE_SENSITIVE.key -> "true", ORDER_BY_ORDINAL.key -> "false") {
        val offset = Range(start, end, step, 4).offset(7).analyze
        val ordering = offset.children.head.outputOrdering
        assert(ordering.nonEmpty)
        assert(offset.outputOrdering == ordering)
        val order = if (step > 0) $"id".asc else $"id".desc
        comparePlans(Optimize.execute(offset.sortBy(order).analyze), offset)
      }
    }
  }

  test("OFFSET output ordering: preserve an alias of a global sort key") {
    withSQLConf(CASE_SENSITIVE.key -> "true", ORDER_BY_ORDINAL.key -> "false") {
      val offset = testRelation.orderBy($"a".desc).select($"a".as("x")).offset(5).analyze
      assert(offset.children.head.outputOrdering.nonEmpty)
      assert(offset.outputOrdering == offset.children.head.outputOrdering)
      comparePlans(Optimize.execute(offset.sortBy($"x".desc).analyze), offset)
    }
  }

  test("OFFSET output ordering: follow preserving nodes but stop at a local sort") {
    withSQLConf(CASE_SENSITIVE.key -> "true", ORDER_BY_ORDINAL.key -> "false") {
      val offset = testRelation.orderBy($"a".asc).where($"b" > 0)
        .localLimit(10).offset(1).offset(1).analyze
      val offsets = offset.collect { case o: Offset => o }
      assert(offsets.size == 2)
      assert(offsets.forall(o => o.outputOrdering.nonEmpty))
      val local = testRelation.orderBy($"a".asc).sortBy($"b".asc).offset(1).analyze
      assert(local.outputOrdering.isEmpty)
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
