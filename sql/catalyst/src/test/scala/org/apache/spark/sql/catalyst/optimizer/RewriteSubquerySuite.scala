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
import org.apache.spark.sql.catalyst.QueryPlanningTracker
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions.{Alias, Cast, CheckInvariant, Coalesce, Divide, EqualTo, EvalMode, Exists, Expression, If, InSubquery, IsNull, ListQuery, Literal, Not, NumericEvalContext, Or, PythonUDF, RaiseError}
import org.apache.spark.sql.catalyst.plans.{ExistenceJoin, LeftAnti, LeftOuter, LeftSemi, PlanTest}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, LocalRelation, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, LongType}


class RewriteSubquerySuite extends PlanTest {

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches =
      Batch("Column Pruning", FixedPoint(100), ColumnPruning) ::
      Batch("Rewrite Subquery", FixedPoint(1),
        RewritePredicateSubquery,
        ColumnPruning,
        CollapseProject,
        RemoveNoopOperators) :: Nil
  }

  test("Column pruning after rewriting predicate subquery") {
    val relation = LocalRelation($"a".int, $"b".int)
    val relInSubquery = LocalRelation($"x".int, $"y".int, $"z".int)

    val query = relation.where($"a".in(ListQuery(relInSubquery.select($"x")))).select($"a")

    val optimized = Optimize.execute(query.analyze)
    val correctAnswer = relation
      .select($"a")
      .join(relInSubquery.select($"x"), LeftSemi, Some($"a" === $"x"))
      .analyze

    comparePlans(optimized, correctAnswer)
  }

  test("NOT-IN subquery nested inside OR") {
    val relation1 = LocalRelation($"a".int, $"b".int)
    val relation2 = LocalRelation($"c".int, $"d".int)
    val exists = $"exists".boolean.notNull

    val query = relation1.where($"b" === 1
      || Not($"a".in(ListQuery(relation2.select($"c"))))).select($"a")
    val correctAnswer = relation1
      .join(relation2.select($"c"), ExistenceJoin(exists), Some($"a" === $"c"
        || IsNull($"a" === $"c")))
      .where($"b" === 1 || Not(exists))
      .select($"a")
      .analyze
    val optimized = Optimize.execute(query.analyze)

    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-58365: NOT-IN nested in OR deduplicates conflicting attrs on the join right side") {
    // Nesting the NOT-IN under an OR routes it through rewriteExistentialExprWithAttrs,
    // whose join condition must be built from the deduplicated subquery output. Build the
    // colliding-attribute plan directly: the analyzer's DeduplicateRelations would renew
    // the shared exprId before the optimizer runs, hiding the rule's behavior.
    val a = $"a".int
    val b = $"b".int
    val relation = LocalRelation(a, b)
    // The subquery reuses `a`, so its output conflicts with the outer plan by exprId.
    val subquery = relation.select(a)
    val query = Filter(
      Or(EqualTo(b, Literal(1)), Not(InSubquery(Seq(a), ListQuery(subquery, numCols = 1)))),
      relation)

    val optimized = Optimize.execute(query)

    val join = optimized.collectFirst { case j: Join => j }.get
    // dedupSubqueryOnSelfJoin aliases the conflicting attr to a fresh exprId, so the join
    // is duplicate-resolved regardless. The real check: the condition must reference that
    // deduplicated right-side attr. The pre-fix code zips against the stale pre-dedup
    // output, so the condition only touches the outer side and the right side dangles.
    assert(join.duplicateResolved)
    assert(join.condition.get.references.intersect(join.right.outputSet).nonEmpty,
      s"join condition ${join.condition.get} must reference the right child output " +
        s"${join.right.outputSet}")
  }

  test("SPARK-34598: Filters without subquery must not be modified by RewritePredicateSubquery") {
    val relation = LocalRelation($"a".int, $"b".int, $"c".int, $"d".int)
    val query = relation.where(($"a" === 1 || $"b" === 2)
      && ($"c" === 3 && $"d" === 4)).select($"a")
    val tracker = new QueryPlanningTracker
    Optimize.executeAndTrack(query.analyze, tracker)
    assert(tracker.rules(RewritePredicateSubquery.ruleName).numEffectiveInvocations == 0)
  }

  test("SPARK-50091: Don't put aggregate expression in join condition") {
    val relation1 = LocalRelation($"c1".int, $"c2".int, $"c3".int)
    val relation2 = LocalRelation($"col1".int, $"col2".int, $"col3".int)
    val plan = relation2.groupBy()(sum($"col2").in(ListQuery(relation1.select($"c3"))))
    val optimized = Optimize.execute(plan.analyze)
    val aggregate = relation2
      .select($"col2")
      .groupBy()(sum($"col2").as("_aggregateexpression"))
    val correctAnswer = aggregate
      .join(relation1.select(Cast($"c3", LongType).as("c3")),
        ExistenceJoin($"exists".boolean.withNullability(false)),
        Some($"_aggregateexpression" === $"c3"))
      .select($"exists".as("(sum(col2) IN (listquery()))")).analyze
    comparePlans(optimized, correctAnswer)
  }

  test("SPARK-57005: No None.get when correlated predicates are eliminated") {
    // When BooleanSimplification in PullupCorrelatedPredicates eliminates all correlated
    // predicates (e.g., FALSE AND correlated_pred -> FALSE), the Exists node ends up with
    // outerAttrs non-empty but joinCond empty. RewritePredicateSubquery must handle this.
    object OptimizeWithPullup extends RuleExecutor[LogicalPlan] {
      val batches =
        Batch("Pullup Correlated Expressions", Once,
          PullupCorrelatedPredicates) ::
        Batch("Rewrite Subquery", FixedPoint(1),
          RewritePredicateSubquery,
          PruneFilters,
          PropagateEmptyRelation,
          ColumnPruning,
          CollapseProject,
          RemoveNoopOperators) :: Nil
    }

    val outer = LocalRelation($"a".int, $"b".int)
    val inner = LocalRelation($"x".int, $"y".int)

    // NOT EXISTS with FALSE AND correlated_pred: subquery is always empty,
    // so NOT EXISTS is always true and the filter is eliminated.
    // Since outer is an empty LocalRelation, the result is also empty.
    val notExistsQuery = outer.where(
      Not(Exists(inner.where(Literal.FalseLiteral && $"a" === $"x")))).select($"a")
    val notExistsOptimized = OptimizeWithPullup.execute(notExistsQuery.analyze)
    val notExistsExpected = LocalRelation(notExistsQuery.analyze.output).analyze
    comparePlans(notExistsOptimized, notExistsExpected)

    // EXISTS with FALSE AND correlated_pred: subquery is always empty,
    // so EXISTS is always false and no rows pass the filter.
    val existsQuery = outer.where(
      Exists(inner.where(Literal.FalseLiteral && $"a" === $"x"))).select($"a")
    val existsOptimized = OptimizeWithPullup.execute(existsQuery.analyze)
    val existsExpected = LocalRelation(existsQuery.analyze.output).analyze
    comparePlans(existsOptimized, existsExpected)
  }

  test("SPARK-61444: keep the result on zero rows of an Aggregate that fails to evaluate") {
    def resultOnZeroRows(divisor: Expression): (Aggregate, Expression) = {
      val agg = LocalRelation($"v".int)
        .groupBy()((Literal(10) / divisor).as("d"))
        .analyze.asInstanceOf[Aggregate]
      (agg, RewriteCorrelatedScalarSubquery.evalAggregateOnZeroTups(agg)(
        agg.aggregateExpressions.head.exprId))
    }
    // 10 / 0 fails with DIVIDE_BY_ZERO in ANSI mode. The expression is kept without its Alias,
    // and tagged so that ConstantFolding does not evaluate it again. Only the result is tagged,
    // not the expression in the Aggregate, also when the result is a constant expression that
    // the rewrite does not copy.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      Seq(Coalesce(Seq(max($"v"), Literal(0))), Literal(0)).foreach { divisor =>
        val (agg, result) = resultOnZeroRows(divisor)
        assert(!result.isInstanceOf[Literal], result)
        assert(result.find(_.isInstanceOf[Alias]).isEmpty, result)
        assert(result.containsTag(ConstantFolding.FAILED_TO_EVALUATE), result)
        assert(agg.aggregateExpressions.head.collectFirst {
          case e if e.containsTag(ConstantFolding.FAILED_TO_EVALUATE) => e
        }.isEmpty, agg)
      }
    }
    // Without ANSI mode, it evaluates to null.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
      val (_, result) = resultOnZeroRows(Coalesce(Seq(max($"v"), Literal(0))))
      assert(result.isInstanceOf[Literal] && result.asInstanceOf[Literal].value == null, result)
    }
  }

  test("SPARK-61927: keep a throwable predicate above the join of a predicate subquery") {
    val relation = LocalRelation($"a".int, $"b".int)
    val relInSubquery = LocalRelation($"x".int)
    // A CHECK constraint fails on a violating row, so it must not see the rows that the subquery
    // removes.
    val check = CheckInvariant($"b" > 0, Seq("b" -> $"b"), "positive_b", "b > 0")

    val query = relation.where($"a".in(ListQuery(relInSubquery.select($"x"))) && check)
    val correctAnswer = relation.join(relInSubquery, LeftSemi, Some($"a" === $"x")).where(check)
    comparePlans(Optimize.execute(query.analyze), correctAnswer.analyze)
  }

  test("SPARK-61927: keep a throwable predicate below the join if it is not written last") {
    val relation = LocalRelation($"a".int, $"b".int)
    val relInSubquery = LocalRelation($"x".int)
    val inSubquery = $"a".in(ListQuery(relInSubquery.select($"x")))
    val check = CheckInvariant($"b" > 0, Seq("b" -> $"b"), "positive_b", "b > 0")

    // The subquery or the condition written after a throwable predicate must not be evaluated on
    // the rows that it removes, so it stays below the join in the written order.
    Seq(
      (check && inSubquery) -> check,
      (inSubquery && check && $"a" > 1) -> (check && $"a" > 1)).foreach {
      case (condition, belowJoin) =>
        val correctAnswer =
          relation.where(belowJoin).join(relInSubquery, LeftSemi, Some($"a" === $"x"))
        comparePlans(Optimize.execute(relation.where(condition).analyze), correctAnswer.analyze)
    }
  }

  test("SPARK-62515: keep a condition that can fail above the join of a predicate subquery " +
    "over a throwable condition of an inner join below") {
    // The division is built in ANSI mode, where it can fail. Over an inner join with a throwable
    // condition, a condition written after the subquery that can fail stays above the join of
    // the subquery, so it is not evaluated on the rows that the join removes. The ones that can
    // not fail and the ones written before the subquery go below it, as without such a join.
    val divide = Divide($"b", Literal(2), NumericEvalContext(EvalMode.ANSI)) > 1
    val throwing = If($"a" > 0, $"b" > $"d", IsNull(RaiseError(Literal("boom"))))
    val lower = LocalRelation($"a".int, $"b".int)
      .join(LocalRelation($"d".int), condition = Some(throwing))
    val relInSubquery = LocalRelation($"x".int)
    val inSubquery = $"a".in(ListQuery(relInSubquery.select($"x")))
    Seq(
      inSubquery -> lower.where($"b" > 1 && $"a" > 1)
        .join(relInSubquery, LeftSemi, Some($"a" === $"x")),
      Not(inSubquery) -> lower.where($"b" > 1 && $"a" > 1)
        .join(relInSubquery, LeftAnti, Some($"a" === $"x" || IsNull($"a" === $"x")))
    ).foreach { case (subquery, join) =>
      val query = lower.where($"b" > 1 && subquery && divide && $"a" > 1)
      comparePlans(Optimize.execute(query.analyze), join.where(divide).analyze)
    }

    // With two subqueries, the division stays above both joins, and a condition that can fail
    // written between them stays between them, so each one only sees the rows of the ones before.
    val otherSubquery = LocalRelation($"y".int)
    val secondIn = $"b".in(ListQuery(otherSubquery.select($"y")))
    val divideA = Divide($"a", Literal(2), NumericEvalContext(EvalMode.ANSI)) > 1
    val two = lower.where(inSubquery && divideA && secondIn && divide)
    comparePlans(Optimize.execute(two.analyze),
      lower.join(relInSubquery, LeftSemi, Some($"a" === $"x")).where(divideA)
        .join(otherSubquery, LeftSemi, Some($"b" === $"y")).where(divide).analyze)

    // Through the left outer join that a scalar subquery is rewritten to.
    val outer = lower.join(LocalRelation($"m".int), LeftOuter, Some($"a" === $"m"))
    comparePlans(Optimize.execute(outer.where(inSubquery && divide).analyze),
      outer.join(relInSubquery, LeftSemi, Some($"a" === $"x")).where(divide).analyze)

    // A Python UDF condition goes below the join of the subquery, as without such a join below.
    val udf = PythonUDF("pythonUDF", null, IntegerType, Seq($"b"),
      PythonEvalType.SQL_BATCHED_UDF, udfDeterministic = true) > 1
    comparePlans(Optimize.execute(lower.where(inSubquery && udf && divide).analyze),
      lower.where(udf).join(relInSubquery, LeftSemi, Some($"a" === $"x")).where(divide).analyze)
    // Also with a condition that can fail written before the subquery, which goes below it too.
    comparePlans(Optimize.execute(lower.where(divide && inSubquery && udf).analyze),
      lower.where(divide && udf).join(relInSubquery, LeftSemi, Some($"a" === $"x")).analyze)

    // Without such a join below, the division goes below the join of the subquery, as before.
    val relation = LocalRelation($"a".int, $"b".int)
    comparePlans(Optimize.execute(relation.where(inSubquery && divide).analyze),
      relation.where(divide).join(relInSubquery, LeftSemi, Some($"a" === $"x")).analyze)
  }
}
