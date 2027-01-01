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

import org.apache.spark.sql.catalyst.QueryPlanningTracker
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions.{Alias, And, AttributeReference, Cast, CheckInvariant, Coalesce, EqualTo, Exists, Expression, GreaterThan, InSubquery, IsNull, ListQuery, Literal, Not, Or}
import org.apache.spark.sql.catalyst.plans.{ExistenceJoin, LeftSemi, PlanTest}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, LocalRelation, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, Origin, TreeNodeTag}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.LongType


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

  test("SPARK-59351: nested subquery of an EXISTS whose plan shares attributes with the outer " +
    "plan") {
    // The EXISTS arms and the IN arms route the nested subquery against the plan that
    // deduplicateSubqueryPlan has separated from the outer plan. A self-join can leave an ExprId
    // shared between the two plans for the optimizer (SPARK-21835), and the analyzer is not
    // involved here, so build that state directly: `a` is the same attribute in the outer and in
    // the subquery plan.
    val a = $"a".int
    val b = $"b".int
    val col1 = $"col1".int
    val outer = LocalRelation(a, b)
    val sub = LocalRelation(a)
    val nested = LocalRelation(col1)
    assert(outer.outputSet.intersect(sub.outputSet).nonEmpty,
      "the two plans must share an attribute for this test to mean anything")

    // The nested subquery references `a`, which only the subquery plan is meant to give it, and
    // is correlated to it, so it must be rewritten against the subquery plan. Attributing `a` to
    // the outer plan instead would leave it in the semi join condition.
    val nestedInSubquery = InSubquery(
      Seq(a),
      ListQuery(nested.select(col1), outerAttrs = Seq(a), joinCond = Seq(EqualTo(col1, a))))
    val query = Filter(
      Exists(sub, outerAttrs = Seq(b), joinCond = Seq(Or(EqualTo(b, a), nestedInSubquery))),
      outer)

    // Only `b` is an outer reference of the EXISTS, so the condition's `a` is the subquery plan's,
    // which is aliased apart from the outer plan's, and the nested subquery is rewritten against
    // that plan. Before SPARK-63513 the conflict check of dedupSubqueryOnSelfJoin rejected this.
    val optimized = Optimize.execute(query)
    assert(optimized.resolved, optimized)
    val join = optimized.collectFirst { case j: Join if j.joinType == LeftSemi => j }.get
    assert(join.duplicateResolved, join)
    assert(!join.condition.get.references.contains(a), join)
    assert(!join.condition.get.exists(_.isInstanceOf[InSubquery]), join)
  }

  test("SPARK-63513: a predicate subquery whose plan shares an attribute with the outer plan") {
    // Built directly, since the analyzer separates the ExprIds of the two plans: `a` is the same
    // attribute in the outer and in the subquery plan. A shared attribute the hoisted condition
    // mentions is the outer plan's when the subquery's outer references name it, and the
    // subquery plan's otherwise. The subquery plan's `a` is aliased, so after the rewrite the
    // condition mentions `a` itself exactly when it is the outer plan's.
    val a = $"a".int
    val b = $"b".int
    val c = $"c".int
    val outer = LocalRelation(a, b)
    val sub = LocalRelation(a, c)
    def exists(outerAttrs: Seq[Expression], cond: Expression): Expression =
      Exists(sub, outerAttrs, joinCond = Seq(cond))
    def in(outerAttrs: Seq[Expression], cond: Expression): Expression =
      InSubquery(Seq(b), ListQuery(sub.select(a, c), outerAttrs, numCols = 1, joinCond = Seq(cond)))
    // Each predicate with whether the `a` its condition mentions is the outer plan's.
    val predicates = Seq(
      exists(Seq(a), EqualTo(c, a)) -> true,
      exists(Seq(b), EqualTo(b, a)) -> false,
      in(Seq(a), EqualTo(c, a)) -> true,
      in(Seq(b), GreaterThan(b, a)) -> false)
    // As a Filter conjunct, under a NOT, and nested in an OR, which reach every arm that builds
    // a join for the subquery.
    val wrappers = Seq[Expression => Expression](
      identity,
      Not(_),
      Or(EqualTo(b, Literal(1)), _),
      p => Or(EqualTo(b, Literal(1)), Not(p)))
    for ((predicate, outerA) <- predicates; wrap <- wrappers) {
      val query = Filter(wrap(predicate), outer)
      val optimized = Optimize.execute(query)
      assert(optimized.resolved, optimized)
      val join = optimized.collectFirst { case j: Join => j }.get
      assert(join.duplicateResolved, join)
      val references = join.condition.get.references
      assert(references.subsetOf(join.left.outputSet ++ join.right.outputSet), join)
      assert(references.contains(a) == outerA, join)
    }
  }

  test("SPARK-59351: the rewrite keeps the origin and the tags of the sub-query it replaces") {
    // The rewrite of a nested existential sub-query builds its replacement by hand rather than
    // through TreeNode.transformDownWithPruning, so it has to reproduce what that does: apply the
    // rule under the origin of the node being replaced and copy its tags. Without this a runtime
    // error raised from the rewritten condition quotes the enclosing operator instead of the
    // sub-query fragment, which no result or plan assertion would notice.
    val outer = LocalRelation($"a".int)
    val inner = LocalRelation($"x".int)
    val tag = TreeNodeTag[String]("SPARK-59351")
    val origin = Origin(line = Some(42), startPosition = Some(7))
    val a = outer.output.head
    val x = inner.output.head
    // Correlated, so that the rule's unary node handler picks the projection up at all.
    val exists = CurrentOrigin.withOrigin(origin) {
      Exists(inner, outerAttrs = Seq(a), joinCond = Seq(EqualTo(a, x)))
    }
    exists.setTagValue(tag, "kept")

    // An Exists outside a Filter goes through the unary node handler, which is the path that
    // builds the replacement by hand.
    val rewritten = RewritePredicateSubquery(Project(Seq(Alias(exists, "e")()), outer))
    val replacements = rewritten.expressions.flatMap(_.collect {
      case attr: AttributeReference if attr.name == "exists" => attr
    })
    assert(replacements.size == 1, s"expected one exists attribute in\n$rewritten")
    assert(replacements.head.origin == origin,
      s"the replacement must carry the sub-query's origin, got ${replacements.head.origin}")
    assert(replacements.head.getTagValue(tag).contains("kept"),
      "the replacement must carry the sub-query's tags")
  }

  test("SPARK-59351: the rewrite keeps the origin on the conditions it synthesizes for IN") {
    // The Exists arm above only has to keep the origin on its `exists` attribute, since its join
    // condition is the one the pull-up hoisted and is reused as it is. The IN arms synthesize the
    // comparison against the sub-query output, and NOT IN also synthesizes the null-aware wrapper
    // and combines both with the hoisted condition. Those nodes end up in the join condition, so a
    // runtime failure evaluating one of them reports their origin, and nothing else asserts it.
    val outer = LocalRelation($"a".int)
    val inner = LocalRelation($"x".int)
    val origin = Origin(line = Some(42), startPosition = Some(7))
    // A distinct origin for the hoisted condition, which the rewrite reuses rather than builds,
    // and must therefore leave alone.
    val hoistedOrigin = Origin(line = Some(7), startPosition = Some(42))
    val a = outer.output.head
    val x = inner.output.head

    // Returns the condition of the existence join the sub-query was rewritten into.
    def joinCondOf(expr: Expression): Expression = {
      val rewritten = RewritePredicateSubquery(Project(Seq(Alias(expr, "e")()), outer))
      val joins = rewritten.collect {
        case j: Join if j.joinType.isInstanceOf[ExistenceJoin] => j
      }
      assert(joins.size == 1, s"expected one existence join in\n$rewritten")
      joins.head.condition.getOrElse(
        fail(s"the existence join must have a condition in\n$rewritten"))
    }

    // Positive IN, uncorrelated: the condition is exactly the synthesized comparison.
    val in = CurrentOrigin.withOrigin(origin)(InSubquery(Seq(a), ListQuery(inner)))
    joinCondOf(in) match {
      case cond @ EqualTo(_, _) => assert(cond.origin == origin,
        s"the synthesized comparison must carry the sub-query's origin, got ${cond.origin}")
      case other => fail(s"unexpected condition for a positive IN: $other")
    }

    // NOT IN, correlated: the condition is And(Or(cmp, IsNull(cmp)), hoisted). Every node the
    // rewrite builds must take the sub-query's origin, and the hoisted condition must keep its
    // own.
    val hoisted = CurrentOrigin.withOrigin(hoistedOrigin)(EqualTo(a, x))
    val notIn = CurrentOrigin.withOrigin(origin) {
      Not(InSubquery(Seq(a), ListQuery(inner, outerAttrs = Seq(a), joinCond = Seq(hoisted))))
    }
    joinCondOf(notIn) match {
      case cond @ And(nullAware @ Or(cmp @ EqualTo(_, _), isNull @ IsNull(_)), keptHoisted) =>
        Seq("combined condition" -> cond, "null-aware wrapper" -> nullAware,
          "comparison" -> cmp, "null check" -> isNull).foreach { case (what, node) =>
          assert(node.origin == origin,
            s"the synthesized $what must carry the sub-query's origin, got ${node.origin}")
        }
        assert(keptHoisted.origin == hoistedOrigin,
          s"the hoisted condition must keep its own origin, got ${keptHoisted.origin}")
      case other => fail(s"unexpected condition for a NOT IN: $other")
    }
  }
}
