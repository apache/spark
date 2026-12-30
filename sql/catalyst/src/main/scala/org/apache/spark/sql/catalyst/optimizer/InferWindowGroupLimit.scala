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

import org.apache.spark.sql.catalyst.expressions.{Alias, And, Attribute, CurrentRow, DenseRank, EqualTo, Expression, GreaterThan, GreaterThanOrEqual, IntegerLiteral, LessThan, LessThanOrEqual, Literal, NamedExpression, PredicateHelper, Rank, RowFrame, RowNumber, SizeBasedWindowFunction, SpecifiedWindowFrame, UnboundedPreceding, WindowExpression, WindowSpecDefinition}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Limit, LocalRelation, LogicalPlan, Project, Window, WindowGroupLimit}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{FILTER, WINDOW}
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils

/**
 * Inserts a `WindowGroupLimit` below `Window` if the `Window` has rank-like functions
 * and the function results are further filtered by limit-like predicates, and further
 * eliminates the `Window`/`Filter` entirely when they become provably redundant after that
 * insertion (see the top-1 special case below). Example query:
 * {{{
 *   SELECT * FROM (
 *      SELECT *, ROW_NUMBER() OVER(PARTITION BY k ORDER BY a) AS rn FROM Tab1
 *   ) WHERE rn = 5;
 *
 *   SELECT * FROM (
 *      SELECT *, ROW_NUMBER() OVER(PARTITION BY k ORDER BY a) AS rn FROM Tab1
 *   ) WHERE 5 = rn;
 *
 *   SELECT * FROM (
 *      SELECT *, ROW_NUMBER() OVER(PARTITION BY k ORDER BY a) AS rn FROM Tab1
 *   ) WHERE rn < 5;
 *
 *   SELECT * FROM (
 *      SELECT *, ROW_NUMBER() OVER(PARTITION BY k ORDER BY a) AS rn FROM Tab1
 *   ) WHERE 5 > rn;
 *
 *   SELECT * FROM (
 *      SELECT *, ROW_NUMBER() OVER(PARTITION BY k ORDER BY a) AS rn FROM Tab1
 *    ) WHERE rn <= 5;
 *
 *   SELECT * FROM (
 *      SELECT *, ROW_NUMBER() OVER(PARTITION BY k ORDER BY a) AS rn FROM Tab1
 *   ) WHERE 5 >= rn;
 * }}}
 *
 * When `limit = 1` for a single `row_number()` with no window hint, `WindowGroupLimit` leaves at
 * most one row per partition group, so the recomputed `row_number()` can only be `1`. This rule
 * then eliminates the redundant `Window` and top-1 `Filter`, replacing them with a `Project` that
 * outputs `1 AS rn` (keeping any deterministic extra conjuncts):
 * {{{
 *   Filter(rn = 1 / rn <= 1 / rn < 2)
 *     Window(row_number() AS rn, partitionSpec, orderSpec)
 *       Tab1
 * }}}
 * becomes
 * {{{
 *   Project(..., 1 AS rn)
 *     WindowGroupLimit(partitionSpec, orderSpec, row_number(), limit = 1)
 *       Tab1
 * }}}
 * Elimination requires binary-stable `partitionSpec` keys: `WindowGroupLimitExec` groups by raw
 * `UnsafeRow` bytes, so non-binary-stable keys (e.g. collated strings) still need the kept
 * `Window`/`Filter` to re-merge equal keys. `FLOAT`/`DOUBLE` keys are safe because
 * `NormalizeFloatingNumbers` normalizes `-0.0` and NaNs earlier in the optimizer, except inside a
 * user-defined type (see `UnsafeRowUtils.isBinaryStableWindowKey`).
 */
object InferWindowGroupLimit extends Rule[LogicalPlan] with PredicateHelper {

  private def extractLimit(condition: Expression, attr: Attribute): Option[Int] = condition match {
    case EqualTo(IntegerLiteral(limit), e) if e.semanticEquals(attr) => Some(limit)
    case EqualTo(e, IntegerLiteral(limit)) if e.semanticEquals(attr) => Some(limit)
    case LessThan(e, IntegerLiteral(limit)) if e.semanticEquals(attr) => Some(limit - 1)
    case GreaterThan(IntegerLiteral(limit), e) if e.semanticEquals(attr) => Some(limit - 1)
    case LessThanOrEqual(e, IntegerLiteral(limit)) if e.semanticEquals(attr) => Some(limit)
    case GreaterThanOrEqual(IntegerLiteral(limit), e) if e.semanticEquals(attr) => Some(limit)
    case _ => None
  }

  /**
   * Extract all the limit values from predicates.
   */
  def extractLimits(condition: Expression, attr: Attribute): Option[Int] = {
    val limits = splitConjunctivePredicates(condition).flatMap(extractLimit(_, attr))
    if (limits.nonEmpty) Some(limits.min) else None
  }

  /**
   * All window expressions should use the same expanding window and do not contains
   * `SizeBasedWindowFunction`, so that we can safely do the early stop.
   */
  private[optimizer] def isExpandingWindow(
      windowExpression: NamedExpression): Boolean = windowExpression match {
    case Alias(WindowExpression(windowFunction, WindowSpecDefinition(_, _,
    SpecifiedWindowFrame(RowFrame, UnboundedPreceding, CurrentRow))), _)
      if !windowFunction.isInstanceOf[SizeBasedWindowFunction] => true
    case _ => false
  }

  private[optimizer] def support(windowFunction: Expression): Boolean = windowFunction match {
    case _: Rank | _: DenseRank | _: RowNumber => true
    case _ => false
  }

  private def selectLimit(
      condition: Expression,
      window: Window): Option[(Int, Expression, Alias)] = {
    if (window.child.isInstanceOf[WindowGroupLimit] ||
        window.orderSpec.isEmpty ||
        !window.windowExpressions.forall(isExpandingWindow)) {
      return None
    }

    val limits = window.windowExpressions.collect {
      case alias @ Alias(WindowExpression(rankLikeFunction, _), _) if support(rankLikeFunction) =>
        extractLimits(condition, alias.toAttribute).map((_, rankLikeFunction, alias))
    }.flatten
    if (limits.isEmpty) return None

    val (rowNumberLimits, otherLimits) = limits.partition(_._2.isInstanceOf[RowNumber])
    // Pick RowNumber first as it's cheaper to evaluate, then the smallest limit.
    val best @ (limit, _, _) =
      (if (rowNumberLimits.nonEmpty) rowNumberLimits else otherLimits).minBy(_._1)
    if (limit <= conf.windowGroupLimitThreshold && window.child.maxRows.forall(_ > limit)) {
      Some(best)
    } else {
      None
    }
  }

  private def literalOneAlias(expr: NamedExpression): Alias =
    Alias(Literal(1), expr.name)(
      exprId = expr.exprId,
      qualifier = expr.qualifier,
      explicitMetadata = if (expr.metadata.isEmpty) None else Some(expr.metadata))

  private def dropNoopProject(project: Project): LogicalPlan = {
    val child = project.child
    val isNoop = child.sameOutput(project) &&
      child.output.zip(project.output).forall { case (a1, a2) =>
        a1.name == a2.name && a1.metadata == a2.metadata && a1.nullable == a2.nullable
      }
    if (isNoop) child else project
  }

  private def wrapOuter(plan: LogicalPlan, outer: Option[Project]): LogicalPlan =
    outer.fold(plan)(_.withNewChildren(Seq(plan)))

  /**
   * Locally merges an enclosing `Project` (since this rule runs after `CollapseProject` and
   * `RemoveNoopOperators`), avoiding inlining `Literal(1)` into compound `rnAttr` expressions
   * where `ConstantFolding` could evaluate throwing expressions or UDFs on empty inputs.
   */
  private def mergeOuterProject(
      outer: Project,
      newChild: LogicalPlan,
      rnAttr: Attribute): Option[LogicalPlan] = {
    val newProjectList = outer.projectList.collect {
      case a: Attribute if a.semanticEquals(rnAttr) => literalOneAlias(a)
      case al @ Alias(a: Attribute, _) if a.semanticEquals(rnAttr) => literalOneAlias(al)
      case e if !e.references.contains(rnAttr) => e
    }
    if (newProjectList.length != outer.projectList.length) {
      None
    } else {
      Some(dropNoopProject(outer.copy(projectList = newProjectList, child = newChild)))
    }
  }

  private def eliminateTop1(
      windowGroupLimit: WindowGroupLimit,
      alias: Alias,
      remainingConjuncts: Seq[Expression],
      outer: Option[Project]): LogicalPlan = {
    val rnAttr = alias.toAttribute
    lazy val rnAlias = literalOneAlias(alias)

    if (remainingConjuncts.exists(_.references.contains(rnAttr))) {
      // Keep predicates referencing rn above the synthesized Project so ConstantFolding cannot
      // fold a newly inlined literal inside a short-circuited or throwing expression.
      val filtered = Filter(
        remainingConjuncts.reduceLeft(And),
        Project(windowGroupLimit.output :+ rnAlias, windowGroupLimit))
      wrapOuter(filtered, outer)
    } else {
      // Place non-rn predicates below the Project so rows are filtered before projecting and an
      // enclosing Project sits directly above it for local collapsing.
      val base = if (remainingConjuncts.isEmpty) {
        windowGroupLimit
      } else {
        Filter(remainingConjuncts.reduceLeft(And), windowGroupLimit)
      }
      outer.flatMap(mergeOuterProject(_, base, rnAttr)).getOrElse {
        wrapOuter(Project(windowGroupLimit.output :+ rnAlias, base), outer)
      }
    }
  }

  private def rewrite(
      filter: Filter,
      window: Window,
      outer: Option[Project]): Option[LogicalPlan] = {
    selectLimit(filter.condition, window).map { case (limit, rankLikeFunction, alias) =>
      if (limit <= 0) {
        wrapOuter(
          LocalRelation(filter.output, data = Seq.empty, isStreaming = filter.isStreaming),
          outer)
      } else if (rankLikeFunction.isInstanceOf[RowNumber] &&
          window.partitionSpec.isEmpty && limit < conf.topKSortFallbackThreshold) {
        // Top n (Limit + Sort) have better performance than WindowGroupLimit if the
        // window function is RowNumber and Window partitionSpec is empty.
        wrapOuter(filter.withNewChildren(Seq(Limit(Literal(limit), window))), outer)
      } else {
        val windowGroupLimit = WindowGroupLimit(
          window.partitionSpec, window.orderSpec, rankLikeFunction, limit, window.child)
        val rnAttr = alias.toAttribute
        lazy val remainingConjuncts = splitConjunctivePredicates(filter.condition)
          .filterNot(c => extractLimit(c, rnAttr).contains(1))
        val canEliminate = limit == 1 &&
          window.windowExpressions.length == 1 &&
          window.hint.isEmpty &&
          rankLikeFunction.isInstanceOf[RowNumber] &&
          window.partitionSpec.forall(e => UnsafeRowUtils.isBinaryStableWindowKey(e.dataType)) &&
          remainingConjuncts.forall(_.deterministic)

        if (canEliminate) {
          eliminateTop1(windowGroupLimit, alias, remainingConjuncts, outer)
        } else {
          wrapOuter(
            filter.withNewChildren(Seq(window.withNewChildren(Seq(windowGroupLimit)))),
            outer)
        }
      }
    }
  }

  def apply(plan: LogicalPlan): LogicalPlan = {
    if (conf.windowGroupLimitThreshold == -1) return plan

    plan.transformWithPruning(_.containsAllPatterns(FILTER, WINDOW), ruleId) {
      case p @ Project(_, filter @ Filter(_, window: Window)) =>
        rewrite(filter, window, Some(p)).getOrElse(p)
      case filter @ Filter(_, window: Window) =>
        rewrite(filter, window, None).getOrElse(filter)
    }
  }
}
