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

import org.apache.spark.sql.catalyst.expressions.{Alias, AliasHelper, Attribute, AttributeMap, AttributeSet, EvalOnlyWhen, Expression, ExpressionSet, RowNumber, WindowExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, LogicalPlan, Project, Window}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.AGGREGATE
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils

/**
 * Remove redundant aggregates from a query plan. A redundant aggregate is an aggregate whose
 * only goal is to keep distinct values, while its parent aggregate or top-1 `row_number()`
 * window would ignore duplicate values.
 */
object RemoveRedundantAggregates extends Rule[LogicalPlan] with AliasHelper {
  def apply(plan: LogicalPlan): LogicalPlan = plan.transformUpWithPruning(
    _.containsPattern(AGGREGATE), ruleId) {
    case upper @ Aggregate(_, _, lower: Aggregate, _) if isLowerRedundant(upper, lower) =>
      val projectList = lower.aggregateExpressions.filter(upper.references.contains(_))
      upper.copy(child = Project(projectList, lower.child))
    case agg @ Aggregate(groupingExps, _, child, _)
        if agg.groupOnly && child.distinctKeys.exists(_.subsetOf(ExpressionSet(groupingExps))) &&
          !NormalizeFloatingNumbers.readsNormalizedKeys(agg, agg.aggregateExpressions) =>
      Project(agg.aggregateExpressions, child)
    case filter @ Filter(condition, window @ Window(_, _, _, agg: Aggregate, _))
        if isTop1RowNumber(condition, window, agg) && isRemovableDistinct(agg) =>
      filter.copy(child = window.copy(child = Project(agg.aggregateExpressions, agg.child)))
  }

  private def isLowerRedundant(upper: Aggregate, lower: Aggregate): Boolean = {
    val upperHasNoDuplicateSensitiveAgg = upper
      .aggregateExpressions
      .forall(expr => !expr.exists {
        case ae: AggregateExpression => isDuplicateSensitive(ae)
        case _ => false
      })

    lazy val upperRefsOnlyDeterministicNonAgg = upper.references.subsetOf(AttributeSet(
      lower
        .aggregateExpressions
        .filter(_.deterministic)
        .filterNot(AggregateExpression.containsAggregate)
        .map(_.toAttribute)
    ))

    // If the lower aggregation is global, it is not redundant because a project with
    // non-aggregate expressions is different with global aggregation in semantics.
    // E.g., if the input relation is empty, a project might be optimized to an empty
    // relation, while a global aggregation will return a single row.
    lazy val lowerIsGlobalAgg = lower.groupingExpressions.isEmpty

    // The lower aggregation outputs its float/double grouping keys normalized, so it is not
    // redundant if the upper aggregation would read them raw without it: through an output computed
    // from a key, or inside an aggregate function or a computed grouping expression. A key the
    // upper aggregation groups by directly is normalized by it. Streaming plans keep the previous
    // behavior, see NormalizeFloatingNumbers.readsNormalizedKeys.
    lazy val upperReadsNormalizedKeys = !lower.isStreaming && {
      val keys = NormalizeFloatingNumbers.normalizedKeys(lower)
      val (keyOutputs, otherOutputs) = lower.aggregateExpressions
        .filter(upper.references.contains(_))
        .partition(output => keys.exists(_.semanticEquals(trimAliases(output))))
      val keyAttributes = AttributeSet(keyOutputs.map(_.toAttribute))
      def readsKey(e: Expression): Boolean = e.references.intersect(keyAttributes).nonEmpty
      NormalizeFloatingNumbers.readsNormalizedKeys(lower, otherOutputs) ||
        keyAttributes.nonEmpty && (
          upper.groupingExpressions.exists(g => !g.isInstanceOf[Attribute] && readsKey(g)) ||
          upper.aggregateExpressions.exists(_.exists {
            case ae: AggregateExpression => readsKey(ae)
            case _ => false
          }))
    }

    upperHasNoDuplicateSensitiveAgg && upperRefsOnlyDeterministicNonAgg && !lowerIsGlobalAgg &&
      !upperReadsNormalizedKeys
  }

  private def isDuplicateSensitive(ae: AggregateExpression): Boolean = {
    !ae.isDistinct && !EliminateDistinct.isDuplicateAgnostic(ae.aggregateFunction)
  }

  /**
   * Whether `Filter(condition, window)` emits at most one row per partition via a top-1
   * `row_number()` (with arbitrary tie-breaking) and is eligible for pre-shuffle top-1 reduction
   * by later optimizer batches (so removing an upstream dedup aggregate will not inflate
   * shuffle volume when the input has many duplicates).
   *
   * This predicts the combined conditions of the rules that insert the reduction:
   * - [[InferWindowGroupLimit]]: `windowGroupLimitThreshold >= 1`, non-empty `orderSpec`, a
   *   `RowNumber` window expression with extracted limit 1, and every window expression
   *   deterministic and an expanding row-frame window
   *   ([[InferWindowGroupLimit.isExpandingWindow]]).
   * - [[LimitPushDownThroughWindow]] (with [[EliminateWindowPartitions]] and
   *   [[FoldablePropagation]]): for a window with no partition keys, or only constant ones, every
   *   window function must also be `ROW_NUMBER`, `RANK` or `DENSE_RANK`
   *   ([[InferWindowGroupLimit.support]]), because only then does `LimitPushDownThroughWindow`
   *   move the top-1 limit below the window.
   * - Extract UDFs batch: `condition` must not hold a scalar Python or external UDF
   *   ([[EvalOnlyWhen.hasLiftedUDF]]), because the Extract UDFs batch lifts such UDFs into an
   *   evaluation node between the filter and the window (which stays there when the UDF is
   *   nondeterministic, preventing `InferWindowGroupLimit` from matching).
   */
  private def isTop1RowNumber(condition: Expression, window: Window, agg: Aggregate): Boolean = {
    conf.windowGroupLimitThreshold >= 1 &&
      window.orderSpec.nonEmpty &&
      !EvalOnlyWhen.hasLiftedUDF(condition) &&
      window.windowExpressions.exists {
        case alias @ Alias(WindowExpression(_: RowNumber, _), _) =>
          InferWindowGroupLimit.extractLimits(condition, alias.toAttribute).contains(1)
        case _ => false
      } &&
      window.windowExpressions.forall { e =>
        e.deterministic && InferWindowGroupLimit.isExpandingWindow(e)
      } &&
      (window.windowExpressions.forall {
        case Alias(WindowExpression(fn, _), _) => InferWindowGroupLimit.support(fn)
        case _ => false
      } || !isEffectivelyUnpartitioned(window, agg))
  }

  private def isEffectivelyUnpartitioned(window: Window, agg: Aggregate): Boolean = {
    window.partitionSpec.forall(_.foldable) || {
      val foldableAttrs = foldableAttributesOf(agg)
      foldableAttrs.nonEmpty && window.partitionSpec.forall { p =>
        p.transform {
          case a: Attribute if foldableAttrs.contains(a) => foldableAttrs(a).child
        }.foldable
      }
    }
  }

  private def foldableAttributesOf(plan: LogicalPlan): AttributeMap[Alias] = {
    FoldablePropagation.propagateFoldablesFromChildren(
      plan, plan.children.map(foldableAttributesOf), withoutAliases = true)
      .map(_._2)
      .getOrElse(AttributeMap.empty)
  }

  /**
   * Whether `agg` is a pure-distinct aggregate that can be safely replaced with
   * `Project(agg.aggregateExpressions, agg.child)` when its parent ignores duplicate rows.
   * Excludes streaming aggregates (stateful), global aggregates (empty grouping keys return 1 row
   * on an empty input, unlike a Project), aggregates whose output contains aggregate functions,
   * non-deterministic expressions, scalar Python/external UDFs or other expressions marked
   * expensive, such as Scala UDFs (to avoid evaluating them pre-dedup), aggregates that output
   * float/double grouping keys normalized (see [[NormalizeFloatingNumbers]]), and aggregates that
   * output non-binary-stable grouping keys (e.g. collated strings where distinct rows with
   * different binary representations would no longer be collapsed before a downstream
   * binary-sensitive partition key).
   */
  private def isRemovableDistinct(agg: Aggregate): Boolean = {
    !agg.isStreaming &&
      agg.groupingExpressions.nonEmpty &&
      agg.aggregateExpressions.forall { e =>
        e.deterministic &&
          !AggregateExpression.containsAggregate(e) &&
          !e.expensive &&
          !EvalOnlyWhen.hasLiftedUDF(e)
      } &&
      !NormalizeFloatingNumbers.readsNormalizedKeys(agg, agg.aggregateExpressions) &&
      !readsNonBinaryStableKeys(agg)
  }

  private def readsNonBinaryStableKeys(agg: Aggregate): Boolean = {
    val nonBinaryKeys = agg.groupingExpressions
      .map(trimAliases)
      .filterNot(e => UnsafeRowUtils.isBinaryStable(e.dataType))
    nonBinaryKeys.nonEmpty &&
      agg.aggregateExpressions.exists(_.exists(e => nonBinaryKeys.exists(_.semanticEquals(e))))
  }
}
