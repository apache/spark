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

import org.apache.spark.sql.catalyst.expressions.{AliasHelper, Attribute, AttributeSet, Expression, ExpressionSet, SessionWindow}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.AGGREGATE

/**
 * Remove redundant aggregates from a query plan. A redundant aggregate is an aggregate whose
 * only goal is to keep distinct values, while its parent aggregate would ignore duplicate values.
 * An aggregate that groups by a session window also merges overlapping windows, which can
 * change the grouping key even when the input windows are distinct.
 */
object RemoveRedundantAggregates extends Rule[LogicalPlan] with AliasHelper {
  def apply(plan: LogicalPlan): LogicalPlan = plan.transformUpWithPruning(
    _.containsPattern(AGGREGATE), ruleId) {
    case upper @ Aggregate(_, _, lower: Aggregate, _) if isLowerRedundant(upper, lower) =>
      val projectList = lower.aggregateExpressions.filter(upper.references.contains(_))
      upper.copy(child = Project(projectList, lower.child))
    case agg @ Aggregate(groupingExps, _, child, _)
        if agg.groupOnly && child.distinctKeys.exists(_.subsetOf(ExpressionSet(groupingExps))) &&
          canSkipSessionMerge(agg) &&
          !NormalizeFloatingNumbers.readsNormalizedKeys(agg, agg.aggregateExpressions) =>
      Project(agg.aggregateExpressions, child)
  }

  // Distinct windows can overlap. The lower aggregate must have merged the same session key
  // and the upper grouping must keep all the keys that separated those sessions.
  private def canSkipSessionMerge(agg: Aggregate): Boolean = {
    SessionWindow.findSessionWindow(agg.groupingExpressions).forall { session =>
      agg.child match {
        case PhysicalOperation(projects, _, lower: Aggregate) =>
          val projectAliases = getAliasMap(projects)
          val aggregateAliases = getAliasMap(lower)
          def expand(e: Expression): Expression =
            replaceAlias(replaceAlias(e, projectAliases), aggregateAliases)

          SessionWindow.findSessionWindow(lower.groupingExpressions).exists { lowerSession =>
            lowerSession.semanticEquals(expand(session)) &&
              ExpressionSet(lower.groupingExpressions).subsetOf(
                ExpressionSet(agg.groupingExpressions.map(expand)))
          }
        case _ => false
      }
    }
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

    // If both aggregates perform the same session merge, keep the upper one as before.
    // Keeping the lower one instead can change the order of the keys in streaming state.
    lazy val canRemoveLowerSession =
      SessionWindow.findSessionWindow(lower.groupingExpressions).forall { lowerSession =>
        val upperSession = SessionWindow.findSessionWindow(upper.groupingExpressions)
        upper.groupOnly && upperSession.exists { key =>
          val aliases = getAliasMap(lower)
          // Only the first alias of a session window is merged. A second alias groups the
          // events by their original windows, so compare the other keys separately.
          lowerSession.semanticEquals(replaceAlias(key, aliases)) &&
            ExpressionSet(lower.groupingExpressions.diff(Seq(lowerSession))) ==
              ExpressionSet(upper.groupingExpressions.diff(Seq(key)).map(replaceAlias(_, aliases)))
        }
      }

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
      canRemoveLowerSession && !upperReadsNormalizedKeys
  }

  private def isDuplicateSensitive(ae: AggregateExpression): Boolean = {
    !ae.isDistinct && !EliminateDistinct.isDuplicateAgnostic(ae.aggregateFunction)
  }
}
