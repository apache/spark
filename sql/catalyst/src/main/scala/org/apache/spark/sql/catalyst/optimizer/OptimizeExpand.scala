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

import scala.collection.mutable

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{
  AggregateExpression, Complete, Max}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{
  AGGREGATE, PLAN_EXPRESSION}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BooleanType, DataType, IntegerType}

/**
 * Reduces data amplification from high-ratio Expand operators
 * produced by [[RewriteDistinctAggregates]].
 *
 * [[RewriteDistinctAggregates]] rewrites queries with multiple
 * distinct aggregates into:
 * {{{
 *   Aggregate(outer) -> Aggregate(inner) -> Expand(Nx) -> child
 * }}}
 * where the Expand duplicates each row N times. This rule inserts
 * a de-duplication step (grouping-only Aggregate) before the Expand:
 * {{{
 *   ... -> Expand(Nx) -> Aggregate(Expand's distinct non-foldable exprs) -> child
 * }}}
 *
 * Grouping by the expressions already projected by Expand (including
 * [[RewriteDistinctAggregates]]'s NULL-guarded distinct keys, when applicable,
 * and Boolean FILTER flags) preserves NULL-collapse for selective filters,
 * collapses filter predicates into Booleans, and ensures Expand only passes
 * through attributes and reference-free foldable expressions after
 * pre-aggregation.
 *
 * Applied only when:
 *  - Expand projection count >= configured threshold
 *  - Only distinct aggregate legs are present. Besides grouping attributes,
 *    Expand may produce Boolean FILTER flags consumed by the inner aggregate's
 *    MAX operators. All projections must be deterministic and subquery-free so
 *    deduplication preserves their values.
 *  - The pre-aggregate has a non-empty key, and its width does not exceed
 *    the inner aggregate's grouping width (minus gid) plus the accepted
 *    filter-flag count. This skips layouts where overlapping distinct groups
 *    emit multiple guarded/unguarded variants of the same column.
 *  - No pre-aggregation key carries SessionWindow.marker, which would invoke
 *    session merging instead of plain deduplication.
 *  - The Expand child is not already an Aggregate (idempotency)
 *
 * Controlled by `spark.sql.optimizer.optimizeExpandRatio`
 * (default -1 = disabled). Excludable via
 * `spark.sql.optimizer.excludedRules`.
 */
object OptimizeExpand extends Rule[LogicalPlan] {

  def apply(plan: LogicalPlan): LogicalPlan = {
    val threshold = conf.getConf(SQLConf.OPTIMIZE_EXPAND_RATIO)
    if (threshold == -1) return plan

    // Match the two-level aggregate and Expand shape emitted by
    // RewriteDistinctAggregates, skipping if the child is already an
    // Aggregate for idempotency.
    plan.transformUpWithPruning(_.containsPattern(AGGREGATE)) {
      case outerAgg @ Aggregate(_, _, innerAgg @ Aggregate(_, _, expand @ Expand(
        projections, _, expandChild), _), _)
        if projections.size >= threshold &&
           !expandChild.isInstanceOf[Aggregate] =>
        planPreAggregate(innerAgg, expand) match {
          case Some(newExpand) =>
            val newInnerAgg = innerAgg.copy(child = newExpand)
            outerAgg.copy(child = newInnerAgg)
          case None =>
            outerAgg
        }
    }
  }

  /**
   * Builds a rewritten [[Expand]] over a grouping-only pre-aggregate if the
   * Expand is safe and beneficial to optimize.
   *
   * Besides unfiltered distinct aggregates, accepts filter flags computed by
   * deterministic, subquery-free projections and consumed only by the inner
   * aggregate's synthetic MAX operators. Pre-aggregating on the distinct
   * non-foldable expressions projected by Expand preserves NULL-guarded
   * distinct keys and evaluates FILTER predicates into Booleans before
   * deduplication, while keeping regular aggregate legs excluded.
   */
  private def planPreAggregate(
      innerAgg: Aggregate,
      expand: Expand): Option[Expand] = {
    // Match the exact pure-distinct layout and collect only its synthetic
    // filter flags.
    val filterFlags =
      matchDistinctOnlyExpand(innerAgg, expand).getOrElse(return None)

    // Duplicate inputs must produce identical projections; subqueries are
    // rewritten after this rule. Reject foldable expressions that still
    // reference input attributes (e.g. unfolded TypeOf) because foldable
    // projections stay in Expand above preAggregate.
    val projectionsAreSafe = expand.projections.forall(_.forall { e =>
      e.deterministic &&
        !e.containsPattern(PLAN_EXPRESSION) &&
        (!e.foldable || e.references.isEmpty)
    })
    if (!projectionsAreSafe) return None

    // Collect distinct non-foldable expressions across Expand projections
    // (excluding gid, which is a literal) in deterministic column order.
    val gidIndex = innerAgg.groupingExpressions.size - 1
    val preAggKeyOutputs = mutable.LinkedHashMap
      .empty[(Expression, DataType), (Expression, NamedExpression)]

    val indexedProjections = expand.projections.map(_.toIndexedSeq)
    for (colIdx <- expand.output.indices if colIdx != gidIndex) {
      indexedProjections.foreach { projection =>
        val expr = projection(colIdx)
        if (!expr.foldable) {
          val key = (expr.canonicalized, expr.dataType)
          if (!preAggKeyOutputs.contains(key)) {
            val output: NamedExpression = expr match {
              case a: Attribute => a
              case other => Alias(other, other.sql)()
            }
            preAggKeyOutputs.put(key, (expr, output))
          }
        }
      }
    }

    // A keyless global pre-aggregate would emit one row even when the input is
    // empty.
    if (preAggKeyOutputs.isEmpty) return None

    val (preAggGroupBy, preAggOutputs) = preAggKeyOutputs.values.toSeq.unzip

    // Physical planning merges sessions for any marked grouping key, changing
    // window endpoints instead of only deduplicating input rows.
    val hasSessionWindow = preAggOutputs.exists {
      _.metadata.contains(SessionWindow.marker)
    }
    if (hasSessionWindow) return None

    // Bound total pre-aggregation key count to the inner grouping slots
    // (excluding gid) plus filter flags. This skips cases where overlapping
    // guarded and unguarded keys on the same column produce extra keys.
    val innerGroupBySize = innerAgg.groupingExpressions.size - 1
    if (preAggGroupBy.size > innerGroupBySize + filterFlags.size) return None

    // Build the grouping-only pre-aggregate and rewrite Expand to project its
    // outputs directly, keeping only gid and reference-free foldable
    // expressions inline.
    val preAggregate = Aggregate(
      preAggGroupBy,
      preAggOutputs,
      expand.child)

    val newProjections = expand.projections.map { projection =>
      projection.zipWithIndex.map {
        case (expr, colIdx) if colIdx == gidIndex || expr.foldable => expr
        case (expr, _) =>
          preAggKeyOutputs((expr.canonicalized, expr.dataType))._2.toAttribute
      }
    }

    Some(expand.copy(projections = newProjections, child = preAggregate))
  }

  /**
   * Returns the synthetic distinct FILTER flags if the operators have the
   * pure-distinct layout emitted by [[RewriteDistinctAggregates]]. The exact
   * prefix and suffix matches prevent regular aggregate payloads from being
   * mistaken for filter flags, while positive gid literals exclude the regular
   * aggregate leg, including aggregates such as COUNT(1) that have no payload
   * columns.
   */
  private def matchDistinctOnlyExpand(
      innerAgg: Aggregate,
      expand: Expand): Option[Seq[Attribute]] = {
    // The inner grouping keys must end in the Expand-produced gid used to
    // identify distinct legs.
    val groupBy = innerAgg.groupingExpressions
    if (groupBy.isEmpty) return None

    val producedAttributes = expand.producedAttributes
    val hasTrailingGid = groupBy.last match {
      case a: Attribute =>
        a.name == "gid" && a.dataType == IntegerType && !a.nullable &&
          producedAttributes.contains(a)
      case _ => false
    }
    if (!hasTrailingGid) return None

    // Grouping keys must be the common output prefix of Expand and the inner
    // aggregate.
    val hasGroupingPrefix =
      expand.output.take(groupBy.size) == groupBy &&
        innerAgg.aggregateExpressions.take(groupBy.size) == groupBy
    if (!hasGroupingPrefix) return None

    // Only positive gid literals represent distinct legs; the regular
    // aggregate leg uses gid = 0.
    val gidIndex = groupBy.size - 1
    val allDistinctLegs = expand.projections.forall { projection =>
      projection(gidIndex) match {
        case Literal(value, IntegerType) => value.asInstanceOf[Int] > 0
        case _ => false
      }
    }
    if (!allDistinctLegs) return None

    // The remaining outputs must be Boolean flags paired one-to-one with
    // unfiltered, non-distinct, complete MAX operators over the same
    // Expand-produced attributes.
    val filterFlags = expand.output.drop(groupBy.size)
    val maxOperators = innerAgg.aggregateExpressions.drop(groupBy.size)
    if (filterFlags.size != maxOperators.size) return None

    val flagsMatchMax = filterFlags.zip(maxOperators).forall {
      case (flag, Alias(AggregateExpression(
          Max(input: Attribute), Complete, false, None, _), _))
          if flag.dataType == BooleanType && input.exprId == flag.exprId =>
        producedAttributes.contains(flag)
      case _ => false
    }
    if (!flagsMatchMax) return None

    // Filter flags must be disjoint from grouping keys so a synthetic flag
    // cannot alias a grouping attribute.
    val groupByAttrs = AttributeSet(groupBy)
    if (filterFlags.exists(groupByAttrs.contains)) return None

    Some(filterFlags)
  }
}
