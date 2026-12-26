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

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{
  AggregateExpression, Complete, Max}
import org.apache.spark.sql.catalyst.expressions.st.STExpressionUtils.isGeoSpatialType
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{
  AGGREGATE, PLAN_EXPRESSION}
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BooleanType, FileType, IntegerType, VariantType}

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
 *   ... -> Expand(Nx) -> Aggregate(all referenced input attrs) -> child
 * }}}
 *
 * Applied only when:
 *  - Expand projection count >= configured threshold
 *  - Only distinct aggregate legs are present. Besides grouping attributes,
 *    Expand may produce Boolean FILTER flags consumed by the inner aggregate's
 *    MAX operators. All projections must be deterministic and subquery-free so
 *    deduplication preserves their values. Apart from direct attribute
 *    projections, expressions must not reference inputs that require
 *    floating-point normalization or whose grouping equality is not
 *    binary-stable.
 *  - The pre-aggregate has a non-empty key, and its width does not exceed
 *    the inner aggregate's grouping width (minus gid) plus the accepted
 *    filter-flag count. This rejects composite expressions whose extra leaf
 *    attributes exceed that budget and inflate the Cartesian product.
 *  - No pre-aggregation key recursively contains a Variant, File, or geospatial
 *    type, whose values cannot safely be grouped before Expand.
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
    // RewriteDistinctAggregates.
    plan.transformUpWithPruning(_.containsPattern(AGGREGATE)) {
      case outerAgg @ Aggregate(_, _, innerAgg @ Aggregate(_, _, expand @ Expand(
        projections, _, expandChild), _), _)
        if projections.size >= threshold &&
           !expandChild.isInstanceOf[Aggregate] && // idempotency guard
           canOptimize(innerAgg, expand) =>

        // Deduplicate the Expand inputs, then splice the pre-aggregate under
        // the existing operators.
        val preAggGroupBy = collectPreAggGroupBy(expand)

        val preAggregate = Aggregate(
          preAggGroupBy,
          preAggGroupBy.map(_.toAttribute),
          expandChild)

        val newExpand = expand.copy(child = preAggregate)
        val newInnerAgg = innerAgg.copy(child = newExpand)
        outerAgg.copy(child = newInnerAgg)
    }
  }

  /**
   * Returns true if the Expand is safe and beneficial to optimize.
   *
   * Besides unfiltered distinct aggregates, accepts filter flags computed by
   * deterministic, subquery-free projections and consumed only by the inner
   * aggregate's synthetic MAX operators. Deduplicating all raw attributes
   * referenced by Expand preserves the inputs to both distinct grouping and
   * MAX. Regular aggregate legs remain excluded because their results can
   * depend on input multiplicity.
   */
  private def canOptimize(
      innerAgg: Aggregate,
      expand: Expand): Boolean = {
    // A keyless global pre-aggregate would emit one row even when the input is
    // empty.
    val preAggGroupBy = collectPreAggGroupBy(expand)
    if (preAggGroupBy.isEmpty) return false

    // Physical planning merges sessions for any marked grouping key, changing
    // window endpoints instead of only deduplicating input rows.
    val hasSessionWindow = preAggGroupBy.exists {
      _.metadata.contains(SessionWindow.marker)
    }
    if (hasSessionWindow) return false

    // Match the exact pure-distinct layout and collect only its synthetic
    // filter flags.
    val filterFlags =
      matchDistinctOnlyExpand(innerAgg, expand).getOrElse(return false)

    // Optimizer-inserted aggregates bypass analysis-time grouping checks. Their
    // keys can also be canonicalized or hashed before Expand evaluates a filter.
    val hasUnsupportedPreAggKey = preAggGroupBy.exists { a =>
      a.dataType.existsRecursively { dataType =>
        dataType.isInstanceOf[VariantType] ||
          dataType.isInstanceOf[FileType] ||
          isGeoSpatialType(dataType)
      }
    }
    if (hasUnsupportedPreAggKey) return false

    // Duplicate inputs must produce identical projections; subqueries are
    // rewritten after this rule.
    val projectionsAreSafe = expand.projections.flatten.forall { e =>
      e.deterministic && !e.containsPattern(PLAN_EXPRESSION)
    }
    if (!projectionsAreSafe) return false

    // Direct attribute projections are grouping keys or Boolean flags in the
    // matched layout, so the inner aggregate applies any necessary grouping
    // normalization. Other expressions run after the pre-aggregate and must not
    // observe normalized inputs or a representative chosen by non-binary
    // grouping equality.
    val nonPassthroughInputs = AttributeSet(expand.projections.flatten.flatMap {
      case _: Attribute => Seq.empty
      case expression => expression.references.toSeq
    })
    val hasGroupingSensitiveInput = nonPassthroughInputs.exists { a =>
      NormalizeFloatingNumbers.needNormalize(a.dataType) ||
        !UnsafeRowUtils.isBinaryStable(a.dataType)
    }
    if (hasGroupingSensitiveInput) return false

    // Composite expressions can require more raw leaf attributes than their
    // corresponding inner grouping slots. Each accepted filter flag
    // contributes one additional slot to the budget.
    val innerGroupBySize = innerAgg.groupingExpressions.size - 1
    preAggGroupBy.size <= innerGroupBySize + filterFlags.size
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

    // The non-grouping outputs must be exactly these flags; any other output
    // could feed a multiplicity-sensitive aggregate.
    val innerGroupByAttrs = AttributeSet(groupBy.flatMap(_.references))
    val nonGroupingAttrs = producedAttributes -- innerGroupByAttrs
    if (nonGroupingAttrs != AttributeSet(filterFlags)) return None

    Some(filterFlags)
  }

  /**
   * Collect the pre-aggregation GROUP BY: all attributes from
   * the Expand's child that the Expand references, preserving
   * the child's output order for plan determinism.
   */
  private def collectPreAggGroupBy(
      expand: Expand): Seq[Attribute] = {
    expand.child.output.filter(expand.references.contains)
  }
}
