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

import java.util.IdentityHashMap

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.types.UserDefinedType

/**
 * Shared primitives for rules that push a map-side-only [[PartialAggregate]] below a join to
 * shrink its input before it runs: a CBO reduction-ratio estimate deciding whether doing so is
 * worth it, and safe partition-local deduplication. Mixed into both
 * [[PushPartialAggregationThroughJoin]] and [[DeduplicateRightSideOfLeftSemiAntiJoin]].
 */
private[optimizer] trait PartialAggregationHelper extends SQLConfHelper with PredicateHelper {

  /**
   * Whether `plan` is already reduced with respect to `groupingExps`: either it is literally an
   * [[Aggregate]] (conservatively avoiding stacking another aggregate on top, even if its output
   * drops some grouping keys) or [[PartialAggregate]] (whose own grouping keys are only
   * partition-local and therefore excluded from `distinctKeys`, see
   * [[DistinctKeyVisitor.visitPartialAggregate]]), or one of `plan.distinctKeys` is a subset of
   * `groupingExps` (so every input row already maps to a distinct group under `groupingExps`,
   * e.g. a renamed/projected `Aggregate` or a `Distinct`).
   */
  def isAlreadyReduced(plan: LogicalPlan, groupingExps: ExpressionSet): Boolean = plan match {
    case _: Aggregate | _: PartialAggregate => true
    case _ => plan.distinctKeys.exists(_.subsetOf(groupingExps))
  }

  /**
   * Whether `plan` is already an [[Aggregate]]/[[PartialAggregate]] or its full output row is
   * already globally unique (`plan.distinctKeys.nonEmpty`, since every entry in `distinctKeys`
   * is by construction a subset of `plan.output` -- including the empty `ExpressionSet()` from
   * a 0-key global aggregate). Used to skip wrapping an already-deduplicated plan in another
   * full-row dedup [[PartialAggregate]] (see [[tryPartialDeduplicate]]).
   */
  def isAlreadyDeduplicated(plan: LogicalPlan): Boolean = plan match {
    case _: Aggregate | _: PartialAggregate => true
    case _ => plan.distinctKeys.nonEmpty
  }

  /**
   * Estimates the reduction ratio (estimated output groups / input rows, capped at 1.0) of
   * grouping `plan` by `groupingAttrs`. Returns `1.0` when row-count statistics are unavailable.
   *
   * Columns originating from the same leaf relation are combined using exponential backoff
   * (`d_1 * d_2^(1/2) * d_3^(1/4) ...` for `d_1 >= d_2 >= ...`) to model intra-table correlation
   * (e.g. `(ca_zip, ca_country, ca_state)` on `customer_address`), while columns from distinct
   * leaf relations are multiplied independently.
   */
  def estimatedReductionRatio(
      groupingAttrs: Seq[Attribute],
      plan: LogicalPlan): Double = {
    plan.stats.rowCount.filter(_ > 0).map { rows =>
      val rowCount = rows.toDouble
      val perOriginNdvs = new IdentityHashMap[LogicalPlan, ArrayBuffer[Double]]()
      val iter = groupingAttrs.iterator
      while (iter.hasNext) {
        expectedDistinctCount(iter.next(), plan, rowCount) match {
          case Some((origin, d)) =>
            var buf = perOriginNdvs.get(origin)
            if (buf == null) {
              buf = new ArrayBuffer[Double]()
              perOriginNdvs.put(origin, buf)
            }
            buf += d
          case None =>
            // Any grouping column without distinctCount stats bounds the group count only by
            // `rowCount`, so the combined ratio would always clamp to 1.0.
            return 1.0
        }
      }
      val estimatedGroups = perOriginNdvs.values().asScala.foldLeft(1.0) { (acc, ndvs) =>
        val sorted = ndvs.sortBy(-_)
        var weight = 1.0
        var combined = 1.0
        sorted.foreach { d =>
          combined *= math.pow(d.max(1.0), weight)
          weight *= 0.5
        }
        acc * combined
      }
      (estimatedGroups / rowCount).min(1.0)
    }.getOrElse(1.0)
  }

  /**
   * Whether a reduction ratio from [[estimatedReductionRatio]] clears the configured benefit
   * threshold, i.e. pushing a partial aggregation/dedup down is estimated to be worth it.
   */
  def meetsBenefitRatio(ratio: Double): Boolean =
    ratio <= conf.partialAggregationOptimizationBenefitRatio

  private def findLeaf(plan: LogicalPlan): Option[LeafNode] = plan match {
    case leaf: LeafNode => Some(leaf)
    case Filter(_, child) => findLeaf(child)
    case Project(_, child) => findLeaf(child)
    case _ => None
  }

  /**
   * Resolves `attr` through projections, joins, and filters that do not directly constrain `attr`
   * back to its unscaled `(leafPlan, originRowCount, columnStat)`.
   *
   * Note: this intentionally diverges from
   * [[org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils.updateStat]],
   * which scales every column's `distinctCount` linearly with `rowCount`. Linear scaling keeps
   * `distinctCount / rowCount` constant across selective filters on unrelated columns, falsely
   * making filtered subtrees look just as reducible as the unfiltered table. Walking back to
   * unscaled leaf stats and applying Yao's occupancy formula models the actual conditional
   * distinct count when `rowCount << N0`. Runtime filters (`BloomFilterMightContain`,
   * `DynamicPruningExpression`) are not estimated by `FilterEstimation` and are traversed
   * through like `IsNotNull`.
   */
  private def resolveOriginStats(
      attr: Attribute,
      plan: LogicalPlan): Option[(LogicalPlan, BigInt, ColumnStat)] = plan match {
    case Project(projectList, child) =>
      val underlying = projectList.collectFirst {
        // A deterministic function of a single column (including the column itself) can have at
        // most as many distinct values as the column itself (e.g. the CHAR-type read-side padding
        // Spark inserts for a CHAR(n) column materializes it through a separate Project like this
        // one), so resolving through it to the underlying column's stats is a safe, if
        // conservative, upper bound.
        case a @ Alias(e, _) if a.exprId == attr.exprId &&
            e.deterministic && e.references.size == 1 => e.references.head
      }.getOrElse(attr)
      resolveOriginStats(underlying, child)
    case Filter(cond, child)
        if !splitConjunctivePredicates(cond).exists(p =>
          !p.isInstanceOf[IsNotNull] &&
            !p.isInstanceOf[BloomFilterMightContain] &&
            !p.isInstanceOf[DynamicPruningExpression] &&
            p.references.contains(attr)) =>
      resolveOriginStats(attr, child)
    case Join(left, _, _, _, _) if left.outputSet.contains(attr) =>
      resolveOriginStats(attr, left)
    case Join(_, right, _, _, _) if right.outputSet.contains(attr) =>
      resolveOriginStats(attr, right)
    case _ =>
      for {
        rows <- plan.stats.rowCount if rows > 0
        stat <- plan.stats.attributeStats.get(attr)
      } yield (findLeaf(plan).getOrElse(plan), rows, stat)
  }

  /**
   * Estimates the conditional distinct count of `attr` in a subtree of `rowCount` rows using
   * Yao's finite-population occupancy formula `D0 * (1 - (1 - n / N0)^(N0 / D0))`.
   */
  private def expectedDistinctCount(
      attr: Attribute,
      plan: LogicalPlan,
      rowCount: Double): Option[(LogicalPlan, Double)] = {
    resolveOriginStats(attr, plan).flatMap { case (originPlan, originRows, columnStat) =>
      columnStat.distinctCount.map { distinctCount =>
        val adjusted =
          if (columnStat.nullCount.exists(_ > 0)) distinctCount + 1 else distinctCount
        val n0 = originRows.toDouble
        val d0 = adjusted.toDouble.min(n0)
        val expected = if (rowCount < n0 && d0 > 1.0 && d0 < n0) {
          d0 * (1.0 - math.pow(1.0 - rowCount / n0, n0 / d0))
        } else {
          d0.min(rowCount)
        }
        (originPlan, expected)
      }
    }
  }

  /**
   * Wraps `plan` in a group-only [[PartialAggregate]] grouped by its own output, if a CBO
   * estimate says doing so would shrink it. Used both to dedup a semi/anti join's build side and,
   * per side, to push a distinct-only aggregate through an inner, outer, or cross join.
   *
   * Requires:
   *  - hash aggregation is enabled (`conf.useHashAggregation`) so planning does not fall back to
   *    a local `SortAggregateExec` + `SortExec`;
   *  - `plan` is not already an aggregate operator;
   *  - non-empty output (grouping by zero keys would compute one global aggregate row per
   *    partition, fabricating rows out of an empty input);
   *  - every output column is binary-stable (which also guarantees hash-aggregate grouping-key
   *    support without SortAggregateExec fallback), orderable (required by sort fallback on
   *    spill), does not contain floating-point types whose `-0.0`/`+0.0` could be collapsed on
   *    spill/sort fallback, and does not contain a `UserDefinedType` whose hidden `sqlType`
   *    could wrap floats or non-binary collations.
   */
  def tryPartialDeduplicate(plan: LogicalPlan): Option[PartialAggregate] = {
    if (!conf.useHashAggregation || isAlreadyDeduplicated(plan)) {
      return None
    }
    val output = plan.output
    if (output.isEmpty) {
      return None
    }
    val safeToDeduplicate = output.forall { a =>
      UnsafeRowUtils.isBinaryStable(a.dataType) &&
        RowOrdering.isOrderable(a.dataType) &&
        !NormalizeFloatingNumbers.needNormalize(a.dataType) &&
        !a.dataType.existsRecursively(_.isInstanceOf[UserDefinedType[_]])
    }
    if (safeToDeduplicate && meetsBenefitRatio(estimatedReductionRatio(output, plan))) {
      Some(PartialAggregate(output, Nil, Nil, plan))
    } else {
      None
    }
  }
}
