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

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.planning.{ExtractEquiJoinKeys, ExtractSingleColumnNullAwareAntiJoin}
import org.apache.spark.sql.catalyst.plans.{LeftSingle, QueryPlan}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.trees.TreePattern.{DYNAMIC_PRUNING_SUBQUERY, PLAN_EXPRESSION}
import org.apache.spark.sql.catalyst.trees.TreePatternBits
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.types.{DataType, UserDefinedType}

/**
 * Shared primitives for rules that push a map-side-only [[PartialAggregate]] below a join to
 * shrink its input before it runs: a CBO reduction-ratio estimate deciding whether doing so is
 * worth it, safe partition-local deduplication, protecting join sides whose canonicalized
 * identity other parts of the plan rely on (`ReuseExchange`, dynamic partition pruning broadcast
 * reuse), and reaching into subqueries. Mixed into both [[PushPartialAggregationThroughJoin]] and
 * [[DeduplicateRightSideOfLeftSemiAntiJoin]].
 */
private[optimizer] trait PartialAggregationHelper extends SQLConfHelper with PredicateHelper
  with JoinSelectionHelper {

  // ===============================================================================================
  // CBO reduction ratio & partition-local deduplication
  // ===============================================================================================

  /**
   * Whether `plan` is already reduced with respect to `groupingExps`: either it is literally an
   * [[Aggregate]] (conservatively avoiding stacking another aggregate on top, even if its output
   * drops some grouping keys) or [[PartialAggregate]] (whose own grouping keys are only
   * partition-local and therefore excluded from `distinctKeys`, see
   * [[DistinctKeyVisitor.visitPartialAggregate]]), or one of `plan.distinctKeys` is a subset of
   * `groupingExps` (so every input row already maps to a distinct group under `groupingExps`,
   * e.g. a renamed/projected `Aggregate` or a `Distinct`).
   */
  protected def isAlreadyReduced(plan: LogicalPlan, groupingExps: ExpressionSet): Boolean =
    plan match {
      case _: Aggregate | _: PartialAggregate => true
      case _ => plan.distinctKeys.exists(_.subsetOf(groupingExps))
    }

  /**
   * Whether a reduction ratio from [[estimatedReductionRatio]] clears the configured benefit
   * threshold, i.e. pushing a partial aggregation/dedup down is estimated to be worth it.
   */
  protected def meetsBenefitRatio(ratio: Double): Boolean =
    ratio <= conf.partialAggregationOptimizationBenefitRatio

  /**
   * Whether two values of `dataType` that hash/compare equal in a `HashAggregateExec` grouping key
   * are guaranteed to be bit-identical (so any deterministic expression over the column yields the
   * exact same result for every row in the group). Excludes non-binary collations, floating-point
   * types (whose `-0.0`/`0.0` and distinct `NaN` bit patterns are normalized), and UDTs.
   */
  protected def hasExactKeyRepresentation(dataType: DataType): Boolean = {
    UnsafeRowUtils.isBinaryStable(dataType) &&
      !NormalizeFloatingNumbers.needNormalize(dataType) &&
      !dataType.existsRecursively(_.isInstanceOf[UserDefinedType[_]])
  }

  /**
   * Wraps `plan` in a group-only [[PartialAggregate]] grouped by its own output, if a CBO
   * estimate says doing so would shrink it. Used both to dedup a semi/anti join's build side and,
   * per side, to push a distinct-only aggregate through an inner, outer, or cross join.
   *
   * Requires:
   *  - hash aggregation is enabled (`conf.useHashAggregation`) so planning does not fall back to
   *    a local `SortAggregateExec` + `SortExec`;
   *  - `plan` is not already deduplicated as [[isAlreadyDeduplicated]] defines it: an aggregate
   *    operator, a [[Project]] directly over a [[PartialAggregate]], or a plan whose distinct keys
   *    make its full output row unique;
   *  - non-empty output (grouping by zero keys would compute one global aggregate row per
   *    partition, fabricating rows out of an empty input);
   *  - every output column is binary-stable (which also guarantees hash-aggregate grouping-key
   *    support without SortAggregateExec fallback), orderable (required by sort fallback on
   *    spill), and does not contain floating-point types: planning normalizes every
   *    `PartialAggregate` grouping key (`NormalizeFloatingNumbers.normalize`), turning `-0.0` into
   *    `0.0` and every `NaN` into one `NaN`, which would change the values a deduplication passes
   *    on to a later expression that can tell them apart (e.g. `CAST(d AS STRING)`). Also excludes
   *    a `UserDefinedType` whose hidden `sqlType` could wrap floats or non-binary collations.
   */
  protected def tryPartialDeduplicate(plan: LogicalPlan): Option[PartialAggregate] = {
    if (!conf.useHashAggregation || isAlreadyDeduplicated(plan)) {
      return None
    }
    val output = plan.output
    if (output.isEmpty) {
      return None
    }
    val safeToDeduplicate = output.forall { a =>
      hasExactKeyRepresentation(a.dataType) && RowOrdering.isOrderable(a.dataType)
    }
    if (safeToDeduplicate && meetsBenefitRatio(estimatedReductionRatio(output, plan))) {
      Some(PartialAggregate(output, Nil, Nil, plan))
    } else {
      None
    }
  }

  /**
   * Whether `plan` is already deduplicated and should not be wrapped in another full-row dedup
   * [[PartialAggregate]] (see [[tryPartialDeduplicate]]). Returns true for:
   *  - an [[Aggregate]] or [[PartialAggregate]];
   *  - a [[Project]] directly over a [[PartialAggregate]] (unique only within each partition, but
   *    still not deduplicated again);
   *  - a plan whose full output row is already globally unique (`plan.distinctKeys.nonEmpty`, since
   *    every entry in `distinctKeys` is by construction a subset of `plan.output` -- including the
   *    empty `ExpressionSet()` from a 0-key global aggregate).
   */
  private def isAlreadyDeduplicated(plan: LogicalPlan): Boolean = plan match {
    case _: Aggregate | _: PartialAggregate | Project(_, _: PartialAggregate) => true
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
  protected def estimatedReductionRatio(
      groupingAttrs: Seq[Attribute],
      plan: LogicalPlan): Double = {
    plan.stats.rowCount.filter(_ > 0).map { rows =>
      val rowCount = rows.toDouble
      val perOriginNdvs = new IdentityHashMap[LogicalPlan, ArrayBuffer[Double]]()
      val iter = groupingAttrs.iterator
      while (iter.hasNext) {
        expectedDistinctCount(iter.next(), plan, rowCount) match {
          case Some((origin, d)) =>
            perOriginNdvs.computeIfAbsent(origin, _ => new ArrayBuffer[Double]()) += d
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
   * [[DynamicPruning]], which this rule's own optimizer batch only ever sees in its logical
   * `DynamicPruningSubquery` form, inserted well before physical planning rewrites it to
   * `DynamicPruningExpression`) are not estimated by `FilterEstimation` and are traversed through
   * like `IsNotNull`.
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
            !p.isInstanceOf[DynamicPruning] &&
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

  private def findLeaf(plan: LogicalPlan): Option[LeafNode] = plan match {
    case leaf: LeafNode => Some(leaf)
    case Filter(_, child) => findLeaf(child)
    case Project(_, child) => findLeaf(child)
    case _ => None
  }

  // ===============================================================================================
  // DPP broadcast protection & subquery-aware traversal
  // ===============================================================================================

  /**
   * Canonicalized join sides, anywhere in `plan` (and its non-DPP subqueries), whose broadcast a
   * DPP filter may reuse. `PlanDynamicPruningFilters` / `PlanAdaptiveDynamicPruningFilters` only
   * reuse a broadcast whose build side has the exact same result as the
   * [[DynamicPruningSubquery]]'s own build plan -- a snapshot `PartitionPruning` captured when it
   * ran, long before this rule. Reshaping the actual build side after that breaks broadcast reuse
   * (degrading `onlyInBroadcast` filters to `true` and forcing non-`onlyInBroadcast` filters to
   * fall back to a duplicate `SubqueryExec`). A rule that can reshape a join's build side must
   * leave every side in this set alone (together with [[blockedDescendants]], since the frozen
   * build plan may itself contain a nested occurrence, e.g. `Aggregate(Join(...))`).
   *
   * Includes both the build side as it actually appears in the plan (`join.left`/`join.right`,
   * the node the rules check against `blockedSides`) and its DPP-filter-stripped form.
   */
  protected def dppProtectedBroadcastSides(plan: LogicalPlan): Set[LogicalPlan] = {
    if (!conf.exchangeReuseEnabled || !plan.containsPattern(DYNAMIC_PRUNING_SUBQUERY)) {
      return Set.empty
    }
    val dppCanonicalPlans = mutable.HashSet.empty[LogicalPlan]
    val broadcastSides = new ArrayBuffer[LogicalPlan]()
    forEachNodeSkippingDpp(plan) {
      case Filter(condition, _) if condition.containsPattern(DYNAMIC_PRUNING_SUBQUERY) =>
        splitConjunctivePredicates(condition).foreach {
          case dpp: DynamicPruningSubquery =>
            dppReusablePlans(dpp).foreach { p =>
              dppCanonicalPlans += withoutDppFilters(p).canonicalized
            }
          case _ =>
        }
      // Under AQE, a DPP filter does not reuse a null-aware anti join's broadcast (degrading to
      // `true` when `onlyInBroadcast` or a standalone SubqueryExec otherwise). Without AQE,
      // physical planning keeps such a filter, though the filter builds its own broadcast.
      case ExtractSingleColumnNullAwareAntiJoin(_, _) if conf.adaptiveExecutionEnabled =>
      case join: Join =>
        getBroadcastHashJoinBuildSide(join, conf).foreach {
          case BuildLeft => broadcastSides += join.left
          case BuildRight => broadcastSides += join.right
        }
      case _ =>
    }
    if (dppCanonicalPlans.isEmpty) {
      Set.empty
    } else {
      broadcastSides.flatMap { side =>
        val strippedCanon = withoutDppFilters(side).canonicalized
        if (dppCanonicalPlans.contains(strippedCanon)) {
          Seq(side.canonicalized, strippedCanon)
        } else {
          Nil
        }
      }.toSet
    }
  }

  // The plans whose broadcast a DPP filter may reuse: its build plan, and for an `onlyInBroadcast`
  // filter, the source plan of its broadcast value projection.
  private def dppReusablePlans(dpp: DynamicPruningSubquery): Seq[LogicalPlan] =
    dpp.buildQuery +: dpp.usableBroadcastValueProjection.filter(_ => dpp.onlyInBroadcast)
      .map(_.sourcePlan).toSeq

  // `plan` with all DPP filter conjuncts stripped (traversing through `Project`/`Filter`/`Join`
  // so DPP filters pushed below a `Project` by `PushDownPredicates` still match frozen snapshots).
  private def withoutDppFilters(plan: LogicalPlan): LogicalPlan = {
    if (!plan.containsPattern(DYNAMIC_PRUNING_SUBQUERY)) {
      plan
    } else {
      plan.transformUpWithPruning(_.containsPattern(DYNAMIC_PRUNING_SUBQUERY)) {
        case f @ Filter(condition, child)
            if condition.containsPattern(DYNAMIC_PRUNING_SUBQUERY) =>
          val conjuncts = splitConjunctivePredicates(condition)
          val kept = conjuncts.filterNot(_.isInstanceOf[DynamicPruningSubquery])
          if (kept.size == conjuncts.size) {
            f
          } else {
            kept.reduceOption(And).map(Filter(_, child)).getOrElse(child)
          }
      }
    }
  }

  /**
   * Like [[org.apache.spark.sql.catalyst.plans.QueryPlan.transformUpWithSubqueriesAndPruning]],
   * which this deliberately does NOT alias or wrap, because it never descends into a
   * [[DynamicPruningSubquery]]'s build plan, which must stay exactly what `PartitionPruning`
   * captured (see [[dppProtectedBroadcastSides]]) -- using the standard method here would silently
   * reintroduce the broadcast-reuse bug that this method guards against by never descending into
   * those build plans. Does not accept a `RuleId`, because both rules read plan-wide state computed
   * per invocation and run in a `Once` batch (see `TreeNode.transformUpWithPruning`).
   */
  protected def transformUpSkippingDppBuildPlans(
      plan: LogicalPlan,
      cond: TreePatternBits => Boolean)(
      f: PartialFunction[LogicalPlan, LogicalPlan]): LogicalPlan = {
    plan.transformUpWithPruning(cond) {
      case p =>
        val withRewrittenSubqueries = p.transformExpressionsUpWithPruning(t =>
            t.containsPattern(PLAN_EXPRESSION) && cond(t)) {
          case dpp: DynamicPruningSubquery => dpp
          case e: PlanExpression[LogicalPlan @unchecked] =>
            val newSubPlan = transformUpSkippingDppBuildPlans(e.plan, cond)(f)
            if (newSubPlan ne e.plan) e.withNewPlan(newSubPlan) else e
        }
        f.applyOrElse(withRewrittenSubqueries, identity[LogicalPlan])
    }
  }

  /**
   * Visits every node in `plan` and every non-DPP subquery reachable from it, at any nesting
   * depth. Never descends into a [[DynamicPruningSubquery]]'s build plan, which
   * [[dppProtectedBroadcastSides]] protects separately.
   */
  private def forEachNodeSkippingDpp(plan: LogicalPlan)(f: LogicalPlan => Unit): Unit = {
    plan.foreach { node =>
      f(node)
      forEachNonDppSubquery(node)(forEachNodeSkippingDpp(_)(f))
    }
  }

  private def forEachNonDppSubquery(plan: LogicalPlan)(f: LogicalPlan => Unit): Unit = {
    if (plan.containsPattern(PLAN_EXPRESSION)) {
      plan.expressions.filter(_.containsPattern(PLAN_EXPRESSION)).foreach(_.foreach {
        case _: DynamicPruningSubquery =>
        case e: PlanExpression[LogicalPlan @unchecked] => f(e.plan)
        case _ =>
      })
    }
  }

  // ===============================================================================================
  // ReuseExchange conflict census
  // ===============================================================================================

  /**
   * Candidate rewrite proposed by a rule for a matched node during [[computeBlockedPlans]]:
   * `newLeft`/`newRight` are the candidate rewritten children of `join` (`None` if unchanged),
   * and `newAggChild` is the candidate rewritten child of an enclosing `Aggregate` (`None` if
   * unchanged or when the matched node is a bare `Join`).
   */
  protected case class ProposedJoinRewrite(
      join: Join,
      newLeft: Option[LogicalPlan],
      newRight: Option[LogicalPlan],
      newAggChild: Option[LogicalPlan] = None)

  /**
   * Computes the set of canonicalized plans that must not be rewritten in order to preserve both
   * `ReuseExchange` and dynamic partition pruning (DPP) broadcast reuse.
   *
   * Every consumer across `root` (and its non-DPP subqueries) that places an `Exchange` directly
   * over a subtree is keyed by its exact [[ExchangeKey]] `(isBroadcast, child, normKeys)`:
   *  - Certain BroadcastHashJoin (binary-stable keys with no hint or a broadcast hint, or a
   *    broadcastable single-column null-aware anti join): build side only (the streamed side has
   *    no `Exchange`).
   *  - Other equi-joins (shuffle joins, hinted/non-binary-stable equi-joins, and `LeftSingle` or
   *    non-orderable fallbacks): shuffles of both sides on their join keys, plus any broadcast or
   *    nested-loop build side `JoinSelection` may choose.
   *  - Non-equi joins: broadcast of the `getNonEquiJoinBuildSide` side (empty when planned as a
   *    Cartesian product).
   *  - `Window` (with non-empty `partitionSpec`) and grouped `Aggregate`s planned without a
   *    partial phase (all-`PythonUDAF` or `bypassPartialAggregation`): their child with its
   *    proposed rewritten canonical form (`None` when unchanged).
   *
   * Only keys with two or more consumers can ever disagree (`sigs.size > 1`), so a single read-only
   * pass pre-screens `sharedKeys` and skips speculative dry runs completely on plans without shared
   * exchanges (or once every shared key is already blocked). For remaining `activeSharedKeys`,
   * `proposeJoinSides` returns the exact candidate rewritten children under the current blocked set
   * (`None` when unchanged). Any key whose consumers disagree blocks its plan, and all blocked
   * plans (conflicting exchanges plus `dppProtectedSides`) are closed over their descendants and
   * embedded non-DPP subqueries to a fixed point so bottom-up rewrites cannot alter a blocked
   * plan's canonical form before its outer consumer checks the block.
   */
  protected def computeBlockedPlans(
      root: LogicalPlan,
      dppProtectedSides: Set[LogicalPlan])(
      proposeJoinSides: (LogicalPlan, Set[LogicalPlan]) => Option[ProposedJoinRewrite])
    : Set[LogicalPlan] = {
    if (!conf.exchangeReuseEnabled) {
      return Set.empty
    }
    var blocked = blockedDescendants(root, dppProtectedSides)
    var activeSharedKeys =
      collectSharedExchangeKeys(root).filterNot(k => blocked.contains(k.plan))
    var converged = activeSharedKeys.isEmpty
    while (!converged) {
      val consumers = mutable.HashMap.empty[ExchangeKey, mutable.Set[Option[LogicalPlan]]]
      def record(keys: Seq[ExchangeKey], sig: => Option[LogicalPlan]): Unit = {
        val relevant = keys.filter(activeSharedKeys.contains)
        if (relevant.nonEmpty) {
          val s = sig
          relevant.foreach { k =>
            consumers.getOrElseUpdate(k, mutable.Set.empty) += s
          }
        }
      }
      def walk(p: LogicalPlan): Unit = {
        forEachNonDppSubquery(p)(walk)
        val proposal = if (relevantExchangeKeys(p).exists(activeSharedKeys.contains)) {
          proposeJoinSides(p, blocked)
        } else {
          None
        }
        proposal match {
          case Some(ProposedJoinRewrite(j, newLeftOpt, newRightOpt, newAggChildOpt)) =>
            val (leftKeys, rightKeys) = joinExchangeKeys(j)
            record(leftKeys, newLeftOpt.map(_.canonicalized))
            record(rightKeys, newRightOpt.map(_.canonicalized))
            // When matched via an enclosing Aggregate, walk subqueries on the skipped intermediate
            // Project (if any) and Join itself; when matched directly on `j`, `j`'s own subqueries
            // were already walked above.
            p match {
              case Aggregate(_, _, proj @ Project(_, _: Join), _) =>
                forEachNonDppSubquery(proj)(walk)
                forEachNonDppSubquery(j)(walk)
              case Aggregate(_, _, _: Join, _) =>
                forEachNonDppSubquery(j)(walk)
              case _ =>
            }
            p match {
              case a: Aggregate if hasDirectShuffleExchange(a) =>
                record(
                  Seq(makeExchangeKey(isBroadcast = false, a.child, a.groupingExpressions)),
                  newAggChildOpt.map(_.canonicalized))
              case _ =>
            }
            walk(j.left)
            walk(j.right)
          case None =>
            record(directExchangeKeys(p), None)
            p.children.foreach(walk)
        }
      }
      walk(root)

      val added = consumers.collect {
        case (key, sigs) if sigs.size > 1 => key.plan
      }.toSet
      if (added.isEmpty) {
        converged = true
      } else {
        blocked = blocked ++ blockedDescendants(root, added)
        activeSharedKeys = activeSharedKeys.filterNot(k => blocked.contains(k.plan))
        converged = activeSharedKeys.isEmpty
      }
    }
    blocked
  }

  /**
   * Canonical key identifying an `Exchange` that physical planning places directly over `plan`:
   * broadcast (`HashedRelationBroadcastMode(keys)`) vs. shuffle (`HashPartitioning(keys)`).
   */
  private case class ExchangeKey(
      isBroadcast: Boolean,
      plan: LogicalPlan,
      keys: Seq[Expression])

  private def makeExchangeKey(
      isBroadcast: Boolean,
      child: LogicalPlan,
      keys: Seq[Expression]): ExchangeKey = {
    ExchangeKey(
      isBroadcast,
      child.canonicalized,
      keys.map(QueryPlan.normalizeExpressions(_, child.output)))
  }

  private def collectSharedExchangeKeys(root: LogicalPlan): Set[ExchangeKey] = {
    val seen = mutable.HashSet.empty[ExchangeKey]
    val shared = mutable.HashSet.empty[ExchangeKey]
    forEachNodeSkippingDpp(root) { node =>
      directExchangeKeys(node).foreach { k =>
        if (!seen.add(k)) {
          shared += k
        }
      }
    }
    shared.toSet
  }

  private def directExchangeKeys(plan: LogicalPlan): Seq[ExchangeKey] = plan match {
    case j: Join =>
      val (leftKeys, rightKeys) = joinExchangeKeys(j)
      leftKeys ++ rightKeys
    case w: Window if w.partitionSpec.nonEmpty =>
      Seq(makeExchangeKey(isBroadcast = false, w.child, w.partitionSpec))
    case a: Aggregate if hasDirectShuffleExchange(a) =>
      Seq(makeExchangeKey(isBroadcast = false, a.child, a.groupingExpressions))
    case _ => Nil
  }

  private def relevantExchangeKeys(plan: LogicalPlan): Seq[ExchangeKey] = plan match {
    case j: Join => directExchangeKeys(j)
    case a @ Aggregate(_, _, j: Join, _) => directExchangeKeys(a) ++ directExchangeKeys(j)
    case a @ Aggregate(_, _, Project(_, j: Join), _) =>
      directExchangeKeys(a) ++ directExchangeKeys(j)
    case _ => Nil
  }

  private def joinExchangeKeys(j: Join): (Seq[ExchangeKey], Seq[ExchangeKey]) = j match {
    case ExtractEquiJoinKeys(joinType, leftKeys, rightKeys, _, _, _, _, hint) =>
      // Test binary stability directly rather than via `hashJoinSupported`, which logs a warning
      // on unsupported keys and runs on every fixed-point round of `computeBlockedPlans`.
      val keysBinaryStable =
        leftKeys.concat(rightKeys).forall(e => UnsafeRowUtils.isBinaryStable(e.dataType))
      val bhjBuildSide =
        if (keysBinaryStable) getBroadcastHashJoinBuildSide(j, conf) else None
      val bhjCertain = keysBinaryStable &&
        (hint.isEmpty || getBroadcastBuildSide(j, hintOnly = true, conf).isDefined)
      if (bhjCertain && bhjBuildSide.isDefined) {
        // Certain BroadcastHashJoin: only the build side gets a BroadcastExchange; the streamed
        // (probe) side has no Exchange at all and cannot share one with another operator.
        bhjBuildSide.get match {
          case BuildLeft => (Seq(makeExchangeKey(isBroadcast = true, j.left, leftKeys)), Nil)
          case BuildRight => (Nil, Seq(makeExchangeKey(isBroadcast = true, j.right, rightKeys)))
        }
      } else {
        val leftExchanges = ArrayBuffer(makeExchangeKey(isBroadcast = false, j.left, leftKeys))
        val rightExchanges = ArrayBuffer(makeExchangeKey(isBroadcast = false, j.right, rightKeys))
        bhjBuildSide.foreach {
          case BuildLeft => leftExchanges += makeExchangeKey(isBroadcast = true, j.left, leftKeys)
          case BuildRight =>
            rightExchanges += makeExchangeKey(isBroadcast = true, j.right, rightKeys)
        }
        // When SortMergeJoin cannot take the join (`LeftSingle` or non-orderable keys),
        // `JoinSelection` can fall through to BroadcastNestedLoopJoin.
        if (joinType == LeftSingle || !RowOrdering.isOrderable(leftKeys)) {
          val bnljBuildSide =
            getBroadcastNestedLoopJoinBuildSide(hint, joinType)
              .getOrElse(getSmallerSide(j.left, j.right))
          bnljBuildSide match {
            case BuildLeft => leftExchanges += makeExchangeKey(isBroadcast = true, j.left, Nil)
            case BuildRight => rightExchanges += makeExchangeKey(isBroadcast = true, j.right, Nil)
          }
        }
        (leftExchanges.toSeq, rightExchanges.toSeq)
      }
    case ExtractSingleColumnNullAwareAntiJoin(_, rightKeys)
        if canPlanAsBroadcastHashJoin(j, conf) =>
      (Nil, Seq(makeExchangeKey(isBroadcast = true, j.right, rightKeys)))
    case _ =>
      getNonEquiJoinBuildSide(j, conf) match {
        case Some(BuildLeft) => (Seq(makeExchangeKey(isBroadcast = true, j.left, Nil)), Nil)
        case Some(BuildRight) => (Nil, Seq(makeExchangeKey(isBroadcast = true, j.right, Nil)))
        case None => (Nil, Nil)
      }
  }

  // Whether `a` is planned without a pre-shuffle partial phase, placing a ShuffleExchange
  // directly over `a.child` on `a.groupingExpressions`.
  private def hasDirectShuffleExchange(a: Aggregate): Boolean = {
    if (a.groupingExpressions.isEmpty) {
      return false
    }
    val aggExprs = collectAggregates(a)
    val allPythonUdafs =
      aggExprs.nonEmpty && aggExprs.forall(_.aggregateFunction.isInstanceOf[PythonUDAF])
    val hasSessionWindow = a.groupingExpressions.exists {
      case n: NamedExpression => n.metadata.contains(SessionWindow.marker)
      case _ => false
    }
    val bypassedPartial = conf.bypassPartialAggregation &&
      !aggExprs.exists(_.isDistinct) &&
      !aggExprs.exists(_.aggregateFunction.isInstanceOf[PythonAggregate]) &&
      !hasSessionWindow
    allPythonUdafs || bypassedPartial
  }

  protected def collectAggregates(a: Aggregate): Seq[AggregateExpression] = {
    a.aggregateExpressions.flatMap(_.collect { case ae: AggregateExpression => ae })
  }

  /**
   * Closes `blocked` over every descendant of each of its members, including the plans of any
   * non-DPP subquery expressions hosted on those descendants: once a plan is blocked (for either
   * DPP broadcast reuse or `ReuseExchange`), nothing inside it may be rewritten either, since
   * rewriting a child or embedded subquery would change the blocked plan's canonicalized form.
   */
  private def blockedDescendants(root: LogicalPlan, blocked: Set[LogicalPlan]): Set[LogicalPlan] = {
    if (blocked.isEmpty) {
      return blocked
    }
    val result = mutable.Set.empty[LogicalPlan]
    def walk(plan: LogicalPlan, inherited: Boolean): Unit = {
      val isBlocked = inherited || blocked.contains(plan.canonicalized)
      if (isBlocked) {
        result += plan.canonicalized
      }
      forEachNonDppSubquery(plan)(walk(_, isBlocked))
      plan.children.foreach(walk(_, isBlocked))
    }
    walk(root, inherited = false)
    result.toSet
  }
}
