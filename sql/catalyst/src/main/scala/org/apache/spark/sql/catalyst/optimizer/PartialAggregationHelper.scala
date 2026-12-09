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
import org.apache.spark.sql.catalyst.plans.{LeftSemiOrAnti, QueryPlan}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.{RuleId, UnknownRuleId}
import org.apache.spark.sql.catalyst.trees.TreePattern.{DYNAMIC_PRUNING_SUBQUERY, PLAN_EXPRESSION}
import org.apache.spark.sql.catalyst.trees.TreePatternBits
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.types.UserDefinedType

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
   *    spill), and does not contain floating-point types: planning normalizes every
   *    `PartialAggregate` grouping key (`NormalizeFloatingNumbers.normalize`), turning `-0.0` into
   *    `0.0` and every `NaN` into one `NaN`, which would change the values a deduplication passes
   *    on to a later expression that can tell them apart (e.g. `CAST(d AS STRING)`). Also excludes
   *    a `UserDefinedType` whose hidden `sqlType` could wrap floats or non-binary collations.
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

  /**
   * All non-DPP subqueries reachable from `plan`, at any nesting depth. Mirrors
   * [[org.apache.spark.sql.catalyst.plans.QueryPlan.subqueriesAll]], but excludes a
   * [[DynamicPruningSubquery]]'s own build plan, which [[dppProtectedBroadcastSides]] protects
   * separately: its `buildQuery` is a snapshot `PartitionPruning` froze for broadcast-reuse
   * matching, and must never be treated as just another subquery to push into.
   */
  def nonDppSubqueryPlans(plan: LogicalPlan): Seq[LogicalPlan] = {
    val direct = plan.flatMap(_.expressions.filter(_.containsPattern(PLAN_EXPRESSION)).flatMap(
      _.collect {
        case _: DynamicPruningSubquery => Nil
        case e: PlanExpression[LogicalPlan @unchecked] => Seq(e.plan)
      }.flatten))
    direct ++ direct.flatMap(nonDppSubqueryPlans)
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

  private def joinExchangeKeys(j: Join): (Option[ExchangeKey], Option[ExchangeKey]) = {
    getBroadcastHashJoinBuildSide(j, conf) match {
      case Some(buildSide) =>
        // BroadcastHashJoin: only the build side gets a BroadcastExchange; the streamed (probe)
        // side has no Exchange at all and cannot share one with another operator.
        val (leftKeys, rightKeys) = j match {
          case ExtractEquiJoinKeys(_, lk, rk, _, _, _, _, _) => (lk, rk)
          case _ => (Nil, Nil)
        }
        buildSide match {
          case BuildLeft => (Some(makeExchangeKey(isBroadcast = true, j.left, leftKeys)), None)
          case BuildRight => (None, Some(makeExchangeKey(isBroadcast = true, j.right, rightKeys)))
        }
      case None =>
        j match {
          case ExtractEquiJoinKeys(_, lk, rk, _, _, _, _, _) =>
            (Some(makeExchangeKey(isBroadcast = false, j.left, lk)),
              Some(makeExchangeKey(isBroadcast = false, j.right, rk)))
          case Join(_, right, LeftSemiOrAnti(_), _, _) =>
            // Non-equi LeftSemi/LeftAnti is planned as BroadcastNestedLoopJoin building right.
            (None, Some(makeExchangeKey(isBroadcast = true, right, Nil)))
          case _ =>
            (None, None)
        }
    }
  }

  // Whether `a` is planned without a pre-shuffle partial phase, placing a ShuffleExchange
  // directly over `a.child` on `a.groupingExpressions`.
  private def hasDirectShuffleExchange(a: Aggregate): Boolean = {
    if (a.groupingExpressions.isEmpty) {
      return false
    }
    val aggExprs = a.aggregateExpressions.flatMap(_.collect { case ae: AggregateExpression => ae })
    val allPythonUdafs =
      aggExprs.nonEmpty && aggExprs.forall(_.aggregateFunction.isInstanceOf[PythonUDAF])
    val hasSessionWindow = a.groupingExpressions.exists {
      case n: NamedExpression => n.metadata.contains(SessionWindow.marker)
      case _ => false
    }
    val bypassedPartial = conf.bypassPartialAggregation &&
      !aggExprs.exists(_.isDistinct) &&
      !hasSessionWindow
    allPythonUdafs || bypassedPartial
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

  /**
   * Closes `blocked` over every descendant of each of its members, including the plans of any
   * non-DPP subquery expressions hosted on those descendants: once a plan is blocked (for either
   * DPP broadcast reuse or `ReuseExchange`), nothing inside it may be rewritten either, since
   * rewriting a child or embedded subquery would change the blocked plan's canonicalized form.
   */
  def blockedDescendants(plans: Seq[LogicalPlan], blocked: Set[LogicalPlan]): Set[LogicalPlan] = {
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
    plans.foreach(walk(_, inherited = false))
    result.toSet
  }

  /**
   * Computes the set of canonicalized plans that must not be rewritten in order to preserve both
   * `ReuseExchange` and dynamic partition pruning (DPP) broadcast reuse.
   *
   * Every consumer across `root` (and its non-DPP subqueries) that places an `Exchange` directly
   * over a subtree is keyed by its exact [[ExchangeKey]] `(isBroadcast, child, normKeys)`:
   *  - BroadcastHashJoin: build side only (the streamed side has no `Exchange`).
   *  - Shuffle join: both sides with their join keys.
   *  - `Window` (with non-empty `partitionSpec`) and grouped `Aggregate`s planned without a
   *    partial phase (all-`PythonUDAF` or `bypassPartialAggregation`): their child with `None`.
   *
   * `proposeJoinSides` returns the exact candidate rewritten `(left, right)` children for a
   * matched node under the current blocked set (`Some(rewritten)` when wrapped, `None` when
   * unchanged). Any `ExchangeKey` whose consumers disagree (`sigs.size > 1`) blocks its plan, and
   * all blocked plans (conflicting exchanges plus `dppProtectedSides`) are closed over their
   * descendants and embedded non-DPP subqueries to a fixed point so bottom-up rewrites cannot
   * alter a blocked plan's canonical form before its outer consumer checks the block.
   */
  protected def computeBlockedPlans(
      root: LogicalPlan,
      dppProtectedSides: Set[LogicalPlan])(
      proposeJoinSides: (LogicalPlan, Set[LogicalPlan]) =>
        Option[(Join, Option[LogicalPlan], Option[LogicalPlan])]): Set[LogicalPlan] = {
    if (!conf.exchangeReuseEnabled) {
      return Set.empty
    }
    var blocked = blockedDescendants(Seq(root), dppProtectedSides)
    var converged = false
    while (!converged) {
      val consumers = mutable.HashMap.empty[ExchangeKey, mutable.Set[Option[LogicalPlan]]]
      def record(keyOpt: Option[ExchangeKey], sig: Option[LogicalPlan]): Unit = {
        keyOpt.foreach { k =>
          consumers.getOrElseUpdate(k, mutable.Set.empty) += sig
        }
      }
      def walk(p: LogicalPlan): Unit = {
        forEachNonDppSubquery(p)(walk)
        proposeJoinSides(p, blocked) match {
          case Some((j, newLeftOpt, newRightOpt)) =>
            val (leftKey, rightKey) = joinExchangeKeys(j)
            record(leftKey, newLeftOpt.map(_.canonicalized))
            record(rightKey, newRightOpt.map(_.canonicalized))
            // Walk subqueries hosted on an intermediate Project or the Join itself.
            if (p.children.headOption.exists(_ ne j)) {
              forEachNonDppSubquery(p.children.head)(walk)
            }
            if (p ne j) {
              forEachNonDppSubquery(j)(walk)
            }
            p match {
              case a: Aggregate if hasDirectShuffleExchange(a) =>
                record(
                  Some(makeExchangeKey(isBroadcast = false, a.child, a.groupingExpressions)), None)
              case _ =>
            }
            walk(j.left)
            walk(j.right)
          case None =>
            p match {
              case j: Join =>
                val (leftKey, rightKey) = joinExchangeKeys(j)
                record(leftKey, None)
                record(rightKey, None)
              case w: Window if w.partitionSpec.nonEmpty =>
                record(Some(makeExchangeKey(isBroadcast = false, w.child, w.partitionSpec)), None)
              case a: Aggregate if hasDirectShuffleExchange(a) =>
                record(
                  Some(makeExchangeKey(isBroadcast = false, a.child, a.groupingExpressions)), None)
              case _ =>
            }
            p.children.foreach(walk)
        }
      }
      walk(root)

      val added = consumers.collect {
        case (key, sigs) if sigs.size > 1 && !blocked.contains(key.plan) => key.plan
      }.toSet
      if (added.isEmpty) {
        converged = true
      } else {
        blocked = blocked ++ blockedDescendants(Seq(root), added)
      }
    }
    blocked
  }

  // `plan` without any top-level DPP filter conjuncts, e.g. after `PushDownPredicates` /
  // `BooleanSimplification` have combined a DPP filter with other predicates into one `Filter`.
  private def withoutDppFilters(plan: LogicalPlan): LogicalPlan = plan match {
    case Filter(condition, child) if condition.containsPattern(DYNAMIC_PRUNING_SUBQUERY) =>
      val newChild = withoutDppFilters(child)
      val kept = splitConjunctivePredicates(condition)
        .filterNot(_.isInstanceOf[DynamicPruningSubquery])
      kept.reduceOption(And).map(Filter(_, newChild)).getOrElse(newChild)
    case _ => plan
  }

  // The plans whose broadcast a DPP filter may reuse: its build plan, and for an `onlyInBroadcast`
  // filter, the source plan of its broadcast value projection.
  private def dppReusablePlans(dpp: DynamicPruningSubquery): Seq[LogicalPlan] =
    dpp.buildQuery +: dpp.usableBroadcastValueProjection.filter(_ => dpp.onlyInBroadcast)
      .map(_.sourcePlan).toSeq

  // The join sides, anywhere in `plan`, that a broadcast hash join could broadcast, paired with
  // their DPP-filter-stripped form (a build side may itself carry an unrelated DPP filter from a
  // different, smaller broadcast join further pruning it).
  private def broadcastablePlans(
      plan: LogicalPlan): Seq[(LogicalPlan, LogicalPlan)] = plan.flatMap {
    // AQE plans a DPP filter as `true` even if a null-aware anti join broadcasts its build plan.
    // Without AQE, physical planning keeps such a filter, though the filter builds its own
    // broadcast.
    case ExtractSingleColumnNullAwareAntiJoin(_, _) if conf.adaptiveExecutionEnabled => Nil
    case join: Join =>
      getBroadcastHashJoinBuildSide(join, conf).map {
        case BuildLeft => join.left
        case BuildRight => join.right
      }.map(side => side -> withoutDppFilters(side)).toSeq
    case _ => Nil
  }

  /**
   * Canonicalized join sides, anywhere in `plans`, whose broadcast a DPP filter anywhere in
   * `plans` may reuse. `PlanDynamicPruningFilters` / `PlanAdaptiveDynamicPruningFilters` only
   * reuse a broadcast whose build side has the exact same result as the
   * [[DynamicPruningSubquery]]'s own build plan -- a snapshot `PartitionPruning` captured when it
   * ran, long before this rule. Reshaping the actual build side after that makes the two diverge,
   * silently turning the filter into `true` (no pruning) at planning time instead of failing
   * loudly. A rule that can reshape a join's build side must leave every side in this set alone
   * (together with [[blockedDescendants]], since the frozen build plan may itself contain a
   * nested occurrence, e.g. `Aggregate(Join(...))`).
   *
   * Includes both the build side as it actually appears in the plan (`join.left`/`join.right`,
   * the one `benefitRatioForSide` is called with) and its DPP-filter-stripped form (what the
   * snapshot is matched against): a build side pruned by another, unrelated DPP filter would
   * otherwise only have its stripped form protected, missing the actual, filter-wrapped node a
   * rule checks against.
   */
  def dppProtectedBroadcastSides(plans: Seq[LogicalPlan]): Set[LogicalPlan] = {
    // Physical planning reuses a broadcast only with exchange reuse on; without it, a DPP filter
    // always degrades to `true` regardless of the build side's shape, so there is nothing to
    // protect.
    if (!conf.exchangeReuseEnabled) {
      return Set.empty
    }
    val dppPlans = plans.flatMap(_.flatMap {
      case Filter(condition, _) =>
        splitConjunctivePredicates(condition).collect { case dpp: DynamicPruningSubquery => dpp }
      case _ => Nil
    }).flatMap(dppReusablePlans)
    if (dppPlans.isEmpty) {
      Set.empty
    } else {
      plans.flatMap(broadcastablePlans).collect {
        case (raw, stripped) if dppPlans.exists(_.sameResult(stripped)) =>
          Seq(raw.canonicalized, stripped.canonicalized)
      }.flatten.toSet
    }
  }

  /**
   * Like [[org.apache.spark.sql.catalyst.plans.QueryPlan.transformUpWithSubqueriesAndPruning]],
   * which this deliberately does NOT alias or wrap, because it differs in a way a caller must not
   * get by accident: (1) it never descends into a [[DynamicPruningSubquery]]'s build plan, which
   * must stay exactly what `PartitionPruning` captured (see [[dppProtectedBroadcastSides]]) --
   * using the standard method here would silently reintroduce the broadcast-reuse bug that guards
   * against; (2) it runs `postProcess` separately on each plan scope (the top-level `plan` and
   * each subquery) that `f` actually rewrote, defaulting to a no-op since not every caller
   * introduces cleanup-worthy `Project`s (e.g. [[DeduplicateRightSideOfLeftSemiAntiJoin]] never
   * does).
   */
  def transformUpSkippingDppBuildPlans(
      plan: LogicalPlan,
      cond: TreePatternBits => Boolean,
      ruleId: RuleId = UnknownRuleId,
      postProcess: LogicalPlan => LogicalPlan = identity)(
      f: PartialFunction[LogicalPlan, LogicalPlan]): LogicalPlan = {
    var changed = false
    val g: PartialFunction[LogicalPlan, LogicalPlan] =
      new PartialFunction[LogicalPlan, LogicalPlan] {
        override def isDefinedAt(x: LogicalPlan): Boolean = true
        override def apply(p: LogicalPlan): LogicalPlan = {
          val withRewrittenSubqueries = p.transformExpressionsUpWithPruning(t =>
              t.containsPattern(PLAN_EXPRESSION) && cond(t)) {
            case dpp: DynamicPruningSubquery => dpp
            case e: PlanExpression[LogicalPlan @unchecked] =>
              val newSubPlan =
                transformUpSkippingDppBuildPlans(e.plan, cond, ruleId, postProcess)(f)
              if (newSubPlan ne e.plan) e.withNewPlan(newSubPlan) else e
          }
          val result = f.applyOrElse(withRewrittenSubqueries, identity[LogicalPlan])
          if (result ne withRewrittenSubqueries) {
            changed = true
          }
          result
        }
      }
    val rewritten = plan.transformUpWithPruning(cond, ruleId)(g)
    if (changed) postProcess(rewritten) else rewritten
  }
}
