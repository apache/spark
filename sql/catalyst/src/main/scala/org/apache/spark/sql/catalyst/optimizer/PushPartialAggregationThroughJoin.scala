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
import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.CurrentOrigin
import org.apache.spark.sql.catalyst.trees.TreePattern.{AGGREGATE, JOIN, PLAN_EXPRESSION}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{Decimal, DecimalType, DoubleType, IntegralType, NumericType}

/**
 * Pushes map-side-only [[PartialAggregate]] operator(s) below one or both sides of an inner
 * equi-join (or a group-only [[PartialAggregate]] below each side of a distinct-only aggregate
 * over an inner, outer, or cross join) to shrink the join's input before it runs.
 *
 * For an inner equi-join where each aggregate function references columns from at most one side:
 *  - Any side whose CBO reduction ratio meets the threshold receives a native `Partial`-mode
 *    [[PartialAggregate]] emitting its own side's aggregation buffers (and, if the opposite side
 *    has non-idempotent aggregates, a `partial_count(1)` row multiplicity).
 *  - This covers all three beneficial shapes seamlessly: pushing the aggregate-owning side (star
 *    join fact table), pushing the opposite non-aggregate side (e.g. an M:N dimension table with
 *    high join-key duplication that would otherwise explode the join), or pushing both sides.
 *  - The original [[Aggregate]] above the join wraps affected aggregate functions in
 *    [[MergeBuffer]] (with optional multiplicity from the opposite side) to merge and finalize
 *    buffers without introducing a second logical aggregate operator.
 */
object PushPartialAggregationThroughJoin extends Rule[LogicalPlan]
  with PartialAggregationHelper {

  def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.partialAggregationOptimizationEnabled ||
        !conf.useHashAggregation ||
        plan.isInstanceOf[Subquery] ||
        !plan.containsAllPatterns(AGGREGATE, JOIN)) {
      // `OptimizeSubqueries` eagerly runs the full optimizer (including this rule) on each
      // subquery, wrapped in a `Subquery` node, well before `MergeSubplans` sees the main plan.
      // Pushing partial aggregation into a subquery at that point, independently of any sibling
      // subquery sharing the same join, can make `MergeSubplans` unable to merge them and can
      // make two occurrences of the same join side diverge, breaking `ReuseExchange` for both.
      // Skip here and defer to the explicit subquery traversal below, which runs once the main
      // plan (and therefore every sibling subquery) is visible, after `MergeSubplans` has run.
      return plan
    }

    val dppSides = dppProtectedBroadcastSides(plan)

    def rewriteAgg(
        agg: Aggregate,
        j: Join,
        projectListOpt: Option[Seq[NamedExpression]],
        blocked: Set[LogicalPlan]): LogicalPlan = {
      val aggExprs = collectAggregates(agg)
      tryPushDistinct(agg, aggExprs, j, projectListOpt, blocked, dppSides)
        .orElse(tryPushAggThroughJoin(agg, aggExprs, j, projectListOpt, blocked, dppSides))
        .getOrElse(agg)
    }

    val blockedSides = computeBlockedPlans(plan, dppSides) {
      case (agg @ Aggregate(groupingExps, aggExps, JoinWithOptionalProject(projectListOpt, j), _),
            blocked)
          if isEligibleForPush(agg, groupingExps, aggExps, projectListOpt, j) =>
        val rewritten = rewriteAgg(agg, j, projectListOpt, blocked)
        if (rewritten eq agg) {
          None
        } else {
          val newAggChild = rewritten.asInstanceOf[Aggregate].child
          val newJoin = newAggChild.collectFirst { case nj: Join => nj }.get
          val newLeftOpt = Option.when(newJoin.left ne j.left)(newJoin.left)
          val newRightOpt = Option.when(newJoin.right ne j.right)(newJoin.right)
          Some(ProposedJoinRewrite(j, newLeftOpt, newRightOpt, Some(newAggChild)))
        }
      case _ => None
    }

    transformUpSkippingDppBuildPlans(plan, _.containsAllPatterns(AGGREGATE, JOIN)) {
      // Skip a join that already has a PartialAggregate child (from an earlier application of
      // this rule) to guarantee Once-batch idempotence; per-side uniqueness / existing Aggregate
      // children are checked independently per side in `eligibleBenefitRatio` /
      // `tryPartialDeduplicate` so an already-unique side does not block pushing the other side.
      case agg @ Aggregate(groupingExps, aggExps, JoinWithOptionalProject(projectListOpt, j), _)
          if isEligibleForPush(agg, groupingExps, aggExps, projectListOpt, j) =>
        rewriteAgg(agg, j, projectListOpt, blockedSides)
    }
  }

  /**
   * Matches a [[Join]], optionally wrapped in a [[Project]], as a single shape so `apply` does not
   * need separate branches for each.
   */
  private object JoinWithOptionalProject {
    def unapply(plan: LogicalPlan): Option[(Option[Seq[NamedExpression]], Join)] = plan match {
      case j: Join => Some((None, j))
      case Project(projectList, j: Join) => Some((Some(projectList), j))
      case _ => None
    }
  }

  // Shared by both the `computeBlockedPlans` dry run and the real rewrite above: the dry run must
  // recognize exactly the `Aggregate(Join(...))` shapes the real rewrite would touch, or the two
  // could disagree about which join sides are actually rewritten.
  private def isEligibleForPush(
      agg: Aggregate,
      groupingExps: Seq[Expression],
      aggExps: Seq[NamedExpression],
      projectListOpt: Option[Seq[NamedExpression]],
      j: Join): Boolean = {
    !agg.isStreaming &&
      !j.children.exists(_.isInstanceOf[PartialAggregate]) &&
      isSupportedJoin(j) &&
      groupingExps.forall(_.deterministic) &&
      aggExps.forall(_.deterministic) &&
      projectListOpt.forall(_.forall(_.deterministic))
  }

  // A broadcast hash join avoids shuffling the streamed side, so a partial aggregation before it
  // only pays off when row-count statistics prove the join expands rows by more than 2x.
  private def isSupportedJoin(join: Join): Boolean = {
    !canPlanAsBroadcastHashJoin(join, conf) ||
      join.stats.rowCount.exists { joinCnt =>
        join.children.flatMap(_.stats.rowCount).maxOption.exists(maxCnt => joinCnt > maxCnt * 2)
      }
  }

  // ===============================================================================================
  // Strategy 1: Distinct-only partial deduplication below joins
  // ===============================================================================================

  private def tryPushDistinct(
      agg: Aggregate,
      aggExprs: Seq[AggregateExpression],
      join: Join,
      projectListOpt: Option[Seq[NamedExpression]],
      blockedSides: Set[LogicalPlan],
      dppProtectedSides: Set[LogicalPlan]): Option[LogicalPlan] = {
    join.joinType match {
      case Inner | LeftOuter | RightOuter | FullOuter | Cross
          if join.condition.forall(_.deterministic) && aggExprs.forall(_.isDistinct) =>
        deduplicateJoinChildren(join, blockedSides, dppProtectedSides).map { newJoin =>
          agg.copy(child = projectListOpt.map(Project(_, newJoin)).getOrElse(newJoin))
        }
      case _ => None
    }
  }

  /** None if neither side of `join` has a beneficial partial dedup, to avoid a no-op rebuild. */
  private def deduplicateJoinChildren(
      join: Join,
      blockedSides: Set[LogicalPlan],
      dppProtectedSides: Set[LogicalPlan]): Option[Join] = {
    def dedupSide(side: LogicalPlan): Option[PartialAggregate] =
      if (blockedSides.contains(side.canonicalized)) None else tryPartialDeduplicate(side)
    val newLeft = dedupSide(join.left)
    val newRight = dedupSide(join.right)
    if (newLeft.isEmpty && newRight.isEmpty) {
      None
    } else {
      val newJoin =
        join.copy(left = newLeft.getOrElse(join.left), right = newRight.getOrElse(join.right))
      if (preservesBroadcastPlan(join, newJoin, dppProtectedSides)) Some(newJoin) else None
    }
  }

  // ===============================================================================================
  // Strategy 2: Partial aggregation pushdown through inner equi-joins
  // ===============================================================================================

  private case class JoinSideInfo(
      name: String,
      plan: LogicalPlan,
      joinKeys: Seq[Expression],
      projectList: Seq[NamedExpression],
      groupingExps: Seq[NamedExpression],
      colAggs: Seq[AggregateExpression])

  private case class PartialSideSpec(
      partialAggExprs: Seq[AggregateExpression],
      bufferAttrs: Seq[Attribute],
      entryByKey: Map[Expression, (DeclarativeAggregate, Seq[Attribute])],
      multAttr: Option[Attribute])

  private case class BuiltSide(
      plan: LogicalPlan,
      joinKeys: Seq[Expression],
      spec: Option[PartialSideSpec])

  private def tryPushAggThroughJoin(
      agg: Aggregate,
      aggExprs: Seq[AggregateExpression],
      join: Join,
      projectListOpt: Option[Seq[NamedExpression]],
      blockedSides: Set[LogicalPlan],
      dppProtectedSides: Set[LogicalPlan]): Option[LogicalPlan] = {
    join match {
      case ExtractEquiJoinKeys(Inner, leftKeys, rightKeys, None, _, _, _, _)
          if join.condition.forall(_.deterministic) &&
            !join.condition.exists(_.containsPattern(PLAN_EXPRESSION)) &&
            ExtractEquiJoinKeys.nullSafeKeysWithNullDefault(leftKeys).isEmpty &&
            agg.groupingExpressions.forall(_.isInstanceOf[Attribute]) &&
            aggExprs.forall(isPushableAggExpr) =>
        Some(pushAggThroughJoin(agg, aggExprs, projectListOpt, leftKeys, rightKeys, join,
          blockedSides, dppProtectedSides))
      case _ => None
    }
  }

  private def pushAggThroughJoin(
      agg: Aggregate,
      aggExprs: Seq[AggregateExpression],
      projectListOpt: Option[Seq[NamedExpression]],
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      join: Join,
      blockedSides: Set[LogicalPlan],
      dppProtectedSides: Set[LogicalPlan]): LogicalPlan = {
    // Stage 1: Partition projections, aggregates, and grouping keys cleanly by join side.
    val projectList = projectListOpt.getOrElse(join.output)
    val joinConditionRefs = join.condition.map(_.references.toSeq).getOrElse(Nil)
    // Keep reference-free aliases (e.g. literal or scalar-subquery grouping keys) above the join
    // rather than routing them into either side's PartialAggregate.
    val (noRefProjectList, refProjectList) =
      deduplicateNamedExpressions(joinConditionRefs ++ projectList).partition(_.references.isEmpty)
    val (leftProjectList, rightProjectList, remainingProjectList) =
      partitionBySide(refProjectList, join.left.outputSet, join.right.outputSet)
    if (remainingProjectList.nonEmpty) {
      return agg
    }

    val leftOut = AttributeSet(leftProjectList.map(_.toAttribute))
    val rightOut = AttributeSet(rightProjectList.map(_.toAttribute))
    // Every column-referencing aggregate must belong strictly to a single side; zero-ref
    // aggregates (e.g. COUNT(*)) are assigned to a pushed side once benefit ratios are computed.
    val (noRefAggs, colAggs) = aggExprs.partition(_.references.isEmpty)
    val (leftColAggs, rightColAggs, crossSideAggs) = partitionBySide(colAggs, leftOut, rightOut)
    if (crossSideAggs.nonEmpty) {
      return agg
    }

    // Zero-ref aggregates will be evaluated on whichever side is pushed (before the join), so
    // their arguments must be safe to evaluate unconditionally (e.g. reject COUNT(raise_error())).
    if (!noRefAggs.forall(_.aggregateFunction.children.forall(canPushUnconditionally))) {
      return agg
    }
    val noRefBufAttrs =
      noRefAggs.flatMap(ae => toTargetFunction(ae.aggregateFunction).aggBufferAttributes)
    if (!Aggregate.isAggregateBufferMutable(DataTypeUtils.fromAttributes(noRefBufAttrs))) {
      return agg
    }

    val (leftGroupingExps, rightGroupingExps, _) =
      partitionBySide(agg.groupingExpressions.map(_.asInstanceOf[Attribute]), leftOut, rightOut)
    val leftSide =
      JoinSideInfo("left", join.left, leftKeys, leftProjectList, leftGroupingExps, leftColAggs)
    val rightSide =
      JoinSideInfo("right", join.right, rightKeys, rightProjectList, rightGroupingExps,
        rightColAggs)

    // Stage 2: Decide which side(s) are eligible and worthwhile to partially aggregate.
    val leftBenefit = eligibleBenefitRatio(leftSide, blockedSides)
    val rightBenefit = eligibleBenefitRatio(rightSide, blockedSides)
    if (leftBenefit.isEmpty && rightBenefit.isEmpty) {
      return agg
    }

    val pushLeft = leftBenefit.isDefined
    val pushRight = rightBenefit.isDefined
    // Assign zero-ref aggregates (e.g. COUNT(*)) to a pushed side (preferring stronger reduction).
    val assignNoRefToLeft = if (pushLeft && pushRight) {
      leftBenefit.get <= rightBenefit.get
    } else {
      pushLeft
    }
    val leftAggs = if (assignNoRefToLeft) leftColAggs ++ noRefAggs else leftColAggs
    val rightAggs = if (assignNoRefToLeft) rightColAggs else rightColAggs ++ noRefAggs

    // Stage 3: Build pushed PartialAggregate side(s) and verify broadcast join choice survives.
    val builtLeft = buildSide(
      leftSide, leftAggs, pushLeft, needMult = pushLeft && rightAggs.exists(needsMultiplicity))
    val builtRight = buildSide(
      rightSide, rightAggs, pushRight, needMult = pushRight && leftAggs.exists(needsMultiplicity))
    val newCond = builtLeft.joinKeys.zip(builtRight.joinKeys)
      .map { case (l, r) => EqualTo(l, r): Expression }.reduceLeftOption(And)
    val newJoin = join.copy(left = builtLeft.plan, right = builtRight.plan, condition = newCond)
    if (!preservesBroadcastPlan(join, newJoin, dppProtectedSides)) {
      return agg
    }

    // Keep reference-free aliases and any unpushed side's own aliases above the join so throwing
    // projections on them (e.g. `CAST(dim.s AS INT)`) are never evaluated on unmatched rows.
    val needsPostProject =
      noRefProjectList.nonEmpty ||
        (!pushLeft && leftProjectList.exists(_.isInstanceOf[Alias])) ||
        (!pushRight && rightProjectList.exists(_.isInstanceOf[Alias]))
    val baseMergeChild = if (needsPostProject) {
      val postList = deduplicateNamedExpressions(
        (if (pushLeft) builtLeft.plan.output else leftProjectList) ++
          (if (pushRight) builtRight.plan.output else rightProjectList) ++
          noRefProjectList)
      Project(postList, newJoin)
    } else {
      newJoin
    }

    // Stage 4: Rewrite the outer Aggregate to merge partial buffers via MergeBuffer.
    rewriteFinalAggregate(agg, aggExprs, leftAggs, builtLeft, builtRight, baseMergeChild)
  }

  private def eligibleBenefitRatio(
      side: JoinSideInfo,
      blockedSides: Set[LogicalPlan]): Option[Double] = {
    if (blockedSides.contains(side.plan.canonicalized) ||
        !side.joinKeys.forall(canPushUnconditionally) ||
        !side.projectList.forall(canPushUnconditionally) ||
        !side.colAggs.forall(_.aggregateFunction.children.forall(canPushUnconditionally))) {
      return None
    }
    // Guard against SortAggregateExec fallback (e.g. MIN/MAX/FIRST/LAST on StringType): a pushed
    // SortAggregateExec adds a full local SortExec with no adaptive partial aggregation bypass.
    val bufAttrs =
      side.colAggs.flatMap(ae => toTargetFunction(ae.aggregateFunction).aggBufferAttributes)
    if (!Aggregate.supportsHashAggregate(bufAttrs, side.joinKeys ++ side.groupingExps)) {
      return None
    }
    // Resolve grouping attributes through `side.projectList` back to underlying expressions of
    // `side.plan` before checking uniqueness or column stats: `ProjectEstimation` does not
    // propagate `ColumnStat` across complex alias expressions (e.g. from
    // `PullOutGroupingExpressions`).
    val groupSet = AttributeSet(side.groupingExps)
    val underlyingGroupingExps = side.projectList.filter(ne => groupSet.contains(ne.toAttribute))
    // Check uniqueness against the actual expressions (unwrapping plain aliases, but not
    // `.references`) so a many-to-one expression like `UPPER(a)` over a unique column `a` is
    // not falsely treated as unique.
    val unwrappedGroupExps = underlyingGroupingExps.map {
      case Alias(child, _) => child
      case other => other
    }
    if (isAlreadyReduced(side.plan, ExpressionSet(side.joinKeys ++ unwrappedGroupExps))) {
      return None
    }
    val ratio = estimatedReductionRatio(
      AttributeSet(side.joinKeys ++ underlyingGroupingExps).toSeq, side.plan)
    if (meetsBenefitRatio(ratio)) Some(ratio) else None
  }

  private def buildSide(
      side: JoinSideInfo,
      sideAggs: Seq[AggregateExpression],
      push: Boolean,
      needMult: Boolean): BuiltSide = {
    if (!push) {
      BuiltSide(side.plan, side.joinKeys, None)
    } else {
      val (newJoinKeys, complexJoinKeys) = pullOutJoinKeys(side)
      val spec = buildPartialSideSpec(sideAggs, needMult)
      val groupingAttrs = deduplicateNamedExpressions(
        newJoinKeys.collect { case a: Attribute => a } ++ side.groupingExps)
        .map(_.asInstanceOf[Attribute])
      val rawProjectList = deduplicateNamedExpressions(side.projectList ++ complexJoinKeys)
      val required = AttributeSet(groupingAttrs ++ spec.partialAggExprs)
      val prunedList = rawProjectList.filter(e => required.contains(e.toAttribute))
      val partialChild = collapseTopProject(prunedList, side.plan)
      val pa = PartialAggregate(groupingAttrs, spec.partialAggExprs, spec.bufferAttrs, partialChild)
      BuiltSide(pa, newJoinKeys, Some(spec))
    }
  }

  private def pullOutJoinKeys(side: JoinSideInfo): (Seq[Expression], Seq[NamedExpression]) = {
    val groupingAttrSet = AttributeSet(side.groupingExps)
    val availableGroupingAttrs =
      groupingAttrSet ++ AttributeSet(side.joinKeys.collect { case a: Attribute => a })
    val (groupingAliases, otherAliases) = side.projectList
      .collect { case a: Alias => a }
      .partition(a => groupingAttrSet.contains(a.toAttribute))
    def findAlias(aliases: Seq[Alias], expr: Expression): Option[Attribute] =
      aliases.find(a => a.child.semanticEquals(expr) && a.dataType == expr.dataType)
        .map(_.toAttribute)

    val complexJoinKeyMap = mutable.LinkedHashMap.empty[Expression, NamedExpression]
    val newJoinKeys = side.joinKeys.map {
      case a: Attribute => a
      case o =>
        // 1. Reuse an existing grouping-key alias (e.g. from `PullOutGroupingExpressions`) so
        //    `PartialAggregate` computes it once and join partitioning aligns with Aggregate.
        // 2. Keep `o` directly on the join when all its references are already exact grouping
        //    attributes, avoiding a redundant grouping key and keeping original column
        //    partitioning/ordering intact.
        // 3. Reuse any other matching alias in `side.projectList`.
        // 4. Otherwise pull `o` out once per distinct canonicalized expression.
        findAlias(groupingAliases, o)
          .orElse(Option.when(
            o.references.nonEmpty &&
              o.references.subsetOf(availableGroupingAttrs) &&
              o.references.forall(a => hasExactKeyRepresentation(a.dataType)))(o))
          .orElse(findAlias(otherAliases, o))
          .getOrElse {
            complexJoinKeyMap
              .getOrElseUpdate(o.canonicalized, Alias(o, s"_pullout_${side.name}")())
              .toAttribute
          }
    }
    (newJoinKeys, complexJoinKeyMap.values.toSeq)
  }

  private def buildPartialSideSpec(
      sideAggs: Seq[AggregateExpression],
      needMult: Boolean): PartialSideSpec = {
    val partialAggs = new ArrayBuffer[AggregateExpression]()
    val allBuffers = new ArrayBuffer[Attribute]()
    val entryByKey = mutable.LinkedHashMap.empty[Expression, (DeclarativeAggregate, Seq[Attribute])]

    def addPartialAgg(ae: AggregateExpression): Seq[Attribute] = {
      entryByKey.getOrElseUpdate(ae.canonicalized, {
        val targetFn = toTargetFunction(ae.aggregateFunction)
        val partialAe = ae.copy(aggregateFunction = targetFn, mode = Partial)
        val bufferAttrs = targetFn.aggBufferAttributes.map(_.newInstance())
        partialAggs += partialAe
        allBuffers ++= bufferAttrs
        (targetFn, bufferAttrs)
      })._2
    }

    sideAggs.foreach(addPartialAgg)
    val multAttr = Option.when(needMult) {
      addPartialAgg(AggregateExpression(Count(Literal(1)), Complete, isDistinct = false)).head
    }
    PartialSideSpec(partialAggs.toSeq, allBuffers.toSeq, entryByKey.toMap, multAttr)
  }

  private def rewriteFinalAggregate(
      agg: Aggregate,
      aggExprs: Seq[AggregateExpression],
      leftAggs: Seq[AggregateExpression],
      builtLeft: BuiltSide,
      builtRight: BuiltSide,
      baseMergeChild: LogicalPlan): Aggregate = {
    val leftAggKeySet = leftAggs.map(_.canonicalized).toSet
    val leftMultAttr = builtLeft.spec.flatMap(_.multAttr)
    val rightMultAttr = builtRight.spec.flatMap(_.multAttr)
    val countEvalContext = NumericEvalContext.fromSQLConf(conf)

    // Materialize every unpushed, multiplicity-scaled aggregate's non-leaf child (e.g. ScalaUDF or
    // ScalarSubquery) once in `mergeChild` in deterministic order so `singleRowBufferExprs` never
    // duplicates it across buffer slots; precompute `rewrittenByKey` in a single pass so the tree
    // transform below is a pure lookup.
    val extraPostAliases = mutable.LinkedHashMap.empty[Expression, Alias]
    val rewrittenByKey = mutable.HashMap.empty[Expression, AggregateExpression]

    def wrapMergeBuffer(
        ae: AggregateExpression,
        targetFn: DeclarativeAggregate,
        bufferExprs: Seq[Expression],
        multOpt: Option[Attribute]): AggregateExpression = {
      val templateFn = MergeBuffer.toTemplateFunction(targetFn)
      val mergeFn = CurrentOrigin.withOrigin(targetFn.origin) {
        MergeBuffer(templateFn, bufferExprs, multOpt, countEvalContext)
      }
      ae.copy(aggregateFunction = mergeFn, mode = Complete)
    }

    def rewriteAggExpr(ae: AggregateExpression): AggregateExpression = {
      val key = ae.canonicalized
      val (sideSpecOpt, otherMultAttr) = if (leftAggKeySet.contains(key)) {
        (builtLeft.spec, rightMultAttr)
      } else {
        (builtRight.spec, leftMultAttr)
      }

      sideSpecOpt match {
        // 1. Owning side was pushed: merge its pre-aggregated partial buffers (scaled by the
        //    opposite side's multiplicity when non-idempotent).
        case Some(spec) =>
          val (targetFn, bufAttrs) = spec.entryByKey(key)
          val multOpt = if (needsMultiplicity(ae)) otherMultAttr else None
          wrapMergeBuffer(ae, targetFn, bufAttrs, multOpt)

        // 2. Owning side was NOT pushed and aggregate is idempotent (Min/Max/First/Last):
        //    unchanged for any multiplicity m >= 1.
        case None if !needsMultiplicity(ae) =>
          ae

        // 3. Owning side was NOT pushed and aggregate is non-idempotent: scale each unpushed row
        //    by the opposite side's multiplicity `m`.
        case None =>
          val m = otherMultAttr.get
          ae.aggregateFunction match {
            case Count(exprs) =>
              val singleCount = exprs.filter(_.nullable).map(IsNull).reduceOption(Or)
                .map(If(_, Literal(0L), m)).getOrElse(m)
              val mergeFn = CurrentOrigin.withOrigin(ae.aggregateFunction.origin) {
                MergeBuffer(
                  Count(Literal(1)), Seq(singleCount), countEvalContext = countEvalContext)
              }
              ae.copy(aggregateFunction = mergeFn, mode = Complete)
            case fn =>
              val liftedFn = fn.children match {
                case Seq(child)
                    if !child.isInstanceOf[Attribute] && !child.isInstanceOf[Literal] =>
                  val alias = extraPostAliases.getOrElseUpdate(
                    child.canonicalized, Alias(child, "_single_row_input")())
                  fn.withNewChildren(Seq(alias.toAttribute)).asInstanceOf[AggregateFunction]
                case _ => fn
              }
              val targetFn = toTargetFunction(liftedFn)
              val singleBuf = MergeBuffer.singleRowBufferExprs(targetFn)
              wrapMergeBuffer(ae, targetFn, singleBuf, Some(m))
          }
      }
    }

    aggExprs.foreach { ae =>
      rewrittenByKey.getOrElseUpdate(ae.canonicalized, rewriteAggExpr(ae))
    }
    val newAggExprs = agg.aggregateExpressions.map { expr =>
      expr.transformDown {
        case ae: AggregateExpression => rewrittenByKey(ae.canonicalized)
      }.asInstanceOf[NamedExpression]
    }
    val aggRefs = AttributeSet(agg.groupingExpressions ++ newAggExprs)
    // Prune and collapse only the Project(s) directly above `newJoin`, never running whole-plan
    // `ColumnPruning` into `newJoin`'s children: rewriting a `COUNT` over an unpushed side can
    // drop references to non-nullable arguments, and pruning that side would change its canonical
    // form relative to a frozen DPP build plan or a `ReuseExchange` twin.
    val mergeChild = if (extraPostAliases.nonEmpty) {
      val upper = baseMergeChild.output.filter(aggRefs.contains) ++ extraPostAliases.values.toSeq
      collapseTopProject(upper, baseMergeChild)
    } else {
      baseMergeChild match {
        case Project(pList, child) =>
          collapseTopProject(pList.filter(e => aggRefs.contains(e.toAttribute)), child)
        case other =>
          collapseTopProject(other.output.filter(aggRefs.contains), other)
      }
    }
    agg.copy(aggregateExpressions = newAggExprs, child = mergeChild)
  }

  // ===============================================================================================
  // Plan & expression helpers
  // ===============================================================================================

  // Conservative PartialAggregate stats keep child rowCount while sizing the output schema, which
  // can either widen a side past `autoBroadcastJoinThreshold` (demoting BroadcastHashJoin to
  // SortMergeJoin) or narrow a wide probe side below a DPP-protected build side (flipping which
  // side is broadcast and breaking DPP broadcast reuse). Reject the rewrite in either case.
  private def preservesBroadcastPlan(
      oldJoin: Join,
      newJoin: Join,
      dppProtectedSides: Set[LogicalPlan]): Boolean = {
    getBroadcastHashJoinBuildSide(oldJoin, conf) match {
      case None => true
      case Some(oldBuildSide) =>
        getBroadcastHashJoinBuildSide(newJoin, conf) match {
          case None => false
          case Some(newBuildSide) if newBuildSide != oldBuildSide =>
            val oldBuildPlan = if (oldBuildSide == BuildLeft) oldJoin.left else oldJoin.right
            !dppProtectedSides.contains(oldBuildPlan.canonicalized)
          case _ => true
        }
    }
  }

  // Locally collapses a newly-created `Project(upper, child)` with an immediate `Project` child
  // (and strips a no-op identity `Project`) without recursing into deeper descendants or touching
  // unpushed join inputs.
  private def collapseTopProject(
      upper: Seq[NamedExpression],
      child: LogicalPlan): LogicalPlan = {
    if (upper == child.output) {
      return child
    }
    val collapsed = child match {
      case p: Project =>
        val lowerNeeded = AttributeSet(upper)
        val prunedLower = p.projectList.filter(e => lowerNeeded.contains(e.toAttribute))
        if (CollapseProject.canCollapseExpressions(
            upper, prunedLower, conf.getConf(SQLConf.COLLAPSE_PROJECT_ALWAYS_INLINE))) {
          Project(CollapseProject.buildCleanedProjectList(upper, prunedLower), p.child)
        } else {
          val lowerPlan =
            if (prunedLower == p.child.output) p.child else Project(prunedLower, p.child)
          Project(upper, lowerPlan)
        }
      case _ =>
        Project(upper, child)
    }
    if (collapsed.projectList == collapsed.child.output) collapsed.child else collapsed
  }

  private def partitionBySide[T <: Expression](
      expressions: Seq[T],
      leftOutput: AttributeSet,
      rightOutput: AttributeSet): (Seq[T], Seq[T], Seq[T]) = {
    val (leftExprs, rest) = expressions.partition(_.references.subsetOf(leftOutput))
    val (rightExprs, remaining) = rest.partition(_.references.subsetOf(rightOutput))
    (leftExprs, rightExprs, remaining)
  }

  private def deduplicateNamedExpressions(
      expressions: Seq[NamedExpression]): Seq[NamedExpression] = {
    ExpressionSet(expressions).toSeq.map(_.asInstanceOf[NamedExpression])
  }

  private def isPushableAggExpr(ae: AggregateExpression): Boolean = ae match {
    case AggregateExpression(fn, Complete, false, None, _) => fn match {
      case Sum(e, _) => e.dataType.isInstanceOf[NumericType]
      case Average(e, _) => e.dataType.isInstanceOf[NumericType]
      case _: Count | _: Min | _: Max | _: First | _: Last => true
      case _ => false
    }
    case _ => false
  }

  private def needsMultiplicity(ae: AggregateExpression): Boolean = ae.aggregateFunction match {
    case _: Min | _: Max | _: First | _: Last => false
    case _ => true
  }

  private def toTargetFunction(fn: AggregateFunction): DeclarativeAggregate = fn match {
    case s @ Sum(child, evalContext)
        if (evalContext.evalMode == EvalMode.ANSI || evalContext.evalMode == EvalMode.TRY) &&
          s.dataType.isInstanceOf[IntegralType] =>
      val deferred = CurrentOrigin.withOrigin(s.origin) {
        DeferredIntegralSum(child, evalContext)
      }
      deferred.copyTagsFrom(s)
      deferred
    case other: DeclarativeAggregate => other
  }

  /**
   * Whether `expr` is safe to evaluate on every row of a pushed join side before the inner join
   * filters any rows out. `UnscaledValue` (inserted by `DecimalAggregates`), CHAR read-side
   * padding, and `If`/`CaseWhen` do not throw on their own (they only throw if a sub-expression
   * does), so they are traversed recursively alongside `ExprUtils.isTotalOperator`.
   */
  private def canPushUnconditionally(expr: Expression): Boolean = {
    expr.deterministic && !expr.containsPattern(PLAN_EXPRESSION) &&
      canPushUnconditionallyInternal(expr)
  }

  private def canPushUnconditionallyInternal(expr: Expression): Boolean = expr match {
    case _: AttributeReference | _: Literal | _: ResolvedCollation => true
    case CharVarcharUtils.ReadSidePadding(child, _) => canPushUnconditionallyInternal(child)
    case u: UnscaledValue => u.child.dataType match {
      case DecimalType.Fixed(p, _) if p <= Decimal.MAX_LONG_DIGITS =>
        canPushUnconditionallyInternal(u.child)
      case _ => false
    }
    case _: Alias | _: If | _: CaseWhen | _: Upper | _: Lower =>
      expr.children.forall(canPushUnconditionallyInternal)
    case _ if ExprUtils.isTotalOperator(expr) || isOverflowFreeArithmetic(expr) =>
      expr.children.forall(canPushUnconditionallyInternal)
    case _ => false
  }

  // Under ANSI mode, Decimal Add/Subtract/Multiply and non-zero-literal Divide report
  // `isTotal == false` even when the output type has enough integer digits that overflow is
  // impossible (e.g. TPC-DS Q23 `ss_quantity * ss_sales_price`, Q11 `a - b`, Q4 `(...) / 2`).
  private def isOverflowFreeArithmetic(expr: Expression): Boolean = expr match {
    case Divide(l, Literal(d: Double, _), _) if l.dataType == DoubleType => d != 0.0
    case b: BinaryArithmetic => (b.left.dataType, b.right.dataType, b.dataType) match {
      case (DecimalType.Fixed(p1, s1), DecimalType.Fixed(p2, s2), DecimalType.Fixed(outP, outS))
          if s1 >= 0 && s2 >= 0 && outS >= 0 =>
        val (i1, i2, outInt) = (p1 - s1, p2 - s2, outP - outS)
        b match {
          case _: Add | _: Subtract => outInt >= math.max(i1, i2) + 1
          case _: Multiply => outInt >= i1 + i2 + (if (outS < s1 + s2) 1 else 0)
          case Divide(_, Literal(d: Decimal, _), _) if !d.isZero =>
            val divScale = if (d.abs >= Decimal.ONE) 0 else s2
            outInt >= i1 + divScale + (if (outS < s1 - divScale) 1 else 0)
          case _ => false
        }
      case _ => false
    }
    case _ => false
  }
}
