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

import org.apache.spark.SparkException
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
import org.apache.spark.sql.types.{DataType, Decimal, DecimalType, DoubleType, IntegralType, LongType, NumericType}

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

  /**
   * Matches a [[Join]], optionally wrapped in a [[Project]], as a single shape so the `apply`
   * case doesn't need separate branches for each.
   */
  private object JoinWithOptionalProject {
    def unapply(plan: LogicalPlan): Option[(Option[Seq[NamedExpression]], Join)] = plan match {
      case j: Join => Some((None, j))
      case Project(projectList, j: Join) => Some((Some(projectList), j))
      case _ => None
    }
  }

  private case class PartialSideSpec(
      partialAggExprs: Seq[AggregateExpression],
      bufferAttrs: Seq[Attribute],
      entryByKey: Map[Expression, (DeclarativeAggregate, Seq[Attribute])],
      multAttr: Option[Attribute])

  // A broadcast hash join avoids shuffling the streamed side, so a partial aggregation before it
  // only pays off when row-count statistics prove the join expands rows by more than 2x.
  private def isSupportedJoin(join: Join): Boolean = {
    !canPlanAsBroadcastHashJoin(join, conf) ||
      join.stats.rowCount.exists { joinCnt =>
        join.children.flatMap(_.stats.rowCount).maxOption.exists(maxCnt => joinCnt > maxCnt * 2)
      }
  }

  private def canEvaluateOnly(expr: Expression, plan: LogicalPlan): Boolean =
    expr.references.nonEmpty && canEvaluate(expr, plan)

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

  private def canPushUnconditionallyInternal(expr: Expression): Boolean = expr match {
    case _: AttributeReference | _: Literal | _: ResolvedCollation => true
    case CharVarcharUtils.ReadSidePadding(child, _) => canPushUnconditionallyInternal(child)
    case u: UnscaledValue => u.child.dataType match {
      case DecimalType.Fixed(p, _) if p <= Decimal.MAX_LONG_DIGITS =>
        canPushUnconditionallyInternal(u.child)
      case _ => false
    }
    case _: Alias | _: If | _: CaseWhen =>
      expr.children.forall(canPushUnconditionallyInternal)
    case _ if ExprUtils.isTotalOperator(expr) || isOverflowFreeArithmetic(expr) =>
      expr.children.forall(canPushUnconditionallyInternal)
    case _ => false
  }

  private def splitByChild(
      expressions: Seq[NamedExpression],
      left: LogicalPlan,
      right: LogicalPlan): (Seq[NamedExpression], Seq[NamedExpression], Seq[NamedExpression]) = {
    val (leftExprs, rest) = expressions.partition(canEvaluateOnly(_, left))
    val (rightExprs, remainingExprs) = rest.partition(canEvaluateOnly(_, right))
    (leftExprs, rightExprs, remainingExprs)
  }

  private def deduplicateNamedExpressions(
      expressions: Seq[NamedExpression]): Seq[NamedExpression] = {
    ExpressionSet(expressions).toSeq.map(_.asInstanceOf[NamedExpression])
  }

  private def collectAggregates(a: Aggregate): Seq[AggregateExpression] = {
    a.aggregateExpressions.flatMap(_.collect { case ae: AggregateExpression => ae })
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

  private def toTemplateFunction(targetFn: DeclarativeAggregate): DeclarativeAggregate = {
    val templateFn = CurrentOrigin.withOrigin(targetFn.origin) {
      targetFn match {
        case _: Count => Count(Literal(1))
        case other =>
          val placeholderChildren = other.children.map(c => Literal.create(null, c.dataType))
          other.withNewChildren(placeholderChildren).asInstanceOf[DeclarativeAggregate]
      }
    }
    templateFn.copyTagsFrom(targetFn)
    templateFn
  }

  private def castIfNeeded(e: Expression, dt: DataType): Expression =
    if (e.dataType == dt) e else Cast(e, dt)

  // Builds the 1-row partial buffer expressions for an aggregate whose owning side was NOT
  // pushed, so it can be scaled by the opposite pushed side's multiplicity inside MergeBuffer.
  private def singleRowBufferExprs(fn: DeclarativeAggregate): Seq[Expression] = fn match {
    case DeferredIntegralSum(child, _) =>
      if (child.nullable) {
        val v = castIfNeeded(KnownNotNull(child), LongType)
        Seq(
          If(IsNull(child), Literal(0L), v),
          If(IsNull(child), Literal(0L), ShiftRight(v, Literal(63))),
          IsNull(child))
      } else {
        val v = castIfNeeded(child, LongType)
        Seq(v, ShiftRight(v, Literal(63)), Literal(false))
      }
    case s @ Sum(child, _) =>
      val dt = s.dataType
      if (dt.isInstanceOf[DecimalType]) {
        if (child.nullable) {
          Seq(
            If(IsNull(child), Literal.default(dt), castIfNeeded(KnownNotNull(child), dt)),
            IsNull(child))
        } else {
          Seq(castIfNeeded(child, dt), Literal(false))
        }
      } else {
        Seq(castIfNeeded(child, dt))
      }
    case a @ Average(child, _) =>
      val dt = a.sumDataType
      if (child.nullable) {
        Seq(
          If(IsNull(child), Literal.default(dt), castIfNeeded(KnownNotNull(child), dt)),
          If(IsNull(child), Literal(0L), Literal(1L)))
      } else {
        Seq(castIfNeeded(child, dt), Literal(1L))
      }
    case other =>
      throw SparkException.internalError(
        s"Unsupported aggregate function $other in singleRowBufferExprs")
  }

  private def buildPartialSideSpec(
      sideAggs: Seq[AggregateExpression],
      needMult: Boolean): PartialSideSpec = {
    val partialAggs = new ArrayBuffer[AggregateExpression]()
    val allBuffers = new ArrayBuffer[Attribute]()
    val entryByKey = mutable.LinkedHashMap.empty[Expression, (DeclarativeAggregate, Seq[Attribute])]

    sideAggs.foreach { ae =>
      val key = ae.canonicalized
      if (!entryByKey.contains(key)) {
        val targetFn = toTargetFunction(ae.aggregateFunction)
        val partialAe = ae.copy(aggregateFunction = targetFn, mode = Partial)
        val bufferAttrs = targetFn.aggBufferAttributes.map(_.newInstance())
        partialAggs += partialAe
        allBuffers ++= bufferAttrs
        entryByKey.put(key, (targetFn, bufferAttrs))
      }
    }

    val multAttr = if (needMult) {
      val countOne = AggregateExpression(Count(Literal(1)), Complete, isDistinct = false)
      entryByKey.get(countOne.canonicalized) match {
        case Some((_, Seq(existingCountAttr))) =>
          Some(existingCountAttr)
        case _ =>
          val partialCount = countOne.copy(mode = Partial)
          val countBufAttr = partialCount.aggregateFunction.aggBufferAttributes.head.newInstance()
          partialAggs += partialCount
          allBuffers += countBufAttr
          Some(countBufAttr)
      }
    } else {
      None
    }

    PartialSideSpec(partialAggs.toSeq, allBuffers.toSeq, entryByKey.toMap, multAttr)
  }

  private def pullOutJoinKeys(
      side: String,
      joinKeys: Seq[Expression]): (Seq[Attribute], Seq[NamedExpression]) = {
    val complexJoinKeys = new ArrayBuffer[NamedExpression]()
    val newJoinKeys = joinKeys.map {
      case a: Attribute => a
      case o =>
        val ne = Alias(o, s"_pullout_$side")()
        complexJoinKeys += ne
        ne.toAttribute
    }
    (newJoinKeys, complexJoinKeys.toSeq)
  }

  // Locally collapses a newly-created `Project(upper, child)` with an immediate `Project` child
  // (and strips a no-op identity `Project`) without recursing into deeper descendants or touching
  // unpushed join inputs.
  private def collapseTopProject(
      upper: Seq[NamedExpression],
      child: LogicalPlan): LogicalPlan = {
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

  private def buildPartialSide(
      sidePlan: LogicalPlan,
      sideProjectList: Seq[NamedExpression],
      complexSideJoinKeys: Seq[NamedExpression],
      partialGroupingExps: Seq[Attribute],
      partialAggExprs: Seq[AggregateExpression],
      allBufferAttrs: Seq[Attribute]): PartialAggregate = {
    val rawProjectList = deduplicateNamedExpressions(sideProjectList ++ complexSideJoinKeys)
    val required = AttributeSet(partialGroupingExps ++ partialAggExprs)
    val prunedList = rawProjectList.filter(e => required.contains(e.toAttribute))
    val partialChild = if (prunedList == sidePlan.output) {
      sidePlan
    } else {
      collapseTopProject(prunedList, sidePlan)
    }
    PartialAggregate(partialGroupingExps, partialAggExprs, allBufferAttrs, partialChild)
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
    val projectList = projectListOpt.getOrElse(join.output)
    val joinConditionRefs = join.condition.map(_.references.toSeq).getOrElse(Nil)
    val (leftProjectList, rightProjectList, remainingProjectList) =
      splitByChild(
        deduplicateNamedExpressions(joinConditionRefs ++ projectList), join.left, join.right)

    if (remainingProjectList.nonEmpty) {
      return agg
    }

    val pushedLeftProject = Project(leftProjectList, join.left)
    val pushedRightProject = Project(rightProjectList, join.right)

    // Partition aggregate functions by the side they reference. Every column-referencing
    // aggregate must belong strictly to a single side; zero-ref aggregates (e.g. COUNT(*)) are
    // assigned to a pushed side once benefit ratios and hash-agg eligibility are checked.
    val (noRefAggs, colAggs) = aggExprs.partition(_.references.isEmpty)
    val (leftColAggs, restColAggs) = colAggs.partition(canEvaluate(_, pushedLeftProject))
    val (rightColAggs, crossSideAggs) = restColAggs.partition(canEvaluate(_, pushedRightProject))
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
      splitByChild(agg.groupingExpressions.map(_.asInstanceOf[Attribute]),
        pushedLeftProject, pushedRightProject)

    def benefitRatioForSide(
        sidePlan: LogicalPlan,
        sideKeys: Seq[Expression],
        sideProjectList: Seq[NamedExpression],
        sideGroupingExps: Seq[NamedExpression],
        sideColAggs: Seq[AggregateExpression]): Option[Double] = {
      if (blockedSides.contains(sidePlan.canonicalized) ||
          !sideProjectList.forall(canPushUnconditionally) ||
          !sideColAggs.forall(_.aggregateFunction.children.forall(canPushUnconditionally))) {
        return None
      }
      // Resolve grouping attributes through `sideProjectList` back to underlying expressions of
      // `sidePlan` before checking uniqueness or column stats: `ProjectEstimation` does not
      // propagate `ColumnStat` across complex alias expressions (e.g. from
      // `PullOutGroupingExpressions`).
      val groupSet = AttributeSet(sideGroupingExps)
      val underlyingGroupingExps = sideProjectList.filter(ne => groupSet.contains(ne.toAttribute))
      // Check uniqueness against the actual expressions (unwrapping plain aliases, but not
      // `.references`) so a many-to-one expression like `UPPER(a)` over a unique column `a` is
      // not falsely treated as unique.
      val unwrappedGroupExps = underlyingGroupingExps.map {
        case Alias(child, _) => child
        case other => other
      }
      if (isAlreadyReduced(sidePlan, ExpressionSet(sideKeys ++ unwrappedGroupExps))) {
        return None
      }
      val ratio = estimatedReductionRatio(
        AttributeSet(sideKeys ++ underlyingGroupingExps).toSeq, sidePlan)
      if (meetsBenefitRatio(ratio)) Some(ratio) else None
    }

    val leftBenefit = benefitRatioForSide(
      join.left, leftKeys, leftProjectList, leftGroupingExps, leftColAggs)
    val rightBenefit = benefitRatioForSide(
      join.right, rightKeys, rightProjectList, rightGroupingExps, rightColAggs)

    if (leftBenefit.isEmpty && rightBenefit.isEmpty) {
      return agg
    }

    // Guard against SortAggregateExec fallback (e.g. MIN/MAX/FIRST/LAST on StringType or
    // useHashAggregation = false): a pushed SortAggregateExec adds a full local SortExec with no
    // adaptive partial aggregation bypass.
    def supportsHashForSide(
        sideAggs: Seq[AggregateExpression],
        groupingExps: Seq[Expression]): Boolean = {
      if (!conf.useHashAggregation) {
        return false
      }
      val bufAttrs =
        sideAggs.flatMap(ae => toTargetFunction(ae.aggregateFunction).aggBufferAttributes)
      Aggregate.supportsHashAggregate(bufAttrs, groupingExps)
    }

    val pushLeft =
      leftBenefit.isDefined && supportsHashForSide(leftColAggs, leftKeys ++ leftGroupingExps)
    val pushRight =
      rightBenefit.isDefined && supportsHashForSide(rightColAggs, rightKeys ++ rightGroupingExps)
    if (!pushLeft && !pushRight) {
      return agg
    }

    // Pull out complex join keys only on pushed sides so unpushed join children stay untouched.
    val (newLeftJoinKeys, complexLeftJoinKeys) =
      if (pushLeft) pullOutJoinKeys("left", leftKeys) else (leftKeys, Nil)
    val (newRightJoinKeys, complexRightJoinKeys) =
      if (pushRight) pullOutJoinKeys("right", rightKeys) else (rightKeys, Nil)
    val newCond = newLeftJoinKeys.zip(newRightJoinKeys)
      .map { case (l, r) => EqualTo(l, r): Expression }.reduceLeftOption(And)

    // Assign zero-ref aggregates (e.g. COUNT(*)) to a pushed side (preferring stronger reduction).
    val assignNoRefToLeft = if (pushLeft && pushRight) {
      leftBenefit.get <= rightBenefit.get
    } else {
      pushLeft
    }
    val leftAggs = if (assignNoRefToLeft) leftColAggs ++ noRefAggs else leftColAggs
    val rightAggs = if (assignNoRefToLeft) rightColAggs else rightColAggs ++ noRefAggs

    val needLeftMult = pushLeft && rightAggs.exists(needsMultiplicity)
    val needRightMult = pushRight && leftAggs.exists(needsMultiplicity)

    val leftSpecOpt = if (pushLeft) Some(buildPartialSideSpec(leftAggs, needLeftMult)) else None
    val rightSpecOpt = if (pushRight) Some(buildPartialSideSpec(rightAggs, needRightMult)) else None

    def buildSide(
        sidePlan: LogicalPlan,
        sideProjectList: Seq[NamedExpression],
        newJoinKeys: Seq[Expression],
        complexJoinKeys: Seq[NamedExpression],
        sideGroupingExps: Seq[NamedExpression],
        specOpt: Option[PartialSideSpec]): LogicalPlan = specOpt match {
      case Some(spec) =>
        val groupingAttrs = deduplicateNamedExpressions(
          newJoinKeys.map(_.asInstanceOf[Attribute]) ++ sideGroupingExps)
          .map(_.asInstanceOf[Attribute])
        buildPartialSide(
          sidePlan, sideProjectList, complexJoinKeys,
          groupingAttrs, spec.partialAggExprs, spec.bufferAttrs)
      case None =>
        sidePlan
    }

    val newLeft = buildSide(
      join.left, leftProjectList, newLeftJoinKeys,
      complexLeftJoinKeys, leftGroupingExps, leftSpecOpt)
    val newRight = buildSide(
      join.right, rightProjectList, newRightJoinKeys,
      complexRightJoinKeys, rightGroupingExps, rightSpecOpt)

    // Keep any unpushed side's own aliases above the join so throwing projections on it
    // (e.g. `CAST(dim.s AS INT)`) are never evaluated on unmatched rows.
    val needsPostProject =
      (!pushLeft && leftProjectList.exists(_.isInstanceOf[Alias])) ||
        (!pushRight && rightProjectList.exists(_.isInstanceOf[Alias]))
    val newJoin = join.copy(left = newLeft, right = newRight, condition = newCond)
    if (!preservesBroadcastPlan(join, newJoin, dppProtectedSides)) {
      return agg
    }
    val baseMergeChild = if (needsPostProject) {
      val postList = deduplicateNamedExpressions(
        (if (pushLeft) newLeft.output else leftProjectList) ++
          (if (pushRight) newRight.output else rightProjectList))
      Project(postList, newJoin)
    } else {
      newJoin
    }

    val leftAggKeySet = leftAggs.map(_.canonicalized).toSet
    val leftMultAttr = leftSpecOpt.flatMap(_.multAttr)
    val rightMultAttr = rightSpecOpt.flatMap(_.multAttr)
    val countEvalContext = NumericEvalContext.fromSQLConf(conf)
    // Materialize any non-leaf unpushed aggregate child (e.g. ScalaUDF or ScalarSubquery) once
    // in `mergeChild` so `singleRowBufferExprs` never duplicates it across buffer slots.
    val extraPostAliases = new ArrayBuffer[NamedExpression]()
    val singleRowAliasByKey = mutable.HashMap.empty[Expression, Attribute]
    def extractSingleRowChild(fn: AggregateFunction): AggregateFunction = fn.children match {
      case Seq(child) if !child.isInstanceOf[Attribute] && !child.isInstanceOf[Literal] =>
        val attr = singleRowAliasByKey.getOrElseUpdate(child.canonicalized, {
          val alias = Alias(child, "_single_row_input")()
          extraPostAliases += alias
          alias.toAttribute
        })
        fn.withNewChildren(Seq(attr)).asInstanceOf[AggregateFunction]
      case _ => fn
    }

    def rewriteAggExpr(ae: AggregateExpression): AggregateExpression = {
      val key = ae.canonicalized
      val isLeft = leftAggKeySet.contains(key)
      val (sideSpecOpt, otherMultAttr) =
        if (isLeft) (leftSpecOpt, rightMultAttr) else (rightSpecOpt, leftMultAttr)

      sideSpecOpt match {
        case Some(spec) =>
          val (targetFn, bufAttrs) = spec.entryByKey(key)
          val templateFn = toTemplateFunction(targetFn)
          val multOpt = if (needsMultiplicity(ae)) otherMultAttr else None
          val mergeFn = CurrentOrigin.withOrigin(targetFn.origin) {
            MergeBuffer(templateFn, bufAttrs, multOpt, countEvalContext)
          }
          ae.copy(aggregateFunction = mergeFn, mode = Complete)
        case None =>
          // Owning side was NOT pushed, while the opposite side WAS pushed.
          if (!needsMultiplicity(ae)) {
            // Idempotent (Min/Max/First/Last) over unpushed side is unchanged for m >= 1.
            ae
          } else {
            val m = otherMultAttr.get
            ae.aggregateFunction match {
              case Count(exprs) =>
                val nullableExprs = exprs.filter(_.nullable)
                val singleCount = if (nullableExprs.isEmpty) {
                  m
                } else {
                  If(nullableExprs.map(IsNull).reduce(Or), Literal(0L), m)
                }
                val mergeFn = CurrentOrigin.withOrigin(ae.aggregateFunction.origin) {
                  MergeBuffer(
                    Count(Literal(1)), Seq(singleCount), countEvalContext = countEvalContext)
                }
                ae.copy(aggregateFunction = mergeFn, mode = Complete)
              case fn =>
                val targetFn = toTargetFunction(extractSingleRowChild(fn))
                val templateFn = toTemplateFunction(targetFn)
                val singleBuf = singleRowBufferExprs(targetFn)
                val mergeFn = CurrentOrigin.withOrigin(targetFn.origin) {
                  MergeBuffer(templateFn, singleBuf, Some(m), countEvalContext)
                }
                ae.copy(aggregateFunction = mergeFn, mode = Complete)
            }
          }
      }
    }

    val rewrittenByKey = mutable.HashMap.empty[Expression, AggregateExpression]
    // Force eager evaluation before the side-effecting `rewriteAggExpr` (which populates
    // `extraPostAliases`, read right below): a lazily-evaluated `Seq` (e.g. a `LazyList`) would
    // otherwise defer that side effect past the point `mergeChild` already checked it.
    val newAggExprs = agg.aggregateExpressions.toIndexedSeq.map { expr =>
      expr.transformDown {
        case ae: AggregateExpression =>
          rewrittenByKey.getOrElseUpdate(ae.canonicalized, rewriteAggExpr(ae))
      }.asInstanceOf[NamedExpression]
    }
    val aggRefs = AttributeSet(agg.groupingExpressions ++ newAggExprs)
    val rawMergeChild = if (extraPostAliases.isEmpty) {
      baseMergeChild
    } else {
      Project(baseMergeChild.output ++ extraPostAliases.toSeq, baseMergeChild)
    }
    // Prune and collapse only the Project(s) directly above `newJoin`, never running whole-plan
    // `ColumnPruning` into `newJoin`'s children: rewriting a `COUNT` over an unpushed side can
    // drop references to non-nullable arguments, and pruning that side would change its canonical
    // form relative to a frozen DPP build plan or a `ReuseExchange` twin.
    val mergeChild = rawMergeChild match {
      case Project(pList, child) =>
        collapseTopProject(pList.filter(e => aggRefs.contains(e.toAttribute)), child)
      case other =>
        if (other.outputSet.subsetOf(aggRefs)) {
          other
        } else {
          Project(other.output.filter(aggRefs.contains), other)
        }
    }

    agg.copy(aggregateExpressions = newAggExprs, child = mergeChild)
  }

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

  /** None if neither side of `join` has a beneficial partial dedup, to avoid a no-op rebuild. */
  private def deduplicateJoinChildren(
      join: Join,
      blockedSides: Set[LogicalPlan],
      dppProtectedSides: Set[LogicalPlan]): Option[Join] = {
    val newLeft =
      if (blockedSides.contains(join.left.canonicalized)) None else tryPartialDeduplicate(join.left)
    val newRight =
      if (blockedSides.contains(join.right.canonicalized)) {
        None
      } else {
        tryPartialDeduplicate(join.right)
      }
    if (newLeft.isEmpty && newRight.isEmpty) {
      None
    } else {
      val newJoin =
        join.copy(left = newLeft.getOrElse(join.left), right = newRight.getOrElse(join.right))
      if (preservesBroadcastPlan(join, newJoin, dppProtectedSides)) Some(newJoin) else None
    }
  }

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
        val newPlan = deduplicateJoinChildren(join, blockedSides, dppProtectedSides) match {
          case Some(newJoin) =>
            agg.copy(child = projectListOpt.map(Project(_, newJoin)).getOrElse(newJoin))
          case None => agg
        }
        Some(newPlan)
      case _ => None
    }
  }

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
            agg.groupingExpressions.forall(_.isInstanceOf[Attribute]) &&
            aggExprs.forall(isPushableAggExpr) =>
        Some(pushAggThroughJoin(agg, aggExprs, projectListOpt, leftKeys, rightKeys, join,
          blockedSides, dppProtectedSides))
      case _ => None
    }
  }

  // Shared by both the `computeBlockedPlans` dry run and the real rewrite below: the dry run must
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

  def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.partialAggregationOptimizationEnabled ||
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

    val allPlans = plan +: nonDppSubqueryPlans(plan)
    val dppSides = dppProtectedBroadcastSides(allPlans)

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
          Some((j, None, None))
        } else {
          val newJoin = rewritten.collectFirst { case nj: Join => nj }.get
          val newLeftOpt = if (newJoin.left ne j.left) Some(newJoin.left) else None
          val newRightOpt = if (newJoin.right ne j.right) Some(newJoin.right) else None
          Some((j, newLeftOpt, newRightOpt))
        }
      case _ => None
    }

    transformUpSkippingDppBuildPlans(plan, _.containsAllPatterns(AGGREGATE, JOIN)) {
      // Skip a join that already has a PartialAggregate child (from an earlier application of
      // this rule) to guarantee Once-batch idempotence; per-side uniqueness / existing Aggregate
      // children are checked independently per side in `benefitRatioForSide` /
      // `tryPartialDeduplicate` so an already-unique side does not block pushing the other side.
      case agg @ Aggregate(groupingExps, aggExps, JoinWithOptionalProject(projectListOpt, j), _)
          if isEligibleForPush(agg, groupingExps, aggExps, projectListOpt, j) =>
        rewriteAgg(agg, j, projectListOpt, blockedSides)
    }
  }
}
