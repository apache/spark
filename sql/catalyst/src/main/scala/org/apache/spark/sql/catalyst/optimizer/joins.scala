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

import scala.annotation.tailrec
import scala.util.control.NonFatal

import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.{HASH_JOIN_KEYS, JOIN_CONDITION}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.planning.{ExtractAllEquiJoinKeys, ExtractEquiJoinKeys, ExtractFiltersAndInnerJoins, ExtractSingleColumnNullAwareAntiJoin}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules._
import org.apache.spark.sql.catalyst.trees.TreePattern._
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.Utils

/**
 * Reorder the joins and push all the conditions into join, so that the bottom ones have at least
 * one condition.
 *
 * The order of joins will not be changed if all of them already have at least one condition.
 *
 * If star schema detection is enabled, reorder the star join plans based on heuristics.
 */
object ReorderJoin extends Rule[LogicalPlan] with PredicateHelper {
  /**
   * Join a list of plans together and push down the conditions into them.
   *
   * The joined plan are picked from left to right, prefer those has at least one join condition.
   *
   * @param input a list of LogicalPlans to inner join and the type of inner join.
   * @param conditions a list of condition for join.
   * @param preferEffectiveJoinConditions whether to prefer effective conditions over
   *                                      filter-like ones; disabled for star joins already
   *                                      ordered by cardinality.
   * @param knownConstraints constraints collected from the input plans and join conditions of
   *                         the joined prefix, used for literal bindings without re-evaluating
   *                         the prefix plan's own constraints.
   */
  @tailrec
  final def createOrderedJoin(
      input: Seq[(LogicalPlan, InnerLike)],
      conditions: Seq[Expression],
      preferEffectiveJoinConditions: Boolean = true,
      knownConstraints: Option[ExpressionSet] = None): LogicalPlan = {
    assert(input.size >= 2)
    if (input.size == 2) {
      val (joinConditions, others) = conditions.partition(canEvaluateWithinJoin)
      val ((left, leftJoinType), (right, rightJoinType)) = (input(0), input(1))
      val innerJoinType = (leftJoinType, rightJoinType) match {
        case (Inner, Inner) => Inner
        case (_, _) => Cross
      }
      val join = Join(left, right, innerJoinType,
        joinConditions.reduceLeftOption(And), JoinHint.NONE)
      if (others.nonEmpty) {
        Filter(others.reduceLeft(And), join)
      } else {
        join
      }
    } else {
      val (left, _) :: rest = input.toList
      // Evaluate constraints only when a literal binding can affect the choice. On recursive
      // calls, use the constraints carried from the previous join instead of computing the
      // constraints of the newly built join, which itself runs constraint inference.
      val needConstraints = preferEffectiveJoinConditions && conf.constraintPropagationEnabled &&
        (knownConstraints.exists(_.nonEmpty) || hasLiteralBinding(conditions) ||
          input.exists { case (plan, _) => hasLiteralBinding(plan) })
      val leftConstraints = if (needConstraints) {
        knownConstraints.getOrElse(left.constraints)
      } else {
        ExpressionSet()
      }
      // A link that only lets constraint inference derive a new candidate-to-literal binding
      // does not restrict the rows of the joined prefix: it acts as a candidate-side filter
      // rather than a relation between the two inputs. Prefer a candidate with a link
      // that is not such a filter-like condition. The link itself is never removed or rewritten;
      // it stays in `conditions` until the join or the filter that covers its references, so
      // this changes the join order at most.
      val linked = rest.view.map { planJoinPair =>
        val plan = planJoinPair._1
        val refs = left.outputSet ++ plan.outputSet
        val links = conditions
          .filterNot(l => l.references.nonEmpty && canEvaluate(l, left))
          .filterNot(r => r.references.nonEmpty && canEvaluate(r, plan))
          .filter(_.references.subsetOf(refs))
        (planJoinPair, links)
      }
      // Find the first join that has an effective condition, falling back to the first one
      // that has a condition at all. A star join already ordered by cardinality keeps that order.
      val conditionalJoin = if (needConstraints) {
        linked
          .find { case ((plan, _), links) =>
            hasEffectiveJoinCondition(left, leftConstraints, plan, links, conditions)
          }
          .orElse(linked.find(_._2.nonEmpty))
          .map(_._1)
      } else {
        linked.find(_._2.nonEmpty).map(_._1)
      }
      // pick the next one if no condition left
      val (right, innerJoinType) = conditionalJoin.getOrElse(rest.head)

      val joinedRefs = left.outputSet ++ right.outputSet
      val (joinConditions, others) = conditions.partition(
        e => e.references.subsetOf(joinedRefs) && canEvaluateWithinJoin(e))
      val joined = Join(left, right, innerJoinType,
        joinConditions.reduceLeftOption(And), JoinHint.NONE)

      // should not have reference to same logical plan
      val nextConstraints = if (needConstraints) {
        Some(leftConstraints ++ right.constraints ++ ExpressionSet(joinConditions))
      } else {
        None
      }
      createOrderedJoin(Seq((joined, Inner)) ++ rest.filterNot(_._1 eq right), others,
        preferEffectiveJoinConditions, nextConstraints)
    }
  }

  /**
   * Whether any condition linking `left` and `candidate` does more than bind a candidate
   * attribute to a literal already bound to an attribute of `left`. For example, `u.pt = v.pt`
   * with `v.pt = 1` a constraint of `left` only gives `u.pt = 1`: it restricts the candidate,
   * not the rows of the joined prefix. A candidate already bound to a literal, or a predicate
   * inferred for `left` instead, keeps the condition effective.
   *
   * The plan constraints already include Catalyst's constraint inference. Local conditions still
   * in `conditions` count as constraints too, since movable filters may have been extracted from
   * either input. Only the existing bindings are read; conditions are never rewritten. The
   * caller disables this preference when constraint propagation is disabled.
   */
  private def hasEffectiveJoinCondition(
      left: LogicalPlan,
      leftConstraints: ExpressionSet,
      candidate: LogicalPlan,
      links: Seq[Expression],
      conditions: Seq[Expression]): Boolean = {
    if (links.isEmpty) {
      false
    } else {
      val localConditions = conditions.filter { c =>
        c.references.nonEmpty && (canEvaluate(c, left) || canEvaluate(c, candidate))
      }
      val constraints = leftConstraints ++ candidate.constraints ++ ExpressionSet(localConditions)
      val bindings = literalBindings(constraints)
      if (bindings.isEmpty) {
        true
      } else {
        def bindsCandidate(candidateAttr: Attribute, otherAttr: Attribute): Boolean =
          candidate.outputSet.contains(candidateAttr) && bindings.contains(otherAttr) &&
            !bindings.contains(candidateAttr)

        links.exists {
          case EqualTo(a: Attribute, b: Attribute) =>
            !bindsCandidate(a, b) && !bindsCandidate(b, a)
          case _ => true
        }
      }
    }
  }

  /**
   * Literal bindings in `constraints`, with one round of propagation over attribute equalities,
   * matching the granularity of the existing constraint inference. Unlike evaluating the
   * constraints of a newly built join, this only walks the equality predicates needed here.
   */
  private def literalBindings(constraints: ExpressionSet): AttributeMap[Literal] = {
    val directBindings = AttributeMap(constraints.collect {
      case EqualTo(a: Attribute, l: Literal) if UnsafeRowUtils.isBinaryStable(a.dataType) => a -> l
      case EqualTo(l: Literal, a: Attribute) if UnsafeRowUtils.isBinaryStable(a.dataType) => a -> l
    }.toMap)
    var bindings = directBindings
    constraints.foreach {
      case EqualTo(a: Attribute, b: Attribute)
          if UnsafeRowUtils.isBinaryStable(a.dataType) &&
            UnsafeRowUtils.isBinaryStable(b.dataType) =>
        (directBindings.get(a), directBindings.get(b)) match {
          case (Some(literal), None) => bindings = bindings + (b -> literal)
          case (None, Some(literal)) => bindings = bindings + (a -> literal)
          case _ =>
        }
      case _ =>
    }
    bindings
  }

  /**
   * Whether an expression or a plan syntactically contains `attr = literal`. This cheap check
   * avoids evaluating the potentially expensive constraints of a plan with no such binding.
   */
  private def hasLiteralBinding(expression: Expression): Boolean = expression.exists {
    case EqualTo(_: Attribute, _: Literal) => true
    case EqualTo(_: Literal, _: Attribute) => true
    case _ => false
  }

  private def hasLiteralBinding(expressions: Seq[Expression]): Boolean =
    expressions.exists(hasLiteralBinding)

  private def hasLiteralBinding(plan: LogicalPlan): Boolean =
    plan.exists(_.expressions.exists(hasLiteralBinding))

  def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsPattern(INNER_LIKE_JOIN), ruleId) {
    // `ExtractFiltersAndInnerJoins` does not flatten a lower join or filter with a condition that
    // may not move (see `splitMovable`), so such conditions are only in the top join or filter.
    // They stay in a filter above all the joins, which takes the place of the top join or filter.
    // `CombineFilters` does not combine a condition that can fail from a filter above into it.
    case p @ ExtractFiltersAndInnerJoins(input, conditions)
        if input.size > 2 && conditions.nonEmpty =>
      // The first join that covers the references of a condition can be below the filter or the
      // join that the condition is written in, where it would be evaluated on rows that a join
      // above removes. So the conditions that may not move (see `splitMovable`) stay in a filter
      // above all the joins. `conditions` are in their written order: the ones of a lower join or
      // filter before the ones above it. A movable condition written after a kept one can not
      // fail, so it goes into a join, and any filter that `createOrderedJoin` adds only has
      // conditions written before the kept ones.
      val (movable, keptAbove) = splitMovable(conditions, input.map(_._1))
      val joined = if (conf.starSchemaDetection && !conf.cboEnabled) {
        val starJoinPlan = StarSchemaDetection.reorderStarJoins(input, conditions)
        if (starJoinPlan.nonEmpty) {
          val rest = input.filterNot(starJoinPlan.contains(_))
          createOrderedJoin(starJoinPlan ++ rest, movable,
            preferEffectiveJoinConditions = false)
        } else {
          createOrderedJoin(input, movable)
        }
      } else {
        createOrderedJoin(input, movable)
      }
      val reordered = keptAbove.reduceLeftOption(And).map(Filter(_, joined)).getOrElse(joined)

      if (p.sameOutput(reordered)) {
        reordered
      } else {
        // Reordering the joins have changed the order of the columns.
        // Inject a projection to make sure we restore to the expected ordering.
        Project(p.output, reordered)
      }
  }
}

/**
 * 1. Elimination of outer joins, if the predicates can restrict the result sets so that
 * all null-supplying rows are eliminated
 *
 * - full outer -> inner if both sides have such predicates
 * - left outer -> inner if the right side has such predicates
 * - right outer -> inner if the left side has such predicates
 * - full outer -> left outer if only the left side has such predicates
 * - full outer -> right outer if only the right side has such predicates
 *
 * 2. Removes outer join if aggregate is from streamed side and duplicate agnostic
 *
 * {{{
 *   SELECT DISTINCT f1 FROM t1 LEFT JOIN t2 ON t1.id = t2.id  ==>  SELECT DISTINCT f1 FROM t1
 * }}}
 *
 * {{{
 *   SELECT t1.c1, max(t1.c2) FROM t1 LEFT JOIN t2 ON t1.c1 = t2.c1 GROUP BY t1.c1  ==>
 *   SELECT t1.c1, max(t1.c2) FROM t1 GROUP BY t1.c1
 * }}}
 *
 * 3. Remove outer join if:
 *   - For a left outer join with only left-side columns being selected and the right side join
 *     keys are unique.
 *   - For a right outer join with only right-side columns being selected and the left side join
 *     keys are unique.
 *
 * {{{
 *   SELECT t1.* FROM t1 LEFT JOIN (SELECT DISTINCT c1 as c1 FROM t) t2 ON t1.c1 = t2.c1  ==>
 *   SELECT t1.* FROM t1
 * }}}
 *
 * An [[ExternalLookupJoin]] is never right or full outer, so only the left outer cases of 1 and
 * 2 apply to it. Case 3 cannot: no lookup side reports distinct keys.
 *
 * This rule should be executed before pushing down the Filter
 */
object EliminateOuterJoin extends Rule[LogicalPlan] with PredicateHelper {

  /**
   * Returns whether the expression returns null or false when all inputs are nulls.
   */
  private def canFilterOutNull(e: Expression): Boolean = {
    if (!e.deterministic || SubqueryExpression.hasCorrelatedSubquery(e)) return false
    val attributes = e.references.toSeq
    val emptyRow = new GenericInternalRow(attributes.length)
    val boundE = BindReferences.bindReference(e, attributes)
    if (boundE.exists(_.isInstanceOf[Unevaluable])) return false

    // some expressions, like map(), may throw an exception when dealing with null values.
    // therefore, we need to handle exceptions.
    try {
      val v = boundE.eval(emptyRow)
      v == null || v == false
    } catch {
      case NonFatal(e) =>
        // cannot filter out null if `where` expression throws an exception with null input
        false
    }
  }

  private def buildNewJoinType(
      filter: Filter,
      left: LogicalPlan,
      right: LogicalPlan,
      joinType: JoinType): JoinType = {
    val conditions = splitConjunctivePredicates(filter.condition) ++ filter.constraints
    val leftConditions = conditions.filter(_.references.subsetOf(left.outputSet))
    val rightConditions = conditions.filter(_.references.subsetOf(right.outputSet))

    lazy val leftHasNonNullPredicate = leftConditions.exists(canFilterOutNull)
    lazy val rightHasNonNullPredicate = rightConditions.exists(canFilterOutNull)

    joinType match {
      case RightOuter if leftHasNonNullPredicate => Inner
      case LeftOuter if rightHasNonNullPredicate => Inner
      case FullOuter if leftHasNonNullPredicate && rightHasNonNullPredicate => Inner
      case FullOuter if leftHasNonNullPredicate => LeftOuter
      case FullOuter if rightHasNonNullPredicate => RightOuter
      case o => o
    }
  }

  private def allDuplicateAgnostic(a: Aggregate): Boolean = {
    a.groupOnly || a.aggregateExpressions.flatMap { e =>
      e.collect {
        case ae: AggregateExpression => ae
      }
    }.forall(ae => ae.isDistinct || EliminateDistinct.isDuplicateAgnostic(ae.aggregateFunction))
  }

  /**
   * The left side of a left outer join. An external lookup join returns every stream row at least
   * once as well, so a duplicate-agnostic aggregate over its stream side does not need it either.
   */
  private object LeftOuterJoinLeftSide {
    def unapply(plan: LogicalPlan): Option[LogicalPlan] = plan match {
      case Join(left, _, LeftOuter, _, _) => Some(left)
      case ExternalLookupJoin(left, _, LeftOuter, _, _, _) => Some(left)
      case _ => None
    }
  }

  def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsAnyPattern(OUTER_JOIN, EXTERNAL_LOOKUP_JOIN), ruleId) {
    case f @ Filter(condition, j @ Join(_, _, RightOuter | LeftOuter | FullOuter, _, _)) =>
      val newJoinType = buildNewJoinType(f, j.left, j.right, j.joinType)
      if (j.joinType == newJoinType) f else Filter(condition, j.copy(joinType = newJoinType))
    // A filter that rejects the null lookup columns of a stream row without a match turns a left
    // outer lookup join into an inner one. This rule only changes the join type. Then
    // PushDownPredicates, in the same batch, moves the filter's lookup-side conjuncts onto the
    // lookup side. Each rule keeps the result on its own, so excluding either one loses only that
    // pushdown.
    case f @ Filter(condition, j @ ExternalLookupJoin(left, right, LeftOuter, _, _, _)) =>
      val newJoinType = buildNewJoinType(f, left, right, LeftOuter)
      if (newJoinType == LeftOuter) f else Filter(condition, j.copy(joinType = newJoinType))

    case a @ Aggregate(_, _, LeftOuterJoinLeftSide(left), _)
        if a.references.subsetOf(left.outputSet) && allDuplicateAgnostic(a) =>
      a.copy(child = left)
    case a @ Aggregate(_, _, Join(_, right, RightOuter, _, _), _)
        if a.references.subsetOf(right.outputSet) && allDuplicateAgnostic(a) =>
      a.copy(child = right)
    case a @ Aggregate(_, _, p @ Project(projectList, LeftOuterJoinLeftSide(left)), _)
        if projectList.forall(_.deterministic) && p.references.subsetOf(left.outputSet) &&
          allDuplicateAgnostic(a) =>
      a.copy(child = p.copy(child = left))
    case a @ Aggregate(_, _, p @ Project(projectList, Join(_, right, RightOuter, _, _)), _)
        if projectList.forall(_.deterministic) && p.references.subsetOf(right.outputSet) &&
          allDuplicateAgnostic(a) =>
      a.copy(child = p.copy(child = right))

    case p @ Project(_, ExtractAllEquiJoinKeys(LeftOuter, _, rightKeys, _, _, left, right, _))
        if right.distinctKeys.exists(_.subsetOf(DistinctKeyVisitor.joinKeySet(rightKeys))) &&
          p.references.subsetOf(left.outputSet) =>
      p.copy(child = left)
    case p @ Project(_, ExtractAllEquiJoinKeys(RightOuter, leftKeys, _, _, _, left, right, _))
        if left.distinctKeys.exists(_.subsetOf(DistinctKeyVisitor.joinKeySet(leftKeys))) &&
          p.references.subsetOf(right.outputSet) =>
      p.copy(child = right)
  }
}

/**
 * PythonUDF in join condition can't be evaluated if it refers to attributes from both join sides.
 * See `ExtractPythonUDFs` for details. This rule will detect un-evaluable PythonUDF and pull them
 * out from join condition.
 */
object ExtractPythonUDFFromJoinCondition extends Rule[LogicalPlan] with PredicateHelper {

  private def hasUnevaluablePythonUDF(expr: Expression, j: Join): Boolean = {
    expr.exists { e =>
      PythonUDF.isScalarPythonUDF(e) && !canEvaluate(e, j.left) && !canEvaluate(e, j.right)
    }
  }

  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformUpWithPruning(
    _.containsAllPatterns(PYTHON_UDF, JOIN)) {
    case j @ Join(_, _, joinType, Some(cond), _) if hasUnevaluablePythonUDF(cond, j) =>
      if (!joinType.isInstanceOf[InnerLike]) {
        // The current strategy supports only InnerLike join because for other types,
        // it breaks SQL semantic if we run the join condition as a filter after join. If we pass
        // the plan here, it'll still get a an invalid PythonUDF RuntimeException with message
        // `requires attributes from more than one child`, we throw firstly here for better
        // readable information.
        throw QueryCompilationErrors.usePythonUDFInJoinConditionUnsupportedError(joinType)
      }
      // If condition expression contains python udf, it will be moved out from
      // the new join conditions.
      val (udf, rest) = splitConjunctivePredicates(cond).partition(hasUnevaluablePythonUDF(_, j))
      val newCondition = if (rest.isEmpty) {
        logWarning(log"The join condition:${MDC(JOIN_CONDITION, cond)} " +
          log"of the join plan contains PythonUDF only," +
          log" it will be moved out and the join plan will be turned to cross join.")
        None
      } else {
        Some(rest.reduceLeft(And))
      }
      val newJoin = j.copy(condition = newCondition)
      joinType match {
        case _: InnerLike => Filter(udf.reduceLeft(And), newJoin)
        case _ =>
          throw QueryCompilationErrors.usePythonUDFInJoinConditionUnsupportedError(joinType)
      }
  }
}

sealed abstract class BuildSide

case object BuildRight extends BuildSide

case object BuildLeft extends BuildSide

trait JoinSelectionHelper extends Logging {

  def getBroadcastBuildSide(
      join: Join,
      hintOnly: Boolean,
      conf: SQLConf): Option[BuildSide] = {
    def shouldBuildLeft(): Boolean = {
      if (hintOnly) {
        hintToBroadcastLeft(join.hint)
      } else {
        canBroadcastBySize(join.left, conf) && !hintToNotBroadcastLeft(join.hint)
      }
    }
    def shouldBuildRight(): Boolean = {
      if (hintOnly) {
        hintToBroadcastRight(join.hint)
      } else {
        canBroadcastBySize(join.right, conf) && !hintToNotBroadcastRight(join.hint)
      }
    }
    getBuildSide(
      canBuildBroadcastLeft(join.joinType) && shouldBuildLeft(),
      canBuildBroadcastRight(join.joinType) && shouldBuildRight(),
      join.left,
      join.right
    )
  }

  def getShuffleHashJoinBuildSide(
      join: Join,
      hintOnly: Boolean,
      conf: SQLConf): Option[BuildSide] = {
    def shouldBuildLeft(): Boolean = {
      if (hintOnly) {
        hintToShuffleHashJoinLeft(join.hint)
      } else {
        (!conf.preferSortMergeJoin && canBuildLocalHashMapBySize(join.left, conf) &&
          muchSmaller(join.left, join.right, conf)) || forceApplyShuffledHashJoin(conf)
      }
    }
    def shouldBuildRight(): Boolean = {
      if (hintOnly) {
        hintToShuffleHashJoinRight(join.hint)
      } else {
        (!conf.preferSortMergeJoin && canBuildLocalHashMapBySize(join.right, conf) &&
          muchSmaller(join.right, join.left, conf)) || forceApplyShuffledHashJoin(conf)
      }
    }
    getBuildSide(
      canBuildShuffledHashJoinLeft(join.joinType) && shouldBuildLeft(),
      canBuildShuffledHashJoinRight(join.joinType) && shouldBuildRight(),
      join.left,
      join.right
    )
  }

  def getBroadcastNestedLoopJoinBuildSide(hint: JoinHint, joinType: JoinType): Option[BuildSide] = {
    if (hintToNotBroadcastAndReplicateLeft(hint) || joinType == LeftSingle) {
      Some(BuildRight)
    } else if (hintToNotBroadcastAndReplicateRight(hint)) {
      Some(BuildLeft)
    } else {
      None
    }
  }

  /**
   * How `JoinSelection` plans `join` when it has no equi-join keys and
   * `canPlanAsBroadcastHashJoin(join, conf)` is false: the side a broadcast nested loop join
   * builds, or `None` for a Cartesian product. Rules that need to know or price the plan a non-equi
   * join gets can share it. Without equi-join keys, only a single-column null-aware anti join can
   * be a broadcast hash join.
   *
   * With hints, it builds a broadcast-hinted side, or else plans a Cartesian product under a
   * shuffle-replicate hint. Otherwise, or if no hint applies, it builds a side small enough to
   * broadcast, or else plans a Cartesian product for an inner join, or else builds the side the
   * join requires or prefers, however large. A side hinted NO_BROADCAST_AND_REPLICATION is never
   * broadcast by size, and the hint rules out a Cartesian product, so the other side is built. Of
   * two candidate sides, it builds the smaller for an inner or full join, the left for a right
   * join, and the right for a left join. A LeftSingle join, though, always builds its right side,
   * the only side `BroadcastNestedLoopJoinExec` can build for it, whatever the hints and sizes.
   */
  def getNonEquiJoinBuildSide(join: Join, conf: SQLConf): Option[BuildSide] = {
    val Join(left, right, joinType, _, hint) = join
    val desiredBuildSide = if (joinType.isInstanceOf[InnerLike] || joinType == FullOuter) {
      getSmallerSide(left, right)
    } else {
      // For perf reasons, `BroadcastNestedLoopJoinExec` prefers to broadcast left side if
      // it's a right join, and broadcast right side if it's a left join.
      // TODO: revisit it. If left side is much smaller than the right side, it may be better
      // to broadcast the left side even if it's a left join.
      if (canBuildBroadcastLeft(joinType)) BuildLeft else BuildRight
    }

    // The side to broadcast by hint, or by size, if any. `BroadcastNestedLoopJoinExec` can't build
    // the left side of a LeftSingle join, so that side never qualifies.
    // TODO: teach `BroadcastNestedLoopJoinExec` to build the left side of a LeftSingle join by
    // detecting more than one match per left row, so a small outer side can be broadcast instead
    // of a large subquery side.
    def broadcastSide(onlyLookingAtHint: Boolean): Option[BuildSide] = {
      val buildLeft = if (joinType == LeftSingle) {
        false
      } else if (onlyLookingAtHint) {
        hintToBroadcastLeft(hint)
      } else {
        canBroadcastBySize(left, conf) && !hintToNotBroadcastAndReplicateLeft(hint)
      }
      val buildRight = if (onlyLookingAtHint) {
        hintToBroadcastRight(hint)
      } else {
        canBroadcastBySize(right, conf) && !hintToNotBroadcastAndReplicateRight(hint)
      }
      if (buildLeft && buildRight) {
        Some(desiredBuildSide)
      } else if (buildLeft) {
        Some(BuildLeft)
      } else if (buildRight) {
        Some(BuildRight)
      } else {
        None
      }
    }

    val cartesianProduct =
      joinType.isInstanceOf[InnerLike] && !hintToNotBroadcastAndReplicate(hint)
    // The last resort could be very slow or OOM. It builds the desired side unless the join
    // requires a particular build side (e.g. NO_BROADCAST_AND_REPLICATION hint).
    def withoutHint: Option[BuildSide] = broadcastSide(onlyLookingAtHint = false).orElse {
      if (cartesianProduct) {
        None
      } else {
        Some(getBroadcastNestedLoopJoinBuildSide(hint, joinType).getOrElse(desiredBuildSide))
      }
    }

    if (hint.isEmpty) {
      withoutHint
    } else {
      broadcastSide(onlyLookingAtHint = true) match {
        case hinted @ Some(_) => hinted
        case None if hintToShuffleReplicateNL(hint) && cartesianProduct => None
        case None => withoutHint
      }
    }
  }

  def getSmallerSide(left: LogicalPlan, right: LogicalPlan): BuildSide = {
    if (right.stats.sizeInBytes <= left.stats.sizeInBytes) BuildRight else BuildLeft
  }

  /**
   * Matches a plan whose output should be small enough to be used in broadcast join.
   */
  def canBroadcastBySize(plan: LogicalPlan, conf: SQLConf): Boolean = {
    val autoBroadcastJoinThreshold = if (plan.stats.isRuntime) {
      conf.getConf(SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD)
        .getOrElse(conf.autoBroadcastJoinThreshold)
    } else {
      conf.autoBroadcastJoinThreshold
    }
    plan.stats.sizeInBytes >= 0 && plan.stats.sizeInBytes <= autoBroadcastJoinThreshold
  }

  def canBuildBroadcastLeft(joinType: JoinType): Boolean = {
    joinType match {
      case _: InnerLike | RightOuter => true
      case _ => false
    }
  }

  def canBuildBroadcastRight(joinType: JoinType): Boolean = {
    joinType match {
      case _: InnerLike | LeftOuter | LeftSingle | LeftSemi | LeftAnti | _: ExistenceJoin => true
      case _ => false
    }
  }

  def canBuildShuffledHashJoinLeft(joinType: JoinType): Boolean = {
    joinType match {
      case _: InnerLike | LeftOuter | FullOuter | RightOuter => true
      case _ => false
    }
  }

  def canBuildShuffledHashJoinRight(joinType: JoinType): Boolean = {
    joinType match {
      case _: InnerLike | LeftOuter | LeftSingle | FullOuter | RightOuter |
           LeftSemi | LeftAnti | _: ExistenceJoin => true
      case _ => false
    }
  }

  protected def hashJoinSupported
      (leftKeys: Seq[Expression], rightKeys: Seq[Expression]): Boolean = {
    val result = leftKeys.concat(rightKeys).forall(e => UnsafeRowUtils.isBinaryStable(e.dataType))
    if (!result) {
      val keysNotSupportingHashJoin = leftKeys.concat(rightKeys).filterNot(
        e => UnsafeRowUtils.isBinaryStable(e.dataType))
      logWarning(log"Hash based joins are not supported due to joining on keys that don't " +
        log"support binary equality. Keys not supporting hash joins: " +
        log"${
          MDC(HASH_JOIN_KEYS, keysNotSupportingHashJoin.map(
            e => e.toString + " due to DataType: " + e.dataType.typeName).mkString(", "))
        }")
    }
    result
  }

  /**
   * The build side a broadcast hash join would use, or `None` when one is ruled out by the join
   * shape, a hint, or its size.
   *
   * For equi-joins, `Some` does not promise the planner picks a broadcast hash join: other hints,
   * unsupported join keys, or AQE can select another strategy. For a single-column null-aware anti
   * join, the dedicated and automatic broadcast thresholds determine eligibility before hints.
   * Callers that only need to know whether a broadcast hash join is possible should use
   * `canPlanAsBroadcastHashJoin`.
   */
  def getBroadcastHashJoinBuildSide(join: Join, conf: SQLConf): Option[BuildSide] = join match {
    case ExtractEquiJoinKeys(_, leftKeys, rightKeys, _, _, _, _, _) =>
      // A shuffle hash hint outranks a size-based broadcast, so it vetoes one. Keys no hash join
      // supports cannot honor that hint either, so it does not veto here; the sizes then still
      // produce an answer, which over-approximates `JoinSelection` (it falls through to a sort
      // merge join). That over-approximation predates this method and is kept deliberately, so
      // that `canPlanAsBroadcastHashJoin` keeps its truth table. `hashJoinSupported` comes last,
      // as it logs a warning for keys that no hash join supports.
      val noShufflePlannedBefore =
        getShuffleHashJoinBuildSide(join, hintOnly = true, conf).isEmpty ||
          !hashJoinSupported(leftKeys, rightKeys)
      getBroadcastBuildSide(join, hintOnly = true, conf).orElse {
        if (noShufflePlannedBefore) getBroadcastBuildSide(join, hintOnly = false, conf) else None
      }
    // `JoinSelection` always builds from the right for this shape. The applicable automatic
    // broadcast threshold floors a nonnegative dedicated threshold. As before, threshold
    // eligibility takes precedence over join hints. This same decision intentionally controls
    // aggregate pushdown. If neither threshold admits the hash join, regular planning may still
    // broadcast the right side for a nested-loop join. The thresholds limit hash relation
    // construction, not all broadcasts.
    case j @ ExtractSingleColumnNullAwareAntiJoin(_, _) =>
      val dedicatedThreshold = conf.nullAwareAntiJoinBroadcastThreshold
      val canBroadcast = dedicatedThreshold < 0 ||
        (dedicatedThreshold > 0 && {
          val rightSize = j.right.stats.sizeInBytes
          rightSize >= 0 && rightSize <= dedicatedThreshold
        }) || canBroadcastBySize(j.right, conf)
      if (canBroadcast) {
        Some(BuildRight)
      } else {
        None
      }
    case _ => None
  }

  def canPlanAsBroadcastHashJoin(join: Join, conf: SQLConf): Boolean =
    getBroadcastHashJoinBuildSide(join, conf).isDefined

  def canPruneLeft(joinType: JoinType): Boolean = joinType match {
    case Inner | LeftSemi | RightOuter => true
    case _ => false
  }

  def canPruneRight(joinType: JoinType): Boolean = joinType match {
    case Inner | LeftSemi | LeftOuter => true
    case _ => false
  }

  def hintToBroadcastLeft(hint: JoinHint): Boolean = {
    hint.leftHint.exists(_.strategy.contains(BROADCAST))
  }

  def hintToBroadcastRight(hint: JoinHint): Boolean = {
    hint.rightHint.exists(_.strategy.contains(BROADCAST))
  }

  def hintToNotBroadcastLeft(hint: JoinHint): Boolean = {
    hint.leftHint.flatMap(_.strategy).exists {
      case NO_BROADCAST_HASH => true
      case NO_BROADCAST_AND_REPLICATION => true
      case _ => false
    }
  }

  def hintToNotBroadcastRight(hint: JoinHint): Boolean = {
    hint.rightHint.flatMap(_.strategy).exists {
      case NO_BROADCAST_HASH => true
      case NO_BROADCAST_AND_REPLICATION => true
      case _ => false
    }
  }

  def hintToShuffleHashJoinLeft(hint: JoinHint): Boolean = {
    hint.leftHint.exists(_.strategy.contains(SHUFFLE_HASH))
  }

  def hintToShuffleHashJoinRight(hint: JoinHint): Boolean = {
    hint.rightHint.exists(_.strategy.contains(SHUFFLE_HASH))
  }

  def hintToShuffleHashJoin(hint: JoinHint): Boolean = {
    hintToShuffleHashJoinLeft(hint) || hintToShuffleHashJoinRight(hint)
  }

  def hintToSortMergeJoin(hint: JoinHint): Boolean = {
    hint.leftHint.exists(_.strategy.contains(SHUFFLE_MERGE)) ||
      hint.rightHint.exists(_.strategy.contains(SHUFFLE_MERGE))
  }

  def hintToShuffleReplicateNL(hint: JoinHint): Boolean = {
    hint.leftHint.exists(_.strategy.contains(SHUFFLE_REPLICATE_NL)) ||
      hint.rightHint.exists(_.strategy.contains(SHUFFLE_REPLICATE_NL))
  }

  def hintToNotBroadcastAndReplicate(hint: JoinHint): Boolean = {
    hintToNotBroadcastAndReplicateLeft(hint) || hintToNotBroadcastAndReplicateRight(hint)
  }

  def hintToNotBroadcastAndReplicateLeft(hint: JoinHint): Boolean = {
    hint.leftHint.exists(_.strategy.contains(NO_BROADCAST_AND_REPLICATION))
  }

  def hintToNotBroadcastAndReplicateRight(hint: JoinHint): Boolean = {
    hint.rightHint.exists(_.strategy.contains(NO_BROADCAST_AND_REPLICATION))
  }

  private def getBuildSide(
      canBuildLeft: Boolean,
      canBuildRight: Boolean,
      left: LogicalPlan,
      right: LogicalPlan): Option[BuildSide] = {
    if (canBuildLeft && canBuildRight) {
      // returns the smaller side base on its estimated physical size, if we want to build the
      // both sides.
      Some(getSmallerSide(left, right))
    } else if (canBuildLeft) {
      Some(BuildLeft)
    } else if (canBuildRight) {
      Some(BuildRight)
    } else {
      None
    }
  }

  /**
   * Matches a plan whose single partition should be small enough to build a hash table.
   *
   * Note: this assume that the number of partition is fixed, requires additional work if it's
   * dynamic.
   */
  private def canBuildLocalHashMapBySize(plan: LogicalPlan, conf: SQLConf): Boolean = {
    plan.stats.sizeInBytes < conf.autoBroadcastJoinThreshold * conf.numShufflePartitions
  }

  /**
   * Returns true if the data size of plan a multiplied by SHUFFLE_HASH_JOIN_FACTOR
   * is smaller than plan b.
   *
   * The cost to build hash map is higher than sorting, we should only build hash map on a table
   * that is much smaller than other one. Since we does not have the statistic for number of rows,
   * use the size of bytes here as estimation.
   */
  private def muchSmaller(a: LogicalPlan, b: LogicalPlan, conf: SQLConf): Boolean = {
    a.stats.sizeInBytes * conf.getConf(SQLConf.SHUFFLE_HASH_JOIN_FACTOR) <= b.stats.sizeInBytes
  }

  /**
   * Returns whether a shuffled hash join should be force applied.
   * The config key is hard-coded because it's testing only and should not be exposed.
   */
  private def forceApplyShuffledHashJoin(conf: SQLConf): Boolean = {
    Utils.isTesting &&
      conf.getConfString("spark.sql.join.forceApplyShuffledHashJoin", "false") == "true"
  }
}
