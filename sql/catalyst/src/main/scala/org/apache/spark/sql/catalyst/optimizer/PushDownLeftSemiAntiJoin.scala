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
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.trees.TreePattern.LEFT_SEMI_OR_ANTI_JOIN
import org.apache.spark.sql.internal.SQLConf

/**
 * This rule is a variant of [[PushPredicateThroughNonJoin]] which can handle
 * pushing down Left semi and Left Anti joins below the following operators.
 *  1) Project
 *  2) Window
 *  3) Union
 *  4) Aggregate
 *  5) Other permissible unary operators. please see [[PushPredicateThroughNonJoin.canPushThrough]].
 */
object PushDownLeftSemiAntiJoin extends Rule[LogicalPlan]
  with PredicateHelper
  with JoinSelectionHelper {

  /**
   * Marks a [[Union]] of the plan that a user wrote, as opposed to one that a streaming source
   * returns in the plan of a micro-batch, such as a source that reads a part of its data in each
   * [[Union]] branch. Pushing a stream-stream left semi join through a Union plans one stateful
   * join per Union child, so the split must not follow the number of branches that a source
   * returns in a micro-batch (SPARK-62903).
   *
   * A streaming query tags the Unions that its decision to split uses, once, on the plan that
   * the run owns, when it starts (see [[tagUnionsToSplit]]), and not at all when its decision
   * keeps one join or restores the plan of a checkpoint that was written before SPARK-62478.
   * A rule that builds a new Union below the node it returns, instead of rewriting the Union in
   * place, must keep the tag with [[keepUserStreamingUnionTag]].
   */
  val USER_STREAMING_UNION: TreeNodeTag[Boolean] = TreeNodeTag[Boolean]("userStreamingUnion")

  /**
   * Tags every Union in the left input of every stream-stream left semi join of `plan`,
   * following CTE references into their definitions, as the Unions that the join is split over.
   * Other Unions stay untagged, so that a source's Union is flattened into them as before.
   * `plan` must be a copy that the run owns, as the tags stay on its nodes.
   */
  def tagUnionsToSplit(plan: LogicalPlan): Unit = {
    val defs = plan.collect { case d: CTERelationDef => d.id -> d }.toMap
    val seen = mutable.Set[Long]()
    def tagIn(p: LogicalPlan): Unit = p.foreach {
      case u: Union => u.setTagValue(USER_STREAMING_UNION, true)
      case ref: CTERelationRef if seen.add(ref.cteId) => defs.get(ref.cteId).foreach(d => tagIn(d))
      case _ =>
    }
    plan.foreach {
      case j: Join if j.joinType == LeftSemi && j.isStateful => tagIn(j.left)
      case _ =>
    }
  }

  /**
   * Gives `to`, a Union that a rule built in place of the Union `from`, the user-union tag of
   * `from`, and only that tag.
   */
  def keepUserStreamingUnionTag[T <: LogicalPlan](from: LogicalPlan, to: T): T = {
    if (from.getTagValue(USER_STREAMING_UNION).contains(true)) {
      to.setTagValue(USER_STREAMING_UNION, true)
    }
    to
  }

  def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsPattern(LEFT_SEMI_OR_ANTI_JOIN), ruleId) {
    // LeftSemi/LeftAnti over Project
    case j @ Join(p @ Project(pList, gChild), rightOp, LeftSemiOrAnti(joinType), joinCond, hint)
        if pList.forall(_.deterministic) &&
        !pList.exists(ScalarSubquery.hasCorrelatedScalarSubquery) &&
        canPushThroughCondition(Seq(gChild), joinCond, rightOp) =>
      if (joinCond.isEmpty) {
        // No join condition, just push down the Join below Project
        p.copy(child = Join(gChild, rightOp, joinType, joinCond, hint))
      } else {
        val aliasMap = getAliasMap(p)
        // Do not push complex join condition
        if (aliasMap.forall(_._2.child.children.isEmpty)) {
          val newJoinCond = if (aliasMap.nonEmpty) {
            Option(replaceAlias(joinCond.get, aliasMap))
          } else {
            joinCond
          }
          p.copy(child = Join(gChild, rightOp, joinType, newJoinCond, hint))
        } else {
          j
        }
      }

    // LeftSemi/LeftAnti over Aggregate, only push down if join can be planned as broadcast join.
    // A stream-stream join stays above a streaming Aggregate: whether it can be broadcast depends
    // on the size of the right input in each micro-batch, such as the empty relation of a source
    // without data, so pushing it down would change the stateful operators between micro-batches.
    case join @ Join(agg: Aggregate, rightOp, LeftSemiOrAnti(_), joinCond, _)
        if agg.aggregateExpressions.forall(_.deterministic) && agg.groupingExpressions.nonEmpty &&
          !agg.aggregateExpressions.exists(ScalarSubquery.hasCorrelatedScalarSubquery) &&
          (!join.isStateful ||
            conf.getConf(SQLConf.CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_AGGREGATE)) &&
          canPushThroughCondition(agg.children, joinCond, rightOp) &&
          canPlanAsBroadcastHashJoin(join, conf) =>
      val aliasMap = getAliasMap(agg)
      val canPushDownPredicate = (predicate: Expression) => {
        val replaced = replaceAlias(predicate, aliasMap)
        predicate.references.nonEmpty &&
          replaced.references.subsetOf(agg.child.outputSet ++ rightOp.outputSet)
      }
      val makeJoinCondition = (predicates: Seq[Expression]) => {
        replaceAlias(predicates.reduce(And), aliasMap)
      }
      pushDownJoin(join, canPushDownPredicate, makeJoinCondition)

    // LeftSemi/LeftAnti over Window
    case join @ Join(w: Window, rightOp, LeftSemiOrAnti(_), _, _)
        if w.partitionSpec.forall(_.isInstanceOf[AttributeReference]) =>
      val partitionAttrs =
        PushPredicateThroughNonJoin.pushablePartitionAttrs(w) ++ rightOp.outputSet
      pushDownJoin(join, _.references.subsetOf(partitionAttrs), _.reduce(And))

    // LeftSemi/LeftAnti over Union. Pushing a stream-stream join down plans one stateful join per
    // Union child, and each owns state keyed by its operator id, so a checkpoint only fits the
    // plan with the number of joins it was written with. Each of those joins reads its own copy
    // of the right input. A new query pushes a left semi join down, so that each join judges its
    // Union child's rows by that child's own watermark, as Spark 4.3 does (SPARK-62903), but only
    // over a Union of the plan that the user wrote (see [[USER_STREAMING_UNION]]): a source can
    // return a Union in the plan of a micro-batch, and its number of children can differ between
    // micro-batches. The streaming query decides once, when it first starts, whether the copies of
    // the right input give the same rows, or differ only as in Spark 4.3, and whether a Union input
    // holds a stream-stream join, a static relation, also in a subquery, such as a join with a
    // streaming plan or a LATERAL subquery, or a streaming aggregation when the query allows a
    // stateful join below one, that the split join would be pushed through, and whether the
    // query lets the optimizer prune a union input without data, which changes the number of
    // joins (see [[hasStatefulLeftSemiJoinThatCannotBeSplit]]), and whether the output watermark
    // check of stream-stream joins accepts the plan that splits the join (see
    // `LeftSemiJoinSplitStartupCheck`), and the checkpoint records the decision in the conf. This
    // rule follows the conf only: the plan of a micro-batch holds the
    // batch timestamp, the batch of each source and, for a source without data, an empty relation
    // in place of the operators above it, so a decision made here could differ between
    // micro-batches and change the number of joins.
    case join @ Join(union: Union, rightOp, LeftSemiOrAnti(joinType), joinCond, hint)
        if canPushThroughCondition(union.children, joinCond, rightOp) &&
          (!join.isStateful ||
            conf.getConf(SQLConf.CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_UNION) ||
            (joinType == LeftSemi &&
              conf.getConf(SQLConf.CAN_PUSH_STATEFUL_LEFT_SEMI_JOIN_THROUGH_STREAMING_UNION) &&
              union.getTagValue(USER_STREAMING_UNION).contains(true))) =>
      if (joinCond.isEmpty) {
        // Push down the Join below Union
        val newGrandChildren = union.children.map { Join(_, rightOp, joinType, joinCond, hint) }
        union.withNewChildren(newGrandChildren)
      } else {
        val output = union.output
        val newGrandChildren = union.children.map { grandchild =>
          val newCond = joinCond.get transform {
            case e if output.exists(_.semanticEquals(e)) =>
              grandchild.output(output.indexWhere(_.semanticEquals(e)))
          }
          assert(newCond.references.subsetOf(grandchild.outputSet ++ rightOp.outputSet))
          Join(grandchild, rightOp, joinType, Option(newCond), hint)
        }
        union.withNewChildren(newGrandChildren)
      }

    // A Python UDTF can require its TABLE argument's ordering for correctness.
    // A pushed join may remove that ordering before the UDTF is evaluated.
    case join @ Join(Generate(_: PythonUDTF, _, _, _, _, _), _, LeftSemiOrAnti(_), _, _) =>
      join

    // LeftSemi/LeftAnti over UnaryNode
    case join @ Join(u: UnaryNode, rightOp, LeftSemiOrAnti(_), _, _)
        if PushPredicateThroughNonJoin.canPushThrough(u) && u.expressions.forall(_.deterministic) =>
      val validAttrs = u.child.outputSet ++ rightOp.outputSet
      pushDownJoin(join, _.references.subsetOf(validAttrs), _.reduce(And))
  }

  /**
   * Whether the copies of `plan` give the same rows, so that each join of a stream-stream left
   * semi join split per Union child can read its own copy of `plan` as the right input. The
   * copies can give different rows only in cases where Spark 4.3, which splits every such join,
   * does too, and where each copy still gives a valid answer: a limit or a sample, a
   * deduplication on some of the columns (which of several rows with a key it keeps), an
   * aggregate function that depends on the order of its input rows, such as a sum of doubles,
   * `first` or `collect_list`, and a static input that is not repeatable (a table that changes
   * between two reads, or a source that gives other rows on each scan). Otherwise the check holds
   * for operators that compute their output rows from the same input rows with deterministic
   * expressions:
   *  - projections, filters, watermarks, Unions, `Expand`, `Generate`, repartitions, sorts,
   *    `Distinct`, `Intersect`, `Except`, limits, samples, and the aliases, views and hints that
   *    analysis leaves;
   *  - stateful operators that build the same state from the same rows in the same micro-batches:
   *    deduplications (`dropDuplicates`, `dropDuplicatesWithinWatermark`), joins and
   *    aggregations. The order-dependent aggregate functions named above did not give different
   *    values in a probe: `first` and `collect_list` over a repartition, with exchange reuse off,
   *    gave the same rows in both copies;
   *  - streaming sources, and every static leaf other than a CTE reference: in-memory relations,
   *    tables, `Range`, the relation of an RDD, and the scan of a data source, also one whose scan
   *    runs user code, such as a Python data source. Each copy reads such a leaf, as Spark 4.3
   *    reads it in each copy.
   * Every other operator fails the check, among them windows, and object and Python operators
   * that run user code, and so do non-deterministic expressions in `plan`, and a CTE reference
   * that the optimizer does not inline. This also rejects right inputs whose copies would give the
   * same rows, such as `rand() >= 0` or a typed `map` of a pure function, because the check can't
   * tell them from the ones whose copies differ. Accepting them, for example an expression that
   * Spark can prove constant, is deferred to a follow-up. A Scala or Python UDF with deterministic
   * arguments passes the check in an operator listed above unless it is marked non-deterministic.
   * The plans of the subquery expressions of an operator are checked too: each split join gets
   * its own copy of such a plan, so a window or an operator that runs user code in it fails the
   * check as it does in the right input's own tree.
   */
  def canCopyRightInput(plan: LogicalPlan): Boolean = !plan.exists {
    case _: CTERelationRef => true
    case _: LeafNode => false
    case p @ (_: Project | _: Filter | _: EventTimeWatermark | _: Union | _: Expand |
        _: Generate | _: RepartitionOperation | _: RebalancePartitions | _: SubqueryAlias |
        _: View | _: ResolvedHint | _: Deduplicate | _: DeduplicateWithinWatermark | _: Join |
        _: Sort | _: Distinct | _: Intersect | _: Except | _: Sample | _: GlobalLimit |
        _: LocalLimit | _: Aggregate) =>
      !p.expressions.forall(_.deterministic) || p.expressions.exists(_.exists {
        case s: SubqueryExpression => !canCopyRightInput(s.plan)
        case _ => false
      })
    case _ => true
  }

  /**
   * Whether `plan`, the left input of one stream-stream left semi join, has a streaming Union
   * input that holds an operator that a split semi join can be pushed through, with a result
   * that one join over the Union does not have. A Union that is not streaming, such as a union of
   * static tables that a join of the left input reads, is not one of them: no join is split over
   * it, and the inputs of a streaming Union read static relations through it. The check matches
   * such an operator anywhere in a streaming Union input,
   * also below an operator that the semi join is not pushed through, such as a watermark or a
   * deduplication:
   *  - a stream-stream inner, left outer, right outer or full outer join. The split semi join is
   *    pushed below such a join by [[PushLeftSemiLeftAntiThroughJoin]], after
   *    `EliminateOuterJoin` has narrowed a full outer join with the not-null filter that the semi
   *    join's condition gives. Below the join, the split semi join evicts the input by the column
   *    that its condition bounds, and when that is not the event time by which the join drops the
   *    input's late rows, the output of the split semi join has no cutoff on that event time, and
   *    the query fails when its first micro-batch is planned
   *    (`STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF`).
   *  - a relation that is not streaming, also in the plan of a subquery expression: a join of a
   *    streaming plan with a static one, of any type, a LATERAL subquery or a correlated scalar
   *    subquery over a static plan. [[PushLeftSemiLeftAntiThroughJoin]] moves a split semi join
   *    onto the static side when the semi join's condition reads only that side's columns, and
   *    `static LEFT SEMI streaming` keeps no state and emits its rows again in every micro-batch
   *    in which the streaming side has the key, so the stream-stream join that the join above it
   *    becomes outputs the rows of the other side again. Each micro-batch's optimizer rewrites a
   *    LATERAL subquery or a correlated scalar subquery into such a join, which the analyzed plan
   *    does not show as a `Join`.
   *  - a streaming aggregation, only when `canPushThroughAggregate` is true, the value of
   *    [[SQLConf.CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_AGGREGATE]] for the query. The Aggregate
   *    case of this rule then pushes a join below an aggregate when the join can be planned as a
   *    broadcast hash join, which holds in a micro-batch in which the right input has no data, as
   *    its batch plan is then an empty relation. The stateful operators of the query would then
   *    differ from one micro-batch to the next, and the query fails to load its state
   *    (`CANNOT_LOAD_STATE_STORE`). A SQL `DISTINCT` or `UNION` is still a `Distinct` in the
   *    analyzed plan, which the optimizer replaces with an aggregation before this rule runs in a
   *    micro-batch, so it counts as one. Without the setting, a stateful join stays above a
   *    streaming aggregate in every micro-batch (SPARK-63142), so a split join is safe there.
   */
  private def hasUnionInputThatCannotBeSplit(
      plan: LogicalPlan,
      canPushThroughAggregate: Boolean): Boolean = plan.exists {
    // TODO(SPARK-63472): Narrow the static relation case once PushLeftSemiLeftAntiThroughJoin no
    // longer pushes a stream-stream left semi join onto a static side. Until then it keeps one
    // join for every union input that reads a static relation, also for inputs whose static side
    // the split semi join can never reach: an IN or EXISTS subquery, which becomes a left semi,
    // left anti or existence join that the split semi join does not cross, an uncorrelated
    // scalar subquery, which never becomes a join, and a stream-static left semi or anti join. A
    // union input that reads no streaming relation still needs one join after that fix, as
    // splitting would join it as `static LEFT SEMI streaming`, which repeats its rows.
    case u: Union if u.isStreaming => u.children.exists(c => readsStaticRelation(c) || c.exists {
      // TODO(SPARK-63341): Drop this case, so that LeftSemiJoinSplitStartupCheck decides a union
      // input that holds a stream-stream join: when a new query starts, it runs the output
      // watermark check of the first micro-batch on the plan that splits the join, and keeps one
      // join when that check rejects the plan. The case stays until that check has shipped, as
      // the joins that only this case keeps as one join would then be split wherever the check
      // accepts the plan or gives no verdict: some of them, which run with one join, could fail
      // the watermark direction check when the query starts, and where the check gives no
      // verdict, as the plan cannot be optimized at start,
      // spark.sql.streaming.join.legacy.allowLateRowDropAfterJoin is true or
      // spark.sql.streaming.unsupportedOperationCheck is false, they would be split
      // with no check at start.
      case j: Join => j.isStateful && (j.joinType match {
        case Inner | LeftOuter | RightOuter | FullOuter => true
        case _ => false
      })
      case a: Aggregate =>
        canPushThroughAggregate && a.isStreaming && a.groupingExpressions.nonEmpty
      case d: Distinct => canPushThroughAggregate && d.isStreaming
      case _ => false
    })
    case _ => false
  }

  /**
   * Whether `plan` reads a relation that is not streaming, also in the plan of a subquery
   * expression, such as a LATERAL subquery or a correlated scalar subquery. Each micro-batch's
   * optimizer rewrites such a subquery into a join of the streaming plan with the subquery's
   * plan, which the analyzed plan does not show as a `Join`.
   */
  private def readsStaticRelation(plan: LogicalPlan): Boolean = plan.exists {
    case leaf: LeafNode => !leaf.isStreaming
    case p => p.expressions.exists(_.exists {
      case s: SubqueryExpression => readsStaticRelation(s.plan)
      case _ => false
    })
  }

  private def hasStreamingUnion(plan: LogicalPlan): Boolean = plan.exists {
    case u: Union => u.isStreaming
    case _ => false
  }

  /**
   * Whether `plan` has a stream-stream left semi join over a streaming Union, which a new query
   * can split per Union input.
   */
  def hasStatefulLeftSemiJoinOverStreamingUnion(plan: LogicalPlan): Boolean = plan.exists {
    case j: Join => j.joinType == LeftSemi && j.isStateful && hasStreamingUnion(j.left)
    case _ => false
  }

  /**
   * Whether `plan` has a stream-stream left semi join that a new query keeps as one join over a
   * streaming Union, because a split would not be safe: its right input fails
   * [[canCopyRightInput]], or a Union input of its left side holds a stream-stream join, a static
   * relation, also in a subquery, or a streaming aggregation when `canPushThroughAggregate` is
   * true, that the split semi join can be pushed through (see
   * [[hasUnionInputThatCannotBeSplit]]). A join whose left side has no
   * streaming Union has nothing to split, so its right input does not matter. When
   * `prunesEmptyUnionChildren` is true, the value of
   * [[SQLConf.PROPAGATE_EMPTY_RELATION_CAN_PRUNE_STREAMING_UNION_CHILDREN]] for the query,
   * `PropagateEmptyRelation` removes a Union input without data in a micro-batch before this rule
   * runs, so the split joins would change between micro-batches, and every such join counts. `plan`
   * is the analyzed plan of a new streaming query, with its CTEs inlined. Such a query keeps every
   * stream-stream left semi join above a streaming Union.
   */
  def hasStatefulLeftSemiJoinThatCannotBeSplit(
      plan: LogicalPlan,
      canPushThroughAggregate: Boolean,
      prunesEmptyUnionChildren: Boolean): Boolean = plan.exists {
    case j: Join => j.joinType == LeftSemi && j.isStateful && hasStreamingUnion(j.left) &&
      (prunesEmptyUnionChildren || !canCopyRightInput(j.right) ||
        hasUnionInputThatCannotBeSplit(j.left, canPushThroughAggregate))
    case _ => false
  }

  /**
   * Check if we can safely push a join through a project, aggregate, or union by making sure that
   * attributes referred in join condition do not contain the same attributes as the plan they are
   * moved into. This can happen when both sides of join refers to the same source (self join).
   * This function makes sure that the join condition refers to attributes that are not ambiguous
   * (i.e present in both the legs of the join) or else the resultant plan will be invalid.
   */
  private def canPushThroughCondition(
      plans: Seq[LogicalPlan],
      condition: Option[Expression],
      rightOp: LogicalPlan): Boolean = {
    val attributes = AttributeSet(plans.flatMap(_.output))
    if (condition.isDefined) {
      val matched = condition.get.references.intersect(rightOp.outputSet).intersect(attributes)
      matched.isEmpty
    } else {
      true
    }
  }

  private def pushDownJoin(
      join: Join,
      canPushDownPredicate: Expression => Boolean,
      makeJoinCondition: Seq[Expression] => Expression): LogicalPlan = {
    assert(join.left.children.length == 1)

    if (join.condition.isEmpty) {
      join.left.withNewChildren(Seq(join.copy(left = join.left.children.head)))
    } else {
      val (pushDown, stayUp) = splitConjunctivePredicates(join.condition.get)
        .partition(canPushDownPredicate)

      // Check if the remaining predicates do not contain columns from the right hand side of the
      // join. Since the remaining predicates will be kept as a filter over the operator under join,
      // this check is necessary after the left-semi/anti join is pushed down. The reason is, for
      // this kind of join, we only output from the left leg of the join.
      val referRightSideCols = AttributeSet(stayUp.toSet).intersect(join.right.outputSet).nonEmpty

      if (pushDown.isEmpty || referRightSideCols)  {
        join
      } else {
        val newPlan = join.left.withNewChildren(Seq(join.copy(
          left = join.left.children.head, condition = Some(makeJoinCondition(pushDown)))))
        // If there is no more filter to stay up, return the new plan that has join pushed down.
        if (stayUp.isEmpty) {
          newPlan
        } else {
          join.joinType match {
            // In case of Left semi join, the part of the join condition which does not refer to
            // to attributes of the grandchild are kept as a Filter above.
            case LeftSemi => Filter(stayUp.reduce(And), newPlan)
            // In case of left-anti join, the join is pushed down only when the entire join
            // condition is eligible to be pushed down to preserve the semantics of left-anti join.
            case _ => join
          }
        }
      }
    }
  }
}

/**
 * This rule is a variant of [[PushPredicateThroughJoin]] which can handle
 * pushing down Left semi and Left Anti joins below a join operator. The
 * allowable join types are:
 *  1) Inner
 *  2) Cross
 *  3) LeftOuter
 *  4) RightOuter
 *
 * TODO:
 * Currently this rule can push down the left semi or left anti joins to either
 * left or right leg of the child join. This matches the behaviour of `PushPredicateThroughJoin`
 * when the left semi or left anti join is in expression form. We need to explore the possibility
 * to push the left semi/anti joins to both legs of join if the join condition refers to
 * both left and right legs of the child join.
 */
object PushLeftSemiLeftAntiThroughJoin extends Rule[LogicalPlan] with PredicateHelper {
  /**
   * Define an enumeration to identify whether a LeftSemi/LeftAnti join can be pushed down to
   * the left leg or the right leg of the join.
   */
  object PushdownDirection extends Enumeration {
    val TO_LEFT_BRANCH, TO_RIGHT_BRANCH, NONE = Value
  }

  object AllowedJoin {
    def unapply(join: Join): Option[Join] = join.joinType match {
      case Inner | Cross | LeftOuter | RightOuter => Some(join)
      case _ => None
    }
  }

  /**
   * Determine which side of the join a LeftSemi/LeftAnti join can be pushed to.
   */
  private def pushTo(leftChild: Join, rightChild: LogicalPlan, joinCond: Option[Expression]) = {
    val left = leftChild.left
    val right = leftChild.right
    val joinType = leftChild.joinType
    val rightOutput = rightChild.outputSet

    if (joinCond.nonEmpty) {
      val conditions = splitConjunctivePredicates(joinCond.get)
      val (leftConditions, rest) =
        conditions.partition(_.references.subsetOf(left.outputSet ++ rightOutput))
      val (rightConditions, commonConditions) =
        rest.partition(_.references.subsetOf(right.outputSet ++ rightOutput))

      if (rest.isEmpty && leftConditions.nonEmpty) {
        // When the join conditions can be computed based on the left leg of
        // leftsemi/anti join then push the leftsemi/anti join to the left side.
        PushdownDirection.TO_LEFT_BRANCH
      } else if (leftConditions.isEmpty && rightConditions.nonEmpty && commonConditions.isEmpty) {
        // When the join conditions can be computed based on the attributes from right leg of
        // leftsemi/anti join then push the leftsemi/anti join to the right side.
        PushdownDirection.TO_RIGHT_BRANCH
      } else {
        PushdownDirection.NONE
      }
    } else {
      /**
       * When the join condition is empty,
       * 1) if this is a left outer join or inner join, push leftsemi/anti join down
       *    to the left leg of join.
       * 2) if a right outer join, to the right leg of join,
       */
      joinType match {
        case _: InnerLike | LeftOuter =>
          PushdownDirection.TO_LEFT_BRANCH
        case RightOuter =>
          PushdownDirection.TO_RIGHT_BRANCH
        case _ =>
          PushdownDirection.NONE
      }
    }
  }

  def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsPattern(LEFT_SEMI_OR_ANTI_JOIN), ruleId) {
    // push LeftSemi/LeftAnti down into the join below
    case j @ Join(AllowedJoin(left), right, LeftSemiOrAnti(joinType), joinCond, parentHint) =>
      val (childJoinType, childLeft, childRight, childCondition, childHint) =
        (left.joinType, left.left, left.right, left.condition, left.hint)
      val action = pushTo(left, right, joinCond)

      action match {
        case PushdownDirection.TO_LEFT_BRANCH
          if (childJoinType == LeftOuter || childJoinType.isInstanceOf[InnerLike]) =>
          // push down leftsemi/anti join to the left table
          val newLeft = Join(childLeft, right, joinType, joinCond, parentHint)
          Join(newLeft, childRight, childJoinType, childCondition, childHint)
        case PushdownDirection.TO_RIGHT_BRANCH
          if (childJoinType == RightOuter || childJoinType.isInstanceOf[InnerLike]) =>
          // push down leftsemi/anti join to the right table
          val newRight = Join(childRight, right, joinType, joinCond, parentHint)
          Join(childLeft, newRight, childJoinType, childCondition, childHint)
        case _ =>
          // Do nothing
          j
      }
  }
}
