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

import scala.collection.mutable.ArrayBuffer
import scala.util.control.NonFatal

import org.apache.spark.SparkException
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.analysis.EliminateSubqueryAliases
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.ScalarSubquery._
import org.apache.spark.sql.catalyst.expressions.SubExprUtils._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.expressions.variant.VariantExplode
import org.apache.spark.sql.catalyst.optimizer.RewriteCorrelatedScalarSubquery.splitSubquery
import org.apache.spark.sql.catalyst.planning.PhysicalAggregation
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules._
import org.apache.spark.sql.catalyst.trees.CurrentOrigin
import org.apache.spark.sql.catalyst.trees.TreePattern.{EXISTS_SUBQUERY, IN_SUBQUERY, LATERAL_JOIN, LIST_SUBQUERY, PLAN_EXPRESSION, SCALAR_SUBQUERY}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.{DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION, OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION,
  REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN, WRAP_EXISTS_IN_AGGREGATE_FUNCTION}
import org.apache.spark.sql.types._
import org.apache.spark.util.Utils

/*
 * This file defines optimization rules related to subqueries.
 */


/**
 * This rule rewrites predicate sub-queries into left semi/anti joins. The following predicates
 * are supported:
 * a. EXISTS/NOT EXISTS will be rewritten as semi/anti join, unresolved conditions in Filter
 *    will be pulled out as the join conditions.
 * b. IN/NOT IN will be rewritten as semi/anti join, unresolved conditions in the Filter will
 *    be pulled out as join conditions, value = selected column will also be used as join
 *    condition.
 */
object RewritePredicateSubquery extends Rule[LogicalPlan] with PredicateHelper {

  private def buildJoin(
      outerPlan: LogicalPlan,
      subplan: LogicalPlan,
      joinType: JoinType,
      condition: Option[Expression],
      subHint: Option[HintInfo]): Join = {
    // Deduplicate conflicting attributes if any.
    val dedupSubplan = dedupSubqueryOnSelfJoin(outerPlan, subplan, None, condition)
    // Add subquery hint as right hint as the subquery plan is on the right side of the join
    Join(outerPlan, dedupSubplan, joinType, condition, JoinHint(None, subHint))
  }

  private def rewriteDomainJoinsIfPresent(
      outerPlan: LogicalPlan,
      sub: LogicalPlan,
      joinCond: Option[Expression]): LogicalPlan = {
    if (SQLConf.get.decorrelateInnerQueryEnabledForExistsIn && joinCond.isDefined) {
      DecorrelateInnerQuery.rewriteDomainJoins(outerPlan,
        sub, splitConjunctivePredicates(joinCond.get))
    } else {
      // After PullupCorrelatedPredicates, BooleanSimplification can eliminate every
      // correlated predicate in the subquery (e.g., FALSE AND outer.x = inner.x -> FALSE),
      // leaving joinCond as None. In this case, no DomainJoin exists in sub because both
      // joinCond and DomainJoins are produced by the same DecorrelateInnerQuery call --
      // if there's no join condition, there are no domain joins to rewrite.
      sub
    }
  }

  private def dedupSubqueryOnSelfJoin(
      outerPlan: LogicalPlan,
      subplan: LogicalPlan,
      valuesOpt: Option[Seq[Expression]],
      condition: Option[Expression] = None): LogicalPlan = {
    // SPARK-21835: It is possibly that the two sides of the join have conflicting attributes,
    // the produced join then becomes unresolved and break structural integrity. We should
    // de-duplicate conflicting attributes.
    // SPARK-26078: it may also happen that the subquery has conflicting attributes with the outer
    // values. In this case, the resulting join would contain trivially true conditions (e.g.
    // id#3 = id#3) which cannot be de-duplicated after. In this method, if there are conflicting
    // attributes in the join condition, the subquery's conflicting attributes are changed using
    // a projection which aliases them and resolves the problem.
    val outerReferences = valuesOpt.map(values =>
      AttributeSet.fromAttributeSets(values.map(_.references))).getOrElse(AttributeSet.empty)
    val outerRefs = outerPlan.outputSet ++ outerReferences
    val duplicates = outerRefs.intersect(subplan.outputSet)
    if (duplicates.nonEmpty) {
      condition.foreach { e =>
          val conflictingAttrs = e.references.intersect(duplicates)
          if (conflictingAttrs.nonEmpty) {
            throw QueryCompilationErrors.conflictingAttributesInJoinConditionError(
              conflictingAttrs, outerPlan, subplan)
          }
      }
      val rewrites = AttributeMap(duplicates.map { dup =>
        dup -> Alias(dup, dup.toString)()
      })
      val aliasedExpressions = subplan.output.map { ref =>
        rewrites.getOrElse(ref, ref)
      }
      Project(aliasedExpressions, subplan)
    } else {
      subplan
    }
  }

  def exprsContainsAggregateInSubquery(exprs: Seq[Expression]): Boolean = {
    exprs.exists { expr =>
      exprContainsAggregateInSubquery(expr)
    }
  }

  def exprContainsAggregateInSubquery(expr: Expression): Boolean = {
    expr.exists {
      case InSubquery(values, _) =>
        values.exists { v =>
          v.exists {
            case _: AggregateExpression => true
            case _ => false
          }
        }
      case _ => false
    }
  }


  // OptimizeSubqueries runs this rule on the plan of each sub-query wrapped in a Subquery node,
  // before the rule runs on the plan that holds the sub-query. That later run can inline this
  // plan into a join, whose condition the `case j: Join` arm then reaches: see the NOT IN arm.
  def apply(plan: LogicalPlan): LogicalPlan =
    rewrite(plan, insideSubqueryPlan = plan.isInstanceOf[Subquery])

  private def rewrite(
      plan: LogicalPlan,
      insideSubqueryPlan: Boolean): LogicalPlan = plan.transformWithPruning(
    _.containsAnyPattern(EXISTS_SUBQUERY, LIST_SUBQUERY)) {
    case Filter(condition, child)
      if SubqueryExpression.hasInOrCorrelatedExistsSubquery(condition) =>
      val conjuncts = splitConjunctivePredicates(condition)
      // The deterministic, throwable conjuncts written last, e.g. the CHECK constraints of a write,
      // stay above the joins that the subqueries are rewritten to, so that they are not evaluated
      // on the rows these joins remove. The other conjuncts keep their written order below the
      // joins, so that no conjunct is evaluated ahead of a throwable one written before it.
      val (rest, stayUp) = conjuncts.splitAt(conjuncts.lastIndexWhere { c =>
        !c.deterministic || !c.throwable || SubqueryExpression.hasInOrCorrelatedExistsSubquery(c)
      } + 1)
      val (withSubquery, pushDown) =
        rest.partition(SubqueryExpression.hasInOrCorrelatedExistsSubquery)

      // Construct the pruned filter condition.
      val newFilter: LogicalPlan = pushDown match {
        case Nil => child
        case conditions => Filter(conditions.reduce(And), child)
      }

      // Filter the plan by applying left semi and left anti joins. The position of a conjunct is
      // tracked for the NOT IN arm, whose anti join is wrapped by every later one, and by the
      // Filter of the conjuncts that stay up.
      val lastConjunct = withSubquery.length - 1
      val rewritten = withSubquery.zipWithIndex.foldLeft(newFilter) {
        case (p, (Exists(sub, _, _, conditions, subHint), _)) =>
          val (joinCond, outerPlan, newSub) = rewriteHoistedCondition(conditions, p, sub)
          val join = buildJoin(outerPlan, rewriteDomainJoinsIfPresent(outerPlan, newSub, joinCond),
            LeftSemi, joinCond, subHint)
          Project(p.output, join)
        case (p, (Not(Exists(sub, _, _, conditions, subHint)), _)) =>
          val (joinCond, outerPlan, newSub) = rewriteHoistedCondition(conditions, p, sub)
          val join = buildJoin(outerPlan, rewriteDomainJoinsIfPresent(outerPlan, newSub, joinCond),
            LeftAnti, joinCond, subHint)
          Project(p.output, join)
        case (p, (InSubquery(values, ListQuery(sub, _, _, _, conditions, subHint)), _)) =>
          // Deduplicate conflicting attributes if any.
          val dedupSub = dedupSubqueryOnSelfJoin(p, sub, Some(values))
          val inConditions = values.zip(dedupSub.output).map(EqualTo.tupled)
          val (joinCond, outerPlan, newSub) =
            rewriteHoistedCondition(inConditions ++ conditions, p, dedupSub)
          val join = Join(outerPlan, rewriteDomainJoinsIfPresent(outerPlan, newSub, joinCond),
            LeftSemi, joinCond, JoinHint(None, subHint))
          Project(p.output, join)
        case (p, (Not(InSubquery(values, ListQuery(sub, _, _, _, conditions, subHint))), i)) =>
          // This is a NULL-aware (left) anti join (NAAJ) e.g. col NOT IN expr
          // Construct the condition. A NULL in one of the conditions is regarded as a positive
          // result; such a row will be filtered out by the Anti-Join operator.

          // Note that will almost certainly be planned as a Broadcast Nested Loop join.
          // Use EXISTS if performance matters to you.

          // Deduplicate conflicting attributes if any.
          val dedupSub = dedupSubqueryOnSelfJoin(p, sub, Some(values))
          val inConditions = values.zip(dedupSub.output).map(EqualTo.tupled)
          // The hoisted correlated predicates may carry existential sub-queries that only the
          // sub-query plan can evaluate, see rewriteExistentialExprInJoinCondition.
          // This arm returns a bare Join, which this rule does not offer to its own handling of
          // predicate sub-queries in join conditions, so an uncorrelated IN or NOT IN left in the
          // anti-join condition stays there and `InSubqueryExec` evaluates it with the
          // three-valued semantics an existence join cannot carry, as this arm did before
          // SPARK-59351. That only holds while nothing reaches the anti join later, and two
          // things can: see JoinConditionReach.
          //
          // It is certainly reached when a later sub-query conjunct of the Filter wraps it, as `p`
          // of its own join or of the generic arm's Filter, or the Filter of the conjuncts that
          // stay up does, with the join-condition handling enabled: the top-down pass then visits
          // it in the `case j: Join` arm. It is possibly reached when this plan is the plan of a
          // sub-query, which the enclosing query may inline into a join that the same arm visits.
          // Which of the units left here that arm rewrites is decided per unit, see
          // joinConditionRewrites. It rewrites an uncorrelated IN two-valued, and positively under
          // a NOT, which is why what this arm keeps depends on the reach.
          val reach =
            if ((i < lastConjunct || stayUp.nonEmpty) &&
                conf.getConf(DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION)) {
              CertainlyReached
            } else if (insideSubqueryPlan) {
              PossiblyReached
            } else {
              NotReached
            }
          val (subConditions, newSub) =
            if (conf.getConf(REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN)) {
              val (rewritten, newSubPlan) = rewriteExistentialExprInSubqueryPlan(
                conditions, p, dedupSub, AntiJoinResiduals(reach))
              (rewritten.toSeq, newSubPlan)
            } else {
              (conditions, dedupSub)
            }
          val (joinCond, outerPlan) = rewriteExistentialExpr(inConditions, p)
          // Expand the NOT IN expression with the NULL-aware semantic
          // to its full form. That is from:
          //   (a1,a2,...) = (b1,b2,...)
          // to
          //   (a1=b1 OR isnull(a1=b1)) AND (a2=b2 OR isnull(a2=b2)) AND ...
          val baseJoinConds = splitConjunctivePredicates(joinCond.get)
          val nullAwareJoinConds = baseJoinConds.map(c => Or(c, IsNull(c)))
          // After that, add back the correlated join predicate(s) in the subquery
          // Example:
          // SELECT ... FROM A WHERE A.A1 NOT IN (SELECT B.B1 FROM B WHERE B.B2 = A.A2 AND B.B3 > 1)
          // will have the final conditions in the LEFT ANTI as
          // (A.A1 = B.B1 OR ISNULL(A.A1 = B.B1)) AND (B.B2 = A.A2) AND B.B3 > 1
          val finalJoinCond = (nullAwareJoinConds ++ subConditions).reduceLeft(And)
          Join(outerPlan, rewriteDomainJoinsIfPresent(outerPlan, newSub, Some(finalJoinCond)),
            LeftAnti, Option(finalJoinCond), JoinHint(None, subHint))
        case (p, (predicate, _)) =>
          val (newCond, inputPlan) = rewriteExistentialExpr(Seq(predicate), p)
          Project(p.output, Filter(newCond.get, inputPlan))
      }
      stayUp.reduceOption(And).map(Filter(_, rewritten)).getOrElse(rewritten)

    // This case takes care of predicate subqueries in join conditions that are not pushed down
    // to the children nodes by [[PushDownPredicates]].
    case j: Join if j.condition.exists(cond =>
      SubqueryExpression.hasInOrCorrelatedExistsSubquery(cond)) &&
      conf.getConf(DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION) =>

      // What is collected here is decided by joinConditionCollects, which the residual and
      // in-place policies for IN sub-queries also rely on, see joinConditionRewrites.
      val relevantSubqueries = j.condition.get.collect {
        case e if joinConditionCollects(e) => e
      }
      if (relevantSubqueries.isEmpty) {
        j
      } else {
        // `subqueriesWithJoinInputReferenceInfo`is of type Seq[(Expression, Boolean, Boolean)]
        // (1): Expression, the join predicate containing some predicate subquery we are interested
        // in re-writing
        // (2): Boolean, whether (1) references the left join input
        // (3): Boolean, whether (1) references the right join input
        val subqueriesWithJoinInputReferenceInfo = relevantSubqueries.map { e =>
          val referenceLeft = referencesPlan(e, j.left)
          val referenceRight = referencesPlan(e, j.right)
          (e, referenceLeft, referenceRight)
        }
        val subqueriesReferencingBothJoinInputs = subqueriesWithJoinInputReferenceInfo
          .filter(i => i._2 && i._3)

        // Currently do not support correlated subqueries in the join predicate that reference both
        // join inputs
        if (subqueriesReferencingBothJoinInputs.nonEmpty) {
          throw QueryCompilationErrors.unsupportedCorrelatedSubqueryInJoinConditionError(
            subqueriesReferencingBothJoinInputs.map(_._1))
        }
        val subqueriesReferencingLeft = subqueriesWithJoinInputReferenceInfo.filter(_._2).map(_._1)
        val subqueriesReferencingRight = subqueriesWithJoinInputReferenceInfo.filter(_._3).map(_._1)
        if (subqueriesReferencingLeft.isEmpty && subqueriesReferencingRight.isEmpty) {
          j
        } else {
          var newCondition = j.condition.get
          val newLeft = subqueriesReferencingLeft.foldLeft(j.left) {
            case (p, e) =>
              val (newCond, newInputPlan) = rewriteExistentialExpr(Seq(e), p)
              // Update the join condition to rewrite the subquery expression
              newCondition = newCondition.transform {
                case expr if expr.fastEquals(e) => newCond.get
              }
              newInputPlan
          }
          val newRight = subqueriesReferencingRight.foldLeft(j.right) {
            case (p, e) =>
              val (newCond, newInputPlan) = rewriteExistentialExpr(Seq(e), p)
              // Update the join condition to rewrite the subquery expression
              newCondition = newCondition.transform {
                case expr if expr.fastEquals(e) => newCond.get
              }
              newInputPlan
          }
          // Remove unwanted exists columns from new existence joins with new Project
          Project(j.output, j.copy(left = newLeft, right = newRight,
            condition = Some(newCondition)))
        }
      }

    // Handle the case where the left-hand side of an IN-subquery contains an aggregate.
    //
    // If an Aggregate node contains such an IN-subquery, this handler will pull up all
    // expressions from the Aggregate node into a new Project node. The new Project node
    // will then be handled by the Unary node handler.
    //
    // The Unary node handler uses the left-hand side of the IN-subquery in a
    // join condition. Thus, without this pre-transformation, the join condition
    // contains an aggregate, which is illegal. With this pre-transformation, the
    // join condition contains an attribute from the left-hand side of the
    // IN-subquery contained in the Project node.
    //
    // For example:
    //
    //   SELECT SUM(col2) IN (SELECT c3 FROM v1) AND SUM(col3) > -1 AS x
    //   FROM v2;
    //
    // The above query has this plan on entry to RewritePredicateSubquery#apply:
    //
    //   Aggregate [(sum(col2#18) IN (list#12 []) AND (sum(col3#19) > -1)) AS x#13]
    //   :  +- LocalRelation [c3#28L]
    //   +- LocalRelation [col2#18, col3#19]
    //
    // Note that the Aggregate node contains the IN-subquery and the left-hand
    // side of the IN-subquery is an aggregate expression sum(col2#18)).
    //
    // This handler transforms the above plan into the following:
    // scalastyle:off line.size.limit
    //
    //   Project [(_aggregateexpression#20L IN (list#12 []) AND (_aggregateexpression#21L > -1)) AS x#13]
    //   :  +- LocalRelation [c3#28L]
    //   +- Aggregate [sum(col2#18) AS _aggregateexpression#20L, sum(col3#19) AS _aggregateexpression#21L]
    //      +- LocalRelation [col2#18, col3#19]
    //
    // scalastyle:on
    // Note that both the IN-subquery and the greater-than expressions have been
    // pulled up into the Project node. These expressions use attributes
    // (_aggregateexpression#20L and _aggregateexpression#21L) to refer to the aggregations
    // which are still performed in the Aggregate node (sum(col2#18) and sum(col3#19)).
    case p @ PhysicalAggregation(
        groupingExpressions, aggregateExpressions, resultExpressions, child)
        if exprsContainsAggregateInSubquery(p.expressions) =>
      val aggExprs = aggregateExpressions.map(
        ae => Alias(ae, "_aggregateexpression")(ae.resultId))
      val aggExprIds = aggExprs.map(_.exprId).toSet
      val resExprs = resultExpressions.map(_.transform {
        case a: AttributeReference if aggExprIds.contains(a.exprId) =>
          a.withName("_aggregateexpression")
      }.asInstanceOf[NamedExpression])
      // Rewrite the projection and the aggregate separately and then piece them together.
      val newAgg = Aggregate(groupingExpressions, groupingExpressions ++ aggExprs, child)
      val newProj = Project(resExprs, newAgg)
      handleUnaryNode(newProj)

    case u: UnaryNode if u.expressions.exists(
        SubqueryExpression.hasInOrCorrelatedExistsSubquery) => handleUnaryNode(u)
  }

  /**
   * Handle the unary node case
   */
  private def handleUnaryNode(u: UnaryNode): LogicalPlan = {
    var newChild = u.child
    var introducedAttrs = Seq.empty[Attribute]
    val updatedNode = u.mapExpressions(expr => {
      val (newExpr, p, newAttrs) = rewriteExistentialExprWithAttrs(Seq(expr), newChild)
      newChild = p
      introducedAttrs ++= newAttrs
      // The newExpr can not be None
      newExpr.get
    }).withNewChildren(Seq(newChild))
    updatedNode match {
      case a: Aggregate if conf.getConf(WRAP_EXISTS_IN_AGGREGATE_FUNCTION) =>
        // If we have introduced new `exists`-attributes that are referenced by
        // aggregateExpressions within a non-aggregateFunction expression, we wrap them in
        // first() aggregate function. first() is Spark's executable version of any_value()
        // aggregate function.
        // We do this to keep the aggregation valid, i.e avoid references outside of aggregate
        // functions that are not in grouping expressions.
        // Note that the same `exists` attr will never appear in groupingExpressions due to
        // PullOutGroupingExpressions rule.
        // Also note: the value of `exists` is functionally determined by grouping expressions,
        // so applying any aggregate function is semantically safe.
        val aggFunctionReferences = a.aggregateExpressions.
          flatMap(extractAggregateExpressions).
          flatMap(_.references).toSet
        val nonAggFuncReferences =
          a.aggregateExpressions.flatMap(_.references).filterNot(aggFunctionReferences.contains)
        val toBeWrappedExistsAttrs = introducedAttrs.filter(nonAggFuncReferences.contains)

        // Replace all eligible `exists` by `First(exists)` among aggregateExpressions.
        val newAggregateExpressions = a.aggregateExpressions.map { aggExpr =>
          aggExpr.transformUp {
            case attr: Attribute if toBeWrappedExistsAttrs.contains(attr) =>
              new First(attr).toAggregateExpression()
          }.asInstanceOf[NamedExpression]
        }
        a.copy(aggregateExpressions = newAggregateExpressions)
      case _ => updatedNode
    }
  }

  /**
   * Extract all aggregate expressions from the expression tree routed at `expr`.
   */
  private def extractAggregateExpressions(expr: Expression): Seq[AggregateExpression] = {
    expr match {
      case a: AggregateExpression => Seq(a)
      case e: Expression => e.children.flatMap(extractAggregateExpressions)
    }
  }

  /**
   * Given a predicate expression and an input plan, it rewrites any embedded existential sub-query
   * into an existential join. It returns the rewritten expression together with the updated plan,
   * as well as the newly introduced attributes.
   * Currently, it does not support NOT IN nested inside a NOT expression. This case is blocked in
   * the Analyzer.
   */
  private def rewriteExistentialExpr(
    exprs: Seq[Expression],
    plan: LogicalPlan): (Option[Expression], LogicalPlan) = {
    val (newExpr, newPlan, _) = rewriteExistentialExprWithAttrs(exprs, plan)
    (newExpr, newPlan)
  }

  /**
   * Rewrites the existential sub-queries carried by the condition of an existence join that this
   * rule has just built, against whichever of that join's own inputs can evaluate them.
   *
   * [[rewriteExistentialExprWithAttrs]] grafts the condition that [[PullupCorrelatedPredicates]]
   * hoisted into a nested sub-query onto the existence join it builds for that sub-query, and
   * replaces the sub-query atomically without descending into what the condition carries. A
   * correlated existential sub-query carried along references the plan of the sub-query it was
   * hoisted out of, which is an input of the join just built. With
   * `spark.sql.optimizer.decorrelatePredicateSubqueriesInJoinPredicate.enabled` disabled nothing
   * else reaches it: left there, a correlated IN or NOT IN is planned by `PlanSubqueries` as an
   * in-subquery filter that drops its own hoisted condition, which can return wrong results or
   * fail at execution, and a correlated EXISTS reaches execution as an unevaluable `Exists` and
   * fails.
   *
   * Under the default configuration the handling of predicate sub-queries in join conditions also
   * reaches the existence joins this rule builds, since the top-down pass visits them in the
   * `case j: Join` arm. Routing here makes the result independent of that setting, and applies
   * the unknown-result guard that handling does not have. The routing recurses, since the joins
   * built here go through it in turn.
   *
   * The classification mirrors [[rewriteExistentialExprInSubqueryPlan]], with this join's inputs
   * in place of the outer and the sub-query plan: a sub-query referencing exactly one input is
   * routed against it, one referencing both is rejected when it is correlated or carries a
   * correlated sub-query, since neither input alone can evaluate it, and one whose unknown result
   * is observable is rejected. A sub-query referencing both inputs or neither and carrying no
   * correlation is left where it is, as it is at the first level.
   *
   * With `rejectsUnknownResult` set, every unit that references one input of this join and whose
   * unknown result is observable is rejected. It is set for the existence joins built on the
   * sub-query-plan route. For those the EXISTS, NOT EXISTS and IN arms build, the same shapes
   * failed with an internal error before SPARK-59351. The NOT IN arm also sets it whenever its anti
   * join is not certainly reached, see [[JoinConditionReach]]; where it is only possibly reached,
   * it keeps an uncorrelated NOT IN carrying such an IN instead of building an existence join for
   * it, see [[AntiJoinResiduals]]. Before SPARK-59351 that arm appended its hoisted conditions
   * unchanged, so those shapes lost their correlation in an in-subquery filter when nothing reached
   * the anti join, and the join-condition handling answered them when an enclosing query inlined
   * the plan.
   *
   * It is not set for the existence joins the NOT IN arm builds when the join-condition handling
   * certainly reaches its anti join, nor on the routes that predate SPARK-59351. There an
   * uncorrelated IN or NOT IN is left in place where it was before SPARK-59351: when its unknown
   * result is observable, and when the join-condition handling would not rewrite it, see
   * [[joinConditionRewrites]]. `InSubqueryExec` then evaluates it three-valued in the
   * existence-join condition. A correlated IN or NOT IN whose unknown result is observable, one
   * with a correlated condition of its own or carrying a correlated sub-query, is rejected where
   * the join-condition handling would not rewrite it, as the NOT IN arm does for its correlated
   * residuals. Where that handling would, a NOT IN is left for it, which rewrites its IN positively
   * under the NOT as before SPARK-59351, and a positive IN is routed without the rejection, as is
   * any other correlated one. The exception is a unit correlated only through a sub-query it
   * carries, whose own list query the enabled handling does not rewrite: that handling still
   * reaches what it carries, so it is left in place, as before SPARK-59351. The two-valued handling
   * of the observable case under the default configuration is tracked by SPARK-59862.
   *
   * Each unit is replaced only at the position it was collected from. The same instance can be
   * carried more than once, e.g. bare and under a `Not` once filter pushdown has substituted an
   * alias, and a substitution by value would also rewrite a copy that is left in place.
   *
   * Nothing is routed with `spark.sql.optimizer.rewriteNestedSubqueriesAgainstOwningPlan.enabled`
   * disabled, as before SPARK-59351.
   */
  private def rewriteCarriedExistentialExprs(
      join: Join,
      rejectsUnknownResult: Boolean): LogicalPlan = {
    if (!conf.getConf(REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN) ||
        !join.condition.exists(_.containsAnyPattern(EXISTS_SUBQUERY, IN_SUBQUERY))) {
      return join
    }
    val condition = join.condition.get
    val carried = ArrayBuffer.empty[Expression]
    collectExistentialUnits(condition, carried)
    val unknownSensitive = unknownSensitiveInSubqueries(condition, truthOnly = true)
    def observesUnknown(sq: Expression): Boolean = unknownSensitive.exists(_.fastEquals(sq))
    // Which inputs a unit references is asked of it several times below, so its effective
    // references are computed once, with one membership scan for each input of this join, and the
    // answer is memoised per unit, as in rewriteExistentialExprInSubqueryPlan. The memo is keyed
    // by identity for the same reason.
    val classified = new java.util.IdentityHashMap[Expression, InputReferences]()
    def inputs(sq: Expression): InputReferences = {
      var references = classified.get(sq)
      if (references == null) {
        val attrs = effectiveReferences(sq)
        references = InputReferences(
          left = attrs.exists(join.left.outputSet.contains),
          right = attrs.exists(join.right.outputSet.contains))
        classified.put(sq, references)
      }
      references
    }
    def referencesBothInputs(sq: Expression): Boolean = inputs(sq).left && inputs(sq).right
    def referencesOneInput(sq: Expression): Boolean = inputs(sq).left != inputs(sq).right

    // Off the sub-query-plan route, an IN or NOT IN with no correlated condition of its own that
    // carries a correlated sub-query, whose own uncorrelated list query the join-condition
    // handling does not rewrite, is left in place as before SPARK-59351: that handling, when
    // enabled, still rewrites the correlated sub-query it carries, against the input it reads,
    // and leaves the unit itself for `InSubqueryExec`, which evaluates it three-valued with both
    // inputs of this join in scope. It is neither routed nor rejected below.
    def isCarrierLeftForJoinCondition(sq: Expression): Boolean = !rejectsUnknownResult &&
      conf.getConf(DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION) && (sq match {
        case Not(_: InSubquery) | _: InSubquery =>
          !hasCorrelatedCondition(sq) && carriesCorrelatedSubquery(negatedIn(sq)) &&
            !joinConditionRewrites(sq)
        case _ => false
      })

    // The two rejections of the sub-query-plan route apply here for the same reasons, against the
    // inputs of this join rather than against the outer and the sub-query plan, and each raises
    // the condition whose message describes it.
    val referencingBothInputs = carried.filter { sq =>
      referencesBothInputs(sq) && !isUncorrelatedUnit(sq) && !isCarrierLeftForJoinCondition(sq)
    }
    if (referencingBothInputs.nonEmpty) {
      throw QueryCompilationErrors.nestedSubqueryReferencingOuterAndInnerQueryError(
        referencingBothInputs.toSeq)
    }
    // With `rejectsUnknownResult` set, every unit that references one input of this join and whose
    // unknown result is observable is rejected. Without it an uncorrelated one is not: an existence
    // join built on another route answered it before this routing existed, three-valued where it
    // was left in place, and that is left to SPARK-59862. A correlated one may still be rejected
    // below.
    if (rejectsUnknownResult) {
      val unknownResult = carried.filter(sq => referencesOneInput(sq) && observesUnknown(sq))
      if (unknownResult.nonEmpty) {
        throw QueryCompilationErrors.nestedInSubqueryWithUnknownResultError(unknownResult.toSeq)
      }
    }
    // Off the sub-query-plan route, a correlated IN or NOT IN whose unknown result is observable,
    // one with a correlated condition of its own or carrying a correlated sub-query, can only be
    // answered as before SPARK-59351, two-valued (SPARK-59862), and only where the join-condition
    // handling rewrites it. Where that handling does not, it is rejected, since left in place it
    // would lose its hoisted condition and routed it would be given a two-valued answer that
    // nothing gave it before. Where it does, a NOT IN is not routed either: the null-aware rewrite
    // would make NOT exists FALSE where the NOT IN is unknown, while the handling rewrites its IN
    // positively under the NOT as before SPARK-59351. A positive IN is routed as before, which
    // gives the same answer. The NOT IN arm treats its own correlated residuals the same way.
    def isCorrelatedValuePositionIn(sq: Expression): Boolean = referencesOneInput(sq) &&
      (sq match {
        case Not(_: InSubquery) | _: InSubquery => !isUncorrelatedUnit(sq) && observesUnknown(sq)
        case _ => false
      })
    def isCorrelatedValuePositionNotIn(sq: Expression): Boolean =
      sq.isInstanceOf[Not] && isCorrelatedValuePositionIn(sq)
    val notRewrittenLater = carried.filter { sq =>
      isCorrelatedValuePositionIn(sq) && !joinConditionRewrites(sq) &&
        !isCarrierLeftForJoinCondition(sq)
    }
    if (notRewrittenLater.nonEmpty) {
      throw QueryCompilationErrors.nestedInSubqueryWithUnknownResultError(notRewrittenLater.toSeq)
    }
    // Off the sub-query-plan route, a truth-only uncorrelated NOT IN that the join-condition
    // handling would rewrite is routed under the default configuration, so it takes the
    // null-aware rewrite rather than that handling's positive one under the NOT. With a nullable
    // comparison its condition has no equi key, so its existence join runs as a broadcast
    // nested-loop join, which also broadcasts the list whatever its size, where those routes
    // built an equi existence join before SPARK-59351. Two cheaper implementations with the same
    // answer are deferred: leaving it for `InSubqueryExec`, which needs the `case j: Join` arm to
    // stop collecting an uncorrelated IN under a NOT, and a null-aware hash decomposition.
    def isRouted(sq: Expression): Boolean = referencesOneInput(sq) &&
      !isCorrelatedValuePositionNotIn(sq) && !isCarrierLeftForJoinCondition(sq) &&
      (rejectsUnknownResult ||
        !(isUncorrelatedInUnit(sq) && (observesUnknown(sq) || !joinConditionRewrites(sq))))

    var newLeft: LogicalPlan = join.left
    var newRight: LogicalPlan = join.right
    // Matches the units as collectExistentialUnits does, so every unit is met at the position it
    // was collected from, and a unit left in place is returned whole.
    def substitute(expr: Expression): Expression = {
      if (!expr.containsAnyPattern(EXISTS_SUBQUERY, IN_SUBQUERY)) {
        return expr
      }
      expr match {
        case sq @ (Not(_: InSubquery) | _: Exists | _: InSubquery) =>
          if (!isRouted(sq)) {
            sq
          } else if (inputs(sq).left) {
            val (rewritten, newInput, _) = rewriteExistentialExprWithAttrs(
              Seq(sq), newLeft, rejectsUnknownResult = rejectsUnknownResult)
            newLeft = newInput
            rewritten.get
          } else {
            val (rewritten, newInput, _) = rewriteExistentialExprWithAttrs(
              Seq(sq), newRight, rejectsUnknownResult = rejectsUnknownResult)
            newRight = newInput
            rewritten.get
          }
        case other => other.mapChildren(substitute)
      }
    }
    val newCondition = substitute(condition)
    if (newLeft.fastEquals(join.left) && newRight.fastEquals(join.right)) {
      join
    } else {
      // Drop the `exists` attributes the nested existence joins introduced, keeping this join's
      // own output, which already carries its own.
      Project(join.output, join.copy(
        left = newLeft, right = newRight, condition = Some(newCondition)))
    }
  }

  /**
   * Which inputs of a join a carried sub-query references, as [[rewriteCarriedExistentialExprs]]
   * classifies it.
   */
  private case class InputReferences(left: Boolean, right: Boolean)

  /**
   * Collects the existential sub-queries in `expr` as the units [[rewriteExistentialExprWithAttrs]]
   * rewrites: a NOT IN is collected as the [[Not]] over the [[InSubquery]], so the rewrite takes
   * its null-aware arm and the unknown-result collector, which reports the same node, can be
   * compared against it.
   *
   * A collected sub-query is not descended into. One nested below it is reached when it is
   * rewritten, since the join built for it goes through the routing in turn, and this rule's
   * routing leaves one below a sub-query left in place with it. Where the `case j: Join` arm
   * later visits that condition, that arm still collects and rewrites it, see
   * [[carriesCorrelatedSubquery]].
   */
  private def collectExistentialUnits(
      expr: Expression,
      collected: ArrayBuffer[Expression]): Unit = {
    if (!expr.containsAnyPattern(EXISTS_SUBQUERY, IN_SUBQUERY)) {
      return
    }
    expr match {
      case sq @ Not(_: InSubquery) => collected += sq
      case sq: Exists => collected += sq
      case sq: InSubquery => collected += sq
      case other => other.children.foreach(collectExistentialUnits(_, collected))
    }
  }

  /**
   * Same as [[rewriteExistentialExpr]], but it also returns the newly introduced attributes, and
   * `canRewrite` selects which of the existential sub-queries of `exprs` are rewritten here. A
   * sub-query that is not rewritten stays in the returned expression as it is, and is not
   * descended into: rewriting an existential sub-query nested in its join condition would graft
   * an existence join onto the plan for an `exists` reference that the sub-query left in place
   * may never evaluate.
   *
   * Every existence join built for a selected sub-query is passed to
   * [[rewriteCarriedExistentialExprs]], which routes the sub-queries that join's condition
   * carries whatever `canRewrite` says, may raise NESTED_SUBQUERY_REFERENCING_OUTER_AND_INNER_QUERY
   * or NESTED_IN_SUBQUERY_WITH_UNKNOWN_RESULT, and may wrap the join in a `Project`.
   * `rejectsUnknownResult`, set on the sub-query-plan route, makes that routing reject every
   * carried IN or NOT IN that references one input and whose unknown result is observable. With it
   * unset, as on the routes that predate SPARK-59351, an uncorrelated one is left as those routes
   * left it, and a correlated one is rejected only where the join-condition handling would not
   * rewrite it.
   */
  private def rewriteExistentialExprWithAttrs(
    exprs: Seq[Expression],
    plan: LogicalPlan,
    canRewrite: Expression => Boolean = _ => true,
    rejectsUnknownResult: Boolean = false): (Option[Expression], LogicalPlan,
      Seq[Attribute]) = {
    var newPlan = plan
    val introducedAttrs = ArrayBuffer.empty[Attribute]
    // Builds the replacement of a sub-query expression under that expression's origin and with
    // its tags, as TreeNode.transformDownWithPruning does for the nodes a rule replaces. Without
    // it every node built below, the `exists` attribute and the join conditions included, would
    // take the origin of the enclosing operator, and a runtime error raised from the rewritten
    // condition would quote that operator rather than the sub-query fragment.
    def replacing(sq: Expression)(replacement: => Expression): Expression = {
      val newExpr = CurrentOrigin.withOrigin(sq.origin)(replacement)
      newExpr.copyTagsFrom(sq)
      newExpr
    }
    def rewrite(expr: Expression): Expression = {
      if (!expr.containsAnyPattern(EXISTS_SUBQUERY, IN_SUBQUERY)) {
        return expr
      }
      expr match {
        case sq @ Exists(sub, _, _, conditions, subHint) if canRewrite(sq) =>
          replacing(sq) {
            val exists = AttributeReference("exists", BooleanType, nullable = false)()
            val existenceJoin = ExistenceJoin(exists)
            val newCondition = conditions.reduceLeftOption(And)
            newPlan = rewriteCarriedExistentialExprs(
              buildJoin(newPlan, rewriteDomainJoinsIfPresent(newPlan, sub, newCondition),
                existenceJoin, newCondition, subHint),
              rejectsUnknownResult)
            introducedAttrs += exists
            exists
          }
        case sq @ Not(InSubquery(values, ListQuery(sub, _, _, _, conditions, subHint)))
            if canRewrite(sq) =>
          replacing(sq) {
            val exists = AttributeReference("exists", BooleanType, nullable = false)()
            // Deduplicate conflicting attributes if any.
            val newSub = dedupSubqueryOnSelfJoin(newPlan, sub, Some(values))
            val inConditions = values.zip(newSub.output).map(EqualTo.tupled)
            // To handle a null-aware predicate not-in-subquery in nested conditions
            // (e.g., `v > 0 OR t1.id NOT IN (SELECT id FROM t2)`), we transform
            // `inCondition` (t1.id=t2.id) into `(inCondition) OR ISNULL(inCondition)`.
            //
            // For example, `SELECT * FROM t1 WHERE v > 0 OR t1.id NOT IN (SELECT id FROM t2)`
            // is transformed into a plan below;
            // == Optimized Logical Plan ==
            // Project [id#78, v#79]
            // +- Filter ((v#79 > 0) OR NOT exists#83)
            //   +- Join ExistenceJoin(exists#83), ((id#78 = id#80) OR isnull((id#78 = id#80)))
            //     :- Relation[id#78,v#79] parquet
            //     +- Relation[id#80] parquet
            val nullAwareJoinConds = inConditions.map(c => Or(c, IsNull(c)))
            val finalJoinCond = (nullAwareJoinConds ++ conditions).reduceLeft(And)
            val joinHint = JoinHint(None, subHint)
            newPlan = rewriteCarriedExistentialExprs(Join(newPlan,
              rewriteDomainJoinsIfPresent(newPlan, newSub, Some(finalJoinCond)),
              ExistenceJoin(exists), Some(finalJoinCond), joinHint), rejectsUnknownResult)
            introducedAttrs += exists
            Not(exists)
          }
        case sq @ InSubquery(values, ListQuery(sub, _, _, _, conditions, subHint))
            if canRewrite(sq) =>
          replacing(sq) {
            val exists = AttributeReference("exists", BooleanType, nullable = false)()
            // Deduplicate conflicting attributes if any.
            val newSub = dedupSubqueryOnSelfJoin(newPlan, sub, Some(values))
            val inConditions = values.zip(newSub.output).map(EqualTo.tupled)
            val newConditions = (inConditions ++ conditions).reduceLeftOption(And)
            val joinHint = JoinHint(None, subHint)
            newPlan = rewriteCarriedExistentialExprs(
              Join(newPlan, rewriteDomainJoinsIfPresent(newPlan, newSub, newConditions),
                ExistenceJoin(exists), newConditions, joinHint), rejectsUnknownResult)
            introducedAttrs += exists
            exists
          }
        // A sub-query that `canRewrite` declined is left as it is, children included.
        case sq @ (_: Exists | Not(_: InSubquery) | _: InSubquery) => sq
        case other => other.mapChildren(rewrite)
      }
    }
    val newExprs = exprs.map(rewrite)
    (newExprs.reduceOption(And), newPlan, introducedAttrs.toSeq)
  }

  /**
   * Returns true if `e` references any of the attributes produced by `plan`.
   */
  private def referencesPlan(e: Expression, plan: LogicalPlan): Boolean = {
    // Iterates the references and probes the output set, rather than materialising the
    // intersection: AttributeSet.intersect builds a set from its argument, so the operand order
    // there would decide whether this walks the references or the whole output of `plan`. The
    // membership probes still construct wrappers, so this is cheaper, not allocation-free.
    e.references.exists(plan.outputSet.contains)
  }

  /**
   * Returns true if `e` effectively references any of the attributes produced by `plan`, see
   * [[effectiveReferences]].
   */
  private def effectivelyReferencesPlan(e: Expression, plan: LogicalPlan): Boolean = {
    effectiveReferences(e).exists(plan.outputSet.contains)
  }

  /**
   * Which of an outer plan and a sub-query plan a set of references can be evaluated by, as
   * [[planReferences]] determines it.
   */
  private case class PlanReferences(subPlanOnly: Boolean, bothPlans: Boolean)

  /**
   * Classifies `references` against `outerPlan` and `subPlan` in a single pass: whether they can
   * only be evaluated by `subPlan`, and whether they need both plans.
   *
   * An attribute that both plans produce is attributed to `subPlan` rather than to `outerPlan`,
   * which is what the `subPlan` probe coming first does. A nested sub-query resolves in the scope
   * of the sub-query it is nested in, so an attribute both plans produce is one of that
   * sub-query's own.
   *
   * The probes are exclusive, so swapping their order would attribute such an attribute to
   * `outerPlan` alone: `subPlanOnly` and `bothPlans` would both be false, and a nested sub-query
   * whose only reference is the shared attribute would be declined and left in the join condition
   * rather than routed to the sub-query plan that can evaluate it.
   *
   * No plan the analyzer produces from SQL reaches this: `DeduplicateRelations` has given the
   * sub-query its own ExprIds, and the EXISTS arms classify against the raw sub-query plan while
   * the IN arms classify against the plan `dedupSubqueryOnSelfJoin` has already separated from the
   * outer plan. What does reach it is the shared-attribute fixture in `RewriteSubquerySuite`,
   * which builds the overlap directly because the analyzer is not involved there. That fixture
   * pins the shape, not the outcome of this ordering: under either order it ends in the same
   * error, since `dedupSubqueryOnSelfJoin`'s pre-existing conflict check reports the duplicated
   * attribute that the hoisted condition mentions.
   *
   * An attribute neither plan produces leaves both answers false, which declines the rewrite here.
   * That does not leave the sub-query unexamined: one carried by a nested sub-query that is
   * rewritten is routed against the inputs of the join built for it, see
   * [[rewriteCarriedExistentialExprs]].
   */
  private def planReferences(
      references: AttributeSet,
      outerPlan: LogicalPlan,
      subPlan: LogicalPlan): PlanReferences = {
    var subPlanReference = false
    var outerPlanOnlyReference = false
    val attrs = references.iterator
    // Stops as soon as both plans are known to be referenced, which is all the two answers need.
    while (attrs.hasNext && !(subPlanReference && outerPlanOnlyReference)) {
      val attr = attrs.next()
      if (subPlan.outputSet.contains(attr)) {
        subPlanReference = true
      } else if (outerPlan.outputSet.contains(attr)) {
        outerPlanOnlyReference = true
      }
    }
    PlanReferences(
      subPlanOnly = subPlanReference && !outerPlanOnlyReference,
      bothPlans = subPlanReference && outerPlanOnlyReference)
  }

  /**
   * The attributes that `e` references and can still evaluate. For an existential sub-query
   * expression these are the ones of the values it compares and of the correlated condition that
   * [[PullupCorrelatedPredicates]] hoisted into it, rather than the ones of `references`, which
   * also include the outer attributes the pull-up retains for idempotency. Those outlive the
   * condition that referenced them once BooleanSimplification has eliminated it, as in
   * `a IN (SELECT col1 FROM t3 WHERE false AND col1 = c1)`, which keeps `c1` as an outer
   * attribute of a sub-query that no longer reads it, and which must still be rewritten against
   * the outer plan rather than treated as referencing the sub-query plan.
   *
   * The sets are merged with `AttributeSet.fromAttributeSets` rather than built from a flattened
   * sequence of attributes: `AttributeSet.apply` would take one allocation per attribute of a
   * sequence as long as the total number of references, which a row-valued IN over a wide row
   * makes unnecessarily large.
   */
  private def effectiveReferences(e: Expression): AttributeSet = e match {
    case Exists(_, _, _, joinCond, _) =>
      AttributeSet.fromAttributeSets(joinCond.map(_.references))
    case Not(in: InSubquery) => effectiveReferences(in)
    case InSubquery(values, ListQuery(_, _, _, _, joinCond, _)) =>
      AttributeSet.fromAttributeSets(values.map(_.references) ++ joinCond.map(_.references))
    case _ => e.references
  }

  /**
   * Rewrites the existential sub-queries nested in the condition that
   * [[PullupCorrelatedPredicates]] hoisted out of a predicate sub-query, each against the plan
   * that produces the attributes it references, see [[rewriteExistentialExprInJoinCondition]].
   * With `spark.sql.optimizer.rewriteNestedSubqueriesAgainstOwningPlan.enabled` disabled they
   * are all rewritten against the outer plan instead, as before SPARK-59351.
   *
   * Returns the rewritten condition along with the updated outer and sub-query plans.
   */
  private def rewriteHoistedCondition(
      conditions: Seq[Expression],
      outerPlan: LogicalPlan,
      subPlan: LogicalPlan): (Option[Expression], LogicalPlan, LogicalPlan) = {
    if (conf.getConf(REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN)) {
      rewriteExistentialExprInJoinCondition(conditions, outerPlan, subPlan)
    } else {
      val (newCond, newOuterPlan) = rewriteExistentialExpr(conditions, outerPlan)
      (newCond, newOuterPlan, subPlan)
    }
  }

  /**
   * Rewrites the existential sub-queries that are nested in the correlated predicates which
   * [[PullupCorrelatedPredicates]] hoisted out of a predicate sub-query, and which therefore end
   * up in the condition of the semi/anti join that replaces that sub-query.
   *
   * A hoisted predicate can carry a nested existential sub-query out of the sub-query plan,
   * because a correlated predicate is hoisted as a whole when it is a disjunction. For example
   *
   *   SELECT * FROM t1 WHERE EXISTS (
   *     SELECT 1 FROM t2 WHERE t1.a = t2.c1 OR t2.c1 IN (SELECT col1 FROM t3))
   *
   * hoists `a = c1 OR c1 IN (SELECT col1 FROM t3)` into the join condition. Such a nested
   * sub-query must be rewritten against the plan that produces the attributes it references:
   * the one above references `c1`, which is produced by the sub-query plan and not by the outer
   * plan, so its existence join has to be built on top of the sub-query plan. Building it on top
   * of the outer plan instead yields a join whose condition references an attribute that neither
   * of its children can produce (SPARK-59351).
   *
   * A nested sub-query that references both plans cannot be rewritten into an existence join on
   * either side, since neither alone can evaluate it, so it has to stay in the join condition,
   * where both plans are in scope. Leaving it there is only correct while it is uncorrelated: the
   * join condition of a correlated one is dropped when it is planned as an in-subquery filter,
   * which would silently change the result, so a correlated one is reported as unsupported
   * instead. Note that such a sub-query can be
   * correlated only to the sub-query plan, as being correlated to the outer plan as well would
   * require two levels of correlation, which the Analyzer rejects.
   *
   * A sub-query left here is further subject to the rewrite of predicate sub-queries in join
   * conditions, which rejects one referencing both plans under the default configuration. It
   * survives that rewrite when
   * `spark.sql.optimizer.decorrelatePredicateSubqueriesInJoinPredicate.enabled` is disabled, and
   * also when it is an uncorrelated IN sub-query and
   * `spark.sql.optimizer.optimizeUncorrelatedInSubqueriesInJoinCondition.enabled` is disabled,
   * since it is then not among the sub-queries that rewrite considers.
   *
   * An existence join yields only whether a row matched, so its `exists` attribute cannot tell
   * FALSE from unknown, while `IN` is three-valued. The two are indistinguishable while the value
   * only feeds a predicate, which is what a hoisted condition normally does, but not when it
   * reaches something else, e.g. `(c1 IN (SELECT col1 FROM t3)) <=> false`, which is FALSE for a
   * NULL that matches nothing and TRUE for the `exists` attribute. An IN sub-query whose row
   * comparison can evaluate to unknown is therefore rejected in that position rather than
   * rewritten. NOT IN is rewritten with a null-aware join condition of its own, which is equally
   * two-valued, so it is rejected there too.
   *
   * The rejection covers the sub-queries the sub-query plan owns. An IN sub-query that only
   * references the outer plan is still rewritten two-valued, as it was before SPARK-59351, which
   * SPARK-59862 tracks.
   *
   * Returns the rewritten condition along with the updated outer and sub-query plans.
   */
  private def rewriteExistentialExprInJoinCondition(
      conditions: Seq[Expression],
      outerPlan: LogicalPlan,
      subPlan: LogicalPlan): (Option[Expression], LogicalPlan, LogicalPlan) = {
    val (subCond, newSubPlan) =
      rewriteExistentialExprInSubqueryPlan(conditions, outerPlan, subPlan)
    // The sub-queries that do not reference the sub-query plan are rewritten against the outer
    // plan, as they only reference attributes of the outer plan, if any. This accepts on the
    // negation of the test above rather than on a positive one, which rests on the invariant that
    // `effectiveReferences` sees every attribute the rewrite can put in a join condition: one it
    // cannot see would be rewritten here and end up in a condition the outer plan cannot evaluate.
    // A positive test is not available without also refusing the sub-queries whose retained outer
    // attributes no longer correspond to a condition, which must keep being rewritten here.
    val (newCond, newOuterPlan, _) = rewriteExistentialExprWithAttrs(
      subCond.toSeq, outerPlan, e => !effectivelyReferencesPlan(e, subPlan))
    (newCond, newOuterPlan, newSubPlan)
  }

  /**
   * Which IN and NOT IN sub-queries owned by the sub-query plan
   * [[rewriteExistentialExprInSubqueryPlan]] leaves in the join condition as residuals, rather
   * than rewriting them into existence joins or rejecting them.
   *
   * `InSubqueryExec` evaluates a residual three-valued only where nothing rewrites that condition
   * later. Where this rule's handling of predicate sub-queries in join conditions reaches it, the
   * handling rewrites a residual it collects into an existence join, two-valued and positively
   * under a NOT, as before SPARK-59351, which SPARK-59862 tracks. Which units a policy keeps
   * therefore depends on whether that handling reaches the condition, see [[JoinConditionReach]].
   */
  private sealed trait ThreeValuedResiduals

  /** Keeps none: each one is rewritten, or rejected when its unknown result is observable. */
  private case object NoResiduals extends ThreeValuedResiduals

  /**
   * The residuals of the NOT IN arm, whose anti join the join-condition handling may reach later
   * as `reach` states. Of the units the sub-query plan owns, it keeps:
   *  - an uncorrelated one, when nothing reaches the anti join, when its unknown result is
   *    observable, or when the handling would not rewrite it, see [[joinConditionRewrites]]. A
   *    truth-only NOT IN the handling would rewrite is rewritten here instead, null-aware, since
   *    the handling would rewrite its IN positively under the NOT. A truth-only positive IN is
   *    rewritten here only when the handling certainly reaches the anti join, which would build
   *    the same existence join; when it only possibly does, it is kept, as before SPARK-59351;
   *  - a correlated one whose unknown result is observable, when the handling certainly reaches
   *    the anti join, which leaves it for the handling as before SPARK-59351. Otherwise it is
   *    rejected: left in place without that handling, it would lose its hoisted condition.
   * When the handling certainly reaches the anti join, the sub-queries carried by the existence
   * joins built here are routed without the unknown-result rejection, as on the routes that
   * predate SPARK-59351, see [[rewriteCarriedExistentialExprs]]. When it only possibly does, an
   * uncorrelated NOT IN whose compared values carry an IN or NOT IN with an observable unknown
   * is kept as well, so no existence join built here carries such an IN; the join-condition
   * handling would reach it in the same pass and make it two-valued.
   */
  private case class AntiJoinResiduals(reach: JoinConditionReach) extends ThreeValuedResiduals

  /**
   * Whether the `case j: Join` arm of this rule visits the anti join the NOT IN arm builds, and so
   * the residuals that arm leaves in its condition.
   */
  private sealed trait JoinConditionReach

  /**
   * Nothing visits it: the Filter is in the plan of the query itself, and either the handling is
   * disabled or the NOT IN is its last sub-query conjunct and no conjunct stays above the joins.
   */
  private case object NotReached extends JoinConditionReach

  /**
   * The Filter is in the plan of a sub-query, which the enclosing query may inline into a join
   * that the arm visits, or may not, e.g. when it is an uncorrelated scalar sub-query. It is also
   * chosen there with the handling disabled, when nothing visits the anti join: the residuals and
   * the carried rejection then follow as for [[NotReached]], since [[joinConditionRewrites]]
   * rewrites no unit.
   */
  private case object PossiblyReached extends JoinConditionReach

  /**
   * A later sub-query conjunct of the Filter, or the Filter of the conjuncts that stay above the
   * joins, wraps the anti join, and the handling is enabled.
   */
  private case object CertainlyReached extends JoinConditionReach

  /**
   * Rewrites the existential sub-queries in `conditions` that can only be evaluated by the
   * sub-query plan, that is those referencing the sub-query plan but not the outer plan, into
   * existence joins on top of the sub-query plan. See
   * [[rewriteExistentialExprInJoinCondition]] for details, and [[ThreeValuedResiduals]] for the
   * ones `residuals` leaves in place.
   *
   * Returns the rewritten condition along with the updated sub-query plan.
   */
  private def rewriteExistentialExprInSubqueryPlan(
      conditions: Seq[Expression],
      outerPlan: LogicalPlan,
      subPlan: LogicalPlan,
      residuals: ThreeValuedResiduals = NoResiduals): (Option[Expression], LogicalPlan) = {
    // The rejection collector below is a plain `collect`, which visits every node of the hoisted
    // conditions whether or not it can hold a sub-query, so skip the classification entirely when
    // they hold none at all, which is the common case for a correlated EXISTS or IN.
    // [[collectUnknownSensitiveInSubqueries]] prunes subquery-free subtrees on its own, so this
    // guard only saves it the top-level call.
    if (!conditions.exists(_.containsAnyPattern(EXISTS_SUBQUERY, IN_SUBQUERY))) {
      return (conditions.reduceOption(And), subPlan)
    }
    // A sub-query left in the join condition loses its own join condition when it is planned
    // there, so a correlated one would silently return a wrong result: reject it instead. The
    // same holds for a correlated sub-query nested below one that is left there, since the
    // rewrite leaves a declined sub-query whole, children included, and, with the
    // join-condition handling disabled, nothing else rewrites it against the plan that evaluates
    // it: see carriesCorrelatedSubquery. Note that this walks the
    // whole expression, including the join condition of a sub-query the rewrite declines to
    // descend into, which is deliberate for the same reason.
    //
    // Which plan a candidate references is asked of it several times below: by the rejection of
    // a sub-query referencing both plans, to keep only the unknown-sensitive ones the sub-query
    // plan owns, by the selection of the residuals, and by the rewrite itself. Both answers come
    // from the same reference set in a single pass over it, and the result is memoised per
    // candidate, so neither the set nor the scan is repeated. The memo is keyed by identity: the
    // candidates are nodes of the expressions being classified, and comparing two of them
    // structurally would compare the sub-query plans they hold.
    val classified = new java.util.IdentityHashMap[Expression, PlanReferences]()
    def classify(sq: Expression): PlanReferences = {
      var references = classified.get(sq)
      if (references == null) {
        references = planReferences(effectiveReferences(sq), outerPlan, subPlan)
        classified.put(sq, references)
      }
      references
    }
    def ownedBySubPlan(sq: Expression): Boolean = classify(sq).subPlanOnly
    def referencesBothPlans(sq: Expression): Boolean = classify(sq).bothPlans
    val referencingBothPlans = conditions.flatMap(_.collect {
      case sq @ (_: Exists | _: InSubquery)
        if referencesBothPlans(sq) &&
          (hasCorrelatedCondition(sq) || carriesCorrelatedSubquery(sq)) => sq
    })
    if (referencingBothPlans.nonEmpty) {
      throw QueryCompilationErrors.nestedSubqueryReferencingOuterAndInnerQueryError(
        referencingBothPlans)
    }
    // An IN sub-query whose result can be unknown cannot be represented by the `exists` attribute
    // of an existence join once that result is observable, see above. Unless the caller keeps such
    // a sub-query as a residual, in which case no existence join is built for it and there is
    // nothing to reject: see `residuals`.
    val allUnknownSensitive = conditions.flatMap(unknownSensitiveInSubqueries(_, truthOnly = true))
    val unknownSensitive = allUnknownSensitive.filter(ownedBySubPlan)
    def observesUnknown(sq: Expression): Boolean = unknownSensitive.exists(_.fastEquals(sq))
    // Whether an IN or NOT IN whose unknown result is observable is nested below the unit `sq`,
    // which for an uncorrelated unit means in its compared values.
    def carriesUnknownSensitive(sq: Expression): Boolean =
      allUnknownSensitive.exists(u => !(u eq sq) && sq.exists(_ eq u))
    val residual = residuals match {
      case NoResiduals => Seq.empty
      case AntiJoinResiduals(reach) =>
        // Found as the units the rewrite would consume, so that a residual is one of them.
        val units = ArrayBuffer.empty[Expression]
        conditions.foreach(collectExistentialUnits(_, units))
        units.toSeq.filter { sq =>
          ownedBySubPlan(sq) && (sq match {
            case Not(_: InSubquery) | _: InSubquery if isUncorrelatedUnit(sq) =>
              // A positive IN kept where the join-condition handling may reach it is rewritten
              // there two-valued, which is exact while only truth is observed, so only a NOT IN,
              // whose IN that handling would rewrite positively under the NOT, is not kept.
              // Except, in the plan of a sub-query, a NOT IN whose compared values carry an IN or
              // NOT IN with an observable unknown: rewritten, it would carry that IN into an
              // existence join, whose condition the handling reaches in the same pass and makes
              // two-valued, even where the plan is never inlined. Kept whole, InSubqueryExec
              // evaluates it three-valued when the plan is not inlined.
              // A NOT IN that is not kept takes the null-aware rewrite. With a nullable comparison
              // its condition has no equi key, so its existence join runs as a broadcast
              // nested-loop join that broadcasts the list whatever its size, including in the plan
              // of a sub-query that is never inlined. The two cheaper implementations deferred
              // above isRouted in rewriteCarriedExistentialExprs are deferred here too.
              // TODO(SPARK-59862): when an enclosing query inlines the plan, its join-condition
              // handling rewrites such a kept NOT IN positively under the NOT, as before
              // SPARK-59351.
              reach == NotReached || observesUnknown(sq) || !joinConditionRewrites(sq) ||
                (reach == PossiblyReached &&
                  (sq.isInstanceOf[InSubquery] || carriesUnknownSensitive(sq)))
            case Not(_: InSubquery) | _: InSubquery =>
              reach == CertainlyReached && observesUnknown(sq)
            case _ => false
          })
        } ++
          // An unknown-sensitive one nested in a unit is not met above, and is not rejected here
          // where the policy would keep it as a unit: it travels with that unit, and is then
          // handled by the routing of the existence join built for it, or kept with it.
          unknownSensitive.filter(sq => isUncorrelatedUnit(sq) || reach == CertainlyReached)
    }
    // One below a residual is kept with it, since a residual is left whole.
    val unknownResult = unknownSensitive.filterNot { sq =>
      residual.exists(_.exists(_.fastEquals(sq)))
    }
    if (unknownResult.nonEmpty) {
      throw QueryCompilationErrors.nestedInSubqueryWithUnknownResultError(unknownResult)
    }
    def canRewrite(sq: Expression): Boolean =
      ownedBySubPlan(sq) && !residual.exists(_.fastEquals(sq))
    // Where the anti join is not certainly reached, the existence joins built here reject what
    // they carry whose unknown result is observable. In the plan of a sub-query no uncorrelated
    // unit rewritten here carries such an IN, since that unit is kept above.
    val rejectsCarriedUnknownResult = residuals != AntiJoinResiduals(CertainlyReached)
    val (newCond, newSubPlan, _) = rewriteExistentialExprWithAttrs(
      conditions, subPlan, canRewrite, rejectsUnknownResult = rejectsCarriedUnknownResult)
    (newCond, newSubPlan)
  }

  /**
   * Collects the IN sub-queries in `expr` whose result can be unknown and whose value is observed
   * beyond being TRUE, so that rewriting them into an existence join, whose `exists` attribute is
   * FALSE where IN is unknown, would be observable. See [[rewriteExistentialExprInJoinCondition]].
   *
   * `truthOnly` states whether the value of `expr` is only ever tested for being TRUE, which is
   * where unknown and FALSE cannot be told apart. That holds for the operands of AND and OR within
   * a condition that ends up in a Filter or a join condition, and for the positions
   * [[ReplaceNullWithFalseInPredicate]] rewrites for the same reason: the operand of an
   * `EqualNullSafe` against TRUE, and the predicate of an `If` or of a `CaseWhen` branch. The
   * result branches of a conditional are consumed wherever the conditional itself is, so they
   * inherit its context rather than being value positions of their own.
   *
   * It does not hold under NOT, where `NOT FALSE` is TRUE while `NOT unknown` is unknown. A NOT
   * directly over an IN sub-query is still safe, but for another reason: it is rewritten with a
   * null-aware join condition of its own, which is TRUE where the comparison is unknown, so the
   * negation of its `exists` attribute is FALSE there, as SQL requires.
   */
  private def unknownSensitiveInSubqueries(
      expr: Expression,
      truthOnly: Boolean): Seq[Expression] = {
    val reported = ArrayBuffer.empty[Expression]
    collectUnknownSensitiveInSubqueries(expr, truthOnly, reported)
    reported.toSeq
  }

  /**
   * Appends what [[unknownSensitiveInSubqueries]] reports to `reported`, in the order the
   * expression is walked. The results are accumulated rather than concatenated on the way back up,
   * so a condition with many reportable sub-queries does not copy the prefix at every node.
   */
  private def collectUnknownSensitiveInSubqueries(
      expr: Expression,
      truthOnly: Boolean,
      reported: ArrayBuffer[Expression]): Unit = expr match {
    case _ if !expr.containsAnyPattern(EXISTS_SUBQUERY, IN_SUBQUERY) =>
    case And(left, right) =>
      collectUnknownSensitiveInSubqueries(left, truthOnly, reported)
      collectUnknownSensitiveInSubqueries(right, truthOnly, reported)
    case Or(left, right) =>
      collectUnknownSensitiveInSubqueries(left, truthOnly, reported)
      collectUnknownSensitiveInSubqueries(right, truthOnly, reported)
    // `null <=> true` and `false <=> true` are both FALSE, so only truth is observed here whatever
    // consumes the comparison.
    case EqualNullSafe(left, Literal.TrueLiteral) =>
      collectUnknownSensitiveInSubqueries(left, truthOnly = true, reported)
    case EqualNullSafe(Literal.TrueLiteral, right) =>
      collectUnknownSensitiveInSubqueries(right, truthOnly = true, reported)
    // COALESCE(x, false) maps both unknown and FALSE to FALSE, so only truth is observed. A
    // different default does not: COALESCE(x, true) is TRUE where x is unknown and FALSE where x
    // is FALSE.
    case Coalesce(child +: rest) if rest.headOption.contains(Literal.FalseLiteral) =>
      collectUnknownSensitiveInSubqueries(child, truthOnly = true, reported)
    case If(predicate, trueValue, falseValue) =>
      collectUnknownSensitiveInSubqueries(predicate, truthOnly = true, reported)
      collectUnknownSensitiveInSubqueries(trueValue, truthOnly, reported)
      collectUnknownSensitiveInSubqueries(falseValue, truthOnly, reported)
    case CaseWhen(branches, elseValue) =>
      branches.foreach { case (condition, value) =>
        collectUnknownSensitiveInSubqueries(condition, truthOnly = true, reported)
        collectUnknownSensitiveInSubqueries(value, truthOnly, reported)
      }
      elseValue.foreach(collectUnknownSensitiveInSubqueries(_, truthOnly, reported))
    // A NOT directly over an IN sub-query is handled as that IN is, by `collectOrDescend`: it is
    // reported in a value position, where the FALSE its null-aware rewrite yields in place of
    // unknown would be observable, and descended into otherwise. The NOT itself is what gets
    // reported, so the diagnostics name the NOT IN the user wrote. Under any other NOT, unknown
    // is observable and `truthOnly` does not carry.
    case not @ Not(in: InSubquery) => collectOrDescend(not, in, truthOnly, reported)
    case Not(child) =>
      collectUnknownSensitiveInSubqueries(child, truthOnly = false, reported)
    case in: InSubquery => collectOrDescend(in, in, truthOnly, reported)
    case sq: SubqueryExpression =>
      // Only the hoisted join condition of a sub-query expression is a predicate, evaluated by
      // the join it is rewritten into. Its outer attributes are value expressions.
      sq.getJoinCond.foreach(
        collectUnknownSensitiveInSubqueries(_, truthOnly = true, reported))
      sq.getOuterAttrs.foreach(
        collectUnknownSensitiveInSubqueries(_, truthOnly = false, reported))
    case other =>
      other.children.foreach(
        collectUnknownSensitiveInSubqueries(_, truthOnly = false, reported))
  }

  /**
   * Appends `report` to `reported` if the IN sub-query `in` would lose an observable unknown, and
   * otherwise descends into the values it compares and into its list query. The descent matters
   * because [[InSubquery]] is a [[Predicate]] rather than a [[SubqueryExpression]], so an IN
   * sub-query nested in the values or in the hoisted join condition of another one is only reached
   * from here.
   */
  private def collectOrDescend(
      report: Expression,
      in: InSubquery,
      truthOnly: Boolean,
      reported: ArrayBuffer[Expression]): Unit = {
    if (!truthOnly && inSubqueryMayBeUnknown(in)) {
      reported += report
    } else {
      in.values.foreach(collectUnknownSensitiveInSubqueries(_, truthOnly = false, reported))
      collectUnknownSensitiveInSubqueries(in.query, truthOnly, reported)
    }
  }

  /**
   * Returns true if the row comparison of the IN sub-query `in` can evaluate to unknown, that is
   * if it can return NULL rather than only TRUE or FALSE. An existence join cannot represent that
   * third value, see [[rewriteExistentialExprInJoinCondition]].
   *
   * This deliberately does not use `InSubquery.nullable`, which under
   * `spark.sql.legacy.inSubqueryNullability` (SPARK-43413) reports only the nullability of the
   * compared values and ignores that of the list query's columns. What is protected here is the
   * three-valued result the rewrite would drop, which does not depend on that configuration, so
   * the nullability is re-derived from both sides.
   */
  private def inSubqueryMayBeUnknown(in: InSubquery): Boolean = {
    // Iterators, so a wide row-valued IN stops at the first nullable side rather than pairing up
    // the whole arity first.
    in.values.iterator.zip(in.query.childOutputs.iterator).exists {
      case (value, output) => value.nullable || output.nullable
    }
  }

  /**
   * Returns true if an existential sub-query nested strictly below `e` still carries a correlated
   * condition.
   *
   * A sub-query that is left in the join condition is left whole, since
   * [[rewriteExistentialExprWithAttrs]] does not descend into one it declines, so an existential
   * sub-query below it is left as well. Its own references may make it look routable --
   * a correlated IN owned by the sub-query plan is -- but this rule's routing does not reach it.
   * Where the `case j: Join` arm does not visit that condition, as with
   * `spark.sql.optimizer.decorrelatePredicateSubqueriesInJoinPredicate.enabled` disabled, nothing
   * does, and planning a [[ListQuery]] as an in-subquery filter drops the condition
   * [[PullupCorrelatedPredicates]] hoisted into it. Where that arm visits it, the arm collects and
   * rewrites that sub-query, and also collects an enclosing sub-query with outer attributes and,
   * with `spark.sql.optimizer.optimizeUncorrelatedInSubqueriesInJoinCondition.enabled` set, an
   * enclosing uncorrelated IN, rejecting one that references both of its join inputs. This rule
   * rejects the enclosing sub-query for carrying it, rather than the correlation being lost,
   * except where [[rewriteCarriedExistentialExprs]] leaves, off the sub-query-plan route, a
   * carried one the enabled arm does not collect, for that arm.
   */
  private def carriesCorrelatedSubquery(e: Expression): Boolean = {
    // Strictly below: `e` itself is classified by hasCorrelatedCondition.
    e.children.exists(_.exists {
      case sq @ (_: Exists | _: InSubquery) => hasCorrelatedCondition(sq)
      case _ => false
    })
  }

  /**
   * Returns true if `e` is an existential sub-query expression that still carries a correlated
   * condition, that is one that [[PullupCorrelatedPredicates]] hoisted into it and that would be
   * lost were the sub-query left in a join condition.
   *
   * This is decided from that condition rather than from `isCorrelated`, which is
   * `outerAttrs.nonEmpty`. The pull-up retains those outer attributes for idempotency, so they
   * outlive the condition that referenced them once BooleanSimplification has eliminated it, as in
   * `a IN (SELECT col1 FROM t3 WHERE false AND col1 = c1)`, which keeps `c1` as an outer
   * attribute while its condition is gone. Nothing is then lost by leaving the sub-query in the
   * join condition. The same reasoning appears in `rewriteDomainJoinsIfPresent`, which relies on
   * an eliminated condition leaving no domain join behind.
   */
  private def hasCorrelatedCondition(e: Expression): Boolean = e match {
    case Exists(_, _, _, joinCond, _) => joinCond.nonEmpty
    // A NOT IN is classified by the IN it negates, as the rewrite treats the two as one unit.
    case Not(in: InSubquery) => hasCorrelatedCondition(in)
    case InSubquery(_, ListQuery(_, _, _, _, joinCond, _)) => joinCond.nonEmpty
    case _ => false
  }

  /**
   * A NOT IN is classified by the IN it negates, as the rewrite treats the two as one unit.
   */
  private def negatedIn(sq: Expression): Expression = sq match {
    case Not(in: InSubquery) => in
    case other => other
  }

  /**
   * Returns true if the existential unit `sq`, as [[collectExistentialUnits]] collects it, has no
   * correlated condition of its own and carries no correlated sub-query below it, so that leaving
   * it in a join condition loses nothing.
   */
  private def isUncorrelatedUnit(sq: Expression): Boolean =
    !hasCorrelatedCondition(sq) && !carriesCorrelatedSubquery(negatedIn(sq))

  /**
   * Returns true if `sq` is an IN or NOT IN unit for which [[isUncorrelatedUnit]] holds. These are
   * the sub-queries `InSubqueryExec` evaluates three-valued where they are left in a join
   * condition; an EXISTS is never left in place for that reason.
   */
  private def isUncorrelatedInUnit(sq: Expression): Boolean = sq match {
    case Not(_: InSubquery) | _: InSubquery => isUncorrelatedUnit(sq)
    case _ => false
  }

  /**
   * Whether the `case j: Join` arm of this rule rewrites the existential unit `sq` when it reaches
   * a join condition holding it. It does so only with
   * `spark.sql.optimizer.decorrelatePredicateSubqueriesInJoinPredicate.enabled` set, and then for
   * an IN whose list query is correlated, for an uncorrelated one only with
   * `spark.sql.optimizer.optimizeUncorrelatedInSubqueriesInJoinCondition.enabled` set, and for a
   * correlated EXISTS. Correlated here means having outer attributes, which a list query keeps
   * after BooleanSimplification has removed the condition that read them, so it covers units
   * [[isUncorrelatedUnit]] calls uncorrelated. The arm rewrites an IN two-valued, and positively
   * under a NOT, so where it does not, an uncorrelated IN or NOT IN can be left in place for
   * `InSubqueryExec`. What that arm collects is decided by [[joinConditionCollects]] for both.
   */
  private def joinConditionRewrites(sq: Expression): Boolean =
    conf.getConf(DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION) &&
      joinConditionCollects(negatedIn(sq))

  /**
   * Whether the `case j: Join` arm of this rule collects `e` from a join condition it reaches,
   * and so rewrites it: an IN whose list query is correlated, an uncorrelated one only with
   * `spark.sql.optimizer.optimizeUncorrelatedInSubqueriesInJoinCondition.enabled` set, and a
   * correlated EXISTS. That arm and [[joinConditionRewrites]] both decide it here.
   */
  private def joinConditionCollects(e: Expression): Boolean = e match {
    case i: InSubquery =>
      i.query.isCorrelated || conf.getConf(OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION)
    case e: Exists => e.isCorrelated
    case _ => false
  }
}

 /**
  * Pull out all (outer) correlated predicates from a given subquery. This method removes the
  * correlated predicates from subquery [[Filter]]s and adds the references of these predicates
  * to all intermediate [[Project]] and [[Aggregate]] clauses (if they are missing) in order to
  * be able to evaluate the predicates at the top level.
  *
  * TODO: Look to merge this rule with RewritePredicateSubquery.
  */
object PullupCorrelatedPredicates extends Rule[LogicalPlan] with PredicateHelper {
   /**
    * Returns the correlated predicates and a updated plan that removes the outer references.
    */
  private def pullOutCorrelatedPredicates(
      sub: LogicalPlan,
      outer: LogicalPlan): (LogicalPlan, Seq[Expression]) = {
    val predicateMap = scala.collection.mutable.Map.empty[LogicalPlan, Seq[Expression]]

    /** Determine which correlated predicate references are missing from this plan. */
    def missingReferences(p: LogicalPlan): AttributeSet = {
      val localPredicateReferences = p.collect(predicateMap)
        .flatten
        .map(_.references)
        .reduceOption(_ ++ _)
        .getOrElse(AttributeSet.empty)
      localPredicateReferences -- p.outputSet
    }

    // Simplify the predicates before pulling them out.
    val transformed = BooleanSimplification(sub).transformUpWithBeforeAndAfterRuleOnChildren(
        _ => true) {
      case (_, f @ Filter(cond, child)) =>
        val (correlated, local) =
          splitConjunctivePredicates(cond).partition(containsOuter)

        // Rewrite the filter without the correlated predicates if any.
        correlated match {
          case Nil => f
          case xs if local.nonEmpty =>
            val newFilter = Filter(local.reduce(And), child)
            predicateMap += newFilter -> xs
            newFilter
          case xs =>
            predicateMap += child -> xs
            child
        }
      case (_, p @ Project(expressions, child)) =>
        val referencesToAdd = missingReferences(p)
        if (referencesToAdd.nonEmpty) {
          Project(expressions ++ referencesToAdd, child)
        } else {
          p
        }
      case (_, a @ Aggregate(grouping, expressions, child, _)) =>
        val referencesToAdd = missingReferences(a)
        DecorrelateInnerQuery.rejectObjectCorrelationKeys(referencesToAdd)
        if (referencesToAdd.nonEmpty) {
          Aggregate(grouping ++ referencesToAdd, expressions ++ referencesToAdd, child)
        } else {
          a
        }
      case (before: Distinct, after: Distinct) =>
        DecorrelateInnerQuery.rejectObjectCorrelationKeys(after.outputSet -- before.outputSet)
        after

      case (_, l @ Limit(_, _)) if predicateMap.nonEmpty =>
        // LIMIT is not supported in PullupCorrelatedPredicates, EXISTS/IN subqueries should be
        // handled by DecorrelateInnerQuery.
        throw new AnalysisException(
          errorClass =
            "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED",
          origin = l.origin,
          messageParameters = Map("treeNode" -> l.toString))
      case (_, p) =>
        p
    }

    // Make sure the inner and the outer query attributes do not collide.
    // In case of a collision, change the subquery plan's output to use
    // different attribute by creating alias(s).
    val baseConditions = predicateMap.values.flatten.toSeq
    val outerPlanInputAttrs = outer.inputSet
    val (newPlan, newCond) = if (outerPlanInputAttrs.nonEmpty) {
      val (plan, deDuplicatedConditions) =
        DecorrelateInnerQuery.deduplicate(transformed, baseConditions, outerPlanInputAttrs)
      (plan, stripOuterReferences(deDuplicatedConditions))
    } else {
      (transformed, stripOuterReferences(baseConditions))
    }
    (newPlan, newCond)
  }

   // Returns true if 'query' is guaranteed to return at most 1 row.
   private def guaranteedToReturnOneRow(query: LogicalPlan): Boolean = {
     if (query.maxRows.exists(_ <= 1)) {
       return true
     }
     val aggNode = query match {
       case havingPart@Filter(_, aggPart: Aggregate) => Some(aggPart)
       case aggPart: Aggregate => Some(aggPart)
       // LIMIT 1 is handled above, this is for all other types of LIMITs
       case Limit(_, aggPart: Aggregate) => Some(aggPart)
       case Project(_, aggPart: Aggregate) => Some(aggPart)
       case _: LogicalPlan => None
     }
     if (!aggNode.isDefined) {
       return false
     }
     val aggregates = aggNode.get.expressions.flatMap(_.collect {
       case a: AggregateExpression => a
     })
     if (aggregates.isEmpty) {
       return false
     }
     nonEquivalentGroupbyCols(query, aggNode.get).isEmpty
   }

  private def rewriteSubQueries(plan: LogicalPlan): LogicalPlan = {
    /**
     * This function is used as a aid to enforce idempotency of pullUpCorrelatedPredicate rule.
     * In the first call to rewriteSubqueries, all the outer references from the subplan are
     * pulled up and join predicates are recorded as children of the enclosing subquery expression.
     * The subsequent call to rewriteSubqueries would simply re-records the `children` which would
     * contains the pulled up correlated predicates (from the previous call) in the enclosing
     * subquery expression.
     */
    def getJoinCondition(newCond: Seq[Expression], oldCond: Seq[Expression]): Seq[Expression] = {
      if (newCond.isEmpty) oldCond else newCond
    }

    def decorrelate(
        sub: LogicalPlan,
        outer: LogicalPlan,
        handleCountBug: Boolean = false): (LogicalPlan, Seq[Expression]) = {
      if (SQLConf.get.decorrelateInnerQueryEnabled) {
        DecorrelateInnerQuery(sub, outer, handleCountBug)
      } else {
        pullOutCorrelatedPredicates(sub, outer)
      }
    }

    plan.transformExpressionsWithPruning(_.containsPattern(PLAN_EXPRESSION)) {
      case ScalarSubquery(sub, children, exprId, conditions, hint,
      mayHaveCountBugOld, needSingleJoinOld)
        if children.nonEmpty =>

        def mayHaveCountBugAgg(a: Aggregate): Boolean = {
          a.groupingExpressions.isEmpty && a.aggregateExpressions.exists(_.exists {
            case a: AggregateExpression => a.aggregateFunction.defaultResult.isDefined
            case _ => false
          })
        }

        // The below logic controls handling count bug for scalar subqueries in
        // [[DecorrelateInnerQuery]], and if we don't handle it here, we handle it in
        // [[RewriteCorrelatedScalarSubquery#constructLeftJoins]]. Note that handling it in
        // [[DecorrelateInnerQuery]] is always correct, and turning it off to handle it in
        // constructLeftJoins is an optimization, so that additional, redundant left outer joins are
        // not introduced.
        val handleCountBugInDecorrelate = SQLConf.get.decorrelateInnerQueryEnabled &&
          !conf.getConf(SQLConf.LEGACY_SCALAR_SUBQUERY_COUNT_BUG_HANDLING) && !(sub match {
          // Handle count bug only if there exists lower level Aggs with count bugs. It does not
          // matter if the top level agg is count bug vulnerable or not, because:
          // 1. If the top level agg is count bug vulnerable, it can be handled in
          // constructLeftJoins, unless there are lower aggs that are count bug vulnerable.
          // E.g. COUNT(COUNT + COUNT)
          // 2. If the top level agg is not count bug vulnerable, it can be count bug vulnerable if
          // there are lower aggs that are count bug vulnerable. E.g. SUM(COUNT)
          case agg: Aggregate => !agg.child.exists {
            case lowerAgg: Aggregate => mayHaveCountBugAgg(lowerAgg)
            case _ => false
          }
          case _ => false
        })
        val (newPlan, newCond) = decorrelate(sub, plan, handleCountBugInDecorrelate)
        val mayHaveCountBug = if (mayHaveCountBugOld.isDefined) {
          // For idempotency, we must save this variable the first time this rule is run, because
          // decorrelation introduces a GROUP BY is if one wasn't already present.
          mayHaveCountBugOld.get
        } else if (handleCountBugInDecorrelate) {
          // Count bug was already handled in the above decorrelate function call.
          false
        } else {
          // Check whether the pre-rewrite subquery had empty groupingExpressions. If yes, it may
          // be subject to the COUNT bug. If it has non-empty groupingExpressions, there is
          // no COUNT bug.
          val (topPart, havingNode, aggNode) = splitSubquery(sub)
          (aggNode.isDefined && aggNode.get.groupingExpressions.isEmpty)
        }
        val needSingleJoin = if (needSingleJoinOld.isDefined) {
          needSingleJoinOld.get
        } else {
          conf.getConf(SQLConf.SCALAR_SUBQUERY_USE_SINGLE_JOIN) && !guaranteedToReturnOneRow(sub)
        }
        ScalarSubquery(newPlan, children, exprId, getJoinCondition(newCond, conditions),
          hint, Some(mayHaveCountBug), Some(needSingleJoin))
      case Exists(sub, children, exprId, conditions, hint) if children.nonEmpty =>
        val (newPlan, newCond) = if (SQLConf.get.decorrelateInnerQueryEnabledForExistsIn) {
          decorrelate(sub, plan, handleCountBug = true)
        } else {
          pullOutCorrelatedPredicates(sub, plan)
        }
        Exists(newPlan, children, exprId, getJoinCondition(newCond, conditions), hint)
      case ListQuery(sub, children, exprId, numCols, conditions, hint) if children.nonEmpty =>
        val (newPlan, newCond) = if (SQLConf.get.decorrelateInnerQueryEnabledForExistsIn) {
          decorrelate(sub, plan, handleCountBug = true)
        } else {
          pullOutCorrelatedPredicates(sub, plan)
        }
        val joinCond = getJoinCondition(newCond, conditions)
        ListQuery(newPlan, children, exprId, numCols, joinCond, hint)
      case LateralSubquery(sub, children, exprId, conditions, hint) if children.nonEmpty =>
        val (newPlan, newCond) = decorrelate(sub, plan, handleCountBug = true)
        LateralSubquery(newPlan, children, exprId, getJoinCondition(newCond, conditions), hint)
    }
  }

  /**
   * Pull up the correlated predicates and rewrite all subqueries in an operator tree..
   */
  def apply(plan: LogicalPlan): LogicalPlan = plan.transformUpWithPruning(
    _.containsPattern(PLAN_EXPRESSION)) {
    case j: LateralJoin =>
      val newPlan = rewriteSubQueries(j)
      // Since a lateral join's output depends on its left child output and its lateral subquery's
      // plan output, we need to trim the domain attributes added to the subquery's plan output
      // to preserve the original output of the join.
      if (!j.sameOutput(newPlan)) {
        Project(j.output, newPlan)
      } else {
        newPlan
      }
    case j: Join if conf.getConf(DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION) =>
      rewriteSubQueries(j)
    // Only a few unary nodes (Project/Filter/Aggregate) can contain subqueries.
    case q: UnaryNode =>
      rewriteSubQueries(q)
    case s: SupportsSubquery =>
      rewriteSubQueries(s)
  }
}

/**
 * This rule rewrites correlated [[ScalarSubquery]] expressions into LEFT OUTER joins.
 */
object RewriteCorrelatedScalarSubquery extends Rule[LogicalPlan] with AliasHelper {
  /**
   * Extract all correlated scalar subqueries from an expression. The subqueries are collected using
   * the given collector. The expression is rewritten and returned.
   */
  private def extractCorrelatedScalarSubqueries[E <: Expression](
      expression: E,
      subqueries: ArrayBuffer[ScalarSubquery]): E = {
    val newExpression = expression.transformWithPruning(_.containsPattern(SCALAR_SUBQUERY)) {
      case s: ScalarSubquery if s.children.nonEmpty =>
        subqueries += s
        // Results of scalar subqueries are nullable (as they get connected to the rest of the
        // query via left outer join)
        s.plan.output.head.withNullability(true)
    }
    newExpression.asInstanceOf[E]
  }

  /**
   * Checks if given expression is foldable. Evaluates it and returns it as literal, if yes.
   * If not, returns the original expression. If the evaluation fails, returns the original
   * expression without its aliases.
   */
  private def tryEvalExpr(expr: Expression): Expression = {
    // Removes Alias over given expression, because Alias is not foldable.
    if (!trimAliases(expr).foldable) {
      // SPARK-28441: Some expressions, like PythonUDF, can't be statically evaluated.
      // Needs to evaluate them on query runtime.
      expr
    } else {
      try {
        Literal.create(expr.freshCopyIfContainsStatefulExpression().eval(), expr.dataType)
      } catch {
        // SPARK-61444: The result on zero tuples is only used for the outer rows without
        // matching rows, in a conditional branch such as If(IsNull(alwaysTrue), ...). If its
        // evaluation fails, e.g. with DIVIDE_BY_ZERO in ANSI mode, keep it, so that it is
        // evaluated later and the query fails only if the result on zero tuples is used.
        // Like ConstantFolding in conditional branches (SPARK-39106), tag it so that
        // ConstantFolding does not evaluate it again. Tag a copy: without attributes or
        // aggregates, the expression can be the node in the plan itself, e.g. `10 / 0` in the
        // output of an Aggregate, where ConstantFolding must still evaluate it.
        case NonFatal(_) =>
          val trimmed = trimAliases(expr).clone()
          trimmed.setTagValue(ConstantFolding.FAILED_TO_EVALUATE, ())
          trimmed
      }
    }
  }

  /**
   * Binds the given values to the placeholders of an expression containing zero or more
   * placeholders, and statically evaluates it if possible. If it is not foldable or its
   * evaluation fails, returns the bound expression, see `tryEvalExpr`.
   */
  private def bindingExpr(
      expr: Expression,
      bindings: Map[ExprId, Expression]): Expression = {
    val rewrittenExpr = expr transform {
      case r: AttributeReference =>
        bindings.getOrElse(r.exprId, Literal.create(null, r.dataType))
    }

    tryEvalExpr(rewrittenExpr)
  }

  /**
   * Statically evaluate an expression containing one or more aggregates on an empty input. If
   * it is not foldable or its evaluation fails, returns the expression with the aggregates
   * replaced by their results on an empty input, see `tryEvalExpr`.
   */
  private def evalAggExprOnZeroTups(expr: Expression) : Expression = {
    // AggregateExpressions are Unevaluable, so we need to replace all aggregates
    // in the expression with the value they would return for zero input tuples.
    // Also replace attribute refs (for example, for grouping columns) with NULL.
    val rewrittenExpr = expr transform {
      case a @ AggregateExpression(aggFunc, _, _, resultId, _) =>
        aggFunc.defaultResult.getOrElse(Literal.create(null, aggFunc.dataType))

      case a: AttributeReference => Literal.create(null, a.dataType)
    }

    tryEvalExpr(rewrittenExpr)
  }

  /**
   * Statically evaluate an [[Aggregate]] on an empty input and return a mapping
   * between its output attribute expression ID and evaluated result. A result that can't be
   * evaluated statically is an expression instead of a literal, see `evalAggExprOnZeroTups`.
   */
  def evalAggregateOnZeroTups(a: Aggregate): Map[ExprId, Expression] = {
    // Some of the expressions under the Aggregate node are the join columns
    // for joining with the outer query block. Fill those expressions in with
    // nulls and statically evaluate the remainder if possible.
    a.aggregateExpressions.map {
      case ref: AttributeReference => (ref.exprId, Literal.create(null, ref.dataType))
      case alias @ Alias(_: AttributeReference, _) =>
        (alias.exprId, Literal.create(null, alias.dataType))
      case alias @ Alias(l: Literal, _) =>
        // SPARK-43156: return literal real value, count bug does not apply to the count
        // function only, but all expressions in Aggregate that return non-null value for
        // empty input. So we return the real value of the literal here, then the literal
        // can be used for aggregate query result.
        (alias.exprId, l)
      case ne => (ne.exprId, evalAggExprOnZeroTups(ne))
    }.toMap
  }

  /**
   * Statically evaluate a scalar subquery on an empty input. A result that can't be evaluated
   * statically is an expression instead of a literal, see `tryEvalExpr`.
   *
   * <b>WARNING:</b> This method only covers subqueries that pass the checks under
   * [[org.apache.spark.sql.catalyst.analysis.CheckAnalysis]]. If the checks in
   * CheckAnalysis become less restrictive, this method will need to change.
   */
  private def evalSubqueryOnZeroTups(plan: LogicalPlan) : Option[Expression] = {
    // Inputs to this method will start with a chain of zero or more SubqueryAlias
    // and Project operators, followed by an optional Filter, followed by an
    // Aggregate. Traverse the operators recursively.
    def evalPlan(lp : LogicalPlan) : Map[ExprId, Expression] = lp match {
      case SubqueryAlias(_, child) => evalPlan(child)
      case Filter(condition, child) =>
        val bindings = evalPlan(child)
        if (bindings.isEmpty) {
          bindings
        } else {
          bindingExpr(condition, bindings) match {
            // The bound condition was evaluated. For filter condition, null is the same as false.
            case Literal(null, _) | Literal(false, BooleanType) => Map.empty
            case Literal(true, BooleanType) => bindings
            case bindCondition =>
              // We can't evaluate the condition, because it is not foldable or its evaluation
              // failed. Keep it in an `If`, see `tryEvalExpr`.
              bindings.map { case (id, expr) =>
                val newExpr = If(bindCondition, expr, Literal.create(null, expr.dataType))
                (id, newExpr)
              }
          }
        }

      case Project(projectList, child) =>
        val bindings = evalPlan(child)
        if (bindings.isEmpty) {
          bindings
        } else {
          projectList.map(ne => (ne.exprId, bindingExpr(ne, bindings))).toMap
        }

      case a: Aggregate =>
        evalAggregateOnZeroTups(a)

      case l: LeafNode =>
        l.output.map(a => (a.exprId, Literal.create(null, a.dataType))).toMap

      case p: LogicalPlan =>
        val bindings = p.children.map(evalPlan).reduce(_ ++ _)
        p.output.map(e => (e.exprId, bindingExpr(e, bindings))).toMap
    }

    val resultMap = evalPlan(plan)

    // By convention, the scalar subquery result is the leftmost field.
    resultMap.get(plan.output.head.exprId) match {
      case Some(Literal(null, _)) | None => None
      case o => o
    }
  }

  /**
   * Split the plan for a scalar subquery into the parts above the innermost query block
   * (first part of returned value), the HAVING clause of the innermost query block
   * (optional second part) and the Aggregate below the HAVING CLAUSE (optional third part).
   * When the third part is empty, it means the subquery is a non-aggregated single-row subquery.
   */
  def splitSubquery(
      plan: LogicalPlan): (Seq[LogicalPlan], Option[Filter], Option[Aggregate]) = {
    val topPart = ArrayBuffer.empty[LogicalPlan]
    var bottomPart: LogicalPlan = plan
    while (true) {
      bottomPart match {
        case havingPart @ Filter(_, aggPart: Aggregate) =>
          return (topPart.toSeq, Option(havingPart), Some(aggPart))

        case aggPart: Aggregate =>
          // No HAVING clause
          return (topPart.toSeq, None, Some(aggPart))

        case p @ Project(_, child) =>
          topPart += p
          bottomPart = child

        case s @ SubqueryAlias(_, child) =>
          topPart += s
          bottomPart = child

        case p: LogicalPlan if p.maxRows.exists(_ <= 1) =>
          // Non-aggregated one row subquery.
          return (topPart.toSeq, None, None)

        case Filter(_, op) =>
          throw QueryExecutionErrors.unexpectedOperatorInCorrelatedSubquery(op, " below filter")

        case op @ _ => throw QueryExecutionErrors.unexpectedOperatorInCorrelatedSubquery(op)
      }
    }

    throw QueryExecutionErrors.unreachableError()

  }

  // Name of generated column used in rewrite below
  val ALWAYS_TRUE_COLNAME = "alwaysTrue"

  /**
   * Construct a new child plan by left joining the given subqueries to a base plan.
   * This method returns the child plan and an attribute mapping
   * for the updated `ExprId`s of subqueries. If the non-empty mapping returned,
   * this rule will rewrite subquery references in a parent plan based on it.
   */
  private def constructLeftJoins(
      child: LogicalPlan,
      subqueries: ArrayBuffer[ScalarSubquery]): (LogicalPlan, AttributeMap[Attribute]) = {
    val subqueryAttrMapping = ArrayBuffer[(Attribute, Attribute)]()
    val newChild = subqueries.foldLeft(child) {
      case (currentChild, ScalarSubquery(sub, _, _, conditions, subHint, mayHaveCountBug,
      needSingleJoin)) =>
        val query = DecorrelateInnerQuery.rewriteDomainJoins(currentChild, sub, conditions)
        val origOutput = query.output.head
        // The subquery appears on the right side of the join, hence add its hint to the right
        // of a join hint
        val joinHint = JoinHint(None, subHint)

        val resultWithZeroTups = evalSubqueryOnZeroTups(query)
        val joinType = needSingleJoin match {
          case Some(true) => LeftSingle
          case _ => LeftOuter
        }
        lazy val planWithoutCountBug = Project(
          currentChild.output :+ origOutput,
          Join(currentChild, query, joinType, conditions.reduceOption(And), joinHint))

        if (Utils.isTesting) {
          assert(mayHaveCountBug.isDefined)
        }
        if (!SQLConf.get.legacyDuplicateBetweenInput && currentChild.output.contains(origOutput)) {
          // If we had multiple of the same scalar subqueries they will resolve to the same aliases.
          currentChild
        } else if (resultWithZeroTups.isEmpty) {
          // CASE 1: Subquery guaranteed not to have the COUNT bug because it evaluates to NULL
          // with zero tuples.
          planWithoutCountBug
        } else if (!mayHaveCountBug.getOrElse(true) &&
          !conf.getConf(SQLConf.DECORRELATE_SUBQUERY_LEGACY_INCORRECT_COUNT_HANDLING_ENABLED)) {
          // Subquery guaranteed not to have the COUNT bug because it had non-empty GROUP BY clause
          planWithoutCountBug
        } else {
          val (topPart, havingNode, aggNode) = splitSubquery(query)
          if (aggNode.isEmpty) {
            // SPARK-40862: When the aggregate node is empty, it means the subquery produces
            // at most one row and it is not subject to the COUNT bug.
            planWithoutCountBug
          } else {
            // Subquery might have the COUNT bug. Add appropriate corrections.
            val aggregate = aggNode.get

            // The next two cases add a leading column to the outer join input to make it
            // possible to distinguish between the case when no tuples join and the case
            // when the tuple that joins contains null values.
            // The leading column always has the value TRUE.
            val alwaysTrueExprId = NamedExpression.newExprId
            val alwaysTrueExpr = Alias(Literal.TrueLiteral,
              ALWAYS_TRUE_COLNAME)(exprId = alwaysTrueExprId)
            val alwaysTrueRef = AttributeReference(ALWAYS_TRUE_COLNAME,
              BooleanType)(exprId = alwaysTrueExprId)

            val aggValRef = query.output.head

            // TODO(SPARK-61660): a scalar Python or external UDF in `resultWithZeroTups` (the
            // result over zero rows) is lifted out of this branch by `ExtractPythonUDFs` /
            // `PlanExternalUDFs` and evaluated for every outer row, as it was in
            // DecorrelateInnerQuery before SPARK-61482, so it can fail on an outer row that has
            // matching rows. SPARK-61660 tracks evaluating it only for the rows that take this
            // branch here too; see the SPARK-61482 PR discussion on whether to do that with an
            // `EvalOnlyWhen` marker (CASE 3 builds a `CaseWhen`, which would also need a drop rule
            // in `SimplifyConditionals`) or by reading `If` / `CaseWhen` branch conditions
            // directly in `ExtractPythonUDFs` / `PlanExternalUDFs`.
            if (havingNode.isEmpty) {
              // CASE 2: Subquery with no HAVING clause
              val subqueryResultExpr =
                Alias(If(IsNull(alwaysTrueRef),
                  resultWithZeroTups.get,
                  aggValRef), origOutput.name)()
              subqueryAttrMapping += ((origOutput, subqueryResultExpr.toAttribute))
              Project(
                currentChild.output :+ subqueryResultExpr,
                Join(currentChild,
                  Project(query.output :+ alwaysTrueExpr, query),
                  joinType, conditions.reduceOption(And), joinHint))

            } else {
              // CASE 3: Subquery with HAVING clause. Pull the HAVING clause above the join.
              // Need to modify any operators below the join to pass through all columns
              // referenced in the HAVING clause.
              var subqueryRoot: UnaryNode = aggregate
              val havingInputs: Seq[NamedExpression] = aggregate.output

              topPart.reverse.foreach {
                case Project(projList, _) =>
                  subqueryRoot = Project(projList ++ havingInputs, subqueryRoot)
                case s@SubqueryAlias(alias, _) =>
                  subqueryRoot = SubqueryAlias(alias, subqueryRoot)
                case op => throw QueryExecutionErrors.unexpectedOperatorInCorrelatedSubquery(op)
              }

              // CASE WHEN alwaysTrue IS NULL THEN resultOnZeroTups
              //      WHEN NOT (original HAVING clause expr) THEN CAST(null AS <type of aggVal>)
              //      ELSE (aggregate value) END AS (original column name)
              val caseExpr = Alias(CaseWhen(Seq(
                (IsNull(alwaysTrueRef), resultWithZeroTups.get),
                (Not(havingNode.get.condition), Literal.create(null, aggValRef.dataType))),
                aggValRef),
                origOutput.name)()

              subqueryAttrMapping += ((origOutput, caseExpr.toAttribute))

              Project(
                currentChild.output :+ caseExpr,
                Join(currentChild,
                  Project(subqueryRoot.output :+ alwaysTrueExpr, subqueryRoot),
                  joinType, conditions.reduceOption(And), joinHint))
            }
          }
        }
    }
    (newChild, AttributeMap(subqueryAttrMapping))
  }

  private def updateAttrs[E <: Expression](
      exprs: Seq[E],
      attrMap: AttributeMap[Attribute]): Seq[E] = {
    if (attrMap.nonEmpty) {
      val newExprs = exprs.map { _.transform {
        case a: AttributeReference => attrMap.getOrElse(a, a)
      }}
      newExprs.asInstanceOf[Seq[E]]
    } else {
      exprs
    }
  }

  /**
   * Check if an [[Aggregate]] has no correlated subquery in aggregate expressions but
   * still has correlated scalar subqueries in its grouping expressions, which will not
   * be rewritten.
   */
  private def checkScalarSubqueryInAgg(a: Aggregate): Unit = {
    if (a.groupingExpressions.exists(hasCorrelatedScalarSubquery) &&
        !a.aggregateExpressions.exists(hasCorrelatedScalarSubquery)) {
      throw SparkException.internalError(
        s"Fail to rewrite correlated scalar subqueries in Aggregate:\n$a")
    }
  }

  /**
   * Rewrite [[Filter]], [[Project]] and [[Aggregate]] plans containing correlated scalar
   * subqueries.
   */
  def apply(plan: LogicalPlan): LogicalPlan = plan transformUpWithNewOutput {
    case a @ Aggregate(grouping, expressions, child, _) =>
      val subqueries = ArrayBuffer.empty[ScalarSubquery]
      val rewriteExprs = expressions.map(extractCorrelatedScalarSubqueries(_, subqueries))
      if (subqueries.nonEmpty) {
        // We currently only allow correlated subqueries in an aggregate if they are part of the
        // grouping expressions. As a result we need to replace all the scalar subqueries in the
        // grouping expressions by their result.
        val newGrouping = grouping.map { e =>
          subqueries.find(_.semanticEquals(e)).map(_.plan.output.head).getOrElse(e)
        }
        val (newChild, subqueryAttrMapping) = constructLeftJoins(child, subqueries)
        val newExprs = updateAttrs(rewriteExprs, subqueryAttrMapping)
        val newAgg = Aggregate(newGrouping, newExprs, newChild)
        val attrMapping = a.output.zip(newAgg.output)
        checkScalarSubqueryInAgg(newAgg)
        newAgg -> attrMapping
      } else {
        a -> Nil
      }
    case p @ Project(expressions, child) =>
      val subqueries = ArrayBuffer.empty[ScalarSubquery]
      val rewriteExprs = expressions.map(extractCorrelatedScalarSubqueries(_, subqueries))
      if (subqueries.nonEmpty) {
        val (newChild, subqueryAttrMapping) = constructLeftJoins(child, subqueries)
        val newExprs = updateAttrs(rewriteExprs, subqueryAttrMapping)
        val newProj = Project(newExprs, newChild)
        val attrMapping = p.output.zip(newProj.output)
        newProj -> attrMapping
      } else {
        p -> Nil
      }
    case f @ Filter(condition, child) =>
      val subqueries = ArrayBuffer.empty[ScalarSubquery]
      val rewriteCondition = extractCorrelatedScalarSubqueries(condition, subqueries)
      if (subqueries.nonEmpty) {
        val (newChild, subqueryAttrMapping) = constructLeftJoins(child, subqueries)
        val newCondition = updateAttrs(Seq(rewriteCondition), subqueryAttrMapping).head
        val newProj = Project(f.output, Filter(newCondition, newChild))
        val attrMapping = f.output.zip(newProj.output)
        newProj -> attrMapping
      } else {
        f -> Nil
      }
  }
}

/**
 * This rule rewrites [[LateralSubquery]] expressions into joins.
 */
object RewriteLateralSubquery extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan.transformUpWithPruning(
    _.containsPattern(LATERAL_JOIN)) {
    case LateralJoin(left, LateralSubquery(sub, _, _, joinCond, subHint), joinType, condition) =>
      val newRight = DecorrelateInnerQuery.rewriteDomainJoins(left, sub, joinCond)
      val newCond = (condition ++ joinCond).reduceOption(And)
      // The subquery appears on the right side of the join, hence add the hint to the right side
      Join(left, newRight, joinType, newCond, JoinHint(None, subHint))
  }
}

/**
 * This rule optimizes subqueries with OneRowRelation as leaf nodes.
 */
object OptimizeOneRowRelationSubquery extends Rule[LogicalPlan] {

  object OneRowSubquery {
    def unapply(plan: LogicalPlan): Option[UnaryNode] = {
      // SPARK-40800: always inline expressions to support a broader range of correlated
      // subqueries and avoid expensive domain joins.
      val alwaysInline = conf.getConf(SQLConf.ALWAYS_INLINE_ONE_ROW_RELATION_SUBQUERY)
      CollapseProject(EliminateSubqueryAliases(plan), alwaysInline = alwaysInline) match {
        case p @ Project(_, _: OneRowRelation) => Some(p)
        case g @ Generate(_, _, _, _, _, _: OneRowRelation) => Some(g)
        case p @ Project(_, Generate(_, _, _, _, _, _: OneRowRelation)) => Some(p)
        case _ => None
      }
    }
  }

  private def hasCorrelatedSubquery(plan: LogicalPlan): Boolean = {
    plan.exists(_.expressions.exists(SubqueryExpression.hasCorrelatedSubquery))
  }

  /**
   * Rewrite a subquery expression into one or more expressions. The rewrite can only be done
   * if there is no nested subqueries in the subquery plan.
   */
  private def rewrite(plan: LogicalPlan): LogicalPlan = plan.transformUpWithSubqueries {
    // A lateral subquery with a Generate over OneRowRelation, with or without a Project on top,
    // becomes a Generate over the left side, which evaluates the generator once per left row. A
    // left outer lateral join keeps a left row for which the generator returns no rows once, with
    // NULLs for the columns of the subquery, so its Generate becomes outer, which adds that row,
    // unless the generator returns a row for every input row, as stack and json_tuple do.
    // A Project over a Generate that is not outer must not compute values that are not NULL on
    // that row, nor evaluate inputs that can fail on it, as the subquery has no row there. A column
    // of the generator, and a null-intolerant, deterministic expression over one whose other inputs
    // can not fail, are NULL there already. For other expressions, such as coalesce, a literal, an
    // outer column, a Python UDF or an expression with an input that can fail, the Generate marks
    // the rows the generator returns, by a column that is not NULL on them or with
    // `GeneratedRowMarker`, and the Project gives NULL on the row it does not mark.
    case LateralJoin(
      left, right @ LateralSubquery(OneRowSubquery(plan), _, _, _, _), joinType, None)
        if !hasCorrelatedSubquery(right.plan) && right.joinCond.isEmpty =>
      val keepLeftRows = joinType == LeftOuter &&
        !conf.getConf(SQLConf.LEFT_LATERAL_JOIN_GENERATOR_LEGACY_DROP_ROWS_ENABLED)
      plan match {
        case Project(projectList, _: OneRowRelation) =>
          val newPList = stripOuterReferences(projectList)
          Project(left.output ++ newPList, left)

        case g @ Generate(generator, _, _, _, _, _: OneRowRelation) =>
          val newGenerator = stripOuterReference(generator)
          val keepRows = keepLeftRows && !returnsRowForEveryInput(newGenerator)
          g.copy(generator = newGenerator, outer = g.outer || keepRows, child = left)

        case Project(projectList, g @ Generate(generator, _, _, _, _, _: OneRowRelation)) =>
          val newGenerator = stripOuterReference(generator)
          val keepRows = keepLeftRows && !returnsRowForEveryInput(newGenerator)
          val generatorOutput = AttributeSet(g.generatorOutput)
          // The Generate becomes outer, so its columns are NULL on the row it adds. The Project
          // must reference them as nullable, or rules such as NullPropagation fold null checks
          // over them as if that row could not be NULL.
          val newPList = if (keepRows && !g.outer) {
            val nullableOutput =
              AttributeMap(g.generatorOutput.map(a => a -> a.withNullability(true)))
            stripOuterReferences(projectList).map(_.transformUp {
              case a: Attribute if nullableOutput.contains(a) => nullableOutput(a)
            }.asInstanceOf[NamedExpression])
          } else {
            stripOuterReferences(projectList)
          }
          // A column of the generator is NULL on the row that an outer Generate adds, and so is a
          // null-intolerant expression over one, such as a field of a struct column, whose other
          // inputs can not fail. On an outer Generate in the subquery, that row is a row of the
          // subquery.
          def nullOnAddedRow(e: Expression): Boolean = e match {
            case a: Attribute => generatorOutput.contains(a)
            case _ if e.nullIntolerant && e.deterministic =>
              val onAddedRow = e.children.map(nullOnAddedRow)
              onAddedRow.contains(true) && e.children.zip(onAddedRow).forall {
                case (c, n) => n || ExprUtils.canEvaluateUnconditionally(c)
              }
            case _ => false
          }
          // Whether a column of the Project is NULL on the added row without the marker.
          def needsNoMarker(e: NamedExpression): Boolean = e match {
            case a: Attribute => generatorOutput.contains(a)
            case Alias(child, _) => nullOnAddedRow(child)
            case _ => false
          }
          if (!keepRows || g.outer || newPList.forall(needsNoMarker)) {
            val newGenerate =
              g.copy(generator = newGenerator, outer = g.outer || keepRows, child = left)
            Project(left.output ++ newPList, newGenerate)
          } else {
            // The rows the generator returns are marked by a column that is not NULL on them and
            // is NULL on the added row, so that the Generate keeps a generator that whole-stage
            // codegen and nested column pruning support: a column that explode, posexplode,
            // inline, variant_explode or unnest, whose nullability Spark derives, declares not
            // nullable, such as the position of posexplode and variant_explode, the ordinality of
            // unnest or the key of explode over a map. Its type must have no struct: the marker
            // references the whole column, which would keep nested column pruning from extracting
            // its fields below the Generate. Without such a column, an explode becomes a
            // posexplode, an unnest an unnest with ordinality, and an inline a posexplode whose
            // struct fields a Project extracts. Other generators, such as UDTFs, are not in this
            // list and are wrapped in GeneratedRowMarker.
            // The marker is referenced as nullable, as it is NULL on that row.
            val notNullable = newGenerator match {
              case _: Explode | _: PosExplode | _: Inline | _: VariantExplode | _: Unnest =>
                g.generatorOutput.zip(newGenerator.elementSchema).collectFirst {
                  case (a, field) if !field.nullable &&
                      !field.dataType.existsRecursively(_.isInstanceOf[StructType]) => a
                }
              case _ => None
            }
            val (markedChild, marker) = (notNullable, newGenerator) match {
              case (Some(a), _) =>
                (g.copy(generator = newGenerator, outer = true, child = left), a)
              case (None, e: Explode) =>
                val pos = AttributeReference("pos", IntegerType, nullable = false)()
                val generate = g.copy(generator = PosExplode(e.child), outer = true,
                  generatorOutput = pos +: g.generatorOutput, child = left)
                (generate, pos)
              case (None, u: Unnest) =>
                // Without a column that can't be NULL, the unnest has no ordinality yet
                val ordinality = AttributeReference("ordinality", LongType, nullable = false)()
                val generate = g.copy(generator = u.copy(withOrdinality = true), outer = true,
                  generatorOutput = g.generatorOutput :+ ordinality, child = left)
                (generate, ordinality)
              case (None, i: Inline) =>
                val posExplode = PosExplode(i.child)
                val Seq(pos, struct) = DataTypeUtils.toAttributes(posExplode.elementSchema)
                val generate = g.copy(generator = posExplode, outer = true,
                  generatorOutput = Seq(pos, struct), child = left)
                // The outer Generate outputs pos and the struct as nullable, so the Project must
                // reference them as nullable too. Otherwise a field that can't be NULL in the
                // struct would be output as not nullable, though it is NULL on the added row.
                val nullableStruct = struct.withNullability(true)
                val fields = g.generatorOutput.zipWithIndex.map { case (a, ordinal) =>
                  Alias(GetStructField(nullableStruct, ordinal), a.name)(a.exprId, a.qualifier)
                }
                (Project(left.output ++ (pos.withNullability(true) +: fields), generate), pos)
              case _ =>
                val m = AttributeReference(GeneratedRowMarker.columnName, BooleanType)()
                val generate = g.copy(generator = GeneratedRowMarker(newGenerator), outer = true,
                  generatorOutput = g.generatorOutput :+ m, child = left)
                (generate, m)
            }
            val markerOnAddedRow = marker.withNullability(true)
            // A Python or external UDF is lifted out of the If and evaluated on every row, so an
            // expression with one is wrapped in EvalOnlyWhen, which evaluates it only on the rows
            // the generator returns. The If and the EvalOnlyWhen use one condition, so
            // SimplifyConditionals removes the EvalOnlyWhen once no UDF is left under it.
            def nullIfNotGenerated(e: Expression): Expression = {
              val generated = IsNotNull(markerOnAddedRow)
              If(generated,
                if (EvalOnlyWhen.hasLiftedUDF(e)) EvalOnlyWhen(generated, e) else e,
                Literal(null, e.dataType))
            }
            // Keep the expression IDs and the metadata, as the parent operators bind to them.
            val markedPList = newPList.map {
              case e if needsNoMarker(e) => e
              case a: Alias =>
                Alias(nullIfNotGenerated(a.child), a.name)(
                  a.exprId, a.qualifier, Some(a.metadata), a.nonInheritableMetadataKeys)
              case o =>
                throw SparkException.internalError(
                  s"Unexpected expression in a lateral subquery over a generator: $o")
            }
            Project(left.output ++ markedPList, markedChild)
          }

        case o =>
          throw SparkException.internalError(
            s"Unexpected plan when optimizing one row relation subquery: $o")
      }

    case p: LogicalPlan => p.transformExpressionsUpWithPruning(
      _.containsPattern(SCALAR_SUBQUERY)) {
      case s @ ScalarSubquery(OneRowSubquery(p @ Project(_, _: OneRowRelation)), _, _, _, _, _, _)
          if !hasCorrelatedSubquery(s.plan) && s.joinCond.isEmpty =>
        assert(p.projectList.size == 1)
        stripOuterReferences(p.projectList).head
    }
  }

  // Whether a generator returns at least one row for every input row, so that a left outer lateral
  // join over it is an inner one: stack returns its n rows, and n is at least 1, and json_tuple
  // returns one row, also for a NULL input or one that is not a JSON object.
  private def returnsRowForEveryInput(generator: Generator): Boolean = generator match {
    case _: Stack | _: JsonTuple => true
    case _ => false
  }

  def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.getConf(SQLConf.OPTIMIZE_ONE_ROW_RELATION_SUBQUERY)) {
      plan
    } else {
      rewrite(plan)
    }
  }
}
