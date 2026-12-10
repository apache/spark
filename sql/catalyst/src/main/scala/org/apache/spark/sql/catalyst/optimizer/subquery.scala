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
import org.apache.spark.sql.catalyst.optimizer.RewriteCorrelatedScalarSubquery.splitSubquery
import org.apache.spark.sql.catalyst.planning.{ExtractFiltersAndInnerJoins, PhysicalAggregation}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules._
import org.apache.spark.sql.catalyst.trees.TreePattern.{EXISTS_SUBQUERY, IN_SUBQUERY, LATERAL_JOIN, LIST_SUBQUERY, PLAN_EXPRESSION, SCALAR_SUBQUERY, USER_DEFINED_AGGREGATION}
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.{DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION, OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION,
  WRAP_EXISTS_IN_AGGREGATE_FUNCTION}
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


  def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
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

      // Filter the plan by applying left semi and left anti joins.
      val rewritten = withSubquery.foldLeft(newFilter) {
        case (p, Exists(sub, _, _, conditions, subHint)) =>
          val (joinCond, outerPlan) = rewriteExistentialExpr(conditions, p)
          val join = buildJoin(outerPlan, rewriteDomainJoinsIfPresent(outerPlan, sub, joinCond),
            LeftSemi, joinCond, subHint)
          Project(p.output, join)
        case (p, Not(Exists(sub, _, _, conditions, subHint))) =>
          val (joinCond, outerPlan) = rewriteExistentialExpr(conditions, p)
          val join = buildJoin(outerPlan, rewriteDomainJoinsIfPresent(outerPlan, sub, joinCond),
            LeftAnti, joinCond, subHint)
          Project(p.output, join)
        case (p, InSubquery(values, ListQuery(sub, _, _, _, conditions, subHint))) =>
          // Deduplicate conflicting attributes if any.
          val newSub = dedupSubqueryOnSelfJoin(p, sub, Some(values))
          val inConditions = values.zip(newSub.output).map(EqualTo.tupled)
          val (joinCond, outerPlan) = rewriteExistentialExpr(inConditions ++ conditions, p)
          val join = Join(outerPlan, rewriteDomainJoinsIfPresent(outerPlan, newSub, joinCond),
            LeftSemi, joinCond, JoinHint(None, subHint))
          Project(p.output, join)
        case (p, Not(InSubquery(values, ListQuery(sub, _, _, _, conditions, subHint)))) =>
          // This is a NULL-aware (left) anti join (NAAJ) e.g. col NOT IN expr
          // Construct the condition. A NULL in one of the conditions is regarded as a positive
          // result; such a row will be filtered out by the Anti-Join operator.

          // Note that will almost certainly be planned as a Broadcast Nested Loop join.
          // Use EXISTS if performance matters to you.

          // Deduplicate conflicting attributes if any.
          val newSub = dedupSubqueryOnSelfJoin(p, sub, Some(values))
          val inConditions = values.zip(newSub.output).map(EqualTo.tupled)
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
          val finalJoinCond = (nullAwareJoinConds ++ conditions).reduceLeft(And)
          Join(outerPlan, rewriteDomainJoinsIfPresent(outerPlan, newSub, Some(finalJoinCond)),
            LeftAnti, Option(finalJoinCond), JoinHint(None, subHint))
        case (p, predicate) =>
          val (newCond, inputPlan) = rewriteExistentialExpr(Seq(predicate), p)
          Project(p.output, Filter(newCond.get, inputPlan))
      }
      stayUp.reduceOption(And).map(Filter(_, rewritten)).getOrElse(rewritten)

    // This case takes care of predicate subqueries in join conditions that are not pushed down
    // to the children nodes by [[PushDownPredicates]].
    case j: Join if j.condition.exists(cond =>
      SubqueryExpression.hasInOrCorrelatedExistsSubquery(cond)) &&
      conf.getConf(DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION) =>

      val optimizeUncorrelatedInSubqueries =
        conf.getConf(OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION)
      val relevantSubqueries = j.condition.get.collect {
        case i: InSubquery if i.query.isCorrelated => i
        case i: InSubquery if !i.query.isCorrelated && optimizeUncorrelatedInSubqueries => i
        case e: Exists if e.isCorrelated => e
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
          val referenceLeft = e.references.intersect(j.left.outputSet).nonEmpty
          val referenceRight = e.references.intersect(j.right.outputSet).nonEmpty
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

  private def rewriteExistentialExprWithAttrs(
    exprs: Seq[Expression],
    plan: LogicalPlan): (Option[Expression], LogicalPlan, Seq[Attribute]) = {
    var newPlan = plan
    val introducedAttrs = ArrayBuffer.empty[Attribute]
    val newExprs = exprs.map { e =>
      e.transformDownWithPruning(_.containsAnyPattern(EXISTS_SUBQUERY, IN_SUBQUERY)) {
        case Exists(sub, _, _, conditions, subHint) =>
          val exists = AttributeReference("exists", BooleanType, nullable = false)()
          val existenceJoin = ExistenceJoin(exists)
          val newCondition = conditions.reduceLeftOption(And)
          newPlan =
            buildJoin(newPlan, rewriteDomainJoinsIfPresent(newPlan, sub, newCondition),
              existenceJoin, newCondition, subHint)
          introducedAttrs += exists
          exists
        case Not(InSubquery(values, ListQuery(sub, _, _, _, conditions, subHint))) =>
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
          newPlan = Join(newPlan,
            rewriteDomainJoinsIfPresent(newPlan, newSub, Some(finalJoinCond)),
            ExistenceJoin(exists), Some(finalJoinCond), joinHint)
          introducedAttrs += exists
          Not(exists)
        case InSubquery(values, ListQuery(sub, _, _, _, conditions, subHint)) =>
          val exists = AttributeReference("exists", BooleanType, nullable = false)()
          // Deduplicate conflicting attributes if any.
          val newSub = dedupSubqueryOnSelfJoin(newPlan, sub, Some(values))
          val inConditions = values.zip(newSub.output).map(EqualTo.tupled)
          val newConditions = (inConditions ++ conditions).reduceLeftOption(And)
          val joinHint = JoinHint(None, subHint)
          newPlan = Join(newPlan, rewriteDomainJoinsIfPresent(newPlan, newSub, newConditions),
            ExistenceJoin(exists), newConditions, joinHint)
          introducedAttrs += exists
          exists
      }
    }
    (newExprs.reduceOption(And), newPlan, introducedAttrs.toSeq)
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
    val transformed = BooleanSimplification(sub) transformUp {
      case f @ Filter(cond, child) =>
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
      case p @ Project(expressions, child) =>
        val referencesToAdd = missingReferences(p)
        if (referencesToAdd.nonEmpty) {
          Project(expressions ++ referencesToAdd, child)
        } else {
          p
        }
      case a @ Aggregate(grouping, expressions, child, _) =>
        val referencesToAdd = missingReferences(a)
        if (referencesToAdd.nonEmpty) {
          Aggregate(grouping ++ referencesToAdd, expressions ++ referencesToAdd, child)
        } else {
          a
        }

      case l @ Limit(_, _) if predicateMap.nonEmpty =>
        // LIMIT is not supported in PullupCorrelatedPredicates, EXISTS/IN subqueries should be
        // handled by DecorrelateInnerQuery.
        throw new AnalysisException(
          errorClass =
            "UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED",
          origin = l.origin,
          messageParameters = Map("treeNode" -> l.toString))
      case p =>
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

  // Whether `a` is an Aggregate without grouping expressions over outer references, whose one row
  // on empty input decorrelation can lose (see rewriteSubQueries).
  private[optimizer] def correlatedUngroupedAggregate(a: Aggregate): Boolean =
    a.groupingExpressions.isEmpty && SubExprUtils.hasOuterReferences(a)

  // Whether some aggregate function of `a` has a default result on empty input, such as COUNT.
  private def hasDefaultResult(a: Aggregate): Boolean =
    a.aggregateExpressions.exists(_.exists {
      case ae: AggregateExpression => ae.aggregateFunction.defaultResult.isDefined
      case _ => false
    })

  // Whether `a` has a user-defined aggregate function. Such a function has no default result, but
  // can return a value other than NULL on empty input, e.g. a Scala Aggregator with a zero that is
  // not NULL, while the count bug handling takes NULL there (see
  // RewriteCorrelatedScalarSubquery.evalAggregateOnZeroTups).
  private def hasUserDefinedAggregate(a: Aggregate): Boolean =
    a.aggregateExpressions.exists(_.exists {
      case ae: AggregateExpression =>
        ae.aggregateFunction.isInstanceOf[UserDefinedExpression] ||
          ae.aggregateFunction.containsPattern(USER_DEFINED_AGGREGATION)
      case _ => false
    })

  /**
   * Returns true if the Aggregate without grouping expressions `agg` returns the same result
   * over the one row that the Aggregate without grouping expressions below it returns on empty
   * input as over no rows, so that constructLeftJoins handles its count bug correctly even
   * though decorrelation loses that row, with fewer joins than DecorrelateInnerQuery. E.g.
   * SUM(s) and COLLECT_LIST(s) over s = MAX(b.v) return NULL and [] over both. The check is
   * conservative: it accepts only a short list of functions of `agg` directly over outputs of
   * lower aggregate functions, with only Projects between, and leaves other shapes that have
   * this property, such as STDDEV_SAMP(s), to DecorrelateInnerQuery. It is checked only where
   * countBugResult cannot be computed, e.g. for SUM(s) + (SELECT MAX(c) FROM t), whose result is
   * not a literal. It never accepts a lower Aggregate with a function with a `defaultResult`, such
   * as COUNT, which DecorrelateInnerQuery handled before SPARK-60501. Like the rest of the count
   * bug handling, this relies on `defaultResult` matching the result on empty input.
   */
  private def sameResultOverEmptyLowerAggregate(agg: Aggregate): Boolean = {
    // The attributes of `plan` that the count bug handling takes as NULL when the lower Aggregate
    // gets empty input.
    def nullOnEmptyInput(plan: LogicalPlan): Option[AttributeSet] = plan match {
      case Project(projectList, child) =>
        nullOnEmptyInput(child).map { attrs =>
          AttributeSet(projectList.collect {
            case a: Attribute if attrs.contains(a) => a
            case a @ Alias(c: Attribute, _) if attrs.contains(c) => a.toAttribute
          })
        }
      case lower: Aggregate if lower.groupingExpressions.isEmpty &&
          !lower.child.exists(_.isInstanceOf[Aggregate]) && !hasDefaultResult(lower) =>
        Some(AttributeSet(lower.aggregateExpressions.collect {
          case a @ Alias(_: AggregateExpression, _) => a.toAttribute
        }))
      case _ => None
    }
    val aggregates = agg.aggregateExpressions.flatMap(_.collect {
      case ae: AggregateExpression => ae
    })
    agg.groupingExpressions.isEmpty &&
      nullOnEmptyInput(agg.child).exists { attrs =>
        aggregates.forall { ae =>
          val sameResultOverNulls = ae.aggregateFunction match {
            case _: Max | _: Min | _: Sum | _: Average | _: Count | _: First | _: Last => true
            // With RESPECT NULLS, they collect the NULLs.
            case c: CollectList => c.ignoreNulls
            case c: CollectSet => c.ignoreNulls
            case _ => false
          }
          // A FILTER condition can fail on the row of NULLs, which constructLeftJoins does not
          // evaluate it on, so it is left to DecorrelateInnerQuery.
          ae.filter.isEmpty && sameResultOverNulls && ae.aggregateFunction.children.forall {
            case a: Attribute => attrs.contains(a)
            case _ => false
          }
        }
      }
  }

  /**
   * Whether `input`, the outer input of an operator with a correlated subquery, gives the same
   * rows when the domain joins of [[DecorrelateInnerQuery]] compute it again. The check is
   * conservative: it accepts only operators known to keep the same rows, deterministic
   * expressions, aggregate functions whose result does not depend on the order of the rows,
   * grouping keys in the output and DISTINCT, INTERSECT and EXCEPT only of types whose values that
   * compare equal are the same as keys (see keyStable), and leaf nodes other than a CTE
   * that is not inlined (which may be a non-deterministic one; a CTERelationRef does not tell) and
   * a streaming source (for which the domain joins fail). It also checks the plans of the
   * subqueries in `input`. A relation is taken to give the same rows again, as elsewhere in Spark,
   * e.g. in a self-join, except a LogicalRDD (in sql/core, so matched by name), whose RDD can
   * give other rows when computed again, e.g. one of random values. That also takes a DataFrame
   * from local data in classic PySpark or a checkpointed one, which do not. A source outside Spark
   * that gives other rows, e.g. over JDBC, is not detected, nor is a cached plan whose evicted
   * partitions give other rows when computed again. (An ExternalRDD, e.g. of Dataset.toDS() over
   * an RDD, is below a SerializeFromObject, which this check rejects.) Anything else,
   * e.g. a LIMIT (other than over rows of constants), a window function, a sample or a FIRST,
   * keeps the previous handling.
   */
  private def repeatableInput(input: LogicalPlan, inSubquery: Boolean = false): Boolean =
    !input.exists { p =>
      val known = p match {
        case _: Project | _: Filter | _: Join | _: Union | _: Sort | _: SubqueryAlias |
             _: RepartitionOperation | _: LateralJoin => true
        // They keep one of the rows that compare equal, which one depending on the order (see
        // keyStable).
        case _: Distinct | _: Intersect | _: Except => p.output.forall(a => keyStable(a.dataType))
        // The domain join of a subquery of an operator in `input` takes its domain from the input
        // of that operator, which this check accepts too. Directly in `input`, its domain comes
        // from outside the plan this rule sees.
        case _: DomainJoin => inSubquery
        // E.g. the LIMIT 1 that RewriteNonCorrelatedExists adds for an uncorrelated EXISTS.
        case l @ (_: LocalLimit | _: GlobalLimit) => constantOutput(l.children.head)
        // A grouping key keeps one of the values that compare equal too, which matters only where
        // the output has it.
        case a: Aggregate =>
          a.groupingExpressions.forall(g => keyStable(g.dataType) ||
            !a.aggregateExpressions.exists(_.exists(_.semanticEquals(g)))) &&
            !a.aggregateExpressions.exists(_.exists {
              case ae: AggregateExpression => !orderIrrelevant(ae.aggregateFunction)
              case _ => false
            })
        case _: CTERelationRef => false
        case l: LeafNode => !l.isStreaming && l.nodeName != "LogicalRDD"
        case _ => false
      }
      !known || !p.expressions.forall(_.deterministic) ||
        !p.subqueries.forall(repeatableInput(_, inSubquery = true))
    }

  // Whether every row of `plan` is the same row of constants, so that a LIMIT over it gives the
  // same rows whichever rows it keeps.
  private def constantOutput(plan: LogicalPlan): Boolean = plan match {
    case Project(projectList, _) => projectList.forall(trimAliases(_).foldable)
    case l @ (_: LocalLimit | _: GlobalLimit) => constantOutput(l.children.head)
    case _ => false
  }

  // Whether `f` gives the same value when computed again over the same rows in another order.
  // This is stricter than EliminateSorts.isOrderIrrelevantAggFunction, which only needs the
  // result not to depend on a Sort below the aggregate: floating-point addition is not
  // associative, so neither a SUM of floating-point values nor an AVG of anything but decimals
  // and ANSI intervals, which AVG adds up as DOUBLE, nor a CentralMomentAgg qualifies; and a SUM
  // or AVG of decimals becomes NULL on an overflow that depends on the order unless in ANSI
  // mode, where the overflow fails the query; try_sum and try_avg become NULL on an overflow in
  // any mode. MIN and MAX return the first of the values that compare equal, so they qualify only
  // for values that are the same when equal.
  private def orderIrrelevant(f: AggregateFunction): Boolean = f match {
    case m: Min => sameWhenEqual(m.child.dataType)
    case m: Max => sameWhenEqual(m.child.dataType)
    case _: Count | _: BitAndAgg | _: BitOrAgg | _: BitXorAgg => true
    case s: Sum => s.child.dataType match {
      case FloatType | DoubleType => false
      case _: DecimalType => s.evalContext.evalMode == EvalMode.ANSI
      case _ => s.evalContext.evalMode != EvalMode.TRY
    }
    case a: Average => a.child.dataType match {
      case _: DecimalType => a.evalMode == EvalMode.ANSI
      case _: AnsiIntervalType => a.evalMode != EvalMode.TRY
      case _ => false
    }
    case _ => false
  }

  // Whether values of `dt` that compare equal are the same, unlike -0.0 and 0.0, or 'a' and 'A' in
  // UTF8_LCASE. A user-defined type compares as its SQL type.
  private def sameWhenEqual(dt: DataType): Boolean = !dt.existsRecursively {
    case u: UserDefinedType[_] => !sameWhenEqual(u.sqlType)
    case FloatType | DoubleType => true
    case st: StringType => !st.supportsBinaryEquality
    case _ => false
  }

  // Whether grouping keys, or rows of DISTINCT, INTERSECT or EXCEPT, of `dt` are the same
  // whichever of the values that compare equal comes first, unlike 'a' and 'A' in UTF8_LCASE.
  // NormalizeFloatingNumbers normalizes floating-point keys in planning, but not in a
  // user-defined type, whose keys can then depend on the order too.
  private def keyStable(dt: DataType): Boolean = !dt.existsRecursively {
    case u: UserDefinedType[_] => !sameWhenEqual(u.sqlType)
    case st: StringType => !st.supportsBinaryEquality
    case _ => false
  }

  /**
   * For the correlated subquery `exprId` of an operator in `root`, the plan this rule runs on (the
   * whole query, or the plan of a subquery when OptimizeSubqueries optimizes it), whether the
   * rules that run before RewriteCorrelatedScalarSubquery builds the domain joins may put
   * something into the outer input of that operator that gives other rows when computed again.
   * PushDownPredicates can push a filter or join condition there, and with it a subquery of an
   * alias that it replaces on the way, e.g. of a Project above or of the operator itself, which
   * can be a copy of the subquery `exprId` itself. ReorderJoin can move a filter with the subquery
   * above the other inputs of the inner joins around it. CollapseProject can bring a correlated
   * subquery of a Project above into the operator, and PullUpProjectAliasThroughWindow can move
   * the subquery into a Project above windows, next to the subqueries there (the windows keep the
   * rows of the input). RewriteCorrelatedScalarSubquery joins the other correlated subqueries of
   * the operator to its input before this one, so the domain joins compute those joins again. The
   * check is conservative: it takes any non-deterministic filter or join condition; any subquery
   * other than `exprId` whose plan may give other rows when computed again (see repeatableInput)
   * in a filter or join condition, in an alias that such a condition may reach (see `reached`), or
   * in any other expression that is not an alias, such as a sort order, but not the lateral
   * subquery of a LateralJoin, which stays in its right side; any other correlated scalar
   * subquery that may return more than one row and whose plan may give other rows, since its
   * single join can then fail where computed again; the subquery `exprId` in such an alias if its
   * plan may give other rows, even where its result cannot change, such as a COUNT over a MAX
   * with a filter between; and
   * the subquery `exprId` in the conditions of inner joins that ReorderJoin reorders if one of
   * their inputs may give other rows. It computes these once for `root`. Of the
   * cases of LimitPushDown for a Project, the ones into a join and, for a LIMIT 1, through a
   * group-only Aggregate keep the LIMIT above a Project with a scalar subquery with a domain join
   * with keepLimitAbove; the ones over UDF evaluation nodes or a UnionLoop occur only after the
   * rewrite or in inputs that repeatableInput rejects. LimitPushDownThroughWindow, which pushes a
   * LIMIT below a Window under a Project, does not see such a Project before the rewrite either:
   * repeatableInput rejects a Window in the outer input, and PullUpProjectAliasThroughWindow, which
   * moves the subquery above windows, runs after it and before RewriteCorrelatedScalarSubquery in
   * the same batch. A correlated scalar subquery in a grouping expression is in a Project below
   * the Aggregate by then (PullOutGroupingExpressions).
   */
  private def mayMoveIntoOuterInput(root: LogicalPlan): ExprId => Boolean = {
    lazy val nonDeterministicCondition = root.exists {
      case p @ (_: Filter | _: Join) => !p.expressions.forall(_.deterministic)
      case _ => false
    }
    lazy val expressions = root.flatMap(_.expressions)
    lazy val unrepeatable = expressions.flatMap(_.collect {
      case s: SubqueryExpression if !repeatableInput(s.plan, inSubquery = true) => s.exprId
    }).toSet
    // The attributes that a filter or join condition may reach: those it references, and those
    // that the aliases it may replace them with reference, also through a Union, which
    // PushDownPredicates pushes a filter into each child of by the position of the attribute, and
    // an EXCEPT ALL or INTERSECT ALL, which RewriteExceptAll and RewriteIntersectAll turn into a
    // Union of the children first.
    lazy val reached = {
      // The attributes that a condition on an attribute may reach in one step, by its exprId.
      val next = root.flatMap {
        case u @ (_: Union | Except(_, _, true) | Intersect(_, _, true)) =>
          u.output.indices.map(i => u.output(i).exprId -> u.children.map(_.output(i)))
        case p => p.expressions.collect { case a: Alias => a.exprId -> a.references.toSeq }
      }.groupMapReduce(_._1)(_._2)(_ ++ _)
      var acc = AttributeSet(root.flatMap {
        case f: Filter => Seq(f.condition)
        case j: Join => j.condition.toSeq
        case _ => Nil
      }.flatMap(_.references))
      var more = acc
      while (more.nonEmpty) {
        more = AttributeSet(more.toSeq.flatMap(a => next.getOrElse(a.exprId, Nil))) -- acc
        acc ++= more
      }
      acc
    }
    def subqueryIds(exprs: Seq[Expression]): Set[ExprId] =
      exprs.flatMap(_.collect { case s: SubqueryExpression => s.exprId }).toSet
    lazy val moving = if (unrepeatable.isEmpty) Set.empty[ExprId] else {
      unrepeatable.intersect(subqueryIds(root.flatMap {
        // Its lateral subquery stays in the right side of the join.
        case j: LateralJoin => j.condition.toSeq
        case p => p.expressions.filter {
          case a: Alias => reached.contains(a.toAttribute)
          case _ => true
        }
      }))
    }
    lazy val copied = if (unrepeatable.isEmpty) Set.empty[ExprId] else {
      unrepeatable.intersect(subqueryIds(expressions.collect {
        case a: Alias if reached.contains(a.toAttribute) => a
      }))
    }
    lazy val rowsMayChange = expressions.flatMap(_.collect {
      case s: ScalarSubquery if s.outerAttrs.nonEmpty && unrepeatable(s.exprId) &&
          !guaranteedToReturnOneRow(s.plan) => s.exprId
    })
    // ExtractFiltersAndInnerJoins flattens a whole chain of inner joins and filters from its top,
    // and a chain below has a part of its inputs and conditions, so checking only the top of each
    // chain, and going on in its inputs, gives the same conditions as checking every chain. For
    // another join, it returns the join itself as the only input; ReorderJoin does not reorder
    // it, and its children are checked as those of any other node.
    def reorderedConditions(p: LogicalPlan): Seq[Expression] = p match {
      case ExtractFiltersAndInnerJoins(input, conditions) if input.size > 1 =>
        val own = if (conditions.exists(SubqueryExpression.hasCorrelatedSubquery) &&
            !input.forall(i => repeatableInput(i._1))) {
          conditions
        } else {
          Nil
        }
        own ++ input.flatMap(i => reorderedConditions(i._1))
      case _ => p.children.flatMap(reorderedConditions)
    }
    lazy val reordered = subqueryIds(reorderedConditions(root))
    exprId => nonDeterministicCondition || moving.exists(_ != exprId) || copied(exprId) ||
      rowsMayChange.exists(_ != exprId) || reordered(exprId)
  }

  private def rewriteSubQueries(plan: LogicalPlan, mayMove: ExprId => Boolean): LogicalPlan = {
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
      if (conf.decorrelateInnerQueryEnabled) {
        DecorrelateInnerQuery(sub, outer, handleCountBug)
      } else {
        pullOutCorrelatedPredicates(sub, outer)
      }
    }

    // Whether the outer input of `plan` gives the same rows when computed again (see below).
    lazy val inputRepeatable = plan.children.forall(repeatableInput(_))

    plan.transformExpressionsWithPruning(_.containsPattern(PLAN_EXPRESSION)) {
      case ScalarSubquery(sub, outerAttrs, exprId, conditions, hint,
      mayHaveCountBugOld, needSingleJoinOld, countBugResultOld)
        if outerAttrs.nonEmpty =>

        // An Aggregate without grouping expressions returns one row even on empty input,
        // whatever its aggregate functions are, and an Aggregate above it sees that row. If the
        // Aggregate is correlated, decorrelation can lose that row (see below). An uncorrelated
        // one keeps its row: [[DecorrelateInnerQuery]] leaves a subtree without outer references
        // unchanged or inner joins it with the domain, and mayHaveCountBugAgg uses the same check
        // (SubExprUtils.hasOuterReferences).
        // An Aggregate with an aggregate function with a default result, such as COUNT, also
        // qualifies, correlated or not, as before SPARK-60501. Where no lower Aggregate without
        // grouping expressions is such an Aggregate, the result of the subquery for an outer row
        // without matching rows is computed from the subquery before decorrelation if possible
        // (countBugResult below), and constructLeftJoins uses it, so that the subquery does not
        // need the domain joins of DecorrelateInnerQuery, which compute the outer input again.
        // Otherwise a correlated lower Aggregate without grouping expressions selects
        // decorrelation, except with LEGACY_SCALAR_SUBQUERY_NESTED_AGGREGATE_COUNT_BUG_BEHAVIOR
        // and where the domain joins of DecorrelateInnerQuery are known not to work, so as not to
        // make such queries worse than before: where the outer input, or a join of another
        // subquery to it, may give other rows when computed again (see repeatableInput and
        // mayMoveIntoOuterInput), for outer references that are not orderable, for which the
        // domain joins fail, and for outer references of a type whose equal values may differ
        // (see sameWhenEqual), of which the domain joins keep one and give its result to the
        // outer rows with the others. So does a subquery with a scalar Python or external UDF in
        // the values over no rows of a correlated lower Aggregate without grouping expressions,
        // which DecorrelateInnerQuery computes in the count bug branch, when the conditional
        // evaluation of SPARK-61482 is off, since the UDF would then run for every outer row. One
        // in the top Aggregate runs for every outer row on master too (see constructLeftJoins).
        // A subquery with a user-defined aggregate function in a lower Aggregate without grouping
        // expressions (see hasUserDefinedAggregate) keeps the handling of before altogether, as
        // with the legacy conf, also without countBugResult below. For a correlated such
        // Aggregate, countBugResult and the domain joins take NULL as its value over no rows,
        // which can be wrong, while master, unless a function with a default result is next to
        // it, evaluates the top Aggregate over no rows instead, which is right for some of them,
        // e.g. COUNT(*) FILTER (WHERE s IS NULL) over a Scala Aggregator with a zero of 0. The
        // check also takes an uncorrelated one, and one next to a function with a default
        // result, to be conservative; master handles those the same way.
        val lowerAggs = sub match {
          case agg: Aggregate => agg.child.collect { case a: Aggregate => a }
          case _ => Nil
        }
        val legacyNestedAggregate =
          conf.getConf(SQLConf.LEGACY_SCALAR_SUBQUERY_NESTED_AGGREGATE_COUNT_BUG_BEHAVIOR) ||
            lowerAggs.exists(a => a.groupingExpressions.isEmpty && hasUserDefinedAggregate(a))
        lazy val domainJoinsWork = inputRepeatable && !mayMove(exprId) &&
          outerAttrs.forall(e => RowOrdering.isOrderable(e.dataType) && sameWhenEqual(e.dataType))
        lazy val onlyDefaultResultSelectsDecorrelation = legacyNestedAggregate ||
          !domainJoinsWork ||
          (!conf.getConf(
            SQLConf.DECORRELATE_INNER_QUERY_COUNT_BUG_EVAL_UDF_CONDITIONALLY_ENABLED) &&
            lowerAggs.exists(a => correlatedUngroupedAggregate(a) &&
              RewriteCorrelatedScalarSubquery.evalAggregateOnZeroTups(a).values
                .exists(EvalOnlyWhen.hasLiftedUDF)))
        lazy val correlatedLowerAggs = lowerAggs.filter(correlatedUngroupedAggregate)
        // The lower Aggregates that selected decorrelation before SPARK-60501, correlated or not.
        def defaultResultCountBugAgg(a: Aggregate): Boolean =
          a.groupingExpressions.isEmpty && hasDefaultResult(a)
        def mayHaveCountBugAgg(a: Aggregate): Boolean = defaultResultCountBugAgg(a) ||
          (correlatedUngroupedAggregate(a) && !onlyDefaultResultSelectsDecorrelation)
        // Whether no lower Aggregate selects decorrelation as before SPARK-60501, which is where
        // countBugResult below and DomainJoin.keepLimitAbove apply.
        lazy val noDefaultResultCountBugAgg =
          sub.isInstanceOf[Aggregate] && !lowerAggs.exists(defaultResultCountBugAgg)
        // Whether this rule handles the count bug at all, in either place.
        val handleCountBug = conf.decorrelateInnerQueryEnabled &&
          !conf.getConf(SQLConf.LEGACY_SCALAR_SUBQUERY_COUNT_BUG_HANDLING)

        // The result for an outer row without matching rows of a subquery whose top Aggregate is
        // over a correlated lower Aggregate without grouping expressions, if
        // evalSubqueryOnEmptyCorrelatedInput can compute it from the subquery before
        // decorrelation (see above). It is kept when this rule runs again on the decorrelated
        // subquery.
        val countBugResult = if (mayHaveCountBugOld.isDefined) {
          countBugResultOld
        } else if (handleCountBug && !legacyNestedAggregate && noDefaultResultCountBugAgg &&
            correlatedLowerAggs.nonEmpty) {
          RewriteCorrelatedScalarSubquery.evalSubqueryOnEmptyCorrelatedInput(sub)
        } else {
          None
        }

        // The below logic controls handling count bug for scalar subqueries in
        // [[DecorrelateInnerQuery]], and if we don't handle it here, we handle it in
        // [[RewriteCorrelatedScalarSubquery#constructLeftJoins]]. Note that handling it in
        // [[DecorrelateInnerQuery]] is correct where its domain joins work (see domainJoinsWork
        // above), and turning it off to handle it in constructLeftJoins is otherwise an
        // optimization, so that additional, redundant left outer joins are not introduced.
        val handleCountBugInDecorrelate = countBugResult.isEmpty && handleCountBug && !(sub match {
          // If the top level node is an Agg, handle count bug in DecorrelateInnerQuery only if
          // there exists a lower level Agg for which mayHaveCountBugAgg holds. Decorrelation
          // groups a correlated lower level Agg by the outer (domain) columns, so it returns no
          // row for an outer row without matching rows, instead of the one row it returns on
          // empty input. constructLeftJoins only handles the count bug of the top level Agg and
          // cannot bring back that row, unless countBugResult (see above) gives it the result
          // for such an outer row. Whether it is needed does not follow from whether the
          // aggregate functions have a default result, e.g. COUNT(COUNT + COUNT), SUM(COUNT),
          // and COUNT(*) over MAX with a filter between all need it. Some shapes do not, because
          // the top level Agg returns the same result over that row as over no rows, e.g. SUM(s)
          // and COLLECT_LIST(s) over s = MAX; they are handled in constructLeftJoins, with fewer
          // joins (see sameResultOverEmptyLowerAggregate).
          case agg: Aggregate =>
            !lowerAggs.exists(mayHaveCountBugAgg) || sameResultOverEmptyLowerAggregate(agg)
          case _ => false
        })
        val (decorrelatedPlan, newCond) = decorrelate(sub, plan, handleCountBugInDecorrelate)
        // countBugResult is the result for an outer row for which the decorrelated subquery
        // returns no row. Where decorrelation adds a domain join anyway, as on master, e.g. for a
        // non-equality correlation or a correlation below a UNION ALL, such a row is one without
        // matching rows only if the domain has every outer row. It may miss rows with matching
        // rows where its domain joins are known not to work (see domainJoinsWork), or where
        // LimitPushDown pushes a LIMIT into the outer input that they compute again. Master gives
        // such a row the result over no rows (see evalSubqueryOnZeroTups), and countBugResult
        // would give it another wrong result where master's happens to be its result, e.g.
        // COUNT(*) FILTER (WHERE s IS NULL) over s = MAX. That does not matter where countBugResult
        // is the result of every outer row, as for COUNT(*) over a MAX, whose top Aggregate reads
        // nothing of the one row below it, or the same as master's result. Otherwise the
        // subquery does not use countBugResult where the domain joins are known not to work,
        // which keeps the results of master, also the wrong ones for outer rows without matching
        // rows, and keeps a LIMIT above it otherwise (see DomainJoin.keepLimitAbove). Among those
        // are outer references of a type whose equal values may differ (see sameWhenEqual): the
        // domain joins keep one of them, e.g. 0.0 for -0.0 and 0.0, and give its result to the
        // outer rows with the others, which can be master's result over no rows for one where
        // countBugResult would be wrong. This is decided the first time, as mayHaveCountBug.
        // With countBugResult, the top Aggregate is over exactly one row for every outer row, that
        // of the Aggregates of the chain below it (see evalSubqueryOnEmptyCorrelatedInput).
        lazy val countBugResultForEveryRow = sub match {
          case agg: Aggregate => agg.groupingExpressions.isEmpty &&
            agg.aggregateExpressions.forall(_.references.isEmpty)
          case _ => false
        }
        lazy val countBugResultAsOnMaster = {
          val onMaster = sub match {
            case agg: Aggregate if agg.groupingExpressions.isEmpty =>
              RewriteCorrelatedScalarSubquery.evalSubqueryOnZeroTups(decorrelatedPlan)
            case _ => None
          }
          (countBugResult.get, onMaster) match {
            case (Literal(null, _), None) => true
            case (result, Some(l: Literal)) => result.semanticEquals(l)
            case _ => false
          }
        }
        val countBugResultForMissedRows = mayHaveCountBugOld.isEmpty &&
          countBugResult.isDefined && decorrelatedPlan.exists(_.isInstanceOf[DomainJoin]) &&
          !countBugResultForEveryRow && !countBugResultAsOnMaster
        val countBugResultKept =
          if (countBugResultForMissedRows && !domainJoinsWork) {
            None
          } else {
            countBugResult
          }
        // With handleCountBugInDecorrelate, noDefaultResultCountBugAgg says that the count bug is
        // handled in DecorrelateInnerQuery only since SPARK-60501 (see DomainJoin.keepLimitAbove).
        // So does countBugResultForMissedRows for a subquery that uses countBugResult (see above).
        val newPlan = if ((handleCountBugInDecorrelate && noDefaultResultCountBugAgg) ||
            (countBugResultForMissedRows && countBugResultKept.isDefined)) {
          decorrelatedPlan.transform { case d: DomainJoin => d.copy(keepLimitAbove = true) }
        } else {
          decorrelatedPlan
        }
        val mayHaveCountBug = if (mayHaveCountBugOld.isDefined) {
          // For idempotency, we must save this variable the first time this rule is run, because
          // decorrelation introduces a GROUP BY is if one wasn't already present.
          mayHaveCountBugOld.get
        } else if (countBugResultKept.isDefined) {
          // constructLeftJoins handles the count bug with countBugResult, also for a grouped top
          // Aggregate over a lower Aggregate without grouping expressions.
          true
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
        ScalarSubquery(newPlan, outerAttrs, exprId, getJoinCondition(newCond, conditions),
          hint, Some(mayHaveCountBug), Some(needSingleJoin), countBugResultKept)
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
  def apply(plan: LogicalPlan): LogicalPlan = rewriteAll(plan, mayMoveIntoOuterInput(plan))

  private def rewriteAll(plan: LogicalPlan, mayMove: ExprId => Boolean): LogicalPlan =
    plan.transformUpWithPruning(_.containsPattern(PLAN_EXPRESSION)) {
      case j: LateralJoin =>
        val newPlan = rewriteSubQueries(j, mayMove)
        // Since a lateral join's output depends on its left child output and its lateral subquery's
        // plan output, we need to trim the domain attributes added to the subquery's plan output
        // to preserve the original output of the join.
        if (!j.sameOutput(newPlan)) {
          Project(j.output, newPlan)
        } else {
          newPlan
        }
      case j: Join if conf.getConf(DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION) =>
        rewriteSubQueries(j, mayMove)
      // Only a few unary nodes (Project/Filter/Aggregate) can contain subqueries.
      case q: UnaryNode =>
        rewriteSubQueries(q, mayMove)
      case s: SupportsSubquery =>
        rewriteSubQueries(s, mayMove)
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
   * statically is an expression instead of a literal, see `tryEvalExpr`. constructLeftJoins uses
   * ScalarSubquery.countBugResult instead where PullupCorrelatedPredicates set it (see
   * `evalSubqueryOnEmptyCorrelatedInput`).
   *
   * <b>WARNING:</b> This method only covers subqueries that pass the checks under
   * [[org.apache.spark.sql.catalyst.analysis.CheckAnalysis]]. If the checks in
   * CheckAnalysis become less restrictive, this method will need to change.
   */
  private[optimizer] def evalSubqueryOnZeroTups(plan: LogicalPlan) : Option[Expression] = {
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
   * Returns an expression that computes `ae` over the single input row `row` (the values of the
   * attributes of the input, by expression ID), or None if it cannot. For a
   * [[DeclarativeAggregate]], the expression applies its update expressions once to its initial
   * values, and then its evaluate expression; a FILTER keeps the initial values when its condition
   * does not hold. COLLECT_LIST and COLLECT_SET are computed directly where their arguments over
   * the row are literals, e.g. `m + 1` or `struct(m)` for a value `m` of the row. DISTINCT
   * does not change the result over a single row. Returns None for other functions, and if the
   * result does not keep the data type and nullability of `ae`. A result that depends on a
   * non-deterministic argument or FILTER is not a literal, and is not taken by the caller.
   */
  private def evalAggregateOnOneRow(
      ae: AggregateExpression,
      row: Map[ExprId, Expression]): Option[Expression] = {
    def bind(e: Expression): Expression = e.transform {
      case a: AttributeReference if row.contains(a.exprId) => row(a.exprId)
    }
    val f = bind(ae.aggregateFunction).asInstanceOf[AggregateFunction]
    val filter = ae.filter.map(c => tryEvalExpr(bind(c)))
    val result = f match {
      case f: DeclarativeAggregate =>
        def bindBuffer(e: Expression, values: Seq[Expression]): Expression = {
          val buffer = AttributeMap(f.aggBufferAttributes.zip(values))
          e.transform { case a: AttributeReference if buffer.contains(a) => buffer(a) }
        }
        val updated = f.updateExpressions.map(bindBuffer(_, f.initialValues))
        val filtered = filter match {
          case Some(cond) => updated.zip(f.initialValues).map { case (u, i) => If(cond, u, i) }
          case None => updated
        }
        Some(bindBuffer(f.evaluateExpression, filtered))
      case c @ (_: CollectList | _: CollectSet) if filter.forall(_.isInstanceOf[Literal]) =>
        val args = c.children.map(tryEvalExpr)
        if (args.forall(_.isInstanceOf[Literal])) {
          val agg = c.withNewChildren(args).asInstanceOf[TypedImperativeAggregate[_]]
            .withNewMutableAggBufferOffset(0).withNewInputAggBufferOffset(0)
          val buffer = new GenericInternalRow(1)
          agg.initialize(buffer)
          if (filter.forall(_.eval() == true)) agg.update(buffer, EmptyRow)
          Some(Literal.create(agg.eval(buffer), agg.dataType))
        } else {
          None
        }
      case _ => None
    }
    result.filter(r => r.dataType == ae.dataType && (ae.nullable || !r.nullable))
  }

  /**
   * Statically evaluates the correlated scalar subquery `plan`, BEFORE decorrelation, for an outer
   * row for which the decorrelated subquery returns no row, and returns the result, or None if it
   * cannot. Unlike `evalSubqueryOnZeroTups`, which sees the decorrelated subquery, this knows
   * which Aggregates have no grouping expressions, so that a lower one returns one row on empty
   * input, and computes the Aggregates above over that row.
   *
   * Returns None unless `plan` is an Aggregate over a chain of Projects, SubqueryAliases and
   * Aggregates down to the first other node, the correlated input. After decorrelation, which
   * groups each correlated Aggregate of the chain by the outer (domain) columns, each node of the
   * chain returns a row for an outer row if its child does, so the decorrelated subquery returns no
   * row for an outer row only if the correlated input is empty for it. That holds if the correlated
   * input has no correlated Aggregate without grouping expressions, whose row decorrelation loses,
   * and if the domain joins that decorrelation adds there anyway, e.g. for a non-equality
   * correlation, have every outer row (they compute the outer input again, as on master;
   * PullupCorrelatedPredicates does not use the result where they are known not to and that
   * matters, see rewriteSubQueries). So for such an outer row the correlated input is taken as
   * empty, and the chain is evaluated over it as before decorrelation: an Aggregate without
   * grouping expressions returns one row on empty input, of the default results of its aggregate
   * functions or NULL (see evalAggregateOnZeroTups; PullupCorrelatedPredicates does not call this
   * for a user-defined aggregate function there, which can return another value). An outer
   * reference in the chain does not change which rows it returns; a value or grouping key that
   * depends on one is not a literal, and is not taken (see below). A NULL result is a NULL
   * Literal, unlike in `evalSubqueryOnZeroTups`, since None here means that the result cannot be
   * computed.
   */
  private[optimizer] def evalSubqueryOnEmptyCorrelatedInput(
      plan: LogicalPlan): Option[Literal] = {
    // None: cannot evaluate. Some(None): no rows. Some(Some(row)): exactly one row.
    def rowsOf(lp: LogicalPlan): Option[Option[Map[ExprId, Expression]]] = lp match {
      case SubqueryAlias(_, child) => rowsOf(child)
      case Project(projectList, child) =>
        rowsOf(child).map(_.map(row => projectList.map(ne =>
          (ne.exprId, bindingExpr(ne, row))).toMap))
      case a: Aggregate =>
        rowsOf(a.child).flatMap {
          case None if a.groupingExpressions.isEmpty => Some(Some(evalAggregateOnZeroTups(a)))
          case None => Some(None)
          // A grouping key is computed over the row too. One that is not a literal there, e.g.
          // because it fails, as it would at runtime, or needs a Python UDF or an outer reference,
          // is not taken.
          case Some(row) if !a.groupingExpressions.forall(g =>
              bindingExpr(g, row).isInstanceOf[Literal]) => None
          case Some(row) =>
            val results = a.aggregateExpressions.map { ne =>
              val aggs = ne.collect { case ae: AggregateExpression => ae }
                .map(ae => ae -> evalAggregateOnOneRow(ae, row))
              if (aggs.exists(_._2.isEmpty)) {
                None
              } else {
                val values = aggs.map { case (ae, r) => (ae: Expression) -> r.get }.toMap
                val bound = ne.transformDown {
                  case ae: AggregateExpression => values(ae)
                  case a: AttributeReference if row.contains(a.exprId) => row(a.exprId)
                }
                Some((ne.exprId, tryEvalExpr(bound)))
              }
            }
            if (results.forall(_.isDefined)) Some(Some(results.map(_.get).toMap)) else None
        }
      case input if input.exists {
          case a: Aggregate => PullupCorrelatedPredicates.correlatedUngroupedAggregate(a)
          case _ => false
        } => None
      case _ => Some(None)
    }
    val result = plan match {
      case _: Aggregate => rowsOf(plan).map {
        case None => Literal.create(null, plan.output.head.dataType)
        case Some(row) => row(plan.output.head.exprId)
      }
      case _ => None
    }
    // Only a value is taken. An expression that failed to evaluate (see tryEvalExpr) is left to
    // DecorrelateInnerQuery where its domain joins work, which evaluates it in the aggregate
    // itself: optimizer rules can simplify such an expression in a conditional branch until the
    // failure is gone, e.g. a FILTER condition that fails on the NULL row in `If(cond, update,
    // initial)` where both update and initial are NULL. So is an expression that cannot be
    // evaluated statically, such as a Python UDF, which would also run for every outer row in the
    // branch (see constructLeftJoins).
    result.collect { case l: Literal => l }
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
      needSingleJoin, countBugResult)) =>
        val query = DecorrelateInnerQuery.rewriteDomainJoins(currentChild, sub, conditions)
        val origOutput = query.output.head
        // The subquery appears on the right side of the join, hence add its hint to the right
        // of a join hint
        val joinHint = JoinHint(None, subHint)

        val resultWithZeroTups = countBugResult match {
          case Some(Literal(null, _)) => None
          case Some(result) => Some(result)
          case None => evalSubqueryOnZeroTups(query)
        }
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
    case LateralJoin(
      left, right @ LateralSubquery(OneRowSubquery(plan), _, _, _, _), _, None)
        if !hasCorrelatedSubquery(right.plan) && right.joinCond.isEmpty =>
      plan match {
        case Project(projectList, _: OneRowRelation) =>
          val newPList = stripOuterReferences(projectList)
          Project(left.output ++ newPList, left)

        case g @ Generate(generator, _, _, _, _, _: OneRowRelation) =>
          val newGenerator = stripOuterReference(generator)
          g.copy(generator = newGenerator, child = left)

        case Project(projectList, g @ Generate(generator, _, _, _, _, _: OneRowRelation)) =>
          val newPList = stripOuterReferences(projectList)
          val newGenerator = stripOuterReference(generator)
          Project(left.output ++ newPList, g.copy(generator = newGenerator, child = left))

        case o =>
          throw SparkException.internalError(
            s"Unexpected plan when optimizing one row relation subquery: $o")
      }

    case p: LogicalPlan => p.transformExpressionsUpWithPruning(
      _.containsPattern(SCALAR_SUBQUERY)) {
      case s @ ScalarSubquery(
          OneRowSubquery(p @ Project(_, _: OneRowRelation)), _, _, _, _, _, _, _)
          if !hasCorrelatedSubquery(s.plan) && s.joinCond.isEmpty =>
        assert(p.projectList.size == 1)
        stripOuterReferences(p.projectList).head
    }
  }

  def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.getConf(SQLConf.OPTIMIZE_ONE_ROW_RELATION_SUBQUERY)) {
      plan
    } else {
      rewrite(plan)
    }
  }
}
