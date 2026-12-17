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

package org.apache.spark.sql.catalyst.analysis

import scala.collection.mutable

import org.apache.spark.sql.catalyst.expressions.{Alias, Expression, Literal, ScalarSubquery, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{CTERelationDef, CTERelationRef, LogicalPlan, OneRowRelation, Project, SubqueryAlias, WithCTE}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.RELATION_TIME_TRAVEL
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.errors.QueryCompilationErrors

/**
 * Evaluates the scalar subqueries in the timestamp of a time travel, so that the relation can be
 * resolved as of that timestamp.
 *
 * A subquery is evaluated as a query of its own. The CTEs that it references from the query
 * around it, and the CTEs that those reference in turn, are defined in the evaluated subquery,
 * as if its WITH clause defined them. The analyzer resolves the plan of a subquery expression on
 * its own, without the CTE definitions of the query around it. A time travel in such a plan that
 * references one of these CTEs is therefore left for the analysis of the query around it, and
 * this rule also visits the plans of subquery expressions.
 *
 * As the timestamp is evaluated once, and apart from the rest of the query, a CTE of a query
 * around the subquery that the subquery reads, directly or through another CTE that it reads,
 * cannot reference a column of an outer query, and cannot be MATERIALIZED: it would be evaluated
 * once for the subquery and once more for the other reads of it. It fails whether or not the
 * query has such a read, as not every read is in the plan when the timestamp is evaluated: CTE
 * substitution defers the lookup of a relation named by an IDENTIFIER clause with a non-literal
 * name, and a subquery expression of an operator above the time travel, e.g. in its SELECT list,
 * is resolved only after the time travel, which is resolved after its timestamp is evaluated.
 * A MATERIALIZED CTE that is defined inside a CTE that the subquery reads, e.g. in a subquery
 * expression of it, is evaluated with that CTE, and fails too. A MATERIALIZED CTE that the
 * subquery defines itself, e.g. in its own WITH clause, does not: nothing outside the subquery
 * can read it, so it is evaluated once, for the subquery. A CTE that is added only because an
 * unread CTE references it, such as an unread CTE of the subquery's own WITH clause, is not
 * evaluated, so neither restriction applies to it.
 */
class EvalSubqueriesForTimeTravel extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    // CTE substitution puts a definition after the definitions of its WITH clause that it reads,
    // and a subquery plan is collected after the plan around it, so a definition comes after
    // the definitions that it reads.
    lazy val cteDefs =
      plan.collectWithSubqueries { case cteDef: CTERelationDef => cteDef }.distinctBy(_.id)
    lazy val cteDefsById = cteDefs.map(cteDef => cteDef.id -> cteDef).toMap
    plan.resolveOperatorsUpWithSubqueriesAndPruning(_.containsPattern(RELATION_TIME_TRAVEL)) {
      case r @ RelationTimeTravel(_, Some(ts), _)
          if ts.resolved && SubqueryExpression.hasSubquery(ts) =>
        val readCTEDefs = ts.collect {
          case s: ScalarSubquery => s.exprId -> cteDefsReadBy(s.plan, cteDefs, cteDefsById)
        }.toMap
        val allReadCTEDefsFound = readCTEDefs.values.forall { case (_, complete) => complete }
        if (!allReadCTEDefsFound && AnalysisContext.get.isSubqueryPlan) {
          // This is the plan of a subquery expression, and it does not define every CTE that the
          // timestamp references, directly or through another CTE. Leave the time travel for the
          // analysis of the query around it, which evaluates it with the CTE definitions of that
          // query, or fails as before if no plan defines the CTE.
          r
        } else {
          val subqueryEvaluated = ts.transform {
            case s: ScalarSubquery =>
              val (defs, _) = readCTEDefs(s.exprId)
              evalScalarSubquery(s, defs, ts, cteDefsById)
          }
          r.copy(timestamp = Some(subqueryEvaluated))
        }
    }
  }

  /**
   * Evaluates the scalar subquery `s` of the timestamp `ts` as a query of its own, with the
   * definitions `defs` of the CTEs that it references, and returns its value. The evaluated plan
   * is analyzed first, then `defs` are checked, and only then is the plan executed, so the errors
   * of the analysis come before those of the check, and a definition that fails the check is
   * never evaluated. `cteDefsById` has the CTE definitions of the plan that holds the time travel
   * by id.
   */
  private def evalScalarSubquery(
      s: ScalarSubquery,
      defs: Seq[CTERelationDef],
      ts: Expression,
      cteDefsById: => Map[Long, CTERelationDef]): Literal = {
    // `RelationTimeTravel` is a leaf node, so a subquery in it cannot be correlated with the plan
    // around it. The definitions of the CTEs that it reads can be, and are checked by
    // `checkAddedCTEDefs` below.
    assert(!s.isCorrelated, "Correlated subquery should not appear in " +
      classOf[EvalSubqueriesForTimeTravel].getSimpleName)
    val subquery = if (defs.isEmpty) s else s.withNewPlan(WithCTE(s.plan, defs))
    // Wrap the scalar subquery in a Project over OneRowRelation to execute it through the normal
    // query execution path. This properly handles table references in the subquery (e.g., V2
    // tables).
    val wrappedPlan = Project(Seq(Alias(subquery, "result")()), OneRowRelation())
    val spark = SparkSession.active
    val qe = spark.sessionState.executePlan(wrappedPlan)
    // The errors of the analysis of the evaluated plan come first, e.g. the one for a
    // MATERIALIZED definition that references a column of an outer query.
    qe.analyzed
    checkAddedCTEDefs(defs, s, ts, cteDefsById)
    val result = qe.executedPlan.executeCollect().head.get(0, s.dataType)
    Literal(result, s.dataType)
  }

  /**
   * Returns the definitions of the CTEs that `plan` references but does not define, and of the
   * CTEs that those reference in turn, in the order of `cteDefs`, and whether `cteDefs` has all
   * of them. The ones that it does not have are left out, so executing the plan fails on them as
   * before. `cteDefsById` has the definitions of `cteDefs` by id.
   *
   * TODO: In the body of a recursive CTE, a timestamp subquery that reads that CTE has a
   * `UnionLoopRef` instead of a `CTERelationRef`, which cannot be planned outside the recursion,
   * so evaluating the subquery still fails with an internal error.
   */
  private def cteDefsReadBy(
      plan: LogicalPlan,
      cteDefs: => Seq[CTERelationDef],
      cteDefsById: => Map[Long, CTERelationDef]): (Seq[CTERelationDef], Boolean) = {
    val pending = mutable.Queue.from(outerCTEIds(plan))
    val readIds = mutable.HashSet.empty[Long]
    var complete = true
    while (pending.nonEmpty) {
      val id = pending.dequeue()
      if (readIds.add(id)) {
        cteDefsById.get(id) match {
          case Some(cteDef) => pending ++= outerCTEIds(cteDef.child)
          case None => complete = false
        }
      }
    }
    if (readIds.isEmpty) (Nil, true) else (cteDefs.filter(d => readIds.contains(d.id)), complete)
  }

  /** Returns the ids of the CTEs that `plan` references but does not define. */
  private def outerCTEIds(plan: LogicalPlan): Set[Long] = {
    val (defIds, refIds) = plan.collectWithSubqueries {
      case cteDef: CTERelationDef => Left(cteDef.id)
      case ref: CTERelationRef => Right(ref.cteId)
    }.partitionMap(identity)
    refIds.toSet -- defIds
  }

  /**
   * Fails if one of the definitions `defs` added to the evaluated scalar subquery `subquery` of
   * the timestamp `ts` cannot be evaluated with it on its own. Only the definitions that the
   * subquery reads count, not those that only an unread CTE of its own WITH clause reads, which
   * are added so that the plan defines every CTE that it references, but are not evaluated. A
   * definition that references a column of an outer query fails first, then a MATERIALIZED
   * definition, whether or not the plan reads it outside `subquery` too: such a read is not
   * always in the plan yet, see the class doc. The MATERIALIZED definitions include the ones
   * that are defined inside a definition that the subquery reads, e.g. in a subquery expression
   * of it: they are not in `defs`, but are evaluated with it. They do not include the ones that
   * `subquery` defines itself, which nothing outside it can read. `cteDefsById` has the CTE
   * definitions of the plan that holds the time travel by id.
   */
  private def checkAddedCTEDefs(
      defs: Seq[CTERelationDef],
      subquery: ScalarSubquery,
      ts: Expression,
      cteDefsById: => Map[Long, CTERelationDef]): Unit = {
    // Without an added definition, the subquery evaluates only CTEs that it defines itself.
    if (defs.nonEmpty) {
      val evaluatedIds = cteIdsRead(subquery.plan, cteDefsById)
      val evaluatedDefs = defs.filter(d => evaluatedIds.contains(d.id))
      // A definition references a column of an outer query if it does so at its own operator
      // level, which is what `MaterializedCTECheck` checks for a MATERIALIZED definition.
      if (evaluatedDefs.exists(MaterializedCTECheck.findOuterReference(_).isDefined)) {
        throw QueryCompilationErrors.invalidTimestampExprForTimeTravel(
          "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.COLUMN_REFERENCE", ts)
      }
      val ownIds = subquery.plan.collectWithSubqueries { case d: CTERelationDef => d.id }.toSet
      // In the order of the CTE ids, so that the same definition fails for the same query.
      (evaluatedIds -- ownIds).toSeq.sorted.flatMap(cteDefsById.get)
        .find(_.materialized.contains(true)).foreach { cteDef =>
          val cteName = cteDef.child match {
            case alias: SubqueryAlias => alias.alias
            case _ => cteDef.id.toString
          }
          throw QueryCompilationErrors.materializedCTEInTimeTravelTimestampError(
            cteName, cteDef.child.origin)
        }
    }
  }

  /**
   * Returns the ids of the CTEs that `plan` reads: directly, or in the definitions of the CTEs
   * that it reads, as `InlineCTE` counts the references of a CTE. `cteDefsById` has the
   * definitions to follow by id.
   */
  private def cteIdsRead(plan: LogicalPlan, cteDefsById: Map[Long, CTERelationDef]): Set[Long] = {
    val readIds = mutable.HashSet.empty[Long]
    val pending = mutable.Queue.empty[Long]
    def visit(p: LogicalPlan): Unit = p match {
      // A reference in a definition counts only if the CTE is read, see below.
      case _: CTERelationDef =>
      case ref: CTERelationRef => if (readIds.add(ref.cteId)) pending += ref.cteId
      case _ =>
        p.children.foreach(visit)
        p.expressions.foreach(_.foreach {
          case s: SubqueryExpression => visit(s.plan)
          case _ =>
        })
    }
    visit(plan)
    while (pending.nonEmpty) {
      cteDefsById.get(pending.dequeue()).foreach(cteDef => visit(cteDef.child))
    }
    readIds.toSet
  }
}
