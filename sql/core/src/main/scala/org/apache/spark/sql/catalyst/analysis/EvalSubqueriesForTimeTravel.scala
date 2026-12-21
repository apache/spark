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
import org.apache.spark.sql.catalyst.plans.logical.{CTERelationDef, CTERelationRef, LocalRelation, LogicalPlan, OneRowRelation, Project, SubqueryAlias, WithCTE}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.CurrentOrigin
import org.apache.spark.sql.catalyst.trees.TreePattern.RELATION_TIME_TRAVEL
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.QueryExecution

/**
 * Evaluates the scalar subqueries in the timestamp of a time travel, so that the relation can be
 * resolved as of that timestamp.
 *
 * A subquery is evaluated as a query of its own, each time the plan is analyzed. The CTEs that
 * it references from the query around it, and the CTEs that those reference in turn, are defined
 * by the evaluated query, as the WITH clause of a query defines the CTEs that a subquery
 * expression of it reads. Their definitions and the plan of the subquery are taken from a plan
 * whose analysis is not finished, and the analysis of the evaluated query finishes them, see
 * `analyzeScalarSubquery`. The analyzer resolves the plan of a subquery expression on its own,
 * without the CTE definitions of the query around it. A time travel in such a plan that
 * references one of these CTEs is therefore left for the analysis of the query around it, and
 * this rule also visits the plans of subquery expressions.
 *
 * A subquery is evaluated once for the plan, not for each row of an outer query, and apart from
 * the rest of the query. A CTE that is added to it and that it reads, directly or through
 * another CTE that it reads, therefore cannot reference a column of an outer query. The
 * evaluated query has no outer query to analyze such a reference with, so an empty relation
 * stands in for the definition of a CTE that has one. And if a CTE is added to a subquery of a
 * timestamp, no subquery of that timestamp can evaluate a MATERIALIZED CTE, wherever it is
 * defined:
 * - One of a query around the subquery would be evaluated once for the subquery and once more
 *   for the other reads of it, also when it is defined inside a CTE that the subquery reads,
 *   e.g. in a subquery expression of it. It fails whether or not the query has such a read, as
 *   not every read is in the plan when the timestamp is evaluated: CTE substitution defers the
 *   lookup of a relation named by an IDENTIFIER clause with a non-literal name, and a subquery
 *   expression of an operator above the time travel, e.g. in its SELECT list, is resolved only
 *   after the time travel, which is resolved after its timestamp is evaluated.
 * - One that the plan of a subquery defines can be a CTE of the subquery's own WITH clause,
 *   which nothing outside the subquery can read, or a copy of a definition that the rest of the
 *   query has too, see the TODO below. This rule cannot tell them apart, so it fails too.
 * A CTE that is added only because an unread CTE references it, such as an unread CTE of the
 * subquery's own WITH clause, is not evaluated, so it can reference a column of an outer query
 * and can be MATERIALIZED. The subqueries of a timestamp are all analyzed and checked before
 * one of them is executed, so a timestamp that fails a check executes none of them. A time
 * travel in the plan of one of them is evaluated before, when that plan is analyzed.
 *
 * The subqueries of a timestamp that no CTE is added to, as they reference no CTE of a query
 * around them, are evaluated as they are, and can evaluate a MATERIALIZED CTE that their plan
 * defines. A CTE of the own WITH clause of such a subquery is then evaluated once for each
 * evaluation of the subquery.
 *
 * TODO: The plan of such a subquery can also define a copy of a MATERIALIZED CTE of a query
 * around it. CTE substitution inlines the CTEs of some statements into their references, e.g.
 * those of MERGE, UPDATE, DELETE and a multi-insert, and accepts a MATERIALIZED CTE there only
 * in the WITH clause of a subquery expression. If that subquery expression is in a CTE that is
 * inlined, each reference of that CTE gets a copy of the MATERIALIZED definition, also a
 * reference in a timestamp subquery. The definition is then evaluated for the timestamp and
 * once more for the other copies, which share one evaluation without the time travel. This rule
 * cannot search for the other copies: one can be in the query around the plan of a subquery
 * expression that holds the time travel, which is analyzed on its own, or be added later, for
 * an IDENTIFIER clause with a non-literal name. This is also the case in a statement with
 * another time travel whose timestamp references a CTE of a query around it, which fails
 * without the definitions that this rule adds to that timestamp.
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
          // If a definition is added to one subquery of the timestamp, every subquery of it is
          // checked, see the class doc.
          val checkCTEDefs = readCTEDefs.values.exists { case (defs, _) => defs.nonEmpty }
          // Analyze and check every subquery, one after the other in their order in the
          // timestamp, before one of them is executed, so that a timestamp that fails a check
          // executes none of them.
          val executions = ts.collect {
            case s: ScalarSubquery =>
              val (defs, _) = readCTEDefs(s.exprId)
              s.exprId -> analyzeScalarSubquery(s, defs, ts, checkCTEDefs)
          }.toMap
          val subqueryEvaluated = ts.transform {
            case s: ScalarSubquery =>
              val qe = executions(s.exprId)
              Literal(qe.executedPlan.executeCollect().head.get(0, s.dataType), s.dataType)
          }
          r.copy(timestamp = Some(subqueryEvaluated))
        }
    }
  }

  /**
   * Returns the execution of the scalar subquery `s` of the timestamp `ts` as a query of its
   * own, with the definitions `defs` of the CTEs that it references. Its plan is analyzed, and
   * then, if `checkCTEDefs`, the CTE definitions that it evaluates are checked, so the errors of
   * the analysis come before those of the check. Nothing is executed.
   */
  private def analyzeScalarSubquery(
      s: ScalarSubquery,
      defs: Seq[CTERelationDef],
      ts: Expression,
      checkCTEDefs: Boolean): QueryExecution = {
    // `RelationTimeTravel` is a leaf node, so a subquery in it cannot be correlated with the plan
    // around it. The definitions of the CTEs that it references can be. A definition references
    // a column of an outer query if it does so at its own operator level, which is what
    // `MaterializedCTECheck` checks for a MATERIALIZED definition.
    assert(!s.isCorrelated, "Correlated subquery should not appear in " +
      classOf[EvalSubqueriesForTimeTravel].getSimpleName)
    val correlatedIds =
      defs.filter(MaterializedCTECheck.findOuterReference(_).isDefined).map(_.id).toSet
    // The evaluated plan gets the origin of the subquery, so that an error of its execution has
    // the query context of the subquery, not of the time travel.
    CurrentOrigin.withOrigin(s.origin) {
      // Wrap the scalar subquery in a Project over OneRowRelation to execute it through the
      // normal query execution path. This properly handles table references in the subquery
      // (e.g., V2 tables).
      val evaluatedPlan = if (defs.isEmpty) {
        Project(Seq(Alias(s, "result")()), OneRowRelation())
      } else {
        // The definitions are defined by the evaluated query, around the subquery, as the WITH
        // clause of a query defines the CTEs that a subquery expression of it reads. A definition
        // that references a column of an outer query cannot be analyzed without that query. An
        // empty relation with its output stands in for it, and `checkEvaluatedCTEDefs` fails if
        // the subquery reads it.
        val addedDefs = defs.map { cteDef =>
          val child =
            if (correlatedIds.contains(cteDef.id)) LocalRelation(cteDef.output) else cteDef.child
          cteDef.copy(child = child.clone())
        }
        // The definitions and the plan of the subquery are taken from a plan whose analysis is
        // not finished. They are resolved, but the analyzer may not yet have e.g. added the null
        // checks of a Scala UDF, pulled out a non-deterministic ORDER BY expression, or replaced
        // every SQL function: the rules after the resolution skip an operator that is not
        // resolved, as every operator above a reference to a CTE of a query around the subquery
        // is until that query resolves the reference, and the analyzer does not analyze the plan
        // of a subquery expression again once it is resolved. The analysis of the evaluated query
        // finishes the definitions of that query, so the plan of the subquery is one of them too.
        // They are copies, so that this analysis does not mark the plan that is being analyzed
        // as analyzed.
        // TODO: A subquery expression in the plan of the subquery that references a CTE of a
        // query around it is not finished this way. The analyzer leaves such a subquery
        // expression unfinished in any query, also without a time travel.
        val subqueryDef = CTERelationDef(s.plan.clone())
        val subqueryRef = CTERelationRef(
          subqueryDef.id, _resolved = true, subqueryDef.output, subqueryDef.isStreaming,
          maxRows = subqueryDef.maxRows)
        val project = Project(Seq(Alias(s.withNewPlan(subqueryRef), "result")()), OneRowRelation())
        WithCTE(project, addedDefs :+ subqueryDef)
      }
      val qe = SparkSession.active.sessionState.executePlan(evaluatedPlan)
      // The errors of the analysis of the evaluated plan come first.
      val analyzed = qe.analyzed
      // The subqueries of a timestamp that no definition is added to are evaluated as they are,
      // see the class doc.
      if (checkCTEDefs) checkEvaluatedCTEDefs(analyzed, correlatedIds, ts)
      qe
    }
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
   * Fails if the analyzed plan `evaluated` of a scalar subquery of the timestamp `ts`, with the
   * CTE definitions that are added to it, evaluates a CTE definition that cannot be evaluated
   * with it on its own. Only the definitions that the subquery reads count, not those that only
   * an unread CTE of its own WITH clause reads, which are added so that the plan defines every
   * CTE that it references, but are not evaluated. An added definition that references a column
   * of an outer query, which `correlatedIds` has the id of, fails first, then a MATERIALIZED
   * definition, wherever it is defined, see the class doc: an added one, one that is defined
   * inside a definition that the subquery reads, e.g. in a subquery expression of it, and one
   * that the plan of the subquery defines. The definitions are the ones of the analyzed plan, as
   * a definition can be in the plan only when the analysis is finished, e.g. one in the body of
   * a SQL function.
   */
  private def checkEvaluatedCTEDefs(
      evaluated: LogicalPlan,
      correlatedIds: Set[Long],
      ts: Expression): Unit = {
    val cteDefsById =
      evaluated.collectWithSubqueries { case cteDef: CTERelationDef => cteDef.id -> cteDef }.toMap
    val evaluatedIds = cteIdsRead(evaluated, cteDefsById)
    if (evaluatedIds.exists(correlatedIds.contains)) {
      throw QueryCompilationErrors.invalidTimestampExprForTimeTravel(
        "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.COLUMN_REFERENCE", ts)
    }
    // In the order of the CTE ids, so that the same definition fails for the same query.
    evaluatedIds.toSeq.sorted.flatMap(cteDefsById.get)
      .find(_.materialized.contains(true)).foreach { cteDef =>
        val cteName = cteDef.child match {
          case alias: SubqueryAlias => alias.alias
          case _ => cteDef.id.toString
        }
        throw QueryCompilationErrors.materializedCTEInTimeTravelTimestampError(
          cteName, cteDef.child.origin)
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
