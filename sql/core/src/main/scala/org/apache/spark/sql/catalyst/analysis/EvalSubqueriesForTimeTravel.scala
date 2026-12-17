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

import org.apache.spark.sql.catalyst.expressions.{Alias, Expression, ExprId, Literal, ScalarSubquery, SubqueryExpression}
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
 * As the timestamp is evaluated once, a CTE that the evaluated subquery reads, directly or
 * through another CTE that it reads, cannot reference a column of an outer query, and a
 * MATERIALIZED one cannot also be read by the rest of the query, as it would be evaluated once
 * for the subquery and once more for the other reads. The latter also holds for a MATERIALIZED
 * CTE that is defined inside a CTE that the subquery reads, e.g. in a subquery expression of it.
 * The rest of the query cannot hold a relation that may still turn out to read the MATERIALIZED
 * CTE either: a relation that is named by an IDENTIFIER clause with a non-literal name is looked
 * up among the CTEs only when the name is evaluated, which can be after the timestamp is.
 * A CTE that is added only because an unread CTE references it, such as an unread CTE of the
 * subquery's own WITH clause, is not evaluated, so none of these restrictions applies to it.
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
              evalScalarSubquery(s, defs, ts, plan, cteDefsById)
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
   * never evaluated.
   */
  private def evalScalarSubquery(
      s: ScalarSubquery,
      defs: Seq[CTERelationDef],
      ts: Expression,
      plan: LogicalPlan,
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
    checkAddedCTEDefs(defs, s, ts, plan, cteDefsById)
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
   * definition that `plan` also reads from outside `subquery`, then a MATERIALIZED definition
   * that `plan` may still read through a relation whose CTE lookup is deferred. The MATERIALIZED
   * definitions include the ones that are defined inside a definition that the subquery reads,
   * e.g. in a subquery expression of it: they are not in `defs`, but are evaluated with it.
   * `cteDefsById` has the CTE definitions of `plan` by id.
   *
   * A relation whose CTE lookup is deferred is not a read yet, and it may name a table instead
   * of a CTE. That is known only when its name is evaluated, and the definition would be
   * evaluated once for the subquery and once more for the relation if it reads the CTE, so the
   * check fails for every such relation that can name the definition, or a CTE that reads it.
   * The time travel cannot be left for a later run of this rule instead: a subquery expression
   * of an operator above the time travel, e.g. in its SELECT list, is resolved only after the
   * time travel, which is resolved after its timestamp is evaluated. A relation elsewhere is
   * usually resolved before the timestamp can be evaluated, and fails the check too if it is
   * not, as this rule cannot tell which relations wait for the time travel.
   */
  private def checkAddedCTEDefs(
      defs: Seq[CTERelationDef],
      subquery: ScalarSubquery,
      ts: Expression,
      plan: LogicalPlan,
      cteDefsById: => Map[Long, CTERelationDef]): Unit = {
    val evaluatedIds =
      if (defs.isEmpty) Set.empty[Long] else cteIdsRead(Seq(subquery.plan), None, cteDefsById)
    val evaluatedDefs = defs.filter(d => evaluatedIds.contains(d.id))
    // A definition references a column of an outer query if it does so at its own operator level,
    // which is what `MaterializedCTECheck` checks for a MATERIALIZED definition.
    if (evaluatedDefs.exists(MaterializedCTECheck.findOuterReference(_).isDefined)) {
      throw QueryCompilationErrors.invalidTimestampExprForTimeTravel(
        "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.COLUMN_REFERENCE", ts)
    }
    // In the order of the CTE ids, so that the same definition fails for the same query.
    val materializedDefs = evaluatedIds.toSeq.sorted.flatMap(cteDefsById.get)
      .filter(_.materialized.contains(true))
    if (materializedDefs.nonEmpty) {
      def cteName(cteDef: CTERelationDef): String = cteDef.child match {
        case alias: SubqueryAlias => alias.alias
        case _ => cteDef.id.toString
      }
      val skipped = Some(subquery.exprId)
      val readIds = cteIdsRead(Seq(plan), skipped, cteDefsById)
      materializedDefs.find(d => readIds.contains(d.id)).foreach { cteDef =>
        throw QueryCompilationErrors.materializedCTEInTimeTravelTimestampError(
          cteName(cteDef), cteDef.child.origin)
      }
      deferredCTELookups(plan).foreach { case (relation, visibleIds) =>
        // The relation reads the CTE that it names, and the CTEs that this one reads.
        val visibleDefs = visibleIds.toSeq.flatMap(cteDefsById.get).map(_.child)
        val mayReadIds = visibleIds ++ cteIdsRead(visibleDefs, skipped, cteDefsById)
        materializedDefs.find(d => mayReadIds.contains(d.id)).foreach { cteDef =>
          throw QueryCompilationErrors.materializedCTEInTimeTravelTimestampWithIdentifierError(
            cteName(cteDef), relation.origin)
        }
      }
    }
  }

  /**
   * Returns the ids of the CTEs that `plans` read, outside the subquery expression with the id
   * `skipped` if given: directly, or in the definitions of the CTEs that they read, as
   * `InlineCTE` counts the references of a CTE. `cteDefsById` has the definitions to follow by
   * id.
   */
  private def cteIdsRead(
      plans: Seq[LogicalPlan],
      skipped: Option[ExprId],
      cteDefsById: Map[Long, CTERelationDef]): Set[Long] = {
    val readIds = mutable.HashSet.empty[Long]
    val pending = mutable.Queue.empty[Long]
    def visit(p: LogicalPlan): Unit = p match {
      // A reference in a definition counts only if the CTE is read, see below.
      case _: CTERelationDef =>
      case ref: CTERelationRef => if (readIds.add(ref.cteId)) pending += ref.cteId
      case _ =>
        p.children.foreach(visit)
        p.expressions.foreach(_.foreach {
          case s: SubqueryExpression if !skipped.contains(s.exprId) => visit(s.plan)
          case _ =>
        })
    }
    plans.foreach(visit)
    while (pending.nonEmpty) {
      cteDefsById.get(pending.dequeue()).foreach(cteDef => visit(cteDef.child))
    }
    readIds.toSet
  }

  /**
   * Returns the relations of `plan` whose CTE lookup is deferred, each with the ids of the CTEs
   * that it can name. `CTESubstitution` looks up every relation among the CTEs, except one that
   * is named by an IDENTIFIER clause with a non-literal name, a `PlanWithUnresolvedIdentifier`:
   * it leaves that lookup to the plan builder of the clause, which `ResolveIdentifierClause`
   * runs once the name can be evaluated. Such a relation can name the CTEs of the WITH clauses
   * around it, whose definitions are in the `WithCTE` nodes above it, also through the plan of a
   * subquery expression. The clause counts even if it names something else than a relation to
   * read, such as a table function, as its plan builder cannot be inspected.
   */
  private def deferredCTELookups(
      plan: LogicalPlan): Seq[(PlanWithUnresolvedIdentifier, Set[Long])] = {
    val lookups = mutable.ArrayBuffer.empty[(PlanWithUnresolvedIdentifier, Set[Long])]
    def visit(p: LogicalPlan, idsAbove: Set[Long]): Unit = {
      val ids = p match {
        case withCTE: WithCTE => idsAbove ++ withCTE.cteDefs.map(_.id)
        case _ => idsAbove
      }
      p match {
        case relation: PlanWithUnresolvedIdentifier if ids.nonEmpty => lookups += relation -> ids
        case _ =>
      }
      p.children.foreach(visit(_, ids))
      p.expressions.foreach(_.foreach {
        case s: SubqueryExpression => visit(s.plan, ids)
        case _ =>
      })
    }
    visit(plan, Set.empty)
    lookups.toSeq
  }
}
