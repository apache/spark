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

package org.apache.spark.sql.execution.datasources.v2

import scala.collection.mutable

import org.apache.spark.sql.catalyst.analysis.ExternalLookupJoinEligibility
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.catalyst.plans.logical.{AlterViewAs, AppendData, Command, CreateView, CTERelationDef, CTERelationRef, InsertOnlyMerge, Join, LogicalPlan, OverwriteByExpression, OverwritePartitionsDynamic, WithCTE}
import org.apache.spark.sql.catalyst.streaming.StreamingRelationV2
import org.apache.spark.sql.catalyst.trees.TreePattern.{COMMAND, CTE, EXTERNAL_LOOKUP_HINT,
  LOOKUP_ONLY_RELATION, PLAN_EXPRESSION}
import org.apache.spark.sql.connector.catalog.Table
import org.apache.spark.sql.connector.catalog.TableCapability._
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.command.{AlterViewAsCommand, CreateViewCommand}
import org.apache.spark.sql.execution.streaming.runtime.StreamingRelation
import org.apache.spark.sql.types.BooleanType

/**
 * Checks the capabilities of Data Source V2 tables, and fail problematic queries earlier.
 */
object TableCapabilityCheck extends (LogicalPlan => Unit) {
  import DataSourceV2Implicits._

  private def supportsBatchWrite(table: Table): Boolean = {
    table.supportsAny(BATCH_WRITE, V1_BATCH_WRITE)
  }

  override def apply(plan: LogicalPlan): Unit = {
    plan foreach {
      // A table that supports external lookup may be read by a lookup join formed later, e.g.
      // when a DataFrame over it is joined. In a plan that is not a command,
      // PrepareExternalLookupJoin rejects it when it remains a plain scan after lookup joins are
      // prepared. A command is checked here, below. With external lookup joins disabled, no
      // lookup join reads it, so it fails here.
      case r: DataSourceV2Relation if !r.table.supports(BATCH_READ) &&
          !(r.table.supports(EXTERNAL_LOOKUP) && ExternalLookupRelations.lookupJoinsEnabled) =>
        throw QueryCompilationErrors.unsupportedBatchReadError(r.table)

      // The placeholder of a lookup-only table in a DataFrame read while external lookup joins
      // were enabled. With them disabled, no lookup join reads it either.
      case r: ExternalLookupRelation if !ExternalLookupRelations.lookupJoinsEnabled =>
        throw QueryCompilationErrors.unsupportedBatchReadError(r.table)

      case r: StreamingRelationV2 if !r.table.supportsAny(MICRO_BATCH_READ, CONTINUOUS_READ) =>
        throw QueryCompilationErrors.unsupportedStreamingScanError(r.table)

      // TODO: check STREAMING_WRITE capability. It's not doable now because we don't have a
      //       a logical plan for streaming write.
      case AppendData(r: DataSourceV2Relation, _, _, _, _, _, _, _)
          if !supportsBatchWrite(r.table) =>
        throw QueryCompilationErrors.unsupportedAppendInBatchModeError(r.name)

      case InsertOnlyMerge(r: DataSourceV2Relation, _, _, _, _) if !supportsBatchWrite(r.table) =>
        throw QueryCompilationErrors.unsupportedAppendInBatchModeError(r.name)

      case OverwritePartitionsDynamic(r: DataSourceV2Relation, _, _, _, _, _, _)
        if !r.table.supports(BATCH_WRITE) || !r.table.supports(OVERWRITE_DYNAMIC) =>
        throw QueryCompilationErrors.unsupportedDynamicOverwriteInBatchModeError(r.table)

      case OverwriteByExpression(r: DataSourceV2Relation, expr, _, _, _, _, _, _, _) =>
        expr match {
          case Literal(true, BooleanType) =>
            if (!supportsBatchWrite(r.table) ||
                !r.table.supportsAny(TRUNCATE, OVERWRITE_BY_FILTER)) {
              throw QueryCompilationErrors.unsupportedTruncateInBatchModeError(r.table)
            }
          case _ =>
            if (!supportsBatchWrite(r.table) || !r.table.supports(OVERWRITE_BY_FILTER)) {
              throw QueryCompilationErrors.unsupportedOverwriteByFilterInBatchModeError(
               r.name)
            }
        }

      case _ => // OK
    }

    // A command may drop, truncate or replace its target before it optimizes its query, where
    // PrepareExternalLookupJoin would reject a lookup-only table that no lookup join reads. So a
    // command whose query reads one outside a lookup join fails here, during analysis. A view
    // definition stores its query without reading it, for a lookup join that reads the view.
    // Other plans, such as a query, hold no command, so they need no walk.
    if (plan.containsPattern(COMMAND)) {
      // The CTE definitions of the whole plan, as a WITH clause can sit above the command.
      lazy val cteDefs = ExternalLookupJoinEligibility.cteDefinitions(plan)
      plan.foreach {
        case _: CreateViewCommand | _: AlterViewAsCommand | _: CreateView | _: AlterViewAs =>
        case command: Command => rejectLookupOnlyReads(command, cteDefs)
        case _ =>
      }
    }

    // The streaming sources in a query should all support micro-batch scan, or all support
    // continuous scan.
    val streamingSources = plan.collect {
      case r: StreamingRelationV2 => r.table
    }
    val v1StreamingRelations = plan.collect {
      case r: StreamingRelation => r
    }

    if (streamingSources.length + v1StreamingRelations.length > 1) {
      val allSupportsMicroBatch = streamingSources.forall(_.supports(MICRO_BATCH_READ))
      // v1 streaming data source only supports micro-batch.
      val allSupportsContinuous = streamingSources.forall(_.supports(CONTINUOUS_READ)) &&
        v1StreamingRelations.isEmpty
      if (!allSupportsMicroBatch && !allSupportsContinuous) {
        val microBatchSources =
          streamingSources.filter(_.supports(MICRO_BATCH_READ)).map(_.name()) ++
            v1StreamingRelations.map(_.sourceName)
        val continuousSources = streamingSources.filter(_.supports(CONTINUOUS_READ)).map(_.name())
        throw QueryCompilationErrors.streamingSourcesDoNotSupportCommonExecutionModeError(
          microBatchSources, continuousSources)
      }
    }
  }

  /**
   * Fails on a lookup-only table that `plan` reads outside a lookup join, including in the plans
   * that a node holds outside its children, as a V1 write command holds its query, and in
   * subqueries. A join over a lookup-only table is classified as for a lookup join, so a join that
   * cannot run fails with its named reason, and the lookup side of one that can is not a scan. The
   * walk enters only the plans that read a lookup-only table or have the `EXTERNAL_LOOKUP` hint,
   * or hold a subquery that can, because each error that it raises needs one of them. It also
   * enters a reference to a WITH clause, whose definition it walks once per command.
   *
   * A join is classified with the CTE definitions of the plans that hold it, as
   * CheckExternalLookupJoin classifies it in a query, so that a lookup side that reads a WITH
   * clause gets the reason that the same join gets in a query. `cteDefs` holds the definitions of
   * the whole plan that holds the command, and of each inner plan and subquery that the walk
   * enters.
   */
  private def rejectLookupOnlyReads(plan: LogicalPlan, cteDefs: Map[Long, CTERelationDef]): Unit =
    rejectLookupOnlyReads(plan, cteDefs, mutable.Set.empty[Long])

  /**
   * `walkedCTEs` holds the CTE definitions that the walk has entered. The check of a definition
   * does not depend on where it is referenced, so each is walked once, however often it is
   * referenced.
   */
  private def rejectLookupOnlyReads(
      plan: LogicalPlan,
      cteDefs: Map[Long, CTERelationDef],
      walkedCTEs: mutable.Set[Long]): Unit = {
    def walk(child: LogicalPlan): Unit = rejectLookupOnlyReads(child, cteDefs, walkedCTEs)
    def enter(inner: LogicalPlan): Unit = rejectLookupOnlyReads(
      inner, cteDefs ++ ExternalLookupJoinEligibility.cteDefinitions(inner), walkedCTEs)
    // A WITH clause's definition is read where the plan references it, and not where it is
    // defined, also when InlineCTE keeps it. So a join that reads a lookup-only definition is
    // classified before its table is reached, and gets the reason that the same join gets in a
    // query, and the lookup side of a lookup join is not read at all. `walkedCTEs` ends a recursive
    // reference: a definition is walked once.
    plan match {
      case withCTE: WithCTE =>
        walk(withCTE.plan)
        // A definition that the walk did not reach is not read as a scan: it is unreferenced, and
        // InlineCTE drops it, or only the lookup side of a lookup join reads it. Lookup join
        // formation runs before InlineCTE and fails on an ineligible join in either, as the
        // analysis check of a query does. So their joins are checked here, before the command runs.
        // A SQL or DataFrame command already fails on such a join before it writes: a DataFrame is
        // checked when it is analyzed, and a V1 command analyzes its query when it runs. This check
        // fails it earlier, during the analysis of the command, also for a command whose query is
        // never checked.
        withCTE.cteDefs.filterNot(cteDef => walkedCTEs.contains(cteDef.id)).foreach { cteDef =>
          rejectIneligibleJoins(cteDef.child, cteDefs)
        }
        return
      case ref: CTERelationRef if cteDefs.contains(ref.cteId) =>
        if (walkedCTEs.add(ref.cteId)) walk(cteDefs(ref.cteId).child)
        return
      case _ =>
    }
    // A CTE reference reads its definition. CTE marks a reference, as well as a definition.
    if (plan.containsAnyPattern(LOOKUP_ONLY_RELATION, EXTERNAL_LOOKUP_HINT, PLAN_EXPRESSION) ||
        cteDefs.nonEmpty && plan.containsPattern(CTE)) {
      plan match {
        case join: Join =>
          ExternalLookupJoinEligibility.classify(join, cteDefs)._2 match {
            case ExternalLookupJoinEligibility.Ineligible(error) => throw error
            // The command is checked before its query is optimized, so a key that predicate
            // pushdown could move into the join from a filter above does not count here.
            case ExternalLookupJoinEligibility.MissingCondition =>
              throw QueryCompilationErrors.unsupportedExternalLookupJoinError(
                "MISSING_JOIN_CONDITION")
            case ExternalLookupJoinEligibility.NotLookupJoin => join.children.foreach(walk)
            case ExternalLookupJoinEligibility.Eligible => walk(join.left)
          }
        case node =>
          ExternalLookupRelations.lookupOnlyTable(node).foreach { table =>
            throw QueryCompilationErrors.unsupportedBatchReadError(table)
          }
          node.children.foreach(walk)
      }
    }
    // A node's inner children are its subqueries unless it holds other plans, such as a V1 write
    // command's query, so each plan is walked once: the inner children, then the subqueries that
    // are not among them. Walking both would double the work at each level of nested subqueries.
    val innerPlans = plan.innerChildren.collect { case inner: LogicalPlan => inner }
    innerPlans.foreach(enter)
    if (plan.containsPattern(PLAN_EXPRESSION)) {
      plan.subqueries.filterNot(subquery => innerPlans.exists(_ eq subquery)).foreach(enter)
    }
  }

  /** Fails on a join in `plan` that must run as an external lookup join but cannot. */
  private def rejectIneligibleJoins(
      plan: LogicalPlan,
      cteDefs: Map[Long, CTERelationDef]): Unit = {
    if (plan.containsAnyPattern(LOOKUP_ONLY_RELATION, EXTERNAL_LOOKUP_HINT) ||
        cteDefs.nonEmpty && plan.containsPattern(CTE)) {
      plan.foreachUp {
        case join: Join if join.resolved =>
          ExternalLookupJoinEligibility.classify(join, cteDefs)._2 match {
            case ExternalLookupJoinEligibility.Ineligible(error) => throw error
            case _ =>
          }
        case _ =>
      }
    }
  }
}
