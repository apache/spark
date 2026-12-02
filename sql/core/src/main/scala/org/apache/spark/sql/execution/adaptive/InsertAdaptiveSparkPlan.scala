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

package org.apache.spark.sql.execution.adaptive

import scala.collection.mutable

import org.apache.spark.internal.LogKeys.{CONFIG, QUERY_PLAN, SUB_QUERY}
import org.apache.spark.sql.catalyst.expressions
import org.apache.spark.sql.catalyst.expressions.{DynamicPruningSubquery, ListQuery, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.plans.physical.UnspecifiedDistribution
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern._
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.command.{DataWritingCommandExec, ExecutedCommandExec}
import org.apache.spark.sql.execution.datasources.V1WriteCommand
import org.apache.spark.sql.execution.datasources.v2.V2CommandExec
import org.apache.spark.sql.execution.exchange.{CTEReuseExchange, Exchange}
import org.apache.spark.sql.execution.streaming.operators.stateful.StatefulOperator
import org.apache.spark.sql.internal.SQLConf

/**
 * This rule wraps the query plan with an [[AdaptiveSparkPlanExec]], which executes the query plan
 * and re-optimize the plan during execution based on runtime data statistics.
 *
 * Note that this rule is stateful and thus should not be reused across query executions.
 */
case class InsertAdaptiveSparkPlan(
    adaptiveExecutionContext: AdaptiveExecutionContext) extends Rule[SparkPlan] {

  override def conf: SQLConf = adaptiveExecutionContext.session.sessionState.conf

  private val compiledSubqueries = mutable.HashMap.empty[Long, SparkPlan]

  override def apply(plan: SparkPlan): SparkPlan = applyInternal(plan, false)

  // `PlanCTEReuse` (same package) calls this to wrap a CTEReuseExchange subplan in an inner AQE.
  private[adaptive] def applyInternal(
      plan: SparkPlan, isSubquery: Boolean): SparkPlan = plan match {
    case _ if !conf.adaptiveExecutionEnabled => plan
    case _: ExecutedCommandExec => plan
    case _: CommandResultExec => plan
    case c: V2CommandExec => c.withNewChildren(c.children.map(apply))
    case c: DataWritingCommandExec
        if !c.cmd.isInstanceOf[V1WriteCommand] || !conf.plannedWriteEnabled =>
      c.copy(child = apply(c.child))
    // SPARK-53941: if AQE for stateless streaming is disabled specifically, we disable it here.
    case _ if !conf.adaptiveExecutionEnabledInStatelessStreaming &&
      plan.logicalLink.exists(_.isStreaming) => plan
    // SPARK-53941: Do not apply AQE for stateful streaming workloads. From recent change of shuffle
    // origin for shuffle being added from stateful operator, we anticipate stateful operator to
    // work with AQE. But we want to make the adoption of AQE be gradual, to have a risk under
    // control. Note that we will disable the value of AQE config explicitly in streaming engine,
    // but also introduce this pattern here for defensive programming.
    case _ if plan.exists {
      case _: StatefulOperator => true
      case _ => false
    } => plan
    case _ if shouldApplyAQE(plan, isSubquery) =>
      if (supportAdaptive(plan)) {
        try {
          // Fall back to non-AQE mode if AQE is not supported in any of the sub-queries.
          val (newPlan, preprocessingRules) = preprocess(plan)
          logDebug(s"Adaptive execution enabled for plan: $plan")
          AdaptiveSparkPlanExec(newPlan, adaptiveExecutionContext, preprocessingRules, isSubquery)
        } catch {
          case SubqueryAdaptiveNotSupportedException(subquery) =>
            logWarning(log"${MDC(CONFIG, SQLConf.ADAPTIVE_EXECUTION_ENABLED.key)} is enabled " +
              log"but is not supported for sub-query: ${MDC(SUB_QUERY, subquery)}.")
            plan
          case CTEAdaptiveNotSupportedException(cteSubplan) =>
            // `PlanCTEReuse` could not wrap a `CTEReuseExchange`'s subplan in an inner AQE. Back
            // the whole query off AQE; the non-AQE path (`UnwrapCTEReuseExchange`) handles the
            // CTE reuse.
            logWarning(log"${MDC(CONFIG, SQLConf.ADAPTIVE_EXECUTION_ENABLED.key)} is enabled " +
              log"but a CTE reuse subplan could not be planned adaptively; " +
              log"falling back to non-AQE. CTE reuse subplan: ${MDC(QUERY_PLAN, cteSubplan)}.")
            plan
        }
      } else {
        logDebug(s"${SQLConf.ADAPTIVE_EXECUTION_ENABLED.key} is enabled " +
          s"but is not supported for query: $plan.")
        plan
      }

    case _ => plan
  }

  /**
   * Runs the AQE pre-processing rules on `plan`: plans its sub-queries adaptively, then builds and
   * registers the shared inner AQE of each CTE reference in it (see [[PlanCTEReuse]]). Returns the
   * pre-processed plan and the rules, which the [[AdaptiveSparkPlanExec]] that runs the plan
   * applies again when it re-plans. Throws [[SubqueryAdaptiveNotSupportedException]] when a
   * sub-query cannot be planned adaptively, and [[CTEAdaptiveNotSupportedException]] when a CTE
   * reference's subplan cannot.
   *
   * `PlanCTEReuse` (same package) also calls this alone for a reference whose shared inner AQE is
   * already registered, since that reference needs only its own pre-processed subplan.
   */
  private[adaptive] def preprocess(plan: SparkPlan): (SparkPlan, Seq[Rule[SparkPlan]]) = {
    // Plan sub-queries recursively and pass in the shared stage cache for exchange reuse.
    val subqueryMap = buildSubqueryMap(plan)
    val preprocessingRules = Seq(
      PlanAdaptiveSubqueries(subqueryMap),
      PlanCTEReuse(adaptiveExecutionContext))
    val newPlan = AdaptiveSparkPlanExec.applyPhysicalRules(
      plan,
      preprocessingRules,
      "AQE Preprocessing")
    (newPlan, preprocessingRules)
  }

  // AQE is only useful when the query has exchanges, sub-queries or table caches. This method
  // returns true if one of the following conditions is satisfied:
  //   - The config ADAPTIVE_EXECUTION_FORCE_APPLY is true.
  //   - The input query is from a sub-query. When this happens, it means we've already decided to
  //     apply AQE for the main query and we must continue to do it.
  //   - The query contains exchanges.
  //   - The query may need to add exchanges. It's an overkill to run `EnsureRequirements` here, so
  //     we just check `SparkPlan.requiredChildDistribution` and see if it's possible that the
  //     the query needs to add exchanges later.
  //   - The query contains `InMemoryTableScanExec` that is AQE-ed.
  //   - The query contains sub-query.
  private def shouldApplyAQE(plan: SparkPlan, isSubquery: Boolean): Boolean = {
    conf.getConf(SQLConf.ADAPTIVE_EXECUTION_FORCE_APPLY) || isSubquery || {
      plan.exists {
        case _: Exchange => true
        // A forced CTE's only shuffles are held inside CTEReuseExchange leaves (the shuffle is in
        // metadata, not children), so a plan whose exchanges are all inside CTEs would otherwise
        // look exchange-free and skip AQE -- dropping to the best-effort non-AQE reuse path.
        case _: CTEReuseExchange => true
        case p if p.requiredChildDistribution.exists(_ != UnspecifiedDistribution) => true
        // AQE framework has a different way to update the query plan in the UI: it updates the plan
        // at the end of execution, while non-AQE updates the plan before execution. If the cached
        // plan is already AQEed, the current plan must be AQEed as well so that the UI can get plan
        // update correctly.
        case i: InMemoryTableScanExec
            if i.relation.cachedPlan.isInstanceOf[AdaptiveSparkPlanExec] => true
        case p => p.expressions.exists(_.exists(_.isInstanceOf[SubqueryExpression]))
      }
    }
  }

  private def supportAdaptive(plan: SparkPlan): Boolean = {
    sanityCheck(plan) && plan.children.forall(supportAdaptive)
  }

  private def sanityCheck(plan: SparkPlan): Boolean =
    plan.logicalLink.isDefined

  /**
   * Returns an expression-id-to-execution-plan map for all the sub-queries.
   * For each sub-query, generate the adaptive execution plan for each sub-query by applying this
   * rule.
   * The returned subquery map holds executed plan, then the [[PlanAdaptiveSubqueries]] can take
   * them and create a new subquery.
   */
  private def buildSubqueryMap(plan: SparkPlan): Map[Long, SparkPlan] = {
    val subqueryMap = mutable.HashMap.empty[Long, SparkPlan]
    if (!plan.containsAnyPattern(PlanAdaptiveSubqueries.patterns: _*)) {
      return subqueryMap.toMap
    }
    plan.foreach(_.expressions.filter(_.containsPattern(PLAN_EXPRESSION)).foreach(_.foreach {
      case e @ (_: expressions.ScalarSubquery | _: ListQuery | _: DynamicPruningSubquery) =>
        val subquery = e.asInstanceOf[SubqueryExpression]
        if (!subqueryMap.contains(subquery.exprId.id)) {
          val executedPlan = compiledSubqueries.getOrElseUpdate(subquery.exprId.id, {
            val plan = compileSubquery(subquery.plan)
            verifyAdaptivePlan(plan, subquery.plan)
            plan
          })
          subqueryMap.put(subquery.exprId.id, executedPlan)
        }
      case _ =>
    }))

    subqueryMap.toMap
  }

  def compileSubquery(plan: LogicalPlan): SparkPlan = {
    // Apply the same instance of this rule to sub-queries so that sub-queries all share the
    // same `stageCache` for Exchange reuse.
    this.applyInternal(
      QueryExecution.createSparkPlan(
        adaptiveExecutionContext.session.sessionState.planner, plan.clone()), true)
  }

  private def verifyAdaptivePlan(plan: SparkPlan, logicalPlan: LogicalPlan): Unit = {
    if (!plan.isInstanceOf[AdaptiveSparkPlanExec]) {
      throw SubqueryAdaptiveNotSupportedException(logicalPlan)
    }
  }
}

private case class SubqueryAdaptiveNotSupportedException(plan: LogicalPlan) extends Exception {}

/**
 * Thrown by `PlanCTEReuse` when a `CTEReuseExchange`'s subplan cannot be wrapped in an inner AQE.
 * Caught in `applyInternal` to back the whole query off AQE, so the non-AQE CTE-reuse path handles
 * it instead of failing at execution time.
 */
private case class CTEAdaptiveNotSupportedException(cteSubplan: LogicalPlan) extends Exception {}
