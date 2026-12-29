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

package org.apache.spark.sql.catalyst.analysis.resolver

import org.apache.spark.sql.catalyst.analysis.AnalysisContext
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.plans.logical.{AnalysisHelper, LogicalPlan, View}
import org.apache.spark.sql.catalyst.rules.{Rule, RuleExecutor}
import org.apache.spark.sql.catalyst.trees.TreePattern.PLAN_EXPRESSION
import org.apache.spark.sql.catalyst.trees.TreePatternBits

/**
 * Utility wrapper on top of [[RuleExecutor]], used to apply post-resolution rules on single-pass
 * resolution result. [[PlanRewriter]] transforms the plan and the subqueries inside.
 */
class PlanRewriter(
    planRewriteRules: Seq[Rule[LogicalPlan]],
    extendedRewriteRules: Seq[Rule[LogicalPlan]])
    extends ResolverMetricTracker
    {
  private val planRewriter = new RuleExecutor[LogicalPlan] {
    override def batches: Seq[Batch] =
      Seq(
        Batch(
          "Plan Rewriting",
          Once,
          planRewriteRules: _*
        ),
        Batch(
          "Extended Rewriting",
          Once,
          extendedRewriteRules: _*
        )
      )
  }

  /**
   * Rewrites the plan by first recursing into all subqueries and applying post-resolution rules on
   * them and then applying post-resolution rules on the entire plan. The subqueries in the
   * analyzed child of a [[View]] are not rewritten again, see [[hasSubqueriesToRewrite]].
   *
   * The plan of each subquery expression is rewritten with `AnalysisContext.isSubqueryPlan` set,
   * as the fixed-point Analyzer resolves it, so `ApplyCharTypePadding` leaves its string
   * comparisons to the rewrite of the entire plan, which looks up the CTEs that a constant
   * subquery in them reads in the entire plan. The entire plan is rewritten with the flag cleared,
   * as the top-level query and each view body are resolved in an analysis context of their own.
   */
  def rewriteWithSubqueries(plan: LogicalPlan): LogicalPlan = {
    recordProfile("rewriteWithSubqueries") {
      AnalysisHelper.allowInvokingTransformsInAnalyzer {
        doRewriteWithSubqueries(plan)
      }
    }
  }

  private def doRewriteWithSubqueries(plan: LogicalPlan): LogicalPlan = {
    val planWithRewrittenSubqueries =
      plan.transformAllExpressionsWithPruning(hasSubqueriesToRewrite) {
        case subqueryExpression: SubqueryExpression =>
          val rewrittenSubqueryPlan = AnalysisContext.withSubqueryPlan {
            doRewriteWithSubqueries(subqueryExpression.plan)
          }

          subqueryExpression.withNewPlan(rewrittenSubqueryPlan)
      }

    rewrite(planWithRewrittenSubqueries)
  }

  /**
   * Returns whether a plan or expression subtree can hold subqueries to rewrite. A [[View]] whose
   * child is analyzed is skipped with its child: [[Resolver.lookupMetadataAndResolve]] has already
   * rewritten the view body, its subqueries included, with the configs stored in the view, and
   * rewriting them again would run the post-resolution rules on them with the current configs
   * instead. The fixed-point Analyzer mostly leaves them too, as its rules skip analyzed plans,
   * but it rebuilds the view body and pads those subqueries with the current configs when the
   * view reads a relation that the rest of the query also reads, e.g. in an EXISTS over that
   * relation or on the right side of a join with it. Single-pass keeps the stored configs there
   * as well, so dual run reports a plan mismatch in that case.
   */
  private def hasSubqueriesToRewrite(node: TreePatternBits): Boolean = node match {
    case view: View if view.child.analyzed => false
    case _ => node.containsPattern(PLAN_EXPRESSION)
  }

  /**
   * Rewrites the plan __without__ recursing into the subqueries.
   */
  private def rewrite(plan: LogicalPlan): LogicalPlan = planRewriter.execute(plan)
}
