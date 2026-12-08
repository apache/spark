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

import org.apache.spark.sql.catalyst.plans.LeftSemiOrAnti
import org.apache.spark.sql.catalyst.plans.logical.{Join, LogicalPlan, Subquery}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.LEFT_SEMI_OR_ANTI_JOIN

/**
 * Partially deduplicate the right side of a left semi/anti join: its join output never
 * multiplies a right-side match (a left row is emitted or dropped based on the mere existence of
 * a match), so when the right side has few distinct values relative to its row count, grouping it
 * down to those distinct values with a map-side [[PartialAggregate]] before the join shrinks the
 * join's build side for free.
 */
object DeduplicateRightSideOfLeftSemiAntiJoin extends Rule[LogicalPlan]
  with PartialAggregationHelper {

  def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.partialAggregationOptimizationEnabled || plan.isInstanceOf[Subquery]) {
      // See the matching check in `PushPartialAggregationThroughJoin.apply`: defer to the
      // explicit subquery traversal below instead of running during `OptimizeSubqueries`'s early,
      // per-subquery pass.
      return plan
    }

    val allPlans = plan +: nonDppSubqueryPlans(plan)
    // See the matching comment in `PushPartialAggregationThroughJoin.apply`: a repeated `right`
    // is already blocked directly by `repeatedJoinChildren` without needing descendant closure,
    // since this rule only ever wraps `right` itself, never reaches into its descendants.
    val blockedSides = repeatedJoinChildren(allPlans) ++
      blockedDescendants(allPlans, dppProtectedBroadcastSides(allPlans))

    transformUpSkippingDppBuildPlans(plan, _.containsPattern(LEFT_SEMI_OR_ANTI_JOIN), ruleId) {
      case j @ Join(_, right, LeftSemiOrAnti(_), condition, _)
          if !j.isStreaming && condition.forall(_.deterministic) &&
            !canPlanAsBroadcastHashJoin(j, conf) &&
            !blockedSides.contains(right.canonicalized) =>
        tryPartialDeduplicate(right).map { r =>
          j.copy(right = r)
        }.getOrElse(j)
    }
  }
}
