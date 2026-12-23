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

package org.apache.spark.sql.execution

import org.apache.spark.sql.catalyst.expressions.{DelegateExpression, DynamicPruningSubquery, Expression}
import org.apache.spark.sql.catalyst.optimizer.PerPartitionRuntimeFilterSubquery
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{DELEGATE_EXPRESSION, DYNAMIC_PRUNING_SUBQUERY}

/**
 * Strips every [[DelegateExpression]] in the plan's expressions down to its `definition`. Run on
 * the optimized logical plan in [[QueryExecution.createSparkPlan]] -- the single entry point to the
 * planner, used by both the main query and AQE re-planning -- so the planner and every physical
 * consumer of those expressions (join-key extraction, V1 / cached-batch pushdown, columnar rules,
 * codegen) see the real executed expression rather than the informational wrapper. Data source V2
 * pushdown runs earlier, in the logical optimizer, and `V2ExpressionBuilder` translates a delegate
 * as its definition. The wrapper remains in the optimized logical plan for EXPLAIN.
 *
 * The rule does not reach a delegate that logical-phase scan pushdown already handed on as a raw
 * Catalyst filter: the filters a V2 `FileScan` keeps, the partition predicates of V2 connectors, V1
 * data source filter translation, catalog partition listing in `PruneFileSourcePartitions` and in
 * `PruneHiveTablePartitions` for Hive tables, partition listing in `OptimizeMetadataOnlyQuery` for
 * metadata-only queries, through the catalog for a Hive table and the table's file index for a file
 * source table, and streaming V2 source pushdown. The [[DelegateExpression]] doc describes these
 * cases.
 *
 * The build keys of a [[DynamicPruningSubquery]] are not its children, so the traversal does not
 * reach them. They are lowered here explicitly, as the planner builds the subquery broadcast and
 * its broadcast mode from them. The keys and value of a broadcast it may reuse instead never hold a
 * delegate, because `ReusableBroadcastValueProjection` admits only attribute keys and an allowlist
 * of value expressions. The build query and the reused broadcast's plan are lowered when they are
 * planned on their own. The plan of a `PerPartitionRuntimeFilterSubquery` is lowered here as well,
 * because the V2 scan strategy plans the aggregate of that creation side in the same planner pass
 * rather than through `createSparkPlan`.
 */
object LowerDelegateExpression extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan =
    plan.transformAllExpressionsWithPruning(
      _.containsAnyPattern(DELEGATE_EXPRESSION, DYNAMIC_PRUNING_SUBQUERY)) {
      case d: DelegateExpression => lower(d)
      case dpp: DynamicPruningSubquery
          if dpp.buildKeys.exists(_.containsPattern(DELEGATE_EXPRESSION)) =>
        dpp.copy(buildKeys = dpp.buildKeys.map(lowerAll))(dpp.broadcastValueProjection)
      // A delegate in the build keys of a dynamic partition pruning subquery in the placeholder's
      // plan sets no DELEGATE_EXPRESSION bit, as those keys are not children, hence the second
      // pattern.
      case p: PerPartitionRuntimeFilterSubquery
          if p.plan.containsAnyPattern(DELEGATE_EXPRESSION, DYNAMIC_PRUNING_SUBQUERY) =>
        val lowered = apply(p.plan)
        if (lowered eq p.plan) p else p.withNewPlan(lowered)
    }

  private def lowerAll(expression: Expression): Expression =
    expression.transformDownWithPruning(_.containsPattern(DELEGATE_EXPRESSION)) {
      case d: DelegateExpression => lower(d)
    }

  // `definition` can itself be a [[DelegateExpression]] -- a delegate whose lowered form composes
  // another delegate function. `transformDown` does not re-apply the rule to the replacement it
  // just produced, so unwrap the chain here to guarantee no wrapper survives. Delegates nested
  // deeper (as children of `definition`) are handled by the surrounding tree traversal.
  @scala.annotation.tailrec
  private def lower(d: DelegateExpression): Expression = d.definition match {
    case inner: DelegateExpression => lower(inner)
    case other => other
  }
}
