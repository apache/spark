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

import org.apache.spark.sql.catalyst.expressions.SortOrder
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, RepartitionByExpression, Sort}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.SORT

/**
 * Remove redundant local [[Sort]] from the logical plan if its child is already sorted, and also
 * rewrite global [[Sort]] under local [[Sort]] into [[RepartitionByExpression]].
 *
 * The rule first rewrites, bottom up, every global sort that is directly under a local sort whose
 * ordering it does not satisfy, and only then removes, top down, the local sorts whose child is
 * already sorted. A global sort can keep the partitions of a child that is range partitioned by
 * longer keys, which satisfy its ordering, so the rows that are equal by its keys can be in
 * several partitions, and its range keys are not exact, see `Offset.layout`. Those of the range
 * repartition that replaces it are exact. The rewrite comes first so that the removal reads them:
 * an `Offset` over such a local sort reports the ordering of the local sort, which extends the
 * keys, only once the global sort below it is a range repartition, and a sort above that offset is
 * then removed in the same run. Of the logical operators, only an offset looks through a local
 * sort at the plan below it, so rewriting first changes no other removal.
 */
object RemoveRedundantSorts extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    recursiveRemoveSort(rewriteGlobalSortsUnderLocalSorts(plan))
  }

  // A global sort whose ordering does not satisfy the local sort directly above it is kept by the
  // removal below, along with that local sort. The local sort sorts the rows again, so the ordering
  // of the global sort is unnecessary, and only its output partitioning is preserved, using
  // `RepartitionByExpression`. A global sort that satisfies the local sort above it stays, as the
  // removal removes that local sort instead.
  private def rewriteGlobalSortsUnderLocalSorts(plan: LogicalPlan): LogicalPlan =
    plan.transformUpWithPruning(_.containsPattern(SORT)) {
      case s @ Sort(localOrder, false, Sort(globalOrder, true, globalChild, _), _)
          if !SortOrder.orderingSatisfies(globalOrder, localOrder) =>
        // We should use `None` as the optNumPartitions so AQE can coalesce shuffle partitions.
        // This behavior is same with original global sort.
        s.withNewChildren(Seq(RepartitionByExpression(globalOrder, globalChild, None)))
    }

  private def recursiveRemoveSort(plan: LogicalPlan): LogicalPlan = {
    if (!plan.containsPattern(SORT)) {
      return plan
    }
    plan match {
      case s @ Sort(orders, false, child, _) =>
        if (SortOrder.orderingSatisfies(child.outputOrdering, orders)) {
          recursiveRemoveSort(child)
        } else {
          s.withNewChildren(Seq(recursiveRemoveSort(child)))
        }

      case _ =>
        plan.withNewChildren(plan.children.map(recursiveRemoveSort))
    }
  }
}
