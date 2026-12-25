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

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{METRIC_VIEW_PLACEHOLDER, TEMP_RESOLVED_COLUMN}
import org.apache.spark.sql.execution.datasources.{CreateTable => V1CreateTable}

/**
 * Lowers standalone metric-view reads after query binding, within the Resolution fixed point.
 * Later iterations resolve any expressions produced by lowering.
 */
case class LowerMetricViewMeasures(session: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (plan.containsPattern(METRIC_VIEW_PLACEHOLDER) &&
        LowerMetricViewMeasures.isBound(plan)) {
      ResolveMetricView(session).lowerReads(plan)
    } else {
      plan
    }
  }
}

object LowerMetricViewMeasures {
  // A resolved HAVING or ORDER BY can still have inputs waiting to enter its Aggregate.
  private[analysis] def isBound(plan: LogicalPlan): Boolean = postHocQuery(plan) match {
    case Some(query) => plan.expressions.forall(_.resolved) && isBound(query)
    case None => plan match {
      case union: Union if union.children.exists(postHocQuery(_).isDefined) =>
        union.children.forall(isBound)
      case _ =>
        plan.resolved && !plan.containsPattern(TEMP_RESOLVED_COLUMN) &&
          !plan.subqueriesAll.exists(_.containsPattern(TEMP_RESOLVED_COLUMN))
    }
  }

  // These statement roots resolve in Post-Hoc Resolution, after this rule's batch.
  private def postHocQuery(plan: LogicalPlan): Option[LogicalPlan] = plan match {
    case insert: InsertIntoStatement => Some(insert.query)
    case insert: InsertIntoDir => Some(insert.child)
    case create: V1CreateTable => create.query
    case _ => None
  }
}
