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

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.internal.SQLConf

/** Preserve empty grouping sets before empty-relation propagation removes the Expand. */
object PreserveGrandTotals extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.getConf(SQLConf.LOWER_EMPTY_GROUPING_SET_TO_GLOBAL_AGGREGATE)) return plan
    plan.transformUp {
      case a @ Aggregate(keys, _, e: Expand, _) if !a.isStreaming && keys.nonEmpty &&
          keys == e.output.takeRight(keys.size) &&
          keys.exists {
            case attr: Attribute => attr.name == VirtualColumn.groupingIdName
            case _ => false
          } =>
        // Empty sets have only literal null keys, a bit mask and possibly a duplicate index.
        val (totals, details) = e.projections.partition(_.takeRight(keys.size).forall {
          case _: Literal => true
          case _ => false
        })
        if (totals.isEmpty) a else {
          val groups = totals.map(_.takeRight(keys.size))
          val distinct = a.aggregateExpressions.exists(_.exists {
            case ae: AggregateExpression => ae.isDistinct
            case _ => false
          })
          // DISTINCT changes the partial buffer layout, so use separate global aggregates.
          if (distinct) split(a, e, details, groups)
          else a.copy(child = MandatoryGroups(groups, e))
        }
    }
  }

  private def split(
      a: Aggregate,
      e: Expand,
      details: Seq[Seq[Expression]],
      groups: Seq[Seq[Expression]]): LogicalPlan = {
    val regular = if (details.isEmpty) Nil else Seq(a.copy(child = e.copy(projections = details)))
    val totals = groups.zipWithIndex.map { case (values, index) =>
      val constants = AttributeMap(e.output.takeRight(values.size).zip(values))
      val results = a.aggregateExpressions.map { result =>
        val body = result match {
          case alias: Alias => alias.child
          case other => other
        }
        val rewritten = body.transformDown {
          case attr: Attribute if constants.contains(attr) => constants(attr)
        }
        val id = if (regular.isEmpty && index == 0) result.exprId else NamedExpression.newExprId
        Alias(rewritten, result.name)(exprId = id)
      }
      Aggregate(Nil, results, e.child)
    }
    val branches = regular ++ totals
    if (branches.size == 1) branches.head else Union(branches)
  }
}
/** A boundary that keeps mandatory keys alive even when the child becomes empty. */
case class MandatoryGroups(groups: Seq[Seq[Expression]], child: LogicalPlan) extends UnaryNode {
  override def output: Seq[Attribute] = child.output
  override protected def withNewChildInternal(newChild: LogicalPlan): MandatoryGroups =
    copy(child = newChild)
}
