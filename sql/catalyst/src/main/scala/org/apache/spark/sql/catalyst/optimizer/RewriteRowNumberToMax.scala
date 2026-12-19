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

import org.apache.spark.sql.catalyst.expressions.{Alias, AliasHelper, Attribute, Descending, EqualTo, KnownNotNull, Literal, NamedExpression, NullsLast, RowNumber, SortOrder, WindowExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.Max
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, LogicalPlan, Project, Window}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{FILTER, PROJECT, WINDOW}
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.types.{DoubleType, FloatType}

/**
 * Replaces a partitioned row_number top-1 with a grouped maximum when the projection
 * only needs the partition key and the descending, nulls-last ordering column.
 */
object RewriteRowNumberToMax extends Rule[LogicalPlan] with AliasHelper {

  private def projectsKeyAndValue(
      fields: Seq[NamedExpression], key: Attribute, value: Attribute): Boolean = {
    fields.map(trimAliases) match {
      case Seq(left, right) =>
        (left.semanticEquals(key) && right.semanticEquals(value)) ||
          (left.semanticEquals(value) && right.semanticEquals(key))
      case _ => false
    }
  }

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (conf.windowGroupLimitThreshold < 1) return plan

    plan.transformUpWithNewOutput({
      // For a key and its maximum, ties cannot change the projected values. Grouped MAX
      // also emits one null for an all-null group and no row for empty input.
      case project @ Project(fields, Filter(condition, Window(
          Seq(rn @ Alias(WindowExpression(_: RowNumber, _), _)), Seq(key: Attribute),
          Seq(SortOrder(value: Attribute, Descending, NullsLast, _)), child, None)))
          if !child.isStreaming && !key.semanticEquals(value) &&
            condition.semanticEquals(EqualTo(rn.toAttribute, Literal(1))) &&
            projectsKeyAndValue(fields, key, value) &&
            UnsafeRowUtils.isBinaryStable(key.dataType) &&
            UnsafeRowUtils.isBinaryStable(value.dataType) &&
            // Grouping can normalize the output partition key (e.g. -0.0 to 0.0).
            !key.dataType.existsRecursively(t => t == FloatType || t == DoubleType) =>
        val max = Max(value).toAggregateExpression()
        // MAX is declared nullable even for a non-nullable input. Each group here is non-empty.
        val result = if (value.nullable) max else KnownNotNull(max)
        val outputs = fields.map { field =>
          if (trimAliases(field).semanticEquals(value)) {
            Alias(result, field.name)(qualifier = field.qualifier,
              explicitMetadata = Some(field.metadata))
          } else {
            field
          }
        }
        val aggregate = Aggregate(Seq(key), outputs, child)
        aggregate -> project.output.zip(aggregate.output)
    }, skipCond = p => !p.containsAllPatterns(PROJECT, FILTER, WINDOW))
  }
}
