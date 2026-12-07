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

import org.apache.spark.sql.catalyst.expressions.{Attribute, Cast, Expression, Literal, UserDefinedExpression}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.types.{DataType, VectorDataType}

/** Checks resolved operators before cache substitution or optimization can hide a VECTOR. */
private[sql] object VectorTypeCheck {
  private def containsVector(dataType: DataType): Boolean =
    dataType.existsRecursively(_.isInstanceOf[VectorDataType])

  private def usesVector(expr: Expression): Boolean = expr match {
    // Only inspect expressions with a defined data type. Window specifications, for example,
    // have children to visit but throw from dataType.
    case _: Attribute | _: Cast | _: Literal | _: UserDefinedExpression =>
      expr.resolved && containsVector(expr.dataType)
    case _ => false
  }

  def checkOperator(node: LogicalPlan): Unit = {
    if (node.output.exists(a => a.resolved && containsVector(a.dataType)) ||
        node.expressions.exists(_.exists(usesVector))) {
      node.failAnalysis("UNSUPPORTED_DATATYPE", Map("typeName" -> "\"VECTOR\""))
    }
  }

  def checkPlan(plan: LogicalPlan): Unit = plan.foreachWithSubqueries(checkOperator)
}
