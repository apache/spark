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

package org.apache.spark.sql.connect.planner

import org.apache.spark.sql.catalyst.analysis.{ExpandStarParameters, Star, UnresolvedAlias, UnresolvedAttribute, UnresolvedFunction}
import org.apache.spark.sql.catalyst.expressions.{Expression, LeafExpression, NamedExpression, Unevaluable}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.types.NumericType

/**
 * Lets a client that cannot read the input schema defer column selection to the analyzer. The
 * expansion rules are in expressions.proto.
 */
private[connect] case class UnresolvedNumericAggregate(
    functionName: String,
    colNames: Seq[String])
    extends LeafExpression
    with Star
    with Unevaluable {

  override def expandStar(parameters: ExpandStarParameters): Seq[NamedExpression] = {
    val columns: Seq[Expression] = if (colNames.isEmpty) {
      parameters.childOperatorOutput.filter(_.dataType.isInstanceOf[NumericType])
    } else {
      colNames.map { colName =>
        val nameParts = UnresolvedAttribute.parseAttributeName(colName)
        parameters.resolve(nameParts, parameters.resolver).foreach { column =>
          if (!column.dataType.isInstanceOf[NumericType]) {
            throw QueryCompilationErrors.aggregationFunctionAppliedOnNonNumericColumnError(
              colName)
          }
        }
        // Left to the analyzer, so that the output is named as for `col(colName)` and an unknown
        // column is reported as usual.
        UnresolvedAttribute(nameParts)
      }
    }
    columns.map { column =>
      UnresolvedAlias(UnresolvedFunction(functionName, column :: Nil, isDistinct = false))
    }
  }

  override def toString: String = s"$functionName(${colNames.mkString(", ")})"
}
