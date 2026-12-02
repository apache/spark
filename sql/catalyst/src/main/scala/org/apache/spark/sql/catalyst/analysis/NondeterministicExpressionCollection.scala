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

import java.util.LinkedHashMap

import org.apache.spark.sql.catalyst.expressions._

object NondeterministicExpressionCollection {
  def getNondeterministicToAttributes(
      expressions: Seq[Expression]): LinkedHashMap[Expression, NamedExpression] = {
    val nonDeterministicToAttributes = new LinkedHashMap[Expression, NamedExpression]

    for (expr <- expressions) {
      if (!expr.deterministic) {
        val leafNondeterministic = expr.collect {
          case nondeterministicExpr: Nondeterministic => nondeterministicExpr
          case udf: UserDefinedExpression if !udf.deterministic => udf
          case udf: ExternalUserDefinedFunction if !udf.deterministic => udf
        }

        for (nondeterministicExpr <- leafNondeterministic.distinct) {
          val namedExpression = nondeterministicExpr match {
            case namedExpression: NamedExpression => namedExpression
            case _ => Alias(nondeterministicExpr, "_nondeterministic")()
          }
          nonDeterministicToAttributes.put(nondeterministicExpr.canonicalized, namedExpression)
        }
      }
    }

    nonDeterministicToAttributes
  }

  /**
   * Collects the nondeterministic scalar and EXISTS subqueries in `expressions`, and the IN
   * subqueries whose subquery plan is nondeterministic. [[getNondeterministicToAttributes]] does
   * not look into a subquery plan, so it cannot pull them out. Call this after replacing what
   * [[getNondeterministicToAttributes]] collects. Otherwise a subquery inside a collected
   * expression is collected again.
   */
  def getNondeterministicSubqueriesToAttributes(
      expressions: Seq[Expression]): LinkedHashMap[Expression, NamedExpression] = {
    def collect(expr: Expression): Seq[Expression] = expr match {
      case e if e.deterministic => Nil
      case s @ (_: ScalarSubquery | _: Exists) => Seq(s)
      // A ListQuery cannot be evaluated on its own, so collect the whole IN.
      case in @ InSubquery(_, query) if !query.deterministic => Seq(in)
      case other => other.children.flatMap(collect)
    }

    val subqueryToAttributes = new LinkedHashMap[Expression, NamedExpression]
    for (subquery <- expressions.flatMap(collect)) {
      subqueryToAttributes.put(subquery.canonicalized, Alias(subquery, "_nondeterministic")())
    }
    subqueryToAttributes
  }
}
