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

import org.apache.spark.sql.catalyst.expressions.{And, Expression, Literal, Not, Or}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.INFERRED_FILTER
import org.apache.spark.sql.internal.connector.InferredFilter

/**
 * Removes source-guaranteed inferred predicates from [[FilterExec]] conditions.
 *
 * Run after strategy selection so logical statistics still include their selectivity.
 * Removal is best effort: predicates retained in other operators, such as projection aliases,
 * may still be evaluated.
 *
 * TODO: Extend cleanup to additional predicate propagation paths.
 */
object RemoveInferredFilters extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = {
    plan.transformUpWithPruning(_.containsPattern(INFERRED_FILTER)) {
      case filter: FilterExec if filter.condition.containsPattern(INFERRED_FILTER) &&
          filter.condition.exists(_.isInstanceOf[InferredFilter]) =>
        remove(filter.condition) match {
          case Literal.TrueLiteral => filter.child
          case remaining => filter.copy(condition = remaining)
        }
    }
  }

  private def remove(condition: Expression): Expression = {
    val rewritten = condition match {
      case _: InferredFilter => Literal.TrueLiteral
      case other => other.mapChildren(remove)
    }
    rewritten match {
      case And(Literal.TrueLiteral, right) => right
      case And(left, Literal.TrueLiteral) => left
      case Or(Literal.TrueLiteral, _) | Or(_, Literal.TrueLiteral) => Literal.TrueLiteral
      case Not(Literal.TrueLiteral) => Literal.FalseLiteral
      case other => other
    }
  }
}
