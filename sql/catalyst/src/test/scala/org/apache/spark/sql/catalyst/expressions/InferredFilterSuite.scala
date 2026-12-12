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

package org.apache.spark.sql.catalyst.expressions

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.optimizer.BooleanSimplification
import org.apache.spark.sql.catalyst.plans.QueryPlan
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LocalRelation}
import org.apache.spark.sql.types.IntegerType

class InferredFilterSuite extends SparkFunSuite with ExpressionEvalHelper {
  test("inferred filters evaluate only their predicate") {
    val original = GreaterThan(BoundReference(3, IntegerType, nullable = false), Literal(0))
    checkEvaluation(InferredFilter(Literal.TrueLiteral, Seq(original)), true)
    checkEvaluation(InferredFilter(Literal.FalseLiteral, Seq(original)), false)
  }

  test("optimizer rules rewrite inferred predicates") {
    val value = AttributeReference("value", IntegerType)()
    val predicate = GreaterThan(value, Literal(0))
    val inferred = InferredFilter(And(Literal.TrueLiteral, predicate), Seq(predicate))
    val optimized = BooleanSimplification(Filter(inferred, LocalRelation(value)))
    assert(optimized == Filter(InferredFilter(predicate, Seq(predicate)), LocalRelation(value)))

    val renamed = value.newInstance()
    val rewritten = inferred.transform { case a: AttributeReference => renamed }
    assert(rewritten == InferredFilter(
      And(Literal.TrueLiteral, GreaterThan(renamed, Literal(0))), Seq(predicate)))
  }

  test("original filters do not retain input columns") {
    val data = AttributeReference("data", IntegerType)()
    val partition = AttributeReference("partition", IntegerType)()
    val inferred = InferredFilter(GreaterThan(partition, Literal(0)),
      Seq(GreaterThan(data, Literal(0))))
    assert(inferred.references == AttributeSet(partition))
    assert(inferred.children == Seq(inferred.child))
  }

  test("normalization ignores provenance on pruned original columns") {
    val first = AttributeReference("value", IntegerType)()
    val second = first.newInstance()
    val pruned = AttributeReference("pruned", IntegerType)()
    def inferred(value: AttributeReference): InferredFilter =
      InferredFilter(IsNotNull(value), Seq(GreaterThan(pruned.newInstance(), Literal(0))))
    assert(QueryPlan.normalizeExpressions(inferred(first), Seq(first)) ==
      QueryPlan.normalizeExpressions(inferred(second), Seq(second)))
  }
}
