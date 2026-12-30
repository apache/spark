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

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.expressions.{And, AttributeReference, GreaterThan, LessThan, Literal, Or, Rand, ScalarSubquery => LogicalScalarSubquery}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LocalRelation}
import org.apache.spark.sql.catalyst.trees.TreePattern.INFERRED_FILTER
import org.apache.spark.sql.internal.connector.InferredFilter
import org.apache.spark.sql.types.IntegerType

class RemoveInferredFiltersSuite extends SparkFunSuite {
  private val value = AttributeReference("value", IntegerType)()
  private val scan = LocalTableScanExec(Seq(value), Nil, None)
  private val first = GreaterThan(value, Literal(1))
  private val second = LessThan(value, Literal(9))
  private val random = GreaterThan(Rand(0), Literal(0.5))
  private val inferred = InferredFilter(GreaterThan(value, Literal(0)), Seq(first))

  test("preserves residual grouping and non-deterministic predicates") {
    val condition = And(And(first, inferred), And(random, second))
    val plan = FilterExec(condition, scan)
    assert(RemoveInferredFilters(plan) == FilterExec(And(first, And(random, second)), scan))
  }

  test("removes filters whose remaining condition is true") {
    assert(RemoveInferredFilters(FilterExec(inferred, scan)) == scan)
    assert(RemoveInferredFilters(FilterExec(Or(first, inferred), scan)) == scan)
  }

  test("removes inferred predicates across residual filter barriers") {
    val plan = FilterExec(inferred,
      FilterExec(random, FilterExec(And(first, inferred), scan)))
    assert(RemoveInferredFilters(plan) == FilterExec(random, FilterExec(first, scan)))
  }

  test("leaves plans without inferred predicates unchanged") {
    val plan = FilterExec(And(Literal.TrueLiteral, first), scan)
    assert(RemoveInferredFilters(plan) eq plan)
  }

  test("leaves a marker-free condition above an inferred filter unchanged") {
    val condition = And(Literal.TrueLiteral, first)
    val plan = FilterExec(condition, FilterExec(inferred, scan))
    val cleaned = RemoveInferredFilters(plan).asInstanceOf[FilterExec]
    assert(cleaned.condition eq condition)
    assert(cleaned.child eq scan)
  }

  test("leaves a condition whose subquery holds a marker unchanged") {
    val inner = AttributeReference("inner", IntegerType)()
    val marker = InferredFilter(GreaterThan(inner, Literal(0)), Nil)
    val condition = And(Literal.TrueLiteral,
      GreaterThan(value, LogicalScalarSubquery(Filter(marker, LocalRelation(inner)))))
    assert(condition.containsPattern(INFERRED_FILTER))
    assert(!condition.exists(_.isInstanceOf[InferredFilter]))
    val plan = FilterExec(condition, scan)
    assert(RemoveInferredFilters(plan) eq plan)
  }
}
