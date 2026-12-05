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

package org.apache.spark.sql.execution.datasources.v2

import org.apache.spark.{SparkFunSuite, SparkNumberFormatException}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{And, Cast, EqualTo, EvalMode, LessThan, Literal, Or, Rand}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.connector.expressions.filter.{And => V2And, Or => V2Or, Predicate}
import org.apache.spark.sql.connector.read.{Scan, SupportsPushDownV2Filters}
import org.apache.spark.sql.internal.connector.PartitionPredicateField
import org.apache.spark.sql.types.{IntegerType, StringType, StructField}
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.unsafe.types.UTF8String

@DataSourceV2Test
class PushDownUtilsSuite extends SparkFunSuite {

  test("a partial V2 residual retains all original filters without a second push") {
    val p = DataTypeUtils.toAttribute(StructField("p", IntegerType))
    val i = DataTypeUtils.toAttribute(StructField("i", IntegerType))
    val guard = EqualTo(p, Literal(7))
    val disjunction = Or(And(guard, EqualTo(i, Literal(1))), And(guard, EqualTo(i, Literal(2))))
    val filters = Seq(LessThan(Rand(Literal(42L)), Literal(0.5)), disjunction,
      LessThan(Literal(0), i))
    var pushes = 0
    // The connector enforces the final filter and the common guard, returning the remaining OR.
    val builder = new SupportsPushDownV2Filters {
      private var pushed = Array.empty[Predicate]
      override def supportsIterativePushdown(): Boolean = true
      override def pushPredicates(predicates: Array[Predicate]): Array[Predicate] = {
        pushes += 1
        val or = predicates.head.asInstanceOf[V2Or]
        val left = or.left().asInstanceOf[V2And]
        val right = or.right().asInstanceOf[V2And]
        pushed = Array(left.left(), predicates.last)
        Array(new V2Or(left.right(), right.right()))
      }
      override def pushedPredicates(): Array[Predicate] = pushed
      override def build(): Scan = throw new UnsupportedOperationException
    }
    val fields = Some(Seq(PartitionPredicateField(Seq("p"), Some(p))))
    val (pushed, residuals) = PushDownUtils.pushFilters(builder, filters, fields)
    assert(residuals == filters)
    assert(pushed == Right(builder.pushedPredicates().toSeq))
    assert(pushes == 1)
  }

  test("SPARK-59572: only a runtime partition predicate keeps a key it cannot evaluate") {
    val ref = DataTypeUtils.toAttribute(StructField("p", StringType, nullable = true))
    val fields = Seq(PartitionPredicateField(Seq("p"), Some(ref)))
    // An ANSI cast of a non-numeric string throws when evaluated.
    val filter = EqualTo(Cast(ref, IntegerType, None, EvalMode.ANSI), Literal(1))
    val failing = InternalRow(UTF8String.fromString("hr"))

    // A runtime filter only prunes, so a partition it cannot evaluate is kept.
    val runtime = PushDownUtils.createRuntimePartitionPredicates(Seq(filter), fields)
    assert(runtime.size === 1)
    assert(runtime.head.eval(failing) === true)

    // Everywhere else Spark drops the filter the connector accepts, so the failure must surface.
    val (pushed, _) = PushDownUtils.createPartitionPredicates(Seq(filter), fields)
    assert(pushed.size === 1)
    intercept[SparkNumberFormatException](pushed.head.eval(failing))
  }
}
