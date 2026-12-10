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

package org.apache.spark.sql.catalyst.expressions.aggregate

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.{DataTypeMismatch, TypeCheckSuccess}
import org.apache.spark.sql.catalyst.expressions.{Add, AttributeReference, BoundReference, Cast, Expression, Literal}
import org.apache.spark.sql.catalyst.expressions.Cast.toSQLValue
import org.apache.spark.sql.types.{IntegerType, LongType, NullType}

/**
 * Unit test suite for [[BloomFilterAggregate]].
 */
class BloomFilterAggregateSuite extends SparkFunSuite {
  private val childExpression = BoundReference(0, LongType, nullable = true)

  test("SPARK-62808: typed NULL size arguments return UNEXPECTED_NULL instead of NPE") {
    val typedNulls: Seq[Expression] = Seq(
      Literal(null, LongType),
      Cast(Literal(null, NullType), LongType),
      Add(Literal(1L), Literal(null, LongType))
    )

    typedNulls.foreach { nullExpr =>
      val nullEstimatedNumItems = new BloomFilterAggregate(
        childExpression, nullExpr, Literal(10L))
      assertResult(
        DataTypeMismatch(
          errorSubClass = "UNEXPECTED_NULL",
          messageParameters = Map("exprName" -> "estimatedNumItems")
        )
      )(nullEstimatedNumItems.checkInputDataTypes())

      val twoArgNullEstimatedNumItems = new BloomFilterAggregate(childExpression, nullExpr)
      assertResult(
        DataTypeMismatch(
          errorSubClass = "UNEXPECTED_NULL",
          messageParameters = Map("exprName" -> "estimatedNumItems")
        )
      )(twoArgNullEstimatedNumItems.checkInputDataTypes())

      val nullNumBits = new BloomFilterAggregate(
        childExpression, Literal(10L), nullExpr)
      assertResult(
        DataTypeMismatch(
          errorSubClass = "UNEXPECTED_NULL",
          messageParameters = Map("exprName" -> "numBits")
        )
      )(nullNumBits.checkInputDataTypes())

      val bothNull = new BloomFilterAggregate(childExpression, nullExpr, nullExpr)
      assertResult(
        DataTypeMismatch(
          errorSubClass = "UNEXPECTED_NULL",
          messageParameters = Map("exprName" -> "estimatedNumItems")
        )
      )(bothNull.checkInputDataTypes())
    }
  }

  test("SPARK-62808: precedence and type boundaries with typed NULL size arguments") {
    val typedNull = Literal(null, LongType)
    val nonFoldable = AttributeReference("x", LongType)()

    val nonFoldableEstWithNullBits = new BloomFilterAggregate(
      childExpression, nonFoldable, typedNull)
    assertResult(
      DataTypeMismatch(
        errorSubClass = "NON_FOLDABLE_INPUT",
        messageParameters = Map(
          "inputName" -> "`estimatedNumItems`",
          "inputType" -> "\"BIGINT\"",
          "inputExpr" -> "\"x\""
        )
      )
    )(nonFoldableEstWithNullBits.checkInputDataTypes())

    val nullEstWithNonFoldableBits = new BloomFilterAggregate(
      childExpression, typedNull, nonFoldable)
    assertResult(
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_NULL",
        messageParameters = Map("exprName" -> "estimatedNumItems")
      )
    )(nullEstWithNonFoldableBits.checkInputDataTypes())

    val outOfRangeEstWithNullBits = new BloomFilterAggregate(
      childExpression, Literal(0L), typedNull)
    assertResult(
      DataTypeMismatch(
        errorSubClass = "VALUE_OUT_OF_RANGE",
        messageParameters = Map(
          "exprName" -> "estimatedNumItems",
          "valueRange" -> s"(0, ${Long.MaxValue}]",
          "currentValue" -> toSQLValue(0L, LongType)
        )
      )
    )(outOfRangeEstWithNullBits.checkInputDataTypes())

    val wrongTypeNull = new BloomFilterAggregate(
      childExpression, Literal(null, IntegerType), Literal(10L))
    assertResult(
      DataTypeMismatch(
        errorSubClass = "BLOOM_FILTER_WRONG_TYPE",
        messageParameters = Map(
          "functionName" -> "`bloom_filter_agg`",
          "expectedLeft" -> "\"BINARY\"",
          "expectedRight" -> "\"BIGINT\"",
          "actual" -> "\"BIGINT\", \"INT\", \"BIGINT\""
        )
      )
    )(wrongTypeNull.checkInputDataTypes())

    val twoArgUntypedNull = new BloomFilterAggregate(childExpression, Literal(null, NullType))
    assertResult(
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_NULL",
        messageParameters = Map("exprName" -> "estimatedNumItems or numBits")
      )
    )(twoArgUntypedNull.checkInputDataTypes())

    val validAgg = new BloomFilterAggregate(childExpression, Literal(10L), Literal(64L))
    assertResult(TypeCheckSuccess)(validAgg.checkInputDataTypes())
  }
}
