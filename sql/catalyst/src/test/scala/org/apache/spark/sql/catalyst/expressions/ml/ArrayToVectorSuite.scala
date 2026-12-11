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
package org.apache.spark.sql.catalyst.expressions.ml

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.{FunctionIdentifier, InternalRow}
import org.apache.spark.sql.catalyst.analysis.FunctionRegistry
import org.apache.spark.sql.catalyst.expressions.{BoundReference, ExpressionEvalHelper, Literal, ScalaUDF, UnsafeArrayData}
import org.apache.spark.sql.types._

class ArrayToVectorSuite extends SparkFunSuite with ExpressionEvalHelper {
  test("array to vector converts numeric arrays") {
    val inputs = Seq(
      Literal.create(Seq(1.toByte, -2.toByte), ArrayType(ByteType)) -> Seq(1.0, -2.0),
      Literal.create(Seq(1.toShort, -2.toShort), ArrayType(ShortType)) -> Seq(1.0, -2.0),
      Literal.create(Seq(1, -2), ArrayType(IntegerType)) -> Seq(1.0, -2.0),
      Literal.create(Seq(1L, -2L), ArrayType(LongType)) -> Seq(1.0, -2.0),
      Literal.create(Seq(1.5f, -2.5f), ArrayType(FloatType)) -> Seq(1.5, -2.5),
      Literal.create(Seq(1.5, -2.5), ArrayType(DoubleType)) -> Seq(1.5, -2.5),
      Literal.create(Seq(BigDecimal("1.25"), BigDecimal("-2.5")),
        ArrayType(DecimalType(5, 2))) -> Seq(1.25, -2.5))
    for ((input, expected) <- inputs; containsNull <- Seq(true, false)) {
      val inputType = input.dataType.asInstanceOf[ArrayType].copy(containsNull = containsNull)
      val expression = ArrayToVector(BoundReference(0, inputType, nullable = true))
      assert(expression.checkInputDataTypes().isSuccess)
      assert(expression.dataType === VectorScaleShift.vectorSqlType)
      assert(expression.nullable)
      assert(expression.replacement.nullable)
      assert(!expression.replacement.exists(_.isInstanceOf[ScalaUDF]))
      val vector = InternalRow(1.toByte, null, null,
        UnsafeArrayData.fromPrimitiveArray(expected.toArray))
      checkEvaluation(expression.replacement, vector, InternalRow(input.value))
    }
  }

  test("array to vector preserves empty arrays and floating-point values") {
    val arrays = Seq(Array.emptyDoubleArray,
      Array(-0.0, Double.NaN, Double.PositiveInfinity, Double.NegativeInfinity))
    for (values <- arrays; containsNull <- Seq(true, false)) {
      val input = BoundReference(0, ArrayType(DoubleType, containsNull), nullable = false)
      val vector = InternalRow(1.toByte, null, null,
        UnsafeArrayData.fromPrimitiveArray(values))
      checkEvaluation(ArrayToVector(input).replacement, vector,
        InternalRow(UnsafeArrayData.fromPrimitiveArray(values)))
    }
  }

  test("array to vector propagates null arrays") {
    val inputTypes = Seq(NullType, ArrayType(DoubleType),
      ArrayType(IntegerType, containsNull = false), ArrayType(NullType))
    for (inputType <- inputTypes) {
      val expression = ArrayToVector(BoundReference(0, inputType, nullable = true))
      assert(expression.nullable)
      checkEvaluation(expression.replacement, null, InternalRow(null))
    }
  }

  test("array to vector rejects null elements in nullable arrays") {
    val input = BoundReference(0, ArrayType(DoubleType), nullable = true)
    val vector = ArrayToVector(input)
    val row = InternalRow(Literal.create(Seq(1.0, null), ArrayType(DoubleType)).value)
    val toUnsafe = org.apache.spark.sql.catalyst.expressions.UnsafeProjection.create(Seq(input))
    for (data <- Seq(row, toUnsafe(row).copy())) {
      checkExceptionInExpression[IllegalArgumentException](
        vector.replacement, data, "array_to_vector requires non-null array elements")
    }
  }

  test("array to vector reuses double arrays with non-nullable elements") {
    val array = UnsafeArrayData.fromPrimitiveArray(Array(1.0, 2.0))
    val input = BoundReference(0, ArrayType(DoubleType, containsNull = false), nullable = false)
    val expression = ArrayToVector(input)
    assert(!expression.nullable)
    assert(!expression.replacement.nullable)
    val result = expression.replacement.eval(InternalRow(array)).asInstanceOf[InternalRow]
    assert(result.getArray(3) eq array)
  }

  test("array to vector validates input types") {
    for (dataType <- Seq(IntegerType, StringType, ArrayType(StringType),
        ArrayType(BooleanType), ArrayType(ArrayType(DoubleType)))) {
      assert(ArrayToVector(BoundReference(0, dataType, nullable = true))
        .checkInputDataTypes().isFailure)
    }
    assert(ArrayToVector(Literal.create(Seq.empty, ArrayType(NullType)))
      .checkInputDataTypes().isSuccess)
  }

  test("array to vector is registered only as an internal function") {
    val name = FunctionIdentifier("array_to_vector")
    val input = BoundReference(0, ArrayType(DoubleType), nullable = true)
    assert(!FunctionRegistry.builtin.functionExists(name))
    val expression = FunctionRegistry.internal.lookupFunction(name, Seq(input))
    assert(expression === ArrayToVector(input))
    for (args <- Seq(Seq.empty, Seq(input, input))) {
      val error = intercept[AnalysisException] {
        FunctionRegistry.internal.lookupFunction(name, args)
      }
      assert(error.getCondition === "WRONG_NUM_ARGS.WITHOUT_SUGGESTION")
    }
  }
}
