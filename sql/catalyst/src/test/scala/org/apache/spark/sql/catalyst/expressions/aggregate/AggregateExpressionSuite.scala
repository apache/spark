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

import org.apache.spark.{SparkArithmeticException, SparkFunSuite}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{TypeCheckResult, UnresolvedAttribute}
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.{Add, AttributeReference, AttributeSet, BindReferences, EvalMode, ExpressionEvalHelper, Literal, NumericEvalContext}
import org.apache.spark.sql.catalyst.util.TypeUtils.ordinalNumber
import org.apache.spark.sql.types.{Decimal, DecimalType, LongType}

class AggregateExpressionSuite extends SparkFunSuite with ExpressionEvalHelper {

  test("test references from unresolved aggregate functions") {
    val x = UnresolvedAttribute("x")
    val y = UnresolvedAttribute("y")
    val actual = Sum(Add(x, y)).toAggregateExpression().references
    val expected = AttributeSet(x :: y :: Nil)
    assert(expected == actual, s"Expected: $expected. Actual: $actual")
  }

  test("test regr_r2 input types") {
    assert(RegrR2(Literal("a"), Literal(1d)).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" -> "\"DOUBLE\"",
          "inputSql" -> "\"a\"",
          "inputType" -> "\"STRING\""
        )
      )
    )
    assert(RegrR2(Literal(3.0D), Literal('b')).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(1),
          "requiredType" -> "\"DOUBLE\"",
          "inputSql" -> "\"b\"",
          "inputType" -> "\"STRING\""
        )
      )
    )
    assert(RegrR2(Literal(3.0D), Literal(Array(0))).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(1),
          "requiredType" -> "\"DOUBLE\"",
          "inputSql" -> "\"ARRAY(0)\"",
          "inputType" -> "\"ARRAY<INT>\""
        )
      )
    )
    assert(RegrR2(Literal(3.0D), Literal(1d)).checkInputDataTypes() ===
      TypeCheckResult.TypeCheckSuccess)
  }

  test("test regr_slope input types") {
    assert(RegrSlope(Literal("a"), Literal(1)).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" -> "\"DOUBLE\"",
          "inputSql" -> "\"a\"",
          "inputType" -> "\"STRING\""
        )
      )
    )
    assert(RegrSlope(Literal(3.0D), Literal('b')).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(1),
          "requiredType" -> "\"DOUBLE\"",
          "inputSql" -> "\"b\"",
          "inputType" -> "\"STRING\""
        )
      )
    )
    assert(RegrSlope(Literal(3.0D), Literal(Array(0))).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(1),
          "requiredType" -> "\"DOUBLE\"",
          "inputSql" -> "\"ARRAY(0)\"",
          "inputType" -> "\"ARRAY<INT>\""
        )
      )
    )
    assert(RegrSlope(Literal(3.0D), Literal(1D)).checkInputDataTypes() ===
      TypeCheckResult.TypeCheckSuccess)
  }

  test("test regr_intercept input types") {
    assert(RegrIntercept(Literal("a"), Literal(1)).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" -> "\"DOUBLE\"",
          "inputSql" -> "\"a\"",
          "inputType" -> "\"STRING\""
        )
      )
    )
    assert(RegrIntercept(Literal(3.0D), Literal('b')).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(1),
          "requiredType" -> "\"DOUBLE\"",
          "inputSql" -> "\"b\"",
          "inputType" -> "\"STRING\""
        )
      )
    )
    assert(RegrIntercept(Literal(3.0D), Literal(Array(0))).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(1),
          "requiredType" -> "\"DOUBLE\"",
          "inputSql" -> "\"ARRAY(0)\"",
          "inputType" -> "\"ARRAY<INT>\""
        )
      )
    )
    assert(RegrIntercept(Literal(3.0D), Literal(1D)).checkInputDataTypes() ===
      TypeCheckResult.TypeCheckSuccess)
  }

  test("SPARK-38506: UnsignedMultiplyHigh eval and codegen on boundary inputs") {
    def unsignedLong(x: Long): BigInt = if (x >= 0) BigInt(x) else (BigInt(1) << 64) + BigInt(x)
    def expectedHigh(x: Long, y: Long): Long = ((unsignedLong(x) * unsignedLong(y)) >> 64).toLong

    val cases = Seq(
      (0L, 0L),
      (0L, -1L),
      (-1L, 1L),
      (-1L, 2L),
      (Long.MinValue, 2L),
      (Long.MinValue, Long.MinValue),
      (Long.MaxValue, Long.MaxValue),
      (-1L, -1L),
      (0x123456789ABCDEF0L, 0xFEDCBA9876543210L)
    )
    cases.foreach { case (x, y) =>
      checkEvaluation(UnsignedMultiplyHigh(Literal(x), Literal(y)), expectedHigh(x, y))
    }
    checkEvaluation(UnsignedMultiplyHigh(Literal.create(null, LongType), Literal(1L)), null)
    checkEvaluation(UnsignedMultiplyHigh(Literal(1L), Literal.create(null, LongType)), null)
  }

  test("SPARK-38506: MergeBuffer try_avg(DECIMAL) count scaling never produces null NPE") {
    val decType = DecimalType(20, 2)
    val sumType = DecimalType(30, 2)
    val tryAvg = Average(Literal.create(null, decType), EvalMode.TRY)
    val sumIn = AttributeReference("sum", sumType, nullable = true)()
    val countIn = AttributeReference("count", LongType, nullable = false)()
    val multIn = AttributeReference("m", LongType, nullable = false)()

    // TRY eval mode is disallowed for count scaling so count cannot become null.
    intercept[IllegalArgumentException] {
      MergeBuffer(tryAvg, Seq(sumIn, countIn), Some(multIn), NumericEvalContext(EvalMode.TRY))
    }

    // ANSI count scaling throws ARITHMETIC_OVERFLOW rather than NPE in DecimalDivide.
    val mbAnsi = MergeBuffer(
      tryAvg, Seq(sumIn, countIn), Some(multIn), NumericEvalContext(EvalMode.ANSI))
    val ansiInputs = mbAnsi.aggBufferAttributes ++ Seq(sumIn, countIn, multIn)
    val ansiUpdate = mbAnsi.updateExpressions.map(BindReferences.bindReference(_, ansiInputs))
    val overflowRow = InternalRow(
      Decimal(0L, 30, 2), 0L, Decimal(0L, 30, 2), 4_000_000_000L, 4_000_000_000L)
    val e = intercept[SparkArithmeticException] {
      ansiUpdate.foreach(_.eval(overflowRow))
    }
    assert(e.getCondition === "ARITHMETIC_OVERFLOW")

    // LEGACY count scaling wraps without nulling count or throwing NPE on evaluate.
    val mbLegacy = MergeBuffer(
      tryAvg, Seq(sumIn, countIn), Some(multIn), NumericEvalContext(EvalMode.LEGACY))
    val legacyInputs = mbLegacy.aggBufferAttributes ++ Seq(sumIn, countIn, multIn)
    val legacyUpdate = mbLegacy.updateExpressions.map(BindReferences.bindReference(_, legacyInputs))
    val legacyEval = BindReferences.bindReference(
      mbLegacy.evaluateExpression, mbLegacy.aggBufferAttributes)
    val updatedBuf = legacyUpdate.map(_.eval(overflowRow))
    assert(legacyEval.eval(InternalRow.fromSeq(updatedBuf)) === Decimal(0L, 24, 6))
  }
}
