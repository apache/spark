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
import org.apache.spark.sql.catalyst.analysis.{FunctionRegistry, TypeCheckResult, UnresolvedAttribute}
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.{Add, AttributeReference, AttributeSet, BindReferences, EvalMode, ExpressionEvalHelper, Literal, NumericEvalContext}
import org.apache.spark.sql.catalyst.util.TypeUtils.ordinalNumber
import org.apache.spark.sql.types.{BooleanType, Decimal, DecimalType, IntegerType, LongType}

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

  test("SPARK-38506: DeferredIntegralSum.scale128 eval and codegen on boundary inputs") {
    def unsignedLong(x: Long): BigInt = if (x >= 0) BigInt(x) else (BigInt(1) << 64) + BigInt(x)
    def signed128(lo: Long, hi: Long): BigInt = (BigInt(hi) << 64) + unsignedLong(lo)
    val min128 = -(BigInt(1) << 127)
    val max128 = (BigInt(1) << 127) - 1

    // Exercises UnsignedMultiplyHigh (delegating to UnsignedMath.multiplyHigh) and signed
    // 128-bit scaling in both interpreted and codegen evaluation paths.
    val cases = Seq(
      (0L, 0L, 1L),
      (-1L, 0L, 2L),
      (-1L, -1L, 2L),
      (Long.MinValue, 0L, 2L),
      (Long.MinValue, -1L, 2L),
      (Long.MaxValue, 0L, Long.MaxValue),
      (0x123456789ABCDEF0L, 0L, 0x0FEDCBA987654321L),
      (1L, Long.MinValue / 2, 2L)
    )
    cases.foreach { case (lo, hi, m) =>
      val expected = signed128(lo, hi) * BigInt(m)
      assert(expected >= min128 && expected <= max128)
      val expLo = expected.toLong
      val expHi = (expected >> 64).toLong
      val Seq(prodLo, prodHi, prodEmpty) =
        DeferredIntegralSum.scale128(Literal(lo), Literal(hi), Literal(false), Literal(m))
      checkEvaluation(prodLo, expLo)
      checkEvaluation(prodHi, expHi)
      checkEvaluation(prodEmpty, false)
    }
    // Null propagation through UnsignedMultiplyHigh and latched hi = null in scale128.
    checkEvaluation(UnsignedMultiplyHigh(Literal.create(null, LongType), Literal(1L)), null)
    checkEvaluation(UnsignedMultiplyHigh(Literal(1L), Literal.create(null, LongType)), null)
    val Seq(_, nullHi, _) = DeferredIntegralSum.scale128(
      Literal(1L), Literal.create(null, LongType), Literal(false), Literal(2L))
    checkEvaluation(nullHi, null)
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
      Decimal(0L, 30, 2), 0L, Decimal(0L, 30, 2), 4000000000L, 4000000000L)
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

  test("SPARK-38506: DeferredIntegralSum 128-bit overflow latching and LEGACY guard") {
    intercept[IllegalArgumentException] {
      DeferredIntegralSum(Literal(1L), NumericEvalContext(EvalMode.LEGACY))
    }

    val loIn = AttributeReference("lo", LongType, nullable = false)()
    val hiIn = AttributeReference("hi", LongType, nullable = true)()
    val emptyIn = AttributeReference("isEmpty", BooleanType, nullable = false)()
    val multIn = AttributeReference("m", LongType, nullable = false)()

    Seq(EvalMode.ANSI, EvalMode.TRY).foreach { mode =>
      val dis = DeferredIntegralSum(
        Literal.create(null, LongType), NumericEvalContext(mode))
      val mb = MergeBuffer(dis, Seq(loIn, hiIn, emptyIn), Some(multIn))
      val allInputs = mb.aggBufferAttributes ++ Seq(loIn, hiIn, emptyIn, multIn)
      val updateBound = mb.updateExpressions.map(BindReferences.bindReference(_, allInputs))
      val mergeBound = mb.mergeExpressions.map(
        BindReferences.bindReference(_, mb.aggBufferAttributes ++ mb.inputAggBufferAttributes))
      val evalBound = BindReferences.bindReference(mb.evaluateExpression, mb.aggBufferAttributes)

      // 1. add128 128-bit positive overflow: (hi=Long.MaxValue, lo=-1) + (hi=0, lo=1) -> hi=null,
      //    and hi=null must stay latched even after merging a cancelling negative value.
      val ovfAdd = mergeBound.map(_.eval(InternalRow(-1L, Long.MaxValue, false, 1L, 0L, false)))
      assert(ovfAdd(1) === null && ovfAdd(2) === false)
      val afterCancel = mergeBound.map(_.eval(
        InternalRow(ovfAdd(0), ovfAdd(1), ovfAdd(2), 0L, Long.MinValue, false)))
      assert(afterCancel(1) === null && afterCancel(2) === false)

      // 2. scale128 128-bit overflow for both positive and negative high words -> hi=null.
      val ovfScalePos = updateBound.map(
        _.eval(InternalRow(0L, 0L, true, 0L, Long.MaxValue, false, 2L)))
      assert(ovfScalePos(1) === null && ovfScalePos(2) === false)
      val ovfScaleNeg = updateBound.map(
        _.eval(InternalRow(0L, 0L, true, 0L, Long.MinValue, false, 2L)))
      assert(ovfScaleNeg(1) === null && ovfScaleNeg(2) === false)

      Seq(afterCancel, ovfScalePos, ovfScaleNeg).foreach { buf =>
        if (mode == EvalMode.ANSI) {
          val err = intercept[SparkArithmeticException] {
            evalBound.eval(InternalRow.fromSeq(buf))
          }
          assert(err.getCondition === "ARITHMETIC_OVERFLOW")
        } else {
          assert(evalBound.eval(InternalRow.fromSeq(buf)) === null)
        }
      }
    }
  }

  test("SPARK-38506: MergeBuffer scaleDecimal p<38 overflow, Count overflow, resolved & canon") {
    // 1. scaleDecimal else-branch (targetType.precision < 38): DECIMAL(10, 2) -> DECIMAL(20, 2).
    //    sum * m fits in DECIMAL(38, 2) but overflows DECIMAL(20, 2); updateExpressions must
    //    latch null (not throw early), and evaluateExpression throws only in ANSI mode.
    val dec10 = DecimalType(10, 2)
    val sum20 = DecimalType(20, 2)
    val sumIn = AttributeReference("sum", sum20, nullable = true)()
    val emptyIn = AttributeReference("isEmpty", BooleanType, nullable = false)()
    val multIn = AttributeReference("m", LongType, nullable = false)()
    val bigSum20 = Decimal(BigDecimal("999999999999999999.00"), 20, 2)

    Seq(EvalMode.ANSI, EvalMode.TRY, EvalMode.LEGACY).foreach { mode =>
      val sumFn = Sum(Literal.create(null, dec10), NumericEvalContext(mode))
      val mb = MergeBuffer(sumFn, Seq(sumIn, emptyIn), Some(multIn))
      val updateBound = mb.updateExpressions.map(
        BindReferences.bindReference(_, mb.aggBufferAttributes ++ Seq(sumIn, emptyIn, multIn)))
      val evalBound = BindReferences.bindReference(mb.evaluateExpression, mb.aggBufferAttributes)

      val updated = updateBound.map(
        _.eval(InternalRow(Decimal(0L, 20, 2), true, bigSum20, false, 10L)))
      assert(updated === Seq(null, false))
      if (mode == EvalMode.ANSI) {
        val err = intercept[SparkArithmeticException](evalBound.eval(InternalRow.fromSeq(updated)))
        assert(err.getCondition === "ARITHMETIC_OVERFLOW")
      } else {
        assert(evalBound.eval(InternalRow.fromSeq(updated)) === null)
      }
    }

    // 2. Count multiplicity scaling overflow: ANSI throws ARITHMETIC_OVERFLOW, LEGACY wraps.
    val cntIn = AttributeReference("cnt", LongType, nullable = false)()
    val cntAnsi = MergeBuffer(
      Count(Literal(1)), Seq(cntIn), Some(multIn), NumericEvalContext(EvalMode.ANSI))
    val cntAnsiUpdate = cntAnsi.updateExpressions.map(
      BindReferences.bindReference(_, cntAnsi.aggBufferAttributes ++ Seq(cntIn, multIn)))
    val eCnt = intercept[SparkArithmeticException] {
      cntAnsiUpdate.foreach(_.eval(InternalRow(0L, 4000000000L, 4000000000L)))
    }
    assert(eCnt.getCondition === "ARITHMETIC_OVERFLOW")

    val cntLegacy = MergeBuffer(
      Count(Literal(1)), Seq(cntIn), Some(multIn), NumericEvalContext(EvalMode.LEGACY))
    val cntLegacyUpdate = cntLegacy.updateExpressions.map(
      BindReferences.bindReference(_, cntLegacy.aggBufferAttributes ++ Seq(cntIn, multIn)))
    val wrapped = cntLegacyUpdate.map(_.eval(InternalRow(0L, 4000000000L, 4000000000L)))
    assert(wrapped === Seq(4000000000L * 4000000000L))

    // 3. checkInputDataTypes failures: buffer mismatch, non-Long multiplicity, unsupported func.
    assert(MergeBuffer(Count(Literal(1)), Seq(Literal(1))).checkInputDataTypes().isFailure)
    assert(MergeBuffer(Count(Literal(1)), Seq(Literal(1L)), Some(Literal(1)))
      .checkInputDataTypes().isFailure)
    val minMultCheck = MergeBuffer(Min(Literal(1)), Seq(Literal(1)), Some(Literal(1L)))
      .checkInputDataTypes()
    assert(minMultCheck.isFailure)
    assert(minMultCheck.asInstanceOf[TypeCheckResult.TypeCheckFailure].message
      .contains("does not support multiplicity scaling"))
    val ansiLongSumCheck = MergeBuffer(
      Sum(Literal(1L), NumericEvalContext(EvalMode.ANSI)), Seq(Literal(1L)), Some(Literal(1L)))
      .checkInputDataTypes()
    assert(ansiLongSumCheck.isFailure)

    // 4. resolved, canonicalized, prettyName, and toString contracts.
    val unresolvedMb = MergeBuffer(Sum(UnresolvedAttribute("x")), Seq(Literal(1L)))
    assert(!unresolvedMb.resolved)

    val a1 = AttributeReference("a", IntegerType)()
    val b2 = AttributeReference("b", IntegerType)()
    val bufRef = AttributeReference("buf", LongType)()
    val mb1 = MergeBuffer(
      Sum(a1, NumericEvalContext(EvalMode.LEGACY, allowDecimalPrecisionLoss = true)),
      Seq(bufRef), None, NumericEvalContext(EvalMode.ANSI, allowDecimalPrecisionLoss = true))
    val mb2 = MergeBuffer(
      Sum(b2, NumericEvalContext(EvalMode.LEGACY, allowDecimalPrecisionLoss = true)),
      Seq(bufRef), None, NumericEvalContext(EvalMode.LEGACY, allowDecimalPrecisionLoss = false))
    assert(mb1.semanticEquals(mb2))

    // DeferredIntegralSum preserves FUNC_ALIAS (e.g. "try_sum") and MergeBuffer.toString
    // preserves the "; mult=" separator for EXPLAIN FORMATTED Aggregate Attributes.
    val disDefault = DeferredIntegralSum(Literal(1L), NumericEvalContext(EvalMode.TRY))
    assert(disDefault.prettyName === "sum")
    val disTry = DeferredIntegralSum(Literal(1L), NumericEvalContext(EvalMode.TRY))
    disTry.setTagValue(FunctionRegistry.FUNC_ALIAS, "try_sum")
    assert(disTry.prettyName === "try_sum")
    val mbWithMult = MergeBuffer(
      disTry,
      Seq(
        AttributeReference("lo", LongType, nullable = false)(),
        AttributeReference("hi", LongType, nullable = true)(),
        AttributeReference("isEmpty", BooleanType, nullable = false)()),
      Some(multIn))
    assert(mbWithMult.toString.startsWith("merge_try_sum("))
    assert(mbWithMult.toString.contains("; mult="))
    assert(!mb1.toString.contains("; mult="))
  }
}
