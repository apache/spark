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

import org.apache.spark.QueryContext
import org.apache.spark.sql.catalyst.analysis.{ExpressionBuilder, TypeCheckResult}
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions.{EvalMode, _}
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, ExprCode}
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, UnaryLike}
import org.apache.spark.sql.catalyst.trees.TreePattern.{SUM, TreePattern}
import org.apache.spark.sql.catalyst.util.TypeUtils
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns the sum calculated from values of a group.",
  arguments = """
    Arguments:
      * expr - The expression to sum over the group.
        An expression that evaluates to a numeric or interval.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(col) FROM VALUES (5), (10), (15) AS tab(col);
       30
      > SELECT _FUNC_(col) FROM VALUES (NULL), (10), (15) AS tab(col);
       25
      > SELECT _FUNC_(col) FROM VALUES (NULL), (NULL) AS tab(col);
       NULL
  """,
  group = "agg_funcs",
  since = "1.0.0")
case class Sum(
    child: Expression,
    evalContext: NumericEvalContext = NumericEvalContext.fromSQLConf(SQLConf.get))
  extends DeclarativeAggregate
  with ImplicitCastInputTypes
  with UnaryLike[Expression]
  with SupportQueryContext {

  def this(child: Expression) = this(child, NumericEvalContext.fromSQLConf(SQLConf.get))

  private def shouldTrackIsEmpty: Boolean = resultType match {
    case _: DecimalType => true
    // For try_sum(), the result of following data types can be null on overflow.
    // Thus we need additional buffer to keep track of whether overflow happens.
    case _: IntegralType | _: AnsiIntervalType if evalContext.evalMode == EvalMode.TRY => true
    case _ => false
  }

  override def nullable: Boolean = true

  // Return data type.
  override def dataType: DataType = resultType

  override def inputTypes: Seq[AbstractDataType] =
    Seq(TypeCollection(NumericType, YearMonthIntervalType, DayTimeIntervalType))

  override def checkInputDataTypes(): TypeCheckResult =
    TypeUtils.checkForAnsiIntervalOrNumericType(child)

  final override val nodePatterns: Seq[TreePattern] = Seq(SUM)

  private lazy val resultType = child.dataType match {
    case DecimalType.Fixed(precision, scale) =>
      DecimalType.bounded(precision + 10, scale)
    case _: IntegralType => LongType
    case it: YearMonthIntervalType => it
    case it: DayTimeIntervalType => it
    case _ => DoubleType
  }

  private lazy val sum = AttributeReference("sum", resultType)()

  private lazy val isEmpty = AttributeReference("isEmpty", BooleanType, nullable = false)()

  private lazy val zero = Literal.default(resultType)

  private def add(left: Expression, right: Expression): Expression = left.dataType match {
    case _: DecimalType => DecimalAddNoOverflowCheck(left, right, left.dataType)
    case _ => Add(left, right, evalContext)
  }

  override lazy val aggBufferAttributes = if (shouldTrackIsEmpty) {
    sum :: isEmpty :: Nil
  } else {
    sum :: Nil
  }

  override lazy val initialValues: Seq[Expression] =
    if (shouldTrackIsEmpty) {
      Seq(zero, Literal(true, BooleanType))
    } else {
      Seq(Literal(null, resultType))
    }

  override lazy val updateExpressions: Seq[Expression] = if (shouldTrackIsEmpty) {
    // If shouldTrackIsEmpty is true, the initial value of `sum` is 0. We need to keep `sum`
    // unchanged if the input is null, as SUM function ignores null input. The `sum` can only be
    // null if overflow happens under non-ansi mode.
    val sumExpr = if (child.nullable) {
      If(child.isNull, sum,
        add(sum, KnownNotNull(child).cast(resultType)))
    } else {
      add(sum, child.cast(resultType))
    }
    // The buffer becomes non-empty after seeing the first not-null input.
    val isEmptyExpr = if (child.nullable) {
      isEmpty && child.isNull
    } else {
      Literal(false, BooleanType)
    }
    Seq(sumExpr, isEmptyExpr)
  } else {
    // If shouldTrackIsEmpty is false, the initial value of `sum` is null, which indicates no value.
    // We need `coalesce(sum, zero)` to start summing values. And we need an outer `coalesce`
    // in case the input is nullable. The `sum` can only be null if there is no value, as
    // non-decimal type can produce overflowed value under non-ansi mode.
    if (child.nullable) {
      Seq(coalesce(add(coalesce(sum, zero), child.cast(resultType)),
        sum))
    } else {
      Seq(add(coalesce(sum, zero), child.cast(resultType)))
    }
  }

  /**
   * When shouldTrackIsEmpty is true:
   * If isEmpty is false and if sum is null, then it means we have had an overflow.
   *
   * update of the sum is as follows:
   * Check if either portion of the left.sum or right.sum has overflowed
   * If it has, then the sum value will remain null.
   * If it did not have overflow, then add the sum.left and sum.right
   *
   * isEmpty:  Set to false if either one of the left or right is set to false. This
   * means we have seen at least a value that was not null.
   */
  override lazy val mergeExpressions: Seq[Expression] = if (shouldTrackIsEmpty) {
    val bufferOverflow = !isEmpty.left && sum.left.isNull
    val inputOverflow = !isEmpty.right && sum.right.isNull
    Seq(
      If(
        bufferOverflow || inputOverflow,
        Literal.create(null, resultType),
        // If both the buffer and the input do not overflow, just add them, as they can't be
        // null. See the comments inside `updateExpressions`: `sum` can only be null if
        // overflow happens.
        add(KnownNotNull(sum.left), KnownNotNull(sum.right))),
      isEmpty.left && isEmpty.right)
  } else {
    Seq(coalesce(
      add(coalesce(sum.left, zero), sum.right),
      sum.left))
  }

  /**
   * If the isEmpty is true, then it means there were no values to begin with or all the values
   * were null, so the result will be null.
   * If the isEmpty is false, then if sum is null that means an overflow has happened.
   * So now, if ansi is enabled, then throw exception, if not then return null.
   * If sum is not null, then return the sum.
   */
  override lazy val evaluateExpression: Expression = {
    resultType match {
      case d: DecimalType =>
        val checkOverflowInSum =
          CheckOverflowInSum(sum, d, evalContext.evalMode != EvalMode.ANSI, getContextOrNull())
        If(isEmpty, Literal.create(null, resultType), checkOverflowInSum)
      case _ if shouldTrackIsEmpty =>
        If(isEmpty, Literal.create(null, resultType), sum)
      case _ => sum
    }
  }

  // The flag `evalMode` won't be shown in the `toString` or `toAggString` methods
  override def flatArguments: Iterator[Any] = Iterator(child)

  override def initQueryContext(): Option[QueryContext] =
    if (evalContext.evalMode == EvalMode.ANSI) {
      Some(origin.context)
    } else {
      None
    }

  override protected def withNewChildInternal(newChild: Expression): Expression =
    copy(child = newChild)
}

/**
 * An internal 128-bit variant of ANSI/TRY integral [[Sum]] used when pushing a
 * [[org.apache.spark.sql.catalyst.plans.logical.PartialAggregate]] below an inner join.
 *
 * It accumulates exact signed 128-bit sums in three fixed-width primitive buffer columns
 * `(lo: Long, hi: Long, isEmpty: Boolean)` representing `hi * 2^64 + unsigned(lo)` (range
 * `[-2^127, 2^127 - 1]`, keeping `HashAggregateExec` and `FastHashMap` eligibility).
 * Because 128-bit addition and multiplication by positive 64-bit join multiplicities are exact
 * across any grouping or merge order, intermediate partial sums or `sum * m` never trigger false
 * 64-bit overflows when positive and negative values cancel out, and unmatched rows dropped by
 * the join never throw. The 64-bit `Long` range check (`hi == (lo >> 63)`) runs once in
 * `evaluateExpression` after the join, throwing the exact ANSI `ARITHMETIC_OVERFLOW` error
 * (preserving `QueryContext`) or returning `null` in `TRY` mode.
 */
case class DeferredIntegralSum(
    child: Expression,
    evalContext: NumericEvalContext)
  extends DeclarativeAggregate
  with ExpectsInputTypes
  with UnaryLike[Expression]
  with SupportQueryContext {

  require(
    evalContext.evalMode == EvalMode.ANSI || evalContext.evalMode == EvalMode.TRY,
    s"DeferredIntegralSum requires ANSI or TRY eval mode, got ${evalContext.evalMode}")

  override def prettyName: String = "sum"

  override def nullable: Boolean = true

  override def dataType: DataType = LongType

  override def inputTypes: Seq[AbstractDataType] = Seq(IntegralType)

  private lazy val lo = AttributeReference("sumLo", LongType, nullable = false)()

  // Null only on 128-bit overflow, when the sum is outside [-2^127, 2^127 - 1].
  private lazy val hi = AttributeReference("sumHi", LongType, nullable = true)()

  private lazy val isEmpty = AttributeReference("isEmpty", BooleanType, nullable = false)()

  override lazy val aggBufferAttributes: Seq[AttributeReference] = lo :: hi :: isEmpty :: Nil

  override lazy val initialValues: Seq[Expression] =
    Seq(Literal(0L, LongType), Literal(0L, LongType), Literal(true, BooleanType))

  override lazy val updateExpressions: Seq[Expression] = {
    val x = if (child.nullable) KnownNotNull(child).cast(LongType) else child.cast(LongType)
    val xHi = ShiftRight(x, Literal(63))
    val (addedLo, addedHi) = DeferredIntegralSum.add128(lo, hi, x, xHi)
    if (child.nullable) {
      Seq(
        If(child.isNull, lo, addedLo),
        If(child.isNull, hi, addedHi),
        isEmpty && child.isNull)
    } else {
      Seq(addedLo, addedHi, Literal(false, BooleanType))
    }
  }

  override lazy val mergeExpressions: Seq[Expression] = {
    val (mergedLo, mergedHi) = DeferredIntegralSum.add128(lo.left, hi.left, lo.right, hi.right)
    Seq(mergedLo, mergedHi, isEmpty.left && isEmpty.right)
  }

  override lazy val evaluateExpression: Expression = {
    // Value fits in signed 64-bit Long iff hi is non-null and equals the sign extension of lo.
    val fitsInLong = hi.isNotNull && (hi === ShiftRight(lo, Literal(63)))
    val onOverflow = if (evalContext.evalMode == EvalMode.ANSI) {
      // Trigger the exact ANSI long-overflow error post-join only for surviving groups,
      // preserving this aggregate's QueryContext origin and tags.
      val err = CurrentOrigin.withOrigin(origin) {
        Add(Literal(Long.MaxValue), Literal(1L), evalContext)
      }
      err.copyTagsFrom(this)
      err
    } else {
      Literal.create(null, LongType)
    }
    If(isEmpty, Literal.create(null, LongType), If(fitsInLong, lo, onOverflow))
  }

  override def flatArguments: Iterator[Any] = Iterator(child)

  override def initQueryContext(): Option[QueryContext] =
    if (evalContext.evalMode == EvalMode.ANSI) Some(origin.context) else None

  override protected def withNewChildInternal(newChild: Expression): Expression =
    copy(child = newChild)
}

object DeferredIntegralSum {
  private val legacyEvalContext = NumericEvalContext(EvalMode.LEGACY)
  private val tryEvalContext = NumericEvalContext(EvalMode.TRY)

  /**
   * Exact signed 128-bit addition `(hi1, lo1) + (hi2, lo2)`, setting `hi = null` on 128-bit
   * overflow. When `hi1 < 0`, adds `carry` (0 or 1) before `hi2` so `(Long.MinValue, 1) + (-1, -1)`
   * does not spuriously underflow the intermediate 64-bit high-word sum.
   */
  private def add128(
      lo1: Expression,
      hi1: Expression,
      lo2: Expression,
      hi2: Expression): (Expression, Expression) = {
    val newLo = Add(lo1, lo2, legacyEvalContext)
    // Unsigned carry out of bit 63 of (lo1 + lo2): ((lo1 & lo2) | ((lo1 | lo2) & ~newLo)) >>> 63.
    val carry = ShiftRightUnsigned(
      BitwiseOr(
        BitwiseAnd(lo1, lo2),
        BitwiseAnd(BitwiseOr(lo1, lo2), BitwiseNot(newLo))),
      Literal(63))
    val newHi = If(
      LessThan(hi1, Literal(0L)),
      Add(Add(hi1, carry, tryEvalContext), hi2, tryEvalContext),
      Add(Add(hi1, hi2, tryEvalContext), carry, tryEvalContext))
    (newLo, newHi)
  }

  /**
   * Exact signed 128-bit `(hiBuf, loBuf)` multiplied by a non-null positive 64-bit `Long`
   * multiplicity `m >= 1`. Since `m >= 1`, `unsigned(m) == m`, so `UnsignedMultiplyHigh(loBuf, m)`
   * yields the exact unsigned high 64 bits `uMulHi in [0, m - 1]`. When `hiBuf < 0`,
   * `hiBuf * m + uMulHi` is rewritten as `(hiBuf + 1) * m + (uMulHi - m)` so neither intermediate
   * term can spuriously underflow `Long.MinValue` when the true 128-bit product fits.
   */
  private[aggregate] def scale128(
      loBuf: Expression,
      hiBuf: Expression,
      isEmptyBuf: Expression,
      m: Expression): Seq[Expression] = {
    val prodLo = Multiply(loBuf, m, legacyEvalContext)
    val uMulHi = UnsignedMultiplyHigh(loBuf, m)
    val prodHi = If(
      LessThan(hiBuf, Literal(0L)),
      Add(
        Multiply(Add(hiBuf, Literal(1L), legacyEvalContext), m, tryEvalContext),
        Subtract(uMulHi, m, legacyEvalContext),
        tryEvalContext),
      Add(Multiply(hiBuf, m, tryEvalContext), uMulHi, tryEvalContext))
    Seq(prodLo, prodHi, isEmptyBuf)
  }
}

/**
 * Internal expression computing the unsigned high 64 bits of the 128-bit product of two `Long`
 * values using Java 9+ `Math.multiplyHigh` (compatible with both Java 17 and Java 21 HotSpot
 * intrinsics), used by [[DeferredIntegralSum.scale128]].
 */
private[aggregate] case class UnsignedMultiplyHigh(left: Expression, right: Expression)
  extends BinaryExpression with ExpectsInputTypes {

  override def nullIntolerant: Boolean = true

  override def inputTypes: Seq[AbstractDataType] = Seq(LongType, LongType)

  override def dataType: DataType = LongType

  override protected def nullSafeEval(input1: Any, input2: Any): Any = {
    val x = input1.asInstanceOf[Long]
    val y = input2.asInstanceOf[Long]
    java.lang.Math.multiplyHigh(x, y) + ((x >> 63) & y) + ((y >> 63) & x)
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    defineCodeGen(ctx, ev, (x, y) =>
      s"java.lang.Math.multiplyHigh($x, $y) + ((($x) >> 63) & ($y)) + ((($y) >> 63) & ($x))")

  override protected def withNewChildrenInternal(
      newLeft: Expression,
      newRight: Expression): UnsignedMultiplyHigh =
    copy(left = newLeft, right = newRight)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns the sum calculated from values of a group and the result is null on overflow.",
  arguments = """
    Arguments:
      * expr - The expression to sum over the group.
        An expression that evaluates to a numeric or interval.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(col) FROM VALUES (5), (10), (15) AS tab(col);
       30
      > SELECT _FUNC_(col) FROM VALUES (NULL), (10), (15) AS tab(col);
       25
      > SELECT _FUNC_(col) FROM VALUES (NULL), (NULL) AS tab(col);
       NULL
      > SELECT _FUNC_(col) FROM VALUES (9223372036854775807L), (1L) AS tab(col);
       NULL
  """,
  since = "3.3.0",
  group = "agg_funcs")
// scalastyle:on line.size.limit
object TrySumExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    val numArgs = expressions.length
    if (numArgs == 1) {
      Sum(expressions.head, NumericEvalContext(EvalMode.TRY))
    } else {
      throw QueryCompilationErrors.wrongNumArgsError(funcName, Seq(1, 2), numArgs)
    }
  }
}
