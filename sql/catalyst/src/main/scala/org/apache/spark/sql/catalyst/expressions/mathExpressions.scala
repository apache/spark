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

import java.{lang => jl}
import java.util.HexFormat.fromHexDigit
import java.util.Locale

import org.apache.spark.QueryContext
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{ExpressionBuilder, FunctionRegistry, TypeCheckResult}
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.{DataTypeMismatch, TypeCheckSuccess}
import org.apache.spark.sql.catalyst.expressions.Cast._
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.catalyst.util.{MathUtils, NumberConverter, TypeUtils}
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.types.StringTypeWithCollation
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/**
 * A leaf expression specifically for math constants. Math constants expect no input.
 *
 * There is no code generation because they should get constant folded by the optimizer.
 *
 * @param c The math constant.
 * @param name The short name of the function
 */
abstract class LeafMathExpression(c: Double, name: String)
  extends LeafExpression with CodegenFallback with Serializable {

  override def dataType: DataType = DoubleType
  override def foldable: Boolean = true
  override def contextIndependentFoldable: Boolean = true
  override def nullable: Boolean = false
  override def toString: String = s"$name()"
  override def prettyName: String = name

  override def eval(input: InternalRow): Any = c
}

/**
 * A unary expression specifically for math functions. Math Functions expect a specific type of
 * input format, therefore these functions extend `ExpectsInputTypes`.
 *
 * @param f The math function.
 * @param name The short name of the function
 */
abstract class UnaryMathExpression(val f: Double => Double, name: String)
    extends UnaryExpression with ImplicitCastInputTypes with Serializable {
  override def nullIntolerant: Boolean = true

  override def inputTypes: Seq[AbstractDataType] = Seq(DoubleType)
  override def dataType: DataType = DoubleType
  override def contextIndependentFoldable: Boolean = child.contextIndependentFoldable
  override def nullable: Boolean = true
  override def toString: String = s"$prettyName($child)"
  override def prettyName: String = getTagValue(FunctionRegistry.FUNC_ALIAS).getOrElse(name)

  protected override def nullSafeEval(input: Any): Any = {
    f(input.asInstanceOf[Double])
  }

  // name of function in java.lang.Math
  def funcName: String = name.toLowerCase(Locale.ROOT)

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    defineCodeGen(ctx, ev, c => s"java.lang.Math.${funcName}($c)")
  }
}

/**
 * Mixin for math functions that call java.lang.StrictMath, or java.lang.Math when
 * `spark.sql.math.useStrictMath` is false. The flag is read when the expression is created, so the
 * interpreted function and the generated code agree.
 */
trait StrictMathFunction { self: Expression =>
  def useStrictMath: Boolean
  protected def mathClass: String = if (useStrictMath) "java.lang.StrictMath" else "java.lang.Math"
}

object StrictMathFunction {
  def useStrictMathDefault: Boolean = SQLConf.get.getConf(SQLConf.MATH_USE_STRICT_MATH)
}

abstract class UnaryLogExpression(f: Double => Double, name: String)
    extends UnaryMathExpression(f, name) with StrictMathFunction {

  override def contextIndependentFoldable: Boolean = child.contextIndependentFoldable

  override def nullable: Boolean = true

  // values less than or equal to yAsymptote eval to null in Hive, instead of NaN or -Infinity
  protected val yAsymptote: Double = 0.0

  protected override def nullSafeEval(input: Any): Any = {
    val d = input.asInstanceOf[Double]
    if (d <= yAsymptote) null else f(d)
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    nullSafeCodeGen(ctx, ev, c =>
      s"""
        if ($c <= $yAsymptote) {
          ${ev.isNull} = true;
        } else {
          ${ev.value} = $mathClass.${funcName}($c);
        }
      """
    )
  }
}

/**
 * A binary expression specifically for math functions that take two `Double`s as input and returns
 * a `Double`.
 *
 * @param f The math function.
 * @param name The short name of the function
 */
abstract class BinaryMathExpression(f: (Double, Double) => Double, name: String)
    extends BinaryExpression with ImplicitCastInputTypes with Serializable {
  override def nullIntolerant: Boolean = true

  override def inputTypes: Seq[DataType] = Seq(DoubleType, DoubleType)

  override def contextIndependentFoldable: Boolean = children.forall(_.contextIndependentFoldable)

  override def toString: String = s"$prettyName($left, $right)"

  override def prettyName: String = getTagValue(FunctionRegistry.FUNC_ALIAS).getOrElse(name)

  override def dataType: DataType = DoubleType

  protected override def nullSafeEval(input1: Any, input2: Any): Any = {
    f(input1.asInstanceOf[Double], input2.asInstanceOf[Double])
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    defineCodeGen(ctx, ev, (c1, c2) =>
      s"java.lang.Math.${name.toLowerCase(Locale.ROOT)}($c1, $c2)")
  }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
////////////////////////////////////////////////////////////////////////////////////////////////////
// Leaf math functions
////////////////////////////////////////////////////////////////////////////////////////////////////
////////////////////////////////////////////////////////////////////////////////////////////////////

/**
 * Euler's number. Note that there is no code generation because this is only
 * evaluated by the optimizer during constant folding.
 */
@ExpressionDescription(
  usage = "_FUNC_() - Returns Euler's number, e.",
  examples = """
    Examples:
      > SELECT _FUNC_();
       2.718281828459045
  """,
  since = "1.5.0",
  group = "math_funcs")
case class EulerNumber() extends LeafMathExpression(math.E, "E")

/**
 * Pi. Note that there is no code generation because this is only
 * evaluated by the optimizer during constant folding.
 */
@ExpressionDescription(
  usage = "_FUNC_() - Returns pi.",
  examples = """
    Examples:
      > SELECT _FUNC_();
       3.141592653589793
  """,
  since = "1.5.0",
  group = "math_funcs")
case class Pi() extends LeafMathExpression(math.Pi, "PI")

////////////////////////////////////////////////////////////////////////////////////////////////////
////////////////////////////////////////////////////////////////////////////////////////////////////
// Unary math functions
////////////////////////////////////////////////////////////////////////////////////////////////////
////////////////////////////////////////////////////////////////////////////////////////////////////

@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns the inverse cosine (a.k.a. arc cosine) of `expr`, as if computed by
      `java.lang.Math._FUNC_`.
  """,
  arguments = """
    Arguments:
      * expr - The expression to compute the inverse cosine of.
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(1);
       0.0
      > SELECT _FUNC_(2);
       NaN
  """,
  since = "1.4.0",
  group = "math_funcs")
case class Acos(child: Expression) extends UnaryMathExpression(math.acos, "ACOS") {
  override protected def withNewChildInternal(newChild: Expression): Acos = copy(child = newChild)
}

@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns the inverse sine (a.k.a. arc sine) the arc sin of `expr`,
      as if computed by `java.lang.Math._FUNC_`.
  """,
  arguments = """
    Arguments:
      * expr - The expression to compute the inverse sine of.
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(0);
       0.0
      > SELECT _FUNC_(2);
       NaN
  """,
  since = "1.4.0",
  group = "math_funcs")
case class Asin(child: Expression) extends UnaryMathExpression(math.asin, "ASIN") {
  override protected def withNewChildInternal(newChild: Expression): Asin = copy(child = newChild)
}

@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns the inverse tangent (a.k.a. arc tangent) of `expr`, as if computed by
      `java.lang.Math._FUNC_`
  """,
  arguments = """
    Arguments:
      * expr - The expression to compute the inverse tangent of.
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(0);
       0.0
  """,
  since = "1.4.0",
  group = "math_funcs")
case class Atan(child: Expression) extends UnaryMathExpression(math.atan, "ATAN") {
  override protected def withNewChildInternal(newChild: Expression): Atan = copy(child = newChild)
}

@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns the cube root of `expr`, as if computed by
      `java.lang.StrictMath._FUNC_`.
  """,
  arguments = """
    Arguments:
      * expr - The expression to compute the cube root of.
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(27.0);
       3.0
  """,
  since = "1.4.0",
  group = "math_funcs")
case class Cbrt(child: Expression, useStrictMath: Boolean = StrictMathFunction.useStrictMathDefault)
  extends UnaryMathExpression(if (useStrictMath) StrictMath.cbrt else Math.cbrt, "CBRT")
  with StrictMathFunction {
  def this(child: Expression) = this(child, StrictMathFunction.useStrictMathDefault)
  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    defineCodeGen(ctx, ev, c => s"$mathClass.cbrt($c)")
  }
  override protected def withNewChildInternal(newChild: Expression): Cbrt = copy(child = newChild)
}

case class Ceil(child: Expression, failOnError: Boolean = SQLConf.get.ansiEnabled)
  extends UnaryMathExpression(math.ceil, "CEIL") with SupportQueryContext {
  override def dataType: DataType = child.dataType match {
    case dt @ DecimalType.Fixed(_, 0) => dt
    case DecimalType.Fixed(precision, scale) =>
      DecimalType.bounded(precision - scale + 1, 0)
    case _ => LongType
  }

  override def initQueryContext(): Option[QueryContext] = {
    if (failOnError) Some(origin.context) else None
  }

  override def inputTypes: Seq[AbstractDataType] =
    Seq(TypeCollection(DoubleType, DecimalType, LongType))

  protected override def nullSafeEval(input: Any): Any = child.dataType match {
    case LongType => input.asInstanceOf[Long]
    case DoubleType if failOnError =>
      MathUtils.doubleToLong(f(input.asInstanceOf[Double]), getContextOrNull())
    case DoubleType => f(input.asInstanceOf[Double]).toLong
    case DecimalType.Fixed(_, _) => input.asInstanceOf[Decimal].ceil
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    child.dataType match {
      case DecimalType.Fixed(_, 0) => defineCodeGen(ctx, ev, c => s"$c")
      case DecimalType.Fixed(_, _) =>
        defineCodeGen(ctx, ev, c => s"$c.ceil()")
      case LongType => defineCodeGen(ctx, ev, c => s"$c")
      case DoubleType if failOnError =>
        val mathUtils = MathUtils.getClass.getCanonicalName.stripSuffix("$")
        defineCodeGen(ctx, ev, c =>
          s"$mathUtils.doubleToLong(java.lang.Math.$funcName($c), ${getContextOrNullCode(ctx)})")
      case _ => defineCodeGen(ctx, ev, c => s"(long)(java.lang.Math.${funcName}($c))")
    }
  }

  override protected def withNewChildInternal(newChild: Expression): Ceil = copy(child = newChild)
}

trait CeilFloorExpressionBuilderBase extends ExpressionBuilder {
  protected def buildWithOneParam(param: Expression): Expression
  protected def buildWithTwoParams(param1: Expression, param2: Expression): Expression

  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    val numArgs = expressions.length
    if (numArgs == 1) {
      buildWithOneParam(expressions.head)
    } else if (numArgs == 2) {
      val scale = expressions(1)
      if (!(scale.foldable && scale.dataType == IntegerType)) {
        throw QueryCompilationErrors.nonFoldableArgumentError(funcName, "scale", IntegerType)
      }
      if (scale.eval() == null) {
        throw QueryCompilationErrors.nonFoldableArgumentError(funcName, "scale", IntegerType)
      }
      buildWithTwoParams(expressions(0), scale)
    } else {
      throw QueryCompilationErrors.wrongNumArgsError(funcName, Seq(2), numArgs)
    }
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(expr[, scale]) - Returns the smallest number after rounding up that is not smaller than `expr`. An optional `scale` parameter can be specified to control the rounding behavior.",
  arguments = """
    Arguments:
      * expr - The expression to round up.
        An expression that evaluates to a numeric.
      * scale - The number of decimal places to round to.
        An expression that evaluates to an integer. Must be a constant.
        When `scale` is specified the result is a decimal, whatever the type of `expr`.
        When it is omitted the result is a long, or a decimal if `expr` is a decimal.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(-0.1);
       0
      > SELECT _FUNC_(5);
       5
      > SELECT _FUNC_(3.1411, 3);
       3.142
      > SELECT _FUNC_(3.1411, -3);
       1000
  """,
  since = "3.3.0",
  group = "math_funcs")
// scalastyle:on line.size.limit
object CeilExpressionBuilder extends CeilFloorExpressionBuilderBase {
  override protected def buildWithOneParam(param: Expression): Expression = Ceil(param)

  override protected def buildWithTwoParams(param1: Expression, param2: Expression): Expression =
    RoundCeil(param1, param2)
}

case class RoundCeil(child: Expression, scale: Expression)
  extends RoundBase(child, scale, BigDecimal.RoundingMode.CEILING, "ROUND_CEILING") {

  override def inputTypes: Seq[AbstractDataType] = Seq(DecimalType, IntegerType)

  override def nodeName: String = "ceil"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): RoundCeil =
    copy(child = newLeft, scale = newRight)
}

@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns the cosine of `expr`, as if computed by
      `java.lang.StrictMath._FUNC_`.
  """,
  arguments = """
    Arguments:
      * expr - angle in radians
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(0);
       1.0
  """,
  since = "1.4.0",
  group = "math_funcs")
case class Cos(child: Expression, useStrictMath: Boolean = StrictMathFunction.useStrictMathDefault)
  extends UnaryMathExpression(if (useStrictMath) StrictMath.cos else Math.cos, "COS")
  with StrictMathFunction {
  def this(child: Expression) = this(child, StrictMathFunction.useStrictMathDefault)
  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    defineCodeGen(ctx, ev, c => s"$mathClass.cos($c)")
  }
  override protected def withNewChildInternal(newChild: Expression): Cos = copy(child = newChild)
}

@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns the secant of `expr`, as if computed by
      `1/java.lang.StrictMath.cos`.
  """,
  arguments = """
    Arguments:
      * expr - angle in radians
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(0);
       1.0
  """,
  since = "3.3.0",
  group = "math_funcs")
case class Sec(child: Expression, useStrictMath: Boolean = StrictMathFunction.useStrictMathDefault)
  extends UnaryMathExpression(
    (x: Double) => 1 / (if (useStrictMath) StrictMath.cos(x) else Math.cos(x)), "SEC")
  with StrictMathFunction {
  def this(child: Expression) = this(child, StrictMathFunction.useStrictMathDefault)
  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    defineCodeGen(ctx, ev, c => s"${ev.value} = 1 / $mathClass.cos($c);")
  }
  override protected def withNewChildInternal(newChild: Expression): Sec = copy(child = newChild)
}

@ExpressionDescription(
  usage = """
      _FUNC_(expr) - Returns the hyperbolic cosine of `expr`, as if computed by
        `java.lang.Math._FUNC_`.
  """,
  arguments = """
    Arguments:
      * expr - hyperbolic angle
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(0);
       1.0
  """,
  since = "1.4.0",
  group = "math_funcs")
case class Cosh(child: Expression) extends UnaryMathExpression(math.cosh, "COSH") {
  override protected def withNewChildInternal(newChild: Expression): Cosh = copy(child = newChild)
}

@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns inverse hyperbolic cosine of `expr`.
  """,
  arguments = """
    Arguments:
      * expr - The expression to compute the inverse hyperbolic cosine of.
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(1);
       0.0
      > SELECT _FUNC_(0);
       NaN
  """,
  since = "3.0.0",
  group = "math_funcs")
case class Acosh(child: Expression,
    useStrictMath: Boolean = StrictMathFunction.useStrictMathDefault)
  // fdlibm e_acosh.c algorithm, shared with codegen via ExpressionImplUtils.acosh.
  extends UnaryMathExpression(
    (x: Double) => ExpressionImplUtils.acosh(x, useStrictMath), "ACOSH")
  with StrictMathFunction {
  def this(child: Expression) = this(child, StrictMathFunction.useStrictMathDefault)
  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val utils = classOf[ExpressionImplUtils].getName
    defineCodeGen(ctx, ev, c => s"$utils.acosh($c, $useStrictMath)")
  }
  override protected def withNewChildInternal(newChild: Expression): Acosh = copy(child = newChild)
}

/**
 * Convert a num from one base to another
 *
 * @param numExpr the number to be converted
 * @param fromBaseExpr from which base
 * @param toBaseExpr to which base
 */
@ExpressionDescription(
  usage = "_FUNC_(num, from_base, to_base) - Convert `num` from `from_base` to `to_base`.",
  arguments = """
    Arguments:
      * num - The number to convert.
        An expression that evaluates to a string.
      * from_base - The base the number is currently in.
        An expression that evaluates to an integer.
      * to_base - The base to convert the number to.
        An expression that evaluates to an integer.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('100', 2, 10);
       4
      > SELECT _FUNC_(-10, 16, -10);
       -16
  """,
  since = "1.5.0",
  group = "math_funcs")
case class Conv(
    numExpr: Expression,
    fromBaseExpr: Expression,
    toBaseExpr: Expression,
    ansiEnabled: Boolean = SQLConf.get.ansiEnabled)
  extends TernaryExpression
    with ImplicitCastInputTypes
    with SupportQueryContext {
  override def nullIntolerant: Boolean = true

  def this(numExpr: Expression, fromBaseExpr: Expression, toBaseExpr: Expression) =
    this(numExpr, fromBaseExpr, toBaseExpr, ansiEnabled = SQLConf.get.ansiEnabled)

  override def first: Expression = numExpr
  override def second: Expression = fromBaseExpr
  override def third: Expression = toBaseExpr
  override def inputTypes: Seq[AbstractDataType] =
    Seq(StringTypeWithCollation(supportsTrimCollation = true), IntegerType, IntegerType)
  override def dataType: DataType = first.dataType
  override def nullable: Boolean = true

  override def nullSafeEval(num: Any, fromBase: Any, toBase: Any): Any = {
    NumberConverter.convert(
      num.asInstanceOf[UTF8String].trim().getBytes,
      fromBase.asInstanceOf[Int],
      toBase.asInstanceOf[Int],
      ansiEnabled,
      getContextOrNull())
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val numconv = NumberConverter.getClass.getName.stripSuffix("$")
    val context = getContextOrNullCode(ctx, ansiEnabled)
    nullSafeCodeGen(ctx, ev, (num, from, to) =>
      s"""
       ${ev.value} = $numconv.convert($num.trim().getBytes(), $from, $to, $ansiEnabled, $context);
       if (${ev.value} == null) {
         ${ev.isNull} = true;
       }
       """
    )
  }

  override protected def withNewChildrenInternal(
      newFirst: Expression, newSecond: Expression, newThird: Expression): Expression =
    copy(numExpr = newFirst, fromBaseExpr = newSecond, toBaseExpr = newThird)

  override def initQueryContext(): Option[QueryContext] = if (ansiEnabled) {
    Some(origin.context)
  } else {
    None
  }
}

@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns e to the power of `expr`.",
  arguments = """
    Arguments:
      * expr - The exponent to raise e to.
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(0);
       1.0
  """,
  since = "1.4.0",
  group = "math_funcs")
case class Exp(child: Expression, useStrictMath: Boolean = StrictMathFunction.useStrictMathDefault)
  extends UnaryMathExpression(if (useStrictMath) StrictMath.exp else Math.exp, "EXP")
  with StrictMathFunction {
  def this(child: Expression) = this(child, StrictMathFunction.useStrictMathDefault)
  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    defineCodeGen(ctx, ev, c => s"$mathClass.exp($c)")
  }
  override protected def withNewChildInternal(newChild: Expression): Exp = copy(child = newChild)
}

@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns exp(`expr`) - 1.",
  arguments = """
    Arguments:
      * expr - The exponent used to compute exp(expr) - 1.
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(0);
       0.0
  """,
  since = "1.4.0",
  group = "math_funcs")
case class Expm1(child: Expression,
    useStrictMath: Boolean = StrictMathFunction.useStrictMathDefault)
  extends UnaryMathExpression(if (useStrictMath) StrictMath.expm1 else Math.expm1, "EXPM1")
  with StrictMathFunction {
  def this(child: Expression) = this(child, StrictMathFunction.useStrictMathDefault)
  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    defineCodeGen(ctx, ev, c => s"$mathClass.expm1($c)")
  }
  override protected def withNewChildInternal(newChild: Expression): Expm1 = copy(child = newChild)
}

case class Floor(child: Expression, failOnError: Boolean = SQLConf.get.ansiEnabled)
  extends UnaryMathExpression(math.floor, "FLOOR") with SupportQueryContext {
  override def dataType: DataType = child.dataType match {
    case dt @ DecimalType.Fixed(_, 0) => dt
    case DecimalType.Fixed(precision, scale) =>
      DecimalType.bounded(precision - scale + 1, 0)
    case _ => LongType
  }

  override def initQueryContext(): Option[QueryContext] = {
    if (failOnError) Some(origin.context) else None
  }

  override def inputTypes: Seq[AbstractDataType] =
    Seq(TypeCollection(DoubleType, DecimalType, LongType))

  protected override def nullSafeEval(input: Any): Any = child.dataType match {
    case LongType => input.asInstanceOf[Long]
    case DoubleType if failOnError =>
      MathUtils.doubleToLong(f(input.asInstanceOf[Double]), getContextOrNull())
    case DoubleType => f(input.asInstanceOf[Double]).toLong
    case DecimalType.Fixed(_, _) => input.asInstanceOf[Decimal].floor
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    child.dataType match {
      case DecimalType.Fixed(_, 0) => defineCodeGen(ctx, ev, c => s"$c")
      case DecimalType.Fixed(_, _) =>
        defineCodeGen(ctx, ev, c => s"$c.floor()")
      case LongType => defineCodeGen(ctx, ev, c => s"$c")
      case DoubleType if failOnError =>
        val mathUtils = MathUtils.getClass.getCanonicalName.stripSuffix("$")
        defineCodeGen(ctx, ev, c =>
          s"$mathUtils.doubleToLong(java.lang.Math.$funcName($c), ${getContextOrNullCode(ctx)})")
      case _ => defineCodeGen(ctx, ev, c => s"(long)(java.lang.Math.${funcName}($c))")
    }
  }
  override protected def withNewChildInternal(newChild: Expression): Floor =
    copy(child = newChild)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = " _FUNC_(expr[, scale]) - Returns the largest number after rounding down that is not greater than `expr`. An optional `scale` parameter can be specified to control the rounding behavior.",
  arguments = """
    Arguments:
      * expr - The expression to round down.
        An expression that evaluates to a numeric.
      * scale - The number of decimal places to round to.
        An expression that evaluates to an integer. Must be a constant.
        When `scale` is specified the result is a decimal, whatever the type of `expr`.
        When it is omitted the result is a long, or a decimal if `expr` is a decimal.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(-0.1);
       -1
      > SELECT _FUNC_(5);
       5
      > SELECT _FUNC_(3.1411, 3);
       3.141
      > SELECT _FUNC_(3.1411, -3);
       0
  """,
  since = "3.3.0",
  group = "math_funcs")
// scalastyle:on line.size.limit
object FloorExpressionBuilder extends CeilFloorExpressionBuilderBase {
  override protected def buildWithOneParam(param: Expression): Expression = Floor(param)

  override protected def buildWithTwoParams(param1: Expression, param2: Expression): Expression =
    RoundFloor(param1, param2)
}

case class RoundFloor(child: Expression, scale: Expression)
  extends RoundBase(child, scale, BigDecimal.RoundingMode.FLOOR, "ROUND_FLOOR") {

  override def inputTypes: Seq[AbstractDataType] = Seq(DecimalType, IntegerType)

  override def nodeName: String = "floor"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): RoundFloor =
    copy(child = newLeft, scale = newRight)
}

/**
 * The FLOOR or CEILING of a decimal to fewer fraction digits, with which type coercion compares
 * decimals exactly (see `DecimalPrecisionTypeCoercion`). It renders as `floor` or `ceil`. For a
 * decimal input and a non-negative literal scale below the input's, its result type is
 * DECIMAL(38, scale): a common type that rounds an operand always has 38 digits, so this is the
 * type of every comparison that uses the bound, which then needs no cast of it. When its result
 * type holds every rounded value, it is NULL only for a NULL input, so it is as nullable as its
 * input: unlike `floor` and `ceil`, whose nullability users see.
 */
case class ExactDecimalBound(child: Expression, scale: Expression, ceiling: Boolean)
  extends RoundBase(
    child,
    scale,
    if (ceiling) BigDecimal.RoundingMode.CEILING else BigDecimal.RoundingMode.FLOOR,
    if (ceiling) "ROUND_CEILING" else "ROUND_FLOOR") {

  override def inputTypes: Seq[AbstractDataType] = Seq(DecimalType, IntegerType)

  override def nodeName: String = if (ceiling) "ceil" else "floor"

  override def flatArguments: Iterator[Any] = Iterator(child, scale)

  override protected def roundedDataType: DataType = (child.dataType, scale) match {
    case (DecimalType.Fixed(_, s), Literal(target: Int, IntegerType))
        if target >= 0 && target < s =>
      DecimalType(DecimalType.MAX_PRECISION, target)
    case _ => super.roundedDataType
  }

  override def nullable: Boolean = (child.dataType, scale) match {
    case (DecimalType.Fixed(p, s), Literal(target: Int, IntegerType))
        if target >= 0 && target < s && p - s + 1 + target <= DecimalType.MAX_PRECISION =>
      child.nullable
    case _ => true
  }

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): ExactDecimalBound =
    copy(child = newLeft, scale = newRight)
}

object Factorial {

  def factorial(n: Int): Long = {
    if (n < factorials.length) factorials(n) else Long.MaxValue
  }

  private val factorials: Array[Long] = Array[Long](
    1,
    1,
    2,
    6,
    24,
    120,
    720,
    5040,
    40320,
    362880,
    3628800,
    39916800,
    479001600,
    6227020800L,
    87178291200L,
    1307674368000L,
    20922789888000L,
    355687428096000L,
    6402373705728000L,
    121645100408832000L,
    2432902008176640000L
  )
}

@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns the factorial of `expr`. `expr` is [0..20]. Otherwise, null.",
  arguments = """
    Arguments:
      * expr - The integer between 0 and 20 to compute the factorial of.
        An expression that evaluates to an integer.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(5);
       120
  """,
  since = "1.5.0",
  group = "math_funcs")
case class Factorial(child: Expression)
  extends UnaryExpression with ImplicitCastInputTypes {
  override def nullIntolerant: Boolean = true

  override def inputTypes: Seq[DataType] = Seq(IntegerType)

  override def dataType: DataType = LongType

  // If the value not in the range of [0, 20], it still will be null, so set it to be true here.
  override def nullable: Boolean = true

  protected override def nullSafeEval(input: Any): Any = {
    val value = input.asInstanceOf[jl.Integer]
    if (value > 20 || value < 0) {
      null
    } else {
      Factorial.factorial(value)
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    nullSafeCodeGen(ctx, ev, eval => {
      s"""
        if ($eval > 20 || $eval < 0) {
          ${ev.isNull} = true;
        } else {
          ${ev.value} =
            org.apache.spark.sql.catalyst.expressions.Factorial.factorial($eval);
        }
      """
    })
  }

  override protected def withNewChildInternal(newChild: Expression): Factorial =
    copy(child = newChild)
}

@ExpressionDescription(
  usage = "_FUNC_(expr1, expr2) - Returns the greatest common divisor of `expr1` and `expr2`.",
  arguments = """
    Arguments:
      * expr1 - The first value. An expression that evaluates to an integral number.
      * expr2 - The second value. An expression that evaluates to an integral number.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(24, 36);
       12
      > SELECT _FUNC_(-24, 36);
       12
      > SELECT _FUNC_(0, 0);
       0
  """,
  since = "4.5.0",
  group = "math_funcs")
case class Gcd(
    left: Expression,
    right: Expression,
    ansiEnabled: Boolean = SQLConf.get.ansiEnabled)
  extends BinaryExpression with ImplicitCastInputTypes with SupportQueryContext {
  override def nullIntolerant: Boolean = true

  def this(left: Expression, right: Expression) =
    this(left, right, ansiEnabled = SQLConf.get.ansiEnabled)

  // Not LongType: an implicit cast would silently truncate a fractional argument.
  override def inputTypes: Seq[AbstractDataType] = Seq(IntegralType, IntegralType)

  override def dataType: DataType = LongType

  // Overflow yields null in non-ANSI mode.
  override def nullable: Boolean = true

  override def initQueryContext(): Option[QueryContext] = if (ansiEnabled) {
    Some(origin.context)
  } else {
    None
  }

  protected override def nullSafeEval(left: Any, right: Any): Any = {
    MathUtils.gcd(
      left.asInstanceOf[Number].longValue, right.asInstanceOf[Number].longValue, ansiEnabled,
      getContextOrNull())
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val errorContext = getContextOrNullCode(ctx, ansiEnabled)
    val result = ctx.freshName("gcd")
    nullSafeCodeGen(ctx, ev, (leftValue, rightValue) => {
      s"""
        java.lang.Long $result = org.apache.spark.sql.catalyst.util.MathUtils.gcd(
          (long) $leftValue, (long) $rightValue, $ansiEnabled, $errorContext);
        if ($result == null) {
          ${ev.isNull} = true;
        } else {
          ${ev.value} = $result;
        }
      """
    })
  }

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): Gcd = copy(left = newLeft, right = newRight)
}

@ExpressionDescription(
  usage = "_FUNC_(expr1, expr2) - Returns the least common multiple of `expr1` and `expr2`.",
  arguments = """
    Arguments:
      * expr1 - The first value. An expression that evaluates to an integral number.
      * expr2 - The second value. An expression that evaluates to an integral number.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(4, 6);
       12
      > SELECT _FUNC_(-4, 6);
       12
      > SELECT _FUNC_(0, 5);
       0
  """,
  since = "4.5.0",
  group = "math_funcs")
case class Lcm(
    left: Expression,
    right: Expression,
    ansiEnabled: Boolean = SQLConf.get.ansiEnabled)
  extends BinaryExpression with ImplicitCastInputTypes with SupportQueryContext {
  override def nullIntolerant: Boolean = true

  def this(left: Expression, right: Expression) =
    this(left, right, ansiEnabled = SQLConf.get.ansiEnabled)

  // Not LongType: an implicit cast would silently truncate a fractional argument.
  override def inputTypes: Seq[AbstractDataType] = Seq(IntegralType, IntegralType)

  override def dataType: DataType = LongType

  // Overflow yields null in non-ANSI mode.
  override def nullable: Boolean = true

  override def initQueryContext(): Option[QueryContext] = if (ansiEnabled) {
    Some(origin.context)
  } else {
    None
  }

  protected override def nullSafeEval(left: Any, right: Any): Any = {
    MathUtils.lcm(
      left.asInstanceOf[Number].longValue, right.asInstanceOf[Number].longValue, ansiEnabled,
      getContextOrNull())
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val errorContext = getContextOrNullCode(ctx, ansiEnabled)
    val result = ctx.freshName("lcm")
    nullSafeCodeGen(ctx, ev, (leftValue, rightValue) => {
      s"""
        java.lang.Long $result = org.apache.spark.sql.catalyst.util.MathUtils.lcm(
          (long) $leftValue, (long) $rightValue, $ansiEnabled, $errorContext);
        if ($result == null) {
          ${ev.isNull} = true;
        } else {
          ${ev.value} = $result;
        }
      """
    })
  }

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): Lcm = copy(left = newLeft, right = newRight)
}

@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns the natural logarithm (base e) of `expr`.",
  arguments = """
    Arguments:
      * expr - The expression to compute the natural logarithm of.
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(1);
       0.0
  """,
  since = "1.4.0",
  group = "math_funcs")
case class Log(child: Expression, useStrictMath: Boolean = StrictMathFunction.useStrictMathDefault)
  extends UnaryLogExpression(if (useStrictMath) StrictMath.log else Math.log, "LOG")
  with StrictMathFunction {
  def this(child: Expression) = this(child, StrictMathFunction.useStrictMathDefault)
  override def prettyName: String = getTagValue(FunctionRegistry.FUNC_ALIAS).getOrElse("ln")
  override protected def withNewChildInternal(newChild: Expression): Log = copy(child = newChild)
}

@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns the logarithm of `expr` with base 2.",
  arguments = """
    Arguments:
      * expr - The expression to compute the base-2 logarithm of.
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(2);
       1.0
  """,
  since = "1.4.0",
  group = "math_funcs")
case class Log2(child: Expression, useStrictMath: Boolean = StrictMathFunction.useStrictMathDefault)
  extends UnaryLogExpression(
    if (useStrictMath) (x: Double) => StrictMath.log(x) / StrictMath.log(2)
    else (x: Double) => Math.log(x) / Math.log(2), "LOG2")
  with StrictMathFunction {
  def this(child: Expression) = this(child, StrictMathFunction.useStrictMathDefault)
  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    nullSafeCodeGen(ctx, ev, c =>
      s"""
        if ($c <= $yAsymptote) {
          ${ev.isNull} = true;
        } else {
          ${ev.value} = $mathClass.log($c) / $mathClass.log(2);
        }
      """
    )
  }
  override protected def withNewChildInternal(newChild: Expression): Log2 = copy(child = newChild)
}

@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns the logarithm of `expr` with base 10.",
  arguments = """
    Arguments:
      * expr - The expression to compute the base-10 logarithm of.
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(10);
       1.0
  """,
  since = "1.4.0",
  group = "math_funcs")
case class Log10(child: Expression,
    useStrictMath: Boolean = StrictMathFunction.useStrictMathDefault)
  extends UnaryLogExpression(if (useStrictMath) StrictMath.log10 else Math.log10, "LOG10")
  with StrictMathFunction {
  def this(child: Expression) = this(child, StrictMathFunction.useStrictMathDefault)
  override protected def withNewChildInternal(newChild: Expression): Log10 = copy(child = newChild)
}

@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns log(1 + `expr`).",
  arguments = """
    Arguments:
      * expr - The expression used to compute log(1 + expr).
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(0);
       0.0
  """,
  since = "1.4.0",
  group = "math_funcs")
case class Log1p(child: Expression,
    useStrictMath: Boolean = StrictMathFunction.useStrictMathDefault)
  extends UnaryLogExpression(if (useStrictMath) StrictMath.log1p else Math.log1p, "LOG1P")
  with StrictMathFunction {
  def this(child: Expression) = this(child, StrictMathFunction.useStrictMathDefault)
  protected override val yAsymptote: Double = -1.0
  override protected def withNewChildInternal(newChild: Expression): Log1p = copy(child = newChild)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns the double value that is closest in value to the argument and is equal to a mathematical integer.",
  arguments = """
    Arguments:
      * expr - The value to round to the closest mathematical integer.
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(12.3456);
       12.0
  """,
  since = "1.4.0",
  group = "math_funcs")
// scalastyle:on line.size.limit
case class Rint(child: Expression) extends UnaryMathExpression(MathUtils.rint, "ROUND") {
  override def funcName: String = "rint"
  override def prettyName: String = getTagValue(FunctionRegistry.FUNC_ALIAS).getOrElse("rint")

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val mathUtils = MathUtils.getClass.getCanonicalName.stripSuffix("$")
    defineCodeGen(ctx, ev, c => s"$mathUtils.rint($c)")
  }

  override protected def withNewChildInternal(newChild: Expression): Rint = copy(child = newChild)
}

@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns -1.0, 0.0 or 1.0 as `expr` is negative, 0 or positive.",
  arguments = """
    Arguments:
      * expr - The expression whose sign is returned.
        An expression that evaluates to a double or interval.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(40);
       1.0
      > SELECT _FUNC_(INTERVAL -'100' YEAR);
       -1.0
  """,
  since = "1.4.0",
  group = "math_funcs")
case class Signum(child: Expression) extends UnaryMathExpression(math.signum, "SIGNUM") {
  override def inputTypes: Seq[AbstractDataType] =
    Seq(TypeCollection(DoubleType, YearMonthIntervalType, DayTimeIntervalType))
  protected override def nullSafeEval(input: Any): Any = {
    f(input.asInstanceOf[Number].doubleValue())
  }
  override protected def withNewChildInternal(newChild: Expression): Signum = copy(child = newChild)
}

@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns the sine of `expr`, as if computed by `java.lang.StrictMath._FUNC_`.
  """,
  arguments = """
    Arguments:
      * expr - angle in radians
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(0);
       0.0
  """,
  since = "1.4.0",
  group = "math_funcs")
case class Sin(child: Expression, useStrictMath: Boolean = StrictMathFunction.useStrictMathDefault)
  extends UnaryMathExpression(if (useStrictMath) StrictMath.sin else Math.sin, "SIN")
  with StrictMathFunction {
  def this(child: Expression) = this(child, StrictMathFunction.useStrictMathDefault)
  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    defineCodeGen(ctx, ev, c => s"$mathClass.sin($c)")
  }
  override protected def withNewChildInternal(newChild: Expression): Sin = copy(child = newChild)
}

@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns the cosecant of `expr`, as if computed by
      `1/java.lang.StrictMath.sin`.
  """,
  arguments = """
    Arguments:
      * expr - angle in radians
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(1);
       1.1883951057781212
  """,
  since = "3.3.0",
  group = "math_funcs")
case class Csc(child: Expression, useStrictMath: Boolean = StrictMathFunction.useStrictMathDefault)
  extends UnaryMathExpression(
    (x: Double) => 1 / (if (useStrictMath) StrictMath.sin(x) else Math.sin(x)), "CSC")
  with StrictMathFunction {
  def this(child: Expression) = this(child, StrictMathFunction.useStrictMathDefault)
  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    defineCodeGen(ctx, ev, c => s"${ev.value} = 1 / $mathClass.sin($c);")
  }
  override protected def withNewChildInternal(newChild: Expression): Csc = copy(child = newChild)
}

@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns hyperbolic sine of `expr`, as if computed by `java.lang.Math._FUNC_`.
  """,
  arguments = """
    Arguments:
      * expr - hyperbolic angle
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(0);
       0.0
  """,
  since = "1.4.0",
  group = "math_funcs")
case class Sinh(child: Expression) extends UnaryMathExpression(math.sinh, "SINH") {
  override protected def withNewChildInternal(newChild: Expression): Sinh = copy(child = newChild)
}

@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns inverse hyperbolic sine of `expr`.
  """,
  arguments = """
    Arguments:
      * expr - The expression to compute the inverse hyperbolic sine of.
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(0);
       0.0
  """,
  since = "3.0.0",
  group = "math_funcs")
case class Asinh(child: Expression,
    useStrictMath: Boolean = StrictMathFunction.useStrictMathDefault)
  // fdlibm s_asinh.c algorithm, shared with codegen via ExpressionImplUtils.asinh.
  extends UnaryMathExpression(
    (x: Double) => ExpressionImplUtils.asinh(x, useStrictMath), "ASINH")
  with StrictMathFunction {
  def this(child: Expression) = this(child, StrictMathFunction.useStrictMathDefault)
  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val utils = classOf[ExpressionImplUtils].getName
    defineCodeGen(ctx, ev, c => s"$utils.asinh($c, $useStrictMath)")
  }
  override protected def withNewChildInternal(newChild: Expression): Asinh = copy(child = newChild)
}

@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns the square root of `expr`.",
  arguments = """
    Arguments:
      * expr - The expression to compute the square root of.
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(4);
       2.0
  """,
  since = "1.1.1",
  group = "math_funcs")
case class Sqrt(child: Expression) extends UnaryMathExpression(math.sqrt, "SQRT") {
  override protected def withNewChildInternal(newChild: Expression): Sqrt = copy(child = newChild)
}

@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns the tangent of `expr`, as if computed by
      `java.lang.StrictMath._FUNC_`.
  """,
  arguments = """
    Arguments:
      * expr - angle in radians
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(0);
       0.0
  """,
  since = "1.4.0",
  group = "math_funcs")
case class Tan(child: Expression, useStrictMath: Boolean = StrictMathFunction.useStrictMathDefault)
  extends UnaryMathExpression(if (useStrictMath) StrictMath.tan else Math.tan, "TAN")
  with StrictMathFunction {
  def this(child: Expression) = this(child, StrictMathFunction.useStrictMathDefault)
  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    defineCodeGen(ctx, ev, c => s"$mathClass.tan($c)")
  }
  override protected def withNewChildInternal(newChild: Expression): Tan = copy(child = newChild)
}

@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns the cotangent of `expr`, as if computed by
      `1/java.lang.StrictMath.tan`.
  """,
  arguments = """
    Arguments:
      * expr - angle in radians
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(1);
       0.6420926159343306
  """,
  since = "2.3.0",
  group = "math_funcs")
case class Cot(child: Expression, useStrictMath: Boolean = StrictMathFunction.useStrictMathDefault)
  extends UnaryMathExpression(
    (x: Double) => 1 / (if (useStrictMath) StrictMath.tan(x) else Math.tan(x)), "COT")
  with StrictMathFunction {
  def this(child: Expression) = this(child, StrictMathFunction.useStrictMathDefault)
  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    defineCodeGen(ctx, ev, c => s"${ev.value} = 1 / $mathClass.tan($c);")
  }
  override protected def withNewChildInternal(newChild: Expression): Cot = copy(child = newChild)
}

@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns the hyperbolic tangent of `expr`, as if computed by
      `java.lang.StrictMath._FUNC_`.
  """,
  arguments = """
    Arguments:
      * expr - hyperbolic angle
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(0);
       0.0
  """,
  since = "1.4.0",
  group = "math_funcs")
case class Tanh(child: Expression, useStrictMath: Boolean = StrictMathFunction.useStrictMathDefault)
  extends UnaryMathExpression(if (useStrictMath) StrictMath.tanh else Math.tanh, "TANH")
  with StrictMathFunction {
  def this(child: Expression) = this(child, StrictMathFunction.useStrictMathDefault)
  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    defineCodeGen(ctx, ev, c => s"$mathClass.tanh($c)")
  }
  override protected def withNewChildInternal(newChild: Expression): Tanh = copy(child = newChild)
}

@ExpressionDescription(
  usage = """
    _FUNC_(expr) - Returns inverse hyperbolic tangent of `expr`.
  """,
  arguments = """
    Arguments:
      * expr - The expression to compute the inverse hyperbolic tangent of.
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(0);
       0.0
      > SELECT _FUNC_(2);
       NaN
  """,
  since = "3.0.0",
  group = "math_funcs")
case class Atanh(child: Expression,
    useStrictMath: Boolean = StrictMathFunction.useStrictMathDefault)
  // SPARK-28519: more accurate express for 1/2 * ln((1 + x) / (1 - x))
  extends UnaryMathExpression(
    if (useStrictMath) (x: Double) => 0.5 * (StrictMath.log1p(x) - StrictMath.log1p(-x))
    else (x: Double) => 0.5 * (Math.log1p(x) - Math.log1p(-x)), "ATANH")
  with StrictMathFunction {
  def this(child: Expression) = this(child, StrictMathFunction.useStrictMathDefault)
  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    defineCodeGen(ctx, ev, c => s"0.5 * ($mathClass.log1p($c) - $mathClass.log1p(- $c))")
  }
  override protected def withNewChildInternal(newChild: Expression): Atanh = copy(child = newChild)
}

@ExpressionDescription(
  usage = "_FUNC_(expr) - Converts radians to degrees.",
  arguments = """
    Arguments:
      * expr - angle in radians
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(3.141592653589793);
       180.0
  """,
  since = "1.4.0",
  group = "math_funcs")
case class ToDegrees(child: Expression) extends UnaryMathExpression(math.toDegrees, "DEGREES") {
  override def funcName: String = "toDegrees"
  override protected def withNewChildInternal(newChild: Expression): ToDegrees =
    copy(child = newChild)
}

@ExpressionDescription(
  usage = "_FUNC_(expr) - Converts degrees to radians.",
  arguments = """
    Arguments:
      * expr - angle in degrees
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(180);
       3.141592653589793
  """,
  since = "1.4.0",
  group = "math_funcs")
case class ToRadians(child: Expression) extends UnaryMathExpression(math.toRadians, "RADIANS") {
  override def funcName: String = "toRadians"
  override protected def withNewChildInternal(newChild: Expression): ToRadians =
    copy(child = newChild)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns the string representation of the long value `expr` represented in binary.",
  arguments = """
    Arguments:
      * expr - The long value to represent in binary.
        An expression that evaluates to a long.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(13);
       1101
      > SELECT _FUNC_(-13);
       1111111111111111111111111111111111111111111111111111111111110011
      > SELECT _FUNC_(13.3);
       1101
  """,
  since = "1.5.0",
  group = "math_funcs")
// scalastyle:on line.size.limit
case class Bin(child: Expression)
  extends UnaryExpression
  with ImplicitCastInputTypes
  with Serializable
  with DefaultStringProducingExpression {
  override def nullIntolerant: Boolean = true
  override def inputTypes: Seq[DataType] = Seq(LongType)
  override def contextIndependentFoldable: Boolean = child.contextIndependentFoldable

  protected override def nullSafeEval(input: Any): Any =
    UTF8String.toBinaryString(input.asInstanceOf[Long])

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    defineCodeGen(ctx, ev, c => s"UTF8String.toBinaryString($c)")
  }

  override protected def withNewChildInternal(newChild: Expression): Bin = copy(child = newChild)
}

object Hex {
  private final val hexDigits =
    Array[Byte]('0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'A', 'B', 'C', 'D', 'E', 'F')

  // lookup table to translate '0' -> 0 ... 'F'/'f' -> 15
  val unhexDigits = {
    val array = Array.fill[Byte](128)(-1)
    (0 to 9).foreach(i => array('0' + i) = i.toByte)
    (0 to 5).foreach(i => array('A' + i) = (i + 10).toByte)
    (0 to 5).foreach(i => array('a' + i) = (i + 10).toByte)
    array
  }

  def hex(bytes: Array[Byte]): UTF8String = {
    val length = bytes.length
    if (length == 0) {
      return UTF8String.EMPTY_UTF8
    }
    val targetLength = length * 2L
    if (targetLength > Int.MaxValue) {
      throw QueryExecutionErrors.tooManyArrayElementsError(targetLength, Int.MaxValue)
    }
    val value = new Array[Byte](targetLength.toInt)
    var i = 0
    while (i < length) {
      value(i * 2) = hexDigits((bytes(i) & 0xF0) >> 4)
      value(i * 2 + 1) = hexDigits(bytes(i) & 0x0F)
      i += 1
    }
    UTF8String.fromBytes(value)
  }

  def hex(num: Long): UTF8String = {
    val zeros = jl.Long.numberOfLeadingZeros(num)
    if (zeros == jl.Long.SIZE) return UTF8String.ZERO_UTF8
    val len = (jl.Long.SIZE - zeros + 3) / 4
    var numBuf = num
    val value = new Array[Byte](len)
    var i = len - 1
    while (i >= 0) {
      value(i) = hexDigits((numBuf & 0xF).toInt)
      numBuf >>>= 4
      i -= 1
    }
    UTF8String.fromBytes(value)
  }

  def unhex(bytes: Array[Byte]): Array[Byte] = {
    val length = bytes.length
    if (length == 0) {
      return Array.emptyByteArray
    }
    if ((length & 0x1) != 0) {
      // while length of bytes is odd, loop from the end to beginning w/o the head
      val result = new Array[Byte](length / 2  + 1)
      var i = result.length - 1
      while (i > 0) {
        result(i) = ((fromHexDigit(bytes(i * 2 - 1)) << 4) | fromHexDigit(bytes(i * 2))).toByte
        i -= 1
      }
      // add it 'tailing' head
      result(0) = fromHexDigit(bytes(0)).toByte
      result
    } else {
      val result = new Array[Byte](length / 2)
      var i = 0
      while (i < result.length) {
        result(i) = ((fromHexDigit(bytes(2 * i)) << 4) | fromHexDigit(bytes(2 * i + 1))).toByte
        i += 1
      }
      result
    }
  }

  def unhex(str: String): Array[Byte] = unhex(str.getBytes())
}

/**
 * If the argument is an INT or binary, hex returns the number as a STRING in hexadecimal format.
 * Otherwise if the number is a STRING, it converts each character into its hex representation
 * and returns the resulting STRING. Negative numbers would be treated as two's complement.
 */
@ExpressionDescription(
  usage = "_FUNC_(expr) - Converts `expr` to hexadecimal.",
  arguments = """
    Arguments:
      * expr - The expression to convert to hexadecimal.
        An expression that evaluates to a long, binary, or string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(17);
       11
      > SELECT _FUNC_('Spark SQL');
       537061726B2053514C
  """,
  since = "1.5.0",
  group = "math_funcs")
case class Hex(child: Expression)
  extends UnaryExpression
  with ImplicitCastInputTypes
  with DefaultStringProducingExpression {
  override def nullIntolerant: Boolean = true

  override def inputTypes: Seq[AbstractDataType] =
    Seq(TypeCollection(LongType, BinaryType, StringTypeWithCollation(supportsTrimCollation = true)))

  override def dataType: DataType = child.dataType match {
    // After ImplicitTypeCasts, a CHAR/VARCHAR input is STRING. Keep collation from the
    // promoted child rather than DefaultStringProducingExpression's UTF8_BINARY StringType.
    case st: StringType => st
    case _ => super.dataType
  }

  override def contextIndependentFoldable: Boolean = child.contextIndependentFoldable

  protected override def nullSafeEval(num: Any): Any = child.dataType match {
    case LongType => Hex.hex(num.asInstanceOf[Long])
    case BinaryType => Hex.hex(num.asInstanceOf[Array[Byte]])
    case _: StringType => Hex.hex(num.asInstanceOf[UTF8String].getBytes)
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    nullSafeCodeGen(ctx, ev, (c) => {
      val hex = Hex.getClass.getName.stripSuffix("$")
      s"${ev.value} = " + (child.dataType match {
        case _: StringType => s"""$hex.hex($c.getBytes());"""
        case _ => s"""$hex.hex($c);"""
      })
    })
  }

  override protected def withNewChildInternal(newChild: Expression): Hex = copy(child = newChild)
}

/**
 * Performs the inverse operation of HEX.
 * Resulting characters are returned as a byte array.
 */
@ExpressionDescription(
  usage = "_FUNC_(expr) - Converts hexadecimal `expr` to binary.",
  arguments = """
    Arguments:
      * expr - The hexadecimal expression to convert to binary.
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT decode(_FUNC_('537061726B2053514C'), 'UTF-8');
       Spark SQL
  """,
  since = "1.5.0",
  group = "math_funcs")
case class Unhex(child: Expression, failOnError: Boolean = false)
  extends UnaryExpression with ImplicitCastInputTypes {
  override def nullIntolerant: Boolean = true
  override def contextIndependentFoldable: Boolean = child.contextIndependentFoldable

  def this(expr: Expression) = this(expr, false)

  override def inputTypes: Seq[AbstractDataType] =
    Seq(StringTypeWithCollation(supportsTrimCollation = true))

  override def nullable: Boolean = true
  override def dataType: DataType = BinaryType

  protected override def nullSafeEval(num: Any): Any = {
    try {
      Hex.unhex(num.asInstanceOf[UTF8String].getBytes)
    } catch {
      case _: IllegalArgumentException if !failOnError => null
      case _: IllegalArgumentException =>
        throw QueryExecutionErrors.invalidInputInConversionError(
          BinaryType,
          num.asInstanceOf[UTF8String],
          UTF8String.fromString("HEX"),
          "try_to_binary")
    }
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val expr = ctx.addReferenceObj("this", this)
    nullSafeCodeGen(ctx, ev, input => {
      s"""
        ${ev.value} = (byte[]) $expr.nullSafeEval($input);
        ${ev.isNull} = ${ev.value} == null;
      """
    })
  }

  override protected def withNewChildInternal(newChild: Expression): Unhex =
    copy(child = newChild, failOnError)
}


////////////////////////////////////////////////////////////////////////////////////////////////////
////////////////////////////////////////////////////////////////////////////////////////////////////
// Binary math functions
////////////////////////////////////////////////////////////////////////////////////////////////////
////////////////////////////////////////////////////////////////////////////////////////////////////

@ExpressionDescription(
  usage = """
    _FUNC_(exprY, exprX) - Returns the angle in radians between the positive x-axis of a plane
      and the point given by the coordinates (`exprX`, `exprY`), as if computed by
      `java.lang.Math._FUNC_`.
  """,
  arguments = """
    Arguments:
      * exprY - coordinate on y-axis
        An expression that evaluates to a double.
      * exprX - coordinate on x-axis
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(0, 0);
       0.0
  """,
  since = "1.4.0",
  group = "math_funcs")
case class Atan2(left: Expression, right: Expression)
  extends BinaryMathExpression(math.atan2, "ATAN2") {

  protected override def nullSafeEval(input1: Any, input2: Any): Any = {
    // With codegen, the values returned by -0.0 and 0.0 are different. Handled with +0.0
    math.atan2(input1.asInstanceOf[Double] + 0.0, input2.asInstanceOf[Double] + 0.0)
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    defineCodeGen(ctx, ev, (c1, c2) => s"java.lang.Math.atan2($c1 + 0.0, $c2 + 0.0)")
  }

  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): Expression = copy(left = newLeft, right = newRight)
}

@ExpressionDescription(
  usage = "_FUNC_(expr1, expr2) - Raises `expr1` to the power of `expr2`.",
  arguments = """
    Arguments:
      * expr1 - The base to be raised to a power.
        An expression that evaluates to a double.
      * expr2 - The exponent to raise the base to.
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(2, 3);
       8.0
  """,
  since = "1.4.0",
  group = "math_funcs")
case class Pow(
    left: Expression,
    right: Expression,
    useStrictMath: Boolean = StrictMathFunction.useStrictMathDefault)
  extends BinaryMathExpression(if (useStrictMath) StrictMath.pow else Math.pow, "POWER")
  with StrictMathFunction {
  def this(left: Expression, right: Expression) =
    this(left, right, StrictMathFunction.useStrictMathDefault)
  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    defineCodeGen(ctx, ev, (c1, c2) => s"$mathClass.pow($c1, $c2)")
  }
  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): Expression = copy(left = newLeft, right = newRight)
}

sealed trait BitShiftOperation
  extends BinaryExpression with ImplicitCastInputTypes {
  override def nullIntolerant: Boolean = true
  override def contextIndependentFoldable: Boolean = children.forall(_.contextIndependentFoldable)
  def symbol: String
  def shiftInt: (Int, Int) => Int
  def shiftLong: (Long, Int) => Long

  override def inputTypes: Seq[AbstractDataType] =
    Seq(TypeCollection(IntegerType, LongType), IntegerType)

  override def dataType: DataType = left.dataType

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    defineCodeGen(ctx, ev, (left, right) => s"$left $symbol $right")
  }

  override protected def nullSafeEval(input1: Any, input2: Any): Any = input1 match {
    case l: jl.Long => shiftLong(l, input2.asInstanceOf[Int])
    case i: jl.Integer => shiftInt(i, input2.asInstanceOf[Int])
  }

  override def toString: String = {
    getTagValue(FunctionRegistry.FUNC_ALIAS) match {
      case Some(alias) if alias == symbol => s"($left $symbol $right)"
      case _ => super.toString
    }
  }

  override def sql: String = {
    getTagValue(FunctionRegistry.FUNC_ALIAS) match {
      case Some(alias) if alias == symbol => s"(${left.sql} $symbol ${right.sql})"
      case _ => super.sql
    }
  }
}

/**
 * Bitwise left shift.
 *
 * @param left the base number to shift.
 * @param right number of bits to left shift.
 */
@ExpressionDescription(
  usage = "base _FUNC_ exp - Bitwise left shift.",
  arguments = """
    Arguments:
      * base - The value whose bits are shifted left.
        An expression that evaluates to an integer or long.
      * exp - The number of positions to shift left by.
        An expression that evaluates to an integer.
  """,
  examples = """
    Examples:
      > SELECT shiftleft(2, 1);
       4
      > SELECT 2 << 1;
       4
  """,
  note = """
      `<<` operator is added in Spark 4.0.0 as an alias for `shiftleft`.
    """,
  since = "1.5.0",
  group = "bitwise_funcs")
case class ShiftLeft(left: Expression, right: Expression) extends BitShiftOperation {
  override def symbol: String = "<<"
  override def shiftInt: (Int, Int) => Int = (x: Int, y: Int) => x << y
  override def shiftLong: (Long, Int) => Long = (x: Long, y: Int) => x << y
  val shift: (Number, Int) => Any = (x: Number, y: Int) => x.longValue() << y
  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): ShiftLeft = copy(left = newLeft, right = newRight)
}

/**
 * Bitwise (signed) right shift.
 *
 * @param left the base number to shift.
 * @param right number of bits to right shift.
 */
@ExpressionDescription(
  usage = "base _FUNC_ expr - Bitwise (signed) right shift.",
  arguments = """
    Arguments:
      * base - The value whose bits are shifted right.
        An expression that evaluates to an integer or long.
      * expr - The number of positions to shift right by.
        An expression that evaluates to an integer.
  """,
  examples = """
    Examples:
      > SELECT shiftright(4, 1);
       2
      > SELECT 4 >> 1;
       2
  """,
  note = """
      `>>` operator is added in Spark 4.0.0 as an alias for `shiftright`.
    """,
  since = "1.5.0",
  group = "bitwise_funcs")
case class ShiftRight(left: Expression, right: Expression) extends BitShiftOperation {
  override def symbol: String = ">>"
  override def shiftInt: (Int, Int) => Int = (x: Int, y: Int) => x >> y
  override def shiftLong: (Long, Int) => Long = (x: Long, y: Int) => x >> y
  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): ShiftRight = copy(left = newLeft, right = newRight)
}

/**
 * Bitwise unsigned right shift, for integer and long data type.
 *
 * @param left the base number.
 * @param right the number of bits to right shift.
 */
@ExpressionDescription(
  usage = "base _FUNC_ expr - Bitwise unsigned right shift.",
  arguments = """
    Arguments:
      * base - The value whose bits are shifted right without sign extension.
        An expression that evaluates to an integer or long.
      * expr - The number of positions to shift right by.
        An expression that evaluates to an integer.
  """,
  examples = """
    Examples:
      > SELECT shiftrightunsigned(4, 1);
       2
      > SELECT 4 >>> 1;
       2
  """,
  note = """
    `>>>` operator is added in Spark 4.0.0 as an alias for `shiftrightunsigned`.
  """,
  since = "1.5.0",
  group = "bitwise_funcs")
case class ShiftRightUnsigned(left: Expression, right: Expression) extends BitShiftOperation {
  override def symbol: String = ">>>"
  override def shiftInt: (Int, Int) => Int = (x: Int, y: Int) => x >>> y
  override def shiftLong: (Long, Int) => Long = (x: Long, y: Int) => x >>> y
  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): ShiftRightUnsigned =
    copy(left = newLeft, right = newRight)
}

// scalastyle:off nonascii
@ExpressionDescription(
  usage = "_FUNC_(expr1, expr2) - Returns sqrt(`expr1`\u00B2 + `expr2`\u00B2).",
  arguments = """
    Arguments:
      * expr1 - The first value whose square is summed.
        An expression that evaluates to a double.
      * expr2 - The second value whose square is summed.
        An expression that evaluates to a double.
  """,
  // scalastyle:on nonascii
  examples = """
    Examples:
      > SELECT _FUNC_(3, 4);
       5.0
  """,
  since = "1.4.0",
  group = "math_funcs")
case class Hypot(left: Expression, right: Expression)
  extends BinaryMathExpression(math.hypot, "HYPOT") {
  override protected def withNewChildrenInternal(newLeft: Expression, newRight: Expression): Hypot =
    copy(left = newLeft, right = newRight)
}


/**
 * Computes the logarithm of a number.
 *
 * @param left the logarithm base, default to e.
 * @param right the number to compute the logarithm of.
 */
@ExpressionDescription(
  usage = "_FUNC_(base, expr) - Returns the logarithm of `expr` with `base`.",
  arguments = """
    Arguments:
      * base - The base of the logarithm.
        An expression that evaluates to a double.
      * expr - The expression to compute the logarithm of.
        An expression that evaluates to a double.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(10, 100);
       2.0
  """,
  since = "1.5.0",
  group = "math_funcs")
case class Logarithm(
    left: Expression,
    right: Expression,
    useStrictMath: Boolean = StrictMathFunction.useStrictMathDefault)
  extends BinaryMathExpression(
    if (useStrictMath) (c1: Double, c2: Double) => StrictMath.log(c2) / StrictMath.log(c1)
    else (c1: Double, c2: Double) => Math.log(c2) / Math.log(c1), "LOG")
  with StrictMathFunction {

  def this(left: Expression, right: Expression) =
    this(left, right, StrictMathFunction.useStrictMathDefault)

  /**
   * Natural log, i.e. using e as the base.
   */
  def this(child: Expression) = {
    this(EulerNumber(), child)
  }

  override def nullable: Boolean = true

  protected override def nullSafeEval(input1: Any, input2: Any): Any = {
    val dLeft = input1.asInstanceOf[Double]
    val dRight = input2.asInstanceOf[Double]
    // Unlike Hive, we support Log base in (0.0, 1.0]
    if (dLeft <= 0.0 || dRight <= 0.0) {
      null
    } else if (useStrictMath) {
      StrictMath.log(dRight) / StrictMath.log(dLeft)
    } else {
      Math.log(dRight) / Math.log(dLeft)
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    if (left.isInstanceOf[EulerNumber]) {
      nullSafeCodeGen(ctx, ev, (c1, c2) =>
        s"""
          if ($c2 <= 0.0) {
            ${ev.isNull} = true;
          } else {
            ${ev.value} = $mathClass.log($c2);
          }
        """)
    } else {
      nullSafeCodeGen(ctx, ev, (c1, c2) =>
        s"""
          if ($c1 <= 0.0 || $c2 <= 0.0) {
            ${ev.isNull} = true;
          } else {
            ${ev.value} = $mathClass.log($c2) / $mathClass.log($c1);
          }
        """)
    }
  }

  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): Logarithm = copy(left = newLeft, right = newRight)
}

/**
 * Round the `child`'s result to `scale` decimal place when `scale` >= 0
 * or round at integral part when `scale` < 0.
 *
 * Child of IntegralType would round to itself when `scale` >= 0.
 * Child of FractionalType whose value is NaN or Infinite would always round to itself.
 *
 * Round's dataType would always equal to `child`'s dataType except for DecimalType,
 * which would lead scale decrease from the origin DecimalType.
 *
 * @param child expr to be round, all [[NumericType]] is allowed as Input
 * @param scale new scale to be round to, this should be a constant int at runtime
 * @param mode rounding mode (e.g. HALF_UP, HALF_EVEN)
 * @param modeStr rounding mode string name (e.g. "ROUND_HALF_UP", "ROUND_HALF_EVEN")
 */
abstract class RoundBase(child: Expression, scale: Expression,
    mode: BigDecimal.RoundingMode.Value, modeStr: String)
  extends BinaryExpression with Serializable with ImplicitCastInputTypes with SupportQueryContext {

  override def left: Expression = child
  override def right: Expression = scale

  protected def ansiEnabled: Boolean = false

  // round of Decimal would eval to null if it fails to `changePrecision`
  override def nullable: Boolean = true

  override def nullIntolerant: Boolean = true

  override def foldable: Boolean = child.foldable

  override lazy val dataType: DataType = roundedDataType

  /** The result type, whose precision and scale a decimal `child` is rounded to. */
  protected def roundedDataType: DataType = child.dataType match {
    case DecimalType.Fixed(p, s) =>
      // After rounding we may need one more digit in the integral part,
      // e.g. `ceil(9.9, 0)` -> `10`, `ceil(99, -1)` -> `100`.
      val integralLeastNumDigits = p - s + 1
      if (_scale < 0) {
        // negative scale means we need to adjust `-scale` number of digits before the decimal
        // point, which means we need at lease `-scale + 1` digits (after rounding).
        val newPrecision = math.max(integralLeastNumDigits, -_scale + 1)
        // We have to accept the risk of overflow as we can't exceed the max precision.
        DecimalType(math.min(newPrecision, DecimalType.MAX_PRECISION), 0)
      } else {
        val newScale = math.min(s, _scale)
        // We have to accept the risk of overflow as we can't exceed the max precision.
        DecimalType(math.min(integralLeastNumDigits + newScale, 38), newScale)
      }
    case t => t
  }

  override def inputTypes: Seq[AbstractDataType] = Seq(NumericType, IntegerType)

  override def checkInputDataTypes(): TypeCheckResult = {
    super.checkInputDataTypes() match {
      case TypeCheckSuccess =>
        if (scale.foldable) {
          TypeCheckSuccess
        } else {
          DataTypeMismatch(
            errorSubClass = "NON_FOLDABLE_INPUT",
            messageParameters = Map(
              "inputName" -> toSQLId("scale"),
              "inputType" -> toSQLType(scale.dataType),
              "inputExpr" -> toSQLExpr(scale)))
        }
      case f => f
    }
  }

  // Avoid repeated evaluation since `scale` is a constant int,
  // avoid unnecessary `child` evaluation in both codegen and non-codegen eval
  // by checking if scaleV == null as well.
  private lazy val scaleV: Any = scale.eval(EmptyRow)
  protected lazy val _scale: Int = scaleV.asInstanceOf[Int]

  override def initQueryContext(): Option[QueryContext] = {
    if (ansiEnabled) {
      Some(origin.context)
    } else {
      None
    }
  }

  override def eval(input: InternalRow): Any = {
    if (scaleV == null) { // if scale is null, no need to eval its child at all
      null
    } else {
      val evalE = child.eval(input)
      if (evalE == null) {
        null
      } else {
        nullSafeEval(evalE)
      }
    }
  }

  // not overriding since _scale is a constant int at runtime
  def nullSafeEval(input1: Any): Any = {
    dataType match {
      case DecimalType.Fixed(p, s) =>
        val decimal = input1.asInstanceOf[Decimal]
        if (_scale >= 0) {
          // Overflow cannot happen, so no need to control nullOnOverflow
          decimal.toPrecision(p, s, mode)
        } else {
          Decimal(decimal.toBigDecimal.setScale(_scale, mode), p, s)
        }
      case ByteType if ansiEnabled =>
        MathUtils.withOverflow(
          f = BigDecimal(input1.asInstanceOf[Byte]).setScale(_scale, mode).toByteExact,
          context = getContextOrNull())
      case ByteType =>
        BigDecimal(input1.asInstanceOf[Byte]).setScale(_scale, mode).toByte
      case ShortType if ansiEnabled =>
        MathUtils.withOverflow(
          f = BigDecimal(input1.asInstanceOf[Short]).setScale(_scale, mode).toShortExact,
          context = getContextOrNull())
      case ShortType =>
        BigDecimal(input1.asInstanceOf[Short]).setScale(_scale, mode).toShort
      case IntegerType if ansiEnabled =>
        MathUtils.withOverflow(
          f = BigDecimal(input1.asInstanceOf[Int]).setScale(_scale, mode).toIntExact,
          context = getContextOrNull())
      case IntegerType =>
        BigDecimal(input1.asInstanceOf[Int]).setScale(_scale, mode).toInt
      case LongType if ansiEnabled =>
        MathUtils.withOverflow(
          f = BigDecimal(input1.asInstanceOf[Long]).setScale(_scale, mode).toLongExact,
          context = getContextOrNull())
      case LongType =>
        BigDecimal(input1.asInstanceOf[Long]).setScale(_scale, mode).toLong
      case FloatType =>
        val f = input1.asInstanceOf[Float]
        if (f.isNaN || f.isInfinite) {
          f
        } else {
          BigDecimal(f.toDouble).setScale(_scale, mode).toFloat
        }
      case DoubleType =>
        val d = input1.asInstanceOf[Double]
        if (d.isNaN || d.isInfinite) {
          d
        } else {
          BigDecimal(d).setScale(_scale, mode).toDouble
        }
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val ce = child.genCode(ctx)

    def codegenForIntegralType(dt: String): String = {
      if (_scale < 0) {
        if (ansiEnabled) {
          val errorContext = getContextOrNullCode(ctx)
          val evalCode = s"""
            |${ev.value} = new java.math.BigDecimal(${ce.value}).
            |setScale(${_scale}, java.math.BigDecimal.${modeStr}).${dt}ValueExact();
            |""".stripMargin
          MathUtils.withOverflowCode(evalCode, errorContext)
        } else {
          s"""
             |${ev.value} = new java.math.BigDecimal(${ce.value}).
             |setScale(${_scale}, java.math.BigDecimal.${modeStr}).${dt}Value();
             |""".stripMargin
        }
      } else {
        s"${ev.value} = ${ce.value};"
      }
    }

    val evaluationCode = dataType match {
      case DecimalType.Fixed(p, s) =>
        if (_scale >= 0) {
          s"""
            ${ev.value} = ${ce.value}.toPrecision($p, $s, Decimal.$modeStr(), true, null);
            ${ev.isNull} = ${ev.value} == null;"""
        } else {
          s"""
            ${ev.value} = new Decimal().set(${ce.value}.toBigDecimal()
            .setScale(${_scale}, Decimal.$modeStr()), $p, $s);
            ${ev.isNull} = ${ev.value} == null;"""
        }
      case ByteType =>
        codegenForIntegralType("byte")
      case ShortType =>
        codegenForIntegralType("short")
      case IntegerType =>
        codegenForIntegralType("int")
      case LongType =>
        codegenForIntegralType("long")
      case FloatType => // if child eval to NaN or Infinity, just return it.
        s"""
          if (Float.isNaN(${ce.value}) || Float.isInfinite(${ce.value})) {
            ${ev.value} = ${ce.value};
          } else {
            ${ev.value} = java.math.BigDecimal.valueOf(${ce.value}).
              setScale(${_scale}, java.math.BigDecimal.${modeStr}).floatValue();
          }"""
      case DoubleType => // if child eval to NaN or Infinity, just return it.
        s"""
          if (Double.isNaN(${ce.value}) || Double.isInfinite(${ce.value})) {
            ${ev.value} = ${ce.value};
          } else {
            ${ev.value} = java.math.BigDecimal.valueOf(${ce.value}).
              setScale(${_scale}, java.math.BigDecimal.${modeStr}).doubleValue();
          }"""
    }

    val javaType = CodeGenerator.javaType(dataType)
    if (scaleV == null) { // if scale is null, no need to eval its child at all
      ev.copy(code = code"""
        boolean ${ev.isNull} = true;
        $javaType ${ev.value} = ${CodeGenerator.defaultValue(dataType)};""")
    } else {
      ev.copy(code = code"""
        ${ce.code}
        boolean ${ev.isNull} = ${ce.isNull};
        $javaType ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
        if (!${ev.isNull}) {
          $evaluationCode
        }""")
    }
  }
}

/**
 * Round an expression to d decimal places using HALF_UP rounding mode.
 * round(2.5) == 3.0, round(3.5) == 4.0.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(expr, d) - Returns `expr` rounded to `d` decimal places using HALF_UP rounding mode.",
  arguments = """
    Arguments:
      * expr - The expression to round.
        An expression that evaluates to a numeric.
      * d - The number of decimal places to round to.
        An expression that evaluates to an integer. Must be a constant.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(2.5, 0);
       3
  """,
  since = "1.5.0",
  group = "math_funcs")
// scalastyle:on line.size.limit
case class Round(
    child: Expression,
    scale: Expression,
    override val ansiEnabled: Boolean = SQLConf.get.ansiEnabled)
  extends RoundBase(child, scale, BigDecimal.RoundingMode.HALF_UP, "ROUND_HALF_UP") {
  def this(child: Expression) = this(child, Literal(0), SQLConf.get.ansiEnabled)

  def this(child: Expression, scale: Expression) = this(child, scale, SQLConf.get.ansiEnabled)

  override def flatArguments: Iterator[Any] = Iterator(child, scale)

  override protected def withNewChildrenInternal(newLeft: Expression, newRight: Expression): Round =
    copy(child = newLeft, scale = newRight)
}

/**
 * Round an expression to d decimal places using HALF_EVEN rounding mode,
 * also known as Gaussian rounding or bankers' rounding.
 * round(2.5) = 2.0, round(3.5) = 4.0.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(expr, d) - Returns `expr` rounded to `d` decimal places using HALF_EVEN rounding mode.",
  arguments = """
    Arguments:
      * expr - The expression to round.
        An expression that evaluates to a numeric.
      * d - The number of decimal places to round to.
        An expression that evaluates to an integer. Must be a constant.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(2.5, 0);
       2
      > SELECT _FUNC_(25, -1);
       20
  """,
  since = "2.0.0",
  group = "math_funcs")
// scalastyle:on line.size.limit
case class BRound(
    child: Expression,
    scale: Expression,
    override val ansiEnabled: Boolean = SQLConf.get.ansiEnabled)
  extends RoundBase(child, scale, BigDecimal.RoundingMode.HALF_EVEN, "ROUND_HALF_EVEN") {
  def this(child: Expression) = this(child, Literal(0), SQLConf.get.ansiEnabled)

  def this(child: Expression, scale: Expression) = this(child, scale, SQLConf.get.ansiEnabled)

  override def flatArguments: Iterator[Any] = Iterator(child, scale)

  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): BRound = copy(child = newLeft, scale = newRight)
}

/**
 * Truncate an expression toward zero to `scale` decimal places.
 * A negative `scale` truncates digits to the left of the decimal point.
 * truncate(1234.5678, 2) = 1234.56, truncate(-1234.5678, 2) = -1234.56.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(expr[, scale]) - Returns `expr` truncated toward zero to `scale` decimal places. `scale` defaults to 0. A negative `scale` truncates digits to the left of the decimal point.",
  arguments = """
    Arguments:
      * expr - The expression to truncate. An expression that evaluates to a numeric.
      * scale - The number of decimal places to keep. It must be a constant integer expression and defaults to 0. A negative value truncates digits to the left of the decimal point.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(1234.5678, 2);
       1234.56
      > SELECT _FUNC_(1234.5678, -2);
       1200
      > SELECT _FUNC_(-1234.5678, 2);
       -1234.56
  """,
  since = "4.4.0",
  group = "math_funcs")
// scalastyle:on line.size.limit
case class Truncate(
    child: Expression,
    scale: Expression,
    // Kept for symmetry with Round/BRound, which do need it. Truncation toward zero can never
    // increase magnitude, so the ANSI overflow checks inherited from RoundBase never trigger.
    override val ansiEnabled: Boolean = SQLConf.get.ansiEnabled)
  // Also inherits RoundBase's one-digit decimal precision widening, needed for rounding modes
  // that can carry (e.g. ceil(9.9, 0) = 10) but never exercised here since truncation cannot.
  extends RoundBase(child, scale, BigDecimal.RoundingMode.DOWN, "ROUND_DOWN") {
  def this(child: Expression) = this(child, Literal(0), SQLConf.get.ansiEnabled)

  def this(child: Expression, scale: Expression) = this(child, scale, SQLConf.get.ansiEnabled)

  override def flatArguments: Iterator[Any] = Iterator(child, scale)

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): Truncate =
    copy(child = newLeft, scale = newRight)
}

object WidthBucket {
  /** Shared by interpreted eval and generated Java code; must stay public for codegen. */
  def computeBucketNumber(value: Double, min: Double, max: Double, numBucket: Long): jl.Long = {
    if (isNull(value, min, max, numBucket)) {
      null
    } else {
      computeBucketNumberNotNull(value, min, max, numBucket)
    }
  }

  private def isNull(value: Double, min: Double, max: Double, numBucket: Long): Boolean = {
    numBucket <= 0 ||
      numBucket == Long.MaxValue ||
      jl.Double.isNaN(value) ||
      min == max ||
      jl.Double.isNaN(min) || jl.Double.isInfinite(min) ||
      jl.Double.isNaN(max) || jl.Double.isInfinite(max)
  }

  private def computeBucketNumberNotNull(
      value: Double, min: Double, max: Double, numBucket: Long): jl.Long = {
    val lower = Math.min(min, max)
    val upper = Math.max(min, max)

    if (min < max) {
      if (value < lower) {
        0L
      } else if (value >= upper) {
        numBucket + 1L
      } else {
        (numBucket.toDouble * (value - lower) / (upper - lower)).toLong + 1L
      }
    } else { // `min > max` case
      if (value > upper) {
        0L
      } else if (value <= lower) {
        numBucket + 1L
      } else {
        (numBucket.toDouble * (upper - value) / (upper - lower)).toLong + 1L
      }
    }
  }
}

/**
 * Returns the bucket number into which the value of this expression would fall
 * after being evaluated. Note that input arguments must follow conditions listed below;
 * otherwise, the method will return null.
 *  - `numBucket` must be greater than zero and be less than Long.MaxValue
 *  - `value`, `min`, and `max` cannot be NaN
 *  - `min` bound cannot equal `max`
 *  - `min` and `max` must be finite
 *
 * Note: If `minValue` > `maxValue`, a return value is as follows;
 *  if `value` > `minValue`, it returns 0.
 *  if `value` <= `maxValue`, it returns `numBucket` + 1.
 *  otherwise, it returns (`numBucket` * (`minValue` - `value`) / (`minValue` - `maxValue`)) + 1
 *
 * @param value is the expression to compute a bucket number in the histogram
 * @param minValue is the minimum value of the histogram
 * @param maxValue is the maximum value of the histogram
 * @param numBucket is the number of buckets
 */
@ExpressionDescription(
  usage = """
    _FUNC_(value, min_value, max_value, num_bucket) - Returns the bucket number to which
      `value` would be assigned in an equiwidth histogram with `num_bucket` buckets,
      in the range `min_value` to `max_value`."
  """,
  arguments = """
    Arguments:
      * value - The value to assign to a bucket.
        An expression that evaluates to a double, interval, or time.
      * min_value - The minimum value of the histogram range.
        An expression that evaluates to a double, interval, or time.
      * max_value - The maximum value of the histogram range.
        An expression that evaluates to a double, interval, or time.
      * num_bucket - The number of equiwidth buckets in the histogram.
        An expression that evaluates to a long.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(5.3, 0.2, 10.6, 5);
       3
      > SELECT _FUNC_(-2.1, 1.3, 3.4, 3);
       0
      > SELECT _FUNC_(8.1, 0.0, 5.7, 4);
       5
      > SELECT _FUNC_(-0.9, 5.2, 0.5, 2);
       3
      > SELECT _FUNC_(INTERVAL '0' YEAR, INTERVAL '0' YEAR, INTERVAL '10' YEAR, 10);
       1
      > SELECT _FUNC_(INTERVAL '1' YEAR, INTERVAL '0' YEAR, INTERVAL '10' YEAR, 10);
       2
      > SELECT _FUNC_(INTERVAL '0' DAY, INTERVAL '0' DAY, INTERVAL '10' DAY, 10);
       1
      > SELECT _FUNC_(INTERVAL '1' DAY, INTERVAL '0' DAY, INTERVAL '10' DAY, 10);
       2
      > SELECT _FUNC_(TIME'12:00:00', TIME'09:00:00', TIME'17:00:00', 8);
       4
  """,
  since = "3.1.0",
  group = "math_funcs")
case class WidthBucket(
    value: Expression,
    minValue: Expression,
    maxValue: Expression,
    numBucket: Expression)
  extends QuaternaryExpression with ImplicitCastInputTypes {
  override def nullIntolerant: Boolean = true

  override def inputTypes: Seq[AbstractDataType] = Seq(
    TypeCollection(DoubleType, YearMonthIntervalType, DayTimeIntervalType, AnyTimeType),
    TypeCollection(DoubleType, YearMonthIntervalType, DayTimeIntervalType, AnyTimeType),
    TypeCollection(DoubleType, YearMonthIntervalType, DayTimeIntervalType, AnyTimeType),
    LongType)

  override def checkInputDataTypes(): TypeCheckResult = {
    super.checkInputDataTypes() match {
      case TypeCheckSuccess =>
        (value.dataType, minValue.dataType, maxValue.dataType) match {
          case (_: YearMonthIntervalType, _: YearMonthIntervalType, _: YearMonthIntervalType) =>
            TypeCheckSuccess
          case (_: DayTimeIntervalType, _: DayTimeIntervalType, _: DayTimeIntervalType) =>
            TypeCheckSuccess
          case (_: TimeType, _: TimeType, _: TimeType) =>
            TypeCheckSuccess
          case _ =>
            val types = Seq(value.dataType, minValue.dataType, maxValue.dataType)
            TypeUtils.checkForSameTypeInputExpr(types, prettyName)
        }
      case f => f
    }
  }

  override def dataType: DataType = LongType
  override def nullable: Boolean = true
  override def prettyName: String = "width_bucket"

  override protected def nullSafeEval(input: Any, min: Any, max: Any, numBucket: Any): Any = {
    WidthBucket.computeBucketNumber(
      input.asInstanceOf[Number].doubleValue(),
      min.asInstanceOf[Number].doubleValue(),
      max.asInstanceOf[Number].doubleValue(),
      numBucket.asInstanceOf[Long])
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    nullSafeCodeGen(ctx, ev, (input, min, max, numBucket) => {
      val bucket = ctx.freshName("bucket")
      val boxedLong = CodeGenerator.boxedType(dataType)
      s"""$boxedLong $bucket = org.apache.spark.sql.catalyst.expressions.WidthBucket
         |  .computeBucketNumber($input, $min, $max, $numBucket);
         |${ev.isNull} = $bucket == null;
         |if (!${ev.isNull}) {
         |  ${ev.value} = $bucket;
         |}""".stripMargin
    })
  }

  override def first: Expression = value
  override def second: Expression = minValue
  override def third: Expression = maxValue
  override def fourth: Expression = numBucket

  override protected def withNewChildrenInternal(
      first: Expression, second: Expression, third: Expression, fourth: Expression): WidthBucket =
    copy(value = first, minValue = second, maxValue = third, numBucket = fourth)
}
