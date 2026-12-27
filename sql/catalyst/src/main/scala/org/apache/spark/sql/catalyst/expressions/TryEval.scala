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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, CodeGenerator, ExprCode}
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.types.{AnsiIntervalType, CalendarIntervalType, DataType, DoubleType, IntegralType, StringType}

case class TryEval(child: Expression) extends UnaryExpression {
  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val childGen = child.genCode(ctx)
    ev.copy(code = code"""
      boolean ${ev.isNull} = true;
      ${CodeGenerator.javaType(dataType)} ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
      try {
        ${childGen.code}
        ${ev.isNull} = ${childGen.isNull};
        ${ev.value} = ${childGen.value};
      } catch (Exception e) {
      }"""
    )
  }

  override def eval(input: InternalRow): Any =
    try {
      child.eval(input)
    } catch {
      case _: Exception =>
        null
    }

  override def dataType: DataType = child.dataType

  override def nullable: Boolean = true
  override def nullIntolerant: Boolean = true

  override protected def withNewChildInternal(newChild: Expression): Expression =
    copy(child = newChild)
}

/**
 * A binary expression that returns NULL where it would raise an error of its own, such as an
 * overflow or a division by zero, when [[nullOnError]] is set. Its children are evaluated as
 * usual, so an error raised by one of them still surfaces. The analyzer replaces the datetime and
 * interval arithmetic of `try_add`, `try_subtract`, `try_multiply` and `try_divide` with such
 * expressions, as [[BinaryArithmetic]] does with the arithmetic over numbers in the TRY eval mode.
 */
trait NullOnErrorBinaryExpression extends BinaryExpression {
  def nullOnError: Boolean

  override def nullable: Boolean = nullOnError || super.nullable

  override def eval(input: InternalRow): Any = if (nullOnError) {
    val value1 = left.eval(input)
    if (value1 == null) {
      null
    } else {
      val value2 = right.eval(input)
      if (value2 == null) {
        null
      } else {
        try {
          nullSafeEval(value1, value2)
        } catch {
          case _: Exception => null
        }
      }
    }
  } else {
    super.eval(input)
  }

  override protected def nullSafeCodeGen(
      ctx: CodegenContext,
      ev: ExprCode,
      f: (String, String) => String): ExprCode = if (nullOnError) {
    super.nullSafeCodeGen(ctx, ev, (eval1, eval2) =>
      s"""
         |try {
         |  ${f(eval1, eval2)}
         |} catch (Exception e) {
         |  ${ev.isNull} = true;
         |}
         |""".stripMargin)
  } else {
    super.nullSafeCodeGen(ctx, ev, f)
  }
}

@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns the absolute value of `expr`, and NULL on overflow or " +
    "when a string argument cannot be cast to a number. The acceptable input types are the " +
    "same as for `abs`.",
  arguments = """
    Arguments:
      * expr - The numeric or interval value to take the absolute value of.
        An expression that evaluates to a numeric or interval.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(-1);
       1
      > SELECT _FUNC_(-2147483648);
       NULL
      > SELECT _FUNC_(INTERVAL -'1-1' YEAR TO MONTH);
       1-1
  """,
  since = "4.5.0",
  group = "math_funcs")
case class TryAbs(expr: Expression, replacement: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {
  def this(expr: Expression) = this(expr, expr.dataType match {
    case _: IntegralType | _: AnsiIntervalType => AbsOrNull(expr)
    // A string is cast to DOUBLE as for `abs`, but by `try_cast`, so that a string that is not a
    // number gives NULL, as for `try_add`, while an error of the argument itself still surfaces.
    case _: StringType => Abs(Cast(expr, DoubleType, evalMode = EvalMode.TRY))
    // The other types that `abs` accepts cannot overflow.
    case _ => Abs(expr)
  })

  override def prettyName: String = "try_abs"

  override def parameters: Seq[Expression] = Seq(expr)

  override protected def withNewChildInternal(newChild: Expression): Expression =
    this.copy(replacement = newChild)
}

@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns the negated value of `expr`, and NULL on overflow or " +
    "when a string argument cannot be cast to a number. The acceptable input types are the " +
    "same as for `negative`.",
  arguments = """
    Arguments:
      * expr - The expression to negate.
        An expression that evaluates to a numeric or interval.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(1);
       -1
      > SELECT _FUNC_(-2147483648);
       NULL
      > SELECT _FUNC_(INTERVAL '1-1' YEAR TO MONTH);
       -1-1
  """,
  since = "4.5.0",
  group = "math_funcs")
case class TryNegative(expr: Expression, replacement: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {
  def this(expr: Expression) = this(expr, expr.dataType match {
    case _: IntegralType | _: AnsiIntervalType | CalendarIntervalType => NegateOrNull(expr)
    // A string is cast to DOUBLE by `try_cast`, as in `TryAbs`.
    case _: StringType => UnaryMinus(Cast(expr, DoubleType, evalMode = EvalMode.TRY))
    // The other types that `negative` accepts cannot overflow.
    case _ => UnaryMinus(expr)
  })

  override def prettyName: String = "try_negative"

  override def parameters: Seq[Expression] = Seq(expr)

  override protected def withNewChildInternal(newChild: Expression): Expression =
    this.copy(replacement = newChild)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(expr1, expr2) - Returns the sum of `expr1`and `expr2` and the result is null on overflow. " +
    "The acceptable input types are the same with the `+` operator.",
  arguments = """
    Arguments:
      * expr1 - The first addend.
        An expression that evaluates to a numeric, interval, date, timestamp, or time.
      * expr2 - The second addend.
        An expression that evaluates to a numeric, interval, date, timestamp, or time.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(1, 2);
       3
      > SELECT _FUNC_(2147483647, 1);
       NULL
      > SELECT _FUNC_(date'2021-01-01', 1);
       2021-01-02
      > SELECT _FUNC_(date'2021-01-01', interval 1 year);
       2022-01-01
      > SELECT _FUNC_(timestamp'2021-01-01 00:00:00', interval 1 day);
       2021-01-02 00:00:00
      > SELECT _FUNC_(time'09:00:00', interval 1 hour);
       10:00:00
      > SELECT _FUNC_(time'23:00:00', interval 2 hour);
       NULL
      > SELECT _FUNC_(interval 1 year, interval 2 year);
       3-0
  """,
  since = "3.2.0",
  group = "math_funcs")
// scalastyle:on line.size.limit
case class TryAdd(left: Expression, right: Expression, replacement: Expression)
    extends RuntimeReplaceable with InheritAnalysisRules {
  def this(left: Expression, right: Expression) =
    this(left, right, Add(left, right, EvalMode.TRY))

  override def prettyName: String = "try_add"

  override def parameters: Seq[Expression] = Seq(left, right)

  override protected def withNewChildInternal(newChild: Expression): Expression =
    this.copy(replacement = newChild)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(dividend, divisor) - Returns `dividend`/`divisor`. It always performs floating point division. Its result is always null if `expr2` is 0. " +
    "`dividend` must be a numeric or an interval. `divisor` must be a numeric.",
  arguments = """
    Arguments:
      * dividend - The expression to be divided.
        An expression that evaluates to a numeric or interval.
      * divisor - The expression to divide by.
        An expression that evaluates to a numeric.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(3, 2);
       1.5
      > SELECT _FUNC_(2L, 2L);
       1.0
      > SELECT _FUNC_(1, 0);
       NULL
      > SELECT _FUNC_(interval 2 month, 2);
       0-1
      > SELECT _FUNC_(interval 2 month, 0);
       NULL
  """,
  since = "3.2.0",
  group = "math_funcs")
// scalastyle:on line.size.limit
case class TryDivide(left: Expression, right: Expression, replacement: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {
  def this(left: Expression, right: Expression) =
    this(left, right, Divide(left, right, EvalMode.TRY))

  override def prettyName: String = "try_divide"

  override def parameters: Seq[Expression] = Seq(left, right)

  override protected def withNewChildInternal(newChild: Expression): Expression = {
    copy(replacement = newChild)
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(dividend, divisor) - Returns the remainder after `expr1`/`expr2`. " +
    "`dividend` must be a numeric. `divisor` must be a numeric.",
  arguments = """
    Arguments:
      * dividend - The expression to be divided.
        An expression that evaluates to a numeric.
      * divisor - The expression to divide by.
        An expression that evaluates to a numeric.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(3, 2);
       1
      > SELECT _FUNC_(2L, 2L);
       0
      > SELECT _FUNC_(3.0, 2.0);
       1.0
      > SELECT _FUNC_(1, 0);
       NULL
  """,
  since = "4.0.0",
  group = "math_funcs")
// scalastyle:on line.size.limit
case class TryMod(left: Expression, right: Expression, replacement: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {
  def this(left: Expression, right: Expression) =
    this(left, right, Remainder(left, right, EvalMode.TRY))

  override def prettyName: String = "try_mod"

  override def parameters: Seq[Expression] = Seq(left, right)

  override protected def withNewChildInternal(newChild: Expression): Expression = {
    copy(replacement = newChild)
  }
}

@ExpressionDescription(
  usage = "_FUNC_(expr1, expr2) - Returns `expr1`-`expr2` and the result is null on overflow. " +
    "The acceptable input types are the same with the `-` operator.",
  arguments = """
    Arguments:
      * expr1 - The minuend to subtract from.
        An expression that evaluates to a numeric, interval, date, timestamp, or time.
      * expr2 - The subtrahend to subtract.
        An expression that evaluates to a numeric, interval, date, timestamp, or time.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(2, 1);
       1
      > SELECT _FUNC_(-2147483648, 1);
       NULL
      > SELECT _FUNC_(date'2021-01-02', 1);
       2021-01-01
      > SELECT _FUNC_(date'2021-01-01', interval 1 year);
       2020-01-01
      > SELECT _FUNC_(timestamp'2021-01-02 00:00:00', interval 1 day);
       2021-01-01 00:00:00
      > SELECT _FUNC_(time'09:00:00', interval 1 hour);
       08:00:00
      > SELECT _FUNC_(time'00:30:00', interval 1 hour);
       NULL
      > SELECT _FUNC_(interval 2 year, interval 1 year);
       1-0
  """,
  since = "3.3.0",
  group = "math_funcs")
case class TrySubtract(left: Expression, right: Expression, replacement: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {
  def this(left: Expression, right: Expression) =
    this(left, right, Subtract(left, right, EvalMode.TRY))

  override def prettyName: String = "try_subtract"

  override def parameters: Seq[Expression] = Seq(left, right)

  override protected def withNewChildInternal(newChild: Expression): Expression =
    this.copy(replacement = newChild)
}

@ExpressionDescription(
  usage = "_FUNC_(expr1, expr2) - Returns `expr1`*`expr2` and the result is null on overflow. " +
    "The acceptable input types are the same with the `*` operator.",
  arguments = """
    Arguments:
      * expr1 - The first factor.
        An expression that evaluates to a numeric or interval.
      * expr2 - The second factor.
        An expression that evaluates to a numeric or interval.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(2, 3);
       6
      > SELECT _FUNC_(-2147483648, 10);
       NULL
      > SELECT _FUNC_(interval 2 year, 3);
       6-0
  """,
  since = "3.3.0",
  group = "math_funcs")
case class TryMultiply(left: Expression, right: Expression, replacement: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {
  def this(left: Expression, right: Expression) =
    this(left, right, Multiply(left, right, EvalMode.TRY))

  override def prettyName: String = "try_multiply"

  override def parameters: Seq[Expression] = Seq(left, right)

  override protected def withNewChildInternal(newChild: Expression): Expression =
    this.copy(replacement = newChild)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(str[, fmt]) - This is a special version of `to_binary` that performs the same operation, but returns a NULL value instead of raising an error if the conversion cannot be performed.",
  arguments = """
    Arguments:
      * str - The string to convert to a binary value.
        An expression that evaluates to a string.
      * fmt - The format of the input string.
        An expression that evaluates to a string. Must be a constant.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('abc', 'utf-8');
       abc
      > select _FUNC_('a!', 'base64');
       NULL
      > select _FUNC_('abc', 'invalidFormat');
       NULL
  """,
  since = "3.3.0",
  group = "string_funcs")
// scalastyle:on line.size.limit
case class TryToBinary(
    expr: Expression,
    format: Option[Expression],
    replacement: Expression) extends RuntimeReplaceable
  with InheritAnalysisRules {
  def this(expr: Expression) =
    this(expr, None, ToBinary(expr, None, nullOnInvalidFormat = true, nullOnInvalidInput = true))

  def this(expr: Expression, formatExpression: Expression) =
    this(expr, Some(formatExpression),
      ToBinary(expr, Some(formatExpression), nullOnInvalidFormat = true,
        nullOnInvalidInput = true))

  override def prettyName: String = "try_to_binary"

  override def parameters: Seq[Expression] = expr +: format.toSeq

  override protected def withNewChildInternal(newChild: Expression): Expression =
    this.copy(replacement = newChild)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(class, method[, arg1[, arg2 ..]]) - This is a special version of `reflect` that" +
    " performs the same operation, but returns a NULL value instead of raising an error if the invoke method thrown exception.",
  arguments = """
    Arguments:
      * class - A string literal with the fully qualified name of the class.
      * method - A string literal with the name of the static method to invoke.
      * arg1, arg2, ... - Optional arguments passed to the invoked method.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('java.util.UUID', 'randomUUID');
       c33fb387-8500-4bfa-81d2-6e0e3e930df2
      > SELECT _FUNC_('java.util.UUID', 'fromString', 'a5cf6c42-0c85-418f-af6c-3e4e5b1328f2');
       a5cf6c42-0c85-418f-af6c-3e4e5b1328f2
      > SELECT _FUNC_('java.net.URLDecoder', 'decode', '%');
       NULL
  """,
  since = "4.0.0",
  group = "misc_funcs")
// scalastyle:on line.size.limit
case class TryReflect(params: Seq[Expression], replacement: Expression) extends RuntimeReplaceable
  with InheritAnalysisRules {

  def this(params: Seq[Expression]) = this(params,
    CallMethodViaReflection(params, failOnError = false))

  override def prettyName: String = "try_reflect"

  override def parameters: Seq[Expression] = params

  override protected def withNewChildInternal(newChild: Expression): Expression = {
    copy(replacement = newChild)
  }
}

