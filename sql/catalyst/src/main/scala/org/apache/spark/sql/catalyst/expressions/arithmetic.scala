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

import scala.annotation.tailrec
import scala.collection.mutable
import scala.math.{max, min}

import org.apache.spark.{QueryContext, SparkException}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{FunctionRegistry, TypeCheckResult, TypeCoercion}
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.Cast.{toSQLId, toSQLType}
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.catalyst.trees.TreePattern.{BINARY_ARITHMETIC, TreePattern}
import org.apache.spark.sql.catalyst.types.{PhysicalDecimalType, PhysicalFractionalType, PhysicalIntegerType, PhysicalIntegralType, PhysicalLongType}
import org.apache.spark.sql.catalyst.util.{IntervalMathUtils, IntervalUtils, MathUtils, TypeUtils}
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.CalendarInterval

@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns the negated value of `expr`.",
  arguments = """
    Arguments:
      * expr - The expression to negate.
        An expression that evaluates to a numeric or interval.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(1);
       -1
  """,
  since = "1.0.0",
  group = "math_funcs")
case class UnaryMinus(
    child: Expression,
    failOnError: Boolean = SQLConf.get.ansiEnabled)
  extends UnaryExpression with ImplicitCastInputTypes {
  override def nullIntolerant: Boolean = true

  def this(child: Expression) = this(child, SQLConf.get.ansiEnabled)

  override def inputTypes: Seq[AbstractDataType] = Seq(TypeCollection.NumericAndInterval)

  override def dataType: DataType = child.dataType

  override def isTotal: Boolean = UnaryArithmetic.isTotal(child.dataType, failOnError)

  override def contextIndependentFoldable: Boolean = child.contextIndependentFoldable

  override def toString: String = s"-$child"

  private lazy val numeric = TypeUtils.getNumeric(dataType, failOnError)

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = dataType match {
    case _: DecimalType => defineCodeGen(ctx, ev, c => s"$c.unary_$$minus()")
    case ByteType | ShortType | IntegerType | LongType if failOnError =>
      val mathUtils = MathUtils.getClass.getCanonicalName.stripSuffix("$")
      nullSafeCodeGen(ctx, ev, eval => {
        s"${ev.value} = $mathUtils.negateExact($eval);"
      })
    case dt: NumericType => nullSafeCodeGen(ctx, ev, eval => {
      val originValue = ctx.freshName("origin")
      // codegen would fail to compile if we just write (-($c))
      // for example, we could not write --9223372036854775808L in code
      s"""
        ${CodeGenerator.javaType(dt)} $originValue = (${CodeGenerator.javaType(dt)})($eval);
        ${ev.value} = (${CodeGenerator.javaType(dt)})(-($originValue));
      """})
    case _: CalendarIntervalType =>
      val iu = IntervalUtils.getClass.getCanonicalName.stripSuffix("$")
      val method = if (failOnError) "negateExact" else "negate"
      defineCodeGen(ctx, ev, c => s"$iu.$method($c)")
    case _: AnsiIntervalType =>
      nullSafeCodeGen(ctx, ev, eval => {
        val mathUtils = IntervalMathUtils.getClass.getCanonicalName.stripSuffix("$")
        s"${ev.value} = $mathUtils.negateExact($eval);"
      })
  }

  protected override def nullSafeEval(input: Any): Any = dataType match {
    case CalendarIntervalType if failOnError =>
      IntervalUtils.negateExact(input.asInstanceOf[CalendarInterval])
    case CalendarIntervalType => IntervalUtils.negate(input.asInstanceOf[CalendarInterval])
    case _: DayTimeIntervalType => IntervalMathUtils.negateExact(input.asInstanceOf[Long])
    case _: YearMonthIntervalType => IntervalMathUtils.negateExact(input.asInstanceOf[Int])
    case _ => numeric.negate(input)
  }

  override def sql: String = {
    getTagValue(FunctionRegistry.FUNC_ALIAS).getOrElse("-") match {
      case "-" => s"(- ${child.sql})"
      case funcName => s"$funcName(${child.sql})"
    }
  }

  override protected def withNewChildInternal(newChild: Expression): UnaryMinus =
    copy(child = newChild)
}

@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns the value of `expr`.",
  arguments = """
    Arguments:
      * expr - The input expression whose value is returned.
        An expression that evaluates to a numeric or interval.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(1);
       1
  """,
  since = "1.5.0",
  group = "math_funcs")
case class UnaryPositive(child: Expression)
  extends UnaryExpression with RuntimeReplaceable with ImplicitCastInputTypes {

  override def prettyName: String = "positive"

  override def inputTypes: Seq[AbstractDataType] = Seq(TypeCollection.NumericAndInterval)

  override def dataType: DataType = child.dataType

  override def contextIndependentFoldable: Boolean = child.contextIndependentFoldable

  override def sql: String = s"(+ ${child.sql})"

  override lazy val replacement: Expression = child

  override protected def withNewChildInternal(newChild: Expression): Expression =
    copy(child = newChild)
}

/**
 * A function that get the absolute value of the numeric or interval value.
 */
@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns the absolute value of the numeric or interval value.",
  arguments = """
    Arguments:
      * expr - The numeric or interval value to take the absolute value of.
        An expression that evaluates to a numeric or interval.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(-1);
       1
      > SELECT _FUNC_(INTERVAL -'1-1' YEAR TO MONTH);
       1-1
  """,
  since = "1.2.0",
  group = "math_funcs")
case class Abs(child: Expression, failOnError: Boolean = SQLConf.get.ansiEnabled)
  extends UnaryExpression with ImplicitCastInputTypes {
  override def nullIntolerant: Boolean = true

  def this(child: Expression) = this(child, SQLConf.get.ansiEnabled)

  override def inputTypes: Seq[AbstractDataType] = Seq(TypeCollection.NumericAndAnsiInterval)

  override def dataType: DataType = child.dataType

  override def isTotal: Boolean = UnaryArithmetic.isTotal(child.dataType, failOnError)

  override def contextIndependentFoldable: Boolean = child.contextIndependentFoldable

  private lazy val numeric = (dataType match {
    case _: DayTimeIntervalType => LongExactNumeric
    case _: YearMonthIntervalType => IntegerExactNumeric
    case _ => TypeUtils.getNumeric(dataType, failOnError)
  }).asInstanceOf[Numeric[Any]]

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = dataType match {
    case _: DecimalType =>
      defineCodeGen(ctx, ev, c => s"$c.abs()")

    case ByteType | ShortType | IntegerType | LongType if failOnError =>
      val mathUtils = MathUtils.getClass.getCanonicalName.stripSuffix("$")
      defineCodeGen(ctx, ev, c => s"$c < 0 ? $mathUtils.negateExact($c) : $c")

    case _: AnsiIntervalType =>
      val mathUtils = MathUtils.getClass.getCanonicalName.stripSuffix("$")
      defineCodeGen(ctx, ev, c => s"$c < 0 ? $mathUtils.negateExact($c) : $c")

    case dt: NumericType =>
      defineCodeGen(ctx, ev, c => s"(${CodeGenerator.javaType(dt)})(java.lang.Math.abs($c))")
  }

  protected override def nullSafeEval(input: Any): Any = numeric.abs(input)

  override def flatArguments: Iterator[Any] = Iterator(child)

  override protected def withNewChildInternal(newChild: Expression): Abs = copy(child = newChild)
}

private[expressions] object UnaryArithmetic {
  /**
   * Whether [[UnaryMinus]] or [[Abs]] over a value of `dataType` is total, see
   * [[Expression.isTotal]]. They check for an overflow only over the integral types, and only
   * when `failOnError` is set. Over a DAY TO SECOND or YEAR TO MONTH interval, they can overflow
   * in every mode, and intervals are left out.
   */
  def isTotal(dataType: DataType, failOnError: Boolean): Boolean = dataType match {
    case _: FractionalType => true
    case _: IntegralType => !failOnError
    case _ => false
  }
}

/**
 * [[Abs]] or [[UnaryMinus]] that returns NULL where the ANSI form raises an overflow error, in
 * every mode. It cannot raise itself, so the subclasses are [[NoThrow]]. Over an integral value
 * or an ANSI interval, both overflow only on the minimum value of the type. `try_abs` and
 * `try_negative` are replaced with a subclass over the types that can overflow.
 */
abstract class UnaryArithmeticOrNull extends UnaryExpression with ExpectsInputTypes {
  override def nullIntolerant: Boolean = true

  override def nullable: Boolean = true

  override def dataType: DataType = child.dataType

  override def contextIndependentFoldable: Boolean = child.contextIndependentFoldable

  /** The result for `value`, which is not the minimum value of its type. */
  protected def op(value: Long): Long

  /** The Java code of the result for `value`, which is not the minimum value of its type. */
  protected def opCode(value: String): String

  protected override def nullSafeEval(input: Any): Any = dataType match {
    case ByteType =>
      val v = input.asInstanceOf[Byte]
      if (v == Byte.MinValue) null else op(v).toByte
    case ShortType =>
      val v = input.asInstanceOf[Short]
      if (v == Short.MinValue) null else op(v).toShort
    case IntegerType | _: YearMonthIntervalType =>
      val v = input.asInstanceOf[Int]
      if (v == Int.MinValue) null else op(v).toInt
    case LongType | _: DayTimeIntervalType =>
      val v = input.asInstanceOf[Long]
      if (v == Long.MinValue) null else op(v)
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val javaType = CodeGenerator.javaType(dataType)
    val boxedType = CodeGenerator.boxedType(dataType)
    nullSafeCodeGen(ctx, ev, c => {
      val value = ctx.freshName("value")
      s"""
         |$javaType $value = $c;
         |if ($value == $boxedType.MIN_VALUE) {
         |  ${ev.isNull} = true;
         |} else {
         |  ${ev.value} = ($javaType) (${opCode(value)});
         |}
         |""".stripMargin
    })
  }
}

case class AbsOrNull(child: Expression) extends UnaryArithmeticOrNull with NoThrow {
  override def inputTypes: Seq[AbstractDataType] =
    Seq(TypeCollection(IntegralType, AnsiIntervalType))

  override def prettyName: String = "try_abs"

  override protected def op(value: Long): Long = math.abs(value)

  override protected def opCode(value: String): String = s"java.lang.Math.abs($value)"

  override protected def withNewChildInternal(newChild: Expression): AbsOrNull =
    copy(child = newChild)
}

/**
 * Also over a [[CalendarInterval]], which overflows when one of its fields is the minimum value
 * of its type.
 */
case class NegateOrNull(child: Expression) extends UnaryArithmeticOrNull with NoThrow {
  override def inputTypes: Seq[AbstractDataType] =
    Seq(TypeCollection(IntegralType, AnsiIntervalType, CalendarIntervalType))

  override def prettyName: String = "try_negative"

  override protected def op(value: Long): Long = -value

  override protected def opCode(value: String): String = s"-($value)"

  protected override def nullSafeEval(input: Any): Any = dataType match {
    case CalendarIntervalType => IntervalUtils.negateOrNull(input.asInstanceOf[CalendarInterval])
    case _ => super.nullSafeEval(input)
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = dataType match {
    case CalendarIntervalType =>
      val iu = IntervalUtils.getClass.getCanonicalName.stripSuffix("$")
      nullSafeCodeGen(ctx, ev, c =>
        s"""
           |${ev.value} = $iu.negateOrNull($c);
           |${ev.isNull} = ${ev.value} == null;
           |""".stripMargin)
    case _ => super.doGenCode(ctx, ev)
  }

  override protected def withNewChildInternal(newChild: Expression): NegateOrNull =
    copy(child = newChild)
}

abstract class BinaryArithmetic extends BinaryOperator with SupportQueryContext {
  override def nullIntolerant: Boolean = true

  override def contextIndependentFoldable: Boolean =
    left.contextIndependentFoldable && right.contextIndependentFoldable

  val evalContext: NumericEvalContext

  def evalMode: EvalMode.Value = evalContext.evalMode

  /**
   * Whether both operands are numbers of a non-negative scale. This is what the subclasses that
   * override [[isTotal]] require first: arithmetic over a DAY TO SECOND or YEAR TO MONTH interval
   * can overflow in every eval mode, and over a decimal of a negative scale
   * (`spark.sql.legacy.allowNegativeScaleOfDecimal`) `Decimal.%` raises for a very negative one.
   * A subclass that does not override [[isTotal]] is not taken as total.
   */
  protected def hasTotalNumericOperands: Boolean = children.forall { e =>
    e.dataType.isInstanceOf[NumericType] && !TypeUtils.hasNegativeScale(e.dataType)
  }

  /** Whether both operands are FLOAT or DOUBLE, and not DECIMAL. */
  protected def hasFloatOrDoubleOperands: Boolean =
    children.forall(e => e.dataType == FloatType || e.dataType == DoubleType)

  private lazy val internalDataType: DataType = (left.dataType, right.dataType) match {
    case (DecimalType.Fixed(p1, s1), DecimalType.Fixed(p2, s2)) =>
      resultDecimalType(p1, s1, p2, s2)
    case _ => left.dataType
  }

  protected def failOnError: Boolean = evalMode match {
    // The TRY mode executes as if it would fail on errors, except that it would capture the errors
    // and return null results.
    case EvalMode.ANSI | EvalMode.TRY => true
    case _ => false
  }

  override def checkInputDataTypes(): TypeCheckResult = (left.dataType, right.dataType) match {
    case (l: DecimalType, r: DecimalType) if inputType.acceptsType(l) && inputType.acceptsType(r) =>
      // We allow decimal type inputs with different precision and scale, and use special formulas
      // to calculate the result precision and scale.
      TypeCheckResult.TypeCheckSuccess
    case _ => super.checkInputDataTypes()
  }

  override def dataType: DataType = internalDataType

  // When `spark.sql.decimalOperations.allowPrecisionLoss` is set to true, if the precision / scale
  // needed are out of the range of available values, the scale is reduced up to 6, in order to
  // prevent the truncation of the integer part of the decimals.
  protected def allowPrecisionLoss: Boolean = evalContext.allowDecimalPrecisionLoss

  protected def resultDecimalType(p1: Int, s1: Int, p2: Int, s2: Int): DecimalType = {
    throw SparkException.internalError(
      s"${getClass.getSimpleName} must override `resultDecimalType`.")
  }

  override def nullable: Boolean = super.nullable || evalMode == EvalMode.TRY || {
    if (left.dataType.isInstanceOf[DecimalType]) {
      // For decimal arithmetic, we may return null even if both inputs are not null, if overflow
      // happens and this `failOnError` flag is false.
      evalMode != EvalMode.ANSI
    } else {
      // For non-decimal arithmetic, the calculation always return non-null result when inputs are
      // not null. If overflow happens, we return either the overflowed value or fail.
      false
    }
  }

  final override val nodePatterns: Seq[TreePattern] = Seq(BINARY_ARITHMETIC)

  override def initQueryContext(): Option[QueryContext] = {
    if (failOnError) {
      Some(origin.context)
    } else {
      None
    }
  }

  protected def checkDecimalOverflow(value: Decimal, precision: Int, scale: Int): Decimal = {
    value.toPrecision(precision, scale, Decimal.ROUND_HALF_UP, !failOnError, getContextOrNull())
  }

  /** Name of the function for this expression on a [[Decimal]] type. */
  def decimalMethod: String =
    throw QueryExecutionErrors.notOverrideExpectedMethodsError(this.getClass.getName,
      "decimalMethod", "genCode")

  /** Name of the function for this expression on a [[CalendarInterval]] type. */
  def calendarIntervalMethod: String =
    throw QueryExecutionErrors.notOverrideExpectedMethodsError(this.getClass.getName,
      "calendarIntervalMethod", "genCode")

  protected def isAnsiInterval: Boolean = dataType.isInstanceOf[AnsiIntervalType]

  // Name of the function for the exact version of this expression in [[Math]].
  // If the option "spark.sql.ansi.enabled" is enabled and there is corresponding
  // function in [[Math]], the exact function will be called instead of evaluation with [[symbol]].
  def exactMathMethod: Option[String] = None

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = dataType match {
    case DecimalType.Fixed(precision, scale) =>
      val castUtils = classOf[CastUtils].getName
      if (failOnError) {
        val errorContextCode = getContextOrNullCode(ctx)
        defineCodeGen(ctx, ev, (eval1, eval2) =>
          s"$castUtils.changePrecisionExact(" +
            s"$eval1.$decimalMethod($eval2), $precision, $scale, $errorContextCode)")
      } else {
        nullSafeCodeGen(ctx, ev, (eval1, eval2) => {
          s"""
             |${ev.value} = $castUtils.changePrecisionOrNull(
             |  $eval1.$decimalMethod($eval2), $precision, $scale);
             |${ev.isNull} = ${ev.value} == null;
           """.stripMargin
        })
      }
    case CalendarIntervalType =>
      val iu = IntervalUtils.getClass.getCanonicalName.stripSuffix("$")
      defineCodeGen(ctx, ev, (eval1, eval2) => s"$iu.$calendarIntervalMethod($eval1, $eval2)")
    case _: AnsiIntervalType =>
      assert(exactMathMethod.isDefined,
        s"The expression '$nodeName' must override the exactMathMethod() method " +
        "if it is supposed to operate over interval types.")
      val mathUtils = IntervalMathUtils.getClass.getCanonicalName.stripSuffix("$")
      defineCodeGen(ctx, ev, (eval1, eval2) => s"$mathUtils.${exactMathMethod.get}($eval1, $eval2)")
    // byte and short are casted into int when add, minus, times or divide
    case ByteType | ShortType if failOnError =>
      val methodName = symbol match {
        case "+" => "plus"
        case "-" => "minus"
        case "*" => "times"
        case _ =>
          throw SparkException.internalError(
            s"Unexpected symbol '$symbol' for Byte/Short BinaryArithmetic")
      }
      val numericObj = (if (dataType == ByteType) ByteExactNumeric else ShortExactNumeric)
        .getClass.getCanonicalName.stripSuffix("$")
      defineCodeGen(ctx, ev, (eval1, eval2) => s"$numericObj.$methodName($eval1, $eval2)")
    case ByteType | ShortType =>
      defineCodeGen(ctx, ev, (eval1, eval2) =>
        s"(${CodeGenerator.javaType(dataType)})($eval1 $symbol $eval2)")
    case IntegerType | LongType if failOnError && exactMathMethod.isDefined =>
      nullSafeCodeGen(ctx, ev, (eval1, eval2) => {
        val errorContext = getContextOrNullCode(ctx)
        val mathUtils = MathUtils.getClass.getCanonicalName.stripSuffix("$")
        s"""
           |${ev.value} = $mathUtils.${exactMathMethod.get}($eval1, $eval2, $errorContext);
         """.stripMargin
      })

    case IntegerType | LongType | DoubleType | FloatType =>
      // When Double/Float overflows, there can be 2 cases:
      // - precision loss: according to SQL standard, the number is truncated;
      // - returns (+/-)Infinite: same behavior also other DBs have (e.g. Postgres)
      nullSafeCodeGen(ctx, ev, (eval1, eval2) => {
        s"""
           |${ev.value} = $eval1 $symbol $eval2;
         """.stripMargin
      })
  }

  override def nullSafeCodeGen(
      ctx: CodegenContext,
      ev: ExprCode,
      f: (String, String) => String): ExprCode = {
    if (evalMode == EvalMode.TRY) {
      val tryBlock: (String, String) => String = (eval1, eval2) => {
        s"""
           |try {
           | ${f(eval1, eval2)}
           |} catch (Exception e) {
           | ${ev.isNull} = true;
           |}
           |""".stripMargin
      }
      super.nullSafeCodeGen(ctx, ev, tryBlock)
    } else {
      super.nullSafeCodeGen(ctx, ev, f)
    }
  }

  override def eval(input: InternalRow): Any = {
    val value1 = left.eval(input)
    if (value1 == null) {
      null
    } else {
      val value2 = right.eval(input)
      if (value2 == null) {
        null
      } else {
        if (evalMode == EvalMode.TRY) {
          try {
            nullSafeEval(value1, value2)
          } catch {
            case _: Exception =>
              null
          }
        } else {
          nullSafeEval(value1, value2)
        }
      }
    }
  }
}

object BinaryArithmetic {
  def unapply(e: BinaryArithmetic): Option[(Expression, Expression)] = Some((e.left, e.right))

  /**
   * Whether this resolved `Add` or `Multiply` step rounds or is capped, so that re-associating a
   * chain of them can change its value. Floating-point steps round. A decimal step is capped at
   * the maximum precision when its uncapped result precision (see `resultDecimalType`) exceeds
   * it; otherwise the step is exact. A capped operand always caps its parent, so the exact steps
   * of a chain sit below its capped ones and can still be re-associated.
   *
   * Integral and interval chains are not covered, although their association can decide an
   * overflow error in ANSI mode or a NULL in TRY mode (SPARK-62225).
   */
  private[sql] def isNonAssociative(e: BinaryArithmetic): Boolean =
    (e.left.dataType, e.right.dataType) match {
      case (FloatType | DoubleType, _) => true
      case (DecimalType.Fixed(p1, s1), DecimalType.Fixed(p2, s2)) =>
        val uncappedPrecision = e match {
          case _: Add => max(s1, s2) + max(p1 - s1, p2 - s2) + 1
          case _: Multiply => p1 + p2 + 1
        }
        uncappedPrecision > DecimalType.MAX_PRECISION
      case _ => false
    }

  /** Whether `e` is not associative and its canonical form has to keep how it is associated. */
  private[expressions] def keepsAssociation(e: BinaryArithmetic): Boolean =
    !e.evalContext.reassociateInexactArithmetic && e.resolved && isNonAssociative(e)

  /** Equality of two `Add` or two `Multiply`, including their re-association setting. */
  private[expressions] def sameOperator(x: BinaryArithmetic, y: BinaryArithmetic): Boolean =
    (x eq y) || (x.evalContext == y.evalContext &&
      x.evalContext.reassociateInexactArithmetic == y.evalContext.reassociateInexactArithmetic &&
      x.left == y.left && x.right == y.right)

  /**
   * How a chain of `Add` or `Multiply` associates its operands, up to swapping the two operands of
   * a step. An operand is identified by its position among the sorted canonical operands of the
   * chain. A step that is not associative has two `children`. An operand, and a subtree of exact
   * decimal steps, which can be re-associated, only have a `label`.
   */
  private[expressions] final class Association private[BinaryArithmetic](
      private val size: Int,
      private val label: Seq[Int],
      private val children: Option[(Association, Association)]) {

    override def equals(other: Any): Boolean = other match {
      case that: Association => Association.compare(List((this, that))) == 0
      case _ => false
    }

    override def hashCode(): Int = size
  }

  private object Association {
    private val labelOrdering = Ordering.Implicits.seqOrdering[Seq, Int]

    def operand(position: Int): Association = new Association(1, Seq(position), None)

    // The type of the subtree decides how the step above it rounds.
    def exactSteps(dataType: DataType, l: Association, r: Association): Association = {
      val DecimalType.Fixed(precision, scale) = dataType
      new Association(
        l.size + r.size, Seq(precision, scale) ++ (positions(l) ++ positions(r)).sorted, None)
    }

    def inexactStep(l: Association, r: Association): Association = {
      val ordered = if (compare(List((l, r))) <= 0) (l, r) else (r, l)
      new Association(l.size + r.size, Nil, Some(ordered))
    }

    private def positions(a: Association): Seq[Int] = if (a.size == 1) a.label else a.label.drop(2)

    // Not recursive through the chain, which can be deep.
    @tailrec
    def compare(pairs: List[(Association, Association)]): Int = pairs match {
      case Nil => 0
      case (x, y) :: rest if x eq y => compare(rest)
      case (x, y) :: rest =>
        val bySize = Integer.compare(x.size, y.size)
        val result = if (bySize != 0) bySize else labelOrdering.compare(x.label, y.label)
        if (result != 0) {
          result
        } else {
          (x.children, y.children) match {
            case (Some((xl, xr)), Some((yl, yr))) => compare((xl, yl) :: (xr, yr) :: rest)
            case _ => compare(rest)
          }
        }
    }
  }

  /** Orders two chains of equal operands by how they associate them. None is the lowest. */
  private[expressions] def compareAssociations(
      x: Option[Association], y: Option[Association]): Int = (x, y) match {
    case (Some(xa), Some(ya)) => Association.compare(List((xa, ya)))
    case _ => java.lang.Boolean.compare(x.isDefined, y.isDefined)
  }

  private def isStepOf(root: BinaryArithmetic)(e: Expression): Boolean =
    e.getClass == root.getClass && e.asInstanceOf[BinaryArithmetic].evalContext == root.evalContext

  /** The operators and the operands of the chain that `root.canonicalized` gathers. */
  private def gatherChain(root: BinaryArithmetic): (Seq[BinaryArithmetic], Seq[Expression]) = {
    val steps = mutable.ArrayBuffer[BinaryArithmetic]()
    val operands = mutable.ArrayBuffer[Expression]()
    // In the order of `gatherCommutative`, which decides the order of operands of equal hashes.
    val queue = mutable.Queue[Expression](root)
    while (queue.nonEmpty) {
      val e = queue.dequeue()
      if (isStepOf(root)(e)) {
        steps += e.asInstanceOf[BinaryArithmetic]
        queue ++= e.children
      } else {
        operands += e
      }
    }
    (steps.toSeq, operands.toSeq)
  }

  /**
   * The position among the sorted canonical operands of the chain of `root` for each operand that
   * `gatherChain` returns. Equal operands have the same position.
   */
  private[expressions] def operandPositions(root: BinaryArithmetic): Array[Int] = {
    val operands = gatherChain(root)._2.map(_.canonicalized)
    val positions = mutable.HashMap[Expression, Int]()
    CanonicalOrdering.sort(operands).zipWithIndex.foreach { case (operand, i) =>
      positions.getOrElseUpdate(operand, i)
    }
    operands.map(positions).toArray
  }

  /**
   * The [[Association]] of the chain of operators that `root.canonicalized` gathers, or None if
   * the chain can be re-associated. `positions` are the `operandPositions` of the chain.
   */
  private[expressions] def association(
      root: BinaryArithmetic,
      positions: => Array[Int]): Option[Association] = {
    var first: Expression = root
    while (isStepOf(root)(first)) first = first.asInstanceOf[BinaryArithmetic].left
    val canBeInexact = first.resolved && (first.dataType match {
      case FloatType | DoubleType | _: DecimalType => true
      case _ => false
    })
    if (root.evalContext.reassociateInexactArithmetic || !canBeInexact) {
      None
    } else {
      val (steps, operands) = gatherChain(root)
      // Bottom-up, so that neither this nor `keepsAssociation` recurses through a deep chain.
      if (!steps.reverseIterator.forall(_.resolved) || !keepsAssociation(root)) {
        None
      } else {
        val associations = new java.util.IdentityHashMap[Expression, Association]()
        operands.zip(positions).foreach { case (operand, position) =>
          associations.put(operand, Association.operand(position))
        }
        steps.reverseIterator.foreach { step =>
          val (l, r) = (associations.get(step.left), associations.get(step.right))
          associations.put(step, if (isNonAssociative(step)) {
            Association.inexactStep(l, r)
          } else {
            Association.exactSteps(step.dataType, l, r)
          })
        }
        Some(associations.get(root))
      }
    }
  }

  /**
   * Whether some association of `operands`, the decimal operands of a chain of `Add`, has a step
   * that is capped, even if the steps of the chain itself are exact.
   */
  private[sql] def canCapDecimalSum(operands: Seq[Expression]): Boolean = {
    val types = operands.map(_.dataType).collect { case d: DecimalType => d }
    // Adding the other operands one by one to the one with the most integral digits.
    types.nonEmpty && types.map(_.scale).max + types.map(t => t.precision - t.scale).max +
      types.size - 1 > DecimalType.MAX_PRECISION
  }
}

@ExpressionDescription(
  usage = "expr1 _FUNC_ expr2 - Returns `expr1`+`expr2`.",
  arguments = """
    Arguments:
      * expr1 - The first addend.
        An expression that evaluates to a numeric, interval, date, timestamp, or time.
      * expr2 - The second addend.
        An expression that evaluates to a numeric, interval, date, timestamp, or time.
  """,
  examples = """
    Examples:
      > SELECT 1 _FUNC_ 2;
       3
  """,
  since = "1.0.0",
  group = "math_funcs")
case class Add(
    left: Expression,
    right: Expression,
    evalContext: NumericEvalContext = NumericEvalContext.fromSQLConf(SQLConf.get))
  extends BinaryArithmetic
  with CommutativeExpression {

  def this(left: Expression, right: Expression) =
    this(left, right, NumericEvalContext.fromSQLConf(SQLConf.get))

  // Outside ANSI mode, it wraps an integral overflow in LEGACY mode and returns NULL for it in TRY
  // mode, and returns NULL on a decimal overflow. Over FLOAT and DOUBLE, it does not check for an
  // overflow in ANSI mode either, and returns an infinity or NaN; over DECIMAL, it does.
  override def isTotal: Boolean =
    hasTotalNumericOperands && (evalMode != EvalMode.ANSI || hasFloatOrDoubleOperands)

  override def inputType: AbstractDataType = TypeCollection.NumericAndInterval

  override def symbol: String = "+"

  override def decimalMethod: String = "$plus"

  // scalastyle:off
  // The formula follows Hive which is based on the SQL standard and MS SQL:
  // https://cwiki.apache.org/confluence/download/attachments/27362075/Hive_Decimal_Precision_Scale_Support.pdf
  // https://msdn.microsoft.com/en-us/library/ms190476.aspx
  // Result Precision: max(s1, s2) + max(p1-s1, p2-s2) + 1
  // Result Scale:     max(s1, s2)
  // scalastyle:on
  override def resultDecimalType(p1: Int, s1: Int, p2: Int, s2: Int): DecimalType = {
    val resultScale = max(s1, s2)
    val resultPrecision = max(p1 - s1, p2 - s2) + resultScale + 1
    if (allowPrecisionLoss) {
      DecimalType.adjustPrecisionScale(resultPrecision, resultScale)
    } else {
      DecimalType.bounded(resultPrecision, resultScale)
    }
  }

  override def calendarIntervalMethod: String = if (failOnError) "addExact" else "add"

  private lazy val numeric = TypeUtils.getNumeric(dataType, failOnError)

  protected override def nullSafeEval(input1: Any, input2: Any): Any = dataType match {
    case DecimalType.Fixed(precision, scale) =>
      checkDecimalOverflow(numeric.plus(input1, input2).asInstanceOf[Decimal], precision, scale)
    case CalendarIntervalType if failOnError =>
      IntervalUtils.addExact(
        input1.asInstanceOf[CalendarInterval], input2.asInstanceOf[CalendarInterval])
    case CalendarIntervalType =>
      IntervalUtils.add(
        input1.asInstanceOf[CalendarInterval], input2.asInstanceOf[CalendarInterval])
    case _: DayTimeIntervalType =>
      IntervalMathUtils.addExact(input1.asInstanceOf[Long], input2.asInstanceOf[Long])
    case _: YearMonthIntervalType =>
      IntervalMathUtils.addExact(input1.asInstanceOf[Int], input2.asInstanceOf[Int])
    case _: IntegerType if failOnError =>
      MathUtils.addExact(input1.asInstanceOf[Int], input2.asInstanceOf[Int], getContextOrNull())
    case _: LongType if failOnError =>
      MathUtils.addExact(input1.asInstanceOf[Long], input2.asInstanceOf[Long], getContextOrNull())
    case _ => numeric.plus(input1, input2)
  }

  override def exactMathMethod: Option[String] = Some("addExact")

  override protected def withNewChildrenInternal(newLeft: Expression, newRight: Expression): Add =
    copy(left = newLeft, right = newRight)

  override def equals(other: Any): Boolean = other match {
    case that: Add => BinaryArithmetic.sameOperator(this, that)
    case _ => false
  }

  override def hashCode(): Int = super.hashCode()

  override lazy val canonicalized: Expression = {
    // Canonical forms do not depend on the re-association setting, except for the chains that keep
    // their association.
    val canonicalContext = evalContext.withReassociateInexactArithmetic(false)
    val reorderResult = buildCanonicalizedPlan(
      { case Add(l, r, em) if em == evalContext => Seq(l, r) },
      { case (l: Expression, r: Expression) => Add(l, r, canonicalContext)},
      Some(canonicalContext),
      BinaryArithmetic.keepsAssociation(this)
    )
    if (resolved && reorderResult.resolved && reorderResult.dataType == dataType) {
      reorderResult
    } else {
      // SPARK-40903: Avoid reordering decimal Add for canonicalization if the result data type is
      // changed, which may cause data checking error within ComplexTypeMergingExpression.
      Add(left.canonicalized, right.canonicalized, canonicalContext)
    }
  }
}

object Add {
  def apply(left: Expression, right: Expression, evalMode: EvalMode.Value): Add =
    new Add(left, right, NumericEvalContext(evalMode))
}

@ExpressionDescription(
  usage = "expr1 _FUNC_ expr2 - Returns `expr1`-`expr2`.",
  arguments = """
    Arguments:
      * expr1 - The minuend.
          An expression that evaluates to a numeric, interval, date, timestamp, or time.
      * expr2 - The subtrahend.
          An expression that evaluates to a numeric, interval, date, timestamp, or time.
  """,
  examples = """
    Examples:
      > SELECT 2 _FUNC_ 1;
       1
  """,
  since = "1.0.0",
  group = "math_funcs")
case class Subtract(
    left: Expression,
    right: Expression,
    evalContext: NumericEvalContext = NumericEvalContext.fromSQLConf(SQLConf.get))
  extends BinaryArithmetic {

  def this(left: Expression, right: Expression) =
    this(left, right, NumericEvalContext.fromSQLConf(SQLConf.get))

  // Outside ANSI mode, it wraps an integral overflow in LEGACY mode and returns NULL for it in TRY
  // mode, and returns NULL on a decimal overflow. Over FLOAT and DOUBLE, it does not check for an
  // overflow in ANSI mode either, and returns an infinity or NaN; over DECIMAL, it does.
  override def isTotal: Boolean =
    hasTotalNumericOperands && (evalMode != EvalMode.ANSI || hasFloatOrDoubleOperands)

  override def inputType: AbstractDataType = TypeCollection.NumericAndInterval

  override def symbol: String = "-"

  override def decimalMethod: String = "$minus"

  // scalastyle:off
  // The formula follows Hive which is based on the SQL standard and MS SQL:
  // https://cwiki.apache.org/confluence/download/attachments/27362075/Hive_Decimal_Precision_Scale_Support.pdf
  // https://msdn.microsoft.com/en-us/library/ms190476.aspx
  // Result Precision: max(s1, s2) + max(p1-s1, p2-s2) + 1
  // Result Scale:     max(s1, s2)
  // scalastyle:on
  override def resultDecimalType(p1: Int, s1: Int, p2: Int, s2: Int): DecimalType = {
    val resultScale = max(s1, s2)
    val resultPrecision = max(p1 - s1, p2 - s2) + resultScale + 1
    if (allowPrecisionLoss) {
      DecimalType.adjustPrecisionScale(resultPrecision, resultScale)
    } else {
      DecimalType.bounded(resultPrecision, resultScale)
    }
  }

  override def calendarIntervalMethod: String = if (failOnError) "subtractExact" else "subtract"

  private lazy val numeric = TypeUtils.getNumeric(dataType, failOnError)

  protected override def nullSafeEval(input1: Any, input2: Any): Any = dataType match {
    case DecimalType.Fixed(precision, scale) =>
      checkDecimalOverflow(numeric.minus(input1, input2).asInstanceOf[Decimal], precision, scale)
    case CalendarIntervalType if failOnError =>
      IntervalUtils.subtractExact(
        input1.asInstanceOf[CalendarInterval], input2.asInstanceOf[CalendarInterval])
    case CalendarIntervalType =>
      IntervalUtils.subtract(
        input1.asInstanceOf[CalendarInterval], input2.asInstanceOf[CalendarInterval])
    case _: DayTimeIntervalType =>
      IntervalMathUtils.subtractExact(input1.asInstanceOf[Long], input2.asInstanceOf[Long])
    case _: YearMonthIntervalType =>
      IntervalMathUtils.subtractExact(input1.asInstanceOf[Int], input2.asInstanceOf[Int])
    case _: IntegerType if failOnError =>
      MathUtils.subtractExact(
        input1.asInstanceOf[Int],
        input2.asInstanceOf[Int],
        getContextOrNull())
    case _: LongType if failOnError =>
      MathUtils.subtractExact(
        input1.asInstanceOf[Long],
        input2.asInstanceOf[Long],
        getContextOrNull())
    case _ => numeric.minus(input1, input2)
  }

  override def exactMathMethod: Option[String] = Some("subtractExact")

  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): Subtract = copy(left = newLeft, right = newRight)
}

object Subtract {
  def apply(left: Expression, right: Expression, evalMode: EvalMode.Value): Subtract =
    new Subtract(left, right, NumericEvalContext(evalMode))
}

@ExpressionDescription(
  usage = "expr1 _FUNC_ expr2 - Returns `expr1`*`expr2`.",
  arguments = """
    Arguments:
      * expr1 - The first operand.
        An expression that evaluates to a numeric or interval.
      * expr2 - The second operand.
        An expression that evaluates to a numeric or interval.
  """,
  examples = """
    Examples:
      > SELECT 2 _FUNC_ 3;
       6
  """,
  since = "1.0.0",
  group = "math_funcs")
case class Multiply(
    left: Expression,
    right: Expression,
    evalContext: NumericEvalContext = NumericEvalContext.fromSQLConf(SQLConf.get))
  extends BinaryArithmetic
  with CommutativeExpression {

  def this(left: Expression, right: Expression) =
    this(left, right, NumericEvalContext.fromSQLConf(SQLConf.get))

  // Outside ANSI mode, it wraps an integral overflow in LEGACY mode and returns NULL for it in TRY
  // mode, and returns NULL on a decimal overflow. Over FLOAT and DOUBLE, it does not check for an
  // overflow in ANSI mode either, and returns an infinity or NaN; over DECIMAL, it does.
  override def isTotal: Boolean =
    hasTotalNumericOperands && (evalMode != EvalMode.ANSI || hasFloatOrDoubleOperands)

  override def inputType: AbstractDataType = NumericType

  override def symbol: String = "*"
  override def decimalMethod: String = "$times"

  // scalastyle:off
  // The formula follows Hive which is based on the SQL standard and MS SQL:
  // https://cwiki.apache.org/confluence/download/attachments/27362075/Hive_Decimal_Precision_Scale_Support.pdf
  // https://msdn.microsoft.com/en-us/library/ms190476.aspx
  // Result Precision: p1 + p2 + 1
  // Result Scale:     s1 + s2
  // scalastyle:on
  override def resultDecimalType(p1: Int, s1: Int, p2: Int, s2: Int): DecimalType = {
    val resultScale = s1 + s2
    val resultPrecision = p1 + p2 + 1
    if (allowPrecisionLoss) {
      DecimalType.adjustPrecisionScale(resultPrecision, resultScale)
    } else {
      DecimalType.bounded(resultPrecision, resultScale)
    }
  }

  private lazy val numeric = TypeUtils.getNumeric(dataType, failOnError)

  protected override def nullSafeEval(input1: Any, input2: Any): Any = dataType match {
    case DecimalType.Fixed(precision, scale) =>
      checkDecimalOverflow(numeric.times(input1, input2).asInstanceOf[Decimal], precision, scale)
    case _: IntegerType if failOnError =>
      MathUtils.multiplyExact(
        input1.asInstanceOf[Int],
        input2.asInstanceOf[Int],
        getContextOrNull())
    case _: LongType if failOnError =>
      MathUtils.multiplyExact(
        input1.asInstanceOf[Long],
        input2.asInstanceOf[Long],
        getContextOrNull())
    case _ => numeric.times(input1, input2)
  }

  override def exactMathMethod: Option[String] = Some("multiplyExact")

  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): Multiply = copy(left = newLeft, right = newRight)

  override def equals(other: Any): Boolean = other match {
    case that: Multiply => BinaryArithmetic.sameOperator(this, that)
    case _ => false
  }

  override def hashCode(): Int = super.hashCode()

  override lazy val canonicalized: Expression = {
    val canonicalContext = evalContext.withReassociateInexactArithmetic(false)
    buildCanonicalizedPlan(
      { case Multiply(l, r, ec) if ec == evalContext => Seq(l, r) },
      { case (l: Expression, r: Expression) => Multiply(l, r, canonicalContext) },
      Some(canonicalContext),
      BinaryArithmetic.keepsAssociation(this)
    )
  }
}

object Multiply {
  def apply(left: Expression, right: Expression, evalMode: EvalMode.Value): Multiply =
    new Multiply(left, right, NumericEvalContext(evalMode))
}

// Common base trait for Divide and Remainder, since these two classes are almost identical
trait DivModLike extends BinaryArithmetic {

  /** Java code assigning the checked decimal result to `value`. */
  protected def decimalToDataTypeCodeGen(
      decimalResult: String, value: String, errorContextCode: String): String =
    s"$value = $decimalResult;"

  // Whether we should check overflow or not in ANSI mode.
  protected def checkDivideOverflow: Boolean = false

  override def nullable: Boolean = true

  private lazy val isZero: Any => Boolean = right.dataType match {
    case _: DecimalType => x => x.asInstanceOf[Decimal].isZero
    case _ => x => x == 0
  }

  // Whether the divisor is a non-null and non-zero literal (foldable divisors are already folded
  // to a literal before codegen). When true, the divide-by-zero check is dead code (it can never
  // trigger), so codegen skips emitting both the check and its otherwise-unreachable error-context
  // reference.
  private lazy val divisorIsNonZero: Boolean = right match {
    case Literal(divisor, _) => divisor != null && !isZero(divisor)
    case _ => false
  }

  final override def eval(input: InternalRow): Any = {
    // evaluate right first as we have a chance to skip left if right is 0
    val input2 = right.eval(input)
    if (input2 == null || (!failOnError && isZero(input2))) {
      null
    } else {
      val input1 = left.eval(input)
      if (input1 == null) {
        null
      } else {
        if (isZero(input2)) {
          // when we reach here, failOnError must be true.
          val context = getContextOrNull()
          val ex = this match {
            case _: Remainder => QueryExecutionErrors.remainderByZeroError(context)
            case _: Pmod => QueryExecutionErrors.remainderByZeroError(context)
            case _ => QueryExecutionErrors.divideByZeroError(context)
          }
          throw ex
        }
        if (checkDivideOverflow && input1 == Long.MinValue && input2 == -1) {
          throw QueryExecutionErrors.overflowInIntegralDivideError(getContextOrNull())
        }
        evalOperation(input1, input2)
      }
    }
  }

  def evalOperation(left: Any, right: Any): Any

  /** Java code computing the decimal result that is fed into the overflow check. */
  protected def decimalOperation(eval1: String, eval2: String, scale: Int): String =
    s"$eval1.$decimalMethod($eval2)"

  /**
   * Special case handling due to division/remainder by 0 => null or ArithmeticException.
   */
  protected def divideByZeroErrorCode(ctx: CodegenContext): String = {
    val errorContextCode = getContextOrNullCode(ctx, failOnError)
    this match {
      case _: Remainder => s"QueryExecutionErrors.remainderByZeroError($errorContextCode)"
      case _: Pmod => s"QueryExecutionErrors.remainderByZeroError($errorContextCode)"
      case _ => s"QueryExecutionErrors.divideByZeroError($errorContextCode)"
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val eval1 = left.genCode(ctx)
    val eval2 = right.genCode(ctx)
    val operandsDataType = left.dataType
    val isZero = if (operandsDataType.isInstanceOf[DecimalType]) {
      s"${eval2.value}.isZero()"
    } else {
      s"${eval2.value} == 0"
    }
    val javaType = CodeGenerator.javaType(dataType)
    // Lazy so the error-context reference is only registered when actually emitted; a statically
    // non-zero divisor (see divisorIsNonZero) skips the divide-by-zero check that would use it.
    lazy val errorContextCode = getContextOrNullCode(ctx, failOnError)
    val operation = super.dataType match {
      case DecimalType.Fixed(precision, scale) =>
        val castUtils = classOf[CastUtils].getName
        val decimalValue = ctx.freshName("decimalValue")
        if (failOnError) {
          s"""
             |Decimal $decimalValue = $castUtils.changePrecisionExact(
             |  ${decimalOperation(eval1.value, eval2.value, scale)}, $precision, $scale,
             |  $errorContextCode);
             |${decimalToDataTypeCodeGen(decimalValue, ev.value, errorContextCode)}
             |""".stripMargin
        } else {
          s"""
             |Decimal $decimalValue = $castUtils.changePrecisionOrNull(
             |  ${decimalOperation(eval1.value, eval2.value, scale)}, $precision, $scale);
             |if ($decimalValue != null) {
             |  ${decimalToDataTypeCodeGen(decimalValue, ev.value, errorContextCode)}
             |} else {
             |  ${ev.isNull} = true;
             |}
             |""".stripMargin
        }
      case _ => s"${ev.value} = ($javaType)(${eval1.value} $symbol ${eval2.value});"
    }
    val checkIntegralDivideOverflow = if (checkDivideOverflow) {
      s"""
        |if (${eval1.value} == ${Long.MinValue}L && ${eval2.value} == -1)
        |  throw QueryExecutionErrors.overflowInIntegralDivideError($errorContextCode);
        |""".stripMargin
    } else {
      ""
    }

    // evaluate right first as we have a chance to skip left if right is 0
    if (!left.nullable && !right.nullable) {
      val divisionBody =
        s"""
           |${eval1.code}
           |$checkIntegralDivideOverflow
           |$operation""".stripMargin
      // A statically non-zero divisor makes the zero check dead code, so emit only the division.
      val guardedBody = if (divisorIsNonZero) {
        divisionBody
      } else {
        val divByZero = if (failOnError) {
          s"throw ${divideByZeroErrorCode(ctx)};"
        } else {
          s"${ev.isNull} = true;"
        }
        s"""
           |if ($isZero) {
           |  $divByZero
           |} else {$divisionBody
           |}""".stripMargin
      }
      ev.copy(code = code"""
        ${eval2.code}
        boolean ${ev.isNull} = false;
        $javaType ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
        $guardedBody""")
    } else {
      val nullOnErrorCondition = if (failOnError || divisorIsNonZero) "" else s" || $isZero"
      val failOnErrorBranch = if (failOnError && !divisorIsNonZero) {
        s"if ($isZero) throw ${divideByZeroErrorCode(ctx)};"
      } else {
        ""
      }
      ev.copy(code = code"""
        ${eval2.code}
        boolean ${ev.isNull} = false;
        $javaType ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
        if (${eval2.isNull}$nullOnErrorCondition) {
          ${ev.isNull} = true;
        } else {
          ${eval1.code}
          if (${eval1.isNull}) {
            ${ev.isNull} = true;
          } else {
            $failOnErrorBranch
            $checkIntegralDivideOverflow
            $operation
          }
        }""")
    }
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "expr1 _FUNC_ expr2 - Returns `expr1`/`expr2`. It always performs floating point division.",
  arguments = """
    Arguments:
      * expr1 - The dividend.
        An expression that evaluates to a numeric or interval.
      * expr2 - The divisor.
        An expression that evaluates to a numeric.
  """,
  examples = """
    Examples:
      > SELECT 3 _FUNC_ 2;
       1.5
      > SELECT 2L _FUNC_ 2L;
       1.0
  """,
  since = "1.0.0",
  group = "math_funcs")
// scalastyle:on line.size.limit
case class Divide(
    left: Expression,
    right: Expression,
    evalContext: NumericEvalContext = NumericEvalContext.fromSQLConf(SQLConf.get))
  extends DivModLike {

  def this(left: Expression, right: Expression) =
    this(left, right, NumericEvalContext.fromSQLConf(SQLConf.get))

  // Outside ANSI mode, it returns NULL on a division by zero or a decimal overflow: TRY mode
  // behaves as LEGACY mode here. In ANSI mode, it raises on a zero divisor, also over FLOAT and
  // DOUBLE.
  override def isTotal: Boolean = hasTotalNumericOperands && evalMode != EvalMode.ANSI

  // `try_divide` has exactly the same behavior as the legacy divide, so here it only executes
  // the error code path when `evalMode` is `ANSI`.
  protected override def failOnError: Boolean = evalMode == EvalMode.ANSI

  override def inputType: AbstractDataType = TypeCollection(DoubleType, DecimalType)

  override def symbol: String = "/"
  override def decimalMethod: String = "$div"

  // scalastyle:off
  // The formula follows Hive which is based on the SQL standard and MS SQL:
  // https://cwiki.apache.org/confluence/download/attachments/27362075/Hive_Decimal_Precision_Scale_Support.pdf
  // https://msdn.microsoft.com/en-us/library/ms190476.aspx
  // Result Precision: p1 - s1 + s2 + max(6, s1 + p2 + 1)
  // Result Scale:     max(6, s1 + p2 + 1)
  // scalastyle:on
  override def resultDecimalType(p1: Int, s1: Int, p2: Int, s2: Int): DecimalType = {
    if (allowPrecisionLoss) {
      val intDig = p1 - s1 + s2
      val scale = max(DecimalType.MINIMUM_ADJUSTED_SCALE, s1 + p2 + 1)
      val prec = intDig + scale
      DecimalType.adjustPrecisionScale(prec, scale)
    } else {
      var intDig = min(DecimalType.MAX_SCALE, p1 - s1 + s2)
      var decDig = min(DecimalType.MAX_SCALE, max(DecimalType.MINIMUM_ADJUSTED_SCALE, s1 + p2 + 1))
      val diff = (intDig + decDig) - DecimalType.MAX_SCALE
      if (diff > 0) {
        decDig -= diff / 2 + 1
        intDig = DecimalType.MAX_SCALE - decDig
      }
      DecimalType.bounded(intDig + decDig, decDig)
    }
  }

  // Dividing directly at the result scale returns the same result as dividing at
  // `DecimalType.MAX_SCALE + 1` and then rounding to the result scale, but with a single
  // division that stays in the compact representation when the quotient fits in a Long.
  override protected def decimalOperation(eval1: String, eval2: String, scale: Int): String =
    s"$eval1.div($eval2, $scale)"

  private lazy val div: (Any, Any) => Any = dataType match {
    case DecimalType.Fixed(precision, scale) =>
      (l, r) => {
        val value = l.asInstanceOf[Decimal].div(r.asInstanceOf[Decimal], scale)
        checkDecimalOverflow(value, precision, scale)
      }
    case ft: FractionalType => PhysicalFractionalType.fractional(ft).div
  }

  override def evalOperation(left: Any, right: Any): Any = div(left, right)

  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): Divide = copy(left = newLeft, right = newRight)
}

object Divide {
  def apply(left: Expression, right: Expression, evalMode: EvalMode.Value): Divide =
    new Divide(left, right, NumericEvalContext(evalMode))
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "expr1 _FUNC_ expr2 - Divide `expr1` by `expr2`. It returns NULL if an operand is NULL or `expr2` is 0. The result is casted to long.",
  arguments = """
    Arguments:
      * expr1 - The dividend to be divided.
        An expression that evaluates to an integral, decimal, or interval.
      * expr2 - The divisor to divide by.
        An expression that evaluates to an integral, decimal, or interval.
  """,
  examples = """
    Examples:
      > SELECT 3 _FUNC_ 2;
       1
      > SELECT INTERVAL '1-1' YEAR TO MONTH _FUNC_ INTERVAL '-1' MONTH;
       -13
  """,
  since = "3.0.0",
  group = "math_funcs")
// scalastyle:on line.size.limit
case class IntegralDivide(
    left: Expression,
    right: Expression,
    evalContext: NumericEvalContext = NumericEvalContext.fromSQLConf(SQLConf.get))
  extends DivModLike {

  def this(left: Expression, right: Expression) = this(left, right,
    NumericEvalContext.fromSQLConf(SQLConf.get))

  // Only in LEGACY mode: it overrides `eval` without the catch of TRY mode, and checks a zero
  // divisor there as in ANSI mode.
  override def isTotal: Boolean = hasTotalNumericOperands && evalMode == EvalMode.LEGACY

  override def checkDivideOverflow: Boolean = left.dataType match {
    case LongType if failOnError => true
    case _ => false
  }

  override def inputType: AbstractDataType = TypeCollection(
    LongType, DecimalType, YearMonthIntervalType, DayTimeIntervalType)

  override def dataType: DataType = LongType

  override def symbol: String = "/"
  override def decimalMethod: String = "quot"

  // A decimal quotient that fits the decimal result type can still overflow a long when the
  // type has more digits than a long can always hold.
  private lazy val checkDecimalToLongOverflow: Boolean = failOnError && (super.dataType match {
    case DecimalType.Fixed(precision, _) => precision > Decimal.MAX_LONG_DIGITS
    case _ => false
  })

  override def decimalToDataTypeCodeGen(
      decimalResult: String, value: String, errorContextCode: String): String = {
    val checkLongOverflow = if (checkDecimalToLongOverflow) {
      s"""
         |if ($decimalResult.toJavaBigInteger().bitLength() > 63) {
         |  throw QueryExecutionErrors.overflowInIntegralDivideError($errorContextCode);
         |}""".stripMargin
    } else {
      ""
    }
    s"$checkLongOverflow\n$value = $decimalResult.toLong();"
  }

  override def resultDecimalType(p1: Int, s1: Int, p2: Int, s2: Int): DecimalType = {
    // This follows division rule
    val intDig = p1 - s1 + s2
    // No precision loss can happen as the result scale is 0.
    // If intDig is 0 that means the result data is 0, to be safe we use decimal(1, 0)
    // to represent 0.
    DecimalType.bounded(if (intDig == 0) 1 else intDig, 0)
  }

  override def sqlOperator: String = "div"

  private lazy val div: (Any, Any) => Any = {
    val integral = left.dataType match {
      case i: IntegralType =>
        PhysicalIntegralType.integral(i)
      case DecimalType.Fixed(p, s) =>
        PhysicalDecimalType(p, s).asIntegral.asInstanceOf[Integral[Any]]
      case _: YearMonthIntervalType =>
        PhysicalIntegerType.integral.asInstanceOf[Integral[Any]]
      case _: DayTimeIntervalType =>
        PhysicalLongType.integral.asInstanceOf[Integral[Any]]
    }
    (x, y) => {
      val res = super.dataType match {
        case DecimalType.Fixed(precision, scale) =>
          checkDecimalOverflow(integral.quot(x, y).asInstanceOf[Decimal], precision, scale)
        case _ => integral.quot(x, y)
      }
      if (res == null) {
        null
      } else {
        if (checkDecimalToLongOverflow &&
            res.asInstanceOf[Decimal].toJavaBigInteger.bitLength > 63) {
          throw QueryExecutionErrors.overflowInIntegralDivideError(getContextOrNull())
        }
        integral.toLong(res)
      }
    }
  }

  override def evalOperation(left: Any, right: Any): Any = div(left, right)

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): IntegralDivide =
    copy(left = newLeft, right = newRight)
}

object IntegralDivide {
  def apply(left: Expression, right: Expression, evalMode: EvalMode.Value): IntegralDivide =
    new IntegralDivide(left, right, NumericEvalContext(evalMode))
}

@ExpressionDescription(
  usage = "expr1 % expr2, or mod(expr1, expr2) - Returns the remainder after `expr1`/`expr2`.",
  arguments = """
    Arguments:
      * expr1 - The dividend.
        An expression that evaluates to a numeric.
      * expr2 - The divisor.
        An expression that evaluates to a numeric.
  """,
  examples = """
    Examples:
      > SELECT 2 % 1.8;
       0.2
      > SELECT MOD(2, 1.8);
       0.2
  """,
  since = "1.0.0",
  group = "math_funcs")
case class Remainder(
    left: Expression,
    right: Expression,
    evalContext: NumericEvalContext = NumericEvalContext.fromSQLConf(SQLConf.get))
  extends DivModLike {

  def this(left: Expression, right: Expression) =
    this(left, right, NumericEvalContext.fromSQLConf(SQLConf.get))

  // Outside ANSI mode, it returns NULL on a division by zero or a decimal overflow: TRY mode
  // behaves as LEGACY mode here. In ANSI mode, it raises on a zero divisor, also over FLOAT and
  // DOUBLE.
  override def isTotal: Boolean = hasTotalNumericOperands && evalMode != EvalMode.ANSI

  override def inputType: AbstractDataType = NumericType

  // `try_mod` has exactly the same behavior as the legacy divide, so here it only executes
  // the error code path when `evalMode` is `ANSI`.
  protected override def failOnError: Boolean = evalMode == EvalMode.ANSI

  override def symbol: String = "%"
  override def decimalMethod: String = "remainder"

  // scalastyle:off
  // The formula follows Hive which is based on the SQL standard and MS SQL:
  // https://cwiki.apache.org/confluence/download/attachments/27362075/Hive_Decimal_Precision_Scale_Support.pdf
  // https://msdn.microsoft.com/en-us/library/ms190476.aspx
  // Result Precision: min(p1-s1, p2-s2) + max(s1, s2)
  // Result Scale:     max(s1, s2)
  // scalastyle:on
  override def resultDecimalType(p1: Int, s1: Int, p2: Int, s2: Int): DecimalType = {
    val resultScale = max(s1, s2)
    val resultPrecision = min(p1 - s1, p2 - s2) + resultScale
    if (allowPrecisionLoss) {
      DecimalType.adjustPrecisionScale(resultPrecision, resultScale)
    } else {
      DecimalType.bounded(resultPrecision, resultScale)
    }
  }

  override def toString: String = {
    getTagValue(FunctionRegistry.FUNC_ALIAS).getOrElse(sqlOperator) match {
      case operator if operator == sqlOperator => s"($left $sqlOperator $right)"
      case funcName => s"$funcName($left, $right)"
    }
  }
  override def sql: String = {
    getTagValue(FunctionRegistry.FUNC_ALIAS).getOrElse(sqlOperator) match {
      case operator if operator == sqlOperator => s"(${left.sql} $sqlOperator ${right.sql})"
      case funcName => s"$funcName(${left.sql}, ${right.sql})"
    }
  }

  private lazy val mod: (Any, Any) => Any = dataType match {
    // special cases to make float/double primitive types faster
    case DoubleType =>
      (left, right) => left.asInstanceOf[Double] % right.asInstanceOf[Double]
    case FloatType =>
      (left, right) => left.asInstanceOf[Float] % right.asInstanceOf[Float]

    // catch-all cases
    case i: IntegralType =>
      val integral = PhysicalIntegralType.integral(i)
      (left, right) => integral.rem(left, right)

    case d @ DecimalType.Fixed(precision, scale) =>
      val integral = PhysicalDecimalType(precision, scale).asIntegral.asInstanceOf[Integral[Any]]
      (left, right) =>
        checkDecimalOverflow(integral.rem(left, right).asInstanceOf[Decimal], precision, scale)
  }

  override def evalOperation(left: Any, right: Any): Any = mod(left, right)

  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): Remainder = copy(left = newLeft, right = newRight)
}

object Remainder {
  def apply(left: Expression, right: Expression, evalMode: EvalMode.Value): Remainder =
    new Remainder(left, right, NumericEvalContext(evalMode))
}

@ExpressionDescription(
  usage = "_FUNC_(expr1, expr2) - Returns the positive value of `expr1` mod `expr2`.",
  arguments = """
    Arguments:
      * expr1 - The dividend.
        An expression that evaluates to a numeric.
      * expr2 - The divisor.
        An expression that evaluates to a numeric.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(10, 3);
       1
      > SELECT _FUNC_(-10, 3);
       2
  """,
  since = "1.5.0",
  group = "math_funcs")
case class Pmod(
    left: Expression,
    right: Expression,
    evalContext: NumericEvalContext = NumericEvalContext.fromSQLConf(SQLConf.get))
  extends BinaryArithmetic {

  def this(left: Expression, right: Expression) =
    this(left, right, NumericEvalContext.fromSQLConf(SQLConf.get))

  // Only in LEGACY mode: it overrides `eval` without the catch of TRY mode, and checks a zero
  // divisor there as in ANSI mode.
  override def isTotal: Boolean = hasTotalNumericOperands && evalMode == EvalMode.LEGACY

  override def toString: String = s"pmod($left, $right)"

  override def symbol: String = "pmod"

  override def inputType: AbstractDataType = NumericType

  override def nullable: Boolean = true

  override def decimalMethod: String = "remainder"

  // This follows Remainder rule
  override def resultDecimalType(p1: Int, s1: Int, p2: Int, s2: Int): DecimalType = {
    val resultScale = max(s1, s2)
    val resultPrecision = min(p1 - s1, p2 - s2) + resultScale
    if (allowPrecisionLoss) {
      DecimalType.adjustPrecisionScale(resultPrecision, resultScale)
    } else {
      DecimalType.bounded(resultPrecision, resultScale)
    }
  }

  private lazy val isZero: Any => Boolean = right.dataType match {
    case _: DecimalType => x => x.asInstanceOf[Decimal].isZero
    case _ => x => x == 0
  }

  // Whether the divisor is a non-null and non-zero literal (foldable divisors are already folded
  // to a literal before codegen). When true, the remainder-by-zero check is dead code, so codegen
  // skips emitting it.
  private lazy val divisorIsNonZero: Boolean = right match {
    case Literal(divisor, _) => divisor != null && !isZero(divisor)
    case _ => false
  }

  private lazy val pmodFunc: (Any, Any) => Any = dataType match {
    case _: IntegerType => (l, r) => MathUtils.pmod(l.asInstanceOf[Int], r.asInstanceOf[Int])
    case _: LongType => (l, r) => MathUtils.pmod(l.asInstanceOf[Long], r.asInstanceOf[Long])
    case _: ShortType => (l, r) => MathUtils.pmod(l.asInstanceOf[Short], r.asInstanceOf[Short])
    case _: ByteType => (l, r) => MathUtils.pmod(l.asInstanceOf[Byte], r.asInstanceOf[Byte])
    case _: FloatType => (l, r) => MathUtils.pmod(l.asInstanceOf[Float], r.asInstanceOf[Float])
    case _: DoubleType => (l, r) => MathUtils.pmod(l.asInstanceOf[Double], r.asInstanceOf[Double])
    case DecimalType.Fixed(precision, scale) => (l, r) => checkDecimalOverflow(
      pmod(l.asInstanceOf[Decimal], r.asInstanceOf[Decimal]), precision, scale)
  }

  final override def eval(input: InternalRow): Any = {
    // evaluate right first as we have a chance to skip left if right is 0
    val input2 = right.eval(input)
    if (input2 == null || (!failOnError && isZero(input2))) {
      null
    } else {
      val input1 = left.eval(input)
      if (input1 == null) {
        null
      } else {
        if (isZero(input2)) {
          // when we reach here, failOnError must bet true.
          throw QueryExecutionErrors.remainderByZeroError(getContextOrNull())
        }
        pmodFunc(input1, input2)
      }
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val eval1 = left.genCode(ctx)
    val eval2 = right.genCode(ctx)
    val isZero = if (dataType.isInstanceOf[DecimalType]) {
      s"${eval2.value}.isZero()"
    } else {
      s"${eval2.value} == 0"
    }
    val remainder = ctx.freshName("remainder")
    val javaType = CodeGenerator.javaType(dataType)
    // Lazy so the error-context reference is only registered when actually emitted; a statically
    // non-zero divisor (see divisorIsNonZero) skips the remainder-by-zero check that would use it.
    lazy val errorContext = getContextOrNullCode(ctx)
    val mathUtils = MathUtils.getClass.getCanonicalName.stripSuffix("$")
    val result = dataType match {
      case DecimalType.Fixed(precision, scale) =>
        val decimalAdd = "$plus"
        s"""
           |$javaType $remainder = ${eval1.value}.$decimalMethod(${eval2.value});
           |if ($remainder.compare(new org.apache.spark.sql.types.Decimal().set(0)) < 0) {
           |  ${ev.value}=($remainder.$decimalAdd(${eval2.value})).$decimalMethod(${eval2.value});
           |} else {
           |  ${ev.value}=$remainder;
           |}
           |${ev.value} = ${ev.value}.toPrecision(
           |  $precision, $scale, Decimal.ROUND_HALF_UP(), ${!failOnError}, $errorContext);
           |${ev.isNull} = ${ev.value} == null;
           |""".stripMargin

      // The positive-modulo arithmetic has the same semantics for every primitive numeric type,
      // so delegate to the shared MathUtils.pmod helper (also used by the eval path) instead of
      // emitting the remainder/adjust block inline. The byte/short overloads compute in int and
      // narrow the result back.
      case _ =>
        s"${ev.value} = $mathUtils.pmod(${eval1.value}, ${eval2.value});"
    }

    // evaluate right first as we have a chance to skip left if right is 0
    if (!left.nullable && !right.nullable) {
      val remainderBody =
        s"""
           |${eval1.code}
           |$result""".stripMargin
      // A statically non-zero divisor makes the zero check dead code, so emit only the remainder.
      val guardedBody = if (divisorIsNonZero) {
        remainderBody
      } else {
        val divByZero = if (failOnError) {
          s"throw QueryExecutionErrors.remainderByZeroError($errorContext);"
        } else {
          s"${ev.isNull} = true;"
        }
        s"""
           |if ($isZero) {
           |  $divByZero
           |} else {$remainderBody
           |}""".stripMargin
      }
      ev.copy(code = code"""
        ${eval2.code}
        boolean ${ev.isNull} = false;
        $javaType ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
        $guardedBody""")
    } else {
      val nullOnErrorCondition = if (failOnError || divisorIsNonZero) "" else s" || $isZero"
      val failOnErrorBranch = if (failOnError && !divisorIsNonZero) {
        s"if ($isZero) throw QueryExecutionErrors.remainderByZeroError($errorContext);"
      } else {
        ""
      }
      ev.copy(code = code"""
        ${eval2.code}
        boolean ${ev.isNull} = false;
        $javaType ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
        if (${eval2.isNull}$nullOnErrorCondition) {
          ${ev.isNull} = true;
        } else {
          ${eval1.code}
          if (${eval1.isNull}) {
            ${ev.isNull} = true;
          } else {
            $failOnErrorBranch
            $result
          }
        }""")
    }
  }

  private def pmod(a: Decimal, n: Decimal): Decimal = {
    val r = a % n
    if (r != null && r.compare(Decimal.ZERO) < 0) {(r + n) % n} else r
  }

  override def sql: String = s"$prettyName(${left.sql}, ${right.sql})"

  override protected def withNewChildrenInternal(newLeft: Expression, newRight: Expression): Pmod =
    copy(left = newLeft, right = newRight)
}

object Pmod {
  def apply(left: Expression, right: Expression, evalMode: EvalMode.Value): Pmod =
    new Pmod(left, right, NumericEvalContext(evalMode))
}

/**
 * Python-style modulo for pandas API on Spark, registered as the internal function `pandas_mod`.
 * The result takes the sign of the divisor, as Python's and NumPy's `%` do, and a zero or null
 * divisor gives null in every evaluation mode. Each operand is evaluated once per row.
 *
 * A decimal result has the type that `((left % right) + right) % right` has, and is computed
 * exactly before it is rounded half-up to that type once. Other results have the type of `%`.
 */
case class PandasMod(
    left: Expression,
    right: Expression,
    evalContext: NumericEvalContext = NumericEvalContext.fromSQLConf(SQLConf.get))
  extends BinaryArithmetic {

  def this(left: Expression, right: Expression) =
    this(left, right, NumericEvalContext.fromSQLConf(SQLConf.get))

  override def inputType: AbstractDataType = NumericType

  override def symbol: String = "pandas_mod"

  override def prettyName: String = "pandas_mod"

  override def nullable: Boolean = true

  // A zero divisor gives null in every mode, so only a decimal overflow can fail, under ANSI.
  protected override def failOnError: Boolean = evalMode == EvalMode.ANSI

  override def resultDecimalType(p1: Int, s1: Int, p2: Int, s2: Int): DecimalType = {
    val l = Literal(null, DecimalType(p1, s1))
    val r = Literal(null, DecimalType(p2, s2))
    Remainder(Add(Remainder(l, r, evalContext), r, evalContext), r, evalContext)
      .dataType.asInstanceOf[DecimalType]
  }

  private lazy val isZero: Any => Boolean = right.dataType match {
    case _: DecimalType => x => x.asInstanceOf[Decimal].isZero
    case _ => x => x == 0
  }

  private lazy val modFunc: (Any, Any) => Any = dataType match {
    case IntegerType => (l, r) => MathUtils.pythonMod(l.asInstanceOf[Int], r.asInstanceOf[Int])
    case LongType => (l, r) => MathUtils.pythonMod(l.asInstanceOf[Long], r.asInstanceOf[Long])
    case ShortType => (l, r) => MathUtils.pythonMod(l.asInstanceOf[Short], r.asInstanceOf[Short])
    case ByteType => (l, r) => MathUtils.pythonMod(l.asInstanceOf[Byte], r.asInstanceOf[Byte])
    case FloatType => (l, r) => MathUtils.pythonMod(l.asInstanceOf[Float], r.asInstanceOf[Float])
    case DoubleType =>
      (l, r) => MathUtils.pythonMod(l.asInstanceOf[Double], r.asInstanceOf[Double])
    case DecimalType.Fixed(precision, scale) => (l, r) => checkDecimalOverflow(
      MathUtils.pythonMod(l.asInstanceOf[Decimal], r.asInstanceOf[Decimal]), precision, scale)
  }

  final override def eval(input: InternalRow): Any = {
    // Evaluate the divisor first, to skip the dividend for a zero or null divisor.
    val input2 = right.eval(input)
    if (input2 == null || isZero(input2)) {
      null
    } else {
      val input1 = left.eval(input)
      if (input1 == null) null else modFunc(input1, input2)
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val eval1 = left.genCode(ctx)
    val eval2 = right.genCode(ctx)
    val isZero = if (right.dataType.isInstanceOf[DecimalType]) {
      s"${eval2.value}.isZero()"
    } else {
      s"${eval2.value} == 0"
    }
    val javaType = CodeGenerator.javaType(dataType)
    val mathUtils = MathUtils.getClass.getCanonicalName.stripSuffix("$")
    val result = dataType match {
      case DecimalType.Fixed(precision, scale) =>
        val errorContext = getContextOrNullCode(ctx, failOnError)
        s"""
           |${ev.value} = $mathUtils.pythonMod(${eval1.value}, ${eval2.value}).toPrecision(
           |  $precision, $scale, Decimal.ROUND_HALF_UP(), ${!failOnError}, $errorContext);
           |${ev.isNull} = ${ev.value} == null;
           |""".stripMargin
      case _ =>
        s"${ev.value} = $mathUtils.pythonMod(${eval1.value}, ${eval2.value});"
    }
    // Evaluate the divisor first, to skip the dividend for a zero or null divisor.
    ev.copy(code = code"""
      ${eval2.code}
      boolean ${ev.isNull} = false;
      $javaType ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
      if (${eval2.isNull} || $isZero) {
        ${ev.isNull} = true;
      } else {
        ${eval1.code}
        if (${eval1.isNull}) {
          ${ev.isNull} = true;
        } else {
          $result
        }
      }""")
  }

  override def toString: String = s"$prettyName($left, $right)"

  override def sql: String = s"$prettyName(${left.sql}, ${right.sql})"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): PandasMod =
    copy(left = newLeft, right = newRight)
}

/**
 * A function that returns the least value of all parameters, skipping null values.
 * It takes at least 2 parameters, and returns null iff all parameters are null.
 */
@ExpressionDescription(
  usage = "_FUNC_(expr, ...) - Returns the least value of all parameters, skipping null values.",
  arguments = """
    Arguments:
      * expr - An expression of any orderable type. At least two expressions must be given,
          and all arguments must share a common type. Null values are skipped; the result is
          null only when all arguments are null.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(10, 9, 2, 4, 3);
       2
  """,
  since = "1.5.0",
  group = "math_funcs")
case class Least(children: Seq[Expression]) extends ComplexTypeMergingExpression
  with CommutativeExpression {

  override def nullable: Boolean = children.forall(_.nullable)
  override def foldable: Boolean = children.forall(_.foldable)
  override def contextIndependentFoldable: Boolean = children.forall(_.contextIndependentFoldable)

  private lazy val ordering = TypeUtils.getInterpretedOrdering(dataType)

  override def checkInputDataTypes(): TypeCheckResult = {
    if (children.length <= 1) {
      throw QueryCompilationErrors.wrongNumArgsError(
        toSQLId(prettyName), Seq("> 1"), children.length
      )
    } else if (!TypeCoercion.haveSameType(inputTypesForMerging)) {
      DataTypeMismatch(
        errorSubClass = "DATA_DIFF_TYPES",
        messageParameters = Map(
          "functionName" -> toSQLId(prettyName),
          "dataType" -> children.map(_.dataType).map(toSQLType).mkString("[", ", ", "]")
        )
      )
    } else {
      TypeUtils.checkForOrderingExpr(dataType, prettyName)
    }
  }

  override def eval(input: InternalRow): Any = {
    children.foldLeft[Any](null)((r, c) => {
      val evalc = c.eval(input)
      if (evalc != null) {
        if (r == null || ordering.lt(evalc, r)) evalc else r
      } else {
        r
      }
    })
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val evalChildren = children.map(_.genCode(ctx))
    ev.isNull = JavaCode.isNullGlobal(ctx.addMutableState(CodeGenerator.JAVA_BOOLEAN, ev.isNull))
    val evals = evalChildren.map(eval =>
      s"""
         |${eval.code}
         |${ctx.reassignIfSmaller(dataType, ev, eval)}
      """.stripMargin
    )

    val resultType = CodeGenerator.javaType(dataType)
    val codes = ctx.splitExpressionsWithCurrentInputs(
      expressions = evals,
      funcName = "least",
      extraArguments = Seq(resultType -> ev.value),
      returnType = resultType,
      makeSplitFunction = body =>
        s"""
          |$body
          |return ${ev.value};
        """.stripMargin,
      foldFunctions = _.map(funcCall => s"${ev.value} = $funcCall;").mkString("\n"))
    ev.copy(code =
      code"""
         |${ev.isNull} = true;
         |$resultType ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
         |$codes
      """.stripMargin)
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Least =
    copy(children = newChildren)

  override lazy val canonicalized: Expression = {
    Least(orderCommutative({ case Least(children) => children }))
  }
}

/**
 * A function that returns the greatest value of all parameters, skipping null values.
 * It takes at least 2 parameters, and returns null iff all parameters are null.
 */
@ExpressionDescription(
  usage = "_FUNC_(expr, ...) - Returns the greatest value of all parameters, skipping null values.",
  arguments = """
    Arguments:
      * expr - An expression of any orderable type. At least two expressions must be given,
          and all arguments must share a common type. Null values are skipped; the result is
          null only when all arguments are null.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(10, 9, 2, 4, 3);
       10
  """,
  since = "1.5.0",
  group = "math_funcs")
case class Greatest(children: Seq[Expression]) extends ComplexTypeMergingExpression
  with CommutativeExpression {

  override def nullable: Boolean = children.forall(_.nullable)
  override def foldable: Boolean = children.forall(_.foldable)
  override def contextIndependentFoldable: Boolean = children.forall(_.contextIndependentFoldable)

  private lazy val ordering = TypeUtils.getInterpretedOrdering(dataType)

  override def checkInputDataTypes(): TypeCheckResult = {
    if (children.length <= 1) {
      throw QueryCompilationErrors.wrongNumArgsError(
        toSQLId(prettyName), Seq("> 1"), children.length
      )
    } else if (!TypeCoercion.haveSameType(inputTypesForMerging)) {
      DataTypeMismatch(
        errorSubClass = "DATA_DIFF_TYPES",
        messageParameters = Map(
          "functionName" -> toSQLId(prettyName),
          "dataType" -> children.map(_.dataType).map(toSQLType).mkString("[", ", ", "]")
        )
      )
    } else {
      TypeUtils.checkForOrderingExpr(dataType, prettyName)
    }
  }

  override def eval(input: InternalRow): Any = {
    children.foldLeft[Any](null)((r, c) => {
      val evalc = c.eval(input)
      if (evalc != null) {
        if (r == null || ordering.gt(evalc, r)) evalc else r
      } else {
        r
      }
    })
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val evalChildren = children.map(_.genCode(ctx))
    ev.isNull = JavaCode.isNullGlobal(ctx.addMutableState(CodeGenerator.JAVA_BOOLEAN, ev.isNull))
    val evals = evalChildren.map(eval =>
      s"""
         |${eval.code}
         |${ctx.reassignIfGreater(dataType, ev, eval)}
      """.stripMargin
    )

    val resultType = CodeGenerator.javaType(dataType)
    val codes = ctx.splitExpressionsWithCurrentInputs(
      expressions = evals,
      funcName = "greatest",
      extraArguments = Seq(resultType -> ev.value),
      returnType = resultType,
      makeSplitFunction = body =>
        s"""
           |$body
           |return ${ev.value};
        """.stripMargin,
      foldFunctions = _.map(funcCall => s"${ev.value} = $funcCall;").mkString("\n"))
    ev.copy(code =
      code"""
         |${ev.isNull} = true;
         |$resultType ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
         |$codes
      """.stripMargin)
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Greatest =
    copy(children = newChildren)

  override lazy val canonicalized: Expression = {
    Greatest(orderCommutative({ case Greatest(children) => children }))
  }
}
