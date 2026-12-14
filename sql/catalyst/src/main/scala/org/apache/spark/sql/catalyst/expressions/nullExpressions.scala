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

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.Cast._
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.catalyst.trees.BinaryLike
import org.apache.spark.sql.catalyst.trees.TreePattern.{COALESCE, NULL_CHECK, TreePattern}
import org.apache.spark.sql.catalyst.util.TypeUtils
import org.apache.spark.sql.catalyst.util.TypeUtils.{ordinalNumber, toSQLExpr, toSQLType}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

/**
 * An expression that is evaluated to the first non-null input.
 *
 * {{{
 *   coalesce(1, 2) => 1
 *   coalesce(null, 1, 2) => 1
 *   coalesce(null, null, 2) => 2
 *   coalesce(null, null, null) => null
 * }}}
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(expr1, expr2, ...) - Returns the first non-null argument if exists. Otherwise, null.",
  arguments = """
    Arguments:
      * exprN - An expression of any type. All arguments must share a common type.
          Arguments are evaluated in order and the first non-null value is returned.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(NULL, 1, NULL);
       1
  """,
  since = "1.0.0",
  group = "conditional_funcs")
// scalastyle:on line.size.limit
case class Coalesce(children: Seq[Expression])
  extends ComplexTypeMergingExpression with ConditionalExpression with NoThrow {

  /** Coalesce is nullable if all of its children are nullable, or if it has no children. */
  override def nullable: Boolean = children.forall(_.nullable)

  final override val nodePatterns: Seq[TreePattern] = Seq(COALESCE)

  override def checkInputDataTypes(): TypeCheckResult = {
    if (children.length < 1) {
      throw QueryCompilationErrors.wrongNumArgsError(
        toSQLId(prettyName), Seq("> 0"), children.length)
    } else {
      TypeUtils.checkForSameTypeInputExpr(children.map(_.dataType), prettyName)
    }
  }

  /**
   * We should only return the first child, because others may not get accessed.
   */
  override def alwaysEvaluatedInputs: Seq[Expression] = children.head :: Nil

  override def withNewAlwaysEvaluatedInputs(alwaysEvaluatedInputs: Seq[Expression]): Coalesce = {
    withNewChildrenInternal(alwaysEvaluatedInputs.toIndexedSeq ++ children.drop(1))
  }

  override def branchGroups: Seq[Seq[Expression]] = if (children.length > 1) {
    // If there is only one child, the first child is already covered by
    // `alwaysEvaluatedInputs` and we should exclude it here.
    Seq(children)
  } else {
    Nil
  }

  override def eval(input: InternalRow): Any = {
    var result: Any = null
    val childIterator = children.iterator
    while (childIterator.hasNext && result == null) {
      result = childIterator.next().eval(input)
    }
    result
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val resultType = CodeGenerator.javaType(dataType)
    // Fast path for the common `coalesce(a, b)` where `b` is non-nullable and its evaluation
    // generates no code (a literal or an already-evaluated value), e.g. the `coalesce(sum, 0)`
    // emitted for every SUM/AVG update. The result can never be null and `b` carries a pure
    // Java expression, so a single ternary replaces the general do-while block below and no
    // global mutable isNull state is needed. The empty-code requirement also preserves lazy
    // evaluation: there are no statements of `b` to hoist before the null check.
    val probedEvals: Option[Seq[ExprCode]] =
      if (children.length == 2 && !children(1).nullable) {
        val first = children.head.genCode(ctx)
        val second = children(1).genCode(ctx)
        if (second.code.isEmpty) {
          return ev.copy(
            code = code"""
               |${first.code}
               |$resultType ${ev.value} = ${first.isNull} ? ${second.value} : ${first.value};
             """.stripMargin,
            isNull = FalseLiteral)
        }
        // The fast path does not apply, so the general path below reuses the code generated for
        // the probe: generating a child twice would duplicate codegen side effects on the context
        // (orphaned mutable state for stateful expressions, repeated reference registrations).
        Some(Seq(first, second))
      } else {
        None
      }

    ev.isNull = JavaCode.isNullGlobal(ctx.addMutableState(CodeGenerator.JAVA_BOOLEAN, ev.isNull))

    // all the evals are meant to be in a do { ... } while (false); loop
    val evals = probedEvals.getOrElse(children.map(_.genCode(ctx))).map { eval =>
      s"""
         |${eval.code}
         |if (!${eval.isNull}) {
         |  ${ev.isNull} = false;
         |  ${ev.value} = ${eval.value};
         |  continue;
         |}
       """.stripMargin
    }

    // Under whole stage codegen each split method takes the inputs its own children read; a block
    // left in place works between the calls, as every block sets the same result and `continue`s.
    val codes = ctx.splitExpressionsWithSources(
      pieces = evals.zip(children.map(Seq(_))),
      funcName = "coalesce",
      returnType = resultType,
      makeSplitFunction = func =>
        s"""
           |$resultType ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
           |do {
           |  $func
           |} while (false);
           |return ${ev.value};
         """.stripMargin,
      foldFunctions = _.map { funcCall =>
        s"""
           |${ev.value} = $funcCall;
           |if (!${ev.isNull}) {
           |  continue;
           |}
         """.stripMargin
      }.mkString)


    ev.copy(code =
      code"""
         |${ev.isNull} = true;
         |$resultType ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
         |do {
         |  $codes
         |} while (false);
       """.stripMargin)
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Coalesce =
    copy(children = newChildren)
}

@ExpressionDescription(
  usage = "_FUNC_(expr1, expr2) - Returns null if `expr1` equals to `expr2`, or `expr1` otherwise.",
  arguments = """
    Arguments:
      * expr1 - The value returned when it is not equal to the other expression.
        An expression of any orderable type.
      * expr2 - The value compared against the first expression.
        An expression of any orderable type.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(2, 2);
       NULL
  """,
  since = "2.0.0",
  group = "conditional_funcs")
case class NullIf(left: Expression, right: Expression, replacement: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules with NoThrow {

  def this(left: Expression, right: Expression) = {
    this(left, right,
      if (!SQLConf.get.getConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR)) {
        With(left) { case Seq(ref) =>
          NullIfResult(EqualTo(ref, right), ref)
        }
      } else {
        NullIfResult(EqualTo(left, right), left)
      }
    )
  }

  override def parameters: Seq[Expression] = Seq(left, right)

  override protected def withNewChildInternal(newChild: Expression): NullIf = {
    copy(replacement = newChild)
  }
}

/**
 * Carries [[NullIf]]'s predicate and result value through analysis before expanding them into an
 * `If`. The null branch takes its type from the analyzed result value.
 */
private case class NullIfResult(predicate: Expression, value: Expression)
    extends RuntimeReplaceable with BinaryLike[Expression] with ConditionalExpression {
  override def left: Expression = predicate

  override def right: Expression = value

  override def nullable: Boolean = true

  override def dataType: DataType = value.dataType

  override lazy val replacement: Expression =
    If(predicate, Literal.create(null, value.dataType), value)

  override def alwaysEvaluatedInputs: Seq[Expression] = predicate :: Nil

  override def withNewAlwaysEvaluatedInputs(
      alwaysEvaluatedInputs: Seq[Expression]): NullIfResult = {
    copy(predicate = alwaysEvaluatedInputs.head)
  }

  override def branchGroups: Seq[Seq[Expression]] = Nil

  override def checkInputDataTypes(): TypeCheckResult = {
    if (predicate.dataType == BooleanType) {
      TypeCheckResult.TypeCheckSuccess
    } else {
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" -> toSQLType(BooleanType),
          "inputSql" -> toSQLExpr(predicate),
          "inputType" -> toSQLType(predicate.dataType)))
    }
  }

  override protected def withNewChildrenInternal(
      newPredicate: Expression,
      newValue: Expression): NullIfResult = {
    copy(predicate = newPredicate, value = newValue)
  }
}

@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns null if `expr` is equal to zero, or `expr` otherwise.",
  arguments = """
    Arguments:
      * expr - The expression that returns null when equal to zero.
        An expression that evaluates to a numeric.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(0);
       NULL
      > SELECT _FUNC_(2);
       2
  """,
  since = "4.0.0",
  group = "conditional_funcs")
case class NullIfZero(input: Expression, replacement: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {
  // Read twice, a nondeterministic input could compare unequal to zero and still return zero;
  // a deterministic one reads the same value both times, so it keeps the plain `If`.
  def this(input: Expression) = this(input,
    if (input.deterministic) {
      If(EqualTo(input, Literal(0)), Literal(null), input)
    } else {
      NullIfZeroResult(EqualTo(input, Literal(0)), input)
    })

  override def parameters: Seq[Expression] = Seq(input)

  override protected def withNewChildInternal(newInput: Expression): Expression =
    copy(replacement = newInput)
}

/**
 * Carries [[NullIfZero]]'s comparison with zero and its nondeterministic input through analysis, as
 * [[NullIfResult]] does for [[NullIf]], so that the comparison is coerced and checked as in the
 * plain `If`. It then becomes [[NullIfZeroOnce]], which reads the input once where the function is
 * evaluated. A `With` would move the input into a projection under the operator instead, which is
 * nondeterministic and stops the other conditions of a filter from being pushed down.
 */
private case class NullIfZeroResult(predicate: Expression, value: Expression)
    extends RuntimeReplaceable with BinaryLike[Expression] {
  override def left: Expression = predicate

  override def right: Expression = value

  override def nullable: Boolean = true

  override def dataType: DataType = value.dataType

  override lazy val replacement: Expression = {
    // In the optimizer's copy of the plan every reference to a lambda variable holds a value of
    // its own, which takes part in equality, so both sides are compared without those values.
    def withoutHolders(e: Expression): Expression = e.transform {
      case l: NamedLambdaVariable => l.copy(value = null)
    }
    val input = withoutHolders(value)
    val isZero = withoutHolders(predicate).transformDown {
      case e if e.canonicalized == input.canonicalized => NullIfZeroInput(value.dataType)
    }
    // The copies of the input can differ in expression IDs, as the two copies of a subquery do,
    // so they are matched by their canonical form. Should none match, the comparison still reads
    // the input, and the plain `If` is kept.
    if (isZero.deterministic && isZero.references.isEmpty) {
      NullIfZeroOnce(value, isZero)
    } else {
      If(predicate, Literal.create(null, value.dataType), value)
    }
  }

  override protected def withNewChildrenInternal(
      newPredicate: Expression,
      newValue: Expression): NullIfZeroResult = {
    copy(predicate = newPredicate, value = newValue)
  }
}

/**
 * Evaluates `input` once and returns null if `isZero`, which reads that value through
 * [[NullIfZeroInput]], holds for it, or the value otherwise.
 */
private case class NullIfZeroOnce(input: Expression, isZero: Expression)
    extends BinaryExpression with ConditionalExpression {
  override def left: Expression = input

  override def right: Expression = isZero

  override def nullable: Boolean = true

  override def dataType: DataType = input.dataType

  // `isZero` is evaluated only on a non-null input, and over that value rather than the operator's
  // input row, so it is kept away from subexpression elimination.
  override def alwaysEvaluatedInputs: Seq[Expression] = input :: Nil

  override def withNewAlwaysEvaluatedInputs(
      alwaysEvaluatedInputs: Seq[Expression]): NullIfZeroOnce = {
    copy(input = alwaysEvaluatedInputs.head)
  }

  override def branchGroups: Seq[Seq[Expression]] = Nil

  override def eval(row: InternalRow): Any = {
    val value = input.eval(row)
    if (value != null && isZero.eval(new GenericInternalRow(Array[Any](value))) == true) {
      null
    } else {
      value
    }
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val inputGen = input.genCode(ctx)
    val javaType = CodeGenerator.javaType(dataType)
    // A field rather than a local, so that code `isZero` splits off into a method still sees it.
    val inputValue = ctx.addMutableState(javaType, "nullIfZeroInput")
    val inputState = SubExprEliminationState(
      ExprCode(FalseLiteral, JavaCode.global(inputValue, dataType)))
    // Each `NullIfZeroInput` reads the field, and no subexpression of the operator is reused.
    val isZeroGen = ctx.withSubExprEliminationExprs(
        isZero.collect { case i: NullIfZeroInput => ExpressionEquals(i) -> inputState }.toMap) {
      Seq(isZero.genCode(ctx))
    }.head
    ev.copy(code = code"""
      |${inputGen.code}
      |boolean ${ev.isNull} = ${inputGen.isNull};
      |$javaType ${ev.value} = ${inputGen.value};
      |if (!${ev.isNull}) {
      |  $inputValue = ${ev.value};
      |  ${isZeroGen.code}
      |  ${ev.isNull} = !${isZeroGen.isNull} && ${isZeroGen.value};
      |}
      """.stripMargin)
  }

  override def toString: String = s"nullifzero($input)"

  override def sql: String = s"nullifzero(${input.sql})"

  override protected def withNewChildrenInternal(
      newInput: Expression,
      newIsZero: Expression): NullIfZeroOnce = {
    copy(input = newInput, isZero = newIsZero)
  }
}

/**
 * The value of [[NullIfZeroOnce]]'s input inside its `isZero`, at ordinal 0 of the row that
 * `isZero` is evaluated over. Generated code reads it from the field `NullIfZeroOnce` fills. It is
 * never null, as `isZero` is evaluated on a non-null input only.
 */
private case class NullIfZeroInput(dataType: DataType) extends LeafExpression {
  override def nullable: Boolean = false

  override def eval(input: InternalRow): Any = input.get(0, dataType)

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    throw SparkException.internalError("NullIfZeroInput is generated by NullIfZeroOnce only")
  }
}

@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns zero if `expr` is equal to null, or `expr` otherwise.",
  arguments = """
    Arguments:
      * expr - An expression. Zero is returned when it is null, otherwise `expr` is returned.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(NULL);
       0
      > SELECT _FUNC_(2);
       2
  """,
  since = "4.0.0",
  group = "conditional_funcs")
case class ZeroIfNull(input: Expression, replacement: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {
  def this(input: Expression) = this(input, new Nvl(input, Literal(0)))

  override def parameters: Seq[Expression] = Seq(input)

  override protected def withNewChildInternal(newInput: Expression): Expression =
    copy(replacement = newInput)
}

@ExpressionDescription(
  usage = "_FUNC_(expr1, expr2) - Returns `expr2` if `expr1` is null, or `expr1` otherwise.",
  arguments = """
    Arguments:
      * expr1 - An expression. Returned when it is not null.
      * expr2 - The value returned when `expr1` is null.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(NULL, array('2'));
       ["2"]
  """,
  since = "2.0.0",
  group = "conditional_funcs")
case class Nvl(left: Expression, right: Expression, replacement: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {

  def this(left: Expression, right: Expression) = {
    this(left, right, Coalesce(Seq(left, right)))
  }

  override def parameters: Seq[Expression] = Seq(left, right)

  override protected def withNewChildInternal(newChild: Expression): Nvl =
    copy(replacement = newChild)
}


// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(expr1, expr2, expr3) - Returns `expr2` if `expr1` is not null, or `expr3` otherwise.",
  arguments = """
    Arguments:
      * expr1 - An expression tested for nullability.
      * expr2 - The value returned when `expr1` is not null.
      * expr3 - The value returned when `expr1` is null.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(NULL, 2, 1);
       1
  """,
  since = "2.0.0",
  group = "conditional_funcs")
// scalastyle:on line.size.limit
case class Nvl2(expr1: Expression, expr2: Expression, expr3: Expression, replacement: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {

  def this(expr1: Expression, expr2: Expression, expr3: Expression) = {
    this(expr1, expr2, expr3, If(IsNotNull(expr1), expr2, expr3))
  }

  override def parameters: Seq[Expression] = Seq(expr1, expr2, expr3)

  override protected def withNewChildInternal(newChild: Expression): Nvl2 = {
    copy(replacement = newChild)
  }
}


/**
 * Evaluates to `true` iff it's NaN.
 */
@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns true if `expr` is NaN, or false otherwise.",
  arguments = """
    Arguments:
      * expr - The expression to test for NaN.
        An expression that evaluates to a double or float.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(cast('NaN' as double));
       true
  """,
  since = "1.5.0",
  group = "predicate_funcs")
case class IsNaN(child: Expression) extends UnaryExpression
  with Predicate with ImplicitCastInputTypes with NoThrow {

  override def inputTypes: Seq[AbstractDataType] = Seq(TypeCollection(DoubleType, FloatType))

  override def contextIndependentFoldable: Boolean = child.contextIndependentFoldable

  override def nullable: Boolean = false

  override def eval(input: InternalRow): Any = {
    val value = child.eval(input)
    if (value == null) {
      false
    } else {
      child.dataType match {
        case DoubleType => value.asInstanceOf[Double].isNaN
        case FloatType => value.asInstanceOf[Float].isNaN
      }
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val eval = child.genCode(ctx)
    child.dataType match {
      case DoubleType | FloatType =>
        ev.copy(code = code"""
          ${eval.code}
          ${CodeGenerator.javaType(dataType)} ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
          ${ev.value} = !${eval.isNull} && Double.isNaN(${eval.value});""", isNull = FalseLiteral)
    }
  }

  override protected def withNewChildInternal(newChild: Expression): IsNaN = copy(child = newChild)
}

/**
 * An Expression evaluates to `left` iff it's not NaN, or evaluates to `right` otherwise.
 * This Expression is useful for mapping NaN values to null.
 */
@ExpressionDescription(
  usage = "_FUNC_(expr1, expr2) - Returns `expr1` if it's not NaN, or `expr2` otherwise.",
  arguments = """
    Arguments:
      * expr1 - The value returned when it is not NaN.
        An expression that evaluates to a double or float.
      * expr2 - The value returned when the first expression is NaN.
        An expression that evaluates to a double or float.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(cast('NaN' as double), 123);
       123.0
  """,
  since = "1.5.0",
  group = "conditional_funcs")
case class NaNvl(left: Expression, right: Expression)
    extends BinaryExpression with ConditionalExpression with ImplicitCastInputTypes {

  override def dataType: DataType = left.dataType

  override def inputTypes: Seq[AbstractDataType] =
    Seq(TypeCollection(DoubleType, FloatType), TypeCollection(DoubleType, FloatType))

  override def contextIndependentFoldable: Boolean = children.forall(_.contextIndependentFoldable)

  /**
   * We can only guarantee the left child can be always accessed. If we hit the left child,
   * the right child will not be accessed.
   */
  override def alwaysEvaluatedInputs: Seq[Expression] = left :: Nil

  override def withNewAlwaysEvaluatedInputs(alwaysEvaluatedInputs: Seq[Expression]): NaNvl = {
    copy(left = alwaysEvaluatedInputs.head)
  }

  override def branchGroups: Seq[Seq[Expression]] = Seq(children)

  override def eval(input: InternalRow): Any = {
    val value = left.eval(input)
    if (value == null) {
      null
    } else {
      left.dataType match {
        case DoubleType =>
          if (!value.asInstanceOf[Double].isNaN) value else right.eval(input)
        case FloatType =>
          if (!value.asInstanceOf[Float].isNaN) value else right.eval(input)
      }
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val leftGen = left.genCode(ctx)
    val rightGen = right.genCode(ctx)
    left.dataType match {
      case DoubleType | FloatType =>
        ev.copy(code = code"""
          ${leftGen.code}
          boolean ${ev.isNull} = false;
          ${CodeGenerator.javaType(dataType)} ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
          if (${leftGen.isNull}) {
            ${ev.isNull} = true;
          } else {
            if (!Double.isNaN(${leftGen.value})) {
              ${ev.value} = ${leftGen.value};
            } else {
              ${rightGen.code}
              if (${rightGen.isNull}) {
                ${ev.isNull} = true;
              } else {
                ${ev.value} = ${rightGen.value};
              }
            }
          }""")
    }
  }

  override protected def withNewChildrenInternal(newLeft: Expression, newRight: Expression): NaNvl =
    copy(left = newLeft, right = newRight)
}


/**
 * An expression that is evaluated to true if the input is null.
 */
@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns true if `expr` is null, or false otherwise.",
  arguments = """
    Arguments:
      * expr - An expression of any type to test for nullability.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(1);
       false
  """,
  since = "1.0.0",
  group = "predicate_funcs")
case class IsNull(child: Expression) extends UnaryExpression with Predicate with NoThrow {
  override def nullable: Boolean = false

  override def contextIndependentFoldable: Boolean = child.contextIndependentFoldable

  final override val nodePatterns: Seq[TreePattern] = Seq(NULL_CHECK)

  override def eval(input: InternalRow): Any = {
    child.eval(input) == null
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val eval = child.genCode(ctx)
    ExprCode(code = eval.code, isNull = FalseLiteral, value = eval.isNull)
  }

  override def sql: String = s"(${child.sql} IS NULL)"

  override protected def withNewChildInternal(newChild: Expression): IsNull = copy(child = newChild)
}


/**
 * An expression that is evaluated to true if the input is not null.
 */
@ExpressionDescription(
  usage = "_FUNC_(expr) - Returns true if `expr` is not null, or false otherwise.",
  arguments = """
    Arguments:
      * expr - An expression of any type to test for nullability.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(1);
       true
  """,
  since = "1.0.0",
  group = "predicate_funcs")
case class IsNotNull(child: Expression)
  extends UnaryExpression with Predicate with NoThrow {
  override def nullable: Boolean = false

  final override val nodePatterns: Seq[TreePattern] = Seq(NULL_CHECK)

  override def contextIndependentFoldable: Boolean = child.contextIndependentFoldable

  override def eval(input: InternalRow): Any = {
    child.eval(input) != null
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val eval = child.genCode(ctx)
    val (value, newCode) = eval.isNull match {
      case TrueLiteral => (FalseLiteral, EmptyBlock)
      case FalseLiteral => (TrueLiteral, EmptyBlock)
      case v =>
        val value = ctx.freshName("value")
        (JavaCode.variable(value, BooleanType), code"boolean $value = !$v;")
    }
    ExprCode(code = eval.code + newCode, isNull = FalseLiteral, value = value)
  }

  override def sql: String = s"(${child.sql} IS NOT NULL)"

  override protected def withNewChildInternal(newChild: Expression): IsNotNull =
    copy(child = newChild)
}


/**
 * A predicate that is evaluated to be true if there are at least `n` non-null and non-NaN values.
 */
case class AtLeastNNonNulls(n: Int, children: Seq[Expression]) extends Predicate {
  override def nullable: Boolean = false
  override def foldable: Boolean = children.forall(_.foldable)

  private[this] val childrenArray = children.toArray

  override def eval(input: InternalRow): Boolean = {
    var numNonNulls = 0
    var i = 0
    while (i < childrenArray.length && numNonNulls < n) {
      val evalC = childrenArray(i).eval(input)
      if (evalC != null) {
        childrenArray(i).dataType match {
          case DoubleType =>
            if (!evalC.asInstanceOf[Double].isNaN) numNonNulls += 1
          case FloatType =>
            if (!evalC.asInstanceOf[Float].isNaN) numNonNulls += 1
          case _ => numNonNulls += 1
        }
      }
      i += 1
    }
    numNonNulls >= n
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val nonnull = ctx.freshName("nonnull")
    // all evals are meant to be inside a do { ... } while (false); loop
    val evals = children.map { e =>
      val eval = e.genCode(ctx)
      e.dataType match {
        case DoubleType | FloatType =>
          s"""
             |if ($nonnull < $n) {
             |  ${eval.code}
             |  if (!${eval.isNull} && !Double.isNaN(${eval.value})) {
             |    $nonnull += 1;
             |  }
             |} else {
             |  continue;
             |}
           """.stripMargin
        case _ =>
          s"""
             |if ($nonnull < $n) {
             |  ${eval.code}
             |  if (!${eval.isNull}) {
             |    $nonnull += 1;
             |  }
             |} else {
             |  continue;
             |}
           """.stripMargin
      }
    }

    val codes = ctx.splitExpressionsWithSources(
      pieces = evals.zip(children.map(Seq(_))),
      funcName = "atLeastNNonNulls",
      extraArguments = (CodeGenerator.JAVA_INT, nonnull) :: Nil,
      returnType = CodeGenerator.JAVA_INT,
      makeSplitFunction = body =>
        s"""
           |do {
           |  $body
           |} while (false);
           |return $nonnull;
         """.stripMargin,
      foldFunctions = _.map { funcCall =>
        s"""
           |$nonnull = $funcCall;
           |if ($nonnull >= $n) {
           |  continue;
           |}
         """.stripMargin
      }.mkString)

    ev.copy(code =
      code"""
         |${CodeGenerator.JAVA_INT} $nonnull = 0;
         |do {
         |  $codes
         |} while (false);
         |${CodeGenerator.JAVA_BOOLEAN} ${ev.value} = $nonnull >= $n;
       """.stripMargin, isNull = FalseLiteral)
  }

  override protected def withNewChildrenInternal(
    newChildren: IndexedSeq[Expression]): AtLeastNNonNulls = copy(children = newChildren)
}
