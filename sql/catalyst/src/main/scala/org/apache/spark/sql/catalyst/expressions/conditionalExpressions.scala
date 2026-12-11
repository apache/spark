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

import scala.collection.mutable

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{FunctionRegistryBase, TypeCheckResult, TypeCoercion}
import org.apache.spark.sql.catalyst.analysis.FunctionRegistry.FunctionBuilder
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.Literal.TrueLiteral
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.catalyst.trees.{BinaryLike, TernaryLike}
import org.apache.spark.sql.catalyst.trees.TreePattern.{CASE_WHEN, EVAL_ONLY_WHEN, EXTERNAL_UDF, IF, PYTHON_UDF, TreePattern}
import org.apache.spark.sql.catalyst.util.TypeUtils.{ordinalNumber, toSQLExpr, toSQLId, toSQLType}
import org.apache.spark.sql.types._
import org.apache.spark.util.ArrayImplicits._

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(expr1, expr2, expr3) - If `expr1` evaluates to true, then returns `expr2`; otherwise returns `expr3`.",
  arguments = """
    Arguments:
      * expr1 - A boolean expression evaluated as the condition.
      * expr2 - The expression returned when `expr1` evaluates to true.
      * expr3 - The expression returned when `expr1` evaluates to false or null.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(1 < 2, 'a', 'b');
       a
  """,
  since = "1.0.0",
  group = "conditional_funcs")
// scalastyle:on line.size.limit
case class If(predicate: Expression, trueValue: Expression, falseValue: Expression)
  extends ComplexTypeMergingExpression with ConditionalExpression with TernaryLike[Expression] {

  @transient
  override lazy val inputTypesForMerging: Seq[DataType] = {
    Seq(trueValue.dataType, falseValue.dataType)
  }

  override def first: Expression = predicate
  override def second: Expression = trueValue
  override def third: Expression = falseValue
  override def nullable: Boolean = trueValue.nullable || falseValue.nullable

  /**
   * Only the condition expression will always be evaluated.
   */
  override def alwaysEvaluatedInputs: Seq[Expression] = predicate :: Nil

  override def withNewAlwaysEvaluatedInputs(alwaysEvaluatedInputs: Seq[Expression]): If = {
    copy(predicate = alwaysEvaluatedInputs.head)
  }

  override def branchGroups: Seq[Seq[Expression]] = Seq(Seq(trueValue, falseValue))

  final override val nodePatterns : Seq[TreePattern] = Seq(IF)

  override def checkInputDataTypes(): TypeCheckResult = {
    if (predicate.dataType != BooleanType) {
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" -> toSQLType(BooleanType),
          "inputSql" -> toSQLExpr(predicate),
          "inputType" -> toSQLType(predicate.dataType)
        )
      )
    } else if (!TypeCoercion.haveSameType(inputTypesForMerging)) {
      DataTypeMismatch(
        errorSubClass = "DATA_DIFF_TYPES",
        messageParameters = Map(
          "functionName" -> toSQLId(prettyName),
          "dataType" -> Seq(trueValue.dataType,
            falseValue.dataType).map(toSQLType).mkString("[", ", ", "]")
        )
      )
    } else {
      TypeCheckResult.TypeCheckSuccess
    }
  }

  override def eval(input: InternalRow): Any = {
    if (java.lang.Boolean.TRUE.equals(predicate.eval(input))) {
      trueValue.eval(input)
    } else {
      falseValue.eval(input)
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val condEval = predicate.genCode(ctx)
    val trueEval = trueValue.genCode(ctx)
    val falseEval = falseValue.genCode(ctx)

    val code =
      code"""
         |${condEval.code}
         |boolean ${ev.isNull} = false;
         |${CodeGenerator.javaType(dataType)} ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
         |if (!${condEval.isNull} && ${condEval.value}) {
         |  ${trueEval.code}
         |  ${ev.isNull} = ${trueEval.isNull};
         |  ${ev.value} = ${trueEval.value};
         |} else {
         |  ${falseEval.code}
         |  ${ev.isNull} = ${falseEval.isNull};
         |  ${ev.value} = ${falseEval.value};
         |}
       """.stripMargin
    ev.copy(code = code)
  }

  override def toString: String = s"if ($predicate) $trueValue else $falseValue"

  override def sql: String = s"(IF(${predicate.sql}, ${trueValue.sql}, ${falseValue.sql}))"

  override protected def withNewChildrenInternal(
      newFirst: Expression, newSecond: Expression, newThird: Expression): Expression = copy(
    predicate = newFirst,
    trueValue = newSecond,
    falseValue = newThird
  )
}

/**
 * Returns `child` when `condition` evaluates to true, and null otherwise, like
 * `IF(condition, child, NULL)`. Unlike `If`, it also tells the operators that evaluate Python
 * and external UDFs outside the expression tree (see `ExtractPythonUDFs` and
 * `PlanExternalUDFs`) to evaluate a UDF inside `child` only for the rows where `condition` is
 * true, so a UDF in a branch that a row does not take is not called for that row.
 *
 * The marker's `condition` is normally deterministic, so the operator can evaluate it again to
 * decide which rows to send to the UDF. If it is not deterministic, the operator falls back to
 * evaluating the UDF for every row (see `udfConditions`).
 */
case class EvalOnlyWhen(condition: Expression, child: Expression)
  extends BinaryExpression with ConditionalExpression {

  override def left: Expression = condition
  override def right: Expression = child
  override def dataType: DataType = child.dataType
  override def nullable: Boolean = true

  override def alwaysEvaluatedInputs: Seq[Expression] = condition :: Nil

  override def withNewAlwaysEvaluatedInputs(
      alwaysEvaluatedInputs: Seq[Expression]): EvalOnlyWhen = {
    copy(condition = alwaysEvaluatedInputs.head)
  }

  // `child` is not always evaluated, and there is no other branch.
  override def branchGroups: Seq[Seq[Expression]] = Nil

  override def checkInputDataTypes(): TypeCheckResult = {
    if (condition.dataType != BooleanType) {
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" -> toSQLType(BooleanType),
          "inputSql" -> toSQLExpr(condition),
          "inputType" -> toSQLType(condition.dataType)))
    } else {
      TypeCheckResult.TypeCheckSuccess
    }
  }

  override def eval(input: InternalRow): Any = {
    if (java.lang.Boolean.TRUE.equals(condition.eval(input))) child.eval(input) else null
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val condEval = condition.genCode(ctx)
    val childEval = child.genCode(ctx)
    val code =
      code"""
         |${condEval.code}
         |boolean ${ev.isNull} = true;
         |${CodeGenerator.javaType(dataType)} ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
         |if (!${condEval.isNull} && ${condEval.value}) {
         |  ${childEval.code}
         |  ${ev.isNull} = ${childEval.isNull};
         |  ${ev.value} = ${childEval.value};
         |}
       """.stripMargin
    ev.copy(code = code)
  }

  override def toString: String = s"eval_only_when($condition, $child)"

  final override val nodePatterns: Seq[TreePattern] = Seq(EVAL_ONLY_WHEN)

  override def sql: String = s"(IF(${condition.sql}, ${child.sql}, NULL))"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): EvalOnlyWhen =
    copy(condition = newLeft, child = newRight)
}

object EvalOnlyWhen {
  /**
   * Whether `e` contains a scalar Python UDF or an external UDF that the operators evaluating
   * those UDFs lift out of a conditional branch (see `ExtractPythonUDFs` and `PlanExternalUDFs`),
   * so that wrapping the branch in an `EvalOnlyWhen` marker changes when the UDF is evaluated.
   * This applies the same scalar/external test those operators use, so a marker is added only
   * when one of them will read it.
   */
  def hasLiftedUDF(e: Expression): Boolean =
    e.containsAnyPattern(PYTHON_UDF, EXTERNAL_UDF) &&
      e.exists(x => PythonUDF.isScalarPythonUDF(x) || x.isInstanceOf[ExternalUserDefinedFunction])

  /**
   * The condition under which the UDFs in `exprs` need to be evaluated, for each UDF that
   * `isUDF` selects, keyed by `key`: the conjunction of the deterministic conditions of the
   * enclosing `EvalOnlyWhen` markers, or None if some occurrence of the UDF is not inside a
   * marker (or the occurrences' conditions differ). Returns an empty map when `exprs` contain
   * no marker.
   */
  def udfConditions[K](
      exprs: Seq[Expression],
      isUDF: Expression => Boolean,
      key: Expression => K): Map[K, Option[Expression]] = {
    if (!exprs.exists(_.containsPattern(EVAL_ONLY_WHEN))) {
      return Map.empty
    }
    val result = scala.collection.mutable.LinkedHashMap.empty[K, Option[Expression]]
    def visit(e: Expression, cond: Option[Expression]): Unit = e match {
      case EvalOnlyWhen(c, child) =>
        visit(c, cond)
        // A nested marker needs both conditions; keep it deterministic so the operator can
        // re-evaluate it. `cond` is itself always None or deterministic, so a non-deterministic
        // inner condition falls back to the outer one (more rows, never fewer).
        val inner = if (!c.deterministic) cond
          else Some(cond.map(And(_, c)).getOrElse(c))
        visit(child, inner)
      case u if isUDF(u) =>
        val k = key(u)
        val merged = result.get(k) match {
          case None => cond
          case Some(Some(prev)) if cond.exists(_.semanticEquals(prev)) => Some(prev)
          case Some(_) => None
        }
        result(k) = merged
        u.children.foreach(visit(_, cond))
      case other => other.children.foreach(visit(_, cond))
    }
    exprs.foreach(visit(_, None))
    result.toMap
  }
}

/**
 * Case statements of the form "CASE WHEN a THEN b [WHEN c THEN d]* [ELSE e] END".
 * When a = true, returns b; when c = true, returns d; else returns e.
 *
 * @param branches seq of (branch condition, branch value)
 * @param elseValue optional value for the else branch
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "CASE WHEN expr1 THEN expr2 [WHEN expr3 THEN expr4]* [ELSE expr5] END - When `expr1` = true, returns `expr2`; else when `expr3` = true, returns `expr4`; else returns `expr5`.",
  arguments = """
    Arguments:
      * expr1, expr3 - the branch condition expressions should all be boolean type.
      * expr2, expr4, expr5 - the branch value expressions and else value expression should all be
          same type or coercible to a common type.
  """,
  examples = """
    Examples:
      > SELECT CASE WHEN 1 > 0 THEN 1 WHEN 2 > 0 THEN 2.0 ELSE 1.2 END;
       1.0
      > SELECT CASE WHEN 1 < 0 THEN 1 WHEN 2 > 0 THEN 2.0 ELSE 1.2 END;
       2.0
      > SELECT CASE WHEN 1 < 0 THEN 1 WHEN 2 < 0 THEN 2.0 END;
       NULL
  """,
  since = "1.0.1",
  group = "conditional_funcs")
// scalastyle:on line.size.limit
case class CaseWhen(
    branches: Seq[(Expression, Expression)],
    elseValue: Option[Expression] = None)
  extends ComplexTypeMergingExpression with ConditionalExpression {

  override def children: Seq[Expression] = branches.flatMap(b => b._1 :: b._2 :: Nil) ++ elseValue

  final override val nodePatterns : Seq[TreePattern] = Seq(CASE_WHEN)

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): CaseWhen = {
    if (newChildren.length % 2 == 0) {
      copy(branches = newChildren.grouped(2).map { case Seq(a, b) => (a, b) }.toSeq)
    } else {
      copy(
        branches = newChildren.dropRight(1).grouped(2).map { case Seq(a, b) => (a, b) }.toSeq,
        elseValue = newChildren.lastOption)
    }
  }

  // both then and else expressions should be considered.
  @transient
  override lazy val inputTypesForMerging: Seq[DataType] = {
    branches.map(_._2.dataType) ++ elseValue.map(_.dataType)
  }

  override def nullable: Boolean = {
    if (branches.exists(_._1 == TrueLiteral)) {
      // if any of the branch is always true
      // nullability check should only be related to branches
      // before the TrueLiteral and value of the first TrueLiteral branch
      val (h, t) = branches.span(_._1 != TrueLiteral)
      return h.exists(_._2.nullable) || t.head._2.nullable
    }
    // Result is nullable if any of the branch is nullable, or if the else value is nullable
    branches.exists(_._2.nullable) || elseValue.map(_.nullable).getOrElse(true)
  }

  override def contextIndependentFoldable: Boolean = children.forall(_.contextIndependentFoldable)

  override def checkInputDataTypes(): TypeCheckResult = {
    if (TypeCoercion.haveSameType(inputTypesForMerging)) {
      // Make sure all branch conditions are boolean types.
      if (branches.forall(_._1.dataType == BooleanType)) {
        TypeCheckResult.TypeCheckSuccess
      } else {
        val index = branches.indexWhere(_._1.dataType != BooleanType)
        DataTypeMismatch(
          errorSubClass = "UNEXPECTED_INPUT_TYPE",
          messageParameters = Map(
            "paramIndex" -> ordinalNumber(index),
            "requiredType" -> toSQLType(BooleanType),
            "inputSql" -> toSQLExpr(branches(index)._1),
            "inputType" -> toSQLType(branches(index)._1.dataType)
          )
        )
      }
    } else {
      DataTypeMismatch(
        errorSubClass = "DATA_DIFF_TYPES",
        messageParameters = Map(
          "functionName" -> toSQLId(prettyName),
          "dataType" -> inputTypesForMerging.map(toSQLType).mkString("[", ", ", "]")
        )
      )
    }
  }

  /**
   * Like `If`, the children of `CaseWhen` only get accessed in a certain condition.
   * We should only return the first condition expression as it will always get accessed.
   */
  override def alwaysEvaluatedInputs: Seq[Expression] = children.head :: Nil

  override def withNewAlwaysEvaluatedInputs(alwaysEvaluatedInputs: Seq[Expression]): CaseWhen = {
    withNewChildrenInternal(alwaysEvaluatedInputs.toIndexedSeq ++ children.drop(1))
  }

  override def branchGroups: Seq[Seq[Expression]] = {
    // We look at subexpressions in conditions and values of `CaseWhen` separately. It is
    // because a subexpression in conditions will be run no matter which condition is matched
    // if it is shared among conditions, but it doesn't need to be shared in values. Similarly,
    // a subexpression among values doesn't need to be in conditions because no matter which
    // condition is true, it will be evaluated.
    val conditions = if (branches.length > 1) {
      branches.map(_._1)
    } else {
      // If there is only one branch, the first condition is already covered by
      // `alwaysEvaluatedInputs` and we should exclude it here.
      Nil
    }
    // For an expression to be in all branch values of a CaseWhen statement, it must also be in
    // the elseValue.
    val values = if (elseValue.nonEmpty) {
      branches.map(_._2) ++ elseValue
    } else {
      Nil
    }

    Seq(conditions, values)
  }

  override def eval(input: InternalRow): Any = {
    var i = 0
    val size = branches.size
    while (i < size) {
      if (java.lang.Boolean.TRUE.equals(branches(i)._1.eval(input))) {
        return branches(i)._2.eval(input)
      }
      i += 1
    }
    if (elseValue.isDefined) {
      elseValue.get.eval(input)
    } else {
      null
    }
  }

  override def toString: String = {
    val cases = branches.map { case (c, v) => s" WHEN $c THEN $v" }.mkString
    val elseCase = elseValue.map(" ELSE " + _).getOrElse("")
    "CASE" + cases + elseCase + " END"
  }

  override def sql: String = {
    val cases = branches.map { case (c, v) => s" WHEN ${c.sql} THEN ${v.sql}" }.mkString
    val elseCase = elseValue.map(" ELSE " + _.sql).getOrElse("")
    "CASE" + cases + elseCase + " END"
  }

  private def multiBranchesCodegen(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    // This variable holds the state of the result:
    // -1 means the condition is not met yet and the result is unknown.
    val NOT_MATCHED = -1
    // 0 means the condition is met and result is not null.
    val HAS_NONNULL = 0
    // 1 means the condition is met and result is null.
    val HAS_NULL = 1
    // It is initialized to `NOT_MATCHED`, and if it's set to `HAS_NULL` or `HAS_NONNULL`,
    // We won't go on anymore on the computation.
    val resultState = ctx.freshName("caseWhenResultState")
    ev.value = JavaCode.global(
      ctx.addMutableState(CodeGenerator.javaType(dataType), ev.value),
      dataType)

    // these blocks are meant to be inside a
    // do {
    //   ...
    // } while (false);
    // loop
    val cases = branches.map { case (condExpr, valueExpr) =>
      val cond = condExpr.genCode(ctx)
      val res = valueExpr.genCode(ctx)
      s"""
         |${cond.code}
         |if (!${cond.isNull} && ${cond.value}) {
         |  ${res.code}
         |  $resultState = (byte)(${res.isNull} ? $HAS_NULL : $HAS_NONNULL);
         |  ${ev.value} = ${res.value};
         |  continue;
         |}
       """.stripMargin
    }

    val elseCode = elseValue.map { elseExpr =>
      val res = elseExpr.genCode(ctx)
      s"""
         |${res.code}
         |$resultState = (byte)(${res.isNull} ? $HAS_NULL : $HAS_NONNULL);
         |${ev.value} = ${res.value};
       """.stripMargin
    }

    val allConditions = cases ++ elseCode

    // This generates code like:
    //   caseWhenResultState = caseWhen_1(i);
    //   if (caseWhenResultState != -1) {
    //     continue;
    //   }
    //   caseWhenResultState = caseWhen_2(i);
    //   if (caseWhenResultState != -1) {
    //     continue;
    //   }
    //   ...
    // and the declared methods are:
    //   private byte caseWhen_1234() {
    //     byte caseWhenResultState = -1;
    //     do {
    //       // here the evaluation of the conditions
    //     } while (false);
    //     return caseWhenResultState;
    //   }
    // Under whole stage codegen each method takes the input variables its own branches read in
    // place of the row `i`, which is why each piece of code goes with the expressions of its
    // branch; a piece whose inputs no method can take stays inline between the calls, which works
    // because every piece leaves the same `do { } while (false)` with the same result state.
    val codes = ctx.splitExpressionsWithSources(
      pieces = allConditions.zip(
        branches.map { case (condExpr, valueExpr) => Seq(condExpr, valueExpr) } ++
          elseValue.map(Seq(_))),
      funcName = "caseWhen",
      returnType = CodeGenerator.JAVA_BYTE,
      makeSplitFunction = func =>
        s"""
           |${CodeGenerator.JAVA_BYTE} $resultState = $NOT_MATCHED;
           |do {
           |  $func
           |} while (false);
           |return $resultState;
         """.stripMargin,
      foldFunctions = _.map { funcCall =>
        s"""
           |$resultState = $funcCall;
           |if ($resultState != $NOT_MATCHED) {
           |  continue;
           |}
         """.stripMargin
      }.mkString)

    ev.copy(code =
      code"""
         |${CodeGenerator.JAVA_BYTE} $resultState = $NOT_MATCHED;
         |do {
         |  $codes
         |} while (false);
         |// TRUE if any condition is met and the result is null, or no any condition is met.
         |final boolean ${ev.isNull} = ($resultState != $HAS_NONNULL);
       """.stripMargin)
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    if (branches.length == 1) {
      // If we have only single branch we can use If expression and its codeGen
      If(
        branches(0)._1,
        branches(0)._2,
        elseValue.getOrElse(Literal.create(null, branches(0)._2.dataType))).doGenCode(ctx, ev)
    } else {
      multiBranchesCodegen(ctx, ev)
    }
  }
}

/** Factory methods for CaseWhen. */
object CaseWhen {

  def apply(branches: Seq[(Expression, Expression)], elseValue: Expression): CaseWhen = {
    CaseWhen(branches, Option(elseValue))
  }

  /**
   * A factory method to facilitate the creation of this expression when used in parsers.
   *
   * @param branches Expressions at even position are the branch conditions, and expressions at odd
   *                 position are branch values.
   */
  def createFromParser(branches: Seq[Expression]): CaseWhen = {
    val cases = branches.grouped(2).flatMap { g =>
      if (g.size == 2) Some((g.head, g.last)) else None
    }.toSeq  // force materialization to make the seq serializable
    val elseValue = if (branches.size % 2 != 0) Some(branches.last) else None
    CaseWhen(cases, elseValue)
  }

  val registryEntry: (String, (ExpressionInfo, FunctionBuilder)) = {
    ("when", (FunctionRegistryBase.expressionInfo[CaseWhen]("when", None), createFromParser))
  }
}

/**
 * Case statements of the form "CASE a WHEN b THEN c [WHEN d THEN e]* [ELSE f] END".
 * When a = b, returns c; when a = d, returns e; else returns f.
 */
object CaseKeyWhen {
  def apply(key: Expression, branches: Seq[Expression]): CaseWhen = {
    val cases = branches.grouped(2).flatMap {
      case Seq(cond, value) => Some((EqualTo(key, cond), value))
      case Seq(value) => None
    }.toArray.toImmutableArraySeq  // force materialization to make the seq serializable
    val elseValue = if (branches.size % 2 != 0) Some(branches.last) else None
    CaseWhen(cases, elseValue)
  }
}

/**
 * A simple CASE, "CASE a WHEN b THEN c [WHEN d THEN e]* [ELSE f] END", whose operand `a` may be
 * nondeterministic. `caseWhen` compares each WHEN value with a [[SimpleCaseOperand]] in place of
 * the operand: written out as `a = b` and `a = d`, an operand read once per WHEN could match none
 * of them, or a WHEN it never equals.
 *
 * Its comparisons are coerced and checked during analysis as those of a [[CaseWhen]]. A
 * deterministic operand is then put back into them, which gives the plain [[CaseWhen]], and a
 * nondeterministic one becomes [[SimpleCaseWhenOnce]], which reads it where the CASE is evaluated.
 * A `With` would move the operand into a projection under the operator instead, which is
 * nondeterministic and stops the other conditions of a filter from being pushed down.
 */
case class SimpleCaseWhen(operand: Expression, caseWhen: Expression)
  extends RuntimeReplaceable with BinaryLike[Expression] {

  override def left: Expression = operand

  override def right: Expression = caseWhen

  override def dataType: DataType = caseWhen.dataType

  override def nullable: Boolean = caseWhen.nullable

  // Before analysis the operand's type is unknown, and the replacement only canonicalizes the CASE.
  override lazy val replacement: Expression = if (operand.deterministic || !resolved) {
    withOperand
  } else {
    SimpleCaseWhenOnce(operand, SimpleCaseWhen.mapOperands(caseWhen) {
      case ref: SimpleCaseOperand => SimpleCaseOperandValue(ref.dataType, ref.nullable)
    })
  }

  private def withOperand: Expression =
    SimpleCaseWhen.mapOperands(caseWhen) { case _: SimpleCaseOperand => operand }

  override def toString: String = withOperand.toString

  override def sql: String = withOperand.sql

  override protected def withNewChildrenInternal(
      newOperand: Expression,
      newCaseWhen: Expression): SimpleCaseWhen = {
    SimpleCaseWhen.create(newOperand, newCaseWhen)
  }
}

object SimpleCaseWhen {
  /**
   * Builds "CASE operand WHEN whenValue THEN result ... [ELSE elseValue] END", comparing the
   * operand with each WHEN value by `compare`.
   */
  def apply(
      operand: Expression,
      branches: Seq[(Expression, Expression)],
      elseValue: Option[Expression],
      compare: (Expression, Expression) => Expression): SimpleCaseWhen = {
    val cases = branches.map { case (whenValue, result) =>
      (compare(SimpleCaseOperand(None), whenValue), result)
    }.toArray.toImmutableArraySeq  // force materialization to make the seq serializable
    create(operand, CaseWhen(cases, elseValue))
  }

  /** Gives the [[SimpleCaseOperand]]s of `caseWhen` the operand once it is resolved. */
  private def create(operand: Expression, caseWhen: Expression): SimpleCaseWhen = {
    val withResolvedOperand = if (operand.resolved) {
      mapOperands(caseWhen) {
        case ref @ SimpleCaseOperand(Some(o)) if o.fastEquals(operand) => ref
        case _: SimpleCaseOperand => SimpleCaseOperand(Some(operand))
      }
    } else {
      caseWhen
    }
    new SimpleCaseWhen(operand, withResolvedOperand)
  }

  /**
   * Replaces the operands of `e` that `f` matches. A simple CASE nested in `e` has its own
   * operand, so the replacement does not go into it.
   */
  def mapOperands(e: Expression)(f: PartialFunction[Expression, Expression]): Expression = {
    e match {
      case _ if f.isDefinedAt(e) => f(e)
      case _: SimpleCaseWhen | _: SimpleCaseWhenOnce => e
      case _ => e.mapChildren(mapOperands(_)(f))
    }
  }
}

/**
 * The operand of the enclosing [[SimpleCaseWhen]] in the comparisons with its WHEN values. Once
 * resolved, the operand is its child, which gives it the operand's type and collation, but it is
 * never evaluated: it is replaced before the query is optimized.
 */
case class SimpleCaseOperand(operand: Option[Expression]) extends Expression {

  override def children: Seq[Expression] = operand.toSeq

  override lazy val resolved: Boolean = operand.exists(_.resolved)

  override def dataType: DataType = operand.map(_.dataType).getOrElse {
    throw SparkException.internalError("The simple CASE operand is not resolved yet")
  }

  override def nullable: Boolean = operand.forall(_.nullable)

  override def eval(input: InternalRow): Any = {
    throw SparkException.internalError("SimpleCaseOperand is replaced before evaluation")
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    throw SparkException.internalError("SimpleCaseOperand is replaced before code generation")
  }

  override def toString: String = operand.map(_.toString).getOrElse("operand")

  override def sql: String = operand.map(_.sql).getOrElse("operand")

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): SimpleCaseOperand = {
    copy(operand = newChildren.headOption)
  }
}

/**
 * Evaluates `operand` once and then `caseWhen`, whose [[SimpleCaseOperandValue]]s read that value.
 */
case class SimpleCaseWhenOnce(operand: Expression, caseWhen: Expression)
  extends BinaryExpression with ConditionalExpression {

  override def left: Expression = operand

  override def right: Expression = caseWhen

  override def dataType: DataType = caseWhen.dataType

  override def nullable: Boolean = caseWhen.nullable

  // The value of the operand is kept between reading it and evaluating `caseWhen`.
  override def stateful: Boolean = true

  // `caseWhen` reads the operand's value rather than only the operator's input row, and a part of
  // it that reads the value would match the same part of another simple CASE, so it is kept away
  // from subexpression elimination.
  override def alwaysEvaluatedInputs: Seq[Expression] = operand :: Nil

  override def withNewAlwaysEvaluatedInputs(
      alwaysEvaluatedInputs: Seq[Expression]): SimpleCaseWhenOnce = {
    copy(operand = alwaysEvaluatedInputs.head)
  }

  override def branchGroups: Seq[Seq[Expression]] = Nil

  @transient private lazy val operandValue = new Array[Any](1)

  @transient private lazy val interpretedCaseWhen = SimpleCaseWhen.mapOperands(caseWhen) {
    case ref: SimpleCaseOperandValue => SimpleCaseOperandHolder(operandValue, ref.dataType)
  }

  override def eval(input: InternalRow): Any = {
    operandValue(0) = operand.eval(input)
    interpretedCaseWhen.eval(input)
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val operandGen = operand.genCode(ctx)
    // Fields rather than locals, so that code `caseWhen` splits off into methods still sees them.
    val isNull = ctx.addMutableState(CodeGenerator.JAVA_BOOLEAN, "simpleCaseOperandIsNull")
    val value = ctx.addMutableState(CodeGenerator.javaType(operand.dataType), "simpleCaseOperand")
    val operandState = SubExprEliminationState(
      ExprCode(JavaCode.isNullGlobal(isNull), JavaCode.global(value, operand.dataType)))
    val operandRefs = mutable.LinkedHashSet.empty[Expression]
    SimpleCaseWhen.mapOperands(caseWhen) {
      case ref: SimpleCaseOperandValue => operandRefs += ref; ref
    }
    // Each `SimpleCaseOperandValue` reads the fields, and no subexpression of the operator is
    // reused.
    val caseWhenGen = ctx.withSubExprEliminationExprs(
        operandRefs.map(ExpressionEquals(_) -> operandState).toMap) {
      Seq(caseWhen.genCode(ctx))
    }.head
    ev.copy(code = code"""
      |${operandGen.code}
      |$isNull = ${operandGen.isNull};
      |$value = ${operandGen.value};
      |${caseWhenGen.code}
      |boolean ${ev.isNull} = ${caseWhenGen.isNull};
      |${CodeGenerator.javaType(dataType)} ${ev.value} = ${caseWhenGen.value};
      """.stripMargin)
  }

  private def withOperand: Expression =
    SimpleCaseWhen.mapOperands(caseWhen) { case _: SimpleCaseOperandValue => operand }

  override def toString: String = withOperand.toString

  override def sql: String = withOperand.sql

  override protected def withNewChildrenInternal(
      newOperand: Expression,
      newCaseWhen: Expression): SimpleCaseWhenOnce = {
    copy(operand = newOperand, caseWhen = newCaseWhen)
  }
}

/**
 * The value of the operand of the enclosing [[SimpleCaseWhenOnce]]. Generated code reads it from
 * the fields `SimpleCaseWhenOnce` fills, and an interpreted `SimpleCaseWhenOnce` replaces it.
 */
case class SimpleCaseOperandValue(dataType: DataType, nullable: Boolean) extends LeafExpression {

  override def eval(input: InternalRow): Any = {
    throw SparkException.internalError("SimpleCaseOperandValue is read by SimpleCaseWhenOnce only")
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    throw SparkException.internalError("SimpleCaseOperandValue is read by SimpleCaseWhenOnce only")
  }

  override def toString: String = "operand"

  override def sql: String = "operand"
}

/** The operand's value that an interpreted [[SimpleCaseWhenOnce]] has read. */
private case class SimpleCaseOperandHolder(value: Array[Any], dataType: DataType)
  extends LeafExpression {

  override def nullable: Boolean = true

  override def eval(input: InternalRow): Any = value(0)

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    throw SparkException.internalError("SimpleCaseOperandHolder is never generated")
  }
}
