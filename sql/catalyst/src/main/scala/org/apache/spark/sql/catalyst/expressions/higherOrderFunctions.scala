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

import java.util.Comparator
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

import scala.collection.mutable
import scala.jdk.CollectionConverters.MapHasAsScala

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{TypeCheckResult, TypeCoercion, UnresolvedException}
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.Cast._
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.catalyst.optimizer.NormalizeFloatingNumbers
import org.apache.spark.sql.catalyst.trees.{BinaryLike, CurrentOrigin, QuaternaryLike, TernaryLike}
import org.apache.spark.sql.catalyst.trees.TreePattern._
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util._
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.array.ByteArrayMethods

/**
 * A placeholder of lambda variables to prevent unexpected resolution of [[LambdaFunction]].
 */
case class UnresolvedNamedLambdaVariable(nameParts: Seq[String])
  extends LeafExpression with NamedExpression with Unevaluable {

  override def name: String =
    nameParts.map(n => if (n.contains(".")) s"`$n`" else n).mkString(".")

  override def exprId: ExprId = throw new UnresolvedException("exprId")
  override def dataType: DataType = throw new UnresolvedException("dataType")
  override def nullable: Boolean = throw new UnresolvedException("nullable")
  override def qualifier: Seq[String] = throw new UnresolvedException("qualifier")
  override def toAttribute: Attribute = throw new UnresolvedException("toAttribute")
  override def newInstance(): NamedExpression = throw new UnresolvedException("newInstance")
  override lazy val resolved = false
  final override val nodePatterns: Seq[TreePattern] = Seq(LAMBDA_VARIABLE)

  override def toString: String = s"lambda '$name"

  override def sql: String = name
}

object UnresolvedNamedLambdaVariable {

  // Counter to ensure lambda variable names are unique
  private val nextVarNameId = new AtomicInteger(0)

  def freshVarName(name: String): String = {
    s"${name}_${nextVarNameId.getAndIncrement()}"
  }
}

/**
 * A named lambda variable.
 */
case class NamedLambdaVariable(
    name: String,
    dataType: DataType,
    nullable: Boolean,
    exprId: ExprId = NamedExpression.newExprId,
    value: AtomicReference[Any] = new AtomicReference())
  extends LeafExpression
  with NamedExpression {

  override def qualifier: Seq[String] = Seq.empty

  override def stateful: Boolean = true

  override def newInstance(): NamedExpression =
    copy(exprId = NamedExpression.newExprId, value = new AtomicReference())

  override def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): NamedLambdaVariable =
    copy(value = new AtomicReference())

  override def toAttribute: Attribute = {
    AttributeReference(name, dataType, nullable, Metadata.empty)(exprId, Seq.empty)
  }

  // Check if this lambda variable is referenced outside the lambda function it is bound to
  override def references: AttributeSet = AttributeSet(toAttribute)

  override def eval(input: InternalRow): Any = value.get

  override def toString: String = s"lambda $name#${exprId.id}$typeSuffix"

  override def simpleString(maxFields: Int): String = {
    s"lambda $name#${exprId.id}: ${dataType.simpleString(maxFields)}"
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    ctx.getLambdaVar(exprId.id)
  }
}

/**
 * A lambda function and its arguments. A lambda function can be hidden when a user wants to
 * process an completely independent expression in a [[HigherOrderFunction]], the lambda function
 * and its variables are then only used for internal bookkeeping within the higher order function.
 */
case class LambdaFunction(
    function: Expression,
    arguments: Seq[NamedExpression],
    hidden: Boolean = false)
  extends Expression {

  override def children: Seq[Expression] = function +: arguments
  override def dataType: DataType = function.dataType
  override def nullable: Boolean = function.nullable
  final override val nodePatterns: Seq[TreePattern] = Seq(LAMBDA_FUNCTION)

  // Check if lambda variables bound to this lambda function are referenced in the wrong scope
  override def references: AttributeSet = if (resolved) {
    function.references -- AttributeSet(arguments.flatMap(_.references))
  } else {
    super.references
  }

  lazy val bound: Boolean = arguments.forall(_.resolved)

  override def eval(input: InternalRow): Any = function.eval(input)

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    function.genCode(ctx)
  }

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): LambdaFunction =
    copy(
      function = newChildren.head,
      arguments = newChildren.tail.asInstanceOf[Seq[NamedExpression]])
}

object LambdaFunction {
  val identity: LambdaFunction = {
    val id = UnresolvedNamedLambdaVariable(Seq("id"))
    LambdaFunction(id, Seq(id))
  }
}

/**
 * A higher order function takes one or more (lambda) functions and applies these to some objects.
 * The function produces a number of variables which can be consumed by some lambda function.
 */
trait HigherOrderFunction extends Expression with ExpectsInputTypes {

  override def nullable: Boolean = arguments.exists(_.nullable)

  final override val nodePatterns: Seq[TreePattern] = Seq(HIGH_ORDER_FUNCTION)

  /**
   * Arguments of the higher ordered function.
   */
  def arguments: Seq[Expression]

  /**
   * Arguments that are always evaluated when the higher order function is evaluated.
   */
  def alwaysEvaluatedArguments: Seq[Expression] = arguments

  def argumentTypes: Seq[AbstractDataType]

  /**
   * All arguments have been resolved. This means that the types and nullability of (most of) the
   * lambda function arguments is known, and that we can start binding the lambda functions.
   */
  lazy val argumentsResolved: Boolean = arguments.forall(_.resolved)

  /**
   * Checks the argument data types, returns `TypeCheckResult.success` if it's valid,
   * or returns a `TypeCheckResult` with an error message if invalid.
   * Note: it's not valid to call this method until `argumentsResolved == true`.
   */
  def checkArgumentDataTypes(): TypeCheckResult = {
    ExpectsInputTypes.checkInputDataTypes(arguments, argumentTypes)
  }

  /**
   * Functions applied by the higher order function.
   */
  def functions: Seq[Expression]

  def functionTypes: Seq[AbstractDataType]

  override def inputTypes: Seq[AbstractDataType] = argumentTypes ++ functionTypes

  /**
   * All inputs must be resolved and all functions must be resolved lambda functions.
   */
  override lazy val resolved: Boolean = argumentsResolved && functions.forall {
    case l: LambdaFunction => l.resolved
    case _ => false
  }

  /**
   * Bind the lambda functions to the [[HigherOrderFunction]] using the given bind function. The
   * bind function takes the potential lambda and it's (partial) arguments and converts this into
   * a bound lambda function.
   */
  final def bind(
      f: (Expression, Seq[(DataType, Boolean)]) => LambdaFunction): HigherOrderFunction = {
    CurrentOrigin.withOrigin(origin) {
      val res = bindInternal(f)
      res.copyTagsFrom(this)
      res
    }
  }

  protected def bindInternal(
      f: (Expression, Seq[(DataType, Boolean)]) => LambdaFunction): HigherOrderFunction

  // Make sure the lambda variables refer the same instances as of arguments for case that the
  // variables in instantiated separately during serialization or for some reason.
  @transient lazy val functionsForEval: Seq[Expression] = functions.map {
    case LambdaFunction(function, arguments, hidden) =>
      val argumentMap = arguments.map { arg => arg.exprId -> arg }.toMap
      function.transformUp {
        case variable: NamedLambdaVariable if argumentMap.contains(variable.exprId) =>
          argumentMap(variable.exprId)
      }
  }

  override lazy val canonicalized: Expression = {
    var currExprId = -1
    // Number the lambda variables bound in this higher-order function: the arguments of its lambda
    // functions, including those of nested higher-order functions. A free variable, bound by an
    // enclosing lambda function, keeps its exprId. Otherwise `filter(ys, y -> y > x1)` and
    // `filter(ys, y -> y > x2)` would be semantically equal whenever `x1` and `x2` have the same
    // data type and nullability.
    //
    // Only variables not already renamed are numbered or renamed. A renamed `NamedLambdaVariable`
    // carries `value = null` (see the rename below); any other one carries an `AtomicReference`.
    // When this HOF is nested inside another, the enclosing HOF's `canonicalized` renames the
    // variables bound in its whole subtree first, then canonicalizes the children - which re-enters
    // this method on the nested HOF. Its variables are then already numbered uniquely across the
    // nesting levels, and numbering them again here could make them collide with the variables of
    // the enclosing lambda functions.
    val boundExprIds = functions.flatMap(_.collect {
      case f: LambdaFunction => f.arguments.collect {
        case l: NamedLambdaVariable if l.value != null => l.exprId
      }
    }.flatten).toSet
    val argumentMap = functions.flatMap(_.collect {
      case l: NamedLambdaVariable if l.value != null && boundExprIds.contains(l.exprId) =>
        currExprId += 1
        l.exprId -> currExprId
    }).toMap

    val cleaned = this.transformUp {
      case l: NamedLambdaVariable if l.value != null && argumentMap.contains(l.exprId) =>
        val newExprId = argumentMap(l.exprId)
        NamedLambdaVariable("none", l.dataType, l.nullable, exprId = ExprId(newExprId), null)
      // A free variable gets one shared value in place of its own. The optimizer works on a fresh
      // copy of the plan, where every occurrence of a lambda variable has its own value, and the
      // value takes part in the equality. The shared value is not null, so a free variable never
      // equals a renamed bound variable.
      case l: NamedLambdaVariable if l.value != null =>
        l.copy(value = HigherOrderFunction.FreeVariableValue)
    }
    val canonicalizedChildren = cleaned.children.map(_.canonicalized)
    withNewChildren(canonicalizedChildren)
  }


  protected def assignAtomic(
      atomicRef: String,
      value: String,
      isNull: String = FalseLiteral,
      nullable: Boolean = false) = {
    if (nullable) {
      s"""
        if ($isNull) {
          $atomicRef.set(null);
        } else {
          $atomicRef.set($value);
        }
      """
    } else {
      s"$atomicRef.set($value);"
    }
  }

  protected def assignArrayElement(
      ctx: CodegenContext,
      arrayName: String,
      elementCode: ExprCode,
      elementVar: NamedLambdaVariable,
      index: String): String = {
    val elementType = elementVar.dataType
    val elementAtomic = ctx.addReferenceObj("lambdaElement", elementVar.value)
    val extractElement = CodeGenerator.getValue(arrayName, elementType, index)
    val atomicAssign = assignAtomic(elementAtomic, elementCode.value,
      elementCode.isNull, elementVar.nullable)

    if (elementVar.nullable) {
      s"""
        ${elementCode.isNull} = $arrayName.isNullAt($index);
        ${elementCode.value} = ${elementCode.isNull}
          ? ${CodeGenerator.defaultValue(elementType)} : $extractElement;
        $atomicAssign
      """
    } else {
      s"""
        ${elementCode.value} = $extractElement;
        $atomicAssign
      """
    }
  }

  protected def assignIndex(
      ctx: CodegenContext,
      indexCode: ExprCode,
      indexVar: NamedLambdaVariable,
      index: String): String = {
    val indexAtomic = ctx.addReferenceObj("lambdaIndex", indexVar.value)
    s"""
      ${indexCode.value} = $index;
      ${assignAtomic(indexAtomic, indexCode.value)}
    """
  }
}

object HigherOrderFunction {
  // The value of every free lambda variable in a canonicalized higher-order function.
  private val FreeVariableValue = new AtomicReference[Any]()
}

/**
 * Trait for functions having as input one argument and one function.
 */
trait SimpleHigherOrderFunction extends HigherOrderFunction with BinaryLike[Expression] {

  def argument: Expression

  override def arguments: Seq[Expression] = argument :: Nil

  def argumentType: AbstractDataType

  override def argumentTypes: Seq[AbstractDataType] = argumentType :: Nil

  def function: Expression

  override def functions: Seq[Expression] = function :: Nil

  def functionType: AbstractDataType = AnyDataType

  override def functionTypes: Seq[AbstractDataType] = functionType :: Nil

  def functionForEval: Expression = functionsForEval.head

  override def left: Expression = argument
  override def right: Expression = function

  /**
   * Called by [[eval]]. If a subclass keeps the default nullability, it can override this method
   * in order to save null-check code.
   */
  protected def nullSafeEval(inputRow: InternalRow, argumentValue: Any): Any =
    throw QueryExecutionErrors.notOverrideExpectedMethodsError(this.getClass.getName,
      "eval", "nullSafeEval")

  override def eval(inputRow: InternalRow): Any = {
    val value = argument.eval(inputRow)
    if (value == null) {
      null
    } else {
      nullSafeEval(inputRow, value)
    }
  }

  protected def nullSafeCodeGen(
      ctx: CodegenContext,
      ev: ExprCode,
      f: String => String): ExprCode = {
    val argumentGen = argument.genCode(ctx)
    val resultCode = f(argumentGen.value)

    if (nullable) {
      val nullSafeEval = ctx.nullSafeExec(argument.nullable, argumentGen.isNull)(resultCode)
      ev.copy(code = code"""
        |${argumentGen.code}
        |boolean ${ev.isNull} = ${argumentGen.isNull};
        |${CodeGenerator.javaType(dataType)} ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
        |$nullSafeEval
      """)
    } else {
      ev.copy(code = code"""
        |${argumentGen.code}
        |${CodeGenerator.javaType(dataType)} ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
        |$resultCode
      """, isNull = FalseLiteral)
    }
  }
}

trait ArrayBasedSimpleHigherOrderFunction extends SimpleHigherOrderFunction {
  override def argumentType: AbstractDataType = ArrayType
}

trait MapBasedSimpleHigherOrderFunction extends SimpleHigherOrderFunction {
  override def argumentType: AbstractDataType = MapType
}

/**
 * A higher-order function whose result type is its argument's type, because it returns a subset or
 * reordering of the input rather than the lambda's values. Members: `filter`, `map_filter`,
 * `array_sort` (e.g. `filter(array<int>, ...) => array<int>`). Provides the shared `dataType`.
 *
 * The counterpart is [[ResultTypeFromFunction]]; the split is a real property of the expression,
 * not of any evaluation: `filter` keeps its input's type, `transform`'s type follows the lambda.
 */
trait ResultTypeFromArgument extends SimpleHigherOrderFunction {
  override def dataType: DataType = argument.dataType
}

/**
 * A higher-order function whose result type follows its lambda, not its argument. Members:
 * `transform`, `transform_keys`, `transform_values`, `zip_with`, `map_zip_with`, `aggregate`, and
 * the predicates `exists` / `forall` (whose boolean lambda gives a boolean result).
 *
 * Each member computes its own `dataType` (array of the element type, a re-keyed/re-valued map, the
 * fold result, ...), so this is a marker with no shared implementation - the counterpart of
 * [[ResultTypeFromArgument]].
 */
trait ResultTypeFromFunction extends HigherOrderFunction

/**
 * Transform elements in an array using the transform function. This is similar to
 * a `map` in functional programming.
 */
@ExpressionDescription(
  usage = "_FUNC_(expr, func) - Transforms elements in an array using the function.",
  arguments = """
    Arguments:
      * expr - The array whose elements are transformed.
        An expression that evaluates to an array.
      * func - The function applied to each element.
        A lambda function.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(array(1, 2, 3), x -> x + 1);
       [2,3,4]
      > SELECT _FUNC_(array(1, 2, 3), (x, i) -> x + i);
       [1,3,5]
  """,
  since = "2.4.0",
  group = "lambda_funcs")
case class ArrayTransform(
    argument: Expression,
    function: Expression)
  extends ArrayBasedSimpleHigherOrderFunction with ResultTypeFromFunction {

  override def dataType: ArrayType = ArrayType(function.dataType, function.nullable)

  override protected def bindInternal(
      f: (Expression, Seq[(DataType, Boolean)]) => LambdaFunction): ArrayTransform = {
    val ArrayType(elementType, containsNull) = argument.dataType
    function match {
      case LambdaFunction(_, arguments, _) if arguments.size == 2 =>
        copy(function = f(function, (elementType, containsNull) :: (IntegerType, false) :: Nil))
      case _ =>
        copy(function = f(function, (elementType, containsNull) :: Nil))
    }
  }

  @transient lazy val (elementVar, indexVar) = {
    val LambdaFunction(_, (elementVar: NamedLambdaVariable) +: tail, _) = function
    val indexVar = if (tail.nonEmpty) {
      Some(tail.head.asInstanceOf[NamedLambdaVariable])
    } else {
      None
    }
    (elementVar, indexVar)
  }

  override def nullSafeEval(inputRow: InternalRow, argumentValue: Any): Any = {
    val arr = argumentValue.asInstanceOf[ArrayData]
    val f = functionForEval
    val result = new GenericArrayData(new Array[Any](arr.numElements()))
    var i = 0
    while (i < arr.numElements()) {
      elementVar.value.set(arr.get(i, elementVar.dataType))
      if (indexVar.isDefined) {
        indexVar.get.value.set(i)
      }
      val v = InternalRow.copyValue(f.eval(inputRow))
      result.update(i, v)
      i += 1
    }
    result
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    ctx.withLambdaVars(Seq(elementVar) ++ indexVar, varCodes => {
      val elementCode = varCodes.head
      val indexCode = varCodes.tail.headOption

      nullSafeCodeGen(ctx, ev, arg => {
        val numElements = ctx.freshName("numElements")
        val arrayData = ctx.freshName("arrayData")
        val i = ctx.freshName("i")

        val initialization = CodeGenerator.createArrayData(
          arrayData, dataType.elementType, numElements, s" $prettyName failed.")

        val functionCode = functionForEval.genCode(ctx)

        val elementAssignment = assignArrayElement(ctx, arg, elementCode, elementVar, i)
        val indexAssignment = indexCode.map(c => assignIndex(ctx, c, indexVar.get, i))
        val varAssignments = (Seq(elementAssignment) ++ indexAssignment).mkString("\n")

        // Some expressions return internal buffers that we have to copy
        val copy = if (CodeGenerator.isPrimitiveType(function.dataType)) {
          s"${functionCode.value}"
        } else {
          s"InternalRow.copyValue(${functionCode.value})"
        }
        val resultNull = if (function.nullable) Some(functionCode.isNull.toString) else None
        val resultAssignment = CodeGenerator.setArrayElement(arrayData, dataType.elementType,
          i, copy, isNull = resultNull)

        s"""
            |final int $numElements = $arg.numElements();
            |$initialization
            |for (int $i = 0; $i < $numElements; $i++) {
            |  $varAssignments
            |  ${functionCode.code}
            |  $resultAssignment
            |}
            |${ev.value} = $arrayData;
          """.stripMargin
      })
    })
  }

  override def nodeName: String = "transform"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): ArrayTransform =
    copy(argument = newLeft, function = newRight)
}

/**
 * Sorts elements in an array using a comparator function.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """_FUNC_(expr, func) - Sorts the input array. If func is omitted, sort
    in ascending order. The elements of the input array must be orderable.
    NaN is greater than any non-NaN elements for double/float type.
    Null elements will be placed at the end of the returned array.
    Since 3.0.0 this function also sorts and returns the array based on the
    given comparator function. The comparator will take two arguments representing
    two elements of the array.
    It returns a negative integer, 0, or a positive integer as the first element is less than,
    equal to, or greater than the second element. If the comparator function returns null,
    the function will fail and raise an error.
    """,
  arguments = """
    Arguments:
      * expr - The input array to sort.
        An expression that evaluates to an array.
      * func - The comparator function used to determine the sort order.
        A lambda function returning an integer.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(array(5, 6, 1), (left, right) -> case when left < right then -1 when left > right then 1 else 0 end);
       [1,5,6]
      > SELECT _FUNC_(array('bc', 'ab', 'dc'), (left, right) -> case when left is null and right is null then 0 when left is null then -1 when right is null then 1 when left < right then 1 when left > right then -1 else 0 end);
       ["dc","bc","ab"]
      > SELECT _FUNC_(array('b', 'd', null, 'c', 'a'));
       ["a","b","c","d",null]
  """,
  since = "2.4.0",
  group = "lambda_funcs")
// scalastyle:on line.size.limit
case class ArraySort(
    argument: Expression,
    function: Expression,
    allowNullComparisonResult: Boolean)
  extends ArrayBasedSimpleHigherOrderFunction with CodegenFallback with ResultTypeFromArgument {

  def this(argument: Expression, function: Expression) = {
    this(
      argument,
      function,
      SQLConf.get.getConf(SQLConf.LEGACY_ALLOW_NULL_COMPARISON_RESULT_IN_ARRAY_SORT))
  }

  def this(argument: Expression) = this(argument, ArraySort.defaultComparator)

  @transient lazy val elementType: DataType =
    argument.dataType.asInstanceOf[ArrayType].elementType

  override def checkInputDataTypes(): TypeCheckResult = {
    checkArgumentDataTypes() match {
      case TypeCheckResult.TypeCheckSuccess =>
        argument.dataType match {
          case ArrayType(_, _) =>
            if (function.dataType == IntegerType) {
              TypeCheckResult.TypeCheckSuccess
            } else {
              DataTypeMismatch(
                errorSubClass = "UNEXPECTED_RETURN_TYPE",
                messageParameters = Map(
                  "functionName" -> toSQLId(function.prettyName),
                  "expectedType" -> toSQLType(IntegerType),
                  "actualType" -> toSQLType(function.dataType)
                )
              )
            }
          case _ =>
            DataTypeMismatch(
              errorSubClass = "UNEXPECTED_INPUT_TYPE",
              messageParameters = Map(
                "paramIndex" -> ordinalNumber(0),
                "requiredType" -> toSQLType(ArrayType),
                "inputSql" -> toSQLExpr(argument),
                "inputType" -> toSQLType(argument.dataType)
              )
            )
        }
      case failure => failure
    }
  }

  override protected def bindInternal(
      f: (Expression, Seq[(DataType, Boolean)]) => LambdaFunction): ArraySort = {
    val ArrayType(elementType, containsNull) = argument.dataType
        copy(function =
          f(function, (elementType, containsNull) :: (elementType, containsNull) :: Nil))
  }

  @transient lazy val LambdaFunction(_,
    Seq(firstElemVar: NamedLambdaVariable, secondElemVar: NamedLambdaVariable), _) = function

  def comparator(inputRow: InternalRow): Comparator[Any] = {
    val f = functionForEval
    (o1: Any, o2: Any) => {
      firstElemVar.value.set(o1)
      secondElemVar.value.set(o2)
      val cmp = f.eval(inputRow)
      if (!allowNullComparisonResult && cmp == null) {
        throw QueryExecutionErrors.comparatorReturnsNull(o1.toString, o1.toString)
      }
      cmp.asInstanceOf[Int]
    }
  }

  override def nullSafeEval(inputRow: InternalRow, argumentValue: Any): Any = {
    val arr = argumentValue.asInstanceOf[ArrayData].toArray[AnyRef](elementType)
    if (elementType != NullType) {
      java.util.Arrays.sort(arr, comparator(inputRow))
    }
    new GenericArrayData(arr.asInstanceOf[Array[Any]])
  }

  override def nodeName: String = "array_sort"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): ArraySort =
    copy(argument = newLeft, function = newRight)
}

object ArraySort {

  def apply(argument: Expression, function: Expression): ArraySort = {
    new ArraySort(argument, function)
  }

  def comparator(left: Expression, right: Expression): Expression = {
    val lit0 = Literal(0)
    val lit1 = Literal(1)
    val litm1 = Literal(-1)

    If(And(IsNull(left), IsNull(right)), lit0,
      If(IsNull(left), lit1, If(IsNull(right), litm1,
        If(LessThan(left, right), litm1, If(GreaterThan(left, right), lit1, lit0)))))
  }

  // Default Comparator only works for orderable types.
  // This is validated by the underlying LessTan and GreaterThan
  val defaultComparator: LambdaFunction = {
    val left = UnresolvedNamedLambdaVariable(Seq("left"))
    val right = UnresolvedNamedLambdaVariable(Seq("right"))
    LambdaFunction(comparator(left, right), Seq(left, right))
  }
}

/**
 * Filters entries in a map using the provided function.
 */
@ExpressionDescription(
  usage = "_FUNC_(expr, func) - Filters entries in a map using the function.",
  arguments = """
    Arguments:
      * expr - A map expression.
      * func - A lambda function `(k, v) -> boolean` that returns whether the entry with
          key `k` and value `v` should be kept.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(map(1, 0, 2, 2, 3, -1), (k, v) -> k > v);
       {1:0,3:-1}
  """,
  since = "3.0.0",
  group = "lambda_funcs")
case class MapFilter(
    argument: Expression,
    function: Expression)
  extends MapBasedSimpleHigherOrderFunction with ResultTypeFromArgument {

  @transient lazy val (keyVar, valueVar) = {
    val args = function.asInstanceOf[LambdaFunction].arguments
    (args.head.asInstanceOf[NamedLambdaVariable], args.tail.head.asInstanceOf[NamedLambdaVariable])
  }

  @transient lazy val MapType(keyType, valueType, valueContainsNull) = argument.dataType

  override protected def bindInternal(
      f: (Expression, Seq[(DataType, Boolean)]) => LambdaFunction): MapFilter = {
    copy(function = f(function, (keyType, false) :: (valueType, valueContainsNull) :: Nil))
  }

  override def nullSafeEval(inputRow: InternalRow, argumentValue: Any): Any = {
    val m = argumentValue.asInstanceOf[MapData]
    val f = functionForEval
    val retKeys = new mutable.ListBuffer[Any]
    val retValues = new mutable.ListBuffer[Any]
    m.foreach(keyType, valueType, (k, v) => {
      keyVar.value.set(k)
      valueVar.value.set(v)
      if (f.eval(inputRow).asInstanceOf[Boolean]) {
        retKeys += k
        retValues += v
      }
    })
    ArrayBasedMapData(retKeys.toArray, retValues.toArray)
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    ctx.withLambdaVars(Seq(keyVar, valueVar), { case Seq(keyCode, valueCode) =>
      nullSafeCodeGen(ctx, ev, arg => {
        val keyArray = ctx.freshName("keyArray")
        val valueArray = ctx.freshName("valueArray")
        val numElements = ctx.freshName("numElements")
        val count = ctx.freshName("count")
        val entryTracker = ctx.freshName("entryTracker")
        val resultKeys = ctx.freshName("resultKeys")
        val resultValues = ctx.freshName("resultValues")
        val keep = ctx.freshName("keep")
        val i = ctx.freshName("i")
        val j = ctx.freshName("j")

        val trackerInit = CodeGenerator.createArrayData(
          entryTracker, BooleanType, numElements, s" $prettyName failed.")
        val keysInit = CodeGenerator.createArrayData(
          resultKeys, keyType, count, s" $prettyName failed.")
        val valuesInit = CodeGenerator.createArrayData(
          resultValues, valueType, count, s" $prettyName failed.")

        val functionCode = functionForEval.genCode(ctx)

        val keyAssignment = assignArrayElement(ctx, keyArray, keyCode, keyVar, i)
        val valueAssignment = assignArrayElement(ctx, valueArray, valueCode, valueVar, i)
        val trackerAssignment =
          CodeGenerator.setArrayElement(entryTracker, BooleanType, i, keep, isNull = None)

        val getTrackerValue = CodeGenerator.getValue(entryTracker, BooleanType, i)
        val copyKey = CodeGenerator.createArrayAssignment(
          resultKeys, keyType, keyArray, j, i, needNullCheck = false)
        val copyValue = CodeGenerator.createArrayAssignment(
          resultValues, valueType, valueArray, j, i, needNullCheck = valueContainsNull)
        val mapClass = classOf[ArrayBasedMapData].getName

        // Two passes so the predicate is evaluated once per entry: the first records each
        // entry's result in `entryTracker` and counts the kept entries; the second copies the
        // kept keys and values into result arrays of that size.
        s"""
            |final ArrayData $keyArray = $arg.keyArray();
            |final ArrayData $valueArray = $arg.valueArray();
            |final int $numElements = $arg.numElements();
            |$trackerInit
            |int $count = 0;
            |for (int $i = 0; $i < $numElements; $i++) {
            |  $keyAssignment
            |  $valueAssignment
            |  ${functionCode.code}
            |  boolean $keep = !${functionCode.isNull} && ${functionCode.value};
            |  $trackerAssignment
            |  if ($keep) {
            |    $count++;
            |  }
            |}
            |$keysInit
            |$valuesInit
            |int $j = 0;
            |for (int $i = 0; $i < $numElements; $i++) {
            |  if ($getTrackerValue) {
            |    $copyKey
            |    $copyValue
            |    $j++;
            |  }
            |}
            |${ev.value} = new $mapClass($resultKeys, $resultValues);
          """.stripMargin
      })
    })
  }

  override def functionType: AbstractDataType = BooleanType

  override def nodeName: String = "map_filter"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): MapFilter =
    copy(argument = newLeft, function = newRight)
}

/**
 * Filters the input array using the given lambda function.
 */
@ExpressionDescription(
  usage = "_FUNC_(expr, func) - Filters the input array using the given predicate.",
  arguments = """
    Arguments:
      * expr - The array to filter.
        An expression that evaluates to an array.
      * func - The predicate used to filter the array.
        A lambda function returning a boolean.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(array(1, 2, 3), x -> x % 2 == 1);
       [1,3]
      > SELECT _FUNC_(array(0, 2, 3), (x, i) -> x > i);
       [2,3]
      > SELECT _FUNC_(array(0, null, 2, 3, null), x -> x IS NOT NULL);
       [0,2,3]
  """,
  since = "2.4.0",
  group = "lambda_funcs",
  note = """
    The inner function may use the index argument since 3.0.0.
  """)
case class ArrayFilter(
    argument: Expression,
    function: Expression)
  extends ArrayBasedSimpleHigherOrderFunction with ResultTypeFromArgument {

  override def functionType: AbstractDataType = BooleanType

  override protected def bindInternal(
      f: (Expression, Seq[(DataType, Boolean)]) => LambdaFunction): ArrayFilter = {
    val ArrayType(elementType, containsNull) = argument.dataType
    function match {
      case LambdaFunction(_, arguments, _) if arguments.size == 2 =>
        copy(function = f(function, (elementType, containsNull) :: (IntegerType, false) :: Nil))
      case _ =>
        copy(function = f(function, (elementType, containsNull) :: Nil))
    }
  }

  @transient lazy val (elementVar, indexVar) = {
    val LambdaFunction(_, (elementVar: NamedLambdaVariable) +: tail, _) = function
    val indexVar = tail.headOption.map(_.asInstanceOf[NamedLambdaVariable])
    (elementVar, indexVar)
  }

  override def nullSafeEval(inputRow: InternalRow, argumentValue: Any): Any = {
    val arr = argumentValue.asInstanceOf[ArrayData]
    val f = functionForEval
    val buffer = new mutable.ArrayBuffer[Any](arr.numElements())
    var i = 0
    while (i < arr.numElements()) {
      elementVar.value.set(arr.get(i, elementVar.dataType))
      if (indexVar.isDefined) {
        indexVar.get.value.set(i)
      }
      if (f.eval(inputRow).asInstanceOf[Boolean]) {
        buffer += elementVar.value.get
      }
      i += 1
    }
    new GenericArrayData(buffer)
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    ctx.withLambdaVars(Seq(elementVar) ++ indexVar, varCodes => {
      val elementCode = varCodes.head
      val indexCode = varCodes.tail.headOption

      nullSafeCodeGen(ctx, ev, arg => {
        val numElements = ctx.freshName("numElements")
        val count = ctx.freshName("count")
        val arrayTracker = ctx.freshName("arrayTracker")
        val arrayData = ctx.freshName("arrayData")
        val keep = ctx.freshName("keep")
        val i = ctx.freshName("i")
        val j = ctx.freshName("j")

        val arrayType = dataType.asInstanceOf[ArrayType]

        val trackerInit = CodeGenerator.createArrayData(
          arrayTracker, BooleanType, numElements, s" $prettyName failed.")
        val resultInit = CodeGenerator.createArrayData(
          arrayData, arrayType.elementType, count, s" $prettyName failed.")

        val functionCode = functionForEval.genCode(ctx)

        val elementAssignment = assignArrayElement(ctx, arg, elementCode, elementVar, i)
        val indexAssignment = indexCode.map(c => assignIndex(ctx, c, indexVar.get, i))
        val varAssignments = (Seq(elementAssignment) ++ indexAssignment).mkString("\n")

        val resultAssignment = CodeGenerator.setArrayElement(arrayTracker, BooleanType,
          i, keep, isNull = None)

        val getTrackerValue = CodeGenerator.getValue(arrayTracker, BooleanType, i)
        val copy = CodeGenerator.createArrayAssignment(arrayData, arrayType.elementType, arg,
          j, i, arrayType.containsNull)

        // This takes a two passes to avoid evaluating the predicate multiple times
        // The first pass evaluates each element in the array, tracks how many elements
        // returned true, and tracks the result of each element in a boolean array `arrayTracker`.
        // The second pass copies elements from the original array to the new array created
        // based on the number of elements matching the first pass.

        s"""
            |final int $numElements = $arg.numElements();
            |$trackerInit
            |int $count = 0;
            |for (int $i = 0; $i < $numElements; $i++) {
            |  $varAssignments
            |  ${functionCode.code}
            |  boolean $keep = !${functionCode.isNull} && ${functionCode.value};
            |  $resultAssignment
            |  if ($keep) {
            |    $count++;
            |  }
            |}
            |
            |$resultInit
            |int $j = 0;
            |for (int $i = 0; $i < $numElements; $i++) {
            |  if ($getTrackerValue) {
            |    $copy
            |    $j++;
            |  }
            |}
            |${ev.value} = $arrayData;
          """.stripMargin
      })
    })
  }

  override def nodeName: String = "filter"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): ArrayFilter =
    copy(argument = newLeft, function = newRight)
}

/**
 * Tests whether a predicate holds for one or more elements in the array.
 */
@ExpressionDescription(usage =
  "_FUNC_(expr, pred) - Tests whether a predicate holds for one or more elements in the array.",
  arguments = """
    Arguments:
      * expr - The array to test.
        An expression that evaluates to an array.
      * pred - The predicate tested against the array elements.
        A lambda function returning a boolean.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(array(1, 2, 3), x -> x % 2 == 0);
       true
      > SELECT _FUNC_(array(1, 2, 3), x -> x % 2 == 10);
       false
      > SELECT _FUNC_(array(1, null, 3), x -> x % 2 == 0);
       NULL
      > SELECT _FUNC_(array(0, null, 2, 3, null), x -> x IS NULL);
       true
      > SELECT _FUNC_(array(1, 2, 3), x -> x IS NULL);
       false
  """,
  since = "2.4.0",
  group = "lambda_funcs")
case class ArrayExists(
    argument: Expression,
    function: Expression,
    followThreeValuedLogic: Boolean)
  extends ArrayBasedSimpleHigherOrderFunction with Predicate with ResultTypeFromFunction {

  def this(argument: Expression, function: Expression) = {
    this(
      argument,
      function,
      SQLConf.get.getConf(SQLConf.LEGACY_ARRAY_EXISTS_FOLLOWS_THREE_VALUED_LOGIC))
  }

  override def stringArgs: Iterator[Any] = super.stringArgs.take(2)

  override def nullable: Boolean =
    if (followThreeValuedLogic) {
      super.nullable || function.nullable
    } else {
      super.nullable
    }

  override def functionType: AbstractDataType = BooleanType

  override protected def bindInternal(
      f: (Expression, Seq[(DataType, Boolean)]) => LambdaFunction): ArrayExists = {
    val ArrayType(elementType, containsNull) = argument.dataType
    copy(function = f(function, (elementType, containsNull) :: Nil))
  }

  @transient lazy val LambdaFunction(_, Seq(elementVar: NamedLambdaVariable), _) = function

  override def nullSafeEval(inputRow: InternalRow, argumentValue: Any): Any = {
    val arr = argumentValue.asInstanceOf[ArrayData]
    val f = functionForEval
    var exists = false
    var foundNull = false
    var i = 0
    while (i < arr.numElements() && !exists) {
      elementVar.value.set(arr.get(i, elementVar.dataType))
      val ret = f.eval(inputRow)
      if (ret == null) {
        foundNull = true
      } else if (ret.asInstanceOf[Boolean]) {
        exists = true
      }
      i += 1
    }
    if (exists) {
      true
    } else if (followThreeValuedLogic && foundNull) {
      null
    } else {
      false
    }
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    ctx.withLambdaVars(Seq(elementVar), { case Seq(elementCode) =>
      nullSafeCodeGen(ctx, ev, arg => {
        val numElements = ctx.freshName("numElements")
        val exists = ctx.freshName("exists")
        val foundNull = ctx.freshName("foundNull")
        val i = ctx.freshName("i")

        val functionCode = functionForEval.genCode(ctx)
        val elementAssignment = assignArrayElement(ctx, arg, elementCode, elementVar, i)
        val threeWayLogic = if (followThreeValuedLogic) TrueLiteral else FalseLiteral

        val nullCheck = if (nullable) {
          s"""
            if ($threeWayLogic && !$exists && $foundNull) {
              ${ev.isNull} = true;
            }
          """
        } else {
          ""
        }

        s"""
            |final int $numElements = ${arg}.numElements();
            |boolean $exists = false;
            |boolean $foundNull = false;
            |int $i = 0;
            |while ($i < $numElements && !$exists) {
            |  $elementAssignment
            |  ${functionCode.code}
            |  if (${functionCode.isNull}) {
            |    $foundNull = true;
            |  } else if (${functionCode.value}) {
            |    $exists = true;
            |  }
            |  $i++;
            |}
            |$nullCheck
            |${ev.value} = $exists;
          """.stripMargin
      })
    })
  }

  override def nodeName: String = "exists"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): ArrayExists =
    copy(argument = newLeft, function = newRight)
}

object ArrayExists {
  def apply(argument: Expression, function: Expression): ArrayExists = {
    new ArrayExists(argument, function)
  }
}

/**
 * Tests whether a predicate holds for all elements in the array.
 */
@ExpressionDescription(usage =
  "_FUNC_(expr, pred) - Tests whether a predicate holds for all elements in the array.",
  arguments = """
    Arguments:
      * expr - The array to test.
        An expression that evaluates to an array.
      * pred - The predicate tested against the array elements.
        A lambda function returning a boolean.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(array(1, 2, 3), x -> x % 2 == 0);
       false
      > SELECT _FUNC_(array(2, 4, 8), x -> x % 2 == 0);
       true
      > SELECT _FUNC_(array(1, null, 3), x -> x % 2 == 0);
       false
      > SELECT _FUNC_(array(2, null, 8), x -> x % 2 == 0);
       NULL
  """,
  since = "3.0.0",
  group = "lambda_funcs")
case class ArrayForAll(
    argument: Expression,
    function: Expression)
  extends ArrayBasedSimpleHigherOrderFunction with Predicate with ResultTypeFromFunction {

  override def nullable: Boolean =
      super.nullable || function.nullable

  override def functionType: AbstractDataType = BooleanType

  override protected def bindInternal(
      f: (Expression, Seq[(DataType, Boolean)]) => LambdaFunction): ArrayForAll = {
    val ArrayType(elementType, containsNull) = argument.dataType
    copy(function = f(function, (elementType, containsNull) :: Nil))
  }

  @transient lazy val LambdaFunction(_, Seq(elementVar: NamedLambdaVariable), _) = function

  /*
   * true for all non null elements foundNull      result
   *    F                              F             F
   *    F                              T             F
   *    T                              F             T
   *    T                              T             N
   */
  override def nullSafeEval(inputRow: InternalRow, argumentValue: Any): Any = {
    val arr = argumentValue.asInstanceOf[ArrayData]
    val f = functionForEval
    var forall = true
    var foundNull = false
    var i = 0
    while (i < arr.numElements() && forall) {
      elementVar.value.set(arr.get(i, elementVar.dataType))
      val ret = f.eval(inputRow)
      if (ret == null) {
        foundNull = true
      } else if (!ret.asInstanceOf[Boolean]) {
        forall = false
      }
      i += 1
    }
    if (foundNull && forall) {
      null
    } else {
      forall
    }
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    ctx.withLambdaVars(Seq(elementVar), { case Seq(elementCode) =>
      nullSafeCodeGen(ctx, ev, arg => {
        val numElements = ctx.freshName("numElements")
        val forall = ctx.freshName("forall")
        val foundNull = ctx.freshName("foundNull")
        val i = ctx.freshName("i")

        val functionCode = functionForEval.genCode(ctx)
        val elementAssignment = assignArrayElement(ctx, arg, elementCode, elementVar, i)

        val nullCheck = if (nullable) {
          s"""
            if ($forall && $foundNull) {
              ${ev.isNull} = true;
            }
          """
        } else {
          ""
        }

        s"""
            |final int $numElements = ${arg}.numElements();
            |boolean $forall = true;
            |boolean $foundNull = false;
            |int $i = 0;
            |while ($i < $numElements && $forall) {
            |  $elementAssignment
            |  ${functionCode.code}
            |  if (${functionCode.isNull}) {
            |    $foundNull = true;
            |  } else if (!${functionCode.value}) {
            |    $forall = false;
            |  }
            |  $i++;
            |}
            |$nullCheck
            |${ev.value} = $forall;
          """.stripMargin
      })
    })
  }

  override def nodeName: String = "forall"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): ArrayForAll =
    copy(argument = newLeft, function = newRight)
}

/**
 * Applies a binary operator to a start value and all elements in the array.
 */
@ExpressionDescription(
  usage =
    """
      _FUNC_(expr, start, merge, finish) - Applies a binary operator to an initial state and all
      elements in the array, and reduces this to a single state. The final state is converted
      into the final result by applying a finish function.
    """,
  arguments = """
    Arguments:
      * expr - The input array to reduce.
        An expression that evaluates to an array.
      * start - The initial state to start the reduction from.
        An expression of any type.
      * merge - The binary operator applied to the current state and each array element.
        A lambda function.
      * finish - The function that converts the final state into the result.
        A lambda function.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(array(1, 2, 3), 0, (acc, x) -> acc + x);
       6
      > SELECT _FUNC_(array(1, 2, 3), 0, (acc, x) -> acc + x, acc -> acc * 10);
       60
  """,
  since = "2.4.0",
  group = "lambda_funcs")
case class ArrayAggregate(
    argument: Expression,
    zero: Expression,
    merge: Expression,
    finish: Expression)
  extends HigherOrderFunction with QuaternaryLike[Expression] with ResultTypeFromFunction {

  def this(argument: Expression, zero: Expression, merge: Expression) = {
    this(argument, zero, merge, LambdaFunction.identity)
  }

  override def arguments: Seq[Expression] = argument :: zero :: Nil

  override def alwaysEvaluatedArguments: Seq[Expression] = argument :: Nil

  override def argumentTypes: Seq[AbstractDataType] = ArrayType :: AnyDataType :: Nil

  override def functions: Seq[Expression] = merge :: finish :: Nil

  override def functionTypes: Seq[AbstractDataType] = zero.dataType :: AnyDataType :: Nil

  override def nullable: Boolean = argument.nullable || finish.nullable

  override def dataType: DataType = finish.dataType

  override def checkInputDataTypes(): TypeCheckResult = {
    checkArgumentDataTypes() match {
      case TypeCheckResult.TypeCheckSuccess =>
        // The accumulator is bound as nullable, also its nested values.
        if (!DataTypeUtils.equalsStructurallyAsNullable(zero.dataType, merge.dataType)) {
          DataTypeMismatch(
            errorSubClass = "UNEXPECTED_INPUT_TYPE",
            messageParameters = Map(
              "paramIndex" -> ordinalNumber(2),
              "requiredType" -> toSQLType(zero.dataType),
              "inputSql" -> toSQLExpr(merge),
              "inputType" -> toSQLType(merge.dataType)))
        } else {
          TypeCheckResult.TypeCheckSuccess
        }
      case failure => failure
    }
  }

  override protected def bindInternal(
      f: (Expression, Seq[(DataType, Boolean)]) => LambdaFunction): ArrayAggregate = {
    // Be very conservative with nullable. We cannot be sure that the accumulator does not
    // evaluate to null. So we always set nullable to true here.
    val ArrayType(elementType, containsNull) = argument.dataType
    val acc = zero.dataType.asNullable -> true
    val newMerge = f(merge, acc :: (elementType, containsNull) :: Nil)
    val newFinish = f(finish, acc :: Nil)
    copy(merge = newMerge, finish = newFinish)
  }

  @transient lazy val LambdaFunction(_,
    Seq(accForMergeVar: NamedLambdaVariable, elementVar: NamedLambdaVariable), _) = merge
  @transient lazy val LambdaFunction(_, Seq(accForFinishVar: NamedLambdaVariable), _) = finish

  override def eval(input: InternalRow): Any = {
    val arr = argument.eval(input).asInstanceOf[ArrayData]
    if (arr == null) {
      null
    } else {
      val Seq(mergeForEval, finishForEval) = functionsForEval
      accForMergeVar.value.set(zero.eval(input))
      var i = 0
      while (i < arr.numElements()) {
        elementVar.value.set(arr.get(i, elementVar.dataType))
        accForMergeVar.value.set(InternalRow.copyValue(mergeForEval.eval(input)))
        i += 1
      }
      accForFinishVar.value.set(accForMergeVar.value.get)
      finishForEval.eval(input)
    }
  }

  protected def nullSafeCodeGen(
      ctx: CodegenContext,
      ev: ExprCode,
      f: String => String): ExprCode = {
    val argumentGen = argument.genCode(ctx)
    val resultCode = f(argumentGen.value)

    if (nullable) {
      val nullSafeEval = ctx.nullSafeExec(argument.nullable, argumentGen.isNull)(resultCode)
      ev.copy(code = code"""
        |${argumentGen.code}
        |boolean ${ev.isNull} = ${argumentGen.isNull};
        |${CodeGenerator.javaType(dataType)} ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
        |$nullSafeEval
      """)
    } else {
      ev.copy(code = code"""
        |${argumentGen.code}
        |${CodeGenerator.javaType(dataType)} ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
        |$resultCode
      """, isNull = FalseLiteral)
    }
  }

  protected def assignVar(
      varCode: ExprCode,
      atomicVar: String,
      value: String,
      isNull: String,
      nullable: Boolean): String = {
    val atomicAssign = assignAtomic(atomicVar, value, isNull, nullable)
    if (nullable) {
      s"""
        ${varCode.value} = $value;
        ${varCode.isNull} = $isNull;
        $atomicAssign
      """
    } else {
      s"""
        ${varCode.value} = $value;
        $atomicAssign
      """
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    ctx.withLambdaVars(Seq(elementVar, accForMergeVar, accForFinishVar), varCodes => {
      val Seq(elementCode, accForMergeCode, accForFinishCode) = varCodes

      nullSafeCodeGen(ctx, ev, arg => {
        val numElements = ctx.freshName("numElements")
        val i = ctx.freshName("i")

        val zeroCode = zero.genCode(ctx)
        val Seq(mergeForCodegen, finishForCodegen) = functionsForEval
        val mergeCode = mergeForCodegen.genCode(ctx)
        val finishCode = finishForCodegen.genCode(ctx)

        val elementAssignment = assignArrayElement(ctx, arg, elementCode, elementVar, i)
        val mergeAtomic = ctx.addReferenceObj("lambdaAccForMerge", accForMergeVar.value)
        val finishAtomic = ctx.addReferenceObj("lambdaAccForFinish", accForFinishVar.value)

        val mergeJavaType = CodeGenerator.javaType(accForMergeVar.dataType)
        val finishJavaType = CodeGenerator.javaType(accForFinishVar.dataType)

        // Some expressions return internal buffers that we have to copy
        val mergeCopy = if (CodeGenerator.isPrimitiveType(merge.dataType)) {
          s"${mergeCode.value}"
        } else {
          s"($mergeJavaType)InternalRow.copyValue(${mergeCode.value})"
        }

        val nullCheck = if (nullable) {
          s"${ev.isNull} = ${finishCode.isNull};"
        } else {
          ""
        }

        val initialAssignment = assignVar(accForMergeCode, mergeAtomic, zeroCode.value,
          zeroCode.isNull, accForMergeVar.nullable)

        val mergeAssignment = assignVar(accForMergeCode, mergeAtomic, mergeCopy,
          mergeCode.isNull, accForMergeVar.nullable)

        val finishAssignment = assignVar(accForFinishCode, finishAtomic, accForMergeCode.value,
          accForMergeCode.isNull, accForMergeVar.nullable)

        s"""
            |final int $numElements = ${arg}.numElements();
            |${zeroCode.code}
            |$initialAssignment
            |
            |for (int $i = 0; $i < $numElements; $i++) {
            |  $elementAssignment
            |  ${mergeCode.code}
            |  $mergeAssignment
            |}
            |
            |$finishAssignment
            |${finishCode.code}
            |${ev.value} = ${finishCode.value};
            |$nullCheck
          """.stripMargin
      })
    })
  }

  override def nodeName: String = "aggregate"

  override def first: Expression = argument
  override def second: Expression = zero
  override def third: Expression = merge
  override def fourth: Expression = finish

  override protected def withNewChildrenInternal(first: Expression, second: Expression,
      third: Expression, fourth: Expression): ArrayAggregate =
    copy(argument = first, zero = second, merge = third, finish = fourth)
}

/**
 * Transform Keys for every entry of the map by applying the transform_keys function.
 * Returns map with transformed key entries
 */
@ExpressionDescription(
  usage = "_FUNC_(expr, func) - Transforms elements in a map using the function.",
  arguments = """
    Arguments:
      * expr - A map expression.
      * func - A lambda function `(k, v) -> newKey` producing the transformed key from the
          entry with key `k` and value `v`. The values are kept unchanged.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(map_from_arrays(array(1, 2, 3), array(1, 2, 3)), (k, v) -> k + 1);
       {2:1,3:2,4:3}
      > SELECT _FUNC_(map_from_arrays(array(1, 2, 3), array(1, 2, 3)), (k, v) -> k + v);
       {2:1,4:2,6:3}
  """,
  since = "3.0.0",
  group = "lambda_funcs")
case class TransformKeys(
    argument: Expression,
    function: Expression)
  extends MapBasedSimpleHigherOrderFunction with CodegenFallback with ResultTypeFromFunction {

  @transient lazy val MapType(keyType, valueType, valueContainsNull) = argument.dataType

  override def dataType: MapType = MapType(function.dataType, valueType, valueContainsNull)

  override def stateful: Boolean = true

  override def checkInputDataTypes(): TypeCheckResult = {
    TypeUtils.checkForMapKeyType(function.dataType)
  }

  override protected def bindInternal(
      f: (Expression, Seq[(DataType, Boolean)]) => LambdaFunction): TransformKeys = {
    copy(function = f(function, (keyType, false) :: (valueType, valueContainsNull) :: Nil))
  }

  @transient lazy val LambdaFunction(
    _, Seq(keyVar: NamedLambdaVariable, valueVar: NamedLambdaVariable), _) = function

  private lazy val mapBuilder = new ArrayBasedMapBuilder(dataType.keyType, dataType.valueType)

  override def nullSafeEval(inputRow: InternalRow, argumentValue: Any): Any = {
    val map = argumentValue.asInstanceOf[MapData]
    val resultKeys = new GenericArrayData(new Array[Any](map.numElements()))
    var i = 0
    while (i < map.numElements()) {
      keyVar.value.set(map.keyArray().get(i, keyVar.dataType))
      valueVar.value.set(map.valueArray().get(i, valueVar.dataType))
      val result = InternalRow.copyValue(functionForEval.eval(inputRow))
      resultKeys.update(i, result)
      i += 1
    }
    mapBuilder.from(resultKeys, map.valueArray())
  }

  override def nodeName: String = "transform_keys"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): TransformKeys =
    copy(argument = newLeft, function = newRight)
}

/**
 * Returns a map that applies the function to each value of the map.
 */
@ExpressionDescription(
  usage = "_FUNC_(expr, func) - Transforms values in the map using the function.",
  arguments = """
    Arguments:
      * expr - A map expression.
      * func - A lambda function `(k, v) -> newValue` producing the transformed value from
          the entry with key `k` and value `v`. The keys are kept unchanged.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(map_from_arrays(array(1, 2, 3), array(1, 2, 3)), (k, v) -> v + 1);
       {1:2,2:3,3:4}
      > SELECT _FUNC_(map_from_arrays(array(1, 2, 3), array(1, 2, 3)), (k, v) -> k + v);
       {1:2,2:4,3:6}
  """,
  since = "3.0.0",
  group = "lambda_funcs")
case class TransformValues(
    argument: Expression,
    function: Expression)
  extends MapBasedSimpleHigherOrderFunction with CodegenFallback with ResultTypeFromFunction {

  @transient lazy val MapType(keyType, valueType, valueContainsNull) = argument.dataType

  override def dataType: DataType = MapType(keyType, function.dataType, function.nullable)

  override protected def bindInternal(
      f: (Expression, Seq[(DataType, Boolean)]) => LambdaFunction): TransformValues = {
    copy(function = f(function, (keyType, false) :: (valueType, valueContainsNull) :: Nil))
  }

  @transient lazy val LambdaFunction(
    _, Seq(keyVar: NamedLambdaVariable, valueVar: NamedLambdaVariable), _) = function

  override def nullSafeEval(inputRow: InternalRow, argumentValue: Any): Any = {
    val map = argumentValue.asInstanceOf[MapData]
    val resultValues = new GenericArrayData(new Array[Any](map.numElements()))
    var i = 0
    while (i < map.numElements()) {
      keyVar.value.set(map.keyArray().get(i, keyVar.dataType))
      valueVar.value.set(map.valueArray().get(i, valueVar.dataType))
      val v = InternalRow.copyValue(functionForEval.eval(inputRow))
      resultValues.update(i, v)
      i += 1
    }
    new ArrayBasedMapData(map.keyArray(), resultValues)
  }

  override def nodeName: String = "transform_values"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): TransformValues =
    copy(argument = newLeft, function = newRight)
}

/**
 * Merges two given maps into a single map by applying function to the pair of values with
 * the same key.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage =
    """
      _FUNC_(map1, map2, function) - Merges two given maps into a single map by applying
      function to the pair of values with the same key. For keys only presented in one map,
      NULL will be passed as the value for the missing key. If an input map contains duplicated
      keys, only the first entry of the duplicated key is passed into the lambda function.
    """,
  arguments = """
    Arguments:
      * map1 - The first map expression.
      * map2 - The second map expression.
      * function - A lambda function `(k, v1, v2) -> newValue` that produces the merged value
          for key `k`, where `v1` and `v2` are the values from `map1` and `map2` respectively
          (NULL when the key is missing from that map).
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(map(1, 'a', 2, 'b'), map(1, 'x', 2, 'y'), (k, v1, v2) -> concat(v1, v2));
       {1:"ax",2:"by"}
      > SELECT _FUNC_(map('a', 1, 'b', 2), map('b', 3, 'c', 4), (k, v1, v2) -> coalesce(v1, 0) + coalesce(v2, 0));
       {"a":1,"b":5,"c":4}
  """,
  since = "3.0.0",
  group = "lambda_funcs")
case class MapZipWith(left: Expression, right: Expression, function: Expression)
  extends HigherOrderFunction with CodegenFallback with TernaryLike[Expression]
  with ResultTypeFromFunction {

  def functionForEval: Expression = functionsForEval.head

  @transient lazy val MapType(leftKeyType, leftValueType, leftValueContainsNull) = left.dataType

  @transient lazy val MapType(rightKeyType, rightValueType, rightValueContainsNull) = right.dataType

  @transient lazy val keyType =
    TypeCoercion.findCommonTypeDifferentOnlyInNullFlags(leftKeyType, rightKeyType).get

  @transient lazy val ordering = TypeUtils.getInterpretedOrdering(keyType)

  override def arguments: Seq[Expression] = left :: right :: Nil

  override def argumentTypes: Seq[AbstractDataType] = MapType :: MapType :: Nil

  override def functions: Seq[Expression] = function :: Nil

  override def functionTypes: Seq[AbstractDataType] = AnyDataType :: Nil

  override def dataType: DataType = MapType(keyType, function.dataType, function.nullable)

  override protected def bindInternal(
      f: (Expression, Seq[(DataType, Boolean)]) => LambdaFunction): MapZipWith = {
    val arguments = Seq((keyType, false), (leftValueType, true), (rightValueType, true))
    copy(function = f(function, arguments))
  }

  override def checkArgumentDataTypes(): TypeCheckResult = {
    super.checkArgumentDataTypes() match {
      case TypeCheckResult.TypeCheckSuccess =>
        if (DataTypeUtils.sameTypeAsNullable(leftKeyType, rightKeyType)) {
          TypeUtils.checkForOrderingExpr(leftKeyType, prettyName)
        } else {
          DataTypeMismatch(
            errorSubClass = "MAP_ZIP_WITH_DIFF_TYPES",
            messageParameters = Map(
              "functionName" -> toSQLId(prettyName),
              "leftType" -> toSQLType(leftKeyType),
              "rightType" -> toSQLType(rightKeyType)
            )
          )
        }
      case failure => failure
    }
  }

  override def checkInputDataTypes(): TypeCheckResult = checkArgumentDataTypes()

  override def eval(input: InternalRow): Any = {
    val value1 = left.eval(input)
    if (value1 == null) {
      null
    } else {
      val value2 = right.eval(input)
      if (value2 == null) {
        null
      } else {
        nullSafeEval(input, value1, value2)
      }
    }
  }

  @transient lazy val LambdaFunction(_, Seq(
    keyVar: NamedLambdaVariable,
    value1Var: NamedLambdaVariable,
    value2Var: NamedLambdaVariable),
    _) = function

  /**
   * The function accepts two key arrays and returns a collection of keys with indexes
   * to value arrays. Indexes are represented as an array of two items. This is a small
   * optimization leveraging mutability of arrays.
   */
  @transient private lazy val getKeysWithValueIndexes:
      (ArrayData, ArrayData) => mutable.Iterable[(Any, Array[Option[Int]])] = {
    if (TypeUtils.typeWithProperEquals(keyType) && SQLConf.get.mapZipWithUsesJavaCollections) {
      getKeysWithIndexesFastAsJava
    } else if (TypeUtils.typeWithProperEquals(keyType)) {
      getKeysWithIndexesFastUsingScala
    } else {
      getKeysWithIndexesBruteForce
    }
  }

  private def assertSizeOfArrayBuffer(size: Int): Unit = {
    if (size > ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH) {
      throw QueryExecutionErrors.mapSizeExceedArraySizeWhenZipMapError(size)
    }
  }

  private def getKeysWithIndexesFastUsingScala(keys1: ArrayData, keys2: ArrayData) = {
    val hashMap = new mutable.LinkedHashMap[Any, Array[Option[Int]]]
    for ((z, array) <- Array((0, keys1), (1, keys2))) {
      var i = 0
      while (i < array.numElements()) {
        val key = array.get(i, keyType)
        hashMap.get(key) match {
          case Some(indexes) =>
            if (indexes(z).isEmpty) {
              indexes(z) = Some(i)
            }
          case None =>
            val indexes = Array[Option[Int]](None, None)
            indexes(z) = Some(i)
            hashMap.put(key, indexes)
        }
        i += 1
      }
    }
    hashMap
  }

  private lazy val normalizer: Any => Any = keyType match {
    case FloatType => NormalizeFloatingNumbers.FLOAT_NORMALIZER
    case DoubleType => NormalizeFloatingNumbers.DOUBLE_NORMALIZER
    case _ => identity
  }

  private def getKeysWithIndexesFastAsJava(
      keys1: ArrayData,
      keys2: ArrayData
  ): scala.collection.mutable.LinkedHashMap[Any, Array[Option[Int]]] = {
    val hashMap = new java.util.LinkedHashMap[Any, Array[Option[Int]]]
    for ((z, array) <- Array((0, keys1), (1, keys2))) {
      var i = 0
      while (i < array.numElements()) {
        val key = normalizer(array.get(i, keyType))
        Option(hashMap.get(key)) match {
          case Some(indexes) =>
            if (indexes(z).isEmpty) {
              indexes(z) = Some(i)
            }
          case None =>
            val indexes = Array[Option[Int]](None, None)
            indexes(z) = Some(i)
            hashMap.put(key, indexes)
        }
        i += 1
      }
    }
    scala.collection.mutable.LinkedHashMap(hashMap.asScala.toSeq: _*)
  }

  private def getKeysWithIndexesBruteForce(keys1: ArrayData, keys2: ArrayData) = {
    val arrayBuffer = new mutable.ArrayBuffer[(Any, Array[Option[Int]])]
    for ((z, array) <- Array((0, keys1), (1, keys2))) {
      var i = 0
      while (i < array.numElements()) {
        val key = array.get(i, keyType)
        var found = false
        var j = 0
        while (!found && j < arrayBuffer.size) {
          val (bufferKey, indexes) = arrayBuffer(j)
          if (ordering.equiv(bufferKey, key)) {
            found = true
            if (indexes(z).isEmpty) {
              indexes(z) = Some(i)
            }
          }
          j += 1
        }
        if (!found) {
          assertSizeOfArrayBuffer(arrayBuffer.size)
          val indexes = Array[Option[Int]](None, None)
          indexes(z) = Some(i)
          arrayBuffer += Tuple2(key, indexes)
        }
        i += 1
      }
    }
    arrayBuffer
  }

  private def nullSafeEval(inputRow: InternalRow, value1: Any, value2: Any): Any = {
    val mapData1 = value1.asInstanceOf[MapData]
    val mapData2 = value2.asInstanceOf[MapData]
    val keysWithIndexes = getKeysWithValueIndexes(mapData1.keyArray(), mapData2.keyArray())
    val size = keysWithIndexes.size
    val keys = new GenericArrayData(new Array[Any](size))
    val values = new GenericArrayData(new Array[Any](size))
    val valueData1 = mapData1.valueArray()
    val valueData2 = mapData2.valueArray()
    var i = 0
    for ((key, Array(index1, index2)) <- keysWithIndexes) {
      val v1 = index1.map(valueData1.get(_, leftValueType)).orNull
      val v2 = index2.map(valueData2.get(_, rightValueType)).orNull
      keyVar.value.set(key)
      value1Var.value.set(v1)
      value2Var.value.set(v2)
      keys.update(i, key)
      val v = InternalRow.copyValue(functionForEval.eval(inputRow))
      values.update(i, v)
      i += 1
    }
    new ArrayBasedMapData(keys, values)
  }

  override def nodeName: String = "map_zip_with"

  override def first: Expression = left
  override def second: Expression = right
  override def third: Expression = function

  override protected def withNewChildrenInternal(
      newFirst: Expression, newSecond: Expression, newThird: Expression): MapZipWith =
    copy(
      left = newFirst,
      right = newSecond,
      function = newThird)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(left, right, func) - Merges the two given arrays, element-wise, into a single array using function. If one array is shorter, nulls are appended at the end to match the length of the longer array, before applying function.",
  arguments = """
    Arguments:
      * left - The first array to merge.
        An expression that evaluates to an array.
      * right - The second array to merge.
        An expression that evaluates to an array.
      * func - The function applied element-wise to merge the arrays.
        A lambda function.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(array(1, 2, 3), array('a', 'b', 'c'), (x, y) -> (y, x));
       [{"y":"a","x":1},{"y":"b","x":2},{"y":"c","x":3}]
      > SELECT _FUNC_(array(1, 2), array(3, 4), (x, y) -> x + y);
       [4,6]
      > SELECT _FUNC_(array('a', 'b', 'c'), array('d', 'e', 'f'), (x, y) -> concat(x, y));
       ["ad","be","cf"]
  """,
  since = "2.4.0",
  group = "lambda_funcs")
// scalastyle:on line.size.limit
case class ZipWith(left: Expression, right: Expression, function: Expression)
  extends HigherOrderFunction with TernaryLike[Expression]
  with ResultTypeFromFunction {

  def functionForEval: Expression = functionsForEval.head

  override def arguments: Seq[Expression] = left :: right :: Nil

  // `right` is not evaluated when `left` is null.
  override def alwaysEvaluatedArguments: Seq[Expression] =
    if (left.nullable) left :: Nil else arguments

  override def argumentTypes: Seq[AbstractDataType] = ArrayType :: ArrayType :: Nil

  override def functions: Seq[Expression] = function :: Nil

  override def functionTypes: Seq[AbstractDataType] = AnyDataType :: Nil

  override def dataType: ArrayType = ArrayType(function.dataType, function.nullable)

  override protected def bindInternal(
      f: (Expression, Seq[(DataType, Boolean)]) => LambdaFunction): ZipWith = {
    val ArrayType(leftElementType, _) = left.dataType
    val ArrayType(rightElementType, _) = right.dataType
    copy(function = f(function,
      (leftElementType, true) :: (rightElementType, true) :: Nil))
  }

  @transient lazy val LambdaFunction(_,
    Seq(leftElemVar: NamedLambdaVariable, rightElemVar: NamedLambdaVariable), _) = function

  override def eval(input: InternalRow): Any = {
    val leftArr = left.eval(input).asInstanceOf[ArrayData]
    if (leftArr == null) {
      null
    } else {
      val rightArr = right.eval(input).asInstanceOf[ArrayData]
      if (rightArr == null) {
        null
      } else {
        val resultLength = math.max(leftArr.numElements(), rightArr.numElements())
        val f = functionForEval
        val result = new GenericArrayData(new Array[Any](resultLength))
        var i = 0
        while (i < resultLength) {
          if (i < leftArr.numElements()) {
            leftElemVar.value.set(leftArr.get(i, leftElemVar.dataType))
          } else {
            leftElemVar.value.set(null)
          }
          if (i < rightArr.numElements()) {
            rightElemVar.value.set(rightArr.get(i, rightElemVar.dataType))
          } else {
            rightElemVar.value.set(null)
          }
          val v = InternalRow.copyValue(f.eval(input))
          result.update(i, v)
          i += 1
        }
        result
      }
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    ctx.withLambdaVars(Seq(leftElemVar, rightElemVar), { case Seq(leftElemCode, rightElemCode) =>
      val leftGen = left.genCode(ctx)
      val rightGen = right.genCode(ctx)
      val functionCode = functionForEval.genCode(ctx)

      val leftLength = ctx.freshName("leftLength")
      val rightLength = ctx.freshName("rightLength")
      val numElements = ctx.freshName("numElements")
      val arrayData = ctx.freshName("arrayData")
      val i = ctx.freshName("i")

      val initialization = CodeGenerator.createArrayData(
        arrayData, dataType.elementType, numElements, s" $prettyName failed.")
      val leftAssignment =
        assignElementOrNull(ctx, leftGen.value, leftLength, leftElemCode, leftElemVar, i)
      val rightAssignment =
        assignElementOrNull(ctx, rightGen.value, rightLength, rightElemCode, rightElemVar, i)

      // Some expressions return internal buffers that we have to copy
      val copy = if (CodeGenerator.isPrimitiveType(function.dataType)) {
        s"${functionCode.value}"
      } else {
        s"InternalRow.copyValue(${functionCode.value})"
      }
      val resultNull = if (function.nullable) Some(functionCode.isNull.toString) else None
      val resultAssignment = CodeGenerator.setArrayElement(
        arrayData, dataType.elementType, i, copy, isNull = resultNull)

      val setNotNull = if (nullable) s"${ev.isNull} = false;" else ""
      val zipCode =
        s"""
           |$setNotNull
           |final int $leftLength = ${leftGen.value}.numElements();
           |final int $rightLength = ${rightGen.value}.numElements();
           |final int $numElements = Math.max($leftLength, $rightLength);
           |$initialization
           |for (int $i = 0; $i < $numElements; $i++) {
           |  $leftAssignment
           |  $rightAssignment
           |  ${functionCode.code}
           |  $resultAssignment
           |}
           |${ev.value} = $arrayData;
         """.stripMargin
      val evalCode = ctx.nullSafeExec(left.nullable, leftGen.isNull) {
        s"${rightGen.code}\n" + ctx.nullSafeExec(right.nullable, rightGen.isNull)(zipCode)
      }

      val javaType = CodeGenerator.javaType(dataType)
      val resultDeclaration =
        s"$javaType ${ev.value} = ${CodeGenerator.defaultValue(dataType)};"
      if (nullable) {
        ev.copy(code = code"""
          |${leftGen.code}
          |boolean ${ev.isNull} = true;
          |$resultDeclaration
          |$evalCode
        """.stripMargin)
      } else {
        ev.copy(code = code"""
          |${leftGen.code}
          |$resultDeclaration
          |$evalCode
        """.stripMargin, isNull = FalseLiteral)
      }
    })
  }

  // Assigns the element at `index` to the lambda variable, or null past the end of the array.
  private def assignElementOrNull(
      ctx: CodegenContext,
      array: String,
      length: String,
      elementCode: ExprCode,
      elementVar: NamedLambdaVariable,
      index: String): String = {
    val elementType = elementVar.dataType
    val elementAtomic = ctx.addReferenceObj("lambdaElement", elementVar.value)
    // Some arrays fail when the value of a null element is read.
    s"""
      ${elementCode.isNull} = $index >= $length || $array.isNullAt($index);
      ${elementCode.value} = ${elementCode.isNull}
        ? ${CodeGenerator.defaultValue(elementType)}
        : ${CodeGenerator.getValue(array, elementType, index)};
      ${assignAtomic(elementAtomic, elementCode.value, elementCode.isNull, nullable = true)}
    """
  }

  override def nodeName: String = "zip_with"

  override def first: Expression = left
  override def second: Expression = right
  override def third: Expression = function

  override protected def withNewChildrenInternal(
      newFirst: Expression, newSecond: Expression, newThird: Expression): ZipWith =
    copy(left = newFirst, right = newSecond, function = newThird)
}
