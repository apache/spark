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

package org.apache.spark.sql.catalyst.expressions.codegen

import javax.lang.model.SourceVersion

import scala.annotation.tailrec
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

import com.google.common.util.concurrent.{ExecutionError, UncheckedExecutionException}

import org.apache.spark.{SparkException, SparkIllegalArgumentException}
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys._
import org.apache.spark.metrics.source.CodegenMetrics
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.encoders.HashableWeakReference
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.catalyst.trees.TreePattern.WITH_EXPRESSION
import org.apache.spark.sql.catalyst.types._
import org.apache.spark.sql.catalyst.types.ops.TypeOps
import org.apache.spark.sql.catalyst.util.{ArrayData, MapData, SQLOrderingUtil, UnsafeRowUtils}
import org.apache.spark.sql.catalyst.util.DateTimeConstants.NANOS_PER_MILLIS
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types._
import org.apache.spark.util.{LongAccumulator, NonFateSharingCache, Utils}

/**
 * Java source for evaluating an [[Expression]] given a [[InternalRow]] of input.
 *
 * @param code The sequence of statements required to evaluate the expression.
 *             It should be empty string, if `isNull` and `value` are already existed, or no code
 *             needed to evaluate them (literals).
 * @param isNull A term that holds a boolean value representing whether the expression evaluated
 *                 to null.
 * @param value A term for a (possibly primitive) value of the result of the evaluation. Not
 *              valid if `isNull` is set to `true`.
 */
case class ExprCode(var code: Block, var isNull: ExprValue, var value: ExprValue)

object ExprCode {
  def apply(isNull: ExprValue, value: ExprValue): ExprCode = {
    ExprCode(code = EmptyBlock, isNull, value)
  }

  def forNullValue(dataType: DataType): ExprCode = {
    ExprCode(code = EmptyBlock, isNull = TrueLiteral, JavaCode.defaultLiteral(dataType))
  }

  def forNonNullValue(value: ExprValue): ExprCode = {
    ExprCode(code = EmptyBlock, isNull = FalseLiteral, value = value)
  }
}

/**
 * State used for subexpression elimination.
 *
 * @param eval The source code for evaluating the subexpression.
 * @param children The sequence of subexpressions as the children expressions. Before
 *                 evaluating this subexpression, we should evaluate all children
 *                 subexpressions first. This is used if we want to selectively evaluate
 *                 particular subexpressions, instead of all at once. In the case, we need
 *                 to make sure we evaluate all children subexpressions too.
 */
case class SubExprEliminationState(eval: ExprCode, children: Seq[SubExprEliminationState])

object SubExprEliminationState {
  def apply(eval: ExprCode): SubExprEliminationState = {
    new SubExprEliminationState(eval, Seq.empty)
  }

  def apply(
      eval: ExprCode,
      children: Seq[SubExprEliminationState]): SubExprEliminationState = {
    new SubExprEliminationState(eval, children.reverse)
  }
}

/**
 * Codes and common subexpressions mapping used for subexpression elimination.
 *
 * @param states Foreach expression that is participating in subexpression elimination,
 *               the state to use.
 * @param exprCodesNeedEvaluate Some expression codes that need to be evaluated before
 *                              calling common subexpressions.
 */
case class SubExprCodes(
    states: Map[ExpressionEquals, SubExprEliminationState],
    exprCodesNeedEvaluate: Seq[ExprCode])

/**
 * How [[CodegenContext.collectInputs]] answers at the points where moving generated code into a
 * method needs a different answer for different callers. Each field is one such point; the
 * companion holds the policies in use.
 *
 * @param rowWherever pass `INPUT_ROW` wherever it is set, rather than only where the code reads
 *                    it.
 * @param hoistDeferredInputs take an input the operator has not evaluated yet out of `currentVars`
 *                            to be evaluated ahead of the method, rather than refuse the method.
 * @param hoistOnlyColumnReads refuse the method where an input to hoist does more than read a
 *                             column (`Block.onlyReadsColumns`). Such an input is an expression of
 *                             an operator below, which the code may read only for some rows, inside
 *                             a branch; ahead of the method it is evaluated for every row, and may
 *                             fail, or call a UDF, for a row it was not evaluated for.
 * @param refuseSubExprStates refuse a node subexpression elimination has computed, rather than
 *                            take the variables of its state and stop there.
 * @param onlyStatesRead take a state only for a node whose generated code reads it: a node whose
 *                       code is its child's (`Alias`, `Collate`, a `Cast` that changes nothing)
 *                       is looked through to the child, and any other node that overrides
 *                       `genCode` is refused.
 * @param followCommonExprs follow a `With` and a `CommonExpressionRef` into the definitions the
 *                          code computes, rather than walk them like any other node.
 * @param onlyNames refuse a value no parameter can name, rather than pass over an expression and
 *                  pass a variable. A variable that is not a name fails testing either way, if
 *                  the walk reaches it before its first refusal: here under this policy, and
 *                  otherwise where an operator builds a method taking it
 *                  (`CodegenContext.assertMethodParameters`). The row a whole stage split appends
 *                  is not checked (SPARK-60510).
 * @param fieldsNeedNoArgument leave a variable naming a field `addMutableState` registered out of
 *                             the arguments, the method reading it as it stands, rather than pass
 *                             it.
 * @param checkParamLength refuse a method whose parameters would pass the JVM's limit.
 */
private[sql] case class InputPolicy(
    rowWherever: Boolean,
    hoistDeferredInputs: Boolean,
    hoistOnlyColumnReads: Boolean,
    refuseSubExprStates: Boolean,
    onlyStatesRead: Boolean,
    followCommonExprs: Boolean,
    onlyNames: Boolean,
    fieldsNeedNoArgument: Boolean,
    checkParamLength: Boolean)

private[sql] object InputPolicy {

  /**
   * The methods an operator moves its own code into - the subexpression functions, the aggregate
   * functions, `ExpandExec`'s switch cases - whose callers check the parameter length themselves.
   * See `CodeGenerator.getLocalInputVariableValues`.
   */
  val operatorMethod: InputPolicy = InputPolicy(
    rowWherever = true,
    hoistDeferredInputs = true,
    hoistOnlyColumnReads = false,
    refuseSubExprStates = false,
    onlyStatesRead = false,
    followCommonExprs = false,
    onlyNames = false,
    fieldsNeedNoArgument = false,
    checkParamLength = false)

  /** The method a `With` definition is computed in. See `CodegenContext.CommonExprSlots`. */
  val commonExpressionMethod: InputPolicy = InputPolicy(
    rowWherever = true,
    hoistDeferredInputs = false,
    hoistOnlyColumnReads = false,
    refuseSubExprStates = true,
    onlyStatesRead = false,
    followCommonExprs = true,
    onlyNames = true,
    fieldsNeedNoArgument = false,
    checkParamLength = true)

  /**
   * A method split out of an expression's code under whole stage codegen, such as a block of a
   * `CaseWhen`'s branches; see `CodegenContext.splitExpressionsWithSources`. The method is called
   * where the code was, inside the operator's method or a method that operator split out, so it
   * takes `INPUT_ROW` only where the code reads it, since an operator may leave `INPUT_ROW` naming
   * a local that is out of scope there; and a state's variables where the code reads the state,
   * so that its arguments are among those of an enclosing method, which stops at a state too,
   * looking through a node whose code is its child's. Its caller checks the parameter length,
   * its own arguments included.
   */
  val wholeStageSplit: InputPolicy = InputPolicy(
    rowWherever = false,
    hoistDeferredInputs = false,
    hoistOnlyColumnReads = false,
    refuseSubExprStates = false,
    onlyStatesRead = true,
    followCommonExprs = true,
    onlyNames = true,
    fieldsNeedNoArgument = true,
    checkParamLength = false)

  /**
   * The method an operator's output is split into under whole stage codegen; see
   * `CodegenContext.generateOutputsWithWholeStageSplit`. It is `wholeStageSplit`, but walked
   * before the output's code is generated, so it takes the column reads not evaluated yet out of
   * `currentVars`, for the caller to evaluate ahead of the call. An output that reads any other
   * input not evaluated yet is not split.
   */
  val wholeStageOutput: InputPolicy =
    wholeStageSplit.copy(hoistDeferredInputs = true, hoistOnlyColumnReads = true)
}

/**
 * What whole stage codegen does with an expression it could split into methods
 * ([[CodegenContext.splitExpressionsWithSources]]), which `WholeStageCodegenExec.doCodeGen` sets
 * on the context of each generation of a stage. An expression is known by its
 * [[WholeStageSplitKey]], which is the same in every generation of the stage.
 */
private[sql] sealed trait WholeStageSplit

private[sql] object WholeStageSplit {

  /** The code stays in one piece, as with `spark.sql.codegen.wholeStage.splitExpressions` off. */
  case object Off extends WholeStageSplit

  /**
   * The code stays in one piece, and the code of each expression a split could take is marked
   * with its index in `CodegenContext.wholeStageSplitsRecorded`
   * (`CodeGenerator.wholeStageSplitMarker`), so that the methods it lands in can be found.
   */
  case object Record extends WholeStageSplit

  /** The expressions in `only` are split, or every one where it is None. */
  case class Split(only: Option[Set[WholeStageSplitKey]]) extends WholeStageSplit
}

/**
 * An expression [[CodegenContext.splitExpressionsWithSources]] could split, as each generation of a
 * stage knows it: the sources of its pieces, with the values of lambda variables left out, and its
 * occurrence among the expressions with those sources in the generation. A fresh copy of a lambda
 * variable gets a new value, which takes part in its equality, so the values would make the copies
 * that each generation makes unequal; and two copies of one expression, such as a projection's CASE
 * WHEN and the one a filter pushed below it evaluates, can land in different methods, of which only
 * one may be past the limit.
 */
private[sql] case class WholeStageSplitKey(sources: Seq[Seq[Expression]], occurrence: Int)

/**
 * What [[CodegenContext.collectInputs]] found that the code generated for some expressions reads.
 *
 * @param arguments the local variables to pass, in the order the walk first met them.
 * @param readsRow whether the code reads `INPUT_ROW` through an input the operator has not put
 *                 in `currentVars`. A call to a `With` definition's method that takes the row is
 *                 told from the code instead (`CodegenContext.wholeStageSplitArguments`).
 * @param inputsToEvaluate the code of the inputs taken out of `currentVars`, under
 *                         `InputPolicy.hoistDeferredInputs`, to be evaluated ahead of the method.
 */
private[sql] case class CollectedInputs(
    arguments: Seq[VariableValue],
    readsRow: Boolean,
    inputsToEvaluate: Seq[ExprCode])

/**
 * The main information about a new added function.
 *
 * @param functionName String representing the name of the function
 * @param innerClassName Optional value which is empty if the function is added to
 *                       the outer class, otherwise it contains the name of the
 *                       inner class in which the function has been added.
 * @param innerClassInstance Optional value which is empty if the function is added to
 *                           the outer class, otherwise it contains the name of the
 *                           instance of the inner class in the outer class.
 */
private[codegen] case class NewFunctionSpec(
    functionName: String,
    innerClassName: Option[String],
    innerClassInstance: Option[String])

/**
 * A context for codegen, tracking a list of objects that could be passed into generated Java
 * function.
 */
class CodegenContext extends Logging {

  import CodeGenerator._

  /**
   * Holding a list of objects that could be used passed into generated class.
   */
  val references: mutable.ArrayBuffer[Any] = new mutable.ArrayBuffer[Any]()

  /**
   * Add an object to `references`.
   *
   * Returns the code to access it.
   *
   * This does not to store the object into field but refer it from the references field at the
   * time of use because number of fields in class is limited so we should reduce it.
   *
   * `objName` labels the reference in a comment of the generated source, so it must be a
   * constant, never text that comes from a query.
   */
  def addReferenceObj(objName: String, obj: Any, className: String = null): String = {
    val idx = references.length
    references += obj
    val clsName = Option(className).getOrElse(CodeGenerator.typeName(obj.getClass))
    s"(($clsName) references[$idx] /* $objName */)"
  }

  /**
   * Holding the variable name of the input row of the current operator, will be used by
   * `BoundReference` to generate code.
   *
   * Note that if `currentVars` is not null, `BoundReference` prefers `currentVars` over `INPUT_ROW`
   * to generate code. If you want to make sure the generated code use `INPUT_ROW`, you need to set
   * `currentVars` to null, or set `currentVars(i)` to null for certain columns, before calling
   * `Expression.genCode`.
   */
  var INPUT_ROW = "i"

  /**
   * Holding a list of generated columns as input of current operator, will be used by
   * BoundReference to generate code.
   */
  var currentVars: Seq[ExprCode] = null

  /**
   * Java expression used by leaf operators (e.g. `RangeExec`, `SampleExec`)
   * in place of the stage's `partitionIndex` field. `UnionExec` overrides
   * this per child so that fused children observe their child-local index.
   */
  var currentPartitionIndexVar: String = "partitionIndex"

  /**
   * Holding a map of current lambda variables.
   */
  var currentLambdaVars: mutable.Map[Long, ExprCode] = mutable.HashMap.empty

  def withLambdaVars(
      namedLambdas: Seq[NamedLambdaVariable],
      f: Seq[ExprCode] => ExprCode): ExprCode = {
    val lambdaVars = namedLambdas.map { lambda =>
      val id = lambda.exprId.id
      if (currentLambdaVars.get(id).nonEmpty) {
        throw QueryExecutionErrors.lambdaVariableAlreadyDefinedError(id)
      }
      val isNull = if (lambda.nullable) {
        JavaCode.isNullGlobal(addMutableState(JAVA_BOOLEAN, "lambdaIsNull"))
      } else {
        FalseLiteral
      }
      val value = addMutableState(javaType(lambda.dataType), "lambdaValue")
      val lambdaVar = ExprCode(isNull, JavaCode.global(value, lambda.dataType))
      currentLambdaVars.put(id, lambdaVar)
      lambdaVar
    }

    val result = f(lambdaVars)
    namedLambdas.map(_.exprId.id).foreach(currentLambdaVars.remove)
    result
  }

  def getLambdaVar(id: Long): ExprCode = {
    currentLambdaVars.getOrElse(
      id,
      throw QueryExecutionErrors.lambdaVariableNotDefinedError(id))
  }

  /**
   * The slots a `CommonExpressionRef` reads: the value and its nullness, plus the flag saying
   * whether this row has computed them yet, and the definition to compute them from.
   */
  case class CommonExprSlots(
      value: ExprCode,
      computed: String,
      definition: Expression) {

    // Not constructor parameters: a mutable one takes part in `equals`/`hashCode`/`copy`, so a
    // slot's hash would change as it is filled and a `copy` would carry another scope's code.
    private var fillCode: Option[Block] = None
    private var filling: Boolean = false

    /**
     * The code that computes the definition into the slots and sets `computed`, which a reference
     * emits behind that flag. Cached, so every reference shares whatever mutable state the
     * definition allocated, such as an RNG.
     *
     * The cache lives on the slot, so it lasts exactly as long as the scope: the code names the
     * `INPUT_ROW` and `currentVars` in effect when it was generated. `GenerateOrdering` generates
     * its key once per comparison side under a different row variable, so a slot shared between the
     * sides would read the wrong row, or not compile where `Expression.reduceCodeSize` has hoisted
     * the reference into a method taking one row.
     *
     * `filling` catches a definition that references its own id, which would otherwise re-enter and
     * recurse, since `fillCode` is set only after `definition.genCode` returns.
     *
     * The body goes into a method where it is worth it -- a definition that is or holds another
     * `With`, or a body past the split threshold -- so it is emitted once per scope rather than
     * once per reference, which for nested `With`s would double per level. `methodArgs` says what
     * the method takes, and which definitions cannot have one.
     */
    def fill: Block = {
      if (fillCode.isEmpty) {
        if (filling) {
          throw SparkException.internalError(
            "Cannot generate a common expression whose definition references it: " +
              definition.toString)
        }
        filling = true
        try {
          fillCode = Some(build)
        } finally {
          filling = false
        }
      }
      fillCode.get
    }

    private def build: Block = {
      val defGen = definition.genCode(CodegenContext.this)
      // Whether the isNull slot exists is decided by the definition, so it is read off the slot
      // rather than off a reference's own `nullable`: taking it from both would let the two
      // disagree, and either emit `false = <isNull>;`, which does not compile, or leave the slot
      // holding the previous row's nullness.
      val assignIsNull = if (value.isNull == FalseLiteral) {
        ""
      } else {
        s"${value.isNull} = ${defGen.isNull};"
      }
      val body = code"""
         |${defGen.code}
         |$assignIsNull
         |${value.value} = ${defGen.value};
         |$computed = true;
       """.stripMargin
      // A definition that is or holds another `With` is the shape whose code doubles per level, and
      // what this is aimed at. A definition reading a sibling definition of the same `With` doubles
      // the same way, but not through this arm: a `CommonExpressionRef` carries `COMMON_EXPR_REF`,
      // not `WITH_EXPRESSION`, so a short one reaches a method only through the length arm. Nothing
      // builds that tree today (`With.refsToBind` says why). The length arm keeps one body from
      // being split once per reference; it fires in the band just under the threshold where
      // `reduceCodeSize` applies, since `body` is assembled after `definition.genCode` already ran
      // it.
      val worthAMethod = definition.containsPattern(WITH_EXPRESSION) ||
        body.length > SQLConf.get.methodSplitThreshold
      (if (worthAMethod) methodArgs else None) match {
        case Some(args) =>
          val funcName = freshName("computeCommonExpr")
          val params = args.map(a => s"${typeName(a.javaType)} ${a.variableName}").mkString(", ")
          val argNames = args.map(_.variableName)
          assertSplitCallsWithin(body.toString, argNames, funcName)
          val funcFullName = addNewFunctionTaking(funcName, argNames,
            s"""
               |private void $funcName($params) {
               |  $body
               |}
           """.stripMargin)
          code"$funcFullName(${argNames.mkString(", ")});"
        case None =>
          body
      }
    }

    /**
     * The locals to pass the method, or None where a method is not possible. What it collects are
     * the values the body would otherwise read from the scope the call replaces it in: the input
     * row, and an input variable the operator evaluated before generating this expression. Those
     * variables are declared by code the operator emits ahead of this expression, so they enclose
     * every reference to this definition; the input row is taken on the operator's word that
     * `INPUT_ROW` names something in scope where it has this expression generated, which is what
     * `Expression.reduceCodeSize` takes it on as well.
     *
     * A definition that reads an input variable the operator has *not* evaluated yet gets no
     * method: that variable's code cannot travel into one, since it was generated by the operator
     * producing the row, against that operator's scope, so it names a local of that scope -- the
     * column batch's row index, or the input adapter's row. Nor can it be hoisted to before the
     * call, the way `getLocalInputVariableValues` does for subexpression elimination, since that
     * evaluates it on rows that reach no reference.
     *
     * Nor does a definition that is or holds a node subexpression elimination has computed. Which
     * values the body reads there cannot be told from the tree: `Expression.genCode` reads the
     * state, for a `With` as much as anything else since `With` overrides only `doGenCode`, while
     * `Alias`, `Collate` and an identity `Cast` override `genCode` and generate their child again
     * -- two different parameter lists. Refusing also keeps what this collects within what
     * `getLocalInputVariableValues` collects for the operator's whole expression, which stops at a
     * state as well and computes the parameters of the methods `ExpandExec` and the aggregates move
     * this call into.
     *
     * The two remaining refusals are local: a value no parameter can name, and the descriptor
     * length. The walk is `collectInputs`, under `InputPolicy.commonExpressionMethod`.
     */
    private def methodArgs: Option[Seq[VariableValue]] =
      collectInputs(Seq(definition), InputPolicy.commonExpressionMethod, subExprEliminationExprs)
        .map(_.arguments)
  }

  /**
   * Holding a map of the common expressions of the `With` expressions currently being generated,
   * the same way [[currentLambdaVars]] holds the variables of the enclosing lambdas.
   */
  var currentCommonExprs: mutable.Map[Long, CommonExprSlots] = mutable.HashMap.empty

  /**
   * The functions added so far that take `INPUT_ROW`: the methods `CommonExprSlots.build` makes
   * of `With` definitions, and the split and group functions of a whole stage split. Code that
   * calls one passes the row, so a method split out of that code must take the row too, whether
   * the row is read there or passed on - a CASE WHEN inside a CASE WHEN's branch, split first,
   * leaves its calls in the outer one's block. Known by the function's name, which is in the code
   * that calls it, rather than by the definition: one `With` can be generated more than once, as
   * a method in one place and inline in another, and the split computes its arguments only after
   * all of them are generated.
   */
  private val functionsTakingRow = mutable.HashSet.empty[String]

  /**
   * [[addNewFunction]] for a function whose parameters are named `argumentNames`, registered in
   * [[functionsTakingRow]] where one of them is `INPUT_ROW`.
   */
  private def addNewFunctionTaking(
      funcName: String,
      argumentNames: Seq[String],
      funcCode: String): String = {
    val funcFullName = addNewFunction(funcName, funcCode)
    if (INPUT_ROW != null && argumentNames.contains(INPUT_ROW)) {
      functionsTakingRow += funcName
    }
    funcFullName
  }

  /** Whether `code` calls a function that takes `INPUT_ROW` ([[functionsTakingRow]]). */
  private def callsFunctionTakingRow(code: String): Boolean =
    functionsTakingRow.nonEmpty && CodeGenerator.CallSite.findAllMatchIn(code)
      .exists(m => functionsTakingRow.contains(m.group(1)))

  /**
   * Allocates a value slot and a `computed` flag per definition, generates `f` with them in scope,
   * then takes them out of scope again. A reference generated inside `f` reads the slots back by
   * id and fills them the first time it is reached on a row -- the enclosing `With` only clears the
   * flags.
   */
  def withCommonExprs(defs: Seq[CommonExpressionDef])(f: Seq[CommonExprSlots] => ExprCode)
    : ExprCode = {
    // The ids this call registered, so the cleanup takes back exactly those: the duplicate-id check
    // below throws partway, and removing by the whole `defs` list would take that duplicate out of
    // the enclosing scope that still owns it. Allocating inside the `try` is what runs the cleanup
    // at all -- otherwise the slots allocated before the throw stay registered, and a later
    // `getCommonExpr` for one of those ids resolves an orphan instead of reporting it out of scope.
    val added = mutable.ArrayBuffer.empty[Long]
    try {
      val slots = defs.map { d =>
        val id = d.id.id
        if (currentCommonExprs.contains(id)) {
          throw SparkException.internalError(s"Common expression $id is already being generated")
        }
        val isNull = if (d.nullable) {
          JavaCode.isNullGlobal(addMutableState(JAVA_BOOLEAN, "commonExprIsNull"))
        } else {
          FalseLiteral
        }
        val value = addMutableState(javaType(d.dataType), "commonExprValue")
        val slot = CommonExprSlots(
          ExprCode(isNull, JavaCode.global(value, d.dataType)),
          addMutableState(JAVA_BOOLEAN, "commonExprComputed"),
          d.child)
        currentCommonExprs.put(id, slot)
        added += id
        slot
      }
      f(slots)
    } finally {
      added.foreach(currentCommonExprs.remove)
    }
  }

  def getCommonExpr(id: Long): CommonExprSlots = {
    currentCommonExprs.getOrElse(
      id,
      throw SparkException.internalError(s"Common expression $id is not in scope"))
  }

  /**
   * Holding expressions' inlined mutable states like `MonotonicallyIncreasingID.count` as a
   * 2-tuple: java type, variable name.
   * As an example, ("int", "count") will produce code:
   * {{{
   *   private int count;
   * }}}
   * as a member variable
   *
   * They will be kept as member variables in generated classes like `SpecificProjection`.
   *
   * Exposed for tests only.
   */
  private[catalyst] val inlinedMutableStates: mutable.ArrayBuffer[(String, String)] =
    mutable.ArrayBuffer.empty[(String, String)]

  /**
   * The mapping between mutable state types and corresponding compacted arrays.
   * The keys are java type string. The values are [[MutableStateArrays]] which encapsulates
   * the compacted arrays for the mutable states with the same java type.
   *
   * Exposed for tests only.
   */
  private[catalyst] val arrayCompactedMutableStates: mutable.Map[String, MutableStateArrays] =
    mutable.Map.empty[String, MutableStateArrays]

  // An array holds the code that will initialize each state
  // Exposed for tests only.
  private[catalyst] val mutableStateInitCode: mutable.ArrayBuffer[String] =
    mutable.ArrayBuffer.empty[String]

  // Tracks the names of all the mutable states.
  private val mutableStateNames: mutable.HashSet[String] = mutable.HashSet.empty

  /**
   * This class holds a set of names of mutableStateArrays that is used for compacting mutable
   * states for a certain type, and holds the next available slot of the current compacted array.
   */
  class MutableStateArrays {
    val arrayNames = mutable.ListBuffer.empty[String]
    createNewArray()

    private[this] var currentIndex = 0

    private def createNewArray() = {
      val newArrayName = freshName("mutableStateArray")
      mutableStateNames += newArrayName
      arrayNames.append(newArrayName)
    }

    def getCurrentIndex: Int = currentIndex

    /**
     * Returns the reference of next available slot in current compacted array. The size of each
     * compacted array is controlled by the constant `MUTABLESTATEARRAY_SIZE_LIMIT`.
     * Once reaching the threshold, new compacted array is created.
     */
    def getNextSlot(): String = {
      if (currentIndex < MUTABLESTATEARRAY_SIZE_LIMIT) {
        val res = s"${arrayNames.last}[$currentIndex]"
        currentIndex += 1
        res
      } else {
        createNewArray()
        currentIndex = 1
        s"${arrayNames.last}[0]"
      }
    }

  }

  /**
   * A map containing the mutable states which have been defined so far using
   * `addImmutableStateIfNotExists`. Each entry contains the name of the mutable state as key and
   * its Java type and init code as value.
   */
  private val immutableStates: mutable.Map[String, (String, String)] =
    mutable.Map.empty[String, (String, String)]

  /**
   * Add a mutable state as a field to the generated class. c.f. the comments above.
   *
   * @param javaType Java type of the field. Note that short names can be used for some types,
   *                 e.g. InternalRow, UnsafeRow, UnsafeArrayData, etc. Other types will have to
   *                 specify the fully-qualified Java type name. See
   *                 `CodeCompiler.DefaultImports` for the list of default imports available.
   *                 Also, generic type arguments are kept in field declarations, but stripped
   *                 from array creation expressions because Java forbids generic array creation.
   * @param variableName Name of the field.
   * @param initFunc Function includes statement(s) to put into the init() method to initialize
   *                 this field. The argument is the name of the mutable state variable.
   *                 If left blank, the field will be default-initialized.
   * @param forceInline whether the declaration and initialization code may be inlined rather than
   *                    compacted. Please set `true` into forceInline for one of the followings:
   *                    1. use the original name of the status
   *                    2. expect to non-frequently generate the status
   *                       (e.g. not much sort operators in one stage)
   * @param useFreshName If this is false and the mutable state ends up inlining in the outer
   *                     class, the name is not changed
   * @return the name of the mutable state variable, which is the original name or fresh name if
   *         the variable is inlined to the outer class, or an array access if the variable is to
   *         be stored in an array of variables of the same type. To hand it out as an
   *         `ExprValue`, use `JavaCode.global` or `isNullGlobal`, not `JavaCode.variable`: an
   *         array access cannot name a method parameter (`CodegenContext.collectInputs`).
   *         A variable will be inlined into the outer class when one of the following conditions
   *         are satisfied:
   *         1. forceInline is true
   *         2. its type is primitive type and the total number of the inlined mutable variables
   *            is less than `OUTER_CLASS_VARIABLES_THRESHOLD`
   *         3. its type is multi-dimensional array
   *         When a variable is compacted into an array, the max size of the array for compaction
   *         is given by `MUTABLESTATEARRAY_SIZE_LIMIT`.
   */
  def addMutableState(
      javaType: String,
      variableName: String,
      initFunc: String => String = _ => "",
      forceInline: Boolean = false,
      useFreshName: Boolean = true): String = {

    // want to put a primitive type variable at outerClass for performance
    val canInlinePrimitive = isPrimitiveType(javaType) &&
      (inlinedMutableStates.length < OUTER_CLASS_VARIABLES_THRESHOLD)
    if (forceInline || canInlinePrimitive || javaType.contains("[][]")) {
      val varName = if (useFreshName) freshName(variableName) else variableName
      val initCode = initFunc(varName)
      inlinedMutableStates += ((javaType, varName))
      mutableStateInitCode += initCode
      mutableStateNames += varName
      varName
    } else {
      val arrays = arrayCompactedMutableStates.getOrElseUpdate(javaType, new MutableStateArrays)
      val element = arrays.getNextSlot()

      val initCode = initFunc(element)
      mutableStateInitCode += initCode
      element
    }
  }

  /**
   * Add an immutable state as a field to the generated class only if it does not exist yet a field
   * with that name. This helps reducing the number of the generated class' fields, since the same
   * variable can be reused by many functions.
   *
   * Even though the added variables are not declared as final, they should never be reassigned in
   * the generated code to prevent errors and unexpected behaviors.
   *
   * Internally, this method calls `addMutableState`.
   *
   * @param javaType Java type of the field.
   * @param variableName Name of the field.
   * @param initFunc Function includes statement(s) to put into the init() method to initialize
   *                 this field. The argument is the name of the mutable state variable.
   */
  def addImmutableStateIfNotExists(
      javaType: String,
      variableName: String,
      initFunc: String => String = _ => ""): Unit = {
    val existingImmutableState = immutableStates.get(variableName)
    if (existingImmutableState.isEmpty) {
      addMutableState(javaType, variableName, initFunc, useFreshName = false, forceInline = true)
      immutableStates(variableName) = (javaType, initFunc(variableName))
    } else {
      val (prevJavaType, prevInitCode) = existingImmutableState.get
      assert(prevJavaType == javaType, s"$variableName has already been defined with type " +
        s"$prevJavaType and now it is tried to define again with type $javaType.")
      assert(prevInitCode == initFunc(variableName), s"$variableName has already been defined " +
        s"with different initialization statements.")
    }
  }

  /**
   * Add buffer variable which stores data coming from an [[InternalRow]]. This methods guarantees
   * that the variable is safely stored, which is important for (potentially) byte array backed
   * data types like: UTF8String, ArrayData, MapData & InternalRow.
   */
  def addBufferedState(dataType: DataType, variableName: String, initCode: String): ExprCode = {
    val value = addMutableState(javaType(dataType), variableName)
    // The SQL type of a UDT can be another UDT, so every level is unwrapped to choose the copy.
    @tailrec
    def unwrapUDT(dt: DataType): DataType = dt match {
      case udt: UserDefinedType[_] => unwrapUDT(udt.sqlType)
      case other => other
    }
    val resolved = TypeOps.rowRepresentationOrSelf(unwrapUDT(dataType))
    val code = resolved match {
      case _: StringType => code"$value = $initCode.clone();"
      case StructLike(_) | _: ArrayType | _: MapType => code"$value = $initCode.copy();"
      case _ => code"$value = $initCode;"
    }
    ExprCode(code, FalseLiteral, JavaCode.global(value, dataType))
  }

  def declareMutableStates(): String = {
    def rawJavaType(javaType: String): String = {
      val builder = new StringBuilder
      var depth = 0
      javaType.foreach {
        case '<' => depth += 1
        case '>' => depth -= 1
        case c if depth == 0 => builder.append(c)
        case _ =>
      }
      builder.toString
    }

    // It's possible that we add same mutable state twice, e.g. the `mergeExpressions` in
    // `TypedAggregateExpression`, we should call `distinct` here to remove the duplicated ones.
    val inlinedStates = inlinedMutableStates.distinct.map { case (javaType, variableName) =>
      s"private $javaType $variableName;"
    }

    val arrayStates = arrayCompactedMutableStates.flatMap { case (javaType, mutableStateArrays) =>
      val numArrays = mutableStateArrays.arrayNames.size
      mutableStateArrays.arrayNames.zipWithIndex.map { case (arrayName, index) =>
        val length = if (index + 1 == numArrays) {
          mutableStateArrays.getCurrentIndex
        } else {
          MUTABLESTATEARRAY_SIZE_LIMIT
        }
        if (javaType.contains("[]")) {
          // initializer had an one-dimensional array variable
          val baseType = javaType.substring(0, javaType.length - 2)
          s"private $javaType[] $arrayName = new ${rawJavaType(baseType)}[$length][];"
        } else {
          // initializer had a scalar variable
          s"private $javaType[] $arrayName = new ${rawJavaType(javaType)}[$length];"
        }
      }
    }

    (inlinedStates ++ arrayStates).mkString("\n")
  }

  def initMutableStates(): String = {
    // It's possible that we add same mutable state twice, e.g. the `mergeExpressions` in
    // `TypedAggregateExpression`, we should call `distinct` here to remove the duplicated ones.
    val initCodes = mutableStateInitCode.distinct.map(_ + "\n")

    // The generated initialization code may exceed 64kb function size limit in JVM if there are too
    // many mutable states, so split it into multiple functions.
    splitExpressions(expressions = initCodes.toSeq, funcName = "init", arguments = Nil)
  }

  /**
   * Code statements to initialize states that depend on the partition index.
   * An integer `partitionIndex` will be made available within the scope.
   */
  val partitionInitializationStatements: mutable.ArrayBuffer[String] = mutable.ArrayBuffer.empty

  def addPartitionInitializationStatement(statement: String): Unit = {
    partitionInitializationStatements += statement
  }

  def initPartition(): String = {
    partitionInitializationStatements.mkString("\n")
  }

  /**
   * Holds expressions that are equivalent. Used to perform subexpression elimination
   * during codegen.
   *
   * For expressions that appear more than once, generate additional code to prevent
   * recomputing the value.
   *
   * For example, consider two expression generated from this SQL statement:
   *  SELECT (col1 + col2), (col1 + col2) / col3.
   *
   *  equivalentExpressions will match the tree containing `col1 + col2` and it will only
   *  be evaluated once.
   */
  private val equivalentExpressions: EquivalentExpressions = new EquivalentExpressions

  // Foreach expression that is participating in subexpression elimination, the state to use.
  // Visible for testing.
  private[expressions] var subExprEliminationExprs =
    Map.empty[ExpressionEquals, SubExprEliminationState]

  // The collection of sub-expression result resetting methods that need to be called on each row.
  private val subexprFunctions = mutable.ArrayBuffer.empty[String]

  val outerClassName = "OuterClass"

  /**
   * Holds the class and instance names to be generated, where `OuterClass` is a placeholder
   * standing for whichever class is generated as the outermost class and which will contain any
   * inner sub-classes. All other classes and instance names in this list will represent private,
   * inner sub-classes.
   */
  private val classes: mutable.ListBuffer[(String, String)] =
    mutable.ListBuffer[(String, String)](outerClassName -> null)

  // A map holding the current size in bytes of each class to be generated.
  private val classSize: mutable.Map[String, Int] =
    mutable.Map[String, Int](outerClassName -> 0)

  // Nested maps holding function names and their code belonging to each class.
  private val classFunctions: mutable.Map[String, mutable.Map[String, String]] =
    mutable.Map(outerClassName -> mutable.Map.empty[String, String])

  // Verbatim extra code to be added to the OuterClass.
  private val extraClasses: mutable.ListBuffer[String] = mutable.ListBuffer[String]()

  // Returns the size of the most recently added class.
  private def currClassSize(): Int = classSize(classes.head._1)

  // Returns the class name and instance name for the most recently added class.
  private def currClass(): (String, String) = classes.head

  // Adds a new class. Requires the class' name, and its instance name.
  private def addClass(className: String, classInstance: String): Unit = {
    classes.prepend(className -> classInstance)
    classSize += className -> 0
    classFunctions += className -> mutable.Map.empty[String, String]
  }

  /**
   * Adds a function to the generated class. If the code for the `OuterClass` grows too large, the
   * function will be inlined into a new private, inner class, and a class-qualified name for the
   * function will be returned. Otherwise, the function will be inlined to the `OuterClass` the
   * simple `funcName` will be returned.
   *
   * @param funcName the class-unqualified name of the function
   * @param funcCode the body of the function
   * @param inlineToOuterClass whether the given code must be inlined to the `OuterClass`. This
   *                           can be necessary when a function is declared outside of the context
   *                           it is eventually referenced and a returned qualified function name
   *                           cannot otherwise be accessed.
   * @return the name of the function, qualified by class if it will be inlined to a private,
   *         inner class
   */
  def addNewFunction(
      funcName: String,
      funcCode: String,
      inlineToOuterClass: Boolean = false): String = {
    val newFunction = addNewFunctionInternal(funcName, funcCode, inlineToOuterClass)
    newFunction match {
      case NewFunctionSpec(functionName, None, None) => functionName
      case NewFunctionSpec(functionName, Some(_), Some(innerClassInstance)) =>
        innerClassInstance + "." + functionName
      case _ =>
        throw QueryExecutionErrors.addNewFunctionMismatchedWithFunctionError(funcName)
    }
  }

  private[this] def addNewFunctionInternal(
      funcName: String,
      funcCode: String,
      inlineToOuterClass: Boolean): NewFunctionSpec = {
    val (className, classInstance) = if (inlineToOuterClass) {
      outerClassName -> ""
    } else if (currClassSize() > GENERATED_CLASS_SIZE_THRESHOLD) {
      val className = freshName("NestedClass")
      val classInstance = freshName("nestedClassInstance")

      addClass(className, classInstance)

      className -> classInstance
    } else {
      currClass()
    }

    addNewFunctionToClass(funcName, funcCode, className)

    if (className == outerClassName) {
      NewFunctionSpec(funcName, None, None)
    } else {
      NewFunctionSpec(funcName, Some(className), Some(classInstance))
    }
  }

  private[this] def addNewFunctionToClass(
      funcName: String,
      funcCode: String,
      className: String) = {
    if (!classFunctions(className).contains(funcName)) {
      addedFunctions += className -> funcName
    }
    classSize(className) += sizeInClass(funcCode)
    classFunctions(className) += funcName -> funcCode
  }

  /**
   * What a function's code counts towards its class's size: its length without the marks of a
   * recorded split, so that functions spill into nested classes where they do with the conf off,
   * and the code with the marks stripped is that code.
   */
  private def sizeInClass(funcCode: String): Int =
    if (wholeStageSplitsRecorded.nonEmpty && CodeGenerator.holdsWholeStageSplitMarker(funcCode)) {
      CodeGenerator.stripWholeStageSplitMarkers(funcCode).length
    } else {
      funcCode.length
    }

  /**
   * Every function added, as its class and name, in the order added, for `removeFunctionsSince`.
   * Only a name its class did not have yet: a name added again replaces the function's code, which
   * a removal must not undo.
   */
  private val addedFunctions = mutable.ArrayBuffer.empty[(String, String)]

  /** Marks the functions and classes added so far, for `removeFunctionsSince`. */
  private def functionsMark(): (Int, Int) = (addedFunctions.length, classes.length)

  /**
   * Removes every function added since `mark` was taken, and every class added since then, which
   * held only such functions: the code that called them has been discarded.
   */
  private def removeFunctionsSince(mark: (Int, Int)): Unit = {
    val (functionsBefore, classesBefore) = mark
    addedFunctions.drop(functionsBefore).foreach { case (className, name) =>
      classFunctions(className).remove(name)
        .foreach(code => classSize(className) -= sizeInClass(code))
      splitCallArguments.remove(name)
    }
    addedFunctions.dropRightInPlace(addedFunctions.length - functionsBefore)
    // `addClass` prepends, so the classes added since the mark come first.
    val classesAdded = classes.length - classesBefore
    classes.take(classesAdded).foreach { case (className, _) =>
      classSize.remove(className)
      classFunctions.remove(className)
    }
    classes.remove(0, classesAdded)
  }

  /**
   * Declares all function code. If the added functions are too many, split them into nested
   * sub-classes to avoid hitting Java compiler constant pool limitation.
   */
  def declareAddedFunctions(): String = {
    val inlinedFunctions = classFunctions(outerClassName).values

    // Nested, private sub-classes have no mutable state (though they do reference the outer class'
    // mutable state), so we declare and initialize them inline to the OuterClass.
    val initNestedClasses = classes.filter(_._1 != outerClassName).map {
      case (className, classInstance) =>
        s"private $className $classInstance = new $className();"
    }

    val declareNestedClasses = classFunctions.filter { case (k, _) => k != outerClassName }.map {
      case (className, functions) =>
        s"""
           |private class $className {
           |  ${functions.values.mkString("\n")}
           |}
           """.stripMargin
    }

    (inlinedFunctions ++ initNestedClasses ++ declareNestedClasses).mkString("\n")
  }

  /**
   * Emits extra inner classes added with addExtraCode
   */
  def emitExtraCode(): String = {
    extraClasses.mkString("\n")
  }

  /**
   * Add extra source code to the outermost generated class.
   * @param code verbatim source code of the inner class to be added.
   */
  def addInnerClass(code: String): Unit = {
    extraClasses.append(code)
  }

  /**
   * The map from a variable name to it's next ID.
   */
  private val freshNameIds = new mutable.HashMap[String, Int]
  freshNameIds += INPUT_ROW -> 1

  /**
   * A prefix used to generate fresh name.
   */
  var freshNamePrefix = ""

  /**
   * The map from a place holder to a corresponding comment
   */
  private val placeHolderToComments = new mutable.HashMap[String, String]

  /**
   * Returns a term name that is unique within this instance of a `CodegenContext`.
   */
  def freshName(name: String): String = synchronized {
    val fullName = if (freshNamePrefix == "") {
      name
    } else {
      s"${freshNamePrefix}_$name"
    }
    val id = freshNameIds.getOrElse(fullName, 0)
    freshNameIds(fullName) = id + 1
    s"${fullName}_$id"
  }

  /**
   * Creates an `ExprValue` representing a local java variable of required data type.
   */
  def freshVariable(name: String, dt: DataType): VariableValue =
    JavaCode.variable(freshName(name), dt)

  /**
   * Creates an `ExprValue` representing a local java variable of required Java class.
   */
  def freshVariable(name: String, javaClass: Class[_]): VariableValue =
    JavaCode.variable(freshName(name), javaClass)

  /**
   * Generates code for equal expression in Java.
   */
  def genEqual(dataType: DataType, c1: String, c2: String): String =
    TypeOps(dataType).flatMap(_.rowRepresentationType).map(genEqual(_, c1, c2))
      .getOrElse(genEqualDefault(dataType, c1, c2))

  private def genEqualDefault(
      dataType: DataType, c1: String, c2: String): String = dataType match {
    case BinaryType => s"java.util.Arrays.equals($c1, $c2)"
    case FloatType =>
      s"((java.lang.Float.isNaN($c1) && java.lang.Float.isNaN($c2)) || $c1 == $c2)"
    case DoubleType =>
      s"((java.lang.Double.isNaN($c1) && java.lang.Double.isNaN($c2)) || $c1 == $c2)"
    case st: StringType if st.supportsBinaryOrdering => s"$c1.binaryEquals($c2)"
    case st: StringType => s"$c1.semanticEquals($c2, ${st.collationId})"
    case dt: DataType if isPrimitiveType(dt) => s"$c1 == $c2"
    case dt: DataType if dt.isInstanceOf[AtomicType] => s"$c1.equals($c2)"
    case array: ArrayType => genComp(array, c1, c2) + " == 0"
    case struct: StructType => genComp(struct, c1, c2) + " == 0"
    // OBJECT values are struct-shaped rows, so reuse the struct comparison.
    case o: SqlObjectType => genComp(StructType(o.fields), c1, c2) + " == 0"
    case udt: UserDefinedType[_] => genEqual(udt.sqlType, c1, c2)
    case CalendarIntervalType => s"$c1.equals($c2)"
    case NullType => "false"
    case _ =>
      throw QueryExecutionErrors.cannotGenerateCodeForIncomparableTypeError(
        "equality", dataType)
  }

  /**
   * Generates code for comparing two expressions.
   *
   * @param dataType data type of the expressions
   * @param c1 name of the variable of expression 1's output
   * @param c2 name of the variable of expression 2's output
   */
  def genComp(dataType: DataType, c1: String, c2: String): String =
    TypeOps(dataType).flatMap(_.rowRepresentationType).map(genComp(_, c1, c2))
      .getOrElse(genCompDefault(dataType, c1, c2))

  private def genCompDefault(
      dataType: DataType, c1: String, c2: String): String = dataType match {
    // java boolean doesn't support > or < operator
    case BooleanType => s"($c1 == $c2 ? 0 : ($c1 ? 1 : -1))"
    case DoubleType =>
      val clsName = SQLOrderingUtil.getClass.getName.stripSuffix("$")
      s"$clsName.compareDoubles($c1, $c2)"
    case FloatType =>
      val clsName = SQLOrderingUtil.getClass.getName.stripSuffix("$")
      s"$clsName.compareFloats($c1, $c2)"
    case st: StringType if st.supportsBinaryOrdering => s"$c1.binaryCompare($c2)"
    case st: StringType => s"$c1.semanticCompare($c2, ${st.collationId})"
    case dt: DataType if isPrimitiveType(dt) => s"($c1 > $c2 ? 1 : $c1 < $c2 ? -1 : 0)"
    case BinaryType => s"org.apache.spark.unsafe.types.ByteArray.compareBinary($c1, $c2)"
    case CalendarIntervalType => s"$c1.compareTo($c2)"
    // TimestampNanosVal exposes only `compareTo`; the AtomicType fallback below emits
    // `$c1.compare($c2)`, which would not resolve as a Java method call.
    case _: AnyTimestampNanoType => s"$c1.compareTo($c2)"
    case NullType => "0"
    case array: ArrayType =>
      val elementType = array.elementType
      val compareFunc = freshName("compareArray")
      val minLength = freshName("minLength")
      val funcCode: String =
        s"""
          public int $compareFunc(ArrayData a, ArrayData b) {
            // when comparing unsafe arrays, try equals first as it compares the binary directly
            // which is very fast.
            if (a instanceof UnsafeArrayData && b instanceof UnsafeArrayData && a.equals(b)) {
              return 0;
            }
            int lengthA = a.numElements();
            int lengthB = b.numElements();
            int $minLength = (lengthA > lengthB) ? lengthB : lengthA;
            for (int i = 0; i < $minLength; i++) {
              ${genCompElementsAt("a", "b", "i", elementType)}
            }

            if (lengthA < lengthB) {
              return -1;
            } else if (lengthA > lengthB) {
              return 1;
            }
            return 0;
          }
        """
      s"${addNewFunction(compareFunc, funcCode)}($c1, $c2)"
    case schema: StructType =>
      val comparisons = GenerateOrdering.genComparisons(this, schema)
      val compareFunc = freshName("compareStruct")
      val funcCode: String =
        s"""
          public int $compareFunc(InternalRow a, InternalRow b) {
            // when comparing unsafe rows, try equals first as it compares the binary directly
            // which is very fast.
            if (a instanceof UnsafeRow && b instanceof UnsafeRow && a.equals(b)) {
              return 0;
            }
            $comparisons
            return 0;
          }
        """
      s"${addNewFunction(compareFunc, funcCode)}($c1, $c2)"
    // OBJECT values are struct-shaped rows, so reuse the struct comparison.
    case o: SqlObjectType => genComp(StructType(o.fields), c1, c2)
    case map: MapType =>
      val compareFunc = freshName("compareMapData")
      val funcCode = genCompMapData(map.keyType, map.valueType, compareFunc)
      s"${addNewFunction(compareFunc, funcCode)}($c1, $c2)"
    case other if other.isInstanceOf[AtomicType] => s"$c1.compare($c2)"
    case udt: UserDefinedType[_] => genComp(udt.sqlType, c1, c2)
    case _ =>
      throw QueryExecutionErrors.cannotGenerateCodeForIncomparableTypeError("compare", dataType)
  }

  private def genCompMapData(
      keyType: DataType,
      valueType: DataType,
      compareFunc: String): String = {
    s"""
       |public int $compareFunc(MapData a, MapData b) {
       |  int lengthA = a.numElements();
       |  int lengthB = b.numElements();
       |  ArrayData keyArrayA = a.keyArray();
       |  ArrayData valueArrayA = a.valueArray();
       |  ArrayData keyArrayB = b.keyArray();
       |  ArrayData valueArrayB = b.valueArray();
       |  int minLength = (lengthA > lengthB) ? lengthB : lengthA;
       |  for (int i = 0; i < minLength; i++) {
       |    ${genCompElementsAt("keyArrayA", "keyArrayB", "i", keyType)}
       |    ${genCompElementsAt("valueArrayA", "valueArrayB", "i", valueType)}
       |  }
       |
       |  if (lengthA < lengthB) {
       |    return -1;
       |  } else if (lengthA > lengthB) {
       |    return 1;
       |  }
       |  return 0;
       |}
     """.stripMargin
  }

  private def genCompElementsAt(arrayA: String, arrayB: String, i: String,
    elementType : DataType): String = {
    val elementA = freshName("elementA")
    val isNullA = freshName("isNullA")
    val elementB = freshName("elementB")
    val isNullB = freshName("isNullB")
    val jt = javaType(elementType)
    s"""
       |boolean $isNullA = $arrayA.isNullAt($i);
       |boolean $isNullB = $arrayB.isNullAt($i);
       |if ($isNullA && $isNullB) {
       |  // Nothing
       |} else if ($isNullA) {
       |  return -1;
       |} else if ($isNullB) {
       |  return 1;
       |} else {
       |  $jt $elementA = ${getValue(arrayA, elementType, i)};
       |  $jt $elementB = ${getValue(arrayB, elementType, i)};
       |  int comp = ${genComp(elementType, elementA, elementB)};
       |  if (comp != 0) {
       |    return comp;
       |  }
       |}
     """.stripMargin
  }

  /**
   * Generates code for greater of two expressions.
   *
   * @param dataType data type of the expressions
   * @param c1 name of the variable of expression 1's output
   * @param c2 name of the variable of expression 2's output
   */
  def genGreater(dataType: DataType, c1: String, c2: String): String = javaType(dataType) match {
    case JAVA_BYTE | JAVA_SHORT | JAVA_INT | JAVA_LONG => s"$c1 > $c2"
    case _ => s"(${genComp(dataType, c1, c2)}) > 0"
  }

  /**
   * Generates code for updating `partialResult` if `item` is smaller than it.
   *
   * @param dataType data type of the expressions
   * @param partialResult `ExprCode` representing the partial result which has to be updated
   * @param item `ExprCode` representing the new expression to evaluate for the result
   */
  def reassignIfSmaller(dataType: DataType, partialResult: ExprCode, item: ExprCode): String = {
    s"""
       |if (!${item.isNull} && (${partialResult.isNull} ||
       |  ${genGreater(dataType, partialResult.value, item.value)})) {
       |  ${partialResult.isNull} = false;
       |  ${partialResult.value} = ${item.value};
       |}
      """.stripMargin
  }

  /**
   * Generates code for updating `partialResult` if `item` is greater than it.
   *
   * @param dataType data type of the expressions
   * @param partialResult `ExprCode` representing the partial result which has to be updated
   * @param item `ExprCode` representing the new expression to evaluate for the result
   */
  def reassignIfGreater(dataType: DataType, partialResult: ExprCode, item: ExprCode): String = {
    s"""
       |if (!${item.isNull} && (${partialResult.isNull} ||
       |  ${genGreater(dataType, item.value, partialResult.value)})) {
       |  ${partialResult.isNull} = false;
       |  ${partialResult.value} = ${item.value};
       |}
      """.stripMargin
  }

  /**
   * Generates code to do null safe execution, i.e. only execute the code when the input is not
   * null by adding null check if necessary.
   *
   * @param nullable used to decide whether we should add null check or not.
   * @param isNull the code to check if the input is null.
   * @param execute the code that should only be executed when the input is not null.
   */
  def nullSafeExec(nullable: Boolean, isNull: String)(execute: String): String = {
    if (nullable) {
      s"""
        if (!$isNull) {
          $execute
        }
      """
    } else {
      "\n" + execute
    }
  }

  /**
   * Generates code to do null safe execution when accessing properties of complex
   * ArrayData elements.
   *
   * @param nullElements used to decide whether the ArrayData might contain null or not.
   * @param isNull a variable indicating whether the result will be evaluated to null or not.
   * @param arrayData a variable name representing the ArrayData.
   * @param execute the code that should be executed only if the ArrayData doesn't contain
   *                any null.
   */
  def nullArrayElementsSaveExec(
      nullElements: Boolean,
      isNull: String,
      arrayData: String)(
      execute: String): String = {
    val i = freshName("idx")
    if (nullElements) {
      s"""
         |for (int $i = 0; !$isNull && $i < $arrayData.numElements(); $i++) {
         |  $isNull |= $arrayData.isNullAt($i);
         |}
         |if (!$isNull) {
         |  $execute
         |}
       """.stripMargin
    } else {
      execute
    }
  }

  /**
   * What the code generated for `roots` reads from the scope it was generated in, for moving that
   * code into a method: the local variables to pass and the inputs to evaluate first, or None
   * where `policy` refuses the method. The code reads its inputs from `currentVars` and, where
   * the operator sets one, from `INPUT_ROW`; from the states in `subExprs`; and, inside a `With`,
   * from the definitions its references compute. A field or a literal is read as it stands.
   *
   * Every place that moves generated code into a method walks the code's expressions with this,
   * so that a node binding a variable needs one change here; where those places need different
   * answers, `policy` says which (see [[InputPolicy]]).
   */
  private[sql] def collectInputs(
      roots: Seq[Expression],
      policy: InputPolicy,
      subExprs: Map[ExpressionEquals, SubExprEliminationState]): Option[CollectedInputs] = {
    val args = mutable.LinkedHashMap.empty[String, VariableValue]
    val inputsToEvaluate = mutable.ArrayBuffer.empty[ExprCode]
    // Whether the code can read `v` from the method: false for a value no parameter can carry
    // where the policy asks for names. A `SimpleExprValue` is an expression rather than a name
    // -- `posexplode_outer` gives its position the nullness `index == -1`, and a `Byte` or `Short`
    // literal's value is `(byte)1`. A field or a literal needs no parameter and is read as it
    // stands; so is a `VariableValue` naming a field `addMutableState` registered, where the
    // policy says so, passing one being refused by the whole stage split's own check (`splitCall`)
    // in tests. A slot of a compacted array is not a name at all, so it has to be handed out as a
    // `GlobalValue`, and `INPUT_ROW` cannot be one. Testing checks for one handed out as a
    // variable: here, where the policy asks for names, for what the walk reaches before its first
    // refusal; elsewhere, in the method taking it (`assertMethodParameters`). The row a whole stage
    // split appends is not checked (SPARK-60510).
    def take(v: ExprValue): Boolean = v match {
      case local: VariableValue =>
        val name = local.variableName
        val isName = isJavaName(name)
        if (checkParameterNames && policy.onlyNames) {
          assert(isName, s"$name cannot name a parameter of a method this code moves into; " +
            nameFix(name))
        }
        val isField = policy.fieldsNeedNoArgument && mutableStateNames.contains(name)
        val taken = isName || !policy.onlyNames
        if (taken && !isField) {
          args.getOrElseUpdate(name, local)
        }
        taken
      case _: GlobalValue | _: LiteralValue => true
      case _ => !policy.onlyNames
    }
    var possible = !policy.rowWherever || INPUT_ROW == null ||
      take(JavaCode.variable(INPUT_ROW, classOf[InternalRow]))
    var readsRow = false
    val visited = mutable.HashSet.empty[Long]
    // The definitions of a `With` in the trees walked here, which reach `currentCommonExprs` only
    // once that `With` is generated. Ids come from one counter, so one map serves every scope.
    val nestedDefs = mutable.HashMap.empty[Long, Expression]
    val toVisit = mutable.Stack[Expression](roots: _*)
    while (possible && toVisit.nonEmpty) {
      val next = toVisit.pop()
      // A state is looked up before anything else; no input is a common subexpression, since
      // `EquivalentExpressions` skips leaves.
      subExprs.get(ExpressionEquals(next)) match {
        case Some(state) =>
          generatedChild(next).filter(_ => policy.onlyStatesRead) match {
            case Some(child) =>
              // The code generated for it is its child's, which reads what is below it, not the
              // state.
              toVisit.push(child)
            case None =>
              possible = !policy.refuseSubExprStates &&
                (!policy.onlyStatesRead || readsSubExprState(next)) &&
                take(state.eval.value) && take(state.eval.isNull)
          }
        case None => next match {
          case ref: BoundReference if currentVars != null && currentVars(ref.ordinal) != null =>
            val input = currentVars(ref.ordinal)
            if (input.code != EmptyBlock) {
              if (policy.hoistDeferredInputs &&
                  (!policy.hoistOnlyColumnReads || input.code.onlyReadsColumns)) {
                inputsToEvaluate += input.copy()
                input.code = EmptyBlock
              } else {
                possible = false
              }
            }
            possible &&= take(input.value) && take(input.isNull)
          case _: BoundReference =>
            readsRow = true
          case w: With if policy.followCommonExprs =>
            // Only `child` is generated: a definition is generated where a reference reaches it,
            // so one no reference reaches is not in the code, and what it reads decides nothing.
            w.defs.foreach(d => nestedDefs.put(d.id.id, d.child))
            toVisit.push(w.child)
          case ref: CommonExpressionRef if policy.followCommonExprs =>
            // The definition this reference fills, where the reference is, so what that
            // definition reads is read here as well. One belonging to a `With` in the trees walked
            // here is in `nestedDefs`; a sibling of the definition walked, or one of an enclosing
            // scope, is registered in `currentCommonExprs`. Whether the reference calls a method
            // that takes `INPUT_ROW` is told from the code (`wholeStageSplitArguments`).
            if (visited.add(ref.id.id)) {
              nestedDefs.get(ref.id.id)
                .orElse(currentCommonExprs.get(ref.id.id).map(_.definition))
                .foreach(toVisit.push)
            }
          case e => toVisit.pushAll(e.children)
        }
      }
    }
    val arguments = args.values.toSeq
    Option.when(possible && (!policy.checkParamLength ||
        isValidParamLength(calculateParamLengthFromExprValues(arguments)))) {
      CollectedInputs(arguments, readsRow, inputsToEvaluate.toSeq)
    }
  }

  /**
   * Whether `name` can name a parameter: a slot of a compacted array, `array[i]`, cannot, nor can
   * a keyword or a literal such as `false`.
   */
  private def isJavaName(name: String): Boolean =
    SourceVersion.isIdentifier(name) && !SourceVersion.isKeyword(name)

  /** How the producer of `name`, a value that cannot name a parameter, can hand it out instead. */
  private def nameFix(name: String): String = if (name == INPUT_ROW) {
    "set INPUT_ROW to a local or a field added with forceInline = true"
  } else if (SourceVersion.isKeyword(name)) {
    "hand out a literal as a LiteralValue, or give the variable another name"
  } else {
    "hand out a field with JavaCode.global or isNullGlobal"
  }

  /**
   * Whether the code generated for `e` reads its subexpression elimination state, which
   * `Expression.genCode` does; a node that overrides `genCode` may generate its child instead, as
   * `Alias`, `Collate` and a `Cast` that changes nothing do, and then reads what is below it. A
   * `Cast` says which it does; any other override is refused, being told from the class
   * (`CodeGenerator.leavesGenCodeToExpression`) rather than asked, since a method on `Expression`
   * saying the same would default to reading the state, and so accept an expression from outside
   * Spark whose override generates its child.
   */
  private def readsSubExprState(e: Expression): Boolean = e match {
    case c: Cast => !c.generatesChildCode
    case _ => CodeGenerator.leavesGenCodeToExpression.get(e.getClass)
  }

  /**
   * The child a node generates in place of its own code, as `Alias`, `Collate` and a `Cast` that
   * changes nothing do, whose code then reads what the child's does.
   */
  private def generatedChild(e: Expression): Option[Expression] = e match {
    case a: Alias => Some(a.child)
    case c: Collate => Some(c.child)
    case c: Cast if c.generatesChildCode => Some(c.child)
    case _ => None
  }

  /**
   * Splits the generated code of expressions into multiple functions, because function has
   * 64kb code size limit in JVM. If the class to which the function would be inlined would grow
   * beyond 1000kb, we declare a private, inner sub-class, and the function is inlined to it
   * instead, because classes have a constant pool limit of 65,536 named values.
   *
   * Note that different from `splitExpressions`, we will extract the current inputs of this
   * context and pass them to the generated functions. The input is `INPUT_ROW` for normal codegen
   * path, and `currentVars` for whole stage codegen path. This method does not split under whole
   * stage codegen, where which inputs a piece of code reads cannot be told from the code;
   * `splitExpressionsWithSources`, which is given the expressions too, does.
   *
   * @param expressions the codes to evaluate expressions.
   * @param funcName the split function name base.
   * @param extraArguments the list of (type, name) of the arguments of the split function,
   *                       except for the current inputs like `ctx.INPUT_ROW`.
   * @param returnType the return type of the split function.
   * @param makeSplitFunction makes split function body, e.g. add preparation or cleanup.
   * @param foldFunctions folds the split function calls.
   */
  def splitExpressionsWithCurrentInputs(
      expressions: Seq[String],
      funcName: String = "apply",
      extraArguments: Seq[(String, String)] = Nil,
      returnType: String = "void",
      makeSplitFunction: String => String = identity,
      foldFunctions: Seq[String] => String = _.mkString("", ";\n", ";")): String = {
    if (INPUT_ROW == null || currentVars != null) {
      expressions.mkString("\n")
    } else {
      splitExpressions(
        expressions,
        funcName,
        ("InternalRow", INPUT_ROW) +: extraArguments,
        returnType,
        makeSplitFunction,
        foldFunctions)
    }
  }

  /**
   * What whole stage codegen does with an expression it could split, which
   * `WholeStageCodegenExec.doCodeGen` sets for each generation of a stage. Read here rather than
   * the conf, so that every split of a generation follows the decision `doCodeGen` made from the
   * stage's own conf.
   */
  private[sql] var wholeStageSplit: WholeStageSplit = WholeStageSplit.Off

  /**
   * Under `WholeStageSplit.Record`, the expressions [[splitExpressionsWithSources]] might have
   * split, by the index their code is marked with.
   */
  private[sql] val wholeStageSplitsRecorded = mutable.ArrayBuffer.empty[WholeStageSplitKey]

  /**
   * Under `WholeStageSplit.Record`, a digest of the stage's source with the marks of the recorded
   * expressions, which `WholeStageCodegenExec.generate` sets before it strips them: the marks say
   * which expression each index in [[wholeStageSplitsRecorded]] is, so a decision made for these
   * indices holds for this digest and no other.
   */
  private[sql] var wholeStageSplitDigest: String = ""

  /**
   * How many expressions with each sources [[splitExpressionsWithSources]] has met in this
   * generation, for [[WholeStageSplitKey.occurrence]].
   */
  private val wholeStageSplitOccurrences = mutable.HashMap.empty[Seq[Seq[Expression]], Int]

  /**
   * Under `WholeStageSplit.Split`, how many blocks [[splitExpressionsWithSources]] has turned into
   * methods in this generation: none, and the code is the code in one piece, whatever the split
   * was asked for, but for the helper functions of a discarded subexpression elimination pass,
   * which only a split generation removes.
   */
  private[sql] var wholeStageBlocksSplit: Int = 0

  /**
   * The key of the next expression a whole stage split meets, from the sources of its pieces: the
   * expressions each piece of its code was generated from.
   */
  private def nextWholeStageSplitKey(pieceSources: Seq[Seq[Expression]]): WholeStageSplitKey = {
    val sources = pieceSources.map(_.map(CodeGenerator.withoutLambdaValues))
    val occurrence = wholeStageSplitOccurrences.getOrElse(sources, 0)
    wholeStageSplitOccurrences(sources) = occurrence + 1
    WholeStageSplitKey(sources, occurrence)
  }

  /**
   * The functions that hold each mark of a recorded expression, by its index
   * (`CodeGenerator.wholeStageSplitMarker`): the functions declared, so that a function removed or
   * replaced since it held a mark holds none. The code a class runs once outside its functions -
   * its constructor and `init` - is in none.
   */
  private[sql] def wholeStageSplitMarkersByFunction: Map[Int, Set[String]] = {
    val found = mutable.HashMap.empty[Int, Set[String]]
    for {
      functions <- classFunctions.values
      (name, code) <- functions if CodeGenerator.holdsWholeStageSplitMarker(code)
      (index, _, _) <- CodeGenerator.wholeStageSplitMarkersIn(code)
    } found(index) = found.getOrElse(index, Set.empty) + name
    found.toMap
  }

  /**
   * `splitExpressionsWithCurrentInputs` for pieces of code whose expressions are known, which it
   * splits under whole stage codegen as well. There the inputs are local variables of the
   * operator's method, and which of them a piece of code reads is known only from the expressions
   * it was generated for, which each piece carries.
   *
   * The pieces are packed into blocks as `splitExpressions` packs them, and each block becomes a
   * method taking the locals its own pieces read (`collectInputs`, under
   * `InputPolicy.wholeStageSplit`). A block whose code reads a local no method could take - an
   * input the operator has not evaluated yet, whose code names locals of the operator producing
   * the row, or a value no parameter can name - stays where it was, between the calls; so a piece
   * must be valid both in the caller and inside a split function after `makeSplitFunction`, as
   * `CaseWhen`'s branches are. The calls of each run of consecutive split blocks are grouped until
   * at most `SPLIT_CALLS_PER_GROUP` are left in the caller: under whole stage codegen every
   * expression of an operator is generated into one method, so the budget per call of
   * `splitExpressions` would add up there (see `groupSplitCalls`).
   *
   * Outside whole stage codegen this is `splitExpressionsWithCurrentInputs`; inside it, the code
   * is split as `wholeStageSplit` says: in one piece where it is off, in one piece and marked where
   * it records, and split where it splits this expression.
   *
   * @param pieces the codes to evaluate expressions, each with the expressions it was generated
   *               from.
   * @param funcName the split function name base.
   * @param returnType the return type of the split function.
   * @param makeSplitFunction makes split function body, e.g. add preparation or cleanup.
   * @param foldFunctions folds the split function calls.
   */
  private[sql] def splitExpressionsWithSources(
      pieces: Seq[(String, Seq[Expression])],
      funcName: String,
      returnType: String = "void",
      makeSplitFunction: String => String = identity,
      foldFunctions: Seq[String] => String = _.mkString("", ";\n", ";")): String = {
    val codes = pieces.map(_._1)
    if (currentVars == null) {
      splitExpressionsWithCurrentInputs(codes, funcName, returnType = returnType,
        makeSplitFunction = makeSplitFunction, foldFunctions = foldFunctions)
    } else if (wholeStageSplit == WholeStageSplit.Off) {
      codes.mkString("\n")
    } else {
      val key = nextWholeStageSplitKey(pieces.map(_._2))
      wholeStageSplit match {
        case WholeStageSplit.Record if wholeStageSplitPossible(pieces) =>
          val marker = CodeGenerator.wholeStageSplitMarker(wholeStageSplitsRecorded.length)
          wholeStageSplitsRecorded += key
          marker + codes.mkString("\n")
        case WholeStageSplit.Split(only) if only.forall(_.contains(key)) =>
          splitWholeStage(pieces, funcName, returnType, makeSplitFunction, foldFunctions)
        case _ =>
          codes.mkString("\n")
      }
    }
  }

  /** The whole stage split of `splitExpressionsWithSources`. */
  private def splitWholeStage(
      pieces: Seq[(String, Seq[Expression])],
      funcName: String,
      returnType: String,
      makeSplitFunction: String => String,
      foldFunctions: Seq[String] => String): String = {
    val blocks = wholeStageBlocks(pieces)
    if (blocks.forall(_._2.isEmpty)) {
      pieces.map(_._1).mkString("\n")
    } else {
      val func = freshName(funcName)
      // A block left in place splits the calls into runs, each grouped on its own; their groups
      // are named after the run, so that two runs' groups do not share a name.
      val inRuns = blocks.exists(_._2.isEmpty)
      val code = new StringBuilder
      val run = mutable.ArrayBuffer.empty[SplitCall]
      var runs = 0
      def endRun(): Unit = if (run.nonEmpty) {
        val groupName = if (inRuns) s"${func}_run$runs" else func
        val calls = groupSplitCalls(run.toSeq, groupName, returnType, makeSplitFunction,
          foldFunctions, callsLeft = SPLIT_CALLS_PER_GROUP, audited = true)
        code.append(foldFunctions(calls.map(_.call))).append("\n")
        run.clear()
        runs += 1
      }
      blocks.zipWithIndex.foreach {
        case ((body, Some(args)), i) =>
          run += splitCall(s"${func}_$i", args, returnType, makeSplitFunction(body),
            audited = true)
          wholeStageBlocksSplit += 1
        case ((body, None), _) =>
          endRun()
          code.append(body).append("\n")
      }
      endRun()
      code.toString
    }
  }

  /**
   * The blocks `splitWholeStage` packs `pieces` into, each with the arguments of the method it
   * becomes, or None where it stays in place, as every block does where there is only one.
   */
  private def wholeStageBlocks(
      pieces: Seq[(String, Seq[Expression])]): Seq[(String, Option[Seq[(String, String)]])] = {
    val blocks = buildCodeBlocksOf(pieces.map(_._1))
    if (blocks.length <= 1) {
      blocks.map { case (body, _) => body -> None }
    } else {
      val sources = pieces.map(_._2).toIndexedSeq
      blocks.map { case (body, indices) =>
        body -> wholeStageSplitArguments(indices.flatMap(sources), body)
      }
    }
  }

  /**
   * Whether `splitWholeStage` might split some block of `pieces`, for recording. It errs only
   * towards yes, which costs the stage a trial compile and nothing else, so that recording does
   * not pack the blocks: packing measures every piece with its comments stripped, which costs more
   * than generating the stage. A second block starts only after the pieces before it pass
   * `methodSplitThreshold`, and stripping only shortens them; and a block that splits has the
   * inputs of each of its pieces collected.
   */
  private def wholeStageSplitPossible(pieces: Seq[(String, Seq[Expression])]): Boolean = {
    pieces.dropRight(1).iterator.map(_._1.length.toLong).sum >
      SQLConf.get.methodSplitThreshold &&
      pieces.exists { case (code, sources) => wholeStageSplitArguments(sources, code).isDefined }
  }

  /**
   * The code of an operator's outputs, such as a `ProjectExec`'s, which whole stage codegen can
   * split into a method per output. Each output is generated in the operator's method, where the
   * outputs of a wide projection add up past the 8000 bytes HotSpot compiles even when no one of
   * them is large. A split output's method stores its value in fields, as a subexpression's
   * function does, and its code becomes the call, which the operator consuming it still evaluates
   * where it would evaluate the output; a method per output, rather than a block of them, keeps
   * each output evaluated no earlier than without the split.
   *
   * Outside whole stage codegen, where `wholeStageSplit` is off or splits other expressions, and
   * where fewer than two outputs do more than pass on an input or a literal, the outputs are
   * generated as they are; where it records, they are marked, and where it splits them, each
   * output is split unless it only passes on an input or a literal, or no method can take what its
   * code reads. Its method takes the locals its code reads (`collectInputs`, under
   * `InputPolicy.wholeStageOutput`). The columns it reads that are not read yet are read ahead of
   * the call instead of inside the output's code; no other output reads them, since an operator
   * defers only the inputs one output reads (see `ProjectExec.usedInputs`). An output reading any
   * other input that is not evaluated yet, an expression of an operator below, stays in place: its
   * code may evaluate that input only for some rows, and the call would for every row.
   */
  private[sql] def generateOutputsWithWholeStageSplit(outputs: Seq[Expression]): Seq[ExprCode] = {
    if (currentVars == null || wholeStageSplit == WholeStageSplit.Off) {
      outputs.map(_.genCode(this))
    } else {
      val key = nextWholeStageSplitKey(outputs.map(Seq(_)))
      // One output moved into a method takes the code past the limit along with it; a large
      // expression is split within itself instead.
      val splittable = outputs.count(!passesOn(_)) > 1
      wholeStageSplit match {
        case WholeStageSplit.Record if splittable =>
          val evs = outputs.map(_.genCode(this))
          if (evs.iterator.map(_.code.length.toLong).sum > SQLConf.get.methodSplitThreshold) {
            val marker = CodeGenerator.wholeStageSplitMarker(wholeStageSplitsRecorded.length)
            wholeStageSplitsRecorded += key
            outputs.zip(evs).map { case (e, ev) =>
              if (passesOn(e) || ev.code == EmptyBlock) {
                ev
              } else {
                ev.copy(code = code"$marker${ev.code}")
              }
            }
          } else {
            evs
          }
        case WholeStageSplit.Split(only) if splittable && only.forall(_.contains(key)) =>
          outputs.map(splitOutput)
        case _ =>
          outputs.map(_.genCode(this))
      }
    }
  }

  /** Whether the code of output `e` only passes on an input or a literal, with nothing to split. */
  private def passesOn(e: Expression): Boolean = e match {
    case a: Alias => passesOn(a.child)
    case _: BoundReference | _: Literal => true
    case _ => false
  }

  /** The code of output `e`, split into a method of its own; see the caller. */
  private def splitOutput(e: Expression): ExprCode = {
    if (passesOn(e)) {
      e.genCode(this)
    } else {
      // A walk that refuses has taken the code of the inputs it met first; it is put back. The code
      // is the only part of an input that `collectInputs` changes.
      val deferred = currentVars.map(v => if (v == null) null else v.code)
      collectInputs(Seq(e), InputPolicy.wholeStageOutput, subExprEliminationExprs) match {
        case None =>
          currentVars.zip(deferred).foreach { case (v, c) => if (v != null) v.code = c }
          e.genCode(this)
        case Some(in) =>
          val inputs = in.inputsToEvaluate.map(_.code).mkString("\n")
          val ev = e.genCode(this)
          val arguments = Option.when(ev.code != EmptyBlock)(ev.code.toString)
            .flatMap(code => wholeStageSplitArguments(in, code))
          arguments match {
            case Some(args) =>
              val value = addMutableState(javaType(e.dataType), "outputValue")
              val (isNull, setIsNull) = ev.isNull match {
                case TrueLiteral | FalseLiteral => (ev.isNull, "")
                case _ =>
                  val v = addMutableState(JAVA_BOOLEAN, "outputIsNull")
                  (JavaCode.isNullGlobal(v), s"$v = ${ev.isNull};")
              }
              val name = freshName("output")
              assertSplitCallsWithin(ev.code.toString, args.map(_._2), name)
              val body =
                s"""
                   |${ev.code}
                   |$setIsNull
                   |$value = ${ev.value};
                 """.stripMargin
              val call = splitCall(name, args, "void", body, audited = true).call
              wholeStageBlocksSplit += 1
              ExprCode(code"$inputs\n$call;", isNull, JavaCode.global(value, e.dataType))
            case None if in.inputsToEvaluate.isEmpty =>
              // Such as an output that is a common subexpression, which is evaluated already.
              ev
            case None =>
              ev.copy(code = code"$inputs\n" + ev.code)
          }
      }
    }
  }

  /**
   * The arguments of a function split out of whole stage generated code so that the code generated
   * for `sources` compiles inside it; None where that code reads a local no function could take,
   * or the arguments would pass the JVM's limit.
   * `INPUT_ROW` comes last, and only where the code reads it (`CollectedInputs.readsRow`) or
   * `code` calls a function that takes it ([[functionsTakingRow]]): an operator may leave it
   * naming a local that is out of scope where other code is generated, as a join does after
   * generating the variables of its build side.
   */
  private def wholeStageSplitArguments(
      sources: Seq[Expression],
      code: String): Option[Seq[(String, String)]] = {
    collectInputs(sources, InputPolicy.wholeStageSplit, subExprEliminationExprs)
      .flatMap(wholeStageSplitArguments(_, code))
  }

  /** `wholeStageSplitArguments`, from inputs already collected for `code`. */
  private def wholeStageSplitArguments(
      in: CollectedInputs,
      code: String): Option[Seq[(String, String)]] = {
    val readsRow = in.readsRow || callsFunctionTakingRow(code)
    val locals = if (!readsRow || mutableStateNames.contains(INPUT_ROW)) {
      Some(in.arguments)
    } else {
      Option(INPUT_ROW).map(row => in.arguments :+ JavaCode.variable(row, classOf[InternalRow]))
    }
    locals.filter(values => isValidParamLength(calculateParamLengthFromExprValues(values)))
      .map(_.map(v => typeName(v.javaType) -> v.variableName))
  }

  /**
   * Splits the generated code of expressions into multiple functions, because function has
   * 64kb code size limit in JVM. If the class to which the function would be inlined would grow
   * beyond 1000kb, we declare a private, inner sub-class, and the function is inlined to it
   * instead, because classes have a constant pool limit of 65,536 named values.
   *
   * @param expressions the codes to evaluate expressions.
   * @param funcName the split function name base.
   * @param arguments the list of (type, name) of the arguments of the split function.
   * @param returnType the return type of the split function.
   * @param makeSplitFunction makes split function body, e.g. add preparation or cleanup.
   * @param foldFunctions folds the split function calls.
   */
  def splitExpressions(
      expressions: Seq[String],
      funcName: String,
      arguments: Seq[(String, String)],
      returnType: String = "void",
      makeSplitFunction: String => String = identity,
      foldFunctions: Seq[String] => String = _.mkString("", ";\n", ";")): String = {
    val blocks = buildCodeBlocks(expressions)

    if (blocks.length == 1) {
      // inline execution if only one block
      blocks.head
    } else {
      if (Utils.isTesting) {
        // Passing global variables to the split method is dangerous, as any mutating to it is
        // ignored and may lead to unexpected behavior.
        arguments.foreach { case (_, name) =>
          assert(!mutableStateNames.contains(name),
            s"split function argument $name cannot be a global variable.")
        }
      }

      val func = freshName(funcName)
      val argString = arguments.map { case (t, name) => s"$t $name" }.mkString(", ")
      val functions = blocks.zipWithIndex.map { case (body, i) =>
        val name = s"${func}_$i"
        val code = s"""
           |private $returnType $name($argString) {
           |  ${makeSplitFunction(body)}
           |}
         """.stripMargin
        addNewFunctionInternal(name, code, inlineToOuterClass = false)
      }

      val (outerClassFunctions, innerClassFunctions) = functions.partition(_.innerClassName.isEmpty)

      val argsString = arguments.map(_._2).mkString(", ")
      val outerClassFunctionCalls = outerClassFunctions.map(f => s"${f.functionName}($argsString)")

      val innerClassFunctionCalls = generateInnerClassesFunctionCalls(
        innerClassFunctions,
        func,
        arguments,
        returnType,
        makeSplitFunction,
        foldFunctions)

      foldFunctions(groupFunctionCalls(
        (outerClassFunctionCalls ++ innerClassFunctionCalls).toSeq,
        func,
        arguments,
        returnType,
        makeSplitFunction,
        foldFunctions))
    }
  }

  /**
   * How many calls to split functions taking `arguments` fit in one method with room to spare
   * below the 8000 bytes HotSpot compiles; see `groupFunctionCalls`.
   *
   * The budget is per call of `splitExpressions`. A method that calls it more than once, as
   * `ConcatWs` does three times on its vararg path, can hold several sets of calls, each within
   * the budget, whose sum is not; with a call at about 15 bytes one ungrouped set is at most
   * about 2500 bytes, so three leave room for the caller's own code, but not much.
   */
  private def splitCallsPerMethod(arguments: Seq[(String, String)]): Int = math.max(2,
    DEFAULT_JVM_HUGE_METHOD_LIMIT / 2 / (MAX_BYTES_PER_SPLIT_CALL + 2 * arguments.length))

  /**
   * The calls to the functions `splitExpressions` split out, grouped by `groupSplitCalls` where
   * there are too many for the calling method to be JIT-compiled. Every call takes `arguments`, so
   * the groups are of `SPLIT_CALLS_PER_GROUP` calls, and the calls stay in the calling method while
   * they fit in `splitCallsPerMethod`.
   */
  private def groupFunctionCalls(
      calls: Seq[String],
      funcName: String,
      arguments: Seq[(String, String)],
      returnType: String,
      makeSplitFunction: String => String,
      foldFunctions: Seq[String] => String): Seq[String] = {
    groupSplitCalls(calls.map(SplitCall(_, arguments)), funcName, returnType, makeSplitFunction,
      foldFunctions, callsLeft = splitCallsPerMethod(arguments)).map(_.call)
  }

  /** A call to a split function, and the (type, name) arguments it passes. */
  private case class SplitCall(call: String, arguments: Seq[(String, String)])

  /**
   * Adds the function `name`, taking `arguments` and running `body`, and returns a call to it.
   * Where `audited`, its arguments are kept under testing for `assertSplitCallsWithin`: those of a
   * whole stage split, computed from what its code reads where it was generated, which an operator
   * moving that code into a method of its own must take. The other splits' arguments are their
   * callers' own, which may be locals of the method they are made in.
   */
  private def splitCall(
      name: String,
      arguments: Seq[(String, String)],
      returnType: String,
      body: String,
      audited: Boolean = false): SplitCall = {
    if (Utils.isTesting) {
      // Passing global variables to the split method is dangerous, as any mutating to it is
      // ignored and may lead to unexpected behavior.
      arguments.foreach { case (_, argument) =>
        assert(!mutableStateNames.contains(argument),
          s"split function argument $argument cannot be a global variable.")
      }
    }
    val argDefinitionString = arguments.map { case (t, argument) => s"$t $argument" }.mkString(", ")
    val code =
      s"""
         |private $returnType $name($argDefinitionString) {
         |  $body
         |}
           """.stripMargin
    val argNames = arguments.map(_._2)
    val call = s"${addNewFunctionTaking(name, argNames, code)}(${argNames.mkString(", ")})"
    if (audited && Utils.isTesting) {
      splitCallArguments(name) = argNames
    }
    SplitCall(call, arguments)
  }

  /**
   * The calls to split functions, grouped into functions of their own, level by level, until at
   * most `callsLeft` remain in the calling method.
   *
   * The calls are what is left in the calling method, one per block of code, and a `CASE WHEN`
   * of a thousand branches has hundreds of blocks: their calls alone take the caller past the
   * 8000 bytes HotSpot compiles (`CodeGenerator.DEFAULT_JVM_HUGE_METHOD_LIMIT`), so the method
   * every row goes through runs interpreted. A call and its fold compile to at most about 20 bytes
   * plus 2 for each argument - the invocation, a load per argument, and the fold's store, test
   * and branch - so outside whole stage codegen the calls are left as they are while they fit in
   * half of that limit, the rest being the caller's own code (`splitCallsPerMethod`). Under whole
   * stage codegen the caller is the operator's method, which holds every expression's calls, so
   * at most `SPLIT_CALLS_PER_GROUP` are left there for each.
   *
   * The groups are small, of `CodeGenerator.SPLIT_CALLS_PER_GROUP` calls, so that C2 can inline
   * the split functions into each group within its inlining budget; a group of hundreds of calls
   * stays compilable but has most of its calls left out of inlining, and runs slower. A group
   * takes the union of what its calls take, and is closed when one more call would take it past
   * those calls or past the parameters a method can have; where no group can hold two calls, the
   * calls are left as they are. A group is folded with `foldFunctions` and wrapped with
   * `makeSplitFunction`, which is what `generateInnerClassesFunctionCalls` does with the functions
   * of one inner class, so every caller of `splitExpressions` supports it.
   */
  private def groupSplitCalls(
      calls: Seq[SplitCall],
      funcName: String,
      returnType: String,
      makeSplitFunction: String => String,
      foldFunctions: Seq[String] => String,
      callsLeft: Int,
      level: Int = 0,
      audited: Boolean = false): Seq[SplitCall] = {
    if (calls.length <= callsLeft) {
      calls
    } else {
      val groups = mutable.ArrayBuffer.empty[mutable.ArrayBuffer[SplitCall]]
      var taken = Seq.empty[(String, String)]
      calls.foreach { c =>
        val union = (taken ++ c.arguments).distinctBy(_._2)
        if (groups.isEmpty || groups.last.length == SPLIT_CALLS_PER_GROUP ||
            !isValidParamLength(calculateParamLengthFromTypes(union.map(_._1)))) {
          groups += mutable.ArrayBuffer(c)
          taken = c.arguments
        } else {
          groups.last += c
          taken = union
        }
      }
      if (groups.length == calls.length) {
        calls
      } else {
        val grouped = groups.zipWithIndex.map { case (group, i) =>
          splitCall(s"${funcName}_group${level}_$i",
            group.flatMap(_.arguments).distinctBy(_._2).toSeq, returnType,
            makeSplitFunction(foldFunctions(group.map(_.call).toSeq)), audited)
        }.toSeq
        groupSplitCalls(grouped, funcName, returnType, makeSplitFunction, foldFunctions,
          callsLeft, level + 1, audited)
      }
    }
  }

  /**
   * Under testing, the names every split function's calls pass, by the function's name, for
   * `assertSplitCallsWithin`. `removeFunctionsSince` removes a function's entry here along with
   * the function.
   */
  private val splitCallArguments = mutable.HashMap.empty[String, Seq[String]]

  /**
   * Under testing, asserts that every call to a split function in `body`, the code of the method
   * `method` taking `parameters`, passes only names among those parameters. A split function's
   * arguments are computed where its code is generated, from what that code reads; when an
   * operator then moves that code into a method of its own - a subexpression function, an
   * aggregate function, `ExpandExec`'s switch case, a `With` definition's method - those arguments
   * must be among the method's parameters, which the operator computes separately.
   */
  private[sql] def assertSplitCallsWithin(
      body: => String,
      parameters: Seq[String],
      method: String): Unit = {
    if (Utils.isTesting && splitCallArguments.nonEmpty) {
      CodeGenerator.CallSite.findAllMatchIn(body).foreach { site =>
        val function = site.group(1)
        splitCallArguments.get(function).foreach { args =>
          val missing = args.filterNot(parameters.contains)
          assert(missing.isEmpty, s"$method calls $function, passing ${missing.mkString(", ")}, " +
            s"which $method does not take")
        }
      }
    }
  }

  /**
   * Whether to assert that each variable a method takes is a Java name, in `collectInputs` and
   * `assertParametersAreNames`. On under testing; a test turns it off to check what production
   * does with such a variable.
   */
  private[sql] var checkParameterNames: Boolean = Utils.isTesting

  /**
   * Under testing, asserts what the method `method` an operator moves its code `body` into needs
   * of its `parameters`: each is a Java name (`assertParametersAreNames`), and each call to a split
   * function in `body` passes only those parameters (`assertSplitCallsWithin`).
   */
  private[sql] def assertMethodParameters(
      body: => String,
      parameters: Seq[String],
      method: String): Unit = {
    assertParametersAreNames(parameters, method)
    assertSplitCallsWithin(body, parameters, method)
  }

  /**
   * Where `checkParameterNames`, asserts that each of `parameters`, the parameters of the method
   * `method` an operator moves its code into, is a Java name. The parameters are the variables
   * `InputPolicy.operatorMethod` collects, which passes a `VariableValue` whatever its name.
   */
  private[sql] def assertParametersAreNames(parameters: Seq[String], method: String): Unit = {
    if (checkParameterNames) {
      parameters.foreach { p =>
        assert(isJavaName(p), s"$method takes $p, which cannot name a parameter; ${nameFix(p)}")
      }
    }
  }

  /**
   * Splits the generated code of expressions into multiple sequences of String
   * based on a threshold of length of a String
   *
   * @param expressions the codes to evaluate expressions.
   */
  private def buildCodeBlocks(expressions: Seq[String]): Seq[String] =
    buildCodeBlocksOf(expressions).map(_._1)

  /** `buildCodeBlocks`, with the indices in `expressions` of the codes each block holds. */
  private def buildCodeBlocksOf(expressions: Seq[String]): Seq[(String, Seq[Int])] = {
    val blocks = new ArrayBuffer[(String, Seq[Int])]()
    val blockBuilder = new StringBuilder()
    val indices = new ArrayBuffer[Int]()
    var length = 0
    val splitThreshold = SQLConf.get.methodSplitThreshold
    for ((code, i) <- expressions.zipWithIndex) {
      // We can't know how many bytecode will be generated, so use the length of source code
      // as metric. A method should not go beyond 8K, otherwise it will not be JITted, should
      // also not be too small, or it will have many function calls (for wide table), see the
      // results in BenchmarkWideTable.
      if (length > splitThreshold) {
        blocks += blockBuilder.toString() -> indices.toSeq
        blockBuilder.clear()
        indices.clear()
        length = 0
      }
      blockBuilder.append(code)
      indices += i
      length += CodeFormatter.stripExtraNewLinesAndComments(code).length
    }
    blocks += blockBuilder.toString() -> indices.toSeq
    blocks.toSeq
  }

  /**
   * Here we handle all the methods which have been added to the inner classes and
   * not to the outer class.
   * Since they can be many, their direct invocation in the outer class adds many entries
   * to the outer class' constant pool. This can cause the constant pool to past JVM limit.
   * Moreover, this can cause also the outer class method where all the invocations are
   * performed to grow beyond the 64k limit.
   * To avoid these problems, we group them and we call only the grouping methods in the
   * outer class.
   *
   * @param functions a [[Seq]] of [[NewFunctionSpec]] defined in the inner classes
   * @param funcName the split function name base.
   * @param arguments the list of (type, name) of the arguments of the split function.
   * @param returnType the return type of the split function.
   * @param makeSplitFunction makes split function body, e.g. add preparation or cleanup.
   * @param foldFunctions folds the split function calls.
   * @return an [[Iterable]] containing the methods' invocations
   */
  private def generateInnerClassesFunctionCalls(
      functions: Seq[NewFunctionSpec],
      funcName: String,
      arguments: Seq[(String, String)],
      returnType: String,
      makeSplitFunction: String => String,
      foldFunctions: Seq[String] => String): Iterable[String] = {
    val innerClassToFunctions = mutable.LinkedHashMap.empty[(String, String), Seq[String]]
    functions.foreach(f => {
      val key = (f.innerClassName.get, f.innerClassInstance.get)
      val value = f.functionName +: innerClassToFunctions.getOrElse(key, Seq.empty[String])
      innerClassToFunctions.put(key, value)
    })

    val argDefinitionString = arguments.map { case (t, name) => s"$t $name" }.mkString(", ")
    val argInvocationString = arguments.map(_._2).mkString(", ")
    val callsPerMethod = splitCallsPerMethod(arguments)

    innerClassToFunctions.flatMap {
      case ((innerClassName, innerClassInstance), innerClassFunctions) =>
        // for performance reasons, the functions are prepended, instead of appended,
        // thus here they are in reversed order
        val orderedFunctions = innerClassFunctions.reverse
        if (orderedFunctions.size > callsPerMethod) {
          // Too many calls for one method to stay JIT-compilable: one merged method per part of
          // `SPLIT_CALLS_PER_GROUP` calls, the size C2 inlines within its budget (see
          // `groupFunctionCalls`), whose calls the caller groups further. Each part adds one
          // method reference to the outer class's constant pool, which the merge exists to
          // keep small (SPARK-22226): a few entries per part, against the pool's 65535.
          orderedFunctions.grouped(SPLIT_CALLS_PER_GROUP).zipWithIndex.map { case (part, i) =>
            val name = s"${funcName}_part$i"
            val body = foldFunctions(part.map(f => s"$f($argInvocationString)"))
            val code = s"""
                |private $returnType $name($argDefinitionString) {
                |  ${makeSplitFunction(body)}
                |}
              """.stripMargin
            addNewFunctionToClass(name, code, innerClassName)
            s"$innerClassInstance.$name($argInvocationString)"
          }.toSeq
        } else if (orderedFunctions.size > MERGE_SPLIT_METHODS_THRESHOLD) {
          // Adding a new function to each inner class which contains the invocation of all the
          // ones which have been added to that inner class. For example,
          //   private class NestedClass {
          //     private void apply_862(InternalRow i) { ... }
          //     private void apply_863(InternalRow i) { ... }
          //       ...
          //     private void apply(InternalRow i) {
          //       apply_862(i);
          //       apply_863(i);
          //       ...
          //     }
          //   }
          val body = foldFunctions(orderedFunctions.map(name => s"$name($argInvocationString)"))
          val code = s"""
              |private $returnType $funcName($argDefinitionString) {
              |  ${makeSplitFunction(body)}
              |}
            """.stripMargin
          addNewFunctionToClass(funcName, code, innerClassName)
          Seq(s"$innerClassInstance.$funcName($argInvocationString)")
        } else {
          orderedFunctions.map(f => s"$innerClassInstance.$f($argInvocationString)")
        }
    }
  }

  /**
   * Returns the code for subexpression elimination after splitting it if necessary.
   */
  def subexprFunctionsCode: String = {
    // Whole-stage codegen's subexpression elimination is handled in another code path
    assert(currentVars == null || subexprFunctions.isEmpty)
    splitExpressions(subexprFunctions.toSeq, "subexprFunc_split", Seq("InternalRow" -> INPUT_ROW))
  }

  /**
   * Perform a function which generates a sequence of ExprCodes with a given mapping between
   * expressions and common expressions, instead of using the mapping in current context.
   */
  def withSubExprEliminationExprs(
      newSubExprEliminationExprs: Map[ExpressionEquals, SubExprEliminationState])(
      f: => Seq[ExprCode]): Seq[ExprCode] = {
    val oldsubExprEliminationExprs = subExprEliminationExprs
    subExprEliminationExprs = newSubExprEliminationExprs

    val genCodes = f

    // Restore previous subExprEliminationExprs
    subExprEliminationExprs = oldsubExprEliminationExprs
    genCodes
  }

  /**
   * Evaluates a sequence of `SubExprEliminationState` which represent subexpressions. After
   * evaluating a subexpression, this method will clean up the code block to avoid duplicate
   * evaluation.
   */
  def evaluateSubExprEliminationState(subExprStates: Iterable[SubExprEliminationState]): String = {
    val code = new StringBuilder()

    subExprStates.foreach { state =>
      val currentCode = evaluateSubExprEliminationState(state.children) + "\n" + state.eval.code
      code.append(currentCode + "\n")
      state.eval.code = EmptyBlock
    }

    code.toString()
  }

  /**
   * Checks and sets up the state and codegen for subexpression elimination in whole-stage codegen.
   *
   * This finds the common subexpressions, generates the code snippets that evaluate those
   * expressions and populates the mapping of common subexpressions to the generated code snippets.
   *
   * The generated code snippet for subexpression is wrapped in `SubExprEliminationState`, which
   * contains an `ExprCode` and the children `SubExprEliminationState` if any. The `ExprCode`
   * includes java source code, result variable name and is-null variable name of the subexpression.
   *
   * Besides, this also returns a sequences of `ExprCode` which are expression codes that need to
   * be evaluated (as their input parameters) before evaluating subexpressions.
   *
   * To evaluate the returned subexpressions, please call `evaluateSubExprEliminationState` with
   * the `SubExprEliminationState`s to be evaluated. During generating the code, it will cleanup
   * the states to avoid duplicate evaluation.
   *
   * The details of subexpression generation:
   *   1. Gets subexpression set. See `EquivalentExpressions`.
   *   2. Generate code of subexpressions as a whole block of code (non-split case)
   *   3. Check if the total length of the above block is larger than the split-threshold. If so,
   *      try to split it in step 4, otherwise returning the non-split code block.
   *   4. Check if parameter lengths of all subexpressions satisfy the JVM limitation, if so,
   *      try to split, otherwise returning the non-split code block.
   *   5. For each subexpression, generating a function and put the code into it. To evaluate the
   *      subexpression, just call the function.
   *
   * The explanation of subexpression codegen:
   *   1. Wrapping in `withSubExprEliminationExprs` call with current subexpression map. Each
   *      subexpression may depends on other subexpressions (children). So when generating code
   *      for subexpressions, we iterate over each subexpression and put the mapping between
   *      (subexpression -> `SubExprEliminationState`) into the map. So in next subexpression
   *      evaluation, we can look for generated subexpressions and do replacement.
   */
  def subexpressionEliminationForWholeStageCodegen(expressions: Seq[Expression]): SubExprCodes = {
    // Create a clear EquivalentExpressions and compute the common subexpressions.
    val equivalentExpressions: EquivalentExpressions = new EquivalentExpressions
    expressions.foreach(equivalentExpressions.addExprTree(_))
    subexpressionEliminationForWholeStageCodegen(equivalentExpressions)
  }

  /**
   * Same as above, but takes a pre-built [[EquivalentExpressions]]. A caller that has already
   * analyzed the expressions (e.g. to decide whether any common subexpression exists) can reuse
   * that analysis here instead of rebuilding it.
   */
  def subexpressionEliminationForWholeStageCodegen(
      equivalentExpressions: EquivalentExpressions): SubExprCodes = {
    // Get all the expressions that appear at least twice and set up the state for subexpression
    // elimination.
    commonSubexpressionEliminationForWholeStageCodegen(
      equivalentExpressions.getCommonSubexpressions)
  }

  /**
   * Same as above, but for the given common subexpressions, as `getCommonSubexpressions` orders
   * them, e.g. those of `conjunctSubexpressionsToEliminate`.
   */
  def commonSubexpressionEliminationForWholeStageCodegen(
      commonExprs: Seq[Expression]): SubExprCodes = {
    val localSubExprEliminationExprsForNonSplit =
      mutable.HashMap.empty[ExpressionEquals, SubExprEliminationState]

    // The code of the non-split pass is discarded when the split pass below is taken, and with it
    // the calls to every function added while generating it, such as the split methods of a CASE
    // WHEN or a `With` definition's method. A generation that splits the stage's expressions
    // (`WholeStageSplit.Split`) removes those functions then; any other, a stage kept in one
    // piece or the split turned off, keeps them, as the class did before that split existed.
    val functionsBeforeNonSplit = functionsMark()
    val occurrencesBeforeNonSplit = wholeStageSplitOccurrences.clone()
    val blocksSplitBeforeNonSplit = wholeStageBlocksSplit
    val nonSplitCode = {
      val allStates = mutable.ArrayBuffer.empty[SubExprEliminationState]
      commonExprs.map { expr =>
        withSubExprEliminationExprs(localSubExprEliminationExprsForNonSplit.toMap) {
          val eval = expr.genCode(this)
          // Collects other subexpressions from the children.
          val childrenSubExprs = mutable.ArrayBuffer.empty[SubExprEliminationState]
          expr.foreach { e =>
            subExprEliminationExprs.get(ExpressionEquals(e)) match {
              case Some(state) => childrenSubExprs += state
              case _ =>
            }
          }
          val state = SubExprEliminationState(eval, childrenSubExprs.toSeq)
          localSubExprEliminationExprsForNonSplit.put(ExpressionEquals(expr), state)
          allStates += state
          Seq(eval)
        }
      }
      allStates.toSeq
    }

    // For some operators, they do not require all its child's outputs to be evaluated in advance.
    // Instead it only early evaluates part of outputs, for example, `ProjectExec` only early
    // evaluate the outputs used more than twice. So we need to extract these variables used by
    // subexpressions and evaluate them before subexpressions.
    val (inputVarsForAllFuncs, exprCodesNeedEvaluate) = commonExprs.map { expr =>
      val (inputVars, exprCodes) = getLocalInputVariableValues(this, expr)
      (inputVars.toSeq, exprCodes.toSeq)
    }.unzip

    val needSplit = nonSplitCode.map(_.eval.code.length).sum > SQLConf.get.methodSplitThreshold
    val (subExprsMap, exprCodes) = if (needSplit) {
      if (inputVarsForAllFuncs.map(calculateParamLengthFromExprValues).forall(isValidParamLength)) {
        if (wholeStageSplit.isInstanceOf[WholeStageSplit.Split]) {
          removeFunctionsSince(functionsBeforeNonSplit)
        }
        // The expressions of the discarded pass occur again in this one, and count from where
        // they did: a generation that keeps the non-split pass, as a split can make another
        // generation of the stage do, then gives the code kept the same occurrences. The blocks
        // the discarded pass split are gone with it.
        wholeStageSplitOccurrences.clear()
        wholeStageSplitOccurrences ++= occurrencesBeforeNonSplit
        wholeStageBlocksSplit = blocksSplitBeforeNonSplit
        val localSubExprEliminationExprs =
          mutable.HashMap.empty[ExpressionEquals, SubExprEliminationState]

        commonExprs.zipWithIndex.foreach { case (expr, i) =>
          val eval = withSubExprEliminationExprs(localSubExprEliminationExprs.toMap) {
            Seq(expr.genCode(this))
          }.head

          val value = addMutableState(javaType(expr.dataType), "subExprValue")

          val isNullLiteral = eval.isNull match {
            case TrueLiteral | FalseLiteral => true
            case _ => false
          }
          val (isNull, isNullEvalCode) = if (!isNullLiteral) {
            val v = addMutableState(JAVA_BOOLEAN, "subExprIsNull")
            (JavaCode.isNullGlobal(v), s"$v = ${eval.isNull};")
          } else {
            (eval.isNull, "")
          }

          // Generate the code for this expression tree and wrap it in a function.
          val fnName = freshName("subExpr")
          val inputVars = inputVarsForAllFuncs(i)
          assertMethodParameters(eval.code.toString, inputVars.map(_.variableName), fnName)
          val argList =
            inputVars.map(v => s"${CodeGenerator.typeName(v.javaType)} ${v.variableName}")
          val fn =
            s"""
               |private void $fnName(${argList.mkString(", ")}) {
               |  ${eval.code}
               |  $isNullEvalCode
               |  $value = ${eval.value};
               |}
               """.stripMargin

          // Collects other subexpressions from the children.
          val childrenSubExprs = mutable.ArrayBuffer.empty[SubExprEliminationState]
          expr.foreach { e =>
            localSubExprEliminationExprs.get(ExpressionEquals(e)) match {
              case Some(state) => childrenSubExprs += state
              case _ =>
            }
          }

          val inputVariables = inputVars.map(_.variableName).mkString(", ")
          val code = code"${addNewFunction(fnName, fn)}($inputVariables);"
          val state = SubExprEliminationState(
            ExprCode(code, isNull, JavaCode.global(value, expr.dataType)),
            childrenSubExprs.toSeq)
          localSubExprEliminationExprs.put(ExpressionEquals(expr), state)
        }
        (localSubExprEliminationExprs, exprCodesNeedEvaluate)
      } else {
        val errMsg = "Failed to split subexpression code into small functions because " +
          "the parameter length of at least one split function went over the JVM limit: " +
          MAX_JVM_METHOD_PARAMS_LENGTH
        if (Utils.isTesting) {
          throw SparkException.internalError(errMsg)
        } else {
          logInfo(errMsg)
          (localSubExprEliminationExprsForNonSplit, Seq.empty)
        }
      }
    } else {
      (localSubExprEliminationExprsForNonSplit, Seq.empty)
    }
    SubExprCodes(subExprsMap.toMap, exprCodes.flatten)
  }

  /**
   * Checks and sets up the state and codegen for subexpression elimination. This finds the
   * common subexpressions, generates the functions that evaluate those expressions and populates
   * the mapping of common subexpressions to the generated functions. Returns the calls of the
   * functions, in an order that evaluates a subexpression before the subexpressions that
   * reference it.
   */
  private def subexpressionElimination(expressions: Seq[Expression]): Seq[String] = {
    // Add each expression tree and compute the common subexpressions.
    expressions.foreach(equivalentExpressions.addExprTree(_))

    // Get all the expressions that appear at least twice and set up the state for subexpression
    // elimination.
    val commonExprs = equivalentExpressions.getCommonSubexpressions
    commonExprs.map(generateSubexprFunction)
  }

  /**
   * Generates the function that evaluates the common subexpression `expr` into a state, registers
   * the state so that the code generated for an expression equal to `expr` reads it, and returns
   * the call of the function. The subexpressions must be generated in an order that evaluates a
   * subexpression before the subexpressions that contain it, so that the function of the latter
   * reads the state of the former.
   */
  private def generateSubexprFunction(expr: Expression): String = {
    val fnName = freshName("subExpr")
    val isNull = addMutableState(JAVA_BOOLEAN, "subExprIsNull")
    val value = addMutableState(javaType(expr.dataType), "subExprValue")

    // Generate the code for this expression tree and wrap it in a function.
    val eval = expr.genCode(this)
    val fn =
      s"""
         |private void $fnName(InternalRow $INPUT_ROW) {
         |  ${eval.code}
         |  $isNull = ${eval.isNull};
         |  $value = ${eval.value};
         |}
         """.stripMargin

    // Add a state and a mapping of the common subexpressions that are associate with this
    // state. Registering the state in `subExprEliminationExprs` makes the code generated for an
    // expression equal to this one read the state instead of evaluating it; the caller places the
    // returned call of `fn` before that code. This decision should be a cost based one.
    //
    // The cost of doing subexpression elimination is:
    //   1. Extra function call, although this is probably *good* as the JIT can decide to
    //      inline or not.
    // The benefit doing subexpression elimination is:
    //   1. Running the expression logic. Even for a simple expression, it is likely more than 3
    //      above.
    //   2. Less code.
    // Currently, we will do this for all non-leaf only expression trees (i.e. expr trees with
    // at least two nodes) as the cost of doing it is expected to be low.

    val subExprCode = s"${addNewFunction(fnName, fn)}($INPUT_ROW);"
    val state = SubExprEliminationState(
      ExprCode(code"$subExprCode",
        JavaCode.isNullGlobal(isNull),
        JavaCode.global(value, expr.dataType)))
    subExprEliminationExprs += ExpressionEquals(expr) -> state
    subExprCode
  }

  /**
   * Generates code for expressions. If doSubexpressionElimination is true, subexpression
   * elimination will be performed. Subexpression elimination assumes that the code for each
   * expression will be combined in the `expressions` order.
   */
  def generateExpressions(
      expressions: Seq[Expression],
      doSubexpressionElimination: Boolean = false): Seq[ExprCode] = {
    // We need to make sure that we do not reuse stateful expressions. This is needed for codegen
    // as well because some expressions may implement `CodegenFallback`.
    val cleanedExpressions = expressions.map(_.freshCopyIfContainsStatefulExpression())
    if (doSubexpressionElimination) {
      subexprFunctions ++= subexpressionElimination(cleanedExpressions)
    }
    cleanedExpressions.map(e => e.genCode(this))
  }

  /**
   * Returns the index of the first of `expressions` that always evaluates the common
   * subexpression `subexpr` when it is evaluated itself, or -1. When the expressions are
   * evaluated in order and one of them can stop the evaluation, such as a FALSE conjunct of a
   * predicate, the subexpression is evaluated right before that expression instead of before all
   * of them (SPARK-56032, SPARK-60332).
   *
   * An occurrence in a conditionally evaluated part of an expression, such as one branch of CASE
   * WHEN or the right side of OR, does not count: evaluating the subexpression before such an
   * expression could raise an error on a row where the expression does not evaluate it
   * (SPARK-60774). An occurrence in a branch group counts when every branch of the group always
   * evaluates the subexpression, since whichever branch is taken evaluates it: with `IF(c, e, e)`
   * as the first expression, the result for `e` is 0. A branch that holds it only conditionally,
   * such as `IF(c2, e, 0)`, does not count, so neither does its group. The code of the
   * expressions before the returned one must not read the state of the subexpression for this
   * reason: they evaluate their occurrences of it themselves, unless the state of an eliminated
   * subexpression that always evaluates it is evaluated before them, which evaluates its state
   * first.
   */
  def firstReferencingExpression(expressions: Seq[Expression], subexpr: ExpressionEquals): Int = {
    expressions.indexWhere(evaluatesUnconditionally(_, subexpr))
  }

  /**
   * Whether evaluating `expr` always evaluates `subexpr`. Only the children that `expr` always
   * evaluates are followed, as `EquivalentExpressions` does with
   * `spark.sql.subexpressionElimination.skipForShortcutExpr` on; at its default, off, and for the
   * child of a `TryEval` or of a `With`, `EquivalentExpressions` follows more children, so this
   * method follows fewer, which is the safe side. The followed children are the always evaluated
   * inputs of a conditional expression, and the expressions that every branch of one of its
   * `branchGroups` always evaluates (`commonChildrenToRecurse` there), the left side of AND and OR,
   * which short-circuit, the value of IN, which stops at the first element of its list that matches
   * and, with `spark.sql.legacy.nullInEmptyListBehavior` off, does not evaluate the value for an
   * empty list, the value of INSET, which does not evaluate it for an empty set in the same way,
   * and the always evaluated arguments of a higher-order function. The children of a
   * `CodegenFallback`, of a `With` and of a `TryEval`, which catches the error of its child, are
   * not followed, as the generated code does not read a state there or may not reach it.
   */
  private def evaluatesUnconditionally(expr: Expression, subexpr: ExpressionEquals): Boolean = {
    ExpressionEquals(expr) == subexpr || (expr match {
      case _: CodegenFallback | _: With | _: TryEval => Nil
      case c: ConditionalExpression => c.alwaysEvaluatedInputs
      case and: And => Seq(and.left)
      case or: Or => Seq(or.left)
      case in: In => if (in.list.isEmpty) Nil else Seq(in.value)
      case inSet: InSet => if (inSet.hset.isEmpty) Nil else Seq(inSet.child)
      case h: HigherOrderFunction => h.alwaysEvaluatedArguments
      case other => other.children
    }).exists(evaluatesUnconditionally(_, subexpr)) || (expr match {
      // An expression that every branch of a group holds is evaluated by whichever branch is
      // taken, and `EquivalentExpressions` counts it as always evaluated.
      case _: CodegenFallback => false
      case c: ConditionalExpression =>
        c.branchGroups.exists(g => g.nonEmpty && g.forall(evaluatesUnconditionally(_, subexpr)))
      case _ => false
    })
  }

  /**
   * Returns the common subexpressions of `commonExprs` to eliminate from `conjuncts`, the
   * conjuncts of a predicate that are evaluated in order, in the order of `commonExprs`, which
   * puts a contained subexpression before the ones that contain it. The state of each is
   * evaluated just before the first conjunct that always evaluates it, see
   * `firstReferencingExpression`, or with the state of an eliminated subexpression that always
   * evaluates it, since a state evaluates the states of the subexpressions it contains first. A
   * subexpression that neither reaches is not eliminated.
   *
   * The state of a subexpression also evaluates first the states of the subexpressions it holds
   * only in a conditionally evaluated part, such as a branch of its CASE WHEN. So a subexpression
   * held that way by one whose state is evaluated before its own is not eliminated either, as it
   * would be evaluated before a conjunct that may not evaluate it (SPARK-60774). Its occurrences
   * are then evaluated where they are, by the code of the conjuncts and the states holding them.
   */
  def conjunctSubexpressionsToEliminate(
      conjuncts: Seq[Expression],
      commonExprs: Seq[Expression]): Seq[Expression] = {
    val common = commonExprs.map(ExpressionEquals(_))
    val firstUse = common.map(e => e -> firstReferencingExpression(conjuncts, e)).toMap
    def contains(holder: ExpressionEquals, e: ExpressionEquals): Boolean =
      holder.e.children.exists(_.exists(ExpressionEquals(_) == e))
    def alwaysEvaluates(holder: ExpressionEquals, e: ExpressionEquals): Boolean =
      holder != e && evaluatesUnconditionally(holder.e, e)
    var eliminated = common
    var changed = true
    while (changed) {
      // The index of the conjunct before which the state of each subexpression is evaluated.
      // The subexpressions that hold one come after it, so are placed first in reverse order.
      val position = mutable.HashMap.empty[ExpressionEquals, Int]
      eliminated.reverseIterator.foreach { e =>
        val byHolders = eliminated.flatMap { holder =>
          position.get(holder).filter(_ => alwaysEvaluates(holder, e))
        }
        (Option(firstUse(e)).filter(_ >= 0) ++ byHolders).minOption.foreach(position(e) = _)
      }
      // A holder that always evaluates `e` is not checked here: it contains `e`, so it is
      // taller and comes after `e` in `eliminated`, its position is set first, and `e` takes
      // the minimum of it, so `position(e) <= position(holder)` and it never comes before `e`.
      val kept = eliminated.filter { e =>
        position.get(e).exists { p =>
          !eliminated.exists { holder =>
            position.get(holder).exists(_ < p) && contains(holder, e)
          }
        }
      }
      changed = kept.length < eliminated.length
      eliminated = kept
    }
    eliminated.map(_.e)
  }

  /**
   * Generates the code of the top-level conjuncts of `predicate` with subexpression elimination,
   * for a predicate whose conjuncts are evaluated in order and whose evaluation stops at a FALSE
   * conjunct, as `And.eval` does.
   *
   * The common subexpressions are found in the whole predicate, as `generateExpressions` finds
   * them, so that none is eliminated that it would not eliminate: none inside a task for a
   * predicate that holds a plan expression, and only those of the first conjunct with
   * `spark.sql.subexpressionElimination.skipForShortcutExpr`. Of those, only the ones that
   * `conjunctSubexpressionsToEliminate` keeps are eliminated. The predicate is then split into
   * its conjuncts, keeping an AND of the top-level chain that is itself a common subexpression as
   * one conjunct, which reads the state of the subexpression. The common subexpressions that a
   * conjunct contains are evaluated by functions called just before the first conjunct that
   * always evaluates them, see `firstReferencingExpression`, instead of before the whole
   * predicate (SPARK-60332). A conjunct reads the states of only the subexpressions called before
   * it, and evaluates the others itself, such as one that only a branch of its CASE WHEN holds
   * (SPARK-60774). The other ANDs of the chain are not generated themselves;
   * only the conjuncts they join are, one by one. Returns, per conjunct, the code of the calls to
   * put before it and the code of the conjunct, or None, generating nothing, when no
   * subexpression is eliminated: the caller then generates the predicate as a whole.
   *
   * The function of a subexpression that contains an eliminated subexpression reads the state
   * of the latter, so the calls are ordered by their dependencies: a contained subexpression is
   * called before the conjunct that first evaluates the containing one, even when its own first
   * reference is later. A conjunct can contain a copy of the containing subexpression that lacks
   * the contained one, e.g. `(a + c) + b` for `(a + b) + c` under the canonicalization of a
   * commutative operator.
   *
   * This must be the only subexpression elimination on this context.
   */
  def generateConjunctsWithSubexprCodes(predicate: Expression): Option[Seq[(String, ExprCode)]] = {
    val cleanedPredicate = predicate.freshCopyIfContainsStatefulExpression()
    equivalentExpressions.addExprTree(cleanedPredicate)
    val allCommonExprs = equivalentExpressions.getCommonSubexpressions
    val commonEqs = allCommonExprs.map(ExpressionEquals(_)).toSet
    def split(e: Expression): Seq[Expression] = e match {
      case And(left, right) if !commonEqs.contains(ExpressionEquals(e)) =>
        split(left) ++ split(right)
      case _ => Seq(e)
    }
    // Every common subexpression is a conjunct or lies inside one, since only the ANDs that are
    // not common are split. A contained one comes before the ones that contain it.
    val conjuncts = split(cleanedPredicate)
    val eliminated =
      conjunctSubexpressionsToEliminate(conjuncts, allCommonExprs).map(ExpressionEquals(_))
    // The eliminated subexpressions that `expr` contains, other than itself, whose states the
    // function of `expr` reads.
    def dependencies(expr: Expression): Seq[ExpressionEquals] = eliminated.filter { dep =>
      expr.children.exists(_.exists(e => ExpressionEquals(e) == dep))
    }
    // The eliminated subexpressions by the conjunct that first always evaluates them, found once.
    val byFirstReference =
      eliminated.groupBy(e => firstReferencingExpression(conjuncts, e)) - (-1)
    if (eliminated.isEmpty) {
      None
    } else {
      val calls = eliminated.map(e => e -> generateSubexprFunction(e.e))
      val callOf = calls.toMap
      val states = subExprEliminationExprs
      val emitted = mutable.HashSet.empty[ExpressionEquals]
      Some(conjuncts.zipWithIndex.map { case (conjunct, k) =>
        val callsBefore = mutable.ArrayBuffer.empty[String]
        def emit(subexpr: ExpressionEquals): Unit = {
          if (!emitted.contains(subexpr)) {
            dependencies(subexpr.e).foreach(emit)
            emitted += subexpr
            callsBefore += callOf(subexpr)
          }
        }
        byFirstReference.getOrElse(k, Nil).foreach(emit)
        val subexprs = if (callsBefore.isEmpty) {
          ""
        } else {
          splitExpressions(callsBefore.toSeq, "subexprFunc_split", Seq("InternalRow" -> INPUT_ROW))
        }
        // The conjunct reads the states of the subexpressions called so far, and evaluates the
        // others itself.
        val code = withSubExprEliminationExprs(states.filter { case (e, _) => emitted(e) }) {
          Seq(conjunct.genCode(this))
        }.head
        (subexprs, code)
      })
    }
  }

  /**
   * get a map of the pair of a place holder and a corresponding comment
   */
  def getPlaceHolderToComments(): collection.Map[String, String] = placeHolderToComments

  /**
   * Register a comment and return the corresponding place holder
   *
   * @param placeholderId an optionally specified identifier for the comment's placeholder.
   *                      The caller should make sure this identifier is unique within the
   *                      compilation unit. If this argument is not specified, a fresh identifier
   *                      will be automatically created and used as the placeholder.
   * @param force whether to force registering the comments
   */
   def registerComment(
       text: => String,
       placeholderId: String = "",
       force: Boolean = false): Block = {
    if (force || SQLConf.get.codegenComments) {
      val name = if (placeholderId != "") {
        assert(!placeHolderToComments.contains(placeholderId))
        placeholderId
      } else {
        freshName("c")
      }
      val comment = if (text.contains("\n") || text.contains("\r")) {
        text.split("(\r\n)|\r|\n").mkString("/**\n * ", "\n * ", "\n */")
      } else {
        s"// $text"
      }
      placeHolderToComments += (name -> comment)
      // A comment does nothing, so it leaves the code it is added to a column read, if it is one.
      code"/*$name*/".asColumnRead
    } else {
      EmptyBlock
    }
  }
}

/**
 * A wrapper for generated class, defines a `generate` method so that we can pass extra objects
 * into generated class.
 */
abstract class GeneratedClass {
  def generate(references: Array[Any]): Any
}

/**
 * A wrapper for the source code to be compiled by [[CodeGenerator]].
 */
class CodeAndComment(val body: String, val comment: collection.Map[String, String])
  extends Serializable {
  override def equals(that: Any): Boolean = that match {
    case t: CodeAndComment if t.body == body => true
    case _ => false
  }

  override def hashCode(): Int = body.hashCode
}

/**
 * A base class for generators of byte code to perform expression evaluation.  Includes a set of
 * helpers for referring to Catalyst types and building trees that perform evaluation of individual
 * expressions.
 */
abstract class CodeGenerator[InType <: AnyRef, OutType <: AnyRef] extends Logging {

  protected val genericMutableRowType: String = classOf[GenericInternalRow].getName

  /**
   * Generates a class for a given input expression.  Called when there is not cached code
   * already available.
   */
  protected def create(in: InType): OutType

  /**
   * Canonicalizes an input expression. Used to avoid double caching expressions that differ only
   * cosmetically.
   */
  protected def canonicalize(in: InType): InType

  /** Binds an input expression to a given input schema */
  protected def bind(in: InType, inputSchema: Seq[Attribute]): InType

  /** Generates the requested evaluator binding the given expression(s) to the inputSchema. */
  def generate(expressions: InType, inputSchema: Seq[Attribute]): OutType =
    generate(bind(expressions, inputSchema))

  /** Generates the requested evaluator given already bound expression(s). */
  def generate(expressions: InType): OutType = create(canonicalize(expressions))

  /**
   * Create a new codegen context for expression evaluator, used to store those
   * expressions that don't support codegen
   */
  def newCodeGenContext(): CodegenContext = {
    new CodegenContext
  }
}

/**
 * Java bytecode statistics of a compiled generated class. Populated by whichever
 * [[CodeCompiler]] backend produced the class.
 */
case class ByteCodeStats(maxMethodCodeSize: Int, maxConstPoolSize: Int, numInnerClasses: Int)

object ByteCodeStats {
  val UNAVAILABLE = ByteCodeStats(-1, -1, -1)
}

object CodeGenerator extends Logging {

  // This is the default value of HugeMethodLimit in the OpenJDK HotSpot JVM,
  // beyond which methods will be rejected from JIT compilation
  final val DEFAULT_JVM_HUGE_METHOD_LIMIT = 8000

  // The max valid length of method parameters in JVM.
  final val MAX_JVM_METHOD_PARAMS_LENGTH = 255

  // The max number of constant pool entries in JVM.
  final val MAX_JVM_CONSTANT_POOL_SIZE = 65535

  // This is the threshold over which the methods in an inner class are grouped in a single
  // method which is going to be called by the outer class instead of the many small ones
  final val MERGE_SPLIT_METHODS_THRESHOLD = 3

  /**
   * The most bytecode a call to a split function and its fold take in the calling method,
   * besides a load per argument; see `CodegenContext.groupFunctionCalls`. Measured with
   * `javap -c` on generated classes: a `CASE WHEN` call with its fold (invoke, loads, store,
   * compare and branch) is about 15 bytes, and a call into another nested class, with the
   * instance loaded through two `getfield`s, is 13 to 15 bytes.
   */
  final val MAX_BYTES_PER_SPLIT_CALL = 20

  /**
   * How many calls to split functions `CodegenContext.groupFunctionCalls` puts in one group: few
   * enough that the split functions, each of at most `spark.sql.codegen.methodSplitThreshold`
   * characters of code, can all be inlined into the group by C2.
   */
  final val SPLIT_CALLS_PER_GROUP = 8

  // The number of named constants that can exist in the class is limited by the Constant Pool
  // limit, 65,536. We cannot know how many constants will be inserted for a class, so we use a
  // threshold of 1000k bytes to determine when a function should be inlined to a private, inner
  // class.
  final val GENERATED_CLASS_SIZE_THRESHOLD = 1000000

  /**
   * The `scala.Function1` `apply(Object)` bridge that projection codegen must emit for
   * the Janino backend but hide from the JDK backend.
   *
   * Generated projections extend a Scala `Projection` (an `InternalRow => *`) and define
   * the typed `apply(InternalRow)`. Janino does not synthesize bridge methods for the
   * inherited generic supertype method, so it reports the class as not implementing
   * `scala.Function1.apply(Object)` unless this explicit bridge is present. The JDK
   * compiler, on the other hand, synthesizes the bridge itself and rejects an explicit
   * one as a name clash. The two backends therefore need different source, so the bridge
   * is emitted here in exactly the shape [[JdkCodeCompiler]] strips before invoking javac
   * (keep the two in sync). `argName` can be any valid Java identifier - the body just
   * casts and delegates to the typed overload.
   */
  def function1ApplyBridge(argName: String): String =
    s"""public java.lang.Object apply(java.lang.Object $argName) {
       |  return apply((InternalRow) $argName);
       |}""".stripMargin

  // This is the threshold for the number of global variables, whose types are primitive type or
  // complex type (e.g. more than one-dimensional array), that will be placed at the outer class
  final val OUTER_CLASS_VARIABLES_THRESHOLD = 10000

  // This is the maximum number of array elements to keep global variables in one Java array
  // 32767 is the maximum integer value that does not require a constant pool entry in a Java
  // bytecode instruction
  final val MUTABLESTATEARRAY_SIZE_LIMIT = 32768

  // The Java source code generated by whole-stage codegen on the Driver side is sent to each
  // Executor for compilation and data processing. This is very effective in processing large
  // amounts of data in a distributed environment. However, in the test environment,
  // because the amount of data is not large or not executed in parallel, the compilation time
  // of these Java source code will become a major part of the entire test runtime. When
  // running test cases, we summarize the total compilation time and output it to the execution
  // log for easy analysis and view.
  private val _compileTime = new LongAccumulator

  // Returns the total compile time of Java source code in nanoseconds.
  // Visible for testing
  def compileTime: Long = _compileTime.sum

  // Reset compile time.
  // Visible for testing
  def resetCompileTime(): Unit = _compileTime.reset()

  /**
   * Compile the Java source code into a Java class via the active [[CodeCompiler]]
   * backend (normally the one [[SQLConf.CODEGEN_COMPILER]] selects; see
   * [[CodeCompiler.active]] for the deterministic routing overrides).
   *
   * @return a pair of a generated class and the bytecode statistics of generated functions.
   */
  def compile(code: CodeAndComment): (GeneratedClass, ByteCodeStats) = try {
    cache.get(cacheKey(code))
  } catch {
    // Cache.get() may wrap the original exception. See the following URL
    // https://guava.dev/releases/14.0.1/api/docs/com/google/common/cache/
    //   Cache.html#get(K,%20java.util.concurrent.Callable)
    case e @ (_: UncheckedExecutionException | _: ExecutionError) =>
      throw e.getCause
  }

  /**
   * What the compile cache keys `code`'s class on besides the code: the class loader, held
   * weakly - the calling thread's context class loader, or Spark's - and the active backend.
   * Flipping `spark.sql.codegen.compiler` mid-session must not silently reuse a class (and
   * `ByteCodeStats`) compiled by the previously selected backend. It holds the CodeCompiler
   * singleton itself rather than its name: identity equality/hashCode is stable for an in-memory
   * cache and immune to case variants of the name. Whole stage codegen keys its split decisions
   * on it too.
   */
  private[sql] def compileCacheScope(code: CodeAndComment): (HashableWeakReference, CodeCompiler) =
    (new HashableWeakReference(Utils.getContextOrSparkClassLoader), CodeCompiler.active(code))

  /** The key of `code`'s class in the compile cache. */
  private def cacheKey(
      code: CodeAndComment): (HashableWeakReference, CodeCompiler, CodeAndComment) = {
    val (classLoader, backend) = compileCacheScope(code)
    (classLoader, backend, code)
  }

  /** Drops `code`'s class from the compile cache: a variant whole stage codegen did not keep. */
  private[sql] def invalidateCompiled(code: CodeAndComment): Unit =
    cache.invalidate(cacheKey(code))

  /**
   * A cache of generated classes.
   *
   * From the Guava Docs: A Cache is similar to ConcurrentMap, but not quite the same. The most
   * fundamental difference is that a ConcurrentMap persists all elements that are added to it until
   * they are explicitly removed. A Cache on the other hand is generally configured to evict entries
   * automatically, in order to constrain its memory footprint.  Note that this cache does not use
   * weak keys/values and thus does not respond to memory pressure.
   *
   * Codegen can be slow. Use a non fate sharing cache in case a query gets canceled during codegen
   * while other queries wait on the same code, so that those other queries don't get wrongly
   * aborted. See [[NonFateSharingCache]] for more details.
   */
  private val cache = {
    val loadFunc: ((HashableWeakReference, CodeCompiler, CodeAndComment))
        => (GeneratedClass, ByteCodeStats) = {
      case (_, backend, code) =>
        val startTime = System.nanoTime()
        val result = backend.compile(code)
        val endTime = System.nanoTime()
        val duration = endTime - startTime
        val timeMs: Double = duration.toDouble / NANOS_PER_MILLIS
        CodeCompiler.reportOrHold {
          CodegenMetrics.METRIC_SOURCE_CODE_SIZE.update(code.body.length)
          CodegenMetrics.METRIC_COMPILATION_TIME.update(timeMs.toLong)
          logInfo(log"Code generated in ${MDC(TOTAL_TIME, timeMs)} ms")
          _compileTime.add(duration)
        }
        result
    }
    NonFateSharingCache(loadFunc, SQLConf.get.codegenCacheMaxEntries)
  }

  /**
   * Name of Java primitive data type
   */
  final val JAVA_BOOLEAN = "boolean"
  final val JAVA_BYTE = "byte"
  final val JAVA_SHORT = "short"
  final val JAVA_INT = "int"
  final val JAVA_LONG = "long"
  final val JAVA_FLOAT = "float"
  final val JAVA_DOUBLE = "double"

  /**
   * List of java primitive data types
   */
  val primitiveTypes =
    Seq(JAVA_BOOLEAN, JAVA_BYTE, JAVA_SHORT, JAVA_INT, JAVA_LONG, JAVA_FLOAT, JAVA_DOUBLE)

  /**
   * Returns the class name to embed as a type reference in generated code: the
   * JVM binary name from `Class#getName` (e.g. `Outer$Inner` for nested classes).
   *
   * Janino accepts binary names directly, so this matches the historical
   * behaviour. The JDK backend cannot, and adapts the name to the source form it
   * requires in `JdkCodeCompiler.rewriteInnerClassRefs`: a regular nested class
   * becomes `Outer.Inner`, while a class nested in a Scala `object` keeps its
   * binary name (its canonical form carries a module `$` that javac cannot
   * resolve). Feeding both backends the binary name from one place keeps that
   * single adaptation correct for every reference.
   */
  def javaSourceName(cls: Class[_]): String = cls.getName

  /**
   * Returns true if a Java type is Java primitive primitive type
   */
  def isPrimitiveType(jt: String): Boolean = primitiveTypes.contains(jt)

  def isPrimitiveType(dt: DataType): Boolean = isPrimitiveType(javaType(dt))

  /**
   * Returns the specialized code to access a value from `inputRow` at `ordinal`.
   */
  @tailrec
  def getValue(input: String, dataType: DataType, ordinal: String): String = {
    val jt = javaType(dataType)
    dataType match {
      case udt: UserDefinedType[_] => getValue(input, udt.sqlType, ordinal)
      case _ if isPrimitiveType(jt) => s"$input.get${primitiveTypeName(jt)}($ordinal)"
      case _ => PhysicalDataType(dataType) match {
        case _: PhysicalArrayType => s"$input.getArray($ordinal)"
        case PhysicalBinaryType => s"$input.getBinary($ordinal)"
        case _: PhysicalBinaryViewType => s"$input.getBinaryView($ordinal)"
        case PhysicalCalendarIntervalType => s"$input.getInterval($ordinal)"
        case PhysicalTimestampNTZNanosType => s"$input.getTimestampNTZNanos($ordinal)"
        case PhysicalTimestampLTZNanosType => s"$input.getTimestampLTZNanos($ordinal)"
        case t: PhysicalDecimalType => s"$input.getDecimal($ordinal, ${t.precision}, ${t.scale})"
        case _: PhysicalMapType => s"$input.getMap($ordinal)"
        case PhysicalNullType => "null"
        case _: PhysicalStringType => s"$input.getUTF8String($ordinal)"
        case t: PhysicalStructType => s"$input.getStruct($ordinal, ${t.fields.length})"
        case PhysicalVariantType => s"$input.getVariant($ordinal)"
        case _ => s"($jt)$input.get($ordinal, null)"
      }
    }
  }

  /**
   * Generates code creating a [[UnsafeArrayData]] or
   * [[org.apache.spark.sql.catalyst.util.GenericArrayData]] based on given parameters.
   *
   * @param arrayName name of the array to create
   * @param elementType data type of the elements in source array
   * @param numElements code representing the number of elements the array should contain
   * @param additionalErrorMessage string to include in the error message
   *
   * @return code representing the allocation of [[ArrayData]]
   */
  def createArrayData(
      arrayName: String,
      elementType: DataType,
      numElements: String,
      additionalErrorMessage: String): String = {
    val elementSize = if (CodeGenerator.isPrimitiveType(elementType)) {
      elementType.defaultSize
    } else {
      -1
    }
    s"""
       |ArrayData $arrayName = ArrayData.allocateArrayData(
       |  $elementSize, $numElements, "$additionalErrorMessage");
     """.stripMargin
  }

  /**
   * Generates assignment code for an [[ArrayData]]
   *
   * @param dstArray name of the array to be assigned
   * @param elementType data type of the elements in destination and source arrays
   * @param srcArray name of the array to be read
   * @param needNullCheck value which shows whether a nullcheck is required for the returning
   *                      assignment
   * @param dstArrayIndex an index variable to access each element of destination array
   * @param srcArrayIndex an index variable to access each element of source array
   *
   * @return code representing an assignment to each element of the [[ArrayData]], which requires
   *         a pair of destination and source loop index variables
   */
  def createArrayAssignment(
      dstArray: String,
      elementType: DataType,
      srcArray: String,
      dstArrayIndex: String,
      srcArrayIndex: String,
      needNullCheck: Boolean): String = {
    CodeGenerator.setArrayElement(dstArray, elementType, dstArrayIndex,
      CodeGenerator.getValue(srcArray, elementType, srcArrayIndex),
      if (needNullCheck) Some(s"$srcArray.isNullAt($srcArrayIndex)") else None)
  }

  /**
   * Returns the code to update a column in Row for a given DataType.
   */
  def setColumn(row: String, dataType: DataType, ordinal: Int, value: String): String =
    TypeOps(dataType).flatMap(_.rowRepresentationType).map(setColumn(row, _, ordinal, value))
      .getOrElse(setColumnDefault(row, dataType, ordinal, value))

  private def setColumnDefault(
      row: String, dataType: DataType, ordinal: Int, value: String): String = {
    val jt = javaType(dataType)
    dataType match {
      case _ if isPrimitiveType(jt) => s"$row.set${primitiveTypeName(jt)}($ordinal, $value)"
      case CalendarIntervalType => s"$row.setInterval($ordinal, $value)"
      case _: TimestampNTZNanosType => s"$row.setTimestampNTZNanos($ordinal, $value)"
      case _: TimestampLTZNanosType => s"$row.setTimestampLTZNanos($ordinal, $value)"
      case t: DecimalType => s"$row.setDecimal($ordinal, $value, ${t.precision})"
      case udt: UserDefinedType[_] => setColumn(row, udt.sqlType, ordinal, value)
      // The UTF8String, BinaryView, InternalRow, ArrayData and MapData may came from UnsafeRow, we
      // should copy it to avoid keeping a "pointer" to a memory region which may get updated
      // afterwards.
      case _: StringType | _: GeometryType | _: GeographyType |
           StructLike(_) | _: ArrayType | _: MapType =>
        s"$row.update($ordinal, $value.copy())"
      case _ => s"$row.update($ordinal, $value)"
    }
  }

  /**
   * Update a column in MutableRow from ExprCode.
   *
   * @param isVectorized True if the underlying row is of type `ColumnarBatch.Row`, false otherwise
   */
  def updateColumn(
      row: String,
      dataType: DataType,
      ordinal: Int,
      ev: ExprCode,
      nullable: Boolean,
      isVectorized: Boolean = false): String = {
    if (nullable) {
      // Can't call setNullAt on DecimalType/CalendarIntervalType, because we need to keep the
      // offset
      if (!isVectorized && UnsafeRowUtils.avoidSetNullAt(dataType)) {
        s"""
           |if (!${ev.isNull}) {
           |  ${setColumn(row, dataType, ordinal, ev.value)};
           |} else {
           |  ${setColumn(row, dataType, ordinal, "null")};
           |}
         """.stripMargin
      } else {
        s"""
           |if (!${ev.isNull}) {
           |  ${setColumn(row, dataType, ordinal, ev.value)};
           |} else {
           |  $row.setNullAt($ordinal);
           |}
         """.stripMargin
      }
    } else {
      s"""${setColumn(row, dataType, ordinal, ev.value)};"""
    }
  }

  /**
   * Returns the specialized code to set a given value in a column vector for a given `DataType`.
   */
  def setValue(vector: String, rowId: String, dataType: DataType, value: String): String = {
    val jt = javaType(dataType)
    dataType match {
      case _ if isPrimitiveType(jt) =>
        s"$vector.put${primitiveTypeName(jt)}($rowId, $value);"
      case t: DecimalType => s"$vector.putDecimal($rowId, $value, ${t.precision});"
      case CalendarIntervalType => s"$vector.putInterval($rowId, $value);"
      case _: StringType => s"$vector.putByteArray($rowId, $value.getBytes());"
      case _ =>
        throw new SparkIllegalArgumentException(
          errorClass = "_LEGACY_ERROR_TEMP_3233",
          messageParameters = Map("dataType" -> dataType.toString))
    }
  }

  /**
   * Generates code of setter for an [[ArrayData]].
   */
  def setArrayElement(
      array: String,
      elementType: DataType,
      i: String,
      value: String,
      isNull: Option[String] = None): String = {
    val isPrimitiveType = CodeGenerator.isPrimitiveType(elementType)
    val setFunc = if (isPrimitiveType) {
      s"set${CodeGenerator.primitiveTypeName(elementType)}"
    } else {
      "update"
    }
    if (isNull.isDefined) {
      s"""
         |if (${isNull.get}) {
         |  $array.setNullAt($i);
         |} else {
         |  $array.$setFunc($i, $value);
         |}
       """.stripMargin
    } else {
      s"$array.$setFunc($i, $value);"
    }
  }

  /**
   * Returns the specialized code to set a given value in a column vector for a given `DataType`
   * that could potentially be nullable.
   */
  def updateColumn(
      vector: String,
      rowId: String,
      dataType: DataType,
      ev: ExprCode,
      nullable: Boolean): String = {
    if (nullable) {
      s"""
         |if (!${ev.isNull}) {
         |  ${setValue(vector, rowId, dataType, ev.value)}
         |} else {
         |  $vector.putNull($rowId);
         |}
       """.stripMargin
    } else {
      s"""${setValue(vector, rowId, dataType, ev.value)};"""
    }
  }

  /**
   * Returns the specialized code to access a value from a column vector for a given `DataType`.
   */
  def getValueFromVector(vector: String, dataType: DataType, rowId: String): String = {
    val sqlDataType = dataType match {
      case udt: UserDefinedType[_] => udt.sqlType
      case _ => dataType
    }

    // ColumnVector.getStruct takes a single arg (rowId), unlike InternalRow.getStruct which
    // takes two args (ordinal, numFields). Resolve framework types so struct-backed types
    // hit the StructType path.
    val resolved = TypeOps(sqlDataType).flatMap(_.rowRepresentationType).getOrElse(sqlDataType)
    resolved match {
      case StructLike(_) => s"$vector.getStruct($rowId)"
      case _ => getValue(vector, sqlDataType, rowId)
    }
  }

  /**
   * Whether a class of expression leaves `genCode` to `Expression`, which reads the expression's
   * subexpression elimination state, for `CodegenContext.readsSubExprState`: one reflective lookup
   * per class. The lookup resolves every public method of the class and its supertypes, so a
   * method whose signature names a class missing at runtime fails it with a `LinkageError`; such
   * a class is answered no, which keeps the code it is in from being split.
   */
  private[codegen] val leavesGenCodeToExpression: ClassValue[java.lang.Boolean] =
    new ClassValue[java.lang.Boolean] {
      override def computeValue(c: Class[_]): java.lang.Boolean = try {
        c.getMethod("genCode", classOf[CodegenContext]).getDeclaringClass == classOf[Expression]
      } catch {
        case _: LinkageError => false
      }
    }

  /**
   * This methods returns two values in a Tuple.
   *
   * First value: Extracts all the input variables from references and subexpression
   * elimination states for a given `expr`. This result will be used to split the
   * generated code of expressions into multiple functions.
   *
   * Second value: Returns the set of `ExprCodes`s which are necessary codes before
   * evaluating subexpressions.
   *
   * The walk is `CodegenContext.collectInputs` under `InputPolicy.operatorMethod`, which never
   * refuses.
   */
  def getLocalInputVariableValues(
      ctx: CodegenContext,
      expr: Expression,
      subExprs: Map[ExpressionEquals, SubExprEliminationState] = Map.empty)
      : (Set[VariableValue], Set[ExprCode]) = {
    val inputs = ctx.collectInputs(Seq(expr), InputPolicy.operatorMethod, subExprs).get
    // Hash sets, as they always were, so a caller's parameter list follows their iteration order
    // rather than the walk's.
    (mutable.Set(inputs.arguments: _*).toSet, mutable.Set(inputs.inputsToEvaluate: _*).toSet)
  }

  /**
   * Returns the name used in accessor and setter for a Java primitive type.
   */
  def primitiveTypeName(jt: String): String = jt match {
    case JAVA_INT => "Int"
    case _ => boxedType(jt)
  }

  def primitiveTypeName(dt: DataType): String = primitiveTypeName(javaType(dt))

  /**
   * Returns the Java type for a DataType.
   */
  def javaType(dt: DataType): String = dt match {
    case _: GeographyType | _: GeometryType => "BinaryView"
    case udt: UserDefinedType[_] => javaType(udt.sqlType)
    case ObjectType(cls) if cls.isArray => s"${javaType(ObjectType(cls.getComponentType))}[]"
    case ObjectType(cls) => javaSourceName(cls)
    case _ => PhysicalDataType(dt) match {
      case _: PhysicalArrayType => "ArrayData"
      case PhysicalBinaryType => "byte[]"
      case PhysicalBooleanType => JAVA_BOOLEAN
      case PhysicalByteType => JAVA_BYTE
      case PhysicalCalendarIntervalType => "CalendarInterval"
      case PhysicalTimestampNTZNanosType => "TimestampNanosVal"
      case PhysicalTimestampLTZNanosType => "TimestampNanosVal"
      case PhysicalIntegerType => JAVA_INT
      case _: PhysicalDecimalType => "Decimal"
      case PhysicalDoubleType => JAVA_DOUBLE
      case PhysicalFloatType => JAVA_FLOAT
      case PhysicalLongType => JAVA_LONG
      case _: PhysicalMapType => "MapData"
      case PhysicalShortType => JAVA_SHORT
      case _: PhysicalStringType => "UTF8String"
      case _: PhysicalStructType => "InternalRow"
      case _: PhysicalVariantType => "VariantVal"
      case _ => "Object"
    }
  }

  def javaClass(dt: DataType): Class[_] =
    TypeOps(dt).map(_.getJavaClass).getOrElse(javaClassDefault(dt))

  private def javaClassDefault(dt: DataType): Class[_] = dt match {
    case BooleanType => java.lang.Boolean.TYPE
    case ByteType => java.lang.Byte.TYPE
    case ShortType => java.lang.Short.TYPE
    case IntegerType | DateType | _: YearMonthIntervalType => java.lang.Integer.TYPE
    case LongType | TimestampType | TimestampNTZType | _: DayTimeIntervalType =>
      java.lang.Long.TYPE
    case FloatType => java.lang.Float.TYPE
    case DoubleType => java.lang.Double.TYPE
    case _: DecimalType => classOf[Decimal]
    case BinaryType => classOf[Array[Byte]]
    case _: GeographyType | _: GeometryType => classOf[BinaryView]
    case _: StringType => classOf[UTF8String]
    case CalendarIntervalType => classOf[CalendarInterval]
    case StructLike(_) => classOf[InternalRow]
    case _: ArrayType => classOf[ArrayData]
    case _: MapType => classOf[MapData]
    case udt: UserDefinedType[_] => javaClass(udt.sqlType)
    case ObjectType(cls) => cls
    case VariantType => classOf[VariantVal]
    case _ => classOf[Object]
  }

  /**
   * Returns the boxed type in Java.
   */
  def boxedType(jt: String): String = jt match {
    case JAVA_BOOLEAN => "Boolean"
    case JAVA_BYTE => "Byte"
    case JAVA_SHORT => "Short"
    case JAVA_INT => "Integer"
    case JAVA_LONG => "Long"
    case JAVA_FLOAT => "Float"
    case JAVA_DOUBLE => "Double"
    case other => other
  }

  def boxedType(dt: DataType): String = boxedType(javaType(dt))

  def typeName(clazz: Class[_]): String = {
    if (clazz.isArray) {
      typeName(clazz.getComponentType) + "[]"
    } else {
      clazz.getName
    }
  }

  /**
   * Returns the representation of default value for a given Java Type.
   * @param jt the string name of the Java type
   * @param typedNull if true, for null literals, return a typed (with a cast) version
   */
  def defaultValue(jt: String, typedNull: Boolean): String = jt match {
    case JAVA_BOOLEAN => "false"
    case JAVA_BYTE => "(byte)-1"
    case JAVA_SHORT => "(short)-1"
    case JAVA_INT => "-1"
    case JAVA_LONG => "-1L"
    case JAVA_FLOAT => "-1.0f"
    case JAVA_DOUBLE => "-1.0"
    case _ => if (typedNull) s"(($jt)null)" else "null"
  }

  def defaultValue(dt: DataType, typedNull: Boolean = false): String =
    defaultValue(javaType(dt), typedNull)

  /**
   * Returns the length of parameters for a Java method descriptor. `this` contributes one unit
   * and a parameter of type long or double contributes two units. Besides, for nullable parameter,
   * we also need to pass a boolean parameter for the null status.
   */
  def calculateParamLength(params: Seq[Expression]): Int = {
    // For a nullable expression, we need to pass in an extra boolean parameter.
    def paramLengthForExpr(input: Expression): Int =
      (if (input.nullable) 1 else 0) + paramSlotsOf(javaType(input.dataType))
    // Initial value is 1 for `this`.
    1 + params.map(paramLengthForExpr).sum
  }

  /** The slots a parameter of the Java type `javaType` takes: two for a `long` or a `double`. */
  private def paramSlotsOf(javaType: String): Int = javaType match {
    case JAVA_LONG | JAVA_DOUBLE => 2
    case _ => 1
  }

  def calculateParamLengthFromExprValues(params: Seq[ExprValue]): Int =
    calculateParamLengthFromTypes(params.map(p => typeName(p.javaType)))

  /** The parameter length of a method whose parameters are of the Java types `javaTypes`. */
  private[codegen] def calculateParamLengthFromTypes(javaTypes: Seq[String]): Int = {
    // Initial value is 1 for `this`.
    1 + javaTypes.map(paramSlotsOf).sum
  }

  /**
   * In Java, a method descriptor is valid only if it represents method parameters with a total
   * length less than a pre-defined constant.
   */
  def isValidParamLength(paramLength: Int): Boolean = {
    // This config is only for testing
    SQLConf.get.getConfString("spark.sql.CodeGenerator.validParamLength", null) match {
      case null | "" => paramLength <= MAX_JVM_METHOD_PARAMS_LENGTH
      case validLength => paramLength <= validLength.toInt
    }
  }

  // ---------------------------------------------------------------------------------------------
  // The whole stage split of expressions (`CodegenContext.splitExpressionsWithSources`)
  // ---------------------------------------------------------------------------------------------

  /** A name and an opening parenthesis: a call, or a keyword such as `if`. */
  private[codegen] val CallSite = "(?<![\\w$])([A-Za-z_$][\\w$]*)\\s*\\(".r

  /**
   * The comment marking the code of the expression of index `i` in
   * `CodegenContext.wholeStageSplitsRecorded` under `WholeStageSplit.Record`.
   */
  private[sql] def wholeStageSplitMarker(i: Int): String = s"$WholeStageSplitMarkerStart$i*/"

  private val WholeStageSplitMarkerStart = "/*wholeStageSplit:"

  private val WholeStageSplitMarker = """/\*wholeStageSplit:(\d+)\*/""".r

  /** Whether `code` may hold a `wholeStageSplitMarker`, a check before a scan. */
  private[codegen] def holdsWholeStageSplitMarker(code: String): Boolean =
    code.contains(WholeStageSplitMarkerStart)

  /**
   * Each `wholeStageSplitMarker` in the generated Java `code`, as its index and where it starts and
   * ends: a block comment that is exactly a marker. String and character literals and other
   * comments are skipped, so that text a literal holds, such as a user's regular expression, is
   * never taken for a marker.
   */
  private[sql] def wholeStageSplitMarkersIn(code: String): Seq[(Int, Int, Int)] = {
    val found = mutable.ArrayBuffer.empty[(Int, Int, Int)]
    CodeCompiler.forEachJavaSpan(code) {
      case (CodeCompiler.JavaSpan.Comment, start, end) =>
        code.substring(start, end) match {
          case WholeStageSplitMarker(index) => found += ((index.toInt, start, end))
          case _ =>
        }
      case _ =>
    }
    found.toSeq
  }

  /** `source` without the comments `wholeStageSplitMarker` adds (`wholeStageSplitMarkersIn`). */
  private[sql] def stripWholeStageSplitMarkers(source: String): String = {
    val markers = if (holdsWholeStageSplitMarker(source)) {
      wholeStageSplitMarkersIn(source)
    } else {
      Nil
    }
    if (markers.isEmpty) {
      source
    } else {
      val stripped = new java.lang.StringBuilder(source.length)
      var from = 0
      markers.foreach { case (_, start, end) =>
        stripped.append(source, from, start)
        from = end
      }
      stripped.append(source, from, source.length).toString
    }
  }

  /**
   * `e` with the value of every lambda variable in it replaced by one value: a fresh copy of a
   * lambda variable gets a new value, which takes part in its equality, so that two generations'
   * copies of an expression holding one compare equal only without the values.
   */
  private[codegen] def withoutLambdaValues(e: Expression): Expression = e.transform {
    // Not pruned on `LAMBDA_VARIABLE`: `NamedLambdaVariable` declares no pattern.
    case v: NamedLambdaVariable => v.copy(value = NoLambdaValue)
  }

  private val NoLambdaValue = new java.util.concurrent.atomic.AtomicReference[Any]()
}
