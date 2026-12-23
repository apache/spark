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
import org.apache.spark.sql.catalyst.analysis.{ExpressionBuilder, TypeCheckResult}
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, ExprCode}
import org.apache.spark.sql.catalyst.trees.TreePattern.{DELEGATE_EXPRESSION, INPUT_TYPE_MARKER, TreePattern}
import org.apache.spark.sql.catalyst.trees.UnaryLike
import org.apache.spark.sql.catalyst.util.toPrettySQL
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.types.{AbstractDataType, AnyDataType, DataType}

/**
 * A transparent, named delegate over a `definition` expression -- a LOGICAL-phase construct.
 *
 * `DelegateExpression` lets a high-level function (e.g. `right(a, b)`) stay readable in the
 * analyzed and optimized logical plan, and lets optimizer rules introduce such nodes (e.g.
 * `multi_get_json_object`), without hand-written `eval`/`doGenCode`. Every behavior delegates to
 * `definition`, a real child fully visible to the analyzer and optimizer.
 *
 * `name`/`inputs` are purely informational (EXPLAIN/SQL): nothing enforces that `definition`
 * matches what they claim, so the wrapper is never exposed to physical planning or external
 * systems.
 * `LowerDelegateExpression` strips it to `definition` in `QueryExecution.createSparkPlan` -- the
 * single entry point to the planner, used by both the main query and AQE re-planning -- so the
 * planner and every physical consumer (join-key extraction, data source pushdown, columnar rules,
 * codegen) sees the real executed expression. (Data source V2 pushdown runs earlier, in the logical
 * optimizer, so it unfolds the wrapper directly in `V2ExpressionBuilder`.) The wrapper survives the
 * logical optimizer, so the optimized plan stays readable and optimizer rules can introduce these
 * nodes; `eval`/`doGenCode` still delegate, as a safety net if a delegate ever reaches execution.
 *
 * Note: because the strip runs before planning, a `DelegateExpression` created by a *physical* rule
 * (after `createSparkPlan`) is not stripped and may reach an external system un-lowered. That is
 * acceptable -- like any other expression the system does not recognize, it simply falls back, and
 * `eval`/`doGenCode` keep it correct within Spark. Analysis- and optimizer-inserted nodes (the
 * common case) are always stripped, so physical-rule insertion is the only uncovered path.
 *
 * By the same token, a *logical* consumer that pattern-matches a specific shape does not see
 * through the wrapper to its `definition`: e.g. `ExtractEquiJoinKeys`, `PartitionPruning`,
 * `InjectRuntimeFilter` and `StreamingJoinHelper` all run before `createSparkPlan` and match a bare
 * `EqualTo`/`And`/..., so a delegate whose `definition` is a join equality would not be recognized
 * as an equi-join key (losing DPP / runtime filters / equi-key stats) until it is lowered. Today no
 * delegate produces a boolean/predicate `definition` used as a join condition (`right` returns a
 * string; `multi_get_json_object` returns a struct), so this is latent, not an active gap; a future
 * predicate-shaped delegate meant to participate in such rewrites must either lower earlier or
 * teach those consumers to look through the wrapper.
 */
case class DelegateExpression(
    name: String,
    inputs: Seq[Expression],
    definition: Expression)
  extends Expression with UnaryLike[Expression] {

  override def child: Expression = definition
  override def dataType: DataType = definition.dataType
  override def nullable: Boolean = definition.nullable
  override def foldable: Boolean = definition.foldable
  override def stateful: Boolean = definition.stateful
  // Delegate `nullIntolerant` too (it is not derived from children, unlike `throwable`), so that
  // null-intolerance optimizations -- `IsNotNull`-constraint inference in
  // `QueryPlanConstraints.scanNullIntolerantAttribute` and `NullPropagation`'s `IsNull`/`IsNotNull`
  // simplifications -- still fire while the wrapper is in the logical plan (e.g. for the
  // `multi_get_json_object` delegate, whose `Invoke` definition is null-intolerant).
  override def nullIntolerant: Boolean = definition.nullIntolerant
  override lazy val deterministic: Boolean = definition.deterministic
  override lazy val canonicalized: Expression = definition.canonicalized

  override def eval(input: InternalRow): Any = definition.eval(input)
  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    definition.genCode(ctx)

  final override val nodePatterns: Seq[TreePattern] = Seq(DELEGATE_EXPRESSION)
  override protected def withNewChildInternal(newChild: Expression): DelegateExpression =
    copy(definition = newChild)

  override def prettyName: String = name
  override def sql: String = s"$name(${inputs.map(_.sql).mkString(", ")})"
  override def toString: String = s"$name(${inputs.mkString(", ")})"
}

/**
 * Common behavior of the two analysis-only input-type markers. A marker is removed at the end of
 * analysis by [[org.apache.spark.sql.catalyst.analysis.RemoveInputTypeMarkers]]; it survives only
 * when its type check failed, in which case `CheckAnalysis` -- walking bottom-up -- reports the
 * marker (the deepest failing node) before it reaches the enclosing [[DelegateExpression]].
 *
 * A marker is an analysis-only implementation detail, so it must not surface in the user-facing
 * error. It therefore reports as if the check ran on the high-level delegate call itself, matching
 * what the pre-delegate function produced:
 *   - `checkInputDataTypes` reports the true argument position (`argIndex`) rather than the
 *     marker's only child (which `ExpectsInputTypes` would always label the "first" parameter), and
 *   - `sql` renders the delegate call (`callSql`) rather than the internal `implicitcastinput(...)`
 *     / `typecheckinput(...)` name, so `sqlExpr`/`toSQLExpr` stay attributed to e.g. `right(...)`.
 *
 * `funcName`/`argIndex`/`callSql` are supplied by [[DelegateFunction.build]]. They default to empty
 * for direct construction (e.g. tests), where the marker never reaches error reporting.
 *
 * A resolved marker is the identity on its child, so it folds and evaluates through it. Constant
 * consumers that run during analysis, before the markers are removed, such as table `OPTIONS`
 * and `PIVOT` values, therefore accept a constant delegate call as they accepted the function it
 * replaced. A failed marker is unresolved: it is not foldable and does not evaluate, and
 * `CheckAnalysis` rejects the plan.
 */
// A pure self-typed trait (not extending `UnaryExpression`/`ExpectsInputTypes` itself) so it can be
// mixed in LAST in the linearization -- that is what makes its `checkInputDataTypes` override win
// over the `ExpectsInputTypes` one. If it extended those directly, the concrete-type mix-in order
// needed to win the override would violate the superclass constraint.
trait InputTypeMarker extends Expression {
  self: UnaryExpression with ExpectsInputTypes =>
  def child: Expression
  def expectedType: AbstractDataType
  def funcName: String
  def argIndex: Int
  def callSql: String

  override def inputTypes: Seq[AbstractDataType] = Seq(expectedType)
  // Keep the lowered definition type-correct even when the input cannot be coerced. The marker
  // itself remains unresolved and reports the user-facing type error, but expressions that refer
  // to it through a With/CommonExpressionRef must not fail first with an internal error.
  override def dataType: DataType = if (checkInputDataTypes().isSuccess) {
    child.dataType
  } else {
    expectedType.defaultConcreteType
  }
  override def nullable: Boolean = child.nullable
  override def foldable: Boolean = resolved && child.foldable
  override lazy val canonicalized: Expression = child.canonicalized
  final override val nodePatterns: Seq[TreePattern] = Seq(INPUT_TYPE_MARKER)

  override def eval(input: InternalRow): Any = if (resolved) {
    child.eval(input)
  } else {
    throw QueryExecutionErrors.cannotEvaluateExpressionError(this)
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = if (resolved) {
    child.genCode(ctx)
  } else {
    throw QueryExecutionErrors.cannotGenerateCodeForExpressionError(this)
  }

  override def checkInputDataTypes(): TypeCheckResult = {
    ExpectsInputTypes.checkInputDataTypes(children, inputTypes) match {
      // The base check labels the marker's only child index 0 ("first"); relabel it with the real
      // argument position within the delegate call.
      case m: DataTypeMismatch if m.messageParameters.contains("paramIndex") =>
        m.copy(messageParameters =
          m.messageParameters + ("paramIndex" -> ExpectsInputTypes.ordinalNumber(argIndex)))
      case other => other
    }
  }

  override def sql: String = if (callSql.nonEmpty) callSql else s"$prettyName(${child.sql})"
}

/**
 * Analysis-only marker that requests an implicit cast of `child` to `expectedType`: it declares the
 * expected type so the standard `TypeCoercion` rule casts the child, then is removed at the end of
 * analysis. Modeled on [[org.apache.spark.sql.catalyst.analysis.TempResolvedColumn]].
 */
case class ImplicitCastInput(
    child: Expression,
    expectedType: AbstractDataType,
    funcName: String = "",
    argIndex: Int = 0,
    callSql: String = "")
  extends UnaryExpression with ImplicitCastInputTypes with InputTypeMarker {
  override protected def withNewChildInternal(newChild: Expression): ImplicitCastInput =
    copy(child = newChild)
}

/**
 * Analysis-only marker that requires `child` to already match `expectedType` (no cast is inserted),
 * failing analysis otherwise. Removed at the end of analysis like [[ImplicitCastInput]].
 */
case class TypeCheckInput(
    child: Expression,
    expectedType: AbstractDataType,
    funcName: String = "",
    argIndex: Int = 0,
    callSql: String = "")
  extends UnaryExpression with ExpectsInputTypes with InputTypeMarker {
  override protected def withNewChildInternal(newChild: Expression): TypeCheckInput =
    copy(child = newChild)
}

/**
 * The per-function object each built-in function defines (e.g. `object Right extends
 * DelegateFunction`). It is just an [[ExpressionBuilder]] -- registered with the ordinary
 * `expressionBuilder(...)`, with its `@ExpressionDescription` annotation read off the object as
 * usual -- specialized for the delegate pattern: replace the `InheritAnalysisRules` ceremony with
 * one `lower` method plus a couple of flags. `apply` is the direct-construction entry point.
 *
 * Input-type contract, covering all three cases (applied per argument):
 *   - `inputTypes` empty (or `AnyDataType` for a position): accept any type (no check, no cast).
 *   - `inputTypes` set, `implicitCast = true`  (default): implicit-cast each arg to its type.
 *   - `inputTypes` set, `implicitCast = false`           : type-check each arg, no cast.
 */
trait DelegateFunction extends ExpressionBuilder {
  def name: String
  def inputTypes: Seq[AbstractDataType] = Nil
  def implicitCast: Boolean = true

  /** Lower the function into the expression it delegates to. */
  def lower(args: Seq[Expression]): Expression

  /**
   * ExpressionBuilder contract: invoked by the registry during function resolution. ONLY this
   * (analysis-time) path inserts the input-type markers, because the analyzer's `TypeCoercion`
   * casts them and `RemoveInputTypeMarkers` strips them afterwards.
   */
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    // `inputTypes` carries one entry per argument position (`AnyDataType` for an accept-any-type
    // position), so when it is set its length is the function's arity. Validate it here so a
    // wrong-arity call fails with the structured WRONG_NUM_ARGS error rather than an
    // IndexOutOfBoundsException from `lower` (too few args) or a silently-ignored extra argument
    // (too many).
    // An empty `inputTypes` marks a variadic function whose `lower` accepts any argument count.
    if (inputTypes.nonEmpty && expressions.length != inputTypes.length) {
      throw QueryCompilationErrors.wrongNumArgsError(
        funcName, Seq(inputTypes.length), expressions.length)
    }
    // The pretty rendering of the high-level call (e.g. `right('abcd', array(1))`), so a marker
    // that survives a failed type check reports the error against the delegate call -- exactly as
    // the pre-delegate function did -- rather than leaking the internal marker name. Matches the
    // `toPrettySQL`-based `sqlExpr` the fixed-point analyzer produced before this migration.
    val callSql = s"$name(${expressions.map(toPrettySQL(_)).mkString(", ")})"
    val args = expressions.zipWithIndex.map { case (e, i) =>
      val expected = if (i < inputTypes.length) inputTypes(i) else AnyDataType
      expected match {
        case AnyDataType => e
        case t if implicitCast => ImplicitCastInput(e, t, name, i, callSql)
        case t => TypeCheckInput(e, t, name, i, callSql)
      }
    }
    DelegateExpression(name, expressions, lower(args))
  }

  /**
   * Direct construction for use anywhere, including optimizer rules. Unlike [[build]] this inserts
   * NO input-type markers -- there is no analyzer pass left to coerce or strip them -- so callers
   * must pass arguments that are already resolved and of the expected types, exactly as when
   * constructing any other expression (`Add`, `Substring`, ...) after analysis. The resolved
   * precondition is asserted so misuse fails loudly here rather than later.
   */
  final def apply(inputs: Expression*): DelegateExpression = {
    require(inputs.forall(_.resolved),
      s"$name: arguments to DelegateFunction.apply must be resolved; use it after analysis " +
        "(e.g. in optimizer rules) with already-typed arguments, or register the function and " +
        "let the analyzer build it")
    DelegateExpression(name, inputs, lower(inputs))
  }

  def unapply(e: Expression): Option[Seq[Expression]] = e match {
    case d: DelegateExpression if d.name == name => Some(d.inputs)
    case _ => None
  }
}
