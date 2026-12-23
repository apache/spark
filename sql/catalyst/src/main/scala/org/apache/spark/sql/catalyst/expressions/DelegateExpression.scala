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
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, ExprCode}
import org.apache.spark.sql.catalyst.trees.TreePattern.{DELEGATE_EXPRESSION, TreePattern}
import org.apache.spark.sql.catalyst.trees.UnaryLike
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.DataType

/**
 * A transparent, named delegate over a `definition` expression -- a LOGICAL-phase construct of
 * the optimizer.
 *
 * `DelegateExpression` lets a high-level function (e.g. `right(a, b)`) stay readable in the
 * optimized logical plan, and lets optimizer rules introduce such nodes (e.g.
 * `multi_get_json_object`), without hand-written `eval`/`doGenCode`. `definition` is a real child,
 * fully visible to the optimizer, and the wrapper forwards to it `dataType`, `nullable`,
 * `foldable`, `nullIntolerant`, `deterministic`, `canonicalized`, `eval` and `doGenCode`. It
 * declares itself total ([[NoThrow]]), as it only returns its definition's value, so checks that
 * walk an expression node by node, such as `ExprUtils.canEvaluateUnconditionally`, judge the
 * definition. It does not forward `contextIndependentFoldable`, which reports false. It does not
 * forward `stateful`: a fresh copy of an expression whose definition holds a stateful expression
 * still copies the wrapper, because the definition's copy is a new instance.
 * It is created in two ways:
 *   - `ReplaceExpressions` replaces a [[DelegateReplaceable]] function with one, at the start of
 *     optimization, where other [[RuntimeReplaceable]] functions become their replacement. The
 *     analyzed plan of an ordinary query holds no delegate for such a function, but analysis-time
 *     callers of `ReplaceExpressions.replace` can build one: e.g. a GAP FILL clause value that the
 *     optimizer evaluates keeps the replaced value, delegate included, in the analyzed plan.
 *   - An optimizer rule builds one directly with [[DelegateExpression.wrap]].
 * Both honor `spark.sql.optimizer.delegateExpression.enabled`: with it off, the bare `definition`
 * is used instead.
 *
 * `name`/`inputs` are purely informational (EXPLAIN/SQL): nothing enforces that `definition`
 * matches what they claim, and later rules rewrite `definition` but not `inputs`.
 * `LowerDelegateExpression` strips the wrapper to `definition` in the plan's expressions, in the
 * build keys of dynamic partition pruning and in the creation-side plans of per-partition runtime
 * bloom filters, in `QueryExecution.createSparkPlan` -- the single entry
 * point to the planner, used by both the main query and AQE re-planning -- so the planner and every
 * physical consumer of those expressions (join-key extraction, data source pushdown during
 * planning, columnar rules, codegen) see the real executed expression. Data source V2 pushdown runs
 * earlier, in the logical optimizer, and `V2ExpressionBuilder` translates a delegate as its
 * definition. The wrapper survives the logical optimizer, so the optimized plan stays readable and
 * optimizer rules can introduce these nodes; `eval`/`doGenCode` still delegate, so a delegate that
 * reaches execution stays correct.
 *
 * Note: the strip does not reach a delegate that
 *   - a *physical* rule builds, after `createSparkPlan`;
 *   - logical-phase scan pushdown hands to a source as a raw Catalyst filter: to a
 *     `SupportsPushDownCatalystFilters` builder such as `FileScanBuilder`, which keeps it in the
 *     `FileScan` of the physical scan, to the partition predicates of V2 connectors, to V1 data
 *     source filter translation, to catalog partition listing in `PruneFileSourcePartitions` and in
 *     `PruneHiveTablePartitions` for Hive tables, to partition listing in
 *     `OptimizeMetadataOnlyQuery` for metadata-only queries, through the catalog for a Hive table
 *     and the table's file index for a file source table, and to streaming V2 source pushdown.
 * Such a delegate still evaluates through its definition but renders from its display inputs, and
 * V1 filter translation and catalog filter conversion do not look through it. No current delegate
 * loses a pushdown this way, because those translators understand neither definition of `right`
 * nor of `multi_get_json_object`; a future delegate whose definition they understand must be
 * unwrapped there.
 *
 * By the same token, a *logical* consumer that pattern-matches a specific shape does not see
 * through the wrapper to its `definition`: e.g. `ExtractEquiJoinKeys`, `PartitionPruning`,
 * `InjectRuntimeFilter` and `StreamingJoinHelper` all run before `createSparkPlan` and match a bare
 * `EqualTo`/`And`/..., so a delegate whose `definition` is a join equality would not be recognized
 * as an equi-join key (losing DPP / runtime filters / equi-key stats) until it is lowered. No
 * current delegate produces a boolean/predicate `definition` used as a join condition (`right`
 * returns a string; `multi_get_json_object` returns a struct); a future predicate-shaped delegate
 * meant to participate in such rewrites must either lower earlier or teach those consumers to look
 * through the wrapper. Nor do rules that rewrite a parent over the root of a `definition` reach
 * through the wrapper, e.g. `PushFoldableIntoBranches`, which pushes, among others, a comparison
 * with a constant or a null test into the branches of an `If`, the root of the definition of
 * `right` over a nullable string. For such a `right` with a constant length of 0 or less, such a
 * comparison or null test of it is therefore no longer reduced to a null check of the string or to
 * `false`: e.g. `right(s, 0) = ''` and `right(s, 0) IS NULL` no longer give the scan `IsNotNull(s)`
 * or `IsNull(s)` as a pushed filter, which a Parquet reader can use to skip row groups, and
 * `right(s, 0) = 'x'` no longer replaces the scan with an empty relation; the filter evaluates the
 * definition on every row instead. With a positive constant or a non-constant length, the filter
 * keeps its rows and its pushed filters and only changes its shape. The design accepts this cost,
 * to keep the definition under one wrapper that is lowered at the planner entry.
 */
case class DelegateExpression(
    name: String,
    inputs: Seq[Expression],
    definition: Expression)
  extends Expression with UnaryLike[Expression] with NoThrow {

  override def child: Expression = definition
  override def dataType: DataType = definition.dataType
  override def nullable: Boolean = definition.nullable
  override def foldable: Boolean = definition.foldable
  // Delegate `nullIntolerant` too (it is not derived from children, unlike `throwable`), so that
  // `IsNotNull`-constraint inference in `QueryPlanConstraints.scanNullIntolerantAttribute` still
  // fires while the wrapper is in the logical plan (e.g. for the `multi_get_json_object` delegate,
  // whose `Invoke` definition is null-intolerant).
  override def nullIntolerant: Boolean = definition.nullIntolerant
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

object DelegateExpression {
  /**
   * `definition` wrapped in a [[DelegateExpression]] named `name` over `inputs`, or the bare
   * `definition` when `spark.sql.optimizer.delegateExpression.enabled` is off. The way to build a
   * delegate, so that the flag covers every one of them.
   */
  def wrap(name: String, inputs: Seq[Expression], definition: Expression): Expression = {
    if (SQLConf.get.getConf(SQLConf.DELEGATE_EXPRESSION_ENABLED)) {
      DelegateExpression(name, inputs, definition)
    } else {
      definition
    }
  }
}

/**
 * A [[RuntimeReplaceable]] function that keeps its name in the optimized logical plan.
 *
 * The analyzer treats it as any other `RuntimeReplaceable`: its children are the function's
 * arguments, so type coercion, error messages and generated names apply to the call as written.
 * Its implementation, `definition`, is built from those resolved children, as a `replacement` is.
 * When `ReplaceExpressions` replaces it at the start of optimization, the replacement is
 * `definition` wrapped in a [[DelegateExpression]] that renders the call, e.g. `right(s, 2)`. The
 * optimizer sees and optimizes `definition` like any other expression, and the wrapper is stripped
 * from the plan's expressions before physical planning, except where the [[DelegateExpression]]
 * doc says it is not. With `spark.sql.optimizer.delegateExpression.enabled` off, the
 * replacement is the bare `definition`, so the function behaves exactly as a plain
 * `RuntimeReplaceable` with that replacement.
 */
trait DelegateReplaceable extends RuntimeReplaceable {
  /** The expression this function is implemented by. Define it as a `lazy val`. */
  def definition: Expression

  // Read these off `definition`: `replacement` builds a new wrapper on each call.
  override def nullable: Boolean = definition.nullable
  override def dataType: DataType = definition.dataType

  // A `def`, so that whether to wrap is read from the conf of the session that optimizes the plan.
  // A `lazy val` would fix it in the first access, during analysis. The wrapper does not change
  // the type, nullability, canonical form or result of `definition`, so either value is correct
  // wherever it is read.
  final override def replacement: Expression =
    DelegateExpression.wrap(prettyName, children, definition)
}
