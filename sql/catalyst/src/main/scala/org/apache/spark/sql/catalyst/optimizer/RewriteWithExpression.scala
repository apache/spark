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

package org.apache.spark.sql.catalyst.optimizer

import scala.collection.mutable
import scala.util.control.NonFatal

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.objects.{Invoke, StaticInvoke}
import org.apache.spark.sql.catalyst.planning.PhysicalAggregation
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Call, Command, CreateVariable, ExternalLookupJoin, LogicalPlan, MergeRows, PlanHelper, Project, ReplaceData, WriteDelta}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{COMMON_EXPR_REF, CURRENT_LIKE, WITH_EXPRESSION}
import org.apache.spark.sql.connector.catalog.functions.ScalarFunction
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.Utils

/**
 * Rewrites the `With` expressions by adding a `Project` to pre-evaluate the common expressions, or
 * just inline them if they are cheap. In a command other than `CreateVariable`, whose expressions
 * are mostly stored or translated rather than evaluated, and in a `Call`, whose arguments must fold
 * to literals, every deterministic definition is inlined whatever it costs, and a nondeterministic
 * one read more than once stays a `With`. The `groupFilterCondition` of a row-level write keeps
 * the `With`s worth memoizing for the runtime group filter.
 *
 * Since this rule can introduce new `Project` operators, it is advised to run [[CollapseProject]]
 * after this rule.
 *
 * Note: For now we only use `With` in a few `RuntimeReplaceable` expressions. If we expand its
 *       usage, we should support aggregate/window functions as well.
 */
object RewriteWithExpression extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    plan.transformUpWithSubqueriesAndPruning(_.containsPattern(WITH_EXPRESSION)) {
      // For aggregates, separate the computation of the aggregations themselves from the final
      // result by moving the final result computation into a projection above it. This prevents
      // this rule from producing an invalid Aggregate operator.
      case p @ PhysicalAggregation(
          groupingExpressions, aggregateExpressions, resultExpressions, child)
          if p.expressions.exists(_.containsPattern(WITH_EXPRESSION)) =>
        // PhysicalAggregation returns aggregateExpressions as attribute references, which we change
        // to aliases so that they can be referred to by resultExpressions.
        val aggExprs = aggregateExpressions.map(
          ae => Alias(ae, "_aggregateexpression")(ae.resultId))
        val aggExprIds = aggExprs.map(_.exprId).toSet
        val resExprs = resultExpressions.map(_.transform {
          case a: AttributeReference if aggExprIds.contains(a.exprId) =>
            a.withName("_aggregateexpression")
        }.asInstanceOf[NamedExpression])
        // Rewrite the projection and the aggregate separately and then piece them together.
        val agg = Aggregate(groupingExpressions, groupingExpressions ++ aggExprs, child)
        val rewrittenAgg = applyInternal(agg)
        val proj = Project(resExprs, rewrittenAgg)
        val rewrittenProj = applyInternal(proj)
        // A `With` in a conditional branch is left in the plan, so the guard above stays true for
        // it on every iteration of this fixed-point batch, and restructuring unconditionally would
        // add one `Project` per iteration. Hand back the original operator when neither rewrite
        // changed anything: `mapExpressions` and `withNewChildren` preserve reference equality when
        // they rewrite nothing, which is what makes this detectable.
        if ((rewrittenAgg eq agg) && (rewrittenProj eq proj)) p else rewrittenProj
      // The children of a `CreateVariable` are the `ResolvedIdentifier`s naming the variables, not
      // rows to evaluate the default over, and `V2CommandStrategy` plans the command only while
      // they stay so. A `With` in the default is left in place to memoize the definitions worth
      // it, as one in a conditional branch is. A later rule that copies its input, such as
      // `LikeSimplification`, copies the `With` too, and each copy evaluates the definition at most
      // once each time it is evaluated.
      case c: CreateVariable => c.mapExpressions(inlineWithsThatGainNothing)
      // A row-level write reads its `groupFilterCondition` only in the runtime group filter, which
      // puts it in a filter over the table and optimizes it there. A `With` in it is treated as one
      // in a conditional branch: the definitions that gain nothing from memoizing are inlined, so a
      // condition that folds to true still injects no filter, and the rest are left for that
      // filter. Only `condition` is substituted as below.
      case rd: ReplaceData =>
        rowLevelConditions(rd.condition, rd.groupFilterCondition).map { case (cond, groupFilter) =>
          rd.copy(condition = cond, groupFilterCondition = groupFilter)
        }.getOrElse(rd)
      case wd: WriteDelta =>
        rowLevelConditions(wd.condition, wd.groupFilterCondition).map { case (cond, groupFilter) =>
          wd.copy(condition = cond, groupFilterCondition = groupFilter)
        }.getOrElse(wd)
      // A command's own expressions are mostly stored as metadata or turned into source
      // predicates, which cannot hold a memoized value, and a definition hoisted into a child would
      // leave them reading a column only that `Project` produces, or leave the command over a child
      // its planner does not expect. A `Call` evaluates its arguments, but `InvokeProcedures`
      // needs them to fold to literals over its procedure, which neither a `With` nor a `Project`
      // under it allows. So a deterministic definition is substituted whatever it costs (see
      // `canSubstitute`), and the copies compound with nesting, as with
      // `spark.sql.alwaysInlineCommonExpr`. Each copy is evaluated wherever the expression is: a
      // CHECK predicate stored by ALTER TABLE at every later write, and a `Call` argument when it
      // is folded, so an impure foldable such as `aes_encrypt` over literals is folded per copy.
      // Of commands, analysis lets only `CreateVariable` hold a nondeterministic expression; a
      // `Call` can hold one too, and `InvokeProcedures` rejects one that is left after
      // optimization as not foldable. A nondeterministic definition read more than once keeps
      // its `With`. `CreateVariable` is matched above instead: its default is evaluated and need
      // not fold, so a definition there worth memoizing keeps its `With`.
      case c @ (_: Command | _: Call) =>
        c.mapExpressions(inlineCommandWiths)
      // No definition is evaluated in a projection below an external lookup join. One over its
      // lookup side would become a lookup-side stage, which cannot hold every expression that the
      // condition can, such as a Python UDF. The condition is deterministic, as analysis requires
      // of any join condition, so every definition is inlined at its references.
      case j: ExternalLookupJoin =>
        j.mapExpressions(inlineCommandWiths)
      case p if p.expressions.exists(_.containsPattern(WITH_EXPRESSION)) =>
        applyInternal(p)
    }
  }

  /**
   * Rewrites the `With` expressions in a single expression tree by inlining their common
   * expressions. Uses `transformUp` to handle nested `With`.
   *
   * Inlining duplicates a definition at every reference, so a definition referenced more than once
   * must be safe to duplicate (see `isSafeToDuplicate`); anything else throws, as there is no plan
   * here to pre-evaluate it into. That is a different question from the one the plan-level rewrite
   * asks of a `With` in a conditional branch, which may keep it and memoize instead: whether
   * inlining gains anything (see `canSubstitute`). Neither answer implies the other -- a definition
   * that is cheap to evaluate twice need not evaluate to the same value twice.
   *
   * Does not descend into subquery plans (e.g. `ScalarSubquery`). A caller whose expression
   * may contain a subquery must rewrite those plans separately.
   */
  private[sql] def applyForExpression(expression: Expression): Expression = {
    // Which definitions are safe to duplicate can only be decided outer-first, so it is collected
    // in a separate pass before inlining bottom-up.
    val safeIds = safeToDuplicateIds(expression)
    expression.transformUpWithPruning(_.containsPattern(WITH_EXPRESSION)) {
      case With(child, defs) =>
        // Nested `With` is already rewritten, so a ref left in `child` belongs to `defs` or to
        // an enclosing `With`. Only the ids defined here are checked.
        val refCounts = child.collect { case ref: CommonExpressionRef => ref.id }
          .groupBy(identity)
          .transform((_, refs) => refs.size)
        defs.foreach { commonExprDef =>
          // Canonicalization re-numbers ids per `With`, so sibling `With`s reuse ids and break
          // the global uniqueness `safeIds` relies on. Reject them, as the plan-level rewrite
          // does.
          if (commonExprDef.id.canonicalized) {
            throw SparkException.internalError(
              "Cannot inline canonicalized common expression definitions")
          }
          if (refCounts.getOrElse(commonExprDef.id, 0) > 1 &&
            !safeIds.contains(commonExprDef.id)) {
            throw SparkException.internalError(
              "Cannot inline a common expression definition that is referenced more than " +
                s"once and is not safe to duplicate: ${commonExprDef.child.sql}")
          }
        }
        val refToExpr = defs.map(commonExprDef => commonExprDef.id -> commonExprDef.child).toMap
        // The guard skips refs to an enclosing `With`, which are inlined when `transformUp` reaches
        // it. Without it those refs hit `Map.apply` on a missing key and throw
        // NoSuchElementException.
        child.transformWithPruning(_.containsPattern(COMMON_EXPR_REF)) {
          case ref: CommonExpressionRef if refToExpr.contains(ref.id) => refToExpr(ref.id)
        }
    }
  }

  /**
   * Ids of the definitions that are safe to duplicate. Walks outer-first, so a definition that
   * references an enclosing one is decided after it, and visits a definition's own nested `With`
   * before the definition itself. Ids are globally unique, so one flat set is enough.
   */
  private def safeToDuplicateIds(expression: Expression): Set[CommonExpressionId] = {
    val safeIds = mutable.Set.empty[CommonExpressionId]
    def visit(e: Expression): Unit = if (e.containsPattern(WITH_EXPRESSION)) {
      e match {
        case With(child, defs) =>
          defs.foreach { commonExprDef =>
            visit(commonExprDef.child)
            if (isSafeToDuplicate(commonExprDef.child, safeIds)) {
              safeIds += commonExprDef.id
            }
          }
          visit(child)
        case other => other.children.foreach(visit)
      }
    }
    visit(expression)
    safeIds.toSet
  }

  /**
   * Whether a copy of `e` at every reference always evaluates to the same value. `foldable` is not
   * enough: `current_timestamp()` re-reads the clock, a TIME -> TIMESTAMP cast derives the current
   * date, `aes_encrypt` is a foldable `StaticInvoke` with a random IV, and a Hive UDF is foldable
   * on a user-declared determinism flag.
   */
  private def isSafeToDuplicate(
      e: Expression,
      safeIds: collection.Set[CommonExpressionId]): Boolean = {
    // A whitelist: an unrecognized expression is rejected rather than assumed safe.
    def isLiteralTree(e: Expression): Boolean = e match {
      case _: Literal => true
      // A ref is safe exactly when the definition it points to is.
      case ref: CommonExpressionRef => safeIds.contains(ref.id)
      // Any other leaf varies per row (attribute) or reads a clock.
      case _: LeafExpression => false
      // ComputeCurrentTime stabilizes a TIME -> TIMESTAMP cast into a DateTimeUtils.makeTimestamp*
      // builder, which depends only on its arguments (none read a clock). Accept it here, ahead
      // of the blanket NonSQLExpression rejection below, when every argument is a literal tree.
      case _ if ComputeCurrentTime.isMakeTimestampBuilder(e) =>
        e.children.forall(isLiteralTree)
      // Arbitrary Java methods and UDFs can be foldable without being pure.
      case _: NonSQLExpression | _: UserDefinedExpression => false
      // A TIME -> TIMESTAMP cast has no date of its own; it derives one from the current date at
      // eval time, so duplicated copies could resolve different dates. Reject it. Scope to exactly
      // this source/target pair -- other timestamp-target casts (e.g. CAST('1970-01-01' AS
      // TIMESTAMP)) are ordinary deterministic casts and fall through to the generic check below.
      case c: Cast
          if Cast.isTimeToTimestampNTZ(c.child.dataType, c.dataType) ||
            Cast.isTimeToTimestampLTZ(c.child.dataType, c.dataType) => false
      case _ => e.deterministic && e.children.forall(isLiteralTree)
    }
    // `current_time()` is a non-leaf whose only leaf is a literal, so the tree walk accepts it;
    // the CURRENT_LIKE pattern is what rejects it.
    !e.containsPattern(CURRENT_LIKE) && isLiteralTree(e)
  }

  private def applyInternal(p: LogicalPlan): LogicalPlan = {
    val inputPlans = p.children
    val commonExprsPerChild = Array.fill(inputPlans.length)(mutable.ListBuffer.empty[(Alias, Long)])
    var newPlan: LogicalPlan = p.mapExpressions { expr =>
      rewriteWithExprAndInputPlans(expr, inputPlans, commonExprsPerChild)
    }
    val newChildren = inputPlans.zip(commonExprsPerChild).map { case (inputPlan, commonExprs) =>
      if (commonExprs.isEmpty) {
        inputPlan
      } else {
        Project(inputPlan.output ++ commonExprs.map(_._1), inputPlan)
      }
    }
    newPlan = newPlan.withNewChildren(newChildren)
    // Since we add extra Projects with extra columns to pre-evaluate the common expressions,
    // the current operator may have extra columns if it inherits the output columns from its
    // child, and we need to project away the extra columns to keep the plan schema unchanged.
    assert(p.output.length <= newPlan.output.length)
    if (p.output.length < newPlan.output.length) {
      assert(p.outputSet.subsetOf(newPlan.outputSet))
      Project(p.output, newPlan)
    } else {
      newPlan
    }
  }

  /**
   * Whether this definition may be substituted into its references: it is referenced at most once
   * anyway, or it is deterministic and, under `requireCheap`, cheap to evaluate twice by
   * `isCheapToRepeat`, which is `CollapseProject.isCheap` with a lambda variable counted as an
   * attribute. With `requireCheap`, substituting is as good as evaluating it once.
   *
   * `CollapseProject.isCheap` answers what one evaluation costs, not whether a second is allowed --
   * it admits a `PythonUDF`, which may be nondeterministic and is still in the tree here, since
   * `SparkOptimizer` extracts it in a later batch. So determinism is asked separately.
   *
   * It is asked of the expression, which is weaker than `isSafeToDuplicate` above: `isCheap` admits
   * anything foldable and `InvokeLike.foldable` implies `deterministic`, so an impure foldable such
   * as an `aes_encrypt` with no IV still gets substituted and folded per copy. That predates this
   * rule keeping a `With` -- the condition it replaced was no stricter -- and belongs either on
   * those expressions or in one purity predicate shared with `isSafeToDuplicate`.
   *
   * Without `requireCheap`, as for a command's expressions (`inlineCommandWiths`), the cost is not
   * asked, so the gap widens to an impure definition that reads a column, such as an
   * `aes_encrypt` over one.
   */
  private def canSubstitute(
      child: Expression,
      id: CommonExpressionId,
      multiplyReferenced: => Set[CommonExpressionId],
      requireCheap: Boolean = true): Boolean = {
    if (requireCheap) {
      !multiplyReferenced.contains(id) || (isCheapToRepeat(child) && child.deterministic)
    } else {
      // Determinism first, so a caller passing the count lazily computes it only once it meets a
      // nondeterministic definition.
      child.deterministic || !multiplyReferenced.contains(id)
    }
  }

  /**
   * `CollapseProject.isCheap`, with each lambda variable read as an attribute: both are slot reads,
   * so a definition over one is as cheap as the same definition over the other.
   */
  private def isCheapToRepeat(e: Expression): Boolean =
    CollapseProject.isCheap(e.transform { case v: NamedLambdaVariable => v.toAttribute })

  /**
   * The ids the given `With` reads more than once, counted from the node in hand rather than once
   * for the whole plan: substituting an inner definition duplicates the outer references it holds,
   * and this rule works bottom-up, so a count taken before reads one where there are now two -- and
   * a nondeterministic outer definition then gets inlined into both.
   */
  private def multiplyReferencedIds(child: Expression, defs: Seq[Expression]) = {
    val counts = mutable.HashMap.empty[CommonExpressionId, Int]
    child.foreach {
      case r: CommonExpressionRef => counts(r.id) = counts.getOrElse(r.id, 0) + 1
      case _ =>
    }
    // A reference found inside a definition counts as more than one read whatever its multiplicity
    // there, because substituting that definition duplicates it at every reference the definition
    // has, and that is decided in this same pass. Over-counting only withholds inlining, which is
    // always semantically valid.
    defs.foreach(_.foreach {
      case r: CommonExpressionRef => counts(r.id) = counts.getOrElse(r.id, 0) + 2
      case _ =>
    })
    counts.filter(_._2 > 1).keys.toSet
  }

  /** `e` with `inlineDefsThatGainNothing` applied to every `With`, bottom-up for nested ones. */
  private def inlineWithsThatGainNothing(e: Expression): Expression =
    inlineWithsThatGainNothing(e, inlineCheapToDuplicate = false)

  private def inlineWithsThatGainNothing(
      e: Expression,
      inlineCheapToDuplicate: Boolean): Expression =
    e.transformUpWithPruning(_.containsPattern(WITH_EXPRESSION)) {
      case w: With => inlineDefsThatGainNothing(w, inlineCheapToDuplicate)
    }

  /**
   * The `condition` and `groupFilterCondition` of a row-level write rewritten as `apply` explains,
   * or `None` if neither changes.
   */
  private def rowLevelConditions(
      condition: Expression,
      groupFilter: Option[Expression]): Option[(Expression, Option[Expression])] = {
    val newCondition = inlineCommandWiths(condition)
    val newGroupFilter = groupFilter.map(inlineWithsThatGainNothing)
    val unchanged = (newCondition eq condition) &&
      newGroupFilter.zip(groupFilter).forall { case (n, o) => n eq o }
    if (unchanged) None else Some((newCondition, newGroupFilter))
  }

  /**
   * `e` with every `With` substituted as a command's expressions need, bottom-up for nested ones:
   * each deterministic definition whatever it costs, and any read at most once.
   */
  private def inlineCommandWiths(e: Expression): Expression =
    e.transformUpWithPruning(_.containsPattern(WITH_EXPRESSION)) {
      case w: With =>
        lazy val multiplyReferenced = multiplyReferencedIds(w.child, w.defs)
        inlineDefs(w)(d => canSubstitute(d.child, d.id, multiplyReferenced, requireCheap = false))
    }

  /**
   * `w` with every definition that gains nothing from being memoized inlined into its references:
   * one cheap enough to evaluate twice, and one referenced at most once anyway. This is the test
   * the main rewrite already applies before it hoists a definition into a project. With
   * `inlineCheapToDuplicate`, as for a higher-order function, a definition that is cheap to
   * duplicate (see `isCheapToDuplicate`) is inlined as well.
   *
   * Inlining matters beyond the per-entry bookkeeping it saves. A `With` is not foldable, so it
   * hides whatever it wraps from `ConstantFolding`, `PushFoldableIntoBranches`,
   * `SimplifyConditionals` and `ReplaceNullWithFalseInPredicate`, all of which run in later
   * batches. Dropping the `With` once nothing is left to memoize keeps
   * `CASE WHEN c THEN nullif(1, 1) END` folding as it did before this rule learned to leave one
   * behind.
   */
  private def inlineDefsThatGainNothing(w: With, inlineCheapToDuplicate: Boolean): Expression = {
    val multiplyReferenced = multiplyReferencedIds(w.child, w.defs)
    inlineDefs(w) { d =>
      canSubstitute(d.child, d.id, multiplyReferenced) ||
        (inlineCheapToDuplicate && isCheapToDuplicate(d.child))
    }
  }

  /**
   * Whether a definition in a lambda function is better substituted at each of its references than
   * kept in a `With`: like `x + 1`, it is deterministic, not `expensive` and calls no user-defined
   * function. Unlike a Scala or Python UDF, a Hive UDF or a DSv2 function, applied directly or
   * through its magic method, is not `expensive`. A kept definition is `Unevaluable`, which stops
   * `EliminateOuterJoin`, `canEvaluateWithinJoin` and `ConvertToLocalRelation` from rewriting plans
   * that hold one. A substituted one is evaluated at each reference reached, and the copies
   * compound where `With`s nest. Keep AES encryption memoized when it may generate a random IV
   * despite being marked deterministic.
   */
  private def isCheapToDuplicate(e: Expression): Boolean =
    e.deterministic && !e.expensive && !e.exists {
      case _: UserDefinedExpression => true
      case i: StaticInvoke => i.scalarFunction.isDefined || aesEncryptMayGenerateIv(i)
      case Invoke(Literal(_: ScalarFunction[_], _), _, _, _, _, _, _, _) => true
      case _ => false
    }

  /**
   * `ExpressionImplUtils.aesEncrypt` generates a random IV in CBC and GCM modes when the IV
   * argument is empty, even though `StaticInvoke` marks it deterministic. ECB never uses an IV,
   * and a non-empty IV skips generation; a null mode or IV short-circuits to null when
   * `propagateNull` is set.
   */
  private def aesEncryptMayGenerateIv(i: StaticInvoke): Boolean = {
    if (i.staticObject != classOf[ExpressionImplUtils] || i.functionName != "aesEncrypt") {
      return false
    }
    if (i.arguments.length != 6) return true
    val isEcbOrNullMode = evalSafeConstant(i.arguments(2)).exists {
      case null => i.propagateNull
      case mode: UTF8String => mode.toString.equalsIgnoreCase("ECB")
      case _ => false
    }
    if (isEcbOrNullMode) return false
    val hasExplicitIvOrNull = evalSafeConstant(i.arguments(4)).exists {
      case null => i.propagateNull
      case iv: Array[Byte] => iv.nonEmpty
      case _ => false
    }
    !hasExplicitIvOrNull
  }

  private def evalSafeConstant(e: Expression): Option[Any] = {
    if (e.foldable && !e.expensive && isSafeToDuplicate(e, Set.empty)) {
      try {
        Some(e.eval(EmptyRow))
      } catch {
        case NonFatal(_) => None
      }
    } else {
      None
    }
  }

  /** `w` with the definitions `toInline` selects substituted at their references. */
  private def inlineDefs(w: With)(toInline: CommonExpressionDef => Boolean): Expression = {
    val (inlined, toKeep) = w.defs.partition(toInline)
    if (inlined.isEmpty) {
      w
    } else {
      val refToExpr = inlined.map(d => d.id -> d.child).toMap
      val newChild = w.child.transformWithPruning(_.containsPattern(COMMON_EXPR_REF)) {
        // A ref of a definition kept here, or of an enclosing `With`, is left for its owner.
        case ref: CommonExpressionRef if refToExpr.contains(ref.id) => refToExpr(ref.id)
      }
      // `copy` rather than `withNewChildren`, which requires the child count to be unchanged. The
      // references of the kept definitions are carried over as they are. Discarding `w` here does
      // not make them unshared -- the same `With` reached from two parent positions is rewritten
      // once per position, and each copy keeps these reference objects -- which is safe because
      // `With.eval` binds on entry and restores on exit, so whichever copy is evaluating owns them
      // for the duration of its child.
      if (toKeep.isEmpty) newChild else w.copy(child = newChild, defs = toKeep)
    }
  }

  private def rewriteWithExprAndInputPlans(
      e: Expression,
      inputPlans: Seq[LogicalPlan],
      commonExprsPerChild: Array[mutable.ListBuffer[(Alias, Long)]],
      isNestedWith: Boolean = false): Expression = {
    if (!e.containsPattern(WITH_EXPRESSION)) return e
    e match {
      // A Variant canonicalization shares its input only within itself. Keep that scope: its
      // consumer may be a filtered aggregate or a lambda that evaluates it only for some rows.
      case canonicalized: KnownVariantCanonicalized => inlineWithsThatGainNothing(canonicalized)
      // A row value comparison reads its nondeterministic fields in place, where the comparison
      // reaches them (see `RowValueComparison`), and `object_append`, `object_delete` and
      // `object_pick` read their input where the call is evaluated (see
      // `RowValueReadInPlace.forInput`).
      case inPlace: RowValueReadInPlace => inlineWithsThatGainNothing(inPlace)

      case w: With if w.getTagValue(MemoizeSimpleCaseOperand.READ_IN_PLACE).isDefined =>
        inlineWithsThatGainNothing(w)
      // Do not handle nested With in one pass. Leave it to the next rule executor batch.
      case w: With if !isNestedWith =>
        // Rewrite nested With expressions first
        val child = rewriteWithExprAndInputPlans(
          w.child, inputPlans, commonExprsPerChild, isNestedWith = true)
        val defs = w.defs.map(rewriteWithExprAndInputPlans(
          _, inputPlans, commonExprsPerChild, isNestedWith = true))
        val refToExpr = mutable.HashMap.empty[CommonExpressionId, Expression]
        val multiplyReferenced = multiplyReferencedIds(child, defs)

        defs.zipWithIndex.foreach { case (CommonExpressionDef(child, id), index) =>
          if (id.canonicalized) {
            throw SparkException.internalError(
              "Cannot rewrite canonicalized Common expression definitions")
          }

          if (canSubstitute(child, id, multiplyReferenced)) {
            refToExpr(id) = child
          } else {
            val childPlanIndex = inputPlans.indexWhere(
              c => child.references.subsetOf(c.outputSet)
            )
            if (childPlanIndex == -1) {
              // When we cannot rewrite the common expressions, force to inline them so that the
              // query can still run. This can happen if the join condition contains `With` and
              // the common expression references columns from both join sides.
              // TODO: things can go wrong if the common expression is nondeterministic. We
              //       don't fix it for now to match the old buggy behavior when certain
              //       `RuntimeReplaceable` did not use the `With` expression.
              // TODO: we should calculate the ref count and also inline the common expression
              //       if it's ref count is 1.
              refToExpr(id) = child
            } else {
              val commonExprs = commonExprsPerChild(childPlanIndex)
              val existingCommonExpr = commonExprs.find(_._2 == id.id)
              if (existingCommonExpr.isDefined) {
                if (Utils.isTesting) {
                  assert(existingCommonExpr.get._1.child.semanticEquals(child))
                }
                refToExpr(id) = existingCommonExpr.get._1.toAttribute
              } else {
                val aliasName = if (SQLConf.get.getConf(SQLConf.USE_COMMON_EXPR_ID_FOR_ALIAS)) {
                  s"_common_expr_${id.id}"
                } else {
                  s"_common_expr_$index"
                }
                val alias = Alias(child, aliasName)()
                val fakeProj = Project(Seq(alias), inputPlans(childPlanIndex))
                if (PlanHelper.specialExpressionsInUnsupportedOperator(fakeProj).nonEmpty) {
                  // We have to inline the common expression if it cannot be put in a Project.
                  refToExpr(id) = child
                } else {
                  commonExprs.append((alias, id.id))
                  refToExpr(id) = alias.toAttribute
                }
              }
            }
          }
        }

        child.transformWithPruning(_.containsPattern(COMMON_EXPR_REF)) {
          // `child` may contain nested With and we only replace `CommonExpressionRef` that
          // references common expressions in the current `With`.
          case ref: CommonExpressionRef if refToExpr.contains(ref.id) =>
            if (ref.id.canonicalized) {
              throw SparkException.internalError(
                "Cannot rewrite canonicalized Common expression references")
            }
            refToExpr(ref.id)
        }

      case c: ConditionalExpression =>
        val newAlwaysEvaluatedInputs = c.alwaysEvaluatedInputs.map(
          rewriteWithExprAndInputPlans(
            _, inputPlans, commonExprsPerChild, isNestedWith))
        val newExpr = c.withNewAlwaysEvaluatedInputs(newAlwaysEvaluatedInputs)
        // A `With` in a conditional branch cannot go into a project, which is always evaluated
        // while the branch may not be. It stays where it is and memoizes its definition per entry
        // instead, but only the definitions that gain something from it.
        inlineWithsThatGainNothing(newExpr)

      // A lambda function may be evaluated any number of times, possibly none, and an argument not
      // in `alwaysEvaluatedArguments` may not be evaluated at all, so a definition in either cannot
      // go into a project. Only the always-evaluated arguments are rewritten as above. In the rest,
      // a `With` stays where it is, as in a conditional branch, and only the definitions that gain
      // something from memoizing and are not cheap to duplicate keep it.
      // TODO: a deterministic definition in a lambda function that reads none of that function's
      //       variables is evaluated each time the lambda function is, although its value is the
      //       same for the whole evaluation of the higher-order function. It could be memoized
      //       lazily around the higher-order function instead.
      case h: HigherOrderFunction =>
        h.mapChildren { c =>
          if (h.alwaysEvaluatedArguments.exists(_ eq c)) {
            // An always-evaluated argument is rewritten as above, and a definition left in it is
            // not duplicated here: the main rewrite hoists it where it can.
            inlineWithsThatGainNothing(
              rewriteWithExprAndInputPlans(c, inputPlans, commonExprsPerChild, isNestedWith))
          } else {
            inlineWithsThatGainNothing(c, inlineCheapToDuplicate = true)
          }
        }

      // `MergeRowsExec` evaluates an instruction only for the rows of its kind (matched, not
      // matched or not matched by source) that no earlier instruction of that kind took, and its
      // outputs only for the rows its condition selects. So a whole instruction is a conditional
      // branch: a project under `MergeRows` would evaluate a definition for every joined row, and
      // could fail the MERGE on a row that never selects the clause.
      case i: MergeRows.Instruction => inlineWithsThatGainNothing(i)

      case other => other.mapChildren(
        rewriteWithExprAndInputPlans(
          _, inputPlans, commonExprsPerChild, isNestedWith)
      )
    }
  }
}
