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

package org.apache.spark.sql.execution

import java.util.concurrent.{Future => JFuture}
import java.util.concurrent.TimeUnit._

import scala.collection.mutable
import scala.concurrent.ExecutionContext
import scala.concurrent.duration.Duration
import scala.reflect.ClassTag

import org.apache.spark.{InterruptibleIterator, SparkException, TaskContext}
import org.apache.spark.internal.LogKeys
import org.apache.spark.rdd.{EmptyRDD, PartitionwiseSampledRDD, RDD, SQLPartitioningAwareUnionRDD, UnionPartition, UnionRDD}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.BindReferences.bindReferences
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.optimizer.CollapseProject
import org.apache.spark.sql.catalyst.plans.logical.Sample
import org.apache.spark.sql.catalyst.plans.physical._
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.execution.aggregate.BaseAggregateExec
import org.apache.spark.sql.execution.joins.{ShuffledHashJoinExec, SortMergeAsOfJoinExec,
  SortMergeJoinExec}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.types.{LongType, StructType}
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.ThreadUtils
import org.apache.spark.util.random.{BernoulliCellSampler, PoissonSampler}

/** Physical plan for Project. */
case class ProjectExec(projectList: Seq[NamedExpression], child: SparkPlan)
  extends UnaryExecNode
    with CodegenSupport
    with SafeForKWayMerge
    with PartitioningPreservingUnaryExecNode
    with OrderPreservingUnaryExecNode {

  override def output: Seq[Attribute] = projectList.map(_.toAttribute)

  override def inputRDDs(): Seq[RDD[InternalRow]] = {
    child.asInstanceOf[CodegenSupport].inputRDDs()
  }

  protected override def doProduce(ctx: CodegenContext): String = {
    child.asInstanceOf[CodegenSupport].produce(ctx, this)
  }

  override def usedInputs: AttributeSet = {
    // only the attributes those are used at least twice should be evaluated before this plan,
    // otherwise we could defer the evaluation until output attribute is actually used.
    val usedExprIds = projectList.flatMap(_.collect {
      case a: Attribute => a.exprId
    })
    val usedMoreThanOnce = usedExprIds.groupBy(id => id).filter(_._2.size > 1).keySet
    references.filter(a => usedMoreThanOnce.contains(a.exprId))
  }

  override def doConsume(ctx: CodegenContext, input: Seq[ExprCode], row: ExprCode): String = {
    val exprs = bindReferences[Expression](projectList, child.output)
    val (subExprsCode, resultVars, localValInputs) = if (conf.subexpressionEliminationEnabled) {
      // subexpression elimination
      val subExprs = ctx.subexpressionEliminationForWholeStageCodegen(exprs)
      val genVars = ctx.withSubExprEliminationExprs(subExprs.states) {
        exprs.map(_.genCode(ctx))
      }
      (ctx.evaluateSubExprEliminationState(subExprs.states.values), genVars,
        subExprs.exprCodesNeedEvaluate)
    } else {
      ("", exprs.map(_.genCode(ctx)), Seq.empty)
    }

    // Evaluation of non-deterministic expressions can't be deferred.
    val nonDeterministicAttrs = projectList.filterNot(_.deterministic).map(_.toAttribute)
    s"""
       |// common sub-expressions
       |${evaluateVariables(localValInputs)}
       |$subExprsCode
       |${evaluateRequiredVariables(output, resultVars, AttributeSet(nonDeterministicAttrs))}
       |${consume(ctx, resultVars)}
     """.stripMargin
  }

  protected override def doExecute(): RDD[InternalRow] = {
    val evaluatorFactory = new ProjectEvaluatorFactory(projectList, child.output)
    if (conf.usePartitionEvaluator) {
      child.execute().mapPartitionsWithEvaluator(
        evaluatorFactory, preservesPartitionSizes = true
      )
    } else {
      child.execute().mapPartitionsWithIndexInternal(
        f = (index, iter) => {
          val evaluator = evaluatorFactory.createEvaluator()
          evaluator.eval(index, iter)
        }, preservesPartitionSizes = true
      )
    }
  }

  override protected def outputExpressions: Seq[NamedExpression] = projectList

  override protected def orderingExpressions: Seq[SortOrder] = child.outputOrdering

  override def verboseStringWithOperatorId(): String = {
    s"""
       |$formattedNodeName
       |${ExplainUtils.generateFieldString("Output", projectList)}
       |${ExplainUtils.generateFieldString("Input", child.output)}
       |""".stripMargin
  }

  override protected def withNewChildInternal(newChild: SparkPlan): ProjectExec =
    copy(child = newChild)
}

/**
 * The placement of the IsNotNull checks with `spark.sql.optimizer.evaluateNotNullChecksInOrder`
 * (SPARK-60329): for each of `notNullPreds`, whether it can be generated at its position in the
 * condition, and for each of `otherPreds`, whether the checks that precede it are generated
 * before it, see `GeneratePredicateHelper.notNullCheckPlacement`. Both are indexed by position.
 */
private[execution] case class NotNullCheckPlacement(
    atPosition: IndexedSeq[Boolean],
    movesChecks: IndexedSeq[Boolean])

/** A check or conjunct of a condition split by `GeneratePredicateHelper.splitNotNullPreds`. */
private[sql] sealed trait PredicateStep

private[sql] object PredicateStep {
  /** The IsNotNull check at `index` in `notNullPreds`. */
  case class NotNullCheck(index: Int) extends PredicateStep
  /** A synthetic IsNotNull check on `attr`, see `GeneratePredicateHelper.generatePredicateCode`. */
  case class SyntheticNotNullCheck(attr: Attribute) extends PredicateStep
  /** The conjunct at `index` in `otherPreds`. */
  case class Conjunct(index: Int) extends PredicateStep
}

/**
 * The checks that `GeneratePredicateHelper.generatePredicateCode` generates before one of the
 * other conjuncts, in their order: the checks written before it that it places there, see
 * `precedingNotNullChecks`, a check or None for each column of `conjunct.references` in the order
 * of that set, and the checks on expressions that it contains. The checks are indices in
 * `notNullPreds`, and `referenceChecks` holds a `NotNullCheck` or a `SyntheticNotNullCheck`.
 */
private[sql] case class ConjunctChecks(
    precedingChecks: Seq[Int],
    referenceChecks: Seq[Option[PredicateStep]],
    nestedChecks: Seq[Int])

/**
 * The order in which `GeneratePredicateHelper.generatePredicateCode` evaluates a condition split
 * by `splitNotNullPreds`: the checks before each of the other conjuncts, then the checks left,
 * by their indices in `notNullPreds`.
 */
private[sql] case class PredicateEvaluationOrder(
    conjuncts: Seq[ConjunctChecks],
    remainingChecks: Seq[Int]) {

  /** The checks and conjuncts in the order in which they are evaluated. */
  def steps: Seq[PredicateStep] = {
    conjuncts.zipWithIndex.flatMap { case (checks, k) =>
      checks.precedingChecks.map(PredicateStep.NotNullCheck) ++ checks.referenceChecks.flatten ++
        checks.nestedChecks.map(PredicateStep.NotNullCheck) :+ PredicateStep.Conjunct(k)
    } ++ remainingChecks.map(PredicateStep.NotNullCheck)
  }
}

trait GeneratePredicateHelper extends PredicateHelper {
  self: CodegenSupport =>

  protected def generatePredicateCode(
      ctx: CodegenContext,
      condition: Expression,
      inputAttrs: Seq[Attribute],
      inputExprCode: Seq[ExprCode]): String = {
    val (notNullPreds, otherPreds, precedingNotNulls) =
      splitNotNullPreds(condition, AttributeSet(inputAttrs))
    val nonNullAttrExprIds = notNullPreds.flatMap(_.references).distinct.map(_.exprId)
    val outputAttrs = outputWithNullability(inputAttrs, nonNullAttrExprIds)
    generatePredicateCode(
      ctx, inputAttrs, inputExprCode, notNullPreds, otherPreds,
      otherPreds.map(BindReferences.bindReference(_, outputAttrs)), precedingNotNulls,
      nonNullAttrExprIds)
  }

  /**
   * Splits `condition` into the `IsNotNull` checks on null-intolerant expressions over
   * `inputAttrs`, the other conjuncts, and for each of the other conjuncts the number of the
   * checks that precede it in `condition`. The conjuncts keep their order within each group, so
   * the checks before the k-th other conjunct are the first `precedingNotNulls(k)` checks.
   */
  protected def splitNotNullPreds(
      condition: Expression,
      inputAttrs: AttributeSet): (Seq[Expression], Seq[Expression], Seq[Int]) =
    GeneratePredicateHelper.splitNotNullPreds(condition, inputAttrs, ExpressionSet())

  /**
   * Whether evaluating `e` on a row can be observed other than through its value: it can raise
   * an error, is nondeterministic or may have side effects, such as a UDF. Such an expression
   * has to be evaluated on the rows, and in the order, that `And.eval` evaluates it on.
   */
  protected def mayRaise(e: Expression): Boolean = !ExprUtils.canEvaluateUnconditionally(e)

  /**
   * The columns of `inputAttrs` whose variables in `inputExprCode` are evaluated on demand, that
   * is, whose code is not empty. The aggregate `FILTER` clause passes the attributes of the
   * aggregation buffers before those of its input, with the variables of its input only, so the
   * variables are paired with the last attributes.
   */
  private def deferredInputs(
      inputAttrs: Seq[Attribute],
      inputExprCode: Seq[ExprCode]): AttributeSet = {
    assert(inputAttrs.length >= inputExprCode.length)
    AttributeSet(inputAttrs.takeRight(inputExprCode.length).zip(inputExprCode).collect {
      case (a, ev) if ev.code.nonEmpty => a
    })
  }

  /**
   * With `spark.sql.optimizer.evaluateNotNullChecksInOrder` (SPARK-60329), returns the placement of
   * `notNullPreds` before `otherPreds`, or None without the config or without a check. A check can
   * be generated at its position when it cannot raise itself and does not evaluate a computation
   * that can. A conjunct moves the checks that precede it when evaluating it can be observed: it
   * `mayRaise`, or evaluates a computation that can. `inputExprCode` must be the input variables of
   * the predicate before any code is generated for it: a variable whose code is not empty is
   * evaluated on demand, so a check or a conjunct on its column evaluates the expression that
   * computes it, see `deferredMayRaise`. Each column is judged once.
   */
  protected def notNullCheckPlacement(
      notNullPreds: Seq[Expression],
      otherPreds: Seq[Expression],
      inputAttrs: Seq[Attribute],
      inputExprCode: Seq[ExprCode]): Option[NotNullCheckPlacement] = {
    // Without a check to place, `precedingNotNullChecks` never reads the placement.
    if (conf.evaluateNotNullChecksInOrder && notNullPreds.nonEmpty) {
      val deferred = deferredInputs(inputAttrs, inputExprCode)
      val raisingDeferred = mutable.HashMap.empty[Attribute, Boolean]
      def computesRaising(e: Expression): Boolean = e.references.exists { a =>
        deferred.contains(a) && raisingDeferred.getOrElseUpdate(a, deferredMayRaise(a))
      }
      Some(GeneratePredicateHelper.notNullCheckPlacement(
        notNullPreds, otherPreds, mayRaise, computesRaising))
    } else {
      None
    }
  }

  /**
   * Whether the expression that computes the column `attr`, which this stage evaluates on
   * demand, can raise: a projection alias, or a result of an aggregate, possibly through an
   * operator that forwards the variables of its child, such as a filter, a sample or a limit.
   * A column read from the input of the stage, a scan, a columnar batch or an exchange, cannot,
   * except one that a batch scan checks under standard CHAR/VARCHAR semantics when it is read
   * (see `FileSourceScanExec.checksColumnarValues`). Any other operator is not looked into, and
   * its columns are taken to raise.
   */
  private def deferredMayRaise(attr: Attribute): Boolean = {
    def readsCheckedColumn(transition: ColumnarToRowExec, e: Expression): Boolean = {
      transition.fileScanInput.exists { scan =>
        scan.checksColumnarValues && e.references.exists(a =>
          scan.normalizedAttributeIds.contains(a.exprId))
      }
    }
    def resolve(plan: SparkPlan, e: Expression): Option[Expression] = plan match {
      case p: ProjectExec => resolve(p.child, replaceAlias(e, getAliasMap(p.projectList)))
      case f: FilterExec => resolve(f.child, e)
      case s: SampleExec => resolve(s.child, e)
      case l: BaseLimitExec => resolve(l.child, e)
      // The inputs of the result expressions, the grouping keys and the aggregation buffers, are
      // evaluated before them.
      case a: BaseAggregateExec => Some(replaceAlias(e, getAliasMap(a.resultExpressions)))
      case c: ColumnarToRowExec if readsCheckedColumn(c, e) => None
      case _: InputAdapter | _: ColumnarToRowExec | _: LeafExecNode => Some(e)
      case _ => None
    }
    self.children.headOption.flatMap(resolve(_, attr)).forall(mayRaise)
  }

  /**
   * Returns a fresh name for the flag that records a conjunct evaluated to NULL, or None if the
   * row is dropped at the first NULL conjunct (the legacy behavior), if none of `otherPreds`,
   * bound with the nullability they are generated with in `boundOtherPreds`, can be NULL, or if
   * neither a conjunct after the first one that can be NULL nor one of the `notNullPreds` checks
   * `mayRaise`: the evaluation after a NULL conjunct is then not observable, and the generated
   * code is the same as without the flag.
   *
   * A row is kept only when the whole condition is TRUE, so both FALSE and NULL drop it. Only
   * a FALSE conjunct decides the result of the AND on its own, though: after a NULL one, the
   * remaining conjuncts must still be evaluated, as in `And.eval`, so that an error they raise
   * on the row is raised (SPARK-60315). The flag drops the row once all of them are evaluated.
   */
  protected def nullConjunctFlag(
      ctx: CodegenContext,
      otherPreds: Seq[Expression],
      boundOtherPreds: Seq[Expression],
      notNullPreds: Seq[Expression]): Option[String] = {
    if (GeneratePredicateHelper.needsNullConjunctFlag(otherPreds, boundOtherPreds, notNullPreds,
        conf.legacyFilterShortCircuitOnNullConjunct, mayRaise)) {
      Some(ctx.freshName("nullConjunct"))
    } else {
      None
    }
  }

  /**
   * Generates the states of the common subexpressions `commonExprs` to eliminate, for
   * `generatePredicateCode`, with the code of the input columns hidden so no state carries a
   * column's code. Generating a state reads the columns it needs from `ctx.currentVars`,
   * taking their code into the state's own code (or, when the states are split into functions,
   * into `exprCodesNeedEvaluate`). If it took a column's code, `generatePredicateCode` could no
   * longer load the column itself: a conjunct before the first state that references the column
   * would read it undeclared, and two states reading the same column would declare it twice.
   *
   * So the states are generated with `ctx.currentVars` swapped for copies whose code is blank;
   * `input` keeps its code, and the states read only the columns' variables.
   * `exprCodesNeedEvaluate`, which only the split fills, is then empty, as asserted, and is not
   * emitted, unlike in `ProjectExec` and `ExpandExec`, which evaluate their states up front:
   * `generatePredicateCode` loads each column, and a split state takes the columns it reads as
   * parameters. Copies that keep the code would not do: kept inline, a state would declare a
   * column that `generatePredicateCode` declares too, and split, the column's code would reach
   * `exprCodesNeedEvaluate`. This hiding is the precondition `generatePredicateCode` documents
   * for `subExprStates`, done here so a caller need not repeat it.
   */
  protected def subExprStatesToEliminate(
      ctx: CodegenContext,
      commonExprs: Seq[Expression],
      input: Seq[ExprCode]): Map[ExpressionEquals, SubExprEliminationState] = {
    val savedVars = ctx.currentVars
    ctx.currentVars = input.map(_.copy(code = EmptyBlock)).toIndexedSeq
    try {
      val subExprs = ctx.commonSubexpressionEliminationForWholeStageCodegen(commonExprs)
      assert(subExprs.exprCodesNeedEvaluate.isEmpty,
        "the states must not carry the code of an input column, see subExprStatesToEliminate")
      subExprs.states
    } finally {
      ctx.currentVars = savedVars
    }
  }

  /**
   * Generates the check that drops the row when the conjunct evaluated into `ev` is FALSE, or
   * when it is NULL and `nullFlag` is None. With `nullFlag`, a NULL conjunct sets the flag.
   */
  protected def conjunctCheck(ev: ExprCode, nullable: Boolean, nullFlag: Option[String]): String = {
    (nullable, nullFlag) match {
      case (false, _) => s"if (!${ev.value}) continue;"
      case (true, None) => s"if (${ev.isNull} || !${ev.value}) continue;"
      case (true, Some(flag)) =>
        s"if (${ev.isNull}) { $flag = true; } else if (!${ev.value}) continue;"
    }
  }

  /** Wraps the checks of all conjuncts in `code` with the declaration and test of `nullFlag`. */
  protected def withNullConjunctFlag(code: String, nullFlag: Option[String]): String = {
    nullFlag match {
      case Some(flag) =>
        s"""
           |boolean $flag = false;
           |$code
           |if ($flag) continue;
         """.stripMargin
      case None => code
    }
  }

  /**
   * Generates the code that jumps out of the enclosing loop body, with `continue`, unless every
   * conjunct of a condition, split by `splitNotNullPreds`, is TRUE on the row, in the order of
   * `GeneratePredicateHelper.evaluationOrder`, the only place that decides the order in which the
   * conjuncts and the IsNotNull checks are evaluated.
   *
   * The caller binds `otherPreds` against the output with the checked columns, those of
   * `nonNullAttrExprIds`, tightened to non-nullable, in `boundOtherPreds`. `subExprStates` holds
   * the states of the common subexpressions to eliminate from `boundOtherPreds`, if any. The
   * caller must have generated them with the code of the input columns hidden (see
   * `subExprStatesToEliminate`), so no state carries a column's code; this code then loads each
   * column itself, before the first check or conjunct that reads it, and a state after the loads
   * of the first conjunct that always evaluates it (4).
   *
   * The conjuncts are generated one by one, loading a column only when it is needed, so that a
   * FALSE conjunct skips the rest. This is very perf sensitive. The invariants:
   *  1. Before a conjunct, the check on each column it references is generated, as the conjunct
   *     is bound with the column non-nullable. A column that only a check on an expression over
   *     it covers gets a synthetic check instead, so that the expression, which may be expensive
   *     or raise an error, is not evaluated on a row that an earlier conjunct drops.
   *  2. A check on an expression that a conjunct contains is generated before the conjunct when
   *     the expression cannot raise (SPARK-51356), or when it is written before the conjunct,
   *     together with the checks before it, see `precedingNotNullChecks` (SPARK-60377).
   *     Otherwise, the check is left to (6), as in (1).
   *  3. With the NULL-conjunct flag, once a conjunct that can be NULL is generated, the checks
   *     are evaluated in the order of the condition, as `And.eval` does (SPARK-60315): the ones
   *     written before a conjunct go before it, see `precedingNotNullChecks`, and (2) does not
   *     move a check written after it.
   *  4. A common subexpression is evaluated right before the first conjunct that always
   *     evaluates it, see `CodegenContext.firstReferencingExpression`, so not on a row that an
   *     earlier conjunct drops, and after the checks of that conjunct: its state is computed with
   *     the checked columns non-nullable, and would otherwise hold the NULL of such a column,
   *     which the code reading the state does not expect. A conjunct reads only the states
   *     evaluated before it, and evaluates its other occurrences itself, such as one in a branch
   *     of its CASE WHEN, so that it does not raise an error there on a row where the branch is
   *     not taken (SPARK-60774).
   *  5. The checks are bound with the nullability the child produced, unlike the states, so they
   *     are generated without the states.
   *  6. The checks left are generated after all the conjuncts.
   *  7. With `spark.sql.optimizer.evaluateNotNullChecksInOrder`, the checks written before a
   *     conjunct whose evaluation is observable go before it when they cannot raise, see
   *     `precedingNotNullChecks` (SPARK-60329). `inputExprCode` must then be the input
   *     variables before any code is generated for them, see `notNullCheckPlacement`.
   */
  protected def generatePredicateCode(
      ctx: CodegenContext,
      inputAttrs: Seq[Attribute],
      inputExprCode: Seq[ExprCode],
      notNullPreds: Seq[Expression],
      otherPreds: Seq[Expression],
      boundOtherPreds: Seq[Expression],
      precedingNotNulls: Seq[Int],
      nonNullAttrExprIds: Seq[ExprId],
      subExprStates: Map[ExpressionEquals, SubExprEliminationState] = Map.empty): String = {
    // The IsNotNull checks are never NULL, so only `otherPreds` can need the flag.
    val nullFlag = nullConjunctFlag(ctx, otherPreds, boundOtherPreds, notNullPreds)
    val placement = notNullCheckPlacement(notNullPreds, otherPreds, inputAttrs, inputExprCode)

    // The states by the index of the first conjunct that always evaluates them. Evaluating a
    // state evaluates the states it depends on first and clears the code of each, so a state
    // that an earlier conjunct evaluated is not evaluated again.
    val subExprsByFirstUse: Map[Int, Seq[ExpressionEquals]] =
      subExprStates.keys.toSeq.groupBy(ctx.firstReferencingExpression(boundOtherPreds, _))
    // The subexpressions whose states are evaluated before a conjunct: those of the conjunct
    // itself and of the earlier ones, and the subexpressions they contain, whose states they
    // evaluate first.
    val evaluatedSubExprs = mutable.HashSet.empty[ExpressionEquals]
    // Marks `subExpr` and, recursively, the subexpressions whose states its state evaluates first:
    // those its expression contains, as `commonSubexpressionEliminationForWholeStageCodegen` finds
    // the children of a state, so the closure is the one `evaluateSubExprEliminationState` walks.
    // One hop is not enough: a state can hold the state of a subexpression through a copy of it
    // that lacks a subexpression the latter holds, e.g. `(a + c) + b` for `(a + b) + c` under the
    // canonicalization of a commutative operator.
    def markEvaluated(subExpr: ExpressionEquals): Unit = {
      if (evaluatedSubExprs.add(subExpr)) {
        subExprStates.keys.foreach { dep =>
          if (dep != subExpr && subExpr.e.exists(e => ExpressionEquals(e) == dep)) {
            markEvaluated(dep)
          }
        }
      }
    }

    /** Generates code with `states` as the common subexpressions that it reads. */
    def withSubExprStates(states: Map[ExpressionEquals, SubExprEliminationState])(
        gen: => String): String = {
      if (subExprStates.isEmpty) {
        // No subexpression is eliminated here: leave the context as the caller set it.
        gen
      } else {
        var code: String = null
        ctx.withSubExprEliminationExprs(states) {
          code = gen
          Seq.empty
        }
        code
      }
    }

    /**
     * Generates code for `c`, given as `bound` after binding against the attributes whose
     * nullability it is generated with, after `subExprsCode`, the code of the states it is the
     * first to always evaluate. A NULL value sets `flag`, or drops the row if None.
     */
    def genPredicate(
        c: Expression,
        bound: Expression,
        flag: Option[String],
        subExprsCode: String = ""): String = {
      val evaluated =
        evaluateRequiredVariables(inputAttrs, inputExprCode, c.references) + subExprsCode

      // Generate the code for the predicate.
      val ev = ExpressionCanonicalizer.execute(bound).genCode(ctx)

      s"""
         |$evaluated
         |${ev.code}
         |${conjunctCheck(ev, bound.nullable, flag)}
       """.stripMargin
    }

    /**
     * Generates an IsNotNull check with the nullability the child produced, and so without the
     * states, see (5). The check is never NULL, and must drop the row before the conjuncts and
     * the states bound with its column non-nullable, so it does not get the flag.
     */
    def genNotNull(c: Expression): String = withSubExprStates(Map.empty) {
      genPredicate(c, BindReferences.bindReference(c, inputAttrs), None)
    }

    // TODO: revisit this. We can consider reordering predicates as well.
    val order = GeneratePredicateHelper.evaluationOrder(notNullPreds, otherPreds,
      boundOtherPreds, precedingNotNulls, nonNullAttrExprIds, placement, nullFlag.isDefined,
      mayRaise)
    def genChecks(indices: Seq[Int]): String =
      indices.map(idx => genNotNull(notNullPreds(idx))).mkString("\n").trim
    val generated = otherPreds.zip(boundOtherPreds).zip(order.conjuncts).zipWithIndex.map {
      case (((c, bound), checks), k) =>
        val precedingChecks = genChecks(checks.precedingChecks)
        val nullChecks = checks.referenceChecks.map {
          // Use the child's output. The nullability is what the child produced.
          case Some(PredicateStep.NotNullCheck(idx)) => genNotNull(notNullPreds(idx))
          case Some(PredicateStep.SyntheticNotNullCheck(r)) => genNotNull(IsNotNull(r))
          case _ => ""
        }.mkString("\n").trim
        val nestedNullChecks = genChecks(checks.nestedChecks)

        val firstUses = subExprsByFirstUse.getOrElse(k, Nil)
        val subExprsCode = if (firstUses.isEmpty) "" else {
          ctx.evaluateSubExprEliminationState(firstUses.map(subExprStates)) + "\n"
        }
        firstUses.foreach(markEvaluated)

        // Here we use *this* operator's output with this output's nullability since we already
        // enforced them with the IsNotNull checks above.
        val predicate = withSubExprStates(subExprStates.filter(s => evaluatedSubExprs(s._1))) {
          genPredicate(c, bound, nullFlag, subExprsCode)
        }
        s"""
           |$precedingChecks
           |$nullChecks
           |$nestedNullChecks
           |$predicate
         """.stripMargin.trim
    }.mkString("\n")

    // A check on an expression is also left here when its columns got synthetic checks: those
    // only make the tightened binding safe, and the expression itself can still be NULL.
    val remaining = order.remainingChecks.toSet
    val nullChecks = notNullPreds.zipWithIndex.map { case (c, idx) =>
      if (remaining.contains(idx)) {
        genNotNull(c)
      } else {
        ""
      }
    }.mkString("\n")

    withNullConjunctFlag(
      s"""
         |$generated
         |$nullChecks
       """.stripMargin,
      nullFlag)
  }
}

/** A filter predicate and whether it can be NULL at its position in the evaluation order. */
private[sql] case class FilterStep(predicate: Expression, canBeNull: Boolean)

/**
 * The checks and conjuncts of a filter in evaluation order. If `nullDropsRow`, a NULL step drops
 * the row without evaluating later steps. Otherwise, a NULL result drops the row at the end.
 */
private[sql] case class FilterEvaluation(
    steps: Seq[FilterStep],
    nullDropsRow: Boolean)

private[sql] object GeneratePredicateHelper extends PredicateHelper {

  /**
   * See `GeneratePredicateHelper.splitNotNullPreds` of the trait. The null checks of
   * `conjunctNullChecks` stay among the other conjuncts.
   */
  def splitNotNullPreds(
      condition: Expression,
      inputAttrs: AttributeSet,
      conjunctNullChecks: ExpressionSet): (Seq[Expression], Seq[Expression], Seq[Int]) = {
    val notNullPreds = mutable.ArrayBuffer.empty[Expression]
    val otherPreds = mutable.ArrayBuffer.empty[Expression]
    val precedingNotNulls = mutable.ArrayBuffer.empty[Int]
    splitConjunctivePredicates(condition).foreach {
      case p @ IsNotNull(a) if isNullIntolerant(a) && a.references.subsetOf(inputAttrs) &&
          !conjunctNullChecks.contains(p) =>
        notNullPreds += p
      case p =>
        otherPreds += p
        precedingNotNulls += notNullPreds.length
    }
    (notNullPreds.toSeq, otherPreds.toSeq, precedingNotNulls.toSeq)
  }

  /**
   * The placement of `notNullPreds` before `otherPreds` with
   * `spark.sql.optimizer.evaluateNotNullChecksInOrder`, see `notNullCheckPlacement` of the trait,
   * where `computesRaising` tells whether an expression evaluates a computation that can raise.
   */
  def notNullCheckPlacement(
      notNullPreds: Seq[Expression],
      otherPreds: Seq[Expression],
      mayRaise: Expression => Boolean,
      computesRaising: Expression => Boolean): NotNullCheckPlacement = {
    NotNullCheckPlacement(
      notNullPreds.map(p => !mayRaise(p) && !computesRaising(p)).toIndexedSeq,
      otherPreds.map(c => mayRaise(c) || computesRaising(c)).toIndexedSeq)
  }

  /** Whether the condition needs the NULL-conjunct flag, see `nullConjunctFlag` of the trait. */
  def needsNullConjunctFlag(
      otherPreds: Seq[Expression],
      boundOtherPreds: Seq[Expression],
      notNullPreds: Seq[Expression],
      legacyShortCircuit: Boolean,
      mayRaise: Expression => Boolean): Boolean = {
    val firstNullable = boundOtherPreds.indexWhere(_.nullable)
    !(legacyShortCircuit || firstNullable == -1 ||
      !(otherPreds.drop(firstNullable + 1).exists(mayRaise) || notNullPreds.exists(mayRaise)))
  }

  /**
   * Returns the checks of `notNullPreds` that precede the k-th other conjunct `conjunct` in the
   * condition, are not generated yet, and are to be generated before it, and marks them
   * generated. The checks are otherwise generated lazily, before the first conjunct that
   * references their column, or after all conjuncts, so that a column is not loaded until a
   * conjunct needs it. `And.eval` evaluates the condition in its order instead, so a check is
   * generated at its position when the difference is observable:
   *
   *  - With `spark.sql.optimizer.evaluateNotNullChecksInOrder`, before a conjunct that
   *    `placement` moves the checks before, the pending checks that it allows at their position,
   *    see `notNullCheckPlacement` (SPARK-60329). Such a check only drops a row before an error
   *    the conjunct raises on it, as `And.eval` does. With the config,
   *    `InferFiltersFromConstraints` places an inferred check just before the first conjunct at
   *    which the conjuncts so far imply it, so it does not load its column any earlier. A check
   *    that is not allowed at its position keeps the lazy placement, so on a row on which it
   *    raises, a check after it can drop the row first, where `And.eval` raises the error of the
   *    earlier check. Codegen then raises less than `And.eval`, as it does when a later conjunct
   *    drops such a row.
   *  - With the NULL-conjunct flag, a NULL conjunct no longer drops the row, so the conjuncts
   *    after it are evaluated in the order of the condition: a FALSE IsNotNull check drops the
   *    row before an error a later conjunct raises on it (SPARK-60315). Once a conjunct that can
   *    be NULL has been generated (`afterNullable`), all the pending checks before a conjunct
   *    are generated when it or one of them `mayRaise`. The conjuncts before the first one that
   *    can be NULL are never reached after a NULL conjunct, so the checks before them keep the
   *    lazy placement.
   *  - Before a conjunct that contains the expression of a check on an expression that can raise,
   *    the check and the pending checks before it, when it is written before the conjunct
   *    (SPARK-60377). `And.eval` evaluates the check before the conjunct, so that the conjunct
   *    does not raise an error on a row that the check drops, as in
   *    `a[i] IS NOT NULL AND coalesce(a[i], cast(s AS INT)) > 0`. The checks before it are
   *    generated with it, in their order, so that it is not evaluated, and does not raise, on a
   *    row that one of them drops. A check that can raise among them is then evaluated before
   *    the conjunct too, as with `And.eval`. A check written after the conjunct keeps the lazy
   *    placement, so that it does not raise an error on a row that the conjunct drops.
   *
   * The exception to the order is a check on a column, or on an expression over the column, that
   * a later conjunct references: the check on the column is generated before the first such
   * conjunct even when it is written after it, since the conjunct is bound with the column
   * non-nullable, and so before the conjuncts between that one and its own position. The check
   * is never NULL, so it only drops a row that `And.eval` drops too, unless one of these
   * conjuncts raises an error on the row first. Also, the first conjunct that can be NULL keeps
   * before it the checks on the expressions it contains that cannot raise (SPARK-51356), and
   * those generated here.
   */
  private def precedingNotNullChecks(
      notNullPreds: Seq[Expression],
      precedingNotNulls: Seq[Int],
      placement: Option[NotNullCheckPlacement],
      k: Int,
      conjunct: Expression,
      afterNullable: Boolean,
      generated: Array[Boolean],
      mayRaise: Expression => Boolean): Seq[Int] = {
    lazy val pending = notNullPreds.take(precedingNotNulls(k)).zipWithIndex.filterNot {
      case (_, idx) => generated(idx)
    }
    // Without the config, only the NULL-conjunct flag moves the checks, and with it, only a
    // conjunct that `placement` moves the checks before. `pending` is built only then.
    val positioned = if ((!afterNullable && !placement.exists(_.movesChecks(k))) ||
        pending.isEmpty) {
      Nil
    } else if (afterNullable && (mayRaise(conjunct) || pending.exists(p => mayRaise(p._1)))) {
      pending
    } else if (placement.exists(_.movesChecks(k))) {
      pending.filter { case (_, idx) => placement.get.atPosition(idx) }
    } else {
      Nil
    }
    // The last pending check on an expression that can raise and that the conjunct contains. It
    // is generated with the pending checks before it, and `positioned` keeps those after it.
    // After a NULL conjunct, all the pending checks are generated when one of them can raise.
    val lastRequired = if (afterNullable) -1 else {
      notNullPreds.take(precedingNotNulls(k)).zipWithIndex.collect {
        case (IsNotNull(n), idx) if !generated(idx) && !n.isInstanceOf[Attribute] &&
            mayRaise(n) && conjunct.exists(_.semanticEquals(n)) => idx
      }.lastOption.getOrElse(-1)
    }
    val toGenerate = if (lastRequired < 0) {
      positioned
    } else {
      val positionedIndices = positioned.map(_._2).toSet
      pending.filter { case (_, idx) =>
        idx <= lastRequired || positionedIndices.contains(idx)
      }
    }
    toGenerate.map { case (_, idx) =>
      generated(idx) = true
      idx
    }
  }

  /**
   * The order in which `generatePredicateCode` of the trait evaluates a condition split by
   * `splitNotNullPreds`, with the arguments it takes and the placement and the NULL-conjunct flag
   * it decides. It decides nothing else about the order, so a planner can read it.
   */
  def evaluationOrder(
      notNullPreds: Seq[Expression],
      otherPreds: Seq[Expression],
      boundOtherPreds: Seq[Expression],
      precedingNotNulls: Seq[Int],
      nonNullAttrExprIds: Seq[ExprId],
      placement: Option[NotNullCheckPlacement],
      nullConjunctFlag: Boolean,
      mayRaise: Expression => Boolean): PredicateEvaluationOrder = {
    val generated = new Array[Boolean](notNullPreds.length)
    val extraIsNotNullAttrs = mutable.Set[Attribute]()
    var nullableSeen = false
    val conjuncts = otherPreds.zip(boundOtherPreds).zipWithIndex.map { case ((c, bound), k) =>
      val afterNullable = nullConjunctFlag && nullableSeen
      val preceding = precedingNotNullChecks(notNullPreds, precedingNotNulls, placement, k, c,
        afterNullable, generated, mayRaise)
      // The column of a check generated here needs no synthetic check below.
      extraIsNotNullAttrs ++= preceding.map(notNullPreds).collect {
        case IsNotNull(a: Attribute) => a
      }
      nullableSeen ||= bound.nullable

      // Iterate the set rather than calling `toSeq`, which sorts by name, so the checks follow the
      // order in which the conjunct mentions its columns, as `generatePredicateCode` has always
      // emitted them. `toList` forces the map here, since each step marks the checks it generates.
      val referenceChecks = c.references.iterator.map { r =>
        val idx = notNullPreds.indexWhere {
          case IsNotNull(n) => n.semanticEquals(r)
          case _ => false
        }
        if (idx != -1 && !generated(idx)) {
          generated(idx) = true
          Some(PredicateStep.NotNullCheck(idx))
        } else if ((idx == -1 || !afterNullable) && nonNullAttrExprIds.contains(r.exprId) &&
            !extraIsNotNullAttrs.contains(r)) {
          // A synthetic check for a column covered only by a check on an expression, or, before
          // the flag applies, for a column whose check was generated before an earlier predicate.
          // A check that `precedingNotNullChecks` generated, after a predicate that can be NULL or
          // with `spark.sql.optimizer.evaluateNotNullChecksInOrder`, already covers the column.
          extraIsNotNullAttrs += r
          Some(PredicateStep.SyntheticNotNullCheck(r))
        } else {
          None
        }
      }.toList

      // A check on an expression that the predicate contains is generated before the predicate
      // when the expression cannot raise, such as a struct field (SPARK-51356). Such a check
      // only drops a row earlier, and the columns it reads are loaded before the predicate
      // anyway. A check on an expression that can raise is generated above, with the checks
      // before it, when it is written before the predicate, see `precedingNotNullChecks`, and is
      // otherwise left to the remaining checks, so that it does not raise an error on a row that
      // a conjunct drops (SPARK-60377), see (1) of `generatePredicateCode`.
      // After a predicate that can be NULL, the checks written before this one are generated
      // above when one of them or the predicate can raise, and a check written after it is left
      // to the remaining checks, as `And.eval` evaluates it after the predicate. The columns of
      // the expression are covered by the checks above.
      val nestedChecks = if (afterNullable) Nil else notNullPreds.zipWithIndex.collect {
        case (IsNotNull(n), idx)
            if !generated(idx) && !n.isInstanceOf[Attribute] && !mayRaise(n) &&
              c.exists(_.semanticEquals(n)) =>
          generated(idx) = true
          idx
      }
      ConjunctChecks(preceding, referenceChecks, nestedChecks)
    }
    PredicateEvaluationOrder(conjuncts, notNullPreds.indices.filterNot(idx => generated(idx)))
  }

  /**
   * The checks and conjuncts of `condition` in the order in which a `FilterExec` over a child
   * with the output `inputAttrs` evaluates them, for a planner that evaluates a prefix of them
   * ahead of the filter. When the filter is whole-stage compiled (`compiled`), the order is
   * `evaluationOrder`, with the columns of the child read from its input, which cannot raise.
   * Otherwise the filter evaluates `condition` in its order, as `And.eval` does. `mayRaise` judges
   * the conjuncts as `GeneratePredicateHelper.mayRaise` of the trait does, unless the planner
   * models a computation that the conjuncts do not hold, such as one it moves into the child.
   * Likewise, the compiled order evaluates the null checks of `conjunctNullChecks` as conjuncts,
   * at their position, as it does a null check on an expression that is not null-intolerant,
   * such as one that the planner moves into the child.
   */
  def filterEvaluation(
      condition: Expression,
      inputAttrs: Seq[Attribute],
      compiled: Boolean,
      conf: SQLConf,
      mayRaise: Expression => Boolean,
      conjunctNullChecks: ExpressionSet = ExpressionSet()): FilterEvaluation = {
    if (!compiled) {
      val conjuncts = splitConjunctivePredicates(condition)
      return FilterEvaluation(conjuncts.map(c => FilterStep(c, c.nullable)), nullDropsRow = false)
    }
    val (notNullPreds, otherPreds, precedingNotNulls) =
      splitNotNullPreds(condition, AttributeSet(inputAttrs), conjunctNullChecks)
    val nonNullAttrExprIds = notNullPreds.flatMap(_.references).distinct.map(_.exprId)
    val output = outputWithNullability(inputAttrs, nonNullAttrExprIds)
    val boundOtherPreds = otherPreds.map(BindReferences.bindReference(_, output))
    val placement = if (conf.evaluateNotNullChecksInOrder && notNullPreds.nonEmpty) {
      Some(notNullCheckPlacement(notNullPreds, otherPreds, mayRaise, _ => false))
    } else {
      None
    }
    val nullFlag = needsNullConjunctFlag(otherPreds, boundOtherPreds, notNullPreds,
      conf.legacyFilterShortCircuitOnNullConjunct, mayRaise)
    val order = evaluationOrder(notNullPreds, otherPreds, boundOtherPreds, precedingNotNulls,
      nonNullAttrExprIds, placement, nullFlag, mayRaise)
    FilterEvaluation(order.steps.map {
      case PredicateStep.NotNullCheck(idx) => FilterStep(notNullPreds(idx), canBeNull = false)
      case PredicateStep.SyntheticNotNullCheck(attr) =>
        FilterStep(IsNotNull(attr), canBeNull = false)
      case PredicateStep.Conjunct(k) => FilterStep(otherPreds(k), boundOtherPreds(k).nullable)
    }, nullDropsRow = !nullFlag)
  }
}

/** Physical plan for Filter. */
case class FilterExec(condition: Expression, child: SparkPlan)
  extends UnaryExecNode with CodegenSupport with GeneratePredicateHelper with SafeForKWayMerge {

  // Split out all the IsNotNulls from condition, keeping how many of them precede each of the
  // other conjuncts.
  private val (notNullPreds, otherPreds, precedingNotNulls) =
    splitNotNullPreds(condition, child.outputSet)

  // The columns that will filtered out by `IsNotNull` could be considered as not nullable.
  private val notNullAttributes = notNullPreds.flatMap(_.references).distinct.map(_.exprId)

  // `otherPreds` bound against this operator's `output`, shared by the CSE gate in `doConsume`
  // and `generatePredicateCode`. Codegen-only derived state, so `@transient`: it is computed on
  // the driver during code generation and never accessed on executors.
  @transient private lazy val boundOtherPreds: Seq[Expression] =
    otherPreds.map(BindReferences.bindReference(_, output))

  // CSE analysis of `boundOtherPreds`, built once and reused. `doConsume` consults it to decide
  // whether any common subexpression is worth eliminating; when one is, the same analysis
  // provides the subexpressions to eliminate rather than being rebuilt. `@transient`
  // because `EquivalentExpressions` is not serializable (and this is driver-only codegen state).
  @transient private lazy val otherPredsEquivalentExpressions: EquivalentExpressions = {
    val equivalentExpressions = new EquivalentExpressions
    boundOtherPreds.foreach(equivalentExpressions.addExprTree(_))
    equivalentExpressions
  }

  // Mark this as empty. We'll evaluate the input during doConsume(). We don't want to evaluate
  // all the variables at the beginning to take advantage of short circuiting.
  override def usedInputs: AttributeSet = AttributeSet.empty

  override def output: Seq[Attribute] = outputWithNullability(child.output, notNullAttributes)

  override lazy val metrics = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"))

  override def inputRDDs(): Seq[RDD[InternalRow]] = {
    // FileSourceStrategy puts this filter directly above a row scan that normalizes CHAR/VARCHAR,
    // which keeps separate guards for a compiled and an interpreted filter when the two differ.
    // Whole-stage codegen asks for these inputs only once the stage's code compiled and passed
    // the method-size check, so the compiled guards are taken here, see
    // `FileSourceScanExec.compiledFilterInput`.
    FileSourceScanExec.compiledFilterInput(child) match {
      case Some(input) => Seq(input)
      case None => child.asInstanceOf[CodegenSupport].inputRDDs()
    }
  }

  protected override def doProduce(ctx: CodegenContext): String = {
    child.asInstanceOf[CodegenSupport].produce(ctx, this)
  }

  override def doConsume(ctx: CodegenContext, input: Seq[ExprCode], row: ExprCode): String = {
    val numOutput = metricTerm(ctx, "numOutputRows")

    // Eliminate the common subexpressions of `otherPreds` only when one of them is not cheap,
    // per `CollapseProject.isCheap`. Kept inline, a state computes the repeated expression once,
    // before the first conjunct that always evaluates it, instead of at each occurrence, so it adds
    // no local variable, but when the code of the states together exceeds `methodSplitThreshold`
    // and the parameters of each fit in a Java method, each common subexpression becomes a
    // method with up to two mutable fields, which is known only once the states are generated,
    // after this gate. Sharing a cheap subexpression, such as the struct field of
    // `s.x > 5 AND s.x < 100`, does not pay for that, since computing it again is a slot read.
    // A column that conjuncts share is never a common subexpression, as `EquivalentExpressions`
    // skips leaf expressions. `subexpressionElimination.filterExec.enabled` turns this off
    // independently of subexpression elimination elsewhere.
    // Only the common subexpressions that `conjunctSubexpressionsToEliminate` keeps are eliminated
    // and count here: e.g., one that no conjunct always evaluates is evaluated where it occurs
    // (SPARK-60774).
    lazy val commonExprs = ctx.conjunctSubexpressionsToEliminate(
      boundOtherPreds, otherPredsEquivalentExpressions.getCommonSubexpressions)
    val eliminateSubExprs = conf.subexpressionEliminationEnabled &&
      conf.subexpressionEliminationFilterExecEnabled && otherPreds.nonEmpty &&
      commonExprs.exists(!CollapseProject.isCheap(_))

    val subExprStates = if (eliminateSubExprs) {
      subExprStatesToEliminate(ctx, commonExprs, input)
    } else {
      Map.empty[ExpressionEquals, SubExprEliminationState]
    }

    val predicateCode = generatePredicateCode(
      ctx, child.output, input, notNullPreds, otherPreds, boundOtherPreds, precedingNotNulls,
      notNullAttributes, subExprStates)

    // Reset the isNull to false for the not-null columns, then the followed operators could
    // generate better code (remove dead branches).
    val resultVars = input.zipWithIndex.map { case (ev, i) =>
      if (notNullAttributes.contains(child.output(i).exprId)) {
        ev.isNull = FalseLiteral
      }
      ev
    }

    // Note: wrap in "do { } while (false);", so the generated checks can jump out with "continue;"
    s"""
       |do {
       |  $predicateCode
       |  $numOutput.add(1);
       |  ${consume(ctx, resultVars)}
       |} while (false);
     """.stripMargin
  }

  protected override def doExecute(): RDD[InternalRow] = {
    val numOutputRows = longMetric("numOutputRows")
    val evaluatorFactory = new FilterEvaluatorFactory(condition, child.output, numOutputRows)
    // The interpreted filter runs on the batch rows of the normalizing scan below before they are
    // copied, so a row it rejects has only the CHAR/VARCHAR values the filter reads normalized or
    // checked, and only the rows it keeps are copied with all their columns, see
    // `ColumnarToRowExec.executeWithFilter`. The transition is the child of this filter under
    // NO_CODEGEN or after a compiled stage falls back at run time. When whole-stage codegen leaves
    // out only this filter, the transition sits in a stage of its own, which this skips, so that
    // stage reports no pipeline time.
    child match {
      case transition: ColumnarToRowExec if transition.hasNormalizedFileInput =>
        transition.executeWithFilter(evaluatorFactory)
      case WholeStageCodegenExec(transition: ColumnarToRowExec)
          if transition.hasNormalizedFileInput =>
        transition.executeWithFilter(evaluatorFactory)
      case _ if conf.usePartitionEvaluator =>
        child.execute().mapPartitionsWithEvaluator(evaluatorFactory)
      case _ =>
        child.execute().mapPartitionsWithIndexInternal { (index, iter) =>
          val evaluator = evaluatorFactory.createEvaluator()
          evaluator.eval(index, iter)
        }
    }
  }

  override def outputOrdering: Seq[SortOrder] = child.outputOrdering

  override def outputPartitioning: Partitioning = child.outputPartitioning

  override def verboseStringWithOperatorId(): String = {
    s"""
       |$formattedNodeName
       |${ExplainUtils.generateFieldString("Input", child.output)}
       |Condition : ${condition}
       |""".stripMargin
  }

  override protected def withNewChildInternal(newChild: SparkPlan): FilterExec =
    copy(child = newChild)
}

/**
 * Physical plan for sampling the dataset.
 *
 * @param lowerBound Lower-bound of the sampling probability (usually 0.0)
 * @param upperBound Upper-bound of the sampling probability. The expected fraction sampled
 *                   will be ub - lb.
 * @param withReplacement Whether to sample with replacement.
 * @param seed the random seed
 * @param child the SparkPlan
 */
case class SampleExec(
    lowerBound: Double,
    upperBound: Double,
    withReplacement: Boolean,
    seed: Option[Long],
    child: SparkPlan) extends UnaryExecNode with CodegenSupport {

  val resolvedSeed: Long = Sample.resolveSeed(seed)

  override def output: Seq[Attribute] = child.output

  override def outputPartitioning: Partitioning = child.outputPartitioning

  override lazy val metrics = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"))

  protected override def doExecute(): RDD[InternalRow] = {
    val numOutputRows = longMetric("numOutputRows")
    val sampled = if (withReplacement) {
      // Disable gap sampling since the gap sampling method buffers two rows internally,
      // requiring us to copy the row, which is more expensive than the random number generator.
      new PartitionwiseSampledRDD[InternalRow, InternalRow](
        child.execute(),
        new PoissonSampler[InternalRow](upperBound - lowerBound, useGapSamplingIfPossible = false),
        preservesPartitioning = true,
        resolvedSeed)
    } else {
      child.execute().randomSampleWithRange(lowerBound, upperBound, resolvedSeed)
    }
    sampled.mapPartitionsInternal { iter =>
      iter.map { row =>
        numOutputRows += 1
        row
      }
    }
  }

  // Mark this as empty. This plan doesn't need to evaluate any inputs and can defer the evaluation
  // to the parent operator.
  override def usedInputs: AttributeSet = AttributeSet.empty

  override def inputRDDs(): Seq[RDD[InternalRow]] = {
    child.asInstanceOf[CodegenSupport].inputRDDs()
  }

  protected override def doProduce(ctx: CodegenContext): String = {
    child.asInstanceOf[CodegenSupport].produce(ctx, this)
  }

  override def needCopyResult: Boolean = {
    child.asInstanceOf[CodegenSupport].needCopyResult || withReplacement
  }

  override def doConsume(ctx: CodegenContext, input: Seq[ExprCode], row: ExprCode): String = {
    val numOutput = metricTerm(ctx, "numOutputRows")

    if (withReplacement) {
      val samplerClass = classOf[PoissonSampler[UnsafeRow]].getName
      val initSampler = ctx.freshName("initSampler")

      // Inline mutable state since not many Sample operations in a task
      val sampler = ctx.addMutableState(s"$samplerClass<UnsafeRow>", "sampleReplace",
        v => {
          val initSamplerFuncName = ctx.addNewFunction(initSampler,
            s"""
              | private void $initSampler() {
              |   $v = new $samplerClass<UnsafeRow>($upperBound - $lowerBound, false);
              |   java.util.Random random = new java.util.Random(${resolvedSeed}L);
              |   long randomSeed = random.nextLong();
              |   int loopCount = 0;
              |   while (loopCount < ${ctx.currentPartitionIndexVar}) {
              |     randomSeed = random.nextLong();
              |     loopCount += 1;
              |   }
              |   $v.setSeed(randomSeed);
              | }
           """.stripMargin.trim)
          s"$initSamplerFuncName();"
        }, forceInline = true)

      val samplingCount = ctx.freshName("samplingCount")
      s"""
         | int $samplingCount = $sampler.sample();
         | while ($samplingCount-- > 0) {
         |   $numOutput.add(1);
         |   ${consume(ctx, input)}
         | }
       """.stripMargin.trim
    } else {
      val samplerClass = classOf[BernoulliCellSampler[UnsafeRow]].getName
      val sampler = ctx.addMutableState(s"$samplerClass<UnsafeRow>", "sampler",
        v => s"""
          | $v = new $samplerClass<UnsafeRow>($lowerBound, $upperBound, false);
          | $v.setSeed(${resolvedSeed}L + ${ctx.currentPartitionIndexVar});
         """.stripMargin.trim)

      s"""
         | if ($sampler.sample() != 0) {
         |   $numOutput.add(1);
         |   ${consume(ctx, input)}
         | }
       """.stripMargin.trim
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): SampleExec =
    copy(child = newChild)
}


/**
 * Physical plan for range (generating a range of 64 bit numbers).
 */
case class RangeExec(range: org.apache.spark.sql.catalyst.plans.logical.Range)
  extends LeafExecNode with CodegenSupport {

  val start: Long = range.start
  val end: Long = range.end
  val step: Long = range.step
  val numSlices: Int = range.numSlices.getOrElse(session.leafNodeDefaultParallelism)
  val numElements: BigInt = range.numElements
  val isEmptyRange: Boolean = start == end || (start < end ^ 0 < step)

  override val output: Seq[Attribute] = range.output

  override def outputOrdering: Seq[SortOrder] = range.outputOrdering

  override def outputPartitioning: Partitioning = {
    if (numElements > 0) {
      if (numSlices == 1) {
        SinglePartition
      } else {
        RangePartitioning(outputOrdering, numSlices)
      }
    } else {
      UnknownPartitioning(0)
    }
  }

  override lazy val metrics = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"))

  override def doCanonicalize(): SparkPlan = {
    RangeExec(range.canonicalized.asInstanceOf[org.apache.spark.sql.catalyst.plans.logical.Range])
  }

  override def inputRDDs(): Seq[RDD[InternalRow]] = {
    val rdd = if (isEmptyRange) {
      new EmptyRDD[InternalRow](sparkContext)
    } else {
      sparkContext.parallelize(0 until numSlices, numSlices).map(i => InternalRow(i))
    }
    rdd :: Nil
  }

  protected override def doProduce(ctx: CodegenContext): String = {
    val numOutput = metricTerm(ctx, "numOutputRows")

    val initTerm = ctx.addMutableState(CodeGenerator.JAVA_BOOLEAN, "initRange")
    val nextIndex = ctx.addMutableState(CodeGenerator.JAVA_LONG, "nextIndex")

    val value = ctx.freshName("value")
    val ev = ExprCode.forNonNullValue(JavaCode.variable(value, LongType))
    val BigInt = classOf[java.math.BigInteger].getName

    // Inline mutable state since not many Range operations in a task
    val taskContext = ctx.addMutableState("TaskContext", "taskContext",
      v => s"$v = TaskContext.get();", forceInline = true)
    val inputMetrics = ctx.addMutableState("InputMetrics", "inputMetrics",
      v => s"$v = $taskContext.taskMetrics().inputMetrics();", forceInline = true)

    // In order to periodically update the metrics without inflicting performance penalty, this
    // operator produces elements in batches. After a batch is complete, the metrics are updated
    // and a new batch is started.
    // In the implementation below, the code in the inner loop is producing all the values
    // within a batch, while the code in the outer loop is setting batch parameters and updating
    // the metrics.

    // Once nextIndex == batchEnd, it's time to progress to the next batch.
    val batchEnd = ctx.addMutableState(CodeGenerator.JAVA_LONG, "batchEnd")

    // How many values should still be generated by this range operator.
    val numElementsTodo = ctx.addMutableState(CodeGenerator.JAVA_LONG, "numElementsTodo")

    // How many values should be generated in the next batch.
    val nextBatchTodo = ctx.freshName("nextBatchTodo")

    // The default size of a batch, which must be positive integer
    val batchSize = 1000

    val initRangeName = ctx.freshName("initRange")
    val initRangeFuncName = ctx.addNewFunction(initRangeName,
      s"""
        | private void $initRangeName(int idx) {
        |   $BigInt index = $BigInt.valueOf(idx);
        |   $BigInt numSlice = $BigInt.valueOf(${numSlices}L);
        |   $BigInt numElement = $BigInt.valueOf(${numElements.toLong}L);
        |   $BigInt step = $BigInt.valueOf(${step}L);
        |   $BigInt start = $BigInt.valueOf(${start}L);
        |   long partitionEnd;
        |
        |   $BigInt st = index.multiply(numElement).divide(numSlice).multiply(step).add(start);
        |   if (st.compareTo($BigInt.valueOf(Long.MAX_VALUE)) > 0) {
        |     $nextIndex = Long.MAX_VALUE;
        |   } else if (st.compareTo($BigInt.valueOf(Long.MIN_VALUE)) < 0) {
        |     $nextIndex = Long.MIN_VALUE;
        |   } else {
        |     $nextIndex = st.longValue();
        |   }
        |   $batchEnd = $nextIndex;
        |
        |   $BigInt end = index.add($BigInt.ONE).multiply(numElement).divide(numSlice)
        |     .multiply(step).add(start);
        |   if (end.compareTo($BigInt.valueOf(Long.MAX_VALUE)) > 0) {
        |     partitionEnd = Long.MAX_VALUE;
        |   } else if (end.compareTo($BigInt.valueOf(Long.MIN_VALUE)) < 0) {
        |     partitionEnd = Long.MIN_VALUE;
        |   } else {
        |     partitionEnd = end.longValue();
        |   }
        |
        |   $BigInt startToEnd = $BigInt.valueOf(partitionEnd).subtract(
        |     $BigInt.valueOf($nextIndex));
        |   $numElementsTodo  = startToEnd.divide(step).longValue();
        |   if ($numElementsTodo < 0) {
        |     $numElementsTodo = 0;
        |   } else if (startToEnd.remainder(step).compareTo($BigInt.valueOf(0L)) != 0) {
        |     $numElementsTodo++;
        |   }
        | }
       """.stripMargin)

    val localIdx = ctx.freshName("localIdx")
    val localEnd = ctx.freshName("localEnd")
    val stopCheck = if (parent.needStopCheck) {
      s"""
         |if (shouldStop()) {
         |  $nextIndex = $value + ${step}L;
         |  $numOutput.add($localIdx + 1);
         |  $inputMetrics.incRecordsRead($localIdx + 1);
         |  return;
         |}
       """.stripMargin
    } else {
      "// shouldStop check is eliminated"
    }
    val loopCondition = if (limitNotReachedChecks.isEmpty) {
      "true"
    } else {
      limitNotReachedChecks.mkString(" && ")
    }

    // An overview of the Range processing.
    //
    // For each partition, the Range task needs to produce records from partition start(inclusive)
    // to end(exclusive). For better performance, we separate the partition range into batches, and
    // use 2 loops to produce data. The outer while loop is used to iterate batches, and the inner
    // for loop is used to iterate records inside a batch.
    //
    // `nextIndex` tracks the index of the next record that is going to be consumed, initialized
    // with partition start. `batchEnd` tracks the end index of the current batch, initialized
    // with `nextIndex`. In the outer loop, we first check if `nextIndex == batchEnd`. If it's true,
    // it means the current batch is fully consumed, and we will update `batchEnd` to process the
    // next batch. If `batchEnd` reaches partition end, exit the outer loop. Finally we enter the
    // inner loop. Note that, when we enter inner loop, `nextIndex` must be different from
    // `batchEnd`, otherwise we already exit the outer loop.
    //
    // The inner loop iterates from 0 to `localEnd`, which is calculated by
    // `(batchEnd - nextIndex) / step`. Since `batchEnd` is increased by `nextBatchTodo * step` in
    // the outer loop, and initialized with `nextIndex`, so `batchEnd - nextIndex` is always
    // divisible by `step`. The `nextIndex` is increased by `step` during each iteration, and ends
    // up being equal to `batchEnd` when the inner loop finishes.
    //
    // The inner loop can be interrupted, if the query has produced at least one result row, so that
    // we don't buffer too many result rows and waste memory. It's ok to interrupt the inner loop,
    // because `nextIndex` will be updated before interrupting.

    s"""
      | // initialize Range
      | if (!$initTerm) {
      |   $initTerm = true;
      |   $initRangeFuncName(${ctx.currentPartitionIndexVar});
      | }
      |
      | while ($loopCondition) {
      |   if ($nextIndex == $batchEnd) {
      |     long $nextBatchTodo;
      |     if ($numElementsTodo > ${batchSize}L) {
      |       $nextBatchTodo = ${batchSize}L;
      |       $numElementsTodo -= ${batchSize}L;
      |     } else {
      |       $nextBatchTodo = $numElementsTodo;
      |       $numElementsTodo = 0;
      |       if ($nextBatchTodo == 0) break;
      |     }
      |     $batchEnd += $nextBatchTodo * ${step}L;
      |   }
      |
      |   int $localEnd = (int)(($batchEnd - $nextIndex) / ${step}L);
      |   for (int $localIdx = 0; $localIdx < $localEnd; $localIdx++) {
      |     long $value = ((long)$localIdx * ${step}L) + $nextIndex;
      |     ${consume(ctx, Seq(ev))}
      |     $stopCheck
      |   }
      |   $nextIndex = $batchEnd;
      |   $numOutput.add($localEnd);
      |   $inputMetrics.incRecordsRead($localEnd);
      |   $taskContext.killTaskIfInterrupted();
      | }
     """.stripMargin
  }

  protected override def doExecute(): RDD[InternalRow] = {
    val numOutputRows = longMetric("numOutputRows")
    if (isEmptyRange) {
      new EmptyRDD[InternalRow](sparkContext)
    } else {
      sparkContext
        .parallelize(0 until numSlices, numSlices)
        .mapPartitionsWithIndex { (i, _) =>
          val partitionStart = (i * numElements) / numSlices * step + start
          val partitionEnd = (((i + 1) * numElements) / numSlices) * step + start

          def getSafeMargin(bi: BigInt): Long =
            if (bi.isValidLong) {
              bi.toLong
            } else if (bi > 0) {
              Long.MaxValue
            } else {
              Long.MinValue
            }

          val safePartitionStart = getSafeMargin(partitionStart)
          val safePartitionEnd = getSafeMargin(partitionEnd)
          val rowSize = UnsafeRow.calculateBitSetWidthInBytes(1) + LongType.defaultSize
          val unsafeRow = UnsafeRow.createFromByteArray(rowSize, 1)
          val taskContext = TaskContext.get()

          val iter = new Iterator[InternalRow] {
            private[this] var number: Long = safePartitionStart
            private[this] var overflow: Boolean = false
            private[this] val inputMetrics = taskContext.taskMetrics().inputMetrics

            override def hasNext =
              if (!overflow) {
                if (step > 0) {
                  number < safePartitionEnd
                } else {
                  number > safePartitionEnd
                }
              } else false

            override def next() = {
              val ret = number
              number += step
              if (number < ret ^ step < 0) {
                // we have Long.MaxValue + Long.MaxValue < Long.MaxValue
                // and Long.MinValue + Long.MinValue > Long.MinValue, so iff the step causes a step
                // back, we are pretty sure that we have an overflow.
                overflow = true
              }

              numOutputRows += 1
              inputMetrics.incRecordsRead(1)
              unsafeRow.setLong(0, ret)
              unsafeRow
            }
          }
          new InterruptibleIterator(taskContext, iter)
        }
    }
  }

  override def simpleString(maxFields: Int): String = {
    s"Range ($start, $end, step=$step, splits=$numSlices)"
  }
}

/**
 * Physical plan for unioning two plans, without a distinct. This is UNION ALL in SQL.
 *
 * If we change how this is implemented physically, we'd need to update
 * [[org.apache.spark.sql.catalyst.plans.logical.Union.maxRowsPerPartition]].
 */
case class UnionExec(children: Seq[SparkPlan]) extends SparkPlan with CodegenSupport {
  // updating nullability to make all the children consistent
  override def output: Seq[Attribute] = {
    children.map(_.output).transpose.map { attrs =>
      val firstAttr = attrs.head
      val nullable = attrs.exists(_.nullable)
      val newDt = attrs.map(_.dataType).reduce(StructType.unionLikeMerge)
      if (firstAttr.dataType == newDt) {
        firstAttr.withNullability(nullable)
      } else {
        AttributeReference(firstAttr.name, newDt, nullable, firstAttr.metadata)(
          firstAttr.exprId, firstAttr.qualifier)
      }
    }
  }

  /**
   * Returns the output partitionings of the children, with the attributes converted to this
   * union's output attributes at the same position. A member that does not map is dropped, and a
   * child with no member left reports `UnknownPartitioning`. A partitioning that references no
   * attribute, such as `SinglePartition`, passes through.
   */
  private[execution] def prepareOutputPartitioning(): Seq[Partitioning] = {
    // Map every child's partitioning attributes to this union's output attributes, so all
    // partitionings are expressed in the same attribute space before comparison. A child's
    // `outputPartitioning` may reference attributes that differ from its own `output` in any
    // field `AttributeReference.equals` compares other than `dataType`, which two attributes
    // sharing an `ExprId` agree on (so name, nullability, metadata, qualifier): a Filter
    // narrows nullability via `IsNotNull` while passing its child's partitioning through, and
    // a partitioning built inside a view or subquery carries that relation's qualifier.
    // `AttributeMap` is keyed by `ExprId`, so remapping every child (including the first)
    // normalizes all of those.
    //
    // A member that references an attribute the child does not output, such as the key a
    // `MapGroups` or a column-pruned cached scan passes through, is dropped: left unmapped, it
    // could equal another child's real output attribute. A child with no member left reports
    // unknown, which leaves the whole union unknown. A child that repeats an `ExprId` does not
    // reach here (see `rawPartitioning`).
    val unionOutput = output
    children.map { child =>
      child.outputPartitioning match {
        case p: Expression =>
          val attributeMap = AttributeMap(child.output.zip(unionOutput))
          def remap(member: Partitioning): Partitioning = member match {
            case e: Expression =>
              e.transform {
                case a: Attribute if attributeMap.contains(a) =>
                  attributeMap(a)
              }.asInstanceOf[Partitioning]
            case _ => member
          }
          // The common case: keep the partitioning as it is, which also keeps its shape, so a
          // single `KeyedPartitioning` stays one. Otherwise each member is checked on its own.
          if (p.references.subsetOf(child.outputSet)) {
            remap(p)
          } else {
            PartitioningCollection.flatten(p).filter {
              case e: Expression => e.references.subsetOf(child.outputSet)
              case _ => true
            } match {
              case Seq() => UnknownPartitioning(p.numPartitions)
              case survivors => PartitioningCollection(survivors.map(remap))
            }
          }
        case p => p
      }
    }
  }

  // Compares two leaf partitionings for union pass-through equivalence. Callers pass leaf
  // partitionings only; a `PartitioningCollection` is flattened to its members by
  // `rawPartitioning` before reaching here.
  private def comparePartitioning(left: Partitioning, right: Partitioning): Boolean = {
    (left, right) match {
      case (SinglePartition, SinglePartition) => true
      case (l: HashPartitioningLike, r: HashPartitioningLike) => l == r
      // For `KeyedPartitioning`, the partition expressions must match (both sides' expressions
      // have already been remapped to this union's output attributes by
      // `prepareOutputPartitioning`), and so must the types their keys were built with. The
      // partition keys themselves are intentionally not compared: children typically carry
      // different key sets, and `rawPartitioning` merges them. Their types cannot be merged the
      // same way, since one type list has to stand for every row of the concatenation, and a
      // wrapper compares its types before its values, so keys of two types would never be found
      // equal to one another.
      //
      // No query is known to reach the type clause: a child whose type had to be widened gets a
      // `Cast` alias, and `AliasAwareOutputExpression` drops the keyed partitioning before the
      // union sees it, while nested nullability and struct field names are erased out of
      // `keyDataTypes` already. It is kept because the cost of being wrong here is a union that
      // claims one key space over rows of two.
      case (l: KeyedPartitioning, r: KeyedPartitioning) =>
        l.expressions.length == r.expressions.length &&
          l.keyDataTypes == r.keyDataTypes &&
          l.expressions.zip(r.expressions).forall { case (le, re) => le.semanticEquals(re) }
      // Note: two `RangePartitioning`s with even same ordering and number of partitions
      // are not equal, because they might have different partition bounds.
      case _ => false
    }
  }

  // Whether the output of a child repeats an `ExprId`. Fixed for the given children, so it is
  // derived once rather than on every read of the partitioning.
  @transient private[execution] lazy val childOutputRepeatsExprId: Boolean =
    children.exists { child =>
      val exprIds = child.output.map(_.exprId)
      exprIds.distinct.size < exprIds.size
    }

  /**
   * The SPARK-52921 candidate partitioning derived from the children, which `outputPartitioning`
   * reports when the decision says this union is not a plain concatenation. That decision comes out
   * plain on either of two grounds: `UNION_OUTPUT_PARTITIONING` being off, which is taken from the
   * record `SnapshotUnionPreparationConf` writes rather than read here, or this coming back
   * `UnknownPartitioning`. Under that conf the candidate can still be concrete while the union
   * reports unknown.
   */
  private def rawPartitioning: Partitioning = {
    // An attribute is read from the first position that carries its `ExprId` (see
    // `AttributeSeq.indexOf`), so the positions of an output that repeats one cannot be told
    // apart by attribute, and they hold different values when a union sits below. A child's
    // partitioning then has no reliable counterpart among this union's output attributes, whether
    // the repeat is in that child's output or, through the first child, in this union's own.
    // The analyzer normally leaves no such child (`DeduplicateUnionChildOutput`).
    if (childOutputRepeatsExprId) {
      return super.outputPartitioning
    }

    // Children's partitionings with attributes remapped to this union's output attributes.
    val partitionings = prepareOutputPartitioning()

    // Case A: every child is a single `KeyedPartitioning`. A `UnionExec` concatenates its
    // children's partitions in order (one child's partitions after another's), so the merged
    // `KeyedPartitioning` carries the concatenation of the children's partition keys, one key
    // per physical output partition. Children usually hold different key sets, so the merged
    // keys often contain duplicates and `isGrouped` is false; a downstream `GroupPartitionsExec`
    // regroups partitions that share a key. This concatenation (numPartitions = sum) is a
    // distinct physical strategy from the co-located pass-through below (numPartitions = N), so
    // it is kept as a separate case and never folded into a `PartitioningCollection`.
    if (partitionings.forall(_.isInstanceOf[KeyedPartitioning])) {
      val kps = partitionings.map(_.asInstanceOf[KeyedPartitioning])
      val headKp = kps.head
      // To merge, the `KeyedPartitioning`s must agree on the partition expressions, and a leg
      // carrying the marker must declare what the others declare.
      val compatible = kps.forall(kp => comparePartitioning(kp, headKp)) && canMergeMarkedKeys(kps)
      if (compatible) {
        return KeyedPartitioning.concat(kps)
      }
      return super.outputPartitioning
    }

    // Case B: treat each child's partitioning as a set of candidate partitionings (a
    // `PartitioningCollection` flattens to its members; a single partitioning is a one-element
    // set) and pass through the intersection across all children. Only index-co-locatable
    // partitionings participate; `KeyedPartitioning` is excluded here because its concatenation
    // semantics (Case A) are incompatible with the co-located union RDD.
    val candidateSets = partitionings.map { p =>
      PartitioningCollection.flatten(p).filter {
        case _: HashPartitioningLike => true
        case SinglePartition => true
        case _ => false
      }
    }
    // Intersect across all children, anchored on the first child's set. Every surviving member
    // is shared by all children, so their `numPartitions` agree; a `PartitioningCollection`
    // built from a subset of one child's members therefore keeps its uniform-numPartitions
    // invariant, and the co-located arm in `unionRDDs` keeps its invariant.
    val head = candidateSets.head
    val intersection = head.filter { c =>
      candidateSets.tail.forall(_.exists(comparePartitioning(c, _)))
    }
    intersection match {
      case Seq() => super.outputPartitioning
      case Seq(p) => p
      case ps => PartitioningCollection.fromPartitionings(ps)
    }
  }

  /**
   * Whether the legs' markers let their keys be merged. A marked leg may hold rows of a key it
   * does not declare, and `KeyGroupedPartitioner` routes those into the partition of some declared
   * key. Two conditions keep every key's rows in one group, which is what a clustering reads:
   *
   *   - a marked leg declares every key the other legs declare, so its rows of such a key do not
   *     land in a partition the merge names for another key;
   *   - marked legs declare the same keys in the same order, and when more than one is marked,
   *     each still routes by the hash. A routed leg is grouped, so its keys are unique and the
   *     list length is the modulus the hash is taken over: the position in that list is the name a
   *     key no leg declares reaches, and equal lists agree on both. A leg whose routing is lost
   *     names such a key by an earlier layout's order, which its list does not show. One marked
   *     leg needs no agreement, since its undeclared rows reach one group either way.
   *
   * The merged layout cannot claim that a partition holds only the key it names, which
   * [[KeyedPartitioning.concat]] records.
   */
  private def canMergeMarkedKeys(kps: Seq[KeyedPartitioning]): Boolean = {
    val marked = kps.filter(_.mayContainUnknownPartitionKeys)
    if (marked.isEmpty) {
      true
    } else {
      val declared = marked.head.partitionKeys
      marked.tail.forall(_.partitionKeys == declared) &&
        (marked.size == 1 || marked.forall(_.unknownKeysRouted)) && {
          val unmarked = kps.filterNot(_.mayContainUnknownPartitionKeys)
          if (unmarked.isEmpty) {
            true
          } else {
            val declaredSet = declared.toSet
            unmarked.forall(_.partitionKeys.forall(declaredSet.contains))
          }
        }
    }
  }

  /**
   * True when this union behaves as a plain concatenation, so `unionedInputRDD` matches the
   * semantics of `sparkContext.union(...)` in `unionRDDs`. It satisfies the partitioning gate on
   * the codegen path, not the whole of it: `supportCodegenFailureReason` still applies its other
   * checks. When this union merges its children's `KeyedPartitioning` instead, it concatenates all
   * the same, but codegen stays off, with the reason "partitioning-aware", because a downstream
   * `GroupPartitionsExec` consumes its key descriptor.
   *
   * Stamped, because the answer moves under its consumers.
   * `InMemoryTableScanExec.outputPartitioning` reports `UnknownPartitioning` while its inner
   * `AdaptiveSparkPlanExec` has no final plan, so a union can look plain when
   * `CollapseCodegenStages` gates on it and partitioning-aware by the time the stage runs. The
   * shell that gate builds wraps a `withNewChildren` copy where a child had to be adapted, and a
   * copy that re-derived here came back with empty `metrics` while `doProduce` asked `metricTerm`
   * for `numOutputRows`. A fresh copy inherits the answer instead, since `withNewChildren` ends in
   * `copyTagsFrom`.
   *
   * `UNION_OUTPUT_PARTITIONING` is taken from `recordPreparationConf`, recorded before
   * `EnsureRequirements`, so the value the exchanges are planned against is the value execution
   * uses. Reading it live here would let a later read see a different value: `conf` is live, and
   * another thread setting it between `EnsureRequirements` and the stamp would let a parent drop
   * an exchange over a concrete partitioning and then have the stamp freeze plain concatenation
   * under it. A node created after that pass carries no record of its own and takes the same
   * preparation's value when stamped; only a union no barrier reached falls back to the live conf.
   *
   * A read before `StampUnionDecisions` answers from the children as they are then, and does not
   * write, so observing an unprepared plan cannot decide anything for the prepared one.
   */
  private[execution] def isPlainUnion: Boolean = isPlainUnion(rawPartitioning)

  /**
   * The same decision, for a caller that has already derived the raw partitioning: deriving it
   * builds an `AttributeMap` per child and intersects the candidates, and `outputPartitioning`
   * needs the value the answer was derived from. By name so that a stamped node never derives it.
   */
  private def isPlainUnion(raw: => Partitioning): Boolean =
    stampedDecisions.map(_.plainUnion).getOrElse {
      !outputPartitioningEnabled || raw.isInstanceOf[UnknownPartitioning]
    }

  private def stampedDecisions: Option[UnionExec.Decisions] =
    getTagValue(UnionExec.DECISIONS)

  private def preparationConf: Option[UnionConfSnapshot] =
    getTagValue(UnionExec.PREPARATION_CONF)

  private def outputPartitioningEnabled: Boolean =
    preparationConf.map(_.outputPartitioning)
      .getOrElse(conf.getConf(SQLConf.UNION_OUTPUT_PARTITIONING))

  /**
   * Records the confs this node answers from until its decisions are stamped, read once per
   * preparation into a `UnionConfSnapshot` and passed in here. `SnapshotUnionPreparationConf` does
   * it ahead of `EnsureRequirements`, whose reads the following stamp has to agree with, and ahead
   * of the two injected lists that can still change an exchange. Two more writers cover the rules
   * that are folded over rather than listed: each injected columnar rule's transitions carry the
   * record behind them, and `optimizeQueryStage` writes it on every rule result that changed the
   * plan. `stampDecisions` does it for a node no such pass saw. Only the confs, never
   * a partitioning: the exchanges `EnsureRequirements` adds are not there yet, so a decision taken
   * there would freeze plain on a union whose children only become co-partitioned in it.
   */
  private[execution] def recordPreparationConf(snapshot: UnionConfSnapshot): Unit =
    if (preparationConf.isEmpty) {
      setTagValue(UnionExec.PREPARATION_CONF, snapshot)
    }

  /**
   * Fixes this node's decisions for the rest of the plan's life. Called by `StampUnionDecisions`,
   * first after `EnsureRequirements` and, in the AQE list, after shuffle push-down. Execution uses
   * the decision the exchanges were planned against; the confs come from one read per preparation.
   * Nothing else writes this tag on an existing node, and freshly planned nodes are not yet
   * published, so no reader can be looking at one. Metrics and the codegen gate read it later;
   * nodes already carrying it keep it, including the copy in the codegen shell.
   */
  private[execution] def stampDecisions(snapshot: UnionConfSnapshot): Unit =
    if (stampedDecisions.isEmpty) {
      // A node the pass ahead of `EnsureRequirements` never saw takes that pass's value now rather
      // than the live conf, so a late barrier cannot decide from a conf changed since. Reachable
      // for a union an injected rule added, and for one it rebuilt carrying tags of its own, which
      // is enough to stop `copyTagsFrom` from bringing this tag across.
      recordPreparationConf(snapshot)
      setTagValue(UnionExec.DECISIONS, UnionExec.Decisions(plainUnion = isPlainUnion))
    }

  /**
   * A node stamped plain reports `UnknownPartitioning` even once its children agree on a concrete
   * one: a fused union concatenates, and claiming their partitioning would let a parent skip an
   * exchange it needs. The cost is SPARK-52921's exchange elimination for such a union.
   *
   * Only the decision is stamped, never the `Partitioning` itself. AQE coalescing changes the
   * children's `numPartitions` after the stamp, and a stale count is what `unionRDDs` would hand
   * `SQLPartitioningAwareUnionRDD`, which builds exactly that many partitions from each child.
   *
   * The reverse costs fusion. A rule that runs after the stamp and drops a child's partitioning
   * leaves the node stamped non-plain, so the codegen gate answers "partitioning-aware" and
   * `numOutputRows` goes unregistered, whereas re-deriving at the gate would have fused it.
   * `DisableUnnecessaryBucketedScan` does that to a union over two bucketed scans with a projection
   * on each side. Results are unaffected, since the branch below re-derives and concatenates.
   *
   * That branch is derived per call, so `unionRDDs` can take the concatenating arm even though
   * `EnsureRequirements` planned the parent against a concrete partitioning: `comparePartitioning`
   * compares `HashPartitioningLike` by equality, so a change to one child's partitioning that its
   * siblings do not mirror can empty the intersection. AQE reconciles that, by validating a
   * partitioning change against the parents' requirements; an injected rule can skip it.
   */
  override def outputPartitioning: Partitioning = {
    // Derived at most once per call, and only when the decision is not stamped yet: `isPlainUnion`
    // needs the same value to answer. Not held across calls -- AQE changes the children's partition
    // counts, and the answer has to follow them.
    lazy val raw = rawPartitioning
    if (isPlainUnion(raw)) super.outputPartitioning else raw
  }

  // The confs the gate reads, taken from the record rather than live for the reason the plain-union
  // decision is stamped: `conf` is live, so the gate, `metrics` and the copy `insertInputAdapter`
  // puts inside the codegen shell would otherwise be free to read different values. When a child is
  // not `CodegenSupport` that copy is real and its first evaluation lands at execution, which is
  // where reading the conf produced the failure described on `isPlainUnion`. A stamped node always
  // carries a record, so these do not need a branch for the stamp.
  private def unionCodegenEnabled: Boolean =
    preparationConf.map(_.codegenEnabled)
      .getOrElse(conf.getConf(SQLConf.WHOLESTAGE_UNION_CODEGEN_ENABLED))

  private def maxCodegenChildren: Int =
    preparationConf.map(_.maxChildren)
      .getOrElse(conf.getConf(SQLConf.WHOLESTAGE_UNION_MAX_CHILDREN))

  // Memoized per instance rather than stamped on the tag. Every term here reads the children, and a
  // tag outlives them: `SQLExecution` builds the initial `SparkPlanInfo` before execution, forcing
  // `metrics` on every node it visits, so a rule that replaces a child after that would inherit an
  // allowing answer and fuse a topology that `hasPartitionIndexDependentCodegen` or
  // `supportsColumnar` rejects. That is a trade rather than a free win: a rule placed after
  // `CollapseCodegenStages` that weakened a child would instead leave a stamped union with empty
  // `metrics` inside a shell that still fuses, which `doProduce` reports as a missing
  // `numOutputRows`. Nothing in the tree does that. The copy in the codegen shell agrees with the
  // gate either way: `InputAdapter` delegates `output` and `supportsColumnar` to its child, the
  // other terms walk the subtree through it, and each is fixed for a given set of children.
  @transient private lazy val childTopologyFailureReason: Option[String] = {
    if (children.exists(_.exists(_.isInstanceOf[UnionExec]))) {
      Some("nested-union")
    } else if (children.exists(_.exists(UnionExec.isKnownMultiInputRDDCodegen))) {
      Some("multi-rdd-child")
    } else if (children.exists(UnionExec.hasPartitionIndexDependentCodegen)) {
      Some("partition-index-dependent-child")
    } else if (supportsColumnar) {
      Some("columnar")
    } else if (children.exists(c =>
      c.output.zip(output).exists { case (src, tgt) => src.dataType != tgt.dataType })) {
      Some("type-mismatch")
    } else {
      None
    }
  }

  // The three preparation-scoped terms are recomputed per call. `isPlainUnion` has to be: it
  // derives `rawPartitioning` from the children, so a read before `stampDecisions` would otherwise
  // settle the gate on children that move. The two conf terms have to be for a different reason: a
  // node with no record answers live, and a pass can write the record afterwards, so a memoized
  // answer would keep the live value while the copy `insertInputAdapter` builds, a fresh instance
  // carrying that record, reads it. No Spark rule reads this gate before `CollapseCodegenStages`,
  // which every barrier precedes; a late extension hook can, and so can a caller inspecting
  // `sparkPlan`.
  private def supportCodegenFailureReason: Option[String] = {
    if (!unionCodegenEnabled) {
      Some("union-codegen-disabled")
    } else if (!isPlainUnion) {
      Some("partitioning-aware")
    } else if (children.size > maxCodegenChildren) {
      Some("max-children-exceeded")
    } else {
      childTopologyFailureReason
    }
  }

  override def supportCodegen: Boolean = {
    val reason = supportCodegenFailureReason
    if (reason.isEmpty) true
    else {
      logDebug(log"UnionExec codegen skipped: " +
        log"reason=${MDC(LogKeys.REASON, reason.get)}, " +
        log"numChildren=${MDC(LogKeys.NUM_CHILDREN, children.size)}\n" +
        log"${MDC(LogKeys.TREE_NODE, treeString)}")
      false
    }
  }

  // Registered only when this union's own codegen gate allows fusion, so a union the gate rejects
  // does not surface a 0-valued row count in the SQL UI; `doConsume` is the sole incrementer, and
  // `doExecute` never touches it. An unstamped node is the exception: its gate is provisional,
  // because `isPlainUnion` derives from children that can still move, so the stamp can land either
  // way and a map built without the metric would leave `doProduce` asking `metricTerm` for one that
  // is not there. Registering it then costs an unused metric on a union an extension inspected and
  // the stamp went on to reject.
  override lazy val metrics: Map[String, SQLMetric] =
    if (stampedDecisions.isEmpty || supportCodegenFailureReason.isEmpty) {
      Map("numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"))
    } else {
      Map.empty
    }

  // Builds a plain `UnionRDD` directly (not `SparkContext.union`) to preserve
  // a 1:1 partition-to-child mapping via `UnionPartition.parentRddIndex`.
  // The `require` below is a backstop: any multi-RDD `CodegenSupport`
  // operator missing from `isKnownMultiInputRDDCodegen` will trip here
  // instead of falling back gracefully.
  @transient private lazy val unionedInputRDD: RDD[InternalRow] = {
    val childRDDs: Seq[RDD[InternalRow]] = children.map { c =>
      val cs = c.asInstanceOf[CodegenSupport]
      val rdds = cs.inputRDDs()
      require(rdds.size == 1,
        s"UnionExec.inputRDDs: child ${c.nodeName} returned ${rdds.size} RDDs")
      rdds.head
    }
    new UnionRDD(sparkContext, childRDDs)
  }

  override def inputRDDs(): Seq[RDD[InternalRow]] = Seq(unionedInputRDD)

  // Per-emission codegen state, set in `doProduce` and read in `doConsume`.
  // `numOutputRowsTerm` is registered once per stage so the metric appears in
  // `references[]` exactly once instead of once per child; `currentEmittingChild`
  // tells `doConsume` which child's output it reads by position.
  //
  // A single `UnionExec` instance can have its codegen driven by more than one
  // thread at the same time: a reused exchange/subquery stage is generated
  // concurrently with the main plan, and async subquery / dynamic-pruning
  // execution can overlap a driver-side `doCodeGen`. A plain field would let a
  // racing `doProduce` reset `currentEmittingChild` to -1 while another thread
  // is still in `doConsume`. Each `doCodeGen` pass is itself single-threaded
  // (`produce` -> `doConsume` run inline on one thread), so a `ThreadLocal`
  // isolates the state per pass without that cross-thread race.
  //
  // This state is valid only for the duration of one `doCodeGen` pass, not for
  // the lifetime of a thread (much like the per-pass fields on `CodegenContext`,
  // e.g. `currentPartitionIndexVar`, which `doProduce` saves and restores just
  // below). `ThreadLocal` is correct because per-pass and per-thread coincide
  // here: a pass runs inline on one thread and passes never nest on a thread.
  // We keep it in a `ThreadLocal` rather than routing it through `ctx` because
  // `CodegenContext` has no general-purpose per-pass attribute map; threading it
  // through `ctx` would mean adding `UnionExec`-specific fields to a class shared
  // by every operator. The `ThreadLocal` keeps this state local to the node that
  // needs it. Resetting `currentEmittingChild` to -1 at the end of `doProduce`
  // also guards against a stale value being read by a later, unrelated pass
  // that reuses the same pooled thread.
  @transient private lazy val numOutputRowsTerm = new ThreadLocal[String]
  @transient private lazy val currentEmittingChild: ThreadLocal[Int] =
    ThreadLocal.withInitial(() => -1)
  // The partition index as the operators above this union have to see it. See `doConsume`.
  @transient private lazy val parentPartitionIndexVar = new ThreadLocal[String]

  override protected def doProduce(ctx: CodegenContext): String = {
    numOutputRowsTerm.set(metricTerm(ctx, "numOutputRows"))

    // For each partition of the unioned RDD, record its owning child and its
    // index within that child's RDD. Read both fields directly off the
    // `UnionPartition` so the lookup arrays do not assume `UnionRDD` lays
    // partitions out in child order.
    val (partitionToChild, partitionToLocalIdx) = unionedInputRDD.partitions.map { p =>
      val up = p.asInstanceOf[UnionPartition[_]]
      (up.parentRddIndex, up.parentPartition.index)
    }.unzip
    val p2cRef = ctx.addReferenceObj("partitionToChild", partitionToChild)
    val p2lRef = ctx.addReferenceObj("partitionToLocalIdx", partitionToLocalIdx)
    val childIndexVar = ctx.freshName("unionChildIdx")

    // Each child's produced code is wrapped in its own helper method.
    // Without this, the fused method's bytecode grows linearly with the
    // number of children and quickly exceeds HotSpot's per-method limit,
    // forcing the whole stage to run interpreted.
    //
    // The helper takes `int partitionIndex` as a parameter; `addNewFunction`
    // may spill helpers into a nested class once the outer class fills up,
    // and a nested class cannot access the protected
    // `BufferedRowIterator.partitionIndex` field.
    //
    // `currentPartitionIndexVar` is rebound to an array-deref expression
    // (rather than a local) so leaf operators (`RangeExec`, `SampleExec`)
    // see the child-local index regardless of where their code is emitted.
    // `SampleExec.doConsume` uses `addMutableState`, whose initializer is
    // emitted into the state-init function, not the helper - a local in
    // the helper would not be in scope there. The expression resolves
    // against `partitionIndex` (the helper parameter inside the helper,
    // and the `BufferedRowIterator` field elsewhere) in every context.
    val savedPartIdxVar = ctx.currentPartitionIndexVar
    parentPartitionIndexVar.set(savedPartIdxVar)
    ctx.currentPartitionIndexVar = s"((int[]) $p2lRef)[partitionIndex]"
    val cases = children.zipWithIndex.map { case (c, i) =>
      currentEmittingChild.set(i)
      val producedCode = c.asInstanceOf[CodegenSupport].produce(ctx, this)
      val helper = ctx.freshName("unionChildProcess")
      val qualifiedHelper = ctx.addNewFunction(helper,
        s"""
           |private void $helper(int partitionIndex) throws java.io.IOException {
           |  $producedCode
           |}
         """.stripMargin)
      s"""case $i: {
         |  $qualifiedHelper(partitionIndex);
         |  break;
         |}""".stripMargin
    }
    currentEmittingChild.set(-1)
    ctx.currentPartitionIndexVar = savedPartIdxVar

    s"""
       |int $childIndexVar = ((int[]) $p2cRef)[partitionIndex];
       |switch ($childIndexVar) {
       |  ${cases.mkString("\n")}
       |  default:
       |    throw new java.lang.IllegalStateException(
       |      "UnionExec: Unexpected childIndex=" + $childIndexVar);
       |}
     """.stripMargin
  }

  override def doConsume(
      ctx: CodegenContext, input: Seq[ExprCode], row: ExprCode): String = {
    val i = currentEmittingChild.get
    require(i >= 0, "UnionExec.doConsume invoked outside doProduce emission window")
    // Read the incoming row (delivered as `currentVars` under WSCG) by position. Binding by
    // `ExprId` would resolve a child output that repeats an `ExprId` (e.g. `SELECT a, a`) to
    // the first occurrence, so the second union output column would take the first column's
    // value and its declaration would be emitted twice. `doExecute` is positional too, since
    // it concatenates child rows as they are.
    ctx.currentVars = input
    ctx.INPUT_ROW = null
    val childOutput = children(i).output
    val projectedExprCodes = childOutput.zipWithIndex.map { case (attr, pos) =>
      BoundReference(pos, attr.dataType, attr.nullable).genCode(ctx)
    }

    // The child-local index is only for the operators below this union. An operator above it, e.g.
    // `SampleExec`, has to see the index in the unioned RDD, as it does without fusion. Otherwise
    // partitions of different children would get the same seed.
    val childPartIdxVar = ctx.currentPartitionIndexVar
    ctx.currentPartitionIndexVar = parentPartitionIndexVar.get
    val consumed = consume(ctx, projectedExprCodes)
    ctx.currentPartitionIndexVar = childPartIdxVar

    s"""
       |${numOutputRowsTerm.get}.add(1L);
       |$consumed
     """.stripMargin
  }

  // True if any child requires result copying; the default throws for
  // multi-child operators and is unsuitable here.
  override def needCopyResult: Boolean =
    children.exists(_.asInstanceOf[CodegenSupport].needCopyResult)

  // `doConsume` handles projection and emission; the parent's `consume` driver
  // decides which output columns to materialize.
  override def usedInputs: AttributeSet = AttributeSet.empty

  // Shared by `doExecute` and `doExecuteColumnar` so the two cannot report one partitioning and
  // build another. `outputPartitioning` is read once, before the children execute: a child's
  // partitioning can sharpen once it has run, as `InMemoryTableScanExec` does over a
  // not-yet-materialized AQE cached plan.
  private def unionRDDs[T: ClassTag](executeChild: SparkPlan => RDD[T]): RDD[T] = {
    val partitioning = outputPartitioning
    val rdds = children.map(executeChild)
    partitioning match {
      case _: UnknownPartitioning | _: KeyedPartitioning =>
        // An `UnknownPartitioning` union simply concatenates its children. A
        // `KeyedPartitioning` union does the same: its merged partition keys describe the
        // concatenated layout (one key per physical partition), and a downstream
        // `GroupPartitionsExec` regroups partitions that share a key. This differs from an
        // index-co-locatable partitioning (e.g. `HashPartitioning`), where a partitioning-aware
        // union RDD interleaves same-index partitions across children.
        sparkContext.union(rdds)
      case _ =>
        // This union has a known, index-co-locatable partitioning, i.e., its children have the
        // same partitioning in semantics so this union can choose not to change the partitioning
        // by using a custom partitioning aware union RDD.
        new SQLPartitioningAwareUnionRDD(
          sparkContext, rdds.filter(!_.partitions.isEmpty), partitioning.numPartitions)
    }
  }

  protected override def doExecute(): RDD[InternalRow] = unionRDDs(_.execute())

  override def supportsColumnar: Boolean = children.forall(_.supportsColumnar)

  override def supportsRowBased: Boolean = children.forall(_.supportsRowBased)

  protected override def doExecuteColumnar(): RDD[ColumnarBatch] = unionRDDs(_.executeColumnar())

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[SparkPlan]): UnionExec =
    copy(children = newChildren)
}

object UnionExec {
  /**
   * What `StampUnionDecisions` fixes on a `UnionExec`: whether it is a plain concatenation. That is
   * the one answer the confs alone do not give, since it also depends on the children. The confs
   * themselves stay on `PREPARATION_CONF`, which a stamped node always carries. Everything else the
   * gate asks is derived per instance, so a rule replacing a child cannot inherit an answer taken
   * from the topology it replaced.
   */
  private case class Decisions(plainUnion: Boolean)

  /**
   * The stamped decisions. See `isPlainUnion` and `stampDecisions`.
   *
   * `withNewChildren` copies the tag onto a rebuilt node, and so does a transform rule's
   * replacement, but only where the target carries no tags of its own: `copyTagsFrom` leaves a node
   * that already has some untouched. Such a node is stamped when a barrier next reaches it, and one
   * that reaches execution unstamped answers from the state it sees then.
   */
  private val DECISIONS = TreeNodeTag[Decisions]("unionDecisions")

  /**
   * The [[UnionConfSnapshot]] this node answers from, and the one a stamped node's codegen gate
   * keeps answering from. See `recordPreparationConf`. `SnapshotUnionPreparationConf` writes it
   * before `EnsureRequirements`, and the stamp after it reads what that rule wrote, so both phases
   * use one value; the same rule runs ahead of the two injected lists that can still change an
   * exchange, behind each injected columnar rule's transitions, and on every rule result
   * `optimizeQueryStage` sees changed, and `stampDecisions` writes it itself for a node no such
   * pass saw. The tag travels onto rebuilt nodes the same way `DECISIONS` does, which is what
   * carries it across the copies `EnsureRequirements` makes.
   */
  private val PREPARATION_CONF = TreeNodeTag[UnionConfSnapshot]("unionPreparationConf")

  /**
   * Codegen operators that return more than one RDD from `inputRDDs()`.
   * `UnionExec`'s fusion assumes each direct child contributes one RDD.
   */
  def isKnownMultiInputRDDCodegen(p: SparkPlan): Boolean = p match {
    case _: SortMergeJoinExec => true
    case _: ShuffledHashJoinExec => true
    case j: SortMergeAsOfJoinExec => j.supportCodegen
    case _ => false
  }

  /**
   * True if any expression in the subtree embeds the raw `partitionIndex` field
   * via `addPartitionInitializationStatement`, which would read the global
   * UnionRDD index instead of the child-local one under fusion.
   *
   * The check uses [[Nondeterministic]] as the proxy: every catalyst expression
   * that calls `addPartitionInitializationStatement` referencing `partitionIndex`
   * is `Nondeterministic`. The `InputFile*` expressions are `Nondeterministic`
   * but read from `InputFileBlockHolder` (a per-task thread-local) and do not
   * embed `partitionIndex`, so they are safe under fusion.
   */
  def hasPartitionIndexDependentCodegen(p: SparkPlan): Boolean = p.exists { plan =>
    plan.expressions.exists(_.exists {
      case _: InputFileName => false
      case _: InputFileBlockStart => false
      case _: InputFileBlockLength => false
      case _: Nondeterministic => true
      case _ => false
    })
  }
}

/**
 * Physical plan for returning a new RDD that has exactly `numPartitions` partitions.
 * Similar to coalesce defined on an [[RDD]], this operation results in a narrow dependency, e.g.
 * if you go from 1000 partitions to 100 partitions, there will not be a shuffle, instead each of
 * the 100 new partitions will claim 10 of the current partitions.  If a larger number of partitions
 * is requested, it will stay at the current number of partitions.
 *
 * However, if you're doing a drastic coalesce, e.g. to numPartitions = 1,
 * this may result in your computation taking place on fewer nodes than
 * you like (e.g. one node in the case of numPartitions = 1). To avoid this,
 * you see ShuffleExchange. This will add a shuffle step, but means the
 * current upstream partitions will be executed in parallel (per whatever
 * the current partitioning is).
 */
case class CoalesceExec(numPartitions: Int, child: SparkPlan) extends UnaryExecNode {
  override def output: Seq[Attribute] = child.output

  override def outputPartitioning: Partitioning = {
    if (numPartitions == 1) SinglePartition
    else UnknownPartitioning(numPartitions)
  }

  protected override def doExecute(): RDD[InternalRow] = {
    val rdd = child.execute()
    if (numPartitions == 1 && rdd.getNumPartitions < 1) {
      // Make sure we don't output an RDD with 0 partitions, when claiming that we have a
      // `SinglePartition`.
      new EmptyRDDWithPartitions(sparkContext, numPartitions)
    } else {
      rdd.coalesce(numPartitions, shuffle = false)
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): CoalesceExec =
    copy(child = newChild)
}

/**
 * Parent class for different types of subquery plans
 */
abstract class BaseSubqueryExec extends SparkPlan {
  def name: String
  def child: SparkPlan

  override def output: Seq[Attribute] = child.output

  override def outputPartitioning: Partitioning = child.outputPartitioning

  override def outputOrdering: Seq[SortOrder] = child.outputOrdering

  override def generateTreeString(
      depth: Int,
      lastChildren: java.util.ArrayList[Boolean],
      append: String => Unit,
      verbose: Boolean,
      prefix: String = "",
      addSuffix: Boolean = false,
      maxFields: Int,
      printNodeId: Boolean,
      printOutputColumns: Boolean,
      indent: Int = 0): Unit = {
    /**
     * In the new explain mode `EXPLAIN FORMATTED`, the subqueries are not shown in the
     * main plan and are printed separately along with correlation information with
     * its parent plan. The condition below makes sure that subquery plans are
     * excluded from the main plan.
     */
    if (!printNodeId) {
      super.generateTreeString(
        depth,
        lastChildren,
        append,
        verbose,
        "",
        false,
        maxFields,
        printNodeId,
        printOutputColumns,
        indent)
    }
  }
}

/**
 * Physical plan for a subquery.
 */
case class SubqueryExec(name: String, child: SparkPlan, maxNumRows: Option[Int] = None)
  extends BaseSubqueryExec with UnaryExecNode {

  override lazy val metrics = Map(
    "dataSize" -> SQLMetrics.createSizeMetric(sparkContext, "data size"),
    "collectTime" -> SQLMetrics.createTimingMetric(sparkContext, "time to collect"))

  @transient
  private lazy val relationFuture: JFuture[Array[InternalRow]] = {
    // relationFuture is used in "doExecute". Therefore we can get the execution id correctly here.
    val executionId = sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY)
    SQLExecution.withThreadLocalCaptured[Array[InternalRow]](
      session,
      SubqueryExec.executionContext) {
      // This will run in another thread. Set the execution id so that we can connect these jobs
      // with the correct execution.
      SQLExecution.withExecutionId(session, executionId) {
        val beforeCollect = System.nanoTime()
        // Note that we use .executeCollect() because we don't want to convert data to Scala types
        val rows: Array[InternalRow] = if (maxNumRows.isDefined) {
          child.executeTake(maxNumRows.get)
        } else {
          child.executeCollect()
        }
        val beforeBuild = System.nanoTime()
        longMetric("collectTime") += NANOSECONDS.toMillis(beforeBuild - beforeCollect)
        val dataSize = rows.map(_.asInstanceOf[UnsafeRow].getSizeInBytes.toLong).sum
        longMetric("dataSize") += dataSize

        SQLMetrics.postDriverMetricUpdates(sparkContext, executionId, metrics.values.toSeq)
        rows
      }
    }
  }

  protected override def doCanonicalize(): SparkPlan = {
    SubqueryExec("Subquery", child.canonicalized, maxNumRows)
  }

  protected override def doPrepare(): Unit = {
    relationFuture
  }

  // `SubqueryExec` should only be used by calling `executeCollect`. It launches a new thread to
  // collect the result of `child`. We should not trigger codegen of `child` again in other threads,
  // as generating code is not thread-safe.
  override def executeCollect(): Array[InternalRow] = {
    ThreadUtils.awaitResult(relationFuture, Duration.Inf)
  }

  protected override def doExecute(): RDD[InternalRow] = {
    throw SparkException.internalError("SubqueryExec.doExecute should never be called")
  }

  override def executeTake(n: Int): Array[InternalRow] = {
    throw SparkException.internalError("SubqueryExec.executeTake should never be called")
  }

  override def executeTail(n: Int): Array[InternalRow] = {
    throw SparkException.internalError("SubqueryExec.executeTail should never be called")
  }

  override def stringArgs: Iterator[Any] = Iterator(name, child) ++ Iterator(s"[id=#$id]")

  override protected def withNewChildInternal(newChild: SparkPlan): SubqueryExec =
    copy(child = newChild)
}

object SubqueryExec {
  private[execution] val executionContext = ExecutionContext.fromExecutorService(
    ThreadUtils.newDaemonCachedThreadPool("subquery",
      SQLConf.get.getConf(StaticSQLConf.SUBQUERY_MAX_THREAD_THRESHOLD)))

  def createForScalarSubquery(name: String, child: SparkPlan): SubqueryExec = {
    // Scalar subquery needs only one row. We require 2 rows here to validate if the scalar query is
    // invalid(return more than one row). We don't need all the rows as it may OOM.
    SubqueryExec(name, child, maxNumRows = Some(2))
  }
}

/**
 * A wrapper for reused [[BaseSubqueryExec]].
 */
case class ReusedSubqueryExec(child: BaseSubqueryExec)
  extends BaseSubqueryExec with LeafExecNode {

  override def name: String = child.name

  override def output: Seq[Attribute] = child.output
  override def doCanonicalize(): SparkPlan = child.canonicalized
  override def outputOrdering: Seq[SortOrder] = child.outputOrdering
  override def outputPartitioning: Partitioning = child.outputPartitioning

  protected override def doPrepare(): Unit = child.prepare()

  protected override def doExecute(): RDD[InternalRow] = child.execute()

  override def executeCollect(): Array[InternalRow] = child.executeCollect()
}
