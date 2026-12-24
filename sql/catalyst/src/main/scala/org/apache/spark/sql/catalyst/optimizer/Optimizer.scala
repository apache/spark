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

import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable
import scala.collection.mutable.ListBuffer

import org.apache.spark.SparkException
import org.apache.spark.internal.{LogKeys}
import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.analysis._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.PythonUDF.{correctEvalType, isScalarPythonUDF}
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression.hasCorrelatedSubquery
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.expressions.variant.CanonicalizeVariant
import org.apache.spark.sql.catalyst.planning.{ExtractEquiJoinKeys, PhysicalOperation}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules._
import org.apache.spark.sql.catalyst.trees.{AlwaysProcess, TreeNodeTag}
import org.apache.spark.sql.catalyst.trees.TreePattern._
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.types.DataTypeUtils.toAttributes
import org.apache.spark.sql.catalyst.util.AUTO_GENERATED_ALIAS
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.InferredFilter
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.SchemaUtils._
import org.apache.spark.util.Utils

/**
 * Abstract class all optimizers should inherit of, contains the standard batches (extending
 * Optimizers can override this.
 */
abstract class Optimizer(catalogManager: CatalogManager)
  extends RuleExecutor[LogicalPlan] with SQLConfHelper {

  override protected def validatePlanChanges(
      previousPlan: LogicalPlan,
      currentPlan: LogicalPlan): Option[String] = {
    LogicalPlanIntegrity.validateOptimizedPlan(previousPlan, currentPlan, lightweight = false)
  }

  override protected def validatePlanChangesLightweight(
      previousPlan: LogicalPlan,
      currentPlan: LogicalPlan): Option[String] = {
    LogicalPlanIntegrity.validateOptimizedPlan(previousPlan, currentPlan, lightweight = true)
  }

  override protected val excludedOnceBatches: Set[String] =
    Set(
      "PartitionPruning",
      "RewriteSubquery",
      "Extract UDFs",
      "Infer Filters")

  protected def fixedPoint =
    FixedPoint(
      conf.optimizerMaxIterations,
      maxIterationsSetting = SQLConf.OPTIMIZER_MAX_ITERATIONS.key)

  /**
   * A helper method that takes as input a Seq of Batch or Seq[Batch], and flattens it out.
   */
  def flattenBatches(nestedBatchSequence: Seq[Any]): Seq[Batch] = {
    assert(nestedBatchSequence.forall {
      case _: Batch => true
      case s: Seq[_] => s.forall(_.isInstanceOf[Batch])
      case _ => false
    })
    nestedBatchSequence.flatMap {
      case batches: Seq[Batch @unchecked] => batches
      case batch: Batch => Seq(batch)
    }
  }

  /**
   * Defines the default rule batches in the Optimizer.
   *
   * Implementations of this class should override this method, and [[nonExcludableRules]] if
   * necessary, instead of [[batches]]. The rule batches that eventually run in the Optimizer,
   * i.e., returned by [[batches]], will be (defaultBatches - (excludedRules - nonExcludableRules)).
   */
  def defaultBatches: Seq[Batch] = {
    val operatorOptimizationRuleSet =
      Seq(
        // Operator push down
        PushProjectionThroughUnion,
        PushProjectionThroughLimitAndOffset,
        ReorderJoin,
        EliminateOuterJoin,
        PushDownPredicates,
        PushDownLeftSemiAntiJoin,
        PushLeftSemiLeftAntiThroughJoin,
        OptimizeJoinCondition,
        LimitPushDown,
        LimitPushDownThroughWindow,
        RewriteSizeOfArrayStruct,
        ColumnPruning,
        GenerateOptimization,
        // Operator combine
        CollapseRepartition,
        CollapseProject,
        OptimizeWindowFunctions,
        CollapseWindow,
        EliminateOffsets,
        EliminateLimits,
        CombineUnions,
        // Constant folding and strength reduction
        OptimizeRepartition,
        EliminateWindowPartitions,
        TransposeWindow,
        PullUpProjectAliasThroughWindow,
        NullPropagation,
        // NullPropagation may introduce Exists subqueries, so RewriteNonCorrelatedExists must run
        // after.
        RewriteNonCorrelatedExists,
        NullDownPropagation,
        ConstantPropagation,
        FoldablePropagation,
        OptimizeIn,
        OptimizeRand,
        ConstantFolding,
        EliminateAggregateFilter,
        ReorderAssociativeOperator,
        LikeSimplification,
        RLikeSimplification,
        BooleanSimplification,
        SimplifyConditionals,
        PushFoldableIntoBranches,
        SimplifyBinaryComparison,
        ReplaceNullWithFalseInPredicate,
        PruneFilters,
        SimplifyCasts,
        SimplifyCaseConversionExpressions,
        SimplifyDateTimeConversions,
        RewriteCorrelatedScalarSubquery,
        RewriteLateralSubquery,
        EliminateSerialization,
        RemoveRedundantAliases,
        RemoveRedundantAggregates,
        UnwrapCastInBinaryComparison,
        RemoveNoopOperators,
        OptimizeUpdateFields,
        SimplifyExtractValueOps,
        OptimizeCsvJsonExprs,
        CombineConcats,
        PushdownPredicatesAndPruneColumnsForCTEDef) ++
        extendedOperatorOptimizationRules

    val operatorOptimizationBatch: Seq[Batch] = Seq(
      Batch("Operator Optimization before Inferring Filters", fixedPoint,
        operatorOptimizationRuleSet: _*),
      Batch("Infer Filters", Once,
        InferFiltersFromGenerate,
        InferFiltersFromConstraints),
      Batch("Operator Optimization after Inferring Filters", fixedPoint,
        operatorOptimizationRuleSet: _*),
      Batch("Push extra predicate through join", fixedPoint,
        PushExtraPredicateThroughJoin,
        PushDownPredicates))

    val batches: Seq[Batch] = flattenBatches(Seq(
    // UDF substitution rules should be executed before any other optimization rules
    // so that the substituted Catalyst alternatives go through the same finalization
    // (FinishAnalysis, RewriteWithExpression, etc.) and downstream optimization as
    // any other expression. Anything ConvertToCatalyst leaves behind -- including
    // RuntimeReplaceable nodes inside transpiled options -- is still rewritten by
    // the FinishAnalysis batch that runs immediately after.
    Batch("Convert python UDFs to Catalyst", Once, ConvertToCatalyst),
    Batch("Finish Analysis", FixedPoint(1), FinishAnalysis),
    // We must run this batch after `ReplaceExpressions`, as `RuntimeReplaceable` expression
    // may produce `With` expressions that need to be rewritten.
    Batch("Rewrite With expression", fixedPoint, RewriteWithExpression),
    //////////////////////////////////////////////////////////////////////////////////////////
    // Optimizer rules start here
    //////////////////////////////////////////////////////////////////////////////////////////
    Batch("Eliminate Distinct", Once, EliminateDistinct),
    // - Do the first call of CombineUnions before starting the major Optimizer rules,
    //   since it can reduce the number of iteration and the other rules could add/move
    //   extra operators between two adjacent Union operators.
    // - Call CombineUnions again in Batch("Operator Optimizations"),
    //   since the other rules might make two separate Unions operators adjacent.
    Batch("Inline CTE", Once,
      InlineCTE()),
    Batch("Union", fixedPoint,
      RemoveNoopOperators,
      CombineUnions,
      RemoveNoopUnion),
    // Run this once earlier. This might simplify the plan and reduce cost of optimizer.
    // For example, a query such as Filter(LocalRelation) would go through all the heavy
    // optimizer rules that are triggered when there is a filter
    // (e.g. InferFiltersFromConstraints). If we run this batch earlier, the query becomes just
    // LocalRelation and does not trigger many rules.
    Batch("LocalRelation early", fixedPoint,
      ConvertToLocalRelation,
      PropagateEmptyRelation,
      // PropagateEmptyRelation can change the nullability of an attribute from nullable to
      // non-nullable when an empty relation child of a Union is removed
      UpdateAttributeNullability),
    Batch("Pullup Correlated Expressions", Once,
      OptimizeOneRowRelationSubquery,
      PullOutNestedDataOuterRefExpressions,
      PullupCorrelatedPredicates),
    // Subquery batch applies the optimizer rules recursively. Therefore, it makes no sense
    // to enforce idempotence on it and we change this batch from Once to FixedPoint(1).
    Batch("Subquery", FixedPoint(1),
      OptimizeSubqueries,
      OptimizeOneRowRelationSubquery),
    Batch("Replace Operators", fixedPoint,
      // SPARK-51262: ReplaceDeduplicateWithAggregate must run before RewriteExceptAll because
      // it replaces Deduplicate with Aggregate(First(...)), creating new attribute exprIds.
      // If RewriteExceptAll runs first, its Generate node captures stale exprIds that no
      // longer exist after the Deduplicate-to-Aggregate rewrite.
      ReplaceDeduplicateWithAggregate,
      RewriteExceptAll,
      RewriteIntersectAll,
      ReplaceIntersectWithSemiJoin,
      ReplaceExceptWithFilter,
      ReplaceExceptWithAntiJoin,
      ReplaceDistinctWithAggregate),
    // "Replace Operators" turns Intersect and Except into joins on null-safe equalities. Those
    // equalities are canonicalized here, before operator optimization can fold or evaluate them.
    Batch("Insert Variant Canonicalization after Replace Operators", Once,
      InsertVariantCanonicalizationInExpressions),
    Batch("Aggregate", fixedPoint,
      RemoveLiteralFromGroupExpressions,
      RemoveRepetitionFromGroupExpressions),
    // Injected rules run once here, before the operator-optimization fixed point, so they
    // can observe the plan before FoldablePropagation/ConstantFolding rewrite it.
    Batch("Pre Operator Optimization", Once,
      preOperatorOptimizationRules: _*),
    operatorOptimizationBatch,
    Batch("Clean Up Temporary CTE Info", Once, CleanUpTempCTEInfo),
    // This batch rewrites plans after the operator optimization and
    // before any batches that depend on stats.
    Batch("Pre CBO Rules", Once, preCBORules: _*),
    // This batch pushes filters and projections into scan nodes. Before this batch, the logical
    // plan may contain nodes that do not report stats. Anything that uses stats must run after
    // this batch.
    Batch("Early Filter and Projection Push-Down", Once, earlyScanPushDownRules: _*),
    Batch("Update CTE Relation Stats", Once, UpdateCTERelationStats),
    // Since join costs in AQP can change between multiple runs, there is no reason that we have an
    // idempotence enforcement on this batch. We thus make it FixedPoint(1) instead of Once.
    Batch("Join Reorder", FixedPoint(1),
      CostBasedJoinReorder),
    // Must run after "Early Filter and Projection Push-Down" because it relies on
    // accurate stats (e.g., DSv2 relations only report stats after V2ScanRelationPushDown).
    // Runs after Join Reorder so that cost-based join reordering can optimize the full join graph
    // before this rule breaks it into per-Union-branch joins.
    Batch("Push Down Join Through Union", Once,
      PushDownJoinThroughUnion(conf)),
    Batch("Eliminate Sorts", Once,
      EliminateSorts,
      RemoveRedundantSorts),
    // Run after operator optimization normally folds accuracy expressions and before
    // RewriteDistinctAggregates so fused distinct percentiles are rewritten correctly.
    Batch("Combine Approximate Percentiles", Once,
      CombineApproximatePercentiles),
    Batch("Decimal Optimizations", fixedPoint,
      DecimalAggregates),
    // This batch must run after "Decimal Optimizations", as that one may change the
    // aggregate distinct column
    Batch("Distinct Aggregate Rewrite", Once,
      RewriteDistinctAggregates,
      OptimizeExpand),
    Batch("Object Expressions Optimization", fixedPoint,
      EliminateMapObjects,
      CombineTypedFilters,
      ObjectSerializerPruning,
      ReassignLambdaVariableID),
    Batch("LocalRelation", fixedPoint,
      ConvertToLocalRelation,
      PropagateEmptyRelation,
      // PropagateEmptyRelation can change the nullability of an attribute from nullable to
      // non-nullable when an empty relation child of a Union is removed
      UpdateAttributeNullability),
    Batch("Optimize One Row Plan", fixedPoint, OptimizeOneRowPlan),
    // The following batch should be executed after batch "Join Reorder" and "LocalRelation".
    Batch("Check Cartesian Products", Once,
      CheckCartesianProducts),
    Batch("RewriteSubquery", Once,
      RewritePredicateSubquery,
      NullPropagation,
      PushPredicateThroughJoin,
      LimitPushDown,
      ColumnPruning,
      CollapseProject,
      RemoveRedundantAliases,
      RemoveNoopOperators),
    // This batch must run after "Replace Operators", "Distinct Aggregate Rewrite" and
    // "RewriteSubquery". They turn Distinct, Deduplicate and set operations into Aggregates,
    // split distinct aggregates into an Expand with two Aggregates, and turn subqueries into
    // joins, with the Aggregates and equalities of their domain joins. Here every grouping key,
    // partitioning key and join equality exists in its final form.
    Batch("Insert Variant Canonicalization", Once,
      InsertVariantCanonicalizationInExpressions,
      InsertVariantCanonicalizationInAggregate,
      InsertVariantCanonicalizationInKeys),
    // This batch must be executed after the `RewriteSubquery` batch, which creates joins.
    Batch("NormalizeFloatingNumbers", Once, NormalizeFloatingNumbers),
    Batch("ReplaceUpdateFieldsExpression", Once, ReplaceUpdateFieldsExpression),
    // After the batches above, so that their rules all see the CASE as it was written.
    Batch("Memoize simple CASE operand", Once, MemoizeSimpleCaseOperand)))

    // remove any batches with no rules. this may happen when subclasses do not add optional rules.
    batches.filter(_.rules.nonEmpty)
  }

  /**
   * Defines rules that cannot be excluded from the Optimizer even if they are specified in
   * SQL config "excludedRules".
   *
   * Implementations of this class can override this method if necessary. The rule batches
   * that eventually run in the Optimizer, i.e., returned by [[batches]], will be
   * (defaultBatches - (excludedRules - nonExcludableRules)).
   */
  def nonExcludableRules: Seq[String] =
    Seq(
      // ConvertToCatalyst is the only rule that strips the Unevaluable
      // TranspiledPythonUDF node; excluding it would leak that node into
      // execution, so it must never be excludable.
      ConvertToCatalyst.ruleName,
      FinishAnalysis.ruleName,
      // ReplaceExpressions (in FinishAnalysis) turns Between/NullIf into the Unevaluable
      // With expression; excluding this rule leaks it into codegen and fails with INTERNAL_ERROR.
      RewriteWithExpression.ruleName,
      RewriteDistinctAggregates.ruleName,
      ReplaceDeduplicateWithAggregate.ruleName,
      ReplaceIntersectWithSemiJoin.ruleName,
      ReplaceExceptWithFilter.ruleName,
      ReplaceExceptWithAntiJoin.ruleName,
      RewriteExceptAll.ruleName,
      RewriteIntersectAll.ruleName,
      ReplaceDistinctWithAggregate.ruleName,
      InsertVariantCanonicalizationInExpressions.ruleName,
      InsertVariantCanonicalizationInAggregate.ruleName,
      InsertVariantCanonicalizationInKeys.ruleName,
      PullupCorrelatedPredicates.ruleName,
      RewriteCorrelatedScalarSubquery.ruleName,
      RewritePredicateSubquery.ruleName,
      NormalizeFloatingNumbers.ruleName,
      ReplaceUpdateFieldsExpression.ruleName,
      RewriteLateralSubquery.ruleName,
      OptimizeSubqueries.ruleName,
      // EliminateSerialization inserts an exprId-preserving Alias around an ObjectType
      // attribute when it collapses a DeserializeToObject/SerializeFromObject pair; excluding
      // RemoveRedundantAliases leaves that Alias in place and leaks an ObjectType projection
      // into execution, which codegen and the interpreted projection cannot handle.
      RemoveRedundantAliases.ruleName)

  /**
   * Apply finish-analysis rules for the entire plan including all subqueries.
   */
  object FinishAnalysis extends Rule[LogicalPlan] {
    // Technically some of the rules in Finish Analysis are not optimizer rules and belong more
    // in the analyzer, because they are needed for correctness (e.g. ComputeCurrentTime).
    // However, because we also use the analyzer to canonicalized queries (for view definition),
    // we do not eliminate subqueries or compute current time in the analyzer.
    private val rules = Seq(
      EliminateResolvedHint,
      EliminateSubqueryAliases,
      EliminatePipeOperators,
      EliminateView,
      EliminateSQLFunctionNode,
      ReplaceExpressions,
      RewriteNonCorrelatedExists,
      PullOutGroupingExpressions,
      // Put `InsertMapSortInAggregate` after `PullOutGroupingExpressions`,
      // so grouping keys are attributes or literals. The rule also projects complex distinct
      // aggregate arguments before inserting `MapSort`.
      InsertMapSortInAggregate,
      InsertMapSortInRepartitionExpressions,
      ComputeCurrentTime,
      ReplaceCurrentLike(catalogManager),
      SpecialDatetimeValues,
      RewriteAsOfJoin,
      RewriteNearestByJoin,
      // Canonicalize the Variant comparisons a query writes before a later rule, such as
      // EvalInlineTables, ConvertToLocalRelation or ConstantFolding, can evaluate them. Analysis
      // has already evaluated the constant expressions of an inline table, so a comparison in
      // them is not canonicalized. The exception is a table that holds a CURRENT_LIKE expression
      // and no expression that only the running query can evaluate: EvalInlineTables evaluates
      // it, after this rule.
      InsertVariantCanonicalizationInExpressions,
      EvalInlineTables,
      EvalGapFillCurrentTimeValues,
      ReplaceTranspose,
      RewriteCollationJoin
    )

    override def apply(plan: LogicalPlan): LogicalPlan = {
      rules.foldLeft(plan) { case (sp, rule) => rule.apply(sp) }
        .transformAllExpressionsWithPruning(_.containsPattern(PLAN_EXPRESSION)) {
          case s: SubqueryExpression =>
            val Subquery(newPlan, _) = apply(Subquery.fromExpression(s))
            s.withNewPlan(newPlan)
        }
    }
  }

  /**
   * Optimize all the subqueries inside expression.
   */
  object OptimizeSubqueries extends Rule[LogicalPlan] {
    private def removeTopLevelSort(plan: LogicalPlan): LogicalPlan = {
      if (!plan.containsPattern(SORT)) {
        return plan
      }
      plan match {
        case Sort(_, _, child, _) => child
        case Project(fields, child) => Project(fields, removeTopLevelSort(child))
        case other => other
      }
    }

    private def optimizeSubquery(s: SubqueryExpression): SubqueryExpression = {
      val Subquery(newPlan, _) = Optimizer.this.execute(Subquery.fromExpression(s))
      // At this point we have an optimized subquery plan that we are going to attach
      // to this subquery expression. Here we can safely remove any top level sort
      // in the plan as tuples produced by a subquery are un-ordered.
      s.withNewPlan(removeTopLevelSort(newPlan))
    }

    // optimizes subquery expressions, ignoring row-level operation conditions
    def apply(plan: LogicalPlan): LogicalPlan = {
      plan.transformWithPruning(_.containsPattern(PLAN_EXPRESSION), ruleId) {
        case wd: WriteDelta => wd
        case rd: ReplaceData => rd
        case p => optimize(p)
      }
    }

    private def optimize(plan: LogicalPlan): LogicalPlan = plan.transformExpressionsWithPruning(
      _.containsPattern(PLAN_EXPRESSION), ruleId) {
      // Do not optimize DPP subquery, as it was created from optimized plan and we should not
      // optimize it again, to save optimization time and avoid breaking broadcast/subquery reuse.
      case d: DynamicPruningSubquery => d
      case s @ ScalarSubquery(
        PhysicalOperation(projections, predicates, a @ Aggregate(group, _, child, _)),
        _, _, _, _, mayHaveCountBug, _)
        if conf.getConf(SQLConf.DECORRELATE_SUBQUERY_PREVENT_CONSTANT_FOLDING_FOR_COUNT_BUG) &&
          mayHaveCountBug.nonEmpty && mayHaveCountBug.get =>
        // This is a subquery with an aggregate that may suffer from a COUNT bug.
        // Detailed COUNT bug detection is done at a later stage (e.g. in
        // RewriteCorrelatedScalarSubquery).
        // Make sure that the output plan always has the same aggregate node
        // (i.e., it is not being constant folded).
        // Note that this does not limit optimization opportunities for the subquery: after
        // decorrelation is done, the subquery's body becomes part of the main plan and all
        // optimization rules are applied again.
        val projectOverAggregateChild = Project(a.references.toSeq, child)
        val optimizedPlan = Optimizer.this.execute(Subquery.fromExpression(
          s.withNewPlan(projectOverAggregateChild)))
        assert(optimizedPlan.isInstanceOf[Subquery])
        val optimizedInput = optimizedPlan.asInstanceOf[Subquery].child

        assert(optimizedInput.output.size == projectOverAggregateChild.output.size)
        // We preserve the top aggregation, but its input has been optimized via
        // Optimizer.execute().
        // Make sure that the attributes still have IDs expected by the Aggregate node
        // by inserting a project if necessary.
        val needProject = projectOverAggregateChild.output.zip(optimizedInput.output).exists {
          case (oldAttr, newAttr) => oldAttr.exprId != newAttr.exprId
        }
        val optimizedAgg = if (needProject) {
          val updatedProjectList = projectOverAggregateChild.output.zip(optimizedInput.output).map {
            case (oldAttr, newAttr) => Alias(newAttr, newAttr.name)(exprId = oldAttr.exprId)
          }
          a.withNewChildren(Seq(Project(updatedProjectList, optimizedInput)))
        } else {
          // Remove the top-level project if it is trivial. We do it to minimize plan changes.
          optimizedInput match {
            case Project(projectList, input) if projectList.forall(_.isInstanceOf[Attribute]) =>
              a.withNewChildren(Seq(input))
            case _ => a.withNewChildren(Seq(optimizedInput))
          }
        }
        val newPlan = Project(projections,
          if (predicates.nonEmpty) Filter(predicates.reduce(And), optimizedAgg) else optimizedAgg
        )
        val needTopLevelProject = newPlan.output.zip(optimizedAgg.output).exists {
          case (oldAttr, newAttr) => oldAttr.exprId != newAttr.exprId
        }
        s.withNewPlan(
          if (needTopLevelProject) newPlan else newPlan.child
        )
      case s: Exists =>
        // For an EXISTS join, the subquery might be written as "SELECT * FROM ...".
        // If we optimize the subquery directly, column pruning may not be applied
        // effectively. To address this, we add an extra Project node that selects
        // only the columns referenced in the EXISTS join condition.
        // This ensures that column pruning can be performed correctly
        // during subquery optimization.
        val selectedRefrences =
          s.plan.output.filter(s.joinCond.flatMap(_.references).contains)
        val newPlan = if (selectedRefrences.nonEmpty) {
          s.withNewPlan(Project(selectedRefrences, s.plan))
        } else {
          s
        }
        optimizeSubquery(newPlan)
      case s: SubqueryExpression =>
        optimizeSubquery(s)
    }
  }

  /**
   * Update CTE reference stats.
   */
  object UpdateCTERelationStats extends Rule[LogicalPlan] {
    override def apply(plan: LogicalPlan): LogicalPlan = {
      if (!plan.isInstanceOf[Subquery] && plan.containsPattern(CTE)) {
        val statsMap = mutable.HashMap.empty[Long, Statistics]
        updateCTEStats(plan, statsMap)
      } else {
        plan
      }
    }

    private def updateCTEStats(
        plan: LogicalPlan,
        statsMap: mutable.HashMap[Long, Statistics]): LogicalPlan = plan match {
      case WithCTE(child, cteDefs) =>
        val newDefs = cteDefs.map { cteDef =>
          val newDef = updateCTEStats(cteDef, statsMap)
          statsMap.put(cteDef.id, newDef.stats)
          newDef.asInstanceOf[CTERelationDef]
        }
        WithCTE(updateCTEStats(child, statsMap), newDefs)
      case c: CTERelationRef =>
        statsMap.get(c.cteId).map(s => c.withNewStats(Some(s))).getOrElse(c)
      case _ if plan.containsPattern(CTE) =>
        plan
          .withNewChildren(plan.children.map(child => updateCTEStats(child, statsMap)))
          .transformExpressionsWithPruning(_.containsAllPatterns(PLAN_EXPRESSION, CTE)) {
            case e: SubqueryExpression =>
              e.withNewPlan(updateCTEStats(e.plan, statsMap))
          }
      case _ => plan
    }
  }

  /**
   * Override to provide additional rules for the operator optimization batch.
   */
  def extendedOperatorOptimizationRules: Seq[Rule[LogicalPlan]] = Nil

  /**
   * Override to provide additional rules that run in a single pass before the main
   * operator optimization fixed-point batch. Use this for rules that need to observe the plan
   * as it enters the operator-optimization fixed point (e.g., before FoldablePropagation or
   * ConstantFolding rewrite predicates).
   */
  def preOperatorOptimizationRules: Seq[Rule[LogicalPlan]] = Nil

  /**
   * Override to provide additional rules for early projection and filter pushdown to scans.
   */
  def earlyScanPushDownRules: Seq[Rule[LogicalPlan]] = Nil

  /**
   * Override to provide additional rules for rewriting plans after operator optimization rules and
   * before any cost-based optimization rules that depend on stats.
   */
  def preCBORules: Seq[Rule[LogicalPlan]] = Nil

  /**
   * Returns (defaultBatches - (excludedRules - nonExcludableRules)), the rule batches that
   * eventually run in the Optimizer.
   *
   * Implementations of this class should override [[defaultBatches]], and [[nonExcludableRules]]
   * if necessary, instead of this method.
   */
  final override def batches: Seq[Batch] = {
    val excludedRulesConf =
      conf.optimizerExcludedRules.toSeq.flatMap(Utils.stringToSeq)
    val excludedRules = excludedRulesConf.filter { ruleName =>
      val nonExcludable = nonExcludableRules.contains(ruleName)
      if (nonExcludable) {
        logWarning(log"Optimization rule '${MDC(LogKeys.RULE_NAME, ruleName)}' " +
          log"was not excluded from the optimizer because this rule is a non-excludable rule.")
      }
      !nonExcludable
    }
    if (excludedRules.isEmpty) {
      defaultBatches
    } else {
      defaultBatches.flatMap { batch =>
        val filteredRules = batch.rules.filter { rule =>
          val exclude = excludedRules.contains(rule.ruleName)
          if (exclude) {
            logInfo(log"Optimization rule '${MDC(LogKeys.RULE_NAME, rule.ruleName)}' " +
              log"is excluded from the optimizer.")
          }
          !exclude
        }
        if (batch.rules == filteredRules) {
          Some(batch)
        } else if (filteredRules.nonEmpty) {
          Some(Batch(batch.name, batch.strategy, filteredRules: _*))
        } else {
          logInfo(log"Optimization batch '${MDC(LogKeys.BATCH_NAME, batch.name)}' " +
            log"is excluded from the optimizer as all enclosed rules have been excluded.")
          None
        }
      }
    }
  }
}

/**
 * Remove useless DISTINCT:
 *   1. For some aggregate expression, e.g.: MAX and MIN.
 *   2. If the distinct semantics is guaranteed by child.
 *
 * This rule should be applied before RewriteDistinctAggregates.
 */
object EliminateDistinct extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsPattern(AGGREGATE)) {
    case agg: Aggregate =>
      agg.transformExpressionsWithPruning(_.containsPattern(AGGREGATE_EXPRESSION)) {
        case ae: AggregateExpression if ae.isDistinct &&
          isDuplicateAgnostic(ae.aggregateFunction) =>
          ae.copy(isDistinct = false)

        case ae: AggregateExpression if ae.isDistinct &&
          agg.child.distinctKeys.exists(
            _.subsetOf(ExpressionSet(ae.aggregateFunction.children.filterNot(_.foldable)))) =>
          ae.copy(isDistinct = false)
      }
  }

  def isDuplicateAgnostic(af: AggregateFunction): Boolean = af match {
    case _: Max => true
    case _: Min => true
    case _: BitAndAgg => true
    case _: BitOrAgg => true
    case _: CollectSet => true
    case _: First => true
    case _: Last => true
    case _ => false
  }
}

/**
 * Remove useless FILTER clause for aggregate expressions.
 * This rule should be applied before RewriteDistinctAggregates.
 */
object EliminateAggregateFilter extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformAllExpressionsWithPruning(
    _.containsAllPatterns(AGGREGATE_EXPRESSION, TRUE_OR_FALSE_LITERAL), ruleId)  {
    case ae @ AggregateExpression(_, _, _, Some(Literal.TrueLiteral), _) =>
      ae.copy(filter = None)
    case AggregateExpression(af: DeclarativeAggregate, _, _, Some(Literal.FalseLiteral), _) =>
      val initialProject = SafeProjection.create(af.initialValues)
      val evalProject = SafeProjection.create(af.evaluateExpression :: Nil, af.aggBufferAttributes)
      val initialBuffer = initialProject(EmptyRow)
      val internalRow = evalProject(initialBuffer)
      Literal.create(internalRow.get(0, af.dataType), af.dataType)
    case AggregateExpression(af: ImperativeAggregate, _, _, Some(Literal.FalseLiteral), _) =>
      val buffer = new SpecificInternalRow(af.aggBufferAttributes.map(_.dataType))
      af.initialize(buffer)
      Literal.create(af.eval(buffer), af.dataType)
  }
}

/**
 * Remove redundant aliases from a query plan. A redundant alias is an alias that does not change
 * the name or metadata of a column, and does not deduplicate it.
 */
object RemoveRedundantAliases extends Rule[LogicalPlan] {

  /**
   * Create an attribute mapping from the old to the new attributes. This function will only
   * return the attribute pairs that have changed.
   */
  private def createAttributeMapping(current: LogicalPlan, next: LogicalPlan)
      : Seq[(Attribute, Attribute)] = {
    current.output.zip(next.output).filterNot {
      case (a1, a2) => a1.semanticEquals(a2)
    }
  }

  /**
   * Remove the top-level alias from an expression when it is redundant.
   */
  private def removeRedundantAlias(e: Expression, excludeList: AttributeSet): Expression = e match {
    // Alias with metadata can not be stripped, or the metadata will be lost.
    // If the alias name is different from attribute name, we can't strip it either, or we
    // may accidentally change the output schema name of the root plan.
    case a @ Alias(attr: Attribute, name)
      if !excludeList.contains(attr) &&
          !excludeList.contains(a) &&
          name == attr.name =>

      val metadata = a.metadata
      val attrMetadata = attr.metadata
      if (metadata == attrMetadata) {
        // The alias is truly redundant, remove it.
        attr
      } else if (attrMetadata.contains(AUTO_GENERATED_ALIAS) &&
          metadata == attrMetadata.withKeyRemoved(AUTO_GENERATED_ALIAS)) {
        // The AUTO_GENERATED_ALIAS is not propagating to a view, so it is ok to remove it.
        // With that key removed, the alias is now redundant, remove it.
        attr.withMetadata(metadata)
      } else {
        a
      }

    case a => a
  }

  /**
   * A protected branch keeps every alias. An ObjectType alias is still removed when
   * `removeRedundantAlias` can remove it, i.e. when its attribute and its own exprId are not part
   * of an excluded output, so an ObjectType projection does not reach execution.
   */
  private def protectedClean(e: Expression, excluded: AttributeSet): Expression = e match {
    case a @ Alias(attr: Attribute, _) if attr.dataType.isInstanceOf[ObjectType] =>
      removeRedundantAlias(a, excluded)
    case other => other
  }

  /**
   * Whether `plan`'s top node re-aliases an attribute that the same node also outputs, i.e. a
   * branch that is walked in protected mode. Only the top node is examined, so a re-aliasing
   * `Project` below a barrier, below a `Sort` or below any other node is not detected and gets no
   * protection. Removability is not checked either, so this can be true for an alias that
   * `removeRedundantAlias` always keeps.
   *
   * The `Window` arm can only match a hand-built plan: the analyzer puts only
   * `Alias(window: WindowExpression, _)` into `windowExpressions`, and `Window.output` already
   * contains the child's attributes. It is kept to mirror the nodes `removeRedundantAlias` cleans.
   */
  private def hasDuplicateTopAlias(plan: LogicalPlan): Boolean = {
    def aliasesOutputAttribute(
        exprs: Seq[NamedExpression],
        outputSet: AttributeSet): Boolean = exprs.exists {
      case Alias(attr: Attribute, _) => outputSet.contains(attr)
      case _ => false
    }
    plan match {
      case p: Project => aliasesOutputAttribute(p.projectList, p.outputSet)
      case a: Aggregate => aliasesOutputAttribute(a.aggregateExpressions, a.outputSet)
      case w: Window => aliasesOutputAttribute(w.windowExpressions, w.outputSet)
      case _ => false
    }
  }

  /**
   * Remove redundant alias expression from a LogicalPlan and its subtree.
   * A set of excludes is used to prevent the removal of:
   * - seemingly redundant aliases used to deduplicate the input for a (self) join,
   * - top-level subquery attributes and
   * - attributes of a Union's first child
   *
   * `protectOutput` says that this node and every branch of every [[Union]] below it keep all
   * of their aliases, except an ObjectType alias that `removeRedundantAlias` can remove, so that
   * a subtree stays identical to the same subtree in another branch and its exchanges still
   * canonicalize. Two kinds of branch set it:
   * - a branch whose top node re-aliases an attribute it also outputs,
   * - a later branch that holds a nested [[Union]] and whose stripped output repeats an `ExprId`.
   * Every [[Union]] below such a branch passes the flag to all of its branches, so the flag only
   * makes two subtrees identical when both of them are protected.
   */
  private def removeRedundantAliases(
      plan: LogicalPlan,
      excluded: AttributeSet,
      protectOutput: Boolean = false): LogicalPlan = {
    if (!plan.containsPattern(ALIAS)) {
      return plan
    }
    plan match {
      // We want to keep the same output attributes for subqueries. This means we cannot remove
      // the aliases that produce these attributes
      case Subquery(child, correlated) =>
        Subquery(removeRedundantAliases(child, excluded ++ child.outputSet, protectOutput),
          correlated)

      // A join has to be treated differently, because the left and the right side of the join are
      // not allowed to use the same attributes. We use an exclude list to prevent us from creating
      // a situation in which this happens; the rule will only remove an alias if its child
      // attribute is not on the black list.
      case Join(left, right, joinType, condition, hint) =>
        val newLeft = removeRedundantAliases(left, excluded ++ right.outputSet, protectOutput)
        val newRight =
          removeRedundantAliases(right, excluded ++ newLeft.outputSet, protectOutput)
        val mapping = AttributeMap(
          createAttributeMapping(left, newLeft) ++
          createAttributeMapping(right, newRight))
        val newCondition = condition.map(_.transform {
          case a: Attribute => mapping.getOrElse(a, a)
        })
        Join(newLeft, newRight, joinType, newCondition, hint)

      case u: Union =>
        // The first branch that is not protected gets the first child's exclusions. A protected
        // branch does not consume the flag.
        var first = true
        u.withNewChildren(u.children.map { child =>
          if (!child.containsPattern(ALIAS)) {
            first = false
            child
          } else if (protectOutput || (conf.unionIsResolvedWhenDuplicatesPerChildResolved &&
              hasDuplicateTopAlias(child))) {
            // An enclosing protected branch, or a branch whose top node re-aliases an attribute
            // it also outputs. Keep every alias, so the branch stays identical to its copies in
            // other branches; only the ObjectType alias is removed below.
            removeRedundantAliases(child, excluded ++ child.outputSet, protectOutput = true)
          } else if (first) {
            first = false
            // `Union` inherits its first child's outputs. We don't remove those aliases from the
            // first child's tree that prevent aliased attributes to appear multiple times in the
            // `Union`'s output. A parent projection node on the top of an `Union` with
            // non-unique output attributes could return incorrect result.
            removeRedundantAliases(child, excluded ++ child.outputSet, protectOutput)
          } else {
            // We don't need to exclude those attributes that `Union` inherits from its first
            // child.
            val branchExcluded = excluded -- u.children.head.outputSet
            val newChild = removeRedundantAliases(child, branchExcluded, protectOutput)
            if (conf.unionIsResolvedWhenDuplicatesPerChildResolved &&
                child.outputSet.size == child.output.size &&
                newChild.outputSet.size < newChild.output.size) {
              // Stripping repeated an ExprId in the branch output, which would make the `Union`
              // unresolved. Walk the branch once more with its whole output protected; the
              // output is then distinct.
              //
              // A nested Union makes that walk recursive: its own colliding later branch is
              // repaired by walking its subtree again. A Union's width is linear (each later
              // branch is walked once), but every nesting level can double the walks, so keeping
              // only the output aliases costs O(width * 2^depth). Protected mode keeps every
              // alias in the subtree, so nested Unions are visited once and the cost stays
              // O(width * depth^2). Use it only when the branch contains a nested Union;
              // otherwise the output-only repair is linear in width and keeps the plan smaller.
              if (child.exists(_.isInstanceOf[Union])) {
                removeRedundantAliases(
                  child, excluded ++ child.outputSet, protectOutput = true)
              } else {
                removeRedundantAliases(
                  child, branchExcluded ++ child.outputSet, protectOutput)
              }
            } else {
              newChild
            }
          }
        })

      case _ =>
        val subQueryAttributes = if (conf.getConf(SQLConf
          .EXCLUDE_SUBQUERY_EXP_REFS_FROM_REMOVE_REDUNDANT_ALIASES)) {
          // Collect the references for all the subquery expressions in the plan.
          AttributeSet.fromAttributeSets(plan.expressions.flatMap { e =>
            e.collect {
              case s: SubqueryExpression => s.references
            }
          })
        } else {
          AttributeSet.empty
        }

        // Remove redundant aliases in the subtree(s).
        val currentNextAttrPairs = mutable.Buffer.empty[(Attribute, Attribute)]
        val newNode = plan.mapChildren { child =>
          val newChild =
            removeRedundantAliases(child, excluded ++ subQueryAttributes, protectOutput)
          currentNextAttrPairs ++= createAttributeMapping(child, newChild)
          newChild
        }

        val mapping = AttributeMap(currentNextAttrPairs)

        // Create a an expression cleaning function for nodes that can actually produce redundant
        // aliases, use identity otherwise.
        val clean: Expression => Expression = plan match {
          case _: Project | _: Aggregate | _: Window if protectOutput =>
            protectedClean(_, excluded)
          case _: Project => removeRedundantAlias(_, excluded)
          case _: Aggregate => removeRedundantAlias(_, excluded)
          case _: Window => removeRedundantAlias(_, excluded)
          case _ => identity[Expression]
        }

        // Transform the expressions.
        newNode.mapExpressions { expr =>
          clean(expr.transform {
            case a: Attribute => mapping.get(a).map(_.withName(a.name)).getOrElse(a)
          })
        }
    }
  }

  def apply(plan: LogicalPlan): LogicalPlan = removeRedundantAliases(plan, AttributeSet.empty)
}

/**
 * Remove no-op operators from the query plan that do not make any modifications.
 */
object RemoveNoopOperators extends Rule[LogicalPlan] {

  def apply(plan: LogicalPlan): LogicalPlan = plan.transformUpWithPruning(
    _.containsAnyPattern(PROJECT, WINDOW), ruleId) {
    // Eliminate no-op Projects
    case p @ Project(projectList, child) if child.sameOutput(p) =>
      val newChild = child match {
        case p: Project =>
          p.copy(projectList = restoreOriginalOutputNames(p.projectList, projectList.map(_.name)))
        case agg: Aggregate =>
          agg.copy(aggregateExpressions =
            restoreOriginalOutputNames(agg.aggregateExpressions, projectList.map(_.name)))
        case _ =>
          child
      }
      if (newChild.output.zip(projectList).forall { case (a1, a2) => a1.name == a2.name }) {
        newChild
      } else {
        p
      }

    // Eliminate no-op Window
    case w: Window if w.windowExpressions.isEmpty => w.child
  }
}

/**
 * Smplify the children of `Union` or remove no-op `Union` from the query plan that
 * do not make any modifications to the query.
 */
object RemoveNoopUnion extends Rule[LogicalPlan] {
  /**
   * This only removes the `Project` that has only attributes or aliased attributes
   * from its child.
   */
  private def removeAliasOnlyProject(plan: LogicalPlan): LogicalPlan = plan match {
    case p @ Project(projectList, child) =>
      val aliasOnly = projectList.length == child.output.length &&
        projectList.zip(child.output).forall {
          case (Alias(left: Attribute, _), right) => left.semanticEquals(right)
          case (left: Attribute, right) => left.semanticEquals(right)
          case _ => false
        }
      if (aliasOnly) {
        child
      } else {
        p
      }
    case _ => plan
  }

  private def simplifyUnion(u: Union): LogicalPlan = {
    val uniqueChildren = mutable.ArrayBuffer.empty[LogicalPlan]
    val uniqueChildrenKey = mutable.HashSet.empty[LogicalPlan]

    u.children.foreach { c =>
      val key = removeAliasOnlyProject(c).canonicalized
      if (!uniqueChildrenKey.contains(key)) {
        uniqueChildren += c
        uniqueChildrenKey += key
      }
    }
    if (uniqueChildren.size == 1) {
      u.children.head
    } else {
      u.copy(children = uniqueChildren.toSeq)
    }
  }

  def apply(plan: LogicalPlan): LogicalPlan = plan.transformUpWithPruning(
    _.containsAllPatterns(DISTINCT_LIKE, UNION)) {
    case d @ Distinct(u: Union) =>
      d.withNewChildren(Seq(simplifyUnion(u)))
    case d @ Deduplicate(_, u: Union, _) =>
      d.withNewChildren(Seq(simplifyUnion(u)))
    case d @ DeduplicateWithinWatermark(_, u: Union, _) =>
      d.withNewChildren(Seq(simplifyUnion(u)))
  }
}

/**
 * Pushes down [[LocalLimit]] beneath UNION ALL, OFFSET and joins.
 */
object LimitPushDown extends Rule[LogicalPlan] {

  // A GlobalLimit over unordered rows can keep any of them, so a smaller LocalLimit can replace it.
  // Over a global Sort it keeps the top rows, but a LocalLimit keeps the first rows of each
  // partition, so it stays. A caller that only needs to know whether `plan` is empty can drop it.
  private def stripGlobalLimitIfPresent(
      plan: LogicalPlan,
      keepOrderedLimit: Boolean = true): LogicalPlan = {
    plan match {
      case GlobalLimit(_, child)
          if keepOrderedLimit && child.containsPattern(SORT) && outputsGlobalSortOrder(child) =>
        plan
      case GlobalLimit(_, child) => child
      case _ => plan
    }
  }

  // Whether `plan` outputs the rows of a global Sort in the sort order.
  private def outputsGlobalSortOrder(plan: LogicalPlan): Boolean = plan match {
    case s: Sort => s.global
    case p: OrderPreservingUnaryNode => outputsGlobalSortOrder(p.child)
    // A Python UDF evaluation returns each row in the order it read it.
    case p: BaseEvalPython => outputsGlobalSortOrder(p.child)
    case _ => false
  }

  private def maybePushLocalLimit(
      limitExp: Expression,
      plan: LogicalPlan,
      keepOrderedLimit: Boolean = true): LogicalPlan = {
    (limitExp, plan.maxRowsPerPartition) match {
      case (IntegerLiteral(newLimit), Some(childMaxRows)) if newLimit < childMaxRows =>
        // If the child has a cap on max rows per partition and the cap is larger than
        // the new limit, put a new LocalLimit there.
        LocalLimit(limitExp, stripGlobalLimitIfPresent(plan, keepOrderedLimit))

      case (_, None) =>
        // If the child has no cap, put the new LocalLimit.
        LocalLimit(limitExp, stripGlobalLimitIfPresent(plan, keepOrderedLimit))

      case _ =>
        // Otherwise, don't put a new LocalLimit.
        plan
    }
  }

  // Pushes `LocalLimit(1)` below a group-only Aggregate under `LIMIT 1` and replaces the Aggregate
  // with a Project of its child. If that Project would read float/double keys that the Aggregate
  // normalizes, the Aggregate is kept, with the limit still pushed below it.
  private def pushLimitOneThroughGroupOnlyAggregate(
      limitExpr: Expression,
      agg: Aggregate): LogicalPlan = {
    if (!NormalizeFloatingNumbers.readsNormalizedKeys(agg, agg.aggregateExpressions)) {
      val newAgg = EliminateSorts(agg.copy(child = LocalLimit(limitExpr, agg.child)))
        .asInstanceOf[Aggregate]
      Project(newAgg.aggregateExpressions, newAgg.child)
    } else if (agg.child.maxRowsPerPartition.exists(_ <= 1)) {
      agg
    } else {
      EliminateSorts(agg.copy(child = LocalLimit(limitExpr, agg.child)))
    }
  }

  private def pushLocalLimitThroughJoin(limitExpr: Expression, join: Join): Join = {
    join.joinType match {
      case RightOuter if join.condition.nonEmpty =>
        join.copy(right = maybePushLocalLimit(limitExpr, join.right))
      case LeftOuter if join.condition.nonEmpty =>
        join.copy(left = maybePushLocalLimit(limitExpr, join.left))
      case _: InnerLike | RightOuter | LeftOuter | FullOuter if join.condition.isEmpty =>
        join.copy(
          left = maybePushLocalLimit(limitExpr, join.left),
          right = maybePushLocalLimit(limitExpr, join.right))
      case LeftSemi | LeftAnti if join.condition.isEmpty =>
        join.copy(left = maybePushLocalLimit(limitExpr, join.left))
      case _ => join
    }
  }

  def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsAnyPattern(LIMIT, LEFT_SEMI_OR_ANTI_JOIN), ruleId) {
    // Adding extra Limits below UNION ALL for children which are not Limit or do not have Limit
    // descendants whose maxRow is larger. This heuristic is valid assuming there does not exist any
    // Limit push-down rule that is unable to infer the value of maxRows.
    // Note: right now Union means UNION ALL, which does not de-duplicate rows, so it is safe to
    // pushdown Limit through it. Once we add UNION DISTINCT, however, we will not be able to
    // pushdown Limit.
    case LocalLimit(exp, u: Union) =>
      LocalLimit(exp, u.copy(children = u.children.map(maybePushLocalLimit(exp, _))))

    // If limit node is present, we should propagate it down to UnionLoop, so that it is later
    // propagated to UnionLoopExec.
    case LocalLimit(IntegerLiteral(limit), p @ Project(_, ul: UnionLoop)) =>
      p.copy(child = ul.copy(limit = Some(limit)))
    case LocalLimit(IntegerLiteral(limit), ul: UnionLoop) =>
      ul.copy(limit = Some(limit))

    // Add extra limits below JOIN:
    // 1. For LEFT OUTER and RIGHT OUTER JOIN, we push limits to the left and right sides
    //    respectively if join condition is not empty.
    // 2. For INNER, CROSS JOIN and OUTER JOIN, we push limits to both the left and right sides if
    //    join condition is empty.
    // 3. For LEFT SEMI and LEFT ANTI JOIN, we push limits to the left side if join condition
    //    is empty.
    // It's not safe to push limits below FULL OUTER JOIN with join condition in the general case
    // without a more invasive rewrite. We also need to ensure that this limit pushdown rule will
    // not eventually introduce limits on both sides if it is applied multiple times. Therefore:
    //   - If one side is already limited, stack another limit on top if the new limit is smaller.
    //     The redundant limit will be collapsed by the CombineLimits rule.
    case LocalLimit(exp, join: Join) =>
      LocalLimit(exp, pushLocalLimitThroughJoin(exp, join))
    // There is a Project between LocalLimit and Join if they do not have the same output.
    case LocalLimit(exp, project @ Project(_, join: Join)) =>
      LocalLimit(exp, project.copy(child = pushLocalLimitThroughJoin(exp, join)))
    // Push down limit 1 through Aggregate and turn Aggregate into Project if it is group only.
    case Limit(le @ IntegerLiteral(1), a: Aggregate) if a.groupOnly =>
      Limit(le, pushLimitOneThroughGroupOnlyAggregate(le, a))
    case Limit(le @ IntegerLiteral(1), p @ Project(_, a: Aggregate)) if a.groupOnly =>
      Limit(le, p.copy(child = pushLimitOneThroughGroupOnlyAggregate(le, a)))
    // Merge offset value and limit value into LocalLimit and pushes down LocalLimit through Offset.
    case LocalLimit(le, Offset(oe, grandChild)) =>
      Offset(oe, LocalLimit(Add(le, oe), grandChild))
    // Push down local limit 1 if join type is LeftSemiOrAnti and join condition is empty. Only
    // whether the right side is empty matters, so its GlobalLimit can go even over a Sort.
    case j @ Join(_, right, LeftSemiOrAnti(_), None, _) if !right.maxRows.exists(_ <= 1) =>
      j.copy(right = maybePushLocalLimit(Literal(1, IntegerType), right, keepOrderedLimit = false))
    // Push down limits through Python UDFs.
    case LocalLimit(le, udf: BatchEvalPython) =>
      LocalLimit(le, udf.copy(child = maybePushLocalLimit(le, udf.child)))
    case LocalLimit(le, p @ Project(_, udf: BatchEvalPython)) =>
      LocalLimit(le, p.copy(child = udf.copy(child = maybePushLocalLimit(le, udf.child))))
    case LocalLimit(le, udf: ArrowEvalPython) =>
      LocalLimit(le, udf.copy(child = maybePushLocalLimit(le, udf.child)))
    case LocalLimit(le, p @ Project(_, udf: ArrowEvalPython)) =>
      LocalLimit(le, p.copy(child = udf.copy(child = maybePushLocalLimit(le, udf.child))))
    case LocalLimit(le, udf: ExecuteExternalUDF) =>
      LocalLimit(le, udf.copy(child = maybePushLocalLimit(le, udf.child)))
    case LocalLimit(le, p @ Project(_, udf: ExecuteExternalUDF)) =>
      LocalLimit(le, p.copy(child = udf.copy(child = maybePushLocalLimit(le, udf.child))))
  }
}

/**
 * Attempt to convert UDFS to Catalyst expressions.
 */
object ConvertToCatalyst extends Rule[LogicalPlan] with PredicateHelper {
  def apply(plan: LogicalPlan): LogicalPlan = {
    // Short circuit if there are no Transpiled Python UDFs in the plan.
    if (!plan.containsPattern(TRANSPILED_PYTHON_UDF)) {
      return plan
    }
    // Traverse subquery plans too: this batch runs Once, and later rules (e.g.
    // PullupCorrelatedPredicates) can move expressions from a subquery into the
    // outer plan, so an Unevaluable TranspiledPythonUDF left inside a subquery
    // here could otherwise escape and reach execution un-stripped.
    plan.transformDownWithSubqueriesAndPruning(
      _.containsPattern(TRANSPILED_PYTHON_UDF), ruleId) {
      // A fast path, not a correctness guard -- `convertOperator` hands back an operator it finds
      // nothing to do in. The pruning above only skips subtrees, so every Filter and Sort between
      // the root and a call lands here. The bit is the cheap reject, cached per node; the walk then
      // also rejects an operator whose only call sits in a subquery, since a SubqueryExpression
      // reports its inner plan's bits while `Expression.exists` does not descend into the plan.
      case p if !p.expressions.exists { e =>
        e.containsPattern(TRANSPILED_PYTHON_UDF) && e.exists(_.isInstanceOf[TranspiledPythonUDF])
      } => p

      case p => convertOperator(keepCartesianGuard(p))
    }
  }

  /**
   * With `spark.sql.crossJoin.enabled=false`, hands back to Python every call that spans both
   * sides of a join with no other condition spanning them, so CheckCartesianProducts still fails
   * the query (SPARK-58780).
   *
   * Interpreted, such a call cannot be evaluated by the join, so ExtractPythonUDFFromJoinCondition
   * pulls it out into a Filter above a join with no condition, and the check raises. Lowered, it is
   * a native expression that reads both sides, which is all the check looks for -- but no join key
   * can be extracted from it, so the planner still picks a CartesianProduct and the query runs
   * quadratic in silence. Keeping the Python UDF keeps the error users asked for.
   *
   * Covers the call in the join's own condition and in a Filter above it (`join(...).where(...)`,
   * or a comma join in SQL), which predicate pushdown later moves into the join. A key that only
   * arrives from further away, e.g. a Filter above this one, is not seen here, so that call stays
   * interpreted when it could have been lowered: slower, but no different from transpilation off.
   */
  private def keepCartesianGuard(p: LogicalPlan): LogicalPlan = {
    // The join types CheckCartesianProducts checks. An explicit Cross join is allowed to be one.
    def checked(j: Join): Boolean = j.joinType match {
      case Inner | LeftOuter | RightOuter | FullOuter => true
      case _ => false
    }
    def spans(e: Expression, j: Join): Boolean =
      e.references.exists(j.left.outputSet.contains) &&
        e.references.exists(j.right.outputSet.contains)
    def keepPython(cond: Expression, joins: Seq[Join], joinConds: Seq[Expression]): Expression = {
      val conjuncts = splitConjunctivePredicates(cond)
      // The joins that only a Python UDF ties together, transpiled or not. Interpreted, a conjunct
      // holding one is pulled out of the join, so it is no key to the check either way.
      val unkeyed = joins.filter { j =>
        !(conjuncts ++ joinConds).exists(c => spans(c, j) && !c.exists { e =>
          isScalarPythonUDF(e) && spans(e, j)
        })
      }
      // Only the call itself goes back to Python. Its arguments are left for `convertOperator`,
      // which may still lower a nested call that reads one side.
      def strip(e: Expression): Expression = e match {
        case s: TranspiledPythonUDF if unkeyed.exists(spans(s, _)) => s.pythonUDFExpr
        case other if other.containsPattern(TRANSPILED_PYTHON_UDF) => other.mapChildren(strip)
        case other => other
      }
      if (unkeyed.isEmpty) cond else strip(cond)
    }
    if (conf.crossJoinEnabled) {
      p
    } else {
      p match {
        case j @ Join(_, _, _, Some(cond), _) if checked(j) =>
          j.copy(condition = Some(keepPython(cond, Seq(j), Nil)))
        case f @ Filter(cond, child) =>
          val joins = child.collect { case j: Join if checked(j) => j }
          if (joins.isEmpty) {
            f
          } else {
            f.copy(condition = keepPython(cond, joins, joins.flatMap(_.condition)
              .flatMap(splitConjunctivePredicates)))
          }
        case other => other
      }
    }
  }

  /**
   * Whether the call still has its arguments. An analyzer rule may replace the Python UDF with an
   * attribute -- `PullOutNondeterministic` does, for a nondeterministic call in an operator that
   * cannot hold one -- and then [[TranspiledPythonUDF.arguments]] is empty while the option still
   * refers to them by position. There is nothing to substitute, so the attribute stands.
   */
  private def callIsIntact(s: TranspiledPythonUDF): Boolean = s.pythonUDFExpr match {
    case _: PythonFuncExpression => true
    case agg: AggregateExpression => agg.aggregateFunction.isInstanceOf[PythonFuncExpression]
    case _ => false
  }

  /**
   * Converts the calls in one operator, putting an argument the body reads more than once in a
   * column on the operator's child so we compute it once a row instead of once a read
   * (SPARK-58626). Three operators can't hold that Project, and a call under one of them that owes
   * an evaluation keeps the interpreted Python UDF instead:
   *
   *  - More than one child: we'd have to pick a side.
   *  - A Command: the Project hides the relation DataSourceV2Strategy looks for, and
   *    `DELETE FROM t WHERE udf(a + 1) > 0` becomes an internal error.
   *  - An Aggregate: a result expression no aggregate function wraps has to be built from the
   *    grouping expressions, and a column is not one, so `groupBy(a + 1).agg(udf(a + 1))` would
   *    fail MISSING_AGGREGATION. Splitting the Aggregate to make room was tried and reverted: it
   *    reshapes correlated subqueries, which broke `splitSubquery` on a HAVING and flipped
   *    COUNT-bug handling, for a column in one uncommon shape.
   *  - Anything whose child is an Aggregate, for the second half of that same trap:
   *    `splitSubquery` finds a subquery's Aggregate by matching `Filter(_, Aggregate)`, so a
   *    Project in between hides it and the COUNT bug goes unhandled. Measured on
   *    `HAVING udf(count(*) + 1) > 0`: the outer rows that match nothing came back dropped where
   *    the same plan without the column returns them. It runs before the pushdown that would
   *    collapse the Project away, so being invisible later is no help.
   *
   * MergeRows is on neither list, on purpose. Its instructions are first-match-wins, so a column
   * runs `WHEN ... AND udf(a / b) > 0` for every row of the join -- but so does the interpreted
   * UDF, which computes its inputs below MergeRows and raises on an unmatched row under ANSI today.
   * Turning it down there is what would diverge.
   */
  private def convertOperator(p: LogicalPlan): LogicalPlan =
    // A column widens the operator's child, and we only learn whether this operator's output is a
    // widening of its child's after building it. When it isn't, convert again without columns
    // rather than fail the query: `preEvaluate` says yes to every single-child operator that is not
    // a Command or an Aggregate, a longer list than anyone has thought about -- Window, Generate,
    // Expand, CollectMetrics, ScriptTransformation, whatever an extension adds.
    convertOperator(p, withColumns = true).getOrElse(convertOperator(p, withColumns = false).get)

  private def convertOperator(p: LogicalPlan, withColumns: Boolean): Option[LogicalPlan] = {
    val extraColumns = mutable.ArrayBuffer.empty[Alias]
    val columnByKey = mutable.HashMap.empty[ShareKey, Alias]
    // Per call *node*, by identity: an operator can hold one node in two expression slots -- Window
    // copies its spec into every WindowSpecDefinition, MergeRows has five -- and each slot is
    // visited on its own. Minting an id per visit gave one call two columns, so two draws. A plain
    // counter, not an ExprId: nothing outside the sharing key ever reads it, and `newExprId` would
    // bump the global counter for every call we merely looked at.
    var nextCallId = 0L
    val callIds = new java.util.IdentityHashMap[TranspiledPythonUDF, java.lang.Long]()
    val preEvaluate: Option[PreEvaluate] =
      if (withColumns && p.children.length == 1 && !p.isInstanceOf[Command] &&
          !p.isInstanceOf[Aggregate] && !p.children.head.isInstanceOf[Aggregate]) {
        val child = p.children.head
        // Once per operator, not once per call: an operator can hold several, and this walks the
        // whole child plan. See `canPlaceColumn`, which is the only reader.
        lazy val joinBelow = child.exists(_.isInstanceOf[Join])
        Some((call, args, option) => {
          val callId = callIds.computeIfAbsent(call, _ => { nextCallId += 1; nextCallId })
          def keyOf(index: Int): ShareKey = shareKey(args(index), callId, index)
          val reads = TranspiledUDFParameter.referencedIndexes(option)
          val readsPerKey = reads.groupBy(keyOf).map { case (k, is) => k -> is.length }
          val owed = mustPreEvaluate(args, option)
          // Read more than once under one key and not cheap to repeat. That covers everything we
          // owe (`owed` counts reads of one index; a key only ever merges indexes together, so its
          // count is at least as high) plus what is merely worth sharing: two parameters holding
          // equal arguments, each read once. Not every repeat earns a column -- a pointless Project
          // sticks around under anything CollapseProject can't merge through, and stops
          // SpecialLimits matching `Project(_, Sort(...))` for TakeOrderedAndProjectExec.
          val shared = reads.distinct.filter { index =>
            readsPerKey(keyOf(index)) > 1 && !cheapToRepeat(args(index)) &&
              canPlaceColumn(args(index), child, joinBelow)
          }
          if (!owed.forall(shared.contains)) {
            // Something we owe one evaluation has nowhere to go, so hand the call back to Python,
            // which evaluates each of its inputs once wherever it sits.
            None
          } else if (shared.isEmpty) {
            Some(TranspiledUDFParameter.substitute(option, args))
          } else {
            val byIndex = shared.map { index =>
              // The ExprId goes in the name: numbering per operator would give two operators
              // each a `_udf_param_0`, which makes a plan string ambiguous. Same reason
              // RewriteWithExpression has USE_COMMON_EXPR_ID_FOR_ALIAS.
              index -> columnByKey.getOrElseUpdate(keyOf(index), {
                val exprId = NamedExpression.newExprId
                val alias = Alias(args(index), s"_udf_param_${exprId.id}")(exprId)
                extraColumns += alias
                alias
              })
            }.toMap
            Some(TranspiledUDFParameter.substitute(
              option, i => byIndex.get(i).map(_.toAttribute).getOrElse(args(i))))
          }
        })
      } else {
        None
      }
    // Enter each expression at its root rather than at the first TranspiledPythonUDF in it, so
    // that `applyExpr` sees every node on the way down and can thread `parentIsUdf`. Starting
    // at the node itself would report no enclosing UDF even when a PythonUDF wraps it, and the
    // batch pipeline the flag exists to protect would be split anyway.
    val converted = p.mapExpressions {
      case e if e.containsPattern(TRANSPILED_PYTHON_UDF) =>
        applyExpr(e, parentIsUdf = false, preEvaluate, inLambda = false)
      case e => e
    }
    // A call turned down can orphan a column registered for an argument of its own. Drop those:
    // an unread column still computes, and under ANSI can raise on a row nothing looked at.
    val read = AttributeSet(converted.expressions.flatMap(_.references))
    val columns = extraColumns.filter(a => read.contains(a.toAttribute)).toSeq
    if (columns.isEmpty) {
      Some(converted)
    } else {
      val child = p.children.head
      val widened = converted.withNewChildren(Seq(Project(child.output ++ columns, child)))
      // A Filter passes its child's output straight up, so it carries our columns now. Project them
      // back off to keep the schema. The checks are the two RewriteWithExpression asserts, as a
      // condition: we only ever append, so an operator whose output shrinks or loses an attribute
      // is one we should not have offered a column to.
      if (p.output.length > widened.output.length || !p.outputSet.subsetOf(widened.outputSet)) {
        None
      } else if (p.output.length < widened.output.length) {
        Some(Project(p.output, widened))
      } else {
        Some(widened)
      }
    }
  }

  /**
   * What decides whether two parameters share a column: an equal argument of equal nullability, or
   * nothing -- a nondeterministic argument keys on the call it belongs to and its position in it.
   */
  private sealed trait ShareKey
  // Nullability rides along because `canonicalized` drops it: an AttributeReference canonicalizes
  // to `AttributeReference("none", dataType)(exprId)`, so `a#5` nullable and `a#5` not would
  // otherwise share one column, and a body coerced against the nullable one would read a column
  // declared without nulls -- enough for NullPropagation to fold an `IsNull` to false.
  private case class DeterministicKey(canonical: Expression, nullable: Boolean) extends ShareKey
  // A call id, not just the parameter index: `f(rand())` and `g(rand())` in one operator would
  // otherwise collide on one column. `f(rand(), rand())` owes two draws, and so do two calls that
  // each pass their own `rand()`.
  private case class NondeterministicKey(callId: Long, index: Int) extends ShareKey

  // One key per distinct deterministic argument in the operator: `f(a + 1, a + 1)` computes
  // `a + 1` once, and two calls that each read it more than once share the column. The read
  // count is still per call -- a call reading it once keeps its own copy, one evaluation.
  private def shareKey(arg: Expression, callId: Long, index: Int): ShareKey =
    if (arg.deterministic) DeterministicKey(arg.canonicalized, arg.nullable)
    else NondeterministicKey(callId, index)

  /**
   * Whether `arg` can sit in a Project on `child`. Four ways it can't:
   *
   *  - It reads something the child doesn't output. `f(g(x))` is the one you hit: `f`'s
   *    argument is `g`'s column, which this Project is still defining.
   *  - It's an aggregate, window function or generator. Only PlanHelper can say, and
   *    only about a Project, so this one is asked with a throwaway alias.
   *  - It has an OuterReference and decorrelation is off, where the fallback rewrites
   *    Filters only and would strand it. Both confs, since EXISTS and IN switch on
   *    their own even while the global one is on.
   *  - It still holds an enclosing call's reference, which only that call can
   *    substitute, and only while the reference is in the option body.
   *
   * A nondeterministic column anywhere above a Join takes the join's condition down with
   * it: PushPredicateThroughNonJoin pushes nothing through a Project holding a
   * nondeterministic field, so a Filter above it never reaches the Join and
   * `where t1.a = t2.a and udf(rand()) < 2` plans as a cartesian product. Below anywhere,
   * not just at the child -- one `select` in between is enough, and the Filter can sit
   * above whatever we are rewriting.
   *
   * `joinBelow` is by name so a deterministic argument never pays for the walk behind it.
   */
  private def canPlaceColumn(arg: Expression, child: LogicalPlan, joinBelow: => Boolean): Boolean =
    (arg.deterministic || !joinBelow) &&
      arg.references.subsetOf(child.outputSet) &&
      PlanHelper.specialExpressionsInUnsupportedOperator(
        // A fixed id, not `newExprId`: this alias is thrown away with the Project and
        // PlanHelper never reads it, so minting one would bump the global counter and
        // shift the ExprIds in every later plan string by however many arguments we
        // merely considered.
        Project(Seq(Alias(arg, "_udf_param")(ExprId(0))), child)).isEmpty &&
      ((conf.decorrelateInnerQueryEnabled &&
          conf.decorrelateInnerQueryEnabledForExistsIn) ||
        !arg.containsPattern(OUTER_REFERENCE)) &&
      // Bit first, then a walk, as in `apply`: a SubqueryExpression reports its inner plan's bits
      // but `exists` does not descend into it, so an argument holding a subquery that merely
      // *contains* a call would fail the bit test over a reference that is not ours to substitute.
      !(arg.containsPattern(TRANSPILED_UDF_PARAMETER) &&
        arg.exists(_.isInstanceOf[TranspiledUDFParameter]))

  /**
   * Notes the columns to add to the operator's child, and points the option's refs at them. None
   * means we can't compute an evaluation the body is owed here, and the caller keeps the Python
   * UDF. The call comes along so that two visits to one node share its columns.
   */
  private type PreEvaluate =
    (TranspiledPythonUDF, Seq[Expression], Expression) => Option[Expression]

  /**
   * The parameters this call owes one evaluation: read more than once, with an argument that isn't
   * cheap to repeat. Where no column can hold one we don't transpile at all. Per parameter:
   * `f(rand(), rand())` owes two draws, `f(rand())` owes one however often it is read.
   */
  private def mustPreEvaluate(args: Seq[Expression], option: Expression): Set[Int] =
    TranspiledUDFParameter.referencedIndexes(option).groupBy(identity).collect {
      case (index, reads) if reads.length > 1 && !cheapToRepeat(args(index)) => index
    }.toSet

  /**
   * Whether reading an argument twice is as good as reading a column that holds it once.
   *
   * A nondeterministic one never is, whatever `isCheap` says of it: two copies of `rand()` are two
   * draws, so the body sees two values for one parameter. A deterministic one is only work, but
   * work counts, so anything `isCheap` won't vouch for -- a regex, `a + 1` -- is owed one too.
   */
  private def cheapToRepeat(arg: Expression): Boolean = arg match {
    // An enclosing call's reference computes nothing of its own. What it stands for may well be
    // expensive, but that is the enclosing call's argument, and these copies are reads of it.
    case _: TranspiledUDFParameter => true
    case _ => arg.deterministic && CollapseProject.isCheap(arg)
  }

  /**
   * Converts the transpiled calls in one expression, leaving every argument at its use sites -- and
   * so keeping the Python UDF for a call that owes one of them a single evaluation.
   *
   * This is what a custom transpiler's own ConvertToX gets, and it comes with no column placement
   * at all: whether a Project fits below the operator is the operator's business, and only `apply`
   * above, walking the plan, can know. A custom rule that wants an argument computed once has to
   * place the column itself.
   */
  def applyExpr(expression: Expression, parentIsUdf: Boolean = false): Expression =
    applyExpr(expression, parentIsUdf, None, inLambda = false)

  private def applyExpr(
      expression: Expression,
      parentIsUdf: Boolean,
      preEvaluate: Option[PreEvaluate],
      inLambda: Boolean): Expression = {
    def recurse(e: Expression, parentIsUdf: Boolean): Expression =
      applyExpr(e, parentIsUdf, preEvaluate, inLambda)
    expression match {
      // Nothing to convert below here, so skip the subtree rather than walking it node by node.
      case other if !other.containsPattern(TRANSPILED_PYTHON_UDF) => other

      case s: TranspiledPythonUDF =>
        // Every branch that turns the call down leaves the Python UDF in place and keeps walking
        // its arguments, which may hold transpilable calls of their own.
        def keepPython: Expression = s.pythonUDFExpr.mapChildren(recurse(_, parentIsUdf = true))
        // We _shouldn't_ have these nodes if ANSI is not enabled or transpilation is disabled
        // but if someone changed it while running we'll want to strip the nodes out.
        if (!conf.getConf(SQLConf.ANSI_ENABLED)) {
          logWarning(log"Skipping Python UDF transpilation: " +
            log"${MDC(LogKeys.CONFIG, SQLConf.ANSI_ENABLED.key)} is disabled. The transpiler " +
            log"targets ANSI semantics and refuses to rewrite plans under non-ANSI mode. " +
            log"Enable ANSI or disable transpilation to silence this warning.")
          keepPython
        } else if (!conf.getConf(SQLConf.ATTEMPT_TRANSPILATION_OF_PYTHON_UDFS)) {
          logWarning(log"Skipping Python UDF transpilation: " +
            log"${MDC(LogKeys.CONFIG, SQLConf.ATTEMPT_TRANSPILATION_OF_PYTHON_UDFS.key)} " +
            log"is disabled but we still got TranspiledPythonUDFs in our plan.")
          keepPython
        } else if (!callIsIntact(s)) {
          // PullOutNondeterministic moves a nondeterministic call into a projection below and
          // leaves an attribute here, so `arguments` is empty while the option still refers to
          // them. Keep the attribute: the call is computed once below us, which is the promise,
          // just not in Catalyst. `orderBy(u(rand()))` and `repartition(2, u(rand()))` land here.
          keepPython
        } else if (inLambda ||
            s.transpiledOptions.headOption.exists(_.containsPattern(LAMBDA_FUNCTION))) {
          // Lambdas are out of scope for lowering: a higher-order function's lambda already has a
          // story for a Python UDF in ExtractPythonUDFFromLambda, which applies it over the whole
          // array. Both shapes are left to it -- a call inside a lambda, and an option body that
          // builds one.
          keepPython
        } else if (!parentIsUdf || !s.hasOnlyPythonUDFInputs) {
          // Walk the full list of transpiled options and pick the first one,
          // falling back to the original Python UDF if none are available.
          // Options whose declared input-type categories don't match the bound
          // column types are already pruned during analysis by
          // ResolveTranspiledPythonUDFOptions, so any option that reaches here is
          // safe to use. If you're plugging in your own transpilation, please add
          // a separate ConvertToX so you can choose your desired transpiled nodes.
          // NOTE: the substituted option is used as-is, with no cast back to the
          // UDF's declared return type. The built-in transpiler guarantees each
          // option's dataType already matches; a custom transpiler MUST do the
          // same (or insert its own Cast), or it will silently change the output
          // schema.
          s.transpiledOptions.headOption match {
            case None =>
              keepPython
            case Some(catalystExpr) =>
              // Arguments live on the Python UDF, not in the option, so convert them there -- one
              // could be a transpilable call itself. Recurse on the option's root too, not just its
              // children, or a nested call sitting at the root survives and throws at execution.
              //
              // Only the arguments the body actually reads. Converting an unread one would register
              // a column for its nested call that nothing ever reads, and under ANSI that column
              // computes -- and can raise on -- an argument `transpile.py` promises is never
              // computed at all.
              val reads = TranspiledUDFParameter.referencedIndexes(catalystExpr)
              val read = reads.toSet
              // Over `reads`, not `read`: a Set names whichever bad index it yields first, so the
              // error moved around between JVMs.
              reads.find(index => index < 0 || index >= s.arguments.length).foreach { index =>
                // Only a hand-built option can be out of range: the builder bounds-checks what it
                // emits, and a pre-typed reference slips past the analyzer's check too.
                throw QueryCompilationErrors.invalidUDFParameterPlaceholderIndex(
                  index, s.arguments.length)
              }
              val args = s.arguments.zipWithIndex.map {
                case (arg, i) if read.contains(i) => recurse(arg, parentIsUdf = false)
                case (arg, _) => arg
              }
              val option = recurse(catalystExpr, parentIsUdf = false)
              val substituted = preEvaluate match {
                case Some(f) => f(s, args, option)
                // No column can go here at all, so an evaluation the body is owed can only be kept
                // by the Python UDF, which computes its inputs once in a projection of its own.
                case None =>
                  Option.when(mustPreEvaluate(args, option).isEmpty)(
                    TranspiledUDFParameter.substitute(option, args))
              }
              // None from either arm means we can't keep that promise here, so don't transpile.
              substituted.getOrElse(keepPython)
          }
        } else {
          // We should avoid converting a UDF node where that could break pipelining.
          // For example: (UDF -> UDF -> UDF) is often cheaper than UDF -> Catalyst -> UDF.
          keepPython
        }
      case _ =>
        // Not a TranspiledPythonUDF: recurse down, telling the children whether
        // this node is itself a scalar Python UDF so a transpiled child can
        // preserve the UDF batch pipeline (e.g. an outer UDF that could not be
        // transpiled wrapping one that could).
        //
        // A conditional branch is not treated like a lambda, on purpose: the column stands, which
        // makes the argument eager, and the interpreted UDF is eager there too. See `transpile.py`.
        expression.mapChildren(applyExpr(_, parentIsUdf = isScalarPythonUDF(expression),
          preEvaluate, inLambda || expression.isInstanceOf[LambdaFunction]))
    }
  }
}

/**
 * Pushes Project operator to both sides of a Union operator.
 * Operations that are safe to pushdown are listed as follows.
 * Union:
 * Right now, Union means UNION ALL, which does not de-duplicate rows. So, it is
 * safe to pushdown Filters and Projections through it. Filter pushdown is handled by another
 * rule PushDownPredicates. Once we add UNION DISTINCT, we will not be able to pushdown Projections.
 */
object PushProjectionThroughUnion extends Rule[LogicalPlan] {

  /**
   * Maps Attributes from the left side to the corresponding Attribute on the right side.
   */
  private def buildRewrites(left: LogicalPlan, right: LogicalPlan): AttributeMap[Attribute] = {
    assert(left.output.size == right.output.size)
    AttributeMap(left.output.zip(right.output))
  }

  /**
   * Rewrites an expression so that it can be pushed to the right side of a
   * Union or Except operator. This method relies on the fact that the output attributes
   * of a union/intersect/except are always equal to the left child's output.
   */
  private def pushToRight[A <: Expression](e: A, rewrites: AttributeMap[Attribute]) = {
    val result = e transform {
      case a: Attribute => rewrites(a)
    } match {
      // Make sure exprId is unique in each child of Union.
      case Alias(child, alias) => Alias(child, alias)()
      case other => other
    }

    // We must promise the compiler that we did not discard the names in the case of project
    // expressions.  This is safe since the only transformation is from Attribute => Attribute.
    result.asInstanceOf[A]
  }

  /**
   * If [[SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED]] is true, [[Project]] can
   * only be pushed down if there are no duplicate [[ExprId]]s in the project list.
   */
  def canPushProjectionThroughUnion(project: Project): Boolean = {
    !conf.unionIsResolvedWhenDuplicatesPerChildResolved ||
    project.outputSet.size == project.projectList.size
  }

  def pushProjectionThroughUnion(
      projectList: Seq[NamedExpression],
      u: UnionBase): Seq[LogicalPlan] = {
    val newFirstChild = Project(projectList, u.children.head)
    val newOtherChildren = u.children.tail.map { child =>
      val rewrites = buildRewrites(u.children.head, child)
      Project(projectList.map(pushToRight(_, rewrites)), child)
    }
    newFirstChild +: newOtherChildren
  }

  def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    t => t.containsPattern(PROJECT) &&
      t.containsAnyPattern(UNION, SEQUENTIAL_STREAMING_UNION)) {

    // Push down deterministic projection through Union or SequentialStreamingUnion.
    // This is safe because it preserves child ordering.
    case project @ Project(projectList, SequentialOrSimpleUnion(u))
      if projectList.forall(_.deterministic) && u.children.nonEmpty &&
        canPushProjectionThroughUnion(project) =>
      u.withNewChildren(pushProjectionThroughUnion(projectList, u))
  }
}

/**
 * Attempts to eliminate the reading of unneeded columns from the query plan.
 *
 * Since adding Project before Filter conflicts with PushPredicatesThroughProject, this rule will
 * remove the Project p2 in the following pattern:
 *
 *   p1 @ Project(_, Filter(_, p2 @ Project(_, child))) if p2.outputSet.subsetOf(p2.inputSet)
 *
 * p2 is usually inserted by this rule and useless, p1 could prune the columns anyway.
 */
object ColumnPruning extends Rule[LogicalPlan] {

  def apply(plan: LogicalPlan): LogicalPlan = {
    lazy val retainJoinEventTime =
      conf.getConf(SQLConf.STREAMING_JOIN_PRESERVE_EVENT_TIME_COLUMNS) &&
        plan.isStreaming &&
        !plan.exists {
          case _: WithCTE | _: CTERelationRef => true
          case _ => false
        } &&
        (plan.collect { case p if p.isStateful => p } match {
          case Seq(join: Join) =>
            ExtractEquiJoinKeys.unapply(join).exists(_._4.isEmpty) &&
              join.children.forall { child =>
                val columns = child.output.filter(
                  _.metadata.contains(EventTimeWatermark.delayKey))
                columns.isEmpty ||
                  (columns.map(_.exprId).distinct.size == 1 &&
                    columns.head.dataType == TimestampType)
              }
          case _ => false
        })

    // Retain event time when the plan's only stateful operator is a stream-stream join with
    // unambiguous timestamp watermarks and no residual condition after predicate pushdown.
    // Eligibility determines the stored join row schema. Changing which plans qualify, including
    // through earlier optimizer rules, requires a separately pinned mode or a state migration.
    removeProjectBeforeFilter(plan.transformWithPruning(AlwaysProcess.fn, ruleId) {
    // Prunes the unused columns from project list of Project/Aggregate/Expand
    case p @ Project(_, p2: Project) if !p2.outputSet.subsetOf(p.references) =>
      p.copy(child = p2.copy(projectList = p2.projectList.filter(p.references.contains)))
    case p @ Project(_, a: Aggregate) if !a.outputSet.subsetOf(p.references) =>
      p.copy(
        child = a.copy(aggregateExpressions = a.aggregateExpressions.filter(p.references.contains)))
    case a @ Project(_, e @ Expand(_, _, grandChild)) if !e.outputSet.subsetOf(a.references) =>
      val newOutput = e.output.filter(a.references.contains(_))
      val newOutputSet = AttributeSet(newOutput)
      val newProjects = e.projections.map { proj =>
        proj.zip(e.output).filter { case (_, a) =>
          newOutputSet.contains(a)
        }.map(_._1)
      }
      a.copy(child = Expand(newProjects, newOutput, grandChild))

    // Prune and drop AttachDistributedSequence if the produced attribute is not referred.
    case p @ Project(_, a @ AttachDistributedSequence(_, grandChild, _))
        if !p.references.contains(a.sequenceAttr) =>
      p.copy(child = prunedChild(grandChild, p.references))

    // Prunes the unused columns from child of `DeserializeToObject`
    case d @ DeserializeToObject(_, _, child) if !child.outputSet.subsetOf(d.references) =>
      d.copy(child = prunedChild(child, d.references))

    // Prunes the unused columns from child of Aggregate/Expand/Generate/ScriptTransformation
    case a @ Aggregate(_, _, child, _) if !child.outputSet.subsetOf(a.references) =>
      a.copy(child = prunedChild(child, a.references))
    case f @ FlatMapGroupsInPandas(_, _, _, child) if !child.outputSet.subsetOf(f.references) =>
      f.copy(child = prunedChild(child, f.references))
    case e @ Expand(_, _, child) if !child.outputSet.subsetOf(e.references) =>
      e.copy(child = prunedChild(child, e.references))

    // prune unused columns from child of MergeRows for row-level operations
    case e @ MergeRows(_, _, _, _, _, _, _, child) if !child.outputSet.subsetOf(e.references) =>
      e.copy(child = prunedChild(child, e.references))

    // prune unused columns from the query of ReplaceData/WriteDelta whose write relation's data
    // column names differ from the table's, which a column update can cause; a column update that
    // declares every data column in table order keeps its query, like a full-width write
    case w: RowLevelWrite
      if RowLevelWrite.dataColumnNames(w.table) != RowLevelWrite.dataColumnNames(w.originalTable) &&
        !w.query.outputSet.subsetOf(w.references) =>
      w.withPrunedQuery(prunedChild(w.query, w.references))

    // prune unrequired references
    case p @ Project(_, g: Generate) if p.references != g.outputSet => prunedGenerate(p, g)

    // prune unrequired nested fields from `Generate`.
    case GeneratorNestedColumnAliasing(rewrittenPlan) => rewrittenPlan

    // prune child columns the generator no longer reads, as the generic case below would
    case p @ Project(_, g: Generate)
        if !g.child.outputSet.subsetOf(p.references ++ g.generator.references) =>
      prunedGenerate(p, g)

    // Nothing left to prune: the Generate cases above already ran the generic case's check.
    case p @ Project(_, _: Generate) => p

    // Pass through only the columns of the child of a Python UDF evaluation that the parent uses,
    // and prune the child to those and the arguments of the UDFs. The child is pruned here, as
    // the rule does not visit this Project again.
    case p @ Project(_, e: BaseEvalPython)
        if !e.requiredChildOutput.forall(p.references.contains) =>
      val newEval = e.withRequiredChildOutput(e.requiredChildOutput.filter(p.references.contains))
      p.copy(child = newEval.withNewChildren(Seq(prunedChild(e.child, newEval.references))))

    // Eliminate unneeded attributes from right side of a Left Existence Join.
    case j @ Join(_, right, LeftExistence(_), _, _) =>
      j.copy(right = prunedChild(right, requiredInputReferences(j, retainJoinEventTime)))

    // An external lookup join keeps only the lookup columns that its parent reads. Its lookup side
    // is pruned to them in the next pass, once the join no longer references the others.
    case p @ Project(_, j: ExternalLookupJoin)
        if !AttributeSet(j.requiredLookupOutput).subsetOf(p.references) =>
      val required = p.references ++ j.references
      p.copy(child = j.copy(
        left = prunedChild(j.left, required),
        right = prunedChild(j.right, required),
        requiredLookupOutput = j.requiredLookupOutput.filter(p.references.contains)))

    // A semi or anti external lookup join outputs no lookup column, like a Left Existence Join.
    case j @ ExternalLookupJoin(_, right, LeftSemi | LeftAnti, _, _, _)
        if j.requiredLookupOutput.nonEmpty || !right.outputSet.subsetOf(j.references) =>
      val withoutLookupOutput = j.copy(requiredLookupOutput = Seq.empty)
      withoutLookupOutput.copy(right = prunedChild(right, withoutLookupOutput.references))

    // all the columns will be used to compare, so we can't prune them
    case p @ Project(_, _: SetOperation) => p
    case p @ Project(_, _: Distinct) => p
    // Eliminate unneeded attributes from children of Union.
    case p @ Project(_, u: Union) =>
      if (!u.outputSet.subsetOf(p.references)) {
        val firstChild = u.children.head
        // Compute these once, not per column of each child: `output` may create new attributes
        // on each call (e.g. a `Project` with aliases), and a `Seq` lookup is linear.
        val firstChildOutput = firstChild.output.toIndexedSeq
        val newOutputSet = AttributeSet(prunedChild(firstChild, p.references).output)
        // pruning the columns of all children based on the pruned first child.
        val newChildren = u.children.map { p =>
          val selected = p.output.zipWithIndex.filter { case (a, i) =>
            newOutputSet.contains(firstChildOutput(i))
          }.map(_._1)
          Project(selected, p)
        }
        p.copy(child = u.withNewChildren(newChildren))
      } else {
        p
      }

    // Avoid pruning UnionLoop because of its recursive nature.
    case p @ Project(_, _: UnionLoop) => p

    // Prune unnecessary window expressions
    case p @ Project(_, w: Window) if !w.windowOutputSet.subsetOf(p.references) =>
      val windowExprs = w.windowExpressions.filter(p.references.contains)
      val newChild = if (windowExprs.isEmpty) w.child else w.copy(windowExpressions = windowExprs)
      p.copy(child = newChild)

    // Prune WithCTE
    case p @ Project(_, w: WithCTE) =>
      if (!w.outputSet.subsetOf(p.references)) {
        p.copy(child = w.withNewPlan(prunedChild(w.plan, p.references)))
      } else {
        p
      }

    // Can't prune the columns on LeafNode
    case p @ Project(_, _: LeafNode) => p

    // Can't prune the columns on UpdateEventTimeWatermarkColumn
    case p @ Project(_, _: UpdateEventTimeWatermarkColumn) => p

    case NestedColumnAliasing(rewrittenPlan) => rewrittenPlan

    // for all other logical plans that inherits the output from it's children
    // Project over project is handled by the first case, skip it here.
    case p @ Project(_, child) if !child.isInstanceOf[Project] =>
      val required = requiredInputReferences(child, retainJoinEventTime) ++ p.references
      if (!child.inputSet.subsetOf(required)) {
        val newChildren = child.children.map(c => prunedChild(c, required))
        p.copy(child = child.withNewChildren(newChildren))
      } else {
        p
      }
    })
  }

  private def requiredInputReferences(
      plan: LogicalPlan,
      retainJoinEventTime: => Boolean): AttributeSet = {
    val eventTimeAttributes = plan match {
      case join: Join if join.isStateful && retainJoinEventTime =>
        join.children.flatMap { child =>
          val eventTimeColumns = child.output.filter(
            _.metadata.contains(EventTimeWatermark.delayKey))
          if (eventTimeColumns.map(_.exprId).distinct.size == 1 &&
              eventTimeColumns.head.dataType == TimestampType) {
            eventTimeColumns
          } else {
            Nil
          }
        }
      case _ => Nil
    }
    val references = plan.references
    val addedEventTimeAttributes = eventTimeAttributes.filterNot(references.contains)
    if (addedEventTimeAttributes.isEmpty) {
      references
    } else {
      references ++ AttributeSet(addedEventTimeAttributes)
    }
  }

  /** Applies a projection only when the child is producing unnecessary attributes */
  private def prunedChild(c: LogicalPlan, allReferences: AttributeSet) =
    if (!c.outputSet.subsetOf(allReferences)) {
      Project(c.output.filter(allReferences.contains), c)
    } else {
      c
    }

  /** Prunes a Generate's child to the columns its generator or `p` reads, recomputing the index. */
  private def prunedGenerate(p: Project, g: Generate): Project = {
    val requiredAttrs = p.references -- g.producedAttributes ++ g.generator.references
    val newChild = prunedChild(g.child, requiredAttrs)
    val unrequired = g.generator.references -- p.references
    val unrequiredIndices = newChild.output.zipWithIndex.filter(t => unrequired.contains(t._1))
      .map(_._2)
    p.copy(child = g.copy(child = newChild, unrequiredChildIndex = unrequiredIndices))
  }

  /**
   * The Project before Filter is not necessary but conflict with PushPredicatesThroughProject,
   * so remove it. Since the Projects have been added top-down, we need to remove in bottom-up
   * order, otherwise lower Projects can be missed.
   */
  private def removeProjectBeforeFilter(plan: LogicalPlan): LogicalPlan = plan transformUp {
    case p1 @ Project(_, f @ Filter(e, p2 @ Project(_, child)))
      if p2.outputSet.subsetOf(child.outputSet) &&
        // We only remove attribute-only project.
        p2.projectList.forall(_.isInstanceOf[AttributeReference]) &&
        // We can't remove project when the child has conflicting attributes
        // with the subquery in filter predicate
        !hasConflictingAttrsWithSubquery(e, child) =>
      p1.copy(child = f.copy(child = child))
  }

  private def hasConflictingAttrsWithSubquery(
      predicate: Expression,
      child: LogicalPlan): Boolean = {
    predicate.find {
      case s: SubqueryExpression if s.plan.outputSet.intersect(child.outputSet).nonEmpty => true
      case _ => false
    }.isDefined
  }
}

/**
 * Combines two [[Project]] operators into one and perform alias substitution,
 * merging the expressions into one single expression for the following cases.
 * 1. When two [[Project]] operators are adjacent.
 * 2. When two [[Project]] operators have LocalLimit/Sample/Repartition operator between them
 *    and the upper project consists of the same number of columns which is equal or aliasing.
 *    `GlobalLimit(LocalLimit)` pattern is also considered.
 */
object CollapseProject extends Rule[LogicalPlan] with AliasHelper {

  def apply(plan: LogicalPlan): LogicalPlan = {
    apply(plan, conf.getConf(SQLConf.COLLAPSE_PROJECT_ALWAYS_INLINE))
  }

  def apply(plan: LogicalPlan, alwaysInline: Boolean): LogicalPlan = {
    traverse(plan, alwaysInline, Set.empty, conf.pythonUDFArrowFallbackOnUDT)
  }

  private def traverse(
      plan: LogicalPlan,
      alwaysInline: Boolean,
      pythonUDFEvalTypesInUpperProjects: Set[Int],
      pythonUDFArrowFallbackOnUDT: Boolean): LogicalPlan = {
    if (!plan.containsPattern(PROJECT)) {
      return plan
    }

    // Collapsing projects is a classic bottom-up transformation, but while we recurse down the plan
    // we can collect the Python UDF eval types that appear in the current project group (i.e.
    // multiple adjacent project nodes).
    // We use this set of eval types during the bottom-up traversal as when we encounter a Python
    // UDF in a lower project node and either the upper or any parent in the group contains another
    // UDF with the same eval type, then it makes sense to force collapsing the nodes.
    val newPythonUDFEvalTypesInUpperProjects = plan match {
      // Extend the set of types with the new types found in the current project node
      case p: Project =>
        pythonUDFEvalTypesInUpperProjects ++ p.projectList.flatMap(_.collect {
          case udf: PythonUDF if isScalarPythonUDF(udf) =>
            correctEvalType(udf, pythonUDFArrowFallbackOnUDT)
        }).toSet

      // Project group end so reset the set of types
      case _ => Set.empty[Int]
    }

    plan.mapChildren(traverse(
      _,
      alwaysInline,
      newPythonUDFEvalTypesInUpperProjects,
      pythonUDFArrowFallbackOnUDT)) match {
      case p1 @ Project(_, p2: Project) =>
        mergeProjectExpressions(
          p1.projectList,
          p2.projectList,
          alwaysInline,
          newPythonUDFEvalTypesInUpperProjects,
          pythonUDFArrowFallbackOnUDT) match {
            case (Seq(), merged) => p2.copy(projectList = merged)
            case (newUpper, newLower) =>
              p1.copy(projectList = newUpper, child = p2.copy(projectList = newLower))
        }
      case p @ Project(_, agg: Aggregate)
          if canCollapseExpressions(
            p.projectList,
            getAliasMap(agg.aggregateExpressions),
            alwaysInline,
            newPythonUDFEvalTypesInUpperProjects,
            pythonUDFArrowFallbackOnUDT)
            && canCollapseAggregate(p, agg) =>
        agg.copy(aggregateExpressions = buildCleanedProjectList(
          p.projectList, agg.aggregateExpressions))
      case Project(l1, g @ GlobalLimit(_, limit @ LocalLimit(_, p2 @ Project(l2, _))))
        if isRenaming(l1, l2) =>
        val newProjectList = buildCleanedProjectList(l1, l2)
        g.copy(child = limit.copy(child = p2.copy(projectList = newProjectList)))
      case Project(l1, limit @ LocalLimit(_, p2 @ Project(l2, _))) if isRenaming(l1, l2) =>
        val newProjectList = buildCleanedProjectList(l1, l2)
        limit.copy(child = p2.copy(projectList = newProjectList))
      case Project(l1, r @ Repartition(_, _, p @ Project(l2, _))) if isRenaming(l1, l2) =>
        r.copy(child = p.copy(projectList = buildCleanedProjectList(l1, p.projectList)))
      case Project(l1, s @ Sample(_, _, _, _, p2 @ Project(l2, _), _)) if isRenaming(l1, l2) =>
        s.copy(child = p2.copy(projectList = buildCleanedProjectList(l1, p2.projectList)))
      case o => o
    }
  }

  private def cheapToInlineProducer(
      producer: NamedExpression,
      relatedConsumers: Iterable[Expression]) = trimAliases(producer) match {
    // These collection creation functions are not cheap as a producer, but we have
    // optimizer rules that can optimize them out if they are only consumed by
    // ExtractValue (See SimplifyExtractValueOps), so we need to allow to inline them to
    // avoid perf regression. As an example:
    //   Project(s.a, s.b, Project(create_struct(a, b, c) as s, child))
    // We should collapse these two projects and eventually get Project(a, b, child)
    case e @ (_: CreateNamedStruct | _: UpdateFields | _: CreateMap | _: CreateArray) =>
      // We can inline the collection creation producer if at most one of its access
      // is non-cheap. Cheap access here means the access can be optimized by
      // `SimplifyExtractValueOps` and become a cheap expression. For example,
      // `create_struct(a, b, c).a` is a cheap access as it can be optimized to `a`.
      // For a query:
      //   Project(s.a, s, Project(create_struct(a, b, c) as s, child))
      // We should collapse these two projects and eventually get
      //   Project(a, create_struct(a, b, c) as s, child)
      var nonCheapAccessSeen = false
      def nonCheapAccessVisitor(): Boolean = {
        // Returns true for all calls after the first.
        try {
          nonCheapAccessSeen
        } finally {
          nonCheapAccessSeen = true
        }
      }

      !relatedConsumers
        .exists(findNonCheapAccesses(_, producer.toAttribute, e, nonCheapAccessVisitor))

    case other => isCheap(other)
  }

  private def mergeProjectExpressions(
      consumers: Seq[NamedExpression],
      producers: Seq[NamedExpression],
      alwaysInline: Boolean,
      pythonUDFEvalTypesInUpperProjects: Set[Int],
      pythonUDFArrowFallbackOnUDT: Boolean): (Seq[NamedExpression], Seq[NamedExpression]) = {
    lazy val producerAttributes = AttributeSet(producers.collect { case a: Alias => a.toAttribute })

    // A map from producer attributes to tuples of:
    // - how many times the producer is referenced from consumers and
    // - the set of consumers that reference the producer.
    lazy val producerReferences = AttributeMap(consumers
      .flatMap(e => collectReferences(e).filter(producerAttributes.contains).map(_ -> e))
      .groupMap(_._1)(_._2)
      .view.mapValues(v => v.size -> ExpressionSet(v)))

    // Split the producers from the lower node to 4 categories:
    // - `neverInlines` contains producer expressions that shouldn't be inlined.
    //    These include non-deterministic expressions or expensive ones that are referenced multiple
    //    times.
    // - `mustInlines` contains expressions with Python UDFs that must be inlined into the upper
    //    node to avoid performance issues.
    // - `maybeInlines` contains expressions that might make sense to inline, such as expressions
    //    that are used only once, or are cheap to inline.
    //    But we need to take into account the side effect of adding new pass-through attributes to
    //    the lower node, which can make the node much wider than it was originally.
    // - `others` contains pass-through attributes needed for the upper node.
    val neverInlines = ListBuffer.empty[NamedExpression]
    val mustInlines = ListBuffer.empty[NamedExpression]
    val maybeInlines = ListBuffer.empty[NamedExpression]
    val others = ListBuffer.empty[Attribute]
    producers.foreach {
      case a: Alias =>
        producerReferences.get(a.toAttribute).foreach { case (count, relatedConsumers) =>
          lazy val containsUDF = a.child.exists {
            case udf: PythonUDF =>
              isScalarPythonUDF(udf) &&
                pythonUDFEvalTypesInUpperProjects.contains(
                  correctEvalType(udf, pythonUDFArrowFallbackOnUDT))
            case _ => false
          }

          if (!a.child.deterministic) {
            neverInlines += a
          } else if (alwaysInline || containsUDF) {
            mustInlines += a
          } else if (count == 1 || cheapToInlineProducer(a, relatedConsumers)) {
            maybeInlines += a
          } else {
            neverInlines += a
          }
        }

      case o => others += o.toAttribute
    }

    if (neverInlines.isEmpty) {
      // If `neverInlines` is empty then we can collapse the nodes into one.
      (Seq.empty, buildCleanedProjectList(consumers, producers))
    } else if (mustInlines.isEmpty) {
      // Otherwise we can't collapse the nodes into one, but if `mustInlines` is empty then we can
      // keep `maybeInlines` in the lower node for now, so there is no change to the nodes.
      (consumers, producers)
    } else {
      // If both `neverInlines` and `mustInlines` are not empty, then inline `mustInlines` and add
      // new pass-through attributes to the lower node.
      val newConsumers = buildCleanedProjectList(consumers, mustInlines)
      val passthroughAttributes = AttributeSet(others)
      val newPassthroughAttributes =
        mustInlines.flatMap(_.references).filterNot(passthroughAttributes.contains)
      val newOthers = others ++ newPassthroughAttributes
      // Let's keep `maybeInlines` in the lower node for now.
      val newProducers = neverInlines ++ maybeInlines ++ newOthers
      (newConsumers, newProducers.toSeq)
    }
  }

  /**
   * Check if we can collapse expressions safely.
   */
  def canCollapseExpressions(
      consumers: Seq[Expression],
      producers: Seq[NamedExpression],
      alwaysInline: Boolean): Boolean = {
    canCollapseExpressions(consumers, getAliasMap(producers), alwaysInline)
  }

  /**
   * Check if we can collapse expressions safely.
   */
  def canCollapseExpressions(
      consumers: Seq[Expression],
      producerMap: Map[Attribute, NamedExpression],
      alwaysInline: Boolean = false,
      pythonUDFEvalTypesInUpperProjects: Set[Int] = Set.empty,
      pythonUDFArrowFallbackOnUDT: Boolean = conf.pythonUDFArrowFallbackOnUDT): Boolean = {
    val inline = alwaysInline || producerMap.values.exists(_.exists {
      case udf: PythonUDF =>
        isScalarPythonUDF(udf) &&
          pythonUDFEvalTypesInUpperProjects.contains(
            correctEvalType(udf, pythonUDFArrowFallbackOnUDT))
      case _ => false
    })

    // We can only collapse expressions if all input expressions meet the following criteria:
    // - The input is deterministic.
    // - The input is only consumed once OR the underlying input expression is cheap.
    consumers
      .filter(_.references.exists(producerMap.contains))
      .flatMap(collectReferences)
      .groupBy(identity)
      .view.mapValues(v => v.size)
      .forall {
        case (reference, count) =>
          val producer = producerMap.getOrElse(reference, reference)
          val relatedConsumers = consumers.filter(_.references.contains(reference))

          producer.deterministic &&
            (count == 1 || inline || cheapToInlineProducer(producer, relatedConsumers))
      }
  }

  private object ExtractOnlyRef {
    @scala.annotation.tailrec
    def unapply(expr: Expression): Option[Attribute] = expr match {
      case a: Alias => unapply(a.child)
      case e: ExtractValue => unapply(e.children.head)
      case a: Attribute => Some(a)
      case _ => None
    }
  }

  private def inlineReference(expr: Expression, ref: Attribute, refExpr: Expression): Expression = {
    expr.transformUp {
      case a: Attribute if a.semanticEquals(ref) => refExpr
    }
  }

  private object SimplifyExtractValueExecutor extends RuleExecutor[LogicalPlan] {
    override val batches = Batch("SimplifyExtractValueOps", FixedPoint(10),
      SimplifyExtractValueOps,
      // `SimplifyExtractValueOps` turns map lookup to CaseWhen, and we need the following two rules
      // to further optimize CaseWhen.
      ConstantFolding,
      SimplifyConditionals) :: Nil
  }

  private def simplifyExtractValues(expr: Expression): Expression = {
    val fakePlan = Project(Seq(Alias(expr, "fake")()), LocalRelation(Nil))
    SimplifyExtractValueExecutor.execute(fakePlan)
      .asInstanceOf[Project].projectList.head.asInstanceOf[Alias].child
  }

  // This method visits the consumer expression tree and finds non-cheap accesses to the reference.
  // It returns true as long as the `nonCheapAccessVisitor` returns true.
  private def findNonCheapAccesses(
      consumer: Expression,
      ref: Attribute,
      refExpr: Expression,
      nonCheapAccessVisitor: () => Boolean): Boolean = consumer match {
    // Direct access to the collection creation producer is non-cheap.
    case attr: Attribute if attr.semanticEquals(ref) =>
      nonCheapAccessVisitor()

    // If the collection creation producer is accessed by a `ExtractValue` chain, inline it and
    // apply `SimplifyExtractValueOps` to see if the result expression is cheap.
    case e @ ExtractOnlyRef(attr) if attr.semanticEquals(ref) =>
      val finalExpr = simplifyExtractValues(inlineReference(e, ref, refExpr))
      !isCheap(finalExpr) && nonCheapAccessVisitor()

    case _ =>
      consumer.children.exists(findNonCheapAccesses(_, ref, refExpr, nonCheapAccessVisitor))
  }

  /**
   * A project cannot be collapsed with an aggregate when there are correlated scalar
   * subqueries in the project list, because currently we only allow correlated subqueries
   * in aggregate if they are also part of the grouping expressions. Otherwise the plan
   * after subquery rewrite will not be valid.
   */
  private def canCollapseAggregate(p: Project, a: Aggregate): Boolean =
    !p.projectList.exists(hasCorrelatedSubquery)

  def buildCleanedProjectList(
      upper: Seq[NamedExpression],
      lower: Iterable[NamedExpression]): Seq[NamedExpression] = {
    val explicitlyPreserveAliasMetadata =
      conf.getConf(SQLConf.PRESERVE_ALIAS_METADATA_WHEN_COLLAPSING_PROJECTS)
    val aliases = getAliasMap(lower)
    upper.map {
      case alias: Alias if !alias.metadata.isEmpty && explicitlyPreserveAliasMetadata =>
        replaceAliasButKeepName(alias, aliases) match {
          case newAlias: Alias => Alias(child = newAlias.child, name = newAlias.name)(
            exprId = newAlias.exprId,
            qualifier = newAlias.qualifier,
            explicitMetadata = Some(alias.metadata),
            nonInheritableMetadataKeys = newAlias.nonInheritableMetadataKeys
          )
          case other => other
        }
      case other => replaceAliasButKeepName(other, aliases)
    }
  }

  /**
   * Check if the given expression is cheap that we can inline it.
   *
   * This is consumed both by logical-stage callers (which only ever see `Attribute`) and by the
   * `FilterExec` whole-stage-codegen CSE gate, which runs on predicates already bound for codegen
   * and so sees `BoundReference` instead. The `BoundReference` branch therefore only fires on the
   * codegen path -- logical plans never carry `BoundReference` -- and leaves the logical callers
   * unaffected.
   */
  def isCheap(e: Expression): Boolean = e match {
    // `BoundReference` is the codegen-bound form of an `Attribute`; a slot read, equally cheap.
    case _: Attribute | _: OuterReference | _: BoundReference => true
    case _ if e.foldable => true
    // PythonUDF is handled by the rule ExtractPythonUDFs
    case _: PythonUDF =>
      if (conf.getConf(SQLConf.AVOID_COLLAPSE_UDF_WITH_EXPENSIVE_EXPR)) {
        e.children.forall(isCheap)
      } else {
        true
      }
    // Alias and ExtractValue are very cheap.
    case _: Alias | _: ExtractValue => e.children.forall(isCheap)
    // `Collate` only re-tags the collation in the type; at runtime it is a pass-through
    // (eval/genCode delegate to the child) and never evaluates its collation argument, so it is
    // as cheap to duplicate as its value child.
    case c: Collate => isCheap(c.child)
    case _ => false
  }

  /**
   * Return all the references of the given expression without deduplication, which is different
   * from `Expression.references`.
   */
  private def collectReferences(e: Expression): Seq[Attribute] = e.collect {
    case a: Attribute => a
  }

  private def isRenaming(list1: Seq[NamedExpression], list2: Seq[NamedExpression]): Boolean = {
    list1.length == list2.length && list1.zip(list2).forall {
      case (e1, e2) if e1.semanticEquals(e2) => true
      case (Alias(a: Attribute, _), b) if a.metadata == Metadata.empty && a.name == b.name => true
      case _ => false
    }
  }
}

/**
 * Combines adjacent [[RepartitionOperation]] and [[RebalancePartitions]] operators
 */
object CollapseRepartition extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan.transformUpWithPruning(
    _.containsAnyPattern(REPARTITION_OPERATION, REBALANCE_PARTITIONS), ruleId) {
    // Case 1: When a Repartition has a child of Repartition or RepartitionByExpression,
    // 1) When the top node does not enable the shuffle (i.e., coalesce API), but the child
    //   enables the shuffle. Returns the child node if the last numPartitions is bigger;
    //   otherwise, keep unchanged.
    // 2) In the other cases, returns the top node with the child's child
    case r @ Repartition(_, _, child: RepartitionOperation) => (r.shuffle, child.shuffle) match {
      case (false, true) => if (r.numPartitions >= child.numPartitions) child else r
      case _ => r.copy(child = child.child)
    }
    // Case 2: When a RepartitionByExpression has a child of global Sort, Repartition or
    // RepartitionByExpression we can remove the child.
    case r @ RepartitionByExpression(
        _, child @ (Sort(_, true, _, _) | _: RepartitionOperation), _, _, _) =>
      r.withNewChildren(child.children)
    // Case 3: When a RebalancePartitions has a child of local or global Sort, Repartition or
    // RepartitionByExpression we can remove the child.
    case r @ RebalancePartitions(_, child @ (_: Sort | _: RepartitionOperation), _, _) =>
      r.withNewChildren(child.children)
    // Case 4: When a RebalancePartitions has a child of RebalancePartitions we can remove the
    // child.
    case r @ RebalancePartitions(_, child: RebalancePartitions, _, _) =>
      r.withNewChildren(child.children)
  }
}

/**
 * Replace RepartitionByExpression numPartitions to 1 if all partition expressions are foldable
 * and user not specify.
 */
object OptimizeRepartition extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsPattern(REPARTITION_OPERATION), ruleId) {
    case r @ RepartitionByExpression(partitionExpressions, _, numPartitions, _, _)
      if partitionExpressions.nonEmpty && partitionExpressions.forall(_.foldable) &&
        numPartitions.isEmpty =>
      r.copy(optNumPartitions = Some(1))
  }
}

/**
 * Replaces first(col) to nth_value(col, 1) for better performance.
 */
object OptimizeWindowFunctions extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan.resolveExpressionsWithPruning(
    _.containsPattern(WINDOW_EXPRESSION), ruleId) {
    case we @ WindowExpression(AggregateExpression(first: First, _, _, _, _),
        WindowSpecDefinition(_, orderSpec, frameSpecification: SpecifiedWindowFrame))
        if orderSpec.nonEmpty && frameSpecification.frameType == RowFrame &&
          frameSpecification.lower == UnboundedPreceding &&
          (frameSpecification.upper == UnboundedFollowing ||
            frameSpecification.upper == CurrentRow) =>
      we.copy(windowFunction = NthValue(first.child, Literal(1), first.ignoreNulls))
  }
}

/**
 * Collapse Adjacent Window Expression.
 * - If the partition specs and order specs are the same and the window expression are
 *   independent and are of the same window function type, collapse into the parent.
 * - If the partition specs are the same and one of the order specs is empty, collapse into the
 *   parent when the window expressions of the empty-order window can be evaluated under any row
 *   order. The merged window keeps the non-empty order spec. Merging an empty-order child is
 *   gated by `spark.sql.optimizer.collapseWindowWithEmptyOrderSpecInChild`.
 */
object CollapseWindow extends Rule[LogicalPlan] {
  private def specCompatible(s1: Seq[Expression], s2: Seq[Expression]): Boolean = {
    s1.length == s2.length &&
      s1.zip(s2).forall(e => e._1.semanticEquals(e._2))
  }

  /**
   * Returns true if the given window expression can still be evaluated correctly when the rows
   * of the partition are reordered, so that it can be merged into another window with a different
   * (non-empty) order spec.
   *
   * The frame determines whether reordering is safe. When the frame is the whole partition
   * (`UNBOUNDED PRECEDING` to `UNBOUNDED FOLLOWING`), it always covers all the rows of the
   * partition regardless of the ordering, so reordering changes only the order in which the rows
   * are seen, never which rows are in the frame. Since the order spec of the window is empty,
   * the query does not fix the row order, so evaluating its expressions under any ordering
   * yields a valid result, even though the value may differ for order-dependent expressions
   * such as `first`, `collect_list`, or floating-point `sum`/`avg`. On the other hand, a bounded
   * frame (e.g. `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`) is order-sensitive: which
   * rows are in the frame depends on the ordering, so even `count` or `sum` would change value,
   * and such a window must not be merged.
   */
  private def canEvaluateUnderAnyOrder(windowExpression: NamedExpression): Boolean =
    windowExpression match {
      case Alias(WindowExpression(_, WindowSpecDefinition(_, _,
          SpecifiedWindowFrame(_, UnboundedPreceding, UnboundedFollowing))), _) => true
      case _ => false
    }

  private def windowsCompatible(w1: Window, w2: Window): Boolean = {
    specCompatible(w1.partitionSpec, w2.partitionSpec) &&
      // The order specs can differ when one of them is empty, as long as the window expressions
      // of the window with the empty order spec are safe to evaluate under any row order. In that
      // case, they can be evaluated under the non-empty order spec of the other window. The
      // operator then keeps the non-empty order spec while the merged-in expressions keep their
      // own empty order spec; this divergence is safe because after analysis only
      // OptimizeWindowFunctions reads an expression's own order spec, and it is a no-op without
      // one. Merging an empty-order child into an ordered parent can disable
      // InferWindowGroupLimit and LimitPushDownThroughWindow, so that direction is gated by
      // conf.collapseWindowWithEmptyOrderSpecInChild.
      (specCompatible(w1.orderSpec, w2.orderSpec) ||
        (w1.orderSpec.isEmpty && w2.orderSpec.nonEmpty &&
          w1.windowExpressions.forall(canEvaluateUnderAnyOrder)) ||
        (conf.collapseWindowWithEmptyOrderSpecInChild && w2.orderSpec.isEmpty &&
          w1.orderSpec.nonEmpty &&
          w2.windowExpressions.forall(canEvaluateUnderAnyOrder))) &&
      w1.references.intersect(w2.windowOutputSet).isEmpty &&
      w1.windowExpressions.nonEmpty && w2.windowExpressions.nonEmpty &&
      // This assumes Window contains the same type of window expressions. This is ensured
      // by ExtractWindowFunctions.
      WindowFunctionType.functionType(w1.windowExpressions.head) ==
        WindowFunctionType.functionType(w2.windowExpressions.head)
  }

  def apply(plan: LogicalPlan): LogicalPlan = plan.transformUpWithPruning(
    _.containsPattern(WINDOW), ruleId) {
    case w1 @ Window(we1, _, _, w2 @ Window(we2, _, _, grandChild, _), _)
        if windowsCompatible(w1, w2) =>
      w1.copy(
        orderSpec = if (w1.orderSpec.nonEmpty) w1.orderSpec else w2.orderSpec,
        windowExpressions = we2 ++ we1,
        child = grandChild)

    case w1 @ Window(we1, _, _, Project(pl, w2 @ Window(we2, _, _, grandChild, _)), _)
        if windowsCompatible(w1, w2) && w1.references.subsetOf(grandChild.outputSet) =>
      Project(
        pl ++ w1.windowOutputSet,
        w1.copy(
          orderSpec = if (w1.orderSpec.nonEmpty) w1.orderSpec else w2.orderSpec,
          windowExpressions = we2 ++ we1,
          child = grandChild))
  }
}

/**
 * Reorder a stack of `Window` operators to reduce the exchanges inserted for it. Window
 * operators only append their output columns, so independent windows can be regrouped by
 * partition spec to share exchanges.
 *
 * - Scope: only maximal runs connected by transparent, deterministic pass-through/rename
 *   `Project`s; derived projects cut a chain so their expressions are not moved across a
 *   reordered exchange. The stack reorder preserves dependency order and does not move
 *   windows with order-sensitive frames (see `orderSafeWithEmptyOrder`); the pairwise
 *   transposition is the legacy path and has no frame guard, so such a window can still be
 *   swapped below a sorting one when the upper partition spec is a proper subset of the
 *   lower.
 * - A rank filter can pin the top window so `InferWindowGroupLimit` retains its
 *   `Filter`-over-`Window` pattern. The pin requires a group-limit candidate for the
 *   normalized filter condition. A stack-reordered chain is then pinned unless the
 *   unpinned order already leaves the rank window riding a lower exchange, or the pin
 *   would cost an exchange that order avoids; the same ride check is then applied to the
 *   stack the pin would emit, and that stack's own order is emitted when it rides there
 *   but is not already the pinned order. A rejected chain is emitted by the pairwise
 *   fallback instead and never in a grouped order, so its pin is kept only when the
 *   bounded pass costs no more exchanges than the unbounded legacy pass (see
 *   `pairwiseFallback`). Only the windows below a retained pin are reordered. A best-effort
 *   `CollapseProject`/`CollapseWindow` simulation rejects candidate orders that merge into
 *   the pin and defeat the rewrite (see `groupLimitSafeOrder`). When the filter constrains a
 *   window below the chain top, which a pin cannot raise, the rewrite is made at the filter
 *   instead: the chain is reordered with that window last, and a `Project` above the filter
 *   restores the filter's output order (see `pinThroughFilter`).
 * - Limitation: the rewrite is given up where the pin would cost an exchange the unpinned
 *   order avoids (see `pinPaysAnExchange`), and lost where the filter's condition cannot be
 *   resolved against the chain, since the chain is then reordered without knowing which
 *   window the filter consumes (see `rankCandidateIndex`). The pairwise path keeps the
 *   rewrite only when every window above the rank window has a PARTITION BY that is a proper
 *   subset of the rank window's (see `compatiblePartitions`). Where that does not hold, the
 *   disabled rule and the pairwise fallback lose the rewrite. A reorderable chain can still
 *   keep it when raising the rank window costs no extra exchange (see `pinThroughFilter`).
 * - Cost model: fewer exchanges via subset riding only; column cardinality, skew, and
 *   the bottom child's output partitioning are not considered (see the
 *   `spark.sql.optimizer.windowReorder.enabled` doc for the user-facing tradeoff).
 * - Parent-aware ties: an unpinned candidate that saves no window exchange yields to
 *   source order when only source order's final exchange satisfies a join, aggregate,
 *   or window above. Projects and Filters propagate that requirement to the chain.
 * - The stack reordering is gated by `spark.sql.optimizer.windowReorder.enabled` (default
 *   false). When disabled, the rule only transposes adjacent window pairs whose upper
 *   partition spec is a proper subset of the lower one (see `transposeAdjacentPairs`).
 *   When enabled, reorderable chains are stack-reordered; rejected chains, one-window
 *   runs, and chain bottoms at a derived-alias cut still get that same pairwise
 *   transposition. On these paths a rank-window pin is retained only when bounding the
 *   pairwise pass below it costs no extra exchange; otherwise the unbounded legacy pass
 *   runs, including the swap that buries the rank window and loses the group-limit rewrite
 *   (see `pairwiseFallback`).
 */
object TransposeWindow extends Rule[LogicalPlan] {

  /**
   * A `Project` is a transparent link of a window chain if it only passes through, renames
   * (`Alias` of an attribute), or drops attributes, and is itself deterministic. Derived
   * aliases are excluded so they cut the chain (see the `TransposeWindow` overview).
   */
  private def isTransparentLink(plan: LogicalPlan): Boolean = plan match {
    case p: Project =>
      p.projectList.forall {
        case _: Attribute => true
        case Alias(_: Attribute, _) => true
        case _ => false
      } && p.expressions.forall(_.deterministic)
    case _ => false
  }

  /**
   * A maximal run of adjacent `Window` operators connected by transparent links.
   *
   * @param windows the windows of the chain, bottom-to-top
   * @param betweenLinks `betweenLinks(i)` holds the transparent links between `windows(i)`
   *                     and `windows(i + 1)`, bottom-to-top; it has one element less than
   *                     `windows`
   * @param topLinks the transparent links above the top window, bottom-to-top
   * @param bottomChild the child of the bottom window
   * @param topWindowChildOutput the output of the child of the top window, in the original
   *                             plan
   * @param originalOutput the output of the whole chain, in the original plan
   */
  private case class WindowChain(
      windows: Seq[Window],
      betweenLinks: Seq[Seq[Project]],
      topLinks: Seq[Project],
      bottomChild: LogicalPlan,
      topWindowChildOutput: Seq[Attribute],
      originalOutput: Seq[Attribute])

  /**
   * Collect the maximal window chain topped by `plan`, if `plan` tops at least one
   * window. One-window chains are returned too: they have nothing to reorder, but their
   * bottom window may sit on a derived `Project` over another window, where the legacy
   * pairwise swap still applies (see `reorderIfChainTop`).
   */
  private def collectChain(plan: LogicalPlan): Option[WindowChain] = {
    // Collect the chain top-down: `windows` is filled from the top window down,
    // `betweenLinks(i)` holds the transparent links accumulated right above `windows(i)`,
    // and `pending` the links found since the last window. The buffers are reversed into
    // the bottom-to-top order of `WindowChain` at the end.
    val windows = mutable.ArrayBuffer.empty[Window]
    val betweenLinks = mutable.ArrayBuffer.empty[Seq[Project]]
    var pending = Vector.empty[Project]
    var cur = plan
    var collecting = true
    while (collecting) {
      cur match {
        case p: Project if isTransparentLink(p) =>
          pending = pending :+ p
          cur = p.child
        case w: Window =>
          betweenLinks += pending
          windows += w
          pending = Vector.empty
          cur = w.child
        case _ =>
          collecting = false
      }
    }

    if (windows.isEmpty) {
      None
    } else {
      val n = windows.length
      Some(WindowChain(
        windows = windows.reverse.toSeq,
        betweenLinks = (0 until n - 1).map(i => betweenLinks(n - 1 - i).reverse),
        topLinks = betweenLinks.head.reverse,
        bottomChild = windows.last.child,
        topWindowChildOutput = windows.head.child.output,
        originalOutput = plan.output))
    }
  }

  /**
   * Whether a window with partition spec `requiredKeys` can ride an exchange keyed on
   * `exchangeKeys`: by default (subset semantics) a partitioning satisfies a
   * `ClusteredDistribution` if its keys are a subset of the required clustering keys, so
   * `exchangeKeys` being a subset of `requiredKeys` suffices; under
   * `requireAllClusterKeysForDistribution` the partitioning must match the required keys
   * exactly and in order, so only identical specs ride each other's exchange.
   */
  private def canRideExchange(
      exchangeKeys: Seq[Expression],
      requiredKeys: Seq[Expression]): Boolean =
    if (conf.getConf(SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_DISTRIBUTION)) {
      exchangeKeys.length == requiredKeys.length &&
        exchangeKeys.zip(requiredKeys).forall { case (e1, e2) => e1.semanticEquals(e2) }
    } else {
      exchangeKeys.forall(e1 => requiredKeys.exists(e1.semanticEquals))
    }

  /**
   * Semantic equivalence of two partition specs: mutual `canRideExchange`. Under default
   * subset semantics that is unordered key-set equality; under
   * `requireAllClusterKeysForDistribution` it is exact ordered equality, so `(k1, k2)` and
   * `(k2, k1)` are not equivalent.
   */
  private def equivalent(spec1: Seq[Expression], spec2: Seq[Expression]): Boolean =
    canRideExchange(spec1, spec2) && canRideExchange(spec2, spec1)

  /** The number and final keys of the exchanges an emitted window order pays. */
  private case class ExchangeSummary(count: Int, lastKeys: Seq[Expression])

  /**
   * Summarize the exchanges an emitted order pays, under the same subset model as
   * `canRideExchange`: walking bottom-to-top, a window inserts an exchange keyed on its
   * own partition spec unless the keys of the last inserted exchange satisfy it, since a
   * window preserves its child's distribution. A keyless exchange is SinglePartition and
   * satisfies every later window. The bottom child's partitioning is not consulted.
   */
  private def exchangeSummary(windows: Seq[Window], order: Seq[Int]): ExchangeSummary = {
    var count = 0
    var keys = Seq.empty[Expression]
    order.foreach { i =>
      val spec = windows(i).partitionSpec
      if (count == 0 || (keys.nonEmpty && !canRideExchange(keys, spec))) {
        count += 1
        keys = spec
      }
    }
    ExchangeSummary(count, keys)
  }

  private def exchangeCount(windows: Seq[Window], order: Seq[Int]): Int =
    exchangeSummary(windows, order).count

  /** Semantic equality of two sort order sequences, i.e. element-wise `semanticEquals`. */
  private def sameSortOrders(orders1: Seq[SortOrder], orders2: Seq[SortOrder]): Boolean =
    orders1.length == orders2.length &&
      orders1.zip(orders2).forall { case (o1, o2) => o1.semanticEquals(o2) }

  /** Required child ordering for a window, matching `WindowExecBase`. */
  private def requiredChildOrdering(window: Window): Seq[SortOrder] =
    window.partitionSpec.map(SortOrder(_, Ascending)) ++ window.orderSpec

  /**
   * Whether `provider`'s required child ordering satisfies `rider`'s: `rider`'s equals
   * `provider`'s or is a prefix of it. Mirrors the prefix semantics of
   * `SortOrder.orderingSatisfies`, which `EnsureRequirements` uses to reuse a child's
   * sort, so a window emitted directly above `provider` (no sort in between) adds no
   * sort of its own.
   */
  private def requiredOrderingSatisfies(provider: Window, rider: Window): Boolean = {
    val (providerOrdering, riderOrdering) =
      (requiredChildOrdering(provider), requiredChildOrdering(rider))
    riderOrdering.length <= providerOrdering.length &&
      sameSortOrders(providerOrdering.take(riderOrdering.length), riderOrdering)
  }

  /**
   * Whether every window of the chain can move. Each conjunct of the guard below states
   * its own reason inline; the shared notions it leans on are order-safety for
   * empty-order windows (see `orderSafeWithEmptyOrder`) and link transparency (see
   * `isTransparentLink`).
   */
  private def reorderable(chain: WindowChain): Boolean = {
    val windows = chain.windows
    // Reordering must not change the evaluation order of nondeterministic expressions.
    windows.forall(_.expressions.forall(_.deterministic)) &&
    // Empty partition specs require AllTuples and have no exchange key to regroup.
    windows.forall(_.partitionSpec.nonEmpty) &&
    // An empty-order window with a relative frame (e.g. `ROWS ... CURRENT ROW`) is
    // order-sensitive: moving it, or any window below it, changes results -- skip the chain.
    windows.forall { w =>
      w.orderSpec.nonEmpty || w.windowExpressions.forall(orderSafeWithEmptyOrder)
    } &&
    // Direct window-output dependencies make stack permutation unsafe.
    windows.indices.forall { i =>
      windows.indices.forall { j =>
        i == j || windows(i).references.intersect(windows(j).windowOutputSet).isEmpty
      }
    } &&
    // Links are re-applied above the reordered stack, so no upper window may consume an
    // alias introduced by a link below it.
    chain.betweenLinks.zipWithIndex.forall { case (links, i) =>
      val aliasedOutputs = AttributeSet(links.flatMap(_.projectList).collect {
        case a: Alias => a.toAttribute
      })
      // The windows above these links are `windows(i + 1)` and up.
      aliasedOutputs.isEmpty ||
        (i + 1 until windows.length).forall { k =>
          windows(k).references.intersect(aliasedOutputs).isEmpty
        }
    }
  }

  /**
   * Whether a window appends a wide output: one whose per-row payload can grow with the
   * frame. Three signals are used:
   *
   * - A collection-typed result, such as collect_list's array, is treated as wide: the proxy
   *   cannot bound a collection's size.
   * - A binary result is wide because its type does not bound its serialized size; this
   *   covers fixed-size but potentially large values such as bitmaps and sketches.
   * - A `Collect` aggregate is wide regardless of its result type: `listagg`/`string_agg`
   *   extends `Collect` but returns the child type, so its result is a string (or binary)
   *   that grows with the frame just like collect_list's array.
   *
   * Other wide values (`max` over a long string, many-column outputs) are not detected: the
   * proxy bounds the worst case of moving a window below another group's exchange rather
   * than measuring width.
   */
  private def hasWideOutput(w: Window): Boolean =
    w.windowExpressions.exists { e =>
      e.dataType.existsRecursively { t =>
        t.isInstanceOf[ArrayType] || t.isInstanceOf[MapType] || t.isInstanceOf[BinaryType]
      } || e.exists {
        case _: Collect[_] => true
        case _ => false
      }
    }

  /**
   * The exchange-optimal grouping and order for a particular window stack. Indices refer
   * to the windows supplied to `windowGroups`; `wide` parallels `groups` and records the
   * wide-tier flags used for emission.
   */
  private case class WindowGroups(groups: Seq[Seq[Int]], wide: Seq[Boolean]) {
    def order: Seq[Int] = groups.flatten
  }

  /**
   * Groups windows by minimal partition spec and orders each group, so the stack pays
   * one exchange per minimal spec and, per group, one sort per maximal required child
   * ordering (see `requiredOrderingSatisfies`) -- plus the leader's own sort when no
   * minimal-spec member carries a maximal ordering: the exchange must still be keyed on
   * the minimal spec, and the leader's window cannot ride a sort above it.
   *
   * - A spec is minimal when no other non-equivalent spec keys an exchange its
   *   windows could ride; the distinct minimal specs, ranked by first appearance, each
   *   key one group.
   * - Within a group, emission walks chain starts: the leader -- a minimal-spec
   *   member, so the exchange is keyed on it, preferring a maximal ordering (a
   *   non-maximal leader does not cover the maximal member's sort, so the group
   *   pays for both) then narrow output -- starts the first chain, and each further
   *   chain starts at a maximal remaining member whose ordering no earlier start
   *   satisfies, narrow output before wide. Each member rides the first chain start whose
   *   ordering satisfies it, and a chain emits its riders narrow output before wide, then
   *   longest required ordering first; any order would keep them on the
   *   chain's one sort (a window preserves its child's ordering, so each rider sees
   *   the start's sort above the windows below it), so the ordering exists to make
   *   emission deterministic and stable under re-application.
   * - A window that can ride several minimal specs joins the group with an anchored
   *   member -- one that can ride exactly one minimal spec -- whose required child
   *   ordering satisfies its own, sharing that member's sort as well as its exchange;
   *   it joins the earliest emitted group otherwise. At most one candidate group has
   *   such a member: both members' specs are prefixes of the rider's required ordering,
   *   so one contains the other, and the wider member would then ride the narrower
   *   member's exchange too, contradicting its own anchoring. No tie-break is therefore
   *   needed.
   * - Groups are emitted narrow tier first, first appearance within each tier, wide
   *   groups -- those a wide-output window can ride -- last.
   *
   * Every choice ranks on keys that either do not depend on the stack order (wide flags,
   * rideability) or select the member emitted first (first appearance, stack-position
   * ties), so re-application reproduces the emitted order: one application is a fixed
   * point. The bottom child's output partitioning is not consulted.
   */
  private def windowGroups(windows: Seq[Window]): WindowGroups = {
    val specs = windows.map(_.partitionSpec)
    // The wide flags do not depend on the stack order, so they are computed once per pass.
    val wide = windows.map(hasWideOutput)
    val minimal = specs.indices.map { i =>
      !specs.indices.exists { j =>
        j != i && canRideExchange(specs(j), specs(i)) && !equivalent(specs(j), specs(i))
      }
    }
    // Distinct minimal specs, ranked by first appearance.
    val minimalSpecs = mutable.ArrayBuffer.empty[Seq[Expression]]
    specs.indices.filter(minimal).foreach { i =>
      if (!minimalSpecs.exists(equivalent(_, specs(i)))) {
        minimalSpecs += specs(i)
      }
    }
    // The group order is free among exchange-optimal orders, so it is spent on width:
    // wide groups last. A group is wide when a wide-output window can ride its
    // exchange, not merely when one sits in it -- membership is decided from this
    // order below, and members-only marking could unflag a group after the reorder.
    val wideGroup = minimalSpecs.map { g =>
      specs.indices.exists(i => wide(i) && canRideExchange(g, specs(i)))
    }
    val groupOrder = minimalSpecs.indices.sortBy(g => wideGroup(g))
    val emissionRank = groupOrder.zipWithIndex.toMap

    // A multi-ride window joins the group with an anchored member whose ordering
    // satisfies its own, sharing that member's sort as well as its exchange.
    val ridableGroups = specs.indices.map { i =>
      minimalSpecs.indices.filter(j => canRideExchange(minimalSpecs(j), specs(i)))
    }
    val groupOf = specs.indices.map { i =>
      val candidates = ridableGroups(i)
      if (candidates.length == 1) {
        candidates.head
      } else {
        // Groups with a satisfying anchored member; at most one qualifies.
        val sharing = candidates.filter { g =>
          specs.indices.exists { m =>
            ridableGroups(m) == Seq(g) &&
              requiredOrderingSatisfies(windows(m), windows(i))
          }
        }
        (if (sharing.nonEmpty) sharing else candidates).minBy(g => emissionRank(g))
      }
    }

    // Maximal under proper extension, so equal orderings qualify.
    def maximalAmong(i: Int, members: Seq[Int]): Boolean = members.forall { j =>
      j == i || !requiredOrderingSatisfies(windows(j), windows(i)) ||
        requiredOrderingSatisfies(windows(i), windows(j))
    }

    // The leader keys the group's exchange, so it must carry the group's minimal
    // spec; among the candidates a maximal one leads, because a non-maximal leader
    // pays a sort that the maximal above it subsumes, then narrow output, since the
    // leader sits at the bottom of the group and a wide payload would cross every
    // sort in it. Stack position breaks ties and keeps the choice stable under
    // re-application: the leader is emitted first, so it stays the first candidate.
    val leaders = minimalSpecs.indices.map { g =>
      val members = specs.indices.filter(i => groupOf(i) == g)
      val candidates = members.filter(i => equivalent(specs(i), minimalSpecs(g)))
      candidates.minBy(i => (!maximalAmong(i, members), wide(i), i))
    }

    // Emits one group as chains: the leader, then the maximals of the members the
    // leader's ordering does not satisfy (narrow output first), each followed by the
    // members riding its sort, narrow output before wide and then longest ordering first.
    def emitGroup(members: Seq[Int], leader: Int): Seq[Int] = {
      val rest = members.filter { i =>
        i != leader && !requiredOrderingSatisfies(windows(leader), windows(i))
      }
      val maximals = rest.filter(i => maximalAmong(i, rest))
      // Narrow output first, then stack position. An equal-ordering maximal rides the
      // earlier start instead of starting a chain.
      val chainStarts = maximals.sortBy(i => (wide(i), i))
        .foldLeft(Seq(leader)) { (starts, m) =>
          if (starts.exists(s => requiredOrderingSatisfies(windows(s), windows(m)))) starts
          else starts :+ m
        }
      // Each member rides the first chain start whose ordering satisfies it.
      val familyOf = members.map { i =>
        i -> chainStarts.find(s => requiredOrderingSatisfies(windows(s), windows(i))).get
      }.toMap
      // Keep a wide rider's growing payload out of later windows' partition buffers.
      // The remaining keys preserve deterministic, stable emission.
      chainStarts.flatMap { start =>
        val riders = members.filter(i => familyOf(i) == start && i != start)
          .sortBy(i =>
            (wide(i), -requiredChildOrdering(windows(i)).length, specs(i).length, i))
        start +: riders
      }
    }

    WindowGroups(
      groupOrder.map { g =>
        emitGroup(specs.indices.filter(i => groupOf(i) == g), leaders(g))
      },
      groupOrder.map(wideGroup))
  }

  // Test-only: candidate orders probed by `groupLimitSafeOrder` through
  // `collapseMergeDefeatsGroupLimit`, so a test can assert the search stays at one
  // probe per (last group, tail) pair.
  private[optimizer] val groupLimitProbeCount = new AtomicInteger(0)

  /**
   * Whether emitting `order` under the chain's pinned rank window lets `CollapseWindow`
   * merge a non-expanding window into it in the later operator-optimization iterations,
   * defeating `InferWindowGroupLimit`:
   *
   * - Checking only the window directly under the pin is not enough: the emitted order
   *   packs the tail's own group directly below the tail and `CollapseWindow` merges
   *   bottom-up, so a non-expanding window can reach the pin through the tail (an
   *   empty-order window can also inherit an order spec on the way, becoming mergeable
   *   where it was not on its own).
   * - The check therefore rebuilds the exact under-pin plan `order` would produce
   *   (`rebuildReorderedStack`), puts the pinned window on top, and applies
   *   `CollapseProject` and `CollapseWindow` until they stop changing. This
   *   under-approximates the operator-optimization batch, whose other rules may
   *   reshape the subtree and enable a merge the probe does not see; a missed
   *   defeat costs only the rewrite, and a refusal always leaves a safe fallback
   *   (another order, or no reorder).
   * - Each merge only removes operators, so this terminates within subtree-size
   *   iterations.
   */
  private def collapseMergeDefeatsGroupLimit(
      chain: WindowChain, toPermute: Seq[Window], order: Seq[Int]): Boolean = {
    groupLimitProbeCount.incrementAndGet()
    val pinned = chain.windows.last
    val rebuilt = rebuildReorderedStack(
      chain, toPermute, order, chain.betweenLinks.flatten,
      chain.topWindowChildOutput.map(_.exprId).toSet, Some(chain.topWindowChildOutput))

    var collapsed: LogicalPlan = pinned.withNewChildren(Seq(rebuilt))
    var prev: LogicalPlan = null
    while (prev == null || !collapsed.fastEquals(prev)) {
      prev = collapsed
      collapsed = CollapseWindow(CollapseProject(collapsed))
    }

    // The pin stays the top window of the subtree: CollapseWindow only merges upward into
    // it, possibly leaving a Project on top. Any other shape is outside what this check
    // models, so refuse the candidate; another order (or no reorder) is always safe.
    var top = collapsed
    while (top.isInstanceOf[Project]) {
      top = top.children.head
    }
    top match {
      case w: Window =>
        w.windowExpressions.exists(!InferWindowGroupLimit.isExpandingWindow(_))
      case _ => true
    }
  }

  /**
   * Like the unconstrained exchange-optimal order, but with a pinned rank window above
   * the chain. If no order is safe, returns the identity order (no reorder):
   *
   * - Prefer a group order whose last group the pin can ride, so the pin shares that
   *   exchange. The caller rejects this choice on an exchange-count tie when it displaces
   *   a wide group from the last position (see `pinMovesWideGroupBelowExchange`).
   * - Reject orders whose best-effort `CollapseProject`/`CollapseWindow` simulation merges
   *   a non-expanding window into the pin, defeating `InferWindowGroupLimit` (see
   *   `collapseMergeDefeatsGroupLimit`).
   * - Only two choices affect the outcome: which group sits last, because the pin rides
   *   the exchange keyed on that group's leader (minimal) spec, and which member of it
   *   sits directly under the pin, because a merge cascade into the pin starts there.
   *   Every other group keeps its `windowGroups` order, so the search probes one
   *   candidate order per (last group, tail) pair instead of enumerating group orders
   *   and last-group permutations.
   * - The caller emits this order, and `pinPaysAnExchange` compares `exchangeCount` for
   *   the pinned and unpinned orders to decide whether keeping the pin costs an exchange,
   *   so one search serves the decision and the rewrite.
   */
  private def groupLimitSafeOrder(chain: WindowChain, toPermute: Seq[Window]): Seq[Int] = {
    val groups = windowGroups(toPermute).groups

    // The order a candidate emits: group `g` last with `top` as its tail, every other
    // group in its `windowGroups` order. The probe must see this exact order: cascades
    // into the pin depend on every window below the tail, not just the tail.
    def orderWithLastGroup(g: Int, top: Int): Seq[Int] = {
      val last = groups(g)
      groups.indices.filterNot(_ == g).flatMap(groups) ++ (last.filterNot(_ == top) :+ top)
    }

    def defeats(g: Int, top: Int): Boolean =
      collapseMergeDefeatsGroupLimit(chain, toPermute, orderWithLastGroup(g, top))

    // The pin rides the exchange keyed on the last group's leader (minimal) spec.
    def pinRides(g: Int): Boolean =
      canRideExchange(
        toPermute(groups(g).head).partitionSpec, chain.windows.last.partitionSpec)

    // The safe window closest to the group's top (last in group order). Moving it
    // there keeps the leader first, except when that window is the leader. A
    // strictly wider window left below inserts its own exchange; the pin still
    // rides the leader's exchange (see `pinRides`).
    def safeTail(g: Int): Option[Int] = groups(g).reverse.find(t => !defeats(g, t))

    // Among the groups that admit a safe tail, choose the last one the pin can ride; if
    // none is rideable, choose the last safe group. The other groups keep their original
    // order. Scanning from the end and stopping at the first hit selects the same group,
    // because `safeTail` is pure apart from the probe counter.
    def lastSafeTail(candidates: Seq[Int]): Option[(Int, Int)] =
      candidates.reverseIterator
        .map(g => g -> safeTail(g))
        .collectFirst { case (g, Some(top)) => (g, top) }
    lastSafeTail(groups.indices.filter(pinRides))
      .orElse(lastSafeTail(groups.indices.filterNot(pinRides))) match {
      case Some((g, top)) => orderWithLastGroup(g, top)
      case None =>
        toPermute.indices
    }
  }

  /**
   * Re-apply `links` above `plan`, bottom-to-top, extending each with the attributes that are
   * required above it, available below it, and not already in its output. An attribute is
   * required when `requiredIds` names it or a link above references it: a link that sat below
   * the pin in the incoming plan may not carry a column a link above it needs once the pin is
   * raised. `producible` is the pool the rebuilt subtree can offer, and the attributes are
   * tracked per link so an attribute a lower link did not carry cannot be resurrected by a
   * higher one.
   */
  private def reapplyLinks(
      plan: LogicalPlan,
      links: Seq[Project],
      requiredIds: Set[ExprId],
      producible: Seq[Attribute]): LogicalPlan = {
    // refsAbove(i): the attribute ids referenced by the links above links(i), accumulated
    // scanning top-down, so each link sees what everything above it still needs.
    val refsAbove = new Array[Set[ExprId]](links.length)
    var acc = Set.empty[ExprId]
    links.indices.reverse.foreach { i =>
      refsAbove(i) = acc
      acc = acc ++ links(i).references.map(_.exprId)
    }

    var cur = plan
    var available = plan.output.map(_.exprId).toSet
    links.indices.foreach { i =>
      val link = links(i)
      val required = requiredIds ++ refsAbove(i)
      val missing = producible.filter(a =>
        required.contains(a.exprId) && available.contains(a.exprId) &&
          !link.outputSet.contains(a))
      cur = if (missing.isEmpty) {
        link.withNewChildren(Seq(cur))
      } else {
        link.copy(projectList = link.projectList ++ missing, child = cur)
      }
      available = cur.output.map(_.exprId).toSet
    }
    cur
  }

  /**
   * Stack `toPermute` in `order`, re-apply `hoistedLinks` (passing through attrs still
   * required above), and restore `restoreTo` with a `Project` when the caller asked for it. For a
   * pinned reorder this is exactly the plan under the pinned window, so the WGL-safety
   * check can simulate the later collapse rules on it (see
   * `collapseMergeDefeatsGroupLimit`).
   *
   * @param chain the chain being rebuilt; supplies the bottom child and, via
   *              `producibleAttrs`, every attribute a hoisted link may need to pass through
   * @param toPermute the windows allowed to move: all of `chain.windows`, or all but the
   *                  pinned top window
   * @param order the new window order as bottom-to-top indices into `toPermute`
   * @param hoistedLinks the transparent links to re-apply above the reordered windows,
   *                     bottom-to-top, keeping their original relative order
   * @param requiredIds the attribute ids that must be available above the rebuilt subtree,
   *                    because a caller restores an output order from them; the links are
   *                    extended to pass them through. Independent of what the links above
   *                    reference: a link can drop a column the restore reads without any link
   *                    naming it (TransposeWindowSuite's two-transparent-links case).
   * @param restoreTo the exact output the rebuilt subtree must produce, when the caller does
   *                  not restore an output order itself; `None` to emit the subtree's own
   */
  private def rebuildReorderedStack(
      chain: WindowChain,
      toPermute: Seq[Window],
      order: Seq[Int],
      hoistedLinks: Seq[Project],
      requiredIds: Set[ExprId],
      restoreTo: Option[Seq[Attribute]]): LogicalPlan = {
    // A hoisted link is re-applied above a differently ordered stack, so it may now have to
    // carry a column it did not select before, either one created by a window that
    // originally sat above it or one the boundary above requires. Such a column is appended
    // to the link's projectList, and this pool is the only legitimate source for it.
    val producibleAttrs = chain.bottomChild.output ++
      chain.windows.flatMap(_.windowExpressions.map(_.toAttribute))

    // Stack the windows in the chosen order; `withNewChildren` keeps each window's output
    // exprIds, so the links and the boundary above still resolve.
    var cur: LogicalPlan = chain.bottomChild
    order.foreach(i => cur = toPermute(i).withNewChildren(Seq(cur)))
    cur = reapplyLinks(cur, hoistedLinks, requiredIds, producibleAttrs)

    // Restore the exact boundary output (attributes and order) when the reorder changed it;
    // no `Project` when the reassembled top already matches, and none at all when the caller
    // restores the order above the rebuilt subtree. Compared in full rather than by exprId: a
    // same-id attribute with different nullability or metadata would otherwise pass as a
    // match and leak the drift to the operators above.
    restoreTo match {
      case Some(output) if cur.output != output => Project(output, cur)
      case _ => cur
    }
  }

  /**
   * Normalize `condition` the way the predicate rules that run after `TransposeWindow`
   * in the same fixed-point batch will, so the pin check sees the predicate shape
   * `InferWindowGroupLimit` sees once they have run: `OptimizeIn` turns a single-value
   * `rn IN (1)` into `rn = 1`, `BooleanSimplification` removes negations
   * (`NOT (rn > 1)` -> `rn <= 1`; `NOT (rn <> 1)` parses as `NOT (NOT (rn = 1))` and
   * reduces to `rn = 1`), and `ConstantFolding` with `UnwrapCastInBinaryComparison`
   * reduces the bound to an integer literal (`CAST(rn AS BIGINT) <= 1L` -> `rn <= 1`).
   * The listed order resolves these shapes in one pass, since `OptimizeIn` dedups and
   * rewrites a single-value IN in the same application and `ConstantFolding` precedes
   * the cast unwrap; the loop below is a cheap safety net for residual rule chaining.
   */
  private def normalizeRankFilterCondition(condition: Expression): Expression = {
    val attrs = condition.references.toSeq
    val input = LocalRelation(attrs)
    val normalizers = Seq[Rule[LogicalPlan]](OptimizeIn,
      ConstantFolding, BooleanSimplification, UnwrapCastInBinaryComparison)

    var plan: LogicalPlan = Filter(condition, input)
    var prev: LogicalPlan = null
    var iterations = 0
    // The shapes above reach a fixed point in one pass; loop only to absorb rule
    // chains, with a small cap so this check stays cheap.
    while ((prev == null || !plan.fastEquals(prev)) && iterations < 3) {
      prev = plan
      normalizers.foreach(rule => plan = rule(plan))
      iterations += 1
    }
    plan match {
      case Filter(normalized, _) => normalized
      case _ => condition
    }
  }

  /**
   * Whether the expression is safe in a window with an empty order spec, i.e. contains no
   * window expression whose frame has bounds relative to the current row: only the
   * whole-partition frame covers the same rows under any row order (the same distinction
   * `CollapseWindow` draws). A bare aggregate without an explicit frame also evaluates
   * over the whole partition, so it is safe.
   */
  private def orderSafeWithEmptyOrder(windowExpression: NamedExpression): Boolean =
    !windowExpression.exists {
      case WindowExpression(_, WindowSpecDefinition(_, _, frame: SpecifiedWindowFrame)) =>
        !(frame.lower == UnboundedPreceding && frame.upper == UnboundedFollowing)
      case _ => false
    }

  /**
   * Whether the top window of `windows` would already remain on top and reuse a lower
   * exchange in the order `groups.order` emits. When it would, the pin's only remaining
   * benefit is `WindowGroupLimit`'s post-shuffle savings, so the caller prefers the
   * unpinned plan that reuses the lower exchange.
   *
   * The check reads `groups.order`, so it only answers for a stack that is emitted in it.
   * Callers only ask this once the chain is known to be stack-reorderable (see
   * `reorderable`), which also rules out empty partition specs: a rejected chain is emitted
   * by the pairwise fallback instead, whose swaps can move the top window down whatever
   * this check would conclude.
   *
   * This is evaluated against the unconstrained exchange-optimal target of `windows`, not
   * merely the existence of some compatible lower spec.
   *
   * @param windows the stack to judge, bottom-to-top and non-empty, whose last window is
   *                the one whose ride is tested: the chain's own order, or the windows in
   *                the order the pin would emit them
   * @param groups `windowGroups(windows)`, the grouping and emission order the check reads;
   *               it must be the grouping of `windows`, not of `chain.windows`, whenever
   *               the two stacks differ
   */
  private def topWindowRidesLowerExchangeUnpinned(
      windows: Seq[Window], groups: WindowGroups): Boolean = {
    val topWindow = windows.last

    // Only keep going when the unpinned grouped order still leaves this window on top.
    val lastGroup = groups.groups.last
    val topIndex = windows.length - 1
    if (lastGroup.last != topIndex) {
      return false
    }

    // A singleton last group means the top window would establish its own exchange.
    if (lastGroup.length == 1) {
      return false
    }

    // The last group's leader establishes the keyed exchange seen below the top window.
    canRideExchange(windows(lastGroup.head).partitionSpec, topWindow.partitionSpec)
  }

  /**
   * A rank Filter above a chain and the intervening Projects not collected in `topLinks`,
   * ordered bottom-to-top. Non-transparent Projects still cut the chain; this context is
   * used only to resolve the pin condition.
   */
  private case class RankFilterContext(filter: Filter, projects: Vector[Project])

  /** Resolve an expression through Projects ordered bottom-to-top, outermost peeled first. */
  private def resolveThroughProjects(
      expression: Expression, projects: Seq[Project]): Expression = {
    projects.reverse.foldLeft(expression) { (expr, link) =>
      val aliasMap = AttributeMap(link.projectList.collect {
        case a: Alias => a.toAttribute -> a.child
      })
      if (aliasMap.isEmpty) {
        expr
      } else {
        expr.transform { case a: Attribute if aliasMap.contains(a) => aliasMap(a) }
      }
    }
  }

  /**
   * The rank filter's condition, resolved to the chain's own attributes and normalized the
   * way the predicate rules later in the fixed-point batch will leave it: first through the
   * Projects `RankFilterContext` carried down, then through the chain's links, peeling from
   * the outermost Project inward.
   */
  private def rankFilterCondition(context: RankFilterContext, chain: WindowChain): Expression = {
    // Every link is peeled, not only the ones above the top window: an alias introduced
    // between two windows is still part of the chain's output, so the filter can reference it.
    normalizeRankFilterCondition(
      resolveThroughProjects(
        resolveThroughProjects(context.filter.condition, context.projects),
        chain.betweenLinks.flatten ++ chain.topLinks))
  }

  /**
   * Whether `InferWindowGroupLimit` can rewrite `window` for the normalized rank condition.
   * The condition is evaluated only if the window shape can yield a group limit.
   */
  private def isRankCandidate(
      condition: => Expression, window: Window, bottomChild: LogicalPlan): Boolean =
    window.orderSpec.nonEmpty &&
      window.windowExpressions.forall(InferWindowGroupLimit.isExpandingWindow) &&
      InferWindowGroupLimit
        .selectRankCandidate(condition, window.windowExpressions, bottomChild)
        .isDefined

  /**
   * The index within `chain.windows` of the top-most window that `InferWindowGroupLimit` would
   * rewrite for the rank filter above the chain, if any.
   *
   * Pairwise fallback uses a result at the chain top to request its pin. `pinThroughFilter`
   * instead looks for a candidate below the top, which it reorders to the top.
   */
  private def rankCandidateIndex(
      rankFilterContext: Option[RankFilterContext],
      chain: WindowChain): Option[Int] = {
    rankFilterContext match {
      case Some(context) if conf.windowGroupLimitThreshold != -1 =>
        val condition = rankFilterCondition(context, chain)
        chain.windows.indices.reverse.find { i =>
          isRankCandidate(condition, chain.windows(i), chain.bottomChild)
        }
      case _ => None
    }
  }

  /**
   * The order a stack-reordered chain emits, or `None` to pin its top window. The order
   * covers all of `chain.windows`; a pin instead emits `pinnedOrder` below the top.
   *
   * A rank filter above the chain can make its top window worth pinning.
   * `rankFilterCondition` and `isRankCandidate` own condition resolution and candidate
   * recognition. Without a candidate, emit the unconstrained exchange-optimal order.
   *
   * For a candidate, emit the unpinned order when it already leaves the rank window on top
   * and reusing a lower exchange (see `topWindowRidesLowerExchangeUnpinned`), when the pin
   * costs an exchange the unpinned order avoids (see `pinPaysAnExchange`), or when an
   * exchange-count tie would move a wide group below another exchange (see
   * `pinMovesWideGroupBelowExchange`). These unpinned orders do not run the pin's merge probe,
   * so a later `CollapseWindow` merge can still defeat top-k.
   *
   * Check the ride on both the incoming chain and the stack the pin would emit. In the
   * latter case, emit a different regrouped order that still rides; if the pinned stack
   * already groups to itself, keep the pin because the ride is the pin's own doing and
   * unpinning would only lose `WindowGroupLimit` at the same exchange cost.
   *
   * Otherwise keep the pin even if the pinned window needs its own exchange: a buried rank
   * window is not recovered later, so the rewrite is kept at that price.
   *
   * The candidate check passes `chain.bottomChild`, whose `maxRows` equals the pinned
   * Window's child's: the reorder is cardinality-preserving.
   *
   * @param pinnedOrder the order a pinned reorder emits (see `groupLimitSafeOrder`),
   *                    evaluated only when the checks above pass: the decision and the
   *                    emitted order must be made on the same search
   */
  private def unpinnedOrder(
      rankFilterContext: Option[RankFilterContext],
      chain: WindowChain,
      pinnedOrder: => Seq[Int]): Option[Seq[Int]] = {
    val topWindow = chain.windows.last
    // Both the ride skip and the cost skip read this grouping, and it is also the order a
    // non-pinned reorder emits; build it once so the decision and that order cannot diverge.
    lazy val groups = windowGroups(chain.windows)
    val context = rankFilterContext match {
      case Some(context) if conf.windowGroupLimitThreshold != -1 => context
      case _ => return Some(groups.order)
    }
    if (!isRankCandidate(rankFilterCondition(context, chain), topWindow, chain.bottomChild)) {
      // No group limit to protect.
      return Some(groups.order)
    }

    // Declining the pin here is stable on its own: the emitted `groups.order` is the stack
    // whose own grouping reproduces that order, so a later application re-decides the same.
    if (topWindowRidesLowerExchangeUnpinned(chain.windows, groups)) {
      return Some(groups.order)
    }
    if (pinPaysAnExchange(chain.windows, groups, pinnedOrder) ||
      pinMovesWideGroupBelowExchange(chain.windows, pinnedOrder)) {
      return Some(groups.order)
    }

    // The chain may already be an earlier pinned output, so asking about the incoming order
    // would let a later application drop this pin. Ask about the stack the pin would emit:
    // if that stack reorders into a different stack that still rides, emit that order now
    // (its grouping reproduces itself, so a later application decides the same); if it
    // already groups to itself, keep the pin, since unpinning would only lose the group
    // limit at the same cost.
    val pinnedStack = pinnedOrder :+ (chain.windows.length - 1)
    val pinnedStackWindows = pinnedStack.map(chain.windows(_))
    val pinnedStackGroups = windowGroups(pinnedStackWindows)
    if (topWindowRidesLowerExchangeUnpinned(pinnedStackWindows, pinnedStackGroups) &&
      pinnedStackGroups.order != pinnedStackWindows.indices) {
      Some(pinnedStackGroups.order.map(pinnedStack(_)))
    } else {
      None
    }
  }

  /**
   * Whether the pin overrides the wide tier for the windows below it: their unconstrained
   * grouping ends with a wide group, but `pinnedOrder` ends with a narrow one. The caller
   * uses this only on an exchange-count tie, when preserving post-shuffle top-k is not worth
   * moving the wide output below another group's exchange.
   */
  private def pinMovesWideGroupBelowExchange(
      windows: Seq[Window], pinnedOrder: Seq[Int]): Boolean = {
    val groups = windowGroups(windows.dropRight(1))
    val pinnedLastGroup = groups.groups.indexWhere(_.contains(pinnedOrder.last))
    groups.wide.last && !groups.wide(pinnedLastGroup)
  }

  /**
   * Whether keeping the pin costs an exchange that the unpinned order avoids, in which
   * case the pin is not worth it: it trades a shuffle for the post-shuffle savings of
   * `WindowGroupLimit`.
   *
   * Costs are compared by `exchangeCount` on both orders, so the unpinned order wins
   * whenever it is cheaper, no matter how the rank window delivers the saving -- by
   * staying on top riding a lower exchange, by leading the group another window rides, or
   * by sitting inside it. Callers only ask this once the chain is known to be
   * stack-reorderable (see `reorderable`). Rejected chains and lone windows above a cut are
   * priced by `pairwiseFallback`, which compares the bounded and unbounded pairwise plans.
   *
   * @param windows the stack whose orders are priced, bottom-to-top: the chain's own order
   * @param groups `windowGroups(windows)`, whose `order` is the exchange-optimal unpinned
   *               order
   * @param pinnedOrder the order the pin emits for every window except the top one,
   *                    evaluated only when the comparison runs
   */
  private def pinPaysAnExchange(
      windows: Seq[Window], groups: WindowGroups, pinnedOrder: => Seq[Int]): Boolean = {
    val pinned = pinnedOrder :+ (windows.length - 1)
    exchangeCount(windows, pinned) > exchangeCount(windows, groups.order)
  }

  /**
   * Reorder `chain` and rebuild it, with `order` unpinned or, when `pinTopWindow`, with
   * `order` below a pinned top window (see `unpinnedOrder`): only the windows below it
   * are reordered then and the order-restoring `Project` is placed below the pinned window,
   * so that the strict `Filter`-over-`Window` match of `InferWindowGroupLimit` survives. The
   * stripped links are re-applied above the reordered windows (below the pinned window if
   * pinned), each additionally passing through the attributes that anything above it still
   * references. Returns `None` if the chain is already in that target order.
   */
  private def reorderChain(
      chain: WindowChain,
      pinTopWindow: Boolean,
      order: Seq[Int]): Option[LogicalPlan] = {
    val windows = chain.windows
    val toPermute = if (pinTopWindow) windows.dropRight(1) else windows
    if (order == toPermute.indices) {
      return None
    }

    // Pinned: hoist only between-links and restore the top window's child output, then
    // re-attach the pinned window and top links. Unpinned: hoist every link and restore
    // the chain's original output.
    val hoistedLinks =
      if (pinTopWindow) chain.betweenLinks.flatten
      else chain.betweenLinks.flatten ++ chain.topLinks
    val (requiredIds, restoreTo) =
      if (pinTopWindow) {
        (chain.topWindowChildOutput.map(_.exprId).toSet, Some(chain.topWindowChildOutput))
      } else {
        (chain.originalOutput.map(_.exprId).toSet, Some(chain.originalOutput))
      }

    var cur =
      rebuildReorderedStack(chain, toPermute, order, hoistedLinks, requiredIds, restoreTo)
    if (pinTopWindow) {
      cur = reattachTopWindow(chain, cur)
    }
    Some(cur)
  }

  /**
   * `chain` emitted in `order` with its own output and the links re-applied above the stack.
   *
   * The chain's output order is not restored here: `pinThroughFilter` restores it above the
   * filter. The emitted output therefore keeps the links' aliases, and the links themselves
   * stay between the constrained window and the filter, where the predicate rules push the
   * filter below them again (see `reorderPinnedChain`).
   */
  private def rebuildInOrder(chain: WindowChain, order: Seq[Int]): LogicalPlan =
    rebuildReorderedStack(
      chain, chain.windows, order, chain.betweenLinks.flatten ++ chain.topLinks,
      // The restore above the filter reads the incoming chain's output, so the links must
      // still pass those columns through even though no output order is restored here.
      chain.originalOutput.map(_.exprId).toSet, None)

  /**
   * `chain` with window `index` moved to the top, everything else unchanged.
   *
   * The nodes are re-stacked against the same bottom child and every link is hoisted above them
   * -- the layout `reorderChain` emits anyway -- so the result is a chain the pin logic already
   * understands, with its target as `windows.last`. Nothing is planned or emitted here: callers
   * hand the value to the existing decision and emission (see `reorderPinnedChain`), and they
   * restore the order of the chain's output above the filter, because moving a window to the
   * top moves its columns to the end of the output (see `pinThroughFilter`). Requires a
   * window above `index`, since `index` is moved to the top.
   */
  private def normalizeChain(chain: WindowChain, index: Int): WindowChain = {
    require(chain.windows.length > 1 && index < chain.windows.length - 1, "nothing to raise")
    var cur: LogicalPlan = chain.bottomChild
    val stacked = (chain.windows.indices.filterNot(_ == index) :+ index).map { i =>
      val window = chain.windows(i).copy(child = cur)
      cur = window
      window
    }
    WindowChain(
      windows = stacked,
      // All links sit above the stack: `reorderChain` re-applies them above the stack when
      // unpinned and above the pin when pinned (`reattachTopWindow`). No window of a
      // `reorderable` chain references a link's alias (see `reorderable`), so no window below
      // the links needs one of them.
      betweenLinks = Seq.fill(stacked.length - 1)(Seq.empty[Project]),
      topLinks = chain.betweenLinks.flatten ++ chain.topLinks,
      bottomChild = chain.bottomChild,
      topWindowChildOutput = stacked(stacked.length - 2).output,
      // The incoming chain's output: it is what the restore above the filter reads, so it is
      // the set of columns both emissions must keep available (see `rebuildInOrder` and
      // `reattachTopWindow`).
      originalOutput = chain.originalOutput)
  }

  /**
   * Reorder `chain` with window `index` pinned on top, or `None` when the pin is declined and
   * the order the decision would emit does not keep that window on top either.
   *
   * The chain is normalized first (see `normalizeChain`) so that the pin logic, whose target is
   * always `windows.last`, applies unchanged: the same `unpinnedOrder` decides, with the ride
   * skip, the exchange cost comparison and the pinned-stack re-check, and the same
   * `reorderChain` emits. `unpinnedOrder` has two ways to decline the pin: the ride skip keeps
   * the constrained window on top, while the cost skip gives the rewrite up to avoid an extra
   * exchange. A later collapse can still defeat the rewrite after a ride skip. Its emitted
   * order therefore decides, and ends with the constrained window when the rewrite survives.
   * Any top links stay between the window and the filter for the predicate rules to
   * push back down. Otherwise the chain is left to the ordinary reorder, the documented trade.
   */
  private def reorderPinnedChain(
      chain: WindowChain,
      index: Int,
      rankFilterContext: RankFilterContext): Option[LogicalPlan] = {
    val pinned = normalizeChain(chain, index)
    lazy val pinnedOrder = groupLimitSafeOrder(pinned, pinned.windows.dropRight(1))
    unpinnedOrder(Some(rankFilterContext), pinned, pinnedOrder) match {
      case None =>
        Some(reorderChain(pinned, pinTopWindow = true, pinnedOrder)
          .getOrElse(rebuildInOrder(pinned, pinned.windows.indices)))
      case Some(order) if order.lastOption.contains(pinned.windows.length - 1) =>
        // The emitted order already keeps the constrained window on top and is the cheaper one
        // the decision chose. It does not run the pin's merge probe, so a later CollapseWindow
        // merge with a non-expanding window can still defeat the rewrite.
        Some(rebuildInOrder(pinned, order))
      case Some(_) =>
        None
    }
  }

  /**
   * Rewrite the rank filter when the window it constrains is not the top window of the chain
   * below it, so that the constrained window ends up directly below the filter.
   *
   * "Filter directly above the rank window" is a property of the filter, so the rewrite is made
   * here rather than at the chain: the chain is reordered with the constrained window last and
   * the `Project` that restores the filter's output order is placed above the filter, where it
   * cannot separate the filter from the window. A `Project` is needed because a window appends
   * its columns, so moving one to the top moves its columns to the end of the chain's output;
   * the two cannot both hold inside the chain, and restoring below the filter would defeat the
   * rewrite `InferWindowGroupLimit` applies.
   *
   * The emitted chain keeps the columns the incoming output has (the links are extended to pass
   * them through, see `rebuildInOrder` and `reattachTopWindow`), because that restore reads
   * them, including any alias a link introduces.
   *
   * Returns `None` when no chain tops the filter's child, when the filter's condition cannot be
   * resolved to a candidate window (see `rankCandidateIndex`), when the candidate is already
   * the chain top (the ordinary pin handles it), when the rule may not reorder the chain, and
   * where the pin would cost an exchange the reordered order avoids (see
   * `reorderPinnedChain`); the caller then takes the ordinary reorder.
   */
  private def pinThroughFilter(
      context: RankFilterContext,
      rewrittenChild: LogicalPlan): Option[LogicalPlan] = {
    val chain = collectChain(rewrittenChild).getOrElse(return None)
    val index = rankCandidateIndex(Some(context), chain).getOrElse(return None)
    if (index == chain.windows.length - 1 || !reorderable(chain)) {
      return None
    }
    val reordered = reorderPinnedChain(chain, index, context).getOrElse(return None)
    val filter = context.filter.withNewChildren(Seq(reordered))
    // The reordered chain appends the constrained window's columns last, and the filter
    // inherits that order; restore the incoming order above the filter when it moved.
    if (reordered.output == context.filter.output) {
      Some(filter)
    } else {
      Some(Project(context.filter.output, filter))
    }
  }

  /** Apply the legacy bounded pairwise transpose when it changes `plan`. */
  private def transposeAdjacentPairsIfChanged(
      plan: LogicalPlan, boundary: LogicalPlan): Option[LogicalPlan] = {
    val transposed = transposeAdjacentPairsBounded(plan, boundary)
    if (transposed.fastEquals(plan)) None else Some(transposed)
  }

  /** Re-attach the chain's top window and top links above the rebuilt subtree. */
  private def reattachTopWindow(chain: WindowChain, newChild: LogicalPlan): LogicalPlan = {
    val pinned = chain.windows.last.withNewChildren(Seq(newChild))
    // The links above the pin may have sat below it in the incoming plan, so they get the same
    // pass-through treatment as the hoisted between-links (see `reapplyLinks`).
    reapplyLinks(
      pinned, chain.topLinks, chain.originalOutput.map(_.exprId).toSet, pinned.output)
  }

  /**
   * The legacy pairwise transposition for a chain that cannot be stack-reordered (a
   * one-window run has nothing to permute, and stack reorder is all-or-nothing for a
   * rejected chain), so that pairwise wins still apply, including the
   * Window-Project-Window swap at the chain's bottom derived-alias cut. A requested pin
   * bounds the pass below the top window, preserving `InferWindowGroupLimit`, but is
   * declined when that plan costs more exchanges than the unbounded legacy pass. The
   * comparison includes a window moved across a derived cut and keeps the pin on ties.
   */
  private def pairwiseFallback(
      plan: LogicalPlan, chain: WindowChain, pinTopWindow: Boolean): Option[LogicalPlan] = {
    if (pinTopWindow) {
      val topWindow = chain.windows.last
      val swappedBelow = transposeAdjacentPairsBounded(topWindow.child, chain.bottomChild)
      val pinned = if (swappedBelow.fastEquals(topWindow.child)) {
        plan
      } else {
        reattachTopWindow(chain, swappedBelow)
      }
      val unpinned = transposeAdjacentPairsBounded(plan, chain.bottomChild)

      // Both candidates are the incoming plan, so this returns no replacement.
      if (pinned.fastEquals(plan) && unpinned.fastEquals(plan)) {
        None
      } else {
        // The priced windows stay on the Window/Project spine. The node under that
        // spine may not preserve partitioning into the stack.
        val bottomWindow = chain.windows.head
        val cutWindow = bottomWindow.child match {
          case Project(_, w: Window)
              if transposeAdjacentPair.isDefinedAt(bottomWindow) =>
            Some(w)
          case _ => None
        }
        val pricedWindowOutputs = (chain.windows ++ cutWindow).map(_.windowOutputSet).toSet
        def emittedExchangeCount(p: LogicalPlan): Int = {
          val windows = ListBuffer.empty[Window]
          def walk(node: LogicalPlan): Unit = node match {
            case w: Window =>
              if (pricedWindowOutputs.contains(w.windowOutputSet)) {
                windows += w
              }
              walk(w.child)
            case Project(_, child) =>
              walk(child)
            case _ =>
          }
          walk(p)
          val ordered = windows.toSeq.reverse
          exchangeCount(ordered, ordered.indices)
        }
        val chosen =
          if (emittedExchangeCount(pinned) > emittedExchangeCount(unpinned)) {
            unpinned
          } else {
            pinned
          }
        if (chosen.fastEquals(plan)) None else Some(chosen)
      }
    } else {
      transposeAdjacentPairsIfChanged(plan, chain.bottomChild)
    }
  }

  /**
   * Prefer source order for an unpinned candidate when both pay the same window exchanges,
   * but only source order leaves partitioning that a parent can reuse. The parent keys are
   * resolved through the chain's links because those aliases sit below the parent boundary.
   */
  private def preferSourceOrderForParent(
      chain: WindowChain,
      candidateOrder: Seq[Int],
      parentClustering: Option[Seq[Expression]]): Seq[Int] = {
    val required = parentClustering.getOrElse(return candidateOrder)
    val sourceOrder = chain.windows.indices
    if (required.isEmpty || sourceOrder == candidateOrder) {
      return candidateOrder
    }

    val source = exchangeSummary(chain.windows, sourceOrder)
    val candidate = exchangeSummary(chain.windows, candidateOrder)
    if (source.count != candidate.count) {
      return candidateOrder
    }

    val links = chain.betweenLinks.flatten ++ chain.topLinks
    val requiredAtWindows = required.map(resolveThroughProjects(_, links))
    def satisfiesParent(summary: ExchangeSummary): Boolean =
      summary.lastKeys.isEmpty || canRideExchange(summary.lastKeys, requiredAtWindows)

    if (satisfiesParent(source) && !satisfiesParent(candidate)) sourceOrder else candidateOrder
  }

  /**
   * Reorder the window chain topped by `plan`, if any, using any ancestor rank-filter
   * context. Returns the rewritten plan, or `None` to leave `plan` unchanged: no chain tops
   * `plan`, the chain is already in its target order (including the pin's safe order), or no
   * pairwise fallback swap applies. `parentClustering` can prefer source order for an
   * unpinned candidate on an exchange-count tie (see `preferSourceOrderForParent`).
   */
  private def reorderIfChainTop(
      plan: LogicalPlan,
      rankFilterContext: Option[RankFilterContext],
      parentClustering: Option[Seq[Expression]]): Option[LogicalPlan] = {
    val chain = collectChain(plan).getOrElse(return None)
    // Stack reorder needs two or more movable windows; otherwise the pairwise
    // fallback still applies the swaps it can.
    if (chain.windows.length < 2 || !reorderable(chain)) {
      // Pairwise fallback needs only pin eligibility; it prices actual plans itself.
      val pinTopWindow = rankCandidateIndex(rankFilterContext, chain)
        .contains(chain.windows.length - 1)
      pairwiseFallback(plan, chain, pinTopWindow)
    } else {
      // The pin decision and the pinned reorder must use one search: it is evaluated at most
      // once, and only when the decision or the reorder actually needs it (see
      // `groupLimitProbeCount`).
      lazy val pinnedOrder = groupLimitSafeOrder(chain, chain.windows.dropRight(1))
      // `None` pins the top window; `Some` is the order to permute all windows into.
      lazy val unpinned = unpinnedOrder(rankFilterContext, chain, pinnedOrder)
      // A non-transparent Project below the bottom window cuts the chain: the stack
      // reorder cannot see the windows under it. Move the bottom window across the cut
      // with the legacy pairwise swap (what the flag-off path does), then recurse on
      // the shortened chain. One window moves per swap, so this terminates; the lower
      // chain takes the moved windows and is re-collected on the next fixed-point
      // iteration.
      val bottomWindow = chain.windows.head
      val swappedBottom =
        transposeAdjacentPair.applyOrElse(bottomWindow, (_: LogicalPlan) => bottomWindow)
      if (!swappedBottom.fastEquals(bottomWindow)) {
        val shortened = rebuildWithSwappedBottom(chain, swappedBottom)
        Some(reorderIfChainTop(shortened, rankFilterContext, parentClustering)
          .getOrElse(shortened))
      } else {
        unpinned match {
          case Some(order) =>
            val preferred = preferSourceOrderForParent(chain, order, parentClustering)
            reorderChain(chain, pinTopWindow = false, preferred)
          case None => reorderChain(chain, pinTopWindow = true, pinnedOrder)
        }
      }
    }
  }

  /**
   * Rebuild the plan topped by `chain` with its bottom window replaced by
   * `swappedBottom` (the bottom window after a pairwise swap across the derived-`Project`
   * cut below it), keeping the between-window links, the windows above, and the top links
   * in place.
   */
  private def rebuildWithSwappedBottom(
      chain: WindowChain, swappedBottom: LogicalPlan): LogicalPlan = {
    var cur = swappedBottom
    chain.windows.indices.drop(1).foreach { i =>
      cur = chain.betweenLinks(i - 1).foldLeft(cur) { (c, link) =>
        link.withNewChildren(Seq(c))
      }
      cur = chain.windows(i).withNewChildren(Seq(cur))
    }
    chain.topLinks.foreach { link =>
      cur = link.withNewChildren(Seq(cur))
    }
    cur
  }

  /**
   * The keyed clustering `parent` may require from `child`, or `None` when it has no such
   * requirement. `inherited` is the requirement on the parent's own output; Filters pass it
   * through and Projects resolve it to their child. Join keys are specific to each input.
   */
  private def childClustering(
      parent: LogicalPlan,
      inherited: Option[Seq[Expression]],
      child: LogicalPlan): Option[Seq[Expression]] = parent match {
    case ExtractEquiJoinKeys(_, leftKeys, rightKeys, _, _, left, right, _) =>
      val keys = if (child.eq(left)) leftKeys else rightKeys
      Some(keys).filter(_.nonEmpty)
    case project: Project =>
      inherited.map(_.map(resolveThroughProjects(_, Seq(project))))
    case _: Filter => inherited
    case aggregate: Aggregate => Some(aggregate.groupingExpressions).filter(_.nonEmpty)
    case window: Window => Some(window.partitionSpec).filter(_.nonEmpty)
    case _ => None
  }

  /**
   * Reorder whole window chains to reduce inserted exchanges (see the `TransposeWindow`
   * overview for scope). Each chain is rewritten at its top boundary: the nearest ancestor
   * that is not a window or a transparent link, so that the whole chain is visible. The
   * bottom-up traversal also carries a rank Filter through deterministic Projects to that
   * boundary, allowing the pin to see through Projects that still cut the chain. Parent
   * clustering keys follow the same boundary for the equal-cost source-order preference.
   */
  private def reorderWindowStacks(plan: LogicalPlan): LogicalPlan = {
    def rewrite(
        plan: LogicalPlan,
        rankFilterContext: Option[RankFilterContext],
        parentClustering: Option[Seq[Expression]]): LogicalPlan = {
      if (!plan.containsPattern(WINDOW)) {
        return plan
      }

      // Only the first chain below a Filter can use its condition, so a deterministic Project
      // carries the context down and a Window resets it for the chains below. A Filter starts
      // a new context in its own branch below.
      val childContext = plan match {
        case project: Project if rankFilterContext.nonEmpty &&
          project.expressions.forall(_.deterministic) =>
          rankFilterContext.map(context =>
            context.copy(projects = project +: context.projects))
        case _ => None
      }

      // Rewrite children first, then reorder the chain they top. A node that is itself a
      // window or a transparent link is inside a chain, so nothing is reordered there: the
      // chain is reordered where it tops out, at the nearest ancestor that is neither (see
      // `reorderIfChainTop`). A filter is neither, so the reorder below it always applies, but
      // it is the one node that is replaced instead of its child, because the plan that keeps
      // the rank window under it restores the output order above the filter (see
      // `pinThroughFilter`).
      plan match {
        case filter: Filter =>
          val context = RankFilterContext(filter, Vector.empty)
          val rewritten = rewrite(filter.child, Some(context), parentClustering)
          // The pin may replace the filter itself (see `pinThroughFilter`); otherwise the chain
          // below it is reordered like any other boundary's, leaving the filter unchanged.
          pinThroughFilter(context, rewritten).getOrElse {
            val reordered = reorderIfChainTop(rewritten, Some(context), parentClustering)
              .getOrElse(rewritten)
            filter.withNewChildren(Seq(reordered))
          }
        case _ if plan.isInstanceOf[Window] || isTransparentLink(plan) =>
          plan.mapChildren { child =>
            val clustering = childClustering(plan, parentClustering, child)
            rewrite(child, childContext, clustering)
          }
        case _ =>
          plan.mapChildren { child =>
            val clustering = childClustering(plan, parentClustering, child)
            val rewritten = rewrite(child, childContext, clustering)
            reorderIfChainTop(rewritten, childContext, clustering).getOrElse(rewritten)
          }
      }
    }

    val rewritten = rewrite(plan, None, None)
    // The chain may reach the root of the plan, in which case no parent triggered above.
    reorderIfChainTop(rewritten, None, None).getOrElse(rewritten)
  }

  /** Whether the upper partition spec is a proper subset of the lower (legacy pairwise). */
  private def compatiblePartitions(ps1: Seq[Expression], ps2: Seq[Expression]): Boolean = {
    ps1.length < ps2.length && ps1.forall { expr1 =>
      ps2.exists(expr1.semanticEquals)
    }
  }

  /**
   * Common preconditions for swapping two adjacent windows: independence, determinism, and
   * nested partition specs. It has no frame or order-spec test, unlike `reorderable` on the
   * stack path (and unlike `CollapseWindow.windowsCompatible`), so an order-sensitive window
   * can still be swapped.
   */
  private def windowsCompatible(w1: Window, w2: Window): Boolean = {
    w1.references.intersect(w2.windowOutputSet).isEmpty &&
      w1.expressions.forall(_.deterministic) &&
      w2.expressions.forall(_.deterministic) &&
      compatiblePartitions(w1.partitionSpec, w2.partitionSpec)
  }

  /**
   * Local rewrite for one adjacent window pair, or Window-Project-Window, when
   * `windowsCompatible` permits the swap. Across a Project, the upper window must reference
   * only attributes available below the Project, since the swap moves it below the Project,
   * where the derived columns it references would otherwise be unavailable.
   */
  private def transposeAdjacentPair: PartialFunction[LogicalPlan, LogicalPlan] = {
    case w1 @ Window(_, _, _, w2 @ Window(_, _, _, grandChild, _), _)
        if windowsCompatible(w1, w2) =>
      Project(w1.output, w2.copy(child = w1.copy(child = grandChild)))

    case w1 @ Window(_, _, _, Project(pl, w2 @ Window(_, _, _, grandChild, _)), _)
        if windowsCompatible(w1, w2) && w1.references.subsetOf(grandChild.outputSet) =>
      Project(
        pl ++ w1.windowOutputSet,
        w2.copy(child = w1.copy(child = grandChild)))
  }

  /**
   * The original adjacent-pair transposition over a whole plan. Used when
   * `spark.sql.optimizer.windowReorder.enabled` is off, and (via
   * `transposeAdjacentPairsBounded`) as a per-chain fallback when stack reordering
   * rejects a chain.
   */
  private def transposeAdjacentPairs(plan: LogicalPlan): LogicalPlan =
    plan.transformUpWithPruning(_.containsPattern(WINDOW), ruleId)(transposeAdjacentPair)

  /**
   * Like `transposeAdjacentPairs`, but does not recurse into `bottomChild`. The chain's
   * bottom window is still considered, so a Window-Project-Window match can swap it with
   * the window immediately below a derived `Project` at that boundary.
   */
  private def transposeAdjacentPairsBounded(
      plan: LogicalPlan, bottomChild: LogicalPlan): LogicalPlan = {
    def rec(p: LogicalPlan): LogicalPlan = {
      if (p.fastEquals(bottomChild)) {
        p
      } else {
        val newChildren = p.children.map(rec)
        val updated =
          if (newChildren.zip(p.children).forall { case (n, o) => n eq o }) {
            p
          } else {
            p.withNewChildren(newChildren)
          }
        transposeAdjacentPair.applyOrElse(updated, (_: LogicalPlan) => updated)
      }
    }
    rec(plan)
  }

  def apply(plan: LogicalPlan): LogicalPlan = {
    if (conf.getConf(SQLConf.WINDOW_REORDER_ENABLED)) {
      reorderWindowStacks(plan)
    } else {
      transposeAdjacentPairs(plan)
    }
  }
}

/**
 * Infers filters from [[Generate]], such that rows that would have been removed
 * by this [[Generate]] can be removed earlier - before joins and in data sources.
 */
object InferFiltersFromGenerate extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan.transformUpWithPruning(
    _.containsPattern(GENERATE)) {
    case generate @ Generate(g, _, false, _, _, _) if canInferFilters(g) =>
      assert(g.children.length == 1)
      val input = g.children.head
      // Generating extra predicates here has overheads/risks:
      //   - We may evaluate expensive input expressions multiple times.
      //   - We may infer too many constraints later.
      //   - The input expression may fail to be evaluated under ANSI mode. If we reorder the
      //     predicates and evaluate the input expression first, we may fail the query unexpectedly.
      // To be safe, here we only generate extra predicates if the input is an attribute.
      // Note that, foldable input is also excluded here, to avoid constant filters like
      // 'size([1, 2, 3]) > 0'. These do not show up in child's constraints and then the
      // idempotence will break.
      if (input.isInstanceOf[Attribute]) {
        // Exclude child's constraints to guarantee idempotency
        val inferredFilters = ExpressionSet(
          Seq(GreaterThan(Size(input), Literal(0)), IsNotNull(input))
        ) -- generate.child.constraints

        if (inferredFilters.nonEmpty) {
          generate.copy(child = Filter(inferredFilters.reduce(And), generate.child))
        } else {
          generate
        }
      } else {
        generate
      }
  }

  private def canInferFilters(g: Generator): Boolean = g match {
    case _: ExplodeBase => true
    case _: Inline => true
    case _ => false
  }
}

/**
 * Generate a list of additional filters from an operator's existing constraint but remove those
 * that are either already part of the operator's condition or are part of the operator's child
 * constraints. These filters are currently inserted to the existing conditions in the Filter
 * operators and on either side of Join and AsOfJoin operators.
 *
 * Note: While this optimization is applicable to a lot of types of join, it primarily benefits
 * Inner and LeftSemi joins.
 */
object InferFiltersFromConstraints extends Rule[LogicalPlan]
  with PredicateHelper with ConstraintHelper {

  // Marks the Filters the AsOfJoin case adds, so the Filter case adds no failable, IN or
  // correlated EXISTS filter to them.
  private val asOfInputFilterTag = TreeNodeTag[Unit]("asOfInputFilter")

  def apply(plan: LogicalPlan): LogicalPlan = {
    if (conf.constraintPropagationEnabled) {
      inferFilters(plan, inferAcrossAsOfJoins(plan))
    } else {
      plan
    }
  }

  // The main plan inlines the body of a correlated scalar or lateral subquery and runs this rule
  // on it again, after later rules can have moved the Filters the AsOfJoin case added out of
  // their tag. So only that run infers filters across as-of joins. A correlated EXISTS or IN
  // body is inlined only after this batch, so it gets none, as before.
  // TODO: An uncorrelated LATERAL subquery is inlined too, so its body still goes through the
  //  AsOfJoin case twice.
  private def inferAcrossAsOfJoins(plan: LogicalPlan): Boolean = plan match {
    case s: Subquery if s.correlated => false
    case _ => conf.inferFiltersAcrossAsOfJoinEnabled
  }

  private def inferFilters(
      plan: LogicalPlan, acrossAsOfJoins: Boolean): LogicalPlan = plan.transformWithPruning(
    _.containsAnyPattern(FILTER, JOIN, AS_OF_JOIN)) {
    // The new filters go ahead of the condition, or, with
    // `spark.sql.optimizer.evaluateNotNullChecksInOrder`, each just before the first conjunct at
    // which the conjuncts so far imply it, see `withInferredPredicates`. Either way, one over a
    // column that can fail (see `failableOutput`) would compute that column on rows that the
    // conjuncts after it drop, so such a column gets none.
    case filter @ Filter(condition, child) =>
      val canAdd: Expression => Boolean =
        if (filter.getTagValue(asOfInputFilterTag).isDefined) canBeAsOfFilter else canBeFilter
      lazy val failable = failableOutput(child)
      val newFilters = (filter.constraints --
        (child.constraints ++ splitConjunctivePredicates(condition))).toSeq.filter { c =>
          canAdd(c) && !c.references.exists(failable.contains)
        }
      if (newFilters.nonEmpty) {
        Filter(withInferredPredicates(newFilters, condition, child), child)
      } else {
        filter
      }

    case join @ Join(left, right, joinType, conditionOpt, _) =>
      joinType match {
        // For inner join, we can infer additional filters for both sides. LeftSemi is kind of an
        // inner join, it just drops the right side in the final output.
        case _: InnerLike | LeftSemi =>
          val allConstraints = getAllConstraints(left, right, conditionOpt)
          val newLeft = inferNewFilter(left, allConstraints)
          val newRight = inferNewFilter(right, allConstraints)
          join.copy(left = newLeft, right = newRight)

        // For right outer join, we can only infer additional filters for left side.
        case RightOuter =>
          val allConstraints = getAllConstraints(left, right, conditionOpt)
          val newLeft = inferNewFilter(left, allConstraints)
          join.copy(left = newLeft)

        // For left join, we can only infer additional filters for right side.
        case LeftOuter | LeftAnti =>
          val allConstraints = getAllConstraints(left, right, conditionOpt)
          val newRight = inferNewFilter(right, allConstraints)
          join.copy(right = newRight)

        case _ => join
      }

    // A right row that fails the ON condition is never the match of any left row, so a filter
    // that follows from the left constraints and the ON condition can drop it before the join.
    // An inner join also drops the left rows without a match, so its left side gets one too.
    case j: AsOfJoin if acrossAsOfJoins =>
      lazy val allConstraints = getAllConstraints(j.left, j.right, j.condition)
      val newLeft = j.joinType match {
        case Inner => inferAsOfInputFilter(j.left, allConstraints)
        case LeftOuter => j.left
        case other =>
          throw SparkException.internalError(s"Unexpected as-of join type: $other")
      }
      // The join reads the right input lazily and reads one row past each key group. A right
      // filter changes which rows it reads, so a right ON key or a right input expression that
      // can fail could fail on a row the join did not read before.
      val rightKeys =
        j.condition.toSeq.flatMap(AsOfJoin.extractEquiJoinKeys(_, j.left, j.right)._2)
      val newRight = if (rightKeys.forall(cannotFail) && cannotFailAnywhere(j.right)) {
        inferAsOfInputFilter(j.right, allConstraints)
      } else {
        j.right
      }
      // A self join loses its shared exchange when only one input gets a filter: the right input
      // with LeftOuter, or the left input with Inner when the right one stays unfiltered above.
      // Leaving the other input unfiltered too when both inputs are the same plan would keep it,
      // but the filter drops rows before the shuffle.
      j.copy(left = newLeft, right = newRight)
  }

  /**
   * Adds the predicates inferred from the conjuncts of `condition` to it: at the front, or, with
   * `spark.sql.optimizer.evaluateNotNullChecksInOrder`, each just before the first conjunct at
   * which the conjuncts so far, with the constraints of `child`, imply it, so that evaluating the
   * condition in its order does not evaluate it before the conjuncts that precede that one, whose
   * errors it would hide, e.g. `isnotnull(x)` from `x > 0` in `y + 1 > 0 AND x > 0`. With
   * whole-stage codegen, a check is still generated before the first conjunct that references its
   * column, see `GeneratePredicateHelper.precedingNotNullChecks`, so for `coalesce(x, 1) + y > 0
   * AND x > 0` only the order of the plan changes. The constraints are assumed to only grow with
   * the prefix, so the first implying prefix of each predicate is found by a search that doubles
   * the prefix until it implies the predicate, then halves the last range; the constraints of each
   * prefix are computed once. If a longer prefix lost a constraint, a predicate would only be
   * placed later. The prefixes and the condition are built as balanced trees, as the parser builds
   * a long chain of `AND`.
   */
  private def withInferredPredicates(
      inferred: Seq[Expression],
      condition: Expression,
      child: LogicalPlan): Expression = {
    if (conf.evaluateNotNullChecksInOrder) {
      val conjuncts = splitConjunctivePredicates(condition)
      val implied = mutable.HashMap.empty[Int, ExpressionSet]
      def impliedBy(k: Int): ExpressionSet = implied.getOrElseUpdate(k,
        Filter(buildBalancedPredicate(conjuncts.take(k + 1), And), child).constraints)
      val placed = Array.fill(conjuncts.length)(Seq.empty[Expression])
      // Places `preds`, each implied by the first `hi + 1` conjuncts and not by the first `lo`.
      def place(preds: Seq[Expression], lo: Int, hi: Int): Unit = if (preds.nonEmpty) {
        if (lo == hi) {
          placed(lo) = preds
        } else {
          val mid = (lo + hi) / 2
          val (atOrBefore, after) = preds.partition(impliedBy(mid).contains)
          place(atOrBefore, lo, mid)
          place(after, mid + 1, hi)
        }
      }
      // The whole condition implies every inferred predicate, since they come from the
      // constraints of the filter, so the last range ends at the last conjunct.
      val last = conjuncts.length - 1
      var remaining = inferred
      var lo = 0
      var hi = 0
      while (remaining.nonEmpty) {
        val (now, later) =
          if (hi == last) (remaining, Nil) else remaining.partition(impliedBy(hi).contains)
        place(now, lo, hi)
        remaining = later
        lo = hi + 1
        hi = math.min(2 * hi + 1, last)
      }
      buildBalancedPredicate(conjuncts.zip(placed).flatMap { case (c, ps) => ps :+ c }, And)
    } else {
      And(inferred.reduce(And), condition)
    }
  }

  private def getAllConstraints(
      left: LogicalPlan,
      right: LogicalPlan,
      conditionOpt: Option[Expression]): ExpressionSet = {
    val baseConstraints = left.constraints.union(right.constraints)
      .union(ExpressionSet(conditionOpt.map(splitConjunctivePredicates).getOrElse(Nil)))
    baseConstraints
      .union(inferAdditionalConstraints(baseConstraints))
      .union(inferConstraintsFromLiteralBindings(baseConstraints))
  }

  private def inferNewFilter(
      plan: LogicalPlan,
      constraints: ExpressionSet,
      canAdd: Expression => Boolean = canBeFilter): LogicalPlan = {
    val newPredicates = (constraints
      .union(constructIsNotNullConstraints(constraints, plan.output))
      .filter { c =>
        c.references.nonEmpty && c.references.subsetOf(plan.outputSet) && c.deterministic
      } -- plan.constraints).toSeq.filter(canAdd)
    if (newPredicates.isEmpty) {
      plan
    } else {
      Filter(newPredicates.reduce(And), plan)
    }
  }

  /** Whether no expression of `plan` can fail. Aliases and sort orders count as their child. */
  private def cannotFailAnywhere(plan: LogicalPlan): Boolean = !plan.exists {
    _.expressions.exists {
      case a: Alias => !cannotFail(a.child)
      case s: SortOrder => !cannotFail(s.child)
      case e => !cannotFail(e)
    }
  }

  private def inferAsOfInputFilter(plan: LogicalPlan, constraints: ExpressionSet): LogicalPlan = {
    // Under the legacy flag, a later run of this rule infers with canBeFilter from a Filter that
    // lost its tag, so an equality or literal added here could lead to a filter that can fail.
    // IS NOT NULL takes no part in that inference.
    val canAdd: Expression => Boolean = if (conf.legacyInferFailableFiltersFromConstraints) {
      c => c.isInstanceOf[IsNotNull] && canBeAsOfFilter(c)
    } else {
      canBeAsOfFilter
    }
    val newPlan = inferNewFilter(plan, constraints, canAdd)
    if (newPlan ne plan) newPlan.setTagValue(asOfInputFilterTag, ())
    newPlan
  }

  private def canBeFilter(constraint: Expression): Boolean =
    conf.legacyInferFailableFiltersFromConstraints || cannotFail(constraint)

  /**
   * An as-of input gets no filter that can fail, even with the legacy flag on, since as-of joins
   * had no inferred filters before. Nor an IN or correlated EXISTS filter: a sort-merge semi join
   * makes the as-of join sort that input again, and a NOT IN over nullable columns is a
   * nested-loop join if it has several columns or spark.sql.optimizeNullAwareAntiJoin is off.
   */
  private def canBeAsOfFilter(constraint: Expression): Boolean =
    !SubqueryExpression.hasInOrCorrelatedExistsSubquery(constraint) && cannotFail(constraint)

  /**
   * A constraint only says what holds on the rows an operator outputs. As a filter, it also runs
   * on rows and values the query may never evaluate it on, e.g. `10 / x > 0` from `x = y AND
   * 10 / y > 0` on a row where `x` is 0 and `y` is not, so only a constraint that cannot fail
   * becomes a filter. Constant parts count as what they evaluate to, as they are folded right
   * after this rule. An uncorrelated subquery counts as a constant, as it runs once whichever
   * rows use it, and a correlated one by its values and its correlation condition. Callers pass
   * the original expressions, because [[ExpressionSet.filter]] tests the canonicalized ones.
   */
  private def cannotFail(constraint: Expression): Boolean = ExprUtils.canEvaluateUnconditionally(
    stripCannotFail(ConstantFolding.constantFolding(constraint, isConditionalBranch = true)))

  private def stripCannotFail(e: Expression): Expression = e match {
    // An integral remainder by a non-zero constant, e.g. `x % 2 = 0`, never fails.
    case r: Remainder if r.dataType.isInstanceOf[IntegralType] && isNonZeroIntegral(r.right) =>
      stripCannotFail(r.left)
    case i: InSubquery =>
      (i.values.map(IsNotNull(_)) ++ i.query.joinCond).map(stripCannotFail).reduce[Expression](And)
    case x: Exists =>
      x.joinCond.map(stripCannotFail).foldLeft[Expression](Literal.TrueLiteral)(And)
    case s: ScalarSubquery if !s.isCorrelated => Literal.create(null, s.dataType)
    case other => other.mapChildren(stripCannotFail)
  }

  private def isNonZeroIntegral(e: Expression): Boolean = e match {
    case Literal(v, _: IntegralType) => v != null && v != 0
    case _ => false
  }
}

/**
 * Combines all adjacent [[Union]] operators into a single [[Union]].
 */
object CombineUnions extends Rule[LogicalPlan] {
  import CollapseProject.{buildCleanedProjectList, canCollapseExpressions}
  import PushProjectionThroughUnion.{canPushProjectionThroughUnion, pushProjectionThroughUnion}

  def apply(plan: LogicalPlan): LogicalPlan = plan.transformDownWithPruning(
    _.containsAnyPattern(UNION, SEQUENTIAL_STREAMING_UNION, DISTINCT_LIKE), ruleId) {
    // Flatten Union or SequentialStreamingUnion.
    // This is safe because flattening preserves child ordering.
    case SequentialOrSimpleUnion(u) => flattenUnion(u, false)
    case Distinct(SequentialOrSimpleUnion(u)) => Distinct(flattenUnion(u, true))
    // Only handle distinct-like 'Deduplicate', where the keys == output
    case d @ Deduplicate(keys: Seq[Attribute], SequentialOrSimpleUnion(u), _)
        if AttributeSet(keys) == u.outputSet =>
      d.copy(child = flattenUnion(u, true))
    case d @ DeduplicateWithinWatermark(keys: Seq[Attribute], SequentialOrSimpleUnion(u), _)
      if AttributeSet(keys) == u.outputSet =>
      d.copy(child = flattenUnion(u, true))
  }

  private def flattenUnion(union: UnionBase, flattenDistinct: Boolean): UnionBase = {
    val topByName = SequentialOrSimpleUnion.byName(union)
    val topAllowMissingCol = SequentialOrSimpleUnion.allowMissingCol(union)

    // Helper to check if a union can be merged with the top-level union
    def canMerge(u: UnionBase): Boolean = {
      SequentialOrSimpleUnion.isSameType(union, u) &&
        SequentialOrSimpleUnion.byName(u) == topByName &&
        SequentialOrSimpleUnion.allowMissingCol(u) == topAllowMissingCol
    }

    val stack = mutable.Stack[LogicalPlan](union)
    val flattened = mutable.ArrayBuffer.empty[LogicalPlan]
    // Note that we should only flatten the unions with same byName and allowMissingCol.
    // Although we do `UnionCoercion` at analysis phase, we manually run `CombineUnions`
    // in some places like `Dataset.union`. Flattening unions with different resolution
    // rules (by position and by name) could cause incorrect results.
    while (stack.nonEmpty) {
      stack.pop() match {
        case p1 @ Project(_, p2: Project)
            if canCollapseExpressions(p1.projectList, p2.projectList, alwaysInline = false) &&
              !p1.projectList.exists(SubqueryExpression.hasCorrelatedSubquery) &&
              !p2.projectList.exists(SubqueryExpression.hasCorrelatedSubquery) =>
          val newProjectList = buildCleanedProjectList(p1.projectList, p2.projectList)
          stack.pushAll(Seq(p2.copy(projectList = newProjectList)))
        case Distinct(SequentialOrSimpleUnion(u)) if flattenDistinct && canMerge(u) =>
          stack.pushAll(u.children.reverse)
        // Only handle distinct-like 'Deduplicate', where the keys == output
        case Deduplicate(keys: Seq[Attribute], SequentialOrSimpleUnion(u), _)
            if flattenDistinct && canMerge(u) && AttributeSet(keys) == u.outputSet =>
          stack.pushAll(u.children.reverse)
        case SequentialOrSimpleUnion(u) if canMerge(u) =>
          stack.pushAll(u.children.reverse)
        // Push down projection through union and then push pushed plan to Stack if
        // there is a Project.
        case project @ Project(projectList, Distinct(SequentialOrSimpleUnion(u)))
            if projectList.forall(_.deterministic) && u.children.nonEmpty &&
              flattenDistinct && canMerge(u) &&
              canPushProjectionThroughUnion(project) =>
          stack.pushAll(pushProjectionThroughUnion(projectList, u).reverse)
        case project @ Project(
            projectList, Deduplicate(keys: Seq[Attribute], SequentialOrSimpleUnion(u), _))
            if projectList.forall(_.deterministic) && flattenDistinct && canMerge(u) &&
              AttributeSet(keys) == u.outputSet && canPushProjectionThroughUnion(project) =>
          stack.pushAll(pushProjectionThroughUnion(projectList, u).reverse)
        case project @ Project(projectList, SequentialOrSimpleUnion(u))
            if projectList.forall(_.deterministic) && u.children.nonEmpty &&
              canMerge(u) && canPushProjectionThroughUnion(project) =>
          stack.pushAll(pushProjectionThroughUnion(projectList, u).reverse)
        case child =>
          flattened += child
      }
    }
    SequentialOrSimpleUnion.withNewChildren(union, flattened.toSeq)
  }
}

/**
 * Combines two adjacent [[Filter]] operators into one, merging the non-redundant conditions into
 * one conjunctive predicate.
 */
object CombineFilters extends Rule[LogicalPlan] with PredicateHelper {
  def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsPattern(FILTER), ruleId)(applyLocally)

  val applyLocally: PartialFunction[LogicalPlan, LogicalPlan] = {
    // Combines the conjuncts of the outer condition that may be evaluated ahead of the others
    // (see `splitMovable`) into the inner filter, and keeps the rest in a filter above it. The
    // inner condition must be deterministic. When it is throwable, e.g. one that `ReorderJoin`
    // keeps in a filter in place of the top join, only the outer conjuncts that can not fail are
    // combined: the inner filter drops a row on which its condition is NULL, but `NULL AND x`
    // evaluates `x`.
    case Filter(fc, nf @ Filter(nc, grandChild)) if nc.deterministic =>
      val (movable, rest) = splitMovable(
        splitConjunctivePredicates(fc), Seq(grandChild), afterBarrier = nc.throwable)
      val mergedFilter = (ExpressionSet(movable) --
        ExpressionSet(splitConjunctivePredicates(nc))).reduceOption(And) match {
        case Some(ac) =>
          Filter(And(nc, ac), grandChild)
        case None =>
          nf
      }
      rest.reduceOption(And).map(c => Filter(c, mergedFilter)).getOrElse(mergedFilter)
  }
}

/**
 * Removes Sort operations if they don't affect the final output ordering.
 * Note that changes in the final output ordering may affect the file size (SPARK-32318).
 * This rule handles the following cases:
 * 1) if the sort order is empty or the sort order does not have any reference
 * 2) if there is another Sort operator separated by 0...n Project, Filter, Repartition or
 *    RepartitionByExpression, RebalancePartitions (with deterministic expressions) operators
 * 3) if the Sort operator is within Join separated by 0...n Project, Filter, Repartition or
 *    RepartitionByExpression, RebalancePartitions (with deterministic expressions) operators only
 *    and the Join condition is deterministic
 * 4) if the Sort operator is within GroupBy separated by 0...n Project, Filter, Repartition or
 *    RepartitionByExpression, RebalancePartitions (with deterministic expressions) operators only
 *    and the aggregate function is order irrelevant
 */
object EliminateSorts extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan.transformUpWithPruning(_.containsPattern(SORT)) {
    case s @ Sort(orders, _, child, _) if orders.isEmpty || orders.exists(_.child.foldable) =>
      val newOrders = orders.filterNot(_.child.foldable)
      if (newOrders.isEmpty) {
        child
      } else {
        s.copy(order = newOrders)
      }
    case s @ Sort(_, global, child, _) => s.copy(child = recursiveRemoveSort(child, global))
    case j @ Join(originLeft, originRight, _, cond, _) if cond.forall(_.deterministic) =>
      j.copy(left = recursiveRemoveSort(originLeft, true),
        right = recursiveRemoveSort(originRight, true))
    case g @ Aggregate(_, aggs, originChild, _) if isOrderIrrelevantAggs(aggs) =>
      g.copy(child = recursiveRemoveSort(originChild, true))
  }

  /**
   * If the upper sort is global then we can remove the global or local sort recursively.
   * If the upper sort is local then we can only remove the local sort recursively.
   */
  private def recursiveRemoveSort(
      plan: LogicalPlan,
      canRemoveGlobalSort: Boolean): LogicalPlan = {
    if (!plan.containsPattern(SORT)) {
      return plan
    }
    plan match {
      case Sort(_, global, child, _) if canRemoveGlobalSort || !global =>
        recursiveRemoveSort(child, canRemoveGlobalSort)
      case other if canEliminateSort(other) =>
        other.withNewChildren(other.children.map(c => recursiveRemoveSort(c, canRemoveGlobalSort)))
      case other if canEliminateGlobalSort(other) =>
        other.withNewChildren(other.children.map(c => recursiveRemoveSort(c, true)))
      case _ => plan
    }
  }

  private def canEliminateSort(plan: LogicalPlan): Boolean = plan match {
    case p: Project => p.projectList.forall(_.deterministic)
    case f: Filter => f.condition.deterministic
    case _: LocalLimit => true
    case _ => false
  }

  private def canEliminateGlobalSort(plan: LogicalPlan): Boolean = plan match {
    case r: RepartitionByExpression => r.partitionExpressions.forall(_.deterministic)
    case r: RebalancePartitions => r.partitionExpressions.forall(_.deterministic)
    case _: Repartition => true
    case _ => false
  }

  private def isOrderIrrelevantAggs(aggs: Seq[NamedExpression]): Boolean = {
    def isOrderIrrelevantAggFunction(func: AggregateFunction): Boolean = func match {
      case _: Min | _: Max | _: Count | _: BitAggregate => true
      // Arithmetic operations for floating-point values are order-sensitive
      // (they are not associative).
      case _: Sum | _: Average | _: CentralMomentAgg =>
        !Seq(FloatType, DoubleType)
          .exists(e => DataTypeUtils.sameType(e, func.children.head.dataType))
      case _ => false
    }

    def checkValidAggregateExpression(expr: Expression): Boolean = expr match {
      case _: AttributeReference => true
      case ae: AggregateExpression => isOrderIrrelevantAggFunction(ae.aggregateFunction)
      case _: UserDefinedExpression => false
      case e => e.children.forall(checkValidAggregateExpression)
    }

    aggs.forall(checkValidAggregateExpression)
  }
}

/**
 * Removes filters that can be evaluated trivially.  This can be done through the following ways:
 * 1) by eliding the filter for cases where it will always evaluate to `true`.
 * 2) by substituting a dummy empty relation when the filter will always evaluate to `false`.
 * 3) by eliminating the always-true conditions given the constraints on the child's output.
 */
object PruneFilters extends Rule[LogicalPlan] with PredicateHelper {
  private def shouldApply(child: LogicalPlan): Boolean =
    SQLConf.get.getConf(SQLConf.PRUNE_FILTERS_CAN_PRUNE_STREAMING_SUBPLAN) || !child.isStreaming

  def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsPattern(FILTER), ruleId) {
    // If the filter condition always evaluate to true, remove the filter.
    case Filter(Literal(true, BooleanType), child) => child
    // If the filter condition always evaluate to null or false,
    // replace the input with an empty relation.
    case Filter(Literal(null, _), child) if shouldApply(child) =>
      LocalRelation(child.output, data = Seq.empty, isStreaming = child.isStreaming)
    case Filter(Literal(false, BooleanType), child) if shouldApply(child) =>
      LocalRelation(child.output, data = Seq.empty, isStreaming = child.isStreaming)
    // Unwrap literals only in filter conditions to preserve typed inferred scan metadata.
    // Simplify and prune immediately, since this rule also runs in Once batches.
    case f @ Filter(fc, _) if fc.containsPattern(INFERRED_FILTER) && fc.exists {
        case InferredFilter(_: Literal, _) => true
        case _ => false
      } =>
      val unwrapped = fc.transform { case InferredFilter(l: Literal, _) => l }
      val simplified = unwrapped.transformUp(BooleanSimplification.actualExprTransformer)
      apply(f.copy(condition = simplified))
    // If any deterministic condition is guaranteed to be true given the constraints on the child's
    // output, remove the condition
    case f @ Filter(fc, p: LogicalPlan) =>
      val (prunedPredicates, remainingPredicates) =
        splitConjunctivePredicates(fc).partition { cond =>
          cond.deterministic && p.constraints.contains(cond)
        }
      if (prunedPredicates.isEmpty) {
        f
      } else if (remainingPredicates.isEmpty) {
        p
      } else {
        val newCond = remainingPredicates.reduce(And)
        Filter(newCond, p)
      }
  }
}

/**
 * The unified version for predicate pushdown of normal operators and joins.
 * This rule improves performance of predicate pushdown for cascading joins such as:
 *  Filter-Join-Join-Join. Most predicates can be pushed down in a single pass.
 */
object PushDownPredicates extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsAnyPattern(FILTER, JOIN, AS_OF_JOIN, EXTERNAL_LOOKUP_JOIN)) {
    CombineFilters.applyLocally
      .orElse(PushPredicateThroughNonJoin.applyLocally)
      .orElse(PushPredicateThroughJoin.applyLocally)
  }
}

/**
 * Pushes [[Filter]] operators through many operators iff:
 * 1) the operator is deterministic
 * 2) the predicate is deterministic and the operator will not change any of rows.
 * 3) We don't add double evaluation OR double evaluation would be cheap OR we're configured to.
 *
 */
object PushPredicateThroughNonJoin extends Rule[LogicalPlan] with PredicateHelper {
  def apply(plan: LogicalPlan): LogicalPlan = plan transform applyLocally

  val applyLocally: PartialFunction[LogicalPlan, LogicalPlan] = {
    // Projections are a special case because the filter _may_ contain references to fields added in
    // the projection that we wish to copy. We shouldn't blindly copy everything
    // since double evaluation all operations can be expensive (unless the broken behavior is
    // enabled by the user). The double filter eval regression was added in Spark 3 fixed in 4.2.
    // The _new_ default algorithm works as follows:
    // Provided filters are broken up based on their &&s for separate evaluation.
    // We track which components of the projection are used in the filters.
    //
    // 1) The filter does not reference anything in the projection: pushed
    // 2) Filter which reference _inexpensive_ items in projection: pushed and reference resolved
    //    resulting in double evaluation, but only of inexpensive items -- worth it to filter
    //    records sooner.
    // (Case 1 & 2 are treated as "cheap" predicates)
    // 3) When a filter references expensive-to-compute references we do not push it; it stays
    //    above the projection.
    // Note that a given filter may contain parts (separated by logical ands) from all cases.
    // We handle each part separately according to the logic above.
    // Additional restrictions:
    // SPARK-60602: A throwable part (including one over a throwable alias) must not be
    // evaluated on rows the parts written before it would have filtered out. So it is pushed
    // only when no expensive part is written before it, and the parts left above the
    // projection keep their written order.
    // SPARK-13473: We can't push the predicate down when the underlying projection output non-
    // deterministic field(s).  Non-deterministic expressions are essentially stateful. This
    // implies that, for a given input row, the output are determined by the expression's initial
    // state and all the input rows processed before. In another word, the order of input rows
    // matters for non-deterministic expressions, while pushing down predicates changes the order.
    // This also applies to Aggregate.
    case f @ Filter(condition, project @ Project(fields, grandChild))
      if fields.forall(_.deterministic) && canPushThroughCondition(grandChild, condition) =>
      // All of the aliases in the projection
      val aliasMap = getAliasMap(project)
      if (!SQLConf.get.avoidDoubleFilterEval) {
        // If the user is ok with double evaluation of projections short circuit
        project.copy(child = Filter(replaceAlias(condition, aliasMap), grandChild))
      } else {
        // Break up the filter into its respective components by &&s.
        val splitCondition = splitConjunctivePredicates(condition)
        // Find the different aliases each component of the filter uses.
        val originalAndRewrittenConditionsWithUsedAlias = splitCondition.map { cond =>
          // Here we get which aliases were used in a given filter so we can see if the filter
          // referenced an expensive alias v.s. just checking if the filter is expensive.
          val (replaced, usedAliases) = replaceAliasWhileTracking(cond, aliasMap)
          (cond, usedAliases, replaced)
        }
        // A component is cheap if it uses nothing expensive from the projection: either it
        // uses nothing at all, or only inexpensive items. Then we can push it because it might
        // eliminate more data quickly and it may also be something which could be evaluated at
        // the storage layer. We may wish to improve this heuristic in the future.
        def isCheap(used: AttributeMap[Alias]): Boolean = !used.exists(a => isExpensive(a._2.child))
        // Split the filter's components into cheap and expensive while keeping track of
        // what each references from the projection. The cheap components written before the
        // first expensive one are all pushed. After it, a throwable component (e.g.
        // `raise_error`, possibly inside a projected alias) stays above with the expensive ones,
        // so it is not evaluated on rows the components before it would have filtered out.
        val (cheapWithUsed, expensiveWithUsed) = splitPushable(
          originalAndRewrittenConditionsWithUsedAlias)(
          canPush = { case (_, used, _) => isCheap(used) },
          throwable = { case (_, _, replaced) => replaced.throwable })
        // Short circuit if we do not have any cheap filters return the original filter as is.
        if (cheapWithUsed.isEmpty) {
          f
        } else {
          // Make a base instance which has all of the cheap filters (cases 1 & 2) pushed down,
          // with the non-expensive aliases they reference resolved.
          val combinedCheapFilter = cheapWithUsed.map(_._3).reduce(And)
          val baseChild = Filter(combinedCheapFilter, child = grandChild)
          // Take our projection and place it on top of the pushed filters.
          val topProjection = project.copy(child = baseChild)

          // If we pushed all the filters we can return the projection
          if (expensiveWithUsed.isEmpty) {
            topProjection
          } else {
            // Finally add any filters which could not be pushed, in the order they were
            // written, so a throwable one still only sees the rows the ones before it kept.
            Filter(expensiveWithUsed.map(_._1).reduce(And), topProjection)
          }
        }
      }

    // We can push down deterministic predicate through Aggregate, including throwable predicate.
    // If we can push down a filter through Aggregate, it means the filter only references the
    // grouping keys or constants. The Aggregate operator can't reduce distinct values of grouping
    // keys so the filter won't see any new data after push down. Float/double grouping keys are
    // normalized by the Aggregate, so the pushed filter reads them normalized wherever that could
    // change its result (see `pushBelowAggregate`). A throwable predicate written after one that
    // stays up is not pushed, though (see `splitPushable`). This includes a predicate over a
    // throwable alias of the aggregate.
    case filter @ Filter(condition, aggregate: Aggregate)
      if aggregate.aggregateExpressions.forall(_.deterministic)
        && aggregate.groupingExpressions.nonEmpty =>
      val (pushDown, stayUp) = pushBelowAggregate(splitConjunctivePredicates(condition), aggregate)

      if (pushDown.nonEmpty) {
        val newAggregate = aggregate.copy(child = Filter(pushDown.reduce(And), aggregate.child))
        // If there is no more filter to stay up, just eliminate the filter.
        // Otherwise, create "Filter(stayUp) <- Aggregate <- Filter(pushDownPredicate)".
        if (stayUp.isEmpty) newAggregate else Filter(stayUp.reduce(And), newAggregate)
      } else {
        filter
      }

    // Push [[Filter]] operators through [[Window]] operators. Parts of the predicate that can be
    // pushed beneath must satisfy the following conditions:
    // 1. All the expressions are part of window partitioning key. The expressions can be compound.
    // 2. Deterministic.
    // 3. Not throwable, if a predicate written before it stays up (see `splitPushable`).
    case filter @ Filter(condition, w: Window)
      if w.partitionSpec.forall(_.isInstanceOf[AttributeReference]) =>
      val partitionAttrs = AttributeSet(w.partitionSpec.flatMap(_.references))

      val (pushDown, stayUp) = splitPushableConjuncts(condition) { cond =>
        cond.deterministic && cond.references.subsetOf(partitionAttrs)
      }

      if (pushDown.nonEmpty) {
        val pushDownPredicate = pushDown.reduce(And)
        val newWindow = w.copy(child = Filter(pushDownPredicate, w.child))
        if (stayUp.isEmpty) newWindow else Filter(stayUp.reduce(And), newWindow)
      } else {
        filter
      }

    case filter @ Filter(condition, union: Union) =>
      // Union could change the rows, so non-deterministic predicate can't be pushed down
      val (pushDown, stayUp) = splitPushableConjuncts(condition)(_.deterministic)

      if (pushDown.nonEmpty) {
        val pushDownCond = pushDown.reduceLeft(And)
        // The union is the child of the filter so it's children are grandchildren.
        // Moves filters down to the grandchild if there is an element in the grand child's
        // output which is semantically equal to the filter being evaluated.
        val output = union.output
        val newGrandChildren = union.children.map { grandchild =>
          val newCond = pushDownCond transform {
            case a: Attribute if output.exists(_.exprId == a.exprId) =>
              grandchild.output(output.indexWhere(_.exprId == a.exprId))
          }
          assert(newCond.references.subsetOf(grandchild.outputSet))
          Filter(newCond, grandchild)
        }
        val newUnion = union.withNewChildren(newGrandChildren)
        if (stayUp.nonEmpty) {
          // If there is any filter we can't push evaluate them post union
          Filter(stayUp.reduceLeft(And), newUnion)
        } else {
          // If we pushed all filters then just return the new union.
          newUnion
        }
      } else {
        // If we can't push anything just return the initial filter.
        filter
      }

    case filter @ Filter(condition, watermark: EventTimeWatermark) =>
      val (pushDown, stayUp) = splitPushableConjuncts(condition) { p =>
        p.deterministic && !p.references.contains(watermark.eventTime)
      }

      if (pushDown.nonEmpty) {
        val pushDownPredicate = pushDown.reduceLeft(And)
        val newWatermark = watermark.copy(child = Filter(pushDownPredicate, watermark.child))
        // If there is no more filter to stay up, just eliminate the filter.
        // Otherwise, create "Filter(stayUp) <- watermark <- Filter(pushDownPredicate)".
        if (stayUp.isEmpty) newWatermark else Filter(stayUp.reduceLeft(And), newWatermark)
      } else {
        filter
      }

    case filter @ Filter(_, u: UnaryNode)
        if canPushThrough(u) && u.expressions.forall(_.deterministic) =>
      pushDownPredicate(filter, u.child, keepThrowableUp = canDropRows(u)) { predicate =>
        u.withNewChildren(Seq(Filter(predicate, u.child)))
      }
  }

  def canPushThrough(p: UnaryNode): Boolean = p match {
    // Note that some operators (e.g. project, aggregate, union) are being handled separately
    // (earlier in this rule).
    case _: AppendColumns => true
    case _: Distinct => true
    case _: Generate => true
    case _: Pivot => true
    case _: RepartitionByExpression => true
    case _: Repartition => true
    case _: RebalancePartitions => true
    case _: ScriptTransformation => true
    case _: Sort => true
    case _: ExecuteExternalUDF => true
    case _: BatchEvalPython => true
    case _: ArrowEvalPython => true
    case _: Expand => true
    case _: BinBy => true
    case _ => false
  }

  /**
   * Whether an operator of [[canPushThrough]] can output no row for an input row. Below such an
   * operator, a pushed condition sees the input rows it drops, which the condition above it
   * would never see.
   */
  private def canDropRows(p: UnaryNode): Boolean = p match {
    case g: Generate => !g.outer
    case _: ScriptTransformation => true
    case _ => false
  }

  // Splits `conds`, the conjuncts of a filter on top of `aggregate`, into the ones to push below
  // it, rewritten in terms of the aggregate's child, and the ones that stay above it. A conjunct
  // can be pushed if it is deterministic and, after alias expansion, only reads the aggregate's
  // child (that is, grouping keys and constants), unless it is throwable and a conjunct written
  // before it stays above (see `splitPushable`). Expressions above the aggregate see its
  // float/double grouping keys normalized (see NormalizeFloatingNumbers: -0.0 becomes 0.0 and every
  // NaN becomes one canonical NaN), so a pushed conjunct reads them normalized too, wherever the
  // raw value could change its result. If the form of the keys the aggregate outputs may still
  // change (with grouped-agg pandas UDFs, see NormalizeFloatingNumbers.mayChangeKeyForm), a
  // conjunct that normalizing would change stays above it instead, where it reads whatever the
  // final plan outputs. Streaming aggregates keep the previous behavior, with conjuncts pushed
  // below them unnormalized: rules can still replace them with a Project of the raw keys (see
  // NormalizeFloatingNumbers.readsNormalizedKeys), and keeping a conjunct above one could separate
  // two aggregates that RemoveRedundantAggregates would merge, adding a stateful operator.
  private[optimizer] def pushBelowAggregate(
      conds: Seq[Expression],
      aggregate: Aggregate): (Seq[Expression], Seq[Expression]) = {
    val aliasMap = getAliasMap(aggregate)
    val keys = if (aggregate.isStreaming) {
      Nil
    } else {
      aggregate.groupingExpressions
        .filter(e => NormalizeFloatingNumbers.needNormalize(e.dataType))
        .map(trimAliases)
    }
    val variantKeys = if (aggregate.isStreaming || !conf.insertVariantCanonicalizationEnabled) {
      Nil
    } else {
      val candidates = aggregate.groupingExpressions
        .filter(InsertVariantCanonicalization.variantTypeExistsRecursively)
        .map(trimAliases)
      if (candidates.isEmpty) {
        Nil
      } else {
        val known = InsertVariantCanonicalization.canonicalizedOutputAttributes(aggregate.child)
        candidates.filterNot(InsertVariantCanonicalization.isCanonicalized(_, known))
      }
    }
    val mayChangeKeyForm = NormalizeFloatingNumbers.mayChangeKeyForm(aggregate)
    // (condition, condition with aliases expanded, pushed form or None if it cannot be pushed)
    val candidates = conds.map { cond =>
      val replaced = replaceAlias(cond, aliasMap)
      val pushable = cond.deterministic && cond.references.nonEmpty &&
        replaced.references.subsetOf(aggregate.child.outputSet)
      val normalized = if (pushable && keys.nonEmpty) {
        normalizeGroupingExpressions(replaced, keys)
      } else {
        replaced
      }
      val canPush = pushable &&
        (!mayChangeKeyForm || normalized.fastEquals(replaced)) &&
        (variantKeys.isEmpty || !readsRawVariantKey(replaced, variantKeys))
      (cond, replaced, if (canPush) Some(normalized) else None)
    }
    // The aliases are expanded in the pushed conjunct, so a conjunct over a throwable alias is
    // throwable too.
    val (pushDown, stayUp) = splitPushable(candidates)(
      canPush = _._3.isDefined,
      throwable = { case (_, replaced, _) => replaced.throwable })
    (pushDown.map(_._3.get), stayUp.map(_._1))
  }

  // Returns true if `e` reads a Variant grouping key outside of its canonicalized form or a
  // null check. Pushing such a conjunct below the aggregate would evaluate it on the raw bytes
  // before grouping merges equal Variants into one canonical value.
  private def readsRawVariantKey(e: Expression, variantKeys: Seq[Expression]): Boolean = e match {
    case _: CanonicalizeVariant | _: KnownVariantCanonicalized
        if variantKeys.exists(k =>
          InsertVariantCanonicalization.canonicalizeVariantsRecursively(k)
            .semanticEquals(e)) => false
    case IsNull(child) if variantKeys.exists(_.semanticEquals(child)) => false
    case IsNotNull(child) if variantKeys.exists(_.semanticEquals(child)) => false
    case _ if variantKeys.exists(_.semanticEquals(e)) => true
    case _ => e.children.exists(readsRawVariantKey(_, variantKeys))
  }

  // Rewrites `e` so that it gives the same result on the raw values of `grouping` as `e` gives on
  // their normalized values (see NormalizeFloatingNumbers). Each occurrence of a grouping
  // expression is wrapped in its normalized form, with one exception: a float/double attribute
  // that is a direct operand of one of the comparisons matched below is left as is, and so is a
  // float attribute widened to double (as when a FLOAT column is compared with a DOUBLE or
  // DECIMAL value), since widening keeps -0.0 and NaN. Those comparisons already treat -0.0 and
  // 0.0 as equal and all NaNs as equal (see SQLOrderingUtil.compareDoubles and
  // CodegenContext.genEqual), and so does InSet, an IN list that OptimizeIn converted. IsNull,
  // IsNotNull and IsNaN cannot tell normalized values apart either, nor can an IN subquery, which
  // becomes a join on EqualTo conditions (whose keys NormalizeFloatingNumbers normalizes on both
  // sides when it is an equi-join). So wrapping would not change the result, and leaving them as
  // is keeps plain comparisons usable by data sources and partition pruning.
  private[optimizer] def normalizeGroupingExpressions(
      e: Expression,
      grouping: Seq[Expression]): Expression = e match {
    // A grouping key already normalized when the filter was pushed through an Aggregate above on
    // the same key. Any other normalized expression may be computed from a grouping key (when the
    // upper Aggregate groups by an expression of this one's key), so the key inside it still has
    // to be normalized. This also matches array and map keys: `normalize` builds new lambda
    // variables for them, but `semanticEquals` compares canonicalized trees, which renumber them.
    case _: KnownFloatingPointNormalized
        if grouping.exists(g => NormalizeFloatingNumbers.normalize(g).semanticEquals(e)) => e
    case _: EqualTo | _: EqualNullSafe | _: LessThan | _: LessThanOrEqual | _: GreaterThan |
         _: GreaterThanOrEqual | _: In | _: InSet | _: InSubquery | _: IsNull | _: IsNotNull |
         _: IsNaN =>
      e.mapChildren {
        case a: Attribute if a.dataType == FloatType || a.dataType == DoubleType => a
        case c @ Cast(a: Attribute, DoubleType, _, _) if a.dataType == FloatType => c
        case c => normalizeGroupingExpressions(c, grouping)
      }
    case _ if grouping.exists(_.semanticEquals(e)) => NormalizeFloatingNumbers.normalize(e)
    case _ => e.mapChildren(normalizeGroupingExpressions(_, grouping))
  }

  private def pushDownPredicate(
      filter: Filter,
      grandchild: LogicalPlan,
      keepThrowableUp: Boolean)(insertFilter: Expression => LogicalPlan): LogicalPlan = {
    // Only push down the predicates that is deterministic and all the referenced attributes
    // come from grandchild. With `keepThrowableUp`, a throwable predicate is not pushed even when
    // it is written first, as the operator in between can drop rows it would then see.
    // TODO: non-deterministic predicates could be pushed through some operators that do not change
    // the rows.
    val (pushDown, stayUp) = splitPushableConjuncts(filter.condition) { cond =>
      cond.deterministic && !(keepThrowableUp && cond.throwable) &&
        cond.references.subsetOf(grandchild.outputSet)
    }

    if (pushDown.nonEmpty) {
      val newChild = insertFilter(pushDown.reduceLeft(And))
      if (stayUp.nonEmpty) {
        Filter(stayUp.reduceLeft(And), newChild)
      } else {
        newChild
      }
    } else {
      filter
    }
  }

  /**
   * Splits `conds`, the conjuncts of a filter in their written order, into the ones to push below
   * an operator and the ones to keep above it. `canPush` tells whether the operator lets a
   * conjunct through, and `throwable` whether it may throw (e.g. `raise_error`). Every conjunct
   * written before the first one that cannot be pushed is pushed. After it, only the conjuncts
   * that are not throwable are pushed, so a throwable conjunct is not evaluated on rows the
   * conjuncts before it would have filtered out. Moving a non-throwable conjunct below a
   * throwable one is fine, as it can only reduce the rows the throwable one sees. The conjuncts
   * to keep above are returned in the order they were written.
   */
  private def splitPushable[T](conds: Seq[T])(
      canPush: T => Boolean, throwable: T => Boolean): (Seq[T], Seq[T]) = {
    val (leading, rest) = conds.span(canPush)
    // The head of `rest`, if any, is the first conjunct that cannot be pushed.
    val (pushedRest, stayUp) = rest.drop(1).partition(c => canPush(c) && !throwable(c))
    (leading ++ pushedRest, rest.take(1) ++ stayUp)
  }

  /** [[splitPushable]] over the conjuncts of `condition`, checking each for `throwable`. */
  private def splitPushableConjuncts(condition: Expression)(
      canPush: Expression => Boolean): (Seq[Expression], Seq[Expression]) =
    splitPushable(splitConjunctivePredicates(condition))(canPush, _.throwable)

  /**
   * Whether `e` is expensive. Version 0 of the regex pattern cost estimate treats every LIKE and
   * RLIKE as expensive, and with `avoidDoubleFilterEvalForPythonUDF` off a Python UDF is only as
   * expensive as its arguments. Both are checked here rather than in `expensive`, because
   * `hasExpensiveChild` caches the answer of a parent expression.
   */
  private def isExpensive(e: Expression): Boolean = {
    // The stand-in below can only make `e` cheaper, so a cheap `e` needs no rewrite.
    val classified =
      if (!e.expensive || conf.getConf(SQLConf.AVOID_DOUBLE_FILTER_EVAL_FOR_PYTHON_UDF)) {
        e
      } else {
        // The stand-in is not foldable either, so a LIKE/RLIKE pattern from a UDF stays expensive.
        e.transformUp {
          case p: PythonFuncExpression => PrettyPythonUDF(p.name, p.dataType, p.children)
        }
      }
    classified.expensive ||
      (conf.getConf(SQLConf.REGEX_PATTERN_COST_ESTIMATE_VERSION) == 0 &&
        e.exists(_.isInstanceOf[StringRegexExpression]))
  }

  /**
   * Check if we can safely push a filter through a projection, by making sure that predicate
   * subqueries in the condition do not contain the same attributes as the plan they are moved
   * into. This can happen when the plan and predicate subquery have the same source.
   */
  private def canPushThroughCondition(plan: LogicalPlan, condition: Expression): Boolean = {
    val attributes = plan.outputSet
    !condition.exists {
      case s: SubqueryExpression => s.plan.outputSet.intersect(attributes).nonEmpty
      case _ => false
    }
  }
}

/**
 * Pushes down [[Filter]] operators where the `condition` can be
 * evaluated using only the attributes of the left or right side of a join.  Other
 * [[Filter]] conditions are moved into the `condition` of the [[Join]].
 *
 * And also pushes down the join filter, where the `condition` can be evaluated using only the
 * attributes of the left or right side of sub query when applicable.
 *
 * Also pushes the safe predicates through an [[AsOfJoin]]
 *
 * Check https://cwiki.apache.org/confluence/display/Hive/OuterJoinBehavior for more details
 */
object PushPredicateThroughJoin extends Rule[LogicalPlan] with PredicateHelper {
  /**
   * Splits join condition expressions or filter predicates (on a given join's output) into three
   * categories based on the attributes required to evaluate them. Note that we explicitly exclude
   * non-deterministic (i.e., stateful) condition expressions in canEvaluateInLeft or
   * canEvaluateInRight to prevent pushing these predicates on either side of the join, as well as
   * the other conjuncts that may not move (see [[splitMovable]]).
   *
   * @return (canEvaluateInLeft, canEvaluateInRight, haveToEvaluateInBoth)
   */
  private def split(
      condition: Seq[Expression],
      left: LogicalPlan,
      right: LogicalPlan,
      afterBarrier: Boolean = false) = {
    val (pushDownCandidates, stayUp) = splitMovable(condition, Seq(left, right), afterBarrier)
    val (leftEvaluateCondition, rightEvaluateCondition, commonCondition) =
      splitBySide(pushDownCandidates, left, right)

    (leftEvaluateCondition, rightEvaluateCondition, commonCondition ++ stayUp)
  }

  /**
   * Splits conjuncts that may move (see [[splitMovable]]) by the side of the join that can
   * evaluate them, as [[split]] does.
   *
   * @return (canEvaluateInLeft, canEvaluateInRight, haveToEvaluateInBoth)
   */
  private def splitBySide(condition: Seq[Expression], left: LogicalPlan, right: LogicalPlan) = {
    val (leftEvaluateCondition, rest) =
      condition.partition(_.references.subsetOf(left.outputSet))
    val (rightEvaluateCondition, commonCondition) =
        rest.partition(expr => expr.references.subsetOf(right.outputSet))

    (leftEvaluateCondition, rightEvaluateCondition, commonCondition)
  }

  /**
   * [[split]] for an external lookup join. A conjunct over lookup columns alone goes onto the
   * lookup side, so one that a lookup-side stage cannot evaluate, such as one with a Python UDF or
   * a subquery, is neither pushed nor moved into the condition, and it is left out of the result.
   * A conjunct over both sides can only go into the condition, which plans a UDF but not a
   * subquery, so it is left out only when it holds a subquery. A conjunct without references,
   * such as a literal, belongs to neither side. It stays with the common conditions, so that a
   * condition that folds to false keeps its result without a lookup, instead of leaving a join
   * whose stream side is empty. A comparison of a lookup column with a constant moves as for a
   * join; lookup planning still offers it to the connector as a lookup candidate. A conjunct that
   * may not move (see [[splitMovable]]) is left out of the result too. That is decided over all
   * the conjuncts: [[split]] sees only the ones with references, while the one that keeps later
   * conjuncts in place may have none, such as `rand() < 0.5`.
   *
   * @return (canEvaluateInLeft, canEvaluateInRight, haveToEvaluateInBoth)
   */
  private def splitLookupJoin(
      condition: Seq[Expression],
      join: ExternalLookupJoin,
      afterBarrier: Boolean = false) = {
    val (canMove, _) = splitMovable(condition, Seq(join.left, join.right), afterBarrier)
    val movable = canMove.filterNot { cond =>
      cond.references.exists(join.right.outputSet.contains) && (
        if (cond.references.subsetOf(join.right.outputSet)) {
          !ExternalLookupJoinShapes.canEvaluateInLookupStage(cond)
        } else {
          SubqueryExpression.hasSubquery(cond)
        })
    }
    val (withoutReferences, withReferences) = movable.partition(_.references.isEmpty)
    val (left, right, common) = split(withReferences, join.left, join.right)
    (left, right, common ++ withoutReferences)
  }

  /**
   * [[canEvaluateWithinJoin]] for the condition of an inner external lookup join, which also
   * accepts an external UDF: lookup planning evaluates it on the stream side, or in a filter above
   * the join, as it evaluates a Python UDF.
   */
  private def canEvaluateWithinLookupJoin(expr: Expression): Boolean = expr match {
    case udf: ExternalUserDefinedFunction => udf.deterministic
    case _: Unevaluable | _: SubqueryExpression | _: PythonUDF | _: AttributeReference =>
      canEvaluateWithinJoin(expr)
    case e => e.deterministic && e.children.forall(canEvaluateWithinLookupJoin)
  }

  private def canPushThrough(joinType: JoinType): Boolean = joinType match {
    case _: InnerLike | LeftSemi | RightOuter | LeftOuter | LeftSingle |
         LeftAnti | ExistenceJoin(_) => true
    case _ => false
  }

  /**
   * Returns true if `e` is non-deterministic or throwable, so that it keeps the conjuncts written
   * after it that can fail in place (see [[splitMovable]]).
   */
  private def isBarrier(e: Expression): Boolean = !e.deterministic || e.throwable

  /**
   * Returns true if the conditions of a filter over a join of `joinType` with `conditions` are
   * written after a conjunct that keeps the ones that can fail in place (see the `afterBarrier`
   * parameter of [[splitMovable]]). An inner join, including an inner as-of join and an inner
   * external lookup join, evaluates its condition before the filter, so the filter's conditions
   * are written after it, as at the end of its ON clause, and a non-deterministic or throwable
   * conjunct of it keeps the ones that can fail in place. So does such a conjunct of the
   * condition of a left semi or left anti join, which decides which left rows reach the filter.
   * The other joins keep every row of the side that they push the filter's conditions to. The
   * conditions of an as-of join include the ones it evaluates to choose a match (see
   * [[asOfMatchExpressions]]).
   */
  private def isAfterBarrier(joinType: JoinType, conditions: Iterable[Expression]): Boolean =
    (joinType.isInstanceOf[InnerLike] || joinType == LeftSemi || joinType == LeftAnti) &&
      conditions.exists(isBarrier)

  /**
   * The expressions that an as-of join evaluates to choose a match, before its ON condition: the
   * comparison of its MATCH_CONDITION or as-of keys, and the keys that it sorts its inputs by. A
   * nearest join that allows exact matches without a tolerance has its keys only in the latter.
   * The join evaluates its ON condition only on the pairs that pass the comparison.
   */
  private def asOfMatchExpressions(j: AsOfJoin): Seq[Expression] =
    j.asOfCondition +: (j.leftSortExprs ++ j.rightSortExprs)

  def apply(plan: LogicalPlan): LogicalPlan = plan transform applyLocally

  val applyLocally: PartialFunction[LogicalPlan, LogicalPlan] = {
    // push the where condition down into join filter
    case f @ Filter(filterCondition, Join(left, right, joinType, joinCondition, hint))
        if canPushThrough(joinType) =>
      val (movable, stayUp) = splitMovable(splitConjunctivePredicates(filterCondition),
        Seq(left, right), isAfterBarrier(joinType, joinCondition))
      val (leftFilterConditions, rightFilterConditions, commonMovable) =
        splitBySide(movable, left, right)
      val commonFilterCondition = commonMovable ++ stayUp
      joinType match {
        case _: InnerLike =>
          // push down the single side `where` condition into respective sides
          val newLeft = leftFilterConditions.
            reduceLeftOption(And).map(Filter(_, left)).getOrElse(left)
          val newRight = rightFilterConditions.
            reduceLeftOption(And).map(Filter(_, right)).getOrElse(right)
          // don't push throwable expressions into join condition, nor the other conjuncts that
          // may not move. The ones that move may go ahead of the join condition: when it has a
          // non-deterministic or throwable conjunct, only the ones that can not fail move.
          val (newJoinConditions, notInJoin) = commonMovable.partition(canEvaluateWithinJoin)
          val others = notInJoin ++ stayUp
          val newJoinCond = (newJoinConditions ++ joinCondition).reduceLeftOption(And)

          val join = Join(newLeft, newRight, joinType, newJoinCond, hint)
          if (others.nonEmpty) {
            Filter(others.reduceLeft(And), join)
          } else {
            join
          }
        case RightOuter =>
          // push down the right side only `where` condition
          val newLeft = left
          val newRight = rightFilterConditions.
            reduceLeftOption(And).map(Filter(_, right)).getOrElse(right)
          val newJoinCond = joinCondition
          val newJoin = Join(newLeft, newRight, RightOuter, newJoinCond, hint)

          (leftFilterConditions ++ commonFilterCondition).
            reduceLeftOption(And).map(Filter(_, newJoin)).getOrElse(newJoin)
        case LeftOuter | LeftSingle | LeftExistence(_) =>
          // push down the left side only `where` condition
          val newLeft = leftFilterConditions.
            reduceLeftOption(And).map(Filter(_, left)).getOrElse(left)
          val newRight = right
          val newJoinCond = joinCondition
          val newJoin = Join(newLeft, newRight, joinType, newJoinCond, hint)

          (rightFilterConditions ++ commonFilterCondition).
            reduceLeftOption(And).map(Filter(_, newJoin)).getOrElse(newJoin)

        case other =>
          throw SparkException.internalError(s"Unexpected join type: $other")
      }

    // push down the join filter into sub query scanning if applicable
    case j @ Join(left, right, joinType, joinCondition, hint) if canPushThrough(joinType) =>
      val (leftJoinConditions, rightJoinConditions, commonJoinCondition) =
        split(joinCondition.map(splitConjunctivePredicates).getOrElse(Nil), left, right)

      joinType match {
        case _: InnerLike | LeftSemi =>
          // push down the single side only join filter for both sides sub queries
          val newLeft = leftJoinConditions.
            reduceLeftOption(And).map(Filter(_, left)).getOrElse(left)
          val newRight = rightJoinConditions.
            reduceLeftOption(And).map(Filter(_, right)).getOrElse(right)
          val newJoinCond = commonJoinCondition.reduceLeftOption(And)

          Join(newLeft, newRight, joinType, newJoinCond, hint)
        case RightOuter =>
          // push down the left side only join filter for left side sub query
          val newLeft = leftJoinConditions.
            reduceLeftOption(And).map(Filter(_, left)).getOrElse(left)
          val newRight = right
          val newJoinCond = (rightJoinConditions ++ commonJoinCondition).reduceLeftOption(And)

          Join(newLeft, newRight, RightOuter, newJoinCond, hint)
        case LeftOuter | LeftAnti | ExistenceJoin(_) =>
          // push down the right side only join filter for right sub query
          val newLeft = left
          val newRight = rightJoinConditions.
            reduceLeftOption(And).map(Filter(_, right)).getOrElse(right)
          val newJoinCond = (leftJoinConditions ++ commonJoinCondition).reduceLeftOption(And)

          Join(newLeft, newRight, joinType, newJoinCond, hint)
        // Do not move join predicates of a single join.
        case LeftSingle => j

        case other =>
          throw SparkException.internalError(s"Unexpected join type: $other")
      }
    // The same for an external lookup join. The conjuncts keep their written order where they stay.
    case f @ Filter(filterCondition, j: ExternalLookupJoin) =>
      val conjuncts = splitConjunctivePredicates(filterCondition)
      val (leftFilterConditions, rightFilterConditions, commonFilterCondition) =
        splitLookupJoin(conjuncts, j, isAfterBarrier(j.joinType, j.condition))
      val (newJoinConditions, rightFilterConditionsToPush) = j.joinType match {
        case Inner =>
          // don't push throwable expressions into join condition
          (commonFilterCondition.filter(cond =>
            canEvaluateWithinLookupJoin(cond) && !cond.throwable), rightFilterConditions)
        // A filter on lookup columns above a left outer join also removes the null-padded rows of
        // stream rows without a match, so it stays above. EliminateOuterJoin first makes the join
        // inner when the filter rejects nulls. A semi or anti join outputs no lookup column.
        case LeftOuter | LeftSemi | LeftAnti => (Nil, Nil)
        case other =>
          throw SparkException.internalError(s"Unexpected external lookup join type: $other")
      }
      val pushed = leftFilterConditions ++ rightFilterConditionsToPush ++ newJoinConditions
      if (pushed.isEmpty) {
        f
      } else {
        val newJoin = j.copy(
          left = leftFilterConditions.
            reduceLeftOption(And).map(Filter(_, j.left)).getOrElse(j.left),
          right = rightFilterConditionsToPush.
            reduceLeftOption(And).map(Filter(_, j.right)).getOrElse(j.right),
          condition = (j.condition.toSeq ++ newJoinConditions).reduceLeftOption(And))
        conjuncts.filterNot(pushed.contains).
          reduceLeftOption(And).map(Filter(_, newJoin)).getOrElse(newJoin)
      }

    // Push the join filter of an external lookup join into its children.
    case j: ExternalLookupJoin =>
      val conjuncts = j.condition.map(splitConjunctivePredicates).getOrElse(Nil)
      val (leftJoinConditions, rightJoinConditions, _) = splitLookupJoin(conjuncts, j)
      val leftJoinConditionsToPush = j.joinType match {
        case Inner | LeftSemi => leftJoinConditions
        // A stream-side conjunct decides which stream rows find a match, so it stays in the
        // condition. The lookup join checks it on each stream row before the lookup when it cannot
        // fail, as ExprUtils.canEvaluateUnconditionally decides, and otherwise on the joined rows.
        case LeftOuter | LeftAnti => Nil
        case other =>
          throw SparkException.internalError(s"Unexpected external lookup join type: $other")
      }
      if (leftJoinConditionsToPush.isEmpty && rightJoinConditions.isEmpty) {
        j
      } else {
        j.copy(
          left = leftJoinConditionsToPush.
            reduceLeftOption(And).map(Filter(_, j.left)).getOrElse(j.left),
          right = rightJoinConditions.
            reduceLeftOption(And).map(Filter(_, j.right)).getOrElse(j.right),
          condition = conjuncts.filterNot(cond =>
            leftJoinConditionsToPush.contains(cond) || rightJoinConditions.contains(cond)).
            reduceLeftOption(And))
      }

    // Left-side WHERE predicate can run before the ASOF join, but a right-side one cannot
    case f @ Filter(filterCondition, j: AsOfJoin) =>
      val (leftFilterConditions, rightFilterConditions, commonFilterCondition) = split(
        splitConjunctivePredicates(filterCondition), j.left, j.right,
        isAfterBarrier(j.joinType, asOfMatchExpressions(j) ++ j.condition))
      if (leftFilterConditions.isEmpty) {
        f
      } else {
        val newJoin = j.copy(left = Filter(leftFilterConditions.reduceLeft(And), j.left))
        (rightFilterConditions ++ commonFilterCondition).
          reduceLeftOption(And).map(Filter(_, newJoin)).getOrElse(newJoin)
      }

    // Right-side ON predicates can filter the right input first.
    // Left-side ON predicates can filter the left input only for an inner join
    // because a left outer join keeps every left row.
    // The join evaluates its ON condition only on the pairs that pass its match comparison, so a
    // non-deterministic or throwable expression of the match keeps the ON conjuncts that can fail
    // in place, for both join types.
    case j: AsOfJoin =>
      val afterBarrier = asOfMatchExpressions(j).exists(isBarrier)
      val (leftJoinConditions, rightJoinConditions, commonJoinCondition) = split(
        j.condition.map(splitConjunctivePredicates).getOrElse(Nil), j.left, j.right, afterBarrier)
      val (pushedLeftConditions, keptLeftConditions) = j.joinType match {
        case Inner => (leftJoinConditions, Nil)
        case LeftOuter => (Nil, leftJoinConditions)
        case other =>
          throw SparkException.internalError(s"Unexpected as-of join type: $other")
      }
      if (pushedLeftConditions.isEmpty && rightJoinConditions.isEmpty) {
        j
      } else {
        val newLeft = pushedLeftConditions.
          reduceLeftOption(And).map(Filter(_, j.left)).getOrElse(j.left)
        val newRight = rightJoinConditions.
          reduceLeftOption(And).map(Filter(_, j.right)).getOrElse(j.right)
        j.copy(left = newLeft, right = newRight,
          condition = (keptLeftConditions ++ commonJoinCondition).reduceLeftOption(And))
      }
  }
}

/**
 * This rule is applied by both normal and AQE Optimizer, and optimizes Limit operators by:
 * 1. Eliminate [[Limit]]/[[GlobalLimit]] operators if it's child max row <= limit.
 * 2. Replace [[Limit]]/[[LocalLimit]]/[[GlobalLimit]] operators with empty [[LocalRelation]]
 *    if the limit value is zero (0).
 * 3. Combines two adjacent [[Limit]] operators into one, merging the
 *    expressions into one single expression.
 */
object EliminateLimits extends Rule[LogicalPlan] {
  // A limit over a streaming plan is a stateful operator. The plan of a micro-batch can have at
  // most as many rows as the limit, such as the empty relation of a source without data, so
  // removing the limit by it would change the stateful operators between micro-batches.
  private def canEliminate(limitExpr: Expression, child: LogicalPlan): Boolean = {
    limitExpr.foldable && child.maxRows.exists { _ <= limitExpr.eval().asInstanceOf[Int] } &&
      (!child.isStreaming || conf.getConf(SQLConf.CAN_REMOVE_STREAMING_LIMIT))
  }

  def apply(plan: LogicalPlan): LogicalPlan = plan.transformDownWithPruning(
    _.containsPattern(LIMIT), ruleId) {
    case Limit(l, child) if canEliminate(l, child) =>
      child
    case GlobalLimit(l, child) if canEliminate(l, child) =>
      child
    case LocalLimit(l, child) if canEliminate(l, child) =>
      child

    case LocalLimit(IntegerLiteral(0), child) =>
      LocalRelation(child.output, data = Seq.empty, isStreaming = child.isStreaming)
    case GlobalLimit(IntegerLiteral(0), child) =>
      LocalRelation(child.output, data = Seq.empty, isStreaming = child.isStreaming)

    case GlobalLimit(le, GlobalLimit(ne, grandChild)) =>
      GlobalLimit(Literal(Least(Seq(ne, le)).eval().asInstanceOf[Int]), grandChild)
    case LocalLimit(le, LocalLimit(ne, grandChild)) =>
      LocalLimit(Literal(Least(Seq(ne, le)).eval().asInstanceOf[Int]), grandChild)
    case Limit(le, Limit(ne, grandChild)) =>
      Limit(Literal(Least(Seq(ne, le)).eval().asInstanceOf[Int]), grandChild)
  }
}

/**
 * This rule optimizes Offset operators by:
 * 1. Eliminate [[Offset]] operators if offset == 0.
 * 2. Replace [[Offset]] operators to empty [[LocalRelation]]
 *    if [[Offset]]'s child max row <= offset.
 * 3. Combines two adjacent [[Offset]] operators into one, merging the
 *    expressions into one single expression.
 */
object EliminateOffsets extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan transform {
    case Offset(oe, child) if oe.foldable && oe.eval().asInstanceOf[Int] == 0 =>
      child
    case Offset(oe, child)
      if oe.foldable && child.maxRows.exists(_ <= oe.eval().asInstanceOf[Int]) =>
      LocalRelation(child.output, data = Seq.empty, isStreaming = child.isStreaming)
    case Offset(oe1, Offset(oe2, child)) =>
      Offset(Add(oe1, oe2), child)
  }
}

/**
 * Check if there any cartesian products between joins of any type in the optimized plan tree.
 * Throw an error if a cartesian product is found without an explicit cross join specified.
 * This rule is effectively disabled if the CROSS_JOINS_ENABLED flag is true.
 *
 * This rule must be run AFTER the ReorderJoin rule since the join conditions for each join must be
 * collected before checking if it is a cartesian product. If you have
 * SELECT * from R, S where R.r = S.s,
 * the join between R and S is not a cartesian product and therefore should be allowed.
 * The predicate R.r = S.s is not recognized as a join condition until the ReorderJoin rule.
 *
 * This rule must be run AFTER the batch "LocalRelation", since a join with empty relation should
 * not be a cartesian product.
 */
object CheckCartesianProducts extends Rule[LogicalPlan] with PredicateHelper {
  /**
   * Check if a join is a cartesian product. Returns true if
   * there are no join conditions involving references from both left and right.
   */
  def isCartesianProduct(join: Join): Boolean = {
    val conditions = join.condition.map(splitConjunctivePredicates).getOrElse(Nil)

    conditions match {
      case Seq(Literal.FalseLiteral) | Seq(Literal(null, BooleanType)) => false
      case _ => !conditions.map(_.references).exists(refs =>
        refs.exists(join.left.outputSet.contains) && refs.exists(join.right.outputSet.contains))
    }
  }

  def apply(plan: LogicalPlan): LogicalPlan =
    if (conf.crossJoinEnabled) {
      plan
    } else plan.transformWithPruning(_.containsAnyPattern(INNER_LIKE_JOIN, OUTER_JOIN)) {
      case j @ Join(left, right, Inner | LeftOuter | RightOuter | FullOuter, _, _)
          if isCartesianProduct(j) =>
        throw QueryCompilationErrors.joinConditionMissingOrTrivialError(j, left, right)
    }
}

/**
 * Speeds up aggregates on fixed-precision decimals by executing them on unscaled Long values.
 *
 * This uses the same rules for increasing the precision and scale of the output as
 * [[org.apache.spark.sql.catalyst.analysis.DecimalPrecision]].
 */
object DecimalAggregates extends Rule[LogicalPlan] {
  import Decimal.MAX_LONG_DIGITS

  /** Maximum number of decimal digits representable precisely in a Double */
  private val MAX_DOUBLE_DIGITS = 15

  /** Matches a scale-preserving widening decimal Cast.
   *  Refuses CheckOverflow so per-row overflow checks are not hoisted out. */
  private object WidenedDecimalChild {
    def unapply(e: Expression): Option[(Expression, Int, Int, Int)] = e match {
      case Cast(inner @ DecimalExpression(p, s), DecimalType.Fixed(pPrime, sPrime), _, _)
          if s == sPrime && pPrime >= p && !inner.isInstanceOf[CheckOverflow] =>
        Some((inner, p, pPrime, s))
      case _ => None
    }
  }

  def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsAnyPattern(SUM, AVERAGE, MIN, MAX), ruleId) {
    case q: LogicalPlan => q.transformExpressionsDownWithPruning(
      _.containsAnyPattern(SUM, AVERAGE, MIN, MAX), ruleId) {
      case we @ WindowExpression(ae @ AggregateExpression(af, _, _, _, _), _) => af match {
        // Window arm: `ExtractWindowExpressions` hoists composite children
        // (here the widening Cast) into a child Project, so widened-Cast
        // peel is unreachable from this expression-level rule.
        case s @ Sum(e @ DecimalExpression(prec, scale), _) if prec + 10 <= MAX_LONG_DIGITS =>
          MakeDecimal(we.copy(windowFunction =
            ae.copy(aggregateFunction = s.copy(child = UnscaledValue(e)))),
            prec + 10, scale)

        case a @ Average(e @ DecimalExpression(prec, scale), _)
            if prec + 4 <= MAX_DOUBLE_DIGITS =>
          val newAggExpr =
            we.copy(windowFunction = ae.copy(aggregateFunction =
              a.copy(child = UnscaledValue(e))))
          Cast(
            Divide(newAggExpr, Literal.create(math.pow(10.0, scale), DoubleType)),
            DecimalType(prec + 4, scale + 4), Option(conf.sessionLocalTimeZone))

        case _ => we
      }
      case ae @ AggregateExpression(af, _, _, _, _) => af match {
        // Hoist a scale-preserving widening Cast out of Sum so the existing
        // Long fast-path can fire on the inner. The MakeDecimal target type
        // matches `Sum(Cast(x, dec(pPrime, s))).dataType` (see Sum.resultType)
        // so the final-value overflow boundary is the same as the un-rewritten
        // expression.
        case s @ Sum(WidenedDecimalChild(inner, p, pPrime, s_scale), _)
            if p + 10 <= MAX_LONG_DIGITS =>
          val target = DecimalType.bounded(pPrime + 10, s_scale)
          MakeDecimal(
            ae.copy(aggregateFunction = s.copy(child = UnscaledValue(inner))),
            target.precision, target.scale)

        case s @ Sum(e @ DecimalExpression(prec, scale), _) if prec + 10 <= MAX_LONG_DIGITS =>
          MakeDecimal(ae.copy(aggregateFunction = s.copy(child = UnscaledValue(e))),
            prec + 10, scale)

        // Hoist a scale-preserving widening Cast out of Average. Guarded on
        // the OUTER precision `pPrime + 4 <= MAX_DOUBLE_DIGITS` so the
        // rewrite only fires inside the existing Double-regime envelope;
        // for wider outer casts the un-rewritten Decimal-exact path is
        // preserved. Ordered before the un-widened arm so the outer Cast's
        // dataType does not let that arm intercept first (when pPrime <= 11,
        // it would also match -- but on the outer Cast, not the inner).
        case a @ Average(WidenedDecimalChild(inner, p, pPrime, s_scale), _)
            if pPrime + 4 <= MAX_DOUBLE_DIGITS =>
          val newAggExpr = ae.copy(aggregateFunction = a.copy(child = UnscaledValue(inner)))
          Cast(
            Divide(newAggExpr, Literal.create(math.pow(10.0, s_scale), DoubleType)),
            DecimalType(pPrime + 4, s_scale + 4), Option(conf.sessionLocalTimeZone))

        case a @ Average(e @ DecimalExpression(prec, scale), _) if prec + 4 <= MAX_DOUBLE_DIGITS =>
          val newAggExpr = ae.copy(aggregateFunction = a.copy(child = UnscaledValue(e)))
          Cast(
            Divide(newAggExpr, Literal.create(math.pow(10.0, scale), DoubleType)),
            DecimalType(prec + 4, scale + 4), Option(conf.sessionLocalTimeZone))

        // Hoist a scale-preserving widening Cast out of Min so the Min runs on
        // the narrower inner Decimal. Min picks an existing row's value, so a
        // widening Cast (same scale, larger precision) is bit-identical to
        // applying the Cast after the aggregate. The outer Cast preserves the
        // pre-rewrite result dataType (Min.dataType == child.dataType).
        case m @ Min(WidenedDecimalChild(inner, _, pPrime, sPrime)) =>
          Cast(
            ae.copy(aggregateFunction = m.copy(child = inner)),
            DecimalType(pPrime, sPrime), Option(conf.sessionLocalTimeZone))

        // Hoist a scale-preserving widening Cast out of Max (same reasoning
        // as the Min arm above).
        case m @ Max(WidenedDecimalChild(inner, _, pPrime, sPrime)) =>
          Cast(
            ae.copy(aggregateFunction = m.copy(child = inner)),
            DecimalType(pPrime, sPrime), Option(conf.sessionLocalTimeZone))

        case _ => ae
      }
    }
  }
}

/**
 * Converts local operations (i.e. ones that don't require data exchange) on `LocalRelation` to
 * another `LocalRelation`.
 */
object ConvertToLocalRelation extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsPattern(LOCAL_RELATION), ruleId) {
    // An expression that reads a file is evaluated by the tasks, never while planning, as it is
    // for the other evaluators on the driver, see LoadFileContent.readsFile.
    case Project(projectList, LocalRelation(output, data, isStreaming, stream))
        if !projectList.exists(hasUnevaluableExpr) &&
          !projectList.exists(_.containsPattern(LOAD_FILE_CONTENT)) =>
      val freshProjectList = projectList.map(
        _.freshCopyIfContainsStatefulExpression().asInstanceOf[NamedExpression])
      val projection = new InterpretedMutableProjection(freshProjectList, output)
      projection.initialize(0)
      LocalRelation(freshProjectList.map(_.toAttribute), data.map(projection(_).copy()),
        isStreaming, stream)

    // A limit over a streaming relation is a stateful operator, see EliminateLimits.
    case Limit(IntegerLiteral(limit), LocalRelation(output, data, isStreaming, stream))
        if canEvaluateLimit(isStreaming) =>
      LocalRelation(output, data.take(limit), isStreaming, stream)

    case LocalLimit(IntegerLiteral(limit), LocalRelation(output, data, isStreaming, stream))
        if canEvaluateLimit(isStreaming) =>
      LocalRelation(output, data.take(limit), isStreaming, stream)

    case Filter(condition, LocalRelation(output, data, isStreaming, stream))
        if !hasUnevaluableExpr(condition) && !condition.containsPattern(LOAD_FILE_CONTENT) =>
      val freshCondition = condition.freshCopyIfContainsStatefulExpression()
      val predicate = Predicate.create(freshCondition, output)
      predicate.initialize(0)
      LocalRelation(output, data.filter(row => predicate.eval(row)), isStreaming, stream)
  }

  def hasUnevaluableExpr(expr: Expression): Boolean = {
    expr.exists(e => e.isInstanceOf[Unevaluable] && !e.isInstanceOf[AttributeReference])
  }

  private def canEvaluateLimit(isStreaming: Boolean): Boolean =
    !isStreaming || conf.getConf(SQLConf.CAN_REMOVE_STREAMING_LIMIT)
}

/**
 * Replaces logical [[Distinct]] operator with an [[Aggregate]] operator.
 * {{{
 *   SELECT DISTINCT f1, f2 FROM t  ==>  SELECT f1, f2 FROM t GROUP BY f1, f2
 * }}}
 */
object ReplaceDistinctWithAggregate extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsPattern(DISTINCT_LIKE), ruleId) {
    case Distinct(child) => Aggregate(child.output, child.output, child)
  }
}

/**
 * Replaces logical [[Deduplicate]] operator with an [[Aggregate]] operator.
 */
object ReplaceDeduplicateWithAggregate extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan transformUpWithNewOutput {
    case d @ Deduplicate(keys, child, _) if !child.isStreaming =>
      val keyExprIds = keys.map(_.exprId)
      val generatedAliasesMap = new mutable.HashMap[Attribute, Alias]()
      val aggCols = child.output.map { attr =>
        if (keyExprIds.contains(attr.exprId)) {
          attr
        } else {
          // Keep track of the generated aliases to avoid generating multiple aliases
          // for the same attribute (in case the attribute is duplicated)
          generatedAliasesMap.getOrElseUpdate(attr,
            Alias(new First(attr).toAggregateExpression(), attr.name)())
        }
      }
      // SPARK-22951: Physical aggregate operators distinguishes global aggregation and grouping
      // aggregations by checking the number of grouping keys. The key difference here is that a
      // global aggregation always returns at least one row even if there are no input rows. Here
      // we append a literal when the grouping key list is empty so that the result aggregate
      // operator is properly treated as a grouping aggregation.
      val nonemptyKeys = if (keys.isEmpty) Literal(1) :: Nil else keys
      val newAgg = Aggregate(nonemptyKeys, aggCols, child)
      val attrMapping = d.output.zip(newAgg.output)
      newAgg -> attrMapping
  }
}

/**
 * Replaces logical [[Intersect]] operator with a left-semi [[Join]] operator.
 * {{{
 *   SELECT a1, a2 FROM Tab1 INTERSECT SELECT b1, b2 FROM Tab2
 *   ==>  SELECT DISTINCT a1, a2 FROM Tab1 LEFT SEMI JOIN Tab2 ON a1<=>b1 AND a2<=>b2
 * }}}
 *
 * Note:
 * 1. This rule is only applicable to INTERSECT DISTINCT. Do not use it for INTERSECT ALL.
 * 2. This rule has to be done after de-duplicating the attributes; otherwise, the generated
 *    join conditions will be incorrect.
 */
object ReplaceIntersectWithSemiJoin extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsPattern(INTERSECT), ruleId) {
    case Intersect(left, right, false) =>
      assert(left.output.size == right.output.size)
      val joinCond = left.output.zip(right.output).map { case (l, r) => EqualNullSafe(l, r) }
      Distinct(Join(left, right, LeftSemi, joinCond.reduceLeftOption(And), JoinHint.NONE))
  }
}

/**
 * Replaces logical [[Except]] operator with a left-anti [[Join]] operator.
 * {{{
 *   SELECT a1, a2 FROM Tab1 EXCEPT SELECT b1, b2 FROM Tab2
 *   ==>  SELECT DISTINCT a1, a2 FROM Tab1 LEFT ANTI JOIN Tab2 ON a1<=>b1 AND a2<=>b2
 * }}}
 *
 * Note:
 * 1. This rule is only applicable to EXCEPT DISTINCT. Do not use it for EXCEPT ALL.
 * 2. This rule has to be done after de-duplicating the attributes; otherwise, the generated
 *    join conditions will be incorrect.
 */
object ReplaceExceptWithAntiJoin extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsPattern(EXCEPT), ruleId) {
    case Except(left, right, false) =>
      assert(left.output.size == right.output.size)
      val joinCond = left.output.zip(right.output).map { case (l, r) => EqualNullSafe(l, r) }
      Distinct(Join(left, right, LeftAnti, joinCond.reduceLeftOption(And), JoinHint.NONE))
  }
}

/**
 * Replaces logical [[Except]] operator using a combination of Union, Aggregate
 * and Generate operator.
 *
 * Input Query :
 * {{{
 *    SELECT c1 FROM ut1 EXCEPT ALL SELECT c1 FROM ut2
 * }}}
 *
 * Rewritten Query:
 * {{{
 *   SELECT c1
 *   FROM (
 *     SELECT replicate_rows(sum_val, c1)
 *       FROM (
 *         SELECT c1, sum_val
 *           FROM (
 *             SELECT c1, sum(vcol) AS sum_val
 *               FROM (
 *                 SELECT 1L as vcol, c1 FROM ut1
 *                 UNION ALL
 *                 SELECT -1L as vcol, c1 FROM ut2
 *              ) AS union_all
 *            GROUP BY union_all.c1
 *          )
 *        WHERE sum_val > 0
 *       )
 *   )
 * }}}
 */

object RewriteExceptAll extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsPattern(EXCEPT), ruleId) {
    case Except(left, right, true) =>
      assert(left.output.size == right.output.size)

      val newColumnLeft = Alias(Literal(1L), "vcol")()
      val newColumnRight = Alias(Literal(-1L), "vcol")()
      val modifiedLeftPlan = Project(Seq(newColumnLeft) ++ left.output, left)
      val modifiedRightPlan = Project(Seq(newColumnRight) ++ right.output, right)
      val unionPlan = Union(modifiedLeftPlan, modifiedRightPlan)
      val aggSumCol =
        Alias(Sum(unionPlan.output.head.toAttribute).toAggregateExpression(), "sum")()
      val aggOutputColumns = left.output ++ Seq(aggSumCol)
      val aggregatePlan = Aggregate(left.output, aggOutputColumns, unionPlan)
      val filteredAggPlan = Filter(GreaterThan(aggSumCol.toAttribute, Literal(0L)), aggregatePlan)
      val genRowPlan = Generate(
        ReplicateRows(Seq(aggSumCol.toAttribute) ++ left.output),
        unrequiredChildIndex = Nil,
        outer = false,
        qualifier = None,
        left.output,
        filteredAggPlan
      )
      Project(left.output, genRowPlan)
  }
}

/**
 * Replaces logical [[Intersect]] operator using a combination of Union, Aggregate
 * and Generate operator.
 *
 * Input Query :
 * {{{
 *    SELECT c1 FROM ut1 INTERSECT ALL SELECT c1 FROM ut2
 * }}}
 *
 * Rewritten Query:
 * {{{
 *   SELECT c1
 *   FROM (
 *        SELECT replicate_row(min_count, c1)
 *        FROM (
 *             SELECT c1, If (vcol1_cnt > vcol2_cnt, vcol2_cnt, vcol1_cnt) AS min_count
 *             FROM (
 *                  SELECT   c1, count(vcol1) as vcol1_cnt, count(vcol2) as vcol2_cnt
 *                  FROM (
 *                       SELECT true as vcol1, null as , c1 FROM ut1
 *                       UNION ALL
 *                       SELECT null as vcol1, true as vcol2, c1 FROM ut2
 *                       ) AS union_all
 *                  GROUP BY c1
 *                  HAVING vcol1_cnt >= 1 AND vcol2_cnt >= 1
 *                  )
 *             )
 *         )
 * }}}
 */
object RewriteIntersectAll extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsPattern(INTERSECT), ruleId) {
    case Intersect(left, right, true) =>
      assert(left.output.size == right.output.size)

      val trueVcol1 = Alias(Literal(true), "vcol1")()
      val nullVcol1 = Alias(Literal(null, BooleanType), "vcol1")()

      val trueVcol2 = Alias(Literal(true), "vcol2")()
      val nullVcol2 = Alias(Literal(null, BooleanType), "vcol2")()

      // Add a projection on the top of left and right plans to project out
      // the additional virtual columns.
      val leftPlanWithAddedVirtualCols = Project(Seq(trueVcol1, nullVcol2) ++ left.output, left)
      val rightPlanWithAddedVirtualCols = Project(Seq(nullVcol1, trueVcol2) ++ right.output, right)

      val unionPlan = Union(leftPlanWithAddedVirtualCols, rightPlanWithAddedVirtualCols)

      // Expressions to compute count and minimum of both the counts.
      val vCol1AggrExpr =
        Alias(Count(unionPlan.output(0)).toAggregateExpression(), "vcol1_count")()
      val vCol2AggrExpr =
        Alias(Count(unionPlan.output(1)).toAggregateExpression(), "vcol2_count")()
      val ifExpression = Alias(If(
        GreaterThan(vCol1AggrExpr.toAttribute, vCol2AggrExpr.toAttribute),
        vCol2AggrExpr.toAttribute,
        vCol1AggrExpr.toAttribute
      ), "min_count")()

      val aggregatePlan = Aggregate(left.output,
        Seq(vCol1AggrExpr, vCol2AggrExpr) ++ left.output, unionPlan)
      val filterPlan = Filter(And(GreaterThanOrEqual(vCol1AggrExpr.toAttribute, Literal(1L)),
        GreaterThanOrEqual(vCol2AggrExpr.toAttribute, Literal(1L))), aggregatePlan)
      val projectMinPlan = Project(left.output ++ Seq(ifExpression), filterPlan)

      // Apply the replicator to replicate rows based on min_count
      val genRowPlan = Generate(
        ReplicateRows(Seq(ifExpression.toAttribute) ++ left.output),
        unrequiredChildIndex = Nil,
        outer = false,
        qualifier = None,
        left.output,
        projectMinPlan
      )
      Project(left.output, genRowPlan)
  }
}

/**
 * Removes literals from group expressions in [[Aggregate]], as they have no effect to the result
 * but only makes the grouping key bigger.
 */
object RemoveLiteralFromGroupExpressions extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsPattern(AGGREGATE), ruleId) {
    case a @ Aggregate(grouping, _, _, _) if grouping.nonEmpty =>
      val newGrouping = grouping.filter(!_.foldable)
      if (newGrouping.nonEmpty) {
        a.copy(groupingExpressions = newGrouping)
      } else {
        // All grouping expressions are literals. We should not drop them all, because this can
        // change the return semantics when the input of the Aggregate is empty (SPARK-17114). We
        // instead replace this by single, easy to hash/sort, literal expression.
        a.copy(groupingExpressions = Seq(Literal(0, IntegerType)))
      }
  }
}

/**
 * Prunes unnecessary fields from a [[Generate]] if it is under a project which does not refer
 * any generated attributes, .e.g., count-like aggregation on an exploded array.
 */
object GenerateOptimization extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan.transformDownWithPruning(
      _.containsAllPatterns(PROJECT, GENERATE), ruleId) {
      case p @ Project(_, g: Generate) if p.references.isEmpty
          && g.generator.isInstanceOf[ExplodeBase] =>
        g.generator.children.head.dataType match {
          case ArrayType(StructType(fields), containsNull) if fields.length > 1 =>
            // Try to pick up smallest field
            val sortedFields = fields.zipWithIndex.sortBy(f => f._1.dataType.defaultSize)
            val extractor = GetArrayStructFields(g.generator.children.head, sortedFields(0)._1,
              sortedFields(0)._2, fields.length, containsNull || sortedFields(0)._1.nullable)

            val rewrittenG = g.transformExpressions {
              case e: ExplodeBase =>
                e.withNewChildren(Seq(extractor))
            }
            // As we change the child of the generator, its output data type must be updated.
            val updatedGeneratorOutput = rewrittenG.generatorOutput
              .zip(toAttributes(rewrittenG.generator.elementSchema))
              .map { case (oldAttr, newAttr) =>
                newAttr.withExprId(oldAttr.exprId).withName(oldAttr.name)
              }
            assert(updatedGeneratorOutput.length == rewrittenG.generatorOutput.length,
              "Updated generator output must have the same length " +
                "with original generator output.")
            val updatedGenerate = rewrittenG.copy(generatorOutput = updatedGeneratorOutput)
            p.withNewChildren(Seq(updatedGenerate))
          case _ => p
        }

      case p @ Project(_, g: Generate) if g.generator.isInstanceOf[JsonTuple] =>
        val generatorOutput = g.generatorOutput
        val usedOutputs =
          AttributeSet(generatorOutput).intersect(AttributeSet(p.projectList.flatMap(_.references)))

        usedOutputs.size match {
          case 0 =>
            p.withNewChildren(g.children)
          case n if n < generatorOutput.size =>
            val originJsonTuple = g.generator.asInstanceOf[JsonTuple]
            val (newJsonExpressions, newGeneratorOutput) =
              generatorOutput.zipWithIndex.collect {
                case (attr, i) if usedOutputs.contains(attr) =>
                  (originJsonTuple.children(i + 1), attr)
              }.unzip
            p.withNewChildren(Seq(g.copy(
              generator = JsonTuple(originJsonTuple.children.head +: newJsonExpressions),
              generatorOutput = newGeneratorOutput)))
          case _ =>
            p
        }
    }
}

/**
 * Removes repetition from group expressions in [[Aggregate]], as they have no effect to the result
 * but only makes the grouping key bigger.
 */
object RemoveRepetitionFromGroupExpressions extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan.transformWithPruning(
    _.containsPattern(AGGREGATE), ruleId) {
    case a @ Aggregate(grouping, _, _, _) if grouping.size > 1 =>
      val newGrouping = ExpressionSet(grouping).toSeq
      if (newGrouping.size == grouping.size) {
        a
      } else {
        a.copy(groupingExpressions = newGrouping)
      }
  }
}
