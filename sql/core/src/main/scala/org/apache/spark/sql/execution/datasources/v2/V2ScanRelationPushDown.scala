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

package org.apache.spark.sql.execution.datasources.v2

import java.util.{Locale, OptionalLong}

import scala.collection.mutable

import org.apache.spark.{SparkException, SparkIllegalArgumentException}
import org.apache.spark.internal.LogKeys.{AGGREGATE_FUNCTIONS, COLUMN_NAME, COLUMN_NAMES, EXPR, EXPR_TERMS, GROUP_BY_EXPRS, JOIN_CONDITION, JOIN_TYPE, POST_SCAN_FILTERS, PUSHED_FILTERS, RELATION_NAME, RELATION_OUTPUT}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.expressions.{aggregate, Alias, And, Attribute, AttributeMap, AttributeReference, AttributeSet, BoundReference, Cast, Expression, ExpressionSet, ExprId, ExprUtils, GetArrayStructFields, GetStructField, IntegerLiteral, IsNotNull, IsNull, LateralColumnAliasReference, Literal, NamedExpression, OuterReference, OuterScopeReference, PredicateHelper, ProjectionOverSchema, RuntimeReplaceable, SortOrder, SubqueryExpression, Unevaluable, UserDefinedExpression}
import org.apache.spark.sql.catalyst.expressions.SchemaPruning.RootField
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.optimizer.{CollapseGroupedSumOfCount, CollapseProject}
import org.apache.spark.sql.catalyst.planning.{PhysicalOperation, ScanOperation}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, LeafNode, Limit, LimitAndOffset, LocalLimit, LocalRelation, LogicalPlan, Offset, OffsetAndLimit, Project, Sample, SampleMethod, Sort, Subquery}
import org.apache.spark.sql.catalyst.plans.logical.PlanHelper
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.types.DataTypeUtils.toAttributes
import org.apache.spark.sql.catalyst.util.CharVarcharReadMode
import org.apache.spark.sql.catalyst.util.CharVarcharUtils.{ReadSidePadding, ReadSidePaddingOrCheck}
import org.apache.spark.sql.connector.expressions.{SortOrder => V2SortOrder}
import org.apache.spark.sql.connector.expressions.aggregate.{Aggregation, Avg, Count, CountStar, Max, Min, Sum}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.connector.read.{LocalScan, Scan, ScanBuilder, ScanContext, Statistics => V2Statistics, SupportsPushDownAggregates, SupportsPushDownFilters, SupportsPushDownJoin, SupportsPushDownRequiredColumns, SupportsPushDownV2Filters, SupportsPushDownVariantExtractions, SupportsReportStatistics, V1Scan, VariantExtraction}
import org.apache.spark.sql.execution.datasources.{DataSourceStrategy, SchemaPruning, VariantInRelation, VariantMetadata}
import org.apache.spark.sql.execution.datasources.v2.parquet.ParquetTable
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.{InferredFilter, SupportsPushDownCatalystFilters, VariantExtractionImpl}
import org.apache.spark.sql.sources
import org.apache.spark.sql.types.{BooleanType, DataType, DecimalType, IntegerType, StringType, StructField, StructType, VariantType}
import org.apache.spark.sql.util.SchemaUtils._
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.Utils

object V2ScanRelationPushDown extends Rule[LogicalPlan] with PredicateHelper {
  import DataSourceV2Implicits._

  def apply(plan: LogicalPlan): LogicalPlan =
    applyWithContext(plan, isSubquery = plan.isInstanceOf[Subquery])

  private def applyWithContext(plan: LogicalPlan, isSubquery: Boolean): LogicalPlan = {
    val pushdownRules = Seq[LogicalPlan => LogicalPlan] (
      createScanBuilder(_, isSubquery),
      pushDownSample,
      pushDownFilters,
      pushDownJoin,
      pushDownAggregates,
      // Apply the fallback after the source has tried the lower aggregation, but before its
      // required columns are finalized by pruneColumns.
      collapseGroupedSumOfCount,
      pushDownVariants,
      pushDownLimitAndOffset,
      buildScanWithPushedAggregate,
      buildScanWithPushedJoin,
      buildScanWithPushedVariants,
      pruneColumns(_, isSubquery))

    pushdownRules.foldLeft(plan) { (newPlan, pushDownRule) =>
      pushDownRule(newPlan)
    }
  }

  /**
   * Rebuilds a single scan for a Spark-side scan merge (see
   * `TableCapability.SCAN_MERGING`): runs this rule on a synthetic
   * `Project(projectList, Filter(conditions, relation))` and returns the resulting
   * [[DataSourceV2ScanRelation]]. This lets `PlanMerger` fuse two scans of the same table by
   * expressing what the merged scan should project and filter, while the pushdown lifecycle (filter
   * translation, column pruning, the iterative PartitionPredicate second pass) stays owned here.
   * `conditions` are pushed as a single `Filter` directly above the relation; the caller decides
   * which of them must come back fully enforced.
   * `isSubquery` describes the destination plan's scope, absent from this synthetic input.
   */
  def rebuildScan(
      relation: DataSourceV2Relation,
      projectList: Seq[NamedExpression],
      conditions: Seq[Expression],
      isSubquery: Boolean): Option[DataSourceV2ScanRelation] = {
    // A rebuild returns only the scan, not its surrounding projection. It must not turn a
    // partial or filtered read into a whole-row normalization that PrepareV2ScanRead ruled out.
    if (relation.charVarcharReadMode.isDefined &&
        (conditions.nonEmpty || projectList != relation.output ||
          !PrepareV2ScanRead.supportsSchema(relation.schema))) {
      return None
    }
    val child = conditions.reduceOption(And).map(Filter(_, relation)).getOrElse(relation)
    applyWithContext(Project(projectList, child), isSubquery).collectFirst {
      case scan: DataSourceV2ScanRelation
          if scan.relation.charVarcharReadMode == relation.charVarcharReadMode => scan
    }
  }

  private def collapseGroupedSumOfCount(plan: LogicalPlan): LogicalPlan = {
    val excludedRules = SQLConf.get.optimizerExcludedRules.toSeq.flatMap(Utils.stringToSeq)
    if (excludedRules.contains(CollapseGroupedSumOfCount.ruleName)) {
      plan
    } else {
      CollapseGroupedSumOfCount(plan)
    }
  }

  private def createScanBuilder(
      plan: LogicalPlan,
      isSubquery: Boolean): LogicalPlan = plan.transform {
    case r: DataSourceV2Relation =>
      val context = new ScanContext(isSubquery)
      ScanBuilderHolder(r.output, r, r.table.asReadable.newScanBuilder(context, r.options))
  }

  // Filtered reads have the ordinary projection, so predicates that Catalyst moved below it
  // already contain the padding. Screen both the V2 translation and the iterative partition
  // pass: the latter can evaluate Catalyst expressions that have no V2 translation.
  private def splitV2ReadFilters(
      holder: ScanBuilderHolder,
      condition: Expression,
      filters: Seq[Expression]): (Seq[Expression], Seq[Expression]) = {
    if (!holder.builder.isInstanceOf[SupportsPushDownV2Filters] ||
        holder.builder.isInstanceOf[SupportsPushDownFilters] ||
        !condition.exists(e => ReadSidePaddingOrCheck.unapply(e).isDefined)) {
      return (filters, Nil)
    }

    // A V1 fallback may trim first-class CHAR when encoding its external Rows. Non-pruning
    // readers use the table input (which may be cached); pruning readers use the reported
    // schema in the representation in force at pruning.
    val mayEncodeChar = if (holder.builder.isInstanceOf[SupportsPushDownRequiredColumns]) {
      conf.charVarcharFirstClassTypes
    } else {
      holder.relation.readPolicy.firstClassTypes
    }
    def requiresSpark(e: Expression): Boolean = e match {
      // Neither padding nor the Row encoder changes whether the column is null.
      case IsNull(ReadSidePadding(_: AttributeReference, _)) |
          IsNotNull(ReadSidePadding(_: AttributeReference, _)) => false
      case ReadSidePadding(_: AttributeReference, _) => mayEncodeChar
      case ReadSidePaddingOrCheck(_, _, _) => true
      case _ => e.children.exists(requiresSpark)
    }
    // A connector can accept any subset. Plain padding is total, unlike length checks and
    // rebuilding a map. A guard may prune ahead of other total conjuncts, but never across
    // a possible error. Before an error it must also be two-valued: only FALSE stops AND.
    def isTotal(e: Expression): Boolean = ExprUtils.canEvaluateUnconditionally(
      e.transformUp { case ReadSidePadding(child, _) => child })
    val (prefix, suffix) = filters.span(isTotal)
    val (eligible, kept) = prefix.partition { f =>
      (suffix.isEmpty || !f.nullable) && !requiresSpark(f)
    }
    (eligible, kept ++ suffix)
  }

  private def pushDownFilters(plan: LogicalPlan) = plan.transform {
    // update the scan builder with filter push down and return a new plan with filter pushed
    case Filter(condition, sHolder: ScanBuilderHolder) =>
      val normalizedFilters = if (conf.getConf(SQLConf.PRESERVE_QUERY_FILTER_ORDER)) {
        // Normalize before splitting to retain grouping and nondeterministic occurrence identity.
        val normalizedCondition =
          DataSourceStrategy.normalizeExprs(Seq(condition), sHolder.relation.output).head
        sHolder.originalFilterCondition = Some(normalizedCondition)
        splitConjunctivePredicates(normalizedCondition)
      } else {
        DataSourceStrategy.normalizeExprs(
          splitConjunctivePredicates(condition), sHolder.relation.output)
      }
      val (eligible, kept) = splitV2ReadFilters(sHolder, condition, normalizedFilters)
      val (filtersWithSubquery, offers) = eligible.partition(SubqueryExpression.hasSubquery)

      // `pushedFilters` will be pushed down and evaluated in the underlying data sources.
      // `postScanFilters` need to be evaluated after the scan.
      // `postScanFilters` and `pushedFilters` can overlap, e.g. the parquet row group filter.
      val partitionPredicateFields = PushDownUtils.getPartitionPredicateSchema(sHolder.relation)
      val (pushedFilters, residuals) = PushDownUtils.pushFilters(
        sHolder.builder, offers, partitionPredicateFields)
      val pushedFiltersStr = if (pushedFilters.isLeft) {
        pushedFilters.swap
          .getOrElse(throw new NoSuchElementException("The left node doesn't have pushedFilters"))
          .mkString(", ")
      } else {
        sHolder.pushedPredicates = pushedFilters
          .getOrElse(throw new NoSuchElementException("The right node doesn't have pushedFilters"))
        sHolder.pushedPredicates.mkString(", ")
      }

      // Compute the pushed filter expressions: the normalized filters that were fully pushed
      // down (i.e., neither a post-scan filter nor a conjunct of one). These are stored on the
      // scan relation for potential future use in constraint propagation, and are read by a
      // Spark-side scan merge (see TableCapability.SCAN_MERGING) to compare and re-enforce a
      // scan's filters. A source can return several filters as one conjunction, and none of
      // them is fully pushed: DataSourceV2Strategy does not evaluate a fully pushed filter
      // after the scan, and would otherwise leave out the conjuncts of the returned conjunction.
      val residualConjuncts = residuals.flatMap(splitConjunctivePredicates)
      val postScanFilterSet = ExpressionSet(residualConjuncts)
      // A source can also return a filter that is neither an offer nor a conjunction of offers, for
      // example NOT (a > 1 OR b < 2) for the offers a <= 1 and b >= 2. Such a filter may stand
      // for several offers, so Spark cannot tell which offers the scan enforces. None of them is
      // then fully pushed, and the scan is not merged, see hasBlockingPushdown. An ExpressionSet
      // matches no non-deterministic filter, so those are not compared.
      val offerSet = ExpressionSet(offers)
      sHolder.hasRewrittenResidual =
        !residualConjuncts.filter(_.deterministic).forall(offerSet.contains)
      sHolder.pushedFilterExpressions = if (sHolder.hasRewrittenResidual) {
        Nil
      } else {
        offers.filterNot(postScanFilterSet.contains).filter(_.deterministic)
      }

      // Keep inferred filters off the plan until the other source pushdowns have run. Their
      // interactions with Spark-side filters vary, but they must not block an otherwise
      // independent pushdown.
      val postScanFilters = if (kept.nonEmpty) {
        // Only the V2 predicate path withholds filters. Its residuals are whole original
        // conjuncts, so put them back alongside the withheld ones in query order.
        val remaining = ExpressionSet(residuals ++ kept ++ filtersWithSubquery)
        normalizedFilters.filter(f => !f.deterministic || remaining.contains(f))
      } else {
        residuals ++ filtersWithSubquery
      }
      val fullyPushedFilterSet = ExpressionSet(sHolder.pushedFilterExpressions)
      // Collect inferred filters only after an eligible Catalyst callback; V1/V2 interfaces take
      // precedence when a builder implements multiple filter APIs.
      val catalystFiltersPushed = offers.exists(_.deterministic) &&
        pushedFilters.isRight &&
        sHolder.builder.isInstanceOf[SupportsPushDownCatalystFilters] &&
        !sHolder.builder.isInstanceOf[SupportsPushDownV2Filters]
      sHolder.inferredFilterExpressions = if (catalystFiltersPushed) {
        getInferredFilters(sHolder, offers)
          .filterNot(filter => fullyPushedFilterSet.contains(filter.child))
      } else {
        Nil
      }

      logInfo(
        log"""
            |Pushing operators to ${MDC(RELATION_NAME, sHolder.relation.name)}
            |Pushed Filters: ${MDC(PUSHED_FILTERS, pushedFiltersStr)}
            |Post-Scan Filters: ${MDC(POST_SCAN_FILTERS, postScanFilters.mkString(","))}
           """.stripMargin)

      val filterCondition = postScanFilters.reduceLeftOption(And)
      filterCondition.map(Filter(_, sHolder)).getOrElse(sHolder)
  }

  def pushDownJoin(plan: LogicalPlan): LogicalPlan = plan.transformUp {
    // Join can be attempted to be pushed down only if left and right side of join are
    // compatible (same data source, for example). Also, another requirement is that if
    // there are projections between Join and ScanBuilderHolder, these projections need to be
    // AttributeReferences. We could probably support Alias as well, but this should be on
    // TODO list.
    // Alias can exist between Join and sHolder node because the query below is not valid:
    // SELECT * FROM
    // (SELECT * FROM tbl t1 JOIN tbl2 t2) p
    // JOIN
    // (SELECT * FROM tbl t3 JOIN tbl3 t4) q
    // ON p.t1.col = q.t3.col (this is not possible)
    // It's because there are duplicated columns in both sides of top level join and it's not
    // possible to fully qualified the column names in condition. Therefore, query should be
    // rewritten so that each of the outputs of child joins are aliased, so there would be a
    // projection with aliases between top level join and scanBuilderHolder (that has pushed
    // child joins).
    case node @ Join(
      PhysicalOperation(
        leftProjections,
        Nil,
        leftHolder @ ScanBuilderHolder(_, _, lBuilder: SupportsPushDownJoin)
      ),
      PhysicalOperation(
        rightProjections,
        Nil,
        rightHolder @ ScanBuilderHolder(_, _, rBuilder: SupportsPushDownJoin)
      ),
      joinType,
      condition,
    _) if conf.dataSourceV2JoinPushdown &&
        // We do not support pushing down anything besides AttributeReference.
        leftProjections.forall(_.isInstanceOf[AttributeReference]) &&
        rightProjections.forall(_.isInstanceOf[AttributeReference]) &&
        // Cross joins are not supported because they increase the amount of data.
        condition.isDefined &&
        lBuilder.isOtherSideCompatibleForJoin(rBuilder) =>
      // Process left and right columns in original order
      val (leftSideRequiredColumnsWithAliases, rightSideRequiredColumnsWithAliases) =
        generateColumnAliasesForDuplicatedName(
          getRequiredColumnNames(leftProjections, leftHolder),
          getRequiredColumnNames(rightProjections, rightHolder))

      // Create the AttributeMap that holds (Attribute -> Attribute with up to date name) mapping.
      val pushedJoinOutputMap = AttributeMap[Expression](
        node.output
          .zip(leftSideRequiredColumnsWithAliases ++ rightSideRequiredColumnsWithAliases)
          .collect {
            case (attr, columnWithAlias) =>
              if (columnWithAlias.alias() != null) {
                (attr, attr.withName(columnWithAlias.alias()))
              } else {
                (attr, attr.withName(columnWithAlias.colName()))
              }
          }
          .toMap
      )

      // Reuse the previously calculated map to update the condition with attributes
      // with up-to-date names
      val normalizedCondition = condition.map { e =>
        DataSourceStrategy.normalizeExprs(
          Seq(e),
          (leftHolder.output ++ rightHolder.output).map { a =>
            pushedJoinOutputMap.getOrElse(a, a).asInstanceOf[AttributeReference]
          }
        ).head
      }

      val translatedCondition =
        normalizedCondition.flatMap(DataSourceV2Strategy.translateFilterV2(_))
      val translatedJoinType = DataSourceStrategy.translateJoinType(joinType)

      logInfo(log"DSv2 Join pushdown - translated join condition " +
        log"${MDC(JOIN_CONDITION, translatedCondition)}")
      logInfo(log"DSv2 Join pushdown - translated join type " +
        log"${MDC(JOIN_TYPE, translatedJoinType)}")

      logInfo(log"DSv2 Join pushdown - left side required columns with aliases: " +
        log"${MDC(
          COLUMN_NAMES,
          leftSideRequiredColumnsWithAliases.map(_.prettyString()).mkString(", ")
        )}")
      logInfo(log"DSv2 Join pushdown - right side required columns with aliases: " +
        log"${MDC(
          COLUMN_NAMES,
          rightSideRequiredColumnsWithAliases.map(_.prettyString()).mkString(", ")
        )}")

      if (translatedJoinType.isDefined &&
        translatedCondition.isDefined &&
        lBuilder.pushDownJoin(
          rBuilder,
          translatedJoinType.get,
          leftSideRequiredColumnsWithAliases,
          rightSideRequiredColumnsWithAliases,
          translatedCondition.get)
      ) {
        val leftSidePushedDownOperators = getPushedDownOperators(leftHolder)
        val rightSidePushedDownOperators = getPushedDownOperators(rightHolder)

        leftHolder.joinedRelations = leftHolder.joinedRelations ++ rightHolder.joinedRelations
        leftHolder.joinedRelationsPushedDownOperators =
          Seq(leftSidePushedDownOperators, rightSidePushedDownOperators)

        leftHolder.pushedPredicates = Seq(translatedCondition.get)
        leftHolder.pushedSample = None

        leftHolder.output = node.output.asInstanceOf[Seq[AttributeReference]]
        leftHolder.pushedJoinOutputMap = pushedJoinOutputMap

        // TODO: for cascade joins, already joined relations will still have the name of the
        // original(leaf) relation. It should be thought of if we want to change the name of the
        // relation when join is pushed down.
        logInfo(log"DSv2 Join pushdown - successfully pushed down join between relations " +
          log"${MDC(RELATION_NAME, leftHolder.relation.name)} and " +
          log"${MDC(RELATION_NAME, rightHolder.relation.name)}.")

        leftHolder
      } else {
        logInfo(log"DSv2 Join pushdown - failed to push down join.")
        node
      }
  }
  /**
   * Generates unique column aliases for join operations to avoid naming conflicts.
   * Handles case sensitivity issues across different databases (SQL Server, MySQL, etc.).
   *
   * @param leftSideRequiredColumnNames  Columns from the left side of the join
   * @param rightSideRequiredColumnNames Columns from the right side of the join
   * @return Tuple of (leftColumnsWithAliases, rightColumnsWithAliases)
   */
  private[v2] def generateColumnAliasesForDuplicatedName(
    leftSideRequiredColumnNames: Array[String],
    rightSideRequiredColumnNames: Array[String]
  ): (Array[SupportsPushDownJoin.ColumnWithAlias],
    Array[SupportsPushDownJoin.ColumnWithAlias]) = {
    // Normalize all column names to lowercase for case-insensitive comparison
    val normalizeCase: String => String = _.toLowerCase(Locale.ROOT)

    // Count occurrences of each column name (case-insensitive)
    val allRequiredColumnNames = leftSideRequiredColumnNames ++ rightSideRequiredColumnNames
    val allNameCounts: Map[String, Int] =
      allRequiredColumnNames.map(normalizeCase)
        .groupBy(identity)
        .view
        .mapValues(_.length)
        .toMap

    // Track claimed aliases using normalized names.
    // Use Set for O(1) lookups when checking existing column names, claim all names
    // that appears only once to ensure they have highest priority.
    val allClaimedAliases = mutable.Set.from(
      allNameCounts.filter(_._2 == 1).keys
    )

    // Track suffix index for each base column name (starts at 0) to avoid extreme worst
    // case of O(n^2) alias generation.
    val aliasSuffixIndex = mutable.HashMap[String, Int]().withDefaultValue(0)

    def processColumn(originalName: String): SupportsPushDownJoin.ColumnWithAlias = {
      val normalizedName = normalizeCase(originalName)

      // No alias needed for unique column names
      if (allNameCounts(normalizedName) == 1) {
        new SupportsPushDownJoin.ColumnWithAlias(originalName, null)
      } else {
        var attempt = aliasSuffixIndex(normalizedName)
        var candidate = if (attempt == 0) originalName else s"${originalName}_$attempt"
        var normalizedCandidate = normalizeCase(candidate)

        // Find first available unique alias, use original name for the first attempt, then append
        // suffix for more attempts.
        while (allClaimedAliases.contains(normalizedCandidate)) {
          attempt += 1
          candidate = s"${originalName}_$attempt"
          normalizedCandidate = normalizeCase(candidate)
        }

        // Update tracking state
        aliasSuffixIndex(normalizedName) = attempt + 1
        allClaimedAliases.add(normalizedCandidate)

        if (originalName == candidate) {
          new SupportsPushDownJoin.ColumnWithAlias(originalName, null)
        } else {
          new SupportsPushDownJoin.ColumnWithAlias(originalName, candidate)
        }
      }
    }

    (
      leftSideRequiredColumnNames.map(processColumn),
      rightSideRequiredColumnNames.map(processColumn)
    )
  }

  // Projections' names are maybe not up to date if the joins have been previously pushed down.
  // For this reason, we need to use pushedJoinOutputMap to get up to date names.
  def getRequiredColumnNames(
      projections: Seq[NamedExpression],
      sHolder: ScanBuilderHolder): Array[String] = {
    val normalizedProjections = DataSourceStrategy.normalizeExprs(
      projections,
      sHolder.output.map { a =>
        sHolder.pushedJoinOutputMap.getOrElse(a, a).asInstanceOf[AttributeReference]
      }
    ).asInstanceOf[Seq[AttributeReference]]

    normalizedProjections.map(_.name).toArray
  }

  def pushDownAggregates(plan: LogicalPlan): LogicalPlan = plan.transform {
    // update the scan builder with agg pushdown and return a new plan with agg pushed
    case agg: Aggregate => rewriteAggregate(agg)
  }

  // Two-visit protocol explanation:
  // `transformDown` is pre-order and always recurses into children, because
  // `pushVariantExtractions` returns `originalPlan` unchanged (same object reference).
  // This means a tree like Project(pl, ScanBuilderHolder) gets visited twice:
  //   (1) Outer visit: PhysicalOperation collapses Project->ScanBuilderHolder and
  //       yields the real (projectList, filters, sHolder). This is the authoritative
  //       visit where column pruning decisions are made.
  //   (2) Inner leaf visit: PhysicalOperation on a bare ScanBuilderHolder LeafNode
  //       yields (sHolder.output, Nil, sHolder) -- projectList = full schema output.
  //       Without a guard, this would add fullVariant for *every* variant column.
  //
  // The `pushedVariants.isEmpty` guard prevents the inner visit from re-running once
  // the outer visit has completed (successfully or not). An empty-mapping sentinel
  // `Some(new VariantInRelation())` is written by the outer visit when there is
  // nothing to push; `buildScanWithPushedVariants` requires `mapping.nonEmpty` to
  // fire, so the sentinel correctly bypasses it while still suppressing the inner visit.
  def pushDownVariants(plan: LogicalPlan): LogicalPlan = {
    plan.transformDown {
      case p@PhysicalOperation(projectList, filters, sHolder @ ScanBuilderHolder(_, _,
          builder: SupportsPushDownVariantExtractions))
          if conf.getConf(org.apache.spark.sql.internal.SQLConf.PUSH_VARIANT_INTO_SCAN) &&
             sHolder.pushedVariants.isEmpty =>
        pushVariantExtractions(p, projectList, filters, sHolder, builder)
    }
  }

  /**
   * Converts an ordinal path to a field name path.
   *
   * @param structType The top-level struct type
   * @param ordinals The ordinal path (e.g., [1, 1] for nested.field)
   * @return The field name path (e.g., ["nested", "field"])
   */
  private def getColumnName(structType: StructType, ordinals: Seq[Int]): Seq[String] = {
    ordinals match {
      case Seq() =>
        // Base case: no more ordinals
        Seq.empty
      case ordinal +: rest =>
        // Get the field at this ordinal
        val field = structType.fields(ordinal)
        if (rest.isEmpty) {
          // Last ordinal in the path
          Seq(field.name)
        } else {
          // Recurse into nested struct
          field.dataType match {
            case nestedStruct: StructType =>
              field.name +: getColumnName(nestedStruct, rest)
            case _ =>
              throw SparkException.internalError(
                s"Expected StructType at field '${field.name}' but got ${field.dataType}")
          }
        }
    }
  }

  private def pushVariantExtractions(
      originalPlan: LogicalPlan,
      projectList: Seq[NamedExpression],
      filters: Seq[Expression],
      sHolder: ScanBuilderHolder,
      builder: SupportsPushDownVariantExtractions): LogicalPlan = {
    val variants = new VariantInRelation(forDataSourceV2 = true)

    // Extract schema attributes from scan builder holder
    val schemaAttributes = sHolder.output

    // Construct schema for default value resolution
    val structSchema = StructType(schemaAttributes.map(a =>
      StructField(a.name, a.dataType, a.nullable, a.metadata)))

    val defaultValues = org.apache.spark.sql.catalyst.util.ResolveDefaultColumns.
      existenceDefaultValues(structSchema)

    // Add variant fields from the V2 scan schema
    for ((a, defaultValue) <- schemaAttributes.zip(defaultValues)) {
      variants.addVariantFields(a.exprId, a.dataType, defaultValue, Nil)
    }
    if (variants.mapping.isEmpty) {
      // No variant columns in the schema. Mark as attempted so the guard in
      // pushDownVariants prevents a spurious second visit on the leaf node.
      sHolder.pushedVariants = Some(new VariantInRelation())
      return originalPlan
    }

    // Collect requested fields from project list and filters
    projectList.foreach(variants.collectRequestedFields)
    filters.foreach(variants.collectRequestedFields)

    // Drop a variant whose sole requested field targets VariantType (a whole-variant read: bare
    // `SELECT v`, 2-arg `variant_get(v, '$.a')`, or a column lifted to feed a variant_get above a
    // barrier). Shredding it to a lone variant-typed slot saves no I/O and is mishandled: the
    // reader collapses such a slot to a boolean placeholder while catalyst keeps it VariantType, so
    // holder.output and readSchema disagree. Leaving it raw avoids that. The predicate matches the
    // reader's collapse condition by target type, not the exact `fullVariant` value -- the latter
    // would miss 2-arg variant_get and non-UTC sessions (different path/tz, same broken slot).
    // When the field coexists with real extractions the struct has >= 2 slots and is not collapsed,
    // so this is scoped to the sole-field case. Runs before the IsNull/IsNotNull injection so
    // presence-only references, which legitimately shred to a placeholder, are unaffected.
    variants.mapping.values.foreach { pathToFields =>
      pathToFields.filterInPlace { case (_, fields) =>
        !(fields.size == 1 && fields.head._1.targetType.isInstanceOf[VariantType])
      }
    }
    variants.mapping.filterInPlace { case (_, pathToFields) => pathToFields.nonEmpty }

    // If a variant column is referenced only via IsNull/IsNotNull (e.g. WHERE isnotnull(v)),
    // collectRequestedFields adds nothing to its field map (the IsNull/IsNotNull branch is a
    // no-op). Inject a fullVariant entry for each such column so rewriteType generates the
    // placeholder struct and the extraction is pushed on this (outer) visit. Without this,
    // the inner leaf visit would fire with sHolder.output as its projectList, causing all
    // variant columns -- including unreferenced siblings -- to receive fullVariant treatment.
    val referencedAttrs = AttributeSet((projectList ++ filters).flatMap(_.references))
    for (a <- sHolder.relation.output) {
      if (variants.mapping.contains(a.exprId) &&
          variants.mapping(a.exprId).values.forall(_.isEmpty) &&
          referencedAttrs.contains(a)) {
        variants.collectRequestedFields(a)
      }
    }

    // Build individual VariantExtraction for each field access
    // Track which extraction corresponds to which (attr, field, ordinal)
    // Cast-error deferral attaches a synthetic companion field to every strict-cast extraction;
    // record whether any are generated so we can require reader support below.
    var hasCompanionExtraction = false
    val extractionInfo = schemaAttributes.flatMap { topAttr =>
      val variantFields = variants.mapping.get(topAttr.exprId)
      if (variantFields.isEmpty || variantFields.get.isEmpty) {
        // No variant fields for this attribute
        Seq.empty
      } else {
        variantFields.get.toSeq.flatMap { case (pathToVariant, fields) =>
          val columnName = if (pathToVariant.isEmpty) {
            Seq(topAttr.name)
          } else {
            Seq(topAttr.name) ++
              getColumnName(topAttr.dataType.asInstanceOf[StructType], pathToVariant)
          }
          // Keep data extractions in the same order as `VariantInRelation.rewriteType`, so
          // companion fields can refer to their paired data field by name.
          val sorted = fields.toArray.sortBy(_._2)
          val dataExtractions = sorted.map { case (field, ordinal) =>
            val extraction = new VariantExtractionImpl(
              columnName.toArray,
              field.path.toMetadata,
              field.targetType
            )
            (extraction, topAttr, field, ordinal)
          }
          if (variants.deferCastErrorEnabled) {
            val companionExtractions = sorted.collect {
              case (field, ordinal) if variants.shouldWrapCastError(field) =>
                val extraction = new VariantExtractionImpl(
                  columnName.toArray,
                  VariantMetadata.castErrorCompanionMetadata(ordinal.toString),
                  StringType
                )
                (extraction, topAttr, field, ordinal)
            }
            if (companionExtractions.nonEmpty) hasCompanionExtraction = true
            dataExtractions ++ companionExtractions
          } else {
            dataExtractions
          }
        }
      }
    }

    // No extraction was requested for any variant column. Set the sentinel to suppress
    // the inner leaf visit and avoid a spurious empty push.
    if (extractionInfo.isEmpty) {
      sHolder.pushedVariants = Some(new VariantInRelation())
      return originalPlan
    }

    // Companion extractions can only be honored by readers that support cast-error deferral. If
    // none were generated, the pushdown carries only non-strict accesses (`try_variant_get`, plain
    // variant reads, casts to variant/string) that are safe regardless of deferral support.
    if (hasCompanionExtraction && !builder.supportsDeferCastError()) {
      // Set the sentinel like the other early returns, else the leaf is re-visited (double-visit).
      sHolder.pushedVariants = Some(new VariantInRelation())
      return originalPlan
    }

    val extractions: Array[VariantExtraction] = extractionInfo.map(_._1).toArray
    val pushedResults = builder.pushVariantExtractions(extractions)

    // Filter to only the accepted extractions
    val acceptedExtractions = extractionInfo.zip(pushedResults).filter(_._2).map(_._1)
    if (acceptedExtractions.isEmpty) {
      sHolder.pushedVariants = Some(new VariantInRelation())
      return originalPlan
    }

    // Group accepted extractions by attribute to rebuild the struct schemas
    val extractionsByAttr = acceptedExtractions.groupBy(_._2)
    val pushedColumnNames = extractionsByAttr.keys.map(_.name).toSet

    // Build new attribute mapping based on pushed variant extractions
    val attributeMap = schemaAttributes.map { a =>
      if (pushedColumnNames.contains(a.name) && variants.mapping.get(a.exprId).exists(_.nonEmpty)) {
        val newType = variants.rewriteType(a.exprId, a.dataType, Nil)
        val newAttr = AttributeReference(a.name, newType, a.nullable, a.metadata)(
          qualifier = a.qualifier)
        (a.exprId, newAttr)
      } else {
        (a.exprId, a.asInstanceOf[AttributeReference])
      }
    }.toMap

    val newOutput = sHolder.output.map(a => attributeMap.getOrElse(a.exprId, a))

    // Store the transformation info on the holder for later use
    sHolder.pushedVariants = Some(variants)
    sHolder.pushedVariantAttributeMap = attributeMap
    sHolder.output = newOutput

    // Commit the required top-level columns to the builder now, while projectList and
    // filters are in scope. This mirrors how rewriteAggregate sets holder.output to only
    // the pushed-down aggregate columns before build() -- both patterns ensure that
    // buildScanWithPushed* can call build() and zip holder.output with readSchema() directly.
    //
    // projectList/filters reference original ExprIds (this function returns originalPlan
    // unchanged). holder.relation.output carries those original ExprIds, so AttributeSet
    // matching works directly against it.
    //
    // attributeMap maps old ExprId -> new AttributeReference (with a fresh ExprId for rewritten
    // variant columns). Invert it to map new ExprId -> old ExprId so we can filter holder.output
    // (which carries new ExprIds) against requiredColumns (which carries old ExprIds).
    sHolder.builder match {
      case r: SupportsPushDownRequiredColumns =>
        val requiredColumns = AttributeSet((projectList ++ filters).flatMap(_.references))
        val neededRelOutput = sHolder.relation.output.filter(requiredColumns.contains)
        val newToOldExprId = attributeMap.map { case (oldId, newAttr) => newAttr.exprId -> oldId }
        val oldExprIdToRelAttr = sHolder.relation.output.map(a => a.exprId -> a).toMap
        sHolder.output = sHolder.output.filter { a =>
          oldExprIdToRelAttr.get(newToOldExprId(a.exprId)).exists(requiredColumns.contains)
        }
        r.pruneColumns(neededRelOutput.toStructType)
      case _ => // builder does not support column pruning; holder.output stays full-schema
    }

    // Return the original plan unchanged - transformation happens in buildScanWithPushedVariants
    originalPlan
  }

  private def rewriteAggregate(agg: Aggregate): LogicalPlan = agg.child match {
    case PhysicalOperation(project, Nil, holder @ ScanBuilderHolder(_, _,
        r: SupportsPushDownAggregates)) if CollapseProject.canCollapseExpressions(
        agg.aggregateExpressions, project, alwaysInline = true) =>
      val aliasMap = getAliasMap(project)
      val actualResultExprs = agg.aggregateExpressions.map(replaceAliasButKeepName(_, aliasMap))
      val actualGroupExprs = agg.groupingExpressions.map(replaceAlias(_, aliasMap))

      val aggExprToOutputOrdinal = mutable.HashMap.empty[Expression, Int]
      val aggregates = collectAggregates(actualResultExprs, aggExprToOutputOrdinal)
      val normalizedAggExprs =
        normalizeExpressions(aggregates, holder).asInstanceOf[Seq[AggregateExpression]]
      val normalizedGroupingExpr = normalizeExpressions(actualGroupExprs, holder)
      val translatedAggOpt = DataSourceStrategy.translateAggregation(
        normalizedAggExprs, normalizedGroupingExpr)
      if (translatedAggOpt.isEmpty) {
        // Cannot translate the catalyst aggregate, return the query plan unchanged.
        return agg
      }

      val (finalResultExprs, finalAggExprs, translatedAgg, canCompletePushDown) = {
        if (r.supportCompletePushDown(translatedAggOpt.get)) {
          (actualResultExprs, normalizedAggExprs, translatedAggOpt.get, true)
        } else if (!translatedAggOpt.get.aggregateExpressions().exists(_.isInstanceOf[Avg])) {
          (actualResultExprs, normalizedAggExprs, translatedAggOpt.get, false)
        } else {
          // scalastyle:off
          // The data source doesn't support the complete push-down of this aggregation.
          // Here we translate `AVG` to `SUM / COUNT`, so that it's more likely to be
          // pushed, completely or partially.
          // e.g. TABLE t (c1 INT, c2 INT, c3 INT)
          // SELECT avg(c1) FROM t GROUP BY c2;
          // The original logical plan is
          // Aggregate [c2#10],[avg(c1#9) AS avg(c1)#19]
          // +- ScanOperation[...]
          //
          // After convert avg(c1#9) to sum(c1#9)/count(c1#9)
          // we have the following
          // Aggregate [c2#10],[sum(c1#9)/count(c1#9) AS avg(c1)#19]
          // +- ScanOperation[...]
          // scalastyle:on
          val newResultExpressions = actualResultExprs.map { expr =>
            expr.transform {
              case AggregateExpression(avg: aggregate.Average, _, isDistinct, _, _) =>
                val sum = aggregate.Sum(avg.child).toAggregateExpression(isDistinct)
                val count = aggregate.Count(avg.child).toAggregateExpression(isDistinct)
                avg.evaluateExpression transform {
                  case a: Attribute if a.semanticEquals(avg.sum) =>
                    addCastIfNeeded(sum, avg.sum.dataType)
                  case a: Attribute if a.semanticEquals(avg.count) =>
                    addCastIfNeeded(count, avg.count.dataType)
                }
            }
          }.asInstanceOf[Seq[NamedExpression]]
          // Because aggregate expressions changed, translate them again.
          aggExprToOutputOrdinal.clear()
          val newAggregates =
            collectAggregates(newResultExpressions, aggExprToOutputOrdinal)
          val newNormalizedAggExprs =
            normalizeExpressions(newAggregates, holder).asInstanceOf[Seq[AggregateExpression]]
          val newTranslatedAggOpt = DataSourceStrategy.translateAggregation(
            newNormalizedAggExprs, normalizedGroupingExpr)
          if (newTranslatedAggOpt.isEmpty) {
            // Ideally we should never reach here. But if we end up with not able to translate
            // new aggregate with AVG replaced by SUM/COUNT, revert to the original one.
            (actualResultExprs, normalizedAggExprs, translatedAggOpt.get, false)
          } else {
            (newResultExpressions, newNormalizedAggExprs, newTranslatedAggOpt.get,
              r.supportCompletePushDown(newTranslatedAggOpt.get))
          }
        }
      }

      if (!canCompletePushDown && !supportPartialAggPushDown(translatedAgg)) {
        return agg
      }
      if (!r.pushAggregation(translatedAgg)) {
        return agg
      }

      // scalastyle:off
      // We name the output columns of group expressions and aggregate functions by
      // ordinal: `group_col_0`, `group_col_1`, ..., `agg_func_0`, `agg_func_1`, ...
      // e.g. TABLE t (c1 INT, c2 INT, c3 INT)
      // SELECT min(c1), max(c1) FROM t GROUP BY c2;
      // Use group_col_0, agg_func_0, agg_func_1 as output for ScanBuilderHolder.
      // We want to have the following logical plan:
      // == Optimized Logical Plan ==
      // Aggregate [group_col_0#10], [min(agg_func_0#21) AS min(c1)#17, max(agg_func_1#22) AS max(c1)#18]
      // +- ScanBuilderHolder[group_col_0#10, agg_func_0#21, agg_func_1#22]
      // Later, we build the `Scan` instance and convert ScanBuilderHolder to DataSourceV2ScanRelation.
      // scalastyle:on
      val groupOutputMap = normalizedGroupingExpr.zipWithIndex.map { case (e, i) =>
        AttributeReference(s"group_col_$i", e.dataType)() -> e
      }
      val groupOutput = groupOutputMap.map(_._1)
      val aggOutputMap = finalAggExprs.zipWithIndex.map { case (e, i) =>
        AttributeReference(s"agg_func_$i", e.dataType)() -> e
      }
      val aggOutput = aggOutputMap.map(_._1)
      val newOutput = groupOutput ++ aggOutput
      val groupByExprToOutputOrdinal = mutable.HashMap.empty[Expression, Int]
      normalizedGroupingExpr.zipWithIndex.foreach { case (expr, ordinal) =>
        if (!groupByExprToOutputOrdinal.contains(expr.canonicalized)) {
          groupByExprToOutputOrdinal(expr.canonicalized) = ordinal
        }
      }

      holder.pushedAggregate = Some(translatedAgg)
      holder.pushedAggOutputMap = AttributeMap(groupOutputMap ++ aggOutputMap)
      holder.output = newOutput
      logInfo(
        log"""
            |Pushing operators to ${MDC(RELATION_NAME, holder.relation.name)}
            |Pushed Aggregate Functions:
            | ${MDC(AGGREGATE_FUNCTIONS, translatedAgg.aggregateExpressions().mkString(", "))}
            |Pushed Group by:
            | ${MDC(GROUP_BY_EXPRS, translatedAgg.groupByExpressions.mkString(", "))}
           """.stripMargin)

      if (canCompletePushDown) {
        val projectExpressions = finalResultExprs.map { expr =>
          expr.transformDown {
            case agg: AggregateExpression =>
              val ordinal = aggExprToOutputOrdinal(agg.canonicalized)
              Alias(aggOutput(ordinal), agg.resultAttribute.name)(agg.resultAttribute.exprId)
            case expr if groupByExprToOutputOrdinal.contains(expr.canonicalized) =>
              val ordinal = groupByExprToOutputOrdinal(expr.canonicalized)
              expr match {
                case ne: NamedExpression => Alias(groupOutput(ordinal), ne.name)(ne.exprId)
                case _ => groupOutput(ordinal)
              }
          }
        }.asInstanceOf[Seq[NamedExpression]]
        Project(projectExpressions, holder)
      } else {
        // scalastyle:off
        // Change the optimized logical plan to reflect the pushed down aggregate
        // e.g. TABLE t (c1 INT, c2 INT, c3 INT)
        // SELECT min(c1), max(c1) FROM t GROUP BY c2;
        // The original logical plan is
        // Aggregate [c2#10],[min(c1#9) AS min(c1)#17, max(c1#9) AS max(c1)#18]
        // +- RelationV2[c1#9, c2#10] ...
        //
        // After change the V2ScanRelation output to [c2#10, min(c1)#21, max(c1)#22]
        // we have the following
        // !Aggregate [c2#10], [min(c1#9) AS min(c1)#17, max(c1#9) AS max(c1)#18]
        // +- RelationV2[c2#10, min(c1)#21, max(c1)#22] ...
        //
        // We want to change it to
        // == Optimized Logical Plan ==
        // Aggregate [c2#10], [min(min(c1)#21) AS min(c1)#17, max(max(c1)#22) AS max(c1)#18]
        // +- RelationV2[c2#10, min(c1)#21, max(c1)#22] ...
        // scalastyle:on
        val aggExprs = finalResultExprs.map(_.transform {
          case agg: AggregateExpression =>
            val ordinal = aggExprToOutputOrdinal(agg.canonicalized)
            val aggAttribute = aggOutput(ordinal)
            val aggFunction: aggregate.AggregateFunction =
              agg.aggregateFunction match {
                case max: aggregate.Max =>
                  max.copy(child = aggAttribute)
                case min: aggregate.Min =>
                  min.copy(child = aggAttribute)
                case sum: aggregate.Sum =>
                  // To keep the dataType of `Sum` unchanged, we need to cast the
                  // data-source-aggregated result to `Sum.child.dataType` if it's decimal.
                  // See `SumBase.resultType`
                  val newChild = if (sum.dataType.isInstanceOf[DecimalType]) {
                    addCastIfNeeded(aggAttribute, sum.child.dataType)
                  } else {
                    aggAttribute
                  }
                  sum.copy(child = newChild)
                case _: aggregate.Count =>
                  aggregate.Sum(aggAttribute)
                case other => other
              }
            agg.copy(aggregateFunction = aggFunction)
          case expr if groupByExprToOutputOrdinal.contains(expr.canonicalized) =>
            val ordinal = groupByExprToOutputOrdinal(expr.canonicalized)
            expr match {
              case ne: NamedExpression => Alias(groupOutput(ordinal), ne.name)(ne.exprId)
              case _ => groupOutput(ordinal)
            }
        }).asInstanceOf[Seq[NamedExpression]]
        Aggregate(groupOutput, aggExprs, holder)
      }

    case _ => agg
  }

  private def collectAggregates(
      resultExpressions: Seq[NamedExpression],
      aggExprToOutputOrdinal: mutable.HashMap[Expression, Int]): Seq[AggregateExpression] = {
    var ordinal = 0
    resultExpressions.flatMap { expr =>
      expr.collect {
        // Do not push down duplicated aggregate expressions. For example,
        // `SELECT max(a) + 1, max(a) + 2 FROM ...`, we should only push down one
        // `max(a)` to the data source.
        case agg: AggregateExpression
          if !aggExprToOutputOrdinal.contains(agg.canonicalized) =>
          aggExprToOutputOrdinal(agg.canonicalized) = ordinal
          ordinal += 1
          agg
      }
    }
  }

  private def supportPartialAggPushDown(agg: Aggregation): Boolean = {
    // We can only partially push down min/max/sum/count without DISTINCT.
    agg.aggregateExpressions().isEmpty || agg.aggregateExpressions().forall {
      case sum: Sum => !sum.isDistinct
      case count: Count => !count.isDistinct
      case _: Min | _: Max | _: CountStar => true
      case _ => false
    }
  }

  private def addCastIfNeeded(expression: Expression, expectedDataType: DataType) =
    if (expression.dataType == expectedDataType) {
      expression
    } else {
      val cast = Cast(expression, expectedDataType)
      if (cast.timeZoneId.isEmpty && cast.needsTimeZone) {
        cast.withTimeZone(conf.sessionLocalTimeZone)
      } else {
        cast
      }
    }

  /**
   * Whether the plain-scan path ([[pruneColumns]]) carries a pushdown that a Spark-side scan merge
   * (see `TableCapability.SCAN_MERGING`) cannot reproduce by
   * rebuilding the scan from a fresh `ScanBuilder` and re-applying the pushed filters and pruned
   * columns. Decides the plain-scan `mergeableScan` flag (`!hasBlockingPushdown`), and whether
   * a rejected pruning through generators can rebuild the scan from a fresh builder.
   *
   * Scan merging is default-safe: [[DataSourceV2ScanRelation.mergeableScan]] defaults to false and
   * this is the ONLY site that ever sets it true. Every other scan-relation build path -- the
   * dedicated aggregate/join/variant rules ([[buildScanWithPushedAggregate]] /
   * [[buildScanWithPushedJoin]] / [[buildScanWithPushedVariants]]), row-level-operation planning,
   * and anything added later -- leaves the scan not-mergeable by default, so those sites need no
   * change here.
   *
   * The plain-scan non-reproducible pushdowns are those of [[hasRowSelectingPushdown]], each of
   * which decides which rows the scan returns, so no merge can reproduce it either.
   *
   * A filter pushdown blocks too when the source returned a filter that is neither a filter that
   * it was passed nor a conjunction of such filters, see
   * [[ScanBuilderHolder.hasRewrittenResidual]]. Spark cannot tell which filters such a scan
   * enforces, so `pushedFilterExpressions` is empty and a merge has no filters to compare the
   * scan by or to push again.
   *
   * Reproducible (re-applied by the merge), so NOT blocking: `output` (column pruning, via
   * `SupportsPushDownRequiredColumns`) and `pushedPredicates` / `pushedFilterExpressions`
   * (deterministic filters, re-pushed via `SupportsPushDownV2Filters`). A pushed aggregate, join or
   * variant never reaches here -- their build rules run first. When a new pushdown capability adds
   * plain-scan state to [[ScanBuilderHolder]], record it in `getPushedDownOperators` and list it
   * in [[hasRowSelectingOperators]] when it decides which rows the scan returns, which keeps the
   * scan not-mergeable too. List it here when a merge cannot reproduce it but it works on each row
   * by itself.
   */
  private def hasBlockingPushdown(holder: ScanBuilderHolder): Boolean =
    hasRowSelectingPushdown(holder) || holder.hasRewrittenResidual

  /**
   * Whether the scan took a pushed operation that decides which rows it returns, rather than one
   * that works on each row by itself: a pushed LIMIT, OFFSET, table sample or sort order (top-N),
   * also in a side of a pushed join. It reads the operators that `getPushedDownOperators` records.
   *
   * It decides the `onlyRowWisePushdowns` flag of the plain and the variant-extraction scans, see
   * [[DataSourceV2ScanRelation.onlyRowWisePushdowns]], and blocks merging, see
   * [[hasBlockingPushdown]]. A pushed aggregate or join never reaches those builds, and their scans
   * keep the flag's default. The aggregate and the join builds set `repeatableRead` from it
   * instead, the aggregate build together with [[isDeterministicAggregation]], see
   * [[DataSourceV2ScanRelation.repeatableRead]]. Limit, offset and top-N pushdowns run before the
   * aggregate and the join builds, so those builds see a limit, offset or top-N pushed above an
   * aggregate or join. An operation pushed into a side of a pushed join is kept with that side's
   * pushed operators, whichever pushdowns run before `pushDownJoin`.
   */
  private def hasRowSelectingPushdown(holder: ScanBuilderHolder): Boolean =
    hasRowSelectingOperators(getPushedDownOperators(holder))

  private def hasRowSelectingOperators(operators: PushedDownOperators): Boolean =
    operators.limit.isDefined ||
      operators.offset.isDefined ||
      operators.sample.isDefined ||
      operators.sortValues.nonEmpty ||
      operators.joinedRelationPushedDownOperators.exists(hasRowSelectingOperators)

  // Whether every pushed group-by expression and aggregate function is deterministic.
  // `V2Aggregator` does not take `BoundFunction.isDeterministic` into its `deterministic`, so it is
  // checked here.
  // TODO(SPARK-62133): check only `deterministic` once `V2Aggregator` takes `isDeterministic`.
  private def isDeterministicAggregation(holder: ScanBuilderHolder): Boolean =
    holder.pushedAggOutputMap.values.forall { e =>
      e.deterministic && !e.exists {
        case v: aggregate.V2Aggregator[_, _] => !v.aggrFunc.isDeterministic
        case _ => false
      }
    }

  def buildScanWithPushedAggregate(plan: LogicalPlan): LogicalPlan = plan.transform {
    case holder: ScanBuilderHolder if holder.pushedAggregate.isDefined =>
      // No need to do column pruning because only the aggregate columns are used as
      // DataSourceV2ScanRelation output columns. All the other columns are not
      // included in the output.
      val scan = holder.builder.build()
      val realOutput = toAttributes(scan.readSchema())
      assert(realOutput.length == holder.output.length,
        "The data source returns unexpected number of columns")
      val wrappedScan = getWrappedScan(scan, holder)
      // Note: holder.pushedFilterExpressions is not propagated here because the output schema
      // changes to aggregate columns. When validConstraints is wired up, this needs revisiting.
      // A pushed aggregate cannot be reproduced by rebuilding the scan, so this scan stays
      // not-mergeable (the default `mergeableScan = false`).
      val scanRelation = DataSourceV2ScanRelation(holder.relation, wrappedScan, realOutput,
        repeatableRead = !hasRowSelectingPushdown(holder) && isDeterministicAggregation(holder))
      val projectList = realOutput.zip(holder.output).map { case (a1, a2) =>
        // The data source may return columns with arbitrary data types and it's safer to cast them
        // to the expected data type.
        assert(Cast.canCast(a1.dataType, a2.dataType))
        Alias(addCastIfNeeded(a1, a2.dataType), a2.name)(a2.exprId)
      }
      Project(projectList, scanRelation)
  }

  def buildScanWithPushedJoin(plan: LogicalPlan): LogicalPlan = plan.transform {
    case holder: ScanBuilderHolder if holder.joinedRelations.length > 1 =>
      val scan = holder.builder.build()
      val realOutput = toAttributes(scan.readSchema())
      assert(realOutput.length == holder.output.length,
        "The data source returns unexpected number of columns")
      val wrappedScan = getWrappedScan(scan, holder)
      // Note: holder.pushedFilterExpressions is not propagated here because the output schema
      // changes with pushed join. When validConstraints is wired up, this needs revisiting.
      // A pushed join cannot be reproduced by rebuilding the scan, so this scan stays not-mergeable
      // (the default `mergeableScan = false`).
      val scanRelation = DataSourceV2ScanRelation(holder.relation, wrappedScan, realOutput,
        repeatableRead = !hasRowSelectingPushdown(holder))

      // When join is pushed down, the real output is going to be, for example,
      // SALARY_01234#0, NAME_ab123#1, DEPT_cd123#2.
      // We should revert these names back to original names. For example,
      // SALARY#0, NAME#1, DEPT#1. This is done by adding projection with appropriate aliases.
      val projectList = realOutput.zip(holder.output).map { case (a1, a2) =>
        Alias(a1, a2.name)(a2.exprId)
      }
      Project(projectList, scanRelation)
  }

  def buildScanWithPushedVariants(plan: LogicalPlan): LogicalPlan = plan.transform {
    case p@PhysicalOperation(projectList, filters, holder: ScanBuilderHolder)
        if holder.pushedVariants.exists(_.mapping.nonEmpty) =>
      val variants = holder.pushedVariants.get
      val attributeMap = holder.pushedVariantAttributeMap

      // Build the scan
      val scan = holder.builder.build()
      val realOutput = toAttributes(scan.readSchema())
      assert(realOutput.length == holder.output.length,
        s"The data source returns ${realOutput.length} columns but the plan expected " +
        s"${holder.output.length}: scan=[${realOutput.map(_.name).mkString(",")}], " +
        s"plan=[${holder.output.map(_.name).mkString(",")}]")
      val wrappedScan = getWrappedScan(scan, holder)
      // Note: holder.pushedFilterExpressions is not propagated here because the output schema
      // changes with variant extraction. When validConstraints is wired up, this needs revisiting.
      // Pushed variant extraction cannot be reproduced by rebuilding the scan, so this scan stays
      // not-mergeable (the default `mergeableScan = false`).
      val scanRelation = DataSourceV2ScanRelation(holder.relation, wrappedScan, realOutput,
        onlyRowWisePushdowns = !hasRowSelectingPushdown(holder))

      // Create projection to map real output to expected output (with transformed types)
      val outputProjection = realOutput.zip(holder.output).map { case (realAttr, expectedAttr) =>
        Alias(realAttr, expectedAttr.name)(expectedAttr.exprId)
      }

      val filterCondition = getOriginalCondition(holder, filters)
        .orElse(filters.reduceLeftOption(And))
      val rewrittenFilters = filterCondition.map(variants.rewriteExpr(_, attributeMap))

      // Rewrite project list expressions using the variant transformation
      val rewrittenProjectList = projectList.map { e =>
        val rewritten = variants.rewriteExpr(e, attributeMap)
        rewritten match {
          case n: NamedExpression => n
          // When the variant column is directly selected, we replace the attribute
          // reference with a struct access, which is not a NamedExpression. Wrap it with Alias.
          case _ => Alias(rewritten, e.name)(e.exprId, e.qualifier)
        }
      }

      // Build the plan: Project(outputProjection) -> [Filter?] -> scanRelation
      val withProjection = Project(outputProjection, scanRelation)
      val withFilter = rewrittenFilters.map(Filter(_, withProjection)).getOrElse(withProjection)
      Project(rewrittenProjectList, withFilter)
  }

  // Only a whole read in the declared order can own the projection. Local scans materialize all
  // raw rows, and V1 fallback and columnar scans can copy a raw row before a check, depending on
  // how their consumers execute. Preserve that boundary, including failures from lazy getters.
  private def withConfirmedScanRead(scan: DataSourceV2ScanRelation): LogicalPlan = {
    val relation = scan.relation
    // A native row-only batch can apply a scalar check in its ordinary output projection.
    // Do not plan input partitions to classify PARTITION_DEFINED readers, or guess codegen.
    def nativeRowsOnly: Boolean = scan.scan match {
      case _: LocalScan | _: V1ScanWrapper => false
      case s => s.columnarSupportMode() == Scan.ColumnarSupportMode.UNSUPPORTED
    }
    def sameLayout: Boolean = {
      val read = scan.scan.readSchema()
      scan.output.map(_.exprId) == relation.output.map(_.exprId) &&
        read.fieldNames.toSeq == relation.output.map(_.name) &&
        PrepareV2ScanRead.supportsSchema(read)
    }
    val scanOwnsRead = relation.readNormalization.forall { norm =>
      sameLayout && (norm.mode == CharVarcharReadMode.Padding || nativeRowsOnly)
    }
    if (scanOwnsRead) return scan

    relation.withReadModeAsProjection match {
      case Project(values, raw: DataSourceV2Relation) =>
        val rawById = relation.output.map(_.exprId).zip(raw.output).toMap
        val input = scan.output.map(a => rawById.get(a.exprId).fold(a) { attr =>
          attr.withDataType(a.dataType).withNullability(a.nullable)
        })
        Project(values, scan.copy(relation = raw, output = input, mergeableScan = false))
      case _ => scan
    }
  }

  def pruneColumns(plan: LogicalPlan, isSubquery: Boolean = false): LogicalPlan = plan.transform {
    case op @ SchemaPruning.GeneratorsOverScan(segments, generators, sHolder: ScanBuilderHolder)
        if !hasBlockingPushdown(sHolder) && (sHolder.relation.table match {
          case _: ParquetTable => true
          // other file tables do not prune nested fields, and ORC is not pruned through
          // generators yet, see `SchemaPruning.GeneratorsOverScan`
          case _: FileTable => false
          case _ => true
        }) =>
      // Fields read from the generators' elements above them narrow the scan below them. This
      // prunes and builds the holder's builder before the plan above is re-resolved. If that is
      // then rejected, the builder must not be pruned again with a wider schema (a builder may
      // only narrow, e.g. Iceberg's), so the plain scan is built from a fresh builder instead, as
      // scan merging does, and the lower generators of the chain do not try again.
      var builderUsed = false
      SchemaPruning.pruneThroughGenerators(op, sHolder) { (scan, otherProjects, inputRootFields) =>
        builderUsed = true
        // Compare the restored order with the filters as `pruneThroughGenerators` rewrote them.
        val original = sHolder.originalFilterCondition
        sHolder.originalFilterCondition = original.map(SchemaPruning.lengthOnlySizes)
        try {
          Some(pruneScan(scan.projects, scan.filtersStayUp, scan.filtersPushDown, sHolder,
            Some(otherProjects), inputRootFields))
        } finally {
          sHolder.originalFilterCondition = original
        }
      }.getOrElse {
        if (builderUsed) {
          val bottom = generators.last.child
          val rebuilt = rebuildWithoutGenerators(segments.last, sHolder, isSubquery)
          op.transformDown { case p if p eq bottom => rebuilt }
        } else {
          op
        }
      }

    case ScanOperation(project, filtersStayUp, filtersPushDown, sHolder: ScanBuilderHolder) =>
      pruneScan(project, filtersStayUp, filtersPushDown, sHolder, None, Nil)
  }

  /**
   * Plans `scan`, the projects and filters over `sHolder` below a chain of generators, from a
   * fresh `ScanBuilder` of the same relation, like [[rebuildScan]]: the filters pushed to
   * `sHolder` and the pushable ones of `scan` are offered to the new builder together, directly
   * over the relation. Only valid when `sHolder` has no pushdown such a rebuild cannot reproduce.
   */
  private def rebuildWithoutGenerators(
      scan: SchemaPruning.Segment,
      sHolder: ScanBuilderHolder,
      isSubquery: Boolean): LogicalPlan = {
    val relation = sHolder.relation
    // the condition as written, if recorded, so that the new builder records it as written too
    val pushable = sHolder.originalFilterCondition
      .orElse((sHolder.pushedFilterExpressions ++ scan.filtersPushDown).reduceOption(And))
      .map(Filter(_, relation)).getOrElse(relation)
    // one Filter per condition, in order: combining them could evaluate a condition that an
    // earlier one would have skipped (e.g. a cast that fails under ANSI)
    val filtered = scan.filtersStayUp.foldLeft(pushable)((plan, cond) => Filter(cond, plan))
    applyWithContext(Project(scan.projects, filtered), isSubquery)
  }

  private def pruneScan(
      project: Seq[NamedExpression],
      filtersStayUp: Seq[Expression],
      filtersPushDown: Seq[Expression],
      sHolder: ScanBuilderHolder,
      rootFieldProjects: Option[Seq[NamedExpression]],
      extraRootFields: Seq[RootField]): LogicalPlan = {
      // column pruning
      val normalizedProjects = DataSourceStrategy
        .normalizeExprs(project, sHolder.output)
        .asInstanceOf[Seq[NamedExpression]]
      // Do not retain columns solely for inferred filters. Like the best-effort statistics
      // adjustment for fully pushed filters, only inferred filters that survive pruning are
      // recorded on the scan below.
      val allFilters = filtersPushDown.reduceOption(And).toSeq ++ filtersStayUp
      val normalizedFilters = DataSourceStrategy.normalizeExprs(allFilters, sHolder.output)
      val normalizedRootFieldProjects = rootFieldProjects.map(DataSourceStrategy
        .normalizeExprs(_, sHolder.output).asInstanceOf[Seq[NamedExpression]])
      val (scan, output) = PushDownUtils.pruneColumns(
        sHolder.builder, sHolder.relation, normalizedProjects, normalizedFilters,
        normalizedRootFieldProjects, extraRootFields)

      logInfo(
        log"""
            |Output: ${MDC(RELATION_OUTPUT, output.mkString(", "))}
           """.stripMargin)

      val wrappedScan = getWrappedScan(scan, sHolder,
        pruned = sHolder.builder.isInstanceOf[SupportsPushDownRequiredColumns])

      val projectionOverSchema =
        ProjectionOverSchema(output.toStructType, AttributeSet(output))
      val projectionFunc = (expr: Expression) => expr transformDown {
        case projectionOverSchema(newExpr) => newExpr
      }

      // Remap inferred filters to the pruned output and drop filters whose references are no
      // longer available.
      val remapFilter = remapToOutput(AttributeSet(output), projectionFunc) _
      val remappedInferredFilters = sHolder.inferredFilterExpressions.flatMap { filter =>
        remapFilter(filter.child).map { child =>
          filter.copy(child = child, originalFilters = filter.originalFilters.map { original =>
            remapFilter(original).getOrElse(original)
          })
        }
      }

      // Record the fully-pushed filter expressions on the scan relation, keeping their references
      // to the relation's (pre-pruning) output. These include filters on columns that were pruned
      // out of the scan output -- e.g. an unselected partition column the source still enforces
      // internally. PlanMerger needs this complete set to compare two scans' filters and to
      // re-enforce them when it rebuilds a merged scan; remapping to the pruned output (as the
      // post-scan filters below are) would silently drop pruned-out filter columns and make the
      // merge unsound. See DataSourceV2ScanRelation.pushedFilters.
      val scanRelation = DataSourceV2ScanRelation(sHolder.relation, wrappedScan, output,
        pushedFilters = sHolder.pushedFilterExpressions,
        inferredFilters = remappedInferredFilters,
        // The one site that grants mergeability: a plain scan carrying only reproducible pushdowns
        // (column pruning + deterministic filters) may be fused. See hasBlockingPushdown.
        mergeableScan = !hasBlockingPushdown(sHolder),
        onlyRowWisePushdowns = !hasRowSelectingPushdown(sHolder))

      val originalCondition = getOriginalCondition(sHolder, filtersPushDown).flatMap(remapFilter)
      // A rejected candidate falls back to the current residuals, including source rewrites.
      val residualFilters = originalCondition.map { condition =>
        // Keep each stay-up filter as a separate level above the restored pushed condition.
        Seq(condition) ++ normalizedFilters.takeRight(filtersStayUp.length).map(projectionFunc)
      }.getOrElse(normalizedFilters.map(projectionFunc))
      val residualConjuncts = ExpressionSet(residualFilters.flatMap(splitConjunctivePredicates))
      val inferredAdjustmentFilters: Seq[Expression] =
        if (shouldAddPostPushdownAdjustmentFilters(scanRelation)) {
          ExpressionSet(remappedInferredFilters
            .filterNot(filter => residualConjuncts.contains(filter.child))).toSeq
        } else {
          Nil
        }
      val inferredConditions = if (conf.getConf(SQLConf.PRESERVE_QUERY_FILTER_ORDER)) {
        inferredAdjustmentFilters.reduceLeftOption(And).toSeq
      } else {
        inferredAdjustmentFilters
      }
      val finalFilters = inferredConditions ++ residualFilters
      // bottom-most filters are put in the left of the list.
      val read = withConfirmedScanRead(scanRelation)
      val withFilter = finalFilters.foldLeft(read) { (plan, cond) =>
        Filter(cond, plan)
      }
      // For scans whose statistics do not reflect fully pushed filters
      // (reflectsFullyPushedDownFilters() returns false), re-add fully pushed predicates that
      // survive pruning as adjustment Filters. These are logical Filter nodes above the scan
      // for predicates it already guarantees, so Spark can account for their effect on statistics.
      //
      // If the scan opts out of inferred filter estimation (useInferredFilterEstimation() returns
      // false), or no inferred filters survive pruning, re-add fully pushed predicates that survive
      // pruning as adjustment Filters.
      //
      // Otherwise, CBO compares each connected group of original and inferred predicates from
      // the same unadjusted scan statistics and compounds the selected groups with other filters.
      val withAdjustmentFilters =
        withPostPushdownAdjustmentFilters(withFilter, scanRelation.outputBoundPushedFilters)

      if (withAdjustmentFilters.output != project) {
        val newProjects = normalizedProjects
          .map(projectionFunc)
          .asInstanceOf[Seq[NamedExpression]]
        Project(
          restoreOriginalOutputNames(newProjects, project.map(_.name)),
          withAdjustmentFilters)
      } else {
        withAdjustmentFilters
      }
  }

  def pushDownSample(plan: LogicalPlan): LogicalPlan = plan.transform {
    case sample: Sample => sample.child match {
      case PhysicalOperation(_, Nil, sHolder: ScanBuilderHolder) =>
        val tableSample = TableSampleInfo(
          sample.lowerBound,
          sample.upperBound,
          sample.withReplacement,
          Sample.resolveSeed(sample.seed),
          sampleMethod = sample.sampleMethod)
        val pushed = PushDownUtils.pushTableSample(sHolder.builder, tableSample)
        if (pushed) {
          sHolder.pushedSample = Some(tableSample)
          sample.child
        } else if (sample.sampleMethod == SampleMethod.System) {
          throw new AnalysisException(
            errorClass = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM",
            messageParameters = Map.empty)
        } else {
          sample
        }
      case _ if sample.sampleMethod == SampleMethod.System =>
        throw new AnalysisException(
          errorClass = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_NO_SCAN",
          messageParameters = Map.empty)
      case _ => sample
    }
  }

  private def pushDownLimit(plan: LogicalPlan, limit: Int): (LogicalPlan, Boolean) = plan match {
    case operation @ PhysicalOperation(_, Nil, sHolder: ScanBuilderHolder) =>
      val (isPushed, isPartiallyPushed) = PushDownUtils.pushLimit(sHolder.builder, limit)
      if (isPushed) {
        sHolder.pushedLimit = Some(limit)
      }
      (operation, isPushed && !isPartiallyPushed)
    case s @ Sort(order, _,
    operation @ PhysicalOperation(project, Nil, sHolder: ScanBuilderHolder), _)
      if CollapseProject.canCollapseExpressions(order, project, alwaysInline = true) =>
      val aliasMap = getAliasMap(project)
      val aliasReplacedOrder = order.map(replaceAlias(_, aliasMap))
      val newOrder = if (sHolder.pushedAggregate.isDefined) {
        // `ScanBuilderHolder` has different output columns after aggregate push-down. Here we
        // replace the attributes in ordering expressions with the original table output columns.
        aliasReplacedOrder.map {
          _.transform {
            case a: Attribute => sHolder.pushedAggOutputMap.getOrElse(a, a)
          }.asInstanceOf[SortOrder]
        }
      } else {
        aliasReplacedOrder.asInstanceOf[Seq[SortOrder]]
      }
      val normalizedOrders = normalizeExpressions(newOrder, sHolder).asInstanceOf[Seq[SortOrder]]
      val orders = DataSourceStrategy.translateSortOrders(normalizedOrders)
      if (orders.length == order.length) {
        val (isPushed, isPartiallyPushed) =
          PushDownUtils.pushTopN(sHolder.builder, orders.toArray, limit)
        if (isPushed) {
          sHolder.pushedLimit = Some(limit)
          sHolder.sortOrders = orders
          if (isPartiallyPushed) {
            (s, false)
          } else {
            (operation, true)
          }
        } else {
          (s, false)
        }
      } else {
        (s, false)
      }
    case p: Project =>
      val (newChild, isPartiallyPushed) = pushDownLimit(p.child, limit)
      (p.withNewChildren(Seq(newChild)), isPartiallyPushed)
    case other => (other, false)
  }

  @scala.annotation.tailrec
  private def pushDownOffset(
      plan: LogicalPlan,
      offset: Int): Boolean = plan match {
    case sHolder: ScanBuilderHolder =>
      val isPushed = PushDownUtils.pushOffset(sHolder.builder, offset)
      if (isPushed) {
        sHolder.pushedOffset = Some(offset)
      }
      isPushed
    case Project(projectList, child) if projectList.forall(_.deterministic) =>
      pushDownOffset(child, offset)
    case _ => false
  }

  def pushDownLimitAndOffset(plan: LogicalPlan): LogicalPlan = plan.transform {
    case offset @ LimitAndOffset(limit, offsetValue, child) =>
      val (newChild, canRemoveLimit) = pushDownLimit(child, limit)
      if (canRemoveLimit) {
        // Try to push down OFFSET only if the LIMIT operator has been pushed and can be removed.
        val isPushed = pushDownOffset(newChild, offsetValue)
        if (isPushed) {
          newChild
        } else {
          // Keep the OFFSET operator if we failed to push down OFFSET to the data source.
          offset.withNewChildren(Seq(newChild))
        }
      } else {
        // Keep the OFFSET operator if we can't remove LIMIT operator.
        offset
      }
    case globalLimit @ OffsetAndLimit(offset, limit, child) =>
      // For `df.offset(n).limit(m)`, we can push down `limit(m + n)` first.
      val (newChild, canRemoveLimit) = pushDownLimit(child, limit + offset)
      if (canRemoveLimit) {
        // Try to push down OFFSET only if the LIMIT operator has been pushed and can be removed.
        val isPushed = pushDownOffset(newChild, offset)
        if (isPushed) {
          newChild
        } else {
          // Still keep the OFFSET operator if we can't push it down.
          Offset(Literal(offset), newChild)
        }
      } else {
        // For `df.offset(n).limit(m)`, since we can't push down `limit(m + n)`,
        // try to push down `offset(n)` here.
        val isPushed = pushDownOffset(child, offset)
        if (isPushed) {
          // Keep the LIMIT operator if we can't push it down.
          Limit(Literal(limit, IntegerType), child)
        } else {
          // Keep the origin plan if we can't push OFFSET operator and LIMIT operator.
          globalLimit
        }
      }
    case globalLimit @ Limit(IntegerLiteral(limitValue), child) =>
      val (newChild, canRemoveLimit) = pushDownLimit(child, limitValue)
      if (canRemoveLimit) {
        newChild
      } else {
        val newLocalLimit =
          globalLimit.child.asInstanceOf[LocalLimit].withNewChildren(Seq(newChild))
        globalLimit.withNewChildren(Seq(newLocalLimit))
      }
    case offset @ Offset(IntegerLiteral(n), child) =>
      val isPushed = pushDownOffset(child, n)
      if (isPushed) {
        child
      } else {
        offset
      }
  }

  private def normalizeExpressions(
      expressions: Seq[Expression],
      sHolder: ScanBuilderHolder): Seq[Expression] = {
    val output = if (sHolder.joinedRelations.length == 1) {
      // Join is not pushed down
      sHolder.relation.output
    } else {
      // sHolder.output's names can be out of date if the joins has previously been pushed down.
      // For this reason, we need to use pushedJoinOutputMap to get up to date names.
      sHolder.output.map { a =>
        sHolder.pushedJoinOutputMap.getOrElse(a, a).asInstanceOf[AttributeReference]
      }
    }

    DataSourceStrategy.normalizeExprs(expressions, output)
  }

  private def getWrappedScan(
      scan: Scan,
      sHolder: ScanBuilderHolder,
      pruned: Boolean = false): Scan = {
    scan match {
      case v1: V1Scan =>
        val pushedFilters = sHolder.builder match {
          case f: SupportsPushDownFilters =>
            f.pushedFilters()
          case _ => Array.empty[sources.Filter]
        }
        val pushedDownOperators = getPushedDownOperators(sHolder)
        V1ScanWrapper(v1, pushedFilters.toImmutableArraySeq, pushedDownOperators,
          Option.when(pruned)(conf.charVarcharFirstClassTypes))
      case _ => scan
    }
  }

  private def getPushedDownOperators(sHolder: ScanBuilderHolder): PushedDownOperators = {
    val optRelationName = Option.when(sHolder.joinedRelations.length <= 1)(sHolder.relation.name)
    PushedDownOperators(sHolder.pushedAggregate, sHolder.pushedSample,
      sHolder.pushedLimit, sHolder.pushedOffset, sHolder.sortOrders, sHolder.pushedPredicates,
      sHolder.joinedRelationsPushedDownOperators, optRelationName)
  }

  // Remap a filter to the pruned output, or return None if its columns or nested fields did not
  // survive pruning.
  private def remapToOutput(
      outputSet: AttributeSet,
      projectionFunc: Expression => Expression)(
      filter: Expression): Option[Expression] = {
    try {
      Some(projectionFunc(filter)).filter(_.references.subsetOf(outputSet))
    } catch {
      case e: SparkIllegalArgumentException if e.getCondition == "FIELD_NOT_FOUND" => None
    }
  }

  // Restore user order and grouping after removing fully pushed conjuncts.
  private def getOriginalCondition(
      sHolder: ScanBuilderHolder,
      filtersPushDown: Seq[Expression]): Option[Expression] = {
    if (conf.getConf(SQLConf.PRESERVE_QUERY_FILTER_ORDER)) {
      sHolder.originalFilterCondition.flatMap { condition =>
        removeFullyPushedFilters(condition, ExpressionSet(sHolder.pushedFilterExpressions))
      }.filter { condition =>
        // Reject the candidate if pushdown rewrote filters or another rule added residuals.
        val (deterministic, nonDeterministic) =
          splitConjunctivePredicates(condition).partition(_.deterministic)
        val (currentDeterministic, currentNonDeterministic) =
          filtersPushDown.partition(_.deterministic)
        // Restore written order even when the source returned deterministic residuals out of order.
        // Non-deterministic occurrences must match by identity and count in pushdown order,
        // which puts subquery predicates last.
        val (nonDeterministicWithSubquery, nonDeterministicWithoutSubquery) =
          nonDeterministic.partition(SubqueryExpression.hasSubquery)
        ExpressionSet(deterministic) == ExpressionSet(currentDeterministic) &&
          (nonDeterministicWithoutSubquery ++ nonDeterministicWithSubquery)
            .corresponds(currentNonDeterministic)(_ eq _)
      }
    } else {
      None
    }
  }

  // Remove only AND conjuncts; matching predicates inside OR must remain intact.
  private def removeFullyPushedFilters(
      condition: Expression,
      pushedFilters: ExpressionSet): Option[Expression] = condition match {
    case And(left, right) =>
      // Prune branches independently to retain the original grouping of surviving conjuncts.
      val remainingLeft = removeFullyPushedFilters(left, pushedFilters)
      val remainingRight = removeFullyPushedFilters(right, pushedFilters)
      // Collapse an AND only when an entire branch was removed.
      (remainingLeft, remainingRight) match {
        case (Some(l), Some(r)) => Some(And(l, r))
        case _ => remainingLeft.orElse(remainingRight)
      }
    case predicate if predicate.deterministic && pushedFilters.contains(predicate) => None
    case predicate => Some(predicate)
  }

  private def withPostPushdownAdjustmentFilters(
      plan: LogicalPlan,
      pushedFilters: Seq[Expression]): LogicalPlan = {
    pushedFilters.reduceLeftOption(And) match {
      case None => plan
      case Some(pushedCondition) =>
        def addToScan(plan: LogicalPlan): LogicalPlan = plan match {
          case Filter(condition, scanRelation: DataSourceV2ScanRelation)
              if shouldAddPostPushdownAdjustmentFilters(scanRelation) =>
            Filter(And(condition, pushedCondition), scanRelation)
          case Filter(condition, child) =>
            Filter(condition, addToScan(child))
          case scanRelation: DataSourceV2ScanRelation
              if shouldAddPostPushdownAdjustmentFilters(scanRelation) =>
            Filter(pushedCondition, scanRelation)
          case other => other
        }

        addToScan(plan)
    }
  }

  private def shouldAddPostPushdownAdjustmentFilters(
      scanRelation: DataSourceV2ScanRelation): Boolean = {
    !scanRelation.shouldEstimateInferredFilters && (scanRelation.scan match {
      case s: SupportsReportStatistics => !s.reflectsFullyPushedDownFilters()
      case _ => false
    })
  }

  private def getInferredFilters(
      sHolder: ScanBuilderHolder,
      queryFilters: Seq[Expression]): Seq[InferredFilter] = {
    sHolder.builder match {
      case r: SupportsPushDownCatalystFilters =>
        val queryFilterSet = ExpressionSet(
          queryFilters.filter(_.deterministic).flatMap(splitConjunctivePredicates))
        r.inferredFilters.flatMap { filter =>
          val originals = filter.originalFilters.flatMap(splitConjunctivePredicates)
          if (originals.isEmpty || !originals.forall(queryFilterSet.contains)) {
            logWarning(log"Ignoring inferred filter ${MDC(EXPR, filter)} " +
              log"with invalid original filters: " +
              log"${MDC(EXPR_TERMS, filter.originalFilters.mkString("[", ", ", "]"))}")
            Nil
          } else {
            rebindInferredFilter(filter.child, sHolder.output).toSeq
              .filter(validateInferredFilter(_, sHolder.output))
              .flatMap(splitConjunctivePredicates)
              .map(InferredFilter(_, originals))
          }
        }.distinct
      case _ =>
        Nil
    }
  }

  private def validateInferredFilter(
      filter: Expression,
      output: Seq[AttributeReference]): Boolean = {
    val hasInvalidColumnReference = filter.exists {
      case _: AttributeReference => false
      case _: Attribute | _: BoundReference | _: LateralColumnAliasReference |
          _: OuterReference | _: OuterScopeReference => true
      case _ => false
    }
    val hasUnevaluableExpression = filter.exists {
      case _: AttributeReference => false
      case _: Unevaluable | _: RuntimeReplaceable => true
      case _ => false
    }
    val hasValidStructure = filter.deterministic &&
      !SubqueryExpression.hasSubquery(filter) &&
      !filter.exists(_.isInstanceOf[UserDefinedExpression]) &&
      !hasInvalidColumnReference && !hasUnevaluableExpression
    val filterPlan = Filter(filter, LocalRelation(output))
    val valid = hasValidStructure && filter.resolved && filter.dataType == BooleanType &&
      filter.checkInputDataTypes().isSuccess &&
      PlanHelper.specialExpressionsInUnsupportedOperator(filterPlan).isEmpty
    if (!valid) {
      logWarning(log"Ignoring invalid inferred filter reported by the data source: " +
        log"${MDC(EXPR, filter)}")
    }
    valid
  }

  private def rebindInferredFilter(
      filter: Expression,
      output: Seq[AttributeReference]): Option[Expression] = {
    // Check the source expression before resolving dotted names into field accessors. A stored
    // ordinal may refer to a different field in the source's schema than in the relation's schema.
    val hasStoredOrdinal = filter.exists {
      case _: GetStructField | _: GetArrayStructFields => true
      case _ => false
    }
    if (hasStoredOrdinal) {
      logWarning(log"Ignoring inferred filter with a source-reported field ordinal: " +
        log"${MDC(EXPR, filter)}")
      return None
    }

    val outputPlan = LocalRelation(output)
    var unresolvedAttribute: Option[String] = None
    try {
      val rebound = filter.transformUp {
        case attr: AttributeReference =>
          outputPlan.resolveQuoted(attr.name, conf.resolver) match {
            case Some(Alias(child, _)) => child
            case Some(resolved) => resolved.toAttribute
            case None =>
              unresolvedAttribute = Some(attr.name)
              attr
          }
      }
      unresolvedAttribute match {
        case Some(name) =>
          logWarning(log"Ignoring inferred filter with an unknown data source column " +
            log"'${MDC(COLUMN_NAME, name)}': ${MDC(EXPR, filter)}")
          None
        case None => Some(rebound)
      }
    } catch {
      case e: AnalysisException =>
        logWarning(log"Ignoring inferred filter that cannot be resolved: ${MDC(EXPR, filter)}", e)
        None
    }
  }

}

case class ScanBuilderHolder(
    var output: Seq[AttributeReference],
    relation: DataSourceV2Relation,
    builder: ScanBuilder) extends LeafNode {
  var pushedLimit: Option[Int] = None

  var pushedOffset: Option[Int] = None

  var sortOrders: Seq[V2SortOrder] = Seq.empty[V2SortOrder]

  var pushedSample: Option[TableSampleInfo] = None

  var pushedPredicates: Seq[Predicate] = Seq.empty[Predicate]

  var pushedAggregate: Option[Aggregation] = None

  var pushedAggOutputMap: AttributeMap[Expression] = AttributeMap.empty[Expression]

  var joinedRelations: Seq[DataSourceV2RelationBase] = Seq(relation)

  var joinedRelationsPushedDownOperators: Seq[PushedDownOperators] = Seq.empty[PushedDownOperators]

  var pushedJoinOutputMap: AttributeMap[Expression] = AttributeMap.empty[Expression]

  var pushedVariantAttributeMap: Map[ExprId, AttributeReference] = Map.empty

  var pushedVariants: Option[VariantInRelation] = None

  var pushedFilterExpressions: Seq[Expression] = Seq.empty

  // Whether the source returned, to be evaluated after the scan, a filter that is neither a
  // filter that it was passed nor a conjunction of such filters. See pushDownFilters.
  private[v2] var hasRewrittenResidual: Boolean = false

  var inferredFilterExpressions: Seq[InferredFilter] = Seq.empty

  private[v2] var originalFilterCondition: Option[Expression] = None
}

// A wrapper for v1 scan to carry the translated filters and the handled ones, along with
// other pushed down operators. A pruned external Row scan also needs the type representation
// in force when pruning bound its reader schema; the analyzed output can differ.
case class V1ScanWrapper(
    v1Scan: V1Scan,
    handledFilters: Seq[sources.Filter],
    pushedDownOperators: PushedDownOperators,
    prunedRowFirstClassTypes: Option[Boolean] = None) extends Scan with SupportsReportStatistics {
  override def readSchema(): StructType = v1Scan.readSchema()

  override def estimateStatistics(): V2Statistics = {
    v1Scan match {
      case r: SupportsReportStatistics => r.estimateStatistics()
      case _ => new V2Statistics {
        override def sizeInBytes(): OptionalLong = OptionalLong.empty()
        override def numRows(): OptionalLong = OptionalLong.empty()
      }
    }
  }

  override def estimateSizeInBytes(): OptionalLong = {
    v1Scan match {
      case r: SupportsReportStatistics => r.estimateSizeInBytes()
      case _ => OptionalLong.empty()
    }
  }

  override def reflectsFullyPushedDownFilters(): Boolean = {
    v1Scan match {
      case r: SupportsReportStatistics => r.reflectsFullyPushedDownFilters()
      case _ => true
    }
  }

  override def useInferredFilterEstimation(): Boolean = {
    v1Scan match {
      case r: SupportsReportStatistics => r.useInferredFilterEstimation()
      case _ => false
    }
  }
}
