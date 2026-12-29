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

import java.util.{Collections, Optional, OptionalLong}

import org.apache.spark.{SparkException, SparkIllegalArgumentException}
import org.apache.spark.sql.catalyst.analysis.{MultiInstanceRelation, NamedRelation, TimeTravelSpec}
import org.apache.spark.sql.catalyst.catalog.{CatalogColumnStat, CatalogStatistics}
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Attribute, AttributeMap, AttributeReference, AttributeSeq, AttributeSet, Expression, ExpressionSet, Literal, PredicateHelper, ProjectionOverSchema, SortOrder, V2ExpressionUtils}
import org.apache.spark.sql.catalyst.plans.QueryPlan
import org.apache.spark.sql.catalyst.plans.logical.{ColumnStat, ExposesMetadataColumns, Histogram, HistogramBin, LeafNode, LogicalPlan, Project, Statistics}
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.{EstimationUtils, FilterEstimation}
import org.apache.spark.sql.catalyst.streaming.{StreamingSourceIdentifyingName, Unassigned}
import org.apache.spark.sql.catalyst.trees.TreePattern.{DATA_SOURCE_V2_NORMALIZED_READ, DATA_SOURCE_V2_RELATION, DATA_SOURCE_V2_SCAN_RELATION, LOOKUP_ONLY_RELATION, TreePattern}
import org.apache.spark.sql.catalyst.types.DataTypeUtils.{fromAttributes, toAttributes}
import org.apache.spark.sql.catalyst.util.{removeInternalMetadata, truncatedString, CharVarcharReadMode, CharVarcharReadNormalization, CharVarcharReadPolicy, CharVarcharUtils}
import org.apache.spark.sql.connector.catalog.{CatalogPlugin, FunctionCatalog, Identifier, SupportsMetadataColumns, Table, TableCapability, TableCatalog, V2TableUtil}
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits.CatalogHelper
import org.apache.spark.sql.connector.expressions.{FieldReference, NamedReference}
import org.apache.spark.sql.connector.read.{Scan, Statistics => V2Statistics, SupportsReportStatistics, SupportsRuntimeV2Filtering, SupportsStorageFilters}
import org.apache.spark.sql.connector.read.colstats.{ColumnStatistics, Histogram => V2Histogram, HistogramBin => V2HistogramBin}
import org.apache.spark.sql.connector.read.streaming.{Offset, SparkDataStream}
import org.apache.spark.sql.connector.write.{RowLevelOperation, RowLevelOperationTable, SupportsDelta}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.{InferredFilter, SupportsRuntimeCatalystFiltering, V2StatisticsUtils}
import org.apache.spark.sql.types.{DataType, MetadataBuilder, StringType, StructField, StructType, VarcharType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.Utils
import org.apache.spark.util.collection.BitSet

/**
 * A logical plan representing a data source v2 table.
 *
 * @param table  The table that this relation represents.
 * @param output The output attributes of this relation.
 * @param catalog catalogPlugin for the table. None if no catalog is specified.
 * @param identifier The identifier for the table. None if no identifier is defined.
 * @param options The options for this table operation. It's used to create fresh
 *                [[org.apache.spark.sql.connector.read.ScanBuilder]] and
 *                [[org.apache.spark.sql.connector.write.WriteBuilder]].
 */
abstract class DataSourceV2RelationBase(
    table: Table,
    output: Seq[AttributeReference],
    catalog: Option[CatalogPlugin],
    identifier: Option[Identifier],
    options: CaseInsensitiveStringMap,
    timeTravelSpec: Option[TimeTravelSpec] = None)
  extends LeafNode with MultiInstanceRelation with NamedRelation {

  import DataSourceV2Implicits._

  lazy val funCatalog: Option[FunctionCatalog] = catalog.collect {
    case c: FunctionCatalog => c
  }

  override def name: String = {
    (catalog, identifier) match {
      case (Some(cat), Some(ident)) => V2TableUtil.toQualifiedName(cat, ident)
      case _ => table.name()
    }
  }

  override def skipSchemaResolution: Boolean = table.supports(TableCapability.ACCEPT_ANY_SCHEMA)

  override def simpleString(maxFields: Int): String = {
    val outputString = truncatedString(output, "[", ", ", "]", maxFields)
    val nameWithTimeTravelSpec = timeTravelSpec match {
      case Some(spec) => s"$name $spec"
      case _ => name
    }
    s"RelationV2$outputString $nameWithTimeTravelSpec"
  }

  override def computeStats(): Statistics = {
    if (Utils.isTesting) {
      // when testing, throw an exception if this computeStats method is called because stats should
      // not be accessed before pushing the projection and filters to create a scan. otherwise, the
      // stats are not accurate because they are based on a full table scan of all columns.
      throw SparkException.internalError(
        s"BUG: computeStats called before pushdown on DSv2 relation: $name")
    } else {
      // when not testing, return stats because bad stats are better than failing a query
      table.asReadable.newScanBuilder(options).build() match {
        case r: SupportsReportStatistics =>
          val statistics = r.estimateStatistics()
          DataSourceV2Relation.transformV2Stats(statistics, conf.defaultSizeInBytes, output)
        case _ =>
          Statistics(sizeInBytes = conf.defaultSizeInBytes)
      }
    }
  }
}

/**
 * A specialization of [[DataSourceV2RelationBase]] that supports batch scan.
 *
 * @param charVarcharReadMode the CHAR/VARCHAR read mode that the scan of this relation applies to
 *                            the values it returns, when the scan normalizes them (see
 *                            `spark.sql.charVarchar.readSideInScan.enabled`). A batch scan
 *                            normalizes them in its readers, a V1 fallback or local scan in the
 *                            rows it returns. None when the scan does not normalize them.
 */
case class DataSourceV2Relation(
    table: Table,
    override val output: Seq[AttributeReference],
    catalog: Option[CatalogPlugin],
    identifier: Option[Identifier],
    options: CaseInsensitiveStringMap,
    timeTravelSpec: Option[TimeTravelSpec],
    charVarcharReadMode: Option[CharVarcharReadMode])(
    private[sql] val readPolicy: CharVarcharReadPolicy)
  extends DataSourceV2RelationBase(table, output, catalog, identifier, options, timeTravelSpec)
  with ExposesMetadataColumns {

  import DataSourceV2Implicits._

  def this(
      table: Table,
      output: Seq[AttributeReference],
      catalog: Option[CatalogPlugin],
      identifier: Option[Identifier],
      options: CaseInsensitiveStringMap,
      timeTravelSpec: Option[TimeTravelSpec] = None) =
    this(table, output, catalog, identifier, options, timeTravelSpec, None)(
      CharVarcharReadPolicy.fromConf(SQLConf.get))

  private[datasources] lazy val readNormalization =
    CharVarcharReadNormalization.ofRelation(
      charVarcharReadMode, output, readPolicy.trustNestedNotNull)

  /**
   * Restore the ordinary read projection, keeping the IDs its consumers already reference.
   * A raw column and the result of its check must have distinct IDs: inferring a constraint or
   * removing a redundant projection must not substitute one for the other.
   */
  private[sql] def withReadModeAsProjection: LogicalPlan = readNormalization match {
    case Some(norm) =>
      val rawTypes = norm.columns.map(c => c.ordinal -> c.rawType).toMap
      val (rawOutput, projectList) = output.zipWithIndex.map { case (attr, ordinal) =>
        val cleaned = CharVarcharUtils.cleanAttrMetadata(attr)
        rawTypes.get(ordinal) match {
          case Some(rawType) =>
            val raw = cleaned.newInstance()
            val value = CharVarcharUtils.addPaddingForScan(
              raw, rawType, norm.mode, readPolicy.firstClassTypes, norm.trustNestedNotNull)
            raw -> Alias(value, attr.name)(attr.exprId, attr.qualifier, Some(attr.metadata))
          case None => cleaned -> attr
        }
      }.unzip
      val raw = copy(output = rawOutput, charVarcharReadMode = None)
      raw.copyTagsFrom(this)
      val project = Project(projectList, raw)
      project.copyTagsFrom(this)
      project
    case None => this
  }

  // The policy in the second parameter list is for a future schema change, not the cache key.
  // Preserve it in both tree copies and direct Scala copies.
  override protected def otherCopyArgs: Seq[AnyRef] = Seq(readPolicy)

  // Keep the original six-argument copy for already compiled callers.
  def copy(
      table: Table,
      output: Seq[AttributeReference],
      catalog: Option[CatalogPlugin],
      identifier: Option[Identifier],
      options: CaseInsensitiveStringMap,
      timeTravelSpec: Option[TimeTravelSpec]): DataSourceV2Relation =
    copy(table, output, catalog, identifier, options, timeTravelSpec, charVarcharReadMode)

  def copy(
      table: Table = this.table,
      output: Seq[AttributeReference] = this.output,
      catalog: Option[CatalogPlugin] = this.catalog,
      identifier: Option[Identifier] = this.identifier,
      options: CaseInsensitiveStringMap = this.options,
      timeTravelSpec: Option[TimeTravelSpec] = this.timeTravelSpec,
      charVarcharReadMode: Option[CharVarcharReadMode] = this.charVarcharReadMode)
      : DataSourceV2Relation =
    new DataSourceV2Relation(table, output, catalog, identifier, options, timeTravelSpec,
      charVarcharReadMode)(readPolicy)

  override def newInstance(): DataSourceV2Relation = {
    copy(output = output.map(_.newInstance()))
  }

  override def doCanonicalize(): DataSourceV2Relation = {
    val canonical = super.doCanonicalize().asInstanceOf[DataSourceV2Relation]
    readNormalization match {
      case Some(normalization) =>
        // AttributeReference.canonicalized drops metadata. In a STRING output, only the
        // declaration at each normalized ordinal distinguishes e.g. CHAR(2) from VARCHAR(2).
        val attrs = canonical.output.toArray
        normalization.columns.foreach { column =>
          // A nested VARCHAR beside a padded CHAR is still untouched in padding mode.
          val declaration = normalization.mode match {
            case CharVarcharReadMode.Padding =>
              column.rawType.transformRecursively { case v: VarcharType => v.toStringType }
            case CharVarcharReadMode.Check => column.rawType
          }
          val metadata = new MetadataBuilder().putString(
            CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, declaration.sql)
          attrs(column.ordinal) = attrs(column.ordinal).withMetadata(metadata.build())
        }
        canonical.copy(output = attrs.toImmutableArraySeq)
      case None if charVarcharReadMode.isDefined => canonical.copy(charVarcharReadMode = None)
      case None => canonical
    }
  }

  override lazy val metadataOutput: Seq[AttributeReference] = table match {
    case hasMeta: SupportsMetadataColumns =>
      metadataOutputWithOutConflicts(
        hasMeta.metadataColumns.toAttributes, hasMeta.canRenameConflictingMetadataColumns)
    case _ =>
      Nil
  }

  def withMetadataColumns(): DataSourceV2Relation = {
    val newMetadata = metadataOutput.filterNot(outputSet.contains)
    if (newMetadata.nonEmpty) {
      val newRelation = copy(output = output ++ newMetadata)
      newRelation.copyTagsFrom(this)
      newRelation
    } else {
      this
    }
  }

  def autoSchemaEvolution: Boolean =
    table.capabilities.contains(TableCapability.AUTOMATIC_SCHEMA_EVOLUTION)

  def isVersioned: Boolean = table.version != null

  /** Expose the current table columns in this read's analyzed CHAR/VARCHAR representation. */
  private[sql] def outputForRefreshedTable(currentTable: Table): Seq[AttributeReference] =
    DataSourceV2Relation.outputAttributes(currentTable, readPolicy)

  override val nodePatterns: Seq[TreePattern] = Seq(DATA_SOURCE_V2_RELATION)

  override protected def getDefaultTreePatternBits: BitSet = {
    val bits = ExternalLookupRelations.withLookupOnlyPattern(super.getDefaultTreePatternBits, table)
    if (charVarcharReadMode.isDefined) {
      bits.set(DATA_SOURCE_V2_NORMALIZED_READ.id)
    }
    bits
  }
}

/**
 * A logical placeholder for a table that supports external lookup but not batch scan.
 *
 * The placeholder lets a Dataset carry the table until an external lookup join reads it as its
 * lookup side. It must never be planned as an ordinary scan.
 */
case class ExternalLookupRelation(relation: DataSourceV2Relation)
  extends DataSourceV2RelationBase(
    relation.table,
    relation.output,
    relation.catalog,
    relation.identifier,
    relation.options,
    relation.timeTravelSpec) {

  def table: Table = relation.table

  override def output: Seq[AttributeReference] = relation.output

  override def newInstance(): ExternalLookupRelation =
    copy(relation = relation.newInstance())

  override def computeStats(): Statistics = Statistics(sizeInBytes = conf.defaultSizeInBytes)

  override val nodePatterns: Seq[TreePattern] = Seq(DATA_SOURCE_V2_RELATION)

  override protected def getDefaultTreePatternBits: BitSet =
    ExternalLookupRelations.withLookupOnlyPattern(super.getDefaultTreePatternBits, table)
}

/** Finds the table that an external lookup join would read. */
object ExternalLookupRelations {
  /**
   * Whether external lookup joins are enabled. When they are not, Spark behaves as it did before
   * external lookup joins: it ignores the `EXTERNAL_LOOKUP` hint, plans every join as an ordinary
   * join, and fails a lookup-only table as a table without batch reads. A plan analyzed while
   * they were enabled, such as a DataFrame, can keep its hint markers and lookup-only relations,
   * so the rules that read them ask this too. They ask only after the pattern bits of a plan show
   * the hint or a lookup-only relation, so an ordinary query does not read the configuration.
   */
  def lookupJoinsEnabled: Boolean = SQLConf.get.getConf(SQLConf.JOIN_EXTERNAL_LOOKUP_ENABLED)

  /** The table of a DSv2 relation, including the placeholder of a lookup-only table. */
  def table(plan: LogicalPlan): Option[Table] = plan match {
    case relation: DataSourceV2Relation => Some(relation.table)
    case relation: ExternalLookupRelation => Some(relation.table)
    case _ => None
  }

  /** Whether only an external lookup join can read the table, because it has no batch scan. */
  def isLookupOnly(table: Table): Boolean = {
    val capabilities = table.capabilities()
    capabilities.contains(TableCapability.EXTERNAL_LOOKUP) &&
      !capabilities.contains(TableCapability.BATCH_READ)
  }

  /** The table of a relation that only an external lookup join can read. */
  def lookupOnlyTable(plan: LogicalPlan): Option[Table] = table(plan).filter(isLookupOnly)

  /**
   * The pattern bits `bits` of a relation of `table`, with [[LOOKUP_ONLY_RELATION]] set when the
   * table is lookup-only, so that a rule can tell from the bits of a plan, without a walk, whether
   * the plan reads such a table. A relation computes its bits once, so it asks its table once.
   */
  private[v2] def withLookupOnlyPattern(bits: BitSet, table: Table): BitSet = {
    if (isLookupOnly(table)) bits.set(LOOKUP_ONLY_RELATION.id)
    bits
  }
}

/**
 * A logical plan for a DSv2 table with a scan already created.
 *
 * This is used in the optimizer to push filters and projection down before conversion to physical
 * plan. This ensures that the stats that are used by the optimizer account for the filters and
 * projection that will be pushed down.
 *
 * @param relation a [[DataSourceV2Relation]]
 * @param scan a DSv2 [[Scan]]
 * @param output the output attributes of this relation
 * @param keyGroupedPartitioning if set, the partitioning expressions that are used to split the
 *                               rows in the scan across different partitions
 * @param ordering if set, the ordering provided by the scan
 * @param pushedFilters Catalyst expressions for filters that were fully pushed to the data source
 *                      and are neither post-scan filters nor conjuncts of one. These reference
 *                      the relation's (pre-pruning) output, so they may reference columns pruned
 *                      out of `output` (e.g. an unselected partition column the source enforces
 *                      internally). This complete set is what lets `PlanMerger` soundly compare
 *                      and re-enforce a scan's filters when fusing two scans via a Spark-side scan
 *                      merge (`TableCapability.SCAN_MERGING`). It is empty, and the scan is not
 *                      mergeable, when the source returned a post-scan filter that is neither a
 *                      filter that it was passed nor a conjunction of such filters: Spark cannot
 *                      tell which filters such a scan enforces.
 * @param inferredFilters Source-guaranteed Catalyst expressions inferred from pushed query
 *                        filters. Spark may add matching logical Filters for statistics adjustment.
 *                        Scans that opt into `useInferredFilterEstimation` keep them as metadata
 *                        and compare each connected group of original and inferred predicates.
 *                        Removal of inferred predicates from executable filters is best effort.
 *                        They are discarded by join, aggregate, or variant extraction pushdown,
 *                        and do not duplicate `pushedFilters`.
 * @param mergeableScan whether this scan may be fused with an equivalent scan by a Spark-side scan
 *                      merge (see `TableCapability.SCAN_MERGING`).
 *                      Default false (not mergeable): only the plain column-pruning + filter
 *                      pushdown path in `V2ScanRelationPushDown` sets this true, and only when the
 *                      scan carries nothing a rebuilt scan cannot reproduce. A scan with a
 *                      non-reproducible pushdown (aggregate, join, variant extraction, limit,
 *                      offset, top-N, sample) or by any other rule stays not-mergeable by default,
 *                      so merging is safe by construction -- a new scan-relation build site need
 *                      not opt out.
 * @param onlyRowWisePushdowns whether every operation pushed into the scan works on each row by
 *                             itself, as filters, column pruning and variant extraction do. A
 *                             reader may then evaluate a predicate on the rows the scan returns
 *                             ahead of those operations, see [[SupportsStorageFilters]]. Default
 *                             false: a pushed limit, offset, top-N, sample, aggregate or join
 *                             decides which rows the scan returns, and a build site that does not
 *                             set it keeps storage filters away from its scan.
 * @param repeatableRead whether a second read of a scan that is not `onlyRowWisePushdowns`
 *                       returns the same rows, as for a pushed aggregate or join and the target
 *                       read of a copy-on-write operation. For a pushed aggregate, this relies
 *                       on the source computing it, including its groups, the same way on each
 *                       read, for example adding floating point values in the same order. See
 *                       [[isRepeatableRead]]. Default false: a build site that does not set it
 *                       keeps such a scan from being a runtime bloom filter's creation side.
 */
case class DataSourceV2ScanRelation(
    relation: DataSourceV2Relation,
    scan: Scan,
    output: Seq[AttributeReference],
    keyGroupedPartitioning: Option[Seq[Expression]] = None,
    ordering: Option[Seq[SortOrder]] = None,
    pushedFilters: Seq[Expression] = Seq.empty,
    inferredFilters: Seq[InferredFilter] = Seq.empty,
    mergeableScan: Boolean = false,
    onlyRowWisePushdowns: Boolean = false,
    repeatableRead: Boolean = false)
  extends LeafNode with NamedRelation with PredicateHelper {

  // TODO: Override validConstraints to return ExpressionSet(pushedFilters) so that pushed
  // filters participate in constraint propagation (InferFiltersFromConstraints, PruneFilters).
  // Note: pushedFilters may reference columns pruned out of `output`, so constraint use must first
  // intersect with `outputSet` (a constraint has to reference the node's output).
  // This changes which filters InferFiltersFromConstraints adds or removes (e.g., it may
  // skip adding IsNotNull when the scan already implies it, or infer new filters across
  // joins), so plan stability testing is needed first.

  /**
   * Whether a second read of the scan, such as a runtime bloom filter's subquery, returns the same
   * rows. A scan whose pushed operations all work on each row by itself does.
   */
  def isRepeatableRead: Boolean = repeatableRead || onlyRowWisePushdowns

  /**
   * Whether a rule that reads this scan again in a subquery, as DPP and a runtime bloom filter
   * do, can count its pushed filters as a selective `Filter` above it: one of them is likely
   * selective, and every operation pushed into the scan works on each row by itself. A filter
   * the scan took in fully leaves no `Filter` above it, where V1 keeps one, unless the scan's
   * `reflectsFullyPushedDownFilters` is false: then `V2ScanRelationPushDown` can put the filter
   * back above it to adjust its statistics.
   */
  def hasSelectivePushedFilters: Boolean =
    onlyRowWisePushdowns && pushedFilters.exists(isLikelySelective)

  /**
   * Resolved attributes that the scan declares for runtime filtering via
   * [[SupportsRuntimeV2Filtering.filterAttributes]] or
   * [[SupportsRuntimeCatalystFiltering.filterAttributes]]. Empty when the scan
   * implements neither interface or exposes no attributes. Accessing this value also validates
   * attributes returned by [[SupportsRuntimeCatalystFiltering.fullyPushedFilterAttributes]].
   */
  lazy val runtimeFilterAttrs: AttributeSet = {
    checkRuntimeFilteringInterfaces()
    resolvedFullyPushedRuntimeFilterAttrs
    resolvedRuntimeFilterAttrs
  }

  private[sql] lazy val declaredRuntimeFilterAttrs: Array[NamedReference] = scan match {
    case s: SupportsRuntimeV2Filtering => s.filterAttributes
    case s: SupportsRuntimeCatalystFiltering => s.filterAttributes()
    case _ => Array.empty
  }

  private lazy val declaredFullyPushedRuntimeFilterAttrs: Array[NamedReference] = scan match {
    case s: SupportsRuntimeCatalystFiltering => s.fullyPushedFilterAttributes()
    case _ => Array.empty
  }

  private lazy val resolvedRuntimeFilterAttrs: AttributeSet = {
    resolveFilterAttrs(declaredRuntimeFilterAttrs, "filterAttributes()")
  }

  private lazy val resolvedFullyPushedRuntimeFilterAttrs: AttributeSet = {
    checkFullyPushedFilterAttrsAreTopLevel()
    val resolvedAttrs = resolveFilterAttrs(
      declaredFullyPushedRuntimeFilterAttrs, "fullyPushedFilterAttributes()")
    resolvedRuntimeFilterAttrs
    checkFullyPushedFilterAttrsAreFilterable()
    resolvedAttrs
  }

  /**
   * Resolved attributes for which a Catalyst runtime-filtering scan fully evaluates predicates.
   * Empty for a [[SupportsRuntimeV2Filtering]] scan, which keeps its post-scan filters.
   */
  lazy val fullyPushedRuntimeFilterAttrs: AttributeSet = {
    checkRuntimeFilteringInterfaces()
    resolvedFullyPushedRuntimeFilterAttrs
  }

  /**
   * Resolves runtime-filter references against this relation's output.
   *
   * [[AttributeSet]] reduces nested references to their root attributes. This is sufficient for
   * ordinary runtime-filter eligibility because Spark retains the post-scan predicate.
   */
  private def resolveFilterAttrs(
      filterAttrs: Array[NamedReference],
      method: String): AttributeSet = {
    V2ExpressionUtils.resolveDataSourceRuntimeFilterRefs(
      filterAttrs, output, method, scan.getClass.getName)
  }

  /**
   * The output columns the scan declares for storage filtering via
   * [[SupportsStorageFilters.storageFilterAttributes]], matched by name. Only top-level
   * declarations count, and a declared column the scan does not read is left out, since no offered
   * filter can reference it. Empty when the scan does not implement that interface. Unlike runtime
   * filtering, there is no "fully pushed" set, since a storage filter, or a condition that implies
   * it, always stays in the plan above the scan.
   */
  lazy val storageFilterAttrs: AttributeSet = scan match {
    case s: SupportsStorageFilters =>
      val declared = s.storageFilterAttributes().map(_.fieldNames).collect { case Array(n) => n }
      val resolver = SQLConf.get.resolver
      AttributeSet(output.filter(a => declared.exists(resolver(a.name, _))))
    case _ => AttributeSet.empty
  }

  /**
   * Whether this is a read of a group-based row-level operation, which replaces the groups its
   * scan returns.
   */
  def isGroupBasedRead: Boolean = relation.table match {
    case t: RowLevelOperationTable => !t.operation.isInstanceOf[SupportsDelta]
    case _ => false
  }

  /**
   * Whether this is the read of a group-based DELETE, which counts the deleted rows from the rows
   * its scan returns.
   */
  def isGroupBasedDeleteRead: Boolean = isGroupBasedRead && (relation.table match {
    case t: RowLevelOperationTable => t.operation.command() == RowLevelOperation.Command.DELETE
    case _ => false
  })

  override val nodePatterns: Seq[TreePattern] = Seq(DATA_SOURCE_V2_SCAN_RELATION)

  override def name: String = relation.name

  // A leaf relation references no upstream attributes. `pushedFilters` (and, for that matter,
  // partitioning/ordering) are scan metadata, not references to resolve, and `pushedFilters` may
  // reference columns pruned out of `output` (e.g. an unselected partition column). Without this
  // override those would surface as `missingInput`, which the optimizer's plan-change validation
  // flags as dangling references. `mapExpressions`/`transformExpressions` still rewrite the
  // metadata expressions -- they iterate the product directly, independent of `references`.
  override def references: AttributeSet = AttributeSet.empty

  override def simpleString(maxFields: Int): String = {
    val outputString = truncatedString(output, "[", ", ", "]", maxFields)
    val nameWithTimeTravelSpec = relation.timeTravelSpec match {
      case Some(spec) => s"$name $spec"
      case _ => name
    }
    s"RelationV2$outputString $nameWithTimeTravelSpec"
  }

  override def computeStats(): Statistics = {
    if (conf.cboEnabled || conf.planStatsEnabled) {
      computeFullStats()
    } else {
      computeSizeOnlyStats()
    }
  }

  // Keep the complete pushedFilters for scan merging, but estimate only expressions whose
  // columns and nested fields survive pruning. A pruned nested field cannot be remapped.
  private[sql] lazy val outputBoundPushedFilters: Seq[Expression] = {
    val projection = ProjectionOverSchema(output.toStructType, outputSet)
    pushedFilters.flatMap { filter =>
      try {
        val remapped = filter.transformDown {
          case projection(expr) => expr
        }
        Option.when(remapped.references.subsetOf(outputSet))(remapped)
      } catch {
        case e: SparkIllegalArgumentException if e.getCondition == "FIELD_NOT_FOUND" => None
      }
    }
  }

  private[sql] def shouldEstimateInferredFilters: Boolean = {
    inferredFilters.nonEmpty && (scan match {
      case s: SupportsReportStatistics =>
        !s.reflectsFullyPushedDownFilters() && s.useInferredFilterEstimation()
      case _ => false
    })
  }

  /**
   * Includes residual predicates when comparing mapped original and inferred groups. Re-read
   * unadjusted scan statistics so a parent filter does not count inferred selectivity twice.
   */
  private[sql] def estimateStatsWithFilters(filters: Seq[Expression]): Option[Statistics] = {
    val residuals = filters.filterNot(_ == Literal.TrueLiteral)
    val scanStats = computeScanStats()
    val scanEstimate = estimateStatsWithFilters(scanStats, Nil, hasResidualFilters = false)
    if (residuals.isEmpty) {
      scanEstimate
    } else {
      // Unmatched provenance must not make a filter's estimate exceed the scan's own estimate.
      for {
        filtered <- estimateStatsWithFilters(scanStats, residuals, hasResidualFilters = true)
        bound <- scanEstimate
      } yield if (filtered.rowCount.get <= bound.rowCount.get) filtered else bound
    }
  }

  private def estimateStatsWithFilters(
      scanStats: Statistics,
      filters: Seq[Expression],
      hasResidualFilters: Boolean): Option[Statistics] = {
    val originalCondition = ExpressionSet(outputBoundPushedFilters ++ filters).toSeq
      .reduceLeftOption(And).getOrElse(Literal.TrueLiteral)
    FilterEstimation(originalCondition, scanStats, output, childIsLeaf = true)
      .estimateWithInferredFilters(inferredFilters, hasResidualFilters)
  }

  private def computeFullStats(): Statistics = {
    val scanStats = computeScanStats()
    if (conf.cboEnabled && shouldEstimateInferredFilters) {
      estimateStatsWithFilters(scanStats, Nil, hasResidualFilters = false).getOrElse(scanStats)
    } else {
      scanStats
    }
  }

  private def computeScanStats(): Statistics = {
    V2StatisticsUtils.computeStats(scan) match {
      case Some(v2Stats) =>
        val stats = DataSourceV2Relation.transformV2Stats(v2Stats, conf.defaultSizeInBytes, output)
        // The scan returns the padded values of the CHAR columns it normalizes, see
        // `LogicalRelation.computeStats`. The scan's attributes may take their metadata from a
        // read schema that reports STRING for a CHAR column, so the raw types come from the
        // relation attributes with the same exprIds, as `CharVarcharReadNormalization` does.
        if (relation.charVarcharReadMode.isEmpty) {
          stats
        } else {
          val relationAttrs = AttributeMap(relation.output.map(attr => attr -> attr))
          val rawOutput = output.map { attr =>
            relationAttrs.get(attr).fold(attr)(raw => attr.withMetadata(raw.metadata))
          }
          EstimationUtils.padCharColumnStats(stats, rawOutput)
        }
      case _ => defaultSizeOnlyStats
    }
  }

  private def computeSizeOnlyStats(): Statistics = {
    V2StatisticsUtils.computeSizeInBytes(scan, EstimationUtils.getSizePerRow(output)) match {
      case Some(sizeInBytes) => Statistics(sizeInBytes = sizeInBytes)
      case _ => defaultSizeOnlyStats
    }
  }

  private def defaultSizeOnlyStats: Statistics = {
    Statistics(sizeInBytes = conf.defaultSizeInBytes)
  }

  private def checkRuntimeFilteringInterfaces(): Unit = {
    scan match {
      case _: SupportsRuntimeV2Filtering with SupportsRuntimeCatalystFiltering =>
        throw SparkException.internalError(
          "A scan must not implement both SupportsRuntimeV2Filtering and " +
          s"SupportsRuntimeCatalystFiltering, but ${scan.getClass.getName} implements both.")
      case _ =>
    }
  }

  private def checkFullyPushedFilterAttrsAreTopLevel(): Unit = {
    declaredFullyPushedRuntimeFilterAttrs.find(_.fieldNames.length > 1).foreach { ref =>
      throw QueryCompilationErrors.nestedDataSourceFullyPushedRuntimeFilterAttributeError(
        attribute = ref.fieldNames,
        scanClass = scan.getClass.getName,
        relationOutput = fromAttributes(output))
    }
  }

  private def checkFullyPushedFilterAttrsAreFilterable(): Unit = {
    declaredFullyPushedRuntimeFilterAttrs.find { fullyPushedRef =>
      !declaredRuntimeFilterAttrs.exists { filterRef =>
        fullyPushedRef.fieldNames.length == filterRef.fieldNames.length &&
          fullyPushedRef.fieldNames.lazyZip(filterRef.fieldNames).forall(conf.resolver)
      }
    }.foreach { ref =>
      throw QueryCompilationErrors.fullyPushedDataSourceRuntimeFilterAttributeNotFilterableError(
        attribute = ref.fieldNames,
        scanClass = scan.getClass.getName,
        relationOutput = fromAttributes(output))
    }
  }

  override def doCanonicalize(): DataSourceV2ScanRelation = {
    // Keep the link between a scan output and its source ordinal: an equal-looking STRING at
    // another ordinal can have a different normalization. Append scan-only outputs (e.g. pushed
    // aggregates) so their fresh IDs are normalized too. AttributeSeq uses the first match.
    val attributes = AttributeSeq(relation.output ++ output)
    this.copy(
      relation = relation.canonicalized.asInstanceOf[DataSourceV2Relation],
      output = output.map(QueryPlan.normalizeExpressions(_, attributes)),
      // keyGroupedPartitioning may reference columns pruned out of `output`, which is kept as long
      // as any key survives. A pruned key carries no information for plan comparison, since the
      // physical outputPartitioning projects it away, so drop it before normalizing; otherwise the
      // dangling attribute's exprId would keep otherwise-equivalent scans unequal and defeat
      // subplan merging.
      keyGroupedPartitioning = keyGroupedPartitioning.map(
        _.filter(_.references.subsetOf(outputSet))
          .map(QueryPlan.normalizeExpressions(_, attributes))
      ),
      // ordering may likewise reference columns pruned out of `output`. Ordering is prefix-based,
      // so keep only the leading run of sort orders that reference output columns and drop the rest
      // before normalizing, for the same reason as keyGroupedPartitioning above.
      ordering = ordering.map(
        _.takeWhile(_.references.subsetOf(outputSet))
          .map(o => o.copy(child = QueryPlan.normalizeExpressions(o.child, attributes)))
      ),
      // pushedFilters may reference columns pruned out of `output` (see the field doc), so they are
      // normalized against the relation's full output. InferredFilter.canonicalized drops the
      // originals, leaving only inferred predicates that reference the pruned output.
      pushedFilters = pushedFilters.map(QueryPlan.normalizeExpressions(_, attributes)),
      inferredFilters = inferredFilters.map(QueryPlan.normalizeExpressions(_, attributes))
    )
  }
}

/**
 * A specialization of [[DataSourceV2RelationBase]] that supports streaming scan.
 * It will be transformed to [[StreamingDataSourceV2ScanRelation]] during the planning phase of
 * [[MicrobatchExecution]].
 */
case class StreamingDataSourceV2Relation(
    table: Table,
    override val output: Seq[AttributeReference],
    catalog: Option[CatalogPlugin],
    identifier: Option[Identifier],
    options: CaseInsensitiveStringMap,
    metadataPath: String,
    realTimeModeDuration: Option[Long] = None,
    sourceIdentifyingName: StreamingSourceIdentifyingName = Unassigned)
  extends DataSourceV2RelationBase(table, output, catalog, identifier, options) {

  override def isStreaming: Boolean = true

  override def newInstance(): StreamingDataSourceV2Relation = {
    copy(output = output.map(_.newInstance()))
  }
}
/**
 * A specialization of [[DataSourceV2ScanRelation]] with the streaming bit set to true, as well
 * as start and end offsets for Microbatch processing.
 *
 * @param output the columns of the source that the query references, which the plan of each
 *               micro-batch is optimized with
 * @param scanOutput the columns of `output` that the scan reads, in the order of its read schema,
 *                   unless these are all the columns of `output` in their order. The readers of
 *                   the stream return these columns, so a planner must build the scan node from
 *                   them rather than from `output`, and check that the plan reads no other column
 *                   of `output`, as `DataSourceV2Strategy` does.
 * @param pushedFilters the filters that the scan builder got, over `output`, which the scan may
 *                      apply in any form. The plan of each micro-batch must apply them to all the
 *                      rows of the relation too, so that the scan cannot drop a row that the plan
 *                      keeps, which `StreamingV2ScanPushDown.checkPushedFilters` checks.
 */
case class StreamingDataSourceV2ScanRelation(
    relation: StreamingDataSourceV2Relation,
    scan: Scan,
    output: Seq[AttributeReference],
    stream: SparkDataStream,
    startOffset: Option[Offset] = None,
    endOffset: Option[Offset] = None,
    scanOutput: Option[Seq[AttributeReference]] = None,
    pushedFilters: Seq[Expression] = Nil)
  extends LeafNode with MultiInstanceRelation with NamedRelation  {

  val (catalog, identifier) = (relation.catalog, relation.identifier)

  override def name: String = relation.table.name()

  override def simpleString(maxFields: Int): String = {
    val scanned = scanOutput.map { columns =>
      s", ScanOutput: ${truncatedString(columns, "[", ", ", "]", maxFields)}"
    }
    // The filters that the scan builder was given, which the plan of each micro-batch applies
    // after the scan too. Unlike the PushedFilters of a batch scan, these are not the filters that
    // the builder took.
    val filters = if (pushedFilters.nonEmpty) {
      s", FiltersOfScanBuilder: ${truncatedString(pushedFilters, "[", ", ", "]", maxFields)}"
    } else {
      ""
    }
    statePrefix + "StreamingDataSourceV2ScanRelation" +
      s"${truncatedString(output, "[", ", ", "]", maxFields)} $name" + scanned.getOrElse("") +
      filters
  }

  // The default canonicalization renumbers the attributes of `output` and `scanOutput`, but not
  // those inside `pushedFilters`, which are over `output`: they are normalized against `output`,
  // so that two copies of the same scan, such as the relation and its `newInstance()`, have the
  // same result.
  override def doCanonicalize(): StreamingDataSourceV2ScanRelation = {
    super.doCanonicalize().asInstanceOf[StreamingDataSourceV2ScanRelation]
      .copy(pushedFilters = pushedFilters.map(QueryPlan.normalizeExpressions(_, output)))
  }

  override def isStreaming: Boolean = true

  override def newInstance(): LogicalPlan = {
    val newOutput = output.map(_.newInstance())
    val newAttributes = AttributeMap(output.zip(newOutput))
    copy(
      output = newOutput,
      scanOutput = scanOutput.map(_.map(newAttributes)),
      pushedFilters = pushedFilters.map(_.transform {
        case a: AttributeReference => a.withExprId(newAttributes.getOrElse(a, a).exprId)
      }))
  }

  override def computeStats(): Statistics = scan match {
    case r: SupportsReportStatistics =>
      val statistics = r.estimateStatistics()
      DataSourceV2Relation.transformV2Stats(statistics, conf.defaultSizeInBytes, output)
    case _ =>
      Statistics(sizeInBytes = conf.defaultSizeInBytes)
  }

  private val stringArgsVal: Seq[Any] = {
    val qualifiedTableName = (catalog, identifier) match {
      case (Some(cat), Some(ident)) => Some(s"${cat.name()}.${ident.toString}")
      case _ => None
    }

    Seq(output, qualifiedTableName, scan, stream, startOffset, endOffset, scanOutput,
      pushedFilters)
  }

  override protected def stringArgs: Iterator[Any] = stringArgsVal.iterator
}

object ExtractV2Table {
  def unapply(relation: DataSourceV2Relation): Option[Table] = Some(relation.table)
}

object ExtractV2CatalogAndIdentifier {
  def unapply(relation: DataSourceV2Relation): Option[(TableCatalog, Identifier)] = {
    relation match {
      case DataSourceV2Relation(_, _, Some(catalog), Some(identifier), _, _) =>
        Some((catalog.asTableCatalog, identifier))
      case _ =>
        None
    }
  }
}

object ExtractV2Scan {
  def unapply(scanRelation: DataSourceV2ScanRelation): Option[Scan] =
    Some(scanRelation.scan)
}

object ExtractV2ScanInfo {
  def unapply(scanRelation: DataSourceV2ScanRelation)
      : Option[(DataSourceV2Relation, Scan, Seq[AttributeReference])] =
    Some((scanRelation.relation, scanRelation.scan, scanRelation.output))
}

object DataSourceV2Relation {

  private val EMPTY_V2_COLUMN_STATS =
    Collections.emptyMap[NamedReference, ColumnStatistics]()

  def apply(
      table: Table,
      output: Seq[AttributeReference],
      catalog: Option[CatalogPlugin],
      identifier: Option[Identifier],
      options: CaseInsensitiveStringMap,
      timeTravelSpec: Option[TimeTravelSpec] = None): DataSourceV2Relation =
    new DataSourceV2Relation(table, output, catalog, identifier, options, timeTravelSpec)

  // Preserve the six-field extractor without dropping the scan's read mode from plan equality.
  def unapply(relation: DataSourceV2Relation): Option[(
      Table, Seq[AttributeReference], Option[CatalogPlugin], Option[Identifier],
      CaseInsensitiveStringMap, Option[TimeTravelSpec])] = Option(relation).map { r =>
    (r.table, r.output, r.catalog, r.identifier, r.options, r.timeTravelSpec)
  }

  def create(
      table: Table,
      catalog: Option[CatalogPlugin],
      identifier: Option[Identifier],
      options: CaseInsensitiveStringMap,
      timeTravelSpec: Option[TimeTravelSpec] = None): DataSourceV2Relation = {
    val policy = CharVarcharReadPolicy.fromConf(SQLConf.get)
    val output = outputAttributes(table, policy)
    DataSourceV2Relation(table, output, catalog, identifier, options, timeTravelSpec, None)(policy)
  }

  /**
   * Like [[create]], but takes the column types from `columnTypes`, a load of the same table
   * under the CHAR/VARCHAR typing of this read, while the relation reads `table`. A table may type
   * its columns by the session that loaded it (e.g. JDBC), so a read under other CHAR/VARCHAR
   * typing than the one `table` was loaded under types its columns as a fresh read does.
   */
  private[sql] def createTypedAs(
      table: Table,
      columnTypes: Table,
      catalog: Option[CatalogPlugin],
      identifier: Option[Identifier],
      options: CaseInsensitiveStringMap,
      timeTravelSpec: Option[TimeTravelSpec]): DataSourceV2Relation = {
    val policy = CharVarcharReadPolicy.fromConf(SQLConf.get)
    val output = outputAttributes(table, policy, Some(columnTypes))
    DataSourceV2Relation(table, output, catalog, identifier, options, timeTravelSpec, None)(policy)
  }

  /**
   * Resolve a fresh read of a cached table, as opposed to a reference to an analyzed read.
   * `columnTypes`, when given, is a load of the same table under the configs of this read, whose
   * column types the read takes when it does not keep the cached output, as [[createTypedAs]]
   * does.
   */
  private[sql] def newInstanceForRead(
      r: DataSourceV2Relation,
      columnTypes: Option[Table] = None): DataSourceV2Relation = {
    val policy = CharVarcharReadPolicy.fromConf(SQLConf.get)
    if (policy.inScan || r.readPolicy.inScan ||
        policy.firstClassTypes != r.readPolicy.firstClassTypes) {
      // Scan-owned reads may restore bounds and collation from metadata. Start from the table
      // when entering or leaving that representation, and when the cached relation types
      // CHAR/VARCHAR otherwise than this read, with the column types of a fresh read.
      val output = outputAttributes(r.table, policy, columnTypes)
      DataSourceV2Relation(r.table, output, r.catalog, r.identifier, r.options, r.timeTravelSpec,
        None)(policy)
    } else {
      // Keep the cached input, which types CHAR/VARCHAR as this read does. The read projection
      // above it takes its read mode and nested NOT NULL handling from the current settings.
      if (policy == r.readPolicy) r.newInstance() else {
        DataSourceV2Relation(r.table, r.output.map(_.newInstance()), r.catalog, r.identifier,
          r.options, r.timeTravelSpec, None)(policy)
      }
    }
  }

  private def outputAttributes(
      table: Table,
      policy: CharVarcharReadPolicy,
      columnTypes: Option[Table] = None): Seq[AttributeReference] = {
    import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
    val columns = table.columns.asSchema
    // The columns of `table`, with the type of each CHAR/VARCHAR column taken from the same column
    // of `columnTypes`. The two are loads of one table state, so they differ at most in the
    // CHAR/VARCHAR typing of the session that loaded them, which under
    // spark.sql.legacy.charVarcharAsString may report a CHAR/VARCHAR column as plain STRING.
    val typedColumns = columnTypes.filterNot(_ eq table).fold(columns) { typedTable =>
      def isCharVarchar(f: StructField): Boolean =
        CharVarcharUtils.hasCharVarchar(f.dataType) ||
          CharVarcharUtils.getRawTypeString(f.metadata).isDefined
      val typed = typedTable.columns.asSchema.filter(isCharVarchar).map(f => f.name -> f).toMap
      StructType(columns.map { field =>
        typed.get(field.name) match {
          case Some(t) if isCharVarchar(field) || field.dataType.isInstanceOf[StringType] =>
            field.copy(dataType = t.dataType, metadata = t.metadata)
          case _ => field
        }
      })
    }
    // Annotate CHAR/VARCHAR columns whether represented as first-class types or STRING.
    // Strip internal metadata that may have leaked onto the table columns, so it does
    // not surface on the relation's output. Column IDs (FIELD_ID_METADATA_KEY) are an exception:
    // although the key is listed in INTERNAL_METADATA_KEYS so that other paths drop it, the
    // column-ID feature deliberately surfaces field IDs on the relation's output, so we keep them.
    val schema = removeInternalMetadata(
      CharVarcharUtils.charVarcharSchema(typedColumns, policy.firstClassTypes,
        restoreDeclaredTypes = policy.inScan),
      keepFieldIds = true)
    toAttributes(schema)
  }

  def create(
      table: Table,
      catalog: Option[CatalogPlugin],
      identifier: Option[Identifier]): DataSourceV2Relation =
    create(table, catalog, identifier, CaseInsensitiveStringMap.empty)

  /**
   * This is used to transform catalog statistics to data source v2 statistics.
   */
  def v1StatsToV2Stats(
      v1Statistics: CatalogStatistics,
      schema: StructType): V2Statistics = {
    val typeMap = schema.fields.map(f => f.name -> f.dataType).toMap
    val colStatsMap: Map[NamedReference, ColumnStatistics] =
      v1Statistics.colStats.flatMap { case (name, stat) =>
        typeMap.get(name).map { dt =>
          FieldReference.column(name) -> v1ColStatToV2ColStat(stat, name, dt)
        }
      }

    val v2SizeInBytes = OptionalLong.of(v1Statistics.sizeInBytes.longValue)
    val v2NumRows = v1Statistics.rowCount
      .map(v => OptionalLong.of(v.longValue)).getOrElse(OptionalLong.empty())
    val v2ColStats = new java.util.HashMap[NamedReference, ColumnStatistics]()
    colStatsMap.foreach { case (k, v) => v2ColStats.put(k, v) }

    new V2Statistics {
      override def sizeInBytes(): OptionalLong = v2SizeInBytes
      override def numRows(): OptionalLong = v2NumRows
      override def columnStats(): java.util.Map[NamedReference, ColumnStatistics] = v2ColStats
    }
  }

  private def v1ColStatToV2ColStat(
      stat: CatalogColumnStat,
      colName: String,
      dataType: DataType): ColumnStatistics = {
    val parsedMin = stat.min.map(
      CatalogColumnStat.fromExternalString(_, colName, dataType, stat.version))
    val parsedMax = stat.max.map(
      CatalogColumnStat.fromExternalString(_, colName, dataType, stat.version))
    val v2DistinctCount =
      stat.distinctCount.map(v => OptionalLong.of(v.longValue)).getOrElse(OptionalLong.empty())
    val v2NullCount =
      stat.nullCount.map(v => OptionalLong.of(v.longValue)).getOrElse(OptionalLong.empty())
    val v2AvgLen = stat.avgLen.map(OptionalLong.of).getOrElse(OptionalLong.empty())
    val v2MaxLen = stat.maxLen.map(OptionalLong.of).getOrElse(OptionalLong.empty())
    val v2Histogram: Optional[V2Histogram] = stat.histogram match {
      case Some(h) =>
        val v2Bins: Array[V2HistogramBin] = h.bins.map { bin =>
          new V2HistogramBin {
            override def lo(): Double = bin.lo
            override def hi(): Double = bin.hi
            override def ndv(): Long = bin.ndv
          }
        }
        Optional.of(new V2Histogram {
          override def height(): Double = h.height
          override def bins(): Array[V2HistogramBin] = v2Bins
        })
      case None => Optional.empty()
    }
    new ColumnStatistics {
      override def distinctCount(): OptionalLong = v2DistinctCount
      override def min(): Optional[Object] = Optional.ofNullable(
        parsedMin.map(_.asInstanceOf[Object]).orNull)
      override def max(): Optional[Object] = Optional.ofNullable(
        parsedMax.map(_.asInstanceOf[Object]).orNull)
      override def nullCount(): OptionalLong = v2NullCount
      override def avgLen(): OptionalLong = v2AvgLen
      override def maxLen(): OptionalLong = v2MaxLen
      override def histogram(): Optional[V2Histogram] = v2Histogram
    }
  }

  /**
   * This is used to transform data source v2 statistics to logical.Statistics.
   */
  def transformV2Stats(
      v2Statistics: V2Statistics,
      defaultSizeInBytes: Long,
      output: Seq[Attribute] = Seq.empty): Statistics = {
    val numRows: Option[BigInt] = if (v2Statistics.numRows().isPresent) {
      Some(v2Statistics.numRows().getAsLong)
    } else {
      None
    }

    var colStats: Seq[(Attribute, ColumnStat)] = Seq.empty[(Attribute, ColumnStat)]
    val resolver = SQLConf.get.resolver
    // columnStats() may be null even when numRows/sizeInBytes are present, so normalize it to an
    // empty map before conversion to avoid an NPE.
    val v2ColumnStats = Option(v2Statistics.columnStats()).getOrElse(EMPTY_V2_COLUMN_STATS)
    if (!v2ColumnStats.isEmpty) {
      val keys = v2ColumnStats.keySet()
      val outputAttrs = AttributeSeq.fromNormalOutput(output)
      var keyed = Seq.empty[(Attribute, String, ColumnStat)]
      keys.forEach(key => {
        val colStat = v2ColumnStats.get(key)
        val distinct: Option[BigInt] =
          if (colStat.distinctCount().isPresent) Some(colStat.distinctCount().getAsLong) else None
        val min: Option[Any] = if (colStat.min().isPresent) Some(colStat.min().get) else None
        val max: Option[Any] = if (colStat.max().isPresent) Some(colStat.max().get) else None
        val nullCount: Option[BigInt] =
          if (colStat.nullCount().isPresent) Some(colStat.nullCount().getAsLong) else None
        val avgLen: Option[Long] =
          if (colStat.avgLen().isPresent) Some(colStat.avgLen().getAsLong) else None
        val maxLen: Option[Long] =
          if (colStat.maxLen().isPresent) Some(colStat.maxLen().getAsLong) else None
        val histogram = if (colStat.histogram().isPresent) {
          val v2Histogram = colStat.histogram().get()
          val bins = v2Histogram.bins()
          Some(Histogram(v2Histogram.height(),
            bins.map(bin => HistogramBin(bin.lo, bin.hi, bin.ndv))))
        } else {
          None
        }

        val catalystColStat = ColumnStat(distinct, min, max, nullCount, avgLen, maxLen, histogram)

        // Catalyst column statistics only support top-level attributes. Prefer a unique exact name
        // when the configured resolver matches multiple output attributes.
        val fieldNames = key.fieldNames
        if (fieldNames.length == 1) {
          val fieldName = fieldNames.head
          val exprIds = outputAttrs
            .getCandidatesForResolution(Seq(fieldName), resolver)._1
            .map(_.exprId).toSet
          output.filter(attr => exprIds.contains(attr.exprId)) match {
            case Seq(single) => keyed = keyed :+ ((single, fieldName, catalystColStat))
            case multiple => multiple.filter(_.name == fieldName) match {
              case Seq(exact) => keyed = keyed :+ ((exact, fieldName, catalystColStat))
              case _ =>
            }
          }
        }
      })
      // Several keys can resolve to one attribute (e.g. "id" and "ID" when case-insensitive); keep
      // a unique match, preferring an exact-name key, so the result is deterministic.
      colStats = keyed.groupBy(_._1.exprId).values.toSeq.flatMap {
        case Seq((attribute, _, stat)) => Some(attribute -> stat)
        case many => many.filter { case (attr, fieldName, _) => fieldName == attr.name } match {
          case Seq((attribute, _, stat)) => Some(attribute -> stat)
          case _ => None
        }
      }
    }
    val attributeStats = AttributeMap(colStats)
    // Prefer the source-reported size. Otherwise infer a projection-aware size from the row count
    // (numRows * outputRowSize via getOutputSize). Fall back to the default size when neither is
    // available.
    val sizeInBytes = if (v2Statistics.sizeInBytes().isPresent) {
      BigInt(v2Statistics.sizeInBytes().getAsLong)
    } else if (numRows.isDefined) {
      EstimationUtils.getOutputSize(output, numRows.get, attributeStats)
    } else {
      BigInt(defaultSizeInBytes)
    }
    Statistics(
      sizeInBytes = sizeInBytes,
      rowCount = numRows,
      attributeStats = attributeStats)
  }
}
