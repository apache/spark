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

import scala.collection.mutable

import org.apache.hadoop.fs.Path

import org.apache.spark.{SparkException, SparkIllegalArgumentException}
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.EXPR
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{NamedRelation, ResolvedIdentifier, ResolvedNamespace, ResolvedPartitionSpec, ResolvedPersistentView, ResolvedTable, ResolvedTempView}
import org.apache.spark.sql.catalyst.catalog.CatalogUtils
import org.apache.spark.sql.catalyst.expressions
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Attribute, AttributeReference, AttributeSet, BloomFilterMightContain, Cast, DynamicPruning, DynamicPruningExpression, DynamicPruningSubquery, Expression, ExprUtils, GetStructField, InSet, InSubquery, NamedExpression, Not, Or, PredicateHelper, SubqueryExpression}
import org.apache.spark.sql.catalyst.expressions.Literal.TrueLiteral
import org.apache.spark.sql.catalyst.optimizer.{PerPartitionRuntimeFilterSubquery, UnwrapCastInBinaryComparison}
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.trees.TreePattern.SCALAR_SUBQUERY
import org.apache.spark.sql.catalyst.types.DataTypeUtils.toAttributes
import org.apache.spark.sql.catalyst.util.{quoteIfNeeded, toPrettySQL, CharVarcharReadMode, CharVarcharReadNormalization, CharVarcharUtils, GeneratedColumn, IdentityColumn, MetadataColumnHelper, ResolveDefaultColumns, ResolveTableConstraints, V2ExpressionBuilder, WriteDistributionAndOrdering}
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.connector.catalog.{CatalogV2Util, Dependency, DependencyList, Identifier, StagingTableCatalog, SupportsDeleteV2, SupportsNamespaces, SupportsPartitionManagement, SupportsWrite, TableCapability, TableCatalog, TableSummary, TruncatableTable, V1Table, V1View, ViewCatalog}
import org.apache.spark.sql.connector.catalog.TableChange
import org.apache.spark.sql.connector.catalog.index.SupportsIndex
import org.apache.spark.sql.connector.expressions.{FieldReference, LiteralValue}
import org.apache.spark.sql.connector.expressions.filter.{AlwaysFalse, And => V2And, Not => V2Not, Or => V2Or, Predicate}
import org.apache.spark.sql.connector.read.LocalScan
import org.apache.spark.sql.connector.read.streaming.{ContinuousStream, MicroBatchStream, SupportsRealTimeMode}
import org.apache.spark.sql.connector.write.{RowLevelOperationTable, V1Write, Write}
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.execution.{FilterExec, InSubqueryExec, LocalTableScanExec, ProjectExec, RowDataSourceScanExec, ScalarSubquery => ExecScalarSubquery, SparkPlan, SparkStrategy => Strategy}
import org.apache.spark.sql.execution.command.{CommandUtils, MetricViewHelper}
import org.apache.spark.sql.execution.datasources.{DataSourceStrategy, LogicalRelationWithTable, PushableColumnAndNestedColumn, StorageFilterPlanning}
import org.apache.spark.sql.execution.streaming.continuous.{WriteToContinuousDataSource, WriteToContinuousDataSourceExec}
import org.apache.spark.sql.execution.streaming.runtime.StreamingV2ScanPushDown
import org.apache.spark.sql.execution.streaming.runtime.StreamingV2ScanPushDown.ScanOfStream
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.StaticSQLConf.WAREHOUSE_PATH
import org.apache.spark.sql.internal.connector.SupportsRuntimeCatalystFiltering
import org.apache.spark.sql.metricview.logical.CreateMetricView
import org.apache.spark.sql.sources.{BaseRelation, TableScan}
import org.apache.spark.sql.types.{DataType, StructType}
import org.apache.spark.storage.StorageLevel
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.SparkStringUtils

class DataSourceV2Strategy(session: SparkSession) extends Strategy with PredicateHelper {

  import DataSourceV2Implicits._
  import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._

  private def cacheManager = session.sharedState.cacheManager

  private def hadoopConf = session.sessionState.newHadoopConf()

  // recaches all cache entries without time travel for the given table
  // after a write operation that moves the state of the table forward (e.g. append, overwrite)
  // this method accounts for V2 tables loaded via TableProvider (no catalog/identifier)
  private def refreshCache(r: DataSourceV2Relation)(): Unit = r match {
    case ExtractV2CatalogAndIdentifier(catalog, ident) =>
      val nameParts = ident.toQualifiedNameParts(catalog)
      cacheManager.recacheTableOrView(session, nameParts, includeTimeTravel = false)
    case _ =>
      cacheManager.recacheByPlan(session, r)
  }

  private def recacheTable(r: ResolvedTable, includeTimeTravel: Boolean)(): Unit = {
    val nameParts = r.identifier.toQualifiedNameParts(r.catalog)
    cacheManager.recacheTableOrView(session, nameParts, includeTimeTravel)
  }

  // Invalidates the cache associated with the given table. If the invalidated cache matches the
  // given table, the cache's storage level is returned.
  private def invalidateTableCache(r: ResolvedTable)(): Option[StorageLevel] = {
    val v2Relation = DataSourceV2Relation.create(r.table, Some(r.catalog), Some(r.identifier))
    val cache = cacheManager.lookupCachedData(session, v2Relation)
    invalidateCache(r.catalog, r.identifier)
    if (cache.isDefined) {
      val cacheLevel = cache.get.cachedRepresentation.cacheBuilder.storageLevel
      Some(cacheLevel)
    } else {
      None
    }
  }

  private def invalidateCache(catalog: TableCatalog, ident: Identifier): Unit = {
    val nameParts = ident.toQualifiedNameParts(catalog)
    cacheManager.uncacheTableOrView(session, nameParts, cascade = true)
  }

  private def makeQualifiedDBObjectPath(location: String): String = {
    CatalogUtils.makeQualifiedDBObjectPath(session.sharedState.conf.get(WAREHOUSE_PATH),
      location, session.sharedState.hadoopConf)
  }

  // Strategy cases that target v2 views read `ResolvedPersistentView.info` directly. For
  // session-catalog (v1) views the payload is a `V1View` wrapping the original
  // `CatalogTable`; v2 catalogs supply a regular `View` from the catalog.
  // `ResolveSessionCatalog` rewrites session-catalog views to v1 commands before this strategy
  // fires, so v2 cases that don't expect a `V1View` won't see one.

  private def qualifyLocInTableSpec(tableSpec: TableSpec): TableSpec = {
    val newLoc = tableSpec.location.map { loc =>
      val locationUri = CatalogUtils.stringToURI(loc)
      val qualified = if (locationUri.isAbsolute) {
        locationUri
      } else if (new Path(locationUri).isAbsolute) {
        CatalogUtils.makeQualifiedPath(locationUri, hadoopConf)
      } else {
        // Leave it to the catalog implementation to qualify relative paths.
        locationUri
      }
      CatalogUtils.URIToString(qualified)
    }
    tableSpec.withNewLocation(newLoc)
  }

  /**
   * The conjuncts of `filters` offered to the scan as storage filters, see
   * `SupportsStorageFilters` and `StorageFilterPlanning.offeredConjuncts`. Only runtime blooms for
   * now, as on the file-source side. The columns left to skip are the data columns, as there, so a
   * scan that reads only the key and metadata columns is offered none.
   */
  private def storageFiltersFor(
      relation: DataSourceV2ScanRelation,
      filters: Seq[Expression]): Seq[Expression] = {
    if (!session.sessionState.conf.v2StorageFilterPushdownEnabled) return Nil
    // A scan that took a pushed limit, offset, top-N or sample, or an aggregate or join, would have
    // its readers filter ahead of it.
    if (!relation.onlyRowWisePushdowns) return Nil
    // Before the declared columns are matched, since most scans get no runtime bloom.
    if (!filters.exists(_.isInstanceOf[BloomFilterMightContain])) return Nil
    if (relation.storageFilterAttrs.isEmpty) return Nil
    // By name, since a variant-extraction scan's output has fresh exprIds. No data column shares
    // its name with a metadata column, see `metadataOutputWithOutConflicts`.
    val resolver = session.sessionState.conf.resolver
    val metadataNames = relation.relation.output.filter(_.isMetadataCol).map(_.name)
    val dataColumns = relation.output.filterNot(a => metadataNames.exists(resolver(_, a.name)))
    StorageFilterPlanning.offeredConjuncts(filters, relation.storageFilterAttrs,
      AttributeSet(dataColumns), _.isInstanceOf[BloomFilterMightContain])
  }

  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case PhysicalOperation(project, filters, ExtractV2ScanInfo(
      v2Relation, V1ScanWrapper(scan, pushed, pushedDownOperators), output)) =>
      val v1Relation = scan.toV1TableScan[BaseRelation with TableScan](session.sqlContext)
      val readSchema = scan.readSchema()
      if (v1Relation.schema != readSchema) {
        throw QueryExecutionErrors.fallbackV1RelationReportsInconsistentSchemaError(
          readSchema, v1Relation.schema)
      }
      val rdd = v1Relation.buildScan()
      val normalization = DataSourceV2Strategy.readModeNormalization(
        v2Relation, output, DataSourceV2Strategy.readColumns(project, filters))
      val encoderOutput = if (!v1Relation.needConversion ||
          (!CharVarcharUtils.hasCharVarchar(readSchema) &&
            !output.exists(a => CharVarcharUtils.hasCharVarchar(a.dataType)))) {
        output
      } else if (output.length == v2Relation.output.length &&
          output.lazyZip(v2Relation.output).forall(_ eq _)) {
        // Without column pruning the V1 encoder used the relation's own attributes, even if
        // the connector reported STRING. Pruning builds new attributes with the same exprIds.
        output
      } else {
        // A pruned scan used the connector's read schema before bounded types were restored.
        toAttributes(CharVarcharUtils.charVarcharSchema(
          readSchema, v2Relation.readPolicy.firstClassTypes))
      }
      val rowOutput = if (v1Relation.needConversion &&
          v2Relation.charVarcharReadMode.contains(CharVarcharReadMode.Check) &&
          encoderOutput.exists(a => CharVarcharUtils.hasCharVarchar(a.dataType))) {
        // Include columns returned but not requested. Their matching checks belong to the scan
        // too: neither the encoder nor the scan should check a column the query does not read.
        val checks = CharVarcharReadNormalization.fromScanOutput(
          CharVarcharReadMode.Check, output, v2Relation.output)
        checks.fold(encoderOutput)(_.externalRowEncoderOutput(encoderOutput))
      } else {
        encoderOutput
      }
      def encodeRows(): RDD[InternalRow] = DataSourceStrategy.toCatalystRDD(
        v1Relation, rowOutput, rdd)
      val catalystRDD = if (v1Relation.needConversion && !SQLConf.get.charVarcharFirstClassTypes &&
          rowOutput.exists(a => CharVarcharUtils.hasCharVarchar(a.dataType))) {
        // The analyzed CHAR encoder still pads external Rows if first-class types were disabled
        // before planning. Enable it only while constructing this encoder, not in the session.
        val encoderConf = SQLConf.get.clone()
        encoderConf.setConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO, true)
        SQLConf.withExistingConf(encoderConf)(encodeRows())
      } else {
        encodeRows()
      }
      val preNormalizationFilters = DataSourceV2Strategy.preNormalizationFilters(
        normalization, output, filters)

      val catalogName = v2Relation.catalog.map(_.name())
      val tableIdentifier = v2Relation.identifier.flatMap(_.asTableIdentifierOpt(catalogName))

      val dsScan = RowDataSourceScanExec(
        output,
        output.toStructType,
        Set.empty,
        pushed.toSet,
        pushedDownOperators,
        catalystRDD,
        v1Relation,
        None,
        tableIdentifier,
        normalization,
        preNormalizationFilters)
      DataSourceV2Strategy.withProjectAndFilter(
        project, filters, dsScan, needsUnsafeConversion = false,
        operationRead = v2Relation.table.isInstanceOf[RowLevelOperationTable]) :: Nil

    case PhysicalOperation(project, filters,
        ExtractV2ScanInfo(v2Relation, scan: LocalScan, output)) =>
      val normalization = DataSourceV2Strategy.readModeNormalization(
        v2Relation, output, DataSourceV2Strategy.readColumns(project, filters))
      val localScanExec = LocalTableScanExec(output, scan.rows().toImmutableArraySeq, None,
        normalization = normalization, preNormalizationFilters =
          DataSourceV2Strategy.preNormalizationFilters(normalization, output, filters))
      DataSourceV2Strategy.withProjectAndFilter(
        project, filters, localScanExec, needsUnsafeConversion = false,
        operationRead = v2Relation.table.isInstanceOf[RowLevelOperationTable]) :: Nil

    case PhysicalOperation(project, filters, relation: DataSourceV2ScanRelation) =>
      // projection and filters were already pushed down in the optimizer.
      // this uses PhysicalOperation to get the projection and ensure that if the batch scan does
      // not support columnar, a projection is added to convert the rows to UnsafeRow.
      // A per-partition bloom filter is not planned as a filter above the scan. The scan applies
      // it, see below.
      // The scan normalizes the CHAR/VARCHAR values it returns, if its relation records a read
      // mode, see CharVarcharReadNormalization. The filters, bloom filters, key layout and
      // reported ordering of the scan work on the raw values, so none of them over a normalized
      // column is planned into the scan. A filter over such a column stays above the scan, or the
      // join above the scan implies it.
      // A column that nothing above the scan reads is left as it is, as the projection leaves it.
      // RowLevelOperationRuntimeGroupFiltering collects raw group keys for the connector. Unlike
      // a pruning filter inferred from a join, it neither needs nor compares normalized values.
      val operationRead = relation.relation.table.isInstanceOf[RowLevelOperationTable]
      def rawGroupFilter(f: Expression): Boolean = f match {
        case DynamicPruningExpression(_: InSubquery) => operationRead
        case _ => false
      }
      val normalization = relation.relation.charVarcharReadMode.flatMap { mode =>
        val readColumns =
          DataSourceV2Strategy.readColumns(project, filters.filterNot(rawGroupFilter))
        CharVarcharReadNormalization.fromScanOutput(mode, relation.output, relation.relation.output,
          readColumns.contains)
      }
      val normalizedAttrs = AttributeSet(
        CharVarcharReadNormalization.normalizedAttributes(normalization, relation.output))
      def onNormalized(expr: Expression): Boolean =
        expr.references.intersect(normalizedAttrs).nonEmpty

      val placeholders = filters.collect { case p: PerPartitionRuntimeFilterSubquery => p }
      val scanFilters = filters.filterNot(_.isInstanceOf[PerPartitionRuntimeFilterSubquery])
      val (dynamicFilters, postScanFilters) = scanFilters.partition {
        case _: DynamicPruning => true
        case _ => false
      }

      // Static pushdown keeps a normalizing relation's condition in order, even if column
      // pruning later removes its CHAR/VARCHAR columns. Runtime pruning must not skip an
      // earlier error or stateful predicate, or drop a NULL before a later predicate can raise.
      // A lone conjunct needs no reordering. Otherwise, check the per-row expressions: an
      // uncorrelated scalar subquery has already produced a constant when pruning runs.
      lazy val canSeparateScalarFilters = relation.relation.charVarcharReadMode.isEmpty ||
        postScanFilters.size == 1 || postScanFilters.forall { f =>
          !onNormalized(f) && ExprUtils.canEvaluateUnconditionally(
            f.transformWithPruning(_.containsPattern(SCALAR_SUBQUERY)) {
              case s: expressions.ScalarSubquery if !s.isCorrelated =>
                expressions.Literal.create(null, s.dataType)
            })
        }

      // Extract scalar subquery filters on runtime-filterable columns for runtime pushdown. These
      // filters stay in postScanFilters for correctness (FilterExec above scan), but are also
      // routed into runtimeFilters so BatchScanExec can use them for partition pruning via
      // SupportsRuntimeV2Filtering.filter(), or pass them as Catalyst expressions to
      // SupportsRuntimeCatalystFiltering.planInputPartitionsWithRuntimeFilters, as the built-in
      // file scans do. The exceptions are filters that only reference attributes the scan fully
      // evaluates, which are dropped from postScanFilters below.
      // Non-deterministic filters are not routed: they would be pushed to the source for
      // pruning while the FilterExec above the scan re-evaluates them, so the two evaluations
      // may disagree and rows the source pruned away could not be recovered. This is the
      // runtime counterpart of the pushFilters guard in PushDownUtils (SPARK-58207).
      // Nothing is routed for a read of a group-based row-level operation either. The operation
      // replaces the groups its scan returns, and its reads share that scan, so a filter of one
      // read must not prune it: the negated condition that selects the rows to copy over would
      // drop the groups where every row matches. The group filter of
      // RowLevelOperationRuntimeGroupFiltering prunes it instead, since it keeps every group that
      // has a matching row. A built-in file scan gets no group filter, so no runtime filter prunes
      // its read.
      val groupBasedRead = relation.isGroupBasedRead
      val scalarSubqueryFilters = if (relation.runtimeFilterAttrs.nonEmpty && !groupBasedRead) {
        postScanFilters.filter { f =>
          f.deterministic &&
            f.containsPattern(SCALAR_SUBQUERY) &&
            f.references.nonEmpty &&
            f.references.subsetOf(relation.runtimeFilterAttrs) &&
            !onNormalized(f) && canSeparateScalarFilters
        }
      } else {
        Seq.empty
      }
      // Screen with the same test pushdown applies, or a filter dropped here and rejected there
      // would be evaluated nowhere.
      val fullyPushedRuntimeFilters = scalarSubqueryFilters.filter(
        PushDownUtils.isFullyPushedRuntimeFilter(_, relation.fullyPushedRuntimeFilterAttrs))
      // dynamicFilters need no such check: a DynamicPruningSubquery over a non-deterministic
      // filtering plan is itself non-deterministic, so CleanupDynamicPruningFilters has already
      // rewritten it to TrueLiteral by the time we get here.
      // A Catalyst runtime-filtering scan only applies a filter over attributes it declared, so a
      // DPP filter over any other column is dropped here rather than planned for nothing. One
      // PartitionPruning inserted over a union lands in every branch, including one that cannot
      // use it; the join it was derived from still applies it.
      val usableDynamicFilters = relation.scan match {
        case _: SupportsRuntimeCatalystFiltering =>
          dynamicFilters.filter(_.references.subsetOf(relation.runtimeFilterAttrs))
        case _ => dynamicFilters
      }
      // A group-based read keeps only the group filter, for the reason above. PartitionPruning
      // plans a DynamicPruningSubquery from the join of one read, so it is a filter of one read
      // too. With an IN subquery it lands on the read of the updated rows of an UPDATE. With a
      // NOT EXISTS subquery the negated condition becomes a semi join, so it lands on the read
      // of the rows to copy over.
      val runtimeFilters = (if (groupBasedRead) {
        usableDynamicFilters.filterNot(_.isInstanceOf[DynamicPruningSubquery])
      } else {
        usableDynamicFilters ++ scalarSubqueryFilters
      }).filter(f => rawGroupFilter(f) || !onNormalized(f))

      // Decide storage-partitioned join here, once, so a rebuild of the planned node (for instance
      // the copy PlanAdaptiveDynamicPruningFilters makes at stage creation) does not read the
      // config again and drop the keyed layout the join was planned with (SPARK-60260).
      val keyGroupedPartitioning = relation.keyGroupedPartitioning
        .filter(_ => session.sessionState.conf.v2BucketingEnabled)
        .filterNot(_.exists(onNormalized))

      // Whether the scan gets the checked column does not depend on whether it is columnar. Asking
      // that can plan the scan's partitions, which the node built afterwards would plan again. A
      // row-based scan gets a Project for the UnsafeRow conversion anyway, so dropping the column
      // there copies nothing more.
      val filtersAbove = postScanFilters.diff(fullyPushedRuntimeFilters)
      val storageFilters =
        if (normalization.isDefined) Nil else storageFiltersFor(relation, filtersAbove)
      val checked = StorageFilterPlanning.checkedColumn(
        session.sessionState.conf, storageFilters, relation.output)
      // With a per-partition bloom filter, the scan has the aggregate of the creation side as its
      // child. The join above the scan implies the filter. So one the scan cannot take is dropped,
      // as is a second one.
      val perPartition = if (normalization.isDefined) None else placeholders.iterator.flatMap { p =>
        PerPartitionRuntimeFilterSubquery.aggregateOf(p, relation).map { aggregate =>
          (PerPartitionBloomFilter(PerPartitionRuntimeFilterSubquery.checkOf(p.key, aggregate),
            p.sizing), planLater(aggregate))
        }
      }.nextOption()
      // The order of the raw values is not that of the normalized ones: padding appends spaces, so
      // 'a' sorts before 'a\t' raw but after it padded. The scan reports its order up to the first
      // column it normalizes.
      val ordering = relation.ordering.map(_.takeWhile(!onNormalized(_)))
      // A group-based DELETE counts deleted rows as scanned minus copied. Its reader must
      // return every row in the selected groups, even those the copy filter will reject.
      val preNormalizationFilters = if (relation.isGroupBasedDeleteRead) Nil else {
        DataSourceV2Strategy.preNormalizationFilters(normalization, relation.output, filtersAbove)
      }
      val scanExec = BatchScanExec(relation.output ++ checked, relation.scan, runtimeFilters,
        ordering, relation.relation.table, keyGroupedPartitioning,
        storageFilters, checked.isDefined, perPartition.map(_._1), perPartition.map(_._2),
        normalization, preNormalizationFilters)
      // With the checked column the scan's output differs from `project`, so a Project drops it.
      DataSourceV2Strategy.withProjectAndFilter(project,
        StorageFilterPlanning.skipCheckedRows(filtersAbove, storageFilters, checked),
        scanExec, normalization.isEmpty && !scanExec.supportsColumnar, operationRead) :: Nil

    // StreamingV2ScanPushDown takes what each streaming scan reads with the same match.
    case ScanOfStream(p, f, r: StreamingDataSourceV2ScanRelation)
      if r.startOffset.isDefined && r.endOffset.isDefined =>

      val microBatchStream = r.stream.asInstanceOf[MicroBatchStream]
      val output = DataSourceV2Strategy.streamingScanOutput(r, p, f)
      val scanExec = MicroBatchScanExec(
        output, r.scan, microBatchStream, r.startOffset.get, r.endOffset.get)

      // Add a Project here to make sure we produce unsafe rows.
      DataSourceV2Strategy.withProjectAndFilter(p, f, scanExec, !scanExec.supportsColumnar) :: Nil

    case ScanOfStream(p, f, r: StreamingDataSourceV2ScanRelation)
      if r.startOffset.isDefined && r.endOffset.isEmpty =>

        val scanExec = if (r.relation.realTimeModeDuration.isDefined) {
          if (!r.stream.isInstanceOf[SupportsRealTimeMode]) {
            throw new SparkIllegalArgumentException(
              errorClass = "STREAMING_REAL_TIME_MODE.INPUT_STREAM_NOT_SUPPORTED",
              messageParameters = Map("className" -> r.stream.getClass.getName)
            )
          }
          val microBatchStream = r.stream.asInstanceOf[MicroBatchStream]
          new RealTimeStreamScanExec(
            DataSourceV2Strategy.streamingScanOutput(r, p, f),
            r.scan,
            microBatchStream,
            r.startOffset.get,
            r.relation.realTimeModeDuration.get
          )
        } else {
          val continuousStream = r.stream.asInstanceOf[ContinuousStream]
          val s = ContinuousScanExec(DataSourceV2Strategy.streamingScanOutput(r, p, f), r.scan,
            continuousStream, r.startOffset.get)
          // initialize partitions
          s.inputPartitions
          s
        }

      // Add a Project here to make sure we produce unsafe rows.
      DataSourceV2Strategy.withProjectAndFilter(p, f, scanExec, !scanExec.supportsColumnar) :: Nil

    case WriteToDataSourceV2(relationOpt, writer, query, customMetrics) =>
      val invalidateCacheFunc: () => Unit = () => relationOpt match {
        case Some(r) => session.sharedState.cacheManager.uncacheQuery(session, r, cascade = true)
        case None => ()
      }
      WriteToDataSourceV2Exec(writer, invalidateCacheFunc, planLater(query), customMetrics) :: Nil

    case c @ CreateTable(ResolvedIdentifier(catalog, ident), columns, partitioning,
        tableSpec: TableSpec, ifNotExists, writeDistributionMode, writeOrdering) =>
      val tableCatalog = catalog.asTableCatalog
      ResolveDefaultColumns.validateCatalogForDefaultValue(columns, tableCatalog, ident)
      ResolveTableConstraints.validateCatalogForTableConstraint(
        tableSpec.constraints, tableCatalog, ident)
      val statementType = "CREATE TABLE"
      GeneratedColumn.validateCatalogForGeneratedColumn(columns, tableCatalog, ident)
      IdentityColumn.validateIdentityColumn(c.tableSchema, tableCatalog, ident)
      WriteDistributionAndOrdering.validateCatalogForWriteDistributionAndOrdering(
        tableCatalog, ident, statementType, writeDistributionMode, writeOrdering)

      CreateTableExec(
        catalog.asTableCatalog,
        ident,
        columns.map(_.toV2Column(statementType)).toArray,
        partitioning,
        qualifyLocInTableSpec(tableSpec),
        ifNotExists,
        writeDistributionMode,
        writeOrdering) :: Nil

    case CreateTableAsSelect(ResolvedIdentifier(catalog, ident), parts, query, tableSpec: TableSpec,
        options, ifNotExists, true, writeDistributionMode, writeOrdering) =>
      WriteDistributionAndOrdering.validateCatalogForWriteDistributionAndOrdering(
        catalog.asTableCatalog, ident, "CREATE TABLE AS SELECT",
        writeDistributionMode, writeOrdering)
      catalog match {
        case staging: StagingTableCatalog =>
          AtomicCreateTableAsSelectExec(staging, ident, parts, query,
            qualifyLocInTableSpec(tableSpec), options, ifNotExists,
            writeDistributionMode, writeOrdering) :: Nil
        case _ =>
          CreateTableAsSelectExec(catalog.asTableCatalog, ident, parts, query,
            qualifyLocInTableSpec(tableSpec), options, ifNotExists,
            writeDistributionMode, writeOrdering) :: Nil
      }

    // CREATE TABLE ... LIKE ... for a v2 catalog target.
    // Source is an already-resolved Table object; no extra catalog round-trip is needed.
    // Views are wrapped in V1Table so the exec can extract schema and provider uniformly --
    // session-catalog (v1) views unwrap to their original `CatalogTable`; non-session v2
    // views go through `V1Table.toCatalogTable` to synthesize an equivalent `CatalogTable`
    // from the resolved `View`.
    case CreateTableLike(
        ResolvedIdentifier(catalog, ident), source,
        locationStr, provider, serdeInfo, properties, ifNotExists) =>
      val table = source match {
        case ResolvedTable(_, _, t, _) => t
        case ResolvedPersistentView(_, _, info: V1View) => V1Table(info.v1Table)
        case rpv @ ResolvedPersistentView(viewCatalog, viewIdent, _) =>
          V1Table(V1Table.toCatalogTable(viewCatalog, viewIdent, rpv.info))
        case ResolvedTempView(_, meta) => V1Table(meta)
      }
      val location = locationStr.map { loc =>
        val uri = CatalogUtils.stringToURI(loc)
        if (uri.isAbsolute) uri
        else if (new Path(uri).isAbsolute) CatalogUtils.makeQualifiedPath(uri, hadoopConf)
        else uri
      }
      CreateTableLikeExec(catalog.asTableCatalog, ident, table,
        location, provider, serdeInfo, properties, ifNotExists) :: Nil

    case RefreshTable(r: ResolvedTable) =>
      RefreshTableExec(r.catalog, r.identifier, recacheTable(r, includeTimeTravel = true)) :: Nil

    case c @ ReplaceTable(
        ResolvedIdentifier(catalog, ident), columns, parts, tableSpec: TableSpec, orCreate,
        writeDistributionMode, writeOrdering) =>
      val tableCatalog = catalog.asTableCatalog
      ResolveDefaultColumns.validateCatalogForDefaultValue(columns, tableCatalog, ident)
      ResolveTableConstraints.validateCatalogForTableConstraint(
        tableSpec.constraints, tableCatalog, ident)
      val statementType = "REPLACE TABLE"
      GeneratedColumn.validateCatalogForGeneratedColumn(columns, tableCatalog, ident)
      IdentityColumn.validateIdentityColumn(c.tableSchema, tableCatalog, ident)
      WriteDistributionAndOrdering.validateCatalogForWriteDistributionAndOrdering(
        tableCatalog, ident, statementType, writeDistributionMode, writeOrdering)

      val v2Columns = columns.map(_.toV2Column(statementType)).toArray
      catalog match {
        case staging: StagingTableCatalog =>
          AtomicReplaceTableExec(staging, ident, v2Columns, parts,
            qualifyLocInTableSpec(tableSpec), orCreate = orCreate, invalidateCache,
            writeDistributionMode, writeOrdering) :: Nil
        case _ =>
          ReplaceTableExec(tableCatalog, ident, v2Columns, parts,
            qualifyLocInTableSpec(tableSpec), orCreate = orCreate, invalidateCache,
            writeDistributionMode, writeOrdering) :: Nil
      }

    // CheckViewReferences guarantees the catalog is a ViewCatalog by the time these strategy
    // cases fire (it throws MISSING_CATALOG_ABILITY.VIEWS otherwise).
    case CreateView(ResolvedIdentifier(catalog, ident), userSpecifiedColumns, comment,
        collation, properties, originalText, child, allowExisting, replace, viewSchemaMode,
        _, _, _) =>
      val sqlText = originalText.getOrElse {
        throw QueryCompilationErrors.createPersistedViewFromDatasetAPINotAllowedError()
      }
      CreateV2ViewExec(catalog.asInstanceOf[ViewCatalog], ident, userSpecifiedColumns, comment,
        collation, properties, sqlText, child, allowExisting, replace, viewSchemaMode) :: Nil

    // CREATE VIEW ... WITH METRICS on a non-session v2 catalog. Routes the metric-view path
    // through `CreateV2MetricViewExec`, which extends `V2ViewPreparation` to share the
    // `IF NOT EXISTS` short-circuit, `OR REPLACE`, and cross-type-collision decoding with
    // `CreateV2ViewExec`. Session-catalog dispatch happens earlier in `ResolveSessionCatalog`,
    // which rewrites `CreateMetricView` (the parser's v1/v2-agnostic logical plan) to
    // `CreateMetricViewCommand` for v1 execution.
    case CreateMetricView(
        ResolvedIdentifier(catalog, ident), userSpecifiedColumns, comment, properties,
        originalText, allowExisting, replace) if !CatalogV2Util.isSessionCatalog(catalog) =>
      val viewCatalog = catalog match {
        case vc: ViewCatalog => vc
        case _ => throw QueryCompilationErrors.missingCatalogViewsAbilityError(catalog)
      }
      // Parse + analyze the YAML body here (during planning). This mirrors the v1 path's
      // late analysis in `CreateMetricViewCommand.run` -- the metric-view source plan is not
      // a SQL string, so it can't ride along as a regular `query` `LogicalPlan` field on the
      // logical command the way `CreateView` does. Pass the full multi-part name so v2 metric
      // views with multi-level-namespace targets analyze correctly (`asTableIdentifier` would
      // throw `requiresSinglePartNamespaceError` for namespace arity > 1).
      val nameParts = (catalog.name() +: ident.namespace().toIndexedSeq) :+ ident.name()
      val (analyzed, metricView) = MetricViewHelper.analyzeMetricViewText(
        session, nameParts, originalText)
      val mergedProps = properties ++ metricView.getProperties
      val depParts = MetricViewHelper.collectTableDependencies(analyzed)
      // Always emit a `Some(DependencyList)` for metric views (even when `depParts` is empty,
      // e.g. `SQLSource("SELECT 1 AS x")`): per `DependencyList`'s contract, `null` means
      // "no dependency list was supplied" while an empty list means "supplied but the
      // object has none". Metric-view CREATE always *computes* deps, so the right empty
      // representation is `Some(empty list)`, not `None`.
      val sparkDeps: Array[Dependency] =
        depParts.map(parts => Dependency.table(parts.toArray): Dependency).toArray
      val deps = Some(DependencyList.of(sparkDeps))
      CreateV2MetricViewExec(viewCatalog, ident, userSpecifiedColumns, comment, mergedProps,
        originalText, analyzed, allowExisting, replace, deps) :: Nil

    case AlterViewAs(rpv @ ResolvedPersistentView(catalog, ident, _),
        originalText, query, _, _, _) =>
      AlterV2ViewExec(catalog.asInstanceOf[ViewCatalog], ident, rpv.info,
        originalText, query) :: Nil

    // View DDL / inspection on a non-session v2 catalog that the v1 rewrite in
    // `ResolveSessionCatalog` can't handle (its `ResolvedViewIdentifier` matcher is gated on
    // `isSessionCatalog`). Routed to dedicated v2 execs that read the typed `View`
    // resolved at analysis time directly from `ResolvedPersistentView.info` -- no re-loading
    // at exec time.
    case SetViewProperties(rpv @ ResolvedPersistentView(catalog, ident, _), props) =>
      AlterV2ViewSetPropertiesExec(
        catalog.asInstanceOf[ViewCatalog], ident, rpv.info, props) :: Nil

    case UnsetViewProperties(rpv @ ResolvedPersistentView(catalog, ident, _), keys, _) =>
      AlterV2ViewUnsetPropertiesExec(
        catalog.asInstanceOf[ViewCatalog], ident, rpv.info, keys) :: Nil

    case AlterViewSchemaBinding(rpv @ ResolvedPersistentView(catalog, ident, _), schemaMode) =>
      AlterV2ViewSchemaBindingExec(
        catalog.asInstanceOf[ViewCatalog], ident, rpv.info, schemaMode) :: Nil

    case RenameTable(ResolvedPersistentView(catalog, ident, _), newName, isView) =>
      // Reject `ALTER TABLE <view> RENAME TO ...` -- the syntax says TABLE, but the resolved
      // child is a view. Matches the v1 runtime check in `DDLUtils.verifyAlterTableType`.
      if (!isView) {
        throw QueryCompilationErrors.cannotAlterViewWithAlterTableError(ident.name())
      }
      RenameV2ViewExec(
        catalog.asInstanceOf[ViewCatalog], ident, newName.asIdentifier) :: Nil

    case ShowCreateTable(rpv @ ResolvedPersistentView(catalog, ident, _), _, _)
        if rpv.info.properties.get(TableCatalog.PROP_TABLE_TYPE) ==
          TableSummary.METRIC_VIEW_TABLE_TYPE =>
      // SHOW CREATE TABLE on a metric view is explicitly unsupported: `ShowCreateV2ViewExec`
      // would emit a plain `CREATE VIEW <ident> AS <yaml>`, which is not a round-trippable
      // metric-view DDL form (the right form is `CREATE VIEW <ident> WITH METRICS LANGUAGE
      // YAML AS $$ <yaml> $$`). Reject up front with the same dedicated error class the v1
      // path uses (`UNSUPPORTED_SHOW_CREATE_TABLE.ON_METRIC_VIEW`) so users see the same
      // actionable message regardless of catalog kind.
      val quoted = (catalog.name() +: ident.asMultipartIdentifier)
        .map(quoteIfNeeded).mkString(".")
      throw QueryCompilationErrors.showCreateTableNotSupportedOnMetricViewError(quoted)

    case ShowCreateTable(rpv @ ResolvedPersistentView(catalog, ident, _), _, output) =>
      val quoted = (catalog.name() +: ident.asMultipartIdentifier).map(quoteIfNeeded).mkString(".")
      ShowCreateV2ViewExec(output, quoted, rpv.info) :: Nil

    case ShowTableProperties(rpv @ ResolvedPersistentView(catalog, ident, _),
        propertyKey, output) =>
      val quoted = (catalog.name() +: ident.asMultipartIdentifier).map(quoteIfNeeded).mkString(".")
      ShowV2ViewPropertiesExec(output, quoted, rpv.info, propertyKey) :: Nil

    case ShowColumns(rpv @ ResolvedPersistentView(_, ident, _), ns, output) =>
      // If `SHOW COLUMNS IN <view> FROM <ns>` was written with both the view's namespace and
      // an explicit `FROM <ns>`, validate they agree -- mirrors the v1 rewrite in
      // `ResolveSessionCatalog`. For multi-level v2 namespaces we compare the full namespace
      // sequence (case-insensitively) rather than v1's single-part `database` check.
      ns.foreach { nsSeq =>
        val resolver = session.sessionState.conf.resolver
        val viewNs = ident.namespace().toSeq
        val mismatch = viewNs.length != nsSeq.length ||
          viewNs.zip(nsSeq).exists { case (a, b) => !resolver(a, b) }
        if (mismatch) {
          throw QueryCompilationErrors.showColumnsWithConflictNamespacesError(nsSeq, viewNs)
        }
      }
      ShowV2ViewColumnsExec(output, rpv.info) :: Nil

    case DescribeRelation(rpv @ ResolvedPersistentView(catalog, ident, _), isExtended, output) =>
      DescribeV2ViewExec(output, catalog.name(), ident, rpv.info, isExtended) :: Nil

    case DescribeColumn(rpv @ ResolvedPersistentView(_, _, _), column, isExtended, output) =>
      // `ResolvedPersistentView.output` exposes the view's schema, so `ResolveReferences`
      // resolves the column against it -- meaning we typically receive an `Attribute` here.
      // Accept the legacy `UnresolvedAttribute` form too. The unwrap logic is shared with the
      // v1 rewrite for session-catalog views in `ResolveSessionCatalog`.
      DescribeV2ViewColumnExec(
        output, rpv.info, DescribeColumn.extractColumnNameParts(column), isExtended) :: Nil

    // Plans that resolve through `UnresolvedTableOrView` reach here with a
    // `ResolvedPersistentView` child for non-session v2 views (the v1 rewrite in
    // `ResolveSessionCatalog` no longer matches them because `ResolvedViewIdentifier` is gated
    // on `isSessionCatalog`). Pin each with `UNSUPPORTED_FEATURE.TABLE_OPERATION` so users get
    // a clean `AnalysisException` instead of a generic "No plan for ..." assertion from the
    // planner. Tracked for follow-up real handlers in SPARK-52729.
    case RefreshTable(ResolvedPersistentView(catalog, ident, _)) =>
      throw QueryCompilationErrors.unsupportedTableOperationError(
        catalog, ident, "REFRESH TABLE")

    case AnalyzeTable(ResolvedPersistentView(catalog, ident, _), _, _) =>
      throw QueryCompilationErrors.unsupportedTableOperationError(
        catalog, ident, "ANALYZE TABLE")

    case AnalyzeColumn(ResolvedPersistentView(catalog, ident, _), _, _) =>
      throw QueryCompilationErrors.unsupportedTableOperationError(
        catalog, ident, "ANALYZE TABLE ... FOR COLUMNS")

    // SHOW PARTITIONS on a view is already rejected during analysis: the parser uses
    // `UnresolvedTable` (not `UnresolvedTableOrView`), so `CheckAnalysis` surfaces
    // `EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE` before planning. No strategy case needed.

    // DROP VIEW on a non-session ViewCatalog. The v1 rewrite in `ResolveSessionCatalog` skips
    // ViewCatalog catalogs, so they fall through here. `DropViewExec` calls
    // `ViewCatalog.dropView` and surfaces `EXPECT_VIEW_NOT_TABLE` if the identifier resolves to
    // a table in a mixed catalog.
    case DropView(r @ ResolvedIdentifier(catalog: ViewCatalog, ident), ifExists) =>
      val invalidateFunc = () => CommandUtils.uncacheTableOrView(session, r)
      DropViewExec(catalog, ident, ifExists, invalidateFunc) :: Nil

    case ReplaceTableAsSelect(ResolvedIdentifier(catalog, ident),
        parts, query, tableSpec: TableSpec, options, orCreate, true,
        writeDistributionMode, writeOrdering) =>
      WriteDistributionAndOrdering.validateCatalogForWriteDistributionAndOrdering(
        catalog.asTableCatalog, ident, "REPLACE TABLE AS SELECT",
        writeDistributionMode, writeOrdering)
      catalog match {
        case staging: StagingTableCatalog =>
          AtomicReplaceTableAsSelectExec(
            staging,
            ident,
            parts,
            query,
            qualifyLocInTableSpec(tableSpec),
            options,
            orCreate = orCreate,
            invalidateCache,
            writeDistributionMode,
            writeOrdering) :: Nil
        case _ =>
          ReplaceTableAsSelectExec(
            catalog.asTableCatalog,
            ident,
            parts,
            query,
            qualifyLocInTableSpec(tableSpec),
            options,
            orCreate = orCreate,
            invalidateCache,
            writeDistributionMode,
            writeOrdering) :: Nil
      }

    case AppendWrite(r @ ExtractV2Table(v1: SupportsWrite), Some(write), analyzedQuery)
        if v1.supports(TableCapability.V1_BATCH_WRITE) =>
      write match {
        case v1Write: V1Write =>
          assert(analyzedQuery.isDefined)
          AppendDataExecV1(v1, analyzedQuery.get, refreshCache(r), v1Write) :: Nil
        case v2Write =>
          throw QueryCompilationErrors.batchWriteCapabilityError(
            v1, v2Write.getClass.getName, classOf[V1Write].getName)
      }

    case AppendData(r: DataSourceV2Relation, query, _, _, _, Some(write), _) =>
      AppendDataExec(planLater(query), refreshCache(r), write, r.name) :: Nil

    case InsertOnlyMerge(r: DataSourceV2Relation, query, Some(write), _) =>
      InsertOnlyMergeExec(planLater(query), refreshCache(r), write, r.name) :: Nil

    case OverwriteByExpression(r @ ExtractV2Table(v1: SupportsWrite), _, _,
        _, _, _, Some(write), analyzedQuery) if v1.supports(TableCapability.V1_BATCH_WRITE) =>
      write match {
        case v1Write: V1Write =>
          assert(analyzedQuery.isDefined)
          OverwriteByExpressionExecV1(v1, analyzedQuery.get, refreshCache(r), v1Write) :: Nil
        case v2Write =>
          throw QueryCompilationErrors.batchWriteCapabilityError(
            v1, v2Write.getClass.getName, classOf[V1Write].getName)
      }

    case OverwriteByExpression(
        r: DataSourceV2Relation, _, query, _, _, _, Some(write), _) =>
      OverwriteByExpressionExec(planLater(query), refreshCache(r), write, r.name) :: Nil

    case OverwritePartitionsDynamic(r: DataSourceV2Relation, query, _, _, _, Some(write)) =>
      OverwritePartitionsDynamicExec(planLater(query), refreshCache(r), write, r.name) :: Nil

    case DeleteFromTableWithFilters(r: DataSourceV2Relation, filters, options) =>
      DeleteFromTableExec(r.table.asDeletable, filters.toArray, refreshCache(r), options) :: Nil

    case DeleteFromTable(relation, condition) =>
      relation match {
        case ExtractV2ScanInfo(r, _, output) =>
          val table = r.table
          if (SubqueryExpression.hasSubquery(condition)) {
            throw QueryCompilationErrors.unsupportedDeleteByConditionWithSubqueryError(condition)
          }
          // fail if any filter cannot be converted.
          // correctness depends on removing all matching data.
          val filters = DataSourceStrategy.normalizeExprs(Seq(condition), output)
              .flatMap(splitConjunctivePredicates(_).map {
                f => DataSourceV2Strategy.translateFilterV2(f).getOrElse(
                  throw QueryCompilationErrors.cannotTranslateExpressionToSourceFilterError(f))
              }).toArray

          table match {
            case t: SupportsDeleteV2 if t.canDeleteWhere(filters) =>
              DeleteFromTableExec(t, filters, refreshCache(r), r.options) :: Nil
            case t: SupportsDeleteV2 =>
              throw QueryCompilationErrors.cannotDeleteTableWhereFiltersError(t, filters)
            case t: TruncatableTable if condition == TrueLiteral =>
              TruncateTableExec(t, refreshCache(r), r.options) :: Nil
            case _ =>
              throw QueryCompilationErrors.tableDoesNotSupportDeletesError(table)
          }
        case LogicalRelationWithTable(_, Some(catalogTable)) =>
          val tableIdentifier = catalogTable.identifier
          throw QueryCompilationErrors.unsupportedTableOperationError(
            tableIdentifier,
            "DELETE")
        case other =>
          throw SparkException.internalError("Unexpected table relation: " + other)
      }

    case rd @ ReplaceData(_: DataSourceV2Relation, _, query, r: DataSourceV2Relation, projections,
        _, Some(write)) =>
      ReplaceDataExec(
        planLater(query),
        refreshCache(r), // use the original relation to refresh the cache
        projections,
        write,
        rd.operation.command,
        r.name,
        useWriteColumnUpdate = V2Writes.hasNarrowRows(rd)) :: Nil

    case wd @ WriteDelta(_: DataSourceV2Relation, _, query, r: DataSourceV2Relation, projections,
        _, Some(write)) =>
      WriteDeltaExec(
        planLater(query),
        refreshCache(r), // use the original relation to refresh the cache
        projections,
        write,
        wd.operation.command,
        r.name) :: Nil

    case MergeRows(isSourceRowPresent, isTargetRowPresent, matchedInstructions,
        notMatchedInstructions, notMatchedBySourceInstructions, checkCardinality, output, child) =>
      MergeRowsExec(isSourceRowPresent, isTargetRowPresent, matchedInstructions,
        notMatchedInstructions, notMatchedBySourceInstructions, checkCardinality,
        output, planLater(child)) :: Nil

    case WriteToContinuousDataSource(writer, query, customMetrics) =>
      WriteToContinuousDataSourceExec(writer, planLater(query), customMetrics) :: Nil

    case DescribeNamespace(ResolvedNamespace(catalog, ns, _), extended, output) =>
      DescribeNamespaceExec(output, catalog.asNamespaceCatalog, ns, extended) :: Nil

    case DescribeRelation(r: ResolvedTable, isExtended, output) =>
      DescribeTableExec(output, r.catalog.name(), r.identifier, r.table, isExtended) :: Nil

    case DescribeTablePartition(r: ResolvedTable, part, isExtended, output) =>
      DescribeTablePartitionExec(output, r.table.asPartitionable, r.identifier,
        Seq(part).asResolvedPartitionSpecs.head, isExtended) :: Nil

    case DescribeColumn(r: ResolvedTable, column, isExtended, output) =>
      column match {
        case c: Attribute =>
          DescribeColumnExec(output, c, isExtended, r.table) :: Nil
        case nested =>
          throw QueryCompilationErrors.commandNotSupportNestedColumnError(
            "DESC TABLE COLUMN", toPrettySQL(nested))
      }

    case DropTable(r: ResolvedIdentifier, ifExists, purge) =>
      val invalidateFunc = () => CommandUtils.uncacheTableOrView(session, r)
      DropTableExec(
        r.catalog.asTableCatalog, r.identifier, ifExists, purge, invalidateFunc) :: Nil

    case _: NoopCommand =>
      LocalTableScanExec(Nil, Nil, None) :: Nil

    case RenameTable(r @ ResolvedTable(catalog, oldIdent, _, _), newIdent, isView) =>
      if (isView) {
        throw QueryCompilationErrors.cannotRenameTableWithAlterViewError()
      }
      RenameTableExec(
        catalog,
        oldIdent,
        newIdent.asIdentifier,
        invalidateTableCache(r),
        session.sharedState.cacheManager.cacheQuery) :: Nil

    case SetNamespaceProperties(ResolvedNamespace(catalog, ns, _), properties) =>
      AlterNamespaceSetPropertiesExec(catalog.asNamespaceCatalog, ns, properties) :: Nil

    case SetNamespaceLocation(ResolvedNamespace(catalog, ns, _), location) =>
      if (SparkStringUtils.isBlank(location)) {
        throw QueryExecutionErrors.invalidEmptyLocationError(location)
      }
      AlterNamespaceSetPropertiesExec(
        catalog.asNamespaceCatalog,
        ns,
        Map(SupportsNamespaces.PROP_LOCATION -> makeQualifiedDBObjectPath(location))) :: Nil

    case CommentOnNamespace(ResolvedNamespace(catalog, ns, _), comment) =>
      AlterNamespaceSetPropertiesExec(
        catalog.asNamespaceCatalog,
        ns,
        Map(SupportsNamespaces.PROP_COMMENT -> comment)) :: Nil

    case CreateNamespace(ResolvedNamespace(catalog, ns, _), ifNotExists, properties) =>
      val location = properties.get(SupportsNamespaces.PROP_LOCATION)
      if (location.exists(SparkStringUtils.isBlank)) {
        throw QueryExecutionErrors.invalidEmptyLocationError(location.get)
      }
      val finalProperties = properties.get(SupportsNamespaces.PROP_LOCATION).map { loc =>
        properties + (SupportsNamespaces.PROP_LOCATION -> makeQualifiedDBObjectPath(loc))
      }.getOrElse(properties)
      CreateNamespaceExec(catalog.asNamespaceCatalog, ns, ifNotExists, finalProperties) :: Nil

    case DropNamespace(ResolvedNamespace(catalog, ns, _), ifExists, cascade) =>
      DropNamespaceExec(catalog, ns, ifExists, cascade) :: Nil

    case ShowTables(ResolvedNamespace(catalog, ns, _), pattern, output) =>
      ShowTablesExec(output, catalog.asTableCatalog, ns, pattern) :: Nil

    // SHOW VIEWS on a v2 ViewCatalog. `ResolveSessionCatalog` rewrites the SHOW VIEWS plan to
    // v1 `ShowViewsCommand` only when the catalog is NOT a `ViewCatalog`; non-`ViewCatalog`
    // catalogs (session or not) are rejected with `MISSING_CATALOG_ABILITY.VIEWS` there. So
    // this case sees `ViewCatalog` catalogs (typically non-session, since the default
    // `V2SessionCatalog` is not a `ViewCatalog`; a session-catalog override that mixes in
    // `ViewCatalog` would also reach here).
    case ShowViews(ResolvedNamespace(catalog: ViewCatalog, ns, _), pattern, output) =>
      ShowViewsExec(output, catalog, ns, pattern) :: Nil

    case ShowTablesExtended(
        ResolvedNamespace(catalog, ns, _),
        pattern,
        output) =>
      ShowTablesExtendedExec(output, catalog.asTableCatalog, ns, pattern) :: Nil

    case ShowTablePartition(r: ResolvedTable, part, output) =>
      ShowTablePartitionExec(output, r.catalog, r.identifier,
        r.table.asPartitionable, Seq(part).asResolvedPartitionSpecs.head) :: Nil

    case SetCatalogAndNamespace(ResolvedNamespace(catalog, ns, _)) =>
      val catalogManager = session.sessionState.catalogManager
      val namespace = if (ns.nonEmpty) Some(ns) else None
      SetCatalogAndNamespaceExec(catalogManager, Some(catalog.name()), namespace) :: Nil

    case ShowTableProperties(rt: ResolvedTable, propertyKey, output) =>
      ShowTablePropertiesExec(output, rt.table, rt.name, propertyKey) :: Nil

    case AnalyzeTable(_: ResolvedTable, _, _) | AnalyzeColumn(_: ResolvedTable, _, _) =>
      throw QueryCompilationErrors.analyzeTableNotSupportedForV2TablesError()

    case AddPartitions(
        r @ ResolvedTable(_, _, table: SupportsPartitionManagement, _), parts, ignoreIfExists) =>
      AddPartitionExec(
        table,
        parts.asResolvedPartitionSpecs,
        ignoreIfExists,
        recacheTable(r, includeTimeTravel = false)) :: Nil

    case DropPartitions(
        r @ ResolvedTable(_, _, table: SupportsPartitionManagement, _),
        parts,
        ignoreIfNotExists,
        purge) =>
      DropPartitionExec(
        table,
        parts.asResolvedPartitionSpecs,
        ignoreIfNotExists,
        purge,
        recacheTable(r, includeTimeTravel = false)) :: Nil

    case RenamePartitions(
        r @ ResolvedTable(_, _, table: SupportsPartitionManagement, _), from, to) =>
      RenamePartitionExec(
        table,
        Seq(from).asResolvedPartitionSpecs.head,
        Seq(to).asResolvedPartitionSpecs.head,
        recacheTable(r, includeTimeTravel = false)) :: Nil

    case RecoverPartitions(_: ResolvedTable) =>
      throw QueryCompilationErrors.alterTableRecoverPartitionsNotSupportedForV2TablesError()

    case SetTableSerDeProperties(_: ResolvedTable, _, _, _) =>
      throw QueryCompilationErrors.alterTableSerDePropertiesNotSupportedForV2TablesError()

    case LoadData(_: ResolvedTable, _, _, _, _) =>
      throw QueryCompilationErrors.loadDataNotSupportedForV2TablesError()

    case ShowCreateTable(rt: ResolvedTable, asSerde, output) =>
      if (asSerde) {
        throw QueryCompilationErrors.showCreateTableAsSerdeNotSupportedForV2TablesError()
      }
      ShowCreateTableExec(output, rt) :: Nil

    case TruncateTable(r: ResolvedTable) =>
      TruncateTableExec(
        r.table.asTruncatable,
        recacheTable(r, includeTimeTravel = false)) :: Nil

    case TruncatePartition(r: ResolvedTable, part) =>
      TruncatePartitionExec(
        r.table.asPartitionable,
        Seq(part).asResolvedPartitionSpecs.head,
        recacheTable(r, includeTimeTravel = false)) :: Nil

    case ShowColumns(resolvedTable: ResolvedTable, ns, output) =>
      ns match {
        case Some(namespace) =>
          val tableNamespace = resolvedTable.identifier.namespace()
          if (namespace.length != tableNamespace.length ||
            !namespace.zip(tableNamespace).forall(SQLConf.get.resolver.tupled)) {
            throw QueryCompilationErrors.showColumnsWithConflictNamespacesError(
              namespace, tableNamespace.toSeq)
          }
        case _ =>
      }
      ShowColumnsExec(output, resolvedTable) :: Nil

    case r @ ShowPartitions(
        ResolvedTable(catalog, _, table: SupportsPartitionManagement, _),
        pattern @ (None | Some(_: ResolvedPartitionSpec)), output) =>
      ShowPartitionsExec(
        output,
        catalog,
        table,
        pattern.map(_.asInstanceOf[ResolvedPartitionSpec])) :: Nil

    case RepairTable(_: ResolvedTable, _, _) =>
      throw QueryCompilationErrors.repairTableNotSupportedForV2TablesError()

    case r: CacheTable =>
      CacheTableExec(r.table, r.multipartIdentifier, r.isLazy, r.options) :: Nil

    case r: CacheTableAsSelect =>
      CacheTableAsSelectExec(
        r.tempViewNameString, r.plan, r.originalText, r.isLazy, r.options,
        r.referredTempFunctions, r.referredTempVariablesUnderIdentifier) :: Nil

    case r: UncacheTable =>
      def isTempView(table: LogicalPlan): Boolean = table match {
        case SubqueryAlias(_, v: View) => v.isTempView
        case _ => false
      }
      UncacheTableExec(r.table, cascade = !isTempView(r.table)) :: Nil

    case a @ AddCheckConstraintTarget(relation) =>
      assert(relation.catalog.isDefined, "Catalog should be defined after analysis")
      assert(relation.identifier.isDefined, "Identifier should be defined after analysis")
      val catalog = relation.catalog.get.asTableCatalog
      val ident = relation.identifier.get
      val condition = a.checkConstraint.condition
      val change = TableChange.addConstraint(
        a.checkConstraint.toV2Constraint,
        relation.table.version)
      ResolveTableConstraints.validateCatalogForTableChange(Seq(change), catalog, ident)
      AddCheckConstraintExec(catalog, ident, change, condition, planLater(a.child)) :: Nil

    case a: AlterTableCommand if a.table.resolved =>
      val table = a.table.asInstanceOf[ResolvedTable]
      ResolveTableConstraints.validateCatalogForTableChange(
        a.changes, table.catalog, table.identifier)
      AlterTableExec(
        table.catalog,
        table.identifier,
        a.changes,
        recacheTable(table, includeTimeTravel = false)) :: Nil

    case CreateIndex(ResolvedTable(_, _, table, _),
        indexName, indexType, ifNotExists, columns, properties) =>
      table match {
        case s: SupportsIndex =>
          val namedRefs = columns.map { case (field, prop) =>
            FieldReference(field.name) -> prop
          }
          CreateIndexExec(s, indexName, indexType, ifNotExists, namedRefs, properties) :: Nil
        case _ => throw QueryCompilationErrors.tableIndexNotSupportedError(
          s"CreateIndex is not supported in this table ${table.name}.")
      }

    case DropIndex(ResolvedTable(_, _, table, _), indexName, ifNotExists) =>
      table match {
        case s: SupportsIndex =>
          DropIndexExec(s, indexName, ifNotExists) :: Nil
        case _ => throw QueryCompilationErrors.tableIndexNotSupportedError(
          s"DropIndex is not supported in this table ${table.name}.")
      }

    case ShowFunctions(
      ResolvedNamespace(catalog, ns, _), userScope, systemScope, pattern, output) =>
      ShowFunctionsExec(
        output,
        catalog.asFunctionCatalog,
        ns,
        userScope,
        systemScope,
        pattern) :: Nil

    case c: Call =>
      ExplainOnlySparkPlan(c) :: Nil

    case _ => Nil
  }
}

/**
 * Pattern that matches either an [[AppendData]] or an [[InsertOnlyMerge]] and exposes the
 * fields needed to plan the v1 batch-write fallback path.
 */
private object AppendWrite {
  def unapply(
      plan: LogicalPlan
  ): Option[(NamedRelation, Option[Write], Option[LogicalPlan])] = plan match {
    case a: AppendData => Some((a.table, a.write, a.analyzedQuery))
    case m: InsertOnlyMerge => Some((m.table, m.write, m.analyzedQuery))
    case _ => None
  }
}

/**
 * Pattern that matches an [[AddCheckConstraint]] on a v2 table and exposes the table relation.
 */
private object AddCheckConstraintTarget {
  def unapply(a: AddCheckConstraint): Option[DataSourceV2Relation] = a match {
    case AddCheckConstraint(PhysicalOperation(_, _, d: DataSourceV2ScanRelation), _, _) =>
      Some(d.relation)
    // The optimizer replaces the filtered scan with an empty relation if no row can violate the
    // check, so find the table in the analyzed query.
    case AddCheckConstraint(_, _,
        Some(Filter(_, SubqueryAlias(_, PhysicalOperation(_, _, r: DataSourceV2Relation))))) =>
      Some(r)
    case _ => None
  }
}

private[sql] object DataSourceV2Strategy extends Logging {

  private def translateLeafNodeFilterV2(predicate: Expression): Option[Predicate] = {
    predicate match {
      case PushablePredicate(expr) => Some(expr)
      case _ => None
    }
  }

  /**
   * Tries to translate a Catalyst [[Expression]] into data source [[Filter]].
   *
   * @return a `Some[Filter]` if the input [[Expression]] is convertible, otherwise a `None`.
   */
  protected[sql] def translateFilterV2(predicate: Expression): Option[Predicate] = {
    translateFilterV2WithMapping(predicate, None)
  }

  /**
   * Tries to translate a Catalyst [[Expression]] into data source [[Filter]].
   *
   * @param predicate The input [[Expression]] to be translated as [[Filter]]
   * @param translatedFilterToExpr An optional map from leaf node filter expressions to its
   *                               translated [[Filter]]. The map is used for rebuilding
   *                               [[Expression]] from [[Filter]].
   * @return a `Some[Filter]` if the input [[Expression]] is convertible, otherwise a `None`.
   */
  protected[sql] def translateFilterV2WithMapping(
      predicate: Expression,
      translatedFilterToExpr: Option[mutable.HashMap[Predicate, Expression]])
  : Option[Predicate] = {
    predicate match {
      case And(left, right) =>
        // See SPARK-12218 for detailed discussion
        // It is not safe to just convert one side if we do not understand the
        // other side. Here is an example used to explain the reason.
        // Let's say we have (a = 2 AND trim(b) = 'blah') OR (c > 0)
        // and we do not understand how to convert trim(b) = 'blah'.
        // If we only convert a = 2, we will end up with
        // (a = 2) OR (c > 0), which will generate wrong results.
        // Pushing one leg of AND down is only safe to do at the top level.
        // You can see ParquetFilters' createFilter for more details.
        for {
          leftFilter <- translateFilterV2WithMapping(left, translatedFilterToExpr)
          rightFilter <- translateFilterV2WithMapping(right, translatedFilterToExpr)
        } yield new V2And(leftFilter, rightFilter)

      case Or(left, right) =>
        for {
          leftFilter <- translateFilterV2WithMapping(left, translatedFilterToExpr)
          rightFilter <- translateFilterV2WithMapping(right, translatedFilterToExpr)
        } yield new V2Or(leftFilter, rightFilter)

      case Not(child) =>
        translateFilterV2WithMapping(child, translatedFilterToExpr).map(new V2Not(_))

      case other =>
        val filter = translateLeafNodeFilterV2(other)
        if (filter.isDefined && translatedFilterToExpr.isDefined) {
          translatedFilterToExpr.get(filter.get) = predicate
        }
        filter
    }
  }

  protected[sql] def rebuildExpressionFromFilter(
      predicate: Predicate,
      translatedFilterToExpr: mutable.HashMap[Predicate, Expression]): Expression = {
    predicate match {
      case and: V2And =>
        expressions.And(
          rebuildExpressionFromFilter(and.left(), translatedFilterToExpr),
          rebuildExpressionFromFilter(and.right(), translatedFilterToExpr))
      case or: V2Or =>
        expressions.Or(
          rebuildExpressionFromFilter(or.left(), translatedFilterToExpr),
          rebuildExpressionFromFilter(or.right(), translatedFilterToExpr))
      case not: V2Not =>
        expressions.Not(rebuildExpressionFromFilter(not.child(), translatedFilterToExpr))
      case _ =>
        translatedFilterToExpr.getOrElse(predicate,
          throw SparkException.internalError(
            "Failed to rebuild Expression for filter: " + predicate))
    }
  }

  /**
   * Translates a runtime filter into a data source v2 Predicate.
   *
   * Runtime filters usually contain a subquery that must be evaluated before the translation.
   * If the underlying subquery hasn't completed yet, this method will throw an exception.
   */
  protected[sql] def translateRuntimeFilterV2(expr: Expression): Option[Predicate] = expr match {
    case TrueLiteral => None
    case in: InSubqueryExec if in.isResultUnavailable =>
      None
    case in: InSubqueryExec if in.values().exists(_.isEmpty) =>
      Some(new AlwaysFalse())
    case in @ InSubqueryExec(PushableColumnAndNestedColumn(name), _, _, _, _, _) =>
      val literals = subqueryValues(in).map(LiteralValue(_, in.child.dataType))
      Some(new Predicate("IN", FieldReference(name) +: literals))
    // Type coercion of the join keys may wrap the pruning key in a cast, e.g.
    // `cast(part_col as bigint) IN (...)` when an INT partition column joins a BIGINT key.
    // The optimizer can't unwrap it as the values are only known now, so unwrap it here with
    // the same code the optimizer applies to `InSet` with literal values.
    case in @ InSubqueryExec(cast: Cast, _, _, _, _, _) =>
      UnwrapCastInBinaryComparison.unwrapCastInSet(InSet(cast, subqueryValues(in).toSet)) match {
        case Some((col @ PushableColumnAndNestedColumn(name), values)) =>
          if (values.isEmpty) {
            // no value is representable in the column type, so no row can match
            Some(new AlwaysFalse())
          } else {
            val literals = values.toArray.map(LiteralValue(_, col.dataType))
            Some(new Predicate("IN", FieldReference(name) +: literals))
          }
        case _ =>
          unsupportedRuntimeFilter(in)
      }

    case other =>
      unsupportedRuntimeFilter(other)
  }

  private def subqueryValues(in: InSubqueryExec): Array[Any] = in.values().getOrElse {
    throw SparkException.internalError(s"Can't translate $in to v2 Predicate, no subquery result")
  }

  private def unsupportedRuntimeFilter(expr: Expression): Option[Predicate] = {
    logWarning(log"Can't translate ${MDC(EXPR, expr)} to source filter, unsupported expression")
    None
  }

  /**
   * Literalizes scalar subqueries in the given expression and translates the result to a V2
   * [[Predicate]]. Used at runtime in [[BatchScanExec]] after scalar subqueries have been
   * evaluated.
   */
  protected[sql] def translateScalarSubqueryFilterV2(
      expr: Expression): Option[Predicate] = {
    translateFilterV2(ExecScalarSubquery.replaceWithLiterals(expr))
  }

  /**
   * The normalization of the CHAR/VARCHAR values that a V1 fallback scan or a local scan of
   * `relation` returns, if the relation records a read mode, see CharVarcharReadNormalization.
   * Unlike a batch scan, these scans have no reader to normalize the values, so the planner
   * applies the normalization to their rows. A column that `readColumns` omits is left as is, see
   * `CharVarcharReadNormalization.fromScanOutput`.
   */
  private def readModeNormalization(
      relation: DataSourceV2Relation,
      output: Seq[Attribute],
      readColumns: AttributeSet): Option[CharVarcharReadNormalization] = {
    relation.charVarcharReadMode.flatMap { mode =>
      CharVarcharReadNormalization.fromScanOutput(
        mode, output, relation.output, readColumns.contains)
    }
  }

  /** The columns that the projection and the filters above a scan read. */
  private def readColumns(
      project: Seq[NamedExpression],
      filters: Seq[Expression]): AttributeSet = {
    AttributeSet(project.flatMap(_.references) ++ filters.flatMap(_.references))
  }

  /**
   * Raw predicates the top-level normalization can evaluate in the reader, without hiding an
   * error or changing which rows a stateful filter sees. Failable nested values use FilterExec.
   */
  private def preNormalizationFilters(
      normalization: Option[CharVarcharReadNormalization],
      output: Seq[Attribute],
      filters: Seq[Expression]): Seq[Expression] = {
    normalization.filter(_.isTopLevel).toSeq.flatMap { norm =>
      val raw = AttributeSet(output) -- norm.columns.map(c => output(c.ordinal))
      if (filters.forall(ExprUtils.canEvaluateUnconditionally)) {
        filters.filter(_.references.subsetOf(raw))
      } else {
        Nil
      }
    }
  }

  /**
   * A read-side check (e.g. padding two map keys to the same value) can fail. The filter must
   * read that value only when a conjunct needs it, and the SELECT list only on surviving rows.
   * Use the actual FilterExec for its NULL, short-circuit and codegen rules.
   */
  private def filterAndNormalizeScan(
      project: Seq[NamedExpression],
      filters: Seq[Expression],
      norm: CharVarcharReadNormalization,
      scan: SparkPlan,
      operationRead: Boolean): SparkPlan = {
    // Raw and normalized values are not interchangeable. In particular RemoveRedundantProjects
    // must not remove SELECT m just because it has the same output id as the raw child.
    val rawIds = norm.columns.map { c =>
      scan.output(c.ordinal).exprId -> NamedExpression.newExprId
    }.toMap
    def raw(e: Expression): Expression = e.transformUp {
      case a: Attribute if rawIds.contains(a.exprId) => a.withExprId(rawIds(a.exprId))
    }
    val rawScan = scan.mapExpressions(raw)
    val normalize = if (operationRead && !norm.isTopLevel) {
      operationFieldNormalizer(norm, rawScan.output)
    } else {
      CharVarcharReadNormalization.refNormalizer(Some(norm), rawScan.output)
    }
    val filtered = filters.reduceLeftOption(And).fold(rawScan) { condition =>
      FilterExec(normalize(raw(condition)), rawScan)
    }
    val projected = project.map { p =>
      normalize(raw(p)) match {
        case n: NamedExpression => n
        case e => Alias(e, p.name)(p.exprId, p.qualifier, Some(p.metadata))
      }
    }
    ProjectExec(projected, filtered)
  }

  // A row-level operation can read one field in its predicate and copy the whole struct for
  // surviving rows. Normalize the field access itself: rebuilding the struct before extracting
  // the field would also check its unused siblings. GetStructField propagates a null parent.
  private def operationFieldNormalizer(
      norm: CharVarcharReadNormalization,
      output: Seq[Attribute]): Expression => Expression = {
    val rawTypes = norm.columns.map(c => output(c.ordinal).exprId -> c.rawType).toMap
    def rawType(e: Expression): Option[DataType] = e match {
      case a: Attribute => rawTypes.get(a.exprId)
      case GetStructField(child, ordinal, _) =>
        rawType(child).collect { case s: StructType => s(ordinal).dataType }
      case _ => None
    }
    def normalize(e: Expression): Expression = rawType(e) match {
      case Some(dt) =>
        CharVarcharUtils.addPaddingForScan(e, dt, norm.mode,
          firstClassTypes = CharVarcharUtils.hasCharVarchar(e.dataType))
      case None => e.mapChildren(normalize)
    }
    normalize
  }

  /**
   * Creates new spark plan that should apply given filters and projections to given scan node
   * @param project Projection list that should be output of returned spark plan
   * @param filters Filter list that should be applied to scan node
   * @param scan Scan node
   * @param needsUnsafeConversion Value that indicates whether unsafe conversion is needed
   * @param operationRead Whether this scan reads the target of a row-level operation
   * @return SparkPlan tree composed of scan node and eventually filter/project nodes
   */
  protected[sql] def withProjectAndFilter(
      project: Seq[NamedExpression],
      filters: Seq[Expression],
      scan: SparkPlan,
      needsUnsafeConversion: Boolean,
      operationRead: Boolean = false): SparkPlan = {
    // A DELETE predicate can short-circuit; an UPDATE may replace a value without reading it.
    // Check the old value only where the residual predicate or write projection uses it.
    def checkAtUse(n: Option[CharVarcharReadNormalization]): Boolean = n.exists { norm =>
      norm.failableColumns.nonEmpty && (if (operationRead) {
        filters.nonEmpty || project.exists(!_.isInstanceOf[Attribute])
      } else {
        filters.nonEmpty && !norm.isTopLevel
      })
    }
    scan match {
      case s: BatchScanExec if checkAtUse(s.charVarcharReadNormalization) =>
        return filterAndNormalizeScan(project, filters, s.charVarcharReadNormalization.get,
          s.copy(charVarcharReadNormalization = None, preNormalizationFilters = Nil), operationRead)
      case s: RowDataSourceScanExec if checkAtUse(s.normalization) =>
        return filterAndNormalizeScan(project, filters, s.normalization.get,
          s.copy(normalization = None, preNormalizationFilters = Nil), operationRead)
      case s: LocalTableScanExec if checkAtUse(s.normalization) =>
        return filterAndNormalizeScan(project, filters, s.normalization.get,
          s.copy(normalization = None, preNormalizationFilters = Nil), operationRead)
      case _ =>
    }
    val withFilter = if (filters.isEmpty) scan else FilterExec(filters.reduceLeft(And), scan)

    if (withFilter.output != project || needsUnsafeConversion) {
      ProjectExec(project, withFilter)
    } else {
      withFilter
    }
  }

  /**
   * Returns the output of the scan node of a streaming relation: the columns that its scan reads,
   * in the order of its read schema. The projections and the filters over the relation, which the
   * scan node is planned with, must read no column of the relation that the scan does not read,
   * if it was built to read fewer columns than the relation outputs (see
   * `StreamingV2ScanPushDown`).
   */
  private def streamingScanOutput(
      relation: StreamingDataSourceV2ScanRelation,
      project: Seq[NamedExpression],
      filters: Seq[Expression]): Seq[AttributeReference] = relation.scanOutput match {
    case Some(scanOutput) =>
      val missing = AttributeSet((project ++ filters).flatMap(_.references)) -- scanOutput
      if (missing.nonEmpty) {
        throw QueryExecutionErrors.streamingScanMissingColumnsError(
          StreamingV2ScanPushDown.sourceName(
            relation.relation.table, relation.catalog, relation.identifier),
          relation.output.filter(missing.contains).map(_.name))
      }
      scanOutput
    case None =>
      relation.output
  }
}

/**
 * Get the expression of DS V2 to represent catalyst predicate that can be pushed down.
 */
object PushablePredicate extends Logging {
  def unapply(e: Expression): Option[Predicate] = new V2ExpressionBuilder(e, true).buildPredicate()
}
