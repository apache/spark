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

package org.apache.spark.sql.execution.datasources

import java.util.Locale

import scala.collection.immutable.ListMap
import scala.collection.mutable
import scala.jdk.CollectionConverters._

import org.apache.hadoop.fs.Path

import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.PREDICATES
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{Row, SaveMode}
import org.apache.spark.sql.catalyst.{expressions, CatalystTypeConverters, InternalRow, QualifiedTableName, SQLConfHelper}
import org.apache.spark.sql.catalyst.CatalystTypeConverters.convertToScala
import org.apache.spark.sql.catalyst.analysis._
import org.apache.spark.sql.catalyst.analysis.NamedStreamingRelation
import org.apache.spark.sql.catalyst.catalog._
import org.apache.spark.sql.catalyst.encoders.ExpressionEncoder
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.{Inner, JoinType, LeftOuter, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.{AppendData, InsertIntoDir, InsertIntoStatement, LogicalPlan, Project, SubqueryAlias}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.streaming.{StreamingRelationV2, StreamingSourceIdentifyingName, Unassigned}
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.{CharVarcharReadNormalization, CharVarcharUtils, PushableExpression, TypeUtils}
import org.apache.spark.sql.classic.{SparkSession, Strategy}
import org.apache.spark.sql.connector.catalog.{SupportsRead, V1Table}
import org.apache.spark.sql.connector.catalog.TableCapability._
import org.apache.spark.sql.connector.expressions.{Expression => V2Expression, NullOrdering, SortDirection, SortOrder => V2SortOrder, SortValue}
import org.apache.spark.sql.connector.expressions.aggregate.{AggregateFunc, Aggregation}
import org.apache.spark.sql.connector.join.{JoinType => V2JoinType}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution
import org.apache.spark.sql.execution.{RowDataSourceScanExec, SparkPlan}
import org.apache.spark.sql.execution.command._
import org.apache.spark.sql.execution.datasources.jdbc.JDBCRelation
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.datasources.v2.{ExtractV2Table, PushedDownOperators}
import org.apache.spark.sql.execution.streaming.runtime.StreamingRelation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources
import org.apache.spark.sql.sources._
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.{PartitioningUtils => CatalystPartitioningUtils}
import org.apache.spark.sql.util.{CaseInsensitiveStringMap, SchemaUtils}
import org.apache.spark.unsafe.types.UTF8String

/**
 * Replaces generic operations with specific variants that are designed to work with Spark
 * SQL Data Sources.
 *
 * Note that, this rule must be run after `PreprocessTableCreation` and
 * `PreprocessTableInsertion`.
 */
object DataSourceAnalysis extends Rule[LogicalPlan] {

  def resolver: Resolver = conf.resolver

  // Visible for testing.
  def convertStaticPartitions(
      sourceAttributes: Seq[Attribute],
      providedPartitions: Map[String, Option[String]],
      targetAttributes: Seq[Attribute],
      targetPartitionSchema: StructType): Seq[NamedExpression] = {

    assert(providedPartitions.exists(_._2.isDefined))

    val staticPartitions = providedPartitions.flatMap {
      case (partKey, Some(partValue)) => (partKey, partValue) :: Nil
      case (_, None) => Nil
    }

    // The sum of the number of static partition columns and columns provided in the SELECT
    // clause needs to match the number of columns of the target table.
    if (staticPartitions.size + sourceAttributes.size != targetAttributes.size) {
      throw QueryCompilationErrors.insertMismatchedColumnNumberError(
        targetAttributes, sourceAttributes, staticPartitions.size)
    }

    if (providedPartitions.size != targetPartitionSchema.fields.length) {
      throw QueryCompilationErrors.insertMismatchedPartitionNumberError(
        targetPartitionSchema, providedPartitions.size)
    }

    staticPartitions.foreach {
      case (partKey, _) =>
        if (!targetPartitionSchema.fields.exists(field => resolver(field.name, partKey))) {
          throw QueryCompilationErrors.invalidPartitionColumnError(partKey, targetPartitionSchema)
        }
    }

    val partitionList = targetPartitionSchema.fields.map { field =>
      val potentialSpecs = staticPartitions.filter {
        case (partKey, partValue) => resolver(field.name, partKey)
      }
      if (potentialSpecs.isEmpty) {
        None
      } else if (potentialSpecs.size == 1) {
        val partValue = potentialSpecs.head._2
        Some(Alias(CatalystPartitioningUtils.castPartitionSpec(
          partValue, field.dataType, conf), field.name)())
      } else {
        throw QueryCompilationErrors.multiplePartitionColumnValuesSpecifiedError(
          field, potentialSpecs)
      }
    }

    // A static partition may not follow the first dynamic partition.
    val firstDynamic = partitionList.indexWhere(_.isEmpty)
    if (firstDynamic >= 0) {
      val staticAfterDynamic = partitionList.indexWhere(_.isDefined, firstDynamic)
      if (staticAfterDynamic >= 0) {
        throw QueryCompilationErrors.invalidOrderingForConstantValuePartitionColumnError(
          targetPartitionSchema.fields(staticAfterDynamic).name,
          targetPartitionSchema.fields(firstDynamic).name)
      }
    }

    assert(partitionList.take(staticPartitions.size).forall(_.isDefined))
    val projectList =
      sourceAttributes.take(targetAttributes.size - targetPartitionSchema.fields.length) ++
        partitionList.take(staticPartitions.size).map(_.get) ++
        sourceAttributes.takeRight(targetPartitionSchema.fields.length - staticPartitions.size)

    projectList
  }

  override def apply(plan: LogicalPlan): LogicalPlan = plan resolveOperators {
    case CreateTable(tableDesc, mode, None) if DDLUtils.isDatasourceTable(tableDesc) =>
      CreateTableHelper.createDataSourceTableCommand(tableDesc, mode)

    case CreateTable(tableDesc, mode, Some(query))
        if query.resolved && DDLUtils.isDatasourceTable(tableDesc) =>
      CreateDataSourceTableAsSelectCommand(tableDesc, mode, query, query.output.map(_.name))

    case InsertIntoStatement(l @ LogicalRelationWithTable(_: InsertableRelation, _),
        parts, _, query, overwrite, false, _, replaceCriteriaOpt, _)
        if parts.isEmpty && replaceCriteriaOpt.isEmpty =>
      InsertIntoDataSourceCommand(l, query, overwrite)

    case InsertIntoDir(_, storage, provider, query, overwrite)
      if query.resolved && provider.isDefined &&
        provider.get.toLowerCase(Locale.ROOT) != DDLUtils.HIVE_PROVIDER =>
      val outputPath = new Path(storage.locationUri.get)
      if (overwrite) DDLUtils.verifyNotReadPath(query, outputPath)

      InsertIntoDataSourceDirCommand(storage, provider.get, query, overwrite)

    case i @ InsertIntoStatement(l @ LogicalRelationWithTable(t: HadoopFsRelation, table),
        parts, _, query, overwrite, _, _, replaceCriteriaOpt, _)
        if query.resolved && replaceCriteriaOpt.isEmpty =>
      // If the InsertIntoTable command is for a partitioned HadoopFsRelation and
      // the user has specified static partitions, we add a Project operator on top of the query
      // to include those constant column values in the query result.
      //
      // Example:
      // Let's say that we have a table "t", which is created by
      // CREATE TABLE t (a INT, b INT, c INT) USING parquet PARTITIONED BY (b, c)
      // The statement of "INSERT INTO TABLE t PARTITION (b=2, c) SELECT 1, 3"
      // will be converted to "INSERT INTO TABLE t PARTITION (b, c) SELECT 1, 2, 3".
      //
      // Basically, we will put those partition columns having a assigned value back
      // to the SELECT clause. The output of the SELECT clause is organized as
      // normal_columns static_partitioning_columns dynamic_partitioning_columns.
      // static_partitioning_columns are partitioning columns having assigned
      // values in the PARTITION clause (e.g. b in the above example).
      // dynamic_partitioning_columns are partitioning columns that do not assigned
      // values in the PARTITION clause (e.g. c in the above example).
      val actualQuery = if (parts.exists(_._2.isDefined)) {
        val projectList = convertStaticPartitions(
          sourceAttributes = query.output,
          providedPartitions = parts,
          targetAttributes = l.output,
          targetPartitionSchema = t.partitionSchema)
        Project(projectList, query)
      } else {
        query
      }

      // Sanity check
      if (t.location.rootPaths.size != 1) {
        throw QueryCompilationErrors
          .cannotWriteDataToRelationsWithMultiplePathsError(t.location.rootPaths)
      }

      val outputPath = t.location.rootPaths.head
      val mode = if (overwrite) SaveMode.Overwrite else SaveMode.Append

      val partitionSchema = actualQuery.resolve(
        t.partitionSchema, t.sparkSession.sessionState.analyzer.resolver)
      val staticPartitions = parts.filter(_._2.nonEmpty).map { case (k, v) => k -> v.get }

      val insertCommand = InsertIntoHadoopFsRelationCommand(
        outputPath,
        staticPartitions,
        i.ifPartitionNotExists,
        partitionSchema,
        t.bucketSpec,
        t.fileFormat,
        t.options,
        actualQuery,
        mode,
        table,
        Some(t.location),
        actualQuery.output.map(_.name))

      // For dynamic partition overwrite, we do not delete partition directories ahead.
      // We write to staging directories and move to final partition directories after writing
      // job is done. So it is ok to have outputPath try to overwrite inputpath.
      if (overwrite && !insertCommand.dynamicPartitionOverwrite) {
        DDLUtils.verifyNotReadPath(actualQuery, outputPath, table)
      }
      insertCommand
  }
}


/**
 * Replaces [[UnresolvedCatalogRelation]] with concrete relation logical plans.
 *
 * TODO: we should remove the special handling for hive tables after completely making hive as a
 * data source.
 */
class FindDataSourceTable(sparkSession: SparkSession) extends Rule[LogicalPlan] {
  import FindDataSourceTable.{CachedParquetSettings, FieldLookup, inferredParquetSettings}
  import ParquetFileFormat.UuidInferenceSettings

  // Whether `cached` types its CHAR/VARCHAR columns differently from a relation built now from
  // `table`, the metadata the read received: CHAR/VARCHAR were first-class types
  // (spark.sql.preserveCharVarcharTypeInfo or spark.sql.charVarchar.standardSemantics.enabled) when
  // it was built and are not now, or the other way around. As `LogicalRelation.apply` types a
  // build, a build types a column as CHAR/VARCHAR only when `table` does and the current configs
  // make CHAR/VARCHAR first-class types: the metadata of a `DelegatingTable` keeps the declared
  // CHAR/VARCHAR types under every typing. A column that the catalog schema keeps as STRING with
  // CHAR/VARCHAR metadata is STRING in every build, so it never makes a relation stale. Without a
  // catalog schema, the relation is compared with the current configs.
  private def hasStaleCharVarcharTypes(
      cached: LogicalRelation,
      table: CatalogTable,
      fields: FieldLookup): Boolean = {
    lazy val firstClassTypes = conf.charVarcharFirstClassTypes
    cached.output.exists { attr =>
      CharVarcharUtils.getRawTypeString(attr.metadata).isDefined && {
        val builtFirstClass = if (table.schema.isEmpty) {
          Some(firstClassTypes)
        } else {
          fields.find(attr.name).map(f => CharVarcharUtils.hasCharVarchar(f.dataType) &&
            firstClassTypes)
        }
        builtFirstClass.exists(_ != CharVarcharUtils.hasCharVarchar(attr.dataType))
      }
    }
  }

  // The relation of a stale `cached` with the CHAR/VARCHAR typing of `table`, derived from it where
  // a new resolution would only repeat work: an InMemoryFileIndex, whose listing it keeps, a
  // CatalogFileIndex of the partitions the catalog tracks, whose file listing cache it keeps, or a
  // JDBC relation, whose partitions it keeps, so that it equals the cached relation again once the
  // typing returns and still matches a CACHE TABLE entry. None for other relations and file
  // indexes, and for a file index that types a CHAR/VARCHAR partition column, which are resolved
  // again.
  private def retypedRelation(
      cached: LogicalRelation,
      table: CatalogTable,
      fields: FieldLookup): Option[BaseRelation] = {
    def retype(schema: StructType): StructType = StructType(schema.map { field =>
      fields.find(field.name) match {
        case Some(f) if CharVarcharUtils.getRawTypeString(f.metadata).isDefined =>
          CharVarcharUtils.charVarcharField(field,
            firstClassTypes = CharVarcharUtils.hasCharVarchar(f.dataType),
            restoreDeclaredTypes = true)
        case _ => field
      }
    })
    if (table.schema.isEmpty) {
      None
    } else {
      cached.relation match {
        // A CatalogFileIndex reads only the table's identifier, location, storage properties and
        // partition columns, none of which re-typing the data columns changes.
        case fs: HadoopFsRelation if (fs.location.isInstanceOf[InMemoryFileIndex] ||
              fs.location.isInstanceOf[CatalogFileIndex]) &&
            retype(fs.partitionSchema) == fs.partitionSchema =>
          Some(fs.copy(dataSchema = retype(fs.dataSchema))(sparkSession))
        case jdbc: JDBCRelation =>
          Some(jdbc.copy(schema = retype(jdbc.schema))(jdbc.sparkSession, jdbc.databaseMetadata))
        case _ => None
      }
    }
  }

  private def readDataSourceTable(
      table: CatalogTable, extraOptions: CaseInsensitiveStringMap): LogicalPlan = {
    // A cached file relation may have been resolved with the UUID preview enabled.
    if (!conf.isUuidTypeEnabled && TypeUtils.containsUuid(table.schema)) {
      throw QueryCompilationErrors.unsupportedUuidTypeError()
    }
    val qualifiedTableName =
      QualifiedTableName(table.identifier.catalog.get, table.database, table.identifier.table)
    val catalog = sparkSession.sessionState.catalog
    val dsOptions = DataSourceUtils.generateDatasourceOptions(extraOptions, table)
    val readFileSourceTableCacheIgnoreOptions =
      SQLConf.get.getConf(SQLConf.READ_FILE_SOURCE_TABLE_CACHE_IGNORE_OPTIONS)
    val fields = new FieldLookup(table.schema, conf.resolver)
    // Parquet inference reads the session's settings, even while analysis uses the captured
    // SQLConf of a view or SQL function.
    def currentSettings: UuidInferenceSettings =
      ParquetFileFormat.uuidInferenceSettings(sparkSession.sessionState.conf)
    val cached = catalog.getCachedTable(qualifiedTableName) match {
      // Re-read the footer when case sensitivity or field-ID reads change: a different match
      // can expose a UUID annotation even if the cached schema contains only strings. A UUID
      // preview change also counts, but we record the preview only when the cached schema
      // contains UUID with the preview on or BINARY with it off.
      case stale: LogicalRelation if table.schema.isEmpty &&
          stale.getTagValue(inferredParquetSettings).exists(_.isStale(currentSettings)) =>
        null
      // The plan above the relation is resolved against its types, so a relation built under
      // other CHAR/VARCHAR typing is replaced by one with the types of a fresh build. It no longer
      // matches a CACHE TABLE entry made under the earlier typing, so the table is read from its
      // source rather than the cached data while the typing configs differ from the values it was
      // cached with. Once the configs return, the entry matches again only when the relation read
      // then equals the one it holds: a derived relation does, and so does one resolved again
      // that compares by value, while one resolved again that compares by reference, such as a
      // file relation over a MetadataLogFileIndex, no longer matches until the table is cached
      // again. A derived relation replaces the cached one only without a time-to-live of
      // the cache, whose expiry a write would restart, and only if the entry is still the one
      // read here: otherwise each read under the other typing derives it again.
      case stale: LogicalRelation if hasStaleCharVarcharTypes(stale, table, fields) =>
        retypedRelation(stale, table, fields) match {
          case Some(relation) =>
            val plan = LogicalRelation(relation, table)
            catalog.replaceCachedTable(qualifiedTableName, stale, plan)
            plan
          case None =>
            catalog.invalidateCachedTable(qualifiedTableName)
            null
        }
      case other => other
    }
    cached match {
      case null =>
        val dataSource =
          DataSource(
            sparkSession,
            // In older version(prior to 2.1) of Spark, the table schema can be empty and should be
            // inferred at runtime. We should still support it.
            userSpecifiedSchema = if (table.schema.isEmpty) None else Some(table.schema),
            partitionColumns = table.partitionColumnNames,
            bucketSpec = table.bucketSpec,
            className = table.provider.get,
            options = dsOptions,
            catalogTable = Some(table))
        def resolve(): LogicalRelation =
          LogicalRelation(dataSource.resolveRelation(checkFilesExist = false), table)

        val before = Option.when(table.schema.isEmpty)(currentSettings)
        val (plan, settings) = if (table.schema.isEmpty) {
          ParquetFileFormat.withUuidInferenceSettings(resolve())
        } else {
          (resolve(), Set.empty[UuidInferenceSettings])
        }
        plan.relation match {
          case fs: HadoopFsRelation if table.schema.isEmpty &&
              fs.fileFormat.isInstanceOf[ParquetFileFormat] =>
            val after = currentSettings
            // Do not cache across a settings change or combine incompatible inference runs.
            // If a setting changed and changed back, tag the values inference actually used.
            if (!before.contains(after) || settings.size > 1) {
              return plan
            }
            val applied = settings.headOption.getOrElse(after)
            val inferredType = if (applied.uuidTypeEnabled) UuidType else BinaryType
            // Only this type could have come from a UUID annotation under the applied preview.
            val dependsOnPreview = fs.dataSchema.existsRecursively(
              t => UserDefinedType.sqlType(t) == inferredType)
            plan.setTagValue(inferredParquetSettings, CachedParquetSettings(
              applied.caseSensitive, applied.useFieldId,
              Option.when(dependsOnPreview)(applied.uuidTypeEnabled)))
          case _ =>
        }
        catalog.cacheTable(qualifiedTableName, plan)
        plan

      // If readFileSourceTableCacheIgnoreOptions is false AND
      // the cached table relation's options differ from the new options:
      // 1. Create a new HadoopFsRelation with updated options
      // 2. Return a new LogicalRelation with the updated HadoopFsRelation
      // This ensures the relation reflects any changes in data source options.
      // Otherwise, leave the cached table relation as is
      case r @ LogicalRelation(fsRelation: HadoopFsRelation, _, _, _, _, _)
        if !readFileSourceTableCacheIgnoreOptions &&
          (new CaseInsensitiveStringMap(fsRelation.options.asJava) !=
          new CaseInsensitiveStringMap(dsOptions.asJava)) =>
        val newFsRelation = fsRelation.copy(options = dsOptions)(sparkSession)
        r.copy(relation = newFsRelation)

      case other => other
    }
  }

  private def getStreamingRelation(
    table: CatalogTable,
    extraOptions: CaseInsensitiveStringMap,
    sourceIdentifyingName: StreamingSourceIdentifyingName
  ): StreamingRelation = {
    val dsOptions = DataSourceUtils.generateDatasourceOptions(extraOptions, table)
    val dataSource = DataSource(
      SparkSession.active,
      className = table.provider.get,
      userSpecifiedSchema = Some(table.schema),
      options = dsOptions,
      catalogTable = Some(table),
      userSpecifiedStreamingSourceName = sourceIdentifyingName.toUserProvided)
    StreamingRelation(dataSource)
  }


  override def apply(plan: LogicalPlan): LogicalPlan = plan resolveOperators {
    case i @ InsertIntoStatement(UnresolvedCatalogRelation(tableMeta, options, false),
        _, _, _, _, _, _, _, _) if DDLUtils.isDatasourceTable(tableMeta) =>
      i.copy(table = readDataSourceTable(tableMeta, options))

    case i @ InsertIntoStatement(UnresolvedCatalogRelation(tableMeta, _, false),
        _, _, _, _, _, _, _, _) =>
      i.copy(table = DDLUtils.readHiveTable(tableMeta))

    case append @ AppendData(
        ExtractV2Table(V1Table(table: CatalogTable)), _, _, _, _, _, _, _) if !append.isByName =>
      InsertIntoStatement(UnresolvedCatalogRelation(table),
        table.partitionColumnNames.map(name => name -> None).toMap,
        Seq.empty, append.query, false, append.isByName)

    // Skip streaming UnresolvedCatalogRelation here - they're handled by the
    // NamedStreamingRelation case below to preserve the source identifying name.
    case unresolvedCatalogRelation: UnresolvedCatalogRelation
        if !unresolvedCatalogRelation.isStreaming =>
      val result = resolveUnresolvedCatalogRelation(unresolvedCatalogRelation)
      // We put the resolved relation into the [[AnalyzerBridgeState]] for
      // it to be later reused by the single-pass [[Resolver]] to avoid resolving the
      // relation metadata twice.
      AnalysisContext.get.getSinglePassResolverBridgeState.map { bridgeState =>
        bridgeState.catalogRelationsWithResolvedMetadata.put(unresolvedCatalogRelation, result)
      }
      result

    // Handle streaming UnresolvedCatalogRelation wrapped in NamedStreamingRelation
    // to preserve the source identifying name. With resolveOperators (bottom-up), the child
    // is processed first but doesn't match the case above due to the !isStreaming guard,
    // so the NamedStreamingRelation case here can match.
    // We pass the sourceIdentifyingName directly to getStreamingRelation.
    case named @ NamedStreamingRelation(u: UnresolvedCatalogRelation, sourceIdentifyingName) =>
      named.copy(child = getStreamingRelation(u.tableMeta, u.options, sourceIdentifyingName))

    // Handle NamedStreamingRelation wrapping SubqueryAlias(UnresolvedCatalogRelation)
    // - this happens when resolving streaming tables from catalogs where the table lookup
    // creates a SubqueryAlias wrapper around the UnresolvedCatalogRelation.
    case named @ NamedStreamingRelation(
        SubqueryAlias(alias, u: UnresolvedCatalogRelation), sourceIdentifyingName) =>
      val resolved = getStreamingRelation(u.tableMeta, u.options, sourceIdentifyingName)
      named.copy(child = SubqueryAlias(alias, resolved))

    // Fallback for streaming UnresolvedCatalogRelation that is NOT wrapped in
    // NamedStreamingRelation (e.g., from .readStream.table() API path).
    // The sourceIdentifyingName defaults to Unassigned.
    case u: UnresolvedCatalogRelation if u.isStreaming =>
      getStreamingRelation(u.tableMeta, u.options, Unassigned)

    case s @ StreamingRelationV2(
        _, _, table, extraOptions, _, _, _,
        Some(UnresolvedCatalogRelation(tableMeta, _, true)), name) =>
      import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Implicits._
      val v1Relation = getStreamingRelation(tableMeta, extraOptions, name)
      if (table.isInstanceOf[SupportsRead]
          && table.supportsAny(MICRO_BATCH_READ, CONTINUOUS_READ)) {
        s.copy(v1Relation = Some(v1Relation))
      } else {
        // Fallback to V1 relation
        v1Relation
      }
  }

  def resolveUnresolvedCatalogRelation(
      unresolvedCatalogRelation: UnresolvedCatalogRelation): LogicalPlan = {
    unresolvedCatalogRelation match {
      case UnresolvedCatalogRelation(tableMeta, options, false)
          if DDLUtils.isDatasourceTable(tableMeta) =>
        readDataSourceTable(tableMeta, options)

      case UnresolvedCatalogRelation(tableMeta, _, false) =>
        DDLUtils.readHiveTable(tableMeta)

      // For streaming, the sourceIdentifyingName defaults to Unassigned.
      // Callers that have a specific sourceIdentifyingName should call
      // getStreamingRelation directly instead of this method.
      case UnresolvedCatalogRelation(tableMeta, extraOptions, true) =>
        getStreamingRelation(tableMeta, extraOptions, Unassigned)
    }
  }
}

private[sql] object FindDataSourceTable {
  private case class CachedParquetSettings(
      caseSensitive: Boolean,
      useFieldId: Boolean,
      uuidTypeEnabled: Option[Boolean]) {
    def isStale(current: ParquetFileFormat.UuidInferenceSettings): Boolean = {
      caseSensitive != current.caseSensitive || useFieldId != current.useFieldId ||
        uuidTypeEnabled.exists(_ != current.uuidTypeEnabled)
    }
  }

  private val inferredParquetSettings =
    TreeNodeTag[CachedParquetSettings]("inferredParquetSettings")

  /**
   * Finds for a column name the field that `schema.find(f => resolver(f.name, name))` finds, for
   * the resolver of case-sensitive or case-insensitive analysis, without a scan of the whole schema
   * per name: the first lookup groups the fields by a key that two names share whenever the
   * resolver matches them, and the resolver then picks the first match in the group of the name.
   */
  class FieldLookup(schema: StructType, resolver: Resolver) {
    private lazy val fieldsByKey = schema.fields.toSeq.groupBy(f => key(f.name))

    // String.equalsIgnoreCase, the resolver of case-insensitive analysis, matches two names
    // without surrogates only when Character.toLowerCase(Character.toUpperCase(_)) maps their
    // characters to the same characters, and never matches a name with a surrogate with one
    // without, so the names with surrogates share one key, which no other name maps to. The
    // resolver of case-sensitive analysis matches only equal names, which share a key too.
    private def key(name: String): String = {
      if (name.exists(Character.isSurrogate)) {
        Character.MIN_SURROGATE.toString
      } else {
        name.map(c => Character.toLowerCase(Character.toUpperCase(c)))
      }
    }

    def find(name: String): Option[StructField] =
      fieldsByKey.getOrElse(key(name), Nil).find(f => resolver(f.name, name))
  }
}


/**
 * A Strategy for planning scans over data sources defined using the sources API.
 */
object DataSourceStrategy
  extends Strategy with Logging with CastSupport with PredicateHelper with SQLConfHelper {

  // Keep the source kinds that support scan-side normalization in sync with
  // ApplyCharTypePadding.isScanOwned, which omits the normalization projection for them.
  def apply(plan: LogicalPlan): Seq[execution.SparkPlan] = plan match {
    case PhysicalOperation(projects, filters, l @ LogicalRelationWithTable(t: CatalystScan, _)) =>
      pruneFilterProjectRaw(
        l,
        projects,
        filters,
        (requestedColumns, allPredicates, _) =>
          toCatalystRDD(l, requestedColumns, t.buildScan(requestedColumns, allPredicates))) :: Nil

    case PhysicalOperation(projects, filters,
                           l @ LogicalRelationWithTable(t: PrunedFilteredScan, _)) =>
      pruneFilterProject(
        l,
        projects,
        filters,
        (a, f) => toCatalystRDD(l, a, t.buildScan(a.map(_.name).toArray, f))) :: Nil

    case PhysicalOperation(projects, filters, l @ LogicalRelationWithTable(t: PrunedScan, _)) =>
      pruneFilterProject(
        l,
        projects,
        filters,
        (a, _) => toCatalystRDD(l, a, t.buildScan(a.map(_.name).toArray))) :: Nil

    // A TableScan returns every column and filters nothing, so the filters stay above the scan.
    // The scan normalizes only the columns that the query references, as a pruned scan does.
    case PhysicalOperation(projects, filters,
                           l @ LogicalRelationWithTable(baseRelation: TableScan, _))
        if l.charVarcharReadMode.isDefined =>
      val required = AttributeSet(projects.flatMap(_.references) ++ filters.flatMap(_.references))
      val normalization = l.charVarcharReadMode.flatMap { mode =>
        CharVarcharReadNormalization.fromScanOutput(mode, l.output, l.output, required.contains)
      }
      val scan = RowDataSourceScanExec(
        l.output,
        l.output.toStructType,
        Set.empty,
        Set.empty,
        PushedDownOperators(None, None, None, None, Seq.empty, Seq.empty, Seq.empty, None),
        toCatalystRDD(l, baseRelation.buildScan()),
        baseRelation,
        l.stream,
        None,
        normalization)
      val filtered = filters.reduceLeftOption(expressions.And)
        .map(execution.FilterExec(_, scan)).getOrElse(scan)
      (if (projects == l.output) filtered else execution.ProjectExec(projects, filtered)) :: Nil

    case l @ LogicalRelationWithTable(baseRelation: TableScan, _) =>
      RowDataSourceScanExec(
        l.output,
        l.output.toStructType,
        Set.empty,
        Set.empty,
        PushedDownOperators(None, None, None, None, Seq.empty, Seq.empty, Seq.empty, None),
        toCatalystRDD(l, baseRelation.buildScan()),
        baseRelation,
        l.stream,
        None,
        None) :: Nil

    case _ => Nil
  }

  // The normalization of the CHAR/VARCHAR values that a scan of `columns` returns, which the
  // scan applies to the rows the source returns.
  private def scanNormalization(
      relation: LogicalRelation,
      columns: Seq[Attribute]): Option[CharVarcharReadNormalization] = {
    relation.charVarcharReadMode.flatMap { mode =>
      CharVarcharReadNormalization.fromOutput(mode, columns)
    }
  }

  // Based on Public API.
  private def pruneFilterProject(
      relation: LogicalRelation,
      projects: Seq[NamedExpression],
      filterPredicates: Seq[Expression],
      scanBuilder: (Seq[Attribute], Array[Filter]) => RDD[InternalRow]) = {
    pruneFilterProjectRaw(
      relation,
      projects,
      filterPredicates,
      (requestedColumns, _, pushedFilters) => {
        scanBuilder(requestedColumns, pushedFilters.toArray)
      })
  }

  // Based on Catalyst expressions. The `scanBuilder` function accepts three arguments:
  //
  //  1. A `Seq[Attribute]`, containing all required column attributes. Used to handle relation
  //     traits that support column pruning (e.g. `PrunedScan` and `PrunedFilteredScan`).
  //
  //  2. A `Seq[Expression]` for `CatalystScan`: predicates the source may evaluate on raw
  //     values. A predicate that needs a normalized value stays above the scan.
  //
  //  3. A `Seq[Filter]`, containing all data source `Filter`s that are converted from (possibly a
  //     subset of) Catalyst filter expressions and can be handled by `relation`.  Used to handle
  //     relation traits (`CatalystScan` excluded) that support filter push-down (e.g.
  //     `PrunedFilteredScan` and `HadoopFsRelation`).
  //
  // Note that 2 and 3 shouldn't be used together.
  private def pruneFilterProjectRaw(
    relation: LogicalRelation,
    projects: Seq[NamedExpression],
    filterPredicates: Seq[Expression],
    scanBuilder: (Seq[Attribute], Seq[Expression], Seq[Filter]) => RDD[InternalRow]): SparkPlan = {

    val projectSet = AttributeSet(projects.flatMap(_.references))
    val filterSet = AttributeSet(filterPredicates.flatMap(_.references))

    val candidatePredicates = filterPredicates.map { _ transform {
      case a: AttributeReference => relation.attributeMap(a) // Match original case of attributes.
    }}

    val normalizedOutput = AttributeSet(CharVarcharReadNormalization.normalizedAttributes(
      CharVarcharReadNormalization.ofRelation(relation.charVarcharReadMode, relation.output),
      relation.output))
    def readsNormalized(p: Expression): Boolean = p.references.exists(normalizedOutput.contains)
    // A source can reject NULLs on a top-level CHAR/VARCHAR column without reading its value.
    // It must not compare raw values or use IS NULL to discard a non-null value before a check.
    val scanPredicates = candidatePredicates.filter {
      case expressions.IsNotNull(a: Attribute) if a.dataType.isInstanceOf[StringType] => true
      case p => !readsNormalized(p)
    }
    val (unhandledScanPredicates, pushedFilters, handledFilters) =
      selectFilters(relation.relation, scanPredicates)

    // Keep filters the source cannot handle and all predicates on normalized columns. Even if
    // the source handles IS NOT NULL, the scan must still read and check the non-null values.
    val unhandledPredicates = if (normalizedOutput.isEmpty) {
      unhandledScanPredicates
    } else {
      unhandledScanPredicates.filterNot(readsNormalized) ++
        candidatePredicates.filter(readsNormalized)
    }
    val filterCondition = unhandledPredicates.reduceLeftOption(expressions.And)

    if (projects.map(_.toAttribute) == projects &&
        projectSet.size == projects.size &&
        filterSet.subsetOf(projectSet)) {
      // When it is possible to just use column pruning to get the right projection and
      // when the columns of this projection are enough to evaluate all filter conditions,
      // just do a scan followed by a filter, with no extra project.
      val requestedColumns = projects
        // Safe due to if above.
        .asInstanceOf[Seq[Attribute]]
        // Match original case of attributes.
        .map(relation.attributeMap)

      val scan = RowDataSourceScanExec(
        requestedColumns,
        requestedColumns.toStructType,
        pushedFilters.toSet,
        handledFilters,
        PushedDownOperators(None, None, None, None, Seq.empty, Seq.empty, Seq.empty, None),
        scanBuilder(requestedColumns, scanPredicates, pushedFilters),
        relation.relation,
        relation.stream,
        relation.catalogTable.map(_.identifier),
        scanNormalization(relation, requestedColumns))
      filterCondition.map(execution.FilterExec(_, scan)).getOrElse(scan)
    } else {
      // A set of column attributes that are only referenced by pushed down filters.  We can
      // eliminate them from requested columns.
      val handledSet = {
        val handledPredicates = filterPredicates.filterNot(unhandledPredicates.contains)
        val unhandledSet = AttributeSet(unhandledPredicates.flatMap(_.references))
        AttributeSet(handledPredicates.flatMap(_.references)) --
          (projectSet ++ unhandledSet).map(relation.attributeMap)
      }
      // Don't request columns that are only referenced by pushed filters.
      val requestedColumns =
        (projectSet ++ filterSet -- handledSet).map(relation.attributeMap).toSeq

      val scan = RowDataSourceScanExec(
        requestedColumns,
        requestedColumns.toStructType,
        pushedFilters.toSet,
        handledFilters,
        PushedDownOperators(None, None, None, None, Seq.empty, Seq.empty, Seq.empty, None),
        scanBuilder(requestedColumns, scanPredicates, pushedFilters),
        relation.relation,
        relation.stream,
        relation.catalogTable.map(_.identifier),
        scanNormalization(relation, requestedColumns))
      execution.ProjectExec(
        projects, filterCondition.map(execution.FilterExec(_, scan)).getOrElse(scan))
    }
  }

  def translateJoinType(joinType: JoinType): Option[V2JoinType] = {
    joinType match {
      case Inner => Some(V2JoinType.INNER_JOIN)
      case LeftOuter => Some(V2JoinType.LEFT_OUTER_JOIN)
      case RightOuter => Some(V2JoinType.RIGHT_OUTER_JOIN)
      case _ => None
    }
  }

  /**
   * Convert RDD of Row into RDD of InternalRow with objects in catalyst types
   */
  private[this] def toCatalystRDD(
      relation: LogicalRelation,
      output: Seq[Attribute],
      rdd: RDD[Row]): RDD[InternalRow] = {
    DataSourceStrategy.toCatalystRDD(relation.relation, output, rdd)
  }

  /**
   * Convert RDD of Row into RDD of InternalRow with objects in catalyst types
   */
  private[this] def toCatalystRDD(relation: LogicalRelation, rdd: RDD[Row]): RDD[InternalRow] = {
    toCatalystRDD(relation, relation.output, rdd)
  }

  /**
   * The attribute name may differ from the one in the schema if the query analyzer
   * is case insensitive. We should change attribute names to match the ones in the schema,
   * so we do not need to worry about case sensitivity anymore.
   */
  protected[sql] def normalizeExprs(
      exprs: Seq[Expression],
      attributes: Seq[Attribute]): Seq[Expression] = {
    if (exprs.isEmpty) return exprs

    val attributeMap = AttributeMap(attributes.reverse.map(a => a -> a.name))
    exprs.map { e =>
      e transform {
        case a: AttributeReference =>
          a.withName(attributeMap.getOrElse(a, a.name))
      }
    }
  }

  def getPushedDownFilters(
      partitionColumns: Seq[Expression],
      normalizedFilters: Seq[Expression]): ExpressionSet = {
    if (partitionColumns.isEmpty) {
      ExpressionSet(Nil)
    } else {
      val partitionSet = AttributeSet(partitionColumns)
      val maxToStringFields = SQLConf.get.getConf(SQLConf.MAX_TO_STRING_FIELDS)
      val predicates = ExpressionSet(normalizedFilters
        .flatMap(extractPredicatesWithinOutputSet(_, partitionSet)))
      logInfo(log"Pruning directories with: ${MDC(PREDICATES,
        predicates.simpleString(maxToStringFields))}")
      predicates
    }
  }

  /**
   * Creates a collation aware filter if the input data type is string with non-default collation
   */
  private def collationAwareFilter(filter: sources.Filter, dataType: DataType): Filter = {
    if (!SchemaUtils.hasNonUTF8BinaryCollation(dataType)) {
      return filter
    }

    filter match {
      case sources.EqualTo(attribute, value) =>
        CollatedEqualTo(attribute, value, dataType)
      case sources.EqualNullSafe(attribute, value) =>
        CollatedEqualNullSafe(attribute, value, dataType)
      case sources.GreaterThan(attribute, value) =>
        CollatedGreaterThan(attribute, value, dataType)
      case sources.GreaterThanOrEqual(attribute, value) =>
        CollatedGreaterThanOrEqual(attribute, value, dataType)
      case sources.LessThan(attribute, value) =>
        CollatedLessThan(attribute, value, dataType)
      case sources.LessThanOrEqual(attribute, value) =>
        CollatedLessThanOrEqual(attribute, value, dataType)
      case sources.In(attribute, values) =>
        CollatedIn(attribute, values, dataType)
      case sources.StringStartsWith(attribute, value) =>
        CollatedStringStartsWith(attribute, value, dataType)
      case sources.StringEndsWith(attribute, value) =>
        CollatedStringEndsWith(attribute, value, dataType)
      case sources.StringContains(attribute, value) =>
        CollatedStringContains(attribute, value, dataType)
      case other =>
        other
    }
  }

  // A data source filter holds a string value as a java.lang.String, which replaces bytes that
  // are not valid UTF-8 with U+FFFD. The pushed filter would then compare against a different
  // value than the predicate does, and could skip matching rows.
  private def hasInvalidUTF8StringLiteral(predicate: Expression): Boolean = {
    def isInvalid(value: Any): Boolean = value match {
      case s: UTF8String => !s.isValid
      case _ => false
    }
    predicate match {
      case expressions.InSet(_, set) => set.exists(isInvalid)
      case _ => predicate.children.exists {
        case Literal(v, _) => isInvalid(v)
        case _ => false
      }
    }
  }

  private def translateLeafNodeFilter(
      predicate: Expression,
      pushableColumn: PushableColumnBase): Option[Filter] = predicate match {
    case _ if hasInvalidUTF8StringLiteral(predicate) => None

    case expressions.EqualTo(e @ pushableColumn(name), Literal(v, t)) =>
      Some(collationAwareFilter(sources.EqualTo(name, convertToScala(v, t)), e.dataType))
    case expressions.EqualTo(Literal(v, t), e @ pushableColumn(name)) =>
      Some(collationAwareFilter(sources.EqualTo(name, convertToScala(v, t)), e.dataType))

    case expressions.EqualNullSafe(e @ pushableColumn(name), Literal(v, t)) =>
      Some(collationAwareFilter(sources.EqualNullSafe(name, convertToScala(v, t)), e.dataType))
    case expressions.EqualNullSafe(Literal(v, t), e @ pushableColumn(name)) =>
      Some(collationAwareFilter(sources.EqualNullSafe(name, convertToScala(v, t)), e.dataType))

    case expressions.GreaterThan(e @ pushableColumn(name), Literal(v, t)) =>
      Some(collationAwareFilter(sources.GreaterThan(name, convertToScala(v, t)), e.dataType))
    case expressions.GreaterThan(Literal(v, t), e @ pushableColumn(name)) =>
      Some(collationAwareFilter(sources.LessThan(name, convertToScala(v, t)), e.dataType))

    case expressions.LessThan(e @ pushableColumn(name), Literal(v, t)) =>
      Some(collationAwareFilter(sources.LessThan(name, convertToScala(v, t)), e.dataType))
    case expressions.LessThan(Literal(v, t), e @ pushableColumn(name)) =>
      Some(collationAwareFilter(sources.GreaterThan(name, convertToScala(v, t)), e.dataType))

    case expressions.GreaterThanOrEqual(e @ pushableColumn(name), Literal(v, t)) =>
      Some(collationAwareFilter(sources.GreaterThanOrEqual(name, convertToScala(v, t)), e.dataType))
    case expressions.GreaterThanOrEqual(Literal(v, t), e @ pushableColumn(name)) =>
      Some(collationAwareFilter(sources.LessThanOrEqual(name, convertToScala(v, t)), e.dataType))

    case expressions.LessThanOrEqual(e @ pushableColumn(name), Literal(v, t)) =>
      Some(collationAwareFilter(sources.LessThanOrEqual(name, convertToScala(v, t)), e.dataType))
    case expressions.LessThanOrEqual(Literal(v, t), e @ pushableColumn(name)) =>
      Some(collationAwareFilter(sources.GreaterThanOrEqual(name, convertToScala(v, t)), e.dataType))

    case expressions.InSet(e @ pushableColumn(name), set) =>
      val toScala = CatalystTypeConverters.createToScalaConverter(e.dataType)
      Some(collationAwareFilter(sources.In(name, set.toArray.map(toScala)), e.dataType))

    // Because we only convert In to InSet in Optimizer when there are more than certain
    // items. So it is possible we still get an In expression here that needs to be pushed
    // down.
    case expressions.In(e @ pushableColumn(name), list) if list.forall(_.isInstanceOf[Literal]) =>
      val hSet = list.map(_.eval(EmptyRow))
      val toScala = CatalystTypeConverters.createToScalaConverter(e.dataType)
      Some(collationAwareFilter(sources.In(name, hSet.toArray.map(toScala)), e.dataType))

    case expressions.IsNull(pushableColumn(name)) =>
      Some(sources.IsNull(name))
    case expressions.IsNotNull(pushableColumn(name)) =>
      Some(sources.IsNotNull(name))
    case expressions.StartsWith(e @ pushableColumn(name), Literal(v: UTF8String, StringType)) =>
      Some(collationAwareFilter(sources.StringStartsWith(name, v.toString), e.dataType))

    case expressions.EndsWith(e @ pushableColumn(name), Literal(v: UTF8String, StringType)) =>
      Some(collationAwareFilter(sources.StringEndsWith(name, v.toString), e.dataType))

    case expressions.Contains(e @ pushableColumn(name), Literal(v: UTF8String, StringType)) =>
      Some(collationAwareFilter(sources.StringContains(name, v.toString), e.dataType))

    case expressions.Literal(true, BooleanType) =>
      Some(sources.AlwaysTrue)

    case expressions.Literal(false, BooleanType) =>
      Some(sources.AlwaysFalse)

    case e @ pushableColumn(name) if e.dataType.isInstanceOf[BooleanType] =>
      Some(sources.EqualTo(name, true))

    case _ => None
  }

  /**
   * Tries to translate a Catalyst [[Expression]] into data source [[Filter]].
   *
   * @return a `Some[Filter]` if the input [[Expression]] is convertible, otherwise a `None`.
   */
  protected[sql] def translateFilter(
      predicate: Expression, supportNestedPredicatePushdown: Boolean): Option[Filter] = {
    translateFilterWithMapping(predicate, None, supportNestedPredicatePushdown)
  }

  /**
   * Tries to translate a Catalyst [[Expression]] into data source [[Filter]].
   *
   * @param predicate The input [[Expression]] to be translated as [[Filter]]
   * @param translatedFilterToExpr An optional map from leaf node filter expressions to its
   *                               translated [[Filter]]. The map is used for rebuilding
   *                               [[Expression]] from [[Filter]].
   * @param nestedPredicatePushdownEnabled Whether nested predicate pushdown is enabled.
   * @return a `Some[Filter]` if the input [[Expression]] is convertible, otherwise a `None`.
   */
  protected[sql] def translateFilterWithMapping(
      predicate: Expression,
      translatedFilterToExpr: Option[mutable.HashMap[sources.Filter, Expression]],
      nestedPredicatePushdownEnabled: Boolean)
    : Option[Filter] = {
    predicate match {
      case expressions.And(left, right) =>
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
          leftFilter <- translateFilterWithMapping(
            left, translatedFilterToExpr, nestedPredicatePushdownEnabled)
          rightFilter <- translateFilterWithMapping(
            right, translatedFilterToExpr, nestedPredicatePushdownEnabled)
        } yield sources.And(leftFilter, rightFilter)

      case expressions.Or(left, right) =>
        for {
          leftFilter <- translateFilterWithMapping(
            left, translatedFilterToExpr, nestedPredicatePushdownEnabled)
          rightFilter <- translateFilterWithMapping(
            right, translatedFilterToExpr, nestedPredicatePushdownEnabled)
        } yield sources.Or(leftFilter, rightFilter)

      case expressions.Not(child) =>
        translateFilterWithMapping(child, translatedFilterToExpr, nestedPredicatePushdownEnabled)
          .map(sources.Not)

      case other =>
        val filter = translateLeafNodeFilter(other, PushableColumn(nestedPredicatePushdownEnabled))
        if (filter.isDefined && translatedFilterToExpr.isDefined) {
          translatedFilterToExpr.get(filter.get) = predicate
        }
        filter
    }
  }

  protected[sql] def rebuildExpressionFromFilter(
      filter: Filter,
      translatedFilterToExpr: mutable.HashMap[sources.Filter, Expression]): Expression = {
    filter match {
      case sources.And(left, right) =>
        expressions.And(rebuildExpressionFromFilter(left, translatedFilterToExpr),
          rebuildExpressionFromFilter(right, translatedFilterToExpr))
      case sources.Or(left, right) =>
        expressions.Or(rebuildExpressionFromFilter(left, translatedFilterToExpr),
          rebuildExpressionFromFilter(right, translatedFilterToExpr))
      case sources.Not(pred) =>
        expressions.Not(rebuildExpressionFromFilter(pred, translatedFilterToExpr))
      case other =>
        translatedFilterToExpr.getOrElse(other,
          throw QueryCompilationErrors.failedToRebuildExpressionError(filter))
    }
  }

  /**
   * Selects Catalyst predicate [[Expression]]s which are convertible into data source [[Filter]]s
   * and can be handled by `relation`.
   *
   * @return A triplet of `Seq[Expression]`, `Seq[Filter]`, and `Seq[Filter]` . The first element
   *         contains all Catalyst predicate [[Expression]]s that are either not convertible or
   *         cannot be handled by `relation`. The second element contains all converted data source
   *         [[Filter]]s that will be pushed down to the data source. The third element contains
   *         all [[Filter]]s that are completely filtered at the DataSource.
   */
  protected[sql] def selectFilters(
      relation: BaseRelation,
      predicates: Seq[Expression]): (Seq[Expression], Seq[Filter], Set[Filter]) = {

    // For conciseness, all Catalyst filter expressions of type `expressions.Expression` below are
    // called `predicate`s, while all data source filters of type `sources.Filter` are simply called
    // `filter`s.

    // A map from original Catalyst expressions to corresponding translated data source filters.
    // If a predicate is not in this map, it means it cannot be pushed down.
    val supportNestedPredicatePushdown = DataSourceUtils.supportNestedPredicatePushdown(relation)
    // SPARK-41636: we keep the order of the predicates to avoid CodeGenerator cache misses
    val translatedMap: Map[Expression, Filter] = ListMap(predicates.flatMap { p =>
      translateFilter(p, supportNestedPredicatePushdown).map(f => p -> f)
    }: _*)

    val pushedFilters: Seq[Filter] = translatedMap.values.toSeq

    // Catalyst predicate expressions that cannot be converted to data source filters.
    val nonconvertiblePredicates = predicates.filterNot(translatedMap.contains)

    // Data source filters that cannot be handled by `relation`. An unhandled filter means
    // the data source cannot guarantee the rows returned can pass the filter.
    // As a result we must return it so Spark can plan an extra filter operator.
    val unhandledFilters = relation.unhandledFilters(translatedMap.values.toArray).toSet
    val unhandledPredicates = translatedMap.filter { case (p, f) =>
      unhandledFilters.contains(f)
    }.keys
    val handledFilters = pushedFilters.toSet -- unhandledFilters

    (nonconvertiblePredicates ++ unhandledPredicates, pushedFilters, handledFilters)
  }

  /**
   * Translate aggregate expressions and group by expressions.
   *
   * @return translated aggregation.
   */
  protected[sql] def translateAggregation(
      aggregates: Seq[AggregateExpression], groupBy: Seq[Expression]): Option[Aggregation] = {

    def translate(e: Expression): Option[V2Expression] = e match {
      case PushableExpression(expr) => Some(expr)
      case _ => None
    }

    val translatedAggregates = aggregates.flatMap(translate).asInstanceOf[Seq[AggregateFunc]]
    val translatedGroupBys = groupBy.flatMap(translate)

    if (translatedAggregates.length != aggregates.length ||
      translatedGroupBys.length != groupBy.length) {
      return None
    }

    Some(new Aggregation(translatedAggregates.toArray, translatedGroupBys.toArray))
  }

  protected[sql] def translateSortOrders(sortOrders: Seq[SortOrder]): Seq[V2SortOrder] = {
    def translateSortOrder(sortOrder: SortOrder): Option[V2SortOrder] = sortOrder match {
      case SortOrder(PushableExpression(expr), directionV1, nullOrderingV1, _) =>
        val directionV2 = directionV1 match {
          case Ascending => SortDirection.ASCENDING
          case Descending => SortDirection.DESCENDING
        }
        val nullOrderingV2 = nullOrderingV1 match {
          case NullsFirst => NullOrdering.NULLS_FIRST
          case NullsLast => NullOrdering.NULLS_LAST
        }
        Some(SortValue(expr, directionV2, nullOrderingV2))
      case _ => None
    }

    sortOrders.flatMap(translateSortOrder)
  }

  /**
   * Expands struct equality predicates into additional field-level equality predicates
   * suitable for data source pushdown. The original predicates are preserved (not replaced)
   * so they serve as post-scan correctness filters.
   *
   * For `struct_col = struct_literal` or `struct_col <=> struct_literal`, generates:
   *   GetStructField(struct_col, i) = literal_field_i
   * for each non-null leaf field in the struct literal. Fields whose literal value is null
   * are NOT decomposed because pushing `field = null` would incorrectly filter out rows
   * (SQL `= null` is always false/null). Skipping null-valued fields is sound: the pushed
   * predicates form a weaker (superset) filter, and the original struct predicate retained
   * post-scan guarantees exact correctness.
   *
   * @param filters The original filter expressions.
   * @param conf The active SQLConf.
   * @return original filters ++ decomposed field-level equality filters.
   */
  protected[sql] def expandStructPredicatesForPushdown(
      filters: Seq[Expression],
      conf: SQLConf): Seq[Expression] = {
    if (!conf.structPredicateDecomposeEnabled) {
      return filters
    }
    val maxFields = conf.structPredicateDecomposeMaxFields
    val additional = mutable.ArrayBuffer.empty[Expression]
    filters.foreach {
      case expressions.EqualTo(left, right) =>
        decomposeStructEquality(left, right, maxFields).foreach(additional ++= _)
      case expressions.EqualNullSafe(left, right) =>
        decomposeStructEquality(left, right, maxFields).foreach(additional ++= _)
      case _ =>
    }
    if (additional.isEmpty) filters else filters ++ additional
  }

  /**
   * For a struct equality (either `=` or `<=>`), decomposes into field-level `EqualTo`
   * predicates for non-null literal fields. Returns None if the predicate is not
   * decomposable (not a struct equality against a foldable literal, or exceeds maxFields).
   */
  private def decomposeStructEquality(
      left: Expression,
      right: Expression,
      maxFields: Int): Option[Seq[Expression]] = {
    val (col, lit) = (left, right) match {
      case (l, r) if r.foldable && r.dataType.isInstanceOf[StructType] &&
        l.dataType.isInstanceOf[StructType] => (l, r)
      case (l, r) if l.foldable && l.dataType.isInstanceOf[StructType] &&
        r.dataType.isInstanceOf[StructType] => (r, l)
      case _ => return None
    }
    val st = lit.dataType.asInstanceOf[StructType]
    if (totalLeafFields(st) > maxFields) return None
    val litValue = lit.eval(EmptyRow)
    if (litValue == null) return None  // whole struct is null, nothing to push
    val litRow = litValue.asInstanceOf[InternalRow]
    val fieldPreds = extractFieldPredicates(col, litRow, st)
    if (fieldPreds.isEmpty) None else Some(fieldPreds)
  }

  /**
   * Recursively extracts field-level EqualTo predicates for all leaf (non-struct) fields
   * whose literal value is non-null.
   */
  private def extractFieldPredicates(
      col: Expression,
      litRow: InternalRow,
      st: StructType): Seq[Expression] = {
    val buf = mutable.ArrayBuffer.empty[Expression]
    st.fields.indices.foreach { i =>
      val field = st.fields(i)
      val fieldExpr = GetStructField(col, i)
      field.dataType match {
        case nested: StructType =>
          if (!litRow.isNullAt(i)) {
            val nestedRow = litRow.getStruct(i, nested.length)
            buf ++= extractFieldPredicates(fieldExpr, nestedRow, nested)
          }
          // if litRow.isNullAt(i), skip entire nested struct (sound over-approximation)
        case dt =>
          if (!litRow.isNullAt(i)) {
            val litVal = litRow.get(i, dt)
            buf += expressions.EqualTo(fieldExpr, Literal(litVal, dt))
          }
          // null-valued field: do NOT push `field = null` (unsound)
      }
    }
    buf.toSeq
  }

  /** Counts total leaf (non-struct) fields recursively. */
  private def totalLeafFields(st: StructType): Int = {
    st.fields.iterator.map { f =>
      f.dataType match {
        case s: StructType => totalLeafFields(s)
        case _ => 1
      }
    }.sum
  }

  /**
   * Convert RDD of Row into RDD of InternalRow with objects in catalyst types
   */
  private[sql] def toCatalystRDD(
      relation: BaseRelation,
      output: Seq[Attribute],
      rdd: RDD[Row]): RDD[InternalRow] = {
    if (relation.needConversion) {
      val toRow =
        ExpressionEncoder(DataTypeUtils.fromAttributes(output), lenient = true).createSerializer()
      rdd.mapPartitions { iterator =>
        iterator.map(toRow)
      }
    } else {
      rdd.asInstanceOf[RDD[InternalRow]]
    }
  }
}

/**
 * Find the column name of an expression that can be pushed down.
 */
abstract class PushableColumnBase {
  val nestedPredicatePushdownEnabled: Boolean

  def unapply(e: Expression): Option[String] = {
    import org.apache.spark.sql.connector.catalog.CatalogV2Implicits.MultipartIdentifierHelper
    if (nestedPredicatePushdownEnabled) {
      extractNestedCol(e).map(_.quoted)
    } else {
      extractTopLevelCol(e)
    }
  }

  private def extractTopLevelCol(e: Expression): Option[String] = e match {
    // Attribute that contains dot "." in name is supported only when nested predicate pushdown
    // is enabled.
    case a: Attribute if !a.name.contains(".") => Some(a.name)
    case _ => None
  }

  private def extractNestedCol(e: Expression): Option[Seq[String]] = e match {
    case a: Attribute => Some(Seq(a.name))
    case s: GetStructField =>
      extractNestedCol(s.child).map(_ :+ s.childSchema(s.ordinal).name)
    case _ => None
  }
}

object PushableColumn {
  def apply(nestedPredicatePushdownEnabled: Boolean): PushableColumnBase = {
    if (nestedPredicatePushdownEnabled) {
      PushableColumnAndNestedColumn
    } else {
      PushableColumnWithoutNestedColumn
    }
  }
}

object PushableColumnAndNestedColumn extends PushableColumnBase {
  override val nestedPredicatePushdownEnabled = true
}

object PushableColumnWithoutNestedColumn extends PushableColumnBase {
  override val nestedPredicatePushdownEnabled = false
}
