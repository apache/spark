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

import java.util.UUID

import scala.jdk.CollectionConverters._

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.analysis.RewriteRowLevelCommand
import org.apache.spark.sql.catalyst.expressions.{PredicateHelper, V2ExpressionUtils}
import org.apache.spark.sql.catalyst.plans.logical.{AppendData, InsertOnlyMerge, LocalRelation, LogicalPlan, OverwriteByExpression, OverwritePartitionsDynamic, ReplaceData, RowLevelWrite, WriteDelta}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.streaming.InternalOutputModes._
import org.apache.spark.sql.catalyst.util.WriteDeltaProjections
import org.apache.spark.sql.connector.catalog.{CatalogV2Util, Table}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.connector.write.{DeltaWriteBuilder, LogicalWriteInfoImpl, RequiresDistributionAndOrdering, SupportsColumnUpdates, SupportsDynamicOverwrite, SupportsOverwriteV2, SupportsTruncate, Write, WriteBuilder}
import org.apache.spark.sql.connector.write.RowLevelOperation.Command.UPDATE
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.execution.streaming.sources.{MicroBatchWrite, WriteToMicroBatchDataSource}
import org.apache.spark.sql.internal.connector.SupportsStreamingUpdateAsAppend
import org.apache.spark.sql.streaming.OutputMode
import org.apache.spark.sql.types.StructType
import org.apache.spark.util.ArrayImplicits._

/**
 * A rule that constructs logical writes.
 */
object V2Writes extends Rule[LogicalPlan] with PredicateHelper {

  import DataSourceV2Implicits._

  override def apply(plan: LogicalPlan): LogicalPlan = plan transformDown {
    case a @ AppendData(r: DataSourceV2Relation, query, options, _, _, None, _, _) =>
      val writeOptions = mergeOptions(options, r.options.asCaseSensitiveMap.asScala.toMap)
      val writeBuilder = newWriteBuilder(r, writeOptions, query.schema)
      val write = writeBuilder.build()
      val newQuery = DistributionAndOrderingUtils.prepareQuery(write, query, r.funCatalog)
      a.copy(write = Some(write), query = newQuery)

    case m @ InsertOnlyMerge(r: DataSourceV2Relation, query, _, None, _) =>
      val writeOptions = r.options.asCaseSensitiveMap.asScala.toMap
      val writeBuilder = newWriteBuilder(r, writeOptions, query.schema)
      val write = writeBuilder.build()
      val newQuery = DistributionAndOrderingUtils.prepareQuery(write, query, r.funCatalog)
      m.copy(write = Some(write), query = newQuery)

    case o @ OverwriteByExpression(
        r: DataSourceV2Relation, deleteExpr, query, options, _, _, None, _, _) =>
      // fail if any filter cannot be converted. correctness depends on removing all matching data.
      val acceptsObjects = r.acceptsObjectType
      val predicates = splitConjunctivePredicates(deleteExpr).flatMap { pred =>
        val predicate = DataSourceV2Strategy.translateFilterV2(pred, acceptsObjects)
        if (predicate.isEmpty) {
          throw QueryCompilationErrors.cannotTranslateExpressionToSourceFilterError(pred)
        }
        predicate
      }.toArray

      val table = r.table
      val writeOptions = mergeOptions(options, r.options.asCaseSensitiveMap.asScala.toMap)
      val writeBuilder = newWriteBuilder(r, writeOptions, query.schema)
      val write = writeBuilder match {
        case builder: SupportsTruncate if isTruncate(predicates) =>
          builder.truncate().build()
        case builder: SupportsOverwriteV2 if builder.canOverwrite(predicates) =>
          builder.overwrite(predicates).build()
        case _ =>
          throw QueryExecutionErrors.overwriteTableByUnsupportedExpressionError(table)
      }

      val newQuery = DistributionAndOrderingUtils.prepareQuery(write, query, r.funCatalog)
      o.copy(write = Some(write), query = newQuery)

    case o @ OverwritePartitionsDynamic(r: DataSourceV2Relation, query, options, _, _, None, _) =>
      val table = r.table
      val writeOptions = mergeOptions(options, r.options.asCaseSensitiveMap.asScala.toMap)
      val writeBuilder = newWriteBuilder(r, writeOptions, query.schema)
      val write = writeBuilder match {
        case builder: SupportsDynamicOverwrite =>
          builder.overwriteDynamicPartitions().build()
        case _ =>
          throw QueryExecutionErrors.dynamicPartitionOverwriteUnsupportedByTableError(table)
      }
      val newQuery = DistributionAndOrderingUtils.prepareQuery(write, query, r.funCatalog)
      o.copy(write = Some(write), query = newQuery)

    case WriteToMicroBatchDataSource(
        r: DataSourceV2Relation, query, queryId, options, outputMode, Some(batchId)) =>
      val table = r.table
      val writeOptions = mergeOptions(options, r.options.asCaseSensitiveMap.asScala.toMap)
      val writeBuilder = newWriteBuilder(
        r, writeOptions, query.schema, queryId = queryId, isStreaming = true)
      val write = buildWriteForMicroBatch(table, writeBuilder, outputMode)
      val microBatchWrite = new MicroBatchWrite(batchId, write.toStreaming)
      val customMetrics = write.supportedCustomMetrics.toImmutableArraySeq
      val newQuery = DistributionAndOrderingUtils.prepareQuery(write, query, r.funCatalog)
      WriteToDataSourceV2(Some(r), microBatchWrite, newQuery, customMetrics)

    case rd @ ReplaceData(r: DataSourceV2Relation, _, query, _, projections, _, _, None) =>
      val narrowRows = hasNarrowRows(rd)
      validateWriteRelation(rd, narrowRows)
      val (rowSchema, columnUpdateSchema) =
        writeSchemas(projections.rowProjection.schema, narrowRows)
      val metadataSchema = projections.metadataProjection.map(_.schema)
      val writeOptions = mergeOptions(Map.empty, r.options.asCaseSensitiveMap.asScala.toMap)
      val writeBuilder = newWriteBuilder(r, writeOptions, rowSchema, metadataSchema,
        columnUpdateSchema)
      val write = writeBuilder.build()
      validateColumnUpdateWrite(rd, write, narrowRows)
      val newQuery = DistributionAndOrderingUtils.prepareQuery(write, query, r.funCatalog)
      rd.copy(write = Some(write), query = newQuery)

    case wd @ WriteDelta(r: DataSourceV2Relation, _, query, _, projections, _, _, None) =>
      val narrowRows = hasNarrowRows(wd)
      validateWriteRelation(wd, narrowRows)
      val writeOptions = mergeOptions(Map.empty, r.options.asCaseSensitiveMap.asScala.toMap)
      val deltaWriteBuilder = newDeltaWriteBuilder(r, writeOptions, projections, narrowRows)
      val deltaWrite = deltaWriteBuilder.build()
      validateColumnUpdateWrite(wd, deltaWrite, narrowRows)
      val newQuery = DistributionAndOrderingUtils.prepareQuery(deltaWrite, query, r.funCatalog)
      wd.copy(write = Some(deltaWrite), query = newQuery)
  }

  /**
   * Whether a row-level write delivers narrow rows for updated, copied, and reinserted records:
   * an UPDATE whose operation mixes in `SupportsColumnUpdates` and declares at least one column.
   * This must match the writes whose write relation RewriteUpdateTable narrows, even when the
   * declared columns cover the whole table.
   */
  private[v2] def hasNarrowRows(write: RowLevelWrite): Boolean = write.operation match {
    case op: SupportsColumnUpdates => op.command == UPDATE && op.requiredDataAttributes.nonEmpty
    case _ => false
  }

  /**
   * Checks that the data columns of the write relation match the current operation: the declared
   * columns, in declared order, for a write that delivers narrow rows, and the data columns of the
   * original relation for any other write. A rule that replaces the operation after the rewrite can
   * break this, as can an operation whose `requiredDataAttributes()` changes between calls, and
   * the connector would then decode the rows with the wrong layout.
   */
  private def validateWriteRelation(rowLevelWrite: RowLevelWrite, narrowRows: Boolean): Unit = {
    val writeNames = RowLevelWrite.dataColumnNames(rowLevelWrite.table)
    val expectedNames = rowLevelWrite.operation match {
      case op: SupportsColumnUpdates if narrowRows =>
        RewriteRowLevelCommand.resolveRequiredDataAttrs(rowLevelWrite.originalTable, op)
          .map(_.name)
      case _ =>
        RowLevelWrite.dataColumnNames(rowLevelWrite.originalTable)
    }
    if (writeNames != expectedNames) {
      throw SparkException.internalError(
        s"The write relation of operation ${rowLevelWrite.operation.getClass.getName} has " +
          s"data columns ${writeNames.mkString("[", ", ", "]")}, but the operation expects " +
          s"${expectedNames.mkString("[", ", ", "]")}.")
    }
  }

  /**
   * Checks that the distribution and ordering of a write that delivers narrow rows reference only
   * columns passed to the write. Other columns stay in the query only until column pruning removes
   * them, so they are rejected here whether or not pruning ran.
   */
  private def validateColumnUpdateWrite(
      rowLevelWrite: RowLevelWrite,
      write: Write,
      narrowRows: Boolean): Unit = {
    write match {
      case w: RequiresDistributionAndOrdering if narrowRows =>
        val distribution =
          DistributionAndOrderingUtils.distributionExpressions(w.requiredDistribution)
        val unread = V2ExpressionUtils.unresolvableReferences(
          distribution ++ w.requiredOrdering.toImmutableArraySeq,
          LocalRelation(rowLevelWrite.references.toSeq))
        if (unread.nonEmpty) {
          throw QueryCompilationErrors.undeclaredWriteRequirementColumnsError(
            rowLevelWrite.operation.getClass.getName, unread)
        }
      case _ =>
    }
  }

  /**
   * Returns the `schema()` and `columnUpdateSchema()` of the write. Narrow rows are reported as
   * `columnUpdateSchema()`, and `schema()` covers only newly inserted rows, which is empty as only
   * UPDATE is narrowed and it inserts no new rows.
   */
  private def writeSchemas(
      rowSchema: StructType,
      narrowRows: Boolean): (StructType, Option[StructType]) = {
    if (narrowRows) (StructType(Nil), Some(rowSchema)) else (rowSchema, None)
  }

  private def mergeOptions(
      commandOptions: Map[String, String],
      dsOptions: Map[String, String]): Map[String, String] = {
    // for DataFrame API cases, same options are carried by both Command and DataSourceV2Relation
    // for SQL cases, options are only carried by DataSourceV2Relation
    assert(commandOptions == dsOptions || commandOptions.isEmpty || dsOptions.isEmpty)
    commandOptions ++ dsOptions
  }

  private def buildWriteForMicroBatch(
      table: Table,
      writeBuilder: WriteBuilder,
      outputMode: OutputMode): Write = {

    outputMode match {
      case Append =>
        writeBuilder.build()
      case Complete =>
        // TODO: we should do this check earlier when we have capability API.
        require(writeBuilder.isInstanceOf[SupportsTruncate],
          table.name + " does not support Complete mode.")
        writeBuilder.asInstanceOf[SupportsTruncate].truncate().build()
      case Update =>
        require(writeBuilder.isInstanceOf[SupportsStreamingUpdateAsAppend],
          table.name + " does not support Update mode.")
        writeBuilder.asInstanceOf[SupportsStreamingUpdateAsAppend].build()
    }
  }

  private def isTruncate(predicates: Array[Predicate]): Boolean = {
    predicates.length == 1 && predicates(0).name().equals("ALWAYS_TRUE")
  }

  private def schemaForWrite(relation: DataSourceV2Relation, schema: StructType): StructType =
    CatalogV2Util.schemaForConnector(relation.table, relation.catalog, schema)

  private def newWriteBuilder(
      relation: DataSourceV2Relation,
      writeOptions: Map[String, String],
      rowSchema: StructType,
      metadataSchema: Option[StructType] = None,
      columnUpdateSchema: Option[StructType] = None,
      queryId: String = UUID.randomUUID().toString,
      isStreaming: Boolean = false): WriteBuilder = {

    val info = LogicalWriteInfoImpl(
      queryId,
      schemaForWrite(relation, rowSchema),
      writeOptions.asOptions,
      rowIdSchema = None,
      metadataSchema.map(schemaForWrite(relation, _)),
      columnUpdateSchema.map(schemaForWrite(relation, _))).copy(isStreaming = isStreaming)
    relation.table.asWritable.newWriteBuilder(info)
  }

  private def newDeltaWriteBuilder(
      relation: DataSourceV2Relation,
      writeOptions: Map[String, String],
      projections: WriteDeltaProjections,
      narrowRows: Boolean,
      queryId: String = UUID.randomUUID().toString): DeltaWriteBuilder = {

    val (rowSchema, columnUpdateSchema) = writeSchemas(
      projections.rowProjection.map(_.schema).getOrElse(StructType(Nil)), narrowRows)
    val rowIdSchema = Some(projections.rowIdProjection.schema)
    val metadataSchema = projections.metadataProjection.map(_.schema)

    val info = LogicalWriteInfoImpl(
      queryId,
      schemaForWrite(relation, rowSchema),
      writeOptions.asOptions,
      rowIdSchema.map(schemaForWrite(relation, _)),
      metadataSchema.map(schemaForWrite(relation, _)),
      columnUpdateSchema.map(schemaForWrite(relation, _)))

    val writeBuilder = relation.table.asWritable.newWriteBuilder(info)
    assert(writeBuilder.isInstanceOf[DeltaWriteBuilder], s"$writeBuilder must be DeltaWriteBuilder")
    writeBuilder.asInstanceOf[DeltaWriteBuilder]
  }
}
