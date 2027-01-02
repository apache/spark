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

import scala.jdk.CollectionConverters._

import org.apache.spark.{SparkEnv, SparkException, TaskContext}
import org.apache.spark.internal.{Logging, LogKeys}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.{InternalRow, ProjectingInternalRow}
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException
import org.apache.spark.sql.catalyst.expressions.{Attribute, Literal}
import org.apache.spark.sql.catalyst.plans.logical.{AppendData, LogicalPlan, OverwriteByExpression, TableSpec, UnaryNode}
import org.apache.spark.sql.catalyst.transactions.TransactionUtils
import org.apache.spark.sql.catalyst.util.{removeInternalMetadata, CharVarcharUtils, ReplaceDataProjections, WriteDeltaProjections}
import org.apache.spark.sql.catalyst.util.RowDeltaUtils.{COPY_OPERATION, DELETE_OPERATION, INSERT_OPERATION, REINSERT_OPERATION, UPDATE_OPERATION}
import org.apache.spark.sql.connector.catalog.{CatalogV2Util, Column, Identifier, StagedTable, StagingTableCatalog, Table, TableCatalog, TableInfo, TableWritePrivilege, WriteDistributionMode}
import org.apache.spark.sql.connector.catalog.transactions.Transaction
import org.apache.spark.sql.connector.expressions.{SortOrder => V2SortOrder, Transform}
import org.apache.spark.sql.connector.metric.CustomMetric
import org.apache.spark.sql.connector.write.{BatchWrite, DataWriter, DataWriterFactory, DeleteSummary, DeleteSummaryImpl, DeltaWrite, DeltaWriter, InsertSummary, InsertSummaryImpl, MergeSummary, MergeSummaryImpl, PhysicalWriteInfoImpl, RowLevelOperation, RowLevelOperationTable, UpdateSummary, UpdateSummaryImpl, Write, WriterCommitMessage, WriteSummary}
import org.apache.spark.sql.connector.write.RowLevelOperation.Command._
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.execution.{EmptyRDDWithPartitions, QueryExecution, SparkPlan, SQLExecution, UnaryExecNode}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.metric.{CustomMetrics, SQLLastAttemptMetric, SQLLastAttemptMetrics, SQLMetric, SQLMetrics}
import org.apache.spark.sql.execution.streaming.sources.MicroBatchWrite
import org.apache.spark.sql.internal.connector.{ColumnarInputDataWriter, SupportsColumnarInput}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.sql.util.SchemaValidationMode.PROHIBIT_CHANGES
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.Utils

/**
 * Deprecated logical plan for writing data into data source v2. This is being replaced by more
 * specific logical plans, like [[org.apache.spark.sql.catalyst.plans.logical.AppendData]].
 */
@deprecated("Use specific logical plans like AppendData instead", "2.4.0")
case class WriteToDataSourceV2(
    relation: Option[DataSourceV2Relation],
    batchWrite: BatchWrite,
    query: LogicalPlan,
    customMetrics: Seq[CustomMetric]) extends UnaryNode {
  override def child: LogicalPlan = query
  override def output: Seq[Attribute] = Nil
  override protected def withNewChildInternal(newChild: LogicalPlan): WriteToDataSourceV2 =
    copy(query = newChild)
}

/**
 * Physical plan node for v2 create table as select when the catalog does not support staging
 * the table creation.
 *
 * A new table will be created using the schema of the query, and rows from the query are appended.
 * If either table creation or the append fails, the table will be deleted. This implementation is
 * not atomic; for an atomic variant for catalogs that support the appropriate features, see
 * CreateTableAsSelectStagingExec.
 */
case class CreateTableAsSelectExec(
    override val output: Seq[Attribute],
    catalog: TableCatalog,
    ident: Identifier,
    partitioning: Seq[Transform],
    query: LogicalPlan,
    tableSpec: TableSpec,
    writeOptions: Map[String, String],
    ifNotExists: Boolean,
    writeDistributionMode: WriteDistributionMode,
    writeOrdering: Seq[V2SortOrder],
    transaction: Option[Transaction] = None)
  extends V2CreateTableAsSelectBaseExec with TransactionalExec {

  override def withTransaction(txn: Option[Transaction]): CreateTableAsSelectExec =
    copy(transaction = txn)

  val properties = CatalogV2Util.convertTableProperties(tableSpec)

  override protected def run(): Seq[InternalRow] = {
    if (catalog.tableExists(ident)) {
      if (ifNotExists) {
        return Seq(InternalRow(0L, 0L))
      }
      throw QueryCompilationErrors.tableAlreadyExistsError(ident)
    }
    val tableInfo = new TableInfo.Builder()
      .withColumns(getV2Columns(query.schema, catalog.useNullableQuerySchema))
      .withPartitions(partitioning.toArray)
      .withProperties(properties.asJava)
      .withWriteDistributionMode(writeDistributionMode)
      .withWriteOrdering(writeOrdering.toArray)
      .build()
    val table = Option(catalog.createTable(ident, tableInfo))
      .getOrElse(loadTableForInsert(catalog, ident, writeOptions))
    val result = writeToTable(catalog, table, writeOptions, ident, query, overwrite = false)
    transaction.foreach(TransactionUtils.commit)
    result
  }
}

/**
 * Physical plan node for v2 create table as select, when the catalog is determined to support
 * staging table creation.
 *
 * A new table will be created using the schema of the query, and rows from the query are appended.
 * The CTAS operation is atomic. The creation of the table is staged and the commit of the write
 * should bundle the commitment of the metadata and the table contents in a single unit. If the
 * write fails, the table is instructed to roll back all staged changes.
 */
case class AtomicCreateTableAsSelectExec(
    override val output: Seq[Attribute],
    catalog: StagingTableCatalog,
    ident: Identifier,
    partitioning: Seq[Transform],
    query: LogicalPlan,
    tableSpec: TableSpec,
    writeOptions: Map[String, String],
    ifNotExists: Boolean,
    writeDistributionMode: WriteDistributionMode,
    writeOrdering: Seq[V2SortOrder])
  extends V2CreateTableAsSelectBaseExec {

  val properties = CatalogV2Util.convertTableProperties(tableSpec)

  override val metrics: Map[String, SQLMetric] =
    DataSourceV2Utils.commitMetrics(sparkContext, catalog)

  override protected def run(): Seq[InternalRow] = {
    if (catalog.tableExists(ident)) {
      if (ifNotExists) {
        return Seq(InternalRow(0L, 0L))
      }
      throw QueryCompilationErrors.tableAlreadyExistsError(ident)
    }
    val tableInfo = new TableInfo.Builder()
      .withColumns(getV2Columns(query.schema, catalog.useNullableQuerySchema))
      .withPartitions(partitioning.toArray)
      .withProperties(properties.asJava)
      .withWriteDistributionMode(writeDistributionMode)
      .withWriteOrdering(writeOrdering.toArray)
      .build()
    val stagedTable = Option(catalog.stageCreate(ident, tableInfo)
    ).getOrElse(loadTableForInsert(catalog, ident, writeOptions))
    writeToTable(catalog, stagedTable, writeOptions, ident, query, overwrite = false)
  }
}

/**
 * Physical plan node for v2 replace table as select when the catalog does not support staging
 * table replacement.
 *
 * A new table will be created using the schema of the query, and rows from the query are appended.
 * If the table exists, its contents and schema should be replaced with the schema and the contents
 * of the query. This is a non-atomic implementation that drops the table and then runs non-atomic
 * CTAS. For an atomic implementation for catalogs with the appropriate support, see
 * ReplaceTableAsSelectStagingExec.
 */
case class ReplaceTableAsSelectExec(
    override val output: Seq[Attribute],
    catalog: TableCatalog,
    ident: Identifier,
    partitioning: Seq[Transform],
    query: LogicalPlan,
    tableSpec: TableSpec,
    writeOptions: Map[String, String],
    orCreate: Boolean,
    invalidateCache: (TableCatalog, Identifier) => Unit,
    writeDistributionMode: WriteDistributionMode,
    writeOrdering: Seq[V2SortOrder],
    transaction: Option[Transaction] = None)
  extends V2CreateTableAsSelectBaseExec with TransactionalExec {

  override def withTransaction(txn: Option[Transaction]): ReplaceTableAsSelectExec =
    copy(transaction = txn)

  val properties = CatalogV2Util.convertTableProperties(tableSpec)

  override protected def run(): Seq[InternalRow] = {
    // Note that this operation is potentially unsafe, but these are the strict semantics of
    // RTAS if the catalog does not support atomic operations.
    //
    // There are numerous cases we concede to where the table will be dropped and irrecoverable:
    //
    // 1. Creating the new table fails,
    // 2. Writing to the new table fails,
    // 3. The table returned by catalog.createTable doesn't support writing.
    //
    // RTAS must refresh and pin versions in query to read from original table versions instead of
    // newly created empty table that is meant to serve as target for append/overwrite
    val refreshedQuery = V2TableRefreshUtil.refresh(
      session,
      query,
      versionedOnly = true,
      schemaValidationMode = PROHIBIT_CHANGES,
      transaction = transaction)
    if (catalog.tableExists(ident)) {
      invalidateCache(catalog, ident)
      catalog.dropTable(ident)
    } else if (!orCreate) {
      throw QueryCompilationErrors.cannotReplaceMissingTableError(
        ident,
        CatalogV2Util.searchPathForTableIdentifier(catalog, ident))
    }
    val tableInfo = new TableInfo.Builder()
      .withColumns(getV2Columns(refreshedQuery.schema, catalog.useNullableQuerySchema))
      .withPartitions(partitioning.toArray)
      .withProperties(properties.asJava)
      .withWriteDistributionMode(writeDistributionMode)
      .withWriteOrdering(writeOrdering.toArray)
      .build()
    val table = Option(catalog.createTable(ident, tableInfo))
      .getOrElse(loadTableForInsert(catalog, ident, writeOptions))
    val result = writeToTable(
      catalog, table, writeOptions, ident, refreshedQuery,
      overwrite = true, refreshPhaseEnabled = false)
    transaction.foreach(TransactionUtils.commit)
    result
  }
}

/**
 *
 * Physical plan node for v2 replace table as select when the catalog supports staging
 * table replacement.
 *
 * A new table will be created using the schema of the query, and rows from the query are appended.
 * If the table exists, its contents and schema should be replaced with the schema and the contents
 * of the query. This implementation is atomic. The table replacement is staged, and the commit
 * operation at the end should perform the replacement of the table's metadata and contents. If the
 * write fails, the table is instructed to roll back staged changes and any previously written table
 * is left untouched.
 */
case class AtomicReplaceTableAsSelectExec(
    override val output: Seq[Attribute],
    catalog: StagingTableCatalog,
    ident: Identifier,
    partitioning: Seq[Transform],
    query: LogicalPlan,
    tableSpec: TableSpec,
    writeOptions: Map[String, String],
    orCreate: Boolean,
    invalidateCache: (TableCatalog, Identifier) => Unit,
    writeDistributionMode: WriteDistributionMode,
    writeOrdering: Seq[V2SortOrder])
  extends V2CreateTableAsSelectBaseExec {

  val properties = CatalogV2Util.convertTableProperties(tableSpec)

  override val metrics: Map[String, SQLMetric] =
    DataSourceV2Utils.commitMetrics(sparkContext, catalog)

  override protected def run(): Seq[InternalRow] = {
    val columns = getV2Columns(query.schema, catalog.useNullableQuerySchema)
    if (catalog.tableExists(ident)) {
      invalidateCache(catalog, ident)
    }
    val staged = if (orCreate) {
      val tableInfo = new TableInfo.Builder()
        .withColumns(columns)
        .withPartitions(partitioning.toArray)
        .withProperties(properties.asJava)
        .withWriteDistributionMode(writeDistributionMode)
        .withWriteOrdering(writeOrdering.toArray)
        .build()
      catalog.stageCreateOrReplace(ident, tableInfo)
    } else if (catalog.tableExists(ident)) {
      try {
        val tableInfo = new TableInfo.Builder()
          .withColumns(columns)
          .withPartitions(partitioning.toArray)
          .withProperties(properties.asJava)
          .withWriteDistributionMode(writeDistributionMode)
          .withWriteOrdering(writeOrdering.toArray)
          .build()
        catalog.stageReplace(ident, tableInfo)
      } catch {
        case e: NoSuchTableException =>
          throw QueryCompilationErrors.cannotReplaceMissingTableError(
            ident,
            CatalogV2Util.searchPathForTableIdentifier(catalog, ident),
            Some(e))
      }
    } else {
      throw QueryCompilationErrors.cannotReplaceMissingTableError(
        ident,
        CatalogV2Util.searchPathForTableIdentifier(catalog, ident))
    }
    val table = Option(staged).getOrElse(loadTableForInsert(catalog, ident, writeOptions))
    writeToTable(catalog, table, writeOptions, ident, query, overwrite = true)
  }
}

/**
 * Physical plan node for append into a v2 table.
 *
 * Rows in the output data set are appended.
 */
case class AppendDataExec(
    override val output: Seq[Attribute],
    query: SparkPlan,
    refreshCache: () => Unit,
    write: Write,
    tableName: String,
    transaction: Option[Transaction] = None) extends V2ExistingTableWriteExec {
  override def withTransaction(txn: Option[Transaction]): AppendDataExec = copy(transaction = txn)
  override protected def withNewChildInternal(newChild: SparkPlan): AppendDataExec =
    copy(query = newChild)

  override protected def getWriteSummary(): Option[WriteSummary] =
    Some(InsertSummaryImpl(numInsertedRows = numOutputRowsMetric.value))
}

/**
 * Physical plan for an insert-only MERGE rewrite. Behaves like [[AppendDataExec]] but emits a
 * [[org.apache.spark.sql.connector.write.MergeSummary]] so commit metadata reports the operation
 * as a MERGE, with all output rows accounted for as inserts.
 */
case class InsertOnlyMergeExec(
    override val output: Seq[Attribute],
    query: SparkPlan,
    refreshCache: () => Unit,
    write: Write,
    tableName: String,
    transaction: Option[Transaction] = None) extends V2ExistingTableWriteExec {
  override def withTransaction(txn: Option[Transaction]): InsertOnlyMergeExec =
    copy(transaction = txn)
  override protected def withNewChildInternal(newChild: SparkPlan): InsertOnlyMergeExec =
    copy(query = newChild)

  override protected def getWriteSummary(): Option[WriteSummary] =
    Some(MergeSummaryImpl(
      numTargetRowsCopied = 0L,
      numTargetRowsDeleted = 0L,
      numTargetRowsUpdated = 0L,
      numTargetRowsInserted = numOutputRowsMetric.value,
      numTargetRowsMatchedUpdated = 0L,
      numTargetRowsMatchedDeleted = 0L,
      numTargetRowsNotMatchedBySourceUpdated = 0L,
      numTargetRowsNotMatchedBySourceDeleted = 0L))
}

/**
 * Physical plan node for overwrite into a v2 table.
 *
 * Overwrites data in a table matched by a set of filters. Rows matching all of the filters will be
 * deleted and rows in the output data set are appended.
 *
 * This plan is used to implement SaveMode.Overwrite. The behavior of SaveMode.Overwrite is to
 * truncate the table -- delete all rows -- and append the output data set. This uses the filter
 * AlwaysTrue to delete all rows.
 */
case class OverwriteByExpressionExec(
    override val output: Seq[Attribute],
    query: SparkPlan,
    refreshCache: () => Unit,
    write: Write,
    tableName: String,
    transaction: Option[Transaction] = None) extends V2ExistingTableWriteExec {
  override def withTransaction(txn: Option[Transaction]): OverwriteByExpressionExec =
    copy(transaction = txn)
  override protected def withNewChildInternal(newChild: SparkPlan): OverwriteByExpressionExec =
    copy(query = newChild)

  override protected def outputRows(
      writeSummary: Option[WriteSummary]): Seq[InternalRow] = insertOutputRows
}

/**
 * Physical plan node for dynamic partition overwrite into a v2 table.
 *
 * Dynamic partition overwrite is the behavior of Hive INSERT OVERWRITE ... PARTITION queries, and
 * Spark INSERT OVERWRITE queries when spark.sql.sources.partitionOverwriteMode=dynamic. Each
 * partition in the output data set replaces the corresponding existing partition in the table or
 * creates a new partition. Existing partitions for which there is no data in the output data set
 * are not modified.
 */
case class OverwritePartitionsDynamicExec(
    override val output: Seq[Attribute],
    query: SparkPlan,
    refreshCache: () => Unit,
    write: Write,
    tableName: String,
    transaction: Option[Transaction] = None) extends V2ExistingTableWriteExec {
  override def withTransaction(txn: Option[Transaction]): OverwritePartitionsDynamicExec =
    copy(transaction = txn)
  override protected def withNewChildInternal(newChild: SparkPlan): OverwritePartitionsDynamicExec =
    copy(query = newChild)

  override protected def outputRows(
      writeSummary: Option[WriteSummary]): Seq[InternalRow] = insertOutputRows
}

/**
 * Physical plan node to replace data in existing tables.
 *
 * When the projections include a column update projection, UPDATE and COPY rows are projected
 * with it and reach `DataWriter.writeColumnUpdate` in the layout of
 * `LogicalWriteInfo.columnUpdateSchema()`, and the row projection covers only INSERT rows. A node
 * that replaces this one must do the same, or not replace this node.
 */
case class ReplaceDataExec(
    override val output: Seq[Attribute],
    query: SparkPlan,
    refreshCache: () => Unit,
    projections: ReplaceDataProjections,
    write: Write,
    rowLevelCommand: RowLevelOperation.Command,
    tableName: String,
    transaction: Option[Transaction] = None) extends RowLevelWriteExec {

  override def writingTask: WritingSparkTask[_] = {
    if (projections.metadataProjection.isDefined) {
      DataAndMetadataWritingSparkTask(projections, sparkMetrics)
    } else {
      DataWithProjectionWritingSparkTask(projections, sparkMetrics)
    }
  }

  override def withTransaction(txn: Option[Transaction]): ReplaceDataExec = copy(transaction = txn)
  override protected def withNewChildInternal(newChild: SparkPlan): ReplaceDataExec = {
    copy(query = newChild)
  }

  override protected def getDeleteSummary(): Option[DeleteSummaryImpl] = {
    // DELETE ReplaceData plans filter out the deleted rows early in the plan, and they don't
    // reach this node. We need to calculate this value as numScannedRows - numCopiedRows.
    val numScannedRows = collectFirst(query) {
      case b: BatchScanExec if b.table.isInstanceOf[RowLevelOperationTable] =>
        getMetricValue(b.metrics, "numOutputRows")
    }
    val numCopiedRows = getMetricValue(sparkMetrics, "numCopiedRows")
    val numDeletedRows = if (numCopiedRows >= 0 && numScannedRows.exists(_ >= numCopiedRows)) {
      numScannedRows.get - numCopiedRows
    } else {
      // One of the metrics couldn't be found, or the scan count is below the copied count because
      // the scan metric wasn't fully updated. Either way, mark numDeletedRows as not found.
      -1L
    }

    // SQLMetric.set is a no-op if value is -1, leaving the metric in its invalid state.
    sparkMetrics("numDeletedRows").set(numDeletedRows)
    super.getDeleteSummary().map(_.copy(numDeletedRows = numDeletedRows))
  }
}

/**
 * Physical plan node to write a delta of rows to an existing table.
 *
 * When the projections include a column update projection, UPDATE and REINSERT rows are projected
 * with it and reach `DeltaWriter.update` and `DeltaWriter.reinsert` in the layout of
 * `LogicalWriteInfo.columnUpdateSchema()`, and the row projection covers only INSERT rows. A node
 * that replaces this one must do the same, or not replace this node.
 */
case class WriteDeltaExec(
    override val output: Seq[Attribute],
    query: SparkPlan,
    refreshCache: () => Unit,
    projections: WriteDeltaProjections,
    write: DeltaWrite,
    rowLevelCommand: RowLevelOperation.Command,
    tableName: String,
    transaction: Option[Transaction] = None) extends RowLevelWriteExec {

  override lazy val writingTask: WritingSparkTask[_] = {
    if (projections.metadataProjection.isDefined) {
      DeltaWithMetadataWritingSparkTask(projections, sparkMetrics)
    } else {
      DeltaWritingSparkTask(projections, sparkMetrics)
    }
  }

  override def withTransaction(txn: Option[Transaction]): WriteDeltaExec = copy(transaction = txn)
  override protected def withNewChildInternal(newChild: SparkPlan): WriteDeltaExec = {
    copy(query = newChild)
  }
}

case class WriteToDataSourceV2Exec(
    batchWrite: BatchWrite,
    refreshCache: () => Unit,
    query: SparkPlan,
    writeMetrics: Seq[CustomMetric],
    transaction: Option[Transaction] = None) extends V2TableWriteExec with TransactionalExec {

  override def withTransaction(txn: Option[Transaction]): WriteToDataSourceV2Exec =
    copy(transaction = txn)

  override def stringArgs: Iterator[Any] = Iterator(batchWrite, query)

  override lazy val customMetrics: Map[String, SQLMetric] =
    createCustomMetrics(writeMetrics.toArray)

  override def supportsColumnarInput: Boolean = batchWrite match {
    case microBatchWrite: MicroBatchWrite =>
      microBatchWrite.writeSupport.isInstanceOf[SupportsColumnarInput]
    case _ => false
  }

  override protected def run(): Seq[InternalRow] = {
    val writtenRows = writeWithV2(batchWrite)
    transaction.foreach(TransactionUtils.commit)
    refreshCache()
    writtenRows
  }

  override protected def withNewChildInternal(newChild: SparkPlan): WriteToDataSourceV2Exec =
    copy(query = newChild)
}

/**
 * Trait for physical plan nodes that write to an existing table as part of a transaction.
 * The [[transaction]] is injected post-planning by [[QueryExecution]].
 */
trait TransactionalExec extends SparkPlan {
  def transaction: Option[Transaction]
  def withTransaction(txn: Option[Transaction]): SparkPlan
}

trait V2ExistingTableWriteExec extends V2TableWriteExec with TransactionalExec {
  def refreshCache: () => Unit
  def write: Write
  def tableName: String

  override def stringArgs: Iterator[Any] = Iterator(query, write)

  override def nodeName: String = s"${super.nodeName} $tableName"

  override lazy val customMetrics: Map[String, SQLMetric] =
    createCustomMetrics(write.supportedCustomMetrics())

  override def supportsColumnarInput: Boolean = write.isInstanceOf[SupportsColumnarInput]

  override protected def run(): Seq[InternalRow] = {
    val writtenRows = try {
      writeWithV2(write.toBatch)
    } finally {
      postDriverMetrics(write.reportDriverMetrics())
    }
    transaction.foreach(TransactionUtils.commit)
    refreshCache()
    writtenRows
  }
}

/**
 * A trait for row-level write operations (UPDATE, DELETE, MERGE).
 */
trait RowLevelWriteExec extends V2ExistingTableWriteExec {
  def rowLevelCommand: RowLevelOperation.Command

  // Its task writes projections of the rows of the query.
  override def supportsColumnarInput: Boolean = false

  override protected lazy val sparkMetrics: Map[String, SQLMetric] = super.sparkMetrics ++ (
    rowLevelCommand match {
      case UPDATE =>
        Map(
          "numUpdatedRows" ->
            SQLLastAttemptMetrics.createMetric(sparkContext, "number of updated rows"),
          "numCopiedRows" ->
            SQLLastAttemptMetrics.createMetric(sparkContext, "number of copied rows"))
      case DELETE =>
        Map(
          "numDeletedRows" ->
            SQLLastAttemptMetrics.createMetric(sparkContext, "number of deleted rows"),
          "numCopiedRows" ->
            SQLLastAttemptMetrics.createMetric(sparkContext, "number of copied rows"))
      case _ => Map.empty
    })

  /**
   * Returns the value of the named metric, or -1 if the metric is not found. For
   * [[SQLLastAttemptMetric]] values, prefers the last-attempt value so the result is stable across
   * stage retries; falls back to the regular accumulator value if the last-attempt value is
   * unavailable (e.g. the accumulator bailed out).
   */
  protected def getMetricValue(metrics: Map[String, SQLMetric], name: String): Long = {
    metrics.get(name).map {
      case slam: SQLLastAttemptMetric =>
        slam.lastAttemptValueForHighestRDDId().getOrElse(slam.value)
      case m => m.value
    }.getOrElse(-1L)
  }

  override protected def getWriteSummary(): Option[WriteSummary] = {
    rowLevelCommand match {
      case MERGE => getMergeSummary()
      case UPDATE => getUpdateSummary()
      case DELETE => getDeleteSummary()
    }
  }

  protected def getMergeSummary(): Option[MergeSummaryImpl] = {
    collectFirst(query) { case m: MergeRowsExec => m }.map { n =>
      val metrics = n.metrics
      MergeSummaryImpl(
        getMetricValue(metrics, "numTargetRowsCopied"),
        getMetricValue(metrics, "numTargetRowsDeleted"),
        getMetricValue(metrics, "numTargetRowsUpdated"),
        getMetricValue(metrics, "numTargetRowsInserted"),
        getMetricValue(metrics, "numTargetRowsMatchedUpdated"),
        getMetricValue(metrics, "numTargetRowsMatchedDeleted"),
        getMetricValue(metrics, "numTargetRowsNotMatchedBySourceUpdated"),
        getMetricValue(metrics, "numTargetRowsNotMatchedBySourceDeleted"))
    }
  }

  protected def getUpdateSummary(): Option[UpdateSummaryImpl] = {
    Some(UpdateSummaryImpl(
      getMetricValue(sparkMetrics, "numUpdatedRows"),
      getMetricValue(sparkMetrics, "numCopiedRows")))
  }

  protected def getDeleteSummary(): Option[DeleteSummaryImpl] = {
    Some(DeleteSummaryImpl(
      getMetricValue(sparkMetrics, "numDeletedRows"),
      getMetricValue(sparkMetrics, "numCopiedRows")))
  }
}

/**
 * The base physical plan for writing data into data source v2.
 */
trait V2TableWriteExec
  extends V2CommandExec
  with UnaryExecNode
  with AdaptiveSparkPlanHelper
  with SupportsCustomDriverMetrics {

  def query: SparkPlan
  def writingTask: WritingSparkTask[_] = DataWritingSparkTask

  /**
   * Whether the data writers take the columnar batches of the query, see
   * [[SupportsColumnarInput]].
   */
  def supportsColumnarInput: Boolean = false

  /**
   * Whether the write takes the columnar batches of the query: when the data writers take them,
   * and the query only supports columnar output. A query that supports rows too, such as a scan
   * of a cached DataFrame, is written as rows. When the write takes the batches, the query gets no
   * transition to rows (see `ApplyColumnarRulesAndInsertTransitions`), and its batches are written
   * with `WritingSparkTask.runColumnar` of `writingTask`. With columnar rules of extensions, which
   * may replace the transitions to rows with their own, the query gets a transition, so the write
   * then takes rows.
   */
  def writesColumnar: Boolean =
    supportsColumnarInput && query.supportsColumnar && !query.supportsRowBased

  var commitProgress: Option[StreamWriterCommitProgress] = None

  override def child: SparkPlan = query
  override def output: Seq[Attribute] = Nil

  override def customMetrics: Map[String, SQLMetric] = Map.empty

  protected lazy val numOutputRowsMetric: SQLMetric =
    SQLMetrics.createMetric(sparkContext, "number of output rows")

  override protected def sparkMetrics: Map[String, SQLMetric] = Map(
    "numOutputRows" -> numOutputRowsMetric)

  protected def writeWithV2(batchWrite: BatchWrite): Seq[InternalRow] = {
    val columnar = writesColumnar
    val rdd: RDD[_] = {
      val tempRdd = if (columnar) query.executeColumnar() else query.execute()
      // SPARK-23271 If we are attempting to write a zero partition rdd, create a dummy single
      // partition rdd to make sure we at least set up one write task to write the metadata.
      if (tempRdd.partitions.length == 0) {
        new EmptyRDDWithPartitions(sparkContext, 1)
      } else {
        tempRdd
      }
    }
    // introduce a local var to avoid serializing the whole class
    val task = writingTask
    val writerFactory = batchWrite.createBatchWriterFactory(
      PhysicalWriteInfoImpl(rdd.getNumPartitions))
    val useCommitCoordinator = batchWrite.useCommitCoordinator
    val messages = new Array[WriterCommitMessage](rdd.partitions.length)
    var writeSummary: Option[WriteSummary] = None

    logInfo(log"Start processing data source write support: " +
      log"${MDC(LogKeys.BATCH_WRITE, batchWrite)}. The input RDD has " +
      log"${MDC(LogKeys.COUNT, messages.length)} partitions.")

    // Avoid object not serializable issue.
    val writeMetrics: Map[String, SQLMetric] = customMetrics

    try {
      sparkContext.runJob(
        rdd,
        (context: TaskContext, iter: Iterator[Any]) => if (columnar) {
          task.runColumnar(writerFactory, context,
            iter.asInstanceOf[Iterator[ColumnarBatch]], useCommitCoordinator, writeMetrics)
        } else {
          task.run(writerFactory, context, iter.asInstanceOf[Iterator[InternalRow]],
            useCommitCoordinator, writeMetrics)
        },
        rdd.partitions.indices,
        (index, result: DataWritingSparkTaskResult) => {
          val commitMessage = result.writerCommitMessage
          messages(index) = commitMessage
          numOutputRowsMetric.add(result.numRows)
          batchWrite.onDataWriterCommit(commitMessage)
        }
      )

      val executionId = sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY)
      SQLMetrics.postDriverMetricUpdates(sparkContext, executionId, Seq(numOutputRowsMetric))

      writeSummary = getWriteSummary()
      logInfo(log"Data source write support ${MDC(LogKeys.BATCH_WRITE, batchWrite)} is committing.")
      writeSummary match {
        case Some(summary) => batchWrite.commit(messages, summary)
        case None => batchWrite.commit(messages)
      }
      logInfo(log"Data source write support ${MDC(LogKeys.BATCH_WRITE, batchWrite)} committed.")
      commitProgress = Some(StreamWriterCommitProgress(numOutputRowsMetric.value))
    } catch {
      case cause: Throwable =>
        logError(
          log"Data source write support ${MDC(LogKeys.BATCH_WRITE, batchWrite)} is aborting.")
        try {
          batchWrite.abort(messages)
        } catch {
          case t: Throwable =>
            logError(log"Data source write support ${MDC(LogKeys.BATCH_WRITE, batchWrite)} " +
              log"failed to abort.")
            cause.addSuppressed(t)
            throw QueryExecutionErrors.writingJobFailedError(cause)
        }
        logError(log"Data source write support ${MDC(LogKeys.BATCH_WRITE, batchWrite)} aborted.")
        throw cause
    }

    outputRows(writeSummary)
  }

  protected def outputRows(writeSummary: Option[WriteSummary]): Seq[InternalRow] = {
    writeSummary match {
      case Some(_: InsertSummary) =>
        insertOutputRows

      case Some(summary: UpdateSummary) =>
        Seq(InternalRow(summary.numUpdatedRows()))

      case Some(summary: DeleteSummary) =>
        Seq(InternalRow(summary.numDeletedRows()))

      case Some(summary: MergeSummary) =>
        val numUpdatedRows = summary.numTargetRowsUpdated()
        val numDeletedRows = summary.numTargetRowsDeleted()
        val numInsertedRows = summary.numTargetRowsInserted()
        val affectedCounts = Seq(numUpdatedRows, numDeletedRows, numInsertedRows)
        val numAffectedRows = if (affectedCounts.forall(_ >= 0L)) affectedCounts.sum else -1L
        Seq(InternalRow(numAffectedRows, numUpdatedRows, numDeletedRows, numInsertedRows))

      case _ =>
        Seq.empty
    }
  }

  protected def insertOutputRows: Seq[InternalRow] = {
    val numInsertedRows = numOutputRowsMetric.value
    Seq(InternalRow(numInsertedRows, numInsertedRows))
  }

  protected def getWriteSummary(): Option[WriteSummary] = None
}

trait WritingSparkTask[W <: DataWriter[InternalRow]] extends Logging with Serializable {

  protected def write(writer: W, iter: java.util.Iterator[InternalRow]): Unit

  def run(
      writerFactory: DataWriterFactory,
      context: TaskContext,
      iter: Iterator[InternalRow],
      useCommitCoordinator: Boolean,
      customMetrics: Map[String, SQLMetric]): DataWritingSparkTaskResult = {
    val dataWriter =
      writerFactory.createWriter(context.partitionId(), context.taskAttemptId()).asInstanceOf[W]

    val iterWithMetrics = IteratorWithMetrics(iter, dataWriter, customMetrics)

    writeAndCommit(dataWriter, context, useCommitCoordinator, customMetrics) {
      write(dataWriter, iterWithMetrics)
      iterWithMetrics.count
    }
  }

  /**
   * Writes the columnar batches of a query, for a write whose data writers take them (see
   * [[SupportsColumnarInput]]). Only `DataWritingSparkTask` implements it.
   */
  def runColumnar(
      writerFactory: DataWriterFactory,
      context: TaskContext,
      iter: Iterator[ColumnarBatch],
      useCommitCoordinator: Boolean,
      customMetrics: Map[String, SQLMetric]): DataWritingSparkTaskResult = {
    throw SparkException.internalError(s"${getClass.getName} does not write columnar batches.")
  }

  /**
   * Writes the data of the task with `writeData`, which returns the number of rows that it wrote,
   * and commits the data writer, once the output commit coordinator authorizes it if
   * `useCommitCoordinator` is true. Aborts the data writer if either fails, and closes it.
   */
  protected def writeAndCommit(
      dataWriter: DataWriter[_],
      context: TaskContext,
      useCommitCoordinator: Boolean,
      customMetrics: Map[String, SQLMetric])(writeData: => Long): DataWritingSparkTaskResult = {
    val stageId = context.stageId()
    val stageAttempt = context.stageAttemptNumber()
    val partId = context.partitionId()
    val taskId = context.taskAttemptId()
    val attemptId = context.attemptNumber()

    // write the data and commit this writer.
    Utils.tryWithSafeFinallyAndFailureCallbacks(block = {
      val numRows = writeData

      CustomMetrics.updateMetrics(
        dataWriter.currentMetricsValues.toImmutableArraySeq, customMetrics)

      val msg = if (useCommitCoordinator) {
        val coordinator = SparkEnv.get.outputCommitCoordinator
        val commitAuthorized = coordinator.canCommit(stageId, stageAttempt, partId, attemptId)
        if (commitAuthorized) {
          logInfo(log"Commit authorized for partition ${MDC(LogKeys.PARTITION_ID, partId)} " +
            log"(task ${MDC(LogKeys.TASK_ID, taskId)}, " +
            log"attempt ${MDC(LogKeys.TASK_ATTEMPT_ID, attemptId)}, " +
            log"stage ${MDC(LogKeys.STAGE_ID, stageId)}." +
            log"${MDC(LogKeys.STAGE_ATTEMPT_ID, stageAttempt)})")

          dataWriter.commit()
        } else {
          val commitDeniedException = QueryExecutionErrors.commitDeniedError(
            partId, taskId, attemptId, stageId, stageAttempt)
          logInfo(log"${MDC(LogKeys.ERROR, commitDeniedException.getMessage)}")
          // throwing CommitDeniedException will trigger the catch block for abort
          throw commitDeniedException
        }

      } else {
        logInfo(log"Writer for partition ${MDC(LogKeys.PARTITION_ID, context.partitionId())} " +
          log"is committing.")
        dataWriter.commit()
      }

      logInfo(log"Committed partition ${MDC(LogKeys.PARTITION_ID, partId)} " +
        log"(task ${MDC(LogKeys.TASK_ID, taskId)}, " +
        log"attempt ${MDC(LogKeys.TASK_ATTEMPT_ID, attemptId)}, " +
        log"stage ${MDC(LogKeys.STAGE_ID, stageId)}." +
        log"${MDC(LogKeys.STAGE_ATTEMPT_ID, stageAttempt)})")

      DataWritingSparkTaskResult(numRows, msg)

    })(catchBlock = {
      // If there is an error, abort this writer
      logError(log"Aborting commit for partition ${MDC(LogKeys.PARTITION_ID, partId)} " +
        log"(task ${MDC(LogKeys.TASK_ID, taskId)}, " +
        log"attempt ${MDC(LogKeys.TASK_ATTEMPT_ID, attemptId)}, " +
        log"stage ${MDC(LogKeys.STAGE_ID, stageId)}." +
        log"${MDC(LogKeys.STAGE_ATTEMPT_ID, stageAttempt)})")
      dataWriter.abort()
      logError(log"Aborted commit for partition ${MDC(LogKeys.PARTITION_ID, partId)} " +
        log"(task ${MDC(LogKeys.TASK_ID, taskId)}, " +
        log"attempt ${MDC(LogKeys.TASK_ATTEMPT_ID, attemptId)}, " +
        log"stage ${MDC(LogKeys.STAGE_ID, stageId)}." +
        log"${MDC(LogKeys.STAGE_ATTEMPT_ID, stageAttempt)})")
    }, finallyBlock = {
      dataWriter.close()
    })
  }

  private case class IteratorWithMetrics(
      iter: Iterator[InternalRow],
      dataWriter: W,
      customMetrics: Map[String, SQLMetric]) extends java.util.Iterator[InternalRow] {
    var count = 0L

    override def hasNext: Boolean = iter.hasNext

    override def next(): InternalRow = {
      if (count % CustomMetrics.NUM_ROWS_PER_UPDATE == 0) {
        CustomMetrics.updateMetrics(
          dataWriter.currentMetricsValues.toImmutableArraySeq, customMetrics)
      }
      count += 1
      iter.next()
    }
  }
}

/**
 * A writing task of a row-level operation. A write may have no data projection for a kind of row
 * it does not receive, so the task checks the projection that a row needs when the row arrives,
 * and reports a missing one, which a plan built or changed outside Spark's rewrites can cause, as
 * an internal error. The exec nodes choose a task with metadata only for a write with a metadata
 * projection, so only a task built directly can lack one; the task checks it before the first row.
 */
trait RowLevelWritingSparkTask[W <: DataWriter[InternalRow]] extends WritingSparkTask[W] {

  protected final def requireProjection(
      projection: ProjectingInternalRow, rowKind: String): Unit = {
    if (projection == null) {
      throw SparkException.internalError(s"The write has no projection for $rowKind rows.")
    }
  }

  protected final def requireMetadataProjection(
      projection: Option[ProjectingInternalRow]): ProjectingInternalRow = {
    projection.getOrElse {
      throw SparkException.internalError("The write has no metadata projection.")
    }
  }
}

case class DataAndMetadataWritingSparkTask(
    projections: ReplaceDataProjections,
    sparkMetrics: Map[String, SQLMetric])
  extends RowLevelWritingSparkTask[DataWriter[InternalRow]] {

  override protected def write(
      writer: DataWriter[InternalRow], iter: java.util.Iterator[InternalRow]): Unit = {
    val rowProjection = projections.rowProjection.orNull
    val updatedRowProjection = projections.updatedRowProjection.orNull
    val metadataProjection = requireMetadataProjection(projections.metadataProjection)
    var numUpdatedRows = 0L
    var numCopiedRows = 0L
    val writeCopiedOrUpdatedRow: (InternalRow, InternalRow) => Unit =
      if (projections.hasColumnUpdate) writer.writeColumnUpdate(_, _) else writer.write(_, _)

    while (iter.hasNext) {
      val row = iter.next()
      val operation = row.getInt(0)

      operation match {
        case UPDATE_OPERATION =>
          requireProjection(updatedRowProjection, "updated")
          numUpdatedRows += 1L
          updatedRowProjection.project(row)
          metadataProjection.project(row)
          writeCopiedOrUpdatedRow(metadataProjection, updatedRowProjection)

        case COPY_OPERATION =>
          requireProjection(updatedRowProjection, "copied")
          numCopiedRows += 1L
          updatedRowProjection.project(row)
          metadataProjection.project(row)
          writeCopiedOrUpdatedRow(metadataProjection, updatedRowProjection)

        case INSERT_OPERATION =>
          requireProjection(rowProjection, "inserted")
          rowProjection.project(row)
          writer.write(rowProjection)

        case other =>
          throw new SparkException(s"Unexpected operation ID: $other")
      }
    }

    sparkMetrics.get("numUpdatedRows").foreach(_.add(numUpdatedRows))
    sparkMetrics.get("numCopiedRows").foreach(_.add(numCopiedRows))
  }
}

case class DataWithProjectionWritingSparkTask(
    projections: ReplaceDataProjections,
    sparkMetrics: Map[String, SQLMetric])
  extends RowLevelWritingSparkTask[DataWriter[InternalRow]] {

  override protected def write(
      writer: DataWriter[InternalRow], iter: java.util.Iterator[InternalRow]): Unit = {
    val rowProjection = projections.rowProjection.orNull
    val updatedRowProjection = projections.updatedRowProjection.orNull
    var numUpdatedRows = 0L
    var numCopiedRows = 0L
    val writeCopiedOrUpdatedRow: InternalRow => Unit =
      if (projections.hasColumnUpdate) writer.writeColumnUpdate(_) else writer.write(_)

    while (iter.hasNext) {
      val row = iter.next()
      val operation = row.getInt(0)

      operation match {
        case UPDATE_OPERATION =>
          requireProjection(updatedRowProjection, "updated")
          numUpdatedRows += 1L
          updatedRowProjection.project(row)
          writeCopiedOrUpdatedRow(updatedRowProjection)

        case COPY_OPERATION =>
          requireProjection(updatedRowProjection, "copied")
          numCopiedRows += 1L
          updatedRowProjection.project(row)
          writeCopiedOrUpdatedRow(updatedRowProjection)

        case INSERT_OPERATION =>
          requireProjection(rowProjection, "inserted")
          rowProjection.project(row)
          writer.write(rowProjection)

        case other =>
          throw new SparkException(s"Unexpected operation ID: $other")
      }
    }

    sparkMetrics.get("numUpdatedRows").foreach(_.add(numUpdatedRows))
    sparkMetrics.get("numCopiedRows").foreach(_.add(numCopiedRows))
  }
}

object DataWritingSparkTask extends WritingSparkTask[DataWriter[InternalRow]] {
  override protected def write(
      writer: DataWriter[InternalRow], iter: java.util.Iterator[InternalRow]): Unit = {
    writer.writeAll(iter)
  }

  override def runColumnar(
      writerFactory: DataWriterFactory,
      context: TaskContext,
      iter: Iterator[ColumnarBatch],
      useCommitCoordinator: Boolean,
      customMetrics: Map[String, SQLMetric]): DataWritingSparkTaskResult = {
    val dataWriter = writerFactory.createWriter(context.partitionId(), context.taskAttemptId())
    writeAndCommit(dataWriter, context, useCommitCoordinator, customMetrics) {
      val columnarWriter = dataWriter match {
        case writer: ColumnarInputDataWriter => writer
        case writer => throw SparkException.internalError(
          s"Expected a data writer of columnar batches, but got ${writer.getClass.getName}.")
      }
      var numRows = 0L
      iter.foreach { batch =>
        // Releases the batch once it is written, as ColumnarToRowExec does once it returned its
        // rows: a producer of new column vectors for each batch leaves them to the consumer.
        Utils.tryWithSafeFinally {
          columnarWriter.writeBatch(batch)
          numRows += batch.numRows()
        }(batch.closeIfFreeable())
        CustomMetrics.updateMetrics(
          columnarWriter.currentMetricsValues.toImmutableArraySeq, customMetrics)
      }
      numRows
    }
  }
}

case class DeltaWritingSparkTask(
    projections: WriteDeltaProjections,
    sparkMetrics: Map[String, SQLMetric])
  extends RowLevelWritingSparkTask[DeltaWriter[InternalRow]] {

  override protected def write(
      writer: DeltaWriter[InternalRow], iter: java.util.Iterator[InternalRow]): Unit = {
    val rowProjection = projections.rowProjection.orNull
    val updatedRowProjection = projections.updatedRowProjection.orNull
    val rowIdProjection = projections.rowIdProjection
    var numUpdatedRows = 0L
    var numDeletedRows = 0L

    while (iter.hasNext) {
      val row = iter.next()
      val operation = row.getInt(0)

      operation match {
        case DELETE_OPERATION =>
          numDeletedRows += 1L
          rowIdProjection.project(row)
          writer.delete(null, rowIdProjection)

        case UPDATE_OPERATION =>
          requireProjection(updatedRowProjection, "updated")
          numUpdatedRows += 1L
          updatedRowProjection.project(row)
          rowIdProjection.project(row)
          writer.update(null, rowIdProjection, updatedRowProjection)

        case REINSERT_OPERATION =>
          // When representUpdateAsDeleteAndInsert is true, each logical update is split
          // into a DELETE and a REINSERT. Count the REINSERT as one updated row.
          requireProjection(updatedRowProjection, "reinserted")
          numUpdatedRows += 1L
          updatedRowProjection.project(row)
          writer.reinsert(null, updatedRowProjection)

        case INSERT_OPERATION =>
          requireProjection(rowProjection, "inserted")
          rowProjection.project(row)
          writer.insert(rowProjection)

        case other =>
          throw new SparkException(s"Unexpected operation ID: $other")
      }
    }

    sparkMetrics.get("numUpdatedRows").foreach(_.add(numUpdatedRows))
    sparkMetrics.get("numDeletedRows").foreach(_.add(numDeletedRows))
  }
}

case class DeltaWithMetadataWritingSparkTask(
    projections: WriteDeltaProjections,
    sparkMetrics: Map[String, SQLMetric])
  extends RowLevelWritingSparkTask[DeltaWriter[InternalRow]] {

  override protected def write(
      writer: DeltaWriter[InternalRow], iter: java.util.Iterator[InternalRow]): Unit = {
    val rowProjection = projections.rowProjection.orNull
    val updatedRowProjection = projections.updatedRowProjection.orNull
    val rowIdProjection = projections.rowIdProjection
    val metadataProjection = requireMetadataProjection(projections.metadataProjection)
    var numUpdatedRows = 0L
    var numDeletedRows = 0L

    while (iter.hasNext) {
      val row = iter.next()
      val operation = row.getInt(0)

      operation match {
        case DELETE_OPERATION =>
          numDeletedRows += 1L
          rowIdProjection.project(row)
          metadataProjection.project(row)
          writer.delete(metadataProjection, rowIdProjection)

        case UPDATE_OPERATION =>
          requireProjection(updatedRowProjection, "updated")
          numUpdatedRows += 1L
          updatedRowProjection.project(row)
          rowIdProjection.project(row)
          metadataProjection.project(row)
          writer.update(metadataProjection, rowIdProjection, updatedRowProjection)

        case REINSERT_OPERATION =>
          // When representUpdateAsDeleteAndInsert is true, each logical update is split
          // into a DELETE and a REINSERT. Count the REINSERT as one updated row.
          requireProjection(updatedRowProjection, "reinserted")
          numUpdatedRows += 1L
          updatedRowProjection.project(row)
          metadataProjection.project(row)
          writer.reinsert(metadataProjection, updatedRowProjection)

        case INSERT_OPERATION =>
          requireProjection(rowProjection, "inserted")
          rowProjection.project(row)
          writer.insert(rowProjection)

        case other =>
          throw new SparkException(s"Unexpected operation ID: $other")
      }
    }

    sparkMetrics.get("numUpdatedRows").foreach(_.add(numUpdatedRows))
    sparkMetrics.get("numDeletedRows").foreach(_.add(numDeletedRows))
  }
}

private[v2] trait V2CreateTableAsSelectBaseExec extends LeafV2CommandExec {
  override def output: Seq[Attribute] = Nil

  protected def loadTableForInsert(
      catalog: TableCatalog,
      ident: Identifier,
      writeOptions: Map[String, String]): Table = {
    val options = new CaseInsensitiveStringMap(writeOptions.asJava)
    CatalogV2Util.loadTableForV2Write(
      catalog, ident, Set(TableWritePrivilege.INSERT), options)
  }

  protected def getV2Columns(schema: StructType, forceNullable: Boolean): Array[Column] = {
    val rawSchema = CharVarcharUtils.getRawSchema(removeInternalMetadata(schema), conf)
    val tableSchema = if (forceNullable) rawSchema.asNullable else rawSchema
    CatalogV2Util.structTypeToV2Columns(tableSchema, keepIds = false)
  }

  protected def writeToTable(
      catalog: TableCatalog,
      table: Table,
      writeOptions: Map[String, String],
      ident: Identifier,
      query: LogicalPlan,
      overwrite: Boolean,
      refreshPhaseEnabled: Boolean = true): Seq[InternalRow] = {
    Utils.tryWithSafeFinallyAndFailureCallbacks({
      val tableOptions = new CaseInsensitiveStringMap(writeOptions.asJava)
      val relation =
        DataSourceV2Relation.create(table, Some(catalog), Some(ident), tableOptions)
      val writeCommand = if (overwrite) {
        OverwriteByExpression.byPosition(relation, query, Literal.TrueLiteral, writeOptions)
      } else {
        AppendData.byPosition(relation, query, writeOptions)
      }
      val (_, result) = QueryExecution.runCommand(
        session,
        writeCommand,
        "inner data writing for CTAS/RTAS",
        refreshPhaseEnabled)
      val reportedMetrics = DataSourceV2Utils.commitStagedChanges(sparkContext, table, metrics)
      // We don't use `metrics` here, because a catalog might declare the numOutputRows metric for
      // every table it stages and if a staged table does not report the metric its value stays 0.
      reportedMetrics.find(_.name() == "numOutputRows") match {
        case Some(numOutputRows) =>
          // num_affected_rows, num_inserted_rows
          Seq(InternalRow(numOutputRows.value(), numOutputRows.value()))
        case None if result.isEmpty =>
          Seq(InternalRow(-1L, -1L))
        case None =>
          result.toImmutableArraySeq
      }
    })(catchBlock = {
      table match {
        // Failure rolls back the staged writes and metadata changes.
        case st: StagedTable => st.abortStagedChanges()
        case _ => catalog.dropTable(ident)
      }
    })
  }
}

private[v2] case class DataWritingSparkTaskResult(
    numRows: Long,
    writerCommitMessage: WriterCommitMessage)

/**
 * Sink progress information collected after commit.
 */
private[sql] case class StreamWriterCommitProgress(numOutputRows: Long)

