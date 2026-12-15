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

package org.apache.spark.sql.connector.catalog

import scala.collection.mutable

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.connector.catalog.ChangelogRange.{TimestampRange, UnboundedRange, VersionRange}
import org.apache.spark.sql.connector.expressions.{FieldReference, NamedReference}
import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.connector.read.streaming.{MicroBatchStream, Offset}
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * An [[InMemoryTableCatalog]] that implements [[TableCatalog.loadChangelog()]].
 *
 * Change rows can be pre-populated via [[addChangeRows()]] before querying.
 */
class InMemoryChangelogCatalog extends InMemoryCatalog {

  // Rows contain the changelog data columns followed by any declared metadata columns.
  private val changeData: mutable.Map[String, mutable.ArrayBuffer[InternalRow]] =
    mutable.Map.empty

  private val _loadChangelogCalls =
    mutable.ArrayBuffer.empty[(ChangelogContext, CaseInsensitiveStringMap)]
  def loadChangelogCalls: Seq[(ChangelogContext, CaseInsensitiveStringMap)] =
    _loadChangelogCalls.toSeq
  def resetLoadChangelogCalls(): Unit = _loadChangelogCalls.clear()
  def lastChangelogContext: Option[ChangelogContext] = _loadChangelogCalls.lastOption.map(_._1)
  def lastOptions: Option[CaseInsensitiveStringMap] = _loadChangelogCalls.lastOption.map(_._2)

  private var _lastScanOptions: Option[CaseInsensitiveStringMap] = None
  def lastScanOptions: Option[CaseInsensitiveStringMap] = _lastScanOptions

  // Per-table overrides for Changelog properties (carry-over rows, intermediate changes,
  // update representation, row identity). Tests can set these to exercise post-processing.
  private val changelogProperties: mutable.Map[String, ChangelogProperties] =
    mutable.Map.empty

  /**
   * Override the [[Changelog]] properties returned for a given table.
   * Defaults are: containsCarryoverRows=false, containsIntermediateChanges=false,
   * representsUpdateAsDeleteAndInsert=false, no rowId, no rowVersion.
   */
  def setChangelogProperties(
      ident: Identifier,
      properties: ChangelogProperties): Unit = {
    changelogProperties(ident.toString) = properties
  }

  // Whether the returned changelogs report the ID of the underlying table. Tests can unset it
  // to simulate a connector that does not support the notion of table ID.
  var reportsChangelogIds: Boolean = true

  override def loadChangelog(
      ident: Identifier,
      changelogContext: ChangelogContext,
      options: CaseInsensitiveStringMap): Changelog = {
    _loadChangelogCalls += ((changelogContext, options))
    // Access the connector's own metadata without invoking the ordinary table-loading API.
    val table = liveTable(ident)
    val numDataCols = table.columns.length
    // _commit_version is at index numDataCols + 1 (after _change_type)
    val commitVersionIdx = numDataCols + 1
    def currentRows(): Seq[InternalRow] = changeData.synchronized {
      val allRows = changeData.getOrElse(ident.toString, mutable.ArrayBuffer.empty).toVector
      filterByRange(allRows, commitVersionIdx, changelogContext.range())
    }
    val filtered = currentRows()
    val props = changelogProperties.getOrElse(ident.toString, ChangelogProperties())
    new InMemoryChangelog(
      table.name + "_changelog", table.columns, filtered, props,
      scanOptions => _lastScanOptions = Some(scanOptions),
      streamingRows = Some(() => currentRows()),
      tableId = if (reportsChangelogIds) table.id else null)
  }

  /**
   * Filter rows by the requested [[ChangelogRange]]. For [[VersionRange]], compares
   * the `_commit_version` (Long) against the start/end versions (parsed as Long).
   * For [[UnboundedRange]], returns all rows.
   */
  private def filterByRange(
      rows: Seq[InternalRow],
      commitVersionIdx: Int,
      range: ChangelogRange): Seq[InternalRow] = range match {
    case vr: VersionRange =>
      val startVer = vr.startingVersion().toLong
      val startInc = vr.startingBoundInclusive()
      val endVerOpt = if (vr.endingVersion().isPresent) {
        Some(vr.endingVersion().get().toLong)
      } else None
      val endInc = vr.endingBoundInclusive()
      rows.filter { row =>
        val ver = row.getLong(commitVersionIdx)
        val aboveStart = if (startInc) ver >= startVer else ver > startVer
        val belowEnd = endVerOpt match {
          case Some(endVer) => if (endInc) ver <= endVer else ver < endVer
          case None => true
        }
        aboveStart && belowEnd
      }
    case _: TimestampRange =>
      // Timestamp filtering not implemented in test catalog
      rows
    case _: UnboundedRange =>
      rows
  }

  /**
   * Add change rows for a table. Each row should match the changelog schema:
   * (data columns..., _change_type STRING, _commit_version LONG, _commit_timestamp LONG),
   * followed by any metadata columns declared in ChangelogProperties.
   */
  def addChangeRows(ident: Identifier, rows: Seq[InternalRow]): Unit = changeData.synchronized {
    val buf = changeData.getOrElseUpdate(
      ident.toString, mutable.ArrayBuffer.empty)
    buf ++= rows
  }

  def clearChangeRows(ident: Identifier): Unit = changeData.synchronized {
    changeData.remove(ident.toString)
  }
}

/**
 * Configurable properties for [[InMemoryChangelog]] that test cases can use to exercise
 * Spark's post-processing (carry-over removal, update detection, net changes).
 *
 * @param containsCarryoverRows whether the change stream may contain identical CoW pairs
 * @param containsIntermediateChanges whether multiple changes per row may exist
 * @param representsUpdateAsDeleteAndInsert whether updates appear as raw delete+insert
 * @param rowIdNames optional row identity columns as top-level names (e.g. Seq("id"))
 * @param rowIdPaths optional row identity paths for nested struct fields
 *                   (e.g. Seq(Seq("payload", "id"))); takes precedence over rowIdNames
 * @param rowVersionName optional row version column (e.g. Some("row_commit_version"));
 *                       must be a per-row version that distinguishes carry-overs from
 *                       real updates. Do NOT pass the commit version, which is constant
 *                       within a partition and would cause every delete+insert pair to
 *                       look like a carry-over
 * @param commitTimestampNullable whether the connector declares `_commit_timestamp` as
 *                                nullable. Defaults to `true`. Tests that need to
 *                                exercise NullPropagation behaviour on a non-nullable
 *                                schema can set this to `false`.
 * @param metadataColumns metadata columns required by changelog post-processing
 */
case class ChangelogProperties(
    containsCarryoverRows: Boolean = false,
    containsIntermediateChanges: Boolean = false,
    representsUpdateAsDeleteAndInsert: Boolean = false,
    rowIdNames: Seq[String] = Seq.empty,
    rowIdPaths: Seq[Seq[String]] = Seq.empty,
    rowVersionName: Option[String] = None,
    commitTimestampNullable: Boolean = true,
    metadataColumns: Seq[MetadataColumn] = Seq.empty)

/**
 * A test [[Changelog]] that returns pre-populated change rows.
 *
 * Properties (carry-over presence, update representation, row identity) are configurable
 * via the [[ChangelogProperties]] parameter so tests can exercise different code paths
 * in Spark's post-processing analyzer rule.
 */
class InMemoryChangelog(
    tableName: String,
    dataColumns: Array[Column],
    changeRows: Seq[InternalRow],
    properties: ChangelogProperties = ChangelogProperties(),
    onScan: CaseInsensitiveStringMap => Unit = _ => (),
    streamingRows: Option[() => Seq[InternalRow]] = None,
    tableId: String = null) extends Changelog {

  private val cdcColumns: Array[Column] = dataColumns ++ Array(
    Column.create("_change_type", StringType),
    Column.create("_commit_version", LongType),
    Column.create("_commit_timestamp", TimestampType, properties.commitTimestampNullable))

  private val rows = changeRows.iterator.map(_.copy()).toVector
  // Independent loads can share cached results only when their captured read states match.
  private val readIdentity = (tableId, tableName, dataColumns.toVector, rows, properties)

  override def name(): String = tableName

  override def id(): String = tableId

  override def columns(): Array[Column] = cdcColumns

  override def equals(other: Any): Boolean = other match {
    case that: InMemoryChangelog => getClass == that.getClass && readIdentity == that.readIdentity
    case _ => false
  }

  override def hashCode(): Int = readIdentity.hashCode()

  override def metadataColumns(): Array[MetadataColumn] = properties.metadataColumns.toArray

  override def containsCarryoverRows(): Boolean = properties.containsCarryoverRows

  override def containsIntermediateChanges(): Boolean = properties.containsIntermediateChanges

  override def representsUpdateAsDeleteAndInsert(): Boolean =
    properties.representsUpdateAsDeleteAndInsert

  override def rowId(): Array[NamedReference] = {
    if (properties.rowIdPaths.nonEmpty) {
      properties.rowIdPaths.map(parts => FieldReference(parts): NamedReference).toArray
    } else {
      properties.rowIdNames.map(name => FieldReference.column(name): NamedReference).toArray
    }
  }

  override def rowVersion(): NamedReference = properties.rowVersionName match {
    case Some(name) => FieldReference.column(name)
    case None => super.rowVersion()
  }

  override def newScanBuilder(
      options: CaseInsensitiveStringMap): ScanBuilder = {
    onScan(options)
    val metadataFields = properties.metadataColumns.map { column =>
      StructField(column.name(), column.dataType(), column.isNullable())
    }
    val scanSchema = StructType(readSchema.fields.toSeq ++ metadataFields)
    new InMemoryChangelogScanBuilder(scanSchema, rows, streamingRows)
  }

  def readSchema: StructType = {
    CatalogV2Util.v2ColumnsToStructType(cdcColumns)
  }
}

private class InMemoryChangelogScanBuilder(
    schema: StructType,
    rows: Seq[InternalRow],
    streamingRows: Option[() => Seq[InternalRow]])
  extends ScanBuilder with SupportsPushDownRequiredColumns {
  private var projectedSchema = schema

  override def pruneColumns(requiredSchema: StructType): Unit = {
    val requiredNames = requiredSchema.fieldNames.toSet
    projectedSchema = StructType(schema.fields.filter(field => requiredNames.contains(field.name)))
  }

  override def build(): Scan = {
    val ordinals = projectedSchema.fields.map(field => schema.fieldIndex(field.name))
    def project(input: Seq[InternalRow]): Seq[InternalRow] = input.map { row =>
      new GenericInternalRow(ordinals.map(ordinal => row.get(ordinal, schema(ordinal).dataType)))
    }
    // Batch reads retain their captured snapshot. Streaming reads see appended rows, with
    // the same projection applied when planning every micro-batch, including after a restart.
    new InMemoryChangelogScan(
      projectedSchema, project(rows), () => project(streamingRows.fold(rows)(_.apply())))
  }
}

private class InMemoryChangelogScan(
    schema: StructType,
    rows: Seq[InternalRow],
    streamingRows: () => Seq[InternalRow]) extends Scan with Batch {

  override def readSchema(): StructType = schema

  override def toBatch: Batch = this

  override def toMicroBatchStream(checkpointLocation: String): MicroBatchStream = {
    new InMemoryChangelogMicroBatchStream(streamingRows)
  }

  override def planInputPartitions(): Array[InputPartition] = {
    Array(InMemoryChangelogPartition(rows))
  }

  override def createReaderFactory(): PartitionReaderFactory = {
    new InMemoryChangelogReaderFactory()
  }
}

private case class InMemoryChangelogPartition(
    rows: Seq[InternalRow]) extends InputPartition

private class InMemoryChangelogReaderFactory
    extends PartitionReaderFactory {
  override def createReader(
      partition: InputPartition): PartitionReader[InternalRow] = {
    new InMemoryChangelogReader(
      partition.asInstanceOf[InMemoryChangelogPartition])
  }
}

private class InMemoryChangelogReader(
    partition: InMemoryChangelogPartition)
    extends PartitionReader[InternalRow] {

  private var index = -1
  private val rows = partition.rows

  override def next(): Boolean = {
    index += 1
    index < rows.size
  }

  override def get(): InternalRow = rows(index)

  override def close(): Unit = {}
}

/**
 * A simple offset for [[InMemoryChangelogMicroBatchStream]].
 * The offset value is the zero-based index of the last consumed row (-1 before any rows).
 */
private class InMemoryChangelogOffset(val offset: Long) extends Offset {
  override def json(): String = offset.toString
}

/**
 * A [[MicroBatchStream]] that serves appended change rows using stable row-index offsets.
 * Tests append only after processAllAvailable() returns, so each append forms a new batch.
 */
private class InMemoryChangelogMicroBatchStream(
    rows: () => Seq[InternalRow]) extends MicroBatchStream {

  override def initialOffset(): Offset = new InMemoryChangelogOffset(-1)

  override def latestOffset(): Offset = new InMemoryChangelogOffset(rows().size - 1)

  override def planInputPartitions(start: Offset, end: Offset): Array[InputPartition] = {
    val startIdx = start.asInstanceOf[InMemoryChangelogOffset].offset.toInt + 1
    val endIdx = end.asInstanceOf[InMemoryChangelogOffset].offset.toInt + 1
    val slice = rows().slice(startIdx, endIdx)
    Array(InMemoryChangelogPartition(slice))
  }

  override def createReaderFactory(): PartitionReaderFactory = {
    new InMemoryChangelogReaderFactory()
  }

  override def deserializeOffset(json: String): Offset = {
    new InMemoryChangelogOffset(json.toLong)
  }

  override def commit(end: Offset): Unit = {}

  override def stop(): Unit = {}
}
