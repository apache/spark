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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.logical.TableSpec
import org.apache.spark.sql.connector.catalog.{CatalogV2Util, Column, Identifier, StagedTable, StagingTableCatalog, TableCatalog, TableInfo, WriteDistributionMode}
import org.apache.spark.sql.connector.expressions.{SortOrder => V2SortOrder, Transform}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.util.Utils

case class ReplaceTableExec(
    catalog: TableCatalog,
    ident: Identifier,
    columns: Array[Column],
    partitioning: Seq[Transform],
    tableSpec: TableSpec,
    orCreate: Boolean,
    invalidateCache: (TableCatalog, Identifier) => Unit,
    writeDistributionMode: WriteDistributionMode,
    writeOrdering: Seq[V2SortOrder]) extends LeafV2CommandExec {

  val tableProperties = CatalogV2Util.convertTableProperties(tableSpec)

  override protected def run(): Seq[InternalRow] = {
    if (catalog.tableExists(ident)) {
      invalidateCache(catalog, ident)
      catalog.dropTable(ident)
    } else if (!orCreate) {
      throw QueryCompilationErrors.cannotReplaceMissingTableError(
        ident,
        CatalogV2Util.searchPathForTableIdentifier(catalog, ident))
    }
    val tableInfo = new TableInfo.Builder()
      .withColumns(CatalogV2Util.columnsForCatalog(catalog, columns))
      .withPartitions(partitioning.toArray)
      .withProperties(tableProperties.asJava)
      .withConstraints(tableSpec.constraints.toArray)
      .withWriteDistributionMode(writeDistributionMode)
      .withWriteOrdering(writeOrdering.toArray)
      .build()
    catalog.createTable(ident, tableInfo)
    Seq.empty
  }

  override def output: Seq[Attribute] = Seq.empty
}

case class AtomicReplaceTableExec(
    catalog: StagingTableCatalog,
    identifier: Identifier,
    columns: Array[Column],
    partitioning: Seq[Transform],
    tableSpec: TableSpec,
    orCreate: Boolean,
    invalidateCache: (TableCatalog, Identifier) => Unit,
    writeDistributionMode: WriteDistributionMode,
    writeOrdering: Seq[V2SortOrder]) extends LeafV2CommandExec {

  val tableProperties = CatalogV2Util.convertTableProperties(tableSpec)

  override val metrics: Map[String, SQLMetric] =
    DataSourceV2Utils.commitMetrics(sparkContext, catalog)

  override protected def run(): Seq[InternalRow] = {
    if (catalog.tableExists(identifier)) {
      invalidateCache(catalog, identifier)
    }
    val staged = if (orCreate) {
      val tableInfo = new TableInfo.Builder()
        .withColumns(CatalogV2Util.columnsForCatalog(catalog, columns))
        .withPartitions(partitioning.toArray)
        .withProperties(tableProperties.asJava)
        .withConstraints(tableSpec.constraints.toArray)
        .withWriteDistributionMode(writeDistributionMode)
        .withWriteOrdering(writeOrdering.toArray)
        .build()
      catalog.stageCreateOrReplace(identifier, tableInfo)
    } else if (catalog.tableExists(identifier)) {
      try {
        val tableInfo = new TableInfo.Builder()
          .withColumns(CatalogV2Util.columnsForCatalog(catalog, columns))
          .withPartitions(partitioning.toArray)
          .withProperties(tableProperties.asJava)
          .withConstraints(tableSpec.constraints.toArray)
          .withWriteDistributionMode(writeDistributionMode)
          .withWriteOrdering(writeOrdering.toArray)
          .build()
        catalog.stageReplace(identifier, tableInfo)
      } catch {
        case e: NoSuchTableException =>
          throw QueryCompilationErrors.cannotReplaceMissingTableError(
            identifier,
            CatalogV2Util.searchPathForTableIdentifier(catalog, identifier),
            Some(e))
      }
    } else {
      throw QueryCompilationErrors.cannotReplaceMissingTableError(
        identifier,
        CatalogV2Util.searchPathForTableIdentifier(catalog, identifier))
    }
    commitOrAbortStagedChanges(staged)
    Seq.empty
  }

  override def output: Seq[Attribute] = Seq.empty

  private def commitOrAbortStagedChanges(staged: StagedTable): Unit = {
    Utils.tryWithSafeFinallyAndFailureCallbacks({
      DataSourceV2Utils.commitStagedChanges(sparkContext, staged, metrics)
    })(catchBlock = {
      staged.abortStagedChanges()
    })
  }
}
