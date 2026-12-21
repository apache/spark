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

package org.apache.spark.sql.catalyst.analysis

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.analysis.V2Reference.Context
import org.apache.spark.sql.catalyst.analysis.V2Reference.TemporaryViewContext
import org.apache.spark.sql.catalyst.analysis.V2Reference.TransactionContext
import org.apache.spark.sql.catalyst.analysis.V2Reference.WriteTargetContext
import org.apache.spark.sql.catalyst.analysis.V2TableReference.TableInfo
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.catalyst.plans.logical.LeafNode
import org.apache.spark.sql.catalyst.plans.logical.Statistics
import org.apache.spark.sql.catalyst.util.{truncatedString, CharVarcharReadMode, CharVarcharReadPolicy}
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits.CatalogHelper
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits.IdentifierHelper
import org.apache.spark.sql.connector.catalog.Column
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.connector.catalog.MetadataColumn
import org.apache.spark.sql.connector.catalog.Table
import org.apache.spark.sql.connector.catalog.TableCatalog
import org.apache.spark.sql.connector.catalog.V2TableUtil
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.datasources.v2.{ChangelogTable, DataSourceV2Relation}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.sql.util.SchemaValidationMode.{ALLOW_NEW_TOP_LEVEL_FIELDS, PROHIBIT_CHANGES}
import org.apache.spark.util.ArrayImplicits._

/**
 * A reference to a V2 table or changelog.
 *
 * References are placeholders for table metadata and are replaced with actual table versions
 * during analysis, allowing Spark to reload the requested snapshot or the current table. The newly
 * loaded table metadata is validated against the original metadata depending on the context.
 * For instance, temporary views with fully resolved logical plans retain their captured schema.
 */
private[sql] sealed abstract class V2Reference
  extends LeafNode with MultiInstanceRelation with NamedRelation {

  def catalog: TableCatalog

  def identifier: Identifier

  def options: CaseInsensitiveStringMap

  def info: TableInfo

  override def output: Seq[AttributeReference]

  def context: Context

  def timeTravelSpec: Option[TimeTravelSpec] = None

  /** The read mode that the referenced relation recorded, see [[DataSourceV2Relation]]. */
  def charVarcharReadMode: Option[CharVarcharReadMode]
  def readPolicy: CharVarcharReadPolicy

  override def newInstance(): V2Reference

  override def name: String = V2TableUtil.toQualifiedName(catalog, identifier)

  override def computeStats(): Statistics = Statistics.DUMMY

  override def simpleString(maxFields: Int): String = {
    val outputString = truncatedString(output, "[", ", ", "]", maxFields)
    s"${nodeName.stripPrefix("V2")}$outputString $name"
  }

  def toRelation(table: Table, resolvedCatalog: TableCatalog = catalog): DataSourceV2Relation = {
    DataSourceV2Relation(table, output, Some(resolvedCatalog), Some(identifier), options,
      timeTravelSpec = timeTravelSpec, charVarcharReadMode = charVarcharReadMode)(readPolicy)
  }
}

/** A reference that reloads table metadata, honoring an explicit time-travel specification. */
private[sql] case class V2TableReference private[analysis](
    catalog: TableCatalog,
    identifier: Identifier,
    options: CaseInsensitiveStringMap,
    info: TableInfo,
    output: Seq[AttributeReference],
    context: Context,
    charVarcharReadMode: Option[CharVarcharReadMode] = None,
    readPolicy: CharVarcharReadPolicy = CharVarcharReadPolicy.fromConf(SQLConf.get),
    override val timeTravelSpec: Option[TimeTravelSpec] = None)
    extends V2Reference {

  override def newInstance(): V2TableReference = {
    copy(output = output.map(_.newInstance()))
  }
}

private[sql] object V2TableReference {

  case class TableInfo(
      tableId: Option[String],
      columns: Seq[Column],
      metadataColumns: Seq[MetadataColumn])
}

/**
 * A reference that retains the requested changelog context and captured post-processing metadata.
 * Re-resolution reloads the changelog while preserving the analyzed CDC operators and schema.
 */
private[sql] case class V2ChangelogReference private[analysis](
    catalog: TableCatalog,
    identifier: Identifier,
    options: CaseInsensitiveStringMap,
    changelog: ChangelogTable,
    info: TableInfo,
    output: Seq[AttributeReference],
    context: Context,
    charVarcharReadMode: Option[CharVarcharReadMode] = None,
    readPolicy: CharVarcharReadPolicy = CharVarcharReadPolicy.fromConf(SQLConf.get))
    extends V2Reference {

  override def newInstance(): V2ChangelogReference = {
    copy(output = output.map(_.newInstance()))
  }
}

private[sql] object V2Reference {

  sealed trait Context {
    /** Whether re-resolution may reuse the per-query relation cache. */
    def cacheable: Boolean

    /** Whether re-resolution may reuse the shared (CACHE TABLE) relation cache. */
    def sharedCacheable: Boolean
  }

  /** Context for relations that are re-resolved on access of a dataframe temp view. */
  case class TemporaryViewContext(viewName: Seq[String]) extends Context {
    val cacheable = true
    val sharedCacheable = true
  }

  /** Context for relations that are re-resolved through a transaction catalog. */
  case object TransactionContext extends Context {
    val cacheable = true
    val sharedCacheable = false
  }

  /** Context for write targets. */
  case object WriteTargetContext extends Context {
    val cacheable = false
    val sharedCacheable = false
  }

  def createForTempView(relation: DataSourceV2Relation, viewName: Seq[String]): V2Reference = {
    create(relation, TemporaryViewContext(viewName))
  }

  // V2Reference nodes in the transaction context are produced by
  // UnresolveRelationsInTransaction which unresolves already resolved relations.
  def createForTransaction(relation: DataSourceV2Relation): V2Reference = {
    create(relation, TransactionContext)
  }

  def createForWriteTarget(relation: DataSourceV2Relation): V2Reference = {
    create(relation, WriteTargetContext)
  }

  private def create(relation: DataSourceV2Relation, context: Context): V2Reference = {
    val catalog = relation.catalog.get.asTableCatalog
    val identifier = relation.identifier.get
    val info = TableInfo(
      tableId = Option(relation.table.id),
      columns = relation.table.columns.toImmutableArraySeq,
      metadataColumns = V2TableUtil.extractMetadataColumns(relation))
    val ref = relation.table match {
      case changelog: ChangelogTable =>
        V2ChangelogReference(catalog, identifier, relation.options, changelog, info,
          relation.output, context, relation.charVarcharReadMode, relation.readPolicy)
      case _ =>
        V2TableReference(catalog, identifier, relation.options, info, relation.output, context,
          relation.charVarcharReadMode, relation.readPolicy, relation.timeTravelSpec)
    }
    ref.copyTagsFrom(relation)
    ref
  }
}

private[sql] object V2ReferenceUtils extends SQLConfHelper {

  def validateLoadedTable(table: Table, ref: V2Reference): Unit = {
    ref.context match {
      case ctx: TemporaryViewContext =>
        validateLoadedTableInTempView(table, ref, ctx)
      case TransactionContext | WriteTargetContext =>
        validateNoChanges(table, ref)
      case ctx =>
        throw SparkException.internalError(s"Unknown table ref context: ${ctx.getClass.getName}")
    }
  }

  private def validateNoChanges(table: Table, ref: V2Reference): Unit = {
    // Make sure the table was not dropped and recreated.
    ref.info.tableId.foreach(V2TableUtil.validateTableId(ref.name, _, table))

    // Do not allow schema evolution to pre-analysed dataframes that are later used in
    // transactional writes. This is because the entire plans was built based on the original schema
    // and any schema change would make the plan structurally invalid. This is inline with the
    // semantics of SPARK-54444.
    val dataErrors = V2TableUtil.validateCapturedColumns(
      table = table,
      originCols = ref.info.columns,
      mode = PROHIBIT_CHANGES,
      checkIds = true)
    if (dataErrors.nonEmpty) {
      throw QueryCompilationErrors.columnsChangedAfterAnalysis(ref.name, dataErrors)
    }

    val metaErrors = V2TableUtil.validateCapturedMetadataColumns(
      table,
      ref.info.metadataColumns,
      mode = PROHIBIT_CHANGES,
      checkIds = true)
    if (metaErrors.nonEmpty) {
      throw QueryCompilationErrors.metadataColumnsChangedAfterAnalysis(ref.name, metaErrors)
    }
  }

  private def validateLoadedTableInTempView(
      table: Table,
      ref: V2Reference,
      ctx: TemporaryViewContext): Unit = {
    val tableName = ref.identifier.toQualifiedNameParts(ref.catalog)

    val dataErrors = V2TableUtil.validateCapturedColumns(
      table,
      ref.info.columns,
      mode = ALLOW_NEW_TOP_LEVEL_FIELDS,
      checkIds = false)
    if (dataErrors.nonEmpty) {
      throw QueryCompilationErrors.columnsChangedAfterViewWithPlanCreation(
        ctx.viewName,
        tableName,
        dataErrors)
    }

    val metaErrors = V2TableUtil.validateCapturedMetadataColumns(
      table,
      ref.info.metadataColumns,
      mode = PROHIBIT_CHANGES, // metadata columns are projected on demand
      checkIds = false)
    if (metaErrors.nonEmpty) {
      throw QueryCompilationErrors.metadataColumnsChangedAfterViewWithPlanCreation(
        ctx.viewName,
        tableName,
        metaErrors)
    }
  }
}
