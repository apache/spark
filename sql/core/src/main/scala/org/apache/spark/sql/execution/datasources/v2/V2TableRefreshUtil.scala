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

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.analysis.ChangelogCacheKey
import org.apache.spark.sql.catalyst.plans.logical.{Command, LogicalPlan}
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.connector.catalog.{Identifier, Table, TableCatalog, V2TableUtil}
import org.apache.spark.sql.connector.catalog.CatalogV2Util
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.sql.util.SchemaValidationMode
import org.apache.spark.sql.util.SchemaValidationMode.ALLOW_NEW_FIELDS
import org.apache.spark.sql.util.SchemaValidationMode.PROHIBIT_CHANGES

private[sql] object V2TableRefreshUtil extends Logging {
  private type CurrentTableKey = (TableCatalog, Identifier, CaseInsensitiveStringMap)

  /**
   * Refreshes table metadata for tables in the plan.
   *
   * This method reloads table metadata from the catalog and validates:
   *  - Table identity: Ensures table ID has not changed
   *  - Column IDs: Verifies column IDs have not changed
   *  - Data columns: Verifies captured columns align with the current schema
   *  - Metadata columns: Checks metadata column consistency
   *
   * Tables with time travel specifications and changelogs with an explicit ending bound are
   * skipped because they reference captured historical data.
   * Open-ended changelogs are refreshed even when only versioned tables are refreshed.
   *
   * Schema validation mode depends on the underlying plan. Commands, for instance,
   * prohibit any schema changes while queries permit adding columns.
   *
   * @param spark the currently active Spark session
   * @param plan the logical plan to refresh
   * @param versionedOnly indicates whether to refresh only versioned tables
   * @param useSharedRelationCache whether tables may be taken from the shared relation cache
   * @return plan with refreshed table metadata
   */
  def refresh(
      spark: SparkSession,
      plan: LogicalPlan,
      versionedOnly: Boolean = false,
      useSharedRelationCache: Boolean = true): LogicalPlan = {
    refresh(
      spark, plan, versionedOnly, determineSchemaValidationMode(plan), useSharedRelationCache)
  }

  /**
   * Refreshes table metadata for tables in the plan.
   *
   * This method reloads table metadata from the catalog and validates:
   *  - Table identity: Ensures table ID has not changed
   *  - Column IDs: Verifies column IDs have not changed
   *  - Data columns: Verifies captured columns align with the current schema
   *  - Metadata columns: Checks metadata column consistency
   *
   * Tables with time travel specifications and changelogs with an explicit ending bound are
   * skipped because they reference captured historical data.
   * Open-ended changelogs are refreshed even when only versioned tables are refreshed.
   *
   * @param spark the currently active Spark session
   * @param plan the logical plan to refresh
   * @param versionedOnly indicates whether to refresh only versioned tables
   * @param schemaValidationMode schema validation mode to use
   * @param useSharedRelationCache whether tables may be taken from the shared relation cache.
   *                               Must be false inside a transaction: a shared cache match does
   *                               not prove that the cached table is the snapshot the
   *                               transaction catalog pinned.
   * @return plan with refreshed table metadata
   */
  def refresh(
      spark: SparkSession,
      plan: LogicalPlan,
      versionedOnly: Boolean,
      schemaValidationMode: SchemaValidationMode,
      useSharedRelationCache: Boolean): LogicalPlan = {
    val currentTables = mutable.HashMap.empty[CurrentTableKey, Table]
    val currentChangelogs = mutable.HashMap.empty[ChangelogCacheKey, ChangelogTable]
    plan transformWithSubqueries {
      case r @ ExtractV2CatalogAndIdentifier(catalog, ident)
          if isRefreshEligible(r, versionedOnly) =>
        val currentTable = r.table match {
          case captured: ChangelogTable =>
            val stateOptions = CatalogV2Util.extractChangelogStateOptions(catalog, r.options)
            val key = ChangelogCacheKey(catalog, ident, captured.changelogContext, stateOptions)
            val current = currentChangelogs.getOrElseUpdate(key,
              ChangelogTable.load(catalog, ident, captured.changelogContext, stateOptions))
            captured.validateRefresh(current)
            current.copy(resolved = captured.resolved)
          case _ =>
            val stateOptions = CatalogV2Util.extractTableStateOptions(catalog, r.options)
            currentTables.getOrElseUpdate((catalog, ident, stateOptions), {
              val tableName = V2TableUtil.toQualifiedName(catalog, ident)
              val cachedRelation = if (useSharedRelationCache) {
                lookupCachedRelation(spark, catalog, ident, r.table, stateOptions)
              } else {
                None
              }
              cachedRelation match {
                case Some(cached) =>
                  logDebug(s"Refreshing table metadata for $tableName using shared relation cache")
                  cached.table
                case _ =>
                  logDebug(s"Refreshing table metadata for $tableName using catalog")
                  CatalogV2Util.getTableWithStateOptions(catalog, ident, stateOptions)
              }
            })
        }
        validateAndRebind(currentTable, r, schemaValidationMode)
    }
  }

  // Changelogs apply only to versioned sources, so an open-ended changelog is refreshed even
  // when the refresh covers only versioned relations. A bounded changelog references captured
  // historical data and is never refreshed.
  private def isRefreshEligible(
      relation: DataSourceV2Relation,
      versionedOnly: Boolean): Boolean = relation.table match {
    case changelog: ChangelogTable => !changelog.isBounded
    case _ if relation.timeTravelSpec.nonEmpty => false
    case _ => relation.isVersioned || !versionedOnly
  }

  private def validateAndRebind(
      currentTable: Table,
      relation: DataSourceV2Relation,
      schemaValidationMode: SchemaValidationMode): LogicalPlan = {
    validateTableIdentity(currentTable, relation)
    validateDataColumns(currentTable, relation, schemaValidationMode)
    validateMetadataColumns(currentTable, relation, schemaValidationMode)
    val refreshed = relation.copy(table = currentTable)
    if (schemaValidationMode == ALLOW_NEW_FIELDS) {
      val rebound = AnalyzedSchemaProjection.rebindToAnalyzedSchema(refreshed)
      if (relation.readPolicy.inScan) {
        // Keep the captured read policy even if a cache rebuild analyzes the parent again.
        rebound.setAnalyzed()
      }
      rebound
    } else {
      refreshed
    }
  }

  private def lookupCachedRelation(
      spark: SparkSession,
      catalog: TableCatalog,
      ident: Identifier,
      table: Table,
      stateOptions: CaseInsensitiveStringMap): Option[DataSourceV2Relation] = {
    CatalogV2Util.lookupCachedRelationWithStateOptions(
      spark.sharedState.relationCache, catalog, ident, table, stateOptions)
  }

  // it is not safe to allow any schema changes in commands (e.g. CTAS, RTAS, MERGE)
  private def determineSchemaValidationMode(plan: LogicalPlan): SchemaValidationMode = {
    if (containsCommand(plan)) PROHIBIT_CHANGES else ALLOW_NEW_FIELDS
  }

  private def containsCommand(plan: LogicalPlan): Boolean = {
    plan.exists(_.isInstanceOf[Command])
  }

  private def validateTableIdentity(currentTable: Table, relation: DataSourceV2Relation): Unit = {
    V2TableUtil.validateTableId(relation.name, relation.table.id, currentTable)
  }

  private def validateDataColumns(
      currentTable: Table,
      relation: DataSourceV2Relation,
      mode: SchemaValidationMode): Unit = {
    val errors = V2TableUtil.validateCapturedColumns(currentTable, relation, mode, checkIds = true)
    if (errors.nonEmpty) {
      throw QueryCompilationErrors.columnsChangedAfterAnalysis(relation.name, errors)
    }
  }

  private def validateMetadataColumns(
      currentTable: Table,
      relation: DataSourceV2Relation,
      mode: SchemaValidationMode): Unit = {
    val errors = V2TableUtil.validateCapturedMetadataColumns(
      currentTable,
      relation,
      mode,
      checkIds = true)
    if (errors.nonEmpty) {
      throw QueryCompilationErrors.metadataColumnsChangedAfterAnalysis(relation.name, errors)
    }
  }
}
