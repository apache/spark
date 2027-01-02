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

package org.apache.spark.sql.execution.command

import scala.collection.mutable

import org.json4s.JsonAST.{JArray, JString}
import org.json4s.jackson.JsonMethods._

import org.apache.spark.SparkException
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.catalyst.{CapturesConfig, SQLConfHelper, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis.{AnalysisContext, FakeLocalCatalog, GlobalTempView, LocalTempView, ResolvedIdentifier, ResolvedPersistentView, SchemaEvolution, SchemaTypeEvolution, SchemaUnsupported, VariableResolution, ViewSchemaMode, ViewType}
import org.apache.spark.sql.catalyst.analysis.V2Reference
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType, TemporaryViewRelation}
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, SubqueryExpression, VariableReference}
import org.apache.spark.sql.catalyst.plans.logical.{AlterViewAs, AnalysisOnlyCommand, CreateTempView, CreateView, CTEInChildren, CTERelationDef, DefinesView, LogicalPlan, Project, View, WithCTE}
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.classic.ClassicConversions.castToImpl
import org.apache.spark.sql.connector.catalog.{CatalogManager, CatalogPlugin, Identifier, ViewCatalog}
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits.{IdentifierHelper, NamespaceHelper}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.datasources.v2.{ChangelogTable, DataSourceV2Relation}
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.metricview.logical.{MetricViewPlaceholder, ResolvedMetricView}
import org.apache.spark.sql.types.{MetadataBuilder, StructType}
import org.apache.spark.sql.util.SchemaUtils
import org.apache.spark.util.ArrayImplicits._

/**
 * Create or replace a view with given query plan. This command will generate some view-specific
 * properties(e.g. view default database, view query output column names) and store them as
 * properties in metastore, if we need to create a permanent view.
 *
 * Note: this is the v1 (session catalog) path. Permanent-view checks (no temp-object refs,
 * no auto-generated aliases, no cycles) run at exec time here because Dataset-built commands
 * can be constructed with `isAnalyzed=true` and bypass the analyzer's recapture path. The v2
 * equivalent is [[org.apache.spark.sql.catalyst.plans.logical.CreateView]]; its checks run at
 * analysis time via [[CheckViewReferences]]. Mirror any new validation in both places.
 *
 * @param name the name of this view.
 * @param userSpecifiedColumns the output column names and optional comments specified by users,
 *                             can be Nil if not specified.
 * @param comment the comment of this view.
 * @param collation the collation of this view.
 * @param properties the properties of this view.
 * @param originalText the original SQL text of this view, can be None if this view is created via
 *                     Dataset API.
 * @param plan the logical plan that represents the view; this is used to generate the logical
 *             plan for temporary view and the view schema.
 * @param allowExisting if true, and if the view already exists, noop; if false, and if the view
 *                already exists, throws analysis exception.
 * @param replace if true, and if the view already exists, updates it; if false, and if the view
 *                already exists, throws analysis exception.
 * @param viewType the expected view type to be created with this command.
 * @param viewSchemaMode the tolerance of the view towards schema changes
 * @param isAnalyzed whether this command is analyzed or not.
 */
case class CreateViewCommand(
    name: TableIdentifier,
    userSpecifiedColumns: Seq[(String, Option[String])],
    comment: Option[String],
    collation: Option[String],
    properties: Map[String, String],
    originalText: Option[String],
    plan: LogicalPlan,
    allowExisting: Boolean,
    replace: Boolean,
    viewType: ViewType,
    viewSchemaMode: ViewSchemaMode = SchemaUnsupported,
    isAnalyzed: Boolean = false,
    referredTempFunctions: Seq[String] = Seq.empty,
    referredTempVariablesUnderIdentifier: Seq[Seq[String]] = Seq.empty)
  extends RunnableCommand
  with AnalysisOnlyCommand
  with CTEInChildren
  with CreateTempView
  with DefinesView {

  import ViewHelper._

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[LogicalPlan]): CreateViewCommand = {
    assert(!isAnalyzed)
    copy(plan = newChildren.head)
  }

  // `plan` needs to be analyzed, but shouldn't be optimized so that caching works correctly.
  override def childrenToAnalyze: Seq[LogicalPlan] = plan :: Nil

  def markAsAnalyzed(analysisContext: AnalysisContext): LogicalPlan = {
    copy(
      isAnalyzed = true,
      // Collect the referred temporary functions from AnalysisContext
      referredTempFunctions = analysisContext.referredTempFunctionNames.toSeq,
      // The analyzed plan no longer mentions the variables read by IDENTIFIER clauses.
      referredTempVariablesUnderIdentifier =
        analysisContext.referredTempVariableNamesUnderIdentifier.toSeq)
  }

  private def isTemporary = viewType == LocalTempView || viewType == GlobalTempView

  override def run(sparkSession: SparkSession): Seq[Row] = {
    if (!isAnalyzed) {
      throw QueryCompilationErrors.logicalPlanForViewNotAnalyzedError()
    }
    val analyzedPlan = plan

    if (userSpecifiedColumns.nonEmpty) {
      if (userSpecifiedColumns.length > analyzedPlan.output.length) {
        throw QueryCompilationErrors.cannotCreateViewNotEnoughColumnsError(
          name.nameParts, userSpecifiedColumns.map(_._1), analyzedPlan)
      } else if (userSpecifiedColumns.length < analyzedPlan.output.length) {
        throw QueryCompilationErrors.cannotCreateViewTooManyColumnsError(
          name.nameParts, userSpecifiedColumns.map(_._1), analyzedPlan)
      }
      if (viewSchemaMode == SchemaEvolution) {
        throw SparkException.internalError(
          "View with user column list has viewSchemaMode EVOLUTION")
      }
    }

    val catalog = sparkSession.sessionState.catalog

    // When creating a permanent view, not allowed to reference temporary objects.
    // This should be called after `qe.assertAnalyzed()` (i.e., `child` can be resolved)
    // A variable read via an IDENTIFIER clause is absent from the analyzed plan (the placeholder is
    // replaced by the evaluated name), so it cannot be rediscovered by scanning `analyzedPlan` --
    // notably when the IDENTIFIER sits inside a scalar subquery. Pass the recorded names explicitly
    // so a persisted view still rejects the dependency, honoring
    // `spark.sql.legacy.allowSessionVariableInPersistedView` like ALTER VIEW.
    val referredVarsUnderIdentifier =
      if (sparkSession.sessionState.conf.getConf(SQLConf.VARIABLES_UNDER_IDENTIFIER_IN_VIEW)) {
        Nil
      } else {
        referredTempVariablesUnderIdentifier
      }
    verifyTemporaryObjectsNotExists(
      isTemporary, name.nameParts, analyzedPlan, referredTempFunctions,
      referredVarsUnderIdentifier)
    verifyAutoGeneratedAliasesNotExists(analyzedPlan, isTemporary, name.nameParts)

    SchemaUtils.checkIndeterminateCollationInSchema(plan.schema)

    if (viewType == LocalTempView) {
      val aliasedPlan = aliasPlan(sparkSession, analyzedPlan, userSpecifiedColumns)
      val tableDefinition = createTemporaryViewRelation(
        name,
        sparkSession,
        replace,
        catalog.getRawTempView,
        originalText,
        analyzedPlan,
        aliasedPlan,
        referredTempFunctions,
        collation,
        referredTempVariablesUnderIdentifier = referredTempVariablesUnderIdentifier)
      catalog.createTempView(name.table, tableDefinition, overrideIfExists = replace)
    } else if (viewType == GlobalTempView) {
      val db = sparkSession.sessionState.conf.getConf(StaticSQLConf.GLOBAL_TEMP_DATABASE)
      val viewIdent = TableIdentifier(name.table, Option(db))
      val aliasedPlan = aliasPlan(sparkSession, analyzedPlan, userSpecifiedColumns)
      val tableDefinition = createTemporaryViewRelation(
        viewIdent,
        sparkSession,
        replace,
        catalog.getRawGlobalTempView,
        originalText,
        analyzedPlan,
        aliasedPlan,
        referredTempFunctions,
        referredTempVariablesUnderIdentifier = referredTempVariablesUnderIdentifier)
      catalog.createGlobalTempView(name.table, tableDefinition, overrideIfExists = replace)
    } else if (catalog.tableExists(name)) {
      val tableMetadata = catalog.getTableMetadata(name)
      if (allowExisting) {
        // Handles `CREATE VIEW IF NOT EXISTS v0 AS SELECT ...`. Does nothing when the target view
        // already exists.
      } else if (!tableMetadata.isViewLike) {
        throw QueryCompilationErrors.unsupportedCreateOrReplaceViewOnTableError(
          name.nameParts, replace)
      } else if (replace) {
        // Detect cyclic view reference on CREATE OR REPLACE VIEW.
        val viewIdent = tableMetadata.identifier
        val viewFullIdent = tableMetadata.fullIdent
        checkCyclicViewReference(analyzedPlan, Seq(viewFullIdent), viewFullIdent)

        // uncache the cached data before replacing an exists view
        logDebug(s"Try to uncache ${viewIdent.quotedString} before replacing.")
        CommandUtils.uncacheTableOrView(sparkSession, viewIdent)

        // Handles `CREATE OR REPLACE VIEW v0 AS SELECT ...`
        // Nothing we need to retain from the old view, so just drop and create a new one
        catalog.dropTable(viewIdent, ignoreIfNotExists = false, purge = false)
        catalog.createTable(
          prepareTable(
            sparkSession, name, originalText, analyzedPlan, userSpecifiedColumns, properties,
            viewSchemaMode, comment, collation), ignoreIfExists = false)
      } else {
        // Handles `CREATE VIEW v0 AS SELECT ...`. Throws exception when the target view already
        // exists.
        throw QueryCompilationErrors.viewAlreadyExistsError(name.nameParts)
      }
    } else {
      // Create the view if it doesn't exist.
      catalog.createTable(
        prepareTable(
          sparkSession, name, originalText, analyzedPlan, userSpecifiedColumns, properties,
          viewSchemaMode, comment, collation), ignoreIfExists = allowExisting)
    }
    Seq.empty[Row]
  }

  override def withCTEDefs(cteDefs: Seq[CTERelationDef]): LogicalPlan = {
    copy(plan = WithCTE(plan, cteDefs))
  }
}

/**
 * Alter a view with given query plan. If the view name contains database prefix, this command will
 * alter a permanent view matching the given name, or throw an exception if view not exist. Else,
 * this command will try to alter a temporary view first, if view not exist, try permanent view
 * next, if still not exist, throw an exception.
 *
 * Note: this is the v1 (session catalog) path. Permanent-view checks (no temp-object refs,
 * no auto-generated aliases, no cycles) run at exec time here because Dataset-built commands
 * can be constructed with `isAnalyzed=true` and bypass the analyzer's recapture path. The v2
 * equivalent is [[org.apache.spark.sql.catalyst.plans.logical.AlterViewAs]]; its checks run at
 * analysis time via [[CheckViewReferences]]. Mirror any new validation in both places.
 *
 * @param name the name of this view.
 * @param originalText the original SQL text of this view. Note that we can only alter a view by
 *                     SQL API, which means we always have originalText.
 * @param query the logical plan that represents the view; this is used to generate the new view
 *              schema.
 */
case class AlterViewAsCommand(
    name: TableIdentifier,
    originalText: String,
    query: LogicalPlan,
    isAnalyzed: Boolean = false,
    referredTempFunctions: Seq[String] = Seq.empty,
    referredTempVariablesUnderIdentifier: Seq[Seq[String]] = Seq.empty)
  extends RunnableCommand with AnalysisOnlyCommand with CTEInChildren with DefinesView {

  import ViewHelper._

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[LogicalPlan]): AlterViewAsCommand = {
    assert(!isAnalyzed)
    copy(query = newChildren.head)
  }

  override def childrenToAnalyze: Seq[LogicalPlan] = query :: Nil

  def markAsAnalyzed(analysisContext: AnalysisContext): LogicalPlan = {
    copy(
      isAnalyzed = true,
      // Collect the referred temporary functions from AnalysisContext
      referredTempFunctions = analysisContext.referredTempFunctionNames.toSeq,
      // The analyzed plan no longer mentions the variables read by IDENTIFIER clauses.
      referredTempVariablesUnderIdentifier =
        analysisContext.referredTempVariableNamesUnderIdentifier.toSeq)
  }

  override def run(session: SparkSession): Seq[Row] = {
    val isTemporary = session.sessionState.catalog.isTempView(name)
    // As in CREATE VIEW, a persisted view may not depend on a session variable read via an
    // IDENTIFIER clause. `spark.sql.legacy.allowSessionVariableInPersistedView` relaxes this, and
    // it must be honored here too so ALTER VIEW is consistent with CREATE VIEW.
    val referredVarsUnderIdentifier =
      if (session.sessionState.conf.getConf(SQLConf.VARIABLES_UNDER_IDENTIFIER_IN_VIEW)) {
        Nil
      } else {
        referredTempVariablesUnderIdentifier
      }
    verifyTemporaryObjectsNotExists(
      isTemporary, name.nameParts, query, referredTempFunctions,
      referredVarsUnderIdentifier)
    verifyAutoGeneratedAliasesNotExists(query, isTemporary, name.nameParts)
    SchemaUtils.checkIndeterminateCollationInSchema(query.schema)
    if (isTemporary) {
      alterTemporaryView(session, query)
    } else {
      alterPermanentView(session, query)
    }
    Seq.empty[Row]
  }

  private def alterTemporaryView(session: SparkSession, analyzedPlan: LogicalPlan): Unit = {
    val catalog = session.sessionState.catalog
    val getRawTempView: String => Option[TemporaryViewRelation] = if (name.database.isEmpty) {
      catalog.getRawTempView
    } else {
      catalog.getRawGlobalTempView
    }
    val tableDefinition = createTemporaryViewRelation(
      name,
      session,
      replace = true,
      getRawTempView,
      Some(originalText),
      analyzedPlan,
      aliasedPlan = analyzedPlan,
      referredTempFunctions,
      referredTempVariablesUnderIdentifier = referredTempVariablesUnderIdentifier)
    session.sessionState.catalog.alterTempViewDefinition(name, tableDefinition)
  }

  private def alterPermanentView(session: SparkSession, analyzedPlan: LogicalPlan): Unit = {
    val viewMeta = session.sessionState.catalog.getTableMetadata(name)

    // Detect cyclic view reference on ALTER VIEW.
    val viewIdent = viewMeta.identifier
    val viewFullIdent = viewMeta.fullIdent
    checkCyclicViewReference(analyzedPlan, Seq(viewFullIdent), viewFullIdent)

    logDebug(s"Try to uncache ${viewIdent.quotedString} before replacing.")
    CommandUtils.uncacheTableOrView(session, viewIdent)

    val newProperties = withColumnListMarker(
      generateViewProperties(
        viewMeta.properties,
        session,
        analyzedPlan.schema.fieldNames, // The query output column names
        analyzedPlan.schema.fieldNames, // Will match the view schema names
        viewMeta.viewSchemaMode),
      // The new view text replaces the column list too.
      hasColumnList = false)

    val newSchema = CharVarcharUtils.getRawSchema(analyzedPlan.schema)
    val updatedViewMeta = viewMeta.copy(
      schema = newSchema,
      properties = newProperties,
      viewOriginalText = Some(originalText),
      viewText = Some(originalText))

    session.sessionState.catalog.alterTable(updatedViewMeta)
  }

  override def withCTEDefs(cteDefs: Seq[CTERelationDef]): LogicalPlan = {
    copy(query = WithCTE(query, cteDefs))
  }
}

/**
 * Alter a view with given schema binding. If the view name contains database prefix, this command
 * will alter a permanent view matching the given name, or throw an exception if view not exist.
 * Else, this command will try to alter a temporary view first, if view not exist, try permanent
 * view next, if still not exist, throw an exception.
 *
 * @param name the name of this view.
 * @param viewSchemaMode The new schema binding mode.
 */
case class AlterViewSchemaBindingCommand(name: TableIdentifier, viewSchemaMode: ViewSchemaMode)
  extends LeafRunnableCommand {

  import ViewHelper._

  override def run(session: SparkSession): Seq[Row] = {
    val isTemporary = session.sessionState.catalog.isTempView(name)
    if (isTemporary) {
      throw QueryCompilationErrors.cannotAlterTempViewWithSchemaBindingError()
    }
    alterPermanentView(session, viewSchemaMode)
    Seq.empty[Row]
  }

  private def alterPermanentView(session: SparkSession, viewSchemaMode: ViewSchemaMode): Unit = {
    val viewMeta = session.sessionState.catalog.getTableMetadata(name)

    val viewIdent = viewMeta.identifier

    logDebug(s"Try to uncache ${viewIdent.quotedString} before replacing.")
    CommandUtils.uncacheTableOrView(session, viewIdent)

    // EVOLUTION views no longer store query column names, but names written by older versions
    // can remain, and may be stale if a schema sync from before SPARK-62261 kept them. Rebuild
    // such names from the schema when their count differs; names with a matching count may
    // belong to a column list, so keep them (see the TODO in ViewSyncSchemaToMetaStore).
    val schemaFieldNames = viewMeta.schema.fieldNames
    val storedColumnNames = viewMeta.viewQueryColumnNames
    val queryColumnNames =
      if (viewMeta.viewSchemaMode == SchemaEvolution && storedColumnNames.nonEmpty &&
          storedColumnNames.length != schemaFieldNames.length) {
        schemaFieldNames
      } else {
        storedColumnNames.toArray
      }

    val newSchemaMode = schemaModeForAlterView(
      viewSchemaMode,
      viewMeta.viewSchemaMode,
      viewMeta.properties,
      storedColumnNames,
      schemaFieldNames.toImmutableArraySeq)

    val newProperties = generateViewProperties(
      viewMeta.properties,
      session,
      queryColumnNames,
      schemaFieldNames,
      newSchemaMode,
      captureNewPath = false,
      preserveCapturedContext =
        !session.sessionState.conf.getConf(SQLConf.VIEW_SCHEMA_MODE_CHANGE_RECAPTURES_CONTEXT))

    val updatedViewMeta = viewMeta.copy(properties = newProperties)

    session.sessionState.catalog.alterTable(updatedViewMeta)
  }
}

/**
 * A command for users to get views in the given database.
 * If a databaseName is not given, the current database will be used.
 * The syntax of using this command in SQL is:
 * {{{
 *   SHOW VIEWS [(IN|FROM) database_name] [[LIKE] 'identifier_with_wildcards'];
 * }}}
 */
case class ShowViewsCommand(
    databaseName: String,
    tableIdentifierPattern: Option[String],
    override val output: Seq[Attribute]) extends LeafRunnableCommand {

  override def run(sparkSession: SparkSession): Seq[Row] = {
    val catalog = sparkSession.sessionState.catalog

    // Show the information of views.
    val views = tableIdentifierPattern.map(catalog.listViews(databaseName, _))
      .getOrElse(catalog.listViews(databaseName, "*"))
    views.map { tableIdent =>
      val namespace = tableIdent.database.toArray.quoted
      val tableName = tableIdent.table
      val isTemp = catalog.isTempView(tableIdent)

      Row(namespace, tableName, isTemp)
    }
  }
}

object ViewHelper extends SQLConfHelper with Logging with CapturesConfig {
  import CatalogTable._

  /**
   * Generate the view query output column names in `properties`.
   */
  private def generateQueryColumnNames(columns: Seq[String]): Map[String, String] = {
    val props = new mutable.HashMap[String, String]
    if (columns.nonEmpty) {
      props.put(VIEW_QUERY_OUTPUT_NUM_COLUMNS, columns.length.toString)
      columns.zipWithIndex.foreach { case (colName, index) =>
        props.put(s"$VIEW_QUERY_OUTPUT_COLUMN_NAME_PREFIX$index", colName)
      }
    }
    props.toMap
  }

  /**
   * Remove the view query output column names in `properties`.
   */
  private def removeQueryColumnNames(properties: Map[String, String]): Map[String, String] = {
    // We can't use `filterKeys` here, as the map returned by `filterKeys` is not serializable,
    // while `CatalogTable` should be serializable.
    properties.filterNot { case (key, _) =>
      key.startsWith(VIEW_QUERY_OUTPUT_PREFIX)
    }
  }

  /**
   * Remove the view SQL configs in `properties`.
   */
  private def removeSQLConfigs(properties: Map[String, String]): Map[String, String] = {
    // We can't use `filterKeys` here, as the map returned by `filterKeys` is not serializable,
    // while `CatalogTable` should be serializable.
    properties.filterNot { case (key, _) =>
      key.startsWith(VIEW_SQL_CONFIG_PREFIX)
    }
  }

  /**
   * Convert the viewSchemaMode to `properties`.
   * If the mode UNSUPPORTED do not store anything for backward compatibility.
   */
  private def viewSchemaModeToProps(viewSchemaMode: ViewSchemaMode): Map[String, String] = {
    if (viewSchemaMode == SchemaUnsupported) {
      Map.empty
    } else {
      val props = new mutable.HashMap[String, String]
      props.put(VIEW_SCHEMA_MODE, viewSchemaMode.toString)
      props.toMap
    }
  }

  /**
   * Convert the temporary object names to `properties`.
   */
  private def referredTempNamesToProps(
      viewNames: Seq[Seq[String]],
      functionsNames: Seq[String],
      variablesNames: Seq[Seq[String]]): Map[String, String] = {
    val viewNamesJson =
      JArray(viewNames.map(nameParts => JArray(nameParts.map(JString).toList)).toList)
    val functionsNamesJson = JArray(functionsNames.map(JString).toList)
    val variablesNamesJson =
      JArray(variablesNames.map(nameParts => JArray(nameParts.map(JString).toList)).toList)

    val props = new mutable.HashMap[String, String]
    props.put(VIEW_REFERRED_TEMP_VIEW_NAMES, compact(render(viewNamesJson)))
    props.put(VIEW_REFERRED_TEMP_FUNCTION_NAMES, compact(render(functionsNamesJson)))
    props.put(VIEW_REFERRED_TEMP_VARIABLE_NAMES, compact(render(variablesNamesJson)))
    props.toMap
  }

  /**
   * Remove the frozen resolution path from `properties` so it can be recomputed.
   */
  private def removeResolutionPath(properties: Map[String, String]): Map[String, String] = {
    properties.filterNot { case (key, _) => key == VIEW_RESOLUTION_PATH }
  }

  /**
   * Remove the temporary object names in `properties`.
   */
  private def removeReferredTempNames(properties: Map[String, String]): Map[String, String] = {
    // We can't use `filterKeys` here, as the map returned by `filterKeys` is not serializable,
    // while `CatalogTable` should be serializable.
    properties.filterNot { case (key, _) =>
      key.startsWith(VIEW_REFERRED_TEMP_VIEW_NAMES) ||
        key.startsWith(VIEW_REFERRED_TEMP_FUNCTION_NAMES) ||
        key.startsWith(VIEW_REFERRED_TEMP_VARIABLE_NAMES) ||
        key.startsWith(VIEW_REFERRED_LOCAL_VARIABLE_NAMES)
    }
  }


  /**
   * Returns `properties` with [[CatalogTable.VIEW_HAS_COLUMN_LIST]] set if `hasColumnList`, and
   * without it otherwise.
   */
  def withColumnListMarker(
      properties: Map[String, String],
      hasColumnList: Boolean): Map[String, String] = {
    if (hasColumnList) {
      properties + (CatalogTable.VIEW_HAS_COLUMN_LIST -> "true")
    } else {
      properties - CatalogTable.VIEW_HAS_COLUMN_LIST
    }
  }

  /**
   * The schema mode that ALTER VIEW ... WITH SCHEMA stores. As in CREATE VIEW, EVOLUTION on a view
   * with a column list means TYPE EVOLUTION: an EVOLUTION view is read without its column list, so
   * its columns would take the names of the query's output columns instead.
   *
   * A view has a column list only if it is not an EVOLUTION view and stores as many query output
   * column names as it has columns: EVOLUTION views may keep stale query output column names
   * written by older versions, and a column list stores one name per column, so names of a
   * different count are stale and never mean a column list. Such a view has a column list if it
   * has [[CatalogTable.VIEW_HAS_COLUMN_LIST]], which older versions keep when their ALTER VIEW
   * ... WITH SCHEMA EVOLUTION drops the column list, or, for views created before that property
   * existed, if its query output column names differ from its column names. The latter misses a
   * column list that repeats the query's column names.
   *
   * It also matches a non-EVOLUTION view whose stale query output column names an earlier ALTER
   * VIEW ... WITH SCHEMA copied, when there are as many of them as the view has columns, so ALTER
   * VIEW ... WITH SCHEMA EVOLUTION stores TYPE EVOLUTION and keeps them; CREATE OR REPLACE VIEW or
   * ALTER VIEW ... AS repairs such a view (see the TODO in ViewSyncSchemaToMetaStore).
   *
   * With [[SQLConf.VIEW_SCHEMA_EVOLUTION_DROPS_COLUMN_LIST]] set, EVOLUTION is stored on every
   * view, as in Spark 4.3 and earlier, so a view with a column list is read without it.
   */
  def schemaModeForAlterView(
      newSchemaMode: ViewSchemaMode,
      currentSchemaMode: ViewSchemaMode,
      properties: Map[String, String],
      queryColumnNames: Seq[String],
      viewColumnNames: Seq[String]): ViewSchemaMode = {
    def hasColumnList: Boolean =
      currentSchemaMode != SchemaEvolution && queryColumnNames.nonEmpty &&
        queryColumnNames.length == viewColumnNames.length &&
        (properties.get(CatalogTable.VIEW_HAS_COLUMN_LIST).contains("true") ||
          queryColumnNames != viewColumnNames)
    if (newSchemaMode == SchemaEvolution &&
        !conf.getConf(SQLConf.VIEW_SCHEMA_EVOLUTION_DROPS_COLUMN_LIST) && hasColumnList) {
      SchemaTypeEvolution
    } else {
      newSchemaMode
    }
  }

  /**
   * Generate the view properties in CatalogTable, including:
   * 1. view default database that is used to provide the default database name on view resolution.
   * 2. the output column names of the query that creates a view, this is used to map the output of
   *    the view child to the view output during view resolution.
   * 3. the SQL configs when creating the view.
   *
   * @param properties the `properties` in CatalogTable.
   * @param session the spark session.
   * @param analyzedPlan the analyzed logical plan that represents the child of a view.
   * @param stripSystemSessionFromStoredPath when true (persisted views), omit `system.session`
   *                                           from [[VIEW_RESOLUTION_PATH]]; temporary views keep
   *                                           it so nested temp resolution still works.
   * @param preserveCapturedContext when true (the view text is unchanged, e.g. ALTER VIEW ... WITH
   *                                SCHEMA), keep the stored default catalog/namespace and SQL
   *                                configs instead of capturing the current session's.
   * @return new view properties including view default database and query column names properties.
   */
  // scalastyle:off argcount
  def generateViewProperties(
      properties: Map[String, String],
      session: SparkSession,
      queryOutput: Array[String],
      fieldNames: Array[String],
      viewSchemaMode: ViewSchemaMode,
      tempViewNames: Seq[Seq[String]] = Seq.empty,
      tempFunctionNames: Seq[String] = Seq.empty,
      tempVariableNames: Seq[Seq[String]] = Seq.empty,
      stripSystemSessionFromStoredPath: Boolean = true,
      captureNewPath: Boolean = true,
      preserveCapturedContext: Boolean = false): Map[String, String] = {
    // scalastyle:on argcount

    val conf = session.sessionState.conf

    // Generate the query column names, throw an AnalysisException if there exists duplicate column
    // names.
    SchemaUtils.checkColumnNameDuplication(fieldNames.toImmutableArraySeq, conf.resolver)

    val queryColumnNameProps = if (viewSchemaMode == SchemaEvolution) {
      // If the view schema mode is SCHEMA EVOLUTION, we can avoid generating the query output
      // column names as table properties, and always use view schema as they are always same
      Seq()
    } else {
      generateQueryColumnNames(queryOutput.toImmutableArraySeq)
    }

    // Generate the view default catalog and namespace, as well as captured SQL configs.
    val manager = session.sessionState.catalogManager
    // Capture the effective resolution path at view creation time so the view body
    // resolves with the same path regardless of the caller's session path later.
    // When captureNewPath is false (e.g. ALTER VIEW SCHEMA BINDING), preserve the
    // existing frozen path instead of overwriting with the current session path.
    val resolutionPathProps = if (captureNewPath) {
      val expandedPathEntries = CatalogManager.pathEntriesForPersistence(
        manager, conf, stripSession = stripSystemSessionFromStoredPath)
      if (expandedPathEntries.nonEmpty) {
        Map(VIEW_RESOLUTION_PATH -> CatalogManager.serializePathEntries(expandedPathEntries))
      } else {
        Map.empty[String, String]
      }
    } else {
      properties.get(VIEW_RESOLUTION_PATH) match {
        case Some(v) => Map(VIEW_RESOLUTION_PATH -> v)
        case None => Map.empty[String, String]
      }
    }

    // The stored catalog/namespace properties are never removed below, only overwritten, so
    // keeping the captured context only needs the stored SQL configs added back.
    val capturedContextProps = if (preserveCapturedContext) {
      properties.filter { case (key, _) => key.startsWith(VIEW_SQL_CONFIG_PREFIX) }
    } else {
      catalogAndNamespaceToProps(
        manager.currentCatalog.name, manager.currentNamespace.toImmutableArraySeq) ++
        sqlConfigsToProps(conf, VIEW_SQL_CONFIG_PREFIX)
    }

    removeResolutionPath(
      removeReferredTempNames(removeSQLConfigs(removeQueryColumnNames(properties)))) ++
      capturedContextProps ++
      queryColumnNameProps ++
      referredTempNamesToProps(tempViewNames, tempFunctionNames, tempVariableNames) ++
      viewSchemaModeToProps(viewSchemaMode) ++
      resolutionPathProps
  }

  /**
   * Recursively search the logical plan to detect cyclic view references, throw an
   * AnalysisException if cycle detected.
   *
   * A cyclic view reference is a cycle of reference dependencies, for example, if the following
   * statements are executed:
   * CREATE VIEW testView AS SELECT id FROM tbl
   * CREATE VIEW testView2 AS SELECT id FROM testView
   * ALTER VIEW testView AS SELECT * FROM testView2
   * The view `testView` references `testView2`, and `testView2` also references `testView`,
   * therefore a reference cycle (testView -> testView2 -> testView) exists.
   *
   * @param plan the logical plan we detect cyclic view references from.
   * @param path the path between the altered view and current node.
   * @param viewIdent the full multi-part identifier of the altered view. We compare two views by
   *                  `desc.fullIdent` so multi-level namespaces (v2 catalogs) are distinguished.
   */
  def checkCyclicViewReference(
      plan: LogicalPlan,
      path: Seq[Seq[String]],
      viewIdent: Seq[String]): Unit = {
    // A metric view read by the plan is a `ResolvedMetricView`, or a `MetricViewPlaceholder`
    // when it is the source of another metric view, not a `View`.
    val viewRef = plan match {
      case v: View => Some(v.desc.fullIdent)
      case mv: ResolvedMetricView => Some(mv.identifier)
      case mv: MetricViewPlaceholder => Some(mv.metadata.fullIdent)
      case _ => None
    }
    viewRef match {
      case Some(ident) =>
        val newPath = path :+ ident
        // If the table identifier equals to the `viewIdent`, current view node is the same with
        // the altered view. We detect a view reference cycle, should throw an AnalysisException.
        if (ident == viewIdent) {
          throw QueryCompilationErrors.recursiveViewDetectedError(viewIdent, newPath)
        } else {
          plan.children.foreach { child =>
            checkCyclicViewReference(child, newPath, viewIdent)
          }
        }
      case None =>
        plan.children.foreach(child => checkCyclicViewReference(child, path, viewIdent))
    }

    // Detect cyclic references from subqueries nested in expressions.
    plan.expressions.foreach { expr =>
      expr.foreach {
        case s: SubqueryExpression =>
          checkCyclicViewReference(s.plan, path, viewIdent)
        case _ => // Do nothing.
      }
    }
  }

  def verifyAutoGeneratedAliasesNotExists(
      child: LogicalPlan, isTemporary: Boolean, viewNameParts: Seq[String]): Unit = {
    if (!isTemporary && !conf.allowAutoGeneratedAliasForView) {
      child.output.foreach { attr =>
        if (attr.metadata.contains("__autoGeneratedAlias")) {
          throw QueryCompilationErrors
            .notAllowedToCreatePermanentViewWithoutAssigningAliasForExpressionError(
              viewNameParts, attr)
        }
      }
    }
  }

  /**
   * Permanent views are not allowed to reference temp objects, including temp function and views
   */
  def verifyTemporaryObjectsNotExists(
      isTemporary: Boolean,
      viewNameParts: Seq[String],
      child: LogicalPlan,
      referredTempFunctions: Seq[String],
      referredTempVariablesUnderIdentifier: Seq[Seq[String]] = Seq.empty): Unit = {
    import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
    if (!isTemporary) {
      val tempViews = collectTemporaryViews(child)
      tempViews.foreach { nameParts =>
        throw QueryCompilationErrors.notAllowedToCreatePermanentViewByReferencingTempViewError(
          viewNameParts, nameParts.quoted)
      }
      referredTempFunctions.foreach { funcName =>
        throw QueryCompilationErrors.notAllowedToCreatePermanentViewByReferencingTempFuncError(
          viewNameParts, funcName)
      }
      // Variables read only by an IDENTIFIER clause are not present in `child` (the placeholder is
      // replaced by the plan built from the evaluated name), so they are collected during the
      // analysis and passed in separately.
      val tempVars =
        (collectTemporaryVariables(child) ++ referredTempVariablesUnderIdentifier).distinct
      tempVars.foreach { nameParts =>
        throw QueryCompilationErrors.notAllowedToCreatePermanentViewByReferencingTempVarError(
          viewNameParts, nameParts)
      }
    }
  }

  /**
   * Collect all temporary views and return the identifiers separately.
   */
  private def collectTemporaryViews(child: LogicalPlan): Seq[Seq[String]] = {
    def collectTempViews(child: LogicalPlan): Seq[Seq[String]] = {
      child.flatMap {
        case view: View if view.isTempView =>
          val ident = view.desc.identifier
          Seq(ident.database.toSeq :+ ident.table)
        case plan => plan.expressions.flatMap(_.flatMap {
          case e: SubqueryExpression => collectTempViews(e.plan)
          case _ => Seq.empty
        })
      }.distinct
    }
    collectTempViews(child)
  }

  /**
   * Collect all temporary SQL variables and return the identifiers separately.
   */
  def collectTemporaryVariables(child: LogicalPlan): Seq[Seq[String]] =
    collectVariables(child, _ => true)

  /**
   * Collect the names of the variables in `child` that are local variables of a SQL script, and
   * of those among `referredTempVariablesUnderIdentifier`, which `child` does not mention.
   */
  private def collectLocalVariables(
      session: SparkSession,
      child: LogicalPlan,
      referredTempVariablesUnderIdentifier: Seq[Seq[String]]): Seq[Seq[String]] = {
    val catalogManager = session.sessionState.catalogManager
    val variableResolution =
      new VariableResolution(catalogManager.tempVariableManager, catalogManager)
    (collectVariables(child, _.catalog == FakeLocalCatalog) ++
      referredTempVariablesUnderIdentifier.filter(
        variableResolution.lookupVariable(_).exists(_.catalog == FakeLocalCatalog))).distinct
  }

  /**
   * Convert the names of the referred local variables of a SQL script to `properties`. A view
   * that refers to none has no such property.
   */
  private def localVariableNamesToProps(names: Seq[Seq[String]]): Map[String, String] = {
    if (names.isEmpty) {
      Map.empty
    } else {
      val json = JArray(names.map(nameParts => JArray(nameParts.map(JString).toList)).toList)
      Map(VIEW_REFERRED_LOCAL_VARIABLE_NAMES -> compact(render(json)))
    }
  }

  private def collectVariables(
      child: LogicalPlan,
      predicate: VariableReference => Boolean): Seq[Seq[String]] = {
    def collectVars(child: LogicalPlan): Seq[Seq[String]] = {
      child.flatMap { plan =>
        plan.expressions.flatMap(_.flatMap {
          case e: SubqueryExpression => collectVars(e.plan)
          case r: VariableReference if predicate(r) => Seq(r.originalNameParts)
          case _ => Seq.empty
        })
      }.distinct
    }
    collectVars(child)
  }

  /**
   * Returns a [[TemporaryViewRelation]] that contains information about a temporary view
   * to create, given an analyzed plan of the view. If a temp view is to be replaced and it is
   * cached, it will be uncached before being replaced.
   *
   * @param name the name of the temporary view to create/replace.
   * @param session the spark session.
   * @param replace if true and the existing view is cached, it will be uncached.
   * @param getRawTempView the function that returns an optional raw plan of the local or
   *                       global temporary view.
   * @param originalText the original SQL text of this view, can be None if this view is created via
   *                     Dataset API or spark.sql.legacy.storeAnalyzedPlanForView is set to true.
   * @param analyzedPlan the logical plan that represents the view; this is used to generate the
   *                     logical plan for temporary view and the view schema.
   * @param aliasedPlan the aliased logical plan based on the user specified columns. If there are
   *                    no user specified plans, this should be same as `analyzedPlan`.
   */
  def createTemporaryViewRelation(
      name: TableIdentifier,
      session: SparkSession,
      replace: Boolean,
      getRawTempView: String => Option[TemporaryViewRelation],
      originalText: Option[String],
      analyzedPlan: LogicalPlan,
      aliasedPlan: LogicalPlan,
      referredTempFunctions: Seq[String],
      collation: Option[String] = None,
      referredTempVariablesUnderIdentifier: Seq[Seq[String]] = Seq.empty)
    : TemporaryViewRelation = {
    val rawTempView = getRawTempView(name.table)
    val uncache = rawTempView.map { r =>
      needsToUncache(r, aliasedPlan)
    }.getOrElse(false)
    val storeAnalyzedPlanForView = session.sessionState.conf.storeAnalyzedPlanForView ||
      originalText.isEmpty
    if (replace && uncache) {
      logDebug(s"Try to uncache ${name.quotedString} before replacing.")
      if (!storeAnalyzedPlanForView) {
        // Skip cyclic check because when stored analyzed plan for view, the depended
        // view is already converted to the underlying tables. So no cyclic views.
        checkCyclicViewReference(analyzedPlan, Seq(name.nameParts), name.nameParts)
      }
      CommandUtils.uncacheTableOrView(session, name)
    }
    // When called from CreateViewCommand, this function determines the collation from the
    // DEFAULT COLLATION clause in the query or assigns None if unspecified.
    // When called from AlterViewAsCommand, it retrieves the collation from the view's metadata.
    val defaultCollation = if (collation.isDefined) {
      collation
    } else if (rawTempView.isDefined) {
      rawTempView.get.tableMeta.collation
    } else {
      None
    }
    if (!storeAnalyzedPlanForView) {
      TemporaryViewRelation(
        prepareTemporaryView(
          name,
          session,
          analyzedPlan,
          aliasedPlan.schema,
          originalText.get,
          referredTempFunctions,
          defaultCollation,
          referredTempVariablesUnderIdentifier))
    } else {
      TemporaryViewRelation(
        prepareTemporaryViewStoringAnalyzedPlan(name, aliasedPlan, defaultCollation),
        Some(prepareTemporaryViewPlan(name, aliasedPlan)))
    }
  }

  private def prepareTemporaryViewPlan(
      viewName: TableIdentifier,
      plan: LogicalPlan): LogicalPlan = {
    plan transform {
      case r: DataSourceV2Relation
          if r.catalog.isDefined && r.identifier.isDefined && r.timeTravelSpec.isEmpty =>
        r.table match {
          case changelog: ChangelogTable if changelog.isBounded => r
          case _ => V2Reference.createForTempView(r, viewName.nameParts)
        }
    }
  }

  /**
   * Checks if need to uncache the temp view being replaced.
   */
  private def needsToUncache(
      rawTempView: TemporaryViewRelation,
      aliasedPlan: LogicalPlan): Boolean = rawTempView.plan match {
    // Do not need to uncache if the to-be-replaced temp view plan and the new plan are the
    // same-result plans.
    case Some(p) => !p.sameResult(aliasedPlan)
    // If TemporaryViewRelation doesn't store the analyzed view, always uncache.
    case None => true
  }

  /**
   * Returns a [[CatalogTable]] that contains information for temporary view.
   * Generate the view-specific properties(e.g. view default database, view query output
   * column names) and store them as properties in the CatalogTable, and also creates
   * the proper schema for the view.
   */
  private def prepareTemporaryView(
      viewName: TableIdentifier,
      session: SparkSession,
      analyzedPlan: LogicalPlan,
      viewSchema: StructType,
      originalText: String,
      tempFunctions: Seq[String],
      collation: Option[String],
      referredTempVariablesUnderIdentifier: Seq[Seq[String]] = Seq.empty): CatalogTable = {

    val tempViews = collectTemporaryViews(analyzedPlan)
    // `analyzedPlan` no longer mentions the variables an IDENTIFIER clause read, so those are
    // collected during the analysis instead (see `AnalysisContext`).
    val tempVariables =
      (collectTemporaryVariables(analyzedPlan) ++ referredTempVariablesUnderIdentifier).distinct
    val localVariables = collectLocalVariables(
      session, analyzedPlan, referredTempVariablesUnderIdentifier)
    // TBLPROPERTIES is not allowed for temporary view, so we don't use it for
    // generating temporary view properties
    val newProperties = localVariableNamesToProps(localVariables) ++ generateViewProperties(
      Map.empty,
      session,
      analyzedPlan.schema.fieldNames,
      viewSchema.fieldNames,
      SchemaUnsupported,
      tempViews,
      tempFunctions,
      tempVariables,
      stripSystemSessionFromStoredPath = false)

    CatalogTable(
      identifier = viewName,
      tableType = CatalogTableType.VIEW,
      storage = CatalogStorageFormat.empty,
      schema = viewSchema,
      viewText = Some(originalText),
      createVersion = org.apache.spark.SPARK_VERSION,
      properties = newProperties,
      collation = collation)
  }

  /**
   * Returns a [[CatalogTable]] that contains information for the temporary view storing
   * an analyzed plan.
   */
  private def prepareTemporaryViewStoringAnalyzedPlan(
      viewName: TableIdentifier,
      analyzedPlan: LogicalPlan,
      collation: Option[String]): CatalogTable = {
    CatalogTable(
      identifier = viewName,
      tableType = CatalogTableType.VIEW,
      storage = CatalogStorageFormat.empty,
      schema = analyzedPlan.schema,
      properties = Map((VIEW_STORING_ANALYZED_PLAN, "true")),
      collation = collation)
  }


  /**
   * Returns a [[CatalogTable]] that can be used to save in the catalog. Generate the view-specific
   * properties(e.g. view default database, view query output column names) and store them as
   * properties in the CatalogTable, and also creates the proper schema for the view.
   */
  def prepareTable(
      session: SparkSession,
      name: TableIdentifier,
      originalText: Option[String],
      analyzedPlan: LogicalPlan,
      userSpecifiedColumns: Seq[(String, Option[String])],
      properties: Map[String, String],
      viewSchemaMode: ViewSchemaMode,
      comment: Option[String],
      collation: Option[String],
      isMetricView: Boolean = false): CatalogTable = {
    if (originalText.isEmpty) {
      throw QueryCompilationErrors.createPersistedViewFromDatasetAPINotAllowedError()
    }
    // For metric views, preserve the per-column metadata (`metric_view.type` / `metric_view.expr`)
    // that the analyzer attaches to each dimension/measure `Alias`, even when the user supplies
    // column names with comments.
    val aliasedSchema = CharVarcharUtils.getRawSchema(
      aliasPlan(session, analyzedPlan, userSpecifiedColumns, retainMetadata = isMetricView).schema,
      session.sessionState.conf)
    val viewProperties = generateViewProperties(
      properties, session, analyzedPlan.schema.fieldNames, aliasedSchema.fieldNames, viewSchemaMode)
    val newProperties = if (isMetricView) {
      viewProperties
    } else {
      withColumnListMarker(viewProperties, hasColumnList = userSpecifiedColumns.nonEmpty)
    }

    val tableType = if (isMetricView) CatalogTableType.METRIC_VIEW else CatalogTableType.VIEW

    CatalogTable(
      identifier = name,
      tableType = tableType,
      storage = CatalogStorageFormat.empty,
      schema = aliasedSchema,
      properties = newProperties,
      viewOriginalText = originalText,
      viewText = originalText,
      comment = comment,
      collation = collation
    )
  }

  /**
   * If `userSpecifiedColumns` is defined, alias the analyzed plan to the user specified columns,
   * else return the analyzed plan directly.
   *
   * When `retainMetadata` is true, any existing column metadata on the analyzed attribute
   * (for example the `metric_view.type` / `metric_view.expr` keys the analyzer attaches to
   * metric-view columns) is preserved in the re-aliased projection. The no-comment branch
   * already preserves `attr.metadata` transitively via `child.metadata` on the new `Alias`;
   * the comment branch needs an explicit merge because it sets `explicitMetadata` to a
   * freshly constructed metadata object.
   *
   * When `retainMetadata` is false, the comment branch still keeps the raw CHAR/VARCHAR type of
   * the analyzed attribute, so that a column with a comment keeps its CHAR/VARCHAR type as a
   * column without a comment does.
   */
  def aliasPlan(
      session: SparkSession,
      analyzedPlan: LogicalPlan,
      userSpecifiedColumns: Seq[(String, Option[String])],
      retainMetadata: Boolean = false): LogicalPlan = {
    if (userSpecifiedColumns.isEmpty) {
      analyzedPlan
    } else {
      val projectList = analyzedPlan.output.zip(userSpecifiedColumns).map {
        case (attr, (colName, None)) => Alias(attr, colName)()
        case (attr, (colName, Some(colComment))) =>
          val builder = new MetadataBuilder()
          if (retainMetadata) {
            builder.withMetadata(attr.metadata)
          } else {
            // Unless CHAR/VARCHAR are first-class types, the declared type of a CHAR/VARCHAR
            // column is kept only in this entry. In every mode, getRawSchema reads the entry
            // to apply CHAR_AS_VARCHAR, so the comment must not replace it.
            CharVarcharUtils.getRawTypeString(attr.metadata).foreach { rawType =>
              builder.putString(CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, rawType)
            }
          }
          val meta = builder.putString("comment", colComment).build()
          Alias(attr, colName)(explicitMetadata = Some(meta))
      }
      session.sessionState.executePlan(Project(projectList, analyzedPlan)).analyzed
    }
  }
}

/**
 * Post-analysis check for v2 CREATE VIEW / ALTER VIEW. First rejects catalogs that do not
 * implement [[ViewCatalog]] with `MISSING_CATALOG_ABILITY.VIEWS` -- we do this before the
 * temp-object and auto-alias checks so a catalog that cannot host views at all surfaces the
 * correct root cause instead of a misleading "references temp" error. Then rejects permanent
 * views that reference temporary objects and view bodies with auto-generated aliases.
 * `referredTempFunctions` is captured by the command's `markAsAnalyzed` before this rule runs.
 * The v1 counterparts [[CreateViewCommand]] and [[AlterViewAsCommand]] keep their existing
 * exec-time checks -- Dataset-built commands bypass the analyzer's re-capture path, so the
 * exec-time safety net must stay for v1.
 */
object CheckViewReferences extends (LogicalPlan => Unit) {
  import ViewHelper._

  // Extract (catalog, identifier) for the two resolved shapes view commands reach us with:
  // `ResolvedIdentifier` for CREATE VIEW, `ResolvedPersistentView` for ALTER VIEW. Other shapes
  // are an analyzer bug.
  private def catalogAndIdent(resolved: LogicalPlan): (CatalogPlugin, Identifier) =
    resolved match {
      case ri: ResolvedIdentifier => (ri.catalog, ri.identifier)
      case rpv: ResolvedPersistentView => (rpv.catalog, rpv.identifier)
      case other =>
        throw SparkException.internalError(
          s"Unexpected child of view command: ${other.getClass.getName}")
    }

  private def fullIdentFor(resolved: LogicalPlan): Seq[String] = {
    val (catalog, ident) = catalogAndIdent(resolved)
    catalog.name() +: ident.asMultipartIdentifier
  }

  // Fail fast if the catalog cannot host views. Gate non-ViewCatalog plugins here so callers
  // get the VIEWS-specific error rather than a generic cast failure later.
  private def requireViewCatalog(resolved: LogicalPlan): Unit = {
    val (catalog, _) = catalogAndIdent(resolved)
    if (!catalog.isInstanceOf[ViewCatalog]) {
      throw QueryCompilationErrors.missingCatalogViewsAbilityError(catalog)
    }
  }

  override def apply(plan: LogicalPlan): Unit = plan.foreach {
    case cv: CreateView if cv.isAnalyzed =>
      requireViewCatalog(cv.child)
      val fullIdent = fullIdentFor(cv.child)
      // A persisted view may not depend on a session variable read via an IDENTIFIER clause;
      // `spark.sql.legacy.allowSessionVariableInPersistedView` relaxes this, matching the v1 path.
      verifyTemporaryObjectsNotExists(
        isTemporary = false, fullIdent, cv.query, cv.referredTempFunctions,
        if (SQLConf.get.getConf(SQLConf.VARIABLES_UNDER_IDENTIFIER_IN_VIEW)) Nil
        else cv.referredTempVariablesUnderIdentifier)
      verifyAutoGeneratedAliasesNotExists(cv.query, isTemporary = false, fullIdent)
      // Cycles can only form when REPLACE'ing an existing view; a plain CREATE against an
      // existing view fails earlier with `viewAlreadyExistsError` and against a non-existent
      // view has nothing to cycle with.
      if (cv.replace) {
        checkCyclicViewReference(cv.query, Seq(fullIdent), fullIdent)
      }

    case av: AlterViewAs if av.isAnalyzed =>
      // `RelationResolution.lookupTableOrView(identifier, viewOnly = true)` rejects catalogs
      // without view support for `UnresolvedView`, so no capability check is needed here.
      val fullIdent = fullIdentFor(av.child)
      verifyTemporaryObjectsNotExists(
        isTemporary = false, fullIdent, av.query, av.referredTempFunctions,
        if (SQLConf.get.getConf(SQLConf.VARIABLES_UNDER_IDENTIFIER_IN_VIEW)) Nil
        else av.referredTempVariablesUnderIdentifier)
      verifyAutoGeneratedAliasesNotExists(av.query, isTemporary = false, fullIdent)
      checkCyclicViewReference(av.query, Seq(fullIdent), fullIdent)

    case _ =>
  }
}
