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

package org.apache.spark.sql.catalyst.catalog

import java.lang.reflect.InvocationTargetException
import java.net.URI
import java.time.Duration
import java.util.Locale
import java.util.concurrent.{Callable, ExecutionException}
import javax.annotation.concurrent.GuardedBy

import scala.collection.mutable
import scala.util.control.NonFatal

import com.google.common.cache.{Cache, CacheBuilder}
import com.google.common.util.concurrent.UncheckedExecutionException
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path

import org.apache.spark.{SparkException, SparkThrowable}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst._
import org.apache.spark.sql.catalyst.analysis._
import org.apache.spark.sql.catalyst.analysis.FunctionRegistry.FunctionBuilder
import org.apache.spark.sql.catalyst.analysis.TableFunctionRegistry.TableFunctionBuilder
import org.apache.spark.sql.catalyst.catalog.SQLFunction.{bindValue, padArgumentsWithDefaults, parseDefault}
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeReference, Cast, Expression, ExpressionInfo, LateralSubquery, NamedArgumentExpression, NamedExpression, OuterReference, ScalarSubquery, UpCast}
import org.apache.spark.sql.catalyst.expressions.NamedLambdaVariable
import org.apache.spark.sql.catalyst.expressions.UnresolvedNamedLambdaVariable
import org.apache.spark.sql.catalyst.expressions.V2ExpressionUtils
import org.apache.spark.sql.catalyst.parser.{CatalystSqlParser, ParserInterface}
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{FunctionSignature, InputParameter, LateralJoin, LogicalPlan, NamedParametersSupport, OneRowRelation, Project, SubqueryAlias, View}
import org.apache.spark.sql.catalyst.trees.CurrentOrigin
import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, StoredSqlText, StringUtils}
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.connector.catalog.CatalogManager.SESSION_CATALOG_NAME
import org.apache.spark.sql.connector.catalog.functions.UnboundFunction
import org.apache.spark.sql.errors.{DataTypeErrors, QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.StaticSQLConf.GLOBAL_TEMP_DATABASE
import org.apache.spark.sql.internal.connector.V1Function
import org.apache.spark.sql.metricview.util.MetricViewPlanner
import org.apache.spark.sql.types.{MetadataBuilder, StructField, StructType}
import org.apache.spark.sql.util.{CaseInsensitiveStringMap, PartitioningUtils}
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.Utils

object SessionCatalog {
  val DEFAULT_DATABASE = "default"

  /**
   * Metadata key marking an Alias / Attribute as originating from a SQL UDF input parameter.
   * Consumed by name resolution: a parameterless built-in function takes precedence over a
   * tagged alias of the same name.
   */
  val SQL_FUNCTION_PARAMETER_ALIAS_METADATA_KEY: String = "__funcInputAlias"

  /**
   * Kind of session-scoped function namespace for lookup/resolve.
   * Used by the kind-based API to avoid separate methods per
   * (builtin/temp) x (lookup/resolve) x (scalar/table).
   */
  sealed trait SessionFunctionKind
  case object Builtin extends SessionFunctionKind
  case object Temp extends SessionFunctionKind
}

/**
 * An internal catalog that is used by a Spark Session. This internal catalog serves as a
 * proxy to the underlying metastore (e.g. Hive Metastore) and it also manages temporary
 * views and functions of the Spark Session that it belongs to.
 *
 * This class must be thread-safe.
 */
class SessionCatalog(
    externalCatalogBuilder: () => ExternalCatalog,
    globalTempViewManagerBuilder: () => GlobalTempViewManager,
    functionRegistry: FunctionRegistry,
    tableFunctionRegistry: TableFunctionRegistry,
    hadoopConf: Configuration,
    val parser: ParserInterface,
    functionResourceLoader: FunctionResourceLoader,
    private[sql] val functionExpressionBuilder: FunctionExpressionBuilder,
    cacheSize: Int = SQLConf.get.tableRelationCacheSize,
    cacheTTL: Long = SQLConf.get.metadataCacheTTL,
    defaultDatabase: String = SQLConf.get.defaultDatabase) extends SQLConfHelper with Logging {
  import SessionCatalog._
  import CatalogTypes.TablePartitionSpec

  /**
   * The session catalog this catalog is a per-call copy of (see parse_sql ANALYZE), or None for
   * the session's own catalog. A copy hands its persistent function loads to the session catalog,
   * after qualifying the name with its own current database. The builders are then created and
   * registered by the session, under its lock, so the copy registers nothing in the registries it
   * shares with the session.
   */
  @volatile private[sql] var sessionCatalog: Option[SessionCatalog] = None

  private val SESSION_NAMESPACE_TEMPLATE = FunctionIdentifier(
    funcName = "",
    database = Some(CatalogManager.SESSION_NAMESPACE),
    catalog = Some(CatalogManager.SYSTEM_CATALOG_NAME))

  /**
   * Creates a FunctionIdentifier for a temporary function using SESSION_NAMESPACE_TEMPLATE.
   * Temporary functions are stored with the session namespace (system.session) to coexist
   * with builtin functions of the same name.
   */
  private def tempFunctionIdentifier(name: String): FunctionIdentifier =
    SESSION_NAMESPACE_TEMPLATE.copy(funcName = name)

  /**
   * Checks if a FunctionIdentifier represents a temporary function by comparing
   * its namespace (catalog + database) against SESSION_NAMESPACE_TEMPLATE.
   */
  private def isTempFunctionIdentifier(identifier: FunctionIdentifier): Boolean =
    identifier.copy(funcName = "") == SESSION_NAMESPACE_TEMPLATE

  /**
   * When set, unqualified builtin/temp function resolution uses this fixed kind order instead of
   * [[catalogManagerForSessionFunctionKinds]] / [[SQLConf.defaultPathOrder]]. For unit tests only;
   * production relies on the catalog manager binding.
   */
  @volatile private var sessionFunctionKindsTestOverride: Option[Seq[SessionFunctionKind]] = None

  /**
   * Live PATH for session function kinds. Set from
   * [[org.apache.spark.sql.connector.catalog.DefaultCatalogManager]]'s constructor via
   * [[bindCatalogManagerForSessionFunctionKinds]] so unqualified lookups and the security check
   * that blocks temp functions from shadowing builtins read the effective SQL PATH (post-`SET
   * PATH`, with [[SQLConf.DEFAULT_PATH]] and [[SQLConf.defaultPathOrder]] fallbacks already
   * applied).
   *
   * When unset (e.g. standalone [[SessionCatalog]] in tests), kinds derive from
   * [[SQLConf.defaultPathOrder]] with no catalog entries -- equivalent to the system-namespace
   * entries of the spark-built-in default path. This includes both `system.builtin` and
   * `system.session` so unqualified temp functions are still resolvable in test setups.
   */
  @volatile private var catalogManagerForSessionFunctionKinds: Option[CatalogManager] = None

  /**
   * Wire live PATH-derived session function kinds from the session [[CatalogManager]].
   * Called once from [[org.apache.spark.sql.connector.catalog.DefaultCatalogManager]]'s
   * constructor.
   */
  private[sql] def bindCatalogManagerForSessionFunctionKinds(cm: CatalogManager): Unit = {
    catalogManagerForSessionFunctionKinds = Some(cm)
  }

  /**
   * Pin session function kinds for tests (`None` clears). Uses `private[sql]` so tests under the
   * `org.apache.spark.sql` package can control ordering without a public catalog API.
   */
  private[sql] def setSessionFunctionKindsTestOverride(
      kinds: Option[Seq[SessionFunctionKind]]): Unit = {
    sessionFunctionKindsTestOverride = kinds
  }

  /**
   * Session function kinds in resolution order for unqualified lookups: test override if set,
   * else live PATH from [[catalogManagerForSessionFunctionKinds]], else
   * [[SQLConf.defaultPathOrder]] with no catalog entries (so `system.builtin` and
   * `system.session` are both reachable in standalone test mode).
   *
   * MUST NOT be called while holding [[SessionCatalog]]'s intrinsic lock (see SPARK-56939):
   * the path-driven branch delegates to [[CatalogManager]], which has its own intrinsic lock
   * and re-enters this catalog through `USE` paths, so nesting the two locks here would
   * deadlock.
   */
  private def sessionFunctionKindsInResolutionOrder: Seq[SessionFunctionKind] =
    sessionFunctionKindsTestOverride.getOrElse {
      catalogManagerForSessionFunctionKinds match {
        case Some(cm) =>
          // Use the consolidated helper so unqualified resolution observes a consistent
          // (currentCatalog, currentNamespace, path) triple in a single critical section.
          cm.sessionFunctionKindsForUnqualifiedResolution()
        case None =>
          CatalogManager.systemFunctionKindsFromPath(conf.defaultPathOrder(Seq.empty))
      }
    }

  /**
   * True if `name` is a builtin that needs a disabled type: OBJECT (see
   * `FunctionRegistry.isObjectFunction`) or FILE (see `FunctionRegistry.isFileFunction`). Function
   * lookups and listings then treat the builtin as absent, so that it does not hide a routine of
   * that name that a user created before the builtin was added. A call that finds no such routine
   * reports the disabled type, see `FunctionResolution.checkTypeBuiltinEnabled`.
   */
  private[sql] def disabledTypeBuiltin(name: String): Boolean = {
    val disabled = (FunctionRegistry.isObjectFunction(name) && !conf.objectTypeEnabled) ||
      (FunctionRegistry.isFileFunction(name) && !conf.isFileTypeEnabled)
    disabled && isStockBuiltinFunction(name)
  }

  private[sql] def checkTypeBuiltinEnabled(name: String): Unit = {
    if (disabledTypeBuiltin(name)) {
      if (FunctionRegistry.isObjectFunction(name)) {
        throw DataTypeErrors.objectTypeNotEnabledError()
      } else {
        throw QueryCompilationErrors.unsupportedFileTypeError()
      }
    }
  }

  /** Like the overload for a name, for an identifier that may be that of another function. */
  private[sql] def disabledTypeBuiltin(ident: FunctionIdentifier): Boolean =
    disabledTypeBuiltin(ident.funcName) &&
      ident == FunctionRegistry.builtinFunctionIdentifier(ident.funcName)

  /**
   * True iff the effective SQL PATH searches `system.session` before `system.builtin`. Used
   * to gate the security check that blocks temporary functions from silently shadowing a
   * builtin of the same name.
   */
  private def sessionFirstInPath: Boolean =
    sessionFunctionKindsInResolutionOrder.headOption.contains(Temp)

  /**
   * Checks if a namespace represents temporary functions.
   */
  private def isSessionNamespace(namespace: FunctionIdentifier): Boolean = {
    namespace.database.contains(CatalogManager.SESSION_NAMESPACE)
  }

  /**
   * Lookup a function in a specific namespace.
   *
   * @param namespace Namespace identifier (catalog + database)
   * @param name Function name (unqualified)
   * @param registry The registry to search (FunctionRegistry or TableFunctionRegistry)
   * @tparam T The registry's type parameter (Expression or LogicalPlan)
   * @return ExpressionInfo if function found in this namespace
   */
  private def lookupInNamespace[T](
      namespace: FunctionIdentifier,
      name: String,
      registry: FunctionRegistryBase[T]): Option[ExpressionInfo] = {

    val identifier = namespace.copy(funcName = name)
    val result = registry.lookupFunction(identifier)

    // Apply view context filtering for temp functions
    if (isSessionNamespace(namespace)) {
      handleViewContext(name, result)
    } else {
      result
    }
  }

  /**
   * Resolve a function in a specific namespace by building it with arguments.
   *
   * @param namespace Namespace identifier (catalog + database)
   * @param name Function name (unqualified)
   * @param arguments Arguments to pass to the function builder
   * @param registry The registry to search
   * @tparam T The registry's type parameter
   * @return Built function instance if found
   */
  private def resolveInNamespace[T](
      namespace: FunctionIdentifier,
      name: String,
      arguments: Seq[Expression],
      registry: FunctionRegistryBase[T]): Option[T] = {

    val identifier = namespace.copy(funcName = name)

    if (!registry.functionExists(identifier)) {
      None
    } else if (isSessionNamespace(namespace)) {
      // For temp functions, apply view context handling
      handleViewContext(name, Option(registry.lookupFunction(identifier, arguments)))
    } else {
      Some(registry.lookupFunction(identifier, arguments))
    }
  }

  // For testing only.
  def this(
      externalCatalog: ExternalCatalog,
      functionRegistry: FunctionRegistry,
      tableFunctionRegistry: TableFunctionRegistry,
      conf: SQLConf) = {
    this(
      () => externalCatalog,
      () => new GlobalTempViewManager(conf.getConf(GLOBAL_TEMP_DATABASE)),
      functionRegistry,
      tableFunctionRegistry,
      new Configuration(),
      new CatalystSqlParser(),
      DummyFunctionResourceLoader,
      DummyFunctionExpressionBuilder,
      conf.tableRelationCacheSize,
      conf.metadataCacheTTL,
      conf.defaultDatabase)
  }

  // For testing only.
  def this(
      externalCatalog: ExternalCatalog,
      functionRegistry: FunctionRegistry,
      conf: SQLConf) = {
    this(externalCatalog, functionRegistry, new SimpleTableFunctionRegistry, conf)
  }

  // For testing only.
  def this(
      externalCatalog: ExternalCatalog,
      functionRegistry: FunctionRegistry,
      tableFunctionRegistry: TableFunctionRegistry) = {
    this(externalCatalog, functionRegistry, tableFunctionRegistry, SQLConf.get)
  }

  // For testing only.
  def this(externalCatalog: ExternalCatalog, functionRegistry: FunctionRegistry) = {
    this(externalCatalog, functionRegistry, SQLConf.get)
  }

  // For testing only.
  def this(externalCatalog: ExternalCatalog) = {
    this(externalCatalog, new SimpleFunctionRegistry)
  }

  lazy val externalCatalog = externalCatalogBuilder()
  lazy val globalTempViewManager = globalTempViewManagerBuilder()
  val globalTempDatabase: String = SQLConf.get.globalTempDatabase

  /** List of temporary views, mapping from table name to their logical plan. */
  @GuardedBy("this")
  protected val tempViews = new mutable.HashMap[String, TemporaryViewRelation]

  // Note: we track current database here because certain operations do not explicitly
  // specify the database (e.g. DROP TABLE my_table). In these cases we must first
  // check whether the temporary view or function exists, then, if not, operate on
  // the corresponding item in the current database.
  @GuardedBy("this")
  protected var currentDb: String = format(defaultDatabase)

  private val validNameFormat = "([\\w_]+)".r

  /**
   * Checks if the given name conforms the Hive standard ("[a-zA-Z_0-9]+"),
   * i.e. if this name only contains characters, numbers, and _.
   *
   * This method is intended to have the same behavior of
   * org.apache.hadoop.hive.metastore.MetaStoreUtils.validateName.
   */
  private def validateName(name: String): Unit = {
    if (!validNameFormat.pattern.matcher(name).matches()) {
      throw QueryCompilationErrors.invalidNameForTableOrDatabaseError(name)
    }
  }

  /**
   * Formats object names, taking into account case sensitivity.
   */
  protected def format(name: String): String = {
    if (conf.caseSensitiveAnalysis) name else name.toLowerCase(Locale.ROOT)
  }

  /**
   * Qualifies the table identifier with the current database if not specified, and normalize all
   * the names.
   */
  def qualifyIdentifier(ident: TableIdentifier): TableIdentifier = {
    TableIdentifier(
      table = format(ident.table),
      database = getDatabase(ident),
      catalog = getCatalog(ident))
  }

  /**
   * Qualifies the function identifier with the current database if not specified, and normalize all
   * the names.
   */
  def qualifyIdentifier(ident: FunctionIdentifier): FunctionIdentifier = {
    FunctionIdentifier(
      funcName = format(ident.funcName),
      database = getDatabase(ident),
      catalog = getCatalog(ident))
  }

  private def attachCatalogName(table: CatalogTable): CatalogTable = {
    table.copy(identifier = table.identifier.copy(catalog = getCatalog(table.identifier)))
  }

  private def getDatabase(ident: CatalystIdentifier): Option[String] = {
    Some(format(ident.database.getOrElse(getCurrentDatabase)))
  }

  private def getCatalog(ident: CatalystIdentifier): Option[String] = {
    if (conf.getConf(SQLConf.LEGACY_NON_IDENTIFIER_OUTPUT_CATALOG_NAME)) {
      ident.catalog
    } else {
      Some(format(ident.catalog.getOrElse(CatalogManager.SESSION_CATALOG_NAME)))
    }
  }

  private val tableRelationCache: Cache[QualifiedTableName, LogicalPlan] = {
    var builder = CacheBuilder.newBuilder()
      .maximumSize(cacheSize)

    if (cacheTTL > 0) {
      builder = builder.expireAfterWrite(Duration.ofSeconds(cacheTTL))
    }

    builder.build[QualifiedTableName, LogicalPlan]()
  }

  /** This method provides a way to get a cached plan. */
  def getCachedPlan(t: QualifiedTableName, c: Callable[LogicalPlan]): LogicalPlan = {
    try {
      tableRelationCache.get(t, c)
    } catch {
      case e @ (_: ExecutionException | _: UncheckedExecutionException)
          if e.getCause != null && e.getCause.isInstanceOf[SparkThrowable] =>
        throw e.getCause
    }
  }

  /** This method provides a way to get a cached plan if the key exists. */
  def getCachedTable(key: QualifiedTableName): LogicalPlan = {
    tableRelationCache.getIfPresent(key)
  }

  /** This method provides a way to cache a plan. */
  def cacheTable(t: QualifiedTableName, l: LogicalPlan): Unit = {
    tableRelationCache.put(t, l)
  }

  /**
   * Replaces the cached plan of `t` by `replacement`, a plan derived from `expected`, if the entry
   * is still `expected`, compared by reference, and the cache has no time-to-live
   * (`spark.sql.metadataCacheTTLSeconds`): a write restarts the expiry of the entry, which bounds
   * how long its plan, such as a file listing, is reused.
   */
  def replaceCachedTable(
      t: QualifiedTableName,
      expected: LogicalPlan,
      replacement: LogicalPlan): Unit = {
    if (cacheTTL <= 0) {
      tableRelationCache.asMap().computeIfPresent(t,
        (_: QualifiedTableName, cached: LogicalPlan) =>
          if (cached eq expected) replacement else cached)
    }
  }

  /** This method provides a way to invalidate a cached plan. */
  def invalidateCachedTable(key: QualifiedTableName): Unit = {
    tableRelationCache.invalidate(key)
  }

  /** This method discards any cached table relation plans for the given table identifier. */
  def invalidateCachedTable(name: TableIdentifier): Unit = {
    val qualified = qualifyIdentifier(name)
    invalidateCachedTable(QualifiedTableName(
      qualified.catalog.get, qualified.database.get, qualified.table))
  }

  /** This method provides a way to invalidate all the cached plans. */
  def invalidateAllCachedTables(): Unit = {
    tableRelationCache.invalidateAll()
  }

  /**
   * This method is used to make the given path qualified before we
   * store this path in the underlying external catalog. So, when a path
   * does not contain a scheme, this path will not be changed after the default
   * FileSystem is changed.
   */
  private def makeQualifiedPath(path: URI): URI = {
    CatalogUtils.makeQualifiedPath(path, hadoopConf)
  }

  private def requireDbExists(db: String): Unit = {
    if (!databaseExists(db)) {
      throw new NoSuchNamespaceException(Seq(CatalogManager.SESSION_CATALOG_NAME, db))
    }
  }

  private def requireTableExists(name: TableIdentifier): Unit = {
    if (!tableExists(name)) {
      throw new NoSuchTableException(
        Seq(name.catalog.get, name.database.get, name.table))
    }
  }

  private def requireTableNotExists(name: TableIdentifier): Unit = {
    if (tableExists(name)) {
      throw new TableAlreadyExistsException(db = name.database.get, table = name.table)
    }
  }

  // ----------------------------------------------------------------------------
  // Databases
  // ----------------------------------------------------------------------------
  // All methods in this category interact directly with the underlying catalog.
  // ----------------------------------------------------------------------------

  def createDatabase(dbDefinition: CatalogDatabase, ignoreIfExists: Boolean): Unit = {
    val dbName = format(dbDefinition.name)
    if (dbName == globalTempDatabase) {
      throw QueryCompilationErrors.cannotCreateDatabaseWithSameNameAsPreservedDatabaseError(
        globalTempDatabase)
    }
    validateName(dbName)
    externalCatalog.createDatabase(
      dbDefinition.copy(name = dbName, locationUri = makeQualifiedDBPath(dbDefinition.locationUri)),
      ignoreIfExists)
  }

  private def makeQualifiedDBPath(locationUri: URI): URI = {
    CatalogUtils.makeQualifiedDBObjectPath(locationUri, conf.warehousePath, hadoopConf)
  }

  def dropDatabase(db: String, ignoreIfNotExists: Boolean, cascade: Boolean): Unit = {
    val dbName = format(db)
    if (dbName == DEFAULT_DATABASE) {
      throw QueryCompilationErrors.cannotDropDefaultDatabaseError(
        Seq(CatalogManager.SESSION_CATALOG_NAME, dbName))
    }
    if (!ignoreIfNotExists) {
      requireDbExists(dbName)
    }
    if (cascade && databaseExists(dbName)) {
      listTables(dbName).foreach { t =>
        invalidateCachedTable(QualifiedTableName(SESSION_CATALOG_NAME, dbName, t.table))
      }
      // Clear cached functions in this database so the cache stays coherent on drop.
      // Registry stores 3-part identifiers (catalog.database.func), so namespace must include
      // the session catalog name to match entries for this database.
      val namespace = FunctionIdentifier(
        "", Some(dbName), Some(CatalogManager.SESSION_CATALOG_NAME))
      functionRegistry.dropFunctionsInDatabase(namespace)
      tableFunctionRegistry.dropFunctionsInDatabase(namespace)
    }
    externalCatalog.dropDatabase(dbName, ignoreIfNotExists, cascade)
  }

  def alterDatabase(dbDefinition: CatalogDatabase): Unit = {
    val dbName = format(dbDefinition.name)
    requireDbExists(dbName)
    externalCatalog.alterDatabase(dbDefinition.copy(
      name = dbName, locationUri = makeQualifiedDBPath(dbDefinition.locationUri)))
  }

  def getDatabaseMetadata(db: String): CatalogDatabase = {
    val dbName = format(db)
    requireDbExists(dbName)
    externalCatalog.getDatabase(dbName)
  }

  def databaseExists(db: String): Boolean = {
    val dbName = format(db)
    externalCatalog.databaseExists(dbName)
  }

  def listDatabases(): Seq[String] = {
    externalCatalog.listDatabases()
  }

  def listDatabases(pattern: String): Seq[String] = {
    externalCatalog.listDatabases(pattern)
  }

  def getCurrentDatabase: String = synchronized { currentDb }

  def setCurrentDatabase(db: String): Unit = {
    setCurrentDatabaseWithNameCheck(db, requireDbExists)
  }

  def setCurrentDatabaseWithNameCheck(db: String, nameCheck: String => Unit): Unit = {
    val dbName = format(db)
    if (dbName == globalTempDatabase) {
      throw QueryCompilationErrors.cannotUsePreservedDatabaseAsCurrentDatabaseError(
        globalTempDatabase)
    }
    nameCheck(dbName)
    synchronized { currentDb = dbName }
  }

  /**
   * Get the path for creating a non-default database when database location is not provided
   * by users.
   */
  def getDefaultDBPath(db: String): URI = {
    CatalogUtils.stringToURI(format(db) + ".db")
  }

  // ----------------------------------------------------------------------------
  // Tables
  // ----------------------------------------------------------------------------
  // There are two kinds of tables, temporary views and metastore tables.
  // Temporary views are isolated across sessions and do not belong to any
  // particular database. Metastore tables can be used across multiple
  // sessions as their metadata is persisted in the underlying catalog.
  // ----------------------------------------------------------------------------

  // ----------------------------------------------------
  // | Methods that interact with metastore tables only |
  // ----------------------------------------------------

  /**
   * Create a metastore table in the database specified in `tableDefinition`.
   * If no such database is specified, create it in the current database.
   */
  def createTable(
      tableDefinition: CatalogTable,
      ignoreIfExists: Boolean,
      validateLocation: Boolean = true): Unit = {
    val isExternal = tableDefinition.tableType == CatalogTableType.EXTERNAL
    if (isExternal && tableDefinition.storage.locationUri.isEmpty) {
      throw QueryCompilationErrors.createExternalTableWithoutLocationError()
    }

    val qualifiedIdent = qualifyIdentifier(tableDefinition.identifier)
    val db = qualifiedIdent.database.get
    val table = qualifiedIdent.table
    validateName(table)

    val newTableDefinition = if (tableDefinition.storage.locationUri.isDefined
      && !tableDefinition.storage.locationUri.get.isAbsolute) {
      // make the location of the table qualified.
      val qualifiedTableLocation =
        makeQualifiedTablePath(tableDefinition.storage.locationUri.get, db)
      tableDefinition.copy(
        storage = tableDefinition.storage.copy(locationUri = Some(qualifiedTableLocation)),
        identifier = qualifiedIdent)
    } else {
      tableDefinition.copy(identifier = qualifiedIdent)
    }

    requireDbExists(db)
    if (tableExists(newTableDefinition.identifier)) {
      if (!ignoreIfExists) {
        throw new TableAlreadyExistsException(db = db, table = table)
      }
    } else {
      if (validateLocation) {
        validateTableLocation(newTableDefinition)
      }
      externalCatalog.createTable(newTableDefinition, ignoreIfExists)
    }
  }

  def validateTableLocation(table: CatalogTable): Unit = {
    // SPARK-19724: the default location of a managed table should be non-existent or empty.
    if (table.tableType == CatalogTableType.MANAGED) {
      val tableLocation =
        new Path(table.storage.locationUri.getOrElse(defaultTablePath(table.identifier)))
      val fs = tableLocation.getFileSystem(hadoopConf)

      if (fs.exists(tableLocation) && fs.listStatus(tableLocation).nonEmpty) {
        throw QueryExecutionErrors.locationAlreadyExists(table.identifier, tableLocation)
      }
    }
  }

  def makeQualifiedTablePath(locationUri: URI, database: String): URI = {
    if (locationUri.isAbsolute) {
      locationUri
    } else if (new Path(locationUri).isAbsolute) {
      makeQualifiedPath(locationUri)
    } else {
      val dbName = format(database)
      val dbLocation = makeQualifiedDBPath(getDatabaseMetadata(dbName).locationUri)
      new Path(new Path(dbLocation), CatalogUtils.URIToString(locationUri)).toUri
    }
  }

  /**
   * Alter the metadata of an existing metastore table identified by `tableDefinition`.
   *
   * If no database is specified in `tableDefinition`, assume the table is in the
   * current database.
   *
   * Note: If the underlying implementation does not support altering a certain field,
   * this becomes a no-op.
   */
  def alterTable(tableDefinition: CatalogTable): Unit = {
    val qualifiedIdent = qualifyIdentifier(tableDefinition.identifier)
    val db = qualifiedIdent.database.get
    requireDbExists(db)
    requireTableExists(qualifiedIdent)
    val newTableDefinition = if (tableDefinition.storage.locationUri.isDefined
      && !tableDefinition.storage.locationUri.get.isAbsolute) {
      // make the location of the table qualified.
      val qualifiedTableLocation =
        makeQualifiedTablePath(tableDefinition.storage.locationUri.get, db)
      tableDefinition.copy(
        storage = tableDefinition.storage.copy(locationUri = Some(qualifiedTableLocation)),
        identifier = qualifiedIdent)
    } else {
      tableDefinition.copy(identifier = qualifiedIdent)
    }

    externalCatalog.alterTable(newTableDefinition)
  }

  /**
   * Alter the data schema of a table identified by the provided table identifier. The new data
   * schema should not have conflict column names with the existing partition columns, and should
   * still contain all the existing data columns.
   *
   * @param identifier TableIdentifier
   * @param newDataSchema Updated data schema to be used for the table
   * @deprecated since 4.1.0 use `alterTableSchema` instead.
   */
  def alterTableDataSchema(
      identifier: TableIdentifier,
      newDataSchema: StructType): Unit = {
    val qualifiedIdent = qualifyIdentifier(identifier)
    val db = qualifiedIdent.database.get
    val table = qualifiedIdent.table
    requireDbExists(db)
    requireTableExists(qualifiedIdent)

    val catalogTable = externalCatalog.getTable(db, table)
    val oldDataSchema = catalogTable.dataSchema
    // not supporting dropping columns yet
    val resolver = conf.resolver
    val nonExistentColumnNames =
      oldDataSchema.map(_.name).filterNot(columnNameResolved(resolver, newDataSchema, _))
    if (nonExistentColumnNames.nonEmpty) {
      throw QueryCompilationErrors.dropNonExistentColumnsNotSupportedError(
        qualifiedIdent, nonExistentColumnNames)
    }

    externalCatalog.alterTableDataSchema(db, table, newDataSchema)
  }

  /**
   * Alter the schema of a table identified by the provided table identifier. All partition columns
   * must be preserved.
   *
   * @param identifier TableIdentifier
   * @param newSchema Updated schema to be used for the table
   */
  def alterTableSchema(
      identifier: TableIdentifier,
      newSchema: StructType): Unit = {
    val qualifiedIdent = qualifyIdentifier(identifier)
    val db = qualifiedIdent.database.get
    val table = qualifiedIdent.table
    requireDbExists(db)
    requireTableExists(qualifiedIdent)

    externalCatalog.alterTableSchema(db, table, newSchema)
  }

  private def columnNameResolved(
      resolver: Resolver,
      schema: StructType,
      colName: String): Boolean = {
    schema.fields.exists(f => resolver(f.name, colName))
  }

  /**
   * Alter Spark's statistics of an existing metastore table identified by the provided table
   * identifier.
   */
  def alterTableStats(identifier: TableIdentifier, newStats: Option[CatalogStatistics]): Unit = {
    val qualifiedIdent = qualifyIdentifier(identifier)
    val db = qualifiedIdent.database.get
    val table = qualifiedIdent.table
    requireDbExists(db)
    requireTableExists(qualifiedIdent)
    externalCatalog.alterTableStats(db, table, newStats)
    // Invalidate the table relation cache
    refreshTable(qualifiedIdent)
  }

  /**
   * Return whether a table/view with the specified name exists. If no database is specified, check
   * with current database.
   */
  def tableExists(name: TableIdentifier): Boolean = {
    val qualifiedIdent = qualifyIdentifier(name)
    externalCatalog.tableExists(qualifiedIdent.database.get, qualifiedIdent.table)
  }

  /**
   * Retrieve the metadata of an existing permanent table/view. If no database is specified,
   * assume the table/view is in the current database.
   * We replace char/varchar with "annotated" string type in the table schema, as the query
   * engine doesn't support char/varchar yet.
   */
  @throws[NoSuchNamespaceException]
  @throws[NoSuchTableException]
  def getTableMetadata(name: TableIdentifier): CatalogTable = {
    val t = getTableRawMetadata(name)
    t.copy(schema = CharVarcharUtils.replaceCharVarcharWithStringInSchema(t.schema))
  }

  /**
   * Retrieve the metadata of an existing permanent table/view. If no database is specified,
   * assume the table/view is in the current database.
   */
  @throws[NoSuchNamespaceException]
  @throws[NoSuchTableException]
  def getTableRawMetadata(name: TableIdentifier): CatalogTable = {
    val qualifiedIdent = qualifyIdentifier(name)
    val db = qualifiedIdent.database.get
    val table = qualifiedIdent.table
    // Let the external catalog handle all error cases (db not exists, table not exists)
    attachCatalogName(externalCatalog.getTable(db, table))
  }

  /**
   * Retrieve all metadata of existing permanent tables/views. If no database is specified,
   * assume the table/view is in the current database.
   * Only the tables/views belong to the same database that can be retrieved are returned.
   * For example, if none of the requested tables could be retrieved, an empty list is returned.
   * There is no guarantee of ordering of the returned tables.
   */
  @throws[NoSuchNamespaceException]
  def getTablesByName(names: Seq[TableIdentifier]): Seq[CatalogTable] = {
    if (names.nonEmpty) {
      val qualifiedIdents = names.map(qualifyIdentifier)
      val dbs = qualifiedIdents.map(_.database.get)
      val tables = qualifiedIdents.map(_.table)
      if (dbs.distinct.size != 1) {
        val qualifiedTableNames = dbs.zip(tables).map { case (d, t) => QualifiedTableName(d, t)}
        throw QueryCompilationErrors.cannotRetrieveTableOrViewNotInSameDatabaseError(
          qualifiedTableNames)
      }
      val db = dbs.head
      requireDbExists(db)
      externalCatalog.getTablesByName(db, tables).map(attachCatalogName)
    } else {
      Seq.empty
    }
  }

  /**
   * Load files stored in given path into an existing metastore table.
   * If no database is specified, assume the table is in the current database.
   * If the specified table is not found in the database then a [[NoSuchTableException]] is thrown.
   */
  def loadTable(
      name: TableIdentifier,
      loadPath: String,
      isOverwrite: Boolean,
      isSrcLocal: Boolean): Unit = {
    val qualifiedIdent = qualifyIdentifier(name)
    val db = qualifiedIdent.database.get
    val table = qualifiedIdent.table
    requireDbExists(db)
    requireTableExists(qualifiedIdent)
    externalCatalog.loadTable(db, table, loadPath, isOverwrite, isSrcLocal)
  }

  /**
   * Load files stored in given path into the partition of an existing metastore table.
   * If no database is specified, assume the table is in the current database.
   * If the specified table is not found in the database then a [[NoSuchTableException]] is thrown.
   */
  def loadPartition(
      name: TableIdentifier,
      loadPath: String,
      spec: TablePartitionSpec,
      isOverwrite: Boolean,
      inheritTableSpecs: Boolean,
      isSrcLocal: Boolean): Unit = {
    val qualifiedIdent = qualifyIdentifier(name)
    val db = qualifiedIdent.database.get
    val table = qualifiedIdent.table
    requireDbExists(db)
    requireTableExists(qualifiedIdent)
    requireNonEmptyValueInPartitionSpec(Seq(spec))
    externalCatalog.loadPartition(
      db, table, loadPath, spec, isOverwrite, inheritTableSpecs, isSrcLocal)
  }

  def defaultTablePath(tableIdent: TableIdentifier): URI = {
    val qualifiedIdent = qualifyIdentifier(tableIdent)
    val dbLocation = getDatabaseMetadata(qualifiedIdent.database.get).locationUri
    new Path(new Path(dbLocation), qualifiedIdent.table).toUri
  }

  // ----------------------------------------------
  // | Methods that interact with temp views only |
  // ----------------------------------------------

  /**
   * Create a local temporary view.
   */
  def createTempView(
      name: String,
      viewDefinition: TemporaryViewRelation,
      overrideIfExists: Boolean): Unit = synchronized {
    val normalized = format(name)
    if (tempViews.contains(normalized) && !overrideIfExists) {
      throw new TempTableAlreadyExistsException(name)
    }
    tempViews.put(normalized, viewDefinition)
  }

  /**
   * Create a global temporary view.
   */
  def createGlobalTempView(
      name: String,
      viewDefinition: TemporaryViewRelation,
      overrideIfExists: Boolean): Unit = {
    globalTempViewManager.create(format(name), viewDefinition, overrideIfExists)
  }

  /**
   * Alter the definition of a local/global temp view matching the given name, returns true if a
   * temp view is matched and altered, false otherwise.
   */
  def alterTempViewDefinition(
      name: TableIdentifier,
      viewDefinition: TemporaryViewRelation): Boolean = synchronized {
    val viewName = format(name.table)
    if (name.database.isEmpty) {
      if (tempViews.contains(viewName)) {
        createTempView(viewName, viewDefinition, overrideIfExists = true)
        true
      } else {
        false
      }
    } else if (format(name.database.get) == globalTempDatabase) {
      globalTempViewManager.update(viewName, viewDefinition)
    } else {
      false
    }
  }

  /**
   * Return a local temporary view exactly as it was stored.
   */
  def getRawTempView(name: String): Option[TemporaryViewRelation] = synchronized {
    tempViews.get(format(name))
  }

  /**
   * Generate a [[View]] operator from the temporary view stored.
   */
  def getTempView(name: String): Option[View] = synchronized {
    getRawTempView(name).map(getTempViewPlan)
  }

  def getTempViewNames(): Seq[String] = synchronized {
    tempViews.keySet.toSeq
  }

  /**
   * Return a global temporary view exactly as it was stored.
   */
  def getRawGlobalTempView(name: String): Option[TemporaryViewRelation] = {
    globalTempViewManager.get(format(name))
  }

  /**
   * Generate a [[View]] operator from the global temporary view stored.
   */
  def getGlobalTempView(name: String): Option[View] = {
    getRawGlobalTempView(name).map(getTempViewPlan)
  }

  /**
   * Generate a [[View]] operator from the local or global temporary view stored.
   */
  def getLocalOrGlobalTempView(name: TableIdentifier): Option[View] = {
    getRawLocalOrGlobalTempView(toNameParts(name)).map(getTempViewPlan)
  }

  /**
   * Generate a [[View]] operator from the local or global temporary view stored.
   */
  def getLocalOrGlobalTempView(name: Seq[String]): Option[View] = {
    getRawLocalOrGlobalTempView(name).map(getTempViewPlan)
  }

  /**
   * Return the raw logical plan of a temporary local or global view for the given name.
   * Accepts: 1-part (local temp), 2-part session.v or global_temp.v, 3-part system.session.v.
   */
  def getRawLocalOrGlobalTempView(name: Seq[String]): Option[TemporaryViewRelation] = {
    name match {
      case Seq(v) => getRawTempView(v)
      case Seq(db, v) if db.equalsIgnoreCase(CatalogManager.SESSION_NAMESPACE) =>
        getRawTempView(v)
      case Seq(cat, ns, v)
          if cat.equalsIgnoreCase(CatalogManager.SYSTEM_CATALOG_NAME) &&
            ns.equalsIgnoreCase(CatalogManager.SESSION_NAMESPACE) =>
        getRawTempView(v)
      case Seq(db, v) if isGlobalTempViewDB(db) => getRawGlobalTempView(v)
      case _ => None
    }
  }

  /**
   * Drop a local temporary view.
   *
   * Returns true if this view is dropped successfully, false otherwise.
   */
  def dropTempView(name: String): Boolean = synchronized {
    tempViews.remove(format(name)).isDefined
  }

  /**
   * Drop a global temporary view.
   *
   * Returns true if this view is dropped successfully, false otherwise.
   */
  def dropGlobalTempView(name: String): Boolean = {
    globalTempViewManager.remove(format(name))
  }

  private def toNameParts(ident: TableIdentifier): Seq[String] = {
    ident.database.toSeq :+ ident.table
  }

  private def getTempViewPlan(viewInfo: TemporaryViewRelation): View = viewInfo.plan match {
    case Some(p) => View(desc = viewInfo.tableMeta, isTempView = true, child = p)
    case None => fromCatalogTable(viewInfo.tableMeta, isTempView = true)
  }

  /**
   * Generates a [[SubqueryAlias]] operator from the stored temporary view.
   */
  def getTempViewRelation(viewInfo: TemporaryViewRelation): SubqueryAlias = {
    SubqueryAlias(toNameParts(viewInfo.tableMeta.identifier).map(format), getTempViewPlan(viewInfo))
  }

  // -------------------------------------------------------------
  // | Methods that interact with temporary and metastore tables |
  // -------------------------------------------------------------

  /**
   * Retrieve the metadata of an existing temporary view or permanent table/view.
   *
   * If a database is specified in `name`, this will return the metadata of table/view in that
   * database.
   * If no database is specified, this will first attempt to get the metadata of a temporary view
   * with the same name, then, if that does not exist, return the metadata of table/view in the
   * current database.
   */
  def getTempViewOrPermanentTableMetadata(name: TableIdentifier): CatalogTable = synchronized {
    val table = format(name.table)
    if (name.database.isEmpty) {
      tempViews.get(table).map(_.tableMeta).getOrElse(getTableMetadata(name))
    } else if (format(name.database.get) == globalTempDatabase) {
      globalTempViewManager.get(table).map(_.tableMeta)
        .getOrElse(throw new NoSuchTableException(globalTempDatabase, table))
    } else if (format(name.database.get) == CatalogManager.SESSION_NAMESPACE) {
      // session.viewName or system.session.viewName: resolve as local temp view by table name
      tempViews.get(table).map(_.tableMeta)
        .getOrElse(throw new NoSuchTableException(CatalogManager.SESSION_NAMESPACE, table))
    } else {
      getTableMetadata(name)
    }
  }

  /**
   * Rename a table.
   *
   * If a database is specified in `oldName`, this will rename the table in that database.
   * If no database is specified, this will first attempt to rename a temporary view with
   * the same name, then, if that does not exist, rename the table in the current database.
   *
   * This assumes the database specified in `newName` matches the one in `oldName`.
   */
  def renameTable(oldName: TableIdentifier, newName: TableIdentifier): Unit = synchronized {
    val qualifiedIdent = qualifyIdentifier(oldName)
    val db = qualifiedIdent.database.get
    newName.database.map(format).foreach { newDb =>
      if (db != newDb) {
        throw QueryCompilationErrors.renameTableSourceAndDestinationMismatchError(db, newDb)
      }
    }

    val oldTableName = qualifiedIdent.table
    val newTableName = format(newName.table)
    if (db == globalTempDatabase) {
      globalTempViewManager.rename(oldTableName, newTableName)
    } else {
      requireDbExists(db)
      if (oldName.database.isDefined || !tempViews.contains(oldTableName)) {
        validateName(newTableName)
        validateNewLocationOfRename(qualifiedIdent, qualifyIdentifier(newName))
        externalCatalog.renameTable(db, oldTableName, newTableName)
      } else {
        if (newName.database.isDefined) {
          throw QueryCompilationErrors.cannotRenameTempViewWithDatabaseSpecifiedError(
            oldName, newName)
        }
        if (tempViews.contains(newTableName)) {
          throw QueryCompilationErrors.cannotRenameTempViewToExistingTableError(newName)
        }
        val table = tempViews(oldTableName)
        tempViews.remove(oldTableName)
        tempViews.put(newTableName, table)
      }
    }
  }

  /**
   * Drop a table.
   *
   * If a database is specified in `name`, this will drop the table from that database.
   * If no database is specified, this will first attempt to drop a temporary view with
   * the same name, then, if that does not exist, drop the table from the current database.
   */
  def dropTable(
      name: TableIdentifier,
      ignoreIfNotExists: Boolean,
      purge: Boolean): Unit = synchronized {
    val qualifiedIdent = qualifyIdentifier(name)
    val db = qualifiedIdent.database.get
    val table = qualifiedIdent.table
    if (db == globalTempDatabase) {
      val viewExists = globalTempViewManager.remove(table)
      if (!viewExists && !ignoreIfNotExists) {
        throw new NoSuchTableException(globalTempDatabase, table)
      }
    } else {
      if (name.database.isDefined || !tempViews.contains(table)) {
        // Let the external catalog handle all error cases (db not exists, table not exists)
        externalCatalog.dropTable(db, table, ignoreIfNotExists, purge)
      } else {
        tempViews.remove(table)
      }
    }
  }

  /**
   * Return a [[LogicalPlan]] that represents the given table or view.
   *
   * If a database is specified in `name`, this will return the table/view from that database.
   * If no database is specified, this will first attempt to return a temporary view with
   * the same name, then, if that does not exist, return the table/view from the current database.
   *
   * Note that, the global temp view database is also valid here, this will return the global temp
   * view matching the given name.
   *
   * If the relation is a view, we generate a [[View]] operator from the view description, and
   * wrap the logical plan in a [[SubqueryAlias]] which will track the name of the view.
   * [[SubqueryAlias]] will also keep track of the name and database(optional) of the table/view
   *
   * @param name The name of the table/view that we look up.
   */
  def lookupRelation(name: TableIdentifier): LogicalPlan = synchronized {
    val qualifiedIdent = qualifyIdentifier(name)
    val db = qualifiedIdent.database.get
    val table = qualifiedIdent.table
    if (db == globalTempDatabase) {
      globalTempViewManager.get(table).map { viewDef =>
        SubqueryAlias(table, db, getTempViewPlan(viewDef))
      }.getOrElse(throw new NoSuchTableException(db, table))
    } else if (name.database.isDefined || !tempViews.contains(table)) {
      val metadata = externalCatalog.getTable(db, table)
      getRelation(metadata)
    } else {
      SubqueryAlias(table, getTempViewPlan(tempViews(table)))
    }
  }

  def getRelation(
      metadata: CatalogTable,
      options: CaseInsensitiveStringMap = CaseInsensitiveStringMap.empty()): LogicalPlan = {
    // Prefer `multipartIdentifier` (set by non-session v2 catalogs via `V1Table.toCatalogTable`)
    // so the SubqueryAlias qualifier reflects the real catalog + multi-part namespace.
    // Fall back to the historical 3-part form for v1 session-catalog tables -- we intentionally
    // always include `SESSION_CATALOG_NAME` here and ignore
    // `LEGACY_NON_IDENTIFIER_OUTPUT_CATALOG_NAME` to preserve pre-v2-DelegatingTable behavior.
    val multiParts = metadata.multipartIdentifier.getOrElse {
      val qualifiedIdent = qualifyIdentifier(metadata.identifier)
      Seq(CatalogManager.SESSION_CATALOG_NAME, qualifiedIdent.database.get, qualifiedIdent.table)
    }

    if (CatalogTable.isMetricView(metadata)) {
      parseMetricViewDefinition(metadata)
    } else if (metadata.tableType == CatalogTableType.VIEW) {
      // The relation is a view, so we wrap the relation by:
      // 1. Add a [[View]] operator over the relation to keep track of the view desc;
      // 2. Wrap the logical plan in a [[SubqueryAlias]] which tracks the name of the view.
      SubqueryAlias(multiParts, fromCatalogTable(metadata, isTempView = false))
    } else {
      SubqueryAlias(multiParts, UnresolvedCatalogRelation(metadata, options))
    }
  }

  private def parseMetricViewDefinition(metadata: CatalogTable): LogicalPlan = {
    val viewDefinition = metadata.viewText.getOrElse {
      throw SparkException.internalError("Invalid view without text.")
    }
    val viewConfigs = metadata.viewSQLConfigs
    val origin = CurrentOrigin.get.copy(
      objectType = Some("METRIC VIEW"),
      objectName = Some(metadata.qualifiedName)
    )
    SQLConf.withExistingConf(
      View.effectiveSQLConf(
        configs = viewConfigs,
        isTempView = false,
        createSparkVersion = metadata.createVersion
      )
    ) {
      CurrentOrigin.withOrigin(origin) {
        val placeholder = StoredSqlText.withStoredText {
          MetricViewPlanner.planRead(metadata, viewDefinition, parser, metadata.schema)
        }
        SuppliedRelationRegistry.markCatalogOnly(placeholder)
        placeholder
      }
    }
  }

  private def buildViewDDL(metadata: CatalogTable, isTempView: Boolean): Option[String] = {
    if (isTempView) {
      None
    } else {
      val viewName = metadata.identifier.unquotedString
      val viewText = metadata.viewText.get
      val userSpecifiedColumns =
        if (metadata.schema.fieldNames.toImmutableArraySeq == metadata.viewQueryColumnNames) {
          " "
        } else {
          s" (${metadata.schema.fieldNames.mkString(", ")}) "
        }
      Some(s"CREATE OR REPLACE VIEW $viewName${userSpecifiedColumns}AS $viewText")
    }
  }

  private def isHiveCreatedView(metadata: CatalogTable): Boolean = {
    // For views created by hive without explicit column names, there will be auto-generated
    // column names like "_c0", "_c1", "_c2"...
    metadata.viewQueryColumnNames.isEmpty &&
      metadata.schema.fieldNames.exists(_.matches("_c[0-9]+"))
  }


  private def castColToType(
    col: Expression,
    toField: StructField,
    schemaMode: ViewSchemaMode): NamedExpression = {
    val cast = schemaMode match {
      /*
      ** For schema binding, we cast the column to the expected type using safe cast only.
      ** For legacy behavior, we cast the column to the expected type using safe cast only.
      ** For schema compensation, we cast the column to the expected type using any cast
      *  in ansi mode.
      ** For schema (type) evolution, we take the column as is. Its CHAR/VARCHAR type replaces
      *  the stored one once it is resolved, see `ViewResolution.withQueryCharVarcharTypes`.
      */
      case SchemaBinding => UpCast(col, toField.dataType)
      case SchemaUnsupported => if (conf.viewSchemaCompensation) {
        Cast(col, toField.dataType, ansiEnabled = true)
      } else {
        UpCast(col, toField.dataType)
      }
      case SchemaCompensation => Cast(col, toField.dataType, ansiEnabled = true)
      case SchemaTypeEvolution => col
      case other => throw SparkException.internalError("Unexpected ViewSchemaMode")
    }
    if (schemaMode != SchemaTypeEvolution) {
      cast.setTagValue(Cast.BY_VIEW_SCHEMA, ())
    }
    // TODO: views stored before SPARK-60876 can lack the CHAR/VARCHAR type of an outer column
    // returned by a subquery, and views stored before SPARK-62512 can lack the CHAR/VARCHAR type
    // of a column that has a comment in the CREATE VIEW column list. The stored metadata wins here
    // until their schemas are migrated, except in TYPE EVOLUTION:
    // `ViewResolution.withQueryCharVarcharTypes` takes the CHAR/VARCHAR type from the resolved
    // query column and keeps the rest of the stored metadata.
    Alias(cast, toField.name)(explicitMetadata = Some(toField.metadata))
  }
  private def fromCatalogTable(metadata: CatalogTable, isTempView: Boolean): View = {
    val viewText = metadata.viewText.getOrElse {
      throw SparkException.internalError("Invalid view without text.")
    }
    val viewConfigs = metadata.viewSQLConfigs
    val origin = CurrentOrigin.get.copy(
      objectType = Some("VIEW"),
      objectName = Some(metadata.qualifiedName)
    )
    val parsedPlan = SQLConf.withExistingConf(
      View.effectiveSQLConf(
        configs = viewConfigs,
        isTempView = isTempView,
        createSparkVersion = metadata.createVersion
      )
    ) {
        CurrentOrigin.withOrigin(origin) {
          StoredSqlText.withStoredText(parser.parseQuery(viewText))
        }
    }
    val schemaMode = metadata.viewSchemaMode
    if (schemaMode == SchemaEvolution) {
      View(desc = metadata, isTempView = isTempView, child = parsedPlan)
    } else {
      val projectList = if (!isHiveCreatedView(metadata)) {
        val viewColumnNames = if (metadata.viewQueryColumnNames.isEmpty) {
          // For view created before Spark 2.2.0, the view text is already fully qualified, the plan
          // output is the same with the view output.
          metadata.schema.fieldNames.toImmutableArraySeq
        } else {
          assert(metadata.viewQueryColumnNames.length == metadata.schema.length,
            "Corrupted view metadata detected for view " +
            metadata.identifier.quotedString + ". " +
            "The number of view query column names " +
            metadata.viewQueryColumnNames.length + " " +
            "does not match the number of columns in the view schema " +
            metadata.schema.length + ". " +
            "View query column names: [" + metadata.viewQueryColumnNames.mkString(", ") + "], " +
            "View schema columns: [" + metadata.schema.fieldNames.mkString(", ") + "]. " +
            "This indicates corrupted view metadata that needs to be repaired.")
          metadata.viewQueryColumnNames
        }

        // For view queries like `SELECT * FROM t`, the schema of the referenced table/view may
        // change after the view has been created. We need to add an extra SELECT to pick the
        // columns according to the recorded column names (to get the correct view column ordering
        // and omit the extra columns that we don't require), with UpCast (to make sure the type
        // change is safe) and Alias (to respect user-specified view column names) according to the
        // view schema in the catalog.
        // Note that, the column names may have duplication, e.g. `CREATE VIEW v(x, y) AS
        // SELECT 1 col, 2 col`. We need to make sure that the matching attributes have the same
        // number of duplications, and pick the corresponding attribute by ordinal.
        val viewConf = View.effectiveSQLConf(
          configs = metadata.viewSQLConfigs,
          isTempView = isTempView,
          createSparkVersion = metadata.createVersion
        )
        val normalizeColName: String => String = if (viewConf.caseSensitiveAnalysis) {
          identity
        } else {
          _.toLowerCase(Locale.ROOT)
        }
        val nameToCounts = viewColumnNames.groupBy(normalizeColName).transform((_, v) => v.length)
        val nameToCurrentOrdinal = scala.collection.mutable.HashMap.empty[String, Int]
        val viewDDL = buildViewDDL(metadata, isTempView)

        viewColumnNames.zip(metadata.schema).map { case (name, field) =>
          val normalizedName = normalizeColName(name)
          val count = nameToCounts(normalizedName)
          val ordinal = nameToCurrentOrdinal.getOrElse(normalizedName, 0)
          nameToCurrentOrdinal(normalizedName) = ordinal + 1
          val col = GetViewColumnByNameAndOrdinal(
            metadata.identifier.toString, name, ordinal, count, viewDDL)
          castColToType(col, field, schemaMode)
        }
      } else {
        // For view created by hive, the parsed view plan may have different output columns with
        // the schema stored in metadata. For example: `CREATE VIEW v AS SELECT 1 FROM t`
        // the schema in metadata will be `_c0` while the parsed view plan has column named `1`
        metadata.schema.zipWithIndex.map { case (field, index) =>
          val col = GetColumnByOrdinal(index, field.dataType)
          castColToType(col, field, schemaMode)
        }
      }
      View(desc = metadata, isTempView = isTempView, child = Project(projectList, parsedPlan))
    }
  }

  def isGlobalTempViewDB(dbName: String): Boolean = {
    globalTempDatabase.equalsIgnoreCase(dbName)
  }

  /**
   * Return whether the given name parts belong to a temporary or global temporary view.
   */
  def isTempView(nameParts: Seq[String]): Boolean = {
    getRawLocalOrGlobalTempView(nameParts).isDefined
  }

  /**
   * Return whether a table with the specified name is a temporary view.
   */
  def isTempView(name: TableIdentifier): Boolean = synchronized {
    isTempView(toNameParts(name))
  }

  def isView(nameParts: Seq[String]): Boolean = {
    nameParts.length <= 2 && {
      import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
      val ident = nameParts.asTableIdentifier
      try {
        getTempViewOrPermanentTableMetadata(ident).isViewLike
      } catch {
        case _: NoSuchTableException => false
        case _: NoSuchNamespaceException => false
      }
    }
  }

  /**
   * List all tables in the specified database, including local temporary views.
   *
   * Note that, if the specified database is global temporary view database, we will list global
   * temporary views.
   */
  def listTables(db: String): Seq[TableIdentifier] = listTables(db, "*")

  /**
   * List all matching tables in the specified database, including local temporary views.
   *
   * Note that, if the specified database is global temporary view database, we will list global
   * temporary views.
   */
  def listTables(db: String, pattern: String): Seq[TableIdentifier] = listTables(db, pattern, true)

  /**
   * List all matching tables in the specified database, including local temporary views
   * if includeLocalTempViews is enabled.
   *
   * Note that, if the specified database is global temporary view database, we will list global
   * temporary views.
   */
  def listTables(
      db: String,
      pattern: String,
      includeLocalTempViews: Boolean): Seq[TableIdentifier] = {
    val dbName = format(db)
    val dbTables = if (dbName == globalTempDatabase) {
      globalTempViewManager.listViewNames(pattern).map { name =>
        TableIdentifier(name, Some(globalTempDatabase))
      }
    } else {
      requireDbExists(dbName)
      externalCatalog.listTables(dbName, pattern).map { name =>
        TableIdentifier(name, Some(dbName))
      }
    }

    if (includeLocalTempViews) {
      dbTables ++ listLocalTempViews(pattern)
    } else {
      dbTables
    }
  }

  /**
   * List all matching views in the specified database, including local temporary views.
   */
  def listViews(db: String, pattern: String): Seq[TableIdentifier] = {
    val dbName = format(db)
    val dbViews = if (dbName == globalTempDatabase) {
      globalTempViewManager.listViewNames(pattern).map { name =>
        TableIdentifier(name, Some(globalTempDatabase))
      }
    } else {
      requireDbExists(dbName)
      externalCatalog.listViews(dbName, pattern).map { name =>
        TableIdentifier(name, Some(dbName))
      }
    }

    dbViews ++ listLocalTempViews(pattern)
  }

  /**
   * List all matching temp views in the specified database, including global/local temporary views.
   */
  def listTempViews(db: String, pattern: String): Seq[CatalogTable] = {
    val globalTempViews = if (format(db) == globalTempDatabase) {
      globalTempViewManager.listViewNames(pattern).flatMap { viewName =>
        globalTempViewManager.get(viewName).map(_.tableMeta)
      }
    } else {
      Seq.empty
    }

    val localTempViews = listLocalTempViews(pattern).flatMap { viewIndent =>
      tempViews.get(viewIndent.table).map(_.tableMeta)
    }

    globalTempViews ++ localTempViews
  }

  /**
   * List all matching local temporary views.
   */
  def listLocalTempViews(pattern: String): Seq[TableIdentifier] = {
    synchronized {
      StringUtils.filterPattern(tempViews.keys.toSeq, pattern).map { name =>
        TableIdentifier(name)
      }
    }
  }

  /**
   * Refresh table entries in structures maintained by the session catalog such as:
   *   - The map of temporary or global temporary view names to their logical plans
   *   - The relation cache which maps table identifiers to their logical plans
   *
   * For temp views, it refreshes their logical plans, and as a consequence of that it can refresh
   * the file indexes of the base relations (`HadoopFsRelation` for instance) used in the views.
   * The method still keeps the views in the internal lists of session catalog.
   *
   * For tables/views, it removes their entries from the relation cache.
   *
   * The method is supposed to use in the following situations:
   *   1. The logical plan of a table/view was changed, and cached table/view data is cleared
   *      explicitly. For example, like in `AlterTableRenameCommand` which re-caches the table
   *      itself. Otherwise if you need to refresh cached data, consider using of
   *      `CatalogImpl.refreshTable()`.
   *   2. A table/view doesn't exist, and need to only remove its entry in the relation cache since
   *      the cached data is invalidated explicitly like in `DropTableCommand` which uncaches
   *      table/view data itself.
   *   3. Meta-data (such as file indexes) of any relation used in a temporary view should be
   *      updated.
   */
  def refreshTable(name: TableIdentifier): Unit = synchronized {
    getLocalOrGlobalTempView(name).map(_.refresh()).getOrElse {
      val qualifiedIdent = qualifyIdentifier(name)
      val qualifiedTableName = QualifiedTableName(
        qualifiedIdent.catalog.get, qualifiedIdent.database.get, qualifiedIdent.table)
      tableRelationCache.invalidate(qualifiedTableName)
    }
  }

  /**
   * Drop all existing temporary views.
   * For testing only.
   */
  def clearTempTables(): Unit = synchronized {
    tempViews.clear()
  }

  // ----------------------------------------------------------------------------
  // Partitions
  // ----------------------------------------------------------------------------
  // All methods in this category interact directly with the underlying catalog.
  // These methods are concerned with only metastore tables.
  // ----------------------------------------------------------------------------

  // TODO: We need to figure out how these methods interact with our data source
  // tables. For such tables, we do not store values of partitioning columns in
  // the metastore. For now, partition values of a data source table will be
  // automatically discovered when we load the table.

  /**
   * Create partitions in an existing table, assuming it exists.
   * If no database is specified, assume the table is in the current database.
   */
  def createPartitions(
      tableName: TableIdentifier,
      parts: Seq[CatalogTablePartition],
      ignoreIfExists: Boolean): Unit = {
    val qualifiedIdent = qualifyIdentifier(tableName)
    val db = qualifiedIdent.database.get
    requireDbExists(db)
    // DO NOT need to check whether the table exists separately
    // because getTableMetadata will also throw exception if
    // the table does not exist.
    requireExactMatchedPartitionSpec(parts.map(_.spec), getTableMetadata(qualifiedIdent))
    requireNonEmptyValueInPartitionSpec(parts.map(_.spec))
    externalCatalog.createPartitions(
      db, qualifiedIdent.table, partitionWithQualifiedPath(qualifiedIdent, parts), ignoreIfExists)
  }

  /**
   * Drop partitions from a table, assuming they exist.
   * If no database is specified, assume the table is in the current database.
   */
  def dropPartitions(
      tableName: TableIdentifier,
      specs: Seq[TablePartitionSpec],
      ignoreIfNotExists: Boolean,
      purge: Boolean,
      retainData: Boolean): Unit = {
    val qualifiedIdent = qualifyIdentifier(tableName)
    val db = qualifiedIdent.database.get
    requireDbExists(db)
    requireTableExists(qualifiedIdent)
    requirePartialMatchedPartitionSpec(specs, getTableMetadata(qualifiedIdent))
    requireNonEmptyValueInPartitionSpec(specs)
    externalCatalog.dropPartitions(
      db, qualifiedIdent.table, specs, ignoreIfNotExists, purge, retainData)
  }

  /**
   * Override the specs of one or many existing table partitions, assuming they exist.
   *
   * This assumes index i of `specs` corresponds to index i of `newSpecs`.
   * If no database is specified, assume the table is in the current database.
   */
  def renamePartitions(
      tableName: TableIdentifier,
      specs: Seq[TablePartitionSpec],
      newSpecs: Seq[TablePartitionSpec]): Unit = {
    val qualifiedIdent = qualifyIdentifier(tableName)
    val db = qualifiedIdent.database.get
    val tableMetadata = getTableMetadata(qualifiedIdent)
    requireDbExists(db)
    requireTableExists(qualifiedIdent)
    requireExactMatchedPartitionSpec(specs, tableMetadata)
    requireExactMatchedPartitionSpec(newSpecs, tableMetadata)
    requireNonEmptyValueInPartitionSpec(specs)
    requireNonEmptyValueInPartitionSpec(newSpecs)
    externalCatalog.renamePartitions(db, qualifiedIdent.table, specs, newSpecs)
  }

  /**
   * Alter one or many table partitions whose specs that match those specified in `parts`,
   * assuming the partitions exist.
   *
   * If no database is specified, assume the table is in the current database.
   *
   * Note: If the underlying implementation does not support altering a certain field,
   * this becomes a no-op.
   */
  def alterPartitions(tableName: TableIdentifier, parts: Seq[CatalogTablePartition]): Unit = {
    val qualifiedIdent = qualifyIdentifier(tableName)
    val db = qualifiedIdent.database.get
    requireDbExists(db)
    requireTableExists(qualifiedIdent)
    requireExactMatchedPartitionSpec(parts.map(_.spec), getTableMetadata(qualifiedIdent))
    requireNonEmptyValueInPartitionSpec(parts.map(_.spec))
    externalCatalog.alterPartitions(
      db, qualifiedIdent.table, partitionWithQualifiedPath(qualifiedIdent, parts))
  }

  /**
   * Retrieve the metadata of a table partition, assuming it exists.
   * If no database is specified, assume the table is in the current database.
   */
  def getPartition(tableName: TableIdentifier, spec: TablePartitionSpec): CatalogTablePartition = {
    val qualifiedIdent = qualifyIdentifier(tableName)
    val db = qualifiedIdent.database.get
    requireDbExists(db)
    requireTableExists(qualifiedIdent)
    requireExactMatchedPartitionSpec(Seq(spec), getTableMetadata(qualifiedIdent))
    requireNonEmptyValueInPartitionSpec(Seq(spec))
    externalCatalog.getPartition(db, qualifiedIdent.table, spec)
  }

  /**
   * List the names of all partitions that belong to the specified table, assuming it exists.
   *
   * A partial partition spec may optionally be provided to filter the partitions returned.
   * For instance, if there exist partitions (a='1', b='2'), (a='1', b='3') and (a='2', b='4'),
   * then a partial spec of (a='1') will return the first two only.
   */
  def listPartitionNames(
      tableName: TableIdentifier,
      partialSpec: Option[TablePartitionSpec] = None): Seq[String] = {
    val qualifiedIdent = qualifyIdentifier(tableName)
    val db = qualifiedIdent.database.get
    requireDbExists(db)
    requireTableExists(qualifiedIdent)
    partialSpec.foreach { spec =>
      requirePartialMatchedPartitionSpec(Seq(spec), getTableMetadata(qualifiedIdent))
      requireNonEmptyValueInPartitionSpec(Seq(spec))
    }
    externalCatalog.listPartitionNames(db, qualifiedIdent.table, partialSpec)
  }

  /**
   * List the metadata of all partitions that belong to the specified table, assuming it exists.
   *
   * A partial partition spec may optionally be provided to filter the partitions returned.
   * For instance, if there exist partitions (a='1', b='2'), (a='1', b='3') and (a='2', b='4'),
   * then a partial spec of (a='1') will return the first two only.
   */
  def listPartitions(
      tableName: TableIdentifier,
      partialSpec: Option[TablePartitionSpec] = None): Seq[CatalogTablePartition] = {
    val qualifiedIdent = qualifyIdentifier(tableName)
    val db = qualifiedIdent.database.get
    requireDbExists(db)
    requireTableExists(qualifiedIdent)
    partialSpec.foreach { spec =>
      requirePartialMatchedPartitionSpec(Seq(spec), getTableMetadata(qualifiedIdent))
      requireNonEmptyValueInPartitionSpec(Seq(spec))
    }
    externalCatalog.listPartitions(db, qualifiedIdent.table, partialSpec)
  }

  /**
   * List the metadata of partitions that belong to the specified table, assuming it exists, that
   * satisfy the given partition-pruning predicate expressions.
   */
  def listPartitionsByFilter(
      tableName: TableIdentifier,
      predicates: Seq[Expression]): Seq[CatalogTablePartition] = {
    val qualifiedIdent = qualifyIdentifier(tableName)
    val db = qualifiedIdent.database.get
    requireDbExists(db)
    requireTableExists(qualifiedIdent)
    externalCatalog.listPartitionsByFilter(
      db, qualifiedIdent.table, predicates, conf.sessionLocalTimeZone)
  }

  /**
   * Verify if the input partition spec has any empty value.
   */
  private def requireNonEmptyValueInPartitionSpec(specs: Seq[TablePartitionSpec]): Unit = {
    specs.foreach { s =>
      if (s.values.exists(v => v != null && v.isEmpty)) {
        val spec = s.map(p => p._1 + "=" + p._2).mkString("[", ", ", "]")
        throw QueryCompilationErrors.invalidPartitionSpecError(
          s"The spec ($spec) contains an empty partition column value")
      }
    }
  }

  /**
   * Verify if the input partition spec exactly matches the existing defined partition spec
   * The columns must be the same but the orders could be different.
   */
  private def requireExactMatchedPartitionSpec(
      specs: Seq[TablePartitionSpec],
      table: CatalogTable): Unit = {
    specs.foreach { spec =>
      PartitioningUtils.requireExactMatchedPartitionSpec(
        table.identifier.toString,
        spec,
        table.partitionColumnNames)
    }
  }

  /**
   * Verify if the input partition spec partially matches the existing defined partition spec
   * That is, the columns of partition spec should be part of the defined partition spec.
   */
  private def requirePartialMatchedPartitionSpec(
      specs: Seq[TablePartitionSpec],
      table: CatalogTable): Unit = {
    val defined = table.partitionColumnNames
    specs.foreach { s =>
      if (!s.keys.forall(defined.contains)) {
        throw QueryCompilationErrors.invalidPartitionSpecError(
          s"The spec (${s.keys.mkString(", ")}) must be contained " +
          s"within the partition spec (${table.partitionColumnNames.mkString(", ")}) defined " +
          s"in table '${table.identifier}'")
      }
    }
  }

  /**
   * Make the partition path qualified.
   * If the partition path is relative, e.g. 'paris', it will be qualified with
   * parent path using table location, e.g. 'file:/warehouse/table/paris'
   */
  private def partitionWithQualifiedPath(
      tableIdentifier: TableIdentifier,
      parts: Seq[CatalogTablePartition]): Seq[CatalogTablePartition] = {
    lazy val tbl = getTableMetadata(tableIdentifier)
    parts.map { part =>
      if (part.storage.locationUri.isDefined && !part.storage.locationUri.get.isAbsolute) {
        val partPath = new Path(new Path(tbl.location), new Path(part.storage.locationUri.get))
        val qualifiedPartPath = makeQualifiedPath(CatalogUtils.stringToURI(partPath.toString))
        part.copy(storage = part.storage.copy(locationUri = Some(qualifiedPartPath)))
      } else part
    }
  }
  // ----------------------------------------------------------------------------
  // Functions
  // ----------------------------------------------------------------------------
  // There are two kinds of functions, temporary functions and metastore
  // functions (permanent UDFs). Temporary functions are isolated across
  // sessions. Metastore functions can be used across multiple sessions as
  // their metadata is persisted in the underlying catalog.
  // ----------------------------------------------------------------------------

  // -------------------------------------------------------
  // | Methods that interact with metastore functions only |
  // -------------------------------------------------------

  /**
   * Create a function in the database specified in `funcDefinition`.
   * If no such database is specified, create it in the current database.
   *
   * @param ignoreIfExists: When true, ignore if the function with the specified name exists
   *                        in the specified database.
   */
  def createFunction(funcDefinition: CatalogFunction, ignoreIfExists: Boolean): Unit = {
    requireValidFunctionClass(funcDefinition)
    val qualifiedIdent = qualifyIdentifier(funcDefinition.identifier)
    val db = qualifiedIdent.database.get
    requireDbExists(db)
    val newFuncDefinition = funcDefinition.copy(identifier = qualifiedIdent)
    if (procedureExists(qualifiedIdent)) {
      throw routineKindConflict(qualifiedIdent, "function", "procedure")
    }
    if (!functionExists(qualifiedIdent)) {
      try {
        externalCatalog.createFunction(db, newFuncDefinition)
      } catch {
        case e: FunctionAlreadyExistsException if ignoreIfExists =>
          if (procedureExists(qualifiedIdent)) {
            throw routineKindConflict(qualifiedIdent, "function", "procedure")
          }
      }
    } else if (!ignoreIfExists) {
      throw new FunctionAlreadyExistsException(Seq(db, qualifiedIdent.funcName))
    }
  }

  private def requireValidFunctionClass(function: CatalogFunction): Unit = {
    if (StoredProcedure.isSQLProcedure(function.className)) {
      throw new AnalysisException(
        errorClass = "RESERVED_ROUTINE_CLASS",
        messageParameters = Map("className" -> function.className))
    }
  }

  // Procedures and functions share the metastore function namespace, but never resolve as
  // the other kind of routine. IF NOT EXISTS does not hide a cross-kind name collision.
  //
  // The kind check and the metastore call that follows it are not one atomic step: neither
  // ExternalCatalog nor the Hive metastore has a drop, alter or create that is conditional on
  // the stored class name, so concurrent DDL on the same name from sessions of other
  // applications is not serialized. This holds for every statement that checks the kind of a
  // stored routine first (CREATE, DROP and REPLACE of functions and of procedures), as it does
  // for the existence checks of the other metastore objects, for example DROP TABLE of a view
  // and of a table. If another session drops a routine and creates one of the other kind under
  // the same name between the check and the call, the call acts on the new routine.
  private def routineKindConflict(
      name: FunctionIdentifier,
      newKind: String,
      existingKind: String): AnalysisException = {
    new FunctionAlreadyExistsException(
      errorClass = if (newKind == existingKind) "ROUTINE_ALREADY_EXISTS" else {
        "ROUTINE_KIND_CONFLICT"
      },
      messageParameters = Map(
        "routineName" -> QueryCompilationErrors.toSQLId(
          Seq(CatalogManager.SESSION_CATALOG_NAME, name.database.get, name.funcName)),
        "newRoutineType" -> newKind,
        "existingRoutineType" -> existingKind))
  }

  private def storedFunction(db: String, name: String): Option[CatalogFunction] = {
    try {
      Some(externalCatalog.getFunction(db, name))
    } catch {
      case _: NoSuchPermanentFunctionException | _: NoSuchFunctionException => None
    }
  }

  private def isStoredProcedure(db: String, name: String): Boolean = {
    storedFunction(db, name).exists(f => StoredProcedure.isSQLProcedure(f.className))
  }

  def procedureExists(ident: FunctionIdentifier): Boolean = {
    val qualifiedIdent = qualifyIdentifier(ident)
    val db = qualifiedIdent.database.get
    requireDbExists(db)
    isStoredProcedure(db, qualifiedIdent.funcName)
  }

  def createProcedure(procedure: StoredProcedure, ignoreIfExists: Boolean): Unit = {
    val ident = qualifyIdentifier(procedure.ident)
    val db = ident.database.get
    requireDbExists(db)
    storedFunction(db, ident.funcName) match {
      case Some(existing) if !StoredProcedure.isSQLProcedure(existing.className) =>
        throw routineKindConflict(ident, "procedure", "function")
      case Some(_) if !ignoreIfExists =>
        throw routineKindConflict(ident, "procedure", "procedure")
      case Some(_) =>
      case None =>
        try {
          externalCatalog.createFunction(db, procedure.copyWithNewName(ident).toCatalogFunction)
          // Another session may have dropped a function of this name that this session cached.
          functionRegistry.dropFunction(ident)
          tableFunctionRegistry.dropFunction(ident)
        } catch {
          case e: FunctionAlreadyExistsException if ignoreIfExists =>
            if (!isStoredProcedure(db, ident.funcName)) {
              throw routineKindConflict(ident, "procedure", "function")
            }
        }
    }
  }

  /**
   * Replaces an existing procedure. With `createIfMissing`, a name that holds no routine gets the
   * new procedure, created from the same check and read of the name, and a name that holds a
   * function fails with ROUTINE_KIND_CONFLICT. The old procedure is read, and the new definition is
   * serialized and size-checked, before anything is dropped, so a missing old procedure, or a new
   * definition that cannot be stored, for example one that is too large, fails before anything
   * changes. The metastore cannot replace the resources of a function, so the stored record of
   * the old procedure is then read again and dropped, and the new definition is created; if no
   * procedure of that name is stored any more when it is read again, the replace fails as if the
   * procedure did not exist and drops nothing. If creating the new one fails with a non-fatal
   * error, the record that was dropped is put back unchanged, including keys that this version
   * does not know, and the first error is thrown. Putting it back is best effort: it fails, for
   * example, when another session creates a function or procedure of that name in between or the
   * metastore is unavailable, and then the first error is thrown with the restore error
   * suppressed, and the name holds whatever the other session created, or nothing. A replace that
   * another session completes between the second read and the drop is lost, and if creating the
   * new definition then fails, the record put back is the one that the second read found.
   */
  def replaceProcedure(procedure: StoredProcedure, createIfMissing: Boolean = false): Unit = {
    val ident = qualifyIdentifier(procedure.ident)
    val record = procedure.copyWithNewName(ident).toCatalogFunction
    val db = ident.database.get
    requireDbExists(db)
    // This read decides the outcome, so a missing procedure is not read again.
    storedFunction(db, ident.funcName) match {
      case Some(old) if StoredProcedure.isSQLProcedure(old.className) =>
        // The old record is decoded, as it is when the procedure is read.
        StoredProcedure.fromCatalogFunction(old.copy(identifier = ident))
      case None if createIfMissing =>
        externalCatalog.createFunction(db, record)
        // Another session may have dropped a function of this name that this session cached.
        functionRegistry.dropFunction(ident)
        tableFunctionRegistry.dropFunction(ident)
        return
      case Some(_) if createIfMissing =>
        throw routineKindConflict(ident, "procedure", "function")
      case _ =>
        throw noSuchProcedure(ident)
    }
    val dropped = dropStoredProcedure(db, ident.funcName).getOrElse(throw noSuchProcedure(ident))
    try {
      // Created under the name that was dropped, whatever the current database is by now.
      createProcedure(procedure.copyWithNewName(ident), ignoreIfExists = false)
    } catch {
      case NonFatal(e) =>
        try {
          externalCatalog.createFunction(db, dropped)
          functionRegistry.dropFunction(ident)
          tableFunctionRegistry.dropFunction(ident)
        } catch {
          case NonFatal(restoreError) => e.addSuppressed(restoreError)
        }
        throw e
    }
  }

  private def noSuchProcedure(name: FunctionIdentifier): AnalysisException = {
    new AnalysisException(
      errorClass = "ROUTINE_NOT_FOUND",
      messageParameters = Map("routineName" -> QueryCompilationErrors.toSQLId(
        Seq(CatalogManager.SESSION_CATALOG_NAME, name.database.get, name.funcName))))
  }

  /** Returns the procedure, or None when there is no procedure of that name in the database. */
  def getProcedureOption(ident: FunctionIdentifier): Option[StoredProcedure] = {
    val qualifiedIdent = qualifyIdentifier(ident)
    val db = qualifiedIdent.database.get
    requireDbExists(db)
    storedFunction(db, qualifiedIdent.funcName)
      .filter(f => StoredProcedure.isSQLProcedure(f.className))
      .map(f => StoredProcedure.fromCatalogFunction(f.copy(identifier = qualifiedIdent)))
  }

  def getProcedure(ident: FunctionIdentifier): StoredProcedure = {
    getProcedureOption(ident).getOrElse(throw noSuchProcedure(qualifyIdentifier(ident)))
  }

  def dropProcedure(ident: FunctionIdentifier, ignoreIfNotExists: Boolean): Unit = {
    val qualifiedIdent = qualifyIdentifier(ident)
    val db = qualifiedIdent.database.get
    if (!databaseExists(db)) {
      if (ignoreIfNotExists) return
      throw new NoSuchNamespaceException(Seq(CatalogManager.SESSION_CATALOG_NAME, db))
    }
    if (dropStoredProcedure(db, qualifiedIdent.funcName).isEmpty && !ignoreIfNotExists) {
      throw noSuchProcedure(qualifiedIdent)
    }
  }

  /**
   * Reads the stored record of the name once and drops it when it is a procedure. Returns the
   * record that was read and dropped, so that it can be put back unchanged. The drop is not
   * conditional on the record that was read: see the note on the kind check above.
   */
  private def dropStoredProcedure(db: String, name: String): Option[CatalogFunction] = {
    val stored = storedFunction(db, name).filter(f => StoredProcedure.isSQLProcedure(f.className))
    stored.foreach(_ => externalCatalog.dropFunction(db, name))
    stored
  }

  def listProcedures(db: String): Seq[StoredProcedure] = listProcedures(db, "*")

  def listProcedures(db: String, pattern: String): Seq[StoredProcedure] = {
    val dbName = format(db)
    // A procedure that another session drops, or replaces with a function, after it was listed is
    // skipped. One that another session replaces with another procedure is returned with the
    // definition stored when it is read, or skipped when it is read while the replacement has
    // dropped it and not yet created it again. The identifier is qualified as `getProcedure`
    // does, so both return equal procedures.
    listProcedureNames(db, pattern).flatMap { ident =>
      storedFunction(dbName, ident.funcName)
        .filter(f => StoredProcedure.isSQLProcedure(f.className))
        .map(f => StoredProcedure.fromCatalogFunction(
          f.copy(identifier = qualifyIdentifier(ident))))
    }
  }

  def listProcedureNames(db: String, pattern: String): Seq[FunctionIdentifier] = {
    val dbName = format(db)
    requireDbExists(dbName)
    externalCatalog.listFunctionsWithClass(dbName, pattern)
      .collect { case (name, className) if StoredProcedure.isSQLProcedure(className) =>
        FunctionIdentifier(name, Some(dbName))
      }
  }

  /**
   * Drop a metastore function.
   * If no database is specified, assume the function is in the current database.
   */
  def dropFunction(name: FunctionIdentifier, ignoreIfNotExists: Boolean): Unit = {
    val qualifiedIdent = qualifyIdentifier(name)
    val db = qualifiedIdent.database.get
    val funcName = qualifiedIdent.funcName
    // A cached function may outlive its metastore entry or a cross-session replacement.
    functionRegistry.dropFunction(qualifiedIdent)
    tableFunctionRegistry.dropFunction(qualifiedIdent)
    if (!databaseExists(db)) {
      if (ignoreIfNotExists) {
        return
      } else {
        throw new NoSuchNamespaceException(Seq(CatalogManager.SESSION_CATALOG_NAME, db))
      }
    }
    val function = storedFunction(db, funcName)
    if (function.exists(f => !StoredProcedure.isSQLProcedure(f.className))) {
      externalCatalog.dropFunction(db, funcName)
    } else if (!ignoreIfNotExists) {
      throw new NoSuchPermanentFunctionException(db = db, func = funcName)
    }
  }

  /**
   * overwrite a metastore function in the database specified in `funcDefinition`..
   * If no database is specified, assume the function is in the current database.
   */
  def alterFunction(funcDefinition: CatalogFunction): Unit = {
    requireValidFunctionClass(funcDefinition)
    val qualifiedIdent = qualifyIdentifier(funcDefinition.identifier)
    val db = qualifiedIdent.database.get
    requireDbExists(db)
    val newFuncDefinition = funcDefinition.copy(identifier = qualifiedIdent)
    // A cached function may outlive its metastore entry or a cross-session replacement. It is
    // evicted before the stored record is read, so a retry does not take the same path again.
    functionRegistry.dropFunction(qualifiedIdent)
    tableFunctionRegistry.dropFunction(qualifiedIdent)
    storedFunction(db, qualifiedIdent.funcName) match {
      case Some(existing) if StoredProcedure.isSQLProcedure(existing.className) =>
        throw routineKindConflict(qualifiedIdent, "function", "procedure")
      case Some(_) =>
        externalCatalog.alterFunction(db, newFuncDefinition)
      case None =>
        throw new NoSuchPermanentFunctionException(db = db, func = qualifiedIdent.funcName)
    }
  }

  /**
   * Retrieve the metadata of a metastore function.
   *
   * If a database is specified in `name`, this will return the function in that database.
   * If no database is specified, this will return the function in the current database.
   */
  def getFunctionMetadata(name: FunctionIdentifier): CatalogFunction = {
    val qualifiedIdent = qualifyIdentifier(name)
    val db = qualifiedIdent.database.get
    requireDbExists(db)
    val function = externalCatalog.getFunction(db, qualifiedIdent.funcName)
    if (StoredProcedure.isSQLProcedure(function.className)) {
      throw new NoSuchPermanentFunctionException(db, qualifiedIdent.funcName)
    }
    function.copy(identifier = qualifiedIdent)
  }

  /**
   * Check if the function with the specified name exists
   */
  def functionExists(name: FunctionIdentifier): Boolean = {
    isRegisteredFunction(name) || {
      val qualifiedIdent = qualifyIdentifier(name)
      val db = qualifiedIdent.database.get
      requireDbExists(db)
      storedFunction(db, qualifiedIdent.funcName)
        .exists(f => !StoredProcedure.isSQLProcedure(f.className))
    }
  }

  /**
   * Create a user defined function.
   */
  def createUserDefinedFunction(function: UserDefinedFunction, ignoreIfExists: Boolean): Unit = {
    createFunction(function.toCatalogFunction, ignoreIfExists)
  }

  // ----------------------------------------------------------------
  // | Methods that interact with temporary and metastore functions |
  // ----------------------------------------------------------------

  /**
   * Constructs a [[FunctionBuilder]] based on the provided class that represents a function.
   */
  private def makeSQLFunctionBuilder(function: SQLFunction): FunctionBuilder = {
    if (function.isTableFunc) {
      throw UserDefinedFunctionErrors.notAScalarFunction(function.name.nameParts)
    }
    (input: Seq[Expression]) => {
      // Check if any input contains a lambda variable
      val hasLambdaVar = input.exists { expr =>
        expr.find {
          case _: NamedLambdaVariable => true
          case _: UnresolvedNamedLambdaVariable => true
          case _ => false
        }.isDefined
      }
      if (hasLambdaVar) {
        throw new AnalysisException(
          errorClass = "UNSUPPORTED_FEATURE.LAMBDA_FUNCTION_WITH_SQL_UDF",
          messageParameters = Map(
            "funcName" -> function.name.unquotedString))
      }
      val args = rearrangeArguments(function, input)
      val returnType = function.getScalarFuncReturnType
      SQLFunctionExpression(
        function.name.unquotedString, function, args, Some(returnType))
    }
  }

  /**
   * Constructs a scalar SQL function logical plan. The logical plan will be used to
   * construct actual expression from the function inputs and body.
   *
   * The body of a scalar SQL function can either be an expression or a query returns
   * one single column.
   *
   * Example scalar SQL function with an expression:
   *
   *   CREATE FUNCTION area(width DOUBLE, height DOUBLE) RETURNS DOUBLE
   *   RETURN width * height;
   *
   * Query:
   *
   *   SELECT area(a, b) FROM t;
   *
   * SQL function plan:
   *
   *   Project [CAST(width * height AS DOUBLE) AS area]
   *   +- Project [CAST(a AS DOUBLE) AS width, CAST(b AS DOUBLE) AS height]
   *      +- LocalRelation [a, b]
   *
   * Example scalar SQL function with a subquery:
   *
   *   CREATE FUNCTION foo(x INT) RETURNS INT
   *   RETURN SELECT SUM(b) FROM t WHERE x = a;
   *
   *   SELECT foo(a) FROM t;
   *
   * SQL function plan:
   *
   *   Project [scalar-subquery AS foo]
   *   :  +- Aggregate [] [sum(b)]
   *   :     +- Filter [outer(x) = a]
   *   :        +- Relation [a, b]
   *   +- Project [CAST(a AS INT) AS x]
   *      +- LocalRelation [a, b]
   */
  def makeSQLFunctionPlan(
      name: String,
      function: SQLFunction,
      input: Seq[Expression]): LogicalPlan = {
    assert(!function.isTableFunc,
      "Function '" + function.name + "' is a table function. " +
      "Use makeSQLTableFunctionPlan() instead of makeSQLFunctionPlan().")
    val funcName = function.name.funcName

    // Use captured SQL configs when parsing a SQL function.
    val conf = Analyzer.buildSQLFunctionConf(
      function = function,
      applySessionOverrides = false,
      alwaysSetAnsiValue = true)
    // Except that, like for the body of a view or a SQL table function, an explicit setting of the
    // caller decides whether the body may have optional references (`x?`), since their resolution
    // does not check the config, and how its colon paths decode escapes, since they record the
    // Variant path mode when they are parsed.
    val callerConf = SQLConf.get
    if (callerConf.getConf(SQLConf.APPLY_SESSION_CONF_OVERRIDES_TO_FUNCTION_RESOLUTION)) {
      Seq(SQLConf.OPTIONAL_REFERENCES_ENABLED, SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL)
        .filter(entry => callerConf.contains(entry.key))
        .foreach(entry => conf.setConf(entry, callerConf.getConf(entry)))
    }
    SQLConf.withExistingConf(conf) {
      val inputParam = function.inputParam
      val returnType = function.getScalarFuncReturnType
      val (expression, query) = function.getExpressionAndQuery(parser, isTableFunc = false)
      assert(expression.isDefined || query.isDefined,
        "SQL function '" + function.name + "' could not be parsed. " +
        "Neither expression nor query could be extracted from function body. " +
        "exprText=" + function.exprText + ", queryText=" + function.queryText + ".")

      // Check function arguments
      val paramSize = inputParam.map(_.size).getOrElse(0)
      if (input.size > paramSize) {
        throw QueryCompilationErrors.wrongNumArgsError(
          name, paramSize.toString, input.size)
      }

      // Check if any input contains a lambda variable
      val hasLambdaVar = input.exists { expr =>
        expr.find {
          case _: NamedLambdaVariable => true
          case _: UnresolvedNamedLambdaVariable => true
          case _ => false
        }.isDefined
      }
      if (hasLambdaVar) {
        throw new AnalysisException(
          errorClass = "UNSUPPORTED_FEATURE.LAMBDA_FUNCTION_WITH_SQL_UDF",
          messageParameters = Map(
            "funcName" -> function.name.unquotedString))
      }

      val inputs = inputParam.map { param =>
        // Attributes referencing the input parameters inside the function can use the
        // function name as a qualifier. E.G.:
        // `create function foo(a int) returns int return foo.a`
        val qualifier = Seq(funcName)
        val paddedInput = padArgumentsWithDefaults(input, param, name, parser)

        val funcInputMetadata = new MetadataBuilder()
          .putBoolean(SessionCatalog.SQL_FUNCTION_PARAMETER_ALIAS_METADATA_KEY, true)
          .build()
        paddedInput.zip(param.fields).map {
          case (expr, param) =>
            // Add outer references to all resolved attributes and outer references in the function
            // input. Outer references also need to be wrapped because the function input may
            // already contain outer references.
            val outer = expr.transform {
              case a: Attribute if a.resolved => OuterReference(a)
              case o: OuterReference => OuterReference(o)
            }
            // Mark the alias as function input so name resolution can give a parameterless
            // built-in function precedence over a same-named UDF parameter.
            Alias(bindValue(outer, param.name, param.dataType), param.name)(
              qualifier = qualifier,
              explicitMetadata = Some(funcInputMetadata))
        }
      }.getOrElse(Nil)

      val body = if (query.isDefined) ScalarSubquery(query.get) else expression.get
      val result = Alias(bindValue(body, funcName, returnType), funcName)()
      Project(result :: Nil, Project(inputs, OneRowRelation()))
    }
  }

  /**
   * Constructs a [[TableFunctionBuilder]] based on the provided class that represents a function.
   */
  private def makeSQLTableFunctionBuilder(function: SQLFunction): TableFunctionBuilder = {
    if (!function.isTableFunc) {
      throw UserDefinedFunctionErrors.notATableFunction(function.name.nameParts)
    }
    (input: Seq[Expression]) => {
      val args = rearrangeArguments(function, input)
      val returnParam = function.getTableFuncReturnCols
      val output = returnParam.fields.map { param =>
        AttributeReference(param.name, param.dataType, param.nullable)()
      }
      SQLTableFunction(function.name.unquotedString, function, args, output.toSeq)
    }
  }

  /**
   * Constructs a SQL table function plan.
   * This function should be invoked with the captured SQL configs from the function.
   *
   * Example SQL table function:
   *
   *   CREATE FUNCTION foo(x INT) RETURNS TABLE(a INT) RETURN SELECT x + 1 AS x1
   *
   * Query:
   *
   *   SELECT * FROM foo(1);
   *
   * Plan:
   *
   *   Project [CAST(x1 AS INT) AS a]
   *   +- LateralJoin lateral-subquery [x]
   *      :  +- Project [(outer(x) + 1) AS x1]
   *      :     +- OneRowRelation
   *      +- Project [CAST(1 AS INT) AS x]
   *         +- OneRowRelation
   */
  def makeSQLTableFunctionPlan(
      name: String,
      function: SQLFunction,
      input: Seq[Expression],
      outputAttrs: Seq[Attribute]): LogicalPlan = {
    assert(function.isTableFunc,
      "Function '" + function.name + "' is a scalar function. " +
      "Use makeSQLFunctionPlan() instead of makeSQLTableFunctionPlan().")
    val funcName = function.name.funcName
    val inputParam = function.inputParam
    val returnParam = function.getTableFuncReturnCols
    val (_, query) = StoredSqlText.withStoredText {
      function.getExpressionAndQuery(parser, isTableFunc = true)
    }
    assert(query.isDefined,
      "SQL table function '" + function.name + "' could not be parsed. " +
      "Query could not be extracted from function body. " +
      "queryText=" + function.queryText + ".")

    // Check function arguments
    val paramSize = inputParam.map(_.size).getOrElse(0)
    if (input.size > paramSize) {
      throw QueryCompilationErrors.wrongNumArgsError(
        name, paramSize.toString, input.size)
    }

    val body = if (inputParam.isDefined) {
      val param = inputParam.get
      // Attributes referencing the input parameters inside the function can use the
      // function name as a qualifier.
      val qualifier = Seq(funcName)
      val paddedInput = input ++
        param.takeRight(paramSize - input.size).map { p =>
          val defaultExpr = p.getDefault()
          if (defaultExpr.isDefined) {
            StoredSqlText.withStoredText(parseDefault(defaultExpr.get, parser))
          } else {
            throw QueryCompilationErrors.wrongNumArgsError(
              name, paramSize.toString, input.size)
          }
        }

      val inputCast = paddedInput.zip(param.fields).map {
        case (expr, param) =>
          // Add outer references to all attributes in the function input.
          val outer = expr.transform {
            case a: Attribute => OuterReference(a)
          }
          // No SQL_FUNCTION_PARAMETER_ALIAS_METADATA_KEY marker here: a table UDF body references
          // its parameter as an outer reference (the param lives in the lateral join's left
          // child), so resolveColumnByName returns None and a parameterless built-in function
          // already wins via the pre-existing "function beats outer reference" precedence.
          Alias(bindValue(outer, param.name, param.dataType), param.name)(qualifier = qualifier)
      }
      val inputPlan = Project(inputCast, OneRowRelation())
      LateralJoin(inputPlan, LateralSubquery(query.get), Inner, None)
    } else {
      query.get
    }

    assert(returnParam.length == outputAttrs.length,
      "SQL table function '" + function.name + "' has mismatched return columns. " +
      "Expected " + outputAttrs.length + " output attributes but found " +
      returnParam.length + " return parameters. " +
      "Return parameters: [" + returnParam.fieldNames.mkString(", ") + "], " +
      "Output attributes: [" + outputAttrs.map(_.name).mkString(", ") + "].")
    val output = returnParam.fields.zipWithIndex.map { case (param, i) =>
      // Since we cannot get the output of a unresolved logical plan, we need
      // to reference the output column of the lateral join by its position.
      val child = bindValue(
        GetColumnByOrdinal(paramSize + i, param.dataType), param.name, param.dataType)
      Alias(child, param.name)(exprId = outputAttrs(i).exprId)
    }
    SQLFunctionNode(function, SubqueryAlias(funcName, Project(output.toSeq, body)))
  }

  /**
   * Constructs a [[FunctionBuilder]] and the [[ExpressionInfo]] based on the provided function
   * metadata.
   */
  private def makeFunctionBuilderAndInfo(
      func: CatalogFunction): (FunctionBuilder, ExpressionInfo) = {
    val clazz = loadFunctionClass(func)
    val name = func.identifier.unquotedString
    if (isV2FunctionClass(clazz)) {
      // A V2 function: bind it to the arguments at each call site. An aggregate function is
      // returned as a bare `V2Aggregator`, which the caller wraps into an `AggregateExpression`
      // carrying DISTINCT / FILTER. This check goes first so that a class also implementing a
      // Hive UDF interface, for other engines sharing the metastore, runs as a V2 function in
      // Spark. The alias makes errors and column names use the function name, like the Hive UDF
      // wrappers do.
      val unbound = newV2FunctionInstance(clazz, func.identifier)
      val builder = (input: Seq[Expression]) => {
        val expr = V2ExpressionUtils.bindFunction(
          unbound, input, displayName = Some(func.identifier))
        expr.setTagValue(FunctionRegistry.FUNC_ALIAS, name)
        expr
      }
      (builder, makeExprInfoForV2Function(func, unbound))
    } else {
      val builder = (input: Seq[Expression]) =>
        functionExpressionBuilder.makeExpression(name, clazz, input)
      (builder, makeExprInfoForHiveFunction(func))
    }
  }

  /**
   * Loads the class a class-based function (`CREATE FUNCTION ... AS 'class'`) refers to.
   */
  private def loadFunctionClass(func: CatalogFunction): Class[_] = {
    val className = func.className
    if (!Utils.classIsLoadable(className)) {
      throw QueryCompilationErrors.cannotLoadClassWhenRegisteringFunctionError(
        className, func.identifier)
    }
    Utils.classForName(className)
  }

  private def isV2FunctionClass(clazz: Class[_]): Boolean = {
    classOf[UnboundFunction].isAssignableFrom(clazz)
  }

  private def newV2FunctionInstance(
      clazz: Class[_],
      ident: FunctionIdentifier): UnboundFunction = {
    try {
      clazz.getDeclaredConstructor().newInstance().asInstanceOf[UnboundFunction]
    } catch {
      case e: InvocationTargetException =>
        val cause = e.getCause
        if (NonFatal(cause) || cause.isInstanceOf[LinkageError]) {
          throw QueryCompilationErrors.cannotInstantiateFunctionClassError(
            clazz.getName, ident, cause)
        } else {
          throw cause
        }
      case NonFatal(e) =>
        throw QueryCompilationErrors.cannotInstantiateFunctionClassError(
          clazz.getName, ident, e)
    }
  }

  private def makeUserDefinedScalarFuncBuilder(func: UserDefinedFunction): FunctionBuilder = {
    func match {
      case f: SQLFunction => makeSQLFunctionBuilder(f)
      case _ =>
        val clsName = func.getClass.getSimpleName
        throw UserDefinedFunctionErrors.unsupportedUserDefinedFunction(clsName)
    }
  }

  private def makeUserDefinedTableFuncBuilder(func: UserDefinedFunction): TableFunctionBuilder = {
    func match {
      case f: SQLFunction => makeSQLTableFunctionBuilder(f)
      case _ =>
        val clsName = func.getClass.getSimpleName
        throw UserDefinedFunctionErrors.unsupportedUserDefinedFunction(clsName)
    }
  }

  /**
   * Loads resources such as JARs and Files for a function. Every resource is represented
   * by a tuple (resource type, resource uri).
   */
  def loadFunctionResources(resources: Seq[FunctionResource]): Unit = {
    resources.foreach(functionResourceLoader.loadResource)
  }

  /**
   * Registers a temporary or permanent scalar function into a session-specific [[FunctionRegistry]]
   */
  def registerFunction(
      funcDefinition: CatalogFunction,
      overrideIfExists: Boolean,
      functionBuilder: Option[FunctionBuilder] = None): Unit = {
    functionBuilder match {
      case Some(builder) =>
        registerFunction(funcDefinition, overrideIfExists, functionRegistry, builder, info = None)
      case None =>
        val (builder, info) = makeFunctionBuilderAndInfo(funcDefinition)
        registerFunction(funcDefinition, overrideIfExists, functionRegistry, builder, Some(info))
    }
  }

  private def registerFunction[T](
      funcDefinition: CatalogFunction,
      overrideIfExists: Boolean,
      registry: FunctionRegistryBase[T],
      functionBuilder: FunctionRegistryBase[T]#FunctionBuilder,
      info: Option[ExpressionInfo]): Unit = {
    val func = funcDefinition.identifier

    // Determine the key to use for registration:
    // - Temporary functions (unqualified): use composite key with session namespace database
    // - Persistent functions (qualified): keep qualification to avoid conflicts
    val identToRegister = if (func.database.isEmpty) {
      // Temporary function: use session namespace.funcName
      tempFunctionIdentifier(func.funcName)
    } else {
      // Persistent function: use 3-part identifier for registry (catalog.database.funcName)
      qualifyIdentifier(func)
    }

    // Security check: when the effective SQL PATH searches `system.session` before
    // `system.builtin`, block creating an unqualified temporary function whose name
    // collides with a builtin so it cannot silently shadow that builtin via unqualified
    // resolution. We throw ROUTINE_ALREADY_EXISTS to indicate the conflict.
    if (func.database.isEmpty && sessionFirstInPath && !overrideIfExists) {
      val funcName = func.funcName
      // Check if function exists in builtin namespace (extensions are stored as builtins)
      val builtinIdent = FunctionRegistry.builtinFunctionIdentifier(funcName)
      if ((functionRegistry.functionExists(builtinIdent) && !disabledTypeBuiltin(funcName)) ||
          tableFunctionRegistry.functionExists(builtinIdent)) {
        throw QueryCompilationErrors.functionAlreadyExistsError(func)
      }
    }

    if (registry.functionExists(identToRegister) && !overrideIfExists) {
      throw QueryCompilationErrors.functionAlreadyExistsError(func)
    }
    // Prefer caller-supplied info (the freshly-registered SQL UDF path passes a
    // structured ExpressionInfo). Otherwise reconstruct one: SQL UDFs need the
    // structured `usage` blob so DESCRIBE FUNCTION can rehydrate them; hive-style
    // functions get the legacy info with `usage = null`.
    val resolvedInfo = info.getOrElse {
      if (funcDefinition.isUserDefinedFunction) {
        UserDefinedFunction.fromCatalogFunction(funcDefinition, parser).toExpressionInfo
      } else {
        makeExprInfoForHiveFunction(funcDefinition)
      }
    }
    registry.registerFunction(identToRegister, resolvedInfo, functionBuilder)
  }

  private def makeExprInfoForV2Function(
      func: CatalogFunction,
      unbound: UnboundFunction): ExpressionInfo = {
    val description = try {
      unbound.description()
    } catch {
      case NonFatal(_) | _: LinkageError => null
    }
    new ExpressionInfo(
      func.className,
      func.identifier.database.orNull,
      func.identifier.funcName,
      description,
      "",
      "",
      "",
      "",
      "",
      "",
      "v2_function")
  }

  private def makeExprInfoForHiveFunction(func: CatalogFunction): ExpressionInfo = {
    new ExpressionInfo(
      func.className,
      func.identifier.database.orNull,
      func.identifier.funcName,
      null,
      "",
      "",
      "",
      "",
      "",
      "",
      "hive")
  }

  /**
   * Registers a temporary or persistent SQL scalar function into a session-specific
   * [[FunctionRegistry]].
   */
  def registerSQLScalarFunction(
      function: SQLFunction,
      overrideIfExists: Boolean): Unit = {
    registerUserDefinedFunction[Expression](
      function,
      overrideIfExists,
      functionRegistry,
      makeSQLFunctionBuilder(function))
  }

  /**
   * Registers a temporary or persistent SQL table function into a session-specific
   * [[TableFunctionRegistry]].
   */
  def registerSQLTableFunction(
      function: SQLFunction,
      overrideIfExists: Boolean): Unit = {
    registerUserDefinedFunction[LogicalPlan](
      function,
      overrideIfExists,
      tableFunctionRegistry,
      makeSQLTableFunctionBuilder(function))
  }

  /**
   * Rearranges the arguments of a UDF into positional order.
   */
  private def rearrangeArguments(
      function: SQLFunction,
      expressions: Seq[Expression]): Seq[Expression] = {
    val firstNamedArgumentExpressionIdx =
      expressions.indexWhere(_.isInstanceOf[NamedArgumentExpression])
    if (firstNamedArgumentExpressionIdx == -1) {
      return expressions
    }

    val inputParams = function.inputParam
    // The function is not resolved under its own configuration here, unlike where the defaults of a
    // positional call are bound. An OBJECT default must match its parameter in both.
    val functionConf = Analyzer.buildSQLFunctionConf(
      function = function,
      applySessionOverrides = false,
      alwaysSetAnsiValue = true)
    val paramNames: Seq[InputParameter] =
      if (inputParams.isDefined) {
        inputParams.get.map {
          p => p.getDefault() match {
            case Some(defaultExpr) =>
              val parsed = StoredSqlText.withStoredText(parseDefault(defaultExpr, parser))
              parsed.foreach(Cast.recordCaseSensitivity(_, functionConf))
              // This cast is needed to ensure the default value is of the target data type.
              InputParameter(p.name, Some(bindValue(parsed, p.name, p.dataType, functionConf)))
            case None =>
              InputParameter(p.name)
          }
        }.toSeq
      } else {
        Seq()
      }

    NamedParametersSupport.defaultRearrange(
      FunctionSignature(paramNames), expressions, function.name.toString, SQLConf.get.resolver)
  }

  /**
   * Registers a temporary or permanent SQL function into a session-specific function registry.
   * For temporary functions, validates that the function name doesn't exist as a different type
   * (scalar vs. table) to prevent ambiguous DROP operations.
   * For persistent functions, the metastore already enforces this constraint.
   */
  private def registerUserDefinedFunction[T](
      function: UserDefinedFunction,
      overrideIfExists: Boolean,
      registry: FunctionRegistryBase[T],
      functionBuilder: Seq[Expression] => T): Unit = {

    val isTemporary = function.name.database.isEmpty

    if (isTemporary) {
      // Use FunctionIdentifier with session namespace for temporary functions
      val tempIdentifier = tempFunctionIdentifier(function.name.funcName)

      // Security check: when the effective SQL PATH searches `system.session` before
      // `system.builtin`, block creating an unqualified temporary function whose name
      // collides with a builtin (including extensions) so it cannot silently shadow that
      // builtin via unqualified resolution.
      if (sessionFirstInPath && !overrideIfExists) {
        val funcName = function.name.funcName
        // Check if function exists in builtin namespace (extensions are stored as builtins)
        val builtinIdent = FunctionRegistry.builtinFunctionIdentifier(funcName)
        if ((functionRegistry.functionExists(builtinIdent) && !disabledTypeBuiltin(funcName)) ||
            tableFunctionRegistry.functionExists(builtinIdent)) {
          throw QueryCompilationErrors.functionAlreadyExistsError(function.name)
        }
      }

      // Check if this temp function already exists in the target registry
      if (registry.functionExists(tempIdentifier) && !overrideIfExists) {
        throw QueryCompilationErrors.functionAlreadyExistsError(function.name)
      }

      // Check if function exists in the OTHER registry as a different type.
      // This prevents having both scalar and table temporary functions with the same name,
      // which would make DROP TEMPORARY FUNCTION ambiguous (it would drop both).
      val otherRegistry: FunctionRegistryBase[_] =
        if (registry eq functionRegistry) tableFunctionRegistry else functionRegistry
      if (otherRegistry.functionExists(tempIdentifier) && !overrideIfExists) {
        throw QueryCompilationErrors.functionAlreadyExistsError(function.name)
      }

      // With OR REPLACE, drop from the other registry first if it exists there
      if (overrideIfExists) {
        otherRegistry.dropFunction(tempIdentifier)
      }

      val info = function.toExpressionInfo
      registry.registerFunction(tempIdentifier, info, functionBuilder)
    } else {
      // We already have the UserDefinedFunction in hand, so skip the
      // CatalogFunction -> ExpressionInfo round trip inside `registerFunction`
      // and pass the structured ExpressionInfo (with owner/createTime preserved
      // at CREATE-time values) directly to the registry.
      registerFunction(
        function.toCatalogFunction,
        overrideIfExists,
        registry,
        functionBuilder,
        info = Some(function.toExpressionInfo))
    }
  }

  /**
   * Unregister a temporary or permanent function from a session-specific [[FunctionRegistry]]
   * or [[TableFunctionRegistry]]. Return true if function exists.
   */
  def unregisterFunction(name: FunctionIdentifier): Boolean = {
    // If it's an unqualified name, it's a temp function stored with session namespace database
    val tempIdent = if (name.database.isEmpty) tempFunctionIdentifier(name.funcName) else name
    functionRegistry.dropFunction(tempIdent) || tableFunctionRegistry.dropFunction(tempIdent)
  }

  /**
   * Drop a temporary function.
   */
  def dropTempFunction(name: String, ignoreIfNotExists: Boolean): Unit = {
    val tempIdent = tempFunctionIdentifier(name)
    if (!functionRegistry.dropFunction(tempIdent) &&
        !tableFunctionRegistry.dropFunction(tempIdent) &&
        !ignoreIfNotExists) {
      throw new NoSuchTempFunctionException(name)
    }
  }

  /**
   * Returns whether it is a temporary function. If not existed, returns false.
   */
  def isTemporaryFunction(name: FunctionIdentifier): Boolean = {
    // A temporary function is stored with database = session namespace
    if (name.database.isEmpty) {
      val tempIdent = tempFunctionIdentifier(name.funcName)
      functionRegistry.functionExists(tempIdent) ||
        tableFunctionRegistry.functionExists(tempIdent)
    } else {
      isTempFunctionIdentifier(name) &&
        (functionRegistry.functionExists(name) || tableFunctionRegistry.functionExists(name))
    }
  }

  /**
   * Returns whether a temporary SCALAR function with this name exists (ignoring table functions).
   * The scalar builtin star-handling probe must mirror `resolveScalarFunctionByIdentifier`, which
   * consults only the scalar registry, so a temp table function of the same name is not a scalar
   * shadow (its separate effect on ownership is probed via [[isTemporaryTableFunctionVisible]]).
   */
  private def isTemporaryScalarFunction(name: FunctionIdentifier): Boolean = {
    if (name.database.isEmpty) {
      functionRegistry.functionExists(tempFunctionIdentifier(name.funcName))
    } else {
      isTempFunctionIdentifier(name) && functionRegistry.functionExists(name)
    }
  }

  /** Counterpart of [[isTemporaryScalarFunction]] for the table-function registry. */
  private def isTemporaryTableFunction(name: FunctionIdentifier): Boolean = {
    if (name.database.isEmpty) {
      tableFunctionRegistry.functionExists(tempFunctionIdentifier(name.funcName))
    } else {
      isTempFunctionIdentifier(name) && tableFunctionRegistry.functionExists(name)
    }
  }

  /**
   * Whether a temp function of the given name is visible in the current resolution context,
   * applying the same stored-view filtering as actual resolution ([[handleViewContext]]) but
   * WITHOUT its side effect of recording the name as a referred temp function. Inside a stored view
   * a temp function is visible only if the view captured it.
   */
  private def isTempFunctionVisibleInContext(name: FunctionIdentifier): Boolean =
    AnalysisContext.get.catalogAndNamespace.isEmpty ||
      AnalysisContext.get.referredTempFunctionNames.contains(name.funcName)

  /**
   * Whether a temporary scalar function is visible in the current context. Scalar builtin-ownership
   * probes use this so they agree with `resolveScalarFunctionByIdentifier` on which routine owns a
   * name.
   */
  def isTemporaryScalarFunctionVisible(name: FunctionIdentifier): Boolean =
    isTemporaryScalarFunction(name) && isTempFunctionVisibleInContext(name)

  /**
   * Whether a temporary table function is visible in the current context. Builtin-ownership probes
   * use this to detect that scalar resolution would terminate at this PATH entry with
   * NOT_A_SCALAR_FUNCTION (a table-only match), so the name never reaches `system.builtin`.
   */
  def isTemporaryTableFunctionVisible(name: FunctionIdentifier): Boolean =
    isTemporaryTableFunction(name) && isTempFunctionVisibleInContext(name)

  /**
   * Return whether this function has been registered in the function registry of the current
   * session. If not existed, return false.
   */
  def isRegisteredFunction(name: FunctionIdentifier): Boolean = {
    // Check if the function exists as temp, builtin (3-part key), or persistent.
    if (name.database.isEmpty) {
      val tempIdent = tempFunctionIdentifier(name.funcName)
      val builtinIdent = FunctionRegistry.builtinFunctionIdentifier(name.funcName)

      // Check if temp function exists
      val hasTemp = functionRegistry.functionExists(tempIdent) ||
                     tableFunctionRegistry.functionExists(tempIdent)

      // Check if builtin exists - but ONLY if it's actually a builtin, not a cached persistent
      val hasBuiltin = (FunctionRegistry.functionSet.contains(builtinIdent) &&
                        functionRegistry.functionExists(builtinIdent) &&
                        !disabledTypeBuiltin(name.funcName)) ||
                       (TableFunctionRegistry.functionSet.contains(builtinIdent) &&
                        tableFunctionRegistry.functionExists(builtinIdent))

      hasTemp || hasBuiltin
    } else {
      // Persistent functions are registered with a qualified identifier (catalog set).
      val qualifiedIdent = qualifyIdentifier(name)
      functionRegistry.functionExists(qualifiedIdent) ||
        tableFunctionRegistry.functionExists(qualifiedIdent)
    }
  }

  /**
   * Returns whether it is a persistent function. If not existed, returns false.
   */
  def isPersistentFunction(name: FunctionIdentifier): Boolean = {
    val qualifiedIdent = qualifyIdentifier(name)
    val db = qualifiedIdent.database.get
    val funcName = qualifiedIdent.funcName
    databaseExists(db) && storedFunction(db, funcName)
      .exists(f => !StoredProcedure.isSQLProcedure(f.className))
  }

  /**
   * Returns whether it is a built-in function.
   */
  def isBuiltinFunction(name: String): Boolean = {
    (FunctionRegistry.builtin.functionExists(FunctionIdentifier(name)) &&
      !disabledTypeBuiltin(name)) ||
      TableFunctionRegistry.builtin.functionExists(FunctionIdentifier(name))
  }

  /**
   * Returns whether `system.builtin.<name>` still resolves to Spark's stock built-in, i.e. it has
   * not been replaced by `SparkSessionExtensions.injectFunction`. The session `functionRegistry` is
   * a clone of [[FunctionRegistry.builtin]] that shares each builder by reference, while
   * `injectFunction` installs a fresh builder under the same identifier -- so builder identity
   * tells them apart. Built-in-only syntax handling (e.g. the routed SQL/JSON direct-star
   * rejection) must consult this, since resolution routes to the replacement when present.
   */
  def isStockBuiltinFunction(name: String): Boolean = {
    val ident = FunctionRegistry.builtinFunctionIdentifier(name)
    (functionRegistry.lookupFunctionBuilder(ident),
        FunctionRegistry.builtin.lookupFunctionBuilder(ident)) match {
      case (Some(sessionBuilder), Some(stockBuilder)) => sessionBuilder eq stockBuilder
      case _ => false
    }
  }

  protected[sql] def failFunctionLookup(name: FunctionIdentifier): Nothing = {
    throw new NoSuchFunctionException(
      db = name.database.getOrElse(getCurrentDatabase), func = name.funcName)
  }

  /**
   * Handles view resolution context for temporary functions (both scalar and table-valued).
   * When resolving a view, only returns the result if the function is explicitly referred
   * by that view. Otherwise, tracks the function reference for future view creation.
   *
   * This generic helper works for both scalar functions (FunctionRegistry) and table-valued
   * functions (TableFunctionRegistry) due to the type parameter T.
   *
   * @param name The function name (unqualified)
   * @param result The result to wrap with view context handling
   * @tparam T The result type (ExpressionInfo, Expression, or LogicalPlan)
   * @return The result if visible in current context, None otherwise
   */
  private def handleViewContext[T](name: String, result: Option[T]): Option[T] =
    result.filter { _ =>
      val isResolvingView = AnalysisContext.get.catalogAndNamespace.nonEmpty
      val referredTempFunctionNames = AnalysisContext.get.referredTempFunctionNames

      if (isResolvingView) {
        // When resolving a view, only return a temp function if it's referred by this view.
        referredTempFunctionNames.contains(name)
      } else {
        // We are not resolving a view and the function is a temp one, add it to
        // AnalysisContext so if a view is being created, it can be checked.
        AnalysisContext.get.referredTempFunctionNames.add(name)
        true
      }
    }

  // Records a temp function that resolution builds. See `AnalysisContext.boundTempFunctionNames`.
  private def recordBoundTempFunction[T](name: String, result: Option[T]): Option[T] = {
    if (result.isDefined) AnalysisContext.get.boundTempFunctionNames += name
    result
  }

  /** Resolves the function identifier for the given kind and unqualified name. */
  private def functionIdentifierForKind(
      kind: SessionFunctionKind,
      name: String): FunctionIdentifier =
    kind match {
      case Builtin => FunctionRegistry.builtinFunctionIdentifier(name)
      case Temp => tempFunctionIdentifier(name)
    }

  /** Kind-based lookup for function metadata (used by lookupFunctionWithShadowing). */
  private def lookupFunctionInfo(
      kind: SessionFunctionKind,
      name: String,
      tableFunction: Boolean): Option[ExpressionInfo] =
    lookupFunctionInfoByIdentifier(functionIdentifierForKind(kind, name), tableFunction)

  /** Kind-based resolve for scalar functions (used by resolveBuiltinOrTempFunction). */
  private def resolveScalarFunction(
      kind: SessionFunctionKind,
      name: String,
      arguments: Seq[Expression]): Option[Expression] =
    resolveScalarFunctionByIdentifier(functionIdentifierForKind(kind, name), arguments)

  /** Kind-based resolve for table functions (used by resolveBuiltinOrTempTableFunction). */
  private def resolveTableFunction(
      kind: SessionFunctionKind,
      name: String,
      arguments: Seq[Expression]): Option[LogicalPlan] =
    resolveTableFunctionByIdentifier(functionIdentifierForKind(kind, name), arguments)

  /**
   * Looks up functions by trying each session namespace in resolution order.
   * Uses the kind-based lookup; built-in operators are checked first for scalar functions.
   *
   * @param name The function name (unqualified).
   * @param registry The registry to search (FunctionRegistry or TableFunctionRegistry).
   * @param checkBuiltinOperators Whether to check built-in operators first (scalar functions only).
   * @tparam T The registry's type parameter (Expression for FunctionRegistry,
   *           LogicalPlan for TableFunctionRegistry).
   * @return ExpressionInfo if function found, None otherwise.
   */
  private def lookupFunctionWithShadowing[T](
      name: String,
      registry: FunctionRegistryBase[T],
      checkBuiltinOperators: Boolean): Option[ExpressionInfo] = {

    // Check built-in operators first (only for scalar functions).
    val operatorResult = if (checkBuiltinOperators) {
      FunctionRegistry.builtinOperators.get(name.toLowerCase(Locale.ROOT))
    } else {
      None
    }

    val tableFunction = registry eq tableFunctionRegistry
    operatorResult.orElse {
      sessionFunctionKindsInResolutionOrder.iterator
        .flatMap(kind => lookupFunctionInfo(kind, name, tableFunction))
        .nextOption()
    }
  }

  /**
   * Converts 2- or 3-part system catalog name parts to a FunctionIdentifier.
   * This is the single entry point for system resolution: 2-part (builtin.func, session.func)
   * or 3-part (system.builtin.func, system.session.func).
   */
  private[sql] def identifierFromSystemNameParts(
      nameParts: Seq[String]): Option[FunctionIdentifier] = {
    FunctionResolution.sessionNamespaceKind(nameParts).map {
      case SessionCatalog.Builtin =>
        FunctionRegistry.builtinFunctionIdentifier(nameParts.last)
      case SessionCatalog.Temp =>
        tempFunctionIdentifier(nameParts.last)
    }
  }

  /**
   * Looks up function metadata by identifier in the system catalog.
   * Applies view context for temporary functions.
   */
  def lookupFunctionInfoByIdentifier(
      ident: FunctionIdentifier,
      tableFunction: Boolean): Option[ExpressionInfo] = {
    if (!tableFunction && disabledTypeBuiltin(ident)) return None
    val registry = if (tableFunction) tableFunctionRegistry else functionRegistry
    val result = registry.lookupFunction(ident)
    if (isTempFunctionIdentifier(ident)) {
      synchronized { handleViewContext(ident.funcName, result) }
    } else {
      result
    }
  }

  /**
   * Resolves a scalar function by identifier in the system catalog.
   * Applies view context for temporary functions.
   */
  def resolveScalarFunctionByIdentifier(
      ident: FunctionIdentifier,
      arguments: Seq[Expression]): Option[Expression] = {
    if (!functionRegistry.functionExists(ident) || disabledTypeBuiltin(ident)) {
      None
    } else if (isTempFunctionIdentifier(ident)) {
      synchronized {
        recordBoundTempFunction(ident.funcName, handleViewContext(
          ident.funcName,
          Option(functionRegistry.lookupFunction(ident, arguments))))
      }
    } else {
      Some(functionRegistry.lookupFunction(ident, arguments))
    }
  }

  /**
   * Resolves a table function by identifier in the system catalog.
   * Applies view context for temporary functions.
   */
  def resolveTableFunctionByIdentifier(
      ident: FunctionIdentifier,
      arguments: Seq[Expression]): Option[LogicalPlan] = {
    if (!tableFunctionRegistry.functionExists(ident)) {
      None
    } else if (isTempFunctionIdentifier(ident)) {
      synchronized {
        recordBoundTempFunction(ident.funcName, handleViewContext(
          ident.funcName,
          Option(tableFunctionRegistry.lookupFunction(ident, arguments))))
      }
    } else {
      Some(tableFunctionRegistry.lookupFunction(ident, arguments))
    }
  }

  /**
   * Look up the `ExpressionInfo` of the given function by name.
   * Resolution order follows the configured path (e.g. builtin then session).
   * This only supports scalar functions.
   */
  def lookupBuiltinOrTempFunction(name: String): Option[ExpressionInfo] = {
    lookupFunctionWithShadowing(name, functionRegistry, checkBuiltinOperators = true)
  }

  /**
   * Look up the `ExpressionInfo` of the given function by name.
   * Resolution order follows the configured path (e.g. builtin then session).
   */
  def lookupBuiltinOrTempTableFunction(name: String): Option[ExpressionInfo] = {
    // Intentionally not `synchronized` on this [[SessionCatalog]]: resolution order may call
    // into [[CatalogManager]] (e.g. [[CatalogManager.sqlResolutionPathEntries]] via
    // [[sessionFunctionKindsInResolutionOrder]]), which synchronizes on the manager. The
    // SPARK-56939 fix removed the reverse `CatalogManager -> SessionCatalog` nest from the
    // `USE`-style mutators that previously closed the deadlock cycle; keeping this method
    // un-synchronized preserves the `SessionCatalog -> CatalogManager` direction as the
    // single allowed ordering, so the invariant survives future regressions.
    lookupFunctionWithShadowing(name, tableFunctionRegistry, checkBuiltinOperators = false)
  }

  /**
   * Look up a scalar function by name and resolve it to an Expression.
   * Resolution order follows the configured path (e.g. builtin then session).
   */
  def resolveBuiltinOrTempFunction(name: String, arguments: Seq[Expression]): Option[Expression] =
    sessionFunctionKindsInResolutionOrder.iterator
      .flatMap(kind => resolveScalarFunction(kind, name, arguments))
      .nextOption()

  /**
   * Look up a table function by name and resolve it to a LogicalPlan.
   * Resolution order follows the configured path (e.g. builtin then session);
   * extension functions are stored in the builtin namespace.
   *
   * For unqualified names, use [[resolveBuiltinOrTempTableFunctionRespectingPathOrder]] so that
   * if a scalar function appears before a table function in the path, the caller can throw
   * NOT_A_TABLE_FUNCTION (consistent with scalar context where table-first yields NOT_A_SCALAR).
   */
  def resolveBuiltinOrTempTableFunction(
      name: String,
      arguments: Seq[Expression]): Option[LogicalPlan] =
    sessionFunctionKindsInResolutionOrder.iterator
      .flatMap(kind => resolveTableFunction(kind, name, arguments))
      .nextOption()

  /**
   * Look up a persistent function's ExpressionInfo by name (for DESCRIBE FUNCTION).
   * This only fetches metadata without loading resources or creating builders.
   */
  def lookupPersistentFunction(name: FunctionIdentifier): ExpressionInfo = {
    val qualifiedIdent = qualifyIdentifier(name)
    val cached = functionRegistry.lookupFunction(qualifiedIdent)
      .orElse(tableFunctionRegistry.lookupFunction(qualifiedIdent))
    cached.getOrElse {
      val funcMetadata = fetchCatalogFunction(qualifiedIdent)
      if (funcMetadata.isUserDefinedFunction) {
        UserDefinedFunction.fromCatalogFunction(funcMetadata, parser).toExpressionInfo
      } else {
        makeExprInfoForHiveFunction(funcMetadata)
      }
    }
  }

  /**
   * Load a persistent scalar function by name.
   * Returns V1Function with:
   * - Eager info (from cache or catalog fetch, no resource loading)
   * - Lazy builder (resource loading only on first invoke)
   *
   * This matches V1 behavior where DESCRIBE doesn't load resources.
   */
  def loadPersistentScalarFunction(name: FunctionIdentifier): V1Function = {
    val qualifiedIdent = qualifyIdentifier(name)
    sessionCatalog match {
      case Some(session) => session.loadPersistentScalarFunction(qualifiedIdent)
      case None => loadQualifiedPersistentScalarFunction(qualifiedIdent)
    }
  }

  private def loadQualifiedPersistentScalarFunction(
      qualifiedIdent: FunctionIdentifier): V1Function = {
    // Check cache first (no synchronization needed for reads)
    functionRegistry.lookupFunctionEntry(qualifiedIdent) match {
      case Some((cachedInfo, cachedBuilder)) =>
        V1Function(cachedInfo, cachedBuilder)

      case None =>
        // Fetch metadata eagerly (no resource loading yet)
        val funcMetadata = fetchCatalogFunction(qualifiedIdent)
        val info = if (funcMetadata.isUserDefinedFunction) {
          UserDefinedFunction.fromCatalogFunction(funcMetadata, parser).toExpressionInfo
        } else {
          makeExprInfoForHiveFunction(funcMetadata)
        }

        // Builder factory - loads resources only on first invoke()
        val builderFactory: () => FunctionBuilder = () => synchronized {
          // Re-check cache (another thread may have loaded it)
          functionRegistry.lookupFunctionBuilder(qualifiedIdent).getOrElse {
            if (funcMetadata.isUserDefinedFunction) {
              val udf = UserDefinedFunction.fromCatalogFunction(funcMetadata, parser)
              registerUserDefinedFunction[Expression](
                udf,
                overrideIfExists = false,
                functionRegistry,
                makeUserDefinedScalarFuncBuilder(udf))
            } else {
              loadFunctionResources(funcMetadata.resources)
              registerFunction(funcMetadata, overrideIfExists = false)
            }
            functionRegistry.lookupFunctionBuilder(qualifiedIdent).get
          }
        }

        V1Function(info, builderFactory)
    }
  }

  /**
   * Look up a persistent table function by name and resolves it to a LogicalPlan.
   */
  def resolvePersistentTableFunction(
      name: FunctionIdentifier,
      arguments: Seq[Expression]): LogicalPlan = sessionCatalog match {
    case Some(session) =>
      session.resolvePersistentTableFunction(qualifyIdentifier(name), arguments)
    case None => resolveOwnPersistentTableFunction(name, arguments)
  }

  private def resolveOwnPersistentTableFunction(
      name: FunctionIdentifier,
      arguments: Seq[Expression]): LogicalPlan = synchronized {
    val qualifiedIdent = qualifyIdentifier(name)
    if (tableFunctionRegistry.functionExists(qualifiedIdent)) {
      tableFunctionRegistry.lookupFunction(qualifiedIdent, arguments)
    } else {
      // Load from catalog
      val funcMetadata = fetchCatalogFunction(qualifiedIdent)
      if (!funcMetadata.isUserDefinedFunction) {
        // Hive table functions are not supported
        failFunctionLookup(qualifiedIdent)
      }
      val udf = UserDefinedFunction.fromCatalogFunction(funcMetadata, parser)
      registerUserDefinedFunction[LogicalPlan](
        udf,
        overrideIfExists = false,
        tableFunctionRegistry,
        makeUserDefinedTableFuncBuilder(udf))
      tableFunctionRegistry.lookupFunction(qualifiedIdent, arguments)
    }
  }

  /**
   * Fetch a catalog function from the external catalog.
   */
  private def fetchCatalogFunction(qualifiedIdent: FunctionIdentifier): CatalogFunction = {
    val db = qualifiedIdent.database.get
    val funcName = qualifiedIdent.funcName
    requireDbExists(db)
    try {
      // Please note that qualifiedIdent is provided by the user. However,
      // CatalogFunction.identifier is returned by the underlying catalog.
      // So, it is possible that qualifiedIdent is not exactly the same as
      // catalogFunction.identifier (difference is on case-sensitivity).
      // At here, we preserve the input from the user.
      val function = externalCatalog.getFunction(db, funcName)
      if (StoredProcedure.isSQLProcedure(function.className)) {
        failFunctionLookup(qualifiedIdent)
      }
      function.copy(identifier = qualifiedIdent)
    } catch {
      case _: NoSuchPermanentFunctionException | _: NoSuchFunctionException =>
        failFunctionLookup(qualifiedIdent)
    }
  }

  /**
   * Look up the [[ExpressionInfo]] associated with the specified function, assuming it exists.
   */
  def lookupFunctionInfo(name: FunctionIdentifier): ExpressionInfo = {
    // Intentionally not `synchronized` on this [[SessionCatalog]] (see
    // [[lookupBuiltinOrTempTableFunction]]): unqualified builtin/temp resolution uses
    // [[sessionFunctionKindsInResolutionOrder]] / [[CatalogManager]], and SPARK-56939
    // requires this catalog's intrinsic lock to NEVER be held when reaching into
    // [[CatalogManager]] from a function-resolution path.
    if (name.database.isEmpty) {
      lookupBuiltinOrTempFunction(name.funcName)
        .orElse(lookupBuiltinOrTempTableFunction(name.funcName))
        .getOrElse(lookupPersistentFunction(name))
    } else {
      lookupPersistentFunction(name)
    }
  }

  // The actual function lookup logic looks up temp/built-in function first, then persistent
  // function from either v1 or v2 catalog. This method only look up v1 catalog.
  def lookupFunction(name: FunctionIdentifier, children: Seq[Expression]): Expression = {
    if (name.database.isEmpty) {
      resolveBuiltinOrTempFunction(name.funcName, children)
        .getOrElse {
          val function = try {
            loadPersistentScalarFunction(name)
          } catch {
            case e: NoSuchFunctionException if disabledTypeBuiltin(name.funcName) &&
                sessionFunctionKindsInResolutionOrder.contains(Builtin) =>
              checkTypeBuiltinEnabled(name.funcName)
              throw e
          }
          function.invoke(children)
        }
    } else {
      loadPersistentScalarFunction(name).invoke(children)
    }
  }

  def lookupTableFunction(name: FunctionIdentifier, children: Seq[Expression]): LogicalPlan = {
    if (name.database.isEmpty) {
      resolveBuiltinOrTempTableFunction(name.funcName, children)
        .getOrElse(resolvePersistentTableFunction(name, children))
    } else {
      resolvePersistentTableFunction(name, children)
    }
  }

  /**
   * Lists all built-in and temporary functions matching the given pattern.
   * All system catalog functions (builtin and temp) are 3-part identifiers with
   * catalog = system. The pattern is matched against funcName for backward compatibility.
   */
  private def listBuiltinAndTempFunctions(pattern: String): Seq[FunctionIdentifier] = {
    // An extension can register a table function under the identifier of the disabled builtin.
    val scalarFunctions = functionRegistry.listFunction().filterNot(disabledTypeBuiltin(_))
    val functions = (scalarFunctions ++ tableFunctionRegistry.listFunction())
      .filter(_.catalog.exists(_.equalsIgnoreCase(CatalogManager.SYSTEM_CATALOG_NAME)))
    val matched = StringUtils.filterPattern(functions.map(_.funcName), pattern).toSet
    functions.filter(f => matched.contains(f.funcName))
  }

  /**
   * List all functions in the specified database, including temporary functions. This
   * returns the function identifier and the scope in which it was defined (system or user
   * defined).
   */
  def listFunctions(db: String): Seq[(FunctionIdentifier, String)] = listFunctions(db, "*")

  /**
   * List all matching functions in the specified database, including temporary functions. This
   * returns the function identifier and the scope in which it was defined (system or user
   * defined).
   */
  def listFunctions(db: String, pattern: String): Seq[(FunctionIdentifier, String)] = {
    listFunctions(db, pattern, includePersistent = true)
  }

  /**
   * Like `listFunctions(db, pattern)`, but with `includePersistent = false` the functions stored
   * in the external catalog are not read. The database is still checked. This
   * serves the listings that keep only built-in functions, which would discard the stored ones.
   */
  def listFunctions(
      db: String,
      pattern: String,
      includePersistent: Boolean): Seq[(FunctionIdentifier, String)] = {
    val dbName = format(db)
    requireDbExists(dbName)
    val dbFunctions = if (includePersistent) {
      externalCatalog.listFunctionsWithClass(dbName, pattern)
        .collect { case (name, className) if !StoredProcedure.isSQLProcedure(className) =>
          FunctionIdentifier(name, Some(dbName))
        }
    } else {
      Seq.empty
    }
    val loadedFunctions = listBuiltinAndTempFunctions(pattern)
    val functions = dbFunctions ++ loadedFunctions
    // The session catalog caches some persistent functions in the FunctionRegistry
    // so there can be duplicates. Return 1-part identifiers for SYSTEM (builtin) and
    // for temp (user-defined but session-scoped) to preserve backward compatibility.
    // Temp functions are tagged "USER" since they are user-defined, not system-builtin.
    functions.map {
      case f if FunctionRegistry.functionSet.contains(f) =>
        (FunctionIdentifier(f.funcName), "SYSTEM")
      case f if TableFunctionRegistry.functionSet.contains(f) =>
        (FunctionIdentifier(f.funcName), "SYSTEM")
      case f if isTempFunctionIdentifier(f) =>
        (FunctionIdentifier(f.funcName), "USER")
      case f if f.database.isDefined => (qualifyIdentifier(f), "USER")
      case f => (f, "USER")
    }.distinct
  }

  /**
   * List all temporary functions.
   */
  def listTemporaryFunctions(): Seq[FunctionIdentifier] = {
    (functionRegistry.listFunction() ++ tableFunctionRegistry.listFunction())
      .filter(isTempFunctionIdentifier)
      // Strip the session namespace database qualifier
      .map(ident => FunctionIdentifier(ident.funcName))
  }

  // -----------------
  // | Other methods |
  // -----------------

  /**
   * Drop all existing databases (except "default"), tables, partitions and functions,
   * and set the current database to "default".
   *
   * This is mainly used for tests.
   */
  def reset(): Unit = synchronized {
    setCurrentDatabase(DEFAULT_DATABASE)
    externalCatalog.setCurrentDatabase(DEFAULT_DATABASE)
    listDatabases().filter(_ != DEFAULT_DATABASE).foreach { db =>
      dropDatabase(db, ignoreIfNotExists = false, cascade = true)
    }
    listTables(DEFAULT_DATABASE).foreach { table =>
      dropTable(table, ignoreIfNotExists = false, purge = false)
    }
    // Temp functions are dropped below, we only need to drop permanent functions here.
    externalCatalog.listFunctionsWithClass(DEFAULT_DATABASE, "*").foreach { case (f, className) =>
      val ident = FunctionIdentifier(f, Some(DEFAULT_DATABASE))
      if (StoredProcedure.isSQLProcedure(className)) {
        dropProcedure(ident, ignoreIfNotExists = false)
      } else {
        dropFunction(ident, ignoreIfNotExists = false)
      }
    }
    clearTempTables()
    globalTempViewManager.clear()
    functionRegistry.clear()
    tableFunctionRegistry.clear()
    tableRelationCache.invalidateAll()
    // restore built-in functions
    FunctionRegistry.builtin.listFunction().foreach { f =>
      val expressionInfo = FunctionRegistry.builtin.lookupFunction(f)
      val functionBuilder = FunctionRegistry.builtin.lookupFunctionBuilder(f)
      require(expressionInfo.isDefined, s"built-in function '$f' is missing expression info")
      require(functionBuilder.isDefined, s"built-in function '$f' is missing function builder")
      functionRegistry.registerFunction(f, expressionInfo.get, functionBuilder.get)
    }
    // restore built-in table functions
    TableFunctionRegistry.builtin.listFunction().foreach { f =>
      val expressionInfo = TableFunctionRegistry.builtin.lookupFunction(f)
      val functionBuilder = TableFunctionRegistry.builtin.lookupFunctionBuilder(f)
      require(expressionInfo.isDefined, s"built-in function '$f' is missing expression info")
      require(functionBuilder.isDefined, s"built-in function '$f' is missing function builder")
      tableFunctionRegistry.registerFunction(f, expressionInfo.get, functionBuilder.get)
    }
  }

  /**
   * Copy the current state of the catalog to another catalog.
   *
   * This function is synchronized on this [[SessionCatalog]] (the source) to make sure the copied
   * state is consistent. The target [[SessionCatalog]] is not synchronized, and should not be
   * because the target [[SessionCatalog]] should not be published at this point. The caller must
   * synchronize on the target if this assumption does not hold.
   */
  private[sql] def copyStateTo(target: SessionCatalog): Unit = synchronized {
    target.currentDb = currentDb
    // copy over temporary views
    tempViews.foreach(kv => target.tempViews.put(kv._1, kv._2))
  }

  /**
   * Validate the new location before renaming a managed table, which should be non-existent.
   */
  private def validateNewLocationOfRename(
      oldName: TableIdentifier,
      newName: TableIdentifier): Unit = {
    requireTableExists(oldName)
    requireTableNotExists(newName)
    val oldTable = getTableMetadata(oldName)
    if (oldTable.tableType == CatalogTableType.MANAGED) {
      assert(oldName.database.nonEmpty,
        "Table identifier " + oldName.quotedString + " is missing database name. " +
        "Managed tables must have a database defined.")
      val databaseLocation =
        externalCatalog.getDatabase(oldName.database.get).locationUri
      val newTableLocation = new Path(new Path(databaseLocation), format(newName.table))
      val fs = newTableLocation.getFileSystem(hadoopConf)
      if (fs.exists(newTableLocation)) {
        throw QueryExecutionErrors.locationAlreadyExists(newName, newTableLocation)
      }
    }
  }
}
