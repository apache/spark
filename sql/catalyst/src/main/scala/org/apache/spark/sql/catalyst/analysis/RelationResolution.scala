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

import scala.collection.mutable

import org.apache.spark.SparkException
import org.apache.spark.internal.Logging
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.catalog.{
  CatalogTable,
  TemporaryViewRelation,
  UnresolvedCatalogRelation
}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan, SubqueryAlias}
import org.apache.spark.sql.catalyst.streaming.StreamingRelationV2
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.connector.catalog.{
  CatalogManager,
  CatalogPlugin,
  CatalogV2Util,
  ChangelogContext,
  DelegatingTable,
  Identifier,
  LookupCatalog,
  Relation,
  RelationCatalog,
  Table,
  TableCatalog,
  V1Table,
  V1View,
  V2TableWithV1Fallback,
  View,
  ViewCatalog
}
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
import org.apache.spark.sql.errors.{DataTypeErrorsBase, QueryCompilationErrors}
import org.apache.spark.sql.execution.datasources.v2.{ChangelogTable, DataSourceV2Relation}
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util.ArrayImplicits._

class RelationResolution(
    override val catalogManager: CatalogManager,
    sharedRelationCache: RelationCache)
    extends DataTypeErrorsBase
    with Logging
    with LookupCatalog
    with SQLConfHelper {

  val v1SessionCatalog = catalogManager.v1SessionCatalog

  private def relationCache = AnalysisContext.get.relationCache
  private def tableCache = AnalysisContext.get.tableCache
  private def tableTypingCache = AnalysisContext.get.tableTypingCache
  private def plainStringPins = AnalysisContext.get.plainStringPins
  private def v2ViewCache = AnalysisContext.get.v2ViewCache
  private def changelogCache = AnalysisContext.get.changelogCache

  /**
   * If we are resolving database objects (relations, functions, etc.) inside views, we may need to
   * expand single or multi-part identifiers with the current catalog and namespace of when the
   * view was created.
   */
  def expandIdentifier(nameParts: Seq[String]): Seq[String] = {
    if (!isResolvingView || isReferredTempViewName(nameParts)) {
      return nameParts
    }

    if (nameParts.length == 1) {
      AnalysisContext.get.catalogAndNamespace :+ nameParts.head
    } else if (catalogManager.isCatalogRegistered(nameParts.head)) {
      nameParts
    } else {
      AnalysisContext.get.catalogAndNamespace.head +: nameParts
    }
  }

  /**
   * Lookup temporary view by `identifier`. Returns `None` if the view wasn't found.
   * For session-qualified names (session.v or system.session.v), normalizes to the view name
   * before lookup so that SessionCatalog is queried for local temp view only.
   */
  def lookupTempView(identifier: Seq[String]): Option[TemporaryViewRelation] = {
    // We are resolving a view and this name is not a temp view when that view was created. We
    // return None earlier here.
    if (isResolvingView && !isReferredTempViewName(identifier)) {
      return None
    }

    val lookupIdentifier = if (CatalogManager.isSessionQualifiedViewName(identifier)) {
      normalizeSessionQualifiedViewIdentifier(identifier)
    } else {
      identifier
    }
    v1SessionCatalog.getRawLocalOrGlobalTempView(lookupIdentifier)
  }

  /**
   * For session-qualified view names (session.v or system.session.v), returns Seq(v).
   * Call only when [[CatalogManager.isSessionQualifiedViewName]] is true.
   */
  private def normalizeSessionQualifiedViewIdentifier(nameParts: Seq[String]): Seq[String] = {
    Seq(nameParts.last)
  }

  /**
   * Resolves DDL and miscellaneous command targets to [[ResolvedTable]], [[ResolvedTempView]] or
   * [[ResolvedPersistentView]], without expanding view definitions. Temporary views are looked up
   * before persistent catalog objects.
   *
   * When `viewOnly=true`, non-session catalogs that do not implement [[ViewCatalog]] are
   * rejected with MISSING_CATALOG_ABILITY.VIEWS. [[UnresolvedView]] callers reject non-view results
   * downstream via `expectViewNotTableError`.
   *
   * Persistent catalog lookup order:
   *   1. If the catalog is a [[RelationCatalog]], [[RelationCatalog.loadRelation]] is called
   *      once. A returned [[View]] is interpreted as a view; a [[Table]] is a table.
   *      [[NoSuchTableException]] means neither exists.
   *   2. Otherwise, [[TableCatalog.loadTable]] is tried (when implemented), then
   *      [[ViewCatalog.loadView]] as the fallback view-resolution path (when implemented).
   *      For the session catalog, a view-like [[V1Table]] from `loadTable` resolves to a
   *      [[ResolvedPersistentView]] over a [[V1View]].
   *      Catalogs without table support skip table lookup so MISSING_CATALOG_ABILITY.TABLES
   *      does not mask the view-resolution path.
   */
  def lookupTableOrView(
      identifier: Seq[String],
      viewOnly: Boolean = false): Option[LogicalPlan] = {
    lookupTempView(identifier).map { tempView =>
      ResolvedTempView(identifier.asIdentifier, tempView.tableMeta)
    }.orElse {
      expandIdentifier(identifier) match {
        case CatalogAndIdentifier(catalog, ident) =>
          if (viewOnly && !CatalogV2Util.isSessionCatalog(catalog) &&
              !catalog.isInstanceOf[ViewCatalog]) {
            throw QueryCompilationErrors.missingCatalogViewsAbilityError(catalog)
          }
          catalog match {
            case mc: RelationCatalog =>
              try {
                Some(mc.loadRelation(ident) match {
                  case v: View =>
                    ResolvedPersistentView(catalog, ident, v)
                  case table: Table =>
                    ResolvedTable.create(catalog.asTableCatalog, ident, table)
                  case other => throw SparkException.internalError(
                    s"Catalog ${catalog.name} returned an unexpected relation type for " +
                      s"$ident: ${other.getClass.getName}. Expected a Table or a View.")
                })
              } catch {
                case _: NoSuchTableException => None
              }
            case _ =>
              val tableResolved: Option[LogicalPlan] = if (
                CatalogV2Util.isSessionCatalog(catalog) || catalog.isInstanceOf[TableCatalog]
              ) {
                CatalogV2Util.loadTable(catalog, ident).map {
                  case v1Table: V1Table if CatalogV2Util.isSessionCatalog(catalog) &&
                    v1Table.v1Table.isViewLike =>
                    val v1Ident = v1Table.catalogTable.identifier
                    val v2Ident = Identifier.of(v1Ident.database.toArray, v1Ident.identifier)
                    ResolvedPersistentView(
                      catalog, v2Ident, new V1View(v1Table.catalogTable))
                  case table =>
                    ResolvedTable.create(catalog.asTableCatalog, ident, table)
                }
              } else {
                None
              }
              tableResolved.orElse {
                catalog match {
                  case vc: ViewCatalog =>
                    try {
                      Some(ResolvedPersistentView(catalog, ident, vc.loadView(ident)))
                    } catch {
                      case _: NoSuchViewException => None
                    }
                  case _ => None
                }
              }
          }
        case _ => None
      }
    }
  }

  /**
   * Scope in the relation resolution search path. Used to interpret
   * [[CatalogManager.sqlResolutionPathEntries]] when resolving unqualified table/view names.
   */
  private sealed trait RelationResolutionStep
  private case object SessionScopeStep extends RelationResolutionStep
  private case class PersistentCatalogStep(catalogAndNamespace: Seq[String])
      extends RelationResolutionStep

  /**
   * Path entries for unqualified relation resolution.
   *
   * Inside a view or SQL function, [[AnalysisContext.resolutionPathEntries]] uses the
   * persisted frozen path from metadata when available.
   * When PATH is disabled, legacy resolution rules apply.
   */
  private def relationResolutionEntries: Seq[Seq[String]] = {
    catalogManager.resolutionPathEntriesForAnalysis(
      AnalysisContext.get.resolutionPathEntries,
      AnalysisContext.get.catalogAndNamespace)
  }

  /**
   * Ordered resolution steps for unqualified relation names. Each persistent path entry is kept
   * with its catalog/namespace so lookup qualifies the object name under that entry (not only
   * under the session's current namespace).
   */
  private def relationResolutionSteps: Seq[RelationResolutionStep] = {
    relationResolutionEntries.flatMap {
      case p if CatalogManager.isSystemSessionPathEntry(p) => Some(SessionScopeStep)
      case Seq("system", "builtin") => None
      case entry => Some(PersistentCatalogStep(entry))
    }
  }

  /**
   * Resolution search path formatted for TABLE_OR_VIEW_NOT_FOUND error messages.
   * Same order as [[relationResolutionSteps]]; each entry is quoted (e.g. "`system`.`session`").
   */
  def resolutionSearchPathForError: Seq[String] = {
    relationResolutionEntries.map(toSQLId)
  }

  /**
   * Resolve relation `u` to v1 relation if it's a v1 table from the session catalog, or to v2
   * relation. This is for resolving DML commands and SELECT queries.
   */
  def resolveRelation(
      u: UnresolvedRelation,
      timeTravelSpec: Option[TimeTravelSpec] = None): Option[LogicalPlan] = {
    if (u.getTagValue(SuppliedRelationRegistry.CATALOG_TARGET_TAG).isDefined) {
      // A catalog-only command target is never replaced by a supplied relation.
      SuppliedRelationRegistry.create(Nil).runWith {
        resolveAnyRelation(u, timeTravelSpec)
      }
    } else {
      resolveAnyRelation(u, timeTravelSpec)
    }
  }

  private def resolveAnyRelation(
      u: UnresolvedRelation,
      timeTravelSpec: Option[TimeTravelSpec]): Option[LogicalPlan] = {
    val isWriteTarget = u.isWriteTarget
    val hasTimeTravelWriteOptions =
      isWriteTarget && CatalogV2Util.containsTimeTravelOptions(u.options)
    val timeTravelSpecFromOptions = if (hasTimeTravelWriteOptions) {
      // Time travel applies to reads only. Defer the option check until the identifier is resolved
      // so every write API reports the same qualified relation ID, without parsing the options as
      // a read time-travel specification first.
      None
    } else {
      TimeTravelSpec.fromOptions(
        u.options,
        conf.getConf(SQLConf.TIME_TRAVEL_TIMESTAMP_KEY),
        conf.getConf(SQLConf.TIME_TRAVEL_VERSION_KEY),
        conf.sessionLocalTimeZone)
    }
    if (timeTravelSpec.nonEmpty && timeTravelSpecFromOptions.nonEmpty) {
      throw new AnalysisException("MULTIPLE_TIME_TRAVEL_SPEC", Map.empty[String, String])
    }
    val finalTimeTravelSpec = timeTravelSpec.orElse(timeTravelSpecFromOptions)
    val isTimeTravel = finalTimeTravelSpec.isDefined || hasTimeTravelWriteOptions
    val identifier = u.multipartIdentifier

    // system.session.v (3 parts): overlay, then local temp view by name.
    if (CatalogManager.isFullyQualifiedSystemSessionViewName(identifier)) {
      val normalized = normalizeSessionQualifiedViewIdentifier(identifier)
      return lookupSuppliedTempView(
        SuppliedRelationRegistry.sessionIdentity(identifier.last),
        normalized,
        u.isStreaming,
        isTimeTravel
      ).orElse(resolveTempView(normalized, u.isStreaming, isTimeTravel))
    }

    // Two-part session.v: local temp view `v`, or persistent relation `v` in schema `session`.
    // Order follows [[SQLConf.prioritizeSystemCatalog]] (inverse of `PERSISTENT_CATALOG_FIRST`).
    if (identifier.length == 2 &&
        identifier.head.equalsIgnoreCase(CatalogManager.SESSION_NAMESPACE)) {
      val viewNameOnly = Seq(identifier.last)
      val tempSession = () =>
        lookupSuppliedTempView(
          SuppliedRelationRegistry.sessionIdentity(identifier.last),
          viewNameOnly,
          u.isStreaming,
          isTimeTravel
        ).orElse(resolveTempView(viewNameOnly, u.isStreaming, isTimeTravel))
      val persistentSessionDb = () =>
        tryResolvePersistent(u, identifier, finalTimeTravelSpec)
      return if (conf.prioritizeSystemCatalog) {
        tempSession().orElse(persistentSessionDb())
      } else {
        persistentSessionDb().orElse(tempSession())
      }
    }

    // Multi-part (but not session-qualified): overlay and temp view (e.g. global_temp.tbl1),
    // then persistent.
    if (identifier.length > 1) {
      val globalOverlay =
        if (identifier.length == 2 && v1SessionCatalog.isGlobalTempViewDB(identifier.head)) {
          lookupSuppliedTempView(
            SuppliedRelationRegistry.canonicalize(catalogManager, identifier),
            identifier,
            u.isStreaming,
            isTimeTravel)
        } else {
          None
        }
      return globalOverlay
        .orElse(resolveTempView(identifier, u.isStreaming, isTimeTravel))
        .orElse(tryResolvePersistent(u, identifier, finalTimeTravelSpec))
    }

    // 1-part name: try each step in [[relationResolutionSteps]] order (from
    // [[CatalogManager.sqlResolutionPathEntries]]).
    val steps = relationResolutionSteps
    for (step <- steps) {
      val result = step match {
        case SessionScopeStep =>
          lookupSuppliedTempView(
            SuppliedRelationRegistry.sessionIdentity(identifier.head),
            identifier,
            u.isStreaming,
            isTimeTravel
          ).orElse(resolveTempView(identifier, u.isStreaming, isTimeTravel))
        case PersistentCatalogStep(prefix) =>
          tryResolvePersistent(u, prefix ++ identifier, finalTimeTravelSpec)
      }
      if (result.isDefined) return result
    }
    None
  }

  /**
   * The schema-only stand-in for the supplied relation of `identity`, if one is supplied. The
   * stand-in eclipses the real object of that identity for this analysis. Each lookup site passes
   * its identity by name, and the registry is read before the identity is built, so a call with no
   * supplied relations costs one thread-local read here. The hooks stay in the lookup steps because
   * supplied objects are statement-scoped thread-local state read where names are resolved;
   * carrying them through the analyzer instead would hand that state between components, where
   * losing it would silently drop the stand-ins.
   */
  private def lookupSuppliedRelation(
      identity: => Seq[String])(checkMode: => Unit): Option[LogicalPlan] = {
    if (SuppliedRelationRegistry.get().isEmpty) return None
    val name = identity
    SuppliedRelationRegistry.lookup(name, conf.resolver).map { relation =>
      checkMode
      val schema = relation.schema.getOrElse {
        throw QueryCompilationErrors.dataSchemaNotSpecifiedError(toSQLId(name))
      }
      val local = LocalRelation(schema)
      local.setTagValue(SuppliedRelationRegistry.IDENTITY_TAG, name)
      SubqueryAlias(name, local)
    }
  }

  /**
   * The stand-in for a supplied temp view identity, if one is supplied. The stand-in is a batch
   * relation with no versions, so a streaming or time-travel read of it fails with the error the
   * view lookup it eclipses raises for a non-streaming view or for time travel, and `identifier`
   * names the relation in that error as the view lookup does.
   */
  private def lookupSuppliedTempView(
      identity: => Seq[String],
      identifier: Seq[String],
      isStreaming: Boolean,
      isTimeTravel: Boolean): Option[LogicalPlan] = {
    lookupSuppliedRelation(identity) {
      if (isStreaming) {
        throw QueryCompilationErrors.readNonStreamingTempViewError(identifier)
      }
      if (isTimeTravel) {
        throw QueryCompilationErrors.timeTravelUnsupportedError(toSQLId(identifier))
      }
    }
  }

  /**
   * Checks a read or write that resolves to a supplied persistent stand-in. The stand-in is a
   * batch schema-only relation, with no versions and no streaming source, so a streaming read or
   * a time-travel read of it fails. A write target keeps the time-travel checks of the persistent
   * lookup it eclipses.
   */
  private def checkSuppliedPersistentRead(
      u: UnresolvedRelation,
      catalog: CatalogPlugin,
      ident: Identifier,
      finalTimeTravelSpec: Option[TimeTravelSpec]): Unit = {
    if (u.isStreaming) {
      throw QueryCompilationErrors.unsupportedTableOperationError(
        catalog, ident, "either micro-batch or continuous scan")
    }
    if (u.options.containsKey(UnresolvedRelation.REQUIRED_WRITE_PRIVILEGES)) {
      rejectTimeTravelForWrite(u, catalog, ident, finalTimeTravelSpec)
    } else if (finalTimeTravelSpec.nonEmpty) {
      throw QueryCompilationErrors.timeTravelUnsupportedError(
        toSQLId(ident.toQualifiedNameParts(catalog)))
    }
  }

  /**
   * Try to resolve the identifier as a persistent table/view (current catalog/namespace).
   */
  private def tryResolvePersistent(
      u: UnresolvedRelation,
      identifier: Seq[String],
      finalTimeTravelSpec: Option[TimeTravelSpec]): Option[LogicalPlan] = {
    expandIdentifier(identifier) match {
      case CatalogAndIdentifier(catalog, ident) =>
        val supplied = lookupSuppliedRelation(ident.toQualifiedNameParts(catalog)) {
          checkSuppliedPersistentRead(u, catalog, ident, finalTimeTravelSpec)
        }
        if (supplied.isDefined) return supplied
        val planId = u.getTagValue(LogicalPlan.PLAN_ID_TAG)
        val writePrivileges = u.options.get(UnresolvedRelation.REQUIRED_WRITE_PRIVILEGES)
        val finalOptions = u.clearWritePrivileges.options
        rejectTimeTravelForWrite(u, catalog, ident, finalTimeTravelSpec)
        val key = toCacheKey(catalog, ident, finalTimeTravelSpec, finalOptions)
        val relationKey = typedRelationCacheKey(key)
        lazy val tableKey = toTableCacheKey(catalog, ident, finalTimeTravelSpec, finalOptions)
        // A reference that requires write privileges is never served from the per-query relation
        // cache. The catalog authorizes the write during the uncached `loadTable` below, and a
        // cache hit would skip that call entirely. The hit happens whenever the write target is
        // also read in the same statement -- the target is resolved after its query (see
        // `ResolveRelations`), so it finds the relation the query already put in the cache, e.g.
        // for `INSERT INTO t SELECT * FROM t`.
        //
        // The cache key includes the options, so a hit means the options already match and each
        // reference's own bag is honored without re-applying it here.
        //
        // A v2 view loaded for a batch read keeps its raw CatalogTable in `v2ViewCache` so a later
        // reference resolving under other first-class CHAR/VARCHAR settings or another value of
        // `spark.sql.legacy.keepCharVarcharTypesInV2Views` gets its own typing without reloading
        // the view from its catalog. A streaming reference to a view without CHAR/VARCHAR columns
        // does not use the entry: it finds the view in the relation cache or loads it.
        val cached = if (writePrivileges == null) {
          v2ViewCache.get(key).filter(e => e.hasCharVarchar || !u.isStreaming).map { entry =>
            if (u.isStreaming) {
              createDataSourceV1Scan(ident, entry.rawView, finalOptions, isStreaming = true)
            } else {
              entry.getOrElseUpdate(
                conf.getConf(SQLConf.LEGACY_KEEP_CHAR_VARCHAR_TYPES_IN_V2_VIEWS),
                conf.charVarcharFirstClassTypes) {
                val schema = typeV2ViewSchema(entry.rawView.schema)
                val typed =
                  if (schema eq entry.rawView.schema) entry.rawView
                  else entry.rawView.copy(schema = schema)
                createDataSourceV1Scan(ident, typed, finalOptions, isStreaming = false)
              }
            }
          }.orElse(relationCache.get(relationKey))
        } else {
          None
        }
        cached
          .map(adaptCachedRelation(_, planId, recordedColumnTypes(catalog, ident, tableKey)))
          .orElse {
            val pinned = if (writePrivileges == null && catalog.isInstanceOf[TableCatalog]) {
              tableCache.get(tableKey).map(typedPinnedTable(catalog, tableKey, _))
            } else {
              None
            }
            val pinnedTable = pinned.map(_.table)

            // When this lookup through a `RelationCatalog` has no table-state options, time travel,
            // or write privileges, the single-RPC `loadRelation` answers both "is there a table?"
            // and "is there a view?" in one call. Table-state options, time travel, and write
            // privileges apply to tables only, so for those the lookup falls through to the
            // table-only `loadTable` path below. A state-aware table miss can still fall back to
            // `loadView`;
            // time-travel and write-privilege loads cannot.
            //
            // Skip the table-side lookup entirely for view-only catalogs (no `TableCatalog`
            // mixin): `CatalogV2Util.loadTableWithStateOptions` would call `asTableCatalog` and
            // throw MISSING_CATALOG_ABILITY.TABLES, masking the legitimate view-resolution path.
            val relation: Option[Relation] = pinnedTable.orElse {
              catalog match {
                case mc: RelationCatalog
                    if tableKey.stateOptions.isEmpty &&
                      finalTimeTravelSpec.isEmpty && writePrivileges == null =>
                  try {
                    Some(mc.loadRelation(ident))
                  } catch {
                    case _: NoSuchTableException => None
                  }
                case _ =>
                  val tableSide: Option[Table] = if (
                    CatalogV2Util.isSessionCatalog(catalog) || catalog.isInstanceOf[TableCatalog]
                  ) {
                    CatalogV2Util.loadTableWithStateOptions(
                      catalog,
                      ident,
                      tableKey.stateOptions,
                      finalTimeTravelSpec,
                      Option(writePrivileges))
                  } else {
                    None
                  }
                  // Fallback to ViewCatalog for catalogs that host views but where loadTable
                  // returned None (or was skipped because there's no TableCatalog mixin).
                  // Time-travel / write privileges only apply to tables, not views, so the
                  // fallback only fires when both are absent.
                  tableSide.orElse {
                    if (finalTimeTravelSpec.isEmpty && writePrivileges == null) {
                      catalog match {
                        case vc: ViewCatalog =>
                          try {
                            Some(vc.loadView(ident))
                          } catch {
                            case _: NoSuchViewException => None
                          }
                        case _ => None
                      }
                    } else {
                      None
                    }
                  }
              }
            }
            // `table` is `relation` filtered to tables only -- used for cache lookup since
            // we don't share-cache views.
            val table: Option[Table] = relation.collect { case t: Table => t }

            // Reuse a cached relation only when its table identity and state options match. The
            // returned relation still carries this read's complete option map.
            val sharedRelationCacheMatch = for {
              t <- table
              if pinnedTable.isEmpty && finalTimeTravelSpec.isEmpty &&
                writePrivileges == null && !u.isStreaming
              cached <- lookupSharedRelationCache(catalog, ident, t, tableKey.stateOptions)
            } yield {
              val updatedRelation = cached.copy(options = finalOptions)
              updatedRelation.copyTagsFrom(cached)
              // The entry may type CHAR/VARCHAR otherwise than this read. The read keeps the
              // cached table, with the column types of `t`, loaded under the configs of this read.
              val typedRelation = DataSourceV2Relation.newInstanceForRead(updatedRelation, Some(t))
              typedRelation.copyTagsFrom(cached)
              val nameParts = ident.toQualifiedNameParts(catalog)
              val aliasedRelation = SubqueryAlias(nameParts, typedRelation)
              pinCachedTable(tableKey, cached.table, t)
              relationCache.update(relationKey, aliasedRelation)
              // This reference takes the column types of `t` too, as the later references that
              // find the relation stored here do: a read in the scan builds it from the table.
              adaptCachedRelation(aliasedRelation, planId, _ => Some(t))
            }

            sharedRelationCacheMatch.orElse {
              val loaded = createRelation(
                catalog,
                ident,
                relation,
                finalOptions,
                u.isStreaming,
                finalTimeTravelSpec,
                key,
                pinned.flatMap(_.columnTypes))
              // A write target skips cache lookup above so authorization always runs, but its
              // freshly loaded Table is still published for subsequent reads, matching the
              // relation cache behavior below.
              if (pinnedTable.isEmpty) {
                table.foreach(pinTable(tableKey, _))
              }
              loaded.foreach(relationCache.update(relationKey, _))
              loaded.map(cloneWithPlanId(_, planId))
            }
          }
      case _ => None
    }
  }

  /**
   * Rejects time travel on a write target of `ident`. Time travel applies to reads only, so an
   * explicit time-travel option or specification on a write target fails with a user-facing error.
   */
  private def rejectTimeTravelForWrite(
      u: UnresolvedRelation,
      catalog: CatalogPlugin,
      ident: Identifier,
      finalTimeTravelSpec: Option[TimeTravelSpec]): Unit = {
    val writePrivileges = u.options.get(UnresolvedRelation.REQUIRED_WRITE_PRIVILEGES)
    if (writePrivileges != null) {
      CatalogV2Util.rejectTimeTravelOptionsForWrite(catalog, ident, u.clearWritePrivileges.options)
    }
    if (finalTimeTravelSpec.nonEmpty && writePrivileges != null) {
      throw QueryCompilationErrors.timeTravelUnsupportedError(
        toSQLId(ident.toQualifiedNameParts(catalog)))
    }
  }

  /**
   * Resolve a CDC (CHANGES) query: look up the catalog, call loadChangelog(), wrap in
   * ChangelogTable, and return a DataSourceV2Relation.
   */
  def resolveChangelog(u: UnresolvedRelation, ctx: ChangelogContext): Option[LogicalPlan] = {
    // A stand-in has no changelog, and the changelog lookup below never consults the supplied
    // relations, so a CHANGES read of one fails here rather than reading the eclipsed object.
    if (isSuppliedChangelogTarget(u)) {
      throw QueryCompilationErrors.cdcUnsupportedOnRelationError(
        toSQLId(u.multipartIdentifier))
    }
    expandIdentifier(u.multipartIdentifier) match {
      case CatalogAndIdentifier(catalog, ident) =>
        val tableCatalog = catalog.asTableCatalog
        val key = toChangelogCacheKey(catalog, ident, ctx, u.options)
        val changelogTable = changelogCache.getOrElseUpdate(key,
          ChangelogTable.load(tableCatalog, ident, ctx, key.stateOptions))
        val relation = if (u.isStreaming) {
          StreamingRelationV2(
            None, changelogTable.name, changelogTable, u.options,
            changelogTable.columns.toOutputAttributes, Some(catalog), Some(ident), None)
        } else {
          DataSourceV2Relation.create(changelogTable, Some(catalog), Some(ident), u.options)
        }
        Some(SubqueryAlias(catalog.name +: ident.asMultipartIdentifier, relation))
      case _ => None
    }
  }

  /**
   * Whether a CHANGES read of `u` names a supplied relation under an identity the changelog lookup
   * reads: a persistent identity or a two-part global temp identity.
   */
  private def isSuppliedChangelogTarget(u: UnresolvedRelation): Boolean = {
    val parts = u.multipartIdentifier
    if (SuppliedRelationRegistry.get().isEmpty) {
      false
    } else {
      val persistent = expandIdentifier(parts) match {
        case CatalogAndIdentifier(catalog, ident) =>
          SuppliedRelationRegistry.lookup(ident.toQualifiedNameParts(catalog), conf.resolver)
            .isDefined
        case _ => false
      }
      val globalTempDb = conf.getConf(StaticSQLConf.GLOBAL_TEMP_DATABASE)
      val globalTemp = parts.length == 2 && parts.head.equalsIgnoreCase(globalTempDb) &&
        SuppliedRelationRegistry.lookup(Seq(globalTempDb, parts(1)), conf.resolver).isDefined
      persistent || globalTemp
    }
  }

  private def lookupSharedRelationCache(
      catalog: CatalogPlugin,
      ident: Identifier,
      table: Table,
      stateOptions: CaseInsensitiveStringMap): Option[DataSourceV2Relation] = {
    // A shared cache match only proves that the catalog, identifier, table ID and state options
    // are equal. It does not prove that the cached table is the snapshot the transaction pinned,
    // or that it carries the transaction's state. Keep the table loaded through the transaction
    // catalog instead. Cached data can still be reused during subsequent logical cache
    // substitution, before optimization and physical planning, when the connector accepts
    // the cached scans through `Transaction.registerScans`.
    if (catalogManager.transaction.exists(_.catalog.name == catalog.name)) {
      None
    } else {
      CatalogV2Util.lookupCachedRelationWithStateOptions(
        sharedRelationCache, catalog, ident, table, stateOptions)
    }
  }

  private def adaptCachedRelation(
      cached: LogicalPlan,
      planId: Option[Long],
      columnTypes: DataSourceV2Relation => Option[Table]): LogicalPlan = {
    val plan = cached transform {
      case multi: MultiInstanceRelation =>
        val newRelation = multi match {
          case r: DataSourceV2Relation =>
            DataSourceV2Relation.newInstanceForRead(r, columnTypes(r))
          case _ => multi.newInstance()
        }
        newRelation.copyTagsFrom(multi)
        newRelation
    }
    cloneWithPlanId(plan, planId)
  }

  private def typeV2ViewSchema(rawSchema: StructType): StructType = {
    if (!CharVarcharUtils.hasCharVarchar(rawSchema) ||
        conf.getConf(SQLConf.LEGACY_KEEP_CHAR_VARCHAR_TYPES_IN_V2_VIEWS)) {
      rawSchema
    } else {
      // Unless CHAR/VARCHAR are first-class types (`spark.sql.preserveCharVarcharTypeInfo`
      // or `spark.sql.charVarchar.standardSemantics.enabled`), the query engine does not
      // support them, so expose such view columns as "annotated" strings, as
      // `SessionCatalog.getTableMetadata` does for a v1 view.
      CharVarcharUtils.replaceCharVarcharWithStringInSchema(rawSchema)
    }
  }

  private def createDataSourceV1Scan(
      ident: Identifier,
      v1Table: CatalogTable,
      options: CaseInsensitiveStringMap,
      isStreaming: Boolean): LogicalPlan = {
    if (isStreaming) {
      if (v1Table.isViewLike) {
        throw QueryCompilationErrors.permanentViewNotSupportedByStreamingReadingAPIError(
          v1Table.fullIdent
        )
      }
      SubqueryAlias(
        v1Table.fullIdent,
        UnresolvedCatalogRelation(v1Table, options, isStreaming = true)
      )
    } else {
      v1SessionCatalog.getRelation(v1Table, options)
    }
  }

  private def createRelation(
      catalog: CatalogPlugin,
      ident: Identifier,
      relation: Option[Relation],
      options: CaseInsensitiveStringMap,
      isStreaming: Boolean,
      timeTravelSpec: Option[TimeTravelSpec],
      cacheKey: RelationCacheKey,
      columnTypes: Option[Table]): Option[LogicalPlan] = {
    relation.map {
      // A view is interpreted via v1: project it to a `CatalogTable` and run the v1 scan path,
      // which expands the view text.
      case v: View =>
        val viewTable = V1Table.toCatalogTable(catalog, ident, v)
        val schema = typeV2ViewSchema(viewTable.schema)
        val typed = if (schema eq viewTable.schema) viewTable else viewTable.copy(schema = schema)
        val plan = createDataSourceV1Scan(ident, typed, options, isStreaming)
        if (!isStreaming) {
          val entry = new CachedV2View(viewTable)
          entry.getOrElseUpdate(
            conf.getConf(SQLConf.LEGACY_KEEP_CHAR_VARCHAR_TYPES_IN_V2_VIEWS),
            conf.charVarcharFirstClassTypes)(plan)
          v2ViewCache.update(cacheKey, entry)
        }
        plan

      // To utilize this code path to execute V1 commands, e.g. INSERT,
      // either it must be session catalog, or tracksPartitionsInCatalog
      // must be false so it does not require use catalog to manage partitions.
      // Obviously we cannot execute V1Table by V1 code path if the table
      // is not from session catalog and the table still requires its catalog
      // to manage partitions.
      case v1Table: V1Table
          if CatalogV2Util.isSessionCatalog(catalog)
          || !v1Table.catalogTable.tracksPartitionsInCatalog =>
        createDataSourceV1Scan(ident, v1Table.v1Table, options, isStreaming)

      // DelegatingTable is a sentinel meaning "interpret via v1", so unlike the V1Table
      // case above we apply no session-catalog / tracksPartitionsInCatalog guard -- any catalog
      // returning DelegatingTable has opted into v1 read semantics.
      case t: DelegatingTable =>
        createDataSourceV1Scan(
          ident, V1Table.toCatalogTable(catalog, ident, t), options, isStreaming)

      case table: Table =>
        if (isStreaming) {
          assert(timeTravelSpec.isEmpty, "time travel is not allowed in streaming")
          val v1Fallback = table match {
            case withFallback: V2TableWithV1Fallback =>
              Some(UnresolvedCatalogRelation(withFallback.v1Table, isStreaming = true))
            case _ => None
          }
          SubqueryAlias(
            catalog.name +: ident.asMultipartIdentifier,
            StreamingRelationV2(
              None,
              table.name,
              table,
              options,
              table.columns.toOutputAttributes,
              Some(catalog),
              Some(ident),
              v1Fallback
            )
          )
        } else {
          val read = columnTypes.fold(
            DataSourceV2Relation.create(table, Some(catalog), Some(ident), options, timeTravelSpec)
          ) { typed =>
            DataSourceV2Relation.createTypedAs(
              table, typed, Some(catalog), Some(ident), options, timeTravelSpec)
          }
          SubqueryAlias(catalog.name +: ident.asMultipartIdentifier, read)
        }
    }
  }

  private def resolveTempView(
      identifier: Seq[String],
      isStreaming: Boolean = false,
      isTimeTravel: Boolean = false): Option[LogicalPlan] = {
    lookupTempView(identifier).map { v =>
      val tempViewPlan = v1SessionCatalog.getTempViewRelation(v)
      if (isStreaming && !tempViewPlan.isStreaming) {
        throw QueryCompilationErrors.readNonStreamingTempViewError(identifier)
      }
      if (isTimeTravel) {
        throw QueryCompilationErrors.timeTravelUnsupportedError(toSQLId(identifier))
      }
      tempViewPlan
    }
  }

  def resolveReference(ref: V2Reference): LogicalPlan = {
    val relation = ref match {
      case changelogRef: V2ChangelogReference =>
        resolveChangelogReference(changelogRef)
      case tableRef: V2TableReference if tableRef.context.cacheable =>
        getOrLoadRelation(tableRef)
      case tableRef: V2TableReference =>
        loadRelation(tableRef)
    }
    val planId = ref.getTagValue(LogicalPlan.PLAN_ID_TAG)
    cloneWithPlanId(relation, planId)
  }

  private def resolveChangelogReference(ref: V2ChangelogReference): DataSourceV2Relation = {
    val catalog = catalogManager.catalog(ref.catalog.name).asTableCatalog
    val captured = ref.changelog
    val key = toChangelogCacheKey(
      catalog, ref.identifier, captured.changelogContext, ref.options)
    def load(): ChangelogTable = {
      ChangelogTable.load(catalog, ref.identifier, captured.changelogContext, key.stateOptions)
    }
    val current = if (ref.context.cacheable) {
      changelogCache.getOrElseUpdate(key, load())
    } else {
      load()
    }
    captured.validateRefresh(current)
    createRelation(ref, catalog, current.copy(resolved = captured.resolved))
  }

  private def getOrLoadRelation(ref: V2TableReference): LogicalPlan = {
    val key = typedRelationCacheKey(toCacheKey(ref.catalog, ref.identifier, None, ref.options))
    relationCache.get(key) match {
      case Some(cached) =>
        adaptCachedRelation(cached, ref)
      case None =>
        val catalog = catalogManager.catalog(ref.catalog.name).asTableCatalog
        val tableKey = toTableCacheKey(catalog, ref.identifier, None, ref.options)
        val relation = tableCache.get(tableKey) match {
          case Some(pinnedTable) =>
            createRelation(ref, catalog, pinnedTable)
          case None =>
            val table = CatalogV2Util.getTableWithStateOptions(
              catalog, ref.identifier, tableKey.stateOptions)
            val sharedCacheMatch = if (ref.context.sharedCacheable) {
              lookupSharedRelationCache(catalog, ref.identifier, table, tableKey.stateOptions)
            } else {
              None
            }
            sharedCacheMatch match {
              case Some(cached) =>
                pinCachedTable(tableKey, cached.table, table)
                adaptCachedRelation(cached, ref)
              case None =>
                pinTable(tableKey, table)
                createRelation(ref, catalog, table)
            }
        }
        relationCache.update(key, relation)
        relation
    }
  }

  /**
   * Loads the table for a [[V2TableReference]] and returns a resolved [[DataSourceV2Relation]].
   *
   * The catalog is re-resolved by name through the [[CatalogManager]] rather than reusing
   * [[V2TableReference#catalog]] directly. When a transaction is active, the
   * [[TransactionAwareCatalogManager]] redirects catalog lookups to the transaction's catalog
   * instance, so the [[TableCatalog#loadTable]] call is intercepted by the transaction catalog,
   * which uses it to track which tables are read as part of the transaction.
   */
  private def loadRelation(ref: V2TableReference): LogicalPlan = {
    val resolvedCatalog = catalogManager.catalog(ref.catalog.name).asTableCatalog
    // Only WriteTargetContext gets here (the sole non-cacheable context); it is currently used by
    // transactional streaming writes and does not retain required write privileges. Keep the
    // legacy load unchanged; options and privileges must be handled together in a follow-up.
    val table = resolvedCatalog.loadTable(ref.identifier)
    createRelation(ref, resolvedCatalog, table)
  }

  private def createRelation(
      ref: V2Reference,
      resolvedCatalog: TableCatalog,
      table: Table): DataSourceV2Relation = {
    V2ReferenceUtils.validateLoadedTable(table, ref)
    ref.toRelation(table, resolvedCatalog)
  }

  private def adaptCachedRelation(cached: LogicalPlan, ref: V2TableReference): LogicalPlan = {
    cached transform {
      case r: DataSourceV2Relation if matchesReference(r, ref) =>
        V2ReferenceUtils.validateLoadedTable(r.table, ref)
        ref.toRelation(r.table, r.catalog.get.asTableCatalog)
    }
  }

  private def matchesReference(
      relation: DataSourceV2Relation,
      ref: V2TableReference): Boolean = {
    relation.catalog.contains(ref.catalog) && relation.identifier.contains(ref.identifier)
  }

  private def isResolvingView: Boolean = AnalysisContext.get.catalogAndNamespace.nonEmpty

  private def isReferredTempViewName(nameParts: Seq[String]): Boolean = {
    val resolver = conf.resolver
    AnalysisContext.get.referredTempViewNames.exists { n =>
      (n.length == nameParts.length) && n.zip(nameParts).forall {
        case (a, b) => resolver(a, b)
      }
    }
  }

  private def toCacheKey(
      catalog: CatalogPlugin,
      ident: Identifier,
      timeTravelSpec: Option[TimeTravelSpec],
      options: CaseInsensitiveStringMap): RelationCacheKey = {
    val nameParts = (catalog.name +: ident.namespace :+ ident.name).toImmutableArraySeq
    RelationCacheKey(nameParts, timeTravelSpec, options)
  }

  private def typedRelationCacheKey(key: RelationCacheKey): RelationCacheKey =
    key.copy(charVarcharFirstClassTypes = Some(conf.charVarcharFirstClassTypes))

  /**
   * Pins `table`, loaded under the configs of the current reference, for the references of this
   * query. A table loaded while spark.sql.legacy.charVarcharAsString typed CHAR/VARCHAR as STRING
   * may report them as plain STRING, as JDBC does, so the pin records that it was.
   */
  private def pinTable(tableKey: TableCacheKey, table: Table): Unit = {
    tableCache.update(tableKey, table)
    recordTableTyping(tableKey, table)
    if (conf.charVarcharAsString && !conf.charVarcharFirstClassTypes) {
      plainStringPins += tableKey
    } else {
      plainStringPins -= tableKey
    }
  }

  /**
   * Pins `cachedTable`, the table of a CACHE TABLE entry, for the references of this query, with
   * `loaded`, a load under the configs of the current reference, as its load under the current
   * CHAR/VARCHAR typing. The entry may have been made while spark.sql.legacy.charVarcharAsString
   * typed CHAR/VARCHAR as STRING, which its columns cannot show, so the pin records that it may
   * have been.
   */
  private def pinCachedTable(tableKey: TableCacheKey, cachedTable: Table, loaded: Table): Unit = {
    tableCache.update(tableKey, cachedTable)
    recordTableTyping(tableKey, loaded)
    plainStringPins += tableKey
  }

  /** Records `table` as a load of the pinned table under the current CHAR/VARCHAR typing. */
  private def recordTableTyping(tableKey: TableCacheKey, table: Table): Unit =
    tableTypingCache.update((tableKey, conf.charVarcharFirstClassTypes), table)

  /**
   * The load of the table of `r`, a relation of the per-query relation cache, under the current
   * CHAR/VARCHAR typing: the one this query recorded, or else, when the cached relation was stored
   * by a temp view's table reference that found the table already pinned and recorded no typing,
   * the one `typedPinnedTable` gives. The cached relation may read a table pinned under other
   * CHAR/VARCHAR typing, whose column types it then takes from that load.
   */
  private def recordedColumnTypes(
      catalog: CatalogPlugin,
      ident: Identifier,
      tableKey: => TableCacheKey)(r: DataSourceV2Relation): Option[Table] = {
    if (r.catalog.contains(catalog) && r.identifier.contains(ident)) {
      tableTypingCache.get((tableKey, conf.charVarcharFirstClassTypes)).orElse {
        tableCache.get(tableKey).flatMap(typedPinnedTable(catalog, tableKey, _).columnTypes)
      }
    } else {
      None
    }
  }

  /**
   * A table pinned by the per-query table cache, for a reference under the current CHAR/VARCHAR
   * typing: the reference's relation is built from `table`, and a DSv2 relation of it takes its
   * column types from `columnTypes`, if set, a load of the same table under that typing.
   */
  private case class TypedPinnedTable(table: Table, columnTypes: Option[Table])

  /**
   * Gives a reference to the pinned `table` the column types of a load under its CHAR/VARCHAR
   * typing: a DSv2 relation reads the pinned table with those types, and a v1 read is built from
   * the metadata of that load. A table may type its CHAR/VARCHAR columns by the configs of the
   * session that loaded it, as a session-catalog [[V1Table]] and JDBC do, and a reference under
   * other typing than the one the table was pinned under, such as one in a persisted view body,
   * must get the types of a fresh read. The load for each typing is recorded once per query. A
   * [[V1Table]] or DSv2 table pinned under first-class typing shows which columns are declared
   * CHAR/VARCHAR, so it is typed as STRING without a load, except a [[DelegatingTable]] with
   * CHAR/VARCHAR columns: its v1 read takes its types from the columns as its catalog reports
   * them, so it is loaded again for a reference under STRING typing. Under first-class typing, a
   * STRING column with CHAR/VARCHAR metadata of a table pinned under STRING typing may be either
   * a CHAR/VARCHAR column typed by the session or a column that the catalog schema stores so,
   * which only a load under that typing tells apart, and a table pinned while
   * spark.sql.legacy.charVarcharAsString was on, or from a CACHE TABLE entry that may have been
   * made so, may report a CHAR/VARCHAR column as plain STRING, so it is loaded again too.
   */
  private def typedPinnedTable(
      catalog: CatalogPlugin,
      tableKey: TableCacheKey,
      table: Table): TypedPinnedTable = {
    val firstClassTypes = conf.charVarcharFirstClassTypes
    val typed = tableTypingCache.getOrElseUpdate((tableKey, firstClassTypes), {
      if (!firstClassTypes) {
        table match {
          case v1: V1Table =>
            val schema = CharVarcharUtils.charVarcharSchema(v1.v1Table.schema, false)
            if (schema == v1.v1Table.schema) v1 else V1Table(v1.v1Table.copy(schema = schema))
          // A v1 read takes its types from the columns as they are.
          case t: DelegatingTable if CharVarcharUtils.hasCharVarchar(t.columns.asSchema) =>
            loadWithTypingOf(catalog, tableKey, t)
          // A DSv2 relation types CHAR/VARCHAR columns as STRING under STRING typing.
          case other => other
        }
      } else if (plainStringPins.contains(tableKey) || table.columns.asSchema.exists { f =>
          CharVarcharUtils.getRawTypeString(f.metadata).isDefined &&
            !CharVarcharUtils.hasCharVarchar(f.dataType)
        }) {
        loadWithTypingOf(catalog, tableKey, table)
      } else {
        table
      }
    })
    table match {
      case _ if typed eq table => TypedPinnedTable(table, None)
      // A v1 read is built from the table's metadata.
      case _: V1Table | _: DelegatingTable => TypedPinnedTable(typed, None)
      case _ => TypedPinnedTable(table, Some(typed))
    }
  }

  /** Loads the pinned `table` again, under the configs of the current reference. */
  private def loadWithTypingOf(
      catalog: CatalogPlugin,
      tableKey: TableCacheKey,
      table: Table): Table = table match {
    case v1: V1Table if CatalogV2Util.isSessionCatalog(catalog) =>
      V1Table(v1SessionCatalog.getTableMetadata(v1.v1Table.identifier))
    case _ =>
      CatalogV2Util.loadTableWithStateOptions(
        catalog, tableKey.identifier, tableKey.stateOptions, tableKey.timeTravelSpec)
        .getOrElse(table)
  }

  private def toTableCacheKey(
      catalog: CatalogPlugin,
      ident: Identifier,
      timeTravelSpec: Option[TimeTravelSpec],
      options: CaseInsensitiveStringMap): TableCacheKey = {
    TableCacheKey(
      catalog,
      ident,
      timeTravelSpec,
      CatalogV2Util.extractTableStateOptions(catalog, options))
  }

  private def toChangelogCacheKey(
      catalog: CatalogPlugin,
      ident: Identifier,
      context: ChangelogContext,
      options: CaseInsensitiveStringMap): ChangelogCacheKey = {
    ChangelogCacheKey(
      catalog,
      ident,
      context,
      CatalogV2Util.extractChangelogStateOptions(catalog, options))
  }

  private def cloneWithPlanId(plan: LogicalPlan, planId: Option[Long]): LogicalPlan = {
    planId match {
      case Some(id) =>
        val clone = plan.clone()
        clone.setTagValue(LogicalPlan.PLAN_ID_TAG, id)
        clone
      case None =>
        plan
    }
  }
}

/**
 * Per-query cache entry for a v2 view loaded for a batch read. Retains the raw [[CatalogTable]]
 * loaded from the catalog and caches the unexpanded view plan per CHAR/VARCHAR typing mode so
 * later references under different settings are re-typed without reloading from the catalog.
 */
private[analysis] final class CachedV2View(val rawView: CatalogTable) {
  private val byMode = mutable.Map.empty[(Boolean, Boolean), LogicalPlan]
  val hasCharVarchar: Boolean = CharVarcharUtils.hasCharVarchar(rawView.schema)

  def getOrElseUpdate(
      keepV2Types: Boolean,
      firstClassTypes: Boolean)(build: => LogicalPlan): LogicalPlan = {
    // When keepV2Types is true, the raw schema is kept regardless of firstClassTypes. A view
    // without CHAR/VARCHAR columns keeps its schema either way, but its plan is still built per
    // first-class setting: under spark.sql.legacy.useCurrentConfigsForView, the view text is
    // parsed under the configs of the referencing context, which type a CAST to CHAR/VARCHAR.
    val keep = keepV2Types && hasCharVarchar
    val mode = (keep, !keep && firstClassTypes)
    byMode.getOrElseUpdate(mode, build)
  }
}
