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

package org.apache.spark.sql.execution

import java.util.{Collections, IdentityHashMap}

import scala.annotation.tailrec
import scala.util.control.NonFatal

import org.apache.hadoop.fs.{FileSystem, Path}

import org.apache.spark.internal.{Logging, MessageWithContext}
import org.apache.spark.internal.LogKeys._
import org.apache.spark.sql.catalyst.analysis.{ExternalLookupJoinEligibility,
  RelationCacheIneligible, Resolver}
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.catalyst.expressions.{Attribute, SubqueryExpression}
import org.apache.spark.sql.catalyst.optimizer.EliminateResolvedHint
import org.apache.spark.sql.catalyst.plans.logical.{Command, DeleteFromTable, LogicalPlan, MergeIntoTable, ResolvedHint, SubqueryAlias, UpdateTable, View}
import org.apache.spark.sql.catalyst.trees.TreePattern.PLAN_EXPRESSION
import org.apache.spark.sql.catalyst.util.sideBySide
import org.apache.spark.sql.classic.{Dataset, SparkSession}
import org.apache.spark.sql.connector.catalog.{CatalogPlugin, CatalogV2Util}
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits.IdentifierHelper
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.connector.catalog.transactions.Transaction
import org.apache.spark.sql.connector.read.Scan
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.columnar.{InMemoryRelation, InMemoryTableScanExec}
import org.apache.spark.sql.execution.command.CommandUtils
import org.apache.spark.sql.execution.datasources.{
  ApplyCharTypePadding,
  FileIndex,
  HadoopFsRelation,
  LogicalRelation,
  LogicalRelationWithTable}
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, ChangelogTable, DataSourceV2Relation, ExtractV2CatalogAndIdentifier, ExtractV2Table, FileTable, V2TableRefreshUtil}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.BaseRelation
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.storage.StorageLevel
import org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK

/** Holds a cached logical plan and its data */
case class CachedData(
    // A normalized resolved plan (See QueryExecution#normalized).
    plan: LogicalPlan,
    cachedRepresentation: InMemoryRelation) {
  override def toString: String =
    s"""
       |CachedData(
       |logicalPlan=$plan
       |InMemoryRelation=$cachedRepresentation)
       |""".stripMargin
}

/**
 * Provides support in a SQLContext for caching query results and automatically using these cached
 * results when subsequent queries are executed.  Data is cached using byte buffers stored in an
 * InMemoryRelation.  This relation is automatically substituted query plans that return the
 * `sameResult` as the originally cached query.
 *
 * Internal to Spark SQL. All its public APIs take analyzed plans and will normalize them before
 * further usage, or take [[Dataset]] and get its normalized plan. See `QueryExecution.normalize`
 * for more details about plan normalization.
 */
class CacheManager extends Logging with AdaptiveSparkPlanHelper {

  /**
   * Maintains the list of cached plans as an immutable sequence.  Any updates to the list
   * should be protected in a "this.synchronized" block which includes the reading of the
   * existing value and the update of the cachedData var.
   */
  @transient @volatile
  private var cachedData = IndexedSeq[CachedData]()

  /** Clears all cached tables. */
  def clearCache(): Unit = this.synchronized {
    cachedData.foreach(_.cachedRepresentation.cacheBuilder.clearCache())
    cachedData = IndexedSeq[CachedData]()
    CacheManager.logCacheOperation(log"Cleared all Dataframe cache entries")
  }

  /** Checks if the cache is empty. */
  def isEmpty: Boolean = {
    cachedData.isEmpty
  }

  // Test-only
  private[sql] def numCachedEntries: Int = {
    cachedData.size
  }

  // Test-only
  def cacheQuery(query: Dataset[_]): Unit = {
    cacheQuery(query, tableName = None, storageLevel = MEMORY_AND_DISK)
  }

  /**
   * Caches the data produced by the logical representation of the given [[Dataset]].
   */
  def cacheQuery(
      query: Dataset[_],
      tableName: Option[String],
      storageLevel: StorageLevel): Unit = {
    cacheQueryInternal(
      query.sparkSession,
      query.queryExecution.resultLogicalPlan,
      query.queryExecution.normalized,
      tableName,
      storageLevel
    )
  }

  /**
   * Caches the data produced by the given [[LogicalPlan]]. The given plan will be normalized
   * before being used further.
   */
  def cacheQuery(
      spark: SparkSession,
      planToCache: LogicalPlan,
      tableName: Option[String],
      storageLevel: StorageLevel): Unit = {
    val normalized = QueryExecution.normalize(spark, planToCache)
    cacheQueryInternal(spark, planToCache, normalized, tableName, storageLevel)
  }

  // The `normalizedPlan` should have been normalized. It is the cache key.
  private def cacheQueryInternal(
      spark: SparkSession,
      unnormalizedPlan: LogicalPlan,
      normalizedPlan: LogicalPlan,
      tableName: Option[String],
      storageLevel: StorageLevel): Unit = {
    if (storageLevel == StorageLevel.NONE) {
      // Do nothing for StorageLevel.NONE since it will not actually cache any data.
    } else if (unnormalizedPlan.isInstanceOf[Command]) {
      logWarning(
        log"Asked to cache a plan that is inapplicable for caching: " +
        log"${MDC(LOGICAL_PLAN, unnormalizedPlan)}"
      )
    } else if (lookupCachedDataInternal(normalizedPlan).nonEmpty) {
      logWarning("Asked to cache already cached data.")
    } else {
      val sessionWithConfigsOff = getOrCloneSessionWithConfigsOff(spark)
      val inMemoryRelation = sessionWithConfigsOff.withActive {
        // it creates query execution from unnormalizedPlan plan to avoid multiple normalization.
        val qe = sessionWithConfigsOff.sessionState.executePlan(unnormalizedPlan)
        InMemoryRelation(
          storageLevel,
          qe,
          tableName)
      }

      this.synchronized {
        if (lookupCachedDataInternal(normalizedPlan).nonEmpty) {
          logWarning("Data has already been cached.")
        } else {
          // the cache key is the normalized plan
          val cd = CachedData(normalizedPlan, inMemoryRelation)
          cachedData = cd +: cachedData
          CacheManager.logCacheOperation(log"Added Dataframe cache entry:" +
            log"${MDC(DATAFRAME_CACHE_ENTRY, cd)}")
        }
      }
    }
  }

  /**
   * Un-cache the given plan or all the cache entries that refer to the given plan.
   *
   * @param query    The [[Dataset]] to be un-cached.
   * @param cascade  If true, un-cache all the cache entries that refer to the given
   *                 [[Dataset]]; otherwise un-cache the given [[Dataset]] only.
   * @param blocking Whether to block until all blocks are deleted.
   */
  def uncacheQuery(
      query: Dataset[_],
      cascade: Boolean,
      blocking: Boolean): Unit = {
    uncacheQueryInternal(query.sparkSession, query.queryExecution.normalized, cascade, blocking)
  }

  // An overload to provide default value for the `blocking` parameter.
  def uncacheQuery(
      query: Dataset[_],
      cascade: Boolean): Unit = {
    uncacheQuery(query, cascade, blocking = false)
  }

  /**
   * Un-cache the given plan or all the cache entries that refer to the given plan.
   *
   * @param spark    The Spark session.
   * @param plan     The plan to be un-cached.
   * @param cascade  If true, un-cache all the cache entries that refer to the given
   *                 plan; otherwise un-cache the given plan only.
   * @param blocking Whether to block until all blocks are deleted.
   */
  def uncacheQuery(
      spark: SparkSession,
      plan: LogicalPlan,
      cascade: Boolean,
      blocking: Boolean): Unit = {
    val normalized = QueryExecution.normalize(spark, plan)
    uncacheQueryInternal(spark, normalized, cascade, blocking)
  }

  // An overload to provide default value for the `blocking` parameter.
  def uncacheQuery(
      spark: SparkSession,
      plan: LogicalPlan,
      cascade: Boolean): Unit = {
    uncacheQuery(spark, plan, cascade, blocking = false)
  }

  // The `plan` should have been normalized.
  private def uncacheQueryInternal(
      spark: SparkSession,
      plan: LogicalPlan,
      cascade: Boolean,
      blocking: Boolean): Unit = {
    // Both checks share the plans without their read modes, so each is derived at most once.
    val matches = matchesAcrossReadModes(plan)
    uncacheByEntryCondition(
      spark,
      shouldRemove = matches { (entryPlan, isTarget) =>
        if (cascade) existsWithSubqueries(entryPlan)(isTarget) else isTarget(entryPlan)
      },
      refersToRemoved = matches((entryPlan, isTarget) => entryPlan.exists(isTarget)),
      cascade,
      blocking)
  }

  /**
   * Un-caches the entry of `plan`, whose build failed. Unlike [[uncacheQuery]], this does not
   * reach the entries that [[matchesAcrossReadModes]] finds, as their builds did not fail.
   */
  private[sql] def uncacheFailedQuery(spark: SparkSession, plan: LogicalPlan): Unit = {
    val normalized = QueryExecution.normalize(spark, plan)
    uncacheByCondition(spark, _.sameResult(normalized), cascade = false, blocking = false)
  }

  def uncacheTableOrView(
      spark: SparkSession,
      name: Seq[String],
      cascade: Boolean,
      blocking: Boolean = false): Unit = {
    val resolver = spark.sessionState.conf.resolver
    uncacheByCondition(
      spark,
      isMatchedTableOrView(_, name, resolver, includeTimeTravel = true),
      cascade,
      blocking)
  }

  private def isMatchedTableOrView(
      plan: LogicalPlan,
      name: Seq[String],
      resolver: Resolver,
      includeTimeTravel: Boolean): Boolean = {

    stripRootSubqueryAliases(plan) match {
      case LogicalRelationWithTable(relation, Some(catalogTable)) =>
        isSameName(name, catalogTable.identifier.nameParts, resolver) &&
          (includeTimeTravel || !isTimeTravelRelation(relation))

      case DataSourceV2Relation(_, _, Some(catalog), Some(v2Ident), _, timeTravelSpec) =>
        val nameInCache = v2Ident.toQualifiedNameParts(catalog)
        isSameName(name, nameInCache, resolver) && (includeTimeTravel || timeTravelSpec.isEmpty)

      case v: View =>
        isSameName(name, v.desc.identifier.nameParts, resolver)

      case r: HiveTableRelation =>
        isSameName(name, r.tableMeta.identifier.nameParts, resolver)

      case _ => false
    }
  }

  /**
   * Strips the chain of [[SubqueryAlias]] nodes at the root of the given plan. Callers that only
   * inspect the root node use this instead of `EliminateSubqueryAliases`, which rewrites the whole
   * tree. That matters because [[isMatchedTableOrView]] is evaluated on every node of every cached
   * plan, where a full rewrite per node makes cache lookups by name quadratic in plan size.
   * Inside those `exists` traversals the strip is redundant, since the alias's child is visited
   * anyway; it is needed only where the predicate is applied to an entry's root.
   */
  @tailrec
  private def stripRootSubqueryAliases(plan: LogicalPlan): LogicalPlan = plan match {
    case SubqueryAlias(_, child) => stripRootSubqueryAliases(child)
    case other => other
  }

  private def isTimeTravelRelation(relation: BaseRelation): Boolean = relation match {
    case hadoopFsRelation: HadoopFsRelation => hadoopFsRelation.location.isTimeTravel
    case _ => false
  }

  private def isSameName(
      name: Seq[String],
      nameInCache: Seq[String],
      resolver: Resolver): Boolean = {
    nameInCache.length == name.length && nameInCache.zip(name).forall(resolver.tupled)
  }

  private def uncacheByCondition(
      spark: SparkSession,
      isMatchedPlan: LogicalPlan => Boolean,
      cascade: Boolean,
      blocking: Boolean): Unit = {
    val shouldRemove: LogicalPlan => Boolean =
      if (cascade) {
        plan => existsWithSubqueries(plan)(isMatchedPlan)
      } else {
        isMatchedPlan
      }
    uncacheByEntryCondition(spark, shouldRemove, _.exists(isMatchedPlan), cascade, blocking)
  }

  /**
   * Un-caches the entries whose plan `shouldRemove` holds for. Without `cascade`, the entries
   * whose plan `refersToRemoved` holds for, and that are not loaded yet, are re-compiled.
   */
  private def uncacheByEntryCondition(
      spark: SparkSession,
      shouldRemove: LogicalPlan => Boolean,
      refersToRemoved: LogicalPlan => Boolean,
      cascade: Boolean,
      blocking: Boolean): Unit = {
    val plansToUncache = cachedData.filter(cd => shouldRemove(cd.plan))
    this.synchronized {
      cachedData = cachedData.filterNot(cd => plansToUncache.exists(_ eq cd))
    }
    plansToUncache.foreach { _.cachedRepresentation.cacheBuilder.clearCache(blocking) }
    CacheManager.logCacheOperation(log"Removed ${MDC(SIZE, plansToUncache.size)} Dataframe " +
      log"cache entries, with logical plans being " +
      log"\n[${MDC(QUERY_PLAN, plansToUncache.map(_.plan).mkString(",\n"))}]")

    // Re-compile dependent cached queries after removing the cached query.
    if (!cascade) {
      recacheByCondition(spark, cd => {
        // If the cache buffer has already been loaded, we don't need to recompile the cached plan,
        // as it does not rely on the plan that has been uncached anymore, it will just produce
        // data from the cache buffer.
        // Note that the `CachedRDDBuilder.isCachedColumnBuffersLoaded` call is a non-locking
        // status test and may not return the most accurate cache buffer state. So the worse case
        // scenario can be:
        // 1) The buffer has been loaded, but `isCachedColumnBuffersLoaded` returns false, then we
        //    will clear the buffer and re-compiled the plan. It is inefficient but doesn't affect
        //    correctness.
        // 2) The buffer has been cleared, but `isCachedColumnBuffersLoaded` returns true, then we
        //    will keep it as it is. It means the physical plan has been re-compiled already in the
        //    other thread.
        val cacheAlreadyLoaded = cd.cachedRepresentation.cacheBuilder.isCachedColumnBuffersLoaded
        !cacheAlreadyLoaded && refersToRemoved(cd.plan)
      })
    }
  }

  // Analyzes column statistics in the given cache data
  private[sql] def analyzeColumnCacheQuery(
      sparkSession: SparkSession,
      cachedData: CachedData,
      column: Seq[Attribute]): Unit = {
    val relation = cachedData.cachedRepresentation
    val (rowCount, newColStats) =
      CommandUtils.computeColumnStats(sparkSession, relation, column)
    relation.updateStats(rowCount, newColStats)
  }

  /**
   * Tries to re-cache all the cache entries that refer to the given plan. The given plan will be
   * normalized before being used further.
   */
  def recacheByPlan(spark: SparkSession, plan: LogicalPlan): Unit = {
    val normalized = QueryExecution.normalize(spark, plan)
    val matches = matchesAcrossReadModes(normalized)(existsWithSubqueries(_)(_))
    recacheByCondition(spark, cd => matches(cd.plan))
  }

  /**
   * Like [[recacheByPlan]] for `relation`, a [[LogicalRelation]] or [[HiveTableRelation]] of a
   * catalog table whose file index, if it has one, the caller has refreshed, and also re-caches
   * the entries that read a relation of the same catalog table: a relation analyzed with other
   * CHAR/VARCHAR typing does not match by plan, though it reads the same data.
   */
  private[sql] def recacheByTableRelation(spark: SparkSession, relation: LogicalPlan): Unit = {
    val readsRelation = readsTableRelation(spark, relation)
    val readsTable = readsCatalogTable(relation)
    // A selected entry may read the table through a file index other than the one of `relation`,
    // such as an entry made under other CHAR/VARCHAR typing, whose relation was resolved again
    // since, or in another session. The rebuilt entry reuses the indexes of its plan, so each file
    // index of a relation of the table in a selected entry is refreshed first, once per call: the
    // condition runs for every entry before any is rebuilt. As in `recacheByPath`, indexes are
    // compared by reference.
    val refreshedIndexes =
      Collections.newSetFromMap(new IdentityHashMap[FileIndex, java.lang.Boolean])
    relation match {
      case LogicalRelationWithTable(fs: HadoopFsRelation, _) => refreshedIndexes.add(fs.location)
      case _ =>
    }
    recacheByCondition(spark, { cd =>
      val selected = readsRelation(cd.plan)
      if (selected) {
        (cd.plan +: subqueryPlans(cd.plan)).foreach(_.foreach {
          case r @ LogicalRelationWithTable(fs: HadoopFsRelation, _) if readsTable(r) =>
            if (refreshedIndexes.add(fs.location)) fs.location.refresh()
          case _ =>
        })
      }
      selected
    })
  }

  /**
   * Like [[uncacheQuery]] with `cascade` for `relation`, a [[LogicalRelation]] or
   * [[HiveTableRelation]] of a catalog table, and also un-caches the entries that read a relation
   * of the same catalog table, which [[recacheByTableRelation]] re-caches.
   */
  private[sql] def uncacheByTableRelation(
      spark: SparkSession,
      relation: LogicalPlan,
      blocking: Boolean = false): Unit = {
    val readsRelation = readsTableRelation(spark, relation)
    // With `cascade`, no remaining entry is re-compiled, so `refersToRemoved` is not used.
    uncacheByEntryCondition(spark, readsRelation, readsRelation, cascade = true, blocking)
  }

  // Whether a cache entry's plan contains `relation` by plan, as invalidation by plan with
  // `cascade` finds it, or reads a relation of the same catalog table.
  private def readsTableRelation(
      spark: SparkSession,
      relation: LogicalPlan): LogicalPlan => Boolean = {
    val normalized = QueryExecution.normalize(spark, relation)
    val matches = matchesAcrossReadModes(normalized)(existsWithSubqueries(_)(_))
    val readsTable = readsCatalogTable(relation)
    plan => matches(plan) || existsWithSubqueries(plan)(readsTable)
  }

  // Whether a plan node is a LogicalRelation or HiveTableRelation of the catalog table that
  // `relation` reads. Tables are compared by their full name: the identifier of a table of a
  // multi-level namespace keeps only the last namespace segment.
  private def readsCatalogTable(relation: LogicalPlan): LogicalPlan => Boolean = {
    def tableOf(node: LogicalPlan): Option[Seq[String]] = node match {
      case LogicalRelationWithTable(_, Some(table)) => Some(table.fullIdent)
      case h: HiveTableRelation => Some(h.tableMeta.fullIdent)
      case _ => None
    }
    tableOf(relation) match {
      case Some(name) => node => tableOf(node).contains(name)
      case None => _ => false
    }
  }

  /**
   * Like [[recacheByPlan]], but only re-caches the entries that refer to the given plan as it is
   * and outside subquery expressions.
   */
  private[sql] def recacheByPlanOutsideSubqueries(spark: SparkSession, plan: LogicalPlan): Unit = {
    val normalized = QueryExecution.normalize(spark, plan)
    recacheByCondition(spark, _.plan.exists(_.sameResult(normalized)))
  }

  /**
   * Re-caches all cache entries that reference the given table name.
   */
  def recacheTableOrView(
      spark: SparkSession,
      name: Seq[String],
      includeTimeTravel: Boolean = true): Unit = {
    val resolver = spark.sessionState.conf.resolver
    def shouldInvalidate(entry: CachedData): Boolean = {
      existsWithSubqueries(entry.plan)(isMatchedTableOrView(_, name, resolver, includeTimeTravel))
    }
    recacheByCondition(spark, shouldInvalidate)
  }

  /**
   * Returns whether `f` holds for any node of `plan`, including nodes inside subquery expressions,
   * so that an entry reading the target only inside a subquery is selected like one reading it in
   * the main plan. For example, write-driven invalidation skips time-travel relations, so an entry
   * that reads a table at a pinned version and live only inside a subquery must still match
   * through the subquery.
   */
  private def existsWithSubqueries(plan: LogicalPlan)(f: LogicalPlan => Boolean): Boolean =
    plan.exists(f) || subqueryPlans(plan).exists(_.exists(f))

  /** All subquery plans of `plan`, including nested ones, or none if it has no subquery. */
  private def subqueryPlans(plan: LogicalPlan): Seq[LogicalPlan] =
    if (plan.containsPattern(PLAN_EXPRESSION)) plan.subqueriesAll else Nil

  /**
   * Returns whether `entryMatches` holds for the plan of a cache entry and a predicate that finds
   * `target`, the plan that invalidation by plan looks for, among the nodes of a plan. A relation
   * that records a CHAR/VARCHAR read mode reads the same data as the padding projection that
   * analysis builds without the read mode, see spark.sql.charVarchar.readSideInScan.enabled.
   * Likewise, a file source relation reads the partition columns that its table declares NOT NULL
   * as nullable under spark.sql.fileSource.read.partitionColumnsAsNullable. So when an entry reads
   * what `target` reads in another form, the plans are compared again without these read modes,
   * which reaches an entry built under either value of the settings. Cache lookup compares the
   * plans as they are, so a scan that normalizes and a projection never share an entry, and
   * neither do reads with other nullabilities, as an entry that reads a partition column as NOT
   * NULL can hold a wrong value for a NULL one.
   *
   * A view is also found by its name, as its plan can differ in more than the relations: for
   * example, a higher-order function keeps the nullability of the values that it is applied to.
   *
   * The checks returned for one `target` share the plans without their read modes: the target's
   * and each entry plan's are derived at most once, so one invalidation can apply several checks
   * to the same entries. The checks are not thread-safe.
   */
  private def matchesAcrossReadModes(target: LogicalPlan)
      : ((LogicalPlan, LogicalPlan => Boolean) => Boolean) => LogicalPlan => Boolean = {
    val isSameView = isViewOf(target)
    lazy val targetRelations = (target +: subqueryPlans(target)).flatMap(_.collect {
      case r if sourceOf.isDefinedAt(r) => r
    })
    lazy val targetWithoutReadModes = withoutReadModes(target)
    // Keyed by identity: the checks see the plan objects of the entries, and hashing a plan by
    // value would walk it.
    val entriesWithoutReadModes = new IdentityHashMap[LogicalPlan, Option[LogicalPlan]]()
    entryMatches => entryPlan =>
      entryMatches(entryPlan, node => node.sameResult(target) || isSameView(node)) || {
        val entryWithoutReadModes = entriesWithoutReadModes.computeIfAbsent(entryPlan,
          (p: LogicalPlan) => Option.when(
            existsWithSubqueries(p)(readsInAnotherForm(_, targetRelations)))(withoutReadModes(p)))
        entryWithoutReadModes.exists(entryMatches(_, _.sameResult(targetWithoutReadModes)))
      }
  }

  // Whether a plan node is the view that `target` is, if it is one. Views of a catalog are
  // compared by name, and temporary views, which another session can have under the same name, by
  // their definition.
  private def isViewOf(target: LogicalPlan): LogicalPlan => Boolean =
    stripRootSubqueryAliases(target) match {
      case View(desc, isTempView, _, options) =>
        node => stripRootSubqueryAliases(node) match {
          case v: View if v.isTempView == isTempView && v.options == options =>
            if (isTempView) v.desc == desc else v.desc.fullIdent == desc.fullIdent
          case _ => false
        }
      case _ => _ => false
    }

  // What a relation reads, whatever its read modes are.
  private val sourceOf: PartialFunction[LogicalPlan, Any] = {
    case LogicalRelationWithTable(fsRelation: HadoopFsRelation, _) => fsRelation.location
    case r: LogicalRelation => r.relation
    case r: HiveTableRelation => r.tableMeta.identifier
    case r: DataSourceV2Relation => r.table.name
  }

  // Whether a plan node reads what one of `relations` reads, but is not the same result.
  private def readsInAnotherForm(node: LogicalPlan, relations: Seq[LogicalPlan]): Boolean =
    sourceOf.lift(node).exists { source =>
      relations.exists(r => sourceOf(r) == source && !r.sameResult(node))
    }

  /**
   * `plan` with each relation that records a CHAR/VARCHAR read mode replaced by the padding
   * projection of that mode, and the partition columns of each file source relation read as
   * nullable.
   */
  private def withoutReadModes(plan: LogicalPlan): LogicalPlan =
    plan.transformUpWithSubqueries {
      case r: LogicalRelation =>
        ApplyCharTypePadding.withReadModeAsProjection(r.withNullablePartitionColumns)
      case r: HiveTableRelation if r.charVarcharReadMode.isDefined =>
        ApplyCharTypePadding.withReadModeAsProjection(r)
      case r: DataSourceV2Relation if r.charVarcharReadMode.isDefined =>
        r.withReadModeAsProjection
    }

  /**
   *  Re-caches all the cache entries that satisfies the given `condition`.
   */
  private def recacheByCondition(
      spark: SparkSession,
      condition: CachedData => Boolean): Unit = {
    val needToRecache = cachedData.filter(condition)
    this.synchronized {
      // Remove the cache entry before creating a new ones.
      cachedData = cachedData.filterNot(cd => needToRecache.exists(_ eq cd))
    }
    needToRecache.foreach { cd =>
      cd.cachedRepresentation.cacheBuilder.clearCache()
      tryRebuildCacheEntry(spark, cd).foreach { entry =>
        this.synchronized {
          if (lookupCachedDataInternal(entry.plan).nonEmpty) {
            logWarning("While recaching, data was already added to cache.")
          } else {
            cachedData = entry +: cachedData
            CacheManager.logCacheOperation(log"Re-cached Dataframe cache entry:" +
              log"${MDC(DATAFRAME_CACHE_ENTRY, entry)}")
          }
        }
      }
    }
  }

  private def tryRebuildCacheEntry(spark: SparkSession, cd: CachedData): Option[CachedData] = {
    val sessionWithConfigsOff = getOrCloneSessionWithConfigsOff(spark)
    sessionWithConfigsOff.withActive {
      tryRefreshPlan(sessionWithConfigsOff, cd.plan).map { refreshedPlan =>
        val qe = QueryExecution.create(
          sessionWithConfigsOff,
          refreshedPlan,
          refreshPhaseEnabled = false)
        val newKey = qe.normalized
        val newCache = InMemoryRelation(cd.cachedRepresentation.cacheBuilder, qe)
        cd.copy(plan = newKey, cachedRepresentation = newCache)
      }
    }
  }

  /**
   * Attempts to refresh table metadata loaded through the catalog.
   *
   * If the table state is cached (e.g., via `CACHE TABLE t`), the relation is replaced with
   * updated metadata as long as the table ID still matches, ensuring that all schema changes
   * are reflected. Otherwise, a new plan is produced using refreshed table metadata but
   * retaining the original schema, provided the schema changes are still compatible with the
   * query (e.g., adding new columns should be acceptable).
   *
   * Note this logic applies only to V2 tables at the moment.
   *
   * @return the refreshed plan if refresh succeeds, None otherwise
   */
  private def tryRefreshPlan(spark: SparkSession, plan: LogicalPlan): Option[LogicalPlan] = {
    try {
      val root = stripRootSubqueryAliases(plan)
      val unwrapped = ApplyCharTypePadding.stripV2TablePadding(root)
      // Only a scan-mode read or refresh needs the captured policy. With the switch off for
      // both, keep the original distinction between a cached table and a cached projection.
      val useReadPolicy = unwrapped match {
        case r: DataSourceV2Relation =>
          r.readPolicy.inScan || spark.sessionState.conf.getConf(
            SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED)
        case _ => false
      }
      val candidate = if (useReadPolicy) unwrapped else root
      candidate match {
        case r @ ExtractV2CatalogAndIdentifier(catalog, ident)
            if r.timeTravelSpec.isEmpty && !r.table.isInstanceOf[ChangelogTable] =>
          val table = CatalogV2Util.getTable(catalog, ident, options = r.options)
          if (r.table.id == table.id) {
            Some(if (useReadPolicy) {
              ApplyCharTypePadding.refreshedTableRead(r, table)
            } else {
              DataSourceV2Relation.create(table, Some(catalog), Some(ident), r.options)
            })
          } else {
            None
          }
        case _ =>
          Some(V2TableRefreshUtil.refresh(spark, plan))
      }
    } catch {
      case NonFatal(e) =>
        logWarning(log"Failed to refresh plan while attempting to recache", e)
        None
    }
  }

  private[sql] def lookupCachedTable(
      catalog: CatalogPlugin,
      ident: Identifier,
      tableId: Option[String],
      stateOptions: CaseInsensitiveStringMap): Option[LogicalPlan] = {
    val cachedRelation = findCachedRelation(catalog, ident, tableId, stateOptions)
    cachedRelation.foreach { r =>
      CacheManager.logCacheOperation(log"Relation cache hit for table ${MDC(TABLE_NAME, r.name)}")
    }
    cachedRelation
  }

  // finds a relation cached directly (e.g. CACHE TABLE t) for the given table and state,
  // ignoring time travel relations and tables marked ineligible for the relation cache
  private def findCachedRelation(
      catalog: CatalogPlugin,
      ident: Identifier,
      tableId: Option[String],
      stateOptions: CaseInsensitiveStringMap): Option[DataSourceV2Relation] = {
    val cachedPlans = cachedData.map(cd => stripRootSubqueryAliases(cd.plan))
    cachedPlans.collectFirst {
      case r: DataSourceV2Relation
          if !r.table.isInstanceOf[RelationCacheIneligible] &&
            r.catalog.contains(catalog) &&
            r.identifier.contains(ident) &&
            r.timeTravelSpec.isEmpty &&
            tableId.forall(_ == r.table.id) &&
            CatalogV2Util.extractTableStateOptions(catalog, r.options) == stateOptions =>
        r
    }
  }

  /**
   * Optionally returns cached data for the given [[Dataset]]
   */
  def lookupCachedData(query: Dataset[_]): Option[CachedData] = {
    lookupCachedDataInternal(query.queryExecution.normalized)
  }

  /**
   * Optionally returns cached data for the given [[LogicalPlan]]. The given plan will be normalized
   * before being used further.
   */
  def lookupCachedData(session: SparkSession, plan: LogicalPlan): Option[CachedData] = {
    val normalized = QueryExecution.normalize(session, plan)
    lookupCachedDataInternal(normalized)
  }

  /**
   * Optionally returns cached data for the given [[Dataset]]. When no entry matches it as it is,
   * also matches an entry built with the other value of a read mode setting, see
   * [[matchesAcrossReadModes]].
   */
  private[sql] def lookupCachedDataAcrossReadModes(query: Dataset[_]): Option[CachedData] = {
    val plan = query.queryExecution.normalized
    lookupCachedDataInternal(plan).orElse {
      val matches = matchesAcrossReadModes(plan)((entryPlan, isTarget) => isTarget(entryPlan))
      cachedData.find(cd => matches(cd.plan))
    }
  }

  private def lookupCachedDataInternal(
      plan: LogicalPlan,
      canUse: CachedData => Boolean = _ => true,
      entries: IndexedSeq[CachedData] = cachedData): Option[CachedData] = {
    val result = entries.find(cd => plan.sameResult(cd.plan) && canUse(cd))
    if (result.isDefined) {
      CacheManager.logCacheOperation(log"Dataframe cache hit for input plan:" +
        log"\n${MDC(QUERY_PLAN, plan)} matched with cache entry:" +
        log"${MDC(DATAFRAME_CACHE_ENTRY, result.get)}")
    }
    result
  }

  // Decides whether the cached entry can be substituted into a plan being executed inside
  // the given transaction. Collects only the scans whose table belongs to the transaction's
  // catalog and asks the connector whether reusing the cached snapshot is compatible with its
  // isolation contract. Note, this function has a side effect of mutating the read set of the
  // connector.
  private def validateCachedEntryForTransaction(cd: CachedData, txn: Transaction): Boolean = {
    val txnCatalogName = txn.catalog().name()
    def collectRelations(plan: LogicalPlan): Seq[DataSourceV2Relation] = {
      plan.collectWithSubqueries {
        case cached: InMemoryRelation => collectRelations(cached.cacheBuilder.logicalPlan)
        case r: DataSourceV2Relation if r.catalog.exists(_.name() == txnCatalogName) => Seq(r)
      }.flatten
    }
    val txnTables = collectRelations(cd.cachedRepresentation.cacheBuilder.logicalPlan)
      .map(_.table).toSet
    if (txnTables.isEmpty) return true

    val visited = Collections.newSetFromMap(new IdentityHashMap[SparkPlan, java.lang.Boolean])
    def collectScans(plan: SparkPlan): Seq[Scan] = {
      if (!visited.add(plan)) return Seq.empty
      collectWithSubqueries(plan) {
        case cached: InMemoryTableScanExec => collectScans(cached.relation.cachedPlan)
        case b: BatchScanExec if txnTables.contains(b.table) => Seq(b.scan)
      }.flatten
    }
    val scans = collectScans(cd.cachedRepresentation.cacheBuilder.cachedPlan)
    scans.nonEmpty && txn.registerScans(scans.toArray)
  }

  /**
   * Replaces segments of the given logical plan with cached versions where possible. The input
   * plan must be normalized.
   *
   * @param plan   the plan to rewrite.
   * @param canUse predicate filtering which cached entries are eligible for substitution.
   *               Defaults to accepting any entry.
   */
  private[sql] def useCachedData(
      plan: LogicalPlan,
      canUse: CachedData => Boolean = _ => true): LogicalPlan =
    useCachedEntries(plan, canUse, cachedData)

  // `entries` is one read of the cache list, which another thread may replace meanwhile, so that
  // an entry that is used is also one that the lookup sides were protected from.
  private def useCachedEntries(
      plan: LogicalPlan,
      canUse: CachedData => Boolean,
      entries: IndexedSeq[CachedData]): LogicalPlan = {
    // An external lookup join reads its lookup side by lookups. If cached data replaced that side
    // or a CTE definition that it reads, the join would silently read the cached data instead, or
    // fail.
    // TODO: protect only the lookup side's path, so that the other readers of a CTE definition
    //   that a lookup side reads keep using cached data. Today the whole definition is skipped.
    val lookupSidePlans =
      if (entries.isEmpty) Nil else ExternalLookupJoinEligibility.lookupSidePlans(plan)
    // The planner needs the relation of a DELETE target, so do not replace it with cached data.
    // The subqueries of its condition still get cached data below.
    // An UPDATE or a MERGE that was not rewritten as a row-level operation does not run, so
    // nothing under it needs cached data. The planner only rejects it, and it needs the relation
    // of the target to name the table.
    val newPlan = plan.transformDownWithPruning(node => !node.isInstanceOf[DeleteFromTable] &&
        !node.isInstanceOf[UpdateTable] && !node.isInstanceOf[MergeIntoTable] &&
        !lookupSidePlans.exists(_ eq node)) {
      case command: Command => command

      case currentFragment =>
        lookupCachedDataInternal(currentFragment, canUse, entries).map { cached =>
          // After cache lookup, we should still keep the hints from the input plan.
          val hints = EliminateResolvedHint.extractHintsFromPlan(currentFragment)._2
          val cachedPlan = cached.cachedRepresentation.withOutput(currentFragment.output)
          // The returned hint list is in top-down order, we should create the hint nodes from
          // right to left.
          hints.foldRight[LogicalPlan](cachedPlan) { case (hint, p) =>
            ResolvedHint(p, hint)
          }
        }.getOrElse(currentFragment)
    }

    val result = newPlan.transformAllExpressionsWithPruning(_.containsPattern(PLAN_EXPRESSION)) {
      case s: SubqueryExpression => s.withNewPlan(useCachedEntries(s.plan, canUse, entries))
    }

    if (result.fastEquals(plan)) {
      CacheManager.logCacheOperation(
        log"Dataframe cache miss for input plan:\n${MDC(QUERY_PLAN, plan)}")
      CacheManager.logCacheOperation(log"Last 20 Dataframe cache entry logical plans:\n" +
        log"[${MDC(DATAFRAME_CACHE_ENTRY, entries.take(20).map(_.plan).mkString(",\n"))}]")
    } else {
      CacheManager.logCacheOperation(log"Dataframe cache hit plan change summary:\n" +
        log"${MDC(
          QUERY_PLAN_COMPARISON, sideBySide(plan.treeString, result.treeString).mkString("\n"))}")
    }
    result
  }

  /** Transaction-aware variant of [[useCachedData]]. */
  private[sql] def useCachedData(plan: LogicalPlan, txn: Transaction): LogicalPlan =
    useCachedData(plan, validateCachedEntryForTransaction(_, txn))

  /**
   * Tries to re-cache all the cache entries that contain `resourcePath` in one or more
   * `HadoopFsRelation` node(s) as part of its logical plan.
   */
  def recacheByPath(spark: SparkSession, resourcePath: String): Unit = {
    val path = new Path(resourcePath)
    val fs = path.getFileSystem(spark.sessionState.newHadoopConf())
    recacheByPath(spark, path, fs)
  }

  /**
   * Tries to re-cache all the cache entries that contain `resourcePath` in one or more
   * `HadoopFsRelation` node(s) as part of its logical plan.
   */
  def recacheByPath(spark: SparkSession, resourcePath: Path, fs: FileSystem): Unit = {
    recacheByPath(spark, resourcePath, fs, includeTimeTravel = true)
  }

  /**
   * Tries to re-cache matching entries whose logical plans contain a file-backed relation under
   * `resourcePath`. If `includeTimeTravel` is false, immutable time-travel relations are ignored
   * when deciding whether an entry must be re-cached; another matching live relation in the same
   * plan can still trigger re-caching.
   */
  def recacheByPath(
      spark: SparkSession,
      resourcePath: Path,
      fs: FileSystem,
      includeTimeTravel: Boolean): Unit = {
    val qualifiedPath = fs.makeQualified(resourcePath)
    // Cache entries can share a file index, so each index is refreshed once per call. That is
    // enough, because the condition runs for every entry before any matched entry is rebuilt.
    // Indexes are compared by reference: InMemoryFileIndex equality compares root paths only.
    val refreshedIndexes =
      Collections.newSetFromMap(new IdentityHashMap[FileIndex, java.lang.Boolean])
    recacheByCondition(
      spark,
      entry => lookupAndRefresh(entry.plan, fs, qualifiedPath, includeTimeTravel, refreshedIndexes))
  }

  /**
   * Searches `plan`, including its subqueries, for the
   * [[org.apache.spark.sql.execution.datasources.FileIndex]] of file-backed relations under
   * `qualifiedPath`, refreshes each matching index that is not in `refreshedIndexes` yet, and
   * returns whether any was found. Unless `includeTimeTravel` is true, relations pinned to a
   * time-travel version are neither found nor refreshed. Every match is refreshed because the
   * rebuilt cache entry reuses these indexes. Each distinct index in `plan` is checked against
   * the path and the time-travel rule at most once, and an index already in `refreshedIndexes`
   * passed that check for an earlier entry of the same `recacheByPath` call.
   */
  private def lookupAndRefresh(
      plan: LogicalPlan,
      fs: FileSystem,
      qualifiedPath: Path,
      includeTimeTravel: Boolean,
      refreshedIndexes: java.util.Set[FileIndex]): Boolean = {
    def fileIndexOf(node: LogicalPlan): Option[FileIndex] = node match {
      case lr: LogicalRelation => lr.relation match {
        case hr: HadoopFsRelation => Some(hr.location)
        case _ => None
      }

      case relation @ ExtractV2Table(fileTable: FileTable)
          if includeTimeTravel || relation.timeTravelSpec.isEmpty =>
        Some(fileTable.fileIndex)

      case _ => None
    }

    val seenIndexes = Collections.newSetFromMap(new IdentityHashMap[FileIndex, java.lang.Boolean])
    val fileIndexes = (plan +: subqueryPlans(plan)).flatMap(_.flatMap(fileIndexOf)).filter {
      fileIndex => seenIndexes.add(fileIndex) && (refreshedIndexes.contains(fileIndex) ||
        needToRefresh(fileIndex, fs, qualifiedPath, includeTimeTravel))
    }
    fileIndexes.foreach { fileIndex =>
      if (refreshedIndexes.add(fileIndex)) fileIndex.refresh()
    }
    fileIndexes.nonEmpty
  }

  /**
   * Returns whether the given [[FileIndex]] must be refreshed: one of its root paths is a
   * subdirectory of `qualifiedPath`, and either `includeTimeTravel` is true or the index is not
   * an immutable time-travel snapshot.
   */
  private def needToRefresh(
      fileIndex: FileIndex,
      fs: FileSystem,
      qualifiedPath: Path,
      includeTimeTravel: Boolean): Boolean = {
    (includeTimeTravel || !fileIndex.isTimeTravel) &&
      fileIndex.rootPaths
        .map(_.makeQualified(fs.getUri, fs.getWorkingDirectory))
        .exists(isSubDir(qualifiedPath, _))
  }

  /**
   * Checks if the given child path is a sub-directory of the given parent path.
   * @param qualifiedPathChild:
   *   Fully qualified child path
   * @param qualifiedPathParent:
   *   Fully qualified parent path.
   * @return
   *   True if the child path is a sub-directory of the given parent path. Otherwise, false.
   */
  def isSubDir(qualifiedPathParent: Path, qualifiedPathChild: Path): Boolean = {
    Iterator
      .iterate(qualifiedPathChild)(_.getParent)
      .takeWhile(_ != null)
      .exists(_.equals(qualifiedPathParent))
  }

  /**
   * If `CAN_CHANGE_CACHED_PLAN_OUTPUT_PARTITIONING` is disabled, return the session with disabled
   * `ADAPTIVE_EXECUTION_APPLY_FINAL_STAGE_SHUFFLE_OPTIMIZATIONS` and
   * `PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED`.
   * `AUTO_BUCKETED_SCAN_ENABLED` is always disabled.
   */
  private def getOrCloneSessionWithConfigsOff(session: SparkSession): SparkSession = {
    // Bucketed scan only has one time overhead but can have multi-times benefits in cache,
    // so we always do bucketed scan in a cached plan.
    // Cache hits bypass shuffle readers. Materialize caches with regular shuffles so a
    // partially evicted cache can recompute only its missing partitions safely.
    var disableConfigs = Seq(
      SQLConf.AUTO_BUCKETED_SCAN_ENABLED, SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED)
    if (!session.sessionState.conf.getConf(SQLConf.CAN_CHANGE_CACHED_PLAN_OUTPUT_PARTITIONING)) {
      // Allowing changing cached plan output partitioning might lead to regression as it introduces
      // extra shuffle
      disableConfigs ++= Seq(
        SQLConf.ADAPTIVE_EXECUTION_APPLY_FINAL_STAGE_SHUFFLE_OPTIMIZATIONS,
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED)
    }
    SparkSession.getOrCloneSessionWithConfigsOff(session, disableConfigs)
  }
}

object CacheManager extends Logging {
  def logCacheOperation(f: => MessageWithContext): Unit = {
    logBasedOnLevel(SQLConf.get.dataframeCacheLogLevel)(f)
  }
}
