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

package org.apache.spark.sql.internal

import java.util.{Locale, Properties, TimeZone}
import java.util
import java.util.concurrent.{ConcurrentHashMap, TimeUnit}
import java.util.concurrent.atomic.AtomicReference
import java.util.regex.Pattern

import scala.collection.immutable
import scala.jdk.CollectionConverters._
import scala.util.Try
import scala.util.control.NonFatal
import scala.util.matching.Regex

import org.apache.avro.file.CodecFactory
import org.apache.hadoop.fs.Path
import org.apache.hadoop.mapreduce.OutputCommitter
import org.slf4j.event.Level

import org.apache.spark.{ErrorMessageFormat, SparkConf, SparkContext, SparkException, SparkIllegalArgumentException, TaskContext}
import org.apache.spark.config.ConfigRegistry
import org.apache.spark.config.protobuf.Mutability
import org.apache.spark.internal.Logging
import org.apache.spark.internal.config.{ConfigBindingPolicy, _}
import org.apache.spark.internal.io.FileCommitProtocol
import org.apache.spark.io.CompressionCodec
import org.apache.spark.network.util.ByteUnit
import org.apache.spark.sql.catalyst.ScalaReflection
import org.apache.spark.sql.catalyst.analysis.{Analyzer, HintErrorLogger, Resolver}
import org.apache.spark.sql.catalyst.expressions.CodegenObjectFactoryMode
import org.apache.spark.sql.catalyst.expressions.codegen.CodeGenerator
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.logical.HintErrorHandler
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.connector.catalog.CatalogManager.SESSION_CATALOG_NAME
import org.apache.spark.sql.connector.catalog.PathElement.PathRef
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.types.{AtomicType, TimestampNTZType, TimestampType}
import org.apache.spark.storage.{StorageLevel, StorageLevelMapper}
import org.apache.spark.unsafe.array.ByteArrayMethods
import org.apache.spark.util.{HadoopFSUtils, Utils, VersionUtils}

////////////////////////////////////////////////////////////////////////////////////////////////////
// This file defines the configuration options for Spark SQL.
////////////////////////////////////////////////////////////////////////////////////////////////////


object SQLConf {

  private[this] val sqlConfEntriesUpdateLock = new Object

  // Concurrent map so registration does not copy the whole registry and reads stay lock-free.
  private[this] val sqlConfEntries = new ConcurrentHashMap[String, ConfigEntry[_]]()

  // Advanced after every `sqlConfEntries` update, so a reader that sees a version also sees the
  // entries it counts.
  @volatile
  private[this] var sqlConfEntriesVersion: Long = 0L

  private[this] val staticConfKeysUpdateLock = new Object

  @volatile
  private[this] var staticConfKeys: util.Set[String] = util.Set.of()

  private def register(entry: ConfigEntry[_]): Unit = sqlConfEntriesUpdateLock.synchronized {
    require(!sqlConfEntries.containsKey(entry.key),
      s"Duplicate SQLConfigEntry. ${entry.key} has been registered")
    require(!ConfigRegistry.containsConfig(entry.key),
      s"${entry.key} is defined in a .textproto config file. " +
        s"Use buildConfFromConfigFile instead of buildConf.")
    sqlConfEntries.put(entry.key, entry)
    sqlConfEntriesVersion += 1
  }

  // For testing only
  private[sql] def unregister(entry: ConfigEntry[_]): Unit = sqlConfEntriesUpdateLock.synchronized {
    sqlConfEntries.remove(entry.key)
    sqlConfEntriesVersion += 1
  }

  private def configEntriesVersion: Long = sqlConfEntriesVersion

  /**
   * The subset of `allConfs` that follows the active session into view and SQL function body
   * confs, as decided by `Analyzer.bodyFollowsCaller`.
   *
   * Depends on the registered SQL config entries, so a config from a lazily-loaded module (e.g.
   * sql/hive) is retained only after its holding object is initialized. Proto-defined entries are
   * all registered when `ConfigEntry` loads, and a replacement entry (e.g. from `checkValue`)
   * takes its binding policy from the same proto.
   *
   * `Analyzer.retainResolutionConfigsForAnalysis` applies the same predicate directly while
   * `ANALYZER_MEMOIZE_RETAINED_RESOLUTION_CONFIGS` is off.
   */
  private def filterRetainedResolutionConfigs(
      allConfs: scala.collection.Map[String, String]): util.Map[String, String] = {
    val retained = new util.HashMap[String, String]()
    allConfs.foreach { case (key, value) =>
      if (Analyzer.bodyFollowsCaller(key)) {
        retained.put(key, value)
      }
    }
    util.Collections.unmodifiableMap[String, String](retained)
  }

  /** A `filterRetainedResolutionConfigs` result and the versions of its inputs. */
  private case class RetainedResolutionConfigsMemo(
      settingsVersion: Long,
      entriesVersion: Long,
      retained: util.Map[String, String]) {
    // Retained values can include catalog credentials (`spark.sql.catalog.*`).
    override def toString: String = s"RetainedResolutionConfigsMemo(settingsVersion=" +
      s"$settingsVersion, entriesVersion=$entriesVersion, keys=${retained.size})"
  }

  // ConcurrentHashMap rejects null keys; treat a null key as unregistered.
  private[this] def registeredEntry(key: String): ConfigEntry[_] =
    if (key == null) null else sqlConfEntries.get(key)

  private[internal] def getConfigEntry(key: String): ConfigEntry[_] = {
    Option(registeredEntry(key)).getOrElse(ConfigEntry.findProtoDefinedEntry(key))
  }

  private[sql] def isSessionBindingPolicy(key: String): Boolean = {
    Option(getConfigEntry(key)).exists { entry =>
      entry.bindingPolicy.contains(ConfigBindingPolicy.SESSION) ||
        entry.bindingPolicy.contains(ConfigBindingPolicy.NOT_APPLICABLE)
    }
  }

  // TODO: once all configs are migrated to textproto, this can be replaced by
  //  ConfigEntry.listAllEntries() and callers can filter by config properties.
  private[sql] def getConfigEntries(): util.Collection[ConfigEntry[_]] = {
    // Lazy concatenating view - no intermediate allocation
    new util.AbstractCollection[ConfigEntry[_]]() {
      private lazy val protoConfigs = ConfigEntry.listAllProtoDefinedConfigs()

      override def iterator(): util.Iterator[ConfigEntry[_]] = {
        val first = sqlConfEntries.values().iterator()
        val second = protoConfigs.iterator()
        new util.Iterator[ConfigEntry[_]]() {
          override def hasNext: Boolean = first.hasNext || second.hasNext
          override def next(): ConfigEntry[_] =
            if (first.hasNext) first.next() else second.next()
        }
      }

      override def size(): Int = sqlConfEntries.size() + protoConfigs.size()
    }
  }

  private[internal] def containsConfigEntry(entry: ConfigEntry[_]): Boolean = {
    getConfigEntry(entry.key) == entry
  }

  private[sql] def containsConfigKey(key: String): Boolean = {
    registeredEntry(key) != null || ConfigRegistry.containsConfig(key)
  }

  def registerStaticConfigKey(key: String): Unit = staticConfKeysUpdateLock.synchronized {
    val updated = new util.HashSet[String](staticConfKeys)
    updated.add(key)
    staticConfKeys = updated
  }

  def isStaticConfigKey(key: String): Boolean = {
    staticConfKeys.contains(key) ||
      Option(ConfigRegistry.getConfig(key)).exists(_.getMutability == Mutability.MUTABILITY_STATIC)
  }

  def buildConf(key: String): ConfigBuilder = ConfigBuilder(key).onCreate(register)

  def buildConfFromConfigFile[T](key: String): ProtoBackedConfigEntry[T] = {
    Option(ConfigEntry.findProtoBackedEntry(key)).map(_.asInstanceOf[ProtoBackedConfigEntry[T]])
      .getOrElse {
        if (ConfigRegistry.containsConfig(key)) {
          // The key is defined in a .textproto file but has no default value, so it is backed by
          // a ProtoBackedOptionalConfigEntry. Such configs must be accessed via getConfByKeyStrict.
          throw SparkException.internalError(
            s"Config entry $key has no default value; use getConfByKeyStrict to read it.")
        } else {
          throw SparkException.internalError(s"Config entry $key not found in ConfigRegistry")
        }
      }
  }

  def buildStaticConf(key: String): ConfigBuilder = {
    ConfigBuilder(key).onCreate { entry =>
      SQLConf.registerStaticConfigKey(entry.key)
      SQLConf.register(entry)
    }
  }

  /**
   * Merge all non-static configs to the SQLConf. For example, when the 1st [[SparkSession]] and
   * the global [[SharedState]] have been initialized, all static configs have taken affect and
   * should not be set to other values. Other later created sessions should respect all static
   * configs and only be able to change non-static configs.
   */
  private[sql] def mergeNonStaticSQLConfigs(
      sqlConf: SQLConf,
      configs: Map[String, String]): Unit = {
    for ((k, v) <- configs if !isStaticConfigKey(k)) {
      sqlConf.setConfString(k, v)
    }
  }

  /**
   * Extract entries from `SparkConf` and put them in the `SQLConf`
   */
  private[sql] def mergeSparkConf(sqlConf: SQLConf, sparkConf: SparkConf): Unit = {
    sparkConf.getAll.foreach { case (k, v) =>
      sqlConf.setConfString(k, v)
    }
  }

  /**
   * Default config. Only used when there is no active SparkSession for the thread.
   * See [[get]] for more information.
   */
  private lazy val fallbackConf = new ThreadLocal[SQLConf] {
    override def initialValue: SQLConf = new SQLConf
  }

  /** See [[get]] for more information. */
  def getFallbackConf: SQLConf = fallbackConf.get()

  private lazy val existingConf = new ThreadLocal[SQLConf] {
    override def initialValue: SQLConf = null
  }

  /**
   * Returns the [[SQLConf]] installed by an outer [[withExistingConf]] scope, or [[None]] if
   * there is no such scope. Unlike [[get]], this peeks directly at the threadlocal so callers
   * can distinguish "no outer scope" from "outer scope happens to install the same conf".
   */
  def getExistingConfIfSet: Option[SQLConf] = Option(existingConf.get())

  def withExistingConf[T](conf: SQLConf)(f: => T): T = {
    val old = existingConf.get()
    existingConf.set(conf)
    try {
      f
    } finally {
      if (old != null) {
        existingConf.set(old)
      } else {
        existingConf.remove()
      }
    }
  }

  /**
   * Defines a getter that returns the SQLConf within scope.
   * See [[get]] for more information.
   */
  private val confGetter = new AtomicReference[() => SQLConf](() => fallbackConf.get())

  /**
   * Sets the active config object within the current scope.
   * See [[get]] for more information.
   */
  def setSQLConfGetter(getter: () => SQLConf): Unit = {
    confGetter.set(getter)
  }

  // Make sure SqlApiConf is always in sync with SQLConf. SqlApiConf will always try to
  // load SqlConf to make sure both classes are in sync from the get go.
  SqlApiConfHelper.setConfGetter(() => SQLConf.get)

  /**
   * Returns the active config object within the current scope. If there is an active SparkSession,
   * the proper SQLConf associated with the thread's active session is used. If it's called from
   * tasks in the executor side, a SQLConf will be created from job local properties, which are set
   * and propagated from the driver side, unless a `SQLConf` has been set in the scope by
   * `withExistingConf` as done for propagating SQLConf for operations performed on RDDs created
   * from DataFrames.
   *
   * The way this works is a little bit convoluted, due to the fact that config was added initially
   * only for physical plans (and as a result not in sql/catalyst module).
   *
   * The first time a SparkSession is instantiated, we set the [[confGetter]] to return the
   * active SparkSession's config. If there is no active SparkSession, it returns using the thread
   * local [[fallbackConf]]. The reason [[fallbackConf]] is a thread local (rather than just a conf)
   * is to support setting different config options for different threads so we can potentially
   * run tests in parallel. At the time this feature was implemented, this was a no-op since we
   * run unit tests (that does not involve SparkSession) in serial order.
   */
  def get: SQLConf = {
    if (Utils.isInRunningSparkTask) {
      val conf = existingConf.get()
      if (conf != null) {
        conf
      } else {
        new ReadOnlySQLConf(TaskContext.get())
      }
    } else {
      val isSchedulerEventLoopThread = SparkContext.getActive
        .flatMap { sc => Option(sc.dagScheduler) }
        .map(_.eventProcessLoop.eventThread)
        .exists(_.threadId == Thread.currentThread().threadId)
      if (isSchedulerEventLoopThread) {
        // DAGScheduler event loop thread does not have an active SparkSession, the `confGetter`
        // will return `fallbackConf` which is unexpected. Here we require the caller to get the
        // conf within `withExistingConf`, otherwise fail the query.
        val conf = existingConf.get()
        if (conf != null) {
          conf
        } else if (Utils.isTesting) {
          throw QueryExecutionErrors.cannotGetSQLConfInSchedulerEventLoopThreadError()
        } else {
          confGetter.get()()
        }
      } else {
        val conf = existingConf.get()
        if (conf != null) {
          conf
        } else {
          confGetter.get()()
        }
      }
    }
  }

  val ALLOW_CREATING_UDT_FROM_STRING =
    buildConf(SqlApiConfHelper.ALLOW_CREATING_UDT_FROM_STRING)
      .doc("When true, Spark loads and instantiates the UserDefinedType class named in a schema " +
        "string (for example the schema stored in Parquet/ORC file metadata) while inferring or " +
        "parsing a schema. Because the class name is taken from the data being read, a crafted " +
        "file can make Spark load an arbitrary class from the classpath. Set this to false to " +
        "block loading UDT classes by name, optionally allowing specific classes via " +
        s"'${SqlApiConfHelper.ALLOWED_DYNAMIC_UDT_CLASSES}'.")
      .version("4.1.3")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val ALLOWED_DYNAMIC_UDT_CLASSES =
    buildConf(SqlApiConfHelper.ALLOWED_DYNAMIC_UDT_CLASSES)
      .doc(s"When '${SqlApiConfHelper.ALLOW_CREATING_UDT_FROM_STRING}' is false, UserDefinedType " +
        "classes listed here (by fully qualified class name) may still be loaded and " +
        "instantiated from a schema string. Has no effect when UDT loading is enabled.")
      .version("4.1.3")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .stringConf
      .toSequence
      .createWithDefault(Nil)

  val PREFER_COLUMN_OVER_LCA_IN_ARRAY_INDEX =
    buildConf("spark.sql.analyzer.preferColumnOverLcaInArrayIndex")
      .internal()
      .version("4.1.0")
      .doc(
        "When true, prefer the column from the underlying relation over the lateral column alias " +
        "reference with the same name (see SPARK-53734).")
      .booleanConf
      .createWithDefault(true)

  val PREFER_GENERATOR_ALIAS_OVER_OUTER_REFERENCE_AND_VARIABLE =
    buildConf("spark.sql.analyzer.preferGeneratorAliasOverOuterReferenceAndVariable")
      .internal()
      .version("4.4.0")
      .doc(
        "When true, a column in a SELECT list, including the list of the `|> SELECT` and " +
        "`|> EXTEND` pipe operators, that references the output of a preceding generator in the " +
        "same list, such as `tag` in `SELECT explode(tags) AS tag, upper(tag)`, or `col`, the " +
        "default output name of `explode` without an alias, in " +
        "`SELECT explode(tags), upper(col)`, is resolved to the generator output, even if an " +
        "outer query column, a SQL function parameter, or a SQL variable has the same name. " +
        "A SELECT list with aggregation is not affected, as it can not reference the generator " +
        "output. A generator call that cannot be recognized before it is resolved, such as " +
        "`builtin.explode` or a call to a temporary or persistent generator function, is " +
        "covered only when it has a multi-alias, or a single alias while " +
        "spark.sql.lateralColumnAlias.enableImplicitResolution is true. " +
        "When false, it is resolved to the outer query column, the SQL function parameter, or " +
        "the SQL variable.")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val DONT_DEDUPLICATE_EXPRESSION_IF_EXPR_ID_IN_OUTPUT =
    buildConf("spark.sql.analyzer.dontDeduplicateExpressionIfExprIdInOutput")
      .internal()
      .version("4.1.0")
      .doc(
        "DeduplicateRelations shouldn't remap expressions to new ExprIds if old ExprId still " +
        "exists in output.")
      .booleanConf
      .createWithDefault(true)

  val UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED =
    buildConf("spark.sql.analyzer.unionIsResolvedWhenDuplicatesPerChildResolved")
      .internal()
      .version("4.1.0")
      .doc(
        "When true, union should only be resolved once there are no duplicate attributes in " +
        "each branch.")
      .booleanConf
      .createWithDefault(true)

  val EXPAND_TAG_PASSTHROUGH_DUPLICATES_ENABLED =
    buildConf("spark.sql.analyzer.expandTagPassthroughDuplicates")
      .internal()
      .version("4.2.0")
      .doc(
        "When true, Expand tags pass-through child attributes that share a name with a " +
        "grouping attribute using __is_duplicate metadata, so that name-based resolution " +
        "against the Expand output does not produce AMBIGUOUS_REFERENCE errors.")
      .booleanConf
      .createWithDefault(true)

  val LOWER_EMPTY_GROUPING_SET_TO_GLOBAL_AGGREGATE =
    buildConf("spark.sql.analyzer.lowerEmptyGroupingSetToGlobalAggregate.enabled")
      .internal()
      .version("4.2.0")
      .doc(
        "When true, a grand-total GROUP BY GROUPING SETS (()) (and the equivalent empty " +
        "CUBE() / ROLLUP()) is lowered to a global aggregate during analysis, so it returns " +
        "one row over empty input, matching an aggregation with no GROUP BY clause. When false, " +
        "falls back to the legacy Expand-based lowering that returns no rows over empty input.")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val ONLY_NECESSARY_AND_UNIQUE_METADATA_COLUMNS =
    buildConf("spark.sql.analyzer.uniqueNecessaryMetadataColumns")
      .internal()
      .version("4.1.0")
      .doc(
        "When this conf is enabled, AddMetadataColumns rule should only add necessary metadata " +
        "columns and only if those columns are not already present in the project list.")
      .booleanConf
      .createWithDefault(true)

  val SUBQUERY_ALIAS_ALWAYS_PROPAGATE_METADATA_COLUMNS =
    buildConf("spark.sql.analyzer.subqueryAliasAlwaysPropagateMetadataColumns")
      .internal()
      .version("4.2.0")
      .doc(
        "When true, SubqueryAlias always propagates metadata columns from its child. " +
        "When false, SubqueryAlias only propagates metadata columns if the child is a " +
        "LeafNode or another SubqueryAlias (legacy behavior).")
      .booleanConf
      .createWithDefault(true)

  val STRICT_DATAFRAME_COLUMN_RESOLUTION =
    buildConf("spark.sql.analyzer.strictDataFrameColumnResolution")
      .internal()
      .version("4.2.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .doc(
        "When true (default), enforce strict resolution of Spark Connect DataFrame columns " +
        "(UnresolvedAttribute carrying a plan id tag) via plan-id-based resolution. When " +
        "false, also try name-based resolution as a fallback for tagged attributes.")
      .booleanConf
      .createWithDefault(true)

  val BLOCK_CREATE_TEMP_TABLE_USING_PROVIDER =
    buildConf("spark.sql.legacy.blockCreateTempTableUsingProvider")
      .doc("If enabled, we fail legacy CREATE TEMPORARY TABLE ... USING provider during parsing.")
      .internal()
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val ANALYZER_MAX_ITERATIONS = buildConf("spark.sql.analyzer.maxIterations")
    .internal()
    .doc("The max number of iterations the analyzer runs.")
    .version("3.0.0")
    .intConf
    .createWithDefault(100)

  val ANALYZER_SINGLE_PASS_RESOLVER_ENABLED =
    buildConf("spark.sql.analyzer.singlePassResolver.enabled")
      .internal()
      .doc(
        "When true, use the single-pass Resolver instead of the fixed-point Analyzer. " +
        "This is an alternative Analyzer framework, which resolves the parsed logical plan in a " +
        "single post-order traversal. It uses ExpressionResolver to resolve expressions and " +
        "NameScope to control the visibility of names. In contrast to the current fixed-point " +
        "framework, subsequent in-tree traversals are disallowed. Most of the fixed-point " +
        "Analyzer code is reused in the form of specific node transformation functions " +
        "(AliasResolution.resolve, FunctionResolution.resolveFunction, etc). " +
        "This feature is currently under development."
      )
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY =
    buildConf("spark.sql.analyzer.singlePassResolver.enabledTentatively")
      .internal()
      .doc(
        "When true, use the single-pass Resolver instead of the fixed-point Analyzer only if " +
        "a SQL query or a DataFrame program is fully supported by the single-pass Analyzer. " +
        "This is an alternative Analyzer framework, which resolves the parsed logical plan in a " +
        "single post-order traversal. It uses ExpressionResolver to resolve expressions and " +
        "NameScope to control the visibility of names. In contrast to the current fixed-point " +
        "framework, subsequent in-tree traversals are disallowed. Most of the fixed-point " +
        "Analyzer code is reused in the form of specific node transformation functions " +
        "(AliasResolution.resolve, FunctionResolution.resolveFunction, etc)." +
        "This feature is currently under development."
      )
      .version("4.1.0")
      .booleanConf
      .createWithDefault(Utils.isTesting)

  val ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER =
    buildConf("spark.sql.analyzer.singlePassResolver.dualRunWithLegacy")
      .internal()
      .doc(
        "When true, run both analyzers to check if single-pass Analyzer correctly produces " +
        "the same analyzed plan as the fixed-point Analyzer for the existing set of features " +
        "defined in the ResolverGuard. The single-pass enabled and enabledTentatively settings " +
        "must both be false for dual-run mode to take effect."
      )
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val ANALYZER_DUAL_RUN_RETURN_SINGLE_PASS_RESULT =
    buildConf("spark.sql.analyzer.singlePassResolver.returnSinglePassResultInDualRun")
      .internal()
      .doc(
        "When true, return the result of the single-pass resolver as the result of the dual run " +
        "analysis. Otherwise, return the result of the fixed-point analyzer. This only applies " +
        "when dual-run mode is active."
      )
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val ANALYZER_DUAL_RUN_SAMPLE_RATE =
    buildConf("spark.sql.analyzer.singlePassResolver.dualRunSampleRate")
      .internal()
      .doc(
        "Represents the rate of queries that will be run in both fixed-point and single-pass " +
        "mode (dual run). It should be taken into account that the sample rate is not a strict " +
        "percentage (in tests we don't sample). It is determined whether query should be run in " +
        "dual run mode by comparing a random value with the value of this flag."
      )
      .version("4.1.0")
      .doubleConf
      .createWithDefault(if (Utils.isTesting) 1.0 else 0.1)

  val ANALYZER_SINGLE_PASS_RESOLVER_EXPOSE_RESOLVER_GUARD_FAILURE =
    buildConf("spark.sql.analyzer.singlePassResolver.exposeResolverGuardFailure")
      .internal()
      .doc(
        "When true, any failure thrown from ResolverGuard will be exposed as a query failure. " +
        "Otherwise we just assume that the ResolverGuard returned false and the query is not " +
        "supported by the single-pass Analyzer. This applies to tentative and dual-run modes.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(Utils.isTesting)

  val ANALYZER_SINGLE_PASS_RESOLVER_PREVENT_USING_ALIASES_FROM_NON_DIRECT_CHILDREN =
    buildConf("spark.sql.analyzer.singlePassResolver.preventUsingAliasesFromNonDirectChildren")
      .internal()
      .doc("When true, in Sort/Having/Filter expressions allow replacing of these expressions " +
        "only with semantically equal aliased expressions from direct children. This is " +
        "necessary in order to stay compatible with fixed-point, but the functionality and " +
        "correctness remain the same. Because enabling this case would break some cases that " +
        "are supported in single-pass but not in fixed-point, this flag should only be used to " +
        "hide false positive logical plan mismatches during testing.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val ANALYZER_SINGLE_PASS_RESOLVER_VALIDATION_ENABLED =
    buildConf("spark.sql.analyzer.singlePassResolver.validationEnabled")
      .internal()
      .doc(
        "When true, validate the Resolver output with ResolutionValidator. " +
        "The ResolutionValidator validates the resolved logical plan tree in one pass " +
        "and asserts the internal contracts. It uses the ExpressionResolutionValidator " +
        "internally to validate resolved expression trees in the same manner."
      )
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val ANALYZER_SINGLE_PASS_RESOLVER_RELATION_BRIDGING_ENABLED =
    buildConf("spark.sql.analyzer.singlePassResolver.relationBridging.enabled")
      .internal()
      .doc(
        "When set to true, the single-pass Resolver will reuse the relation metadata that was " +
        "previously resolved in fixed-point run. This makes sense only in " +
        "ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER mode. In that case HybridAnalyzer " +
        "enables the AnalyzerBridgeState and passes it to the single-pass Analyzer after the " +
        "fixed-point run is complete. Single-pass Resolver uses this AnalyzerBridgeState to " +
        "construct a special RelationMetadataProvider implementation - " +
        "BridgedRelationMetadataProvider. This component simply reuses cached relation metadata " +
        "and avoids any blocking calls (catalog RPCs or table metadata reads)."
      )
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val ANALYZER_SINGLE_PASS_RESOLVER_THROW_FROM_RESOLVER_GUARD =
    buildConf("spark.sql.analyzer.singlePassResolver.throwFromResolverGuard")
      .internal()
      .doc(
        "When set to true, ResolverGuard will throw a descriptive error on unsupported features."
      )
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val ANALYZER_SINGLE_PASS_RESOLVER_RUN_EXTENDED_RESOLUTION_CHECKS =
    buildConf("spark.sql.analyzer.singlePassResolver.runExtendedResolutionChecks")
      .internal()
      .doc("When true, run `extendedResolutionChecks` after the main analysis.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  val ANALYZER_SINGLE_PASS_RESOLVER_RUN_HEAVY_EXTENDED_RESOLUTION_CHECKS =
    buildConf("spark.sql.analyzer.singlePassResolver.runHeavyExtendedResolutionChecks")
      .internal()
      .doc(
        "When true, run heavy `extendedResolutionChecks` after the main analysis. Otherwise skip " +
        "them. Heavy check either involves a network call changing external persistent storage, " +
        "or changes a global state. For example, `ViewSyncSchemaToMetaStore` calls alter table."
      )
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  val ANALYZER_SINGLE_PASS_RESOLVER_ENABLE_ASOF_JOIN_RESOLUTION =
    buildConf("spark.sql.analyzer.singlePassResolver.enableAsOfJoinResolution")
      .internal()
      .doc("When true, enables ASOF JOIN resolution in single-pass analyzer. " +
        "Otherwise, resolution falls back to fixed-point analyzer.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val ANALYZER_SINGLE_PASS_RESOLVER_ENABLE_OPTIONAL_REFERENCE_RESOLUTION =
    buildConf("spark.sql.analyzer.singlePassResolver.enableOptionalReferenceResolution")
      .internal()
      .doc("When true, enables resolution of optional column, field, and variable references " +
        "(for example `col?`) in single-pass analyzer. Otherwise, resolution falls back to " +
        "fixed-point analyzer.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val MULTI_COMMUTATIVE_OP_OPT_THRESHOLD =
    buildConf("spark.sql.analyzer.canonicalization.multiCommutativeOpMemoryOptThreshold")
      .internal()
      .doc("The minimum number of operands in a commutative expression tree to" +
        " invoke the MultiCommutativeOp memory optimization during canonicalization.")
      .version("3.4.0")
      .intConf
      .createWithDefault(3)

  val PRESERVE_ALIAS_METADATA_WHEN_COLLAPSING_PROJECTS =
    buildConf("spark.sql.optimizer.preserveAliasMetadataWhenCollapsingProjects")
    .internal()
    .doc("When true, make sure to explicitly copy the metadata of the aliases from lower " +
      "project list.")
    .version("4.1.0")
    .booleanConf
    .createWithDefault(true)

  val AVOID_DOUBLE_FILTER_EVAL =
    buildConf("spark.sql.optimizer.avoidDoubleFilterEval")
    .doc("When true avoid pushing expensive (UDF, etc.) filters down if it could result in" +
        "double evaluation. This was the behaviour prior to 3.X.")
    .version("4.2.0")
    .booleanConf
    .createWithDefault(true)

  val REGEX_PATTERN_COST_ESTIMATE_VERSION =
    buildConf("spark.sql.optimizer.regexPatternCostEstimateVersion")
    .internal()
    .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
    .doc(s"How ${AVOID_DOUBLE_FILTER_EVAL.key} decides whether a LIKE or RLIKE expression is " +
      "expensive, and whether RLIKE literal simplification is allowed. 0: every LIKE and RLIKE " +
      "expression is expensive, as in 4.2.0 for a subject that is not a literal. 1: only one " +
      "whose pattern is likely to be expensive to match. 2: as 1, and RLIKE literal " +
      "simplification is allowed when its own enablement setting is true. A streaming query " +
      "keeps the version recorded in its checkpoint, and one restarted from a checkpoint " +
      "without it uses 0.")
    .version("4.2.2")
    .intConf
    .checkValue(_ >= 0, "The version of the regex pattern cost estimate must be nonnegative.")
    .createWithDefault(2)

  val AVOID_DOUBLE_FILTER_EVAL_FOR_PYTHON_UDF =
    buildConf("spark.sql.optimizer.avoidDoubleFilterEvalForPythonUDF")
    .internal()
    .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
    .doc(s"When true, ${AVOID_DOUBLE_FILTER_EVAL.key} treats a Python UDF as expensive. When " +
      "false, a Python UDF is only as expensive as its arguments, as before 4.4.0. A streaming " +
      "query keeps the value recorded in its checkpoint, and one restarted from a checkpoint " +
      "without it uses false.")
    .version("4.4.0")
    .booleanConf
    .createWithDefault(true)

  val RLIKE_SIMPLIFICATION_ENABLED =
    buildConf("spark.sql.optimizer.rlikeSimplification.enabled")
    .doc("When true, Spark rewrites a non-null constant RLIKE pattern on a " +
      "UTF8_BINARY value into containment checks. A leading or trailing .* " +
      "on the pattern or on one alternative, and a plain outer group of " +
      "parentheses, are removed, and | separates literal alternatives. " +
      "Escapes, anchors, empty alternatives, and other constructs stay " +
      "regular expressions, as does a non-null pattern on any other " +
      "collation. Null patterns are not converted to containment checks. " +
      "Patterns over 4096 UTF-16 code units or with more than " +
      "64 alternatives stay regular expressions to bound expression and " +
      "generated-code growth. Several alternatives read " +
      "the value again, so only deterministic inputs that are cheap to " +
      "duplicate are rewritten. The rewrite also " +
      "requires spark.sql.optimizer.regexPatternCostEstimateVersion to be at " +
      "least 2, so a streaming query restarted from a checkpoint with an " +
      "earlier version keeps RLIKE. When false (default), RLIKE literal " +
      "simplification is disabled.")
    .version("4.5.0")
    .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
    .booleanConf
    .createWithDefault(false)

  val ATTEMPT_TRANSPILATION_OF_PYTHON_UDFS =
    buildConf("spark.sql.experimental.optimizer.transpilePyUDFs")
    .withBindingPolicy(ConfigBindingPolicy.SESSION)
    .doc("When true, attempt to transpile Python UDFs to Catalyst expressions. " +
        "Transpilation also requires ANSI mode (spark.sql.ansi.enabled=true) -- " +
        "the rewritten expressions target ANSI semantics, so with ANSI off the " +
        "transpiler falls back to interpreted Python and a warning is logged at " +
        "UDF construction. Transpiled UDFS attempt to match the Python functionality but " +
        "may not be 100% equivalent. Some known differences include: overflows from input types " +
        "(you can precast to decimal to avoid), type coercion on comparison, and implicit " +
        "returns. This initial version only works with non-Connect Spark; Spark Connect " +
        "support is to follow. This is an *experimental* feature."
    )
    .version("4.3.0")
    .booleanConf
    .createWithDefault(false)


  val PYTHON_UDF_TRANSPILERS =
    buildConf("spark.sql.experimental.optimizer.pyTranspilers")
    .withBindingPolicy(ConfigBindingPolicy.SESSION)
    .doc("Comma-separated list of Python transpilers to attempt, in order. " +
      "The first transpiler that successfully produces a Catalyst expression " +
      "is used. Default: catalyst.")
    .version("4.3.0")
    .stringConf
    .createWithDefault("catalyst")

  val PYTHON_UDF_TRANSPILE_NULL_STRICTNESS =
    buildConf("spark.sql.experimental.optimizer.transpileNullStrictness")
    .withBindingPolicy(ConfigBindingPolicy.SESSION)
    .doc("Controls how the Python UDF transpiler handles null/None semantics for ordering " +
      "comparisons (``<``, ``<=``, ``>``, ``>=``). Under ``strict`` (the default) a NULL " +
      "operand causes the expression to raise an error, matching Python's TypeError. Under " +
      "``loose`` a NULL operand silently propagates as NULL instead of raising, which allows " +
      "more UDFs to be transpiled at the cost of minor semantic divergence on NULL inputs.")
    .version("4.4.0")
    .stringConf
    .checkValue(
      v => v == "strict" || v == "loose",
      "Invalid value. Must be 'strict' or 'loose'.")
    .createWithDefault("strict")

  val OPTIMIZER_EXCLUDED_RULES = buildConf("spark.sql.optimizer.excludedRules")
    .doc("Configures a list of rules to be disabled in the optimizer, in which the rules are " +
      "specified by their rule names and separated by comma. It is not guaranteed that all the " +
      "rules in this configuration will eventually be excluded, as some rules are necessary " +
      "for correctness. The optimizer will log the rules that have indeed been excluded.")
    .version("2.4.0")
    .stringConf
    .createOptional

  val OPTIMIZER_MAX_ITERATIONS =
    buildConfFromConfigFile[Int]("spark.sql.optimizer.maxIterations")

  val OPTIMIZER_INSET_CONVERSION_THRESHOLD =
    buildConf("spark.sql.optimizer.inSetConversionThreshold")
      .internal()
      .doc("The threshold of set size for InSet conversion.")
      .version("2.0.0")
      .intConf
      .createWithDefault(10)

  val OPTIMIZER_INSET_SWITCH_THRESHOLD =
    buildConf("spark.sql.optimizer.inSetSwitchThreshold")
      .internal()
      .doc("Configures the max set size in InSet for which Spark will generate code with " +
        "switch statements. This is applicable only to bytes, shorts, ints, dates.")
      .version("3.0.0")
      .intConf
      .checkValue(threshold => threshold >= 0 && threshold <= 600, "The max set size " +
        "for using switch statements in InSet must be non-negative and less than or equal to 600")
      .createWithDefault(400)

  private val VALID_LOG_LEVELS: Array[String] = Level.values.map(_.toString)

  val PLAN_CHANGE_LOG_LEVEL = buildConf("spark.sql.planChangeLog.level")
    .internal()
    .doc("Configures the log level for logging the change from the original plan to the new " +
      s"plan after a rule or batch is applied. The value can be " +
      s"${VALID_LOG_LEVELS.mkString(", ")}.")
    .version("3.1.0")
    .withBindingPolicy(ConfigBindingPolicy.SESSION)
    .enumConf(classOf[Level])
    .createWithDefault(Level.TRACE)

  val PLAN_CHANGE_LOG_RULES = buildConf("spark.sql.planChangeLog.rules")
    .internal()
    .doc("Configures a list of rules for logging plan changes, in which the rules are " +
      "specified by their rule names and separated by comma.")
    .version("3.1.0")
    .stringConf
    .createOptional

  val PLAN_CHANGE_LOG_BATCHES = buildConf("spark.sql.planChangeLog.batches")
    .internal()
    .doc("Configures a list of batches for logging plan changes, in which the batches " +
      "are specified by their batch names and separated by comma.")
    .version("3.1.0")
    .stringConf
    .createOptional

  val PLAN_CHANGE_VALIDATION = buildConf("spark.sql.planChangeValidation")
    .internal()
    .doc("If true, Spark will validate all the plan changes made by analyzer/optimizer and other " +
      "catalyst rules, to make sure every rule returns a valid plan")
    .version("3.4.0")
    .booleanConf
    .createWithDefault(Utils.isTesting)

  val EXPRESSION_TREE_CHANGE_LOG_LEVEL = buildConf("spark.sql.expressionTreeChangeLog.level")
    .internal()
    .doc("Configures the log level for logging the change from the unresolved expression tree to " +
      "the resolved expression tree in the single-pass bottom-up Resolver. The value can be " +
      s"${VALID_LOG_LEVELS.mkString(", ")}.")
    .version("4.0.0")
    .withBindingPolicy(ConfigBindingPolicy.SESSION)
    .enumConf(classOf[Level])
    .createWithDefault(Level.TRACE)

  val NAME_RESOLUTION_LOG_LEVEL = buildConf("spark.sql.nameResolutionLog.level")
    .internal()
    .doc("Configures the log level for logging the name resolution in the single-pass bottom-up " +
      s"Resolver. The value can be ${VALID_LOG_LEVELS.mkString(", ")}.")
    .version("4.1.0")
    .enumConf(classOf[Level])
    .createWithDefault(Level.TRACE)

  val LIGHTWEIGHT_PLAN_CHANGE_VALIDATION = buildConf("spark.sql.lightweightPlanChangeValidation")
    .internal()
    .doc(s"Similar to ${PLAN_CHANGE_VALIDATION.key}, this validates plan changes and runs after " +
      s"every rule, however it is enabled by default and so it should be lightweight.")
    .version("4.0.0")
    .booleanConf
    .createWithDefault(true)

  val PLAN_CHANGE_VALIDATION_NULLABILITY =
    buildConf("spark.sql.planChangeValidation.nullability")
      .internal()
      .doc(s"When true, and ${PLAN_CHANGE_VALIDATION.key} is enabled, plan change validation " +
        "additionally checks that no operator references a child output attribute with a " +
        "narrower nullability than the child produces (declaring it non-nullable while the child " +
        "produces it as nullable). Such a mismatch is a latent plan-integrity defect that can " +
        "enable unsafe optimizations. The check runs only during plan change validation around " +
        "the optimizer, so nullability defects introduced during analysis are not caught. " +
        "Disabled by default because not all rules maintain precise nullability today; intended " +
        "to be enabled by targeted test suites.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val ALLOW_NAMED_FUNCTION_ARGUMENTS = buildConf("spark.sql.allowNamedFunctionArguments")
    .doc("If true, Spark will turn on support for named parameters for all functions that has" +
      " it implemented.")
    .version("3.5.0")
    .booleanConf
    .createWithDefault(true)

  val GEOSPATIAL_ENABLED =
    buildConf("spark.sql.geospatial.enabled")
      .internal()
      .doc("When true, enables geospatial types (GEOGRAPHY/GEOMETRY) and ST functions.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  val TIMESTAMP_NANOS_TYPES_ENABLED =
    buildConf("spark.sql.timestampNanosTypes.enabled")
      .internal()
      .doc("When true, allows nanosecond-capable timestamp types TIMESTAMP_NTZ(p) and " +
        "TIMESTAMP_LTZ(p) with fractional seconds precision p in [7, 9] at user-facing " +
        "entry points, including the SQL parser, schemas, and analyzed plans. This is a " +
        "preview feature under SPARK-56822 and may change in future releases. The default is " +
        "false in production; tests enable it by default via Utils.isTesting. " +
        "Unparameterized TIMESTAMP, TIMESTAMP_NTZ, and TIMESTAMP_LTZ remain microsecond " +
        "types. Enabling this flag does not guarantee full SQL support: casts, Parquet read, " +
        "typed literals, and other operations may still fail until their respective features " +
        "are implemented.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefaultFunction(() => Utils.isTesting)

  val VECTOR_TYPE_ENABLED =
    buildConf("spark.sql.vectorType.enabled")
      .internal()
      .doc("Enables VECTOR in SQL type declarations, casts, type conversions, and data source " +
        "and table schemas. This setting does not affect reading a valid schema from JSON.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val FILE_TYPE_ENABLED =
    buildConf("spark.sql.fileType.enabled")
      .internal()
      .doc("When true, the FILE data type is supported. This is a preview feature under " +
        "SPARK-59132 and may change in future releases. The default is false in production; " +
        "tests enable it by default via Utils.isTesting. This setting does not gate the JVM " +
        "FileRef I/O methods. It also decides whether the Parquet " +
        "data sources store FILE columns. For a Parquet table whose data schema holds a FILE, " +
        "V2 aggregate pushdown answers an aggregation from the file footers only when every " +
        "aggregate is COUNT(*), and otherwise computes the aggregates over the scan. A cast of " +
        "a FILE value to BINARY or STRING, including string(f) and binary(f), reads the file " +
        "where the expression is evaluated: " +
        "in the tasks, or on the driver for the operators that evaluate expressions there " +
        "while a query runs, such as the projection of a top-N collect and the build keys of " +
        "a broadcast hash join, which the driver evaluates one build row after another; a " +
        "top-N collect whose sort order reads a file compares and projects its rows in tasks. " +
        "TRY_CAST returns " +
        "NULL for an invalid value or range, a missing file, a short read, a read above " +
        "spark.sql.fileType.maxBytesToRead, a read that the file system rejects with an " +
        "access-denied error, or a directory. Other I/O failures fail the task so it can be " +
        "retried, including an existing file that fails to open as not found, as the local " +
        "file system reports a file that the process may not read. The read uses the " +
        "Hadoop configuration of the session, which every analysis of a plan with such a cast " +
        "broadcasts to the executors, including an analysis that only asks for the schema or " +
        "explains the plan; a subquery or view that is analyzed on its own broadcasts its own. " +
        "A read in a sort or join key is evaluated several times for each row; to read each " +
        "file once, sort or join on a materialized column that holds the read. A global sort " +
        "into multiple ranges samples its input in a separate job, so a read below it is " +
        "evaluated twice; reading after the sort avoids this. A sort on a read evaluates it " +
        "again on both rows of each comparison with tied 8-byte prefixes. A read in a " +
        "non-equi join condition is evaluated for each pair of rows compared. The planner " +
        "estimates a read at the default size of a BINARY or STRING value, whatever the size " +
        "of the file, so a join can broadcast a side that projects one; reading the file after " +
        "the join, or the SHUFFLE_MERGE join hint, avoids that. A projection or filter over a " +
        "local relation with such a cast or with a Scala or Java UDF whose arguments or result " +
        "hold a FILE is evaluated by a job instead of on the driver. A filter that reads a " +
        "file is not used to prune partitions, so such a filter on a " +
        "partition column scans every partition the other filters keep and is evaluated for " +
        "each row. A condition that reads a file is not used to turn an outer join into an " +
        "inner join. A runtime bloom filter is not built from a side whose filter or join key " +
        "reads a file, even when a projection computes the key. With " +
        "spark.sql.optimizer.metadataOnly on, an " +
        "aggregate whose filter or projection reads a file is computed from the scan, not from " +
        "the partition metadata. TO_FILE and TRY_TO_FILE, which make a FILE value from a " +
        "path, look up the metadata of the file where they are evaluated. A sort or join key " +
        "looks up the file each time it is evaluated, including on the driver for broadcast " +
        "build keys. While this flag is off, user functions named to_file, try_to_file, " +
        "create_file, copy_file or try_copy_file resolve in place of these builtins. The planner " +
        "treats the read builtins as it treats a cast that reads a file, so they never look up " +
        "a file while a query is planned. For functions that write files, range partitioning " +
        "evaluates " +
        "suitable writes after sampling and rejects other writes below a range shuffle before " +
        "they run. Enabling this flag does not guarantee full " +
        "SQL support: casts and other operations may still fail until their respective features " +
        "are implemented.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefaultFunction(() => Utils.isTesting)

  val FILE_TYPE_MAX_BYTES_TO_READ =
    buildConf("spark.sql.fileType.maxBytesToRead")
      .internal()
      .doc("The maximum number of bytes that a cast of a FILE value to BINARY or STRING reads " +
        "from a file. The limit bounds the bytes that the value asks for, which are its range, " +
        "or the whole file when it has no size. A larger request fails the cast, or gives NULL " +
        "for TRY_CAST, before any byte is read, and a range of a larger file that fits is read. " +
        "A value above 2147483632 bytes, the largest byte array that Spark supports, which is " +
        "also the default, is capped to it. With 0 only an empty file or range is read, and a " +
        "negative value fails every read of a file. The bytes that a FILE value stores inline " +
        "are not limited.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .bytesConf(ByteUnit.BYTE)
      .createWithDefault(ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH.toLong)

  val FILE_TYPE_RESTRICT_WRITE_FUNCTIONS_TO_DML =
    buildConf("spark.sql.fileType.restrictWriteFunctionsToDml.enabled")
      .internal()
      .doc("When true, the functions that write a file, CREATE_FILE, COPY_FILE and " +
        "TRY_COPY_FILE, run only in a statement that stores its result, such as INSERT or " +
        "CREATE TABLE AS SELECT. MERGE allows them only in the values of a sole WHEN NOT " +
        "MATCHED THEN INSERT clause. A SELECT, view definition or CACHE TABLE is not admitted. " +
        "Streaming queries are admitted regardless of the sink. Replayed micro-batches and " +
        "repeated actions on an uncached foreachBatch input can write a file again; the default " +
        "mode fails if it already exists. When false, the functions run in any query.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val OBJECT_TYPE_ENABLED =
    buildConf("spark.sql.objectType.enabled")
      .internal()
      .doc("When true, enables the object constructor function, the object_append, " +
        "object_delete and object_pick functions, and OBJECT in SQL type declarations, CAST " +
        "targets and schema strings written as DDL or JSON. This setting does not affect reading " +
        "a stored schema from its JSON form. While it is off, a user function named object, " +
        "object_append, object_delete or object_pick takes precedence over the builtin. While " +
        "it is on, the lexer treats a '<' after OBJECT as opening a type list, so SQL that " +
        "compares an identifier named object with '<' and later uses a shift '>>' or '>>>', " +
        "with no '>' comparison in between, fails to parse.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val UUID_TYPE_ENABLED =
    buildConf("spark.sql.uuidType.enabled")
      .internal()
      .doc("When true, enables the SQL functions uuidv4, uuidv7, uuid_extract_version and " +
        "uuid_extract_timestamp. The preview supports explicit casts between UUID and VARIANT, " +
        "UUID extraction with variant_get and try_variant_get, and UUID values in " +
        "to_variant_object, variant_from_arrays, variant_from_entries, variant_insert, " +
        "variant_set, variant_array_append, try_variant_insert, try_variant_set and " +
        "try_variant_array_append. A stored existence default containing native VARIANT UUIDs " +
        "can be decoded regardless of this setting if the column type contains VARIANT " +
        "and declares no UUID. It also enables UUID schemas, JVM values, SQL typed literals " +
        "and explicit character casts. Only Parquet and JSON support UUID data columns. " +
        "Spark file tables support UUID directory partitions regardless of file format. " +
        "Hive SerDe tables do not support UUID partition columns. " +
        "Schema JSON can always be decoded, regardless of this setting.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val EXTENDED_EXPLAIN_PROVIDERS = buildConf("spark.sql.extendedExplainProviders")
    .doc("A comma-separated list of classes that implement the" +
      " org.apache.spark.sql.ExtendedExplainGenerator trait. If provided, Spark will print" +
      " extended plan information from the providers in explain plan and in the UI")
    .version("4.0.0")
    .stringConf
    .toSequence
    .createOptional

  val DYNAMIC_PARTITION_PRUNING_ENABLED =
    buildConf("spark.sql.optimizer.dynamicPartitionPruning.enabled")
      .doc("When true, we will generate predicate for partition column when it's used as join key")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(true)

  val DYNAMIC_PARTITION_PRUNING_USE_STATS =
    buildConf("spark.sql.optimizer.dynamicPartitionPruning.useStats")
      .internal()
      .doc("When true, distinct count statistics will be used for computing the data size of the " +
        "partitioned table after dynamic partition pruning, in order to evaluate if it is worth " +
        "adding an extra subquery as the pruning filter if broadcast reuse is not applicable.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(true)

  val DYNAMIC_PARTITION_PRUNING_FALLBACK_FILTER_RATIO =
    buildConf("spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio")
      .internal()
      .doc("When statistics are not available or configured not to be used, this config will be " +
        "used as the fallback filter ratio for computing the data size of the partitioned table " +
        "after dynamic partition pruning, in order to evaluate if it is worth adding an extra " +
        "subquery as the pruning filter if broadcast reuse is not applicable. This fallback " +
        "ratio only applies when the filtering side has a selective predicate; a materialized " +
        "filtering side without one obtains dynamic partition pruning through broadcast reuse " +
        "only.")
      .version("3.0.0")
      .doubleConf
      .createWithDefault(0.5)

  val DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY =
    buildConf("spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly")
      .internal()
      .doc("When true, dynamic partition pruning will only apply when the broadcast exchange of " +
        "a broadcast hash join operation can be reused as the dynamic pruning filter.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(true)

  val DYNAMIC_PARTITION_PRUNING_BROADCAST_PROJECTION_ENABLED =
    buildConf("spark.sql.optimizer.dynamicPartitionPruning.broadcastProjection.enabled")
      .internal()
      .doc("When true, dynamic partition pruning may project a bounded value domain from the " +
        "full rows of an existing ancestor broadcast. When false, Spark uses its existing " +
        "broadcast-key reuse and subquery fallback behavior.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val DYNAMIC_PARTITION_PRUNING_BROADCAST_PROJECTION_MAX_ROWS =
    buildConf("spark.sql.optimizer.dynamicPartitionPruning.broadcastProjection.maxRows")
      .internal()
      .doc("Maximum number of broadcast value rows visited when projecting a dynamic partition " +
        "pruning domain. If the limit is exceeded, the projection fails open rather than " +
        "using a partial domain.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .intConf
      .checkValue(_ >= 0, "The maximum number of DPP broadcast rows must be nonnegative.")
      .createWithDefault(10000)

  val DYNAMIC_PARTITION_PRUNING_BROADCAST_PROJECTION_MAX_BYTES =
    buildConf("spark.sql.optimizer.dynamicPartitionPruning.broadcastProjection.maxBytes")
      .internal()
      .doc("Maximum cumulative size of distinct values projected from a broadcast for dynamic " +
        "partition pruning. If the limit is exceeded, the projection fails open rather than " +
        "using a partial domain.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .bytesConf(ByteUnit.BYTE)
      .checkValue(_ >= 0, "The maximum size of DPP broadcast values must be nonnegative.")
      .createWithDefaultString("8MB")

  val DYNAMIC_PARTITION_PRUNING_BROADCAST_PROJECTION_MAX_SOURCE_BYTES =
    buildConf("spark.sql.optimizer.dynamicPartitionPruning.broadcastProjection.maxSourceBytes")
      .internal()
      .doc("Maximum materialized broadcast size that may be rehydrated on the driver when " +
        "projecting dynamic partition pruning values. If runtime statistics are unavailable " +
        "or exceed the limit, the projection fails open.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .bytesConf(ByteUnit.BYTE)
      .checkValue(_ >= 0, "The maximum DPP source broadcast size must be nonnegative.")
      .createWithDefaultString("128MB")

  val RUNTIME_FILTER_NUMBER_THRESHOLD =
    buildConf("spark.sql.optimizer.runtimeFilter.number.threshold")
      .doc("The total number of injected runtime filters (non-DPP) for a single " +
        "query. This is to prevent driver OOMs with too many Bloom filters. Per-partition " +
        "runtime bloom filters count apart, under a limit of the same value.")
      .version("3.3.0")
      .intConf
      .checkValue(threshold => threshold >= 0, "The threshold should be >= 0")
      .createWithDefault(10)

  val RUNTIME_BLOOM_FILTER_ENABLED =
    buildConf("spark.sql.optimizer.runtime.bloomFilter.enabled")
      .doc("When true and if one side of a shuffle join has a selective predicate, or is a " +
        "fully materialized, repeatable cache with evidence that pruning is beneficial, we " +
        "attempt to insert a bloom filter in the other side to reduce shuffle data.")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(true)

  val RUNTIME_BLOOM_FILTER_PER_PARTITION_ENABLED =
    buildConf("spark.sql.optimizer.runtime.bloomFilter.perPartition.enabled")
      .doc("When true, a runtime bloom filter can be built per partition, for a creation side " +
        "too big for a bloom filter of all its keys. This needs the join key of each side of a " +
        "join to come from a V2 scan, and both scans to report a keyed partitioning by the same " +
        "partition transform of that key (other than identity), with " +
        "spark.sql.sources.v2.bucketing.enabled and " +
        s"${RUNTIME_BLOOM_FILTER_ENABLED.key} both true. The scan of the application side must " +
        "also take a storage filter on the key, see " +
        "spark.sql.sources.v2.storageFilterPushdown.enabled. Each split of that scan then gets " +
        "a bloom filter of the creation side's keys with the split's partition key, and a split " +
        "with none is not read. The creation side is grouped by the partition transform, which " +
        "calls its function on each row. So that function must implement `produceResult` or " +
        "`invoke`. A per-partition bloom filter is dropped when it would sit anywhere but right " +
        "above the scan, or in more than one place, as below a union. It is also dropped when " +
        "a task reads only some of the splits of a key, as under a join that shuffles the scan. " +
        "Each such task would read the creation side again. Partially clustered distribution " +
        "keeps the per-partition bloom filter. To check the tasks, Spark plans the query once " +
        "more. Adaptive query execution does that again on each re-planning. Each bloom filter " +
        "is sized for an even share of the creation side over its partition keys, unless it " +
        "folds (spark.sql.optimizer.runtime.bloomFilter.perPartition.fold.enabled). A " +
        "per-partition bloom filter is also dropped when that share is over " +
        "spark.sql.optimizer.runtime.bloomFilter.perPartition.creationSideThreshold. " +
        "The read of a DELETE, UPDATE or MERGE that rewrites whole groups of rows, such as " +
        "files, gets none. " +
        "The number of per-partition bloom filters has a limit of its own, the value of " +
        s"${RUNTIME_FILTER_NUMBER_THRESHOLD.key}. Once the other runtime filters reach that " +
        "limit, no per-partition one is added either.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val RUNTIME_BLOOM_FILTER_CREATION_SIDE_THRESHOLD =
    buildConf("spark.sql.optimizer.runtime.bloomFilter.creationSideThreshold")
      .doc("Size threshold of the bloom filter creation side plan. Estimated size needs to be " +
        "under this value to try to inject a bloom filter, unless the creation side is fully " +
        "materialized and has accurate statistics. A creation side over it can get a " +
        "per-partition bloom filter instead, see " +
        s"${RUNTIME_BLOOM_FILTER_PER_PARTITION_ENABLED.key}.")
      .version("3.3.0")
      .bytesConf(ByteUnit.BYTE)
      .createWithDefaultString("10MB")

  val RUNTIME_BLOOM_FILTER_MATERIALIZED_CREATION_SIDE_THRESHOLD =
    buildConf("spark.sql.optimizer.runtime.bloomFilter.materializedCreationSideThreshold")
      .doc("Size threshold of a fully materialized, repeatable bloom filter creation side with " +
        "accurate statistics. This replaces the general creation-side threshold because scanning " +
        "materialized output does not recompute its original plan.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .bytesConf(ByteUnit.BYTE)
      .createWithDefaultString("100MB")

  val RUNTIME_BLOOM_FILTER_APPLICATION_SIDE_SCAN_SIZE_THRESHOLD =
    buildConf("spark.sql.optimizer.runtime.bloomFilter.applicationSideScanSizeThreshold")
      .doc("Byte size threshold of the Bloom filter application side plan's aggregated scan " +
        "size. Aggregated scan byte size of the Bloom filter application side needs to be over " +
        "this value to inject a bloom filter.")
      .version("3.3.0")
      .bytesConf(ByteUnit.BYTE)
      .createWithDefaultString("10GB")

  val RUNTIME_BLOOM_FILTER_EXPECTED_NUM_ITEMS =
    buildConf("spark.sql.optimizer.runtime.bloomFilter.expectedNumItems")
      .doc("The default number of expected items for the runtime bloomfilter")
      .version("3.3.0")
      .longConf
      .checkValue(_ > 0, "The expected number of items must be positive.")
      .createWithDefault(1000000L)

  val RUNTIME_BLOOM_FILTER_MAX_NUM_ITEMS =
    buildConf("spark.sql.optimizer.runtime.bloomFilter.maxNumItems")
      .doc("The max allowed number of expected items for the runtime bloom filter. It does not " +
        "cap a bloom filter with spark.sql.optimizer.runtime.bloomFilter.fpp or " +
        "spark.sql.optimizer.runtime.bloomFilter.perPartition.fpp when the number of bits for " +
        "that probability is within spark.sql.optimizer.runtime.bloomFilter.maxNumBits. It does " +
        "not cap a per-partition bloom filter that folds either " +
        "(spark.sql.optimizer.runtime.bloomFilter.perPartition.fold.enabled).")
      .version("3.3.0")
      .longConf
      .checkValue(_ > 0, "The max number of expected items must be positive.")
      .createWithDefault(4000000L)


  val RUNTIME_BLOOM_FILTER_NUM_BITS =
    buildConf("spark.sql.optimizer.runtime.bloomFilter.numBits")
      .doc("The default number of bits to use for the runtime bloom filter, when " +
        "spark.sql.optimizer.runtime.bloomFilter.fpp is not set.")
      .version("3.3.0")
      .longConf
      .checkValue(_ > 0, "The number of bits must be positive.")
      .createWithDefault(8388608L)

  val RUNTIME_BLOOM_FILTER_MAX_NUM_BITS =
    buildConf("spark.sql.optimizer.runtime.bloomFilter.maxNumBits")
      .doc("The max number of bits to use for the runtime bloom filter")
      .version("3.3.0")
      .longConf
      .checkValue(_ > 0, "The max number of bits must be positive.")
      .createWithDefault(67108864L)

  val LEGACY_BLOOM_FILTER_AGGREGATE_VERSION =
    buildConf("spark.sql.legacy.bloomFilterAggregate.version")
      .internal()
      .doc("The binary format version of the bloom filters that runtime bloom filter joins and " +
        "`DataFrameStatFunctions.bloomFilter` build. Version 3 keeps the expected false " +
        "positive probability of small filters. Spark versions before 4.5 cannot read it, Spark " +
        "Connect clients of those versions included. Spark 4.1 to 4.4 build and read version 2. " +
        "Earlier versions read only version 1.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .intConf
      .checkValues(Set(2, 3))
      .createWithDefault(3)

  val RUNTIME_BLOOM_FILTER_FPP =
    buildConf("spark.sql.optimizer.runtime.bloomFilter.fpp")
      .doc("The expected false positive probability of a runtime bloom filter. When set, a " +
        "bloom filter of all the keys of a creation side gets the number of bits its expected " +
        s"number of items needs for it, up to ${RUNTIME_BLOOM_FILTER_MAX_NUM_BITS.key}. Its " +
        "expected number of items is the creation side's row count when known, or else " +
        s"${RUNTIME_BLOOM_FILTER_EXPECTED_NUM_ITEMS.key}. When not set, one without a row count " +
        s"gets ${RUNTIME_BLOOM_FILTER_NUM_BITS.key}. One with a row count gets the number of " +
        "bits its row count needs for a false positive probability of 3% at " +
        s"${RUNTIME_BLOOM_FILTER_MAX_NUM_ITEMS.key} items, and lower for fewer items. " +
        "Per-partition bloom filters take this value too, unless " +
        "spark.sql.optimizer.runtime.bloomFilter.perPartition.fpp is set.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .doubleConf
      .checkValue(p => p > 0 && p < 1, "The false positive probability must be in (0, 1).")
      .createOptional

  val RUNTIME_BLOOM_FILTER_PER_PARTITION_CREATION_SIDE_THRESHOLD =
    buildConf("spark.sql.optimizer.runtime.bloomFilter.perPartition.creationSideThreshold")
      .doc("Size threshold of the input of a per-partition bloom filter, an even share of the " +
        "creation side over its partition keys. A per-partition bloom filter is dropped when " +
        "that share is over it. A creation side gets a per-partition bloom filter only when " +
        s"it is over ${RUNTIME_BLOOM_FILTER_CREATION_SIDE_THRESHOLD.key}. For a creation side " +
        "with no row count, it is also the unit of " +
        "spark.sql.optimizer.runtime.bloomFilter.perPartition.expectedNumItems and " +
        "spark.sql.optimizer.runtime.bloomFilter.perPartition.numBits. So raising it also gives " +
        "each per-partition bloom filter fewer expected items and bits.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .fallbackConf(RUNTIME_BLOOM_FILTER_CREATION_SIDE_THRESHOLD)

  val RUNTIME_BLOOM_FILTER_PER_PARTITION_EXPECTED_NUM_ITEMS =
    buildConf("spark.sql.optimizer.runtime.bloomFilter.perPartition.expectedNumItems")
      .doc("The expected number of items of a creation side with no row count, for each " +
        s"${RUNTIME_BLOOM_FILTER_PER_PARTITION_CREATION_SIDE_THRESHOLD.key} it spans. Its " +
        "per-partition bloom filters share them evenly, unless they fold " +
        "(spark.sql.optimizer.runtime.bloomFilter.perPartition.fold.enabled).")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .fallbackConf(RUNTIME_BLOOM_FILTER_EXPECTED_NUM_ITEMS)

  val RUNTIME_BLOOM_FILTER_PER_PARTITION_FPP =
    buildConf("spark.sql.optimizer.runtime.bloomFilter.perPartition.fpp")
      .doc("The expected false positive probability of each per-partition bloom filter. When " +
        s"not set, it takes the value of ${RUNTIME_BLOOM_FILTER_FPP.key}. With either set, each " +
        "per-partition bloom filter gets the number of bits its share of the expected items " +
        s"needs for that probability, up to ${RUNTIME_BLOOM_FILTER_MAX_NUM_BITS.key}. With " +
        "spark.sql.optimizer.runtime.bloomFilter.perPartition.fold.enabled and version 3 bloom " +
        "filters, each instead starts with the bits of all the expected items, then folds to " +
        "this probability once it holds the items of its partition key.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .fallbackConf(RUNTIME_BLOOM_FILTER_FPP)

  val RUNTIME_BLOOM_FILTER_PER_PARTITION_NUM_BITS =
    buildConf("spark.sql.optimizer.runtime.bloomFilter.perPartition.numBits")
      .doc("The number of bits for a creation side with no row count, for each " +
        s"${RUNTIME_BLOOM_FILTER_PER_PARTITION_CREATION_SIDE_THRESHOLD.key} it spans. Its " +
        "per-partition bloom filters share them evenly. Not used when " +
        s"${RUNTIME_BLOOM_FILTER_FPP.key} or ${RUNTIME_BLOOM_FILTER_PER_PARTITION_FPP.key} is set.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .fallbackConf(RUNTIME_BLOOM_FILTER_NUM_BITS)

  val RUNTIME_BLOOM_FILTER_PER_PARTITION_FOLD_ENABLED =
    buildConf("spark.sql.optimizer.runtime.bloomFilter.perPartition.fold.enabled")
      .doc("When true, a per-partition bloom filter with an expected false positive probability " +
        s"(${RUNTIME_BLOOM_FILTER_PER_PARTITION_FPP.key}) starts with the bits that all the " +
        "expected items of the creation side need for it. They are rounded up to a power of 2 " +
        s"of 64-bit words, up to ${RUNTIME_BLOOM_FILTER_MAX_NUM_BITS.key} rounded down to one, " +
        "and 2^33 bits at most. It gets about the number of hash functions that probability " +
        "needs. When an even share of the expected items overfills those bits, it gets the hash " +
        "functions of that share instead. Its expected number of items, which sets those hash " +
        s"functions, is not capped by ${RUNTIME_BLOOM_FILTER_MAX_NUM_ITEMS.key}. Once it holds " +
        "all the items of its partition key, the aggregate folds it into the smallest filter " +
        "that keeps that probability. So a partition key with more items than its share of the " +
        "creation side still gets that probability, as long as its items fit in those bits. " +
        "While the aggregate builds the bloom filters, it holds that many bits for each " +
        "partition key. It does nothing with version 2 bloom filters " +
        s"(${LEGACY_BLOOM_FILTER_AGGREGATE_VERSION.key}).")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val RUNTIME_ROW_LEVEL_OPERATION_GROUP_FILTER_ENABLED =
    buildConf("spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled")
      .doc("Enables runtime filtering for group-based and delta-based row-level operations. " +
        "Data sources may prune entire file groups at runtime when planning a row-level " +
        "operation scan. Planning-time filter pushdown is limited as not all expressions can " +
        "be converted into data source filters and some expressions can only be evaluated by " +
        "Spark (e.g. subqueries). Since rewriting groups or scanning unnecessary files is " +
        "expensive, Spark can execute a lightweight query at runtime to find what records match " +
        "the condition of the row-level operation. The information about matching records will " +
        "be passed back to the row-level operation scan, allowing data sources to skip files " +
        "that don't have to be processed.")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(true)

  val PLANNED_WRITE_ENABLED = buildConf("spark.sql.optimizer.plannedWrite.enabled")
    .internal()
    .doc("When set to true, Spark optimizer will add logical sort operators to V1 write commands " +
      "if needed so that `FileFormatWriter` does not need to insert physical sorts.")
    .version("3.4.0")
    .booleanConf
    .createWithDefault(true)

  val PUSH_DOWN_JOIN_THROUGH_UNION_ENABLED =
    buildConf("spark.sql.optimizer.pushDownJoinThroughUnion.enabled")
      .doc("When true, pushes down Join through Union when every Union branch would broadcast " +
        "the right side of the join. This can improve performance by allowing each Union branch " +
        "to directly perform a broadcast join, avoiding materializing the entire Union result.")
      .version("4.2.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val COMBINE_APPROXIMATE_PERCENTILES_ENABLED =
    buildConf("spark.sql.optimizer.combineApproximatePercentiles.enabled")
      .doc("When true, combines compatible scalar approximate percentile aggregates into a " +
        "single array-valued aggregate so they share one percentile digest.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val EXPRESSION_PROJECTION_CANDIDATE_LIMIT =
    buildConf("spark.sql.optimizer.expressionProjectionCandidateLimit")
      .doc("The maximum number of the candidate of output expressions whose alias are replaced." +
        " It can preserve the output partitioning and ordering." +
        " Negative value means disable this optimization.")
      .internal()
      .version("3.4.0")
      .intConf
      .createWithDefault(100)

  val COMPRESS_CACHED = buildConf("spark.sql.inMemoryColumnarStorage.compressed")
    .doc("When set to true Spark SQL will automatically select a compression codec for each " +
      "column based on statistics of the data.")
    .version("1.0.1")
    .booleanConf
    .createWithDefault(true)

  val COLUMN_BATCH_SIZE = buildConf("spark.sql.inMemoryColumnarStorage.batchSize")
    .doc("Controls the size of batches for columnar caching.  Larger batch sizes can improve " +
      "memory utilization and compression, but risk OOMs when caching data.")
    .version("1.1.1")
    .intConf
    .createWithDefault(10000)

  val VECTORIZED_HUGE_VECTOR_RESERVE_RATIO =
    buildConf("spark.sql.inMemoryColumnarStorage.hugeVectorReserveRatio")
      .doc("When spark.sql.inMemoryColumnarStorage.hugeVectorThreshold <= 0 or the required " +
        "memory is smaller than spark.sql.inMemoryColumnarStorage.hugeVectorThreshold, spark " +
        "reserves required memory * 2 memory; otherwise, spark reserves " +
        "required memory * this ratio memory, and will release this column vector memory before " +
        "reading the next batch rows.")
      .version("4.0.0")
      .doubleConf
      .createWithDefault(1.2)

  val VECTORIZED_HUGE_VECTOR_THRESHOLD =
    buildConf("spark.sql.inMemoryColumnarStorage.hugeVectorThreshold")
      .doc("When the required memory is larger than this, spark reserves required memory * " +
        s"${VECTORIZED_HUGE_VECTOR_RESERVE_RATIO.key} memory next time and release this column " +
        s"vector memory before reading the next batch rows. -1 means disabling the optimization.")
      .version("4.0.0")
      .bytesConf(ByteUnit.BYTE)
      .createWithDefault(-1)

  val IN_MEMORY_PARTITION_PRUNING =
    buildConf("spark.sql.inMemoryColumnarStorage.partitionPruning")
      .internal()
      .doc("When true, enable partition pruning for in-memory columnar tables.")
      .version("1.2.0")
      .booleanConf
      .createWithDefault(true)

  val IN_MEMORY_TABLE_SCAN_STATISTICS_ENABLED =
    buildConf("spark.sql.inMemoryTableScanStatistics.enable")
      .internal()
      .doc("When true, enable in-memory table scan accumulators.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(false)

  val CACHE_VECTORIZED_READER_ENABLED =
    buildConf("spark.sql.inMemoryColumnarStorage.enableVectorizedReader")
      .doc("Enables vectorized reader for columnar caching.")
      .version("2.3.1")
      .booleanConf
      .createWithDefault(true)

  val COLUMN_VECTOR_OFFHEAP_ENABLED =
    buildConf("spark.sql.columnVector.offheap.enabled")
      .internal()
      .doc("When true, use OffHeapColumnVector in ColumnarBatch.")
      .version("2.3.0")
      .fallbackConf(MEMORY_OFFHEAP_ENABLED)

  val PREFER_SORTMERGEJOIN = buildConf("spark.sql.join.preferSortMergeJoin")
    .internal()
    .doc("When true, prefer sort merge join over shuffled hash join. " +
      "Sort merge join consumes less memory than shuffled hash join and it works efficiently " +
      "when both join tables are large. On the other hand, shuffled hash join can improve " +
      "performance (e.g., of full outer joins) when one of join tables is much smaller.")
    .version("2.0.0")
    .booleanConf
    .createWithDefault(true)

  val SPLIT_STREAMED_SIDE_JOIN_CONDITION =
    buildConf("spark.sql.join.splitStreamedSideJoinCondition")
      .internal()
      .doc("When true, split join conditions for LeftAnti, LeftOuter, RightOuter, and " +
        "ExistenceJoin by referenced side, evaluating streamed-side-only conjuncts before " +
        "the hash-bucket or merge walk. This avoids evaluating expensive streamed-side-only " +
        "predicates once per matched buffered row.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val SORT_MERGE_AS_OF_JOIN_ENABLED =
    buildConf("spark.sql.join.sortMergeAsOfJoin.enabled")
      .internal()
      .doc("When true, use a dedicated sort-merge physical operator for DataFrame AS-OF joins " +
        "instead of rewriting to a correlated subquery. The strategy is selected during " +
        "analysis; later changes to this setting do not affect already analyzed joins. " +
        "SQL AS-OF joins and DataFrame AS-OF joins with a streaming left side always use " +
        "sort-merge, unless spark.sql.legacy.asOfJoin.rewriteStreamingLeftToSubquery is " +
        "true. The sort-merge operator evaluates " +
        "AS-OF joins in O(N log N) by co-sorting both sides on the as-of key and scanning " +
        "in a single pass.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_AS_OF_JOIN_REWRITE_STREAMING_LEFT_TO_SUBQUERY =
    buildConf("spark.sql.legacy.asOfJoin.rewriteStreamingLeftToSubquery")
      .internal()
      .doc("When true, a DataFrame AS-OF join with a streaming left side is rewritten to a " +
        "correlated subquery unless spark.sql.join.sortMergeAsOfJoin.enabled is true, which is " +
        "the behavior in Spark 4.3 and earlier. Its decorrelation adds stateful operators: " +
        "without a watermark the query fails at its first micro-batch, and with a watermark " +
        "the query holds back and drops rows. Use it only to restart an existing query from " +
        "a checkpoint written with that behavior. When false, such a join uses the sort-merge " +
        "operator. The strategy is selected during analysis.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val SQL_ASOF_JOIN_ENABLED =
    buildConf("spark.sql.join.asofJoin.enabled")
      .internal()
      .doc("When true, enable SQL ASOF JOIN syntax with MATCH_CONDITION and plan it with " +
        "the sort-merge ASOF join physical operator. When false, ASOF JOIN fails at parse time.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val SORT_MERGE_AS_OF_JOIN_CURSOR_SCAN_ENABLED =
    buildConf("spark.sql.join.sortMergeAsOfJoin.cursorScan.enabled")
      .internal()
      .doc("When true, the sort-merge AS-OF join reads the right side once with a cursor if " +
        "the join is backward or forward, and its as-of condition compares the two sort " +
        "keys, left one first and of the same type. One tolerance bound can follow it or be " +
        "the whole residual join condition, such as r >= l - 10 for a backward join. The " +
        "bound has the right sort key first, which must be a column, then >= or > for a " +
        "backward join or <= or < for a forward join, then the left sort key, alone or plus " +
        "or minus a constant. A nearest join reads the right side once if it allows exact " +
        "matches and has no tolerance and no residual join condition. Other joins, and joins " +
        "on STRUCT, ARRAY, TIME, nanosecond timestamp or user-defined type keys, buffer each " +
        "right-side group and scan the buffer again for every left row.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val LEGACY_DATAFRAME_AS_OF_JOIN_KEEP_BOTH_USING_COLUMNS =
    buildConf("spark.sql.legacy.asOfJoin.keepBothUsingColumns")
      .internal()
      .doc("When true, a batch DataFrame AS-OF join on column names keeps the key column of " +
        "both sides, as before Spark 4.4, instead of one column per name. It affects DataFrame " +
        "joins only, and is read when the DataFrame is built. A streaming query keeps the value " +
        "it starts with in its checkpoint, and a checkpoint written before this config reads " +
        "true. When that value is true, the query start gives a batch join built without the " +
        "config both key columns back where a deduplication keeps them, but it never changes a " +
        "DataFrame that is already built.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION =
    buildConf("spark.sql.requireAllClusterKeysForCoPartition")
      .internal()
      .doc("When true, the planner requires all the clustering keys as the hash partition keys " +
        "of the children, to eliminate the shuffles for the operator that needs its children to " +
        "be co-partitioned, such as JOIN node. This is to avoid data skews which can lead to " +
        "significant performance regression if shuffles are eliminated. For storage-partitioned " +
        "join, every clustering key must be covered by some partition key, rather than matching " +
        "the partition keys positionally, so a column partitioned by more than one transform " +
        "does not prevent shuffle elimination; hash partitioning deliberately keeps the " +
        "positional match. The same coverage rule applies when " +
        "spark.sql.sources.v2.bucketing.shuffle.enabled shuffles only one side onto the " +
        "partition keys of the other. Both storage-partitioned cases read " +
        "spark.sql.sources.v2.bucketing.requireAllClusterKeysForCoPartition.enabled, which " +
        "defaults to this config.")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(true)

  val REQUIRE_ALL_CLUSTER_KEYS_FOR_DISTRIBUTION =
    buildConf("spark.sql.requireAllClusterKeysForDistribution")
      .internal()
      .doc("When true, the planner requires all the clustering keys as the partition keys " +
        "(with same ordering) of the children, to eliminate the shuffle for the operator that " +
        "requires its children be clustered distributed, such as AGGREGATE and WINDOW node. " +
        "This is to avoid data skews which can lead to significant performance regression if " +
        "shuffle is eliminated.")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(false)

  val MAX_SINGLE_PARTITION_BYTES = buildConf("spark.sql.maxSinglePartitionBytes")
    .doc("The maximum number of bytes allowed for a single partition. Otherwise, The planner " +
      "will introduce shuffle to improve parallelism.")
    .version("3.4.0")
    .bytesConf(ByteUnit.BYTE)
    .createWithDefaultString("128m")

  val RADIX_SORT_ENABLED = buildConf("spark.sql.sort.enableRadixSort")
    .internal()
    .doc("When true, enable use of radix sort when possible. Radix sort is much faster but " +
      "requires additional memory to be reserved up-front. The memory overhead may be " +
      "significant when sorting very small rows (up to 50% more in this case).")
    .version("2.0.0")
    .booleanConf
    .createWithDefault(true)

  val AUTO_BROADCASTJOIN_THRESHOLD = buildConf("spark.sql.autoBroadcastJoinThreshold")
    .doc("Configures the maximum size in bytes for a table that will be broadcast to all worker " +
      "nodes when performing a join. By setting this value to -1 broadcasting can be disabled.")
    .version("1.1.0")
    .bytesConf(ByteUnit.BYTE)
    .createWithDefaultString("10MB")

  val BROADCAST_RANGE_JOIN_ENABLED = buildConf("spark.sql.join.broadcastRangeJoin.enabled")
    .internal()
    .doc("When true, a non-equi join whose condition is a range predicate (a value in a " +
      "range, two ranges overlapping, or a single `<`/`<=`/`>`/`>=` comparison) may be " +
      "planned as a broadcast range join instead of a broadcast nested loop join. Each " +
      "range key must be deterministic, of boolean, integer, floating-point, decimal, " +
      "string, binary, date, or timestamp type, and drawn entirely from one side. Planning " +
      "still requires a side that is broadcastable by size or by a BROADCAST hint and that " +
      "BroadcastRangeJoinExec can build: either side for inner joins, the right side for " +
      "left outer, semi, and anti joins, the left side for right outer joins, and never a " +
      "full outer join. An unsupported hinted side, a full outer join, and an unhinted join " +
      "with no small side keep the previous plan (a cartesian product for an inner join, " +
      "otherwise a nested loop join). The broadcast side is sorted and indexed once, which " +
      "evaluates the range key of every broadcast row. When probing, each row of the other " +
      "side evaluates its range key and reads only the part of the index that can match it. " +
      "Keys are evaluated before any pair is tested, so a key expression that throws can " +
      "fail a query that a nested loop join would have completed. The range join is much " +
      "faster when that part is small. It can be slower under interleaved overlap, where " +
      "the tree cannot prune whole miss runs; collated string and other boxed key families " +
      "reach that regime sooner than long-specialized keys (including float and double), " +
      "while fully overlapping builds stay near parity via the all-covering shortcut. Tiny " +
      "builds (a handful of ranges) skip the tree walk and scan stored rows linearly so they " +
      "stay near parity with the nested loop join. Building the index costs driver-side work " +
      "that grows with the broadcast side and can outweigh the scans the range join saves - " +
      "most visibly when a BROADCAST hint forces a large build side that only a handful of " +
      "streamed rows ever probe, where that one-time cost has few scans to amortize against. " +
      "BroadcastExchangeExec also charges the index's retained memory against " +
      "maxBroadcastTableSize, so a hinted or raised-threshold build can fail where a nested " +
      "loop join ran. This is disabled by default.")
    .version("4.4.0")
    .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
    .booleanConf
    .createWithDefault(false)

  val SHUFFLE_HASH_JOIN_FACTOR =
    buildConfFromConfigFile[Int]("spark.sql.shuffledHashJoinFactor")
      .checkValue(_ >= 1, "The shuffle hash join factor must be at least 1.")

  val LIMIT_INITIAL_NUM_PARTITIONS = buildConf("spark.sql.limit.initialNumPartitions")
    .internal()
    .doc("Initial number of partitions to try when executing a take on a query. Higher values " +
      "lead to more partitions read. Lower values might lead to longer execution times as more " +
      "jobs will be run")
    .version("3.4.0")
    .intConf
    .checkValue(_ > 0, "value should be positive")
    .createWithDefault(1)

  val LIMIT_SCALE_UP_FACTOR = buildConf("spark.sql.limit.scaleUpFactor")
    .internal()
    .doc("Minimal increase rate in number of partitions between attempts when executing a take " +
      "on a query. Higher values lead to more partitions read. Lower values might lead to " +
      "longer execution times as more jobs will be run")
    .version("2.1.1")
    .intConf
    .createWithDefault(4)

  val ADVANCED_PARTITION_PREDICATE_PUSHDOWN =
    buildConf("spark.sql.hive.advancedPartitionPredicatePushdown.enabled")
      .internal()
      .doc("When true, advanced partition predicate pushdown into Hive metastore is enabled.")
      .version("2.3.0")
      .booleanConf
      .createWithDefault(true)

  val LEAF_NODE_DEFAULT_PARALLELISM = buildConf("spark.sql.leafNodeDefaultParallelism")
    .doc("The default parallelism of Spark SQL leaf nodes that produce data, such as the file " +
      "scan node, the local data scan node, the range node, etc. The default value of this " +
      "config is 'SparkContext#defaultParallelism'.")
    .version("3.2.0")
    .intConf
    .checkValue(_ > 0, "The value of spark.sql.leafNodeDefaultParallelism must be positive.")
    .createOptional

  val SHUFFLE_PARTITIONS = buildConf("spark.sql.shuffle.partitions")
    .doc("The default number of partitions to use when shuffling data for joins or aggregations.")
    .version("1.1.0")
    .intConf
    .checkValue(_ > 0, "The value of spark.sql.shuffle.partitions must be positive")
    .createWithDefault(200)

  val SHUFFLE_SPREAD_NULL_JOIN_KEYS_ENABLED =
    buildConf("spark.sql.shuffle.spreadNullJoinKeys.enabled")
      .doc("When true, Spark may spread rows with NULL equi-join keys across shuffle partitions " +
        "for shuffled LEFT, RIGHT, and FULL OUTER equi-joins and LEFT ANTI equi-joins on " +
        "nullable keys to reduce shuffle skew. Null-aware join output partitioning does not " +
        "satisfy a strict ClusteredDistribution, so downstream grouping, windowing, or " +
        "equi-joins may require an extra shuffle. If one input is already hash partitioned, " +
        "only the other input may be reshuffled into the null-aware layout, so the pre-shuffled " +
        "input can keep its NULL skew.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val SHUFFLE_ORDER_INDEPENDENT_CHECKSUM_ENABLED =
    buildConf("spark.sql.shuffle.orderIndependentChecksum.enabled")
      .doc("Whether to calculate order independent checksum for the shuffle data or not. If " +
        "enabled, Spark will calculate a checksum that is independent of the input row order for " +
        "each mapper and returns the checksums from executors to driver. This is different from " +
        "the checksum computed when spark.shuffle.checksum.enabled is enabled which is sensitive " +
        "to shuffle data ordering to detect file corruption. While this checksum will be the " +
        "same even if the shuffle row order changes and it is used to detect whether different " +
        "task attempts of the same partition produce different output data or not (same set of " +
        "keyValue pairs). In case the output data has changed across retries, Spark will need to " +
        "retry all tasks of the consumer stages to avoid correctness issues.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  private[spark] val SHUFFLE_CHECKSUM_MISMATCH_FULL_RETRY_ENABLED =
    buildConf("spark.sql.shuffle.orderIndependentChecksum.enableFullRetryOnMismatch")
      .doc("Whether to retry all tasks of a consumer stage when we detect checksum mismatches " +
        "with its producer stages.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  private[spark] val SHUFFLE_CHECKSUM_MISMATCH_QUERY_LEVEL_ROLLBACK_ENABLED =
    buildConf("spark.sql.shuffle.orderIndependentChecksum.enableQueryLevelRollbackOnMismatch")
      .internal()
      .doc("Whether to rollback all the consumer stages from the same query executor " +
        "when we detect checksum mismatches with its producer stages, including cancel " +
        "running shuffle map stages and resubmit, clean up all the shuffle data written " +
        "for available shuffle map stages and abort the running result stages.")
      .version("4.2.0")
      .booleanConf
      .createWithDefault(false)

  val SHUFFLE_TARGET_POSTSHUFFLE_INPUT_SIZE =
    buildConf("spark.sql.adaptive.shuffle.targetPostShuffleInputSize")
      .internal()
      .doc("(Deprecated since Spark 3.0)")
      .version("1.6.0")
      .bytesConf(ByteUnit.BYTE)
      .checkValue(_ > 0, "advisoryPartitionSizeInBytes must be positive")
      .createWithDefaultString("64MB")

  val ADAPTIVE_EXECUTION_ENABLED = buildConf("spark.sql.adaptive.enabled")
    .doc("When true, enable adaptive query execution, which re-optimizes the query plan in the " +
      "middle of query execution, based on accurate runtime statistics.")
    .version("1.6.0")
    .booleanConf
    .createWithDefault(true)

  val DISTRIBUTED_PIPELINED_SHUFFLE_ENABLED =
    buildConf("spark.sql.shuffle.distributedPipelined.enabled")
      .internal()
      .doc("When enabled at planning time, a read-only single-source batch query can pipeline " +
        "single-reader hash shuffles across executors during full-result collection. Readers " +
        "must drain their input. Spark uses ordinary shuffle for local masters, AQE (logging " +
        "one warning per JVM on eligible shapes), spark.dynamicAllocation.enabled, " +
        "spark.speculation, a disabled context cleaner, " +
        "spark.scheduler.pipelinedGroup.slotCheck.enabled=false, a non-streaming incremental " +
        "shuffle manager, subqueries, reused exchanges, writes, transactions, partial reads, " +
        "and RDD or iterator consumers. If the group exceeds available task slots, or aborts " +
        "due to executor loss or a shuffle fetch failure, Spark falls back to ordinary shuffle " +
        "and reruns the query once. Task and user errors abort the group and fail the query " +
        "without retry. Experimental.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val LOCAL_PIPELINED_SHUFFLE_ENABLED = buildConf("spark.sql.shuffle.localPipelined.enabled")
    .internal()
    .doc("When true in local mode, eligible shuffle exchanges use the in-process channel " +
      "manager configured by spark.shuffle.manager.incremental. Producer and consumer stages " +
      "run concurrently. Plans whose estimated group width exceeds the local task capacity, " +
      "or whose width cannot be determined, retain regular shuffles. In particular, ordinary " +
      "non-bucketed file scans report unknown widths and stay regular. Runtime admission still " +
      "checks available slots and can reject a group when other work occupies them. " +
      "Pipelined exchanges do not receive AQE coalescing. Dataset.rdd, toLocalIterator, cache " +
      "construction, cached inputs and mixed AQE plans use regular shuffles. Concurrent " +
      "actions sharing a pipelined exchange remain unsupported. Other multi-job consumers " +
      "can recompute pipelined producers for each job. Experimental.")
    .version("4.4.0")
    .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
    .booleanConf
    .createWithDefault(false)

  val ADAPTIVE_EXECUTION_ENABLED_IN_STATELESS_STREAMING =
    buildConf("spark.sql.adaptive.streaming.stateless.enabled")
      .internal()
      .doc("When true, enable adaptive query execution for stateless streaming query. To " +
        "enable this config, `spark.sql.adaptive.enabled` needs to be also enabled.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  val ADAPTIVE_EXECUTION_FORCE_APPLY = buildConf("spark.sql.adaptive.forceApply")
    .internal()
    .doc("Adaptive query execution is skipped when the query does not have exchanges or " +
      "sub-queries. By setting this config to true (together with " +
      s"'${ADAPTIVE_EXECUTION_ENABLED.key}' set to true), Spark will force apply adaptive query " +
      "execution for all supported queries.")
    .version("3.0.0")
    .booleanConf
    .createWithDefault(false)

  val ADAPTIVE_EXECUTION_APPLY_FINAL_STAGE_SHUFFLE_OPTIMIZATIONS =
    buildConf("spark.sql.adaptive.applyFinalStageShuffleOptimizations")
      .internal()
      .doc("Configures whether adaptive query execution (if enabled) should apply shuffle " +
        "coalescing and local shuffle read optimization for the final query stage.")
      .version("3.4.2")
      .booleanConf
      .createWithDefault(true)

  val ADAPTIVE_EXECUTION_LOG_LEVEL = buildConf("spark.sql.adaptive.logLevel")
    .internal()
    .doc("Configures the log level for adaptive execution logging of plan changes. The value " +
      s"can be ${VALID_LOG_LEVELS.mkString(", ")}.")
    .version("3.0.0")
    .enumConf(classOf[Level])
    .createWithDefault(Level.DEBUG)

  val ADVISORY_PARTITION_SIZE_IN_BYTES =
    buildConf("spark.sql.adaptive.advisoryPartitionSizeInBytes")
      .doc("The advisory size in bytes of the shuffle partition during adaptive optimization " +
        s"(when ${ADAPTIVE_EXECUTION_ENABLED.key} is true). It takes effect when Spark " +
        "coalesces small shuffle partitions or splits skewed shuffle partition.")
      .version("3.0.0")
      .fallbackConf(SHUFFLE_TARGET_POSTSHUFFLE_INPUT_SIZE)

  val COALESCE_PARTITIONS_ENABLED =
    buildConf("spark.sql.adaptive.coalescePartitions.enabled")
      .doc(s"When true and '${ADAPTIVE_EXECUTION_ENABLED.key}' is true, Spark will coalesce " +
        "contiguous shuffle partitions according to the target size (specified by " +
        s"'${ADVISORY_PARTITION_SIZE_IN_BYTES.key}'), to avoid too many small tasks.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(true)

  val COALESCE_PARTITIONS_PARALLELISM_FIRST =
    buildConf("spark.sql.adaptive.coalescePartitions.parallelismFirst")
      .doc("When true, Spark does not respect the target size specified by " +
        s"'${ADVISORY_PARTITION_SIZE_IN_BYTES.key}' (default 64MB) when coalescing contiguous " +
        "shuffle partitions, but adaptively calculate the target size according to the default " +
        "parallelism of the Spark cluster. The calculated size is usually smaller than the " +
        "configured target size. This is to maximize the parallelism and avoid performance " +
        "regressions when enabling adaptive query execution. It's recommended to set this " +
        "config to false on a busy cluster to make resource utilization more efficient (not many " +
        "small tasks).")
      .version("3.2.0")
      .booleanConf
      .createWithDefault(true)

  val COALESCE_PARTITIONS_MIN_PARTITION_SIZE =
    buildConf("spark.sql.adaptive.coalescePartitions.minPartitionSize")
      .doc("The minimum size of shuffle partitions after coalescing. This is useful when the " +
        "adaptively calculated target size is too small during partition coalescing.")
      .version("3.2.0")
      .bytesConf(ByteUnit.BYTE)
      .checkValue(_ > 0, "minPartitionSize must be positive")
      .createWithDefaultString("1MB")

  val COALESCE_PARTITIONS_MAX_REDUCER_PARTITIONS_PER_TASK =
    buildConf("spark.sql.adaptive.coalescePartitions.maxReducerPartitionsPerTask")
      .doc("The maximum number of contiguous reducer partitions that may be coalesced into a " +
        "single task. This puts a hard limit on the reducer-partition fan-in of a coalesced " +
        "shuffle task, independent of the advisory partition size.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .intConf
      .checkValue(_ > 0, "The maximum number of reducer partitions per task must be positive.")
      .createWithDefault(Int.MaxValue)

  val COALESCE_PARTITIONS_MIN_PARTITION_NUM =
    buildConf("spark.sql.adaptive.coalescePartitions.minPartitionNum")
      .internal()
      .doc("(deprecated) The suggested (not guaranteed) minimum number of shuffle partitions " +
        "after coalescing. If not set, the default value is the default parallelism of the " +
        "Spark cluster. This configuration only has an effect when " +
        s"'${ADAPTIVE_EXECUTION_ENABLED.key}' and " +
        s"'${COALESCE_PARTITIONS_ENABLED.key}' are both true.")
      .version("3.0.0")
      .intConf
      .checkValue(_ > 0, "The minimum number of partitions must be positive.")
      .createOptional

  val COALESCE_PARTITIONS_INITIAL_PARTITION_NUM =
    buildConf("spark.sql.adaptive.coalescePartitions.initialPartitionNum")
      .doc("The initial number of shuffle partitions before coalescing. If not set, it equals to " +
        s"${SHUFFLE_PARTITIONS.key}. This configuration only has an effect when " +
        s"'${ADAPTIVE_EXECUTION_ENABLED.key}' and '${COALESCE_PARTITIONS_ENABLED.key}' " +
        "are both true.")
      .version("3.0.0")
      .intConf
      .checkValue(_ > 0, "The initial number of partitions must be positive.")
      .createOptional

  val ALLOW_COLLATIONS_IN_MAP_KEYS =
    buildConf("spark.sql.collation.allowInMapKeys")
      .doc("Allow for non-UTF8_BINARY collated strings inside of map's keys")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val OBJECT_LEVEL_COLLATIONS_ENABLED =
    buildConf("spark.sql.collation.objectLevel.enabled")
      .internal()
      .doc(
        "Object level collations feature is under development and its use should be done " +
        "under this feature flag. The feature allows setting default collation for all " +
        "underlying columns within that object, except the ones that were previously created."
      )
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val SCHEMA_LEVEL_COLLATIONS_ENABLED =
    buildConf("spark.sql.collation.schemaLevel.enabled")
      .internal()
      .doc(
        "Schema level collations feature is under development and its use should be done " +
          "under this feature flag. The feature allows setting default collation for all " +
          "underlying objects within that schema, except the ones that were previously created." +
          "An object with an explicitly set collation will not inherit the collation from the " +
          "schema."
      )
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val COLLATION_AWARE_HASHING_ENABLED =
    buildConf("spark.sql.legacy.collationAwareHashFunctions")
      .internal()
      .doc("Enables collation aware hashing (legacy behavior) for collated strings in " +
        "Murmur3Hash and XxHash64 user-facing expressions.")
      .version("4.0.1")
      .booleanConf
      .createWithDefault(false)

  val ICU_CASE_MAPPINGS_ENABLED =
    buildConf("spark.sql.icu.caseMappings.enabled")
      .doc("When enabled we use the ICU library (instead of the JVM) to implement case mappings" +
        " for strings under UTF8_BINARY collation.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val FETCH_SHUFFLE_BLOCKS_IN_BATCH =
    buildConf("spark.sql.adaptive.fetchShuffleBlocksInBatch")
      .internal()
      .doc("Whether to fetch the contiguous shuffle blocks in batch. Instead of fetching blocks " +
        "one by one, fetching contiguous shuffle blocks for the same map task in batch can " +
        "reduce IO and improve performance. Note, multiple contiguous blocks exist in single " +
        s"fetch request only happen when '${ADAPTIVE_EXECUTION_ENABLED.key}' and " +
        s"'${COALESCE_PARTITIONS_ENABLED.key}' are both true. This feature also depends " +
        "on a relocatable serializer, the concatenation support codec in use, the new version " +
        "shuffle fetch protocol and io encryption is disabled.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(true)

  val LOCAL_SHUFFLE_READER_ENABLED =
    buildConf("spark.sql.adaptive.localShuffleReader.enabled")
      .doc(s"When true and '${ADAPTIVE_EXECUTION_ENABLED.key}' is true, Spark tries to use local " +
        "shuffle reader to read the shuffle data when the shuffle partitioning is not needed, " +
        "for example, after converting sort-merge join to broadcast-hash join.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(true)

  val SKEW_JOIN_ENABLED =
    buildConf("spark.sql.adaptive.skewJoin.enabled")
      .doc(s"When true and '${ADAPTIVE_EXECUTION_ENABLED.key}' is true, Spark dynamically " +
        "handles skew in shuffled join (sort-merge and shuffled hash) by splitting (and " +
        "replicating if needed) skewed partitions.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(true)

  val SKEW_JOIN_PER_JOIN_FALLBACK_ENABLED =
    buildConf("spark.sql.adaptive.skewJoin.perJoinFallback.enabled")
      .internal()
      .doc("When true, a plan whose all-at-once skew join optimization breaks a requirement " +
        "keeps the splits the plan can still satisfy, instead of giving up the optimization for " +
        "every join. When false, such a plan is left unchanged. Only takes effect when " +
        "'spark.sql.adaptive.forceOptimizeSkewedJoin' is false.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val SKEW_JOIN_SKEWED_PARTITION_FACTOR =
    buildConf("spark.sql.adaptive.skewJoin.skewedPartitionFactor")
      .doc("A partition is considered as skewed if its size is larger than this factor " +
        "multiplying the median partition size and also larger than " +
        "'spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes'")
      .version("3.0.0")
      .doubleConf
      .checkValue(_ >= 0, "The skew factor cannot be negative.")
      .createWithDefault(5.0)

  val SKEW_JOIN_SKEWED_PARTITION_THRESHOLD =
    buildConf("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes")
      .doc("A partition is considered as skewed if its size in bytes is larger than this " +
        s"threshold and also larger than '${SKEW_JOIN_SKEWED_PARTITION_FACTOR.key}' " +
        "multiplying the median partition size. Ideally this config should be set larger " +
        s"than '${ADVISORY_PARTITION_SIZE_IN_BYTES.key}'.")
      .version("3.0.0")
      .bytesConf(ByteUnit.BYTE)
      .createWithDefaultString("256MB")

  val NON_EMPTY_PARTITION_RATIO_FOR_BROADCAST_JOIN =
    buildConf("spark.sql.adaptive.nonEmptyPartitionRatioForBroadcastJoin")
      .internal()
      .doc("The relation with a non-empty partition ratio lower than this config will not be " +
        "considered as the build side of a broadcast-hash join in adaptive execution regardless " +
        "of its size.This configuration only has an effect when " +
        s"'${ADAPTIVE_EXECUTION_ENABLED.key}' is true.")
      .version("3.0.0")
      .doubleConf
      .checkValue(_ >= 0, "The non-empty partition ratio must be positive number.")
      .createWithDefault(0.2)

  val ADAPTIVE_OPTIMIZER_EXCLUDED_RULES =
    buildConf("spark.sql.adaptive.optimizer.excludedRules")
      .doc("Configures a list of rules to be disabled in the adaptive optimizer, in which the " +
        "rules are specified by their rule names and separated by comma. The optimizer will log " +
        "the rules that have indeed been excluded.")
      .version("3.1.0")
      .stringConf
      .createOptional

  val ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD =
    buildConf("spark.sql.adaptive.autoBroadcastJoinThreshold")
      .doc("Configures the maximum size in bytes for a table that will be broadcast to all " +
        "worker nodes when performing a join. By setting this value to -1 broadcasting can be " +
        s"disabled. The default value is same with ${AUTO_BROADCASTJOIN_THRESHOLD.key}. " +
        "Note that, this config is used only in adaptive framework.")
      .version("3.2.0")
      .bytesConf(ByteUnit.BYTE)
      .createOptional

  val ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD =
    buildConf("spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold")
      .doc("Configures the maximum size in bytes per partition that can be allowed to build " +
        "local hash map. If this value is not smaller than " +
        s"${ADVISORY_PARTITION_SIZE_IN_BYTES.key} and all the partition size are not larger " +
        "than this config, join selection prefer to use shuffled hash join instead of " +
        s"sort merge join regardless of the value of ${PREFER_SORTMERGEJOIN.key}.")
      .version("3.2.0")
      .bytesConf(ByteUnit.BYTE)
      .createWithDefault(0L)

  val ADAPTIVE_CONVERT_SORT_MERGE_JOIN_TO_SHUFFLED_HASH_JOIN_ENABLED =
    buildConf("spark.sql.adaptive.convertSortMergeJoinToShuffledHashJoin.enabled")
      .doc("When true, Spark converts a sort merge join to a shuffled hash join during adaptive " +
        "execution when the build side's materialized per-partition sizes are all within " +
        s"${ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key} (which additionally requires " +
        s"${ADVISORY_PARTITION_SIZE_IN_BYTES.key} to not be larger than it). This is the master " +
        "switch for the conversion. By default it only looks through the join's own required " +
        "sort to reach a direct input shuffle; set " +
        "spark.sql.adaptive.convertSortMergeJoinToShuffledHashJoin.lookThroughOperators.enabled " +
        "to true to also look through non-shuffle operators (aggregate, project, filter, " +
        "window, etc.) sitting between the join and its input shuffle.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val ADAPTIVE_CONVERT_SORT_MERGE_JOIN_TO_SHUFFLED_HASH_JOIN_LOOK_THROUGH_OPERATORS_ENABLED =
    buildConf(
      "spark.sql.adaptive.convertSortMergeJoinToShuffledHashJoin.lookThroughOperators.enabled")
      .doc("When true, the sort merge join to shuffled hash join conversion (see " +
        s"${ADAPTIVE_CONVERT_SORT_MERGE_JOIN_TO_SHUFFLED_HASH_JOIN_ENABLED.key}) additionally " +
        "looks through non-shuffle operators (aggregate, project, filter, window, etc.) sitting " +
        "between the join and its input shuffle, instead of only the join's own required sort. " +
        s"Has no effect unless " +
        s"${ADAPTIVE_CONVERT_SORT_MERGE_JOIN_TO_SHUFFLED_HASH_JOIN_ENABLED.key} is true.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val ADAPTIVE_CONVERT_SORT_MERGE_JOIN_TO_SHUFFLED_HASH_JOIN_MIN_WIDENING_FACTOR =
    buildConf("spark.sql.adaptive.convertSortMergeJoinToShuffledHashJoin.minWideningFactor")
      .doc("The lower bound applied to the row-widening factor used when the sort-merge-join to " +
        "shuffled-hash-join conversion bounds a build side's shuffled hash map size. The factor " +
        "scales the input shuffle bytes by the estimated per-row size growth of the operators " +
        "between the join and its shuffle; a larger lower bound is more conservative and makes " +
        "the conversion less likely when statistics may under-estimate the build size. Must be " +
        "positive.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .doubleConf
      .checkValue(_ > 0, "The minimum widening factor must be positive.")
      .createWithDefault(1.0)

  val ADAPTIVE_COST_EVALUATOR_COUNT_LOCAL_SORT_ENABLED =
    buildConf("spark.sql.adaptive.costEvaluator.countLocalSort.enabled")
      .doc("When true, the default AQE cost evaluator also counts the number of local sorts as a " +
        "lower-priority tiebreaker below the number of shuffles. This lets adaptive execution " +
        "prefer a plan with fewer local sorts among plans with the same number of shuffles, for " +
        "example a shuffled hash join that " +
        s"${ADAPTIVE_CONVERT_SORT_MERGE_JOIN_TO_SHUFFLED_HASH_JOIN_ENABLED.key} produced from a " +
        "sort merge join when the conversion does not push extra sorts elsewhere. Defaults to " +
        "spark.sql.adaptive.convertSortMergeJoinToShuffledHashJoin.lookThroughOperators.enabled " +
        "so that it is enabled together with the look-through conversion.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .fallbackConf(
        ADAPTIVE_CONVERT_SORT_MERGE_JOIN_TO_SHUFFLED_HASH_JOIN_LOOK_THROUGH_OPERATORS_ENABLED)

  val ADAPTIVE_OPTIMIZE_SKEWS_IN_REBALANCE_PARTITIONS_ENABLED =
    buildConf("spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled")
      .doc(s"When true and '${ADAPTIVE_EXECUTION_ENABLED.key}' is true, Spark will optimize the " +
        "skewed shuffle partitions in RebalancePartitions and split them to smaller ones " +
        s"according to the target size (specified by '${ADVISORY_PARTITION_SIZE_IN_BYTES.key}'), " +
        "to avoid data skew.")
      .version("3.2.0")
      .booleanConf
      .createWithDefault(true)

  val ADAPTIVE_REBALANCE_PARTITIONS_SMALL_PARTITION_FACTOR =
    buildConf("spark.sql.adaptive.rebalancePartitionsSmallPartitionFactor")
      .doc(s"A partition will be merged during splitting if its size is small than this factor " +
        s"multiply ${ADVISORY_PARTITION_SIZE_IN_BYTES.key}.")
      .version("3.3.0")
      .doubleConf
      .checkValue(v => v > 0 && v < 1, "the factor must be in (0, 1)")
      .createWithDefault(0.2)

  val ADAPTIVE_FORCE_OPTIMIZE_SKEWED_JOIN =
    buildConf("spark.sql.adaptive.forceOptimizeSkewedJoin")
      .doc("When true, force enable OptimizeSkewedJoin even if it introduces extra shuffle.")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(false)

  val ADAPTIVE_CUSTOM_COST_EVALUATOR_CLASS =
    buildConf("spark.sql.adaptive.customCostEvaluatorClass")
      .doc("The custom cost evaluator class to be used for adaptive execution. If not being set," +
        " Spark will use its own SimpleCostEvaluator by default.")
      .version("3.2.0")
      .stringConf
      .createOptional

  val MAP_ZIP_WITH_USES_JAVA_COLLECTIONS =
    buildConf("spark.sql.mapZipWithUsesJavaCollections")
      .internal()
      .doc("When true, the `map_zip_with` function uses Java collections instead of Scala " +
        "collections. This is useful for avoiding NaN equality issues.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  val SUBEXPRESSION_ELIMINATION_ENABLED =
    buildConf("spark.sql.subexpressionElimination.enabled")
      .internal()
      .doc("When true, common subexpressions will be eliminated.")
      .version("1.6.0")
      .booleanConf
      .createWithDefault(true)

  val SUBEXPRESSION_ELIMINATION_CACHE_MAX_ENTRIES =
    buildConf("spark.sql.subexpressionElimination.cache.maxEntries")
      .internal()
      .doc("The maximum entries of the cache used for interpreted subexpression elimination.")
      .version("3.1.0")
      .intConf
      .checkValue(_ >= 0, "The maximum must not be negative")
      .createWithDefault(100)

  val SUBEXPRESSION_ELIMINATION_SKIP_FOR_SHORTCUT_EXPR =
    buildConf("spark.sql.subexpressionElimination.skipForShortcutExpr")
      .internal()
      .doc("When true, shortcut eliminate subexpression with `AND`, `OR`, `IN`. " +
        "The subexpression may not need to eval even if it appears more than once. " +
        "e.g., `if(or(a, and(b, b)))`, the expression `b` would be skipped if `a` is true.")
      .version("3.5.0")
      .booleanConf
      .createWithDefault(false)

  val SUBEXPRESSION_ELIMINATION_FILTER_EXEC_ENABLED =
    buildConf("spark.sql.subexpressionElimination.filterExec.enabled")
      .internal()
      .doc("When true (and subexpression elimination is enabled), FilterExec whole-stage " +
        "codegen eliminates the common subexpressions shared across its predicates when one " +
        "of them is not cheap. When false, FilterExec falls back to the predicate codegen " +
        "without subexpression elimination. Only affects FilterExec; subexpression elimination " +
        "elsewhere is unaffected.")
      .version("4.2.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT =
    buildConf("spark.sql.legacy.filterShortCircuitOnNullConjunct")
      .internal()
      .doc("When true, whole stage codegen of a filter condition, including the FILTER clause " +
        "of an aggregate function, drops a row at the first top-level conjunct that evaluates " +
        "to NULL without evaluating the remaining conjuncts, so an error that one of them " +
        "would raise on that row is not raised. When false, only a FALSE conjunct stops the " +
        "evaluation, as the SQL standard requires and as the interpreted evaluation does, and " +
        "the row is dropped after the remaining conjuncts are evaluated. Once a condition has " +
        "a conjunct that can be NULL, the IS NOT NULL checks after that conjunct are then " +
        "evaluated in the order of the condition on every row, not only on rows where a " +
        "conjunct is NULL.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val EVALUATE_NOT_NULL_CHECKS_IN_ORDER =
    buildConf("spark.sql.optimizer.evaluateNotNullChecksInOrder")
      .internal()
      .doc("When true, an IS NOT NULL check in a filter condition, including the FILTER clause " +
        "of an aggregate function, is evaluated in the order of the condition, as the " +
        "interpreted evaluation does, so that it drops a row before an error that a later " +
        "conjunct raises on the row. With whole-stage codegen, a check that cannot raise an " +
        "error is evaluated at its position before a conjunct that can raise one, is " +
        "nondeterministic, calls a user-defined function, or evaluates a column that the same " +
        "stage computes on demand by an expression that can raise, instead of just before the " +
        "first conjunct that references its column; a check whose column the same stage has " +
        "not computed yet, by an expression that can raise, keeps the latter placement, except " +
        "after a conjunct that can be NULL, as when false. So does a check that can raise an " +
        "error itself, so a check after it can drop a row on which the interpreted evaluation " +
        "raises the error of that check. Also, a check on a column is still evaluated before " +
        "the first conjunct that references the column, even when it is written after it, " +
        "for example `isnotnull(x)` before `coalesce(x, 1) + y > 0` in " +
        "`coalesce(x, 1) + y > 0 AND x > 0`. A predicate that the optimizer " +
        "infers from the condition is placed just before the first conjunct at which the " +
        "conjuncts so far imply it, instead of at the front of the condition, so with " +
        "whole-stage codegen off it is evaluated after the nondeterministic or user-defined " +
        "function conjuncts that precede that one, and after the ones that can raise an " +
        "error: for example, an inferred `isnotnull(x)` no longer drops a row with a NULL `x` " +
        "before `y + 1 > 0` raises on it in `y + 1 > 0 AND x > 0`. To place the inferred " +
        "predicates, the optimizer computes the constraints of up to every prefix of the " +
        "condition, which grows quadratically with the number of conjuncts, e.g. about 0.1 " +
        "seconds for 200 conjuncts. A predicate fully pushed down " +
        "to a DSv2 data source is still evaluated by the source before the residual predicates. " +
        "The post-scan order is controlled by " +
        "spark.sql.optimizer.preserveQueryFilterOrder.enabled. In contrast, " +
        "after the scan of a DSv1 source, a pushed predicate that the source does not handle " +
        "is evaluated after the ones that cannot be pushed down. When false, with whole-stage " +
        "codegen, a check is evaluated just before the first conjunct that references its " +
        "column, or after all conjuncts, except after a conjunct that can be NULL (see " +
        s"${LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT.key}), so a conjunct before that " +
        "position can raise an error on a row that the check rejects. Either way, an " +
        "`isnotnull` inferred over a column that can raise an error and that the projection " +
        "right below the filter computes with an expensive expression, e.g. a user-defined " +
        "function, is placed just before the first conjunct at which the conjuncts so far " +
        "imply it, which needs the constraints of prefixes only when the first conjunct that " +
        "reads the column does not imply it alone.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val CASE_SENSITIVE = buildConf(SqlApiConfHelper.CASE_SENSITIVE_KEY)
    .internal()
    .doc("Whether the query analyzer should be case sensitive or not. " +
      "Default to case insensitive. It is highly discouraged to turn on case sensitive mode.")
    .version("1.4.0")
    .booleanConf
    .createWithDefault(false)

  val CONSTRAINT_PROPAGATION_ENABLED = buildConf("spark.sql.constraintPropagation.enabled")
    .internal()
    .doc("When true, the query optimizer will infer and propagate data constraints in the query " +
      "plan to optimize them. Constraint propagation can sometimes be computationally expensive " +
      "for certain kinds of query plans (such as those with a large number of predicates and " +
      "aliases) which might negatively impact overall runtime.")
    .version("2.2.0")
    .booleanConf
    .createWithDefault(true)

  val LEGACY_INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS =
    buildConf("spark.sql.legacy.inferFailableFiltersFromConstraints")
      .internal()
      .doc("When true, the query optimizer also infers a filter from data constraints when " +
        "evaluating it can fail or is otherwise observable, such as `10 / x > 0` from " +
        "`x = y AND 10 / y > 0` in ANSI mode, or a UDF. Such a filter runs on rows that the " +
        "query does not evaluate the expression on, so the query can raise an error that it " +
        "does not raise without the filter. When false, only a filter that `ExprUtils." +
        "canEvaluateUnconditionally` accepts is inferred, which also leaves out some " +
        "expressions that cannot fail, such as `upper(s) = 'A'`. Either way, from the condition " +
        "of a filter right above a projection, nothing is inferred over a column that the " +
        "projection computes with a deterministic expression that can fail or with a " +
        "deterministic user-defined function, " +
        "except, when false, an `isnotnull` check in some cases, which keeps the filter above " +
        "the projection so that the projection evaluates such a function only once. So when " +
        "true, a filter such as `u >= 0` on `f(id) AS u` over a scan evaluates the " +
        "user-defined function `f` twice for each row that passes it.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val INFER_FILTERS_ACROSS_AS_OF_JOIN_ENABLED =
    buildConf("spark.sql.optimizer.inferFiltersAcrossAsOfJoin.enabled")
      .internal()
      .doc("When true, the query optimizer infers filters for the inputs of a sort-merge " +
        "AS-OF join from its ON condition and its other input, such as `q.k = 7` from " +
        "`ON t.k = q.k` and `t.k = 7`, but never a filter that can fail, and only IS NOT NULL " +
        "while spark.sql.legacy.inferFailableFiltersFromConstraints is true. When false, it " +
        "infers no filter across such a join, while each input keeps the filters inferred " +
        "from its own constraints and other joins keep theirs.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val PROPAGATE_DISTINCT_KEYS_ENABLED =
    buildConf("spark.sql.optimizer.propagateDistinctKeys.enabled")
      .internal()
      .doc("When true, the query optimizer will propagate a set of distinct attributes from the " +
        "current node and use it to optimize query.")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(true)

  val EAGER_EVAL_OF_UNRESOLVED_INLINE_TABLE_ENABLED =
    buildConf("spark.sql.parser.eagerEvalOfUnresolvedInlineTable")
      .internal()
      .doc("Controls whether we optimize the ASTree that gets generated when parsing " +
        "VALUES lists (UnresolvedInlineTable) by eagerly evaluating it in the AST Builder.")
      .booleanConf
      .createWithDefault(true)

  val INLINE_TABLE_NON_FOLDABLE_EXPRESSIONS_ENABLED =
    buildConf("spark.sql.inlineTable.nonFoldableExpressions.enabled")
      .internal()
      .doc("When true, VALUES lists (inline tables) may contain expressions that are not " +
        "constant-foldable, such as nondeterministic functions, Scala/Java UDFs, and " +
        "uncorrelated scalar subqueries. Such an inline table is evaluated on executors when " +
        "the query runs instead of being folded into a local relation during analysis. When " +
        "false, these expressions are rejected during analysis.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val ESCAPED_STRING_LITERALS = buildConf("spark.sql.parser.escapedStringLiterals")
    .internal()
    .doc("When true, string literals (including regex patterns) remain escaped in our SQL " +
      "parser. The default is false since Spark 2.0. Setting it to true can restore the behavior " +
      "prior to Spark 2.0.")
    .version("2.2.1")
    .booleanConf
    .createWithDefault(false)

  val PARSER_DFA_CACHE_FLUSH_RATIO =
    buildConf("spark.sql.parser.parserDfaCacheFlushRatio")
      .internal()
      .doc(
        """Like `spark.sql.parser.parserDfaCacheFlushThreshold`, but uses a threshold that is a
          |linear function of the memory allocated to the driver process. Represents the percentage
          |of the driver memory that the DFA cache can consume before it is flushed.
          |
          |Estimates the memory used by the DFA cache, assuming each state consumes
          |`AbstractParser.BYTES_PER_DFA_STATE` bytes. If this value exceeds the product of the
          |driver memory with the config value (interpreted as a percentage), the cache is flushed.
          |
          |Active values should be in the range 0-100, and a negative value disables the feature.
          |If both this config and `spark.sql.parser.parserDfaCacheFlushThreshold` are set, the
          |cache is flushed if either condition is met.
          |Requires `spark.sql.parser.manageParserCaches` to be true to take effect.
          |""".stripMargin)
      .version("4.1.0")
      .doubleConf
      .checkValue(_ <= 100.0, "The ratio must be less than 100%")
      .createWithDefault(-1.0)

  val PARSER_DFA_CACHE_FLUSH_THRESHOLD =
    buildConf("spark.sql.parser.parserDfaCacheFlushThreshold")
      .internal()
      .doc(
        """When positive, release ANTLR caches after parsing a SQL query when the number of states
          |in the DFA cache exceeds the value of the config. DFA states empirically consume about
          |`AbstractParser.BYTES_PER_DFA_STATE` bytes of memory each.
          |
          |ANTLR parsers retain a DFA cache designed to speed up parsing future input. However,
          |there is no limit to how large this cache can become. Parsing large SQL statements can
          |lead to an accumulation of objects in the cache that are unlikely to be reused, causing
          |high GC overhead and eventually OOMs.
          |
          |If this config is set to a negative value, it is ignored.
          |If both this config and `spark.sql.parser.parserDfaCacheFlushRatio` are set, the
          |cache is flushed if either condition is met.
          |Requires `spark.sql.parser.manageParserCaches` to be true to take effect.
          |
          |Can significantly slow down parsing in exchange for better memory stability.
          |""".stripMargin)
      .version("4.1.0")
      .intConf
      .createWithDefault(-1)

  val MANAGE_PARSER_CACHES =
    buildConf("spark.sql.parser.manageParserCaches")
      .internal()
      .doc(
        """When true, we install our own ANTLR caches to manage memory usage. When false, we use the
          |default ANTLR caches. Dependency for
          |`spark.sql.parser.parserDfaCacheFlushThreshold`.""".stripMargin)
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val FILE_COMPRESSION_FACTOR = buildConf("spark.sql.sources.fileCompressionFactor")
    .internal()
    .doc("When estimating the output data size of a table scan, multiply the file size with this " +
      "factor as the estimated data size, in case the data is compressed in the file and lead to " +
      "a heavily underestimated result.")
    .version("2.3.1")
    .doubleConf
    .checkValue(_ > 0, "the value of fileCompressionFactor must be greater than 0")
    .createWithDefault(1.0)

  val PARQUET_SCHEMA_MERGING_ENABLED = buildConf("spark.sql.parquet.mergeSchema")
    .doc("When true, the Parquet data source merges schemas collected from all data files, " +
         "otherwise the schema is picked from the summary file or a random data file " +
         "if no summary file is available.")
    .version("1.5.0")
    .booleanConf
    .createWithDefault(false)

  val PARQUET_SCHEMA_RESPECT_SUMMARIES = buildConf("spark.sql.parquet.respectSummaryFiles")
    .doc("When true, we make assumption that all part-files of Parquet are consistent with " +
         "summary files and we will ignore them when merging schema. Otherwise, if this is " +
         "false, which is the default, we will merge all part-files. This should be considered " +
         "as expert-only option, and shouldn't be enabled before knowing what it means exactly.")
    .version("1.5.0")
    .booleanConf
    .createWithDefault(false)

  val PARQUET_BINARY_AS_STRING = buildConf("spark.sql.parquet.binaryAsString")
    .doc("Some other Parquet-producing systems, in particular Impala and older versions of " +
      "Spark SQL, do not differentiate between binary data and strings when writing out the " +
      "Parquet schema. This flag tells Spark SQL to interpret binary data as a string to provide " +
      "compatibility with these systems.")
    .version("1.1.1")
    .booleanConf
    .createWithDefault(false)

  val PARQUET_INT96_AS_TIMESTAMP = buildConf("spark.sql.parquet.int96AsTimestamp")
    .doc("Some Parquet-producing systems, in particular Impala, store Timestamp into INT96. " +
      "Spark would also store Timestamp as INT96 because we need to avoid precision lost of the " +
      "nanoseconds field. This flag tells Spark SQL to interpret INT96 data as a timestamp to " +
      "provide compatibility with these systems.")
    .version("1.3.0")
    .booleanConf
    .createWithDefault(true)

  val PARQUET_INT96_TIMESTAMP_CONVERSION = buildConf("spark.sql.parquet.int96TimestampConversion")
    .doc("This controls whether timestamp adjustments should be applied to INT96 data when " +
      "converting to timestamps, for data written by Impala.  This is necessary because Impala " +
      "stores INT96 data with a different timezone offset than Hive & Spark.")
    .version("2.3.0")
    .booleanConf
    .createWithDefault(false)

  object ParquetOutputTimestampType extends Enumeration {
    val INT96, TIMESTAMP_MICROS, TIMESTAMP_MILLIS = Value
  }

  val PARQUET_OUTPUT_TIMESTAMP_TYPE = buildConf("spark.sql.parquet.outputTimestampType")
    .doc("Sets which Parquet timestamp type to use when Spark writes data to Parquet files. " +
      "INT96 is a non-standard but commonly used timestamp type in Parquet. TIMESTAMP_MICROS " +
      "is a standard timestamp type in Parquet, which stores number of microseconds from the " +
      "Unix epoch. TIMESTAMP_MILLIS is also standard, but with millisecond precision, which " +
      "means Spark has to truncate the microsecond portion of its timestamp value.")
    .version("2.3.0")
    .enumConf(ParquetOutputTimestampType)
    .createWithDefault(ParquetOutputTimestampType.INT96)

  val PARQUET_COMPRESSION = buildConf("spark.sql.parquet.compression.codec")
    .doc("Sets the compression codec used when writing Parquet files. If either `compression` or " +
      "`parquet.compression` is specified in the table-specific options/properties, the " +
      "precedence would be `compression`, `parquet.compression`, " +
      "`spark.sql.parquet.compression.codec`. Acceptable values include: none, uncompressed, " +
      "snappy, gzip, lzo, brotli, lz4, lz4_raw, zstd.")
    .version("1.1.1")
    .stringConf
    .transform(_.toLowerCase(Locale.ROOT))
    .checkValues(
      Set("none", "uncompressed", "snappy", "gzip", "lzo", "brotli", "lz4", "lz4_raw", "zstd"))
    .createWithDefault("snappy")

  val PARQUET_FILTER_PUSHDOWN_ENABLED = buildConf("spark.sql.parquet.filterPushdown")
    .doc("Enables Parquet filter push-down optimization when set to true.")
    .version("1.2.0")
    .booleanConf
    .createWithDefault(true)

  val PARQUET_FILTER_PUSHDOWN_DATE_ENABLED = buildConf("spark.sql.parquet.filterPushdown.date")
    .doc("If true, enables Parquet filter push-down optimization for Date. " +
      s"This configuration only has an effect when '${PARQUET_FILTER_PUSHDOWN_ENABLED.key}' is " +
      "enabled.")
    .version("2.4.0")
    .internal()
    .booleanConf
    .createWithDefault(true)

  val PARQUET_FILTER_PUSHDOWN_TIMESTAMP_ENABLED =
    buildConf("spark.sql.parquet.filterPushdown.timestamp")
      .doc("If true, enables Parquet filter push-down optimization for Timestamp. " +
        s"This configuration only has an effect when '${PARQUET_FILTER_PUSHDOWN_ENABLED.key}' is " +
        "enabled and Timestamp stored as TIMESTAMP_MICROS or TIMESTAMP_MILLIS type.")
      .version("2.4.0")
      .internal()
      .booleanConf
      .createWithDefault(true)

  val PARQUET_FILTER_PUSHDOWN_DECIMAL_ENABLED =
    buildConf("spark.sql.parquet.filterPushdown.decimal")
      .doc("If true, enables Parquet filter push-down optimization for Decimal. " +
        s"This configuration only has an effect when '${PARQUET_FILTER_PUSHDOWN_ENABLED.key}' is " +
        "enabled.")
      .version("2.4.0")
      .internal()
      .booleanConf
      .createWithDefault(true)

  val PARQUET_FILTER_PUSHDOWN_STRING_STARTSWITH_ENABLED =
    buildConf("spark.sql.parquet.filterPushdown.string.startsWith")
    .doc("If true, enables Parquet filter push-down optimization for string startsWith function. " +
      s"This configuration only has an effect when '${PARQUET_FILTER_PUSHDOWN_ENABLED.key}' is " +
      "enabled.")
    .version("2.4.0")
    .internal()
    .booleanConf
    .createWithDefault(true)

  val PARQUET_FILTER_PUSHDOWN_STRING_PREDICATE_ENABLED =
    buildConf("spark.sql.parquet.filterPushdown.stringPredicate")
      .doc("If true, enables Parquet filter push-down optimization for string predicate such " +
        "as startsWith/endsWith/contains function. This configuration only has an effect when " +
        s"'${PARQUET_FILTER_PUSHDOWN_ENABLED.key}' is enabled.")
      .version("3.4.0")
      .internal()
      .fallbackConf(PARQUET_FILTER_PUSHDOWN_STRING_STARTSWITH_ENABLED)

  val PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD =
    buildConf("spark.sql.parquet.pushdown.inFilterThreshold")
      .doc("For IN predicate, Parquet filter will push-down a set of OR clauses if its " +
        "number of values not exceeds this threshold. Otherwise, Parquet filter will push-down " +
        "a single native Parquet IN predicate over these values. By setting this value to 0 " +
        "this feature can be disabled. " +
        s"This configuration only has an effect when '${PARQUET_FILTER_PUSHDOWN_ENABLED.key}' is " +
        "enabled.")
      .version("2.4.0")
      .internal()
      .intConf
      .checkValue(threshold => threshold >= 0, "The threshold must not be negative.")
      .createWithDefault(10)

  val PARQUET_STORAGE_FILTER_PUSHDOWN_MAX_SPLICED_ROW_GROUP_BYTES =
    buildConf("spark.sql.parquet.storageFilterPushdown.maxSplicedRowGroupBytes")
      .internal()
      .doc("The limit, in bytes, on what the vectorized Parquet reader buffers for one row group " +
        "while it applies a storage filter, which is the surviving rows' key values and row " +
        "ranges. It is an estimate, not a bound on what the column vectors allocate. Off heap, " +
        s"the key values are native memory outside ${MEMORY_OFFHEAP_SIZE.key}, so they come " +
        s"out of ${EXECUTOR_MEMORY_OVERHEAD.key}. Past the limit the reader drops the buffered " +
        "key values and reads the key columns again for the surviving rows. If the row ranges " +
        "alone pass it, the reader reads the row group with no filter applied. The buffer is " +
        "also counted against the task's execution memory, except key values held in off-heap " +
        "column vectors, and a reservation the memory manager denies is handled the same way. " +
        "The scan's metrics count the row groups each of these happens to, by cause. While it " +
        "holds a buffer, the task is one of those sharing on-heap execution memory, as with any " +
        "operator that reserves it.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .bytesConf(ByteUnit.BYTE)
      .checkValue(_ > 0, "must be positive")
      .createWithDefaultString("64MB")

  val PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED =
    buildConf("spark.sql.parquet.storageFilterPushdown.enabled")
      .doc("If true, the vectorized reader of the V1 Parquet file source may apply a runtime " +
        "bloom filter from join runtime filtering while it reads, and skip the pages and row " +
        "groups of the other columns that hold no matching rows. Only ParquetFileFormat itself " +
        "is supported, not its subclasses. A table with a column named " +
        "_tmp_storage_filter_checked is not offered storage filters, and a file holding one " +
        "outside the table's schema is not supported. The filter also stays in the post-scan " +
        "filter, so the answer does not change, with two exceptions. Under " +
        "spark.sql.files.ignoreCorruptFiles the rows returned from a corrupt file can differ. A " +
        "file with a wrong Parquet page index can return wrong rows, even with no pushed data " +
        "filter. Setting parquet.filter.columnindex.enabled to false stops relying on the page " +
        "index, and also turns off page skipping for pushed data filters. Without a page index, " +
        "as in the files pyarrow's write_table writes by default, or with that conf set to " +
        "false, the reader can only skip whole row groups, and it reads the key columns twice in " +
        "the others. With a page index, it can be slower when the matching rows are spread " +
        "across most pages. The matching key values and row ranges of a row group are buffered " +
        "while it is read, up to " +
        s"${PARQUET_STORAGE_FILTER_PUSHDOWN_MAX_SPLICED_ROW_GROUP_BYTES.key}, and counted " +
        "against the task's execution memory, except key values held in off-heap column vectors.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val PARQUET_AGGREGATE_PUSHDOWN_ENABLED = buildConf("spark.sql.parquet.aggregatePushdown")
    .doc("If true, aggregates will be pushed down to Parquet for optimization. Support MIN, MAX " +
      "and COUNT as aggregate expression. For MIN/MAX, support boolean, integer, float and date " +
      "type. For COUNT, support all data types. If statistics is missing from any Parquet file " +
      "footer, exception would be thrown.")
    .version("3.3.0")
    .booleanConf
    .createWithDefault(false)

  val PARQUET_WRITE_LEGACY_FORMAT = buildConf("spark.sql.parquet.writeLegacyFormat")
    .doc("If true, data will be written in a way of Spark 1.4 and earlier. For example, decimal " +
      "values will be written in Apache Parquet's fixed-length byte array format, which other " +
      "systems such as Apache Hive and Apache Impala use. If false, the newer format in Parquet " +
      "will be used. For example, decimals will be written in int-based format. If Parquet " +
      "output is intended for use with systems that do not support this newer format, set to true.")
    .version("1.6.0")
    .booleanConf
    .createWithDefault(false)

  val PARQUET_OUTPUT_COMMITTER_CLASS = buildConf("spark.sql.parquet.output.committer.class")
    .doc("The output committer class used by Parquet. The specified class needs to be a " +
      "subclass of org.apache.hadoop.mapreduce.OutputCommitter. Typically, it's also a subclass " +
      "of org.apache.parquet.hadoop.ParquetOutputCommitter. If it is not, then metadata " +
      "summaries will never be created, irrespective of the value of " +
      "parquet.summary.metadata.level")
    .version("1.5.0")
    .internal()
    .stringConf
    .checkValue(Utils.classIsLoadableAndAssignableFrom(_, classOf[OutputCommitter]),
      s"Class must be loadable and subclass of ${classOf[OutputCommitter].getName}")
    .createWithDefault("org.apache.parquet.hadoop.ParquetOutputCommitter")

  val PARQUET_VECTORIZED_READER_ENABLED =
    buildConf("spark.sql.parquet.enableVectorizedReader")
      .doc("Enables vectorized parquet decoding.")
      .version("2.0.0")
      .booleanConf
      .createWithDefault(true)

  val PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED =
    buildConf("spark.sql.parquet.enableNestedColumnVectorizedReader")
      .doc("Enables vectorized Parquet decoding for nested columns (e.g., struct, list, map). " +
          s"Requires ${PARQUET_VECTORIZED_READER_ENABLED.key} to be enabled.")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(true)

  val LEGACY_PARQUET_RETURN_NULL_STRUCT_IF_ALL_FIELDS_MISSING =
    buildConf("spark.sql.legacy.parquet.returnNullStructIfAllFieldsMissing")
      .internal()
      .doc("When true, if all requested fields of a struct are missing in a parquet file, assume " +
        "the struct is always null, even if other fields are present. The default behavior is " +
        "to fetch and read an arbitrary non-requested field present in the file to determine " +
        "struct nullness. If enabled, schema pruning may cause non-null structs to be read as " +
        "null.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val PARQUET_VECTORIZED_READER_NULL_TYPE_ENABLED =
    buildConf("spark.sql.parquet.enableNullTypeVectorizedReader")
      .internal()
      .doc("Enables vectorized Parquet reader support for NullType columns.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  val PARQUET_RECORD_FILTER_ENABLED = buildConf("spark.sql.parquet.recordLevelFilter.enabled")
    .doc("If true, enables Parquet's native record-level filtering using the pushed down " +
      "filters. " +
      s"This configuration only has an effect when '${PARQUET_FILTER_PUSHDOWN_ENABLED.key}' " +
      "is enabled and the vectorized reader is not used. You can ensure the vectorized reader " +
      s"is not used by setting '${PARQUET_VECTORIZED_READER_ENABLED.key}' to false.")
    .version("2.3.0")
    .booleanConf
    .createWithDefault(false)

  val PARQUET_VECTORIZED_READER_BATCH_SIZE = buildConf("spark.sql.parquet.columnarReaderBatchSize")
    .doc("The number of rows to include in a parquet vectorized reader batch. The number should " +
      "be carefully chosen to minimize overhead and avoid OOMs in reading data.")
    .version("2.4.0")
    .intConf
    .createWithDefault(4096)

  val PARQUET_FIELD_ID_WRITE_ENABLED =
    buildConf("spark.sql.parquet.fieldId.write.enabled")
      .doc("Field ID is a native field of the Parquet schema spec. When enabled, " +
        "Parquet writers will populate the field Id " +
        "metadata (if present) in the Spark schema to the Parquet schema.")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(true)

  val PARQUET_ANNOTATE_VARIANT_LOGICAL_TYPE =
    buildConf("spark.sql.parquet.variant.annotateLogicalType.enabled")
      .internal()
      .doc("When enabled, Spark annotates the variant groups written to Parquet as the parquet " +
        "variant logical type.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  val PARQUET_IGNORE_VARIANT_ANNOTATION =
    buildConf("spark.sql.parquet.ignoreVariantAnnotation")
      .internal()
      .doc("When true, ignore the variant logical type annotation and treat the Parquet " +
        "column in the same way as the underlying struct type")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val PARQUET_READER_RESPECT_UNKNOWN_TYPE_ANNOTATION =
    buildConf("spark.sql.parquet.reader.respectUnknownTypeAnnotation.enabled")
      .internal()
      .doc("When enabled, respects the UNKNOWN type annotation in Parquet files during schema " +
        "inference and infers NullType. When disabled, ignores the UNKNOWN annotation " +
        "and uses the physical type instead.")
      .version("4.1.2")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val PARQUET_FIELD_ID_READ_ENABLED =
    buildConf("spark.sql.parquet.fieldId.read.enabled")
      .doc("Field ID is a native field of the Parquet schema spec. When enabled, Parquet readers " +
        "will use field IDs (if present) in the requested Spark schema to look up Parquet " +
        "fields instead of using column names")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(false)

  val IGNORE_MISSING_PARQUET_FIELD_ID =
    buildConf("spark.sql.parquet.fieldId.read.ignoreMissing")
      .doc("When the Parquet file doesn't have any field IDs but the " +
        "Spark read schema is using field IDs to read, we will silently return nulls " +
        "when this flag is enabled, or error otherwise.")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(false)

  val PARQUET_INFER_TIMESTAMP_NTZ_ENABLED =
    buildConf("spark.sql.parquet.inferTimestampNTZ.enabled")
      .doc("When enabled, Parquet timestamp columns with annotation isAdjustedToUTC = false " +
        "are inferred as TIMESTAMP_NTZ type during schema inference. Otherwise, all the Parquet " +
        "timestamp columns are inferred as TIMESTAMP_LTZ types, except TIMESTAMP(NANOS) " +
        "columns, which this configuration doesn't affect. Note that Spark writes the " +
        "output schema into Parquet's footer metadata on file writing and leverages it on file " +
        "reading. Thus this configuration only affects the schema inference on Parquet files " +
        "which are not written by Spark.")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(true)

  val PARQUET_TIME_TYPE_ALLOW_IS_ADJUSTED_TO_UTC_READ =
    buildConf("spark.sql.parquet.timeType.allowIsAdjustedToUtcRead")
      .doc("When true, Spark infers Parquet TIME columns with isAdjustedToUTC=true as TimeType " +
        "during schema inference, for compatibility with writers such as Apache Arrow. " +
        "When false (default), schema inference rejects such columns with an error. This only " +
        "affects schema inference: a read with an explicit user-specified TimeType schema " +
        "succeeds regardless of this flag, since Spark's zone-less TimeType decodes the same " +
        "time-of-day either way.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val ORC_COMPRESSION = buildConf("spark.sql.orc.compression.codec")
    .doc("Sets the compression codec used when writing ORC files. If either `compression` or " +
      "`orc.compress` is specified in the table-specific options/properties, the precedence " +
      "would be `compression`, `orc.compress`, `spark.sql.orc.compression.codec`. " +
      "Acceptable values include: none, uncompressed, snappy, zlib, lzo, zstd, lz4, brotli.")
    .version("2.3.0")
    .stringConf
    .transform(_.toLowerCase(Locale.ROOT))
    .checkValues(Set("none", "uncompressed", "snappy", "zlib", "lzo", "zstd", "lz4", "brotli"))
    .createWithDefault("zstd")

  val ORC_IMPLEMENTATION = buildConf("spark.sql.orc.impl")
    .doc("When native, use the native version of ORC support instead of the ORC library in Hive. " +
      "It is 'hive' by default prior to Spark 2.4.")
    .version("2.3.0")
    .internal()
    .stringConf
    .checkValues(Set("hive", "native"))
    .createWithDefault("native")

  val ORC_VECTORIZED_READER_ENABLED = buildConf("spark.sql.orc.enableVectorizedReader")
    .doc("Enables vectorized orc decoding.")
    .version("2.3.0")
    .booleanConf
    .createWithDefault(true)

  val ORC_VECTORIZED_READER_BATCH_SIZE = buildConf("spark.sql.orc.columnarReaderBatchSize")
    .doc("The number of rows to include in a orc vectorized reader batch. The number should " +
      "be carefully chosen to minimize overhead and avoid OOMs in reading data.")
    .version("2.4.0")
    .intConf
    .createWithDefault(4096)

  val ORC_VECTORIZED_WRITER_BATCH_SIZE = buildConf("spark.sql.orc.columnarWriterBatchSize")
    .doc("The number of rows to include in a orc vectorized writer batch. The number should " +
      "be carefully chosen to minimize overhead and avoid OOMs in writing data.")
    .version("3.4.0")
    .intConf
    .createWithDefault(1024)

  val ORC_VECTORIZED_READER_NESTED_COLUMN_ENABLED =
    buildConf("spark.sql.orc.enableNestedColumnVectorizedReader")
      .doc("Enables vectorized orc decoding for nested column.")
      .version("3.2.0")
      .booleanConf
      .createWithDefault(true)

  val ORC_FILTER_PUSHDOWN_ENABLED = buildConf("spark.sql.orc.filterPushdown")
    .doc("When true, enable filter pushdown for ORC files.")
    .version("1.4.0")
    .booleanConf
    .createWithDefault(true)

  val ORC_AGGREGATE_PUSHDOWN_ENABLED = buildConf("spark.sql.orc.aggregatePushdown")
    .doc("If true, aggregates will be pushed down to ORC for optimization. Support MIN, MAX and " +
      "COUNT as aggregate expression. For MIN/MAX, support boolean, integer, float and date " +
      "type. For COUNT, support all data types. If statistics is missing from any ORC file " +
      "footer, exception would be thrown.")
    .version("3.3.0")
    .booleanConf
    .createWithDefault(false)

  val ORC_SCHEMA_MERGING_ENABLED = buildConf("spark.sql.orc.mergeSchema")
    .doc("When true, the Orc data source merges schemas collected from all data files, " +
      "otherwise the schema is picked from a random data file.")
    .version("3.0.0")
    .booleanConf
    .createWithDefault(false)

  val HIVE_METASTORE_DROP_PARTITION_BY_NAME =
    buildConf("spark.sql.hive.dropPartitionByName.enabled")
      .doc("When true, Spark will get partition name rather than partition object " +
           "to drop partition, which can improve the performance of drop partition.")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(false)

  val HIVE_METASTORE_PARTITION_PRUNING =
    buildConf("spark.sql.hive.metastorePartitionPruning")
      .doc("When true, some predicates will be pushed down into the Hive metastore so that " +
           "unmatching partitions can be eliminated earlier.")
      .version("1.5.0")
      .booleanConf
      .createWithDefault(true)

  val HIVE_METASTORE_PARTITION_PRUNING_INSET_THRESHOLD =
    buildConf("spark.sql.hive.metastorePartitionPruningInSetThreshold")
      .doc("The threshold of set size for InSet predicate when pruning partitions through Hive " +
        "Metastore. When the set size exceeds the threshold, we rewrite the InSet predicate " +
        "to be greater than or equal to the minimum value in set and less than or equal to the " +
        "maximum value in set. Larger values may cause Hive Metastore stack overflow. But for " +
        "InSet inside Not with values exceeding the threshold, we won't push it to Hive Metastore."
      )
      .version("3.1.0")
      .internal()
      .intConf
      .checkValue(_ > 0, "The value of metastorePartitionPruningInSetThreshold must be positive")
      .createWithDefault(1000)

  val HIVE_METASTORE_PARTITION_PRUNING_FALLBACK_ON_EXCEPTION =
    buildConf("spark.sql.hive.metastorePartitionPruningFallbackOnException")
      .doc("Whether to fallback to get all partitions from Hive metastore and perform partition " +
        "pruning on Spark client side, when encountering MetaException from the metastore. Note " +
        "that Spark query performance may degrade if this is enabled and there are many " +
        "partitions to be listed. If this is disabled, Spark will fail the query instead.")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(false)

  val HIVE_METASTORE_PARTITION_PRUNING_FAST_FALLBACK =
    buildConf("spark.sql.hive.metastorePartitionPruningFastFallback")
      .doc("When this config is enabled, if the predicates are not supported by Hive or Spark " +
        "does fallback due to encountering MetaException from the metastore, " +
        "Spark will instead prune partitions by getting the partition names first " +
        "and then evaluating the filter expressions on the client side. " +
        "Note that the predicates with TimeZoneAwareExpression is not supported.")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(false)

  val HIVE_MANAGE_FILESOURCE_PARTITIONS =
    buildConf("spark.sql.hive.manageFilesourcePartitions")
      .doc("When true, enable metastore partition management for file source tables as well. " +
           "This includes both datasource and converted Hive tables. When partition management " +
           "is enabled, datasource tables store partition in the Hive metastore, and use the " +
           s"metastore to prune partitions during query planning when " +
           s"${HIVE_METASTORE_PARTITION_PRUNING.key} is set to true.")
      .version("2.1.1")
      .booleanConf
      .createWithDefault(true)

  val HIVE_FILESOURCE_PARTITION_FILE_CACHE_SIZE =
    buildConf("spark.sql.hive.filesourcePartitionFileCacheSize")
      .doc("When nonzero, enable caching of partition file metadata in memory. All tables share " +
           "a cache that can use up to specified num bytes for file metadata. This conf only " +
           "has an effect when hive filesource partition management is enabled.")
      .version("2.1.1")
      .longConf
      .createWithDefault(250 * 1024 * 1024)

  object HiveCaseSensitiveInferenceMode extends Enumeration {
    val INFER_AND_SAVE, INFER_ONLY, NEVER_INFER = Value
  }

  val HIVE_CASE_SENSITIVE_INFERENCE = buildConf("spark.sql.hive.caseSensitiveInferenceMode")
    .internal()
    .doc("Sets the action to take when a case-sensitive schema cannot be read from a Hive Serde " +
      "table's properties when reading the table with Spark native data sources. Valid options " +
      "include INFER_AND_SAVE (infer the case-sensitive schema from the underlying data files " +
      "and write it back to the table properties), INFER_ONLY (infer the schema but don't " +
      "attempt to write it to the table properties) and NEVER_INFER (the default mode-- fallback " +
      "to using the case-insensitive metastore schema instead of inferring).")
    .version("2.1.1")
    .enumConf(HiveCaseSensitiveInferenceMode)
    .createWithDefault(HiveCaseSensitiveInferenceMode.NEVER_INFER)

  val HIVE_TABLE_PROPERTY_LENGTH_THRESHOLD =
    buildConf("spark.sql.hive.tablePropertyLengthThreshold")
      .internal()
      .doc("The maximum length allowed in a single cell when storing Spark-specific information " +
        "in Hive's metastore as table properties. Currently it covers 2 things: the schema's " +
        "JSON string, the histogram of column statistics.")
      .version("3.2.0")
      .intConf
      .createOptional

  val HIVE_TABLE_SHOW_CREATE_TABLE_AS_SERDE =
    buildConf("spark.sql.hive.showCreateTableAsSerde")
      .doc("Whether to render the SHOW CREATE TABLE (without `AS SERDE`) statement of Hive table " +
        "in the Hive DDL format. This is only for display purpose and does not affect how Spark " +
        "reads or writes Hive tables.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val OPTIMIZER_METADATA_ONLY = buildConf("spark.sql.optimizer.metadataOnly")
    .internal()
    .doc("When true, enable the metadata-only query optimization that use the table's metadata " +
      "to produce the partition columns instead of table scans. It applies when all the columns " +
      "scanned are partition columns and the query has an aggregate operator that satisfies " +
      "distinct semantics. By default the optimization is disabled, and deprecated as of Spark " +
      "3.0 since it may return incorrect results when the files are empty, see also SPARK-26709. " +
      "It will be removed in the future releases. If you must use, use 'SparkSessionExtensions' " +
      "instead to inject it as a custom rule.")
    .version("2.1.1")
    .booleanConf
    .createWithDefault(false)

  val COLUMN_NAME_OF_CORRUPT_RECORD = buildConf("spark.sql.columnNameOfCorruptRecord")
    .doc("The name of internal column for storing raw/un-parsed JSON and CSV records that fail " +
      "to parse.")
    .version("1.2.0")
    .stringConf
    .createWithDefault("_corrupt_record")

  val BROADCAST_TIMEOUT = buildConf("spark.sql.broadcastTimeout")
    .doc("Timeout in seconds for the broadcast wait time in broadcast joins.")
    .version("1.3.0")
    .timeConf(TimeUnit.SECONDS)
    .createWithDefaultString(s"${5 * 60}")

  val MAX_BROADCAST_TABLE_SIZE = buildConf("spark.sql.maxBroadcastTableSize")
    .doc("The maximum table size in bytes that can be broadcast in broadcast joins.")
    .version("4.1.0")
    .bytesConf(ByteUnit.BYTE)
    .createWithDefault(8L << 30)

  val JOIN_EXTERNAL_LOOKUP_ENABLED =
    buildConf("spark.sql.join.externalLookup.enabled")
      .internal()
      // The hint resolves to a marker only when this is true, so it changes how the body of a
      // view resolves, and a view follows the session of its caller, as for the cache options.
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .doc("When true, Spark runs a stream-static join as an external lookup join when its " +
        "right side reads a table that supports only lookups (a table with the EXTERNAL_LOOKUP " +
        "capability and without BATCH_READ), or when its right side carries the " +
        "EXTERNAL_LOOKUP hint. When false, Spark ignores the EXTERNAL_LOOKUP hint with a " +
        "warning and plans such a join as an ordinary join, and a query that reads a table " +
        "that supports only lookups fails because the table does not support batch reads.")
      .version("4.4.0")
      .booleanConf
      .createWithDefault(true)

  val JOIN_EXTERNAL_LOOKUP_MAX_BATCH_BYTES =
    buildConf("spark.sql.join.externalLookup.maxBatchBytes")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .doc("Size in bytes of input rows at which an external lookup join stops adding rows to " +
        "a lookup request. The row that reaches this size stays in the request, so a request " +
        "can exceed it by one row. A request always takes at least one row, and never more than " +
        "1000. Its rows are also no more than the parameter rows that the source allows, unless " +
        "they share one parameter row, as with a range lookup.")
      .version("4.4.0")
      .bytesConf(ByteUnit.BYTE)
      .checkValue(_ > 0, "External lookup join max batch bytes must be positive")
      .createWithDefaultString("64m")

  val JOIN_EXTERNAL_LOOKUP_REAL_TIME_MODE_MAX_BATCH_ROWS =
    buildConf("spark.sql.join.externalLookup.realTimeMode.maxBatchRows")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .doc("Number of stream rows at which an external lookup join stops adding rows to a " +
        "lookup request in Real-Time Mode. A Real-Time Mode batch runs until its duration " +
        "elapses, not until its input ends, so a row in a request that is not full waits for " +
        "more rows or for the end of the batch. With the default of 1, the join sends each " +
        "row's request as soon as it reads the row, and the lookup cache, when enabled, serves " +
        "keys that repeat. A larger value sends fewer requests, but a row can wait longer for " +
        "its output. A request also keeps the other bounds of a micro-batch request, which " +
        "spark.sql.join.externalLookup.maxBatchBytes describes. Micro-batch queries do not use " +
        "this configuration.")
      .version("4.4.0")
      .intConf
      .checkValue(_ > 0, "External lookup join real-time mode max batch rows must be positive")
      .createWithDefault(1)

  val JOIN_EXTERNAL_LOOKUP_STARTUP_CHECK_ENABLED =
    buildConf("spark.sql.join.externalLookup.startupCheck.enabled")
      .internal()
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .doc("When true, a streaming query plans its external lookup joins once when its " +
        "execution starts, including the planning calls to their connectors. A planning error " +
        "of a lookup join or of its connector contract then stops the query before its " +
        "first micro-batch, also without data. Any other planning error is left to the first " +
        "micro-batch, such as one that an ordinary join raises too, or an exception that the " +
        "connector throws while Spark plans the lookup. When false, those lookup join errors " +
        "fail the first micro-batch that runs.")
      .version("4.4.0")
      .booleanConf
      .createWithDefault(true)

  val JOIN_EXTERNAL_LOOKUP_CACHE_ENABLED =
    buildConf("spark.sql.join.externalLookup.cache.enabled")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .doc("When true, external lookup join caches the complete lookup result of each key, " +
        "including a key with no result, within a task, per input partition (a task that reads " +
        "several input partitions, e.g. after coalesce, has one cache per partition). A cached " +
        "result is reused as it was read. A left semi or left anti join caches one row of a " +
        "key instead when any row of the key gives its answer. This configuration can be " +
        "overridden per join with the EXTERNAL_LOOKUP hint option 'cache_enabled', a string " +
        "parameter of the form key=value such as 'cache_enabled=false'. A string parameter of " +
        "the hint that does not contain '=' names a relation. At present, a join whose source " +
        "serves a range comparison (<, <=, >, >=) with a stream-side value caches nothing, " +
        "whatever this configuration or the hint option says.")
      .version("4.4.0")
      .booleanConf
      .createWithDefault(true)

  val JOIN_EXTERNAL_LOOKUP_CACHE_MAX_BYTES =
    buildConf("spark.sql.join.externalLookup.cache.maxBytes")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .doc("Maximum size of one external lookup join cache, that is per input partition of a " +
        "task: the binary size of its lookup keys and of their result rows, after lookup-side " +
        "projections and filters, plus a fixed overhead per key and per row for the objects " +
        "that hold them. Beyond it, the least recently " +
        "used keys are evicted. A key whose result rows take more than a sixteenth of it is " +
        "returned but not cached. It can be overridden per join with the EXTERNAL_LOOKUP hint " +
        "option 'cache_max_bytes'. While a request is read, the rows that it adds to the cache " +
        "are buffered first, up to this size again, so a partition can briefly hold up to twice " +
        "this size.")
      .version("4.4.0")
      .bytesConf(ByteUnit.BYTE)
      .checkValue(_ > 0, errorClass = "POSITIVE_VALUE", parameters = _ => Map.empty)
      .createWithDefaultString("16m")

  val JOIN_EXTERNAL_LOOKUP_CACHE_TTL = {
    val builder = buildConf("spark.sql.join.externalLookup.cache.ttl")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .doc("Time-to-live of a cached external lookup join result, such as 30s or 10m, counted " +
        "from when the result is cached, not from its last use. A number without a unit is in " +
        "milliseconds. A value of 0 disables expiration. It can be overridden per join with the " +
        "EXTERNAL_LOOKUP hint option 'cache_ttl'. A value with a unit must be a whole number " +
        "of milliseconds, so 250us is rejected.")
      .version("4.4.0")
    // A millisecond time configuration drops a part below a millisecond, so 250us would read as 0,
    // which turns expiry off. The value is checked as it was written, as the hint option is.
    val millis = builder.timeConf(TimeUnit.MILLISECONDS)
    new TypedConfigBuilder[Long](builder, { value =>
      val parsed = millis.converter(value)
      if (!isWholeMillis(value)) {
        throw new SparkIllegalArgumentException(
          errorClass = "INVALID_CONF_VALUE.WHOLE_MILLISECONDS",
          messageParameters = Map("confName" -> builder.key, "confValue" -> value))
      }
      parsed
    }, millis.stringConverter)
      .checkValue(_ >= 0, errorClass = "MUST_BE_NON_NEGATIVE", parameters = _ => Map.empty)
      .createWithDefault(0L)
  }

  /**
   * Whether the time string `value` is a whole number of milliseconds, as a bare number is. It
   * expects a value that the time parser accepts. The finest unit of JavaUtils.timeStringAs is a
   * microsecond, so the microsecond count of a `us` value is exact, and a coarser unit is always
   * whole. A nanosecond count would saturate at Long.MaxValue for 10000000000000001us and hide
   * its remainder.
   */
  private[sql] def isWholeMillis(value: String): Boolean = {
    import org.apache.spark.network.util.JavaUtils.timeStringAs
    !value.exists(_.isLetter) || timeStringAs(value.trim, TimeUnit.MICROSECONDS) ==
      TimeUnit.MILLISECONDS.toMicros(timeStringAs(value.trim, TimeUnit.MILLISECONDS))
  }

  val INTERRUPT_ON_CANCEL = buildConf("spark.sql.execution.interruptOnCancel")
    .doc("When true, all running tasks will be interrupted if one cancels a query.")
    .version("4.0.0")
    .booleanConf
    .createWithDefault(true)

  // This is only used for the thriftserver
  val THRIFTSERVER_POOL = buildConf("spark.sql.thriftserver.scheduler.pool")
    .doc("Set a Fair Scheduler pool for a JDBC client session.")
    .version("1.1.1")
    .stringConf
    .createOptional

  val THRIFTSERVER_INCREMENTAL_COLLECT =
    buildConf("spark.sql.thriftServer.incrementalCollect")
      .internal()
      .doc("When true, enable incremental collection for execution in Thrift Server.")
      .version("2.0.3")
      .booleanConf
      .createWithDefault(false)

  val THRIFTSERVER_FORCE_CANCEL =
    buildConf("spark.sql.thriftServer.interruptOnCancel")
      .doc("When true, all running tasks will be interrupted if one cancels a query. " +
        "When false, all running tasks will remain until finished.")
      .version("3.2.0")
      .fallbackConf(INTERRUPT_ON_CANCEL)

  val THRIFTSERVER_QUERY_TIMEOUT =
    buildConf("spark.sql.thriftServer.queryTimeout")
      .doc("Set a query duration timeout in seconds in Thrift Server. If the timeout is set to " +
        "a positive value, a running query will be cancelled automatically when the timeout is " +
        "exceeded, otherwise the query continues to run till completion. If timeout values are " +
        "set for each statement via `java.sql.Statement.setQueryTimeout` and they are smaller " +
        "than this configuration value, they take precedence. If you set this timeout and prefer " +
        "to cancel the queries right away without waiting task to finish, consider enabling " +
        s"${THRIFTSERVER_FORCE_CANCEL.key} together.")
      .version("3.1.0")
      .timeConf(TimeUnit.SECONDS)
      .createWithDefault(0L)

  val THRIFTSERVER_UI_STATEMENT_LIMIT =
    buildConf("spark.sql.thriftserver.ui.retainedStatements")
      .doc("The number of SQL statements kept in the JDBC/ODBC web UI history.")
      .version("1.4.0")
      .intConf
      .createWithDefault(200)

  val THRIFTSERVER_UI_SESSION_LIMIT = buildConf("spark.sql.thriftserver.ui.retainedSessions")
    .doc("The number of SQL client sessions kept in the JDBC/ODBC web UI history.")
    .version("1.4.0")
    .intConf
    .createWithDefault(200)

  val THRIFTSERVER_CATALOG_METADATA_ENABLED =
    buildConf("spark.sql.thriftServer.catalogMetadata.enabled")
      .doc("When true, JDBC metadata operations (getCatalogs, getSchemas, getTables, " +
        "getColumns) are DataSource V2 catalog-aware: getCatalogs returns all loaded catalogs, " +
        "and TABLE_CAT is populated with the real catalog name. When false, the legacy behavior " +
        "is preserved (empty TABLE_CAT and getCatalogs returns no rows). " +
        "Known limitation: when the current catalog is a DSv2 catalog and this conf is enabled, " +
        "getSchemas lists the DSv2 catalog's namespaces while getTables/getColumns still " +
        "enumerate session catalog (spark_catalog) objects until DSv2 routing for those " +
        "operations lands in a follow-up.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val DATA_SOURCE_DONT_ASSERT_ON_PREDICATE =
    buildConf("spark.sql.dataSource.skipAssertOnPredicatePushdown")
      .internal()
      .doc("Enable skipping assert when expression in not translated to predicate.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(!Utils.isTesting)

  val DATA_SOURCE_ALWAYS_CREATE_V2_PREDICATE =
    buildConf("spark.sql.dataSource.alwaysCreateV2Predicate")
      .internal()
      .doc("When true, the v2 push-down framework always wraps the expression that returns " +
        "boolean type with a v2 Predicate so that it can be pushed down.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  val DATA_SOURCE_V2_JOIN_PUSHDOWN =
    buildConf("spark.sql.optimizer.datasourceV2JoinPushdown")
      .internal()
      .version("4.1.0")
      .doc("When this config is set to true, join is tried to be pushed down" +
        "for DSv2 data sources in V2ScanRelationPushdown optimization rule.")
      .booleanConf
      .createWithDefault(Utils.isTesting)

  val DATA_SOURCE_V2_JOIN_PUSHDOWN_VALIDATION =
    buildConf("spark.sql.optimizer.datasourceV2JoinPushdown.validation.enabled")
      .internal()
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .version("4.5.0")
      .doc("When true, Spark validates pushed-down JDBC joins if the dialect provides a " +
        "zero-row query, and runs the join itself if validation throws an error. SQL Server " +
        "joins with a nonempty prepareQuery are then not pushed down.")
      .booleanConf
      .createWithDefault(true)

  val LEGACY_PUSH_DOWN_DATETIME_IGNORING_TIME_ZONE =
    buildConf("spark.sql.legacy.dataSource.pushDownDatetimeIgnoringTimeZone")
      .internal()
      .doc("When true (legacy behavior), the Data Source V2 push-down framework pushes " +
        "zone-dependent casts and datetime field extractions without their time zone, so a " +
        "source evaluates them in its own zone. When false, they are pushed only when the " +
        "expression's time zone has the rules of the JVM default time zone. A command whose " +
        "condition has to reach the source, a DELETE on a Data Source V2 table without " +
        "row-level operations or an overwrite by condition (DataFrameWriterV2.overwrite, " +
        "INSERT INTO ... REPLACE WHERE), fails to plan with the cannot-translate-expression " +
        "error when the session time zone keeps such an expression from being pushed.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_PUSH_DOWN_DECIMAL_ARITHMETIC_IGNORING_RESULT_SCALE =
    buildConf("spark.sql.legacy.dataSource.pushDownDecimalArithmeticIgnoringResultScale")
      .internal()
      .doc("When true (legacy behavior), the Data Source V2 push-down framework pushes decimal " +
        "division, and decimal addition, subtraction and multiplication whose result Spark " +
        "rounds to a smaller scale, without their result type, so a source computes them with " +
        "its own scale. When false, Spark evaluates them. A command whose condition has to " +
        "reach the source, a DELETE on a Data Source V2 table without row-level operations or " +
        "an overwrite by condition (DataFrameWriterV2.overwrite, INSERT INTO ... REPLACE WHERE), " +
        "fails to plan with the cannot-translate-expression error when its condition contains " +
        "such arithmetic.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val PRESERVE_QUERY_FILTER_ORDER =
    buildConf("spark.sql.optimizer.preserveQueryFilterOrder.enabled")
      .doc("When true, preserves the order and grouping of filters in the query when planning " +
        "Data Source V2 scans, excluding filters fully evaluated by the data source. Other " +
        "optimizer rules may still rewrite filters. When false, Spark evaluates post-scan " +
        "filters in the order returned by filter pushdown and combines them with " +
        "left-associated ANDs. This can place filters translated for the data source before " +
        "filters Spark cannot translate.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  // This is used to set the default data source
  val DEFAULT_DATA_SOURCE_NAME = buildConf("spark.sql.sources.default")
    .doc("The default data source to use in input/output.")
    .version("1.3.0")
    .stringConf
    .createWithDefault("parquet")

  val CONVERT_CTAS = buildConf("spark.sql.hive.convertCTAS")
    .internal()
    .doc("When true, a table created by a Hive CTAS statement (no USING clause) " +
      "without specifying any storage property will be converted to a data source table, " +
      s"using the data source set by ${DEFAULT_DATA_SOURCE_NAME.key}.")
    .version("2.0.0")
    .booleanConf
    .createWithDefault(false)

  val GATHER_FASTSTAT = buildConf("spark.sql.hive.gatherFastStats")
      .internal()
      .doc("When true, fast stats (number of files and total size of all files) will be gathered" +
        " in parallel while repairing table partitions to avoid the sequential listing in Hive" +
        " metastore.")
      .version("2.0.1")
      .booleanConf
      .createWithDefault(true)

  /**
   * Output style for binary data.
   */
  object BinaryOutputStyle extends Enumeration {
    type BinaryOutputStyle = Value
    val
    /**
     * Output as UTF-8 string.
     * [83, 112, 97, 114, 107] -> "Spark"
     */
    UTF8: Value = Value("UTF-8")
    /**
     * Output as comma separated byte array string.
     * [83, 112, 97, 114, 107] -> [83, 112, 97, 114, 107]
     */
    val BASIC,
    /**
     * Output as base64 encoded string.
     * [83, 112, 97, 114, 107] -> U3Bhcmsg
     */
    BASE64,
    /**
     * Output as hex string.
     * [83, 112, 97, 114, 107] -> 537061726b
     */
    HEX,
    /**
     * Output as discrete hex string.
     * [83, 112, 97, 114, 107] -> [53 70 61 72 6b]
     */
    HEX_DISCRETE = Value
  }

  val BINARY_OUTPUT_STYLE = buildConf("spark.sql.binaryOutputStyle")
    .doc("The output style used display binary data. Valid values are 'UTF-8', " +
      "'BASIC', 'BASE64', 'HEX', and 'HEX_DISCRETE'.")
    .version("4.0.0")
    .enumConf(BinaryOutputStyle)
    .createOptional

  val PARTITION_COLUMN_TYPE_INFERENCE =
    buildConf("spark.sql.sources.partitionColumnTypeInference.enabled")
      .doc("When true, automatically infer the data types for partitioned columns.")
      .version("1.5.0")
      .booleanConf
      .createWithDefault(true)

  val BUCKETING_ENABLED = buildConf("spark.sql.sources.bucketing.enabled")
    .doc("When false, we will treat bucketed table as normal table")
    .version("2.0.0")
    .booleanConf
    .createWithDefault(true)

  val V2_BUCKETING_ENABLED = buildConf("spark.sql.sources.v2.bucketing.enabled")
      .doc(s"Similar to ${BUCKETING_ENABLED.key}, this config is used to enable bucketing for V2 " +
        "data sources. When turned on, Spark will recognize the specific distribution " +
        "reported by a V2 data source through SupportsReportPartitioning, and will try to " +
        "avoid shuffle if necessary.")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(true)

  val V2_BUCKETING_PUSH_PART_VALUES_ENABLED =
    buildConf("spark.sql.sources.v2.bucketing.pushPartValues.enabled")
      .doc(s"Whether to pushdown common partition values when ${V2_BUCKETING_ENABLED.key} is " +
        "enabled. When turned on, if both sides of a join are of KeyedPartitioning and if " +
        "they share compatible partition keys, even if they don't have the exact same partition " +
        "values, Spark will calculate a superset of partition values and pushdown that info to " +
        "group partition nodes, which will use empty partitions for the missing partition values " +
        "on either side. This could help to eliminate unnecessary shuffles")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(true)

  val V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED =
    buildConf("spark.sql.sources.v2.bucketing.partiallyClusteredDistribution.enabled")
      .doc("During a storage-partitioned join, whether to allow input partitions to be " +
        "partially clustered, when both sides of the join are of KeyedPartitioning. At " +
        "planning time, Spark will pick the side with less data size based on table " +
        "statistics, group and replicate them to match the other side. This is an optimization " +
        "on skew join and can help to reduce data skewness when certain partitions are assigned " +
        s"large amount of data. This config requires both ${V2_BUCKETING_ENABLED.key} and " +
        s"${V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key} to be enabled")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(false)

  val V2_BUCKETING_SHUFFLE_ENABLED =
    buildConf("spark.sql.sources.v2.bucketing.shuffle.enabled")
      .doc("During a storage-partitioned join, whether to allow to shuffle only one side. " +
        "When only one side is KeyedPartitioning, if the conditions are met, spark will " +
        "only shuffle the other side. This optimization will reduce the amount of data that " +
        s"needs to be shuffle. This config requires ${V2_BUCKETING_ENABLED.key} to be enabled")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION =
    buildConf("spark.sql.sources.v2.bucketing.requireAllClusterKeysForCoPartition.enabled")
      .doc("When true, a storage-partitioned join, or the one-side shuffle of " +
        s"${V2_BUCKETING_SHUFFLE_ENABLED.key}, runs on the partition keys only if they cover " +
        "every join, cogroup or MERGE key. Set it to false to also allow partition keys that " +
        "cover only some of those keys, at the risk of data skew and reduced parallelism from " +
        "the coarser storage partitioning. Hash partitionings still follow " +
        s"${REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key}. Defaults to that config.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .fallbackConf(REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION)

   val V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS =
    buildConf("spark.sql.sources.v2.bucketing.allowKeysSubsetOfPartitionKeys.enabled")
      .withAlternative("spark.sql.sources.v2.bucketing.allowJoinKeysSubsetOfPartitionKeys.enabled")
      .doc("Whether to allow storage-partitioned operations (joins, aggregates, and windows) in " +
        "the case where the operation's keys are a subset of the partition keys of the source " +
        "tables. At planning time, Spark will group the partitions by only those keys that are " +
        "in the operation's keys. That is currently enabled only if " +
        s"${REQUIRE_ALL_CLUSTER_KEYS_FOR_DISTRIBUTION.key} is false. The two sides of a join " +
        "can also be paired on the partition keys they share, with one side's keys reordered or " +
        "positions the other side does not have dropped, even where the operation's keys " +
        "include every partition column; the operation then runs on the partitions of the kept " +
        "layout, which can be fewer than a shuffle would give. A position that is the only " +
        "coverage of an operation key is dropped only if " +
        s"${V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key} is false. This config " +
        "also gates grouping a partitioning whose keys collapsed, that is, where a projection " +
        "or a reduction mapped keys that were distinct in the source onto the same key, so that " +
        "grouping them would produce a partition larger than any the source declared. That " +
        s"applies regardless of ${REQUIRE_ALL_CLUSTER_KEYS_FOR_DISTRIBUTION.key}. It does not " +
        "apply to duplicate keys the source itself reported, which are grouped without this config."
      )
      .version("4.0.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS =
    buildConf("spark.sql.sources.v2.bucketing.allowCompatibleTransforms.enabled")
      .doc("Whether to allow storage-partition join in the case where the partition transforms " +
        "are compatible but not identical.  This config requires both " +
        s"${V2_BUCKETING_ENABLED.key} and ${V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key} to be " +
        s"enabled and ${V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key} " +
        "to be disabled."
      )
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val V2_BUCKETING_PARTITION_FILTER_ENABLED =
    buildConf("spark.sql.sources.v2.bucketing.partition.filter.enabled")
      .doc(s"Whether to filter partitions when running storage-partition join. " +
        s"When enabled, partitions without matches on the other side can be omitted for " +
        s"scanning, if allowed by the join type. This config requires " +
        s"${V2_BUCKETING_ENABLED.key} to be enabled, together with either " +
        s"${V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key} or " +
        s"${V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key}.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val V2_BUCKETING_SORTING_ENABLED =
    buildConf("spark.sql.sources.v2.bucketing.sorting.enabled")
      .doc(s"When turned on, Spark will recognize the specific distribution reported by " +
        s"a V2 data source through SupportsReportPartitioning, and will try to avoid a shuffle " +
        s"if possible when sorting by those columns. This config requires " +
        s"${V2_BUCKETING_ENABLED.key} to be enabled.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED =
    buildConf("spark.sql.sources.v2.bucketing.partitionKeyOrdering.enabled")
      .doc("When enabled, Spark derives output ordering from the partition key expressions of " +
        "a V2 data source that reports a KeyedPartitioning and no ordering that Spark keeps for " +
        "the scan output. For example, the source reports none, an empty one, or one that " +
        "starts with a sort order on a column pruned from the scan output or on a partition " +
        "transform and has no later sort order on a partition key other than a transform. " +
        "Within a single partition all rows share the same key value, so the data is trivially " +
        "sorted by those expressions. Partition transforms such as `days(ts)` or `bucket(8, id)` " +
        "are left out of the ordering. Requires " +
        s"${V2_BUCKETING_ENABLED.key} to be enabled.")
      .version("4.2.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val V2_BUCKETING_PRESERVE_KEY_ORDERING_ON_COALESCE_ENABLED =
    buildConf("spark.sql.sources.v2.bucketing.preserveKeyOrderingOnCoalesce.enabled")
      .doc("When enabled, Spark preserves sort orders over partition key expressions when " +
        "GroupPartitionsExec coalesces multiple input partitions into one output partition. " +
        "Because all merged partitions share the same partition key value, sort orders over " +
        "those key expressions remain valid after the merge. This applies to both the ordering " +
        "reported via SupportsReportOrdering and the ordering derived from " +
        s"${V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED.key}. Sort orders over partition " +
        "transforms such as `days(ts)` or `bucket(8, id)` are left out. Requires " +
        s"${V2_BUCKETING_ENABLED.key} to be enabled.")
      .version("4.2.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED =
    buildConf("spark.sql.sources.v2.bucketing.preserveOrderingOnCoalesce.enabled")
      .doc(s"When turned on, GroupPartitionsExec will use sorted merge to preserve full " +
        s"ordering (as opposed to the key-derived ordering preserved by " +
        s"${V2_BUCKETING_PRESERVE_KEY_ORDERING_ON_COALESCE_ENABLED.key}) when coalescing " +
        s"multiple partitions with the same key. This allows eliminating downstream sorts when " +
        s"data is both partitioned and sorted. When this config is enabled, the effect of " +
        s"${V2_BUCKETING_PRESERVE_KEY_ORDERING_ON_COALESCE_ENABLED.key} is fully subsumed: " +
        s"full ordering implies key-derived ordering. However, sorted merge uses more resources " +
        s"(priority queue, comparison overhead) than simple concatenation, especially when " +
        s"coalescing many partitions. When turned off, only key-derived ordering is preserved " +
        s"during coalescing. This config requires ${V2_BUCKETING_ENABLED.key} to be enabled.")
      .version("4.2.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val V2_BUCKETING_SKEW_JOIN_ENABLED =
    buildConf("spark.sql.sources.v2.bucketing.skewJoin.enabled")
      .doc("During a storage-partitioned join, whether to split skewed key groups instead of " +
        "coalescing each key's input partitions into a single partition. A key group is skewed " +
        "when its input partition count on a join side is larger than the maximum of " +
        "spark.sql.sources.v2.bucketing.skewJoin.skewedPartitionsPerGroupThreshold and " +
        "that side's median group count times " +
        "spark.sql.sources.v2.bucketing.skewJoin.skewedGroupFactor. An eligible skewed side " +
        "spreads its input partitions over output partitions holding " +
        "about spark.sql.sources.v2.bucketing.advisoryInputPartitionsPerOutputPartition " +
        "of them each, and the other side replicates its group to each of those; if the join " +
        "type forbids replicating that side the roles swap where they can. The counts are the " +
        "only evidence, so a key spread over many small input partitions is split like a large " +
        "one, and a key held in one huge input partition is not split at all; the other side's " +
        "group is read once per output partition. The distributing side's own count must also " +
        "exceed the threshold and its spread land on more than one partition, else the key " +
        "stays coalesced. When " +
        s"${V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key} is also enabled, a " +
        "skewed key takes the per-key split and the remaining keys keep the partially " +
        s"clustered layout. This config requires ${V2_BUCKETING_ENABLED.key}. " +
        "Already compatible key layouts do not require partition-value pushdown or " +
        "subset-key permission.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val V2_BUCKETING_SKEW_JOIN_SKEWED_GROUP_FACTOR =
    buildConf("spark.sql.sources.v2.bucketing.skewJoin.skewedGroupFactor")
      .doc("A key group of a storage-partitioned join is considered skewed when its " +
        "input partition count on that side is larger than the maximum of " +
        "spark.sql.sources.v2.bucketing.skewJoin.skewedPartitionsPerGroupThreshold " +
        s"and that side's median group count times this factor, when " +
        s"${V2_BUCKETING_SKEW_JOIN_ENABLED.key} is enabled. The partition-count " +
        s"counterpart of ${SKEW_JOIN_SKEWED_PARTITION_FACTOR.key}.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .doubleConf
      .checkValue(_ > 0, "The value of spark.sql.sources.v2.bucketing.skewJoin." +
        "skewedGroupFactor must be positive")
      .createWithDefault(5.0)

  val V2_BUCKETING_SKEW_JOIN_SKEWED_PARTITIONS_PER_GROUP_THRESHOLD =
    buildConf("spark.sql.sources.v2.bucketing.skewJoin.skewedPartitionsPerGroupThreshold")
      .doc("A key group of a storage-partitioned join is considered skewed when its " +
        "input partition count on that side is larger than the maximum of this threshold " +
        "and that side's median group count times " +
        s"${V2_BUCKETING_SKEW_JOIN_SKEWED_GROUP_FACTOR.key}, " +
        s"when ${V2_BUCKETING_SKEW_JOIN_ENABLED.key} is enabled. The partition-count " +
        s"counterpart of ${SKEW_JOIN_SKEWED_PARTITION_THRESHOLD.key}, with a different " +
        "consequence: a key held in one huge input partition is not skewed here, while a key " +
        "spread over many small ones can be.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .intConf
      .checkValue(_ > 0, "The value of spark.sql.sources.v2.bucketing.skewJoin." +
        "skewedPartitionsPerGroupThreshold must be positive")
      .createWithDefault(5)

  val V2_BUCKETING_ADVISORY_INPUT_PARTITIONS_PER_OUTPUT_PARTITION =
    buildConf("spark.sql.sources.v2.bucketing.advisoryInputPartitionsPerOutputPartition")
      .doc("When a skewed key group of a storage-partitioned join is split, the number of " +
        "input partitions each output partition holds: the distributing side's n " +
        "splits are spread over ceil(n / advisory) output partitions in contiguous chunks, " +
        "and the other side's group is replicated that many times, when " +
        s"${V2_BUCKETING_SKEW_JOIN_ENABLED.key} is enabled. The partition-count " +
        s"counterpart of ${ADVISORY_PARTITION_SIZE_IN_BYTES.key}. The default of 1 spreads " +
        "one input partition per output partition; raise it to trade split parallelism for " +
        "fewer replicated reads.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .intConf
      .checkValue(_ > 0, "The value of spark.sql.sources.v2.bucketing." +
        "advisoryInputPartitionsPerOutputPartition must be positive")
      .createWithDefault(1)

  val BUCKETING_MAX_BUCKETS = buildConf("spark.sql.sources.bucketing.maxBuckets")
    .doc("The maximum number of buckets allowed.")
    .version("2.4.0")
    .intConf
    .checkValue(_ > 0, "the value of spark.sql.sources.bucketing.maxBuckets must be greater than 0")
    .createWithDefault(100000)

  val AUTO_BUCKETED_SCAN_ENABLED =
    buildConf("spark.sql.sources.bucketing.autoBucketedScan.enabled")
      .doc("When true, decide whether to do bucketed scan on input tables based on query plan " +
        "automatically. Do not use bucketed scan if 1. query does not have operators to utilize " +
        "bucketing (e.g. join, group-by, etc), or 2. there's an exchange operator between these " +
        s"operators and table scan. Note this takes effect only where a scan is bucketed, which " +
        s"requires '${BUCKETING_ENABLED.key}' to be true when the query is planned.")
      .version("3.1.0")
      .booleanConf
      .createWithDefault(true)

  val V2_STORAGE_FILTER_PUSHDOWN_ENABLED =
    buildConf("spark.sql.sources.v2.storageFilterPushdown.enabled")
      .doc("If true, a runtime bloom filter from join runtime filtering is offered to a data " +
        "source V2 scan that implements SupportsStorageFilters and declares the filter's " +
        "columns. Its readers may apply it while they read, to skip reading the other columns " +
        "of the rows it rejects. The filter also stays in the post-scan filter, so the answer " +
        "does not change. A per-partition runtime bloom filter is not kept there, since the " +
        "join above the scan implies it. " +
        s"${PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED.key} is the V1 Parquet file source's own conf.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val CAN_CHANGE_CACHED_PLAN_OUTPUT_PARTITIONING =
    buildConf("spark.sql.optimizer.canChangeCachedPlanOutputPartitioning")
      .internal()
      .doc("Whether to allow optimization rules to change the output partitioning of a cached " +
        "query when executing it for caching. If it is set to true, " +
        "queries may need an extra shuffle to read the cached data. This configuration is " +
        "disabled by default. When false, " +
        s"${ADAPTIVE_EXECUTION_APPLY_FINAL_STAGE_SHUFFLE_OPTIMIZATIONS.key} and " +
        "spark.sql.adaptive.pushDownShuffleThroughUnion.enabled are disabled for cached " +
        "queries. When true, their configured enablement is retained.")
      .version("3.2.0")
      .booleanConf
      .createWithDefault(false)

  val DEFAULT_CACHE_STORAGE_LEVEL = buildConf("spark.sql.defaultCacheStorageLevel")
    .doc("The default storage level of `dataset.cache()`, `catalog.cacheTable()` and " +
      "sql query `CACHE TABLE t`.")
    .version("4.0.0")
    .enumConf(classOf[StorageLevelMapper])
    .createWithDefault(StorageLevelMapper.MEMORY_AND_DISK)

  val DATAFRAME_CACHE_LOG_LEVEL = buildConf("spark.sql.dataframeCache.logLevel")
    .internal()
    .doc("Configures the log level of Dataframe cache operations, including adding and removing " +
      "entries from Dataframe cache, hit and miss on cache application. This log should only be " +
      "used for debugging purposes and not in the production environment, since it generates a " +
      "large amount of logs.")
    .version("4.0.0")
    .enumConf(classOf[Level])
    .createWithDefault(Level.TRACE)

  val DATAFRAME_CACHE_PLAN_ID_NAME_ENABLED =
    buildConf("spark.sql.dataframeCache.planIdName.enabled")
      .internal()
      .doc("When true and the cached table has no name, use the physical plan id, e.g. " +
        "'CachedRDD (plan_id=42)', as the cached name instead of the abbreviated plan tree " +
        "string. Rendering the plan tree string can be expensive for large plans. The name " +
        "is resolved when the cache is first materialized.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val DATAFRAME_CACHE_SHOW_PLAN_ONCE_ENABLED =
    buildConf("spark.sql.dataframeCache.showPlanOnce.enabled")
      .internal()
      .doc("When true, a plan string, e.g. of explain or of the plan description in the SQL UI, " +
        "shows a cached plan read more than once in full only at its first read, and each " +
        "later read as a single line referring back to it. Otherwise the cached plan is shown " +
        "in full at every read, which makes the plan string grow exponentially when caches " +
        "nest and each one reads the previous one more than once.")
      .version("4.0.7")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val DROP_TABLE_VIEW_ENABLED =
    buildConf("spark.sql.dropTableOnView.enabled")
      .doc("When true, DROP TABLE command will work on VIEW as well.")
      .version("4.2.0")
      .booleanConf
      .createWithDefault(true)

  val CROSS_JOINS_ENABLED = buildConf("spark.sql.crossJoin.enabled")
    .internal()
    .doc("When false, we will throw an error if a query contains a cartesian product without " +
        "explicit CROSS JOIN syntax.")
    .version("2.0.0")
    .booleanConf
    .createWithDefault(true)

  val ORDER_BY_ORDINAL = buildConf("spark.sql.orderByOrdinal")
    .doc("When true, the ordinal numbers are treated as the position in the select list. " +
         "When false, the ordinal numbers in order/sort by clause are ignored.")
    .version("2.0.0")
    .booleanConf
    .createWithDefault(true)

  val GROUP_BY_ORDINAL = buildConf("spark.sql.groupByOrdinal")
    .doc("When true, the ordinal numbers in group by clauses are treated as the position " +
      "in the select list. When false, the ordinal numbers are ignored.")
    .version("2.0.0")
    .booleanConf
    .createWithDefault(true)

  val GROUP_BY_ALIASES = buildConf("spark.sql.groupByAliases")
    .doc("When true, aliases in a select list can be used in group by clauses. When false, " +
      "an analysis exception is thrown in the case.")
    .version("2.2.0")
    .booleanConf
    .createWithDefault(true)

  val VIEW_SCHEMA_BINDING_ENABLED = buildConf("spark.sql.legacy.viewSchemaBindingMode")
    .internal()
    .doc("Set to false to disable the WITH SCHEMA clause for view DDL and suppress the line in " +
      "DESCRIBE EXTENDED and SHOW CREATE TABLE.")
    .version("4.0.0")
    .booleanConf
    .createWithDefault(true)

  val VIEW_SCHEMA_COMPENSATION = buildConf("spark.sql.legacy.viewSchemaCompensation")
    .internal()
    .doc("Set to false to revert default view schema binding mode from WITH SCHEMA COMPENSATION " +
      "to WITH SCHEMA BINDING.")
    .version("4.0.0")
    .booleanConf
    .createWithDefault(true)

  val OUTPUT_COMMITTER_CLASS = buildConf("spark.sql.sources.outputCommitterClass")
    .version("1.4.0")
    .internal()
    .stringConf
    .checkValue(Utils.classIsLoadableAndAssignableFrom(_, classOf[OutputCommitter]),
      s"Class must be loadable and subclass of ${classOf[OutputCommitter].getName}")
    .createOptional

  val FILE_COMMIT_PROTOCOL_CLASS =
    buildConf("spark.sql.sources.commitProtocolClass")
      .version("2.1.1")
      .internal()
      .stringConf
      .checkValue(Utils.classIsLoadableAndAssignableFrom(_, classOf[FileCommitProtocol]),
        s"Class must be loadable and subclass of ${classOf[FileCommitProtocol].getName}")
      .createWithDefault(
        "org.apache.spark.sql.execution.datasources.SQLHadoopMapReduceCommitProtocol")

  val PARALLEL_PARTITION_DISCOVERY_THRESHOLD =
    buildConf("spark.sql.sources.parallelPartitionDiscovery.threshold")
      .doc("The maximum number of paths allowed for listing files at driver side. If the number " +
        "of detected paths exceeds this value during partition discovery, it tries to list the " +
        "files with another Spark distributed job. This configuration is effective only when " +
        "using file-based sources such as Parquet, JSON and ORC.")
      .version("1.5.0")
      .intConf
      .checkValue(parallel => parallel >= 0, "The maximum number of paths allowed for listing " +
        "files at driver side must not be negative")
      .createWithDefault(32)

  val PARALLEL_PARTITION_DISCOVERY_PARALLELISM =
    buildConf("spark.sql.sources.parallelPartitionDiscovery.parallelism")
      .doc("The number of parallelism to list a collection of path recursively, Set the " +
        "number to prevent file listing from generating too many tasks.")
      .version("2.1.1")
      .internal()
      .intConf
      .createWithDefault(10000)

  val IGNORE_DATA_LOCALITY =
    buildConf("spark.sql.sources.ignoreDataLocality")
      .doc("If true, Spark will not fetch the block locations for each file on " +
        "listing files. This speeds up file listing, but the scheduler cannot " +
        "schedule tasks to take advantage of data locality. It can be particularly " +
        "useful if data is read from a remote cluster so the scheduler could never " +
        "take advantage of locality anyway.")
      .version("3.0.0")
      .internal()
      .booleanConf
      .createWithDefault(false)

  val USE_LISTFILES_FILESYSTEM_LIST =
    buildConf("spark.sql.sources.useListFilesFileSystemList")
      .doc("A comma-separated list of file system schemes to use FileSystem.listFiles API " +
        "for a single root path listing")
      .version("4.0.0")
      .internal()
      .stringConf
      .transform(_.toLowerCase(Locale.ROOT))
      .createWithDefault("s3a")

  // Whether to automatically resolve ambiguity in join conditions for self-joins.
  // See SPARK-6231.
  val DATAFRAME_SELF_JOIN_AUTO_RESOLVE_AMBIGUITY =
    buildConf("spark.sql.selfJoinAutoResolveAmbiguity")
      .version("1.4.0")
      .internal()
      .booleanConf
      .createWithDefault(true)

  val FAIL_AMBIGUOUS_SELF_JOIN_ENABLED =
    buildConf("spark.sql.analyzer.failAmbiguousSelfJoin")
      .doc("When true, fail the Dataset query if it contains ambiguous self-join.")
      .version("3.0.0")
      .internal()
      .booleanConf
      .createWithDefault(true)

  val APPLY_SESSION_CONF_OVERRIDES_TO_FUNCTION_RESOLUTION =
    buildConf("spark.sql.analyzer.sqlFunctionResolution.applyConfOverrides")
      .internal()
      .version("4.0.1")
      .doc("When true, applies the conf overrides for certain feature flags during the " +
        "resolution of user-defined sql table valued functions, consistent with view resolution.")
      .booleanConf
      .createWithDefault(true)

  val ANALYZER_MEMOIZE_RETAINED_RESOLUTION_CONFIGS =
    buildConf("spark.sql.analyzer.memoizeRetainedResolutionConfigs.enabled")
      .internal()
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .doc("When true, each SQL conf memoizes the session-following configs that are copied " +
        "from it into the confs that resolve view and SQL function bodies, including nested " +
        "ones, and reuses them until that conf's settings or the registered SQL configs " +
        "change. When false, body confs are built as before this memo existed, recomputing " +
        "these configs on every build. The resulting confs are the same either way.")
      .booleanConf
      .createWithDefault(true)

  val SESSION_FUNCTION_RESOLUTION_ORDER =
    buildConf("spark.sql.functionResolution.sessionOrder")
      .internal()
      .version("4.2.0")
      .doc("Order of the session (temporary) function namespace when resolving unqualified " +
        "function names. Valid values: 'first', 'second', 'last'. " +
        "'first': session -> builtin -> persistent (SQL temp creation blocked if " +
        "conflicts with builtin). 'second': builtin -> session -> persistent (default). " +
        "'last': builtin -> persistent (current schema) -> session.")
      .stringConf
      .checkValues(Set("first", "second", "last"))
      .createWithDefault("second")

  val PERSISTENT_CATALOG_FIRST =
    buildConf("spark.sql.legacy.persistentCatalogFirst")
      .internal()
      .version("4.2.0")
      .doc("When true (default), partially qualified function names like 'builtin.func' or " +
        "'session.func' resolve to the current catalog first. When false (legacy), the " +
        "system catalog is prioritized (system.builtin.func or system.session.func).")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val PATH_ENABLED =
    buildConf("spark.sql.path.enabled")
      .version("4.2.0")
      .doc("When true, enables the SQL Standard PATH feature: SET PATH, path-based routine " +
        "resolution, and CURRENT_PATH(). When false, SET PATH is rejected and resolution uses " +
        "the default path only.")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val DEFAULT_PATH =
    buildConf("spark.sql.defaultPath")
      .version("4.2.0")
      .doc("Default SQL PATH used when no SET PATH has been issued in the session; this is " +
        "also the value to which `SET PATH = DEFAULT_PATH` expands. Accepts the full SET PATH " +
        "grammar; an inner DEFAULT_PATH token resolves to the spark-builtin default ordering. " +
        "The PATH keyword is not allowed in this conf value. " +
        "When empty, the spark-builtin default ordering controlled by " +
        "`spark.sql.functionResolution.sessionOrder` applies. Validated for syntax at set time; " +
        "redundant entries are tolerated (lookup uses first-match resolution). The interactive " +
        "SET PATH form still rejects static duplicates as a typo guard.")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .stringConf
      .checkValue(
        v =>
          v == null || v.trim.isEmpty ||
            Try(CatalystSqlParser.parsePathElements(v.trim))
              .toOption
              .exists(!_.contains(PathRef)),
        "The value must be empty or a comma-separated SET PATH element list " +
          "(same grammar as SET PATH, except PATH is not allowed).")
      .createWithDefault("")

  // Whether to retain group by columns or not in GroupedData.agg.
  val DATAFRAME_RETAIN_GROUP_COLUMNS = buildConf("spark.sql.retainGroupColumns")
    .version("1.4.0")
    .internal()
    .booleanConf
    .createWithDefault(true)

  val DATAFRAME_PIVOT_MAX_VALUES = buildConf("spark.sql.pivotMaxValues")
    .doc("When doing a pivot without specifying values for the pivot column this is the maximum " +
      "number of (distinct) values that will be collected without error.")
    .version("1.6.0")
    .intConf
    .createWithDefault(10000)

  val DATAFRAME_TRANSPOSE_MAX_VALUES = buildConf("spark.sql.transposeMaxValues")
    .doc("When doing a transpose without specifying values for the index column this is" +
      " the maximum number of values that will be transposed without error.")
    .version("4.0.0")
    .intConf
    .createWithDefault(500)

  val RUN_SQL_ON_FILES = buildConf("spark.sql.runSQLOnFiles")
    .internal()
    .doc("When true, we could use `datasource`.`path` as table in SQL query.")
    .version("1.6.0")
    .booleanConf
    .createWithDefault(true)

  val WHOLESTAGE_CODEGEN_ENABLED = buildConf("spark.sql.codegen.wholeStage")
    .internal()
    .doc("When true, the whole stage (of multiple operators) will be compiled into single java" +
      " method.")
    .version("2.0.0")
    .booleanConf
    .createWithDefault(true)

  val WHOLESTAGE_CODEGEN_USE_ID_IN_CLASS_NAME =
    buildConf("spark.sql.codegen.useIdInClassName")
    .internal()
    .doc("When true, embed the (whole-stage) codegen stage ID into " +
      "the class name of the generated class as a suffix")
    .version("2.3.1")
    .booleanConf
    .createWithDefault(true)

  val WHOLESTAGE_UNION_CODEGEN_ENABLED =
    buildConf("spark.sql.codegen.wholeStage.union.enabled")
      .internal()
      .doc("When both this conf and `spark.sql.codegen.wholeStage` are true, an eligible " +
        "UnionExec on its non-partitioning-aware path takes part in whole-stage codegen. " +
        "The union's other eligibility checks still apply, and a child that does not support " +
        "codegen still ends the stage at an InputAdapter. The value is read once per physical " +
        "preparation, so a union's codegen gate and the copy of it inside the generated stage " +
        "agree.")
      .version("4.2.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val WHOLESTAGE_UNION_MAX_CHILDREN =
    buildConf("spark.sql.codegen.wholeStage.union.maxChildren")
      .internal()
      .doc("Maximum number of UnionExec children eligible for whole-stage " +
        "codegen fusion. Each child is emitted as its own helper method, so " +
        "this conf bounds class-level costs of the fused stage (total " +
        "bytecode size, constant pool growth, JIT compilation time) rather " +
        "than the JVM per-method bytecode limit. Unions with more children " +
        "fall back to per-child codegen stages. Only effective when " +
        s"`${WHOLESTAGE_UNION_CODEGEN_ENABLED.key}` is true. The value is read once per physical " +
        "preparation, so a union's codegen gate and the copy of it inside the generated stage " +
        "agree.")
      .version("4.2.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .intConf
      .checkValue(v => v >= 2,
        "The value of spark.sql.codegen.wholeStage.union.maxChildren must be >= 2")
      .createWithDefault(64)

  val WHOLESTAGE_MAX_NUM_FIELDS = buildConf("spark.sql.codegen.maxFields")
    .internal()
    .doc("The maximum number of fields (including nested fields) that will be supported before" +
      " deactivating whole-stage codegen.")
    .version("2.0.0")
    .intConf
    .createWithDefault(100)

  val CODEGEN_FACTORY_MODE = buildConf("spark.sql.codegen.factoryMode")
    .internal()
    .doc("This config determines the fallback behavior of several codegen generators " +
      "during tests. `FALLBACK` means trying codegen first and then falling back to " +
      "interpreted if any compile error happens. Disabling fallback if `CODEGEN_ONLY`. " +
      "`NO_CODEGEN` skips codegen and goes interpreted path always. Note that " +
      "this configuration is only for the internal usage, and NOT supposed to be set by " +
      "end users.")
    .version("2.4.0")
    .enumConf(CodegenObjectFactoryMode)
    .createWithDefault(CodegenObjectFactoryMode.FALLBACK)

  val CODEGEN_FALLBACK = buildConf("spark.sql.codegen.fallback")
    .internal()
    .doc("When true, (whole stage) codegen could be temporary disabled for the part of query that" +
      " fail to compile generated code")
    .version("2.0.0")
    .booleanConf
    .createWithDefault(true)

  val CODEGEN_LOG_LEVEL = buildConf("spark.sql.codegen.logLevel")
    .internal()
    .doc("Configures the log level for logging of codegen. " +
      s"The value can be ${VALID_LOG_LEVELS.mkString(", ")}.")
    .version("4.1.0")
    .enumConf(classOf[Level])
    .createWithDefault(Level.DEBUG)

  val CODEGEN_LOGGING_MAX_LINES = buildConf("spark.sql.codegen.logging.maxLines")
    .internal()
    .doc("The maximum number of codegen lines to log when errors occur. Use -1 for unlimited.")
    .version("2.3.0")
    .intConf
    .checkValue(maxLines => maxLines >= -1, "The maximum must be a positive integer, 0 to " +
      "disable logging or -1 to apply no limit.")
    .createWithDefault(1000)

  val CODEGEN_COMPILER = buildConf("spark.sql.codegen.compiler")
    .internal()
    .doc("The compiler used to turn generated Java source into bytecode. " +
      "Supported values are 'janino' (default) and 'jdk'. " +
      "'janino' uses the Janino library; it is several times faster but the project " +
      "is unmaintained upstream (last release 3.1.12, Feb 2024). " +
      "'jdk' uses javax.tools.JavaCompiler from the JDK; it is maintained on the " +
      "JDK release cadence but adds ~5x cold-start latency for large generated units " +
      "and 30-300x for small ones. Switch to 'jdk' only if Janino's maintenance status " +
      "is a concern; for most workloads the default remains the better trade-off. " +
      "When 'jdk' is requested but javax.tools.JavaCompiler is unavailable " +
      "(e.g. JRE-only image) Spark falls back to 'janino' with a warning. " +
      "Regardless of this setting, codegen in REPL / interactive sessions (spark-shell, " +
      "Spark Connect session artifacts), generated code referencing a class nested in " +
      "a Scala package object, and generated code referencing an anonymous or local class " +
      "that Spark determines cannot be soundly rewritten to a nameable supertype (that " +
      "supertype, or a class enclosing it, is not public, or it does not offer a member the " +
      "class exposes) always compile with 'janino'. A one-time INFO log records each such " +
      "routing.")
    .version("4.3.0")
    .withBindingPolicy(ConfigBindingPolicy.SESSION)
    .stringConf
    .transform(_.toLowerCase(Locale.ROOT))
    .checkValues(Set("janino", "jdk"))
    .createWithDefault(
      sys.env.get("SPARK_CODEGEN_COMPILER").filter(_.nonEmpty).getOrElse("janino"))

  val WHOLESTAGE_HUGE_METHOD_LIMIT = buildConf("spark.sql.codegen.hugeMethodLimit")
    .internal()
    .doc("The maximum bytecode size of a single compiled Java function generated by whole-stage " +
      "codegen. When the compiled function exceeds this threshold, the whole-stage codegen is " +
      "deactivated for this subtree of the current query plan. The default value is 65535, which " +
      "is the largest bytecode size possible for a valid Java method. When running on HotSpot, " +
      s"it may be preferable to set the value to ${CodeGenerator.DEFAULT_JVM_HUGE_METHOD_LIMIT} " +
      "to match HotSpot's implementation.")
    .version("2.3.0")
    .intConf
    .createWithDefault(65535)

  val CODEGEN_METHOD_SPLIT_THRESHOLD = buildConf("spark.sql.codegen.methodSplitThreshold")
    .internal()
    .doc("The threshold of source-code splitting in the codegen. When the number of characters " +
      "in a single Java function (without comment) exceeds the threshold, the function will be " +
      "automatically split to multiple smaller ones. We cannot know how many bytecode will be " +
      "generated, so use the code length as metric. When running on HotSpot, a function's " +
      "bytecode should not go beyond 8KB, otherwise it will not be JITted; it also should not " +
      "be too small, otherwise there will be many function calls.")
    .version("3.0.0")
    .intConf
    .checkValue(threshold => threshold > 0, "The threshold must be a positive integer.")
    .createWithDefault(1024)

  val WHOLESTAGE_SPLIT_CONSUME_FUNC_BY_OPERATOR =
    buildConf("spark.sql.codegen.splitConsumeFuncByOperator")
      .internal()
      .doc("When true, whole stage codegen would put the logic of consuming rows of each " +
        "physical operator into individual methods, instead of a single big method. This can be " +
        "used to avoid oversized function that can miss the opportunity of JIT optimization.")
      .version("2.3.1")
      .booleanConf
      .createWithDefault(true)

  val WHOLESTAGE_SPLIT_EXPRESSIONS =
    buildConf("spark.sql.codegen.wholeStage.splitExpressions")
      .internal()
      .doc("When true, whole stage codegen splits the generated code of an expression that " +
        "supports it, such as a CASE WHEN with many branches, into methods that take the input " +
        "variables they read as parameters, the way code generation outside whole stage codegen " +
        "splits it. In a stage whose expressions are split, the methods that subexpression " +
        "elimination's discarded first pass added are removed. When false, the code stays in " +
        "the method of its operator, where a large enough expression goes past the JVM's 64KB " +
        "method limit and fails to compile.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val WHOLESTAGE_SPLIT_EXPRESSIONS_METHOD_LIMIT =
    buildConf("spark.sql.codegen.wholeStage.splitExpressions.methodLimit")
      .internal()
      .doc("The largest method, in bytes of bytecode, a whole stage keeps unsplit when " +
        "spark.sql.codegen.wholeStage.splitExpressions is true. The stage's code is first " +
        "generated with no expression split and compiled; only when that fails or a method " +
        "is past this size is it generated again with the expressions split, and the split " +
        "code is kept when it compiles and lowers the total bytecode of the methods past this " +
        "size. The default is " +
        "HotSpot's limit for JIT-compiling a method, so a stage the JIT compiles whole keeps " +
        "its code in one piece; 0 always splits.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .intConf
      .checkValue(_ >= 0, "The method limit must not be negative")
      .createWithDefault(8000)

  val WHOLESTAGE_BROADCAST_CLEANED_SOURCE_THRESHOLD =
    buildConf("spark.sql.codegen.broadcastCleanedSourceThreshold")
      .internal()
      .doc("A threshold (in string length) to determine if we should make the generated code a " +
        "broadcast variable in whole stage codegen. To disable this, set the threshold to < 0; " +
        "otherwise if the size is above the threshold, it'll use broadcast variable. Note that " +
        "maximum string length allowed in Java is Integer.MAX_VALUE, so anything above it would " +
        "be meaningless. The default value is set to -1 (disabled by default).")
      .version("4.0.0")
      .intConf
      .createWithDefault(-1)

  val MAP_LOOKUP_HASH_THRESHOLD =
    buildConf("spark.sql.optimizer.mapLookupHashThreshold")
      .internal()
      .doc("The minimum number of map entries to attempt hash-based lookup in `element_at` " +
        "and the `[]` operator. Only applies to foldable map expressions (constants / literals), " +
        "where the hash index can be built once and reused across all rows. Non-foldable maps " +
        "always use linear scan to avoid per-row hash-table rebuild overhead. Below this " +
        "threshold, linear scan is used. For key types that do not support hashing (e.g. " +
        "arrays, structs, binary), linear scan is always used regardless of map size.")
      .version("4.2.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .intConf
      .checkValue(_ >= 0, "The threshold must be non-negative.")
      .createWithDefault(1000)

  val FILES_MAX_PARTITION_BYTES = buildConf("spark.sql.files.maxPartitionBytes")
    .doc("The maximum number of bytes to pack into a single partition when reading files. " +
      "This configuration is effective only when using file-based sources such as Parquet, JSON " +
      "and ORC.")
    .version("2.0.0")
    .bytesConf(ByteUnit.BYTE)
    .createWithDefaultString("128MB") // parquet.block.size

  val ARCHIVE_FORMAT_READER_ENABLED = buildConf("spark.sql.files.archive.reader.enabled")
    .doc("When true, supported file-based data sources can read archive files, reading each " +
      "archive's entries as if they were separate files, during both scan and schema inference.")
    .version("4.3.0")
    .withBindingPolicy(ConfigBindingPolicy.SESSION)
    .booleanConf
    .createWithDefault(false)

  val FILES_OPEN_COST_IN_BYTES = buildConf("spark.sql.files.openCostInBytes")
    .internal()
    .doc("The estimated cost to open a file, measured by the number of bytes could be scanned in" +
      " the same time. This is used when putting multiple files into a partition. It's better to" +
      " over estimated, then the partitions with small files will be faster than partitions with" +
      " bigger files (which is scheduled first). This configuration is effective only when using" +
      " file-based sources such as Parquet, JSON and ORC.")
    .version("2.0.0")
    .bytesConf(ByteUnit.BYTE)
    .createWithDefaultString("4MB")

  val FILES_MIN_PARTITION_NUM = buildConf("spark.sql.files.minPartitionNum")
    .doc("The suggested (not guaranteed) minimum number of split file partitions. " +
      s"If not set, the default value is `${LEAF_NODE_DEFAULT_PARALLELISM.key}`. " +
      "This configuration is effective only when using file-based sources " +
      "such as Parquet, JSON and ORC.")
    .version("3.1.0")
    .intConf
    .checkValue(v => v > 0, "The min partition number must be a positive integer.")
    .createOptional

  val FILES_MAX_PARTITION_NUM = buildConf("spark.sql.files.maxPartitionNum")
    .doc("The suggested (not guaranteed) maximum number of split file partitions. If it is set, " +
      "Spark will rescale each partition to make the number of partitions is close to this " +
      "value if the initial number of partitions exceeds this value. This configuration is " +
      "effective only when using file-based sources such as Parquet, JSON and ORC.")
    .version("3.5.0")
    .intConf
    .checkValue(v => v > 0, "The maximum number of partitions must be a positive integer.")
    .createOptional

  val V2_SCAN_PARTITION_PACKING_ENABLED =
    buildConf("spark.sql.sources.v2.scanPartitionPacking.enabled")
      .doc("When true, Spark packs adjacent input partitions of a batch DataSource V2 scan into " +
        "fewer tasks below a shuffle, by the size each input reports through " +
        "HasPartitionStatistics.sizeInBytes() plus an opening cost per file. It applies when the " +
        "shuffle reads one scan through projections, filters, sorts, partial aggregates or the " +
        "streamed side of a broadcast hash join, with or without V2 bucketing. Scans of " +
        "file-based V2 sources are left to the spark.sql.files.* settings. If any input of a " +
        "scan reports no valid size, its inputs are grouped only when " +
        "spark.sql.sources.v2.scanPartitionPacking.maxPartitionNum is set. Inputs that runtime " +
        "filtering emptied always join a neighboring task. A packed task prefers the host that " +
        "more of its inputs prefer than any other host or, when no host is ahead, the hosts of " +
        "the first of its inputs that reports any, so inputs that prefer other hosts can be " +
        "read remotely. Off by default, " +
        "because packing can reduce useful parallelism and limit how finely AQE can split " +
        "skewed shuffle partitions.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val V2_SCAN_PARTITION_PACKING_MAX_PARTITION_BYTES =
    buildConf("spark.sql.sources.v2.scanPartitionPacking.maxPartitionBytes")
      .doc("The maximum number of bytes to pack into a single V2 scan task, as " +
        s"${FILES_MAX_PARTITION_BYTES.key} does for files. Spark does not split connector " +
        "inputs, so a single input larger than this limit is never divided. Takes effect when " +
        s"${V2_SCAN_PARTITION_PACKING_ENABLED.key} is true.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .bytesConf(ByteUnit.BYTE)
      .checkValue(_ > 0, "The maximum partition size must be positive.")
      .createWithDefaultString("128MB")

  val V2_SCAN_PARTITION_PACKING_OPEN_COST_IN_BYTES =
    buildConf("spark.sql.sources.v2.scanPartitionPacking.openCostInBytes")
      .internal()
      .doc("Estimated cost of opening a file, expressed as equivalent scanned bytes. Added to " +
        "each input's reported size when packing, once for each file the input reports through " +
        "HasPartitionStatistics.filesCount(), and at least once. Takes effect when " +
        s"${V2_SCAN_PARTITION_PACKING_ENABLED.key} is true.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .bytesConf(ByteUnit.BYTE)
      .checkValue(_ >= 0, "The opening cost must be non-negative.")
      .createWithDefaultString("4MB")

  val V2_SCAN_PARTITION_PACKING_MIN_PARTITION_NUM =
    buildConf("spark.sql.sources.v2.scanPartitionPacking.minPartitionNum")
      .doc("Suggested minimum number of size-packed V2 scan tasks. If not set, the default " +
        s"value is `${LEAF_NODE_DEFAULT_PARALLELISM.key}`. Input boundaries, size limits and " +
        "opening costs mean the resulting count is not guaranteed. Takes effect when " +
        s"${V2_SCAN_PARTITION_PACKING_ENABLED.key} is true.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .intConf
      .checkValue(_ > 0, "The minimum partition count must be positive.")
      .createOptional

  val V2_SCAN_PARTITION_PACKING_MAX_PARTITION_NUM =
    buildConf("spark.sql.sources.v2.scanPartitionPacking.maxPartitionNum")
      .doc("The suggested (not guaranteed) maximum number of packed tasks for a V2 scan. As " +
        s"with ${FILES_MAX_PARTITION_NUM.key}, if packing by size gives more tasks than this, " +
        "Spark packs the scan's inputs again with a target of their total size divided by this " +
        s"value, ignoring ${V2_SCAN_PARTITION_PACKING_MAX_PARTITION_BYTES.key}, but unlike for " +
        "files only when that target is larger than the first. A scan with an input that " +
        "reports no valid size, such as a scan of a Python data source or of a connector whose " +
        "inputs do not implement HasPartitionStatistics, is grouped by count into at most this " +
        "many tasks of consecutive inputs, which cannot bound the bytes per task; when unset, " +
        "such a scan's inputs are left as they are, " +
        "except that partitions that runtime filtering emptied still join a neighboring task. " +
        "With spark.python.worker.reuse set to false, a task that groups the partitions of a " +
        "Python data source keeps a Python worker for each of them until it ends. Scans of " +
        "file-based V2 sources are left to the spark.sql.files.* settings. Takes effect when " +
        s"${V2_SCAN_PARTITION_PACKING_ENABLED.key} is true.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .intConf
      .checkValue(_ > 0, "The maximum partition count must be positive.")
      .createOptional

  val IGNORE_CORRUPT_FILES = buildConf("spark.sql.files.ignoreCorruptFiles")
    .doc("Whether to ignore corrupt files. If true, the Spark jobs will continue to run when " +
      "encountering corrupted files and the contents that have been read will still be returned. " +
      "This configuration is effective only when using file-based sources such as Parquet, JSON " +
      "and ORC.")
    .version("2.1.1")
    .booleanConf
    .createWithDefault(false)

  val LEGACY_IGNORE_CORRUPT_FILES_SKIPS_UPGRADE_ERRORS =
    buildConf("spark.sql.legacy.files.ignoreCorruptFilesSkipsUpgradeErrors")
      .internal()
      .doc("When true, restores the old behavior where the configuration " +
        "'spark.sql.files.ignoreCorruptFiles' or the data source option 'ignoreCorruptFiles' " +
        "also skips the rest of a file whose read raises a SparkUpgradeException. When false, " +
        "the upgrade error is raised, since it is not file corruption.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val IGNORE_MISSING_FILES = buildConf("spark.sql.files.ignoreMissingFiles")
    .doc("Whether to ignore missing files. If true, the Spark jobs will continue to run when " +
      "encountering missing files and the contents that have been read will still be returned. " +
      "This configuration is effective only when using file-based sources such as Parquet, JSON " +
      "and ORC.")
    .version("2.3.0")
    .booleanConf
    .createWithDefault(false)

  val IGNORED_PATH_SEGMENT_REGEX = buildConf("spark.sql.files.ignoredPathSegmentRegex")
    .doc("Java regular expression matched (with find semantics) against each directory and " +
      "file name during file listing; matching names are skipped from listing, partition " +
      "discovery, and reads. The default '^[._]' skips names starting with '_' or '.' (hidden " +
      "files). Regardless of the regex, names starting with '_metadata' or '_common_metadata' " +
      "are always listed, names ending in '._COPYING_' are always skipped, and '_'-prefixed " +
      "names containing '=' (partition directories) are always kept. This configuration is " +
      "effective only when using file-based sources such as Parquet, JSON and ORC. It can be " +
      "overridden per read by the 'ignoredPathSegmentRegex' data source option. An empty string " +
      "disables generic hidden-file filtering (an empty regex matches nothing); note that " +
      "directories it surfaces also participate in partition discovery, so a hidden directory " +
      "next to partition directories causes a conflicting directory structures error unless " +
      "'spark.sql.files.ignoreInvalidPartitionPaths' is enabled.")
    .version("4.3.0")
    .withBindingPolicy(ConfigBindingPolicy.SESSION)
    .stringConf
    .checkValue(v => v.isEmpty || Try(Pattern.compile(v)).isSuccess,
      "The value of spark.sql.files.ignoredPathSegmentRegex must be empty (to disable " +
      "hidden-file filtering) or a valid Java regular expression.")
    .createWithDefault(HadoopFSUtils.DEFAULT_IGNORED_PATH_SEGMENT_REGEX)

  val IGNORE_INVALID_PARTITION_PATHS = buildConf("spark.sql.files.ignoreInvalidPartitionPaths")
    .doc("Whether to ignore invalid partition paths that do not match <column>=<value>. When " +
      "the option is enabled, table with two partition directories 'table/invalid' and " +
      "'table/col=1' will only load the latter directory and ignore the invalid partition")
    .version("4.0.0")
    .booleanConf
    .createWithDefault(false)

  val MAX_RECORDS_PER_FILE = buildConf("spark.sql.files.maxRecordsPerFile")
    .doc("Maximum number of records to write out to a single file. " +
      "If this value is zero or negative, there is no limit.")
    .version("2.2.0")
    .longConf
    .createWithDefault(0)

  val EXCHANGE_REUSE_ENABLED = buildConf("spark.sql.exchange.reuse")
    .internal()
    .doc("When true, the planner will try to find out duplicated exchanges and re-use them.")
    .version("2.0.0")
    .booleanConf
    .createWithDefault(true)

  val SUBQUERY_REUSE_ENABLED = buildConf("spark.sql.execution.reuseSubquery")
    .internal()
    .doc("When true, the planner will try to find out duplicated subqueries and re-use them.")
    .version("3.0.0")
    .booleanConf
    .createWithDefault(true)

  val INSERT_MAP_SORT_IN_DISTINCT_AGGREGATES_ENABLED =
    buildConf("spark.sql.optimizer.insertMapSortInDistinctAggregates.enabled")
      .internal()
      .doc("When true, map-typed arguments of distinct aggregates are normalized with MapSort. " +
        "When false, MapSort is not added solely for distinct aggregate arguments; arguments " +
        "that are also grouping expressions remain normalized.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val INSERT_VARIANT_CANONICALIZATION_ENABLED =
    buildConf("spark.sql.optimizer.insertVariantCanonicalization.enabled")
      .internal()
      .doc("When true, the optimizer wraps Variant values in CanonicalizeVariant wherever they " +
        "are compared by value or hashed: equality predicates and join conditions, IN lists and " +
        "subqueries, set operations, grouping, distinct, deduplication and partitioning keys, " +
        "and equality-based aggregates such as collect_set, so equal Variants share one binary " +
        "representation. When false, Variants are compared by their stored bytes.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val OPTIMIZE_EXPAND_RATIO =
    buildConf("spark.sql.optimizer.optimizeExpandRatio")
      .internal()
      .doc(
        "Threshold for inserting a pre-aggregation step before the Expand operator " +
        "produced by RewriteDistinctAggregates. Queries with multiple COUNT(DISTINCT) " +
        "on different columns are rewritten using an Expand that duplicates each row " +
        "N times (one per distinct group). When N >= this threshold, a de-duplication " +
        "aggregate on (grouping keys + all distinct columns) is inserted before the " +
        "Expand to reduce the amplified data volume. Only applies to pure distinct " +
        "aggregates without non-distinct aggregates or FILTER clauses. " +
        "Set to -1 to disable.")
      .version("4.2.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .intConf
      .checkValue(v => v >= 2 || v == -1,
        "The threshold must be >= 2 or -1 (disabled)")
      .createWithDefault(-1)

  val REWRITE_COUNT_DISTINCT_CONDITIONAL_ENABLED =
    buildConf("spark.sql.optimizer.rewriteCountDistinctConditional.enabled")
      .internal()
      .doc("When true, rewrites COUNT(DISTINCT IF(cond, base, NULL)) and " +
        "COUNT(DISTINCT CASE WHEN cond THEN base END) into " +
        "COUNT(DISTINCT base) FILTER (WHERE cond). This reduces the Expand factor " +
        "in RewriteDistinctAggregates from Nx to 1x when multiple conditional distinct " +
        "counts share the same base column. Also guards the shared distinct Expand " +
        "key with the union of the filters (IF(Or(cond1, ..., condN), base, NULL)) " +
        "for an all-filtered distinct group whose filters are deterministic and " +
        "subquery-free and whose children are safe to evaluate unconditionally " +
        "(including user-written FILTER on a plain column), so the first " +
        "aggregate's output cardinality stays bounded by the un-rewritten " +
        "plan. A child that is not safe to evaluate unconditionally (for example " +
        "a division in ANSI mode, which can throw) keeps the raw Expand key. " +
        "When false, both the IF/CASE rewrite and the union-of-filters guard are disabled. The " +
        "IF/CASE rewrite is only applied to base expressions that are safe to " +
        "evaluate unconditionally (e.g. plain columns), so the short-circuit " +
        "semantics of IF/CASE WHEN are preserved. A condition that contains a " +
        "subquery is not rewritten. When spark.sql.optimizer.optimizeExpandRatio " +
        "enables OptimizeExpand, the normalized FILTER form is not eligible for " +
        "pre-aggregation because Expand projects filter flags. Enabling both can " +
        "therefore trade lower Expand fan-out for losing pre-aggregation on " +
        "duplicate-heavy inputs (SPARK-60318).")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val REMOVE_REDUNDANT_PROJECTS_ENABLED = buildConf("spark.sql.execution.removeRedundantProjects")
    .internal()
    .doc("Whether to remove redundant project exec node based on children's output and " +
      "ordering requirement.")
    .version("3.1.0")
    .booleanConf
    .createWithDefault(true)

  val REMOVE_REDUNDANT_SORTS_ENABLED = buildConf("spark.sql.execution.removeRedundantSorts")
    .internal()
    .doc("Whether to remove redundant physical sort node")
    .version("2.4.8")
    .booleanConf
    .createWithDefault(true)

  val PUSH_DOWN_LOCAL_SORT_ENABLED =
    buildConf("spark.sql.execution.pushDownLocalSort")
      .internal()
      .doc("When true, pushes a wider local sort down through order-preserving " +
        "operators to replace a narrower local sort below it, so that a single sort can satisfy " +
        "multiple operators' ordering requirements. This reduces the total number of local sorts " +
        "computed in a stage, for example when a sort aggregate is stacked on a window over the " +
        "same clustering keys.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val PUSH_DOWN_LOCAL_SORT_THROUGH_CARDINALITY_REDUCER_ENABLED =
    buildConf("spark.sql.execution.pushDownLocalSort.throughCardinalityReducer")
      .internal()
      .doc("When true, `spark.sql.execution.pushDownLocalSort` may also push a wider local sort " +
        "down through cardinality-reducing operators (`FilterExec` and `WindowGroupLimitExec`). " +
        "This is disabled by default because moving the wider sort below a selective reducer can " +
        "sort the full input instead of only the surviving rows, which may outweigh the saved " +
        "sort. Has no effect when `spark.sql.execution.pushDownLocalSort` is false.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val REPLACE_HASH_WITH_SORT_AGG_ENABLED = buildConf("spark.sql.execution.replaceHashWithSortAgg")
    .internal()
    .doc("Whether to replace hash aggregate node with sort aggregate based on children's ordering")
    .version("3.3.0")
    .booleanConf
    .createWithDefault(true)

  val COMBINE_ADJACENT_AGGREGATION_ENABLED =
    buildConf("spark.sql.execution.combineAdjacentAggregation")
      .internal()
      .doc("When true, combine adjacent aggregation with `Partial` and `Final` to `Complete` " +
        "mode.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val USE_PARTITION_EVALUATOR = buildConf("spark.sql.execution.usePartitionEvaluator")
    .internal()
    .doc("When true, use PartitionEvaluator to execute SQL operators.")
    .version("3.5.0")
    .booleanConf
    .createWithDefault(false)

  val STATE_STORE_PROVIDER_CLASS =
    buildConf("spark.sql.streaming.stateStore.providerClass")
      .internal()
      .doc(
        "The class used to manage state data in stateful streaming queries. This class must " +
          "be a subclass of StateStoreProvider, and must have a zero-arg constructor. " +
          "Note: For structured streaming, this configuration cannot be changed between query " +
          "restarts from the same checkpoint location.")
      .version("2.3.0")
      .stringConf
      .createWithDefault(
        "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider")

  val NUM_STATE_STORE_MAINTENANCE_THREADS =
    buildConf("spark.sql.streaming.stateStore.numStateStoreMaintenanceThreads")
      .internal()
      .doc("Total number of threads split between the snapshot and cleanup " +
        "maintenance pools for stateful streaming queries. Each pool needs at least " +
        "1 thread, so the minimum is 2. The default value is the number of " +
        "cores * 0.25 so that the pools don't take too many resources away from the " +
        "query and affect performance. Use snapshotToCleanupThreadRatio to " +
        "configure the split between snapshot and cleanup pools.")
      .intConf
      .checkValue(_ > 1, "Must be greater than 1")
      .createWithDefault(Math.max(Runtime.getRuntime.availableProcessors() / 4, 2))

  val STATE_STORE_MAINTENANCE_SNAPSHOT_THREAD_RATIO =
    buildConf("spark.sql.streaming.stateStore.snapshotToCleanupThreadRatio")
      .internal()
      .version("4.3.0")
      .doc("Ratio of total maintenance threads allocated to the snapshot " +
        "pool. The remainder goes to the cleanup pool. The snapshot " +
        "count is rounded to the nearest integer and clamped so each " +
        "pool gets at least 1 thread and the total is never exceeded.")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .doubleConf
      .checkValue(v => v > 0 && v < 1, "Must be between 0 and 1 (exclusive)")
      .createWithDefault(0.5)

  val STATE_STORE_MAINTENANCE_SHUTDOWN_TIMEOUT =
    buildConf("spark.sql.streaming.stateStore.maintenanceShutdownTimeout")
      .internal()
      .version("4.1.0")
      .doc("Timeout in seconds for maintenance pool operations to complete on shutdown")
      .timeConf(TimeUnit.SECONDS)
      .createWithDefault(300L)

  val STATE_STORE_MAINTENANCE_FORCE_SHUTDOWN_TIMEOUT =
    buildConf("spark.sql.streaming.stateStore.maintenanceForceShutdownTimeout")
      .internal()
      .doc("Timeout in seconds to wait for tasks to respond to cancellation after " +
        "force shutdown is initiated. This applies after the graceful shutdown timeout " +
        "has been exceeded.")
      .timeConf(TimeUnit.SECONDS)
      .createWithDefault(60L)

  val STATE_STORE_MAINTENANCE_PROCESSING_TIMEOUT =
    buildConf("spark.sql.streaming.stateStore.maintenanceProcessingTimeout")
      .internal()
      .version("4.1.0")
      .doc("Timeout in seconds to wait for maintenance to process this partition.")
      .timeConf(TimeUnit.SECONDS)
      .createWithDefault(30L)

  val STATE_SCHEMA_CHECK_ENABLED =
    buildConf("spark.sql.streaming.stateStore.stateSchemaCheck")
      .doc("When true, Spark will validate the state schema against schema on existing state and " +
        "fail query if it's incompatible.")
      .version("3.1.0")
      .booleanConf
      .createWithDefault(true)

  val STATE_STORE_MIN_DELTAS_FOR_SNAPSHOT =
    buildConf("spark.sql.streaming.stateStore.minDeltasForSnapshot")
      .internal()
      .doc("Minimum number of state store delta files that needs to be generated before they " +
        "consolidated into snapshots.")
      .version("2.0.0")
      .intConf
      .createWithDefault(10)

  val STATE_STORE_AUTO_SNAPSHOT_REPAIR_ENABLED =
    buildConf("spark.sql.streaming.stateStore.autoSnapshotRepair.enabled")
      .internal()
      .doc("When true, enables automatic repair of state store snapshot, when a bad snapshot is " +
        "detected while loading the state store, to prevent the query from failing. " +
        "Typically, queries will fail when they are unable to load a snapshot, " +
        "but this helps recover by skipping the bad snapshot and uses the change files." +
        "NOTE: For RocksDB state store, changelog checkpointing must be enabled")
      .version("4.1.0")
      .booleanConf
      // Disable in tests, so that tests will fail if they encounter bad snapshot
      .createWithDefault(!Utils.isTesting)

  val STATE_STORE_AUTO_SNAPSHOT_REPAIR_NUM_FAILURES_BEFORE_ACTIVATING =
    buildConf("spark.sql.streaming.stateStore.autoSnapshotRepair.numFailuresBeforeActivating")
      .internal()
      .doc(
        "When autoSnapshotRepair is enabled, it will wait for the specified number of snapshot " +
          "load failures, before it attempts to repair."
      )
      .version("4.1.0")
      .intConf
      .checkValue(k => k > 0, "Must allow at least 1 failure before activating autoSnapshotRepair")
      .createWithDefault(1)

  val STATE_STORE_AUTO_SNAPSHOT_REPAIR_MAX_CHANGE_FILE_REPLAY =
    buildConf("spark.sql.streaming.stateStore.autoSnapshotRepair.maxChangeFileReplay")
      .internal()
      .doc(
        "When autoSnapshotRepair is enabled, this specifies the maximum number of change " +
          "files allowed to be replayed to rebuild state due to bad snapshots."
      )
      .version("4.1.0")
      .intConf
      .checkValue(k => k > 0, "Must allow at least 1 change file replay")
      .createWithDefault(500)

  val STATE_STORE_INSTANCE_METRICS_REPORT_LIMIT =
    buildConf("spark.sql.streaming.stateStore.numStateStoreInstanceMetricsToReport")
      .internal()
      .doc(
        "Number of state store instance metrics included in streaming query progress messages " +
        "per stateful operator. Instance metrics are selected based on metric-specific ordering " +
        "to minimize noise in the progress report."
      )
      .version("4.1.0")
      .intConf
      .checkValue(k => k >= 0, "Must be greater than or equal to 0")
      .createWithDefault(5)

  val STATE_STORE_FORMAT_VALIDATION_ENABLED =
    buildConf("spark.sql.streaming.stateStore.formatValidation.enabled")
      .internal()
      .doc("When true, check if the data from state store is valid or not when running streaming " +
        "queries. This can happen if the state store format has been changed. Note, the feature " +
        "is only effective in the build-in HDFS state store provider now.")
      .version("3.1.0")
      .booleanConf
      .createWithDefault(true)

  val STATE_STORE_COORDINATOR_MULTIPLIER_FOR_MIN_VERSION_DIFF_TO_LOG =
    buildConf("spark.sql.streaming.stateStore.multiplierForMinVersionDiffToLog")
      .internal()
      .doc(
        "Determines the version threshold for logging warnings when a state store falls behind. " +
        "The coordinator logs a warning when the store's uploaded snapshot version trails the " +
        "query's latest version by the configured number of deltas needed to create a snapshot, " +
        "times this multiplier."
      )
      .version("4.1.0")
      .longConf
      .checkValue(k => k >= 1L, "Must be greater than or equal to 1")
      .createWithDefault(5L)

  val STATE_STORE_COORDINATOR_MULTIPLIER_FOR_MIN_TIME_DIFF_TO_LOG =
    buildConf("spark.sql.streaming.stateStore.multiplierForMinTimeDiffToLog")
      .internal()
      .doc(
        "Determines the time threshold for logging warnings when a state store falls behind. " +
        "The coordinator logs a warning when the store's uploaded snapshot timestamp trails the " +
        "current time by the configured maintenance interval, times this multiplier."
      )
      .version("4.1.0")
      .longConf
      .checkValue(k => k >= 1L, "Must be greater than or equal to 1")
      .createWithDefault(10L)

  val STATE_STORE_COORDINATOR_REPORT_SNAPSHOT_UPLOAD_LAG =
    buildConf("spark.sql.streaming.stateStore.coordinatorReportSnapshotUploadLag")
      .internal()
      .doc(
        "When enabled, the state store coordinator will report state stores whose snapshot " +
        "have not been uploaded for some time. See the conf snapshotLagReportInterval for " +
        "the minimum time between reports, and the conf multiplierForMinVersionDiffToLog " +
        "and multiplierForMinTimeDiffToLog for the logging thresholds."
      )
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  val STATE_STORE_COORDINATOR_SNAPSHOT_LAG_REPORT_INTERVAL =
    buildConf("spark.sql.streaming.stateStore.snapshotLagReportInterval")
      .internal()
      .doc(
        "The minimum amount of time between the state store coordinator's reports on " +
        "state store instances trailing behind in snapshot uploads."
      )
      .version("4.1.0")
      .timeConf(TimeUnit.MILLISECONDS)
      .createWithDefault(TimeUnit.MINUTES.toMillis(5))

  val STATE_STORE_COORDINATOR_MAX_LAGGING_STORES_TO_REPORT =
    buildConf("spark.sql.streaming.stateStore.maxLaggingStoresToReport")
      .internal()
      .doc(
        "Maximum number of state stores the coordinator will report as trailing in " +
        "snapshot uploads. Stores are selected based on the most lagging behind in " +
        "snapshot version."
      )
      .version("4.1.0")
      .intConf
      .checkValue(k => k >= 0, "Must be greater than or equal to 0")
      .createWithDefault(5)

  val STATE_STORE_ROW_CHECKSUM_ENABLED =
    buildConf("spark.sql.streaming.stateStore.rowChecksum.enabled")
      .internal()
      .doc("When true, checksum would be generated and verified for each state store row. " +
        "This is used to detect row level corruption. " +
        "Note: This configuration cannot be changed between query restarts " +
        "from the same checkpoint location.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val STATE_STORE_ROW_CHECKSUM_READ_VERIFICATION_RATIO =
    buildConf("spark.sql.streaming.stateStore.rowChecksum.readVerificationRatio")
      .internal()
      .doc("When specified, Spark will do row checksum verification for every specified " +
        "number of rows read from state store. The check is to ensure the row read from " +
        "state store is not corrupt. Default is 0, which means no verification during read " +
        "but we will still do verification when loading from checkpoint location." +
        "Example, if you set to 1, it will do the check for every row read from the state store." +
        "If set to 10, it will do the check for every 10th row read from the state store.")
      .version("4.1.0")
      .longConf
      .checkValue(k => k >= 0, "Must be greater than or equal to 0")
      .createWithDefault(if (Utils.isTesting) 1 else 0)

  val STATE_STORE_FORCE_SNAPSHOT_UPLOAD_ON_LAG =
    buildConf("spark.sql.streaming.stateStore.forceSnapshotUploadOnLag")
      .internal()
      .doc(
        "When enabled, state stores with lagging snapshot uploads will automatically trigger " +
        "a snapshot on the next commit. Requires spark.sql.streaming.stateStore.coordinator" +
        "ReportSnapshotUploadLag to be true."
      )
      .version("4.2.0")
      .booleanConf
      .createWithDefault(true)

  val STATEFUL_SHUFFLE_PARTITIONS_INTERNAL =
    buildConf("spark.sql.streaming.internal.stateStore.partitions")
      .doc("WARN: This config is used internally and is not intended to be user-facing. This " +
        "config can be removed without support of compatibility in any time. " +
        "DO NOT USE THIS CONFIG DIRECTLY AND USE THE CONFIG `spark.sql.shuffle.partitions`. " +
        "The default number of partitions to use when shuffling data for stateful operations. " +
        "If not specified, this config picks up the value of `spark.sql.shuffle.partitions`. " +
        "Note: For structured streaming, this configuration cannot be changed between query " +
        "restarts from the same checkpoint location.")
      .internal()
      .version("4.1.0")
      .intConf
      .checkValue(_ > 0,
        "The value of spark.sql.streaming.internal.stateStore.partitions must be a positive " +
          "integer.")
      .createOptional

  val FLATMAPGROUPSWITHSTATE_STATE_FORMAT_VERSION =
    buildConf("spark.sql.streaming.flatMapGroupsWithState.stateFormatVersion")
      .internal()
      .doc("State format version used by flatMapGroupsWithState operation in a streaming query")
      .version("2.4.0")
      .intConf
      .checkValue(v => Set(1, 2).contains(v), "Valid versions are 1 and 2")
      .createWithDefault(2)

  val FLATMAPGROUPSWITHSTATE_SKIP_EMITTING_INITIAL_STATE_KEYS =
    buildConf("spark.sql.streaming.flatMapGroupsWithState.skipEmittingInitialStateKeys")
      .internal()
      .doc("When true, the flatMapGroupsWithState operation in a streaming query will not emit " +
        "results for the initial state keys of each group.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val CHECKPOINT_LOCATION = buildConf("spark.sql.streaming.checkpointLocation")
    .doc("The default location for storing checkpoint data for streaming queries.")
    .version("2.0.0")
    .stringConf
    .createOptional

  val FORCE_DELETE_TEMP_CHECKPOINT_LOCATION =
    buildConf("spark.sql.streaming.forceDeleteTempCheckpointLocation")
      .doc("When true, enable temporary checkpoint locations force delete.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(false)

  val MIN_BATCHES_TO_RETAIN = buildConf("spark.sql.streaming.minBatchesToRetain")
    .doc("The minimum number of batches that must be retained and made recoverable. " +
      "This also controls the lifecycle of checkpoint files: state, offset and commit log " +
      "files older than this many batches are eligible for cleanup. Must be positive.")
    .version("2.1.1")
    .intConf
    .checkValue(_ > 0, "minBatchesToRetain must be positive")
    .createWithDefault(100)

  val RATIO_EXTRA_SPACE_ALLOWED_IN_CHECKPOINT =
    buildConf("spark.sql.streaming.ratioExtraSpaceAllowedInCheckpoint")
    .internal()
    .doc("The ratio of extra space allowed for batch deletion of files when maintenance is" +
      "invoked. When value > 0, it optimizes the cost of discovering and deleting old checkpoint " +
      "versions. The minimum number of stale versions we retain in checkpoint location for batch " +
      "deletion is calculated by minBatchesToRetain * ratioExtraSpaceAllowedInCheckpoint.")
    .version("4.0.0")
    .doubleConf
    .createWithDefault(0.3)

  val MAX_VERSIONS_TO_DELETE_PER_MAINTENANCE =
    buildConf("spark.sql.streaming.stateStore.maxVersionsToDeletePerMaintenance")
    .internal()
    .doc("The maximum number of versions to delete per maintenance operation. By default, " +
      "this value is set to -1, which means no limit. Note that, currently this is only " +
      "supported for the RocksDB state store provider.")
    .version("4.1.0")
    .intConf
    .createWithDefault(-1)

  val MAX_BATCHES_TO_RETAIN_IN_MEMORY = buildConf("spark.sql.streaming.maxBatchesToRetainInMemory")
    .internal()
    .doc("The maximum number of batches which will be retained in memory to avoid " +
      "loading from files. The value adjusts a trade-off between memory usage vs cache miss: " +
      "'2' covers both success and direct failure cases, '1' covers only success case, " +
      "and '0' covers extreme case - disable cache to maximize memory size of executors.")
    .version("2.4.0")
    .intConf
    .createWithDefault(2)

  val STREAMING_MAINTENANCE_INTERVAL =
    buildConf("spark.sql.streaming.stateStore.maintenanceInterval")
      .internal()
      .doc("The interval in milliseconds between triggering maintenance tasks in StateStore. " +
        "The maintenance task executes background maintenance task in all the loaded store " +
        "providers if they are still the active instances according to the coordinator. If not, " +
        "inactive instances of store providers will be closed.")
      .version("2.0.0")
      .timeConf(TimeUnit.MILLISECONDS)
      .createWithDefault(TimeUnit.MINUTES.toMillis(1)) // 1 minute

  val STREAMING_TRANSFORM_WITH_STATE_OP_STATE_SCHEMA_VERSION =
    buildConf("spark.sql.streaming.transformWithState.stateSchemaVersion")
      .doc("The version of the state schema used by the transformWithState operator")
      .version("4.0.0")
      .intConf
      .createWithDefault(3)

  // The feature is still in development, so it is still internal.
  val STATE_STORE_CHECKPOINT_FORMAT_VERSION =
    buildConf("spark.sql.streaming.stateStore.checkpointFormatVersion")
      .internal()
      .doc("The version of the approach of doing state store checkpoint")
      .version("4.0.0")
      .intConf
      .createWithDefault(1)

  val STREAMING_OFFSET_LOG_FORMAT_VERSION =
    buildConf("spark.sql.streaming.offsetLog.formatVersion")
      .internal()
      .doc("The version of the offset log format. The default value is 1.")
      .version("4.2.0")
      .intConf
      .checkValue(v => Set(1, 2).contains(v), "Valid versions are 1 and 2")
      .createWithDefault(1)

  val STREAMING_REAL_TIME_MODE_DANGEROUSLY_ALLOW_CHECKPOINT_V1 =
    buildConf("spark.sql.streaming.realTimeMode.dangerouslyAllowCheckpointV1.enabled")
      .internal()
      .doc("Whether to allow a Real-Time Mode query to start with state store checkpoint format " +
        "version 1. Real-Time Mode re-executes a failed batch, and with checkpoint format " +
        "version 1 the re-execution can reuse the state file names of the partially-written " +
        "failed batch, so starting on a version 1 checkpoint exposes the query to data loss on " +
        "failure. Format version 2 avoids this with per-batch state store checkpoint ids. " +
        "Escape hatch only; prefer a fresh checkpoint location.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val STREAMING_MAX_NUM_STATE_SCHEMA_FILES =
    buildConf("spark.sql.streaming.stateStore.maxNumStateSchemaFiles")
      .internal()
      .doc("The maximum number of StateSchemaV3 files allowed per operator")
      .version("4.0.0")
      .intConf
      .createWithDefault(128)

  val STREAMING_STATE_STORE_ENCODING_FORMAT =
    buildConf("spark.sql.streaming.stateStore.encodingFormat")
      .doc("The encoding format used for stateful operators to store information " +
        "in the state store")
      .version("4.0.0")
      .stringConf
      .transform(_.toLowerCase(Locale.ROOT))
      .checkValue(v => Set("unsaferow", "avro").contains(v),
        "Valid values are 'unsaferow' and 'avro'")
      .createWithDefault("unsaferow")

  val STREAMING_VALUE_STATE_SCHEMA_EVOLUTION_THRESHOLD =
    buildConf("spark.sql.streaming.stateStore.valueStateSchemaEvolutionThreshold")
      .internal()
      .doc("The maximum number of value state schema evolutions allowed per column family")
      .version("4.0.0")
      .intConf
      .createWithDefault(16)

  val STREAMING_VERIFY_CHECKPOINT_DIRECTORY_EMPTY_ON_START =
    buildConf("spark.sql.streaming.verifyCheckpointDirectoryEmptyOnStart")
      .internal()
      .doc("When true, verifies that the checkpoint directory (offsets, state, commits) is " +
        "empty when first starting a streaming query. This prevents prevents sharing checkpoint " +
        "directories between different queries.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  val ENABLE_STREAMING_SOURCE_EVOLUTION =
    buildConf("spark.sql.streaming.queryEvolution.enableSourceEvolution")
      .internal()
      .doc("When true, enforces that all streaming sources must be explicitly named via " +
        "the .name() API. This enables streaming source evolution, allowing sources to be " +
        "added, removed, or reordered without losing state.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val ALLOW_EXCEPT_ON_STREAMING_DATAFRAME =
    buildConf("spark.sql.streaming.allowExceptOnStreamingDataFrame")
      .internal()
      .doc("When true, allows EXCEPT operations with a streaming DataFrame on the left and a " +
        "batch DataFrame on the right. " +
        "Such operations may produce incorrect results and are retained only for compatibility " +
        "with existing streaming queries.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val ENABLE_STREAMING_SINK_EVOLUTION =
    buildConf("spark.sql.streaming.queryEvolution.enableSinkEvolution")
      .internal()
      .doc("When true, streaming sinks can be named using the name() API on DataStreamWriter. " +
        "This enables sink evolution capability where sinks can be changed while maintaining " +
        "a historical record of all sinks used in the checkpoint.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val STREAMING_CHECK_UNFINISHED_REPARTITION_ON_RESTART =
    buildConf("spark.sql.streaming.checkUnfinishedRepartitionOnRestart")
      .internal()
      .doc("When true, checks if the latest batch is for an unfinished state repartitioning " +
        "operation, on query restart. If so, it will fail the query and require the " +
        "repartitioning to be complete before restarting the query.")
      .version("4.2.0")
      .booleanConf
      .createWithDefault(true)

  val STREAMING_CHECKPOINT_VERIFY_METADATA_EXISTS =
    buildConf("spark.sql.streaming.checkpoint.verifyMetadataExists.enabled")
      .internal()
      .doc("When true, validates that the checkpoint metadata file exists when offset " +
        "or commit logs contain data. This prevents generating a new query ID when " +
        "checkpoint data already exists, which would cause data duplication in " +
        "exactly-once sinks.")
      .version("4.2.0")
      .booleanConf
      .createWithDefault(true)

  val STATE_STORE_COMPRESSION_CODEC =
    buildConf("spark.sql.streaming.stateStore.compression.codec")
      .internal()
      .doc("The codec used to compress delta and snapshot files generated by StateStore. " +
        "By default, Spark provides four codecs: lz4, lzf, snappy, and zstd. You can also " +
        "use fully qualified class names to specify the codec. Default codec is lz4.")
      .version("3.1.0")
      .stringConf
      .createWithDefault(CompressionCodec.LZ4)

  val STATE_STORE_UNLOAD_ON_COMMIT =
    buildConf("spark.sql.streaming.stateStore.unloadOnCommit")
      .internal()
      .doc("When true, Spark will synchronously run maintenance and then close each StateStore " +
        "instance on task completion. This removes the overhead of keeping every StateStore " +
        "loaded indefinitely, at the cost of having to reload each StateStore every batch. " +
        "Stateful applications that are failing due to resource exhaustion or that use " +
        "dynamic allocation may benefit from enabling this.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val STATE_STORE_COMMIT_VALIDATION_ENABLED =
    buildConf("spark.sql.streaming.stateStore.commitValidation.enabled")
      .doc("When true, Spark will validate that all StateStore instances have committed for " +
        "stateful streaming queries using foreachBatch. This helps detect cases where " +
        "user-defined functions in foreachBatch (e.g., show(), limit()) don't process all " +
        "partitions, which can lead to incorrect results. The validation only applies to " +
        "foreachBatch sinks without global aggregates or limits.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  val CHECKPOINT_RENAMEDFILE_CHECK_ENABLED =
    buildConf("spark.sql.streaming.checkpoint.renamedFileCheck.enabled")
      .doc("When true, after renaming a checkpoint file from its temporary file, Spark " +
        "verifies that the renamed file exists and fails the write if it does not, instead " +
        "of committing a batch whose checkpoint file is missing. This adds one existence " +
        "check per checkpoint file written. Consider enabling it when the checkpoint " +
        "location is on an object store whose rename is not guaranteed to be atomic.")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(false)

  /**
   * Note: this is defined in `RocksDBConf.FORMAT_VERSION`. These two places should be updated
   * together.
   */
  val STATE_STORE_ROCKSDB_FORMAT_VERSION =
    buildConf("spark.sql.streaming.stateStore.rocksdb.formatVersion")
      .internal()
      .doc("Set the RocksDB format version. This will be stored in the checkpoint when starting " +
        "a streaming query. The checkpoint will use this RocksDB format version in the entire " +
        "lifetime of the query.")
      .version("3.2.0")
      .intConf
      .checkValue(_ >= 0, "Must not be negative")
      // 5 is the default table format version for RocksDB 6.20.3.
      .createWithDefault(5)

  /**
   * Note: this is defined in `RocksDBConf.MERGE_OPERATOR_VERSION_CONF`. These two places should
   * be updated together.
   */
  val STATE_STORE_ROCKSDB_MERGE_OPERATOR_VERSION =
    buildConf("spark.sql.streaming.stateStore.rocksdb.mergeOperatorVersion")
      .internal()
      .doc("Set the RocksDB merge operator version. This will be stored in the checkpoint when " +
        "starting a streaming query. The checkpoint will use this merge operator version for " +
        "the entire lifetime of the query.")
      .version("4.2.0")
      .intConf
      .checkValue(v => v == 1 || v == 2, "Must be 1 or 2")
      .createWithDefault(2)

  val STATE_STORE_ROCKSDB_REUSE_JOIN_PROBE_ITERATORS =
    buildConf("spark.sql.streaming.stateStore.rocksdb.reuseJoinProbeIterators.enabled")
      .internal()
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .doc("When true, the probes of stream-stream joins with state format version 4 reuse one " +
        "RocksDB iterator per task and column family instead of creating one per probe: each " +
        "probe resets the iterator's upper bound, refreshes it to see the latest writes and " +
        "seeks it. A range probe on a reused iterator also compares each key it reads with its " +
        "upper bound and ends at the first key at or past it, one unsigned byte-array " +
        "comparison per key, because RocksDB does not document whether it honors a bound " +
        "rewritten in place. A probe that overlaps an unfinished one uses a separate iterator, " +
        "so a probe that is neither fully consumed nor closed makes the later probes of its " +
        "task on the same column family use separate iterators until it is consumed or closed. " +
        "Between probes, and from the task's last probe until the task ends, the reused " +
        "iterator keeps the RocksDB version it last refreshed to, so a memtable flushed by the " +
        "commit stays in memory and SST files removed by compaction stay on disk until the " +
        "task ends or the RocksDB instance is closed or loads another version.")
      .version("4.5.0")
      .booleanConf
      .createWithDefault(false)

  val STREAMING_AGGREGATION_STATE_FORMAT_VERSION =
    buildConf("spark.sql.streaming.aggregation.stateFormatVersion")
      .internal()
      .doc("State format version used by streaming aggregation operations in a streaming query. " +
        "State between versions are tend to be incompatible, so state format version shouldn't " +
        "be modified after running.")
      .version("2.4.0")
      .intConf
      .checkValue(v => Set(1, 2).contains(v), "Valid versions are 1 and 2")
      .createWithDefault(2)

  val STREAMING_USE_STREAMLINE_AGGREGATOR =
    buildConf("spark.sql.streaming.useStreamlineAggregator")
      .internal()
      .doc("Test/development only, not intended for production use. When true, plan a streaming " +
        "aggregation with the streamline aggregation operator, which merges each input row " +
        "against state and emits an intermediate result per input in Update mode, instead of the " +
        "microbatch operators that only emit once the batch ends. Append and Complete drain the " +
        "input before producing their mode-specific output, and only non-session aggregations " +
        "are planned this way (session windows use a separate planning path). Real-Time Mode " +
        "queries use the streamline operator regardless of this config; this flag exists only so " +
        "the operator can be exercised under an ordinary microbatch trigger in tests, and " +
        "changes an aggregation's output timing when set.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val STREAMING_STATE_INCREMENTAL_CLEANUP_FACTOR =
    buildConf("spark.sql.streaming.statefulOperator.incrementalCleanupFactor")
      .internal()
      .doc("For a stateful operator that evicts by watermark, the number of eviction-eligible " +
        "records to remove per input record processed, spreading eviction cost across the batch " +
        "instead of paying it all at batch end. When 0, incremental cleanup is disabled and all " +
        "eviction happens at batch end. When k, up to k eligible records are removed per input; " +
        "any still-eligible records left over are removed at batch end. Only applies to modes " +
        "that evict (e.g. Append/Update); has no effect in Complete mode, which never evicts. " +
        "Read by the streamline aggregation and streaming deduplication operators. Real-Time " +
        "Mode defaults this setting to 2 when it is not explicitly set. For " +
        "dropDuplicatesWithinWatermark, incremental cleanup only applies in Real-Time Mode; " +
        "micro-batch queries always evict at batch end, even with a positive factor. When " +
        "enabled for this operator, all cleanup uses the late-events watermark, including " +
        "the batch-end drain and no-data batches. This can retain more state than a value of 0. " +
        "Cleanup progress may change which records outside the guaranteed watermark-delay " +
        "interval are emitted.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .longConf
      .checkValue(_ >= 0, "The incremental cleanup factor must not be negative.")
      .createWithDefault(0L)

  val STREAMING_STOP_ACTIVE_RUN_ON_RESTART =
    buildConf("spark.sql.streaming.stopActiveRunOnRestart")
    .doc("Running multiple runs of the same streaming query concurrently is not supported. " +
      "If we find a concurrent active run for a streaming query (in the same or different " +
      "SparkSessions on the same cluster) and this flag is true, we will stop the old streaming " +
      "query run to start the new one.")
    .version("3.0.0")
    .booleanConf
    .createWithDefault(true)

  val STREAMING_JOIN_PRESERVE_EVENT_TIME_COLUMNS =
    buildConf("spark.sql.streaming.join.preserveEventTimeColumns.enabled")
      .internal()
      .doc("When true, column pruning preserves an unambiguous watermark timestamp for " +
        "late-event filtering in plans without unexpanded CTE references whose only stateful " +
        "operator is a stream-stream join with no residual condition after predicate pushdown. " +
        "Other plan shapes keep legacy pruning even when this value is true. The timestamp " +
        "is stored in the ordinary input row. The checkpoint pins the value across restarts. " +
        "Existing checkpoints without this setting use false to preserve their " +
        "state schemas and pruning behavior.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val STREAMING_JOIN_SKIP_NULL_EQUALITY_KEYS =
    buildConf("spark.sql.streaming.join.skipNullEqualityKeys.enabled")
      .internal()
      .doc("When true, a stream-stream join does not match a row whose equality key has a " +
        "NULL, as in batch joins: the row is not stored, and an outer join outputs it at once, " +
        "padded with NULLs, when it comes from a side the join preserves. Null-safe equality " +
        "still matches NULLs. When false, only a NULL in the watermarked key is skipped, and " +
        "NULLs in the other equality keys match each other, as before Spark 4.5, except that a " +
        "left input that a new checkpoint evicts by the right input's watermarked key at " +
        "another position also skips a NULL in its side of that key, see " +
        "spark.sql.streaming.join.legacy.evictBothInputsBySharedKey. The value is not recorded " +
        "in the checkpoint, as the state layout does not depend on it.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val STREAMING_JOIN_LEGACY_COUNT_INEXACT_CUTOFF_TERMS_AS_EXACT =
    buildConf("spark.sql.streaming.join.legacy.countInexactCutoffTermsAsExact")
      .internal()
      .doc("Keeps checkpoints written before Spark 4.5 compatible. When true, a stream-stream " +
        "join solving a state cutoff from its range condition counts each whole day added to " +
        "a time as 24 hours and reads each cast to a number as its input. When false, the " +
        "cutoff is lowered, for each addition of whole days, by the range of UTC offsets of " +
        "the time zone it is added in: none for a fixed offset such as UTC, and 36 hours for a " +
        "zone that cannot be resolved; by one unit of the target type for each cast of a value " +
        "with a fractional part, such as a time, to an integral type, or to a DECIMAL with " +
        "fewer fractional digits than its input; and by 2^-23 of a bound on the values " +
        "rounded, about twice the largest of them, for each cast to FLOAT and each FLOAT " +
        "addition or subtraction. When true, a join also never evicts the state of an input " +
        "without a watermark of its own, as in Spark 4.4 and earlier. The checkpoint pins the " +
        "value across restarts. Checkpoints written without this setting restore true.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val STREAMING_JOIN_LEGACY_DERIVE_NO_CUTOFF_THROUGH_UNIX_TIME_FUNCTIONS =
    buildConf("spark.sql.streaming.join.legacy.deriveNoCutoffThroughUnixTimeFunctions")
      .internal()
      .doc("Keeps checkpoints written before Spark 4.5 compatible. When true, a stream-stream " +
        "join derives no state cutoff from a range condition through unix_seconds, " +
        "unix_millis, unix_micros, unix_timestamp or to_unix_timestamp of a timestamp. When " +
        "false, it reads a comparison through them in their unit, lowers the cutoff by one " +
        "unit for each call of the functions other than unix_micros, which round to their " +
        "unit, and derives no cutoff when the comparison adds the times of both inputs. The " +
        "checkpoint pins the value across restarts. Checkpoints written without this setting " +
        "restore true.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val STREAMING_JOIN_LEGACY_USE_ANY_SIGN_CUTOFFS =
    buildConf("spark.sql.streaming.join.legacy.useAnySignCutoffs")
      .internal()
      .doc("Keeps checkpoints written before Spark 4.5 compatible. When true, every range " +
        "conjunct of a stream-stream join condition gives a state cutoff, as in Spark 4.4 and " +
        "earlier, also one without the other input's watermarked column, such as " +
        "CAST(leftTime AS LONG) > 10, which caps the cutoff of the other conjuncts, and one " +
        "that, written as leftTime > ..., subtracts that column, such as " +
        "CAST(leftTime AS LONG) + CAST(rightTime AS LONG) > 100, which evicts rows that later " +
        "rows of the other input still match. When false, outside the legacy mode with a single " +
        "global watermark, an input has a cutoff only when a conjunct that, written as " +
        "leftTime > ..., adds that column gives it one, and an outer join without a watermark " +
        "in the join keys fails when an input whose unmatched rows it emits, a full outer " +
        "join's included, has an event time but no such cutoff. When true, a join also never " +
        "evicts the state of an input without a watermark of its own, as in Spark 4.4 and " +
        "earlier. The checkpoint pins the value across restarts. Checkpoints written without " +
        "this setting restore true.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val STREAMING_JOIN_LEGACY_IGNORE_KEY_SHIFT_IN_STATE_WATERMARK =
    buildConf("spark.sql.streaming.join.legacy.ignoreKeyShiftInStateWatermark")
      .internal()
      .doc("Keeps checkpoints written before Spark 4.5 compatible. When true, a stream-stream " +
        "join whose state is evicted by a watermarked join key reports the watermark as the " +
        "state watermark of each input. When false, for an input whose join key is written as " +
        "its own event-time column plus one constant that moves it forward, it reports the " +
        "watermark minus the most that the constant can move it, since the state of that input " +
        "holds rows with the event time down to there. The constant is a day-time interval, a " +
        "calendar interval without months, or TIMESTAMPADD in a unit up to HOUR. An interval of " +
        "whole days also counts the session time zone's range of UTC offsets, as Spark adds " +
        "days in that zone: nothing in a zone with a fixed offset such as UTC, and one hour in " +
        "America/Los_Angeles. Any other key, including a key column computed before the join, " +
        "keeps the watermark. The join's output watermark is the lowest state watermark, so a " +
        "later stateful operator does not drop those rows as late. The checkpoint pins the " +
        "value across restarts. Checkpoints written without this setting restore true.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val STREAMING_JOIN_STATE_FORMAT_VERSION =
    buildConf("spark.sql.streaming.join.stateFormatVersion")
      .internal()
      .doc("State format version used by streaming join operations in a streaming query. " +
        "State between versions are tend to be incompatible, so state format version shouldn't " +
        "be modified after running. Version 3 uses a single state store with virtual column " +
        "families instead of four stores and is only supported with RocksDB. Version 4 optimizes " +
        "watermark-based eviction, also using a single state store with virtual " +
        "column families and only supported with RocksDB. With version 4, an input that the join " +
        "evicts by a TIMESTAMP column other than its event time, by a column cast to " +
        "TIMESTAMP, or an input without a watermark of its own, is evicted by a scan of its " +
        "whole state in every micro-batch, and so is a left input that a new checkpoint evicts " +
        "by the right input's watermarked key at another position. NOTE: version 1 is " +
        "DEPRECATED and should not be explicitly set by users.")
      .version("3.0.0")
      .intConf
      .checkValue(v => Set(1, 2, 3, 4).contains(v), "Valid versions are 1, 2, 3, and 4")
      .createWithDefault(2)

  val STREAMING_JOIN_LEGACY_ACCEPT_UNSAFE_WATERMARK_DIRECTION =
    buildConf("spark.sql.streaming.join.legacy.acceptUnsafeWatermarkDirection")
      .internal()
      .doc("When false, a streaming query fails when it starts if the eviction of one of its " +
        "stream-stream joins is known to lose matches or never output unmatched rows, see the " +
        "error condition STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE. When true, the check " +
        "only logs a warning. A streaming query records the value in its checkpoint when it " +
        "first starts. A checkpoint written by an earlier version has no value and restores " +
        "true, so such a query keeps running as before.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val STREAMING_SESSION_WINDOW_MERGE_SESSIONS_IN_LOCAL_PARTITION =
    buildConf("spark.sql.streaming.sessionWindow.merge.sessions.in.local.partition")
      .doc("When true, streaming session window sorts and merge sessions in local partition " +
        "prior to shuffle. This is to reduce the rows to shuffle, but only beneficial when " +
        "there're lots of rows in a batch being assigned to same sessions.")
      .version("3.2.0")
      .booleanConf
      .createWithDefault(false)

  val STREAMING_SESSION_WINDOW_STATE_FORMAT_VERSION =
    buildConf("spark.sql.streaming.sessionWindow.stateFormatVersion")
      .internal()
      .doc("State format version used by streaming session window in a streaming query. " +
        "State between versions are tend to be incompatible, so state format version shouldn't " +
        "be modified after running.")
      .version("3.2.0")
      .intConf
      .checkValue(v => Set(1).contains(v), "Valid version is 1")
      .createWithDefault(1)

  val UNSUPPORTED_OPERATION_CHECK_ENABLED =
    buildConf("spark.sql.streaming.unsupportedOperationCheck")
      .internal()
      .doc("When true, the logical plan for streaming query will be checked for unsupported" +
        " operations.")
      .version("2.0.0")
      .booleanConf
      .createWithDefault(true)

  val USE_DEPRECATED_KAFKA_OFFSET_FETCHING =
    buildConf("spark.sql.streaming.kafka.useDeprecatedOffsetFetching")
      .internal()
      .doc("When true, the deprecated Consumer based offset fetching used which could cause " +
        "infinite wait in Spark queries. Such cases query restart is the only workaround. " +
        "For further details please see Offset Fetching chapter of Structured Streaming Kafka " +
        "Integration Guide.")
      .version("3.1.0")
      .booleanConf
      .createWithDefault(false)

  val STREAMING_JOIN_LEGACY_ALLOW_LATE_ROW_DROP_AFTER_JOIN =
    buildConf("spark.sql.streaming.join.legacy.allowLateRowDropAfterJoin")
      .internal()
      .doc("When true, a streaming query in which an operator that drops late rows follows a " +
        "stream-stream join, and the operator's event time can come from an input of the join " +
        "that has a watermark but no state cutoff on that event time, only logs a warning " +
        "instead of failing. The join keys of such an input have no watermark, and one of the " +
        "following holds: the join never evicts the input, as no range condition gives it a " +
        "cutoff from the other input's watermark; the join evicts the input only by another " +
        "column, or by a column cast to TIMESTAMP, which the condition bounds, so its state " +
        "keeps rows of any event time; or the " +
        "input's event time is only inside a struct, array or map column, which eviction does " +
        "not use. Such a query can drop joined rows as late. Whatever this conf's value, an " +
        "input evicted by a watermarked join key is not checked: when that key is the input's " +
        "event-time column plus one constant that moves it forward, the join's output watermark " +
        "accounts for the shift, and other keys are not checked yet, except a left input that a " +
        "new checkpoint evicts by the right input's watermarked key at another position, which " +
        "this conf also lowers to a warning. For a checkpoint that keeps the join reporting the " +
        "watermark itself for a key that is the input's event-time column plus one constant " +
        "that moves it forward, the check logs a warning that says to start the query from a " +
        "new checkpoint location. The checkpoint records " +
        "the session value, false by default, and pins it across restarts. A checkpoint written " +
        "before this conf existed restores true, so that a query restarted from it keeps " +
        "running.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val STREAMING_JOIN_LEGACY_EVICT_BY_EVENT_TIME =
    buildConf("spark.sql.streaming.join.legacy.evictByEventTime")
      .internal()
      .doc("When true, a stream-stream join evicts the state of an input with its own watermark " +
        "by its event time, with the cutoff of another TIMESTAMP column, or of a column cast to " +
        "TIMESTAMP, that the join condition bounds, as Spark 4.4 and earlier do. This can emit " +
        "outer join rows too early and lose matches. A new checkpoint records false. A " +
        "checkpoint written before this conf existed restores true, so that a query restarted " +
        "from it keeps the eviction of its earlier version in every micro-batch, including one " +
        "that it runs again after a failure, until the query starts from a new checkpoint.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val STREAMING_JOIN_LEGACY_EVICT_BOTH_INPUTS_BY_SHARED_KEY =
    buildConf("spark.sql.streaming.join.legacy.evictBothInputsBySharedKey")
      .internal()
      .doc("When true, a stream-stream join with a watermark in its equality keys evicts the " +
        "state of both inputs by the same equality key, the first that carries a watermark in " +
        "the left keys, else in the right keys, as Spark 4.4 and earlier do. When the right key " +
        "of that equality is neither the right input's watermarked column nor that column " +
        "shifted forward, while another right key is that column, the left input is then " +
        "evicted by a key that the right input's later rows are not late-filtered on, so the " +
        "join can lose matches. When false, the left input keeps the shared key when the right " +
        "key there is the right input's watermarked column or that column shifted forward, as " +
        "eviction by it then loses no match, and otherwise moves to the first right key that is " +
        "that column. Without a key reference that carries a watermark, no key is shared, and " +
        "the left input keeps the earlier eviction, by a range condition or none. A new " +
        "checkpoint records false. " +
        "A checkpoint written before this conf existed restores true, so that a query restarted " +
        "from it keeps the eviction of its earlier version in every micro-batch, until the " +
        "query starts from a new checkpoint.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val STATEFUL_OPERATOR_ALLOW_MULTIPLE =
    buildConf("spark.sql.streaming.statefulOperator.allowMultiple")
      .internal()
      .doc("When true, multiple stateful operators are allowed to be present in a streaming " +
        "pipeline. The support for multiple stateful operators introduces a minor (semantically " +
        "correct) change in respect to late record filtering - late records are detected and " +
        "filtered in respect to the watermark from the previous microbatch instead of the " +
        "current one. This is a behavior change for Spark streaming pipelines and we allow " +
        "users to revert to the previous behavior of late record filtering (late records are " +
        "detected and filtered by comparing with the current microbatch watermark) by setting " +
        "the flag value to false. In this mode, only a single stateful operator will be allowed " +
        "in a streaming pipeline.")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(true)

  val STATEFUL_OPERATOR_ALLOW_MULTIPLE_READ_ON_DRIVER =
    buildConf("spark.sql.streaming.statefulOperator.allowMultiple.readOnDriver")
      .internal()
      .doc("When true, streaming aggregations (session windows included), deduplications, " +
        "flatMapGroupsWithState and transformWithState, with their Python counterparts, use " +
        s"the value of ${STATEFUL_OPERATOR_ALLOW_MULTIPLE.key} that the query has when its " +
        "plan is built on the driver. When false, they use true only when the query has true " +
        "on the driver and they also read true where they first use it, which is usually in " +
        "tasks: a task run by a job of another session, such as " +
        "spark.createDataFrame(batchDF.rdd, batchDF.schema) in foreachBatch, gets the value " +
        "of that session. The stream-stream join does not follow this conf: it always " +
        "uses the value that the query has when its plan is built on the driver. A new query " +
        "records the value of this conf in its checkpoint, and a restart keeps the recorded " +
        "value. A checkpoint written before Spark 4.5 does not record it and uses false, so " +
        "that a query that ran before keeps running. Setting this conf has no effect on a " +
        "query restarted from a checkpoint; only a new checkpoint takes the session value.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val STATEFUL_OPERATOR_SHUFFLE_BEFORE_CARTESIAN_PRODUCT_ENABLED =
    buildConf("spark.sql.streaming.statefulOperator.shuffleBeforeCartesianProduct.enabled")
      .internal()
      .doc("When true, a Cartesian product that reads the output of a stateful operator in the " +
        "same stage reads it through a shuffle instead. A Cartesian product runs one task per " +
        "pair of input partitions, so without the shuffle each state store partition is loaded " +
        "by one task per partition of the other input, and those tasks wait on each other for " +
        "the same state store.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val STATEFUL_OPERATOR_USE_STRICT_DISTRIBUTION =
    buildConf("spark.sql.streaming.statefulOperator.useStrictDistribution")
      .internal()
      .doc("The purpose of this config is only compatibility; DO NOT MANUALLY CHANGE THIS!!! " +
        "When true, the stateful operator for streaming query will use " +
        "StatefulOpClusteredDistribution which guarantees stable state partitioning as long as " +
        "the operator provides consistent grouping keys across the lifetime of query. " +
        "When false, the stateful operator for streaming query will use ClusteredDistribution " +
        "which is not sufficient to guarantee stable state partitioning despite the operator " +
        "provides consistent grouping keys across the lifetime of query. " +
        "This config will be set to true for new streaming queries to guarantee stable state " +
        "partitioning, and set to false for existing streaming queries to not break queries " +
        "which are restored from existing checkpoints. Please refer SPARK-38204 for details.")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(true)

  val DROP_DUPLICATES_DETERMINISTIC_KEY_ORDER =
    buildConf("spark.sql.dropDuplicates.deterministicKeyOrder.enabled")
      .internal()
      .doc("When true, dropDuplicates and dropDuplicatesWithinWatermark resolve their key " +
        "columns with a stable, first-occurrence ordering shared by Spark Classic and Spark " +
        "Connect. The order does not affect batch results, but stateful streaming " +
        "deduplication binds state-store keys by position, so for streaming the effective " +
        "value is pinned per query in the offset log at batch 0: newly started queries use " +
        "the stable order, while queries restored from a checkpoint that predates this config " +
        "keep their original key order. Please refer to SPARK-57489 for details.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val STATEFUL_OPERATOR_ALWAYS_NULLABLE_OUTPUT =
    buildConf("spark.sql.streaming.statefulOperator.alwaysNullableOutput.enabled")
      .internal()
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .doc("When true, every streaming stateful operator reports its output schema with " +
        "nullable=true on all columns (including nested struct fields, array elements, and " +
        "map values), and the state schema is widened at every construction site, so the " +
        "existing state schema " +
        "compatibility check trivially passes regardless of input nullability. " +
        "This prevents query-optimizer decisions (e.g., PropagateEmptyRelation dropping a " +
        "Union branch) from flipping the state schema nullability across microbatches or " +
        "restarts. The effective value is pinned per query via the offset log at batch 0, " +
        "so pre-existing queries keep their original behavior; only newly started queries " +
        "pick this up.")
      .version("4.3.0")
      .booleanConf
      .createWithDefault(true)

  val FILESTREAM_SINK_METADATA_IGNORED =
    buildConf("spark.sql.streaming.fileStreamSink.ignoreMetadata")
      .internal()
      .doc("If this is enabled, when Spark reads from the results of a streaming query written " +
        "by `FileStreamSink`, Spark will ignore the metadata log and treat it as normal path to " +
        "read, e.g. listing files using HDFS APIs.")
      .version("3.2.0")
      .booleanConf
      .createWithDefault(false)

  /**
   * SPARK-38809 - Config option to allow skipping null values for hash based stream-stream joins.
   * Its possible for us to see nulls if state was written with an older version of Spark,
   * the state was corrupted on disk or if we had an issue with the state iterators.
   */
  val STATE_STORE_SKIP_NULLS_FOR_STREAM_STREAM_JOINS =
  buildConf("spark.sql.streaming.stateStore.skipNullsForStreamStreamJoins.enabled")
    .internal()
    .doc("When true, this config will skip null values in hash based stream-stream joins. " +
      "The number of skipped null values will be shown as custom metric of stream join operator. " +
      "If the streaming query was started with Spark 3.5 or above, please exercise caution " +
      "before enabling this config since it may hide potential data loss/corruption issues.")
    .version("3.3.0")
    .booleanConf
    .createWithDefault(false)

  val ASYNC_LOG_PURGE =
    buildConf("spark.sql.streaming.asyncLogPurge.enabled")
      .internal()
      .doc("When true, purging the offset log and " +
        "commit log of old entries will be done asynchronously.")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(true)

  val STREAMING_METADATA_CACHE_ENABLED =
    buildConf("spark.sql.streaming.metadataCache.enabled")
      .internal()
      .doc("Whether the streaming HDFSMetadataLog caches the metadata of the latest two batches.")
      .booleanConf
      .createWithDefault(true)

  val STREAMING_TRIGGER_AVAILABLE_NOW_WRAPPER_ENABLED =
    buildConf("spark.sql.streaming.triggerAvailableNowWrapper.enabled")
      .internal()
      .doc("Whether to use the wrapper implementation of Trigger.AvailableNow if the source " +
        "does not support Trigger.AvailableNow. Enabling this allows the benefits of " +
        "Trigger.AvailableNow with sources which don't support it, but some sources " +
        "may show unexpected behavior including duplication, data loss, etc. So use with " +
        "extreme care! The ideal direction is to persuade developers of source(s) to " +
        "support Trigger.AvailableNow.")
      .booleanConf
      .createWithDefault(false)

  val STREAMING_OPTIMIZE_ONE_ROW_PLAN_ENABLED =
    buildConf("spark.sql.streaming.optimizeOneRowPlan.enabled")
      .internal()
      .doc("When true, enable OptimizeOneRowPlan rule for the case where the child is a " +
        "streaming Dataset. This is a fallback flag to revert the 'incorrect' behavior, hence " +
        "this configuration must not be used without understanding in depth. Use this only to " +
        "quickly recover failure in existing query!")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val STREAMING_REAL_TIME_MODE_MIN_BATCH_DURATION = buildConf(
    "spark.sql.streaming.realTimeMode.minBatchDuration")
    .doc("The minimum long-running batch duration in milliseconds for real-time mode.")
    .version("4.1.0")
    .timeConf(TimeUnit.MILLISECONDS)
    .createWithDefault(5000)

  val STREAMING_REAL_TIME_MODE_ALLOWLIST_CHECK = buildConf(
    "spark.sql.streaming.realTimeMode.allowlistCheck")
    .doc("Whether to check all operators, sinks used in real-time mode are in the allowlist.")
    .version("4.1.0")
    .booleanConf
    .createWithDefault(true)

  val STREAMING_TRANSFORM_WITH_STATE_REAL_TIME_MODE_TTL_EVICTION_INTERVAL_MS = buildConf(
    "spark.sql.streaming.realTimeMode.transformWithState.ttlEvictionIntervalMs")
    .internal()
    .doc("The threshold in milliseconds to perform eviction of TTL when using the JVM " +
      "transformWithState operator with real-time mode.")
    .version("4.3.0")
    .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
    .longConf
    .createWithDefault(1 * 1000)

  val STREAMING_ASYNC_PROGRESS_TRACKING_REAL_TIME_MODE_ENABLED_BY_DEFAULT = buildConf(
    "spark.sql.streaming.realTimeMode.asyncProgressTrackingByDefault.enabled")
    .internal()
    .doc("Whether asynchronous progress tracking should be enabled in real-time mode by " +
      "default for stateless queries. If explicitly set, the stream writer option for async " +
      "progress tracking will still take precedence over this flag.")
    .version("4.3.0")
    .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
    .booleanConf
    .createWithDefault(true)

  val VARIABLE_SUBSTITUTE_ENABLED =
    buildConf("spark.sql.variable.substitute")
      .doc("This enables substitution using syntax like `${var}`, `${system:var}`, " +
        "and `${env:var}`.")
      .version("2.0.0")
      .booleanConf
      .createWithDefault(true)

  val ENABLE_TWOLEVEL_AGG_MAP =
    buildConf("spark.sql.codegen.aggregate.map.twolevel.enabled")
      .internal()
      .doc("Enable two-level aggregate hash map. When enabled, records will first be " +
        "inserted/looked-up at a 1st-level, small, fast map, and then fallback to a " +
        "2nd-level, larger, slower map when 1st level is full or keys cannot be found. " +
        "When disabled, records go directly to the 2nd level.")
      .version("2.3.0")
      .booleanConf
      .createWithDefault(true)

  val ENABLE_TWOLEVEL_AGG_MAP_PARTIAL_ONLY =
    buildConf("spark.sql.codegen.aggregate.map.twolevel.partialOnly")
      .internal()
      .doc("Enable two-level aggregate hash map for partial aggregate only, " +
        "because final aggregate might get more distinct keys compared to partial aggregate. " +
        "Overhead of looking up 1st-level map might dominate when having a lot of distinct keys.")
      .version("3.2.1")
      .booleanConf
      .createWithDefault(true)

  val ENABLE_VECTORIZED_HASH_MAP =
    buildConf("spark.sql.codegen.aggregate.map.vectorized.enable")
      .internal()
      .doc("Enable vectorized aggregate hash map. This is for testing/benchmarking only.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(false)

  val CODEGEN_SPLIT_AGGREGATE_FUNC =
    buildConf("spark.sql.codegen.aggregate.splitAggregateFunc.enabled")
      .internal()
      .doc("When true, the code generator would split aggregate code into individual methods " +
        "instead of a single big method. This can be used to avoid oversized function that " +
        "can miss the opportunity of JIT optimization.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(true)

  val ENABLE_SORT_AGGREGATE_CODEGEN =
    buildConf("spark.sql.codegen.aggregate.sortAggregate.enabled")
      .internal()
      .doc("When true, enable code-gen for sort aggregate.")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(true)

  val ENABLE_SORT_AGGREGATE_CODEGEN_WITH_KEYS =
    buildConf("spark.sql.codegen.aggregate.sortAggregate.withKeys.enabled")
      .internal()
      .doc("When true, enable code-gen for sort aggregate with grouping keys. Takes effect only " +
        s"when ${ENABLE_SORT_AGGREGATE_CODEGEN.key} is enabled.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val ENABLE_FULL_OUTER_SHUFFLED_HASH_JOIN_CODEGEN =
    buildConf("spark.sql.codegen.join.fullOuterShuffledHashJoin.enabled")
      .internal()
      .doc("When true, enable code-gen for FULL OUTER shuffled hash join.")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(true)

  val ENABLE_BUILD_SIDE_OUTER_SHUFFLED_HASH_JOIN_CODEGEN =
    buildConf("spark.sql.codegen.join.buildSideOuterShuffledHashJoin.enabled")
      .internal()
      .doc("When true, enable code-gen for an OUTER shuffled hash join where outer side" +
        " is the build side.")
      .version("3.5.0")
      .booleanConf
      .createWithDefault(true)

  val ENABLE_FULL_OUTER_SORT_MERGE_JOIN_CODEGEN =
    buildConf("spark.sql.codegen.join.fullOuterSortMergeJoin.enabled")
      .internal()
      .doc("When true, enable code-gen for FULL OUTER sort merge join.")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(true)

  val ENABLE_EXISTENCE_SORT_MERGE_JOIN_CODEGEN =
    buildConf("spark.sql.codegen.join.existenceSortMergeJoin.enabled")
      .internal()
      .doc("When true, enable code-gen for Existence sort merge join.")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(true)

  val ENABLE_SORT_MERGE_AS_OF_JOIN_CODEGEN =
    buildConf("spark.sql.codegen.join.sortMergeAsOfJoin.enabled")
      .internal()
      .doc("When true, enable code-gen for backward and forward sort-merge AS-OF join.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val ENABLE_BIN_BY_CODEGEN =
    buildConf("spark.sql.codegen.binBy.enabled")
      .internal()
      .doc("When true, enable code-gen for the BIN BY relation operator.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val ENABLE_UNNEST_CODEGEN =
    buildConf("spark.sql.codegen.unnest.enabled")
      .internal()
      .doc("When true, UNNEST can run in whole-stage code generation " +
        s"(${WHOLESTAGE_CODEGEN_ENABLED.key} must also be true). When false, it always runs " +
        "interpreted. Both build the rows lazily, one at a time.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val ENABLE_GAP_FILL_CODEGEN =
    buildConf("spark.sql.codegen.gapFill.enabled")
      .internal()
      .doc("When true, the rows that GAP FILL adds can be made in whole-stage code generation " +
        s"(${WHOLESTAGE_CODEGEN_ENABLED.key} must also be true). When false, they are always " +
        "made interpreted. Both make the rows of one input row one at a time.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val MAX_NESTED_VIEW_DEPTH =
    buildConf("spark.sql.view.maxNestedViewDepth")
      .internal()
      .doc("The maximum depth of a view reference in a nested view. A nested view may reference " +
        "other nested views, the dependencies are organized in a directed acyclic graph (DAG). " +
        "However the DAG depth may become too large and cause unexpected behavior. This " +
        "configuration puts a limit on this: when the depth of a view exceeds this value during " +
        "analysis, we terminate the resolution to avoid potential errors.")
      .version("2.2.0")
      .intConf
      .checkValue(depth => depth > 0, "The maximum depth of a view reference in a nested view " +
        "must be positive.")
      .createWithDefault(100)

  val ALLOW_PARAMETERLESS_COUNT =
    buildConf("spark.sql.legacy.allowParameterlessCount")
      .internal()
      .doc("When true, the SQL function 'count' is allowed to take no parameters.")
      .version("3.1.1")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_ALLOW_UDF_PARAMETER_TO_SHADOW_PARAMETERLESS_FUNCTION =
    buildConf("spark.sql.legacy.allowUdfParameterToShadowParameterlessFunction")
      .internal()
      .doc("When true (legacy behavior), a SQL UDF parameter alias shadows a parameterless " +
        "built-in function (current_user, current_date, current_time, current_timestamp, " +
        "user, session_user, grouping__id) of the same name. When false (the default), the " +
        "parameterless built-in function takes precedence, matching the documented name " +
        "resolution rules.")
      .version("4.2.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_ALLOW_TEMP_FUNCTION_IN_PERSISTED_SQL_FUNCTION =
    buildConf("spark.sql.legacy.allowTempFunctionInPersistedSQLFunction")
      .internal()
      .doc("When true, CREATE FUNCTION for a persistent SQL function rejects only the temporary " +
        "function references that earlier versions detected, and accepts the others again, such " +
        "as a call to a temporary table function, a call through an IDENTIFIER clause, or a use " +
        "through another SQL function. Called from a session without the temporary function, " +
        "such a function fails or calls another function of the same name.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_V2_FUNCTIONS_IGNORE_ORDERING =
    buildConf("spark.sql.legacy.v2Functions.ignoreOrdering")
      .internal()
      .doc("When true, a scalar or aggregate function of a DataSource V2 function catalog " +
        "ignores WITHIN GROUP (ORDER BY ...), as before Spark 4.5. When false, such a call " +
        "fails with INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX, because these " +
        "functions cannot order their input; removing the clause gives the previous result. An " +
        "ORDER BY in the argument list, which earlier versions did not parse, always fails.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_IDENTIFIER_CLAUSE_IGNORE_WITHIN_GROUP =
    buildConf("spark.sql.legacy.identifierClause.ignoreWithinGroup")
      .internal()
      .doc("When true, IDENTIFIER(expr) followed only by WITHIN GROUP (ORDER BY ...) is read " +
        "as an identifier clause and the WITHIN GROUP clause is ignored, as before Spark 4.5. " +
        "When false, it is a call of a function named IDENTIFIER, which fails with " +
        "UNRESOLVED_ROUTINE, as with DISTINCT, FILTER, IGNORE NULLS, RESPECT NULLS or OVER; " +
        "removing the clause gives the previous result.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_PIVOT_KEEP_NULLS_OF_OTHER_PIVOT_VALUES =
    buildConf("spark.sql.legacy.pivot.keepNullsOfOtherPivotValues")
      .internal()
      .doc("When true, array_agg, collect_list and collect_set with RESPECT NULLS and " +
        "without an ordering, any_value without IGNORE NULLS, and user-defined and DataSource " +
        "V2 aggregate functions see a NULL for each row of another pivot value in a PIVOT " +
        "clause or Dataset.groupBy(...).pivot(...) that wraps the aggregate inputs in IF, as " +
        "before Spark 4.5. PIVOT does so when some aggregate returns a value that is not " +
        "numeric or boolean; when every aggregate returns a numeric or boolean value, PIVOT " +
        "first aggregates by pivot value and the setting has no effect. When false, they see " +
        "only the values of the rows of their pivot value.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val ALLOW_NON_EMPTY_LOCATION_IN_CTAS =
    buildConf("spark.sql.legacy.allowNonEmptyLocationInCTAS")
      .internal()
      .doc("When false, CTAS with LOCATION throws an analysis exception if the " +
        "location is not empty.")
      .version("3.2.0")
      .booleanConf
      .createWithDefault(false)

  val ALLOW_STAR_WITH_SINGLE_TABLE_IDENTIFIER_IN_COUNT =
    buildConf("spark.sql.legacy.allowStarWithSingleTableIdentifierInCount")
      .internal()
      .doc("When true, the SQL function 'count' is allowed to take single 'tblName.*' as parameter")
      .version("3.2")
      .booleanConf
      .createWithDefault(false)

  val ALLOW_ZERO_INDEX_IN_FORMAT_STRING =
    buildConf("spark.sql.legacy.allowZeroIndexInFormatString")
      .internal()
      .doc("When false, the `strfmt` in `format_string(strfmt, obj, ...)` and " +
        "`printf(strfmt, obj, ...)` will no longer support to use \"0$\" to specify the first " +
        "argument, the first argument should always reference by \"1$\" when use argument index " +
        "to indicating the position of the argument in the argument list. " +
        "This config will be removed in the future releases.")
      .version("3.3")
      .booleanConf
      .createWithDefault(false)

  val USE_CURRENT_SQL_CONFIGS_FOR_VIEW =
    buildConf("spark.sql.legacy.useCurrentConfigsForView")
      .internal()
      .doc("When true, SQL Configs of the current active SparkSession instead of the captured " +
        "ones will be applied during the parsing and analysis phases of the view resolution.")
      .version("3.1.0")
      .booleanConf
      .createWithDefault(false)

  val USE_CURRENT_SQL_CONFIGS_FOR_GENERATED_COLUMN =
    buildConf("spark.sql.legacy.useCurrentConfigsForGeneratedColumn")
      .internal()
      .doc("When true, a write parses and analyzes the SQL text of a generation expression of a " +
        "Data Source V2 table under the SQL configs of the current active SparkSession, and " +
        "CREATE TABLE and REPLACE TABLE do not reject a text that the session reads differently.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val FREEZE_CURRENT_VALUES_IN_CHECK_CONSTRAINT =
    buildConf("spark.sql.legacy.freezeCurrentValuesInCheckConstraint")
      .internal()
      .doc("When true, ALTER TABLE ... ADD CONSTRAINT ... CHECK on a Data Source V2 table stores " +
        "the predicate of a condition that reads the current time, date, catalog, user and the " +
        "like, if Spark can build one, with their values at the time of the ALTER TABLE, as " +
        "before, so that a write that can read the predicate back compares with those values.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val USE_CURRENT_SQL_CONFIGS_FOR_CHECK_CONSTRAINT =
    buildConf("spark.sql.legacy.useCurrentConfigsForCheckConstraint")
      .internal()
      .doc("When true, a write parses and analyzes the SQL text of a CHECK constraint under the " +
        "SQL configs of the current active SparkSession, instead of the default values of the " +
        "configs that change how the text reads, and a DDL does not reject a condition that " +
        "reads differently under those default values.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val VIEW_SCHEMA_MODE_CHANGE_RECAPTURES_CONTEXT =
    buildConf("spark.sql.legacy.viewSchemaModeChange.recaptureContext")
      .internal()
      .doc("When true, ALTER VIEW ... WITH SCHEMA on a view in the session catalog replaces " +
        "the view's stored default catalog, namespace and SQL configs with the current " +
        "session's. When false, it keeps the stored ones. Views in other catalogs are not " +
        "affected.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val VIEW_SCHEMA_EVOLUTION_DROPS_COLUMN_LIST =
    buildConf("spark.sql.legacy.viewSchemaModeChange.dropColumnListOnEvolution")
      .internal()
      .doc("When true, ALTER VIEW ... WITH SCHEMA EVOLUTION stores EVOLUTION and drops the " +
        "stored query column names on every view, as in Spark 4.3 and earlier, so a view " +
        "defined with a column list is then read without it. When false, it stores TYPE " +
        "EVOLUTION for a view defined with a column list, as CREATE VIEW does.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val STORE_ANALYZED_PLAN_FOR_VIEW =
    buildConf("spark.sql.legacy.storeAnalyzedPlanForView")
      .internal()
      .doc("When true, analyzed plan instead of SQL text will be stored when creating " +
        "temporary view")
      .version("3.1.0")
      .booleanConf
      .createWithDefault(false)

  val ALLOW_TEMP_VIEW_CREATION_WITH_MULTIPLE_NAME_PARTS =
    buildConf("spark.sql.legacy.allowTempViewCreationWithMultipleNameparts")
      .internal()
      .doc("When true, temp view creation Dataset APIs will allow the view creation even if " +
        "the view name is multiple name parts. The extra name parts will be dropped " +
        "during the view creation")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(false)

  val ALLOW_AUTO_GENERATED_ALIAS_FOR_VEW =
    buildConf("spark.sql.legacy.allowAutoGeneratedAliasForView")
      .internal()
      .doc("When true, it's allowed to use a input query without explicit alias when creating " +
        "a permanent view.")
      .version("3.2.0")
      .booleanConf
      .createWithDefault(false)

  val STREAMING_FILE_COMMIT_PROTOCOL_CLASS =
    buildConf("spark.sql.streaming.commitProtocolClass")
      .version("2.1.0")
      .internal()
      .stringConf
      .createWithDefault("org.apache.spark.sql.execution.streaming.ManifestFileCommitProtocol")

  val STREAMING_MULTIPLE_WATERMARK_POLICY =
    buildConf("spark.sql.streaming.multipleWatermarkPolicy")
      .doc("Policy to calculate the global watermark value when there are multiple watermark " +
        "operators in a streaming query. The default value is 'min' which chooses " +
        "the minimum watermark reported across multiple operators. Other alternative value is " +
        "'max' which chooses the maximum across multiple operators. " +
        "Note: This configuration cannot be changed between query restarts from the same " +
        "checkpoint location.")
      .version("2.4.0")
      .stringConf
      .transform(_.toLowerCase(Locale.ROOT))
      .checkValue(
        str => Set("min", "max").contains(str),
        "Invalid value for 'spark.sql.streaming.multipleWatermarkPolicy'. " +
          "Valid values are 'min' and 'max'")
      .createWithDefault("min") // must be same as MultipleWatermarkPolicy.DEFAULT_POLICY_NAME

  val STREAMING_VALIDATE_EVENT_TIME_WATERMARK_COLUMN =
    buildConf("spark.sql.streaming.validateEventTimeWatermarkColumn")
      .doc("When true, check that eventTime in withWatermark is a top-level column.")
      .version("4.2.0")
      .booleanConf
      .createWithDefault(true)

  val STREAMING_WATERMARK_READ_WINDOW_END =
    buildConf("spark.sql.streaming.watermark.readWindowEnd")
      .internal()
      .doc("When true, a watermark on a window struct column tracks the end of the window, " +
        "and dropDuplicatesWithinWatermark keeps a key until the end of its window plus the " +
        "delay. When false, both read the struct as a timestamp, which gives a meaningless " +
        "time: a watermark on the struct stays near 1970, and a deduplication key on a window " +
        "of a watermarked timestamp column expires in the micro-batch that stores it. State " +
        "eviction and late-row predicates use the second field when false; " +
        "stream-stream join state format 4 keeps its old two-field row read. A new query " +
        "records the value in its checkpoint, and a restart keeps the recorded value. A " +
        "checkpoint written before Spark 4.4 does not record it and uses false, because its " +
        "stored deduplication expiries and state format 4 time indexes come from that read. " +
        "Setting this conf has no effect on a query restarted from a checkpoint; only a new " +
        "checkpoint takes the session value.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val OBJECT_AGG_SORT_BASED_FALLBACK_THRESHOLD =
    buildConf("spark.sql.objectHashAggregate.sortBased.fallbackThreshold")
      .internal()
      .doc("In the case of ObjectHashAggregateExec, when the size of the in-memory hash map " +
        "grows too large, we will fall back to sort-based aggregation. This option sets a row " +
        "count threshold for the size of the hash map.")
      .version("2.2.0")
      .intConf
      // We are trying to be conservative and use a relatively small default count threshold here
      // since the state object of some TypedImperativeAggregate function can be quite large (e.g.
      // percentile_approx).
      .createWithDefault(128)

  val OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD =
    buildConf("spark.sql.objectHashAggregate.sortBased.fallbackSizeThreshold")
      .internal()
      .doc("Threshold, in bytes, for the accounted size of the ObjectHashAggregateExec hash map, " +
        "whose aggregation buffers are JVM objects that the memory manager does not track. " +
        s"Complements the entry-count threshold ${OBJECT_AGG_SORT_BASED_FALLBACK_THRESHOLD.key}: " +
        "the operator falls back to the same sort-based aggregation when the entry-count " +
        "threshold is reached or, once the map holds at least two groups, when its accounted " +
        "size reaches this threshold. The threshold applies to the map's total accounted size, " +
        "however it splits between groups, so a task whose map one group dominates still falls " +
        "back on the first row of a second group, although sorting then frees little memory. " +
        "The accounted size is a lower bound, counted as rows are " +
        "aggregated: the grouping keys plus the values kept by collect_list and collect_set " +
        "buffers (in any aggregation mode) and the buffers' slots. Other aggregates' buffers " +
        "count 0, so an operator without collect_list or collect_set keeps only the entry-count " +
        "threshold. Values of every type count, apart from these, which count 0: booleans, " +
        "bytes and other boxed integral values (short, int, long and the types stored as them) " +
        "in the range the JVM caches and shares (-128 to 127, which -XX:AutoBoxCacheMax can " +
        "raise for ints), nulls, structs, arrays and maps built by expressions that are nested " +
        "16 or more levels deep, with everything they hold (a map takes two levels, and " +
        "collect_set's wrapper of a collated value one), and the unused capacity of the " +
        "buffers; a struct, array or map in the unsafe row format, such as one read from an " +
        "input column or merged from a partial buffer, counts in full at any depth. In Partial " +
        "or Complete mode, the binary, " +
        "numeric, decimal, date, timestamp, time, interval, variant and nanosecond timestamp " +
        "values that collect_list or collect_set keeps also count 0 unless every part of the " +
        "input expression that can produce them reads them from the input, which makes them new " +
        "for each row: an input column, a field of one, a cast of one between numeric, string, " +
        "binary, boolean, date and timestamp types, or struct(...), array(...) or map(...) of " +
        "those. With any other part (a literal, a user-defined function, array_repeat, " +
        "arithmetic or any other function), which can return one object for many rows or array " +
        "slots, they count 0. A value the accounting fails to size counts 0, as does every " +
        "later value of its aggregate in the task and, in a collect_list merge, the whole " +
        "partial buffer that holds it; the query is unaffected. Strings, " +
        "geometry and geography values (other than those such deeply nested structs, arrays " +
        "and maps hold), the binary, double and float values that collect_set " +
        "keeps directly (it copies them or boxes their bits), the grouping keys and, in Final " +
        "or PartialMerge mode, the values merged from partial buffers count whatever the input " +
        "expression is; the exceptions above still apply to them, so a double or float whose " +
        "bits fall in the range the JVM caches (such as 0.0), a merged boxed value in that " +
        "range, a null, and a value after a sizing failure count 0. The " +
        "accounted size uses no clock and no sampling: it follows the rows in the order the " +
        "task reads them, the running JVM's object layout (pointer and header sizes) and, for a " +
        "Final or PartialMerge collect_set, the order its partial buffers arrive in, which " +
        "after a shuffle can differ between attempts of a task. While accounting, collect_set " +
        "merges a partial buffer into a group's non-empty buffer value by value, so that it " +
        "counts only the values it adds, computing each value's hash again: this can slow " +
        "Final or PartialMerge merges of a few large partial buffers per group, while merges of " +
        "many small ones can get faster. The accounted size excludes transient copies, so " +
        "leave headroom: a merged partial buffer while it is deserialized, the serialized " +
        "copy of the largest buffer when the fallback writes the map out, and the unused part " +
        "of the last JVM heap region of a very large array. Query results don't depend on the " +
        "threshold, apart from what order-sensitive aggregates already leave unspecified (the " +
        "element order of collect_list and collect_set, first and last, floating-point " +
        "rounding). A non-positive value (the default -1) disables the size threshold.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .bytesConf(ByteUnit.BYTE)
      .createWithDefault(-1)

  val USE_OBJECT_HASH_AGG = buildConf("spark.sql.execution.useObjectHashAggregateExec")
    .internal()
    .doc("Decides if we use ObjectHashAggregateExec when possible.")
    .version("2.2.0")
    .booleanConf
    .createWithDefault(true)

  val USE_HASH_AGG = buildConf("spark.sql.execution.useHashAggregateExec")
    .internal()
    .doc("Decides if we use HashAggregateExec when possible, the rule takes precedence " +
      s"over ${USE_OBJECT_HASH_AGG.key}.")
    .version("4.3.0")
    .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
    .booleanConf
    .createWithDefault(true)

  val BYPASS_PARTIAL_AGGREGATION = buildConf("spark.sql.execution.bypassPartialAggregation")
    .doc("When true, skips the pre-shuffle partial aggregation and runs a single Complete-mode " +
      "aggregation after the shuffle. Bypassing partial aggregation can improve performance " +
      "when group cardinality is high and the pre-shuffle reduction ratio is low. " +
      "When false (default), uses a two-phase Partial+Final aggregation across a shuffle. " +
      "This setting has no effect on queries containing DISTINCT aggregate functions, where " +
      "the partial aggregation phases are required for correctness and are always applied.")
    .version("4.3.0")
    .withBindingPolicy(ConfigBindingPolicy.SESSION)
    .booleanConf
    .createWithDefault(false)

  val ADAPTIVE_PARTIAL_AGGREGATION_ENABLED =
    buildConf("spark.sql.execution.aggregate.adaptivePartialAggregation.enabled")
      .doc("When true, hash aggregation adaptively bypasses the pre-shuffle partial aggregation " +
        "at runtime when it observes that the partial aggregation is not reducing the number of " +
        "rows enough to be worthwhile. Once bypassed, the remaining input rows are passed " +
        "through as single-row partial aggregation buffers for the final aggregation to merge, " +
        "which avoids the cost of maintaining and spilling a large aggregation map with little " +
        "reduction benefit. Disabled by default. This applies only to hash aggregation with " +
        "grouping keys.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val ADAPTIVE_PARTIAL_AGGREGATION_MIN_ROWS =
    buildConf("spark.sql.execution.aggregate.adaptivePartialAggregation.minRows")
      .doc("The number of rows between periodic compaction-ratio evaluations by adaptive partial " +
        s"aggregation (see '${ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key}'). The ratio is also " +
        "evaluated when the aggregation map is about to spill, but only once the current map " +
        "has processed at least this many rows, and over the rows since the periodic " +
        "evaluation before last, so this also sets how many recent rows that evaluation " +
        "measures: at least this many and fewer than twice that, or the whole map epoch when " +
        "the map fills before its second periodic evaluation. Setting this to 0 disables the " +
        "periodic evaluation, leaving only the evaluation when the map is about to spill, " +
        "which then measures all rows and keys of the current map epoch.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .longConf
      .checkValue(_ >= 0, "The minimum row count must not be negative.")
      .createWithDefault(100000)

  val ADAPTIVE_PARTIAL_AGGREGATION_MIN_COMPACTION =
    buildConf("spark.sql.execution.aggregate.adaptivePartialAggregation.minCompaction")
      .doc("The minimum compaction ratio required to keep the pre-shuffle partial aggregation " +
        s"(see '${ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key}'). The compaction ratio is the " +
        "number of processed rows divided by the number of keys held in the aggregation maps, " +
        "so a ratio of 10 means the partial aggregation collapses ten rows into one. When the " +
        "periodic evaluation finds the ratio below this value, the partial aggregation is " +
        "bypassed for the rest of the input. A larger value bypasses more aggressively. The " +
        "evaluation when the map is about to spill demands at least this value too, see " +
        "'spark.sql.execution.aggregate.adaptivePartialAggregation.minCompactionToSpill'.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .doubleConf
      .checkValue(v => v >= 1.0 && v.isFinite,
        "The minimum compaction ratio must be a finite value of at least 1.0.")
      .createWithDefault(1.05)

  val ADAPTIVE_PARTIAL_AGGREGATION_MIN_COMPACTION_TO_SPILL =
    buildConf("spark.sql.execution.aggregate.adaptivePartialAggregation.minCompactionToSpill")
      .doc("The minimum compaction ratio required to keep the pre-shuffle partial aggregation " +
        "when its map is about to spill (see " +
        s"'${ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key}'). Keeping the aggregation then means " +
        "aggregating the rest of the input through spills, which pays off only if that input " +
        "keeps repeating keys, so this evaluation measures the recent rows: those processed " +
        "since the periodic evaluation before last, against the keys they added, or the whole " +
        "map epoch before the map's second periodic evaluation. When keys repeat across the " +
        "input, that ratio climbs as the map fills; with keys spread evenly over the task it " +
        "reflects how much of the task's distinct keys the map holds rather than how often " +
        "each key repeats, so at the default the aggregation is kept only when the map holds " +
        "about half of them or more. When the ratio is below the larger of this value and " +
        s"'${ADAPTIVE_PARTIAL_AGGREGATION_MIN_COMPACTION.key}', the map is not spilled and the " +
        "rest of the input is passed through. Like the periodic evaluation, it only runs once " +
        "the current map has processed " +
        s"'${ADAPTIVE_PARTIAL_AGGREGATION_MIN_ROWS.key}' rows.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .doubleConf
      .checkValue(v => v >= 1.0 && v.isFinite,
        "The minimum compaction ratio must be a finite value of at least 1.0.")
      .createWithDefault(2.0)

  val JSON_GENERATOR_IGNORE_NULL_FIELDS =
    buildConf("spark.sql.jsonGenerator.ignoreNullFields")
      .doc("Whether to ignore null fields when generating JSON objects in JSON data source and " +
        "JSON functions such as to_json. " +
        "If false, it generates null for null fields in JSON objects.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(true)

  val LEGACY_JSON_BINARY_MAP_KEY_TO_STRING =
    buildConf("spark.sql.legacy.json.binaryMapKeyToString.enabled")
      .internal()
      .doc("When true, JSON writers name BINARY map keys with the JVM identity of the byte " +
        "array instead of base64. This restores the previous short representation for " +
        "workloads affected by larger JSON output and memory usage, but does not preserve " +
        "the key contents. BINARY values are still written in base64.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val JSON_EXPRESSION_OPTIMIZATION =
    buildConf("spark.sql.optimizer.enableJsonExpressionOptimization")
      .doc("Whether to optimize JSON expressions in SQL optimizer. It includes pruning " +
        "unnecessary columns from from_json, simplifying from_json + to_json, to_json + " +
        "named_struct(from_json.col1, from_json.col2, ....).")
      .version("3.1.0")
      .booleanConf
      .createWithDefault(true)

  val GET_JSON_OBJECT_SHARED_PARSING_ENABLED =
    buildConf("spark.sql.optimizer.getJsonObjectSharedParsing.enabled")
      .internal()
      .doc(s"When true and '${JSON_EXPRESSION_OPTIMIZATION.key}' is also true, the optimizer " +
        "replaces repeated simple named and array-index get_json_object paths over the same " +
        "input with one shared parse, including mutually exclusive object/array coalesce " +
        "branches.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val CSV_EXPRESSION_OPTIMIZATION =
    buildConf("spark.sql.optimizer.enableCsvExpressionOptimization")
      .doc("Whether to optimize CSV expressions in SQL optimizer. It includes pruning " +
        "unnecessary columns from from_csv.")
      .version("3.2.0")
      .booleanConf
      .createWithDefault(true)

  val COLLAPSE_PROJECT_ALWAYS_INLINE = buildConf("spark.sql.optimizer.collapseProjectAlwaysInline")
    .doc("Whether to always collapse two adjacent projections and inline expressions even if " +
      "it causes extra duplication.")
    .version("3.3.0")
    .booleanConf
    .createWithDefault(false)

  val AVOID_COLLAPSE_UDF_WITH_EXPENSIVE_EXPR =
    buildConf("spark.sql.optimizer.avoidCollapseUDFWithExpensiveExpr")
      .doc("Whether to avoid collapsing projections that would duplicate expensive expressions " +
        "in UDFs.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val FILE_SINK_LOG_DELETION = buildConf("spark.sql.streaming.fileSink.log.deletion")
    .internal()
    .doc("Whether to delete the expired log files in file stream sink.")
    .version("2.0.0")
    .booleanConf
    .createWithDefault(true)

  val FILE_SINK_LOG_COMPACT_INTERVAL =
    buildConf("spark.sql.streaming.fileSink.log.compactInterval")
      .internal()
      .doc("Number of log files after which all the previous files " +
        "are compacted into the next log file.")
      .version("2.0.0")
      .intConf
      .createWithDefault(10)

  val FILE_SINK_LOG_CLEANUP_DELAY =
    buildConf("spark.sql.streaming.fileSink.log.cleanupDelay")
      .internal()
      .doc("How long that a file is guaranteed to be visible for all readers.")
      .version("2.0.0")
      .timeConf(TimeUnit.MILLISECONDS)
      .createWithDefault(TimeUnit.MINUTES.toMillis(10)) // 10 minutes

  val FILE_SOURCE_LOG_DELETION = buildConf("spark.sql.streaming.fileSource.log.deletion")
    .internal()
    .doc("Whether to delete the expired log files in file stream source.")
    .version("2.0.1")
    .booleanConf
    .createWithDefault(true)

  val FILE_SOURCE_LOG_COMPACT_INTERVAL =
    buildConf("spark.sql.streaming.fileSource.log.compactInterval")
      .internal()
      .doc("Number of log files after which all the previous files " +
        "are compacted into the next log file.")
      .version("2.0.1")
      .intConf
      .createWithDefault(10)

  val FILE_SOURCE_LOG_CLEANUP_DELAY =
    buildConf("spark.sql.streaming.fileSource.log.cleanupDelay")
      .internal()
      .doc("How long in milliseconds a file is guaranteed to be visible for all readers.")
      .version("2.0.1")
      .timeConf(TimeUnit.MILLISECONDS)
      .createWithDefault(TimeUnit.MINUTES.toMillis(10)) // 10 minutes

  val FILE_SOURCE_SCHEMA_FORCE_NULLABLE =
    buildConf("spark.sql.streaming.fileSource.schema.forceNullable")
      .internal()
      .doc("When true, force the schema of streaming file source to be nullable (including all " +
        "the fields). Otherwise, the schema might not be compatible with actual data, which " +
        "leads to corruptions.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(true)

  val FILE_SOURCE_CLEANER_NUM_THREADS =
    buildConf("spark.sql.streaming.fileSource.cleaner.numThreads")
      .doc("Number of threads used in the file source completed file cleaner.")
      .version("3.0.0")
      .intConf
      .createWithDefault(1)

  val STREAMING_SCHEMA_INFERENCE =
    buildConf("spark.sql.streaming.schemaInference")
      .internal()
      .doc("Whether file-based streaming sources will infer its own schema")
      .version("2.0.0")
      .booleanConf
      .createWithDefault(false)

  val STREAMING_POLLING_DELAY =
    buildConf("spark.sql.streaming.pollingDelay")
      .internal()
      .doc("How long to delay polling new data when no data is available")
      .version("2.0.0")
      .timeConf(TimeUnit.MILLISECONDS)
      .createWithDefault(10L)

  val STREAMING_STOP_TIMEOUT =
    buildConf("spark.sql.streaming.stopTimeout")
      .doc("How long to wait in milliseconds for the streaming execution thread to stop when " +
        "calling the streaming query's stop() method. 0 or negative values wait indefinitely.")
      .version("3.0.0")
      .timeConf(TimeUnit.MILLISECONDS)
      .createWithDefaultString("0")

  val STREAMING_NO_DATA_PROGRESS_EVENT_INTERVAL =
    buildConf("spark.sql.streaming.noDataProgressEventInterval")
      .internal()
      .doc("How long to wait before providing query idle event when there is no data")
      .version("2.1.1")
      .timeConf(TimeUnit.MILLISECONDS)
      .createWithDefault(10000L)

  val STREAMING_NO_DATA_MICRO_BATCHES_ENABLED =
    buildConf("spark.sql.streaming.noDataMicroBatches.enabled")
      .doc(
        "Whether streaming micro-batch engine will execute batches without data " +
          "for eager state management for stateful streaming queries.")
      .version("2.4.1")
      .booleanConf
      .createWithDefault(true)

  val STREAMING_METRICS_ENABLED =
    buildConf("spark.sql.streaming.metricsEnabled")
      .doc("Whether Dropwizard/Codahale metrics will be reported for active streaming queries.")
      .version("2.0.2")
      .booleanConf
      .createWithDefault(false)

  val STREAMING_PROGRESS_RETENTION =
    buildConf("spark.sql.streaming.numRecentProgressUpdates")
      .doc("The number of progress updates to retain for a streaming query")
      .version("2.1.1")
      .intConf
      .createWithDefault(100)

  val STREAMING_CHECKPOINT_FILE_MANAGER_CLASS =
    buildConf("spark.sql.streaming.checkpointFileManagerClass")
      .internal()
      .doc("The class used to write checkpoint files atomically. This class must be a subclass " +
        "of the interface CheckpointFileManager.")
      .version("2.4.0")
      .stringConf

  val STREAMING_CHECKPOINT_ESCAPED_PATH_CHECK_ENABLED =
    buildConf("spark.sql.streaming.checkpoint.escapedPathCheck.enabled")
      .internal()
      .doc("Whether to detect a streaming query may pick up an incorrect checkpoint path due " +
        "to SPARK-26824.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(true)

  val STREAMING_CHECKPOINT_FILE_CHECKSUM_ENABLED =
    buildConf("spark.sql.streaming.checkpoint.fileChecksum.enabled")
      .internal()
      .doc("When true, checksum would be generated and verified for checkpoint files. " +
        "This is used to detect file corruption. This is only enabled when " +
        "STATE_STORE_CHECKPOINT_FORMAT_VERSION >= 2")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  val STREAMING_CHECKPOINT_FILE_CHECKSUM_SKIP_CREATION_IF_FILE_MISSING_CHECKSUM =
    buildConf("spark.sql.streaming.checkpoint.fileChecksum.skipCreationIfFileMissingChecksum")
      .internal()
      .doc("When true, if a microbatch is retried, if a file already exists but its checksum " +
        "file does not exist, the file checksum will not be created. This is useful for " +
        "compatibility with files created before file checksums were enabled.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  val STATE_STORE_FILE_CHECKSUM_THREAD_POOL_SIZE =
    buildConf("spark.sql.streaming.stateStore.fileChecksumThreadPoolSize")
      .internal()
      .doc("Number of threads used to read/write files and their corresponding checksum files " +
        "concurrently. Set to 0 to disable the thread pool and run operations sequentially on " +
        "the calling thread. WARNING: Reducing below the default value of 4 may have " +
        "performance impact.")
      .version("4.2.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .intConf
      .checkValue(x => x >= 0, "Must be a non-negative integer (0 to disable thread pool)")
      .createWithDefault(4)

  val PARALLEL_FILE_LISTING_IN_STATS_COMPUTATION =
    buildConf("spark.sql.statistics.parallelFileListingInStatsComputation.enabled")
      .internal()
      .doc("When true, SQL commands use parallel file listing, " +
        "as opposed to single thread listing. " +
        "This usually speeds up commands that need to list many directories.")
      .version("2.4.1")
      .booleanConf
      .createWithDefault(true)

  val DEFAULT_SIZE_IN_BYTES = buildConf("spark.sql.defaultSizeInBytes")
    .internal()
    .doc("The default table size used in query planning. By default, it is set to Long.MaxValue " +
      s"which is larger than `${AUTO_BROADCASTJOIN_THRESHOLD.key}` to be more conservative. " +
      "That is to say by default the optimizer will not choose to broadcast a table unless it " +
      "knows for sure its size is small enough.")
    .version("1.1.0")
    .bytesConf(ByteUnit.BYTE)
    .createWithDefault(Long.MaxValue)

  val ENABLE_FALL_BACK_TO_HDFS_FOR_STATS = buildConf("spark.sql.statistics.fallBackToHdfs")
    .doc("When true, it will fall back to HDFS if the table statistics are not available from " +
      "table metadata. This is useful in determining if a table is small enough to use " +
      "broadcast joins. This flag is effective only for non-partitioned Hive tables. " +
      "For non-partitioned data source tables, it will be automatically recalculated if table " +
      "statistics are not available. For partitioned data source and partitioned Hive tables, " +
      s"It is '${DEFAULT_SIZE_IN_BYTES.key}' if table statistics are not available.")
    .version("2.0.0")
    .booleanConf
    .createWithDefault(false)

  val NDV_MAX_ERROR =
    buildConf("spark.sql.statistics.ndv.maxError")
      .internal()
      .doc("The maximum relative standard deviation allowed in HyperLogLog++ algorithm " +
        "when generating column level statistics.")
      .version("2.1.1")
      .doubleConf
      .createWithDefault(0.05)

  val HISTOGRAM_ENABLED =
    buildConf("spark.sql.statistics.histogram.enabled")
      .doc("Generates histograms when computing column statistics if enabled. Histograms can " +
        "provide better estimation accuracy. Currently, Spark only supports equi-height " +
        "histogram. Note that collecting histograms takes extra cost. For example, collecting " +
        "column statistics usually takes only one table scan, but generating equi-height " +
        "histogram will cause an extra table scan.")
      .version("2.3.0")
      .booleanConf
      .createWithDefault(false)

  val HISTOGRAM_NUM_BINS =
    buildConf("spark.sql.statistics.histogram.numBins")
      .internal()
      .doc("The number of bins when generating histograms.")
      .version("2.3.0")
      .intConf
      .checkValue(num => num > 1, "The number of bins must be greater than 1.")
      .createWithDefault(254)

  val PERCENTILE_ACCURACY =
    buildConf("spark.sql.statistics.percentile.accuracy")
      .internal()
      .doc("Accuracy of percentile approximation when generating equi-height histograms. " +
        "Larger value means better accuracy. The relative error can be deduced by " +
        "1.0 / PERCENTILE_ACCURACY.")
      .version("2.3.0")
      .intConf
      .createWithDefault(10000)

  val AUTO_SIZE_UPDATE_ENABLED =
    buildConf("spark.sql.statistics.size.autoUpdate.enabled")
      .doc("Enables automatic update for table size once table's data is changed. Note that if " +
        "the total number of files of the table is very large, this can be expensive and slow " +
        "down data change commands.")
      .version("2.3.0")
      .booleanConf
      .createWithDefault(false)

  val UPDATE_PART_STATS_IN_ANALYZE_TABLE_ENABLED =
    buildConf("spark.sql.statistics.updatePartitionStatsInAnalyzeTable.enabled")
      .doc("When this config is enabled, Spark will also update partition statistics in analyze " +
        "table command (i.e., ANALYZE TABLE .. COMPUTE STATISTICS [NOSCAN]). Note the command " +
        "will also become more expensive. When this config is disabled, Spark will only " +
        "update table level statistics.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val CBO_ENABLED =
    buildConf("spark.sql.cbo.enabled")
      .doc("Enables CBO for estimation of plan statistics when set true.")
      .version("2.2.0")
      .booleanConf
      .createWithDefault(false)

  val PLAN_STATS_ENABLED =
    buildConf("spark.sql.cbo.planStats.enabled")
      .doc("When true, the logical plan will fetch row counts and column statistics from catalog.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(false)

  val JOIN_REORDER_ENABLED =
    buildConf("spark.sql.cbo.joinReorder.enabled")
      .doc("Enables join reorder in CBO.")
      .version("2.2.0")
      .booleanConf
      .createWithDefault(false)

  val JOIN_REORDER_DP_THRESHOLD =
    buildConf("spark.sql.cbo.joinReorder.dp.threshold")
      .doc("The maximum number of joined nodes allowed in the dynamic programming algorithm.")
      .version("2.2.0")
      .intConf
      .checkValue(number => number > 0, "The maximum number must be a positive integer.")
      .createWithDefault(12)

  val JOIN_REORDER_CARD_WEIGHT =
    buildConf("spark.sql.cbo.joinReorder.card.weight")
      .internal()
      .doc("The weight of the ratio of cardinalities (number of rows) " +
        "in the cost comparison function. The ratio of sizes in bytes has weight " +
        "1 - this value. The weighted geometric mean of these ratios is used to decide " +
        "which of the candidate plans will be chosen by the CBO.")
      .version("2.2.0")
      .doubleConf
      .checkValue(weight => weight >= 0 && weight <= 1, "The weight value must be in [0, 1].")
      .createWithDefault(0.7)

  val JOIN_REORDER_DP_STAR_FILTER =
    buildConf("spark.sql.cbo.joinReorder.dp.star.filter")
      .doc("Applies star-join filter heuristics to cost based join enumeration.")
      .version("2.2.0")
      .booleanConf
      .createWithDefault(false)

  val STARSCHEMA_DETECTION = buildConf("spark.sql.cbo.starSchemaDetection")
    .doc("When true, it enables join reordering based on star schema detection. ")
    .version("2.2.0")
    .booleanConf
    .createWithDefault(false)

  val STARSCHEMA_FACT_TABLE_RATIO = buildConf("spark.sql.cbo.starJoinFTRatio")
    .internal()
    .doc("Specifies the upper limit of the ratio between the largest fact tables" +
      " for a star join to be considered. ")
    .version("2.2.0")
    .doubleConf
    .createWithDefault(0.9)

  private def isValidTimezone(zone: String): Boolean = {
    Try { DateTimeUtils.getZoneId(zone) }.isSuccess
  }

  val SESSION_LOCAL_TIMEZONE = buildConf(SqlApiConfHelper.SESSION_LOCAL_TIMEZONE_KEY)
    .doc("The ID of session local timezone in the format of either region-based zone IDs or " +
      "zone offsets. Region IDs must have the form 'area/city', such as 'America/Los_Angeles'. " +
      "Zone offsets must be in the format '(+|-)HH', '(+|-)HH:mm' or '(+|-)HH:mm:ss', e.g '-08', " +
      "'+01:00' or '-13:33:33'. Also 'UTC' and 'Z' are supported as aliases of '+00:00'. Other " +
      "short names are not recommended to use because they can be ambiguous.")
    .version("2.2.0")
    .stringConf
    .checkValue(isValidTimezone, errorClass = "TIME_ZONE", parameters = tz => Map.empty)
    .createWithDefaultFunction(() => TimeZone.getDefault.getID)

  val WINDOW_EXEC_BUFFER_IN_MEMORY_THRESHOLD =
    buildConf("spark.sql.windowExec.buffer.in.memory.threshold")
      .internal()
      .doc("Threshold for number of rows guaranteed to be held in memory by the window operator")
      .version("2.2.1")
      .intConf
      .createWithDefault(4096)

  val WINDOW_EXEC_BUFFER_SPILL_THRESHOLD =
    buildConf("spark.sql.windowExec.buffer.spill.threshold")
      .internal()
      .doc("Threshold for number of rows to be spilled by window operator")
      .version("2.2.0")
      .intConf
      .createWithDefault(SHUFFLE_SPILL_NUM_ELEMENTS_FORCE_SPILL_THRESHOLD.defaultValue.get)

  val WINDOW_EXEC_BUFFER_SIZE_SPILL_THRESHOLD =
    buildConf("spark.sql.windowExec.buffer.spill.size.threshold")
      .internal()
      .doc("Threshold for size of rows to be spilled by window operator")
      .version("4.1.0")
      .fallbackConf(SHUFFLE_SPILL_MAX_SIZE_FORCE_SPILL_THRESHOLD)

  val WINDOW_GROUP_LIMIT_THRESHOLD =
    buildConf("spark.sql.optimizer.windowGroupLimitThreshold")
      .internal()
      .doc("Threshold for triggering `InsertWindowGroupLimit`. " +
        "0 means the output results is empty. -1 means disabling the optimization.")
      .version("3.5.0")
      .intConf
      .checkValue(_ >= -1,
        "The threshold of window group limit must be -1, 0 or positive integer.")
      .createWithDefault(1000)

  val COLLAPSE_WINDOW_WITH_EMPTY_ORDER_SPEC_IN_CHILD =
    buildConf("spark.sql.optimizer.collapseWindowWithEmptyOrderSpecInChild")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .doc("When true, the optimizer collapses two adjacent windows with the same partition " +
        "spec into one when the window with the empty order spec is the child (inner) window. " +
        "This saves a WindowExec pass but can disable the WindowGroupLimit and the LocalLimit " +
        "push-down optimizations for top-k queries.")
      .version("4.4.0")
      .booleanConf
      .createWithDefault(false)

  val WINDOW_MONOTONIC_DEQUE_ENABLED =
    buildConf("spark.sql.window.monotonicDeque.enabled")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .doc("Use O(N) monotonic deque for sliding window MIN/MAX. Applies only when the " +
        "moving frame contains exclusively Min/Max aggregates with no FILTER clauses. " +
        "It replaces the O(N * W) naive loop and O(N log W) segment tree with an " +
        "optimized ring-buffer deque.")
      .version("4.4.0")
      .booleanConf
      .createWithDefault(false)

  val WINDOW_SEGMENT_TREE_ENABLED =
    buildConf("spark.sql.window.segmentTree.enabled")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .doc("Use block-chunked segment tree for moving aggregate window frames " +
        "whose functions are all DeclarativeAggregate without FILTER/DISTINCT.")
      .version("4.2.0")
      .booleanConf
      .createWithDefault(false)

  val WINDOW_SEGMENT_TREE_MIN_PARTITION_ROWS =
    buildConf("spark.sql.window.segmentTree.minPartitionRows")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .doc("Minimum partition row count to activate the segment-tree moving frame. " +
        "Partitions smaller than this fall back to the default sliding implementation.")
      .version("4.2.0")
      .internal()
      .intConf
      .checkValue(_ > 0, "minPartitionRows must be > 0")
      .createWithDefault(64)

  val WINDOW_SEGMENT_TREE_BLOCK_SIZE =
    buildConf("spark.sql.window.segmentTree.blockSize")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .doc("Block size, in rows, for the block-chunked segment tree used by moving " +
        "window frames. Each leaf of the tree aggregates this many consecutive rows. " +
        "Smaller values reduce per-partition memory and speed up tree build for small " +
        "partitions, but make the tree deeper and increase query cost for wide frames. " +
        "Larger values amortize build cost and shrink the tree but increase the per-block " +
        "prefix/suffix scan cost within a block. The default is tuned for partitions on " +
        "the order of tens of thousands to millions of rows.")
      .version("4.2.0")
      .intConf
      .checkValue(_ >= 16, "blockSize must be >= 16")
      .createWithDefault(65536)

  val WINDOW_SEGMENT_TREE_FANOUT =
    buildConf("spark.sql.window.segmentTree.fanout")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .doc("Fanout of internal nodes for the block-chunked segment tree.")
      .version("4.2.0")
      .internal()
      .intConf
      .checkValue(_ >= 2, "fanout must be >= 2")
      .createWithDefault(16)

  val SESSION_WINDOW_BUFFER_IN_MEMORY_THRESHOLD =
    buildConf("spark.sql.sessionWindow.buffer.in.memory.threshold")
      .internal()
      .doc("Threshold for number of windows guaranteed to be held in memory by the " +
        "session window operator. Note that the buffer is used only for the query Spark " +
        "cannot apply aggregations on determining session window.")
      .version("3.2.0")
      .intConf
      .createWithDefault(4096)

  val SESSION_WINDOW_BUFFER_SPILL_SIZE_THRESHOLD =
    buildConf("spark.sql.sessionWindow.buffer.spill.size.threshold")
      .internal()
      .doc("Threshold for size of rows to be spilled by window operator. Note that " +
        "the buffer is used only for the query Spark cannot apply aggregations on determining " +
        "session window.")
      .version("4.1.0")
      .fallbackConf(SHUFFLE_SPILL_MAX_SIZE_FORCE_SPILL_THRESHOLD)

  val SESSION_WINDOW_BUFFER_SPILL_THRESHOLD =
    buildConf("spark.sql.sessionWindow.buffer.spill.threshold")
      .internal()
      .doc("Threshold for number of rows to be spilled by window operator. Note that " +
        "the buffer is used only for the query Spark cannot apply aggregations on determining " +
        "session window.")
      .version("3.2.0")
      .intConf
      .createWithDefault(SHUFFLE_SPILL_NUM_ELEMENTS_FORCE_SPILL_THRESHOLD.defaultValue.get)

  val SHUFFLE_DEPENDENCY_SKIP_MIGRATION_ENABLED =
    buildConf("spark.sql.shuffleDependency.skipMigration.enabled")
      .doc("When enabled, shuffle dependencies for a Spark Connect SQL execution are marked at " +
        "the end of the execution, and they will not be migrated during decommissions.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(Utils.isTesting)

  val SHUFFLE_DEPENDENCY_FILE_CLEANUP_ENABLED =
    buildConf("spark.sql.shuffleDependency.fileCleanup.enabled")
      .doc("(Deprecated since Spark 4.1, please set" +
        " 'spark.sql.connect.shuffleDependency.fileCleanup.enabled'.)")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(Utils.isTesting)

  val CLASSIC_SHUFFLE_DEPENDENCY_FILE_CLEANUP_ENABLED =
    buildConf("spark.sql.classic.shuffleDependency.fileCleanup.enabled")
      .doc("When enabled, shuffle files will be cleaned up at the end of classic " +
        "SQL executions. Note that this cleanup may cause stage retries and regenerate " +
        "shuffle files if the same dataframe reference is executed again.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(Utils.isTesting)

  val CONNECT_SHUFFLE_DEPENDENCY_FILE_CLEANUP_ENABLED =
    buildConf("spark.sql.connect.shuffleDependency.fileCleanup.enabled")
      .doc("When enabled, shuffle files will be cleaned up at the end of Spark Connect " +
        "SQL executions.")
      .version("4.1.0")
      .fallbackConf(SHUFFLE_DEPENDENCY_FILE_CLEANUP_ENABLED)

  val CONNECT_STREAMING_FOREACH_BATCH_USE_CLONED_SESSION =
    buildConf("spark.sql.connect.streaming.foreachBatch.useClonedSession")
      .doc("When true, the DataFrame passed to a Python foreachBatch function under Spark " +
        "Connect is bound to the streaming query's own session, which is a clone of the " +
        "session that started the query, matching classic foreachBatch. This runs the batch " +
        "under the configuration the streaming engine pins on the clone rather than the root " +
        "session's. Set to false to restore the previous behavior, where the batch DataFrame " +
        "is bound to the root session: this lets it be combined with the root session inside " +
        "the function, but the batch no longer runs under the stream session's configuration.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val STREAMING_PROPAGATE_ARTIFACT_STATE_ENABLED =
    buildConf("spark.sql.streaming.propagateArtifactState.enabled")
      .internal()
      .doc("When true, a streaming query runs its stream thread with the artifact state of its " +
        "own session, as a batch query does. Set to false to restore the previous behavior.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val THRIFTSERVER_SHUFFLE_DEPENDENCY_FILE_CLEANUP_ENABLED =
    buildConf("spark.sql.thriftserver.shuffleDependency.fileCleanup.enabled")
      .doc("When enabled, shuffle files will be cleaned up at the end of Thrift server " +
        "SQL executions.")
      .version("4.2.0")
      .booleanConf
      .createWithDefault(Utils.isTesting)

  val SORT_MERGE_JOIN_EXEC_BUFFER_IN_MEMORY_THRESHOLD =
    buildConf("spark.sql.sortMergeJoinExec.buffer.in.memory.threshold")
      .internal()
      .doc("Threshold for number of rows guaranteed to be held in memory by the sort merge " +
        "join operator")
      .version("2.2.1")
      .intConf
      .createWithDefault(ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH)

  val SORT_MERGE_JOIN_EXEC_BUFFER_SPILL_THRESHOLD =
    buildConf("spark.sql.sortMergeJoinExec.buffer.spill.threshold")
      .internal()
      .doc("Threshold for number of rows to be spilled by sort merge join operator")
      .version("2.2.0")
      .intConf
      .createWithDefault(SHUFFLE_SPILL_NUM_ELEMENTS_FORCE_SPILL_THRESHOLD.defaultValue.get)

  val SORT_MERGE_JOIN_EXEC_BUFFER_SIZE_SPILL_THRESHOLD =
    buildConf("spark.sql.sortMergeJoinExec.buffer.spill.size.threshold")
      .internal()
      .doc("Threshold for size of rows to be spilled by sort merge join operator")
      .version("4.1.0")
      .fallbackConf(SHUFFLE_SPILL_MAX_SIZE_FORCE_SPILL_THRESHOLD)

  val CARTESIAN_PRODUCT_EXEC_BUFFER_IN_MEMORY_THRESHOLD =
    buildConf("spark.sql.cartesianProductExec.buffer.in.memory.threshold")
      .internal()
      .doc("Threshold for number of rows guaranteed to be held in memory by the cartesian " +
        "product operator")
      .version("2.2.1")
      .intConf
      .createWithDefault(4096)

  val CARTESIAN_PRODUCT_EXEC_BUFFER_SPILL_THRESHOLD =
    buildConf("spark.sql.cartesianProductExec.buffer.spill.threshold")
      .internal()
      .doc("Threshold for number of rows to be spilled by cartesian product operator")
      .version("2.2.0")
      .intConf
      .createWithDefault(SHUFFLE_SPILL_NUM_ELEMENTS_FORCE_SPILL_THRESHOLD.defaultValue.get)

  val CARTESIAN_PRODUCT_EXEC_BUFFER_SIZE_SPILL_THRESHOLD =
    buildConf("spark.sql.cartesianProductExec.buffer.spill.size.threshold")
      .internal()
      .doc("Threshold for size of rows to be spilled by cartesian product operator")
      .version("4.1.0")
      .fallbackConf(SHUFFLE_SPILL_MAX_SIZE_FORCE_SPILL_THRESHOLD)

  val SUPPORT_QUOTED_REGEX_COLUMN_NAME = buildConf("spark.sql.parser.quotedRegexColumnNames")
    .doc("When true, quoted Identifiers (using backticks) in SELECT statement are interpreted" +
      " as regular expressions.")
    .version("2.3.0")
    .booleanConf
    .createWithDefault(false)

  val SINGLE_CHARACTER_PIPE_OPERATOR_ENABLED =
    buildConf("spark.sql.parser.singleCharacterPipeOperator.enabled")
    .doc("When true, the single character pipe token '|' can be used as an alternative to '|>' " +
      "for SQL pipe operators. When false, only '|>' is recognized as a pipe operator, and '|' " +
      "is only used for bitwise OR operations. This provides syntax compatibility with other " +
      "languages like Splunk SPL and Kusto that use '|' for pipe operations.")
    .version("4.2.0")
    .booleanConf
    .createWithDefault(true)

  val TVF_ALLOW_MULTIPLE_TABLE_ARGUMENTS_ENABLED =
    buildConf("spark.sql.tvf.allowMultipleTableArguments.enabled")
      .doc("When true, allows multiple table arguments for table-valued functions, " +
        "receiving the cartesian product of all the rows of these tables.")
      .version("3.5.0")
      .booleanConf
      .createWithDefault(false)

  val RANGE_EXCHANGE_SAMPLE_SIZE_PER_PARTITION =
    buildConf("spark.sql.execution.rangeExchange.sampleSizePerPartition")
      .internal()
      .doc("Number of points to sample per partition in order to determine the range boundaries" +
          " for range partitioning, typically used in global sorting (without limit).")
      .version("2.3.0")
      .intConf
      .createWithDefault(100)

  val ARROW_EXECUTION_ENABLED =
    buildConf("spark.sql.execution.arrow.enabled")
      .doc("(Deprecated since Spark 3.0, please set 'spark.sql.execution.arrow.pyspark.enabled'.)")
      .version("2.3.0")
      .booleanConf
      .createWithDefault(true)

  val ARROW_PYSPARK_EXECUTION_ENABLED =
    buildConf("spark.sql.execution.arrow.pyspark.enabled")
      .doc("When true, make use of Apache Arrow for columnar data transfers in PySpark. " +
        "This optimization applies to: " +
        "1. pyspark.sql.DataFrame.toPandas. " +
        "2. pyspark.sql.SparkSession.createDataFrame when its input is a Pandas DataFrame " +
        "or a NumPy ndarray.")
      .version("3.0.0")
      .fallbackConf(ARROW_EXECUTION_ENABLED)

  val ARROW_PYSPARK_SELF_DESTRUCT_ENABLED =
    buildConf("spark.sql.execution.arrow.pyspark.selfDestruct.enabled")
      .doc("(Experimental) When true, make use of Apache Arrow's self-destruct and split-blocks " +
        "options for columnar data transfers in PySpark, when converting from Arrow to Pandas. " +
        "This reduces memory usage at the cost of some CPU time. " +
        "This optimization applies to: pyspark.sql.DataFrame.toPandas " +
        "when 'spark.sql.execution.arrow.pyspark.enabled' is set.")
      .version("3.2.0")
      .booleanConf
      .createWithDefault(false)

  val PYSPARK_BINARY_AS_BYTES =
    buildConf("spark.sql.execution.pyspark.binaryAsBytes")
      .doc("When true, BinaryType is consistently mapped to bytes in PySpark. " +
        "When false, restores the PySpark behavior before 4.1.0. Before 4.1.0, BinaryType is " +
        "mapped to bytearray for regular UDF and UDTF without Arrow optimization, " +
        "DataFrame APIs (both Spark Classic and Spark Connect), and data sources; " +
        "BinaryType is mapped to bytes for Arrow-optimized UDF and UDTF with " +
        "legacy pandas conversion.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)


  val ARROW_LOCAL_RELATION_THRESHOLD =
    buildConf("spark.sql.execution.arrow.localRelationThreshold")
      .doc(
        "When converting Arrow batches to Spark DataFrame, local collections are used in the " +
          "driver side if the byte size of Arrow batches is smaller than this threshold. " +
          "Otherwise, the Arrow batches are sent and deserialized to Spark internal rows " +
          "in the executors.")
      .version("3.4.0")
      .bytesConf(ByteUnit.BYTE)
      .checkValue(_ >= 0, "This value must be equal to or greater than 0.")
      .createWithDefaultString("48MB")

  val PYSPARK_TOJSON_RETURN_DATAFRAME =
    buildConf("spark.sql.pyspark.toJSON.returnDataFrame")
      .doc("When true, DataFrame.toJSON in PySpark Classic returns a Dataframe instead of RDD.")
      .version("4.2.0")
      .booleanConf
      .createWithDefault(false)

  val PYSPARK_JVM_STACKTRACE_ENABLED =
    buildConf("spark.sql.pyspark.jvmStacktrace.enabled")
      .doc("When true, it shows the JVM stacktrace in the user-facing PySpark exception " +
        "together with Python stacktrace. By default, it is disabled to hide JVM stacktrace " +
        "and shows a Python-friendly exception only. Note that this is independent from log " +
        "level settings.")
      .version("3.0.0")
      .booleanConf
      // show full stacktrace in tests but hide in production by default.
      .createWithDefault(Utils.isTesting)

  val PYTHON_DATA_SOURCE_PROFILER =
    buildConf("spark.sql.pyspark.dataSource.profiler")
      .doc("Configure the Python Data Source profiler by enabling or disabling it " +
        "with the option to choose between \"perf\" and \"memory\" types, " +
        "or unsetting the config disables the profiler. This is disabled by default.")
      .version("4.2.0")
      .stringConf
      .transform(_.toLowerCase(Locale.ROOT))
      .checkValues(Set("perf", "memory"))
      .createOptional

  val PYSPARK_LOCAL_DATAFRAME_STATS_ENABLED =
    buildConf("spark.sql.pyspark.localDataFrameStats.enabled")
      .internal()
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .doc("When enabled before DataFrame creation, Classic PySpark reports the row count " +
        "and estimated bytes of measurable local inputs. Unmeasurable inputs keep their " +
        "existing source statistics.")
      .version("4.5.0")
      .booleanConf
      .createWithDefault(false)

  val PYTHON_UDF_PROFILER =
    buildConf("spark.sql.pyspark.udf.profiler")
      .doc("Configure the Python/Pandas UDF profiler by enabling or disabling it " +
        "with the option to choose between \"perf\", \"memory\" and \"sampling\" types, " +
        "or unsetting the config disables the profiler. This is disabled by default.")
      .version("4.0.0")
      .stringConf
      .transform(_.toLowerCase(Locale.ROOT))
      .checkValues(Set("perf", "memory", "sampling"))
      .createOptional

  val PYTHON_UDF_PROFILER_SAMPLING_INTERVAL =
    buildConf("spark.sql.pyspark.udf.profiler.samplingInterval")
      .doc("The interval in milliseconds at which the sampling profiler samples the call " +
        "stack. This takes effect only when spark.sql.pyspark.udf.profiler is set to " +
        "\"sampling\".")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .timeConf(TimeUnit.MILLISECONDS)
      .checkValue(v => v > 0L, "The sampling interval must be at least 1 millisecond.")
      .createWithDefault(100)

  val PYTHON_UDF_PROFILER_SAMPLING_AGGREGATION =
    buildConf("spark.sql.pyspark.udf.profiler.samplingAggregation")
      .doc("The level at which the sampling profiler aggregates the sampled call stacks: " +
        "\"query\" merges samples from the same SQL query, or from all micro-batches of the " +
        "same streaming query (samples outside a SQL query are merged under \"unknown\"), " +
        "\"stage\" merges samples from the same stage, and " +
        "\"task\" keeps one result per task, merging its attempts. At every level, threads " +
        "with the same name are merged into one call tree, even threads of one task that " +
        "run at the same time. A finer level uses more memory where the results are " +
        "merged: on the driver in classic PySpark, and on the " +
        "client in Spark Connect, where the server keeps every task's result until it sends " +
        "them to the client, whatever the level. This takes effect only when " +
        "spark.sql.pyspark.udf.profiler is set to \"sampling\".")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .stringConf
      .transform(_.toLowerCase(Locale.ROOT))
      .checkValues(Set("query", "stage", "task"))
      .createWithDefault("stage")

  val PYTHON_UDF_WORKER_FAULTHANLDER_ENABLED =
    buildConf("spark.sql.execution.pyspark.udf.faulthandler.enabled")
      .doc(
        s"Same as ${Python.PYTHON_WORKER_FAULTHANLDER_ENABLED.key} for Python execution with " +
        "DataFrame and SQL. It can change during runtime.")
      .version("4.0.0")
      .fallbackConf(Python.PYTHON_WORKER_FAULTHANLDER_ENABLED)

  val PYTHON_UDF_WORKER_IDLE_TIMEOUT_SECONDS =
    buildConf("spark.sql.execution.pyspark.udf.idleTimeoutSeconds")
      .doc(
        s"Same as ${Python.PYTHON_WORKER_IDLE_TIMEOUT_SECONDS.key} for Python execution with " +
          "DataFrame and SQL. It can change during runtime.")
      .version("4.0.0")
      .fallbackConf(Python.PYTHON_WORKER_IDLE_TIMEOUT_SECONDS)

  val PYTHON_UDF_WORKER_KILL_ON_IDLE_TIMEOUT =
    buildConf("spark.sql.execution.pyspark.udf.killOnIdleTimeout")
      .doc(
        s"Same as ${Python.PYTHON_WORKER_KILL_ON_IDLE_TIMEOUT.key} for Python execution with " +
          "DataFrame and SQL. It can change during runtime.")
      .version("4.1.0")
      .fallbackConf(Python.PYTHON_WORKER_KILL_ON_IDLE_TIMEOUT)

  val PYTHON_UDF_WORKER_TRACEBACK_DUMP_INTERVAL_SECONDS =
    buildConf("spark.sql.execution.pyspark.udf.tracebackDumpIntervalSeconds")
      .doc(
        s"Same as ${Python.PYTHON_WORKER_TRACEBACK_DUMP_INTERVAL_SECONDS.key} " +
          "for Python execution with DataFrame and SQL. It can change during runtime.")
      .version("4.1.0")
      .fallbackConf(Python.PYTHON_WORKER_TRACEBACK_DUMP_INTERVAL_SECONDS)

  val PYTHON_UDF_DAEMON_KILL_WORKER_ON_FLUSH_FAILURE =
    buildConf("spark.sql.execution.pyspark.udf.daemonKillWorkerOnFlushFailure")
      .doc(
        s"Same as ${Python.PYTHON_DAEMON_KILL_WORKER_ON_FLUSH_FAILURE.key} " +
          "for Python execution with DataFrame and SQL. It can change during runtime.")
      .version("4.1.0")
      .fallbackConf(Python.PYTHON_DAEMON_KILL_WORKER_ON_FLUSH_FAILURE)

  val PYTHON_WORKER_LOGGING_ENABLED =
    buildConf("spark.sql.pyspark.worker.logging.enabled")
      .doc("When set to true, this configuration enables comprehensive logging within " +
        "Python worker processes that execute User-Defined Functions (UDFs), " +
        "User-Defined Table Functions (UDTFs), and other Python-based operations in Spark SQL.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val PYSPARK_PLOT_MAX_ROWS =
    buildConf("spark.sql.pyspark.plotting.max_rows")
      .doc("The visual limit on plots. If set to 1000 for top-n-based plots (pie, bar, barh), " +
        "the first 1000 data points will be used for plotting. For sampled-based plots " +
        "(scatter, area, line), 1000 data points will be randomly sampled.")
      .version("4.0.0")
      .intConf
      .createWithDefault(1000)

  val ARROW_FALLBACK_ENABLED =
    buildConf("spark.sql.execution.arrow.fallback.enabled")
      .doc("(Deprecated since Spark 3.0, please set " +
        "'spark.sql.execution.arrow.pyspark.fallback.enabled'.)")
      .version("2.4.0")
      .booleanConf
      .createWithDefault(true)

  val ARROW_PYSPARK_FALLBACK_ENABLED =
    buildConf("spark.sql.execution.arrow.pyspark.fallback.enabled")
      .doc(s"When true, optimizations enabled by '${ARROW_PYSPARK_EXECUTION_ENABLED.key}' will " +
        "fallback automatically to non-optimized implementations if an error occurs.")
      .version("3.0.0")
      .fallbackConf(ARROW_FALLBACK_ENABLED)

  val ARROW_EXECUTION_MAX_RECORDS_PER_BATCH =
    buildConf("spark.sql.execution.arrow.maxRecordsPerBatch")
      .doc("When using Apache Arrow, limit the maximum number of records that can be written " +
        "to a single ArrowRecordBatch in memory. If set to zero or negative there is no limit. " +
        "See also spark.sql.execution.arrow.maxBytesPerBatch. If both are set, each batch " +
        "is created when any condition of both is met.")
      .version("2.3.0")
      .intConf
      .createWithDefault(10000)

  val ARROW_EXECUTION_MAX_RECORDS_PER_OUTPUT_BATCH =
    buildConf("spark.sql.execution.arrow.maxRecordsPerOutputBatch")
      .doc("When using Apache Arrow, limit the maximum number of records that can be output " +
        "in a single ArrowRecordBatch to the downstream operator. If set to zero or negative " +
        "there is no limit. Note that the complete ArrowRecordBatch is actually created but " +
        "the number of records is limited when sending it to the downstream operator. This is " +
        "used to avoid large batches being sent to the downstream operator including " +
        "the columnar-based operator implemented by third-party libraries. A batch that " +
        "Arrow cannot slice, e.g. one with a fixed-width column of 2 GiB or more, is sent " +
        "as a whole. " +
        "applyInPandasWithState and Arrow Python UDTFs ignore this config.")
      .version("4.1.0")
      .internal()
      .intConf
      .createWithDefault(-1)

  val ARROW_EXECUTION_MAX_BYTES_PER_OUTPUT_BATCH =
    buildConf("spark.sql.execution.arrow.maxBytesPerOutputBatch")
      .doc("When using Apache Arrow, limit the maximum bytes that can be output " +
        "in a single ArrowRecordBatch to the downstream operator. If set to zero or negative " +
        "there is no limit. Note that the complete ArrowRecordBatch is actually created but " +
        "the number of bytes is limited when sending it to the downstream operator. This is " +
        "used to avoid large batches being sent to the downstream operator including " +
        "the columnar-based operator implemented by third-party libraries. Spark will try to " +
        "create batches with the size equal or less than this value. Normally it should not " +
        "happen, but if in extreme case that even one record is still larger than this value, " +
        "Spark will create a batch with one record. A batch that Arrow cannot slice, e.g. one " +
        "with a fixed-width column of 2 GiB or more, is sent as a whole. " +
        "applyInPandasWithState and Arrow Python UDTFs ignore this config.")
      .version("4.1.0")
      .internal()
      .bytesConf(ByteUnit.BYTE)
      .checkValue(x => x <= Int.MaxValue,
        errorMsg = "The value of " +
          "spark.sql.execution.arrow.maxBytesPerOutputBatch should be less than INT_MAX.")
      .createWithDefault(-1)

  val ARROW_EXECUTION_MAX_BYTES_PER_BATCH =
    buildConf("spark.sql.execution.arrow.maxBytesPerBatch")
      .internal()
      .doc("When using Apache Arrow, limit the maximum bytes in each batch that can be written " +
        "to a single ArrowRecordBatch in memory. " +
        "Unlike 'spark.sql.execution.arrow.maxRecordsPerBatch', this configuration does not " +
        "work for createDataFrame/toPandas with Arrow/pandas instances. " +
        "See also spark.sql.execution.arrow.maxRecordsPerBatch. If both are set, each batch " +
        "is created when any condition of both is met.")
      .version("4.0.0")
      .bytesConf(ByteUnit.BYTE)
      .checkValue(x => x > 0 && x <= Int.MaxValue,
        errorMsg = "The value of " +
          "spark.sql.execution.arrow.maxBytesPerBatch should be greater " +
          "than zero and less than INT_MAX.")
      .createWithDefaultString("64MB")

  val ARROW_EXECUTION_COMPRESSION_CODEC =
    buildConf("spark.sql.execution.arrow.compression.codec")
      .doc("Compression codec used to compress Arrow IPC data when transferring data " +
        "between JVM and Python processes (e.g., toPandas, toArrow). This can significantly " +
        "reduce memory usage and network bandwidth when transferring large datasets. " +
        "Supported codecs: 'none' (no compression), 'zstd' (Zstandard), 'lz4' (LZ4). " +
        "Note that compression may add CPU overhead but can provide substantial memory savings " +
        "especially for datasets with high compression ratios.")
      .version("4.1.0")
      .stringConf
      .transform(_.toLowerCase(java.util.Locale.ROOT))
      .checkValues(Set("none", "zstd", "lz4"))
      .createWithDefault("none")

  val ARROW_EXECUTION_ZSTD_COMPRESSION_LEVEL =
    buildConf("spark.sql.execution.arrow.compression.zstd.level")
      .doc("Compression level for Zstandard (zstd) codec when compressing Arrow IPC data. " +
        "This config is only used when spark.sql.execution.arrow.compression.codec is set to " +
        "'zstd'. Negative values provide ultra-fast compression with lower " +
        "compression ratios. Positive values provide normal to maximum compression, " +
        "with higher values giving better compression but slower speed. The default value 3 " +
        "provides a good balance between compression speed and compression ratio.")
      .version("4.1.0")
      .intConf
      .createWithDefault(3)

  val ARROW_PYSPARK_UDF_COLUMNAR_INPUT_ENABLED =
    buildConf("spark.sql.execution.arrow.pythonUDF.columnarInput.enabled")
      .doc("When true, Arrow-based Python UDFs (pandas UDFs) accept columnar input " +
        "from upstream operators that produce ColumnarBatch. If the inputs of the UDFs " +
        "are plain column references, those of Arrow-backed batches are written to " +
        "Python directly, bypassing the ColumnarToRow and ArrowWriter conversion. The " +
        "columns that the UDFs pass through are still copied as rows, and converted back " +
        "to columnar batches for a columnar downstream operator, which can cost more " +
        "than leaving this disabled.")
      .version("4.2.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val ARROW_CACHE_PREFETCH_ENABLED =
    buildConf("spark.sql.execution.arrow.cache.prefetch.enabled")
      .doc("When true, Arrow cache read path prefetches and decompresses the next batch " +
        "in a background thread while the current batch is being consumed. This can " +
        "significantly improve read performance for compressed Arrow caches (e.g., ZSTD) " +
        "by overlapping decompression with consumption. Increases memory usage by up to " +
        "one additional batch worth of Arrow vectors.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val ARROW_TRANSFORM_WITH_STATE_IN_PYSPARK_MAX_STATE_RECORDS_PER_BATCH =
    buildConf("spark.sql.execution.arrow.transformWithStateInPySpark.maxStateRecordsPerBatch")
      .doc("When using TransformWithState in PySpark (both Python Row and Pandas), limit " +
        "the maximum number of state records that can be written to a single ArrowRecordBatch " +
        "in memory.")
      .version("4.0.0")
      // NOTE: This config was released already in Spark 4.0.0, so we should not remove the
      // support of this.
      .withAlternative("spark.sql.execution.arrow.transformWithStateInPandas.maxRecordsPerBatch")
      .intConf
      .createWithDefault(10000)

  val ARROW_EXECUTION_USE_LARGE_VAR_TYPES =
    buildConf("spark.sql.execution.arrow.useLargeVarTypes")
      .doc("When using Apache Arrow, use large variable width vectors for string and binary " +
        "types. Regular string and binary types have a 2GiB limit for a column in a single " +
        "record batch. Large variable types remove this limitation at the cost of higher memory " +
        "usage per value.")
      .version("3.5.0")
      .booleanConf
      .createWithDefault(false)

  val PYTHON_UDF_MAX_RECORDS_PER_BATCH =
    buildConf("spark.sql.execution.python.udf.maxRecordsPerBatch")
      .doc("When using Python UDFs, limit the maximum number of records that can be batched " +
        "for serialization/deserialization.")
      .version("4.0.0")
      .intConf
      .checkValue(_ > 0, "The value of spark.sql.execution.python.udf.maxRecordsPerBatch " +
        "must be positive.")
      .createWithDefault(100)

  val PYTHON_UDF_MAX_BYTES_PER_BATCH =
    buildConf("spark.sql.execution.python.udf.maxBytesPerBatch")
      .internal()
      .doc("Byte-size cap for a batch of rows sent to a worker for regular (pickle-serialized, " +
        "non-Arrow) Python UDF evaluation. Without it, BatchEvalPythonExec batches purely by " +
        "row count (spark.sql.execution.python.udf.maxRecordsPerBatch), so one oversized batch " +
        "can OOM the executor; a finite value caps the batch at the min of the row-count and " +
        "byte limits. The size is a best-effort per-row estimate of the pickled size of the " +
        "converted row (its accuracy is observable via the pythonEstimatedInputBytes vs " +
        "pythonDataSent metrics); a row larger than the cap still yields a one-row batch. " +
        "-1 (the default) means no limit.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .bytesConf(ByteUnit.BYTE)
      .checkValue(x => x == -1 || (x > 0 && x <= Int.MaxValue),
        "The value of spark.sql.execution.python.udf.maxBytesPerBatch should " +
          "be -1 (no limit) or greater than zero and less than or equal to INT_MAX.")
      .createWithDefault(-1)

  val PYTHON_UDF_ROW_SIZE_GUARD_ENABLED =
    buildConf("spark.sql.execution.python.udf.rowSizeGuard.enabled")
      .internal()
      .doc("When true, guard pickle-serialized (non-Arrow) Python UDF evaluation against " +
        "top-level string and binary argument payloads whose combined size exceeds " +
        "rowSizeGuard.maxRowHeapFraction of executor heap. The guard checks the projected " +
        "arguments before conversion and pickling. Nested inputs are not estimated.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val PYTHON_UDF_ROW_SIZE_GUARD_MAX_ROW_HEAP_FRACTION =
    buildConf("spark.sql.execution.python.udf.rowSizeGuard.maxRowHeapFraction")
      .internal()
      .doc("Maximum combined byte size of one projected input row's top-level string and " +
        "binary Python UDF arguments, as a fraction of executor max heap. The default 0.083 " +
        "is approximately 1/12 of the executor heap; conversion and pickling can require " +
        "multiple copies of the argument bytes.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .doubleConf
      .checkValue(v => v > 0.0 && v <= 1.0,
        "The value of spark.sql.execution.python.udf.rowSizeGuard.maxRowHeapFraction " +
          "must be in (0.0, 1.0].")
      .createWithDefault(0.083)

  val PYTHON_UDF_BUFFER_SIZE =
    buildConf("spark.sql.execution.python.udf.buffer.size")
      .doc(
        s"Same as `${BUFFER_SIZE.key}` but only applies to Python UDF executions. If it is not " +
        s"set, the fallback is `${BUFFER_SIZE.key}`.")
      .version("4.0.0")
      .fallbackConf(BUFFER_SIZE)

  val PYTHON_UDF_ARROW_WORKER_OUTPUT_BATCH_MAX_BYTES =
    buildConf("spark.sql.execution.pythonUDF.arrow.workerOutputBatchMaxBytes")
      .internal()
      .doc("Best-effort byte-size target for a single Arrow RecordBatch produced by an " +
        "Arrow-based Python UDF worker, applied on the worker before the batch is sent to " +
        "the JVM. applyInPandas hands each group to the UDF as one batch, so a large group " +
        "produces one large output batch; when set, the worker splits a batch estimated " +
        "larger than this into ceil(nbytes / value) row-balanced, zero-copy pieces so the " +
        "JVM receives several smaller batches instead of one large one. The estimate " +
        "assumes roughly uniform row size and is not measured per slice, so a skewed, " +
        "variable-width batch may still exceed the target. It does not prevent " +
        "conversion-time offset overflow: PandasToArrowConversion builds the full batch " +
        "before it is split, so a column whose data exceeds Arrow's 32-bit offset range " +
        "overflows during conversion, ahead of this split. It complements " +
        "spark.sql.execution.arrow.maxBytesPerOutputBatch, which slices JVM-side after the " +
        "batch is read back; this one pre-splits on the worker so the JVM need not receive " +
        "and allocate one giant batch first. Currently only applyInPandas " +
        "(SQL_GROUPED_MAP_PANDAS_UDF) honors this; other Arrow-based Python UDFs ship the " +
        "value but ignore it. -1 (the default) means no limit.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .bytesConf(ByteUnit.BYTE)
      .checkValue(x => x == -1 || (x > 0 && x <= Int.MaxValue),
        "The value of spark.sql.execution.pythonUDF.arrow.workerOutputBatchMaxBytes should " +
          "be -1 (no limit) or greater than zero and less than or equal to INT_MAX.")
      .createWithDefault(-1)

  val PANDAS_UDF_BUFFER_SIZE =
    buildConf("spark.sql.execution.pandas.udf.buffer.size")
      .doc(
        s"Same as `${BUFFER_SIZE.key}` but only applies to Pandas UDF executions. If it is not " +
        s"set, the fallback is `${BUFFER_SIZE.key}`. Note that Pandas execution requires more " +
        "than 4 bytes. Lowering this value could make small Pandas UDF batch iterated and " +
        "pipelined; however, it might degrade performance. See SPARK-27870.")
      .version("3.0.0")
      .fallbackConf(BUFFER_SIZE)

  val PANDAS_STRUCT_HANDLING_MODE =
    buildConf("spark.sql.execution.pandas.structHandlingMode")
      .doc(
        "The conversion mode of struct type when creating pandas DataFrame. " +
        "When \"legacy\", " +
        "1. when Arrow optimization is disabled, convert to Row object, " +
        "2. when Arrow optimization is enabled, convert to dict or raise an Exception " +
        "if there are duplicated nested field names. " +
        "When \"row\", convert to Row object regardless of Arrow optimization. " +
        "When \"dict\", convert to dict and use suffixed key names, e.g., a_0, a_1, " +
        "if there are duplicated nested field names, regardless of Arrow optimization."
      )
      .version("3.5.0")
      .stringConf
      .checkValues(Set("legacy", "row", "dict"))
      .createWithDefaultString("legacy")

  val PYSPARK_HIDE_TRACEBACK =
    buildConf("spark.sql.execution.pyspark.udf.hideTraceback.enabled")
      .doc(
        "When true, only show the message of the exception from Python UDFs, " +
        "hiding the stack trace. If this is enabled, simplifiedTraceback has no effect.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val PYSPARK_SIMPLIFIED_TRACEBACK =
    buildConf("spark.sql.execution.pyspark.udf.simplifiedTraceback.enabled")
      .doc(
        "When true, the traceback from Python UDFs is simplified. It hides " +
        "the Python worker, (de)serialization, etc from PySpark in tracebacks, and only " +
        "shows the exception messages from UDFs. Note that this works only with CPython 3.7+.")
      .version("3.1.0")
      .booleanConf
      // show full stacktrace in tests but hide in production by default.
      .createWithDefault(!Utils.isTesting)

  val PYSPARK_TRACEBACK_WITH_LOCALS =
    buildConf("spark.sql.execution.pyspark.udf.tracebackWithLocals.enabled")
      .doc(
        "When true, include the local variables in the traceback from Python UDFs. " +
        "Note that this config will print the value of every local variable in the call stack, " +
        "including sensitive data like passwords or API keys. Please use this config with caution.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val PYSPARK_ARROW_VALIDATE_SCHEMA =
    buildConf("spark.sql.execution.arrow.pyspark.validateSchema.enabled")
      .doc(
        "When true, validate the schema of Arrow batches returned by mapInArrow, mapInPandas " +
        "and DataSource against the expected schema to ensure that they are compatible.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val PYTHON_UDF_DETAILED_TIMING_ENABLED =
    buildConf("spark.sql.execution.pythonUDF.detailedTiming.enabled")
      .internal()
      .doc("When true, collect detailed timing metrics for supported Python UDFs. " +
        "Detailed timing is not collected when spark.python.udf.pipelined.enabled is true.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val PYTHON_UDF_ARROW_ENABLED =
    buildConf("spark.sql.execution.pythonUDF.arrow.enabled")
      .doc("Enable Arrow optimization in regular Python UDFs. This optimization " +
        "can only be enabled when the given function takes at least one argument.")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(true)

  val PYTHON_UDF_ARROW_CONCURRENCY_LEVEL =
    buildConf("spark.sql.execution.pythonUDF.arrow.concurrency.level")
      .doc("The level of concurrency to execute Arrow-optimized Python UDF. " +
        "This can be useful if Python UDFs use I/O intensively.")
      .version("4.0.0")
      .intConf
      .checkValue(_ > 1,
        "The value of spark.sql.execution.pythonUDF.arrow.concurrency.level" +
          " must be more than one.")
      .createOptional

  val PYTHON_UDF_IN_HIGHER_ORDER_FUNCTION_ENABLED =
    buildConf("spark.sql.execution.pythonUDF.inHigherOrderFunction.enabled")
      .doc("When true, a scalar Python UDF may be used inside the lambda of a higher-order " +
        "function such as `transform` or `filter`. The UDF is not evaluated inside the lambda; " +
        "it is applied to the whole array outside the lambda and the lambda reads the " +
        "precomputed result. This uses an Arrow-based execution path, so PyArrow is required " +
        "even for a UDF created with useArrow=False. Because the UDF is precomputed over the " +
        "whole array, it runs once per element regardless of any short-circuiting (`exists`, " +
        "`when`) in the lambda. In particular, an `array_sort` comparator that calls the UDF on " +
        "both elements, `(a, b) -> udf(a, b)`, precomputes it over every pair, costing O(n^2) " +
        "calls and memory for an array of length n; avoid it for large arrays. When false, such " +
        "queries fail with UNSUPPORTED_FEATURE.LAMBDA_FUNCTION_WITH_PYTHON_UDF as before.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val PYTHON_UDF_ARROW_FALLBACK_ON_UDT =
    buildConf("spark.sql.execution.pythonUDF.arrow.legacy.fallbackOnUDT")
      .internal()
      .doc("When true, Arrow-optimized Python UDF will fallback to the regular UDF when " +
        "its input or output is UDT.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val PYTHON_UDF_PANDAS_INT_TO_DECIMAL_COERCION_ENABLED =
    buildConf("spark.sql.execution.pythonUDF.pandas.intToDecimalCoercionEnabled")
      .doc("When true, convert int to Decimal python objects before converting " +
        "Pandas.Series to Arrow array during serialization." +
        "Disabled by default, impacts performance.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val PYTHON_UDF_PANDAS_PREFER_INT_EXTENSION_DTYPE =
    buildConf("spark.sql.execution.pythonUDF.pandas.preferIntExtensionDtype")
      .doc("When true, convert integers to Pandas ExtensionDtype (e.g. pandas.Int64Dtype) " +
        "for Pandas UDF execution. Otherwise, depends on the behavior of " +
        "pyarrow.Array.to_pandas on each input arrow batch.")
      .version("4.2.0")
      .booleanConf
      .createWithDefault(false)

  val PYTHON_TABLE_UDF_ARROW_ENABLED =
    buildConf("spark.sql.execution.pythonUDTF.arrow.enabled")
      .doc("Enable Arrow optimization for Python UDTFs.")
      .version("3.5.0")
      .booleanConf
      .createWithDefault(true)

  val PYTHON_TABLE_UDF_LEGACY_PANDAS_CONVERSION_ENABLED =
    buildConf("spark.sql.legacy.execution.pythonUDTF.pandas.conversion.enabled")
      .internal()
      .doc(s"When true and ${PYTHON_TABLE_UDF_ARROW_ENABLED.key} is enabled, extra pandas " +
        "conversion happens during (de)serialization between JVM and Python workers. " +
        "This matters especially when the produced output has a schema different from " +
        "specified schema, resulting in a different type coercion.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val PYTHON_UDF_LEGACY_PANDAS_CONVERSION_ENABLED =
    buildConf("spark.sql.legacy.execution.pythonUDF.pandas.conversion.enabled")
      .internal()
      .doc(s"When true and ${PYTHON_UDF_ARROW_ENABLED.key} is enabled, matches the " +
        "default Arrow Python UDF behavior before 4.1.0. With this behavior, extra" +
        "pandas conversion happens during (de)serialization between JVM and Python workers. " +
        "This matters especially when the produced output has a schema different from " +
        "specified schema, resulting in a different type coercion.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val PYTHON_UDF_MAP_IN_BATCH_LEGACY_ACCEPT_ANY_ITERABLE_ENABLED =
    buildConf("spark.sql.execution.pythonUDF.mapInBatch.legacy.acceptAnyIterable.enabled")
      .internal()
      .doc("When true, mapInPandas and mapInArrow UDFs may return any iterable (e.g. a list) " +
        "rather than a strict iterator, matching the behavior before 4.3.0. When false, the " +
        "returned value must be an iterator, matching the declared Iterator[...] signatures.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val PYTHON_PLANNER_EXEC_MEMORY =
    buildConf("spark.sql.planner.pythonExecution.memory")
      .doc("Specifies the memory allocation for executing Python code in Spark driver, in MiB. " +
        "When set, it caps the memory for Python execution to the specified amount. " +
        "If not set, Spark will not limit Python's memory usage and it is up to the application " +
        "to avoid exceeding the overhead memory space shared with other non-JVM processes.\n" +
        "Note: Windows does not support resource limiting and actual resource is not limited " +
        "on MacOS.")
      .version("4.0.0")
      .bytesConf(ByteUnit.MiB)
      .createOptional

  val PANDAS_GROUPED_MAP_ASSIGN_COLUMNS_BY_NAME =
    buildConf("spark.sql.legacy.execution.pandas.groupedMap.assignColumnsByName")
      .internal()
      .doc("When true, columns will be looked up by name if labeled with a string and fallback " +
        "to use position if not. When false, a grouped map Pandas UDF will assign columns from " +
        "the returned Pandas DataFrame based on position, regardless of column label type. " +
        "This configuration will be deprecated in future releases.")
      .version("2.4.1")
      .booleanConf
      .createWithDefault(true)

  val PANDAS_ARROW_SAFE_TYPE_CONVERSION =
    buildConf("spark.sql.execution.pandas.convertToArrowArraySafely")
      .internal()
      .doc("When true, Arrow will perform safe type conversion when converting " +
        "Pandas.Series to Arrow array during serialization. Arrow will raise errors " +
        "when detecting unsafe type conversion like overflow. When false, disabling Arrow's type " +
        "check and do type conversions anyway. This config only works for Arrow 0.11.0+.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(true)

  val PYSPARK_WORKER_PYTHON_EXECUTABLE =
    buildConf("spark.sql.execution.pyspark.python")
      .internal()
      .doc("Python binary executable to use for PySpark in executors when running Python " +
        "UDF, pandas UDF and pandas function APIs. " +
        "If not set, it falls back to 'spark.pyspark.python' by default.")
      .version("3.5.0")
      .stringConf
      .createOptional

  val REPLACE_EXCEPT_WITH_FILTER = buildConf("spark.sql.optimizer.replaceExceptWithFilter")
    .internal()
    .doc("When true, the apply function of the rule verifies whether the right node of the" +
      " except operation is of type Filter or Project followed by Filter. If yes, the rule" +
      " further verifies 1) Excluding the filter operations from the right (as well as the" +
      " left node, if any) on the top, whether both the nodes evaluates to a same result." +
      " 2) The left and right nodes don't contain any SubqueryExpressions. 3) The output" +
      " column names of the left node are distinct. If all the conditions are met, the" +
      " rule will replace the except operation with a Filter by flipping the filter" +
      " condition(s) of the right node.")
    .version("2.3.0")
    .booleanConf
    .createWithDefault(true)

  val DECIMAL_OPERATIONS_ALLOW_PREC_LOSS =
    buildConf("spark.sql.decimalOperations.allowPrecisionLoss")
      .internal()
      .doc("When true (default), establishing the result type of an arithmetic operation " +
        "happens according to Hive behavior and SQL ANSI 2011 specification, i.e. rounding the " +
        "decimal part of the result if an exact representation is not possible. Otherwise, NULL " +
        "is returned in those cases, as previously.")
      .version("2.3.1")
      .booleanConf
      .createWithDefault(true)

  val LITERAL_PICK_MINIMUM_PRECISION =
    buildConf("spark.sql.legacy.literal.pickMinimumPrecision")
      .internal()
      .doc("When integral literal is used in decimal operations, pick a minimum precision " +
        "required by the literal if this config is true, to make the resulting precision and/or " +
        "scale smaller. This can reduce the possibility of precision lose and/or overflow.")
      .version("2.3.3")
      .booleanConf
      .createWithDefault(true)

  val SQL_OPTIONS_REDACTION_PATTERN = buildConf("spark.sql.redaction.options.regex")
    .doc("Regex to decide which keys in a Spark SQL command's options map contain sensitive " +
      "information. The values of options whose names that match this regex will be redacted " +
      "in the explain output. This redaction is applied on top of the global redaction " +
      s"configuration defined by ${SECRET_REDACTION_PATTERN.key}.")
    .version("2.2.2")
    .regexConf
    .createWithDefault("(?i)url".r)

  val SQL_STRING_REDACTION_PATTERN =
    buildConf("spark.sql.redaction.string.regex")
      .doc("Regex to decide which parts of strings produced by Spark contain sensitive " +
        "information. When this regex matches a string part, that string part is replaced by a " +
        "dummy value. This is currently used to redact the output of SQL explain commands. " +
        "When this conf is not set, the value from `spark.redaction.string.regex` is used.")
      .version("2.3.0")
      .fallbackConf(STRING_REDACTION_PATTERN)

  val SQL_SCRIPTING_ENABLED =
    buildConf("spark.sql.scripting.enabled")
      .doc("SQL Scripting feature is under development and its use should be done under this " +
        "feature flag. SQL Scripting enables users to write procedural SQL including control " +
        "flow and error handling.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val SQL_STORED_PROCEDURES_NESTED_CALLS_LIMIT =
    buildConf("spark.sql.sqlStoredProcedure.nestedCallsLimit")
      .internal()
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .doc("Maximum nested SQL procedure calls. Values from 1 to 64 set the limit; " +
        "non-positive values and values above 64 use the hard limit of 64 calls.")
      .version("4.5.0")
      .intConf
      .createWithDefault(64)

  val SQL_SCRIPTING_CONTINUE_HANDLER_ENABLED =
    buildConf("spark.sql.scripting.continueHandlerEnabled")
      .internal()
      .doc("SQL Scripting CONTINUE HANDLER feature enables CONTINUE exception handlers " +
        "which are essential for cursor iteration with NOT FOUND conditions.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val SQL_SCRIPTING_CURSOR_ENABLED =
    buildConf("spark.sql.scripting.cursorEnabled")
      .internal()
      .doc("SQL Scripting CURSOR feature enables declarative cursors with " +
        "DECLARE CURSOR, OPEN, FETCH, and CLOSE statements.")
      .version("4.2.0")
      .booleanConf
      .createWithDefault(false)

  val SQL_STORED_PROCEDURE_ENABLED =
    buildConf("spark.sql.sqlStoredProcedure.enabled")
      .internal()
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .doc("When true, SQL stored procedures can be created and dropped with CREATE PROCEDURE " +
        "and DROP PROCEDURE; CREATE PROCEDURE also requires spark.sql.scripting.enabled. " +
        "Calling SQL stored procedures is not implemented yet. When false, both statements " +
        "fail with an error that SQL stored procedures are not supported.")
      .version("4.5.0")
      .booleanConf
      .createWithDefault(false)

  val CONCAT_BINARY_AS_STRING = buildConf("spark.sql.function.concatBinaryAsString")
    .doc("When this option is set to false and all inputs are binary, `functions.concat` returns " +
      "an output as binary. Otherwise, it returns as a string.")
    .version("2.3.0")
    .booleanConf
    .createWithDefault(false)

  val PARSE_SQL_ENABLED =
    buildConf("spark.sql.function.parseSql.enabled")
      .doc("When true, enables the parse_sql SQL function (PARSE and ANALYZE). ANALYZE can " +
        "resolve optional caller-supplied relations, variables, and parameter marker types. " +
        "This feature is under active development; the JSON contract may change across " +
        "releases while the flag remains off by default.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_KLL_MERGE_AGG_FIRST_INPUT_K =
    buildConf("spark.sql.legacy.kllMergeAgg.firstInputK")
      .internal()
      .doc("When true, kll_merge_agg_{bigint,float,double} without k keep the k of the first " +
        "input sketch that the aggregate reads, as in Spark 4.4 and earlier. When false, they " +
        "take the smallest k among the non-empty input sketches, or among all of them if every " +
        "one is empty, and k 200 with no non-NULL input.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val ELT_OUTPUT_AS_STRING = buildConf("spark.sql.function.eltOutputAsString")
    .doc("When this option is set to false and all inputs are binary, `elt` returns " +
      "an output as binary. Otherwise, it returns as a string.")
    .version("2.3.0")
    .booleanConf
    .createWithDefault(false)

  val VALIDATE_PARTITION_COLUMNS =
    buildConf("spark.sql.sources.validatePartitionColumns")
      .internal()
      .doc("When this option is set to true, partition column values will be validated with " +
        "user-specified schema. If the validation fails, a runtime exception is thrown. " +
        "When this option is set to false, the partition column value will be converted to null " +
        "if it can not be casted to corresponding user-specified schema.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(true)

  val CONTINUOUS_STREAMING_EPOCH_BACKLOG_QUEUE_SIZE =
    buildConf("spark.sql.streaming.continuous.epochBacklogQueueSize")
      .doc("The max number of entries to be stored in queue to wait for late epochs. " +
        "If this parameter is exceeded by the size of the queue, stream will stop with an error.")
      .version("3.0.0")
      .intConf
      .createWithDefault(10000)

  val CONTINUOUS_STREAMING_EXECUTOR_QUEUE_SIZE =
    buildConf("spark.sql.streaming.continuous.executorQueueSize")
      .internal()
      .doc("The size (measured in number of rows) of the queue used in continuous execution to" +
        " buffer the results of a ContinuousDataReader.")
      .version("2.3.0")
      .intConf
      .createWithDefault(1024)

  val CONTINUOUS_STREAMING_EXECUTOR_POLL_INTERVAL_MS =
    buildConf("spark.sql.streaming.continuous.executorPollIntervalMs")
      .internal()
      .doc("The interval at which continuous execution readers will poll to check whether" +
        " the epoch has advanced on the driver.")
      .version("2.3.0")
      .timeConf(TimeUnit.MILLISECONDS)
      .createWithDefault(100)

  val USE_V1_SOURCE_LIST = buildConf("spark.sql.sources.useV1SourceList")
    .internal()
    .doc("A comma-separated list of data source short names or fully qualified data source " +
      "implementation class names for which Data Source V2 code path is disabled. These data " +
      "sources will fallback to Data Source V1 code path.")
    .version("3.0.0")
    .stringConf
    .createWithDefault("avro,csv,json,kafka,orc,parquet,text")

  val ALLOW_EMPTY_SCHEMAS_FOR_WRITES = buildConf("spark.sql.legacy.allowEmptySchemaWrite")
    .internal()
    .doc("When this option is set to true, validation of empty or empty nested schemas that " +
      "occurs when writing into a FileFormat based data source does not happen.")
    .version("3.4.0")
    .booleanConf
    .createWithDefault(false)

  val DISABLED_V2_STREAMING_WRITERS = buildConf("spark.sql.streaming.disabledV2Writers")
    .doc("A comma-separated list of fully qualified data source register class names for which" +
      " StreamWriteSupport is disabled. Writes to these sources will fall back to the V1 Sinks.")
    .version("2.3.1")
    .stringConf
    .createWithDefault("")

  val DISABLED_V2_STREAMING_MICROBATCH_READERS =
    buildConf("spark.sql.streaming.disabledV2MicroBatchReaders")
      .internal()
      .doc(
        "A comma-separated list of fully qualified data source register class names for which " +
          "MicroBatchReadSupport is disabled. Reads from these sources will fall back to the " +
          "V1 Sources.")
      .version("2.4.0")
      .stringConf
      .createWithDefault("")

  val STREAMING_V2_COLUMN_PRUNING_ENABLED =
    buildConf("spark.sql.streaming.v2ColumnPruning.enabled")
      .doc("When true, the scan of a Data Source V2 streaming source whose table has the " +
        "capability STREAMING_COLUMN_PRUNING only reads the top-level columns that the streaming " +
        "query reads from it, which Spark takes from the plan of the query optimized when the " +
        "query starts, as it does for batch scans: Spark optimizes the query once more when it " +
        "starts, as it optimizes each micro-batch. A query that reads other columns of the " +
        "source later, for example, after the configuration of the optimizer changes in its " +
        "session, fails with STREAMING_SCAN_MISSING_COLUMNS. When false, the scan reads all the " +
        "columns of the source.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val STREAMING_V2_FILTER_PUSHDOWN_ENABLED =
    buildConf("spark.sql.streaming.v2FilterPushdown.enabled")
      .doc("When true, the scan of a Data Source V2 streaming source whose table has the " +
        "capability STREAMING_FILTER_PUSHDOWN gets the filters that the streaming query applies " +
        "to all the rows that it reads from the source, which Spark takes from the plan of the " +
        "query optimized when the query starts, as it does for batch scans: Spark optimizes the " +
        "query once more when it starts, as it optimizes each micro-batch, but without the rules " +
        "that infer filters. A scan builder whose filters may fail on some rows, as a cast does " +
        "with ANSI, gets the filters that the query applies before any other filter, in their " +
        "order, and then those that cannot fail that it applies wherever they are. The filters " +
        "on columns of floating types, of strings of a collation that is not binary, or of " +
        "structs, arrays or user-defined types with such values are not pushed down. The query " +
        "still applies the filters after the scan, and each micro-batch checks that its plan " +
        "applies them to all the rows that it reads from the source before it reads them. " +
        "Otherwise, as when the optimizer of a micro-batch rewrites a pushed filter in a way " +
        "that Spark cannot follow, the micro-batch fails with STREAMING_SCAN_FILTERS_CHANGED, " +
        "and so do the next ones: restart the query with this configuration set to false to " +
        "read the source with no filter. When false, the scan gets no filter.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val STREAMING_V2_SCAN_PUSHDOWN_FAIL_ON_ERROR =
    buildConf("spark.sql.streaming.v2ScanPushDown.failOnOptimizationError")
      .internal()
      .doc("When true, a failure of the optimization of a streaming query when it starts, which " +
        "finds what the scans of its Data Source V2 sources read, fails the query. When false, " +
        "the scans of its sources read all their columns with no filter instead, with a " +
        "warning. It is true in the tests of Spark.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(Utils.isTesting)

  val DISABLE_MAP_KEY_NORMALIZATION =
    buildConf("spark.sql.legacy.disableMapKeyNormalization")
      .internal()
      .doc("Disables key normalization when creating a map with `ArrayBasedMapBuilder`. When " +
        "set to `true` it will prevent key normalization when building a map, which will " +
        "allow for values such as `-0.0` and `0.0` to be present as distinct keys.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val FASTFAIL_ON_FILEFORMAT_OUTPUT =
    buildConf("spark.sql.execution.fastFailOnFileFormatOutput")
      .internal()
      .doc("Whether to fast fail task execution when writing output to FileFormat datasource. " +
        "If this is enabled, in `FileFormatWriter` we will catch `FileAlreadyExistsException` " +
        "and fast fail output task without further task retry. Only enabling this if you know " +
        "the `FileAlreadyExistsException` of the output task is unrecoverable, i.e., further " +
        "task attempts won't be able to success. If the `FileAlreadyExistsException` might be " +
        "recoverable, you should keep this as disabled and let Spark to retry output tasks. " +
        "This is disabled by default.")
      .version("3.0.2")
      .booleanConf
      .createWithDefault(false)

  object PartitionOverwriteMode extends Enumeration {
    val STATIC, DYNAMIC = Value
  }

  val PARTITION_OVERWRITE_MODE =
    buildConf("spark.sql.sources.partitionOverwriteMode")
      .doc("When INSERT OVERWRITE a partitioned data source table, we currently support 2 modes: " +
        "static and dynamic. In static mode, Spark deletes all the partitions that match the " +
        "partition specification(e.g. PARTITION(a=1,b)) in the INSERT statement, before " +
        "overwriting. In dynamic mode, Spark doesn't delete partitions ahead, and only overwrite " +
        "those partitions that have data written into it at runtime. By default we use static " +
        "mode to keep the same behavior of Spark prior to 2.3. Note that this config doesn't " +
        "affect Hive serde tables, as they are always overwritten with dynamic mode. This can " +
        "also be set as an output option for a data source using key partitionOverwriteMode " +
        "(which takes precedence over this setting), e.g. " +
        "dataframe.write.option(\"partitionOverwriteMode\", \"dynamic\").save(path)."
      )
      .version("2.3.0")
      .enumConf(PartitionOverwriteMode)
      .createWithDefault(PartitionOverwriteMode.STATIC)

  val INSERT_INTO_REPLACE_ON_ENABLED =
    buildConf("spark.sql.insertIntoReplaceOn.enabled")
      .doc("Enable the SQL syntax INSERT INTO ... REPLACE ON (...). " +
        "The command atomically inserts new rows into a table after deleting all existing rows " +
        "that match the new rows according to the specified matching condition. The " +
        "inserted rows are specified by a VALUES expression or the result of a query.")
      .version("4.2.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val INSERT_INTO_REPLACE_ON_BY_NAME_ENABLED =
    buildConf("spark.sql.insertIntoReplaceOnByName.enabled")
      .doc("Enable the SQL syntax INSERT INTO ... BY NAME REPLACE ON. " +
        "Allows using the BY NAME clause with INSERT INTO REPLACE ON.")
      .internal()
      .version("4.2.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val INSERT_INTO_REPLACE_USING_ENABLED =
    buildConf("spark.sql.insertIntoReplaceUsing.enabled")
      .doc("Enable the SQL syntax INSERT INTO ... REPLACE USING (...). " +
        "The command atomically inserts new rows into a table after deleting all existing rows " +
        "that match the new rows according to the key columns specified in the statement. The " +
        "inserted rows are specified by a VALUES expression or the result of a query.")
      .version("4.2.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val INSERT_INTO_REPLACE_USING_BY_NAME_ENABLED =
    buildConf("spark.sql.insertIntoReplaceUsingByName.enabled")
      .doc("Enable the SQL syntax INSERT INTO ... BY NAME REPLACE USING (...). " +
        "Allows using the BY NAME clause with INSERT INTO REPLACE USING.")
      .internal()
      .version("4.2.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val INSERT_INTO_REPLACE_WHERE_COLUMN_LIST_ENABLED =
    buildConf("spark.sql.insertIntoReplaceWhereColumnList.enabled")
      .doc("Enable the SQL syntax INSERT INTO ... (column_list) REPLACE WHERE (...). " +
        "Allows using a column list with INSERT INTO REPLACE WHERE.")
      .internal()
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val INSERT_COLUMN_LIST_DIFFERENT_ARITY_STRUCTS_RESOLVE_BY_POSITION =
    buildConf("spark.sql.insertInto.columnList.differentArityStructsResolveByPosition.enabled")
      .doc("When true, INSERT column lists resolve input and target structs with different field " +
        "counts by position.")
      .internal()
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val BIN_BY_ENABLED =
    buildConf("spark.sql.binByRelationOperator.enabled")
      .doc("Enable the BIN BY relation operator for aligning range-typed rows to " +
        "fixed-width bin boundaries.")
      .internal()
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val GAP_FILL_ENABLED =
    buildConf("spark.sql.gapFillRelationOperator.enabled")
      .doc("Gate for the GAP FILL relation operator, which is under development. When false, " +
        "GAP FILL queries are rejected during analysis.")
      .internal()
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val INTERPOLATE_FUNCTIONS_ENABLED =
    buildConf("spark.sql.interpolateFunctions.enabled")
      .doc("Gate for the INTERPOLATE_* window functions, which are under development. When " +
        "false, a call of one of them is rejected during analysis.")
      .internal()
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  object StoreAssignmentPolicy extends Enumeration {
    val ANSI, LEGACY, STRICT = Value
  }

  val STORE_ASSIGNMENT_POLICY =
    buildConf("spark.sql.storeAssignmentPolicy")
      .doc("When inserting a value into a column with different data type, Spark will perform " +
        "type coercion. Currently, we support 3 policies for the type coercion rules: ANSI, " +
        "legacy and strict. With ANSI policy, Spark performs the type coercion as per ANSI SQL. " +
        "In practice, the behavior is mostly the same as PostgreSQL. " +
        "It disallows certain unreasonable type conversions such as converting " +
        "`string` to `int` or `double` to `boolean`. " +
        "With legacy policy, Spark allows the type coercion as long as it is a valid `Cast`, " +
        "which is very loose. e.g. converting `string` to `int` or `double` to `boolean` is " +
        "allowed. It is also the only behavior in Spark 2.x and it is compatible with Hive. " +
        "With strict policy, Spark doesn't allow any possible precision loss or data truncation " +
        "in type coercion, e.g. converting `double` to `int` or `decimal` to `double` is " +
        "not allowed."
      )
      .version("3.0.0")
      .enumConf(StoreAssignmentPolicy)
      .createWithDefault(StoreAssignmentPolicy.ANSI)

  val FILE_SOURCE_INSERT_ENFORCE_NOT_NULL =
    buildConf("spark.sql.fileSource.insert.enforceNotNull")
      .doc("When true, Spark enforces NOT NULL constraints when inserting data into " +
        "file-based data source tables (e.g., Parquet, ORC, JSON), consistent with the " +
        "behavior for other data sources and V2 catalog tables. " +
        "When false (default), null values are silently accepted into NOT NULL columns.")
      .version("4.2.0")
      .booleanConf
      .createWithDefault(false)

  val ANSI_ENABLED = buildConf(SqlApiConfHelper.ANSI_ENABLED_KEY)
    .doc("When true, Spark SQL uses an ANSI compliant dialect instead of being Hive compliant. " +
      "For example, Spark will throw an exception at runtime instead of returning null results " +
      "when the inputs to a SQL operator/function are invalid. " +
      "For full details of this dialect, you can find them in the section \"ANSI Compliance\" of " +
      "Spark's documentation. Some ANSI dialect features may be not from the ANSI SQL " +
      "standard directly, but their behaviors align with ANSI SQL's style")
    .version("3.0.0")
    .booleanConf
    .createWithDefault(!sys.env.get("SPARK_ANSI_SQL_MODE").contains("false"))

  val ENFORCE_RESERVED_KEYWORDS = buildConf("spark.sql.ansi.enforceReservedKeywords")
    .doc(s"When true and '${ANSI_ENABLED.key}' is true, the Spark SQL parser enforces the ANSI " +
      "reserved keywords and forbids SQL queries that use reserved keywords as alias names " +
      "and/or identifiers for table, view, function, etc.")
    .version("3.3.0")
    .booleanConf
    .createWithDefault(false)

  val DOUBLE_QUOTED_IDENTIFIERS = buildConf("spark.sql.ansi.doubleQuotedIdentifiers")
    .doc(s"When true and '${ANSI_ENABLED.key}' is true, Spark SQL reads literals enclosed in " +
      "double quoted (\") as identifiers. When false they are read as string literals.")
    .version("3.4.0")
    .booleanConf
    .createWithDefault(false)

  val LEGACY_CONSECUTIVE_STRING_LITERALS =
    buildConf("spark.sql.legacy.consecutiveStringLiterals.enabled")
      .internal()
      .doc("When true, consecutive string literals separated by double quotes (e.g. 'a''b') will " +
        "be parsed as concatenated strings. This preserves pre-Spark 4.0 behavior where" +
        "'a''b' would be parsed as 'ab' instead of 'a'b'.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val ANSI_RELATION_PRECEDENCE = buildConf("spark.sql.ansi.relationPrecedence")
    .doc(s"When true and '${ANSI_ENABLED.key}' is true, JOIN takes precedence over comma when " +
      "combining relation. For example, `t1, t2 JOIN t3` should result to `t1 X (t2 X t3)`. If " +
      "the config is false, the result is `(t1 X t2) X t3`.")
    .version("3.4.0")
    .booleanConf
    .createWithDefault(false)

  val CHUNK_BASE64_STRING_ENABLED = buildConf("spark.sql.chunkBase64String.enabled")
    .doc("Whether to truncate string generated by the `Base64` function. When true, base64" +
      " strings generated by the base64 function are chunked into lines of at most 76" +
      " characters. When false, the base64 strings are not chunked.")
    .version("3.5.2")
    .booleanConf
    .createWithDefault(true)

  val ENABLE_DEFAULT_COLUMNS =
    buildConf("spark.sql.defaultColumn.enabled")
      .internal()
      .doc("When true, allow CREATE TABLE, REPLACE TABLE, and ALTER COLUMN statements to set or " +
        "update default values for specific columns. Following INSERT, MERGE, and UPDATE " +
        "statements may then omit these values and their values will be injected automatically " +
        "instead.")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(true)

  val DEFAULT_COLUMN_ALLOWED_PROVIDERS =
    buildConf("spark.sql.defaultColumn.allowedProviders")
      .internal()
      .doc("List of table providers wherein SQL commands are permitted to assign DEFAULT column " +
        "values. Comma-separated list, whitespace ignored, case-insensitive. If an asterisk " +
        "appears after any table provider in this list, any command may assign DEFAULT column " +
        "except `ALTER TABLE ... ADD COLUMN`. Otherwise, if no asterisk appears, all commands " +
        "are permitted. This is useful because in order for such `ALTER TABLE ... ADD COLUMN` " +
        "commands to work, the target data source must include support for substituting in the " +
        "provided values when the corresponding fields are not present in storage.")
      .version("3.4.0")
      .stringConf
      .createWithDefault("csv,json,orc,parquet")

  val JSON_GENERATOR_WRITE_NULL_IF_WITH_DEFAULT_VALUE =
    buildConf("spark.sql.jsonGenerator.writeNullIfWithDefaultValue")
      .internal()
      .doc("When true, when writing NULL values to columns of JSON tables with explicit DEFAULT " +
        "values using INSERT, UPDATE, or MERGE commands, never skip writing the NULL values to " +
        "storage, overriding spark.sql.jsonGenerator.ignoreNullFields or the ignoreNullFields " +
        "option. This can be useful to enforce that inserted NULL values are present in " +
        "storage to differentiate from missing data.")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(true)

  val ALWAYS_INLINE_COMMON_EXPR =
    buildConf("spark.sql.alwaysInlineCommonExpr")
      .internal()
      .doc("When true, always inline common expressions instead of using the WITH expression. " +
        "This may lead to duplicated expressions and the config should only be enabled if you " +
        "hit bugs caused by the WITH expression.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val USE_COMMON_EXPR_ID_FOR_ALIAS =
    buildConf("spark.sql.useCommonExprIdForAlias")
      .internal()
      .doc("When true, use the common expression ID for the alias when rewriting With " +
        "expressions. Otherwise, use the index of the common expression definition. When true " +
        "this avoids duplicate alias names, but is helpful to set to false for testing to ensure " +
        "that alias names are consistent.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val USE_NULLS_FOR_MISSING_DEFAULT_COLUMN_VALUES =
    buildConf("spark.sql.defaultColumn.useNullsForMissingDefaultValues")
      .internal()
      .doc("When true, and DEFAULT columns are enabled, allow INSERT INTO commands with user-" +
        "specified lists of fewer columns than the target table to behave as if they had " +
        "specified DEFAULT for all remaining columns instead, in order.")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(true)

  val GENERATED_COLUMN_ALLOW_NULLABLE_INGEST =
    buildConf("spark.sql.generatedColumn.allowNullableIngest.enabled")
      .doc("When true, writing to a table with generated columns allows omitting nullable " +
        "non-generated columns from the input. Missing nullable columns are filled with null. " +
        "When false, all non-generated columns must be provided.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val SKIP_TYPE_VALIDATION_ON_ALTER_PARTITION =
    buildConf("spark.sql.legacy.skipTypeValidationOnAlterPartition")
      .internal()
      .doc("When true, skip validation for partition spec in ALTER PARTITION. E.g., " +
        "`ALTER TABLE .. ADD PARTITION(p='a')` would work even the partition type is int. " +
        "Besides, this config will also be used to skip type validation on partition spec " +
        "when reading partitioned table. E.g., if the table partition spec is added without " +
        "type validation, it might not be read correctly with the type validation. " +
        s"When false, the behavior follows ${STORE_ASSIGNMENT_POLICY.key}")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(false)

  val SORT_BEFORE_REPARTITION =
    buildConf("spark.sql.execution.sortBeforeRepartition")
      .internal()
      .doc("When perform a repartition following a shuffle, the output row ordering would be " +
        "nondeterministic. If some downstream stages fail and some tasks of the repartition " +
        "stage retry, these tasks may generate different data, and that can lead to correctness " +
        "issues. Turn on this config to insert a local sort before actually doing repartition " +
        "to generate consistent repartition results. The performance of repartition() may go " +
        "down since we insert extra local sort before it.")
      .version("2.1.4")
      .booleanConf
      .createWithDefault(true)

  val NESTED_SCHEMA_PRUNING_ENABLED =
    buildConf("spark.sql.optimizer.nestedSchemaPruning.enabled")
      .internal()
      .doc("Prune nested fields from a logical relation's output which are unnecessary in " +
        "satisfying a query. This optimization allows columnar file format readers to avoid " +
        "reading unnecessary nested column data. Currently Parquet and ORC are the " +
        "data sources that implement this optimization.")
      .version("2.4.1")
      .booleanConf
      .createWithDefault(true)

  val DISABLE_HINTS =
    buildConf("spark.sql.optimizer.disableHints")
      .internal()
      .doc("When true, the optimizer will disable user-specified hints that are additional " +
        "directives for better planning of a query.")
      .version("3.1.0")
      .booleanConf
      .createWithDefault(false)

  val NESTED_PREDICATE_PUSHDOWN_FILE_SOURCE_LIST =
    buildConf("spark.sql.optimizer.nestedPredicatePushdown.supportedFileSources")
      .internal()
      .doc("A comma-separated list of data source short names or fully qualified data source " +
        "implementation class names for which Spark tries to push down predicates for nested " +
        "columns and/or names containing `dots` to data sources. This configuration is only " +
        "effective with file-based data sources in DSv1. Currently, Parquet and ORC implement " +
        "both optimizations. The other data sources don't support this feature yet. So the " +
        "default value is 'parquet,orc'.")
      .version("3.0.0")
      .stringConf
      .createWithDefault("parquet,orc")

  val STRUCT_PREDICATE_DECOMPOSE_ENABLED =
    buildConf("spark.sql.sources.structPredicateDecompose.enabled")
      .doc("When true, struct equality predicates (= and <=>) are decomposed into " +
        "field-level equality predicates for filter pushdown to data sources. The " +
        "decomposed predicates are pushed as additional hints for data skipping (e.g. " +
        "Parquet row-group filtering). The original struct predicate is always retained " +
        "as a post-scan filter for correctness.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val STRUCT_PREDICATE_DECOMPOSE_MAX_FIELDS =
    buildConf("spark.sql.sources.structPredicateDecompose.maxFields")
      .internal()
      .doc("The maximum number of leaf fields a struct type may have for its equality " +
        "predicates to be decomposed into field-level predicates for pushdown. Structs " +
        "exceeding this limit are not decomposed.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .intConf
      .checkValue(_ > 0, "The threshold must be positive.")
      .createWithDefault(100)

  val SERIALIZER_NESTED_SCHEMA_PRUNING_ENABLED =
    buildConf("spark.sql.optimizer.serializer.nestedSchemaPruning.enabled")
      .internal()
      .doc("Prune nested fields from object serialization operator which are unnecessary in " +
        "satisfying a query. This optimization allows object serializers to avoid " +
        "executing unnecessary nested expressions.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(true)

  val NESTED_PRUNING_ON_EXPRESSIONS =
    buildConf("spark.sql.optimizer.expression.nestedPruning.enabled")
      .internal()
      .doc("Prune nested fields from expressions in an operator which are unnecessary in " +
        "satisfying a query. Note that this optimization doesn't prune nested fields from " +
        "physical data source scanning. For pruning nested fields from scanning, please use " +
        "`spark.sql.optimizer.nestedSchemaPruning.enabled` config.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(true)

  val DECORRELATE_INNER_QUERY_ENABLED =
    buildConf("spark.sql.optimizer.decorrelateInnerQuery.enabled")
      .internal()
      .doc("Decorrelate inner query by eliminating correlated references and build domain joins.")
      .version("3.2.0")
      .booleanConf
      .createWithDefault(true)

  val DECORRELATE_SET_OPS_ENABLED =
    buildConf("spark.sql.optimizer.decorrelateSetOps.enabled")
      .internal()
      .doc("Decorrelate subqueries with correlation under set operators.")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(true)

  val DECORRELATE_LIMIT_ENABLED =
    buildConf("spark.sql.optimizer.decorrelateLimit.enabled")
      .internal()
      .doc("Decorrelate subqueries with correlation under LIMIT.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val DECORRELATE_OFFSET_ENABLED =
    buildConf("spark.sql.optimizer.decorrelateOffset.enabled")
      .internal()
      .doc("Decorrelate subqueries with correlation under LIMIT with OFFSET.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val DECORRELATE_LIMIT_OFFSET_LEGACY_INCORRECT_ORDER_HANDLING_ENABLED =
    buildConf("spark.sql.optimizer.decorrelateLimitOffsetLegacyIncorrectOrderHandling.enabled")
      .internal()
      .doc("If enabled, revert to the legacy incorrect behavior where the ORDER BY of a " +
        "correlated subquery with LIMIT (and optional OFFSET) whose predicates only reference " +
        "the outer table is dropped during decorrelation, turning ORDER BY ... LIMIT ... OFFSET " +
        "into an arbitrary LIMIT/OFFSET. When disabled (default), the ORDER BY is preserved so " +
        "the result is deterministic.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val DECORRELATE_UNION_OR_SET_OP_UNDER_LIMIT_ENABLED =
    buildConf("spark.sql.optimizer.decorrelateUnionOrSetOpUnderLimit.enabled")
      .internal()
      .doc("Decorrelate UNION or SET operation under LIMIT operator. If not enabled," +
        "revert to legacy incorrect behavior for certain subqueries with correlation under" +
        "UNION/SET operator with a LIMIT operator above it.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val DECORRELATE_EXISTS_IN_SUBQUERY_LEGACY_INCORRECT_COUNT_HANDLING_ENABLED =
    buildConf("spark.sql.optimizer.decorrelateExistsSubqueryLegacyIncorrectCountHandling.enabled")
      .internal()
      .doc("If enabled, revert to legacy incorrect behavior for certain EXISTS/IN subqueries " +
           "with COUNT or similar aggregates.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val DECORRELATE_SUBQUERY_LEGACY_INCORRECT_COUNT_HANDLING_ENABLED =
    buildConf("spark.sql.optimizer.decorrelateSubqueryLegacyIncorrectCountHandling.enabled")
      .internal()
      .doc("If enabled, revert to legacy incorrect behavior for certain subqueries with COUNT or " +
        "similar aggregates: see SPARK-43098.")
      .version("3.5.0")
      .booleanConf
      .createWithDefault(false)

  val DECORRELATE_INNER_QUERY_COUNT_BUG_EVAL_UDF_CONDITIONALLY_ENABLED =
    buildConf("spark.sql.optimizer.decorrelateInnerQuery.evalCountBugUdfConditionally.enabled")
      .internal()
      .doc("When true, a Python or external UDF in the zero-row result of a COUNT-bug rewrite " +
        "in DecorrelateInnerQuery is evaluated only for the outer rows that take that branch, " +
        "so such a UDF no longer runs (and possibly fails) on rows that have matching inner " +
        "rows. When false, revert to evaluating the UDF for every row, which can fail a query " +
        "that references the UDF's result only for rows without matching inner rows. Only " +
        "effective for the subqueries whose COUNT bug DecorrelateInnerQuery handles, which needs " +
        "'" + DECORRELATE_INNER_QUERY_ENABLED.key + "' to be true.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val DECORRELATE_SUBQUERY_PREVENT_CONSTANT_FOLDING_FOR_COUNT_BUG =
    buildConf("spark.sql.optimizer.decorrelateSubqueryPreventConstantHoldingForCountBug.enabled")
      .internal()
      .doc("If enabled, prevents constant folding in subqueries that contain" +
        " a COUNT-bug-susceptible Aggregate.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val PULL_OUT_NESTED_DATA_OUTER_REF_EXPRESSIONS_ENABLED =
    buildConf("spark.sql.optimizer.pullOutNestedDataOuterRefExpressions.enabled")
      .internal()
      .doc("Handle correlation over nested data extract expressions by pulling out the " +
        "expression into the outer plan. This enables correlation on map attributes for example.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val OPTIMIZE_ONE_ROW_RELATION_SUBQUERY =
    buildConf("spark.sql.optimizer.optimizeOneRowRelationSubquery")
      .internal()
      .doc("When true, the optimizer will inline subqueries with OneRowRelation as leaf nodes.")
      .version("3.2.0")
      .booleanConf
      .createWithDefault(true)

  val WRAP_EXISTS_IN_AGGREGATE_FUNCTION =
    buildConf("spark.sql.optimizer.wrapExistsInAggregateFunction")
      .internal()
      .doc("When true, the optimizer will wrap newly introduced `exists` attributes in an " +
      "aggregate function to ensure that Aggregate nodes preserve semantic invariant that each " +
      "variable among agg expressions appears either in grouping expressions or belongs to " +
      "and aggregate function.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val ALWAYS_INLINE_ONE_ROW_RELATION_SUBQUERY =
    buildConf("spark.sql.optimizer.optimizeOneRowRelationSubquery.alwaysInline")
      .internal()
      .doc(s"When true, the optimizer will always inline single row subqueries even if it " +
        "causes extra duplication. It only takes effect when " +
        s"${OPTIMIZE_ONE_ROW_RELATION_SUBQUERY.key} is set to true.")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(true)

  val PULL_HINTS_INTO_SUBQUERIES =
    buildConf("spark.sql.optimizer.pullHintsIntoSubqueries")
      .internal()
      .doc("Pull hints into subqueries in EliminateResolvedHint if enabled.")
      .booleanConf
      .createWithDefault(true)

  val TOP_K_SORT_FALLBACK_THRESHOLD =
    buildConf("spark.sql.execution.topKSortFallbackThreshold")
      .doc("In SQL queries with a SORT followed by a LIMIT like " +
          "'SELECT x FROM t ORDER BY y LIMIT m', if m is under this threshold, do a top-K sort" +
          " in memory, otherwise do a global sort which spills to disk if necessary.")
      .version("2.4.0")
      .intConf
      .createWithDefault(ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH)

  val PRUNE_FILTERS_CAN_PRUNE_STREAMING_SUBPLAN =
    buildConf("spark.sql.optimizer.pruneFiltersCanPruneStreamingSubplan")
      .internal()
      .doc("Allow PruneFilters to remove streaming subplans when we encounter a false filter. " +
        "This flag is to restore prior buggy behavior for broken pipelines.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val CAN_REMOVE_STREAMING_LIMIT =
    buildConf("spark.sql.optimizer.canRemoveStreamingLimit")
      .internal()
      .doc("Allow EliminateLimits to remove a limit over a streaming plan whose maximum number " +
        "of rows in a micro-batch is at most the limit, and ConvertToLocalRelation to evaluate " +
        "a limit over a streaming LocalRelation, such as the empty relation of a source " +
        "without data. The limit is a stateful operator, so the stateful operators of the " +
        "query can then change from one micro-batch to the next. This flag restores the prior " +
        "behavior: a streaming query restarted from a checkpoint written before this flag " +
        "existed reads it as true.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val PROPAGATE_EMPTY_RELATION_CAN_PRUNE_STREAMING_UNION_CHILDREN =
    buildConf("spark.sql.optimizer.propagateEmptyRelationCanPruneStreamingUnionChildren")
      .internal()
      .doc("Allow PropagateEmptyRelation to remove the empty children of a streaming Union, " +
        "such as a source without data in a micro-batch. This flag is to restore prior " +
        "behavior for streaming queries whose checkpoint was written with it.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_AGGREGATE =
    buildConf("spark.sql.optimizer.canPushStatefulJoinThroughStreamingAggregate")
      .internal()
      .doc("Allow PushDownLeftSemiAntiJoin to push a stream-stream join below a streaming " +
        "Aggregate when the join can be planned as a broadcast join. That depends on the size " +
        "of the right input in each micro-batch, so the stateful operators of the query can " +
        "change from one micro-batch to the next. This flag restores the prior behavior: a " +
        "streaming query restarted from a checkpoint written before this flag existed reads " +
        "it as true.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_UNION =
    buildConf("spark.sql.optimizer.canPushStatefulJoinThroughStreamingUnion")
      .internal()
      .doc("Allow PushDownLeftSemiAntiJoin and PushDownJoinThroughUnion to push a stream-stream " +
        "join below a streaming Union, which plans one stateful join per Union child. This " +
        "flag restores the prior behavior: a streaming query restarted from a checkpoint " +
        "written before this flag existed reads it as true.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val REMOVE_NOOP_UNION_CAN_REMOVE_STATEFUL_STREAMING_CHILDREN =
    buildConf("spark.sql.optimizer.removeNoopUnionCanRemoveStatefulStreamingChildren")
      .internal()
      .doc("Allow RemoveNoopUnion to remove a child of a streaming Union that holds a stateful " +
        "operator because it equals another child in a micro-batch in which the sources that " +
        "the two do not share have no data. Each such child owns its own state, so the " +
        "stateful operators of the query then change from one micro-batch to the next. When " +
        "false, the plan that " +
        "replaces a source without data in a micro-batch names its source, so that children " +
        "over different sources are not equal. This also keeps stateless children over " +
        "different sources from being merged, which does not change the rows, but can add " +
        "scans of a static table that they join. This flag " +
        "restores the prior behavior: a streaming query restarted from a checkpoint written " +
        "before this flag existed reads it as true.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val CAN_PUSH_STATEFUL_LEFT_SEMI_JOIN_THROUGH_STREAMING_UNION =
    buildConf("spark.sql.optimizer.canPushStatefulLeftSemiJoinThroughStreamingUnion")
      .internal()
      .doc("Allow PushDownLeftSemiAntiJoin to push a stream-stream left semi join below a " +
        "streaming Union of the user's plan, which plans one stateful join per Union child, " +
        "as Spark 4.3 does. Each join then drops late rows of its Union child, and evicts its " +
        "state, by that child's own watermark. A new query records false, and keeps one join, " +
        "when the right input of such a join can give different rows in each copy that the " +
        "joins would read, apart from the cases that Spark 4.3 also lets differ, such as a " +
        "limit, a sample or an order-dependent aggregate, which record true, or when a Union " +
        "input holds a stream-stream inner, left outer, right outer or full outer join, or a " +
        "static relation, also inside a subquery such as a LATERAL subquery, or a grouped " +
        "streaming aggregation, " +
        "including DISTINCT, while " +
        s"${CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_AGGREGATE.key} is true, or when " +
        s"${PROPAGATE_EMPTY_RELATION_CAN_PRUNE_STREAMING_UNION_CHILDREN.key} is true, which " +
        "removes a Union input without data in a micro-batch, or when the query has a " +
        "real-time trigger, or when the output watermark check of stream-stream joins " +
        "(STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF), which the first micro-batch runs " +
        "and which the query also runs on the plan that splits the join when it starts, " +
        "rejects that plan; when that check rejects the single join too, the first " +
        "micro-batch still fails. A split join that the watermark direction check of " +
        "stream-stream joins (STREAM_STREAM_JOIN_WATERMARK_DOES_NOT_BOUND_STATE) rejects " +
        "does not keep one join: the query fails. A query restarted from a checkpoint that " +
        "has a committed batch keeps the value that the checkpoint records, also with a " +
        "real-time trigger. A streaming query " +
        "restarted from a checkpoint written before this flag existed reads it as false and " +
        "keeps the plan that " +
        s"${CAN_PUSH_STATEFUL_JOIN_THROUGH_STREAMING_UNION.key} gives it.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  object Deprecated {
    val MAPRED_REDUCE_TASKS = "mapred.reduce.tasks"
  }

  object Replaced {
    val MAPREDUCE_JOB_REDUCES = "mapreduce.job.reduces"
  }

  val CSV_PARSER_COLUMN_PRUNING = buildConf("spark.sql.csv.parser.columnPruning.enabled")
    .internal()
    .doc("If it is set to true, column names of the requested schema are passed to CSV parser. " +
      "Other column values can be ignored during parsing even if they are malformed.")
    .version("2.4.0")
    .booleanConf
    .createWithDefault(true)

  val CSV_INPUT_BUFFER_SIZE = buildConf("spark.sql.csv.parser.inputBufferSize")
    .internal()
    .doc("If it is set, it configures the buffer size of CSV input during parsing. " +
      "It is the same as inputBufferSize option in CSV which has a higher priority. " +
      "Note that this is a workaround for the parsing library's regression, and this " +
      "configuration is internal and supposed to be removed in the near future.")
    .version("3.0.3")
    .intConf
    .createOptional

  val LEGACY_RESPECT_NULLABILITY_IN_TEXT_DATASET_CONVERSION =
    buildConf("spark.sql.legacy.respectNullabilityInTextDatasetConversion")
      .internal()
      .doc("When true, the nullability in the user-specified schema for " +
        "`DataFrameReader.schema(schema).json(jsonDataset)` and " +
        "`DataFrameReader.schema(schema).csv(csvDataset)` is respected. Otherwise, they are " +
        "turned to a nullable schema forcibly.")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(false)

  val REPL_EAGER_EVAL_ENABLED = buildConf("spark.sql.repl.eagerEval.enabled")
    .doc("Enables eager evaluation or not. When true, the top K rows of Dataset will be " +
      "displayed if and only if the REPL supports the eager evaluation. Currently, the " +
      "eager evaluation is supported in PySpark. For the notebooks like Jupyter, the HTML " +
      "table (generated by _repr_html_) will be returned. For plain Python REPL, the returned " +
      "outputs are formatted like dataframe.show().")
    .version("2.4.0")
    .booleanConf
    .createWithDefault(false)

  val REPL_EAGER_EVAL_MAX_NUM_ROWS = buildConf("spark.sql.repl.eagerEval.maxNumRows")
    .doc("The max number of rows that are returned by eager evaluation. This only takes " +
      s"effect when ${REPL_EAGER_EVAL_ENABLED.key} is set to true. The valid range of this " +
      "config is from 0 to (Int.MaxValue - 1), so the invalid config like negative and " +
      "greater than (Int.MaxValue - 1) will be normalized to 0 and (Int.MaxValue - 1).")
    .version("2.4.0")
    .intConf
    .createWithDefault(20)

  val REPL_EAGER_EVAL_TRUNCATE = buildConf("spark.sql.repl.eagerEval.truncate")
    .doc("The max number of characters for each cell that is returned by eager evaluation. " +
      s"This only takes effect when ${REPL_EAGER_EVAL_ENABLED.key} is set to true.")
    .version("2.4.0")
    .intConf
    .createWithDefault(20)

  val ARTIFACTS_SESSION_ISOLATION_ENABLED =
    buildConf("spark.sql.artifact.isolation.enabled")
      .internal()
      .doc("When enabled for a Spark Session, artifacts (such as JARs, files, archives) added to " +
        "this session are isolated from other sessions within the same Spark instance. When " +
        "disabled for a session, artifacts added to this session are visible to other sessions " +
        "that have this config disabled. This config can only be set during the creation of a " +
        "Spark Session and will have no effect when changed in the middle of session usage.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val ARTIFACTS_SESSION_ISOLATION_ALWAYS_APPLY_CLASSLOADER =
    buildConf("spark.sql.artifact.isolation.alwaysApplyClassloader")
      .internal()
      .doc("When enabled, the classloader holding per-session artifacts will always be applied " +
        "during SQL executions (useful for Spark Connect). When disabled, the classloader will " +
        "be applied only when any artifact is added to the session.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_LIST_ALL_SESSIONS_RESOURCES =
    buildConf("spark.sql.legacy.listAllSessionsResources")
      .internal()
      .doc("When true, LIST FILES, LIST JARS and LIST ARCHIVES list the files, jars and archives " +
        "of every session, as before Spark 4.5, also in a session whose artifacts are isolated. " +
        "When false, such a session lists those added to it and those added to the SparkContext " +
        "outside of any session.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val ARTIFACT_MANAGER_CACHE_STORAGE_LEVEL =
    buildConf("spark.sql.artifact.cacheStorageLevel")
      .internal()
      .doc("Storage level for cached blocks in artifact manager. Valid values are any " +
        "StorageLevel name (e.g., MEMORY_AND_DISK_SER, DISK_ONLY, MEMORY_ONLY, etc.).")
      .version("4.2.0")
      .stringConf
      .checkValue(v => Try(StorageLevel.fromString(v)).isSuccess, "Invalid StorageLevel")
      .createWithDefault("MEMORY_AND_DISK_SER")

  val FAST_HASH_AGGREGATE_MAX_ROWS_CAPACITY_BIT =
    buildConf("spark.sql.codegen.aggregate.fastHashMap.capacityBit")
      .internal()
      .doc("Capacity for the max number of rows to be held in memory " +
        "by the fast hash aggregate product operator. The bit is not for actual value, " +
        "but the actual numBuckets is determined by loadFactor " +
        "(e.g: default bit value 16 , the actual numBuckets is ((1 << 16) / 0.5).")
      .version("2.4.0")
      .intConf
      .checkValue(bit => bit >= 10 && bit <= 30, "The bit value must be in [10, 30].")
      .createWithDefault(16)

  val AVRO_COMPRESSION_CODEC = buildConf("spark.sql.avro.compression.codec")
    .doc("Compression codec used in writing of AVRO files. Supported codecs: " +
      "uncompressed, deflate, snappy, bzip2, xz and zstandard. Default codec is snappy.")
    .version("2.4.0")
    .stringConf
    .checkValues(Set("uncompressed", "deflate", "snappy", "bzip2", "xz", "zstandard"))
    .createWithDefault("snappy")

  val AVRO_DEFLATE_LEVEL = buildConf("spark.sql.avro.deflate.level")
    .doc("Compression level for the deflate codec used in writing of AVRO files. " +
      "Valid value must be in the range of from 1 to 9 inclusive or -1. " +
      "The default value is -1 which corresponds to 6 level in the current implementation.")
    .version("2.4.0")
    .intConf
    .checkValues((1 to 9).toSet + CodecFactory.DEFAULT_DEFLATE_LEVEL)
    .createWithDefault(CodecFactory.DEFAULT_DEFLATE_LEVEL)

  val AVRO_XZ_LEVEL = buildConf("spark.sql.avro.xz.level")
    .doc("Compression level for the xz codec used in writing of AVRO files. " +
      "Valid value must be in the range of from 1 to 9 inclusive " +
      "The default value is 6.")
    .version("4.0.0")
    .intConf
    .checkValue(v => v > 0 && v <= 9, "The value must be in the range of from 1 to 9 inclusive.")
    .createWithDefault(CodecFactory.DEFAULT_XZ_LEVEL)

  val AVRO_ZSTANDARD_LEVEL = buildConf("spark.sql.avro.zstandard.level")
    .doc("Compression level for the zstandard codec used in writing of AVRO files. ")
    .version("4.0.0")
    .intConf
    .createWithDefault(CodecFactory.DEFAULT_ZSTANDARD_LEVEL)

  val AVRO_ZSTANDARD_BUFFER_POOL_ENABLED = buildConf("spark.sql.avro.zstandard.bufferPool.enabled")
    .doc("If true, enable buffer pool of ZSTD JNI library when writing of AVRO files")
    .version("4.0.0")
    .booleanConf
    .createWithDefault(false)

  val LEGACY_SIZE_OF_NULL = buildConf("spark.sql.legacy.sizeOfNull")
    .internal()
    .doc(s"If it is set to false, or ${ANSI_ENABLED.key} is true, then size of null returns " +
      "null. Otherwise, it returns -1, which was inherited from Hive.")
    .version("2.4.0")
    .booleanConf
    .createWithDefault(true)

  val LEGACY_PARSE_NULL_PARTITION_SPEC_AS_STRING_LITERAL =
    buildConf("spark.sql.legacy.parseNullPartitionSpecAsStringLiteral")
      .internal()
      .doc("If it is set to true, `PARTITION(col=null)` is parsed as a string literal of its " +
        "text representation, e.g., string 'null', when the partition column is string type. " +
        "Otherwise, it is always parsed as a null literal in the partition spec.")
      .version("3.0.2")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_KEEP_PARTITION_SPEC_AS_STRING_LITERAL =
    buildConf("spark.sql.legacy.keepPartitionSpecAsStringLiteral")
      .internal()
      .doc("If it is set to true, `PARTITION(col=05)` is parsed as a string literal of its " +
        "text representation, e.g., string '05', when the partition column is string type. " +
        "Otherwise, it is always parsed as a numeric literal in the partition spec.")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_REPLACE_DATABRICKS_SPARK_AVRO_ENABLED =
    buildConf("spark.sql.legacy.replaceDatabricksSparkAvro.enabled")
      .internal()
      .doc("If it is set to true, the data source provider com.databricks.spark.avro is mapped " +
        "to the built-in but external Avro data source module for backward compatibility.")
      .version("2.4.0")
      .booleanConf
      .createWithDefault(true)

  val LEGACY_SETOPS_PRECEDENCE_ENABLED =
    buildConf("spark.sql.legacy.setopsPrecedence.enabled")
      .internal()
      .doc("When set to true and the order of evaluation is not specified by parentheses, the " +
        "set operations are performed from left to right as they appear in the query. When set " +
        "to false and order of evaluation is not specified by parentheses, INTERSECT operations " +
        "are performed before any UNION, EXCEPT and MINUS operations.")
      .version("2.4.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_EXPONENT_LITERAL_AS_DECIMAL_ENABLED =
    buildConf("spark.sql.legacy.exponentLiteralAsDecimal.enabled")
      .internal()
      .doc("When set to true, a literal with an exponent (e.g. 1E-30) would be parsed " +
        "as Decimal rather than Double.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_IDENTIFIER_CLAUSE_ONLY =
    buildConf("spark.sql.legacy.identifierClause")
      .internal()
      .doc("When set to false, IDENTIFIER('literal') is resolved to an identifier at parse time " +
        "anywhere identifiers can occur. When set to true, only the legacy " +
        " IDENTIFIER(constantExpr) clause is allowed, which evaluates the expression at analysis " +
        " and is limited to a narrow subset of scenarios.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED =
    buildConf("spark.sql.legacy.allowNegativeScaleOfDecimal")
      .internal()
      .doc("When set to true, negative scale of Decimal type is allowed. For example, " +
        "the type of number 1E10BD under legacy mode is DecimalType(2, -9), but is " +
        "Decimal(11, 0) in non legacy mode.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_BUCKETED_TABLE_SCAN_OUTPUT_ORDERING =
    buildConf("spark.sql.legacy.bucketedTableScan.outputOrdering")
      .internal()
      .doc("When true, the bucketed table scan will list files during planning to figure out the " +
        "output ordering, which is expensive and may make the planning quite slow.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_HAVING_WITHOUT_GROUP_BY_AS_WHERE =
    buildConf("spark.sql.legacy.parser.havingWithoutGroupByAsWhere")
      .internal()
      .doc("If it is set to true, the parser will treat HAVING without GROUP BY as a normal " +
        "WHERE, which does not follow SQL standard.")
      .version("2.4.1")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_ALLOW_EMPTY_STRING_IN_JSON =
    buildConf("spark.sql.legacy.json.allowEmptyString.enabled")
      .internal()
      .doc("When set to true, the parser of JSON data source treats empty strings as null for " +
        "some data types such as `IntegerType`.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_CREATE_EMPTY_COLLECTION_USING_STRING_TYPE =
    buildConf("spark.sql.legacy.createEmptyCollectionUsingStringType")
      .internal()
      .doc("When set to true, Spark returns an empty collection with `StringType` as element " +
        "type if the `array`/`map` function is called without any parameters. Otherwise, Spark " +
        "returns an empty collection with `NullType` as element type.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_ALLOW_UNTYPED_SCALA_UDF =
    buildConf("spark.sql.legacy.allowUntypedScalaUDF")
      .internal()
      .doc("When set to true, user is allowed to use org.apache.spark.sql.functions. " +
        "udf(f: AnyRef, dataType: DataType). Otherwise, an exception will be thrown at runtime.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_STATISTICAL_AGGREGATE =
    buildConf("spark.sql.legacy.statisticalAggregate")
      .internal()
      .doc("When set to true, statistical aggregate function returns Double.NaN " +
        "if divide by zero occurred during expression evaluation, otherwise, it returns null. " +
        "Before version 3.1.0, it returns NaN in divideByZero case by default.")
      .version("3.1.0")
      .booleanConf
      .createWithDefault(false)

  val TRUNCATE_TABLE_IGNORE_PERMISSION_ACL =
    buildConf("spark.sql.truncateTable.ignorePermissionAcl.enabled")
      .internal()
      .doc("When set to true, TRUNCATE TABLE command will not try to set back original " +
        "permission and ACLs when re-creating the table/partition paths.")
      .version("2.4.6")
      .booleanConf
      .createWithDefault(false)

  val NAME_NON_STRUCT_GROUPING_KEY_AS_VALUE =
    buildConf("spark.sql.legacy.dataset.nameNonStructGroupingKeyAsValue")
      .internal()
      .doc("When set to true, the key attribute resulted from running `Dataset.groupByKey` " +
        "for non-struct key type, will be named as `value`, following the behavior of Spark " +
        "version 2.4 and earlier.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_OBSERVE_METRICS_AGGREGATE_ALL_ATTEMPTS =
    buildConf("spark.sql.legacy.observeMetricsAggregateAllAttempts")
      .internal()
      .doc("When true, metrics produced by `Dataset.observe` aggregate values from all task " +
        "attempts. When false, only values from the last successful task attempts are used.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val MAX_TO_STRING_FIELDS = buildConf("spark.sql.debug.maxToStringFields")
    .doc("Maximum number of fields of sequence-like entries can be converted to strings " +
      "in debug output. Any elements beyond the limit will be dropped and replaced by a " +
      """ "... N more fields" placeholder.""")
    .version("3.0.0")
    .intConf
    .createWithDefault(25)

  val MAX_PLAN_STRING_LENGTH = buildConf("spark.sql.maxPlanStringLength")
    .doc("Maximum number of characters to output for a plan string.  If the plan is " +
      "longer, further output will be truncated.  The default setting always generates a full " +
      "plan.  Set this to a lower value such as 8k if plan strings are taking up too much " +
      "memory or are causing OutOfMemory errors in the driver or UI processes.")
    .version("3.0.0")
    .bytesConf(ByteUnit.BYTE)
    .checkValue(i => i >= 0 && i <= ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH, "Invalid " +
      "value for 'spark.sql.maxPlanStringLength'.  Length must be a valid string length " +
      "(nonnegative and shorter than the maximum size).")
    .createWithDefaultString(s"${ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH}")

  val MAX_METADATA_STRING_LENGTH = buildConf("spark.sql.maxMetadataStringLength")
    .doc("Maximum number of characters to output for a metadata string. e.g. " +
      "file location in `DataSourceScanExec`, every value will be abbreviated if exceed length.")
    .version("3.1.0")
    .intConf
    .checkValue(_ > 3, "This value must be bigger than 3.")
    .createWithDefault(100)

  val SET_COMMAND_REJECTS_SPARK_CORE_CONFS =
    buildConf("spark.sql.legacy.setCommandRejectsSparkCoreConfs")
      .internal()
      .doc("If it is set to true, SET command will fail when the key is registered as " +
        "a SparkConf entry.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(true)

  object TimestampTypes extends Enumeration {
    val TIMESTAMP_NTZ, TIMESTAMP_LTZ = Value
  }

  val TIMESTAMP_TYPE =
    buildConf("spark.sql.timestampType")
      .doc("Configures the default timestamp type of Spark SQL, including SQL DDL, Cast clause, " +
        "type literal and the schema inference of data sources. " +
        s"Setting the configuration as ${TimestampTypes.TIMESTAMP_NTZ} will " +
        "use TIMESTAMP WITHOUT TIME ZONE as the default type while putting it as " +
        s"${TimestampTypes.TIMESTAMP_LTZ} will use TIMESTAMP WITH LOCAL TIME ZONE. " +
        "Before the 3.4.0 release, Spark only supports the TIMESTAMP WITH " +
        "LOCAL TIME ZONE type.")
      .version("3.4.0")
      .enumConf(TimestampTypes)
      .createWithDefault(TimestampTypes.TIMESTAMP_LTZ)

  val DATETIME_JAVA8API_ENABLED = buildConf("spark.sql.datetime.java8API.enabled")
    .doc("If the configuration property is set to true, java.time.Instant and " +
      "java.time.LocalDate classes of Java 8 API are used as external types for " +
      "Catalyst's TimestampType and DateType. If it is set to false, java.sql.Timestamp " +
      "and java.sql.Date are used for the same purpose.")
    .version("3.0.0")
    .booleanConf
    .createWithDefault(false)

  val UI_EXPLAIN_MODE = buildConf("spark.sql.ui.explainMode")
    .doc("Configures the query explain mode used in the Spark SQL UI. The value can be 'none', " +
      "'simple', 'extended', 'codegen', 'cost', or 'formatted'. The default value is 'formatted'.")
    .version("3.1.0")
    .stringConf
    .transform(_.toUpperCase(Locale.ROOT))
    .checkValue(mode =>
      Set("NONE", "SIMPLE", "EXTENDED", "CODEGEN", "COST", "FORMATTED").contains(mode),
      "Invalid value for 'spark.sql.ui.explainMode'. Valid values are 'none', 'simple', " +
      "'extended', 'codegen', 'cost' and 'formatted'.")
    .createWithDefault("formatted")

  val SOURCES_BINARY_FILE_MAX_LENGTH = buildConf("spark.sql.sources.binaryFile.maxLength")
    .doc("The max length of a file that can be read by the binary file data source. " +
      "Spark will fail fast and not attempt to read the file if its length exceeds this value. " +
      "The theoretical max is Int.MaxValue, though VMs might implement a smaller max.")
    .version("3.0.0")
    .internal()
    .intConf
    .createWithDefault(Int.MaxValue)

  val LEGACY_CAST_DATETIME_TO_STRING =
    buildConf("spark.sql.legacy.typeCoercion.datetimeToString.enabled")
      .internal()
      .doc("If it is set to true, date/timestamp will cast to string in binary comparisons " +
        s"with String when ${ANSI_ENABLED.key} is false.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(false)

  val DEFAULT_CATALOG = buildConf("spark.sql.defaultCatalog")
    .doc("Name of the default catalog. This will be the current catalog if users have not " +
      "explicitly set the current catalog yet.")
    .version("3.0.0")
    .stringConf
    .createWithDefault(SESSION_CATALOG_NAME)

  val V2_SESSION_CATALOG_IMPLEMENTATION =
    buildConf(s"spark.sql.catalog.$SESSION_CATALOG_NAME")
      .doc("A catalog implementation that will be used as the v2 interface to Spark's built-in " +
        s"v1 catalog: $SESSION_CATALOG_NAME. This catalog shares its identifier namespace with " +
        s"the $SESSION_CATALOG_NAME and must be consistent with it; for example, if a table can " +
        s"be loaded by the $SESSION_CATALOG_NAME, this catalog must also return the table " +
        s"metadata. To delegate operations to the $SESSION_CATALOG_NAME, implementations can " +
        "extend 'CatalogExtension'. The value should be either 'builtin' which represents the " +
        "spark's builit-in V2SessionCatalog, or a fully qualified class name of the catalog " +
        "implementation.")
      .version("3.0.0")
      .stringConf
      .transform {
        case builtin if builtin.equalsIgnoreCase("builtin") => "builtin"
        case fullClassName => fullClassName
      }
      .createWithDefault("builtin")

  object MapKeyDedupPolicy extends Enumeration {
    val EXCEPTION, LAST_WIN = Value
  }

  val MAP_KEY_DEDUP_POLICY = buildConf("spark.sql.mapKeyDedupPolicy")
    .doc("The policy to deduplicate map keys in built-in functions: CreateMap, MapFromArrays, " +
      "MapFromEntries, StringToMap, MapConcat and TransformKeys, and in a map cast, unless " +
      "Spark knows that its key cast keeps distinct keys distinct, as for integral widening, " +
      "INT to DOUBLE or BOOLEAN to INT, or the keys cannot be compared, such as a struct with " +
      "a CALENDAR INTERVAL. It also applies in a cast from VARIANT to a map whose key " +
      "collation can make distinct strings equal, such as UTF8_LCASE, and in variant_get and " +
      "try_variant_get with such a map type. EXCEPTION fails the query " +
      "when duplicate keys are detected. LAST_WIN keeps the first of the equal keys with the " +
      "last inserted value.")
    .version("3.0.0")
    .enumConf(MapKeyDedupPolicy)
    .createWithDefault(MapKeyDedupPolicy.EXCEPTION)

  val LEGACY_CAST_MAP_ALLOW_DUPLICATE_KEYS =
    buildConf("spark.sql.legacy.castMapAllowDuplicateKeys")
      .internal()
      .doc("When true, a map cast keeps every entry, so a key cast that turns distinct keys " +
        "into equal ones, such as MAP<DOUBLE, INT> to MAP<INT, INT>, can return duplicate keys. " +
        "When false, a map cast applies spark.sql.mapKeyDedupPolicy unless Spark knows " +
        "that its key cast keeps distinct keys distinct or the keys cannot be compared. " +
        "The same holds for a cast from VARIANT to a map whose " +
        "key collation can make distinct strings equal, such as UTF8_LCASE, and for " +
        "variant_get and try_variant_get with such a map type: when true, they can return " +
        "duplicate keys.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_KEEP_NESTED_NOT_NULL_IN_INFERRED_VARIABLE_TYPE =
    buildConf("spark.sql.legacy.keepNestedNotNullInInferredVariableType")
      .internal()
      .doc("When true, a variable that is declared without a data type, and a variable of a FOR " +
        "loop, keeps the NOT NULL fields, array elements and map values of the type of its " +
        "default or column. Assigning a value with a NULL there fails. When false, all fields, " +
        "array elements and map values of such a variable can be NULL.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_LOOSE_UPCAST = buildConf("spark.sql.legacy.doLooseUpcast")
    .internal()
    .doc("When true, the upcast will be loose and allows string to atomic types.")
    .version("3.0.0")
    .booleanConf
    .createWithDefault(false)

  val LEGACY_CTE_PRECEDENCE_POLICY = buildConf("spark.sql.legacy.ctePrecedencePolicy")
    .internal()
    .doc("When LEGACY, outer CTE definitions takes precedence over inner definitions. If set to " +
      "EXCEPTION, AnalysisException is thrown while name conflict is detected in nested CTE. " +
      "The default is CORRECTED, inner CTE definitions take precedence. This config " +
      "will be removed in future versions and CORRECTED will be the only behavior.")
    .version("3.0.0")
    .enumConf(LegacyBehaviorPolicy)
    .createWithDefault(LegacyBehaviorPolicy.CORRECTED)

  val CTE_RECURSION_LEVEL_LIMIT = buildConf("spark.sql.cteRecursionLevelLimit")
    .internal()
    .doc("Maximum level of recursion that is allowed while executing a recursive CTE definition." +
      "If a query does not get exhausted before reaching this limit it fails. Use -1 for " +
      "unlimited.")
    .version("4.1.0")
    .intConf
    .createWithDefault(100)

  val CTE_RECURSION_ROW_LIMIT = buildConf("spark.sql.cteRecursionRowLimit")
    .internal()
    .doc("Maximum number of rows that can be returned when executing a recursive CTE definition." +
      "If a query does not get exhausted before reaching this limit it fails. Use -1 for " +
      "unlimited.")
    .version("4.1.0")
    .intConf
    .createWithDefault(1000000)

  val CTE_RECURSION_ANCHOR_ROWS_LIMIT_TO_CONVERT_TO_LOCAL_RELATION =
    buildConf("spark.sql.cteRecursionAnchorRowsLimitToConvertToLocalRelation")
      .internal()
      .doc("Maximum number of rows that the anchor in a recursive CTE can return for it to be" +
        "converted to a localRelation.")
      .version("4.1.0")
      .intConf
      .createWithDefault(100)

  val LEGACY_INLINE_CTE_IN_COMMANDS = buildConf("spark.sql.legacy.inlineCTEInCommands")
    .internal()
    .doc("If true, always inline the CTE relations for the queries in commands. This is the " +
      "legacy behavior which may produce incorrect results because Spark may evaluate a CTE " +
      "relation more than once, even if it's nondeterministic.")
    .version("4.0.0")
    .booleanConf
    .createWithDefault(false)

  val LEGACY_CTE_DUPLICATE_ATTRIBUTE_NAMES =
    buildConf("spark.sql.legacy.cteDuplicateAttributeNames")
      .internal()
      .doc("When true, CTE references sometimes (e.g., self-joins) may incorrectly unify column" +
        "names that differ only in casing (e.g., COLNAME and colname become the same). This is" +
        "the legacy behavior. When false, column name casing is preserved correctly.")
      .version("4.2.0")
      .booleanConf
      .createWithDefault(false)

  val REPLACE_CTE_REF_WITH_CTE_REUSE =
    buildConf("spark.sql.cteReuse.enabled")
      .internal()
      .doc("When true, a CTE definition marked forceSkipInline whose body the lowered plan of a " +
        "batch query holds two or more copies of is sealed for reuse: its references become " +
        "CTEReuseRelation nodes, planned as CTEReuseExchange. With " +
        "AQE on, the body is materialized once, through a single inner AdaptiveSparkPlanExec " +
        "that every reference reads; when a shared body cannot be planned adaptively, the " +
        "whole query runs without AQE. With AQE off, the copies are deduplicated by exchange " +
        "reuse, which is best effort: a miss is only detected, and logged or, under " +
        "spark.sql.cteReuse.failOnMissWithoutAQE, thrown. Such a definition can also pin its " +
        "partitioning. An ordinary retained or user MATERIALIZED CTE, like a forceSkipInline " +
        "CTE whose body the plan holds only one copy of, keeps its plain lowering, unless its " +
        "deterministic body equals the body of such a sealed CTE, or the body of such a sealed " +
        "CTE that does not pin its partitioning only selects it and the plan also reads it " +
        "elsewhere: it is then sealed with it and shares its single materialization. When " +
        "sealing these CTEs would leave one of them not sharing the materialization of a CTE " +
        "sealed on its own, the query is lowered again with every CTE sealed on its own kept " +
        "sealed, and only when one of them still does not share it does every such CTE of the " +
        "query keep its plain repartition. A CTE with a copy inside the recursive term of a " +
        "recursive CTE is never sealed, so the rewrites that term gets before every iteration " +
        "reach every copy; its copies elsewhere in the query are then deduplicated only by " +
        "exchange reuse. A CTE read inside the anchor of a recursive CTE is still sealed, " +
        "but the anchor runs in query executions of its own, so its copy there does not share " +
        "the query's materialization of that CTE. A " +
        "forceSkipInline CTE that pins a hash partitioning is repartitioned on its pin even " +
        "when it is not sealed. When false, forceSkipInline definitions are lowered like any " +
        "other retained CTE.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val FAIL_ON_CTE_REUSE_WITHOUT_AQE =
    buildConf("spark.sql.cteReuse.failOnMissWithoutAQE")
      .internal()
      .doc("When true, throw an error if guaranteed CTE shuffle reuse fails with AQE off, i.e. " +
        "two or more shuffles carrying the same cteId in their LOCAL_SHUFFLE_FOR_CTE origin " +
        "survive after ReuseExchangeAndSubquery (they were not deduplicated into a " +
        "ReusedExchangeExec). When false, only log the plan and the cteIds. The default is " +
        "false, in tests too; suites that check guaranteed reuse turn it on.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_CTE_SUBSTITUTE_DML_TARGET =
    buildConf("spark.sql.legacy.cteSubstituteDmlTarget")
      .internal()
      .doc("When true, the unqualified target of a DELETE, UPDATE or MERGE statement resolves " +
        "to a CTE of the same name in scope, as in Spark 4.3. A CTE whose body is a bare table " +
        "reference, such as `WITH t AS (TABLE other)`, then makes the statement modify the " +
        "table that the CTE reads instead of the table that the statement names, and Spark " +
        "loads that table as a read, without the write privileges of the statement. With any " +
        "other CTE body, UPDATE and MERGE fail. So does DELETE, unless the CTE body reduces to " +
        "a plain scan of a table that supports deletes by filter or truncation, such as " +
        "`SELECT * FROM other`: DELETE then deletes from or truncates that table using only its " +
        "own condition. When false, the target of these statements is never resolved against a " +
        "CTE, as the target of INSERT already is.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_TIME_PARSER_POLICY = buildConf(SqlApiConfHelper.LEGACY_TIME_PARSER_POLICY_KEY)
    .internal()
    .doc("When LEGACY, java.text.SimpleDateFormat is used for formatting and parsing " +
      "dates/timestamps in a locale-sensitive manner, which is the approach before Spark 3.0. " +
      "When set to CORRECTED, classes from java.time.* packages are used for the same purpose. " +
      "When set to EXCEPTION, RuntimeException is thrown when we will get different " +
      "results. The default is CORRECTED.")
    .version("3.0.0")
    .enumConf(LegacyBehaviorPolicy)
    .createWithDefault(LegacyBehaviorPolicy.CORRECTED)

  val LEGACY_ARRAY_EXISTS_FOLLOWS_THREE_VALUED_LOGIC =
    buildConf("spark.sql.legacy.followThreeValuedLogicInArrayExists")
      .internal()
      .doc("When true, the ArrayExists will follow the three-valued boolean logic.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(true)

  val ADDITIONAL_REMOTE_REPOSITORIES =
    buildConf("spark.sql.maven.additionalRemoteRepositories")
      .doc("A comma-delimited string config of the optional additional remote Maven mirror " +
        "repositories. This is only used for downloading Hive jars in IsolatedClientLoader " +
        "if the default Maven Central repo is unreachable. When spark.jars.ivySettings is " +
        "set, the repositories are added only if this configuration is explicitly set.")
      .version("3.0.0")
      .stringConf
      .createWithDefault(
        sys.env.getOrElse("DEFAULT_ARTIFACT_REPOSITORY",
          "https://maven-central.storage-download.googleapis.com/maven2/"))

  val LEGACY_FROM_DAYTIME_STRING =
    buildConf("spark.sql.legacy.fromDayTimeString.enabled")
      .internal()
      .doc("When true, the `from` bound is not taken into account in conversion of " +
        "a day-time string to an interval, and the `to` bound is used to skip " +
        "all interval units out of the specified range. If it is set to `false`, " +
        "`ParseException` is thrown if the input does not match to the pattern " +
        "defined by `from` and `to`.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_PROPERTY_NON_RESERVED =
    buildConf("spark.sql.legacy.notReserveProperties")
      .internal()
      .doc("When true, all database and table properties are not reserved and available for " +
        "create/alter syntaxes. But please be aware that the reserved properties will be " +
        "silently removed.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_ADD_SINGLE_FILE_IN_ADD_FILE =
    buildConf("spark.sql.legacy.addSingleFileInAddFile")
      .internal()
      .doc("When true, only a single file can be added using ADD FILE. If false, then users " +
        "can add directory by passing directory path to ADD FILE.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY =
    buildConf("spark.sql.legacy.parameterSubstitution.constantsOnly")
      .doc("When true, limits parameter substitution to constants in DML/queries only, " +
        "restoring the legacy behavior where parameter markers (? or :param) are only allowed " +
        "in contexts where constant literals are expected. When false (default), " +
        "parameter substitution is enabled everywhere a literal is supported, " +
        "allowing parameter markers in any literal context throughout SQL parsing.")
      .internal()
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_MSSQLSERVER_NUMERIC_MAPPING_ENABLED =
    buildConf("spark.sql.legacy.mssqlserver.numericMapping.enabled")
      .internal()
      .doc("When true, use legacy MsSqlServer TINYINT, SMALLINT and REAL type mapping.")
      .version("2.4.5")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_MSSQLSERVER_DATETIMEOFFSET_MAPPING_ENABLED =
    buildConf("spark.sql.legacy.mssqlserver.datetimeoffsetMapping.enabled")
      .internal()
      .doc("When true, DATETIMEOFFSET is mapped to StringType; otherwise, it is mapped to " +
        "TimestampType.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_MSSQLSERVER_BOOLEAN_IN_PUSHDOWN_ENABLED =
    buildConf("spark.sql.legacy.mssqlserver.booleanInPushdown.enabled")
      .internal()
      .doc("When true, for tables read through a JDBC catalog, boolean literals in IN are " +
        "pushed down to MsSqlServer as (1 = 1) and (1 = 0), which it rejects, and the filters " +
        "that hold an IN with a predicate operand and that Spark otherwise evaluates are pushed " +
        "down again. Otherwise, boolean literals in IN are pushed down as 1 and 0.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_MYSQL_BIT_ARRAY_MAPPING_ENABLED =
    buildConf("spark.sql.legacy.mysql.bitArrayMapping.enabled")
      .internal()
      .doc("When true, use LongType to represent MySQL BIT(n>1); otherwise, use BinaryType.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_MYSQL_TIMESTAMPNTZ_MAPPING_ENABLED =
    buildConf("spark.sql.legacy.mysql.timestampNTZMapping.enabled")
      .internal()
      .doc("When true, TimestampNTZType and MySQL TIMESTAMP can be converted bidirectionally. " +
        "For reading, MySQL TIMESTAMP is converted to TimestampNTZType when JDBC read option " +
        "preferTimestampNTZ is true. For writing, TimestampNTZType is converted to MySQL " +
        "TIMESTAMP; otherwise, DATETIME")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_MYSQL_TOP_N_OVER_GROUP_BY_EXPR_ENABLED =
    buildConf("spark.sql.legacy.mysql.topNOverGroupByExpr.enabled")
      .internal()
      .doc("When true, push ORDER BY ... LIMIT to MySQL on top of a pushed GROUP BY even when " +
        "a sort key is built over a GROUP BY expression, such as GROUP BY a + 1 ORDER BY " +
        "(a + 1) * 2. MySQL rejects such queries under the default ONLY_FULL_GROUP_BY mode.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_ORACLE_TIMESTAMP_MAPPING_ENABLED =
    buildConf("spark.sql.legacy.oracle.timestampMapping.enabled")
      .internal()
      .doc("When true, TimestampType maps to TIMESTAMP in Oracle; otherwise, " +
        "TIMESTAMP WITH LOCAL TIME ZONE.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_ORACLE_TIMESTAMP_NTZ_MAPPING_ENABLED =
    buildConf("spark.sql.legacy.oracle.timestampNTZMapping.enabled")
      .internal()
      .doc("When true, Oracle TIMESTAMP (and Oracle DATE when the driver default " +
        "oracle.jdbc.mapDateToTimestamp surfaces it as TIMESTAMP) is read per the JDBC read " +
        "option preferTimestampNTZ (TimestampType by default), preserving pre-Spark-4.4 " +
        "behavior. When false (default), it is read as TimestampNTZType, which faithfully " +
        "represents these zoneless Oracle types. The same flag governs the write path: when " +
        "false a TimestampNTZType column is written to Oracle zoneless via setObject, and when " +
        "true via a JVM-default-zone java.sql.Timestamp; the stored values may differ " +
        "depending on the JVM default time zone. The JDBC " +
        "options zonelessTimestampAsNTZ (type mapping) and " +
        "timestampNTZAsWallClock (read and write conversion) take precedence over this flag " +
        "when set. The flag is read at schema-resolution and write time, so a JDBC relation " +
        "whose schema was already resolved (e.g. a cached or metastore-registered table) must " +
        "be re-resolved for a change to take effect. Oracle DATE read as JDBC DATE " +
        "(oracle.jdbc.mapDateToTimestamp=false, mapped to DateType), TIMESTAMP WITH TIME ZONE, " +
        "and TIMESTAMP WITH LOCAL TIME ZONE are unaffected.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_ORACLE_NUMBER_MAPPING_ENABLED =
    buildConf("spark.sql.legacy.oracle.numberMapping.enabled")
      .internal()
      .doc("When true, Oracle bare NUMBER columns (no explicit precision/scale) are mapped " +
        "to DecimalType(38, 10), preserving the pre-Spark-4.4 behavior. When false (default), " +
        "they are mapped to DecimalType(38, 18) using DecimalType.DEFAULT_SCALE. The new " +
        "default preserves more fractional digits (18 vs 10) but reduces the integer range " +
        "from 28 to 20 digits; bare NUMBER values with more than 20 integer digits that " +
        "previously read correctly will raise NUMERIC_VALUE_OUT_OF_RANGE. Set to true to " +
        "restore the old mapping.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_DB2_TIMESTAMP_MAPPING_ENABLED =
    buildConf("spark.sql.legacy.db2.numericMapping.enabled")
      .internal()
      .doc("When true, SMALLINT maps to IntegerType in DB2; otherwise, ShortType" )
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_DB2_BOOLEAN_MAPPING_ENABLED =
    buildConf("spark.sql.legacy.db2.booleanMapping.enabled")
      .internal()
      .doc("When true, BooleanType maps to CHAR(1) in DB2; otherwise, BOOLEAN" )
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_POSTGRES_DATETIME_MAPPING_ENABLED =
    buildConf("spark.sql.legacy.postgres.datetimeMapping.enabled")
      .internal()
      .doc("When true, TimestampType maps to TIMESTAMP WITHOUT TIME ZONE in PostgreSQL for " +
        "writing; otherwise, TIMESTAMP WITH TIME ZONE. When true, TIMESTAMP WITH TIME ZONE " +
        "can be converted to TimestampNTZType when JDBC read option preferTimestampNTZ is " +
        "true; otherwise, converted to TimestampType regardless of preferTimestampNTZ.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_JDBC_ROUND_INTEGRAL_CAST_PUSHDOWN =
    buildConf("spark.sql.legacy.jdbc.roundIntegralCastPushdown.enabled")
      .internal()
      .doc("When true, casts pushed down to a JDBC data source compile to the SQL that Spark 4.4 " +
        "sent. A cast from a fractional type to an integral type then follows the database's own " +
        "semantics, so databases that round it return different results than Spark, which " +
        "truncates toward zero. Such casts are pushed down again to dialects that can't " +
        "truncate, and so are casts from datetime types to numeric types, although databases " +
        "convert them differently than Spark. Casts that the database rejects fail again, or, " +
        "in an aggregate, are evaluated by Spark.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_JDBC_TIME_MAPPING_ENABLED =
    buildConf("spark.sql.legacy.jdbc.timeMapping.enabled")
      .internal()
      .doc("When true, JDBC TIME columns are read as TimestampType (the legacy behavior), even " +
        "when spark.sql.timeType.enabled is true. This is an escape hatch for workloads that " +
        "rely on the old TIME-to-timestamp mapping. When false, JDBC TIME columns are read as " +
        "TimeType if spark.sql.timeType.enabled is true. Has no effect when " +
        "spark.sql.timeType.enabled is false.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_JDBC_SESSION_ZONE_TIMESTAMP_LITERAL =
    buildConf("spark.sql.legacy.jdbc.sessionZoneTimestampLiteral.enabled")
      .internal()
      .doc("When true, a TIMESTAMP literal pushed down to a JDBC source with " +
        s"${DATETIME_JAVA8API_ENABLED.key}=true is written as wall-clock time in the session " +
        "time zone (the legacy behavior), and the Oracle dialect leaves it unformatted. When " +
        "false, it is written in the JVM default time zone, the same as with " +
        s"${DATETIME_JAVA8API_ENABLED.key}=false. The SQL Server dialect writes such a " +
        "literal in the session time zone either way. When false and the session and JVM time " +
        "zones differ, a cast between a TIMESTAMP value and a STRING, DATE or TIMESTAMP_NTZ " +
        "value, in either direction, is not pushed down; when true, it is pushed down as before.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val PYTHON_FILTER_PUSHDOWN_ENABLED = buildConf("spark.sql.python.filterPushdown.enabled")
    .internal()
    .doc("When true, enable filter pushdown to Python datasource, at the cost of running " +
      "Python worker one additional time during planning.")
    .version("4.1.0")
    .booleanConf
    .createWithDefault(false)

  val PYTHON_LIMIT_PUSHDOWN_ENABLED = buildConf("spark.sql.python.limitPushdown.enabled")
    .internal()
    .doc("When true, enable limit pushdown to Python datasource. Pushing a limit runs a Python " +
      "worker during planning; for a limit-only scan this replaces the worker that plans a " +
      "plain read, while for a scan that also pushes down filters it runs in addition to " +
      "filter pushdown. Spark always applies the limit again after the scan, so a pushed limit " +
      "only lets the data source read less data.")
    .version("4.4.0")
    .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
    .booleanConf
    .createWithDefault(false)

  val PYTHON_WRITE_DISTRIBUTION_AND_ORDERING_ENABLED =
    buildConf("spark.sql.python.writeDistributionAndOrdering.enabled")
      .internal()
      .doc("When true, honor the distribution and ordering required by a Python datasource " +
        "writer, at the cost of running the Python worker one additional time during planning. " +
        "Applies to batch writes only. When false, a batch write fails if its writer overrides " +
        "any of the requirement methods.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val PYTHON_EXTERNAL_LOOKUP_ENABLED = buildConf("spark.sql.python.externalLookup.enabled")
    .internal()
    .doc("When true, a Python data source that implements DataSource.lookupReader() reports " +
      "the EXTERNAL_LOOKUP table capability, so that Spark can read it by lookups as the " +
      "static side of a stream-static join. A data source that implements lookupReader() but " +
      "not reader() is then lookup-only. When false, Python data sources report the same " +
      "capabilities as without lookup support. Whether a data source implements " +
      "lookupReader() and reader() is found on its class when it is registered, so telling its " +
      "capabilities starts no Python process.")
    .version("4.5.0")
    .withBindingPolicy(ConfigBindingPolicy.SESSION)
    .booleanConf
    .createWithDefault(true)

  val NATIVE_DATA_SOURCE_PATHS = buildConf("spark.sql.dataSource.native.paths")
    .doc("Comma-separated list of native data source packages (.sparkpkg files), and of " +
      "directories that contain them, on the local file system of the driver. Spark adds a " +
      "package to the artifacts of the session when one of its data sources is used, so that " +
      "the executors get it too. Packages added with spark.addArtifact take precedence over " +
      "these packages, which take precedence over the native data source libraries installed " +
      "in the native library path. See spark.sql.dataSource.native.enabled.")
    .version("4.4.0")
    .withBindingPolicy(ConfigBindingPolicy.SESSION)
    .stringConf
    .toSequence
    .createWithDefault(Nil)

  val NATIVE_DATA_SOURCE_FILTER_PUSHDOWN_ENABLED =
    buildConf("spark.sql.dataSource.native.filterPushdown.enabled")
      .doc("When true, Spark passes to native data sources the domains of the columns that the " +
        "filters of a batch scan constrain, the values that these columns can have in the rows " +
        "that match, so that a data source can skip data. Spark evaluates the filters after " +
        "reading anyway, so turning it off only makes a data source read more data, for example " +
        "to check whether a data source skips data that it must read.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val CSV_FILTER_PUSHDOWN_ENABLED = buildConf("spark.sql.csv.filterPushdown.enabled")
    .doc("When true, enable filter pushdown to CSV datasource.")
    .version("3.0.0")
    .booleanConf
    .createWithDefault(true)

  val JSON_FILTER_PUSHDOWN_ENABLED = buildConf("spark.sql.json.filterPushdown.enabled")
    .doc("When true, enable filter pushdown to JSON datasource.")
    .version("3.1.0")
    .booleanConf
    .createWithDefault(true)

  val AVRO_FILTER_PUSHDOWN_ENABLED = buildConf("spark.sql.avro.filterPushdown.enabled")
    .doc("When true, enable filter pushdown to Avro datasource.")
    .version("3.1.0")
    .booleanConf
    .createWithDefault(true)

  val JSON_ENABLE_PARTIAL_RESULTS =
    buildConf("spark.sql.json.enablePartialResults")
      .internal()
      .doc("When set to true, enables partial results for structs, maps, and arrays in JSON " +
        "when one or more fields do not match the schema")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(true)

  val JSON_EXACT_STRING_PARSING =
    buildConf("spark.sql.json.enableExactStringParsing")
      .internal()
      .doc("When set to true, string columns extracted from JSON objects will be extracted " +
        "exactly as they appear in the input string, with no changes")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val JSON_STREAM_MULTILINE_TOP_LEVEL_ARRAY =
    buildConf("spark.sql.json.enableStreamingTopLevelArray")
      .doc("When true, multiline JSON file reads stream the elements of a top-level array one at " +
        "a time instead of materializing the entire array before returning rows. This applies " +
        "only to reads into a struct schema that take top-level arrays as structs, and has no " +
        "effect on reads using the `singleVariantColumn` or `explodeEmbeddedArray` option. " +
        "Streaming also makes an array element, rather than the whole document, the record " +
        "that a parse mode applies to, since rows already emitted cannot be withdrawn: " +
        "PERMISSIVE fills the corrupt record column for the malformed element only, leaving " +
        "it null on the valid rows of the same document, and DROPMALFORMED drops that " +
        "element rather than the whole document. An element whose failure leaves the parser " +
        "at an unknown position, such as a nested value of the wrong shape, still ends the " +
        "document, as does a failure outside any element, such as a syntax error between two " +
        "elements or a missing closing bracket. It can be overwritten by the JSON option " +
        "`enableStreamingTopLevelArray`.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val JSON_USE_UNSAFE_ROW =
    buildConf("spark.sql.json.useUnsafeRow")
      .doc("When set to true, use UnsafeRow to represent struct result in the JSON parser. It " +
        "can be overwritten by the JSON option `useUnsafeRow`.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val VARIANT_ALLOW_DUPLICATE_KEYS =
    buildConf("spark.sql.variant.allowDuplicateKeys")
      .internal()
      .doc("When set to false, parsing variant from JSON will throw an error if there are " +
        "duplicate keys in the input JSON object. When set to true, the parser will keep the " +
        "last occurrence of all fields with the same key.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val VARIANT_VALIDATE_UNICODE_IN_JSON_PARSING =
    buildConf("spark.sql.variant.validateUnicodeInJsonParsing")
      .internal()
      .doc("When true, parsing variant from JSON rejects strings that contain unpaired UTF-16 " +
        "surrogate code units (such as a lone high surrogate like \\uD835), which are invalid " +
        "per RFC 8259 section 7. When false, restores the legacy permissive behavior in which " +
        "the unpaired surrogate is silently replaced by the Unicode replacement character " +
        "during UTF-8 encoding, causing data corruption that diverges from strict JSON parsers.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL =
    buildConf("spark.sql.legacy.variantPathBackslashAsLiteral")
      .internal()
      .doc("When true, backslashes in quoted Variant path keys are treated as literal " +
        "characters, and the inferred column name of a Variant colon path ignores a bracket " +
        "key '*' and the whitespace before a bracket key, restoring the behavior before " +
        "Spark 4.4. When false, quoted keys decode recognized JSONPath escape sequences.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_VARIANT_CAST_ALLOW_NON_NULLABLE_TARGET =
    buildConf("spark.sql.legacy.variant.allowCastToNonNullableTarget")
      .internal()
      .doc("When true, a cast from VARIANT to a type with a non-nullable nested struct field, " +
        "or a non-nullable array element or map value of a type other than VARIANT, is " +
        "accepted, and a missing key, a JSON null in a slot whose type is not VARIANT, or under " +
        "TRY_CAST a value that fails to cast then puts NULL in that non-nullable slot. A FILE in " +
        "a non-nullable slot is rejected whatever this setting. When false, such a cast fails " +
        "analysis.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val VARIANT_ALLOW_READING_SHREDDED =
    buildConf("spark.sql.variant.allowReadingShredded")
      .internal()
      .doc("When true, the Parquet reader is allowed to read shredded or unshredded variant. " +
        "When false, it only reads unshredded variant.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val PUSH_VARIANT_INTO_SCAN =
    buildConf("spark.sql.variant.pushVariantIntoScan")
      .internal()
      .doc("When true, replace variant type in the scan schema with a struct containing " +
        "requested fields.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val PUSH_VARIANT_INTO_SCAN_PULL_OUT_EXTRACTIONS =
    buildConf("spark.sql.variant.pushVariantIntoScan.pullOutExtractions")
      .internal()
      .doc("When true, extend variant field pushdown to extractions used inside aggregate " +
        "functions, join conditions, sort keys, and projections above joins (including through " +
        "chained joins), so that only the requested fields are read from the scan for these " +
        "cases too instead of the whole variant column. Has no effect unless " +
        "spark.sql.variant.pushVariantIntoScan is also true.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val PUSH_VARIANT_INTO_SCAN_DEFER_CAST_ERROR =
    buildConf("spark.sql.variant.pushVariantIntoScan.deferCastError")
      .internal()
      .doc("When true, strict variant casts that get pushed into the scan are wrapped with a " +
        "per-row cast-error companion column (nullable string) so that the cast error is only " +
        "raised when the row is consumed by the user expression. Without this flag, the cast is " +
        "always evaluated and any failure raises immediately, even when the surrounding " +
        "expression would not have consumed the failing row. This also allows throwable variant " +
        "extractions to be hoisted across joins while preserving their original error timing.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val VARIANT_WRITE_SHREDDING_ENABLED =
    buildConf("spark.sql.variant.writeShredding.enabled")
      .internal()
      .doc("When true, the Parquet writer is allowed to write shredded variant. ")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val VARIANT_FORCE_SHREDDING_SCHEMA_FOR_TEST =
    buildConf("spark.sql.variant.forceShreddingSchemaForTest")
      .internal()
      .doc("FOR INTERNAL TESTING ONLY. Sets shredding schema for Variant.")
      .version("4.0.0")
      .stringConf
      .createWithDefault("")

  val VARIANT_SHREDDING_MAX_SCHEMA_WIDTH =
    buildConf("spark.sql.variant.shredding.maxSchemaWidth")
      .internal()
      .doc("Maximum number of shredded fields to create when inferring a schema for Variant")
      .version("4.1.0")
      .intConf
      .createWithDefault(300)

  val VARIANT_SHREDDING_MAX_SCHEMA_DEPTH =
    buildConf("spark.sql.variant.shredding.maxSchemaDepth")
      .internal()
      .doc("Maximum depth in Variant value to traverse when inferring a schema. " +
           "Any array/object below this depth will be shredded as a single binary.")
      .version("4.1.0")
      .intConf
      .createWithDefault(50)

  val VARIANT_INFER_SHREDDING_SCHEMA =
    buildConf("spark.sql.variant.inferShreddingSchema")
      .internal()
      .doc("Infer shredding schema when writing Variant columns in Parquet tables.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  val VARIANT_SHREDDED_PREDICATE_PUSHDOWN_ENABLED =
    buildConf("spark.sql.variant.shreddedPredicatePushdown.enabled")
      .internal()
      .doc("When true, comparison predicates on shredded Variant fields produced by " +
        "PushVariantIntoScan (e.g. variant_get(v, '$.a', 'bigint') > 999) are pushed to Parquet " +
        "as a predicate on the physical shredded typed_value leaf column, guarded so that a row " +
        "group is skipped only when the leaf min/max cannot match AND every value for the path " +
        "is provably in the typed leaf (either every untyped residual value column along the " +
        "path is entirely null, or the leaf column itself has no nulls). This enables row-group " +
        "skipping for shredded Variant columns while never dropping rows that fall back to an " +
        "untyped residual. The benefit depends on the data layout, like any Parquet min/max " +
        "skipping: it helps most when the data is sorted on the filtered field (so each row " +
        "group covers a narrow value range) and a file holds many row groups; unsorted data or " +
        "a single row group per file gains little. Has no effect unless the Parquet column is " +
        "shredded and spark.sql.variant.pushVariantIntoScan is also true. It also does not fire " +
        "for a strict cast to a non-string type when " +
        "spark.sql.variant.pushVariantIntoScan.deferCastError is true (the extraction is wrapped " +
        "in UnwrapVariantCastError and is not translated to a pushable filter); try_variant_get " +
        "and string targets are unaffected. Results are unaffected either way; this only " +
        "controls whether row groups can be skipped.")
      .version("4.4.0")
      // Physical scan optimization only: it changes which Parquet row groups are read, not the
      // resolved plan of a view/UDF/procedure body, so it does not participate in binding.
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val LEGACY_CSV_ENABLE_DATE_TIME_PARSING_FALLBACK =
    buildConf("spark.sql.legacy.csv.enableDateTimeParsingFallback")
      .internal()
      .doc("When true, enable legacy date/time parsing fallback in CSV")
      .version("3.4.0")
      .booleanConf
      .createOptional

  val LEGACY_JSON_ENABLE_DATE_TIME_PARSING_FALLBACK =
    buildConf("spark.sql.legacy.json.enableDateTimeParsingFallback")
      .internal()
      .doc("When true, enable legacy date/time parsing fallback in JSON")
      .version("3.4.0")
      .booleanConf
      .createOptional

  val ADD_PARTITION_BATCH_SIZE =
    buildConf("spark.sql.addPartitionInBatch.size")
      .internal()
      .doc("The number of partitions to be handled in one turn when use " +
        "`AlterTableAddPartitionCommand` or `RepairTableCommand` to add partitions into table. " +
        "The smaller batch size is, the less memory is required for the real handler, e.g. " +
        "Hive Metastore.")
      .version("3.0.0")
      .intConf
      .checkValue(_ > 0, "The value of spark.sql.addPartitionInBatch.size must be positive")
      .createWithDefault(100)

  val LEGACY_ALLOW_HASH_ON_MAPTYPE = buildConf("spark.sql.legacy.allowHashOnMapType")
    .internal()
    .doc("When set to true, hash expressions can be applied on elements of MapType. Otherwise, " +
      "an analysis exception will be thrown.")
    .version("3.0.0")
    .booleanConf
    .createWithDefault(false)

  val LEGACY_INTEGER_GROUPING_ID =
    buildConf("spark.sql.legacy.integerGroupingId")
      .internal()
      .doc("When true, grouping_id() returns int values instead of long values.")
      .version("3.1.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_GROUPING_ID_WITH_APPENDED_USER_GROUPBY =
    buildConf("spark.sql.legacy.groupingIdWithAppendedUserGroupBy")
      .internal()
      .doc("When true, grouping_id() returns values based on grouping set columns plus " +
        "user-given group-by expressions order like Spark 3.2.0, 3.2.1, 3.2.2, and 3.3.0.")
      .version("3.2.3")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_PARQUET_NANOS_AS_LONG = buildConf("spark.sql.legacy.parquet.nanosAsLong")
    .internal()
    .doc("When true, the Parquet's nanos precision timestamps are converted to SQL long values.")
    .version("3.2.4")
    .booleanConf
    .createWithDefault(false)

  val PARQUET_INT96_REBASE_MODE_IN_WRITE =
    buildConf("spark.sql.parquet.int96RebaseModeInWrite")
      .internal()
      .doc("When LEGACY, Spark will rebase INT96 timestamps from Proleptic Gregorian calendar to " +
        "the legacy hybrid (Julian + Gregorian) calendar when writing Parquet files. " +
        "When CORRECTED, Spark will not do rebase and write the timestamps as it is. " +
        "When EXCEPTION, Spark will fail the writing if it sees ancient " +
        "timestamps that are ambiguous between the two calendars.")
      .version("3.1.0")
      .enumConf(LegacyBehaviorPolicy)
      .createWithDefault(LegacyBehaviorPolicy.CORRECTED)

  val PARQUET_REBASE_MODE_IN_WRITE =
    buildConf("spark.sql.parquet.datetimeRebaseModeInWrite")
      .internal()
      .doc("When LEGACY, Spark will rebase dates/timestamps from Proleptic Gregorian calendar " +
        "to the legacy hybrid (Julian + Gregorian) calendar when writing Parquet files. " +
        "When CORRECTED, Spark will not do rebase and write the dates/timestamps as it is. " +
        "When EXCEPTION, Spark will fail the writing if it sees " +
        "ancient dates/timestamps that are ambiguous between the two calendars. " +
        "This config influences on writes of the following parquet logical types: DATE, " +
        "TIMESTAMP_MILLIS, TIMESTAMP_MICROS. The INT96 type has the separate config: " +
        s"${PARQUET_INT96_REBASE_MODE_IN_WRITE.key}.")
      .version("3.0.0")
      .enumConf(LegacyBehaviorPolicy)
      .createWithDefault(LegacyBehaviorPolicy.CORRECTED)

  val PARQUET_INT96_REBASE_MODE_IN_READ =
    buildConf("spark.sql.parquet.int96RebaseModeInRead")
      .internal()
      .doc("When LEGACY, Spark will rebase INT96 timestamps from the legacy hybrid (Julian + " +
        "Gregorian) calendar to Proleptic Gregorian calendar when reading Parquet files. " +
        "When CORRECTED, Spark will not do rebase and read the timestamps as it is. " +
        "When EXCEPTION, Spark will fail the reading if it sees ancient " +
        "timestamps that are ambiguous between the two calendars. This config is only effective " +
        "if the writer info (like Spark, Hive) of the Parquet files is unknown.")
      .version("3.1.0")
      .enumConf(LegacyBehaviorPolicy)
      .createWithDefault(LegacyBehaviorPolicy.CORRECTED)

  val PARQUET_REBASE_MODE_IN_READ =
    buildConf("spark.sql.parquet.datetimeRebaseModeInRead")
      .internal()
      .doc("When LEGACY, Spark will rebase dates/timestamps from the legacy hybrid (Julian + " +
        "Gregorian) calendar to Proleptic Gregorian calendar when reading Parquet files. " +
        "When CORRECTED, Spark will not do rebase and read the dates/timestamps as it is. " +
        "When EXCEPTION, Spark will fail the reading if it sees " +
        "ancient dates/timestamps that are ambiguous between the two calendars. This config is " +
        "only effective if the writer info (like Spark, Hive) of the Parquet files is unknown. " +
        "This config influences on reads of the following parquet logical types: DATE, " +
        "TIMESTAMP_MILLIS, TIMESTAMP_MICROS. The INT96 type has the separate config: " +
        s"${PARQUET_INT96_REBASE_MODE_IN_READ.key}.")
      .version("3.0.0")
      .withAlternative("spark.sql.legacy.parquet.datetimeRebaseModeInRead")
      .enumConf(LegacyBehaviorPolicy)
      .createWithDefault(LegacyBehaviorPolicy.CORRECTED)

  val AVRO_REBASE_MODE_IN_WRITE =
    buildConf("spark.sql.avro.datetimeRebaseModeInWrite")
      .internal()
      .doc("When LEGACY, Spark will rebase dates/timestamps from Proleptic Gregorian calendar " +
        "to the legacy hybrid (Julian + Gregorian) calendar when writing Avro files. " +
        "When CORRECTED, Spark will not do rebase and write the dates/timestamps as it is. " +
        "When EXCEPTION, Spark will fail the writing if it sees " +
        "ancient dates/timestamps that are ambiguous between the two calendars.")
      .version("3.0.0")
      .enumConf(LegacyBehaviorPolicy)
      .createWithDefault(LegacyBehaviorPolicy.CORRECTED)

  val AVRO_REBASE_MODE_IN_READ =
    buildConf("spark.sql.avro.datetimeRebaseModeInRead")
      .internal()
      .doc("When LEGACY, Spark will rebase dates/timestamps from the legacy hybrid (Julian + " +
        "Gregorian) calendar to Proleptic Gregorian calendar when reading Avro files. " +
        "When CORRECTED, Spark will not do rebase and read the dates/timestamps as it is. " +
        "When EXCEPTION, Spark will fail the reading if it sees " +
        "ancient dates/timestamps that are ambiguous between the two calendars. This config is " +
        "only effective if the writer info (like Spark, Hive) of the Avro files is unknown.")
      .version("3.0.0")
      .enumConf(LegacyBehaviorPolicy)
      .createWithDefault(LegacyBehaviorPolicy.CORRECTED)

  val SCRIPT_TRANSFORMATION_EXIT_TIMEOUT =
    buildConf("spark.sql.scriptTransformation.exitTimeoutInSeconds")
      .internal()
      .doc("Timeout for executor to wait for the termination of transformation script when EOF.")
      .version("3.0.0")
      .timeConf(TimeUnit.SECONDS)
      .checkValue(_ > 0, "The timeout value must be positive")
      .createWithDefault(10L)

  val COALESCE_BUCKETS_IN_JOIN_ENABLED =
    buildConf("spark.sql.bucketing.coalesceBucketsInJoin.enabled")
      .doc("When true, if two bucketed tables with the different number of buckets are joined, " +
        "the side with a bigger number of buckets will be coalesced to have the same number " +
        "of buckets as the other side. Bigger number of buckets is divisible by the smaller " +
        "number of buckets. Bucket coalescing is applied to sort-merge joins and " +
        "shuffled hash join. Note: Coalescing bucketed table can avoid unnecessary shuffling " +
        "in join, but it also reduces parallelism and could possibly cause OOM for " +
        "shuffled hash join.")
      .version("3.1.0")
      .booleanConf
      .createWithDefault(false)

  val COALESCE_BUCKETS_IN_JOIN_MAX_BUCKET_RATIO =
    buildConf("spark.sql.bucketing.coalesceBucketsInJoin.maxBucketRatio")
      .doc("The ratio of the number of two buckets being coalesced should be less than or " +
        "equal to this value for bucket coalescing to be applied. This configuration only " +
        s"has an effect when '${COALESCE_BUCKETS_IN_JOIN_ENABLED.key}' is set to true.")
      .version("3.1.0")
      .intConf
      .checkValue(_ > 0, "The difference must be positive.")
      .createWithDefault(4)

  val BROADCAST_HASH_JOIN_OUTPUT_PARTITIONING_EXPAND_LIMIT =
    buildConf("spark.sql.execution.broadcastHashJoin.outputPartitioningExpandLimit")
      .internal()
      .doc("The maximum number of partitionings that a HashPartitioning can be expanded to. " +
        "This configuration is applicable only for BroadcastHashJoin inner joins and can be " +
        "set to '0' to disable this feature.")
      .version("3.1.0")
      .intConf
      .checkValue(_ >= 0, "The value must be non-negative.")
      .createWithDefault(8)

  val OPTIMIZE_NULL_AWARE_ANTI_JOIN =
    buildConf("spark.sql.optimizeNullAwareAntiJoin")
      .internal()
      .doc("When true, NULL-aware anti join execution can be planned as " +
        "BroadcastHashJoinExec with flag isNullAwareAntiJoin enabled, " +
        "optimized from O(M*N) calculation into O(M) calculation " +
        "using Hash lookup instead of Looping lookup. " +
        "Only support for singleColumn NAAJ for now. The optimization is also controlled by " +
        "spark.sql.optimizeNullAwareAntiJoin.broadcastThreshold.")
      .version("3.1.0")
      .booleanConf
      .createWithDefault(true)

  val NULL_AWARE_ANTI_JOIN_BROADCAST_THRESHOLD =
    buildConf("spark.sql.optimizeNullAwareAntiJoin.broadcastThreshold")
      .internal()
      .doc(s"Configures a dedicated broadcast threshold for the right side of a single-column " +
        "null-aware anti join. This configuration takes effect only when " +
        s"${OPTIMIZE_NULL_AWARE_ANTI_JOIN.key} is enabled. A negative value allows the " +
        "broadcast hash join optimization regardless of the estimated size. For a nonnegative " +
        "value, the applicable automatic broadcast threshold acts as a floor: " +
        s"${ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key} is used for runtime statistics when set, " +
        s"and ${AUTO_BROADCASTJOIN_THRESHOLD.key} is used otherwise. Once either threshold " +
        "admits the right side, the optimization takes precedence over join hints. The same " +
        "eligibility decision controls aggregate pushdown, which runs before adaptive execution " +
        "and uses estimated statistics; join selection may reevaluate it with runtime " +
        "statistics. A lower adaptive threshold can leave a pushed-down join using a " +
        s"nested-loop plan. Thus, zero alone does not disable the optimization. Set " +
        s"${OPTIMIZE_NULL_AWARE_ANTI_JOIN.key} to false to disable it without changing automatic " +
        "broadcast thresholds.")
      .version("4.2.1")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .bytesConf(ByteUnit.BYTE)
      .createWithDefault(-1)

  val LEGACY_DUPLICATE_BETWEEN_INPUT =
    buildConf("spark.sql.legacy.duplicateBetweenInput")
      .internal()
      .doc("When true, we use legacy between implementation. This is a flag that fixes a " +
        "problem introduced by a between optimization, see ticket SPARK-49063.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_ROW_VALUE_COMPARISON_AS_STRUCT =
    buildConf("spark.sql.legacy.compareRowValuesAsStructs")
      .internal()
      .doc("When true, comparisons between row value constructors such as (a, b) < (1, 2), " +
        "and (a, b) IS [NOT] NULL, treat the row as a struct, so a NULL field compares as a " +
        "value that sorts first and the row is never NULL. When false, =, <>, <, <=, > and >= " +
        "between row value constructors of the same degree compare field by field and are " +
        "NULL when a NULL field decides them, (a, b) IS NULL is true when every field is NULL " +
        "and (a, b) IS NOT NULL is true when no field is NULL, as in the SQL standard. A star " +
        "field such as t.* counts as the fields it expands to. The inner fields of nested row " +
        "values, <=>, IN, BETWEEN, CASE (a, b) WHEN and ASOF JOIN match conditions compare " +
        "structs either way.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_COMPLEX_TYPES_TO_STRING =
    buildConf("spark.sql.legacy.castComplexTypesToString.enabled")
      .internal()
      .doc("When true, maps and structs are wrapped by [] in casting to strings, and " +
        "NULL elements of structs/maps/arrays will be omitted while converting to strings. " +
        "Otherwise, if this is false, which is the default, maps and structs are wrapped by {}, " +
        "and NULL elements will be converted to \"null\".")
      .version("3.1.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_PATH_OPTION_BEHAVIOR =
    buildConf("spark.sql.legacy.pathOptionBehavior.enabled")
      .internal()
      .doc("When true, \"path\" option is overwritten if one path parameter is passed to " +
        "DataFrameReader.load(), DataFrameWriter.save(), DataStreamReader.load(), or " +
        "DataStreamWriter.start(). Also, \"path\" option is added to the overall paths if " +
        "multiple path parameters are passed to DataFrameReader.load()")
      .version("3.1.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_EXTRA_OPTIONS_BEHAVIOR =
    buildConf("spark.sql.legacy.extraOptionsBehavior.enabled")
      .internal()
      .doc("When true, the extra options will be ignored for DataFrameReader.table(). If set it " +
        "to false, which is the default, Spark will check if the extra options have the same " +
        "key, but the value is different with the table serde properties. If the check passes, " +
        "the extra options will be merged with the serde properties as the scan options. " +
        "Otherwise, an exception will be thrown.")
      .version("3.1.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_ALLOW_NON_FOLDABLE_OPTIONS =
    buildConf("spark.sql.legacy.allowNonFoldableOptions")
      .internal()
      .doc("When true, allow deterministic and row-independent non-foldable option maps in " +
        "CSV, JSON, and XML SQL functions and evaluate them during analysis, which is the " +
        "behavior in Spark 4.3 and earlier. Row-dependent, unevaluable, and nondeterministic " +
        "option maps are always rejected.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_UNPIVOT_USE_FIRST_VALUE_NESTED_NULLABILITY =
    buildConf("spark.sql.legacy.unpivot.useFirstValueNestedNullability")
      .internal()
      .doc("When true, the value columns of UNPIVOT and Dataset.unpivot take the nested " +
        "nullability (array element, map value, and struct field nullability) of the first " +
        "listed value, which is the behavior in Spark 4.3 and earlier. A NULL nested value of " +
        "a later value can then be returned as a non-NULL value. When false, the nested " +
        "nullability of all values is merged.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_KLL_SKETCH_GET_QUANTILE_FAIL_ON_EMPTY_SKETCH =
    buildConf("spark.sql.legacy.kllSketchGetQuantile.failOnEmptySketch")
      .internal()
      .doc("When true, the KLL sketch quantile getters fail on an empty sketch and their " +
        "result nullability follows their arguments, as in Spark 4.4 and earlier. When false, " +
        "they return NULL for a valid empty sketch with valid ranks and are always nullable.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_CREATE_HIVE_TABLE_BY_DEFAULT =
    buildConf("spark.sql.legacy.createHiveTableByDefault")
      .internal()
      .doc("When set to true, CREATE TABLE syntax without USING or STORED AS will use Hive " +
        s"instead of the value of ${DEFAULT_DATA_SOURCE_NAME.key} as the table provider.")
      .version("3.1.0")
      .booleanConf
      .createWithDefault(sys.env.get("SPARK_SQL_LEGACY_CREATE_HIVE_TABLE").contains("true"))

  val LEGACY_UNION_VARCHAR_FIRST_CHILD_LENGTH =
    buildConf("spark.sql.legacy.union.varcharFirstChildLength")
      .internal()
      .doc("When true, a UNION of VARCHAR columns of different lengths keeps the VARCHAR length " +
        "of its first SELECT, as Spark did before 4.5, instead of the widest length, and the " +
        "casts that union type coercion adds keep no declared CHAR/VARCHAR type.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_CHAR_VARCHAR_AS_STRING =
    buildConf("spark.sql.legacy.charVarcharAsString")
      .internal()
      .doc("When true, Spark treats CHAR/VARCHAR type the same as STRING type, which is the " +
        "behavior of Spark 3.0 and earlier. This means no length check for CHAR/VARCHAR type and " +
        "no padding for CHAR type when writing data to the table.")
      .version("3.1.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_CHAR_VARCHAR_IGNORE_NESTED_NOT_NULL =
    buildConf("spark.sql.legacy.charVarcharIgnoreNestedNotNull")
      .internal()
      .doc("When true, reading a struct, array or map column that holds a CHAR/VARCHAR field " +
        "can report its nested NOT NULL fields as nullable, and writing such a column does not " +
        "check the NOT NULL of its nested fields, which is the behavior of Spark 4.3 and earlier.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val CHAR_AS_VARCHAR = buildConf("spark.sql.charAsVarchar")
    .doc("When true, Spark replaces CHAR type with VARCHAR type in CREATE/REPLACE/ALTER TABLE " +
      "commands, so that newly created/updated tables will not have CHAR type columns/fields. " +
      "Existing tables with CHAR type columns/fields are not affected by this config.")
    .version("3.3.0")
    .booleanConf
    .createWithDefault(false)

  val PRESERVE_CHAR_VARCHAR_TYPE_INFO = buildConf("spark.sql.preserveCharVarcharTypeInfo")
    .doc("When true, Spark does not replace CHAR/VARCHAR with STRING in schemas and plans. " +
      "This is the Spark 4.0 experimental path: types can leak through transforming string " +
      "functions via child.dataType. Prefer spark.sql.charVarchar.standardSemantics.enabled " +
      "for SQL standard CHAR/VARCHAR behavior (CAST/LCT/STRING-returning transforms). " +
      "ORC reads with a CHAR/VARCHAR schema over STRING storage return the stored values " +
      "without ORC truncation, matching Parquet. Read-side length checks apply only when " +
      "spark.sql.charVarchar.standardSemantics.enabled is true. Hive TRANSFORM/MAP/REDUCE " +
      "with CHAR/VARCHAR AS types still applies Spark assignment (pad / EXCEED_LIMIT_LENGTH) " +
      "when this flag is true, because script I/O is STRING-on-the-wire.")
    .version("4.0.0")
    .booleanConf
    .createWithDefault(false)

  val CHAR_VARCHAR_STANDARD_SEMANTICS =
    buildConf("spark.sql.charVarchar.standardSemantics.enabled")
      .doc("Preview feature: when true, treat CHAR, VARCHAR, and STRING as a character string " +
        "type family with the precedence CHAR -> VARCHAR -> STRING. This may change in future " +
        "releases. CHAR and VARCHAR are first-class types in schemas and CAST targets; " +
        "least-common-type for COALESCE/CASE/UNION may return CHAR/VARCHAR; transforming " +
        "string functions and operators return STRING. The default (false) keeps the Spark 3.1 " +
        "table-schema overlay on STRING. This differs from preserveCharVarcharTypeInfo, which " +
        "keeps Char/Varchar through transforms. Storage types stay with the data source: " +
        "native ORC CHAR/VARCHAR keep ORC enforcement; STRING columns with a Spark " +
        "CHAR/VARCHAR schema are checked by Spark.")
      .version("4.4.0")
      // PERSISTED, like ANSI mode: the flag decides the types a view body resolves to, so a view
      // created under standard semantics must keep computing CHAR/VARCHAR regardless of the
      // caller's session setting.
      .withBindingPolicy(ConfigBindingPolicy.PERSISTED)
      .booleanConf
      .createWithDefault(false)

  val CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED =
    buildConf("spark.sql.charVarchar.readSideInScan.enabled")
      .internal()
      .doc("When true, eligible V1, Hive and Data Source V2 batch scans pad CHAR values or " +
        "check CHAR/VARCHAR lengths as they read. Other reads keep the projection above the " +
        "scan. For V1 sources, whether an invalid value on a filtered-out row raises an error " +
        "depends on when the reader accesses it.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val READ_FILE_SOURCE_TABLE_CACHE_IGNORE_OPTIONS =
    buildConf("spark.sql.legacy.readFileSourceTableCacheIgnoreOptions")
      .internal()
      .doc("When set to true, reading from file source table caches the first query plan and " +
        "ignores subsequent changes in query options. Otherwise, query options will be applied " +
        "to the cached plan and may produce different results.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val READ_SIDE_CHAR_PADDING = buildConf("spark.sql.readSideCharPadding")
    .doc("When true, Spark applies string padding when reading CHAR type columns/fields, " +
      "in addition to the write-side padding. This config is true by default to better enforce " +
      "CHAR type semantic in cases such as external tables. When " +
      s"'${CHAR_VARCHAR_STANDARD_SEMANTICS.key}' is true, this config is ignored: read-side " +
      "CHAR/VARCHAR checks are always applied, and setting it to false logs a warning.")
    .version("3.4.0")
    .booleanConf
    .createWithDefault(true)

  val LEGACY_NO_CHAR_PADDING_IN_PREDICATE = buildConf("spark.sql.legacy.noCharPaddingInPredicate")
    .internal()
    .doc("When true, Spark will not apply char type padding for CHAR type columns in string " +
      s"comparison predicates, when '${READ_SIDE_CHAR_PADDING.key}' is false.")
    .version("4.0.0")
    .booleanConf
    .createWithDefault(false)

  val LEGACY_NO_CHAR_PADDING_IN_OVERWRITE_CONDITION =
    buildConf("spark.sql.legacy.noCharPaddingInOverwriteCondition")
      .internal()
      .doc("When true, an overwrite by a condition of a Data Source V2 table, such as " +
        "`INSERT INTO ... REPLACE WHERE`, compares the stored values of the CHAR columns in the " +
        "condition with the padded literals, as Spark 4.3 does. It then works with data sources " +
        "that do not support CHAR_READ_SIDE_PADDING, but keeps the rows whose CHAR values are " +
        "stored without padding.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_NO_CHAR_PADDING_IN_MIXED_IN_LIST =
    buildConf("spark.sql.legacy.noCharPaddingInMixedInList")
      .internal()
      .doc("When true, `value IN (list)` whose value is a CHAR column, or a struct or array " +
        "column whose type contains CHAR, is padded as Spark 4.3 pads it, apart from the fixes " +
        "of SPARK-59278 to the padding of struct values, if its comparisons with the elements " +
        "of the list pad them in different ways, e.g. if the list mixes a CHAR column of " +
        "another length with a STRING column or a string literal, in which case it is not " +
        "padded at all. It can then return other results than `value = e1 OR value = e2 OR " +
        "...`.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_KEEP_CHAR_VARCHAR_TYPES_IN_V2_VIEWS =
    buildConf("spark.sql.legacy.keepCharVarcharTypesInV2Views")
      .internal()
      .doc("When true, a view loaded from a ViewCatalog keeps the CHAR and VARCHAR types " +
        s"stored for its columns even when '${PRESERVE_CHAR_VARCHAR_TYPE_INFO.key}' and " +
        s"'${CHAR_VARCHAR_STANDARD_SEMANTICS.key}' are false, as in Spark 4.4 and earlier, " +
        "while a view created WITH SCHEMA EVOLUTION returns the columns of its query and " +
        "one created WITH SCHEMA TYPE EVOLUTION takes the column types of its query. " +
        "Collecting a CHAR or VARCHAR column through the Scala or Java Dataset " +
        "API then fails, as does every query on a view created WITH SCHEMA BINDING over a " +
        "table's CHAR or VARCHAR columns, but a streaming query that stored such a type in " +
        "its state can restart from a checkpoint written by those versions.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val CLI_PRINT_HEADER =
    buildConf("spark.sql.cli.print.header")
     .doc("When set to true, spark-sql CLI prints the names of the columns in query output.")
     .version("3.2.0")
    .booleanConf
    .createWithDefault(false)

  val LEGACY_EMPTY_CURRENT_DB_IN_CLI =
    buildConf("spark.sql.legacy.emptyCurrentDBInCli")
      .internal()
      .doc("When false, spark-sql CLI prints the current database in prompt.")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_KEEP_COMMAND_OUTPUT_SCHEMA =
    buildConf("spark.sql.legacy.keepCommandOutputSchema")
      .internal()
      .doc("When true, Spark will keep the output schema of commands such as SHOW DATABASES " +
        "unchanged.")
      .version("3.0.2")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_EMPTY_V2_WRITE_COMMAND_OUTPUT =
    buildConf("spark.sql.legacy.emptyV2WriteCommandOutput")
      .internal()
      .doc("When true, Data Source V2 INSERT, INSERT OVERWRITE, CREATE TABLE AS SELECT, " +
        "REPLACE TABLE AS SELECT, DELETE, UPDATE and MERGE return no rows, as before, instead " +
        "of a row with the number of rows they affected.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_INTERVAL_ENABLED = buildConf("spark.sql.legacy.interval.enabled")
    .internal()
    .doc("When set to true, Spark SQL uses the mixed legacy interval type `CalendarIntervalType` " +
      "instead of the ANSI compliant interval types `YearMonthIntervalType` and " +
      "`DayTimeIntervalType`. For instance, the date subtraction expression returns " +
      "`CalendarIntervalType` when the SQL config is set to `true` otherwise an ANSI interval.")
    .version("3.2.0")
    .booleanConf
    .createWithDefault(false)

  val MAX_CONCURRENT_OUTPUT_FILE_WRITERS = buildConf("spark.sql.maxConcurrentOutputFileWriters")
    .internal()
    .doc("Maximum number of output file writers to use concurrently. If number of writers " +
      "needed reaches this limit, task will sort rest of output then writing them.")
    .version("3.2.0")
    .intConf
    .createWithDefault(0)

  val INFER_NESTED_DICT_AS_STRUCT = buildConf("spark.sql.pyspark.inferNestedDictAsStruct.enabled")
    .doc("PySpark's SparkSession.createDataFrame infers the nested dict as a map by default. " +
      "When it set to true, it infers the nested dict as a struct.")
    .version("3.3.0")
    .booleanConf
    .createWithDefault(false)

  val INFER_PANDAS_DICT_AS_MAP = buildConf("spark.sql.execution.pandas.inferPandasDictAsMap")
    .doc("When true, spark.createDataFrame will infer dict from Pandas DataFrame " +
      "as a MapType. When false, spark.createDataFrame infers dict from Pandas DataFrame " +
      "as a StructType which is default inferring from PyArrow.")
    .version("4.0.0")
    .booleanConf
    .createWithDefault(false)

  val LEGACY_INFER_ARRAY_TYPE_FROM_FIRST_ELEMENT =
    buildConf("spark.sql.pyspark.legacy.inferArrayTypeFromFirstElement.enabled")
      .internal()
      .doc("PySpark's SparkSession.createDataFrame infers the element type of an array from all " +
        "values in the array by default. If this config is set to true, it restores the legacy " +
        "behavior of only inferring the type from the first array element.")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_INFER_MAP_STRUCT_TYPE_FROM_FIRST_ITEM =
    buildConf("spark.sql.pyspark.legacy.inferMapTypeFromFirstPair.enabled")
      .internal()
      .doc("PySpark's SparkSession.createDataFrame infers the key/value types of a map from all " +
        "pairs in the map by default. If this config is set to true, it restores the legacy " +
        "behavior of only inferring the type from the first non-null pair.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_USE_V1_COMMAND =
    buildConf("spark.sql.legacy.useV1Command")
      .internal()
      .doc("When true, Spark will use legacy V1 SQL commands.")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(false)

  val HISTOGRAM_NUMERIC_PROPAGATE_INPUT_TYPE =
    buildConf("spark.sql.legacy.histogramNumericPropagateInputType")
      .internal()
      .doc("The histogram_numeric function computes a histogram on numeric 'expr' using nb bins. " +
        "The return value is an array of (x,y) pairs representing the centers of the histogram's " +
        "bins. If this config is set to true, the output type of the 'x' field in the return " +
        "value is propagated from the input value consumed in the aggregate function. Otherwise, " +
        "'x' always has double type.")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(true)

  val LEGACY_LPAD_RPAD_BINARY_TYPE_AS_STRING =
    buildConf("spark.sql.legacy.lpadRpadAlwaysReturnString")
      .internal()
      .doc("When set to false, when the first argument and the optional padding pattern is a " +
        "byte sequence, the result is a BINARY value. The default padding pattern in this case " +
        "is the zero byte. " +
        "When set to true, it restores the legacy behavior of always returning string types " +
        "even for binary inputs.")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_NULL_VALUE_WRITTEN_AS_QUOTED_EMPTY_STRING_CSV =
    buildConf("spark.sql.legacy.nullValueWrittenAsQuotedEmptyStringCsv")
      .internal()
      .doc("When set to false, nulls are written as unquoted empty strings in CSV data source. " +
        "If set to true, it restores the legacy behavior that nulls were written as quoted " +
        "empty strings, `\"\"`.")
      .version("3.3.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_ALLOW_NULL_COMPARISON_RESULT_IN_ARRAY_SORT =
    buildConf("spark.sql.legacy.allowNullComparisonResultInArraySort")
      .internal()
      .doc("When set to false, `array_sort` function throws an error " +
        "if the comparator function returns null. " +
        "If set to true, it restores the legacy behavior that handles null as zero (equal).")
      .version("3.2.2")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_AVRO_ALLOW_INCOMPATIBLE_SCHEMA =
    buildConf("spark.sql.legacy.avro.allowIncompatibleSchema")
      .internal()
      .doc("When set to false, if types in Avro are encoded in the same format, but " +
        "the type in the Avro schema explicitly says that the data types are different, " +
        "reject reading the data type in the format to avoid returning incorrect results. " +
        "When set to true, it restores the legacy behavior of allow reading the data in the" +
        " format, which may return incorrect results.")
      .version("3.5.1")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_AVRO_DERIVE_SCHEMA_FROM_OPTIMIZED_INPUT =
    buildConf("spark.sql.legacy.avro.deriveSchemaFromOptimizedInput")
      .internal()
      .doc("When true, to_avro without a schema derives its Avro schema from the type its " +
        "input has after query optimization, so positions that the optimizer or the physical " +
        "plan makes non-nullable are written without a null union. When false, the schema " +
        "follows the type and nullability of the input at analysis. The value when to_avro is " +
        "analyzed applies.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_NON_IDENTIFIER_OUTPUT_CATALOG_NAME =
    buildConf("spark.sql.legacy.v1IdentifierNoCatalog")
      .internal()
      .doc(s"When set to false, the v1 identifier will include '$SESSION_CATALOG_NAME' as " +
        "the catalog name if database is defined. When set to true, it restores the legacy " +
        "behavior that does not include catalog name.")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_IN_SUBQUERY_NULLABILITY =
    buildConf("spark.sql.legacy.inSubqueryNullability")
      .internal()
      .doc(s"When set to false, IN subquery nullability is correctly calculated based on " +
        s"both the left and right sides of the IN. When set to true, restores the legacy " +
        "behavior that does not check the right side's nullability.")
      .version("3.5.0")
      .booleanConf
      .createWithDefault(false)

  // Default is false (new, correct behavior) when ANSI is on, true (legacy, incorrect behavior)
  // when ANSI is off. See legacyNullInEmptyBehavior.
  val LEGACY_NULL_IN_EMPTY_LIST_BEHAVIOR =
    buildConf("spark.sql.legacy.nullInEmptyListBehavior")
      .internal()
      .doc("When set to true, restores the legacy incorrect behavior of IN expressions for " +
        "NULL values IN an empty list (including IN subqueries and literal IN lists): " +
        "`null IN (empty list)` should evaluate to false, but sometimes (not always) " +
        "incorrectly evaluates to null in the legacy behavior.")
      .version("3.5.0")
      .booleanConf
      .createOptional

  val MERGE_SUBPLANS_FILTER_PROPAGATION_ENABLED =
    buildConf("spark.sql.optimizer.mergeSubplans.filterPropagation.enabled")
      .doc("When set to true, subquery plans that differ only in their filter conditions can " +
        "be merged by propagating filters up to enclosing non-grouping aggregates.")
      .version("4.2.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val MERGE_SUBPLANS_SYMMETRIC_FILTER_PROPAGATION_ENABLED = buildConf(
    "spark.sql.optimizer.mergeSubplans.filterPropagation.symmetricFilterPropagation.enabled")
    .doc("When set to true, two non-grouping aggregate subplans that both have filter " +
      "conditions (but with different predicates) can be merged into a single scan using " +
      "FILTER (WHERE ...) clauses on each aggregate expression. " +
      "Merging two filtered scans broadens the combined filter to OR(f1, f2), which may " +
      "reduce IO pruning (e.g. partition or file skipping) compared to the individual " +
      "filters. When both subplans filter both join children, the merged join can also " +
      "produce pairs that neither subplan needs, increasing join work or making a formerly " +
      "broadcastable input too large to broadcast. Disabled by default; enable once the " +
      "behaviour has been validated in your " +
      "workload, particularly on heavily partitioned or file-pruned tables. " +
      s"Has no effect when ${MERGE_SUBPLANS_FILTER_PROPAGATION_ENABLED.key} is false.")
    .version("4.2.0")
    .withBindingPolicy(ConfigBindingPolicy.SESSION)
    .booleanConf
    .createWithDefault(false)

  val MERGE_SUBPLANS_DSV2_SYMMETRIC_FILTER_PROPAGATION_ENABLED = buildConf(
    "spark.sql.optimizer.mergeSubplans.filterPropagation.dsv2SymmetricFilterPropagation.enabled")
    .doc("When true, two DataSource V2 scan subplans that pushed the same strict filters but " +
      "carry different best-effort (post-scan) filters can merge into one scan even when " +
      s"${MERGE_SUBPLANS_SYMMETRIC_FILTER_PROPAGATION_ENABLED.key} is false. The strict filters " +
      "are equal (re-enforced on the rebuilt scan) and the differing filters are pushed only as " +
      "best-effort row-group/partition pruning (OR-widened), with the enclosing Filter " +
      "re-checking exactness above the scan. Unlike the general symmetric case, OR-widening " +
      "cannot change the strict (enforced) row set. Has no effect when " +
      s"${MERGE_SUBPLANS_FILTER_PROPAGATION_ENABLED.key} is false.")
    .version("4.3.0")
    .withBindingPolicy(ConfigBindingPolicy.SESSION)
    .booleanConf
    .createWithDefault(false)

  val MERGE_SUBPLANS_DSV2_ALLOW_KEY_GROUPED_PARTITIONING_DEGRADATION = buildConf(
    "spark.sql.optimizer.mergeSubplans.dsv2ScanMerge.keyGroupedPartitioningDegradation.enabled")
    .doc("When false, a DataSource V2 scan merge is declined if the rebuilt merged scan would " +
      "report weaker key-grouped partitioning than an input reported (no longer clustering by " +
      "the same expressions), which can force a shuffle the original plan avoided. The merge is " +
      "also declined, before any rebuild, when the two input scans report different clustering " +
      "expressions, since no single merged scan could preserve both. When true, the merge " +
      "proceeds anyway in both cases, trading the partitioning for a single scan. Reported " +
      "partitioning is re-derived on the merged scan, so a merge that does not weaken it is " +
      "always allowed. Only affects sources that declare the SCAN_MERGING table capability.")
    .version("4.4.0")
    .withBindingPolicy(ConfigBindingPolicy.SESSION)
    .booleanConf
    .createWithDefault(false)

  val MERGE_SUBPLANS_DSV2_ALLOW_ORDERING_DEGRADATION = buildConf(
    "spark.sql.optimizer.mergeSubplans.dsv2ScanMerge.orderingDegradation.enabled")
    .doc("When false, a DataSource V2 scan merge is declined if the rebuilt merged scan would " +
      "report a weaker output ordering than an input reported (an input ordering is no longer a " +
      "prefix of the merged scan's), which can force a sort the original plan avoided. The merge " +
      "is also declined, before any rebuild, when neither input's reported ordering satisfies " +
      "the other, since no single merged scan could preserve both. When true, the merge proceeds " +
      "anyway in both cases, trading the ordering for a single scan. Reported ordering is " +
      "re-derived on the merged scan, so a merge that does not weaken it is always allowed. Only " +
      "affects sources that declare the SCAN_MERGING table capability.")
    .version("4.4.0")
    .withBindingPolicy(ConfigBindingPolicy.SESSION)
    .booleanConf
    .createWithDefault(false)

  val MERGE_SUBPLANS_FILTER_PROPAGATION_THROUGH_JOIN_ENABLED =
    buildConf("spark.sql.optimizer.mergeSubplans.filterPropagation.throughJoin.enabled")
      .doc("When set to true, filter attributes can propagate through Join nodes during subplan " +
        "merging, allowing subplans that differ only in their filter conditions and share a " +
        "common join to be merged into a single scan. A filter attribute is only propagated " +
        "through a join when it originates from the non-nullable (preserved) side: the left side " +
        "of LeftOuter/LeftSemi/LeftAnti, the right side of RightOuter, or either side of " +
        "Inner/Cross. FullOuter joins are never eligible. " +
        s"Has no effect when ${MERGE_SUBPLANS_FILTER_PROPAGATION_ENABLED.key} is false.")
      .version("4.2.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val ERROR_MESSAGE_FORMAT = buildConf("spark.sql.error.messageFormat")
    .doc("When PRETTY, the error message consists of textual representation of error class, " +
      "message and query context. Stack traces are only shown for internal errors " +
      "(SQLSTATE XX***). When DEBUG, the output is the same as PRETTY but stack traces are " +
      "always included. The MINIMAL and STANDARD formats are pretty JSON formats where " +
      "STANDARD includes an additional JSON field `message`. This configuration property " +
      "influences on error messages of Thrift Server and SQL CLI while running queries.")
    .version("3.4.0")
    .enumConf(ErrorMessageFormat)
    .createWithDefault(ErrorMessageFormat.PRETTY)

  val LATERAL_COLUMN_ALIAS_IMPLICIT_ENABLED =
    buildConf("spark.sql.lateralColumnAlias.enableImplicitResolution")
      .internal()
      .doc("Enable resolving implicit lateral column alias defined in the same SELECT list. For " +
        "example, with this conf turned on, for query `SELECT 1 AS a, a + 1` the `a` in `a + 1` " +
        "can be resolved as the previously defined `1 AS a`. But note that table column has " +
        "higher resolution priority than the lateral column alias.")
      .version("3.4.0")
      .booleanConf
      .createWithDefault(true)

  val OPTIONAL_REFERENCES_ENABLED =
    buildConf("spark.sql.optionalReferences.enabled")
      .internal()
      .doc("When true, a `?` directly after an identifier of a column, field, or variable " +
        "reference, or after a named parameter marker, makes that identifier optional: when no " +
        "name matches the identifier, the reference evaluates to a NULL of type VOID instead of " +
        "raising a not-found error. A `?` after whitespace or a comment is a positional " +
        "parameter marker, and so is a `?` directly after ALL, AND, BETWEEN, DISTINCT, DIV, " +
        "ELSE, FROM, HAVING, ILIKE, LIKE, LIMIT, OFFSET, OR, QUALIFY, RLIKE, SELECT, THEN, " +
        "USING, VALUES, WHEN, or WHERE, which a positional parameter marker can follow; a " +
        "column with the name of a keyword is quoted with backticks to be optional. " +
        "Ambiguous references and type errors are still raised. " +
        "UPDATE, DELETE, MERGE, the REPLACE condition of INSERT, AUTO CDC flows, partition " +
        "specifications, metric view definitions, and the DEFAULT, GENERATED ALWAYS AS, CHECK, " +
        "and OPTIONS clauses of table and function definitions reject optional references.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_SQL_FUNCTION_BODY_RESOLVES_OUTER_REFERENCES =
    buildConf("spark.sql.legacy.sqlFunctionBodyResolvesOuterReferences")
      .internal()
      .doc("When true (legacy behavior), the body of a SQL function that is called in a " +
        "subquery resolves names that are neither its parameters nor its own columns as " +
        "columns of the query around the subquery, before session variables. When false (the " +
        "default), the body does not reference the calling query, like the body of a view.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_ORDER_BY_AND_HAVING_SUBQUERY_OUTER_REFERENCES =
    buildConf("spark.sql.legacy.orderByAndHavingSubqueryOuterReferences")
      .internal()
      .doc("When true (legacy behavior), a correlated subquery in ORDER BY over an aggregation " +
        "resolves names only against the SELECT list, and a subquery in HAVING stops resolving " +
        "a name that is ambiguous among the columns of the FROM clause, so either can resolve " +
        "such a name to a session or SQL script variable. When false (the default), both " +
        "resolve a name against the columns of the FROM clause first and then against the " +
        "SELECT list, but with ROLLUP, CUBE, or GROUPING SETS a subquery in HAVING can still " +
        "resolve a name that does not resolve against the FROM clause to a session or SQL " +
        "script variable of that name before the SELECT list, for example when the HAVING " +
        "condition calls no function.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val STABLE_DERIVED_COLUMN_ALIAS_ENABLED =
    buildConf("spark.sql.stableDerivedColumnAlias.enabled")
      .internal()
      .doc("Enable deriving of stable column aliases from the lexer tree instead of parse tree " +
        "and form them via pretty SQL print.")
      .version("3.5.0")
      .booleanConf
      .createWithDefault(false)

  val LOCAL_RELATION_CACHE_THRESHOLD =
    buildConf(SqlApiConfHelper.LOCAL_RELATION_CACHE_THRESHOLD_KEY)
      .doc("The threshold for the size in bytes of local relations to be cached at " +
        "the driver side after serialization.")
      .version("3.5.0")
      .intConf
      .checkValue(_ >= 0, "The threshold of cached local relations must not be negative")
      .createWithDefault(1024 * 1024)

  val LOCAL_RELATION_SIZE_LIMIT =
    buildConf("spark.sql.session.localRelationSizeLimit")
      .internal()
      .doc("Limit on how large ChunkedCachedLocalRelation.data can be in bytes." +
        "If the limit is exceeded, an exception is thrown.")
      .version("4.1.0")
      .longConf
      .checkValue(_ > 0, "The local relation size in bytes must be positive")
      .createWithDefault(3L * 1024 * 1024 * 1024)

  val LOCAL_RELATION_CHUNK_SIZE_ROWS =
    buildConf(SqlApiConfHelper.LOCAL_RELATION_CHUNK_SIZE_ROWS_KEY)
      .doc("The chunk size in number of rows when splitting ChunkedCachedLocalRelation.data " +
        "into batches. A new chunk is created when either " +
        "spark.sql.session.localRelationChunkSizeBytes " +
        "or spark.sql.session.localRelationChunkSizeRows is reached.")
      .version("4.1.0")
      .intConf
      .checkValue(_ > 0, "The chunk size in number of rows must be positive")
      .createWithDefault(10000)

  val LOCAL_RELATION_CHUNK_SIZE_BYTES =
    buildConf(SqlApiConfHelper.LOCAL_RELATION_CHUNK_SIZE_BYTES_KEY)
      .doc("The chunk size in bytes when splitting ChunkedCachedLocalRelation.data " +
        "into batches. A new chunk is created when either " +
        "spark.sql.session.localRelationChunkSizeBytes " +
        "or spark.sql.session.localRelationChunkSizeRows is reached. " +
        "Limited by the spark.sql.session.localRelationBatchOfChunksSizeBytes, " +
        "a minimum of the two confs is used to determine the chunk size.")
      .version("4.1.0")
      .longConf
      .checkValue(_ > 0, "The chunk size in bytes must be positive")
      .createWithDefault(16 * 1024 * 1024L)

  val LOCAL_RELATION_CHUNK_SIZE_LIMIT =
    buildConf("spark.sql.session.localRelationChunkSizeLimit")
      .internal()
      .doc("Limit on how large a single chunk of a ChunkedCachedLocalRelation.data " +
        "can be in bytes. If the limit is exceeded, an exception is thrown.")
      .version("4.1.0")
      .bytesConf(ByteUnit.BYTE)
      .createWithDefaultString("2000MB")

  val LOCAL_RELATION_BATCH_OF_CHUNKS_SIZE_BYTES =
    buildConf(SqlApiConfHelper.LOCAL_RELATION_BATCH_OF_CHUNKS_SIZE_BYTES_KEY)
      .internal()
      .doc("Limit on how much memory the client can use when uploading a local relation to the " +
        "server. The client collects multiple local relation chunks into a single batch in " +
        "memory until the limit is reached, then uploads the batch to the server. " +
        "This helps reduce memory pressure on the client when dealing with very large local " +
        "relations because the client does not have to materialize all chunks in memory. " +
        "Limits the spark.sql.session.localRelationChunkSizeBytes, " +
        "a minimum of the two confs is used to determine the chunk size.")
      .version("4.1.0")
      .longConf
      .checkValue(_ > 0, "The batch size in bytes must be positive")
      .createWithDefault(1 * 1024 * 1024 * 1024L)

  val DECORRELATE_JOIN_PREDICATE_ENABLED =
    buildConf("spark.sql.optimizer.decorrelateJoinPredicate.enabled")
      .internal()
      .doc("Decorrelate scalar and lateral subqueries with correlated references in join " +
        "predicates. This configuration is only effective when " +
        s"'${DECORRELATE_INNER_QUERY_ENABLED.key}' is true.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION =
    buildConf("spark.sql.optimizer.decorrelatePredicateSubqueriesInJoinPredicate.enabled")
      .internal()
      .doc("Decorrelate predicate (in and exists) subqueries with correlated references in join " +
        "predicates.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val OPTIMIZE_UNCORRELATED_IN_SUBQUERIES_IN_JOIN_CONDITION =
    buildConf("spark.sql.optimizer.optimizeUncorrelatedInSubqueriesInJoinCondition.enabled")
      .internal()
      .doc("When true, optimize uncorrelated IN subqueries in join predicates by rewriting them " +
        s"to joins. This interacts with ${LEGACY_NULL_IN_EMPTY_LIST_BEHAVIOR.key} because it " +
        "can rewrite IN predicates.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val REWRITE_NESTED_SUBQUERIES_AGAINST_OWNING_PLAN =
    buildConf("spark.sql.optimizer.rewriteNestedSubqueriesAgainstOwningPlan.enabled")
      .internal()
      .doc("When true, an EXISTS or IN subquery nested in the correlated condition of another " +
        "predicate subquery is rewritten against the plan that produces the attributes it " +
        "references, which is the plan of the subquery it is nested in when it references only " +
        "that one. One that references both plans is left in the join condition, or rejected " +
        "when it is correlated or contains a correlated subquery; the NOT IN rewrite can leave " +
        "one in its anti-join condition; " +
        "one whose result can be unknown is rejected where that result is observable and it " +
        "would otherwise be rewritten against the plan of the subquery it is nested in; and " +
        "some nested IN subqueries keep their two-valued answer. When false, as " +
        "before SPARK-59351, the EXISTS, NOT EXISTS and IN rewrites rewrite every such subquery " +
        "against the outer plan, which can fail with an internal error when it references the " +
        "plan of the subquery it is nested in; the NOT IN rewrite leaves such subqueries in its " +
        "anti-join condition; and a subquery carried into the condition of an existence join is " +
        "left there.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val EXCLUDE_SUBQUERY_EXP_REFS_FROM_REMOVE_REDUNDANT_ALIASES =
    buildConf("spark.sql.optimizer.excludeSubqueryRefsFromRemoveRedundantAliases.enabled")
      .internal()
      .doc("When true, exclude the references from the subquery expressions (in, exists, etc.) " +
        s"while removing redundant aliases.")
      .version("3.5.1")
      .booleanConf
      .createWithDefault(true)

  val TIME_TRAVEL_TIMESTAMP_KEY =
    buildConf("spark.sql.timeTravelTimestampKey")
      .doc("The option name to specify the time travel timestamp when reading a table.")
      .version("4.0.0")
      .stringConf
      .createWithDefault("timestampAsOf")

  val TIME_TRAVEL_VERSION_KEY =
    buildConf("spark.sql.timeTravelVersionKey")
      .doc("The option name to specify the time travel table version when reading a table.")
      .version("4.0.0")
      .stringConf
      .createWithDefault("versionAsOf")

  val TIME_TRAVEL_AT_SYNTAX_ENABLED =
    buildConf("spark.sql.timeTravel.atSyntax.enabled")
      .doc("When true, a table name in a query or in table-reading APIs can carry a time " +
        "travel suffix: 'name@v123' reads version 123 of the table, and " +
        "'name@20240101000000000' (format yyyyMMddHHmmssSSS, interpreted in the session " +
        "time zone) reads the table as of that timestamp, to millisecond precision (use " +
        "TIMESTAMP AS OF for finer granularity). When false, '@' in table names fails at " +
        "parse time.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val OPERATOR_PIPE_SYNTAX_ENABLED =
    buildConf("spark.sql.operatorPipeSyntaxEnabled")
      .doc("If true, enable operator pipe syntax for Apache Spark SQL. This uses the operator " +
        "pipe marker |> to indicate separation between clauses of SQL in a manner that describes " +
        "the sequence of steps that the query performs in a composable fashion.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val LEGACY_ALLOW_ALIASED_PIPE_AGGREGATE_ORDINALS =
    buildConf("spark.sql.legacy.allowAliasedPipeAggregateOrdinals")
      .internal()
      .doc("When true (legacy behavior), an aliased integer literal in the GROUP BY clause of " +
        "the pipe AGGREGATE operator, such as 'GROUP BY 2 AS grp', is accepted and grouped as " +
        "a constant. When false (the default) and spark.sql.groupByOrdinal is true, it fails " +
        "with an error, because a bare integer literal there is an ordinal.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_PERCENTILE_DISC_CALCULATION = buildConf("spark.sql.legacy.percentileDiscCalculation")
    .internal()
    .doc("If true, the old bogus percentile_disc calculation is used. The old calculation " +
      "incorrectly mapped the requested percentile to the sorted range of values in some cases " +
      "and so returned incorrect results. Also, the new implementation is faster as it doesn't " +
      "contain the interpolation logic that the old percentile_cont based one did.")
    .version("3.3.4")
    .booleanConf
    .createWithDefault(false)

  val LEGACY_NEGATIVE_INDEX_IN_ARRAY_INSERT =
    buildConf("spark.sql.legacy.negativeIndexInArrayInsert")
      .internal()
      .doc("When set to true, restores the legacy behavior of `array_insert` for " +
        "negative indexes - 0-based: the function inserts new element before the last one " +
        "for the index -1. For example, `array_insert(['a', 'b'], -1, 'x')` returns " +
        "`['a', 'x', 'b']`. When set to false, the -1 index points out to the last element, " +
        "and the given example produces `['a', 'b', 'x']`.")
      .version("3.4.2")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_RAISE_ERROR_WITHOUT_ERROR_CLASS =
    buildConf("spark.sql.legacy.raiseErrorWithoutErrorClass")
      .internal()
      .doc("When set to true, restores the legacy behavior of `raise_error` and `assert_true` to " +
        "not return the `[USER_RAISED_EXCEPTION]` prefix. " +
        "For example, `raise_error('error!')` returns `error!` instead of " +
        "`[USER_RAISED_EXCEPTION] Error!`.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_SCALAR_SUBQUERY_COUNT_BUG_HANDLING =
    buildConf("spark.sql.legacy.scalarSubqueryCountBugBehavior")
      .internal()
      .doc("When set to true, restores legacy behavior of potential incorrect count bug " +
        "handling for scalar subqueries.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_SCALAR_SUBQUERY_ALLOW_GROUP_BY_NON_EQUALITY_CORRELATED_PREDICATE =
    buildConf("spark.sql.legacy.scalarSubqueryAllowGroupByNonEqualityCorrelatedPredicate")
      .internal()
      .doc("When set to true, use incorrect legacy behavior for checking whether a scalar " +
        "subquery with a group-by on correlated columns is allowed. See SPARK-48503")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_ALLOW_SUBQUERY_IN_CALL_ARGUMENTS =
    buildConf("spark.sql.legacy.allowSubqueryInCallArguments")
      .internal()
      .doc("When true (legacy behavior), a scalar subquery or an uncorrelated EXISTS subquery in " +
        "an argument of a CALL statement is accepted, and the procedure is invoked if the " +
        "optimizer folds the argument into a constant, as it does for a one-row subquery such " +
        "as (SELECT 5). When false, any subquery in an argument of a CALL statement fails the " +
        "analysis.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_RUN_CALL_DURING_ANALYSIS =
    buildConf("spark.sql.legacy.runCallDuringAnalysis")
      .internal()
      .doc("When true (legacy behavior), the analysis of a CALL statement invokes the procedure " +
        "and replaces the CALL with its result, so the analysis of the statement runs the " +
        "procedure, except for EXPLAIN and parse_sql ANALYZE. When false, a CALL runs when the " +
        "statement executes, once per statement, except that EXECUTE IMMEDIATE ... INTO runs " +
        "its CALL during analysis, and a Spark Connect SCHEMA or TREE_STRING request runs an " +
        "unexecuted CALL to report its columns. With either value, EXPLAIN does not run a " +
        "CALL, except that a Spark Connect EXPLAIN of SQL with references whose root or a " +
        "reference runs a command or SQL script runs the request with its CALLs, and a SQL " +
        "script that a Spark Connect EXPLAIN runs runs a CALL that it assigns INTO variables.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val SCALAR_SUBQUERY_ALLOW_GROUP_BY_COLUMN_EQUAL_TO_CONSTANT =
    buildConf("spark.sql.analyzer.scalarSubqueryAllowGroupByColumnEqualToConstant")
      .internal()
      .doc("When set to true, allow scalar subqueries with group-by on a column that also " +
        " has an equality filter with a constant (SPARK-48557).")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val SCALAR_SUBQUERY_USE_SINGLE_JOIN =
    buildConf("spark.sql.optimizer.scalarSubqueryUseSingleJoin")
      .internal()
      .doc("When set to true, use LEFT_SINGLE join for correlated scalar subqueries where " +
        "optimizer can't prove that only 1 row will be returned")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val ALLOW_SUBQUERY_EXPRESSIONS_IN_LAMBDAS_AND_HIGHER_ORDER_FUNCTIONS =
    buildConf("spark.sql.analyzer.allowSubqueryExpressionsInLambdasOrHigherOrderFunctions")
      .internal()
      .doc("When set to false, the analyzer will throw an error if a subquery expression appears " +
        "in a lambda function or higher-order function. When set to true, it restores the legacy " +
        "behavior of allowing subquery eexpressions in lambda functions or higher-order functions.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val SUPPORT_SECOND_OFFSET_FORMAT =
    buildConf("spark.sql.files.supportSecondOffsetFormat")
      .internal()
      .doc("When set to true, datetime formatter used for csv, json and xml " +
        "will support zone offsets that have seconds in it. e.g. LA timezone offset prior to 1883" +
        " was -07:52:58. When this flag is not set we lose seconds information." )
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val LEGACY_RETAIN_FRACTION_DIGITS_FIRST =
    buildConf("spark.sql.legacy.decimal.retainFractionDigitsOnTruncate")
      .internal()
      .doc("When set to true, we will try to retain the fraction digits first rather than " +
        "integral digits as prior Spark 4.0, when getting a least common type between decimal " +
        "types, and the result decimal precision exceeds the max precision.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(false)

  val STACK_TRACES_IN_DATAFRAME_CONTEXT = buildConf("spark.sql.stackTracesInDataFrameContext")
    .doc("The number of non-Spark stack traces in the captured DataFrame query context.")
    .version("4.0.0")
    .intConf
    .checkValue(_ > 0, "The number of stack traces in the DataFrame context must be positive.")
    .createWithDefault(1)

  val DATA_FRAME_QUERY_CONTEXT_ENABLED = buildConf("spark.sql.dataFrameQueryContext.enabled")
    .internal()
    .doc(
      "Enable the DataFrame query context. This feature is enabled by default, but has a " +
      "non-trivial performance overhead because of the stack trace collection.")
    .version("4.0.0")
    .booleanConf
    .createWithDefault(true)

  val LEGACY_JAVA_CHARSETS = buildConf("spark.sql.legacy.javaCharsets")
    .internal()
    .doc("When set to true, the functions like `encode()` can use charsets from JDK while " +
      "encoding or decoding string values. If it is false, such functions support only one of " +
      "the charsets: 'US-ASCII', 'ISO-8859-1', 'UTF-8', 'UTF-16BE', 'UTF-16LE', 'UTF-16', " +
      "'UTF-32'.")
    .version("4.0.0")
    .booleanConf
    .createWithDefault(false)

  val LEGACY_CODING_ERROR_ACTION = buildConf("spark.sql.legacy.codingErrorAction")
    .internal()
    .doc("When set to true, encode/decode functions replace unmappable characters with mojibake " +
      "instead of reporting coding errors.")
    .version("4.0.0")
    .booleanConf
    .createWithDefault(false)

  val LEGACY_UNIFORM_INTEGRAL_TRUNCATE =
    buildConf("spark.sql.legacy.uniformIntegralTruncate")
      .internal()
      .doc("When set to true, uniform(min, max) with integral bounds truncates a double drawn " +
        "from [min, max) toward zero. This never returns a positive max or a negative min and " +
        "returns zero twice as often as other values when the range spans zero. When false, " +
        "each integer in the closed range [min, max] is equally likely.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_KEEP_INPUT_COLUMN_COERCION_ON_RE_RESOLUTION =
    buildConf("spark.sql.legacy.keepInputColumnCoercionOnReResolution")
      .internal()
      .doc("When set to true, a name in HAVING, ORDER BY or a filter over an aggregate that is " +
        "first resolved to a column of the aggregate's input, and then re-resolved to a SELECT " +
        "alias, an outer column or a session variable because the column is neither grouped nor " +
        "aggregated, keeps the type coercion and the field, element or key extractions done for " +
        "the input column's type. When false, they are done again for the type of the " +
        "expression it is re-resolved to, except where the analyzer keeps the previous " +
        "analysis, for example for some expressions holding a parameter marker that the " +
        "analyzer rather than the parser binds.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_EVAL_CURRENT_TIME = buildConf("spark.sql.legacy.earlyEvalCurrentTime")
    .internal()
    .doc("When set to true, evaluation and constant folding will happen for now() and " +
      "current_timestamp() expressions before finish analysis phase. " +
      "This flag will allow a bit more liberal syntax but it will sacrifice correctness - " +
      "Results of now() and current_timestamp() can be different for different operations " +
      "in a single query."
    )
    .version("4.0.0")
    .booleanConf
    .createWithDefault(false)

  val LEGACY_BANG_EQUALS_NOT = buildConf("spark.sql.legacy.bangEqualsNot")
    .internal()
    .doc("When set to true, '!' is a lexical equivalent for 'NOT'. That is '!' can be used " +
      "outside of the documented prefix usage in a logical expression. " +
      "Examples are: `expr ! IN (1, 2)` and `expr ! BETWEEN 1 AND 2`, but also `IF ! EXISTS`."
    )
    .version("4.0.0")
    .booleanConf
    .createWithDefault(false)

  val ORDERING_AWARE_LIMIT_OFFSET = buildConf("spark.sql.orderingAwareLimitOffset")
    .internal()
    .doc("When set to true, a local sort will be inserted between GlobalLimitExec and " +
      "single-partition ShuffleExchangeExec, if the underlying plan produces sorted data. " +
      "This is because shuffle reader in Spark fetches shuffle blocks in a random order and " +
      "can not preserve the data ordering, while LIMIT/OFFSET must preserve ordering.")
    .version("4.0.0")
    .booleanConf
    .createWithDefault(true)

  val LEGACY_ORDERING_AWARE_LIMIT_OFFSET_IGNORE_GENERATE =
    buildConf("spark.sql.legacy.orderingAwareLimitOffset.ignoreGenerate")
      .internal()
      .doc("When true, the local sort for a non-root LIMIT/OFFSET is not inserted when a " +
        "generator or a Python UDTF sits between the sort and the limit, so the limit may keep " +
        "arbitrary rows.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_ORDERING_AWARE_LIMIT_OFFSET_IGNORE_SORTED_INPUT =
    buildConf("spark.sql.legacy.orderingAwareLimitOffset.ignoreSortedInputWithoutGlobalSort")
      .internal()
      .doc("When true, the local sort for a non-root LIMIT/OFFSET is inserted only for a " +
        "global sort below the limit, and not for other sorted inputs, such as the scan of a " +
        "cached global sort or a range partitioned input whose partitions are sorted by the " +
        "range partitioning columns first, so the limit may keep arbitrary rows of them.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val COLLECT_LIMIT_ORDERED_GATHER_ENABLED =
    buildConf("spark.sql.execution.collectLimit.orderedGather.enabled")
      .internal()
      .doc("When true, the executor-side CollectLimitExec gather returns the child partitions in " +
        "partition index order before applying LIMIT and OFFSET when the child is a global sort, " +
        "a cached global sort, or a range-partitioned sorted input, through order-keeping " +
        "operators, as for a non-root LIMIT/OFFSET. Each non-empty map output is read by its " +
        "own shuffle reader, and the next map outputs are fetched while one is returned: up to " +
        "spark.reducer.maxSizeInFlight bytes ahead of it, and up to " +
        "spark.sql.execution.collectLimit.orderedGather.maxMapOutputsInFlight map outputs. " +
        "Only used with the sort shuffle manager. With another shuffle manager, such as a " +
        "shuffle plugin, the gather returns the partitions in arrival order, as when this is " +
        "false, and logs a warning once.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val COLLECT_LIMIT_ORDERED_GATHER_MAX_MAP_OUTPUTS_IN_FLIGHT =
    buildConf("spark.sql.execution.collectLimit.orderedGather.maxMapOutputsInFlight")
      .internal()
      .doc("The maximum number of map outputs that the ordered CollectLimitExec gather reads at " +
        "a time, counting the one being returned. Each is read with at most one request, so " +
        "spark.reducer.maxReqsInFlight also caps it. spark.reducer.maxBlocksInFlightPerAddress " +
        "is not applied across them.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .intConf
      .checkValue(_ > 0, "value should be positive")
      .createWithDefault(100)

  val LAZY_SET_OPERATOR_OUTPUT = buildConf("spark.sql.lazySetOperatorOutput.enabled")
    .internal()
    .doc(
      "When set to true, Except/Intersect/Union operator's output will be a lazy val. It " +
      "is a performance optimization for querires with a large number of stacked set operators. " +
      "This is because of rules like WidenSetOperationTypes that traverse the logical plan tree " +
      "and call output on each Except/Intersect/Union node. Such traversal has quadratic " +
      "complexity: O(number_of_nodes * (1 + 2 + 3  + ... + number_of_nodes))."
    )
    .version("4.0.0")
    .booleanConf
    .createWithDefault(true)

  val UNION_OUTPUT_PARTITIONING =
    buildConf("spark.sql.unionOutputPartitioning")
      .internal()
      .doc("When set to true, the output partitioning of UnionExec will be the same as the " +
        "input partitioning if its children have same partitioning. Otherwise, it will be a " +
        "default partitioning. The value is read once per physical preparation, and the decision " +
        "taken with it, so the exchanges planned around a UnionExec and the decision it executes " +
        "under agree. One decided to concatenate keeps reporting the default partitioning if its " +
        "children come to share one afterwards.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  val PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED =
    buildConf("spark.sql.adaptive.pushDownShuffleThroughUnion.enabled")
      .internal()
      .doc("When true, pushes an EnsureRequirements shuffle below a union during AQE query " +
        "stage preparation. The shuffle and the target are hash or V2 keyed layouts. A V2 keyed " +
        "target additionally requires " +
        "spark.sql.adaptive.pushDownShuffleThroughUnion.allowV2Bucketing.enabled, " +
        "which the V2 bucketing settings further gate; it is off by default. Eligible " +
        "children already reporting the target keep their layouts; under a keyed target so do " +
        "an unmarked child whose keys are a subset of the domain's and a marked child that " +
        "declares the domain's list in the same order and still routes by hash. Every other " +
        "child, including an ineligible one that reports the target, is retargeted or given a " +
        "new exchange. The target partition count must be at least the smaller of " +
        "the replaced exchange's count and the effective initial shuffle count, and at most a " +
        s"bounded multiple of the larger; the initial count includes " +
        s"${COALESCE_PARTITIONS_INITIAL_PARTITION_NUM.key} when set. Requires " +
        s"${UNION_OUTPUT_PARTITIONING.key}. Removing the union's exchange can reduce AQE skew " +
        "handling and join conversion opportunities. Keeping a shuffled join child's layout " +
        "can make skew optimization or local reads violate ancestor requirements; AQE then " +
        "rejects the optimization or adds a shuffle when skew optimization is forced. Join " +
        "inputs and join branches are opt-in. Only SimpleCostEvaluator compensates the added " +
        "exchanges; custom evaluators should account for them, or AQE may reject the re-plan " +
        "and its other runtime optimizations.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val PUSH_DOWN_SHUFFLE_THROUGH_UNION_PARTIAL_REPLAY_ENABLED =
    buildConf("spark.sql.adaptive.pushDownShuffleThroughUnion.partialReplay.enabled")
      .internal()
      .doc("When the whole-plan check rejects a push-down proposal, the rule plans the same " +
        "query with keyed targets off, which is the base policy, and keeps that plan when the " +
        "whole plan holds; otherwise it falls back to the whole-plan retry on the removed " +
        "layouts. When enabled, the rule also replays the proposal one site at a time: keyed " +
        "targets on top of the hash-only plan, or the proposal itself over the input plan when " +
        "that pass changes nothing or fails. In the replay over the input plan a site the whole " +
        "plan rejects takes the layout of the exchange it removes; the replay visits a site " +
        "before the sites that contain it, so a nested union can shuffle an inner site's moved " +
        "legs a second time. A replayed site is kept only while the whole plan still holds. " +
        "Each attempt re-derives the whole plan, and a site in the replay over the input plan " +
        "can try two targets, so a rejected proposal costs up to two rewrites and checks per " +
        "candidate site when enabled.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val PUSH_DOWN_SHUFFLE_THROUGH_UNION_LOOK_THROUGH_OPERATORS_ENABLED =
    buildConf("spark.sql.adaptive.pushDownShuffleThroughUnion.lookThroughOperators.enabled")
      .internal()
      .doc("When set to true, the shuffle push-down through a union may look through the " +
        "operators between the shuffle and the union: a project, a local sort, a filter, a " +
        "partial aggregate and a partial window group limit. A filter, a partial aggregate and " +
        "a partial window group limit reduce the data on their way, so the child is then " +
        "shuffled before the reduction, which can send substantially more data than the single " +
        "shuffle it replaces. The reducing operator remains above the union; target ranking " +
        "does not estimate the reduction lost by moved branches, so that cost can outweigh " +
        "the shuffle saving on retained branches. Requires " +
        s"${PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key} to be enabled.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val PUSH_DOWN_SHUFFLE_THROUGH_UNION_MAX_TARGET_PARTITION_NUM_FACTOR =
    buildConf(
      "spark.sql.adaptive.pushDownShuffleThroughUnion.maxTargetPartitionNumFactor")
      .internal()
      .doc("The maximum target partition count is this factor times the larger of the replaced " +
        "exchange's partition count and the effective initial shuffle count. One keeps a target " +
        "within the plan's own scale; a larger factor lets a branch retain a modestly larger " +
        "layout instead of being shuffled. Requires " +
        s"${PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key} to be enabled.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .doubleConf
      .checkValue(f => f >= 1.0 && f < Double.PositiveInfinity,
        "The target partition count factor must be finite and at least one.")
      .createWithDefault(1.0)

  val PUSH_DOWN_SHUFFLE_THROUGH_UNION_KEEP_NON_COALESCIBLE_BRANCHES_ENABLED =
    buildConf(
      "spark.sql.adaptive.pushDownShuffleThroughUnion.keepNonCoalescibleBranches.enabled")
      .internal()
      .doc("When set to true, fixed-count shuffles, bucketed or cached scans, and branches " +
        "containing exploding joins may offer push-down targets. This can prevent coalescing " +
        "of the consumer's compatible shuffle group or reduce its target partition size. " +
        "Rebalance shuffles remain ineligible. This only restricts targets when " +
        s"${COALESCE_PARTITIONS_ENABLED.key} is on and every consumer input path reaches an " +
        "exchange boundary. A non-exchange input already prevents the compatible group from " +
        "coalescing, so these targets remain eligible in that case. Targets are still bounded " +
        s"by ${PUSH_DOWN_SHUFFLE_THROUGH_UNION_MAX_TARGET_PARTITION_NUM_FACTOR.key}. Requires " +
        s"${PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key} to be enabled.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val PUSH_DOWN_SHUFFLE_THROUGH_UNION_MAX_MOVED_BRANCHES =
    buildConf("spark.sql.adaptive.pushDownShuffleThroughUnion.maxMovedBranches")
      .internal()
      .doc("The maximum number of union children to move onto a push-down target. Existing " +
        "unshared requirement or column-repartition exchanges may be retargeted; other moved " +
        "children get a new exchange. Child count and order are preserved. Targets requiring " +
        "more moved children are skipped. Zero only allows targets already offered by every " +
        "child. Requires " +
        s"${PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key} to be enabled.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .intConf
      .checkValue(_ >= 0, "The maximum number of moved branches must be non-negative.")
      .createWithDefault(3)

  val PUSH_DOWN_SHUFFLE_THROUGH_UNION_MAX_UNION_CHILDREN =
    buildConf("spark.sql.adaptive.pushDownShuffleThroughUnion.maxUnionChildren")
      .internal()
      .doc("The maximum total number of union children eligible for shuffle push-down, " +
        "including kept and moved children. Zero disables push-down. This bounds the number " +
        "of branch tails executed sequentially within each union output task.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .intConf
      .checkValue(_ >= 0, "The maximum number of union children must be non-negative.")
      .createWithDefault(10)

  val PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_V2_BUCKETING_ENABLED =
    buildConf("spark.sql.adaptive.pushDownShuffleThroughUnion.allowV2Bucketing.enabled")
      .internal()
      .doc("When true, union shuffle push-down may use a V2 keyed layout as the union's " +
        "output, whether the shuffle it replaces was keyed or hash. A child already reporting " +
        "the picked domain keeps its layout, and so does an unmarked child reporting a subset " +
        "of its keys; a marked child has to declare the domain's list in the same order and " +
        "still route unlisted keys by hash. The " +
        "other children are shuffled onto the domain, and rows of a key the domain does not " +
        "declare are routed by hash, which the layout records. The grouping above the rebuilt " +
        "union keeps the claim to that key set. When false, the rule uses hash layouts only. " +
        s"Requires ${PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key}, " +
        s"${V2_BUCKETING_ENABLED.key} and ${V2_BUCKETING_SHUFFLE_ENABLED.key}, since a child " +
        s"may be shuffled onto the domain, with " +
        s"${V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key} disabled. " +
        "A target naming only part of the consumer's cluster keys needs " +
        s"${V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key} disabled and " +
        "spark.sql.adaptive.pushDownShuffleThroughUnion.allowPartitionKeysSubsetOfClusterKeys." +
        "enabled on. A target partitioned by a transform over the cluster keys, such as " +
        "bucket(n, id), needs the subset permission whatever " +
        s"${V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key} is set to. " +
        "A source-reported keyed layout is kept only when the consumer's shuffle group cannot " +
        s"coalesce: ${COALESCE_PARTITIONS_ENABLED.key} off, " +
        s"${PUSH_DOWN_SHUFFLE_THROUGH_UNION_KEEP_NON_COALESCIBLE_BRANCHES_ENABLED.key} on, or " +
        "a consumer whose inputs do not all reach an exchange, which the rule admits without " +
        "either setting. A keyed target kept at an inner union site leaves a grouped layout " +
        "that an enclosing union site cannot take as its target, so a nested union can shuffle " +
        "the inner site's moved legs a second time.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_PARTITION_KEYS_SUBSET_OF_CLUSTER_KEYS_ENABLED =
    buildConf(
      "spark.sql.adaptive.pushDownShuffleThroughUnion.allowPartitionKeysSubsetOfClusterKeys.enabled"
    )
      .internal()
      .doc("When true, shuffle push-down may use partition keys that are a subset of the " +
        s"consumer's clustering keys if ${REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key} " +
        "is false and the consumer accepts that distribution. Such targets can concentrate " +
        "rows in fewer partitions. A V2 keyed target partitioned by a transform over the " +
        "clustering keys, such as bucket(n, id), needs this permission even when it covers " +
        "every one of them, and a V2 keyed target naming part of the clustering keys also " +
        s"needs ${V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key} off. When " +
        "false, targets must match all clustering keys.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_WITH_SUBQUERIES_ENABLED =
    buildConf("spark.sql.adaptive.pushDownShuffleThroughUnion.allowWithSubqueries.enabled")
      .internal()
      .doc("When true, allows shuffle push-down in queries containing scalar, IN or dynamic " +
        "pruning subqueries, including scalar builds injected by runtime Bloom filters even " +
        "when the SQL has no explicit subquery. Independent adaptive plans can differ, " +
        "reducing exchange reuse or disabling broadcast-only dynamic partition pruning. Failed " +
        "broadcast reuse can remove the pruning filter and scan all fact partitions, which " +
        "can outweigh the build-side shuffle saving. When false, push-down is disabled for " +
        "the main query and all its subqueries.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_JOIN_INPUTS_ENABLED =
    buildConf("spark.sql.adaptive.pushDownShuffleThroughUnion.allowJoinInputs.enabled")
      .internal()
      .doc("When true, allows shuffle push-down for inputs of shuffled joins. Removing a " +
        "direct shuffle stage can prevent adaptive skew join optimization or join conversion.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val PUSH_DOWN_SHUFFLE_THROUGH_UNION_KEEP_JOIN_BRANCHES_ENABLED =
    buildConf("spark.sql.adaptive.pushDownShuffleThroughUnion.keepJoinBranches.enabled")
      .internal()
      .doc("When true, union children may offer layouts produced by shuffled joins above their " +
        "shuffle boundaries, or by broadcast-hash-join probes backed by requirement shuffles, " +
        "including their query stages and adaptive reads. Depending on those layouts can " +
        "prevent skew optimization or local shuffle reads. Forced skew optimization may " +
        "restore a shuffle above the union after moved branches have already shuffled, " +
        "shuffling those branches a second time. This opt-in does not prevent that trade-off.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val SINGLE_TASK_EXECUTION_ENABLED =
    buildConf("spark.sql.optimizer.singleTaskExecution.enabled")
      .doc("When true, eligible query fragments that read a small single-partition scan can run " +
        "in a single task, skipping the shuffle that would otherwise be inserted before an " +
        "operator such as a sort or aggregation. This avoids the scheduling overhead of an " +
        "unnecessary shuffle for small, low-latency queries.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val SINGLE_TASK_EXECUTION_AGGREGATION =
    buildConf("spark.sql.optimizer.singleTaskExecution.aggregation")
      .internal()
      .doc("When true, and 'spark.sql.optimizer.singleTaskExecution.enabled' is also true, " +
        "enable the single-task optimization for query plans with aggregation operators.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .fallbackConf(SINGLE_TASK_EXECUTION_ENABLED)

  val SINGLE_TASK_EXECUTION_EXPAND =
    buildConf("spark.sql.optimizer.singleTaskExecution.expand")
      .internal()
      .doc("When true, and 'spark.sql.optimizer.singleTaskExecution.enabled' is also true, " +
        "enable the single-task optimization for query plans with expand operators.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .fallbackConf(SINGLE_TASK_EXECUTION_ENABLED)

  val SINGLE_TASK_EXECUTION_LIMIT_OFFSET =
    buildConf("spark.sql.optimizer.singleTaskExecution.limitOffset")
      .internal()
      .doc("When true, and 'spark.sql.optimizer.singleTaskExecution.enabled' is also true, " +
        "enable the single-task optimization for query plans with limit or offset operators.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .fallbackConf(SINGLE_TASK_EXECUTION_ENABLED)

  val SINGLE_TASK_EXECUTION_SORT =
    buildConf("spark.sql.optimizer.singleTaskExecution.sort")
      .internal()
      .doc("When true, and 'spark.sql.optimizer.singleTaskExecution.enabled' is also true, " +
        "enable the single-task optimization for query plans with sort operators.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .fallbackConf(SINGLE_TASK_EXECUTION_ENABLED)

  val SINGLE_TASK_EXECUTION_WINDOW =
    buildConf("spark.sql.optimizer.singleTaskExecution.window")
      .internal()
      .doc("When true, and 'spark.sql.optimizer.singleTaskExecution.enabled' is also true, " +
        "enable the single-task optimization for query plans with window operators.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .fallbackConf(SINGLE_TASK_EXECUTION_ENABLED)

  val SINGLE_TASK_EXECUTION_MAX_NUM_FILES =
    buildConf("spark.sql.optimizer.singleTaskExecution.maxNumFiles")
      .internal()
      .doc("The maximum number of files that a file scan may have for the single-task " +
        "optimization to apply to it.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .intConf
      .createWithDefault(1)

  val SINGLE_TASK_EXECUTION_MIN_NUM_FILES =
    buildConf("spark.sql.optimizer.singleTaskExecution.minNumFiles")
      .internal()
      .doc("The minimum number of files that a file scan may have for the single-task " +
        "optimization to apply to it.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .intConf
      .createWithDefault(1)

  val SINGLE_TASK_EXECUTION_MIN_NUM_BYTES =
    buildConf("spark.sql.optimizer.singleTaskExecution.minNumBytes")
      .internal()
      .doc("The minimum total size in bytes that a file scan may have for the single-task " +
        "optimization to apply to it.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .longConf
      .createWithDefault(1)

  val SINGLE_TASK_EXECUTION_LOCAL_TABLE_SCAN_MIN_ROWS =
    buildConf("spark.sql.optimizer.singleTaskExecution.localTableScan.minRows")
      .internal()
      .doc("The minimum number of rows that a local in-memory relation may have for the " +
        "single-task optimization to apply to it.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .intConf
      .createWithDefault(1)

  val SINGLE_TASK_EXECUTION_LOCAL_TABLE_SCAN_THRESHOLD =
    buildConf("spark.sql.optimizer.singleTaskExecution.localTableScan.threshold")
      .internal()
      .doc("The maximum number of rows that a local in-memory relation may have for the " +
        "single-task optimization to apply to it.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .intConf
      .createWithDefault(1000)

  val LEGACY_PARSE_QUERY_WITHOUT_EOF = buildConf("spark.sql.legacy.parseQueryWithoutEof")
    .internal()
    .doc(
      "When set to true, ParserInterface#parseQuery(...) is going to use base `query` grammar " +
      "term without EOF resulting in some queries (like `SELECT 1 UNION SELECT 2`) to be parsed " +
      "incorrectly - `UNION` will be treated as an alias, and the rest of SQL input will be " +
      "thrown away."
    )
    .version("4.0.0")
    .booleanConf
    .createWithDefault(false)

  val LEGACY_DF_WRITER_V2_IGNORE_PATH_OPTION =
    buildConf("spark.sql.legacy.dataFrameWriterV2IgnorePathOption")
      .internal()
      .doc("When set to true, DataFrameWriterV2 ignores the 'path' option and always write data " +
        "to the default table location.")
      .version("3.5.6")
      .booleanConf
      .createWithDefault(false)

  val CTE_RELATION_DEF_MAX_ROWS =
    buildConf("spark.sql.cteRelationDefMaxRows.enabled")
      .internal()
      .doc(
        "When set to true, CTERelationDef.maxRows would output the correct value from the " +
        "child plan. This is necessary for correct scalar subquery validation in the " +
        "single-pass Analyzer."
      )
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  val VARIABLES_UNDER_IDENTIFIER_IN_VIEW =
    buildConf("spark.sql.legacy.allowSessionVariableInPersistedView")
      .internal()
      .doc(
        "When set to true, a persisted view or SQL function may read session variables " +
        "through IDENTIFIER clauses in its body. Throw otherwise."
      )
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val RUN_COLLATION_TYPE_CASTS_BEFORE_ALIAS_ASSIGNMENT =
    buildConf("spark.sql.runCollationTypeCastsBeforeAliasAssignment.enabled")
      .internal()
      .doc(
        "When set to true, rules like ResolveAliases or ResolveAggregateFunctions will run " +
        "CollationTypeCasts before alias assignment. This is necessary for correct alias " +
        "generation."
      )
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  val PIPELINES_STREAM_STATE_POLLING_INTERVAL = {
    buildConf("spark.sql.pipelines.execution.streamstate.pollingInterval")
      .internal()
      .doc(
        "Interval in seconds at which the stream state is polled for changes. This is used to " +
          "check if the stream has failed and needs to be restarted."
      )
      .version("4.1.0")
      .timeConf(TimeUnit.SECONDS)
      .createWithDefault(1)
  }

  val PIPELINES_WATCHDOG_MIN_RETRY_TIME_IN_SECONDS = {
    buildConf("spark.sql.pipelines.execution.watchdog.minRetryTime")
      .internal()
      .doc(
        "Initial duration in seconds between the time when we notice a flow has failed and " +
          "when we try to restart the flow. The interval between flow restarts doubles with " +
          "every stream failure up to the maximum value set in " +
          "`pipelines.execution.watchdog.maxRetryTime`."
      )
      .version("4.1.0")
      .timeConf(TimeUnit.SECONDS)
      .checkValue(v => v > 0, "Watchdog minimum retry time must be at least 1 second.")
      .createWithDefault(5)
  }

  val PIPELINES_WATCHDOG_MAX_RETRY_TIME_IN_SECONDS = {
    buildConf("spark.sql.pipelines.execution.watchdog.maxRetryTime")
      .internal()
      .doc(
        "Maximum time interval in seconds at which flows will be restarted."
      )
      .version("4.1.0")
      .timeConf(TimeUnit.SECONDS)
      .createWithDefault(3600)
  }

  val PIPELINES_MAX_CONCURRENT_FLOWS = {
    buildConf("spark.sql.pipelines.execution.maxConcurrentFlows")
      .internal()
      .doc(
        "Max number of flows to execute at once. Used to tune performance for triggered " +
          "pipelines. Has no effect on continuous pipelines."
      )
      .version("4.1.0")
      .intConf
      .createWithDefault(16)
  }


  val PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK = {
    buildConf("spark.sql.pipelines.timeoutMsForTerminationJoinAndLock")
      .internal()
      .doc("Timeout in milliseconds to grab a lock for stopping update - default is 1hr.")
      .version("4.1.0")
      .timeConf(TimeUnit.MILLISECONDS)
      .checkValue(v => v > 0L, "Timeout for lock must be at least 1 millisecond.")
      .createWithDefault(60 * 60 * 1000)
  }

  val PIPELINES_MAX_FLOW_RETRY_ATTEMPTS = {
    buildConf("spark.sql.pipelines.maxFlowRetryAttempts")
      .doc("Maximum number of times a flow can be retried")
      .version("4.1.0")
      .intConf
      .createWithDefault(2)
  }

  val PIPELINES_EVENT_QUEUE_CAPACITY = {
    buildConf("spark.sql.pipelines.event.queue.capacity")
      .internal()
      .doc("Capacity of the event queue used in pipelined execution. When the queue is full, " +
        "non-terminal FlowProgressEvents will be dropped.")
      .version("4.1.0")
      .intConf
      .checkValue(v => v > 0, "Event queue capacity must be positive.")
      .createWithDefault(1000)
  }

  val LEGACY_PIPELINES_KEEP_STREAMING_TABLE_COLUMN_METADATA = {
    buildConf("spark.sql.legacy.pipelines.streamingTable.keepExistingColumnMetadata")
      .internal()
      .doc("When true, an incremental update of a Declarative Pipelines streaming table keeps " +
        "the column comments and other column metadata the table already has on the columns " +
        "it shares with the pipeline's declared or inferred schema, as Spark 4.4 does. When " +
        "false (default), those columns take their metadata from the pipeline's schema, as a " +
        "full refresh and an update of a materialized view do.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)
  }

  val HADOOP_LINE_RECORD_READER_ENABLED =
    buildConf("spark.sql.execution.datasources.hadoopLineRecordReader.enabled")
      .internal()
      .doc("Enable the imported Hadoop's LineRecordReader. This was imported and renamed to " +
        "HadoopLineRecordReader to add support for compression option and other " +
        "future codecs like ZSTD, etc. Setting the conf to false will use the LineRecordReader " +
        "class from the hadoop jar instead of the imported one, for reads without the " +
        "`decompression` option. The option requires the imported reader: a read that sets it " +
        "fails while the conf is false, and a read already planned with it keeps using the " +
        "imported reader.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  val ENFORCE_TYPE_COERCION_BEFORE_UNION_DEDUPLICATION =
    buildConf("spark.sql.enforceTypeCoercionBeforeUnionDeduplication.enabled")
      .internal()
      .doc(
        "When set to true, we enforce type coercion to run before deduplication of UNION " +
        "children outputs. Otherwise, order is relative to rule ordering."
      )
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  val PRIORITIZE_ORDINAL_RESOLUTION_IN_SORT =
    buildConf("spark.sql.prioritizeOrdinalResolutionInSort.enabled")
      .internal()
      .doc(
        "When set to true, we prioritize ordinal resolution in Sort over other expressions. " +
        "Otherwise, no order is enforced."
      )
      .version("4.1.0")
      .booleanConf
      .createWithDefault(true)

  val LEGACY_TRUNCATE_FOR_EMPTY_REGEX_SPLIT =
    buildConf("spark.sql.legacy.truncateForEmptyRegexSplit")
      .internal()
      .doc("When set to true, splitting a string of length n using an empty regex with a " +
        "positive limit discards the last n - limit characters." +
        "For example: SELECT split('abcd', '', 2) returns ['a', 'b']." +
        "When set to false, the last element of the resulting array contains all input beyond " +
        "the last matched regex." +
        "For example: SELECT split('abcd', '', 2) returns ['a', 'bcd']." +
        "According to the description of the split function, this should be set to false by " +
        "default. See SPARK-49968 for details.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_TO_CHAR_FORMAT_ZERO_AS_BLANK =
    buildConf("spark.sql.legacy.toChar.formatZeroAsBlank")
      .internal()
      .doc("When set to true, to_char restores the results of Spark 4.3 and earlier, which " +
        "leave out the ones digit of a zero value for some format strings with no digits after " +
        "the decimal point. For example: SELECT to_char(0, '999') returns '   ' and " +
        "SELECT to_char(0, '999S') returns '+   '. When set to false, the ones digit is kept: " +
        "they return '  0' and '  0+'.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_XML_PARSER_ENABLED = {
    buildConf("spark.sql.legacy.useLegacyXMLParser")
      .internal()
      .doc(
        "When set to true, use the legacy XML parser for parsing XML files. " +
        "Compared to the default parser, the legacy parser has less stringent validation checks " +
        "for malformed content, but it's less memory-efficient"
      )
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)
  }

  val XML_VARIANT_RESPECT_INFER_SCHEMA =
    buildConf("spark.sql.xml.variant.respectInferSchema")
      .internal()
      .doc(
        "Kill switch for the SPARK-56554 fix. When true (default), the XML to Variant parser " +
        "honors the 'inferSchema' option: if 'inferSchema' is false, primitive leaf values " +
        "(text and attributes) are preserved as strings inside the Variant instead of being " +
        "inferred as boolean, long, or decimal. Set this conf to false to restore the " +
        "pre-SPARK-56554 behavior of always inferring types regardless of the 'inferSchema' " +
        "option. Deprecated: use the 'variantPrimitivesAsString' XML option instead, which " +
        "takes precedence over this conf when set."
      )
      .version("4.1.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val XML_SCHEMA_INFERENCE_INCREMENTAL_TYPECASTING =
    buildConf("spark.sql.xml.schemaInference.incrementalTypeCasting.enabled")
      .internal()
      .doc(
        "When true (default), XML schema inference refines the type inferred for each field " +
        "incrementally: each value is parsed starting from the type inferred for that field so " +
        "far, rather than probing every candidate type from scratch. This avoids redundant parse " +
        "attempts once a field has widened to a broader type. This matches the incremental " +
        "inference already used by the CSV datasource. Set to false to restore the legacy " +
        "behavior of inferring each value independently and merging afterwards.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(true)

  val ASSUME_ANSI_FALSE_IF_NOT_PERSISTED =
    buildConf("spark.sql.assumeAnsiFalseIfNotPersisted.enabled")
      .internal()
      .doc("If enabled, assume ANSI mode is false if not persisted during view or UDF " +
        "creation. Otherwise use the default value.")
      .version("4.0.1")
      .booleanConf
      .createWithDefault(true)

  val MERGE_INTO_NESTED_TYPE_COERCION_ENABLED =
    buildConf("spark.sql.mergeNestedTypeCoercion.enabled")
      .internal()
      .doc("If enabled, allow MERGE INTO to coerce source nested types if they have less" +
        "nested fields than the target table's nested types. This is experimental and" +
        "the semantics may change.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(false)

  val MERGE_SINGLE_INSERT_DEFERRED_CONSTANT_FOLDING_ENABLED =
    buildConf("spark.sql.optimizer.mergeSingleInsertDeferredConstantFolding.enabled")
      .internal()
      .doc("When true, single-clause insert-only MERGE can use MergeRows to defer " +
        "failures detected by an analysis-time constant-folding probe. At runtime, deferred " +
        "values are evaluated only for rows the clause selects, and deferred conditions only " +
        "for unmatched source rows that reach the clause. Subquery and window " +
        "values, scalar Python or external UDFs in values or conditions, and queries excluding " +
        "ConstantFolding keep the Project plan and eager folding. String-valued folds of current " +
        "catalog, database, path or user functions in conditions keep source filtering when the " +
        "probe finds no failing constant; folds exposed by resolving those functions stay " +
        "eager. A deferred condition keeps the full source filter when ON or source-plan " +
        "expressions may fail on rejected rows. That condition retains eager folding, while " +
        "failed values can still use MergeRows. " +
        "The probe can miss failures exposed by later optimizer rewrites, including those " +
        "for NULLIF and BETWEEN. SpecialDatetimeValues eagerly evaluates strings cast to DATE, " +
        "TIMESTAMP or TIMESTAMP_NTZ before constant folding, so failing string expressions " +
        "in those casts are not deferred. Code generation can evaluate constant arguments, " +
        "such as the scale of round or bround, before any row selects the clause. The fallback " +
        "can prevent source-condition pushdown and filters inferred for the target, causing " +
        "additional source or target partitions to be scanned. Reading rows or files that " +
        "a filter would skip can also fail on malformed data or unreadable files. It can prevent " +
        "nested-field pruning of source columns and elimination of repeated subexpressions " +
        "in generated action projections that retain foldable constants. " +
        "It can also require an extra shuffle and sort to " +
        "satisfy the write's distribution and ordering, increasing scan, join, write and " +
        "per-row evaluation work. " +
        "When false, it keeps the Project rewrite and eager constant folding without the " +
        "analysis-time probe.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val INSERT_INTO_NESTED_TYPE_COERCION_ENABLED =
    buildConf("spark.sql.insertNestedTypeCoercion.enabled")
      .internal()
      .doc("If enabled, allow INSERT INTO WITH SCHEMA EVOLUTION to fill missing nested " +
        "struct fields with null when the source has fewer nested fields than the target " +
        "table. Also relaxes by-position column-count enforcement so trailing missing " +
        "top-level columns are filled with their default value (or null). This is " +
        "experimental and the semantics may change.")
      .version("4.2.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val LEGACY_IGNORE_METADATA_COLUMN_ASSIGNMENTS =
    buildConf("spark.sql.legacy.ignoreMetadataColumnAssignments")
      .internal()
      .doc("When true, UPDATE and MERGE on a Data Source V2 table do not reject assignments to " +
        "metadata columns of the table, as in Spark 4.3 and earlier, where such assignments " +
        "passed analysis and were usually ignored. When false, such assignments fail analysis, " +
        "because the values of metadata columns are produced by the data source.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.SESSION)
      .booleanConf
      .createWithDefault(false)

  val TIME_TYPE_ENABLED =
    buildConf("spark.sql.timeType.enabled")
      .internal()
      .doc("When true, the TIME data type is supported.")
      .version("4.1.0")
      .booleanConf
      .createWithDefault(Utils.isTesting)

  val PROTOBUF_EXTENSIONS_SUPPORT_ENABLED =
    buildConf("spark.sql.function.protobufExtensions.enabled")
      .doc("When true, the from_protobuf and to_protobuf operators will support proto2 " +
        "extensions when a binary file descriptor set is provided. This property will have no " +
        "effect for the overloads taking a Java class name instead of a file descriptor set.")
      .version("4.2.0")
      .booleanConf
      .createWithDefault(false)

  val PROTOBUF_DESCRIPTOR_CACHE_SIZE =
    buildConf("spark.sql.protobuf.descriptorCacheSize")
      .internal()
      .doc("Maximum number of entries in the per-JVM cache of parsed Protobuf FileDescriptor " +
        "graphs built from a binary FileDescriptorSet, used by from_protobuf/to_protobuf. This " +
        "knob only bounds memory (each graph can be hundreds of KB). Setting it to 0 disables " +
        "the cache entirely and acts as an immediate kill-switch; a non-zero size bound is fixed " +
        "when the cache is first built for a JVM, so changing it has no effect on an " +
        "already-built cache.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .intConf
      .checkValue(_ >= 0, "descriptorCacheSize must be non-negative; 0 disables the cache")
      .createWithDefault(8)

  val LISTAGG_ALLOW_DISTINCT_CAST_WITH_ORDER =
    buildConf("spark.sql.listagg.allowDistinctCastWithOrder.enabled")
      .internal()
      .doc("When true, LISTAGG(DISTINCT expr) WITHIN GROUP (ORDER BY expr) is allowed on " +
        "non-string expr when the implicit cast to string preserves equality (e.g., integer, " +
        "decimal, date). When false, the function argument and ORDER BY expression must have " +
        "the exact same type, which requires explicit casts.")
      .version("4.2.0")
      .booleanConf
      .createWithDefault(true)

  /**
   * Holds information about keys that have been deprecated.
   *
   * @param key The deprecated key.
   * @param version Version of Spark where key was deprecated.
   * @param comment Additional info regarding to the removed config. For example,
   *                reasons of config deprecation, what users should use instead of it.
   */
  case class DeprecatedConfig(key: String, version: String, comment: String) {
    def toDeprecationString: String = {
      s"The SQL config '$key' has been deprecated in Spark v$version " +
        s"and may be removed in the future. $comment"
    }
  }

  /**
   * Maps deprecated SQL config keys to information about the deprecation.
   *
   * The extra information is logged as a warning when the SQL config is present
   * in the user's configuration.
   */
  val deprecatedSQLConfigs: Map[String, DeprecatedConfig] = {
    val configs = Seq(
      DeprecatedConfig(
        PANDAS_GROUPED_MAP_ASSIGN_COLUMNS_BY_NAME.key, "2.4",
        "The config allows to switch to the behaviour before Spark 2.4 " +
          "and will be removed in the future releases."),
      DeprecatedConfig(ARROW_EXECUTION_ENABLED.key, "3.0",
        s"Use '${ARROW_PYSPARK_EXECUTION_ENABLED.key}' instead of it."),
      DeprecatedConfig(ARROW_FALLBACK_ENABLED.key, "3.0",
        s"Use '${ARROW_PYSPARK_FALLBACK_ENABLED.key}' instead of it."),
      DeprecatedConfig(SHUFFLE_TARGET_POSTSHUFFLE_INPUT_SIZE.key, "3.0",
        s"Use '${ADVISORY_PARTITION_SIZE_IN_BYTES.key}' instead of it."),
      DeprecatedConfig(OPTIMIZER_METADATA_ONLY.key, "3.0",
        "Avoid to depend on this optimization to prevent a potential correctness issue. " +
          "If you must use, use 'SparkSessionExtensions' instead to inject it as a custom rule."),
      DeprecatedConfig("spark.sql.sources.schemaStringLengthThreshold", "3.2",
        s"Use '${HIVE_TABLE_PROPERTY_LENGTH_THRESHOLD.key}' instead."),
      DeprecatedConfig(LEGACY_REPLACE_DATABRICKS_SPARK_AVRO_ENABLED.key, "3.2",
        """Use `.format("avro")` in `DataFrameWriter` or `DataFrameReader` instead."""),
      DeprecatedConfig(COALESCE_PARTITIONS_MIN_PARTITION_NUM.key, "3.2",
        s"Use '${COALESCE_PARTITIONS_MIN_PARTITION_SIZE.key}' instead."),
      DeprecatedConfig(PARQUET_REBASE_MODE_IN_READ.alternatives.head, "3.2",
        s"Use '${PARQUET_REBASE_MODE_IN_READ.key}' instead."),
      DeprecatedConfig(ESCAPED_STRING_LITERALS.key, "4.0",
        "Use raw string literals with the `r` prefix instead. "),
      DeprecatedConfig("spark.connect.copyFromLocalToFs.allowDestLocal", "4.0",
        "Use 'spark.sql.artifact.copyFromLocalToFs.allowDestLocal' instead."),
      DeprecatedConfig(ALLOW_ZERO_INDEX_IN_FORMAT_STRING.key, "4.0", "Increase indexes by 1 " +
        "in `strfmt` of the `format_string` function. Refer to the first argument by \"1$\"."),
      DeprecatedConfig(SHUFFLE_DEPENDENCY_FILE_CLEANUP_ENABLED.key, "4.1",
        s"Use '${CONNECT_SHUFFLE_DEPENDENCY_FILE_CLEANUP_ENABLED.key}' instead."),
      DeprecatedConfig(XML_VARIANT_RESPECT_INFER_SCHEMA.key, "4.4",
        "Use the 'variantPrimitivesAsString' XML option instead.")
    )

    Map(configs.map { cfg => cfg.key -> cfg } : _*)
  }

  /**
   * Holds information about keys that have been removed.
   *
   * @param key The removed config key.
   * @param version Version of Spark where key was removed.
   * @param defaultValue The default config value. It can be used to notice
   *                     users that they set non-default value to an already removed config.
   * @param comment Additional info regarding to the removed config.
   */
  case class RemovedConfig(key: String, version: String, defaultValue: String, comment: String) {
    if (VersionUtils.majorMinorPatchVersion(version).isEmpty) {
      throw SparkException.internalError(
        s"The removed SQL config $key has the wrong Spark version: $version")
    }
  }

  /**
   * The map contains info about removed SQL configs. Keys are SQL config names,
   * map values contain extra information like the version in which the config was removed,
   * config's default value and a comment.
   *
   * Please, add a removed SQL configuration property here only when it affects behaviours.
   * For example, `spark.sql.variable.substitute.depth` was not added as it virtually
   * became no-op later. By this, it makes migrations to new Spark versions painless.
   */
  val removedSQLConfigs: Map[String, RemovedConfig] = {
    val configs = Seq(
      RemovedConfig("spark.sql.fromJsonForceNullableSchema", "3.0.0", "true",
        "It was removed to prevent errors like SPARK-23173 for non-default value."),
      RemovedConfig(
        "spark.sql.legacy.allowCreatingManagedTableUsingNonemptyLocation", "3.0.0", "false",
        "It was removed to prevent loss of user data for non-default value."),
      RemovedConfig("spark.sql.legacy.compareDateTimestampInTimestamp", "3.0.0", "true",
        "It was removed to prevent errors like SPARK-23549 for non-default value."),
      RemovedConfig("spark.sql.parquet.int64AsTimestampMillis", "3.0.0", "false",
        "The config was deprecated since Spark 2.3. " +
        s"Use '${PARQUET_OUTPUT_TIMESTAMP_TYPE.key}' instead of it."),
      RemovedConfig("spark.sql.execution.pandas.respectSessionTimeZone", "3.0.0", "true",
        "The non-default behavior is considered as a bug, see SPARK-22395. " +
        "The config was deprecated since Spark 2.3."),
      RemovedConfig("spark.sql.optimizer.planChangeLog.level", "3.1.0", "trace",
        s"Please use `${PLAN_CHANGE_LOG_LEVEL.key}` instead."),
      RemovedConfig("spark.sql.optimizer.planChangeLog.rules", "3.1.0", "",
        s"Please use `${PLAN_CHANGE_LOG_RULES.key}` instead."),
      RemovedConfig("spark.sql.optimizer.planChangeLog.batches", "3.1.0", "",
        s"Please use `${PLAN_CHANGE_LOG_BATCHES.key}` instead."),
      RemovedConfig("spark.sql.ansi.strictIndexOperator", "3.4.0", "true",
        "This was an internal configuration. It is not needed anymore since Spark SQL always " +
          "returns null when getting a map value with a non-existing key. See SPARK-40066 " +
          "for more details."),
      RemovedConfig("spark.sql.hive.verifyPartitionPath", "4.0.0", "false",
        s"This config was replaced by '${IGNORE_MISSING_FILES.key}'."),
      RemovedConfig("spark.sql.optimizer.runtimeFilter.semiJoinReduction.enabled", "4.0.0", "false",
        "This optimizer config is useless as runtime filter cannot be an IN subquery now."),
      RemovedConfig("spark.sql.legacy.parquet.int96RebaseModeInWrite", "4.0.0",
        LegacyBehaviorPolicy.CORRECTED.toString,
        s"Use '${PARQUET_INT96_REBASE_MODE_IN_WRITE.key}' instead."),
      RemovedConfig("spark.sql.legacy.parquet.int96RebaseModeInRead", "4.0.0",
        LegacyBehaviorPolicy.CORRECTED.toString,
        s"Use '${PARQUET_INT96_REBASE_MODE_IN_READ.key}' instead."),
      RemovedConfig("spark.sql.legacy.parquet.datetimeRebaseModeInWrite", "4.0.0",
        LegacyBehaviorPolicy.CORRECTED.toString,
        s"Use '${PARQUET_REBASE_MODE_IN_WRITE.key}' instead."),
      RemovedConfig("spark.sql.legacy.avro.datetimeRebaseModeInWrite", "4.0.0",
        LegacyBehaviorPolicy.CORRECTED.toString,
        s"Use '${AVRO_REBASE_MODE_IN_WRITE.key}' instead."),
      RemovedConfig("spark.sql.legacy.avro.datetimeRebaseModeInRead", "4.0.0",
        LegacyBehaviorPolicy.CORRECTED.toString,
        s"Use '${AVRO_REBASE_MODE_IN_READ.key}' instead."),
      RemovedConfig("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "5.0.0",
        "true",
        "It was deprecated in Spark 4.5 (SPARK-62866). Spark always fails a streaming query " +
          "that the correctness check for chained stateful operators rejects, because such a " +
          "query can return wrong results, unless all streaming unsupported-operation checks " +
          s"are turned off with ${UNSUPPORTED_OPERATION_CHECK_ENABLED.key}. See the Structured " +
          "Streaming migration guide for how to change such a query.")
    )

    Map(configs.map { cfg => cfg.key -> cfg } : _*)
  }
}

/**
 * A class that enables the setting and getting of mutable config parameters/hints.
 *
 * In the presence of a SQLContext, these can be set and queried by passing SET commands
 * into Spark SQL's query functions (i.e. sql()). Otherwise, users of this class can
 * modify the hints by programmatically calling the setters and getters of this class.
 *
 * SQLConf is thread-safe (internally synchronized, so safe to be used in multiple threads).
 */
class SQLConf extends Serializable with Logging with SqlApiConf {
  import SQLConf._

  /** Only low degree of contention is expected for conf, thus NOT using ConcurrentHashMap. */
  @transient protected[spark] val settings: java.util.Map[String, String] =
    new ModificationCountingMap

  // The `retainedResolutionConfigs` memo. Null until first computed; also null after
  // deserialization and in a clone.
  @transient @volatile
  private var retainedResolutionConfigsMemo: RetainedResolutionConfigsMemo = _

  @transient protected val reader = new ConfigReader(settings)

  /** ************************ Spark SQL Params/Hints ******************* */

  def analyzerMaxIterations: Int = getConf(ANALYZER_MAX_ITERATIONS)

  def optimizerExcludedRules: Option[String] = getConf(OPTIMIZER_EXCLUDED_RULES)

  def optimizerMaxIterations: Int = getConf(OPTIMIZER_MAX_ITERATIONS)

  def optimizerInSetConversionThreshold: Int = getConf(OPTIMIZER_INSET_CONVERSION_THRESHOLD)

  def optimizerInSetSwitchThreshold: Int = getConf(OPTIMIZER_INSET_SWITCH_THRESHOLD)

  def planChangeLogLevel: Level = getConf(PLAN_CHANGE_LOG_LEVEL)

  def planChangeRules: Option[String] = getConf(PLAN_CHANGE_LOG_RULES)

  def planChangeBatches: Option[String] = getConf(PLAN_CHANGE_LOG_BATCHES)

  def expressionTreeChangeLogLevel: Level = getConf(EXPRESSION_TREE_CHANGE_LOG_LEVEL)

  def nameResolutionLogLevel: Level = getConf(NAME_RESOLUTION_LOG_LEVEL)

  def geospatialEnabled: Boolean = getConf(GEOSPATIAL_ENABLED)

  def timestampNanosTypesEnabled: Boolean = getConf(TIMESTAMP_NANOS_TYPES_ENABLED)

  override def isVectorTypeEnabled: Boolean = getConf(VECTOR_TYPE_ENABLED)

  override def objectTypeEnabled: Boolean = getConf(OBJECT_TYPE_ENABLED)

  override def isFileTypeEnabled: Boolean = getConf(FILE_TYPE_ENABLED)

  override def isUuidTypeEnabled: Boolean = getConf(UUID_TYPE_ENABLED)

  override def optionalReferencesEnabled: Boolean = getConf(OPTIONAL_REFERENCES_ENABLED)

  def dataSourceV2JoinPushdown: Boolean = getConf(DATA_SOURCE_V2_JOIN_PUSHDOWN)

  def dataSourceV2JoinPushdownValidation: Boolean =
    getConf(DATA_SOURCE_V2_JOIN_PUSHDOWN_VALIDATION)

  def dynamicPartitionPruningEnabled: Boolean = getConf(DYNAMIC_PARTITION_PRUNING_ENABLED)

  def dynamicPartitionPruningUseStats: Boolean = getConf(DYNAMIC_PARTITION_PRUNING_USE_STATS)

  def dynamicPartitionPruningFallbackFilterRatio: Double =
    getConf(DYNAMIC_PARTITION_PRUNING_FALLBACK_FILTER_RATIO)

  def dynamicPartitionPruningReuseBroadcastOnly: Boolean =
    getConf(DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY)

  def dynamicPartitionPruningBroadcastProjectionEnabled: Boolean =
    getConf(DYNAMIC_PARTITION_PRUNING_BROADCAST_PROJECTION_ENABLED)

  def dynamicPartitionPruningBroadcastProjectionMaxRows: Int =
    getConf(DYNAMIC_PARTITION_PRUNING_BROADCAST_PROJECTION_MAX_ROWS)

  def dynamicPartitionPruningBroadcastProjectionMaxBytes: Long =
    getConf(DYNAMIC_PARTITION_PRUNING_BROADCAST_PROJECTION_MAX_BYTES)

  def dynamicPartitionPruningBroadcastProjectionMaxSourceBytes: Long =
    getConf(DYNAMIC_PARTITION_PRUNING_BROADCAST_PROJECTION_MAX_SOURCE_BYTES)

  def runtimeFilterBloomFilterEnabled: Boolean =
    getConf(RUNTIME_BLOOM_FILTER_ENABLED)

  def runtimeBloomFilterPerPartitionEnabled: Boolean =
    getConf(RUNTIME_BLOOM_FILTER_PER_PARTITION_ENABLED)

  def runtimeFilterCreationSideThreshold: Long =
    getConf(RUNTIME_BLOOM_FILTER_CREATION_SIDE_THRESHOLD)

  def runtimeFilterMaterializedCreationSideThreshold: Long =
    getConf(RUNTIME_BLOOM_FILTER_MATERIALIZED_CREATION_SIDE_THRESHOLD)

  def runtimeRowLevelOperationGroupFilterEnabled: Boolean =
    getConf(RUNTIME_ROW_LEVEL_OPERATION_GROUP_FILTER_ENABLED)

  def stateStoreProviderClass: String = getConf(STATE_STORE_PROVIDER_CLASS)

  def isStateSchemaCheckEnabled: Boolean = getConf(STATE_SCHEMA_CHECK_ENABLED)

  def numStateStoreMaintenanceThreads: Int = getConf(NUM_STATE_STORE_MAINTENANCE_THREADS)

  def snapshotToCleanupThreadRatio: Double =
    getConf(STATE_STORE_MAINTENANCE_SNAPSHOT_THREAD_RATIO)

  def numStateStoreInstanceMetricsToReport: Int =
    getConf(STATE_STORE_INSTANCE_METRICS_REPORT_LIMIT)

  def stateStoreMaintenanceShutdownTimeout: Long = getConf(STATE_STORE_MAINTENANCE_SHUTDOWN_TIMEOUT)

  def stateStoreMaintenanceForceShutdownTimeout: Long =
    getConf(STATE_STORE_MAINTENANCE_FORCE_SHUTDOWN_TIMEOUT)

  def stateStoreMaintenanceProcessingTimeout: Long =
    getConf(STATE_STORE_MAINTENANCE_PROCESSING_TIMEOUT)

  def stateStoreMinDeltasForSnapshot: Int = getConf(STATE_STORE_MIN_DELTAS_FOR_SNAPSHOT)

  def stateStoreAutoSnapshotRepairEnabled: Boolean =
    getConf(STATE_STORE_AUTO_SNAPSHOT_REPAIR_ENABLED)

  def stateStoreAutoSnapshotRepairNumFailuresBeforeActivating: Int =
    getConf(STATE_STORE_AUTO_SNAPSHOT_REPAIR_NUM_FAILURES_BEFORE_ACTIVATING)

  def stateStoreAutoSnapshotRepairMaxChangeFileReplay: Int =
    getConf(STATE_STORE_AUTO_SNAPSHOT_REPAIR_MAX_CHANGE_FILE_REPLAY)

  def stateStoreFormatValidationEnabled: Boolean = getConf(STATE_STORE_FORMAT_VALIDATION_ENABLED)

  def stateStoreSkipNullsForStreamStreamJoins: Boolean =
    getConf(STATE_STORE_SKIP_NULLS_FOR_STREAM_STREAM_JOINS)

  def stateStoreRocksDBReuseJoinProbeIterators: Boolean =
    getConf(STATE_STORE_ROCKSDB_REUSE_JOIN_PROBE_ITERATORS)

  def stateStoreCoordinatorMultiplierForMinVersionDiffToLog: Long =
    getConf(STATE_STORE_COORDINATOR_MULTIPLIER_FOR_MIN_VERSION_DIFF_TO_LOG)

  def stateStoreCoordinatorMultiplierForMinTimeDiffToLog: Long =
    getConf(STATE_STORE_COORDINATOR_MULTIPLIER_FOR_MIN_TIME_DIFF_TO_LOG)

  def stateStoreCoordinatorReportSnapshotUploadLag: Boolean =
    getConf(STATE_STORE_COORDINATOR_REPORT_SNAPSHOT_UPLOAD_LAG)

  def stateStoreCoordinatorSnapshotLagReportInterval: Long =
    getConf(STATE_STORE_COORDINATOR_SNAPSHOT_LAG_REPORT_INTERVAL)

  def stateStoreCoordinatorMaxLaggingStoresToReport: Int =
    getConf(STATE_STORE_COORDINATOR_MAX_LAGGING_STORES_TO_REPORT)

  def stateStoreRowChecksumEnabled: Boolean = getConf(STATE_STORE_ROW_CHECKSUM_ENABLED)

  def stateStoreRowChecksumReadVerificationRatio: Long =
    getConf(STATE_STORE_ROW_CHECKSUM_READ_VERIFICATION_RATIO)

  def stateStoreForceSnapshotUploadOnLag: Boolean = {
    val value = getConf(STATE_STORE_FORCE_SNAPSHOT_UPLOAD_ON_LAG)
    if (value && !stateStoreCoordinatorReportSnapshotUploadLag) {
      throw new IllegalArgumentException(
        "spark.sql.streaming.stateStore.forceSnapshotUploadOnLag can only be true if " +
        "spark.sql.streaming.stateStore.coordinatorReportSnapshotUploadLag is also true."
      )
    }
    value
  }

  def checkpointLocation: Option[String] = getConf(CHECKPOINT_LOCATION)

  def checkpointFileChecksumEnabled: Boolean = getConf(STREAMING_CHECKPOINT_FILE_CHECKSUM_ENABLED)

  def checkpointFileChecksumSkipCreationIfFileMissingChecksum: Boolean =
    getConf(STREAMING_CHECKPOINT_FILE_CHECKSUM_SKIP_CREATION_IF_FILE_MISSING_CHECKSUM)

  def stateStoreFileChecksumThreadPoolSize: Int =
    getConf(STATE_STORE_FILE_CHECKSUM_THREAD_POOL_SIZE)

  def isUnsupportedOperationCheckEnabled: Boolean = getConf(UNSUPPORTED_OPERATION_CHECK_ENABLED)

  def useDeprecatedKafkaOffsetFetching: Boolean = getConf(USE_DEPRECATED_KAFKA_OFFSET_FETCHING)

  def fileStreamSinkMetadataIgnored: Boolean = getConf(FILESTREAM_SINK_METADATA_IGNORED)

  def streamingFileCommitProtocolClass: String = getConf(STREAMING_FILE_COMMIT_PROTOCOL_CLASS)

  def fileSinkLogDeletion: Boolean = getConf(FILE_SINK_LOG_DELETION)

  def fileSinkLogCompactInterval: Int = getConf(FILE_SINK_LOG_COMPACT_INTERVAL)

  def fileSinkLogCleanupDelay: Long = getConf(FILE_SINK_LOG_CLEANUP_DELAY)

  def fileSourceLogDeletion: Boolean = getConf(FILE_SOURCE_LOG_DELETION)

  def fileSourceLogCompactInterval: Int = getConf(FILE_SOURCE_LOG_COMPACT_INTERVAL)

  def fileSourceLogCleanupDelay: Long = getConf(FILE_SOURCE_LOG_CLEANUP_DELAY)

  def streamingSchemaInference: Boolean = getConf(STREAMING_SCHEMA_INFERENCE)

  def streamingPollingDelay: Long = getConf(STREAMING_POLLING_DELAY)

  def streamingNoDataProgressEventInterval: Long =
    getConf(STREAMING_NO_DATA_PROGRESS_EVENT_INTERVAL)

  def streamingNoDataMicroBatchesEnabled: Boolean =
    getConf(STREAMING_NO_DATA_MICRO_BATCHES_ENABLED)

  def streamingMetricsEnabled: Boolean = getConf(STREAMING_METRICS_ENABLED)

  def streamingProgressRetention: Int = getConf(STREAMING_PROGRESS_RETENTION)

  def filesMaxPartitionBytes: Long = getConf(FILES_MAX_PARTITION_BYTES)

  def filesOpenCostInBytes: Long = getConf(FILES_OPEN_COST_IN_BYTES)

  def filesMinPartitionNum: Option[Int] = getConf(FILES_MIN_PARTITION_NUM)

  def filesMaxPartitionNum: Option[Int] = getConf(FILES_MAX_PARTITION_NUM)

  def v2ScanPartitionPackingEnabled: Boolean = getConf(V2_SCAN_PARTITION_PACKING_ENABLED)

  def v2ScanPartitionPackingMaxPartitionBytes: Long =
    getConf(V2_SCAN_PARTITION_PACKING_MAX_PARTITION_BYTES)

  def v2ScanPartitionPackingOpenCostInBytes: Long =
    getConf(V2_SCAN_PARTITION_PACKING_OPEN_COST_IN_BYTES)

  def v2ScanPartitionPackingMinPartitionNum: Option[Int] =
    getConf(V2_SCAN_PARTITION_PACKING_MIN_PARTITION_NUM)

  def v2ScanPartitionPackingMaxPartitionNum: Option[Int] =
    getConf(V2_SCAN_PARTITION_PACKING_MAX_PARTITION_NUM)

  def ignoreCorruptFiles: Boolean = getConf(IGNORE_CORRUPT_FILES)

  def ignoreMissingFiles: Boolean = getConf(IGNORE_MISSING_FILES)

  def ignoredPathSegmentRegex: String = getConf(IGNORED_PATH_SEGMENT_REGEX)

  def ignoreInvalidPartitionPaths: Boolean = getConf(IGNORE_INVALID_PARTITION_PATHS)

  def maxRecordsPerFile: Long = getConf(MAX_RECORDS_PER_FILE)

  def useCompression: Boolean = getConf(COMPRESS_CACHED)

  def orcCompressionCodec: String = getConf(ORC_COMPRESSION)

  def orcVectorizedReaderEnabled: Boolean = getConf(ORC_VECTORIZED_READER_ENABLED)

  def orcVectorizedReaderBatchSize: Int = getConf(ORC_VECTORIZED_READER_BATCH_SIZE)

  def orcVectorizedWriterBatchSize: Int = getConf(ORC_VECTORIZED_WRITER_BATCH_SIZE)

  def orcVectorizedReaderNestedColumnEnabled: Boolean =
    getConf(ORC_VECTORIZED_READER_NESTED_COLUMN_ENABLED)

  def parquetCompressionCodec: String = getConf(PARQUET_COMPRESSION)

  def parquetVectorizedReaderEnabled: Boolean = getConf(PARQUET_VECTORIZED_READER_ENABLED)

  def parquetVectorizedReaderNestedColumnEnabled: Boolean =
    getConf(PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED)

  def parquetVectorizedReaderNullTypeEnabled: Boolean =
    getConf(PARQUET_VECTORIZED_READER_NULL_TYPE_ENABLED)

  def parquetVectorizedReaderBatchSize: Int = getConf(PARQUET_VECTORIZED_READER_BATCH_SIZE)

  def columnBatchSize: Int = getConf(COLUMN_BATCH_SIZE)

  def vectorizedHugeVectorThreshold: Int = getConf(VECTORIZED_HUGE_VECTOR_THRESHOLD).toInt

  def vectorizedHugeVectorReserveRatio: Double = getConf(VECTORIZED_HUGE_VECTOR_RESERVE_RATIO)

  def cacheVectorizedReaderEnabled: Boolean = getConf(CACHE_VECTORIZED_READER_ENABLED)

  def defaultNumShufflePartitions: Int = getConf(SHUFFLE_PARTITIONS)

  def numShufflePartitions: Int = {
    if (adaptiveExecutionEnabled && coalesceShufflePartitionsEnabled) {
      getConf(COALESCE_PARTITIONS_INITIAL_PARTITION_NUM).getOrElse(defaultNumShufflePartitions)
    } else {
      defaultNumShufflePartitions
    }
  }

  def shuffleOrderIndependentChecksumEnabled: Boolean =
    getConf(SHUFFLE_ORDER_INDEPENDENT_CHECKSUM_ENABLED)

  def shuffleChecksumMismatchFullRetryEnabled: Boolean =
    getConf(SHUFFLE_CHECKSUM_MISMATCH_FULL_RETRY_ENABLED)

  def shuffleChecksumMismatchQueryLevelRollbackEnabled: Boolean =
    getConf(SHUFFLE_CHECKSUM_MISMATCH_QUERY_LEVEL_ROLLBACK_ENABLED)

  def allowCollationsInMapKeys: Boolean = getConf(ALLOW_COLLATIONS_IN_MAP_KEYS)

  def objectLevelCollationsEnabled: Boolean = getConf(OBJECT_LEVEL_COLLATIONS_ENABLED)

  def schemaLevelCollationsEnabled: Boolean = getConf(SCHEMA_LEVEL_COLLATIONS_ENABLED)

  def adaptiveExecutionEnabled: Boolean = getConf(ADAPTIVE_EXECUTION_ENABLED)

  def localPipelinedShuffleEnabled: Boolean = getConf(LOCAL_PIPELINED_SHUFFLE_ENABLED)

  def adaptiveExecutionEnabledInStatelessStreaming: Boolean =
    getConf(ADAPTIVE_EXECUTION_ENABLED_IN_STATELESS_STREAMING)

  def adaptiveExecutionLogLevel: Level = getConf(ADAPTIVE_EXECUTION_LOG_LEVEL)

  def fetchShuffleBlocksInBatch: Boolean = getConf(FETCH_SHUFFLE_BLOCKS_IN_BATCH)

  def nonEmptyPartitionRatioForBroadcastJoin: Double =
    getConf(NON_EMPTY_PARTITION_RATIO_FOR_BROADCAST_JOIN)

  def convertSortMergeJoinToShuffledHashJoinEnabled: Boolean =
    getConf(ADAPTIVE_CONVERT_SORT_MERGE_JOIN_TO_SHUFFLED_HASH_JOIN_ENABLED)

  def convertSortMergeJoinToShuffledHashJoinLookThroughOperatorsEnabled: Boolean =
    getConf(ADAPTIVE_CONVERT_SORT_MERGE_JOIN_TO_SHUFFLED_HASH_JOIN_LOOK_THROUGH_OPERATORS_ENABLED)

  def convertSortMergeJoinToShuffledHashJoinMinWideningFactor: Double =
    getConf(ADAPTIVE_CONVERT_SORT_MERGE_JOIN_TO_SHUFFLED_HASH_JOIN_MIN_WIDENING_FACTOR)

  def costEvaluatorCountLocalSortEnabled: Boolean =
    getConf(ADAPTIVE_COST_EVALUATOR_COUNT_LOCAL_SORT_ENABLED)

  def pushDownShuffleThroughUnionEnabled: Boolean =
    getConf(PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED)

  def coalesceShufflePartitionsEnabled: Boolean = getConf(COALESCE_PARTITIONS_ENABLED)

  def collapseWindowWithEmptyOrderSpecInChild: Boolean =
    getConf(COLLAPSE_WINDOW_WITH_EMPTY_ORDER_SPEC_IN_CHILD)

  def minBatchesToRetain: Int = getConf(MIN_BATCHES_TO_RETAIN)

  def maxVersionsToDeletePerMaintenance: Int = getConf(MAX_VERSIONS_TO_DELETE_PER_MAINTENANCE)

  def ratioExtraSpaceAllowedInCheckpoint: Double = getConf(RATIO_EXTRA_SPACE_ALLOWED_IN_CHECKPOINT)

  def maxBatchesToRetainInMemory: Int = getConf(MAX_BATCHES_TO_RETAIN_IN_MEMORY)

  def stateStoreUnloadOnCommit: Boolean = getConf(STATE_STORE_UNLOAD_ON_COMMIT)

  def stateStoreCommitValidationEnabled: Boolean = getConf(STATE_STORE_COMMIT_VALIDATION_ENABLED)

  def streamingMaintenanceInterval: Long = getConf(STREAMING_MAINTENANCE_INTERVAL)

  def stateStoreCompressionCodec: String = getConf(STATE_STORE_COMPRESSION_CODEC)

  def stateStoreCheckpointFormatVersion: Int = getConf(STATE_STORE_CHECKPOINT_FORMAT_VERSION)

  def streamingOffsetLogFormatVersion: Int = getConf(STREAMING_OFFSET_LOG_FORMAT_VERSION)

  // The commit log format version implied by the session config for a fresh checkpoint. A state
  // store checkpoint format of v2 makes each batch write stateUniqueIds, which only a commit log at
  // VERSION_2 or above can persist, so the commit log version tracks the state store format. It is
  // capped at VERSION_2 here: VERSION_3 exists only to carry sink-evolution metadata and is written
  // exclusively by the sink-evolution path in MicroBatchExecution, never derived from a config.
  def streamingCommitLogFormatVersion: Int =
    if (getConf(STATE_STORE_CHECKPOINT_FORMAT_VERSION) >= 2) 2 else 1

  def stateStoreEncodingFormat: String = getConf(STREAMING_STATE_STORE_ENCODING_FORMAT)

  def streamingValueStateSchemaEvolutionThreshold: Int =
    getConf(STREAMING_VALUE_STATE_SCHEMA_EVOLUTION_THRESHOLD)

  def streamingStateSchemaFilesThreshold: Int =
    getConf(STREAMING_MAX_NUM_STATE_SCHEMA_FILES)

  def enableStreamingSourceEvolution: Boolean = getConf(ENABLE_STREAMING_SOURCE_EVOLUTION)

  def enableStreamingSinkEvolution: Boolean = getConf(ENABLE_STREAMING_SINK_EVOLUTION)

  def streamingCheckUnfinishedRepartitionOnRestart: Boolean =
    getConf(STREAMING_CHECK_UNFINISHED_REPARTITION_ON_RESTART)

  def checkpointRenamedFileCheck: Boolean = getConf(CHECKPOINT_RENAMEDFILE_CHECK_ENABLED)

  def parquetFilterPushDown: Boolean = getConf(PARQUET_FILTER_PUSHDOWN_ENABLED)

  def parquetFilterPushDownDate: Boolean = getConf(PARQUET_FILTER_PUSHDOWN_DATE_ENABLED)

  def parquetFilterPushDownTimestamp: Boolean = getConf(PARQUET_FILTER_PUSHDOWN_TIMESTAMP_ENABLED)

  def parquetFilterPushDownDecimal: Boolean = getConf(PARQUET_FILTER_PUSHDOWN_DECIMAL_ENABLED)

  def parquetFilterPushDownStringPredicate: Boolean =
    getConf(PARQUET_FILTER_PUSHDOWN_STRING_PREDICATE_ENABLED)

  def parquetFilterPushDownInFilterThreshold: Int =
    getConf(PARQUET_FILTER_PUSHDOWN_INFILTERTHRESHOLD)

  def parquetStorageFilterPushdownEnabled: Boolean =
    getConf(PARQUET_STORAGE_FILTER_PUSHDOWN_ENABLED)

  def parquetStorageFilterPushdownMaxSplicedRowGroupBytes: Long =
    getConf(PARQUET_STORAGE_FILTER_PUSHDOWN_MAX_SPLICED_ROW_GROUP_BYTES)

  def parquetAggregatePushDown: Boolean = getConf(PARQUET_AGGREGATE_PUSHDOWN_ENABLED)

  def orcFilterPushDown: Boolean = getConf(ORC_FILTER_PUSHDOWN_ENABLED)

  def orcAggregatePushDown: Boolean = getConf(ORC_AGGREGATE_PUSHDOWN_ENABLED)

  def isOrcSchemaMergingEnabled: Boolean = getConf(ORC_SCHEMA_MERGING_ENABLED)

  def metastoreDropPartitionsByName: Boolean = getConf(HIVE_METASTORE_DROP_PARTITION_BY_NAME)

  def metastorePartitionPruning: Boolean = getConf(HIVE_METASTORE_PARTITION_PRUNING)

  def metastorePartitionPruningInSetThreshold: Int =
    getConf(HIVE_METASTORE_PARTITION_PRUNING_INSET_THRESHOLD)

  def metastorePartitionPruningFallbackOnException: Boolean =
    getConf(HIVE_METASTORE_PARTITION_PRUNING_FALLBACK_ON_EXCEPTION)

  def metastorePartitionPruningFastFallback: Boolean =
    getConf(HIVE_METASTORE_PARTITION_PRUNING_FAST_FALLBACK)

  def manageFilesourcePartitions: Boolean = getConf(HIVE_MANAGE_FILESOURCE_PARTITIONS)

  def filesourcePartitionFileCacheSize: Long = getConf(HIVE_FILESOURCE_PARTITION_FILE_CACHE_SIZE)

  def caseSensitiveInferenceMode: HiveCaseSensitiveInferenceMode.Value =
    getConf(HIVE_CASE_SENSITIVE_INFERENCE)

  def gatherFastStats: Boolean = getConf(GATHER_FASTSTAT)

  def hiveTableShowCreateTableAsSerde: Boolean =
    getConf(HIVE_TABLE_SHOW_CREATE_TABLE_AS_SERDE)

  def optimizerMetadataOnly: Boolean = getConf(OPTIMIZER_METADATA_ONLY)

  def wholeStageEnabled: Boolean = getConf(WHOLESTAGE_CODEGEN_ENABLED)

  def wholeStageUseIdInClassName: Boolean = getConf(WHOLESTAGE_CODEGEN_USE_ID_IN_CLASS_NAME)

  def wholeStageMaxNumFields: Int = getConf(WHOLESTAGE_MAX_NUM_FIELDS)

  def codegenFallback: Boolean = getConf(CODEGEN_FALLBACK)

  def codegenFactoryMode: CodegenObjectFactoryMode.Value = getConf(CODEGEN_FACTORY_MODE)

  def codegenComments: Boolean = getConf(StaticSQLConf.CODEGEN_COMMENTS)

  def codegenLogLevel: Level = getConf(CODEGEN_LOG_LEVEL)

  def codegenCompiler: String = getConf(CODEGEN_COMPILER)

  def loggingMaxLinesForCodegen: Int = getConf(CODEGEN_LOGGING_MAX_LINES)

  def hugeMethodLimit: Int = getConf(WHOLESTAGE_HUGE_METHOD_LIMIT)

  def methodSplitThreshold: Int = getConf(CODEGEN_METHOD_SPLIT_THRESHOLD)

  def wholeStageSplitExpressions: Boolean = getConf(WHOLESTAGE_SPLIT_EXPRESSIONS)

  def wholeStageSplitExpressionsMethodLimit: Int =
    getConf(WHOLESTAGE_SPLIT_EXPRESSIONS_METHOD_LIMIT)

  def wholeStageSplitConsumeFuncByOperator: Boolean =
    getConf(WHOLESTAGE_SPLIT_CONSUME_FUNC_BY_OPERATOR)

  def broadcastCleanedSourceThreshold: Int =
    getConf(SQLConf.WHOLESTAGE_BROADCAST_CLEANED_SOURCE_THRESHOLD)

  def tableRelationCacheSize: Int =
    getConf(StaticSQLConf.FILESOURCE_TABLE_RELATION_CACHE_SIZE)

  def codegenCacheMaxEntries: Int = getConf(StaticSQLConf.CODEGEN_CACHE_MAX_ENTRIES)

  def exchangeReuseEnabled: Boolean = getConf(EXCHANGE_REUSE_ENABLED)

  def subqueryReuseEnabled: Boolean = getConf(SUBQUERY_REUSE_ENABLED)

  def insertVariantCanonicalizationEnabled: Boolean =
    getConf(INSERT_VARIANT_CANONICALIZATION_ENABLED)

  def rewriteCountDistinctConditionalEnabled: Boolean =
    getConf(REWRITE_COUNT_DISTINCT_CONDITIONAL_ENABLED)

  override def caseSensitiveAnalysis: Boolean = getConf(SQLConf.CASE_SENSITIVE)

  def constraintPropagationEnabled: Boolean = getConf(CONSTRAINT_PROPAGATION_ENABLED)

  def legacyInferFailableFiltersFromConstraints: Boolean =
    getConf(LEGACY_INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS)

  def inferFiltersAcrossAsOfJoinEnabled: Boolean = getConf(INFER_FILTERS_ACROSS_AS_OF_JOIN_ENABLED)

  def escapedStringLiterals: Boolean = getConf(ESCAPED_STRING_LITERALS)

  def parserDfaCacheFlushRatio: Double = getConf(PARSER_DFA_CACHE_FLUSH_RATIO)

  def parserDfaCacheFlushThreshold: Int = getConf(PARSER_DFA_CACHE_FLUSH_THRESHOLD)

  def manageParserCaches: Boolean = getConf(MANAGE_PARSER_CACHES)

  def fileCompressionFactor: Double = getConf(FILE_COMPRESSION_FACTOR)

  def stringRedactionPattern: Option[Regex] = getConf(SQL_STRING_REDACTION_PATTERN)

  def sortBeforeRepartition: Boolean = getConf(SORT_BEFORE_REPARTITION)

  def topKSortFallbackThreshold: Int = getConf(TOP_K_SORT_FALLBACK_THRESHOLD)

  def fastHashAggregateRowMaxCapacityBit: Int = getConf(FAST_HASH_AGGREGATE_MAX_ROWS_CAPACITY_BIT)

  def streamingSessionWindowMergeSessionInLocalPartition: Boolean =
    getConf(STREAMING_SESSION_WINDOW_MERGE_SESSIONS_IN_LOCAL_PARTITION)

  override def datetimeJava8ApiEnabled: Boolean = getConf(DATETIME_JAVA8API_ENABLED)

  def uiExplainMode: String = getConf(UI_EXPLAIN_MODE)

  def addSingleFileInAddFile: Boolean = getConf(LEGACY_ADD_SINGLE_FILE_IN_ADD_FILE)

  def legacyMsSqlServerNumericMappingEnabled: Boolean =
    getConf(LEGACY_MSSQLSERVER_NUMERIC_MAPPING_ENABLED)

  def legacyMsSqlServerDatetimeOffsetMappingEnabled: Boolean =
    getConf(LEGACY_MSSQLSERVER_DATETIMEOFFSET_MAPPING_ENABLED)

  def legacyMsSqlServerBooleanInPushdownEnabled: Boolean =
    getConf(LEGACY_MSSQLSERVER_BOOLEAN_IN_PUSHDOWN_ENABLED)

  def legacyMySqlBitArrayMappingEnabled: Boolean =
    getConf(LEGACY_MYSQL_BIT_ARRAY_MAPPING_ENABLED)

  def legacyMySqlTimestampNTZMappingEnabled: Boolean =
    getConf(LEGACY_MYSQL_TIMESTAMPNTZ_MAPPING_ENABLED)

  def legacyMySqlTopNOverGroupByExprEnabled: Boolean =
    getConf(LEGACY_MYSQL_TOP_N_OVER_GROUP_BY_EXPR_ENABLED)

  def legacyOracleTimestampMappingEnabled: Boolean =
    getConf(LEGACY_ORACLE_TIMESTAMP_MAPPING_ENABLED)

  def legacyOracleTimestampNTZMappingEnabled: Boolean =
    getConf(LEGACY_ORACLE_TIMESTAMP_NTZ_MAPPING_ENABLED)

  def legacyOracleNumberMappingEnabled: Boolean =
    getConf(LEGACY_ORACLE_NUMBER_MAPPING_ENABLED)

  def legacyDB2numericMappingEnabled: Boolean =
    getConf(LEGACY_DB2_TIMESTAMP_MAPPING_ENABLED)

  def legacyDB2BooleanMappingEnabled: Boolean =
    getConf(LEGACY_DB2_BOOLEAN_MAPPING_ENABLED)

  def legacyPostgresDatetimeMappingEnabled: Boolean =
    getConf(LEGACY_POSTGRES_DATETIME_MAPPING_ENABLED)

  def legacyJdbcTimeMappingEnabled: Boolean =
    getConf(LEGACY_JDBC_TIME_MAPPING_ENABLED)

  def legacyJdbcSessionZoneTimestampLiteral: Boolean =
    getConf(LEGACY_JDBC_SESSION_ZONE_TIMESTAMP_LITERAL)

  def legacyJdbcRoundIntegralCastPushdown: Boolean =
    getConf(LEGACY_JDBC_ROUND_INTEGRAL_CAST_PUSHDOWN)

  override def legacyTimeParserPolicy: LegacyBehaviorPolicy.Value =
    getConf(SQLConf.LEGACY_TIME_PARSER_POLICY)

  def broadcastHashJoinOutputPartitioningExpandLimit: Int =
    getConf(BROADCAST_HASH_JOIN_OUTPUT_PARTITIONING_EXPAND_LIMIT)

  /**
   * Returns the [[Resolver]] for the current configuration, which can be used to determine if two
   * identifiers are equal.
   */
  def resolver: Resolver = {
    if (caseSensitiveAnalysis) {
      org.apache.spark.sql.catalyst.analysis.caseSensitiveResolution
    } else {
      org.apache.spark.sql.catalyst.analysis.caseInsensitiveResolution
    }
  }

  /**
   * Returns the lower case representation of a string if `caseSensitiveAnalysis` is enabled.
   * Otherwise, returns the original string.
   */
  def canonicalize(s: String): String = {
    if (!caseSensitiveAnalysis) {
      // scalastyle:off caselocale
      s.toLowerCase
      // scalastyle:on caselocale
    } else {
      s
    }
  }

  /**
   * Returns the error handler for handling hint errors.
   */
  def hintErrorHandler: HintErrorHandler = HintErrorLogger

  def mapZipWithUsesJavaCollections: Boolean =
    getConf(MAP_ZIP_WITH_USES_JAVA_COLLECTIONS)

  def subexpressionEliminationEnabled: Boolean =
    getConf(SUBEXPRESSION_ELIMINATION_ENABLED)

  def subexpressionEliminationCacheMaxEntries: Int =
    getConf(SUBEXPRESSION_ELIMINATION_CACHE_MAX_ENTRIES)

  def subexpressionEliminationSkipForShotcutExpr: Boolean =
    getConf(SUBEXPRESSION_ELIMINATION_SKIP_FOR_SHORTCUT_EXPR)

  def subexpressionEliminationFilterExecEnabled: Boolean =
    getConf(SUBEXPRESSION_ELIMINATION_FILTER_EXEC_ENABLED)

  def legacyFilterShortCircuitOnNullConjunct: Boolean =
    getConf(LEGACY_FILTER_SHORT_CIRCUIT_ON_NULL_CONJUNCT)

  def evaluateNotNullChecksInOrder: Boolean = getConf(EVALUATE_NOT_NULL_CHECKS_IN_ORDER)

  def autoBroadcastJoinThreshold: Long = getConf(AUTO_BROADCASTJOIN_THRESHOLD)

  def broadcastRangeJoinEnabled: Boolean = getConf(BROADCAST_RANGE_JOIN_ENABLED)

  def limitInitialNumPartitions: Int = getConf(LIMIT_INITIAL_NUM_PARTITIONS)

  def limitScaleUpFactor: Int = getConf(LIMIT_SCALE_UP_FACTOR)

  def advancedPartitionPredicatePushdownEnabled: Boolean =
    getConf(ADVANCED_PARTITION_PREDICATE_PUSHDOWN)

  def preferSortMergeJoin: Boolean = getConf(PREFER_SORTMERGEJOIN)

  def splitStreamedSideJoinCondition: Boolean = getConf(SPLIT_STREAMED_SIDE_JOIN_CONDITION)

  def sortMergeAsOfJoinEnabled: Boolean = getConf(SORT_MERGE_AS_OF_JOIN_ENABLED)

  def sqlAsOfJoinEnabled: Boolean = getConf(SQL_ASOF_JOIN_ENABLED)

  def sortMergeAsOfJoinCursorScanEnabled: Boolean =
    getConf(SORT_MERGE_AS_OF_JOIN_CURSOR_SCAN_ENABLED)

  def enableRadixSort: Boolean = getConf(RADIX_SORT_ENABLED)

  def isParquetSchemaMergingEnabled: Boolean = getConf(PARQUET_SCHEMA_MERGING_ENABLED)

  def isParquetSchemaRespectSummaries: Boolean = getConf(PARQUET_SCHEMA_RESPECT_SUMMARIES)

  def isParquetBinaryAsString: Boolean = getConf(PARQUET_BINARY_AS_STRING)

  def isParquetINT96AsTimestamp: Boolean = getConf(PARQUET_INT96_AS_TIMESTAMP)

  def isParquetINT96TimestampConversion: Boolean = getConf(PARQUET_INT96_TIMESTAMP_CONVERSION)

  def parquetOutputTimestampType: ParquetOutputTimestampType.Value =
    getConf(PARQUET_OUTPUT_TIMESTAMP_TYPE)

  def parquetTimeTypeAllowIsAdjustedToUtcRead: Boolean =
    getConf(PARQUET_TIME_TYPE_ALLOW_IS_ADJUSTED_TO_UTC_READ)

  def writeLegacyParquetFormat: Boolean = getConf(PARQUET_WRITE_LEGACY_FORMAT)

  def parquetRecordFilterEnabled: Boolean = getConf(PARQUET_RECORD_FILTER_ENABLED)

  def inMemoryPartitionPruning: Boolean = getConf(IN_MEMORY_PARTITION_PRUNING)

  def inMemoryTableScanStatisticsEnabled: Boolean = getConf(IN_MEMORY_TABLE_SCAN_STATISTICS_ENABLED)

  def offHeapColumnVectorEnabled: Boolean = getConf(COLUMN_VECTOR_OFFHEAP_ENABLED)

  def columnNameOfCorruptRecord: String = getConf(COLUMN_NAME_OF_CORRUPT_RECORD)

  def broadcastTimeout: Long = {
    val timeoutValue = getConf(BROADCAST_TIMEOUT)
    if (timeoutValue < 0) Long.MaxValue else timeoutValue
  }

  def maxBroadcastTableSizeInBytes: Long = getConf(MAX_BROADCAST_TABLE_SIZE)

  def defaultDataSourceName: String = getConf(DEFAULT_DATA_SOURCE_NAME)

  def convertCTAS: Boolean = getConf(CONVERT_CTAS)

  def partitionColumnTypeInferenceEnabled: Boolean =
    getConf(SQLConf.PARTITION_COLUMN_TYPE_INFERENCE)

  def fileCommitProtocolClass: String = getConf(SQLConf.FILE_COMMIT_PROTOCOL_CLASS)

  def parallelPartitionDiscoveryThreshold: Int =
    getConf(SQLConf.PARALLEL_PARTITION_DISCOVERY_THRESHOLD)

  def parallelPartitionDiscoveryParallelism: Int =
    getConf(SQLConf.PARALLEL_PARTITION_DISCOVERY_PARALLELISM)

  def bucketingEnabled: Boolean = getConf(SQLConf.BUCKETING_ENABLED)

  def bucketingMaxBuckets: Int = getConf(SQLConf.BUCKETING_MAX_BUCKETS)

  def autoBucketedScanEnabled: Boolean = getConf(SQLConf.AUTO_BUCKETED_SCAN_ENABLED)

  def v2BucketingEnabled: Boolean = getConf(SQLConf.V2_BUCKETING_ENABLED)

  def v2BucketingPushPartValuesEnabled: Boolean =
    getConf(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED)

  def v2BucketingPartiallyClusteredDistributionEnabled: Boolean =
    getConf(SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED)

  def v2BucketingShuffleEnabled: Boolean =
    getConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED)

  def v2BucketingRequireAllClusterKeysForCoPartition: Boolean =
    getConf(SQLConf.V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION)

  def v2BucketingAllowKeysSubsetOfPartitionKeys: Boolean =
    getConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS)

  def v2BucketingAllowCompatibleTransforms: Boolean =
    getConf(SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS)

  def v2BucketingAllowSorting: Boolean =
    getConf(SQLConf.V2_BUCKETING_SORTING_ENABLED)

  def v2BucketingPartitionKeyOrderingEnabled: Boolean =
    getConf(SQLConf.V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED)

  def v2BucketingPreserveKeyOrderingOnCoalesceEnabled: Boolean =
    getConf(SQLConf.V2_BUCKETING_PRESERVE_KEY_ORDERING_ON_COALESCE_ENABLED)

  def v2BucketingPreserveOrderingOnCoalesceEnabled: Boolean =
    getConf(SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED)

  def v2StorageFilterPushdownEnabled: Boolean = getConf(V2_STORAGE_FILTER_PUSHDOWN_ENABLED)

  def v2BucketingSkewJoinEnabled: Boolean =
    getConf(SQLConf.V2_BUCKETING_SKEW_JOIN_ENABLED)

  def v2BucketingSkewJoinSkewedPartitionsPerGroupThreshold: Int =
    getConf(SQLConf.V2_BUCKETING_SKEW_JOIN_SKEWED_PARTITIONS_PER_GROUP_THRESHOLD)

  def v2BucketingSkewJoinSkewedGroupFactor: Double =
    getConf(SQLConf.V2_BUCKETING_SKEW_JOIN_SKEWED_GROUP_FACTOR)

  def v2BucketingAdvisoryInputPartitionsPerOutputPartition: Int =
    getConf(SQLConf.V2_BUCKETING_ADVISORY_INPUT_PARTITIONS_PER_OUTPUT_PARTITION)

  def dataFrameSelfJoinAutoResolveAmbiguity: Boolean =
    getConf(DATAFRAME_SELF_JOIN_AUTO_RESOLVE_AMBIGUITY)

  def dataFrameRetainGroupColumns: Boolean = getConf(DATAFRAME_RETAIN_GROUP_COLUMNS)

  def dataFramePivotMaxValues: Int = getConf(DATAFRAME_PIVOT_MAX_VALUES)

  def dataFrameTransposeMaxValues: Int = getConf(DATAFRAME_TRANSPOSE_MAX_VALUES)

  def runSQLonFile: Boolean = getConf(RUN_SQL_ON_FILES)

  def enableTwoLevelAggMap: Boolean = getConf(ENABLE_TWOLEVEL_AGG_MAP)

  def enableVectorizedHashMap: Boolean = getConf(ENABLE_VECTORIZED_HASH_MAP)

  def useObjectHashAggregation: Boolean = getConf(USE_OBJECT_HASH_AGG)

  def useHashAggregation: Boolean = getConf(USE_HASH_AGG)

  def bypassPartialAggregation: Boolean = getConf(BYPASS_PARTIAL_AGGREGATION)

  def adaptivePartialAggregationEnabled: Boolean =
    getConf(ADAPTIVE_PARTIAL_AGGREGATION_ENABLED)

  def adaptivePartialAggregationMinRows: Long =
    getConf(ADAPTIVE_PARTIAL_AGGREGATION_MIN_ROWS)

  def adaptivePartialAggregationMinCompaction: Double =
    getConf(ADAPTIVE_PARTIAL_AGGREGATION_MIN_COMPACTION)

  def adaptivePartialAggregationMinCompactionToSpill: Double =
    getConf(ADAPTIVE_PARTIAL_AGGREGATION_MIN_COMPACTION_TO_SPILL)

  def objectAggSortBasedFallbackThreshold: Int = getConf(OBJECT_AGG_SORT_BASED_FALLBACK_THRESHOLD)

  def objectAggSortBasedFallbackSizeThreshold: Long =
    getConf(OBJECT_AGG_SORT_BASED_FALLBACK_SIZE_THRESHOLD)

  def variableSubstituteEnabled: Boolean = getConf(VARIABLE_SUBSTITUTE_ENABLED)

  def warehousePath: String = new Path(getConf(StaticSQLConf.WAREHOUSE_PATH)).toString

  def hiveThriftServerSingleSession: Boolean =
    getConf(StaticSQLConf.HIVE_THRIFT_SERVER_SINGLESESSION)

  def orderByOrdinal: Boolean = getConf(ORDER_BY_ORDINAL)

  def groupByOrdinal: Boolean = getConf(GROUP_BY_ORDINAL)

  def groupByAliases: Boolean = getConf(GROUP_BY_ALIASES)

  def viewSchemaBindingEnabled: Boolean = getConf(VIEW_SCHEMA_BINDING_ENABLED)

  def viewSchemaCompensation: Boolean = getConf(VIEW_SCHEMA_COMPENSATION)

  def defaultCacheStorageLevel: StorageLevel =
    StorageLevel.fromString(getConf(DEFAULT_CACHE_STORAGE_LEVEL).name())

  def dataframeCacheLogLevel: Level = getConf(DATAFRAME_CACHE_LOG_LEVEL)

  def dropTableOnView: Boolean = getConf(DROP_TABLE_VIEW_ENABLED)

  def crossJoinEnabled: Boolean = getConf(SQLConf.CROSS_JOINS_ENABLED)

  def restrictedModeEnabled: Boolean = getConf(StaticSQLConf.RESTRICTED_MODE_ENABLED)

  override def sessionLocalTimeZone: String = getConf(SQLConf.SESSION_LOCAL_TIMEZONE)

  def jsonGeneratorIgnoreNullFields: Boolean = getConf(SQLConf.JSON_GENERATOR_IGNORE_NULL_FIELDS)

  def jsonExpressionOptimization: Boolean = getConf(SQLConf.JSON_EXPRESSION_OPTIMIZATION)

  def getJsonObjectSharedParsingEnabled: Boolean =
    getConf(SQLConf.GET_JSON_OBJECT_SHARED_PARSING_ENABLED)

  def csvExpressionOptimization: Boolean = getConf(SQLConf.CSV_EXPRESSION_OPTIMIZATION)

  def parallelFileListingInStatsComputation: Boolean =
    getConf(SQLConf.PARALLEL_FILE_LISTING_IN_STATS_COMPUTATION)

  def fallBackToHdfsForStatsEnabled: Boolean = getConf(ENABLE_FALL_BACK_TO_HDFS_FOR_STATS)

  def defaultSizeInBytes: Long = getConf(DEFAULT_SIZE_IN_BYTES)

  def ndvMaxError: Double = getConf(NDV_MAX_ERROR)

  def histogramEnabled: Boolean = getConf(HISTOGRAM_ENABLED)

  def histogramNumBins: Int = getConf(HISTOGRAM_NUM_BINS)

  def percentileAccuracy: Int = getConf(PERCENTILE_ACCURACY)

  def cboEnabled: Boolean = getConf(SQLConf.CBO_ENABLED)

  def planStatsEnabled: Boolean = getConf(SQLConf.PLAN_STATS_ENABLED)

  def autoSizeUpdateEnabled: Boolean = getConf(SQLConf.AUTO_SIZE_UPDATE_ENABLED)

  def updatePartStatsInAnalyzeTableEnabled: Boolean =
    getConf(SQLConf.UPDATE_PART_STATS_IN_ANALYZE_TABLE_ENABLED)

  def joinReorderEnabled: Boolean = getConf(SQLConf.JOIN_REORDER_ENABLED)

  def joinReorderDPThreshold: Int = getConf(SQLConf.JOIN_REORDER_DP_THRESHOLD)

  def joinReorderCardWeight: Double = getConf(SQLConf.JOIN_REORDER_CARD_WEIGHT)

  def joinReorderDPStarFilter: Boolean = getConf(SQLConf.JOIN_REORDER_DP_STAR_FILTER)

  def windowExecBufferInMemoryThreshold: Int = getConf(WINDOW_EXEC_BUFFER_IN_MEMORY_THRESHOLD)

  def windowExecBufferSpillThreshold: Int = getConf(WINDOW_EXEC_BUFFER_SPILL_THRESHOLD)

  def windowExecBufferSpillSizeThreshold: Long = getConf(WINDOW_EXEC_BUFFER_SIZE_SPILL_THRESHOLD)

  def windowGroupLimitThreshold: Int = getConf(WINDOW_GROUP_LIMIT_THRESHOLD)

  def windowMonotonicDequeEnabled: Boolean = getConf(WINDOW_MONOTONIC_DEQUE_ENABLED)

  def windowSegmentTreeEnabled: Boolean = getConf(WINDOW_SEGMENT_TREE_ENABLED)

  def windowSegmentTreeMinPartitionRows: Int = getConf(WINDOW_SEGMENT_TREE_MIN_PARTITION_ROWS)

  def windowSegmentTreeBlockSize: Int = getConf(WINDOW_SEGMENT_TREE_BLOCK_SIZE)

  def windowSegmentTreeFanout: Int = getConf(WINDOW_SEGMENT_TREE_FANOUT)

  def sessionWindowBufferInMemoryThreshold: Int = getConf(SESSION_WINDOW_BUFFER_IN_MEMORY_THRESHOLD)

  def sessionWindowBufferSpillThreshold: Int = getConf(SESSION_WINDOW_BUFFER_SPILL_THRESHOLD)

  def sessionWindowBufferSpillSizeThreshold: Long =
    getConf(SESSION_WINDOW_BUFFER_SPILL_SIZE_THRESHOLD)

  def sortMergeJoinExecBufferInMemoryThreshold: Int =
    getConf(SORT_MERGE_JOIN_EXEC_BUFFER_IN_MEMORY_THRESHOLD)

  def sortMergeJoinExecBufferSpillThreshold: Int =
    getConf(SORT_MERGE_JOIN_EXEC_BUFFER_SPILL_THRESHOLD)

  def sortMergeJoinExecBufferSpillSizeThreshold: Long =
    getConf(SORT_MERGE_JOIN_EXEC_BUFFER_SIZE_SPILL_THRESHOLD)

  def cartesianProductExecBufferInMemoryThreshold: Int =
    getConf(CARTESIAN_PRODUCT_EXEC_BUFFER_IN_MEMORY_THRESHOLD)

  def cartesianProductExecBufferSpillThreshold: Int =
    getConf(CARTESIAN_PRODUCT_EXEC_BUFFER_SPILL_THRESHOLD)

  def cartesianProductExecBufferSizeSpillThreshold: Long =
    getConf(CARTESIAN_PRODUCT_EXEC_BUFFER_SIZE_SPILL_THRESHOLD)

  def codegenSplitAggregateFunc: Boolean = getConf(SQLConf.CODEGEN_SPLIT_AGGREGATE_FUNC)

  def maxNestedViewDepth: Int = getConf(SQLConf.MAX_NESTED_VIEW_DEPTH)

  def useCurrentSQLConfigsForView: Boolean = getConf(SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_VIEW)

  def useCurrentSQLConfigsForGeneratedColumn: Boolean =
    getConf(SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_GENERATED_COLUMN)

  def storeAnalyzedPlanForView: Boolean = getConf(SQLConf.STORE_ANALYZED_PLAN_FOR_VIEW)

  def allowAutoGeneratedAliasForView: Boolean = getConf(SQLConf.ALLOW_AUTO_GENERATED_ALIAS_FOR_VEW)

  def allowStarWithSingleTableIdentifierInCount: Boolean =
    getConf(SQLConf.ALLOW_STAR_WITH_SINGLE_TABLE_IDENTIFIER_IN_COUNT)

  def allowNonEmptyLocationInCTAS: Boolean =
    getConf(SQLConf.ALLOW_NON_EMPTY_LOCATION_IN_CTAS)

  def starSchemaDetection: Boolean = getConf(STARSCHEMA_DETECTION)

  def starSchemaFTRatio: Double = getConf(STARSCHEMA_FACT_TABLE_RATIO)

  def supportQuotedRegexColumnName: Boolean = getConf(SUPPORT_QUOTED_REGEX_COLUMN_NAME)

  def tvfAllowMultipleTableArguments: Boolean = getConf(TVF_ALLOW_MULTIPLE_TABLE_ARGUMENTS_ENABLED)

  def rangeExchangeSampleSizePerPartition: Int = getConf(RANGE_EXCHANGE_SAMPLE_SIZE_PER_PARTITION)

  def localRelationChunkSizeLimit: Long = getConf(LOCAL_RELATION_CHUNK_SIZE_LIMIT)

  def localRelationSizeLimit: Long = getConf(LOCAL_RELATION_SIZE_LIMIT)

  def arrowPySparkEnabled: Boolean = getConf(ARROW_PYSPARK_EXECUTION_ENABLED)

  def arrowLocalRelationThreshold: Long = getConf(ARROW_LOCAL_RELATION_THRESHOLD)

  def arrowPySparkSelfDestructEnabled: Boolean = getConf(ARROW_PYSPARK_SELF_DESTRUCT_ENABLED)

  def pysparkBinaryAsBytes: Boolean = getConf(PYSPARK_BINARY_AS_BYTES)

  def pysparkToJSONReturnDataFrame: Boolean = getConf(PYSPARK_TOJSON_RETURN_DATAFRAME)

  def pysparkJVMStacktraceEnabled: Boolean = getConf(PYSPARK_JVM_STACKTRACE_ENABLED)

  def pysparkLocalDataFrameStatsEnabled: Boolean = getConf(PYSPARK_LOCAL_DATAFRAME_STATS_ENABLED)

  def pythonUDFProfiler: Option[String] = getConf(PYTHON_UDF_PROFILER)

  def pythonUDFProfilerSamplingInterval: Long = getConf(PYTHON_UDF_PROFILER_SAMPLING_INTERVAL)

  def pythonUDFProfilerSamplingAggregation: String =
    getConf(PYTHON_UDF_PROFILER_SAMPLING_AGGREGATION)

  def pythonDataSourceProfiler: Option[String] = getConf(PYTHON_DATA_SOURCE_PROFILER)

  def pythonUDFWorkerFaulthandlerEnabled: Boolean = getConf(PYTHON_UDF_WORKER_FAULTHANLDER_ENABLED)

  def pythonUDFWorkerIdleTimeoutSeconds: Long = getConf(PYTHON_UDF_WORKER_IDLE_TIMEOUT_SECONDS)

  def pythonUDFWorkerKillOnIdleTimeout: Boolean = getConf(PYTHON_UDF_WORKER_KILL_ON_IDLE_TIMEOUT)

  def pythonUDFWorkerTracebackDumpIntervalSeconds: Long =
    getConf(PYTHON_UDF_WORKER_TRACEBACK_DUMP_INTERVAL_SECONDS)

  def pythonUDFDaemonKillWorkerOnFlushFailure: Boolean =
    getConf(PYTHON_UDF_DAEMON_KILL_WORKER_ON_FLUSH_FAILURE)

  def pythonWorkerLoggingEnabled: Boolean = getConf(PYTHON_WORKER_LOGGING_ENABLED)

  def pythonUDFDetailedTimingEnabled: Boolean =
    getConf(PYTHON_UDF_DETAILED_TIMING_ENABLED)

  def pythonUDFArrowConcurrencyLevel: Option[Int] = getConf(PYTHON_UDF_ARROW_CONCURRENCY_LEVEL)

  def pythonUDFArrowFallbackOnUDT: Boolean = getConf(PYTHON_UDF_ARROW_FALLBACK_ON_UDT)

  def pythonUDFInHigherOrderFunctionEnabled: Boolean =
    getConf(PYTHON_UDF_IN_HIGHER_ORDER_FUNCTION_ENABLED)

  def pysparkPlotMaxRows: Int = getConf(PYSPARK_PLOT_MAX_ROWS)

  def arrowPySparkFallbackEnabled: Boolean = getConf(ARROW_PYSPARK_FALLBACK_ENABLED)

  def arrowMaxRecordsPerBatch: Int = getConf(ARROW_EXECUTION_MAX_RECORDS_PER_BATCH)

  def arrowMaxRecordsPerOutputBatch: Int = getConf(ARROW_EXECUTION_MAX_RECORDS_PER_OUTPUT_BATCH)

  // Zero or negative means no limit; clamp it so that a value below Int.MinValue does not wrap
  // around to a positive limit when narrowed to an int.
  def arrowMaxBytesPerOutputBatch: Long =
    math.max(getConf(ARROW_EXECUTION_MAX_BYTES_PER_OUTPUT_BATCH), 0L)

  def arrowMaxBytesPerBatch: Long = getConf(ARROW_EXECUTION_MAX_BYTES_PER_BATCH)

  def arrowCompressionCodec: String = getConf(ARROW_EXECUTION_COMPRESSION_CODEC)

  def arrowZstdCompressionLevel: Int = getConf(ARROW_EXECUTION_ZSTD_COMPRESSION_LEVEL)

  def arrowPySparkUDFColumnarInputEnabled: Boolean =
    getConf(ARROW_PYSPARK_UDF_COLUMNAR_INPUT_ENABLED)

  def arrowCachePrefetchEnabled: Boolean = getConf(ARROW_CACHE_PREFETCH_ENABLED)

  def arrowTransformWithStateInPySparkMaxStateRecordsPerBatch: Int =
    getConf(ARROW_TRANSFORM_WITH_STATE_IN_PYSPARK_MAX_STATE_RECORDS_PER_BATCH)

  def arrowUseLargeVarTypes: Boolean = getConf(ARROW_EXECUTION_USE_LARGE_VAR_TYPES)

  def pandasUDFBufferSize: Int = getConf(PANDAS_UDF_BUFFER_SIZE)

  def pandasStructHandlingMode: String = getConf(PANDAS_STRUCT_HANDLING_MODE)

  def pysparkHideTraceback: Boolean = getConf(PYSPARK_HIDE_TRACEBACK)

  def pysparkSimplifiedTraceback: Boolean = getConf(PYSPARK_SIMPLIFIED_TRACEBACK)

  def pysparkTracebackWithLocals: Boolean = getConf(PYSPARK_TRACEBACK_WITH_LOCALS)

  def pysparkArrowValidateSchema: Boolean = getConf(PYSPARK_ARROW_VALIDATE_SCHEMA)

  def pandasGroupedMapAssignColumnsByName: Boolean =
    getConf(SQLConf.PANDAS_GROUPED_MAP_ASSIGN_COLUMNS_BY_NAME)

  def arrowSafeTypeConversion: Boolean = getConf(SQLConf.PANDAS_ARROW_SAFE_TYPE_CONVERSION)

  def preferIntExtDtype: Boolean = getConf(SQLConf.PYTHON_UDF_PANDAS_PREFER_INT_EXTENSION_DTYPE)

  def pysparkWorkerPythonExecutable: Option[String] =
    getConf(SQLConf.PYSPARK_WORKER_PYTHON_EXECUTABLE)

  def legacyPandasConversion: Boolean = getConf(PYTHON_TABLE_UDF_LEGACY_PANDAS_CONVERSION_ENABLED)

  def legacyPandasConversionUDF: Boolean = getConf(PYTHON_UDF_LEGACY_PANDAS_CONVERSION_ENABLED)

  def legacyMapInBatchAcceptAnyIterable: Boolean =
    getConf(PYTHON_UDF_MAP_IN_BATCH_LEGACY_ACCEPT_ANY_ITERABLE_ENABLED)

  def pythonPlannerExecMemory: Option[Long] = getConf(PYTHON_PLANNER_EXEC_MEMORY)

  def replaceExceptWithFilter: Boolean = getConf(REPLACE_EXCEPT_WITH_FILTER)

  def decimalOperationsAllowPrecisionLoss: Boolean = getConf(DECIMAL_OPERATIONS_ALLOW_PREC_LOSS)

  def literalPickMinimumPrecision: Boolean = getConf(LITERAL_PICK_MINIMUM_PRECISION)

  def continuousStreamingEpochBacklogQueueSize: Int =
    getConf(CONTINUOUS_STREAMING_EPOCH_BACKLOG_QUEUE_SIZE)

  def continuousStreamingExecutorQueueSize: Int = getConf(CONTINUOUS_STREAMING_EXECUTOR_QUEUE_SIZE)

  def continuousStreamingExecutorPollIntervalMs: Long =
    getConf(CONTINUOUS_STREAMING_EXECUTOR_POLL_INTERVAL_MS)

  def disabledV2StreamingWriters: String = getConf(DISABLED_V2_STREAMING_WRITERS)

  def disabledV2StreamingMicroBatchReaders: String =
    getConf(DISABLED_V2_STREAMING_MICROBATCH_READERS)

  def streamingV2ColumnPruningEnabled: Boolean = getConf(STREAMING_V2_COLUMN_PRUNING_ENABLED)

  def streamingV2FilterPushdownEnabled: Boolean = getConf(STREAMING_V2_FILTER_PUSHDOWN_ENABLED)

  def fastFailFileFormatOutput: Boolean = getConf(FASTFAIL_ON_FILEFORMAT_OUTPUT)

  def concatBinaryAsString: Boolean = getConf(CONCAT_BINARY_AS_STRING)

  def parseSqlEnabled: Boolean = getConf(PARSE_SQL_ENABLED)

  def legacyKllMergeAggFirstInputK: Boolean = getConf(LEGACY_KLL_MERGE_AGG_FIRST_INPUT_K)

  def eltOutputAsString: Boolean = getConf(ELT_OUTPUT_AS_STRING)

  def validatePartitionColumns: Boolean = getConf(VALIDATE_PARTITION_COLUMNS)

  def partitionOverwriteMode: PartitionOverwriteMode.Value =
    getConf(PARTITION_OVERWRITE_MODE)

  def storeAssignmentPolicy: StoreAssignmentPolicy.Value =
    getConf(STORE_ASSIGNMENT_POLICY)

  override def ansiEnabled: Boolean = getConf(ANSI_ENABLED)

  def enableDefaultColumns: Boolean = getConf(SQLConf.ENABLE_DEFAULT_COLUMNS)

  def defaultColumnAllowedProviders: String = getConf(SQLConf.DEFAULT_COLUMN_ALLOWED_PROVIDERS)

  def jsonWriteNullIfWithDefaultValue: Boolean =
    getConf(JSON_GENERATOR_WRITE_NULL_IF_WITH_DEFAULT_VALUE)

  def useNullsForMissingDefaultColumnValues: Boolean =
    getConf(SQLConf.USE_NULLS_FOR_MISSING_DEFAULT_COLUMN_VALUES)

  def generatedColumnAllowNullableIngest: Boolean =
    getConf(SQLConf.GENERATED_COLUMN_ALLOW_NULLABLE_INGEST)

  def unionIsResolvedWhenDuplicatesPerChildResolved: Boolean =
    getConf(SQLConf.UNION_IS_RESOLVED_WHEN_DUPLICATES_PER_CHILD_RESOLVED)

  override def enforceReservedKeywords: Boolean = ansiEnabled && getConf(ENFORCE_RESERVED_KEYWORDS)

  override def doubleQuotedIdentifiers: Boolean = ansiEnabled && getConf(DOUBLE_QUOTED_IDENTIFIERS)

  def ansiRelationPrecedence: Boolean = ansiEnabled && getConf(ANSI_RELATION_PRECEDENCE)

  def chunkBase64StringEnabled: Boolean = getConf(CHUNK_BASE64_STRING_ENABLED)

  def timestampType: AtomicType = getConf(TIMESTAMP_TYPE) match {
    case TimestampTypes.TIMESTAMP_LTZ =>
      // For historical reason, the TimestampType maps to TIMESTAMP WITH LOCAL TIME ZONE
      TimestampType

    case TimestampTypes.TIMESTAMP_NTZ =>
      TimestampNTZType
  }

  def nestedSchemaPruningEnabled: Boolean = getConf(NESTED_SCHEMA_PRUNING_ENABLED)

  def serializerNestedSchemaPruningEnabled: Boolean =
    getConf(SERIALIZER_NESTED_SCHEMA_PRUNING_ENABLED)

  def nestedPruningOnExpressions: Boolean = getConf(NESTED_PRUNING_ON_EXPRESSIONS)

  def csvColumnPruning: Boolean = getConf(SQLConf.CSV_PARSER_COLUMN_PRUNING)

  def legacySizeOfNull: Boolean = {
    // size(null) should return null under ansi mode.
    getConf(SQLConf.LEGACY_SIZE_OF_NULL) && !getConf(ANSI_ENABLED)
  }

  def legacyNullInEmptyBehavior: Boolean = {
    getConf(SQLConf.LEGACY_NULL_IN_EMPTY_LIST_BEHAVIOR).getOrElse(!ansiEnabled)
  }

  def isReplEagerEvalEnabled: Boolean = getConf(SQLConf.REPL_EAGER_EVAL_ENABLED)

  def replEagerEvalMaxNumRows: Int = getConf(SQLConf.REPL_EAGER_EVAL_MAX_NUM_ROWS)

  def replEagerEvalTruncate: Int = getConf(SQLConf.REPL_EAGER_EVAL_TRUNCATE)

  def avroCompressionCodec: String = getConf(SQLConf.AVRO_COMPRESSION_CODEC)

  def replaceDatabricksSparkAvroEnabled: Boolean =
    getConf(SQLConf.LEGACY_REPLACE_DATABRICKS_SPARK_AVRO_ENABLED)

  override def setOpsPrecedenceEnforced: Boolean =
    getConf(SQLConf.LEGACY_SETOPS_PRECEDENCE_ENABLED)

  override def exponentLiteralAsDecimalEnabled: Boolean =
    getConf(SQLConf.LEGACY_EXPONENT_LITERAL_AS_DECIMAL_ENABLED)

  def singleCharacterPipeOperatorEnabled: Boolean =
    getConf(SQLConf.SINGLE_CHARACTER_PIPE_OPERATOR_ENABLED)

  def allowNegativeScaleOfDecimalEnabled: Boolean =
    getConf(SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED)

  def legacyStatisticalAggregate: Boolean = getConf(SQLConf.LEGACY_STATISTICAL_AGGREGATE)

  def truncateTableIgnorePermissionAcl: Boolean =
    getConf(SQLConf.TRUNCATE_TABLE_IGNORE_PERMISSION_ACL)

  def nameNonStructGroupingKeyAsValue: Boolean =
    getConf(SQLConf.NAME_NON_STRUCT_GROUPING_KEY_AS_VALUE)

  override def maxToStringFields: Int = getConf(SQLConf.MAX_TO_STRING_FIELDS)

  def maxPlanStringLength: Int = getConf(SQLConf.MAX_PLAN_STRING_LENGTH).toInt

  def maxMetadataStringLength: Int = getConf(SQLConf.MAX_METADATA_STRING_LENGTH)

  def setCommandRejectsSparkCoreConfs: Boolean =
    getConf(SQLConf.SET_COMMAND_REJECTS_SPARK_CORE_CONFS)

  def castDatetimeToString: Boolean = getConf(SQLConf.LEGACY_CAST_DATETIME_TO_STRING)

  def ignoreDataLocality: Boolean = getConf(SQLConf.IGNORE_DATA_LOCALITY)

  def useListFilesFileSystemList: String = getConf(SQLConf.USE_LISTFILES_FILESYSTEM_LIST)

  def pythonFilterPushDown: Boolean = getConf(PYTHON_FILTER_PUSHDOWN_ENABLED)

  def pythonLimitPushDown: Boolean = getConf(PYTHON_LIMIT_PUSHDOWN_ENABLED)

  def pythonWriteDistributionAndOrdering: Boolean =
    getConf(PYTHON_WRITE_DISTRIBUTION_AND_ORDERING_ENABLED)

  def pythonExternalLookupEnabled: Boolean = getConf(PYTHON_EXTERNAL_LOOKUP_ENABLED)

  def nativeDataSourceFilterPushdownEnabled: Boolean =
    getConf(NATIVE_DATA_SOURCE_FILTER_PUSHDOWN_ENABLED)

  def csvFilterPushDown: Boolean = getConf(CSV_FILTER_PUSHDOWN_ENABLED)

  def jsonFilterPushDown: Boolean = getConf(JSON_FILTER_PUSHDOWN_ENABLED)

  def avroFilterPushDown: Boolean = getConf(AVRO_FILTER_PUSHDOWN_ENABLED)

  def jsonEnablePartialResults: Boolean = getConf(JSON_ENABLE_PARTIAL_RESULTS)

  def jsonEnableDateTimeParsingFallback: Option[Boolean] =
    getConf(LEGACY_JSON_ENABLE_DATE_TIME_PARSING_FALLBACK)

  def csvEnableDateTimeParsingFallback: Option[Boolean] =
    getConf(LEGACY_CSV_ENABLE_DATE_TIME_PARSING_FALLBACK)

  def integerGroupingIdEnabled: Boolean = getConf(SQLConf.LEGACY_INTEGER_GROUPING_ID)

  def groupingIdWithAppendedUserGroupByEnabled: Boolean =
    getConf(SQLConf.LEGACY_GROUPING_ID_WITH_APPENDED_USER_GROUPBY)

  def metadataCacheTTL: Long = getConf(StaticSQLConf.METADATA_CACHE_TTL_SECONDS)

  def coalesceBucketsInJoinEnabled: Boolean = getConf(SQLConf.COALESCE_BUCKETS_IN_JOIN_ENABLED)

  def coalesceBucketsInJoinMaxBucketRatio: Int =
    getConf(SQLConf.COALESCE_BUCKETS_IN_JOIN_MAX_BUCKET_RATIO)

  def optimizeNullAwareAntiJoin: Boolean =
    getConf(SQLConf.OPTIMIZE_NULL_AWARE_ANTI_JOIN)

  def nullAwareAntiJoinBroadcastThreshold: Long =
    getConf(SQLConf.NULL_AWARE_ANTI_JOIN_BROADCAST_THRESHOLD)

  def legacyDuplicateBetweenInput: Boolean =
    getConf(SQLConf.LEGACY_DUPLICATE_BETWEEN_INPUT)

  def legacyRowValueComparisonAsStruct: Boolean =
    getConf(SQLConf.LEGACY_ROW_VALUE_COMPARISON_AS_STRUCT)

  def legacyPathOptionBehavior: Boolean = getConf(SQLConf.LEGACY_PATH_OPTION_BEHAVIOR)

  def supportSecondOffsetFormat: Boolean = getConf(SQLConf.SUPPORT_SECOND_OFFSET_FORMAT)

  def disabledJdbcConnectionProviders: String = getConf(
    StaticSQLConf.DISABLED_JDBC_CONN_PROVIDER_LIST)

  def charVarcharAsString: Boolean = getConf(SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING)

  def preserveCharVarcharTypeInfo: Boolean = getConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO)

  def charVarcharStandardSemantics: Boolean = getConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS)

  def avoidDoubleFilterEval: Boolean = getConf(AVOID_DOUBLE_FILTER_EVAL)

  def structPredicateDecomposeEnabled: Boolean = getConf(STRUCT_PREDICATE_DECOMPOSE_ENABLED)

  def structPredicateDecomposeMaxFields: Int = getConf(STRUCT_PREDICATE_DECOMPOSE_MAX_FIELDS)

  def readSideCharPadding: Boolean = getConf(SQLConf.READ_SIDE_CHAR_PADDING)

  def cliPrintHeader: Boolean = getConf(SQLConf.CLI_PRINT_HEADER)

  def legacyIntervalEnabled: Boolean = getConf(LEGACY_INTERVAL_ENABLED)

  def decorrelateInnerQueryEnabled: Boolean = getConf(SQLConf.DECORRELATE_INNER_QUERY_ENABLED)

  def decorrelateInnerQueryEnabledForExistsIn: Boolean =
    !getConf(SQLConf.DECORRELATE_EXISTS_IN_SUBQUERY_LEGACY_INCORRECT_COUNT_HANDLING_ENABLED)

  def maxConcurrentOutputFileWriters: Int = getConf(SQLConf.MAX_CONCURRENT_OUTPUT_FILE_WRITERS)

  def plannedWriteEnabled: Boolean = getConf(SQLConf.PLANNED_WRITE_ENABLED)

  def inferDictAsStruct: Boolean = getConf(SQLConf.INFER_NESTED_DICT_AS_STRUCT)

  def inferPandasDictAsMap: Boolean = getConf(SQLConf.INFER_PANDAS_DICT_AS_MAP)

  def legacyInferArrayTypeFromFirstElement: Boolean = getConf(
    SQLConf.LEGACY_INFER_ARRAY_TYPE_FROM_FIRST_ELEMENT)

  def legacyInferMapStructTypeFromFirstItem: Boolean = getConf(
    SQLConf.LEGACY_INFER_MAP_STRUCT_TYPE_FROM_FIRST_ITEM)

  def parquetFieldIdReadEnabled: Boolean = getConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED)

  def parquetFieldIdWriteEnabled: Boolean = getConf(SQLConf.PARQUET_FIELD_ID_WRITE_ENABLED)

  def parquetAnnotateVariantLogicalType: Boolean = getConf(PARQUET_ANNOTATE_VARIANT_LOGICAL_TYPE)

  def parquetIgnoreVariantAnnotation: Boolean = getConf(SQLConf.PARQUET_IGNORE_VARIANT_ANNOTATION)

  def parquetReaderRespectUnknownTypeAnnotation: Boolean =
    getConf(SQLConf.PARQUET_READER_RESPECT_UNKNOWN_TYPE_ANNOTATION)

  def ignoreMissingParquetFieldId: Boolean = getConf(SQLConf.IGNORE_MISSING_PARQUET_FIELD_ID)

  def legacyParquetNanosAsLong: Boolean = getConf(SQLConf.LEGACY_PARQUET_NANOS_AS_LONG)

  def parquetInferTimestampNTZEnabled: Boolean = getConf(PARQUET_INFER_TIMESTAMP_NTZ_ENABLED)

  def useV1Command: Boolean = getConf(SQLConf.LEGACY_USE_V1_COMMAND)

  def histogramNumericPropagateInputType: Boolean =
    getConf(SQLConf.HISTOGRAM_NUMERIC_PROPAGATE_INPUT_TYPE)

  def errorMessageFormat: ErrorMessageFormat.Value = getConf(SQLConf.ERROR_MESSAGE_FORMAT)

  def defaultDatabase: String = getConf(StaticSQLConf.CATALOG_DEFAULT_DATABASE)

  def globalTempDatabase: String = getConf(StaticSQLConf.GLOBAL_TEMP_DATABASE)

  def allowsTempViewCreationWithMultipleNameparts: Boolean =
    getConf(SQLConf.ALLOW_TEMP_VIEW_CREATION_WITH_MULTIPLE_NAME_PARTS)

  def usePartitionEvaluator: Boolean = getConf(SQLConf.USE_PARTITION_EVALUATOR)

  def legacyNegativeIndexInArrayInsert: Boolean = {
    getConf(SQLConf.LEGACY_NEGATIVE_INDEX_IN_ARRAY_INSERT)
  }

  def legacyKllSketchGetQuantileFailOnEmptySketch: Boolean =
    getConf(SQLConf.LEGACY_KLL_SKETCH_GET_QUANTILE_FAIL_ON_EMPTY_SKETCH)

  def legacyRaiseErrorWithoutErrorClass: Boolean =
    getConf(SQLConf.LEGACY_RAISE_ERROR_WITHOUT_ERROR_CLASS)

  override def stackTracesInDataFrameContext: Int =
    getConf(SQLConf.STACK_TRACES_IN_DATAFRAME_CONTEXT)

  def dataFrameQueryContextEnabled: Boolean = getConf(SQLConf.DATA_FRAME_QUERY_CONTEXT_ENABLED)

  override def legacyAllowUntypedScalaUDFs: Boolean =
    getConf(SQLConf.LEGACY_ALLOW_UNTYPED_SCALA_UDF)

  def legacyJavaCharsets: Boolean = getConf(SQLConf.LEGACY_JAVA_CHARSETS)

  def legacyCodingErrorAction: Boolean = getConf(SQLConf.LEGACY_CODING_ERROR_ACTION)

  def legacyEvalCurrentTime: Boolean = getConf(SQLConf.LEGACY_EVAL_CURRENT_TIME)

  def legacyOutputSchema: Boolean = getConf(SQLConf.LEGACY_KEEP_COMMAND_OUTPUT_SCHEMA)

  def sessionFunctionResolutionOrder: String =
    getConf(SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER)

  // UDT loading configuration.
  override def allowCreatingUDTFromString: Boolean = getConf(SQLConf.ALLOW_CREATING_UDT_FROM_STRING)
  override def allowedDynamicUDTClasses: Seq[String] = getConf(SQLConf.ALLOWED_DYNAMIC_UDT_CLASSES)

  /**
   * Returns true when the system catalog is prioritized for 2-part builtin/session resolution.
   * This is the inverse of [[SQLConf.PERSISTENT_CATALOG_FIRST]].
   */
  def prioritizeSystemCatalog: Boolean = !getConf(SQLConf.PERSISTENT_CATALOG_FIRST)

  def pathEnabled: Boolean = getConf(SQLConf.PATH_ENABLED)

  def defaultPath: String = getConf(SQLConf.DEFAULT_PATH)

  /**
   * Returns the resolution search path for error messages and resolution order.
   * This is the single source of truth for the search path used for functions, tables, and views.
   * Uses [[sessionFunctionResolutionOrder]]: "first" (session first), "second" (session second),
   * "last" (session last). When catalogPath is empty, returns only system namespaces.
   */
  def resolutionSearchPath(catalogPath: Seq[String]): Seq[Seq[String]] =
    defaultPathOrder(if (catalogPath.isEmpty) Seq.empty else Seq(catalogPath))

  /**
   * Orders the given catalog path entries by [[sessionFunctionResolutionOrder]], inserting
   * system.session and system.builtin. Used by the legacy single-schema resolution and by
   * SET PATH's DEFAULT_PATH expansion (when `spark.sql.defaultPath` is empty) to keep
   * ordering in sync. SYSTEM_PATH no longer flows through here -- see [[systemPathOrder]].
   *
   * @param catalogEntries persistent catalog path entries (may be empty).
   */
  def defaultPathOrder(catalogEntries: Seq[Seq[String]]): Seq[Seq[String]] = {
    val order = sessionFunctionResolutionOrder
    val session = Seq("system", "session")
    val builtin = Seq("system", "builtin")
    order match {
      case "first" =>
        if (catalogEntries.isEmpty) Seq(session, builtin)
        else Seq(session, builtin) ++ catalogEntries
      case "last" =>
        if (catalogEntries.isEmpty) Seq(builtin, session)
        else Seq(builtin) ++ catalogEntries ++ Seq(session)
      case _ => // "second"
        if (catalogEntries.isEmpty) Seq(builtin, session)
        else Seq(builtin, session) ++ catalogEntries
    }
  }

  /**
   * System-only path used by `SET PATH = SYSTEM_PATH`. Contains the system-managed namespaces
   * under the `system` catalog whose contents are wholly defined by Spark itself; today that
   * is only `system.builtin`, but the shortcut is reserved for future system-managed schemas
   * (e.g. AI, geospatial, ML).
   */
  def systemPathOrder: Seq[Seq[String]] = Seq(Seq("system", "builtin"))

  override def legacyParameterSubstitutionConstantsOnly: Boolean =
    getConf(SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY)

  override def legacyIdentifierClauseOnly: Boolean =
    getConf(SQLConf.LEGACY_IDENTIFIER_CLAUSE_ONLY)

  def streamStatePollingInterval: Long = getConf(SQLConf.PIPELINES_STREAM_STATE_POLLING_INTERVAL)

  def watchdogMinRetryTimeInSeconds: Long = {
    getConf(SQLConf.PIPELINES_WATCHDOG_MIN_RETRY_TIME_IN_SECONDS)
  }

  def watchdogMaxRetryTimeInSeconds: Long = {
    val value = getConf(SQLConf.PIPELINES_WATCHDOG_MAX_RETRY_TIME_IN_SECONDS)
    if (value < watchdogMinRetryTimeInSeconds) {
      throw new IllegalArgumentException(
        "Watchdog maximum retry time must be greater than or equal to the watchdog minimum " +
          "retry time."
      )
    }
    value
  }

  def maxConcurrentFlows: Int = getConf(SQLConf.PIPELINES_MAX_CONCURRENT_FLOWS)

  def timeoutMsForTerminationJoinAndLock: Long = {
    getConf(SQLConf.PIPELINES_TIMEOUT_MS_FOR_TERMINATION_JOIN_AND_LOCK)
  }

  def maxFlowRetryAttempts: Int = getConf(SQLConf.PIPELINES_MAX_FLOW_RETRY_ATTEMPTS)

  def legacyPipelinesKeepStreamingTableColumnMetadata: Boolean =
    getConf(SQLConf.LEGACY_PIPELINES_KEEP_STREAMING_TABLE_COLUMN_METADATA)

  def hadoopLineRecordReaderEnabled: Boolean = getConf(SQLConf.HADOOP_LINE_RECORD_READER_ENABLED)

  def legacyXMLParserEnabled: Boolean =
    getConf(SQLConf.LEGACY_XML_PARSER_ENABLED)

  def xmlVariantRespectInferSchema: Boolean =
    getConf(SQLConf.XML_VARIANT_RESPECT_INFER_SCHEMA)

  def xmlSchemaInferenceIncrementalTypeCasting: Boolean =
    getConf(SQLConf.XML_SCHEMA_INFERENCE_INCREMENTAL_TYPECASTING)

  def coerceMergeNestedTypes: Boolean =
    getConf(SQLConf.MERGE_INTO_NESTED_TYPE_COERCION_ENABLED)

  def coerceInsertNestedTypes: Boolean =
    getConf(SQLConf.INSERT_INTO_NESTED_TYPE_COERCION_ENABLED)

  def isTimeTypeEnabled: Boolean = getConf(SQLConf.TIME_TYPE_ENABLED)

  def listaggAllowDistinctCastWithOrder: Boolean = getConf(LISTAGG_ALLOW_DISTINCT_CAST_WITH_ORDER)

  /** ********************** SQLConf functionality methods ************ */

  /** Set Spark SQL configuration properties. */
  def setConf(props: Properties): Unit = settings.synchronized {
    props.asScala.foreach { case (k, v) => setConfString(k, v) }
  }

  /** Set the given Spark SQL configuration property using a `string` value. */
  def setConfString(key: String, value: String): Unit = {
    require(key != null, "key cannot be null")
    require(value != null, s"value cannot be null for key: $key")
    val entry = getConfigEntry(key)
    if (entry != null) {
      // Only verify configs in the SQLConf object
      entry.valueConverter(value)
    }
    setConfWithCheck(key, value)
  }

  /** Set the given Spark SQL configuration property. */
  def setConf[T](entry: ConfigEntry[T], value: T): Unit = {
    require(entry != null, "entry cannot be null")
    require(value != null, s"value cannot be null for key: ${entry.key}")
    require(containsConfigEntry(entry), s"$entry is not registered")
    setConfWithCheck(entry.key, entry.stringConverter(value))
  }

  /** Return the value of Spark SQL configuration property for the given key. */
  @throws[NoSuchElementException]("if key is not set")
  def getConfString(key: String): String = {
    Option(settings.get(key)).
      orElse {
        // Try to use the default value
        Option(getConfigEntry(key)).map { e => e.stringConverter(e.readFrom(reader)) }
      }.
      getOrElse(throw QueryExecutionErrors.sqlConfigNotFoundError(key))
  }

  /**
   * Return the value of Spark SQL configuration property for the given key. If the key is not set
   * yet, return `defaultValue`. This is useful when `defaultValue` in ConfigEntry is not the
   * desired one.
   */
  def getConf[T](entry: ConfigEntry[T], defaultValue: T): T = {
    require(containsConfigEntry(entry), s"$entry is not registered")
    Option(settings.get(entry.key)).map(entry.valueConverter).getOrElse(defaultValue)
  }

  /**
   * Return the value of Spark SQL configuration property for the given key. If the key is not set
   * yet, return `defaultValue` in [[ConfigEntry]].
   */
  def getConf[T](entry: ConfigEntry[T]): T = {
    require(containsConfigEntry(entry), s"$entry is not registered")
    entry.readFrom(reader)
  }

  /**
   * Return the value of an optional Spark SQL configuration property for the given key. If the key
   * is not set yet, returns None.
   */
  def getConf[T](entry: OptionalConfigEntry[T]): Option[T] = {
    require(containsConfigEntry(entry), s"$entry is not registered")
    entry.readFrom(reader)
  }

  /**
   * Return the `string` value of Spark SQL configuration property for the given key. If the key is
   * not set yet, return `defaultValue`.
   */
  def getConfString(key: String, defaultValue: String): String = {
    Option(settings.get(key)).getOrElse {
      // If the key is not set, need to check whether the config entry is registered and is
      // a fallback conf, so that we can check its parent.
      getConfigEntry(key) match {
        case e: FallbackConfigEntry[_] =>
          try {
            getConfString(e.fallback.key, defaultValue)
          } catch {
            // The fallback checks the default value, and its errors name its own key.
            case ex: SparkIllegalArgumentException
                if ex.getMessageParameters.get("confName") == e.fallback.key =>
              throw new SparkIllegalArgumentException(
                ex.getCondition, ex.getMessageParameters.asScala.toMap.updated("confName", key))
          }
        case e: ConfigEntry[_] if defaultValue != null && defaultValue != ConfigEntry.UNDEFINED =>
          // Only verify configs in the SQLConf object
          e.valueConverter(defaultValue)
          defaultValue
        case _ =>
          defaultValue
      }
    }
  }

  def getConfByKeyStrict[T](key: String): T = {
    Option(ConfigEntry.findProtoDefinedEntry(key))
      .map(_.asInstanceOf[ConfigEntry[T]].readFrom(reader))
      .getOrElse {
        throw SparkException.internalError(s"Config entry $key not found in ConfigRegistry")
      }
  }

  private var definedConfsLoaded = false
  /**
   * Init [[StaticSQLConf]] and [[org.apache.spark.sql.hive.HiveUtils]] so that all the defined
   * SQL Configurations will be registered to SQLConf
   */
  private def loadDefinedConfs(): Unit = {
    if (!definedConfsLoaded) {
      definedConfsLoaded = true
      // Force to register static SQL configurations
      StaticSQLConf
      try {
        // Force to register SQL configurations from Hive module
        val symbol = ScalaReflection.mirror.staticModule("org.apache.spark.sql.hive.HiveUtils")
        ScalaReflection.mirror.reflectModule(symbol).instance
      } catch {
        case NonFatal(e) =>
          logWarning("SQL configurations from Hive module is not loaded", e)
      }
    }
  }

  /** Return the value of Spark SQL configuration property for the given keys. */
  @throws[NoSuchElementException]("if key is not set")
  private[spark] def getConfs(keys: util.List[String]): Array[String] = {
    Array.tabulate(keys.size())(i => this.getConfString(keys.get(i)))
  }

  /**
   * Return all the configuration properties that have been set (i.e. not the default).
   * This creates a new copy of the config properties in the form of a Map.
   */
  def getAllConfs: immutable.Map[String, String] =
    settings.synchronized { settings.asScala.toMap }

  /**
   * The settings of this conf that `SQLConf.filterRetainedResolutionConfigs` retains for body
   * confs built while this conf is active. One query can rebuild many body confs from the same
   * conf, so the result is memoized and reused only while neither these settings nor the
   * registered SQL config entries changed since it was computed.
   * `Analyzer.retainResolutionConfigsForAnalysis` uses it only while
   * `ANALYZER_MEMOIZE_RETAINED_RESOLUTION_CONFIGS` is on.
   */
  private[sql] def retainedResolutionConfigs: util.Map[String, String] = settings match {
    case trackedSettings: ModificationCountingMap =>
      // Read before the entries it versions are consulted, so a concurrent registration leaves a
      // memo that is already stale rather than one that is silently missing the new entry.
      val entriesVersion = SQLConf.configEntriesVersion
      val memo = retainedResolutionConfigsMemo
      if (memo != null && memo.entriesVersion == entriesVersion &&
          memo.settingsVersion == trackedSettings.modificationCount) {
        memo.retained
      } else {
        val (settingsVersion, allConfs) = trackedSettings.snapshotWithModificationCount
        val retained = SQLConf.filterRetainedResolutionConfigs(allConfs.asScala)
        retainedResolutionConfigsMemo =
          SQLConf.RetainedResolutionConfigsMemo(settingsVersion, entriesVersion, retained)
        retained
      }
    case _ => SQLConf.filterRetainedResolutionConfigs(getAllConfs)
  }

  /**
   * Return all the configuration definitions that have been defined in [[SQLConf]]. Each
   * definition contains key, defaultValue and doc.
   */
  def getAllDefinedConfs: Seq[(String, String, String, String)] = {
    loadDefinedConfs()
    getConfigEntries().asScala.filter(_.isPublic).map { entry =>
      val displayValue =
        // We get the display value in this way rather than call getConfString(entry.key)
        // because we want the default _definition_ and not the computed value.
        //   e.g. `<undefined>` instead of `null`
        //   e.g. `<value of spark.buffer.size>` instead of `65536`
        Option(getConfString(entry.key, null)).getOrElse(entry.defaultValueString)
      (entry.key, displayValue, entry.doc, entry.version)
    }.toSeq
  }

  /**
   * Redacts the given option map according to the description of SQL_OPTIONS_REDACTION_PATTERN.
   */
  def redactOptions[K, V](options: Map[K, V]): Map[K, V] = {
    redactOptions(options.toSeq).toMap
  }

  /**
   * Redacts the given option map according to the description of SQL_OPTIONS_REDACTION_PATTERN.
   */
  def redactOptions[K, V](options: collection.Seq[(K, V)]): collection.Seq[(K, V)] = {
    val regexes = Seq(
      getConf(SQL_OPTIONS_REDACTION_PATTERN),
      SECRET_REDACTION_PATTERN.readFrom(reader))

    regexes.foldLeft(options) { case (opts, r) => Utils.redact(Some(r), opts) }
  }

  /**
   * Return whether a given key is set in this [[SQLConf]].
   */
  def contains(key: String): Boolean = {
    settings.containsKey(key)
  }

  /**
   * Logs a warning message if the given config key is deprecated.
   */
  private def logDeprecationWarning(key: String): Unit = {
    SQLConf.deprecatedSQLConfigs.get(key).foreach { config =>
      logWarning(config.toDeprecationString)
    }
  }

  private def requireDefaultValueOfRemovedConf(key: String, value: String): Unit = {
    SQLConf.removedSQLConfigs.get(key).foreach {
      case RemovedConfig(configName, version, defaultValue, comment) =>
        if (value != defaultValue) {
          throw QueryCompilationErrors.configRemovedInVersionError(configName, version, comment)
        }
    }
  }

  protected def setConfWithCheck(key: String, value: String): Unit = {
    logDeprecationWarning(key)
    requireDefaultValueOfRemovedConf(key, value)
    settings.put(key, value)
  }

  def unsetConf(key: String): Unit = {
    logDeprecationWarning(key)
    settings.remove(key)
  }

  def unsetConf(entry: ConfigEntry[_]): Unit = {
    unsetConf(entry.key)
  }

  def clear(): Unit = {
    settings.clear()
  }

  override def clone(): SQLConf = {
    val result = new SQLConf
    getAllConfs.foreach {
      case(k, v) => if (v ne null) result.setConfString(k, v)
    }
    result
  }

  // For test only
  def copy(entries: (ConfigEntry[_], Any)*): SQLConf = {
    val cloned = clone()
    entries.foreach {
      case (entry, value) => cloned.setConfString(entry.key, value.toString)
    }
    cloned
  }

  def isModifiable(key: String): Boolean = {
    containsConfigKey(key) && !isStaticConfigKey(key)
  }
}
