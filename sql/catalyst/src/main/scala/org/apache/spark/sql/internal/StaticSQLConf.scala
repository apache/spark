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

import java.util.Locale
import java.util.concurrent.TimeUnit

import scala.util.Try

import org.apache.spark.internal.config.ConfigBindingPolicy
import org.apache.spark.network.util.ByteUnit
import org.apache.spark.sql.connector.catalog.CatalogManager.SESSION_CATALOG_NAME
import org.apache.spark.util.Utils


/**
 * Static SQL configuration is a cross-session, immutable Spark configuration. External users can
 * see the static sql configs via `SparkSession.conf`, but can NOT set/unset them.
 */
object StaticSQLConf {

  import SQLConf.{buildConfFromConfigFile, buildStaticConf}

  val WAREHOUSE_PATH = buildStaticConf("spark.sql.warehouse.dir")
    .doc("The default location for managed databases and tables.")
    .version("2.0.0")
    .stringConf
    .createWithDefault(Utils.resolveURI("spark-warehouse").toString)

  val CATALOG_DEFAULT_DATABASE =
    buildStaticConf(s"spark.sql.catalog.$SESSION_CATALOG_NAME.defaultDatabase")
    .doc("The default database for session catalog.")
    .version("3.4.0")
    .stringConf
    .createWithDefault("default")

  val CATALOG_IMPLEMENTATION = buildStaticConf("spark.sql.catalogImplementation")
    .internal()
    .version("2.0.0")
    .stringConf
    .checkValues(Set("hive", "in-memory"))
    .createWithDefault("in-memory")

  val GLOBAL_TEMP_DATABASE = buildStaticConf("spark.sql.globalTempDatabase")
    .internal()
    .version("2.1.0")
    .stringConf
    // System preserved database should not exists in metastore. However it's hard to guarantee it
    // for every session, because case-sensitivity differs. Here we always lowercase it to make our
    // life easier.
    .transform(_.toLowerCase(Locale.ROOT))
    .createWithDefault("global_temp")

  // This is used to control when we will split a schema's JSON string to multiple pieces
  // in order to fit the JSON string in metastore's table property (by default, the value has
  // a length restriction of 4000 characters, so do not use a value larger than 4000 as the default
  // value of this property). We will split the JSON string of a schema to its length exceeds the
  // threshold. Note that, this conf is only read in HiveExternalCatalog which is cross-session,
  // that's why this conf has to be a static SQL conf.
  val SCHEMA_STRING_LENGTH_THRESHOLD =
    buildStaticConf("spark.sql.sources.schemaStringLengthThreshold")
      .internal()
      .doc("The maximum length allowed in a single cell when " +
        "storing additional schema information in Hive's metastore.")
      .version("1.3.1")
      .intConf
      .createWithDefault(4000)

  val FILESOURCE_TABLE_RELATION_CACHE_SIZE =
    buildStaticConf("spark.sql.filesourceTableRelationCacheSize")
      .internal()
      .doc("The maximum size of the cache that maps qualified table names to table relation plans.")
      .version("2.2.0")
      .intConf
      .checkValue(cacheSize => cacheSize >= 0, "The maximum size of the cache must not be negative")
      .createWithDefault(1000)

  val CODEGEN_CACHE_MAX_ENTRIES = buildStaticConf("spark.sql.codegen.cache.maxEntries")
      .internal()
      .doc("When nonzero, enable caching of generated classes for operators and expressions. " +
        "All jobs share the cache that can use up to the specified number for generated classes.")
      .version("2.4.0")
      .intConf
      .checkValue(maxEntries => maxEntries >= 0, "The maximum must not be negative")
      .createWithDefault(100)

  val CODEGEN_COMMENTS = buildStaticConf("spark.sql.codegen.comments")
    .internal()
    .doc("When true, put comment in the generated code. Since computing huge comments " +
      "can be extremely expensive in certain cases, such as deeply-nested expressions which " +
      "operate over inputs with wide schemas, default is false.")
    .version("2.0.0")
    .booleanConf
    .createWithDefault(false)

  // When enabling the debug, Spark SQL internal table properties are not filtered out; however,
  // some related DDL commands (e.g., ANALYZE TABLE and CREATE TABLE LIKE) might not work properly.
  val DEBUG_MODE = buildStaticConf("spark.sql.debug")
    .internal()
    .doc("Only used for internal debugging. Not all functions are supported when it is enabled.")
    .version("2.1.0")
    .booleanConf
    .createWithDefault(false)

  val HIVE_THRIFT_SERVER_SINGLESESSION =
    buildStaticConf("spark.sql.hive.thriftServer.singleSession")
      .doc("When set to true, Hive Thrift server is running in a single session mode. " +
        "All the JDBC/ODBC connections share the temporary views, function registries, " +
        "SQL configuration and the current database.")
      .version("1.6.0")
      .booleanConf
      .createWithDefault(false)

  val LEGACY_HIVE_THRIFT_SERVER_ALLOW_SETTING_SYSTEM_PROPERTIES =
    buildStaticConf("spark.sql.legacy.hive.thriftServer.allowSettingSystemProperties")
      .internal()
      .doc("When set to true, the Hive Thrift Server allows setting JVM system properties " +
        "through the 'set:system:' session configuration overlay (for example, in a JDBC " +
        "connection string). By default, such system property assignments are rejected.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val HIVE_THRIFT_SERVER_HTTP_SNI_HOST_CHECK_ENABLED =
    buildStaticConf("spark.sql.hive.thriftServer.http.sniHostCheckEnabled")
      .internal()
      .doc("Whether to enable Jetty's SNI host check on the ThriftHttpCLIService HTTPS " +
        "connector. Set to false to restore the behavior prior to SPARK-45522 (Jetty 10+).")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val HIVE_THRIFT_SERVER_ALLOW_INEFFECTIVE_DOAS =
    buildStaticConf("spark.sql.hive.thriftServer.allowIneffectiveDoAs")
      .doc("With hive.server2.enable.doAs=true the Spark Thrift Server impersonates the " +
        "connecting user on the driver, but executor-side data access still runs as the " +
        "server's own service identity (SPARK-5159), so storage-level permissions are " +
        "checked against the privileged service principal instead of the impersonated " +
        "user. Because that can silently grant users access to data they could not read " +
        "with their own credentials, the server warns at startup when " +
        "hive.server2.enable.doAs=true and hive.server2.authentication verifies user " +
        "identities (any recognized type other than NONE/NOSASL), unless this option is " +
        "set to true to acknowledge the limitation. Spark 5.0 is expected to refuse to " +
        "start on that configuration unless this option is set.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  private[spark] val SPARK_SESSION_EXTENSIONS_DEFAULT_LIST =
    buildStaticConf("spark.sql.extensions.defaultList")
      .doc("A comma-separated list of classes that implement " +
        "Function1[SparkSessionExtensions, Unit] used to configure Spark Session extensions. The " +
        "classes must have a no-args constructor. These extensions are applied ahead of the ones " +
        "specified in spark.sql.extensions. When the same extension appears in both configs, " +
        "every occurrence of it here is dropped with a warning; repeats within a single config " +
        "are still applied as many times as listed.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .stringConf
      .toSequence
      .createOptional

  val SPARK_SESSION_EXTENSIONS = buildStaticConf("spark.sql.extensions")
    .doc("A comma-separated list of classes that implement " +
      "Function1[SparkSessionExtensions, Unit] used to configure Spark Session extensions. The " +
      "classes must have a no-args constructor. If multiple extensions are specified, they are " +
      "applied in the specified order. For the case of rules and planner strategies, they are " +
      "applied in the specified order. For the case of parsers, the last parser is used and each " +
      "parser can delegate to its predecessor. For the case of function name conflicts, the last " +
      "registered function name is used. Extensions listed in " +
      "spark.sql.extensions.defaultList are applied ahead of this list; when an extension is " +
      "listed in both configs, it is applied only at its positions in this list. Note that " +
      "spark.conf.get(\"spark.sql.extensions\") / SET spark.sql.extensions shows only the value " +
      "of this key, not the combined list.")
    .version("2.2.0")
    .stringConf
    .toSequence
    .createOptional

  val LOAD_SESSION_EXTENSIONS_FROM_CLASSPATH =
    buildStaticConf("spark.sql.extensions.test.loadFromCp")
      .doc("Flag that determines if we should load extensions from the classpath using the " +
        "SparkSessionExtensionsProvider mechanism. This is a test only flag.")
      .booleanConf
      .createWithDefault(true)

  val SPARK_CACHE_SERIALIZER = buildStaticConf("spark.sql.cache.serializer")
    .doc("The name of a class that implements " +
      "org.apache.spark.sql.columnar.CachedBatchSerializer. It will be used to " +
      "translate SQL data into a format that can more efficiently be cached. The underlying " +
      "API is subject to change so use with caution. Multiple classes cannot be specified. " +
      "The class must have a no-arg constructor. Available implementations include: " +
      "org.apache.spark.sql.execution.columnar.DefaultCachedBatchSerializer (default) and " +
      "org.apache.spark.sql.execution.columnar.ArrowCachedBatchSerializer (Arrow format with " +
      "zero-copy columnar reads and better Arrow ecosystem interoperability).")
    .version("3.1.0")
    .stringConf
    .createWithDefault("org.apache.spark.sql.execution.columnar.DefaultCachedBatchSerializer")

  val QUERY_EXECUTION_LISTENERS = buildStaticConf("spark.sql.queryExecutionListeners")
    .doc("List of class names implementing QueryExecutionListener that will be automatically " +
      "added to newly created sessions. The classes should have either a no-arg constructor, " +
      "or a constructor that expects a SparkConf argument.")
    .version("2.3.0")
    .stringConf
    .toSequence
    .createOptional

  val STREAMING_QUERY_LISTENERS = buildStaticConf("spark.sql.streaming.streamingQueryListeners")
    .doc("List of class names implementing StreamingQueryListener that will be automatically " +
      "added to newly created sessions. The classes should have either a no-arg constructor, " +
      "or a constructor that expects a SparkConf argument.")
    .version("2.4.0")
    .stringConf
    .toSequence
    .createOptional

  val UI_RETAINED_EXECUTIONS =
    buildConfFromConfigFile[Int]("spark.sql.ui.retainedExecutions")

  val SHUFFLE_EXCHANGE_MAX_THREAD_THRESHOLD =
    buildStaticConf("spark.sql.shuffleExchange.maxThreadThreshold")
      .internal()
      .doc("The maximum degree of parallelism for doing preparation of shuffle exchange, " +
        "which includes subquery execution, file listing, etc.")
      .version("4.0.0")
      .intConf
      .checkValue(thres => thres > 0 && thres <= 1024, "The threshold must be in (0,1024].")
      .createWithDefault(1024)

  val BROADCAST_EXCHANGE_MAX_THREAD_THRESHOLD =
    buildStaticConf("spark.sql.broadcastExchange.maxThreadThreshold")
      .internal()
      .doc("The maximum degree of parallelism to fetch and broadcast the table. " +
        "If we encounter memory issue like frequently full GC or OOM when broadcast table " +
        "we can decrease this number in order to reduce memory usage. " +
        "Notice the number should be carefully chosen since decreasing parallelism might " +
        "cause longer waiting for other broadcasting. Also, increasing parallelism may " +
        "cause memory problem.")
      .version("3.0.0")
      .intConf
      .checkValue(thres => thres > 0 && thres <= 128, "The threshold must be in (0,128].")
      .createWithDefault(128)

  val SUBQUERY_MAX_THREAD_THRESHOLD =
    buildStaticConf("spark.sql.subquery.maxThreadThreshold")
      .internal()
      .doc("The maximum degree of parallelism to execute the subquery.")
      .version("2.4.6")
      .intConf
      .checkValue(thres => thres > 0 && thres <= 128, "The threshold must be in (0,128].")
      .createWithDefault(16)

  val RESULT_QUERY_STAGE_MAX_THREAD_THRESHOLD =
    buildStaticConf("spark.sql.resultQueryStage.maxThreadThreshold")
      .internal()
      .doc("The maximum degree of parallelism to execute ResultQueryStageExec in AQE")
      .version("4.0.0")
      .intConf
      .checkValue(thres => thres > 0 && thres <= 1024, "The threshold must be in (0,1024].")
      .createWithDefault(1024)

  val CTE_MATERIALIZATION_MAX_THREAD_THRESHOLD =
    buildStaticConf("spark.sql.cteReuse.maxThreadThreshold")
      .internal()
      .doc("The size of the AdaptiveSparkPlanExec thread pool used for CTE materialization " +
        "and reuse. This pool is isolated from the main QueryStageCreator thread pool. A " +
        "relatively large default size of 1024 is chosen to minimize the risk of deadlocks " +
        "caused by deeply nested CTEs exhausting the available threads.")
      .version("4.5.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .intConf
      .checkValue(thres => thres > 0 && thres <= 1024, "The threshold must be in (0,1024].")
      .createWithDefault(1024)

  val SQL_EVENT_TRUNCATE_LENGTH = buildStaticConf("spark.sql.event.truncate.length")
    .doc("Threshold of SQL length beyond which it will be truncated before adding to " +
      "event. Defaults to no truncation. If set to 0, callsite will be logged instead.")
    .version("3.0.0")
    .intConf
    .checkValue(_ >= 0, "Must be set greater or equal to zero")
    .createWithDefault(Int.MaxValue)

  val SQL_LEGACY_SESSION_INIT_WITH_DEFAULTS =
    buildStaticConf("spark.sql.legacy.sessionInitWithConfigDefaults")
      .internal()
      .doc("Flag to revert to legacy behavior where a cloned SparkSession receives SparkConf " +
        "defaults, dropping any overrides in its parent SparkSession.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(false)

  val DEFAULT_URL_STREAM_HANDLER_FACTORY_ENABLED =
    buildStaticConf("spark.sql.defaultUrlStreamHandlerFactory.enabled")
      .internal()
      .doc(
        "When true, register Hadoop's FsUrlStreamHandlerFactory to support " +
        "ADD JAR against HDFS locations. " +
        "It should be disabled when a different stream protocol handler should be registered " +
        "to support a particular protocol type, or if Hadoop's FsUrlStreamHandlerFactory " +
        "conflicts with other protocol types such as `http` or `https`. See also SPARK-25694 " +
        "and HADOOP-14598.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(true)

  val STREAMING_UI_ENABLED =
    buildStaticConf("spark.sql.streaming.ui.enabled")
      .doc("Whether to run the Structured Streaming Web UI for the Spark application when the " +
        "Spark Web UI is enabled.")
      .version("3.0.0")
      .booleanConf
      .createWithDefault(true)

  val STREAMING_UI_RETAINED_PROGRESS_UPDATES =
    buildStaticConf("spark.sql.streaming.ui.retainedProgressUpdates")
      .doc("The number of progress updates to retain for a streaming query for Structured " +
        "Streaming UI.")
      .version("3.0.0")
      .intConf
      .createWithDefault(100)

  val STREAMING_UI_RETAINED_QUERIES =
    buildStaticConf("spark.sql.streaming.ui.retainedQueries")
      .doc("The number of inactive queries to retain for Structured Streaming UI.")
      .version("3.0.0")
      .intConf
      .createWithDefault(100)

  val METADATA_CACHE_TTL_SECONDS = buildStaticConf("spark.sql.metadataCacheTTLSeconds")
    .doc("Time-to-live (TTL) value for the metadata caches: partition file metadata cache and " +
      "session catalog cache. This configuration only has an effect when this value having " +
      "a positive value (> 0). It also requires setting " +
      s"'${StaticSQLConf.CATALOG_IMPLEMENTATION.key}' to `hive`, setting " +
      s"'${SQLConf.HIVE_FILESOURCE_PARTITION_FILE_CACHE_SIZE.key}' > 0 and setting " +
      s"'${SQLConf.HIVE_MANAGE_FILESOURCE_PARTITIONS.key}' to `true` " +
      "to be applied to the partition file metadata cache.")
    .version("3.1.0")
    .timeConf(TimeUnit.SECONDS)
    .createWithDefault(-1)

  val ENABLED_STREAMING_UI_CUSTOM_METRIC_LIST =
    buildStaticConf("spark.sql.streaming.ui.enabledCustomMetricList")
      .internal()
      .doc("Configures a list of custom metrics on Structured Streaming UI, which are enabled. " +
        "The list contains the name of the custom metrics separated by comma. In aggregation " +
        "only sum used. The list of supported custom metrics is state store provider specific " +
        "and it can be found out for example from query progress log entry.")
      .version("3.1.0")
      .stringConf
      .toSequence
      .createWithDefault(Nil)

  val DISABLED_JDBC_CONN_PROVIDER_LIST =
    buildStaticConf("spark.sql.sources.disabledJdbcConnProviderList")
      .doc("Configures a list of JDBC connection providers, which are disabled. " +
        "The list contains the name of the JDBC connection providers separated by comma.")
      .version("3.1.0")
      .stringConf
      .createWithDefault("")

  val DATA_FRAME_DEBUGGING_ENABLED =
    buildStaticConf("spark.python.sql.dataFrameDebugging.enabled")
    .internal()
    .doc(
      "Enable the DataFrame debugging. This feature is enabled by default, but has a " +
        "non-trivial performance overhead because of the stack trace collection.")
    .version("4.0.0")
    .booleanConf
    .createWithDefault(true)

  val ARTIFACT_COPY_FROM_LOCAL_TO_FS_ALLOW_DEST_LOCAL =
    buildStaticConf("spark.sql.artifact.copyFromLocalToFs.allowDestLocal")
      .internal()
      .doc("Allow the `copyFromLocalToFs` destination to be a local file system path on the " +
        "driver node. This lets the caller overwrite arbitrary files on the driver node, so it " +
        "should only be enabled for testing purposes. This is a static conf: it can only be set " +
        "when starting the driver, and not from a session.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val UNIFIED_UDF_EXECUTION_ENABLED =
    buildStaticConf("spark.sql.execution.udf.unified.execution.enabled")
      .doc("When true, enable planning through the language-agnostic external UDF worker " +
        "framework. Execution requires a supported external UDF physical operator. When false, " +
        "external UDF expressions are rejected. This config must be set before the SparkSession " +
        "is created. Experimental.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val REFLECT_ALLOW_LIST = buildStaticConf("spark.sql.reflect.allowList")
    .doc("A comma-separated allow list of regular expressions matched against the canonical " +
      "static method name (in the form `class.method`, e.g. `java.util.UUID.randomUUID`) " +
      "that the `reflect` and `java_method` SQL functions are allowed to invoke. A method is " +
      "allowed when its `class.method` name fully matches at least one of the patterns. " +
      "When the list is empty (the default), all such invocations are allowed.")
    .version("4.3.0")
    .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
    .stringConf
    .toSequence
    .checkValue(
      _.forall(pattern => Try(pattern.r).isSuccess),
      "Every entry must be a valid regular expression.")
    .createWithDefault(Nil)

  val RESTRICTED_MODE_ENABLED = buildStaticConf("spark.sql.restrictedMode.enabled")
    .internal()
    .doc("When true, SQL features that load or execute externally provided code or scripts from " +
      "the query itself are disabled: the reflect, java_method and try_reflect functions and the " +
      "TRANSFORM ... USING clause are rejected during analysis. This is an opt-in profile for " +
      "deployments that want a more constrained SQL surface. As a static configuration it can " +
      "only be set when starting the driver, and not from a session, so that a session cannot " +
      "turn it off for itself. The default of false preserves the previous behavior.")
    .version("4.3.0")
    .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
    .booleanConf
    .createWithDefault(false)

  val AVRO_SCHEMA_URL_ALLOWED_SCHEMES =
    buildStaticConf("spark.sql.avro.schemaUrlAllowedSchemes")
      .internal()
      .doc("A comma-separated allowlist of URI schemes permitted for the 'avroSchemaUrl' Avro " +
        "option. Empty by default, which permits any scheme and preserves the previous behavior; " +
        "when non-empty, an avroSchemaUrl whose scheme is not listed is rejected before it is " +
        "opened. As a static configuration it can only be set when starting the driver, and not " +
        "from a session. It restricts the scheme an avroSchemaUrl may name; it does not restrict " +
        "which file system serves that scheme. That is decided by fs.<scheme>.impl, which a " +
        "session can still set.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .stringConf
      .toSequence
      .createWithDefault(Nil)

  // Bounds on the environment a session may install in its Python workers through the reserved
  // `spark.pythonWorkerEnv.` prefix. Static, so a session cannot raise its own limits. Their keys
  // are deliberately not under that prefix: every SparkConf entry is copied into a new session's
  // SQLConf, so a limit named under it would be read back as an environment variable. The binding
  // policy is NOT_APPLICABLE because a static limit cannot differ between the session that created
  // a view and one that calls it.
  val PYTHON_WORKER_ENV_MAX_VARIABLES =
    buildStaticConf("spark.sql.pythonWorkerEnv.maxVariables")
      .doc(
        "The maximum number of environment variables a session may set for its Python " +
          "workers, across all configurations under the reserved prefix. Zero accepts no " +
          "user-provided environment at all.")
      .version("4.4.0")
      .internal()
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .intConf
      .checkValue(_ >= 0, "The maximum number of variables must not be negative.")
      .createWithDefault(100)

  val PYTHON_WORKER_ENV_MAX_NAME_LENGTH =
    buildStaticConf("spark.sql.pythonWorkerEnv.maxNameLength")
      .doc("The maximum length, in characters, of an environment variable name a session may " +
        "set for its Python workers. Zero accepts no user-provided environment at all.")
      .version("4.4.0")
      .internal()
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .intConf
      .checkValue(_ >= 0, "The maximum name length must not be negative.")
      .createWithDefault(512)

  val PYTHON_WORKER_ENV_MAX_TOTAL_SIZE_BYTES =
    buildStaticConf("spark.sql.pythonWorkerEnv.maxTotalSizeBytes")
      .doc(
        "The maximum total size of the environment a session may set for its Python workers, " +
          "measured as the sum of the UTF-8 lengths of every variable name and value.")
      .version("4.4.0")
      .internal()
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .bytesConf(ByteUnit.BYTE)
      .checkValue(_ >= 0, "The maximum total size must not be negative.")
      .createWithDefault(128 * 1024) // 128 KiB

  val NATIVE_DATA_SOURCE_ENABLED =
    buildStaticConf("spark.sql.dataSource.native.enabled")
      .doc("When true, Spark finds and loads native data sources: data sources implemented in " +
        "native code such as Rust or C++. The library of a data source, such as my_source, is " +
        "found when it is installed in the native library path as spark_datasource_my_source, " +
        "for example libspark_datasource_my_source.so in /usr/local/lib on Linux. The native " +
        "library path consists of the directories of java.library.path, and the lib directory " +
        "of each installation prefix in PATH. Libraries can also be distributed in native data " +
        "source packages (.sparkpkg files), added with spark.addArtifact or under " +
        "spark.sql.dataSource.native.paths. Loading a native data source runs its native code " +
        "in the driver and executor processes. When false, spark.addArtifact adds a .sparkpkg " +
        "file as a file of the session, without checking it as a package.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val KAFKA_DISALLOWED_OPTIONS =
    buildStaticConf("spark.sql.kafka.disallowedOptions")
      .internal()
      .doc("A comma-separated list of Kafka client option names (without the 'kafka.' prefix) " +
        "that are not allowed to be set through Kafka source/sink options. Empty by default, " +
        "which allows all options and preserves the previous behavior; when non-empty, setting a " +
        "listed option raises an error. This is a static configuration fixed when the " +
        "SparkSession is created and cannot be changed at runtime, so it acts as an operator " +
        "boundary that a session cannot turn off.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .stringConf
      .toSequence
      .checkValue(_.forall(!_.toLowerCase(Locale.ROOT).startsWith("kafka.")),
        "Kafka option names must be listed without the 'kafka.' prefix.")
      .createWithDefault(Nil)
}
