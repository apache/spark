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
package org.apache.spark.sql.connect.config

import java.util.Locale
import java.util.concurrent.TimeUnit

import org.apache.spark.SparkEnv
import org.apache.spark.internal.config.ConfigBindingPolicy
import org.apache.spark.network.util.ByteUnit
import org.apache.spark.sql.connect.common.config.ConnectCommon
import org.apache.spark.sql.internal.SQLConf.buildConf

object Connect {
  import org.apache.spark.sql.internal.SQLConf.buildStaticConf

  val CONNECT_GRPC_BINDING_ADDRESS =
    buildStaticConf("spark.connect.grpc.binding.address")
      .doc("The address for Spark Connect server to bind.")
      .version("4.0.0")
      .stringConf
      .createOptional

  val CONNECT_GRPC_BINDING_PORT =
    buildStaticConf("spark.connect.grpc.binding.port")
      .doc("The port for Spark Connect server to bind.")
      .version("3.4.0")
      .intConf
      .createWithDefault(ConnectCommon.CONNECT_GRPC_BINDING_PORT)

  val CONNECT_GRPC_PORT_MAX_RETRIES =
    buildStaticConf("spark.connect.grpc.port.maxRetries")
      .doc("The max port retry attempts for the gRPC server binding." +
        "By default, it's set to 0, and the server will fail fast in case of port conflicts.")
      .version("4.0.0")
      .intConf
      .createWithDefault(ConnectCommon.CONNECT_GRPC_PORT_MAX_RETRIES)

  val CONNECT_GRPC_INTERCEPTOR_CLASSES =
    buildStaticConf("spark.connect.grpc.interceptor.classes")
      .doc(
        "Comma separated list of class names that must " +
          "implement the io.grpc.ServerInterceptor interface. When authentication is enabled " +
          "these interceptors run after it, so they only see calls that have already been " +
          "authenticated and cannot supply the Authorization header themselves.")
      .version("3.4.0")
      .stringConf
      .createOptional

  val CONNECT_GRPC_ARROW_MAX_BATCH_SIZE =
    buildStaticConf("spark.connect.grpc.arrow.maxBatchSize")
      .doc(
        "When using Apache Arrow, limit the maximum size of one arrow batch, in bytes unless " +
          "otherwise specified, that can be sent from server side to client side. Currently, we " +
          "conservatively use 70% of it because the size is not accurate but estimated.")
      .version("3.4.0")
      .bytesConf(ByteUnit.BYTE)
      .createWithDefault(ConnectCommon.CONNECT_GRPC_MAX_MESSAGE_SIZE)

  val CONNECT_GRPC_MAX_INBOUND_MESSAGE_SIZE =
    buildStaticConf("spark.connect.grpc.maxInboundMessageSize")
      .doc("Sets the maximum inbound message in bytes size for the gRPC requests." +
        "Requests with a larger payload will fail.")
      .version("3.4.0")
      .bytesConf(ByteUnit.BYTE)
      .createWithDefault(ConnectCommon.CONNECT_GRPC_MAX_MESSAGE_SIZE)

  val CONNECT_GRPC_MARSHALLER_RECURSION_LIMIT =
    buildStaticConf("spark.connect.grpc.marshallerRecursionLimit")
      .internal()
      .doc("""
          |Sets the recursion limit to grpc protobuf messages.
          |""".stripMargin)
      .version("3.5.0")
      .intConf
      .createWithDefault(ConnectCommon.CONNECT_GRPC_MARSHALLER_RECURSION_LIMIT)

  val CONNECT_GRPC_KEEPALIVE_ENABLED =
    buildStaticConf("spark.connect.grpc.keepAlive.enabled")
      .doc(
        "Whether the server sends gRPC/HTTP2 keepalive PINGs to detect and terminate " +
          "silently-dead client connections (see spark.connect.grpc.keepAlive.time / " +
          ".timeout). Enabled by default; can be turned off as an escape hatch, e.g. if it " +
          "interacts badly with a particular network path, or a server environment is prone " +
          "to stalls (long GC pauses, etc.) long enough to trip false-positive disconnects. " +
          "This only controls the server's own dead-client detection; the server's tolerance " +
          "of client-initiated keepalive PINGs is " +
          "independent and always in effect, so that a default-on client is never rejected " +
          "with too_many_pings regardless of this setting.")
      .version("4.3.0")
      .booleanConf
      .createWithDefault(ConnectCommon.CONNECT_GRPC_KEEPALIVE_ENABLED)

  val CONNECT_GRPC_KEEPALIVE_TIME =
    buildStaticConf("spark.connect.grpc.keepAlive.time")
      .doc(
        "Sets the time the server waits for the connection to be idle before sending a " +
          "gRPC/HTTP2 keepalive PING, to detect and terminate a silently-dead connection " +
          "(e.g. after a NAT gateway or load balancer drops an idle connection mapping " +
          "without closing the socket). The server separately tolerates client-sent keepalive " +
          "PINGs no more often than every 10s regardless of this setting. Combined with " +
          "spark.connect.grpc.keepAlive.timeout, this bounds how long a connection can be idle " +
          "before either side may declare it dead; a stall on either end (e.g. a long JVM GC " +
          "pause) longer than that combined window can cause an otherwise-healthy connection " +
          "to be dropped, so raise both values in environments prone to long GC pauses or " +
          "other event-loop stalls.")
      .version("4.3.0")
      .timeConf(TimeUnit.SECONDS)
      .createWithDefault(ConnectCommon.CONNECT_GRPC_KEEPALIVE_TIME_SECONDS)

  val CONNECT_GRPC_KEEPALIVE_TIMEOUT =
    buildStaticConf("spark.connect.grpc.keepAlive.timeout")
      .doc(
        "Sets how long the server waits for a keepalive PING ack before considering the " +
          "connection dead. See spark.connect.grpc.keepAlive.time for the combined-window " +
          "caveat about long GC pauses or other stalls.")
      .version("4.3.0")
      .timeConf(TimeUnit.SECONDS)
      .createWithDefault(ConnectCommon.CONNECT_GRPC_KEEPALIVE_TIMEOUT_SECONDS)

  val CONNECT_SESSION_MANAGER_DEFAULT_SESSION_TIMEOUT =
    buildStaticConf("spark.connect.session.manager.defaultSessionTimeout")
      .internal()
      .doc("Timeout after which sessions without any new incoming RPC will be removed. " +
        "Setting it to -1 indicates that sessions should be kept forever.")
      .version("4.0.0")
      .timeConf(TimeUnit.MILLISECONDS)
      .createWithDefaultString("60m")

  val CONNECT_SESSION_MANAGER_CLOSED_SESSIONS_TOMBSTONES_SIZE =
    buildStaticConf("spark.connect.session.manager.closedSessionsTombstonesSize")
      .internal()
      .doc(
        "Maximum size of the cache of sessions after which sessions that did not receive any " +
          "requests will be removed.")
      .version("4.0.0")
      .intConf
      .checkValue(_ >= 0, "The closed sessions tombstones size must be non-negative.")
      .createWithDefaultString("1000")

  val CONNECT_SESSION_ALLOW_RECONNECT_AFTER_CLOSE =
    buildConf("spark.connect.session.allowReconnectAfterClose")
      .doc(
        "When true, the session id can be reused after this session is closed, for example " +
          "on inactivity expiry. The id stays reserved, and requests fail with " +
          "INVALID_HANDLE.SESSION_CLOSED, until the close finishes. After that, a client that " +
          "used the closed session gets INVALID_HANDLE.SESSION_CHANGED if it sends its " +
          "observed server-side session id, as the built-in Python and Scala clients do. " +
          "Such a client must create a new SparkSession with the same session id. A client " +
          "that does not send it silently gets a new session. The new session is empty: " +
          "server-side state such as registered UDFs, temporary views, temporary functions " +
          "and the current catalog is gone and must be rebuilt, for example by rerunning " +
          "notebook paragraphs. The new session starts with default configurations, so it " +
          "must set this configuration again to keep this behavior. Do not stop or release " +
          "the old SparkSession once another client may have created a new session with the " +
          "same session id, because releasing a session does not check the server-side " +
          "session id and would close the new session. Only set this when the client can " +
          "rebuild its session state. This is a session configuration, set by the client " +
          "on its session.")
      .version("4.4.0")
      .booleanConf
      .createWithDefault(false)

  val CONNECT_SESSION_MANAGER_MAINTENANCE_INTERVAL =
    buildStaticConf("spark.connect.session.manager.maintenanceInterval")
      .internal()
      .doc("Interval at which session manager will search for expired sessions to remove.")
      .version("4.0.0")
      .timeConf(TimeUnit.MILLISECONDS)
      .createWithDefaultString("30s")

  val CONNECT_EXECUTE_MANAGER_DETACHED_TIMEOUT =
    buildStaticConf("spark.connect.execute.manager.detachedTimeout")
      .internal()
      .doc("Timeout after which executions without an attached RPC will be removed.")
      .version("3.5.0")
      .timeConf(TimeUnit.MILLISECONDS)
      .createWithDefaultString("5m")

  val CONNECT_EXECUTE_MANAGER_MAINTENANCE_INTERVAL =
    buildStaticConf("spark.connect.execute.manager.maintenanceInterval")
      .internal()
      .doc("Interval at which execution manager will search for abandoned executions to remove.")
      .version("3.5.0")
      .timeConf(TimeUnit.MILLISECONDS)
      .createWithDefaultString("30s")

  val CONNECT_EXECUTE_MANAGER_ABANDONED_TOMBSTONES_SIZE =
    buildStaticConf("spark.connect.execute.manager.abandonedTombstonesSize")
      .internal()
      .doc("Maximum size of the cache of abandoned executions.")
      .version("3.5.0")
      .intConf
      .checkValue(_ >= 0, "The abandoned tombstones size must be non-negative.")
      .createWithDefaultString("10000")

  val CONNECT_EXECUTE_REATTACHABLE_ENABLED =
    buildStaticConf("spark.connect.execute.reattachable.enabled")
      .internal()
      .doc("Enables reattachable execution on the server. If disabled and a client requests it, " +
        "non-reattachable execution will follow and should run until query completion. This will " +
        "work, unless there is a GRPC stream error, in which case the client will discover that " +
        "execution is not reattachable when trying to reattach fails.")
      .version("3.5.0")
      .booleanConf
      .createWithDefault(true)

  val CONNECT_EXECUTE_REATTACHABLE_SENDER_MAX_STREAM_DURATION =
    buildStaticConf("spark.connect.execute.reattachable.senderMaxStreamDuration")
      .internal()
      .doc("For reattachable execution, after this amount of time the response stream will be " +
        "automatically completed and client needs to send a new ReattachExecute RPC to continue. " +
        "Set to 0 for unlimited.")
      .version("3.5.0")
      .timeConf(TimeUnit.MILLISECONDS)
      .createWithDefaultString("2m")

  val CONNECT_EXECUTE_REATTACHABLE_SENDER_MAX_STREAM_SIZE =
    buildStaticConf("spark.connect.execute.reattachable.senderMaxStreamSize")
      .internal()
      .doc(
        "For reattachable execution, after total responses size exceeds this value, the " +
          "response stream will be automatically completed and client needs to send a new " +
          "ReattachExecute RPC to continue. Set to 0 for unlimited.")
      .version("3.5.0")
      .bytesConf(ByteUnit.BYTE)
      .createWithDefaultString("1g")

  val CONNECT_EXECUTE_REATTACHABLE_OBSERVER_RETRY_BUFFER_SIZE =
    buildStaticConf("spark.connect.execute.reattachable.observerRetryBufferSize")
      .internal()
      .doc(
        "For reattachable execution, the total size of responses that were already sent to be " +
          "kept in the buffer in case of connection error and client needing to retry. " +
          "Set 0 to don't buffer anything (even last sent response)." +
          "With any value greater than 0, the last sent response will always be buffered.")
      .version("3.5.0")
      .bytesConf(ByteUnit.BYTE)
      .createWithDefaultString("10m")

  val CONNECT_EXTENSIONS_RELATION_CLASSES =
    buildStaticConf("spark.connect.extensions.relation.classes")
      .doc("""
          |Comma separated list of classes that implement the trait
          |org.apache.spark.sql.connect.plugin.RelationPlugin to support custom
          |Relation types in proto.
          |""".stripMargin)
      .version("3.4.0")
      .stringConf
      .toSequence
      .createWithDefault(Nil)

  val CONNECT_EXTENSIONS_EXPRESSION_CLASSES =
    buildStaticConf("spark.connect.extensions.expression.classes")
      .doc("""
          |Comma separated list of classes that implement the trait
          |org.apache.spark.sql.connect.plugin.ExpressionPlugin to support custom
          |Expression types in proto.
          |""".stripMargin)
      .version("3.4.0")
      .stringConf
      .toSequence
      .createWithDefault(Nil)

  val CONNECT_EXTENSIONS_COMMAND_CLASSES =
    buildStaticConf("spark.connect.extensions.command.classes")
      .doc("""
             |Comma separated list of classes that implement the trait
             |org.apache.spark.sql.connect.plugin.CommandPlugin to support custom
             |Command types in proto.
             |""".stripMargin)
      .version("3.4.0")
      .stringConf
      .toSequence
      .createWithDefault(Nil)

  val CONNECT_EXTENSIONS_GET_STATUS_CLASSES =
    buildStaticConf("spark.connect.extensions.getStatus.classes")
      .doc("""
             |Comma separated list of classes that implement the trait
             |org.apache.spark.sql.connect.plugin.GetStatusPlugin to support custom
             |GetStatus extensions in proto.
             |""".stripMargin)
      .version("4.1.0")
      .stringConf
      .toSequence
      .createWithDefault(Nil)

  val CONNECT_ML_BACKEND_CLASSES =
    buildConf("spark.connect.ml.backend.classes")
      .doc("""
             |Comma separated list of classes that implement the trait
             |org.apache.spark.sql.connect.plugin.MLBackendPlugin to replace the
             |specified Spark ML operators with a backend-specific implementation.
             |""".stripMargin)
      .version("4.0.0")
      .stringConf
      .toSequence
      .createWithDefault(Nil)

  val CONNECT_JVM_STACK_TRACE_MAX_SIZE =
    buildStaticConf("spark.connect.jvmStacktrace.maxSize")
      .doc("""
          |Sets the maximum stack trace size to display when
          |`spark.sql.pyspark.jvmStacktrace.enabled` is true.
          |""".stripMargin)
      .version("3.5.0")
      .intConf
      .createWithDefault(1024)

  val CONNECT_UI_STATEMENT_LIMIT =
    buildStaticConf("spark.sql.connect.ui.retainedStatements")
      .doc("The number of statements kept in the Spark Connect UI history.")
      .version("3.5.0")
      .intConf
      .createWithDefault(200)

  val CONNECT_UI_SESSION_LIMIT = buildStaticConf("spark.sql.connect.ui.retainedSessions")
    .doc("The number of client sessions kept in the Spark Connect UI history.")
    .version("3.5.0")
    .intConf
    .createWithDefault(200)

  val CONNECT_ENRICH_ERROR_ENABLED =
    buildConf("spark.sql.connect.enrichError.enabled")
      .doc("""
          |When true, it enriches errors with full exception messages and optionally server-side
          |stacktrace on the client side via an additional RPC.
          |""".stripMargin)
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val CONNECT_SERVER_STACKTRACE_ENABLED =
    buildConf("spark.sql.connect.serverStacktrace.enabled")
      .doc("When true, it sets the server-side stacktrace in the user-facing Spark exception.")
      .version("4.0.0")
      .booleanConf
      .createWithDefault(true)

  val CONNECT_GRPC_MAX_METADATA_SIZE =
    buildStaticConf("spark.connect.grpc.maxMetadataSize")
      .doc(
        "Sets the maximum size of metadata fields. For instance, it restricts metadata fields " +
          "in `ErrorInfo`.")
      .version("4.0.0")
      .bytesConf(ByteUnit.BYTE)
      .createWithDefault(1024)

  val CONNECT_PROGRESS_REPORT_INTERVAL =
    buildConf("spark.connect.progress.reportInterval")
      .doc("The interval at which the progress of a query is reported to the client." +
        " If the value is set to a negative value the progress reports will be disabled.")
      .version("4.0.0")
      .timeConf(TimeUnit.MILLISECONDS)
      .createWithDefaultString("2s")

  val CONNECT_SERVER_SIDE_MAVEN_RESOLUTION_ENABLED =
    buildConf(ConnectCommon.CONNECT_SERVER_SIDE_MAVEN_RESOLUTION_ENABLED)
      .doc(
        "When true, the Spark Connect JVM client resolves eligible Maven dependencies on the " +
          "server when it advertises support. Dependencies that specify repositories are always " +
          "resolved on the client. When false, the JVM client resolves all Maven dependencies " +
          "locally. This is a client routing preference, not a server-side enforcement setting.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(false)

  val CONNECT_SESSION_PLAN_CACHE_SIZE =
    buildStaticConf("spark.connect.session.planCache.maxSize")
      .doc("Sets the maximum number of cached resolved logical plans in Spark Connect Session." +
        " If set to a value less or equal than zero will disable the plan cache.")
      .version("4.0.0")
      .internal()
      .intConf
      .createWithDefault(32)

  val CONNECT_SESSION_PLAN_CACHE_ENABLED =
    buildConf("spark.connect.session.planCache.enabled")
      .doc("When true, the cache of resolved logical plans is enabled if" +
        s" '${CONNECT_SESSION_PLAN_CACHE_SIZE.key}' is greater than zero." +
        s" When false, the cache is disabled even if '${CONNECT_SESSION_PLAN_CACHE_SIZE.key}' is" +
        " greater than zero. The caching is best-effort and not guaranteed.")
      .version("4.0.0")
      .internal()
      .booleanConf
      .createWithDefault(true)

  val CONNECT_ALWAYS_CACHE_DATA_SOURCE_READS_ENABLED =
    buildConf("spark.connect.session.planCache.alwaysCacheDataSourceReadsEnabled")
      .doc("When true, always cache the translation of Read.DataSource plans" +
        " in the plan cache. This massively improves the performance of queries that reuse the" +
        " same Read.DataSource within the same session, since these translations/analyses" +
        " are usually quite costly.")
      .version("4.1.0")
      .internal()
      .booleanConf
      .createWithDefault(true)

  val CONNECT_INACTIVE_OPERATIONS_CACHE_EXPIRATION_MINS =
    buildStaticConf("spark.connect.session.inactiveOperations.cacheExpiration")
      .doc(
        "Expiration time for inactive operation IDs cache in Spark Connect Session." +
          " Operations are cached after completion for a period of time to detect duplicates." +
          " The time should allow for network late arrivals, at least several minutes.")
      .version("4.1.0")
      .internal()
      .timeConf(TimeUnit.MINUTES)
      .checkValue(_ >= 0, "The expiration time must be non-negative.")
      .createWithDefault(30)

  val CONNECT_AUTHENTICATE_TOKEN =
    buildStaticConf("spark.connect.authenticate.token")
      .doc("A pre-shared token that will be used to authenticate clients. This secret must be" +
        " passed as a bearer token by for clients to connect.")
      .version("4.0.0")
      .internal()
      .stringConf
      .createOptional

  val CONNECT_AUTHENTICATE_TOKEN_ENV = "SPARK_CONNECT_AUTHENTICATE_TOKEN"

  def getAuthenticateToken: Option[String] = {
    SparkEnv.get.conf.get(CONNECT_AUTHENTICATE_TOKEN).orElse {
      Option(System.getenv.get(CONNECT_AUTHENTICATE_TOKEN_ENV))
    }
  }

  val CONNECT_SESSION_CONNECT_ML_CACHE_MEMORY_CONTROL_ENABLED =
    buildConf("spark.connect.session.connectML.mlCache.memoryControl.enabled")
      .doc("Enables ML cache memory control, it includes offloading model to disk, " +
        "limiting model size, and limiting per-session ML cache size.")
      .version("4.1.0")
      .internal()
      .booleanConf
      .createWithDefault(true)

  val CONNECT_SESSION_CONNECT_ML_CACHE_MEMORY_CONTROL_MAX_IN_MEMORY_SIZE =
    buildConf("spark.connect.session.connectML.mlCache.memoryControl.maxInMemorySize")
      .doc(
        "Maximum in-memory size of the MLCache per session. The cache will offload the least " +
          "recently used models to Spark driver local disk if the size exceeds this limit. " +
          "The size is in bytes.")
      .version("4.1.0")
      .internal()
      .bytesConf(ByteUnit.BYTE)
      .checkValue(_ >= 0, "The max in-memory size must be non-negative.")
      // By default, 1/4 of total designated memory (the configured -Xmx).
      .createWithDefault(Runtime.getRuntime.maxMemory() / 4)

  val CONNECT_SESSION_CONNECT_ML_CACHE_MEMORY_CONTROL_OFFLOADING_TIMEOUT =
    buildConf("spark.connect.session.connectML.mlCache.memoryControl.offloadingTimeout")
      .doc(
        "Timeout of model offloading in MLCache. Models will be offloaded to Spark driver local " +
          "disk if they are not used for this amount of time. The timeout is in minutes.")
      .version("4.1.0")
      .internal()
      .timeConf(TimeUnit.MINUTES)
      .checkValue(_ >= 0, "The offloading timeout must be non-negative.")
      .createWithDefault(15)

  val CONNECT_SESSION_CONNECT_ML_CACHE_MEMORY_CONTROL_MAX_MODEL_SIZE =
    buildConf("spark.connect.session.connectML.mlCache.memoryControl.maxModelSize")
      .doc("Maximum size of a single SparkML model. The size is in bytes.")
      .version("4.1.0")
      .internal()
      .bytesConf(ByteUnit.BYTE)
      .createWithDefaultString("1g")

  val CONNECT_SESSION_CONNECT_ML_CACHE_MEMORY_CONTROL_MAX_STORAGE_SIZE =
    buildConf("spark.connect.session.connectML.mlCache.memoryControl.maxStorageSize")
      .doc("Maximum total size (including in-memory and offloaded data) of the ml cache. " +
        "The size is in bytes.")
      .version("4.1.0")
      .internal()
      .bytesConf(ByteUnit.BYTE)
      .createWithDefaultString("10g")

  val CONNECT_SESSION_RESULT_CHUNKING_MAX_CHUNK_SIZE =
    buildConf("spark.connect.session.resultChunking.maxChunkSize")
      .doc("The max size of a chunk in responses for a result batch. Result chunking is enabled" +
        " if this config is set to a value greater than 0 and if the client allows it in" +
        " ResultChunkingOptions. Otherwise, for example if set to -1, this feature is disabled." +
        " While spark.connect.grpc.arrow.maxBatchSize determines the max size of a result batch," +
        " maxChunkSize defines the max size of each individual chunk that is part of the batch" +
        " that will be sent in a response. This allows the server to send large rows to clients." +
        " The size is in bytes.")
      .version("4.1.0")
      .internal()
      .bytesConf(ByteUnit.BYTE)
      // 90% of the max message size by default to allow for some overhead.
      .createWithDefault((ConnectCommon.CONNECT_GRPC_MAX_MESSAGE_SIZE * 0.9).toInt)

  private[spark] val CONNECT_MAX_PLAN_SIZE =
    buildStaticConf("spark.connect.maxPlanSize")
      .doc(
        "The maximum size of a (decompressed) proto plan that can be executed in Spark " +
          "Connect. If the size of the plan exceeds this limit, an error will be thrown. " +
          "The size is in bytes.")
      .version("4.1.0")
      .internal()
      .bytesConf(ByteUnit.BYTE)
      .createWithDefault(512 * 1024 * 1024) // 512 MB

  val CONNECT_SESSION_PLAN_COMPRESSION_THRESHOLD =
    buildConf("spark.connect.session.planCompression.threshold")
      .doc("The threshold in bytes for the size of proto plan to be compressed. " +
        "If the size of proto plan is smaller than this threshold, it will not be compressed. " +
        "Set to -1 to disable plan compression.")
      .version("4.1.0")
      .internal()
      .intConf
      .createWithDefault(10 * 1024 * 1024) // 10 MB

  val CONNECT_PLAN_COMPRESSION_DEFAULT_ALGORITHM =
    buildConf("spark.connect.session.planCompression.defaultAlgorithm")
      .doc("The default algorithm of proto plan compression.")
      .version("4.1.0")
      .internal()
      .stringConf
      .transform(_.toUpperCase(Locale.ROOT))
      .checkValues(ConnectPlanCompressionAlgorithm.values.map(_.toString))
      .createWithDefault(ConnectPlanCompressionAlgorithm.ZSTD.toString)
}
