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

package org.apache.spark.internal.config

import java.util.Locale
import java.util.concurrent.TimeUnit

import org.apache.spark.network.util.ByteUnit

private[spark] object UI {

  val UI_SHOW_CONSOLE_PROGRESS = ConfigBuilder("spark.ui.showConsoleProgress")
    .doc("When true, show the progress bar in the console.")
    .version("1.2.1")
    .booleanConf
    .createWithDefault(false)

  val UI_CONSOLE_PROGRESS_UPDATE_INTERVAL =
    ConfigBuilder("spark.ui.consoleProgress.update.interval")
      .version("2.1.0")
      .timeConf(TimeUnit.MILLISECONDS)
      .createWithDefault(200)

  val UI_ENABLED = ConfigBuilder("spark.ui.enabled")
    .doc("Whether to run the web UI for the Spark application.")
    .version("1.1.1")
    .booleanConf
    .createWithDefault(true)

  val UI_PORT = ConfigBuilder("spark.ui.port")
    .doc("Port for your application's dashboard, which shows memory and workload data.")
    .version("0.7.0")
    .intConf
    .createWithDefault(4040)

  val UI_FILTERS = ConfigBuilder("spark.ui.filters")
    .doc("Comma separated list of filter class names to apply to the Spark Web UI.")
    .version("1.0.0")
    .stringConf
    .toSequence
    .createWithDefault(Nil)

  val UI_ALLOW_FRAMING_FROM = ConfigBuilder("spark.ui.allowFramingFrom")
    .version("1.6.0")
    .stringConf
    .createOptional

  val UI_REVERSE_PROXY = ConfigBuilder("spark.ui.reverseProxy")
    .doc("Enable running Spark Master as reverse proxy for worker and application UIs. " +
      "In this mode, Spark master will reverse proxy the worker and application UIs to enable " +
      "access without requiring direct access to their hosts. Use it with caution, as worker " +
      "and application UI will not be accessible directly, you will only be able to access them" +
      "through spark master/proxy public URL. This setting affects all the workers and " +
      "application UIs running in the cluster and must be set on all the workers, drivers " +
      " and masters.")
    .version("2.1.0")
    .booleanConf
    .createWithDefault(false)

  val UI_REVERSE_PROXY_URL = ConfigBuilder("spark.ui.reverseProxyUrl")
    .doc("This is the URL where your proxy is running. This URL is for proxy which is running " +
      "in front of Spark Master. This is useful when running proxy for authentication e.g. " +
      "OAuth proxy. Make sure this is a complete URL including scheme (http/https) and port to " +
      "reach your proxy. When spark.ui.reverseProxy.rewriteRedirect.enabled is true and " +
      "spark.ui.proxyRedirectUri is not set, the Spark Master points redirects from proxied " +
      "worker and application UIs to this URL, so front-end redirect rewriting should only " +
      "handle redirects that point at the Spark Master itself. When " +
      "spark.ui.reverseProxy.rewriteRedirect.enabled is false, proxied redirect Location " +
      "headers keep their host-rooted form and the front-end proxy must rewrite them.")
    .version("2.1.0")
    .stringConf
    .checkValue ({ s =>
      val words = s.split("/")
      !words.contains("proxy") && !words.contains("history") },
      "Cannot use the keyword 'proxy' or 'history' in reverse proxy URL. Spark UI relies on both " +
        "keywords for getting REST API endpoints from URIs.")
    .createOptional

  val UI_REVERSE_PROXY_REWRITE_REDIRECT_ENABLED =
    ConfigBuilder("spark.ui.reverseProxy.rewriteRedirect.enabled")
      .doc("Whether the Spark Master re-roots redirect Location headers from proxied worker " +
        "and application UIs under /proxy/ onto spark.ui.reverseProxyUrl when " +
        "spark.ui.reverseProxyUrl is set and spark.ui.proxyRedirectUri is not. When true, " +
        "front-end redirect rewriting should only handle redirects that point at the Spark " +
        "Master itself. When false, proxied redirect Location headers keep their host-rooted " +
        "form so that a front-end proxy that rewrites all redirects pointing at its public " +
        "host applies the prefix once.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val UI_KILL_ENABLED = ConfigBuilder("spark.ui.killEnabled")
    .doc("Allows jobs and stages to be killed from the web UI.")
    .version("1.0.0")
    .booleanConf
    .createWithDefault(true)

  val UI_HOLD_ENABLED = ConfigBuilder("spark.ui.holdEnabled")
    .doc("Allows the whole application to be held and resumed from the web UI. Holding " +
      "gracefully decommissions all executors and stops requesting new ones. Cached blocks " +
      "are not preserved and are recomputed after resuming. This takes effect only when " +
      "spark.decommission.enabled is true, the shuffle data is kept outside the executors " +
      "(through either spark.shuffle.service.enabled or a ShuffleDataIO with reliable " +
      "storage), and the cluster manager can hold executors: Standalone, YARN, and " +
      "Kubernetes with spark.kubernetes.allocation.pods.allocator=direct. On a Standalone " +
      "Master, this also gates the hold and resume actions of the Master REST API.")
    .version("4.4.0")
    .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
    .booleanConf
    .createWithDefault(true)

  val UI_ACTIONS_VIA_GET_ENABLED = ConfigBuilder("spark.ui.actionsViaGetEnabled")
    .doc("Whether the state-changing endpoints of the web UI (job/stage kill, application " +
      "hold and resume) accept HTTP GET requests in addition to POST. Unset, this " +
      "defaults to true when spark.master is yarn, because the YARN ResourceManager/AM " +
      "proxy does not forward POST requests (SPARK-6846), and to false everywhere else. " +
      "Either way the state-changing endpoints require the random per-UI CSRF token " +
      "embedded in the forms the UI renders, and reject prefetch requests " +
      "(Purpose/Sec-Purpose/X-Moz headers) and HEAD requests, so forged cross-site " +
      "requests and incidental fetches cannot trigger them; prefetch rejection " +
      "relies on the prefetcher identifying itself via those headers.")
    .version("4.3.0")
    .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
    .booleanConf
    .createOptional

  val UI_THREAD_DUMPS_ENABLED = ConfigBuilder("spark.ui.threadDumpsEnabled")
    .doc("Whether to show a link for executor thread dumps in Stages and Executor pages.")
    .version("1.2.0")
    .booleanConf
    .createWithDefault(true)

  val UI_FLAMEGRAPH_ENABLED = ConfigBuilder("spark.ui.threadDump.flamegraphEnabled")
    .doc("Whether to render the Flamegraph for executor thread dumps")
    .version("4.0.0")
    .booleanConf
    .createWithDefault(true)

  val UI_THREAD_DUMP_DOWNLOAD_IN_BROWSER_ENABLED =
    ConfigBuilder("spark.ui.threadDump.downloadInBrowser.enabled")
      .internal()
      .doc("Whether the Download button on the executor thread dump page builds the file in " +
        "the browser from the dump embedded in the page. When disabled, the button is a link " +
        "with the whole dump inlined into a data: URI, which browsers truncate at the first " +
        "'#' (a character that thread names contain). This is a kill switch to restore the " +
        "old link if building the file in the browser causes a regression.")
      .version("4.4.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val UI_HEAP_HISTOGRAM_ENABLED = ConfigBuilder("spark.ui.heapHistogramEnabled")
    .doc("Whether to show a link for executor heap histogram in Executor page.")
    .version("3.5.0")
    .booleanConf
    .createWithDefault(true)

  val UI_PROMETHEUS_ENABLED = ConfigBuilder("spark.ui.prometheus.enabled")
    .internal()
    .doc("Expose executor metrics at /metrics/executors/prometheus. " +
      "For master/worker/driver metrics, you need to configure `conf/metrics.properties`.")
    .version("3.0.0")
    .booleanConf
    .createWithDefault(true)

  val UI_X_XSS_PROTECTION = ConfigBuilder("spark.ui.xXssProtection")
    .doc("Value for HTTP X-XSS-Protection response header. The default is '0' which disables " +
      "the browser's XSS Auditor. The XSS Auditor has been removed from Chrome and Edge, " +
      "and was never implemented in Firefox. It can introduce side-channel vulnerabilities " +
      "in browsers that still support it (Safari). Use Content-Security-Policy instead.")
    .version("2.3.0")
    .stringConf
    .createWithDefaultString("0")

  val UI_X_CONTENT_TYPE_OPTIONS = ConfigBuilder("spark.ui.xContentTypeOptions.enabled")
    .doc("Set to 'true' for setting X-Content-Type-Options HTTP response header to 'nosniff'")
    .version("2.3.0")
    .booleanConf
    .createWithDefault(true)

  val UI_STRICT_TRANSPORT_SECURITY = ConfigBuilder("spark.ui.strictTransportSecurity")
    .doc("Value for HTTP Strict Transport Security Response Header")
    .version("2.3.0")
    .stringConf
    .createOptional

  val UI_CONTENT_SECURITY_POLICY_ENABLED =
    ConfigBuilder("spark.ui.contentSecurityPolicy.enabled")
      .doc("Whether to set the HTTP Content-Security-Policy (CSP) response header for the " +
        "Spark UI. When enabled, CSP restricts the sources from which the browser is allowed " +
        "to load resources, providing defense-in-depth against cross-site scripting (XSS).")
      .version("4.2.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val UI_CONTENT_SECURITY_POLICY_FRAME_ANCESTORS_ENABLED =
    ConfigBuilder("spark.ui.contentSecurityPolicy.frameAncestors.enabled")
      .doc("Whether to include the frame-ancestors directive in the CSP header " +
        "when spark.ui.contentSecurityPolicy.enabled is true. When enabled, the " +
        "frame-ancestors directive enforces the spark.ui.allowFramingFrom setting. " +
        "This setting is ignored when spark.ui.contentSecurityPolicy.enabled is false.")
      .version("4.3.0")
      .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
      .booleanConf
      .createWithDefault(true)

  val UI_REQUEST_HEADER_SIZE = ConfigBuilder("spark.ui.requestHeaderSize")
    .doc("Value for HTTP request header size in bytes.")
    .version("2.2.3")
    .bytesConf(ByteUnit.BYTE)
    .createWithDefaultString("8k")

  val UI_JETTY_SNI_HOST_CHECK = ConfigBuilder("spark.ui.jetty.sniHostCheckEnabled")
    .internal()
    .doc("Whether to enable Jetty's SNI host check on the Spark UI HTTPS connector. " +
      "Since SPARK-45522 (Jetty 10+), Spark has disabled SNI host check to preserve " +
      "backward compatibility with standalone deployments. Set to true to enforce " +
      "SNI host checking for stricter security.")
    .version("4.2.0")
    .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
    .booleanConf
    .createWithDefault(false)

  val UI_TIMELINE_ENABLED = ConfigBuilder("spark.ui.timelineEnabled")
    .doc("Whether to display event timeline data on UI pages.")
    .version("3.4.0")
    .booleanConf
    .createWithDefault(true)

  val UI_TIMELINE_TASKS_MAXIMUM = ConfigBuilder("spark.ui.timeline.tasks.maximum")
    .version("1.4.0")
    .intConf
    .createWithDefault(1000)

  val UI_TIMELINE_JOBS_MAXIMUM = ConfigBuilder("spark.ui.timeline.jobs.maximum")
    .version("3.2.0")
    .intConf
    .createWithDefault(500)

  val UI_TIMELINE_STAGES_MAXIMUM = ConfigBuilder("spark.ui.timeline.stages.maximum")
    .version("3.2.0")
    .intConf
    .createWithDefault(500)

  val UI_TIMELINE_EXECUTORS_MAXIMUM = ConfigBuilder("spark.ui.timeline.executors.maximum")
    .version("3.2.0")
    .intConf
    .createWithDefault(250)

  val ACLS_ENABLE = ConfigBuilder("spark.acls.enable")
    .version("1.1.0")
    .booleanConf
    .createWithDefault(false)

  val UI_VIEW_ACLS = ConfigBuilder("spark.ui.view.acls")
    .version("1.0.0")
    .stringConf
    .toSequence
    .createWithDefault(Nil)

  val UI_VIEW_ACLS_GROUPS = ConfigBuilder("spark.ui.view.acls.groups")
    .version("2.0.0")
    .stringConf
    .toSequence
    .createWithDefault(Nil)

  val ADMIN_ACLS = ConfigBuilder("spark.admin.acls")
    .version("1.1.0")
    .stringConf
    .toSequence
    .createWithDefault(Nil)

  val ADMIN_ACLS_GROUPS = ConfigBuilder("spark.admin.acls.groups")
    .version("2.0.0")
    .stringConf
    .toSequence
    .createWithDefault(Nil)

  val MODIFY_ACLS = ConfigBuilder("spark.modify.acls")
    .version("1.1.0")
    .stringConf
    .toSequence
    .createWithDefault(Nil)

  val MODIFY_ACLS_GROUPS = ConfigBuilder("spark.modify.acls.groups")
    .version("2.0.0")
    .stringConf
    .toSequence
    .createWithDefault(Nil)

  val USER_GROUPS_MAPPING = ConfigBuilder("spark.user.groups.mapping")
    .version("2.0.0")
    .stringConf
    .createWithDefault("org.apache.spark.security.ShellBasedGroupsMappingProvider")

  val PROXY_REDIRECT_URI = ConfigBuilder("spark.ui.proxyRedirectUri")
    .doc("Proxy address to use when responding with HTTP redirects.")
    .version("3.0.0")
    .stringConf
    .createOptional

  val CUSTOM_DRIVER_LOG_URL = ConfigBuilder("spark.ui.custom.driver.log.url")
    .doc("Specifies a custom Spark driver log URL to support an external log service instead " +
      "of using cluster managers' application log URLs in the Spark UI. Spark supports some " +
      "path variables via patterns, which vary by cluster manager. Please check the " +
      "documentation for your cluster manager to see which patterns are supported, if any. " +
      "The resulting log URLs are recorded in the event log, so they also take effect when the " +
      "application is viewed in the History Server. The new log URLs must be permanent, " +
      "otherwise the driver log links may become dead links. Currently, only the Kubernetes " +
      "cluster manager supports this configuration; other cluster managers ignore it.")
    .version("4.5.0")
    .withBindingPolicy(ConfigBindingPolicy.NOT_APPLICABLE)
    .stringConf
    .createOptional

  val CUSTOM_EXECUTOR_LOG_URL = ConfigBuilder("spark.ui.custom.executor.log.url")
    .doc("Specifies custom spark executor log url for supporting external log service instead of " +
      "using cluster managers' application log urls in the Spark UI. Spark will support " +
      "some path variables via patterns which can vary on cluster manager. Please check the " +
      "documentation for your cluster manager to see which patterns are supported, if any. " +
      "This configuration replaces original log urls in event log, which will be also effective " +
      "when accessing the application on history server. The new log urls must be permanent, " +
      "otherwise you might have dead link for executor log urls.")
    .version("3.0.0")
    .stringConf
    .createOptional

  val MASTER_UI_DECOMMISSION_ALLOW_MODE = ConfigBuilder("spark.master.ui.decommission.allow.mode")
    .doc("Specifies the behavior of the Master Web UI's /workers/kill endpoint. Possible choices" +
      " are: `LOCAL` means allow this endpoint from IP's that are local to the machine running" +
      " the Master, `DENY` means to completely disable this endpoint, `ALLOW` means to allow" +
      " calling this endpoint from any IP.")
    .internal()
    .version("3.1.0")
    .stringConf
    .transform(_.toUpperCase(Locale.ROOT))
    .checkValues(Set("ALLOW", "LOCAL", "DENY"))
    .createWithDefault("LOCAL")

  val MASTER_UI_TITLE = ConfigBuilder("spark.master.ui.title")
    .version("4.0.0")
    .doc("Specifies the title of the Master UI page. If unset, `Spark Master at <MasterURL>` " +
      "is used by default.")
    .stringConf
    .createOptional

  val MASTER_UI_VISIBLE_ENV_VAR_PREFIXES = ConfigBuilder("spark.master.ui.visibleEnvVarPrefixes")
    .doc("Comma-separated list of key-prefix strings to show environment variables")
    .version("4.0.0")
    .stringConf
    .toSequence
    .createWithDefault(Seq.empty[String])

  val UI_SQL_GROUP_SUB_EXECUTION_ENABLED = ConfigBuilder("spark.ui.groupSQLSubExecutionEnabled")
    .doc("Whether to group sub executions together in SQL UI when they belong to the same " +
      "root execution")
    .version("3.4.0")
    .booleanConf
    .createWithDefault(true)

  val UI_JETTY_STOP_TIMEOUT = ConfigBuilder("spark.ui.jetty.stopTimeout")
    .internal()
    .doc("Timeout for Jetty servers started in UIs, such as SparkUI, HistoryUI, etc, to stop.")
    .version("4.0.0")
    .withAlternative("spark.ui.jettyStopTimeout")
    .timeConf(TimeUnit.MILLISECONDS)
    .createWithDefaultString("30s")

  val UI_SHOW_ERROR_STACKS = ConfigBuilder("spark.ui.showErrorStacks")
    .doc("Whether to display stack traces in the UI error pages.")
    .version("4.2.0")
    .booleanConf
    .createWithDefault(true)
}
