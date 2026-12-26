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

package org.apache.spark.ui

import java.lang.management.ManagementFactory
import java.net.{BindException, ServerSocket}
import java.net.{URI, URL}
import java.nio.charset.StandardCharsets
import java.util.Locale
import java.util.concurrent.atomic.AtomicInteger

import scala.io.Source
import scala.jdk.CollectionConverters._

import jakarta.servlet._
import jakarta.servlet.http.{HttpServlet, HttpServletRequest, HttpServletResponse}
import org.eclipse.jetty.ee10.servlet.{ServletContextHandler, ServletHolder}
import org.eclipse.jetty.server.handler.ContextHandlerCollection
import org.eclipse.jetty.util.thread.QueuedThreadPool
import org.mockito.Mockito.{mock, when}
import org.scalatest.concurrent.Eventually._
import org.scalatest.time.SpanSugar._

import org.apache.spark._
import org.apache.spark.LocalSparkContext._
import org.apache.spark.internal.config.UI
import org.apache.spark.util.Utils

class UISuite extends SparkFunSuite {

  val localhost = Utils.localHostNameForURI()

  /**
   * Create a test SparkContext with the SparkUI enabled.
   * It is safe to `get` the SparkUI directly from the SparkContext returned here.
   */
  private def newSparkContext(): SparkContext = {
    val conf = new SparkConf()
      .setMaster("local")
      .setAppName("test")
      .set(UI.UI_ENABLED, true)
    val sc = new SparkContext(conf)
    assert(sc.ui.isDefined)
    sc
  }

  private def sslDisabledConf(): (SparkConf, SecurityManager, SSLOptions) = {
    val conf = new SparkConf
    val securityMgr = new SecurityManager(conf)
    (conf, securityMgr, securityMgr.getSSLOptions("ui"))
  }

  private def sslEnabledConf(sslPort: Option[Int] = None):
      (SparkConf, SecurityManager, SSLOptions) = {
    val keyStoreFilePath = getTestResourcePath("spark.keystore")
    val conf = new SparkConf()
      .set("spark.ssl.ui.enabled", "true")
      .set("spark.ssl.ui.keyStore", keyStoreFilePath)
      .set("spark.ssl.ui.keyStorePassword", "123456")
      .set("spark.ssl.ui.keyPassword", "123456")
    sslPort.foreach { p =>
      conf.set("spark.ssl.ui.port", p.toString)
    }
    val securityMgr = new SecurityManager(conf)
    (conf, securityMgr, securityMgr.getSSLOptions("ui"))
  }

  ignore("basic ui visibility") {
    withSpark(newSparkContext()) { sc =>
      // test if the ui is visible, and all the expected tabs are visible
      eventually(timeout(10.seconds), interval(50.milliseconds)) {
        val html = Utils.tryWithResource(Source.fromURL(sc.ui.get.webUrl))(_.mkString)
        assert(!html.contains("random data that should not be present"))
        assert(html.toLowerCase(Locale.ROOT).contains("stages"))
        assert(html.toLowerCase(Locale.ROOT).contains("storage"))
        assert(html.toLowerCase(Locale.ROOT).contains("environment"))
        assert(html.toLowerCase(Locale.ROOT).contains("executors"))
      }
    }
  }

  ignore("visibility at localhost:4040") {
    withSpark(newSparkContext()) { sc =>
      // test if visible from http://localhost:4040
      eventually(timeout(10.seconds), interval(50.milliseconds)) {
        val html = Utils.tryWithResource(Source.fromURL(s"http://$localhost:4040"))(_.mkString)
        assert(html.toLowerCase(Locale.ROOT).contains("stages"))
      }
    }
  }

  test("jetty selects different port under contention") {
    var server: ServerSocket = null
    var serverInfo1: ServerInfo = null
    var serverInfo2: ServerInfo = null
    val (conf, _, sslOptions) = sslDisabledConf()
    try {
      server = new ServerSocket(0)
      val startPort = server.getLocalPort
      serverInfo1 = JettyUtils.startJettyServer("0.0.0.0", startPort, sslOptions, conf)
      serverInfo2 = JettyUtils.startJettyServer("0.0.0.0", startPort, sslOptions, conf)
      // Allow some wiggle room in case ports on the machine are under contention
      val boundPort1 = serverInfo1.boundPort
      val boundPort2 = serverInfo2.boundPort
      assert(boundPort1 != startPort)
      assert(boundPort2 != startPort)
      assert(boundPort1 != boundPort2)
    } finally {
      stopServer(serverInfo1)
      stopServer(serverInfo2)
      closeSocket(server)
    }
  }

  test("jetty with https selects different port under contention") {
    var server: ServerSocket = null
    var serverInfo1: ServerInfo = null
    var serverInfo2: ServerInfo = null
    try {
      server = new ServerSocket(0)
      val startPort = server.getLocalPort
      val (conf, _, sslOptions) = sslEnabledConf()
      serverInfo1 = JettyUtils.startJettyServer("0.0.0.0", startPort, sslOptions, conf, "server1")
      serverInfo2 = JettyUtils.startJettyServer("0.0.0.0", startPort, sslOptions, conf, "server2")
      // Allow some wiggle room in case ports on the machine are under contention
      val boundPort1 = serverInfo1.boundPort
      val boundPort2 = serverInfo2.boundPort
      assert(boundPort1 != startPort)
      assert(boundPort2 != startPort)
      assert(boundPort1 != boundPort2)
    } finally {
      stopServer(serverInfo1)
      stopServer(serverInfo2)
      closeSocket(server)
    }
  }

  test("jetty binds to port 0 correctly") {
    var socket: ServerSocket = null
    var serverInfo: ServerInfo = null
    val (conf, _, sslOptions) = sslDisabledConf()
    try {
      serverInfo = JettyUtils.startJettyServer("0.0.0.0", 0, sslOptions, conf)
      val server = serverInfo.server
      val boundPort = serverInfo.boundPort
      assert(server.getState === "STARTED")
      assert(boundPort != 0)
      intercept[BindException] {
        socket = new ServerSocket(boundPort)
      }
    } finally {
      stopServer(serverInfo)
      closeSocket(socket)
    }
  }

  test("jetty with https binds to port 0 correctly") {
    var socket: ServerSocket = null
    var serverInfo: ServerInfo = null
    try {
      val (conf, _, sslOptions) = sslEnabledConf()
      serverInfo = JettyUtils.startJettyServer("0.0.0.0", 0, sslOptions, conf)
      val server = serverInfo.server
      val boundPort = serverInfo.boundPort
      assert(server.getState === "STARTED")
      assert(boundPort != 0)
      assert(serverInfo.securePort.isDefined)
      intercept[BindException] {
        socket = new ServerSocket(boundPort)
      }
    } finally {
      stopServer(serverInfo)
      closeSocket(socket)
    }
  }

  test("verify webUrl contains the scheme") {
    withSpark(newSparkContext()) { sc =>
      val ui = sc.ui.get
      val uiAddress = ui.webUrl
      assert(uiAddress.startsWith("http://") || uiAddress.startsWith("https://"))
    }
  }

  test("verify webUrl contains the port") {
    withSpark(newSparkContext()) { sc =>
      val ui = sc.ui.get
      val splitUIAddress = ui.webUrl.split(':')
      val boundPort = ui.boundPort
      assert(splitUIAddress(splitUIAddress.length - 1).toInt == boundPort)
    }
  }

  test("SPARK-59613: /static/sql resources are served by the core static handler") {
    withSpark(newSparkContext()) { sc =>
      val ui = sc.ui.get
      Seq(
        "allexecutionspage.js",
        "executionpage.js",
        "spark-sql-viz.css",
        "spark-sql-viz.js",
        "sql-table-utils.js").foreach { name =>
        val url = new URI(s"${ui.webUrl}/static/sql/$name").toURL
        val content = Utils.tryWithResource(Source.fromURL(url, "UTF-8"))(_.mkString)
        val expected = Utils.tryWithResource(
          getClass.getResourceAsStream(s"/${SparkUI.STATIC_RESOURCE_DIR}/sql/$name")) { in =>
          new String(in.readAllBytes(), StandardCharsets.UTF_8)
        }
        assert(content === expected, s"$url did not return the bundled file")
      }
    }
  }

  test("verify proxy rewrittenURI") {
    val prefix = "/worker-id"
    val target = s"http://$localhost:8081"
    val path = "/worker-id/json"
    var rewrittenURI = JettyUtils.createProxyURI(prefix, target, path, null)
    assert(rewrittenURI.toString() === s"http://$localhost:8081/json")
    rewrittenURI = JettyUtils.createProxyURI(prefix, target, path, "test=done")
    assert(rewrittenURI.toString() === s"http://$localhost:8081/json?test=done")
    rewrittenURI = JettyUtils.createProxyURI(prefix, target, "/worker-id", null)
    assert(rewrittenURI.toString() === s"http://$localhost:8081")
    rewrittenURI = JettyUtils.createProxyURI(prefix, target, "/worker-id/test%2F", null)
    assert(rewrittenURI.toString() === s"http://$localhost:8081/test%2F")
    rewrittenURI = JettyUtils.createProxyURI(prefix, target, "/worker-id/%F0%9F%98%84", null)
    assert(rewrittenURI.toString() === s"http://$localhost:8081/%F0%9F%98%84")
    rewrittenURI = JettyUtils.createProxyURI(prefix, target, "/worker-noid/json", null)
    assert(rewrittenURI === null)
  }

  test("SPARK-33611: Avoid encoding twice on the query parameter of proxy rewrittenURI") {
    val prefix = "/worker-id"
    val target = s"http://$localhost:8081"
    val path = "/worker-id/json"
    val rewrittenURI =
      JettyUtils.createProxyURI(prefix, target, path, "order%5B0%5D%5Bcolumn%5D=0")
    assert(rewrittenURI.toString === s"http://$localhost:8081/json?order%5B0%5D%5Bcolumn%5D=0")
  }

  test("verify rewriting location header for reverse proxy") {
    val clientRequest = mock(classOf[HttpServletRequest])
    var headerValue = s"http://$localhost:4040/jobs"
    val targetUri = URI.create(s"http://$localhost:4040")
    when(clientRequest.getScheme()).thenReturn("http")
    when(clientRequest.getHeader("host")).thenReturn(s"$localhost:8080")
    when(clientRequest.getPathInfo()).thenReturn("/worker-id/jobs")
    var newHeader = JettyUtils.createProxyLocationHeader(headerValue, clientRequest, targetUri)
    assert(newHeader.toString() === s"http://$localhost:8080/proxy/worker-id/jobs")
    headerValue = s"http://$localhost:4041/jobs"
    newHeader = JettyUtils.createProxyLocationHeader(headerValue, clientRequest, targetUri)
    assert(newHeader === null)
  }

  test("add and remove handlers with custom user filter") {
    val (conf, securityMgr, sslOptions) = sslDisabledConf()
    conf.set("spark.ui.filters", classOf[TestFilter].getName())
    conf.set(s"spark.${classOf[TestFilter].getName()}.param.responseCode",
      HttpServletResponse.SC_NOT_ACCEPTABLE.toString)

    val serverInfo = JettyUtils.startJettyServer("0.0.0.0", 0, sslOptions, conf)
    try {
      val path = "/test"
      val url = new URI(s"http://$localhost:${serverInfo.boundPort}$path/root").toURL

      assert(TestUtils.httpResponseCode(url) === HttpServletResponse.SC_NOT_FOUND)

      val (servlet, ctx) = newContext(path)
      serverInfo.addHandler(ctx, securityMgr)
      assert(TestUtils.httpResponseCode(url) === HttpServletResponse.SC_NOT_ACCEPTABLE)

      // Try a request with bad content in a parameter to make sure the security filter
      // is being added to new handlers.
      // scalastyle:off URLConstructor
      val badRequest = new URL(
        s"http://$localhost:${serverInfo.boundPort}$path/root?bypass&invalid<=foo")
      // scalastyle:on URLConstructor
      assert(TestUtils.httpResponseCode(badRequest) === HttpServletResponse.SC_OK)
      assert(servlet.lastRequest.getParameter("invalid<") === null)
      assert(servlet.lastRequest.getParameter("invalid&lt;") !== null)

      serverInfo.removeHandler(ctx)
      assert(TestUtils.httpResponseCode(url) === HttpServletResponse.SC_NOT_FOUND)
    } finally {
      stopServer(serverInfo)
    }
  }

  test("SPARK-32467: Avoid encoding URL twice on https redirect") {
    val (conf, securityMgr, sslOptions) = sslEnabledConf()
    val serverInfo = JettyUtils.startJettyServer("0.0.0.0", 0, sslOptions, conf)
    try {
      val serverAddr = s"http://$localhost:${serverInfo.boundPort}"

      val (_, ctx) = newContext("/ctx1")
      serverInfo.addHandler(ctx, securityMgr)

      TestUtils.withHttpConnection(new URI(s"$serverAddr/ctx%281%29?a%5B0%5D=b").toURL) { conn =>
        assert(conn.getResponseCode() === HttpServletResponse.SC_FOUND)
        val location = Option(conn.getHeaderFields().get("Location"))
          .map(_.get(0)).orNull
        val expectedLocation = s"https://$localhost:${serverInfo.securePort.get}/ctx(1)?a[0]=b"
        assert(location == expectedLocation)
      }
    } finally {
      stopServer(serverInfo)
    }
  }

  test("http -> https redirect applies to all URIs") {
    val (conf, securityMgr, sslOptions) = sslEnabledConf()
    val serverInfo = JettyUtils.startJettyServer("0.0.0.0", 0, sslOptions, conf)
    try {
      Seq(newContext("/"), newContext("/test1")).foreach { case (_, ctx) =>
        serverInfo.addHandler(ctx, securityMgr)
      }
      assert(serverInfo.server.getState === "STARTED")

      val (_, testContext) = newContext("/test2")
      serverInfo.addHandler(testContext, securityMgr)

      val httpPort = serverInfo.boundPort

      val tests = Seq(
        ("http", serverInfo.boundPort, HttpServletResponse.SC_FOUND),
        ("https", serverInfo.securePort.get, HttpServletResponse.SC_OK))

      tests.foreach { case (scheme, port, expected) =>
        val urls = Seq(
          s"$scheme://$localhost:$port/root",
          s"$scheme://$localhost:$port/test1/root",
          s"$scheme://$localhost:$port/test2/root")
        urls.foreach { url =>
          val rc = TestUtils.httpResponseCode(new URI(url).toURL)
          assert(rc === expected, s"Unexpected status $rc for $url")
        }
      }
    } finally {
      stopServer(serverInfo)
    }
  }

  test("specify both http and https ports separately") {
    var socket: ServerSocket = null
    var serverInfo: ServerInfo = null
    try {
      socket = new ServerSocket(0)

      // Make sure the SSL port lies way outside the "http + 400" range used as the default.
      val baseSslPort = Utils.userPort(socket.getLocalPort(), 10000)
      val (conf, _, sslOptions) = sslEnabledConf(sslPort = Some(baseSslPort))

      serverInfo = JettyUtils.startJettyServer("0.0.0.0", socket.getLocalPort() + 1,
        sslOptions, conf, serverName = "server1")

      val notAllowed = Utils.userPort(serverInfo.boundPort, 400)
      assert(serverInfo.securePort.isDefined)
      assert(serverInfo.securePort.get != Utils.userPort(serverInfo.boundPort, 400))
    } finally {
      stopServer(serverInfo)
      closeSocket(socket)
    }
  }

  test("redirect with proxy server support") {
    val proxyRoot = "https://proxy.example.com:443/prefix"
    val (conf, securityMgr, sslOptions) = sslDisabledConf()
    conf.set(UI.PROXY_REDIRECT_URI, proxyRoot)

    val serverInfo = JettyUtils.startJettyServer("0.0.0.0", 0, sslOptions, conf)
    try {
      val serverAddr = s"http://$localhost:${serverInfo.boundPort}"

      val (_, ctx) = newContext("/ctx1")
      serverInfo.addHandler(ctx, securityMgr)

      val redirect = JettyUtils.createRedirectHandler("/src", "/dst")
      serverInfo.addHandler(redirect, securityMgr)

      // Test Jetty's built-in redirect to add the trailing slash to the context path.
      // As of `Jetty 12`, when asking for the root of a servlet context without the trailing
      // slash, status code 301 is returned.
      TestUtils.withHttpConnection(new URI(s"$serverAddr/ctx1").toURL) { conn =>
        conn.setInstanceFollowRedirects(false)
        assert(conn.getResponseCode() === HttpServletResponse.SC_MOVED_PERMANENTLY)
        val location = Option(conn.getHeaderFields().get("Location"))
          .map(_.get(0)).orNull
        assert(location === s"$proxyRoot/ctx1/")
      }

      // Test with a URL handled by the added redirect handler, and also including a path prefix.
      val headers = Seq("X-Forwarded-Context" -> "/prefix")
      TestUtils.withHttpConnection(
          new URI(s"$serverAddr/src/").toURL,
          headers = headers) { conn =>
        assert(conn.getResponseCode() === HttpServletResponse.SC_FOUND)
        val location = Option(conn.getHeaderFields().get("Location"))
          .map(_.get(0)).orNull
        assert(location === s"$proxyRoot/prefix/dst")
      }

      // Not really used by Spark, but test with a relative redirect.
      val relative = JettyUtils.createRedirectHandler("/rel", "root")
      serverInfo.addHandler(relative, securityMgr)
      TestUtils.withHttpConnection(new URI(s"$serverAddr/rel/").toURL) { conn =>
        assert(conn.getResponseCode() === HttpServletResponse.SC_FOUND)
        val location = Option(conn.getHeaderFields().get("Location"))
          .map(_.get(0)).orNull
        assert(location === s"$proxyRoot/rel/root")
      }
    } finally {
      stopServer(serverInfo)
    }
  }

  test("SPARK-47086: Jetty 12 and above should return status code 301 with correct redirect url" +
    " when request URL ends with a context path without trailing '/'") {
    val proxyRoot = "https://proxy.example.com:443/prefix"
    val (conf, securityMgr, sslOptions) = sslDisabledConf()
    conf.set(UI.PROXY_REDIRECT_URI, proxyRoot)
    val serverInfo = JettyUtils.startJettyServer("0.0.0.0", 0, sslOptions, conf)

    try {
      val (_, ctx) = newContext("/ctx")
      serverInfo.addHandler(ctx, securityMgr)
      val urlStr = s"http://$localhost:${serverInfo.boundPort}/ctx"

      assert(TestUtils.httpResponseCode(new URI(urlStr + "/").toURL) === HttpServletResponse.SC_OK)

      // In the case of trailing slash,
      // 301 should be return and the redirect URL should be part of the header.
      assert(TestUtils.redirectUrl(new URI(urlStr).toURL) === proxyRoot + "/ctx/")
      assert(TestUtils.httpResponseCode(
        new URI(urlStr).toURL) === HttpServletResponse.SC_MOVED_PERMANENTLY)
    } finally {
      stopServer(serverInfo)
    }
  }

  test("SPARK-34449: default thread pool size of different jetty servers") {
    val (conf, _, sslOptions) = sslDisabledConf()

    Seq(10, 200, 500, 1000).foreach { poolSize =>
      val serverInfo = JettyUtils.startJettyServer("0.0.0.0", 0, sslOptions, conf, "", poolSize)
      try {

        val pool = serverInfo.server.getThreadPool.asInstanceOf[QueuedThreadPool]
        val leasedThreads = pool.getThreadPoolBudget.getLeasedThreads
        assert(pool.getMaxThreads === math.max(leasedThreads + 1, poolSize),
          "we shall meet the basic requirement for jetty to be responsive")
      } finally {
        stopServer(serverInfo)
      }
    }
  }

  test("SPARK-36237: Attach and start handler after application started in UI ") {
    def newSparkContextWithoutUI(): SparkContext = {
      val conf = new SparkConf()
        .setMaster("local")
        .setAppName("test")
        .set(UI.UI_ENABLED, false)
      new SparkContext(conf)
    }

    withSpark(newSparkContextWithoutUI()) { sc =>
      assert(sc.ui.isEmpty)
      val sparkUI = SparkUI.create(Some(sc), sc.statusStore, sc.conf, sc.env.securityManager,
        sc.appName, "", sc.startTime)
      sparkUI.bind()
      val url = new URI(sparkUI.webUrl + "/jobs").toURL
      assert(TestUtils.httpResponseMessage(url)
        === "Spark is starting up. Please wait a while until it's ready.")
      sparkUI.attachAllHandlers()
      assert(TestUtils.httpResponseMessage(url).contains(sc.appName))
      sparkUI.stop()
    }
  }

  test("SPARK-62535: attachAllHandlers does not run while a web UI filter is being added") {
    val conf = new SparkConf()
      .setMaster("local")
      .setAppName("test")
      .set(UI.UI_ENABLED, false)

    withSpark(new SparkContext(conf)) { sc =>
      val sparkUI = SparkUI.create(Some(sc), sc.statusStore, sc.conf, sc.env.securityManager,
        sc.appName, "", sc.startTime)
      sparkUI.bind()
      val attacher = new Thread(() => sparkUI.attachAllHandlers(), "attach-all-handlers")
      try {
        // YarnSchedulerBackend.addWebUIFilter holds the UI lock while it adds a filter to the
        // handlers. If the handlers are attached at the same time, Jetty can lose the filter
        // but keep its mapping, so attachAllHandlers has to wait for the lock.
        sparkUI.synchronized {
          attacher.start()
          // Wait until the attacher is blocked on this UI's monitor, not on some other lock.
          eventually(timeout(10.seconds), interval(10.milliseconds)) {
            val lock = Option(ManagementFactory.getThreadMXBean.getThreadInfo(attacher.threadId))
              .flatMap(info => Option(info.getLockInfo))
            assert(lock.map(_.getIdentityHashCode) === Some(System.identityHashCode(sparkUI)))
          }
        }
        attacher.join(10000)
        assert(!attacher.isAlive)
        val url = new URI(sparkUI.webUrl + "/jobs").toURL
        assert(TestUtils.httpResponseMessage(url).contains(sc.appName))
      } finally {
        attacher.join(10000)
        sparkUI.stop()
      }
    }
  }

  test("SPARK-54563: Jetty sanitizes newlines in CSP frame-ancestors header") {
    val valueWithNewlines = "example.com\nmalicious\nheader"
    val (conf, securityMgr, sslOptions) = sslDisabledConf()
    // Set the config value directly to bypass validation, simulating what could happen
    // if someone bypasses the config validation (e.g., through direct property setting)
    conf.set("spark.ui.allowFramingFrom", valueWithNewlines)
    conf.set("spark.ui.contentSecurityPolicy.enabled", "true")

    val serverInfo = JettyUtils.startJettyServer("0.0.0.0", 0, sslOptions, conf)
    try {
      val (_, ctx) = newContext("/test")
      serverInfo.addHandler(ctx, securityMgr)

      val url = new URI(s"http://$localhost:${serverInfo.boundPort}/test/root").toURL
      TestUtils.withHttpConnection(url) { conn =>
        val xFrameOptions = conn.getHeaderField("X-Frame-Options")
        // X-Frame-Options is always SAMEORIGIN as a legacy fallback
        assert(xFrameOptions === "SAMEORIGIN",
          "X-Frame-Options should always be SAMEORIGIN")

        // The allowFramingFrom value is now in the CSP frame-ancestors directive.
        // Jetty should sanitize newlines in the CSP header.
        val csp = conn.getHeaderField("Content-Security-Policy")
        assert(csp !== null, "Content-Security-Policy header should be present")
        assert(csp.contains("frame-ancestors"),
          "CSP should contain frame-ancestors directive")
        assert(!csp.contains("\n"),
          "CSP header should not contain newlines")
        assert(!csp.contains("\r"),
          "CSP header should not contain carriage returns")
      }
    } finally {
      stopServer(serverInfo)
    }
  }

  /**
   * Create a new context handler for the given path, with a single servlet that responds to
   * requests in `$path/root`.
   */
  private def newContext(path: String): (CapturingServlet, ServletContextHandler) = {
    val servlet = new CapturingServlet()
    val ctx = new ServletContextHandler()
    ctx.setContextPath(path)
    val servletHolder = new ServletHolder(servlet)
    ctx.addServlet(servletHolder, "/root")
    ctx.addServlet(servletHolder, "/")
    (servlet, ctx)
  }

  def stopServer(info: ServerInfo): Unit = {
    if (info != null) info.stop()
  }

  def closeSocket(socket: ServerSocket): Unit = {
    if (socket != null) socket.close
  }

  /** Test servlet that exposes the last request object for GET calls. */
  private class CapturingServlet extends HttpServlet {

    @volatile var lastRequest: HttpServletRequest = _

    override def doGet(req: HttpServletRequest, res: HttpServletResponse): Unit = {
      lastRequest = req
      res.sendError(HttpServletResponse.SC_OK)
    }
  }

  test("SPARK-58521: createProxyHandler forwards X-Forwarded-Context header") {
    val (conf, securityMgr, sslOptions) = sslDisabledConf()
    val targetServer = JettyUtils.startJettyServer("0.0.0.0", 0, sslOptions, conf)
    val proxyServer = JettyUtils.startJettyServer("0.0.0.0", 0, sslOptions, conf)

    @volatile var forwardedContext: String = null
    val targetHandler = new ServletContextHandler()
    targetHandler.setContextPath("/")
    targetHandler.addServlet(new ServletHolder(new HttpServlet {
      override def doGet(req: HttpServletRequest, resp: HttpServletResponse): Unit = {
        forwardedContext = req.getHeader("X-Forwarded-Context")
        resp.setStatus(HttpServletResponse.SC_OK)
      }
    }), "/*")
    targetServer.addHandler(targetHandler, securityMgr)

    val targetAddr = s"http://$localhost:${targetServer.boundPort}"
    val proxyHandler = JettyUtils.createProxyHandler(_ => Some(targetAddr))
    proxyServer.addHandler(proxyHandler, securityMgr)

    try {
      val proxyUrl = s"http://$localhost:${proxyServer.boundPort}/proxy/app-123/stages/"
      TestUtils.withHttpConnection(new URI(proxyUrl).toURL) { conn =>
        assert(conn.getResponseCode === HttpServletResponse.SC_OK)
        assert(forwardedContext === "/proxy/app-123")
      }
      TestUtils.withHttpConnection(
          new URI(proxyUrl).toURL,
          headers = Seq("X-Forwarded-Context" -> "/outer")) { conn =>
        assert(conn.getResponseCode === HttpServletResponse.SC_OK)
        assert(forwardedContext === "/outer/proxy/app-123")
      }
    } finally {
      stopServer(proxyServer)
      stopServer(targetServer)
    }
  }

  test("SPARK-58893: createProxyHandler X-Forwarded-Context and Location with reverseProxyUrl") {
    val (conf, securityMgr, sslOptions) = sslDisabledConf()
    val targetServer = JettyUtils.startJettyServer("0.0.0.0", 0, sslOptions, conf)
    val targetAddr = s"http://$localhost:${targetServer.boundPort}"

    @volatile var forwardedContext: String = null
    val targetHandler = new ServletContextHandler()
    targetHandler.setContextPath("/")
    targetHandler.addServlet(new ServletHolder(new HttpServlet {
      override def doGet(req: HttpServletRequest, resp: HttpServletResponse): Unit = {
        forwardedContext = req.getHeader("X-Forwarded-Context")
        if (req.getRequestURI.endsWith("/redirect")) {
          resp.sendRedirect(s"$targetAddr/jobs/")
        } else {
          resp.setStatus(HttpServletResponse.SC_OK)
        }
      }
    }), "/*")
    targetServer.addHandler(targetHandler, securityMgr)

    def withProxyServer(
        reverseProxyUrl: String,
        proxyRedirectUri: Option[String] = None,
        rewriteRedirect: Boolean = true)(f: Int => Unit): Unit = {
      val (pConf, pSecurityMgr, pSslOptions) = sslDisabledConf()
      proxyRedirectUri.foreach(pConf.set(UI.PROXY_REDIRECT_URI, _))
      val proxyServer = JettyUtils.startJettyServer("0.0.0.0", 0, pSslOptions, pConf)
      val proxyHandler = JettyUtils.createProxyHandler(
        _ => Some(targetAddr), reverseProxyUrl, proxyRedirectUri, rewriteRedirect)
      proxyServer.addHandler(proxyHandler, pSecurityMgr)
      try {
        f(proxyServer.boundPort)
      } finally {
        stopServer(proxyServer)
      }
    }

    try {
      // 1. Absolute reverseProxyUrl without proxyRedirectUri
      withProxyServer("http://proxyhost:8080/path/to/spark/") { port =>
        val stagesUrl = new URI(s"http://$localhost:$port/proxy/app-123/stages/").toURL
        forwardedContext = null
        TestUtils.withHttpConnection(stagesUrl) { conn =>
          assert(conn.getResponseCode === HttpServletResponse.SC_OK)
          assert(forwardedContext === "/path/to/spark/proxy/app-123")
        }

        // Gateway already supplies X-Forwarded-Context: must not double the prefix
        forwardedContext = null
        TestUtils.withHttpConnection(
            stagesUrl,
            headers = Seq("X-Forwarded-Context" -> "/path/to/spark")) { conn =>
          assert(conn.getResponseCode === HttpServletResponse.SC_OK)
          assert(forwardedContext === "/path/to/spark/proxy/app-123")
        }

        // Redirect Location is re-rooted onto reverseProxyUrl
        val redirectUrl = new URI(s"http://$localhost:$port/proxy/app-123/redirect").toURL
        TestUtils.withHttpConnection(redirectUrl) { conn =>
          conn.setInstanceFollowRedirects(false)
          assert(conn.getResponseCode === HttpServletResponse.SC_FOUND)
          assert(conn.getHeaderField("Location") ===
            "http://proxyhost:8080/path/to/spark/proxy/app-123/jobs/")
        }
      }

      // 2. Relative reverseProxyUrl without proxyRedirectUri
      withProxyServer("/path/to/spark/") { port =>
        val stagesUrl = new URI(s"http://$localhost:$port/proxy/app-123/stages/").toURL
        forwardedContext = null
        TestUtils.withHttpConnection(stagesUrl) { conn =>
          assert(conn.getResponseCode === HttpServletResponse.SC_OK)
          assert(forwardedContext === "/path/to/spark/proxy/app-123")
        }

        forwardedContext = null
        TestUtils.withHttpConnection(
            stagesUrl,
            headers = Seq("X-Forwarded-Context" -> "/path/to/spark")) { conn =>
          assert(conn.getResponseCode === HttpServletResponse.SC_OK)
          assert(forwardedContext === "/path/to/spark/proxy/app-123")
        }

        val redirectUrl = new URI(s"http://$localhost:$port/proxy/app-123/redirect").toURL
        TestUtils.withHttpConnection(redirectUrl) { conn =>
          conn.setInstanceFollowRedirects(false)
          assert(conn.getResponseCode === HttpServletResponse.SC_FOUND)
          assert(conn.getHeaderField("Location") === "/path/to/spark/proxy/app-123/jobs/")
        }
      }

      // 3. Relative reverseProxyUrl with spark.ui.proxyRedirectUri configured:
      // ProxyRedirectHandler applies the prefix once (no double prefixing)
      System.setProperty("spark.ui.proxyBase", "/path/to/spark")
      try {
        withProxyServer("/path/to/spark", Some("https://mydomain.com")) { port =>
          val redirectUrl = new URI(s"http://$localhost:$port/proxy/app-123/redirect").toURL
          TestUtils.withHttpConnection(redirectUrl) { conn =>
            conn.setInstanceFollowRedirects(false)
            assert(conn.getResponseCode === HttpServletResponse.SC_FOUND)
            assert(conn.getHeaderField("Location") ===
              "https://mydomain.com/path/to/spark/proxy/app-123/jobs/")
          }
        }
      } finally {
        System.clearProperty("spark.ui.proxyBase")
      }

      // 4. Empty reverseProxyUrl keeps host-rooted redirect Location
      withProxyServer("") { port =>
        val redirectUrl = new URI(s"http://$localhost:$port/proxy/app-123/redirect").toURL
        TestUtils.withHttpConnection(redirectUrl) { conn =>
          conn.setInstanceFollowRedirects(false)
          assert(conn.getResponseCode === HttpServletResponse.SC_FOUND)
          assert(conn.getHeaderField("Location") ===
            s"http://$localhost:$port/proxy/app-123/jobs/")
        }
      }

      // 5. rewriteRedirect = false keeps host-rooted redirect Location even with reverseProxyUrl
      withProxyServer(
          "http://proxyhost:8080/path/to/spark/",
          rewriteRedirect = false) { port =>
        val redirectUrl = new URI(s"http://$localhost:$port/proxy/app-123/redirect").toURL
        TestUtils.withHttpConnection(redirectUrl) { conn =>
          conn.setInstanceFollowRedirects(false)
          assert(conn.getResponseCode === HttpServletResponse.SC_FOUND)
          assert(conn.getHeaderField("Location") ===
            s"http://$localhost:$port/proxy/app-123/jobs/")
        }
      }

      // 6. Malformed URI in reverseProxyUrl (e.g. unescaped space) does not fail handler creation
      // and falls back to /proxy/<id> for X-Forwarded-Context
      withProxyServer("http://proxyhost:8080/spark clusters/prod") { port =>
        val stagesUrl = new URI(s"http://$localhost:$port/proxy/app-123/stages/").toURL
        forwardedContext = null
        TestUtils.withHttpConnection(stagesUrl) { conn =>
          assert(conn.getResponseCode === HttpServletResponse.SC_OK)
          assert(forwardedContext === "/proxy/app-123")
        }
      }
    } finally {
      stopServer(targetServer)
    }
  }

  test("SPARK-58893: reverseProxy driver without reverseProxyUrl uses X-Forwarded-Context") {
    System.clearProperty("spark.ui.proxyBase")
    val conf = new SparkConf()
      .setMaster("local")
      .setAppName("testClientReverseProxy")
      .set(UI.UI_ENABLED, true)
      .set(UI.UI_REVERSE_PROXY, true)
    withSpark(new SparkContext(conf)) { sc =>
      assert(System.getProperty("spark.ui.proxyBase") === null)
      val req = mock(classOf[HttpServletRequest])
      when(req.getHeader("X-Forwarded-Context"))
        .thenReturn(s"/cluster-a/proxy/${sc.applicationId}")
      val link = UIUtils.prependBaseUri(req, "/jobs", "")
      assert(link === s"/cluster-a/proxy/${sc.applicationId}/jobs")
    }
  }

  test("actions via GET follow the cluster manager unless set explicitly") {
    // The YARN ResourceManager/AM proxy does not forward POST (SPARK-6846), so GET is
    // accepted there and refused everywhere else.
    assert(SparkUI.actionsViaGetEnabled(new SparkConf().set("spark.master", "yarn")))
    assert(!SparkUI.actionsViaGetEnabled(new SparkConf().set("spark.master", "local[*]")))
    assert(!SparkUI.actionsViaGetEnabled(new SparkConf()))

    // An explicit setting wins in both directions.
    assert(!SparkUI.actionsViaGetEnabled(
      new SparkConf().set("spark.master", "yarn").set(UI.UI_ACTIONS_VIA_GET_ENABLED, false)))
    assert(SparkUI.actionsViaGetEnabled(
      new SparkConf().set("spark.master", "local[*]").set(UI.UI_ACTIONS_VIA_GET_ENABLED, true)))
  }

  test("SPARK-63036: ServerInfo.stop stops handlers added via addHandler") {
    val (conf, securityMgr, sslOptions) = sslDisabledConf()
    conf.set(UI.UI_FILTERS, Seq(classOf[DestroyCountingFilter].getName))
    DestroyCountingFilter.destroyed.set(0)
    val serverInfo = JettyUtils.startJettyServer("0.0.0.0", 0, sslOptions, conf)
    val (_, ctx) = newContext("/test")
    try {
      serverInfo.addHandler(ctx, securityMgr)
      assert(ctx.isStarted)
      assert(DestroyCountingFilter.destroyed.get() === 0)
    } finally {
      stopServer(serverInfo)
    }
    assert(ctx.isStopped)
    assert(DestroyCountingFilter.destroyed.get() === 1)
  }

  test("SPARK-63036: ServerInfo.stop stops HTTPS redirect handler") {
    val (conf, _, sslOptions) = sslEnabledConf()
    val serverInfo = JettyUtils.startJettyServer("0.0.0.0", 0, sslOptions, conf)
    val redirector = try {
      val handlers = serverInfo.server.getHandler
        .asInstanceOf[ContextHandlerCollection].getHandlers.asScala
      assert(handlers.size === 1)
      assert(handlers.head.isStarted)
      handlers.head
    } finally {
      stopServer(serverInfo)
    }
    assert(redirector.isStopped)
  }
}

// Filter for testing; returns a configurable code for every request.
private[spark] class TestFilter extends Filter {

  private var rc: Int = HttpServletResponse.SC_OK

  override def init(config: FilterConfig): Unit = {
    if (config.getInitParameter("responseCode") != null) {
      rc = config.getInitParameter("responseCode").toInt
    }
  }

  override def doFilter(req: ServletRequest, res: ServletResponse, chain: FilterChain): Unit = {
    if (req.getParameter("bypass") == null) {
      res.asInstanceOf[HttpServletResponse].sendError(rc, "Test.")
    } else {
      chain.doFilter(req, res)
    }
  }

}

private[spark] object DestroyCountingFilter {
  val destroyed = new AtomicInteger(0)
}

private[spark] class DestroyCountingFilter extends Filter {

  override def destroy(): Unit = DestroyCountingFilter.destroyed.incrementAndGet()

  override def doFilter(req: ServletRequest, res: ServletResponse, chain: FilterChain): Unit = {
    chain.doFilter(req, res)
  }
}
