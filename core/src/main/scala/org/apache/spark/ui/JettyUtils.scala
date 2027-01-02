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

import java.net.{URI, URISyntaxException, URL, URLDecoder}
import java.nio.charset.StandardCharsets.UTF_8
import java.security.{MessageDigest, SecureRandom}
import java.util.{EnumSet, HexFormat, List => JList, Locale}

import scala.jdk.CollectionConverters._
import scala.language.implicitConversions
import scala.util.Try
import scala.xml.Node

import jakarta.servlet.{DispatcherType, Filter, FilterChain, ServletRequest, ServletResponse}
import jakarta.servlet.http._
import org.eclipse.jetty.client.{Request => CRequest, Response => CResponse}
import org.eclipse.jetty.client.HttpClient
import org.eclipse.jetty.client.transport.HttpClientTransportOverHTTP
import org.eclipse.jetty.compression.server.CompressionHandler
import org.eclipse.jetty.ee10.proxy.ProxyServlet
import org.eclipse.jetty.ee10.servlet._
import org.eclipse.jetty.http.{HttpField, HttpFields, HttpHeader}
import org.eclipse.jetty.server._
import org.eclipse.jetty.server.handler.{ContextHandler, ContextHandlerCollection, ErrorHandler}
import org.eclipse.jetty.util.{Callback, URIUtil}
import org.eclipse.jetty.util.component.LifeCycle
import org.eclipse.jetty.util.thread.{QueuedThreadPool, ScheduledExecutorScheduler}
import org.json4s.JValue
import org.json4s.jackson.JsonMethods.{pretty, render}

import org.apache.spark.{SecurityManager, SparkConf, SSLOptions}
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys
import org.apache.spark.internal.LogKeys._
import org.apache.spark.internal.config.UI._
import org.apache.spark.util.Utils

/**
 * Utilities for launching a web server using Jetty's HTTP Server class
 */
private[spark] object JettyUtils extends Logging {

  val SPARK_CONNECTOR_NAME = "Spark"
  val REDIRECT_CONNECTOR_NAME = "HttpsRedirect"

  // Base type for a function that returns something based on an HTTP request. Allows for
  // implicit conversion from many types of functions to jetty Handlers.
  type Responder[T] = HttpServletRequest => T

  class ServletParams[T <: AnyRef](val responder: Responder[T],
    val contentType: String,
    val extractFn: T => String = (in: Any) => in.toString) {}

  // Conversions from various types of Responder's to appropriate servlet parameters
  implicit def jsonResponderToServlet(responder: Responder[JValue]): ServletParams[JValue] =
    new ServletParams(responder, "text/json", (in: JValue) => pretty(render(in)))

  implicit def htmlResponderToServlet(responder: Responder[Seq[Node]]): ServletParams[Seq[Node]] =
    new ServletParams(responder, "text/html", (in: Seq[Node]) => "<!DOCTYPE html>" + in.toString)

  implicit def textResponderToServlet(responder: Responder[String]): ServletParams[String] =
    new ServletParams(responder, "text/plain")

  private def createServlet[T <: AnyRef](
      servletParams: ServletParams[T],
      conf: SparkConf): HttpServlet = {
    new HttpServlet {
      override def doGet(request: HttpServletRequest, response: HttpServletResponse): Unit = {
        try {
          response.setContentType("%s;charset=utf-8".format(servletParams.contentType))
          response.setStatus(HttpServletResponse.SC_OK)
          val result = servletParams.responder(request)
          response.getWriter.print(servletParams.extractFn(result))
        } catch {
          case e: IllegalArgumentException =>
            response.sendError(HttpServletResponse.SC_BAD_REQUEST, e.getMessage)
          case e: Exception =>
            logWarning(log"GET ${MDC(LogKeys.URI, request.getRequestURI)} failed: " +
              log"${MDC(ERROR, e)}", e)
            throw e
        }
      }
      // SPARK-5983 ensure TRACE is not supported
      protected override def doTrace(req: HttpServletRequest, res: HttpServletResponse): Unit = {
        res.sendError(HttpServletResponse.SC_METHOD_NOT_ALLOWED)
      }
    }
  }

  /** Create a context handler that responds to a request with the given path prefix */
  def createServletHandler[T <: AnyRef](
      path: String,
      servletParams: ServletParams[T],
      conf: SparkConf,
      basePath: String = ""): ServletContextHandler = {
    createServletHandler(path, createServlet(servletParams, conf), basePath)
  }

  /** Create a context handler that responds to a request with the given path prefix */
  def createServletHandler(
      path: String,
      servlet: HttpServlet,
      basePath: String): ServletContextHandler = {
    val prefixedPath = if (basePath == "" && path == "/") {
      path
    } else {
      (basePath + path).stripSuffix("/")
    }
    val contextHandler = new ServletContextHandler
    val holder = new ServletHolder(servlet)
    contextHandler.setContextPath(prefixedPath)
    contextHandler.addServlet(holder, "/")
    contextHandler
  }

  /**
   * Create a handler that always redirects the user to the given path.
   *
   * @param csrfToken when defined, mark the handler as state-changing and guard it:
   *                  requests must carry the token as the "csrfToken" parameter or they
   *                  are rejected with 403 (see isValidCsrfToken), prefetch requests are
   *                  rejected with 403 (see isPrefetchRequest), and HEAD is refused with
   *                  405 instead of being delegated to doGet. A cross-site page can
   *                  neither read the token out of the UI's pages (same-origin policy)
   *                  nor guess it, so it cannot forge a request. Set this for handlers
   *                  that change state (e.g. the job/stage kill endpoints).
   */
  def createRedirectHandler(
      srcPath: String,
      destPath: String,
      beforeRedirect: HttpServletRequest => Unit = x => (),
      basePath: String = "",
      httpMethods: Set[String] = Set("GET"),
      csrfToken: Option[String] = None): ServletContextHandler = {
    val prefixedDestPath = basePath + destPath
    val servlet = new HttpServlet {
      override def doGet(request: HttpServletRequest, response: HttpServletResponse): Unit = {
        if (httpMethods.contains("GET")) {
          doRequest(request, response)
        } else {
          response.sendError(HttpServletResponse.SC_METHOD_NOT_ALLOWED)
        }
      }
      override def doPost(request: HttpServletRequest, response: HttpServletResponse): Unit = {
        if (httpMethods.contains("POST")) {
          doRequest(request, response)
        } else {
          response.sendError(HttpServletResponse.SC_METHOD_NOT_ALLOWED)
        }
      }
      // HEAD must be safe (RFC 9110) but HttpServlet.doHead delegates to doGet, which would
      // run beforeRedirect; refuse to route HEAD to a state-changing handler at all.
      protected override def doHead(req: HttpServletRequest, res: HttpServletResponse): Unit = {
        if (csrfToken.isDefined) {
          res.sendError(HttpServletResponse.SC_METHOD_NOT_ALLOWED)
        } else {
          super.doHead(req, res)
        }
      }
      private def doRequest(request: HttpServletRequest, response: HttpServletResponse): Unit = {
        if (csrfToken.isDefined && isPrefetchRequest(request)) {
          response.sendError(HttpServletResponse.SC_FORBIDDEN,
            "Prefetch request rejected on a state-changing endpoint.")
          return
        }
        if (!csrfToken.forall(isValidCsrfToken(request, _))) {
          response.sendError(HttpServletResponse.SC_FORBIDDEN,
            "Missing or invalid CSRF token on a state-changing endpoint.")
          return
        }
        beforeRedirect(request)
        // Make sure we don't end up with "//" in the middle
        val requestURL = new URI(request.getRequestURL.toString).toURL
        // scalastyle:off URLConstructor
        val newUrl = new URL(requestURL, prefixedDestPath).toString
        // scalastyle:on URLConstructor
        response.sendRedirect(newUrl)
      }
      // SPARK-5983 ensure TRACE is not supported
      protected override def doTrace(req: HttpServletRequest, res: HttpServletResponse): Unit = {
        res.sendError(HttpServletResponse.SC_METHOD_NOT_ALLOWED)
      }
    }
    createServletHandler(srcPath, servlet, basePath)
  }

  /**
   * True when the request identifies itself as a prefetch rather than a deliberate user
   * navigation: Chrome and derivatives send "Sec-Purpose: prefetch" (or the older
   * "Purpose: prefetch", and compound values such as "prefetch;prerender"), and Firefox
   * sends "X-Moz: prefetch". State-changing endpoints reject these so that a prefetcher
   * cannot trigger the action: in GET mode (spark.ui.actionsViaGetEnabled) the token
   * rides in a URL the browser has seen, and a prefetch of that URL must not kill.
   */
  private[spark] def isPrefetchRequest(request: HttpServletRequest): Boolean = {
    Seq("Sec-Purpose", "Purpose", "X-Moz")
      .flatMap(h => Option(request.getHeader(h)))
      .exists(_.toLowerCase(Locale.ROOT).contains("prefetch"))
  }

  /**
   * A fresh token for guarding a UI's state-changing endpoints. 128 random bits, which a
   * cross-site page cannot guess; see createRedirectHandler and isValidCsrfToken.
   */
  private[spark] def newCsrfToken(): String = {
    val bytes = new Array[Byte](16)
    new SecureRandom().nextBytes(bytes)
    HexFormat.of().formatHex(bytes)
  }

  /**
   * Synchronizer-token check for state-changing endpoints: the request must carry the
   * per-UI random token (embedded in the forms the UI renders) as the
   * "csrfToken" parameter. A cross-site page cannot read the token out of the UI's pages
   * (same-origin policy) and cannot guess it, so forged kill/hold requests fail here
   * regardless of which headers the browser sends or suppresses. Constant-time
   * comparison, though the token is not exactly timing-sensitive at 128 bits.
   */
  private[spark] def isValidCsrfToken(request: HttpServletRequest, expected: String): Boolean = {
    Option(request.getParameter("csrfToken")).exists { provided =>
      MessageDigest.isEqual(provided.getBytes(UTF_8), expected.getBytes(UTF_8))
    }
  }

  /** Create a handler for serving files from a static directory */
  def createStaticHandler(resourceBase: String, path: String): ServletContextHandler = {
    val contextHandler = new ServletContextHandler
    contextHandler.setInitParameter("org.eclipse.jetty.servlet.Default.gzip", "false")
    val staticHandler = new DefaultServlet
    val holder = new ServletHolder(staticHandler)
    Option(Utils.getSparkClassLoader.getResource(resourceBase)) match {
      case Some(res) =>
        holder.setInitParameter("baseResource", res.toString)
      case None =>
        throw new Exception("Could not find resource path for Web UI: " + resourceBase)
    }
    contextHandler.setContextPath(path)
    contextHandler.addServlet(holder, "/")
    contextHandler
  }

  /** Create a handler for proxying request to Workers and Application Drivers */
  def createProxyHandler(
      idToUiAddress: String => Option[String],
      reverseProxyUrl: String = "",
      proxyRedirectUri: Option[String] = None,
      rewriteRedirect: Boolean = true): ServletContextHandler = {
    val normalizedReverseProxyUrl = reverseProxyUrl.stripSuffix("/")
    val reverseProxyPath = if (normalizedReverseProxyUrl.startsWith("http://") ||
        normalizedReverseProxyUrl.startsWith("https://")) {
      try {
        Option(new URI(normalizedReverseProxyUrl).getRawPath).getOrElse("").stripSuffix("/")
      } catch {
        case e: URISyntaxException =>
          logWarning(log"Failed to parse spark.ui.reverseProxyUrl " +
            log"${MDC(LogKeys.URI, normalizedReverseProxyUrl)}", e)
          ""
      }
    } else {
      normalizedReverseProxyUrl
    }
    val servlet = new ProxyServlet {
      override def rewriteTarget(request: HttpServletRequest): String = {
        val path = request.getPathInfo
        if (path == null) return null

        val prefixTrailingSlashIndex = path.indexOf('/', 1)
        val prefix = if (prefixTrailingSlashIndex == -1) {
          path
        } else {
          path.substring(0, prefixTrailingSlashIndex)
        }
        val id = prefix.drop(1)

        // Query master state for id's corresponding UI address
        // If that address exists, try to turn it into a valid, target URI string
        // Otherwise, return null
        idToUiAddress(id)
          .map(createProxyURI(prefix, _, path, request.getQueryString))
          .filter(uri => uri != null && validateDestination(uri.getHost, uri.getPort))
          .map(_.toString)
          .orNull
      }

      override def addProxyHeaders(
          clientRequest: HttpServletRequest,
          proxyRequest: CRequest): Unit = {
        super.addProxyHeaders(clientRequest, proxyRequest)
        val path = clientRequest.getPathInfo
        if (path != null) {
          val prefixTrailingSlashIndex = path.indexOf('/', 1)
          val prefix = if (prefixTrailingSlashIndex == -1) {
            path
          } else {
            path.substring(0, prefixTrailingSlashIndex)
          }
          val existingContext = Option(clientRequest.getHeader("X-Forwarded-Context"))
            .filter(_.nonEmpty)
          val externalPrefix = existingContext.getOrElse(reverseProxyPath)
          val contextPath = Option(clientRequest.getContextPath).getOrElse("")
          val proxyContext = externalPrefix + contextPath + prefix
          proxyRequest.headers(headers => headers.put("X-Forwarded-Context", proxyContext))
        }
      }

      override def newHttpClient(): HttpClient = {
        // SPARK-21176: Use the Jetty logic to calculate the number of selector threads (#CPUs/2),
        // but limit it to 8 max.
        val numSelectors = math.max(1, math.min(8, Runtime.getRuntime().availableProcessors() / 2))
        new HttpClient(new HttpClientTransportOverHTTP(numSelectors))
      }

      override def filterServerResponseHeader(
          clientRequest: HttpServletRequest,
          serverResponse: CResponse,
          headerName: String,
          headerValue: String): String = {
        if (headerName.equalsIgnoreCase("location")) {
          val newHeader = createProxyLocationHeader(headerValue, clientRequest,
            serverResponse.getRequest().getURI())
          if (newHeader != null) {
            if (rewriteRedirect &&
                normalizedReverseProxyUrl.nonEmpty &&
                proxyRedirectUri.isEmpty) {
              val scheme = clientRequest.getScheme
              val host = Option(clientRequest.getHeader("host")).getOrElse("")
              val rootProxyPrefix = s"$scheme://$host/proxy/"
              if (newHeader.startsWith(rootProxyPrefix)) {
                val rest = newHeader.substring(rootProxyPrefix.length)
                return s"$normalizedReverseProxyUrl/proxy/$rest"
              }
            }
            return newHeader
          }
        }
        super.filterServerResponseHeader(
          clientRequest, serverResponse, headerName, headerValue)
      }
    }

    val contextHandler = new ServletContextHandler
    val holder = new ServletHolder(servlet)
    contextHandler.setContextPath("/proxy")
    contextHandler.addServlet(holder, "/*")
    contextHandler
  }

  /**
   * Attempt to start a Jetty server bound to the supplied hostName:port using the given
   * context handlers.
   *
   * If the desired port number is contended, continues incrementing ports until a free port is
   * found. Return the jetty Server object, the chosen port, and a mutable collection of handlers.
   */
  def startJettyServer(
      hostName: String,
      port: Int,
      sslOptions: SSLOptions,
      conf: SparkConf,
      serverName: String = "",
      poolSize: Int = 200): ServerInfo = {

    val stopTimeout = conf.get(UI_JETTY_STOP_TIMEOUT)
    logInfo(log"Start Jetty ${MDC(HOST, hostName)}:${MDC(PORT, port)}" +
      log" for ${MDC(SERVER_NAME, serverName)}")
    // Start the server first, with no connectors.
    val pool = new QueuedThreadPool(poolSize)
    if (serverName.nonEmpty) {
      pool.setName(serverName)
    }
    pool.setDaemon(true)

    val server = new Server(pool)

    val errorHandler = new ErrorHandler()
    errorHandler.setShowStacks(conf.get(UI_SHOW_ERROR_STACKS))
    server.setErrorHandler(errorHandler)

    val collection = new ContextHandlerCollection
    conf.get(PROXY_REDIRECT_URI) match {
      case Some(proxyUri) =>
        val proxyHandler = new ProxyRedirectHandler(proxyUri)
        proxyHandler.setHandler(collection)
        server.setHandler(proxyHandler)

      case _ =>
        server.setHandler(collection)
    }

    // Executor used to create daemon threads for the Jetty connectors.
    val serverExecutor = new ScheduledExecutorScheduler(s"$serverName-JettyScheduler", true)

    try {
      server.setStopTimeout(stopTimeout)
      server.start()

      // As each acceptor and each selector will use one thread, the number of threads should at
      // least be the number of acceptors and selectors plus 1. (See SPARK-13776)
      var minThreads = 1

      def newConnector(
          connectionFactories: Array[ConnectionFactory],
          port: Int): (ServerConnector, Int) = {
        val connector = new ServerConnector(
          server,
          null,
          serverExecutor,
          null,
          -1,
          -1,
          connectionFactories: _*)
        connector.setPort(port)
        connector.setHost(hostName)
        connector.setReuseAddress(!Utils.isWindows)
         // spark-45248: set the idle timeout to prevent slow DoS
        connector.setIdleTimeout(8000)

        // Currently we only use "SelectChannelConnector"
        // Limit the max acceptor number to 8 so that we don't waste a lot of threads
        connector.setAcceptQueueSize(math.min(connector.getAcceptors, 8))

        connector.start()
        // The number of selectors always equals to the number of acceptors
        minThreads += connector.getAcceptors * 2

        (connector, connector.getLocalPort())
      }
      val httpConfig = new HttpConfiguration()
      val requestHeaderSize = conf.get(UI_REQUEST_HEADER_SIZE).toInt
      logDebug(s"Using requestHeaderSize: $requestHeaderSize")
      httpConfig.setRequestHeaderSize(requestHeaderSize)

      // Hide information.
      logDebug("Using setSendServerVersion: false")
      httpConfig.setSendServerVersion(false)
      logDebug("Using setSendXPoweredBy: false")
      httpConfig.setSendXPoweredBy(false)

      // If SSL is configured, create the secure connector first.
      val securePort = sslOptions.createJettySslContextFactoryServer().map { factory =>

        // SPARK-45522: SniHostCheck defaulted to true since Jetty 10,
        // this will affect the standalone deployment. Exposed via
        // spark.ui.jetty.sniHostCheckEnabled so operators can enable
        // it when stricter host checking is desired.
        val src = new SecureRequestCustomizer()
        src.setSniHostCheck(conf.get(UI_JETTY_SNI_HOST_CHECK))
        httpConfig.addCustomizer(src)

        val securePort = sslOptions.port.getOrElse(if (port > 0) Utils.userPort(port, 400) else 0)
        val secureServerName = if (serverName.nonEmpty) s"$serverName (HTTPS)" else serverName

        val connectionFactories = AbstractConnectionFactory.getFactories(factory,
          new HttpConnectionFactory(httpConfig))

        def sslConnect(currentPort: Int): (ServerConnector, Int) = {
          newConnector(connectionFactories, currentPort)
        }

        val (connector, boundPort) = Utils.startServiceOnPort[ServerConnector](securePort,
          sslConnect, conf, secureServerName)
        connector.setName(SPARK_CONNECTOR_NAME)
        server.addConnector(connector)
        boundPort
      }

      // Bind the HTTP port.
      def httpConnect(currentPort: Int): (ServerConnector, Int) = {
        newConnector(Array(new HttpConnectionFactory(httpConfig)), currentPort)
      }

      val (httpConnector, httpPort) = Utils.startServiceOnPort[ServerConnector](port, httpConnect,
        conf, serverName)

      // If SSL is configured, then configure redirection in the HTTP connector.
      securePort match {
        case Some(p) =>
          httpConnector.setName(REDIRECT_CONNECTOR_NAME)
          val redirector = createRedirectHttpsHandler(p, "https")
          collection.addHandler(redirector)
          redirector.start()
          // collection is already started, so collection.addHandler() added redirector as
          // an unmanaged bean; manage it so that server.stop() stops it.
          collection.manage(redirector)

        case None =>
          httpConnector.setName(SPARK_CONNECTOR_NAME)
      }

      server.addConnector(httpConnector)
      pool.setMaxThreads(math.max(pool.getMaxThreads, minThreads))
      ServerInfo(server, httpPort, securePort, conf, collection)
    } catch {
      case e: Exception =>
        server.stop()
        if (serverExecutor.isStarted()) {
          serverExecutor.stop()
        }
        if (pool.isStarted()) {
          pool.stop()
        }
        throw e
    }
  }

  private def createRedirectHttpsHandler(securePort: Int, scheme: String): ContextHandler = {
    val redirectHandler = new ServletContextHandler
    redirectHandler.setContextPath("/")
    redirectHandler.setVirtualHosts(toVirtualHosts(REDIRECT_CONNECTOR_NAME))
    redirectHandler.addFilter(
      new FilterHolder(new HttpsRedirectFilter(scheme, securePort)), "/*", null)
    redirectHandler
  }

  def createProxyURI(prefix: String, target: String, path: String, query: String): URI = {
    if (!path.startsWith(prefix)) {
      return null
    }

    val uri = new StringBuilder(target)
    val rest = path.substring(prefix.length())

    if (!rest.isEmpty()) {
      if (!rest.startsWith("/") && !uri.endsWith("/")) {
        uri.append("/")
      }
      uri.append(rest)
    }

    val queryString = if (query == null) {
      ""
    } else {
      s"?$query"
    }
    // SPARK-33611: use method `URI.create` to avoid percent-encoding twice on the query string.
    URI.create(uri.toString() + queryString).normalize()
  }

  def createProxyLocationHeader(
      headerValue: String,
      clientRequest: HttpServletRequest,
      targetUri: URI): String = {
    // As of Jetty 12, the value returned from getPathInfo doesn't contain the servlet context
    // root, which complies with the Servlet specification.
    val id = clientRequest.getPathInfo.substring(1).takeWhile(_ != '/')
    val urlToId = s"${clientRequest.getScheme}://${clientRequest.getHeader("host")}/proxy/$id"
    if (new URI(headerValue).getScheme != null) {
      val toReplace = targetUri.getScheme() + "://" + targetUri.getAuthority()
      if (headerValue.startsWith(toReplace)) {
        val headerPath = headerValue.substring(toReplace.length)
        urlToId + headerPath
      } else {
        null
      }
    } else {
      urlToId + headerValue
    }
  }

  def addFilter(
      handler: ServletContextHandler,
      filter: String,
      params: Map[String, String]): Unit = {
    val holder = new FilterHolder()
    holder.setClassName(filter)
    params.foreach { case (k, v) => holder.setInitParameter(k, v) }
    handler.addFilter(holder, "/*", EnumSet.allOf(classOf[DispatcherType]))
  }

  def toVirtualHosts(connectors: String*): JList[String] =
    JList.of(connectors.map("@" + _).toArray: _*)

}

private[spark] case class ServerInfo(
    server: Server,
    boundPort: Int,
    securePort: Option[Int],
    private val conf: SparkConf,
    private val rootHandler: ContextHandlerCollection) extends Logging {

  def addHandler(
      handler: ServletContextHandler,
      securityMgr: SecurityManager): Unit = synchronized {
    handler.setVirtualHosts(JettyUtils.toVirtualHosts(JettyUtils.SPARK_CONNECTOR_NAME))
    addFilters(handler, securityMgr)

    val compressionHandler = new CompressionHandler()
    compressionHandler.setHandler(handler)
    rootHandler.addHandler(compressionHandler)

    // Do not start `handler` before this: compressionHandler.start() manages and starts it
    // only if it is still stopped.
    compressionHandler.start()
    // rootHandler is already started, so rootHandler.addHandler() added compressionHandler as
    // an unmanaged bean; manage it so that server.stop() stops it.
    rootHandler.manage(compressionHandler)
  }

  def removeHandler(handler: ServletContextHandler): Unit = synchronized {
    // Since addHandler() always adds a wrapping gzip handler, find the container handler
    // and remove it.
    rootHandler.getHandlers.asScala
      .find { h =>
        h.isInstanceOf[CompressionHandler] &&
          h.asInstanceOf[CompressionHandler].getHandler() == handler
      }
      .foreach { h =>
        rootHandler.removeHandler(h)
        h.stop()
      }

    if (handler.isStarted) {
      handler.stop()
    }
  }

  def stop(): Unit = {
    val threadPool = server.getThreadPool
    threadPool match {
      case pool: QueuedThreadPool =>
        // Workaround for SPARK-30385 to avoid Jetty's acceptor thread shrink.
        // As of Jetty 9.4.21, the implementation of
        // QueuedThreadPool#setIdleTimeout is changed and IllegalStateException
        // will be thrown if we try to set idle timeout after the server has started.
        // But this workaround works for Jetty 9.4.28 by ignoring the exception.
        Try(pool.setIdleTimeout(0))
      case _ =>
    }
    server.stop()
    // Stop the ThreadPool if it supports stop() method (through LifeCycle).
    // It is needed because stopping the Server won't stop the ThreadPool it uses.
    if (threadPool != null && threadPool.isInstanceOf[LifeCycle]) {
      threadPool.asInstanceOf[LifeCycle].stop
    }
  }

  /**
   * Add filters, if any, to the given ServletContextHandlers. Always adds a filter at the end
   * of the chain to perform security-related functions.
   */
  private def addFilters(handler: ServletContextHandler, securityMgr: SecurityManager): Unit = {
    conf.get(UI_FILTERS).foreach { filter =>
      logInfo(log"Adding filter to" +
        log" ${MDC(SERVLET_CONTEXT_HANDLER_PATH, handler.getContextPath())}:" +
        log" ${MDC(UI_FILTER, filter)}")
      val oldParams = conf.getOption(s"spark.$filter.params").toSeq
        .flatMap(Utils.stringToSeq)
        .flatMap { param =>
          val parts = param.split("=")
          if (parts.length == 2) Some(parts(0) -> parts(1)) else None
        }
        .toMap

      val newParams = conf.getAllWithPrefix(s"spark.$filter.param.").toMap

      JettyUtils.addFilter(handler, filter, oldParams ++ newParams)
    }

    // This filter must come after user-installed filters, since that's where authentication
    // filters are installed. This means that custom filters will see the request before it's
    // been validated by the security filter.
    val securityFilter = new HttpSecurityFilter(conf, securityMgr)
    val holder = new FilterHolder(securityFilter)
    handler.addFilter(holder, "/*", EnumSet.allOf(classOf[DispatcherType]))
  }

}

/**
 * A Jetty handler to handle redirects to a proxy server. It intercepts redirects and rewrites the
 * location to point to the proxy server.
 *
 * The handler needs to be set as the server's handler, because Jetty sometimes generates redirects
 * before invoking any servlet handlers or filters. One of such cases is when asking for the root of
 * a servlet context without the trailing slash (e.g. "/jobs") - Jetty will send a redirect to the
 * same URL, but with a trailing slash.
 */
private class ProxyRedirectHandler(_proxyUri: String) extends Handler.Wrapper {

  private val proxyUri = _proxyUri.stripSuffix("/")

  override def handle(request: Request, response: Response, callback: Callback): Boolean = {
    super.handle(request, new ResponseWrapper(request, response), callback)
  }

  private class ResponseWrapper(req: Request, res: Response) extends Response.Wrapper(req, res) {
    override def getHeaders(): HttpFields.Mutable = {
      new MutableFieldsWrapper(req, super.getHeaders())
    }
  }

  private class MutableFieldsWrapper(
      req: Request,
      wrapped: HttpFields.Mutable) extends HttpFields.Mutable.Wrapper(wrapped) {
    override def onAddField(field: HttpField): HttpField = {
      if (field.is(HttpHeader.LOCATION.asString())) {
        val location = field.getValue
        // null check should be done by Jetty before adding Location header.
        assert(location != null)
        val target = new URI(location)
        // The target path should already be encoded, so don't re-encode it, just the
        // proxy address part.
        val proxyBase = UIUtils.uiRoot(req)
        val proxyPrefix = if (proxyBase.nonEmpty) s"$proxyUri$proxyBase" else proxyUri
        val newTarget = URIUtil.encodePath(proxyPrefix) + target.getPath()
        new HttpField(field.getName(), newTarget)
      } else {
        field
      }
    }
  }
}

private class HttpsRedirectFilter(scheme: String, securePort: Int) extends Filter {

  override def doFilter(
      request: ServletRequest,
      response: ServletResponse,
      chain: FilterChain): Unit = {
    if (request.isSecure) {
      return
    }
    val httpRequest = request.asInstanceOf[HttpServletRequest]
    val httpResponse = response.asInstanceOf[HttpServletResponse]
    val httpsURI = createRedirectURI(scheme, securePort, httpRequest)
    httpResponse.setContentLength(0)
    httpResponse.sendRedirect(httpResponse.encodeRedirectURL(httpsURI))
  }

  // Create a new URI from the arguments, handling IPv6 host encoding and default ports.
  private def createRedirectURI(scheme: String, port: Int, request: HttpServletRequest): String = {
    val server = request.getServerName
    val redirectServer = if (server.contains(":") && !server.startsWith("[")) {
      s"[$server]"
    } else {
      server
    }
    val authority = s"$redirectServer:$port"
    val characterEncoding = if (request.getCharacterEncoding != null) {
      request.getCharacterEncoding
    } else {
      // By default decoding the URI as "UTF-8" should be enough for SparkUI
      "UTF-8"
    }
    // The request URL can be raw or encoded here. To avoid the request URL being
    // encoded twice, let's decode it here.
    val requestURI = decodeURL(request.getRequestURI, characterEncoding)
    val queryString = decodeURL(request.getQueryString, characterEncoding)
    new URI(scheme, authority, requestURI, queryString, null).toString
  }

  private def decodeURL(url: String, encoding: String): String = {
    if (url == null) {
      null
    } else {
      URLDecoder.decode(url, encoding)
    }
  }
}
