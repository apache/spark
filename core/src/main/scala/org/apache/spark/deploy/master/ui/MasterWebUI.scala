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

package org.apache.spark.deploy.master.ui

import java.net.{InetAddress, NetworkInterface, SocketException}

import jakarta.servlet.http.{HttpServlet, HttpServletRequest, HttpServletResponse}

import org.apache.spark.deploy.DeployMessages.{DecommissionWorkersOnHosts, MasterStateResponse, RequestMasterState}
import org.apache.spark.deploy.Utils.addRenderLogHandler
import org.apache.spark.deploy.master.Master
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.{HOSTS, NUM_REMOVED_WORKERS}
import org.apache.spark.internal.config.DECOMMISSION_ENABLED
import org.apache.spark.internal.config.UI.{MASTER_UI_DECOMMISSION_ALLOW_MODE,
  PROXY_REDIRECT_URI, UI_HOLD_ENABLED, UI_KILL_ENABLED,
  UI_REVERSE_PROXY_REWRITE_REDIRECT_ENABLED, UI_REVERSE_PROXY_URL}
import org.apache.spark.ui.{SparkUI, WebUI}
import org.apache.spark.ui.JettyUtils._
import org.apache.spark.util.ArrayImplicits._

/**
 * Web UI server for the standalone master.
 */
private[master]
class MasterWebUI(
    val master: Master,
    requestedPort: Int)
  extends WebUI(master.securityMgr, master.securityMgr.getSSLOptions("standalone"),
    requestedPort, master.conf, name = "MasterUI") with Logging {

  val masterEndpointRef = master.self
  val killEnabled = master.conf.get(UI_KILL_ENABLED)
  val holdEnabled = master.conf.get(UI_HOLD_ENABLED)
  val decommissionEnabled = master.conf.get(DECOMMISSION_ENABLED)
  val decommissionAllowMode = master.conf.get(MASTER_UI_DECOMMISSION_ALLOW_MODE)

  initialize()

  /** Initialize all components of the server. */
  def initialize(): Unit = {
    val masterPage = new MasterPage(this)
    attachPage(new ApplicationPage(this))
    attachPage(new LogPage(this))
    val envPage = new EnvironmentPage(this, master.conf)
    attachPage(envPage)
    this.attachHandler(createServletHandler("/environment",
      (request: HttpServletRequest) => envPage.render(request),
      master.conf))
    attachPage(masterPage)
    addStaticHandler(MasterWebUI.STATIC_RESOURCE_DIR)
    addRenderLogHandler(this, master.conf)
    // These endpoints change state, so they require the per-UI CSRF token that MasterPage
    // embeds in the forms it renders. /workers/kill is deliberately not guarded this way:
    // it has no form, it is a documented endpoint operators call directly, and a caller
    // with no token could not send one. It stays gated by POST, modify ACLs and
    // spark.master.ui.decommission.allow.mode.
    if (killEnabled) {
      attachHandler(createRedirectHandler(
        "/app/kill", "/", masterPage.handleAppKillRequest, httpMethods = Set("POST"),
        csrfToken = Some(csrfToken)))
      attachHandler(createRedirectHandler(
        "/driver/kill", "/", masterPage.handleDriverKillRequest, httpMethods = Set("POST"),
        csrfToken = Some(csrfToken)))
    }
    if (holdEnabled) {
      attachHandler(createRedirectHandler(
        "/app/hold", "/", masterPage.handleAppHoldRequest, httpMethods = Set("POST"),
        csrfToken = Some(csrfToken)))
      attachHandler(createRedirectHandler(
        "/app/resume", "/", masterPage.handleAppResumeRequest, httpMethods = Set("POST"),
        csrfToken = Some(csrfToken)))
    }
    if (decommissionEnabled) {
      attachHandler(createServletHandler("/workers/kill", new HttpServlet {
        override def doPost(req: HttpServletRequest, resp: HttpServletResponse): Unit = {
          if (!master.securityMgr.checkModifyPermissions(req.getRemoteUser)) return
          val hostnames: Seq[String] = Option(req.getParameterValues("host"))
            .getOrElse(Array[String]()).toImmutableArraySeq
          if (!isDecommissioningRequestAllowed(req)) {
            resp.sendError(HttpServletResponse.SC_FORBIDDEN)
          } else {
            val removedWorkers = masterEndpointRef.askSync[Integer](
              DecommissionWorkersOnHosts(hostnames))
            logInfo(log"Decommissioning of hosts ${MDC(HOSTS, hostnames)}" +
              log" decommissioned ${MDC(NUM_REMOVED_WORKERS, removedWorkers)} workers")
            if (removedWorkers > 0) {
              resp.setStatus(HttpServletResponse.SC_OK)
            } else if (removedWorkers == 0) {
              resp.sendError(HttpServletResponse.SC_NOT_FOUND)
            } else {
              // We shouldn't even see this case.
              resp.setStatus(HttpServletResponse.SC_INTERNAL_SERVER_ERROR)
            }
          }
        }
      }, ""))
    }
  }

  def addProxy(): Unit = {
    val reverseProxyUrl = master.conf.get(UI_REVERSE_PROXY_URL).getOrElse("")
    val proxyRedirectUri = master.conf.get(PROXY_REDIRECT_URI)
    val rewriteRedirect = master.conf.get(UI_REVERSE_PROXY_REWRITE_REDIRECT_ENABLED)
    val handler = createProxyHandler(
      idToUiAddress, reverseProxyUrl, proxyRedirectUri, rewriteRedirect)
    attachHandler(handler)
  }

  def idToUiAddress(id: String): Option[String] = {
    val state = masterEndpointRef.askSync[MasterStateResponse](RequestMasterState)
    val maybeWorkerUiAddress = state.workers.find(_.id == id).map(_.webUiAddress)
    val maybeAppUiAddress = state.activeApps.find(_.id == id).map(_.desc.appUiUrl)

    maybeWorkerUiAddress.orElse(maybeAppUiAddress)
  }

  private def isLocal(address: InetAddress): Boolean = {
    if (address.isAnyLocalAddress || address.isLoopbackAddress) {
      return true
    }
    try {
      NetworkInterface.getByInetAddress(address) != null
    } catch {
      case _: SocketException => false
    }
  }

  private def isDecommissioningRequestAllowed(req: HttpServletRequest): Boolean = {
    decommissionAllowMode match {
      case "ALLOW" => true
      case "LOCAL" => isLocal(InetAddress.getByName(req.getRemoteAddr))
      case _ => false
    }
  }

}

private[master] object MasterWebUI {
  private val STATIC_RESOURCE_DIR = SparkUI.STATIC_RESOURCE_DIR
}
