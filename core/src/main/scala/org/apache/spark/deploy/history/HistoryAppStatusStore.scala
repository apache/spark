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

package org.apache.spark.deploy.history

import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.executor.ExecutorLogUrlHandler
import org.apache.spark.internal.Logging
import org.apache.spark.internal.config.History._
import org.apache.spark.status.AppStatusStore
import org.apache.spark.status.api.v1
import org.apache.spark.util.kvstore.KVStore

private[spark] class HistoryAppStatusStore(
    conf: SparkConf,
    store: KVStore)
  extends AppStatusStore(store, None) with Logging {

  private val appInfo = super.applicationInfo()

  private val applicationCompleted = appInfo.attempts.nonEmpty && appInfo.attempts.head.completed

  private val logUrlPattern: Option[String] = {
    if (applicationCompleted || conf.get(APPLY_CUSTOM_EXECUTOR_LOG_URL_TO_INCOMPLETE_APP)) {
      conf.get(CUSTOM_EXECUTOR_LOG_URL)
    } else {
      None
    }
  }

  // If set, the custom driver log url replaces the custom executor log url for the driver, even
  // if it is not applied to this application (an incomplete application with
  // spark.history.custom.driver.log.url.applyIncompleteApplication set to false).
  private val isCustomDriverLogUrlSet: Boolean = conf.get(CUSTOM_DRIVER_LOG_URL).isDefined

  private val driverLogUrlPattern: Option[String] = {
    if (applicationCompleted || conf.get(APPLY_CUSTOM_DRIVER_LOG_URL_TO_INCOMPLETE_APP)) {
      conf.get(CUSTOM_DRIVER_LOG_URL)
    } else {
      None
    }
  }

  private val hasCustomLogUrlPattern: Boolean =
    logUrlPattern.nonEmpty || driverLogUrlPattern.nonEmpty

  private val logUrlHandler = new ExecutorLogUrlHandler(logUrlPattern)

  private val driverLogUrlHandler = new ExecutorLogUrlHandler(driverLogUrlPattern)

  override def executorList(activeOnly: Boolean): Seq[v1.ExecutorSummary] = {
    val execList = super.executorList(activeOnly)
    if (hasCustomLogUrlPattern) {
      execList.map(replaceLogUrls)
    } else {
      execList
    }
  }

  override def executorSummary(executorId: String): v1.ExecutorSummary = {
    val execSummary = super.executorSummary(executorId)
    if (hasCustomLogUrlPattern) {
      replaceLogUrls(execSummary)
    } else {
      execSummary
    }
  }

  private def replaceLogUrls(exec: v1.ExecutorSummary): v1.ExecutorSummary = {
    val newLogUrlMap = if (isCustomDriverLogUrlSet && SparkContext.isDriver(exec.id)) {
      // Not every cluster manager records log urls for the driver, and driver attributes are only
      // recorded together with them. APP_ID from the application info is provided only if the
      // driver recorded no log urls, so that log urls the cluster manager recorded (e.g. in YARN or
      // standalone cluster mode) are never replaced by a link that only the application ID could
      // fill. Recorded attributes always take precedence over the provided APP_ID.
      val attributes = if (exec.executorLogs.isEmpty) {
        Map("APP_ID" -> appInfo.id) ++ exec.attributes
      } else {
        exec.attributes
      }
      driverLogUrlHandler.applyPattern(exec.executorLogs, attributes)
    } else {
      logUrlHandler.applyPattern(exec.executorLogs, exec.attributes)
    }
    replaceExecutorLogs(exec, newLogUrlMap)
  }

  private def replaceExecutorLogs(
      source: v1.ExecutorSummary,
      newExecutorLogs: Map[String, String]): v1.ExecutorSummary = {
    new v1.ExecutorSummary(source.id, source.hostPort, source.isActive, source.rddBlocks,
      source.memoryUsed, source.diskUsed, source.totalCores, source.maxTasks, source.activeTasks,
      source.failedTasks, source.completedTasks, source.totalTasks, source.totalDuration,
      source.totalGCTime, source.totalInputBytes, source.totalShuffleRead,
      source.totalShuffleWrite, source.isBlacklisted, source.maxMemory, source.addTime,
      source.removeTime, source.removeReason, newExecutorLogs, source.memoryMetrics,
      source.blacklistedInStages, source.peakMemoryMetrics, source.attributes, source.resources,
      source.resourceProfileId, source.isExcluded, source.excludedInStages)
  }

}
