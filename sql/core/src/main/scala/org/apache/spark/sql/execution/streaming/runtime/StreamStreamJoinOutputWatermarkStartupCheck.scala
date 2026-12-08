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

package org.apache.spark.sql.execution.streaming.runtime

import scala.util.control.NonFatal

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.analysis.UnsupportedOperationChecker
import org.apache.spark.sql.catalyst.plans.logical.{Join, LogicalPlan}
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.execution.streaming.checkpointing.OffsetSeqMetadataBase
import org.apache.spark.sql.internal.SQLConf

/**
 * Runs the output watermark check of stream-stream joins when the execution of a streaming query
 * starts, in the query thread before it creates its sources. A micro-batch replaces each source
 * without new data by an empty relation, into which the optimizer folds the columns that the
 * input computes above it, so the check would depend on which sources have data in the first
 * micro-batch of a run. Here it reads the query as [[optimizeForStartupCheck]] optimizes it, with
 * every source still its relation.
 */
private[sql] object StreamStreamJoinOutputWatermarkStartupCheck extends Logging {

  /**
   * Checks the stream-stream joins of `plan`, and returns whether the check ran, or was not
   * needed. If the optimization fails, it returns false, and the first micro-batch of the run
   * checks the joins instead.
   *
   * @param session the session of the stream
   * @param plan the analyzed plan of the query
   * @param offsetLogMetadata the metadata of the last entry of the offset log of the query, if any
   * @param startTimeMs the time at which the query starts, the batch timestamp of a first batch
   */
  def apply(
      session: SparkSession,
      plan: LogicalPlan,
      offsetLogMetadata: Option[OffsetSeqMetadataBase],
      startTimeMs: Long): Boolean = {
    val conf = ExternalLookupJoinStartupCheck.startupConf(session, offsetLogMetadata)
    if (!conf.isUnsupportedOperationCheckEnabled || !plan.exists {
          case Join(left, right, _, _, _) => left.isStreaming && right.isStreaming
          case _ => false
        }) {
      return true
    }
    session.withActive {
      SQLConf.withExistingConf(conf) {
        val optimized = optimizeForStartupCheck(session, plan, offsetLogMetadata, startTimeMs)
        optimized.foreach(UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark)
        optimized.isDefined
      }
    }
  }

  /**
   * `plan` optimized as its micro-batches optimize it, for a check that reads it when the query
   * starts, or None, after a warning, if the optimization fails. It runs with the optimizer of the
   * micro-batches, under the configuration that the caller sets, which should be
   * [[ExternalLookupJoinStartupCheck.startupConf]], and with the batch timestamp of the last
   * batch in the offset log, if any. Every source stays its relation, as in a micro-batch in which
   * every source has new data, and every subtree without a streaming relation is a placeholder of
   * its output (see `StreamingV2ScanPushDown.forStartup`), so that its scans are not planned.
   */
  private[sql] def optimizeForStartupCheck(
      session: SparkSession,
      plan: LogicalPlan,
      offsetLogMetadata: Option[OffsetSeqMetadataBase],
      startTimeMs: Long): Option[LogicalPlan] =
    try {
      val batchTimestampMs = offsetLogMetadata.map(_.batchTimestampMs).getOrElse(startTimeMs)
      val normalized = QueryExecution.normalize(
        session, MicroBatchExecution.withBatchTimestamp(plan, batchTimestampMs))
      Some(session.sessionState.optimizer.execute(
        StreamingV2ScanPushDown.forStartup(normalized, withStartupValues = false)))
    } catch {
      case NonFatal(e) =>
        logWarning("Could not optimize the streaming query when it starts to check its " +
          "stream-stream joins. Its first micro-batch checks them.", e)
        None
    }
}
