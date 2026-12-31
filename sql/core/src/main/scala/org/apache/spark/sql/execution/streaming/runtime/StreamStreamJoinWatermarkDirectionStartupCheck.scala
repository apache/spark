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
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.execution.streaming.checkpointing.OffsetSeqMetadataBase
import org.apache.spark.sql.internal.SQLConf

/**
 * Runs the watermark direction check of stream-stream joins when the execution of a streaming
 * query starts, in the query thread before it creates its sources, so that a join that the check
 * rejects stops the query at once instead of failing its first micro-batch, which may come much
 * later. As [[ExternalLookupJoinStartupCheck]] does, it optimizes the query with the optimizer of
 * its micro-batches and with their configuration, which includes the values that the offset log
 * records for a restarted query. Every subtree without a streaming relation becomes a placeholder
 * of its output, except the lookup side of an external lookup join, which stays whole, so the
 * connector plans the lookup there. The check reads only the join's keys and conditions and the
 * watermarks of its inputs, so it gives the verdicts that it gives on the plan of a micro-batch.
 */
private[sql] object StreamStreamJoinWatermarkDirectionStartupCheck extends Logging {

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
    // The offset log does not record the unsupported operation check, and the plan's joins need
    // no conf, so the gates read the session's conf.
    if (!session.sessionState.conf.isUnsupportedOperationCheckEnabled ||
        !UnsupportedOperationChecker.hasStreamStreamJoinWithWatermarkDirectionCheck(plan)) {
      return true
    }
    val conf = ExternalLookupJoinStartupCheck.startupConf(session, offsetLogMetadata)
    // This repeats the optimization of ExternalLookupJoinStartupCheck on the same plan, on
    // purpose: sharing its plan would make this verdict depend on a preparation that another
    // check owns.
    val optimized = optimizeAtStart(session, plan, conf,
      offsetLogMetadata.map(_.batchTimestampMs).getOrElse(startTimeMs))
    session.withActive {
      SQLConf.withExistingConf(conf) {
        optimized.foreach(UnsupportedOperationChecker.checkStreamStreamJoinWatermarkDirection)
        optimized.isDefined
      }
    }
  }

  /**
   * Optimizes the analyzed plan of the query as its first micro-batch does, with the optimizer of
   * its micro-batches and `conf`, the configuration that [[ExternalLookupJoinStartupCheck]]
   * `.startupConf` gives, and `batchTimestampMs` as the batch timestamp. Returns None, and logs
   * why, if the optimization fails.
   */
  private[sql] def optimizeAtStart(
      session: SparkSession,
      plan: LogicalPlan,
      conf: SQLConf,
      batchTimestampMs: Long): Option[LogicalPlan] = {
    session.withActive {
      SQLConf.withExistingConf(conf) {
        try {
          val normalized = QueryExecution.normalize(
            session, MicroBatchExecution.withBatchTimestamp(plan, batchTimestampMs))
          Some(session.sessionState.optimizer.execute(
            StreamingV2ScanPushDown.forStartup(normalized, withStartupValues = false)))
        } catch {
          case NonFatal(e) =>
            logInfo("Could not optimize the streaming query when it starts to check it. Its " +
              "first micro-batch checks it.", e)
            None
        }
      }
    }
  }
}
