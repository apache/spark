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

import org.apache.spark.internal.Logging
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.analysis.UnsupportedOperationChecker
import org.apache.spark.sql.catalyst.optimizer.PushDownLeftSemiAntiJoin
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.internal.SQLConf

/**
 * Checks, when a new streaming query starts, whether the plan that splits its stream-stream left
 * semi joins over a streaming Union per Union input passes the output watermark check of
 * stream-stream joins, which the first micro-batch runs on the plan that it executes
 * (`STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF`, SPARK-62903). A split join evicts its state
 * by the column that its condition bounds, which is not the event time of a Union input that
 * watermarks another column, and a stateful operator after the split join, or a join between it
 * and the Union, drops late rows by the Union's column that carries the first input's watermark.
 * The query then keeps one join over the Union instead, a plan that this check does not test:
 * when one join is rejected too, the first micro-batch fails, with one join recorded.
 *
 * As [[StreamStreamJoinWatermarkDirectionStartupCheck]] does, it optimizes the analyzed plan of
 * the query with the optimizer of its micro-batches and with their configuration, and the check
 * reads only the plan's joins, their conditions, the watermarks of their inputs and the columns
 * that the plan outputs, so it gives the verdict that it gives on the plan of the first
 * micro-batch. The decision depends on the query and the configuration only, not on the sources
 * that have data in the first micro-batch.
 */
private[sql] object LeftSemiJoinSplitStartupCheck extends Logging {

  private val noCutoffErrorClass = "STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF"

  /**
   * Returns why the output watermark check rejects the plan of a new query with its stream-stream
   * left semi joins split, or None if it passes, the check is off, or the plan cannot be
   * optimized here, in which case the first micro-batch checks it.
   *
   * @param session the session of the stream, whose configuration has the split on
   * @param plan the analyzed plan of the query
   * @param startTimeMs the time at which the query starts, the batch timestamp of its first batch
   */
  def rejectionOfSplit(
      session: SparkSession,
      plan: LogicalPlan,
      startTimeMs: Long): Option[String] = {
    val sessionConf = session.sessionState.conf
    // With the legacy setting, the check only logs a warning, and the query keeps running.
    if (!sessionConf.isUnsupportedOperationCheckEnabled ||
        sessionConf.getConf(SQLConf.STREAMING_JOIN_LEGACY_ALLOW_LATE_ROW_DROP_AFTER_JOIN)) {
      return None
    }
    val conf = ExternalLookupJoinStartupCheck.startupConf(session, None)
    // A copy, so that the tags stay off the plan of the query.
    val splitPlan = plan.clone()
    PushDownLeftSemiAntiJoin.tagUnionsToSplit(splitPlan)
    StreamStreamJoinWatermarkDirectionStartupCheck.optimizeAtStart(
      session, splitPlan, conf, startTimeMs).flatMap { optimized =>
      session.withActive {
        SQLConf.withExistingConf(conf) {
          try {
            UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(optimized)
            None
          } catch {
            case e: AnalysisException if Option(e.getCondition)
                .exists(_.startsWith(noCutoffErrorClass)) =>
              Some(e.message)
          }
        }
      }
    }
  }
}
