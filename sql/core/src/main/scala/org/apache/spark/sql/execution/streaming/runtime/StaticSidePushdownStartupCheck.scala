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
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans.LeftSemi
import org.apache.spark.sql.catalyst.plans.logical.{Join, LateralJoin, LogicalPlan}
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.internal.SQLConf

/**
 * Decides, when a new streaming query starts, whether it keeps a stream-stream left semi join
 * above the stream-static join below it, which outputs each left row once, or keeps the earlier
 * plan that moves the join onto the static side, which can output a left row again in every
 * micro-batch in which the right input has its key (SPARK-63326).
 *
 * Keeping the join above leaves a stream-stream join, which `StreamingJoinStrategy` plans only
 * if it has an equality between its inputs, and the optimizer can fold the columns that the
 * equality reads into constants and move it into a filter. This check optimizes the plan with
 * the join kept above, with the optimizer of the micro-batches and their configuration, and
 * looks for a stream-stream join without an equality in the result. If it has one, and the
 * earlier plan has none, the query keeps the earlier plan, and logs why. If the optimization
 * fails, or neither plan can be planned, the query keeps the earlier plan too, as it runs on
 * Spark 4.4. The query records the decision in the offset log as
 * `canPushStatefulJoinToStaticSide`, and the rule follows only that value, so the plan of a
 * micro-batch, which can differ, for example when a cache entry replaces a static subtree, does
 * not change the stateful join. A restarted query keeps its recorded value.
 */
private[sql] object StaticSidePushdownStartupCheck extends Logging {

  /**
   * Whether the query keeps the earlier plan, with the join moved onto the static side.
   *
   * @param session the session of the stream, whose configuration keeps the join above
   * @param plan the analyzed plan of the query
   * @param startTimeMs the time at which the query starts, the batch timestamp of its first batch
   */
  def keepsEarlierPlan(session: SparkSession, plan: LogicalPlan, startTimeMs: Long): Boolean = {
    if (!hasSemiJoinOverStreamStaticJoin(InlineCTE(alwaysInline = true).apply(plan))) {
      return false
    }
    val keepAbove = ExternalLookupJoinStartupCheck.startupConf(session, None)
    keepAbove.setConf(SQLConf.CAN_PUSH_STATEFUL_JOIN_TO_STATIC_SIDE, false)
    optimizeAtStart(session, plan, keepAbove, startTimeMs) match {
      case None =>
        logInfo("Could not optimize the streaming query when it starts to check whether it " +
          "can keep a stream-stream left semi join above a stream-static join. It keeps the " +
          "earlier plan.")
        true
      case Some(optimized) if canPlan(optimized) => false
      case Some(_) =>
        val earlier = ExternalLookupJoinStartupCheck.startupConf(session, None)
        earlier.setConf(SQLConf.CAN_PUSH_STATEFUL_JOIN_TO_STATIC_SIDE, true)
        val earlierCanRun = optimizeAtStart(session, plan, earlier, startTimeMs).exists(canPlan)
        if (earlierCanRun) {
          logWarning(log"The plan that keeps a stream-stream left semi join above a " +
            log"stream-static join has a stream-stream join without an equality between its " +
            log"inputs, which cannot be planned, as the optimizer folds the columns of its " +
            log"equalities into constants. The query keeps the earlier plan, which moves the " +
            log"join onto the static side and can output a left row again in every " +
            log"micro-batch in which the right input has its key.")
        } else {
          logInfo("Neither the plan that keeps a stream-stream left semi join above a " +
            "stream-static join nor the earlier plan can be planned. The query keeps the " +
            "earlier plan.")
        }
        true
    }
  }

  /**
   * Optimizes the analyzed plan of the query as its first micro-batch does, with the optimizer of
   * its micro-batches and `conf`, and with its static subtrees, which the optimizer folds, so
   * that the columns that they define as constants show. No cache entry replaces a static
   * subtree: the plan of a micro-batch applies the cache, which can change after the query
   * starts, and the decision does not depend on it. Returns None, and logs why, if the
   * optimization fails.
   */
  private def optimizeAtStart(
      session: SparkSession,
      plan: LogicalPlan,
      conf: SQLConf,
      batchTimestampMs: Long): Option[LogicalPlan] = {
    session.withActive {
      SQLConf.withExistingConf(conf) {
        try {
          val normalized = QueryExecution.normalize(
            session, MicroBatchExecution.withBatchTimestamp(plan, batchTimestampMs))
          Some(session.sessionState.optimizer.execute(normalized))
        } catch {
          case NonFatal(e) =>
            logInfo("Could not optimize the streaming query when it starts.", e)
            None
        }
      }
    }
  }

  /** Whether the plan has a stream-stream left semi join over a join, or a subquery. */
  private def hasSemiJoinOverStreamStaticJoin(plan: LogicalPlan): Boolean = plan.exists {
    case j @ Join(left, _, LeftSemi, _, _) if j.isStateful =>
      left.exists {
        case _: Join | _: LateralJoin => true
        case p => p.expressions.exists(_.exists(_.isInstanceOf[SubqueryExpression]))
      }
    case _ => false
  }

  /** Whether `StreamingJoinStrategy` can plan every stream-stream join of the plan. */
  private def canPlan(optimized: LogicalPlan): Boolean = !optimized.exists {
    case j: Join => j.left.isStreaming && j.right.isStreaming &&
      ExtractEquiJoinKeys.unapply(j).isEmpty
    case _ => false
  }
}
