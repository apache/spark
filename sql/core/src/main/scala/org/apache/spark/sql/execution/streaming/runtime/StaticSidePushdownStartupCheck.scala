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
import org.apache.spark.internal.LogKeys.ANALYSIS_ERROR
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.analysis.{MultiInstanceRelation, UnsupportedOperationChecker}
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.catalyst.expressions.{Attribute, SubqueryExpression}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans.LeftSemi
import org.apache.spark.sql.catalyst.plans.logical.{Join, LateralJoin, LeafNode, LogicalPlan, Statistics}
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.SQLConf

/**
 * Decides, when a new streaming query starts, whether it keeps a stream-stream left semi join
 * above the stream-static join below it, which outputs each left row once, or keeps the earlier
 * plan that moves the join onto the static side, which can output a left row again in every
 * micro-batch in which the right input has its key (SPARK-63326).
 *
 * Keeping the join above leaves a stream-stream join, which `StreamingJoinStrategy` plans only
 * if it has an equality between its inputs, and the optimizer can fold the columns that the
 * equality reads into constants and move it into a filter. It also makes the semi join an
 * operator that drops late rows, which the output watermark check of the first micro-batch
 * (`STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF`) can reject, where the earlier plan runs.
 * This check optimizes the plan with the join kept above, with the optimizer of the
 * micro-batches and their configuration, looks for a stream-stream join without an equality in
 * the result, and runs the output watermark check on it. If either rejects it, the query keeps
 * the earlier plan, and logs a warning that says why. If the optimization fails, the query keeps
 * the earlier plan too, as it runs on Spark 4.4, and logs a warning with the cause. The query
 * records the decision in the offset log as `canPushStatefulJoinToStaticSide`, and the rule
 * follows only that value, so the plan of a micro-batch, which can differ, for example when a
 * cache entry replaces a static subtree, does not change the stateful join. A restarted query
 * keeps its recorded value.
 *
 * The optimization keeps the operators of the static subtrees, and replaces only their leaf
 * relations of catalogs and connectors with placeholders of the same output: the decision needs
 * the constants that those operators define, which a placeholder of a whole subtree, as the
 * other start-time checks use, would hide, but not the scans, whose building and partition
 * listing the check leaves to the micro-batches. No cache entry replaces a subtree.
 */
private[sql] object StaticSidePushdownStartupCheck extends Logging {

  /**
   * Whether the query keeps the earlier plan, with the join moved onto the static side.
   *
   * @param session the session of the stream, whose configuration keeps the join above
   * @param plan the analyzed plan of the query
   * @param startTimeMs the time at which the query starts, used as the batch timestamp
   *                    of a first batch
   */
  def keepsEarlierPlan(session: SparkSession, plan: LogicalPlan, startTimeMs: Long): Boolean = {
    if (!hasSemiJoinOverStreamStaticJoin(InlineCTE(alwaysInline = true).apply(plan))) {
      return false
    }
    val keepAbove = startupConfKeepingJoinAbove(session)
    optimizeAtStart(session, plan, keepAbove, startTimeMs) match {
      case None => true
      case Some(optimized) if !canPlan(optimized) =>
        logWarning(log"The plan that keeps a stream-stream left semi join above a " +
          log"stream-static join has a stream-stream join without an equality between its " +
          log"inputs, which cannot be planned: the condition of the semi join has none, or the " +
          log"optimizer folded the columns of its equalities into constants and moved them " +
          log"into a filter. The query keeps the earlier plan, which moves the join onto the " +
          log"static side and can output a left row again in every micro-batch in which the " +
          log"right input has its key. If that plan has no equality between its inputs either, " +
          log"the first micro-batch fails with the planner's error.")
        true
      case Some(optimized) =>
        outputWatermarkRejection(session, optimized, keepAbove) match {
          case Some(reason) =>
            logWarning(log"The plan that keeps a stream-stream left semi join above a " +
              log"stream-static join fails the check of the output watermark of stream-stream " +
              log"joins that the first micro-batch runs: ${MDC(ANALYSIS_ERROR, reason)}. The " +
              log"query keeps the earlier plan, which moves the join onto the static side and " +
              log"can output a left row again in every micro-batch in which the right input " +
              log"has its key.")
            true
          case None => false
        }
    }
  }

  /**
   * The plan of the query that keeps the join above, optimized as its first micro-batch does,
   * without the scans of its static subtrees, or None if the optimization fails. Visible for
   * tests.
   */
  private[sql] def optimizedKeepingJoinAbove(
      session: SparkSession,
      plan: LogicalPlan,
      startTimeMs: Long): Option[LogicalPlan] = {
    optimizeAtStart(session, plan, startupConfKeepingJoinAbove(session), startTimeMs)
  }

  private def startupConfKeepingJoinAbove(session: SparkSession): SQLConf = {
    val keepAbove = ExternalLookupJoinStartupCheck.startupConf(session, None)
    keepAbove.setConf(SQLConf.CAN_PUSH_STATEFUL_JOIN_TO_STATIC_SIDE, false)
    keepAbove
  }

  /**
   * Why the output watermark check of stream-stream joins, which the first micro-batch runs,
   * rejects `optimized`, or None if it accepts it, or does not run: with the legacy setting that
   * lets a join drop late rows, or with the unsupported operation check off, it does not reject.
   */
  private def outputWatermarkRejection(
      session: SparkSession,
      optimized: LogicalPlan,
      conf: SQLConf): Option[String] = {
    if (!conf.isUnsupportedOperationCheckEnabled ||
        conf.getConf(SQLConf.STREAMING_JOIN_LEGACY_ALLOW_LATE_ROW_DROP_AFTER_JOIN)) {
      return None
    }
    session.withActive {
      SQLConf.withExistingConf(conf) {
        try {
          UnsupportedOperationChecker.checkStreamStreamJoinOutputWatermark(optimized)
          None
        } catch {
          case e: AnalysisException if Option(e.getCondition)
              .exists(_.startsWith("STREAM_STREAM_JOIN_OUTPUT_WATERMARK_NO_CUTOFF")) =>
            Some(e.message)
        }
      }
    }
  }

  /**
   * Optimizes the analyzed plan of the query as its first micro-batch does, with the optimizer of
   * its micro-batches and `conf`, and with the operators of its static subtrees, which the
   * optimizer folds, so that the columns that they define as constants show. The leaf relations of
   * catalogs and connectors of those subtrees are placeholders of the same output, so that the
   * scans are neither built nor planned. No cache entry replaces a static subtree: the plan of a
   * micro-batch applies the cache, which can change after the query starts, and the decision does
   * not depend on it. Returns None, and logs a warning with the cause, if the optimization fails.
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
          Some(session.sessionState.optimizer.execute(withoutStaticScans(normalized)))
        } catch {
          case NonFatal(e) =>
            logWarning("Could not optimize the streaming query when it starts, to check " +
              "whether it can keep a stream-stream left semi join above a stream-static join. " +
              "The query keeps the earlier plan, which moves the join onto the static side and " +
              "can output a left row again in every micro-batch in which the right input has " +
              "its key.", e)
            None
        }
      }
    }
  }

  // Replaces the leaf relations of catalogs and connectors that are not streaming, also in the
  // plans of subqueries, with a placeholder of the same output. A local collection, a range and a
  // reference to a CTE stay: the optimizer builds no scan for them.
  private def withoutStaticScans(plan: LogicalPlan): LogicalPlan = plan.transformUpWithSubqueries {
    case leaf: LeafNode if !leaf.isStreaming && (leaf.isInstanceOf[DataSourceV2Relation] ||
        leaf.isInstanceOf[LogicalRelation] || leaf.isInstanceOf[HiveTableRelation]) =>
      StaticScan(leaf.output)
  }

  // The same attributes and nullability as the relation that it replaces.
  private case class StaticScan(output: Seq[Attribute])
    extends LeafNode with MultiInstanceRelation {
    override def newInstance(): LogicalPlan = copy(output = output.map(_.newInstance()))
    override def computeStats(): Statistics = Statistics(sizeInBytes = conf.defaultSizeInBytes)
  }

  /**
   * Whether the plan has a stream-stream left semi join over a join with a side that is not
   * streaming, a lateral join or a subquery, whose rewrite can create such a join. A join of
   * streaming sides only is never a side that the rule moves the semi join onto.
   */
  private def hasSemiJoinOverStreamStaticJoin(plan: LogicalPlan): Boolean = plan.exists {
    case j @ Join(left, _, LeftSemi, _, _) if j.isStateful =>
      left.exists {
        case join: Join => !join.left.isStreaming || !join.right.isStreaming
        case _: LateralJoin => true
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
