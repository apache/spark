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

package org.apache.spark.sql.execution.exchange

import java.util.concurrent.atomic.AtomicBoolean

import org.apache.spark.SparkEnv
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.{CLASS_NAME, CONFIG, CONFIG2}
import org.apache.spark.internal.config
import org.apache.spark.shuffle.local.pipelined.PipelinedChannelShuffleManager
import org.apache.spark.sql.execution.{CoalesceExec, CollectLimitExec, CollectTailExec, DeserializeToObjectExec, ExternalRDDScanExec, RDDScanExec, SparkPlan, TakeOrderedAndProjectExec}
import org.apache.spark.sql.execution.adaptive.QueryStageExec
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.joins.CartesianProductExec
import org.apache.spark.sql.execution.python.AttachDistributedSequenceExec
import org.apache.spark.sql.internal.SQLConf

/**
 * Shared environment gate for the two pipelined-shuffle enabling rules
 * ([[EnablePipelinedShuffle]] non-AQE and `AQEEnablePipelinedShuffle` under AQE). This is a
 * correctness requirement for laptop mode. Both rules rely on the in-process channel's support
 * for partial reads. It passes row references between threads and requests detached records so
 * SQL copies a producer's reusable row before enqueueing it. `StreamingShuffleWriter.write`
 * serializes each record into its Netty `ByteBuf` (`SerializationStream.writeValue` and `flush`)
 * before advancing the input iterator, so `StreamingShuffleManager`'s
 * `requiresDetachedRecords = false` is safe even when upstream operators reuse an `UnsafeRow`.
 * The opt-in flag alone cannot select the channel manager. The check for the active manager
 * lives here rather than being copy-pasted into each `apply` (where the two could drift and split
 * AQE vs non-AQE behavior). Each rule keeps only its own plan-shape logic.
 * Distributed batch shares the capacity check and exchange rewrite and checks for RPC separately.
 */
private[sql] object PipelinedShuffleEligibility extends Logging {

  // Reuse is a leaf. Placement policies see the actual exchange and its id, not the alias.
  object Shuffle {
    def unapply(plan: SparkPlan): Option[ShuffleExchangeLike] = plan match {
      case s: ShuffleExchangeLike => Some(s)
      case ReusedExchangeExec(_, s: ShuffleExchangeLike) => Some(s)
      case _ => None
    }
  }

  def isPipelined(s: ShuffleExchangeLike): Boolean = s match {
    case e: ShuffleExchangeExec => e.pipelined
    case _ => false
  }

  // Only Spark's exchange supports withPipelinedShuffle. Never mark just the known subset
  // of a mixed group, or a reused producer with multiple readers.
  def unsupportedShuffle(plan: SparkPlan): Boolean = plan match {
    case _: ReusedExchangeExec => true
    case s: ShuffleExchangeLike => s.getClass != classOf[ShuffleExchangeExec]
    case _ => false
  }

  // The flag/manager mismatch is a start-up misconfiguration, so warn once per JVM rather than on
  // every query planned in the session.
  private val mismatchWarned = new AtomicBoolean(false)

  /**
   * Operators that cannot safely consume a bounded, single-reader channel, including those
   * that can persist a channel reader.
   */
  def isUnsupportedConsumer(plan: SparkPlan): Boolean = plan match {
    case _: CoalesceExec | _: CartesianProductExec | _: DeserializeToObjectExec |
        _: CollectLimitExec | _: CollectTailExec | _: TakeOrderedAndProjectExec => true
    // Caching can persist a shuffle reader before zipWithIndex submits its counting job.
    // Use cache intent so eligibility does not depend on a mutable pandas-on-Spark setting.
    case a: AttachDistributedSequenceExec if a.cache => true
    case _ => false
  }

  /**
   * Estimate the complete group's task demand without executing or materializing the plan.
   * Each exchange contributes its producer width; the root contributes the consumer width.
   * Unknown widths conservatively retain regular execution. The scheduler still checks actual
   * RDD widths and free slots at submission, including contention from other jobs.
   */
  def fitsLocalCapacity(plan: SparkPlan, candidates: Set[Int]): Boolean = {
    val exchanges = plan.collect {
      case s: ShuffleExchangeExec if s.pipelined || candidates.contains(s.id) => s
    }.groupBy(_.id).values.map(_.head).toSeq
    val widths = plan.outputPartitioning.numPartitions +:
      exchanges.map(_.child.outputPartitioning.numPartitions)
    fitsCapacity(plan, widths)
  }

  def capacityRejectionReason(plan: SparkPlan, widths: Seq[Int]): Option[String] = {
    val sc = plan.session.sparkContext
    val slots = sc.maxNumConcurrentTasks(sc.resourceProfileManager.defaultResourceProfile)
    val demand = widths.map(_.toLong).sum
    if (!widths.forall(_ > 0)) {
      Some(s"non-positive stage width in [${widths.mkString(", ")}]")
    } else if (demand > slots) {
      Some(s"estimated stage widths [${widths.mkString(", ")}] ($demand tasks) exceed " +
        s"$slots task slots")
    } else {
      None
    }
  }

  def fitsCapacity(plan: SparkPlan, widths: Seq[Int]): Boolean = {
    val rejected = capacityRejectionReason(plan, widths)
    rejected.foreach { reason =>
      logDebug(s"Pipelined shuffle: $reason; retaining regular shuffles.")
    }
    rejected.isEmpty
  }

  /** Visit original node IDs before rebuilding nested exchanges. */
  def markExchanges(plan: SparkPlan)(selected: ShuffleExchangeExec => Boolean): SparkPlan = {
    plan.transformDown {
      case s: ShuffleExchangeExec
          if !s.pipelined && s.shuffleOrigin != ORDERED_LIMIT && selected(s) =>
        s.withPipelinedShuffle
    }
  }

  /**
   * Whether the pipelined channel transport may be used for `plan` at all, independent of plan
   * shape. Requires: the opt-in flag on; single-executor local mode (the in-process channel
   * transport needs producer and consumer in one JVM); and the configured incremental manager
   * actually being the in-process channel manager. Returns false (with a DEBUG diagnostic) when
   * any gate fails, so the caller leaves the plan regular.
   */
  def enabled(plan: SparkPlan, conf: SQLConf): Boolean = {
    if (!conf.localPipelinedShuffleEnabled) {
      return false
    }
    if (plan.session == null || !plan.session.sparkContext.isLocal) {
      return false
    }
    // Batch only. `IncrementalExecution.preparations` inherits QueryExecution's list, so without
    // this gate a streaming plan would be rewritten here: every micro-batch exchange (the
    // state-store shuffles, the static side of a stream-static join) would be flipped to pipelined
    // BEFORE `MarkPipelinedShuffleForRealTimeMode` runs. That contradicts what the Real-Time Mode
    // rule deliberately does -- it leaves the static side regular, because pulling it into the gang
    // would demand slots for stages that must instead finish first, failing admission. Streaming
    // marks its own pipelined boundaries; this opt-in batch path must not pre-empt that decision.
    // (`logicalLink.exists(_.isStreaming)` is the same signal InsertAdaptiveSparkPlan uses to keep
    // AQE off streaming plans.)
    // Dataset.rdd exposes arbitrary consumers beyond the SQL plan, including RDD shuffles,
    // multi-partition reads and repeated reads of the same partition. Cached inputs also hide
    // shuffle lineage: cache hits skip those readers, while misses may require regular stages.
    // RDD scans can hide arbitrary shuffle lineage and sharing outside the SQL plan as well.
    def hasUnsupportedBoundary(p: SparkPlan): Boolean = p match {
      case _: DeserializeToObjectExec | _: InMemoryTableScanExec |
          _: RDDScanExec | _: ExternalRDDScanExec[_] => true
      case q: QueryStageExec => hasUnsupportedBoundary(q.plan)
      case r: ReusedExchangeExec => hasUnsupportedBoundary(r.child)
      case other => other.children.exists(hasUnsupportedBoundary)
    }
    if (hasUnsupportedBoundary(plan)) return false
    if (plan.exists(_.logicalLink.exists(_.isStreaming))) {
      logDebug("Pipelined shuffle: the plan is a streaming plan; leaving it to the streaming " +
        "engine's own pipelined-shuffle marking.")
      return false
    }
    if (!SparkEnv.get.pipelinedShuffleManager.isInstanceOf[PipelinedChannelShuffleManager]) {
      // WARN, not DEBUG, and once per JVM: the user asked for this feature and is silently not
      // getting it, which no plan or metric reveals. The flag alone cannot select the transport --
      // the manager is a separate, start-up-only config -- so the mismatch is a misconfiguration
      // the user has to act on, unlike the plan-shape fallbacks (reuse, coalesce) which are normal
      // outcomes and stay at DEBUG.
      if (mismatchWarned.compareAndSet(false, true)) {
        logWarning(log"${MDC(CONFIG, SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED.key)} is enabled " +
          log"but ${MDC(CONFIG2, config.SHUFFLE_MANAGER_INCREMENTAL.key)} is not the in-process " +
          log"channel manager, so no shuffle will be pipelined. Set it to " +
          log"${MDC(CLASS_NAME, classOf[PipelinedChannelShuffleManager].getName)} to enable the " +
          log"feature, or unset the SQL flag to silence this warning.")
      }
      return false
    }
    true
  }
}
