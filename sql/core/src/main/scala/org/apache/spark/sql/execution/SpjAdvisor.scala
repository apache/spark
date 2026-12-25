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

package org.apache.spark.sql.execution

import org.apache.spark.sql.catalyst.trees.TreeNodeTag

/**
 * One structured reason why a storage-partitioned join (SPJ) was a candidate for a join but was
 * not applied, so the join fell back to a shuffle.
 *
 * A repair is named only where the decision code knows the cause with certainty. Where the cause
 * is connector-side and Spark core cannot know it, `repair` is `None` and renders as "unknown":
 * the advisor never guesses a fix.
 *
 * @param code         a stable, greppable identifier for the failed gating condition
 * @param side         which join side the reason is about, when it is side specific
 * @param explanation  a plain-language description of what the planner observed
 * @param repair       a certain, actionable fix (a config key), or `None` when the cause is not
 *                     knowable from the plan
 */
case class SpjReason(
    code: String,
    side: Option[String],
    explanation: String,
    repair: Option[String])

/**
 * A single-slot, first-write-wins sink for the one reason a join's SPJ decision produces.
 *
 * `EnsureRequirements` evaluates the SPJ gating conditions in order and returns at the first one
 * that fails, so a join has exactly one reason it was not applied. The first write wins, so an
 * outer gate's reason is never overwritten by an inner re-check.
 */
class SpjReasonSink {
  private var recorded: Option[SpjReason] = None
  def record(reason: => SpjReason): Unit = if (recorded.isEmpty) recorded = Some(reason)
  def reason: Option[SpjReason] = recorded
}

/**
 * Diagnostic support for storage-partitioned joins.
 *
 * The rejecting code in `EnsureRequirements` is the single source of truth: it records a reason at
 * the exact point it decides not to apply SPJ, so the reason can never drift from the real logic.
 * The reason rides the plan as node metadata on the join node, via [[SPJ_NOT_APPLIED_TAG]], and is
 * rendered in a "Storage-partitioned join not applied" section of `EXPLAIN FORMATTED` by
 * `BaseJoinExec.verboseStringWithOperatorId`.
 *
 * It never changes which physical plan is chosen, and it does not emit per-query logs by default
 * (the fallback is recorded at `logDebug`). It is gated by
 * `spark.sql.sources.v2.bucketing.spjAdvisor.enabled`.
 */
object SpjAdvisor {

  /**
   * Tag attached by `EnsureRequirements` to a join physical node when a storage-partitioned join
   * was a candidate but was not applied. Carries the structured reason for the fallback.
   */
  val SPJ_NOT_APPLIED_TAG: TreeNodeTag[SpjReason] =
    TreeNodeTag[SpjReason]("spjNotApplied")

  // Reason codes. Kept as constants so tests and consumers share one spelling.
  val NOT_KEY_GROUPED = "NOT_KEY_GROUPED"
  val KEYS_INCOMPATIBLE = "KEYS_INCOMPATIBLE"
  val PUSHDOWN_DISABLED = "PUSHDOWN_DISABLED"
  val PARTITION_KEYS_NOT_PRESERVED = "PARTITION_KEYS_NOT_PRESERVED"

  private val pushPartValuesKey = "spark.sql.sources.v2.bucketing.pushPartValues.enabled"

  // Reason builders. Text lives here so the EXPLAIN annotation never drifts.

  /**
   * One side advertises a key-grouped partitioning over the join keys and the other does not. The
   * precise cause on the deficient side (not a DSv2 source, a partition transform that does not
   * cover the join keys, v2 bucketing disabled at the scan, and so on) is connector-side, so Spark
   * core reports no repair.
   */
  def notKeyGrouped(side: String): SpjReason = SpjReason(
    NOT_KEY_GROUPED,
    Some(side),
    s"The $side side does not advertise a storage partitioning that covers the join keys, while " +
      "the other side does. A storage-partitioned join needs both sides key grouped on the join " +
      "keys.",
    None)

  /**
   * Both sides advertise a key-grouped partitioning, but no pair of their partition transforms
   * agrees on the join keys. Whether a schema or config change could reconcile them depends on the
   * connector's transforms and the user's intent, so Spark core reports no repair.
   */
  def keysIncompatible: SpjReason = SpjReason(
    KEYS_INCOMPATIBLE,
    None,
    "Both sides advertise a storage partitioning, but no pair of their partition transforms " +
      "agrees on the join keys (for example different transforms, or bucket counts that cannot " +
      "be reconciled), so the partitions cannot be matched without a shuffle.",
    None)

  /**
   * Both sides agree on the partition transform but their partition value sets differ, and the
   * partition-value pushdown that would reconcile them is disabled. This is the one case where the
   * decision code knows the exact config to flip, so a repair is named.
   */
  def pushdownDisabled: SpjReason = SpjReason(
    PUSHDOWN_DISABLED,
    None,
    "Both sides agree on the partition transform, but their partition value sets differ and " +
      "partition-value pushdown is disabled, so Spark cannot reconcile the value sets without a " +
      "shuffle.",
    Some(s"Set $pushPartValuesKey to true."))

  /**
   * Both sides initially agreed on a partition transform and key set, but after the merged
   * partition values were pushed in, at least one side no longer declares the same partition keys
   * (its regrouped layout pins undeclared rows to `hash(key) % numPartitions`), so the pairing
   * could not be committed and a shuffle was inserted. Whether a schema or layout change could fix
   * it is connector-side, so Spark core names no repair.
   */
  def partitionKeysNotPreserved: SpjReason = SpjReason(
    PARTITION_KEYS_NOT_PRESERVED,
    None,
    "Both sides initially agreed on a storage partitioning, but after regrouping onto the merged " +
      "partition values at least one side no longer declares the same partition keys, so Spark " +
      "could not complete the storage-partitioned join without a shuffle.",
    None)

  /** Renders a reason for `EXPLAIN FORMATTED`. */
  def format(reason: SpjReason): String = {
    val sideStr = reason.side.map(s => s" ($s)").getOrElse("")
    val repairStr = reason.repair.getOrElse(
      "unknown (the cause is connector-side; Spark core cannot determine it)")
    s"[${reason.code}$sideStr] ${reason.explanation} Repair: $repairStr"
  }
}
