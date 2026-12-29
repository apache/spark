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


package org.apache.spark.sql.execution.datasources.v2

import scala.collection.mutable.{ArrayBuffer, BitSet}

import org.apache.spark.SparkException
import org.apache.spark.rdd.{CoalescedRDD, PartitionCoalescer, PartitionGroup, RDD, SortedMergeCoalescedRDD}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.QueryPlan
import org.apache.spark.sql.catalyst.plans.physical.{IdentityReducer, KeyedPartitioning, KeyLayout, KeyReducer, Partitioning, PartitioningCollection, REPLICATED_FOR_JOIN, UngroupingOrigin, UnknownPartitioning}
import org.apache.spark.sql.catalyst.util.{truncatedString, InternalRowComparableWrapper}
import org.apache.spark.sql.execution.{SafeForKWayMerge, SparkPlan, SQLExecution, UnaryExecNode}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.storage.StorageLevel

/**
 * Physical operator that groups input partitions by their partition keys.
 *
 * This operator is used to coalesce partitions from bucketed/partitioned data sources
 * where multiple input partitions share the same partition key. It's commonly used in
 * storage-partitioned joins to align partitions from different sides of the join.
 *
 * Everything that says how the node was decided is `@transient`, since only the driver plans and
 * groups the partitions, through [[GroupedPartitionCoalescer]], and the executors read the
 * coalesced partitions rather than this node. The two partitionings are not, matching
 * `ShuffleExchangeExec`'s, since they are what the node claims rather than how it arrived at the
 * claim.
 *
 * @param child The child plan providing bucketed/partitioned input
 * @param grouping What this node does to the child's partitions, derived once at planning time by
 *                 `GroupPartitionsExec.apply`. See that factory for the rule about keeping it in
 *                 step with the parameters it was derived from.
 * @param plannedPartitioning What this node was planned to report, derived at planning time from
 *                            `childPartitioning` and the grouping. Same rule. Reported only while
 *                            the child still reports what it was planned over, see
 *                            `outputPartitioning`.
 * @param childPartitioning The child's partitioning this node was decided for. Kept so that a node
 *                          handed a different child can say so, and in the case class product so
 *                          that `QueryPlan.doCanonicalize` normalizes its exprIds along with
 *                          `plannedPartitioning`'s, which is what keeps the comparison meaningful.
 * @param joinKeyPositions Optional projection selecting partitioning key positions, in the order
 *                         listed, so that partitions sharing the projected key are coalesced. Used
 *                         whenever the cluster keys are a subset of the partition keys, either the
 *                         join keys of a storage-partitioned join or the `PARTITION BY` and
 *                         grouping keys of a single-child operator. A storage-partitioned join may
 *                         also list the positions in another order than the child's, to line it up
 *                         with the other side. The name is historical, the projection is not
 *                         join-specific.
 * @param numExpectedKeys Number of keys in the alignment, including zero. None for no alignment.
 * @param expectedKeySpecs Explicit reservations in key order. Empty for plain alignment, where
 *                         every key has one slot. The keys themselves live in `grouping`.
 * @param reducers Optional reducers to apply to partition keys for grouping compatibility. Kept as
 *                 reducers rather than as their display names. A name embeds the exprId of the
 *                 attribute it transforms, so it would break canonical equality the same way the
 *                 reducers do. See `doCanonicalize`.
 * @param sortedMergeOrdering When set, uses [[SortedMergeCoalescedRDD]] to perform a k-way merge
 *                            of the coalesced partitions by this ordering, preserving it
 *                            end-to-end. Set by [[EnsureRequirements]] when a parent operator
 *                            requires the ordering that this node can satisfy via sorted merge.
 *                            This is the decision, not a hint. Nothing below re-reads the config
 *                            that produced it. A node planned with the merge would otherwise
 *                            concatenate instead, and a sort-merge join above it would lose rows
 *                            (SPARK-59279). The ordering is captured from the child when the merge
 *                            is decided. That is the ordering the parent's requirement was checked
 *                            against. The child's ordering can follow a config too, so a later
 *                            read could merge by a shorter or empty one (SPARK-60044). The
 *                            captured ordering is never empty.
 */
case class GroupPartitionsExec(
    child: SparkPlan,
    @transient grouping: PartitionGrouping,
    plannedPartitioning: Partitioning,
    childPartitioning: Partitioning,
    @transient joinKeyPositions: Option[Seq[Int]],
    @transient numExpectedKeys: Option[Int],
    @transient expectedKeySpecs: Seq[ExpectedKeySpec],
    @transient reducers: Option[Seq[Option[KeyReducer]]],
    @transient sortedMergeOrdering: Option[Seq[SortOrder]]
  ) extends UnaryExecNode {

  /**
   * Whether each key's splits are distributed across its expected slots, or grouped into one
   * partition per key first. Derived from the roles of the per-key reservations; see
   * `ExpectedKeySpec`.
   */
  def distributePartitions: Boolean = expectedKeySpecs.exists(_.distribute)

  def isAligned: Boolean = numExpectedKeys.isDefined

  private lazy val numSkewedKeyGroups = expectedKeySpecs.count(_.skewed)

  def isSkew: Boolean = numSkewedKeyGroups > 0

  /**
   * The layout this node was planned to produce, but only while its child still reports the one it
   * was planned over.
   *
   * A node is decided for one child partitioning: `grouping` indexes that child's partitions and
   * `plannedPartitioning` rebuilds its keyed members on top of the grouping. A rule that hands this
   * node a child reporting something else invalidates both, so the keyed claim is dropped and only
   * the physical output count is reported. `ValidateRequirements` then finds the parent's
   * distribution unsatisfied and `AdaptiveSparkPlanExec` reverts the rewrite. A coalesced
   * `AQEShuffleReadExec` over a keyed stage also reports `UnknownPartitioning` itself, so
   * validation can reject it even without this node. Only an `AQEShuffleReadRule` is validated
   * that way, so a retained node also checks its child at execution with `checkChildStillMatches`.
   * A side whose identity node was skipped has no such execution-time check.
   *
   * Re-deriving instead would apply a recipe chosen for one pairing to a different child, yielding
   * a claim nothing validated against the other side. It would also buy nothing today: no rule is
   * known to report a *different* `KeyedPartitioning`, so the reachable outcomes are an equal one,
   * where this check passes, and `UnknownPartitioning`, where re-deriving reports the same thing.
   *
   * The comparison is by reference for a child that reports the same object, which the columnar and
   * codegen wrappers do. A rule after `EnsureRequirements` that rewrites a subquery in the runtime
   * or storage filters of a `BatchScanExec` rebuilds the scan. So does one that rewrites the
   * aggregate below the scan. This node then compares the partition keys by value. The rules for
   * the filters are `PlanAdaptiveDynamicPruningFilters` and `ReuseAdaptiveSubquery` with AQE, and
   * `ReuseExchangeAndSubquery` without it. The rebuilt node shares the input partitions the first
   * one planned (`PlannedScan`), so its keys come from the same partitions.
   *
   * `ReuseExchangeAndSubquery` can also replace the exchange below this node with a
   * `ReusedExchangeExec`, which reports the reused exchange's partitioning over its own output.
   * `childMatchesPlanned` accepts it, since the reused exchange holds the same partitions, so the
   * indices in `grouping` stay valid.
   *
   * Asked on the read rather than in `withNewChildInternal` because canonicalization rebuilds this
   * node over a canonicalized child whose partitioning cannot be read at all: a canonicalized
   * `BatchScanExec` throws from `reportedKeyedPartitioning`.
   */
  @transient override lazy val outputPartitioning: Partitioning =
    if (childMatchesPlanned) {
      plannedPartitioning
    } else {
      UnknownPartitioning(grouping.partitions.size)
    }

  override def doCanonicalize(): SparkPlan = {
    // `KeyReducer` is a plain case class, not an `Expression`, so plan canonicalization does not
    // normalize the exprIds inside it. Normalize them positionally here: `reducedExpression` may
    // reference the other join side's key, which this node's child does not output, so both it
    // and the identity reducer's transform are normalized against their own references. Without
    // this, structurally identical SPJ subtrees with value-equal reducers stop comparing equal
    // once reducers are applied, and exchange/subquery reuse silently stops deduplicating them.
    val canonicalized = super.doCanonicalize().asInstanceOf[GroupPartitionsExec]
    canonicalized.copy(reducers = canonicalized.reducers.map { reducerSeqs =>
      reducerSeqs.map { keyReducerOpt =>
        keyReducerOpt.map { keyReducer =>
          val reducer = keyReducer.reducer match {
            case r: IdentityReducer => r.copy(transform = QueryPlan.normalizeExpressions(
              r.transform, r.transform.references.toSeq).asInstanceOf[TransformExpression])
            case other => other
          }
          keyReducer.copy(
            reducer = reducer,
            reducedExpression = QueryPlan.normalizeExpressions(keyReducer.reducedExpression,
              keyReducer.reducedExpression.references.toSeq).asInstanceOf[TransformExpression])
        }
      }
    })
  }

  def groupedPartitions: Seq[(InternalRowComparableWrapper, Seq[Int])] = grouping.partitions

  @transient private lazy val hasCoalescing: Boolean = groupedPartitions.exists(_._2.size > 1)

  // All values are computed on the driver by `grouping`, so they are reported through
  // `sendDriverMetrics` rather than task-side accumulators. Registration reads constructor
  // parameters only: replication needs an expected key with several slots in the replicate
  // mode, and the skewed count needs a key the skew-split decision marked, which the stored
  // specs show. Pruning is registered over the whole alignment path; the ordering
  // producer expects the child's own keys and so never prunes, but no constructor parameter
  // separates it from the join producers that can. Coalescing can happen in any mode and
  // reports 0 when nothing merged.
  @transient override lazy val metrics: Map[String, SQLMetric] = Map(
    "numInputPartitions" -> SQLMetrics.createMetric(sparkContext, "number of input partitions"),
    "numPartitions" -> SQLMetrics.createMetric(sparkContext, "number of partitions"),
    "numEmptyPartitions" -> SQLMetrics.createMetric(sparkContext, "number of empty partitions"),
    "numCoalescedPartitions" ->
      SQLMetrics.createMetric(sparkContext, "number of coalesced partitions"),
    "maxPartitionsPerGroup" ->
      SQLMetrics.createMetric(sparkContext, "max partitions per group")) ++ {
    if (expectedKeySpecs.exists(m => m.numSplits > 1 && !m.distribute)) {
      Map("numReplicatedPartitionReads" -> SQLMetrics.createMetric(sparkContext,
        "number of replicated input partition reads"))
    } else {
      Map.empty[String, SQLMetric]
    }
  } ++ {
    if (isSkew) {
      Map("numSkewedKeyGroups" ->
        SQLMetrics.createMetric(sparkContext, "number of key groups reserved by skew alignment"))
    } else {
      Map.empty[String, SQLMetric]
    }
  } ++ {
    if (isAligned) {
      Map("numPrunedPartitions" ->
        SQLMetrics.createMetric(sparkContext, "number of pruned input partitions"))
    } else {
      Map.empty[String, SQLMetric]
    }
  }

  // Whether the child subtree is safe to use with SortedMergeCoalescedRDD (k-way merge).
  //
  // --- The general problem ---
  //
  // Unlike a simple CoalescedRDD, which processes input partitions sequentially (open P0,
  // exhaust P0, open P1, exhaust P1, ...), SortedMergeCoalescedRDD must perform a k-way merge:
  // it opens *all* input partition iterators upfront and then interleaves reads across them to
  // produce a globally sorted output partition. Crucially, all of this happens on a single JVM
  // thread within a single Spark task.
  //
  // A SparkPlan object is shared across all partition computations of a task. When N partition
  // iterators are live concurrently on the same thread, N independent "computations" are all
  // operating through the same plan node instances. If any node in the subtree stores
  // per-partition state in an instance field rather than as a local variable captured inside the
  // partition's iterator closure, that field is aliased across all N concurrent computations.
  // Whichever computation last wrote the field "wins", and any computation that then reads or
  // frees it based on its own earlier write will operate on the wrong state.
  //
  // --- The correct pattern: PartitionEvaluatorFactory ---
  //
  // The PartitionEvaluatorFactory / PartitionEvaluator pattern is specifically designed to avoid
  // this problem. The factory's createEvaluator() is called once per partition and returns a
  // fresh PartitionEvaluator instance. All per-partition mutable state lives inside that
  // evaluator instance, not on the shared plan node. Operators that follow this pattern
  // exclusively (and hold no other mutable state on the plan node) are safe for k-way merge.
  //
  // --- Concrete example of an unsafe operator: SortExec + SortMergeJoinExec ---
  //
  // SortExec stores its active sorter in a plain var field (`rowSorter`) of its
  // `SortExecSorterHolder`, one per SortExec instance in a task. When the k-way merge
  // initialises its N partition iterators, each one drives the same SortExec instance and calls
  // createSorter() on its holder, which assigns rowSorter = newSorter -- overwriting the field
  // each time. After all N iterators are initialised, rowSorter holds only the sorter created for
  // the *last* partition.
  //
  // SortMergeJoinExec performs eager resource cleanup: when a join partition is exhausted it
  // closes the sorters of the SortExecs below it, through their holders (`taskResourceCleaner`).
  // That calls rowSorter.cleanupResources() -- but
  // rowSorter now holds the last-created sorter, not the one belonging to the just-exhausted
  // partition. If that last sorter is still being actively read by another partition in the
  // k-way merge, freeing it causes a use-after-free.
  //
  // To be conservative, we use a whitelist. An unknown node type counts as unsafe, so the merge
  // is not planned and the node concatenates. Only node types explicitly confirmed to store no
  // per-partition state in shared (plan node) instance fields are permitted where their rows reach
  // this node.
  //
  // --- Interaction with late plan-tree mutations ---
  //
  // `outputOrdering` is first evaluated during EnsureRequirements (which decides whether to
  // add SortExec), but the child plan tree changes afterwards when
  // ApplyColumnarRulesAndInsertTransitions and CollapseCodegenStages insert wrapper nodes. Each
  // such change mints a fresh node through `withNewChildInternal`, so this is recomputed against
  // the new child. The correctness of this code relies on all such insertable nodes
  // (WholeStageCodegenExec, InputAdapter, ColumnarToRowExec) being in the SafeForKWayMerge
  // whitelist so the evaluation stays consistent. So is the `DebugExec` that the `debug()` helper
  // (`org.apache.spark.sql.execution.debug`) wraps every node in without AQE. A rule that breaks
  // this under a planned merge fails the query at execution, see `checkPlannedMergeRuns`.
  @transient private lazy val childIsSafeForKWayMerge: Boolean = unsafeForKWayMerge(child).isEmpty

  // The first node from `plan` down through `kWayMergeInputs` that does not mix in
  // `SafeForKWayMerge`, if any.
  private def unsafeForKWayMerge(plan: SparkPlan): Option[SparkPlan] = plan match {
    case safe: SafeForKWayMerge => safe.kWayMergeInputs.iterator.flatMap(unsafeForKWayMerge)
      .nextOption()
    case unsafe => Some(unsafe)
  }

  // A merge by an empty ordering would run but sort nothing.
  require(sortedMergeOrdering.forall(_.nonEmpty), "A k-way merge needs an ordering to merge by")

  /**
   * Whether the k-way merge was planned for this node. See `sortedMergeOrdering`. Driver-only, like
   * the other accessors of `@transient` fields: a deserialized copy holds no ordering.
   */
  def enableSortedMerge: Boolean = sortedMergeOrdering.isDefined

  /** Whether this node was planned to k-way merge partitions it coalesces. */
  @transient private lazy val mergeIsPlanned: Boolean = enableSortedMerge && hasCoalescing

  /** Whether this node performs the k-way merge. No config term, see `sortedMergeOrdering`. */
  @transient private lazy val usesSortedMerge: Boolean = mergeIsPlanned && childIsSafeForKWayMerge

  /**
   * Returns a copy of this node with k-way merge enabled, when the config is on, this node
   * coalesces partitions, the child reports an ordering and its subtree is safe for the merge. The
   * only read of `preserveOrderingOnCoalesce`. The copy keeps the ordering checked here, see
   * `sortedMergeOrdering`. A node that already merges is left as it is, so the merge is decided
   * once.
   */
  def tryEnableSortedMerge(): Option[GroupPartitionsExec] = {
    // The ordering is read once, so the ordering frozen is the one checked.
    Option.when(!enableSortedMerge && conf.v2BucketingPreserveOrderingOnCoalesceEnabled &&
        hasCoalescing && childIsSafeForKWayMerge)(child.outputOrdering)
      .filter(_.nonEmpty)
      .map { ordering =>
        val newGroupPartitions = copy(sortedMergeOrdering = Some(ordering))
        newGroupPartitions.copyTagsFrom(this)
        newGroupPartitions
      }
  }

  /**
   * The ordering used by the k-way merge in [[SortedMergeCoalescedRDD]]. The comparator that
   * [[RowOrdering]] builds only needs each [[SortOrder]]'s sort key (child, direction, null
   * ordering), so `sameOrderExpressions` -- planner-only metadata that would otherwise be
   * serialized with the RDD in every task -- is dropped.
   */
  private[v2] def kWayMergeOrdering: Seq[SortOrder] =
    sortedMergeOrdering.get.map(_.copy(sameOrderExpressions = Seq.empty))

  private def sendDriverMetrics(): Unit = {
    val executionId = sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY)
    val driverAccumUpdates = ArrayBuffer.empty[(Long, Long)]
    // `metrics` is the single source of truth for what this node reports: an unregistered name
    // is skipped here instead of its registration condition being repeated, and its value is
    // by-name so a skipped metric costs no computation. `SparkPlan.execute` memoizes `doExecute`
    // per instance, so this posts at most once.
    def set(name: String, value: => Long): Unit = metrics.get(name).foreach { metric =>
      val computed = value
      metric.set(computed)
      driverAccumUpdates += (metric.id -> computed)
    }
    // A single pass for the three per-group counts; an empty group and a coalesced one are
    // mutually exclusive.
    var numEmptyPartitions = 0
    var numCoalescedPartitions = 0
    var maxPartitionsPerGroup = 0
    groupedPartitions.foreach { case (_, group) =>
      val size = group.size
      if (size == 0) {
        numEmptyPartitions += 1
      } else if (size > 1) {
        numCoalescedPartitions += 1
      }
      if (size > maxPartitionsPerGroup) {
        maxPartitionsPerGroup = size
      }
    }
    set("numInputPartitions", child.outputPartitioning.numPartitions)
    set("numPartitions", groupedPartitions.size)
    set("numEmptyPartitions", numEmptyPartitions)
    set("numCoalescedPartitions", numCoalescedPartitions)
    set("maxPartitionsPerGroup", maxPartitionsPerGroup)
    set("numReplicatedPartitionReads", grouping.numReplicatedPartitionReads)
    set("numPrunedPartitions", grouping.numPrunedPartitions)
    set("numSkewedKeyGroups", numSkewedKeyGroups)
    SQLMetrics.postDriverMetricsUpdatedByValue(
      sparkContext, executionId, driverAccumUpdates.toSeq)
  }

  /**
   * Whether the child still reports the partitioning this node was planned over. Compared
   * semantically as well, because a `ReusedExchangeExec` reports the reused exchange's
   * partitioning remapped onto its own output (`ReusedExchangeExec.updateAttr`). The remap can
   * change attribute names, qualifiers and metadata, which `==` compares but `semanticEquals`
   * does not. The exprIds and the layout still have to match.
   */
  private def childMatchesPlanned: Boolean = {
    // A join's `outputPartitioning` builds its `PartitioningCollection` afresh on every call.
    val actual = child.outputPartitioning
    actual == childPartitioning ||
      ((actual, childPartitioning) match {
        case (a: Expression, b: Expression) => a.semanticEquals(b)
        case _ => false
      })
  }

  /**
   * `grouping.partitions` indexes the child's partitions as of planning, so a child that no longer
   * reports what this node was decided over would be coalesced on the wrong indices.
   * `outputPartitioning` gives up its keyed claim in that case, which lets `ValidateRequirements`
   * reject the plan, but only an `AQEShuffleReadRule`'s result is validated (see
   * `AdaptiveSparkPlanExec.optimizeQueryStage`), so nothing catches a rewrite from any other rule.
   * No rule is known to perform one; this makes the failure explicit rather than silent if one
   * starts.
   */
  private def checkChildStillMatches(): Unit = {
    if (!childMatchesPlanned) {
      throw SparkException.internalError(
        "GroupPartitionsExec's child no longer reports the partitioning it was planned over")
    }
  }

  /**
   * Fails a planned merge that would not run. The parent's required ordering was checked against
   * the merge, so no sort was added above it. A rule after `EnsureRequirements` can still put a
   * node outside the `SafeForKWayMerge` whitelist where its rows reach this one. This node would
   * then concatenate and hand the parent unsorted rows. No built-in rule does that, see
   * `childIsSafeForKWayMerge`.
   * Like `checkChildStillMatches`, this makes the failure explicit if one starts.
   */
  private def checkPlannedMergeRuns(): Unit = {
    if (mergeIsPlanned && !childIsSafeForKWayMerge) {
      val blocker = unsafeForKWayMerge(child).map(_.nodeName)
      throw SparkException.internalError(
        "GroupPartitionsExec was planned with a k-way merge, but its child holds " +
          s"${blocker.getOrElse("a node")}, which does not mix in SafeForKWayMerge")
    }
  }

  override protected def doExecute(): RDD[InternalRow] = {
    checkChildStillMatches()
    checkPlannedMergeRuns()
    sendDriverMetrics()
    if (groupedPartitions.isEmpty) {
      sparkContext.emptyRDD
    } else if (usesSortedMerge) {
      val partitionCoalescer = new GroupedPartitionCoalescer(groupedPartitions.map(_._2))
      val rowOrdering = new LazyRowOrdering(kWayMergeOrdering, child.output)
      new SortedMergeCoalescedRDD[InternalRow](
        child.execute(),
        groupedPartitions.size,
        partitionCoalescer,
        rowOrdering)
    } else {
      val partitionCoalescer = new GroupedPartitionCoalescer(groupedPartitions.map(_._2))
      new CoalescedRDD(child.execute(), groupedPartitions.size, Some(partitionCoalescer))
    }
  }

  // The columnar path never merges, so a planned merge stays row-based. That is decided by the plan
  // rather than by the live child, so the columnar transition lands below the node, and `doExecute`
  // either merges or fails in `checkPlannedMergeRuns`.
  override def supportsColumnar: Boolean = child.supportsColumnar && !mergeIsPlanned

  override protected def doExecuteColumnar(): RDD[ColumnarBatch] = {
    checkChildStillMatches()
    if (mergeIsPlanned) {
      throw SparkException.internalError(
        "GroupPartitionsExec was planned with a k-way merge, which the columnar path cannot run")
    }
    sendDriverMetrics()
    if (groupedPartitions.isEmpty) {
      sparkContext.emptyRDD
    } else {
      val partitionCoalescer = new GroupedPartitionCoalescer(groupedPartitions.map(_._2))
      new CoalescedRDD(child.executeColumnar(), groupedPartitions.size, Some(partitionCoalescer))
    }
  }

  override def output: Seq[Attribute] = child.output

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    copy(child = newChild)

  override def outputOrdering: Seq[SortOrder] = {
    if (!hasCoalescing) {
      // No coalescing: each output partition is exactly one input partition. The child's
      // within-partition ordering is fully preserved, including an ordering that
      // `DataSourceV2ScanExecBase` derives from the partition keys.
      child.outputOrdering
    } else if (usesSortedMerge) {
      // Coalescing with sorted merge: SortedMergeCoalescedRDD performs a k-way merge by the
      // planned ordering, so that ordering is preserved end-to-end. See `sortedMergeOrdering`.
      sortedMergeOrdering.get
    } else {
      // Coalescing: multiple input partitions are merged into one output partition. The child's
      // within-partition ordering is lost due to concatenation -- for example, if two input
      // partitions both share key=A and hold rows (A,1),(A,3) and (A,2),(A,5) respectively (each
      // sorted ascending by the data column), concatenating them yields (A,1),(A,3),(A,2),(A,5)
      // which is no longer sorted by the data column. For unmarked layouts without reducers, sort
      // orders over partition keys remain valid: they evaluate to the same value in each partition.
      //
      // The config below and the child's ordering stay per-call reads. They only change how much
      // of an ordering that holds either way is reported. So a late read can never claim more
      // than this node delivers. The merge is different, because its config and its ordering
      // change what this node produces. It reads the config once and freezes the ordering when it
      // is planned, see `sortedMergeOrdering`.
      outputPartitioning match {
        case p: Partitioning with Expression
            if reducers.isEmpty && conf.v2BucketingPreserveKeyOrderingOnCoalesceEnabled &&
              PartitioningCollection.keyedUnknownKeysOf(p).isEmpty =>
          // Undeclared rows can have different key values within a merged partition.
          // Unmarked layouts without reducers keep key orders. Transform keys match nothing here:
          // `DataSourceV2ScanExecBase.outputOrdering` drops every sort order over a transform.
          val keyedPartitionings = p.collect { case k: KeyedPartitioning => k }
          val keyExprs = ExpressionSet(keyedPartitionings.flatMap(_.expressions))
          child.outputOrdering.filter(order => keyExprs.contains(order.child))
        case _ =>
          // With reducers, merged partitions share only the reduced key, not the original key
          // expressions, which can take different values within the output partition.
          super.outputOrdering
      }
    }
  }

  /**
   * A node over `newChild`, with the key positions this one projects moved to where the expressions
   * they name sit there, or `None` when this one may not be rebuilt over it.
   *
   * `EnsureRequirements` computed `joinKeyPositions` against the child this node was planned for,
   * whose partitioning is that child's projected down to the positions the operator above keeps, so
   * the positions name a key space `newChild` need not share. The projected expressions are the
   * planned child's own, which makes moving them a lookup; a child that does not hold one is turned
   * away. The projection keeps them so (`AliasAwareOutputExpression.projectKeyedPartitionings`):
   * with no aliases it has nothing to trade them for, and a partial aggregate has none, its
   * `resultExpressions` being `groupingAttributes ++ bufferAttributes`.
   *
   * The node comes back through the factory rather than `copy`: `grouping` and
   * `plannedPartitioning` are decided for one child's partitioning, so a node handed another has to
   * be decided again over it.
   *
   * A merging node is turned away. Its frozen `sortedMergeOrdering` was checked against this node's
   * child, not against `newChild`. No merging node reaches this path today. The only caller,
   * `CombineAdjacentAggregation`, asks a node whose child holds the partial aggregate. An aggregate
   * is not `SafeForKWayMerge`, so that node never merges.
   *
   * Rebuilding is all this does. Nothing here knows what the operator above requires, so checking
   * that the rebuilt node still meets it is the caller's job.
   */
  def withKeyPositionsFor(newChild: SparkPlan): Option[GroupPartitionsExec] = {
    // An aligned node's slot order comes from the parent distribution rather than the child, so the
    // factory cannot re-decide it for `newChild`.
    if (isAligned) {
      return None
    }
    // The frozen merge ordering was checked against this node's child, not against `newChild`.
    if (enableSortedMerge) {
      return None
    }
    // `grouping` indexes the partitions of the child this node was decided for, and the positions
    // below name keys in that child's space. A child that no longer reports it is what
    // `outputPartitioning` gives up the claim for and `checkChildStillMatches` refuses at
    // execution, so there is nothing here to move them into: they would be read against a key
    // space this node was not decided for.
    if (!childMatchesPlanned) {
      return None
    }
    // The member of each child's partitioning this reads has to be the one `grouping` reads, since
    // the positions are only meaningful for that member. `representativeOf` answers as the lookup
    // there does: the first keyed member, nested collections included.
    val childKeyed = PartitioningCollection.representativeOf(childPartitioning)
    val newChildKeyed = PartitioningCollection.representativeOf(newChild.outputPartitioning)
    (childKeyed, newChildKeyed) match {
      case (Some(childKp), Some(newChildKp)) =>
        val plannedInNewChild = childKp.expressions.map(newChildKp.expressions.indexOf)
        if (plannedInNewChild.exists(_ < 0)) {
          return None
        }
        val positions = joinKeyPositions.fold(plannedInNewChild)(_.map(plannedInNewChild))
        // Only a grouping node reaches here today: the one caller (`CombineAdjacentAggregation`)
        // regroups the node between two aggregates. The rebuilt node carries no reservations, so
        // it claims nothing on its own, which is the answer for the unaligned grouping that path
        // builds. An aligned node would also need its expected slots re-derived, which this path
        // does not do.
        val regrouped = GroupPartitionsExec(
          child = newChild,
          joinKeyPositions = Option.when(positions != newChildKp.expressions.indices)(positions),
          reducers = reducers)
        regrouped.copyTagsFrom(this)
        Some(regrouped)
      case _ => None
    }
  }

  override def simpleString(maxFields: Int): String = {
    s"$nodeName${planSummaryParts(maxFields).map(" " + _).mkString("")}"
  }

  override protected def stringArgs: Iterator[Any] = planSummaryParts(Int.MaxValue)

  private def planSummaryParts(maxFields: Int): Iterator[String] = {
    val joinKeyStr = joinKeyPositions.map { p =>
      s"JoinKeyPositions: ${truncatedString(p, "[", ", ", "]", maxFields)}"
    }.iterator
    val expectedStr = numExpectedKeys.map(n => s"ExpectedPartitionKeys: $n")
    val reducersStr = reducers.map { seq =>
      val names = seq.map(_.map(_.reducer.displayName()).getOrElse("identity"))
      s"Reducers: ${truncatedString(names, "[", ", ", "]", maxFields)}"
    }
    val distributeStr = Iterator(s"DistributesAnyKey: $distributePartitions")
    // Rendered from the constructor field `sortedMergeOrdering`, as `DistributesAnyKey` above
    // is. `usesSortedMerge` would walk the child. This method feeds `simpleString`, which
    // `treeString` calls on error paths, so it stays on what the node was built with. The
    // ordering is shown since it can differ from the one the child reports now.
    val sortedMergeStr = Iterator("SortedMerge: " +
      sortedMergeOrdering.fold("false")(truncatedString(_, "[", ", ", "]", maxFields)))
    joinKeyStr ++ expectedStr ++ reducersStr ++ distributeStr ++ sortedMergeStr
  }
}

/**
 * What a [[GroupPartitionsExec]] does to its child's partitions.
 *
 * @param partitions the index groups the node emits, each with the key it stands for
 * @param layout what the node reports about those groups. Every member of a
 *               [[PartitioningCollection]] is given this same instance, which is what
 *               `PartitioningCollection.fromPartitionings` needs to return them untouched.
 * @param isIdentity whether the grouping leaves the declared keys and every partition where they
 *                   were. Nothing rewrote the keys, output partition i holds exactly input
 *                   partition i, and there is one output per input. That is the only grouping that
 *                   keeps a marked layout's undeclared rows at hash(key) % numPartitions, so a
 *                   projection, a reduction or a dropped trailing key all fail it: each moves the
 *                   claim into a different key space or changes the modulus. A reducer slot counts
 *                   as key-changing even where a conforming self-reducer could not rewrite a
 *                   reachable key value, so the give-up there loses at most an optimization.
 * @param keysRewritten whether the grouping re-labels the groups, by projecting the keys onto
 *                      cluster-key positions or by reducing them, so an undeclared row is grouped
 *                      under the image of a key the clustering does not read.
 * @param numPrunedPartitions the alignment's effect on the reads of the child's splits, 0 outside
 *                            the alignment path. See `alignToExpectedKeys`.
 * @param numReplicatedPartitionReads as above.
 */
private[sql] case class PartitionGrouping(
    partitions: Seq[(InternalRowComparableWrapper, Seq[Int])],
    layout: KeyLayout,
    isIdentity: Boolean,
    keysRewritten: Boolean,
    numPrunedPartitions: Int,
    numReplicatedPartitionReads: Int) {

  def isGrouped: Boolean = layout.isGrouped

  /**
   * Whether the grouping is the identity, or only moves or merges the child's partitions and keeps
   * each key in one slot. Every input partition lands in exactly one output group, and every output
   * group holds at least one. So, unless `keysRewritten`, the node declares the child's keys and no
   * others, each in one slot, or as the child had them for an identity. Always true outside the
   * alignment path.
   */
  def keepsGroupsWhole: Boolean =
    isIdentity || (numPrunedPartitions == 0 && isGrouped && partitions.forall(_._2.nonEmpty))
}

/**
 * Planner input only. Without explicit specs each key reserves a single output partition.
 * A shared origin covers every slot. Mixed roles are expanded only for an ungrouped layout.
 */
case class KeyAlignment(
    keys: Seq[InternalRowComparableWrapper],
    specs: Option[Seq[ExpectedKeySpec]] = None,
    claimOrigins: Boolean = true) {
  require(specs.forall(_.length == keys.length), "Expected one spec per key")

  // An alignment can reserve slots without claiming a role for the output layout.
  val hasMixedOrigins: Boolean = claimOrigins && specs.exists { entries =>
    entries.headOption.exists(first => entries.exists(_.origin != first.origin))
  }

  val ungroupingOrigin: Option[UngroupingOrigin] = if (claimOrigins && !hasMixedOrigins) {
    specs.flatMap(_.headOption).map(_.origin)
  } else {
    None
  }

  def ungroupingOrigins: Option[Seq[UngroupingOrigin]] = {
    if (hasMixedOrigins) {
      specs.map(_.iterator.flatMap(s => Iterator.fill(s.numSplits)(s.origin)).toVector)
    } else {
      ungroupingOrigin.map(Seq(_))
    }
  }
}

/**
 * One side's reservation for a key. Both sides reserve the same number of output partitions.
 * Both mark a skewed key, including the replicated side and any empty group padded to match.
 */
case class ExpectedKeySpec(
    numSplits: Int,
    origin: UngroupingOrigin,
    skewed: Boolean = false) {
  def distribute: Boolean = origin != REPLICATED_FOR_JOIN
}

private[sql] object GroupPartitionsExec {

  /**
   * Builds a node over `child`, deriving `grouping` and `plannedPartitioning` from the parameters.
   *
   * **Both are derived, and neither `copy` nor the generated `apply` re-derives them**, so a change
   * to `child`, `joinKeyPositions`, `keyAlignment` or `reducers` has to come back through here.
   * `sortedMergeOrdering` is not an input to either,
   * which is why `tryEnableSortedMerge` may `copy` it. That is the only place the ordering is
   * captured from the child. This factory takes it as given, so a rebuild passes on the one the
   * node it replaces holds.
   *
   * Two other `copy` calls in this file are deliberate. `withNewChildInternal` carries both fields
   * over a child rewrite, and a child that turns out to report something else is what
   * `outputPartitioning` answers for, so the carried pair is never reported as if it still held.
   * And `doCanonicalize` rewrites `reducers` on what `super.doCanonicalize()` returned, which has
   * already normalized the exprIds in both partitioning fields, and the rewrite touches neither.
   */
  def apply(
      child: SparkPlan,
      joinKeyPositions: Option[Seq[Int]] = None,
      keyAlignment: Option[KeyAlignment] = None,
      reducers: Option[Seq[Option[KeyReducer]]] = None,
      sortedMergeOrdering: Option[Seq[SortOrder]] = None): GroupPartitionsExec = {
    // There must be a `KeyedPartitioning` in the child's output partitioning, as a
    // `GroupPartitionsExec` node is added to a plan only in that case.
    val childPartitioning = child.outputPartitioning
    // Any member will do, see `computeOutputPartitioning`.
    val childKp = PartitioningCollection.representativeOf(childPartitioning).getOrElse(
      throw new SparkException("GroupPartitionsExec requires a child with KeyedPartitioning"))
    // `representativeOf` found one, so the partitioning is an expression tree.
    val childExpr = childPartitioning.asInstanceOf[Partitioning with Expression]
    val grouping = computeGrouping(
      childKp, joinKeyPositions, keyAlignment, reducers)
    GroupPartitionsExec(child, grouping,
      computeOutputPartitioning(childExpr, grouping, joinKeyPositions, reducers),
      childPartitioning, joinKeyPositions, keyAlignment.map(_.keys.size),
      keyAlignment.flatMap(_.specs).getOrElse(Nil), reducers, sortedMergeOrdering)
  }

  /**
   * What a node with this `grouping` over `child` reports. Derived once, at planning time, because
   * this rebuilds every `KeyedPartitioning` of the child's on top of the grouping, and the planner
   * asks a node for its partitioning many times. Reads no live config, or storing it would freeze
   * one.
   */
  private def computeOutputPartitioning(
      p: Partitioning with Expression,
      grouping: PartitionGrouping,
      joinKeyPositions: Option[Seq[Int]],
      reducers: Option[Seq[Option[KeyReducer]]]): Partitioning = {
    // There can be multiple `KeyedPartitioning`s in an output partitioning of a join, but they
    // can only differ in `expressions`, since they share one `KeyLayout` (enforced by
    // `PartitioningCollection`). So the grouping is computed once, and the layout it describes
    // is shared by the members below.
    // When reducers are applied, the stored reduced expressions are rebuilt over each
    // `KeyedPartitioning`'s own argument and reported instead of the original ones. Their
    // data types match the reduced partition keys for the identity-vs-transform and
    // single-side-transform reducers; for the both-sides-reduce shape no single transform
    // describes the keys, so the reduce marks it (see `KeyedShuffleSpec.reducersBothWays`).
    //
    // A marked layout keeps its keyed claim through a plain regrouping: coalescing the partitions
    // that share a key leaves every key's rows, declared or not, in the group named for the
    // declared key they reached, and full-key clustering is all a `ClusteredDistribution` reads.
    // An expected-key alignment that keeps the groups whole, because it only reorders or coalesces
    // them, is a plain regrouping too. `computeGrouping` reports such a layout as `ROUTING_LOST`,
    // since the regrouping moved an undeclared key's group off `hash(key) % numPartitions`.
    //
    // The other shapes give the keyed claim up:
    // - a key rewrite re-labels the groups;
    // - a pruned group takes its undeclared rows with it, though the join pruned it by the
    //   declared keys alone;
    // - a padded slot declares a key the child did not, whose rows may sit undeclared in another
    //   key's group;
    // - a key expected in several slots, to split or replicate it, unless the split is the
    //   identity and leaves every partition where it was. A join asks for that under partial
    //   clustering, which a cached marked layout can meet.
    // Only the physical output count is reported then, which is the count a parent's
    // `PartitioningCollection` needs for uniformity.
    //
    // The state read off `p` is the one `computeGrouping` copies into `grouping.layout`; a change
    // to that copy has to move this guard with it.
    if (PartitioningCollection.keyedUnknownKeysOf(p).isDefined &&
        (grouping.keysRewritten || !grouping.keepsGroupsWhole)) {
      UnknownPartitioning(grouping.partitions.size)
    } else {
      // One instance for every member, so they share it by reference. It already carries the
      // child's marker, and the guard above is what lets that carry over, and the origin this
      // node's producer stamped, which `computeGrouping` wrote into it.
      val layout = grouping.layout
      p.transform {
        case k: KeyedPartitioning =>
          val projectedExpressions = joinKeyPositions.fold(k.expressions)(_.map(k.expressions))
          val effectiveExpressions = reducers match {
            case Some(exprs) =>
              assert(projectedExpressions.length == exprs.length)
              projectedExpressions.zip(exprs).map {
                case (expr, Some(KeyReducer(_, reduced))) =>
                  // `reduced` came from the one member `checkKeyGroupCompatible` paired
                  // this side on, which need not be the member being rewritten. The keys are
                  // reduced once, from the shared key rows, so `reduced` describes them
                  // whichever member this is. Only its function says that, so the member's own
                  // argument takes the place of `reduced`'s. A side shuffled onto this layout
                  // reports `bucket(8, b + 1)` next to `bucket(8, id)`, or `b + 1` next to an
                  // identity `id`.
                  // Only the column argument is replaced; `reduced` keeps its own literal
                  // parameters, e.g. the reduced bucket count, and `rewriteColumnSlots` gives
                  // the partner it was reduced together with the same argument shape.
                  val argument = expr match {
                    case t: TransformExpression => t.columnSlots match {
                      case Seq(slot) => slot
                      case slots => throw SparkException.internalError(
                        s"Expected one column argument in $t, got ${slots.length}")
                    }
                    case e => e
                  }
                  reduced.rewriteColumnSlots(_ => argument)
                case (expr, None) => expr
              }
            case None => projectedExpressions
          }
          KeyedPartitioning(effectiveExpressions, layout)
      }.asInstanceOf[Partitioning]
    }
  }

  /**
   * Aligns partitions based on `keyAlignment` and per-key specifications.
   *
   * Returns the aligned groups, the role each of them is held in, whether their keys ended up
   * unique, and two counts, both in input partition reads relative to the baseline of every input
   * being read exactly once. Only mixed roles need expanding to cover the slots of each key.
   * The pruned count is the reads that never happen: inputs of a key the alignment never
   * references. The join proved such keys cannot produce output, e.g. an inner join keeps
   * only the intersection. Which keys are expected is orthogonal to the mode: an
   * `OrderedDistribution` producer expects the child's own keys and so never prunes, while a
   * join producer can prune in either mode. The replicated count is the reads that happen
   * again: in the replicate mode every expected partition of a held key re-reads all its
   * splits, counted beyond the first pass (3 splits over 2 slots count 3). Partial clustering
   * and the per-key skew split both produce that mode. Total input reads =
   * `numInputPartitions` - pruned + replicated.
   */
  private def alignToExpectedKeys(
      keyMap: Map[InternalRowComparableWrapper, Seq[Int]],
      keyAlignment: KeyAlignment,
      numInputPartitions: Int) = {
    var isGrouped = true
    var numReplicatedPartitionReads = 0
    // The splits the alignment references. Every producer of `keyAlignment` deduplicates
    // the keys. A repeated key the child holds would emit one group twice under a grouped report,
    // so a split referenced twice is rejected here, which needs no key hash. A repeated key the
    // child does not hold only pads, and a pad gives a marked claim up anyway
    // (`PartitionGrouping.keepsGroupsWhole`).
    val referencedPartitions = new BitSet(numInputPartitions)
    def splitsFor(key: InternalRowComparableWrapper): Seq[Int] = {
      val splits = keyMap.getOrElse(key, Seq.empty)
      splits.foreach { i =>
        assert(!referencedPartitions.contains(i), "expected partition keys must be distinct")
        referencedPartitions += i
      }
      splits
    }

    def align(
        key: InternalRowComparableWrapper,
        spec: ExpectedKeySpec): Seq[(InternalRowComparableWrapper, Seq[Int])] = {
      val numSplits = spec.numSplits
      // Every producer derives the split counts from a `groupBy` size or the literal 1; a
      // non-positive count would emit a different partition count for the key than the other
      // side expects, breaking the pairing this alignment exists for.
      assert(numSplits > 0, s"expected partition key split count must be positive: $numSplits")
      if (numSplits > 1) {
        isGrouped = false
      }
      val splits = splitsFor(key)
      if (spec.distribute) {
        if (numSplits == 1) {
          // A single expected partition leaves nothing to spread over: the splits concatenate
          // into it, the same shape the replicate mode produces for the key.
          Seq((key, splits))
        } else {
          // Spread the splits over the expected partitions: one split per partition while the
          // slots suffice, otherwise contiguous chunks of ceil(size / numSplits), the count
          // counterpart of the AQE skew join's contiguous map ranges. Padding the leftover
          // slots keeps the emitted count exactly the reserved one, whatever the ratio of
          // splits to slots, so a key holding more splits than its expected count cannot
          // over-emit.
          val chunkSize = math.ceil(splits.size.toDouble / numSplits).toInt.max(1)
          splits.grouped(chunkSize).padTo(numSplits, Seq.empty).map((key, _)).toSeq
        }
      } else {
        // `Seq.fill(numSplits)` emits exactly `numSplits` entries whatever the split count, so this
        // branch cannot over-emit and needs no size guard. The slots beyond the first re-read the
        // whole group; a key this side does not hold has no splits to re-read, so the product is 0.
        numReplicatedPartitionReads += (numSplits - 1) * splits.size
        // Replicate all splits to each expected partition
        Seq.fill(numSplits)((key, splits))
      }
    }

    val alignedPartitions = keyAlignment.specs match {
      case None => keyAlignment.keys.map(key => (key, splitsFor(key)))
      case Some(specs) => keyAlignment.keys.lazyZip(specs).flatMap(align)
    }
    val ungroupingOrigins = if (isGrouped) { None } else { keyAlignment.ungroupingOrigins }
    // The keyMap's groups partition the input indices between them, so the pruned inputs are the
    // ones no expected key references.
    val numPrunedPartitions = numInputPartitions - referencedPartitions.size
    (alignedPartitions,
      ungroupingOrigins,
      isGrouped, numPrunedPartitions, numReplicatedPartitionReads)
  }

  /**
   * Computes the grouped partitions by:
   * 1. Projecting partition keys if joinKeyPositions is specified
   * 2. Reducing keys if reducers are specified
   * 3. Grouping input partition indices by their (possibly projected/reduced) keys
   * 4. Aligning to the expected keys and their per-key specifications, or sorting the groups
   *    when no alignment was given
   *
   * `isCollapsed` says whether the output stands for more than one of the child's partition keys.
   * Two things set it: the child's own flag, and a merge this node performs.
   */
  private def computeGrouping(
      childKp: KeyedPartitioning,
      joinKeyPositions: Option[Seq[Int]],
      keyAlignment: Option[KeyAlignment],
      reducers: Option[Seq[Option[KeyReducer]]]): PartitionGrouping = {
    // Project partition keys if join key positions are specified
    val (projectedDataTypes, projectedKeys) =
      joinKeyPositions.fold(
        (childKp.keyDataTypes, childKp.partitionKeys)
      )(childKp.projectKeys)

    // Reduce keys if reducers are specified
    val (reducedDataTypes, reducedKeys) = reducers.fold((projectedDataTypes, projectedKeys))(
      KeyedPartitioning.reduceKeys(projectedKeys, projectedDataTypes, _))

    val keyToPartitionIndices = reducedKeys.zipWithIndex.groupMap(_._1)(_._2)

    val (partitions, ungroupingOrigins, isGrouped, numPrunedPartitions,
        numReplicatedPartitionReads) = keyAlignment match {
        case Some(expected) =>
          alignToExpectedKeys(keyToPartitionIndices, expected, childKp.numPartitions)
        case None =>
          // Ascending by key. The sort must match `KeyedPartitioning.toGrouped`, which is why both
          // go through `KeyedPartitioning.groupedKeyRowOrdering`, whose documentation holds the
          // contract.
          val keyOrdering = KeyedPartitioning.groupedKeyRowOrdering(reducedDataTypes)
          val sorted = keyToPartitionIndices.toSeq
            .sorted(keyOrdering.on((t: (InternalRowComparableWrapper, _)) => t._1.row))
          (sorted, None, true, 0, 0)
      }

    // A projection that only reorders the key columns merges no key, but it still re-labels the
    // groups into a different key space, which no index alignment can undo, so `isIdentity` reads
    // this rather than the narrower "dropped a position" test. A storage-partitioned join reorders
    // one side onto the other's order (`KeyedShuffleSpec.pairedProjections`), so the difference is
    // reachable. The cheap term also gates the scan below: a grouping that left the keys as they
    // are groups the child's own key values, and one of those groups can only ever cover the one
    // key it was built from.
    val keysRewritten =
      joinKeyPositions.exists(_ != childKp.expressions.indices) || reducers.isDefined
    val isCollapsed = childKp.isCollapsed || keysRewritten && {
      // The groups this node keeps are the ones that can merge keys of the child, and asking the
      // child's keys rather than its partitions is what tells such a merge from a source that
      // reports several splits per key.
      val keptGroups = keyAlignment match {
        case Some(expected) => expected.keys.iterator.flatMap(keyToPartitionIndices.get)
        case None => keyToPartitionIndices.valuesIterator
      }
      val childKeys = childKp.partitionKeys.toArray
      keptGroups.exists { group =>
        val first = childKeys(group.head)
        group.tail.exists(childKeys(_) != first)
      }
    }
    // The `forall` stops at the first moved partition, so a reorder or a coalesce is rejected
    // without a full scan, and the two cheap terms come before it.
    val isIdentity = !keysRewritten && partitions.size == childKp.numPartitions &&
      partitions.iterator.zipWithIndex.forall {
        case ((_, Seq(single)), outputIndex) => single == outputIndex
        case _ => false
      }
    // Copy the child's layout, deciding both origins explicitly. Only identity regrouping keeps
    // unknown-key routing. The ungrouping claim is the one field not carried: the output claims
    // what this node's own producer stamped, never what the child's claimed, and only while the
    // shape holds it -- a grouping that settles every key leaves nothing repeating, so it spends
    // the claim the way `toGrouped` does.
    val unknownKeysOrigin =
      if (isIdentity) childKp.layout.unknownKeysOrigin else childKp.layout.unknownKeysRoutingLost
    val partitionKeys = keyAlignment match {
      case Some(alignment) if isGrouped => alignment.keys
      case _ => partitions.map(_._1)
    }
    PartitionGrouping(
      partitions,
      childKp.layout.copy(
        partitionKeys = partitionKeys,
        dataTypes = reducedDataTypes,
        isGrouped = isGrouped,
        isCollapsed = isCollapsed,
        unknownKeysOrigin = unknownKeysOrigin,
        ungroupingOrigins = ungroupingOrigins),
      isIdentity, keysRewritten, numPrunedPartitions, numReplicatedPartitionReads)
  }
}

/**
 * A PartitionCoalescer that groups partitions according to a pre-computed grouping plan.
 *
 * Unlike Spark's default coalescer which tries to minimize data movement, this coalescer
 * groups partitions based on their partition keys to maintain the grouping semantics
 * required for storage-partitioned operations. V2 scan partition packing uses it for its groups
 * too. When nothing in the parent's narrow lineage is persisted, a group names a location if it
 * has several partitions, shares none of them with another group, and more of its partitions
 * prefer one host than any other host. Every other group leaves its location to the scheduler.
 *
 * @param groupedPartitions Sequence where each element is a sequence of input partition
 *                         indices that should be grouped together. Only the driver reads it,
 *                         so it is not serialized into tasks.
 */
class GroupedPartitionCoalescer(
    @transient val groupedPartitions: Seq[Seq[Int]]
  ) extends PartitionCoalescer with Serializable {

  override def coalesce(maxPartitions: Int, parent: RDD[_]): Array[PartitionGroup] = {
    require(groupedPartitions.size == maxPartitions, s"GroupedPartitionCoalescer has " +
      s"${groupedPartitions.size} groups but was asked for $maxPartitions partitions")
    // Groups that share partitions, as the slots of a key under `REPLICATED_FOR_JOIN` do, would all
    // name the same host when one is ahead, and a zip copies it into every task of the key. Left to
    // the scheduler, each task gets the locations of the zip's first side that has any, as on
    // master: its own split's when the split side comes first.
    lazy val shared =
      groupedPartitions.flatten.groupMapReduce(identity)(_ => 1)(_ + _).filter(_._2 > 1).keySet
    // The scheduler looks cached blocks up when it submits each stage, while a group gets its
    // location once, when the partitions are computed.
    lazy val persisted =
      (parent +: parent.getNarrowAncestors).exists(_.getStorageLevel != StorageLevel.NONE)
    groupedPartitions.map { partitionIndices =>
      // Read the partitions before the vote: otherwise the scheduler would compute them while it
      // holds its cache-location map, against the lock order that `DAGScheduler` documents.
      val partitions = partitionIndices.map(parent.partitions(_))
      // A group of one leaves its location to the scheduler, which then offers every location of
      // its partition. The checks above run only for groups of several partitions.
      val votes = partitionIndices.size > 1 && !partitionIndices.exists(shared) && !persisted
      val partitionGroup =
        new PartitionGroup(if (votes) preferredLocation(parent, partitionIndices) else None)
      partitionGroup.partitions ++= partitions
      partitionGroup
    }.toArray
  }

  /**
   * The host that more of the given partitions prefer than any other host, or the only location
   * that they name on it, such as an executor. With no host ahead it is None, and the scheduler
   * offers the locations of the first partition that has any. Naming a tied host would mostly
   * narrow that offer, though in a group of three or more that partition can miss them. As in
   * `DefaultPartitionCoalescer`, a partition's locations are the ones the scheduler would use
   * for it, found through the parent's lineage, since a parent such as a scan's mapped RDD
   * reports none of its own.
   */
  private def preferredLocation(parent: RDD[_], partitionIndices: Seq[Int]): Option[String] = {
    val locations = partitionIndices.map(parent.context.getPreferredLocs(parent, _))
    // A partition counts once for each host, however it names the host.
    val counts = locations.flatMap(_.map(_.host).distinct).groupBy(identity).view
      .mapValues(_.size).toSeq
    val top = counts.map(_._2).maxOption
    counts.collect { case (host, count) if top.contains(count) => host } match {
      case Seq(host) =>
        locations.flatten.filter(_.host == host).map(_.toString).distinct match {
          case Seq(location) => Some(location)
          case _ => Some(host)
        }
      case _ => None
    }
  }
}

/**
 * A serializable [[Ordering]] for [[InternalRow]]. The [[SortOrder]] expressions and output schema
 * are serialized with the RDD. The comparator is built on the executor, at the first comparison.
 * [[RowOrdering]] builds it, as for `SortExec`. It tries generated code first and falls back to
 * interpreted evaluation when that fails.
 */
private class LazyRowOrdering(
    sortOrders: Seq[SortOrder],
    schema: Seq[Attribute]) extends Ordering[InternalRow] with Serializable {
  @transient private lazy val ordering: Ordering[InternalRow] =
    RowOrdering.create(sortOrders, schema)
  override def compare(x: InternalRow, y: InternalRow): Int = ordering.compare(x, y)
}
