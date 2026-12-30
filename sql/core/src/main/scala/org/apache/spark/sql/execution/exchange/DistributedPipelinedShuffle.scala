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

import scala.annotation.tailrec
import scala.concurrent.duration.Duration

import org.apache.spark.{MapOutputTrackerMaster, SparkEnv, SparkException}
import org.apache.spark.internal.LogKeys.{CONFIG, CONFIG2, EXECUTION_ID, REASON}
import org.apache.spark.internal.config
import org.apache.spark.rdd.RDD
import org.apache.spark.scheduler.PipelinedGroupLostException
import org.apache.spark.shuffle.streaming.StreamingShuffleManager
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, SortOrder}
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight}
import org.apache.spark.sql.catalyst.plans.{Inner, LeftOuter, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.Command
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, Partitioning}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AdaptiveSparkPlanHelper}
import org.apache.spark.sql.execution.aggregate.HashAggregateExec
import org.apache.spark.sql.execution.command.DataWritingCommandExec
import org.apache.spark.sql.execution.datasources.v2.V2TableWriteExec
import org.apache.spark.sql.execution.joins.{
  BaseJoinExec,
  BroadcastHashJoinExec,
  ShuffledHashJoinExec,
  SortMergeJoinExec
}
import org.apache.spark.sql.execution.ui.SparkListenerSQLAdaptiveExecutionUpdate
import org.apache.spark.sql.execution.window.WindowExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.{ThreadUtils, Utils}

/** Plan a single-source pipeline or a join with one pipelined probe after exchange reuse. */
private[sql] case class DistributedPipelinedShuffle(inTransaction: Boolean = false)
  extends Rule[SparkPlan] with AdaptiveSparkPlanHelper {
  import DistributedPipelinedShuffle._

  private def hasUnpipelinedShuffle(plan: SparkPlan): Boolean = {
    existsWithSubqueries(plan) {
      case s: ShuffleExchangeExec => !s.pipelined
      case _ => false
    }
  }

  private def unsupportedNodeReason(plan: SparkPlan): Option[String] = {
    collectFirst(plan) {
      case _: DataWritingCommandExec | _: V2TableWriteExec =>
        "data writing commands are not supported"
      case p if p.logicalLink.exists(_.isInstanceOf[Command]) =>
        "command execution is not supported"
      case p if p.subqueries.nonEmpty =>
        "plan contains subqueries"
      case _: ReusedExchangeExec =>
        "plan contains a reused exchange"
    }
  }

  private def logSkip(reason: String): Unit = {
    logDebug(s"Skipping distributed pipelined shuffle: $reason.")
  }

  override def apply(plan: SparkPlan): SparkPlan = {
    if (!conf.getConf(SQLConf.DISTRIBUTED_PIPELINED_SHUFFLE_ENABLED)) return plan
    if (existsWithSubqueries(plan)(_.logicalLink.exists(_.isStreaming))) {
      logDebug("Skipping distributed pipelined shuffle: streaming query uses its own pipelining.")
      return plan
    }
    if (!hasUnpipelinedShuffle(plan)) return plan

    if (conf.localPipelinedShuffleEnabled && plan.session.sparkContext.isLocal) {
      logSkip("local pipelined shuffle takes precedence")
      return plan
    }
    if (inTransaction) {
      logSkip("query is inside a transaction")
      return plan
    }
    unsupportedNodeReason(plan).foreach { r =>
      logSkip(r)
      return plan
    }
    if (existsWithSubqueries(plan) {
        case s: ShuffleExchangeExec => s.shuffleOrigin == ORDERED_LIMIT
        case _ => false
      }) {
      logSkip("plan contains an ordered-limit shuffle")
      return plan
    }

    val candidatePlan = plan match {
      case a: AdaptiveSparkPlanExec => a.initialPlan
      case other => other
    }
    val consumer = consumerInput(candidatePlan)
    val groupResult = if (exists(candidatePlan)(_.isInstanceOf[BaseJoinExec])) {
      probeGroup(consumer, collect(candidatePlan) { case s: ShuffleExchangeExec => s.id })
    } else {
      singleSourceGroup(consumer)
    }
    val group = groupResult match {
      case Right(exchanges) => exchanges
      case Left(reason) =>
        logSkip(reason)
        return plan
    }

    if (conf.adaptiveExecutionEnabled || plan.isInstanceOf[AdaptiveSparkPlanExec]) {
      if (aqeWarned.compareAndSet(false, true)) {
        logWarning(log"Skipping distributed pipelined shuffle for this batch query. " +
          log"${MDC(CONFIG, SQLConf.DISTRIBUTED_PIPELINED_SHUFFLE_ENABLED.key)} is enabled, " +
          log"but it requires ${MDC(CONFIG2, SQLConf.ADAPTIVE_EXECUTION_ENABLED.key)}=false.")
      } else {
        logSkip(s"${SQLConf.ADAPTIVE_EXECUTION_ENABLED.key} is enabled")
      }
      return plan
    }

    val sc = plan.session.sparkContext
    val reason = if (sc.isLocal) {
      Some("local SparkContext")
    } else if (sc.cleaner.isEmpty) {
      Some("context cleaner disabled")
    } else if (sc.conf.get(config.SPECULATION_ENABLED)) {
      Some("speculation enabled")
    } else if (sc.conf.get(config.DYN_ALLOCATION_ENABLED)) {
      Some("dynamic allocation enabled")
    } else if (!sc.conf.get(config.PIPELINED_GROUP_SLOT_CHECK_ENABLED)) {
      Some("pipelined group slot check disabled")
    } else if (!SparkEnv.get.pipelinedShuffleManager.isInstanceOf[StreamingShuffleManager]) {
      Some("incremental shuffle manager does not support distributed pipelining")
    } else {
      None
    }
    reason.foreach { r =>
      logSkip(r)
      return plan
    }

    val readers = group.map(_.outputPartitioning.numPartitions)
    val width = stageWidth(group.head.child).getOrElse {
      logSkip("source stage partition count cannot be determined statically")
      return plan
    }
    PipelinedShuffleEligibility.capacityRejectionReason(plan, width +: readers).foreach { r =>
      logSkip(r)
      return plan
    }
    plan.foreach {
      case f: FileSourceScanExec if f.bucketedScan && f.outputOrdering.nonEmpty =>
        // An insert can refresh the index with a second sorted file in the same bucket.
        f.setTagValue(FileSourceScanExec.ORDERED_BUCKETS,
          FileSourceScanExec.OrderedBuckets(f.selectedPartitions))
      case _ =>
    }
    group.foreach(s => s.setTagValue(candidate, s.id))
    PipelinedShuffleResultExec(plan, group.iterator.map(_.id).toSet)
  }
}

private[sql] object DistributedPipelinedShuffle {
  val candidate = TreeNodeTag[Int]("batchPipelinedShuffleCandidate")

  val pipelinedProbe = TreeNodeTag[Int]("pipelinedBroadcastProbe")

  private val aqeWarned = new AtomicBoolean(false)

  // Reset in unit tests that assert the once-per-JVM AQE warning behavior.
  private[exchange] def resetAqeWarningForTests(): Unit = aqeWarned.set(false)

  // These unary operators preserve the task-to-partition mapping and consuming all output drains
  // their inputs. In particular a local sort reads its entire input before yielding a row.
  private def boundary(plan: SparkPlan): SparkPlan = plan match {
    case _: ProjectExec | _: FilterExec | _: WholeStageCodegenExec | _: HashAggregateExec |
        _: WindowExec | _: SortExec | _: ExpandExec | _: InputAdapter | _: ColumnarToRowExec =>
      boundary(plan.children.head)
    case other => other
  }

  // Get the producer task count without executing joins (which could start broadcast jobs).
  // Ordinary exchanges cut the stage. A shuffled join zips two equally partitioned RDDs.
  private def stageWidth(plan: SparkPlan): Option[Int] = boundary(plan) match {
    case s: ShuffleExchangeExec => Some(s.outputPartitioning.numPartitions)
    case r: RangeExec => Some(r.outputPartitioning.numPartitions)
    // Sizing must not cache a listing or set driver metrics on the scan that may run ordinarily.
    case f: FileSourceScanExec => f.copy().staticNumPartitions
    case j: BroadcastHashJoinExec =>
      val (streamed, build) =
        if (j.buildSide == BuildLeft) (j.right, j.left) else (j.left, j.right)
      boundary(build) match {
        case _: BroadcastExchangeExec => stageWidth(streamed)
        case _ => None
      }
    case j @ (_: SortMergeJoinExec | _: ShuffledHashJoinExec) =>
      stageWidth(j.children.head).filter(n => stageWidth(j.children.last).contains(n))
    case _ => None
  }

  private def exchange(plan: SparkPlan): Option[ShuffleExchangeExec] = boundary(plan) match {
    case s: ShuffleExchangeExec => Some(s)
    case _ => None
  }

  private def sortedInput(plan: SparkPlan): Option[ShuffleExchangeExec] = plan match {
    case s: SortExec if !s.global => exchange(s.child)
    case _: WholeStageCodegenExec | _: InputAdapter => sortedInput(plan.children.head)
    case _ => None
  }

  private def probe(input: SparkPlan): Option[ShuffleExchangeExec] = boundary(input) match {
    case j: BroadcastHashJoinExec if j.joinType == Inner ||
        (j.joinType == LeftOuter && j.buildSide == BuildRight) ||
        (j.joinType == RightOuter && j.buildSide == BuildLeft) =>
      // The broadcast job materializes the build independently of the probe's full-group gate.
      val (streamed, build) =
        if (j.buildSide == BuildLeft) (j.right, j.left) else (j.left, j.right)
      if (boundary(build).isInstanceOf[BroadcastExchangeExec]) probe(streamed) else None
    case j: ShuffledHashJoinExec =>
      // An outer join drains the preserved probe even when the build partition is empty.
      // An inner hash join may skip the probe and leave its pipelined writer blocked.
      (j.joinType, j.buildSide) match {
        case (LeftOuter, BuildRight) if boundary(j.right).isInstanceOf[ShuffleExchangeExec] =>
          exchange(j.left)
        case (RightOuter, BuildLeft) if boundary(j.left).isInstanceOf[ShuffleExchangeExec] =>
          exchange(j.right)
        case _ => None
      }
    case j: SortMergeJoinExec if j.joinType == Inner && stageWidth(j.right).isDefined =>
      // Inner merge joins request the streamed (left) input even for an empty right
      // partition. Its local sort drains the reader before the join can stop early.
      sortedInput(j.left)
    case other => exchange(other)
  }

  private def probeGroup(
      consumer: SparkPlan,
      exchangeIds: Seq[Int]): Either[String, List[ShuffleExchangeExec]] = {
    probe(consumer) match {
      case Some(s) if s.pipelined =>
        Left("plan already contains a pipelined shuffle")
      case Some(s) if !s.outputPartitioning.isInstanceOf[HashPartitioning] =>
        val partName = s.outputPartitioning.getClass.getSimpleName.stripSuffix("$")
        Left(s"unsupported shuffle partitioning $partName")
      case Some(s) if exchangeIds.count(_ == s.id) != 1 =>
        Left("probe shuffle exchange is referenced multiple times")
      case Some(s) =>
        Right(List(s))
      case None =>
        Left("no eligible pipelined join probe found")
    }
  }

  // Walk from the final reader to the scan. One unsupported edge disqualifies the whole chain.
  @tailrec
  private def singleSourceGroup(
      plan: SparkPlan,
      downstream: List[ShuffleExchangeExec] = Nil): Either[String, List[ShuffleExchangeExec]] = {
    boundary(plan) match {
      case s: ShuffleExchangeExec if !s.pipelined &&
          s.outputPartitioning.isInstanceOf[HashPartitioning] =>
        singleSourceGroup(s.child, s :: downstream)
      case s: ShuffleExchangeExec if s.pipelined =>
        Left("plan already contains a pipelined shuffle")
      case s: ShuffleExchangeExec =>
        val partName = s.outputPartitioning.getClass.getSimpleName.stripSuffix("$")
        Left(s"unsupported shuffle partitioning $partName")
      case _: RangeExec | _: FileSourceScanExec if downstream.nonEmpty =>
        Right(downstream)
      case _: RangeExec | _: FileSourceScanExec =>
        Left("no eligible hash shuffle exchange found")
      case k: TakeOrderedAndProjectExec
          if SortOrder.orderingSatisfies(k.child.outputOrdering, k.sortOrder) =>
        Left(s"unsupported operator ${k.nodeName} over ordered input")
      case p if p.children.size > 1 =>
        Left(s"multi-input operator ${p.nodeName} is not supported")
      case p if p.children.isEmpty =>
        Left(s"unsupported source operator ${p.nodeName}")
      case p =>
        Left(s"unsupported operator ${p.nodeName}")
    }
  }

  private[exchange] def consumerInput(plan: SparkPlan): SparkPlan = plan match {
    // Only the root uses TakeOrderedAndProjectExec.executeCollect. With ordered input it
    // takes at most K rows per partition. FILE sort keys and nested Top-K use doExecute,
    // which can introduce a regular shuffle above the group.
    case k: TakeOrderedAndProjectExec if k.limit > 0 && !k.sortOrderReadsFile &&
        !SortOrder.orderingSatisfies(k.child.outputOrdering, k.sortOrder) => k.child
    case other => other
  }

  private[exchange] def pipeline(plan: SparkPlan, ids: Set[Int]): SparkPlan = {
    val selected = PipelinedShuffleEligibility.markExchanges(plan)(
      _.getTagValue(candidate).exists(ids.contains))
    // Only the full-input plan needs the empty-build shortcut for a pipelined probe.
    selected.foreach {
      case j: BroadcastHashJoinExec if j.joinType == Inner =>
        probe(j).filter(_.pipelined).foreach { s =>
          j.setTagValue(pipelinedProbe, s.outputPartitioning.numPartitions)
        }
      case _ =>
    }
    selected
  }

  // `RangeExec` captures `val numSlices` at construction when `range.numSlices` is `None`.
  // Pin that prepared width before `clone()` so action-owned plans retain the partitioning
  // (such as `SinglePartition` below a global window) that `EnsureRequirements` planned against.
  private[exchange] def cloneActionPlan(plan: SparkPlan): SparkPlan = {
    plan.transformUpWithSubqueries {
      case r: RangeExec if r.range.numSlices.isEmpty =>
        val pinnedRange = r.range.copy(numSlices = Some(r.numSlices))
        pinnedRange.copyTagsFrom(r.range)
        val pinned = RangeExec(pinnedRange)
        pinned.copyTagsFrom(r)
        pinned
    }.clone()
  }

  private[exchange] def regularize(plan: SparkPlan): SparkPlan = {
    val converted = plan.transformUp {
      case s: ShuffleExchangeExec if s.pipelined =>
        val regular = s.copy(pipelined = false)
        regular.copyTagsFrom(s)
        regular
    }
    converted.foreach { p =>
      p.unsetTagValue(candidate)
      p.unsetTagValue(pipelinedProbe)
    }
    converted
  }

  def cleanup(plan: SparkPlan): Unit = cleanup(plan, pipelinedOnly = false)

  private[exchange] def cleanup(plan: SparkPlan, pipelinedOnly: Boolean): Unit = {
    plan.session.sparkContext.cleaner.foreach { cleaner =>
      plan.foreach {
        case s: ShuffleExchangeExec if !pipelinedOnly || s.pipelined =>
          s.initializedShuffleId.foreach(cleaner.doCleanupShuffle(_, blocking = Utils.isTesting))
        case _ =>
      }
    }
  }
}

/**
 * Root wrapper that selects between a distributed pipelined shuffle plan and `regularPlan` per
 * action.
 *
 * Plan traversal: like `AdaptiveSparkPlanExec`, this node extends [[LeafExecNode]] (`children` is
 * empty) and exposes the currently selected plan through `innerChildren` and [[executedPlan]].
 * `SparkPlanInfo` and `AdaptiveSparkPlanHelper` inspect `executedPlan`, whereas callers that walk
 * `TreeNode.children` directly (such as custom `QueryExecutionListener`s that do not use
 * `AdaptiveSparkPlanHelper`) see only this leaf.
 *
 * Action routing: full-result collection through `executeCollect()` and `executeCollectIterator()`
 * (except when `regularPlan` is a `TakeOrderedAndProjectExec`) runs a fresh pipelined clone, and
 * reuses completed prefixes on slot rejection, or retries with a fresh ordinary-shuffle clone
 * on group loss. Partial reads and open-ended RDD consumers (`executeToIterator()`,
 * `doExecute()` / `execute()`, `take`, `rdd`, Spark Connect `collectArrow`, and PySpark Arrow
 * collection) run `regularPlan` directly because unread partitions can block pipelined writers.
 *
 * Concurrency and listener visibility: `activePlan` is thread-local so concurrent actions on the
 * same `Dataset` -- and their asynchronous `QueryExecutionListener` callbacks wrapped by
 * [[withAction]] and [[withPlan]] -- each observe their own physical plan and SQL metrics. Outside
 * an active scope, [[executedPlan]] returns the most recently completed action's plan (`lastPlan`).
 */
private[sql] case class PipelinedShuffleResultExec(regularPlan: SparkPlan, exchangeIds: Set[Int])
  extends LeafExecNode {
  override def output: Seq[Attribute] = regularPlan.output
  override def outputOrdering: Seq[SortOrder] = regularPlan.outputOrdering
  override def outputPartitioning: Partitioning = regularPlan.outputPartitioning

  @transient private lazy val fullInput =
    DistributedPipelinedShuffle.pipeline(regularPlan, exchangeIds)

  @transient private lazy val activePlan = new ThreadLocal[SparkPlan]
  @volatile private var lastPlan = regularPlan
  def executedPlan: SparkPlan = Option(activePlan.get()).getOrElse(lastPlan)
  override def innerChildren: Seq[SparkPlan] = Seq(executedPlan)
  override protected def stringArgs: Iterator[Any] = Iterator.empty
  override def resetMetrics(): Unit = regularPlan.resetMetrics()

  private[sql] def withPlan[T](plan: SparkPlan)(f: => T): T = {
    val previous = activePlan.get()
    activePlan.set(plan)
    try f finally {
      if (previous == null) activePlan.remove() else activePlan.set(previous)
    }
  }

  private[execution] def withAction[T](onComplete: SparkPlan => Unit)(f: => T): T =
    withPlan(regularPlan) {
      try f finally {
        val selected = activePlan.get()
        lastPlan = selected
        onComplete(selected)
      }
    }

  private def logOrdinaryExecution(reason: String): Unit = {
    Option(sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY)) match {
      case Some(id) =>
        logDebug(s"Using ordinary shuffle for SQL execution $id: $reason.")
      case None =>
        logDebug(s"Using ordinary shuffle: $reason.")
    }
  }

  private def materializePrefixes(plan: SparkPlan): Option[Seq[ShuffleExchangeExec]] = {
    val regular = plan.collect { case s: ShuffleExchangeExec if !s.pipelined => s }
    if (regular.isEmpty) return Some(Nil)

    // Build the same cached RDD that collect will use. An empty broadcast can prune the probe,
    // and Top-K collects its child directly rather than executing its own shuffle.
    DistributedPipelinedShuffle.consumerInput(plan).execute()
    val tracker = sparkContext.env.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
    def ready(s: ShuffleExchangeExec): Boolean = {
      tracker.getNumAvailableOutputs(s.shuffleId) == s.numMappers &&
        s.shuffleDependency.shuffleMergeFinalized
    }

    // Reverse plan pre-order so every exchange follows its inputs.
    val prefixes = regular.reverse.filter(_.initializedShuffleId.isDefined)
    prefixes.foreach { s =>
      if (!ready(s)) {
        // Submit on the action thread to inherit its job group, tags and SQL execution ID.
        // Map-stage completion includes push-based shuffle merge finalization.
        val job = sparkContext.submitMapStage(s.shuffleDependency)
        try {
          ThreadUtils.awaitResult(job, Duration.Inf, preserveSparkThrowable = true)
        } catch {
          case e: InterruptedException =>
            job.cancel()
            throw e
        }
      }
    }
    // A previous prefix may have lost map outputs while a sibling was running.
    Option.when(prefixes.forall(ready))(prefixes)
  }

  private def lostPrefixAtAdmission(
      e: SparkException,
      prefixes: Seq[ShuffleExchangeExec]): Boolean = {
    // DAGScheduler.handleJobSubmitted uses an unclassified SparkException for both missing
    // outputs and invalid graphs. Require its exact rejection and evidence of a lost map.
    val rejection = "A job that mixes a pipelined shuffle dependency with a regular shuffle " +
      "dependency is only supported when every regular shuffle is a fully-materialized prefix " +
      "below the pipelined shuffles; otherwise a job must be either all-regular or all-pipelined."
    e.getCondition == null && e.getCause == null && e.getMessage == rejection &&
      prefixes.exists { s =>
        val tracker = sparkContext.env.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
        tracker.getNumAvailableOutputs(s.shuffleId) < s.numMappers
      }
  }

  private[exchange] def collectWithPlan[T](collect: SparkPlan => T): T = {
    val id = sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY)
    if (id == null || activePlan.get() == null) {
      logOrdinaryExecution("outside active SQL execution scope")
      return collect(regularPlan)
    }
    val executionId = id.toLong
    val qe = SQLExecution.getQueryExecution(executionId)
    if (qe == null || !(qe.executedPlan eq this)) {
      logOrdinaryExecution("outside owning SQL execution")
      return collect(regularPlan)
    }

    def select(plan: SparkPlan): Unit = {
      activePlan.set(plan)
      sparkContext.listenerBus.post(SparkListenerSQLAdaptiveExecutionUpdate(executionId,
        SQLExecution.planDescription(qe, conf.uiExplainMode), SparkPlanInfo.fromSparkPlan(this)))
    }

    // A fresh plan owns its shuffle dependencies and SQL metrics for this action.
    val pipelined = DistributedPipelinedShuffle.cloneActionPlan(fullInput)
    var selected = pipelined
    def runFallback(reason: String, cause: Option[Throwable], reusePrefixes: Boolean): T = {
      logInfo(log"Falling back to ordinary shuffle for SQL execution " +
        log"${MDC(EXECUTION_ID, executionId)}: ${MDC(REASON, reason)}.")
      cause.foreach { e =>
        logDebug(s"Distributed pipelined shuffle fallback details for execution $executionId", e)
      }
      // Admission rejects before any pipelined stage runs, so completed regular prefixes on
      // `pipelined` can be reused. After a group loss, clone `regularPlan` from scratch.
      val next = if (reusePrefixes) {
        DistributedPipelinedShuffle.regularize(pipelined)
      } else {
        val fresh = DistributedPipelinedShuffle.cloneActionPlan(regularPlan)
        fresh.foreach(_.unsetTagValue(DistributedPipelinedShuffle.candidate))
        fresh
      }
      DistributedPipelinedShuffle.cleanup(pipelined, pipelinedOnly = reusePrefixes)
      selected = next
      select(next)
      collect(next)
    }

    try {
      select(pipelined)
      materializePrefixes(pipelined) match {
        case None =>
          runFallback("regular shuffle prefix no longer available", None, reusePrefixes = false)
        case Some(prefixes) =>
          try {
            collect(pipelined)
          } catch {
            case e: SparkException if e.getCondition == "CONCURRENT_SCHEDULER_INSUFFICIENT_SLOT" =>
              runFallback("insufficient free task slots", Some(e), reusePrefixes = true)
            case e: PipelinedGroupLostException =>
              runFallback("executor loss or shuffle fetch failure", Some(e), reusePrefixes = false)
            case e: SparkException if lostPrefixAtAdmission(e, prefixes) =>
              runFallback("regular shuffle prefix lost before admission", Some(e),
                reusePrefixes = false)
          }
      }
    } finally {
      DistributedPipelinedShuffle.cleanup(selected)
    }
  }

  override def executeCollect(): Array[InternalRow] = collectWithPlan(_.executeCollect())
  override private[spark] def executeCollectIterator(): (Long, Iterator[InternalRow]) = {
    // TakeOrderedAndProjectExec overrides executeCollect() to run a single job over its child,
    // but inherits SparkPlan.executeCollectIterator(), which delegates to doExecute() and inserts
    // an unmaterialized regular SinglePartition shuffle above the pipelined group.
    if (regularPlan.isInstanceOf[TakeOrderedAndProjectExec]) {
      logOrdinaryExecution("ordered Top-K iterator consumer")
      regularPlan.executeCollectIterator()
    } else {
      collectWithPlan(_.executeCollectIterator())
    }
  }

  // Build the result RDD in the same scope that last-attempt metrics see after unwrapping.
  override def executeTake(n: Int): Array[InternalRow] = regularPlan.executeTake(n)
  override def executeTail(n: Int): Array[InternalRow] = regularPlan.executeTail(n)

  override def executeToIterator(): Iterator[InternalRow] = {
    logOrdinaryExecution("partition-at-a-time iterator consumer")
    regularPlan.executeToIterator()
  }
  override protected def doExecute(): RDD[InternalRow] = {
    logOrdinaryExecution("RDD consumer")
    regularPlan.execute()
  }
}
