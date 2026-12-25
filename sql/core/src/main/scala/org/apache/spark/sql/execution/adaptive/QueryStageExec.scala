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

package org.apache.spark.sql.execution.adaptive

import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.concurrent.Promise

import org.apache.spark.{MapOutputStatistics, SparkException}
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical.Statistics
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.columnar.CachedBatch
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.columnar.InMemoryTableScanLike
import org.apache.spark.sql.execution.exchange._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.StaticSQLConf
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.ThreadUtils

/**
 * A query stage is an independent subgraph of the query plan. AQE framework will materialize its
 * output before proceeding with further operators of the query plan. The data statistics of the
 * materialized output can be used to optimize the rest of the query plan.
 */
abstract class QueryStageExec extends LeafExecNode {

  /**
   * An id of this query stage which is unique in the entire query plan.
   */
  val id: Int

  /**
   * The sub-tree of the query plan that belongs to this query stage.
   */
  val plan: SparkPlan

  /**
   * Name of this query stage which is unique in the entire query plan.
   */
  val name: String = s"${this.getClass.getSimpleName}-$id"

  /**
   * Materialize this query stage, to prepare for the execution, like submitting map stages,
   * broadcasting data, etc. The caller side can use the returned [[Future]] to wait until this
   * stage is ready.
   */
  final def materialize(): Future[Any] = {
    logDebug(s"Materialize query stage: $name")
    doMaterialize()
  }

  protected def doMaterialize(): Future[Any]

  /**
   * Returns the runtime statistics after stage materialization.
   */
  def getRuntimeStatistics: Statistics

  /**
   * Compute the statistics of the query stage if executed, otherwise None.
   */
  def computeStats(): Option[Statistics] = if (isMaterialized) {
    val runtimeStats = getRuntimeStatistics
    val dataSize = runtimeStats.sizeInBytes.max(0)
    val numOutputRows = runtimeStats.rowCount.map(_.max(0))
    val attributeStats = runtimeStats.attributeStats
    Some(Statistics(dataSize, numOutputRows, attributeStats, isRuntime = true))
  } else {
    None
  }

  @transient
  @volatile
  protected var _resultOption = new AtomicReference[Option[Any]](None)

  private[adaptive] def resultOption: AtomicReference[Option[Any]] = _resultOption
  final def isMaterialized: Boolean = resultOption.get().isDefined

  @transient
  @volatile
  protected var _error = new AtomicReference[Option[Throwable]](None)

  def error: AtomicReference[Option[Throwable]] = _error
  final def hasFailed: Boolean = _error.get().isDefined

  override def output: Seq[Attribute] = plan.output
  override def outputPartitioning: Partitioning = plan.outputPartitioning
  override def outputOrdering: Seq[SortOrder] = plan.outputOrdering
  override def executeCollect(): Array[InternalRow] = plan.executeCollect()
  override def executeTake(n: Int): Array[InternalRow] = plan.executeTake(n)
  override def executeTail(n: Int): Array[InternalRow] = plan.executeTail(n)
  override def executeToIterator(): Iterator[InternalRow] = plan.executeToIterator()

  protected override def doExecute(): RDD[InternalRow] = plan.execute()
  override def supportsRowBased: Boolean = plan.supportsRowBased
  override def supportsColumnar: Boolean = plan.supportsColumnar
  protected override def doExecuteColumnar(): RDD[ColumnarBatch] = plan.executeColumnar()
  override def doExecuteBroadcast[T](): Broadcast[T] = plan.executeBroadcast()

  protected override def stringArgs: Iterator[Any] = Iterator.single(id)

  override def simpleStringWithNodeId(): String = {
    super.simpleStringWithNodeId() + computeStats().map(", " + _.toString).getOrElse("")
  }

  override def generateTreeString(
      depth: Int,
      lastChildren: java.util.ArrayList[Boolean],
      append: String => Unit,
      verbose: Boolean,
      prefix: String = "",
      addSuffix: Boolean = false,
      maxFields: Int,
      printNodeId: Boolean,
      printOutputColumns: Boolean,
      indent: Int = 0): Unit = {
    super.generateTreeString(depth,
      lastChildren,
      append,
      verbose,
      prefix,
      addSuffix,
      maxFields,
      printNodeId,
      printOutputColumns,
      indent)
    lastChildren.add(true)
    plan.generateTreeString(
      depth + 1, lastChildren, append, verbose, "", false, maxFields, printNodeId,
      printOutputColumns, indent)
    lastChildren.remove(lastChildren.size() - 1)
  }

  override protected[sql] def cleanupResources(): Unit = {
    plan.cleanupResources()
    super.cleanupResources()
  }
}

/**
 * There are 2 kinds of exchange query stages:
 *   1. Shuffle query stage. This stage materializes its output to shuffle files, and Spark launches
 *      another job to execute the further operators.
 *   2. Broadcast query stage. This stage materializes its output to an array in driver JVM. Spark
 *      broadcasts the array before executing the further operators.
 */
abstract class ExchangeQueryStageExec extends QueryStageExec {

  /**
   * Cancel the stage materialization if in progress with a reason; otherwise do nothing.
   */
  final def cancel(reason: String): Unit = {
    logDebug(s"Cancel query stage: $name")
    doCancel(reason)
  }

  protected def doCancel(reason: String): Unit

  /**
   * The canonicalized plan before applying query stage optimizer rules.
   */
  val _canonicalized: SparkPlan

  override def doCanonicalize(): SparkPlan = _canonicalized

  def newReuseInstance(newStageId: Int, newOutput: Seq[Attribute]): ExchangeQueryStageExec
}

/**
 * A shuffle query stage whose child is a [[ShuffleExchangeLike]] or [[ReusedExchangeExec]].
 *
 * @param id the query stage id.
 * @param plan the underlying plan.
 * @param _canonicalized the canonicalized plan before applying query stage optimizer rules.
 */
case class ShuffleQueryStageExec(
    override val id: Int,
    override val plan: SparkPlan,
    override val _canonicalized: SparkPlan) extends ExchangeQueryStageExec {

  @transient val shuffle = plan match {
    case s: ShuffleExchangeLike => s
    case ReusedExchangeExec(_, s: ShuffleExchangeLike) => s
    case _ =>
      throw SparkException.internalError(s"wrong plan for shuffle stage:\n ${plan.treeString}")
  }

  def advisoryPartitionSize: Option[Long] = shuffle.advisoryPartitionSize

  override protected def doMaterialize(): Future[Any] = shuffle.submitShuffleJob()

  override def newReuseInstance(
      newStageId: Int, newOutput: Seq[Attribute]): ExchangeQueryStageExec = {
    val reuse = ShuffleQueryStageExec(
      newStageId,
      ReusedExchangeExec(newOutput, shuffle),
      _canonicalized)
    reuse._resultOption = this._resultOption
    reuse._error = this._error
    reuse
  }

  override protected def doCancel(reason: String): Unit = shuffle.cancelShuffleJob(Option(reason))

  /**
   * Returns the Option[MapOutputStatistics]. If the shuffle map stage has no partition,
   * this method returns None, as there is no map statistics.
   */
  def mapStats: Option[MapOutputStatistics] = {
    assert(resultOption.get().isDefined, s"$name should already be ready")
    val stats = resultOption.get().get.asInstanceOf[MapOutputStatistics]
    Option(stats)
  }

  override def getRuntimeStatistics: Statistics = shuffle.runtimeStatistics
}

/**
 * A broadcast query stage whose child is a [[BroadcastExchangeLike]] or [[ReusedExchangeExec]].
 *
 * @param id the query stage id.
 * @param plan the underlying plan.
 * @param _canonicalized the canonicalized plan before applying query stage optimizer rules.
 */
case class BroadcastQueryStageExec(
    override val id: Int,
    override val plan: SparkPlan,
    override val _canonicalized: SparkPlan) extends ExchangeQueryStageExec {

  @transient val broadcast = plan match {
    case b: BroadcastExchangeLike => b
    case ReusedExchangeExec(_, b: BroadcastExchangeLike) => b
    case _ =>
      throw SparkException.internalError(s"wrong plan for broadcast stage:\n ${plan.treeString}")
  }

  override protected def doMaterialize(): Future[Any] = broadcast.submitBroadcastJob()

  override def newReuseInstance(
      newStageId: Int, newOutput: Seq[Attribute]): ExchangeQueryStageExec = {
    val reuse = BroadcastQueryStageExec(
      newStageId,
      ReusedExchangeExec(newOutput, broadcast),
      _canonicalized)
    reuse._resultOption = this._resultOption
    reuse._error = this._error
    reuse
  }

  override protected def doCancel(reason: String): Unit =
    broadcast.cancelBroadcastJob(Option(reason))

  override def getRuntimeStatistics: Statistics = broadcast.runtimeStatistics
}

/**
 * A table cache query stage whose child is a [[InMemoryTableScanLike]].
 *
 * @param id the query stage id.
 * @param plan the underlying plan.
 * @param context the adaptive execution context shared by stages of the same query.
 */
case class TableCacheQueryStageExec(
    override val id: Int,
    override val plan: SparkPlan,
    @transient context: AdaptiveExecutionContext) extends QueryStageExec {

  @transient val inMemoryTableScan = plan match {
    case i: InMemoryTableScanLike => i
    case _ =>
      throw SparkException.internalError(s"wrong plan for table cache stage:\n ${plan.treeString}")
  }

  @transient
  private lazy val future: Future[Unit] = {
    if (inMemoryTableScan.isMaterialized) {
      Future.successful(())
    } else {
      val rdd = inMemoryTableScan.baseCacheRDD()
      context.cacheBuilds.computeIfAbsent(rdd.id, _ => {
        sparkContext.submitJob(
          rdd,
          (_: Iterator[CachedBatch]) => (),
          0 until rdd.getNumPartitions,
          (_: Int, _: Unit) => (),
          ()
        )
      })
    }
  }

  override protected def doMaterialize(): Future[Any] = future

  // Use the underlying scan so distinct stage IDs do not prevent exchange reuse.
  override def doCanonicalize(): SparkPlan = inMemoryTableScan.canonicalized

  override def getRuntimeStatistics: Statistics = inMemoryTableScan.runtimeStatistics
}

/**
 * A query stage that wraps the shared inner [[AdaptiveSparkPlanExec]] materializing a reused CTE.
 *
 * All references to one CTE share a single inner AQE (keyed by cteId in
 * [[AdaptiveExecutionContext.cteAQERegistry]]); each reference gets its own stage whose `output`
 * remaps the inner AQE's (primary reference's) attribute ids into this reference's id space,
 * mirroring [[org.apache.spark.sql.execution.exchange.ReusedExchangeExec]]. Execution and stats
 * delegate to the inner AQE's post-iteration `executedPlan` so that going through the inner AQE's
 * own `execute()` (which would re-run iteration and wrap a result stage) is avoided.
 *
 * TODO: cancel the shared inner AQE when the outer query fails or no longer needs it, for example
 * after its consumers are dropped by a replan. This stage is not an [[ExchangeQueryStageExec]], so
 * the outer plan's stage cancellation does not reach it: until then the inner plan keeps running
 * its stages to completion, and the shuffles it registers after the query's cleanup are not
 * removed with the query's other shuffles.
 *
 * TODO: give each consumer its own adaptive read of the shared CTE shuffle. Every consumer reads
 * the inner root shuffle stage through this stage, which the AQE shuffle-read rules
 * (partition coalescing, local shuffle reads and skew splitting) do not wrap, so every consumer
 * reads all of the shuffle's planned partitions. Each consumer could instead read the shared map
 * output through its own AQE shuffle read, while a `forcePartitioning` pin keeps its exact layout.
 *
 * @param id the query stage id.
 * @param innerAQE the shared inner adaptive plan of the CTE.
 * @param output this reference's attributes.
 * @param _canonicalized the canonical form of the
 *                       [[org.apache.spark.sql.execution.exchange.CTEReuseExchange]] this stage
 *                       replaced, which is the canonical form of the CTE's shuffle. Like the
 *                       exchange query stages, the stage keeps the identity of the node it
 *                       replaced, so a freshly planned reference to the same CTE, such as a
 *                       dynamic-pruning build side, has the same result as this stage.
 */
case class CTEReuseQueryStageExec(
    override val id: Int,
    innerAQE: AdaptiveSparkPlanExec,
    override val output: Seq[Attribute],
    _canonicalized: SparkPlan) extends QueryStageExec {

  override val plan: SparkPlan = innerAQE

  override def doCanonicalize(): SparkPlan = _canonicalized

  override protected def doMaterialize(): Future[Any] = innerAQE.materialize()

  private[sql] lazy val updateAttr: Expression => Expression = {
    val originalAttrToNewAttr = AttributeMap(innerAQE.output.zip(output))
    e => e.transform {
      case attr: Attribute => originalAttrToNewAttr.getOrElse(attr, attr)
    }
  }

  /**
   * Consumers are planned against this stage's fixed `outputPartitioning`, so the RDD handed out
   * must have that many partitions. An inner AQE collapsed to an [[EmptyRelationExec]] executes as
   * a 0-partition RDD, and a group-less aggregate fused directly on a single-partition stage would
   * then run no task and drop its default row (count(*) over an empty CTE returning no row instead
   * of 0), so emit the advertised number of empty partitions instead. `EmptyRelationExec` never
   * reports `supportsColumnar`, so the columnar path cannot observe the collapsed plan.
   */
  override protected def doExecute(): RDD[InternalRow] = innerAQE.executedPlan match {
    case _: EmptyRelationExec =>
      sparkContext.parallelize(Seq.empty[InternalRow], outputPartitioning.numPartitions)
    case p => p.execute()
  }

  override protected def doExecuteColumnar(): RDD[ColumnarBatch] =
    innerAQE.executedPlan.executeColumnar()

  // Run the collecting executions against the inner AQE's post-iteration `executedPlan`, like
  // `doExecute`. The inherited `QueryStageExec` versions call these on `plan` (= innerAQE), which
  // re-drives the shared inner AQE through `withFinalPlanUpdate` and wraps a `ResultQueryStageExec`
  // at its root, breaking every other reference to the same CTE.
  override def executeCollect(): Array[InternalRow] = innerAQE.executedPlan.executeCollect()
  override def executeTake(n: Int): Array[InternalRow] = innerAQE.executedPlan.executeTake(n)
  override def executeTail(n: Int): Array[InternalRow] = innerAQE.executedPlan.executeTail(n)
  override def executeToIterator(): Iterator[InternalRow] =
    innerAQE.executedPlan.executeToIterator()

  // Report the inner plan's executed root, not the inner AdaptiveSparkPlanExec, which always claims
  // row support: a columnar-only root (e.g. from a columnar plugin) then gets a columnar-to-row
  // transition above this stage when a row-based consumer reads it.
  override def supportsRowBased: Boolean = innerAQE.executedPlan.supportsRowBased
  override def supportsColumnar: Boolean = innerAQE.executedPlan.supportsColumnar

  override def outputPartitioning: Partitioning = innerAQE.inputPlan.outputPartitioning match {
    case e: Expression => updateAttr(e).asInstanceOf[Partitioning]
    case other => other
  }

  override def outputOrdering: Seq[SortOrder] =
    innerAQE.inputPlan.outputOrdering.map(updateAttr(_).asInstanceOf[SortOrder])

  // When the inner AQE collapses to an empty relation (e.g. AQEPropagateEmptyRelation), its
  // executedPlan roots at an EmptyRelationExec rather than a shuffle stage, so report zero size and
  // zero rows, the statistics `EmptyRelation` itself reports, instead of asserting a
  // ShuffleQueryStageExec in `innerShuffleStage`. The outer plan's empty-relation propagation then
  // sees this reference as empty. `EmptyRelationExec.logical` is the plan it replaced, so its stats
  // are only the pre-collapse estimate.
  override def getRuntimeStatistics: Statistics = innerAQE.executedPlan match {
    case _: EmptyRelationExec => Statistics(sizeInBytes = 0, rowCount = Some(0))
    case _ => innerShuffleStage.getRuntimeStatistics
  }

  override def computeStats(): Option[Statistics] = super.computeStats().map { stats =>
    val remapped = AttributeMap(stats.attributeStats.toSeq.map { case (a, s) =>
      updateAttr(a).asInstanceOf[Attribute] -> s
    })
    stats.copy(attributeStats = remapped)
  }

  private def innerShuffleStage: ShuffleQueryStageExec = {
    assert(isMaterialized, "innerShuffleStage requires the CTE inner AQE to be materialized")
    innerAQE.executedPlan match {
      case s: ShuffleQueryStageExec => s
      case r: AQEShuffleReadExec =>
        r.child match {
          case s: ShuffleQueryStageExec => s
          case other =>
            throw SparkException.internalError(
              "Expected ShuffleQueryStageExec under AQEShuffleReadExec in CTE inner AQE, " +
                s"but got ${other.getClass.getSimpleName}")
        }
      case other =>
        throw SparkException.internalError(
          "Expected ShuffleQueryStageExec at the root of CTE inner AQE, " +
            s"but got ${other.getClass.getSimpleName}")
    }
  }
}

case class ResultQueryStageExec(
    override val id: Int,
    override val plan: SparkPlan,
    resultHandler: SparkPlan => Any) extends QueryStageExec {

  override def resetMetrics(): Unit = {
    plan.resetMetrics()
  }

  override protected def doMaterialize(): Future[Any] = {
    val javaFuture = SQLExecution.withThreadLocalCaptured(
      session,
      ResultQueryStageExec.executionContext) {
      resultHandler(plan)
    }
    val scalaPromise: Promise[Any] = Promise()
    javaFuture.whenComplete { (result: Any, exception: Throwable) =>
      if (exception != null) {
        scalaPromise.failure(exception match {
          case completionException: java.util.concurrent.CompletionException =>
            completionException.getCause
          case ex => ex
        })
      } else {
        scalaPromise.success(result)
      }
    }
    scalaPromise.future
  }

  // Result stage could be any SparkPlan, so we don't have a specific runtime statistics for it.
  override def getRuntimeStatistics: Statistics = Statistics.DUMMY
}

object ResultQueryStageExec {
  private[execution] val executionContext = ExecutionContext.fromExecutorService(
    ThreadUtils.newDaemonCachedThreadPool("ResultQueryStageExecution",
      SQLConf.get.getConf(StaticSQLConf.RESULT_QUERY_STAGE_MAX_THREAD_THRESHOLD)))
}
