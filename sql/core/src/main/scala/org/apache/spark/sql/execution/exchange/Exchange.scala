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

import org.apache.spark.{broadcast, SparkException}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeMap, Expression, SortOrder}
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.catalyst.trees.TreePattern._
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.ui.SparkListenerSQLAdaptiveExecutionUpdate
import org.apache.spark.sql.vectorized.ColumnarBatch

/**
 * Base class for operators that exchange data among multiple threads or processes.
 *
 * Exchanges are the key class of operators that enable parallelism. Although the implementation
 * differs significantly, the concept is similar to the exchange operator described in
 * "Volcano -- An Extensible and Parallel Query Evaluation System" by Goetz Graefe.
 */
abstract class Exchange extends UnaryExecNode {
  override def output: Seq[Attribute] = child.output
  final override val nodePatterns: Seq[TreePattern] = Seq(EXCHANGE)

  override def stringArgs: Iterator[Any] = super.stringArgs ++ Iterator(s"[plan_id=$id]")
}

/**
 * A wrapper for reused exchange to have different output, because two exchanges which produce
 * logically identical output will have distinct sets of output attribute ids, so we need to
 * preserve the original ids because they're what downstream operators are expecting.
 */
case class ReusedExchangeExec(override val output: Seq[Attribute], child: Exchange)
  extends LeafExecNode {

  override def supportsColumnar: Boolean = child.supportsColumnar

  // Ignore this wrapper for canonicalizing.
  override def doCanonicalize(): SparkPlan = child.canonicalized

  def doExecute(): RDD[InternalRow] = {
    child.execute()
  }

  override def doExecuteColumnar(): RDD[ColumnarBatch] = {
    child.executeColumnar()
  }

  override protected[sql] def doExecuteBroadcast[T](): broadcast.Broadcast[T] = {
    child.executeBroadcast()
  }

  // `ReusedExchangeExec` can have distinct set of output attribute ids from its child, we need
  // to update the attribute ids in `outputPartitioning` and `outputOrdering`.
  private[sql] lazy val updateAttr: Expression => Expression = {
    val originalAttrToNewAttr = AttributeMap(child.output.zip(output))
    e => e.transform {
      case attr: Attribute => originalAttrToNewAttr.getOrElse(attr, attr)
    }
  }

  override def outputPartitioning: Partitioning = child.outputPartitioning match {
    case e: Expression => updateAttr(e).asInstanceOf[Partitioning]
    case other => other
  }

  override def outputOrdering: Seq[SortOrder] = {
    child.outputOrdering.map(updateAttr(_).asInstanceOf[SortOrder])
  }

  override def verboseStringWithOperatorId(): String = {
    val reuse_op_str = ExplainUtils.getOpId(child)
    s"""
       |$formattedNodeName [Reuses operator id: $reuse_op_str]
       |${ExplainUtils.generateFieldString("Output", output)}
       |""".stripMargin
  }
}

/** Partial reads use ordinary shuffle because unread partitions can block pipelined writers. */
private[sql] case class PipelinedShuffleResultExec(regularPlan: SparkPlan, exchangeIds: Set[Int])
  extends LeafExecNode {
  override def output: Seq[Attribute] = regularPlan.output
  override def outputOrdering: Seq[SortOrder] = regularPlan.outputOrdering
  override def outputPartitioning: Partitioning = regularPlan.outputPartitioning

  @transient private lazy val fullInput =
    DistributedPipelinedShuffle.pipeline(regularPlan, exchangeIds)

  // An action and its asynchronous listener must see their own plan, even when two actions
  // collect the same Dataset concurrently. Outside those scopes expose the last completed plan.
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

  private def collectWithPlan[T](collect: SparkPlan => T): T = {
    val id = sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY)
    if (id == null || activePlan.get() == null) return collect(regularPlan)
    val qe = SQLExecution.getQueryExecution(id.toLong)
    if (qe == null || !(qe.executedPlan eq this)) return collect(regularPlan)

    def select(plan: SparkPlan): Unit = {
      activePlan.set(plan)
      sparkContext.listenerBus.post(SparkListenerSQLAdaptiveExecutionUpdate(id.toLong,
        SQLExecution.planDescription(qe, conf.uiExplainMode), SparkPlanInfo.fromSparkPlan(this)))
    }

    // A fresh plan owns its shuffle dependencies and SQL metrics for this action.
    val pipelined = fullInput.clone()
    try {
      select(pipelined)
      collect(pipelined)
    } catch {
      // DAGScheduler rejects before creating any stage. No task has executed or needs replay.
      case e: SparkException if e.getCondition == "CONCURRENT_SCHEDULER_INSUFFICIENT_SLOT" =>
        logDebug("Pipelined group could not acquire enough free slots; using regular shuffle.", e)
        val fallback = regularPlan.clone()
        fallback.foreach(_.unsetTagValue(DistributedPipelinedShuffle.candidate))
        select(fallback)
        collect(fallback)
    } finally {
      DistributedPipelinedShuffle.cleanup(pipelined)
    }
  }

  override def executeCollect(): Array[InternalRow] = collectWithPlan(_.executeCollect())
  override private[spark] def executeCollectIterator(): (Long, Iterator[InternalRow]) =
    if (regularPlan.isInstanceOf[TakeOrderedAndProjectExec]) regularPlan.executeCollectIterator()
    else collectWithPlan(_.executeCollectIterator())

  override def executeToIterator(): Iterator[InternalRow] = regularPlan.executeToIterator()
  override protected def doExecute(): RDD[InternalRow] = regularPlan.execute()
}
