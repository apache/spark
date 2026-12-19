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

import org.apache.spark.{MapOutputTrackerMaster, SparkEnv}
import org.apache.spark.annotation.Unstable
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.joins.ShuffledJoin
import org.apache.spark.sql.internal.SQLConf

/**
 * A session policy can restrict Spark's pipelined shuffle candidates, not override safety checks.
 * All registered policies must agree to pipeline an exchange. Any policy can defer an AQE stage
 * or request a blocking boundary, for example to limit a group's peak memory use.
 */
@Unstable
trait PipelinedExchangePlacementPolicy extends Serializable {
  /** Whether `exchange` is eligible for pipelined shuffle execution within `plan`. */
  def canPipelineExchange(exchange: ShuffleExchangeLike, plan: SparkPlan,
      isAdaptive: Boolean, conf: SQLConf): Boolean = true

  /** Defer a ready exchange while other stages materialize. AQE ignores this to ensure progress. */
  def shouldDeferExchangeStage(exchange: Exchange, plan: SparkPlan, conf: SQLConf): Boolean = false

  /** Return the subset of candidate `SparkPlan.id`s that must remain blocking. */
  def selectSubgroupBarrierIds(candidateIds: Set[Int], plan: SparkPlan,
      isAdaptive: Boolean, conf: SQLConf): Set[Int] = Set.empty
}

@Unstable
object NoopPipelinedExchangePlacementPolicy extends PipelinedExchangePlacementPolicy

private[sql] object PipelinedExchangePlacementPolicy {
  def compose(policies: Seq[PipelinedExchangePlacementPolicy]): PipelinedExchangePlacementPolicy =
    if (policies.isEmpty) NoopPipelinedExchangePlacementPolicy
    else if (policies.size == 1) policies.head
    else new PipelinedExchangePlacementPolicy {
      override def canPipelineExchange(
          ex: ShuffleExchangeLike, plan: SparkPlan, aqe: Boolean, conf: SQLConf): Boolean =
        policies.forall(_.canPipelineExchange(ex, plan, aqe, conf))
      override def shouldDeferExchangeStage(e: Exchange, plan: SparkPlan, conf: SQLConf): Boolean =
        policies.exists(_.shouldDeferExchangeStage(e, plan, conf))
      override def selectSubgroupBarrierIds(
          ids: Set[Int], plan: SparkPlan, aqe: Boolean, conf: SQLConf): Set[Int] =
        policies.iterator.flatMap(_.selectSubgroupBarrierIds(ids, plan, aqe, conf)).toSet
    }

  val barrier = TreeNodeTag[Unit]("pipelinedShuffleBarrier")

  def hasOutputs(s: ShuffleExchangeExec): Boolean = s.initializedShuffleId.exists { id =>
    SparkEnv.get.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
      .getNumAvailableOutputs(id) == s.numMappers
  }

  def localSuffix(plan: SparkPlan, ids: Set[Int], isAdaptive: Boolean): Set[Int] = {
    val policy = plan.session.sessionState.pipelinedExchangePlacementPolicy
    if (policy eq NoopPipelinedExchangePlacementPolicy) return ids
    val cuts = policy.selectSubgroupBarrierIds(ids, plan, isAdaptive, plan.conf)
    def allowed(s: ShuffleExchangeExec): Boolean =
      !cuts(s.id) && policy.canPipelineExchange(s, plan, isAdaptive, plan.conf)
    val suffix = Set.newBuilder[Int]
    def visit(p: SparkPlan): Boolean = p match {
      case j: ShuffledJoin if isAdaptive =>
        // AQE only admits the two immediate join inputs as a pair.
        val pair = j.collect { case s: ShuffleExchangeExec if ids(s.id) => s }
        if (pair.forall(allowed)) suffix ++= pair.map(_.id)
        else pair.foreach(_.setTagValue(barrier, ()))
        true
      case s: ShuffleExchangeExec if ids(s.id) && allowed(s) =>
        suffix += s.id
        visit(s.child)
      case s: ShuffleExchangeExec if ids(s.id) =>
        // Stop here: only AQE can materialize a missing prefix before the result job.
        if (isAdaptive) s.setTagValue(barrier, ())
        isAdaptive || hasOutputs(s)
      case _ => p.children.forall(visit)
    }
    if (visit(plan)) suffix.result() else Set.empty
  }
}
