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

import org.apache.spark.annotation.Unstable
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.internal.SQLConf

/**
 * A session policy can restrict Spark's pipelined shuffle candidates, not override safety checks.
 * All registered policies must agree to pipeline an exchange. Any policy can defer an AQE stage
 * or request a blocking boundary, for example to limit a group's peak memory use.
 */
@Unstable
trait PipelinedExchangePlacementPolicy extends Serializable {
  /** Whether `exchange` is eligible for pipelined shuffle execution within `plan`. */
  def canPipelineExchange(
      exchange: ShuffleExchangeLike, plan: SparkPlan, isAdaptive: Boolean, conf: SQLConf): Boolean =
    true

  /** Defer a ready exchange while other stages materialize. AQE ignores this to ensure progress. */
  def shouldDeferExchangeStage(exchange: Exchange, plan: SparkPlan, conf: SQLConf): Boolean = false

  /** Return the subset of candidate `SparkPlan.id`s that must remain blocking. */
  def selectSubgroupBarrierIds(
      candidateIds: Set[Int], plan: SparkPlan, isAdaptive: Boolean, conf: SQLConf): Set[Int] =
    Set.empty
}

@Unstable
object NoopPipelinedExchangePlacementPolicy extends PipelinedExchangePlacementPolicy

private[sql] object PipelinedExchangePlacementPolicy {
  def compose(policies: Seq[PipelinedExchangePlacementPolicy]): PipelinedExchangePlacementPolicy =
    policies match {
      case Seq() => NoopPipelinedExchangePlacementPolicy
      case Seq(single) => single
      case many =>
        new PipelinedExchangePlacementPolicy {
          override def canPipelineExchange(
              ex: ShuffleExchangeLike, plan: SparkPlan, aqe: Boolean, conf: SQLConf): Boolean =
            many.forall(_.canPipelineExchange(ex, plan, aqe, conf))
          override def shouldDeferExchangeStage(
              exchange: Exchange, plan: SparkPlan, conf: SQLConf): Boolean =
            many.exists(_.shouldDeferExchangeStage(exchange, plan, conf))
          override def selectSubgroupBarrierIds(
              ids: Set[Int], plan: SparkPlan, aqe: Boolean, conf: SQLConf): Set[Int] =
            many.iterator.flatMap(_.selectSubgroupBarrierIds(ids, plan, aqe, conf)).toSet
        }
    }

  // Local shuffle cannot mix regular and pipelined exchanges. A single barrier vetoes the group.
  def allowsLocalGroup(plan: SparkPlan, ids: Set[Int], isAdaptive: Boolean): Boolean = {
    val policy = plan.session.sessionState.pipelinedExchangePlacementPolicy
    if (policy eq NoopPipelinedExchangePlacementPolicy) return true
    val vetoed = plan.exists {
      case s: ShuffleExchangeExec if ids.contains(s.id) =>
        !policy.canPipelineExchange(s, plan, isAdaptive, plan.conf)
      case _ => false
    }
    !vetoed && !policy.selectSubgroupBarrierIds(ids, plan, isAdaptive, plan.conf).exists(ids)
  }
}
