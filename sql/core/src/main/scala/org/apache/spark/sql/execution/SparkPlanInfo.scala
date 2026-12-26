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

import java.util.IdentityHashMap

import scala.util.control.NonFatal

import org.apache.spark.annotation.DeveloperApi
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.plans.logical.{EmptyRelation, LogicalPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.adaptive.LogicalQueryStage
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.exchange.{PipelinedShuffleResultExec, ReusedExchangeExec}
import org.apache.spark.sql.execution.metric.SQLMetricInfo
import org.apache.spark.sql.internal.SQLConf

/**
 * :: DeveloperApi ::
 * Stores information about a SQL SparkPlan.
 */
@DeveloperApi
class SparkPlanInfo(
    val nodeName: String,
    val simpleString: String,
    val children: Seq[SparkPlanInfo],
    val metadata: Map[String, String],
    val metrics: Seq[SQLMetricInfo]) {

  override def hashCode(): Int = {
    // hashCode of simpleString should be good enough to distinguish the plans from each other
    // within a plan
    simpleString.hashCode
  }

  override def equals(other: Any): Boolean = other match {
    case o: SparkPlanInfo =>
      nodeName == o.nodeName && simpleString == o.simpleString && children == o.children
    case _ => false
  }
}

private[execution] object SparkPlanInfo {

  /**
   * The metadata key of an `InMemoryTableScan` giving the id of the cached plan it reads, see
   * [[SQLConf.DATAFRAME_CACHE_PLAN_INFO_ONCE_ENABLED]]. A read whose plan info has no children
   * reads the cached plan included under an earlier read with the same id.
   */
  val CACHED_PLAN_ID_KEY = "cachedPlanId"

  /** The state of the plan info of one plan being built. */
  private class BuildState {
    val includeCachedPlansOnce: Boolean =
      SQLConf.get.getConf(SQLConf.DATAFRAME_CACHE_PLAN_INFO_ONCE_ENABLED)

    // The cached plans included in the plan info so far.
    val includedCachedPlans: java.util.Set[SparkPlan] =
      java.util.Collections.newSetFromMap(new IdentityHashMap[SparkPlan, java.lang.Boolean]())

    // The plan info built so far for each plan. A plan reused by a `ReusedExchangeExec` or a
    // `ReusedSubqueryExec` is visited again, and must get the same plan info, which may leave
    // out cached plans included under it, so that the SQL UI graph can match the reuse.
    val planInfos = new IdentityHashMap[SparkPlan, SparkPlanInfo]()
  }

  private def fromLogicalPlan(plan: LogicalPlan, state: BuildState): SparkPlanInfo = {
    val childrenInfo = plan match {
      case LogicalQueryStage(_, physical) => Seq(fromSparkPlan(physical, state))
      case EmptyRelation(logical) => Seq(fromLogicalPlan(logical, state))
      case _ => (plan.children ++ plan.subqueries).map(fromLogicalPlan(_, state))
    }
    new SparkPlanInfo(
      plan.nodeName,
      plan.simpleString(SQLConf.get.maxToStringFields),
      childrenInfo,
      Map[String, String](),
      Seq.empty)
  }

  def fromSparkPlan(plan: SparkPlan): SparkPlanInfo = fromSparkPlan(plan, new BuildState)

  private def fromSparkPlan(plan: SparkPlan, state: BuildState): SparkPlanInfo = {
    if (state.includeCachedPlansOnce) {
      val known = state.planInfos.get(plan)
      if (known != null) {
        known
      } else {
        val info = newSparkPlanInfo(plan, state)
        state.planInfos.put(plan, info)
        info
      }
    } else {
      newSparkPlanInfo(plan, state)
    }
  }

  private def newSparkPlanInfo(plan: SparkPlan, state: BuildState): SparkPlanInfo = {
    val children = plan match {
      case ReusedExchangeExec(_, child) => child :: Nil
      case ReusedSubqueryExec(child) => child :: Nil
      case a: AdaptiveSparkPlanExec => a.executedPlan :: Nil
      case p: PipelinedShuffleResultExec => p.executedPlan :: Nil
      case stage: QueryStageExec => stage.plan :: Nil
      case inMemTab: InMemoryTableScanExec =>
        val cachedPlan = inMemTab.relation.cachedPlan
        // Every relation reading a cache shares its cached plan.
        if (!state.includeCachedPlansOnce || state.includedCachedPlans.add(cachedPlan)) {
          cachedPlan :: Nil
        } else {
          Nil
        }
      case rddScan: RDDScanExec => sparkPlanInfosFromRDD(rddScan.rdd)
      case EmptyRelationExec(logical) => (logical :: Nil)
      case _ => plan.children ++ plan.subqueries
    }
    val metrics = plan.metrics.toSeq.map { case (key, metric) =>
      new SQLMetricInfo(metric.name.getOrElse(key), metric.id, metric.metricType)
    }

    // dump the file scan metadata (e.g file path) to event log
    val metadata = plan match {
      case fileScan: FileSourceScanLike => fileScan.metadata
      // The id of a plan is unique in the driver, so it also tells apart the cached plans in the
      // plan infos of other queries that this one embeds, see `sparkPlanInfosFromRDD`.
      case inMemTab: InMemoryTableScanExec if state.includeCachedPlansOnce =>
        Map(CACHED_PLAN_ID_KEY -> inMemTab.relation.cachedPlan.id.toString)
      case _ => Map[String, String]()
    }
    val childrenInfo = children.flatMap {
      case child: SparkPlan =>
        Some(fromSparkPlan(child, state))
      case child: LogicalPlan =>
        Some(fromLogicalPlan(child, state))
      case child: SparkPlanInfo =>
        Some(child)
      case _ => None
    }
    new SparkPlanInfo(
      plan.nodeName,
      plan.simpleString(SQLConf.get.maxToStringFields),
      childrenInfo,
      metadata,
      metrics)
  }

  final lazy val EMPTY: SparkPlanInfo = new SparkPlanInfo("", "", Nil, Map.empty, Nil)

  private def sparkPlanInfosFromRDD(rdd: RDD[_]): Seq[SparkPlanInfo] = {
    // Walk only driver-side RDD dependency metadata. Dedupe by RDD id so shared lineage does not
    // duplicate the same internal SQL plan under a single RDDScanExec.
    val visitedRDDs = scala.collection.mutable.HashSet.empty[Int]
    val rddsToVisit = scala.collection.mutable.Queue.empty[RDD[_]]
    val planInfos = scala.collection.mutable.ArrayBuffer.empty[SparkPlanInfo]

    rddsToVisit.enqueue(rdd)
    while (rddsToVisit.nonEmpty) {
      val current = rddsToVisit.dequeue()
      if (visitedRDDs.add(current.id)) {
        current match {
          case sqlRDD: SQLExecutionRDD if sqlRDD.sparkPlanInfo != EMPTY =>
            planInfos += sqlRDD.sparkPlanInfo
          case _ =>
            try {
              current.dependencies.foreach(dep => rddsToVisit.enqueue(dep.rdd))
            } catch {
              case NonFatal(_) =>
            }
          }
      }
    }

    planInfos.toSeq
  }
}
