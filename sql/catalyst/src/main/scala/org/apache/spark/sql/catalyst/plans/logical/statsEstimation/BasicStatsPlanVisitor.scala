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

package org.apache.spark.sql.catalyst.plans.logical.statsEstimation

import org.apache.spark.sql.catalyst.planning.ScanOperation
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation

/**
 * A [[LogicalPlanVisitor]] that computes the statistics for the cost-based optimizer.
 */
object BasicStatsPlanVisitor extends LogicalPlanVisitor[Statistics] {

  /** Falls back to the estimation computed by [[SizeInBytesOnlyStatsPlanVisitor]]. */
  private def fallback(p: LogicalPlan): Statistics = SizeInBytesOnlyStatsPlanVisitor.visit(p)

  override def default(p: LogicalPlan): Statistics = p match {
    case p: LeafNode => p.computeStats()
    case _: LogicalPlan =>
      val stats = p.children.map(_.stats)
      val rowCount = if (stats.exists(_.rowCount.isEmpty)) {
        None
      } else {
        Some(stats.map(_.rowCount.get).filter(_ > 0L).product)
      }
      Statistics(sizeInBytes = stats.map(_.sizeInBytes).filter(_ > 0L).product, rowCount = rowCount)
  }

  override def visitAggregate(p: Aggregate): Statistics = {
    AggregateEstimation.estimate(p).getOrElse(fallback(p))
  }

  override def visitPartialAggregate(p: PartialAggregate): Statistics = {
    // A map-side partial aggregate only reduces rows within each partition and may bypass via
    // adaptive partial aggregation, so keep the child's row count as a conservative upper bound
    // while scaling sizeInBytes to the actual output schema and filtering attributeStats to
    // columns present in the output. When no buffer columns are added (pure deduplication), never
    // inflate sizeInBytes above childStats.sizeInBytes (e.g. for compressed Parquet/ORC scans),
    // which would otherwise demote non-equi broadcast joins.
    val childStats = p.child.stats
    val outputAttrStats = EstimationUtils.getOutputMap(childStats.attributeStats, p.output)
    val sizeInBytes = if (p.bufferAttributes.isEmpty && p.output == p.child.output) {
      childStats.sizeInBytes
    } else {
      val estimated = childStats.rowCount
        .map(EstimationUtils.getOutputSize(p.output, _, outputAttrStats))
        .getOrElse(fallback(p).sizeInBytes)
      if (p.bufferAttributes.isEmpty) childStats.sizeInBytes.min(estimated) else estimated
    }
    Statistics(
      sizeInBytes = sizeInBytes,
      rowCount = childStats.rowCount,
      attributeStats = outputAttrStats)
  }

  override def visitDistinct(p: Distinct): Statistics = {
    val child = p.child
    visitAggregate(Aggregate(child.output, child.output, child))
  }

  override def visitExcept(p: Except): Statistics = fallback(p)

  override def visitExpand(p: Expand): Statistics = fallback(p)

  override def visitFilter(p: Filter): Statistics = {
    val estimate = p match {
      case ScanOperation(projects, filtersStayUp, filtersPushDown,
          scan: DataSourceV2ScanRelation) if scan.shouldEstimateInferredFilters =>
        // Gather residual predicates through filters and deterministic projections, and include the
        // fully pushed predicates. Estimate this original group and the scan's inferred predicates
        // separately from the same unadjusted scan statistics. Since the inferred predicates are
        // implied by the originals, use the smaller row count to avoid counting their effect twice.
        scan.estimateStatsWithFilters(filtersPushDown ++ filtersStayUp).flatMap { stats =>
          if (projects == scan.output) {
            Some(stats)
          } else {
            ProjectEstimation.estimate(projects, stats)
          }
        }
      case _ => FilterEstimation(p).estimate
    }
    estimate.getOrElse(fallback(p))
  }

  override def visitGenerate(p: Generate): Statistics = default(p)

  override def visitGlobalLimit(p: GlobalLimit): Statistics = fallback(p)

  override def visitOffset(p: Offset): Statistics = fallback(p)

  override def visitIntersect(p: Intersect): Statistics = {
    val leftStats = p.left.stats
    val rightStats = p.right.stats
    val leftSize = leftStats.sizeInBytes
    val rightSize = rightStats.sizeInBytes
    if (leftSize < rightSize) {
      Statistics(sizeInBytes = leftSize, rowCount = leftStats.rowCount)
    } else {
      Statistics(sizeInBytes = rightSize, rowCount = rightStats.rowCount)
    }
  }

  override def visitJoin(p: Join): Statistics = {
    JoinEstimation(p).estimate.getOrElse(fallback(p))
  }

  override def visitLocalLimit(p: LocalLimit): Statistics = fallback(p)

  override def visitPivot(p: Pivot): Statistics = default(p)

  override def visitProject(p: Project): Statistics = {
    ProjectEstimation.estimate(p).getOrElse(fallback(p))
  }

  override def visitRepartition(p: Repartition): Statistics = fallback(p)

  override def visitRepartitionByExpr(p: RepartitionByExpression): Statistics = fallback(p)

  override def visitRebalancePartitions(p: RebalancePartitions): Statistics = fallback(p)

  override def visitSample(p: Sample): Statistics = fallback(p)

  override def visitScriptTransform(p: ScriptTransformation): Statistics = default(p)

  override def visitUnion(p: Union): Statistics = {
    UnionEstimation.estimate(p).getOrElse(fallback(p))
  }

  override def visitWindow(p: Window): Statistics = fallback(p)

  override def visitSort(p: Sort): Statistics = fallback(p)

  override def visitTail(p: Tail): Statistics = {
    fallback(p)
  }

  override def visitWithCTE(p: WithCTE): Statistics = fallback(p)
}
