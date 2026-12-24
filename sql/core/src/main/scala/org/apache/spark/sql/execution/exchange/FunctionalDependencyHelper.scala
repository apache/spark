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

import org.apache.spark.sql.catalyst.expressions.{Alias, Ascending, Attribute, Descending, NullsFirst, NullsLast, SortDirection, SortOrder}
import org.apache.spark.sql.catalyst.optimizer.BuildRight
import org.apache.spark.sql.catalyst.plans.{InnerLike, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.plans.physical.{ClusteredDistribution, Distribution, HashPartitioning, HashPartitioningLike, OrderedDistribution, Partitioning, PartitioningCollection, RangePartitioning}
import org.apache.spark.sql.connector.catalog.constraints.Constraint.ValidationStatus
import org.apache.spark.sql.connector.catalog.constraints.FunctionalDependency
import org.apache.spark.sql.connector.expressions.{SortDirection => V2SortDirection}
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.adaptive.{AQEShuffleReadExec, BroadcastQueryStageExec, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.aggregate.BaseAggregateExec
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, GroupPartitionsExec}
import org.apache.spark.sql.execution.joins.{BaseJoinExec, BroadcastHashJoinExec}
import org.apache.spark.sql.execution.window.WindowExecBase
import org.apache.spark.sql.internal.SQLConf

/**
 * A resolved, explicit functional dependency `source -> target` between two output attributes of a
 * physical plan, with an optional ordering direction matching Iceberg's functional dependency
 * constraint semantics.
 *
 * Comparisons are null-safe (`null` equals `null`):
 * - Equal `source` values imply equal `target` values.
 * - When `direction` is `Some(Ascending)`, ordering by `source ASC NULLS FIRST` implies ordering
 *   by `target ASC NULLS FIRST` (and `source DESC NULLS LAST` implies `target DESC NULLS LAST`).
 * - When `direction` is `Some(Descending)`, ordering by `source ASC NULLS FIRST` implies ordering
 *   by `target DESC NULLS LAST` (and `source DESC NULLS LAST` implies `target ASC NULLS FIRST`).
 */
private[exchange] case class ResolvedFunctionalDependency(
    source: Attribute,
    target: Attribute,
    direction: Option[SortDirection])

/**
 * Helper used by [[EnsureRequirements]] and [[ValidateRequirements]] to check whether a physical
 * plan satisfies distribution, repartition, or ordering requirements using explicit, trusted
 * [[FunctionalDependency]] table constraints.
 *
 * Only explicit constraints declared on source tables are considered (no transitive closure or
 * implicit inference from key constraints).
 */
private[exchange] object FunctionalDependencyHelper {

  /**
   * Collects explicit, trusted [[ResolvedFunctionalDependency]] constraints that hold on `plan`.
   * Returns empty when `spark.sql.optimizer.functionalDependency.enabled` is false.
   */
  def collectFunctionalDependencies(plan: SparkPlan): Seq[ResolvedFunctionalDependency] = {
    if (!SQLConf.get.functionalDependencyOptimizationEnabled) {
      return Seq.empty
    }
    collectFDs(plan)
  }

  private def collectFDs(plan: SparkPlan): Seq[ResolvedFunctionalDependency] = plan match {
    case scan: BatchScanExec if scan.table != null =>
      val resolver = SQLConf.get.resolver
      val constraints = Option(scan.table.constraints()).getOrElse(Array.empty)
      constraints.iterator.collect {
        case fd: FunctionalDependency if isTrusted(fd) =>
          for {
            sourceAttr <- resolveReference(fd.source().fieldNames(), scan.output, resolver)
            targetAttr <- resolveReference(fd.target().fieldNames(), scan.output, resolver)
            if !sourceAttr.semanticEquals(targetAttr)
          } yield {
            val dir = Option(fd.direction()).map {
              case V2SortDirection.ASCENDING => Ascending
              case V2SortDirection.DESCENDING => Descending
            }
            ResolvedFunctionalDependency(sourceAttr, targetAttr, dir)
          }
      }.flatten.toSeq

    case p: ProjectExec =>
      val childFDs = collectFDs(p.child)
      if (childFDs.isEmpty) {
        Seq.empty
      } else {
        val aliasMap = p.projectList.collect {
          case a @ Alias(attr: Attribute, _) => attr.exprId -> a.toAttribute
        }
        val aliased = aliasMap.flatMap { case (origId, aliasAttr) =>
          childFDs.flatMap { fd =>
            val srcMatch = fd.source.exprId == origId
            val tgtMatch = fd.target.exprId == origId
            if (srcMatch && tgtMatch) {
              None
            } else if (srcMatch) {
              Some(fd.copy(source = aliasAttr))
            } else if (tgtMatch) {
              Some(fd.copy(target = aliasAttr))
            } else {
              None
            }
          }
        }
        (childFDs ++ aliased).distinct
      }

    case _: FilterExec | _: SortExec | _: ShuffleExchangeLike | _: BroadcastExchangeLike |
        _: BaseAggregateExec | _: WindowExecBase | _: LocalLimitExec | _: GlobalLimitExec |
        _: SampleExec | _: CoalesceExec | _: InputAdapter | _: WholeStageCodegenExec |
        _: ColumnarToRowTransition | _: RowToColumnarTransition | _: AQEShuffleReadExec |
        _: GroupPartitionsExec =>
      collectFDs(plan.children.head)

    case s: ShuffleQueryStageExec =>
      collectFDs(s.plan)

    case b: BroadcastQueryStageExec =>
      collectFDs(b.plan)

    case r: ReusedExchangeExec =>
      val childFDs = collectFDs(r.child)
      if (childFDs.isEmpty || r.child.output.length != r.output.length) {
        Seq.empty
      } else {
        val attrMap = r.child.output.map(_.exprId).zip(r.output).toMap
        childFDs.flatMap { fd =>
          for {
            src <- attrMap.get(fd.source.exprId)
            tgt <- attrMap.get(fd.target.exprId)
          } yield fd.copy(source = src, target = tgt)
        }
      }

    case j: BaseJoinExec =>
      j.joinType match {
        case _: InnerLike => collectFDs(j.left) ++ collectFDs(j.right)
        case LeftSemi | LeftAnti | LeftOuter => collectFDs(j.left)
        case RightOuter => collectFDs(j.right)
        case _ => Seq.empty
      }

    case _ =>
      Seq.empty
  }

  private def isTrusted(fd: FunctionalDependency): Boolean = {
    fd.validationStatus() == ValidationStatus.VALID ||
      (fd.validationStatus() == ValidationStatus.UNVALIDATED && fd.rely())
  }

  private def resolveReference(
      fieldNames: Array[String],
      output: Seq[Attribute],
      resolver: (String, String) => Boolean): Option[Attribute] = {
    if (fieldNames == null || fieldNames.length != 1) {
      None
    } else {
      val name = fieldNames(0)
      output.find(attr => resolver(attr.name, name))
    }
  }

  /**
   * Returns true if `child` already satisfies the repartitioning `upper` via explicit trusted
   * functional dependencies, so that a redundant `REPARTITION_BY_COL` or `REPARTITION_BY_NUM`
   * [[ShuffleExchangeExec]] can be removed before distribution/ordering rules run.
   */
  def satisfiesRepartition(
      child: SparkPlan,
      upper: Partitioning,
      shuffleOrigin: ShuffleOrigin): Boolean = {
    val reqNumPartitions = Option.when(shuffleOrigin == REPARTITION_BY_NUM)(upper.numPartitions)
    upper match {
      case h: HashPartitioning =>
        // Only a shuffled layout stands in for a repartition the user asked for. A storage layout
        // or a single partition may cluster the rows too, but on a partition count nobody chose.
        val required = ClusteredDistribution(
          h.expressions,
          requireAllClusterKeys = false,
          requiredNumPartitions = reqNumPartitions)
        widenClustering(child, required).exists { widened =>
          effectivePartitionings(child, requireOrderPreserving = false).exists {
            case p @ (_: HashPartitioningLike | _: RangePartitioning) => p.satisfies(widened)
            case _ => false
          }
        }
      case r: RangePartitioning =>
        reqNumPartitions.forall(_ == child.outputPartitioning.numPartitions) &&
          satisfiesDistribution(child, OrderedDistribution(r.ordering))
      case _ =>
        false
    }
  }

  /**
   * Returns true if `plan` satisfies `distribution` via explicit trusted functional dependencies.
   *
   * This answers for `plan` alone. It says that rows with equal keys share a partition, not which
   * partition that is, so it must not be used to line `plan` up with another child of a join. See
   * `EnsureRequirements.resolveEachChild`.
   */
  def satisfiesDistribution(plan: SparkPlan, distribution: Distribution): Boolean = {
    distribution match {
      case c: ClusteredDistribution =>
        widenClustering(plan, c).exists { widened =>
          effectivePartitionings(plan, requireOrderPreserving = false).exists(_.satisfies(widened))
        }

      case o: OrderedDistribution =>
        val fds = collectFunctionalDependencies(plan)
        fds.nonEmpty && effectivePartitionings(plan, requireOrderPreserving = true).exists {
          case r: RangePartitioning =>
            o.requiredNumPartitions.forall(_ == r.numPartitions) &&
              orderingSatisfiesWithFDs(r.ordering, o.ordering, fds)
          case _ =>
            false
        }

      case _ =>
        false
    }
  }

  /**
   * `required` with the columns its keys determine on `plan` added to the keys, or `None` when
   * there are none to add.
   *
   * Rows that agree on the keys of `required` also agree on the added columns, so a partitioning
   * that satisfies the widened distribution satisfies `required`. Asking the partitioning itself
   * covers every layout it knows how to answer for, such as a `bucket(4, sk)` for `id -> sk`.
   *
   * The widened distribution never allows spreading NULL keys. `required` may allow it for rows
   * whose own keys are NULL, but an added column can be NULL where those keys are not. A
   * `NullAwareHashPartitioning` on such a column splits rows that `required` keeps together.
   */
  def widenClustering(
      plan: SparkPlan,
      required: ClusteredDistribution): Option[ClusteredDistribution] = {
    if (required.requireAllClusterKeys) {
      None
    } else {
      val determined = collectFunctionalDependencies(plan).collect {
        case fd if required.isClusterKey(fd.source) && !required.isClusterKey(fd.target) =>
          fd.target
      }
      Option.when(determined.nonEmpty)(required.copy(
        clustering = required.clustering ++ determined, allowNullKeySpreading = false))
    }
  }

  /**
   * Returns true if `plan` satisfies `requiredOrdering` via explicit trusted ordered functional
   * dependencies.
   */
  def satisfiesOrdering(plan: SparkPlan, requiredOrdering: Seq[SortOrder]): Boolean = {
    if (requiredOrdering.isEmpty) {
      return true
    }
    val fds = collectFunctionalDependencies(plan)
    if (fds.isEmpty) {
      return false
    }
    effectiveOrderings(plan).exists { actualOrdering =>
      orderingSatisfiesWithFDs(actualOrdering, requiredOrdering, fds)
    }
  }

  /**
   * Collects flattened partitionings from `plan` and any unary ancestors/descendants that preserve
   * row-to-partition assignment (e.g. partial aggregates or projections that dropped a partitioning
   * column from their output while keeping a functionally determining column).
   */
  private def effectivePartitionings(
      plan: SparkPlan,
      requireOrderPreserving: Boolean): Seq[Partitioning] = {
    val own = PartitioningCollection.flatten(plan.outputPartitioning)
    val below = plan match {
      case _: ProjectExec | _: FilterExec | _: LocalLimitExec |
          _: InputAdapter | _: WholeStageCodegenExec |
          _: ColumnarToRowTransition | _: RowToColumnarTransition =>
        effectivePartitionings(plan.children.head, requireOrderPreserving)
      case _: SortExec =>
        effectivePartitionings(plan.children.head, requireOrderPreserving)
      case _: BaseAggregateExec | _: WindowExecBase if !requireOrderPreserving =>
        effectivePartitionings(plan.children.head, requireOrderPreserving)
      case j: BroadcastHashJoinExec if !requireOrderPreserving =>
        // Every output row stays in the partition of the streamed row it comes from.
        effectivePartitionings(
          if (j.buildSide == BuildRight) j.left else j.right, requireOrderPreserving)
      case _ =>
        Seq.empty
    }
    own ++ below
  }

  /**
   * Collects orderings from `plan` and any unary descendants that preserve row order within each
   * partition (e.g. projections or filters that dropped the original sort key while keeping a
   * functionally determined target column).
   */
  private def effectiveOrderings(plan: SparkPlan): Seq[Seq[SortOrder]] = {
    val own = if (plan.outputOrdering.nonEmpty) Seq(plan.outputOrdering) else Seq.empty
    val below = plan match {
      case _: ProjectExec | _: FilterExec | _: LocalLimitExec |
          _: InputAdapter | _: WholeStageCodegenExec |
          _: ColumnarToRowTransition | _: RowToColumnarTransition =>
        effectiveOrderings(plan.children.head)
      case _ =>
        Seq.empty
    }
    own ++ below
  }

  /**
   * Checks whether `actualOrdering` satisfies `requiredOrdering` using explicit ordered FDs.
   *
   * At position `i`, `actualOrdering(i)` satisfies `requiredOrdering(i)` either directly or via an
   * explicit ordered FD `source -> target` with matching direction and null ordering. When an FD is
   * used at position `i`, further tie-breaker keys (`i + 1 < requiredOrdering.length`) are only
   * preserved if the FD is bidirectional (i.e. an explicit `target -> source` also exists).
   */
  private def orderingSatisfiesWithFDs(
      actualOrdering: Seq[SortOrder],
      requiredOrdering: Seq[SortOrder],
      fds: Seq[ResolvedFunctionalDependency]): Boolean = {
    if (requiredOrdering.isEmpty) {
      return true
    }
    if (requiredOrdering.length > actualOrdering.length) {
      return false
    }

    var i = 0
    while (i < requiredOrdering.length) {
      val actual = actualOrdering(i)
      val req = requiredOrdering(i)
      if (!actual.satisfies(req)) {
        val matchingFD = findImplyingOrderedFD(actual, req, fds)
        matchingFD match {
          case Some(fd) =>
            val hasMoreKeys = i + 1 < requiredOrdering.length
            if (hasMoreKeys && !isBidirectional(fd, fds)) {
              return false
            }
          case None =>
            return false
        }
      }
      i += 1
    }
    true
  }

  private def findImplyingOrderedFD(
      actual: SortOrder,
      required: SortOrder,
      fds: Seq[ResolvedFunctionalDependency]): Option[ResolvedFunctionalDependency] = {
    fds.find { fd =>
      fd.direction.exists { dir =>
        actual.children.exists(_.semanticEquals(fd.source)) &&
          required.child.semanticEquals(fd.target) &&
          directionMatches(dir, actual, required)
      }
    }
  }

  private def directionMatches(
      fdDirection: SortDirection,
      actual: SortOrder,
      required: SortOrder): Boolean = {
    fdDirection match {
      case Ascending =>
        (actual.direction == Ascending && actual.nullOrdering == NullsFirst &&
          required.direction == Ascending && required.nullOrdering == NullsFirst) ||
        (actual.direction == Descending && actual.nullOrdering == NullsLast &&
          required.direction == Descending && required.nullOrdering == NullsLast)
      case Descending =>
        (actual.direction == Ascending && actual.nullOrdering == NullsFirst &&
          required.direction == Descending && required.nullOrdering == NullsLast) ||
        (actual.direction == Descending && actual.nullOrdering == NullsLast &&
          required.direction == Ascending && required.nullOrdering == NullsFirst)
    }
  }

  private def isBidirectional(
      fd: ResolvedFunctionalDependency,
      fds: Seq[ResolvedFunctionalDependency]): Boolean = {
    fds.exists { rev =>
      rev.source.semanticEquals(fd.target) && rev.target.semanticEquals(fd.source)
    }
  }
}
