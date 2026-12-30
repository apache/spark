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

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

import org.apache.spark.internal.{LogKeys}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.physical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.InternalRowComparableWrapper
import org.apache.spark.sql.connector.catalog.functions.Reducer
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.adaptive.{BroadcastQueryStageExec, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.joins.{
  BroadcastHashJoinExec, ShuffledHashJoinExec, SortMergeJoinExec, StoragePartitionJoinParams}
import org.apache.spark.sql.execution.python.AttachDistributedSequenceExec
import org.apache.spark.sql.internal.SQLConf

/**
 * Ensures that the [[org.apache.spark.sql.catalyst.plans.physical.Partitioning Partitioning]]
 * of input data meets the
 * [[org.apache.spark.sql.catalyst.plans.physical.Distribution Distribution]] requirements for
 * each operator by inserting [[ShuffleExchangeExec]] Operators where required.  Also ensure that
 * the input partition ordering requirements are met.
 *
 * @param optimizeOutRepartition A flag to indicate that if this rule should optimize out
 *                               user-specified repartition shuffles or not. This is mostly true,
 *                               but can be false in AQE when AQE optimization may change the plan
 *                               output partitioning and need to retain the user-specified
 *                               repartition shuffles in the plan.
 * @param requiredDistribution The root required distribution we should ensure. This value is used
 *                             in AQE in case we change final stage output partitioning.
 */
case class EnsureRequirements(
    optimizeOutRepartition: Boolean = true,
    requiredDistribution: Option[Distribution] = None)
  extends Rule[SparkPlan] {

  private def ensureDistributionAndOrdering(
      parent: Option[SparkPlan],
      originalChildren: Seq[SparkPlan],
      requiredChildDistributions: Seq[Distribution],
      requiredChildOrderings: Seq[Seq[SortOrder]],
      shuffleOrigin: ShuffleOrigin): Seq[SparkPlan] = {
    assert(requiredChildDistributions.length == originalChildren.length)
    assert(requiredChildOrderings.length == originalChildren.length)
    // A scan carrying `applyPartialClustering` whose enclosing partially clustered join has not
    // been passed yet was already aligned (along with every operator up to that join) by an
    // earlier run of this rule, e.g. before `OptimizeSkewedJoin` re-applies `EnsureRequirements`.
    // Keep `originalChildren` so the re-run neither re-derives the alignment nor inserts a
    // shuffle above a replicated scan, while restoring any child orderings changed by join-key
    // reordering.
    if (originalChildren.exists(hasPartiallyClusteredScanOutsideJoin) &&
        originalChildren.zip(requiredChildDistributions).forall {
          case (c, _: ClusteredDistribution | _: OrderedDistribution | AllTuples) =>
            hasPartiallyClusteredOutput(c)
          case (c, d) => c.outputPartitioning.satisfies(d)
        }) {
      return originalChildren.zip(requiredChildOrderings).map { case (child, requiredOrdering) =>
        if (SortOrder.orderingSatisfies(child.outputOrdering, requiredOrdering)) {
          child
        } else {
          SortExec(requiredOrdering, global = false, child = child)
        }
      }
    }
    // Ensure that the operator's children satisfy their output distribution requirements.
    var children = originalChildren.zip(requiredChildDistributions).map {
      case (child, distribution) if child.outputPartitioning.satisfies(distribution) =>
        ensureOrdering(child, distribution)
      case (child, BroadcastDistribution(mode)) =>
        BroadcastExchangeExec(mode, child)
      case (child, distribution) =>
        val numPartitions = distribution.requiredNumPartitions
          .getOrElse(conf.numShufflePartitions)
        distribution match {
          case _: StatefulOpClusteredDistribution =>
            ShuffleExchangeExec(
              distribution.createPartitioning(numPartitions), child,
              REQUIRED_BY_STATEFUL_OPERATOR)

          case _ =>
            ShuffleExchangeExec(
              distribution.createPartitioning(numPartitions), child, shuffleOrigin)
        }
    }

    // Get the indexes of children which have specified distribution requirements and need to be
    // co-partitioned.
    val childrenIndexes = requiredChildDistributions.zipWithIndex.filter {
      case (_: ClusteredDistribution, _) => true
      case _ => false
    }.map(_._2)

    // Special case: if all sides of the join are single partition and it's physical size less than
    // or equal spark.sql.maxSinglePartitionBytes.
    val preferSinglePartition = childrenIndexes.forall { i =>
      children(i).outputPartitioning == SinglePartition &&
        children(i).logicalLink
          .forall(_.stats.sizeInBytes <= conf.getConf(SQLConf.MAX_SINGLE_PARTITION_BYTES))
    }

    // If there are more than one children, we'll need to check partitioning & distribution of them
    // and see if extra shuffles are necessary.
    if (childrenIndexes.length > 1 && !preferSinglePartition) {
      val specs = childrenIndexes.map(i => {
        val requiredDist = requiredChildDistributions(i)
        assert(requiredDist.isInstanceOf[ClusteredDistribution],
          s"Expected ClusteredDistribution but found ${requiredDist.getClass.getSimpleName}")
        i -> children(i).outputPartitioning.createShuffleSpec(
          requiredDist.asInstanceOf[ClusteredDistribution])
      }).toMap

      // Find out the shuffle spec that gives better parallelism. Currently this is done by
      // picking the spec with the largest number of partitions.
      //
      // NOTE: this is not optimal for the case when there are more than 2 children. Consider:
      //   (10, 10, 11)
      // where the number represent the number of partitions for each child, it's better to pick 10
      // here since we only need to shuffle one side - we'd need to shuffle two sides if we pick 11.
      //
      // However this should be sufficient for now since in Spark nodes with multiple children
      // always have exactly 2 children.

      // Whether we should consider `spark.sql.shuffle.partitions` and ensure enough parallelism
      // during shuffle. To achieve a good trade-off between parallelism and shuffle cost, we only
      // consider the minimum parallelism iff ALL children need to be re-shuffled.
      //
      // A child needs to be re-shuffled iff either one of below is true:
      //   1. It can't create partitioning by itself, i.e., `canCreatePartitioning` returns false
      //      (as for the case of `RangePartitioning`), therefore it needs to be re-shuffled
      //      according to other shuffle spec.
      //   2. It already has `ShuffleExchangeLike`, so we can re-use existing shuffle without
      //      introducing extra shuffle.
      //
      // On the other hand, in scenarios such as:
      //   HashPartitioning(5) <-> HashPartitioning(6)
      // while `spark.sql.shuffle.partitions` is 10, we'll only re-shuffle the left side and make it
      // HashPartitioning(6).
      val shouldConsiderMinParallelism = specs.forall(p =>
        !p._2.canCreatePartitioning || children(p._1).isInstanceOf[ShuffleExchangeLike]
      )
      // Choose all the specs that can be used to shuffle other children
      val candidateSpecs = specs
          .filter(_._2.canCreatePartitioning)
          .filter {
            // To choose a KeyGroupedShuffleSpec, we must be able to push down SPJ parameters into
            // the scan (for join key positions). If these parameters can't be pushed down, this
            // spec can't be used to shuffle other children.
            case (idx, s: KeyGroupedShuffleSpec) =>
              canPushDownSPJParamsToScan(children(idx)) &&
                !isBuiltFromReducedScan(children(idx), s) &&
                !hasReducedScanOutsideJoin(children(idx))
            // A nested join reports a collection, and any of its members can end up as the best
            // member the other side is shuffled onto.
            case (idx, s: ShuffleSpecCollection) =>
              !hasMemberBuiltFromReducedScan(children(idx), s)
            case _ => true
          }
          .filter(p => !shouldConsiderMinParallelism ||
              children(p._1).outputPartitioning.numPartitions >= conf.defaultNumShufflePartitions)
      val bestSpecOpt = if (candidateSpecs.isEmpty) {
        None
      } else {
        // When choosing specs, we should consider those children with no `ShuffleExchangeLike` node
        // first. For instance, if we have:
        //   A: (No_Exchange, 100) <---> B: (Exchange, 120)
        // it's better to pick A and change B to (Exchange, 100) instead of picking B and insert a
        // new shuffle for A.
        val candidateSpecsWithoutShuffle = candidateSpecs.filter { case (k, _) =>
          !children(k).isInstanceOf[ShuffleExchangeLike]
        }
        val finalCandidateSpecs = if (candidateSpecsWithoutShuffle.nonEmpty) {
          candidateSpecsWithoutShuffle
        } else {
          candidateSpecs
        }
        // Pick the spec with the best parallelism
        Some(finalCandidateSpecs.values.maxBy(_.numPartitions))
      }

      // Check if the following conditions are satisfied:
      //   1. There are exactly two children (e.g., join). Note that Spark doesn't support
      //      multi-way join at the moment, so this check should be sufficient.
      //   2. All children are of the compatible key group partitioning or
      //      compatible shuffle partition id pass through partitioning
      // If both are true, skip shuffle.
      val areChildrenCompatible = parent.isDefined &&
          children.length == 2 && childrenIndexes.length == 2 && {
        val left = children.head
        val right = children(1)

        // key group compatibility check
        val newChildren = checkKeyGroupCompatible(
          parent.get, left, right, requiredChildDistributions)
        if (newChildren.isDefined) {
          children = newChildren.get
          true
        } else {
          // If key group check fails, check ShufflePartitionIdPassThrough compatibility
          checkShufflePartitionIdPassThroughCompatible(
            left, right, requiredChildDistributions)
        }
      }

      // A `ShuffleSpecCollection` answers `isCompatibleWith` if *any* of its members does, so the
      // collection alone does not say which member the sides agreed on. The projection pushed into
      // a compatible child and the partitioning built for a re-shuffled child both have to come
      // from one member, otherwise the sides end up grouped on different keys, or on a key set the
      // child does not even have. Pick that member once, preferring the finest when several
      // qualify. Only the branch that shuffles a child reads these, hence `lazy`.
      // A child with a member built from a reduced scan only looks compatible on the transform
      // the scan still reports, so it is shuffled onto the best spec instead.
      // Compatible transforms can report the same raw partition values for different keys.
      // `isCompatibleWith` accepts that, so a child whose member uses another function is
      // shuffled onto the best spec instead.
      def sameFunctions(a: ShuffleSpec, b: ShuffleSpec): Boolean = (a, b) match {
        case (x: KeyGroupedShuffleSpec, y: KeyGroupedShuffleSpec) =>
          x.isCompatibleWith(y) &&
            x.partitioning.expressions.zip(y.partitioning.expressions).forall {
              case (l: TransformExpression, r: TransformExpression) => l.isSameFunction(r)
              case _ => true
            }
        case (ShuffleSpecCollection(xs), _) => xs.exists(sameFunctions(_, b))
        case (_, ShuffleSpecCollection(ys)) => ys.exists(sameFunctions(a, _))
        case _ => a.isCompatibleWith(b)
      }
      lazy val matchedIndexes = bestSpecOpt.toSeq.flatMap { best =>
        childrenIndexes.filter(i => sameFunctions(best, specs(i)) &&
          !hasMemberBuiltFromReducedScan(children(i), specs(i)))
      }
      // A nested one-side shuffle keeps its own layout. Join key positions that narrow it
      // would regroup the scan beside it and leave the shuffle behind.
      def canReuse(idx: Int, member: ShuffleSpec): Boolean =
        matchedIndexes.contains(idx) &&
          !positionsRegroupBesideShuffle(children(idx), specs(idx), member)

      lazy val bestMemberOpt = bestSpecOpt.flatMap { best =>
        val matchedMembers = matchedIndexes.map(i => flattenSpec(specs(i)))
        // No member serving every matched child means there is no layout to align them on, so they
        // all take the ordinary shuffle. That needs three or more clustered children, since with
        // two the member that reported the match serves both, and no operator has three today.
        flattenSpec(best)
          .filter(m => matchedMembers.forall(_.exists(m.isCompatibleWith)))
          // An empty layout can pair as it stands, but cannot receive shuffled rows.
          .filter {
            case k: KeyGroupedShuffleSpec if k.numPartitions == 0 =>
              childrenIndexes.forall(i => canReuse(i, k))
            case _ => true
          }
          .maxByOption(_.numPartitions)
      }

      children = children.zip(requiredChildDistributions).zipWithIndex.map {
        case ((child, _), idx) if areChildrenCompatible ||
            !childrenIndexes.contains(idx) =>
          child
        case ((child, dist), idx) =>
          if (bestMemberOpt.exists(canReuse(idx, _))) {
            // The positions come from this child's own matching member, since they index into its
            // own partition expressions -- the chosen best member only says which member of it the
            // two sides agreed on.
            val bestMember = bestMemberOpt.get
            flattenSpec(specs(idx)).find(bestMember.isCompatibleWith) match {
              // If `areChildrenCompatible` is false, we can still perform SPJ
              // by shuffling the other side based on join keys (see the else case below).
              // Hence we need to ensure that after this call, the outputPartitioning of the
              // partitioned side's BatchScanExec is grouped by join keys to match,
              // and we do that by pushing down the join keys
              case Some(KeyGroupedShuffleSpec(_, _, Some(joinKeyPositions))) =>
                populateSpjParams(
                  child, commonPartitionValues = None, joinKeyPositions = Some(joinKeyPositions))
              case _ => child
            }
          } else {
            val newPartitioning = bestMemberOpt.map { bestMember =>
              // Use the best spec to create a new partitioning to re-shuffle this child
              val clustering = dist.asInstanceOf[ClusteredDistribution].clustering
              bestMember.createPartitioning(clustering)
            }.getOrElse {
              // No best spec available, so we create default partitioning from the required
              // distribution
              val numPartitions = dist.requiredNumPartitions
                  .getOrElse(conf.numShufflePartitions)
              dist.createPartitioning(numPartitions)
            }

            child match {
              case ShuffleExchangeExec(_, c, so, ps) =>
                ShuffleExchangeExec(newPartitioning, c, so, ps)
              case _ => ShuffleExchangeExec(newPartitioning, child)
            }
          }
      }
    }

    // Now that we've performed any necessary shuffles, add sorts to guarantee output orderings:
    children = children.zip(requiredChildOrderings).map { case (child, requiredOrdering) =>
      // If child.outputOrdering already satisfies the requiredOrdering, we do not need to sort.
      if (SortOrder.orderingSatisfies(child.outputOrdering, requiredOrdering)) {
        child
      } else {
        SortExec(requiredOrdering, global = false, child = child)
      }
    }

    children
  }

  private def reorder(
      leftKeys: IndexedSeq[Expression],
      rightKeys: IndexedSeq[Expression],
      expectedOrderOfKeys: Seq[Expression],
      currentOrderOfKeys: Seq[Expression]): Option[(Seq[Expression], Seq[Expression])] = {
    if (expectedOrderOfKeys.size != currentOrderOfKeys.size) {
      return None
    }

    // Check if the current order already satisfies the expected order.
    if (expectedOrderOfKeys.zip(currentOrderOfKeys).forall(p => p._1.semanticEquals(p._2))) {
      return Some(leftKeys, rightKeys)
    }

    // Build a lookup between an expression and the positions its holds in the current key seq.
    val keyToIndexMap = mutable.Map.empty[Expression, mutable.BitSet]
    currentOrderOfKeys.zipWithIndex.foreach {
      case (key, index) =>
        keyToIndexMap.getOrElseUpdate(key.canonicalized, mutable.BitSet.empty).add(index)
    }

    // Reorder the keys.
    val leftKeysBuffer = new ArrayBuffer[Expression](leftKeys.size)
    val rightKeysBuffer = new ArrayBuffer[Expression](rightKeys.size)
    val iterator = expectedOrderOfKeys.iterator
    while (iterator.hasNext) {
      // Lookup the current index of this key.
      keyToIndexMap.get(iterator.next().canonicalized) match {
        case Some(indices) if indices.nonEmpty =>
          // Take the first available index from the map.
          val index = indices.firstKey
          indices.remove(index)

          // Add the keys for that index to the reordered keys.
          leftKeysBuffer += leftKeys(index)
          rightKeysBuffer += rightKeys(index)
        case _ =>
          // The expression cannot be found, or we have exhausted all indices for that expression.
          return None
      }
    }
    Some(leftKeysBuffer.toSeq, rightKeysBuffer.toSeq)
  }

  private def reorderJoinKeys(
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      leftPartitioning: Partitioning,
      rightPartitioning: Partitioning): (Seq[Expression], Seq[Expression]) = {
    if (leftKeys.forall(_.deterministic) && rightKeys.forall(_.deterministic)) {
      reorderJoinKeysRecursively(
        leftKeys,
        rightKeys,
        Some(leftPartitioning),
        Some(rightPartitioning))
        .getOrElse((leftKeys, rightKeys))
    } else {
      (leftKeys, rightKeys)
    }
  }

  private def ensureOrdering(plan: SparkPlan, distribution: Distribution): SparkPlan = {
    distribution match {
      case d @ OrderedDistribution(ordering) =>
        val satisfying = flattenPartitioning(plan.outputPartitioning).filter(_.satisfies(d))
        // If a non-key-grouped member (such as `SinglePartition` or `RangePartitioning`) already
        // satisfies `d`, the partitions are already in order.
        if (satisfying.forall(_.isInstanceOf[KeyGroupedPartitioning])) {
          satisfying.collectFirst { case p: KeyGroupedPartitioning => p } match {
            case Some(KeyGroupedPartitioning(
                expressions, _, partitionValues, _, isPartiallyClustered, _)) =>
              // A partition value holds the values of the partition expressions. The filter above
              // keeps a member only when its expressions are the ordering's, position by position,
              // so each sort order reads its position of the partition value. The expression need
              // not be a bare column. A broadcast join can report the other side's join key, e.g.
              // `100 - b`.
              assert(d.areAllClusterKeysMatched(expressions),
                "the partition expressions must be the ordering's, position by position")
              val partitionOrdering: Ordering[InternalRow] = RowOrdering.create(
                ordering.zipWithIndex.map { case (order, i) =>
                  order.copy(child = BoundReference(i, order.child.dataType, nullable = true),
                    sameOrderExpressions = Seq.empty)
                },
                Nil)
              val sorted = partitionValues.sorted(partitionOrdering)
              val reorders = partitionValues.zip(sorted).exists { case (a, b) =>
                partitionOrdering.compare(a, b) != 0
              }
              if (!reorders) {
                plan
              } else if (canReorderPartitions(plan)) {
                // Sort 'commonPartitionValues' and use this mechanism to ensure BatchScan's output
                // partitions are ordered. A join below may already have pushed key positions,
                // reducers, and partial clustering that these values are expressed in, so keep
                // them rather than reset them.
                val sortedValues = if (isPartiallyClustered) {
                  partitionValues
                    .groupBy(InternalRowComparableWrapper(_, expressions))
                    .map { case (wrapper, rows) => (wrapper.row, rows.size) }
                    .toSeq
                    .sortBy(_._1)(partitionOrdering)
                } else {
                  sorted.map((_, 1))
                }
                populateSpjParams(
                  plan, commonPartitionValues = Some(sortedValues), joinKeyPositions = None)
              } else {
                ShuffleExchangeExec(d.createPartitioning(conf.numShufflePartitions), plan)
              }
            case None => plan
          }
        } else {
          plan
        }
      case _ => plan
    }
  }

  /**
   * Whether [[populateSpjParams]] can reorder every branch that feeds `plan`'s partitioning. A
   * broadcast build side does not feed it, so the walk stops there as `populateSpjParams` does.
   * Any other branch must end at a [[BatchScanExec]] without crossing a global [[SortExec]], an
   * [[AttachDistributedSequenceExec]], a [[SampleExec]], a node evaluating a non-deterministic
   * expression, or a shuffle (such as a one-side key-grouped shuffle): those, like a cached or
   * checkpointed scan, keep their existing partition order.
   */
  private def canReorderPartitions(plan: SparkPlan): Boolean = plan match {
    case _: BatchScanExec => true
    // A global sort below has put its partitions in its own order. Reordering the scan under it
    // would break that order for the operators between the two sorts.
    case s: SortExec if s.global => false
    // A distributed sequence numbers rows in the scan's partition order.
    case _: AttachDistributedSequenceExec => false
    // A sample seeds itself with the partition index, so reordering the scan under it would
    // change which rows it keeps.
    case _: SampleExec => false
    case _: BroadcastExchangeLike | _: BroadcastQueryStageExec |
        ReusedExchangeExec(_, _: BroadcastExchangeLike) => true
    case _: ShuffleExchangeLike | _: ShuffleQueryStageExec |
        ReusedExchangeExec(_, _: ShuffleExchangeLike) => false
    case other => other.children.nonEmpty && other.expressions.forall(_.deterministic) &&
      other.children.forall(canReorderPartitions)
  }

  /**
   * Recursively reorders the join keys based on partitioning. It starts reordering the
   * join keys to match HashPartitioning on either side, followed by PartitioningCollection.
   */
  private def reorderJoinKeysRecursively(
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      leftPartitioning: Option[Partitioning],
      rightPartitioning: Option[Partitioning]): Option[(Seq[Expression], Seq[Expression])] = {
    (leftPartitioning, rightPartitioning) match {
      case (Some(HashPartitioning(leftExpressions, _)), _) =>
        reorder(leftKeys.toIndexedSeq, rightKeys.toIndexedSeq, leftExpressions, leftKeys)
          .orElse(reorderJoinKeysRecursively(
            leftKeys, rightKeys, None, rightPartitioning))
      case (_, Some(HashPartitioning(rightExpressions, _))) =>
        reorder(leftKeys.toIndexedSeq, rightKeys.toIndexedSeq, rightExpressions, rightKeys)
          .orElse(reorderJoinKeysRecursively(
            leftKeys, rightKeys, leftPartitioning, None))
      case (Some(KeyGroupedPartitioning(clustering, _, _, _, _, _)), _) =>
        val leafExprs = clustering.flatMap(_.collectLeaves())
        reorder(leftKeys.toIndexedSeq, rightKeys.toIndexedSeq, leafExprs, leftKeys)
            .orElse(reorderJoinKeysRecursively(
              leftKeys, rightKeys, None, rightPartitioning))
      case (_, Some(KeyGroupedPartitioning(clustering, _, _, _, _, _))) =>
        val leafExprs = clustering.flatMap(_.collectLeaves())
        reorder(leftKeys.toIndexedSeq, rightKeys.toIndexedSeq, leafExprs, rightKeys)
            .orElse(reorderJoinKeysRecursively(
              leftKeys, rightKeys, leftPartitioning, None))
      case (Some(PartitioningCollection(partitionings)), _) =>
        partitionings.foldLeft(Option.empty[(Seq[Expression], Seq[Expression])]) { (res, p) =>
          res.orElse(reorderJoinKeysRecursively(leftKeys, rightKeys, Some(p), rightPartitioning))
        }.orElse(reorderJoinKeysRecursively(leftKeys, rightKeys, None, rightPartitioning))
      case (_, Some(PartitioningCollection(partitionings))) =>
        partitionings.foldLeft(Option.empty[(Seq[Expression], Seq[Expression])]) { (res, p) =>
          res.orElse(reorderJoinKeysRecursively(leftKeys, rightKeys, leftPartitioning, Some(p)))
        }.orElse(None)
      case _ =>
        None
    }
  }

  /**
   * When the physical operators are created for JOIN, the ordering of join keys is based on order
   * in which the join keys appear in the user query. That might not match with the output
   * partitioning of the join node's children (thus leading to extra sort / shuffle being
   * introduced). This rule will change the ordering of the join keys to match with the
   * partitioning of the join nodes' children.
   */
  private def reorderJoinPredicates(plan: SparkPlan): SparkPlan = {
    plan match {
      case ShuffledHashJoinExec(
        leftKeys, rightKeys, joinType, buildSide, condition, left, right, isSkew) =>
        val (reorderedLeftKeys, reorderedRightKeys) =
          reorderJoinKeys(leftKeys, rightKeys, left.outputPartitioning, right.outputPartitioning)
        ShuffledHashJoinExec(reorderedLeftKeys, reorderedRightKeys, joinType, buildSide, condition,
          left, right, isSkew)

      case SortMergeJoinExec(leftKeys, rightKeys, joinType, condition, left, right, isSkew) =>
        val (reorderedLeftKeys, reorderedRightKeys) =
          reorderJoinKeys(leftKeys, rightKeys, left.outputPartitioning, right.outputPartitioning)
        SortMergeJoinExec(reorderedLeftKeys, reorderedRightKeys, joinType, condition,
          left, right, isSkew)

      case other => other
    }
  }

  /**
   * Whether partial clustering can be applied to a given child query plan. This is true if the plan
   * consists only of a sequence of unary nodes where each node does not use the scan's key-grouped
   * partitioning to satisfy its required distribution. Otherwise, partially clustering could be
   * applied to a key-grouped partitioning unrelated to this join.
   */
  private def canApplyPartialClusteredDistribution(plan: SparkPlan): Boolean = {
    !plan.exists {
      // Unary nodes are safe as long as they don't have a required distribution (for example, a
      // project or filter). If they have a required distribution, then we should assume that this
      // plan can't be partially clustered (since the key-grouped partitioning may be needed to
      // satisfy this distribution unrelated to this JOIN).
      case u if u.children.length == 1 =>
        u.requiredChildDistribution.head != UnspecifiedDistribution
      // Only allow a non-unary node if it's a leaf node - key-grouped partitionings other binary
      // nodes (like another JOIN) aren't safe to partially cluster.
      case other => other.children.nonEmpty
    }
  }

  /**
   * Whether SPJ params can be pushed down to the leaf nodes of a physical plan. For a plan to be
   * eligible for SPJ parameter pushdown, all leaf nodes must be a KeyGroupedPartitioning-aware
   * scan.
   *
   * Notably, if the leaf of `plan` is an [[RDDScanExec]] created by checkpointing a DSv2 scan, the
   * reported partitioning will be a [[KeyGroupedPartitioning]], but this plan will _not_ be
   * eligible for SPJ parameter pushdown (as the partitioning is static and can't be easily
   * re-grouped or padded with empty partitions according to the partition values on the other side
   * of the join).
   */
  private def canPushDownSPJParamsToScan(plan: SparkPlan): Boolean = {
    plan.collectLeaves().forall {
      case _: KeyGroupedPartitionedScan[_] => true
      case _ => false
    }
  }

  /**
   * Checks whether two children, `left` and `right`, of a join operator have compatible
   * `KeyGroupedPartitioning`, and can benefit from storage-partitioned join.
   *
   * Returns the updated new children if the check is successful, otherwise `None`.
   */
  private def checkKeyGroupCompatible(
      parent: SparkPlan,
      left: SparkPlan,
      right: SparkPlan,
      requiredChildDistribution: Seq[Distribution]): Option[Seq[SparkPlan]] = {
    // If SPJ params can't be pushed down to either the left or right side, it's unsafe to do an
    // SPJ.
    if (!canPushDownSPJParamsToScan(left) || !canPushDownSPJParamsToScan(right)) {
      return None
    }

    parent match {
      case smj: SortMergeJoinExec =>
        checkKeyGroupCompatible(left, right, smj.joinType, requiredChildDistribution)
      case sj: ShuffledHashJoinExec =>
        checkKeyGroupCompatible(left, right, sj.joinType, requiredChildDistribution)
      case _ =>
        None
    }
  }

  private def checkKeyGroupCompatible(
      left: SparkPlan,
      right: SparkPlan,
      joinType: JoinType,
      requiredChildDistribution: Seq[Distribution]): Option[Seq[SparkPlan]] = {
    assert(requiredChildDistribution.length == 2)

    var newLeft = left
    var newRight = right

    val specs = Seq(left, right).zip(requiredChildDistribution).map { case (p, d) =>
      if (!d.isInstanceOf[ClusteredDistribution]) return None
      val cd = d.asInstanceOf[ClusteredDistribution]
      val specOpt = createKeyGroupedShuffleSpec(p.outputPartitioning, cd)
      if (specOpt.isEmpty) return None
      specOpt.get
    }
    // A scan that carries reducers with no join above it in a child was planned by an earlier
    // run of this rule, which already pushed this join's pairing into both sides. Keep that
    // pairing rather than derive the reducers again.
    if (Seq(left, right).exists(hasReducedScanOutsideJoin)) {
      return Some(Seq(left, right))
    }
    if (Seq(left, right).zip(specs).exists { case (p, s) => isBuiltFromReducedScan(p, s) }) {
      return None
    }

    val leftSpec = specs.head
    val rightSpec = specs(1)

    var isCompatible = false
    if (!conf.v2BucketingPushPartValuesEnabled &&
        !conf.v2BucketingAllowJoinKeysSubsetOfPartitionKeys) {
      isCompatible = leftSpec.isCompatibleWith(rightSpec)
    } else {
      logInfo("Pushing common partition values for storage-partitioned join")
      isCompatible = leftSpec.areKeysCompatible(rightSpec)

      // Partition expressions are compatible. Regardless of whether partition values
      // match from both sides of children, we can calculate a superset of partition values and
      // push-down to respective data sources so they can adjust their output partitioning by
      // filling missing partition keys with empty partitions. As result, we can still avoid
      // shuffle.
      //
      // For instance, if two sides of a join have partition expressions
      // `day(a)` and `day(b)` respectively
      // (the join query could be `SELECT ... FROM t1 JOIN t2 on t1.a = t2.b`), but
      // with different partition values:
      //   `day(a)`: [0, 1]
      //   `day(b)`: [1, 2, 3]
      // Following the case 2 above, we don't have to shuffle both sides, but instead can
      // just push the common set of partition values: `[0, 1, 2, 3]` down to the two data
      // sources.
      if (isCompatible) {
        val leftPartValues = leftSpec.partitioning.partitionValues
        val rightPartValues = rightSpec.partitioning.partitionValues

        val numLeftPartValues = MDC(LogKeys.NUM_LEFT_PARTITION_VALUES, leftPartValues.size)
        val numRightPartValues = MDC(LogKeys.NUM_RIGHT_PARTITION_VALUES, rightPartValues.size)
        logInfo(
          log"""
              |Left side # of partitions: $numLeftPartValues
              |Right side # of partitions: $numRightPartValues
              |""".stripMargin)

        // As partition keys are compatible, we can pick either left or right as partition
        // expressions
        val partitionExprs = leftSpec.partitioning.expressions

        // in case of compatible but not identical partition expressions, we apply 'reduce'
        // transforms to group one side's partitions as well as the common partition values
        val leftReducers = leftSpec.reducers(rightSpec)
        val leftParts = reducePartValues(leftSpec.partitioning.partitionValues,
          partitionExprs,
          leftReducers)
        val rightReducers = rightSpec.reducers(leftSpec)
        val rightParts = reducePartValues(rightSpec.partitioning.partitionValues,
          partitionExprs,
          rightReducers)

        // merge values on both sides
        var mergedPartValues = mergePartitions(leftParts, rightParts, partitionExprs, joinType)
            .map(v => (v, 1))

        logInfo(log"After merging, there are " +
          log"${MDC(LogKeys.NUM_PARTITIONS, mergedPartValues.size)} partitions")

        var replicateLeftSide = false
        var replicateRightSide = false
        var applyPartialClustering = false

        // This means we allow partitions that are not clustered on their values,
        // that is, multiple partitions with the same partition value. In the
        // following, we calculate how many partitions that each distinct partition
        // value has, and pushdown the information to scans, so they can adjust their
        // final input partitions respectively.
        if (conf.v2BucketingPartiallyClusteredDistributionEnabled) {
          logInfo("Calculating partially clustered distribution for " +
              "storage-partitioned join")

          // Similar to `OptimizeSkewedJoin`, we need to check join type and decide
          // whether partially clustered distribution can be applied. For instance, the
          // optimization cannot be applied to a left outer join, where the left hand
          // side is chosen as the side to replicate partitions according to stats.
          // Similarly, the partially clustered distribution cannot be applied if the
          // partially clustered side must use the scan's key-grouped partitioning to
          // satisfy some unrelated required distribution in its plan (for example, for an aggregate
          // or window function), as this will give incorrect results (for example, duplicate
          // row_number() values), or if the replicated side evaluates a non-deterministic
          // expression, samples rows, collects observed metrics, or attaches a distributed
          // sequence. Otherwise, query result could be incorrect.
          val canReplicateLeft = canReplicateLeftSide(joinType) &&
            canApplyPartialClusteredDistribution(right) && isReplicable(left)
          val canReplicateRight = canReplicateRightSide(joinType) &&
            canApplyPartialClusteredDistribution(left) && isReplicable(right)

          if (!canReplicateLeft && !canReplicateRight) {
            logInfo(log"Skipping partially clustered distribution as it cannot be applied for " +
              log"join type '${MDC(LogKeys.JOIN_TYPE, joinType)}'")
          } else {
            val leftLink = left.logicalLink
            val rightLink = right.logicalLink

            replicateLeftSide = if (
              leftLink.isDefined && rightLink.isDefined &&
                  leftLink.get.stats.sizeInBytes > 1 &&
                  rightLink.get.stats.sizeInBytes > 1) {
              val leftLinkStatsSizeInBytes = MDC(LogKeys.LEFT_LOGICAL_PLAN_STATS_SIZE_IN_BYTES,
                leftLink.get.stats.sizeInBytes)
              val rightLinkStatsSizeInBytes = MDC(LogKeys.RIGHT_LOGICAL_PLAN_STATS_SIZE_IN_BYTES,
                rightLink.get.stats.sizeInBytes)
              logInfo(
                log"""
                   |Using plan statistics to determine which side of join to fully
                   |cluster partition values:
                   |Left side size (in bytes): $leftLinkStatsSizeInBytes
                   |Right side size (in bytes): $rightLinkStatsSizeInBytes
                   |""".stripMargin)
              leftLink.get.stats.sizeInBytes < rightLink.get.stats.sizeInBytes
            } else {
              // As a simple heuristic, we pick the side with fewer number of partitions
              // to apply the grouping & replication of partitions
              logInfo("Using number of partitions to determine which side of join " +
                  "to fully cluster partition values")
              leftPartValues.size < rightPartValues.size
            }

            replicateRightSide = !replicateLeftSide

            // Similar to skewed join, we need to check the join type to see whether replication
            // of partitions can be applied. For instance, replication should not be allowed for
            // the left-hand side of a right outer join.
            if (replicateLeftSide && !canReplicateLeft) {
              logInfo(log"Left-hand side is picked but cannot be applied to join type " +
                log"'${MDC(LogKeys.JOIN_TYPE, joinType)}'. Skipping partially clustered " +
                log"distribution.")
              replicateLeftSide = false
            } else if (replicateRightSide && !canReplicateRight) {
              logInfo(log"Right-hand side is picked but cannot be applied to join type " +
                log"'${MDC(LogKeys.JOIN_TYPE, joinType)}'. Skipping partially clustered " +
                log"distribution.")
              replicateRightSide = false
            } else {
              // In partially clustered distribution, we should use un-grouped partition values
              val spec = if (replicateLeftSide) rightSpec else leftSpec
              val partValues = spec.partitioning.originalPartitionValues

              val numExpectedPartitions = partValues
                .map(InternalRowComparableWrapper(_, partitionExprs))
                .groupBy(identity)
                .transform((_, v) => v.size)

              mergedPartValues = mergedPartValues.map { case (partVal, numParts) =>
                (partVal, numExpectedPartitions.getOrElse(
                  InternalRowComparableWrapper(partVal, partitionExprs), numParts))
              }

              logInfo(log"After applying partially clustered distribution, there are " +
                log"${MDC(LogKeys.NUM_PARTITIONS, mergedPartValues.map(_._2).sum)} partitions.")
              applyPartialClustering = true
            }
          }
        }

        // Now we need to push-down the common partition information to the scan in each child.
        // A one-side shuffle under either child was planned at its own values. The push is
        // sound only when every such shuffle already has these values, in this order, and no
        // reducer. Otherwise the outer join shuffles.
        if (nestedShufflesFollowPush(left, mergedPartValues, leftReducers) &&
            nestedShufflesFollowPush(right, mergedPartValues, rightReducers)) {
          newLeft = populateSpjParams(
            left, commonPartitionValues = Some(mergedPartValues),
            joinKeyPositions = leftSpec.joinKeyPositions, reducers = leftReducers,
            applyPartialClustering = Some(applyPartialClustering),
            replicatePartitions = Some(replicateLeftSide))
          newRight = populateSpjParams(
            right, commonPartitionValues = Some(mergedPartValues),
            joinKeyPositions = rightSpec.joinKeyPositions, reducers = rightReducers,
            applyPartialClustering = Some(applyPartialClustering),
            replicatePartitions = Some(replicateRightSide))
        } else {
          // "Pushing common partition values" was logged above, before this check.
          logInfo("Not pushing common partition values: a one-side shuffle below this join " +
            "was planned on other values")
          isCompatible = false
        }
      }
    }

    if (isCompatible) Some(Seq(newLeft, newRight)) else None
  }

  private def checkShufflePartitionIdPassThroughCompatible(
      left: SparkPlan,
      right: SparkPlan,
      requiredChildDistribution: Seq[Distribution]): Boolean = {
    (left.outputPartitioning, right.outputPartitioning) match {
      case (p1: ShufflePartitionIdPassThrough, p2: ShufflePartitionIdPassThrough) =>
        assert(requiredChildDistribution.length == 2)
        val leftSpec = p1.createShuffleSpec(
          requiredChildDistribution.head.asInstanceOf[ClusteredDistribution])
        val rightSpec = p2.createShuffleSpec(
          requiredChildDistribution(1).asInstanceOf[ClusteredDistribution])
        leftSpec.isCompatibleWith(rightSpec)
      case _ =>
        false
    }
  }

  // Similar to `OptimizeSkewedJoin.canSplitRightSide`
  private def canReplicateLeftSide(joinType: JoinType): Boolean = {
    joinType == Inner || joinType == Cross || joinType == RightOuter
  }

  // Similar to `OptimizeSkewedJoin.canSplitLeftSide`
  private def canReplicateRightSide(joinType: JoinType): Boolean = {
    joinType == Inner || joinType == Cross || joinType == LeftSemi ||
        joinType == LeftAnti || joinType == LeftOuter
  }

  // A replicated side is evaluated once per copy, so a non-deterministic expression in it would
  // take a different value in each copy of the same row. A sample seeds itself with the partition
  // index the same way, observed metrics would count each row once per copy, and a distributed
  // sequence would number each copy anew. A broadcast build side is built once and shared across
  // copies, so the walk stops there.
  private def isReplicable(plan: SparkPlan): Boolean = plan match {
    case _: BroadcastExchangeLike | _: BroadcastQueryStageExec |
        ReusedExchangeExec(_, _: BroadcastExchangeLike) => true
    case _: SampleExec | _: CollectMetricsExec | _: AttachDistributedSequenceExec => false
    case p => p.expressions.forall(_.deterministic) && p.children.forall(isReplicable)
  }

  /**
   * Compose join-key positions from an outer SPJ with positions already pushed by an inner SPJ.
   * Outer positions index the layout the outer join sees; inner positions index the scan's raw
   * partition expressions, so they are composed rather than replaced.
   */
  private def composeJoinKeyPositions(
      existing: Option[Seq[Int]],
      newPositions: Option[Seq[Int]]): Option[Seq[Int]] = {
    (existing, newPositions) match {
      case (Some(old), Some(newPos)) => Some(newPos.map(old))
      case (_, None) => existing
      case (None, Some(newPos)) => Some(newPos)
    }
  }

  /**
   * Project common partition values onto `projectionPositions` of the layout `expressions`
   * describes and deduplicate. Values that collapse to the same key are read as one group, so
   * they become one partition.
   *
   * The keys keep the order in which they first appear, as `KeyGroupedPartitioning.apply` does.
   * A one-side shuffle routes the other child into that order, so partition i of both sides must
   * hold the same key.
   */
  private def projectAndDedupeCommonPartitionValues(
      values: Seq[(InternalRow, Int)],
      expressions: Seq[Expression],
      projectionPositions: Seq[Int]): Seq[(InternalRow, Int)] = {
    KeyGroupedPartitioning(expressions, projectionPositions, values.map(_._1), Nil,
      isPartiallyClustered = false, mayContainUnknownPartitionKeys = false)
      .partitionValues.map((_, 1))
  }

  /**
   * The partition expressions a scan currently reports, i.e. its own partition expressions
   * projected onto the join-key positions pushed so far.
   */
  private def reportedLayout(params: StoragePartitionJoinParams): Option[Seq[Expression]] =
    params.keyGroupedPartitioning.map { expressions =>
      params.joinKeyPositions.map(_.map(expressions)).getOrElse(expressions)
    }

  /**
   * Common partition values for a scan after a push. Values pushed by this join are the merge with
   * the other side and already sit in the layout `newPositions` select, so they win. Otherwise the
   * values an inner join pushed sit in the scan's reported layout, and are projected onto
   * `newPositions`, which index that layout.
   */
  private def finalizeCommonPartitionValues(
      existing: StoragePartitionJoinParams,
      pushedValues: Option[Seq[(InternalRow, Int)]],
      newPositions: Option[Seq[Int]]): Option[Seq[(InternalRow, Int)]] = {
    (pushedValues, existing.commonPartitionValues, newPositions, reportedLayout(existing)) match {
      case (Some(values), _, _, _) => Some(values)
      case (None, Some(values), Some(positions), Some(layout)) if positions != layout.indices =>
        assert(values.forall(_._1.numFields == layout.length),
          "common partition values must sit in the scan's reported layout")
        Some(projectAndDedupeCommonPartitionValues(values, layout, positions))
      case (None, values, _, _) => values
    }
  }

  /**
   * Reducers for a scan after a push. The reducers an inner join pushed index the scan's reported
   * layout, so they are first projected onto `newPositions`. A reducer this join pushes for a
   * position applies to values the inner reducer already produced, so the two are chained.
   */
  private def composeReducers(
      existing: Option[Seq[Option[Reducer[_, _]]]],
      newPositions: Option[Seq[Int]],
      pushed: Option[Seq[Option[Reducer[_, _]]]]): Option[Seq[Option[Reducer[_, _]]]] = {
    val projectedExisting = (existing, newPositions) match {
      case (Some(rs), Some(positions)) => Some(positions.map(rs))
      case _ => existing
    }
    (projectedExisting, pushed) match {
      case (Some(inner), Some(outer)) =>
        assert(inner.length == outer.length,
          "pushed reducers must index the same layout as the composed join-key positions")
        Some(inner.zip(outer).map {
          case (Some(i), Some(o)) => Some(ChainedReducer(i, o))
          case (i, o) => o.orElse(i)
        })
      case (inner, outer) => outer.orElse(inner)
    }
  }

  /**
   * Whether `spec` may be built on a partition expression of a scan below `plan` whose splits an
   * inner join already reduced at that position. Such a scan reports its own partition transform
   * there but values of the reduced transform, so a spec built on that position describes a layout
   * the scan does not have. Positions without a reducer still hold the scan's own values and are
   * sound. A spec expression that cannot be traced to one of those is treated as unsound.
   */
  private def isBuiltFromReducedScan(plan: SparkPlan, spec: KeyGroupedShuffleSpec): Boolean = {
    // Each position of the scans that decide the layout above `plan`, with whether an inner join
    // reduced it. An exchange re-partitions its input, so a scan below it no longer decides that
    // layout. Only a nested join can hand a reduced scan's layout to a later join, which also keeps
    // a re-run of this rule from matching the scans directly below an already planned join.
    // `hasReducedScanOutsideJoin` covers those.
    def positions(p: SparkPlan, belowJoin: Boolean): Seq[(Expression, Boolean)] = p match {
      case _: ShuffleExchangeLike | _: BroadcastExchangeLike => Nil
      case scan: BatchScanExec =>
        reportedLayout(scan.spjParams).toSeq.flatMap { layout =>
          val reducers = scan.spjParams.reducers.getOrElse(Seq.fill(layout.length)(None))
          layout.zip(reducers).map { case (e, r) => (e, belowJoin && r.isDefined) }
        }
      case join @ (_: SortMergeJoinExec | _: ShuffledHashJoinExec) =>
        join.children.flatMap(positions(_, belowJoin = true))
      case other => other.children.flatMap(positions(_, belowJoin))
    }
    val scanPositions = positions(plan, belowJoin = false)
    if (!scanPositions.exists(_._2)) return false

    // A `Project` between the joins can rename the column under the transform, so map the spec's
    // columns back through the aliases below `plan` before comparing them with the scan's. A
    // broadcast hash join also reports the streamed side's partitioning on its build keys, so map
    // those back to the streamed keys too.
    val broadcastKeys = plan.flatMap {
      case j: BroadcastHashJoinExec =>
        val (buildKeys, streamedKeys) = j.buildSide match {
          case BuildLeft => (j.leftKeys, j.rightKeys)
          case BuildRight => (j.rightKeys, j.leftKeys)
        }
        buildKeys.zip(streamedKeys).collect { case (b: Attribute, s: Attribute) => b -> s }
      case _ => Nil
    }.groupBy(_._1.exprId).values.collect {
      // A build key equated to several streamed keys has no single position to trace back to.
      case pairs if pairs.map(_._2.exprId).distinct.size == 1 => pairs.head
    }.toSeq
    val aliases = AttributeMap(plan.flatMap(_.expressions).flatMap(_.collect {
      case a @ Alias(child: Attribute, _) => a.toAttribute -> child
    }) ++ broadcastKeys)
    def unalias(e: Expression): Expression = e.transformUp {
      case a: Attribute if aliases.contains(a) => unalias(aliases(a))
    }
    // Trust a spec expression only when it maps to a position no inner join reduced. One the
    // mapping above cannot follow, e.g. a cast build key, falls back to a shuffle.
    spec.partitioning.expressions.map(unalias).exists { e =>
      !scanPositions.exists { case (p, reduced) => !reduced && p.semanticEquals(e) }
    }
  }

  // Whether any key-grouped member of `spec`, e.g. of a nested join's collection, is built from a
  // reduced scan below `plan`.
  private def hasMemberBuiltFromReducedScan(plan: SparkPlan, spec: ShuffleSpec): Boolean =
    flattenSpec(spec).exists {
      case k: KeyGroupedShuffleSpec => isBuiltFromReducedScan(plan, k)
      case _ => false
    }

  // A scan that carries reducers without a join above it in `plan` got them from an earlier run
  // of this rule, so it reports its own transform over reduced values.
  private def hasReducedScanOutsideJoin(plan: SparkPlan): Boolean = plan match {
    case _: SortMergeJoinExec | _: ShuffledHashJoinExec => false
    case _: ShuffleExchangeLike | _: BroadcastExchangeLike => false
    case scan: BatchScanExec => scan.spjParams.reducers.exists(_.exists(_.isDefined))
    case other => other.children.exists(hasReducedScanOutsideJoin)
  }

  // Whether `plan` carries a partially clustered scan whose enclosing partially clustered join
  // sits above `plan`. That join sets `replicatePartitions = true` on one side and `false` on the
  // other, so a join below `plan` that combines both has already completed its pairing, whereas
  // an inner join whose scans are all replicated still belongs to an outer partially clustered
  // join above `plan`.
  private def hasPartiallyClusteredScanOutsideJoin(plan: SparkPlan): Boolean = {
    // Bitmask of `BatchScanExec`s with `applyPartialClustering`: 1 = split, 2 = replicated.
    def scanSides(p: SparkPlan): Int = p match {
      case _: ShuffleExchangeLike | _: BroadcastExchangeLike => 0
      case j @ (_: SortMergeJoinExec | _: ShuffledHashJoinExec) =>
        val mask = j.children.foldLeft(0)(_ | scanSides(_))
        if (mask == 3) 0 else mask
      case scan: BatchScanExec if scan.spjParams.applyPartialClustering =>
        if (scan.spjParams.replicatePartitions) 2 else 1
      case other => other.children.foldLeft(0)(_ | scanSides(_))
    }
    scanSides(plan) != 0
  }

  private def hasPartiallyClusteredOutput(plan: SparkPlan): Boolean =
    flattenPartitioning(plan.outputPartitioning).exists {
      case k: KeyGroupedPartitioning => k.isPartiallyClustered
      case _ => false
    }

  /** Partition rows a push expands to, one per output partition. */
  private def pushedPartitionRows(values: Seq[(InternalRow, Int)]): Seq[InternalRow] =
    values.flatMap { case (row, n) => Seq.fill(n)(row) }

  private def samePartitionValues(
      partitioning: KeyGroupedPartitioning,
      rows: Seq[InternalRow]): Boolean =
    partitioning.partitionValues.length == rows.length &&
      partitioning.partitionValues.zip(rows).forall { case (left, right) =>
        left.numFields == partitioning.expressions.length &&
          left.numFields == right.numFields &&
          InternalRowComparableWrapper(left, partitioning.expressions) ==
            InternalRowComparableWrapper(right, partitioning.expressions)
      }

  /**
   * Whether every key-grouped shuffle [[populateSpjParams]] would reach below `plan` already has
   * `values`. The push stops at such a shuffle, which was planned at its own values, so the push
   * is sound only when it changes nothing there: the same values in the same order, and no
   * reducer. The walk stops where the push stops.
   */
  private def nestedShufflesFollowPush(
      plan: SparkPlan,
      values: Seq[(InternalRow, Int)],
      reducers: Option[Seq[Option[Reducer[_, _]]]]): Boolean = plan match {
    case _: BroadcastExchangeLike => true
    case s @ (_: ShuffleExchangeLike | _: ShuffleQueryStageExec | _: ReusedExchangeExec) =>
      s.outputPartitioning match {
        case k: KeyGroupedPartitioning =>
          reducers.forall(_.forall(_.isEmpty)) &&
            samePartitionValues(k, pushedPartitionRows(values))
        case _ => false
      }
    case other => other.children.forall(nestedShufflesFollowPush(_, values, reducers))
  }

  /**
   * Whether pushing the join key positions of the member of `spec` that matches `bestMember`
   * would regroup a scan beside a one-side shuffle below `plan`. The shuffle keeps its own
   * layout, so only positions that select all of its partition expressions keep the two aligned.
   * The walk stops where the push stops.
   */
  private def positionsRegroupBesideShuffle(
      plan: SparkPlan,
      spec: ShuffleSpec,
      bestMember: ShuffleSpec): Boolean = {
    def regroups(p: SparkPlan, positions: Seq[Int]): Boolean = p match {
      case _: BroadcastExchangeLike => false
      case s @ (_: ShuffleExchangeLike | _: ShuffleQueryStageExec | _: ReusedExchangeExec) =>
        s.outputPartitioning match {
          case k: KeyGroupedPartitioning => positions != k.expressions.indices
          case _ => false
        }
      case other => other.children.exists(regroups(_, positions))
    }
    flattenSpec(spec).find(bestMember.isCompatibleWith) match {
      case Some(KeyGroupedShuffleSpec(_, _, Some(positions))) => regroups(plan, positions)
      case _ => false
    }
  }

  /**
   * Push SPJ parameters down to every scan below `plan`, composing join-key positions with any
   * already pushed by an inner join instead of replacing them. It also sorts the child of an
   * operator on the way down whose required ordering the pushed parameters break, since that
   * operator was planned against the scan's earlier ordering.
   */
  private def populateSpjParams(
      plan: SparkPlan,
      commonPartitionValues: Option[Seq[(InternalRow, Int)]],
      joinKeyPositions: Option[Seq[Int]],
      reducers: Option[Seq[Option[Reducer[_, _]]]] = None,
      applyPartialClustering: Option[Boolean] = None,
      replicatePartitions: Option[Boolean] = None): SparkPlan = plan match {
    case scan: BatchScanExec =>
      val existing = scan.spjParams
      val composedPositions = composeJoinKeyPositions(
        existing.joinKeyPositions, joinKeyPositions)
      scan.copy(
        spjParams = existing.copy(
          commonPartitionValues = finalizeCommonPartitionValues(
            existing, commonPartitionValues, joinKeyPositions),
          joinKeyPositions = composedPositions,
          reducers = composeReducers(existing.reducers, joinKeyPositions, reducers),
          applyPartialClustering =
            applyPartialClustering.getOrElse(existing.applyPartialClustering),
          replicatePartitions = replicatePartitions.getOrElse(existing.replicatePartitions)
        )
      )
    // A broadcast build side does not feed this join's partitioning.
    case b: BroadcastExchangeLike => b
    // Nor does the input of a shuffle.
    case s: ShuffleExchangeLike => s
    case node =>
      // Recurse through every child down to the scans. A pushed reduce or projection can merge
      // the splits of several keys in one task, so an ordering a scan reported before the push
      // may no longer hold. Re-check the orderings this node was planned against.
      node.withNewChildren(node.children.zip(node.requiredChildOrdering).map {
        case (child, requiredOrdering) =>
          val pushed = populateSpjParams(child, commonPartitionValues, joinKeyPositions,
            reducers, applyPartialClustering, replicatePartitions)
          if (requiredOrdering.isEmpty ||
              SortOrder.orderingSatisfies(pushed.outputOrdering, requiredOrdering)) {
            pushed
          } else {
            SortExec(requiredOrdering, global = false, child = pushed)
          }
      })
  }

  private def reducePartValues(
      partValues: Seq[InternalRow],
      expressions: Seq[Expression],
      reducers: Option[Seq[Option[Reducer[_, _]]]]) = {
    reducers match {
      case Some(reducers) => partValues.map { row =>
        KeyGroupedShuffleSpec.reducePartitionValue(row, expressions, reducers)
      }.distinct.map(_.row)
      case _ => partValues
    }
  }

  // Flattens a (possibly nested) `PartitioningCollection` into its member partitionings.
  private def flattenPartitioning(partitioning: Partitioning): Seq[Partitioning] =
    partitioning match {
      case PartitioningCollection(partitionings) => partitionings.flatMap(flattenPartitioning)
      case other => Seq(other)
    }

  // Flattens a (possibly nested) `ShuffleSpecCollection` into its member specs.
  private def flattenSpec(spec: ShuffleSpec): Seq[ShuffleSpec] = spec match {
    case ShuffleSpecCollection(specs) => specs.flatMap(flattenSpec)
    case other => Seq(other)
  }

  /**
   * Tries to create a [[KeyGroupedShuffleSpec]] from the input partitioning and distribution, if
   * the partitioning is a [[KeyGroupedPartitioning]] (either directly or indirectly), and
   * satisfies the given distribution.
   */
  private def createKeyGroupedShuffleSpec(
      partitioning: Partitioning,
      distribution: ClusteredDistribution): Option[KeyGroupedShuffleSpec] = {
    def tryCreate(partitioning: KeyGroupedPartitioning): Option[KeyGroupedShuffleSpec] = {
      val attributes = partitioning.expressions.flatMap(_.collectLeaves())
      val clustering = distribution.clustering

      val satisfies = if (SQLConf.get.getConf(SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION)) {
        attributes.length == clustering.length && attributes.zip(clustering).forall {
          case (l, r) => l.semanticEquals(r)
        }
      } else {
        partitioning.satisfies(distribution)
      }

      if (satisfies) {
        Some(partitioning.createShuffleSpec(distribution).asInstanceOf[KeyGroupedShuffleSpec])
      } else {
        None
      }
    }

    partitioning match {
      case p: KeyGroupedPartitioning => tryCreate(p)
      case PartitioningCollection(partitionings) =>
        val specs = partitionings.map(p => createKeyGroupedShuffleSpec(p, distribution))
        specs.filter(_.isDefined).map(_.get).headOption
      case _ => None
    }
  }

  /**
   * Merge and sort partitions values for SPJ and optionally enable partition filtering.
   * Both sides must have
   * matching partition expressions.
   * @param leftPartitioning left side partition values
   * @param rightPartitioning right side partition values
   * @param partitionExpression partition expressions
   * @param joinType join type for optional partition filtering
   * @return merged and sorted partition values
   */
  private def mergePartitions(
      leftPartitioning: Seq[InternalRow],
      rightPartitioning: Seq[InternalRow],
      partitionExpression: Seq[Expression],
      joinType: JoinType): Seq[InternalRow] = {

    val merged = if (SQLConf.get.getConf(SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED)) {
      joinType match {
        case Inner => InternalRowComparableWrapper.mergePartitions(
          leftPartitioning, rightPartitioning, partitionExpression, intersect = true)
        case LeftOuter => leftPartitioning.map(
          InternalRowComparableWrapper(_, partitionExpression))
        case RightOuter => rightPartitioning.map(
          InternalRowComparableWrapper(_, partitionExpression))
        case _ => InternalRowComparableWrapper.mergePartitions(leftPartitioning,
          rightPartitioning, partitionExpression)
      }
    } else {
      InternalRowComparableWrapper.mergePartitions(leftPartitioning, rightPartitioning,
        partitionExpression)
    }

    // SPARK-41471: We keep to order of partitions to make sure the order of
    // partitions is deterministic in different case.
    val partitionOrdering: Ordering[InternalRow] = {
      RowOrdering.createNaturalAscendingOrdering(partitionExpression.map(_.dataType))
    }
    merged.map(_.row).sorted(partitionOrdering)
  }

  def apply(plan: SparkPlan): SparkPlan = {
    val newPlan = plan.transformUp {
      case operator @ ShuffleExchangeExec(upper: HashPartitioning, child, shuffleOrigin, _)
          if optimizeOutRepartition &&
            (shuffleOrigin == REPARTITION_BY_COL || shuffleOrigin == REPARTITION_BY_NUM) =>
        def hasSemanticEqualPartitioning(partitioning: Partitioning): Boolean = {
          partitioning match {
            case lower: HashPartitioning if upper.semanticEquals(lower) => true
            case lower: PartitioningCollection =>
              lower.partitionings.exists(hasSemanticEqualPartitioning)
            case _ => false
          }
        }
        if (hasSemanticEqualPartitioning(child.outputPartitioning)) {
          child
        } else {
          operator
        }

      case operator: SparkPlan =>
        val reordered = reorderJoinPredicates(operator)
        val newChildren = ensureDistributionAndOrdering(
          Some(reordered),
          reordered.children,
          reordered.requiredChildDistribution,
          reordered.requiredChildOrdering,
          ENSURE_REQUIREMENTS)
        reordered.withNewChildren(newChildren)
    }

    if (requiredDistribution.isDefined) {
      val shuffleOrigin = if (requiredDistribution.get.requiredNumPartitions.isDefined) {
        REPARTITION_BY_NUM
      } else {
        REPARTITION_BY_COL
      }
      val finalPlan = ensureDistributionAndOrdering(
        None,
        newPlan :: Nil,
        requiredDistribution.get :: Nil,
        Seq(Nil),
        shuffleOrigin)
      assert(finalPlan.size == 1)
      finalPlan.head
    } else {
      newPlan
    }
  }
}

/** Applies `first`, then `second`, to reduce a partition value across two nested joins. */
private case class ChainedReducer(first: Reducer[_, _], second: Reducer[_, _])
  extends Reducer[Any, Any] {
  override def reduce(arg: Any): Any = second.asInstanceOf[Reducer[Any, Any]].reduce(
    first.asInstanceOf[Reducer[Any, Any]].reduce(arg))
}
