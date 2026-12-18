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

package org.apache.spark.sql.catalyst.plans.physical

import scala.annotation.tailrec
import scala.collection.mutable

import org.apache.spark.{SparkException, SparkUnsupportedOperationException}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.QueryPlan
import org.apache.spark.sql.catalyst.util.InternalRowComparableWrapper
import org.apache.spark.sql.connector.catalog.functions.Reducer
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, IntegerType}

/**
 * Specifies how tuples that share common expressions will be distributed when a query is executed
 * in parallel on many machines.
 *
 * Distribution here refers to inter-node partitioning of data. That is, it describes how tuples
 * are partitioned across physical machines in a cluster. Knowing this property allows some
 * operators (e.g., Aggregate) to perform partition local operations instead of global ones.
 */
sealed trait Distribution {
  /**
   * The required number of partitions for this distribution. If it's None, then any number of
   * partitions is allowed for this distribution.
   */
  def requiredNumPartitions: Option[Int]

  /**
   * Creates a default partitioning for this distribution, which can satisfy this distribution while
   * matching the given number of partitions.
   */
  def createPartitioning(numPartitions: Int): Partitioning
}

/**
 * Represents a distribution where no promises are made about co-location of data.
 */
case object UnspecifiedDistribution extends Distribution {
  override def requiredNumPartitions: Option[Int] = None

  override def createPartitioning(numPartitions: Int): Partitioning = {
    throw SparkException.internalError(
      "UnspecifiedDistribution does not have default partitioning.")
  }
}

/**
 * Represents a distribution that only has a single partition and all tuples of the dataset
 * are co-located.
 */
case object AllTuples extends Distribution {
  override def requiredNumPartitions: Option[Int] = Some(1)

  override def createPartitioning(numPartitions: Int): Partitioning = {
    assert(numPartitions == 1, "The default partitioning of AllTuples can only have 1 partition.")
    SinglePartition
  }
}

/**
 * Represents data where tuples that share the same values for the `clustering`
 * [[Expression Expressions]] will be co-located in the same partition.
 *
 * @param requireAllClusterKeys When true, `Partitioning` which satisfies this distribution,
 *                              must match all `clustering` expressions in the same ordering.
 */
case class ClusteredDistribution(
    clustering: Seq[Expression],
    requireAllClusterKeys: Boolean = SQLConf.get.getConf(
      SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_DISTRIBUTION),
    requiredNumPartitions: Option[Int] = None) extends Distribution {
  require(
    clustering != Nil,
    "The clustering expressions of a ClusteredDistribution should not be Nil. " +
      "An AllTuples should be used to represent a distribution that only has " +
      "a single partition.")

  override def createPartitioning(numPartitions: Int): Partitioning = {
    assert(requiredNumPartitions.isEmpty || requiredNumPartitions.get == numPartitions,
      s"This ClusteredDistribution requires ${requiredNumPartitions.get} partitions, but " +
        s"the actual number of partitions is $numPartitions.")
    HashPartitioning(clustering, numPartitions)
  }

  /**
   * Checks if `expressions` match all `clustering` expressions in the same ordering.
   *
   * `Partitioning` should call this to check its expressions when `requireAllClusterKeys`
   * is set to true.
   */
  def areAllClusterKeysMatched(expressions: Seq[Expression]): Boolean = {
    expressions.length == clustering.length &&
      expressions.zip(clustering).forall {
        case (l, r) => l.semanticEquals(r)
      }
  }
}

/**
 * Represents the requirement of distribution on the stateful operator in Structured Streaming.
 *
 * Each partition in stateful operator initializes state store(s), which are independent with state
 * store(s) in other partitions. Since it is not possible to repartition the data in state store,
 * Spark should make sure the physical partitioning of the stateful operator is unchanged across
 * Spark versions. Violation of this requirement may bring silent correctness issue.
 *
 * Since this distribution relies on [[HashPartitioning]] on the physical partitioning of the
 * stateful operator, only [[HashPartitioning]] (and HashPartitioning in
 * [[PartitioningCollection]]) can satisfy this distribution.
 * When `_requiredNumPartitions` is 1, [[SinglePartition]] is essentially same as
 * [[HashPartitioning]], so it can satisfy this distribution as well.
 *
 * NOTE: This is applied only to stream-stream join as of now. For other stateful operators, we
 * have been using ClusteredDistribution, which could construct the physical partitioning of the
 * state in different way (ClusteredDistribution requires relaxed condition and multiple
 * partitionings can satisfy the requirement.) We need to construct the way to fix this with
 * minimizing possibility to break the existing checkpoints.
 *
 * TODO(SPARK-38204): address the issue explained in above note.
 */
case class StatefulOpClusteredDistribution(
    expressions: Seq[Expression],
    _requiredNumPartitions: Int) extends Distribution {
  require(
    expressions != Nil,
    "The expressions for hash of a StatefulOpClusteredDistribution should not be Nil. " +
      "An AllTuples should be used to represent a distribution that only has " +
      "a single partition.")

  override val requiredNumPartitions: Option[Int] = Some(_requiredNumPartitions)

  override def createPartitioning(numPartitions: Int): Partitioning = {
    assert(_requiredNumPartitions == numPartitions,
      s"This StatefulOpClusteredDistribution requires ${_requiredNumPartitions} " +
        s"partitions, but the actual number of partitions is $numPartitions.")
    HashPartitioning(expressions, numPartitions)
  }
}

/**
 * Represents data where tuples have been ordered according to the `ordering`
 * [[Expression Expressions]]. Its requirement is defined as the following:
 *   - Given any 2 adjacent partitions, all the rows of the second partition must be larger than or
 *     equal to any row in the first partition, according to the `ordering` expressions.
 *
 * In other words, this distribution requires the rows to be ordered across partitions, but not
 * necessarily within a partition.
 */
case class OrderedDistribution(ordering: Seq[SortOrder]) extends Distribution {
  require(
    ordering != Nil,
    "The ordering expressions of an OrderedDistribution should not be Nil. " +
      "An AllTuples should be used to represent a distribution that only has " +
      "a single partition.")

  override def requiredNumPartitions: Option[Int] = None

  override def createPartitioning(numPartitions: Int): Partitioning = {
    RangePartitioning(ordering, numPartitions)
  }

  def areAllClusterKeysMatched(expressions: Seq[Expression]): Boolean = {
    expressions.length == ordering.length &&
      expressions.zip(ordering).forall {
        case (x, o) => x.semanticEquals(o.child)
      }
  }
}

/**
 * Represents data where tuples are broadcasted to every node. It is quite common that the
 * entire set of tuples is transformed into different data structure.
 */
case class BroadcastDistribution(mode: BroadcastMode) extends Distribution {
  override def requiredNumPartitions: Option[Int] = Some(1)

  override def createPartitioning(numPartitions: Int): Partitioning = {
    assert(numPartitions == 1,
      "The default partitioning of BroadcastDistribution can only have 1 partition.")
    BroadcastPartitioning(mode)
  }
}

/**
 * Describes how an operator's output is split across partitions. It has 2 major properties:
 *   1. number of partitions.
 *   2. if it can satisfy a given distribution.
 */
trait Partitioning {
  /** Returns the number of partitions that the data is split across */
  val numPartitions: Int

  /**
   * Returns true iff the guarantees made by this [[Partitioning]] are sufficient
   * to satisfy the partitioning scheme mandated by the `required` [[Distribution]],
   * i.e. the current dataset does not need to be re-partitioned for the `required`
   * Distribution (it is possible that tuples within a partition need to be reorganized).
   *
   * A [[Partitioning]] can never satisfy a [[Distribution]] if its `numPartitions` doesn't match
   * [[Distribution.requiredNumPartitions]].
   */
  final def satisfies(required: Distribution): Boolean = {
    required.requiredNumPartitions.forall(_ == numPartitions) && satisfies0(required)
  }

  /**
   * Creates a shuffle spec for this partitioning and its required distribution. The
   * spec is used in the scenario where an operator has multiple children (e.g., join), and is
   * used to decide whether this child is co-partitioned with others, therefore whether extra
   * shuffle shall be introduced.
   *
   * @param distribution the required clustered distribution for this partitioning
   */
  def createShuffleSpec(distribution: ClusteredDistribution): ShuffleSpec =
    throw SparkException.internalError(s"Unexpected partitioning: ${getClass.getSimpleName}")

  /**
   * The actual method that defines whether this [[Partitioning]] can satisfy the given
   * [[Distribution]], after the `numPartitions` check.
   *
   * By default a [[Partitioning]] can satisfy [[UnspecifiedDistribution]], and [[AllTuples]] if
   * the [[Partitioning]] only have one partition. Implementations can also overwrite this method
   * with special logic.
   */
  protected def satisfies0(required: Distribution): Boolean = required match {
    case UnspecifiedDistribution => true
    case AllTuples => numPartitions == 1
    case _ => false
  }
}

case class UnknownPartitioning(numPartitions: Int) extends Partitioning

/**
 * Represents a partitioning where rows are distributed evenly across output partitions
 * by starting from a random target partition number and distributing rows in a round-robin
 * fashion. This partitioning is used when implementing the DataFrame.repartition() operator.
 */
case class RoundRobinPartitioning(numPartitions: Int) extends Partitioning

case object SinglePartition extends Partitioning {
  val numPartitions = 1

  override def satisfies0(required: Distribution): Boolean = required match {
    case _: BroadcastDistribution => false
    case _ => true
  }

  override def createShuffleSpec(distribution: ClusteredDistribution): ShuffleSpec =
    SinglePartitionShuffleSpec
}

trait HashPartitioningLike extends Expression with Partitioning with Unevaluable {
  def expressions: Seq[Expression]

  override def children: Seq[Expression] = expressions
  override def nullable: Boolean = false
  override def dataType: DataType = IntegerType

  override def satisfies0(required: Distribution): Boolean = {
    super.satisfies0(required) || {
      required match {
        case h: StatefulOpClusteredDistribution =>
          expressions.length == h.expressions.length && expressions.zip(h.expressions).forall {
            case (l, r) => l.semanticEquals(r)
          }
        case c @ ClusteredDistribution(requiredClustering, requireAllClusterKeys, _) =>
          if (requireAllClusterKeys) {
            // Checks `HashPartitioning` is partitioned on exactly same clustering keys of
            // `ClusteredDistribution`.
            c.areAllClusterKeysMatched(expressions)
          } else {
            expressions.forall(x => requiredClustering.exists(_.semanticEquals(x)))
          }
        case _ => false
      }
    }
  }
}

/**
 * Represents a partitioning where rows are split up across partitions based on the hash
 * of `expressions`.  All rows where `expressions` evaluate to the same values are guaranteed to be
 * in the same partition.
 *
 * Since [[StatefulOpClusteredDistribution]] relies on this partitioning and Spark requires
 * stateful operators to retain the same physical partitioning during the lifetime of the query
 * (including restart), the result of evaluation on `partitionIdExpression` must be unchanged
 * across Spark versions. Violation of this requirement may bring silent correctness issue.
 */
case class HashPartitioning(expressions: Seq[Expression], numPartitions: Int)
  extends HashPartitioningLike {

  override def createShuffleSpec(distribution: ClusteredDistribution): ShuffleSpec =
    HashShuffleSpec(this, distribution)

  /**
   * Returns an expression that will produce a valid partition ID(i.e. non-negative and is less
   * than numPartitions) based on hashing expressions.
   */
  def partitionIdExpression: Expression = Pmod(
    new CollationAwareMurmur3Hash(expressions), Literal(numPartitions)
  )

  override protected def withNewChildrenInternal(
    newChildren: IndexedSeq[Expression]): HashPartitioning = copy(expressions = newChildren)
}

case class CoalescedBoundary(startReducerIndex: Int, endReducerIndex: Int)

/**
 * Represents a partitioning where partitions have been coalesced from a HashPartitioning into a
 * fewer number of partitions.
 */
case class CoalescedHashPartitioning(from: HashPartitioning, partitions: Seq[CoalescedBoundary])
  extends HashPartitioningLike {

  override def expressions: Seq[Expression] = from.expressions

  override def createShuffleSpec(distribution: ClusteredDistribution): ShuffleSpec =
    CoalescedHashShuffleSpec(from.createShuffleSpec(distribution), partitions)

  override val numPartitions: Int = partitions.length

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): CoalescedHashPartitioning =
    copy(from = from.copy(expressions = newChildren))
}

/**
 * Represents a partitioning where rows are split across partitions based on transforms defined by
 * `expressions`.
 *
 * == Usage Forms ==
 * `KeyedPartitioning` is used in two distinct forms:
 *
 * 1. '''As outputPartitioning''': When used as a node's output partitioning (e.g., in
 *    `BatchScanExec` or `GroupPartitionsExec`), the `partitionKeys` are always in sorted order.
 *    This is how leaf data source nodes produce partition keys originally, and this ordering is
 *    preserved through `GroupPartitionsExec`. The sorted order is critical for storage-partitioned
 *    join compatibility.
 *
 * 2. '''In KeyedShuffleSpec''': When used within `KeyedShuffleSpec`, the `partitionKeys` may not be
 *    in sorted order. This occurs because `KeyedShuffleSpec` can project the partition keys by join
 *    key positions. The `EnsureRequirements` rule ensures that either the unordered keys from both
 *    sides of a join match exactly, or it builds a common ordered set of keys and pushes them down
 *    to `GroupPartitionsExec` on both sides to establish a compatible ordering.
 *
 * == Partition Keys ==
 * - `partitionKeys`: The partition keys, one per partition. May contain duplicates initially
 *   (ungrouped state), but becomes unique after `GroupPartitionsExec` applies grouping.
 *
 * One exception to "partition `i` holds key `partitionKeys(i)`": when
 * `mayContainUnknownPartitionKeys` is set, a partition may also hold rows whose key is not
 * declared at all (see the `@param` below).
 *
 * == Grouping State ==
 * A KeyedPartitioning can be in two states:
 *
 * - '''Ungrouped''' (when `isGrouped == false`): `partitionKeys` contains duplicates, meaning
 *   multiple input partitions share the same key. This occurs when a data source has multiple
 *   splits for the same partition value.
 *
 * - '''Grouped''' (when `isGrouped == true`): `partitionKeys` contains only unique values, with
 *   each partition having a distinct key. This occurs when: (1) a data source natively produces
 *   unique partition keys, or (2) `GroupPartitionsExec` coalesces partitions with duplicate keys.
 *
 * == Distribution Satisfaction and Grouping ==
 * Besides the default `satisfies()`, `KeyedPartitioning` answers two more questions. They differ in
 * what they let happen to the data before the distribution counts as met.
 *
 * - `nonGroupedSatisfies()`: is the distribution met by the partitioning as it stands, with no node
 *   inserted? It is the default `Partitioning` implementation, so for a `ClusteredDistribution` it
 *   is always false.
 * - `groupedSatisfies()`: do the partition keys match what the distribution asks for? Duplicate
 *   keys are ignored, so this asks about the key expressions alone. `satisfies()` is this plus
 *   `isGrouped`, and nothing more. `EnsureRequirements` asks it directly, of grouped and
 *   non-grouped partitionings alike, because a `GroupPartitionsExec` may be needed either way: to
 *   coalesce duplicate partition keys, or to project them down to the operation keys.
 *
 * For `OrderedDistribution`, `GroupPartitionsExec` must also sort the partition keys to meet the
 * ordering requirement.
 *
 * == Example ==
 * Consider a data source with partition transform `[years(ts_col)]` and 4 input splits:
 *
 * '''Before GroupPartitionsExec''' (ungrouped):
 * {{{
 *   expressions:                                 [years(ts_col)]
 *   partitionKeys:                               [0, 1, 2, 2]  // partitions 2 and 3 share a key
 *   numPartitions:                               4
 *   isGrouped:                                   false
 *   satisfies(ClusteredDistribution(...))        == false      // isGrouped guards groupedSatisfies
 *   groupedSatisfies(ClusteredDistribution(...)) == true       // would satisfy after grouping
 * }}}
 *
 * '''After GroupPartitionsExec''' (grouped):
 * {{{
 *   expressions:                                [years(ts_col)]
 *   partitionKeys:                              [0, 1, 2]      // duplicates removed
 *   numPartitions:                              3
 *   isGrouped:                                  true
 *   satisfies(ClusteredDistribution(...))       == true        // satisfies now
 * }}}
 *
 * @param expressions Partition transform expressions (e.g., `years(col)`, `bucket(10, col)`).
 * @param partitionKeys Partition keys wrapped in InternalRowComparableWrapper for efficient
 *                      comparison and grouping. One per partition. When used as outputPartitioning,
 *                      always in sorted order. When used in `KeyedShuffleSpec`, may be unsorted
 *                      after projection. May contain duplicates when ungrouped.
 * @param isGrouped Whether partition keys are unique (no duplicates). Computed on first
 *                  creation, then preserved through copy operations to avoid recomputation.
 * @param mayContainUnknownPartitionKeys Whether the data may contain rows whose partition key is
 *                                 not among the declared `partitionKeys`. `KeyGroupedPartitioner`
 *                                 routes such rows by a deterministic hash when a side is
 *                                 re-shuffled onto this partitioning (see
 *                                 `KeyedShuffleSpec.createPartitioning`), so co-location holds
 *                                 for whole keys only: two marked partitionings declaring the
 *                                 same keys in the same order and using the same partition
 *                                 function per position still pair (equal undeclared keys hash
 *                                 to the same partition), but a row of an undeclared key sits in
 *                                 the partition of some other declared key and need not be
 *                                 co-located with rows sharing only a subset of its columns.
 *                                 `satisfies` and `KeyedShuffleSpec.areKeysCompatible` therefore
 *                                 accept a marked partitioning only for full-key clustering,
 *                                 never for a subset of its partition columns and never for a
 *                                 global ordering across several partitions. A node that changes
 *                                 the declared key set must drop the keyed partitioning, whether
 *                                 it coarsens it (a key-dropping projection, a join-key
 *                                 projection) or expands it over a marked leg (a union, where
 *                                 another leg may declare exactly the key that leg holds
 *                                 out-of-set).
 */
case class KeyedPartitioning(
    expressions: Seq[Expression],
    @transient partitionKeys: Seq[InternalRowComparableWrapper],
    isGrouped: Boolean,
    mayContainUnknownPartitionKeys: Boolean = false)
  extends Expression with Partitioning with Unevaluable {
  override val numPartitions = partitionKeys.length

  override def children: Seq[Expression] = expressions
  override def nullable: Boolean = false
  override def dataType: DataType = IntegerType

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): KeyedPartitioning =
    copy(expressions = newChildren)

  /** Need not be what the `partitionKeys` rows hold. See `keyDataTypes`. */
  @transient lazy val expressionDataTypes: Seq[DataType] = expressions.map(_.dataType)

  /**
   * The types the `partitionKeys` rows are compared at, which is what anything reading those rows
   * should take its types from. It is a driver-side value, since `partitionKeys` is `@transient`.
   *
   * These are `InternalRowComparableWrapper.comparableTypes`, so the naming is erased: two
   * partitionings whose keys describe one space have one answer here, whatever the columns those
   * keys came from were called. With no key row to read, the expressions answer, erased the same
   * way.
   *
   * They differ from the `expressionDataTypes` in two ways. The naming is one, since those are not
   * erased. The other is a join that reduced both sides' keys onto a key space no transform names.
   * It leaves a marked expression whose type can be anything, see `expressionsDescribeKeys`. A
   * one-side reduce keeps the two equal up to the naming, because the expression the partitioning
   * then reports is the target transform and `EnsureRequirements` refuses a reducer whose result
   * type disagrees with it.
   *
   * A marked partitioning can end up with no key, and then the fallback is not truthful. That
   * happens when `v2BucketingPartitionFilterEnabled` intersects two sides that hold disjoint keys,
   * and this then reports the un-reduced transform's type. What it reports is a fact about the key
   * rows, so with no key row there is no fact, and a caller must not hold the fallback against a
   * real answer. The reduced-types comparison in `EnsureRequirements` leaves out a marked side that
   * has no key for that reason (SPARK-59176). An unmarked one still answers, since its expressions
   * describe the keys it would have had, and stays in the comparison.
   *
   * `ShuffleExchangeExec` is the one reader that stays on `expressionDataTypes`. It evaluates the
   * expressions to place the other child's rows, and it runs on executors, where this value is not
   * available. `expressionsDescribeKeys` is what keeps that site sound.
   *
   * Only the first key's types are read, and nothing enforces that the rest match. The fallback is
   * also the one erasure outside `InternalRowComparableWrapper`, since there is no factory here to
   * read the types off and building one just to ask would be two cache lookups for no row.
   * SPARK-59285 carries the types on the partitioning instead, and both go with it.
   */
  @transient lazy val keyDataTypes: Seq[DataType] =
    partitionKeys.headOption
      .map(_.dataTypes)
      .getOrElse(InternalRowComparableWrapper.comparableTypes(expressionDataTypes))

  /** Driver-side, like the `keyDataTypes` it comes from. */
  @transient lazy val keyRowOrdering =
    RowOrdering.createNaturalAscendingOrdering(keyDataTypes)

  @transient lazy val keyOrdering = keyRowOrdering.on((t: InternalRowComparableWrapper) => t.row)

  /**
   * Whether the partition expressions still describe the `partitionKeys`, i.e. whether evaluating
   * them on a row produces the key the row belongs under.
   *
   * They stop describing the keys when a join reduces both sides onto a common key space. The keys
   * become `r1(f1(x))` = `r2(f2(x))`, which is a third space no transform names, so the reduce
   * marks the expressions instead (`TransformExpression.reducedWith`). Reducing one side only keeps
   * them truthful, because the other side's transform describes the reduced keys exactly and
   * `KeyedShuffleSpec.reducersBothWays` reports that one.
   */
  def expressionsDescribeKeys: Boolean = !expressions.exists(TransformExpression.hasReducedKeys)

  def toGrouped: KeyedPartitioning = {
    val groupedPartitionKeys = partitionKeys.distinct.sorted(keyOrdering)

    new KeyedPartitioning(expressions, groupedPartitionKeys, isGrouped = true)
  }

  /**
   * Projects this partitioning's expressions by selecting only the specified positions.
   * Returns the projected expressions and their data types together with the projected keys.
   */
  def projectKeys(positions: Seq[Int]): (Seq[DataType], Seq[InternalRowComparableWrapper]) =
    KeyedPartitioning.projectKeys(partitionKeys, keyDataTypes, positions)

  /**
   * The number of partitions a `GroupPartitionsExec` projecting these keys to `positions` would
   * leave, which is the number of distinct projected keys. `positions` must be distinct and in
   * range, as it must be for `projectKeys`.
   *
   * A projection that keeps every position is the identity on the key values, so it needs no
   * projected rows at all. The rest allocate a row per partition and hash it with an uncached
   * `hashCode`, which makes this the expensive question to ask of a partitioning. A caller asking
   * it for several position sets should memoize on the set.
   */
  def numPartitionsProjectedOn(positions: Seq[Int]): Int = {
    if (positions.length < expressions.length) {
      projectKeys(positions)._2.distinct.size
    } else if (isGrouped) {
      numPartitions
    } else {
      partitionKeys.distinct.size
    }
  }

  /**
   * Reduces this partitioning's partition keys by applying the given reducers.
   * Returns the reduced keys and their data types.
   */
  def reduceKeys(
      reducers: Seq[Option[KeyReducer]]): (Seq[DataType], Seq[InternalRowComparableWrapper]) =
    KeyedPartitioning.reduceKeys(partitionKeys, keyDataTypes, reducers)

  override def satisfies0(required: Distribution): Boolean = {
    nonGroupedSatisfies(required) || (isGrouped && groupedSatisfies(required))
  }

  /** The first of the two questions the class doc lists. */
  private def nonGroupedSatisfies(required: Distribution): Boolean = super.satisfies0(required)

  /** The second of the two questions the class doc lists. */
  def groupedSatisfies(required: Distribution): Boolean = {
    required match {
      case c @ ClusteredDistribution(requiredClustering, requireAllClusterKeys, _) =>
        if (requireAllClusterKeys) {
          // Checks whether this partitioning is partitioned on exactly same clustering keys of
          // `ClusteredDistribution`.
          c.areAllClusterKeysMatched(expressions)
        } else {
          // We'll need to find leaf attributes from the partition expressions first.
          val attributes = expressions.flatMap(_.collectLeaves())

          if (mayContainUnknownPartitionKeys) {
            // Whole keys co-locate, subsets do not (see the `@param`): a window or aggregate
            // keyed on a strict subset of the partition columns must still shuffle.
            attributes.forall(x => requiredClustering.exists(_.semanticEquals(x)))
          } else if (SQLConf.get.v2BucketingAllowJoinKeysSubsetOfPartitionKeys) {
            // check that join keys (required clustering keys)
            // overlap with partition keys (KeyedPartitioning attributes)
            requiredClustering.exists(x => attributes.exists(_.semanticEquals(x))) &&
              expressions.forall(_.collectLeaves().size == 1)
          } else {
            attributes.forall(x => requiredClustering.exists(_.semanticEquals(x)))
          }
        }

      case o @ OrderedDistribution(_) if SQLConf.get.v2BucketingAllowSorting =>
        // `EnsureRequirements` compares the key rows position by position under the required
        // ordering. Nothing makes a reducer order-preserving, so that comparison says nothing
        // about reduced keys. This is the local gate. A reduced position always carries a
        // transform and an `ORDER BY` cannot name one, so the match below already refuses every
        // case a query can reach. Do not read the first clause as redundant.
        // An out-of-set key can break the ascending sequence of the declared keys, so a marked
        // layout keeps a global ordering claim only for a single partition (see the `@param`).
        expressionsDescribeKeys && o.areAllClusterKeysMatched(expressions) &&
          (!mayContainUnknownPartitionKeys || numPartitions == 1)

      case _ =>
        false
    }
  }

  override def createShuffleSpec(distribution: ClusteredDistribution): ShuffleSpec = {
    val result = KeyedShuffleSpec(this, distribution)
    if (SQLConf.get.v2BucketingAllowJoinKeysSubsetOfPartitionKeys) {
      val joinKeyPositions = result.keyPositions.map(_.nonEmpty).zipWithIndex.filter(_._1).map(_._2)
      // The projection coarsens the declared set, which a marked claim cannot survive (see the
      // `@param`). Return the unprojected spec: its extra expressions map to no clustering key,
      // so `areKeysCompatible` refuses it as a partner and `canCreatePartitioning` refuses it as
      // a shuffle template, and the child falls back to the ordinary shuffle.
      if (mayContainUnknownPartitionKeys && joinKeyPositions.length < expressions.length) {
        return result
      }
      // No position covers a cluster key, so there is nothing to project onto. Projecting onto
      // none would coalesce every partition into one, which is never the answer, and it is the
      // same refusal `EnsureRequirements.resolveKeyedPartitioning` makes for its own caller.
      // `keyPositions` maps an expression's single *leaf* onto the clustering, so this is
      // reachable for a clustering that names the partition expression itself, where
      // `satisfies0` says yes and this finds nothing. That covers an expression with several
      // leaves too, e.g. `b + 1`. Return the unprojected spec, as above.
      if (joinKeyPositions.isEmpty && expressions.nonEmpty) {
        return result
      }
      // If allowing join keys to be subset of clustering keys, we should create a new
      // `KeyedPartitioning` here that is grouped on the join keys instead, and use that as
      // the returned shuffle spec. The construction carries the unknown-keys marker across:
      // only an identity projection reaches here when it is set, the refusal above turns away
      // the narrowing one.
      val projectedExpressions = joinKeyPositions.map(expressions)
      val projectedKeys = projectKeys(joinKeyPositions)._2
      // Sort the distinct projected keys the same way `GroupPartitionsExec` does. When only the
      // keyed side is grouped, the other side is re-shuffled using this spec, and
      // `ShuffleExchangeExec` routes it by the sorted keys. So the keys declared here have to be
      // sorted too. Otherwise a `GroupPartitionsExec` that AQE plans over that shuffle reads its
      // partitions in the wrong order. `toGrouped` drops the unknown-keys marker, so only its keys
      // are taken.
      val groupedProjectedKeys = new KeyedPartitioning(
        projectedExpressions, projectedKeys, isGrouped = false).toGrouped.partitionKeys
      val projectedPartitioning = KeyedPartitioning(
        projectedExpressions, groupedProjectedKeys,
        isGrouped = true, mayContainUnknownPartitionKeys = mayContainUnknownPartitionKeys)
      result.copy(partitioning = projectedPartitioning, joinKeyPositions = Some(joinKeyPositions))
    } else {
      result
    }
  }
}

object KeyedPartitioning {
  /**
   * Creates a KeyedPartitioning with isGrouped computed from the partition keys.
   * Use this when creating a new KeyedPartitioning from scratch (e.g., from a data source).
   */
  def apply(
      expressions: Seq[Expression],
      partitionKeys: Seq[InternalRow]): KeyedPartitioning = {
    val dataTypes = expressions.map(_.dataType)
    val comparableKeyWrapperFactory =
      InternalRowComparableWrapper.getInternalRowComparableWrapperFactory(dataTypes)
    val comparablePartitionKeys = partitionKeys.map(comparableKeyWrapperFactory)
    val isGrouped = comparablePartitionKeys.distinct.size == comparablePartitionKeys.size
    new KeyedPartitioning(expressions, comparablePartitionKeys, isGrouped)
  }

  def supportsExpressions(expressions: Seq[Expression]): Boolean = {
    def isSupportedTransform(transform: TransformExpression): Boolean = {
      transform.children.size == 1 && isReference(transform.children.head)
    }

    @tailrec
    def isReference(e: Expression): Boolean = e match {
      case _: Attribute => true
      case g: GetStructField => isReference(g.child)
      case _ => false
    }

    expressions.forall {
      case t: TransformExpression if isSupportedTransform(t) => true
      case e: Expression if isReference(e) => true
      case _ => false
    }
  }

  /**
   * Projects a sequence of partition keys by selecting only the specified positions.
   */
  def projectKeys(
      keys: Seq[InternalRowComparableWrapper],
      dataTypes: Seq[DataType],
      positions: Seq[Int]): (Seq[DataType], Seq[InternalRowComparableWrapper]) = {
    val comparableKeyWrapperFactory =
      InternalRowComparableWrapper.getInternalRowComparableWrapperFactory(positions.map(dataTypes))
    // The factory is what reports the types, so they are the ones its keys compare at.
    val projectedDataTypes = comparableKeyWrapperFactory.dataTypes
    val positionsWithTypes = positions.zip(projectedDataTypes)
    val projectedKeys = keys.map { key =>
      val projectedKey = positionsWithTypes.map {
        case (position, dataType) => key.row.get(position, dataType)
      }.toArray[Any]
      comparableKeyWrapperFactory(new GenericInternalRow(projectedKey))
    }

    (projectedDataTypes, projectedKeys)
  }

  /**
   * Reduces a sequence of partition keys by applying reducers to each position.
   */
  def reduceKeys(
      keys: Seq[InternalRowComparableWrapper],
      dataTypes: Seq[DataType],
      reducers: Seq[Option[KeyReducer]]): (Seq[DataType], Seq[InternalRowComparableWrapper]) = {
    // A reducer's result type comes from the connector, so it goes through the same erasure the
    // keys below are built at, and the factory is what reports it. See `projectKeys`.
    val comparableKeyWrapperFactory =
      InternalRowComparableWrapper.getInternalRowComparableWrapperFactory(
        dataTypes.zip(reducers).map {
          case (_, Some(KeyReducer(reducer: Reducer[Any, Any], _))) => reducer.resultType()
          case (t, _) => t
        })
    val reducedKeys = keys.map { key =>
      val keyValues = key.row.toSeq(dataTypes)
      val reducedKey = keyValues.zip(reducers).map {
        case (v, Some(KeyReducer(reducer: Reducer[Any, Any], _))) => reducer.reduce(v)
        case (v, _) => v
      }.toArray
      comparableKeyWrapperFactory(new GenericInternalRow(reducedKey))
    }

    (comparableKeyWrapperFactory.dataTypes, reducedKeys)
  }
}

/**
 * Represents a partitioning where rows are split across partitions based on some total ordering of
 * the expressions specified in `ordering`.  When data is partitioned in this manner, it guarantees:
 * Given any 2 adjacent partitions, all the rows of the second partition must be larger than any row
 * in the first partition, according to the `ordering` expressions.
 *
 * This is a strictly stronger guarantee than what `OrderedDistribution(ordering)` requires, as
 * there is no overlap between partitions.
 *
 * This class extends expression primarily so that transformations over expression will descend
 * into its child.
 */
case class RangePartitioning(ordering: Seq[SortOrder], numPartitions: Int)
  extends Expression with Partitioning with Unevaluable {

  override def children: Seq[SortOrder] = ordering
  override def nullable: Boolean = false
  override def dataType: DataType = IntegerType

  override def satisfies0(required: Distribution): Boolean = {
    super.satisfies0(required) || {
      required match {
        case OrderedDistribution(requiredOrdering) =>
          // If `ordering` is a prefix of `requiredOrdering`:
          //   Let's say `ordering` is [a, b] and `requiredOrdering` is [a, b, c]. According to the
          //   RangePartitioning definition, any [a, b] in a previous partition must be smaller
          //   than any [a, b] in the following partition. This also means any [a, b, c] in a
          //   previous partition must be smaller than any [a, b, c] in the following partition.
          //   Thus `RangePartitioning(a, b)` satisfies `OrderedDistribution(a, b, c)`.
          //
          // If `requiredOrdering` is a prefix of `ordering`:
          //   Let's say `ordering` is [a, b, c] and `requiredOrdering` is [a, b]. According to the
          //   RangePartitioning definition, any [a, b, c] in a previous partition must be smaller
          //   than any [a, b, c] in the following partition. If there is a [a1, b1] from a previous
          //   partition which is larger than a [a2, b2] from the following partition, then there
          //   must be a [a1, b1 c1] larger than [a2, b2, c2], which violates RangePartitioning
          //   definition. So it's guaranteed that, any [a, b] in a previous partition must not be
          //   greater(i.e. smaller or equal to) than any [a, b] in the following partition. Thus
          //   `RangePartitioning(a, b, c)` satisfies `OrderedDistribution(a, b)`.
          val minSize = Seq(requiredOrdering.size, ordering.size).min
          requiredOrdering.take(minSize) == ordering.take(minSize)
        case c @ ClusteredDistribution(requiredClustering, requireAllClusterKeys, _) =>
          val expressions = ordering.map(_.child)
          if (requireAllClusterKeys) {
            // Checks `RangePartitioning` is partitioned on exactly same clustering keys of
            // `ClusteredDistribution`.
            c.areAllClusterKeysMatched(expressions)
          } else {
            expressions.forall(x => requiredClustering.exists(_.semanticEquals(x)))
          }
        case _ => false
      }
    }
  }

  override def createShuffleSpec(distribution: ClusteredDistribution): ShuffleSpec =
    RangeShuffleSpec(this.numPartitions, distribution)

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): RangePartitioning =
    copy(ordering = newChildren.asInstanceOf[Seq[SortOrder]])
}

/**
 * A collection of [[Partitioning]]s that can be used to describe the partitioning
 * scheme of the output of a physical operator. It is usually used for an operator
 * that has multiple children. In this case, a [[Partitioning]] in this collection
 * describes how this operator's output is partitioned based on expressions from
 * a child. For example, for a Join operator on two tables `A` and `B`
 * with a join condition `A.key1 = B.key2`, assuming we use HashPartitioning schema,
 * there are two [[Partitioning]]s can be used to describe how the output of
 * this Join operator is partitioned, which are `HashPartitioning(A.key1)` and
 * `HashPartitioning(B.key2)`. It is also worth noting that `partitionings`
 * in this collection do not need to be equivalent, which is useful for
 * Outer Join operators.
 */
case class PartitioningCollection(partitionings: Seq[Partitioning])
  extends Expression with Partitioning with Unevaluable {

  require(
    partitionings.map(_.numPartitions).distinct.length == 1,
    s"PartitioningCollection requires all of its partitionings have the same numPartitions.")

  override def children: Seq[Expression] = partitionings.collect {
    case expr: Expression => expr
  }

  override def nullable: Boolean = false

  override def dataType: DataType = IntegerType

  override val numPartitions = partitionings.map(_.numPartitions).distinct.head

  /**
   * Returns true if any `partitioning` of this collection satisfies the given
   * [[Distribution]].
   */
  override def satisfies0(required: Distribution): Boolean =
    partitionings.exists(_.satisfies(required))

  override def createShuffleSpec(distribution: ClusteredDistribution): ShuffleSpec = {
    val filtered = partitionings.filter(_.satisfies(distribution))
    ShuffleSpecCollection(filtered.map(_.createShuffleSpec(distribution)))
  }

  override def toString: String = {
    partitionings.map(_.toString).mkString("(", " or ", ")")
  }

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): PartitioningCollection =
    super.legacyWithNewChildren(newChildren).asInstanceOf[PartitioningCollection]
}

object PartitioningCollection {
  /**
   * One [[KeyedPartitioning]] standing for every one in this partitioning, if there is any. By the
   * invariant in the class doc, any of them describes the layout.
   */
  private[physical] def representativeOf(p: Partitioning): Option[KeyedPartitioning] = p match {
    case k: KeyedPartitioning => Some(k)
    case pc: PartitioningCollection =>
      pc.partitionings.iterator.flatMap(representativeOf).nextOption()
    case _ => None
  }

  /**
   * The number of partitions of the keyed members of `partitioning`, if it has any. A
   * collection requires all of its members to agree on the count, keyed or not, so the answer
   * is `partitioning.numPartitions` whenever a keyed member exists; the representative only
   * decides whether there is one.
   */
  private[sql] def numKeyedPartitions(partitioning: Partitioning): Option[Int] =
    representativeOf(partitioning).map(_.numPartitions)
}

/**
 * Represents a partitioning where rows are collected, transformed and broadcasted to each
 * node in the cluster.
 */
case class BroadcastPartitioning(mode: BroadcastMode) extends Partitioning {
  override val numPartitions: Int = 1

  override def satisfies0(required: Distribution): Boolean = required match {
    case UnspecifiedDistribution => true
    case BroadcastDistribution(m) if m == mode => true
    case _ => false
  }
}

/**
 * This is used in the scenario where an operator has multiple children (e.g., join) and one or more
 * of which have their own requirement regarding whether its data can be considered as
 * co-partitioned from others. This offers APIs for:
 *
 *   - Comparing with specs from other children of the operator and check if they are compatible.
 *      When two specs are compatible, we can say their data are co-partitioned, and Spark will
 *      potentially be able to eliminate shuffle if necessary.
 *   - Creating a partitioning that can be used to re-partition another child, so that to make it
 *      having a compatible partitioning as this node.
 */

/**
 * Represents a partitioning where partition IDs are passed through directly from the
 * DirectShufflePartitionID expression. This partitioning scheme is used when users
 * want to directly control partition placement rather than using hash-based partitioning.
 *
 * This partitioning maps directly to the PartitionIdPassthrough RDD partitioner.
 */
case class ShufflePartitionIdPassThrough(
    expr: DirectShufflePartitionID,
    numPartitions: Int) extends Expression with Partitioning with Unevaluable {

  override def createShuffleSpec(distribution: ClusteredDistribution): ShuffleSpec = {
    ShufflePartitionIdPassThroughSpec(this, distribution)
  }

  def partitionIdExpression: Expression = Pmod(expr.child, Literal(numPartitions))

  def expressions: Seq[Expression] = expr :: Nil
  override def children: Seq[Expression] = expr :: Nil
  override def nullable: Boolean = false
  override def dataType: DataType = IntegerType

  override def satisfies0(required: Distribution): Boolean = {
    super.satisfies0(required) || {
      required match {
        // TODO(SPARK-53428): Support Direct Passthrough Partitioning in the Streaming Joins
        case c @ ClusteredDistribution(requiredClustering, requireAllClusterKeys, _) =>
          val partitioningExpressions = expr.child :: Nil
          if (requireAllClusterKeys) {
            c.areAllClusterKeysMatched(partitioningExpressions)
          } else {
            partitioningExpressions.forall(x => requiredClustering.exists(_.semanticEquals(x)))
          }
        case _ => false
      }
    }
  }

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): ShufflePartitionIdPassThrough =
    copy(expr = newChildren.head.asInstanceOf[DirectShufflePartitionID])
}

trait ShuffleSpec {
  /**
   * Returns the number of partitions of this shuffle spec
   */
  def numPartitions: Int

  /**
   * Returns true iff this spec is compatible with the provided shuffle spec.
   *
   * A true return value means that the data partitioning from this spec can be seen as
   * co-partitioned with the `other`, and therefore no shuffle is required when joining the two
   * sides.
   *
   * Note that Spark assumes this to be reflexive, symmetric and transitive. Some specs are not
   * reflexive:
   *  - a [[RangeShuffleSpec]], whose boundaries are sampled;
   *  - a [[KeyedShuffleSpec]] with a partition expression that `keyPositions` maps to no cluster
   *    key, e.g. `years(ts)` clustered on `years(ts)`, `bucket(4, b + c)` or `b + 1`;
   *  - a [[KeyedShuffleSpec]] with a partition expression that is neither a column nor a transform,
   *    e.g. `-b` or `s.a`.
   * None of them answers [[canCreatePartitioning]], which keeps the planner from picking one as
   * the layout to shuffle the other children onto.
   */
  def isCompatibleWith(other: ShuffleSpec): Boolean

  /**
   * Whether this shuffle spec can be used to create partitionings for the other children. A
   * [[ShuffleSpecCollection]] can when any of its members can, and the planner builds the
   * partitioning from a member that can.
   */
  def canCreatePartitioning: Boolean

  /**
   * Creates a partitioning that can be used to re-partition the other side with the given
   * clustering expressions.
   *
   * This will only be called when:
   *  - [[isCompatibleWith]] returns false on the side where the `clustering` is from.
   */
  def createPartitioning(clustering: Seq[Expression]): Partitioning =
    throw SparkUnsupportedOperationException()
}

case object SinglePartitionShuffleSpec extends ShuffleSpec {
  override def isCompatibleWith(other: ShuffleSpec): Boolean = {
    other.numPartitions == 1
  }

  override def canCreatePartitioning: Boolean = false

  override def createPartitioning(clustering: Seq[Expression]): Partitioning =
    SinglePartition

  override def numPartitions: Int = 1
}

case class RangeShuffleSpec(
    numPartitions: Int,
    distribution: ClusteredDistribution) extends ShuffleSpec {

  // `RangePartitioning` is not compatible with any other partitioning since it can't guarantee
  // data are co-partitioned for all the children, as range boundaries are randomly sampled. We
  // can't let `RangeShuffleSpec` to create a partitioning.
  override def canCreatePartitioning: Boolean = false

  override def isCompatibleWith(other: ShuffleSpec): Boolean = other match {
    case SinglePartitionShuffleSpec => numPartitions == 1
    case ShuffleSpecCollection(specs) => specs.exists(isCompatibleWith)
    // `RangePartitioning` is not compatible with any other partitioning since it can't guarantee
    // data are co-partitioned for all the children, as range boundaries are randomly sampled.
    case _ => false
  }
}

case class HashShuffleSpec(
    partitioning: HashPartitioning,
    distribution: ClusteredDistribution) extends ShuffleSpec {

  /**
   * A sequence where each element is a set of positions of the hash partition key to the cluster
   * keys. For instance, if cluster keys are [a, b, b] and hash partition keys are [a, b], the
   * result will be [(0), (1, 2)].
   *
   * This is useful to check compatibility between two `HashShuffleSpec`s. If the cluster keys are
   * [a, b, b] and [x, y, z] for the two join children, and the hash partition keys are
   * [a, b] and [x, z], they are compatible. With the positions, we can do the compatibility check
   * by looking at if the positions of hash partition keys from two sides have overlapping.
   */
  lazy val hashKeyPositions: Seq[mutable.BitSet] = {
    val distKeyToPos = mutable.Map.empty[Expression, mutable.BitSet]
    distribution.clustering.zipWithIndex.foreach { case (distKey, distKeyPos) =>
      distKeyToPos.getOrElseUpdate(distKey.canonicalized, mutable.BitSet.empty).add(distKeyPos)
    }
    partitioning.expressions.map(k => distKeyToPos.getOrElse(k.canonicalized, mutable.BitSet.empty))
  }

  override def isCompatibleWith(other: ShuffleSpec): Boolean = other match {
    case SinglePartitionShuffleSpec =>
      partitioning.numPartitions == 1
    case otherHashSpec @ HashShuffleSpec(otherPartitioning, otherDistribution) =>
      // we need to check:
      //  1. both distributions have the same number of clustering expressions
      //  2. both partitioning have the same number of partitions
      //  3. both partitioning have the same number of expressions
      //  4. each pair of partitioning expression from both sides has overlapping positions in their
      //     corresponding distributions.
      distribution.clustering.length == otherDistribution.clustering.length &&
      partitioning.numPartitions == otherPartitioning.numPartitions &&
      partitioning.expressions.length == otherPartitioning.expressions.length && {
        val otherHashKeyPositions = otherHashSpec.hashKeyPositions
        hashKeyPositions.zip(otherHashKeyPositions).forall { case (left, right) =>
          left.intersect(right).nonEmpty
        }
      }
    case ShuffleSpecCollection(specs) =>
      specs.exists(isCompatibleWith)
    case _ =>
      false
  }

  override def canCreatePartitioning: Boolean = {
    // To avoid potential data skew, we don't allow `HashShuffleSpec` to create partitioning if
    // the hash partition keys are not the full join keys (the cluster keys). Then the planner
    // will add shuffles with the default partitioning of `ClusteredDistribution`, which uses all
    // the join keys.
    if (SQLConf.get.getConf(SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION)) {
      distribution.areAllClusterKeysMatched(partitioning.expressions)
    } else {
      true
    }
  }

  override def createPartitioning(clustering: Seq[Expression]): Partitioning = {
    val exprs = hashKeyPositions.map(v => clustering(v.head))
    HashPartitioning(exprs, partitioning.numPartitions)
  }

  override def numPartitions: Int = partitioning.numPartitions
}

case class CoalescedHashShuffleSpec(
    from: ShuffleSpec,
    partitions: Seq[CoalescedBoundary]) extends ShuffleSpec {

  override def isCompatibleWith(other: ShuffleSpec): Boolean = other match {
    case SinglePartitionShuffleSpec =>
      numPartitions == 1
    case CoalescedHashShuffleSpec(otherParent, otherPartitions) =>
      partitions == otherPartitions && from.isCompatibleWith(otherParent)
    case ShuffleSpecCollection(specs) =>
      specs.exists(isCompatibleWith)
    case _ =>
      false
  }

  override def canCreatePartitioning: Boolean = false

  override def numPartitions: Int = partitions.length
}

/**
 * A [[Reducer]] paired with the reduced partition expression it produces.
 *
 * When a key-grouped partitioning is reduced onto another partitioning's key space, the original
 * partition expressions no longer describe the reduced keys (their data type and their value are
 * those of the target key space). This pair carries both the reducer and the expression the
 * reduced keys correspond to, so the output partitioning can report an expression that either
 * describes the keys or says that it does not.
 *
 * @param reducer reducer that maps this side's partition key values onto the other side's key space
 * @param reducedExpression the expression the reduced keys correspond to. When only this side
 *                          reduces, that is the other side's transform and its data type matches
 *                          the reduced keys. When both sides reduce, no transform describes the
 *                          keys, and this is this side's own expression marked with the pairing
 *                          that reduced it (`TransformExpression.reducedWith`). Stored as-is from
 *                          the expression pair that produced the reducer; the only structural
 *                          consumer, `GroupPartitionsExec`, rebuilds it over each reported
 *                          `KeyedPartitioning`'s own argument in `outputPartitioning` and
 *                          normalizes it positionally in `doCanonicalize`, so the attribute it
 *                          carries here does not matter.
 */
case class KeyReducer(reducer: Reducer[_, _], reducedExpression: TransformExpression)

/**
 * A [[Reducer]] that reduces an identity transform onto a partition transform: it applies the
 * given partition transform to the raw value of the identity transform's key. For instance, an
 * `identity(id)` side joined to a `bucket(4, id)` side reduces with
 * `IdentityReducer(bucket(4, id))`, which maps each raw id value to its `bucket(4, id)` value.
 *
 * It is a case class so that structurally identical reducers compare by value, and plans holding
 * them stay canonicalization-equal.
 *
 * @param transform the partition transform, rebuilt over the identity side's key attribute
 */
case class IdentityReducer(transform: TransformExpression) extends Reducer[Any, Any] {
  // `transform` is over a single bare column, which is bound to ordinal 0 of the single-value row
  // `reduce` evaluates it against. `KeyedShuffleSpec.isExpressionCompatible` admits only bare
  // column arguments here, and `keyPositions` maps an expression to a position only when it has
  // one leaf.
  @transient private lazy val bound: Expression =
    BindReferences.bindReference(transform, AttributeSeq(transform.references.toSeq))

  override def reduce(v: Any): Any = bound.eval(new GenericInternalRow(Array[Any](v)))

  override def resultType(): DataType = transform.dataType

  override def displayName(): String = transform.toString
}

/**
 * [[ShuffleSpec]] created by [[KeyedPartitioning]].
 *
 * @param partitioning key grouped partitioning
 * @param distribution distribution
 * @param joinKeyPositions position of join keys among cluster keys.
 *                         This is set if joining on a subset of cluster keys is allowed.
 */
case class KeyedShuffleSpec(
    partitioning: KeyedPartitioning,
    distribution: ClusteredDistribution,
    joinKeyPositions: Option[Seq[Int]] = None) extends ShuffleSpec {

  /**
   * A sequence where each element is a set of positions of the partition expression to the cluster
   * keys. For instance, if cluster keys are [a, b, b] and partition expressions are
   * [bucket(4, a), years(b)], the result will be [(0), (1, 2)].
   *
   * Only an expression with a single leaf maps to a position. A scan reports no other expression
   * (`KeyedPartitioning.supportsExpressions`), but two planner paths build one over the other
   * side's join key, e.g. `bucket(4, b + c)` from `b + c`. A one-side shuffle does, and so does a
   * broadcast hash join, which reports the streamed side's layout over the build side's join key.
   * No single cluster key stands for such an expression, so it maps to nothing, and
   * `canCreatePartitioning` and `areKeysCompatible` turn the spec away. Under
   * `spark.sql.sources.v2.bucketing.allowJoinKeysSubsetOfPartitionKeys.enabled`,
   * `KeyedPartitioning.createShuffleSpec` projects the position away from an unmarked layout
   * where another position maps.
   *
   * This says which cluster key an expression is a function of, not which function it is.
   * `bucket(4, -b)` maps to `b` just as `bucket(4, b)` does, see `argumentsAreColumns`.
   */
  lazy val keyPositions: Seq[mutable.BitSet] = {
    val distKeyToPos = mutable.Map.empty[Expression, mutable.BitSet]
    distribution.clustering.zipWithIndex.foreach { case (distKey, distKeyPos) =>
      distKeyToPos.getOrElseUpdate(distKey.canonicalized, mutable.BitSet.empty).add(distKeyPos)
    }
    partitioning.expressions.map { e =>
      val leaves = e.collectLeaves()
      if (leaves.size == 1) {
        distKeyToPos.getOrElse(leaves.head.canonicalized, mutable.BitSet.empty)
      } else {
        mutable.BitSet.empty
      }
    }
  }

  override def numPartitions: Int = partitioning.numPartitions

  override def isCompatibleWith(other: ShuffleSpec): Boolean = other match {
    // Here we check:
    //  1. both distributions have the same number of clustering keys
    //  2. both partitioning have the same number of partitions
    //  3. partition expressions from both sides are compatible, which means:
    //    3.1 both sides have the same number of partition expressions
    //    3.2 for each pair of partition expressions at the same index, the corresponding
    //        partition keys must share overlapping positions in their respective clustering keys.
    //    3.3 each pair of partition expressions at the same index must describe one key space: two
    //        bare references, the same transform function, or two transforms reduced through the
    //        same pairing. A transform of an expression counts only against one over the same
    //        argument shape. A pair the join would first reduce onto one key space does not count,
    //        see `areKeysCompatible`'s `allowReduce`.
    //  4. the partition values from both sides are following the same order.
    case otherSpec @ KeyedShuffleSpec(otherPartitioning, otherDistribution, _) =>
      distribution.clustering.length == otherDistribution.clustering.length &&
        numPartitions == other.numPartitions &&
        areKeysCompatible(otherSpec, allowReduce = false) &&
        partitioning.partitionKeys == otherPartitioning.partitionKeys
    case ShuffleSpecCollection(specs) =>
      specs.exists(isCompatibleWith)
    case _ => false
  }

  /**
   * Whether the partition keys (i.e., partition expressions) are compatible between this and the
   * `other` spec.
   *
   * @param allowReduce whether a pair whose keys a join would first reduce onto one key space
   *                    counts as compatible. `EnsureRequirements` runs that reduce when it pairs
   *                    two children up, so it asks with `true`, and that is what admits an
   *                    `AttributeReference` against a `TransformExpression`, or two different but
   *                    reducible transforms, under `v2BucketingAllowCompatibleTransforms`.
   *                    [[isCompatibleWith]] asks with `false`, because it answers whether the two
   *                    sides are lined up *as they stand*. Until the reduce runs, one side's keys
   *                    are raw column values, or the outputs of a different transform, so two
   *                    equal key rows can stand for different rows. A one-side reduce is where the
   *                    two come apart: `r(f1(x))` equals the other side's key by the [[Reducer]]
   *                    contract, but nothing says `r` leaves the keys it is applied to alone, so
   *                    key `k` on the reducing side can belong with key `r(k)` on the other one.
   */
  def areKeysCompatible(other: KeyedShuffleSpec, allowReduce: Boolean): Boolean = {
    val expressions = partitioning.expressions
    val otherExpressions = other.partitioning.expressions
    // A side with unknown partition keys downgrades a lenient caller, for the reason on the block
    // that reads this below: the comparison there has to happen in a single key space, and a pair
    // the reduce admits holds raw values on one side and transform outputs on the other.
    val unknownKeys = partitioning.mayContainUnknownPartitionKeys ||
      other.partitioning.mayContainUnknownPartitionKeys

    expressions.length == otherExpressions.length && {
      val otherKeyPositions = other.keyPositions
      keyPositions.zip(otherKeyPositions).forall { case (left, right) =>
        left.intersect(right).nonEmpty
      }
    } && expressions.zip(otherExpressions).forall { case (l, r) =>
      isExpressionCompatible(l, r, allowReduce && !unknownKeys)
    } && {
      // An unknown-keyed side co-locates only its declared keys, and the out-of-set routing is a
      // deterministic hash, so it can pair only with a side whose keys are a subset of those
      // declared keys (see `KeyedPartitioning.mayContainUnknownPartitionKeys`). Asking the shared
      // predicate with no reduce allowed is what keeps that comparison in one key space, and it
      // also widens what this path admits, from two `AttributeReference`s to two `LeafExpression`s:
      // nothing new gets in, since `supportsExpressions` allows an `Attribute` or a
      // `GetStructField` chain and the latter is not a leaf.
      //
      // Two unknown-keyed sides are compatible only when they agree on the declared keys *and*
      // their order: the out-of-set keys hash to the same-index partition on both sides, and a
      // `GroupPartitionsExec` regrouping re-labels each partition by that side's declared key, so
      // a differing declared order would push the out-of-set keys into different output
      // partitions and lose their matches.
      if (unknownKeys) {
        // Comparing the declared keys also asks that neither side's keys were reduced, since
        // reduced keys are in a space neither expression describes. A marked layout never carries
        // them: `canCreatePartitioning` requires `expressionsDescribeKeys` before
        // `KeyedShuffleSpec.createPartitioning` can mark anything, a `GroupPartitionsExec` that
        // reduces is not an identity regrouping and so gives the keyed claim up, and
        // `ShuffledJoin.clearUnknownPartitionKeys` strips the marker a `PartitioningCollection`
        // would otherwise OR onto a merged layout. Asked rather than asserted, so that a producer
        // this misses costs a shuffle rather than the query.
        partitioning.expressionsDescribeKeys && other.partitioning.expressionsDescribeKeys && {
          if (partitioning.mayContainUnknownPartitionKeys &&
              other.partitioning.mayContainUnknownPartitionKeys) {
            partitioning.partitionKeys == other.partitioning.partitionKeys
          } else if (partitioning.mayContainUnknownPartitionKeys) {
            val declared = partitioning.partitionKeys.toSet
            other.partitioning.partitionKeys.forall(declared.contains)
          } else {
            val declared = other.partitioning.partitionKeys.toSet
            partitioning.partitionKeys.forall(declared.contains)
          }
        }
      } else {
        true
      }
    }
  }

  private def isExpressionCompatible(
      left: Expression,
      right: Expression,
      allowReduce: Boolean): Boolean = {
    val overExpression = Seq(left, right).exists {
      case t: TransformExpression => !argumentsAreColumns(t)
      case _ => false
    }
    if (overExpression && !argumentShape(left).exists(argumentShape(right).contains)) {
      // A transform of an expression pairs only with a transform over the same argument shape.
      // See `argumentsAreColumns`.
      false
    } else if (
        TransformExpression.hasReducedKeys(left) || TransformExpression.hasReducedKeys(right)) {
      // Reduced keys are in a key space that neither transform names, so comparing the transforms
      // says nothing about whether the two sides are laid out the same way. The pair that was
      // reduced together is laid out the same way, since its two sides came out of one reduce onto
      // one key space. Anything else has to shuffle. That includes a pair that reduced onto the
      // same space through a different pairing, which nothing here can tell apart, and an identity
      // side, which holds raw values. `allowReduce` does not enter here: these keys are in one
      // space already, and nothing reduces them again.
      (left, right) match {
        case (l: TransformExpression, r: TransformExpression) => l.hasSameReducedKeys(r)
        case _ => false
      }
    } else {
      (left, right) match {
        case (_: LeafExpression, _: LeafExpression) => true
        case (left: TransformExpression, right: TransformExpression) =>
          if (allowReduce && canReduceKeys) {
            left.isCompatible(right)
          } else {
            // With no reduce, a pair is read as it stands or not at all. Two result types leave
            // the two sides' keys of two types, which nothing reduces onto one.
            left.readsAsItStands(right)
          }
        case (_: AttributeReference, _: TransformExpression) |
             (_: TransformExpression, _: AttributeReference) => allowReduce && canReduceKeys
        case _ => false
      }
    }
  }

  /**
   * Whether every argument of `transform` is a bare column. `isExpressionCompatible` asks it of
   * both sides before it compares anything, `canCreatePartitioning` asks it of a template, and
   * `rebuiltOver` asserts it.
   *
   * `keyPositions` pairs two sides up by the column each expression is over. That pairing
   * describes one key space when the argument is the column itself. `bucket(4, -b)` is a function
   * of `b`, but not the same function of it as `bucket(4, x)` is of `x`. Nor is `bucket(4, s.a)`
   * the same function of `s` as `bucket(4, t.b)` is of `t`. So such a transform pairs only with a
   * transform over the same `argumentShape`. Over the same shape, the two compare as two
   * transforms of columns do, e.g. `bucket(4, -b)` with `bucket(4, -c)` on a join `b = c`. A
   * reduce of `bucket(8, -b)` onto `bucket(4, -c)` is fine too, since it maps the partition keys
   * and evaluates no argument. An identity side is not reduced onto such a transform, since that
   * would evaluate `-id` on keys the query never computes it for, which can overflow.
   */
  private def argumentsAreColumns(transform: TransformExpression): Boolean =
    transform.children.forall(_.isInstanceOf[Attribute])

  /**
   * `transform`, whose arguments are bare columns, with each replaced by `key`, which may be any
   * expression. Any other argument would lose what surrounds its column, e.g. the `-` of
   * `bucket(4, -b)`.
   */
  private def rebuiltOver(transform: TransformExpression, key: Expression)
      : TransformExpression = {
    assert(argumentsAreColumns(transform), s"Cannot rebuild $transform over $key")
    transform.copy(children = transform.children.map(_ => key))
  }

  /**
   * The arguments of a transform with their one column replaced by a placeholder of its type, or
   * `None` when they reference other than one column or are not deterministic, or `expression` is
   * not a transform. Two transforms with the same function and shape are the same function of
   * their columns, so a join that pairs the columns up pairs the keys up too.
   */
  private def argumentShape(expression: Expression): Option[Seq[Expression]] = expression match {
    case t: TransformExpression if t.references.size == 1 && t.deterministic =>
      Some(t.children.map(QueryPlan.normalizeExpressions(_, t.references.toSeq)))
    case _ => None
  }

  /**
   * Whether a join may reduce one or both sides' partition keys onto a common key space, which is
   * what lets two different transforms be compatible in the first place.
   */
  private def canReduceKeys: Boolean = {
    val conf = SQLConf.get
    conf.v2BucketingPushPartValuesEnabled &&
      !conf.v2BucketingPartiallyClusteredDistributionEnabled &&
      conf.v2BucketingAllowCompatibleTransforms
  }

  /**
   * Compute the reducers for both sides of a join between this shuffle spec and `other`, in a
   * single pass over the two sides' partition expressions. A pair's reducer lookups
   * (`TransformExpression.pairReducers`) are shared between the two directions: the reverse lookup
   * a direction needs to detect a single-side reduce is exactly the other direction's reducer, so
   * this materializes each catalog `Reducer` once per direction. How the other direction answered
   * also decides whether there is a reduce at all: a reducer counts only if the other direction
   * returned a reducer or `null`, not if it implements none.
   * <p>
   * A [[Reducer]] exists for a partition expression of one side if it is 'reducible' on the
   * corresponding partition expression of the other side. If a side's value is returned, there
   * must be one entry per partition expression of that side. A None entry indicates that the
   * particular partition expression is not reducible on the corresponding expression.
   * <p>
   * Returning none for a side indicates that none of its partition expressions can be reduced on
   * the corresponding expression of the other side.
   *
   * @param other other key-grouped shuffle spec
   * @return the reducers for this side and for `other` w.r.t. each other
   */
  def reducersBothWays(other: KeyedShuffleSpec)
      : (Option[Seq[Option[KeyReducer]]], Option[Seq[Option[KeyReducer]]]) = {
    val results: Seq[(Option[KeyReducer], Option[KeyReducer])] =
      partitioning.expressions.zip(other.partitioning.expressions).map {
      // Keys an earlier join already reduced live in a key space that neither expression
      // describes, so a reducer derived from those expressions would be applied to values it was
      // not built for. `areKeysCompatible` admits only the pair that was reduced together, and
      // that pair is already in one key space, so there is nothing left to reduce.
      case (e1, e2)
          if TransformExpression.hasReducedKeys(e1) || TransformExpression.hasReducedKeys(e2) =>
        (None, None)

      // `readsAsItStands` admits this pair as it stands, with or without a reduce allowed, and
      // asks the connector nothing, so there is nothing to reduce. Asking anyway would run a
      // function's reducer onto itself: one side reduced when the other answers `null`, both
      // sides reduced and marked when both answer.
      case (e1: TransformExpression, e2: TransformExpression) if e1.readsAsItStands(e2) =>
        (None, None)

      case (e1: TransformExpression, e2: TransformExpression) =>
        val (thisReducer, otherReducer) = e1.pairReducers(e2)

        val thisResult = thisReducer.map { reducer =>
          if (otherReducer.isEmpty) {
            // Only this side reduces. The reducer contract is r(f1(x)) = f2(x) where "=" matches
            // both value and data type, so the reduced keys equal the target transform applied to
            // this side's child. Report the target transform (rebuilt over the reporting
            // partitioning's own argument by `GroupPartitionsExec`) instead of the un-reduced
            // `e1`, whose type can differ from the reduced keys. A connector that violates the
            // contract with a reducer of a different result type fails the reduced-types check in
            // `EnsureRequirements`, since the other side's keys are typed by the target transform.
            KeyReducer(reducer, e2)
          } else {
            // Both sides reduce: the reduced keys are r1(f1(x)) = r2(f2(x)), which no single
            // transform describes. Report `e1` and mark it with the pairing that produced that key
            // space, so that whatever needs the keys' values or their type refuses it, while the
            // partitionings that share the space are still recognised.
            KeyReducer(reducer, e1.reducedTogetherWith(e2))
          }
        }

        val otherResult = otherReducer.map { reducer =>
          if (thisReducer.isEmpty) {
            // Only the other side reduces; symmetric to the single-side case above.
            KeyReducer(reducer, e1)
          } else {
            // Both sides reduce; symmetric to the both-sides case above.
            KeyReducer(reducer, e2.reducedTogetherWith(e1))
          }
        }

        (thisResult, otherResult)

      // Identity transform on this side, arbitrary transform on the other side: create a reducer
      // that applies the other's transform to the raw identity values. `areKeysCompatible` admitted
      // this pair, so `t`'s argument is one bare column. `isExpressionCompatible` refuses any other
      // argument here, and `keyPositions` maps an expression with more leaves to no position.
      // `IdentityReducer` binds `a` to ordinal 0.
      case (a: AttributeReference, t: TransformExpression) =>
        (Some(KeyReducer(IdentityReducer(rebuiltOver(t, a)), t)), None)

      // Symmetric: identity transform on the other side.
      case (t: TransformExpression, a: AttributeReference) =>
        (None, Some(KeyReducer(IdentityReducer(rebuiltOver(t, a)), t)))

      case (_, _) => (None, None)
    }

    // optimize to not return a value, if none of the partition expressions are reducible
    val thisReducers = results.map(_._1)
    val otherReducers = results.map(_._2)
    val thisResult = if (thisReducers.forall(_.isEmpty)) None else Some(thisReducers)
    val otherResult = if (otherReducers.forall(_.isEmpty)) None else Some(otherReducers)
    (thisResult, otherResult)
  }

  override def canCreatePartitioning: Boolean =
    SQLConf.get.v2BucketingShuffleEnabled &&
      !SQLConf.get.v2BucketingPartiallyClusteredDistributionEnabled &&
      // Every partition expression must map to a clustering key, otherwise `createPartitioning`
      // cannot rewrite it. This also keeps the unprojected spec returned by `createShuffleSpec`
      // for a marked narrowing projection from being chosen as the best spec.
      keyPositions.forall(_.nonEmpty) &&
      partitioning.expressions.forall {
        case _: AttributeReference => true
        // `createPartitioning` replaces a transform's argument with the other child's cluster key,
        // which drops whatever surrounds the key, e.g. the `-` of `bucket(4, -b)` or the `.a` of
        // `bucket(4, s.a)`. Such a spec's own child would then be laid out differently from the
        // children shuffled onto it.
        case t: TransformExpression => argumentsAreColumns(t)
        case _ => false
      } &&
      // Shuffling another child onto these keys evaluates the partition expressions per row to
      // decide where each row goes, and reduced keys are not what those expressions compute.
      partitioning.expressionsDescribeKeys

  override def createPartitioning(clustering: Seq[Expression]): Partitioning = {
    assert(clustering.size == distribution.clustering.size,
      "Required distributions of join legs should be the same size.")

    val newExpressions = partitioning.expressions.zip(keyPositions).map {
      case (te: TransformExpression, positionSet) =>
        // `canCreatePartitioning` admits only a template over bare columns, see there.
        rebuiltOver(te, clustering(positionSet.head))
      case (_, positionSet) => clustering(positionSet.head)
    }
    // The child re-shuffled onto this layout may hold keys outside the declared set, so every
    // partitioning produced here carries the marker (see the `@param`). Only the shuffle loop
    // reaches this call, and it carries no same-domain subset proof, so marking is sound; it is
    // conservative where the child's keys are in fact a known subset (identity key [1] inside
    // declared [1, 2]), a precision this path does not attempt.
    KeyedPartitioning(
      newExpressions, partitioning.partitionKeys, partitioning.isGrouped,
      mayContainUnknownPartitionKeys = true)
  }
}

case class ShufflePartitionIdPassThroughSpec(
    partitioning: ShufflePartitionIdPassThrough,
    distribution: ClusteredDistribution) extends ShuffleSpec {

  /**
   * A sequence where each element is a set of positions of the partition key to the cluster
   * keys. Similar to HashShuffleSpec, this maps the partitioning expression to positions
   * in the distribution clustering keys.
   */
  lazy val keyPositions: mutable.BitSet = {
    val distKeyToPos = mutable.Map.empty[Expression, mutable.BitSet]
    distribution.clustering.zipWithIndex.foreach { case (distKey, distKeyPos) =>
      distKeyToPos.getOrElseUpdate(distKey.canonicalized, mutable.BitSet.empty).add(distKeyPos)
    }
    distKeyToPos.getOrElse(partitioning.expr.child.canonicalized, mutable.BitSet.empty)
  }

  override def isCompatibleWith(other: ShuffleSpec): Boolean = other match {
    case SinglePartitionShuffleSpec =>
      partitioning.numPartitions == 1
    case otherPassThroughSpec @ ShufflePartitionIdPassThroughSpec(
        otherPartitioning, otherDistribution) =>
      // As ShufflePartitionIdPassThrough only allows a single expression
      // as the partitioning expression, we check compatibility as follows:
      // 1. Same number of clustering expressions
      // 2. Same number of partitions
      // 3. each partitioning expression from both sides has overlapping positions in their
      //    corresponding distributions.
      distribution.clustering.length == otherDistribution.clustering.length &&
      partitioning.numPartitions == otherPartitioning.numPartitions && {
        val otherKeyPositions = otherPassThroughSpec.keyPositions
        keyPositions.intersect(otherKeyPositions).nonEmpty
      }
    case ShuffleSpecCollection(specs) =>
      specs.exists(isCompatibleWith)
    case _ =>
      false
  }

  // We don't support creating partitioning for ShufflePartitionIdPassThrough.
  override def canCreatePartitioning: Boolean = false

  override def numPartitions: Int = partitioning.numPartitions
}

case class ShuffleSpecCollection(specs: Seq[ShuffleSpec]) extends ShuffleSpec {
  override def isCompatibleWith(other: ShuffleSpec): Boolean = {
    specs.exists(_.isCompatibleWith(other))
  }

  override def canCreatePartitioning: Boolean =
    specs.exists(_.canCreatePartitioning)

  override def createPartitioning(clustering: Seq[Expression]): Partitioning = {
    // as we only consider # of partitions as the cost now, it doesn't matter which one we choose
    // since they should all have the same # of partitions.
    require(specs.map(_.numPartitions).toSet.size == 1, "expected all specs in the collection " +
      "to have the same number of partitions")
    specs.head.createPartitioning(clustering)
  }

  override def numPartitions: Int = {
    require(specs.nonEmpty, "expected specs to be non-empty")
    specs.head.numPartitions
  }
}
