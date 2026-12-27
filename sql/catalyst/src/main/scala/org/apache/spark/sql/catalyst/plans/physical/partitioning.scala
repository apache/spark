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

import java.util.concurrent.ConcurrentHashMap

import scala.annotation.tailrec
import scala.collection.immutable.BitSet
import scala.collection.mutable
import scala.util.Success

import org.apache.spark.{SparkException, SparkUnsupportedOperationException}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.NormalizeFloatingNumbers
import org.apache.spark.sql.catalyst.plans.QueryPlan
import org.apache.spark.sql.catalyst.util.{truncatedString, InternalRowComparableWrapper, UnsafeRowUtils}
import org.apache.spark.sql.connector.catalog.functions.Reducer
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, DataType, DecimalType, DoubleType, FloatType, IntegerType, IntegralType, LongType, UserDefinedType}
import org.apache.spark.util.TransientBestEffortLazyVal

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
 * @param allowNullKeySpreading When true, the default partitioning may spread rows whose
 *                              clustering keys contain NULL values. This is a permission for
 *                              consumers that do not require NULL-key co-location; ordinary
 *                              [[HashPartitioning]] can still satisfy this distribution.
 */
case class ClusteredDistribution(
    clustering: Seq[Expression],
    requireAllClusterKeys: Boolean = SQLConf.get.getConf(
      SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_DISTRIBUTION),
    requiredNumPartitions: Option[Int] = None,
    allowNullKeySpreading: Boolean = false) extends Distribution {
  require(
    clustering != Nil,
    "The clustering expressions of a ClusteredDistribution should not be Nil. " +
      "An AllTuples should be used to represent a distribution that only has " +
      "a single partition.")

  override def createPartitioning(numPartitions: Int): Partitioning = {
    assert(requiredNumPartitions.isEmpty || requiredNumPartitions.get == numPartitions,
      s"This ClusteredDistribution requires ${requiredNumPartitions.get} partitions, but " +
        s"the actual number of partitions is $numPartitions.")
    if (allowNullKeySpreading) {
      NullAwareHashPartitioning(clustering, numPartitions)
    } else {
      HashPartitioning(clustering, numPartitions)
    }
  }

  /**
   * Checks if `expressions` match all `clustering` expressions in the same ordering.
   *
   * This is the `requireAllClusterKeys` half on its own. A `Partitioning` whose whole test is the
   * flag asks `matchesClusterKeys` instead, which composes this with the other half.
   */
  def areAllClusterKeysMatched(expressions: Seq[Expression]): Boolean =
    expressions.corresponds(clustering)(_.semanticEquals(_))

  /**
   * Whether `expressions` are what this distribution asks a partitioning to be partitioned on:
   * exactly the cluster keys in the same order when `requireAllClusterKeys` is set, and otherwise
   * every expression naming one of them.
   *
   * This is the whole test for the five `satisfies0` implementations that ask it, so those read it
   * rather than branching on the flag. It is not the whole of what the flag governs:
   * `KeyedPartitioning` reads it in `keysSatisfy` and again in `subsetProjectablePositions`,
   * where the other branch is about projecting keys down to the cluster keys rather than about
   * naming them. Do not fold those into this.
   */
  def matchesClusterKeys(expressions: Seq[Expression]): Boolean =
    if (requireAllClusterKeys) areAllClusterKeysMatched(expressions)
    else expressions.forall(isClusterKey)

  /** Whether `e` is one of the cluster keys. */
  def isClusterKey(e: Expression): Boolean = clustering.exists(_.semanticEquals(e))

  /** Whether every cluster key is named by one of `expressions`. */
  def allClusterKeysAmong(expressions: Iterable[Expression]): Boolean =
    clustering.forall(key => expressions.exists(_.semanticEquals(key)))

  /**
   * The positions each clustering key occupies, keyed by its canonical form. A key may repeat,
   * e.g. [a, b, b]. Read-only: the sets are shared and must not be mutated.
   *
   * Shared by the shuffle specs, so the reference form, the identity form and a transform argument
   * compare keys by one rule.
   */
  private[sql] lazy val clusteringKeyPositions: Map[Expression, BitSet] = {
    val positions = mutable.Map.empty[Expression, BitSet]
    clustering.zipWithIndex.foreach { case (key, i) =>
      positions.update(key.canonicalized,
        positions.getOrElse(key.canonicalized, BitSet.empty) + i)
    }
    positions.toMap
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

  def areAllClusterKeysMatched(expressions: Seq[Expression]): Boolean =
    expressions.corresponds(ordering)((e, o) => e.semanticEquals(o.child))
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
          expressions.corresponds(h.expressions)(_.semanticEquals(_))
        case c: ClusteredDistribution =>
          c.matchesClusterKeys(expressions)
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

  override def createShuffleSpec(distribution: ClusteredDistribution): HashShuffleSpec =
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

/**
 * Represents a hash partitioning for equi-join inputs where rows with a NULL join key do not need
 * to be co-located. Non-NULL join keys preserve the same partitioning contract as
 * [[HashPartitioning]], while rows with any NULL join key may be spread across partitions. As a
 * result, this partitioning intentionally does not satisfy a strict [[ClusteredDistribution]].
 */
case class NullAwareHashPartitioning(expressions: Seq[Expression], numPartitions: Int)
  extends HashPartitioningLike {

  override def satisfies0(required: Distribution): Boolean = {
    (required match {
      case UnspecifiedDistribution => true
      case AllTuples => numPartitions == 1
      case _ => false
    }) || {
      // Stateful operators require strict NULL-key co-location and therefore cannot consume
      // null-aware hash partitioning as a compatible clustered layout.
      required match {
        case c: ClusteredDistribution if c.allowNullKeySpreading =>
          c.matchesClusterKeys(expressions)
        case _ => false
      }
    }
  }

  override def createShuffleSpec(distribution: ClusteredDistribution): NullAwareHashShuffleSpec =
    NullAwareHashShuffleSpec(this, distribution)

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): NullAwareHashPartitioning =
    copy(expressions = newChildren)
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
 * Represents a null-aware hash partitioning whose reducer ranges have been coalesced into fewer
 * partitions. It preserves the same relaxed NULL-key co-location contract as
 * [[NullAwareHashPartitioning]].
 */
case class CoalescedNullAwareHashPartitioning(
    from: NullAwareHashPartitioning,
    partitions: Seq[CoalescedBoundary]) extends HashPartitioningLike {

  override def expressions: Seq[Expression] = from.expressions

  override def satisfies0(required: Distribution): Boolean = {
    (required match {
      case UnspecifiedDistribution => true
      case AllTuples => numPartitions == 1
      case _ => false
    }) || {
      required match {
        case c: ClusteredDistribution if c.allowNullKeySpreading =>
          c.matchesClusterKeys(expressions)
        case _ => false
      }
    }
  }

  override def createShuffleSpec(distribution: ClusteredDistribution): ShuffleSpec =
    CoalescedHashShuffleSpec(from.createShuffleSpec(distribution), partitions)

  override val numPartitions: Int = partitions.length

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): CoalescedNullAwareHashPartitioning =
    copy(from = from.copy(expressions = newChildren))
}

// Describes why a keyed layout reports repeated partition keys on purpose, rather than leaving them
// for the grouping node that would settle them.
sealed trait UngroupingOrigin

// One side of a partially clustered alignment: it keeps its splits and spreads them across the
// slots its key is expected in.
case object SPLIT_FOR_JOIN extends UngroupingOrigin

// The other side of that alignment: it repeats each key's whole group in every slot of it.
case object REPLICATED_FOR_JOIN extends UngroupingOrigin

// A spread an operator's ordering requirement is read through, which pairs with nothing.
case object SPLIT_FOR_ORDERING extends UngroupingOrigin

/**
 * Why a layout may hold rows whose key it does not declare, and what became of the hash routing
 * that placed them. `KeyGroupedPartitioner` routes such a row by
 * `nonNegativeMod(key.hashCode, numPartitions)`, so a marked layout co-locates whole keys, never a
 * subset of their columns. Non-identity regrouping and `toGrouped` lose routing, as does
 * concatenation with duplicate keys or multiple nonempty legs. Combining different origins also
 * records `ROUTING_LOST`.
 * Key-rewriting projections and reductions cannot retain a marked keyed claim.
 */
sealed trait UnknownKeysOrigin

// An undeclared row sits at `nonNegativeMod(key.hashCode, numPartitions)`; the relation holds.
case object HASH_ROUTING extends UnknownKeysOrigin

// The layout no longer guarantees the hash-index relation; full-key grouping remains possible.
case object ROUTING_LOST extends UnknownKeysOrigin

/**
 * The physical layout of the partitions a [[KeyedPartitioning]] describes, which is everything
 * about them except the expressions naming them.
 *
 * The members of a [[PartitioningCollection]] name one layout with their own expressions, so they
 * share this object by reference, and that reference is what the collection checks. Holding the
 * shared part in one value is what makes that check complete: before it, the members were compared
 * field by field and `isGrouped` was left out, so two of them could disagree about whether the keys
 * they share are unique.
 *
 * @param partitionKeys One key row per partition, wrapped for comparison and grouping. Typically in
 *                      sorted order when produced by a data source or `GroupPartitionsExec`. A
 *                      projection can leave them unsorted, and so can an alignment to another
 *                      order, which `KeyedPartitioning.groupedKeyRowOrdering` lists. May contain
 *                      duplicates while ungrouped. Driver-side only.
 * @param dataTypes The types the keys are compared at, one per partition expression, which is
 *                  `InternalRowComparableWrapper.comparableTypes` of the types they were computed
 *                  from. Held rather than read off a key row, because a layout with no partition
 *                  left still describes a key space: a reduce lands its keys in a space the
 *                  transforms it came from do not name, and there may be no row left to read
 *                  (SPARK-59176). Serialized, unlike the rows.
 * @param isGrouped Whether the key rows are unique. Computed when a layout is first built, then
 *                  carried, to avoid walking the keys again.
 * @param isCollapsed Whether a projection or a reduction mapped keys that were distinct in the
 *                    partitioning this layout was derived from onto the same key, so one key here
 *                    can stand for several of the original ones. Sticky. See
 *                    [[KeyedPartitioning]]'s "Key Collapse" for what it gates and how it travels.
 * @param unknownKeysOrigin Whether the data may contain rows whose partition key is not among the
 *                           declared `partitionKeys`, and whether the layout still says where they
 *                           sit. `None` when every row's key is declared. See
 *                           [[UnknownKeysOrigin]]. `KeyGroupedPartitioner` routes such rows by a
 *                           deterministic hash when a side is re-shuffled onto this partitioning
 *                           (see `KeyedShuffleSpec.createPartitioning`), so co-location holds for
 *                           whole keys only: two marked partitionings declaring the same keys in
 *                           the same order and still routing by that hash still pair (equal
 *                           undeclared keys hash to the same partition), but a row of an undeclared
 *                           key sits in the partition of some other declared key and need not be
 *                           co-located with rows sharing only a subset of its columns.
 *                           `satisfies` and `KeyedShuffleSpec` therefore accept a marked
 *                           partitioning only for full-key clustering, never for a subset of its
 *                           partition columns and never for a global ordering across several
 *                           partitions. Two carry rules:
 *                           (1) key-rewriting projections and reductions drop the marked claim.
 *                           A union retains it only when the legs prove full-key grouping remains
 *                           possible, without adding keys beyond the marked declaration. Hash
 *                           routing survives only a grouped concatenation with at most one nonempty
 *                           leg; other concatenations and non-identity regrouping lose routing;
 *                           (2) state agreement comes free with the layout, since the members of a
 *                           [[PartitioningCollection]] share it by reference and
 *                           `fromPartitionings` merges one canonical layout, so consumers may read
 *                           any member. `ShuffledJoin` clears the marker where a join filters the
 *                           marked side's undeclared rows: its `InnerLike` arm when marked and
 *                           unmarked inputs meet, and its `LeftSemi` arm on the left, with the
 *                           unmarked right as the witness. That is precision, not the guarantee:
 *                           without the `InnerLike` half the merge would spread the spurious
 *                           state onto the accurate side; the `LeftSemi` half only drops a
 *                           marker the filtered output cannot back.
 * @param ungroupingOrigin Why the keys repeat on purpose, when a producer built them that way
 *                         rather than leaving them for the grouping node that would settle them.
 *                         A clustering refuses an ungrouped layout whatever this says: on its
 *                         own such a layout never holds a key's rows together. The two
 *                         alignment roles are read only where a pair is judged
 *                         (`KeyedPartitioning.pairsUngrouped`). An ordering pairs nothing,
 *                         which `None` and [[SPLIT_FOR_ORDERING]] answer.
 *                         See [[UngroupingOrigin]].
 */

case class KeyLayout(
    @transient partitionKeys: Seq[InternalRowComparableWrapper],
    dataTypes: Seq[DataType],
    isGrouped: Boolean,
    isCollapsed: Boolean,
    unknownKeysOrigin: Option[UnknownKeysOrigin] = None,
    ungroupingOrigin: Option[UngroupingOrigin] = None) {

  // The rows carry the types they are compared at, so the pair is checked against itself rather
  // than argued about. One row is enough: a layout's rows come from one wrapper factory, and the
  // sites that put rows of several layouts in one list compare the types first.
  require(partitionKeys.isEmpty || partitionKeys.head.dataTypes == dataTypes,
    s"A KeyLayout's dataTypes ($dataTypes) must be the types its keys are compared at " +
      s"(${partitionKeys.head.dataTypes})")

  def mayContainUnknownPartitionKeys: Boolean = unknownKeysOrigin.isDefined

  /**
   * Whether an undeclared row still sits at `nonNegativeMod(key.hashCode, numPartitions)`. A
   * marked layout answers true only while its key list is the one the data was routed over; every
   * carrier that changes the list records `ROUTING_LOST` instead.
   */
  def unknownKeysRouted: Boolean = unknownKeysOrigin.forall(_ == HASH_ROUTING)

  /** The unknown-keys state after a change that moved the keys, which gives the routing up. */
  def unknownKeysRoutingLost: Option[UnknownKeysOrigin] =
    unknownKeysOrigin.map(_ => ROUTING_LOST)

  /**
   * Whether this layout and `other` can pair index by index as far as their undeclared rows go.
   * That holds unless both are marked, and for two marked layouts only while both still route
   * those rows by the hash, so that the rows of one undeclared key sit at the same index on both.
   * It does not compare the keys. The index claim also needs both to declare the same keys in the
   * same order, which each caller checks on its own.
   */
  def routesUndeclaredRowsWith(other: KeyLayout): Boolean =
    !(mayContainUnknownPartitionKeys && other.mayContainUnknownPartitionKeys) ||
      (unknownKeysRouted && other.unknownKeysRouted)

  /**
   * Whether `other` describes the same partition keys as this layout, which is the question every
   * caller comparing two layouts' keys is asking.
   *
   * The types are asked as well as the rows, because `InternalRowComparableWrapper.equals` compares
   * them first and **two empty key lists compare equal whatever they describe**. Without the type
   * clause a join between two sides whose partitions were all pruned would call two different key
   * spaces one layout, and `ShuffledJoin.outputPartitioning` would then report both as alternative
   * descriptions of it. Where a key row exists the type clause is implied.
   *
   * A type list identifies a space only up to the type, so two empty sides whose spaces differ but
   * share a type pair anyway, e.g. `identity(id INT)` against `bucket(4, id INT)`. That residual is
   * a decision, not an oversight: an empty layout holds no row, so every claim over it is vacuous,
   * and a merge that later brings real rows under it rewrites each member's expressions through
   * `reducersBothWays` or a `GroupPartitionsExec` first.
   *
   * `isGrouped` is not part of this, because it follows from the keys: it says they are unique, so
   * two layouts over equal keys cannot answer it differently. `PartitioningCollection
   * .fromPartitionings` still asserts it where it interns a member, as a consistency check on
   * layouts that were built independently.
   */
  def describesSameKeys(other: KeyLayout): Boolean =
    dataTypes == other.dataTypes && partitionKeys == other.partitionKeys

  /**
   * Whether `other` carries the same layout state: whether the keys are unique, whether they were
   * collapsed, and why they repeat. The unknown-keys state is not asked, since it records where
   * rows of an undeclared key were placed rather than how the layout describes its keys.
   */
  def describesSameLayoutState(other: KeyLayout): Boolean =
    isGrouped == other.isGrouped && isCollapsed == other.isCollapsed &&
      ungroupingOrigin == other.ungroupingOrigin
}

/**
 * Represents a partitioning where rows are split across partitions based on transforms defined by
 * `expressions`.
 *
 * == Partition Keys ==
 * A partition key is a property of the partition it belongs to. `partitionKeys(i)` is the constant
 * value that `expressions` takes for every row in partition `i`, so there is one key per partition.
 * Keys may repeat while the partitioning is ungrouped. They become unique once
 * `GroupPartitionsExec` has grouped it.
 *
 * `EnsureRequirements` uses the keys for three things:
 *
 * - Deciding whether the partitioning meets a required distribution, for instance whether a
 *   group-by can run on these partitions as they are.
 * - Pairing up the partitions of two children that hold the same key, which is what lets a join
 *   read both sides without shuffling either.
 * - Laying another child out on these keys, when it cannot pair the partitions up.
 *   `ShuffleExchangeExec` builds a `KeyGroupedPartitioner` from this order, so the shuffled side
 *   lands in the same partitions as the side that declared the keys. This is also why a consumer
 *   must keep the order given here.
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
 *   each partition having a distinct key. A data source can report unique partition keys natively,
 *   or a `GroupPartitionsExec` can coalesce the partitions that share a key.
 *
 * == Distribution Satisfaction and Grouping ==
 * Besides the default `satisfies()`, `KeyedPartitioning` answers a family of questions. They differ
 * `keysMaySatisfy()` is asked from outside the class. The rest build it and `satisfies()` up.
 * A layout a producer left ungrouped says so on the layout itself, and `satisfies()` reads it
 * there (`UngroupingOrigin`).
 *
 * - `keysSatisfy()`: do the keys as they stand co-locate every cluster key, with nothing left for
 *   a node to project away? This is the strict question, and `satisfies()` is it plus `isGrouped`
 *   under a `ClusteredDistribution`, which an ungrouped layout serves only through the pairing
 *   its producer's stamp vouches for (`pairsUngrouped()`), never on its own. Its
 *   `OrderedDistribution` arm is a gate on what may claim a global ordering: an ordering reads
 *   the keys without pairing anything, so settling is not asked, but the keys do have to ascend
 *   (`keysSortedFor()`), and the two pairing roles are refused, built as they are for a
 *   clustering.
 * - `keysCanSatisfy()`: `keysSatisfy()`, or the keys co-locate them after a node has projected
 *   onto `projectablePositions`. Only the subset permission admits the second half:
 *   `spark.sql.sources.v2.bucketing.allowJoinKeysSubsetOfPartitionKeys`.
 * - `mayGroupToSatisfy()`: may `EnsureRequirements` insert a `GroupPartitionsExec` to meet the
 *   distribution? It is asked of non-grouped partitionings only, where such a node coalesces the
 *   duplicate keys. So the answer is `keysCanSatisfy()`, plus whether that coalescing is allowed.
 *   "Key Collapse" below says when it is not.
 * - `keysMaySatisfy()`: the same question for a partitioning that may already be grouped, which is
 *   what `EnsureRequirements` asks. It is `mayGroupToSatisfy()` for a non-grouped one, and
 *   `keysCanSatisfy()` for a grouped one, which has no duplicate keys left for the node to
 *   coalesce, and so nothing for the permission to govern.
 *
 * For `OrderedDistribution`, `GroupPartitionsExec` must also sort the partition keys to meet the
 * ordering requirement.
 *
 * == Key Collapse ==
 * Two things happen to partition keys, and only the first is a loss of granularity:
 *
 * - '''Key collapse''': a projection or a reduction maps two keys that were distinct onto the same
 *   new key. `[(1, 'a'), (1, 'b'), (2, 'c')]` projected onto the first position gives `[1, 1, 2]`,
 *   so three distinct keys became two. `isCollapsed` records this.
 * - '''Grouping''': `GroupPartitionsExec` physically combines the partitions that share a key.
 *   `[1, 1, 2]` becomes `[1, 2]`. `isGrouped` says the keys are unique, not how they became unique.
 *
 * Nothing downstream makes a partitioning finer, so once the flag is set, every partitioning
 * derived from that one inherits it.
 *
 * Whether a grouping needs `allowKeysSubsetOfPartitionKeys` follows from that difference:
 *
 * - '''Grouping without a collapse''' merges only partitions that already shared a key. A source
 *   reporting several splits per key produces those, and so does a union of children whose keys
 *   overlap. A partitioning that went through neither a projection nor a reduction is always in
 *   this case, so no opt-in is needed.
 * - '''Grouping after a collapse''' merges partitions that the finer-grained partitioning held
 *   apart. The two `1` partitions above came from the different keys `(1, 'a')` and `(1, 'b')`, so
 *   the merged partition holds more data than any partition the source declared. This is what the
 *   opt-in exists to gate.
 * - '''Grouping for an `OrderedDistribution`''' is not gated at all. `GroupPartitionsExec` pads
 *   that path out to the expected split counts instead of coalescing, so it merges nothing.
 *
 * A collapsed partitioning is therefore in one of two states, and only the first is gated:
 *
 * - '''Collapsed and ungrouped''': duplicate keys remain, so grouping them would merge partitions
 *   the source held apart. `mayGroupToSatisfy()` refuses a `ClusteredDistribution` unless the
 *   config is on.
 * - '''Collapsed and grouped''': the keys are already unique, so grouping merges nothing and
 *   `satisfies()` accepts a `ClusteredDistribution` whatever the config says. A partitioning
 *   reaches this state by being grouped with the config on, or by having its keys reduced onto a
 *   coarser transform.
 *
 * A collapsed partitioning is still reported as it is. The gate above refuses one route only, and
 * that route is meeting a `ClusteredDistribution` by grouping. It refuses nothing when the operator
 * asks for `UnspecifiedDistribution`, nothing once the keys are unique, and nothing on the path
 * that lays another child out on these keys, which never reads the flag. Which of those applies
 * depends on the required distribution, and the producer of the partitioning does not know it.
 * Reporting `UnknownPartitioning` would give up all of them, and make the plan shape depend on a
 * config.
 *
 * == Key Order ==
 * `partitionKeys` is usually in ascending order, but nothing guarantees it, so a consumer must not
 * assume it. A projection that drops key positions can leave the keys unsorted. So can a
 * `UnionExec` that concatenates its children's keys, and an alignment to another order, which
 * `KeyedPartitioning.groupedKeyRowOrdering` lists. The keys inside a `KeyedShuffleSpec` are not
 * sorted at all.
 *
 * Sorted keys are still worth having. Data sources produce them that way, and `GroupPartitionsExec`
 * sorts while grouping, unless it aligns them to another order. When both sides of a
 * storage-partitioned join report them, `EnsureRequirements` can often match the two sides without
 * inserting an additional `GroupPartitionsExec`.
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
 *   keysSatisfy(ClusteredDistribution(...))      == true       // the keys match
 *   satisfies(ClusteredDistribution(...))        == false      // but they are not unique yet
 *   mayGroupToSatisfy(...)                       == true       // grouping would settle it
 * }}}
 *
 * '''After GroupPartitionsExec''' (grouped):
 * {{{
 *   expressions:                                [years(ts_col)]
 *   partitionKeys:                              [0, 1, 2]      // duplicates removed
 *   numPartitions:                              3
 *   isGrouped:                                  true
 *   keysSatisfy(ClusteredDistribution(...))     == true         // the keys still match
 *   satisfies(ClusteredDistribution(...))       == true         // and now they are unique
 * }}}
 *
 * @param expressions Partition transform expressions (e.g., `years(col)`, `bucket(10, col)`).
 * @param layout The partitions this one describes, which is everything about them except the
 *               expressions naming them. See [[KeyLayout]].
 */
case class KeyedPartitioning(
    expressions: Seq[Expression],
    layout: KeyLayout) extends Expression with Partitioning with Unevaluable {
  override val numPartitions = layout.partitionKeys.length

  def partitionKeys: Seq[InternalRowComparableWrapper] = layout.partitionKeys
  def isGrouped: Boolean = layout.isGrouped
  def isCollapsed: Boolean = layout.isCollapsed
  def mayContainUnknownPartitionKeys: Boolean = layout.mayContainUnknownPartitionKeys
  def unknownKeysOrigin: Option[UnknownKeysOrigin] = layout.unknownKeysOrigin
  def unknownKeysRouted: Boolean = layout.unknownKeysRouted
  def ungroupingOrigin: Option[UngroupingOrigin] = layout.ungroupingOrigin

  /** This partitioning over a changed layout, e.g. `withLayout(_.copy(isGrouped = false))`. */
  def withLayout(f: KeyLayout => KeyLayout): KeyedPartitioning = copy(layout = f(layout))

  override def children: Seq[Expression] = expressions
  override def nullable: Boolean = false
  override def dataType: DataType = IntegerType

  /**
   * Prints the layout as the partition keys followed by the flags and origins. The keys are
   * summarized once they exceed the fields that `maxFields` leaves after the expressions and the
   * trailing fields; when those fields alone exceed the budget, the argument list is truncated
   * from the end as usual. `dataTypes` is left out because its naming is erased, so printing it
   * would put a struct field name into a plan that appears nowhere in the query. The plan string
   * is the only place a reader sees why a marked partitioning still shuffles. Keys print as
   * values, so two keys that `equals` considers equal can print differently, e.g. `'a'` and `'A'`
   * under `UTF8_LCASE`.
   */
  override def toString: String = simpleString(SQLConf.get.maxToStringFields)

  override def simpleString(maxFields: Int): String = {
    val trailing = Seq[Any](isGrouped, isCollapsed) ++ unknownKeysOrigin ++ ungroupingOrigin
    // The keys take the fields that the expressions and the trailing flags leave.
    val keyBudget = maxFields - expressions.size - trailing.size
    val keys = if (keyBudget < 1) {
      Iterator.empty
    } else if (partitionKeys == null) {
      Iterator.single("null")
    } else if (partitionKeys.isEmpty) {
      Iterator.empty
    } else {
      Iterator.single(truncatedString(partitionKeys, "[", ", ", "]", keyBudget))
    }
    val args = expressions.map(_.toString) ++ keys ++ trailing.map(_.toString)
    s"$prettyName" + truncatedString(args, "(", ", ", ")", maxFields)
  }

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): KeyedPartitioning =
    copy(expressions = newChildren)

  /** Need not be what the `partitionKeys` rows hold. See `keyDataTypes`. */
  @transient lazy val expressionDataTypes: Seq[DataType] = expressions.map(_.dataType)

  /**
   * The types the `partitionKeys` rows are compared at, from the layout that carries them. See
   * [[KeyLayout]]'s `dataTypes`. A partitioning whose partitions were all pruned still answers
   * truthfully, which is what lets the SPARK-59176 special case in `EnsureRequirements` go.
   *
   * These are `InternalRowComparableWrapper.comparableTypes`, so the naming is erased: two
   * partitionings whose keys describe one space have one answer here, whatever the columns those
   * keys came from were called.
   *
   * They differ from the `expressionDataTypes` in two ways. The naming is one, since those are not
   * erased. The other is a join that reduced both sides' keys onto a key space no transform names.
   * It leaves a marked expression whose type can be anything, see `expressionsDescribeKeys`. A
   * one-side reduce keeps the two equal up to the naming, because the expression the partitioning
   * then reports is the target transform and `EnsureRequirements` refuses a reducer whose result
   * type disagrees with it.
   *
   * `ShuffleExchangeExec` is the one reader that stays on `expressionDataTypes`. It evaluates the
   * expressions to place the other child's rows, and it runs on executors, where the keys are not
   * available. `expressionsDescribeKeys` is what keeps that site sound.
   */
  def keyDataTypes: Seq[DataType] = layout.dataTypes

  /** Compiled, so it is rebuilt after deserialization rather than sent. */
  @transient lazy val keyRowOrdering =
    KeyedPartitioning.groupedKeyRowOrdering(keyDataTypes)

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
   *
   * This is about the key values. What the reduce landed them on is on the layout, so a marked
   * expression does not have to report it, and `keyDataTypes` needs no exception for one.
   */
  def expressionsDescribeKeys: Boolean = !expressions.exists(TransformExpression.hasReducedKeys)

  /**
   * Projects this partitioning onto the key positions in `positions`, whose order becomes the order
   * of the projected expressions and key fields. The projected `isGrouped` and `isCollapsed` are
   * computed together, because dropping a position can map keys that were distinct here onto the
   * same key. Keeping every position in its original order returns this partitioning without
   * scanning keys. `GroupPartitionsExec` decides the same two answers from the key
   * groups it keeps, so it does not use this.
   */
  def project(positions: Seq[Int]): KeyedPartitioning = {
    if (positions == expressions.indices) {
      this
    } else {
      // One pass answers both questions, walking the projected keys alongside the keys they came
      // from. Two different source keys landing on one projected key is the collapse, and it is
      // also what makes the projected keys non-unique, so the walk stops at the first one. The
      // source keys are never hashed, only compared where a projected key repeats.
      val (projectedDataTypes, projectedKeys) = projectKeys(positions)
      val sourceOf =
        mutable.HashMap.empty[InternalRowComparableWrapper, InternalRowComparableWrapper]
      var collapses = false
      val projectedIter = projectedKeys.iterator
      val sourceIter = partitionKeys.iterator
      while (projectedIter.hasNext && !collapses) {
        val projected = projectedIter.next()
        val source = sourceIter.next()
        sourceOf.put(projected, source) match {
          case Some(previous) if previous != source => collapses = true
          case _ =>
        }
      }
      // A `copy` of the layout rather than a fresh one, so every field this method does not decide
      // is carried, including anything the layout grows later. A marked projection cannot keep
      // co-location: an undeclared row can project to a different key than its partition's label.
      assert(!mayContainUnknownPartitionKeys,
        "A key-dropping projection cannot be applied to a layout that may hold undeclared rows")
      copy(
        expressions = positions.map(expressions),
        layout = layout.copy(
          partitionKeys = projectedKeys,
          dataTypes = projectedDataTypes,
          isGrouped = !collapses && sourceOf.size == projectedKeys.length,
          isCollapsed = isCollapsed || collapses))
    }
  }

  def toGrouped: KeyedPartitioning = {
    // Unique keys need no dedup, only the sort.
    val uniqueKeys = if (isGrouped) partitionKeys else partitionKeys.distinct
    // The keys are unique afterwards, so a reason to be ungrouped has been spent.
    withLayout(_.copy(partitionKeys = uniqueKeys.sorted(keyOrdering), isGrouped = true,
      ungroupingOrigin = None,
      unknownKeysOrigin = layout.unknownKeysRoutingLost))
  }

  /**
   * Projects this partitioning's expressions by selecting only the specified positions.
   * Returns the projected expressions and their data types together with the projected keys.
   */
  def projectKeys(positions: Seq[Int]): (Seq[DataType], Seq[InternalRowComparableWrapper]) =
    KeyedPartitioning.projectKeys(partitionKeys, keyDataTypes, positions)

  /**
   * The counts `numPartitionsProjectedOn` has already worked out, by position set.
   *
   * Kept on the partitioning rather than at a caller because there is no one caller: `satisfies`
   * asks this question, and the planner, `ValidateRequirements` and every `AQEShuffleReadRule`
   * application all ask `satisfies` of the same partitioning. The partitioning is immutable and the
   * answer depends only on the keys and the position set, so the cache cannot go stale.
   *
   * Not a constructor field, so it stays out of the product and leaves equality, `hashCode` and
   * canonicalization alone. The map is built on first use, and on the default configuration nothing
   * asks a narrowing question at all, since `subsetProjectablePositions` requires
   * `spark.sql.sources.v2.bucketing.allowJoinKeysSubsetOfPartitionKeys`.
   *
   * [[TransientBestEffortLazyVal]] because a Scala 2 `lazy val` locks the instance to initialize
   * it, and this is read from whichever thread is planning or validating.
   */
  private val projectedPartitionCounts =
    new TransientBestEffortLazyVal[ConcurrentHashMap[BitSet, java.lang.Integer]](
      () => new ConcurrentHashMap[BitSet, java.lang.Integer]())

  /**
   * The number of partitions a `GroupPartitionsExec` projecting these keys to `positions` would
   * leave, which is the number of distinct projected keys. Every position has to be in range, as
   * it must be for `project` and `projectKeys`, and a [[BitSet]] keeps them distinct. The order it
   * puts them in does not matter here, since only the count is asked for.
   *
   * A projection that keeps every position is the identity on the key values, so it needs no
   * projected rows at all, and that case is answered before the memo is touched. The rest allocate
   * a row per partition and hash it with an uncached `hashCode`, which makes this the expensive
   * question to ask of a partitioning, so the answer is kept (see `projectedPartitionCounts`).
   */
  def numPartitionsProjectedOn(positions: BitSet): Int = {
    if (positions.size < expressions.length) {
      projectedPartitionCounts.apply().computeIfAbsent(positions,
        _ => projectKeys(positions.toSeq)._2.distinct.size)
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

  /**
   * The ordering `o` reads these keys at, shared by `keysSortedFor` and
   * `EnsureRequirements.resolveChild`, which sorts the expected keys with it.
   *
   * A key row holds the values of the partition expressions, so sort order `i` reads field `i` of
   * the row, at the type the row holds it. Binding the ordering to the expressions' references
   * instead would evaluate them once more on the key rows, which is right only while every
   * partition expression is a bare column: a join can report the other side's join key, e.g.
   * `100 - b`, and the keys hold that expression's values rather than `b`'s. Both callers ask
   * after `keysSatisfy`'s `OrderedDistribution` arm, which admits a layout only while its
   * expressions are the ordering's, position by position
   * (`OrderedDistribution.areAllClusterKeysMatched`), and `resolveChild` asserts that it holds.
   */
  private[sql] def keyOrderingFor(
      o: OrderedDistribution): Ordering[InternalRowComparableWrapper] =
    RowOrdering.create(
      o.ordering.zip(keyDataTypes).zipWithIndex.map { case ((order, dataType), i) =>
        order.copy(child = BoundReference(i, dataType, nullable = true),
          sameOrderExpressions = Seq.empty)
      },
      Nil).on((t: InternalRowComparableWrapper) => t.row)

  /**
   * Whether the keys ascend in the sequence `o` reads them: the half of an ordering claim the
   * key space does not carry. A grouped layout's keys are usually sorted (`toGrouped` and the
   * sources sort with `groupedKeyRowOrdering`). A one-side shuffle onto a union's key order, or a
   * join aligned to a marked side's declared order, leaves them unsorted, and an ungrouped layout
   * has no producer that sorted it. So this check is what keeps `satisfies` from answering for a
   * layout that cannot back the answer. `EnsureRequirements.resolveChild` asks the same
   * question to decide keep-versus-spread, on this same construction. An empty zip is
   * vacuously sorted, the answer for a single key.
   */
  private[sql] def keysSortedFor(o: OrderedDistribution): Boolean = {
    val keyOrdering = keyOrderingFor(o)
    partitionKeys.zip(partitionKeys.drop(1)).forall { case (k1, k2) => keyOrdering.lteq(k1, k2) }
  }

  override def satisfies0(required: Distribution): Boolean = required match {
    // An ordering reads the keys without pairing partitions, so settling them is not what it
    // asks: an ungrouped layout answers it on the keys alone, whether a producer stamped it for
    // the ordering or nothing stamped it at all. The keys, though, have to ascend, and no
    // producer vouches for that on an unstamped layout, so the check is here. The two pairing
    // roles answer no: they were built for a clustering, not for an ordering.
    case o: OrderedDistribution =>
      super.satisfies0(o) ||
        (ungroupingOrigin.forall(_ == SPLIT_FOR_ORDERING) &&
          keysSatisfy(o) && keysSortedFor(o))
    // A clustering asks that rows sharing a cluster key share a partition, which an ungrouped
    // layout never gives on its own. Not even an alignment side: its claim is about the pair it
    // was built for, read where a pair is judged (`pairsUngrouped`) and not here.
    case _ =>
      super.satisfies0(required) || (isGrouped && keysSatisfy(required))
  }

  /**
   * Whether this layout may pair as it stands despite being ungrouped: a producer stamped it as
   * one side of an alignment, and the pairing being judged is the one the stamp vouches for. The
   * caller holds the other side, and `KeyedShuffleSpec.isCompatibleWith` is where the two roles
   * are asked to complement. `satisfies` refuses this layout, and rightly so: on its own it does
   * not hold a key's rows together, so every consumer but that pairing needs the node that
   * settles it. The count is asked here as it is asked there, since this is an admission of the
   * member as it stands.
   */
  private[sql] def pairsUngrouped(required: ClusteredDistribution): Boolean =
    ungroupingOrigin.exists(r => r == SPLIT_FOR_JOIN || r == REPLICATED_FOR_JOIN) &&
      required.requiredNumPartitions.forall(_ == numPartitions) &&
      keysSatisfy(required)

  /**
   * The positions of the partition expressions that cover a cluster key of `required`. A
   * projection keeps only those that are also functions of the cluster keys, see
   * `projectablePositions`. An expression covers one in three ways:
   *
   *  - one of its *references* covers a cluster key (`KeyedPartitioning.coversKey`), as a
   *    `bucket(4, a)` covers `a` unless equal values of `a` can be stored differently, and as a
   *    field `st.a` as a key of its own covers `st`;
   *  - the expression *itself* is a cluster key, as a `years(ts)` under a clustering that names
   *    `years(ts)` rather than `ts`;
   *  - the argument of its transform is a cluster key that stores equal values alike, as a
   *    `bucket(4, b + c)` covers `b + c` (`transformArgument`).
   *
   * `EnsureRequirements.resolveKeyedPartitioning`, `reportedSpecOf` and `keysSatisfy` read
   * `projectablePositions`, which filters these through `isFunctionOfClusterKeys`, so the
   * predicate deciding whether a projection is needed and the one choosing the positions to
   * project onto cannot drift apart. `KeyedPartitioning.createShuffleSpec` is narrower: a shuffle
   * template places the identity form, a reference-form transform over bare columns, or a
   * transform-argument position, so a position that covers a key in none of those forms is
   * dropped there. `isKeyCompatible`, which pairs positions, does not read this set: its reference
   * clause asks the reference form alone (`KeyedShuffleSpec.coveringPositions`), and its argument
   * clause asks `transformArgument`.
   *
   * Not the same question as `KeyedShuffleSpec.keyPositions`, and the two must not be merged. That
   * one answers, per expression, which cluster key the expression is a function *of*. That is
   * what `KeyedShuffleSpec.createPartitioning` needs for a reference-form transform, since it
   * rebuilds the expression over the other side's clustering with
   * `rebuiltOver(te, clustering(keyPositions(i).head))`. Handing it the second form above would
   * rebuild a `years(ts)` clustered on `years(ts)` as `years(years(ts))`; an identity-form
   * position takes the other child's key instead, and a transform-argument position replaces the
   * transform's argument with that key (`KeyedShuffleSpec.templateFor`). The two agree where an
   * expression's single reference is a cluster key that it covers. The identity form and a
   * transform argument widen this set; a template places the identity form that `canPairAsItsKey`
   * accepts, a reference-form transform over bare columns, or a transform-argument form whose
   * transform takes the cluster key as its argument, so `createShuffleSpec` projects onto
   * `KeyedShuffleSpec.templatePositions` instead, those of them that `projectablePositions`
   * keeps. And `keyPositions` maps a function of a key whose equal values are stored differently,
   * e.g. a bucket of a collated column, to that key, while this set does not count the position
   * for that key, since such a function can split rows that share the key
   * (`KeyedPartitioning.coversKey`). It can still count the position for another key, one that the
   * transform's argument is.
   */
  def positionsCoveringClusterKeys(required: ClusteredDistribution): BitSet =
    expressions.zipWithIndex.collect {
      case (e, i) if required.isClusterKey(e) ||
          KeyedPartitioning.coversByReference(required, e) ||
          transformArgument(e, required).isDefined => i
    }.to(BitSet)

  /**
   * The argument of the transform at this position, when that argument is a cluster key of
   * `required`, e.g. `b + c` for `bucket(4, b + c)` under a clustering on `b + c`, or
   * `cast(b AS BIGINT)` for `bucket(4, cast(b AS BIGINT))` under one on `cast(b AS BIGINT)`.
   *
   * The reference form (`KeyedShuffleSpec.keyPositions`) maps a single column, so it misses these,
   * and they are not the identity form either: the key is the transform's argument rather than the
   * expression itself. The transform has to take a single argument, since a function of several
   * arguments is not a function of either one alone.
   *
   * The transform computes from the argument as stored, so the argument has to store the values
   * its type deems equal alike (`KeyedPartitioning.argumentStoresEqualValuesAlike`): a
   * `bucket(n, s)` clustered on a collated `s`, or one on a `DOUBLE` key, would split 'A' from
   * 'a', or `0.0` from `-0.0`, so it is not taken (SPARK-62150).
   */
  private[physical] def transformArgument(
      e: Expression,
      required: ClusteredDistribution): Option[Expression] = e match {
    case t: TransformExpression
        if t.deterministic && t.children.size == 1 && required.isClusterKey(t.children.head) &&
          KeyedPartitioning.argumentStoresEqualValuesAlike(t.children.head) =>
      Some(t.children.head)
    case _ => None
  }

  /**
   * Whether these keys meet the V2 co-partition key requirement
   * (`spark.sql.sources.v2.bucketing.requireAllClusterKeysForCoPartition.enabled`), which a layout
   * that a co-partitioned operator runs on has to meet. With the requirement on, every cluster key
   * of `required` must be covered by some partition expression, in any order: as the expression
   * itself, as its single reference, or as the argument its transform is applied to
   * (`transformArgument`).
   * `mayCoPartition`, which the pairing asks of a child's layout and of a projected one, and
   * `KeyedShuffleSpec.canCreatePartitioning` both ask it, so the config and the rule stay one rule
   * rather than two spellings.
   *
   * Only an expression over a single column covers that column by reference. A transform whose
   * argument is a cluster key covers that key, e.g. `bucket(4, b + c)` covers `b + c`, see
   * `transformArgument`; an expression that *is* a cluster key covers it itself, whatever its
   * arity. One over several columns that is neither, e.g. `b + c` itself under a clustering on
   * its columns, maps to no position (`KeyedShuffleSpec.keyPositions`), so its columns are not
   * covered that way. Unlike `positionsCoveringClusterKeys`, this counts the expression itself,
   * the single reference of an expression over one column, and the transform's argument; it does
   * not count any reference (`exists`) of an expression over several columns. Coverage is not
   * pairing: an expression that is a key but that `canPairAsItsKey` refuses still covers it here,
   * so a spec can be built and offered for it, but the identity form turns it away where the spec
   * is used: `areKeysCompatible`, which both `isCompatibleWith` and the storage-partitioned
   * join's pair check ask, does not pair it through `pairsAsItsKey`, and `canCreatePartitioning`
   * does not take it as a template. Nor is the single reference asked whether it covers its key
   * (`KeyedPartitioning.coversKey`), so a bucket of a collated column counts for that column here,
   * though `createShuffleSpec` projects it away where another position can be projected onto, and
   * `KeyedShuffleSpec.isKeyCompatible` does not pair on it; `mayCoPartition` asks this of a
   * projected side too.
   */
  def meetsCoPartitionKeyRequirement(required: ClusteredDistribution): Boolean =
    !SQLConf.get.v2BucketingRequireAllClusterKeysForCoPartition ||
      required.allClusterKeysAmong(expressions.flatMap { e =>
        Seq[Expression](e) ++
          (if (e.references.size == 1) e.references.toSeq else Nil) ++
          transformArgument(e, required).toSeq
      })

  /**
   * Whether `e` is a function of the cluster keys alone: it is a key itself, every reference it
   * has is a key, or it takes a cluster key as the transform's argument (`transformArgument`), as
   * `bucket(4, b + c)` does under a clustering on `b + c`.
   *
   * The sibling of `positionsCoveringClusterKeys`: this asks whether an expression is a function
   * of the cluster keys, that one whether its position carries one. A `bucket(4, b, c)` over a
   * clustering naming `b` alone carries a cluster key, yet two rows sharing `b` land in different
   * buckets when their `c` differs, so it is not a function of the cluster keys.
   *
   * Rows that share a cluster key have equal values of it, while a function of it computes from
   * the value as stored, so a reference counts only if what the expression reads of it stores
   * equal values alike (`KeyedPartitioning.coversKey`), and a transform's argument only if it does
   * (`transformArgument`).
   *
   * `projectablePositions` keeps a position only when this holds for its expression, so keeping
   * a position cannot split the rows that share a cluster key; dropping a position cannot either.
   */
  private def isFunctionOfClusterKeys(
      e: Expression,
      required: ClusteredDistribution): Boolean =
    required.isClusterKey(e) ||
      e.references.forall(KeyedPartitioning.coversKey(required, e)) ||
      transformArgument(e, required).isDefined

  /**
   * The positions of `positionsCoveringClusterKeys` whose expression is a function of the cluster
   * keys alone. A covering position can still read a non-key column, e.g. `bucket(4, x + y)` under
   * a clustering on `x` and `b`: keeping it would split rows sharing `x` and `b`, so a projection
   * drops it. The result can be empty.
   *
   * Shared by `subsetProjectablePositions`, `EnsureRequirements.resolveKeyedPartitioning` and
   * `reportedSpecOf`, so the planner, its `GroupPartitionsExec` and a reported spec project onto
   * the same positions. `createShuffleSpec` projects onto those of them that a shuffle template
   * places (`KeyedShuffleSpec.templatePositions`).
   */
  private[sql] def projectablePositions(
      required: ClusteredDistribution): BitSet = {
    val positions = positionsCoveringClusterKeys(required)
    positions.filter(i => isFunctionOfClusterKeys(expressions(i), required))
  }

  /**
   * The positions a subset projection may keep under the current configuration, or `None` when
   * the subset permission does not apply or `projectablePositions` is empty.
   *
   * Only `spark.sql.sources.v2.bucketing.allowJoinKeysSubsetOfPartitionKeys` permits it, and a
   * marked layout cannot survive it, since the projection coarsens the declared set the out-of-set
   * routing speaks for (see the `@param`). Whole keys co-locate there and subsets do not, so a
   * window or aggregate keyed on a strict subset of the partition columns must still shuffle.
   * Only the positions that survive have to be sound: a dropped expression cannot split the rows
   * that share a key, and a kept one is a function of the cluster keys, so it cannot either.
   *
   * Read by `keysSatisfy` and `keysCanSatisfy`, which is the point. They ask different things once
   * the projection is permitted, so the permission has to be one rule rather than two spellings.
   */
  private def subsetProjectablePositions(required: ClusteredDistribution): Option[BitSet] = {
    if (!required.requireAllClusterKeys && !mayContainUnknownPartitionKeys &&
        SQLConf.get.v2BucketingAllowKeysSubsetOfPartitionKeys) {
      val positions = projectablePositions(required)
      Option.when(positions.nonEmpty)(positions)
    } else {
      None
    }
  }

  /**
   * The strict question of the family the class doc lists, for a [[ClusteredDistribution]]. `true`
   * only when the keys as they stand co-locate every cluster key, with no projection left for a
   * `GroupPartitionsExec` to perform. It says nothing about duplicate keys, which such a node also
   * coalesces, so an admitted layout can still need one: `satisfies` adds `isGrouped` on top.
   *
   * Two ways to be true. Every partition expression is a function of cluster keys alone, so
   * nothing needs projecting. Or one is not, in which case the projection that drops it may still
   * merge no partition, and then rows sharing a cluster key already sit on one partition. The
   * second is the only branch that reads a partition key, and only
   * `spark.sql.sources.v2.bucketing.allowJoinKeysSubsetOfPartitionKeys` admits it, so the ordinary
   * configuration answers structurally.
   *
   * The strictness claim stops at [[ClusteredDistribution]]. The [[OrderedDistribution]] arm is a
   * local gate on what may claim a global ordering at all, and it does not read the key order, so a
   * side whose keys run the wrong way still answers `true` here. `EnsureRequirements.resolveChild`
   * is what compares the keys against the required ordering and builds the sorting node, and it has
   * to stay: nothing below tells it the keys are already in order.
   */
  private def keysSatisfy(required: Distribution): Boolean = {
    required match {
      case c: ClusteredDistribution =>
        if (c.requireAllClusterKeys) {
          // Checks whether this partitioning is partitioned on exactly same clustering keys of
          // `ClusteredDistribution`.
          c.areAllClusterKeysMatched(expressions)
        } else {
          expressions.forall(isFunctionOfClusterKeys(_, c)) ||
            subsetProjectablePositions(c).exists(numPartitionsProjectedOn(_) == numPartitions)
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

  /**
   * Either way of co-locating the cluster keys, with or without a projection.
   *
   * The projection is asked first because it is structural, while `keysSatisfy` may read the
   * partition keys to decide whether a projection would merge anything.
   * `subsetProjectablePositions` holds both the permission and the positions it may keep.
   */
  private def keysCanSatisfy(required: Distribution): Boolean = required match {
    case c: ClusteredDistribution =>
      subsetProjectablePositions(c).isDefined || keysSatisfy(required)
    case _ => keysSatisfy(required)
  }

  /**
   * Ask this only of a partitioning that is not grouped, since a grouped one has nothing to
   * coalesce and `keysMaySatisfy` covers both. See the class doc.
   */
  private[sql] def mayGroupToSatisfy(required: Distribution): Boolean = {
    val mayCoalesce = required match {
      case _: ClusteredDistribution =>
        !isCollapsed || SQLConf.get.v2BucketingAllowKeysSubsetOfPartitionKeys
      case _ => true
    }
    // The permission is the cheap half, so it is asked first.
    mayCoalesce && keysCanSatisfy(required)
  }

  /** What `EnsureRequirements` asks. See the class doc. */
  private[sql] def keysMaySatisfy(required: Distribution): Boolean = {
    if (isGrouped) keysCanSatisfy(required) else mayGroupToSatisfy(required)
  }

  /**
   * Whether a storage-partitioned join may be planned on this layout for `required`: it may serve
   * the distribution once grouped (`keysMaySatisfy`) and meets the V2 co-partition key
   * requirement. Asked of a child's layout by `EnsureRequirements.createKeyedShuffleSpecs` and of a
   * projected one by `KeyedShuffleSpec.pairedProjections`, so that a projected side passes the
   * same admission as a child's own layout. Only the coverage requirement can fail there: a
   * projection keeps expressions that are cluster keys or functions of a single one, which
   * `keysMaySatisfy` admits, but dropping a position can leave a cluster key uncovered.
   *
   * The coverage requirement is a comparison of expressions, while `keysMaySatisfy` can end in a
   * projection of the partition keys, so the cheap question is asked first. The requirement is on
   * by default and turns most layouts away.
   */
  private[sql] def mayCoPartition(required: ClusteredDistribution): Boolean =
    meetsCoPartitionKeyRequirement(required) && keysMaySatisfy(required)

  override def createShuffleSpec(distribution: ClusteredDistribution): KeyedShuffleSpec = {
    val result = KeyedShuffleSpec(this, distribution)
    if (SQLConf.get.v2BucketingAllowKeysSubsetOfPartitionKeys) {
      // Project onto the positions a shuffle template can place, see
      // `KeyedShuffleSpec.templatePositions`. Projecting onto every position that merely covers a
      // cluster key would keep a position no template places, and the spec would then not serve
      // as a template at all. Nor is a reference-form template whose reference does not cover its
      // key (`KeyedPartitioning.coversKey`) projected onto, e.g. a bucket of a collated column,
      // since it cannot keep the rows sharing that key together: the positions are the template
      // positions that `projectablePositions` keeps, which are all the others.
      val projectable = projectablePositions(distribution)
      val joinKeyPositions = result.templatePositions.filter(projectable.contains)
      // No position a template can place, so there is nothing to project onto. Projecting onto
      // none would coalesce every partition into one, which is never the answer, and it is the
      // same refusal `EnsureRequirements.resolveKeyedPartitioning` makes for its own caller. A
      // layout whose positions each read a column but none of which covers a cluster key, e.g.
      // `[bucket(n, s)]` over a collated `s`, would find nothing either, but `keysSatisfy` refuses
      // it before a spec is made.
      if (joinKeyPositions.isEmpty && expressions.nonEmpty) {
        return result
      }
      // A marked layout can serve in its reported order only if every position has a template.
      // Coverage alone is not enough: bucket(4, b + 1) references b but cannot be rebuilt on b. A
      // marked layout with a position that maps to a cluster key it does not cover, and is not
      // itself a cluster key, is refused by `keysSatisfy` before a spec is made.
      // `projectedOnto` never projects a layout that may hold undeclared rows. It returns `None`,
      // or this spec itself when the positions keep every index in order.
      result.projectedOnto(joinKeyPositions).getOrElse(result)
    } else {
      result
    }
  }
}

object KeyedPartitioning {
  /**
   * Creates a KeyedPartitioning with isGrouped computed from the partition keys. Use this when
   * creating a new KeyedPartitioning from scratch (e.g., from a data source).
   *
   * A caller whose keys arrive in an arbitrary order sorts them with `groupedKeyRowOrdering` first.
   * That is the ordering `GroupPartitionsExec` and `EnsureRequirements` lay grouped keys out with,
   * and it reads the same cached ordering this builds the keys from, so the two cannot drift.
   */
  def apply(
      expressions: Seq[Expression],
      partitionKeys: Seq[InternalRow]): KeyedPartitioning = {
    val factory = InternalRowComparableWrapper
      .getInternalRowComparableWrapperFactory(expressions.map(_.dataType))
    val comparablePartitionKeys = partitionKeys.map(factory)
    val isGrouped = comparablePartitionKeys.distinct.size == comparablePartitionKeys.size
    // Built from scratch, so it is the layout everything else is compared against.
    new KeyedPartitioning(
      expressions,
      KeyLayout(comparablePartitionKeys, factory.dataTypes, isGrouped, isCollapsed = false))
  }

  /**
   * The unknown-keys state a layout built from several members carries: the marked members have to
   * agree, since one layout cannot carry two descriptions of where an undeclared row sits, and a
   * disagreement leaves `ROUTING_LOST`. An unmarked member takes no part. Asked of the members'
   * states, so a new origin joins without this changing.
   */
  def combine(states: Seq[Option[UnknownKeysOrigin]]): Option[UnknownKeysOrigin] =
    states.flatten.distinct match {
      case Seq() => None
      case Seq(one) => Some(one)
      case _ => Some(ROUTING_LOST)
    }

  /**
   * Concatenates partitionings that agree on their expressions, which is what a `UnionExec` does to
   * its children's partitions. The result reports one key per output partition, so its keys are the
   * children's keys in child order.
   *
   * Keys repeating across children is not a collapse. Only a child's own collapse carries over,
   * since such a key still stands for several finer-grained ones in the concatenation.
   *
   * One marked child marks the result. Hash routing survives only when the combined origin is
   * `HASH_ROUTING`, the result is grouped, and at most one leg is nonempty. Other marked
   * concatenations lose routing: each leg routed undeclared rows over its own partition count.
   */
  def concat(kps: Seq[KeyedPartitioning]): KeyedPartitioning = {
    val concatenatedKeys = kps.flatMap(_.partitionKeys)
    val ungroupingOrigin = PartitioningCollection.concatUngrouping(kps.map(_.ungroupingOrigin))
    // A child that has duplicates of its own puts them in the concatenation too, which answers
    // this without walking the keys.
    val grouped = kps.forall(_.isGrouped) &&
      concatenatedKeys.distinct.length == concatenatedKeys.length
    // Only a grouped concatenation, where one marked leg holds every partition, keeps the routing.
    val routing = combine(kps.map(_.layout.unknownKeysOrigin)) match {
      case Some(HASH_ROUTING) if !grouped || kps.count(_.numPartitions > 0) > 1 =>
        Some(ROUTING_LOST)
      case other => other
    }
    kps.head.withLayout(_.copy(
      ungroupingOrigin = ungroupingOrigin,
      partitionKeys = concatenatedKeys,
      isGrouped = grouped,
      isCollapsed = kps.exists(_.isCollapsed),
      unknownKeysOrigin = routing))
  }

  /**
   * Whether the reference `ref` of the partition expression `e` covers a cluster key of
   * `required`, so that `e` keeps the rows sharing that key on one partition: `ref` is a cluster
   * key, and what `e` reads of it stores equal values alike.
   *
   * Rows that share a cluster key have equal values of it, while a function of the key, such as a
   * connector's transform, computes from the value as stored. The two differ for a string of a
   * non-binary collation, whose equal values 'A' and 'a' under `UTF8_LCASE` have different bytes
   * (`UnsafeRowUtils.isBinaryStable`), and for a `FLOAT` or `DOUBLE`, whose equal values `0.0` and
   * `-0.0`, or two NaNs, have different bits (`NormalizeFloatingNumbers.needNormalize`). They
   * differ too for a user-defined type stored as such a value, which a sort-merge join compares,
   * and a grouped map and a cogroup group, as that value. An aggregate and a window cut groups by
   * its bytes, so they did not need the refusal, but a layout does not say which operator it
   * serves; once both zeros share a partition they give the rows they give with V2 bucketing
   * disabled. An aggregate normalizes a floating point key, but under the column's own exprId, so
   * its clustering still names the column. A `bucket` over the bytes, or a transform of the bits,
   * then splits equal values, so such a reference covers no cluster key, whoever built the
   * expression: a scan, or a broadcast hash join that reports the streamed side's layout over the
   * build side's key, e.g. over `c.s COLLATE UTF8_BINARY` (SPARK-62150). It holds for every
   * operator that clusters rows by the column as it is: an aggregate, a window, a grouped map such
   * as `applyInPandas`, and a join that compares the collated column itself. `RewriteCollationJoin`
   * compares an equi-join of two collated columns through their collation keys, but it runs before
   * the optimizer moves an equality out of `WHERE` into a join, and before an `IN` or `EXISTS`
   * subquery, a `LATERAL` join or a correlated scalar subquery becomes one.
   *
   * What `e` reads of `ref` is each part of it that `e` reads (the `paths` of `reads`), so a
   * transform of a stable field of a struct covers the struct, even if another field of it is
   * collated or floating point. A column, or a part of one (an `extraction`, see `reads`), as a
   * partition key of its own reads nothing through a function except an element's stable index,
   * so it covers its column whatever its type: partition keys are compared under their type's
   * equality, which groups equal values together, and equal structs have equal fields, as equal
   * arrays have equal elements. A scan reports no such part, but a planner does, e.g. a broadcast
   * hash join reports a layout over its build side's key `ps.st.a`. An expression that is itself a
   * cluster key is not asked about. Spark cannot tell whether a connector's transform respects
   * the equality, so this holds for every transform. Some of Spark's own functions of a floating
   * point value do respect it, and are read as paths of their own (`readsThroughFloatFunction`).
   *
   * With `spark.sql.legacy.v2.bucketing.transformClustersUnstableColumns.enabled`, a reference
   * that is a cluster key covers it whatever `e` reads of it, as before SPARK-62150, for a
   * connector whose transforms do map equal values to one partition key.
   *
   * The paths are read once for `e`, and the result is asked for each of its references.
   */
  private[physical] def coversKey(
      required: ClusteredDistribution,
      e: Expression): Expression => Boolean =
    if (SQLConf.get.legacyV2BucketingTransformClustersUnstableColumns) {
      required.isClusterKey
    } else {
      reads(e) match {
        case Reads(true, _) => required.isClusterKey
        case Reads(false, paths) => ref => required.isClusterKey(ref) && paths.forall { path =>
          !path.references.exists(_.semanticEquals(ref)) || equalValuesStoredAlike(path.dataType)
        }
      }
    }

  /**
   * Whether a reference of `e` covers a cluster key of `required` (`coversKey`): the reference
   * form of `positionsCoveringClusterKeys`, and the only form `KeyedShuffleSpec.coveringPositions`
   * reads.
   */
  private[physical] def coversByReference(
      required: ClusteredDistribution,
      e: Expression): Boolean =
    e.references.exists(coversKey(required, e))

  /**
   * Whether a transform of the cluster key `key` keeps the rows sharing it together, see
   * `KeyedPartitioning.transformArgument`: the key stores the values its type deems equal alike.
   * Under `spark.sql.legacy.v2.bucketing.transformClustersUnstableColumns.enabled` every key does,
   * as before SPARK-62150, the same as for a reference in `coversKey`.
   */
  private[physical] def argumentStoresEqualValuesAlike(key: Expression): Boolean =
    SQLConf.get.legacyV2BucketingTransformClustersUnstableColumns ||
      equalValuesStoredAlike(key.dataType)

  /**
   * Whether values that `dataType` deems equal have the same bytes, see `coversKey`. The floating
   * point check does not ask about a map's keys, as `NormalizeFloatingNumbers.needNormalize` does
   * not, while the collation check does: a map is never compared as a cluster key, since an
   * aggregate groups it under a new exprId (`InsertMapSortInAggregate`), and a join or a window
   * cannot key on it.
   *
   * Both checks are asked of the stored form, with every user-defined type replaced by its
   * `sqlType` (`withoutUserDefinedTypes`), since neither looks inside one. A sort-merge join
   * compares a user-defined type as its `sqlType`, so it matches `0.0` and `-0.0` stored as one,
   * while a transform of the bits splits them.
   */
  private def equalValuesStoredAlike(dataType: DataType): Boolean = {
    val stored = withoutUserDefinedTypes(dataType)
    UnsafeRowUtils.isBinaryStable(stored) && !NormalizeFloatingNumbers.needNormalize(stored)
  }

  /**
   * `dataType` with every user-defined type in it replaced by its `sqlType`, also inside a struct,
   * an array or a map, and inside another user-defined type's `sqlType`.
   */
  private def withoutUserDefinedTypes(dataType: DataType): DataType =
    if (dataType.existsRecursively(_.isInstanceOf[UserDefinedType[_]])) {
      dataType.transformRecursively {
        case udt: UserDefinedType[_] => withoutUserDefinedTypes(udt.sqlType)
      }
    } else {
      // Most types hold no user-defined type, and `transformRecursively` would copy each struct,
      // array or map in them.
      dataType
    }

  /** A column, or a field of one, as `supportsExpressions` admits a partition key's argument. */
  @tailrec
  private def isReference(e: Expression): Boolean = e match {
    case _: Attribute => true
    case g: GetStructField => isReference(g.child)
    case _ => false
  }

  /**
   * What an expression reads, see [[reads]]: whether it is a column or a part of one, and the
   * parts of columns it reads, or the functions of a floating point part it reads as paths of
   * their own.
   */
  private case class Reads(extraction: Boolean, paths: Seq[Expression])

  /**
   * What `e` reads, in one pass over it.
   *
   * `extraction` is whether `e` is a column, or a part of one: a field of a struct, the field of
   * each struct in an array, or an array element (`arr[i]`, `element_at`, `try_element_at`), in
   * any nesting. Each maps equal values of its input to equal values. Wider than `isReference`,
   * which is what `supportsExpressions` admits. An element counts only at a stable index: one
   * that is deterministic, and whose own paths store equal values alike. An index computed from a
   * collated string or a floating point value can pick different elements for 'A' and 'a', or for
   * `0.0` and `-0.0`, just as a transform of them can map them to different keys. A stable index
   * may read other columns: it is then a second reference, so the part covers a clustering only
   * where that names the index's columns too. Conservatively, not an `element_at` with a default
   * value.
   *
   * `paths` are the parts of columns `e` reads, and the functions of a floating point part that
   * are read as paths of their own (`readsThroughFloatFunction`): `e` itself if it is one, or else
   * each outermost one in it, those of an index included. One pass, since an index's paths are both
   * what decides whether the element is a part and, if it is not, part of what `e` reads.
   */
  private def reads(e: Expression): Reads = e match {
    case _: Attribute => Reads(extraction = true, Seq(e))
    case g: GetStructField => readsThrough(e, g.child)
    case g: GetArrayStructFields => readsThrough(e, g.child)
    case GetArrayItem(child, ordinal, _) => readsThroughIndex(e, child, ordinal)
    case ElementAt(child, index, None, _) if child.dataType.isInstanceOf[ArrayType] =>
      readsThroughIndex(e, child, index)
    case Cast(child, _: IntegralType | _: DecimalType, _, _) => readsThroughFloatFunction(e, child)
    case f: Floor if f.dataType == LongType => readsThroughFloatFunction(e, f.child)
    case c: Ceil if c.dataType == LongType => readsThroughFloatFunction(e, c.child)
    case _ => Reads(extraction = false, e.children.flatMap(reads(_).paths))
  }

  /**
   * What `e`, a cast of `child` to an integral or decimal type, or `floor` or `ceil` of it, reads.
   * Such a function of a floating point column, or a part of one, maps its equal values to one
   * value of a type that stores equal values alike, so `e` is then a path of its own: it maps
   * `0.0` and `-0.0` to one value, and every NaN to one value, or fails on it under ANSI. A `FLOAT`
   * widened to `DOUBLE` keeps every value apart as the `FLOAT` does, so it counts as the `FLOAT`. A
   * cast to `STRING` does not, since `0.0` and `-0.0` give different strings, and neither does
   * such a function of anything but a column or a part of one, e.g. `CAST(d * 2 AS BIGINT)`, which
   * reads what its child reads. The child is read once, so a chain of such casts is read in one
   * pass too.
   */
  private def readsThroughFloatFunction(e: Expression, child: Expression): Reads = {
    val part = child match {
      case Cast(inner, DoubleType, _, _) if inner.dataType == FloatType => inner
      case _ => child
    }
    val ofPart = reads(part)
    if ((part.dataType == FloatType || part.dataType == DoubleType) && ofPart.extraction) {
      Reads(extraction = false, Seq(e))
    } else {
      Reads(extraction = false, ofPart.paths)
    }
  }

  /** What `e`, a part of `child`, reads. */
  private def readsThrough(e: Expression, child: Expression): Reads = {
    val ofChild = reads(child)
    if (ofChild.extraction) Reads(extraction = true, Seq(e)) else ofChild
  }

  /** What `e`, the element of `child` at `index`, reads. */
  private def readsThroughIndex(e: Expression, child: Expression, index: Expression): Reads = {
    val ofChild = reads(child)
    val indexPaths = reads(index).paths
    if (ofChild.extraction && index.deterministic &&
        indexPaths.forall(p => equalValuesStoredAlike(p.dataType))) {
      Reads(extraction = true, Seq(e))
    } else {
      Reads(extraction = false, ofChild.paths ++ indexPaths)
    }
  }

  def supportsExpressions(expressions: Seq[Expression]): Boolean = {
    def isSupportedTransform(transform: TransformExpression): Boolean = {
      transform.children.size == 1 && isReference(transform.children.head)
    }

    expressions.forall {
      case t: TransformExpression if isSupportedTransform(t) => true
      case e: Expression if isReference(e) => true
      case _ => false
    }
  }

  /**
   * The ascending ordering in which grouped partition keys are laid out, for keys of the given
   * data types.
   *
   * This is a shared contract, not a convenience: with `allowKeysSubsetOfPartitionKeys`,
   * `createShuffleSpec` declares the keyed side's projected keys in this order (via `toGrouped`),
   * and the other side of the join may be shuffled onto exactly those keys, while the
   * `GroupPartitionsExec` inserted on the keyed side independently re-groups its partitions with
   * the same key positions and sorts them with this same ordering
   * (`GroupPartitionsExec.computeGrouping`). If the two sorts diverged, inner joins would fail
   * loudly at planning time -- `ShuffledJoin` wraps both sides' partitionings into a
   * `PartitioningCollection`, whose invariant requires equal partition keys -- but join types that
   * expose only one side's partitioning (e.g. LEFT OUTER) run nothing that compares the two
   * orders, and silently return wrong results.
   *
   * It is the keys' own ordering, the one `InternalRowComparableWrapper.equals` compares with, so
   * one definition answers both. `EnsureRequirements` lays grouped keys out in another order in two
   * places: the `OrderedDistribution` arm, in the distribution's own order, and
   * `checkKeyGroupCompatible`, in a marked side's declared order.
   */
  def groupedKeyRowOrdering(dataTypes: Seq[DataType]): BaseOrdering =
    InternalRowComparableWrapper.getInternalRowComparableWrapperFactory(dataTypes).ordering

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
    // Indexed arrays rather than `Seq`s, because the loop below runs once per key and a key list is
    // as long as the number of splits the scan reported.
    val positionArray = positions.toArray
    val typeArray = projectedDataTypes.toArray
    val projectedKeys = keys.map { key =>
      val projectedKey = new Array[Any](positionArray.length)
      var i = 0
      while (i < positionArray.length) {
        projectedKey(i) = key.row.get(positionArray(i), typeArray(i))
        i += 1
      }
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
    // The `Reducer[Any, Any]` match is erased, so it only ever checks for `Some`. Settling it per
    // position keeps it out of the key loop below, and gives the result types with it.
    val reducerArray =
      reducers.map(_.map(_.reducer.asInstanceOf[Reducer[Any, Any]]).orNull).toArray
    // A reducer's result type comes from the connector, so it goes through the same erasure the
    // keys below are built at, and the factory is what reports it.
    val comparableKeyWrapperFactory =
      InternalRowComparableWrapper.getInternalRowComparableWrapperFactory(
        dataTypes.zip(reducerArray).map {
          case (t, reducer) => if (reducer == null) t else reducer.resultType()
        })
    val typeArray = dataTypes.toArray
    // `InternalRow.toSeq(dataTypes)`, which the loop below replaces, asserted the row's arity once
    // per key. All the keys of a partitioning share an arity, so asserting on the first one keeps
    // the check. The loop also indexes `reducerArray` by the same bound, where the old `zip` would
    // have truncated to the shorter of the two, so that length is asserted with it.
    assert(reducerArray.length == typeArray.length)
    keys.headOption.foreach(k => assert(k.row.numFields == typeArray.length))
    val reducedKeys = keys.map { key =>
      val reducedKey = new Array[Any](typeArray.length)
      var i = 0
      while (i < typeArray.length) {
        val value = key.row.get(i, typeArray(i))
        val reducer = reducerArray(i)
        reducedKey(i) = if (reducer == null) value else reducer.reduce(value)
        i += 1
      }
      comparableKeyWrapperFactory(new GenericInternalRow(reducedKey))
    }

    (comparableKeyWrapperFactory.dataTypes, reducedKeys)
  }

  /**
   * A largest one-to-one matching of positions `0 until candidates.length` to positions
   * `0 until otherSize`, where `candidates(i)` lists the partners position `i` may take, in the
   * order it prefers them. The pairs come in position order. Among the largest matchings, the one
   * an exhaustive search finds first wins: each position tries its partners in order before going
   * unpaired.
   *
   * No search is run. The size of a largest matching is computed first, and each position in turn
   * takes its first free partner that still lets the positions after it complete a matching of
   * that size, or no partner when none does. That picks what the exhaustive search picks, without
   * backtracking: at most `n` positions times `m` partners times one `O(n * e)` size computation.
   */
  private[sql] def maximumMatching(
      candidates: IndexedSeq[Seq[Int]],
      otherSize: Int): Seq[(Int, Int)] = {
    // The size of a largest matching of the positions from `from` on to their partners, `taken`
    // excluded, found with augmenting paths: a position takes a free partner, or moves the
    // position holding one on to another partner.
    def largestMatchingSize(from: Int, taken: BitSet): Int = {
      val holder = Array.fill(otherSize)(-1)
      def augment(i: Int, visited: Array[Boolean]): Boolean = {
        candidates(i).exists { j =>
          if (taken(j) || visited(j)) {
            false
          } else {
            visited(j) = true
            val free = holder(j) < 0 || augment(holder(j), visited)
            if (free) {
              holder(j) = i
            }
            free
          }
        }
      }
      (from until candidates.length).count(i => augment(i, new Array[Boolean](otherSize)))
    }

    val target = largestMatchingSize(0, BitSet.empty)
    val matching = mutable.ArrayBuffer.empty[(Int, Int)]
    var used = BitSet.empty
    candidates.indices.foreach { i =>
      // The positions from `i` on can still pair `target - matching.size` times with the free
      // partners. Either `i` takes a partner on such a matching, or the positions after it reach
      // that count without it.
      val remaining = target - matching.size
      candidates(i).find { j =>
        !used(j) && largestMatchingSize(i + 1, used + j) == remaining - 1
      }.foreach { j =>
        matching += ((i, j))
        used += j
      }
    }
    matching.toSeq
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
        case c: ClusteredDistribution =>
          c.matchesClusterKeys(ordering.map(_.child))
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
 *
 * [[KeyedPartitioning]]s within a `PartitioningCollection` describe the same physical partitioning.
 * The constructor therefore requires all of them to share the same [[KeyLayout]] reference and to
 * have matching expression arity. Only their `expressions` differ, and with them the naming of the
 * key types, which `keyDataTypes` is free of.
 *
 * Use [[PartitioningCollection.fromPartitionings]] to build one from independently-computed
 * partitionings, such as a join's `outputPartitioning`. Its inputs need not agree on `isCollapsed`
 * or on the unknown-keys marker.
 * Each member carries the history of the child it came from, so one side can have collapsed its
 * keys in a projection while the other reports what its source declared. `fromPartitionings` ORs
 * the flags, including across nested collections, which is right because the members name one
 * shared layout, and one coarse member makes that layout coarse. Uniformity comes free once they
 * share the layout, and it matters because consumers read a flag off a single member. `satisfies0`
 * and `EnsureRequirements` accept when any one member satisfies the distribution, so a member that
 * under-reported the collapse would let the gate through.
 *
 * The layout is required rather than reconciled. `fromPartitionings` interns the reference when the
 * key lists are structurally equal, since members whose keys differ describe different layouts,
 * which one collection cannot stand for.
 */
case class PartitioningCollection(partitionings: Seq[Partitioning])
  extends Expression with Partitioning with Unevaluable {

  require(
    partitionings.map(_.numPartitions).distinct.length == 1,
    s"PartitioningCollection requires all of its partitionings have the same numPartitions.")

  checkKeyedPartitioningInvariant()

  /**
   * First [[KeyedPartitioning]] reachable from this collection through direct members or nested
   * collections, if any. Since every collection validates the invariant on construction, this
   * single representative stands for all [[KeyedPartitioning]]s in the subtree. The invariant check
   * forces this lazy val during construction, so it is only recomputed after deserialization.
   */
  @transient private[physical] lazy val firstKeyedPartitioning: Option[KeyedPartitioning] =
    partitionings.view.flatMap(PartitioningCollection.representativeOf).headOption

  /**
   * Nested collections already enforced the invariant on their own construction, so comparing one
   * representative per direct member against [[firstKeyedPartitioning]] validates the whole
   * subtree without walking it. Keeping this check O(partitionings.size) matters: join
   * `outputPartitioning` builds these collections afresh on every call, and plans chaining many
   * same-key joins nest them linearly deep.
   *
   * `expressionsDescribeKeys` is deliberately not in that list. It would matter if the members
   * could disagree, since `satisfies0` is an `exists` over them and would then answer from an
   * unmarked one. They cannot disagree. The members share one key list, so they describe one
   * reduce, and a reduce that marks one side's expressions marks the other's in the same step,
   * while a one-side reduce marks neither.
   */
  private def checkKeyedPartitioningInvariant(): Unit = {
    firstKeyedPartitioning.foreach { first =>
      partitionings.iterator.flatMap(PartitioningCollection.representativeOf).foreach { rep =>
        if (rep ne first) {
          require(rep.expressions.length == first.expressions.length,
            "All KeyedPartitionings in a PartitioningCollection must have matching expression " +
              "arity")
          require(rep.layout eq first.layout,
            "All KeyedPartitionings in a PartitioningCollection must share the same KeyLayout " +
              "reference")
        }
      }
    }
  }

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
    // `maySatisfyAfterProjection`, not `satisfies`. A spec says what its partitioning could
    // co-partition on, and a grouped `KeyedPartitioning` whose keys are coarser than the
    // operation's still can, through the projection a `GroupPartitionsExec` performs. That is the
    // admission set this filter had before `satisfies` became strict, plus two shapes: a
    // partition expression that *is* a cluster key, which pairs as it stands through the identity
    // clause (see `KeyedShuffleSpec.identityPositions`) unless it is a transform
    // `canPairAsItsKey` refuses; and a transform whose argument is a cluster key, which pairs as
    // it stands through the argument clause (see `KeyedShuffleSpec.transformArgumentPositions`).
    // The collection has to keep such members to answer for the pair. The set
    // matters because the planner's `shuffleToCoPartition` reads it through here, both to pick the
    // layout the other children are laid out on and to pair the sides, and a member this filter
    // drops cannot be offered for either role.
    //
    // Every admitted member stays, because `isCompatibleWith` answers for any of them and the
    // collection cannot know which one the other side matched.
    val filtered =
      partitionings.filter(PartitioningCollection.maySatisfyAfterProjection(_, distribution))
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
  private[sql] def representativeOf(p: Partitioning): Option[KeyedPartitioning] = p match {
    case k: KeyedPartitioning => Some(k)
    case pc: PartitioningCollection => pc.firstKeyedPartitioning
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

  /**
   * The origin every one of `origins` carries, for a carrier merging them into one layout: the
   * claim survives a merge only where all members make the same one. A disagreement, or no member
   * at all, agrees on nothing.
   */
  private[sql] def concatUngrouping(
      origins: Seq[Option[UngroupingOrigin]]): Option[UngroupingOrigin] =
    origins.distinct match {
      case Seq(role) => role
      case _ => None
    }

  /**
   * Whether `p` can serve `required` once a `GroupPartitionsExec` has projected a
   * [[KeyedPartitioning]]'s keys down to the cluster keys. `satisfies` asks whether it serves as it
   * stands, and only a keyed partitioning answers the two differently.
   *
   * A partitioning that is not grouped is not admitted, even though a node would also group it.
   * This is the admission set `satisfies` gave the caller before it became strict, and it is what
   * `PartitioningCollection.createShuffleSpec` answers with, which the planner's
   * `shuffleToCoPartition` reads to lay the other children out on what this one reports.
   * `ValidateRequirements` does not read it: `specsForPairing` is its admission, and it admits an
   * ungrouped member only where partially clustered distribution reports one.
   * `EnsureRequirements.createKeyedShuffleSpecs` is where the planner asks the wider question, for
   * a child it is about to group itself.
   *
   * The partition count clause is here for consistency with the strict question. A node changes the
   * count, so the pre-grouping one is no prediction of it.
   */
  private[sql] def maySatisfyAfterProjection(
      p: Partitioning,
      required: ClusteredDistribution): Boolean = flatten(p).exists {
    case k: KeyedPartitioning =>
      k.isGrouped && required.requiredNumPartitions.forall(_ == k.numPartitions) &&
        k.keysMaySatisfy(required)
    case other => other.satisfies(required)
  }

  /**
   * The specs `p` offers for `distribution`, one per member that may serve it, each of them the
   * layout that member reports (`reportedSpecOf`): the partitions it has, in the order it reports
   * them, with the partition expressions outside `projectablePositions` left out. Leaving those
   * out is what lets two members pair when the operation clusters on part of what they are
   * partitioned on, and it invents nothing: a kept key is that partition's own, the count is the
   * member's own, and the order is the member's own.
   *
   * A keyed member is admitted as it stands: on `satisfies`, the strict question, or, since a
   * clustering is what a pair owes together, on the alignment stamp that vouches for exactly
   * this pairing (`KeyedPartitioning.pairsUngrouped`; `isCompatibleWith` then asks the two
   * sides' roles to complement). A member that is not keyed is asked on `satisfies` alone and
   * has no projection to make. Compare the planner's admission of a member
   * (`EnsureRequirements.createKeyedShuffleSpecs`): it asks the wider `keysMaySatisfy`, because
   * the node it inserts settles the member afterwards, and it additionally requires the coverage
   * of every operation key (`KeyedPartitioning.meetsCoPartitionKeyRequirement`), which this drops:
   * a skew heuristic, since a member whose partitioning keys cover only a subset of the
   * operation's keys is a sound pairing.
   */
  private[sql] def specsForPairing(
      p: Partitioning,
      distribution: ClusteredDistribution): Seq[ShuffleSpec] =
    flatten(p).flatMap {
      case k: KeyedPartitioning =>
        Option.when(k.satisfies(distribution) || k.pairsUngrouped(distribution))(
          reportedSpecOf(k, distribution))
      case other =>
        Option.when(other.satisfies(distribution))(other.createShuffleSpec(distribution))
    }

  /**
   * The spec for a member a finished plan reports: its own layout with the partition expressions
   * outside `projectablePositions` left out. No key is deduped and no key is re-sorted, so a side
   * offers a view of the partitions the plan has rather than the layout
   * `KeyedPartitioning.createShuffleSpec` builds for a node a planner would insert: that one dedups
   * and sorts, and its count is the grouped one, which the plan does not hold.
   *
   * A projection here is a relabelling of the member's partitions, and this leans on the caller for
   * that: only `keysSatisfy`'s projecting half admits such a member, and it holds the projection to
   * one that merges no partition. The projecting half excludes a marked member, so a marked one
   * is admitted only with its keys covering the clustering structurally, and the position count
   * below comes out full for it: it leaves unprojected, which its claim needs, since it routes the
   * rows of an undeclared key by a hash over these keys in this order and dropping one breaks it.
   */
  private def reportedSpecOf(
      k: KeyedPartitioning,
      distribution: ClusteredDistribution): KeyedShuffleSpec = {
    val positions = k.projectablePositions(distribution).toSeq
    if (positions.size == k.expressions.length) {
      KeyedShuffleSpec(k, distribution)
    } else {
      KeyedShuffleSpec(k.project(positions), distribution, Some(positions))
    }
  }

  /**
   * The uniform `unknownKeysOrigin` state of `p`'s keyed members, read from its first keyed
   * member, the same one `checkKeyedPartitioningInvariant` compares against. `None` when `p` holds
   * no [[KeyedPartitioning]], and when its keyed member holds no undeclared rows.
   */
  private[sql] def keyedUnknownKeysOf(p: Partitioning): Option[UnknownKeysOrigin] =
    representativeOf(p).flatMap(_.layout.unknownKeysOrigin)

  /**
   * Builds a [[PartitioningCollection]], unifying the [[KeyLayout]] reference across all
   * [[KeyedPartitioning]]s, including those in nested collections. Use this when combining
   * independently-computed partitionings, such as a join's `outputPartitioning`, whose layouts
   * describe the same partitions but are not the same object.
   *
   * Note: this can't be implemented with `TreeNode.transform`.
   */
  def fromPartitionings(partitionings: Seq[Partitioning]): PartitioningCollection = {
    // See the class doc for why the flags are normalized rather than required to agree. One
    // representative per member is enough, because every collection agrees internally by this same
    // construction, and only a member that disagrees is rebuilt.
    val representatives = partitionings.flatMap(representativeOf)
    val anyCollapsed = representatives.exists(_.isCollapsed)
    // The weakest state wins: any member that may hold undeclared rows marks the joint layout,
    // and one that lost the routing leaves it unable to say where they sit.
    val anyRouting = KeyedPartitioning.combine(representatives.map(_.layout.unknownKeysOrigin))

    // The canonical layout is the first one that already agrees with the normalized flags, so the
    // members that agree keep their instance and only the ones that disagree are rebuilt. Anchoring
    // on the first representative instead would push *every* member off the `eq` path whenever that
    // one happened to need a flag fixed, since no existing layout is `eq` a fresh copy.
    //
    // A partitioning with no `KeyedPartitioning` in it has nothing to normalize, and one that
    // already holds the canonical layout is returned as it is. That is what keeps repeated
    // `outputPartitioning` computations over deeply nested collections (e.g. chains of same-key
    // joins) O(1) per level.
    // Interning below retypes the members that disagree with the agreed origin, and a retyped
    // claim would be one nothing built.
    val concatUngrouping =
      PartitioningCollection.concatUngrouping(representatives.map(_.layout.ungroupingOrigin))
    val canonicalLayout = representatives.map(_.layout)
      .find(l => l.isCollapsed == anyCollapsed &&
        l.unknownKeysOrigin == anyRouting &&
        l.ungroupingOrigin == concatUngrouping)
      .orElse(representatives.headOption.map(_.layout.copy(
        isCollapsed = anyCollapsed, unknownKeysOrigin = anyRouting,
        ungroupingOrigin = concatUngrouping)))
      .orNull

    def intern(p: Partitioning): Partitioning = representativeOf(p) match {
      case None => p
      case Some(representative) =>
        if (representative.layout eq canonicalLayout) {
          p
        } else {
          // Interning replaces a member's layout whole, so a member describing another key space
          // would be silently retyped. `describesSameKeys` carries the reason, including why the
          // types are asked as well as the rows.
          require(representative.layout.describesSameKeys(canonicalLayout),
            "All KeyedPartitionings in a PartitioningCollection must describe one key space, got " +
              s"dataTypes ${representative.layout.dataTypes} over " +
              s"${representative.partitionKeys.length} partitionKeys, and dataTypes " +
              s"${canonicalLayout.dataTypes} over ${canonicalLayout.partitionKeys.length} " +
              "partitionKeys. A partitioning holds one key per split, so the keys themselves are " +
              "counted rather than printed")
          // Whether the keys are unique follows from the keys, so two layouts over equal keys that
          // disagree on it cannot both be right. Asserted separately from `describesSameKeys`,
          // which answers what the keys are rather than how they are laid out.
          require(representative.isGrouped == canonicalLayout.isGrouped,
            "All KeyedPartitionings in a PartitioningCollection must agree on isGrouped")
          p match {
            case keyed: KeyedPartitioning => keyed.copy(layout = canonicalLayout)
            case pc: PartitioningCollection =>
              new PartitioningCollection(pc.partitionings.map(intern))
          }
        }
    }
    new PartitioningCollection(partitionings.map(intern))
  }

  /**
   * Flattens a partitioning into its leaf partitionings: a [[PartitioningCollection]] is
   * recursively replaced by its members, and any other partitioning yields itself.
   */
  def flatten(partitioning: Partitioning): Seq[Partitioning] = partitioning match {
    case PartitioningCollection(partitionings) => partitionings.flatMap(flatten)
    case other => other +: Nil
  }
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
        case c: ClusteredDistribution =>
          c.matchesClusterKeys(expr.child :: Nil)
        case _ => false
      }
    }
  }

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): ShufflePartitionIdPassThrough =
    copy(expr = newChildren.head.asInstanceOf[DirectShufflePartitionID])
}

/**
 * Describes how a child's data is laid out, for the purpose of deciding whether two children are
 * co-partitioned and, if not, what to shuffle the other one onto.
 *
 * A [[LeafShuffleSpec]] is one concrete layout. A [[ShuffleSpecCollection]] stands for a choice
 * between several. A collection can answer [[isCompatibleWith]], which succeeds when any member
 * matches. It cannot answer anything that needs one member: which one is right depends on what the
 * other side matched, and only the caller comparing the two sides can see that.
 */
sealed trait ShuffleSpec {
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
   *  - a [[KeyedShuffleSpec]] whose partition expression `keyPositions` maps to no cluster key,
   *    which is not that cluster key itself, and whose transform does not take a cluster key as
   *    an argument, e.g. `bucket(4, b + c)` clustered on `b`;
   *  - a [[KeyedShuffleSpec]] whose partition expression is neither a column nor a transform and
   *    is not its own clustering key, e.g. `b + 1` clustered on `b`, or `s.a` clustered on `s`;
   *  - a [[KeyedShuffleSpec]] whose partition expression is its own clustering key and a transform
   *    over an argument that is not a bare column, e.g. `bucket(4, b + c)` or `bucket(4, b + 1)`
   *    clustered on itself: `canPairAsItsKey` refuses it and `keyPositions` maps it to nothing.
   * None of them answers [[canCreatePartitioning]], which keeps the planner from picking one as
   * the layout to shuffle the other children onto. An identity-form transform they do not name,
   * e.g. `bucket(4, a)` clustered on itself, does: it pairs through the identity form and lays
   * another child out on that child's key. A transform-argument layout, e.g. `bucket(4, b + c)`
   * clustered on `b + c`, does too where `b + c` stores equal values alike
   * (`KeyedPartitioning.transformArgument`): the transform-argument template rebuilds the
   * transform over the other child's key.
   */
  def isCompatibleWith(other: ShuffleSpec): Boolean

  /**
   * Whether this shuffle spec can serve as the layout the children are lined up on: read as it
   * stands by a child that pairs with it, or used to create partitionings for the other children.
   * A [[ShuffleSpecCollection]] can when any of its members can. Building the partitioning is
   * [[LeafShuffleSpec.createPartitioning]], and that is always one member's job, so the planner
   * builds it from a member that can. Shuffling a child onto the layout also needs Spark to
   * evaluate the partitioning, which is [[LeafShuffleSpec.canEvaluatePartitioning]], not this.
   */
  def canCreatePartitioning: Boolean

  /**
   * This spec's leaf specs: a [[ShuffleSpecCollection]] yields its members recursively, and a
   * [[LeafShuffleSpec]] yields itself. A caller that needs one member picks from these. Never
   * empty, since a collection has at least one member.
   */
  def flatten: Seq[LeafShuffleSpec]
}

/** A [[ShuffleSpec]] describing one layout, as opposed to a choice between several. */
trait LeafShuffleSpec extends ShuffleSpec {
  /**
   * Returns the number of partitions of this shuffle spec
   */
  def numPartitions: Int

  /**
   * Creates a partitioning that can be used to re-partition the other side with the given
   * clustering expressions.
   *
   * This will only be called when:
   *  - [[isCompatibleWith]] returns false on the side where the `clustering` is from.
   */
  def createPartitioning(clustering: Seq[Expression]): Partitioning =
    throw SparkUnsupportedOperationException()

  /**
   * Whether Spark can evaluate the partitioning [[createPartitioning]] builds, to place the rows
   * of a child shuffled onto this layout. [[canCreatePartitioning]] does not ask it, since a child
   * that pairs with this layout as it stands evaluates nothing. A caller that shuffles a child onto
   * this layout has to ask it too. Only a [[KeyedShuffleSpec]] can answer false, and its
   * [[createPartitioning]] asserts it, so a caller that does not ask fails while planning. A
   * cogroup child's key the layout cannot place fails while planning too, see
   * [[createPartitioning]].
   */
  def canEvaluatePartitioning: Boolean = true

  override final def flatten: Seq[LeafShuffleSpec] = Seq(this)
}

case object SinglePartitionShuffleSpec extends LeafShuffleSpec {
  override def isCompatibleWith(other: ShuffleSpec): Boolean = other match {
    case leaf: LeafShuffleSpec => leaf.numPartitions == 1
    // `forall`, not the `exists` the other specs use for a collection. They ask whether *some*
    // member matches them and then plan on that member; this one never names a member, since
    // `canCreatePartitioning` is false, so the answer has to hold for whichever member the plan
    // settles on. The counts are projected ones as everywhere here, so a child whose every member
    // projects to one answers yes even while holding more partitions of its own. Members can only
    // disagree when the subset config projects them onto different key sets.
    //
    // `EnsureRequirements` never reaches this: a spec whose `canCreatePartitioning` is false is
    // never the best one. Nor does any other production caller put a collection on the `other`
    // side: `pickCoPartitionTarget` flattens before it pairs a member, and `ValidateRequirements`
    // offers leaf specs and pairs those, where it used to compare every child against the first
    // one's whole spec. So what is left is the answer `ShuffleSpecSuite` pins. It stays `forall`
    // rather than the `exists` a collection answers with, against the symmetry the trait doc
    // assumes, but nothing observable follows: only `KeyedShuffleSpec` can make members disagree on
    // `numPartitions`, and it has no `SinglePartitionShuffleSpec` case, so that direction is
    // already false.
    case ShuffleSpecCollection(specs) => specs.forall(isCompatibleWith)
  }

  override def canCreatePartitioning: Boolean = false

  override def createPartitioning(clustering: Seq[Expression]): Partitioning =
    SinglePartition

  override def numPartitions: Int = 1
}

case class RangeShuffleSpec(
    numPartitions: Int,
    distribution: ClusteredDistribution) extends LeafShuffleSpec {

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

private object HashShuffleSpecCompatibility {
  def isCompatible(
      leftDistribution: ClusteredDistribution,
      leftNumPartitions: Int,
      leftExpressions: Seq[Expression],
      leftHashKeyPositions: Seq[BitSet],
      rightDistribution: ClusteredDistribution,
      rightNumPartitions: Int,
      rightExpressions: Seq[Expression],
      rightHashKeyPositions: Seq[BitSet]): Boolean = {
    leftDistribution.clustering.length == rightDistribution.clustering.length &&
    leftNumPartitions == rightNumPartitions &&
    leftExpressions.length == rightExpressions.length &&
    leftHashKeyPositions.zip(rightHashKeyPositions).forall { case (left, right) =>
      left.intersect(right).nonEmpty
    }
  }
}

case class HashShuffleSpec(
    partitioning: HashPartitioning,
    distribution: ClusteredDistribution) extends LeafShuffleSpec {

  /**
   * Per hash partition expression, the positions of the clustering keys it is. For cluster keys
   * [a, b, b] and hash partition keys [a, b], the result is [(0), (1, 2)].
   *
   * Two `HashShuffleSpec`s are compatible when each pair of their expressions shares a position:
   * for cluster keys [a, b, b] and [x, y, z] and hash partition keys [a, b] and [x, z], the pairs
   * overlap at every index.
   */
  lazy val hashKeyPositions: Seq[BitSet] = partitioning.expressions.map { k =>
    distribution.clusteringKeyPositions.getOrElse(k.canonicalized, BitSet.empty)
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
      HashShuffleSpecCompatibility.isCompatible(
        distribution,
        partitioning.numPartitions,
        partitioning.expressions,
        hashKeyPositions,
        otherDistribution,
        otherPartitioning.numPartitions,
        otherPartitioning.expressions,
        otherHashSpec.hashKeyPositions)
    case otherNullAwareSpec @ NullAwareHashShuffleSpec(otherPartitioning, otherDistribution)
        if distribution.allowNullKeySpreading && otherDistribution.allowNullKeySpreading =>
      HashShuffleSpecCompatibility.isCompatible(
        distribution,
        partitioning.numPartitions,
        partitioning.expressions,
        hashKeyPositions,
        otherDistribution,
        otherPartitioning.numPartitions,
        otherPartitioning.expressions,
        otherNullAwareSpec.hashKeyPositions)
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
    if (distribution.allowNullKeySpreading) {
      NullAwareHashPartitioning(exprs, partitioning.numPartitions)
    } else {
      HashPartitioning(exprs, partitioning.numPartitions)
    }
  }

  override def numPartitions: Int = partitioning.numPartitions
}

/**
 * Shuffle specification for [[NullAwareHashPartitioning]]. It is compatible only with shuffle
 * layouts whose distributions explicitly allow NULL-key spreading.
 */
case class NullAwareHashShuffleSpec(
    partitioning: NullAwareHashPartitioning,
    distribution: ClusteredDistribution) extends LeafShuffleSpec {

  lazy val hashKeyPositions: Seq[BitSet] = partitioning.expressions.map { k =>
    distribution.clusteringKeyPositions.getOrElse(k.canonicalized, BitSet.empty)
  }

  override def isCompatibleWith(other: ShuffleSpec): Boolean = other match {
    case SinglePartitionShuffleSpec =>
      partitioning.numPartitions == 1
    case otherSpec @ NullAwareHashShuffleSpec(otherPartitioning, otherDistribution) =>
      HashShuffleSpecCompatibility.isCompatible(
        distribution,
        partitioning.numPartitions,
        partitioning.expressions,
        hashKeyPositions,
        otherDistribution,
        otherPartitioning.numPartitions,
        otherPartitioning.expressions,
        otherSpec.hashKeyPositions)
    case otherHashSpec @ HashShuffleSpec(otherPartitioning, otherDistribution)
        if distribution.allowNullKeySpreading && otherDistribution.allowNullKeySpreading =>
      HashShuffleSpecCompatibility.isCompatible(
        distribution,
        partitioning.numPartitions,
        partitioning.expressions,
        hashKeyPositions,
        otherDistribution,
        otherPartitioning.numPartitions,
        otherPartitioning.expressions,
        otherHashSpec.hashKeyPositions)
    case ShuffleSpecCollection(specs) =>
      specs.exists(isCompatibleWith)
    case _ =>
      false
  }

  override def canCreatePartitioning: Boolean = {
    if (SQLConf.get.getConf(SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION)) {
      distribution.areAllClusterKeysMatched(partitioning.expressions)
    } else {
      true
    }
  }

  override def createPartitioning(clustering: Seq[Expression]): Partitioning = {
    val exprs = hashKeyPositions.map(v => clustering(v.head))
    NullAwareHashPartitioning(exprs, partitioning.numPartitions)
  }

  override def numPartitions: Int = partitioning.numPartitions
}

case class CoalescedHashShuffleSpec(
    from: LeafShuffleSpec,
    partitions: Seq[CoalescedBoundary]) extends LeafShuffleSpec {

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
  // `reduce` evaluates it against. `isTransformExpressionCompatible` asks for that argument shape
  // before it admits the pair, and `keyPositions` maps an expression to a position only when it
  // has one reference.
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
 * @param joinKeyPositions the positions `partitioning` was projected onto, set only when the
 *                         projection changed it. `None` therefore means `partitioning` is the one
 *                         the child reports, and a consumer needs no `GroupPartitionsExec` to
 *                         produce it. With subset projection enabled, `createShuffleSpec` uses
 *                         the `templatePositions` that `projectablePositions` keeps. A marked
 *                         layout must keep every position in its reported order to preserve
 *                         routing for undeclared rows. If a position has no template, the spec
 *                         stays unprojected and `canCreatePartitioning` rejects it. A marked
 *                         layout with a position that maps to a cluster key it does not cover
 *                         (`KeyedPartitioning.coversKey`), and is not itself a cluster key, is
 *                         refused by `keysSatisfy` before a spec is made. Pairing as it stands is
 *                         a separate question.
 *                         [[pairedProjections]] sets it the same way, for the positions a pair of
 *                         children meets at, and may list them in an order other than the
 *                         child's own.
 *                         The field's other producer is `PartitioningCollection.reportedSpecOf`,
 *                         and there `Some` records a projection of the *report*: a view of the
 *                         partitions the child already holds, which no node is owed. Such a spec
 *                         is only ever read by `isCompatibleWith`, which ignores the field, so
 *                         the "insert or compose a grouping node" reading the
 *                         `EnsureRequirements` consumers give `Some` stays about planner-produced
 *                         specs alone.
 */
case class KeyedShuffleSpec(
    partitioning: KeyedPartitioning,
    distribution: ClusteredDistribution,
    joinKeyPositions: Option[Seq[Int]] = None) extends LeafShuffleSpec {

  /**
   * Per partition expression, the positions of the clustering keys it is a function *of*. For
   * cluster keys [a, b, b] and partition expressions [bucket(4, a), years(b)], the result is
   * [(0), (1, 2)]. `HashShuffleSpec.hashKeyPositions` is the same map read by expression.
   *
   * `createPartitioning` rebuilds the expression over another clustering from this, and
   * `areKeysCompatible` reads it as the reference form, one of the forms a pair can meet through.
   * Both readings need the cluster key the expression consumes, which is why this looks at the
   * expression's reference and not at the expression itself. An expression that *is* a cluster
   * key therefore maps to nothing here, while
   * `KeyedPartitioning.positionsCoveringClusterKeys` counts it and `identityPositions` maps it for
   * the pairing. And a function of a key whose equal values are stored differently, e.g. a bucket
   * of a collated column, maps to that key here, while `positionsCoveringClusterKeys` does not
   * count it for that key, since such a function can split rows that share the key
   * (`KeyedPartitioning.coversKey`). See `positionsCoveringClusterKeys` for why the two stay apart.
   *
   * Only an expression with a single reference maps to a position. With one reference, "some
   * reference is a cluster key" and "every reference is" are the same statement, which is what
   * makes the reference reading sound. A scan reports no other expression
   * (`KeyedPartitioning.supportsExpressions`), but two planner paths build one over the other
   * side's join key, e.g. `bucket(4, b + c)` from `b + c`. `createPartitioning` does, and so does
   * a broadcast hash join, which reports the streamed side's layout over the build side's join
   * key. No single reference stands for such an expression, so it maps to nothing here;
   * `transformArgumentPositions` maps it when its argument is a cluster key that stores equal
   * values alike, which the transform-argument template places. `canCreatePartitioning` turns
   * such a position away unless another template places it. Under
   * `spark.sql.sources.v2.bucketing.allowKeysSubsetOfPartitionKeys.enabled`,
   * `KeyedPartitioning.createShuffleSpec` projects onto the template positions that
   * `projectablePositions` keeps and drops the rest of an unmarked layout.
   *
   * This says which cluster key an expression is a function of, not which function it is.
   * `bucket(4, b + 1)` maps to `b` just as `bucket(4, b)` does, see `argumentsAreColumns`.
   */
  lazy val keyPositions: Seq[mutable.BitSet] = partitioning.expressions.map { e =>
    val positions = mutable.BitSet.empty
    val refs = e.references
    if (refs.size == 1) {
      positions ++=
        distribution.clusteringKeyPositions.getOrElse(refs.head.canonicalized, BitSet.empty)
    }
    positions
  }

  /**
   * Per partition expression, the positions of the cluster keys its transform takes as arguments,
   * e.g. `bucket(4, b + c)` under a clustering on `b + c` maps to [(0)], and so does
   * `bucket(4, b)` when `b` is a key. `keyPositions` reads a single reference instead, so it maps
   * an expression over several columns to nothing. An argument that stores equal values
   * differently is not taken (`KeyedPartitioning.transformArgument`).
   *
   * Used by `isKeyCompatible` for the pairing and by `templateFor` for the transform-argument
   * template: `createPartitioning` replaces the transform's argument with the other child's key
   * at that position. `positionsCoveringClusterKeys` and `meetsCoPartitionKeyRequirement` ask
   * `KeyedPartitioning.transformArgument` directly.
   */
  private lazy val transformArgumentPositions: Seq[BitSet] = partitioning.expressions.map { e =>
    partitioning.transformArgument(e, distribution).map { key =>
      distribution.clusteringKeyPositions.getOrElse(key.canonicalized, BitSet.empty)
    }.getOrElse(BitSet.empty)
  }

  /**
   * Per partition expression, the positions of the clustering keys it *is*, e.g. [coalesce(...)]
   * for clustering [post_id, coalesce(...)] maps to [(1)]. `keyPositions` reads the expression's
   * reference instead, which an expression over several columns is not.
   *
   * `createPartitioning` lays a shuffled child out on its own cluster key expression, so this is
   * the form a keyed shuffle the planner built reports. `keysSatisfy` already admits it
   * (`isFunctionOfClusterKeys`'s `isClusterKey` arm). Kept out of [[keyPositions]], which
   * `createPartitioning` rebuilds over (re-applying a transform that is itself a cluster key
   * would evaluate it twice) and `canCreatePartitioning` reads. `areKeysCompatible` pairs a
   * position through this form only when both sides meet through it. One placed by its key and
   * one placed by a function of it are not one key space.
   */
  private lazy val identityPositions: Seq[BitSet] = partitioning.expressions.map { e =>
    distribution.clusteringKeyPositions.getOrElse(e.canonicalized, BitSet.empty)
  }

  /**
   * The positions whose reference covers its cluster key (`KeyedPartitioning.coversKey`), the form
   * `keyPositions` maps. A bucket of a collated column maps to that column in `keyPositions` and is
   * not in this set, and neither is one that covers another cluster key only through its
   * transform's argument, e.g. `bucket(n, s COLLATE UTF8_BINARY)` under a clustering on
   * `(s, s COLLATE UTF8_BINARY)`, which `keyPositions` maps to `s`. `isKeyCompatible` pairs two
   * sides through the reference form only at positions in this set on both sides. An own-key
   * position outside this set, e.g. a transform the clustering names, pairs through the identity
   * form (`pairsAsItsKey`), or through the argument form where `transformArgument` takes its
   * transform's argument, e.g. `t(s COLLATE UTF8_BINARY)` but not `t(s)` over a collated `s`,
   * and never through the reference form.
   */
  private lazy val coveringPositions: BitSet =
    partitioning.expressions.zipWithIndex.collect {
      case (e, i) if KeyedPartitioning.coversByReference(distribution, e) => i
    }.to(BitSet)

  /**
   * This spec with `partitioning` projected onto `positions` and grouped, the layout a
   * `GroupPartitionsExec` given those positions emits. This spec itself when the projection
   * changes nothing, so that `joinKeyPositions.isEmpty` keeps meaning "the child's own layout"
   * (see the `@param`). Only for an unprojected spec.
   *
   * `None` for a layout that may hold undeclared rows, unless `positions` keeps every position in
   * its own order, and then this spec itself. The claim says the undeclared rows sit at
   * `hash(key) % numPartitions` over *these* keys in *this* order, and both halves of a projection
   * can break it: narrowing or reordering loses co-location, and `toGrouped` sorts the keys, which
   * can change undeclared rows' partition indices.
   */
  private[physical] def projectedOnto(positions: Seq[Int]): Option[KeyedShuffleSpec] = {
    assert(joinKeyPositions.isEmpty, s"$this is already projected")
    if (partitioning.mayContainUnknownPartitionKeys) {
      Option.when(positions == partitioning.expressions.indices)(this)
    } else {
      // `toGrouped` dedups and sorts the keys, which is also how `GroupPartitionsExec` lays them
      // out. The deduplication gives `rank` the partition count the grouping delivers, and
      // sorting makes the equality check below compare against the sorted layout the spec was
      // built on, so a projection that changes nothing stays unprojected. Where
      // `createShuffleSpec` builds the spec, the sort also keeps it a shuffle template: the
      // other side of a one-side shuffle is laid out on exactly these keys, and a differing
      // order is rejected by `PartitioningCollection.fromPartitionings`. A spec that
      // `pairedProjections` builds is never a template: its pair takes the push path, which
      // aligns both grouping nodes on the merged keys it computes itself.
      val projected = partitioning.project(positions).toGrouped
      if (projected == partitioning) {
        Some(this)
      } else {
        Some(copy(partitioning = projected, joinKeyPositions = Some(positions)))
      }
    }
  }

  override def numPartitions: Int = partitioning.numPartitions

  override def isCompatibleWith(other: ShuffleSpec): Boolean = other match {
    // Here we check:
    //  1. both distributions have the same number of clustering keys
    //  2. both partitioning have the same number of partitions
    //  3. where either side is ungrouped on purpose, the pair is one of each: the side that
    //     spreads a key's splits (`SPLIT_FOR_JOIN`) and the side that repeats the group
    //     (`REPLICATED_FOR_JOIN`). An unstamped ungrouped layout serves no clustering, so only
    //     `compatibleAsIs` can offer one here, and its builder settles the side with a grouping
    //     node.
    //  4. partition expressions from both sides are compatible, which means:
    //    4.1 both sides have the same number of partition expressions
    //    4.2 for each pair of partition expressions at the same index, the corresponding
    //        partition keys must share overlapping positions in their respective clustering keys.
    //    4.3 each pair of partition expressions at the same index must describe one key space
    //        at one common cluster key position: both are the cluster key at one of the shared
    //        positions (a bare reference is that key), or both are functions of it, reached
    //        through a reference or by taking it as the transform's argument, and their transforms
    //        describe one space. Through a reference, a transform of an expression counts only
    //        against one over the same argument shape; when both take the shared key as their
    //        transform's argument, the shapes need not match. A pair the join would first reduce
    //        onto one key space does not count, see `areKeysCompatible`'s `allowReduce`.
    //  5. the partition values from both sides are following the same order.
    case otherSpec @ KeyedShuffleSpec(otherPartitioning, otherDistribution, _) =>
      distribution.clustering.length == otherDistribution.clustering.length &&
        numPartitions == otherSpec.numPartitions &&
        ((partitioning.ungroupingOrigin, otherPartitioning.ungroupingOrigin) match {
          case (None, None) => true
          case (Some(l), Some(r)) =>
            Set(l, r) == Set(SPLIT_FOR_JOIN, REPLICATED_FOR_JOIN)
          case _ => false
        }) &&
        areKeysCompatible(otherSpec, allowReduce = false) &&
        // The reason the types are asked as well as the rows is on `describesSameKeys`, so the
        // next site comparing keys cannot forget the type clause.
        partitioning.layout.describesSameKeys(otherPartitioning.layout)
    case ShuffleSpecCollection(specs) =>
      specs.exists(isCompatibleWith)
    case _ => false
  }

  /**
   * Whether the partition keys (i.e., partition expressions) are compatible between this and the
   * `other` spec.
   *
   * At every position the two sides share a clustering key, and each pair has to be compatible
   * there at one common cluster key position: both expressions are that key, or both are functions
   * of it, reached through a reference or by taking it as the transform's argument, and their
   * transforms describe one key space. See `isTransformExpressionCompatible`. The forms do not
   * mix: a side placed by its own key is not a function of it, so comparing transforms across the
   * two says nothing about where a matching row sits.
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
    expressions.length == otherExpressions.length && expressions.indices.forall { i =>
      isKeyCompatible(i, other, i, allowReduce && !unknownKeys)
    } && {
      // An unknown-keyed side co-locates only its declared keys, and the out-of-set routing is a
      // deterministic hash, so it can pair only with a side whose keys are a subset of those
      // declared keys (see `KeyedPartitioning.mayContainUnknownPartitionKeys`). Asking the shape
      // check with no reduce allowed keeps that comparison in one key space; a pair of bare keys
      // is answered by the identity clause instead, since a leaf names itself.
      //
      // Two unknown-keyed sides are compatible only when they agree on the declared keys *and*
      // their order: the out-of-set keys hash to the same-index partition on both sides, and a
      // `GroupPartitionsExec` regrouping re-labels each partition by that side's declared key, so
      // a differing declared order would push the out-of-set keys into different output
      // partitions and lose their matches. They also have to still route by that hash: a side a
      // regrouping moved off it reports `ROUTING_LOST`, and two such sides cannot pair this way.
      if (unknownKeys) {
        // Comparing the declared keys also asks that neither side's keys were reduced, since
        // reduced keys are in a space neither expression describes. A marked layout never carries
        // them: `canCreatePartitioning` requires `expressionsDescribeKeys` before
        // `KeyedShuffleSpec.createPartitioning` can mark anything, a `GroupPartitionsExec` that
        // reduces rewrites keys and so gives the keyed claim up, and
        // `ShuffledJoin.clearUnknownPartitionKeys` strips the marker a `PartitioningCollection`
        // would otherwise OR onto a merged layout. Asked rather than asserted, so that a producer
        // this misses costs a shuffle rather than the query.
        partitioning.expressionsDescribeKeys && other.partitioning.expressionsDescribeKeys && {
          if (partitioning.mayContainUnknownPartitionKeys &&
              other.partitioning.mayContainUnknownPartitionKeys) {
            partitioning.layout.routesUndeclaredRowsWith(other.partitioning.layout) &&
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

  /**
   * Whether this side's position `i` and `other`'s position `j` describe one key space, the
   * per-position question of [[areKeysCompatible]], which asks it with `j == i`, and of
   * [[pairedProjections]], which matches positions across the two sides.
   *
   * Two sides in the identity form at one common cluster key position sit in one key space as
   * they stand: the join equality puts matching rows in the same slot. `createPartitioning` builds
   * exactly this layout for a one-side shuffle, and `keysSatisfy` already admits the form.
   * `canPairAsItsKey` keeps a reduced key space and a transform whose argument is not a bare
   * column out of it.
   *
   * Otherwise both sides are functions of one cluster key position, and it has to be the same
   * position: both take that key as the transform's argument (`transformArgumentPositions`), or
   * both reach it through a reference (`keyPositions`). The join ties keys position by position,
   * so a function of one position and a reference to another are not one key space. A side in the
   * identity form is not a function of the key either: pairing `f(a)` with `f(b)` on `f` alone,
   * when the join is `f(a) = b`, would put matching rows in different partitions.
   *
   * Nor do two sides meet through a function that can split rows sharing the key, e.g.
   * `bucket(n, s)` over a collated `s`, which puts 'A' and 'a' in different partitions on each
   * side, so the pair would never meet them. The reference form pairs only at positions that
   * cover their key on both sides (`coveringPositions`), and `transformArgument` does not take
   * such an argument, so `pairedProjections` projects the position away or the sides shuffle
   * (SPARK-62150).
   */
  private def isKeyCompatible(
      i: Int,
      other: KeyedShuffleSpec,
      j: Int,
      allowReduce: Boolean): Boolean =
    pairsAsItsKey(i, other, j) || {
      val left = partitioning.expressions(i)
      val right = other.partitioning.expressions(j)
      (transformArgumentPositions(i).intersect(other.transformArgumentPositions(j)).nonEmpty &&
        isTransformExpressionCompatible(left, right, allowReduce, argumentsAreTheKey = true)) ||
        (keyPositions(i).intersect(other.keyPositions(j)).nonEmpty &&
          coveringPositions.contains(i) && other.coveringPositions.contains(j) &&
          isTransformExpressionCompatible(left, right, allowReduce, argumentsAreTheKey = false))
    }

  /**
   * The two specs this side and `other` co-partition on, each projected onto the positions where
   * the two meet, or `None` when no join can be planned on them. Both are unprojected specs
   * (`EnsureRequirements.createKeyedShuffleSpecs`); a projection in the result becomes that side's
   * `GroupPartitionsExec` projection. The planner asks this when it pairs two children for a join,
   * which reduces the keys afterwards, so a pair that a reduce lines up counts.
   *
   * Which positions survive depends on the pair, so the positions are matched across the two sides
   * (`KeyedPartitioning.maximumMatching`). Unless only `other` may hold undeclared rows, the pairs
   * follow this side's order, and both sides are projected onto their halves of the matching in
   * that order: an unmarked side may lose positions or be reordered. When only `other` may hold
   * undeclared rows the matching runs from `other`, so the pairs follow `other`'s order and this
   * side is the one that may lose positions or be reordered. A side that may hold undeclared rows
   * is kept whole in its own order or the pair is refused, and nothing is projected when both
   * sides may.
   *
   * Which pairs are tried is decided in three steps. A matching over only the partners that pair
   * as they stand (the identity form, the same function of alike result types in the reference
   * form, a pair an earlier join reduced together, or the same function of the shared key through
   * a transform argument; see `isTransformExpressionCompatible`) is taken when it pairs as many
   * positions as the largest matching, so sides whose positions pair as they stand position by
   * position stay unprojected. Otherwise the index-aligned pairing is kept when
   * [[areKeysCompatible]] accepts it, which keeps every position in its place. Otherwise the
   * largest matching is taken. For example, `[bucket(8, a), bucket(4, a)]` against
   * `[bucket(4, x)]` keeps `bucket(4, a)`.
   * {{{
   *   l.a = r.x AND l.a = r.y AND l.c = r.x, clustered on (a, a, c) and (x, y, x)
   *     this:  [bucket(4, a), bucket(4, c)]   partners: 0 -> [0, 1], 1 -> [0]
   *     other: [bucket(4, x), bucket(4, y)]   matching: (0, 1), (1, 0), so other is reordered
   *
   *   l.a = r.x AND l.d = r.y, clustered on (a, d) and (x, y)
   *     this:  [a, bucket(4, d)]              partners: 0 -> [], 1 -> [0]
   *     other: [bucket(4, y)]                 matching: (1, 0), so this side drops a
   * }}}
   *
   * Without `spark.sql.sources.v2.bucketing.allowKeysSubsetOfPartitionKeys` nothing is projected,
   * and [[areKeysCompatible]] decides the unprojected pair with the reduce allowed, so a pair that
   * only a reduce lines up still pairs unless a side may hold undeclared rows.
   *
   * A projected side must still pass `KeyedPartitioning.mayCoPartition`, and the projected pair
   * [[areKeysCompatible]]. The pairing is the one chosen as above; when one of these checks
   * refuses it, the largest matchings that give up one of its pairs are tried in turn. A matching
   * that would give up two or more pairs is not searched: the two sides then shuffle. Dropping a
   * position can make the layout coarser than shuffling both sides: `[bucket(4, a), bucket(8, a)]`
   * against `[bucket(4, x)]` runs on at most 4 partitions, the trade the subset permission makes
   * for a single child too.
   */
  def pairedProjections(other: KeyedShuffleSpec): Option[(KeyedShuffleSpec, KeyedShuffleSpec)] = {
    val thisMarked = partitioning.mayContainUnknownPartitionKeys
    val otherMarked = other.partitioning.mayContainUnknownPartitionKeys
    if (!SQLConf.get.v2BucketingAllowKeysSubsetOfPartitionKeys || (thisMarked && otherMarked)) {
      return Option.when(areKeysCompatible(other, allowReduce = true))((this, other))
    }
    // Downgraded for a marked side as `areKeysCompatible` does, so the matching and the final check
    // below agree on which positions pair.
    val allowReduce = !thisMarked && !otherMarked
    // A marked `other` runs the matching, which is the only way it keeps its own order.
    val (from, to) = if (otherMarked) (other, this) else (this, other)
    val toSize = to.partitioning.expressions.length
    // Each position's partners, in the order it prefers: the ones it pairs with as it stands,
    // then the ones a reduce lines up.
    val exactAndReduced = from.partitioning.expressions.indices.map { i =>
      (0 until toSize)
        .filter(j => from.isKeyCompatible(i, to, j, allowReduce))
        .partition(j => !allowReduce || from.isKeyCompatible(i, to, j, allowReduce = false))
    }
    val partners = exactAndReduced.map { case (exact, reduced) => exact ++ reduced }
    val largest = KeyedPartitioning.maximumMatching(partners, toSize)
    lazy val exactOnly = KeyedPartitioning.maximumMatching(exactAndReduced.map(_._1), toSize)
    // The pairing, in order of preference:
    // 1. `!allowReduce`: a side that may hold undeclared rows pairs only as it stands, so
    //    nothing is reduced and the largest matching is the pairing.
    // 2. `exactOnly.size == largest.size`: the partners that pair as they stand reach the
    //    largest size on their own, so taking them loses no position and does no reduce.
    // 3. `from.areKeysCompatible(to, allowReduce)`: some position needs a reduce, and the
    //    layouts are compatible at equal indices. Keep that pairing, as it can be finer than a
    //    largest matching that drops or reorders positions.
    // 4. Otherwise no pairing at equal indices is admitted, so no pairing is owed: take a
    //    largest matching, dropping or reordering positions as needed.
    val preferred =
      if (!allowReduce) {
        largest
      } else if (exactOnly.size == largest.size) {
        exactOnly
      } else if (from.areKeysCompatible(to, allowReduce)) {
        from.partitioning.expressions.indices.map(i => (i, i))
      } else {
        largest
      }
    def admits(spec: KeyedShuffleSpec): Boolean =
      spec.joinKeyPositions.isEmpty || spec.partitioning.mayCoPartition(spec.distribution)
    val tried = mutable.HashSet.empty[Seq[(Int, Int)]]
    def attempt(pairs: Seq[(Int, Int)]): Option[(KeyedShuffleSpec, KeyedShuffleSpec)] = {
      val oriented = if (otherMarked) pairs.map(_.swap) else pairs
      if (oriented.isEmpty || !tried.add(oriented)) {
        None
      } else {
        for {
          // A marked side is kept whole and in its own order, or the pair is refused.
          left <- projectedOnto(oriented.map(_._1))
          // Admit this side first, so a pair it refuses costs no projection of the other side.
          if admits(left)
          right <- other.projectedOnto(oriented.map(_._2))
          if admits(right) && left.areKeysCompatible(right, allowReduce)
        } yield (left, right)
      }
    }
    // Try the preferred pairing first. If a check refuses it, try the largest matchings that
    // each give up one of its pairs. Forbidding a pair lets the matching re-decide around it: the
    // position takes another partner, or the pairs around it move. A refusal is then not the end
    // of the two sides pairing up, which matters for checks on the whole projected layout, such
    // as the marked subset check: another matching may meet the marked side on keys it admits.
    // One pair is given up at most. Matchings that would give up two or more pairs are not
    // searched; if only a two-pair matching would plan, the two sides shuffle.
    attempt(preferred).orElse {
      preferred.iterator
        .map { case (i, j) =>
          KeyedPartitioning.maximumMatching(
            partners.updated(i, partners(i).filterNot(_ == j)), toSize)
        }
        .filter(_.size == largest.size)
        .flatMap(attempt)
        .nextOption()
    }
  }

  /**
   * Whether the pair's transforms describe one key space. The caller asks this only where the two
   * sides meet at one cluster key position as functions of it: both take that key as the
   * transform's argument (`argumentsAreTheKey`), or both reach it through `keyPositions`. When both
   * take the key as their argument, their arguments are that same key, so the argument shapes need
   * not match. A pair of bare keys is the identity form, answered in `isKeyCompatible`.
   */
  private def isTransformExpressionCompatible(
      left: Expression,
      right: Expression,
      allowReduce: Boolean,
      argumentsAreTheKey: Boolean): Boolean = {
    val overExpression = Seq(left, right).exists {
      case t: TransformExpression => !argumentsAreColumns(t)
      case _ => false
    }
    if (!argumentsAreTheKey && overExpression &&
        !argumentShape(left).exists(argumentShape(right).contains)) {
      // A transform of an expression pairs only with a transform over the same argument shape,
      // see `argumentsAreColumns`, unless both take the key itself as the argument
      // (`argumentsAreTheKey`).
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
        case (left: TransformExpression, right: TransformExpression) =>
          if (allowReduce && canReduceKeys) {
            left.isCompatible(right)
          } else {
            // With no reduce, a pair is read as it stands or not at all. Two result types leave
            // the two sides' keys of two types, which nothing reduces onto one.
            left.readsAsItStands(right)
          }
        // The reduce evaluates the transform rebuilt over the identity side's column, see
        // `canEvaluate`.
        case (_: AttributeReference, _: TransformExpression) |
             (_: TransformExpression, _: AttributeReference) =>
          allowReduce && canReduceKeys && canEvaluate(left) && canEvaluate(right)
        case _ => false
      }
    }
  }

  /**
   * Whether every argument of `transform` is a bare column. `isTransformExpressionCompatible` asks
   * it of both sides before it compares anything, and `templateFor` asks it of a reference-form
   * template. `rebuiltOver` asserts it.
   *
   * `keyPositions` pairs two sides up by the column each expression references. That pairing
   * describes one key space when the argument is the column itself. `bucket(4, b + 1)` is a
   * function of `b`, but not the same function of it as `bucket(4, x)` is of `x`. Nor is
   * `bucket(4, s.a)` the same function of `s` as `bucket(4, t.b)` is of `t`. So, through a
   * reference, such a transform pairs only with a transform over the same `argumentShape`, and
   * the two compare as two transforms of columns do, e.g. `bucket(4, b + 1)` with
   * `bucket(4, c + 1)` on a join `b = c`. When both sides take the shared cluster key itself as
   * their transform's argument (`argumentsAreTheKey`), the shapes need not match, e.g.
   * `bucket(4, b + 1)` clustered on `b + 1` with `bucket(4, x)` clustered on `x` on a join
   * `b + 1 = x`. A reduce of `bucket(8, b + 1)` onto `bucket(4, c + 1)` is fine too, since it
   * maps the partition keys and evaluates no argument. An identity side is not reduced onto such
   * a transform, since that would evaluate `id + 1` on keys the query never computes it for,
   * which can overflow.
   */
  private def argumentsAreColumns(transform: TransformExpression): Boolean =
    transform.children.forall(_.isInstanceOf[Attribute])

  /**
   * Whether `e` can pair as its own cluster key. A transform has to take a bare column, and must
   * not be in a reduced key space, which no expression of the pair describes. A transform over any
   * other argument does not pair through the identity form; it still pairs when both sides take
   * the shared key as their transform's argument, see `isKeyCompatible`.
   */
  private def canPairAsItsKey(e: Expression): Boolean = e match {
    case t: TransformExpression => t.reducedWith.isEmpty && argumentsAreColumns(t)
    case _ => true
  }

  /**
   * Whether this side's position `i` and `other`'s position `j` pair through the identity form,
   * see `isKeyCompatible`: both expressions are the shared cluster key, so their keys already equal
   * the join key's values and nothing reduces them.
   */
  private def pairsAsItsKey(i: Int, other: KeyedShuffleSpec, j: Int): Boolean =
    canPairAsItsKey(partitioning.expressions(i)) &&
      canPairAsItsKey(other.partitioning.expressions(j)) &&
      identityPositions(i).intersect(other.identityPositions(j)).nonEmpty

  /**
   * Whether Spark can evaluate `transform`, see `TransformExpression.evaluableFunction`. An
   * identity reduce evaluates it on the identity side's partition keys, and a one-side shuffle on
   * each row of the side it shuffles, both after rebuilding it over the other side's key. An
   * equi-join pairs two keys only when their types are equal apart from nullability and field
   * names (`BinaryComparison.sameType`), which `evaluableFunction` does not tell apart either. So
   * for a join, asking this of the reported transform answers it for the rebuilt one, and the
   * reported one keeps the answer. The keys of a cogroup that does not coerce them, e.g. a Pandas
   * or Arrow cogroup, need not share a type, see `createPartitioning`. True for anything that is
   * not a transform, which needs no call.
   *
   * A Scala class or object that extends `ScalarFunction` directly gets a mixin forwarder to the
   * default `produceResult`, which the lookup finds, so this is true even when the connector
   * implements neither `produceResult` nor `invoke`. Evaluating it then throws
   * `SCALAR_FUNCTION_NOT_COMPATIBLE`. Reflection cannot tell the forwarder from an override.
   */
  private def canEvaluate(expression: Expression): Boolean = expression match {
    case t: TransformExpression => t.evaluableFunction.isDefined
    case _ => true
  }

  /**
   * Fails planning when `rebuilt`, a transform laid out over the other child's cluster keys,
   * cannot take one of them, see `createPartitioning`. `columnType` is the type the transform was
   * written against.
   */
  private def checkRebuiltTransform(
      columnType: DataType,
      keys: Iterator[Expression],
      rebuilt: TransformExpression): Unit = {
    keys
      .find(key => !TransformExpression.keysStoredAlike(key.dataType, columnType))
      .map((_, Option.empty[Throwable]))
      .orElse(rebuilt.isEvaluableQuietly match {
        case Success(true) => None
        case evaluable => Some((rebuilt.children.head, evaluable.failed.toOption))
      })
      .foreach { case (key, cause) =>
        // `name()` and `inputTypes()` are connector code, which must not replace this error.
        val functionClass = rebuilt.function.getClass.getName
        val name = TransformExpression.orElse(rebuilt.function.name(), functionClass)
        throw QueryExecutionErrors.storagePartitionJoinKeyTypeMismatchError(
          rebuilt.numBucketsOpt.fold(name)(n => s"$name($n)"),
          columnType,
          TransformExpression.orElse(rebuilt.function.inputTypes().toSeq, Nil),
          key,
          cause.orNull)
      }
  }

  /**
   * `transform`, whose arguments are bare columns, with each replaced by `key`, which may be any
   * expression. Any other argument would lose what surrounds its column, e.g. the `+ 1` of
   * `bucket(4, b + 1)`.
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
    // `canReduceKeys` is the same condition `areKeysCompatible` consults: when it is false, for
    // example under partial clustering, only same-function pairs are admitted, and those already
    // share a key space, so neither side needs a reducer. Deriving one anyway lets a function that
    // reduces itself merge keys that were never meant to merge, so the spread side's expected
    // counts no longer match the groups it builds (SPARK-59234).
    if (!canReduceKeys) return (None, None)
    val results: Seq[(Option[KeyReducer], Option[KeyReducer])] =
      partitioning.expressions.indices.map { i =>
        (partitioning.expressions(i), other.partitioning.expressions(i)) match {
          // Both sides already hold the join key's values, so there is nothing to reduce.
          case _ if pairsAsItsKey(i, other, i) => (None, None)

          // Keys an earlier join already reduced live in a key space that neither expression
          // describes, so a reducer derived from those expressions would be applied to values it
          // was not built for. `areKeysCompatible` admits only the pair that was reduced together,
          // and that pair is already in one key space, so there is nothing left to reduce.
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
                // Only this side reduces. The reducer contract is r(f1(x)) = f2(x) where "="
                // matches both value and data type, so the reduced keys equal the target transform
                // applied to this side's child. Report the target transform (rebuilt over the
                // reporting partitioning's own argument by `GroupPartitionsExec`) instead of the
                // un-reduced `e1`, whose type can differ from the reduced keys. A connector that
                // violates the contract with a reducer of a different result type fails the
                // reduced-types check in `EnsureRequirements`, since the other side's keys are
                // typed by the target transform.
                KeyReducer(reducer, e2)
              } else {
                // Both sides reduce: the reduced keys are r1(f1(x)) = r2(f2(x)), which no single
                // transform describes. Report `e1` and mark it with the pairing that produced that
                // key space, so that whatever needs the keys' values refuses it, while the
                // partitionings that share the space are still recognised. What the keys are typed
                // at is the reducer's result type, and the layout carries it
                // (`KeyLayout.dataTypes`).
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

          // Identity transform on this side, arbitrary transform on the other side: create a
          // reducer that applies the other's transform to the raw identity values.
          // `areKeysCompatible` admitted this pair through the reference form, so `t`'s argument is
          // one bare column, and Spark can evaluate `t`, as far as `canEvaluate` can tell.
          // `isTransformExpressionCompatible` refuses any other argument or function here, and
          // `keyPositions` maps an expression with more references to no position.
          // `IdentityReducer` binds `a` to ordinal 0.
          case (a: AttributeReference, t: TransformExpression) =>
            (Some(KeyReducer(IdentityReducer(rebuiltOver(t, a)), t)), None)

          // Symmetric: identity transform on the other side.
          case (t: TransformExpression, a: AttributeReference) =>
            (None, Some(KeyReducer(IdentityReducer(rebuiltOver(t, a)), t)))

          case (_, _) => (None, None)
        }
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
      // Shuffling another child onto these partition keys assigns each key a single partition, so
      // an ungrouped partitioning cannot be reproduced: its duplicate keys live in more than one
      // partition. This is the local gate. Such a spec is not reachable in a planned tree for a
      // non-local reason -- `EnsureRequirements` wraps a child whose `KeyedPartitioning` does not
      // satisfy the distribution in a `GroupPartitionsExec` before it builds any spec -- so do not
      // read this clause as redundant.
      partitioning.isGrouped &&
      // The sibling laid out here routes its undeclared rows by `hash % numPartitions`, so it
      // lands where this side's own undeclared rows sit only while this layout still does too.
      partitioning.unknownKeysRouted &&
      // Every partition expression must be placeable by a template, which `templateFor` decides.
      // This also keeps the unprojected spec returned by `createShuffleSpec` for a marked
      // narrowing projection from being chosen as the best spec.
      templates.forall(_.isDefined) &&
      // A child lined up on these keys is co-partitioned only on the cluster keys they cover. So
      // the V2 co-partition key requirement applies here too. It uses a coverage rule, not the
      // positional match of `HashShuffleSpec`.
      partitioning.meetsCoPartitionKeyRequirement(distribution) &&
      // Shuffling another child onto these keys evaluates the partition expressions per row to
      // decide where each row goes, and reduced keys are not what those expressions compute.
      partitioning.expressionsDescribeKeys

  /**
   * How `createPartitioning` lays one position out on the other child. The identity template
   * takes the other child's key at `clusteringPosition` as it stands; the reference template
   * rebuilds a transform over bare columns over that key; the transform-argument template
   * rebuilds a transform whose single argument is the cluster key, replacing that argument with
   * the key.
   */
  private sealed trait ShuffleTemplate
  private case class IdentityTemplate(clusteringPosition: Int) extends ShuffleTemplate
  private case class ReferenceTemplate(clusteringPosition: Int) extends ShuffleTemplate
  private case class TransformArgumentTemplate(clusteringPosition: Int)
    extends ShuffleTemplate

  /**
   * How this layout lays position `i` out on another child, or `None` when no template places it.
   *
   * The identity template is preferred where it places the position: the expression is one of this
   * layout's cluster keys, so matching rows have equal keys there, and taking the other child's key
   * as it stands neither re-applies nor evaluates that transform. A transform that
   * `canPairAsItsKey` refuses is no identity template either, since the pair
   * `ValidateRequirements` judges afterwards needs the identity clause too.
   *
   * The reference template rebuilds where the identity template does not place the position. It
   * needs a reference mapping and bare-column arguments, because the rebuild replaces the
   * transform's arguments with the other child's key; anything around them (the `+ 1` of
   * `bucket(4, b + 1)`, the `.a` of `bucket(4, s.a)`) would be dropped.
   *
   * The transform-argument template rebuilds where neither of the above places the position: the
   * position is a transform whose single argument is a cluster key that stores equal values alike
   * (`KeyedPartitioning.transformArgument`), and the rebuild replaces that argument with the
   * other child's key at the position. Both rebuilds refuse a transform in a reduced key space,
   * whose keys are not what its function computes.
   */
  private def templateFor(i: Int): Option[ShuffleTemplate] = {
    val e = partitioning.expressions(i)
    // The identity form, gated by the pairing.
    val identity = e match {
      case t: TransformExpression if !canPairAsItsKey(t) => None
      case _ => identityPositions(i).headOption
    }
    // The reference form, a rebuild over a bare-column reference mapping. By-name at the `orElse`
    // below, so it is computed only where the identity form does not place the position.
    def reference: Option[Int] = e match {
      case t: TransformExpression
          if t.reducedWith.isEmpty && keyPositions(i).nonEmpty && argumentsAreColumns(t) =>
        keyPositions(i).headOption
      case _ => None
    }
    // The transform-argument form, a rebuild over the cluster key the transform takes.
    def transformArgument: Option[Int] = e match {
      case t: TransformExpression
          if t.reducedWith.isEmpty && transformArgumentPositions(i).nonEmpty =>
        transformArgumentPositions(i).headOption
      case _ => None
    }
    identity.map(IdentityTemplate)
      .orElse(reference.map(ReferenceTemplate))
      .orElse(transformArgument.map(TransformArgumentTemplate))
  }

  /** The decision for every position, made once: the partitioning and distribution are fixed. */
  private lazy val templates: IndexedSeq[Option[ShuffleTemplate]] =
    partitioning.expressions.indices.map(templateFor).toIndexedSeq

  /** Positions that can be reproduced on another child, not just used for grouping. */
  private[physical] def templatePositions: Seq[Int] =
    partitioning.expressions.indices.filter(i => templates(i).isDefined)

  /**
   * Whether Spark can evaluate what [[createPartitioning]] builds. Only a position a rebuilt
   * transform produces is evaluated; a position the identity template places takes the other
   * child's key. A consumer that lays children out on this layout's own expressions, such as
   * `PushDownShuffleExchangeThroughUnion`, has to ask that itself.
   */
  override lazy val canEvaluatePartitioning: Boolean =
    partitioning.expressions.zip(templates).forall {
      case (_, Some(IdentityTemplate(_))) => true
      case (e, Some(_)) => canEvaluate(e)
      case (_, None) => false
    }

  override def createPartitioning(clustering: Seq[Expression]): Partitioning = {
    assert(clustering.size == distribution.clustering.size,
      "Required distributions of join legs should be the same size.")
    val newExpressions = partitioning.expressions.indices.map { i =>
      (partitioning.expressions(i), templates(i)) match {
        case (te: TransformExpression, Some(ReferenceTemplate(position))) =>
          // `templateFor` admits this case only over bare columns. A key of another type than the
          // column, which the check below requires to be stored as it is, goes to the function by
          // storage, see `storedKey`. A join's key has the column's type, so its transform stays
          // equal to the layout's, which e.g. `UnionExec` compares.
          val key = clustering(position)
          rebuiltOver(te, key).copy(storedKey = !DataType.equalsStructurally(
            key.dataType, te.references.head.dataType, ignoreNullability = true))
        // The transform-argument template: the transform's argument was the cluster key, so the
        // rebuilt transform applies the same function to the other child's key at that position.
        case (te: TransformExpression, Some(TransformArgumentTemplate(position))) =>
          val key = clustering(position)
          te.copy(children = Seq(key), storedKey = !DataType.equalsStructurally(
            key.dataType, te.children.head.dataType, ignoreNullability = true))
        // The identity template: the other child's key at that position, which equals this
        // side's key for matching rows. `canCreatePartitioning` guarantees the position is
        // placeable, so the fallback is unreachable. The key's type is not checked against this
        // layout's column type, which only a cogroup that does not coerce its keys can tell apart
        // (SPARK-60782).
        case (_, Some(IdentityTemplate(position))) => clustering(position)
        case _ =>
          throw SparkException.internalError(
            s"Cannot lay a child out for ${partitioning.expressions(i)}: no key places it")
      }
    }
    // The child shuffled onto this layout is placed by evaluating what is built here, which would
    // fail on an executor. A caller has to ask `canEvaluatePartitioning` first, so a caller that
    // does not is a bug.
    assert(canEvaluatePartitioning,
      s"Cannot shuffle a child onto a layout Spark cannot evaluate: ${partitioning.expressions}")
    // A join's keys share their types, apart from nullability and field names, so that answers
    // for what is built too. A cogroup that does not coerce its keys, e.g. a Pandas or Arrow
    // cogroup, need not have them (SPARK-60782). Its other key can be stored otherwise than the
    // layout's column, e.g. an `INT` against a `BIGINT` column, or a string of another collation.
    // Where the function takes such a key, e.g. that `INT` through a widening cast, every row is
    // then placed with the keyed side's rows of its value, but the cogroup pairs its groups by
    // comparing the two sides' key rows, so they do not pair, or the cogroup fails, and falling
    // back to a hash shuffle would pair them wrongly too. So such a child fails here, while
    // planning, with
    // an error that names the key and its type. A key stored as the column is goes by storage and
    // is placed by the keyed side's bytes, see `storedKey`, unless the function cannot take it
    // even so, e.g. a nested decimal of more precision than declared, which fails here too.
    // This covers rebuilt transform positions only (the reference and transform-argument
    // templates); an identity position takes the other child's key as it stands (SPARK-60782).
    // The storage check comes first, since it needs no call, and a key it refuses is named. The
    // call over a key it takes is asked without logging, see `isEvaluableQuietly`, and what
    // resolving it throws is the error's cause.
    partitioning.expressions.indices.foreach { i =>
      (partitioning.expressions(i), templates(i), newExpressions(i)) match {
        case (te: TransformExpression, Some(ReferenceTemplate(_)), t: TransformExpression) =>
          checkRebuiltTransform(te.references.head.dataType,
            keyPositions(i).iterator.map(clustering), t)
        case (te: TransformExpression, Some(TransformArgumentTemplate(_)),
            t: TransformExpression) =>
          checkRebuiltTransform(te.children.head.dataType,
            transformArgumentPositions(i).iterator.map(clustering), t)
        case _ =>
      }
    }
    // The shuffled side is laid out on this side's partitions, so it shares their layout, with one
    // change. The child re-shuffled onto it may hold keys outside the declared set, so every
    // partitioning produced here carries the marker (see [[KeyLayout]]'s `@param`). Only the
    // shuffle loop reaches this call, and it carries no same-domain subset proof, so marking is
    // sound; it is conservative where the child's keys are in fact a known subset (identity key
    // [1] inside declared [1, 2]), a precision this path does not attempt.
    //
    // There is nothing to decide about `isCollapsed`: a later grouping of the shared key set
    // carries the same risk whichever side reports it.
    // One `copy`, so no intermediate node is built and discarded.
    partitioning.copy(
      expressions = newExpressions,
      layout = partitioning.layout.copy(unknownKeysOrigin = Some(HASH_ROUTING)))
  }
}

case class ShufflePartitionIdPassThroughSpec(
    partitioning: ShufflePartitionIdPassThrough,
    distribution: ClusteredDistribution) extends LeafShuffleSpec {

  /**
   * The positions of the partition expression's column in the clustering. A
   * `ShufflePartitionIdPassThrough` holds one expression, so this is one set.
   */
  lazy val keyPositions: BitSet =
    distribution.clusteringKeyPositions.getOrElse(
      partitioning.expr.child.canonicalized, BitSet.empty)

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

/**
 * A choice between several layouts, produced by [[PartitioningCollection.createShuffleSpec]].
 *
 * `specs` can hold a nested collection, since a [[PartitioningCollection]] can hold a nested one.
 * A collection has no `canEvaluatePartitioning` of its own: a child is shuffled onto one member,
 * so the planner asks it of that member, see [[ShuffleSpec.flatten]].
 */
case class ShuffleSpecCollection(specs: Seq[ShuffleSpec]) extends ShuffleSpec {
  require(specs.nonEmpty, "expected specs to be non-empty")

  override def isCompatibleWith(other: ShuffleSpec): Boolean = {
    specs.exists(_.isCompatibleWith(other))
  }

  override def canCreatePartitioning: Boolean =
    specs.exists(_.canCreatePartitioning)

  override def flatten: Seq[LeafShuffleSpec] = specs.flatMap(_.flatten)
}
