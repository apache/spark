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

package org.apache.spark.sql.execution.joins

import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeSet, Coalesce, Expression, TransformExpression}
import org.apache.spark.sql.catalyst.plans.{ExistenceJoin, FullOuter, InnerLike, JoinType, LeftAnti, LeftExistence, LeftOuter, LeftSemi, LeftSingle, RightOuter}
import org.apache.spark.sql.catalyst.plans.physical.{ClusteredDistribution, CoalescedHashPartitioning, CoalescedNullAwareHashPartitioning, Distribution, HashPartitioning, HashPartitioningLike, KeyedPartitioning, KeyedShuffleSpec, KeyLayout, NullAwareHashPartitioning, Partitioning, PartitioningCollection, UnknownPartitioning, UnspecifiedDistribution}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.DataType
import org.apache.spark.util.collection.Utils.sequenceToOption

/**
 * Holds common logic for join operators by shuffling two child relations
 * using the join keys.
 */
trait ShuffledJoin extends JoinCodegenSupport {
  import ShuffledJoin.KeyedInput

  def isSkewJoin: Boolean

  private lazy val canSpreadNullJoinKeys: Boolean = {
    // Only NULL keys on the preserved side of an outer or left anti join can create this skew:
    // they must be emitted, but cannot satisfy ordinary equi-join predicates. Non-preserved
    // NULL-keyed rows are filtered out by `=` and never emitted, so their reducer placement does
    // not matter here.
    //
    // Null-safe equality usually rewrites to non-null shuffle keys. The NullType corner can still
    // produce NULL shuffle keys, but shuffled join execution already treats those rows as
    // unmatched, so spreading them does not change the result.
    val preservedSideHasNullableKeys = joinType match {
      case LeftOuter | LeftAnti => leftKeys.exists(_.nullable)
      case RightOuter => rightKeys.exists(_.nullable)
      case FullOuter => leftKeys.exists(_.nullable) || rightKeys.exists(_.nullable)
      case _ => false
    }
    conf.getConf(SQLConf.SHUFFLE_SPREAD_NULL_JOIN_KEYS_ENABLED) &&
      preservedSideHasNullableKeys
  }

  override def nodeName: String = {
    if (isSkewJoin) super.nodeName + "(skew=true)" else super.nodeName
  }

  override def stringArgs: Iterator[Any] = super.stringArgs.toSeq.dropRight(1).iterator

  override def requiredChildDistribution: Seq[Distribution] = {
    if (isSkewJoin) {
      // We re-arrange the shuffle partitions to deal with skew join, and the new children
      // partitioning doesn't satisfy `ClusteredDistribution`.
      UnspecifiedDistribution :: UnspecifiedDistribution :: Nil
    } else if (canSpreadNullJoinKeys) {
      ClusteredDistribution(leftKeys, allowNullKeySpreading = true) ::
        ClusteredDistribution(rightKeys, allowNullKeySpreading = true) :: Nil
    } else {
      ClusteredDistribution(leftKeys) :: ClusteredDistribution(rightKeys) :: Nil
    }
  }

  override def outputPartitioning: Partitioning = joinType match {
    case _: InnerLike =>
      // Every `KeyedPartitioning` in the joined collection speaks the same declared key set (the
      // `PartitioningCollection` invariant), and `keysSatisfy` admits a marked side into it only
      // for full-key join keys, where the join equality ties every column of its claim: a row of
      // an undeclared key matches nothing on the accurate side and is filtered, so a marked
      // member alongside an unmarked one is spurious. Clear it here so consumers can take
      // members' markers at face value (see
      // `KeyedPartitioning.mayContainUnknownPartitionKeys`).
      PartitioningCollection.fromPartitionings(
        clearUnknownPartitionKeys(Seq(left.outputPartitioning, right.outputPartitioning)))
    case LeftSemi =>
      // A semi join emits only the left rows that match on the join keys, and a marked layout is
      // admitted only when its partition key is a function of those keys. The pairing admits an
      // unmarked right side only with its declared keys a subset of the marked left's on the same
      // key space (see `KeyedShuffleSpec.areKeysCompatible`), and commits the two sides on one key
      // sequence (see `EnsureRequirements`), so an undeclared left key matches nothing here and is
      // filtered: the left layout's marker is spurious on the output. The right side only proves
      // the marker spurious; it is not part of the output.
      leftSemiOutputPartitioning
    case LeftOuter | LeftSingle => left.outputPartitioning
    case RightOuter => right.outputPartitioning
    case FullOuter => fullOuterOutputPartitioning
    case LeftExistence(_) => left.outputPartitioning
    case x =>
      throw new IllegalArgumentException(
        s"ShuffledJoin should not take $x as the JoinType")
  }

  /**
   * Clears the `mayContainUnknownPartitionKeys` marker of every `KeyedPartitioning` in
   * `partitionings` when marked and unmarked keyed inputs meet in an `InnerLike` join. The
   * `LeftSemi` arm uses `clearUnknownPartitionKeysAbove`. See the call sites for why the marker can
   * be cleared.
   */
  private def clearUnknownPartitionKeys(
      partitionings: Seq[Partitioning]): Seq[Partitioning] = {
    // One cached keyed member answers per input instead of re-flattening a left-deep join
    // chain, and keyless inputs drop out of the `flatMap` rather than reading as unmarked. The
    // all-unmarked path must reach no `copy`: `transform`'s `fastEquals` would compare every
    // partition key.
    val representatives = partitionings.map(PartitioningCollection.representativeOf)
    val markers = representatives.flatten.map(_.mayContainUnknownPartitionKeys)
    if (markers.isEmpty || markers.forall(_ == markers.head)) {
      partitionings
    } else {
      // The whole input has to come out holding one layout object, not merely equal ones.
      // `PartitioningCollection.fromPartitionings` returns a member untouched only where its layout
      // is `eq` the canonical one, so a fresh copy here would make the unmarked side rebuild, and
      // re-check the collection's invariant, on every `outputPartitioning` call.
      //
      // The guard above means an unmarked side exists, so its layout is the one to keep. The `eq`
      // on the keys is what makes this free: the two sides share that reference wherever they were
      // laid out on one another, which is the shape this arm is for, and where they do not the
      // copy is used without walking the keys twice.
      val unmarkedLayout = representatives.flatten
        .find(!_.mayContainUnknownPartitionKeys).map(_.layout)
      partitionings.zip(representatives).map {
        case (partitioning: Partitioning with Expression, Some(representative))
            if representative.mayContainUnknownPartitionKeys =>
          clearedPartitioning(partitioning, representative, unmarkedLayout)
        case (p, _) => p
      }
    }
  }

  /**
   * `target` with its `mayContainUnknownPartitionKeys` marker cleared, when the other side of the
   * join reports an unmarked keyed layout whose declared keys are contained in the target's and
   * whose expressions still describe those keys. Used by the `LeftSemi` arm, which outputs only
   * the target: the join's equality filters the target's undeclared rows only with that relation,
   * whose other half, that equal join keys give equal partition keys, is the pairing gate's (see
   * the call site). The target is returned untouched unless the other side is unmarked, keyed,
   * on the target's key types and declares no key the target does not, and both sides' expressions
   * still describe their keys. The other side's own partitioning is never rewritten.
   */
  private def clearUnknownPartitionKeysAbove(
      target: Partitioning,
      otherSide: => Partitioning): Partitioning = {
    PartitioningCollection.representativeOf(target) match {
      case Some(representative) if representative.mayContainUnknownPartitionKeys =>
        val targetKeys = representative.layout.partitionKeys
        val targetDataTypes = representative.layout.dataTypes
        PartitioningCollection.representativeOf(otherSide)
          .filterNot(_.mayContainUnknownPartitionKeys)
          .filter(otherSideRep =>
            representative.expressionsDescribeKeys && otherSideRep.expressionsDescribeKeys)
          .map(_.layout)
          .filter(_.dataTypes == targetDataTypes)
          .filter(otherSideLayout =>
            (otherSideLayout.partitionKeys eq targetKeys) ||
              otherSideLayout.partitionKeys.forall(targetKeys.toSet.contains))
          .map(otherSideLayout => clearedPartitioning(
            target.asInstanceOf[Partitioning with Expression],
            representative, Some(otherSideLayout)))
          .getOrElse(target)
      case _ => target
    }
  }

  /**
   * `partitioning` with `representative`'s marker cleared. `canonicalLayout` is reused as the
   * cleared layout when it already agrees with the copy, so the members that agree keep their
   * instance.
   */
  private def clearedPartitioning(
      partitioning: Partitioning with Expression,
      representative: KeyedPartitioning,
      canonicalLayout: Option[KeyLayout]): Partitioning = {
    val copied = representative.layout.copy(unknownKeysOrigin = None)
    val cleared = canonicalLayout
      .filter(l => (l.partitionKeys eq copied.partitionKeys) && l == copied)
      .getOrElse(copied)
    partitioning.transform {
      case k: KeyedPartitioning => k.copy(layout = cleared)
    }.asInstanceOf[Partitioning]
  }

  /**
   * The output partitioning of a LEFT SEMI join: the left's, with the marker cleared when the
   * right side witnesses that it is spurious (see the `LeftSemi` arm). `outputPartitioning` is a
   * `def` read repeatedly during planning and re-planning, and clearing walks the partition keys,
   * so the result is fixed once per node.
   */
  private lazy val leftSemiOutputPartitioning: Partitioning =
    clearUnknownPartitionKeysAbove(left.outputPartitioning, right.outputPartitioning)

  /**
   * The output partitioning of a FULL OUTER join, rebuilt on the coalesced join keys per
   * partition expression, or `UnknownPartitioning` where that is not sound.
   *
   * Neither side's partitioning describes the output: a NULL-padded row of one side was placed by
   * the other side's key. The coalesced key does describe every row. A matched row has equal keys
   * on both sides, and an unmatched row has its own key next to NULLs, so it sits in the partition
   * its coalesced key describes. For hash layouts, that takes three things:
   *  - the two sides are co-partitioned hash layouts, so the i-th expressions of the two sides are
   *    the two sides of one join key pair and hash into the same partition space;
   *  - every key evaluates to NULL on a NULL-padded row (see `isNullOnNullPadding`);
   *  - every key is deterministic, which holds as a join condition cannot be non-deterministic.
   * A null-aware side may have spread its NULL-keyed rows, and each of those has a NULL in its
   * coalesced key, so the output is null-aware whenever either side is.
   *
   * Compatible grouped keyed layouts retain their keys. For a unary transform f, report
   * f(coalesce(l, r)) so the unmatched row supplies the input even when f(NULL) is non-NULL.
   *
   * Every sound pair of the children's members is reported, each in the two argument orders of
   * `coalescedKeys`, in a `PartitioningCollection`.
   */
  @transient private lazy val fullOuterOutputPartitioning: Partitioning = {
    val leftPartitioning = left.outputPartitioning
    val leftMembers = PartitioningCollection.flatten(leftPartitioning)
    lazy val rightMembers = PartitioningCollection.flatten(right.outputPartitioning)
    // Spreading is allowed here rather than read from `requiredChildDistribution`, which follows
    // the live `spark.sql.shuffle.spreadNullJoinKeys.enabled`. A null-aware side then pairs with a
    // strict one however the conf has changed since planning, and the output takes the null-aware
    // shape, which is sound either way.
    val leftDist = ClusteredDistribution(leftKeys, allowNullKeySpreading = true)
    val rightDist = ClusteredDistribution(rightKeys, allowNullKeySpreading = true)
    lazy val rightHashes = hashPartitionings(rightMembers, right.outputSet)
    val hashes = for {
      l <- hashPartitionings(leftMembers, left.outputSet)
      r <- rightHashes
      p <- coalescedPartitionings(l, leftDist, r, rightDist)
    } yield p
    val keyed = coalescedKeyedPartitionings(leftMembers, leftDist, rightMembers, rightDist)
    val coalesced = hashes ++ keyed
    if (coalesced.isEmpty) {
      UnknownPartitioning(leftPartitioning.numPartitions)
    } else {
      PartitioningCollection(coalesced)
    }
  }

  /**
   * The hash members of `partitionings` whose every expression is NULL on the rows that pad
   * `side` (see `isNullOnNullPadding`).
   */
  private def hashPartitionings(
      partitionings: Seq[Partitioning],
      side: AttributeSet): Seq[HashPartitioningLike] =
    partitionings.collect {
      case h: HashPartitioningLike if h.expressions.forall(isNullOnNullPadding(_, side)) => h
    }

  private def coalescedPartitionings(
      leftPartitioning: HashPartitioningLike,
      leftDist: ClusteredDistribution,
      rightPartitioning: HashPartitioningLike,
      rightDist: ClusteredDistribution): Seq[Partitioning] = {
    // Compatibility pairs the i-th expressions of the two sides by join key position, and for a
    // coalesced pair also requires the same reducer boundaries.
    val compatible = leftPartitioning.createShuffleSpec(leftDist)
      .isCompatibleWith(rightPartitioning.createShuffleSpec(rightDist))
    if (!compatible) return Nil

    // A compatible pair has the same number of partitions and, if coalesced, the same boundaries,
    // so either side fits, and a null-aware side is the one to keep. An unknown kind gives none.
    val candidatePartitioning = rightPartitioning match {
      case _: NullAwareHashPartitioning | _: CoalescedNullAwareHashPartitioning => rightPartitioning
      case _: HashPartitioning | _: CoalescedHashPartitioning => leftPartitioning
      case _ => return Nil
    }
    val keyPairs = leftPartitioning.expressions.zip(rightPartitioning.expressions)
    coalescedKeys(keyPairs).map { keys =>
      candidatePartitioning.withNewChildren(keys).asInstanceOf[Partitioning]
    }
  }

  /**
   * The coalesced keys of `keyPairs` with every key left first, and with every key right first.
   * For keys that pass `isNullOnNullPadding`, `Coalesce(l, r)` and `Coalesce(r, l)` agree on every
   * output row: a matched row has equal keys, and an unmatched row has a NULL on the other side.
   * The partitioning claim reports only these two uniform orders. A sort merge join can use
   * the corresponding expressions as ordering alternatives at each key position without
   * enumerating mixed orders.
   *
   * The attributes are nullable, as in `output`. A child's non-nullable attribute would let the
   * optimizer simplify `coalesce(k, ...)` to `k` once the claim is recorded in a plan, such as a
   * checkpointed `LogicalRDD`, though `k` is NULL on the rows padding its side.
   */
  protected def coalescedKeys(keyPairs: Seq[(Expression, Expression)]): Seq[Seq[Expression]] = {
    val coalesced = coalescedKeyPairs(keyPairs)
    if (coalesced.isEmpty) return Nil

    val (leftFirst, rightFirst) = coalesced.unzip
    Seq(leftFirst, rightFirst)
  }

  protected def coalescedKeyPairs(
      keyPairs: Seq[(Expression, Expression)]): Seq[(Expression, Expression)] = {
    // Join equality compares fields by position, but a checkpointed LogicalRDD must be able
    // to resolve every Coalesce, which requires compatible struct field names.
    val canCoalesce = keyPairs.forall { case (l, r) =>
      DataType.equalsIgnoreNullability(l.dataType, r.dataType)
    }
    if (!canCoalesce) return Nil

    def nullable(e: Expression): Expression = e.transform {
      case a: Attribute => a.withNullability(true)
    }
    keyPairs.map { case (l, r) =>
      val (nl, nr) = (nullable(l), nullable(r))
      (Coalesce(Seq(nl, nr)), Coalesce(Seq(nr, nl)))
    }
  }

  /**
   * Whether `e` is NULL whenever every attribute of `side` is NULL, as on the rows FULL OUTER
   * pads with NULLs for that side. Conservative: an attribute of `side` is, so is a
   * null-intolerant expression over at least one such child, and so is a `Coalesce` all of whose
   * children are, such as the merged key of a lower FULL OUTER join. `coalesce(a.x, 0)` is not,
   * since it is 0 on a padded row, so the coalesced key of an unmatched row of the other side
   * would not necessarily preserve that row's partitioning or ordering.
   */
  protected def isNullOnNullPadding(e: Expression, side: AttributeSet): Boolean = e match {
    case a: Attribute => side.contains(a)
    case c: Coalesce => c.children.forall(isNullOnNullPadding(_, side))
    case _ => e.nullIntolerant && e.children.exists(isNullOnNullPadding(_, side))
  }

  override def output: Seq[Attribute] = {
    joinType match {
      case _: InnerLike =>
        left.output ++ right.output
      case LeftOuter | LeftSingle =>
        left.output ++ right.output.map(_.withNullability(true))
      case RightOuter =>
        left.output.map(_.withNullability(true)) ++ right.output
      case FullOuter =>
        (left.output ++ right.output).map(_.withNullability(true))
      case j: ExistenceJoin =>
        left.output :+ j.exists
      case LeftExistence(_) =>
        left.output
      case x =>
        throw new IllegalArgumentException(
          s"${getClass.getSimpleName} not take $x as the JoinType")
    }
  }

  private def keyedInputs(
      partitionings: Seq[Partitioning],
      side: AttributeSet,
      distribution: ClusteredDistribution): Seq[KeyedInput] = {

    def input(e: Expression): Option[Attribute] = e match {
      case a: Attribute => Some(a)
      // Equality of transform results alone does not tie the input columns together.
      case t @ TransformExpression(_, Seq(a: Attribute), _, _, _)
          if !distribution.isClusterKey(t) => Some(a)
      case _ => None
    }
    // Compare the reported layout directly. createShuffleSpec can project and regroup it.
    partitionings.flatMap {
      case k: KeyedPartitioning if k.isGrouped && k.expressionsDescribeKeys =>
        sequenceToOption(k.expressions.map(input))
          .filter(_.forall(side.contains))
          .map(attributes => KeyedInput(KeyedShuffleSpec(k, distribution), attributes))
      case _ => None
    }
  }

  private def coalescedKeyedPartitionings(
      leftMembers: Seq[Partitioning],
      leftDist: ClusteredDistribution,
      rightMembers: => Seq[Partitioning],
      rightDist: ClusteredDistribution): Seq[Partitioning] = {

    val leftInputs = keyedInputs(leftMembers, left.outputSet, leftDist)
    lazy val rightInputs = keyedInputs(rightMembers, right.outputSet, rightDist)
    if (leftInputs.isEmpty || rightInputs.isEmpty) return Nil
    // All grouped members on each side share a layout, so compare the partition keys once.
    val leftLayout = leftInputs.head.layout
    val rightLayout = rightInputs.head.layout
    if (!leftLayout.isAlignedWith(rightLayout)) return Nil
    // FULL OUTER retains unmatched rows, including undeclared keys from either side.
    val layout = leftLayout.copy(
      isCollapsed = leftLayout.isCollapsed || rightLayout.isCollapsed,
      unknownKeysOrigin = KeyedPartitioning.combine(
        Seq(leftLayout.unknownKeysOrigin, rightLayout.unknownKeysOrigin)))

    for {
      l <- leftInputs
      r <- rightInputs
      if l.spec.isCompatibleIgnoringKeyValues(r.spec)
      keys <- coalescedKeys(l.attributes.zip(r.attributes))
    } yield {
      val expressions = l.spec.partitioning.expressions.zip(keys).map {
        case (t: TransformExpression, key) => t.copy(children = Seq(key))
        case (_, key) => key
      }
      KeyedPartitioning(expressions, layout)
    }
  }
}

object ShuffledJoin {
  private case class KeyedInput(spec: KeyedShuffleSpec, attributes: Seq[Attribute]) {
    def layout: KeyLayout = spec.partitioning.layout
  }

  /**
   * Whether replicating the right side over splits of the left cannot change the result. The
   * right partition then reaches every left split, so no output row may come from a right row
   * alone. Every join that drops unmatched right rows qualifies: its output is one row per left
   * row or one per matching pair, and each left row still lands in exactly one split.
   */
  def canDuplicateRightSide(joinType: JoinType): Boolean = joinType match {
    case _: InnerLike | LeftOuter | LeftSingle | LeftExistence(_) => true
    case _ => false
  }

  /**
   * Whether replicating the left side over splits of the right cannot change the result. Every
   * output row must then be tied to one right row. The left-preserving joins are out for that
   * reason, and so is LeftSemi: it drops unmatched left rows yet emits one row per left row, so
   * a left row matching in two right splits would come out twice.
   */
  def canDuplicateLeftSide(joinType: JoinType): Boolean = joinType match {
    case _: InnerLike | RightOuter => true
    case _ => false
  }
}
