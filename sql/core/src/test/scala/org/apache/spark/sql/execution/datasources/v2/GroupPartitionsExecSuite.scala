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

package org.apache.spark.sql.execution.datasources.v2

import java.util.concurrent.atomic.AtomicInteger

import scala.collection.immutable.BitSet

import org.apache.spark.{Partition, SparkConf, SparkContext, SparkException, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.scheduler.ExecutorCacheTaskLocation
import org.apache.spark.serializer.JavaSerializer
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Add, Ascending, Attribute, AttributeReference, CodegenObjectFactoryMode, Expression, Literal, SortOrder, TransformExpression, UnaryExpression}
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, ExprCode}
import org.apache.spark.sql.catalyst.plans.physical.{ClusteredDistribution, HASH_ROUTING, KeyedPartitioning, KeyedShuffleSpec, KeyReducer, OrderedDistribution, Partitioning, PartitioningCollection, REPLICATED_FOR_JOIN, SPLIT_FOR_JOIN, UngroupingOrigin, UnknownPartitioning}
import org.apache.spark.sql.catalyst.util.DateTimeTestUtils.date
import org.apache.spark.sql.catalyst.util.InternalRowComparableWrapper
import org.apache.spark.sql.connector.catalog.functions.{BucketFunction, BucketReducer, DaysFunctionWithToYearsReducerWithLongResult, DaysToYearsReducerWithLongResult, Reducer, YearsFunction, YearsFunctionWithToYearsReducerWithLongResult}
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.{DummySparkPlan, InputAdapter, LeafExecNode, SafeForKWayMerge, SparkPlan, UnaryExecNode}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{DataType, IntegerType, LongType, TimestampType}
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.tags.DataSourceV2Test

@DataSourceV2Test
class GroupPartitionsExecSuite extends SharedSparkSession {

  private val exprA = AttributeReference("a", IntegerType)()
  private val exprB = AttributeReference("b", IntegerType)()
  private val exprC = AttributeReference("c", IntegerType)()

  private def row(a: Int): InternalRow = InternalRow.fromSeq(Seq(a))
  private def row(a: Int, b: Int): InternalRow = InternalRow.fromSeq(Seq(a, b))

  test("SPARK-59057: the output flag reports what this node's grouping merges") {
    // Keys [(1,1), (1,2), (2,1)] projected onto position 0 give [1, 1, 2]. The first two groups
    // cover keys the child held apart, the third does not.
    val keys = Seq(row(1, 1), row(1, 2), row(2, 1))
    def gpe(joinKeyPositions: Option[Seq[Int]],
        expected: Option[Seq[(InternalRowComparableWrapper, Int)]] = None,
        distribute: Boolean = false,
        childCollapsed: Boolean = false): KeyedPartitioning = {
      val childKp = KeyedPartitioning(Seq(exprA, exprB), keys)
        .withLayout(_.copy(isCollapsed = childCollapsed))
      GroupPartitionsExec(DummySparkPlan(outputPartitioning = childKp), joinKeyPositions,
        expected.map { keys =>
          val role = if (distribute) { SPLIT_FOR_JOIN } else { REPLICATED_FOR_JOIN }
          val specs = keys.map { case (_, count) => ExpectedKeySpec(count, role) }
          KeyAlignment(keys.map(_._1), Some(specs))
        })
        .outputPartitioning.asInstanceOf[KeyedPartitioning]
    }
    def keyOf(a: Int): InternalRowComparableWrapper =
      InternalRowComparableWrapper(row(a), Seq(exprA))

    assert(!gpe(None).isCollapsed,
      "no projection, so every group covers the one key it was built from")
    assert(gpe(Some(Seq(0))).isCollapsed, "keys (1,1) and (1,2) are merged into key 1")
    assert(gpe(None, childCollapsed = true).isCollapsed, "the child's flag is sticky")

    // The keys the join agreed on decide it. Keeping key 1 keeps the merge, keeping only key 2
    // does not, and that holds however the splits of a kept key are laid out afterwards. Key 1 has
    // two child splits, which is the split count `EnsureRequirements` derives for it.
    Seq(false, true).foreach { distribute =>
      assert(gpe(Some(Seq(0)), Some(Seq(keyOf(1) -> 2, keyOf(2) -> 1)), distribute).isCollapsed,
        s"distribute=$distribute: the merged key 1 survives")
      assert(!gpe(Some(Seq(0)), Some(Seq(keyOf(2) -> 1)), distribute).isCollapsed,
        s"distribute=$distribute: only key 2 survives, and it merges nothing")
    }
  }

  test("SPARK-59436: plain alignment reuses the expected keys without per-key specs") {
    val child = DummySparkPlan(outputPartitioning =
      KeyedPartitioning(Seq(exprA), Seq(row(1), row(1), row(2))))
    val keys = Seq(2, 1, 3).map(i => InternalRowComparableWrapper(row(i), Seq(exprA)))
    Seq(keys, Seq.empty).foreach { expected =>
      val gpe = GroupPartitionsExec(child, keyAlignment = Some(KeyAlignment(expected)))
      assert(gpe.grouping.layout.partitionKeys eq expected)
      assert(gpe.numExpectedKeys.contains(expected.size))
      assert(gpe.expectedKeySpecs.isEmpty)
      assert(gpe.grouping.layout.ungroupingOrigins.isEmpty)
      assert(gpe.simpleString(10).contains(s"ExpectedPartitionKeys: ${expected.size}"))
      assert(gpe.metrics.contains("numPrunedPartitions"))
      assert(!gpe.distributePartitions && !gpe.isSkew)
    }
  }

  test("SPARK-59436: alignment derives shared and mixed origins from reservations") {
    val keys = Seq(1, 2).map(i => InternalRowComparableWrapper(row(i), Seq(exprA)))
    val split = ExpectedKeySpec(2, SPLIT_FOR_JOIN)
    val repeat = ExpectedKeySpec(2, REPLICATED_FOR_JOIN)
    intercept[IllegalArgumentException] {
      KeyAlignment(keys, Some(Seq(split)))
    }
    val empty = KeyAlignment(Nil, Some(Nil))
    assert(!empty.hasMixedOrigins && empty.ungroupingOrigin.isEmpty)
    val uniform = KeyAlignment(keys, Some(Seq(repeat, repeat)))
    assert(!uniform.hasMixedOrigins && uniform.ungroupingOrigin.contains(REPLICATED_FOR_JOIN))
    val unclaimed = uniform.copy(claimOrigins = false)
    assert(!unclaimed.hasMixedOrigins && unclaimed.ungroupingOrigins.isEmpty)
    val mixed = uniform.copy(specs = Some(Seq(split, repeat)))
    assert(mixed.hasMixedOrigins && mixed.ungroupingOrigin.isEmpty)
    assert(mixed.ungroupingOrigins.contains(Seq(
      SPLIT_FOR_JOIN, SPLIT_FOR_JOIN, REPLICATED_FOR_JOIN, REPLICATED_FOR_JOIN)))
  }

  test("SPARK-59575: repeated expected partition keys fail fast") {
    // A repeated key the child holds would emit one group twice under a grouped report.
    def keyOf(a: Int): InternalRowComparableWrapper =
      InternalRowComparableWrapper(row(a), Seq(exprA))
    val child = DummySparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), Seq(row(1), row(2), row(3))))
    val e = intercept[AssertionError] {
      GroupPartitionsExec(child,
        keyAlignment = Some(KeyAlignment(Seq(keyOf(1), keyOf(1), keyOf(2)))))
    }
    assert(e.getMessage.contains("must be distinct"))
  }

  test("SPARK-59234: the replicate branch emits numSplits entries and does not overflow") {
    // A key holding more splits than its expected count is replicated one entry per expected
    // partition rather than one per split. REPLICATED_FOR_JOIN takes the else branch, which emits
    // exactly numSplits entries per key whatever the split count, so it cannot overflow.
    val childKp = KeyedPartitioning(Seq(exprA, exprB), Seq(row(1, 1), row(1, 2)))
    def keyOf(a: Int): InternalRowComparableWrapper =
      InternalRowComparableWrapper(row(a), Seq(exprA))
    val gpe = GroupPartitionsExec(DummySparkPlan(outputPartitioning = childKp),
      joinKeyPositions = Some(Seq(0)),
      keyAlignment = Some(KeyAlignment(
        Seq(keyOf(1)),
        Some(Seq(ExpectedKeySpec(1, REPLICATED_FOR_JOIN))))))
    assert(gpe.groupedPartitions.map(_._2) === Seq(Seq(0, 1)),
      "the one expected partition replicates both splits")
  }

  test("SPARK-59121: a node with no reducers keeps the child's reduced key marker") {
    // This node re-reports the child's expressions, projected to `joinKeyPositions`. A reduce that
    // happened below it has to survive that, or a further join above reads the reported transform
    // as if it still described the keys.
    val reducedExpr = TransformExpression(BucketFunction, Seq(Literal(12), exprA), BitSet(0))
      .reducedTogetherWith(TransformExpression(BucketFunction, Seq(Literal(8), exprA), BitSet(0)))
    val child = DummySparkPlan(outputPartitioning =
      KeyedPartitioning(Seq(reducedExpr, exprB), Seq(row(1, 10), row(2, 20), row(1, 30))))
    val gpe = GroupPartitionsExec(child, joinKeyPositions = Some(Seq(0)))

    assert(gpe.reducers.isEmpty, "test setup: this node reduces nothing itself")
    gpe.outputPartitioning match {
      case kp: KeyedPartitioning =>
        assert(kp.expressions === Seq(reducedExpr), "the projection keeps the marked expression")
        assert(!kp.expressionsDescribeKeys)
      case other => fail(s"Expected KeyedPartitioning, got $other")
    }

    // Same for a node that reduces the other position. The position it does not reduce passes
    // through, marker and all.
    val reducingGpe = GroupPartitionsExec(child, reducers = Some(Seq(None, Some(
      KeyReducer(BucketReducer(2),
        TransformExpression(BucketFunction, Seq(Literal(2), exprB), BitSet(0)))))))
    reducingGpe.outputPartitioning match {
      case kp: KeyedPartitioning =>
        assert(kp.expressions.head === reducedExpr, "the unreduced position keeps its marker")
        assert(!kp.expressionsDescribeKeys)
      case other => fail(s"Expected KeyedPartitioning, got $other")
    }
  }

  test("SPARK-50593: a reduce keeps an expression member in its partner's key space") {
    // Two sides reduced together by % 4, each a collection of a column member and an expression
    // member. Rebuilding the reduced expression over a member's argument must rebuild the partner
    // it records the same way, or the two expression members stop sharing a key space.
    val id = AttributeReference("id", IntegerType)()
    val y = AttributeReference("y", IntegerType)()
    def bucket(n: Int, arg: Expression): TransformExpression =
      TransformExpression(BucketFunction, Seq(Literal(n), arg), BitSet(0))
    def side(n: Int, col: Attribute, other: Int, otherCol: Attribute): GroupPartitionsExec = {
      val columnMember = KeyedPartitioning(Seq(bucket(n, col)), Seq(row(0), row(1)))
      val exprMember = columnMember.copy(expressions = Seq(bucket(n, Add(col, Literal(1)))))
      val child = DummySparkPlan(outputPartitioning =
        PartitioningCollection(Seq(columnMember, exprMember)))
      GroupPartitionsExec(child, reducers = Some(Seq(Some(KeyReducer(BucketReducer(4),
        bucket(n, col).reducedTogetherWith(bucket(other, otherCol)))))))
    }
    def members(gpe: GroupPartitionsExec): Seq[TransformExpression] =
      gpe.outputPartitioning.asInstanceOf[PartitioningCollection].partitionings.map {
        case kp: KeyedPartitioning => kp.expressions.head.asInstanceOf[TransformExpression]
        case other => fail(s"Expected KeyedPartitioning, got $other")
      }
    val Seq(leftColumn, leftExpr) = members(side(8, id, 12, y))
    val Seq(rightColumn, rightExpr) = members(side(12, y, 8, id))

    assert(leftColumn.hasSameReducedKeys(rightColumn), "column members")
    assert(leftExpr.hasSameReducedKeys(rightExpr), "expression members")
    assert(!leftColumn.hasSameReducedKeys(rightExpr), "a column member and an expression member")
  }

  test("SPARK-50593: a reduce rebuilds the reduced transform over a member's literal") {
    // Members [a, b] and [c, 1] share one layout. Projected onto [1, 0] they are [b, a] and
    // [1, c], and only projected position 0 is reduced, so [1, c] has the reduced transform
    // rebuilt over its literal there.
    val kp = KeyedPartitioning(Seq(exprA, exprB), Seq(row(1, 4), row(2, 5)))
    val literalMember = kp.copy(expressions = Seq(exprC, Literal(1)))
    val child =
      DummySparkPlan(outputPartitioning = PartitioningCollection(Seq(kp, literalMember)))
    val reduced = TransformExpression(BucketFunction, Seq(Literal(2), exprB), BitSet(0))
    val gpe = GroupPartitionsExec(child, joinKeyPositions = Some(Seq(1, 0)),
      reducers = Some(Seq(Some(KeyReducer(BucketReducer(2), reduced)), None)))
    def members(plan: GroupPartitionsExec): Seq[Seq[Expression]] =
      PartitioningCollection.flatten(plan.outputPartitioning)
        .collect { case k: KeyedPartitioning => k.expressions }
    val overLiteral = reduced.rewriteColumnSlots(_ => Literal(1))
    assert(members(gpe) == Seq(Seq(reduced, exprA), Seq(overLiteral, exprC)))
    // The reduced transform can be over a literal itself, e.g. where the other side is laid out
    // on one. Each member's column takes its place there.
    val ontoLiteral = GroupPartitionsExec(DummySparkPlan(outputPartitioning = kp),
      joinKeyPositions = Some(Seq(1, 0)),
      reducers = Some(Seq(Some(KeyReducer(BucketReducer(2), overLiteral)), None)))
    assert(members(ontoLiteral) == Seq(Seq(reduced, exprA)))
  }

  test("SPARK-59285: a reduced key space's type reaches the reported partitioning with no key " +
      "left") {
    // A both-sides reduce is the shape whose reported expression does not produce the key type. The
    // reduce lands on `LongType` while the `days` transform it marks stays `DateType`, so with no
    // key row left there is nothing to read the type off, and the layout has to carry it.
    // `EnsureRequirements` compares the two sides' key types, and a side whose partitions were all
    // pruned is exactly the case that used to need an exception there (SPARK-59176).
    val daysExpr = TransformExpression(
      DaysFunctionWithToYearsReducerWithLongResult, Seq(exprA), BitSet.empty)
    val yearsExpr = TransformExpression(
      YearsFunctionWithToYearsReducerWithLongResult, Seq(exprA), BitSet.empty)
    val markedExpr = daysExpr.reducedTogetherWith(yearsExpr)
    val child = DummySparkPlan(outputPartitioning =
      KeyedPartitioning(Seq(daysExpr), Seq(row(1), row(2))))
    val reducers = Some(Seq(Some(KeyReducer(DaysToYearsReducerWithLongResult(), markedExpr))))

    // With keys, where the key rows answer, and without, where only the mark can.
    val emptyKeys = Some(KeyAlignment(Nil))
    Seq(None, emptyKeys).foreach { expected =>
      GroupPartitionsExec(child, keyAlignment = expected, reducers = reducers)
        .outputPartitioning match {
        case kp: KeyedPartitioning =>
          assert(!kp.expressionsDescribeKeys, "test setup: the reported expression is marked")
          assert(kp.keyDataTypes === Seq(LongType), "the keys hold what the reducer produced")
        case other => fail(s"Expected KeyedPartitioning, got $other")
      }
    }
  }

  test("SPARK-56241: non-coalescing passes through child ordering unchanged") {
    // Each partition has a distinct key — no coalescing happens.
    val partitionKeys = Seq(row(1), row(2), row(3))
    val childOrdering = Seq(SortOrder(exprA, Ascending))
    val child = DummySparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), partitionKeys),
      outputOrdering = childOrdering)
    val gpe = GroupPartitionsExec(child)

    assert(gpe.groupedPartitions.forall(_._2.size <= 1), "expected non-coalescing")
    assert(gpe.outputOrdering === childOrdering)
  }

  test("SPARK-58324: k-way merge ordering drops sameOrderExpressions") {
    // The planned ordering carries sameOrderExpressions (planner metadata). The k-way merge
    // comparator only needs the sort key, so kWayMergeOrdering keeps child/direction/nullOrdering
    // but drops sameOrderExpressions, so LazyRowOrdering does not serialize them with the RDD.
    val plannedOrdering = Seq(SortOrder(exprA, Ascending, Seq(exprB, exprC)))
    val child = DummySparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), Seq(row(1), row(2), row(1))))
    val gpe = GroupPartitionsExec(child, sortedMergeOrdering = Some(plannedOrdering))

    val merged = gpe.kWayMergeOrdering
    assert(merged.map(so => (so.child, so.direction)) === Seq((exprA, Ascending)))
    assert(merged.forall(_.sameOrderExpressions.isEmpty))
  }

  test("SPARK-60044: a merging node is not rebuilt over another child") {
    // Its frozen ordering was checked against its own child, not against the new one.
    val leaf = DummySparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), Seq(row(1), row(1))))
    assert(GroupPartitionsExec(leaf).withKeyPositionsFor(leaf).isDefined, "test setup")
    val merging =
      GroupPartitionsExec(leaf, sortedMergeOrdering = Some(Seq(SortOrder(exprA, Ascending))))
    assert(merging.withKeyPositionsFor(leaf).isEmpty)
    // `InputAdapter` reports the same partitioning, so a node that does not merge is rebuilt over
    // it, while a merging node is not.
    assert(GroupPartitionsExec(leaf).withKeyPositionsFor(InputAdapter(leaf)).isDefined,
      "test setup")
    assert(merging.withKeyPositionsFor(InputAdapter(leaf)).isEmpty)
  }

  test("SPARK-60044: a planned merge keeps the ordering it was planned with") {
    val partitionKeys = Seq(row(1), row(2), row(1))
    val childOrdering = Seq(SortOrder(exprA, Ascending), SortOrder(exprC, Ascending))
    val child = ConfOrderedLeaf(childOrdering, KeyedPartitioning(Seq(exprA), partitionKeys))

    withSQLConf(
        SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED.key -> "true") {
      val unplanned = GroupPartitionsExec(child)
      val merging = unplanned.tryEnableSortedMerge().get
      assert(merging.sortedMergeOrdering.contains(childOrdering))
      // EXPLAIN shows the ordering the merge was planned with.
      val planned = childOrdering.mkString("[", ", ", "]")
      assert(merging.simpleString(10).contains(s"SortedMerge: $planned"))
      // The merge is decided once.
      assert(merging.tryEnableSortedMerge().isEmpty)

      withSQLConf(SQLConf.V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED.key -> "false") {
        assert(child.outputOrdering.isEmpty, "test setup: the child's ordering follows the config")
        // The planned node and two rebuilds of it, all read after the change. `InputAdapter`
        // stands in for a wrapper that `CollapseCodegenStages` inserts after planning.
        Seq(merging, merging.copy(), merging.withNewChildren(Seq(InputAdapter(child))))
          .map(_.asInstanceOf[GroupPartitionsExec])
          .foreach { node =>
            assert(node.outputOrdering === childOrdering)
            assert(node.kWayMergeOrdering === childOrdering)
          }
        // Deciding again, even on the same instance, finds no ordering to merge by.
        assert(unplanned.tryEnableSortedMerge().isEmpty)
      }
    }
    // An empty merge ordering is refused.
    intercept[IllegalArgumentException] {
      GroupPartitionsExec(child, sortedMergeOrdering = Some(Seq.empty))
    }
  }

  test("SPARK-59995: the k-way merge ordering falls back to interpreted evaluation") {
    // A sort key without generated code, whose `eval` works. The ordering is serialized before any
    // comparison, as the RDD ships it.
    val ts = AttributeReference("ts", TimestampType)()
    val ordering = new LazyRowOrdering(Seq(SortOrder(InterpretedYears(ts), Ascending)), Seq(ts))
    val serializer = new JavaSerializer(new SparkConf()).newInstance()
    def ship(): LazyRowOrdering =
      serializer.deserialize[LazyRowOrdering](serializer.serialize(ordering))
    // Under `CODEGEN_ONLY` the comparator cannot be built, which is the premise of this test.
    val error = withSQLConf(
        SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.CODEGEN_ONLY.toString) {
      intercept[SparkException] {
        ship().compare(InternalRow(date(2022)), InternalRow(date(2021)))
      }
    }
    assert(error.getMessage.contains("Cannot generate code for expression"))
    // `FALLBACK` is the production default.
    val shipped = ship()
    withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.FALLBACK.toString) {
      assert(shipped.compare(InternalRow(date(2022)), InternalRow(date(2021, 6))) > 0)
      // Two timestamps in the same year compare equal, so the year is what is compared.
      assert(shipped.compare(InternalRow(date(2021)), InternalRow(date(2021, 6))) === 0)
    }
  }

  test("SPARK-56241: coalescing without reducers keeps key-expression orders from child") {
    // Key 1 appears on partitions 0 and 2, causing coalescing.
    val partitionKeys = Seq(row(1), row(2), row(1))
    val child = DummySparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), partitionKeys),
      outputOrdering = Seq(SortOrder(exprA, Ascending)))
    val gpe = GroupPartitionsExec(child)

    assert(!gpe.groupedPartitions.forall(_._2.size <= 1), "expected coalescing")
    // The key-expression order is preserved through coalescing.
    val ordering = gpe.outputOrdering
    assert(ordering.length === 1)
    assert(ordering.head.child === exprA)
    assert(ordering.head.direction === Ascending)
    assert(ordering.head.sameOrderExpressions.isEmpty)
    // With the config disabled, key-expression filtering is skipped.
    withSQLConf(SQLConf.V2_BUCKETING_PRESERVE_KEY_ORDERING_ON_COALESCE_ENABLED.key -> "false") {
      assert(gpe.outputOrdering === Nil)
    }
  }

  test("SPARK-56241: coalescing without reducers keeps one SortOrder per key expression") {
    // Multi-key partition: key (1,10) appears on partitions 0 and 2, causing coalescing.
    val partitionKeys = Seq(row(1, 10), row(2, 20), row(1, 10))
    val child = DummySparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA, exprB), partitionKeys),
      outputOrdering = Seq(SortOrder(exprA, Ascending), SortOrder(exprB, Ascending)))
    val gpe = GroupPartitionsExec(child)

    assert(!gpe.groupedPartitions.forall(_._2.size <= 1), "expected coalescing")
    val ordering = gpe.outputOrdering
    assert(ordering.length === 2)
    assert(ordering.head.child === exprA)
    assert(ordering(1).child === exprB)
    assert(ordering.head.sameOrderExpressions.isEmpty)
    assert(ordering(1).sameOrderExpressions.isEmpty)
    withSQLConf(SQLConf.V2_BUCKETING_PRESERVE_KEY_ORDERING_ON_COALESCE_ENABLED.key -> "false") {
      assert(gpe.outputOrdering === Nil)
    }
  }

  test("SPARK-56241: coalescing join case preserves sameOrderExpressions from child") {
    // PartitioningCollection wraps two KeyedPartitionings (one per join side), sharing the same
    // partition keys. Key 1 coalesces partitions 0 and 2. The child (e.g. SortMergeJoinExec)
    // already carries sameOrderExpressions linking both sides' key expressions.
    val partitionKeys = Seq(row(1), row(2), row(1))
    val leftKP = KeyedPartitioning(Seq(exprA), partitionKeys)
    val rightKP = KeyedPartitioning(Seq(exprB), partitionKeys)
    val child = DummySparkPlan(
      outputPartitioning = PartitioningCollection.fromPartitionings(Seq(leftKP, rightKP)),
      outputOrdering = Seq(SortOrder(exprA, Ascending, sameOrderExpressions = Seq(exprB))))
    val gpe = GroupPartitionsExec(child)

    assert(!gpe.groupedPartitions.forall(_._2.size <= 1), "expected coalescing")
    val ordering = gpe.outputOrdering
    assert(ordering.length === 1)
    assert(ordering.head.child === exprA)
    assert(ordering.head.sameOrderExpressions === Seq(exprB))
    withSQLConf(SQLConf.V2_BUCKETING_PRESERVE_KEY_ORDERING_ON_COALESCE_ENABLED.key -> "false") {
      assert(gpe.outputOrdering === Nil)
    }
  }

  test("SPARK-56241: coalescing drops non-key sort orders from child") {
    // exprA is the partition key; exprC is a non-key sort order the child also reports
    // (e.g. a secondary sort within each partition). After coalescing, exprC ordering is lost
    // by concatenation, so only the exprA order should survive.
    val partitionKeys = Seq(row(1), row(2), row(1))
    val child = DummySparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), partitionKeys),
      outputOrdering = Seq(SortOrder(exprA, Ascending), SortOrder(exprC, Ascending)))
    val gpe = GroupPartitionsExec(child)

    assert(!gpe.groupedPartitions.forall(_._2.size <= 1), "expected coalescing")
    // Only the key-expression order survives; exprC is not a partition key.
    val ordering = gpe.outputOrdering
    assert(ordering.length === 1)
    assert(ordering.head.child === exprA)
    withSQLConf(SQLConf.V2_BUCKETING_PRESERVE_KEY_ORDERING_ON_COALESCE_ENABLED.key -> "false") {
      assert(gpe.outputOrdering === Nil)
    }
  }

  test("SPARK-56241: coalescing with reducers returns empty ordering") {
    // When reducers are present, the original key expressions are not constant within the merged
    // partition, so outputOrdering falls back to the default (empty).
    val partitionKeys = Seq(row(1), row(2), row(1))
    val child = DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(exprA), partitionKeys))
    // reducers = Some(Seq(None)) - None element means identity reducer; the important thing is
    // that reducers.isDefined, which triggers the fallback.
    val gpe = GroupPartitionsExec(child, reducers = Some(Seq(None)))

    assert(!gpe.groupedPartitions.forall(_._2.size <= 1), "expected coalescing")
    assert(gpe.outputOrdering === Nil)
  }

  test("SPARK-59050: identity grouping without reducers keeps the child's marker") {
    // An identity grouping (output partition i holds exactly input partition i) keeps the
    // unknown-key hash-routing relationship intact, so the marker rides the transform.
    val child = DummySparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), Seq(row(1), row(2)))
        .withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING))))
    val out = GroupPartitionsExec(child)
      .outputPartitioning.asInstanceOf[KeyedPartitioning]
    assert(out.mayContainUnknownPartitionKeys, "the marker must survive identity grouping")
    assert(out.unknownKeysRouted, "an identity grouping leaves the hash routing in place")
  }

  test("SPARK-59050: non-identity grouping keeps the clustering claim and loses the routing") {
    // A regrouping that reorders or coalesces the partitions leaves every key's rows in the group
    // named for it, which is all a clustering reads, so the keyed claim survives; it only moves an
    // undeclared row off `hash(key) % numPartitions`, which `ROUTING_LOST` records and the two
    // routing readers refuse.
    def markedKp(keys: Seq[InternalRow]): KeyedPartitioning =
      KeyedPartitioning(Seq(exprA), keys)
        .withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING)))
    def markedChild(keys: Seq[InternalRow]): DummySparkPlan =
      DummySparkPlan(outputPartitioning = markedKp(keys))

    // Coalesce: keys [1, 2, 1] merge the two key-1 partitions.
    val coalesced = GroupPartitionsExec(markedChild(Seq(row(1), row(2), row(1))))
    val coalescedOut = coalesced.outputPartitioning.asInstanceOf[KeyedPartitioning]
    assert(coalescedOut.isGrouped && coalescedOut.numPartitions === 2)
    assert(coalescedOut.mayContainUnknownPartitionKeys, "the undeclared rows remain")
    assert(!coalescedOut.unknownKeysRouted, "the regrouping moved them off the hash")

    // Reorder: keys [2, 1] sort to [1, 2], swapping partitions 0 and 1.
    val reordered = GroupPartitionsExec(markedChild(Seq(row(2), row(1))))
    val reorderedOut = reordered.outputPartitioning.asInstanceOf[KeyedPartitioning]
    assert(reorderedOut.isGrouped && reorderedOut.numPartitions === 2)
    assert(reorderedOut.mayContainUnknownPartitionKeys && !reorderedOut.unknownKeysRouted)

    // The routing readers refuse the reported layout: it cannot be the template a sibling is
    // shuffled onto, nor pair index by index with another marked side. A routed layout of the same
    // shape passes both, which is what makes these assertions discriminating.
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      val distribution = ClusteredDistribution(Seq(exprA))
      val routed = markedKp(Seq(row(1), row(2)))
      val routedSpec = KeyedShuffleSpec(routed, distribution)
      assert(routedSpec.canCreatePartitioning, "control: a routed layout can serve as a template")
      assert(!KeyedShuffleSpec(coalescedOut, distribution).canCreatePartitioning,
        "a layout whose routing is lost cannot")

      assert(routedSpec.areKeysCompatible(
        KeyedShuffleSpec(routed.copy(), distribution), allowReduce = false),
        "control: two routed sides with the same keys pair")
      assert(!KeyedShuffleSpec(coalescedOut, distribution).areKeysCompatible(
        routedSpec, allowReduce = false),
        "an unrouted side cannot pair index by index with another marked side")
      assert(!routedSpec.areKeysCompatible(
        KeyedShuffleSpec(coalescedOut, distribution), allowReduce = false),
        "a routed side must refuse a lost partner too")
      assert(!KeyedShuffleSpec(coalescedOut, distribution).areKeysCompatible(
        KeyedShuffleSpec(coalescedOut, distribution), allowReduce = false),
        "two lost sides cannot pair either")
    }
  }

  test("SPARK-59050: an identity grouping that shrinks the partition count drops the claim") {
    // `alignToExpectedKeys` emits only the expected keys, so a declared key the merged set
    // does not carry is never emitted. When the dropped key is trailing, every kept group
    // still reads as the identity, but the partition count shrank and the hash modulus with
    // it: the child's undeclared rows sit at hash(key) % 3 while the retained claim would
    // promise hash(key) % 2. The count check catches what the per-group check cannot. The dropped
    // key's partition is pruned, which is what gives the claim up.
    val child = DummySparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), Seq(row(1), row(2), row(3)))
        .withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING))))
    def keyOf(a: Int): InternalRowComparableWrapper =
      InternalRowComparableWrapper(row(a), Seq(exprA))
    val gpe = GroupPartitionsExec(child,
      keyAlignment = Some(KeyAlignment(Seq(keyOf(1), keyOf(2)))))
    assert(gpe.groupedPartitions.size === 2, "the trailing key 3 is dropped")
    gpe.outputPartitioning match {
      case u: UnknownPartitioning =>
        assert(u.numPartitions === 2, "the give-up count must match the physical partitions")
      case other =>
        fail(s"expected the unknown-keyed claim to be dropped on a shrink, got $other")
    }
  }

  test("SPARK-59575: an expected-key alignment keeps the claim where every group stays whole") {
    // A join keeps a grouped marked side in its declared order and aligns an ungrouped one, such
    // as a union's, to the sorted merged keys. An alignment that only reorders or coalesces emits
    // every input partition once and declares no new key, so each key's rows stay in one group, as
    // through a plain regrouping. Only the routing is lost. The other shapes give the claim up, as
    // a prune does above:
    // - a pad declares a key the child did not, whose rows may sit undeclared in another group;
    // - a replicated key, or a split one that moves partitions. Partial clustering asks for that,
    //   and a cached marked layout can meet it.
    // A split that is the identity leaves every partition where it was, so it keeps even the
    // routing.
    def keyOf(a: Int): InternalRowComparableWrapper =
      InternalRowComparableWrapper(row(a), Seq(exprA))
    def aligned(
        childKeys: Seq[Int],
        expected: Seq[(Int, Int)],
        origin: Option[UngroupingOrigin] = None): Partitioning = {
      val child = DummySparkPlan(
        outputPartitioning = KeyedPartitioning(Seq(exprA), childKeys.map(row(_)))
          .withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING))))
      val specs = expected.map { case (_, n) =>
        ExpectedKeySpec(n, origin.getOrElse(REPLICATED_FOR_JOIN))
      }
      GroupPartitionsExec(child, keyAlignment = Some(KeyAlignment(
        expected.map(k => keyOf(k._1)), Some(specs), claimOrigins = origin.isDefined)))
        .outputPartitioning
    }

    Seq(
      // The declared order a one-side shuffle onto a union leaves behind.
      "reorder" -> aligned(Seq(3, 4, 1, 2), Seq(1 -> 1, 2 -> 1, 3 -> 1, 4 -> 1)),
      "coalesce" -> aligned(Seq(2, 1, 2), Seq(1 -> 1, 2 -> 1))
    ).foreach {
      case (name, kp: KeyedPartitioning) =>
        assert(kp.isGrouped && kp.mayContainUnknownPartitionKeys && !kp.unknownKeysRouted,
          s"$name: the alignment keeps the claim and loses the routing, got $kp")
      case (name, other) =>
        fail(s"$name: the alignment should keep the keyed claim, got $other")
    }
    aligned(Seq(1, 1, 2), Seq(1 -> 2, 2 -> 1), Some(SPLIT_FOR_JOIN)) match {
      case kp: KeyedPartitioning =>
        assert(kp.mayContainUnknownPartitionKeys && kp.unknownKeysRouted,
          s"an identity split keeps the claim and the routing, got $kp")
      case other =>
        fail(s"an identity split should keep the keyed claim, got $other")
    }

    Seq(
      "pad" -> aligned(Seq(2, 1), Seq(1 -> 1, 2 -> 1, 3 -> 1)),
      "replicate" -> aligned(Seq(2, 1), Seq(1 -> 2, 2 -> 1)),
      "split" -> aligned(Seq(2, 1, 1), Seq(1 -> 2, 2 -> 1), Some(SPLIT_FOR_JOIN))
    ).foreach {
      case (name, u: UnknownPartitioning) =>
        assert(u.numPartitions === 3, s"$name: the give-up count must match the physical count")
      case (name, other) =>
        fail(s"$name: the alignment should give the keyed claim up, got $other")
    }
  }

  test("SPARK-59050: unknown-keyed child with reducers gives up the keyed claim at the real " +
    "count") {
    // The reducer instance of the give-up: a reduction regroups by the reduced keys, a key
    // rewrite, so the unknown-keyed claim is dropped at the physical grouped
    // count. The node must report `UnknownPartitioning` with its physical grouped count;
    // reporting zero partitions is what threw once a parent join built a
    // `PartitioningCollection` over both sides. (`areKeysCompatible` pairs a marked layout
    // only with same-function partners that need no reducer, so no planner path applies a
    // reducer to a marked layout; this pins the contract directly.)
    // The reducer must be real: it is the collapse of [1, 2, 3] to two groups that exercises
    // the regrouping the give-up answers. A reducer slot that rewrites no key is pinned by the
    // next test, where it is the slot itself, not a merge, that drops the claim.
    // Keys [1, 2, 3] reduced mod 2 give [1, 0, 1]: the node emits 2 grouped partitions where
    // the child had 3, and the give-up count has to be that physical 2.
    val mod2 = new Reducer[Int, Int] {
      override def reduce(v: Int): Int = v % 2
      override def resultType(): DataType = IntegerType
      override def displayName(): String = "mod2"
    }
    val reducer = KeyReducer(
      mod2, TransformExpression(BucketFunction, Seq(Literal(2), exprA), BitSet(0)))
    val partitionKeys = Seq(row(1), row(2), row(3))
    val child = DummySparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), partitionKeys)
        .withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING))))
    val gpe = GroupPartitionsExec(child, reducers = Some(Seq(Some(reducer))))

    assert(gpe.groupedPartitions.size === 2, "mod 2 collapses keys 1 and 3")
    gpe.outputPartitioning match {
      case u: UnknownPartitioning =>
        assert(u.numPartitions === 2, "the give-up count must match the physical partitions")
      case other =>
        fail(s"expected the unknown-keyed claim to be dropped on reduction, got $other")
    }
    // A parent join merges the two sides' partitionings into a collection: a count of 0 fails
    // the uniform-numPartitions requirement, the planning throw reproduced; this call
    // throwing fails the test.
    val partner = KeyedPartitioning(Seq(exprB), Seq(row(1), row(2)))
    PartitioningCollection.fromPartitionings(Seq(gpe.outputPartitioning, partner))
  }

  test("SPARK-59050: a grouping that rewrites the declared keys drops the claim") {
    // `PartitionGrouping.isIdentity` also asks whether the grouping rewrote the keys. The keys the
    // node goes on to declare live in the projected or reduced key space, while the child's
    // undeclared rows still sit at hash(originalKey) % numPartitions. A reducer slot, a
    // narrowing projection, or a reordering projection therefore gives up the claim even when
    // every group keeps its index and the count is unchanged. A conforming self-reducer cannot
    // rewrite a reachable key (its contract is r(f(x)) = f(x)), so the give-up there loses at
    // most an optimization; no planner path applies a reducer or a non-identity projection to
    // a marked layout, so these shapes are pinned here directly.
    val child = DummySparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA, exprB), Seq(row(1, 10), row(2, 20)))
        .withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING))))

    // Reducer slots: `Some(Seq(None, None))` leaves every key and every index unchanged.
    val reduced = GroupPartitionsExec(child, reducers = Some(Seq(None, None)))
    assert(reduced.groupedPartitions.size === 2)
    reduced.outputPartitioning match {
      case u: UnknownPartitioning =>
        assert(u.numPartitions === 2, "the give-up count must match the physical partitions")
      case other =>
        fail(s"expected the unknown-keyed claim to be dropped with reducer slots, got $other")
    }

    // Narrowing projection: position 0 of keys [(1, 10), (2, 20)] keeps both groups in order.
    val projected = GroupPartitionsExec(child, joinKeyPositions = Some(Seq(0)))
    assert(projected.groupedPartitions.size === 2)
    projected.outputPartitioning match {
      case u: UnknownPartitioning =>
        assert(u.numPartitions === 2, "the give-up count must match the physical partitions")
      case other =>
        fail("expected the unknown-keyed claim to be dropped on a narrowing projection, " +
          s"got $other")
    }

    // Reordering projection: positions Seq(1, 0) re-label every group into the swapped key
    // space while each group keeps its index and the count, so only the rewrite clause can
    // catch it. `KeyedShuffleSpec.pairedProjections` emits such positions to reorder one side of a
    // storage-partitioned join; this pins the predicate directly.
    val reordered = GroupPartitionsExec(child, joinKeyPositions = Some(Seq(1, 0)))
    assert(reordered.groupedPartitions.size === 2)
    assert(reordered.groupedPartitions.zipWithIndex.forall {
      case ((_, inputIndices), outputIndex) => inputIndices == Seq(outputIndex)
    }, "the reordering keeps every group at its index")
    reordered.outputPartitioning match {
      case u: UnknownPartitioning =>
        assert(u.numPartitions === 2, "the give-up count must match the physical partitions")
      case other =>
        fail("expected the unknown-keyed claim to be dropped on a reordering projection, " +
          s"got $other")
    }
  }

  test("SPARK-55715: a planned merge over a child that is not SafeForKWayMerge reports only " +
      "the key ordering and fails at execution") {
    // DummySparkPlan does not extend SafeForKWayMerge, so the node cannot merge even with a
    // planned merge ordering. outputOrdering therefore keeps only the key-expression orders.
    val partitionKeys = Seq(row(1), row(2), row(1))
    val childOrdering = Seq(SortOrder(exprA, Ascending), SortOrder(exprC, Ascending))
    val child = DummySparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), partitionKeys),
      outputOrdering = childOrdering)

    assert(!GroupPartitionsExec(child).groupedPartitions.forall(_._2.size <= 1),
      "expected coalescing")
    withSQLConf(SQLConf.V2_BUCKETING_PRESERVE_KEY_ORDERING_ON_COALESCE_ENABLED.key -> "true") {
      val merging = GroupPartitionsExec(child, sortedMergeOrdering = Some(childOrdering))
      val ordering = merging.outputOrdering
      assert(ordering.length === 1)
      assert(ordering.head.child === exprA)
      // A planned merge that cannot run fails rather than concatenating (SPARK-60044). The error
      // names the node outside the whitelist. The columnar path never merges, so it always fails.
      val error = intercept[SparkException](merging.execute())
      assert(error.getMessage.contains("holds DummySparkPlan"))
      val columnarError = intercept[SparkException](merging.executeColumnar())
      assert(columnarError.getMessage.contains("the columnar path cannot run"))

      // The columnar side follows the plan rather than the live child, so a columnar child
      // outside the whitelist does not make a planned merge columnar.
      val columnarChild = UnsafeColumnarLeaf(KeyedPartitioning(Seq(exprA), partitionKeys))
      assert(GroupPartitionsExec(columnarChild).supportsColumnar, "test setup")
      assert(!GroupPartitionsExec(columnarChild, sortedMergeOrdering = Some(childOrdering))
        .supportsColumnar)
    }
  }

  test("SPARK-62098: a node outside the whitelist below one inside it keeps the merge from " +
      "running") {
    // The node walks down through the nodes that mix in SafeForKWayMerge, so the DummySparkPlan
    // below one counts too.
    val partitionKeys = Seq(row(1), row(2), row(1))
    val childOrdering = Seq(SortOrder(exprA, Ascending))
    val child = SafePassThrough(DummySparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), partitionKeys),
      outputOrdering = childOrdering))
    withSQLConf(SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "true") {
      assert(GroupPartitionsExec(child).tryEnableSortedMerge().isEmpty)
      val merging = GroupPartitionsExec(child, sortedMergeOrdering = Some(childOrdering))
      val error = intercept[SparkException](merging.execute())
      assert(error.getMessage.contains("holds DummySparkPlan"))
    }
  }

  test("SPARK-55715: coalescing with a planned merge returns full child ordering") {
    // Key 1 appears on partitions 0 and 2, causing coalescing. The child, DummyLeafSparkPlan,
    // mixes in SafeForKWayMerge, so childIsSafeForKWayMerge = true. With a planned merge ordering
    // the node performs the k-way merge, so the full child ordering (including the non-key exprC)
    // must be returned, not just the subset of key-expression orders.
    val partitionKeys = Seq(row(1), row(2), row(1))
    val childOrdering = Seq(SortOrder(exprA, Ascending), SortOrder(exprC, Ascending))
    val child = DummyLeafSparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), partitionKeys),
      outputOrdering = childOrdering)

    assert(!GroupPartitionsExec(child).groupedPartitions.forall(_._2.size <= 1),
      "expected coalescing")
    assert(GroupPartitionsExec(child, sortedMergeOrdering = Some(childOrdering))
      .outputOrdering === childOrdering)
    withSQLConf(SQLConf.V2_BUCKETING_PRESERVE_KEY_ORDERING_ON_COALESCE_ENABLED.key -> "true") {
      // Without a planned merge ordering there is no k-way merge, so only key-expression orders
      // survive simple concatenation and the non-key exprC is dropped.
      val ordering = GroupPartitionsExec(child).outputOrdering
      assert(ordering.length === 1)
      assert(ordering.head.child === exprA)
    }
  }

  test("SPARK-60277: marked layouts preserve ordering only without concatenation") {
    val ordering = Seq(SortOrder(exprA, Ascending), SortOrder(exprC, Ascending))
    def child(keys: Seq[InternalRow]): DummyLeafSparkPlan = DummyLeafSparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), keys)
        .withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING))),
      outputOrdering = ordering)

    val unmerged = GroupPartitionsExec(child(Seq(row(1), row(2))))
    assert(unmerged.groupedPartitions.forall(_._2.size == 1))
    assert(unmerged.outputOrdering === ordering)

    val repeated = child(Seq(row(1), row(2), row(1)))
    withSQLConf(SQLConf.V2_BUCKETING_PRESERVE_KEY_ORDERING_ON_COALESCE_ENABLED.key -> "true") {
      val concatenated = GroupPartitionsExec(repeated)
      assert(concatenated.groupedPartitions.exists(_._2.size > 1))
      assert(concatenated.outputOrdering.isEmpty)
      assert(GroupPartitionsExec(repeated, sortedMergeOrdering = Some(ordering))
        .outputOrdering === ordering)
    }
  }

  test("SPARK-59279: the planned merge ordering decides the k-way merge, not the config") {
    // The config is the planner's input, and `sortedMergeOrdering` records what the planner
    // decided under it. Once it is set the config no longer matters, because the plan above was
    // built on the ordering the merge delivers.
    val partitionKeys = Seq(row(1), row(2), row(1))
    val childOrdering = Seq(SortOrder(exprA, Ascending), SortOrder(exprC, Ascending))
    val child = DummyLeafSparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), partitionKeys),
      outputOrdering = childOrdering)

    Seq(true, false).foreach { configEnabled =>
      withSQLConf(
          SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key ->
            configEnabled.toString) {
        val merging = GroupPartitionsExec(child, sortedMergeOrdering = Some(childOrdering))
        assert(merging.outputOrdering === childOrdering,
          s"config=$configEnabled: the planned merge alone must report the full ordering")
        val unplanned = GroupPartitionsExec(child)
        assert(unplanned.outputOrdering !== childOrdering,
          s"config=$configEnabled: without a planned merge there is no k-way merge to report, " +
            "and the config cannot supply one")
      }
    }
  }

  test("SPARK-56549: tryEnableSortedMerge returns Some when conditions are met") {
    val partitionKeys = Seq(row(1), row(2), row(1))
    val childOrdering = Seq(SortOrder(exprA, Ascending), SortOrder(exprC, Ascending))
    val child = DummyLeafSparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), partitionKeys),
      outputOrdering = childOrdering)
    val gpe = GroupPartitionsExec(child)

    withSQLConf(SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "true") {
      val result = gpe.tryEnableSortedMerge()
      assert(result.isDefined)
      assert(result.get.enableSortedMerge)
      assert(result.get.outputOrdering === childOrdering)
    }
  }

  test("SPARK-56549: tryEnableSortedMerge returns None when config is disabled") {
    val partitionKeys = Seq(row(1), row(2), row(1))
    val childOrdering = Seq(SortOrder(exprA, Ascending))
    val child = DummyLeafSparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), partitionKeys),
      outputOrdering = childOrdering)
    val gpe = GroupPartitionsExec(child)

    withSQLConf(SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "false") {
      assert(gpe.tryEnableSortedMerge().isEmpty)
    }
  }

  test("SPARK-56549: tryEnableSortedMerge returns None when child is not SafeForKWayMerge") {
    val partitionKeys = Seq(row(1), row(2), row(1))
    val childOrdering = Seq(SortOrder(exprA, Ascending))
    // DummySparkPlan does not extend SafeForKWayMerge
    val child = DummySparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), partitionKeys),
      outputOrdering = childOrdering)
    val gpe = GroupPartitionsExec(child)

    withSQLConf(SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "true") {
      assert(gpe.tryEnableSortedMerge().isEmpty)
    }
  }

  test("SPARK-59027: createShuffleSpec subset-keys spec orders keys the same as this node's " +
      "grouping") {
    // With `allowKeysSubsetOfPartitionKeys`, `EnsureRequirements` may shuffle the other join side
    // onto the spec's projected keys while this side is re-grouped by a `GroupPartitionsExec`
    // carrying the spec's `joinKeyPositions`. The two key orders must agree (see
    // `KeyedPartitioning.groupedKeyRowOrdering`), or the sides are mis-aligned -- a planning-time
    // `PartitioningCollection` invariant failure for inner joins, silent wrong results for join
    // types that expose only one side's partitioning.
    // First-appearance order of the projected keys ([3], [1], [2]) differs from their sorted
    // order ([1], [2], [3]), so the assertion discriminates the sort each side uses.
    val partitionKeys = Seq(row(3, 30), row(1, 10), row(2, 20), row(1, 99))
    val partitioning = KeyedPartitioning(Seq(exprA, exprB), partitionKeys)

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val spec = partitioning.createShuffleSpec(ClusteredDistribution(Seq(exprA)))
      assert(spec.joinKeyPositions === Some(Seq(0)))

      val gpe = GroupPartitionsExec(
        DummySparkPlan(outputPartitioning = partitioning),
        joinKeyPositions = spec.joinKeyPositions)
      assert(gpe.groupedPartitions.map(_._1) === spec.partitioning.partitionKeys)
    }
  }

  test("SPARK-56549: tryEnableSortedMerge returns None when no coalescing occurs") {
    val partitionKeys = Seq(row(1), row(2), row(3))
    val childOrdering = Seq(SortOrder(exprA, Ascending))
    val child = DummyLeafSparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprA), partitionKeys),
      outputOrdering = childOrdering)
    val gpe = GroupPartitionsExec(child)

    assert(gpe.groupedPartitions.forall(_._2.size <= 1), "expected non-coalescing")
    withSQLConf(SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "true") {
      assert(gpe.tryEnableSortedMerge().isEmpty)
    }
  }

  test("SPARK-59310: basic counts without alignment") {
    // Keys [1, 2, 1]: 3 input splits, key 1 coalesces partitions 0 and 2, 2 output partitions.
    val child = ExecutableKeyedLeaf(KeyedPartitioning(Seq(exprA), Seq(row(1), row(2), row(1))))
    val gpe = GroupPartitionsExec(child)
    gpe.execute()

    assert(gpe.metrics("numInputPartitions").value === 3)
    assert(gpe.metrics("numPartitions").value === 2)
    assert(gpe.metrics("numEmptyPartitions").value === 0)
    assert(gpe.metrics("numCoalescedPartitions").value === 1)
    assert(gpe.metrics("maxPartitionsPerGroup").value === 2)
    // Without keyAlignment there is no alignment, so its metrics stay unregistered.
    assert(!gpe.metrics.contains("numPrunedPartitions"))
    assert(!gpe.metrics.contains("numReplicatedPartitionReads"))
    assert(!gpe.metrics.contains("numSkewedKeyGroups"))
  }

  test("SPARK-59310: zero coalesced without duplicate keys") {
    val child = ExecutableKeyedLeaf(KeyedPartitioning(Seq(exprA), Seq(row(1), row(2), row(3))))
    val gpe = GroupPartitionsExec(child)
    gpe.execute()

    assert(gpe.metrics("numCoalescedPartitions").value === 0)
    assert(gpe.metrics("numPartitions").value === 3)
    assert(gpe.metrics("maxPartitionsPerGroup").value === 1)
  }

  test("SPARK-59310: distribute alignment pads and never replicates") {
    // Child splits: key 1 -> [0], key 2 -> [1, 2]. Expected: key 1 x1, key 2 x3, key 3 x1.
    // Key 2 spreads its 2 splits over 3 expected partitions (one empty pad) and key 3 has no
    // split (one more empty), so 5 output partitions with 2 empty and nothing coalesced.
    def keyOf(a: Int): InternalRowComparableWrapper =
      InternalRowComparableWrapper(row(a), Seq(exprA))
    val child = ExecutableKeyedLeaf(KeyedPartitioning(Seq(exprA), Seq(row(1), row(2), row(2))))
    val gpe = GroupPartitionsExec(child,
      keyAlignment = Some(KeyAlignment(
        Seq(keyOf(1), keyOf(2), keyOf(3)),
        Some(Seq(
          ExpectedKeySpec(1, SPLIT_FOR_JOIN),
          ExpectedKeySpec(3, SPLIT_FOR_JOIN),
          ExpectedKeySpec(1, SPLIT_FOR_JOIN))))))
    assert(gpe.grouping.layout.ungroupingOrigins.contains(Seq(SPLIT_FOR_JOIN)))
    gpe.execute()

    assert(gpe.metrics("numInputPartitions").value === 3)
    assert(gpe.metrics("numPartitions").value === 5)
    assert(gpe.metrics("numEmptyPartitions").value === 2)
    assert(gpe.metrics("numPrunedPartitions").value === 0)
    assert(gpe.metrics("numCoalescedPartitions").value === 0, "distribute never coalesces")
    assert(!gpe.metrics.contains("numReplicatedPartitionReads"), "distribute never replicates")
    assert(!gpe.metrics.contains("numSkewedKeyGroups"),
      "a spread the alignment did not mark as skewed counts as none")
  }

  test("SPARK-59671: the output claim is the node's own, never inherited") {
    // The child's origin describes the shape its producer built. A node that groups those
    // partitions settles them: its output carries only the claim its own producer stamped it
    // with, none here, so no stale stamp above turns away a sound pair of grouped sides.
    def keyOf(a: Int): InternalRowComparableWrapper =
      InternalRowComparableWrapper(row(a), Seq(exprA))
    val child = ExecutableKeyedLeaf(
      KeyedPartitioning(Seq(exprA), Seq(row(1), row(1), row(2)))
        .withLayout(_.copy(ungroupingOrigins =
          Some(Seq(SPLIT_FOR_JOIN)))))

    val grouped = GroupPartitionsExec(child)
    val groupedOut = grouped.outputPartitioning.asInstanceOf[KeyedPartitioning]
    assert(groupedOut.isGrouped && groupedOut.ungroupingOrigins.isEmpty)
    assert(groupedOut.partitionKeys.map(_.row) == Seq(row(1), row(2)))

    // A node claims what it was handed whatever the child claimed, and its routing follows the
    // role it was handed: a repeating side groups first.
    val restamped = GroupPartitionsExec(child,
      keyAlignment = Some(KeyAlignment(
        Seq(keyOf(1), keyOf(2)),
        Some(Seq(
          ExpectedKeySpec(2, REPLICATED_FOR_JOIN),
          ExpectedKeySpec(1, REPLICATED_FOR_JOIN))))))
    assert(!restamped.distributePartitions, "a repeating side groups first")
    val restampedOut = restamped.outputPartitioning.asInstanceOf[KeyedPartitioning]
    assert(!restampedOut.isGrouped)
    assert(restampedOut.ungroupingOrigins === Some(Seq(REPLICATED_FOR_JOIN)))
  }

  test("SPARK-59671: an alignment that settles every key spends its stamp") {
    // A stamp says why the keys repeat on purpose; a grouping where every key got one slot
    // leaves nothing repeating, so the layout reports no claim even though the node was stamped
    // for one -- and it keeps the ordering claim a grouped layout has always had.
    def keyOf(a: Int): InternalRowComparableWrapper =
      InternalRowComparableWrapper(row(a), Seq(exprA))
    val child = ExecutableKeyedLeaf(KeyedPartitioning(Seq(exprA), Seq(row(1), row(2))))
    val gpe = GroupPartitionsExec(child,
      keyAlignment = Some(KeyAlignment(
        Seq(keyOf(1), keyOf(2)),
        Some(Seq(
          ExpectedKeySpec(1, SPLIT_FOR_JOIN),
          ExpectedKeySpec(1, SPLIT_FOR_JOIN))))))
    assert(gpe.expectedKeySpecs.map(_.origin) ===
      Seq(SPLIT_FOR_JOIN, SPLIT_FOR_JOIN),
      "each key is reserved one slot, named the spread side")
    val out = gpe.outputPartitioning.asInstanceOf[KeyedPartitioning]
    assert(out.isGrouped && out.ungroupingOrigins.isEmpty)
    withSQLConf(SQLConf.V2_BUCKETING_SORTING_ENABLED.key -> "true") {
      assert(out.satisfies(OrderedDistribution(Seq(SortOrder(exprA, Ascending)))),
        "a grouped layout keeps its ordering claim")
    }
  }

  test("SPARK-59310: alignment prunes unmatched keys, pads missing ones") {
    // The expected keys carry key 1 and a key-3 slot the child does not hold, as an inner
    // join's intersection combined with the other side's layout would. The 2 splits of key 2
    // cannot produce join output and never enter the alignment; the missing key 3 pads two
    // empty output partitions, and being empty, replicates nothing despite its 2 slots.
    def keyOf(a: Int): InternalRowComparableWrapper =
      InternalRowComparableWrapper(row(a), Seq(exprA))
    val child = ExecutableKeyedLeaf(KeyedPartitioning(Seq(exprA), Seq(row(1), row(2), row(2))))
    val gpe = GroupPartitionsExec(child,
      keyAlignment = Some(KeyAlignment(
        Seq(keyOf(1), keyOf(3)),
        Some(Seq(
          ExpectedKeySpec(1, REPLICATED_FOR_JOIN),
          ExpectedKeySpec(2, REPLICATED_FOR_JOIN))),
        claimOrigins = false)))
    gpe.execute()

    assert(gpe.metrics("numInputPartitions").value === 3)
    assert(gpe.metrics("numPartitions").value === 3)
    assert(gpe.metrics("numPrunedPartitions").value === 2)
    assert(gpe.metrics("numEmptyPartitions").value === 2)
    assert(gpe.metrics("numCoalescedPartitions").value === 0)
    assert(gpe.metrics("maxPartitionsPerGroup").value === 1)
    assert(gpe.metrics("numReplicatedPartitionReads").value === 0,
      "empty groups replicate nothing, and the single-split key 1 has no copy")
  }

  test("SPARK-59310: replicate alignment counts the reads beyond the first") {
    // The other join side expects 2 partitions for key 1, so this side's splits for the key are
    // replicated to both: the slot beyond the first re-reads both splits, 2 extra input
    // partition reads. Each output partition also coalesces the 2 splits of the key.
    def keyOf(a: Int): InternalRowComparableWrapper =
      InternalRowComparableWrapper(row(a), Seq(exprA))
    val child = ExecutableKeyedLeaf(KeyedPartitioning(Seq(exprA), Seq(row(1), row(1))))
    val gpe = GroupPartitionsExec(child,
      keyAlignment = Some(KeyAlignment(
        Seq(keyOf(1)),
        Some(Seq(ExpectedKeySpec(2, REPLICATED_FOR_JOIN))), claimOrigins = false)))
    gpe.execute()

    assert(gpe.metrics("numInputPartitions").value === 2)
    assert(gpe.metrics("numPartitions").value === 2)
    assert(gpe.metrics("numReplicatedPartitionReads").value === 2)
    assert(gpe.metrics("numCoalescedPartitions").value === 2, "both copies merge the 2 splits")
    assert(gpe.metrics("maxPartitionsPerGroup").value === 2)
    assert(gpe.metrics("numEmptyPartitions").value === 0)
    assert(gpe.metrics("numPrunedPartitions").value === 0)
  }

  test("SPARK-59289: the keyed claim goes when the child no longer reports what was planned") {
    val childKp = KeyedPartitioning(Seq(exprA), Seq(row(1), row(1), row(2)))
    val gpe = GroupPartitionsExec(DummySparkPlan(outputPartitioning = childKp))
    assert(gpe.outputPartitioning.isInstanceOf[KeyedPartitioning],
      "test setup: the node was planned over a keyed child and claims a keyed layout")
    assert(gpe.outputPartitioning.numPartitions === 2, "test setup: the two 1s are grouped")

    // A wrapper that passes the child's partitioning through keeps the claim, which is every
    // rewrite the columnar and codegen rules perform.
    val sameKp = gpe.withNewChildren(
      Seq(DummySparkPlan(outputPartitioning = childKp))).asInstanceOf[GroupPartitionsExec]
    assert(sameKp.outputPartitioning === gpe.outputPartitioning)

    // An `AQEShuffleReadExec` over a keyed shuffle stage reports `UnknownPartitioning`, and a
    // one-mapper-per-task local read reports the pre-shuffle partitioning. Either way the grouping
    // indexes partitions the child no longer has, so the node stops claiming a keyed layout and
    // `ValidateRequirements` refuses the plan, which is what makes AQE revert the rewrite.
    Seq(
      UnknownPartitioning(4),
      KeyedPartitioning(Seq(exprA), Seq(row(1), row(2), row(3))),
      KeyedPartitioning(Seq(exprB), Seq(row(1), row(1), row(2)))
    ).foreach { changed =>
      val rebuilt = gpe.withNewChildren(
        Seq(DummySparkPlan(outputPartitioning = changed))).asInstanceOf[GroupPartitionsExec]
      assert(rebuilt.outputPartitioning === UnknownPartitioning(2),
        s"a child reporting $changed invalidates the grouping, so the claim goes")
      assert(rebuilt.plannedPartitioning === gpe.outputPartitioning,
        "what it was planned to report is still carried, it is just no longer reported")

      // Giving up the claim is only half of it. `ValidateRequirements` rejects such a plan, but
      // `AdaptiveSparkPlanExec.optimizeQueryStage` validates an `AQEShuffleReadRule`'s result and
      // nothing else, so execution refuses rather than coalescing the new child on the old indices.
      // Both paths are checked, since each has its own call.
      val e = intercept[SparkException](rebuilt.execute())
      assert(e.getMessage.contains("no longer reports the partitioning it was planned over"))

      val columnarPlanned = GroupPartitionsExec(
        DummyLeafSparkPlan(outputPartitioning = childKp, supportsColumnar = true))
      val columnarRebuilt = columnarPlanned.withNewChildren(Seq(
        DummyLeafSparkPlan(outputPartitioning = changed, supportsColumnar = true)))
        .asInstanceOf[GroupPartitionsExec]
      assert(columnarRebuilt.supportsColumnar, "test setup: the columnar path is the one taken")
      val ce = intercept[SparkException](columnarRebuilt.executeColumnar())
      assert(ce.getMessage.contains("no longer reports the partitioning it was planned over"))
    }
  }

  test("SPARK-59564: the projected positions move into the new child's key space") {
    // The node projects position 1 of its child's key space, `exprB`. The new child reports the
    // same two expressions the other way round, so the position has to move to 0 rather than stay
    // at 1, which names `exprA` there.
    val keys = Seq(row(1, 2), row(2, 1))
    val child = DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(exprA, exprB), keys))
    val node = GroupPartitionsExec(child, joinKeyPositions = Some(Seq(1)))

    // `exprB` first, and partitioned so that b=2 is still partition 0.
    val swapped = DummySparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprB, exprA), Seq(row(2, 1), row(1, 2))))
    val regrouped = node.withKeyPositionsFor(swapped).getOrElse(
      fail("every expression is there, so the node can be re-parented"))

    assert(regrouped.joinKeyPositions == Some(Seq(0)),
      "the position has to name `exprB` where the new child holds it")
    assert(regrouped.groupedPartitions == node.groupedPartitions,
      "moving the positions moves where they are read, not the groups they select")
    assert(regrouped.outputPartitioning.asInstanceOf[KeyedPartitioning].expressions == Seq(exprB),
      "the node still reports the key it groups on")

    // A new child holding none of the expressions is turned away.
    val narrowed = DummySparkPlan(outputPartitioning = KeyedPartitioning(Seq(exprB), Seq(row(1))))
    assert(node.withKeyPositionsFor(narrowed).isEmpty,
      "a key space the child does not offer cannot be moved into")

    // So is one that no longer reports the partitioning this node was decided for. The positions
    // name keys in that space, and reading them against another one would group on the wrong key:
    // position 1 of the child below is `exprA`, not the `exprB` this node projects.
    val permuted = DummySparkPlan(
      outputPartitioning = KeyedPartitioning(Seq(exprB, exprA), Seq(row(2, 1), row(1, 2))))
    val diverged = node.withNewChildren(Seq(permuted)).asInstanceOf[GroupPartitionsExec]
    assert(diverged.outputPartitioning === UnknownPartitioning(2),
      "test setup: the claim goes when the child reports another partitioning")
    assert(diverged.withKeyPositionsFor(swapped).isEmpty,
      "there is nothing to move the positions into once the child reports another partitioning")
  }

  test("SPARK-61279: the grouped coalescer prefers a host only when one is ahead") {
    val sc = spark.sparkContext
    val parent = sc.makeRDD((0 until 6).map(i => (i, Seq("host-a", "host-b"))))
    val coalescer = new GroupedPartitionCoalescer(Seq(Seq(0, 1), Seq(2), Seq(3, 4), Seq(5)))
    // With no host ahead, a group names no location, and neither does a group of one.
    assert(coalescer.coalesce(4, parent).map(_.prefLoc).toSeq === Seq(None, None, None, None))
    // The scheduler then offers the locations of the group's first partition that has any.
    val disjoint = sc.makeRDD(Seq((0, Seq("a", "b", "c")), (1, Seq("d", "e", "f")))).map(identity)
      .coalesce(1, shuffle = false, Some(new GroupedPartitionCoalescer(Seq(Seq(0, 1)))))
    assert(disjoint.partitions.map(disjoint.preferredLocations).toSeq === Seq(Nil))
    assert(sc.getPreferredLocs(disjoint, 0).map(_.host).sorted === Seq("a", "b", "c"))
    // A caller sizes the coalesced RDD by the groups, so another count is a bug.
    intercept[IllegalArgumentException](coalescer.coalesce(3, parent))
    intercept[IllegalArgumentException](coalescer.coalesce(5, parent))
    // A host that more of a group's partitions prefer than any other host wins.
    val majority = sc.makeRDD((0 until 5).map { i =>
      (i, Seq(if (i < 4) "host-a" else "host-b"))
    })
    assert(new GroupedPartitionCoalescer(Seq(Seq(0, 1), Seq(2, 3, 4))).coalesce(2, majority)
      .map(_.prefLoc).toSeq === Seq(Some("host-a"), Some("host-a")))
    // It need not be preferred by most of them.
    val plurality = sc.makeRDD(Seq(
      (0, Seq("host-a")), (1, Seq("host-a")), (2, Seq("host-b")), (3, Seq("host-c"))))
    assert(new GroupedPartitionCoalescer(Seq(Seq(0, 1, 2, 3))).coalesce(1, plurality)
      .map(_.prefLoc).toSeq === Seq(Some("host-a")))
    // A partition counts once for each host it prefers, however often it lists that host.
    val repeated = sc.makeRDD(Seq(
      (0, Seq("host-a", "host-a", "host-a")), (1, Seq("host-b")), (2, Seq("host-b"))))
    assert(new GroupedPartitionCoalescer(Seq(Seq(0, 1, 2))).coalesce(1, repeated)
      .map(_.prefLoc).toSeq === Seq(Some("host-b")))
    // That holds when a partition names a host in two forms too.
    val twoForms = sc.makeRDD(Seq(
      (0, Seq("executor_host-a_1", "host-a")), (1, Seq("host-b")), (2, Seq("host-b"))))
    assert(new GroupedPartitionCoalescer(Seq(Seq(0, 1, 2))).coalesce(1, twoForms)
      .map(_.prefLoc).toSeq === Seq(Some("host-b")))
    // A null host is not a location, as for the scheduler.
    val withNull = sc.makeRDD(Seq((0, Seq(null, "host-a")), (1, Seq(null, "host-a"))))
    assert(new GroupedPartitionCoalescer(Seq(Seq(0, 1))).coalesce(1, withNull)
      .map(_.prefLoc).toSeq === Seq(Some("host-a")))
    // Only the driver reads the groups, so tasks do not carry them.
    val serializer = new JavaSerializer(new SparkConf()).newInstance()
    val copy = serializer.deserialize[GroupedPartitionCoalescer](serializer.serialize(coalescer))
    assert(copy.groupedPartitions == null)
  }

  test("SPARK-61279: groups over a mapped parent prefer the hosts of its lineage") {
    // As over a scan: `GroupPartitionsExec` coalesces the scan's mapped RDD, which reports no
    // locations of its own, so the vote reads the hosts the scheduler finds through the lineage.
    val sc = spark.sparkContext
    val source = sc.makeRDD(Seq((0, Seq("h2")), (1, Seq("h1")), (2, Seq("h1")), (3, Seq("h3"))))
    val mapped = source.map(identity)
    val coalesced = mapped.coalesce(2, shuffle = false,
      Some(new GroupedPartitionCoalescer(Seq(Seq(0, 1, 2), Seq(3)))))
    assert(coalesced.partitions.map(coalesced.preferredLocations).toSeq === Seq(Seq("h1"), Nil))
    // The group of one leaves its location to the scheduler, which finds it through the lineage.
    assert(sc.getPreferredLocs(coalesced, 1).map(_.host) === Seq("h3"))
    // With no host anywhere in the lineage, a group names no location.
    val unplaced = sc.makeRDD(0 until 4, 4).map(identity).coalesce(2,
      shuffle = false, Some(new GroupedPartitionCoalescer(Seq(Seq(0, 1), Seq(2, 3)))))
    assert(unplaced.partitions.map(unplaced.preferredLocations).forall(_.isEmpty))
  }

  test("SPARK-61279: a zipped side that names no location leaves the task to the other side") {
    // A zip copies each side's own location, so a side whose groups leave their locations to the
    // scheduler drops out of the zipped task's locations when the other side names a host.
    val sc = spark.sparkContext
    // The other side is over a map, as over a scan, and names h3.
    val pair = sc.makeRDD(Seq((0, Seq("h3")), (1, Seq("h3")))).map(identity)
      .coalesce(1, shuffle = false, Some(new GroupedPartitionCoalescer(Seq(Seq(0, 1)))))
    // A group of one: the scheduler would offer both of its input's hosts.
    val single = sc.makeRDD(Seq((0, Seq("h1", "h2"))))
      .coalesce(1, shuffle = false, Some(new GroupedPartitionCoalescer(Seq(Seq(0)))))
    assert(sc.getPreferredLocs(single, 0).map(_.host).toSet === Set("h1", "h2"))
    val zipped = single.zipPartitions(pair)((left, right) => left ++ right)
    assert(sc.getPreferredLocs(zipped, 0).map(_.host) === Seq("h3"))
    // Groups over persisted data: the task leaves the executor that holds the cached block.
    val cached = sc.makeRDD(Seq((0, Seq("h1")), (1, Seq("h1")))).map(identity).cache()
    try {
      val cachedSide = cached.map(identity)
        .coalesce(1, shuffle = false, Some(new GroupedPartitionCoalescer(Seq(Seq(0, 1)))))
      cached.count()
      // The scheduler looks the cached blocks up again when the next job is submitted.
      cachedSide.count()
      val cachedLocations = sc.getPreferredLocs(cachedSide, 0)
      assert(cachedLocations.nonEmpty &&
        cachedLocations.forall(_.isInstanceOf[ExecutorCacheTaskLocation]), cachedLocations)
      val zippedCached = cachedSide.zipPartitions(pair)((left, right) => left ++ right)
      assert(sc.getPreferredLocs(zippedCached, 0).map(_.toString) === Seq("h3"))
    } finally {
      cached.unpersist()
    }
  }

  test("SPARK-61279: groups over persisted data leave their locations to the scheduler") {
    // As a `GroupPartitionsExec` over an `InMemoryTableScanExec`, whose cached RDD sits under maps.
    // A job computes the groups when it is submitted, before the scheduler looks the cached blocks
    // up, so a host fixed then would be the source's rather than the executor's that holds the
    // block.
    val sc = spark.sparkContext
    val cached = sc.makeRDD(Seq((0, Seq("h1")), (1, Seq("h1")))).map(identity).cache()
    try {
      val direct = cached.coalesce(1, shuffle = false,
        Some(new GroupedPartitionCoalescer(Seq(Seq(0, 1)))))
      assert(direct.partitions.map(direct.preferredLocations).toSeq === Seq(Nil))
      val coalesced = cached.map(identity).map(identity).coalesce(1, shuffle = false,
        Some(new GroupedPartitionCoalescer(Seq(Seq(0, 1)))))
      assert(coalesced.partitions.map(coalesced.preferredLocations).toSeq === Seq(Nil))
      cached.count()
      // The scheduler looks the cached blocks up again when the next job is submitted.
      coalesced.count()
      val locations = sc.getPreferredLocs(coalesced, 0)
      assert(locations.nonEmpty && locations.forall(_.isInstanceOf[ExecutorCacheTaskLocation]),
        locations)
    } finally {
      cached.unpersist()
    }
  }

  test("SPARK-61279: a group keeps an executor or HDFS-cache location that is the only one on " +
      "its host, and the scheduler offers every location of a group of one") {
    val sc = spark.sparkContext
    val source = sc.makeRDD(Seq(
      (0, Seq("executor_h9_7")), (1, Seq("hdfs_cache_h8")), (2, Seq("h1", "h2", "h3")),
      (3, Seq("executor_h9_7")), (4, Seq("executor_h9_7")),
      (5, Seq("executor_h9_7")), (6, Seq("h9")), (7, Seq("executor_h1_3")),
      (8, Seq("hdfs_cache_h8")), (9, Seq("hdfs_cache_h8"))))
    val groups = Seq(Seq(0), Seq(1), Seq(2), Seq(3, 4, 7), Seq(5, 6), Seq(8, 9))
    val coalesced = source.map(identity)
      .coalesce(groups.size, shuffle = false, Some(new GroupedPartitionCoalescer(groups)))
    // A group of one names no location, so the scheduler offers every location of its input.
    assert((0 until 3).map(sc.getPreferredLocs(coalesced, _).map(_.toString).sorted) === Seq(
      Seq("executor_h9_7"), Seq("hdfs_cache_h8"), Seq("h1", "h2", "h3")))
    // A larger group keeps a location that is the only one its inputs name on the host, whatever
    // they name on other hosts, and the host otherwise.
    assert(coalesced.partitions.drop(3).map(coalesced.preferredLocations).toSeq ===
      Seq(Seq("executor_h9_7"), Seq("h9"), Seq("hdfs_cache_h8")))
  }

  test("SPARK-61279: groups that share partitions leave their locations to the scheduler") {
    // As in a partially clustered join: under `REPLICATED_FOR_JOIN` every slot of a split key holds
    // the key's whole group, and on the other side each split is a group of one.
    val sc = spark.sparkContext
    val source = new LocationCountingRDD(sc, Seq(Seq("h1"), Seq("h1", "h2"), Seq("h5"), Seq("h5")))
    // A key split in two and a key that is not split: only the first one's slots share partitions.
    val mixed = source.map(identity).coalesce(3, shuffle = false,
      Some(new GroupedPartitionCoalescer(Seq(Seq(0, 1), Seq(0, 1), Seq(2, 3)))))
    assert(mixed.partitions.map(mixed.preferredLocations).toSeq === Seq(Nil, Nil, Seq("h5")))
    // Only the group that votes looks its partitions' locations up, once each.
    assert(source.lookups.get() === 2)
    // Zipped with the split side's groups of one, the tasks get master's locations: their own
    // split's when the split side comes first, and the first replicated partition's otherwise.
    val replicated = sc.makeRDD(Seq((0, Seq("h1", "x1")), (1, Seq("h1", "y1")))).map(identity)
      .coalesce(3, shuffle = false,
        Some(new GroupedPartitionCoalescer(Seq(Seq(0, 1), Seq(0, 1), Seq(0, 1)))))
    val split = sc.makeRDD(Seq((0, Seq("a")), (1, Seq("b")), (2, Seq("c")))).map(identity)
      .coalesce(3, shuffle = false,
        Some(new GroupedPartitionCoalescer(Seq(Seq(0), Seq(1), Seq(2)))))
    val splitFirst = split.zipPartitions(replicated)((left, right) => left ++ right)
    assert((0 until 3).map(sc.getPreferredLocs(splitFirst, _).map(_.host)) ===
      Seq(Seq("a"), Seq("b"), Seq("c")))
    val replicatedFirst = replicated.zipPartitions(split)((left, right) => left ++ right)
    assert((0 until 3).map(sc.getPreferredLocs(replicatedFirst, _).map(_.host).sorted) ===
      Seq.fill(3)(Seq("h1", "x1")))
  }

  test("SPARK-59436: a single expected partition in distribute mode groups the key's splits") {
    // One expected partition leaves nothing to spread over: the distributing side concatenates
    // all the key's splits into it, the same shape the replicate mode produces, rather than
    // keeping the first split and dropping the rest.
    def keyOf(a: Int): InternalRowComparableWrapper =
      InternalRowComparableWrapper(row(a), Seq(exprA))
    val child = ExecutableKeyedLeaf(KeyedPartitioning(Seq(exprA), Seq(row(1), row(1))))
    val gpe = GroupPartitionsExec(child,
      keyAlignment = Some(KeyAlignment(
        Seq(keyOf(1)),
        Some(Seq(ExpectedKeySpec(1, SPLIT_FOR_JOIN))))))
    gpe.execute()

    assert(gpe.metrics("numPartitions").value === 1)
    assert(gpe.metrics("numCoalescedPartitions").value === 1, "the partition merges both splits")
    assert(gpe.metrics("maxPartitionsPerGroup").value === 2)
    assert(!gpe.metrics.contains("numReplicatedPartitionReads"), "nothing replicates")
    // Both splits land in the single output partition; row i comes from child partition i.
    val parts = gpe.execute()
      .mapPartitions(it => Iterator.single(it.map(_.getInt(0)).toSeq)).collect().toSeq
    assert(parts === Seq(Seq(0, 1)))
  }

  test("SPARK-59436: distribute mode chunks the splits when the slots are fewer than the splits") {
    // A reserved count below the side's own splits is the advisory-chunk shape: the splits
    // spread over the slots in contiguous chunks of ceil(3 / 2) = 2, and the side still emits
    // exactly the reserved partition count, keeping the index pairing with the other side.
    def keyOf(a: Int): InternalRowComparableWrapper =
      InternalRowComparableWrapper(row(a), Seq(exprA))
    val child = ExecutableKeyedLeaf(KeyedPartitioning(Seq(exprA), Seq(row(1), row(1), row(1))))
    val gpe = GroupPartitionsExec(child,
      keyAlignment = Some(KeyAlignment(
        Seq(keyOf(1)),
        Some(Seq(ExpectedKeySpec(2, SPLIT_FOR_JOIN, skewed = true))))))
    gpe.execute()

    assert(gpe.metrics("numPartitions").value === 2)
    assert(gpe.metrics("numCoalescedPartitions").value === 1, "the first chunk merges two")
    assert(gpe.metrics("maxPartitionsPerGroup").value === 2)
    val parts = gpe.execute()
      .mapPartitions(it => Iterator.single(it.map(_.getInt(0)).toSeq)).collect().toSeq
    assert(parts === Seq(Seq(0, 1), Seq(2)), "contiguous chunks, no split dropped")
    assert(gpe.metrics("numSkewedKeyGroups").value === 1)
  }

  test("SPARK-59436: per-key specs mix distribute and replicate within one alignment") {
    def keyOf(a: Int): InternalRowComparableWrapper =
      InternalRowComparableWrapper(row(a), Seq(exprA))
    val child = ExecutableKeyedLeaf(KeyedPartitioning(Seq(exprA), Seq(row(1), row(1), row(2))))
    val gpe = GroupPartitionsExec(child,
      keyAlignment = Some(KeyAlignment(
        Seq(keyOf(1), keyOf(2)),
        Some(Seq(
          ExpectedKeySpec(2, SPLIT_FOR_JOIN, skewed = true),
          ExpectedKeySpec(2, REPLICATED_FOR_JOIN))))))
    assert(gpe.grouping.layout.ungroupingOrigins.contains(Seq(
      SPLIT_FOR_JOIN, SPLIT_FOR_JOIN, REPLICATED_FOR_JOIN, REPLICATED_FOR_JOIN)))
    gpe.execute()

    // Key 1 spreads its 2 splits over its 2 expected partitions; key 2 replicates its single
    // split to both of its expected partitions, one read beyond the first.
    assert(gpe.metrics("numPartitions").value === 4)
    assert(gpe.metrics("numReplicatedPartitionReads").value === 1)
    assert(gpe.metrics("numCoalescedPartitions").value === 0)
    assert(gpe.metrics("maxPartitionsPerGroup").value === 1)
    // Only the marked key counts as skewed, whichever mode this side holds it in.
    assert(gpe.metrics("numSkewedKeyGroups").value === 1)
    assert(gpe.simpleString(Int.MaxValue).contains("DistributesAnyKey: true"),
      "any distribute key marks the node")
    // Key 1's splits stay apart over its two slots; key 2's single split is re-read by both of
    // its slots. Row i comes from child partition i.
    val parts = gpe.execute()
      .mapPartitions(it => Iterator.single(it.map(_.getInt(0)).toSeq)).collect().toSeq
    assert(parts === Seq(Seq(0), Seq(1), Seq(2), Seq(2)))
  }
}

private case class DummyLeafSparkPlan(
    override val outputOrdering: Seq[SortOrder] = Nil,
    override val outputPartitioning: Partitioning = UnknownPartitioning(0),
    override val supportsColumnar: Boolean = false
  ) extends LeafExecNode with SafeForKWayMerge {
  override protected def doExecute(): RDD[InternalRow] =
    throw new UnsupportedOperationException
  override protected def doExecuteColumnar(): RDD[ColumnarBatch] =
    throw new UnsupportedOperationException
  override def output: Seq[Attribute] = Seq.empty
}

/** A columnar leaf that does not mix in `SafeForKWayMerge`. */
private case class UnsafeColumnarLeaf(override val outputPartitioning: Partitioning)
    extends LeafExecNode {
  override def supportsColumnar: Boolean = true
  override protected def doExecute(): RDD[InternalRow] = throw new UnsupportedOperationException
  override def output: Seq[Attribute] = Seq.empty
}

/** A node that returns its child's rows as they are, and mixes in SafeForKWayMerge. */
private case class SafePassThrough(child: SparkPlan) extends UnaryExecNode with SafeForKWayMerge {
  override def output: Seq[Attribute] = child.output
  override def outputPartitioning: Partitioning = child.outputPartitioning
  override def outputOrdering: Seq[SortOrder] = child.outputOrdering
  override protected def doExecute(): RDD[InternalRow] = child.execute()
  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    copy(child = newChild)
}

/** A leaf whose ordering follows a config, the way a V2 scan's key-derived ordering does. */
private case class ConfOrderedLeaf(
    ordering: Seq[SortOrder],
    override val outputPartitioning: Partitioning) extends LeafExecNode with SafeForKWayMerge {
  override def outputOrdering: Seq[SortOrder] =
    if (conf.v2BucketingPartitionKeyOrderingEnabled) ordering else Nil
  override protected def doExecute(): RDD[InternalRow] =
    throw new UnsupportedOperationException
  override def output: Seq[Attribute] = Seq.empty
}

/** An executable leaf reporting one partition per partition key, for metric value tests. */
private case class ExecutableKeyedLeaf(kp: KeyedPartitioning)
  extends LeafExecNode with SafeForKWayMerge {
  override def outputPartitioning: Partitioning = kp
  override def output: Seq[Attribute] = Seq(AttributeReference("a", IntegerType)())
  override protected def doExecute(): RDD[InternalRow] = {
    val n = kp.numPartitions
    SparkContext.getActive.get.parallelize(0 until n, n).map(i => InternalRow(i))
  }
}

/** The years since the epoch of a timestamp, computed by `eval` only. It generates no code. */
private case class InterpretedYears(child: Expression) extends UnaryExpression {
  override def dataType: DataType = IntegerType
  override protected def nullSafeEval(input: Any): Any =
    YearsFunction.invoke(input.asInstanceOf[Long])
  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    throw QueryExecutionErrors.cannotGenerateCodeForExpressionError(this)
  override protected def withNewChildInternal(newChild: Expression): InterpretedYears =
    copy(child = newChild)
}

/** An RDD that counts how often its preferred locations are looked up. */
private class LocationCountingRDD(sc: SparkContext, locations: Seq[Seq[String]])
  extends RDD[Int](sc, Nil) {
  val lookups = new AtomicInteger()
  override def compute(split: Partition, context: TaskContext): Iterator[Int] = Iterator.empty
  override protected def getPartitions: Array[Partition] =
    locations.indices.map(i => new Partition { override def index: Int = i }).toArray
  override protected def getPreferredLocations(split: Partition): Seq[String] = {
    lookups.incrementAndGet()
    locations(split.index)
  }
}
