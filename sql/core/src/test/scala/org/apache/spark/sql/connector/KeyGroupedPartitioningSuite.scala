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
package org.apache.spark.sql.connector

import java.sql.Timestamp
import java.util.Collections

import scala.collection.immutable.BitSet

import org.apache.logging.log4j.Level
import org.apache.logging.log4j.core.LogEvent

import org.apache.spark.{SparkConf, SparkException, TaskContext}
import org.apache.spark.rdd.SortedMergeCoalescedRDD
import org.apache.spark.sql.{AnalysisException, DataFrame, ExplainSuiteHelper, QueryTest, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.encoders.ExamplePointUDT
import org.apache.spark.sql.catalyst.expressions.{Alias, Ascending, AttributeReference, BloomFilterMightContain, Cast, Descending, DynamicPruningExpression, ExprId, Literal, TransformExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.Complete
import org.apache.spark.sql.catalyst.plans.{Cross, ExistenceJoin, FullOuter, Inner, JoinType, LeftAnti, LeftSemi, LeftSingle, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.plans.physical
import org.apache.spark.sql.catalyst.plans.physical.{HASH_ROUTING, KeyedPartitioning, PartitioningCollection, REPLICATED_FOR_JOIN, ROUTING_LOST, SPLIT_FOR_JOIN}
import org.apache.spark.sql.catalyst.util.GenericArrayData
import org.apache.spark.sql.classic.Dataset
import org.apache.spark.sql.connector.catalog.{BufferedRows, Column, Identifier, InMemoryBaseTable, InMemoryCatalog, InMemoryCatalystRuntimeFilterCatalog, InMemoryTable, InMemoryTableCatalog, InMemoryWithV2FilterCatalog}
import org.apache.spark.sql.connector.catalog.constraints.Constraint
import org.apache.spark.sql.connector.catalog.functions._
import org.apache.spark.sql.connector.distributions.{Distribution, Distributions}
import org.apache.spark.sql.connector.expressions._
import org.apache.spark.sql.connector.expressions.Expressions._
import org.apache.spark.sql.connector.read.{Batch, InputPartition, Scan, ScanBuilder, SupportsReportOrdering, SupportsReportPartitioning}
import org.apache.spark.sql.connector.read.partitioning.{KeyGroupedPartitioning, Partitioning}
import org.apache.spark.sql.execution.{ColumnarToRowExec, ExtendedMode, FormattedMode, InputAdapter,
  InSubqueryExec, LocalTableScanExec, ProjectExec, RDDScanExec, SimpleMode, SortExec, SparkPlan,
  SparkStrategy, SubqueryExec, UnionExec, WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AQEShuffleReadExec, ResultQueryStageExec, ShuffleQueryStageExec, TableCacheQueryStageExec}
import org.apache.spark.sql.execution.aggregate.{BaseAggregateExec, HashAggregateExec, SortAggregateExec}
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, DataSourceV2ScanRelation, GroupPartitionsExec}
import org.apache.spark.sql.execution.exchange.{ENSURE_REQUIREMENTS, EnsureRequirements, ReusedExchangeExec, ShuffleExchangeExec, ShuffleExchangeLike, ValidateRequirements}
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, ShuffledHashJoinExec, ShuffledJoin, SortMergeJoinExec}
import org.apache.spark.sql.execution.metric.SQLMetricsTestUtils
import org.apache.spark.sql.execution.ui.SparkPlanGraphNode
import org.apache.spark.sql.execution.window.{Final, Partial, WindowGroupLimitExec, WindowGroupLimitMode}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{coalesce, col, count, lit, max, row_number, udf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf._
import org.apache.spark.sql.internal.connector.SchemaAlignmentConfig
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.unsafe.types.{CalendarInterval, UTF8String}

abstract class KeyGroupedPartitioningSuiteBase extends DistributionAndOrderingSuiteBase {

  protected val emptyProps: java.util.Map[String, String] = {
    Collections.emptyMap[String, String]
  }

  protected val items: String = "items"
  protected val itemsColumns: Array[Column] = Array(
    Column.create("id", LongType),
    Column.create("name", StringType),
    Column.create("price", FloatType),
    Column.create("arrive_time", TimestampType))

  protected val purchases: String = "purchases"
  protected val purchasesColumns: Array[Column] = Array(
    Column.create("item_id", LongType),
    Column.create("price", FloatType),
    Column.create("time", TimestampType))

  protected def createTable(
      table: String,
      columns: Array[Column],
      partitions: Array[Transform],
      ordering: Array[SortOrder] = Array.empty,
      catalog: InMemoryTableCatalog = catalog): Unit = {
    catalog.createTable(Identifier.of(Array("ns"), table),
      columns, partitions, emptyProps, Distributions.unspecified(), ordering, None, None,
      numRowsPerSplit = 1)
  }

  protected def collectShuffles(plan: SparkPlan): Seq[ShuffleExchangeLike] = {
    // here we skip collecting shuffle operators that are not associated with SMJ
    collect(plan) {
      case s: SortMergeJoinExec => s
    }.flatMap(smj =>
      collect(smj) {
        case s: ShuffleExchangeExec => s
      })
  }.toSet.toSeq

  protected def collectGroupPartitions(plan: SparkPlan): Seq[GroupPartitionsExec] = {
    // here we skip collecting group-partition operators that are not associated with SMJ
    collect(plan) {
      case s: SortMergeJoinExec => s
    }.flatMap(smj =>
      collect(smj) {
        case g: GroupPartitionsExec => g
      })
  }.toSet.toSeq

  protected def collectScans(plan: SparkPlan): Seq[BatchScanExec] = {
    collect(plan) { case s: BatchScanExec => s }
  }

  /** The nodes of the whole-stage codegen stages of `plan`, down to their inputs. */
  protected def codegenStageNodes(plan: SparkPlan): Seq[SparkPlan] = {
    def inStage(plan: SparkPlan): Seq[SparkPlan] = plan match {
      case _: InputAdapter => Nil
      case _ => plan +: plan.children.flatMap(inStage)
    }
    collect(plan) { case stage: WholeStageCodegenExec => stage }
      .flatMap(stage => inStage(stage.child))
  }

}

/**
 * Tests for runtime filtering under a storage-partitioned join, whose outcome depends on how the
 * scan takes runtime filters.
 */
trait KeyGroupedPartitioningRuntimeFilterTests extends KeyGroupedPartitioningSuiteBase {

  /**
   * Helper method to verify that filteredPartitions contains the expected number of
   * Some and None values. This is used to verify that dynamic partition filtering
   * properly fills filtered-out partitions with None.
   */
  private def assertFilteredPartitions(
      scans: Seq[BatchScanExec],
      expectedTotalPartitions: Seq[Int],
      expectedFilteredOutPartitions: Seq[Int]): Unit = {
    assert(scans.size === expectedTotalPartitions.size,
      s"Expected ${expectedTotalPartitions.size} scans but got ${scans.size}")

    scans.zip(expectedTotalPartitions).zip(expectedFilteredOutPartitions).foreach {
      case ((scan, expectedTotal), expectedFiltered) =>
        val filtered = scan.filteredPartitions
        assert(filtered.size === expectedTotal,
          s"Expected $expectedTotal total partitions but got ${filtered.size}")

        val noneCount = filtered.count(_.isEmpty)
        assert(noneCount === expectedFiltered,
          s"Expected $expectedFiltered None values but got $noneCount")

        val someCount = filtered.count(_.isDefined)
        assert(someCount === (expectedTotal - expectedFiltered),
          s"Expected ${expectedTotal - expectedFiltered} Some values but got $someCount")
    }
  }

  test("data source partitioning + dynamic partition filtering") {
    withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
        SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "false",
        SQLConf.DYNAMIC_PARTITION_PRUNING_FALLBACK_FILTER_RATIO.key -> "10") {
      val items_partitions = Array(identity("id"))
      createTable(items, itemsColumns, items_partitions)
      sql(s"INSERT INTO testcat.ns.$items VALUES " +
          s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
          s"(1, 'aa', 41.0, cast('2020-01-15' as timestamp)), " +
          s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
          s"(2, 'bb', 10.5, cast('2020-01-01' as timestamp)), " +
          s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

      val purchases_partitions = Array(identity("item_id"))
      createTable(purchases, purchasesColumns, purchases_partitions)
      sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
          s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
          s"(1, 44.0, cast('2020-01-15' as timestamp)), " +
          s"(1, 45.0, cast('2020-01-15' as timestamp)), " +
          s"(2, 11.0, cast('2020-01-01' as timestamp)), " +
          s"(3, 19.5, cast('2020-02-01' as timestamp))")

      Seq(true, false).foreach { pushDownValues =>
        withSQLConf(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString) {
          // number of unique partitions changed after dynamic filtering - the gap should be filled
          // with empty partitions and the job should still succeed
          var df = sql(s"SELECT sum(p.price) from testcat.ns.$items i, testcat.ns.$purchases p " +
              "WHERE i.id = p.item_id AND i.price > 40.0")

          var shuffles = collectShuffles(df.queryExecution.executedPlan)
          assert(shuffles.isEmpty, "should not add shuffle for both sides of the join")
          var scans = collectScans(df.queryExecution.executedPlan)
          assert(scans.forall(_.outputPartitioning.numPartitions === 5))
          var groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
          assert(groupPartitions.forall(_.outputPartitioning.numPartitions === 3))

          checkAnswer(df, Seq(Row(131)))

          // Verify that filteredPartitions contains None for filtered-out partitions.
          // After DPF with filter i.price > 40.0, only id=1 survives on items side.
          // The purchases side should be pruned to only item_id=1.
          // purchases: 5 total partitions (3 for id=1, 1 for id=2, 1 for id=3)
          // After DPF: 3 Some (id=1), 2 None (id=2, id=3)
          assertFilteredPartitions(scans, Seq(5, 5), Seq(0, 2))

          // dynamic filtering doesn't change partitioning so storage-partitioned join should kick
          // in
          df = sql(s"SELECT sum(p.price) from testcat.ns.$items i, testcat.ns.$purchases p " +
              "WHERE i.id = p.item_id AND i.price >= 10.0")

          shuffles = collectShuffles(df.queryExecution.executedPlan)
          assert(shuffles.isEmpty, "should not add shuffle for both sides of the join")
          scans = collectScans(df.queryExecution.executedPlan)
          assert(scans.forall(_.outputPartitioning.numPartitions === 5))
          groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
          assert(groupPartitions.forall(_.outputPartitioning.numPartitions === 3))

          checkAnswer(df, Seq(Row(303.5)))

          // With filter i.price >= 10.0, all ids (1, 2, 3) survive,
          // so no partitions should be filtered out
          assertFilteredPartitions(scans, Seq(5, 5), Seq(0, 0))
        }
      }
    }
  }

  test("SPARK-60741: dynamic partition filtering keeps the build side's keyed partitioning") {
    withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
        SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "false",
        SQLConf.DYNAMIC_PARTITION_PRUNING_FALLBACK_FILTER_RATIO.key -> "10") {
      val items_partitions = Array(identity("id"))
      createTable(items, itemsColumns, items_partitions)
      sql(s"INSERT INTO testcat.ns.$items VALUES " +
          s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
          s"(1, 'aa', 41.0, cast('2020-01-15' as timestamp)), " +
          s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
          s"(2, 'bb', 10.5, cast('2020-01-01' as timestamp)), " +
          s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

      val purchases_partitions = Array(identity("item_id"))
      createTable(purchases, purchasesColumns, purchases_partitions)
      sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
          s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
          s"(1, 44.0, cast('2020-01-15' as timestamp)), " +
          s"(1, 45.0, cast('2020-01-15' as timestamp)), " +
          s"(2, 11.0, cast('2020-01-01' as timestamp)), " +
          s"(3, 19.5, cast('2020-02-01' as timestamp))")

      // The false arm exercises PlanDynamicPruningFilters and the true arm
      // PlanAdaptiveDynamicPruningFilters.
      Seq(false, true).foreach { aqeEnabled =>
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqeEnabled.toString) {
          val df = sql(s"SELECT sum(p.price) FROM testcat.ns.$items i, " +
              s"testcat.ns.$purchases p WHERE i.id = p.item_id AND i.price > 40.0")
          checkAnswer(df, Seq(Row(131)))

          // The subquery groups only on the build side's key column, which is a partition key of
          // `items`, so its aggregate must keep the scan's keyed partitioning. These keys repeat
          // across splits, so keeping the partitioning means a `GroupPartitionsExec` coalesces
          // them, and no shuffle is needed.
          val plan = df.queryExecution.executedPlan
          val subqueries = collectScans(plan)
            .flatMap(_.runtimeFilters)
            .flatMap(_.collect { case d: DynamicPruningExpression => d })
            .flatMap(_.collect { case i: InSubqueryExec => i.plan })
          assert(subqueries.nonEmpty, s"expected a DPP subquery, got:\n$plan")
          subqueries.foreach {
            case subquery: SubqueryExec =>
              val subPlan = subquery.child
              assert(subPlan.isInstanceOf[AdaptiveSparkPlanExec] == aqeEnabled,
                s"the DPP subquery should be adaptive only with AQE:\n$subPlan")
              assert(collect(subPlan) { case s: ShuffleExchangeLike => s }.isEmpty,
                s"the DPP subquery should not shuffle:\n$subPlan")
              assert(collect(subPlan) { case g: GroupPartitionsExec => g }.nonEmpty,
                s"the DPP subquery should group the keyed partitions:\n$subPlan")
            case other =>
              fail(s"expected a SubqueryExec, got $other")
          }

          // DPP keeps only the item_id = 1 splits of `purchases`.
          assertFilteredPartitions(collectScans(plan), Seq(5, 5), Seq(0, 2))

          // The outer query keeps its storage-partitioned join.
          assert(collectShuffles(plan).isEmpty,
            s"should not add shuffle for both sides of the join:\n$plan")
        }
      }
    }
  }

  test("SPARK-42038: partially clustered: with dynamic partition filtering") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-15' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'bb', 10.5, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp)), " +
        s"(4, 'dd', 18.0, cast('2023-01-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 44.0, cast('2020-01-15' as timestamp)), " +
        s"(1, 45.0, cast('2020-01-15' as timestamp)), " +
        s"(1, 50.0, cast('2020-01-15' as timestamp)), " +
        s"(1, 55.0, cast('2020-01-15' as timestamp)), " +
        s"(1, 60.0, cast('2020-01-15' as timestamp)), " +
        s"(1, 65.0, cast('2020-01-15' as timestamp)), " +
        s"(2, 11.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 19.5, cast('2020-02-01' as timestamp)), " +
        s"(5, 25.0, cast('2023-01-01' as timestamp)), " +
        s"(5, 26.0, cast('2023-01-01' as timestamp)), " +
        s"(5, 28.0, cast('2023-01-01' as timestamp)), " +
        s"(6, 50.0, cast('2023-02-01' as timestamp)), " +
        s"(6, 50.0, cast('2023-02-01' as timestamp))")

    Seq(true, false).foreach { pushDownValues =>
      // (partially clustered, partition filtering, expected alignment of both legs): without
      // filtering both legs pad up to the union of the two sides' keys, and filtering narrows
      // the joined groups to their intersection, which dynamic filtering also shrinks here.
      Seq(("true", "false", 15), ("true", "true", 9),
          ("false", "false", 6), ("false", "true", 3)).foreach {
        case (enable, filter, expected) =>
          withSQLConf(
              SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
              SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
              SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "false",
              SQLConf.DYNAMIC_PARTITION_PRUNING_FALLBACK_FILTER_RATIO.key -> "10",
              SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
              SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> enable,
              SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> filter) {

            // When partition values are pushed down, storage-partitioned join fills the missing
            // partitions & splits after dynamic filtering with empty partitions & splits.
            val df = sql(s"SELECT sum(p.price) from " +
                s"testcat.ns.$purchases p, testcat.ns.$items i WHERE " +
                s"p.item_id = i.id AND p.price < 45.0")

            checkAnswer(df, Seq(Row(213.5)))
            val shuffles = collectShuffles(df.queryExecution.executedPlan)
            val scans = collectScans(df.queryExecution.executedPlan)
            val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
            assert(scans.map(_.outputPartitioning.numPartitions) === Seq(14, 6))
            if (pushDownValues) {
              // Filtering only narrows the pushed-down key groups, so it never brings a shuffle
              // back to either leg.
              assert(shuffles.isEmpty, "should not add shuffle for both sides of the join")
              assert(groupPartitions.map(_.outputPartitioning.numPartitions).toSet ===
                Set(expected))
            } else {
              assert(shuffles.nonEmpty,
                "should contain shuffle when not pushing down partition values")
              assert(groupPartitions.isEmpty)
            }

            // Verify filteredPartitions for DPF.
            // After filter p.price < 45.0, purchases has item_ids {1, 2, 3, 5}.
            // Items side should be pruned to these ids. Since items has {1, 2, 3, 4},
            // id=4 should be filtered out.
            // purchases: 14 total, all kept (0 None) - no DPF on probe side
            // items: 6 total, id=4 filtered (1 None)
            assertFilteredPartitions(scans, Seq(14, 6), Seq(0, 1))
          }
      }
    }
  }

  test("SPARK-45652: SPJ should handle empty partition after dynamic filtering") {
    withSQLConf(
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
      SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "false",
      SQLConf.DYNAMIC_PARTITION_PRUNING_FALLBACK_FILTER_RATIO.key -> "10") {
      val items_partitions = Array(identity("id"))
      createTable(items, itemsColumns, items_partitions)
      sql(s"INSERT INTO testcat.ns.$items VALUES " +
          s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
          s"(1, 'aa', 41.0, cast('2020-01-15' as timestamp)), " +
          s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
          s"(2, 'bb', 10.5, cast('2020-01-01' as timestamp)), " +
          s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

      val purchases_partitions = Array(identity("item_id"))
      createTable(purchases, purchasesColumns, purchases_partitions)
      sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
          s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
          s"(1, 44.0, cast('2020-01-15' as timestamp)), " +
          s"(1, 45.0, cast('2020-01-15' as timestamp)), " +
          s"(2, 11.0, cast('2020-01-01' as timestamp)), " +
          s"(3, 19.5, cast('2020-02-01' as timestamp))")

      Seq(true, false).foreach { pushDownValues =>
        Seq(true, false).foreach { partiallyClustered => {
          withSQLConf(
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key ->
                partiallyClustered.toString,
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString) {
            // The dynamic filtering effectively filtered out all the partitions
            val df = sql(s"SELECT p.price from testcat.ns.$items i, testcat.ns.$purchases p " +
                "WHERE i.id = p.item_id AND i.price > 50.0")
            checkAnswer(df, Seq.empty)
          }
        }
        }
      }
    }
  }

  test("SPARK-59248: runtime filtering with a pruned partition key keeps the full key rows") {
    withSQLConf(
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
      SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "false",
      SQLConf.DYNAMIC_PARTITION_PRUNING_FALLBACK_FILTER_RATIO.key -> "10",
      SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      createTable(items, itemsColumns, Array(identity("id")))
      sql(s"INSERT INTO testcat.ns.$items VALUES " +
          s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
          s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
          s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

      val pCols = Array(
        Column.create("store_id", IntegerType),
        Column.create("item_id", LongType),
        Column.create("price", FloatType))
      createTable(purchases, pCols, Array(identity("store_id"), identity("item_id")))
      sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
          s"(10, 1, 42.0), (20, 1, 44.0), (30, 2, 11.0), (40, 3, 19.5)")

      // `store_id` is the leading partition key and is not selected, so it is pruned and the
      // reported partitioning is projected onto item_id. The runtime filter on item_id re-plans the
      // scan's partitions, which must stay keyed and ordered by the full (store_id, item_id) rows,
      // not the projected item_id-only key types.
      //
      // `item_id` must match `items.id` in type. A narrower type makes the join cast it, and
      // `translateRuntimeFilterV2` cannot translate a cast, so no filter reaches the scan and the
      // re-planning path never runs.
      //
      // Only `KeyGroupedPartitioningRuntimeFilterSuite` reaches that path with a pruned key. The
      // scans of the V2 filter and Catalyst fixtures keep the full table schema, so `store_id`
      // stays in the output and nothing is projected away; those suites run the same query with
      // no column pruned.
      val df = sql(
        s"SELECT p.item_id, p.price from testcat.ns.$items i, testcat.ns.$purchases p " +
          "WHERE i.id = p.item_id AND i.price > 20.0 ORDER BY p.item_id, p.price")
      checkAnswer(df, Seq(Row(1L, 42.0f), Row(1L, 44.0f)))
    }
  }

  test("SPARK-60260: a storage-partitioned join keeps the planned keyed layout when v2 bucketing " +
    "is disabled after planning") {
    // reportedKeyedPartitioning used to read spark.sql.sources.v2.bucketing.enabled at execution,
    // so turning it off between planning and execution dropped the keyed layout on the scan that
    // PlanAdaptiveDynamicPruningFilters rebuilds at stage creation, and the sort-merge join then
    // lined partitions up wrong. The decision is frozen at planning now. Covered across three
    // shapes, each planned with bucketing on and then executed with it off, AQE on.
    val letters = Seq("a", "b", "c", "d", "e", "f", "g")

    // Plan under bucketing on (so the keyed layout and DPP are decided here), assert the shape,
    // then execute with bucketing off and check both the rows and that the rebuilt keyed scan kept
    // its KeyedPartitioning. checkToRDD = false runs only the committed plan, not a new one.
    def check(filter: String, expected: Seq[Row], groupPartitions: Boolean, shuffle: Boolean)
      : Unit = {
      val df = sql(s"SELECT i.id, i.name, p.price FROM testcat.ns.$items i " +
        s"JOIN testcat.ns.$purchases p ON i.id = p.item_id WHERE $filter")
      val plan = df.queryExecution.executedPlan
      assert(collect(plan) { case j: SortMergeJoinExec => j }.nonEmpty,
        s"expected a sort-merge join:\n$plan")
      assert(collectScans(plan).exists(_.runtimeFilters.nonEmpty),
        s"expected dynamic partition pruning on the keyed scan:\n$plan")
      assert(collectGroupPartitions(plan).nonEmpty == groupPartitions,
        s"expected GroupPartitionsExec present == $groupPartitions:\n$plan")
      assert(collectShuffles(plan).nonEmpty == shuffle,
        s"expected a shuffle present == $shuffle:\n$plan")

      withSQLConf(SQLConf.V2_BUCKETING_ENABLED.key -> "false") {
        // Without checkToRDD, so only the committed plan runs, not a newly planned one.
        QueryTest.checkAnswer(df, expected, checkToRDD = false)
        // Re-collected, because under AQE executedPlan only reaches the rebuilt scans once the
        // query has run. Without this fix the rebuilt keyed scan reports UnknownPartitioning here.
        val executed = df.queryExecution.executedPlan
        // The scan with the DPP filter is the one PlanAdaptiveDynamicPruningFilters rebuilds.
        val rebuilt = collectScans(executed).filter(_.runtimeFilters.nonEmpty)
        assert(rebuilt.nonEmpty &&
          rebuilt.forall(_.outputPartitioning.isInstanceOf[KeyedPartitioning]),
          s"expected the rebuilt scan to keep its keyed layout:\n$executed")
      }
    }

    withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
        SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "false",
        SQLConf.DYNAMIC_PARTITION_PRUNING_FALLBACK_FILTER_RATIO.key -> "10") {

      // Shape 1: one split per key on both sides, no GroupPartitionsExec above the join. Without
      // this fix it returns 2 of the 7 rows, and fails with "Can't zip RDDs" once a filter prunes.
      withTable(s"testcat.ns.$items", s"testcat.ns.$purchases") {
        createTable(items, itemsColumns, Array(identity("id")))
        sql(s"INSERT INTO testcat.ns.$items VALUES " + (1 to 7).map(i =>
          s"($i, '${letters(i - 1)}', 10.0, cast('2020-01-01' as timestamp))").mkString(", "))
        createTable(purchases, purchasesColumns, Array(identity("item_id")))
        sql(s"INSERT INTO testcat.ns.$purchases VALUES " + (1 to 7).map(i =>
          s"($i, $i.0, cast('2020-01-01' as timestamp))").mkString(", "))
        check("p.price > 0.0", (1 to 7).map(i => Row(i.toLong, letters(i - 1), i.toFloat)),
          groupPartitions = false, shuffle = false)
        check("p.price > 5.0", Seq(6, 7).map(i => Row(i.toLong, letters(i - 1), i.toFloat)),
          groupPartitions = false, shuffle = false)
      }

      // Shape 2: two rows per id on items, so a GroupPartitionsExec sits above the pruned scan.
      // Without this fix it fails with INTERNAL_ERROR (the node's child no longer reports the
      // partitioning it was planned over).
      withTable(s"testcat.ns.$items", s"testcat.ns.$purchases") {
        createTable(items, itemsColumns, Array(identity("id")))
        sql(s"INSERT INTO testcat.ns.$items VALUES " + (1 to 7).flatMap(i => Seq(
          s"($i, '${letters(i - 1)}', 10.0, cast('2020-01-01' as timestamp))",
          s"($i, '${letters(i - 1)}', 11.0, cast('2020-01-02' as timestamp))")).mkString(", "))
        createTable(purchases, purchasesColumns, Array(identity("item_id")))
        sql(s"INSERT INTO testcat.ns.$purchases VALUES " + (1 to 7).map(i =>
          s"($i, $i.0, cast('2020-01-01' as timestamp))").mkString(", "))
        check("p.price > 0.0",
          (1 to 7).flatMap(i => Seq.fill(2)(Row(i.toLong, letters(i - 1), i.toFloat))),
          groupPartitions = true, shuffle = false)
        check("p.price > 5.0",
          Seq(6, 7).flatMap(i => Seq.fill(2)(Row(i.toLong, letters(i - 1), i.toFloat))),
          groupPartitions = true, shuffle = false)
      }

      // Shape 3: purchases is not partitioned and the SPJ shuffle is on, so it is shuffled onto the
      // keyed items scan. Without this fix it returns 2 of 7, or fails to zip once a filter prunes.
      withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
        withTable(s"testcat.ns.$items", s"testcat.ns.$purchases") {
          createTable(items, itemsColumns, Array(identity("id")))
          sql(s"INSERT INTO testcat.ns.$items VALUES " + (1 to 7).map(i =>
            s"($i, '${letters(i - 1)}', 10.0, cast('2020-01-01' as timestamp))").mkString(", "))
          createTable(purchases, purchasesColumns, Array.empty[Transform])
          sql(s"INSERT INTO testcat.ns.$purchases VALUES " + (1 to 7).map(i =>
            s"($i, $i.0, cast('2020-01-01' as timestamp))").mkString(", "))
          check("p.price > 0.0", (1 to 7).map(i => Row(i.toLong, letters(i - 1), i.toFloat)),
            groupPartitions = false, shuffle = true)
          check("p.price > 5.0", Seq(6, 7).map(i => Row(i.toLong, letters(i - 1), i.toFloat)),
            groupPartitions = false, shuffle = true)
        }
      }

      // Shape 4: a scalar subquery over the keyed column is a runtime filter of the keyed scan too.
      // Without this fix it returns 1 of 3 rows with AQE off, or fails to zip with the Catalyst
      // runtime filters. DPP stays off here, so the scalar subquery is the keyed scan's only
      // runtime filter. The SPARK-60752 tests below cover a scalar subquery filter with DPP on.
      Seq(true, false).foreach { aqe =>
        withSQLConf(
            SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "false",
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
          withTable(s"testcat.ns.$items", s"testcat.ns.$purchases") {
            createTable(items, itemsColumns, Array(identity("id")))
            sql(s"INSERT INTO testcat.ns.$items VALUES " + (1 to 7).map(i =>
              s"($i, '${letters(i - 1)}', 10.0, cast('2020-01-01' as timestamp))").mkString(", "))
            createTable(purchases, purchasesColumns, Array(identity("item_id")))
            sql(s"INSERT INTO testcat.ns.$purchases VALUES " + (1 to 7).map(i =>
              s"($i, $i.0, cast('2020-01-01' as timestamp))").mkString(", "))
            check(s"i.id >= (SELECT min(item_id) FROM testcat.ns.$purchases WHERE price > 4.0)",
              (5 to 7).map(i => Row(i.toLong, letters(i - 1), i.toFloat)),
              groupPartitions = false, shuffle = false)
          }
        }
      }
    }
  }

  /**
   * Runs `f` over `items` and `purchases`, both partitioned by the ids 1 to 7, with `rowsPerKey`
   * rows in each `purchases` key, under the confs of a DPP subquery that reuses no broadcast.
   */
  private def withDppSubqueryTables(rowsPerKey: Int)(f: => Unit): Unit = {
    withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
        SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "false",
        SQLConf.DYNAMIC_PARTITION_PRUNING_FALLBACK_FILTER_RATIO.key -> "10") {
      createTable(items, itemsColumns, Array(identity("id")))
      sql(s"INSERT INTO testcat.ns.$items VALUES " + (1 to 7).map(i =>
        s"($i, 'x', 10.0, cast('2020-01-01' as timestamp))").mkString(", "))
      createTable(purchases, purchasesColumns, Array(identity("item_id")))
      sql(s"INSERT INTO testcat.ns.$purchases VALUES " + (1 to 7).flatMap(i =>
        Seq.fill(rowsPerKey)(s"($i, $i.0, cast('2020-01-01' as timestamp))")).mkString(", "))
      f
    }
  }

  /**
   * Checks the rows of `query`, and that its join plans no shuffle. With AQE off only. With AQE on,
   * the copies of the join's scan plan their partitions when the result stage is created and asks
   * `supportsColumnar`, before the DPP subquery prunes the shared `Scan`. That holds for a scan in
   * the default `PARTITION_DEFINED` columnar support mode, as the fixtures' scans are.
   * `KeyGroupedPartitioningSuite` runs AQE on over a scan that declares its mode.
   */
  private def checkStoragePartitionedJoin(query: String, expected: Seq[Row]): Unit = {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val df = sql(query)
      checkAnswer(df, expected)
      val plan = df.queryExecution.executedPlan
      assert(collectShuffles(plan).isEmpty,
        s"The join should stay storage-partitioned:\n$plan")
    }
  }

  test("SPARK-60752: a DPP subquery's build side does not change the layout of the scan it " +
    "shares with the join") {
    // A DPP subquery that does not reuse a broadcast plans its build side again, over the same
    // `Scan` as the join's `purchases` scan. A scalar subquery filter on `item_id` is a runtime
    // filter of both, and the subquery runs it first, which prunes the shared `Scan` if it filters
    // itself in place. The join's scan is a copy made after planning, when the scalar subquery is
    // replaced by a reused one. Had it planned its partitions again, it would report fewer of them
    // than `items`, and the join would fail with "Can't zip RDDs". Of the suites that run this,
    // only the V2 filter one prunes the shared `Scan` on this predicate.
    withDppSubqueryTables(rowsPerKey = 1) {
      checkStoragePartitionedJoin(
        s"SELECT i.id, p.price FROM testcat.ns.$items i JOIN testcat.ns.$purchases p " +
          s"ON i.id = p.item_id WHERE i.id = " +
          s"(SELECT max(item_id) FROM testcat.ns.$purchases WHERE price > 4.0)",
        Seq(Row(7L, 7.0f)))
    }
  }

  test("SPARK-60752: a nested DPP filter on a DPP subquery's build side does not change the " +
    "layout of the scan it shares with the join") {
    // As above, with a DPP filter from a broadcast dimension as the build side's own runtime
    // filter, on which every scan that filters itself in place prunes the shared `Scan`. Two rows
    // per key give `purchases` two splits per key, so a GroupPartitionsExec groups that side and
    // checks the layout of the copied scan. With `flag = 2` the build side's filter prunes every
    // split.
    val dim = "dim"
    withDppSubqueryTables(rowsPerKey = 2) {
      createTable(dim, Array(Column.create("k", LongType), Column.create("flag", IntegerType)),
        Array.empty)
      sql(s"INSERT INTO testcat.ns.$dim VALUES " +
        (1 to 7).map(i => s"($i, ${if (i >= 5) 1 else 0})").mkString(", "))
      Seq(1 -> (5 to 7), 2 -> Nil).foreach { case (flag, ids) =>
        checkStoragePartitionedJoin(
          s"SELECT i.id, p.price FROM testcat.ns.$items i JOIN " +
            s"(SELECT /*+ BROADCAST(d) */ p.item_id, p.price FROM testcat.ns.$purchases p " +
            s"JOIN testcat.ns.$dim d ON p.item_id = d.k WHERE d.flag = $flag) p " +
            "ON i.id = p.item_id",
          ids.flatMap(i => Seq.fill(2)(Row(i.toLong, i.toFloat))))
      }
    }
  }
}

@DataSourceV2Test
class KeyGroupedPartitioningSuite
  extends KeyGroupedPartitioningSuiteBase with ExplainSuiteHelper with SQLMetricsTestUtils {
  private val functions = Seq(
    UnboundYearsFunction,
    UnboundDaysFunction,
    UnboundBucketFunction,
    UnboundTruncateFunction)

  override def sparkConf: SparkConf = super.sparkConf
    .set(V2_BUCKETING_ENABLED, true)
    .set(SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_V2_BUCKETING_ENABLED.key, "true")
    .set(AUTO_BROADCASTJOIN_THRESHOLD, -1L)

  before {
    functions.foreach { f =>
      catalog.createFunction(Identifier.of(Array.empty, f.name()), f)
    }
  }

  after {
    catalog.clearTables()
    catalog.clearFunctions()
  }

  /** Two structs of one shape, named differently, which is legal to join across. */
  private val structA = new StructType().add("a", IntegerType)
  private val structB = new StructType().add("b", IntegerType)

  private val table: String = "tbl"

  private val columns: Array[Column] = Array(
    Column.create("id", IntegerType),
    Column.create("data", StringType),
    Column.create("ts", TimestampType))

  /** Every exchange of the executed plan, whose query stages hold the ones AQE created. */
  private def allExchanges(plan: SparkPlan): Seq[ShuffleExchangeExec] =
    collect(plan) { case shuffle: ShuffleExchangeExec => shuffle }

  /**
   * Whether every node of the plan answers its children's requirements. An adaptive plan is a
   * leaf over the plan it settled on, so it has to be judged through `finalPhysicalPlan`.
   */
  private def satisfiesRequirements(plan: SparkPlan): Boolean = plan match {
    case adaptive: AdaptiveSparkPlanExec =>
      ValidateRequirements.validate(adaptive.finalPhysicalPlan)
    case other => ValidateRequirements.validate(other)
  }

  /** An adapter in the executed plan, which hides the node below it. */
  private def unwrap(plan: SparkPlan): SparkPlan = plan match {
    case shell: WholeStageCodegenExec => unwrap(shell.child)
    case adapter: InputAdapter => unwrap(adapter.child)
    case columnar: ColumnarToRowExec => unwrap(columnar.child)
    case other => other
  }

  /**
   * The exchanges by kind: keyed, hash laid out by the planner or the rule, and hash repartitions
   * the user asked for.
   */
  private def exchangeKinds(plan: SparkPlan): (Int, Int, Int) = {
    val exchanges = allExchanges(plan)
    (
      exchanges.count(_.outputPartitioning.isInstanceOf[physical.KeyedPartitioning]),
      exchanges.count { exchange =>
        exchange.outputPartitioning.isInstanceOf[physical.HashPartitioning] &&
          exchange.shuffleOrigin == ENSURE_REQUIREMENTS
      },
      exchanges.count { exchange =>
        exchange.outputPartitioning.isInstanceOf[physical.HashPartitioning] &&
          exchange.shuffleOrigin != ENSURE_REQUIREMENTS
      })
  }

  /** The exchanges this rewrite moves: those directly over a union. */
  private def exchangesOverUnion(plan: SparkPlan): Seq[ShuffleExchangeExec] =
    collect(plan) {
      case shuffle: ShuffleExchangeExec
          if unwrap(shuffle.child).isInstanceOf[UnionExec] => shuffle
    }

  private def hasGroupedUnion(plan: SparkPlan): Boolean =
    collect(plan) {
      case group: GroupPartitionsExec
          if unwrap(group.child).isInstanceOf[UnionExec] => group
    }.nonEmpty

  /**
   * The configuration the keyed push-down and its replays need: V2 bucketing shuffles on,
   * coalescing off so a kept keyed scan survives, shuffled joins, the rule on, the keyed
   * permission (off by default) on, and the partial replay on.
   */
  private def withReplay(f: => Unit): Unit = withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
      SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2",
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key -> "true",
      SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_V2_BUCKETING_ENABLED.key -> "true",
      SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_PARTIAL_REPLAY_ENABLED.key -> "true",
      SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_KEEP_NON_COALESCIBLE_BRANCHES_ENABLED.key ->
        "true")(f)

  private val columns2: Array[Column] = Array(
      Column.create("store_id", IntegerType),
      Column.create("dept_id", IntegerType),
      Column.create("data", StringType))

  def withFunction[T](fns: UnboundFunction*)(f: => T): T = {
    val fnIds = catalog.listFunctions(Array.empty)
    val oldFns = fns.map { fn =>
      val id = Identifier.of(Array.empty, fn.name())
      val oldFn = Option.when(fnIds.contains(id)) {
        val fn = catalog.loadFunction(id)
        catalog.dropFunction(id)
        fn
      }
      catalog.createFunction(id, fn)
      (id, oldFn)
    }
    try f finally {
      oldFns.foreach { case (id, oldFn) =>
        catalog.dropFunction(id)
        oldFn.foreach(catalog.createFunction(id, _))
      }
    }
  }

  test("SPARK-61785: regroup V2 union domains instead of shuffling all rows") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key -> "true") {
      createTable("keyed_left", columns, Array(Expressions.identity("id")))
      createTable("keyed_right", columns, Array(Expressions.identity("id")))
      sql("INSERT INTO testcat.ns.keyed_left VALUES " +
        "(1, 'a', timestamp'2022-01-01'), (1, 'b', timestamp'2022-01-02'), " +
        "(2, 'c', timestamp'2022-01-03')")
      sql("INSERT INTO testcat.ns.keyed_right VALUES " +
        "(1, 'd', timestamp'2022-01-04'), (2, 'e', timestamp'2022-01-05')")
      val previous = spark.experimental.extraStrategies
      // Reach the rule with the exchange in place: the stock planner groups this all-keyed union
      // before the rule sees it, so no exchange is left to push down. An extension can introduce
      // such an exchange as well, which this strategy stands in for.
      spark.experimental.extraStrategies = Seq(new SparkStrategy {
        override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
          case union: org.apache.spark.sql.catalyst.plans.logical.Union =>
            val child = UnionExec(union.children.map(planLater))
            Seq(ShuffleExchangeExec(physical.HashPartitioning(Seq(union.output.head), 2),
              child, org.apache.spark.sql.execution.exchange.ENSURE_REQUIREMENTS))
          case _ => Nil
        }
      }) ++ previous
      try {
        Seq(false, true).foreach { enabled =>
          withSQLConf(SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_V2_BUCKETING_ENABLED.key ->
              enabled.toString) {
            val df = sql("SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn " +
              "FROM (SELECT id, data FROM testcat.ns.keyed_left UNION ALL " +
              "SELECT id, data FROM testcat.ns.keyed_right)")
            checkAnswer(df, Seq(Row(1, "a", 1), Row(1, "b", 2), Row(1, "d", 3),
              Row(2, "c", 1), Row(2, "e", 2)))
            val plan = df.queryExecution.executedPlan
            assert(satisfiesRequirements(plan))
            // The exchange only survives while the keyed permission is off.
            assert(allExchanges(plan).size === (if (enabled) { 0 } else { 1 }),
              s"unexpected shuffles:\n$plan")
            if (enabled) {
              assert(hasGroupedUnion(plan), s"expected a grouped union:\n$plan")
              assert(exchangesOverUnion(plan).isEmpty,
                s"the union's scans keep their layouts:\n$plan")
              val union = collect(plan) { case u: UnionExec => u }.head
              assert(union.children.forall(!_.exists(_.isInstanceOf[ShuffleExchangeExec])),
                s"the union's scans keep their layouts:\n$plan")
              assert(union.outputPartitioning.isInstanceOf[physical.KeyedPartitioning],
                s"expected a keyed layout:\n$plan")
            } else {
              assert(exchangesOverUnion(plan).size === 1,
                s"expected the union to be shuffled:\n$plan")
            }
          }
        }
      } finally {
        spark.experimental.extraStrategies = previous
      }
    }
  }

  test("SPARK-61785: lay a union's other children out on a V2 keyed domain") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key -> "true") {
      createTable("keyed_domain", columns, Array(Expressions.identity("id")))
      sql("INSERT INTO testcat.ns.keyed_domain VALUES " +
        "(1, 'a', timestamp'2022-01-01'), (2, 'c', timestamp'2022-01-03')")
      Seq(false, true).foreach { enabled =>
        withSQLConf(SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_V2_BUCKETING_ENABLED.key ->
            enabled.toString) {
          // A union over a keyed table and a scan with no layout of its own: the planner puts the
          // requirement exchange above the union, and the rule keeps the keyed leg and lays the
          // other one out on its domain. The value side has a key (3) the domain does not
          // declare, which the grouped union routes by hash and keeps whole.
          val df = sql("SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn " +
            "FROM (SELECT id, data FROM testcat.ns.keyed_domain UNION ALL " +
            "SELECT * FROM VALUES (1, 'b'), (3, 'f'), (3, 'g') AS v(id, data))")
          checkAnswer(df, Seq(Row(1, "a", 1), Row(1, "b", 2), Row(2, "c", 1), Row(3, "f", 1),
            Row(3, "g", 2)))
          val plan = df.queryExecution.executedPlan
          assert(satisfiesRequirements(plan))
          // The keyed scan keeps its partitions and the leg without a layout is laid out on its
          // domain, so the only shuffle is that leg's.
          assert(allExchanges(plan).size === 1, s"expected one shuffle:\n$plan")
          if (enabled) {
            assert(hasGroupedUnion(plan), s"expected a grouped union:\n$plan")
            val union = collect(plan) { case u: UnionExec => u }.head
            assert(union.children.head.exists(_.isInstanceOf[BatchScanExec]),
              s"expected the keyed scan to keep its layout:\n$plan")
            assert(collect(union.children(1)) {
              case shuffle: ShuffleExchangeExec => shuffle
            }.nonEmpty, s"expected the other leg to be laid out:\n$plan")
            assert(union.outputPartitioning.isInstanceOf[physical.KeyedPartitioning],
              s"expected a keyed layout:\n$plan")
          } else {
            assert(exchangesOverUnion(plan).size === 1,
              s"expected the union to be shuffled:\n$plan")
          }
        }
      }
    }
  }

  test("SPARK-61785: keep a leg whose layout the planner marked as hash-routed") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key -> "true",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_KEEP_JOIN_BRANCHES_ENABLED.key -> "true",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_KEEP_NON_COALESCIBLE_BRANCHES_ENABLED.key ->
          "true") {
      createTable("marked_left", columns, Array(Expressions.identity("id")))
      createTable("marked_right", columns, Array(Expressions.bucket(2, "id")))
      sql("INSERT INTO testcat.ns.marked_left VALUES " +
        "(1, 'a', timestamp'2022-01-01'), (2, 'c', timestamp'2022-01-02')")
      sql("INSERT INTO testcat.ns.marked_right VALUES " +
        "(1, 'b', timestamp'2022-01-03'), (2, 'd', timestamp'2022-01-04'), " +
        "(3, 'e', timestamp'2022-01-05')")
      // The planner lays the right side's bucket(2, id) layout out on the left side's
      // identity(id) domain {1, 2}, which marks the laid-out layout: rows of a key the domain
      // does not declare, such as key 3, were routed by hash. A right outer join reports its
      // right side, so the union's join leg carries the marker, and the rule keeps it beside an
      // unmarked scan on the same domain.
      val df = sql("SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn " +
        "FROM (SELECT id, data FROM testcat.ns.marked_left UNION ALL " +
        "SELECT b.id, b.data FROM testcat.ns.marked_left a " +
        "RIGHT OUTER JOIN testcat.ns.marked_right b ON a.id = b.id UNION ALL " +
        "SELECT * FROM VALUES (1, 'z') AS v(id, data))")
      checkAnswer(df, Seq(Row(1, "a", 1), Row(1, "b", 2), Row(1, "z", 3), Row(2, "c", 1),
        Row(2, "d", 2), Row(3, "e", 1)))
      val plan = df.queryExecution.executedPlan
      assert(satisfiesRequirements(plan))
      val union = collect(plan) { case u: UnionExec => u }.head
      assert(union.children.head.exists(_.isInstanceOf[BatchScanExec]),
        s"the scan keeps its layout:\n$plan")
      union.children(1).outputPartitioning match {
        case keyed: physical.KeyedPartitioning =>
          assert(keyed.mayContainUnknownPartitionKeys && keyed.unknownKeysRouted,
            s"expected a hash-routed marked leg:\n$plan")
        case other => fail(s"expected a keyed join leg, got $other:\n$plan")
      }
      assert(collect(union.children(1)) { case s: ShuffleExchangeExec => s }.size === 1,
        s"the leg keeps its layout, so only the join's own side shuffles:\n$plan")
      // The join's own alignment and the values leg take one shuffle each; the exchange the
      // planner put above the union is gone.
      assert(allExchanges(plan).size === 2, s"expected two shuffles:\n$plan")
      assert(exchangesOverUnion(plan).isEmpty, s"the target is pushed down:\n$plan")
      assert(hasGroupedUnion(plan), s"expected a grouped union:\n$plan")
    }
  }

  test("SPARK-61785: one pass keeps a keyed site beside a hash site") {
    withReplay {
      createTable("one_pass_keyed", columns, Array(Expressions.identity("id")))
      createTable("one_pass_plain", columns, Array.empty[Transform])
      sql("INSERT INTO testcat.ns.one_pass_keyed VALUES " +
        "(1, 'a', timestamp'2022-01-01'), (2, 'c', timestamp'2022-01-02')")
      sql("INSERT INTO testcat.ns.one_pass_plain VALUES " +
        "(1, 'b', timestamp'2022-01-03'), (2, 'd', timestamp'2022-01-04')")
      // Two independent sites: the first keeps its keyed scan, the second keeps a repartition
      // and lays its values leg out on that layout.
      val query =
        """SELECT id, data, rn FROM (
          |  SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (
          |    SELECT id, data FROM testcat.ns.one_pass_keyed
          |    UNION ALL SELECT * FROM VALUES (1, 'v') AS v(id, data))
          |  UNION ALL
          |  SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (
          |    SELECT /*+ REPARTITION(2, id) */ id, data FROM testcat.ns.one_pass_plain
          |    UNION ALL SELECT * FROM VALUES (2, 'w') AS w(id, data))
          |)""".stripMargin
      val expected = Seq(Row(1, "a", 1), Row(1, "v", 2), Row(2, "c", 1), Row(1, "b", 1),
        Row(2, "d", 1), Row(2, "w", 2))
      def check(plan: SparkPlan): Unit = {
        assert(satisfiesRequirements(plan), s"invalid plan:\n$plan")
        // The keyed site lays its values leg out; the hash site keeps its repartition and lays
        // the other leg out.
        assert(exchangeKinds(plan) === (1, 1, 1), s"unexpected shuffle kinds:\n$plan")
        assert(hasGroupedUnion(plan), s"expected a grouped keyed union:\n$plan")
        val unions = collect(plan) { case u: UnionExec => u }
        assert(unions.exists(_.outputPartitioning.isInstanceOf[physical.KeyedPartitioning]),
          s"expected a keyed union:\n$plan")
        assert(unions.exists(_.outputPartitioning.isInstanceOf[physical.HashPartitioning]),
          s"expected a hash union:\n$plan")
      }
      val df = sql(query)
      checkAnswer(df, expected)
      check(df.queryExecution.executedPlan)
    }
  }

  test("SPARK-61785: the replay keeps a keyed site beside a hash site") {
    withReplay {
      createTable("replay_a", columns, Array(Expressions.identity("id")))
      createTable("replay_pa", columns, Array.empty[Transform])
      createTable("replay_b", columns, Array(Expressions.identity("id")))
      createTable("replay_pc", columns, Array.empty[Transform])
      sql("INSERT INTO testcat.ns.replay_a VALUES " +
        "(1, 'a', timestamp'2022-01-01'), (2, 'c', timestamp'2022-01-02')")
      sql("INSERT INTO testcat.ns.replay_pa VALUES (1, 'p', timestamp'2022-01-03')")
      sql("INSERT INTO testcat.ns.replay_b VALUES " +
        "(2, 'b', timestamp'2022-01-04'), (3, 'e', timestamp'2022-01-05')")
      sql("INSERT INTO testcat.ns.replay_pc VALUES (1, 'q', timestamp'2022-01-06')")
      // The first site's keyed target cannot pair with its join partner, so the whole plan
      // rejects the first pass. The replay keeps the other two sites: one keyed, one hash.
      val df = sql(
        """SELECT id, data, rn FROM (
          |  SELECT /*+ MERGE(u, p) */ u.id, u.data, u.rn FROM (
          |    SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (
          |      SELECT id, data FROM testcat.ns.replay_a
          |      UNION ALL SELECT * FROM VALUES (1, 'x') AS v(id, data))) u
          |  JOIN (SELECT /*+ REPARTITION(2, id) */ id, data FROM testcat.ns.replay_pa) p
          |    ON u.id = p.id
          |  UNION ALL
          |  SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (
          |    SELECT id, data FROM testcat.ns.replay_b
          |    UNION ALL SELECT * FROM VALUES (2, 'y') AS w(id, data))
          |  UNION ALL
          |  SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (
          |    SELECT /*+ REPARTITION(2, id) */ id, data FROM testcat.ns.replay_pc
          |    UNION ALL SELECT * FROM VALUES (1, 'z') AS q(id, data))
          |)""".stripMargin)
      checkAnswer(df, Seq(Row(1, "a", 1), Row(1, "x", 2), Row(2, "b", 1), Row(2, "y", 2),
        Row(3, "e", 1), Row(1, "q", 1), Row(1, "z", 2)))
      val plan = df.queryExecution.executedPlan
      assert(satisfiesRequirements(plan), s"invalid plan:\n$plan")
      // The rejected site keeps the exchange it came with; the other two keep their layouts.
      assert(exchangesOverUnion(plan).size === 1, s"expected the rejected site's exchange:\n$plan")
      assert(exchangeKinds(plan) === (1, 2, 2), s"unexpected shuffle kinds:\n$plan")
      assert(hasGroupedUnion(plan), s"expected the kept keyed site:\n$plan")
      val unions = collect(plan) { case u: UnionExec => u }
      assert(unions.exists(_.outputPartitioning.isInstanceOf[physical.HashPartitioning]),
        s"expected the kept hash site:\n$plan")
    }
  }

  test("SPARK-61785: the hash-only pass falls a site back to the layout it removes") {
    withReplay {
      createTable("fallback_a", columns, Array(Expressions.identity("id")))
      createTable("fallback_pa", columns, Array.empty[Transform])
      createTable("fallback_b", columns, Array(Expressions.identity("id")))
      sql("INSERT INTO testcat.ns.fallback_a VALUES " +
        "(1, 'a1', timestamp'2022-01-01'), (1, 'a2', timestamp'2022-01-02'), " +
        "(2, 'c1', timestamp'2022-01-03'), (2, 'c2', timestamp'2022-01-04')")
      sql("INSERT INTO testcat.ns.fallback_pa VALUES (1, 'p', timestamp'2022-01-05')")
      sql("INSERT INTO testcat.ns.fallback_b VALUES " +
        "(2, 'b', timestamp'2022-01-06'), (3, 'e', timestamp'2022-01-07')")
      // The first site's keyed target outranks its repartition leg but cannot pair with the join
      // partner, so the hash-only pass takes the layout of the exchange that site removes, which
      // the repartition leg reports. The replay then keeps the other site's keyed target.
      val df = sql(
        """SELECT id, data, rn FROM (
          |  SELECT /*+ MERGE(u, p) */ u.id, u.data, u.rn FROM (
          |    SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (
          |      SELECT id, data FROM testcat.ns.fallback_a
          |      UNION ALL SELECT /*+ REPARTITION(2, id) */ id, data FROM testcat.ns.fallback_pa
          |      UNION ALL SELECT * FROM VALUES (1, 'x') AS v(id, data))) u
          |  JOIN (SELECT /*+ REPARTITION(2, id) */ id, data FROM testcat.ns.fallback_pa) p
          |    ON u.id = p.id
          |  UNION ALL
          |  SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (
          |    SELECT id, data FROM testcat.ns.fallback_b
          |    UNION ALL SELECT * FROM VALUES (2, 'y') AS w(id, data))
          |)""".stripMargin)
      checkAnswer(df, Seq(Row(1, "a1", 1), Row(1, "a2", 2), Row(1, "p", 3), Row(1, "x", 4),
        Row(2, "b", 1), Row(2, "y", 2), Row(3, "e", 1)))
      val plan = df.queryExecution.executedPlan
      assert(satisfiesRequirements(plan), s"invalid plan:\n$plan")
      // Both sites are pushed down: neither keeps an exchange above its union.
      assert(exchangesOverUnion(plan).isEmpty, s"expected both sites pushed:\n$plan")
      assert(exchangeKinds(plan) === (1, 2, 2), s"unexpected shuffle kinds:\n$plan")
      assert(hasGroupedUnion(plan), s"expected the keyed site:\n$plan")
      val unions = collect(plan) { case u: UnionExec => u }
      assert(unions.exists(_.outputPartitioning.isInstanceOf[physical.HashPartitioning]),
        s"expected the site on the layout it removes:\n$plan")
    }
  }

  test("SPARK-61785: the replay leaves the rejected site alone") {
    withReplay {
      createTable("partial_a", columns, Array(Expressions.identity("id")))
      createTable("partial_pa", columns, Array.empty[Transform])
      createTable("partial_b", columns, Array(Expressions.identity("id")))
      sql("INSERT INTO testcat.ns.partial_a VALUES " +
        "(1, 'a', timestamp'2022-01-01'), (2, 'c', timestamp'2022-01-02')")
      sql("INSERT INTO testcat.ns.partial_pa VALUES (1, 'p', timestamp'2022-01-03')")
      sql("INSERT INTO testcat.ns.partial_b VALUES " +
        "(2, 'b', timestamp'2022-01-04'), (3, 'e', timestamp'2022-01-05')")
      // The first site's keyed target cannot pair with its join partner and has no other target,
      // so the replay leaves it as it came; the second site keeps its keyed target.
      val df = sql(
        """SELECT id, data, rn FROM (
          |  SELECT /*+ MERGE(u, p) */ u.id, u.data, u.rn FROM (
          |    SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (
          |      SELECT id, data FROM testcat.ns.partial_a
          |      UNION ALL SELECT * FROM VALUES (1, 'x') AS v(id, data))) u
          |  JOIN (SELECT /*+ REPARTITION(2, id) */ id, data FROM testcat.ns.partial_pa) p
          |    ON u.id = p.id
          |  UNION ALL
          |  SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (
          |    SELECT id, data FROM testcat.ns.partial_b
          |    UNION ALL SELECT * FROM VALUES (2, 'y') AS w(id, data))
          |)""".stripMargin)
      checkAnswer(df, Seq(Row(1, "a", 1), Row(1, "x", 2), Row(2, "b", 1), Row(2, "y", 2),
        Row(3, "e", 1)))
      val plan = df.queryExecution.executedPlan
      assert(satisfiesRequirements(plan), s"invalid plan:\n$plan")
      // Only the rejected site keeps an exchange above its union; the other site is pushed down.
      assert(exchangesOverUnion(plan).size === 1, s"expected one rejected site:\n$plan")
      assert(exchangeKinds(plan) === (1, 1, 1), s"unexpected shuffle kinds:\n$plan")
      assert(hasGroupedUnion(plan), s"expected the kept site:\n$plan")
    }
  }

  test("SPARK-61785: the replay keeps the keyed domain the planner pairs the union on") {
    withSQLConf(
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_MAX_TARGET_PARTITION_NUM_FACTOR.key -> "2.0",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_JOIN_INPUTS_ENABLED.key -> "true") {
      withReplay {
        createTable("e2e_d1k", columns, Array(Expressions.identity("id")))
        createTable("e2e_dpk", columns, Array(Expressions.identity("id")))
        createTable("e2e_probe", columns, Array(Expressions.identity("id")))
        createTable("e2e_wa", columns, Array(Expressions.identity("id")))
        createTable("e2e_wb", columns, Array(Expressions.identity("id")))
        createTable("e2e_plain", columns, Array.empty[Transform])
        sql("INSERT INTO testcat.ns.e2e_d1k VALUES " +
          "(1, 'a', timestamp'2022-01-01'), (2, 'b', timestamp'2022-01-02'), " +
          "(3, 'c', timestamp'2022-01-03')")
        sql("INSERT INTO testcat.ns.e2e_dpk VALUES " +
          "(1, 'd', timestamp'2022-01-04'), (2, 'e', timestamp'2022-01-05')")
        sql("INSERT INTO testcat.ns.e2e_probe VALUES " +
          "(1, 'p', timestamp'2022-01-06'), (2, 'q', timestamp'2022-01-07')")
        sql("INSERT INTO testcat.ns.e2e_wa VALUES " +
          "(1, 'w', timestamp'2022-01-08'), (2, 'u', timestamp'2022-01-09')")
        sql("INSERT INTO testcat.ns.e2e_wb VALUES (2, 'm', timestamp'2022-01-10')")
        sql("INSERT INTO testcat.ns.e2e_plain VALUES (1, 'r', timestamp'2022-01-11')")
        val query = """SELECT id, ud, pd FROM (
          |  SELECT /*+ MERGE(u, p) */ u.id, u.data AS ud, p.data AS pd FROM (
          |    SELECT id, data FROM testcat.ns.e2e_d1k
          |    UNION ALL SELECT id, data FROM testcat.ns.e2e_dpk
          |    UNION ALL SELECT * FROM VALUES (1, 'x') AS v(id, data)) u
          |  JOIN testcat.ns.e2e_probe p ON u.id = p.id
          |  UNION ALL
          |  SELECT /*+ MERGE(u, p) */ u.id, u.data AS ud, cast(u.rn AS string) AS pd FROM (
          |    SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (
          |      SELECT id, data FROM testcat.ns.e2e_wa
          |      UNION ALL SELECT /*+ REPARTITION(2, id) */ id, data FROM testcat.ns.e2e_plain
          |      UNION ALL SELECT * FROM VALUES (1, 'y') AS v1(id, data))) u
          |  JOIN (SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (
          |      SELECT id, data FROM testcat.ns.e2e_wb
          |      UNION ALL SELECT /*+ REPARTITION(2, id) */ id, data FROM testcat.ns.e2e_plain
          |      UNION ALL SELECT * FROM VALUES (2, 'z') AS v2(id, data))) p
          |    ON u.id = p.id
          |) x""".stripMargin
        val expected = Seq(Row(1, "a", "p"), Row(1, "d", "p"), Row(1, "x", "p"),
          Row(2, "b", "q"), Row(2, "e", "q"),
          Row(1, "r", "1"), Row(1, "w", "2"), Row(1, "y", "3"),
          Row(2, "u", "1"), Row(2, "u", "1"))
        def check(df: DataFrame): Unit = {
          checkAnswer(df, expected)
          val plan = df.queryExecution.executedPlan
          assert(satisfiesRequirements(plan))
          assert(exchangesOverUnion(plan).isEmpty, s"both sites are pushed down:\n$plan")
          val grouped = collect(plan) { case group: GroupPartitionsExec => group }
          assert(grouped.length === 1, s"expected one keyed site:\n$plan")
          grouped.head.outputPartitioning match {
            case keyed: physical.KeyedPartitioning =>
              assert(keyed.partitionKeys.map(_.row.getInt(0)) === Seq(1, 2),
                s"the site should keep the domain the planner pairs on:\n$plan")
            case other => fail(s"expected a keyed layout, got $other:\n$plan")
          }
          val union = grouped.head.child.asInstanceOf[UnionExec]
          assert(collect(union.children.head) {
            case exchange: ShuffleExchangeExec => exchange
            case stage: ShuffleQueryStageExec => stage
          }.nonEmpty, s"the bigger domain's leg should be laid out:\n$plan")
          assert(collect(union.children(1)) { case scan: BatchScanExec => scan }.nonEmpty,
            s"the paired domain's leg should be kept:\n$plan")
        }
        check(sql(query))
        // With the replay off the keyed exchange the planner added is left in place.
        withSQLConf(
            SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_PARTIAL_REPLAY_ENABLED.key -> "false") {
          val hashOnly = sql(query)
          checkAnswer(hashOnly, expected)
          val plan = hashOnly.queryExecution.executedPlan
          assert(satisfiesRequirements(plan))
          assert(exchangesOverUnion(plan).size === 1,
            s"only the keyed exchange remains:\n$plan")
        }
      }
    }
  }

  test("SPARK-61785: two keyed sites that cannot pair keep the layouts they remove") {
    withSQLConf(
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_MAX_TARGET_PARTITION_NUM_FACTOR.key -> "2.0") {
      withReplay {
        createTable("retry_a", columns, Array(Expressions.identity("id")))
        createTable("retry_b", columns, Array(Expressions.identity("id")))
        createTable("retry_plain", columns, Array.empty[Transform])
        sql("INSERT INTO testcat.ns.retry_a VALUES " +
          "(1, 'a1', timestamp'2022-01-01'), (1, 'a2', timestamp'2022-01-02'), " +
          "(2, 'c1', timestamp'2022-01-03'), (2, 'c2', timestamp'2022-01-04')")
        sql("INSERT INTO testcat.ns.retry_b VALUES " +
          "(1, 'b1', timestamp'2022-01-05'), (2, 'd1', timestamp'2022-01-06'), " +
          "(3, 'e1', timestamp'2022-01-07')")
        sql("INSERT INTO testcat.ns.retry_plain VALUES (1, 'p1', timestamp'2022-01-08')")
        // Both sides of the join are sites, with keyed targets of 2 and 3 partitions: neither
        // target pairs with the other side, so the whole plan rejects the first pass. The
        // repartition legs report the layout of the exchange each site removes, so the hash-only
        // pass pushes both unions down on it.
        val query = """SELECT l.id, l.rn, r.rn FROM (
          |  SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (
          |    SELECT id, data FROM testcat.ns.retry_a
          |    UNION ALL SELECT /*+ REPARTITION(2, id) */ id, data FROM testcat.ns.retry_plain
          |    UNION ALL SELECT * FROM VALUES (1, 'x') AS v(id, data))) l
          |  JOIN (SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (
          |    SELECT id, data FROM testcat.ns.retry_b
          |    UNION ALL SELECT /*+ REPARTITION(2, id) */ id, data FROM testcat.ns.retry_plain
          |    UNION ALL SELECT * FROM VALUES (2, 'y') AS w(id, data))) r
          |    ON l.id = r.id""".stripMargin
        val expected = Seq(
          Row(1, 1, 1), Row(1, 1, 2), Row(1, 2, 1), Row(1, 2, 2),
          Row(1, 3, 1), Row(1, 3, 2), Row(1, 4, 1), Row(1, 4, 2),
          Row(2, 1, 1), Row(2, 1, 2), Row(2, 2, 1), Row(2, 2, 2))
        def check(plan: SparkPlan): Unit = {
          assert(satisfiesRequirements(plan))
          assert(!hasGroupedUnion(plan), s"no keyed target survives:\n$plan")
          assert(exchangesOverUnion(plan).isEmpty, s"both sites are pushed down:\n$plan")
          val unions = collect(plan) { case union: UnionExec => union }
          assert(unions.length === 2)
          assert(unions.forall(union =>
            union.outputPartitioning.isInstanceOf[physical.HashPartitioning] &&
              union.outputPartitioning.numPartitions === 2),
            s"both unions take the layout they remove:\n$plan")
          assert(exchangeKinds(plan) === (0, 4, 1), s"unexpected shuffle kinds:\n$plan")
        }
        val df = sql(query)
        checkAnswer(df, expected)
        check(df.queryExecution.executedPlan)
      }
    }
  }

  test("SPARK-61785: paired sites keep the hash target they share") {
    withSQLConf(
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_MAX_TARGET_PARTITION_NUM_FACTOR.key -> "2.0") {
      withReplay {
        createTable("pair_a", columns, Array(Expressions.identity("id")))
        createTable("pair_plain", columns, Array.empty[Transform])
        sql("INSERT INTO testcat.ns.pair_a VALUES " +
          "(1, 'a', timestamp'2022-01-01'), (2, 'b', timestamp'2022-01-02'), " +
          "(3, 'c', timestamp'2022-01-03')")
        sql("INSERT INTO testcat.ns.pair_plain VALUES (1, 'p', timestamp'2022-01-04')")
        // Both windows sit on a hash(id, 2) exchange and the join pairs them. The left union
        // ranks its keyed table first beside a repartition leg that offers hash(id, 3); the right
        // union offers hash(id, 3) only. The keyed target cannot pair with the right window, and
        // neither window pairs with the other's exchange on its own, so the whole plan rejects
        // the proposal; the hash target the two unions share keeps both sites.
        val query = """SELECT u.id, u.data, u.rn, p.rn AS prn FROM (
          |  SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (
          |    SELECT id, data FROM testcat.ns.pair_a
          |    UNION ALL SELECT /*+ REPARTITION(3, id) */ id, data FROM testcat.ns.pair_plain
          |    UNION ALL SELECT * FROM VALUES (1, 'x') AS v(id, data))) u
          |  JOIN (SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (
          |    SELECT /*+ REPARTITION(3, id) */ id, data FROM testcat.ns.pair_plain
          |    UNION ALL SELECT * FROM VALUES (2, 'y') AS w(id, data))) p
          |    ON u.id = p.id""".stripMargin
        val expected = Seq(Row(1, "a", 1, 1), Row(1, "p", 2, 1), Row(1, "x", 3, 1),
          Row(2, "b", 1, 1))
        def check(plan: SparkPlan): Unit = {
          assert(satisfiesRequirements(plan))
          assert(!hasGroupedUnion(plan), s"no keyed target survives:\n$plan")
          assert(exchangesOverUnion(plan).isEmpty, s"both sites are pushed down:\n$plan")
          val unions = collect(plan) { case union: UnionExec => union }
          assert(unions.length === 2)
          assert(unions.forall(union =>
            union.outputPartitioning.isInstanceOf[physical.HashPartitioning] &&
              union.outputPartitioning.numPartitions === 3),
            s"both unions take the target they share:\n$plan")
        }
        val df = sql(query)
        checkAnswer(df, expected)
        check(df.queryExecution.executedPlan)
      }
    }
  }

  test("SPARK-61785: two join inputs keep the hash target they share") {
    withSQLConf(
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_MAX_TARGET_PARTITION_NUM_FACTOR.key -> "2.0",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_JOIN_INPUTS_ENABLED.key -> "true") {
      withReplay {
        createTable("inputs_a", columns, Array(Expressions.identity("id")))
        createTable("inputs_plain", columns, Array.empty[Transform])
        sql("INSERT INTO testcat.ns.inputs_a VALUES " +
          "(1, 'a', timestamp'2022-01-01'), (2, 'b', timestamp'2022-01-02'), " +
          "(3, 'c', timestamp'2022-01-03')")
        sql("INSERT INTO testcat.ns.inputs_plain VALUES (1, 'p', timestamp'2022-01-04')")
        // The join's joint attempt takes the left input's keyed target, which the right input
        // cannot pair with; the attempt's hash-only retry then puts both inputs on the target
        // they share, so the plan is accepted without a fallback.
        val query = """SELECT /*+ MERGE(u, p) */ u.id, u.data, p.data FROM (
          |  SELECT id, data FROM testcat.ns.inputs_a
          |  UNION ALL SELECT /*+ REPARTITION(3, id) */ id, data FROM testcat.ns.inputs_plain
          |  UNION ALL SELECT * FROM VALUES (1, 'x') AS v(id, data)) u
          |  JOIN (SELECT /*+ REPARTITION(3, id) */ id, data FROM testcat.ns.inputs_plain
          |    UNION ALL SELECT * FROM VALUES (2, 'y') AS w(id, data)) p
          |    ON u.id = p.id""".stripMargin
        val expected = Seq(Row(1, "a", "p"), Row(1, "p", "p"), Row(1, "x", "p"),
          Row(2, "b", "y"))
        def check(df: DataFrame): Unit = {
          checkAnswer(df, expected)
          val plan = df.queryExecution.executedPlan
          assert(satisfiesRequirements(plan))
          assert(!hasGroupedUnion(plan), s"no keyed target survives:\n$plan")
          assert(exchangesOverUnion(plan).isEmpty, s"both inputs are pushed down:\n$plan")
          val unions = collect(plan) { case union: UnionExec => union }
          assert(unions.length === 2)
          assert(unions.forall(union =>
            union.outputPartitioning.isInstanceOf[physical.HashPartitioning] &&
              union.outputPartitioning.numPartitions === 3),
            s"both inputs take the target they share:\n$plan")
        }
        check(sql(query))
      }
    }
  }

  test("SPARK-61785: a failed joint attempt keeps the base push-down") {
    withSQLConf(
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_MAX_TARGET_PARTITION_NUM_FACTOR.key -> "2.0",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_JOIN_INPUTS_ENABLED.key -> "true") {
      withReplay {
        createTable("resid_a", columns, Array(Expressions.identity("id")))
        createTable("resid_b", columns, Array(Expressions.identity("id")))
        createTable("resid_plain", columns, Array.empty[Transform])
        sql("INSERT INTO testcat.ns.resid_a VALUES " +
          "(1, 'a', timestamp'2022-01-01'), (2, 'b', timestamp'2022-01-02'), " +
          "(3, 'c', timestamp'2022-01-03')")
        sql("INSERT INTO testcat.ns.resid_b VALUES " +
          "(4, 'd', timestamp'2022-01-04'), (5, 'e', timestamp'2022-01-05')")
        sql("INSERT INTO testcat.ns.resid_plain VALUES (1, 'p', timestamp'2022-01-06')")
        // The join's joint attempt takes the left input's keyed target, which the right input
        // cannot pair with. The joint attempt is retried with keyed targets off before the
        // inputs are fixed one by one, so both inputs keep the target they share, beside the
        // unrelated keyed site.
        val query = """SELECT id, ud, pd FROM (
          |  SELECT /*+ MERGE(u, p) */ u.id, u.data AS ud, p.data AS pd FROM (
          |    SELECT id, data FROM testcat.ns.resid_a
          |    UNION ALL SELECT /*+ REPARTITION(3, id) */ id, data FROM testcat.ns.resid_plain
          |    UNION ALL SELECT * FROM VALUES (1, 'x') AS v(id, data)) u
          |  JOIN (SELECT /*+ REPARTITION(3, id) */ id, data FROM testcat.ns.resid_plain
          |    UNION ALL SELECT * FROM VALUES (2, 'y') AS w(id, data)) p
          |    ON u.id = p.id
          |  UNION ALL
          |  SELECT id, data AS ud, cast(rn AS string) AS pd FROM (
          |    SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (
          |      SELECT id, data FROM testcat.ns.resid_b
          |      UNION ALL SELECT * FROM VALUES (4, 'z') AS q(id, data)) s) t)""".stripMargin
        val expected = Seq(Row(1, "a", "p"), Row(1, "p", "p"), Row(1, "x", "p"),
          Row(2, "b", "y"), Row(4, "d", "1"), Row(4, "z", "2"), Row(5, "e", "1"))
        val df = sql(query)
        checkAnswer(df, expected)
        val plan = df.queryExecution.executedPlan
        assert(satisfiesRequirements(plan))
        assert(hasGroupedUnion(plan), s"the unrelated site keeps its keyed layout:\n$plan")
        assert(exchangesOverUnion(plan).isEmpty, s"the join inputs are pushed down:\n$plan")
        // With keyed targets off the join's joint attempt picks the shared hash target, and the
        // unrelated site keeps its own exchange.
        withSQLConf(
            SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_V2_BUCKETING_ENABLED.key -> "false") {
          val hashOnly = sql(query)
          checkAnswer(hashOnly, expected)
          val hashPlan = hashOnly.queryExecution.executedPlan
          assert(satisfiesRequirements(hashPlan))
          assert(!hasGroupedUnion(hashPlan), s"no keyed target survives:\n$hashPlan")
          assert(exchangesOverUnion(hashPlan).size === 1,
            s"only the unrelated site keeps its exchange:\n$hashPlan")
        }
      }
    }
  }

  test("SPARK-61785: a child whose keys are a subset of the domain keeps its layout") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "3",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key -> "true",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_V2_BUCKETING_ENABLED.key -> "true") {
      createTable("keyed_small", columns, Array(Expressions.identity("id")))
      createTable("keyed_big", columns, Array(Expressions.identity("id")))
      sql("INSERT INTO testcat.ns.keyed_small VALUES " +
        "(1, 'a', timestamp'2022-01-01'), (2, 'c', timestamp'2022-01-02')")
      sql("INSERT INTO testcat.ns.keyed_big VALUES " +
        "(1, 'b', timestamp'2022-01-03'), (2, 'd', timestamp'2022-01-04'), " +
        "(3, 'e', timestamp'2022-01-05')")
      // The domain is {1, 2, 3}, declared by keyed_big; keyed_small holds keys {1, 2}, a subset of
      // it, so that leg keeps its layout and only the leg without one is laid out.
      val df = sql("SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (" +
        "SELECT id, data FROM testcat.ns.keyed_small UNION ALL " +
        "SELECT id, data FROM testcat.ns.keyed_big UNION ALL " +
        "SELECT * FROM VALUES (1, 'v') AS v(id, data))")
      checkAnswer(df, Seq(Row(1, "a", 1), Row(1, "b", 2), Row(1, "v", 3), Row(2, "c", 1),
        Row(2, "d", 2), Row(3, "e", 1)))
      val plan = df.queryExecution.executedPlan
      assert(satisfiesRequirements(plan))
      assert(allExchanges(plan).size === 1, s"expected one shuffle:\n$plan")
      assert(hasGroupedUnion(plan), s"expected a grouped union:\n$plan")
      val union = collect(plan) { case union: UnionExec => union }.head
      assert(union.children.take(2).forall(_.exists(_.isInstanceOf[BatchScanExec])),
        s"both keyed legs keep their layouts:\n$plan")
      assert(collect(union.children(2)) {
        case shuffle: ShuffleExchangeExec => shuffle
      }.nonEmpty, s"the leg without a layout is laid out:\n$plan")
    }
  }

  test("SPARK-61785: regroup an out-of-order subset leg beside a bigger keyed domain") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "3",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key -> "true") {
      Seq(1, 2, 3).foreach { id =>
        createTable(s"ordered_$id", columns, Array(Expressions.identity("id")))
        sql(s"INSERT INTO testcat.ns.ordered_$id VALUES " +
          s"($id, 'v$id', timestamp'2022-01-0$id')")
      }
      // Each leg is an aggregate over an inner union, so `CombineUnions` cannot flatten it and
      // each leg reports its children's order: [1, 2, 3] for the first, the only domain whose
      // partition count fits the bounds, and [2, 1] for the second, a subset in another order.
      val df = sql(
        """SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (
          |  SELECT id, max(data) AS data FROM (
          |    SELECT id, data FROM testcat.ns.ordered_1
          |    UNION ALL SELECT id, data FROM testcat.ns.ordered_2
          |    UNION ALL SELECT id, data FROM testcat.ns.ordered_3) GROUP BY id
          |  UNION ALL
          |  SELECT id, max(data) AS data FROM (
          |    SELECT id, data FROM testcat.ns.ordered_2
          |    UNION ALL SELECT id, data FROM testcat.ns.ordered_1) GROUP BY id
          |  UNION ALL SELECT * FROM VALUES (1, 'v0') AS v(id, data))""".stripMargin)
      checkAnswer(df, Seq(Row(1, "v0", 1), Row(1, "v1", 2), Row(1, "v1", 3), Row(2, "v2", 1),
        Row(2, "v2", 2), Row(3, "v3", 1)))
      val plan = df.queryExecution.executedPlan
      assert(satisfiesRequirements(plan))
      assert(allExchanges(plan).size === 1, s"only the leg without a layout shuffles:\n$plan")
      assert(hasGroupedUnion(plan), s"expected a grouped union:\n$plan")
      // The first leg's inner union has three children too, so the outer union is the one the
      // grouping above the site reads.
      val union = collect(plan) { case group: GroupPartitionsExec => group }
        .flatMap { group =>
          unwrap(group.child) match {
            case u: UnionExec => Some(u)
            case _ => None
          }
        }.head
      assert(collect(union.children(1)) { case s: ShuffleExchangeExec => s }.isEmpty,
        s"the out-of-order subset leg keeps its layout:\n$plan")
      union.children(1).outputPartitioning match {
        case keyed: physical.KeyedPartitioning =>
          assert(keyed.partitionKeys.map(_.row.getInt(0)) === Seq(2, 1),
            s"expected the leg's own order [2, 1]:\n$plan")
        case other => fail(s"expected a kept keyed leg, got $other:\n$plan")
      }
    }
  }

  test("SPARK-61785: a keyed union side pairs with a keyed table") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key -> "true",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_JOIN_INPUTS_ENABLED.key -> "true") {
      createTable("keyed_union", columns, Array(Expressions.identity("id")))
      createTable("keyed_probe", columns, Array(Expressions.identity("id")))
      sql("INSERT INTO testcat.ns.keyed_union VALUES " +
        "(1, 'a', timestamp'2022-01-01'), (2, 'c', timestamp'2022-01-03')")
      sql("INSERT INTO testcat.ns.keyed_probe VALUES " +
        "(1, 'x', timestamp'2022-01-06'), (2, 'y', timestamp'2022-01-07')")
      Seq(false, true).foreach { enabled =>
        withSQLConf(SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_V2_BUCKETING_ENABLED.key ->
            enabled.toString) {
          // The planner lines the union up on the probe's keyed domain by shuffling the union,
          // and the rule keeps the union's keyed leg instead, laying only the leg without a
          // layout. The pair then holds with the probe as it stands.
          val df = sql(
            """SELECT /*+ MERGE(u, p) */ u.id, u.data, p.data
              |FROM (SELECT id, data FROM testcat.ns.keyed_union UNION ALL
              |      SELECT * FROM VALUES (1, 'b'), (3, 'f') AS v(id, data)) u
              |JOIN testcat.ns.keyed_probe p ON u.id = p.id""".stripMargin)
          checkAnswer(df, Seq(Row(1, "a", "x"), Row(1, "b", "x"), Row(2, "c", "y")))
          val plan = df.queryExecution.executedPlan
          assert(satisfiesRequirements(plan))
          assert(allExchanges(plan).size === 1, s"expected one shuffle:\n$plan")
          if (enabled) {
            assert(hasGroupedUnion(plan), s"expected a grouped union:\n$plan")
            val union = collect(plan) { case u: UnionExec => u }.head
            assert(union.children.head.exists(_.isInstanceOf[BatchScanExec]),
              s"expected the keyed leg to keep its layout:\n$plan")
            assert(collect(union.children(1)) {
              case shuffle: ShuffleExchangeExec => shuffle
            }.nonEmpty, s"expected the leg without a layout to be shuffled:\n$plan")
          } else {
            assert(exchangesOverUnion(plan).size === 1,
              s"expected the union to be shuffled:\n$plan")
          }
        }
      }
    }
  }

  test("SPARK-61785: an unsorted keyed side is not paired with") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key -> "true",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_V2_BUCKETING_ENABLED.key -> "true",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_JOIN_INPUTS_ENABLED.key -> "true") {
      createTable("keyed_union", columns, Array(Expressions.identity("id")))
      createTable("keyed_two", columns, Array(Expressions.identity("id")))
      createTable("keyed_one", columns, Array(Expressions.identity("id")))
      sql("INSERT INTO testcat.ns.keyed_union VALUES " +
        "(1, 'a', timestamp'2022-01-01'), (2, 'c', timestamp'2022-01-03')")
      sql("INSERT INTO testcat.ns.keyed_two VALUES (2, 'y', timestamp'2022-01-07')")
      sql("INSERT INTO testcat.ns.keyed_one VALUES (1, 'x', timestamp'2022-01-06')")
      // The inner union reports its grouped domain in child order, [2, 1], and the planner
      // shuffles the outer union onto it. Keeping the outer union's keyed leg would group it on
      // the sorted [1, 2], which cannot pair with [2, 1], so the rewrite declines and the union
      // keeps the exchange it was given.
      val df = sql(
        """SELECT /*+ MERGE(u, p) */ u.id, u.data, p.data
          |FROM (SELECT id, data FROM testcat.ns.keyed_union UNION ALL
          |      SELECT * FROM VALUES (1, 'b') AS v(id, data)) u
          |JOIN (SELECT id, data FROM testcat.ns.keyed_two UNION ALL
          |      SELECT id, data FROM testcat.ns.keyed_one) p ON u.id = p.id""".stripMargin)
      checkAnswer(df, Seq(Row(1, "a", "x"), Row(1, "b", "x"), Row(2, "c", "y")))
      val plan = df.queryExecution.executedPlan
      assert(satisfiesRequirements(plan))
      assert(allExchanges(plan).size === 1, s"expected one shuffle:\n$plan")
      assert(!hasGroupedUnion(plan), s"the keyed target must not pair:\n$plan")
      assert(exchangesOverUnion(plan).size === 1,
        s"expected one exchange over a union:\n$plan")
      exchangesOverUnion(plan).head.outputPartitioning match {
        case keyed: physical.KeyedPartitioning =>
          assert(keyed.partitionKeys.map(_.row.getInt(0)) === Seq(2, 1),
            s"expected the sibling's unsorted order:\n$plan")
        case other =>
          fail(s"expected a keyed exchange over the union, got $other:\n$plan")
      }
    }
  }

  test("SPARK-61785: a keyed target that breaks an upper join takes the layout it removes") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key -> "true",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_V2_BUCKETING_ENABLED.key -> "true") {
      createTable("keyed_union", columns, Array(Expressions.identity("id")))
      createTable("plain_hash", columns, Array.empty[Transform])
      createTable("plain_probe", columns, Array.empty[Transform])
      sql("INSERT INTO testcat.ns.keyed_union VALUES " +
        "(1, 'a', timestamp'2022-01-01'), (1, 'b', timestamp'2022-01-02'), " +
        "(2, 'c', timestamp'2022-01-03'), (2, 'd', timestamp'2022-01-04')")
      sql("INSERT INTO testcat.ns.plain_hash VALUES (3, 'x', timestamp'2022-01-05')")
      sql("INSERT INTO testcat.ns.plain_probe VALUES " +
        "(1, 'p', timestamp'2022-01-06'), (2, 'q', timestamp'2022-01-07')")
      // The keyed leg is the first child and the biggest, so the first attempt takes its domain.
      // The REPARTITION leg offers the hash layout of the exchange above the union, which is what
      // the site falls back to.
      val core =
        """SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (
          |  SELECT id, data FROM testcat.ns.keyed_union
          |  UNION ALL SELECT 3 AS id, 'y' AS data
          |  UNION ALL SELECT /*+ REPARTITION(2, id) */ id, data
          |    FROM testcat.ns.plain_hash)""".stripMargin
      // Without the join the keyed target is taken, which is what makes the join the deciding
      // factor below.
      val keyed = sql(core)
      checkAnswer(keyed, Seq(Row(1, "a", 1), Row(1, "b", 2), Row(2, "c", 1), Row(2, "d", 2),
        Row(3, "x", 1), Row(3, "y", 2)))
      val keyedPlan = keyed.queryExecution.executedPlan
      assert(satisfiesRequirements(keyedPlan))
      // The values leg is laid out, and the user repartition leg keeps its exchange and takes
      // the keyed one on top.
      assert(allExchanges(keyedPlan).size === 3, s"expected three shuffles:\n$keyedPlan")
      assert(hasGroupedUnion(keyedPlan), s"expected the keyed target:\n$keyedPlan")
      assert(exchangesOverUnion(keyedPlan).isEmpty,
        s"the keyed target keeps the union's exchange down:\n$keyedPlan")
      // With the join, the keyed layout cannot pair with the other side's hash layout; the site
      // takes the removed hash layout instead.
      val joined = sql(s"SELECT w.id, w.rn, p.data FROM ($core) w " +
        "JOIN testcat.ns.plain_probe p ON w.id = p.id")
      checkAnswer(joined, Seq(Row(1, 1, "p"), Row(1, 2, "p"), Row(2, 1, "q"), Row(2, 2, "q")))
      // AQE re-plans around the stages it creates, so the retried layout has to hold there.
      val plan = joined.queryExecution.executedPlan
      assert(satisfiesRequirements(plan))
      assert(!hasGroupedUnion(plan),
        s"the keyed target must not survive the join's pairing:\n$plan")
      assert(collect(plan) { case u: UnionExec => u }.head.outputPartitioning
        .isInstanceOf[physical.HashPartitioning],
        s"the site should rebuild the union on the removed layout:\n$plan")
      assert(exchangesOverUnion(plan).isEmpty,
        s"the site should push the removed layout down:\n$plan")
      // The two legs laid out on the removed layout and the probe side take one each; the user
      // repartition leg already reports it.
      assert(allExchanges(plan).size === 4, s"expected four shuffles:\n$plan")
    }
  }

  test("SPARK-61785: a keyed target Spark cannot evaluate is not laid out") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "4",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key -> "true",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_V2_BUCKETING_ENABLED.key -> "true",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_PARTITION_KEYS_SUBSET_OF_CLUSTER_KEYS_ENABLED
          .key -> "true") {
      // Laying the plain leg out on `bucket(4, id)` evaluates the transform for each row. With a
      // function Spark cannot call, the rule must leave that leg to the hash shuffle the planner
      // planned; the evaluable function shows the target is otherwise admissible.
      val expected = (0L until 8L).flatMap { i =>
        if (i == 1L) {
          Seq(Row(1L, "a", 1), Row(1L, "v1", 2))
        } else if (i == 2L) {
          Seq(Row(2L, "b", 1), Row(2L, "v2", 2))
        } else {
          Seq(Row(i, s"v$i", 1))
        }
      }
      Seq(UnboundNonScalarBucketFunction -> false, UnboundBucketFunction -> true).foreach {
        case (fn, pushed) =>
          withFunction(fn) {
            createBucketedIdTable("bucket4", 4, numIds = 8)
            val df = sql(
              """SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (
                |  SELECT id, data FROM testcat.ns.bucket4
                |  UNION ALL SELECT * FROM VALUES (1L, 'a'), (2L, 'b') AS v(id, data)
                |)""".stripMargin)
            checkAnswer(df, expected)
            val plan = df.queryExecution.executedPlan
            assert(hasGroupedUnion(plan) === pushed,
              s"expected the keyed target to be laid out == $pushed:\n$plan")
            assert(allExchanges(plan).size === 1, s"expected one shuffle:\n$plan")
            catalog.clearTables()
          }
      }
    }
  }

  test("SPARK-61785: a grouped but unsorted union leg supplies the domain") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "4",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key -> "true",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_V2_BUCKETING_ENABLED.key -> "true") {
      createTable("keyed_13", columns, Array(Expressions.identity("id")))
      createTable("keyed_24", columns, Array(Expressions.identity("id")))
      sql("INSERT INTO testcat.ns.keyed_13 VALUES (1, 'a', timestamp'2022-01-01'), " +
        "(3, 'b', timestamp'2022-01-02')")
      sql("INSERT INTO testcat.ns.keyed_24 VALUES (2, 'c', timestamp'2022-01-03'), " +
        "(4, 'd', timestamp'2022-01-04')")
      // The aggregate between the two unions blocks `CombineUnions`, so the inner union stays a
      // node: it reports a grouped domain in child order, [1, 3, 2, 4], and the aggregate keeps
      // that layout. A grouped leg is offered as it stands, so that order is the target, and the
      // rebuild keeps it because its final check compares key sets rather than their order; the
      // grouping above the outer union then sorts the legs into it.
      val df = sql("SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (" +
        "SELECT id, max(data) AS data FROM (" +
        "SELECT id, data FROM testcat.ns.keyed_13 UNION ALL " +
        "SELECT id, data FROM testcat.ns.keyed_24) GROUP BY id UNION ALL " +
        "SELECT * FROM VALUES (5, 'e') AS v(id, data))")
      checkAnswer(df, Seq(Row(1, "a", 1), Row(2, "c", 1), Row(3, "b", 1), Row(4, "d", 1),
        Row(5, "e", 1)))
      val plan = df.queryExecution.executedPlan
      assert(satisfiesRequirements(plan))
      assert(hasGroupedUnion(plan), s"expected the union's domain to be the target:\n$plan")
      assert(exchangesOverUnion(plan).isEmpty, s"the target must be pushed down:\n$plan")
      assert(allExchanges(plan).size === 1, s"expected one shuffle:\n$plan")
    }
  }

  test("SPARK-61785: a kept keyed leg keeps its layout while AQE coalesces") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
        SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1",
        SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "10g",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key -> "true",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_V2_BUCKETING_ENABLED.key -> "true",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_KEEP_NON_COALESCIBLE_BRANCHES_ENABLED.key ->
          "true") {
      createTable("keyed_coalesced", columns, Array(Expressions.identity("id")))
      sql("INSERT INTO testcat.ns.keyed_coalesced VALUES " +
        "(1, 'a', timestamp'2022-01-01'), (1, 'b', timestamp'2022-01-02'), " +
        "(2, 'c', timestamp'2022-01-03')")
      val df = sql("SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn FROM (" +
        "SELECT id, data FROM testcat.ns.keyed_coalesced UNION ALL " +
        "SELECT * FROM VALUES (1, 'd'), (3, 'e') AS v(id, data))")
      checkAnswer(df, Seq(Row(1, "a", 1), Row(1, "b", 2), Row(1, "d", 3), Row(2, "c", 1),
        Row(3, "e", 1)))
      val plan = df.queryExecution.executedPlan
      // The kept scan leaves the union's coalesce group ineligible, so the keyed layout survives
      // the coalescing the opt-in allows.
      assert(collect(plan) { case r: AQEShuffleReadExec => r }.isEmpty,
        s"expected no coalesced read over the keyed stage:\n$plan")
      assert(hasGroupedUnion(plan), s"expected a grouped union:\n$plan")
      assert(allExchanges(plan).size === 1, s"expected one shuffle:\n$plan")
    }
  }

  test("SPARK-61785: keep the bigger keyed domain when children declare different ones") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key -> "true",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_V2_BUCKETING_ENABLED.key -> "true") {
      createTable("keyed_big", columns, Array(Expressions.identity("id")))
      createTable("keyed_small", columns, Array(Expressions.identity("id")))
      sql("INSERT INTO testcat.ns.keyed_big VALUES " +
        "(1, 'a', timestamp'2022-01-01'), (1, 'b', timestamp'2022-01-02'), " +
        "(2, 'c', timestamp'2022-01-03')")
      sql("INSERT INTO testcat.ns.keyed_small VALUES " +
        "(1, 'd', timestamp'2022-01-04'), (3, 'e', timestamp'2022-01-05')")
      // Two keyed domains, {1,2} and {1,3}, and a leg with no layout. The bigger domain is not
      // the first child, and each has one offer and two partitions, so only the byte ranking
      // picks {1,2}; the two children that do not declare it are laid out on it.
      val df = sql("SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn " +
        "FROM (SELECT id, data FROM testcat.ns.keyed_small UNION ALL " +
        "SELECT id, data FROM testcat.ns.keyed_big UNION ALL " +
        "SELECT * FROM VALUES (2, 'f') AS v(id, data))")
      checkAnswer(df, Seq(Row(1, "a", 1), Row(1, "b", 2), Row(1, "d", 3), Row(2, "c", 1),
        Row(2, "f", 2), Row(3, "e", 1)))
      val plan = df.queryExecution.executedPlan
      assert(satisfiesRequirements(plan))
      // The two legs that do not declare the picked domain are laid out on it.
      assert(allExchanges(plan).size === 2, s"expected two shuffles:\n$plan")
      assert(exchangesOverUnion(plan).isEmpty, s"unexpected shuffles over the union:\n$plan")
      val union = collect(plan) { case u: UnionExec => u }.head
      assert(union.children(1).exists(_.isInstanceOf[BatchScanExec]),
        s"expected the bigger domain to keep its layout:\n$plan")
      assert(collect(union.children(0)) {
        case shuffle: ShuffleExchangeExec => shuffle
      }.nonEmpty, s"expected the other keyed leg to be laid out:\n$plan")
      assert(collect(union.children(2)) {
        case shuffle: ShuffleExchangeExec => shuffle
      }.nonEmpty, s"expected the leg without a layout to be laid out:\n$plan")
      assert(hasGroupedUnion(plan), s"expected a grouped union:\n$plan")
    }
  }

  test("SPARK-61785: a keyed domain covering part of the cluster keys needs permission") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key -> "true",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_V2_BUCKETING_ENABLED.key -> "true") {
      createTable("keyed_part", columns, Array(Expressions.identity("id")))
      sql("INSERT INTO testcat.ns.keyed_part VALUES " +
        "(1, 'a', timestamp'2022-01-01'), (1, 'a', timestamp'2022-01-02'), " +
        "(2, 'c', timestamp'2022-01-03')")
      // The domain is partitioned by `id`, the window clusters on `(id, data)`: the layout names
      // part of the cluster keys only. Two locks admit it: the planner's V2 requirement that the
      // partition keys cover every cluster key, which gates the target before the rule is asked,
      // and the rule's own subset permission.
      val query = "SELECT id, data, row_number() OVER (PARTITION BY id, data ORDER BY ts) rn " +
        "FROM (SELECT id, data, ts FROM testcat.ns.keyed_part UNION ALL " +
        "SELECT * FROM VALUES (1, 'b', timestamp'2022-01-04') AS v(id, data, ts))"
      val expected = Seq(Row(1, "a", 1), Row(1, "a", 2), Row(1, "b", 1), Row(2, "c", 1))
      Seq(false, true).foreach { v2RequiresAllKeys =>
        Seq(false, true).foreach { allowed =>
          withSQLConf(
              SQLConf.V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key ->
                v2RequiresAllKeys.toString,
              SQLConf
                .PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_PARTITION_KEYS_SUBSET_OF_CLUSTER_KEYS_ENABLED
                .key -> allowed.toString) {
            val df = sql(query)
            checkAnswer(df, expected)
            val plan = df.queryExecution.executedPlan
            assert(satisfiesRequirements(plan))
            // Both locks are open only in one of the four arms: there the values leg is the only
            // exchange; otherwise the union's own exchange stays.
            assert(allExchanges(plan).size === 1, s"expected one shuffle:\n$plan")
            assert(exchangesOverUnion(plan).size ===
              (if (allowed && !v2RequiresAllKeys) { 0 } else { 1 }),
              s"unexpected shuffles over the union:\n$plan")
          }
        }
      }
    }
  }

  test("SPARK-61785: a null partition key joins the keyed domain") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key -> "true",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_V2_BUCKETING_ENABLED.key -> "true",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_MAX_TARGET_PARTITION_NUM_FACTOR.key -> "2") {
      createTable("keyed_nulls", columns, Array(Expressions.identity("id")))
      sql("INSERT INTO testcat.ns.keyed_nulls VALUES " +
        "(null, 'n', timestamp'2022-01-01'), (1, 'a', timestamp'2022-01-02'), " +
        "(2, 'c', timestamp'2022-01-03')")
      val df = sql("SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn " +
        "FROM (SELECT id, data FROM testcat.ns.keyed_nulls UNION ALL " +
        "SELECT * FROM VALUES (1, 'b') AS v(id, data))")
      checkAnswer(df, Seq(Row(null, "n", 1), Row(1, "a", 1), Row(1, "b", 2), Row(2, "c", 1)))
      val plan = df.queryExecution.executedPlan
      assert(satisfiesRequirements(plan))
      assert(allExchanges(plan).size === 1, s"expected one shuffle:\n$plan")
      assert(exchangesOverUnion(plan).isEmpty, s"unexpected shuffles over the union:\n$plan")
      val union = collect(plan) { case u: UnionExec => u }.head
      assert(union.children.head.exists(_.isInstanceOf[BatchScanExec]),
        s"expected the keyed scan to keep its layout:\n$plan")
      assert(hasGroupedUnion(plan), s"expected a grouped union:\n$plan")
    }
  }

  test("SPARK-61785: keep the domain more children declare over a hash layout") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key -> "true",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ALLOW_V2_BUCKETING_ENABLED.key -> "true",
        // The keyed domain holds four partitions against a two-partition exchange.
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_MAX_TARGET_PARTITION_NUM_FACTOR.key -> "2") {
      createTable("keyed_one", columns, Array(Expressions.identity("id")))
      createTable("keyed_two", columns, Array(Expressions.identity("id")))
      createTable("no_layout", columns, Array.empty[Transform])
      sql("INSERT INTO testcat.ns.keyed_one VALUES " +
        "(1, 'a', timestamp'2022-01-01'), (2, 'c', timestamp'2022-01-02'), " +
        "(3, 'e', timestamp'2022-01-03'), (4, 'g', timestamp'2022-01-04')")
      sql("INSERT INTO testcat.ns.keyed_two VALUES " +
        "(1, 'b', timestamp'2022-01-05'), (2, 'd', timestamp'2022-01-06'), " +
        "(3, 'f', timestamp'2022-01-07'), (4, 'h', timestamp'2022-01-08')")
      sql("INSERT INTO testcat.ns.no_layout VALUES (1, 'x', timestamp'2022-01-09')")
      // Two children declare the keyed domain and one offers a hash layout instead: the domain
      // wins, so the hash leg is laid out on it.
      val df = sql("SELECT id, data, row_number() OVER (PARTITION BY id ORDER BY data) rn " +
        "FROM (SELECT id, data FROM testcat.ns.keyed_one UNION ALL " +
        "SELECT id, data FROM testcat.ns.keyed_two UNION ALL " +
        "SELECT /*+ REPARTITION(2, id) */ id, data FROM testcat.ns.no_layout)")
      checkAnswer(df, Seq(Row(1, "a", 1), Row(1, "b", 2), Row(1, "x", 3), Row(2, "c", 1),
        Row(2, "d", 2), Row(3, "e", 1), Row(3, "f", 2), Row(4, "g", 1), Row(4, "h", 2)))
      val plan = df.queryExecution.executedPlan
      assert(satisfiesRequirements(plan))
      // The user repartition leg keeps its exchange and takes the keyed one on top.
      assert(allExchanges(plan).size === 2, s"expected two shuffles:\n$plan")
      assert(exchangesOverUnion(plan).isEmpty, s"unexpected shuffles over the union:\n$plan")
      val union = collect(plan) { case u: UnionExec => u }.head
      assert(union.children.take(2).forall(_.exists(_.isInstanceOf[BatchScanExec])),
        s"expected both keyed children to keep their layouts:\n$plan")
      assert(hasGroupedUnion(plan), s"expected a grouped union:\n$plan")
    }
  }

  test("clustered distribution: output partitioning should be KeyedPartitioning") {
    val partitions: Array[Transform] = Array(Expressions.years("ts"))

    // create a table with 3 partitions, partitioned by `years` transform
    createTable(table, columns, partitions)
    sql(s"INSERT INTO testcat.ns.$table VALUES " +
        s"(0, 'aaa', CAST('2022-01-01' AS timestamp)), " +
        s"(1, 'bbb', CAST('2021-01-01' AS timestamp)), " +
        s"(2, 'ccc', CAST('2020-01-01' AS timestamp))")

    var df = sql(s"SELECT count(*) FROM testcat.ns.$table GROUP BY ts")
    val catalystDistribution = physical.ClusteredDistribution(
      Seq(TransformExpression(YearsFunction, Seq(attr("ts")), BitSet.empty)))
    val partitionKeys = Seq(50, 51, 52).map(v => InternalRow.fromSeq(Seq(v)))

    checkQueryPlan(df, catalystDistribution,
      physical.KeyedPartitioning(catalystDistribution.clustering, partitionKeys))

    // multiple group keys should work too as long as partition keys are subset of them
    df = sql(s"SELECT count(*) FROM testcat.ns.$table GROUP BY id, ts")
    checkQueryPlan(df, catalystDistribution,
      physical.KeyedPartitioning(catalystDistribution.clustering, partitionKeys))
  }

  test("non-clustered distribution: no partition") {
    val partitions: Array[Transform] = Array(bucket(32, "ts"))
    createTable(table, columns, partitions)

    val df = sql(s"SELECT * FROM testcat.ns.$table")
    val distribution = physical.ClusteredDistribution(
      Seq(bucketTransform(BucketFunction, 32, attr("ts"))))

    checkQueryPlan(df, distribution, physical.UnknownPartitioning(0))
  }

  test("non-clustered distribution: single partition") {
    val partitions: Array[Transform] = Array(bucket(32, "ts"))
    createTable(table, columns, partitions)
    sql(s"INSERT INTO testcat.ns.$table VALUES (0, 'aaa', CAST('2020-01-01' AS timestamp))")

    val df = sql(s"SELECT * FROM testcat.ns.$table")
    val distribution = physical.ClusteredDistribution(
      Seq(bucketTransform(BucketFunction, 32, attr("ts"))))

    // Has exactly one partition.
    val partitionKeys = Seq(0).map(v => InternalRow.fromSeq(Seq(v)))
    checkQueryPlan(df, distribution,
      physical.KeyedPartitioning(distribution.clustering, partitionKeys))
  }

  test("non-clustered distribution: no V2 catalog") {
    spark.conf.set("spark.sql.catalog.testcat2", classOf[InMemoryTableCatalog].getName)
    val nonFunctionCatalog = spark.sessionState.catalogManager.catalog("testcat2")
        .asInstanceOf[InMemoryTableCatalog]
    val partitions: Array[Transform] = Array(bucket(32, "ts"))
    createTable(table, columns, partitions, catalog = nonFunctionCatalog)
    sql(s"INSERT INTO testcat2.ns.$table VALUES " +
        s"(0, 'aaa', CAST('2022-01-01' AS timestamp)), " +
        s"(1, 'bbb', CAST('2021-01-01' AS timestamp)), " +
        s"(2, 'ccc', CAST('2020-01-01' AS timestamp))")

    val df = sql(s"SELECT * FROM testcat2.ns.$table")
    val distribution = physical.UnspecifiedDistribution

    try {
      checkQueryPlan(df, distribution, physical.UnknownPartitioning(0))
    } finally {
      spark.conf.unset("spark.sql.catalog.testcat2")
    }
  }

  test("non-clustered distribution: no V2 function provided") {
    catalog.clearFunctions()

    val partitions: Array[Transform] = Array(bucket(32, "ts"))
    createTable(table, columns, partitions)
    sql(s"INSERT INTO testcat.ns.$table VALUES " +
        s"(0, 'aaa', CAST('2022-01-01' AS timestamp)), " +
        s"(1, 'bbb', CAST('2021-01-01' AS timestamp)), " +
        s"(2, 'ccc', CAST('2020-01-01' AS timestamp))")

    val df = sql(s"SELECT * FROM testcat.ns.$table")
    val distribution = physical.UnspecifiedDistribution

    checkQueryPlan(df, distribution, physical.UnknownPartitioning(0))
  }

  test("non-clustered distribution: V2 bucketing disabled") {
    withSQLConf(SQLConf.V2_BUCKETING_ENABLED.key -> "false") {
      val partitions: Array[Transform] = Array(bucket(32, "ts"))
      createTable(table, columns, partitions)
      sql(s"INSERT INTO testcat.ns.$table VALUES " +
          s"(0, 'aaa', CAST('2022-01-01' AS timestamp)), " +
          s"(1, 'bbb', CAST('2021-01-01' AS timestamp)), " +
          s"(2, 'ccc', CAST('2020-01-01' AS timestamp))")

      val df = sql(s"SELECT * FROM testcat.ns.$table")
      val distribution = physical.ClusteredDistribution(
        Seq(bucketTransform(BucketFunction, 32, attr("ts"))))

      checkQueryPlan(df, distribution, physical.UnknownPartitioning(0))
    }
  }

  test("clustered distribution: V2 function with multiple args") {
    val partitions: Array[Transform] = Array(
      Expressions.apply("truncate", Expressions.column("data"), Expressions.literal(2))
    )

    // create a table with 3 partitions, partitioned by `truncate` transform
    createTable(table, columns, partitions)
    sql(s"INSERT INTO testcat.ns.$table VALUES " +
      s"(0, 'aaa', CAST('2022-01-01' AS timestamp)), " +
      s"(1, 'bbb', CAST('2021-01-01' AS timestamp)), " +
      s"(2, 'ccc', CAST('2020-01-01' AS timestamp))")

    val df = sql(s"SELECT * FROM testcat.ns.$table")
    val distribution = physical.ClusteredDistribution(
      Seq(TransformExpression(TruncateFunction, Seq(attr("data"), Literal(2)), BitSet(1))))

    // With truncate transform support, KeyedPartitioning works
    val partitionKeys = Seq("aa", "bb", "cc").map(v =>
      InternalRow(UTF8String.fromString(v)))
    checkQueryPlan(df, distribution,
      physical.KeyedPartitioning(distribution.clustering, partitionKeys))
  }

  /**
   * Check whether the query plan from `df` has the expected `distribution`, `ordering` and
   * `partitioning`.
   */
  private def checkQueryPlan(
      df: DataFrame,
      distribution: physical.Distribution,
      partitioning: physical.Partitioning): Unit = {
    // check distribution & ordering are correctly populated in logical plan
    val relation = df.queryExecution.optimizedPlan.collect {
      case r: DataSourceV2ScanRelation => r
    }.head

    resolveDistribution(distribution, relation) match {
      case physical.ClusteredDistribution(clustering, _, _, _) =>
        assert(relation.keyGroupedPartitioning.isDefined &&
          relation.keyGroupedPartitioning.get == clustering)
      case _ =>
        assert(relation.keyGroupedPartitioning.isEmpty)
    }

    // check distribution, ordering and output partitioning are correctly populated in physical plan
    val scan = collect(df.queryExecution.executedPlan) {
      case s: BatchScanExec => s
    }.head

    val expectedPartitioning = resolvePartitioning(partitioning, scan)
    assert(expectedPartitioning == scan.outputPartitioning)
  }

  private val customers: String = "customers"
  private val customersColumns: Array[Column] = Array(
    Column.create("customer_name", StringType),
    Column.create("customer_age", IntegerType),
    Column.create("customer_id", LongType))

  private val orders: String = "orders"
  private val ordersColumns: Array[Column] = Array(
    Column.create("order_amount", DoubleType),
    Column.create("customer_id", LongType))

  /**
   * `fn(numBuckets, argument)` as a scan resolves a V2 `bucket` transform, marked so. Only a pair
   * of such transforms is offered the deprecated `reducer(int, ReducibleFunction, int)`.
   */
  private def bucketTransform(
      fn: BoundFunction,
      numBuckets: Int,
      argument: org.apache.spark.sql.catalyst.expressions.Expression): TransformExpression =
    TransformExpression(
      fn, Seq(Literal(numBuckets), argument), BitSet(0), fromBucketTransform = true)

  /**
   * The events `TransformExpression` logs while `body` runs, DEBUG included: a WARN is logged once
   * per function, so an earlier test may already have taken it.
   */
  private def transformExpressionLogs(body: => Unit): Seq[LogEvent] = {
    val appender = new LogAppender("TransformExpression")
    appender.setThreshold(Level.DEBUG)
    withLogAppender(appender, loggerNames = Seq(classOf[TransformExpression].getName),
        level = Some(Level.DEBUG)) {
      body
    }
    appender.loggingEvents.toSeq
  }

  private def selectWithMergeJoinHint(t1: String, t2: String): String = {
    s"SELECT /*+ MERGE($t1, $t2) */ "
  }

  private def createJoinTestDF(
      keys: Seq[(String, String)],
      extraColumns: Seq[String] = Nil,
      joinType: String = ""): DataFrame = {
    val extraColList = if (extraColumns.isEmpty) "" else extraColumns.mkString(", ", ", ", "")
    sql(
      s"""
         |${selectWithMergeJoinHint("i", "p")}
         |id, name, i.price as purchase_price, p.price as sale_price $extraColList
         |FROM testcat.ns.$items i $joinType JOIN testcat.ns.$purchases p
         |ON ${keys.map(k => s"i.${k._1} = p.${k._2}").mkString(" AND ")}
         |ORDER BY id, purchase_price, sale_price $extraColList
         |""".stripMargin)
  }

  /**
   * Creates `items` with ids 0, 1, 4 and `purchases` with item ids 4, 5, both bucketed by those
   * columns, so a join on them sees two left-only key groups, one shared and one right-only, then
   * runs `body` with partition filtering enabled.
   */
  private def withPartitionFilterJoinTables(body: => Unit): Unit = {
    createTable(items, itemsColumns, Array(bucket(8, "id")))
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(0, 'aa', 38.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'bb', 39.0, cast('2020-01-02' as timestamp)), " +
        s"(4, 'cc', 40.0, cast('2020-01-02' as timestamp))")

    createTable(purchases, purchasesColumns, Array(bucket(8, "item_id")))
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(4, 42.0, cast('2020-01-01' as timestamp)), " +
        s"(5, 44.0, cast('2020-01-15' as timestamp))")

    withSQLConf(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true") {
      body
    }
  }

  /**
   * Asserts `df` plans exactly one shuffled join accepted by `isJoinType`, that no shuffle was
   * added under it, and that partition filtering left it `expectedNumGroups` key groups.
   */
  private def checkPartitionFilteredJoin(
      df: DataFrame,
      isJoinType: JoinType => Boolean,
      expectedNumGroups: Int): Unit = {
    val plan = df.queryExecution.executedPlan
    val joins = collect(plan) { case j: ShuffledJoin if isJoinType(j.joinType) => j }
    assert(joins.size == 1, s"expected one matching join in\n$plan")
    assert(collectAllShuffles(joins.head).isEmpty,
      "should not add shuffle for both sides of the join")
    val groupPartitions = collectAllGroupPartitions(joins.head)
    assert(groupPartitions.nonEmpty, s"expected GroupPartitionsExec in\n$plan")
    val actualNumGroups = groupPartitions.map(_.outputPartitioning.numPartitions)
    assert(actualNumGroups.forall(_ == expectedNumGroups),
      s"expected $expectedNumGroups key groups, got ${actualNumGroups.mkString(", ")}")
  }

  /** An `items` to `purchases` existence join, planned by the `EXISTS` in a disjunction. */
  private val existenceJoinQuery =
    s"""
       |SELECT id, name FROM testcat.ns.$items i
       |WHERE EXISTS (SELECT /*+ MERGE(p) */ 1 FROM testcat.ns.$purchases p
       |              WHERE i.id = p.item_id)
       |   OR i.name = 'bb'
       |""".stripMargin

  /**
   * An `items` to `purchases` left single join, planned by a correlated scalar subquery not proven
   * to return one row. It cannot sort-merge, hence the shuffled hash join hint.
   */
  private val leftSingleJoinQuery =
    s"""
       |SELECT id, name,
       |  (SELECT /*+ SHUFFLE_HASH(p) */ p.price FROM testcat.ns.$purchases p
       |   WHERE i.id = p.item_id) AS sale_price
       |FROM testcat.ns.$items i
       |""".stripMargin

  /**
   * Runs `query` with partially clustered distribution on and off, asserting `expectedRows`, that
   * its one shuffled join accepted by `isJoinType` has no shuffle under it, and per setting what
   * `expected` gives: whether the left grouping distributes its splits (the right never does) and
   * both sides' partition count.
   */
  private def checkPartiallyClusteredJoin(
      query: String,
      isJoinType: JoinType => Boolean,
      expectedRows: Seq[Row],
      expected: Boolean => (Boolean, Int)): Unit = {
    Seq(true, false).foreach { partiallyClustered =>
      val (expectedLeftDistributed, expectedNumPartitions) = expected(partiallyClustered)
      withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key ->
          partiallyClustered.toString,
        SQLConf.SCALAR_SUBQUERY_USE_SINGLE_JOIN.key -> "true") {
        val df = sql(query)
        checkAnswer(df, expectedRows)

        val plan = df.queryExecution.executedPlan
        val joins = collect(plan) { case j: ShuffledJoin if isJoinType(j.joinType) => j }
        assert(joins.size == 1, s"expected one matching join in\n$plan")
        assert(collectAllShuffles(joins.head).isEmpty,
          "should not add shuffle for both sides of the join")
        val sides = Seq(joins.head.left, joins.head.right).map(collectAllGroupPartitions)
        val distributed = sides.map(_.map(_.distributePartitions))
        assert(distributed == Seq(Seq(expectedLeftDistributed), Seq(false)),
          s"left/right distributePartitions with partially clustered $partiallyClustered: " +
            distributed)
        val numPartitions = sides.flatten.map(_.outputPartitioning.numPartitions)
        assert(numPartitions == Seq(expectedNumPartitions, expectedNumPartitions),
          s"left/right partitions with partially clustered $partiallyClustered: $numPartitions")
      }
    }
  }

  /**
   * Creates a table partitioned by `bucket(numBuckets, id)` and holding the ids 0 until `numIds`.
   * Joining two such tables reduces both sides onto the greatest common divisor of their bucket
   * counts, unless that divisor is a side's own bucket count, in which case only the other side
   * reduces. `numIds` has to exceed the smaller of the two bucket counts for a reduce to happen at
   * all. Below that both sides report one key per id, so they are co-partitioned as they stand
   * and the join has nothing to reduce.
   */
  private def createBucketedIdTable(name: String, numBuckets: Int, numIds: Int = 12): Unit = {
    val bucketedColumns = Array(
      Column.create("id", LongType),
      Column.create("data", StringType))
    createTable(name, bucketedColumns, Array(bucket(numBuckets, "id")))
    sql(s"INSERT INTO testcat.ns.$name VALUES " +
      (0 until numIds).map(i => s"($i, 'v$i')").mkString(", "))
  }

  /** Creates a `bucket<n>` table for each of the given bucket counts. */
  private def createBucketedIdTables(bucketCounts: Int*): Unit =
    bucketCounts.foreach(n => createBucketedIdTable(s"bucket$n", n))

  /** Creates `ident`, identity-partitioned on `id`, holding `ids`. */
  private def createIdentityIdTable(ids: Seq[Long] = 0L until 8L): Unit = {
    createTable("ident", Array(Column.create("id", LongType)), Array(identity("id")))
    sql("INSERT INTO testcat.ns.ident VALUES " + ids.map(i => s"($i)").mkString(", "))
  }

  /** Creates `name`, unpartitioned, with a column `b` holding `bs`. */
  private def createPlainTable(bs: Seq[Long] = 0L until 8L, name: String = "plain"): Unit = {
    createTable(name, Array(Column.create("b", LongType)), Array.empty)
    sql(s"INSERT INTO testcat.ns.$name VALUES " + bs.map(b => s"($b)").mkString(", "))
  }

  /** Creates `plain2`, unpartitioned, with columns `b` and `c`, where `b + c` runs from 1 to 3. */
  private def createPlain2Table(): Unit = {
    createTable("plain2", Array(Column.create("b", LongType), Column.create("c", LongType)),
      Array.empty)
    sql("INSERT INTO testcat.ns.plain2 VALUES (0, 1), (0, 2), (1, 1), (1, 2)")
  }

  /** Creates `ps` with a struct column `s` of 8 rows, `(a = i, b = 7 - i)`. */
  private def createStructTable(): Unit = {
    createTable("ps", Array(Column.create("s", new StructType().add("a", LongType)
      .add("b", LongType))), Array.empty)
    sql("INSERT INTO testcat.ns.ps VALUES " +
      (0 until 8).map(i => s"(named_struct('a', ${i}L, 'b', ${7 - i}L))").mkString(", "))
  }

  /** Joins `bucket12`, `bucket8` and `bucket<third>` on `id`, in that order. */
  private def threeWayBucketJoinDF(third: Int): DataFrame =
    sql("SELECT b12.id FROM testcat.ns.bucket12 b12 " +
      "JOIN testcat.ns.bucket8 b8 ON b12.id = b8.id " +
      s"JOIN testcat.ns.bucket$third b ON b12.id = b.id")

  /**
   * Creates `items` and `purchases` identity-partitioned on the join key, each reporting a
   * two-column ordering. Keys 1 and 2 sit on two splits per side, so a join over them makes
   * `GroupPartitionsExec` coalesce. Rows are inserted so that concatenating a key's splits violates
   * the reported ordering, which is what a k-way merge has to repair.
   */
  private def createOrderedIdTables(): Unit = {
    val itemOrdering = Array(
      sort(FieldReference("id"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST),
      sort(FieldReference("arrive_time"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST))
    createTable(items, itemsColumns, Array(identity("id")), itemOrdering)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(2, 'cc', 30.0, cast('2023-06-15' as timestamp)), " +
      "(1, 'bb', 20.0, cast('2022-03-10' as timestamp)), " +
      "(3, 'dd', 40.0, cast('2024-01-01' as timestamp)), " +
      "(1, 'aa', 10.0, cast('2021-05-20' as timestamp)), " +
      "(2, 'ee', 50.0, cast('2025-09-01' as timestamp))")

    val purchaseOrdering = Array(
      sort(FieldReference("item_id"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST),
      sort(FieldReference("time"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST))
    createTable(purchases, purchasesColumns, Array(identity("item_id")), purchaseOrdering)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(2, 50.0, cast('2025-09-01' as timestamp)), " +
      "(1, 10.0, cast('2021-05-20' as timestamp)), " +
      "(3, 40.0, cast('2024-01-01' as timestamp)), " +
      "(2, 30.0, cast('2023-06-15' as timestamp)), " +
      "(1, 20.0, cast('2022-03-10' as timestamp))")
  }

  /** What a join of the `createOrderedIdTables` tables on both ordering columns returns. */
  private val orderedIdJoinRows =
    Seq(Row(1, "aa"), Row(1, "bb"), Row(2, "cc"), Row(2, "ee"), Row(3, "dd"))

  /** The `(id, ts)` rows the `withReducedTsJoinLegs` tables are filled from, one per year. */
  private val row2020 = "(0, cast('2020-01-01' as timestamp))"
  private val row2021 = "(1, cast('2021-01-03' as timestamp))"
  private val bothRows = s"$row2020, $row2021"

  /** The timestamps those rows hold, as a query over them reports them. */
  private val ts2020 = Row(Timestamp.valueOf("2020-01-01 00:00:00"))
  private val ts2021 = Row(Timestamp.valueOf("2021-01-03 00:00:00"))
  private val bothTimestamps = Seq(ts2020, ts2021)

  /**
   * Creates `days1` and `days2` partitioned by `days(ts)` and `years1` and `years2` by `years(ts)`,
   * all over `(id, ts)`, with the `toYears`-reducing `days` and `years` functions registered.
   * `leg1Values` goes into `days1` and `years1`, `leg2Values` into `days2` and `years2`, unless
   * `leg2YearsValues` puts something else into `years2`.
   */
  private def withReducedTsJoinLegs(
      leg1Values: String,
      leg2Values: String,
      leg2YearsValues: Option[String] = None)(body: => Unit): Unit = {
    withFunction(
      UnboundDaysFunctionWithToYearsReducerWithLongResult,
      UnboundYearsFunctionWithToYearsReducerWithLongResult) {
      val tsColumns = Array(
        Column.create("id", LongType),
        Column.create("ts", TimestampType))
      Seq(("days1", leg1Values, days("ts")), ("days2", leg2Values, days("ts")),
        ("years1", leg1Values, years("ts")),
        ("years2", leg2YearsValues.getOrElse(leg2Values), years("ts"))).foreach {
        case (table, values, partition) =>
          createTable(table, tsColumns, Array(partition))
          sql(s"INSERT INTO testcat.ns.$table VALUES $values")
      }

      body
    }
  }

  /**
   * Joins `days1` to `years1` and `days2` to `years2`, each reducing both of its sides onto the
   * year key space, then joins the two reduced legs to each other with `joinType`. `leg2First` puts
   * the second leg on the left of that join. `leg2Semi` makes the second leg a semi join, with
   * `years2` on its left so that the leg still projects that side. The projection takes the
   * timestamp from whichever side has it, so an outer join reports the same rows in either order.
   */
  private def reducedTsLegJoin(
      leg2First: Boolean = false,
      leg2Semi: Boolean = false,
      joinType: String = "JOIN"): String = {
    val leg1 = "SELECT d.ts FROM testcat.ns.days1 d JOIN testcat.ns.years1 y ON y.ts = d.ts"
    val leg2 = if (leg2Semi) {
      "SELECT y.ts FROM testcat.ns.years2 y LEFT SEMI JOIN testcat.ns.days2 d ON y.ts = d.ts"
    } else {
      "SELECT y.ts FROM testcat.ns.days2 d JOIN testcat.ns.years2 y ON y.ts = d.ts"
    }
    val (left, right) = if (leg2First) (leg2, leg1) else (leg1, leg2)
    s"SELECT coalesce(l.ts, r.ts) AS ts FROM ($left) l $joinType ($right) r ON l.ts = r.ts"
  }

  private def testWithCustomersAndOrders(
      customers_partitions: Array[Transform],
      orders_partitions: Array[Transform],
      expectedNumOfShuffleExecs: Int,
      expectedGroupPartitionsExecs: Int): Unit = {
    createTable(customers, customersColumns, customers_partitions)
    sql(s"INSERT INTO testcat.ns.$customers VALUES " +
        s"('aaa', 10, 1), ('bbb', 20, 2), ('ccc', 30, 3)")

    createTable(orders, ordersColumns, orders_partitions)
    sql(s"INSERT INTO testcat.ns.$orders VALUES " +
        s"(100.0, 1), (200.0, 1), (150.0, 2), (250.0, 2), (350.0, 2), (400.50, 3)")

    val df = sql(
      s"""
        |${selectWithMergeJoinHint("c", "o")}
        |customer_name, customer_age, order_amount
        |FROM testcat.ns.$customers c JOIN testcat.ns.$orders o
        |ON c.customer_id = o.customer_id ORDER BY c.customer_id, order_amount
        |""".stripMargin)

    val shuffles = collectShuffles(df.queryExecution.executedPlan)
    assert(shuffles.length == expectedNumOfShuffleExecs)

    val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
    assert(groupPartitions.length == expectedGroupPartitionsExecs)

    checkAnswer(df,
      Seq(Row("aaa", 10, 100.0), Row("aaa", 10, 200.0), Row("bbb", 20, 150.0),
        Row("bbb", 20, 250.0), Row("bbb", 20, 350.0), Row("ccc", 30, 400.50)))
  }

  protected def collectAllShuffles(plan: SparkPlan): Seq[ShuffleExchangeLike] = {
    collect(plan) {
      case s: ShuffleExchangeExec => s
    }
  }

  protected def collectAllGroupPartitions(plan: SparkPlan): Seq[GroupPartitionsExec] = {
    collect(plan) {
      case g: GroupPartitionsExec => g
    }
  }

  /** The first node under `plan` that is not a codegen wrapper or the scan's projection. */
  protected def unwrapWrappers(plan: SparkPlan): SparkPlan = plan match {
    case w: WholeStageCodegenExec => unwrapWrappers(w.child)
    case i: InputAdapter => unwrapWrappers(i.child)
    case p: ProjectExec => unwrapWrappers(p.child)
    case other => other
  }

  /** Every `KeyedPartitioning` these nodes report, flattening partitioning collections. */
  protected def keyedPartitioningsOf(
      nodes: Seq[SparkPlan]): Seq[physical.KeyedPartitioning] = {
    nodes.map(_.outputPartitioning)
      .flatMap(physical.PartitioningCollection.flatten)
      .collect { case kp: physical.KeyedPartitioning => kp }
  }

  /** Reads one metric of a plan-graph node back from the status store values. */
  private def metricValue(
      metricValues: Map[Long, String], node: SparkPlanGraphNode, name: String): String = {
    val metric = node.metrics.find(_.name == name).getOrElse {
      val names = node.metrics.map(_.name).mkString(", ")
      fail(s"metric '$name' missing on ${node.name}: $names")
    }
    metricValues(metric.accumulatorId).replaceAll(",", "")
  }

  test("SPARK-59310: an inner join intersection prunes both sides") {
    withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true") {
      withTable(s"testcat.ns.$items", s"testcat.ns.$purchases") {
        createTable(items, itemsColumns, Array(identity("id")))
        sql(s"INSERT INTO testcat.ns.$items VALUES " +
            s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
            s"(1, 'aa', 41.0, cast('2020-01-15' as timestamp)), " +
            s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
            s"(2, 'bb', 10.5, cast('2020-01-01' as timestamp)), " +
            s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")
        createTable(purchases, purchasesColumns, Array(identity("item_id")))
        sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
            s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
            s"(1, 44.0, cast('2020-01-15' as timestamp)), " +
            s"(1, 45.0, cast('2020-01-15' as timestamp)), " +
            s"(2, 11.0, cast('2020-01-01' as timestamp)), " +
            s"(4, 19.5, cast('2020-02-01' as timestamp))")

        // The sides hold different keys ({1,2,3} vs {1,2,4}), so grouping alone cannot align
        // them and the join pushes the inner intersection {1,2} down as the expected keys.
        // Each side then coalesces its duplicate-key splits (items merges two groups of two,
        // purchases one group of three) and prunes the one split of its unmatched key
        // (items key 3, purchases key 4); nothing is empty or replicated.
        // Both AQE arms run their own query and read their own execution's plan graph and
        // metric values: the reporting chain must work with and without AQE.
        Seq(false, true).foreach { aqeEnabled =>
          withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqeEnabled.toString) {
            val df = sql(s"SELECT i.id FROM testcat.ns.$items i JOIN testcat.ns.$purchases p " +
              "ON i.id = p.item_id")
            val previousExecutionIds = currentExecutionIds()
            checkAnswer(df, Seq.fill(6)(Row(1L)) ++ Seq.fill(2)(Row(2L)))
            val executionIds = currentExecutionIds().diff(previousExecutionIds)
            assert(executionIds.size === 1)
            val executionId = executionIds.head

            // The metrics must survive the full reporting path: set on the driver during
            // doExecute, posted to the listener bus, and readable back from the status store
            // the SQL UI renders.
            val metricValues = statusStore.executionMetrics(executionId)
            val groupNodes =
              statusStore.planGraph(executionId).nodes.filter(_.name == "GroupPartitions")
            assert(groupNodes.size === 2, "one GroupPartitionsExec per join side")
            groupNodes.foreach { node =>
              assert(metricValue(metricValues, node, "number of input partitions") === "5")
              assert(metricValue(metricValues, node, "number of partitions") === "2")
              assert(metricValue(metricValues, node, "number of empty partitions") === "0")
              assert(metricValue(metricValues, node, "number of pruned input partitions") === "1")
              assert(!node.metrics.exists(
                _.name == "number of replicated input partition reads"),
                "no expected key carries multiple slots, so the metric stays unregistered")
            }
            assert(groupNodes.map(metricValue(metricValues, _, "number of coalesced partitions"))
              .sorted === Seq("1", "2"))
            assert(groupNodes.map(metricValue(metricValues, _, "max partitions per group"))
              .sorted === Seq("2", "3"))
          }
        }
      }
    }
  }

  test("SPARK-59310: a disjoint inner join prunes both sides to empty end to end") {
    withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true") {
      withTable(s"testcat.ns.$items", s"testcat.ns.$purchases") {
        createTable(items, itemsColumns, Array(identity("id")))
        sql(s"INSERT INTO testcat.ns.$items VALUES " +
            s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
            s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp))")
        createTable(purchases, purchasesColumns, Array(identity("item_id")))
        sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
            s"(3, 42.0, cast('2020-01-01' as timestamp)), " +
            s"(4, 44.0, cast('2020-01-15' as timestamp))")

        // The key sets {1, 2} and {3, 4} are disjoint, so the inner join's intersection is
        // empty: the alignment emits no output partition on either side, each side prunes both
        // of its inputs, and doExecute takes the empty-RDD branch. The metrics are sent before
        // that branch, so the total pruning still reaches the store. Both AQE arms run their
        // own query and read their own execution's plan graph and metric values.
        Seq(false, true).foreach { aqeEnabled =>
          withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqeEnabled.toString) {
            val df = sql(s"SELECT i.id FROM testcat.ns.$items i JOIN testcat.ns.$purchases p " +
              "ON i.id = p.item_id")
            val previousExecutionIds = currentExecutionIds()
            checkAnswer(df, Nil)
            val executionIds = currentExecutionIds().diff(previousExecutionIds)
            assert(executionIds.size === 1)
            val executionId = executionIds.head

            val metricValues = statusStore.executionMetrics(executionId)
            val groupNodes =
              statusStore.planGraph(executionId).nodes.filter(_.name == "GroupPartitions")
            assert(groupNodes.size === 2, "one GroupPartitionsExec per join side")
            groupNodes.foreach { node =>
              assert(metricValue(metricValues, node, "number of input partitions") === "2")
              assert(metricValue(metricValues, node, "number of partitions") === "0")
              assert(metricValue(metricValues, node, "number of pruned input partitions") === "2")
              assert(metricValue(metricValues, node, "number of empty partitions") === "0")
              assert(metricValue(metricValues, node, "number of coalesced partitions") === "0")
              assert(metricValue(metricValues, node, "max partitions per group") === "0")
              assert(!node.metrics.exists(
                _.name == "number of replicated input partition reads"),
                "an empty intersection carries no key with multiple slots")
            }
          }
        }
      }
    }
  }

  test("SPARK-59310: partial clustering replicates the smaller side") {
    withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true") {
      withTable(s"testcat.ns.$items", s"testcat.ns.$purchases") {
        createTable(items, itemsColumns, Array(identity("id")))
        sql(s"INSERT INTO testcat.ns.$items VALUES " +
            s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
            s"(1, 'aa', 41.0, cast('2020-01-02' as timestamp)), " +
            s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
            s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")
        createTable(purchases, purchasesColumns, Array(identity("item_id")))
        sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
            s"(1, 45.0, cast('2020-01-01' as timestamp)), " +
            s"(1, 50.0, cast('2020-01-02' as timestamp)), " +
            s"(1, 55.0, cast('2020-01-02' as timestamp)), " +
            s"(2, 15.0, cast('2020-01-02' as timestamp)), " +
            s"(2, 20.0, cast('2020-01-03' as timestamp)), " +
            s"(2, 22.0, cast('2020-01-03' as timestamp)), " +
            s"(3, 20.0, cast('2020-02-01' as timestamp))")

        // Partial clustering picks the side with fewer splits to replicate: items (4 splits,
        // key 1 x2, key 2 x1, key 3 x1) groups per key and copies each group into every
        // expected slot, while purchases (7 splits) keeps them, one per slot. The slots come
        // from purchases: key 1 x3, key 2 x3, key 3 x1. Items' extra reads: (3-1) x 2 splits
        // for key 1, (3-1) x 1 for key 2, none for key 3's single slot. Both AQE arms run
        // their own query and read their own execution's plan graph and metric values.
        Seq(false, true).foreach { aqeEnabled =>
          withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqeEnabled.toString) {
            val df = sql(s"SELECT i.id FROM testcat.ns.$items i JOIN testcat.ns.$purchases p " +
              "ON i.id = p.item_id")
            val previousExecutionIds = currentExecutionIds()
            checkAnswer(df, Seq.fill(6)(Row(1L)) ++ Seq.fill(3)(Row(2L)) ++ Seq(Row(3L)))
            val executionIds = currentExecutionIds().diff(previousExecutionIds)
            assert(executionIds.size === 1)
            val executionId = executionIds.head

            val metricValues = statusStore.executionMetrics(executionId)
            val groupNodes =
              statusStore.planGraph(executionId).nodes.filter(_.name == "GroupPartitions")
            assert(groupNodes.size === 2, "one GroupPartitionsExec per join side")
            val byInputPartitions = groupNodes.map { node =>
              metricValue(metricValues, node, "number of input partitions") -> node
            }.toMap
            assert(byInputPartitions.keySet === Set("4", "7"))
            val replicatedSide = byInputPartitions("4")
            val distributeSide = byInputPartitions("7")
            Seq(replicatedSide, distributeSide).foreach { node =>
              assert(metricValue(metricValues, node, "number of partitions") === "7")
              assert(metricValue(metricValues, node, "number of empty partitions") === "0")
              assert(metricValue(metricValues, node, "number of pruned input partitions") === "0")
            }
            assert(metricValue(metricValues, replicatedSide,
              "number of replicated input partition reads") === "6")
            assert(!distributeSide.metrics.exists(
              _.name == "number of replicated input partition reads"),
              "the distribute side holds one split per slot and registers no replicated metric")
            assert(metricValue(metricValues, replicatedSide,
              "number of coalesced partitions") === "3",
              "the three copies of key 1's two-split group each merge their splits")
            assert(metricValue(metricValues, replicatedSide, "max partitions per group") === "2")
            assert(metricValue(metricValues, distributeSide,
              "number of coalesced partitions") === "0")
            assert(metricValue(metricValues, distributeSide, "max partitions per group") === "1")
          }
        }
      }
    }
  }

  test("SPARK-63362: partial clustering does not replicate a nondeterministic side") {
    withUserDefinedFunction("keep_in_first_task" -> true, "keep_all" -> true) {
      // The filter keeps a row only in the task of partition 0. A replicated side runs its scan
      // and filter again in every task that holds a copy, so copies outside partition 0 would
      // drop the row, and the rows of the other side in those tasks would lose their match.
      spark.udf.register("keep_in_first_task",
        udf(() => TaskContext.get().partitionId() == 0).asNondeterministic())
      // Non-deterministic in name only: it keeps every row, so a spread side may carry it.
      spark.udf.register("keep_all", udf(() => true).asNondeterministic())
      withSQLConf(
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
        withTable(s"testcat.ns.$items", s"testcat.ns.$purchases") {
          createTable(items, itemsColumns, Array(identity("id")))
          sql(s"INSERT INTO testcat.ns.$items VALUES " +
              s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp))")
          // One split per row: purchases holds 8 splits of key 1. Items is the smaller side, so
          // partial clustering picks it to replicate, on either side of the join.
          createTable(purchases, purchasesColumns, Array(identity("item_id")))
          sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
              (1 to 8).map(i => s"(1, $i.0, cast('2020-01-01' as timestamp))").mkString(", "))

          val filteredItems = s"(SELECT id FROM testcat.ns.$items WHERE keep_in_first_task())"
          val filteredPurchases = s"(SELECT item_id, price FROM testcat.ns.$purchases " +
            "WHERE keep_all())"
          def joins(left: String, right: String): Seq[String] = Seq(
            s"SELECT p.price FROM $left p JOIN $right i ON p.item_id = i.id",
            s"SELECT p.price FROM $right i JOIN $left p ON i.id = p.item_id")
          Seq(false, true).foreach { aqe =>
            withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
              // The picked side is not deterministic: both sides group, one partition each.
              joins(s"testcat.ns.$purchases", filteredItems).foreach { query =>
                val df = sql(query)
                checkAnswer(df, (1 to 8).map(i => Row(i.toFloat)))
                val plan = stripAQEPlan(df.queryExecution.executedPlan)
                assert(collectShuffles(plan).isEmpty, s"aqe=$aqe: the join stays SPJ:\n$plan")
                val gpes = collectGroupPartitions(plan)
                assert(gpes.size == 2 && gpes.forall(_.ungroupingOrigin.isEmpty) &&
                  gpes.forall(_.outputPartitioning.numPartitions == 1),
                  s"aqe=$aqe: both sides group instead of spreading:\n$plan")
              }
              // Only the picked side must be deterministic: a non-deterministic spread side
              // still spreads, against a deterministic side that repeats.
              joins(filteredPurchases, s"testcat.ns.$items").foreach { query =>
                val df = sql(query)
                checkAnswer(df, (1 to 8).map(i => Row(i.toFloat)))
                val plan = stripAQEPlan(df.queryExecution.executedPlan)
                assert(collectShuffles(plan).isEmpty, s"aqe=$aqe: the join stays SPJ:\n$plan")
                assert(collectGroupPartitions(plan).flatMap(_.ungroupingOrigin).toSet ==
                  Set(SPLIT_FOR_JOIN, REPLICATED_FOR_JOIN),
                  s"aqe=$aqe: one side spreads and the other repeats:\n$plan")
              }
            }
          }
        }
      }
    }
  }

  /**
   * Joins `purchases` (8 splits of key 1) with each cached view of `items` in both orders, with
   * AQE off and on. Each view holds key 1 in one partition, so partial clustering picks it to
   * repeat; the boolean says whether it may. A view that may not makes both sides group.
   */
  private def checkCachedJoins(views: Seq[(String, Boolean)]): Unit = {
    Seq(false, true).foreach { aqe =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
        views.foreach { case (view, repeats) =>
          Seq(
            s"SELECT p.price FROM testcat.ns.$purchases p JOIN $view i ON p.item_id = i.id",
            s"SELECT p.price FROM $view i JOIN testcat.ns.$purchases p ON i.id = p.item_id"
          ).foreach { query =>
            val df = sql(query)
            checkAnswer(df, (1 to 8).map(i => Row(i.toFloat)))
            val plan = stripAQEPlan(df.queryExecution.executedPlan)
            assert(collect(plan) { case s: InMemoryTableScanExec => s }.nonEmpty,
              s"aqe=$aqe, $view: the join reads the cache:\n$plan")
            // `collect` descends into query stages, so the scan alone does not show the stage.
            assert(aqe == collect(plan) { case s: TableCacheQueryStageExec => s }.nonEmpty,
              s"aqe=$aqe, $view: the cache scan runs in a table cache stage under AQE only:\n$plan")
            assert(collectShuffles(plan).isEmpty, s"aqe=$aqe, $view: the join stays SPJ:\n$plan")
            val gpes = collectGroupPartitions(plan)
            if (repeats) {
              assert(gpes.flatMap(_.ungroupingOrigin).toSet ==
                Set(SPLIT_FOR_JOIN, REPLICATED_FOR_JOIN),
                s"aqe=$aqe, $view: one side spreads and the cached side repeats:\n$plan")
            } else {
              assert(gpes.size == 2 && gpes.forall(_.ungroupingOrigin.isEmpty),
                s"aqe=$aqe, $view: both sides group instead of spreading:\n$plan")
            }
          }
        }
      }
    }
  }

  test("SPARK-63362: partial clustering does not replicate a cached nondeterministic side") {
    // `SparkPlan.deterministic` does not look into the plan a cached scan reads. Where the cache
    // misses, every task that holds a copy of the replicated side runs that plan itself, so the
    // copies can disagree like those of an uncached side.
    withUserDefinedFunction("keep_in_first_task" -> true) {
      spark.udf.register("keep_in_first_task",
        udf(() => TaskContext.get().partitionId() == 0).asNondeterministic())
      withSQLConf(
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
        withTable(s"testcat.ns.$items", s"testcat.ns.$purchases") {
          createTable(items, itemsColumns, Array(identity("id")))
          sql(s"INSERT INTO testcat.ns.$items VALUES " +
              s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp))")
          createTable(purchases, purchasesColumns, Array(identity("item_id")))
          sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
              (1 to 8).map(i => s"(1, $i.0, cast('2020-01-01' as timestamp))").mkString(", "))

          // Cached lazily: the first join's own tasks fill the cache.
          val cachedItems = sql(s"SELECT id FROM testcat.ns.$items WHERE keep_in_first_task()")
          cachedItems.cache()
          // The deterministic control: a cached side that may repeat still does.
          val cachedAllItems = sql(s"SELECT id FROM testcat.ns.$items")
          cachedAllItems.cache()
          try {
            cachedItems.createOrReplaceTempView("cached_items")
            cachedAllItems.createOrReplaceTempView("cached_all_items")
            checkCachedJoins(Seq("cached_items" -> false, "cached_all_items" -> true))
          } finally {
            cachedItems.unpersist()
            cachedAllItems.unpersist()
            spark.catalog.dropTempView("cached_items")
            spark.catalog.dropTempView("cached_all_items")
          }
        }
      }
    }
  }

  test("SPARK-63362: partial clustering does not replicate a cached adaptive nondeterministic " +
      "side") {
    // A cached plan built adaptively is an `AdaptiveSparkPlanExec`, a leaf. Once that plan is
    // final, the scan over the cache reports the keyed partitioning of its result stage, so the
    // scan can be picked to replicate, and on a cache miss every copy runs the plan again.
    withUserDefinedFunction("keep_in_first_task" -> true) {
      spark.udf.register("keep_in_first_task",
        udf(() => TaskContext.get().partitionId() == 0).asNondeterministic())
      withSQLConf(
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
        withTable(s"testcat.ns.$items", s"testcat.ns.$purchases") {
          createTable(items, itemsColumns, Array(identity("id")))
          sql(s"INSERT INTO testcat.ns.$items VALUES " +
              s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp))")
          createTable(purchases, purchasesColumns, Array(identity("item_id")))
          sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
              (1 to 8).map(i => s"(1, $i.0, cast('2020-01-01' as timestamp))").mkString(", "))

          def cacheAdaptively(query: String): Dataset[Row] = withSQLConf(
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
              SQLConf.ADAPTIVE_EXECUTION_FORCE_APPLY.key -> "true") {
            val df = sql(query)
            df.cache()
            df.count()
            df
          }
          val cachedItems =
            cacheAdaptively(s"SELECT id FROM testcat.ns.$items WHERE keep_in_first_task()")
          // The deterministic control: a cached side that may repeat still does.
          val cachedAllItems = cacheAdaptively(s"SELECT id FROM testcat.ns.$items")
          try {
            Seq(cachedItems, cachedAllItems).foreach { df =>
              val cached = spark.sharedState.cacheManager.lookupCachedData(df).get
              cached.cachedRepresentation.cachedPlan match {
                case adaptive: AdaptiveSparkPlanExec =>
                  assert(adaptive.isFinalPlan, s"the cached plan is final:\n$adaptive")
                case other => fail(s"the cached plan runs adaptively:\n$other")
              }
            }
            cachedItems.createOrReplaceTempView("cached_items")
            cachedAllItems.createOrReplaceTempView("cached_all_items")
            checkCachedJoins(Seq("cached_items" -> false, "cached_all_items" -> true))
          } finally {
            cachedItems.unpersist()
            cachedAllItems.unpersist()
            spark.catalog.dropTempView("cached_items")
            spark.catalog.dropTempView("cached_all_items")
          }
        }
      }
    }
  }

  test("partitioned join: exact distribution (same number of buckets) from both sides") {
    val customers_partitions = Array(bucket(4, "customer_id"))
    val orders_partitions = Array(bucket(4, "customer_id"))

    testWithCustomersAndOrders(customers_partitions, orders_partitions, 0, 1)
  }

  test("partitioned join: number of buckets mismatch should trigger shuffle") {
    val customers_partitions = Array(bucket(4, "customer_id"))
    val orders_partitions = Array(bucket(2, "customer_id"))

    // should shuffle both sides when number of buckets are not the same
    testWithCustomersAndOrders(customers_partitions, orders_partitions, 2, 0)
  }

  test("partitioned join: only one side reports partitioning") {
    val customers_partitions = Array(bucket(4, "customer_id"))

    testWithCustomersAndOrders(customers_partitions, Array.empty, 2, 0)
  }

  private val details: String = "details"
  private val detailsColumns: Array[Column] = Array(
    Column.create("item_id", LongType),
    Column.create("description", StringType),
    Column.create("updated", TimestampType))

  test("SPARK-48655: group by on partition keys should not introduce additional shuffle") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val df = sql(s"SELECT MAX(price) AS res FROM testcat.ns.$items GROUP BY id")
    val shuffles = collectAllShuffles(df.queryExecution.executedPlan)
    assert(shuffles.isEmpty,
      "should not contain shuffle when grouping by partition values")
    val groupPartitions = collectAllGroupPartitions(df.queryExecution.executedPlan)
    assert(groupPartitions.size == 1,
      "should contain group partitions when grouping by partition values")

    checkAnswer(df.sort("res"), Seq(Row(10.0), Row(15.5), Row(41.0)))
  }

  test("SPARK-48655: order by on partition keys should not introduce additional shuffle") {
    val items_partitions = Array(identity("price"), identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      s"(1, 'aa', 41.0, cast('2020-01-02' as timestamp)), " +
      s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
      s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp)), " +
      s"(null, 'cc', 15.5, cast('2020-02-01' as timestamp)), " +
      s"(3, 'cc', null, cast('2020-02-01' as timestamp))")

    Seq(true, false).foreach { sortingEnabled =>
      withSQLConf(SQLConf.V2_BUCKETING_SORTING_ENABLED.key -> sortingEnabled.toString) {

        def verifyShuffle(cmd: String, answer: Seq[Row], expectedGroupPartitions: Int): Unit = {
          val df = sql(cmd)
          if (sortingEnabled) {
            assert(collectAllShuffles(df.queryExecution.executedPlan).isEmpty,
              "should contain no shuffle when sorting by partition values")
            assert(collectAllGroupPartitions(df.queryExecution.executedPlan).size ==
              expectedGroupPartitions,
              "should contain partition grouping when sorting by partition values")
          } else {
            assert(collectAllShuffles(df.queryExecution.executedPlan).size == 1,
              "should contain one shuffle when optimization is disabled")
            assert(collectAllGroupPartitions(df.queryExecution.executedPlan).isEmpty,
              "should contain no partition grouping when optimization is disabled")
          }
          checkAnswer(df, answer)
        }: Unit

        verifyShuffle(
          s"SELECT price, id FROM testcat.ns.$items ORDER BY price ASC, id ASC",
          // Default ordering of partitions matches requested ordering so we don't expect any
          // shuffles or group partitions
          Seq(Row(null, 3), Row(10.0, 2), Row(15.5, null),
            Row(15.5, 3), Row(40.0, 1), Row(41.0, 1)), 0)

        verifyShuffle(
          s"SELECT price, id FROM testcat.ns.$items " +
            s"ORDER BY price ASC NULLS LAST, id ASC NULLS LAST",
          Seq(Row(10.0, 2), Row(15.5, 3), Row(15.5, null),
            Row(40.0, 1), Row(41.0, 1), Row(null, 3)), 1)

        verifyShuffle(
          s"SELECT price, id FROM testcat.ns.$items ORDER BY price DESC, id ASC",
          Seq(Row(41.0, 1), Row(40.0, 1), Row(15.5, null),
            Row(15.5, 3), Row(10.0, 2), Row(null, 3)), 1)

        verifyShuffle(
          s"SELECT price, id FROM testcat.ns.$items ORDER BY price DESC, id DESC",
          Seq(Row(41.0, 1), Row(40.0, 1), Row(15.5, 3),
            Row(15.5, null), Row(10.0, 2), Row(null, 3)), 1)

        verifyShuffle(
          s"SELECT price, id FROM testcat.ns.$items " +
            s"ORDER BY price DESC NULLS FIRST, id DESC NULLS FIRST",
          Seq(Row(null, 3), Row(41.0, 1), Row(40.0, 1),
            Row(15.5, null), Row(15.5, 3), Row(10.0, 2)), 1);
      }
    }
  }

  test("SPARK-49179: Fix v2 multi bucketed inner joins throw AssertionError") {
    val cols = Array(
      Column.create("id", LongType),
      Column.create("name", StringType))
    val buckets = Array(bucket(8, "id"))

    withTable("t1", "t2", "t3") {
      Seq("t1", "t2", "t3").foreach { t =>
        createTable(t, cols, buckets)
        sql(s"INSERT INTO testcat.ns.$t VALUES (1, 'aa'), (2, 'bb'), (3, 'cc')")
      }
      val df = sql(
        """
          |SELECT t1.id, t2.id, t3.name FROM testcat.ns.t1
          |JOIN testcat.ns.t2 ON t1.id = t2.id
          |JOIN testcat.ns.t3 ON t1.id = t3.id
          |""".stripMargin)
      checkAnswer(df, Seq(Row(1, 1, "aa"), Row(2, 2, "bb"), Row(3, 3, "cc")))
      assert(collectShuffles(df.queryExecution.executedPlan).isEmpty)
      assert(collectGroupPartitions(df.queryExecution.executedPlan).isEmpty)
    }
  }

  test("SPARK-59045: compatible identity and bucket transforms reduce data type") {
    // `identity(id)` reports a Long partition key while `bucket(4, id)` reports an Integer one.
    // The identity->bucket reducer maps the Long keys to Integer; the GroupPartitionsExec output
    // partitioning must report the reduced (Integer) expression, not the original Long identity,
    // so downstream consumers see the keys' real type: another join can reduce onto the reported
    // transform, and a reduced layout can serve as another child's shuffle target only when the
    // expressions describe the keys.
    val cols = Array(
      Column.create("id", LongType),
      Column.create("data", StringType))
    createTable("t1", cols, Array(identity("id")))
    sql("INSERT INTO testcat.ns.t1 VALUES (1, 'a'), (2, 'b'), (3, 'c')")

    createTable("t2", cols, Array(bucket(4, "id")))
    sql("INSERT INTO testcat.ns.t2 VALUES (1, 'x'), (2, 'y'), (3, 'z')")

    val df = sql(
      "SELECT t1.id, t1.data, t2.data FROM testcat.ns.t1 JOIN testcat.ns.t2 ON t1.id = t2.id")

    withSQLConf(
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      checkAnswer(df, Seq(Row(1, "a", "x"), Row(2, "b", "y"), Row(3, "c", "z")))
      assert(collectShuffles(df.queryExecution.executedPlan).isEmpty,
        "storage-partitioned join should not shuffle")
    }
  }

  test("SPARK-59045: compatible transforms reduce multiple times") {
    // t1 is partitioned by identity(id) (Long), t2 by bucket(4, id), t3 by bucket(2, id). The
    // first join reduces t1 to bucket(4, id) (data type changes), and the second join reduces the
    // result to bucket(2, id). The reduced expression reported by the first join must remain a
    // ReducibleFunction so the second reduction can be computed.
    // This test deliberately leaves `V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS` off: both
    // joins use the whole partition key, and without the config the failure on base is exercised
    // through the second, independent trigger (`reduceKeys` at the second join) instead of
    // `createShuffleSpec` -> `toGrouped`.
    val cols = Array(Column.create("id", LongType), Column.create("data", StringType))
    createTable("t1", cols, Array(identity("id")))
    createTable("t2", cols, Array(bucket(4, "id")))
    createTable("t3", cols, Array(bucket(2, "id")))
    sql("INSERT INTO testcat.ns.t1 VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    sql("INSERT INTO testcat.ns.t2 VALUES (1, 'x'), (2, 'y'), (3, 'z')")
    sql("INSERT INTO testcat.ns.t3 VALUES (1, 'p'), (2, 'q'), (3, 'r')")

    val df = sql(
      "SELECT t1.id, t1.data, t2.data, t3.data FROM testcat.ns.t1 " +
        "JOIN testcat.ns.t2 ON t1.id = t2.id JOIN testcat.ns.t3 ON t1.id = t3.id")

    withSQLConf(
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      checkAnswer(df, Seq(
        Row(1, "a", "x", "p"), Row(2, "b", "y", "q"), Row(3, "c", "z", "r")))
      assert(collectShuffles(df.queryExecution.executedPlan).isEmpty,
        "storage-partitioned join should not shuffle")
    }
  }

  test("SPARK-62858: a self-reducing function is not reduced when the join may reduce keys") {
    // The same pair as the SPARK-59234 test below, with partial clustering off, so the join may
    // reduce keys. `readsAsItStands` admits the pair, and `reducersBothWays` asks the connector
    // for no reducer, so neither side merges keys by the self-reducer. t2 holds key 5, which t1
    // does not, so the key lists differ and the push branch, which asks for the reducers, runs.
    withFunction(SelfReduceFunction) {
      val cols = Array(Column.create("id", LongType), Column.create("data", StringType))
      createTable("t1", cols, Array(Expressions.apply("self_reduce", Expressions.column("id"))))
      sql("INSERT INTO testcat.ns.t1 VALUES (0, 'a'), (0, 'e'), (1, 'b'), (2, 'c'), (3, 'd')")
      createTable("t2", cols, Array(Expressions.apply("self_reduce", Expressions.column("id"))))
      sql("INSERT INTO testcat.ns.t2 VALUES (0, 'w'), (1, 'x'), (2, 'y'), (3, 'z'), (5, 'v')")
      Seq("false", "true").foreach { aqe =>
        withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "false",
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false") {
          val df = sql("SELECT t1.id FROM testcat.ns.t1 JOIN testcat.ns.t2 ON t1.id = t2.id")
          checkAnswer(df, Seq(Row(0L), Row(0L), Row(1L), Row(2L), Row(3L)))
          val plan = df.queryExecution.executedPlan
          assert(collectShuffles(plan).isEmpty, s"AQE $aqe:\n$plan")
          val groupings = collectGroupPartitions(plan)
          assert(groupings.size == 2 && groupings.forall(_.reducers.isEmpty), s"AQE $aqe:\n$plan")
        }
      }
    }
  }

  test("SPARK-59234: a self-reducing function is not reduced under partial clustering") {
    // self_reduce(id) is a transform that reduces itself. The join is a same-function pair, which
    // `areKeysCompatible` admits, and `V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS` is on so partial
    // clustering is the only reason `canReduceKeys` is false. `reducersBothWays` then returns none
    // (SPARK-59234), so the join stays on the raw keys with no merging to miscount. t1 holds key 0
    // twice, so partial clustering really spreads it across two slots (`SPLIT_FOR_JOIN`) while t2
    // repeats it (`REPLICATED_FOR_JOIN`). Assert that, plus correct rows, no shuffle, and that
    // neither side reduced. If a change brought the reducer back, the merged keys would overflow
    // the spread side's groups and trip the fail-fast guard.
    withFunction(SelfReduceFunction) {
      val cols = Array(Column.create("id", LongType), Column.create("data", StringType))
      createTable("t1", cols, Array(Expressions.apply("self_reduce", Expressions.column("id"))))
      sql("INSERT INTO testcat.ns.t1 VALUES (0, 'a'), (0, 'e'), (1, 'b'), (2, 'c'), (3, 'd')")
      createTable("t2", cols, Array(Expressions.apply("self_reduce", Expressions.column("id"))))
      sql("INSERT INTO testcat.ns.t2 VALUES (0, 'w'), (1, 'x'), (2, 'y'), (3, 'z')")
      val df = sql(
        "SELECT t1.id FROM testcat.ns.t1 JOIN testcat.ns.t2 ON t1.id = t2.id")
      withSQLConf(
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true") {
        checkAnswer(df, Seq(Row(0L), Row(0L), Row(1L), Row(2L), Row(3L)))
        val plan = stripAQEPlan(df.queryExecution.executedPlan)
        assert(collectShuffles(plan).isEmpty,
          "storage-partitioned join should be kept, not shuffled")
        val gpes = collectGroupPartitions(plan)
        assert(gpes.flatMap(_.ungroupingOrigin).toSet == Set(SPLIT_FOR_JOIN, REPLICATED_FOR_JOIN),
          s"one side spreads and the other repeats:\n$plan")
        assert(gpes.forall(_.reducers.isEmpty),
          s"a same-function pair is admitted without reducing under partial clustering:\n$plan")
        assert(gpes.map(_.outputPartitioning.numPartitions) == Seq(5, 5),
          s"key 0 gets two slots on both sides:\n$plan")
        val joins = collect(plan) { case smj: SortMergeJoinExec => smj }
        assert(joins.size == 1 && ValidateRequirements.validate(joins.head),
          s"the pair holds up:\n$plan")
      }
    }
  }

  test("SPARK-59045: reduced expression is retargeted per KeyedPartitioning") {
    // A chained SPJ's output partitioning reports one `KeyedPartitioning` per join side, but the
    // reduced expression is derived from the one member `checkKeyGroupCompatible` paired this side
    // on. Re-targeting it at each `KeyedPartitioning`'s own key attribute keeps the other sides'
    // partitionings intact - otherwise a GROUP BY on the other side's key no longer sees a
    // partitioning on it and the query shuffles (0 shuffles on base and here, 1 if the use-site
    // re-targeting is dropped).
    val cols = Array(Column.create("id", LongType), Column.create("data", StringType))
    createTable("b16", cols, Array(bucket(16, "id")))
    createTable("b8", cols, Array(bucket(8, "id")))
    createTable("b4", cols, Array(bucket(4, "id")))
    val values = (0 until 16).map(i => s"($i, 'v$i')").mkString(", ")
    Seq("b16", "b8", "b4").foreach(t => sql(s"INSERT INTO testcat.ns.$t VALUES $values"))

    val df = sql(
      "SELECT b8.id, count(*) FROM testcat.ns.b16 " +
        "JOIN testcat.ns.b8 ON b16.id = b8.id JOIN testcat.ns.b4 ON b16.id = b4.id " +
        "GROUP BY b8.id")

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      checkAnswer(df, (0 until 16).map(i => Row(i.toLong, 1L)))
      assert(collectShuffles(df.queryExecution.executedPlan).isEmpty,
        "storage-partitioned join should not shuffle")
    }
  }

  test("SPARK-59045: compatible transforms reduce data type with subset join keys") {
    // The join is on `id`, a subset of the partition keys `[identity(dt), identity(id)]` and
    // `[identity(dt), bucket(2, id)]`. The identity(id) side is reduced to bucket(2, id), whose
    // data type differs, while the dt partition key is projected away.
    val cols = Array(
      Column.create("id", LongType),
      Column.create("dt", StringType),
      Column.create("data", StringType))
    createTable("t1", cols, Array(identity("dt"), identity("id")))
    createTable("t2", cols, Array(identity("dt"), bucket(2, "id")))
    sql("INSERT INTO testcat.ns.t1 VALUES (1, '2020', 'a'), (2, '2020', 'b'), (3, '2021', 'c')")
    sql("INSERT INTO testcat.ns.t2 VALUES (1, '2020', 'x'), (2, '2020', 'y'), (3, '2021', 'z')")

    val df = sql(
      "SELECT t1.id, t1.dt, t1.data, t2.dt, t2.data FROM testcat.ns.t1 " +
        "JOIN testcat.ns.t2 ON t1.id = t2.id")

    withSQLConf(
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      checkAnswer(df, Seq(
        Row(1, "2020", "a", "2020", "x"), Row(2, "2020", "b", "2020", "y"),
        Row(3, "2021", "c", "2021", "z")))
      assert(collectShuffles(df.queryExecution.executedPlan).isEmpty,
        "storage-partitioned join should not shuffle")
    }
  }

  test("SPARK-59045: canonicalization normalizes the reduced expressions") {
    // `KeyReducer` is a plain case class, not an `Expression`, so plan canonicalization does not
    // normalize the exprIds inside it. Two structurally identical `GroupPartitionsExec`s with
    // value-equal reducers must still compare equal after canonicalization, or exchange/subquery
    // reuse silently stops deduplicating their subtrees. The reduced expression is the other join
    // side's transform, so it references an attribute this node's child does not output; the
    // identity reducer's transform references this side's own key.
    val a1 = AttributeReference("id", LongType, nullable = true)().withExprId(ExprId(1))
    val a2 = AttributeReference("id", LongType, nullable = true)().withExprId(ExprId(2))
    val o1 = AttributeReference("oid", LongType, nullable = true)().withExprId(ExprId(11))
    val o2 = AttributeReference("oid", LongType, nullable = true)().withExprId(ExprId(12))
    def groupPartitions(
        attr: AttributeReference,
        otherAttr: AttributeReference,
        reducer: Reducer[_, _]): GroupPartitionsExec = {
      // A `GroupPartitionsExec` is only built over a child that reports a `KeyedPartitioning`,
      // and it derives its grouping from that child at construction, so the scan is wrapped in
      // one. The key list is empty, which keeps the grouping trivial: this test is about the
      // reducers' exprIds, not about what the node does to any partition.
      val child = ShuffleExchangeExec(
        KeyedPartitioning(Seq(attr), Nil),
        new LocalTableScanExec(Seq(attr), Nil, None, false))
      val reduced = bucketTransform(BucketFunction, 2, otherAttr)
      GroupPartitionsExec(child,
        reducers = Some(Seq(Some(physical.KeyReducer(reducer, reduced)))))
    }
    // A value-equal reducer, with the reduced expression over the other side's attribute.
    assert(groupPartitions(a1, o1, BucketReducer(2)).canonicalized ==
      groupPartitions(a2, o2, BucketReducer(2)).canonicalized)
    // The identity-derived reducer, whose transform is over this side's own attribute.
    assert(groupPartitions(a1, o1, physical.IdentityReducer(
        bucketTransform(BucketFunction, 2, a1))).canonicalized ==
      groupPartitions(a2, o2, physical.IdentityReducer(
        bucketTransform(BucketFunction, 2, a2))).canonicalized)
    // Structurally different reducers stay unequal after canonicalization.
    assert(groupPartitions(a1, o1, BucketReducer(2)).canonicalized !=
      groupPartitions(a2, o2, BucketReducer(3)).canonicalized)

    // A multi-key partitioning with a mixed reducer sequence (identity keys are not reducible):
    // the normalization is per position, and the None entries pass through untouched.
    val dt1 = AttributeReference("dt", StringType, nullable = true)().withExprId(ExprId(21))
    val dt2 = AttributeReference("dt", StringType, nullable = true)().withExprId(ExprId(22))
    def mixedKeyGroupPartitions(
        attr: AttributeReference,
        dt: AttributeReference,
        otherAttr: AttributeReference): GroupPartitionsExec = {
      val child = ShuffleExchangeExec(
        KeyedPartitioning(Seq(attr, dt), Nil),
        new LocalTableScanExec(Seq(attr, dt), Nil, None, false))
      val reduced = bucketTransform(BucketFunction, 2, otherAttr)
      GroupPartitionsExec(child,
        reducers = Some(Seq(None, Some(physical.KeyReducer(BucketReducer(2), reduced)))))
    }
    assert(mixedKeyGroupPartitions(a1, dt1, o1).canonicalized ==
      mixedKeyGroupPartitions(a2, dt2, o2).canonicalized)
  }

  test("SPARK-50593: a literal as-of join key lays a side out on a transform layout") {
    // An as-of join keeps an `ON i.id = 1` as an equi-join key, so `purchases` is shuffled onto
    // `bucket(8, 1)`: the literal is in the column's place, and the count stays the parameter.
    createTable(items, itemsColumns, Array(bucket(8, "id")))
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-02' as timestamp)), " +
      "(1, 'ab', 41.0, cast('2020-01-15' as timestamp)), " +
      "(2, 'bb', 10.0, cast('2020-01-02' as timestamp))")
    createTable(purchases, purchasesColumns, Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 42.0, cast('2020-01-01' as timestamp)), (3, 19.5, cast('2020-01-14' as timestamp))")
    Seq(true, false).foreach { adaptive =>
      withSQLConf(
          SQLConf.SQL_ASOF_JOIN_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString) {
        def asOf(on: String): DataFrame = sql(
          s"""SELECT i.id, i.name, p.price FROM testcat.ns.$items i
             |LEFT ASOF JOIN testcat.ns.$purchases p
             |  MATCH_CONDITION (i.arrive_time >= p.time)
             |  ON $on""".stripMargin)
        def shuffles(df: DataFrame): Int = {
          df.collect()
          collect(stripAQEPlan(df.queryExecution.executedPlan)) {
            case s: ShuffleExchangeLike => s
          }.size
        }
        def laidOutOn(df: DataFrame): Seq[KeyedPartitioning] =
          collect(stripAQEPlan(df.queryExecution.executedPlan)) {
            case s: ShuffleExchangeLike => s.outputPartitioning
          }.collect { case k: KeyedPartitioning => k }
        val literal = asOf("i.id = 1")
        checkAnswer(literal, Seq(Row(1, "aa", 42.0), Row(1, "ab", 19.5), Row(2, "bb", null)))
        assert(shuffles(literal) == 1, "purchases is shuffled onto the bucket layout")
        val layout = laidOutOn(literal).flatMap(_.expressions)
        assert(layout.map { case t: TransformExpression => t.columnSlots }
          .forall(_.forall(_.isInstanceOf[Literal])) && layout.size == 1, layout)
        // A position that also has a key reading a column is rebuilt over that one, so only
        // `purchases` is shuffled, onto the bucket layout.
        val both = asOf("i.id = p.item_id AND i.id = 1")
        checkAnswer(both, Seq(Row(1, "aa", 42.0), Row(1, "ab", 42.0), Row(2, "bb", null)))
        assert(shuffles(both) == 1, "purchases is shuffled onto the bucket layout")
        val bothLayout = laidOutOn(both).flatMap(_.expressions)
        assert(bothLayout.nonEmpty && bothLayout.forall(_.references.nonEmpty), bothLayout)
        // With the literal first, the position is still rebuilt over the key that reads a column.
        val reversed = asOf("i.id = 1 AND i.id = p.item_id")
        checkAnswer(reversed, Seq(Row(1, "aa", 42.0), Row(1, "ab", 42.0), Row(2, "bb", null)))
        assert(shuffles(reversed) == 1, "purchases is shuffled onto the bucket layout")
        val reversedLayout = laidOutOn(reversed).flatMap(_.expressions)
        assert(reversedLayout.nonEmpty && reversedLayout.forall(_.references.nonEmpty),
          reversedLayout)
        // A scalar subquery key, which reads no column either, is a column argument too, so
        // `purchases` is shuffled onto `bucket(8, <subquery>)`.
        val subquery = asOf(s"i.id = (SELECT min(item_id) FROM testcat.ns.$purchases)")
        checkAnswer(subquery, Seq(Row(1, "aa", 42.0), Row(1, "ab", 19.5), Row(2, "bb", null)))
        assert(shuffles(subquery) == 1, "purchases is shuffled onto the bucket layout")
      }
    }
  }

  test("SPARK-50593: a scalar subquery as-of key shuffles a side onto a transform layout") {
    // The subquery reads no column, and it is the column argument of the transform rebuilt over
    // it, as a literal key would be, so only `rr` is shuffled, onto `ll`'s layout.
    // `flip_low_bit(id)` takes no literal parameter, so its rebuilt form has none at all.
    withFunction(FlipLowBitFunction) {
      val cols = Array(Column.create("id", LongType), Column.create("ts", TimestampType))
      createTable("ll", cols,
        Array(Expressions.apply("flip_low_bit", Expressions.column("id"))))
      sql("INSERT INTO testcat.ns.ll VALUES " +
        "(0, timestamp'2020-01-02 00:00:00'), (1, timestamp'2020-01-03 00:00:00')")
      createTable("rr", cols, Array.empty)
      sql("INSERT INTO testcat.ns.rr VALUES " +
        "(0, timestamp'2020-01-01 00:00:00'), (5, timestamp'2020-01-05 00:00:00')")
      Seq("false", "true").foreach { aqe =>
        withSQLConf(
            SQLConf.SQL_ASOF_JOIN_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
            SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
          val df = sql(
            """SELECT l.id, r.id FROM testcat.ns.ll l
              |LEFT ASOF JOIN testcat.ns.rr r
              |  MATCH_CONDITION (l.ts >= r.ts)
              |  ON l.id = (SELECT min(id) FROM testcat.ns.rr)""".stripMargin)
          checkAnswer(df, Seq(Row(0L, 0L), Row(1L, null)))
          val shuffles = collect(stripAQEPlan(df.queryExecution.executedPlan)) {
            case s: ShuffleExchangeLike => s
          }
          assert(shuffles.size == 1, s"AQE $aqe: rr is shuffled onto ll's layout:\n" +
            df.queryExecution.executedPlan)
          // A key that reads a column is preferred where the position has one, whatever its
          // order, so `rr` is not laid out on the subquery's constant.
          val both = sql(
            """SELECT l.id, r.id FROM testcat.ns.ll l
              |LEFT ASOF JOIN testcat.ns.rr r
              |  MATCH_CONDITION (l.ts >= r.ts)
              |  ON l.id = (SELECT min(id) FROM testcat.ns.rr) AND l.id = r.id""".stripMargin)
          checkAnswer(both, Seq(Row(0L, 0L), Row(1L, null)))
          val keyed = collect(stripAQEPlan(both.queryExecution.executedPlan)) {
            case s: ShuffleExchangeLike => s.outputPartitioning
          }.collect { case k: KeyedPartitioning => k }
          assert(keyed.size == 1 && keyed.head.expressions.forall(_.references.nonEmpty),
            s"AQE $aqe:\n${both.queryExecution.executedPlan}")
        }
      }
      // A foldable key, here `1 + 0` with constant folding off, is a column argument too, so `rr`
      // is shuffled onto `ll`'s layout.
      Seq("false", "true").foreach { aqe =>
        withSQLConf(
            SQLConf.SQL_ASOF_JOIN_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
            SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
            SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
              "org.apache.spark.sql.catalyst.optimizer.ConstantFolding") {
          val folded = sql(
            """SELECT l.id, r.id FROM testcat.ns.ll l
              |LEFT ASOF JOIN testcat.ns.rr r
              |  MATCH_CONDITION (l.ts >= r.ts)
              |  ON l.id = 1 + 0""".stripMargin)
          checkAnswer(folded, Seq(Row(0L, null), Row(1L, 0L)))
          val shuffles = collect(stripAQEPlan(folded.queryExecution.executedPlan)) {
            case s: ShuffleExchangeLike => s
          }
          assert(shuffles.size == 1, s"AQE $aqe: rr is shuffled onto ll's layout:\n" +
            folded.queryExecution.executedPlan)
        }
      }
    }
  }

  test("SPARK-50593: a literal as-of join key does not lay a side out on a constant") {
    // An identity position takes the key that reads a column where it has one, whichever order
    // the keys come in, so `purchases` is not laid out on the literal and sent to one task.
    // Where the literal is the only key, the side is laid out on it; a reducing join
    // above it then rebuilds the reduced transform over the literal there.
    createTable(items, itemsColumns, Array(identity("id")))
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-02' as timestamp)), " +
      "(1, 'ab', 41.0, cast('2020-01-15' as timestamp)), " +
      "(2, 'bb', 10.0, cast('2020-01-02' as timestamp))")
    createTable(purchases, purchasesColumns, Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 42.0, cast('2020-01-01' as timestamp)), (3, 19.5, cast('2020-01-14' as timestamp))")
    createTable("b4", itemsColumns, Array(bucket(4, "id")))
    sql("INSERT INTO testcat.ns.b4 VALUES " +
      "(1, 'x', 1.0, cast('2020-01-01' as timestamp)), " +
      "(2, 'y', 2.0, cast('2020-01-01' as timestamp))")
    Seq(true, false).foreach { adaptive =>
      withSQLConf(
          SQLConf.SQL_ASOF_JOIN_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString) {
        def shuffledOn(on: String): Seq[org.apache.spark.sql.catalyst.expressions.Expression] = {
          val df = sql(
            s"""SELECT i.id, i.name, p.price FROM testcat.ns.$items i
               |LEFT ASOF JOIN testcat.ns.$purchases p
               |  MATCH_CONDITION (i.arrive_time >= p.time)
               |  ON $on""".stripMargin)
          checkAnswer(df, Seq(Row(1, "aa", 42.0), Row(1, "ab", 42.0), Row(2, "bb", null)))
          collect(stripAQEPlan(df.queryExecution.executedPlan)) {
            case s: ShuffleExchangeLike => s.outputPartitioning
          }.collect { case k: KeyedPartitioning => k.expressions }.flatten
        }
        Seq("i.id = 1 AND i.id = p.item_id", "i.id = p.item_id AND i.id = 1").foreach { on =>
          val keys = shuffledOn(on)
          assert(keys.nonEmpty && keys.forall(_.references.nonEmpty),
            s"adaptive=$adaptive ON $on: purchases is laid out on $keys")
        }
        withSQLConf(
            SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
            SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
              ("org.apache.spark.sql.catalyst.optimizer.PushPredicateThroughJoin," +
                "org.apache.spark.sql.catalyst.optimizer.PushDownPredicates")) {
          val reduced = sql(
            s"""SELECT x.id, x.name, x.pprice, b.name FROM (
               |  SELECT i.id, i.name, p.price AS pprice FROM testcat.ns.$items i
               |  ASOF JOIN testcat.ns.$purchases p
               |    MATCH_CONDITION (i.arrive_time >= p.time) ON i.id = 1) x
               |JOIN testcat.ns.b4 b ON x.id = b.id""".stripMargin)
          checkAnswer(reduced, Seq(Row(1, "aa", 42.0, "x"), Row(1, "ab", 19.5, "x")))
          // The as-of side is laid out on the literal, so one shuffle remains.
          assert(collect(stripAQEPlan(reduced.queryExecution.executedPlan)) {
            case s: ShuffleExchangeLike => s
          }.size == 1, reduced.queryExecution.executedPlan)
        }
      }
    }
  }

  test("SPARK-50593: a transform-argument layout takes the key that reads a column") {
    // `tb2` is shuffled onto `ta2`'s `bucket(12, k)` through `x + y`, so the join reports
    // `bucket(12, x + y)`, and the as-of join lays `q2` out on it through the transform-argument
    // template. That position takes the key that reads a column, whichever order the keys come
    // in, not the literal, which would put every row that reaches the exchange in one partition.
    createTable("ta2", Array(Column.create("k", LongType), Column.create("ts", TimestampType)),
      Array(bucket(12, "k")))
    sql("INSERT INTO testcat.ns.ta2 VALUES (1, timestamp'2020-01-02 00:00:00'), " +
      "(2, timestamp'2020-01-02 00:00:00'), (3, timestamp'2020-01-03 00:00:00'), " +
      "(4, timestamp'2020-01-04 00:00:00')")
    createTable("tb2", Array(Column.create("x", LongType), Column.create("y", LongType),
      Column.create("ts", TimestampType)), Array.empty)
    sql("INSERT INTO testcat.ns.tb2 VALUES (0, 1, timestamp'2020-01-05 00:00:00'), " +
      "(1, 1, timestamp'2020-01-05 00:00:00'), (2, 2, timestamp'2020-01-05 00:00:00'), " +
      "(1, 0, timestamp'2020-01-05 00:00:00'), (3, 0, timestamp'2020-01-05 00:00:00')")
    createTable("q2", Array(Column.create("id", LongType), Column.create("ts", TimestampType)),
      Array.empty)
    sql("INSERT INTO testcat.ns.q2 VALUES (1, timestamp'2020-01-01 00:00:00'), " +
      "(2, timestamp'2020-01-01 00:00:00'), (4, timestamp'2020-01-01 00:00:00')")
    Seq("false", "true").foreach { aqe =>
      withSQLConf(
          SQLConf.SQL_ASOF_JOIN_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
        Seq("l.x + l.y = 1 AND l.x + l.y = q.id", "l.x + l.y = q.id AND l.x + l.y = 1").foreach {
          on =>
            val df = sql(
              s"""SELECT l.x, l.y, q.id FROM (
                 |  SELECT b.x, b.y, b.ts FROM testcat.ns.ta2 a
                 |  JOIN testcat.ns.tb2 b ON a.k = b.x + b.y) l
                 |LEFT ASOF JOIN testcat.ns.q2 q MATCH_CONDITION (l.ts >= q.ts)
                 |  ON $on""".stripMargin)
            checkAnswer(df, Seq(Row(0L, 1L, 1L), Row(1L, 0L, 1L), Row(1L, 1L, null),
              Row(2L, 2L, null), Row(3L, 0L, null)))
            val laidOut = collect(stripAQEPlan(df.queryExecution.executedPlan)) {
              case s: ShuffleExchangeLike => s.outputPartitioning
            }.collect { case k: KeyedPartitioning => k.expressions }.flatten
            assert(laidOut.size == 2 && laidOut.forall(_.references.nonEmpty),
              s"AQE $aqe ON $on: $laidOut")
        }
      }
    }
  }

  test("SPARK-50593: a reducing join keeps a member laid out on a literal") {
    // The inner as-of join lays `purchases` out on the literal of `ON i.id = 1`, and the join with
    // `b4` above reduces both sides onto `bucket(4, _)`, rebuilding the reduced transform over the
    // literal. The top as-of join `ON 1 = c.id` reuses that layout, as on master.
    createTable(items, itemsColumns, Array(identity("id")))
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-02' as timestamp)), " +
      "(1, 'ab', 41.0, cast('2020-01-15' as timestamp)), " +
      "(2, 'bb', 10.0, cast('2020-01-02' as timestamp))")
    createTable(purchases, purchasesColumns, Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 42.0, cast('2020-01-01' as timestamp)), (3, 19.5, cast('2020-01-14' as timestamp))")
    Seq("b4", "c4").foreach { table =>
      createTable(table, itemsColumns, Array(bucket(4, "id")))
      sql(s"INSERT INTO testcat.ns.$table VALUES " +
        "(1, 'aa', 1.0, cast('2019-01-01' as timestamp)), " +
        "(2, 'q', 2.0, cast('2019-01-01' as timestamp))")
    }
    Seq(true, false).foreach { adaptive =>
      withSQLConf(
          SQLConf.SQL_ASOF_JOIN_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
          SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
            ("org.apache.spark.sql.catalyst.optimizer.PushPredicateThroughJoin," +
              "org.apache.spark.sql.catalyst.optimizer.PushDownPredicates")) {
        val df = sql(
          s"""SELECT y.id, y.name, c.name FROM (
             |  SELECT x.id, x.name, x.arrive_time FROM (
             |    SELECT i.id, i.name, i.arrive_time FROM testcat.ns.$items i
             |    ASOF JOIN testcat.ns.$purchases p
             |      MATCH_CONDITION (i.arrive_time >= p.time) ON i.id = 1) x
             |  JOIN testcat.ns.b4 b ON x.id = b.id) y
             |ASOF JOIN testcat.ns.c4 c MATCH_CONDITION (y.arrive_time >= c.arrive_time)
             |  ON 1 = c.id""".stripMargin)
        checkAnswer(df, Seq(Row(1, "aa", "aa"), Row(1, "ab", "aa")))
        val plan = stripAQEPlan(df.queryExecution.executedPlan)
        assert(collect(plan) { case s: ShuffleExchangeLike => s }.size == 1, plan)
      }
    }
  }

  test("SPARK-50593: a reducing join keeps a member laid out on a scalar subquery") {
    // The inner as-of join lays `purchases` out on `bucket(8, <subquery>)`, and the join with
    // `b4` above reduces both sides onto `bucket(4, _)`. The reduced transform is rebuilt over the
    // subquery, the column argument there, and the reduced node keeps that member, which the
    // aggregate keyed on the subquery's value uses instead of a shuffle of its own.
    createTable(items, itemsColumns, Array(bucket(8, "id")))
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-02' as timestamp)), " +
      "(1, 'ab', 41.0, cast('2020-01-15' as timestamp)), " +
      "(2, 'bb', 10.0, cast('2020-01-02' as timestamp)), " +
      "(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")
    createTable(purchases, purchasesColumns, Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 42.0, cast('2020-01-01' as timestamp)), (3, 19.5, cast('2020-01-14' as timestamp))")
    createTable("b4", itemsColumns, Array(bucket(4, "id")))
    sql("INSERT INTO testcat.ns.b4 VALUES " +
      "(1, 'x', 1.0, cast('2020-01-01' as timestamp)), " +
      "(2, 'y', 2.0, cast('2020-01-01' as timestamp)), " +
      "(3, 'z', 3.0, cast('2020-01-01' as timestamp))")
    val minItem = s"(SELECT min(item_id) FROM testcat.ns.$purchases)"
    Seq("false", "true").foreach { aqe =>
      withSQLConf(
          SQLConf.SQL_ASOF_JOIN_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          // Pushed below the join, the subquery predicate would leave no key at the as-of join.
          SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
            ("org.apache.spark.sql.catalyst.optimizer.PushPredicateThroughJoin," +
              "org.apache.spark.sql.catalyst.optimizer.PushDownPredicates"),
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
        val df = sql(
          s"""SELECT k, count(*) FROM (
             |  SELECT $minItem AS k, y.id FROM (
             |    SELECT x.id, x.price, b.name FROM (
             |      SELECT i.id, p.price FROM testcat.ns.$items i
             |      ASOF JOIN testcat.ns.$purchases p
             |        MATCH_CONDITION (i.arrive_time >= p.time) ON i.id = $minItem) x
             |    JOIN testcat.ns.b4 b ON x.id = b.id) y)
             |GROUP BY k""".stripMargin)
        checkAnswer(df, Seq(Row(1, 2L)))
        val plan = stripAQEPlan(df.queryExecution.executedPlan)
        assert(collect(plan) { case s: ShuffleExchangeLike => s }.size == 1,
          s"AQE $aqe: only purchases is shuffled:\n$plan")
        val reducing = collect(plan) { case g: GroupPartitionsExec if g.reducers.isDefined => g }
        assert(reducing.nonEmpty && reducing.forall { g =>
          PartitioningCollection.flatten(g.outputPartitioning).exists {
            case k: KeyedPartitioning => k.expressions.forall(_.references.isEmpty)
            case _ => false
          }
        }, s"AQE $aqe: the reduced node keeps the subquery member:\n$plan")
      }
    }
  }

  test("SPARK-50593: an identity side is not reduced onto a transform with a null parameter") {
    // A transform with a null or complex literal parameter is not reduced, against another
    // transform (see the `ReducibleFunction` javadoc) or an identity side, so with nothing else
    // to pair on, the join shuffles.
    val nullWidth = Expressions.apply("truncate", Expressions.column("data"),
      LiteralValue(null, IntegerType))
    createTable("tn", columns, Array(nullWidth))
    sql("INSERT INTO testcat.ns.tn VALUES (1, 'aa', CAST('2022-01-01' AS timestamp)), " +
      "(2, 'bb', CAST('2022-01-01' AS timestamp))")
    createTable("td", columns, Array(identity("data")))
    sql("INSERT INTO testcat.ns.td VALUES (3, 'aa', CAST('2022-01-01' AS timestamp)), " +
      "(4, 'bb', CAST('2022-01-01' AS timestamp))")
    withReducingJoinConfs {
      val df = sql(s"${selectWithMergeJoinHint("td", "tn")} td.id, tn.id " +
        "FROM testcat.ns.td JOIN testcat.ns.tn ON td.data = tn.data")
      checkAnswer(df, Seq(Row(3, 1), Row(4, 2)))
      assert(collectShuffles(df.queryExecution.executedPlan).size == 2)
      // The other order reaches the other arm of `isTransformExpressionCompatible`.
      val reversed = sql(s"${selectWithMergeJoinHint("tn", "td")} td.id, tn.id " +
        "FROM testcat.ns.tn JOIN testcat.ns.td ON tn.data = td.data")
      checkAnswer(reversed, Seq(Row(3, 1), Row(4, 2)))
      assert(collectShuffles(reversed.queryExecution.executedPlan).size == 2)
      // A complex literal parameter is refused too, which Spark could evaluate.
      val id = AttributeReference("id", LongType)()
      val dist = physical.ClusteredDistribution(Seq(id))
      val idSpec = physical.KeyedShuffleSpec(physical.KeyedPartitioning(Seq(id), Seq.empty), dist)
      val arraySpec = physical.KeyedShuffleSpec(physical.KeyedPartitioning(
        Seq(TransformExpression(ArrayParamFunction,
          Seq(Literal.create(Seq(1, 2), ArrayType(IntegerType)), id), BitSet(0))), Seq.empty), dist)
      assert(!idSpec.areKeysCompatible(arraySpec, allowReduce = true))
      assert(!arraySpec.areKeysCompatible(idSpec, allowReduce = true))
    }
  }

  test("SPARK-50593: scans by transforms whose parameters differ only in the sign of zero") {
    // `sign_flip(id, 0.0)` and `sign_flip(id, -0.0)` would report the keys [-1, 1] for ids
    // {-1, 1}, each key holding the other one's id. `Literal` equates the two parameters, so Spark
    // cannot tell the transforms apart: a transform with a floating point parameter has no
    // identity, and a scan partitioned by it reports no partitioning. So a union of the two scans
    // and a join between them shuffle, rather than take one for the other.
    withFunction(SignFlipFunction) {
      val cols = Array(Column.create("id", IntegerType), Column.create("data", StringType))
      def signFlip(zero: Double): Transform =
        Expressions.apply("sign_flip", Expressions.column("id"), Expressions.literal(zero))
      createTable("sp", cols, Array(signFlip(0.0)))
      createTable("sn", cols, Array(signFlip(-0.0)))
      Seq("sp", "sn").foreach(t => sql(s"INSERT INTO testcat.ns.$t VALUES (-1, 'a'), (1, 'b')"))
      Seq(true, false).foreach { compatible =>
        withSQLConf(
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> compatible.toString) {
          checkAnswer(
            sql("SELECT id, count(*) FROM (SELECT id FROM testcat.ns.sp UNION ALL " +
              "SELECT id FROM testcat.ns.sn) GROUP BY id"),
            Seq(Row(-1, 2L), Row(1, 2L)))
          val join = sql(s"${selectWithMergeJoinHint("sp", "sn")} sp.id FROM testcat.ns.sp " +
            "JOIN testcat.ns.sn ON sp.id = sn.id")
          checkAnswer(join, Seq(Row(-1), Row(1)))
          val scans = collectScans(join.queryExecution.executedPlan)
          assert(scans.size == 2 &&
            scans.forall(!_.outputPartitioning.isInstanceOf[KeyedPartitioning]), scans)
        }
      }
    }
  }

  test("SPARK-50593: transforms with a literal parameter whose reported keys coincide") {
    // The parameterized counterpart of the test below. With ids 0 and 1 in every table, scans
    // partitioned by `identity(id)`, `xor(id, 0)` and `xor(id, 1)` all report the keys [0, 1],
    // but `xor(id, 1)`'s key 0 holds id 1. Paired as they stand, a join would lose both matches.
    // Against `identity(id)` the identity side is reduced onto `xor(id, 1)`; against `xor(id, 0)`
    // they are different transforms with no reducer, so both sides shuffle.
    withFunction(XorFunction) {
      val cols = Array(Column.create("id", LongType), Column.create("data", StringType))
      def xor(mask: Long): Transform =
        Expressions.apply("xor", Expressions.column("id"), Expressions.literal(mask))
      createTable("t_id", cols, Array(identity("id")))
      createTable("t_x0", cols, Array(xor(0L)))
      createTable("t_x1", cols, Array(xor(1L)))
      Seq("t_id", "t_x0", "t_x1").foreach { t =>
        sql(s"INSERT INTO testcat.ns.$t VALUES (0, 'a'), (1, 'b')")
      }
      withReducingJoinConfs {
        Seq("t_id", "t_x0").foreach { left =>
          Seq("JOIN", "LEFT OUTER JOIN").foreach { joinType =>
            val df = sql(s"SELECT l.id, r.id FROM testcat.ns.$left l $joinType " +
              "testcat.ns.t_x1 r ON l.id = r.id")
            checkAnswer(df, Seq(Row(0L, 0L), Row(1L, 1L)))
            val plan = stripAQEPlan(df.queryExecution.executedPlan)
            if (left == "t_id") {
              assert(collectShuffles(plan).isEmpty, s"$left $joinType: the identity side reduces")
            } else {
              assert(collectShuffles(plan).size == 2, s"$left $joinType: different transforms")
            }
          }
        }
      }
    }
  }

  test("SPARK-50593: a scan by a transform of an unorderable result reports no partitioning") {
    // `tag(id, 1)` returns a `VARIANT`, which Spark cannot sort, and a scan sorts its reported
    // partition keys. The two splits report the distinct keys 1 and 2, so the sort compares them.
    // `plain_tag(id)` is the same transform with no parameter (SPARK-63144).
    withFunction(TagFunction, PlainTagFunction) {
      Seq(
        Expressions.apply("tag", Expressions.column("id"), Expressions.literal(1)),
        Expressions.apply("plain_tag", Expressions.column("id"))).foreach { transform =>
        catalog.clearTables()
        createTable("tagged", Array(Column.create("id", IntegerType)), Array(transform))
        sql("INSERT INTO testcat.ns.tagged VALUES (1), (2)")
        // Under the production default codegen mode. Without the check, the query fails with an
        // error that depends on the mode, and the key ordering is cached per type list, so one
        // mode is checked.
        Seq("false", "true").foreach { aqe =>
          withSQLConf(
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
              SQLConf.CODEGEN_FACTORY_MODE.key -> "FALLBACK") {
            val df = sql("SELECT id, count(*) OVER (PARTITION BY id) FROM testcat.ns.tagged")
            checkAnswer(df, Seq(Row(1, 1L), Row(2, 1L)))
            val scans = collect(df.queryExecution.executedPlan) { case s: BatchScanExec => s }
            assert(scans.nonEmpty && scans.forall(!_.outputPartitioning.isInstanceOf[
              KeyedPartitioning]), s"$transform, AQE $aqe")
          }
        }
      }
    }
  }

  test("SPARK-50593: a scan partitioned by a map column keeps its partitioning") {
    // `ORDER BY` cannot sort a map, but the sort of the reported partition keys compares one entry
    // by entry, so the scan still reports its partitioning and an aggregate on `id` does not
    // shuffle.
    val cols = Array(
      Column.create("id", IntegerType), Column.create("m", MapType(IntegerType, IntegerType)))
    createTable("mapped", cols, Array(identity("id"), identity("m")))
    sql("INSERT INTO testcat.ns.mapped VALUES (1, map(1, 10)), (2, map(2, 20))")
    Seq("false", "true").foreach { aqe =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
        val df = sql("SELECT id, count(*) FROM testcat.ns.mapped GROUP BY id")
        checkAnswer(df, Seq(Row(1, 1L), Row(2, 1L)))
        assert(collectAllShuffles(df.queryExecution.executedPlan).isEmpty,
          s"AQE $aqe:\n${df.queryExecution.executedPlan}")
      }
    }
  }

  test("SPARK-50593: a single-split scan over a VARIANT key reports no partitioning") {
    // The check reads types only, so one split, whose one key the key sort would neither compare
    // nor hash, is refused too, and the aggregate shuffles.
    val cols = Array(Column.create("id", IntegerType), Column.create("v", VariantType))
    createTable("one_variant", cols, Array(identity("id"), identity("v")))
    sql("INSERT INTO testcat.ns.one_variant VALUES (1, parse_json('1'))")
    Seq("false", "true").foreach { aqe =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
          SQLConf.CODEGEN_FACTORY_MODE.key -> "FALLBACK") {
        val df = sql("SELECT id, count(*) FROM testcat.ns.one_variant GROUP BY id")
        checkAnswer(df, Seq(Row(1, 1L)))
        assert(collectAllShuffles(df.queryExecution.executedPlan).size == 1, s"AQE $aqe")
      }
    }
  }

  test("SPARK-50593: a scan partitioned by a calendar interval column keeps its partitioning") {
    // `ORDER BY` cannot sort a `CALENDAR INTERVAL`, but the sort and the hash of the reported
    // partition keys handle one, so the scan still reports its partitioning and an aggregate on
    // `id` does not shuffle. Spark's DDL and writes refuse an interval column, so the table is
    // filled through the catalog.
    val cols = Array(Column.create("id", IntegerType), Column.create("i", CalendarIntervalType))
    createTable("intervals", cols, Array(identity("id"), identity("i")))
    val schema = StructType(Seq(
      StructField("id", IntegerType), StructField("i", CalendarIntervalType)))
    catalog.loadTable(Identifier.of(Array("ns"), "intervals")).asInstanceOf[InMemoryBaseTable]
      .withData(Seq(1, 2).map { n =>
        new BufferedRows(Seq.empty, schema).withRow(InternalRow(n, new CalendarInterval(0, n, 0)))
      }.toArray)
    Seq("false", "true").foreach { aqe =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
        val df = sql("SELECT id, count(*) FROM testcat.ns.intervals GROUP BY id")
        checkAnswer(df, Seq(Row(1, 1L), Row(2, 1L)))
        assert(collectAllShuffles(df.queryExecution.executedPlan).isEmpty,
          s"AQE $aqe:\n${df.queryExecution.executedPlan}")
      }
    }
  }

  test("SPARK-50593: a scan partitioned by a column of an unorderable type reports nothing") {
    // An identity partition column of a type the key sort cannot compare, a `VARIANT`, is refused
    // as a transform returning one is: the scan reports no partitioning, and the query runs.
    val cols = Array(Column.create("id", IntegerType), Column.create("v", VariantType))
    createTable("varianted", cols, Array(identity("id"), identity("v")))
    sql("INSERT INTO testcat.ns.varianted VALUES (1, parse_json('1')), (2, parse_json('2'))")
    Seq("false", "true").foreach { aqe =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
        val df = sql("SELECT id, count(*) FROM testcat.ns.varianted GROUP BY id")
        checkAnswer(df, Seq(Row(1, 1L), Row(2, 1L)))
        val scans = collect(df.queryExecution.executedPlan) { case s: BatchScanExec => s }
        assert(scans.nonEmpty && scans.forall(!_.outputPartitioning.isInstanceOf[
          KeyedPartitioning]), s"AQE $aqe")
      }
    }
  }

  test("SPARK-50593: a truncate over a collated column reports no partitioning") {
    // Under `UTF8_LCASE`, 'A' and 'a' are equal, but `truncate(s, 1)` puts them under two keys.
    // Reported, the layout would let an aggregate over `s` see them in two partitions, so the scan
    // reports nothing, and the aggregate shuffles.
    val cols = Array(Column.create("s", StringType("UTF8_LCASE")))
    createTable("lcased", cols, Array(Expressions.apply("truncate", Expressions.column("s"),
      Expressions.literal(1))))
    sql("INSERT INTO testcat.ns.lcased VALUES ('A'), ('a'), ('B'), ('b')")
    Seq("false", "true").foreach { aqe =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
        val df = sql("SELECT count(*) FROM testcat.ns.lcased GROUP BY s")
        checkAnswer(df, Seq(Row(2L), Row(2L)))
        val scans = collect(df.queryExecution.executedPlan) { case s: BatchScanExec => s }
        assert(scans.nonEmpty && scans.forall(!_.outputPartitioning.isInstanceOf[
          KeyedPartitioning]), s"AQE $aqe")
      }
    }
  }

  test("SPARK-50593: a parameterized transform over a floating point column reports nothing") {
    // `double_bits(d, 1)` puts `0.0` and `-0.0`, which Spark finds equal, under two keys. Reported,
    // the layout would let an aggregate over `d` see them in two partitions, so the scan reports
    // nothing, and the aggregate shuffles.
    withFunction(DoubleBitsFunction) {
      createTable("doubles", Array(Column.create("d", DoubleType)),
        Array(Expressions.apply("double_bits", Expressions.column("d"), Expressions.literal(1))))
      sql("INSERT INTO testcat.ns.doubles VALUES (0.0D), (-0.0D)")
      Seq("false", "true").foreach { aqe =>
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
          val grouped = sql("SELECT d, count(*) FROM testcat.ns.doubles GROUP BY d")
          checkAnswer(grouped, Seq(Row(0.0, 2L)))
          checkAnswer(sql("SELECT DISTINCT d FROM testcat.ns.doubles"), Seq(Row(0.0)))
          val scans = collect(grouped.queryExecution.executedPlan) { case s: BatchScanExec => s }
          assert(scans.nonEmpty && scans.forall(!_.outputPartitioning.isInstanceOf[
            KeyedPartitioning]), s"AQE $aqe")
        }
      }
    }
  }

  test("SPARK-50593: a parameterized transform over a UDT holding a DOUBLE reports nothing") {
    // An `ExamplePointUDT` point is stored as an array of two `DOUBLE`s, and `point_bits(p, 1)`
    // reads the bits of its x, so it puts the points (-0.0, 1.0) and (0.0, 1.0), which are equal,
    // under two keys. Reported, the two scans' layouts would be paired by key, and the join on `p`
    // would lose its match, so the scans report nothing, and the join shuffles. SQL has no literal
    // of the type, so the tables are filled through the catalog.
    withFunction(PointBitsFunction) {
      val cols = Array(Column.create("id", IntegerType), Column.create("p", new ExamplePointUDT))
      val schema = StructType(Seq(
        StructField("id", IntegerType), StructField("p", new ExamplePointUDT)))
      Seq(("pa", 1, -0.0), ("pb", 2, 0.0)).foreach { case (table, id, x) =>
        createTable(table, cols, Array(Expressions.apply("point_bits", Expressions.column("p"),
          Expressions.literal(1))))
        catalog.loadTable(Identifier.of(Array("ns"), table)).asInstanceOf[InMemoryBaseTable]
          .withData(Array(new BufferedRows(Seq.empty, schema)
            .withRow(InternalRow(id, new GenericArrayData(Array[Any](x, 1.0))))))
      }
      Seq("false", "true").foreach { aqe =>
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
            SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
          val df = sql(
            "SELECT pa.id, pb.id FROM testcat.ns.pa JOIN testcat.ns.pb ON pa.p = pb.p")
          checkAnswer(df, Seq(Row(1, 2)))
          val scans = collect(df.queryExecution.executedPlan) { case s: BatchScanExec => s }
          assert(scans.nonEmpty && scans.forall(!_.outputPartitioning.isInstanceOf[
            KeyedPartitioning]), s"AQE $aqe")
        }
      }
    }
  }

  test("SPARK-59688: an identity side and a compatible transform whose reported keys coincide") {
    withFunction(FlipLowBitFunction) {
      // `flip_low_bit` maps 0 to 1 and 1 to 0, so with ids 0 and 1 in both tables the two scans
      // report the same partition key list, [0, 1] of LongType, while the rows behind a key differ:
      // the identity side's key 0 holds id 0, the transform side's holds id 1. The identity side's
      // raw keys have to be reduced onto `flip_low_bit` before the partitions can be paired up.
      // Read as they stand, an inner join drops the mispaired rows (0 of 2) and a left outer join
      // null-extends them; the reduce fixes both. Every left row here has a match, so the two join
      // types expect the same rows.
      val cols = Array(Column.create("id", LongType), Column.create("data", StringType))
      createTable("t1", cols, Array(identity("id")))
      sql("INSERT INTO testcat.ns.t1 VALUES (0, 'a'), (1, 'b')")

      createTable("t2", cols, Array(Expressions.apply("flip_low_bit", Expressions.column("id"))))
      sql("INSERT INTO testcat.ns.t2 VALUES (0, 'x'), (1, 'y')")

      val expected = Seq(Row(0L, "a", "x"), Row(1L, "b", "y"))
      Seq("JOIN", "LEFT OUTER JOIN").foreach { joinType =>
        val df = sql(
          s"SELECT t1.id, t1.data, t2.data FROM testcat.ns.t1 $joinType testcat.ns.t2 " +
            "ON t1.id = t2.id")

        withSQLConf(SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
          checkAnswer(df, expected)
          val plan = stripAQEPlan(df.queryExecution.executedPlan)
          assert(collectShuffles(plan).isEmpty,
            s"$joinType: storage-partitioned join should not shuffle")
          val groupPartitions = collectGroupPartitions(plan)
          assert(groupPartitions.size == 2,
            s"$joinType: both sides should be regrouped onto the merged partition keys")
          assert(groupPartitions.count(_.reducers.exists(_.exists(_.isDefined))) == 1,
            s"$joinType: exactly one side should reduce, the identity one onto `flip_low_bit`")
          // The join subtree, not the whole plan: `ValidateRequirements` walks children and a
          // query stage is a leaf, so validating an AQE plan checks nothing.
          val joins = collect(plan) { case smj: SortMergeJoinExec => smj }
          assert(joins.size == 1, s"$joinType: test setup: one join to validate:\n$plan")
          assert(ValidateRequirements.validate(joins.head),
            s"$joinType: the plan that leaves must hold up")
        }
      }
    }
  }

  test("SPARK-59121: two sides reduced together are not reduced a second time") {
    withReducedTsJoinLegs(bothRows, row2021) {
      // Both inner joins reduce onto the year key space, and the two legs hold different key sets,
      // so the outer join takes the path that pushes the common keys down and computes reducers.
      // The two legs are the same pairing, so they are compatible and there is nothing left to
      // reduce. Deriving a reducer from their expressions again would apply `toYears` to keys
      // that already hold years.
      withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
        checkAnswer(sql(reducedTsLegJoin()), Seq(ts2021))
      }
    }
  }

  test("SPARK-59121: a join does not reduce already reduced partition keys") {
    createBucketedIdTables(12, 8, 6)

    // The first join reduces both sides onto `id % 4` (the greatest common divisor of 12 and 8), so
    // `bucket(12, id)` no longer describes its keys. The second join must not derive a `bucket(6)`
    // reducer from that expression and apply it to keys that are already reduced. It has to
    // shuffle instead. `(id % 4) % 6` is `id % 4`, so the reduce would leave the left keys alone
    // while the right side moves to `id % 6`.
    withSQLConf(
      SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      val df = threeWayBucketJoinDF(6)

      checkAnswer(df, (0 until 12).map(i => Row(i.toLong)))
      assert(collectShuffles(stripAQEPlan(df.queryExecution.executedPlan)).size == 2,
        "the second join cannot join on reduced keys, so both its sides are shuffled")
    }
  }

  test("SPARK-59121: a union does not merge an already reduced partitioning") {
    createBucketedIdTables(12, 8)

    // The union's children report the same `bucket(12, id)` expressions, but the join side's keys
    // were reduced to `id % 4` and its expressions no longer describe them. Merging the two into
    // one partitioning would claim `bucket(12, id)` for the concatenated keys, and the aggregate
    // above would then group a key of the reduced side with an unrelated key of the other side.
    withSQLConf(
      SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      val df = sql("SELECT id, count(*) AS c FROM (" +
        "SELECT b12.id FROM testcat.ns.bucket12 b12 JOIN testcat.ns.bucket8 b8 ON b12.id = b8.id " +
        "UNION ALL SELECT id FROM testcat.ns.bucket12) GROUP BY id")

      checkAnswer(df, (0 until 12).map(i => Row(i.toLong, 2L)))
      val unions = collect(stripAQEPlan(df.queryExecution.executedPlan)) { case u: UnionExec => u }
      assert(unions.size == 1)
      assert(!unions.head.outputPartitioning.isInstanceOf[physical.KeyedPartitioning],
        "the union must not claim a key-grouped partitioning it cannot describe")
    }
  }

  test("SPARK-59121: another side is not shuffled onto reduced keys") {
    createBucketedIdTables(12, 8, 2)

    // The first join reduces both sides onto `id % 4`, and that partitioning has more partitions
    // than `bucket(2, id)`, so it is the one `EnsureRequirements` would pick to shuffle the third
    // table onto. It must not. Shuffling evaluates the reported `bucket(12, id)` per row, which
    // does not produce the reduced keys the partitions are laid out by.
    withSQLConf(
      SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      val df = threeWayBucketJoinDF(2)

      checkAnswer(df, (0 until 12).map(i => Row(i.toLong)))
      // The reduced side is the one that gets shuffled, onto `bucket(2, id)`. Nothing is shuffled
      // onto the reduced keys, which is what the assertion below states directly.
      val shuffles = collectShuffles(stripAQEPlan(df.queryExecution.executedPlan))
      assert(shuffles.size == 1)
      assert(shuffles.forall(_.outputPartitioning match {
        case kp: physical.KeyedPartitioning => kp.expressionsDescribeKeys
        case _ => true
      }))
    }
  }

  // Each key is a function of `b` other than `b` itself. A check on the leaves of the key would
  // reject `b + 1` for its literal, but not `-b`, so both are tested.
  Seq("p.b + 1" -> ((b: Long) => b + 1), "-p.b" -> ((b: Long) => -b)).foreach {
    case (key, keyOf) =>
      // `plain` holds `b` in 0..7, and `keys`, bucketed on `id`, holds the key of each `b`.
      def createKeyTables(): Unit = {
        createPlainTable()
        createTable("keys", Array(Column.create("id", LongType)), Array(bucket(4, "id")))
        sql("INSERT INTO testcat.ns.keys VALUES " +
          (0 until 8).map(b => s"(${keyOf(b)})").mkString(", "))
      }

      test("SPARK-59887: a side shuffled onto a transform of an expression is not paired as it " +
          s"is ($key)") {
        createKeyTables()
        Seq(4, 8).foreach(n => createBucketedIdTable(s"bucket$n", n, numIds = 8))

        // The first join shuffles `plain` onto the bucket of its key. That is a function of `b`,
        // but not the same function of it as the third table's `bucket(n, id)` is of `id`. The
        // second join clusters `plain` on `b`. Pairing the two there, as they stand or after
        // reducing `bucket(8, id)` onto 4 buckets, puts a row with `b = id` on a different
        // partition on each side.
        Seq(4 -> "false", 8 -> "true").foreach { case (third, allowCompatibleTransforms) =>
          withSQLConf(
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> allowCompatibleTransforms) {
            val df = sql(
              s"""SELECT k.id, p.b, t.id FROM testcat.ns.keys k
                 |JOIN testcat.ns.plain p ON k.id = $key
                 |JOIN testcat.ns.bucket$third t ON p.b = t.id""".stripMargin)
            checkAnswer(df, (0 until 8).map(b => Row(keyOf(b), b.toLong, b.toLong)))
            // One shuffle per join: `plain` for the first, the first join's output for the
            // second, and none for the third table. The second join does not shuffle onto the
            // bucket of the key, since that would move both of its sides.
            assert(collectShuffles(stripAQEPlan(df.queryExecution.executedPlan)).size == 2)
          }
        }
      }

      test(s"SPARK-59887: a side is not shuffled onto a transform of an expression ($key)") {
        createKeyTables()
        createTable("xy", Array(Column.create("x", LongType), Column.create("y", LongType)),
          Array.empty)
        sql("INSERT INTO testcat.ns.xy VALUES " +
          (0 until 8).map(b => s"(${keyOf(b)}, $b)").mkString(", "))

        // The first join shuffles `plain` onto the bucket of its key, so its output offers that
        // layout next to `bucket(4, id)`. The second join must not shuffle `xy` onto the first
        // one. That builds `bucket(4, y)` for `xy`, not the bucket of the same function of `y`. A
        // row with `b = y` then lands in a different bucket on each side. The join order decides
        // which of the two layouts comes first, so both orders run. Each layout covers one of the
        // two join keys, so the co-partition key requirement decides whether either can serve.
        Seq("true", "false").foreach { requireAll =>
          withSQLConf(
              SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
              SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> requireAll) {
            Seq(
              s"testcat.ns.plain p JOIN testcat.ns.keys k ON $key = k.id",
              s"testcat.ns.keys k JOIN testcat.ns.plain p ON k.id = $key").foreach { firstJoin =>
              val df = sql(
                s"""SELECT k.id, p.b, q.x FROM $firstJoin
                   |JOIN testcat.ns.xy q ON k.id = q.x AND p.b = q.y""".stripMargin)
              checkAnswer(df, (0 until 8).map(b => Row(keyOf(b), b.toLong, keyOf(b))))
              val shuffles = collectShuffles(stripAQEPlan(df.queryExecution.executedPlan))
              if (requireAll == "true") {
                // Neither layout covers both keys of the second join, so both of its sides are
                // shuffled on both of them.
                val hashKeys = shuffles.map(_.outputPartitioning).collect {
                  case h: physical.HashPartitioning =>
                    h.expressions.flatMap(_.references.map(_.name))
                }
                assert(shuffles.size == 3 && hashKeys.toSet == Set(Seq("id", "b"), Seq("x", "y")),
                  s"both sides of the second join are shuffled on both keys: $shuffles")
              } else {
                // `xy` is shuffled onto the usable layout, `bucket(4, x)`, and never onto a bucket
                // of `y`. So `plain` and `xy` are the only sides that move.
                assert(shuffles.size == 2)
                assert(!keyedPartitioningsOf(shuffles).exists(_.references.exists(_.name == "y")))
              }
            }
          }
        }
      }

      test("SPARK-59887: a broadcast join's layout over a join key is not paired as it is " +
          s"($key)") {
        createKeyTables()
        createBucketedIdTable("bucket4", 4, numIds = 8)

        // An inner broadcast join reports the streamed side's layout over the build side's join
        // key too, so the first join also offers the bucket of `plain`'s key. That needs no conf
        // beyond the defaults. The second join clusters `plain` on `b`, so pairing that layout with
        // `bucket(4, id)` as it stands puts a row with `b = id` on a different partition on each
        // side.
        val df = sql(
          s"""SELECT /*+ BROADCAST(p) */ k.id, p.b, t.id FROM testcat.ns.keys k
             |JOIN testcat.ns.plain p ON k.id = $key
             |JOIN testcat.ns.bucket4 t ON p.b = t.id""".stripMargin)
        checkAnswer(df, (0 until 8).map(b => Row(keyOf(b), b.toLong, b.toLong)))
        assert(collect(df.queryExecution.executedPlan) { case j: BroadcastHashJoinExec => j }
          .nonEmpty, "the first join is a broadcast join")
      }
  }

  test("SPARK-59887: a layout over a transform of a struct field is not paired nor shuffled onto") {
    createBucketedIdTable("bucket4", 4, numIds = 8)
    createStructTable()
    // `l` shuffles `ps` onto `bucket(4, s.a)`, and `r` shuffles it onto `bucket(4, s.b)`.
    val l = "SELECT x.id, ps.s FROM testcat.ns.bucket4 x JOIN testcat.ns.ps ps ON x.id = ps.s.a"
    val r = "SELECT y.id, qs.s FROM testcat.ns.bucket4 y JOIN testcat.ns.ps qs ON y.id = qs.s.b"

    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      // Both layouts are functions of `s`, but not the same one, so the join on `s` must not pair
      // them as they stand. A row lands in bucket `a % 4` on one side and `b % 4` on the other.
      checkAnswer(
        sql(s"SELECT l.id, r.id FROM ($l) l JOIN ($r) r ON l.s = r.s"),
        (0 until 8).map(i => Row(i.toLong, (7 - i).toLong)))
      // Nor may a join shuffle a plain `ps` onto `l`'s layout. That builds `bucket(4, s)` for it,
      // which drops the `.a` and hands the whole struct to a bucket function over a long.
      checkAnswer(
        sql(s"SELECT l.id FROM ($l) l JOIN testcat.ns.ps r ON l.s = r.s"),
        (0 until 8).map(i => Row(i.toLong)))
    }
  }

  test("SPARK-59887: a reduce keeps what each member's keys are computed from") {
    Seq(4, 2).foreach(n => createBucketedIdTable(s"bucket$n", n, numIds = 8))
    createIdentityIdTable()
    createPlainTable()
    createStructTable()

    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      // The first join shuffles `plain` onto `bucket(4, b + 1)`, or onto `b + 1` for the
      // identity-partitioned `ident`. The second join reduces the first one's output onto
      // `bucket(2)`, `plain`'s member included. That member is still over `b + 1`. So the third
      // join, on the bare `b`, must neither pair it with `bucket(2, id)` nor shuffle a plain
      // side onto it.
      for {
        first <- Seq("bucket4", "ident")
        (third, thirdKey) <- Seq("bucket2" -> "id", "plain" -> "b")
      } {
        val df = sql(
          s"""SELECT f.id, p.b, t2.id, t3.$thirdKey FROM testcat.ns.$first f
             |JOIN testcat.ns.plain p ON f.id = p.b + 1
             |JOIN testcat.ns.bucket2 t2 ON f.id = t2.id
             |JOIN testcat.ns.$third t3 ON p.b = t3.$thirdKey""".stripMargin)
        checkAnswer(df, (0 until 7).map(b => Row(b + 1L, b.toLong, b + 1L, b.toLong)))
      }

      // The same for a struct field. `ps`'s member is still over `s.a` after the reduce, so the
      // third join must not shuffle a plain `ps` onto it, which would build `bucket(2, s)`.
      val df = sql(
        """SELECT x.id FROM testcat.ns.bucket4 x
          |JOIN testcat.ns.ps ps ON x.id = ps.s.a
          |JOIN testcat.ns.bucket2 t2 ON x.id = t2.id
          |JOIN testcat.ns.ps r ON ps.s = r.s""".stripMargin)
      checkAnswer(df, (0 until 8).map(i => Row(i.toLong)))
    }
  }

  // `ident` also holds an id that the key's function overflows on under ANSI.
  Seq(
    ("p.b + 1", 0L until 8L, Long.MaxValue, (b: Long) => b + 1),
    ("-p.b", -7L to 0L, Long.MinValue, (b: Long) => -b)
  ).foreach { case (key, bs, overflowingId, keyOf) =>
    test(s"SPARK-59887: an identity side is not reduced onto a transform of an expression ($key)") {
      createBucketedIdTable("bucket4", 4, numIds = 8)
      createPlainTable(bs)
      createIdentityIdTable(bs :+ overflowingId)

      // The first join shuffles `plain` onto the bucket of its key. Reducing `ident` onto it would
      // evaluate the key's function on `ident`'s partition keys while planning, which overflows for
      // that id. The query itself never computes it, since no `b` matches that id.
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
        val df = sql(
          s"""SELECT k.id, p.b, i.id FROM testcat.ns.bucket4 k
             |JOIN testcat.ns.plain p ON k.id = $key
             |JOIN testcat.ns.ident i ON p.b = i.id""".stripMargin)
        checkAnswer(df,
          bs.filter(b => (0L until 8L).contains(keyOf(b))).map(b => Row(keyOf(b), b, b)))
      }
    }
  }

  /**
   * Joins `testcat.ns.<keyed>` on `key` with `ident`, under the identity reduce, and with `plain`
   * on `plainKey`, under the one-side shuffle, and checks the rows and the shuffles of each.
   * `clue` names the case in a failure, of `checkAnswer` too.
   */
  private def checkReduceAndOneSideShuffle(
      clue: String,
      keyed: String,
      key: String,
      plainKey: String,
      expected: Seq[Row],
      reduceShuffles: Int,
      oneSideShuffles: Int): Unit = {
    withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      withClue(s"identity reduce, $clue: ") {
        val df = sql(
          s"SELECT k.$key FROM testcat.ns.$keyed k JOIN testcat.ns.ident i ON k.$key = i.$key")
        checkAnswer(df, expected)
        assert(collectAllShuffles(df.queryExecution.executedPlan).size == reduceShuffles)
      }
    }
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      withClue(s"one-side shuffle, $clue: ") {
        val df = sql(
          s"SELECT k.$key FROM testcat.ns.$keyed k JOIN testcat.ns.plain p ON k.$key = p.$plainKey")
        checkAnswer(df, expected)
        assert(collectAllShuffles(df.queryExecution.executedPlan).size == oneSideShuffles)
      }
    }
  }

  test("SPARK-60522: a transform Spark cannot evaluate is not reduced onto or shuffled onto") {
    // With `UnboundBucketFunction`, the first join reduces `ident` onto `bucket(4, id)`, and the
    // second shuffles `plain` onto it, both by evaluating `bucket`. A connector may bind `bucket`
    // to a function that is not a `ScalarFunction`, or to one Spark finds nothing to call on, and
    // Spark cannot evaluate either. Then both joins shuffle both sides.
    Seq(
      UnboundBucketFunction -> (0, 1),
      UnboundNonScalarBucketFunction -> (2, 2),
      UnboundInheritedBucketFunction -> (2, 2)
    ).foreach {
      case (fn, (reduceShuffles, oneSideShuffles)) =>
        withFunction(fn) {
          createBucketedIdTable("bucket4", 4, numIds = 8)
          createIdentityIdTable()
          createPlainTable()
          checkReduceAndOneSideShuffle(fn.getClass.getSimpleName, "bucket4", "id", "b",
            (0 until 8).map(i => Row(i.toLong)), reduceShuffles, oneSideShuffles)
          catalog.clearTables()
        }
    }
  }

  test("SPARK-60522: a child Spark cannot evaluate leaves the other child as the shuffle target") {
    // One side's `bucket` is `UnboundInheritedBucketFunction`, which Spark cannot evaluate, and
    // the other side's, in a second catalog, is `UnboundBucketFunction`. Picking the target,
    // `EnsureRequirements` asks every child whether it can serve as one, and the first must answer
    // no, not throw. `pickCoPartitionTarget` ranks the candidates by partition count, so only with
    // the first side's count the higher one does the answer decide the target.
    val catalogName = "spark60522cat"
    spark.conf.set(s"spark.sql.catalog.$catalogName", classOf[InMemoryCatalog].getName)
    val catalog2 = spark.sessionState.catalogManager.catalog(catalogName)
      .asInstanceOf[InMemoryCatalog]
    try {
      Seq((4, 8), (8, 4)).foreach { case (inheritedCount, scalarCount) =>
        withFunction(UnboundInheritedBucketFunction) {
          catalog2.createFunction(Identifier.of(Array.empty, "bucket"), UnboundBucketFunction)
          createBucketedIdTable("inherited", inheritedCount, numIds = 8)
          createTable("scalar", Array(Column.create("id", LongType)),
            Array(bucket(scalarCount, "id")), catalog = catalog2)
          sql(s"INSERT INTO $catalogName.ns.scalar VALUES " +
            (0 until 8).map(i => s"($i)").mkString(", "))

          withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
            Seq(s"testcat.ns.inherited a JOIN $catalogName.ns.scalar b",
                s"$catalogName.ns.scalar b JOIN testcat.ns.inherited a").foreach { join =>
              val df = sql(s"SELECT a.id FROM $join ON a.id = b.id")
              checkAnswer(df, (0 until 8).map(i => Row(i.toLong)))
              assert(collectAllShuffles(df.queryExecution.executedPlan).size == 1,
                s"bucket($inheritedCount) against bucket($scalarCount): $join")
            }
          }
          catalog.clearTables()
          catalog2.clearTables()
          catalog2.clearFunctions()
        }
      }
    } finally {
      catalog2.clearTables()
      catalog2.clearFunctions()
      spark.conf.unset(s"spark.sql.catalog.$catalogName")
    }
  }

  test("SPARK-60027: a transform whose arguments are not its input types is evaluated or refused") {
    // Nothing casts a transform's arguments to its function's `inputTypes()` after analysis. The
    // identity reduce and the one-side shuffle evaluate it, and without a check a mismatch failed
    // or returned wrong rows there. A narrower numeric argument is widened, and one stored as the
    // declared type, e.g. a `DATE` against a `DATE`, goes as it is, so the join keeps its plan.
    // Anything else is refused, so both sides are shuffled.
    def ids(dataType: DataType): Seq[Row] = (0 until 8).map { i =>
      Row(dataType match {
        case ShortType => i.toShort
        case IntegerType => i
        case _ => i.toLong
      })
    }
    def createIdTables(dataType: DataType): Unit = {
      createTable("bucket4", Array(Column.create("id", dataType)), Array(bucket(4, "id")))
      createTable("ident", Array(Column.create("id", dataType)), Array(identity("id")))
      createTable("plain", Array(Column.create("b", dataType)), Array.empty)
      Seq("bucket4", "ident", "plain").foreach { t =>
        sql(s"INSERT INTO testcat.ns.$t VALUES " + (0 until 8).map(i => s"($i)").mkString(", "))
      }
    }

    // (the `bucket`, the column type, shuffles for the identity reduce, for the one-side shuffle)
    Seq(
      // `UnboundBucketFunction` reads the value as a `BIGINT` with `produceResult`, so an `INT`
      // is widened. Without the cast it failed with a `ClassCastException`.
      (UnboundBucketFunction, IntegerType, 0, 1),
      // `IntBucketFunction` declares `INT`, as Iceberg's `bucket` does for a `SMALLINT` column,
      // so a `SMALLINT` is widened and the join keeps its plan.
      (UnboundIntBucketFunction, ShortType, 0, 1),
      (UnboundIntBucketFunction, IntegerType, 0, 1),
      // `DoubleBucketFunction` declares `DOUBLE`, and Java widened an `INT` into its `invoke`
      // before the check, so the `INT` is cast and the join keeps its plan.
      (UnboundDoubleBucketFunction, IntegerType, 0, 1),
      // A `BIGINT` would be narrowed, so it is refused. Without the check it failed with
      // `INTERNAL_ERROR`, as no `invoke(int, long)` exists.
      (UnboundIntBucketFunction, LongType, 2, 2)
    ).foreach { case (fn, dataType, reduceShuffles, oneSideShuffles) =>
      withFunction(fn) {
        createIdTables(dataType)
        checkReduceAndOneSideShuffle(s"${fn.getClass.getSimpleName} over $dataType", "bucket4",
          "id", "b", ids(dataType), reduceShuffles, oneSideShuffles)
        catalog.clearTables()
      }
    }

    // A `DATE` matches only a declared `DATE`. The test catalog's `years` binds a `DATE` but
    // declares a `TIMESTAMP`, and its `invoke` takes the micros of a timestamp. The one-side
    // shuffle used to hand it the raw days, which put every row in 1970, and the join returned 1 of
    // 3 rows. A cast would take the session time zone, so it is refused. `DateYearsFunction`
    // declares `DATE`, as Iceberg's `years` does for a `DATE` column, so it keeps its plan.
    val dates = Seq("2020-06-01", "2021-06-01", "2022-06-01")
    Seq(
      (UnboundYearsFunction, 2, 2),
      (UnboundDateYearsFunction, 0, 1)
    ).foreach { case (fn, reduceShuffles, oneSideShuffles) =>
      withFunction(fn) {
        createTable("yearly", Array(Column.create("d", DateType)), Array(years("d")))
        createTable("ident", Array(Column.create("d", DateType)), Array(identity("d")))
        createTable("plain", Array(Column.create("d", DateType)), Array.empty)
        Seq("yearly", "ident", "plain").foreach { t =>
          sql(s"INSERT INTO testcat.ns.$t VALUES " + dates.map(d => s"(DATE'$d')").mkString(", "))
        }
        checkReduceAndOneSideShuffle(fn.getClass.getSimpleName, "yearly", "d", "d",
          dates.map(d => Row(java.sql.Date.valueOf(d))), reduceShuffles, oneSideShuffles)
        catalog.clearTables()
      }
    }
  }

  test("SPARK-60027: a DATE or TIMESTAMP column keeps its plan against the type it is held as") {
    // A `DATE` is held as an `INT` of days and a `TIMESTAMP` as a `BIGINT` of micros, so a
    // function that declares those reads them as it did before the input type check.
    Seq(
      (new UnboundPhysicalDaysFunction(IntDaysFunction), DateType, "DATE'2021-06-0%d'"),
      (new UnboundPhysicalDaysFunction(LongDaysFunction), TimestampType,
        "TIMESTAMP'1969-12-0%d 10:00:00'")
    ).foreach { case (fn, dataType, literal) =>
      withFunction(fn) {
        createTable("daily", Array(Column.create("t", dataType)), Array(days("t")))
        createTable("ident", Array(Column.create("t", dataType)), Array(identity("t")))
        createTable("plain", Array(Column.create("t", dataType)), Array.empty)
        val values = (1 to 3).map(d => s"(${literal.format(d)})").mkString(", ")
        Seq("daily", "ident", "plain").foreach { t =>
          sql(s"INSERT INTO testcat.ns.$t VALUES $values")
        }
        checkReduceAndOneSideShuffle(s"${fn.getClass.getSimpleName} over $dataType", "daily",
          "t", "t", sql("SELECT t FROM testcat.ns.plain").collect().toSeq, 0, 1)
        catalog.clearTables()
      }
    }
  }

  test("SPARK-60027: a VARCHAR column keeps its plan against a function declaring STRING") {
    // With `spark.sql.preserveCharVarcharTypeInfo`, the plan keeps the column at `VARCHAR(10)`,
    // which is not the `STRING` that `StringBucketFunction` declares. It holds a plain string of
    // the same collation, though, so the call takes it as it is, and both joins keep their plan.
    val values = ('a' to 'h').map(_.toString)
    Seq("true", "false").foreach { preserve =>
      withFunction(UnboundStringBucketFunction) {
        withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> preserve) {
          val varchar = VarcharType(10)
          createTable("bucket4", Array(Column.create("s", varchar)), Array(bucket(4, "s")))
          createTable("ident", Array(Column.create("s", varchar)), Array(identity("s")))
          createTable("plain", Array(Column.create("s", varchar)), Array.empty)
          Seq("bucket4", "ident", "plain").foreach { t =>
            sql(s"INSERT INTO testcat.ns.$t VALUES " + values.map(v => s"('$v')").mkString(", "))
          }
          checkReduceAndOneSideShuffle(s"preserveCharVarcharTypeInfo=$preserve", "bucket4", "s",
            "s", values.map(Row(_)), 0, 1)
          catalog.clearTables()
        }
      }
    }
  }

  test("SPARK-59887: a reduce keeps a member over two columns") {
    createIdentityIdTable()
    createBucketedIdTable("bucket2", 2, numIds = 8)
    createPlain2Table()

    // The broadcast join reports `ident`'s layout over `p.b + p.c` too, and the second join reduces
    // it onto `bucket(2)`. That member has to stay over `p.b + p.c`. Reported over `p.b`, it would
    // serve the `GROUP BY p.b` as it stands, while the rows of one `b` sit in two buckets.
    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      checkAnswer(
        sql("""SELECT /*+ BROADCAST(p) */ p.b, max(p.c) FROM testcat.ns.ident i
              |JOIN testcat.ns.plain2 p ON i.id = p.b + p.c
              |JOIN testcat.ns.bucket2 t2 ON i.id = t2.id
              |GROUP BY p.b""".stripMargin),
        Seq(Row(0L, 2L), Row(1L, 2L)))
    }
  }

  test("SPARK-59887: two layouts over the same shape of a join key pair as two columns do") {
    Seq("orders", "returns").foreach(createBucketedIdTable(_, 16, numIds = 16))
    createTable("customers", Array(Column.create("id", IntegerType)), Array.empty)
    sql("INSERT INTO testcat.ns.customers VALUES " + (0 until 16).map(i => s"($i)").mkString(", "))

    // Each broadcast join reports its fact table's layout over the dimension's key too, widened to
    // the fact key's type, `bucket(16, cast(c.id as bigint))`. That needs no conf beyond the
    // defaults. The join on `c1.id = c2.id` pairs the two as they stand, since they are the same
    // function of their columns.
    val dimensions = sql(
      """SELECT a.id FROM
        |  (SELECT /*+ BROADCAST(c1) */ c1.id FROM testcat.ns.orders o
        |   JOIN testcat.ns.customers c1 ON o.id = c1.id) a
        |JOIN
        |  (SELECT /*+ BROADCAST(c2) */ c2.id FROM testcat.ns.returns r
        |   JOIN testcat.ns.customers c2 ON r.id = c2.id) b
        |ON a.id = b.id""".stripMargin)
    checkAnswer(dimensions, (0 until 16).map(Row(_)))
    assert(collectAllShuffles(dimensions.queryExecution.executedPlan).isEmpty)

    // The same for two one-side shuffles onto `bucket(n, p.b + 1)` and `bucket(4, q.b + 1)`,
    // joined on `p.b = q.b`. With `bucket(4)` on both sides they pair as they stand. With
    // `bucket(8)` on one side, `allowCompatibleTransforms` reduces it onto `bucket(4)`. Either way
    // only the two one-side shuffles are left.
    Seq(4, 8).foreach(n => createBucketedIdTable(s"bucket$n", n, numIds = 8))
    createPlainTable()
    // A second unpartitioned table, so that the two one-side shuffles are not one reused exchange.
    createPlainTable(name = "plainq")
    Seq(4, 8).foreach { n =>
      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
        val legs = sql(
          s"""SELECT l.b FROM
             |  (SELECT p.b FROM testcat.ns.bucket$n t1
             |   JOIN testcat.ns.plain p ON t1.id = p.b + 1) l
             |JOIN
             |  (SELECT q.b FROM testcat.ns.bucket4 t2
             |   JOIN testcat.ns.plainq q ON t2.id = q.b + 1) r
             |ON l.b = r.b""".stripMargin)
        checkAnswer(legs, (0 until 7).map(b => Row(b.toLong)))
        assert(collectAllShuffles(legs.queryExecution.executedPlan).size == 2, s"bucket$n")
      }
    }
  }

  test("SPARK-59887: the same shape reduced together pairs only through the same pairing") {
    Seq(12, 8, 18).foreach(n => createBucketedIdTable(s"bucket$n", n, numIds = 24))
    createPlainTable(0L until 24L)
    // A second unpartitioned table, so that the two one-side shuffles are not one reused exchange.
    createPlainTable(0L until 24L, name = "plainq")

    // Each leg shuffles its plain table onto `bucket(12, b + 1)`. The first leg then reduces
    // `bucket(12)` with `bucket(8)`, so its `b + 1` member holds buckets of 4. The second leg
    // reduces with `bucket(8)` too, with `bucket(18)`, or not at all. Only with `bucket(8)` does
    // it hold buckets of 4 as well, and only then does the final join pair the two as they stand.
    // Otherwise it holds buckets of 6 or of 12, and the final join shuffles both sides.
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      Seq(Some(8) -> 2, Some(18) -> 4, None -> 4).foreach { case (other, shuffles) =>
        val reduce = other.fold("")(n => s"JOIN testcat.ns.bucket$n u ON t.id = u.id")
        val df = sql(
          s"""SELECT l.b FROM
             |  (SELECT p.b FROM testcat.ns.bucket12 t JOIN testcat.ns.plain p ON t.id = p.b + 1
             |   JOIN testcat.ns.bucket8 u ON t.id = u.id) l
             |JOIN
             |  (SELECT q.b FROM testcat.ns.bucket12 t JOIN testcat.ns.plainq q ON t.id = q.b + 1
             |   $reduce) r
             |ON l.b = r.b""".stripMargin)
        checkAnswer(df, (0 until 23).map(b => Row(b.toLong)))
        assert(collectAllShuffles(df.queryExecution.executedPlan).size == shuffles, s"$other")
      }
    }
  }

  test("SPARK-59887: a member that cannot serve does not rank its collection") {
    createTable("t1", Array(Column.create("a", LongType), Column.create("c", LongType)),
      Array(identity("a"), identity("c")))
    sql("INSERT INTO testcat.ns.t1 VALUES (1, 1), (1, 2), (1, 3), (2, 4), (2, 5)")
    createTable("p", Array(Column.create("x", LongType), Column.create("y", LongType)),
      Array.empty)
    sql("INSERT INTO testcat.ns.p VALUES (0, 0), (0, 1), (0, 2), (1, 3), (1, 4)")
    createTable("q", Array(Column.create("m", LongType), Column.create("n", LongType),
      Column.create("z", LongType)), Array(bucket(4, "m")))
    sql("INSERT INTO testcat.ns.q VALUES (1, 0, 0), (2, 1, 3), (3, 2, 9)")

    // For clustering on `[a, x, y]`, the broadcast join's `[a, c]` and `[a, y + 1]` both
    // project to `[a]` (2 partitions). `[x + 1, y + 1]` has no template position, so it keeps
    // all 5 partitions but cannot serve. Only the 2 partitions count against `q`'s 3.
    withSQLConf(
        SQLConf.BROADCAST_HASH_JOIN_OUTPUT_PARTITIONING_EXPAND_LIMIT.key -> "32",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "false",
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_DISTRIBUTION.key -> "false",
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val df = sql(
        """SELECT /*+ BROADCAST(p) */ * FROM testcat.ns.t1
          |JOIN testcat.ns.p ON t1.a = p.x + 1 AND t1.c = p.y + 1
          |JOIN testcat.ns.q ON t1.a = q.m AND p.x = q.n AND p.y = q.z""".stripMargin)
      checkAnswer(df, Seq(Row(1L, 1L, 0L, 0L, 1L, 0L, 0L), Row(2L, 4L, 1L, 3L, 2L, 1L, 3L)))
      val plan = df.queryExecution.executedPlan
      assert(collectAllShuffles(plan).map(_.outputPartitioning.numPartitions) == Seq(3))
      assert(satisfiesRequirements(plan))
    }
  }

  test("SPARK-59901: a join key over two columns is not paired through one of them") {
    createIdentityIdTable()
    createBucketedIdTable("bucket4", 4, numIds = 8)
    createPlain2Table()
    val expected = Seq(Row(1L, 0L, 1L), Row(2L, 0L, 2L), Row(2L, 1L, 1L), Row(3L, 1L, 2L))

    // A one-side shuffle builds its partition expression over the other side's join key. That is
    // `b + c` here, or `bucket(4, b + c)` over a bucketed side. The identity form (`b + c`) pairs
    // as it stands, and the transform form at the key it takes as its argument. The second join
    // of the second query clusters on `b` and `c` separately, so `bucket(4, b + c)` takes no
    // cluster key as its argument and is no layout to shuffle onto. The second join asks what to
    // shuffle onto.
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      checkAnswer(
        sql("""SELECT i.id, p.b, p.c FROM testcat.ns.ident i
              |JOIN testcat.ns.plain2 p ON i.id = p.b + p.c""".stripMargin),
        expected)
      val second = sql("""SELECT b4.id, q.b, q.c FROM testcat.ns.bucket4 b4
                         |JOIN testcat.ns.plain2 p ON b4.id = p.b + p.c
                         |JOIN testcat.ns.plain2 q ON p.b = q.b AND p.c = q.c""".stripMargin)
      checkAnswer(second, expected)
      // `bucket(4, b + c)` does not pair under a clustering on `b` and `c`, so the second join
      // cannot reuse the first join's layout: the first join shuffles one side onto the bucket
      // template, and the second join shuffles both sides onto `b` and `c`.
      assert(collectAllShuffles(second.queryExecution.executedPlan).size === 3,
        s"the transform template does not pair under b and c:\n" +
          s"${second.queryExecution.executedPlan}")
    }
  }

  test("SPARK-62634: a literal as-of join key plans under AQE") {
    // SPARK-60277 rejects a key-dropping projection over a layout that may hold undeclared rows,
    // and the as-of path keeps its literal equi key, so the AQE re-plan tried to project the
    // reduced bucket layout down to no keys. The literal key is the transform's argument here,
    // which the layout covers, so the join plans and returns the matching rows.
    createTable("items", itemsColumns, Array(bucket(8, "id")))
    sql("INSERT INTO testcat.ns.items VALUES " +
      "(1, 'a', 1.0, cast('2020-01-01 00:00:10' as timestamp)), " +
      "(2, 'b', 2.0, cast('2020-01-01 00:00:20' as timestamp))")
    createTable("purchases", purchasesColumns, Array.empty)
    sql("INSERT INTO testcat.ns.purchases VALUES " +
      "(1, 5.0, cast('2020-01-01 00:00:05' as timestamp)), " +
      "(1, 6.0, cast('2020-01-01 00:00:15' as timestamp))")
    withSQLConf(
        SQLConf.V2_BUCKETING_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.SQL_ASOF_JOIN_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      val df = sql(
        """SELECT i.id, i.name, p.price
          |FROM testcat.ns.items i
          |LEFT ASOF JOIN testcat.ns.purchases p
          |  MATCH_CONDITION (i.arrive_time >= p.time)
          |  ON i.id = 1""".stripMargin)
      checkAnswer(df, Seq(Row(1L, "a", 5.0f), Row(2L, "b", null)))
      assert(satisfiesRequirements(df.queryExecution.executedPlan))
    }
  }

  test("SPARK-62561: a partitioned side covering one of two join keys still pairs") {
    // The keyed side is partitioned by `k2` only, while the join also names `k1`, so the V2
    // co-partition key requirement is turned off to plan the one-side shuffle. The shuffled
    // side's expression at that position is its own join key (`b + c`, the identity form).
    createTable("identK",
      Array(Column.create("k1", LongType), Column.create("k2", LongType)),
      Array(identity("k2")))
    sql("INSERT INTO testcat.ns.identK VALUES (1, 1), (2, 2), (3, 3), (4, 0)")
    createTable("plainK", Array(Column.create("k1", LongType), Column.create("b", LongType),
      Column.create("c", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.plainK VALUES (1, 0, 1), (2, 0, 2), (2, 1, 1), (3, 1, 2)")
    val expected = Seq(Row(1L, 1L, 0L, 1L), Row(2L, 2L, 0L, 2L),
      Row(2L, 2L, 1L, 1L), Row(3L, 3L, 1L, 2L))
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
        SQLConf.ADAPTIVE_FORCE_OPTIMIZE_SKEWED_JOIN.key -> "true") {
      val df = sql("""SELECT i.k1, i.k2, p.b, p.c FROM testcat.ns.identK i
                     |JOIN testcat.ns.plainK p ON i.k1 = p.k1 AND i.k2 = p.b + p.c""".stripMargin)
      checkAnswer(df, expected)
      assert(collectAllShuffles(df.queryExecution.executedPlan).size === 1,
        s"the one-side shuffle must not be repeated:\n${df.queryExecution.executedPlan}")
      assert(satisfiesRequirements(df.queryExecution.executedPlan))
    }
  }

  test("SPARK-62561: a multi-key layout pairs an identity and a transform position") {
    // The shuffled side is laid out on the keyed side's partitioning: `identity(id)` becomes the
    // shuffled side's own join key (`b + c`, the identity form), and `bucket(4, d)` is rebuilt over
    // its `d`. Both positions have to pair, one through the identity clause and one through the
    // same transform function.
    createTable("identMulti", Array(Column.create("id", LongType), Column.create("d", LongType)),
      Array(identity("id"), bucket(4, "d")))
    sql("INSERT INTO testcat.ns.identMulti VALUES (1, 1), (2, 2), (3, 3), (4, 0)")
    createTable("plain3", Array(Column.create("b", LongType), Column.create("c", LongType),
      Column.create("d", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.plain3 VALUES (0, 1, 1), (0, 2, 2), (1, 1, 2), (1, 2, 3)")
    val expected = Seq(Row(1L, 0L, 1L, 1L), Row(2L, 0L, 2L, 2L),
      Row(2L, 1L, 1L, 2L), Row(3L, 1L, 2L, 3L))
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_FORCE_OPTIMIZE_SKEWED_JOIN.key -> "true") {
      val df = sql("""SELECT i.id, p.b, p.c, p.d FROM testcat.ns.identMulti i
                     |JOIN testcat.ns.plain3 p ON i.id = p.b + p.c AND i.d = p.d""".stripMargin)
      checkAnswer(df, expected)
      assert(collectAllShuffles(df.queryExecution.executedPlan).size === 1,
        s"the one-side shuffle must not be repeated:\n${df.queryExecution.executedPlan}")
      assert(satisfiesRequirements(df.queryExecution.executedPlan))
    }
  }

  test("SPARK-62737: a pair is projected onto the positions a side with fewer keys has") {
    // `l` is partitioned on `[k, bucket(4, d)]`, and `t` on one position only, either the
    // reference-form `bucket(4, y)` or the identity-form `x`. Projected per side, the two keep two
    // positions against one and do not pair; projected per pair, `l` keeps the position the two
    // meet at and the join does not shuffle. The projection leaves one join key uncovered, so the
    // V2 co-partition key requirement is turned off.
    Seq(bucket(4, "y") -> Seq(1), identity("x") -> Seq(0)).foreach { case (transform, kept) =>
      withTable("testcat.ns.l", "testcat.ns.t") {
        createTable("l", Array(Column.create("k", LongType), Column.create("d", LongType),
          Column.create("v", LongType)), Array(identity("k"), bucket(4, "d")))
        sql("INSERT INTO testcat.ns.l VALUES (1, 1, 10), (2, 2, 20), (3, 3, 30), (1, 2, 40)")
        createTable("t", Array(Column.create("x", LongType), Column.create("y", LongType),
          Column.create("w", LongType)), Array(transform))
        sql("INSERT INTO testcat.ns.t VALUES (1, 1, 100), (2, 2, 200), (1, 2, 400), (4, 4, 500)")
        withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
            SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
            SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
          val df = sql("SELECT l.k, l.v, t.w FROM testcat.ns.l l JOIN testcat.ns.t t " +
            "ON l.k = t.x AND l.d = t.y")
          checkAnswer(df, Seq(Row(1L, 10L, 100L), Row(1L, 40L, 400L), Row(2L, 20L, 200L)))
          val plan = df.queryExecution.executedPlan
          assert(collectAllShuffles(plan).isEmpty, s"$transform: the pair is not shuffled:\n$plan")
          assert(collectAllGroupPartitions(plan).flatMap(_.joinKeyPositions) === Seq(kept),
            s"$transform: `l` keeps the position the pair meets at:\n$plan")
          assert(satisfiesRequirements(plan))
        }
      }
    }
  }

  test("SPARK-62737: a projection that would leave a cluster key uncovered is refused") {
    // `l` reports `[k, bucket(4, d)]` and `r` only `bucket(4, y)`, and the join is on both `k`
    // and `d`, both against `y`. Both layouts cover their side's cluster keys as they stand: `l`
    // names `k` and `d`, and `r`'s `bucket(4, y)` covers both `y` positions. The pair meets on
    // `bucket(4, _)` only, so planning it would drop `k` from `l`'s layout. Under the V2
    // co-partition key requirement (on by default) nothing would cover `k` after the projection,
    // so the pair is refused and the join shuffles. Without the requirement the same pair is
    // planned by grouping `l` on `bucket(4, d)`.
    withTable("testcat.ns.l", "testcat.ns.r") {
      createTable("l", Array(Column.create("k", LongType), Column.create("d", LongType),
        Column.create("v", LongType)), Array(identity("k"), bucket(4, "d")))
      sql("INSERT INTO testcat.ns.l VALUES (1, 1, 10), (1, 2, 11), (2, 2, 20), (3, 3, 30)")
      createTable("r", Array(Column.create("y", LongType), Column.create("w", LongType)),
        Array(bucket(4, "y")))
      sql("INSERT INTO testcat.ns.r VALUES (1, 100), (2, 200), (4, 400)")
      val query = s"${selectWithMergeJoinHint("l", "r")} l.k, l.d, l.v, r.w " +
        "FROM testcat.ns.l l JOIN testcat.ns.r r ON l.k = r.y AND l.d = r.y"
      val expected = Seq(Row(1L, 1L, 10L, 100L), Row(2L, 2L, 20L, 200L))

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "false",
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
        val df = sql(query)
        checkAnswer(df, expected)
        val plan = df.queryExecution.executedPlan
        // The pair is refused, so the ordinary shuffle-based join shuffles both sides onto the
        // join keys themselves.
        assert(collectAllShuffles(plan).size === 2,
          s"the projection would leave `k` uncovered, so the pair is refused:\n$plan")
        assert(collectAllGroupPartitions(plan).isEmpty,
          s"no pair is planned on the projection:\n$plan")
      }

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "false",
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
        val df = sql(query)
        checkAnswer(df, expected)
        val plan = df.queryExecution.executedPlan
        assert(collectAllShuffles(plan).isEmpty,
          s"without the requirement the pair is planned:\n$plan")
        assert(collectAllGroupPartitions(plan).flatMap(_.joinKeyPositions) === Seq(Seq(1)),
          s"`l` is projected onto `bucket(4, d)`:\n$plan")
      }
    }
  }

  test("SPARK-62737: a bucket position pairs with a bucket position over a plain function") {
    // `l` reports `bucket(4, ts)` and `r` reports `days(ts)` first and then the same bucket. Only
    // the bucket pair lines the two sides up, so the pair is planned with `r` projected onto its
    // bucket position, dropping the `days` position it cannot meet.
    withTable("testcat.ns.l", "testcat.ns.r") {
      createTable("l", Array(Column.create("ts", TimestampType), Column.create("v", LongType)),
        Array(bucket(4, "ts")))
      sql("INSERT INTO testcat.ns.l VALUES " +
        "(cast('2020-01-01 00:00:00' as timestamp), 10), " +
        "(cast('2020-01-02 00:00:00' as timestamp), 20)")
      createTable("r", Array(Column.create("ts", TimestampType), Column.create("w", LongType)),
        Array(days("ts"), bucket(4, "ts")))
      sql("INSERT INTO testcat.ns.r VALUES " +
        "(cast('2020-01-01 00:00:00' as timestamp), 100), " +
        "(cast('2020-01-03 00:00:00' as timestamp), 300)")
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
        val df = sql("SELECT l.ts, l.v, r.w FROM testcat.ns.l l JOIN testcat.ns.r r ON l.ts = r.ts")
        checkAnswer(df, Seq(Row(Timestamp.valueOf("2020-01-01 00:00:00"), 10L, 100L)))
        val plan = df.queryExecution.executedPlan
        assert(collectAllShuffles(plan).isEmpty, s"the bucket positions pair:\n$plan")
        assert(collectAllGroupPartitions(plan).flatMap(_.joinKeyPositions) === Seq(Seq(1)),
          s"`r` is projected onto its bucket position:\n$plan")
      }
    }
  }

  test("SPARK-62737: a projection that drops a join key on the other side is refused") {
    // `l` reports `bucket(4, a)` and `r` reports `[bucket(4, x), bucket(4, y)]`, and the join
    // names both `x` and `y` against `a`, so both layouts cover their side's cluster keys as they
    // stand. The matching keeps the first position of `r`, which drops `y`: only the check on
    // `r`'s projection refuses the pair, and the join shuffles.
    withTable("testcat.ns.l", "testcat.ns.r") {
      createTable("l", Array(Column.create("a", LongType), Column.create("v", LongType)),
        Array(bucket(4, "a")))
      sql("INSERT INTO testcat.ns.l VALUES (1, 10), (2, 20)")
      createTable("r", Array(Column.create("x", LongType), Column.create("y", LongType),
        Column.create("w", LongType)), Array(bucket(4, "x"), bucket(4, "y")))
      sql("INSERT INTO testcat.ns.r VALUES (1, 1, 100), (2, 2, 200), (4, 4, 400)")
      val query = s"${selectWithMergeJoinHint("l", "r")} l.a, l.v, r.w FROM testcat.ns.l l " +
        "JOIN testcat.ns.r r ON l.a = r.x AND l.a = r.y"
      val expected = Seq(Row(1L, 10L, 100L), Row(2L, 20L, 200L))

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "false",
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
        val df = sql(query)
        checkAnswer(df, expected)
        val plan = df.queryExecution.executedPlan
        assert(collectAllShuffles(plan).size === 2,
          s"the projection would leave `y` uncovered, so the pair is refused:\n$plan")
        assert(collectAllGroupPartitions(plan).isEmpty,
          s"no pair is planned on the projection:\n$plan")
      }

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "false",
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
        val df = sql(query)
        checkAnswer(df, expected)
        val plan = df.queryExecution.executedPlan
        assert(collectAllShuffles(plan).isEmpty,
          s"without the requirement the pair is planned:\n$plan")
        assert(collectAllGroupPartitions(plan).flatMap(_.joinKeyPositions) === Seq(Seq(0)),
          s"`r` is projected onto `bucket(4, x)`:\n$plan")
      }
    }
  }

  test("SPARK-62737: a pair is reordered onto the other side's order") {
    // `l` reports `[a, bucket(4, b)]` and `r` the same two keys the other way round,
    // `[bucket(4, y), x]`. Neither side drops a position, so the default co-partition key
    // requirement holds, and the pair is planned by reordering `r`; by index the two do not pair.
    // Under AQE the pairing is re-derived on each re-plan and keeps the reorder.
    Seq("false", "true").foreach { aqe =>
      withTable("testcat.ns.l", "testcat.ns.r") {
        createTable("l", Array(Column.create("a", LongType), Column.create("b", LongType),
          Column.create("v", LongType)), Array(identity("a"), bucket(4, "b")))
        sql("INSERT INTO testcat.ns.l VALUES (1, 1, 10), (2, 2, 20), (3, 3, 30)")
        createTable("r", Array(Column.create("x", LongType), Column.create("y", LongType),
          Column.create("w", LongType)), Array(bucket(4, "y"), identity("x")))
        sql("INSERT INTO testcat.ns.r VALUES (1, 1, 100), (2, 2, 200), (4, 4, 400)")
        withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
            SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
            SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
          val df = sql("SELECT l.a, l.v, r.w FROM testcat.ns.l l JOIN testcat.ns.r r " +
            "ON l.a = r.x AND l.b = r.y")
          checkAnswer(df, Seq(Row(1L, 10L, 100L), Row(2L, 20L, 200L)))
          // Read after `checkAnswer` executed the query, so an adaptive plan is final.
          val plan = df.queryExecution.executedPlan
          assert(collectAllShuffles(plan).isEmpty, s"AQE $aqe: the pair is not shuffled:\n$plan")
          assert(collectAllGroupPartitions(plan).flatMap(_.joinKeyPositions).contains(Seq(1, 0)),
            s"AQE $aqe: `r` is reordered onto the other side's order:\n$plan")
          assert(satisfiesRequirements(plan))
        }
      }
    }
  }

  test("SPARK-62737: a reordered side is replicated under partially clustered distribution") {
    // Both sides are storage-partitioned and meet only through a reorder of `r`. `l` holds key
    // (1, 1) in three splits, so partially clustered distribution spreads `l`'s splits and repeats
    // `r`'s group, which the reorder has to keep in step with the expected key counts.
    withTable("testcat.ns.l", "testcat.ns.r") {
      createTable("l", Array(Column.create("a", LongType), Column.create("b", LongType),
        Column.create("v", LongType)), Array(identity("a"), bucket(4, "b")))
      sql("INSERT INTO testcat.ns.l VALUES (1, 1, 10), (1, 1, 11), (1, 1, 12), (2, 2, 20), " +
        "(3, 3, 30), (3, 3, 31)")
      createTable("r", Array(Column.create("x", LongType), Column.create("y", LongType),
        Column.create("w", LongType)), Array(bucket(4, "y"), identity("x")))
      sql("INSERT INTO testcat.ns.r VALUES (1, 1, 100), (1, 1, 101), (2, 2, 200), (4, 4, 400)")
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true") {
        val df = sql("SELECT l.a, l.v, r.w FROM testcat.ns.l l JOIN testcat.ns.r r " +
          "ON l.a = r.x AND l.b = r.y")
        checkAnswer(df, Seq(Row(1L, 10L, 100L), Row(1L, 10L, 101L), Row(1L, 11L, 100L),
          Row(1L, 11L, 101L), Row(1L, 12L, 100L), Row(1L, 12L, 101L), Row(2L, 20L, 200L)))
        val plan = df.queryExecution.executedPlan
        assert(collectAllShuffles(plan).isEmpty, s"the pair is storage-partitioned:\n$plan")
        val groupings = collectAllGroupPartitions(plan)
          .map(g => (g.joinKeyPositions, g.ungroupingOrigin))
        assert(groupings.toSet === Set((None, Some(SPLIT_FOR_JOIN)),
          (Some(Seq(1, 0)), Some(REPLICATED_FOR_JOIN))),
          s"`l` is spread and the reordered `r` is repeated:\n$plan")
        assert(satisfiesRequirements(plan))
      }
    }
  }

  test("SPARK-62737: a reordered side that is spread feeds the expected key counts") {
    // `r` is the larger table, so partially clustered distribution spreads the reordered `r` and
    // repeats `l`'s group. The expected key counts read `r`'s projected positions, and key
    // (x, y) = (1, 2), held in three splits, tells the projected column order from `r`'s own.
    withTable("testcat.ns.l", "testcat.ns.r") {
      createTable("l", Array(Column.create("a", LongType), Column.create("b", LongType),
        Column.create("v", LongType)), Array(identity("a"), bucket(4, "b")))
      sql("INSERT INTO testcat.ns.l VALUES (1, 2, 10), (3, 4, 30)")
      createTable("r", Array(Column.create("x", LongType), Column.create("y", LongType),
        Column.create("w", LongType)), Array(bucket(4, "y"), identity("x")))
      sql("INSERT INTO testcat.ns.r VALUES (1, 2, 100), (1, 2, 101), (1, 2, 102), (3, 4, 300)")
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true") {
        val df = sql("SELECT l.a, l.v, r.w FROM testcat.ns.l l JOIN testcat.ns.r r " +
          "ON l.a = r.x AND l.b = r.y")
        checkAnswer(df, Seq(Row(1L, 10L, 100L), Row(1L, 10L, 101L), Row(1L, 10L, 102L),
          Row(3L, 30L, 300L)))
        val plan = df.queryExecution.executedPlan
        assert(collectAllShuffles(plan).isEmpty, s"the pair is storage-partitioned:\n$plan")
        val groupings = collectAllGroupPartitions(plan)
        assert(groupings.map(g => (g.joinKeyPositions, g.ungroupingOrigin)).toSet ===
          Set((None, Some(REPLICATED_FOR_JOIN)), (Some(Seq(1, 0)), Some(SPLIT_FOR_JOIN))),
          s"`l` is repeated and the reordered `r` is spread:\n$plan")
        // Key (1, 2) holds three of `r`'s splits, so the expected counts give four partitions in
        // all; reading `r`'s own column order would count one for that key and fail here.
        assert(groupings.forall(_.outputPartitioning.numPartitions === 4),
          s"the expected counts read `r`'s projected keys:\n$plan")
        assert(satisfiesRequirements(plan))
      }
    }
  }

  test("SPARK-62737: a position the other side does not have is dropped") {
    // `l` is bucketed twice on `a`. `r` has only `bucket(4, x)`, so the pair meets at the first
    // position; `bucket(8, a)` is dropped, which still leaves `a` covered under the default
    // co-partition key requirement. Under AQE the pairing is re-derived on each re-plan and keeps
    // the projection.
    Seq("false", "true").foreach { aqe =>
      withTable("testcat.ns.l", "testcat.ns.r") {
        createTable("l", Array(Column.create("a", LongType), Column.create("v", LongType)),
          Array(bucket(4, "a"), bucket(8, "a")))
        sql("INSERT INTO testcat.ns.l VALUES (0, 0), (1, 1), (4, 4), (5, 5), (12, 12)")
        createTable("r", Array(Column.create("x", LongType), Column.create("w", LongType)),
          Array(bucket(4, "x")))
        sql("INSERT INTO testcat.ns.r VALUES (0, 10), (4, 14), (5, 15), (7, 17)")
        withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
            SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
            SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
          val df = sql("SELECT l.a, l.v, r.w FROM testcat.ns.l l JOIN testcat.ns.r r ON l.a = r.x")
          checkAnswer(df, Seq(Row(0L, 0L, 10L), Row(4L, 4L, 14L), Row(5L, 5L, 15L)))
          // Read after `checkAnswer` executed the query, so an adaptive plan is final.
          val plan = df.queryExecution.executedPlan
          assert(collectAllShuffles(plan).isEmpty,
            s"AQE $aqe: the pair meets at `bucket(4, _)`:\n$plan")
          assert(collectAllGroupPartitions(plan).flatMap(_.joinKeyPositions) === Seq(Seq(0)),
            s"AQE $aqe: `l` is projected onto its first position:\n$plan")
          assert(satisfiesRequirements(plan))
        }
      }
    }
  }

  test("SPARK-62737: a position with several partners is matched to keep every position") {
    // The join keys are `(a, a, c)` against `(x, y, x)`. `bucket(4, a)` meets both of the other
    // side's positions, `bucket(4, c)` only `bucket(4, x)`. Taking the first partner for
    // `bucket(4, a)` would leave `bucket(4, c)` with none; the largest matching keeps both, with
    // `r` reordered.
    withTable("testcat.ns.l", "testcat.ns.r") {
      createTable("l", Array(Column.create("a", LongType), Column.create("c", LongType)),
        Array(bucket(4, "a"), bucket(4, "c")))
      sql("INSERT INTO testcat.ns.l VALUES (0, 0), (1, 1), (2, 2), (3, 3), (1, 2)")
      createTable("r", Array(Column.create("x", LongType), Column.create("y", LongType)),
        Array(bucket(4, "x"), bucket(4, "y")))
      sql("INSERT INTO testcat.ns.r VALUES (0, 0), (1, 1), (2, 2), (3, 0)")
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
        val df = sql(
          """SELECT l.a, l.c, r.x, r.y FROM testcat.ns.l l JOIN testcat.ns.r r
            |ON l.a = r.x AND l.a = r.y AND l.c = r.x""".stripMargin)
        checkAnswer(df, Seq(Row(0L, 0L, 0L, 0L), Row(1L, 1L, 1L, 1L), Row(2L, 2L, 2L, 2L)))
        val plan = df.queryExecution.executedPlan
        assert(collectAllShuffles(plan).isEmpty, s"both positions pair:\n$plan")
        assert(collectGroupPartitions(plan).flatMap(_.joinKeyPositions) === Seq(Seq(1, 0)),
          s"`r` is reordered so both positions pair:\n$plan")
        assert(satisfiesRequirements(plan))
      }
    }
  }

  test("SPARK-62737: a partner that pairs as it stands is preferred over a reduced one") {
    // `r` is bucketed on `x` twice. `bucket(8, a)` pairs with `bucket(8, x)` as it stands and with
    // `bucket(4, x)` through a reduce, which would coarsen `l` onto 4 buckets. The exact partner
    // keeps the finer layout.
    withTable("testcat.ns.l", "testcat.ns.r") {
      createTable("l", Array(Column.create("a", LongType), Column.create("v", LongType)),
        Array(bucket(8, "a")))
      sql("INSERT INTO testcat.ns.l VALUES (0, 0), (1, 1), (4, 4), (5, 5), (12, 12)")
      createTable("r", Array(Column.create("x", LongType), Column.create("w", LongType)),
        Array(bucket(4, "x"), bucket(8, "x")))
      sql("INSERT INTO testcat.ns.r VALUES (0, 10), (4, 14), (5, 15), (7, 17)")
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
        val df = sql("SELECT l.a, r.w FROM testcat.ns.l l JOIN testcat.ns.r r ON l.a = r.x")
        checkAnswer(df, Seq(Row(0L, 10L), Row(4L, 14L), Row(5L, 15L)))
        val plan = df.queryExecution.executedPlan
        assert(collectAllShuffles(plan).isEmpty, s"the pair is storage-partitioned:\n$plan")
        val groupings = collectAllGroupPartitions(plan)
        assert(groupings.flatMap(_.joinKeyPositions) === Seq(Seq(1)),
          s"`r` keeps `bucket(8, x)`:\n$plan")
        assert(groupings.forall(_.reducers.isEmpty), s"nothing is reduced:\n$plan")
        assert(satisfiesRequirements(plan))
      }
    }
  }

  test("SPARK-62737: a standing pair is kept in either join order") {
    // `l` is bucketed twice on `a` (4 and 8 buckets), `r` once on `x` (8 buckets). `bucket(8, a)`
    // pairs with `bucket(8, x)` as it stands, and `bucket(4, a)` only through a reduce; the
    // standing pair is taken, so both join orders run on 8 partitions and reduce nothing.
    withTable("testcat.ns.l", "testcat.ns.r") {
      createTable("l", Array(Column.create("a", LongType), Column.create("v", LongType)),
        Array(bucket(4, "a"), bucket(8, "a")))
      sql("INSERT INTO testcat.ns.l VALUES (0, 0), (1, 1), (4, 4), (5, 5), (12, 12)")
      createTable("r", Array(Column.create("x", LongType), Column.create("w", LongType)),
        Array(bucket(8, "x")))
      sql("INSERT INTO testcat.ns.r VALUES (0, 10), (4, 14), (5, 15), (7, 17)")
      Seq(
        "SELECT l.a, l.v, r.w FROM testcat.ns.l l JOIN testcat.ns.r r ON l.a = r.x",
        "SELECT l.a, l.v, r.w FROM testcat.ns.r r JOIN testcat.ns.l l ON l.a = r.x").foreach {
        query =>
          withSQLConf(
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
              SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
              SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
            val df = sql(query)
            checkAnswer(df, Seq(Row(0L, 0L, 10L), Row(4L, 4L, 14L), Row(5L, 5L, 15L)))
            val plan = df.queryExecution.executedPlan
            assert(collectAllShuffles(plan).isEmpty, s"the pair is storage-partitioned:\n$plan")
            assert(collectAllGroupPartitions(plan).flatMap(_.joinKeyPositions) === Seq(Seq(1)),
              s"`l` keeps `bucket(8, a)`:\n$plan")
            assert(collectAllGroupPartitions(plan).forall(_.reducers.isEmpty),
              s"nothing is reduced:\n$plan")
          }
      }
    }
  }

  test("SPARK-62737: a standing pair that covers the join keys wins over a reduce") {
    // The largest matching gives `bucket(4, y)` to `bucket(8, a)` through a reduce, which leaves
    // `b` uncovered. The standing matching keeps `bucket(4, a)` and `bucket(4, b)` and pairs every
    // position, so the join is planned instead of shuffled.
    withTable("testcat.ns.l", "testcat.ns.r") {
      createTable("l", Array(Column.create("a", LongType), Column.create("b", LongType),
        Column.create("v", LongType)), Array(bucket(4, "a"), bucket(8, "a"), bucket(4, "b")))
      sql("INSERT INTO testcat.ns.l VALUES (0, 0, 0), (1, 1, 1), (4, 0, 4), (5, 1, 5), " +
        "(12, 0, 12)")
      createTable("r", Array(Column.create("x", LongType), Column.create("y", LongType),
        Column.create("w", LongType)), Array(bucket(4, "x"), bucket(4, "y")))
      sql("INSERT INTO testcat.ns.r VALUES (0, 0, 10), (4, 0, 14), (5, 1, 15), (7, 1, 17)")
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
        val df = sql("SELECT l.a, l.b, l.v, r.w FROM testcat.ns.l l JOIN testcat.ns.r r " +
          "ON l.a = r.x AND l.b = r.y AND l.a = r.y")
        checkAnswer(df, Seq(Row(0L, 0L, 0L, 10L)))
        val plan = df.queryExecution.executedPlan
        assert(collectAllShuffles(plan).isEmpty, s"the pair is storage-partitioned:\n$plan")
        assert(collectAllGroupPartitions(plan).flatMap(_.joinKeyPositions) === Seq(Seq(0, 2)),
          s"`l` keeps `bucket(4, a)` and `bucket(4, b)`:\n$plan")
      }
    }
  }

  test("SPARK-62737: the matching keeps the plan of an in-order pair") {
    // `l` is partitioned by `[identity(c), bucket(8, c), bucket(8, a)]` and `r` by
    // `[identity(y), bucket(4, y), bucket(8, y)]`, joined on `a` and `c` against `y`. The standing
    // matching pairs two positions and needs a reduce for the third, so the index-aligned pairing
    // is kept, which reduces `bucket(8, c)` and keeps `bucket(8, a)`, the key of the GROUP BY
    // above.
    withTable("testcat.ns.l", "testcat.ns.r") {
      createTable("l", Array(Column.create("a", LongType), Column.create("c", LongType)),
        Array(identity("c"), bucket(8, "c"), bucket(8, "a")))
      sql("INSERT INTO testcat.ns.l VALUES " +
        (0 until 64).map(i => s"(${i % 13}, ${i % 7})").mkString(", "))
      createTable("r", Array(Column.create("y", LongType), Column.create("w", LongType)),
        Array(identity("y"), bucket(4, "y"), bucket(8, "y")))
      sql("INSERT INTO testcat.ns.r VALUES " + (0 until 20).map(i => s"($i, $i)").mkString(", "))
      val query = "SELECT a, count(*) FROM (SELECT l.a, l.c, r.w FROM testcat.ns.l l " +
        "LEFT JOIN testcat.ns.r r ON l.a = r.y AND l.c = r.y) GROUP BY a"
      val expected = withSQLConf(SQLConf.V2_BUCKETING_ENABLED.key -> "false") {
        spark.sql(query).collect().toSeq
      }
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true") {
        val df = sql(query)
        checkAnswer(df, expected)
        val plan = df.queryExecution.executedPlan
        assert(collectAllShuffles(plan).isEmpty, s"the pair is storage-partitioned:\n$plan")
        val join = collect(plan) { case j: SortMergeJoinExec => j }.head
        assert(join.outputPartitioning.numPartitions === 45,
          s"the in-order pair keeps `bucket(8, a)`:\n$plan")
        assert(collectAllGroupPartitions(plan).map(_.outputPartitioning.numPartitions).sorted ===
          Seq(8, 45, 45), s"the aggregate runs on 8 partitions:\n$plan")
      }
    }
  }

  test("SPARK-62737: a marked pair refused on the subset check is tried on another") {
    // `l` is the shuffled, preserved side of a RIGHT JOIN, so it reports a marked `[k]` whose
    // declared keys are `ident`'s `{1, 2}`. `r` is a broadcast join's output and reports
    // `[x + y, z]`, where `x + y` is its own cluster key. The first largest matching pairs `k`
    // with `x + y`, whose keys `{1, 3}` are not within the declared ones, so the marked subset
    // check refuses it. The matching that gives that pair up takes `z`, whose keys `{1}` are
    // within them, so the pair is planned and nothing is shuffled above the one-side shuffle.
    withTable("testcat.ns.ident", "testcat.ns.plain", "testcat.ns.s", "testcat.ns.b") {
      createTable("ident", Array(Column.create("id", LongType)), Array(identity("id")))
      sql("INSERT INTO testcat.ns.ident VALUES (1), (2)")
      createTable("plain", Array(Column.create("k", LongType)), Array.empty)
      sql("INSERT INTO testcat.ns.plain VALUES (1), (2), (7)")
      createTable("s", Array(Column.create("a", LongType), Column.create("z", LongType)),
        Array(identity("a"), identity("z")))
      sql("INSERT INTO testcat.ns.s VALUES (1, 1), (3, 1)")
      createTable("b", Array(Column.create("x", LongType), Column.create("y", LongType)),
        Array.empty)
      sql("INSERT INTO testcat.ns.b VALUES (1, 0), (3, 0)")
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
        val df = sql(
          """SELECT l.k, r.x, r.y, r.z FROM
            |  (SELECT p.k FROM testcat.ns.ident i RIGHT JOIN testcat.ns.plain p
            |   ON i.id = p.k) l
            |JOIN
            |  (SELECT /*+ BROADCAST(b) */ b.x, b.y, s.z FROM testcat.ns.s s
            |   JOIN testcat.ns.b b ON s.a = b.x + b.y) r
            |ON l.k = r.x + r.y AND l.k = r.z""".stripMargin)
        checkAnswer(df, Seq(Row(1L, 1L, 0L, 1L)))
        val plan = df.queryExecution.executedPlan
        assert(collectAllShuffles(plan).size === 1,
          s"the join must pair without a shuffle above the one-side shuffle:\n$plan")
        assert(satisfiesRequirements(plan))
      }
    }
  }

  test("SPARK-62737: a pairing refused on a coverage check is tried on another") {
    // `l` is bucketed on `a` and `b`, and `r` on `x` and `y`, joined on `a = x`, `a = y` and
    // `b = y`. The preferred matching pairs the two `a` positions and leaves `b` uncovered, which
    // the co-partition key requirement refuses; giving that pair up keeps `b` and plans the join.
    withTable("testcat.ns.l", "testcat.ns.r") {
      createTable("l", Array(Column.create("a", LongType), Column.create("b", LongType)),
        Array(bucket(4, "a"), bucket(8, "a"), bucket(8, "b")))
      sql("INSERT INTO testcat.ns.l VALUES (1, 1), (2, 2), (3, 3)")
      createTable("r", Array(Column.create("x", LongType), Column.create("y", LongType),
        Column.create("w", LongType)), Array(bucket(4, "x"), bucket(8, "y")))
      sql("INSERT INTO testcat.ns.r VALUES (1, 1, 100), (2, 2, 200), (4, 4, 400)")
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
        val df = sql("SELECT l.a, l.b, r.w FROM testcat.ns.l l JOIN testcat.ns.r r " +
          "ON l.a = r.x AND l.a = r.y AND l.b = r.y")
        checkAnswer(df, Seq(Row(1L, 1L, 100L), Row(2L, 2L, 200L)))
        val plan = df.queryExecution.executedPlan
        assert(collectAllShuffles(plan).isEmpty, s"the pair is storage-partitioned:\n$plan")
        assert(collectAllGroupPartitions(plan).flatMap(_.joinKeyPositions) === Seq(Seq(0, 2)),
          s"`l` keeps `bucket(8, b)`:\n$plan")
        assert(satisfiesRequirements(plan))
      }
    }
  }

  test("SPARK-62737: a reordered side is paired through a reduce") {
    // `l` reports `[a, bucket(8, b)]` and `r` the same keys the other way round, with a coarser
    // bucket: `[bucket(4, y), x]`. The pair is planned by reordering `r`, and then reduces `l`'s
    // `bucket(8, b)` onto `bucket(4, y)`, so the reducers must line up with the reordered
    // positions.
    withTable("testcat.ns.l", "testcat.ns.r") {
      createTable("l", Array(Column.create("a", LongType), Column.create("b", LongType),
        Column.create("v", LongType)), Array(identity("a"), bucket(8, "b")))
      sql("INSERT INTO testcat.ns.l VALUES (1, 1, 10), (1, 5, 15), (2, 2, 20), (3, 7, 30)")
      createTable("r", Array(Column.create("x", LongType), Column.create("y", LongType),
        Column.create("w", LongType)), Array(bucket(4, "y"), identity("x")))
      sql("INSERT INTO testcat.ns.r VALUES (1, 1, 100), (1, 5, 150), (2, 2, 200), (3, 3, 300)")
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
        val df = sql("SELECT l.a, l.v, r.w FROM testcat.ns.l l JOIN testcat.ns.r r " +
          "ON l.a = r.x AND l.b = r.y")
        checkAnswer(df, Seq(Row(1L, 10L, 100L), Row(1L, 15L, 150L), Row(2L, 20L, 200L)))
        val plan = df.queryExecution.executedPlan
        assert(collectAllShuffles(plan).isEmpty, s"the pair is storage-partitioned:\n$plan")
        val groupings = collectAllGroupPartitions(plan)
        assert(groupings.flatMap(_.joinKeyPositions).contains(Seq(1, 0)),
          s"`r` is reordered onto the other side's order:\n$plan")
        assert(groupings.exists(_.reducers.isDefined), s"`l` is reduced:\n$plan")
        assert(satisfiesRequirements(plan))
      }
    }
  }

  test("SPARK-62737: a projected pair keeps the rows of an outer join") {
    // An outer join reports one side's partitioning only, so a misaligned projection would not
    // show above it. Both a dropped position and a reordered side are checked against the answer
    // the query gives without storage-partitioned join.
    withTable("testcat.ns.l", "testcat.ns.r", "testcat.ns.l2", "testcat.ns.r2") {
      createTable("l", Array(Column.create("a", LongType), Column.create("v", LongType)),
        Array(bucket(4, "a"), bucket(8, "a")))
      sql("INSERT INTO testcat.ns.l VALUES (0, 0), (1, 1), (4, 4), (5, 5), (12, 12)")
      createTable("r", Array(Column.create("x", LongType), Column.create("w", LongType)),
        Array(bucket(4, "x")))
      sql("INSERT INTO testcat.ns.r VALUES (0, 10), (4, 14), (5, 15), (7, 17)")
      createTable("l2", Array(Column.create("a", LongType), Column.create("b", LongType),
        Column.create("v", LongType)), Array(identity("a"), bucket(4, "b")))
      sql("INSERT INTO testcat.ns.l2 VALUES (1, 1, 10), (2, 2, 20), (3, 3, 30)")
      createTable("r2", Array(Column.create("x", LongType), Column.create("y", LongType),
        Column.create("w", LongType)), Array(bucket(4, "y"), identity("x")))
      sql("INSERT INTO testcat.ns.r2 VALUES (1, 1, 100), (2, 2, 200), (4, 4, 400)")
      val queries = Seq(
        "dropped" ->
          "SELECT l.a, l.v, r.x, r.w FROM testcat.ns.l l %s testcat.ns.r r ON l.a = r.x",
        "reordered" -> ("SELECT l.a, l.v, r.x, r.w FROM testcat.ns.l2 l %s testcat.ns.r2 r " +
          "ON l.a = r.x AND l.b = r.y"))
      for {
        (name, template) <- queries
        joinType <- Seq("LEFT OUTER JOIN", "RIGHT OUTER JOIN", "FULL OUTER JOIN")
      } {
        val query = template.format(joinType)
        val expected = withSQLConf(SQLConf.V2_BUCKETING_ENABLED.key -> "false") {
          sql(query).collect().toSeq
        }
        withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
            SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
            SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
          val df = sql(query)
          checkAnswer(df, expected)
          val plan = df.queryExecution.executedPlan
          assert(collectAllShuffles(plan).isEmpty, s"$name $joinType is not shuffled:\n$plan")
          assert(collectAllGroupPartitions(plan).exists(_.joinKeyPositions.isDefined),
            s"$name $joinType projects a side:\n$plan")
          assert(satisfiesRequirements(plan))
        }
      }
    }
  }

  test("SPARK-62615: a transform argument that is a composite join key satisfies") {
    // The join key is `x + y` and `b`, so the one-side shuffle rebuilds the keyed side's
    // `bucket(4, id1)` and `bucket(4, id2)` over them. Both rebuilt positions are functions of
    // the join key, so the layout satisfies its distribution and the plan validates.
    createTable("bucketPair", Array(Column.create("id1", LongType),
      Column.create("id2", LongType)), Array(bucket(4, "id1"), bucket(4, "id2")))
    sql("INSERT INTO testcat.ns.bucketPair VALUES (1, 1), (2, 1), (2, 2), (3, 2)")
    createTable("plainXY", Array(Column.create("x", LongType), Column.create("y", LongType),
      Column.create("b", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.plainXY VALUES (0, 1, 1), (0, 2, 1), (1, 1, 2), (1, 2, 2)")
    val expected = Seq(Row(1L, 1L, 0L, 1L, 1L), Row(2L, 1L, 0L, 2L, 1L),
      Row(2L, 2L, 1L, 1L, 2L), Row(3L, 2L, 1L, 2L, 2L))
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      val df = sql(
        """SELECT k.id1, k.id2, p.x, p.y, p.b FROM testcat.ns.bucketPair k
          |JOIN testcat.ns.plainXY p ON k.id1 = p.x + p.y AND k.id2 = p.b""".stripMargin)
      checkAnswer(df, expected)
      assert(collectAllShuffles(df.queryExecution.executedPlan).size === 1,
        s"the one-side shuffle lays `plainXY` out once:\n" +
          s"${df.queryExecution.executedPlan}")
      assert(satisfiesRequirements(df.queryExecution.executedPlan),
        s"the rebuilt positions are functions of the join key:\n" +
          s"${df.queryExecution.executedPlan}")
    }
  }

  test("SPARK-62615: a transform whose argument is a composite key pairs with the same transform") {
    // The first join leaves `plainXY` on `[bucket(4, x + y), bucket(4, b)]`. The second join keys
    // on `x + y`; the `bucket(4, x + y)` position pairs with the other side's `bucket(4, id)`, so
    // it is projected rather than shuffled.
    createTable("bucketPair", Array(Column.create("id1", LongType),
      Column.create("id2", LongType)), Array(bucket(4, "id1"), bucket(4, "id2")))
    sql("INSERT INTO testcat.ns.bucketPair VALUES (1, 1), (2, 1), (2, 2), (3, 2)")
    createTable("plainXY", Array(Column.create("x", LongType), Column.create("y", LongType),
      Column.create("b", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.plainXY VALUES (0, 1, 1), (0, 2, 1), (1, 1, 2), (1, 2, 2)")
    createTable("bucketId", Array(Column.create("id", LongType)), Array(bucket(4, "id")))
    sql("INSERT INTO testcat.ns.bucketId VALUES (1), (2), (3)")
    val expected = Seq(Row(1L, 1L, 0L, 1L, 1L, 1L), Row(2L, 1L, 0L, 2L, 1L, 2L),
      Row(2L, 2L, 1L, 1L, 2L, 2L), Row(3L, 2L, 1L, 2L, 2L, 3L))
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
      val df = sql(
        """SELECT k.id1, k.id2, p.x, p.y, p.b, q.id FROM testcat.ns.bucketPair k
          |JOIN testcat.ns.plainXY p ON k.id1 = p.x + p.y AND k.id2 = p.b
          |JOIN testcat.ns.bucketId q ON p.x + p.y = q.id""".stripMargin)
      checkAnswer(df, expected)
      assert(collectAllShuffles(df.queryExecution.executedPlan).size === 1,
        s"the second join pairs instead of shuffling:\n" +
          s"${df.queryExecution.executedPlan}")
      assert(satisfiesRequirements(df.queryExecution.executedPlan),
        s"both joins are co-partitioned:\n${df.queryExecution.executedPlan}")
    }
    // A different transform over the same key does not pair: the two layouts describe different
    // functions of the key, so the second join is laid out again.
    createTable("bucket8Id", Array(Column.create("id", LongType)), Array(bucket(8, "id")))
    sql("INSERT INTO testcat.ns.bucket8Id VALUES (1), (2), (3)")
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "false",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false") {
      val df = sql(
        """SELECT k.id1, k.id2, p.x, p.y, p.b, q.id FROM testcat.ns.bucketPair k
          |JOIN testcat.ns.plainXY p ON k.id1 = p.x + p.y AND k.id2 = p.b
          |JOIN testcat.ns.bucket8Id q ON p.x + p.y = q.id""".stripMargin)
      checkAnswer(df, expected)
      assert(collectAllShuffles(df.queryExecution.executedPlan).size === 2,
        s"a different bucket count does not pair:\n" +
          s"${df.queryExecution.executedPlan}")
    }
  }

  test("SPARK-62615: a scanned transform reduces onto the shuffled layout") {
    // The first join leaves `plainXY` on `[bucket(4, x + y), bucket(4, b)]`. The second join keys
    // on `x + y`; the scanned `bucket(8, id)` position pairs with `bucket(4, x + y)` through the
    // key both take as their transform's argument, so the scanned side reduces onto 4 buckets
    // instead of shuffling. Bucket numbers of 5 differ under 4 and 8, so a wrong reduce misses it.
    createTable("bucketPair", Array(Column.create("id1", LongType),
      Column.create("id2", LongType)), Array(bucket(4, "id1"), bucket(4, "id2")))
    sql("INSERT INTO testcat.ns.bucketPair VALUES (1, 1), (2, 1), (2, 2), (3, 2), (5, 2)")
    createTable("plainXY", Array(Column.create("x", LongType), Column.create("y", LongType),
      Column.create("b", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.plainXY VALUES (0, 1, 1), (0, 2, 1), (1, 1, 2), (1, 2, 2), " +
      "(2, 3, 2)")
    createTable("bucket8Id", Array(Column.create("id", LongType)), Array(bucket(8, "id")))
    sql("INSERT INTO testcat.ns.bucket8Id VALUES (1), (2), (3), (5)")
    val expected = Seq(Row(1L, 1L, 0L, 1L, 1L, 1L), Row(2L, 1L, 0L, 2L, 1L, 2L),
      Row(2L, 2L, 1L, 1L, 2L, 2L), Row(3L, 2L, 1L, 2L, 2L, 3L), Row(5L, 2L, 2L, 3L, 2L, 5L))
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
      val df = sql(
        """SELECT k.id1, k.id2, p.x, p.y, p.b, q.id FROM testcat.ns.bucketPair k
          |JOIN testcat.ns.plainXY p ON k.id1 = p.x + p.y AND k.id2 = p.b
          |JOIN testcat.ns.bucket8Id q ON p.x + p.y = q.id""".stripMargin)
      checkAnswer(df, expected)
      val plan = df.queryExecution.executedPlan
      assert(collectAllShuffles(plan).size === 1,
        s"the second join reduces the scanned side instead of shuffling:\n$plan")
      assert(satisfiesRequirements(plan), s"the reduced pair is co-partitioned:\n$plan")
    }
  }

  test("SPARK-62615: a shuffled transform reduces onto the scanned layout") {
    // `bucketPair` is bucketed by `bucket(8, id1)`, so the first join leaves `plainXY` on
    // `[bucket(8, x + y), bucket(4, b)]`. The second join keys on `x + y` against `bucket(4, id)`;
    // the two transforms take the same key as their argument, so the shuffled side reduces onto
    // the scanned side's 4 buckets instead of shuffling again.
    createTable("bucketPair", Array(Column.create("id1", LongType),
      Column.create("id2", LongType)), Array(bucket(8, "id1"), bucket(4, "id2")))
    sql("INSERT INTO testcat.ns.bucketPair VALUES (1, 1), (2, 1), (2, 2), (3, 2), (5, 2)")
    createTable("plainXY", Array(Column.create("x", LongType), Column.create("y", LongType),
      Column.create("b", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.plainXY VALUES (0, 1, 1), (0, 2, 1), (1, 1, 2), (1, 2, 2), " +
      "(2, 3, 2)")
    createTable("bucketId", Array(Column.create("id", LongType)), Array(bucket(4, "id")))
    sql("INSERT INTO testcat.ns.bucketId VALUES (1), (2), (3), (5)")
    val expected = Seq(Row(1L, 1L, 0L, 1L, 1L, 1L), Row(2L, 1L, 0L, 2L, 1L, 2L),
      Row(2L, 2L, 1L, 1L, 2L, 2L), Row(3L, 2L, 1L, 2L, 2L, 3L), Row(5L, 2L, 2L, 3L, 2L, 5L))
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
      val df = sql(
        """SELECT k.id1, k.id2, p.x, p.y, p.b, q.id FROM testcat.ns.bucketPair k
          |JOIN testcat.ns.plainXY p ON k.id1 = p.x + p.y AND k.id2 = p.b
          |JOIN testcat.ns.bucketId q ON p.x + p.y = q.id""".stripMargin)
      checkAnswer(df, expected)
      val plan = df.queryExecution.executedPlan
      assert(collectAllShuffles(plan).size === 1,
        s"the second join reduces the shuffled side instead of shuffling:\n$plan")
      assert(satisfiesRequirements(plan), s"the reduced pair is co-partitioned:\n$plan")
    }
  }

  test("SPARK-62615: a projection drops a multi-column expression it cannot keep") {
    // The first join lays `plainXY` out on `[bucket(4, x + y), bucket(4, b)]`. The window clusters
    // on `b`: `bucket(4, x + y)` is dropped by the projection and must not veto it, while
    // `bucket(4, b)` is a function of the key. Grouping onto it merges partitions, so a node does
    // the grouping instead of a shuffle.
    createTable("bucketPair", Array(Column.create("id1", LongType),
      Column.create("id2", LongType)), Array(bucket(4, "id1"), bucket(4, "id2")))
    sql("INSERT INTO testcat.ns.bucketPair VALUES (1, 1), (2, 1), (2, 2), (3, 2)")
    createTable("plainXY", Array(Column.create("x", LongType), Column.create("y", LongType),
      Column.create("b", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.plainXY VALUES (0, 1, 1), (0, 2, 1), (1, 1, 2), (1, 2, 2)")
    val expected = Seq(Row(1L, 0L, 1L, 2L), Row(1L, 0L, 2L, 2L),
      Row(2L, 1L, 1L, 2L), Row(2L, 1L, 2L, 2L))
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val df = sql(
        """SELECT p.b, p.x, p.y, count(*) OVER (PARTITION BY p.b) AS cnt
          |FROM testcat.ns.bucketPair k
          |JOIN testcat.ns.plainXY p ON k.id1 = p.x + p.y AND k.id2 = p.b""".stripMargin)
      checkAnswer(df, expected)
      assert(collectAllShuffles(df.queryExecution.executedPlan).size === 1,
        s"the window must group onto b instead of shuffling:\n" +
          s"${df.queryExecution.executedPlan}")
      assert(collectAllGroupPartitions(df.queryExecution.executedPlan).exists(
        _.joinKeyPositions.isDefined), "the window must group the join output onto b")
      assert(satisfiesRequirements(df.queryExecution.executedPlan))
    }
  }

  test("SPARK-62615: a projection refuses a multi-column expression that covers a key") {
    // The first join lays `plainXY` out on `[bucket(4, x + y), bucket(4, b)]`. The window clusters
    // on `x`: `bucket(4, x + y)` carries `x` by reference but also depends on `y`, so keeping it
    // would split rows sharing `x` and give each count 1 instead of 2. The layout must shuffle.
    createTable("bucketPair", Array(Column.create("id1", LongType),
      Column.create("id2", LongType)), Array(bucket(4, "id1"), bucket(4, "id2")))
    sql("INSERT INTO testcat.ns.bucketPair VALUES (1, 1), (2, 1), (2, 2), (3, 2)")
    createTable("plainXY", Array(Column.create("x", LongType), Column.create("y", LongType),
      Column.create("b", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.plainXY VALUES (0, 1, 1), (0, 2, 1), (1, 1, 2), (1, 2, 2)")
    val expected = Seq(Row(1L, 0L, 1L, 2L), Row(1L, 0L, 2L, 2L),
      Row(2L, 1L, 1L, 2L), Row(2L, 1L, 2L, 2L))
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val df = sql(
        """SELECT p.b, p.x, p.y, count(*) OVER (PARTITION BY p.x) AS cnt
          |FROM testcat.ns.bucketPair k
          |JOIN testcat.ns.plainXY p ON k.id1 = p.x + p.y AND k.id2 = p.b""".stripMargin)
      checkAnswer(df, expected)
      assert(collectAllShuffles(df.queryExecution.executedPlan).size === 2,
        s"the window cannot group onto bucket(4, x + y):\n" +
          s"${df.queryExecution.executedPlan}")
      assert(satisfiesRequirements(df.queryExecution.executedPlan))
    }
  }

  test("SPARK-62615: a projection drops a covering position that is not a function of the keys") {
    // The first join lays `plainXY` out on `[bucket(4, x + y), bucket(4, b)]`. The window clusters
    // on `x` and `b`: `bucket(4, x + y)` covers `x` but reads `y`, so it is dropped, while
    // `bucket(4, b)` is a function of both keys and groups the window instead of shuffling.
    createTable("bucketPair", Array(Column.create("id1", LongType),
      Column.create("id2", LongType)), Array(bucket(4, "id1"), bucket(4, "id2")))
    sql("INSERT INTO testcat.ns.bucketPair VALUES (1, 1), (2, 1), (2, 2), (3, 2)")
    createTable("plainXY", Array(Column.create("x", LongType), Column.create("y", LongType),
      Column.create("b", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.plainXY VALUES (0, 1, 1), (0, 2, 1), (1, 1, 2), (1, 2, 2)")
    val expected = Seq(Row(0L, 1L, 1L, 2L), Row(0L, 2L, 1L, 2L),
      Row(1L, 1L, 2L, 2L), Row(1L, 2L, 2L, 2L))
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val df = sql(
        """SELECT p.x, p.y, p.b, count(*) OVER (PARTITION BY p.x, p.b) AS cnt
          |FROM testcat.ns.bucketPair k
          |JOIN testcat.ns.plainXY p ON k.id1 = p.x + p.y AND k.id2 = p.b""".stripMargin)
      checkAnswer(df, expected)
      assert(collectAllShuffles(df.queryExecution.executedPlan).size === 1,
        s"the window must group onto b instead of shuffling:\n" +
          s"${df.queryExecution.executedPlan}")
      assert(collectAllGroupPartitions(df.queryExecution.executedPlan).exists(
        _.joinKeyPositions.contains(Seq(1))),
        "the window must group the join output onto position 1, dropping position 0")
      assert(satisfiesRequirements(df.queryExecution.executedPlan))
    }
  }

  test("SPARK-62615: a projection keeps a single-reference key expression") {
    // The first join lays `plainBE` out on `[b + 1, e]`. The second join keys on `b + 1` against
    // `z`: the position that is the key itself is kept and the other one is dropped, so the join
    // groups onto `b + 1` under the subset flag. Two partitions share `b + 1 = 1`, so the
    // projection merges them. With the flag off it shuffles.
    createTable("identPair", Array(Column.create("id", LongType),
      Column.create("d", LongType)), Array(identity("id"), identity("d")))
    sql("INSERT INTO testcat.ns.identPair VALUES (1, 10), (1, 20), (2, 20)")
    createTable("plainBE", Array(Column.create("b", LongType),
      Column.create("e", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.plainBE VALUES (0, 10), (0, 20), (1, 20)")
    createTable("identZ", Array(Column.create("z", LongType)), Array(identity("z")))
    sql("INSERT INTO testcat.ns.identZ VALUES (1), (2)")
    val expected = Seq(Row(1L, 0L, 10L, 1L), Row(1L, 0L, 20L, 1L), Row(2L, 1L, 20L, 2L))
    Seq(true, false).foreach { adaptive =>
      Seq(true, false).foreach { subset =>
        withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> subset.toString) {
          val df = sql(
            """SELECT i.id, p.b, p.e, z.z FROM testcat.ns.identPair i
              |JOIN testcat.ns.plainBE p ON i.id = p.b + 1 AND i.d = p.e
              |JOIN testcat.ns.identZ z ON p.b + 1 = z.z""".stripMargin)
          checkAnswer(df, expected)
          val shuffles = collectAllShuffles(df.queryExecution.executedPlan).size
          assert(shuffles === (if (subset) 1 else 2),
            s"subset=$subset must leave ${if (subset) 1 else 2} shuffles:\n" +
              s"${df.queryExecution.executedPlan}")
          assert(satisfiesRequirements(df.queryExecution.executedPlan))
        }
      }
    }
  }

  test("SPARK-62615: a projection keeps a multi-column key expression") {
    // The first join lays `plainXY` out on `[x + y, b]`. The second join keys on `x + y` against
    // `id`: the multi-column position is itself the cluster key, so keeping it cannot split the
    // rows sharing a key. It is kept under the subset flag and shuffled otherwise.
    createTable("identPair2", Array(Column.create("id1", LongType),
      Column.create("id2", LongType)), Array(identity("id1"), identity("id2")))
    sql("INSERT INTO testcat.ns.identPair2 VALUES (1, 1), (2, 2)")
    createTable("plainXY", Array(Column.create("x", LongType), Column.create("y", LongType),
      Column.create("b", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.plainXY VALUES (0, 1, 1), (1, 1, 2)")
    createTable("identId", Array(Column.create("id", LongType)), Array(identity("id")))
    sql("INSERT INTO testcat.ns.identId VALUES (1), (2)")
    val expected = Seq(Row(1L, 1L, 0L, 1L, 1L, 1L), Row(2L, 2L, 1L, 1L, 2L, 2L))
    Seq(true, false).foreach { adaptive =>
      Seq(true, false).foreach { subset =>
        withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> subset.toString) {
          val df = sql(
            """SELECT k.id1, k.id2, p.x, p.y, p.b, q.id FROM testcat.ns.identPair2 k
              |JOIN testcat.ns.plainXY p ON k.id1 = p.x + p.y AND k.id2 = p.b
              |JOIN testcat.ns.identId q ON p.x + p.y = q.id""".stripMargin)
          checkAnswer(df, expected)
          val shuffles = collectAllShuffles(df.queryExecution.executedPlan).size
          assert(shuffles === (if (subset) 1 else 2),
            s"subset=$subset must leave ${if (subset) 1 else 2} shuffles:\n" +
              s"${df.queryExecution.executedPlan}")
          assert(satisfiesRequirements(df.queryExecution.executedPlan))
        }
      }
    }
  }

  test("SPARK-62615: a projection keeps a position over several cluster keys") {
    // The join lays `plainXY` out on `[x + y, b]`. The window partitions by `x` and `y`, so
    // `x + y` is a function of both cluster keys and is kept, while `b` is dropped. The rows of
    // `(1, 1)` come from two partitions, `(2, 1)` and `(2, 2)`, which the projection merges.
    createTable("identPair2", Array(Column.create("id1", LongType),
      Column.create("id2", LongType)), Array(identity("id1"), identity("id2")))
    sql("INSERT INTO testcat.ns.identPair2 VALUES (1, 1), (2, 1), (2, 2), (3, 2)")
    createTable("plainXY", Array(Column.create("x", LongType), Column.create("y", LongType),
      Column.create("b", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.plainXY VALUES " +
      "(0, 1, 1), (0, 2, 1), (1, 1, 1), (1, 1, 2), (2, 0, 2), (2, 1, 2)")
    val expected = Seq(Row(0L, 1L, 1), Row(0L, 2L, 1), Row(1L, 1L, 1), Row(1L, 1L, 2),
      Row(2L, 0L, 1), Row(2L, 1L, 1))
    Seq(true, false).foreach { adaptive =>
      Seq(true, false).foreach { subset =>
        withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> subset.toString) {
          val df = sql(
            """SELECT p.x, p.y, row_number() OVER (PARTITION BY p.x, p.y ORDER BY k.id2)
              |FROM testcat.ns.identPair2 k
              |JOIN testcat.ns.plainXY p ON k.id1 = p.x + p.y AND k.id2 = p.b""".stripMargin)
          checkAnswer(df, expected)
          assert(collectAllShuffles(df.queryExecution.executedPlan).size ===
            (if (subset) 1 else 2))
          assert(satisfiesRequirements(df.queryExecution.executedPlan))
        }
      }
    }
  }

  test("SPARK-62615: a transform pairs only at the key position it is applied to") {
    // The two joins lay `lTab` out on `bucket(4, b - 1)` and `rTab` on `bucket(4, x + 1)`. The
    // final join keys on `b - 1 = x` and `b = x + 1`, so the left layout is a function of the
    // first key position and the right layout of the second: pairing them would put matching
    // rows in adjacent buckets and lose every match.
    createTable("aTab", Array(Column.create("k", LongType)), Array(bucket(4, "k")))
    sql("INSERT INTO testcat.ns.aTab VALUES (0), (1), (2), (3)")
    createTable("cTab", Array(Column.create("k", LongType)), Array(bucket(4, "k")))
    sql("INSERT INTO testcat.ns.cTab VALUES (0), (1), (2), (3)")
    createTable("lTab", Array(Column.create("b", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.lTab VALUES (1), (2), (3)")
    createTable("rTab", Array(Column.create("x", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.rTab VALUES (0), (1), (2)")
    val expected = Seq(Row(1L, 0L), Row(2L, 1L), Row(3L, 2L))
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      val df = sql(
        """WITH al AS (
          |  SELECT a.k AS ak, l.b FROM testcat.ns.aTab a
          |  JOIN testcat.ns.lTab l ON a.k = l.b - 1)
          |, cr AS (
          |  SELECT c.k AS ck, r.x FROM testcat.ns.cTab c
          |  JOIN testcat.ns.rTab r ON c.k = r.x + 1)
          |SELECT al.b, cr.x FROM al JOIN cr
          |ON al.b - 1 = cr.x AND al.b = cr.x + 1""".stripMargin)
      checkAnswer(df, expected)
      // Pairing the layouts as they stand would lose every match. The final join instead
      // reuses one side's transform-argument template and shuffles only the other side.
      assert(collectAllShuffles(df.queryExecution.executedPlan).size === 3,
        s"the final join must lay only one side out:\n${df.queryExecution.executedPlan}")
      assert(satisfiesRequirements(df.queryExecution.executedPlan))
    }
  }

  test("SPARK-62615: a transform over a coerced key satisfies its distribution") {
    // The join promotes `b` to BIGINT, so the one-side shuffle rebuilds the keyed side's
    // `bucket(4, k)` over `cast(b AS BIGINT)`: a transform applied to the key expression itself.
    createTable("longTab", Array(Column.create("k", LongType)), Array(bucket(4, "k")))
    sql("INSERT INTO testcat.ns.longTab VALUES (0), (1), (2), (3)")
    createTable("intTab", Array(Column.create("b", IntegerType)), Array.empty)
    sql("INSERT INTO testcat.ns.intTab VALUES (0), (1), (2), (3)")
    val expected = Seq(Row(0L, 0), Row(1L, 1), Row(2L, 2), Row(3L, 3))
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      val df = sql(
        """SELECT a.k, p.b FROM testcat.ns.longTab a
          |JOIN testcat.ns.intTab p ON a.k = p.b""".stripMargin)
      checkAnswer(df, expected)
      assert(collectAllShuffles(df.queryExecution.executedPlan).size === 1,
        s"the one-side shuffle lays `intTab` out once:\n" +
          s"${df.queryExecution.executedPlan}")
      val expressions = collectAllShuffles(df.queryExecution.executedPlan)
        .flatMap(_.outputPartitioning match {
          case k: KeyedPartitioning => k.expressions
          case _ => Nil
        })
      assert(expressions.exists {
        // The bucket count is a child too, so the argument is the transform's column slot.
        case t: TransformExpression => t.columnSlots.head.isInstanceOf[Cast]
        case _ => false
      }, s"the layout must apply the transform to the cast key:\n" +
        s"${df.queryExecution.executedPlan}")
      assert(satisfiesRequirements(df.queryExecution.executedPlan),
        s"the cast key is the transform's argument:\n" +
          s"${df.queryExecution.executedPlan}")
    }
  }

  test("SPARK-62614: an identity-form position survives the subset projection") {
    // The first join lays `plain3` out on `[b + c, bucket(4, d)]`, the keyed side's layout rebuilt
    // over its join keys. `b + c` is its own cluster key for the second join, and
    // `bucket(4, d)` maps through its reference. Under `allowKeysSubsetOfPartitionKeys`, a
    // projection derived from `keyPositions` alone drops `b + c`: the member then has one position
    // where the keyed side has two, the second join cannot pair it, and it shuffles the layout
    // again.
    createTable("identMulti", Array(Column.create("id", LongType), Column.create("d", LongType)),
      Array(identity("id"), bucket(4, "d")))
    sql("INSERT INTO testcat.ns.identMulti VALUES (1, 1), (2, 2), (3, 3), (4, 0)")
    createTable("plain3", Array(Column.create("b", LongType), Column.create("c", LongType),
      Column.create("d", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.plain3 VALUES (0, 1, 1), (0, 2, 2), (1, 1, 2), (1, 2, 3)")
    val expected = Seq(Row(1L, 0L, 1L, 1L), Row(2L, 0L, 2L, 2L),
      Row(2L, 1L, 1L, 2L), Row(3L, 1L, 2L, 3L))
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val df = sql(
        """SELECT i.id, p.b, p.c, p.d FROM testcat.ns.identMulti i
          |JOIN testcat.ns.plain3 p ON i.id = p.b + p.c AND i.d = p.d
          |JOIN testcat.ns.identMulti j ON p.b + p.c = j.id AND p.d = j.d""".stripMargin)
      checkAnswer(df, expected)
      assert(collectAllShuffles(df.queryExecution.executedPlan).size === 1,
        s"the second join must pair the first join's layout as it stands:\n" +
          s"${df.queryExecution.executedPlan}")
      assert(satisfiesRequirements(df.queryExecution.executedPlan))
    }
  }

  test("SPARK-62614: a join on an identity key over several columns projects onto it") {
    // The first join leaves `plain3` on `[b + c, bucket(4, d)]`. The second join keys on `b + c`
    // alone, so the layout is coarser than the clustering and only a projection onto that
    // position can satisfy it. Without admitting the identity-form position that covers it, the
    // member is not offered and the second join lays the layout out again.
    createTable("identMulti", Array(Column.create("id", LongType), Column.create("d", LongType)),
      Array(identity("id"), bucket(4, "d")))
    sql("INSERT INTO testcat.ns.identMulti VALUES (1, 1), (2, 2), (3, 3), (4, 0)")
    createTable("plain3", Array(Column.create("b", LongType), Column.create("c", LongType),
      Column.create("d", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.plain3 VALUES (0, 1, 1), (0, 2, 2), (1, 1, 2), (1, 2, 3)")
    val expected = Seq(Row(1L, 0L, 1L, 1L, 1L), Row(2L, 0L, 2L, 2L, 2L),
      Row(2L, 1L, 1L, 2L, 2L), Row(3L, 1L, 2L, 3L, 3L))
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val df = sql(
        """SELECT i.id, p.b, p.c, p.d, j.id FROM testcat.ns.identMulti i
          |JOIN testcat.ns.plain3 p ON i.id = p.b + p.c AND i.d = p.d
          |JOIN testcat.ns.identMulti j ON p.b + p.c = j.id""".stripMargin)
      checkAnswer(df, expected)
      assert(collectAllShuffles(df.queryExecution.executedPlan).size === 1,
        s"the second join must project onto b + c instead of shuffling:\n" +
          s"${df.queryExecution.executedPlan}")
      assert(satisfiesRequirements(df.queryExecution.executedPlan))
    }
  }

  test("SPARK-62614: a multi-column key is not projected onto a subset it does not name") {
    // The first join leaves `plain2` on `[b + c]`. The second join keys on `b` alone: `b + c` is
    // not a cluster key there, and keeping an expression over several columns could split the rows
    // that share `b`, so the layout must be laid out again rather than projected.
    createIdentityIdTable()
    createPlain2Table()
    createPlainTable()
    val expected = Seq(Row(1L, 0L, 1L, 0L), Row(2L, 0L, 2L, 0L),
      Row(2L, 1L, 1L, 1L), Row(3L, 1L, 2L, 1L))
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val df = sql(
        """SELECT i.id, p.b, p.c, q.b FROM testcat.ns.ident i
          |JOIN testcat.ns.plain2 p ON i.id = p.b + p.c
          |JOIN testcat.ns.plain q ON p.b = q.b""".stripMargin)
      checkAnswer(df, expected)
      // The first join lays `plain2` out once; the second cannot project `b + c` onto `b`, so it
      // shuffles both sides.
      assert(collectAllShuffles(df.queryExecution.executedPlan).size === 3,
        s"the second join must not project a key that is not the clustering:\n" +
          s"${df.queryExecution.executedPlan}")
      assert(satisfiesRequirements(df.queryExecution.executedPlan))
    }
  }

  test("SPARK-62614: a transform of the key does not get the identity projection") {
    // The first join lays `plain2` out on `[bucket(4, b + c)]`, a function of its join key. The
    // second join keys on `b + c` itself: the layout covers that key as a transform argument, so
    // it serves as the template and `plain` is laid out on the same function of its key `b`, not
    // on `b` itself as an identity position would.
    createTable("bucket4", Array(Column.create("id", LongType)), Array(bucket(4, "id")))
    sql("INSERT INTO testcat.ns.bucket4 VALUES (0), (1), (2), (3), (4), (5), (6), (7)")
    createPlain2Table()
    createPlainTable()
    val expected = Seq(Row(1L, 0L, 1L, 1L), Row(2L, 0L, 2L, 2L),
      Row(2L, 1L, 1L, 2L), Row(3L, 1L, 2L, 3L))
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val df = sql(
        """SELECT i.id, p.b, p.c, q.b FROM testcat.ns.bucket4 i
          |JOIN testcat.ns.plain2 p ON i.id = p.b + p.c
          |JOIN testcat.ns.plain q ON p.b + p.c = q.b""".stripMargin)
      checkAnswer(df, expected)
      val plan = df.queryExecution.executedPlan
      val shuffles = collectAllShuffles(plan)
      assert(shuffles.size === 2,
        s"the second join must reuse the transform-argument layout:\n$plan")
      assert(shuffles.map(_.outputPartitioning).forall {
        case KeyedPartitioning(Seq(_: TransformExpression), _) => true
        case _ => false
      }, s"both shuffles must partition by a single transform:\n$plan")
      assert(satisfiesRequirements(plan))
    }
  }

  test("SPARK-62614: a template drops a position no template can place") {
    // The first join lays `p` out on `[bucket(4, b + c), bucket(4, b), bucket(4, c)]`, rebuilt
    // from the keyed side's `[bucket(4, x), bucket(4, y), bucket(4, z)]`. The second join keys on
    // `b` and `c`: `bucket(4, b + c)` covers neither through a reference, as a key, nor as a
    // transform argument, so the projection must drop it and keep the two positions a template
    // places.
    createTable("bucket3", Array(Column.create("x", LongType), Column.create("y", LongType),
      Column.create("z", LongType)), Array(bucket(4, "x"), bucket(4, "y"), bucket(4, "z")))
    sql("INSERT INTO testcat.ns.bucket3 VALUES (2, 1, 1), (3, 1, 2), (3, 2, 1), (4, 2, 2)")
    createTable("plainBC", Array(Column.create("b", LongType), Column.create("c", LongType)),
      Array.empty)
    sql("INSERT INTO testcat.ns.plainBC VALUES (1, 1), (1, 2), (2, 1), (2, 2)")
    createTable("plainKM", Array(Column.create("k", LongType), Column.create("m", LongType)),
      Array.empty)
    sql("INSERT INTO testcat.ns.plainKM VALUES (1, 1), (1, 2), (2, 1), (2, 2)")
    val expected = Seq(Row(2L, 1L, 1L, 1L, 1L, 1L, 1L), Row(3L, 1L, 2L, 1L, 2L, 1L, 2L),
      Row(3L, 2L, 1L, 2L, 1L, 2L, 1L), Row(4L, 2L, 2L, 2L, 2L, 2L, 2L))
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val df = sql(
        """SELECT i.x, i.y, i.z, p.b, p.c, q.k, q.m FROM testcat.ns.bucket3 i
          |JOIN testcat.ns.plainBC p ON i.x = p.b + p.c AND i.y = p.b AND i.z = p.c
          |JOIN testcat.ns.plainKM q ON p.b = q.k AND p.c = q.m""".stripMargin)
      checkAnswer(df, expected)
      // The first join lays `p` out; the second reuses that layout instead of shuffling it.
      assert(collectAllShuffles(df.queryExecution.executedPlan).size === 2,
        s"the second join must reuse the first join's layout:\n" +
          s"${df.queryExecution.executedPlan}")
      assert(collectAllGroupPartitions(df.queryExecution.executedPlan).exists(
        _.joinKeyPositions.isDefined), "the second join must group `p` onto its two positions")
      assert(satisfiesRequirements(df.queryExecution.executedPlan))
    }
  }

  test("SPARK-62614: a template drops a transform that only references the join key") {
    // The first join builds [bucket(4, b + 1), bucket(4, c)]. Both positions reference a
    // join key, but rebuilding the first over k would drop the + 1. Only c can be reused.
    createTable("bucketPair", Array(Column.create("x", LongType), Column.create("y", LongType)),
      Array(bucket(4, "x"), bucket(4, "y")))
    sql("INSERT INTO testcat.ns.bucketPair VALUES (2, 1), (3, 1), (3, 2)")
    createTable("plainBC", Array(Column.create("b", LongType), Column.create("c", LongType)),
      Array.empty)
    sql("INSERT INTO testcat.ns.plainBC VALUES (1, 1), (2, 1), (2, 2)")
    createTable("plainKM", Array(Column.create("k", LongType), Column.create("m", LongType)),
      Array.empty)
    sql("INSERT INTO testcat.ns.plainKM VALUES (1, 1), (2, 1), (2, 2), (1, 2)")
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
      val df = sql(
        """SELECT p.b, p.c, q.k, q.m FROM testcat.ns.bucketPair i
          |JOIN testcat.ns.plainBC p ON i.x = p.b + 1 AND i.y = p.c
          |JOIN testcat.ns.plainKM q ON p.b = q.k AND p.c = q.m""".stripMargin)
      checkAnswer(df, Seq(Row(1L, 1L, 1L, 1L), Row(2L, 1L, 2L, 1L), Row(2L, 2L, 2L, 2L)))
      val plan = df.queryExecution.executedPlan
      assert(collectAllShuffles(plan).size === 2, s"only the plain tables shuffle:\n$plan")
      assert(collectAllGroupPartitions(plan).exists(_.joinKeyPositions.contains(Seq(1))),
        s"the second join must group on c alone:\n$plan")
      assert(satisfiesRequirements(plan))
    }
  }

  test("SPARK-62614: a window does not keep a multi-column key layout") {
    // The first join leaves `plain2` on `[b + c]`. The window partitions by `b` alone, which
    // `b + c` does not cover, so it has to lay the join output out again. Keeping the layout
    // would compute each window within one `b + c` partition and count one row per value.
    createIdentityIdTable()
    createPlain2Table()
    val expected = Seq(Row(0L, 1L, 2L), Row(0L, 2L, 2L), Row(1L, 1L, 2L), Row(1L, 2L, 2L))
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val df = sql(
        """SELECT p.b, p.c, count(*) OVER (PARTITION BY p.b) AS cnt
          |FROM testcat.ns.ident i
          |JOIN testcat.ns.plain2 p ON i.id = p.b + p.c""".stripMargin)
      checkAnswer(df, expected)
      assert(collectAllShuffles(df.queryExecution.executedPlan).size === 2,
        s"the window must not keep the b + c layout:\n" +
          s"${df.queryExecution.executedPlan}")
      assert(satisfiesRequirements(df.queryExecution.executedPlan))
    }
  }

  test("SPARK-62614: a merging projection onto an identity key is grouped, not shuffled") {
    // The first join leaves `plain3` on `[b + c, bucket(4, d)]`, and one `b + c` spans two
    // buckets because `id` repeats across `d` on the keyed side. The second join keys on `b + c`
    // alone, so the projection merges partitions; it has to be admitted and grouped, not
    // shuffled.
    createTable("identMulti", Array(Column.create("id", LongType), Column.create("d", LongType)),
      Array(identity("id"), bucket(4, "d")))
    sql("INSERT INTO testcat.ns.identMulti VALUES (1, 1), (1, 2), (2, 2), (3, 3)")
    createTable("plain3", Array(Column.create("b", LongType), Column.create("c", LongType),
      Column.create("d", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.plain3 VALUES (0, 1, 1), (0, 1, 2), (0, 2, 2), (1, 2, 3)")
    val expected = Seq(Row(1L, 0L, 1L, 1L, 1L), Row(1L, 0L, 1L, 1L, 2L),
      Row(1L, 0L, 1L, 2L, 1L), Row(1L, 0L, 1L, 2L, 2L),
      Row(2L, 0L, 2L, 2L, 2L), Row(3L, 1L, 2L, 3L, 3L))
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val df = sql(
        """SELECT i.id, p.b, p.c, p.d, j.d FROM testcat.ns.identMulti i
          |JOIN testcat.ns.plain3 p ON i.id = p.b + p.c AND i.d = p.d
          |JOIN testcat.ns.identMulti j ON p.b + p.c = j.id""".stripMargin)
      checkAnswer(df, expected)
      assert(collectAllShuffles(df.queryExecution.executedPlan).size === 1,
        s"the second join must group onto b + c instead of shuffling:\n" +
          s"${df.queryExecution.executedPlan}")
      assert(collectAllGroupPartitions(df.queryExecution.executedPlan).exists(
        _.joinKeyPositions.isDefined), "the second join must group a side onto b + c")
      assert(satisfiesRequirements(df.queryExecution.executedPlan))
    }
  }

  test("SPARK-62614: a join over the identity-form expression reuses its layout") {
    // The first join lays `plain2` out on `[b + c]`, its own join key, which is the identity form
    // for the second join's key. `plainK` is unpartitioned, so the second join must reuse that
    // layout as the target and shuffle `plainK` onto its own key `k` at that position. Without the
    // identity form as a template the second join lays out both sides, one of them the layout it
    // already holds.
    createIdentityIdTable()
    createPlain2Table()
    createTable("plainK", Array(Column.create("k", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.plainK VALUES (1), (2), (3), (4)")
    val expected = Seq(Row(1L, 0L, 1L, 1L), Row(2L, 0L, 2L, 2L),
      Row(2L, 1L, 1L, 2L), Row(3L, 1L, 2L, 3L))
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
      val df = sql(
        """SELECT i.id, p.b, p.c, q.k FROM testcat.ns.ident i
          |JOIN testcat.ns.plain2 p ON i.id = p.b + p.c
          |JOIN testcat.ns.plainK q ON p.b + p.c = q.k""".stripMargin)
      checkAnswer(df, expected)
      assert(collectAllShuffles(df.queryExecution.executedPlan).size === 2,
        s"the second join must layout only plainK:\n${df.queryExecution.executedPlan}")
      assert(satisfiesRequirements(df.queryExecution.executedPlan))
    }
  }

  test("SPARK-62614: a multi-key layout serves as the template for an unpartitioned side") {
    // The first join builds `[b + c, bucket(4, d)]`, one identity and one reference position.
    // `plain4` is unpartitioned, so the second join must reuse that layout as the target: `b + c`
    // is taken as `plain4`'s own key and `bucket(4, d)` is rebuilt over its `d2`.
    createTable("identMulti", Array(Column.create("id", LongType), Column.create("d", LongType)),
      Array(identity("id"), bucket(4, "d")))
    sql("INSERT INTO testcat.ns.identMulti VALUES (1, 1), (2, 2), (3, 3), (4, 0)")
    createTable("plain3", Array(Column.create("b", LongType), Column.create("c", LongType),
      Column.create("d", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.plain3 VALUES (0, 1, 1), (0, 2, 2), (1, 1, 2), (1, 2, 3)")
    createTable("plain4", Array(Column.create("k", LongType), Column.create("d2", LongType)),
      Array.empty)
    sql("INSERT INTO testcat.ns.plain4 VALUES (1, 1), (2, 2), (3, 3), (4, 0)")
    val expected = Seq(Row(1L, 0L, 1L, 1L, 1L), Row(2L, 0L, 2L, 2L, 2L),
      Row(2L, 1L, 1L, 2L, 2L), Row(3L, 1L, 2L, 3L, 3L))
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
      val df = sql(
        """SELECT i.id, p.b, p.c, p.d, q.k FROM testcat.ns.identMulti i
          |JOIN testcat.ns.plain3 p ON i.id = p.b + p.c AND i.d = p.d
          |JOIN testcat.ns.plain4 q ON p.b + p.c = q.k AND p.d = q.d2""".stripMargin)
      checkAnswer(df, expected)
      assert(collectAllShuffles(df.queryExecution.executedPlan).size === 2,
        s"the second join must layout only plain4:\n${df.queryExecution.executedPlan}")
      assert(satisfiesRequirements(df.queryExecution.executedPlan))
    }
  }

  test("SPARK-62614: a transform-argument layout serves as the template for an unpartitioned " +
      "side") {
    // The first join lays `plainXYP` out on `[bucket(4, x + y), bucket(4, b)]`: the first position
    // is a transform applied to the cluster key `x + y`, and the second reaches `b` by reference.
    // `plainZP` is unpartitioned, so the second join must reuse that layout as the target,
    // rebuilding the first transform over `plainZP`'s `u` and the second over its `v`.
    createTable("bucketPairP", Array(Column.create("id1", LongType),
      Column.create("id2", LongType)), Array(bucket(4, "id1"), bucket(4, "id2")))
    sql("INSERT INTO testcat.ns.bucketPairP VALUES (1, 1), (2, 1), (2, 2), (3, 2)")
    createTable("plainXYP", Array(Column.create("x", LongType), Column.create("y", LongType),
      Column.create("b", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.plainXYP VALUES (0, 1, 1), (0, 2, 1), (1, 1, 2), (1, 2, 2)")
    createTable("plainZP", Array(Column.create("u", LongType), Column.create("v", LongType)),
      Array.empty)
    sql("INSERT INTO testcat.ns.plainZP VALUES (1, 1), (2, 1), (3, 2)")
    val expected = Seq(Row(1L, 1L, 0L, 1L, 1L, 1L, 1L), Row(2L, 1L, 0L, 2L, 1L, 2L, 1L),
      Row(3L, 2L, 1L, 2L, 2L, 3L, 2L))
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val df = sql(
        """SELECT k.id1, k.id2, p.x, p.y, p.b, z.u, z.v FROM testcat.ns.bucketPairP k
          |JOIN testcat.ns.plainXYP p ON k.id1 = p.x + p.y AND k.id2 = p.b
          |JOIN testcat.ns.plainZP z ON p.x + p.y = z.u AND p.b = z.v""".stripMargin)
      checkAnswer(df, expected)
      assert(collectAllShuffles(df.queryExecution.executedPlan).size === 2,
        s"the second join must layout only plainZP:\n${df.queryExecution.executedPlan}")
      assert(satisfiesRequirements(df.queryExecution.executedPlan))
    }
  }

  test("SPARK-62614: the identity-form layout survives two template hops") {
    // Each join reuses the layout the previous one left: `ident` lays `plain2` out on `[b + c]`,
    // `plainK` is shuffled onto `[q.k]` over that layout, and `ident` pairs with `[q.k]` as it
    // stands. Only the two unpartitioned tables are laid out.
    createIdentityIdTable()
    createPlain2Table()
    createTable("plainK", Array(Column.create("k", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.plainK VALUES (1), (2), (3), (4)")
    val expected = Seq(Row(1L, 0L, 1L, 1L, 1L), Row(2L, 0L, 2L, 2L, 2L),
      Row(2L, 1L, 1L, 2L, 2L), Row(3L, 1L, 2L, 3L, 3L))
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "true") {
      val df = sql(
        """SELECT i.id, p.b, p.c, q.k, j.id FROM testcat.ns.ident i
          |JOIN testcat.ns.plain2 p ON i.id = p.b + p.c
          |JOIN testcat.ns.plainK q ON p.b + p.c = q.k
          |JOIN testcat.ns.ident j ON q.k = j.id""".stripMargin)
      checkAnswer(df, expected)
      assert(collectAllShuffles(df.queryExecution.executedPlan).size === 2,
        s"only plain2 and plainK are laid out:\n${df.queryExecution.executedPlan}")
      assert(satisfiesRequirements(df.queryExecution.executedPlan))
    }
  }

  test("SPARK-62614: a join chain uses all three shuffle templates") {
    // `mixedKeyed` is partitioned by [identity(id), bucket(4, d)]. The first join keys on
    // id = b + c and d = e1 + e2: the identity position lays `plain1` out on b + c as it
    // stands, and the reference position rebuilds bucket(4, d) over e1 + e2, giving
    // [b + c, bucket(4, e1 + e2)]. The second join keys on b + c = k and e1 + e2 = f1 + f2:
    // b + c is now a key itself (identity form) and lays `plain2` out on k, while
    // bucket(4, e1 + e2) takes e1 + e2 as its transform argument and rebuilds over f1 + f2,
    // giving [k, bucket(4, f1 + f2)]. Only `plain1` and `plain2` are shuffled.
    createTable("mixedKMP", Array(Column.create("id", LongType), Column.create("d", LongType)),
      Array(identity("id"), bucket(4, "d")))
    sql("INSERT INTO testcat.ns.mixedKMP VALUES (1, 2), (2, 3), (3, 4)")
    createTable("p1P", Array(Column.create("b", LongType), Column.create("c", LongType),
      Column.create("e1", LongType), Column.create("e2", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.p1P VALUES (0, 1, 1, 1), (1, 1, 1, 2), (0, 3, 2, 2)")
    createTable("p2P", Array(Column.create("k", LongType), Column.create("f1", LongType),
      Column.create("f2", LongType)), Array.empty)
    sql("INSERT INTO testcat.ns.p2P VALUES (1, 0, 2), (2, 1, 2), (3, 2, 2)")
    val expected = Seq(Row(1L, 2L, 0L, 1L, 1L, 1L, 1L, 0L, 2L),
      Row(2L, 3L, 1L, 1L, 1L, 2L, 2L, 1L, 2L),
      Row(3L, 4L, 0L, 3L, 2L, 2L, 3L, 2L, 2L))
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      val df = sql(
        """SELECT k.id, k.d, p.b, p.c, p.e1, p.e2, q.k, q.f1, q.f2
          |FROM testcat.ns.mixedKMP k
          |JOIN testcat.ns.p1P p ON k.id = p.b + p.c AND k.d = p.e1 + p.e2
          |JOIN testcat.ns.p2P q ON p.b + p.c = q.k AND p.e1 + p.e2 = q.f1 + q.f2""".stripMargin)
      checkAnswer(df, expected)
      val plan = df.queryExecution.executedPlan
      assert(collectAllShuffles(plan).size === 2,
        s"only plain1 and plain2 are laid out:\n$plan")
      assert(collectAllShuffles(plan).forall(
        _.outputPartitioning.isInstanceOf[KeyedPartitioning]),
        s"both sides are laid out on keyed layouts:\n$plan")
      assert(satisfiesRequirements(plan))
    }
  }

  test("SPARK-50593: a both-sides reduce through a transform argument stays co-partitioned") {
    // The first join lays `plainXY` out on `bucket(12, x + y)`. The second keys on `x + y = id`
    // against `bucket(8, id)`: both take the key as the transform's argument and reduce together
    // onto 4 buckets, compared over one placeholder column. The plan check and a join of two such
    // layouts compare them the same way.
    createTable("k12", Array(Column.create("id1", LongType)), Array(bucket(12, "id1")))
    sql("INSERT INTO testcat.ns.k12 VALUES " + (0 until 24).map(i => s"($i)").mkString(", "))
    createTable("plainXY", Array(Column.create("x", LongType), Column.create("y", LongType)),
      Array.empty)
    sql("INSERT INTO testcat.ns.plainXY VALUES " +
      (0 until 24).map(i => s"(${i / 2}, ${i - i / 2})").mkString(", "))
    createTable("q8", Array(Column.create("id", LongType)), Array(bucket(8, "id")))
    sql("INSERT INTO testcat.ns.q8 VALUES " + (0 until 24).map(i => s"($i)").mkString(", "))
    val join =
      """SELECT k.id1, p.x, p.y, q.id FROM testcat.ns.k12 k
        |JOIN testcat.ns.plainXY p ON k.id1 = p.x + p.y
        |JOIN testcat.ns.q8 q ON p.x + p.y = q.id""".stripMargin
    Seq("false", "true").foreach { aqe =>
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false") {
        val df = sql(join)
        checkAnswer(df, (0 until 24).map(i =>
          Row(i.toLong, (i / 2).toLong, (i - i / 2).toLong, i.toLong)))
        assert(collectAllShuffles(df.queryExecution.executedPlan).size == 1, s"AQE $aqe")
        assert(satisfiesRequirements(df.queryExecution.executedPlan), s"AQE $aqe")
        val self = sql(
          s"WITH j AS ($join) SELECT a.x, a.y, b.id FROM j a JOIN j b ON a.x + a.y = b.x + b.y")
        assert(self.collect().length == 24)
        assert(collectAllShuffles(self.queryExecution.executedPlan).size == 1, s"AQE $aqe")
      }
    }
  }

  test("SPARK-50593: a self-reducing transform of the shared key is not reduced") {
    // The first join lays `plainXY` out on `self_reduce(x + y)`, and the second pairs it with
    // `self_reduce(id)` on `x + y = id`. Both take the key as the transform's argument, so over
    // that key they are one function, read as they stand: neither side is reduced by the
    // self-reducer. `sr2` holds an id the others do not, so the key lists differ and the branch
    // that pushes common partition values, which asks for the reducers, runs.
    withFunction(SelfReduceFunction) {
      createTable("sr1", Array(Column.create("id1", LongType)),
        Array(Expressions.apply("self_reduce", Expressions.column("id1"))))
      sql("INSERT INTO testcat.ns.sr1 VALUES " + (0 until 6).map(i => s"($i)").mkString(", "))
      createTable("plainXY", Array(Column.create("x", LongType), Column.create("y", LongType)),
        Array.empty)
      sql("INSERT INTO testcat.ns.plainXY VALUES " +
        (0 until 6).map(i => s"(${i / 2}, ${i - i / 2})").mkString(", "))
      createTable("sr2", Array(Column.create("id", LongType)),
        Array(Expressions.apply("self_reduce", Expressions.column("id"))))
      sql("INSERT INTO testcat.ns.sr2 VALUES " + (0 until 8).map(i => s"($i)").mkString(", "))
      Seq("false", "true").foreach { aqe =>
        withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false") {
          val df = sql(
            """SELECT k.id1, p.x, p.y, q.id FROM testcat.ns.sr1 k
              |JOIN testcat.ns.plainXY p ON k.id1 = p.x + p.y
              |JOIN testcat.ns.sr2 q ON p.x + p.y = q.id""".stripMargin)
          checkAnswer(df, (0 until 6).map(i =>
            Row(i.toLong, (i / 2).toLong, (i - i / 2).toLong, i.toLong)))
          val plan = df.queryExecution.executedPlan
          assert(collectAllShuffles(plan).size == 1, s"AQE $aqe:\n$plan")
          assert(collectAllGroupPartitions(plan).forall(_.reducers.isEmpty), s"AQE $aqe:\n$plan")
          assert(satisfiesRequirements(plan), s"AQE $aqe:\n$plan")
        }
      }
    }
  }

  test("SPARK-62561: a one-side shuffle's identity layout is not shuffled again on a re-plan") {
    // A one-side shuffle builds its partition expression over the shuffled side's own join key,
    // which can be over several columns, so `keyPositions` maps that layout to nothing. A re-plan
    // has to pair it as it stands: `forceOptimizeSkewedJoin` re-runs `EnsureRequirements` on a
    // plan whose pair fails validation, which is what nests a second shuffle over the first.
    // This test covers the identity layout, not a bucketed layout such as `bucket(4, b + c)`.
    createIdentityIdTable()
    createPlain2Table()
    val expected = Seq(Row(1L, 0L, 1L), Row(2L, 0L, 2L), Row(2L, 1L, 1L), Row(3L, 1L, 2L))
    // The keyed side may be either input.
    val queries = Seq(
      "keyed side first" ->
        """SELECT i.id, p.b, p.c FROM testcat.ns.ident i
          |JOIN testcat.ns.plain2 p ON i.id = p.b + p.c""",
      "keyed side second" ->
        """SELECT i.id, p.b, p.c FROM testcat.ns.plain2 p
          |JOIN testcat.ns.ident i ON i.id = p.b + p.c""")
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_FORCE_OPTIMIZE_SKEWED_JOIN.key -> "true") {
      queries.foreach { case (clue, query) =>
        withClue(s"$clue: ") {
          val df = sql(query.stripMargin)
          checkAnswer(df, expected)
          assert(collectAllShuffles(df.queryExecution.executedPlan).size === 1,
            s"the one-side shuffle must not be repeated:\n${df.queryExecution.executedPlan}")
          assert(satisfiesRequirements(df.queryExecution.executedPlan))
        }
      }
    }
  }

  test("SPARK-62561: a later join pairs a join output's own-key member") {
    // The first join shuffles `plain2` onto the identity layout of `ident`, placed by `b + c`,
    // which is that side's own join key for the second join. The second join has to pair with the
    // output as it stands instead of shuffling each side onto a hash layout. A RIGHT JOIN keeps
    // the shuffled side, so the output may hold keys outside the declared ones, and a broadcast
    // join reports the keyed side's layout over the build side's join key.
    createIdentityIdTable()
    createPlain2Table()
    val rows = Seq(Row(1L, 0L, 1L), Row(2L, 0L, 2L), Row(2L, 1L, 1L), Row(3L, 1L, 2L))
    val queries = Seq(
      ("inner",
        """SELECT i.id, p.b, p.c FROM testcat.ns.ident i
          |JOIN testcat.ns.plain2 p ON i.id = p.b + p.c
          |JOIN testcat.ns.ident j ON p.b + p.c = j.id""".stripMargin,
        rows, 1),
      ("right join keeps the shuffled side",
        """SELECT i.id, p.b, p.c FROM testcat.ns.ident i
          |RIGHT JOIN testcat.ns.plain2 p ON i.id = p.b + p.c
          |JOIN testcat.ns.ident j ON p.b + p.c = j.id""".stripMargin,
        rows, 1),
      ("broadcast join streams the keyed side",
        """SELECT l.b, l.c FROM
          |  (SELECT /*+ BROADCAST(p) */ p.b, p.c FROM testcat.ns.ident i
          |   JOIN testcat.ns.plain2 p ON i.id = p.b + p.c) l
          |JOIN testcat.ns.ident j ON l.b + l.c = j.id""".stripMargin,
        Seq(Row(0L, 1L), Row(0L, 2L), Row(1L, 1L), Row(1L, 2L)), 0))
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      queries.foreach { case (clue, query, expected, shuffles) =>
        withClue(s"$clue: ") {
          val df = sql(query)
          checkAnswer(df, expected)
          assert(collectAllShuffles(df.queryExecution.executedPlan).size === shuffles,
            s"the second join must pair the output as it stands:\n" +
              s"${df.queryExecution.executedPlan}")
          assert(satisfiesRequirements(df.queryExecution.executedPlan))
        }
      }
    }
  }

  test("SPARK-62561: a one-side shuffle's struct-field layout is not shuffled again") {
    // `s.a` has one reference, `s`, which is not a cluster key, so only the identity form places
    // the layout. A re-plan has to pair it as it stands instead of shuffling it again.
    createIdentityIdTable()
    createStructTable()
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_FORCE_OPTIMIZE_SKEWED_JOIN.key -> "true") {
      val df = sql(
        "SELECT i.id, ps.s FROM testcat.ns.ident i JOIN testcat.ns.ps ps ON i.id = ps.s.a")
      checkAnswer(df, (0 until 8).map(i => Row(i.toLong, Row(i.toLong, (7 - i).toLong))))
      assert(collectAllShuffles(df.queryExecution.executedPlan).size === 1,
        s"the one-side shuffle must not be repeated:\n${df.queryExecution.executedPlan}")
      assert(satisfiesRequirements(df.queryExecution.executedPlan))
    }
  }

  test("SPARK-59901: a join key over two columns does not cover its columns") {
    Seq("ident2a", "ident2b").foreach { name =>
      createTable(name, Array(Column.create("x", LongType), Column.create("d", LongType)),
        Array(identity("x"), identity("d")))
      sql(s"INSERT INTO testcat.ns.$name VALUES (1, 1), (2, 1), (3, 2), (4, 2)")
    }
    Seq("pa", "pb").foreach { name =>
      createTable(name, Array(Column.create("b", LongType), Column.create("c", LongType),
        Column.create("d", LongType)), Array.empty)
      sql(s"INSERT INTO testcat.ns.$name VALUES (0, 1, 1), (1, 1, 1), (1, 2, 2), (2, 2, 2)")
    }

    // Each broadcast join reports its identity side's layout over `[b + c, d]` too. A projection
    // to the join keys drops `b + c`, which maps to no position, so it does not cover `b` and `c`
    // for the V2 co-partition key requirement. Otherwise the join on `(b, c, d)` would be paired
    // on `d` alone.
    withSQLConf(
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val df = sql(
        """SELECT l.b, l.c, l.d FROM
          |  (SELECT /*+ BROADCAST(p) */ p.b, p.c, p.d FROM testcat.ns.ident2a i
          |   JOIN testcat.ns.pa p ON i.x = p.b + p.c AND i.d = p.d) l
          |JOIN
          |  (SELECT /*+ BROADCAST(q) */ q.b, q.c, q.d FROM testcat.ns.ident2b j
          |   JOIN testcat.ns.pb q ON j.x = q.b + q.c AND j.d = q.d) r
          |ON l.b = r.b AND l.c = r.c AND l.d = r.d""".stripMargin)
      checkAnswer(df, Seq(Row(0L, 1L, 1L), Row(1L, 1L, 1L), Row(1L, 2L, 2L), Row(2L, 2L, 2L)))
      assert(collectAllGroupPartitions(df.queryExecution.executedPlan).isEmpty)
    }
  }

  test("SPARK-59121: two reduced partitionings are not compatible by their transforms") {
    // 24 ids, so that each leg's two sides really report different key sets and the join reduces
    // them. With 12 ids `bucket(18, id)` is the identity and the leg would be co-partitioned as it
    // stands, with nothing reduced and nothing to tell apart.
    Seq("left12" -> 12, "left8" -> 8, "right12" -> 12, "right18" -> 18).foreach {
      case (name, buckets) => createBucketedIdTable(name, buckets, numIds = 24)
    }

    // The two legs reduce onto two different key spaces: `bucket(12) JOIN bucket(8)` onto `id % 4`
    // and `bucket(12) JOIN bucket(18)` onto `id % 6`. Both legs keep reporting `bucket(12, id)`, so
    // comparing the transforms says the two sides are co-partitioned when they are not, and an id
    // sits in a different partition on each side. Only the pairing tells the two spaces apart, and
    // marking the keys without it is not enough.
    withSQLConf(
      SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      val df = sql(
        """
          |SELECT l.id FROM
          |  (SELECT l12.id FROM testcat.ns.left12 l12
          |    JOIN testcat.ns.left8 l8 ON l12.id = l8.id) l
          |  JOIN
          |  (SELECT r12.id FROM testcat.ns.right12 r12
          |    JOIN testcat.ns.right18 r18 ON r12.id = r18.id) r
          |  ON l.id = r.id
          |""".stripMargin)

      checkAnswer(df, (0 until 24).map(i => Row(i.toLong)))
    }
  }

  test("SPARK-59121: two sides reduced onto the same keys still join without a shuffle") {
    withReducedTsJoinLegs(bothRows, bothRows) {
      // Each inner join reduces both of its sides onto the year key space, and the projections keep
      // one reduced partitioning per side. Refusing to compare reduced keys must not go so far as
      // to refuse these two. They came out of the same pairing, so they carry the same keys and
      // the outer join is co-partitioned as well.
      withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
        val df = sql(reducedTsLegJoin())

        checkAnswer(df, bothTimestamps)
        val plan = stripAQEPlan(df.queryExecution.executedPlan)
        assert(collectShuffles(plan).isEmpty, "should not add shuffle for any of the three joins")
      }
    }
  }

  test("SPARK-59176: a leg reduced onto no key at all still joins") {
    withReducedTsJoinLegs(bothRows, row2020, leg2YearsValues = Some(row2021)) {
      // The second leg's two sides hold disjoint years, so the partition filter intersects them to
      // nothing and the leg reports a reduced partitioning with no key. The reduced types then have
      // to come from the first leg. The marked expressions still name the un-reduced `days` and
      // `years` transforms, whose types are not the `LongType` the reduced keys hold.
      withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
        // Both orders, since the side that has no key is the one to leave out of the comparison.
        // And both join types, since the inner join intersects the two key sets to nothing and so
        // has nothing to sort, while the full outer join keeps the other side's keys and sorts them
        // by the reported types. And a semi join emptying the second leg, since SPARK-59199 makes
        // it intersect like the inner join.
        for {
          (joinType, expected) <- Seq("JOIN" -> Nil, "FULL OUTER JOIN" -> bothTimestamps)
          leg2First <- Seq(false, true)
          leg2Semi <- Seq(false, true)
        } {
          val df = sql(reducedTsLegJoin(leg2First, leg2Semi, joinType))

          checkAnswer(df, expected)
          assert(collectShuffles(stripAQEPlan(df.queryExecution.executedPlan)).isEmpty,
            "the two legs are the same pairing, so all three joins are co-partitioned")
        }
      }
    }
  }

  test("SPARK-59176: an empty side whose expressions describe its keys keeps the reducer check") {
    withFunction(UnboundDaysFunctionWithToYearsReducerWithDateResult) {
      createTable(items, itemsColumns, Array(days("arrive_time")))
      sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(0, 'aa', 39.0, cast('2020-01-01' as timestamp))")

      Seq(purchases -> "2020-01-01", "purchases2" -> "2022-01-01").foreach {
        case (table, day) =>
          createTable(table, purchasesColumns, Array(years("time")))
          sql(s"INSERT INTO testcat.ns.$table VALUES (1, 42.0, cast('$day' as timestamp))")
      }

      // The inner join intersects two disjoint year key sets, so its leg reports a `years(time)`
      // partitioning with no key. Nothing reduced it, so its expressions still describe the keys it
      // would have had, and the reduced-types comparison must still run. This `days` function
      // breaks the reducer contract, returning `DateType` where the target `years` transform is
      // `IntegerType`, and that is what the comparison is there to catch.
      withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
        val e = intercept[SparkException] {
          sql(
            s"""
               |${selectWithMergeJoinHint("i", "e")} i.id
               |FROM testcat.ns.$items i
               |JOIN (SELECT p.time FROM testcat.ns.$purchases p
               |  JOIN testcat.ns.purchases2 p2 ON p2.time = p.time) e
               |ON e.time = i.arrive_time
               |""".stripMargin).collect()
        }
        assert(e.getMessage.contains(
          "Storage-partition join partition transforms produced incompatible reduced types"))
      }
    }
  }

  test("SPARK-60618: scan rebuilt with different partition keys after alignment") {
    val cols = Array(Column.create("id", IntegerType))
    createTable("rebuild_left", cols, Array(identity("id")))
    createTable("rebuild_right", cols, Array(identity("id")))
    sql("INSERT INTO testcat.ns.rebuild_left VALUES (1), (2)")
    sql("INSERT INTO testcat.ns.rebuild_right VALUES (1), (2), (3)")

    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true") {
      // The original left layout [1, 2] is already the inner join's intersection. The right
      // grouping prunes key 3, so it keeps the original [1, 2] pairing after the left scan rebuild.
      def plannedJoin(): SortMergeJoinExec = {
        val df = sql("SELECT /*+ MERGE(l, r) */ l.id, r.id " +
          "FROM testcat.ns.rebuild_left l JOIN testcat.ns.rebuild_right r ON l.id = r.id")
        val joins = collect(df.queryExecution.executedPlan) { case j: SortMergeJoinExec => j }
        assert(joins.size == 1)
        val join = joins.head
        assert(collectAllShuffles(join).isEmpty)
        assert(collectAllGroupPartitions(join.left).size == 1)
        assert(collectAllGroupPartitions(join.right).size == 1)
        join
      }

      def run(
          replacementKeys: Seq[Int],
          keepIdentity: Boolean): Seq[Row] = {
        val join = plannedJoin()
        val leftScan = collect(join.left) { case s: BatchScanExec => s }.head
        val inMemoryScan = leftScan.scan.asInstanceOf[InMemoryBaseTable#BatchScanBaseClass]
        val oldData = inMemoryScan.data
        val oldRows = oldData.map(_.asInstanceOf[BufferedRows])
        val expected = collectAllGroupPartitions(join.left).head
        assert(expected.grouping.isIdentity)
        assert(expected.outputPartitioning == expected.child.outputPartitioning)
        val newData = replacementKeys.map { key =>
          oldRows.find(_.key == Seq(key)).getOrElse {
            new BufferedRows(Seq(key), oldRows.head.schema).withRow(InternalRow(key))
          }
        }
        try {
          // A case-class copy plans the connector's replacement partitions, and a rewritten runtime
          // filter makes it distinct for tree replacement, while the true literal leaves those
          // partitions unchanged.
          inMemoryScan.data = newData
          val rebuilt = leftScan.copy(runtimeFilters = Seq(Literal.TrueLiteral))
          assert(rebuilt.outputPartitioning.numPartitions == replacementKeys.size)
          assert(rebuilt.outputPartitioning != leftScan.outputPartitioning ||
            replacementKeys == Seq(1, 2))
          val replaced = join.transformUp {
            case scan: BatchScanExec if scan eq leftScan => rebuilt
            case g: GroupPartitionsExec if !keepIdentity && g.child.exists(_ eq rebuilt) => g.child
          }
          val rebuiltScans = collect(replaced) {
            case scan: BatchScanExec if scan eq rebuilt => scan
          }
          assert(rebuiltScans.size == 1)
          assert(ValidateRequirements.validate(replaced) == (replacementKeys == Seq(1, 2)))
          replaced.executeCollect().map(row => Row(row.getInt(0), row.getInt(1))).toSeq
        } finally {
          inMemoryScan.data = oldData
        }
      }

      // The replacement scan is a controlled post-planning rewrite; it deliberately changes the
      // connector's split set without re-running EnsureRequirements.
      assert(run(Seq(1, 2), keepIdentity = false).toSet == Set(Row(1, 1), Row(2, 2)))
      assert(run(Seq(1, 2), keepIdentity = true).toSet == Set(Row(1, 1), Row(2, 2)))
      // Without the guard, key 2 is silently paired with key 3 instead of its match.
      assert(run(Seq(2, 3), keepIdentity = false).isEmpty)
      val error = intercept[SparkException] {
        run(Seq(2, 3), keepIdentity = true)
      }
      assert(error.getMessage.contains("no longer reports the partitioning it was planned over"))
      val countError = intercept[Exception] {
        run(Seq(1, 2, 3), keepIdentity = false)
      }
      assert(countError.getMessage.contains("Can't zip RDDs with unequal numbers of partitions"))
    }
  }

  test("SPARK-59252: a planned scan keeps the partitioning it was planned with") {
    createBucketedIdTable("l4", 4)
    createBucketedIdTable("r4", 4)

    val df = sql("SELECT l.id FROM testcat.ns.l4 l JOIN testcat.ns.r4 r ON l.id = r.id")
    val plan = stripAQEPlan(df.queryExecution.executedPlan)
    // The planner committed to the key-grouped layout: it dropped both shuffles and put a
    // `GroupPartitionsExec` on each side. Those nodes ask their child for the partitioning again at
    // execution, so the scan has to keep answering what it was planned with.
    assert(collectShuffles(plan).isEmpty)
    assert(collectGroupPartitions(plan).size == 2)

    withSQLConf(SQLConf.V2_BUCKETING_ENABLED.key -> "false") {
      checkAnswer(df, (0 until 12).map(i => Row(i.toLong)))
    }
  }

  test("SPARK-60752: a DPP subquery's build side does not change the layout of a shared scan " +
    "that declares its columnar support mode, with AQE on") {
    // With AQE on, the copies of a scan in the default `PARTITION_DEFINED` mode plan their
    // partitions when the result stage asks `supportsColumnar`, before the DPP subquery prunes the
    // shared `Scan`. A scan that declares its mode skips that, so the copies plan after the build
    // side's filter, as with AQE off. This is the nested DPP shape of
    // `KeyGroupedPartitioningRuntimeFilterTests`, over such a scan.
    val catalogName = "unsupported_columnar_cat"
    withSQLConf(
        s"spark.sql.catalog.$catalogName" -> classOf[UnsupportedColumnarModeCatalog].getName,
        SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
        SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "false",
        SQLConf.DYNAMIC_PARTITION_PRUNING_FALLBACK_FILTER_RATIO.key -> "10") {
      val modeCatalog = spark.sessionState.catalogManager.catalog(catalogName)
        .asInstanceOf[UnsupportedColumnarModeCatalog]
      val ns = s"$catalogName.ns"
      try {
        createTable(items, itemsColumns, Array(identity("id")), catalog = modeCatalog)
        sql(s"INSERT INTO $ns.$items VALUES " + (1 to 7).map(i =>
          s"($i, 'x', 10.0, cast('2020-01-01' as timestamp))").mkString(", "))
        createTable(purchases, purchasesColumns, Array(identity("item_id")),
          catalog = modeCatalog)
        sql(s"INSERT INTO $ns.$purchases VALUES " + (1 to 7).flatMap(i =>
          Seq.fill(2)(s"($i, $i.0, cast('2020-01-01' as timestamp))")).mkString(", "))
        createTable("dim", Array(Column.create("k", LongType), Column.create("flag", IntegerType)),
          Array.empty, catalog = modeCatalog)
        sql(s"INSERT INTO $ns.dim VALUES " +
          (1 to 7).map(i => s"($i, ${if (i >= 5) 1 else 0})").mkString(", "))
        // A dimension match, since an empty broadcast lets AQE drop the join.
        val query = s"SELECT i.id, p.price FROM $ns.$items i JOIN " +
          s"(SELECT /*+ BROADCAST(d) */ p.item_id, p.price FROM $ns.$purchases p " +
          s"JOIN $ns.dim d ON p.item_id = d.k WHERE d.flag = 1) p ON i.id = p.item_id"
        Seq(true, false).foreach { aqe =>
          withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
            val df = sql(query)
            checkAnswer(df, (5 to 7).flatMap(i => Seq.fill(2)(Row(i.toLong, i.toFloat))))
            val plan = df.queryExecution.executedPlan
            assert(collectScans(plan).forall(
              _.scan.columnarSupportMode() == Scan.ColumnarSupportMode.UNSUPPORTED))
            assert(collectShuffles(plan).isEmpty,
              s"The join should stay storage-partitioned:\n$plan")
          }
        }
      } finally {
        modeCatalog.clearTables()
      }
    }
  }

  test("partitioned join: join with two partition keys and matching & sorted partitions") {
    val items_partitions = Array(bucket(8, "id"), days("arrive_time"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-15' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'bb', 10.5, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(bucket(8, "item_id"), days("time"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 44.0, cast('2020-01-15' as timestamp)), " +
        s"(1, 45.0, cast('2020-01-15' as timestamp)), " +
        s"(2, 11.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 19.5, cast('2020-02-01' as timestamp))")

    Seq(true, false).foreach { pushDownValues =>
      withSQLConf(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString) {
        val df = createJoinTestDF(Seq("id" -> "item_id", "arrive_time" -> "time"))
        val shuffles = collectShuffles(df.queryExecution.executedPlan)
        assert(shuffles.isEmpty, "should not add shuffle for both sides of the join")
        val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
        assert(groupPartitions.size === 2,
          "should contain group partitions on both sides of the join")
        checkAnswer(df,
          Seq(Row(1, "aa", 40.0, 42.0), Row(1, "aa", 41.0, 44.0), Row(1, "aa", 41.0, 45.0),
            Row(2, "bb", 10.0, 11.0), Row(2, "bb", 10.5, 11.0), Row(3, "cc", 15.5, 19.5))
        )
      }
    }
  }

  test("partitioned join: join with two partition keys and unsorted partitions") {
    val items_partitions = Array(bucket(8, "id"), days("arrive_time"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp)), " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-15' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'bb', 10.5, cast('2020-01-01' as timestamp))")

    val purchases_partitions = Array(bucket(8, "item_id"), days("time"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(2, 11.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 44.0, cast('2020-01-15' as timestamp)), " +
        s"(1, 45.0, cast('2020-01-15' as timestamp)), " +
        s"(3, 19.5, cast('2020-02-01' as timestamp))")

    Seq(true, false).foreach { pushDownValues =>
      withSQLConf(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString) {
        val df = createJoinTestDF(Seq("id" -> "item_id", "arrive_time" -> "time"))
        val shuffles = collectShuffles(df.queryExecution.executedPlan)
        assert(shuffles.isEmpty, "should not add shuffle for both sides of the join")
        val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
        assert(groupPartitions.size === 2,
          "should contain group partitions on both sides of the join")
        checkAnswer(df,
          Seq(Row(1, "aa", 40.0, 42.0), Row(1, "aa", 41.0, 44.0), Row(1, "aa", 41.0, 45.0),
            Row(2, "bb", 10.0, 11.0), Row(2, "bb", 10.5, 11.0), Row(3, "cc", 15.5, 19.5))
        )
      }
    }
  }

  test("partitioned join: join with two partition keys and different # of partition keys") {
    val items_partitions = Array(bucket(8, "id"), days("arrive_time"))
    createTable(items, itemsColumns, items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(bucket(8, "item_id"), days("time"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 11.0, cast('2020-01-01' as timestamp))")

    Seq(true, false).foreach { pushDownValues =>
      withSQLConf(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString) {
        val df = createJoinTestDF(Seq("id" -> "item_id", "arrive_time" -> "time"))
        val shuffles = collectShuffles(df.queryExecution.executedPlan)
        val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
        if (pushDownValues) {
          assert(shuffles.isEmpty, "should not add shuffle when partition values mismatch")
          assert(groupPartitions.size === 2,
            "should add group partitions when partition values mismatch")
        } else {
          assert(shuffles.nonEmpty, "should add shuffle when partition values mismatch, and " +
              "pushing down partition values is not enabled")
          assert(groupPartitions.isEmpty, "should not add group partition when partition values " +
            "mismatch, and pushing down partition values is not enabled")
        }

        checkAnswer(df,
          Seq(Row(1, "aa", 40.0, 42.0), Row(2, "bb", 10.0, 11.0)))
      }
    }
  }

  test("SPARK-41413: partitioned join: partition values from one side are subset of those from " +
      "the other side") {
    val items_partitions = Array(bucket(4, "id"))
    createTable(items, itemsColumns, items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        "(4, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(bucket(4, "item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)

    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(1, 42.0, cast('2020-01-01' as timestamp)), " +
        "(3, 19.5, cast('2020-02-01' as timestamp))")

    Seq(true, false).foreach { pushDownValues =>
      withSQLConf(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString) {
        val df = createJoinTestDF(Seq("id" -> "item_id"))
        val shuffles = collectShuffles(df.queryExecution.executedPlan)
        val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
        if (pushDownValues) {
          assert(shuffles.isEmpty, "should not add shuffle when partition values mismatch")
          assert(groupPartitions.size === 2,
            "should add group partitions when partition values mismatch")
        } else {
          assert(shuffles.nonEmpty, "should add shuffle when partition values mismatch, and " +
              "pushing down partition values is not enabled")
          assert(groupPartitions.isEmpty, "should not add group partition when partition values " +
            "mismatch, and pushing down partition values is not enabled")
        }

        checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0), Row(3, "bb", 10.0, 19.5)))
      }
    }
  }

  test("SPARK-41413: partitioned join: partition values from both sides overlaps") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        "(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        "(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(1, 42.0, cast('2020-01-01' as timestamp)), " +
        "(2, 19.5, cast('2020-02-01' as timestamp)), " +
        "(4, 30.0, cast('2020-02-01' as timestamp))")

    Seq(true, false).foreach { pushDownValues =>
      withSQLConf(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString) {
        val df = createJoinTestDF(Seq("id" -> "item_id"))
        val shuffles = collectShuffles(df.queryExecution.executedPlan)
        val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
        if (pushDownValues) {
          assert(shuffles.isEmpty, "should not add shuffle when partition values mismatch")
          assert(groupPartitions.size === 2,
            "should add group partitions when partition values mismatch")
        } else {
          assert(shuffles.nonEmpty, "should add shuffle when partition values mismatch, and " +
              "pushing down partition values is not enabled")
          assert(groupPartitions.isEmpty, "should not add group partition when partition values " +
            "mismatch, and pushing down partition values is not enabled")
        }

        checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0), Row(2, "bb", 10.0, 19.5)))
      }
    }
  }

  test("SPARK-41413: partitioned join: non-overlapping partition values from both sides") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        "(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        "(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(4, 42.0, cast('2020-01-01' as timestamp)), " +
        "(5, 19.5, cast('2020-02-01' as timestamp)), " +
        "(6, 30.0, cast('2020-02-01' as timestamp))")

    Seq(true, false).foreach { pushDownValues =>
      withSQLConf(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString) {
        val df = createJoinTestDF(Seq("id" -> "item_id"))
        val shuffles = collectShuffles(df.queryExecution.executedPlan)
        val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
        if (pushDownValues) {
          assert(shuffles.isEmpty, "should not add shuffle when partition values mismatch")
          assert(groupPartitions.size === 2,
            "should add group partitions when partition values mismatch")
        } else {
          assert(shuffles.nonEmpty, "should add shuffle when partition values mismatch, and " +
              "pushing down partition values is not enabled")
          assert(groupPartitions.isEmpty, "should not add group partition when partition values " +
            "mismatch, and pushing down partition values is not enabled")
        }

        checkAnswer(df, Seq.empty)
      }
    }
  }

  test("SPARK-49205: KeyedPartitioning should be an Expression") {
    val items_partitions = Array(days("arrive_time"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(1, 'aa', 41.0, cast('2020-01-15' as timestamp)), " +
      "(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
      "(2, 'bb', 10.5, cast('2020-01-01' as timestamp)), " +
      "(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(days("time"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 42.0, cast('2020-01-01' as timestamp)), " +
      "(1, 44.0, cast('2020-01-15' as timestamp)), " +
      "(1, 45.0, cast('2020-01-15' as timestamp)), " +
      "(2, 11.0, cast('2020-01-01' as timestamp)), " +
      "(3, 19.5, cast('2020-02-01' as timestamp))")

    val df = sql(
      s"""
        |SELECT x, count(*) FROM (
        | SELECT /*+ broadcast(t2) */ arrive_time as x, * FROM testcat.ns.$items t1
        | JOIN testcat.ns.$purchases t2 ON t1.arrive_time = t2.time
        |)
        |GROUP BY x
        |""".stripMargin)
    checkAnswer(df,
      Seq(Row(Timestamp.valueOf("2020-01-01 00:00:00"), 6),
        Row(Timestamp.valueOf("2020-01-15 00:00:00"), 2),
        Row(Timestamp.valueOf("2020-02-01 00:00:00"), 1)))
    assert(collectAllShuffles(df.queryExecution.executedPlan).isEmpty)

    val df2 = sql(
      s"""
        |WITH t1 (SELECT * FROM testcat.ns.$items)
        |SELECT x, count(*) FROM (
        | SELECT /*+ broadcast(t2) */ t2.time as x FROM t1
        | JOIN testcat.ns.$purchases t2 ON t1.arrive_time = t2.time
        | JOIN t1 t3 ON t1.arrive_time = t3.arrive_time
        |) GROUP BY x
        |""".stripMargin)
    checkAnswer(df2,
      Seq(Row(Timestamp.valueOf("2020-01-01 00:00:00"), 18),
        Row(Timestamp.valueOf("2020-01-15 00:00:00"), 2),
        Row(Timestamp.valueOf("2020-02-01 00:00:00"), 1)))
    assert(collectAllShuffles(df2.queryExecution.executedPlan).isEmpty)
  }

  test("SPARK-42038: partially clustered: with same partition keys and one side fully clustered") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 45.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 50.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 15.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 20.0, cast('2020-01-03' as timestamp)), " +
        s"(3, 20.0, cast('2020-02-01' as timestamp))")

    Seq(true, false).foreach { pushDownValues =>
      Seq(("true", 5), ("false", 3)).foreach {
        case (enable, expected) =>
          withSQLConf(
              SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
              SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> enable) {
            val df = createJoinTestDF(Seq("id" -> "item_id"))
            val shuffles = collectShuffles(df.queryExecution.executedPlan)
            assert(shuffles.isEmpty, "should not contain any shuffle")
            if (pushDownValues) {
              val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
              assert(groupPartitions.forall(_.outputPartitioning.numPartitions == expected))
            }
            checkAnswer(df, Seq(Row(1, "aa", 40.0, 45.0), Row(1, "aa", 40.0, 50.0),
              Row(2, "bb", 10.0, 15.0), Row(2, "bb", 10.0, 20.0), Row(3, "cc", 15.5, 20.0)))
          }
      }
    }
  }

  test("SPARK-42038: partially clustered: with same partition keys and both sides partially " +
      "clustered") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 45.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 50.0, cast('2020-01-02' as timestamp)), " +
        s"(1, 55.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 15.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 20.0, cast('2020-01-03' as timestamp)), " +
        s"(2, 22.0, cast('2020-01-03' as timestamp)), " +
        s"(3, 20.0, cast('2020-02-01' as timestamp))")

    Seq(true, false).foreach { pushDownValues =>
      Seq(("true", 7), ("false", 3)).foreach {
        case (enable, expected) =>
          withSQLConf(
              SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
              SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> enable) {
            val df = createJoinTestDF(Seq("id" -> "item_id"))
            val shuffles = collectShuffles(df.queryExecution.executedPlan)
            assert(shuffles.isEmpty, "should not contain any shuffle")
            if (pushDownValues) {
              val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
              assert(groupPartitions.forall(_.outputPartitioning.numPartitions === expected))
            }
            checkAnswer(df, Seq(
              Row(1, "aa", 40.0, 45.0), Row(1, "aa", 40.0, 50.0), Row(1, "aa", 40.0, 55.0),
              Row(1, "aa", 41.0, 45.0), Row(1, "aa", 41.0, 50.0), Row(1, "aa", 41.0, 55.0),
              Row(2, "bb", 10.0, 15.0), Row(2, "bb", 10.0, 20.0), Row(2, "bb", 10.0, 22.0),
              Row(3, "cc", 15.5, 20.0)))
          }
      }
    }
  }

  test("SPARK-42038: partially clustered: with different partition keys and both sides partially " +
      "clustered") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp)), " +
        s"(4, 'dd', 18.0, cast('2023-01-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 45.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 50.0, cast('2020-01-02' as timestamp)), " +
        s"(1, 55.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 15.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 20.0, cast('2020-01-03' as timestamp)), " +
        s"(2, 25.0, cast('2020-01-03' as timestamp)), " +
        s"(2, 30.0, cast('2020-01-03' as timestamp)), " +
        s"(3, 20.0, cast('2020-02-01' as timestamp)), " +
        s"(5, 30.0, cast('2023-01-01' as timestamp))")

    Seq(true, false).foreach { pushDownValues =>
      Seq((true, true, 8), (false, true, 3), (true, false, 10), (false, false, 5)).foreach {
        case (partial, filter, expected) =>
          withSQLConf(
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
            SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> filter.toString,
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> partial.toString) {
            val df = createJoinTestDF(Seq("id" -> "item_id"))
            val shuffles = collectShuffles(df.queryExecution.executedPlan)
            if (pushDownValues) {
              assert(shuffles.isEmpty, "should not contain any shuffle")
              val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
              assert(groupPartitions.forall(_.outputPartitioning.numPartitions === expected))
            } else {
              assert(shuffles.nonEmpty,
                "should contain shuffle when not pushing down partition values")
            }
            checkAnswer(df, Seq(
              Row(1, "aa", 40.0, 45.0), Row(1, "aa", 40.0, 50.0), Row(1, "aa", 40.0, 55.0),
              Row(1, "aa", 41.0, 45.0), Row(1, "aa", 41.0, 50.0), Row(1, "aa", 41.0, 55.0),
              Row(2, "bb", 10.0, 15.0), Row(2, "bb", 10.0, 20.0), Row(2, "bb", 10.0, 25.0),
              Row(2, "bb", 10.0, 30.0), Row(3, "cc", 15.5, 20.0)))
          }
      }
    }
  }


  test("SPARK-42038: partially clustered: with different partition keys and missing keys on " +
      "left-hand side") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-02' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp)), " +
        s"(4, 'dd', 18.0, cast('2023-01-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 45.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 50.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 15.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 20.0, cast('2020-01-03' as timestamp)), " +
        s"(2, 25.0, cast('2020-01-03' as timestamp)), " +
        s"(2, 30.0, cast('2020-01-03' as timestamp)), " +
        s"(3, 20.0, cast('2020-02-01' as timestamp)), " +
        s"(5, 30.0, cast('2023-01-01' as timestamp))")

    Seq(true, false).foreach { pushDownValues =>
      Seq((true, true, 3), (false, true, 2), (true, false, 9), (false, false, 5)).foreach {
        case(partial, filter, expected) =>
          withSQLConf(
              SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
              SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> filter.toString,
              SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key ->
                partial.toString) {
            val df = createJoinTestDF(Seq("id" -> "item_id"))
            val shuffles = collectShuffles(df.queryExecution.executedPlan)
            if (pushDownValues) {
              assert(shuffles.isEmpty, "should not contain any shuffle")
              val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
              assert(groupPartitions.forall(_.outputPartitioning.numPartitions === expected))
            } else {
              assert(shuffles.nonEmpty,
                "should contain shuffle when not pushing down partition values")
            }
            checkAnswer(df, Seq(
              Row(1, "aa", 40.0, 45.0), Row(1, "aa", 40.0, 50.0),
              Row(1, "aa", 41.0, 45.0), Row(1, "aa", 41.0, 50.0),
              Row(3, "cc", 15.5, 20.0)))
          }
      }
    }
  }

  test("SPARK-42038: partially clustered: with different partition keys and missing keys on " +
      "right-hand side") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(2, 15.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 20.0, cast('2020-01-03' as timestamp)), " +
        s"(3, 20.0, cast('2020-02-01' as timestamp)), " +
        s"(4, 25.0, cast('2020-02-01' as timestamp)), " +
        s"(5, 30.0, cast('2023-01-01' as timestamp))")

    Seq(true, false).foreach { pushDownValues =>
      Seq((true, true, 2), (false, true, 2), (true, false, 6), (false, false, 5)).foreach {
        case (partial, filter, expected) =>
          withSQLConf(
              SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
              SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> filter.toString,
              SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key ->
                partial.toString) {
            val df = createJoinTestDF(Seq("id" -> "item_id"))
            val shuffles = collectShuffles(df.queryExecution.executedPlan)
            if (pushDownValues) {
              assert(shuffles.isEmpty, "should not contain any shuffle")
              val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
              assert(groupPartitions.forall(_.outputPartitioning.numPartitions === expected))
            } else {
              assert(shuffles.nonEmpty,
                "should contain shuffle when not pushing down partition values")
            }
            checkAnswer(df, Seq(
              Row(2, "bb", 10.0, 15.0), Row(2, "bb", 10.0, 20.0), Row(3, "cc", 15.5, 20.0)))
          }
      }
    }
  }

  test("SPARK-42038: partially clustered: left outer join") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'bb', 15.0, cast('2020-01-02' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(2, 20.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 20.0, cast('2020-02-01' as timestamp)), " +
        s"(4, 25.0, cast('2020-02-01' as timestamp)), " +
        s"(5, 30.0, cast('2023-01-01' as timestamp))")

    // In a left-outer join, and when the left side has larger stats, partially clustered
    // distribution should kick in and pick the right hand side to replicate partitions.
    Seq(true, false).foreach { pushDownValues =>
      Seq((true, true, 5), (false, true, 3), (true, false, 7), (false, false, 5)).foreach {
        case (partial, filter, expected) =>
          withSQLConf(
            SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> false.toString,
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
            SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> filter.toString,
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key ->
              partial.toString) {
            val df = createJoinTestDF(
              Seq("id" -> "item_id", "arrive_time" -> "time"), joinType = "LEFT")
            val shuffles = collectShuffles(df.queryExecution.executedPlan)
            if (pushDownValues) {
              assert(shuffles.isEmpty, "should not contain any shuffle")
              val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
              assert(groupPartitions.forall(_.outputPartitioning.numPartitions === expected))
            } else {
              assert(shuffles.nonEmpty,
                "should contain shuffle when not pushing down partition values")
            }
            checkAnswer(df, Seq(
              Row(1, "aa", 40.0, null), Row(1, "aa", 41.0, null),
              Row(2, "bb", 10.0, 20.0), Row(2, "bb", 15.0, null), Row(3, "cc", 15.5, 20.0)))
          }
      }
    }
  }

  test("SPARK-42038: partially clustered: right outer join") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 45.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 15.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 20.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 20.0, cast('2020-02-01' as timestamp)), " +
        s"(4, 25.0, cast('2020-02-01' as timestamp)), " +
        s"(5, 30.0, cast('2023-01-01' as timestamp))")

    // The left-hand side is picked as the side to replicate partitions based on stats, but since
    // this is right outer join, partially clustered distribution won't kick in, and Spark should
    // only push down partition values on both side.
    Seq(true, false).foreach { pushDownValues =>
      Seq(("true", 5), ("false", 5)).foreach {
        case (enable, expected) =>
          withSQLConf(
            SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> false.toString,
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> enable) {
            val df = createJoinTestDF(
              Seq("id" -> "item_id", "arrive_time" -> "time"), joinType = "RIGHT")
            val shuffles = collectShuffles(df.queryExecution.executedPlan)
            if (pushDownValues) {
              assert(shuffles.isEmpty, "should not contain any shuffle")
              val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
              assert(groupPartitions.forall(_.outputPartitioning.numPartitions === expected))
            } else {
              assert(shuffles.nonEmpty,
                "should contain shuffle when not pushing down partition values")
            }
            checkAnswer(df, Seq(
              Row(null, null, null, 25.0), Row(null, null, null, 30.0),
              Row(1, "aa", 40.0, 45.0),
              Row(2, "bb", 10.0, 15.0), Row(2, "bb", 10.0, 20.0), Row(3, "cc", 15.5, 20.0)))
          }
      }
    }
  }

  test("SPARK-42038: partially clustered: full outer join is not applicable") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-01-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 45.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 15.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 20.0, cast('2020-01-02' as timestamp)), " +
        s"(3, 20.0, cast('2020-01-01' as timestamp)), " +
        s"(4, 25.0, cast('2020-01-01' as timestamp)), " +
        s"(5, 30.0, cast('2023-01-01' as timestamp))")

    Seq(true, false).foreach { pushDownValues =>
      Seq(("true", 5), ("false", 5)).foreach {
        case (enable, expected) =>
          withSQLConf(
            SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> false.toString,
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> enable) {
            val df = createJoinTestDF(
              Seq("id" -> "item_id", "arrive_time" -> "time"), joinType = "FULL OUTER")
            val shuffles = collectShuffles(df.queryExecution.executedPlan)
            if (pushDownValues) {
              assert(shuffles.isEmpty, "should not contain any shuffle")
              val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
              assert(groupPartitions.forall(_.outputPartitioning.numPartitions === expected))
            } else {
              assert(shuffles.nonEmpty,
                "should contain shuffle when not pushing down partition values")
            }
            checkAnswer(df, Seq(
              Row(null, null, null, 20.0), Row(null, null, null, 25.0), Row(null, null, null, 30.0),
              Row(1, "aa", 40.0, 45.0), Row(1, "aa", 41.0, null),
              Row(2, "bb", 10.0, 15.0), Row(3, "cc", 15.5, 20.0)))
          }
      }
    }
  }

  test("[SPARK-53074] partial clustering avoided to meet a non-JOIN required distribution") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
      "(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 45.0, cast('2020-01-01' as timestamp)), " +
      "(1, 50.0, cast('2020-01-02' as timestamp)), " +
      "(2, 15.0, cast('2020-01-02' as timestamp)), " +
      "(2, 20.0, cast('2020-01-03' as timestamp)), " +
      "(3, 20.0, cast('2020-02-01' as timestamp))")

    for {
      pushDownValues <- Seq(true, false)
      enable <- Seq("true", "false")
    } yield {
      withSQLConf(
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> enable) {
        // The left side uses a key-grouped partitioning to satisfy the WINDOW function's
        // required distribution. By default, the left side will be partially clustered (since
        // it's estimated to be larger), but this partial clustering won't be applied because the
        // left side needs to be key-grouped partitioned to satisfy the WINDOW's required
        // distribution.
        // The left side needs to project additional fields to ensure it's estimated to be
        // larger than the right side.
        val df = sql(
          s"""
             |WITH purchases_windowed AS (
             |  SELECT
             |    ROW_NUMBER() OVER (
             |      PARTITION BY item_id ORDER BY time DESC
             |    ) AS RN,
             |    item_id,
             |    price,
             |    STRUCT(item_id, price, time) AS purchases_struct
             |  FROM testcat.ns.$purchases
             |)
             |SELECT
             |  SUM(p.price),
             |  SUM(p.purchases_struct.item_id),
             |  SUM(p.purchases_struct.price),
             |  MAX(p.purchases_struct.time)
             |FROM
             |  purchases_windowed p JOIN testcat.ns.$items i
             |  ON i.id = p.item_id
             |WHERE p.RN = 1
             |""".stripMargin)
        checkAnswer(df, Seq(Row(140.0, 7, 140.0, Timestamp.valueOf("2020-02-01 00:00:00"))))
        val shuffles = collectShuffles(df.queryExecution.executedPlan)
        assert(shuffles.isEmpty, "should not contain any shuffle")
        if (pushDownValues) {
          val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
          assert(groupPartitions.forall(_.outputPartitioning.numPartitions === 3))
        }
      }
    }
  }

  test("SPARK-55848: dropDuplicates after SPJ with partial clustering") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    // Two rows for id=1 so partial clustering may split them across tasks
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        "(1, 'aa', 41.0, cast('2020-01-15' as timestamp)), " +
        "(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        "(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(1, 42.0, cast('2020-01-01' as timestamp)), " +
        "(1, 50.0, cast('2020-01-02' as timestamp)), " +
        "(2, 11.0, cast('2020-01-01' as timestamp)), " +
        "(3, 19.5, cast('2020-02-01' as timestamp))")

    withSQLConf(
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> true.toString) {
      // dropDuplicates on the join key after a partially-clustered SPJ must still
      // produce the correct number of distinct ids.  Before the fix, the
      // partially-clustered partitioning was incorrectly treated as satisfying
      // ClusteredDistribution, so EnsureRequirements did not insert an Exchange
      // before the dedup, leading to duplicate rows.
      val df = sql(
        s"""
           |${selectWithMergeJoinHint("i", "p")} DISTINCT i.id
           |FROM testcat.ns.$items i
           |JOIN testcat.ns.$purchases p ON i.id = p.item_id
           |""".stripMargin)
      checkAnswer(df, Seq(Row(1), Row(2), Row(3)))

      // One GroupPartitionsExec per join child to align the partially-clustered
      // partitions, and one above the join to group for the aggregate.
      val joinGP = collectGroupPartitions(df.queryExecution.executedPlan)
      assert(joinGP.size === 2,
        "expected 2 GroupPartitionsExec under the join")
      val allGP = collectAllGroupPartitions(df.queryExecution.executedPlan)
      assert(allGP.size === 3,
        "expected 3 GroupPartitionsExec total (2 under join + 1 above for aggregate)")
    }
  }

  test("SPARK-55848: Window dedup after SPJ with partial clustering") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        "(1, 'aa', 41.0, cast('2020-01-15' as timestamp)), " +
        "(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        "(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(1, 42.0, cast('2020-01-01' as timestamp)), " +
        "(1, 50.0, cast('2020-01-02' as timestamp)), " +
        "(2, 11.0, cast('2020-01-01' as timestamp)), " +
        "(3, 19.5, cast('2020-02-01' as timestamp))")

    withSQLConf(
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> true.toString) {
      // Use ROW_NUMBER() OVER to dedup joined rows per id after a partially-clustered
      // SPJ.  The WINDOW operator requires ClusteredDistribution on i.id; with partial
      // clustering the plan must insert the right exchange/group so that the window
      // produces exactly one row per id.
      val df = sql(
        s"""
           |SELECT id, price FROM (
           |  ${selectWithMergeJoinHint("i", "p")} i.id, i.price,
           |    ROW_NUMBER() OVER (PARTITION BY i.id ORDER BY i.price DESC) AS rn
           |  FROM testcat.ns.$items i
           |  JOIN testcat.ns.$purchases p ON i.id = p.item_id
           |) t WHERE rn = 1
           |""".stripMargin)
      checkAnswer(df, Seq(Row(1, 41.0f), Row(2, 10.0f), Row(3, 15.5f)))

      // One GroupPartitionsExec per join child to align the partially-clustered
      // partitions, and one above the join to group for the window.
      val joinGP = collectGroupPartitions(df.queryExecution.executedPlan)
      assert(joinGP.size === 2,
        "expected 2 GroupPartitionsExec under the join")
      val allGP = collectAllGroupPartitions(df.queryExecution.executedPlan)
      assert(allGP.size === 3,
        "expected 3 GroupPartitionsExec total (2 under join + 1 above for window)")
    }
  }

  test("SPARK-55848: checkpointed partially-clustered join with dedup") {
    withTempDir { dir =>
      spark.sparkContext.setCheckpointDir(dir.getPath)
      val items_partitions = Array(identity("id"))
      createTable(items, itemsColumns, items_partitions)
      sql(s"INSERT INTO testcat.ns.$items VALUES " +
          "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
          "(1, 'aa', 41.0, cast('2020-01-15' as timestamp)), " +
          "(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
          "(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

      val purchases_partitions = Array(identity("item_id"))
      createTable(purchases, purchasesColumns, purchases_partitions)
      sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
          "(1, 42.0, cast('2020-01-01' as timestamp)), " +
          "(1, 50.0, cast('2020-01-02' as timestamp)), " +
          "(2, 11.0, cast('2020-01-01' as timestamp)), " +
          "(3, 19.5, cast('2020-02-01' as timestamp))")

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> true.toString) {
        // Checkpoint the JOIN result (not the scan) so the checkpoint node carries the
        // partially-clustered KeyGroupedPartitioning. The dedup on top must still insert
        // the required grouping operator because partially-clustered partitioning does not
        // satisfy ClusteredDistribution.
        val joinedDf = sql(
          s"""${selectWithMergeJoinHint("i", "p")} i.id, i.name, i.price
             |FROM testcat.ns.$items i
             |JOIN testcat.ns.$purchases p ON i.id = p.item_id""".stripMargin)
        val checkpointedDf = joinedDf.checkpoint()
        val df = checkpointedDf.select("id").distinct()
        checkAnswer(df, Seq(Row(1), Row(2), Row(3)))

        val checkpointScans = collect(df.queryExecution.executedPlan) {
          case r: RDDScanExec => r
        }
        assert(checkpointScans.exists(_.outputPartitioning match {
          case kp: physical.KeyedPartitioning => !kp.isGrouped
          case _ => false
        }), "checkpoint (RDDScanExec) should have ungrouped KeyedPartitioning")

        val allGroupPartitions = collectAllGroupPartitions(df.queryExecution.executedPlan)
        assert(allGroupPartitions.size === 1,
          "expected 1 GroupPartitionsExec above the checkpointed join for dedup")
      }
    }
  }

  test("SPARK-60541: a checkpointed scan with a transform partitioning stays in whole-stage " +
      "codegen") {
    // The test catalog's `bucket` has only `produceResult`, so a node that evaluates it runs
    // outside whole-stage codegen. The scan of the checkpoint only reports it in its partitioning.
    createTable(items, Array(Column.create("id", LongType), Column.create("name", StringType)),
      Array(bucket(4, "id")))
    sql(s"INSERT INTO testcat.ns.$items VALUES (1, 'a'), (2, 'b'), (3, 'a'), (5, 'c')")
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val df = spark.table(s"testcat.ns.$items").localCheckpoint().groupBy("name").count()
      checkAnswer(df, Seq(Row("a", 2), Row("b", 1), Row("c", 1)))
      val plan = df.queryExecution.executedPlan
      val scans = collect(plan) { case r: RDDScanExec => r }
      assert(scans.size == 1 && (scans.head.outputPartitioning match {
        case k: physical.KeyedPartitioning =>
          k.expressions.exists(_.isInstanceOf[TransformExpression])
        case _ => false
      }), s"test setup:\n$plan")
      assert(codegenStageNodes(plan).exists(_.isInstanceOf[RDDScanExec]), plan)
    }
  }

  test("SPARK-60618: Skip the pass-through GroupPartitionsExec in a storage-partitioned " +
    "join's alignment") {
    // `items` reports more partition keys than the join uses, so the aligned layout has to be
    // projected onto the join keys. The shuffled side is laid out on that same projection, so
    // its `GroupPartitionsExec` would only re-state the keys its shuffle already has and must
    // not be built.
    withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "100m",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      withTable(s"testcat.ns.$items", s"testcat.ns.$purchases") {
        createTable(items, itemsColumns, Array(identity("id"), identity("name")))
        sql(s"INSERT INTO testcat.ns.$items VALUES " +
            s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
            s"(1, 'aa', 30.0, cast('2020-01-02' as timestamp)), " +
            s"(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
            s"(4, 'cc', 15.5, cast('2020-02-01' as timestamp))")
        createTable(purchases, purchasesColumns, Array.empty)
        sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
            s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
            s"(1, 89.0, cast('2020-01-03' as timestamp)), " +
            s"(3, 19.5, cast('2020-02-01' as timestamp)), " +
            s"(5, 26.0, cast('2023-01-01' as timestamp)), " +
            s"(6, 50.0, cast('2023-02-01' as timestamp))")

        val df = sql(s"SELECT i.id, i.name, i.price AS purchase_price, p.price AS sale_price " +
            s"FROM testcat.ns.$items i JOIN testcat.ns.$purchases p ON i.id = p.item_id")
        checkAnswer(df, Seq(
          Row(1, "aa", 30.0, 42.0), Row(1, "aa", 30.0, 89.0),
          Row(1, "aa", 40.0, 42.0), Row(1, "aa", 40.0, 89.0),
          Row(3, "bb", 10.0, 19.5)))

        val plan = df.queryExecution.executedPlan
        // The one-side shuffle still happens; only the regrouping node over it goes away.
        assert(collectAllShuffles(plan).size == 1, s"expected one shuffle:\n$plan")
        assert(collect(plan) {
          case g: GroupPartitionsExec
              if g.child.isInstanceOf[ShuffleQueryStageExec] ||
                g.child.isInstanceOf[AQEShuffleReadExec] => g
        }.isEmpty, s"no GroupPartitionsExec should sit over a shuffle stage:\n$plan")
        // Without the node over the stage the join converts to a shuffled hash join.
        val shj = collect(plan) { case j: ShuffledHashJoinExec => j }
        assert(shj.size == 1 && collect(plan) { case j: SortMergeJoinExec => j }.isEmpty,
          s"the join should convert to a shuffled hash join:\n$plan")
        // The source side keeps its node: `items` holds two splits for key (1, 'aa'), and merging
        // them is work the join needs.
        assert(collect(shj.head.left) { case _: GroupPartitionsExec => true }.nonEmpty,
          s"the source side should keep its grouping node:\n$plan")
      }
    }
  }

  test("SPARK-41471: shuffle one side: only one side reports partitioning") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
      "(4, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 42.0, cast('2020-01-01' as timestamp)), " +
      "(3, 19.5, cast('2020-02-01' as timestamp))")

    Seq(true, false).foreach { shuffle =>
      withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> shuffle.toString) {
        val df = createJoinTestDF(Seq("id" -> "item_id"))
        val shuffles = collectShuffles(df.queryExecution.executedPlan)
        if (shuffle) {
          assert(shuffles.size == 1, "only shuffle one side not report partitioning")
        } else {
          assert(shuffles.size == 2, "should add two side shuffle when bucketing shuffle one side" +
            " is not enabled")
        }

        checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0), Row(3, "bb", 10.0, 19.5)))
      }
    }
  }

  test("SPARK-41471: shuffle one side: shuffle side has more partition value") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
      "(4, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 42.0, cast('2020-01-01' as timestamp)), " +
      "(3, 19.5, cast('2020-02-01' as timestamp)), " +
      "(5, 26.0, cast('2023-01-01' as timestamp)), " +
      "(6, 50.0, cast('2023-02-01' as timestamp))")

    Seq(true, false).foreach { shuffle =>
      withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> shuffle.toString) {
        Seq("", "LEFT OUTER", "RIGHT OUTER", "FULL OUTER").foreach { joinType =>
          val df = createJoinTestDF(Seq("id" -> "item_id"), joinType = joinType)
          val shuffles = collectShuffles(df.queryExecution.executedPlan)
          if (shuffle) {
            assert(shuffles.size == 1, "only shuffle one side not report partitioning")
          } else {
            assert(shuffles.size == 2, "should add two side shuffle when bucketing shuffle one " +
              "side is not enabled")
          }
          joinType match {
            case "" =>
              checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0), Row(3, "bb", 10.0, 19.5)))
            case "LEFT OUTER" =>
              checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0), Row(3, "bb", 10.0, 19.5),
                Row(4, "cc", 15.5, null)))
            case "RIGHT OUTER" =>
              checkAnswer(df, Seq(Row(null, null, null, 26.0), Row(null, null, null, 50.0),
                Row(1, "aa", 40.0, 42.0), Row(3, "bb", 10.0, 19.5)))
            case "FULL OUTER" =>
              checkAnswer(df, Seq(Row(null, null, null, 26.0), Row(null, null, null, 50.0),
                Row(1, "aa", 40.0, 42.0), Row(3, "bb", 10.0, 19.5),
                Row(4, "cc", 15.5, null)))
          }
        }
      }
    }
  }

  test("SPARK-41471: shuffle one side: only one side reports partitioning with two identity") {
    val items_partitions = Array(identity("id"), identity("arrive_time"))
    createTable(items, itemsColumns, items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
      "(4, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 42.0, cast('2020-01-01' as timestamp)), " +
      "(3, 19.5, cast('2020-02-01' as timestamp))")

    Seq(true, false).foreach { shuffle =>
      withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> shuffle.toString) {
        val df = createJoinTestDF(Seq("id" -> "item_id", "arrive_time" -> "time"))
        val shuffles = collectShuffles(df.queryExecution.executedPlan)
        if (shuffle) {
          assert(shuffles.size == 1, "only shuffle one side not report partitioning")
        } else {
          assert(shuffles.size == 2, "should add two side shuffle when bucketing shuffle one side" +
            " is not enabled")
        }

        checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0)))
      }
    }
  }

  test("SPARK-41471: shuffle one side: partitioning with transform") {
    val items_partitions = Array(years("arrive_time"))
    createTable(items, itemsColumns, items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
      "(4, 'cc', 15.5, cast('2021-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 42.0, cast('2020-01-01' as timestamp)), " +
      "(3, 19.5, cast('2021-02-01' as timestamp))")

    Seq(true, false).foreach { shuffle =>
      withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> shuffle.toString) {
        val df = createJoinTestDF(Seq("arrive_time" -> "time"))
        val shuffles = collectShuffles(df.queryExecution.executedPlan)
        if (shuffle) {
          assert(shuffles.size == 1, "partitioning with transform should trigger SPJ")
        } else {
          assert(shuffles.size == 2, "should add two side shuffle when bucketing shuffle one side" +
            " is not enabled")
        }

        checkAnswer(df, Seq(
          Row(1, "aa", 40.0, 42.0),
          Row(3, "bb", 10.0, 42.0),
          Row(4, "cc", 15.5, 19.5)))
      }
    }
  }

  test("SPARK-41471: shuffle one side: work with group partition split") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
      "(4, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 42.0, cast('2020-01-01' as timestamp)), " +
      "(3, 19.5, cast('2020-02-01' as timestamp)), " +
      "(5, 26.0, cast('2023-01-01' as timestamp)), " +
      "(6, 50.0, cast('2023-02-01' as timestamp))")

    Seq(true, false).foreach { shuffle =>
      withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> shuffle.toString,
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true") {
        val df = createJoinTestDF(Seq("id" -> "item_id"))
        checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0), Row(3, "bb", 10.0, 19.5)))
      }
    }
  }

  test("SPARK-59054: shuffle one side: partition keys with binary type") {
    val items_partitions = Array(identity("id"))
    createTable(items, Array(
      Column.create("id", BinaryType),
      Column.create("name", StringType),
      Column.create("price", DoubleType)), items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(X'0101', 'aa', 40.0), " +
      "(X'0202', 'bb', 10.0), " +
      "(X'0303', 'cc', 15.5), " +
      "(X'0404', 'dd', 20.0)")

    createTable(purchases, Array(
      Column.create("item_id", BinaryType),
      Column.create("price", DoubleType)), Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(X'0101', 42.0), (X'0101', 44.0), (X'0202', 11.0), (X'0202', 19.5), " +
      "(X'0303', 26.0), (X'0303', 30.0), (X'0404', 50.0), (X'0404', 60.0)")

    Seq(true, false).foreach { shuffle =>
      withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> shuffle.toString) {
        val df = createJoinTestDF(Seq("id" -> "item_id"))
        val shuffles = collectShuffles(df.queryExecution.executedPlan)
        if (shuffle) {
          assert(shuffles.size == 1, "only shuffle one side not report partitioning")
        } else {
          assert(shuffles.size == 2, "should add two side shuffle when bucketing shuffle one " +
            "side is not enabled")
        }

        checkAnswer(df, Seq(
          Row(Array[Byte](1, 1), "aa", 40.0, 42.0),
          Row(Array[Byte](1, 1), "aa", 40.0, 44.0),
          Row(Array[Byte](2, 2), "bb", 10.0, 11.0),
          Row(Array[Byte](2, 2), "bb", 10.0, 19.5),
          Row(Array[Byte](3, 3), "cc", 15.5, 26.0),
          Row(Array[Byte](3, 3), "cc", 15.5, 30.0),
          Row(Array[Byte](4, 4), "dd", 20.0, 50.0),
          Row(Array[Byte](4, 4), "dd", 20.0, 60.0)))
      }
    }
  }

  test("SPARK-59054: shuffle one side: struct partition keys with different field names") {
    // Struct equality ignores field names, so joining STRUCT<a:INT> with STRUCT<b:INT> is legal
    // and SPJ stays eligible. The shuffled side's lookup keys carry its own schema while the
    // partitioner's map keys come from the keyed side, so key comparison must not depend on
    // the field names.
    val items_partitions = Array(identity("id"))
    createTable(items, Array(
      Column.create("id", structA),
      Column.create("name", StringType),
      Column.create("price", DoubleType)), items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(named_struct('a', 1), 'aa', 40.0), " +
      "(named_struct('a', 2), 'bb', 10.0), " +
      "(named_struct('a', 3), 'cc', 15.5), " +
      "(named_struct('a', 4), 'dd', 20.0)")

    createTable(purchases, Array(
      Column.create("item_id", structB),
      Column.create("price", DoubleType)), Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(named_struct('b', 1), 42.0), (named_struct('b', 2), 19.5), " +
      "(named_struct('b', 3), 26.0), (named_struct('b', 4), 50.0)")

    Seq(true, false).foreach { shuffle =>
      withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> shuffle.toString) {
        val df = createJoinTestDF(Seq("id" -> "item_id"))
        val shuffles = collectShuffles(df.queryExecution.executedPlan)
        if (shuffle) {
          assert(shuffles.size == 1, "only shuffle one side not report partitioning")
        } else {
          assert(shuffles.size == 2, "should add two side shuffle when bucketing shuffle one " +
            "side is not enabled")
        }

        checkAnswer(df, Seq(
          Row(Row(1), "aa", 40.0, 42.0),
          Row(Row(2), "bb", 10.0, 19.5),
          Row(Row(3), "cc", 15.5, 26.0),
          Row(Row(4), "dd", 20.0, 50.0)))
      }
    }
  }

  test("SPARK-59187: a union of a key that repeats across children under two namings joins right") {
    // Two keyed sides holding one logical key under two namings, `struct<a:int>` and
    // `struct<b:int>`. Struct equality ignores field names, so the union merges their keys and the
    // merged list holds that key twice. It has to report that it does, or nothing regroups it and
    // `s4` is shuffled straight onto it. `KeyGroupedPartitioner`'s map keeps one partition per key,
    // so the union partition holding the earlier copy gets no rows and its row is dropped.
    withTable("t1", "t2", "s4") {
      createTable("t1", Array(Column.create("k1", structA)), Array(identity("k1")))
      sql("INSERT INTO testcat.ns.t1 VALUES (named_struct('a', 1)), (named_struct('a', 2))")
      createTable("t2", Array(Column.create("k2", structB)), Array(identity("k2")))
      sql("INSERT INTO testcat.ns.t2 VALUES (named_struct('b', 1))")
      createTable("s4", Array(
        Column.create("k4", structB),
        Column.create("w", StringType)), Array.empty)
      sql("INSERT INTO testcat.ns.s4 VALUES " +
        "(named_struct('b', 1), 'x'), (named_struct('b', 2), 'y')")

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true") {
        val unionSql =
          """SELECT k1 AS k FROM testcat.ns.t1
            |UNION ALL
            |SELECT k2 AS k FROM testcat.ns.t2
            |""".stripMargin
        val df = sql(s"""SELECT u.k, s.w FROM ($unionSql) u JOIN testcat.ns.s4 s ON u.k = s.k4""")
        checkAnswer(df, Seq(Row(Row(1), "x"), Row(Row(1), "x"), Row(Row(2), "y")))

        val union = sql(unionSql).queryExecution.executedPlan
          .collectFirst { case u: UnionExec => u }.get
        union.outputPartitioning match {
          case kp: physical.KeyedPartitioning =>
            assert(kp.numPartitions === 3, "two children's keys, concatenated")
            assert(!kp.isGrouped,
              "the key `t1` and `t2` share is in the list twice, however each named it")
          case other => fail(s"Expected the union to merge the children's keys, got $other")
        }
      }
    }
  }

  test("SPARK-59187: two keyed sides whose struct field names differ join without a shuffle") {
    // The join is legal, since struct equality ignores field names, and the two sides hold the same
    // key values. Key rows are compared at types with the naming erased, so the two sides' keys
    // pair and the join needs no shuffle. Before that erasure this threw
    // STORAGE_PARTITION_JOIN_INCOMPATIBLE_REDUCED_TYPES, for a join that reduced nothing.
    withTable("s1", "s2") {
      createTable("s1", Array(Column.create("id", structA), Column.create("v", StringType)),
        Array(identity("id")))
      sql("INSERT INTO testcat.ns.s1 VALUES " +
        "(named_struct('a', 1), 'x'), (named_struct('a', 2), 'y')")
      createTable("s2", Array(Column.create("k", structB), Column.create("w", StringType)),
        Array(identity("k")))
      sql("INSERT INTO testcat.ns.s2 VALUES " +
        "(named_struct('b', 1), 'p'), (named_struct('b', 2), 'q')")

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true") {
        val df = sql("SELECT s1.v, s2.w FROM testcat.ns.s1 JOIN testcat.ns.s2 ON s1.id = s2.k")
        assert(collectShuffles(df.queryExecution.executedPlan).isEmpty,
          "the two sides are laid out on the same keys")
        checkAnswer(df, Seq(Row("x", "p"), Row("y", "q")))
      }
    }
  }

  test("SPARK-63200: a zero-partition layout cannot serve as a one-side shuffle target") {
    withTable("testcat.ns.a", "testcat.ns.b", "testcat.ns.c") {
      val cols = Array(Column.create("id", IntegerType))
      createTable("a", cols, Array(identity("id")))
      createTable("b", cols, Array(identity("id")))
      createTable("c", cols, Array.empty)
      sql("INSERT INTO testcat.ns.a VALUES (1), (2)")
      sql("INSERT INTO testcat.ns.b VALUES (3), (4)")
      sql("INSERT INTO testcat.ns.c VALUES (5), (6)")

      // The inner join has no common keys. Shuffling c onto its empty layout would drop
      // both rows with no reduce tasks, or divide by zero when AQE materializes the shuffle.
      val numPartitions = 4
      Seq(false, true).foreach { aqe =>
        withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
            SQLConf.SHUFFLE_PARTITIONS.key -> numPartitions.toString,
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
          val df = sql(
            """SELECT c.id FROM testcat.ns.c c LEFT OUTER JOIN (
              |  SELECT a.id FROM testcat.ns.a a JOIN testcat.ns.b b ON a.id = b.id
              |) d ON c.id = d.id""".stripMargin)
          val plan = df.queryExecution.executedPlan
          assert(collectGroupPartitions(plan).count(_.outputPartitioning.numPartitions == 0) == 2)
          val exchanges = allExchanges(plan)
          assert(exchanges.size == 2)
          assert(exchanges.forall(_.outputPartitioning.numPartitions == numPartitions))
          checkAnswer(df, Seq(Row(5), Row(6)))
          assert(satisfiesRequirements(plan))
        }
      }
    }
  }

  test("SPARK-59187: a shuffled side keeps its own struct field names over shared empty keys") {
    // Shuffle c1 onto a1's nonempty layout, then prune their shared layout to nothing by
    // joining with b1. The two members must still agree on the key space even though their
    // expressions carry struct<a:int> and struct<b:int>.
    withTable("a1", "b1", "c1") {
      createTable("a1", Array(Column.create("id", structA)), Array(identity("id")))
      sql("INSERT INTO testcat.ns.a1 VALUES (named_struct('a', 1))")
      createTable("b1", Array(Column.create("id", structA)), Array(identity("id")))
      sql("INSERT INTO testcat.ns.b1 VALUES (named_struct('a', 2))")
      createTable("c1", Array(Column.create("k", structB)), Array.empty)
      sql("INSERT INTO testcat.ns.c1 VALUES (named_struct('b', 1))")

      Seq(false, true).foreach { aqe =>
        withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
          val df = sql(
            """SELECT j.id, j.k FROM
              |  (SELECT a1.id, c1.k FROM testcat.ns.a1 JOIN testcat.ns.c1 ON a1.id = c1.k) j
              |  JOIN testcat.ns.b1 ON j.id = b1.id
              |""".stripMargin)
          val plan = df.queryExecution.executedPlan
          assert(keyedPartitioningsOf(allExchanges(plan)).exists(_.numPartitions > 0))
          val membersByNode = collectAllGroupPartitions(plan)
            .map(node => keyedPartitioningsOf(Seq(node)).filter(_.partitionKeys.isEmpty))
          val members = membersByNode.find { nodeMembers =>
            nodeMembers.flatMap(_.expressions.map(_.dataType)).toSet == Set(structA, structB)
          }.getOrElse(fail(
            "test setup: one node reports both sides' expressions over one empty layout"))
          assert(members.map(_.expressions).distinct.size > 1,
            "test setup: a join reports the two sides' expressions over one layout")
          assert(members.map(_.keyDataTypes).distinct.size === 1,
            "and they answer for one key space, whatever each side calls its struct field")
          checkAnswer(df, Nil)
        }
      }
    }
  }

  test("SPARK-59285: two legs whose struct field names differ are still co-partitioned") {
    // Both legs prune to nothing, and their key spaces differ only in a struct field name, which
    // `identity` carries into the key type. A reduce cannot bridge that, since there is no reducer
    // between two attributes, so calling the two sides incompatible leaves nowhere to go: the join
    // must keep taking them as one layout.
    withTable("p1", "p2", "p3", "p4") {
      createTable("p1", Array(Column.create("id", structA)), Array(identity("id")))
      sql("INSERT INTO testcat.ns.p1 VALUES (named_struct('a', 1))")
      createTable("p2", Array(Column.create("id", structA)), Array(identity("id")))
      sql("INSERT INTO testcat.ns.p2 VALUES (named_struct('a', 2))")
      createTable("p3", Array(Column.create("k", structB)), Array(identity("k")))
      sql("INSERT INTO testcat.ns.p3 VALUES (named_struct('b', 1))")
      createTable("p4", Array(Column.create("k", structB)), Array(identity("k")))
      sql("INSERT INTO testcat.ns.p4 VALUES (named_struct('b', 2))")

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true") {
        val df = sql(
          """SELECT leg1.id, leg2.k FROM
            |  (SELECT p1.id AS id FROM testcat.ns.p1 JOIN testcat.ns.p2 ON p1.id = p2.id) leg1
            |  JOIN
            |  (SELECT p3.k AS k FROM testcat.ns.p3 JOIN testcat.ns.p4 ON p3.k = p4.k) leg2
            |  ON leg1.id = leg2.k
            |""".stripMargin)
        assert(collectShuffles(df.queryExecution.executedPlan).isEmpty,
          "the two legs are taken as one layout, so neither is shuffled")
        checkAnswer(df, Nil)
      }
    }
  }

  test("SPARK-59285: two sides whose partitions were all pruned are not one layout") {
    // Both legs prune to no partition at all, and they describe key spaces of different types:
    // `identity(id)` gives `LongType` keys, `bucket(4, id)` gives `IntegerType` ones. Key rows are
    // compared at their types, but two empty lists compare equal whatever they describe, so the
    // join over the two legs used to declare them co-partitioned on that alone and report both
    // partitionings as alternative descriptions of one layout. It reduces the identity side onto
    // the bucket key space instead, which is what the two sides actually share.
    //
    // The FULL OUTER join above brings `t5`'s keys in, so the `GroupPartitionsExec` below it lays
    // out real `IntegerType` key rows over that partitioning. That is what makes a member claiming
    // `LongType` keys harmful rather than merely untidy.
    val cols = Array(Column.create("id", LongType), Column.create("v", StringType))
    withTable("t1", "t2", "t3", "t4", "t5") {
      createTable("t1", cols, Array(identity("id")))
      sql("INSERT INTO testcat.ns.t1 VALUES (1, 'a1')")
      createTable("t2", cols, Array(identity("id")))
      sql("INSERT INTO testcat.ns.t2 VALUES (2, 'b2')")
      createTable("t3", cols, Array(bucket(4, "id")))
      sql("INSERT INTO testcat.ns.t3 VALUES (1, 'c1')")
      createTable("t4", cols, Array(bucket(4, "id")))
      sql("INSERT INTO testcat.ns.t4 VALUES (2, 'd2')")
      createTable("t5", cols, Array(bucket(4, "id")))
      sql("INSERT INTO testcat.ns.t5 VALUES (3, 'e3')")

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
        val df = sql(
          """SELECT legs.id1, legs.id2, t5.id AS id5
            |FROM (
            |  SELECT leg1.id AS id1, leg2.id AS id2
            |  FROM (SELECT t1.id AS id FROM testcat.ns.t1 JOIN testcat.ns.t2 ON t1.id = t2.id) leg1
            |  JOIN (SELECT t3.id AS id FROM testcat.ns.t3 JOIN testcat.ns.t4 ON t3.id = t4.id) leg2
            |  ON leg1.id = leg2.id
            |) legs
            |FULL OUTER JOIN testcat.ns.t5 ON legs.id2 = t5.id
            |""".stripMargin)
        val plan = df.queryExecution.executedPlan
        assert(!plan.exists { p =>
          keyedPartitioningsOf(Seq(p)).map(_.keyDataTypes).distinct.size > 1
        }, "no node reports two key spaces as one layout")
        assert(ValidateRequirements.validate(plan), "and the plan it does report holds up")

        // The assert above is on absence, so a regression that dropped every keyed claim would
        // satisfy it with no key space at all. These pin the claim positively: nothing shuffles,
        // and the topmost node that reports a keyed partitioning describes the bucket key space the
        // two legs share, which is `IntegerType` rather than the identity side's `LongType`. The
        // identity legs below it still report their own `LongType` space, which is why this asks
        // the topmost node rather than the whole plan.
        assert(collectAllShuffles(plan).isEmpty, "the whole query should be co-partitioned")
        val topKeySpaces = plan.collectFirst {
          case p if keyedPartitioningsOf(Seq(p)).nonEmpty =>
            keyedPartitioningsOf(Seq(p)).map(_.keyDataTypes).distinct
        }
        assert(topKeySpaces.contains(Seq(Seq(IntegerType))),
          s"the shared key space should be the bucket one, got $topKeySpaces")

        checkAnswer(df, Seq(Row(null, null, 3L)))
      }
    }
  }

  test("SPARK-59054: shuffle one side: partition transform collapsing -0.0 and 0.0") {
    withFunction(UnboundSignedZerosFunction) {
      // `signed_zeros` maps id 1 to -0.0 and id 2 to 0.0: two partition keys that are equal
      // under SQL semantics but distinct bitwise, which the grouped side collapses into one
      // partition. Rows of both forms on the shuffled side must land in that partition.
      val items_partitions = Array(
        Expressions.apply("signed_zeros", Expressions.column("id")))
      createTable(items, itemsColumns, items_partitions)

      sql(s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        "(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        "(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

      createTable(purchases, purchasesColumns, Array.empty)
      sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(1, 42.0, cast('2020-01-01' as timestamp)), " +
        "(2, 19.5, cast('2020-02-01' as timestamp)), " +
        "(3, 26.0, cast('2023-01-01' as timestamp))")

      Seq(true, false).foreach { shuffle =>
        withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> shuffle.toString) {
          val df = createJoinTestDF(Seq("id" -> "item_id"))
          val shuffles = collectShuffles(df.queryExecution.executedPlan)
          if (shuffle) {
            assert(shuffles.size == 1, "only shuffle one side not report partitioning")
          } else {
            assert(shuffles.size == 2, "should add two side shuffle when bucketing shuffle one " +
              "side is not enabled")
          }

          checkAnswer(df, Seq(
            Row(1, "aa", 40.0, 42.0),
            Row(2, "bb", 10.0, 19.5),
            Row(3, "cc", 15.5, 26.0)))
        }
      }
    }
  }

  test("SPARK-44641: duplicated records when SPJ is not triggered") {
    val items_partitions = Array(bucket(8, "id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"""
        INSERT INTO testcat.ns.$items VALUES
        (1, 'aa', 40.0, cast('2020-01-01' as timestamp)),
        (1, 'aa', 41.0, cast('2020-01-15' as timestamp)),
        (2, 'bb', 10.0, cast('2020-01-01' as timestamp)),
        (2, 'bb', 10.5, cast('2020-01-01' as timestamp)),
        (3, 'cc', 15.5, cast('2020-02-01' as timestamp))""")

    val purchases_partitions = Array(bucket(8, "item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"""INSERT INTO testcat.ns.$purchases VALUES
        (1, 42.0, cast('2020-01-01' as timestamp)),
        (1, 44.0, cast('2020-01-15' as timestamp)),
        (1, 45.0, cast('2020-01-15' as timestamp)),
        (2, 11.0, cast('2020-01-01' as timestamp)),
        (3, 19.5, cast('2020-02-01' as timestamp))""")

    Seq(true, false).foreach { pushDownValues =>
      Seq(true, false).foreach { partiallyClusteredEnabled =>
        withSQLConf(
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key ->
              partiallyClusteredEnabled.toString) {

          // join keys are not the same as the partition keys, therefore SPJ is not triggered.
          val df = createJoinTestDF(Seq("arrive_time" -> "time"), extraColumns = Seq("p.item_id"))
          val shuffles = collectShuffles(df.queryExecution.executedPlan)
          assert(shuffles.nonEmpty, "shuffle should exist when SPJ is not used")

          checkAnswer(df,
            Seq(
              Row(1, "aa", 40.0, 11.0, 2),
              Row(1, "aa", 40.0, 42.0, 1),
              Row(1, "aa", 41.0, 44.0, 1),
              Row(1, "aa", 41.0, 45.0, 1),
              Row(2, "bb", 10.0, 11.0, 2),
              Row(2, "bb", 10.0, 42.0, 1),
              Row(2, "bb", 10.5, 11.0, 2),
              Row(2, "bb", 10.5, 42.0, 1),
              Row(3, "cc", 15.5, 19.5, 3)
            )
          )
        }
      }
    }
  }

  test("SPARK-48065: SPJ: allowKeysSubsetOfPartitionKeys is too strict") {
    val table1 = "tab1e1"
    val table2 = "table2"
    val partition = Array(identity("id"))
    createTable(table1, columns, partition)
    sql(s"INSERT INTO testcat.ns.$table1 VALUES " +
        "(1, 'aa', cast('2020-01-01' as timestamp)), " +
        "(2, 'bb', cast('2020-01-01' as timestamp)), " +
        "(2, 'cc', cast('2020-01-01' as timestamp)), " +
        "(3, 'dd', cast('2020-01-01' as timestamp)), " +
        "(3, 'dd', cast('2020-01-01' as timestamp)), " +
        "(3, 'ee', cast('2020-01-01' as timestamp)), " +
        "(3, 'ee', cast('2020-01-01' as timestamp))")

    createTable(table2, columns, partition)
    sql(s"INSERT INTO testcat.ns.$table2 VALUES " +
        "(4, 'zz', cast('2020-01-01' as timestamp)), " +
        "(4, 'zz', cast('2020-01-01' as timestamp)), " +
        "(3, 'dd', cast('2020-01-01' as timestamp)), " +
        "(3, 'dd', cast('2020-01-01' as timestamp)), " +
        "(3, 'xx', cast('2020-01-01' as timestamp)), " +
        "(3, 'xx', cast('2020-01-01' as timestamp)), " +
        "(2, 'ww', cast('2020-01-01' as timestamp))")

    Seq(true, false).foreach { pushDownValues =>
      // (partially clustered, partition filtering, expected alignment): without filtering both
      // legs pad up to the union of the two sides' keys, filtering narrows it to their
      // intersection.
      Seq((true, false, 8), (true, true, 6), (false, false, 4), (false, true, 2)).foreach {
        case (partiallyClustered, filter, expected) =>
          withSQLConf(
            SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key ->
              partiallyClustered.toString,
            SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> filter.toString,
            SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
            val df = sql(
              s"""
                 |${selectWithMergeJoinHint("t1", "t2")}
                 |t1.id AS id, t1.data AS t1data, t2.data AS t2data
                 |FROM testcat.ns.$table1 t1 JOIN testcat.ns.$table2 t2
                 |ON t1.id = t2.id AND t1.data = t2.data ORDER BY t1.id, t1data, t2data
                 |""".stripMargin)
            val shuffles = collectShuffles(df.queryExecution.executedPlan)
            assert(shuffles.isEmpty, "SPJ should be triggered")

            val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
              .map(_.outputPartitioning.numPartitions)
            assert(groupPartitions === Seq(expected, expected))
            checkAnswer(df, Seq(
              Row(3, "dd", "dd"),
              Row(3, "dd", "dd"),
              Row(3, "dd", "dd"),
              Row(3, "dd", "dd")
            ))
          }
      }
    }
  }

  test("SPARK-44647: SPJ: test join key is subset of cluster key " +
      "with push values and partially-clustered") {
    val table1 = "tab1e1"
    val table2 = "table2"
    val partition = Array(identity("id"), identity("data"))
    createTable(table1, columns, partition)
    sql(s"INSERT INTO testcat.ns.$table1 VALUES " +
        "(1, 'aa', cast('2020-01-01' as timestamp)), " +
        "(2, 'bb', cast('2020-01-01' as timestamp)), " +
        "(2, 'cc', cast('2020-01-01' as timestamp)), " +
        "(3, 'dd', cast('2020-01-01' as timestamp)), " +
        "(3, 'dd', cast('2020-01-01' as timestamp)), " +
        "(3, 'ee', cast('2020-01-01' as timestamp)), " +
        "(3, 'ee', cast('2020-01-01' as timestamp))")

    createTable(table2, columns, partition)
    sql(s"INSERT INTO testcat.ns.$table2 VALUES " +
        "(4, 'zz', cast('2020-01-01' as timestamp)), " +
        "(4, 'zz', cast('2020-01-01' as timestamp)), " +
        "(3, 'yy', cast('2020-01-01' as timestamp)), " +
        "(3, 'yy', cast('2020-01-01' as timestamp)), " +
        "(3, 'xx', cast('2020-01-01' as timestamp)), " +
        "(3, 'xx', cast('2020-01-01' as timestamp)), " +
        "(2, 'ww', cast('2020-01-01' as timestamp))")

    Seq(true, false).foreach { pushDownValues =>
      Seq(true, false).foreach { filter =>
        Seq(true, false).foreach { partiallyClustered =>
          Seq(true, false).foreach { allowKeysSubsetOfPartitionKeys =>
            withSQLConf(
              SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
              SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key ->
                  partiallyClustered.toString,
              SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> filter.toString,
              SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key ->
                  allowKeysSubsetOfPartitionKeys.toString) {
              val df = sql(
                s"""
                  |${selectWithMergeJoinHint("t1", "t2")}
                  |t1.id AS id, t1.data AS t1data, t2.data AS t2data
                  |FROM testcat.ns.$table1 t1 JOIN testcat.ns.$table2 t2
                  |ON t1.id = t2.id ORDER BY t1.id, t1data, t2data
                  |""".stripMargin)
              val shuffles = collectShuffles(df.queryExecution.executedPlan)
              if (allowKeysSubsetOfPartitionKeys) {
                assert(shuffles.isEmpty, "SPJ should be triggered")
              } else {
                assert(shuffles.nonEmpty, "SPJ should not be triggered")
              }

              val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
                .map(_.outputPartitioning.numPartitions)
              (allowKeysSubsetOfPartitionKeys, partiallyClustered, filter) match {
                // SPJ, partially-clustered, with filter
                case (true, true, true) => assert(groupPartitions == Seq(6, 6))

                // SPJ, partially-clustered, no filter
                case (true, true, false) => assert(groupPartitions == Seq(8, 8))

                // SPJ and not partially-clustered, with filter
                case (true, false, true) => assert(groupPartitions == Seq(2, 2))

                // SPJ and not partially-clustered, no filter
                case (true, false, false) => assert(groupPartitions == Seq(4, 4))

                // No SPJ
                case _ => assert(groupPartitions == Seq.empty)
              }

              checkAnswer(df, Seq(
                Row(2, "bb", "ww"),
                Row(2, "cc", "ww"),
                Row(3, "dd", "xx"),
                Row(3, "dd", "xx"),
                Row(3, "dd", "xx"),
                Row(3, "dd", "xx"),
                Row(3, "dd", "yy"),
                Row(3, "dd", "yy"),
                Row(3, "dd", "yy"),
                Row(3, "dd", "yy"),
                Row(3, "ee", "xx"),
                Row(3, "ee", "xx"),
                Row(3, "ee", "xx"),
                Row(3, "ee", "xx"),
                Row(3, "ee", "yy"),
                Row(3, "ee", "yy"),
                Row(3, "ee", "yy"),
                Row(3, "ee", "yy")
              ))
            }
          }
        }
      }
    }
  }

  test("SPARK-59248: join key subset of partition keys, extra partition key pruned from the " +
    "output") {
    // Both tables are partitioned by (id, data). The join is only on `id`, and `data` is not
    // selected, so it is column-pruned out of both scan outputs. The partitioning is kept and
    // projected onto `id`; since `data` has several values per `id` the projection collapses the
    // keys, so grouping them needs allowKeysSubsetOfPartitionKeys. With it SPJ triggers; without it
    // both sides shuffle.
    val table1 = "prune_t1"
    val table2 = "prune_t2"
    val partition = Array(identity("id"), identity("data"))
    createTable(table1, columns, partition)
    sql(s"INSERT INTO testcat.ns.$table1 VALUES " +
        "(1, 'aa', cast('2020-01-01' as timestamp)), " +
        "(2, 'bb', cast('2020-01-01' as timestamp)), " +
        "(2, 'cc', cast('2020-01-01' as timestamp)), " +
        "(3, 'dd', cast('2020-01-01' as timestamp))")

    createTable(table2, columns, partition)
    sql(s"INSERT INTO testcat.ns.$table2 VALUES " +
        "(2, 'bb', cast('2020-01-01' as timestamp)), " +
        "(2, 'cc', cast('2020-01-01' as timestamp)), " +
        "(3, 'ee', cast('2020-01-01' as timestamp)), " +
        "(4, 'ff', cast('2020-01-01' as timestamp))")

    // Selecting only `id` prunes the other partition key `data` (and `ts`) from both scans. The
    // expected result is the within-`id` cross product (id=2 matches 2 x 2 rows, id=3 matches
    // 1 x 1).
    val expected = Seq(Row(2), Row(2), Row(2), Row(2), Row(3))
    val query =
      s"""
         |${selectWithMergeJoinHint("t1", "t2")}
         |t1.id AS id
         |FROM testcat.ns.$table1 t1 JOIN testcat.ns.$table2 t2
         |ON t1.id = t2.id ORDER BY id
         |""".stripMargin

    Seq(true, false).foreach { allowKeysSubsetOfPartitionKeys =>
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key ->
            allowKeysSubsetOfPartitionKeys.toString) {
        val df = sql(query)
        val shuffles = collectShuffles(df.queryExecution.executedPlan)
        val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
        if (allowKeysSubsetOfPartitionKeys) {
          assert(shuffles.isEmpty, "SPJ should be triggered even though `data` is pruned")
          assert(groupPartitions.nonEmpty, "GroupPartitionsExec should coalesce on the join key")
          // The reported partitioning is kept on the scan even though `data` is pruned ...
          val scans = collectScans(df.queryExecution.executedPlan)
          assert(scans.nonEmpty)
          scans.foreach { scan =>
            assert(scan.keyGroupedPartitioning.isDefined,
              "partitioning should be kept despite the pruned key")
            // ... but the physical output partitioning must only reference output columns, so the
            // pruned column reaches no consumer (shuffle spec, ordering, plan equality).
            scan.outputPartitioning match {
              case kp: physical.KeyedPartitioning =>
                assert(kp.expressions.forall(_.references.subsetOf(scan.outputSet)),
                  s"partitioning ${kp.expressions} references a column outside ${scan.output}")
              case other =>
                fail(s"expected KeyedPartitioning but got $other")
            }
          }
        } else {
          assert(shuffles.nonEmpty, "SPJ should not be triggered without the config")
          assert(groupPartitions.isEmpty)
        }
        checkAnswer(df, expected)
      }
    }
  }

  test("SPARK-59248: a pruned leading partition key must not lose join rows") {
    // The table is partitioned by (store_id, dept_id) and the leading key `store_id` is pruned, so
    // the surviving partitioning is on dept_id while the raw partition-key rows still lead with
    // store_id. The other side is unkeyed and is shuffled into the table's layout. Sorting the raw
    // partitions by the projected (dept_id-only) key ordering reordered the partitions inside a
    // store_id group against the advertised dept_id order and silently dropped the rows whose label
    // swapped; the full-width input ordering keeps the two aligned.
    val cols = Array(Column.create("store_id", IntegerType), Column.create("dept_id", IntegerType))
    createTable("prune_lead_t", cols, Array(identity("store_id"), identity("dept_id")))
    sql("INSERT INTO testcat.ns.prune_lead_t VALUES " +
        "(1, 20), (1, 10), (1, 30), (2, 5), (2, 40), (3, 7), (3, 1)")

    withTempView("other") {
      spark.range(1, 41).selectExpr("cast(id as int) as dept_id").createOrReplaceTempView("other")
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
        val df = sql(
          s"""
             |${selectWithMergeJoinHint("t", "o")}
             |t.dept_id AS dept_id
             |FROM testcat.ns.prune_lead_t t JOIN other o ON t.dept_id = o.dept_id
             |ORDER BY dept_id
             |""".stripMargin)
        checkAnswer(df, Seq(1, 5, 7, 10, 20, 30, 40).map(Row(_)))
        // Only the unkeyed side shuffles; assert the plan shape too, so a silent fall-back to
        // shuffling both sides does not pass on rows alone.
        val plan = df.queryExecution.executedPlan
        assert(collectShuffles(plan).size == 1,
          s"only the unkeyed side of the join should shuffle:\n$plan")
      }
    }
  }

  test("SPARK-59248: a pruned leading partition key of another type must not fail the scan") {
    // Partitioned by (data, id) with the String `data` leading. The join is on `id` and `data` is
    // pruned, so the projected partitioning is on the Integer `id` while the raw partition-key rows
    // still lead with the String `data`. Sorting those rows with the projected (Integer-only) key
    // ordering used to cast the leading String to an Integer and throw ClassCastException; the
    // full-width input ordering reads each column at its own type.
    val cols = Array(Column.create("data", StringType), Column.create("id", IntegerType))
    val partition = Array(identity("data"), identity("id"))
    createTable("prune_cce_t1", cols, partition)
    sql("INSERT INTO testcat.ns.prune_cce_t1 VALUES ('a', 1), ('b', 2), ('c', 3)")
    createTable("prune_cce_t2", cols, partition)
    sql("INSERT INTO testcat.ns.prune_cce_t2 VALUES ('a', 1), ('b', 2)")

    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val df = sql(
        s"""
           |${selectWithMergeJoinHint("t1", "t2")}
           |t1.id AS id
           |FROM testcat.ns.prune_cce_t1 t1 JOIN testcat.ns.prune_cce_t2 t2
           |ON t1.id = t2.id ORDER BY id
           |""".stripMargin)
      // Each id is unique per table, so the projection collapses nothing and SPJ applies with no
      // exchange; assert the plan shape, not just the rows, so a regression to shuffle is caught.
      assert(collectShuffles(df.queryExecution.executedPlan).isEmpty,
        "SPJ should be triggered for the pruned leading key of another type")
      checkAnswer(df, Seq(Row(1), Row(2)))
    }
  }

  test("SPARK-59248: a pruned key that collapses nothing keeps SPJ without the config") {
    // Partitioned by (dept_id, store_id) with one store_id per dept_id, so pruning store_id leaves
    // the projected dept_id keys unique. No grouping is needed, so
    // allowKeysSubsetOfPartitionKeys is not required and SPJ applies with the config off.
    val cols = Array(Column.create("dept_id", IntegerType), Column.create("store_id", IntegerType))
    val partition = Array(identity("dept_id"), identity("store_id"))
    createTable("prune_nocollapse_t1", cols, partition)
    sql("INSERT INTO testcat.ns.prune_nocollapse_t1 VALUES (10, 100), (20, 200), (30, 300)")
    createTable("prune_nocollapse_t2", cols, partition)
    sql("INSERT INTO testcat.ns.prune_nocollapse_t2 VALUES (10, 100), (20, 200)")

    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "false") {
      val df = sql(
        s"""
           |${selectWithMergeJoinHint("t1", "t2")}
           |t1.dept_id AS dept_id
           |FROM testcat.ns.prune_nocollapse_t1 t1 JOIN testcat.ns.prune_nocollapse_t2 t2
           |ON t1.dept_id = t2.dept_id ORDER BY dept_id
           |""".stripMargin)
      assert(collectShuffles(df.queryExecution.executedPlan).isEmpty,
        "a non-collapsing pruned key should keep SPJ without the config")
      checkAnswer(df, Seq(Row(10), Row(20)))
    }
  }

  test("SPARK-59248: scan reports no partitioning when all partition keys are pruned") {
    // The table is partitioned by (id, data), but the query selects only `ts`, so both partition
    // keys are column-pruned out of the scan output. Even with allowKeysSubsetOfPartitionKeys on,
    // no partition key survives in the output, so the scan must not keep a dangling
    // KeyedPartitioning and reports no (unknown) partitioning.
    val table1 = "prune_all_keys"
    createTable(table1, columns, Array(identity("id"), identity("data")))
    sql(s"INSERT INTO testcat.ns.$table1 VALUES " +
        "(1, 'aa', cast('2020-01-01' as timestamp)), " +
        "(2, 'bb', cast('2020-01-02' as timestamp))")

    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val df = sql(s"SELECT ts FROM testcat.ns.$table1")
      checkAnswer(df, Seq(
        Row(Timestamp.valueOf("2020-01-01 00:00:00")),
        Row(Timestamp.valueOf("2020-01-02 00:00:00"))))
      val scans = collectScans(df.queryExecution.executedPlan)
      assert(scans.length == 1)
      scans.foreach { scan =>
        assert(scan.keyGroupedPartitioning.isEmpty,
          s"no partition key survives in the output, got ${scan.keyGroupedPartitioning}")
        scan.outputPartitioning match {
          case _: physical.UnknownPartitioning => // expected: nothing left to partition by
          case other => fail(s"expected UnknownPartitioning but got $other")
        }
      }
    }
  }

  test("SPARK-59248: self-join with a pruned partition key keeps plans canonicalizable") {
    // Same-table join where the extra partition key `data` is pruned from both scan instances. This
    // exercises canonicalization/plan-equality over scans whose reported partitioning carries a key
    // that is not in the scan output; results must stay correct and planning must not fail.
    val table1 = "prune_self"
    val partition = Array(identity("id"), identity("data"))
    createTable(table1, columns, partition)
    sql(s"INSERT INTO testcat.ns.$table1 VALUES " +
        "(1, 'aa', cast('2020-01-01' as timestamp)), " +
        "(2, 'bb', cast('2020-01-01' as timestamp)), " +
        "(2, 'cc', cast('2020-01-01' as timestamp)), " +
        "(3, 'dd', cast('2020-01-01' as timestamp))")

    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val df = sql(
        s"""
           |${selectWithMergeJoinHint("a", "b")}
           |a.id AS id
           |FROM testcat.ns.$table1 a JOIN testcat.ns.$table1 b
           |ON a.id = b.id ORDER BY id
           |""".stripMargin)
      assert(collectShuffles(df.queryExecution.executedPlan).isEmpty, "SPJ should be triggered")
      // id=1 yields 1 row, id=2 yields 2 x 2 = 4 rows, id=3 yields 1 row.
      checkAnswer(df, Seq(Row(1), Row(2), Row(2), Row(2), Row(2), Row(3)))

      // Both scan instances must survive (no incorrect dedup) and each must report a partitioning
      // that only references its own output, even though `data` is pruned: this is what keeps the
      // dangling key from reaching any consumer (shuffle spec, ordering, canonicalized comparison).
      val scans = collectScans(df.queryExecution.executedPlan)
      assert(scans.length == 2, s"expected the two self-join scans, got:\n" +
        s"${df.queryExecution.executedPlan}")
      scans.foreach { scan =>
        assert(scan.keyGroupedPartitioning.isDefined,
          "partitioning should be kept despite the pruned key")
        scan.outputPartitioning match {
          case kp: physical.KeyedPartitioning =>
            assert(kp.expressions.forall(_.references.subsetOf(scan.outputSet)),
              s"partitioning ${kp.expressions} references a column outside ${scan.output}")
          case other =>
            fail(s"expected KeyedPartitioning but got $other")
        }
        // Canonicalization must be stable and must not throw with a dangling key present.
        assert(scan.canonicalized.sameResult(scan.canonicalized))
      }
    }
  }

  test("SPARK-59248: a pruned partition key must not defeat plan reuse") {
    val table1 = "prune_reuse"
    val partition = Array(identity("id"), identity("data"))
    createTable(table1, columns, partition)
    sql(s"INSERT INTO testcat.ns.$table1 VALUES " +
        "(1, 'aa', cast('2020-01-01' as timestamp)), " +
        "(2, 'bb', cast('2020-01-02' as timestamp)), " +
        "(3, 'dd', cast('2020-01-03' as timestamp))")

    // Self-join on the non-partition column `ts`; the other partition key `data` is pruned from
    // both scan instances. The two legs are identical subtrees, so Spark reuses one leg's exchange
    // for the other. With allowKeysSubsetOfPartitionKeys the scan keeps its reported partitioning,
    // which then references the pruned `data`; that dangling key must not leak into canonicalized
    // plan comparison and break the reuse.
    val query =
      s"""
         |SELECT a.id AS id1, b.id AS id2
         |FROM testcat.ns.$table1 a JOIN testcat.ns.$table1 b
         |ON a.ts = b.ts ORDER BY id1, id2
         |""".stripMargin

    Seq(true, false).foreach { allowKeysSubsetOfPartitionKeys =>
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key ->
            allowKeysSubsetOfPartitionKeys.toString) {
        val df = sql(query)
        checkAnswer(df, Seq(Row(1, 1), Row(2, 2), Row(3, 3)))
        val plan = df.queryExecution.executedPlan
        val reused = collect(plan) { case r: ReusedExchangeExec => r }
        val scans = collectScans(plan)
        assert(scans.length == 1,
          s"the two identical legs should reuse a single scan " +
            s"(allowKeysSubsetOfPartitionKeys=$allowKeysSubsetOfPartitionKeys):\n$plan")
        assert(reused.length == 1,
          s"expected one reused exchange " +
            s"(allowKeysSubsetOfPartitionKeys=$allowKeysSubsetOfPartitionKeys):\n$plan")
      }
    }
  }

  test("SPARK-59899: a scan's reported ordering keeps only partition key sort orders past a " +
      "pruned column") {
    // The source reports its ordering over the full table, so a sort order on a column pruned out
    // of the scan output reaches the scan, as a pruned partition key does. Ordering is
    // prefix-based, so the scan keeps the leading run of sort orders over its output: `t1` drops
    // its last order, `t2` a middle one along with every order after it. Each split holds a single
    // key, so a sort order on the partition key still holds past that run: `t3` keeps `id`.
    val table1 = "prune_order_t1"
    val table2 = "prune_order_t2"
    val table3 = "prune_order_t3"
    def asc(col: String): SortOrder =
      sort(FieldReference(col), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST)
    createTable(table1, columns, Array(identity("id")), Array(asc("id"), asc("data"), asc("ts")))
    createTable(table2, columns, Array(identity("id")), Array(asc("id"), asc("ts"), asc("data")))
    createTable(table3, columns, Array(identity("id")), Array(asc("ts"), asc("id")))
    Seq(table1, table2, table3).foreach { table =>
      // Key 1 is stored in two splits, so grouping the scan by key merges them.
      sql(s"INSERT INTO testcat.ns.$table VALUES " +
        "(1, 'bb', cast('2020-01-01' as timestamp)), " +
        "(1, 'aa', cast('2020-01-02' as timestamp)), " +
        "(2, 'cc', cast('2020-01-03' as timestamp))")
    }

    // The positions, in the reported ordering, of the sort orders each scan keeps.
    Seq(table1 -> Seq(0, 1), table2 -> Seq(0), table3 -> Seq(1)).foreach { case (table, kept) =>
      val scan = collectScans(sql(s"SELECT id, data FROM testcat.ns.$table")
        .queryExecution.executedPlan).head
      val reported = scan.ordering.get
      assert(reported.exists(!_.references.subsetOf(scan.outputSet)),
        s"test setup: the ordering of $table is on `ts`, which is pruned out of the scan")
      assert(scan.outputOrdering === kept.map(reported))

      // Without the merge, coalescing the two splits of key 1 keeps only the sort order on the
      // partition key, which is constant within each group.
      assert(GroupPartitionsExec(scan).outputOrdering ===
        reported.filter(_.child.semanticEquals(scan.output.head)))

      // A k-way merge binds the scan's ordering against the scan output. A row-based scan like this
      // one always gets a `ProjectExec`, which truncates the ordering, but a columnar scan may get
      // nothing between it and the merge that does. So the merge is built right over the scan here.
      val merged =
        GroupPartitionsExec(scan, sortedMergeOrdering = Some(scan.outputOrdering)).execute()
      assert(merged.isInstanceOf[SortedMergeCoalescedRDD[_]])
      val rows = merged.map(r => (r.getInt(0), r.getString(1))).collect().toSeq
      val expected = Seq((1, "aa"), (1, "bb"), (2, "cc"))
      // Only `t1` orders the two splits of key 1 past the key, by `data`.
      assert((if (table == table1) rows else rows.sorted) === expected)
    }

    // A row-based scan's `ProjectExec` passes the kept `(id)` through, so a sort-merge join on the
    // partition key needs no sort on either side.
    val df = sql(s"SELECT a.id, a.data, b.data FROM testcat.ns.$table3 a " +
      s"JOIN testcat.ns.$table3 b ON a.id = b.id")
    val smjs = collect(df.queryExecution.executedPlan) { case s: SortMergeJoinExec => s }
    assert(smjs.size == 1)
    assert(smjs.head.children.flatMap(collect(_) { case s: SortExec => s }).isEmpty)
    checkAnswer(df, Seq(Row(1, "aa", "aa"), Row(1, "aa", "bb"), Row(1, "bb", "aa"),
      Row(1, "bb", "bb"), Row(2, "cc", "cc")))
  }

  private val customReportingCatalogName = "custom_reporting_cat"
  private val customReportingTableName = s"$customReportingCatalogName.ns.$table"
  private def plusOneKey(column: String): Expression =
    new GeneralScalarExpression("+", Array[Expression](FieldReference(column), literal(1)))
  private def nestedKey(column: String): Expression =
    ApplyTransform("f", Seq(ApplyTransform("g", Seq(FieldReference(column)))))
  private def ignoredReportWarning(report: String, kind: String, columns: String): String =
    s"Spark ignores the $report reported by $customReportingTableName " +
      s"(scan ${classOf[CustomReportingScan].getName}) because the $kind columns " +
      s"cannot be resolved: $columns."

  private def withCustomReportingTable(f: CustomReportingCatalog => Unit): Unit = {
    withSQLConf(
        s"spark.sql.catalog.$customReportingCatalogName" -> classOf[CustomReportingCatalog].getName,
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val reportingCatalog = spark.sessionState.catalogManager.catalog(customReportingCatalogName)
        .asInstanceOf[CustomReportingCatalog]
      try {
        val reportingColumns = Array(
          Column.create("id", IntegerType),
          Column.create("data", StringType),
          Column.create("s", new StructType().add("x", IntegerType)))
        createTable(table, reportingColumns, Array(identity("id")), catalog = reportingCatalog)
        sql(s"INSERT INTO $customReportingTableName VALUES " +
            "(1, 'aa', named_struct('x', 10)), (2, 'bb', named_struct('x', 20))")
        createTable(table, columns, Array(identity("id")))
        sql(s"INSERT INTO testcat.ns.$table VALUES " +
            "(1, 'cc', cast('2020-01-03' as timestamp)), " +
            "(2, 'dd', cast('2020-01-04' as timestamp))")
        f(reportingCatalog)
      } finally {
        reportingCatalog.reportedKeys = Seq.empty
        reportingCatalog.reportedOrdering = Seq.empty
        reportingCatalog.clearTables()
      }
    }
  }

  private def customReportingJoinDf(): DataFrame = sql(
    s"""SELECT t1.data, t2.data FROM $customReportingTableName t1
       |JOIN testcat.ns.$table t2 ON t1.id = t2.id
       |""".stripMargin)

  private def customReportingJoin(): (SparkPlan, BatchScanExec, Seq[String]) = {
    val df = customReportingJoinDf()
    val logAppender = new LogAppender("custom reported partitioning or ordering")
    withLogAppender(logAppender, level = Some(Level.WARN)) {
      checkAnswer(df, Seq(Row("aa", "cc"), Row("bb", "dd")))
    }
    val warnings = logAppender.loggingEvents.map(_.getMessage.getFormattedMessage)
      .filter(_.contains("columns cannot be resolved")).toSeq
    val plan = df.queryExecution.executedPlan
    val reportingScans = collectScans(plan).filter(_.scan.isInstanceOf[CustomReportingScan])
    assert(reportingScans.length == 1)
    (plan, reportingScans.head, warnings)
  }

  /** The output ordering of `scan`, as the names its sort orders reference and their direction. */
  private def orderingNames(scan: BatchScanExec)
      : Seq[(Seq[String], org.apache.spark.sql.catalyst.expressions.SortDirection)] =
    scan.outputOrdering.map(o => (o.child.references.map(_.name).toSeq, o.direction))

  private def sortsAbove(plan: SparkPlan, scan: BatchScanExec): Seq[SortExec] =
    collect(plan) { case s: SortExec if s.exists(_ eq scan) => s }

  test("SPARK-59721: a reported partitioning with an unresolvable key is ignored") {
    // CustomReportingCatalog is not a FunctionCatalog, so a `bucket` key would be dropped even with
    // a resolvable column. The warning assertion shows the unresolvable column is what drops it.
    val cases = Seq[(Seq[Expression], Option[String])](
      (Seq(identity("id")), None),
      (Seq(identity("ID")), None),
      (Seq(bucket(4, "missing")), Some("missing")),
      (Seq(nestedKey("missing")), Some("missing")),
      (Seq(identity("id"), identity("missing")), Some("missing")),
      (Seq(identity("missing"), bucket(4, "missing")), Some("missing")),
      (Seq(identity("missing"), bucket(4, "absent"), identity("missing")),
        Some("missing, absent")),
      (Seq(plusOneKey("id"), identity("missing")), Some("missing")),
      (Seq(plusOneKey("missing")), Some("missing")),
      (Seq(identity("s.missing")), Some("s.missing (FIELD_NOT_FOUND)")),
      (Seq(ChildrenOverridingTransform("identity", Seq(FieldReference("missing")), Seq.empty)),
        Some("missing")),
      (Seq(ChildrenOverridingTransform("identity", Seq(FieldReference("id")),
        Seq(FieldReference("missing")))), None))
    withCustomReportingTable { reportingCatalog =>
      cases.foreach { case (keys, unresolvedColumns) =>
        reportingCatalog.reportedKeys = keys
        val (plan, reportingScan, warnings) = customReportingJoin()
        val keysString = keys.map(_.describe()).mkString(", ")
        unresolvedColumns match {
          case Some(columnsString) =>
            assert(warnings.toSet ==
              Set(ignoredReportWarning("KeyGroupedPartitioning", "partition key", columnsString)),
              keysString)
            assert(reportingScan.keyGroupedPartitioning.isEmpty, keysString)
            assert(collectShuffles(plan).nonEmpty, keysString)
          case None =>
            assert(warnings.isEmpty, warnings)
            assert(reportingScan.keyGroupedPartitioning.isDefined, keysString)
            assert(collectShuffles(plan).isEmpty, keysString)
        }
      }
    }
  }

  test("SPARK-59721: a reported ordering with an unresolvable column is ignored") {
    withCustomReportingTable { reportingCatalog =>
      withSQLConf(SQLConf.V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED.key -> "true") {
        reportingCatalog.reportedKeys = Seq(identity("id"))
        Seq[(SortOrder, String)](
          (sort(FieldReference("id"), SortDirection.ASCENDING), "id"),
          (sort(FieldReference("ID"), SortDirection.ASCENDING), "ID"),
          // `index` is a metadata column of InMemoryBaseTable.
          (sort(FieldReference("index"), SortDirection.ASCENDING), "index"),
          (ChildrenOverridingSortOrder(FieldReference("id"), Seq(FieldReference("missing"))), "id")
        ).foreach { case (order, column) =>
          reportingCatalog.reportedOrdering = Seq(order)
          val (_, keptScan, keptWarnings) = customReportingJoin()
          assert(keptWarnings.isEmpty, keptWarnings)
          assert(keptScan.ordering.map(_.map(_.child.references.map(_.name).toSeq)) ==
            Some(Seq(Seq(column))), order.describe())
        }

        Seq[(Seq[SortOrder], String)](
          (Seq(sort(FieldReference("missing"), SortDirection.ASCENDING)), "missing"),
          (Seq(ChildrenOverridingSortOrder(FieldReference("missing"), Seq.empty)), "missing"),
          (Seq(sort(FieldReference(Seq.empty[String]), SortDirection.ASCENDING)), "<empty>"),
          (Seq(
            sort(FieldReference("id"), SortDirection.ASCENDING),
            sort(FieldReference("missing"), SortDirection.ASCENDING)), "missing")
        ).foreach { case (ordering, columnsString) =>
          reportingCatalog.reportedOrdering = ordering
          val (_, reportingScan, warnings) = customReportingJoin()
          assert(warnings.toSet ==
            Set(ignoredReportWarning("ordering", "ordering", columnsString)), columnsString)
          assert(reportingScan.ordering.isEmpty)
          assert(reportingScan.keyGroupedPartitioning.isDefined)
          val derivedOrdering = reportingScan.outputOrdering.map { o =>
            (o.child.references.map(_.name).toSeq, o.direction)
          }
          assert(derivedOrdering == Seq((Seq("id"), Ascending)))
        }
      }
    }
  }

  test("SPARK-59981: a reported ordering that keeps no sort order falls back to the keys") {
    withCustomReportingTable { reportingCatalog =>
      reportingCatalog.reportedKeys = Seq(identity("id"))
      // An empty report, one on `s`, which the join's projection prunes from the scan output, and
      // one that starts with `s` and goes on with `data`, which is not a partition key.
      val sOrder = sort(FieldReference("s"), SortDirection.ASCENDING)
      val dataOrder = sort(FieldReference("data"), SortDirection.ASCENDING)
      Seq(Seq.empty, Seq(sOrder), Seq(sOrder, dataOrder)).foreach { ordering =>
        reportingCatalog.reportedOrdering = ordering
        Seq(true, false).foreach { keyOrdering =>
          withSQLConf(
              SQLConf.V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED.key -> keyOrdering.toString) {
            val (plan, reportingScan, warnings) = customReportingJoin()
            assert(warnings.isEmpty, warnings)
            // The report must reach the scan as it is, or this test would miss the fixed case.
            assert(reportingScan.ordering.map(_.length) == Some(ordering.length))
            if (keyOrdering) {
              assert(orderingNames(reportingScan) == Seq((Seq("id"), Ascending)), ordering)
              assert(sortsAbove(plan, reportingScan).isEmpty,
                "the join should read the derived ordering")
            } else {
              assert(orderingNames(reportingScan).isEmpty, ordering)
              assert(sortsAbove(plan, reportingScan).length == 1, ordering)
            }
          }
        }
      }

      // With two splits under the key 1, a `GroupPartitionsExec` coalesces them. The ordering
      // derived from an empty report survives that through `preserveKeyOrderingOnCoalesce`.
      reportingCatalog.reportedOrdering = Seq.empty
      sql(s"INSERT INTO $customReportingTableName VALUES (1, 'ab', named_struct('x', 11))")
      withSQLConf(
          SQLConf.V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PRESERVE_KEY_ORDERING_ON_COALESCE_ENABLED.key -> "true") {
        val df = customReportingJoinDf()
        checkAnswer(df, Seq(Row("aa", "cc"), Row("ab", "cc"), Row("bb", "dd")))
        val plan = df.queryExecution.executedPlan
        val coalescing = collectAllGroupPartitions(plan)
          .filter(_.groupedPartitions.exists(_._2.size > 1))
        assert(coalescing.length == 1, "test setup: the two splits of the key 1 coalesce")
        assert(coalescing.head.outputOrdering.map(_.child.references.map(_.name).toSeq) ==
          Seq(Seq("id")))
        assert(collect(plan) { case s: SortExec => s }.isEmpty)
      }
    }
  }

  test("SPARK-59981: a reported ordering that keeps a sort order is not replaced by the keys") {
    withCustomReportingTable { reportingCatalog =>
      reportingCatalog.reportedKeys = Seq(identity("id"))
      val sOrder = sort(FieldReference("s"), SortDirection.ASCENDING)
      val dataOrder = sort(FieldReference("data"), SortDirection.ASCENDING)
      val idOrder = sort(FieldReference("id"), SortDirection.ASCENDING)
      val idDescOrder = sort(FieldReference("id"), SortDirection.DESCENDING)
      withSQLConf(SQLConf.V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED.key -> "true") {
        // `data` stays in the scan output, so it is kept and nothing is derived. After the pruned
        // `s`, the sort order on the partition key `id` is kept as reported, with its direction.
        Seq(
          (Seq(dataOrder), Seq((Seq("data"), Ascending)), 1),
          (Seq(sOrder, idOrder), Seq((Seq("id"), Ascending)), 0),
          (Seq(sOrder, idDescOrder), Seq((Seq("id"), Descending)), 1)
        ).foreach { case (ordering, expectedOrdering, expectedSorts) =>
          reportingCatalog.reportedOrdering = ordering
          val (plan, reportingScan, warnings) = customReportingJoin()
          assert(warnings.isEmpty, warnings)
          assert(orderingNames(reportingScan) == expectedOrdering, ordering)
          assert(sortsAbove(plan, reportingScan).length == expectedSorts, ordering)
        }
      }
    }
  }

  test("SPARK-59721: a reported partition key that cannot be converted still fails") {
    val cases = Seq(
      (plusOneKey("id"), "id + 1"),
      (nestedKey("id"), "g(id)"))
    withCustomReportingTable { reportingCatalog =>
      cases.foreach { case (key, expr) =>
        reportingCatalog.reportedKeys = Seq(key)
        checkError(
          exception = intercept[AnalysisException] {
            customReportingJoinDf().collect()
          },
          condition = "_LEGACY_ERROR_TEMP_3054",
          parameters = Map("expr" -> expr))
      }
    }
  }

  test("SPARK-59948: a scan's reported ordering on a nested field") {
    val nestedItems = "nested_items"
    createTable(nestedItems, Array(Column.create("id", LongType),
      Column.create("s", new StructType().add("x", LongType))), Array.empty,
      ordering = Array(sort(column("s.x"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST)))
    sql(s"INSERT INTO testcat.ns.$nestedItems VALUES " +
      "(1, named_struct('x', 1L)), (2, named_struct('x', 2L))")

    val df = sql(s"SELECT * FROM testcat.ns.$nestedItems SORT BY s.x")
    assert(collect(df.queryExecution.executedPlan) { case s: SortExec => s }.isEmpty)
    checkAnswer(df, Seq(Row(1L, Row(1L)), Row(2L, Row(2L))))
  }

  test("SPARK-47094: SPJ: Support compatible buckets") {
    val table1 = "tab1e1"
    val table2 = "table2"

    Seq(
      ((2, 4), (4, 2)),
      ((4, 2), (2, 4)),
      ((2, 2), (4, 6)),
      ((6, 2), (2, 2))).foreach {
      case ((table1buckets1, table1buckets2), (table2buckets1, table2buckets2)) =>
        catalog.clearTables()

        val partition1 = Array(bucket(table1buckets1, "store_id"),
          bucket(table1buckets2, "dept_id"))
        val partition2 = Array(bucket(table2buckets1, "store_id"),
          bucket(table2buckets2, "dept_id"))

        Seq((table1, partition1), (table2, partition2)).foreach { case (tab, part) =>
          createTable(tab, columns2, part)
          val insertStr = s"INSERT INTO testcat.ns.$tab VALUES " +
            "(0, 0, 'aa'), " +
            "(0, 0, 'ab'), " + // duplicate partition key
            "(0, 1, 'ac'), " +
            "(0, 2, 'ad'), " +
            "(0, 3, 'ae'), " +
            "(0, 4, 'af'), " +
            "(0, 5, 'ag'), " +
            "(1, 0, 'ah'), " +
            "(1, 0, 'ai'), " + // duplicate partition key
            "(1, 1, 'aj'), " +
            "(1, 2, 'ak'), " +
            "(1, 3, 'al'), " +
            "(1, 4, 'am'), " +
            "(1, 5, 'an'), " +
            "(2, 0, 'ao'), " +
            "(2, 0, 'ap'), " + // duplicate partition key
            "(2, 1, 'aq'), " +
            "(2, 2, 'ar'), " +
            "(2, 3, 'as'), " +
            "(2, 4, 'at'), " +
            "(2, 5, 'au'), " +
            "(3, 0, 'av'), " +
            "(3, 0, 'aw'), " + // duplicate partition key
            "(3, 1, 'ax'), " +
            "(3, 2, 'ay'), " +
            "(3, 3, 'az'), " +
            "(3, 4, 'ba'), " +
            "(3, 5, 'bb'), " +
            "(4, 0, 'bc'), " +
            "(4, 0, 'bd'), " + // duplicate partition key
            "(4, 1, 'be'), " +
            "(4, 2, 'bf'), " +
            "(4, 3, 'bg'), " +
            "(4, 4, 'bh'), " +
            "(4, 5, 'bi'), " +
            "(5, 0, 'bj'), " +
            "(5, 0, 'bk'), " + // duplicate partition key
            "(5, 1, 'bl'), " +
            "(5, 2, 'bm'), " +
            "(5, 3, 'bn'), " +
            "(5, 4, 'bo'), " +
            "(5, 5, 'bp')"

            // additional unmatched partitions to test push down
            val finalStr = if (tab == table1) {
              insertStr ++ ", (8, 0, 'xa'), (8, 8, 'xx')"
            } else {
              insertStr ++ ", (9, 0, 'ya'), (9, 9, 'yy')"
            }

            sql(finalStr)
        }

        Seq(true, false).foreach { allowKeysSubsetOfPartitionKeys =>
          withSQLConf(
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
            SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key ->
              allowKeysSubsetOfPartitionKeys.toString,
            SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
            val df = sql(
              s"""
                 |${selectWithMergeJoinHint("t1", "t2")}
                 |t1.store_id, t1.dept_id, t1.data, t2.data
                 |FROM testcat.ns.$table1 t1 JOIN testcat.ns.$table2 t2
                 |ON t1.store_id = t2.store_id AND t1.dept_id = t2.dept_id
                 |ORDER BY t1.store_id, t1.dept_id, t1.data, t2.data
                 |""".stripMargin)

            val shuffles = collectShuffles(df.queryExecution.executedPlan)
            assert(shuffles.isEmpty, "SPJ should be triggered")

            val partions = collectGroupPartitions(df.queryExecution.executedPlan)
              .map(_.outputPartitioning.numPartitions)
            val expectedBuckets = Math.min(table1buckets1, table2buckets1) *
              Math.min(table1buckets2, table2buckets2)
            assert(partions == Seq(expectedBuckets, expectedBuckets))

            checkAnswer(df, Seq(
              Row(0, 0, "aa", "aa"),
              Row(0, 0, "aa", "ab"),
              Row(0, 0, "ab", "aa"),
              Row(0, 0, "ab", "ab"),
              Row(0, 1, "ac", "ac"),
              Row(0, 2, "ad", "ad"),
              Row(0, 3, "ae", "ae"),
              Row(0, 4, "af", "af"),
              Row(0, 5, "ag", "ag"),
              Row(1, 0, "ah", "ah"),
              Row(1, 0, "ah", "ai"),
              Row(1, 0, "ai", "ah"),
              Row(1, 0, "ai", "ai"),
              Row(1, 1, "aj", "aj"),
              Row(1, 2, "ak", "ak"),
              Row(1, 3, "al", "al"),
              Row(1, 4, "am", "am"),
              Row(1, 5, "an", "an"),
              Row(2, 0, "ao", "ao"),
              Row(2, 0, "ao", "ap"),
              Row(2, 0, "ap", "ao"),
              Row(2, 0, "ap", "ap"),
              Row(2, 1, "aq", "aq"),
              Row(2, 2, "ar", "ar"),
              Row(2, 3, "as", "as"),
              Row(2, 4, "at", "at"),
              Row(2, 5, "au", "au"),
              Row(3, 0, "av", "av"),
              Row(3, 0, "av", "aw"),
              Row(3, 0, "aw", "av"),
              Row(3, 0, "aw", "aw"),
              Row(3, 1, "ax", "ax"),
              Row(3, 2, "ay", "ay"),
              Row(3, 3, "az", "az"),
              Row(3, 4, "ba", "ba"),
              Row(3, 5, "bb", "bb"),
              Row(4, 0, "bc", "bc"),
              Row(4, 0, "bc", "bd"),
              Row(4, 0, "bd", "bc"),
              Row(4, 0, "bd", "bd"),
              Row(4, 1, "be", "be"),
              Row(4, 2, "bf", "bf"),
              Row(4, 3, "bg", "bg"),
              Row(4, 4, "bh", "bh"),
              Row(4, 5, "bi", "bi"),
              Row(5, 0, "bj", "bj"),
              Row(5, 0, "bj", "bk"),
              Row(5, 0, "bk", "bj"),
              Row(5, 0, "bk", "bk"),
              Row(5, 1, "bl", "bl"),
              Row(5, 2, "bm", "bm"),
              Row(5, 3, "bn", "bn"),
              Row(5, 4, "bo", "bo"),
              Row(5, 5, "bp", "bp")
            ))
          }
        }
    }
  }

  test("SPARK-47094: SPJ:Support compatible buckets with common divisor") {
    val table1 = "tab1e1"
    val table2 = "table2"

    Seq(
      ((6, 4), (4, 6)),
      ((6, 6), (4, 4)),
      ((4, 4), (6, 6)),
      ((4, 6), (6, 4))).foreach {
      case ((table1buckets1, table1buckets2), (table2buckets1, table2buckets2)) =>
        catalog.clearTables()

        val partition1 = Array(bucket(table1buckets1, "store_id"),
          bucket(table1buckets2, "dept_id"))
        val partition2 = Array(bucket(table2buckets1, "store_id"),
          bucket(table2buckets2, "dept_id"))

        Seq((table1, partition1), (table2, partition2)).foreach { case (tab, part) =>
          createTable(tab, columns2, part)
          val insertStr = s"INSERT INTO testcat.ns.$tab VALUES " +
            "(0, 0, 'aa'), " +
            "(0, 0, 'ab'), " + // duplicate partition key
            "(0, 1, 'ac'), " +
            "(0, 2, 'ad'), " +
            "(0, 3, 'ae'), " +
            "(0, 4, 'af'), " +
            "(0, 5, 'ag'), " +
            "(1, 0, 'ah'), " +
            "(1, 0, 'ai'), " + // duplicate partition key
            "(1, 1, 'aj'), " +
            "(1, 2, 'ak'), " +
            "(1, 3, 'al'), " +
            "(1, 4, 'am'), " +
            "(1, 5, 'an'), " +
            "(2, 0, 'ao'), " +
            "(2, 0, 'ap'), " + // duplicate partition key
            "(2, 1, 'aq'), " +
            "(2, 2, 'ar'), " +
            "(2, 3, 'as'), " +
            "(2, 4, 'at'), " +
            "(2, 5, 'au'), " +
            "(3, 0, 'av'), " +
            "(3, 0, 'aw'), " + // duplicate partition key
            "(3, 1, 'ax'), " +
            "(3, 2, 'ay'), " +
            "(3, 3, 'az'), " +
            "(3, 4, 'ba'), " +
            "(3, 5, 'bb'), " +
            "(4, 0, 'bc'), " +
            "(4, 0, 'bd'), " + // duplicate partition key
            "(4, 1, 'be'), " +
            "(4, 2, 'bf'), " +
            "(4, 3, 'bg'), " +
            "(4, 4, 'bh'), " +
            "(4, 5, 'bi'), " +
            "(5, 0, 'bj'), " +
            "(5, 0, 'bk'), " + // duplicate partition key
            "(5, 1, 'bl'), " +
            "(5, 2, 'bm'), " +
            "(5, 3, 'bn'), " +
            "(5, 4, 'bo'), " +
            "(5, 5, 'bp')"

            // additional unmatched partitions to test push down
            val finalStr = if (tab == table1) {
              insertStr ++ ", (8, 0, 'xa'), (8, 8, 'xx')"
            } else {
              insertStr ++ ", (9, 0, 'ya'), (9, 9, 'yy')"
            }

            sql(finalStr)
        }

        Seq(true, false).foreach { allowKeysSubsetOfPartitionKeys =>
          withSQLConf(
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
            SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key ->
              allowKeysSubsetOfPartitionKeys.toString,
            SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
            val df = sql(
              s"""
                 |${selectWithMergeJoinHint("t1", "t2")}
                 |t1.store_id, t1.dept_id, t1.data, t2.data
                 |FROM testcat.ns.$table1 t1 JOIN testcat.ns.$table2 t2
                 |ON t1.store_id = t2.store_id AND t1.dept_id = t2.dept_id
                 |ORDER BY t1.store_id, t1.dept_id, t1.data, t2.data
                 |""".stripMargin)

            val shuffles = collectShuffles(df.queryExecution.executedPlan)
            assert(shuffles.isEmpty, "SPJ should be triggered")

            val partitions = collectGroupPartitions(df.queryExecution.executedPlan)
              .map(_.outputPartitioning.numPartitions)
            def gcd(a: Int, b: Int): Int = BigInt(a).gcd(BigInt(b)).toInt
            val expectedPartitions = gcd(table1buckets1, table2buckets1) *
              gcd(table1buckets2, table2buckets2)
            assert(partitions == Seq(expectedPartitions, expectedPartitions))

            checkAnswer(df, Seq(
              Row(0, 0, "aa", "aa"),
              Row(0, 0, "aa", "ab"),
              Row(0, 0, "ab", "aa"),
              Row(0, 0, "ab", "ab"),
              Row(0, 1, "ac", "ac"),
              Row(0, 2, "ad", "ad"),
              Row(0, 3, "ae", "ae"),
              Row(0, 4, "af", "af"),
              Row(0, 5, "ag", "ag"),
              Row(1, 0, "ah", "ah"),
              Row(1, 0, "ah", "ai"),
              Row(1, 0, "ai", "ah"),
              Row(1, 0, "ai", "ai"),
              Row(1, 1, "aj", "aj"),
              Row(1, 2, "ak", "ak"),
              Row(1, 3, "al", "al"),
              Row(1, 4, "am", "am"),
              Row(1, 5, "an", "an"),
              Row(2, 0, "ao", "ao"),
              Row(2, 0, "ao", "ap"),
              Row(2, 0, "ap", "ao"),
              Row(2, 0, "ap", "ap"),
              Row(2, 1, "aq", "aq"),
              Row(2, 2, "ar", "ar"),
              Row(2, 3, "as", "as"),
              Row(2, 4, "at", "at"),
              Row(2, 5, "au", "au"),
              Row(3, 0, "av", "av"),
              Row(3, 0, "av", "aw"),
              Row(3, 0, "aw", "av"),
              Row(3, 0, "aw", "aw"),
              Row(3, 1, "ax", "ax"),
              Row(3, 2, "ay", "ay"),
              Row(3, 3, "az", "az"),
              Row(3, 4, "ba", "ba"),
              Row(3, 5, "bb", "bb"),
              Row(4, 0, "bc", "bc"),
              Row(4, 0, "bc", "bd"),
              Row(4, 0, "bd", "bc"),
              Row(4, 0, "bd", "bd"),
              Row(4, 1, "be", "be"),
              Row(4, 2, "bf", "bf"),
              Row(4, 3, "bg", "bg"),
              Row(4, 4, "bh", "bh"),
              Row(4, 5, "bi", "bi"),
              Row(5, 0, "bj", "bj"),
              Row(5, 0, "bj", "bk"),
              Row(5, 0, "bk", "bj"),
              Row(5, 0, "bk", "bk"),
              Row(5, 1, "bl", "bl"),
              Row(5, 2, "bm", "bm"),
              Row(5, 3, "bn", "bn"),
              Row(5, 4, "bo", "bo"),
              Row(5, 5, "bp", "bp")
            ))
          }
        }
    }
  }

  test("SPARK-47094: SPJ: Does not trigger when incompatible number of buckets on both side") {
    val table1 = "tab1e1"
    val table2 = "table2"

    Seq(
      (2, 3),
      (3, 4)
    ).foreach {
      case (table1buckets1, table2buckets1) =>
        catalog.clearTables()

        val partition1 = Array(bucket(table1buckets1, "store_id"))
        val partition2 = Array(bucket(table2buckets1, "store_id"))

        Seq((table1, partition1), (table2, partition2)).foreach { case (tab, part) =>
          createTable(tab, columns2, part)
          val insertStr = s"INSERT INTO testcat.ns.$tab VALUES " +
            "(0, 0, 'aa'), " +
            "(1, 0, 'ab'), " + // duplicate partition key
            "(2, 2, 'ac'), " +
            "(3, 3, 'ad'), " +
            "(4, 2, 'bc') "

          sql(insertStr)
        }

        Seq(true, false).foreach { allowKeysSubsetOfPartitionKeys =>
          withSQLConf(
            SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
            SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key ->
              allowKeysSubsetOfPartitionKeys.toString,
            SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
            val df = sql(
              s"""
                 |${selectWithMergeJoinHint("t1", "t2")}
                 |t1.store_id, t1.dept_id, t1.data, t2.data
                 |FROM testcat.ns.$table1 t1 JOIN testcat.ns.$table2 t2
                 |ON t1.store_id = t2.store_id AND t1.dept_id = t2.dept_id
                 |""".stripMargin)

            val shuffles = collectShuffles(df.queryExecution.executedPlan)
            assert(shuffles.nonEmpty, "SPJ should not be triggered")
          }
        }
    }
  }

  test("SPARK-47094: Support compatible buckets with less join keys than partition keys") {
    val table1 = "tab1e1"
    val table2 = "table2"

    Seq((2, 4), (4, 2), (2, 6), (6, 2)).foreach {
      case (table1buckets, table2buckets) =>
        catalog.clearTables()

        val partition1 = Array(identity("data"),
          bucket(table1buckets, "dept_id"))
        val partition2 = Array(bucket(3, "store_id"),
          bucket(table2buckets, "dept_id"))

        createTable(table1, columns2, partition1)
        sql(s"INSERT INTO testcat.ns.$table1 VALUES " +
          "(0, 0, 'aa'), " +
          "(1, 0, 'ab'), " +
          "(2, 1, 'ac'), " +
          "(3, 2, 'ad'), " +
          "(4, 3, 'ae'), " +
          "(5, 4, 'af'), " +
          "(6, 5, 'ag'), " +

          // value without other side match
          "(6, 6, 'xx')"
        )

        createTable(table2, columns2, partition2)
        sql(s"INSERT INTO testcat.ns.$table2 VALUES " +
          "(6, 0, '01'), " +
          "(5, 1, '02'), " + // duplicate partition key
          "(5, 1, '03'), " +
          "(4, 2, '04'), " +
          "(3, 3, '05'), " +
          "(2, 4, '06'), " +
          "(1, 5, '07'), " +

          // value without other side match
          "(7, 7, '99')"
        )


        withSQLConf(
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
          val df = sql(
            s"""
               |${selectWithMergeJoinHint("t1", "t2")}
               |t1.store_id, t2.store_id, t1.dept_id, t2.dept_id, t1.data, t2.data
               |FROM testcat.ns.$table1 t1 JOIN testcat.ns.$table2 t2
               |ON t1.dept_id = t2.dept_id
               |ORDER BY t1.store_id, t1.dept_id, t1.data, t2.data
               |""".stripMargin)

          val shuffles = collectShuffles(df.queryExecution.executedPlan)
          assert(shuffles.isEmpty, "SPJ should be triggered")

          val partitions = collectGroupPartitions(df.queryExecution.executedPlan)
            .map(_.outputPartitioning.numPartitions)

          val expectedBuckets = Math.min(table1buckets, table2buckets)

          assert(partitions == Seq(expectedBuckets, expectedBuckets))

          checkAnswer(df, Seq(
            Row(0, 6, 0, 0, "aa", "01"),
            Row(1, 6, 0, 0, "ab", "01"),
            Row(2, 5, 1, 1, "ac", "02"),
            Row(2, 5, 1, 1, "ac", "03"),
            Row(3, 4, 2, 2, "ad", "04"),
            Row(4, 3, 3, 3, "ae", "05"),
            Row(5, 2, 4, 4, "af", "06"),
            Row(6, 1, 5, 5, "ag", "07")
          ))
        }
      }
  }

  test("SPARK-47094: Compatible buckets does not support SPJ with " +
    "push-down values or partially-clustered") {
    val table1 = "tab1e1"
    val table2 = "table2"

    val partition1 = Array(bucket(4, "store_id"),
      bucket(2, "dept_id"))
    val partition2 = Array(bucket(2, "store_id"),
      bucket(2, "dept_id"))

    createTable(table1, columns2, partition1)
    sql(s"INSERT INTO testcat.ns.$table1 VALUES " +
          "(0, 0, 'aa'), " +
          "(1, 1, 'bb'), " +
          "(2, 2, 'cc')"
        )

    createTable(table2, columns2, partition2)
    sql(s"INSERT INTO testcat.ns.$table2 VALUES " +
          "(0, 0, 'aa'), " +
          "(1, 1, 'bb'), " +
          "(2, 2, 'cc')"
        )

    Seq(true, false).foreach{ allowPushDown =>
      Seq(true, false).foreach{ partiallyClustered =>
        withSQLConf(
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> allowPushDown.toString,
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key ->
            partiallyClustered.toString,
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
          val df = sql(
                s"""
                   |${selectWithMergeJoinHint("t1", "t2")}
                   |t1.store_id, t1.store_id, t1.dept_id, t2.dept_id, t1.data, t2.data
                   |FROM testcat.ns.$table1 t1 JOIN testcat.ns.$table2 t2
                   |ON t1.store_id = t2.store_id AND t1.dept_id = t2.dept_id
                   |ORDER BY t1.store_id, t1.dept_id, t1.data, t2.data
                   |""".stripMargin)

          val shuffles = collectShuffles(df.queryExecution.executedPlan)
          val partitions = collectGroupPartitions(df.queryExecution.executedPlan)
            .map(_.outputPartitioning.numPartitions)

          (allowPushDown, partiallyClustered) match {
            case (true, false) =>
              assert(shuffles.isEmpty, "SPJ should be triggered")
              assert(partitions == Seq(2, 2))
            case (_, _) =>
              assert(shuffles.nonEmpty, "SPJ should not be triggered")
              assert(partitions.isEmpty)
          }

          checkAnswer(df, Seq(
              Row(0, 0, 0, 0, "aa", "aa"),
              Row(1, 1, 1, 1, "bb", "bb"),
              Row(2, 2, 2, 2, "cc", "cc")
            ))
          }
      }
    }
  }

  test("SPARK-62742: a bucket transform does not reduce onto a days transform") {
    // One position on each side, over the same join key: `bucket(4, ts)` against `days(ts)`. A
    // literal faces a column at the first argument, so the arguments do not line up and Spark
    // offers the pair only `reducer(ReducibleFunction)`: the bucket function does not implement
    // it and the days one returns null, so the pair is not reducible, and the join shuffles.
    withTable("testcat.ns.l", "testcat.ns.r") {
      createTable("l", Array(Column.create("ts", TimestampType), Column.create("v", LongType)),
        Array(bucket(4, "ts")))
      sql("INSERT INTO testcat.ns.l VALUES " +
        "(cast('2020-01-01 00:00:00' as timestamp), 10), " +
        "(cast('2020-01-02 00:00:00' as timestamp), 20)")
      createTable("r", Array(Column.create("ts", TimestampType), Column.create("w", LongType)),
        Array(days("ts")))
      sql("INSERT INTO testcat.ns.r VALUES " +
        "(cast('2020-01-01 00:00:00' as timestamp), 100), " +
        "(cast('2020-01-03 00:00:00' as timestamp), 300)")
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false") {
        val df = sql("SELECT l.ts, l.v, r.w FROM testcat.ns.l l JOIN testcat.ns.r r ON l.ts = r.ts")
        checkAnswer(df, Seq(Row(Timestamp.valueOf("2020-01-01 00:00:00"), 10L, 100L)))
        val plan = df.queryExecution.executedPlan
        assert(collectAllShuffles(plan).size === 2,
          s"no reducer pairs the bucket with the days transform, so the join shuffles:\n$plan")
        assert(collectAllGroupPartitions(plan).isEmpty,
          s"no pair is planned on the two layouts:\n$plan")
      }
    }
  }

  test("SPARK-62858: a reducer from one direction does not pair with one that implements none") {
    // `UnimplementedDirectionBucketFunction` reduces `bucket(12, id)` onto `bucket(8, id)` by the
    // gcd 4, from the finer side only, and implements no reducer from the coarser side. Read as a
    // one-side reduce, the join would pair `bucket(12)` reduced by % 4 with `bucket(8)`'s raw keys
    // and return 24 of the 48 rows. The pair is not reducible, so the join shuffles both sides.
    // `bucket(16)` against `bucket(12)` is the same shape, by the gcd 4, and would return 16 rows.
    withFunction(UnboundUnimplementedDirectionBucketFunction) {
      val ids = (0 until 48).map(i => s"($i, 'v$i', CAST('2022-01-01' AS timestamp))")
      Seq(16, 12, 8).foreach { numBuckets =>
        createTable(s"b$numBuckets", columns, Array(bucket(numBuckets, "id")))
        sql(s"INSERT INTO testcat.ns.b$numBuckets VALUES ${ids.mkString(", ")}")
      }
      Seq("false", "true").foreach { aqe =>
        withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe,
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "false",
            SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false") {
          // Both orders, so that each side is the one with the reducer.
          Seq(("b12", "b8"), ("b8", "b12"), ("b16", "b12"), ("b12", "b16")).foreach {
            case (left, right) =>
              val on = s"ON $left.id = $right.id"
              val inner = sql(s"SELECT $left.id FROM testcat.ns.$left " +
                s"JOIN testcat.ns.$right $on")
              checkAnswer(inner, (0 until 48).map(Row(_)))
              assert(collectAllShuffles(inner.queryExecution.executedPlan).size == 2,
                s"AQE $aqe, $left JOIN $right:\n${inner.queryExecution.executedPlan}")
              // Read as a one-side reduce, the pairing would also make a full outer join return
              // rows of one side with no match, and an anti join return rows that have one.
              checkAnswer(sql(s"SELECT $left.id, $right.id FROM testcat.ns.$left " +
                s"FULL OUTER JOIN testcat.ns.$right $on"), (0 until 48).map(i => Row(i, i)))
              checkAnswer(sql(s"SELECT $left.id FROM testcat.ns.$left " +
                s"LEFT ANTI JOIN testcat.ns.$right $on"), Seq.empty)
          }
        }
      }
    }
  }

  test("SPARK-44647: test join key is the second cluster key") {
    val table1 = "tab1e1"
    val table2 = "table2"
    val partition = Array(identity("id"), identity("data"))
    createTable(table1, columns, partition)
    sql(s"INSERT INTO testcat.ns.$table1 VALUES " +
        "(1, 'aa', cast('2020-01-01' as timestamp)), " +
        "(2, 'bb', cast('2020-01-02' as timestamp)), " +
        "(3, 'cc', cast('2020-01-03' as timestamp))")

    createTable(table2, columns, partition)
    sql(s"INSERT INTO testcat.ns.$table2 VALUES " +
        "(4, 'aa', cast('2020-01-01' as timestamp)), " +
        "(5, 'bb', cast('2020-01-02' as timestamp)), " +
        "(6, 'cc', cast('2020-01-03' as timestamp))")

    Seq(true, false).foreach { pushDownValues =>
      Seq(true, false).foreach { partiallyClustered =>
        Seq(true, false).foreach { allowKeysSubsetOfPartitionKeys =>
          withSQLConf(
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key ->
                pushDownValues.toString,
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key ->
                partiallyClustered.toString,
            SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key ->
                allowKeysSubsetOfPartitionKeys.toString) {

            val df = sql(
              s"""
                |${selectWithMergeJoinHint("t1", "t2")}
                |t1.id AS t1id, t2.id as t2id, t1.data AS data
                |FROM testcat.ns.$table1 t1 JOIN testcat.ns.$table2 t2
                |ON t1.data = t2.data
                |ORDER BY t1id, t1id, data
                |""".stripMargin)
            checkAnswer(df, Seq(Row(1, 4, "aa"), Row(2, 5, "bb"), Row(3, 6, "cc")))

            val shuffles = collectShuffles(df.queryExecution.executedPlan)
            if (allowKeysSubsetOfPartitionKeys) {
              assert(shuffles.isEmpty, "SPJ should be triggered")
            } else {
              assert(shuffles.nonEmpty, "SPJ should not be triggered")
            }

            val partitions = collectGroupPartitions(df.queryExecution.executedPlan)
              .map(_.outputPartitioning.numPartitions)
            (pushDownValues, allowKeysSubsetOfPartitionKeys, partiallyClustered) match {
              // SPJ and partially-clustered
              case (_, true, _) => assert(partitions == Seq(3, 3))
              // non-SPJ or SPJ/partially-clustered
              case _ => assert(partitions.isEmpty)
            }
          }
        }
      }
    }
  }

  test("SPARK-44647: test join key is the second partition key and a transform") {
    val items_partitions = Array(bucket(8, "id"), days("arrive_time"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-15' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'bb', 10.5, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(bucket(8, "item_id"), days("time"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 44.0, cast('2020-01-15' as timestamp)), " +
        s"(1, 45.0, cast('2020-01-15' as timestamp)), " +
        s"(2, 11.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 19.5, cast('2020-02-01' as timestamp))")

    Seq(true, false).foreach { pushDownValues =>
      Seq(true, false).foreach { partiallyClustered =>
        Seq(true, false).foreach { allowKeysSubsetOfPartitionKeys =>

          withSQLConf(
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key ->
                partiallyClustered.toString,
            SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key ->
                allowKeysSubsetOfPartitionKeys.toString) {
            val df = createJoinTestDF(Seq("arrive_time" -> "time"), extraColumns = Seq("p.item_id"))
            // Currently SPJ for case where join key not same as partition key
            // only supported when push-part-values enabled
            val shuffles = collectShuffles(df.queryExecution.executedPlan)
            if (allowKeysSubsetOfPartitionKeys) {
              assert(shuffles.isEmpty, "SPJ should be triggered")
            } else {
              assert(shuffles.nonEmpty, "SPJ should not be triggered")
            }

            val partitions = collectGroupPartitions(df.queryExecution.executedPlan)
              .map(_.outputPartitioning.numPartitions)
            (allowKeysSubsetOfPartitionKeys, partiallyClustered) match {
              // SPJ and partially-clustered
              case (true, true) => assert(partitions == Seq(5, 5))
              // SPJ and not partially-clustered
              case (true, false) => assert(partitions == Seq(3, 3))
              // No SPJ
              case _ => assert(partitions.isEmpty)
            }

            checkAnswer(df,
              Seq(
                Row(1, "aa", 40.0, 11.0, 2),
                Row(1, "aa", 40.0, 42.0, 1),
                Row(1, "aa", 41.0, 44.0, 1),
                Row(1, "aa", 41.0, 45.0, 1),
                Row(2, "bb", 10.0, 11.0, 2),
                Row(2, "bb", 10.0, 42.0, 1),
                Row(2, "bb", 10.5, 11.0, 2),
                Row(2, "bb", 10.5, 42.0, 1),
                Row(3, "cc", 15.5, 19.5, 3)
              )
            )
          }
        }
      }
    }
  }

  test("SPARK-44647: shuffle one side and join keys are less than partition keys") {
    val items_partitions = Array(identity("id"), identity("name"))
    createTable(items, itemsColumns, items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(1, 'aa', 30.0, cast('2020-01-02' as timestamp)), " +
      "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
      "(4, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 42.0, cast('2020-01-01' as timestamp)), " +
      "(1, 89.0, cast('2020-01-03' as timestamp)), " +
      "(3, 19.5, cast('2020-02-01' as timestamp)), " +
      "(5, 26.0, cast('2023-01-01' as timestamp)), " +
      "(6, 50.0, cast('2023-02-01' as timestamp))")

    Seq(true, false).foreach { pushdownValues =>
      withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushdownValues.toString,
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
        val df = createJoinTestDF(Seq("id" -> "item_id"))
        val shuffles = collectShuffles(df.queryExecution.executedPlan)
        assert(shuffles.size == 1, "SPJ should be triggered")
        checkAnswer(df, Seq(Row(1, "aa", 30.0, 42.0),
          Row(1, "aa", 30.0, 89.0),
          Row(1, "aa", 40.0, 42.0),
          Row(1, "aa", 40.0, 89.0),
          Row(3, "bb", 10.0, 19.5)))
      }
    }
  }

  test("SPARK-59080: both sides of the join land on the same collection member") {
    // `arrive_time` is selected twice under two aliases, so the projected partitioning is a
    // `PartitioningCollection` whose members cover different numbers of the join keys: one covers
    // (id, t1), another only id. Each member's spec is projected onto its own subset, so the specs
    // disagree on `numPartitions`, and there is no one partitioning the collection could answer
    // for. Since SPARK-59256 it cannot be asked for one at all.
    //
    // `EnsureRequirements` resolves the member the two sides agreed on before it asks, so the
    // shuffled side is laid out on the keys the keyed side actually reports.
    val items_partitions = Array(identity("id"), identity("arrive_time"))
    createTable(items, itemsColumns, items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(1, 'ab', 30.0, cast('2020-01-02' as timestamp)), " +
      "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
      "(4, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 42.0, cast('2020-01-01' as timestamp)), " +
      "(1, 89.0, cast('2020-01-02' as timestamp)), " +
      "(3, 19.5, cast('2020-01-01' as timestamp)), " +
      "(5, 26.0, cast('2023-01-01' as timestamp))")

    // The member over `id` alone covers only one of the join keys, so the co-partition key
    // requirement is turned off.
    withSQLConf(
      SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
      SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
      SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
      val df = sql(
        s"""
           |${selectWithMergeJoinHint("i", "p")}
           |id, t1, t2, i.price AS purchase_price, p.price AS sale_price
           |FROM (SELECT id, arrive_time AS t1, arrive_time AS t2, price FROM testcat.ns.$items) i
           |JOIN testcat.ns.$purchases p ON i.id = p.item_id AND i.t1 = p.time
           |""".stripMargin)
      val plan = df.queryExecution.executedPlan
      // The keyed side needs no grouping node: the member covering both join keys is already the
      // scan's layout. What pins the choice is where the other side lands - that member has one
      // partition per (id, arrive_time) pair, four of them, while the `id`-only member would put
      // the shuffle on the three distinct ids.
      assert(collectAllGroupPartitions(plan).isEmpty,
        "the member covering both join keys is already the scan's layout")
      val shuffles = collectAllShuffles(plan)
      assert(shuffles.size == 1, "only the unpartitioned side shuffles")
      assert(shuffles.map(_.outputPartitioning.numPartitions) === Seq(4),
        "the shuffled side must land on the member covering both join keys")
      checkAnswer(df, Seq(
        Row(1, java.sql.Timestamp.valueOf("2020-01-01 00:00:00"),
          java.sql.Timestamp.valueOf("2020-01-01 00:00:00"), 40.0, 42.0),
        Row(1, java.sql.Timestamp.valueOf("2020-01-02 00:00:00"),
          java.sql.Timestamp.valueOf("2020-01-02 00:00:00"), 30.0, 89.0),
        Row(3, java.sql.Timestamp.valueOf("2020-01-01 00:00:00"),
          java.sql.Timestamp.valueOf("2020-01-01 00:00:00"), 10.0, 19.5)))
    }
  }

  test("SPARK-59025: shuffle one side and join keys are less than partition keys " +
      "when the keyed side reports a PartitioningCollection") {
    val items_partitions = Array(identity("id"), identity("name"))
    createTable(items, itemsColumns, items_partitions)

    // 4 distinct (id, name) partition keys but only 3 distinct ids, so grouping by the join
    // key must reduce the keyed side from 4 partitions to 3.
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(1, 'ab', 30.0, cast('2020-01-02' as timestamp)), " +
      "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
      "(4, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 42.0, cast('2020-01-01' as timestamp)), " +
      "(1, 89.0, cast('2020-01-03' as timestamp)), " +
      "(3, 19.5, cast('2020-02-01' as timestamp)), " +
      "(5, 26.0, cast('2023-01-01' as timestamp))")

    withSQLConf(
      SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
      SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      // Duplicating `id` under two aliases makes the projection report a
      // `PartitioningCollection` of `KeyedPartitioning`s, so the keyed side's shuffle spec
      // is a `ShuffleSpecCollection` wrapping a `KeyedShuffleSpec` with join key positions.
      val df = sql(
        s"""
           |${selectWithMergeJoinHint("i", "p")}
           |id1, id2, name, i.price AS purchase_price, p.price AS sale_price
           |FROM (SELECT id AS id1, id AS id2, name, price FROM testcat.ns.$items) i
           |JOIN testcat.ns.$purchases p ON i.id1 = p.item_id
           |ORDER BY id1, purchase_price, sale_price
           |""".stripMargin)
      val shuffles = collectShuffles(df.queryExecution.executedPlan)
      assert(shuffles.size == 1, "only the non-keyed side should be shuffled")
      val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
      assert(groupPartitions.size == 1 && groupPartitions.head.joinKeyPositions.isDefined,
        "the keyed side should be grouped by the join keys")
      assert(groupPartitions.head.outputPartitioning.numPartitions == 3,
        "the keyed side should be grouped down to 3 partitions")
      assert(shuffles.head.outputPartitioning.numPartitions == 3,
        "the shuffled side should match the 3 grouped partitions")
      checkAnswer(df, Seq(
        Row(1, 1, "ab", 30.0, 42.0),
        Row(1, 1, "ab", 30.0, 89.0),
        Row(1, 1, "aa", 40.0, 42.0),
        Row(1, 1, "aa", 40.0, 89.0),
        Row(3, 3, "bb", 10.0, 19.5)))
    }
  }

  test("SPARK-48012: one-side shuffle with partition transforms") {
    val items_partitions = Array(bucket(2, "id"), identity("arrive_time"))
    val items_partitions2 = Array(identity("arrive_time"), bucket(2, "id"))

    Seq(items_partitions, items_partitions2).foreach { partition =>
      catalog.clearTables()

      createTable(items, itemsColumns, partition)
      sql(s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        "(1, 'bb', 30.0, cast('2020-01-01' as timestamp)), " +
        "(1, 'cc', 30.0, cast('2020-01-02' as timestamp)), " +
        "(3, 'dd', 10.0, cast('2020-01-01' as timestamp)), " +
        "(4, 'ee', 15.5, cast('2020-02-01' as timestamp)), " +
        "(5, 'ff', 32.1, cast('2020-03-01' as timestamp))")

      createTable(purchases, purchasesColumns, Array.empty)
      sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(1, 42.0, cast('2020-01-01' as timestamp)), " +
        "(2, 10.7, cast('2020-01-01' as timestamp))," +
        "(3, 19.5, cast('2020-02-01' as timestamp))," +
        "(4, 56.5, cast('2020-02-01' as timestamp))")

      withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
        val df = createJoinTestDF(Seq("id" -> "item_id", "arrive_time" -> "time"))
        val shuffles = collectShuffles(df.queryExecution.executedPlan)
        assert(shuffles.size == 1, "only shuffle side that does not report partitioning")

        checkAnswer(df, Seq(
          Row(1, "bb", 30.0, 42.0),
          Row(1, "aa", 40.0, 42.0),
          Row(4, "ee", 15.5, 56.5)))
      }
    }
  }

  test("SPARK-48012: one-side shuffle with partition transforms and pushdown values") {
    val items_partitions = Array(bucket(2, "id"), identity("arrive_time"))
    createTable(items, itemsColumns, items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(1, 'bb', 30.0, cast('2020-01-01' as timestamp)), " +
      "(1, 'cc', 30.0, cast('2020-01-02' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 42.0, cast('2020-01-01' as timestamp)), " +
      "(2, 10.7, cast('2020-01-01' as timestamp))")

    Seq(true, false).foreach { pushDown => {
        withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key ->
            pushDown.toString) {
          val df = createJoinTestDF(Seq("id" -> "item_id", "arrive_time" -> "time"))
          val shuffles = collectShuffles(df.queryExecution.executedPlan)
          assert(shuffles.size == 1, "only shuffle side that does not report partitioning")

          checkAnswer(df, Seq(
            Row(1, "bb", 30.0, 42.0),
            Row(1, "aa", 40.0, 42.0)))
        }
      }
    }
  }

  test("SPARK-48012: one-side shuffle with partition transforms " +
    "with fewer join keys than partition kes") {
    val items_partitions = Array(bucket(2, "id"), identity("name"))
    createTable(items, itemsColumns, items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(1, 'aa', 30.0, cast('2020-01-02' as timestamp)), " +
      "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
      "(4, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 42.0, cast('2020-01-01' as timestamp)), " +
      "(1, 89.0, cast('2020-01-03' as timestamp)), " +
      "(3, 19.5, cast('2020-02-01' as timestamp)), " +
      "(5, 26.0, cast('2023-01-01' as timestamp)), " +
      "(6, 50.0, cast('2023-02-01' as timestamp))")

   withSQLConf(
     SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
     SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
     SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
     SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
     val df = createJoinTestDF(Seq("id" -> "item_id"))
     val shuffles = collectShuffles(df.queryExecution.executedPlan)
     assert(shuffles.size == 1, "SPJ should be triggered")
     checkAnswer(df, Seq(Row(1, "aa", 30.0, 42.0),
       Row(1, "aa", 30.0, 89.0),
       Row(1, "aa", 40.0, 42.0),
       Row(1, "aa", 40.0, 89.0),
       Row(3, "bb", 10.0, 19.5)))
   }
  }

  test("SPARK-52246: one-side shuffle with join key tail part of the partition keys") {
    val items_partitions = Array(bucket(2, "id"))
    createTable(items, itemsColumns, items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(1, 'aa', 30.0, cast('2020-01-02' as timestamp)), " +
      "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
      "(4, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 42.0, cast('2020-01-01' as timestamp)), " +
      "(1, 89.0, cast('2020-01-03' as timestamp)), " +
      "(3, 19.5, cast('2020-02-01' as timestamp)), " +
      "(5, 26.0, cast('2023-01-01' as timestamp)), " +
      "(6, 50.0, cast('2023-02-01' as timestamp))")

    // `items` covers only `id` of the two join keys, so the co-partition key requirement is
    // turned off.
    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
      val df = createJoinTestDF(Seq("arrive_time" -> "time", "id" -> "item_id"))
      val shuffles = collectShuffles(df.queryExecution.executedPlan)
      assert(shuffles.size == 1, "SPJ should be triggered")
      checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0)))
    }
  }

  test("SPARK-48949: test partition filters inner join") {
    val items_partitions = Array(bucket(8, "id"), days("arrive_time"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(0, 'aa', 39.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'bb', 41.0, cast('2020-01-03' as timestamp)), " +
        s"(3, 'bb', 42.0, cast('2020-01-04' as timestamp)), " +
        s"(4, 'cc', 43.5, cast('2020-01-05' as timestamp)), " +
        s"(5, 'cc', 44.5, cast('2020-01-15' as timestamp)), " +
        s"(6, 'dd', 45.5, cast('2020-02-07' as timestamp))")

    val purchases_partitions = Array(bucket(8, "item_id"), days("time"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
        s"(5, 44.0, cast('2020-01-15' as timestamp)), " +
        s"(7, 46.5, cast('2020-02-08' as timestamp))")

    withSQLConf(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true") {

      val df = createJoinTestDF(Seq("id" -> "item_id", "arrive_time" -> "time"))
      val shuffles = collectShuffles(df.queryExecution.executedPlan)
      assert(shuffles.isEmpty, "should not add shuffle for both sides of the join")
      checkAnswer(df,
        Seq(Row(1, "aa", 40.0, 42.0), Row(5, "cc", 44.5, 44.0))
      )
      val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
      assert(groupPartitions.forall(_.outputPartitioning.numPartitions == 2))
    }
  }

  test("SPARK-48949: test partition filters with no matches") {
    val items_partitions = Array(bucket(8, "id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(0, 'aa', 39.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 40.0, cast('2020-01-02' as timestamp))")

    val purchases_partitions = Array(bucket(8, "item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(4, 42.0, cast('2020-01-01' as timestamp)), " +
        s"(5, 44.0, cast('2020-01-15' as timestamp))")

    withSQLConf(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true") {

      val df = createJoinTestDF(Seq("id" -> "item_id"))
      val shuffles = collectShuffles(df.queryExecution.executedPlan)
      assert(shuffles.isEmpty, "should not add shuffle for both sides of the join")
      assert(df.collect().isEmpty, "should return no results")
      val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
      assert(groupPartitions.forall(_.outputPartitioning.numPartitions == 0))
    }
  }

  test("SPARK-48949: test partition filters with right outer") {
    val items_partitions = Array(bucket(8, "id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(0, 'aa', 39.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 40.0, cast('2020-01-02' as timestamp))")

    val purchases_partitions = Array(bucket(8, "item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 40.0, cast('2020-01-01' as timestamp)), " +
        s"(4, 42.0, cast('2020-01-02' as timestamp)), " +
        s"(5, 44.0, cast('2020-01-15' as timestamp))")

    withSQLConf(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true") {

      val df = createJoinTestDF(Seq("id" -> "item_id"), joinType = "RIGHT OUTER")
      val shuffles = collectShuffles(df.queryExecution.executedPlan)
      assert(shuffles.isEmpty, "should not add shuffle for both sides of the join")

      checkAnswer(df,
        Seq(Row(null, null, null, 42.0),
          Row(null, null, null, 44.0),
          Row(1, "aa", 40.0, 40.0))
      )

      val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
      assert(groupPartitions.forall(_.outputPartitioning.numPartitions == 3))
    }
  }

  test("SPARK-48949: test partition filters with full outer") {
    val items_partitions = Array(bucket(8, "id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(0, 'aa', 39.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 40.0, cast('2020-01-02' as timestamp))")

    val purchases_partitions = Array(bucket(8, "item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 40.0, cast('2020-01-01' as timestamp)), " +
        s"(4, 42.0, cast('2020-01-02' as timestamp)), " +
        s"(5, 44.0, cast('2020-01-15' as timestamp))")

    withSQLConf(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true") {

      val df = createJoinTestDF(Seq("id" -> "item_id"), joinType = "FULL OUTER")
      val shuffles = collectShuffles(df.queryExecution.executedPlan)
      assert(shuffles.isEmpty, "should not add shuffle for both sides of the join")

      checkAnswer(df,
        Seq(Row(null, null, null, 42.0),
          Row(null, null, null, 44.0),
          Row(0, "aa", 39.0, null),
          Row(1, "aa", 40.0, 40.0))
      )

      val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
      assert(groupPartitions.forall(_.outputPartitioning.numPartitions == 4))
    }
  }

  test("SPARK-48949: test partition filters with left outer") {
    val items_partitions = Array(bucket(8, "id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(0, 'aa', 38.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 39.0, cast('2020-01-02' as timestamp)), " +
        s"(4, 'aa', 40.0, cast('2020-01-02' as timestamp))")

    val purchases_partitions = Array(bucket(8, "item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(4, 42.0, cast('2020-01-01' as timestamp)), " +
        s"(5, 44.0, cast('2020-01-15' as timestamp))")

    withSQLConf(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true") {

      val df = createJoinTestDF(Seq("id" -> "item_id"), joinType = "LEFT OUTER")
      val shuffles = collectShuffles(df.queryExecution.executedPlan)
      assert(shuffles.isEmpty, "should not add shuffle for both sides of the join")

      checkAnswer(df,
        Seq(Row(0, "aa", 38.0, null),
          Row(1, "aa", 39.0, null),
          Row(4, "aa", 40.0, 42.0))
      )

      val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
      assert(groupPartitions.forall(_.outputPartitioning.numPartitions == 3))
    }
  }

  test("SPARK-58996: partially clustered join keeps its row count when EnsureRequirements " +
      "re-runs") {
    // The storage-partitioned join branch has no shuffle of its own, so the re-run of
    // `EnsureRequirements` (triggered by the other branch below) reaches it. With
    // `numRowsPerSplit = 1` the two id = 1 rows end up in two splits, which is what makes
    // partial clustering replicate a side across two expected partitions. Regrouping that
    // replicated layout on the second pass concatenated the replicas and replicated again,
    // duplicating every id = 1 row.
    val spColumns = Array(Column.create("id", LongType), Column.create("data", StringType))
    createTable("sp1", spColumns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.sp1 VALUES (1, 'aa'), (1, 'ab'), (2, 'bb')")
    createTable("sp2", spColumns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.sp2 VALUES (1, 'p'), (2, 'q')")

    // Unpartitioned, so this branch's join materializes shuffle stages and is converted to a
    // shuffled hash join, which hands the whole plan back to `EnsureRequirements`.
    createTable("np1", spColumns, Array.empty)
    sql("INSERT INTO testcat.ns.np1 VALUES (7, 'x')")
    createTable("np2", spColumns, Array.empty)
    sql("INSERT INTO testcat.ns.np2 VALUES (7, 'y')")

    withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "100m") {
      val df = sql(
        """
          |SELECT /*+ MERGE(a, b) */ a.id AS k
          |FROM testcat.ns.sp1 a JOIN testcat.ns.sp2 b ON a.id = b.id
          |UNION ALL
          |SELECT c.id AS k
          |FROM testcat.ns.np1 c JOIN testcat.ns.np2 d ON c.id = d.id
          |""".stripMargin)
      checkAnswer(df, Seq(Row(1L), Row(1L), Row(2L), Row(7L)))

      // The re-run must leave the storage-partitioned side shuffle-free, with the single
      // grouping per child the first pass built: a grouping stacked over another re-derives the
      // alignment from an already-aligned layout and duplicates rows.
      assert(collectShuffles(df.queryExecution.executedPlan).isEmpty,
        "the storage-partitioned join must stay shuffle-free")
      val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
      assert(groupPartitions.nonEmpty, "the storage-partitioned join must keep its groupings")
      groupPartitions.foreach { g =>
        assert(collectAllGroupPartitions(g.child).isEmpty,
          s"a GroupPartitionsExec must not be stacked over another:\n${g.treeString}")
      }
    }
  }

  test("SPARK-58996: partially clustered join keeps its replicate-side choice when " +
      "EnsureRequirements re-runs") {
    // The smaller side is replicated, chosen by plan statistics on the first pass. On the re-run
    // the statistics must be read from the pre-alignment plan again: reading them from the
    // aligned layout skips the statistics branch and deterministically flips the choice. With
    // rows on both sides of the multi-split key the flip already gives wrong results on master;
    // with the smaller side holding five splits for id = 1, the flip also turns it into the
    // distributing side against an expected count of one, which `padTo` overflows into an
    // unequal number of partitions per join side.
    val spColumns = Array(Column.create("id", LongType), Column.create("data", StringType))
    createTable("sp_small", spColumns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.sp_small VALUES " +
        "(1, 'a1'), (1, 'a2'), (1, 'a3'), (1, 'a4'), (1, 'a5'), (2, 'b')")
    createTable("sp_large", spColumns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.sp_large VALUES " +
        "(1, 'p'), (2, 'q1'), (2, 'q2'), (2, 'q3'), (2, 'q4'), (2, 'q5'), (3, 'r')")

    createTable("np1", spColumns, Array.empty)
    sql("INSERT INTO testcat.ns.np1 VALUES (7, 'x')")
    createTable("np2", spColumns, Array.empty)
    sql("INSERT INTO testcat.ns.np2 VALUES (7, 'y')")

    withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "100m") {
      val df = sql(
        """
          |SELECT /*+ MERGE(a, b) */ a.id AS k
          |FROM testcat.ns.sp_small a JOIN testcat.ns.sp_large b ON a.id = b.id
          |UNION ALL
          |SELECT c.id AS k
          |FROM testcat.ns.np1 c JOIN testcat.ns.np2 d ON c.id = d.id
          |""".stripMargin)
      checkAnswer(df, Seq.fill(5)(Row(1L)) ++ Seq.fill(5)(Row(2L)) :+ Row(7L))

      assert(collectShuffles(df.queryExecution.executedPlan).isEmpty,
        "the storage-partitioned join must stay shuffle-free")
      assert(collectGroupPartitions(df.queryExecution.executedPlan).nonEmpty,
        "the storage-partitioned join must keep its groupings")
    }
  }

  test("SPARK-60618: partially clustered join keeps its replicate-side choice when the " +
      "alignment is the identity") {
    // The smaller side by statistics is replicated: `pc_small` holds five splits in 200 bytes,
    // `pc_large` three splits in 216. Both are bucketed, whose transform derives no ordering, so
    // the join's sort has to be added. The larger side ends up with one split per bucket, so the
    // alignment on it is the identity. Its leaf is a scan, so the node stays, and a re-run peels
    // the local sort through it and reads the statistics from the scans again. Without the node
    // the counts (five against three) would pick the other side.
    val smallColumns = Array(Column.create("id", LongType), Column.create("data", StringType))
    createTable("pc_small", smallColumns, Array(bucket(4, "id")))
    // 1, 5 and 9 share bucket 1; 2 and 3 have buckets of their own.
    sql("INSERT INTO testcat.ns.pc_small VALUES " +
        "(1, 'a1'), (5, 'a2'), (9, 'a3'), (2, 'a4'), (3, 'a5')")
    // Wider than `pc_small` per row, so three rows already outweigh its five.
    val largeColumns = smallColumns ++ Array(
      Column.create("p1", LongType), Column.create("p2", LongType),
      Column.create("p3", LongType), Column.create("p4", LongType))
    createTable("pc_large", largeColumns, Array(bucket(4, "id")))
    // One bucket per row, all of them also held by `pc_small`, so nothing is pruned and this
    // side's alignment is the identity.
    sql("INSERT INTO testcat.ns.pc_large VALUES " +
        "(1, 'b1', 0, 0, 0, 0), (2, 'b2', 0, 0, 0, 0), (3, 'b3', 0, 0, 0, 0)")

    // Unpartitioned, so this branch materializes shuffle stages and is converted to a shuffled
    // hash join, which hands the whole plan back to `EnsureRequirements`.
    createTable("pc_np1", smallColumns, Array.empty)
    sql("INSERT INTO testcat.ns.pc_np1 VALUES (7, 'x')")
    createTable("pc_np2", smallColumns, Array.empty)
    sql("INSERT INTO testcat.ns.pc_np2 VALUES (7, 'y')")

    withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "100m") {
      def check(
          joinType: String,
          expectedRows: Seq[Row],
          expectedFlags: (Seq[Boolean], Seq[Boolean])): Unit = {
        val df = sql(
          s"""
             |SELECT /*+ MERGE(a, b) */ a.id AS k
             |FROM testcat.ns.pc_small a $joinType testcat.ns.pc_large b ON a.id = b.id
             |UNION ALL
             |SELECT c.id AS k
             |FROM testcat.ns.pc_np1 c JOIN testcat.ns.pc_np2 d ON c.id = d.id
             |""".stripMargin)
        checkAnswer(df, expectedRows)

        assert(collectShuffles(df.queryExecution.executedPlan).isEmpty,
          s"$joinType: the storage-partitioned join must stay shuffle-free")
        val join = collect(df.queryExecution.executedPlan) {
          case j: SortMergeJoinExec => j
        }.head
        // The choice is read off `distributePartitions`: the replicated side answers false, the
        // spread side true.
        def flags(side: SparkPlan): Seq[Boolean] =
          collectAllGroupPartitions(side).map(_.distributePartitions)
        assert(flags(join.left) === expectedFlags._1,
          s"$joinType: left side distributePartitions")
        assert(flags(join.right) === expectedFlags._2,
          s"$joinType: right side distributePartitions")
      }

      check("JOIN", Seq(Row(1L), Row(2L), Row(3L), Row(7L)),
        (Seq(false), Seq(true)))
      // Here the join type declines the side the statistics pick, so the pairing is never
      // applied. A re-run has to decline it again instead of picking the side it may replicate.
      check("LEFT JOIN", Seq(Row(1L), Row(2L), Row(3L), Row(5L), Row(9L), Row(7L)),
        (Seq(false), Seq(false)))
    }
  }

  test("SPARK-58996: partially clustered subset-key join keeps its join key positions when " +
      "EnsureRequirements re-runs") {
    // The left table is partitioned by (extra, id) and the join uses only `id`, the second
    // partition key, so the first pass stores positions that project the raw partition keys down
    // to the join key. On the re-run the incoming positions are computed against the node's
    // already projected report and must not overwrite the stored ones: applied to the raw keys
    // again they would project a second time and group by the wrong key, and every expected key
    // misses. The second split for id = 1 makes the test fail on master too, where the stacked
    // re-grouping duplicates rows. The query must also select `extra`, or column pruning drops
    // it from the scan output and the scan stops reporting its partitioning at all.
    createTable("multi_part",
      Array(Column.create("id", LongType), Column.create("extra", LongType),
        Column.create("data", StringType)),
      Array(identity("extra"), identity("id")))
    sql("INSERT INTO testcat.ns.multi_part VALUES (1, 10, 'x'), (1, 11, 'x2'), (2, 20, 'y')")
    createTable("single_part",
      Array(Column.create("id", LongType), Column.create("data", StringType)),
      Array(identity("id")))
    sql("INSERT INTO testcat.ns.single_part VALUES (1, 'p'), (2, 'q')")

    val spColumns = Array(Column.create("id", LongType), Column.create("data", StringType))
    createTable("np1", spColumns, Array.empty)
    sql("INSERT INTO testcat.ns.np1 VALUES (7, 'x')")
    createTable("np2", spColumns, Array.empty)
    sql("INSERT INTO testcat.ns.np2 VALUES (7, 'y')")

    withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "100m") {
      val df = sql(
        """
          |SELECT /*+ MERGE(a, b) */ a.id AS k, a.extra AS e
          |FROM testcat.ns.multi_part a JOIN testcat.ns.single_part b ON a.id = b.id
          |UNION ALL
          |SELECT c.id AS k, 0L AS e
          |FROM testcat.ns.np1 c JOIN testcat.ns.np2 d ON c.id = d.id
          |""".stripMargin)
      checkAnswer(df, Seq(Row(1L, 10L), Row(1L, 11L), Row(2L, 20L), Row(7L, 0L)))

      assert(collectShuffles(df.queryExecution.executedPlan).isEmpty,
        "the storage-partitioned join must stay shuffle-free")
      assert(collectGroupPartitions(df.queryExecution.executedPlan).nonEmpty,
        "the storage-partitioned join must keep its groupings")
    }
  }

  test("SPARK-48949: test partition filters with compatible transforms") {
    val items_partitions = Array(bucket(8, "id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(0, 'aa', 39.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'bb', 41.0, cast('2020-01-03' as timestamp)), " +
        s"(3, 'bb', 42.0, cast('2020-01-04' as timestamp)), " +
        s"(4, 'cc', 43.5, cast('2020-01-05' as timestamp)), " +
        s"(5, 'cc', 44.5, cast('2020-01-15' as timestamp)), " +
        s"(6, 'dd', 45.5, cast('2020-02-07' as timestamp))")

    val purchases_partitions = Array(bucket(4, "item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
        s"(5, 44.0, cast('2020-01-15' as timestamp)), " +
        s"(7, 46.5, cast('2020-02-08' as timestamp))")

    withSQLConf(
      SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {

      val df = createJoinTestDF(Seq("id" -> "item_id"))
      val shuffles = collectShuffles(df.queryExecution.executedPlan)
      assert(shuffles.isEmpty, "should not add shuffle for both sides of the join")
      checkAnswer(df,
        Seq(Row(1, "aa", 40.0, 42.0), Row(5, "cc", 44.5, 44.0))
      )
      val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
      assert(groupPartitions.forall(_.outputPartitioning.numPartitions == 2))
    }
  }

  // A cross join reaches SPJ only with equi keys, so it and a semi join drop the key groups absent
  // on either side. An anti join has to probe every left row, so only the right-only groups are
  // dropped.
  Seq(
    ("CROSS", Cross, Seq(Row(4, "cc", 40.0)), 1),
    ("LEFT SEMI", LeftSemi, Seq(Row(4, "cc", 40.0)), 1),
    ("LEFT ANTI", LeftAnti, Seq(Row(0, "aa", 38.0), Row(1, "bb", 39.0)), 3)
  ).foreach { case (joinSql, joinType, expectedRows, expectedNumGroups) =>
    test(s"SPARK-59199: test partition filters with $joinSql join") {
      withPartitionFilterJoinTables {
        val df = sql(
          s"""
             |${selectWithMergeJoinHint("i", "p")}
             |id, name, i.price
             |FROM testcat.ns.$items i $joinSql JOIN testcat.ns.$purchases p
             |ON i.id = p.item_id
             |ORDER BY id
             |""".stripMargin)
        checkAnswer(df, expectedRows)
        checkPartitionFilteredJoin(df, _ == joinType, expectedNumGroups)
      }
    }
  }

  test("SPARK-59199: a cross join without an equi condition does not reach SPJ") {
    withPartitionFilterJoinTables {
      val df = sql(
        s"""
           |SELECT i.id, p.item_id
           |FROM testcat.ns.$items i CROSS JOIN testcat.ns.$purchases p
           |""".stripMargin)
      val plan = df.queryExecution.executedPlan
      assert(collectAllGroupPartitions(plan).isEmpty,
        s"a cartesian product must not group partitions in\n$plan")
      assert(df.count() == 6, "every left x right pair survives")
    }
  }

  test("SPARK-59199: test partition filters with existence join") {
    withPartitionFilterJoinTables {
      // EXISTS in a disjunction is planned as an ExistenceJoin
      val df = sql(
        s"""
           |SELECT id, name, price FROM testcat.ns.$items i
           |WHERE EXISTS (SELECT /*+ MERGE(p) */ 1 FROM testcat.ns.$purchases p
           |              WHERE i.id = p.item_id)
           |   OR i.name = 'bb'
           |ORDER BY id
           |""".stripMargin)
      checkAnswer(df, Seq(Row(1, "bb", 39.0), Row(4, "cc", 40.0)))
      // an existence join tests every left row, so only the right-only key groups are dropped
      checkPartitionFilteredJoin(df, _.isInstanceOf[ExistenceJoin], expectedNumGroups = 3)
    }
  }

  test("SPARK-59199: test partition filters with left single join") {
    withPartitionFilterJoinTables {
      // a correlated scalar subquery not proven to return one row is planned as a LeftSingle
      // join, which cannot sort-merge, hence the shuffled hash join hint
      withSQLConf(SQLConf.SCALAR_SUBQUERY_USE_SINGLE_JOIN.key -> "true") {
        val df = sql(
          s"""
             |SELECT id, name,
             |  (SELECT /*+ SHUFFLE_HASH(p) */ p.price FROM testcat.ns.$purchases p
             |   WHERE i.id = p.item_id) AS sale_price
             |FROM testcat.ns.$items i
             |""".stripMargin)
        checkAnswer(df, Seq(Row(0, "aa", null), Row(1, "bb", null), Row(4, "cc", 42.0)))
        // a left single join keeps every left row, so only the right-only key groups are dropped
        checkPartitionFilteredJoin(df, _ == LeftSingle, expectedNumGroups = 3)
      }
    }
  }

  test("SPARK-59294: partially clustered distribution with existence join and left single join") {
    createTable(items, itemsColumns, Array(bucket(8, "id")))
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(0, 'aa', 38.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'bb', 39.0, cast('2020-01-02' as timestamp)), " +
        s"(4, 'cc', 40.0, cast('2020-01-02' as timestamp)), " +
        s"(4, 'dd', 41.0, cast('2020-01-03' as timestamp)), " +
        s"(4, 'ee', 42.0, cast('2020-01-04' as timestamp))")

    createTable(purchases, purchasesColumns, Array(bucket(8, "item_id")))
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(4, 42.0, cast('2020-01-01' as timestamp)), " +
        s"(5, 44.0, cast('2020-01-15' as timestamp))")

    // `items` holds three splits for key 4 and is the larger side, so partially clustered
    // distribution keeps its splits apart and replicates `purchases` to each of them. Each left
    // row still lands in one task that sees every right row for its key, which is all these join
    // types need, so the join runs over five partitions instead of three key groups.
    checkPartiallyClusteredJoin(existenceJoinQuery, _.isInstanceOf[ExistenceJoin],
      Seq(Row(1, "bb"), Row(4, "cc"), Row(4, "dd"), Row(4, "ee")),
      expected = on => if (on) (true, 5) else (false, 3))
    checkPartiallyClusteredJoin(leftSingleJoinQuery, _ == LeftSingle,
      Seq(Row(0, "aa", null), Row(1, "bb", null), Row(4, "cc", 42.0), Row(4, "dd", 42.0),
        Row(4, "ee", 42.0)),
      expected = on => if (on) (true, 5) else (false, 3))
  }

  test("SPARK-59294: partially clustered distribution is skipped when the smaller side is the " +
      "left of an existence join or a left single join") {
    createTable(items, itemsColumns, Array(bucket(8, "id")))
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(0, 'aa', 38.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'bb', 39.0, cast('2020-01-02' as timestamp)), " +
        s"(4, 'cc', 40.0, cast('2020-01-02' as timestamp))")

    // One row per item id, as a left single join errors on a second match. Eight rows outweigh
    // the three `items` rows, so `items` is the side picked for replication.
    createTable(purchases, purchasesColumns, Array(bucket(8, "item_id")))
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        (4 to 11).map(id => s"($id, ${id + 38}.0, cast('2020-01-01' as timestamp))")
          .mkString(", "))

    // Only the right side may be replicated for these join types, so picking the left leaves
    // both sides grouped by key whether or not the distribution is enabled.
    checkPartiallyClusteredJoin(existenceJoinQuery, _.isInstanceOf[ExistenceJoin],
      Seq(Row(1, "bb"), Row(4, "cc")), expected = _ => (false, 3))
    checkPartiallyClusteredJoin(leftSingleJoinQuery, _ == LeftSingle,
      Seq(Row(0, "aa", null), Row(1, "bb", null), Row(4, "cc", 42.0)),
      expected = _ => (false, 3))
  }

  test("SPARK-53322: checkpointed scans avoid shuffles for aggregates") {
    withTempDir { dir =>
      spark.sparkContext.setCheckpointDir(dir.getPath)
      val itemsPartitions = Array(identity("id"))
      createTable(items, itemsColumns, itemsPartitions)
      sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

      val scanDF = spark.read.table(s"testcat.ns.$items").checkpoint()
      val df = scanDF.groupBy("id").agg(max("price").as("res")).select("res")
      checkAnswer(df.sort("res"), Seq(Row(10.0), Row(15.5), Row(41.0)))

      val shuffles = collectAllShuffles(df.queryExecution.executedPlan)
      assert(shuffles.isEmpty,
        "should not contain shuffle when not grouping by partition values")
      val groupPartitions = collectAllGroupPartitions(df.queryExecution.executedPlan)
      assert(groupPartitions.size === 1)
      assert(groupPartitions.head.outputPartitioning.numPartitions == 3)
    }
  }

  test("SPARK-53322: checkpointed scans are used for SPJ") {
    withTempDir { dir =>
      spark.sparkContext.setCheckpointDir(dir.getPath)
      val itemsPartitions = Array(identity("id"))
      createTable(items, itemsColumns, itemsPartitions)
      sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 41.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-02' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-01-03' as timestamp))")

      val purchase_partitions = Array(identity("item_id"))
      createTable(purchases, purchasesColumns, purchase_partitions)
      sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 40.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 25.5, cast('2020-01-03' as timestamp)), " +
        s"(4, 20.0, cast('2020-01-04' as timestamp))")

      for {
        pushdownValues <- Seq(true, false)
        checkpointBothScans <- Seq(true, false)
      } {
        withSQLConf(
            SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushdownValues.toString) {
          val scanDF1 = spark.read.table(s"testcat.ns.$items").checkpoint().as("i")
          val scanDF2 = if (checkpointBothScans) {
            spark.read.table(s"testcat.ns.$purchases").checkpoint().as("p")
          } else {
            spark.read.table(s"testcat.ns.$purchases").as("p")
          }

          val df = scanDF1
            .join(scanDF2, col("id") === col("item_id"))
            .selectExpr("id", "name", "i.price AS purchase_price", "p.price AS sale_price")
            .orderBy("id", "purchase_price", "sale_price")
          checkAnswer(
            df,
            Seq(Row(1, "aa", 41.0, 40.0), Row(3, "cc", 15.5, 25.5))
          )
          if (pushdownValues) {
            // 1 shuffle for SORT and 2 group partitions for JOIN are expected.
            assert(collectAllShuffles(df.queryExecution.executedPlan).length === 1)
            assert(collectAllGroupPartitions(df.queryExecution.executedPlan).length === 2)
          } else {
            // 1 shuffle for SORT and 2 shuffles for JOIN are expected.
            assert(collectAllShuffles(df.queryExecution.executedPlan).length === 3)
            assert(collectAllGroupPartitions(df.queryExecution.executedPlan).length === 0)
          }
        }
      }
    }
  }

  test("SPARK-53322: checkpointed scans can shuffle other children on SPJ") {
    withTempDir { dir =>
      spark.sparkContext.setCheckpointDir(dir.getPath)
      val itemsPartitions = Array(identity("id"))
      createTable(items, itemsColumns, itemsPartitions)
      sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 41.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-02' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-01-03' as timestamp))")

      createTable(purchases, purchasesColumns, Array.empty)
      sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 40.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 25.5, cast('2020-01-03' as timestamp)), " +
        s"(4, 20.0, cast('2020-01-04' as timestamp))")

      Seq(true, false).foreach { pushdownValues =>
        withSQLConf(
            SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushdownValues.toString) {
          val scanDF1 = spark.read.table(s"testcat.ns.$items").checkpoint().as("i")
          val scanDF2 = spark.read.table(s"testcat.ns.$purchases").as("p")

          val df = scanDF1
            .join(scanDF2, col("id") === col("item_id"))
            .selectExpr("id", "name", "i.price AS purchase_price", "p.price AS sale_price")
            .orderBy("id", "purchase_price", "sale_price")
          checkAnswer(
            df,
            Seq(Row(1, "aa", 41.0, 40.0), Row(3, "cc", 15.5, 25.5))
          )
          // 1 shuffle for SORT and 1 shuffle for JOIN are expected.
          assert(collectAllShuffles(df.queryExecution.executedPlan).length === 2)
          // 0 group partitions are expected because both sides of the join are clustered from scans
          assert(collectAllGroupPartitions(df.queryExecution.executedPlan).length === 0)
        }
      }
    }
  }

  test("SPARK-54439: KeyedPartitioning and join key size mismatch") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
      "(4, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 42.0, cast('2020-01-01' as timestamp)), " +
      "(3, 19.5, cast('2020-02-01' as timestamp))")

    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
      // `time` and `item_id` in the required `ClusteredDistribution` for `purchases`, but `item` is
      // storage partitioned only by `id`. That covers one of the two join keys, so the co-partition
      // key requirement is turned off.
      val df = createJoinTestDF(Seq("arrive_time" -> "time", "id" -> "item_id"))
      val shuffles = collectShuffles(df.queryExecution.executedPlan)
      assert(shuffles.size == 1, "only shuffle one side not report partitioning")

      checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0)))
    }
  }

  test("SPARK-54439: KeyedPartitioning with transform and join key size mismatch") {
    val items_partitions = Array(years("arrive_time"))
    createTable(items, itemsColumns, items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(1, 'bb', 10.0, cast('2021-01-01' as timestamp)), " +
      "(4, 'cc', 15.5, cast('2021-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 42.0, cast('2020-01-01' as timestamp)), " +
      "(3, 19.5, cast('2021-02-01' as timestamp))")

    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
      // `item_id` and `time` in the required `ClusteredDistribution` for `purchases`, but `item` is
      // storage partitioned only by `year(arrive_time)`. That covers one of the two join keys, so
      // the co-partition key requirement is turned off.
      val df = createJoinTestDF(Seq("id" -> "item_id", "arrive_time" -> "time"))
      val shuffles = collectShuffles(df.queryExecution.executedPlan)
      assert(shuffles.size == 1, "only shuffle one side not report partitioning")

      checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0)))
    }
  }

  test("SPARK-59971: a side is laid out on another only if its keys cover every join key") {
    createTable(items, itemsColumns, Array(identity("id")))
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
      "(4, 'cc', 15.5, cast('2020-02-01' as timestamp))")
    // The same ids as `items`, so `keyed_purchases` holds the same partition keys and can pair
    // with `items` as it stands.
    val purchaseRows = "(1, 42.0, cast('2020-01-01' as timestamp)), " +
      "(3, 19.5, cast('2020-02-01' as timestamp)), " +
      "(4, 26.0, cast('2020-03-01' as timestamp))"
    createTable(purchases, purchasesColumns, Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES $purchaseRows")
    val keyedPurchases = "keyed_purchases"
    createTable(keyedPurchases, purchasesColumns, Array(identity("item_id")))
    sql(s"INSERT INTO testcat.ns.$keyedPurchases VALUES $purchaseRows")

    val shuffle = SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key
    val requireAll = SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key
    val v2RequireAll = SQLConf.V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key
    // `items` is partitioned by `id` alone, and the join is on `id` and the time.
    Seq(
      // With the requirement on, the join must not run on `id` alone, so both sides are shuffled.
      (keyedPurchases, Seq(shuffle -> "true", requireAll -> "true"), 2),
      (purchases, Seq(shuffle -> "true", requireAll -> "true"), 2),
      // With it off, the storage-partitioned join pairs the keyed sides as they stand, and the
      // unpartitioned side is shuffled onto `items`.
      (keyedPurchases, Seq(shuffle -> "true", requireAll -> "false"), 0),
      (purchases, Seq(shuffle -> "true", requireAll -> "false"), 1),
      // The V2 config lifts it for storage-partitioned layouts alone, both in the one-side
      // shuffle and in the storage-partitioned join. Without the one-side shuffle, only the
      // storage-partitioned join can keep the keyed sides as they stand.
      (purchases, Seq(shuffle -> "true", requireAll -> "true", v2RequireAll -> "false"), 1),
      (keyedPurchases, Seq(shuffle -> "false", requireAll -> "true", v2RequireAll -> "false"), 0),
      // Set the other way, it keeps the requirement for the storage-partitioned join.
      (keyedPurchases, Seq(shuffle -> "false", requireAll -> "false", v2RequireAll -> "true"), 2)
    ).foreach { case (other, confs, expectedShuffles) =>
      withSQLConf(confs: _*) {
        val df = sql(
          s"""${selectWithMergeJoinHint("i", "p")} id, name, i.price, p.price
             |FROM testcat.ns.$items i
             |JOIN testcat.ns.$other p ON i.id = p.item_id AND i.arrive_time = p.time
             |""".stripMargin)
        val shuffles = collectShuffles(df.queryExecution.executedPlan)
        assert(shuffles.size == expectedShuffles, s"joining $other with ${confs.mkString(", ")}")
        if (expectedShuffles == 2) {
          // Both sides are shuffled on all the join keys, not on `id` alone.
          val shuffleKeys = shuffles.map(_.outputPartitioning match {
            case h: physical.HashPartitioning => h.expressions.flatMap(_.references.map(_.name))
            case p => fail(s"joining $other: expected a hash shuffle, got $p")
          })
          assert(shuffleKeys.toSet == Set(Seq("id", "arrive_time"), Seq("item_id", "time")),
            s"joining $other: both sides are shuffled on all the join keys")
        }
        checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0)))
      }
    }
  }

  test("SPARK-55302: Custom metrics of grouped partitions") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(4, 'bb', 10.0, cast('2021-01-01' as timestamp)), " +
      "(4, 'cc', 15.5, cast('2021-02-01' as timestamp))")

    val metrics = runAndFetchMetrics {
      val df = sql(s"SELECT id, count(*) FROM testcat.ns.$items GROUP BY id")
      df.collect()
      val scans = collectScans(df.queryExecution.executedPlan)
      assert(scans(0).inputRDD.partitions.length === 3, "items scan should have 3 partitions")
      val groupPartitions = collectAllGroupPartitions(df.queryExecution.executedPlan)
      assert(groupPartitions(0).outputPartitioning.numPartitions === 2,
        "group partitions should have 2 partition groups")
    }
    assert(metrics.collect {
      case ((_, "BatchScan testcat.ns.items", "number of rows read"), v) => v
    } === Seq("3"))
  }

  test("SPARK-55619: Custom metrics of coalesced partitions") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(2, 'bb', 10.0, cast('2021-01-01' as timestamp))")

    val metrics = runAndFetchMetrics {
      val df = sql(s"SELECT * FROM testcat.ns.$items").coalesce(1)
      df.collect()
    }
    assert(metrics.collect {
      case ((_, "BatchScan testcat.ns.items", "number of rows read"), v) => v
    } === Seq("2"))
  }

  test("SPARK-55715: Custom metrics of sorted-merge coalesced partitions") {
    // items has id=1 on three splits with interleaved arrive_times -- out of order across splits.
    // purchases has item_id=1 on two splits, also out of order. Both sides coalesce under SMJ,
    // using SortedMergeCoalescedRDD with multiple concurrent readers per task. This test verifies
    // that all rows from both tables (5 + 4 = 9) are accounted for in the per-scan metrics.
    val itemOrdering = Array(
      sort(FieldReference("id"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST),
      sort(FieldReference("arrive_time"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST))
    createTable(items, itemsColumns, Array(identity("id")), itemOrdering)
    // Rows inserted out of order: id=1 lands on partitions 1, 3, 4 with arrive_times
    // [2022-03-10, 2021-05-20, 2025-09-01] -- out of order.
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(3, 'dd', 40.0, cast('2024-01-01' as timestamp)), " +
      "(1, 'bb', 20.0, cast('2022-03-10' as timestamp)), " +
      "(2, 'cc', 30.0, cast('2023-06-15' as timestamp)), " +
      "(1, 'aa', 10.0, cast('2021-05-20' as timestamp)), " +
      "(1, 'ee', 50.0, cast('2025-09-01' as timestamp))")

    val purchaseOrdering = Array(
      sort(FieldReference("item_id"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST),
      sort(FieldReference("time"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST))
    createTable(purchases, purchasesColumns, Array(identity("item_id")), purchaseOrdering)
    // item_id=1 lands on partitions 1 and 3 with times [2022-03-10, 2021-05-20] -- out of order.
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(2, 30.0, cast('2023-06-15' as timestamp)), " +
      "(1, 20.0, cast('2022-03-10' as timestamp)), " +
      "(3, 40.0, cast('2024-01-01' as timestamp)), " +
      "(1, 10.0, cast('2021-05-20' as timestamp))")

    withSQLConf(
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "true") {
      val metrics = runAndFetchMetrics {
        val df = sql(
          s"""${selectWithMergeJoinHint("i", "p")}
             |i.id, i.name
             |FROM testcat.ns.$items i
             |JOIN testcat.ns.$purchases p ON p.item_id = i.id AND p.time = i.arrive_time
             |""".stripMargin)
        checkAnswer(df, Seq(Row(1, "aa"), Row(1, "bb"), Row(2, "cc"), Row(3, "dd")))
        val plan = df.queryExecution.executedPlan
        val groupPartitions = collectAllGroupPartitions(plan)
        val coalescingGP = groupPartitions.filter(_.groupedPartitions.exists(_._2.size > 1))
        assert(coalescingGP.nonEmpty, "expected a coalescing GroupPartitionsExec")
        coalescingGP.foreach { gp =>
          assert(gp.execute().isInstanceOf[SortedMergeCoalescedRDD[_]],
            "should use SortedMergeCoalescedRDD when preserve-ordering config is enabled")
        }
      }
      assert(metrics.collect {
        case ((_, "BatchScan testcat.ns.items", "number of rows read"), v) => v
      } === Seq("5"))
      assert(metrics.collect {
        case ((_, "BatchScan testcat.ns.purchases", "number of rows read"), v) => v
      } === Seq("4"))
    }
  }

  test("SPARK-55411: Fix ArrayIndexOutOfBoundsException when join keys " +
    "are less than cluster keys") {
    withSQLConf(
      SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
      SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {

      val customers_partitions = Array(identity("customer_name"), bucket(4, "customer_id"))
      createTable(customers, customersColumns, customers_partitions)
      sql(s"INSERT INTO testcat.ns.$customers VALUES " +
        s"('aaa', 10, 1), ('bbb', 20, 2), ('ccc', 30, 3)")

      createTable(orders, ordersColumns, Array.empty)
      sql(s"INSERT INTO testcat.ns.$orders VALUES " +
        s"(100.0, 1), (200.0, 1), (150.0, 2), (250.0, 2), (350.0, 2), (400.50, 3)")

      val df = sql(
        s"""${selectWithMergeJoinHint("c", "o")}
           |customer_name, customer_age, order_amount
           |FROM testcat.ns.$customers c JOIN testcat.ns.$orders o
           |ON c.customer_id = o.customer_id ORDER BY c.customer_id, order_amount
           |""".stripMargin)

      val shuffles = collectShuffles(df.queryExecution.executedPlan)
      assert(shuffles.length == 1)

      checkAnswer(df, Seq(
        Row("aaa", 10, 100.0),
        Row("aaa", 10, 200.0),
        Row("bbb", 20, 150.0),
        Row("bbb", 20, 250.0),
        Row("bbb", 20, 350.0),
        Row("ccc", 30, 400.50)))
    }
  }

  test("SPARK-55092: Scans should not group partitions") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(4, 'bb', 10.0, cast('2021-01-01' as timestamp)), " +
      "(4, 'cc', 15.5, cast('2021-02-01' as timestamp))")

    val purchases_partitions = Array(years("time"))
    createTable(purchases, purchasesColumns, purchases_partitions)

    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 42.0, cast('2020-01-01' as timestamp)), " +
      "(3, 19.5, cast('2020-02-01' as timestamp))")

    val df = sql(s"SELECT * FROM testcat.ns.$items")
    val scans = collectScans(df.queryExecution.executedPlan)
    assert(scans(0).inputRDD.partitions.length === 3,
      "items scan should not group partitions")

    Seq((true, 1), (false, 2)).foreach { case (bucketingShuffle, expectedShuffleCount) =>
      withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> bucketingShuffle.toString) {
        val df = createJoinTestDF(Seq("id" -> "item_id"))

        val shuffles = collectShuffles(df.queryExecution.executedPlan)
        assert(shuffles.size == expectedShuffleCount)

        val scans = collectScans(df.queryExecution.executedPlan)
        assert(scans(0).inputRDD.partitions.length === 3,
          "items scan should not group partitions")
        assert(scans(1).inputRDD.partitions.length === 2,
          "purchases scan should not group partitions")

        checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0)))
      }
    }
  }

  test("SPARK-55535: Multi table join granular partition grouping") {
    withSQLConf(
      SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val items_partitions = Array(identity("id"), years("arrive_time"))
      createTable(items, itemsColumns, items_partitions)

      sql(s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 10.0, cast('2021-01-01' as timestamp)), " +
        "(1, 'aa', 20.0, cast('2022-01-01' as timestamp)), " +
        "(2, 'aa', 30.0, cast('2021-01-01' as timestamp)), " +
        "(2, 'aa', 40.0, cast('2022-01-01' as timestamp))")

      val purchases_partitions = Array(identity("item_id"), years("time"))
      createTable(purchases, purchasesColumns, purchases_partitions)

      sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(2, 10.0, cast('2021-01-01' as timestamp)), " +
        "(2, 20.0, cast('2022-01-01' as timestamp)), " +
        "(3, 30.0, cast('2021-01-01' as timestamp)), " +
        "(3, 40.0, cast('2022-01-01' as timestamp))")

      val details_partitions = Array(identity("item_id"))
      createTable(details, detailsColumns, details_partitions)

      sql(s"INSERT INTO testcat.ns.$details VALUES " +
        "(2, 'cc', cast('2021-01-01' as timestamp)), " +
        "(3, 'cc', cast('2022-01-01' as timestamp))")

      // (partition filtering, expected alignment of the four join legs): without filtering both
      // sides pad up to the union of their keys, filtering narrows it to their intersection.
      Seq(Seq(3, 6, 6, 3) -> false, Seq(1, 2, 2, 1) -> true).foreach {
        case (expected, filter) =>
          withSQLConf(SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> filter.toString) {
            val df = sql(
              s"""
                 |SELECT i.id, i.arrive_time, p.item_id, d.item_id
                 |FROM testcat.ns.$items i
                 |JOIN testcat.ns.$purchases p ON p.item_id = i.id AND p.time = i.arrive_time
                 |JOIN testcat.ns.$details d ON d.item_id = i.id
                 |""".stripMargin)

            checkAnswer(df, Seq(
              Row(2, Timestamp.valueOf("2021-01-01 00:00:00"), 2, 2),
              Row(2, Timestamp.valueOf("2022-01-01 00:00:00"), 2, 2)))
            val shuffles = collectShuffles(df.queryExecution.executedPlan)
            assert(shuffles.isEmpty, "should not contain any shuffle")
            val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
            // Unfiltered: 6 partitions in the inner join node legs because partitioning uses 2
            // attributes, 3 in the outer join node legs because partitioning uses 1 attribute.
            assert(groupPartitions.map(_.outputPartitioning.numPartitions) === expected)
          }
      }
    }
  }

  test("SPARK-55535: Multi table join partial clustering") {
    withSQLConf(
      SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true") {
      val items_partitions = Array(identity("id"))
      createTable(items, itemsColumns, items_partitions)

      sql(s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 10.0, cast('2021-01-01' as timestamp)), " +
        "(1, 'aa', 20.0, cast('2022-01-01' as timestamp)), " +
        "(2, 'aa', 30.0, cast('2021-01-01' as timestamp)), " +
        "(2, 'aa', 40.0, cast('2022-01-01' as timestamp))")

      val purchases_partitions = Array(identity("item_id"))
      createTable(purchases, purchasesColumns, purchases_partitions)

      sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(2, 10.0, cast('2021-01-01' as timestamp)), " +
        "(3, 20.0, cast('2022-01-01' as timestamp))")

      val details_partitions = Array(identity("item_id"))
      createTable(details, detailsColumns, details_partitions)

      sql(s"INSERT INTO testcat.ns.$details VALUES " +
        "(2, 'cc', cast('2021-01-01' as timestamp)), " +
        "(4, 'cc', cast('2022-01-01' as timestamp))")

      // (partition filtering, expected alignment of the four join legs): without filtering both
      // sides pad up to the union of their keys, filtering narrows it to their intersection.
      Seq(Seq(6, 5, 5, 6) -> false, Seq(2, 2, 2, 2) -> true).foreach {
        case (expected, filter) =>
          withSQLConf(SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> filter.toString) {
            val df = sql(
              s"""
                 |SELECT i.id, i.price, p.price, d.description
                 |FROM testcat.ns.$items i
                 |JOIN testcat.ns.$purchases p ON p.item_id = i.id
                 |JOIN testcat.ns.$details d ON d.item_id = i.id
                 |""".stripMargin)

            checkAnswer(df, Seq(
              Row(2, 30.0, 10.0, "cc"),
              Row(2, 40.0, 10.0, "cc")))
            val shuffles = collectShuffles(df.queryExecution.executedPlan)
            assert(shuffles.isEmpty, "should not contain any shuffle")
            val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
            // Unfiltered: 5 partitions in the inner join node legs because 4 come from the
            // partially clustered items table and 1 new from the clustered purchases table; 6
            // in the outer join node legs because 5 come from the partially clustered inner
            // join result and 1 new from the clustered details table.
            assert(groupPartitions.map(_.outputPartitioning.numPartitions) === expected)
          }
      }
    }
  }

  test("SPARK-55535: Empty partitioned table") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val items_partitions = Array(identity("id"))
      createTable(items, itemsColumns, items_partitions)

      val purchases_partitions = Array(identity("item_id"))
      createTable(purchases, purchasesColumns, purchases_partitions)

      val df = createJoinTestDF(Seq("id" -> "item_id"))
      checkAnswer(df, Seq.empty)

      val shuffles = collectShuffles(df.queryExecution.executedPlan)
      assert(shuffles.size === 2,
        "both legs should be shuffled as empty tables should not report KeyedPartitioning")

      val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
      assert(groupPartitions.isEmpty,
        "no legs should be grouped as empty tables should not report KeyedPartitioning")
    }
  }

  test("SPARK-55535: Empty group partitions due to filtered partitions") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      s"(1, 'aa', 39.0, cast('2020-01-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)

    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      s"(2, 42.0, cast('2020-01-01' as timestamp))")

    withSQLConf(SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true") {
      val df = createJoinTestDF(Seq("id" -> "item_id"))
      checkAnswer(df, Seq.empty)

      val shuffles = collectShuffles(df.queryExecution.executedPlan)
      assert(shuffles.isEmpty, "no legs should be shuffled")

      val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
      assert(groupPartitions.forall(_.outputPartitioning.numPartitions == 0),
        "group partitions should not have any (common) partitions")
    }
  }

  test("SPARK-55535: Order by on partitions keys") {
    withSQLConf(SQLConf.V2_BUCKETING_SORTING_ENABLED.key -> "true") {
      val items_partitions = Array(identity("id"))
      createTable(items, itemsColumns, items_partitions)

      sql(s"INSERT INTO testcat.ns.$items VALUES " +
        "(2, 'aa', 10.0, cast('2021-01-01' as timestamp)), " +
        "(3, 'aa', 20.0, cast('2022-01-01' as timestamp)), " +
        "(1, 'aa', 40.0, cast('2022-01-01' as timestamp))")

      val df = sql(s"SELECT id FROM testcat.ns.$items i ORDER BY id")

      val expected = (1 to 3).map(Row(_))
      checkAnswer(df, expected)

      val reverseDf = sql(s"SELECT id FROM testcat.ns.$items i ORDER BY id DESC")

      checkAnswer(reverseDf, expected.reverse)

      sql(s"INSERT INTO testcat.ns.$items VALUES (2, 'aa', 30.0, cast('2021-01-01' as timestamp))")

      val dfWithDuplicate = sql(s"SELECT id FROM testcat.ns.$items i ORDER BY id")

      val expectedWithDuplicate = Seq(1, 2, 2, 3).map(Row(_))
      checkAnswer(dfWithDuplicate, expectedWithDuplicate)

      val reverseDfWithDuplicate = sql(s"SELECT id FROM testcat.ns.$items i ORDER BY id DESC")

      checkAnswer(reverseDfWithDuplicate, expectedWithDuplicate.reverse)

      Seq(
        df -> Seq.empty,
        reverseDf -> Seq(3),
        dfWithDuplicate -> Seq.empty,
        reverseDfWithDuplicate -> Seq(4)
      ).foreach {
        case (df, expectedPartitions) =>
          val shuffles = collectAllShuffles(df.queryExecution.executedPlan)
          assert(shuffles.isEmpty, "should not contain any shuffle")

          val groupPartitions = collectAllGroupPartitions(df.queryExecution.executedPlan)
          assert(groupPartitions.map(_.outputPartitioning.numPartitions) == expectedPartitions)
      }
    }
  }

  test("SPARK-59905: ORDER BY a join-key expression a join reports as a partition expression") {
    createTable("ident", Array(Column.create("id", LongType)), Array(identity("id")))
    sql("INSERT INTO testcat.ns.ident VALUES " + (94 to 100).map(i => s"($i)").mkString(", "))
    createTable("plain", Array(Column.create("b", LongType), Column.create("c", LongType),
      Column.create("s", new StructType().add("a", LongType))), Array.empty)
    sql("INSERT INTO testcat.ns.plain VALUES " +
      (0 to 6).map(b => s"($b, 94, named_struct('a', ${94 + b}L))").mkString(", "))
    createTable("ident2", Array(Column.create("x", LongType), Column.create("y", LongType)),
      Array(identity("x"), identity("y")))
    sql("INSERT INTO testcat.ns.ident2 VALUES (94, 1), (94, 2), (95, 1)")
    createTable("plain2", Array(Column.create("b", LongType), Column.create("c", LongType)),
      Array.empty)
    sql("INSERT INTO testcat.ns.plain2 VALUES (6, 1), (6, 2), (5, 1)")

    // The join lays `p` out on `i`'s keys and reports the join key, e.g. `100 - b`, as `p`'s
    // partition expression. A one-side shuffle does that under the shuffle conf. An inner
    // broadcast join does it too, by reporting `i`'s layout over `p`'s join key. The ORDER BY over
    // that key is served by the key order, with no range shuffle. The keys come out ascending, so
    // only another order needs a `GroupPartitionsExec` to sort the partitions.
    case class Query(left: String, right: String, on: String, order: String, select: String,
        expected: Seq[Row], sortingNodes: Int)
    val ids = (94 to 100).map(i => Row(i.toLong))
    val queries = Seq(
      Query("ident", "plain", "i.id = 100 - p.b", "100 - p.b", "p.b",
        (6 to 0 by -1).map(b => Row(b.toLong)), 0),
      Query("ident", "plain", "i.id = 100 - p.b", "100 - p.b DESC", "p.b",
        (0 to 6).map(b => Row(b.toLong)), 1),
      Query("ident", "plain", "i.id = p.s.a", "p.s.a", "i.id", ids, 0),
      Query("ident2", "plain2", "i.x = 100 - p.b AND i.y = p.c", "100 - p.b, p.c DESC", "p.b, p.c",
        Seq(Row(6L, 2L), Row(6L, 1L), Row(5L, 1L)), 1),
      Query("ident", "plain", "i.id = p.b + p.c", "p.b + p.c", "i.id", ids, 0))

    for {
      query <- queries
      aqe <- Seq(true, false)
      broadcast <- Seq(false, true)
    } {
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> (!broadcast).toString,
          SQLConf.V2_BUCKETING_SORTING_ENABLED.key -> "true") {
        val hint = if (broadcast) "/*+ BROADCAST(p) */ " else ""
        val df = sql(
          s"""SELECT $hint${query.select} FROM testcat.ns.${query.left} i
             |JOIN testcat.ns.${query.right} p ON ${query.on} ORDER BY ${query.order}
             |""".stripMargin)
        val clue = s"${query.order}, aqe = $aqe, broadcast = $broadcast"
        checkAnswer(df, query.expected)
        val plan = df.queryExecution.executedPlan
        // A one-side shuffle is the only shuffle, and a broadcast join needs none.
        assert(collectAllShuffles(plan).size == (if (broadcast) 0 else 1), clue)
        assert(collectAllGroupPartitions(plan).size == query.sortingNodes, clue)
      }
    }
  }

  test("SPARK-55992: GroupPartitions string in simple and extended explain") {
    val items_partitions = Array(bucket(4, "id"), years("arrive_time"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES (1, 'aa', 10.0, cast('2021-01-01' as timestamp))")
    val purchases_partitions = Array(bucket(6, "item_id"), years("time"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES (2, 10.0, cast('2021-01-01' as timestamp))")
    // (partition filter, explained key count): `items`'s bucket(4, 1) = 1 reduces to 1 % 2 = 1
    // and `purchases`'s bucket(6, 2) = 2 reduces to 2 % 2 = 0. The two reduced key sets are
    // disjoint, so the node explains their union without the filter and their empty
    // intersection with it. Nothing else in the explained string depends on the setting.
    Seq(2 -> false, 0 -> true).foreach { case (expectedKeys, filter) =>
      withSQLConf(
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
        SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> filter.toString) {
        val df = sql(
          s"""
             |${selectWithMergeJoinHint("i", "p")}
             |*
             |FROM testcat.ns.$items i
             |JOIN testcat.ns.$purchases p ON p.item_id = i.id
             |""".stripMargin)
        val simpleAndExtendedKeyword =
          s"GroupPartitions JoinKeyPositions: [0] ExpectedPartitionKeys: $expectedKeys " +
          "Reducers: [BucketReducer(2)] DistributePartitions: false SortedMerge: false"
        val formattedKeyword =
          s"Arguments: JoinKeyPositions: [0], ExpectedPartitionKeys: $expectedKeys, " +
          "Reducers: [BucketReducer(2)], DistributePartitions: false, SortedMerge: false"
        checkKeywordsExistsInExplain(df, SimpleMode, simpleAndExtendedKeyword)
        checkKeywordsExistsInExplain(df, ExtendedMode, simpleAndExtendedKeyword)
        checkKeywordsExistsInExplain(df, FormattedMode, formattedKeyword)
      }
    }
  }

  test("SPARK-56046: Reducers with same result types") {
    val items_partitions = Array(days("arrive_time"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      s"(0, 'aa', 39.0, cast('2020-01-01' as timestamp)), " +
      s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      s"(2, 'bb', 41.0, cast('2021-01-03' as timestamp)), " +
      s"(3, 'bb', 42.0, cast('2021-01-04' as timestamp))")

    val purchases_partitions = Array(years("time"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
      s"(5, 44.0, cast('2020-01-15' as timestamp)), " +
      s"(7, 46.5, cast('2021-02-08' as timestamp))")

    // A third table partitioned by `identity(time)` joins on the same timestamps: its side
    // reduces onto the first join's reported `years(arrive_time)`, so the chain plans without a
    // shuffle only while the reduced keys are reported under the type-correct target transform.
    val shipments = "shipments"
    createTable(shipments, purchasesColumns, Array(identity("time")))
    sql(s"INSERT INTO testcat.ns.$shipments VALUES " +
      s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
      s"(9, 46.5, cast('2021-02-08' as timestamp))")

    withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
        Seq(
          s"testcat.ns.$items i JOIN testcat.ns.$purchases p ON p.time = i.arrive_time " +
            s"JOIN testcat.ns.$shipments s ON i.arrive_time = s.time",
          s"testcat.ns.$purchases p JOIN testcat.ns.$items i ON i.arrive_time = p.time " +
            s"JOIN testcat.ns.$shipments s ON i.arrive_time = s.time"
        ).foreach { joinString =>
          val df = sql(
            s"""
               |${selectWithMergeJoinHint("i", "p")} i.id, p.item_id
               |FROM $joinString
               |ORDER BY i.id, p.item_id
               |""".stripMargin)

          val shuffles = collectShuffles(df.queryExecution.executedPlan)
          assert(shuffles.isEmpty, "should not add shuffle for both sides of the join")
          val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
          assert(groupPartitions.forall(_.outputPartitioning.numPartitions == 2))

          checkAnswer(df, Seq(Row(0, 1), Row(1, 1)))
        }
      }
  }

  test("SPARK-56046: Reducers with different result types") {
    withFunction(UnboundDaysFunctionWithToYearsReducerWithDateResult) {
      val items_partitions = Array(days("arrive_time"))
      createTable(items, itemsColumns, items_partitions)
      sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(0, 'aa', 39.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'bb', 41.0, cast('2021-01-03' as timestamp)), " +
        s"(3, 'bb', 42.0, cast('2021-01-04' as timestamp))")

      val purchases_partitions = Array(years("time"))
      createTable(purchases, purchasesColumns, purchases_partitions)
      sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
        s"(5, 44.0, cast('2020-01-15' as timestamp)), " +
        s"(7, 46.5, cast('2021-02-08' as timestamp))")

      withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
        Seq(
          s"testcat.ns.$items i JOIN testcat.ns.$purchases p ON p.time = i.arrive_time",
          s"testcat.ns.$purchases p JOIN testcat.ns.$items i ON i.arrive_time = p.time"
        ).foreach { joinString =>
          val e = intercept[SparkException] {
            sql(
              s"""
                 |${selectWithMergeJoinHint("i", "p")} id, item_id
                 |FROM $joinString
                 |ORDER BY id, item_id
                 |""".stripMargin).collect()
          }
          assert(e.getMessage.contains(
            "Storage-partition join partition transforms produced incompatible reduced types"))
        }
      }
    }
  }

  test("SPARK-56164: Reducers with different result types to original keys") {
    withFunction(
      UnboundDaysFunctionWithToYearsReducerWithLongResult,
      UnboundYearsFunctionWithToYearsReducerWithLongResult) {
      val items_partitions = Array(days("arrive_time"))
      createTable(items, itemsColumns, items_partitions)
      sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(0, 'aa', 39.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'bb', 41.0, cast('2021-01-03' as timestamp)), " +
        s"(3, 'bb', 42.0, cast('2021-01-04' as timestamp))")

      val purchases_partitions = Array(years("time"))
      createTable(purchases, purchasesColumns, purchases_partitions)
      sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
        s"(5, 44.0, cast('2020-01-15' as timestamp)), " +
        s"(7, 46.5, cast('2021-02-08' as timestamp))")

      withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
        Seq(
          s"testcat.ns.$items i JOIN testcat.ns.$purchases p ON p.time = i.arrive_time",
          s"testcat.ns.$purchases p JOIN testcat.ns.$items i ON i.arrive_time = p.time"
        ).foreach { joinString =>
          val df = sql(
            s"""
               |${selectWithMergeJoinHint("i", "p")} id, item_id
               |FROM $joinString
               |ORDER BY id, item_id
               |""".stripMargin)

          val shuffles = collectShuffles(df.queryExecution.executedPlan)
          assert(shuffles.isEmpty, "should not add shuffle for both sides of the join")
          val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
          assert(groupPartitions.forall(_.outputPartitioning.numPartitions == 2))

          // SPARK-59121: neither side's transform describes its keys any more, since both were
          // reduced onto one year space. They were reduced together, so they must still be
          // co-partitioned, and refusing to compare reduced keys must not go so far as to break
          // this. Validate the join subtree rather than the whole plan, because
          // `ValidateRequirements` walks children and a query stage is a leaf, so validating an
          // AQE plan checks nothing.
          val joins = collect(stripAQEPlan(df.queryExecution.executedPlan)) {
            case smj: SortMergeJoinExec => smj
          }
          assert(joins.size == 1)
          assert(ValidateRequirements.validate(joins.head))

          checkAnswer(df, Seq(Row(0, 1), Row(1, 1)))
        }
      }
    }
  }

  test("SPARK-56182: Reduce identity to other transforms") {
    val items_partitions = Array(bucket(4, "id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      s"(0, 'aa', 39.0, cast('2020-01-01' as timestamp)), " +
      s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      s"(2, 'bb', 41.0, cast('2021-01-03' as timestamp)), " +
      s"(3, 'bb', 42.0, cast('2021-01-04' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      s"(3, 42.0, cast('2020-01-01' as timestamp)), " +
      s"(0, 44.0, cast('2020-01-15' as timestamp)), " +
      s"(1, 46.5, cast('2021-02-08' as timestamp))")

    // (partition filtering, expected alignment): the union of both sides' reduced keys, or
    // their intersection.
    Seq(4 -> false, 3 -> true).foreach { case (expected, filter) =>
      withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
        SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> filter.toString) {
        Seq(
          s"testcat.ns.$items i JOIN testcat.ns.$purchases p ON p.item_id = i.id",
          s"testcat.ns.$purchases p JOIN testcat.ns.$items i ON i.id = p.item_id"
        ).foreach { joinString =>
          val df = sql(
            s"""
               |${selectWithMergeJoinHint("i", "p")} id, item_id
               |FROM $joinString
               |ORDER BY id, item_id
               |""".stripMargin)

          val shuffles = collectShuffles(df.queryExecution.executedPlan)
          assert(shuffles.isEmpty, "should not add shuffle for both sides of the join")
          val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
          assert(groupPartitions.map(_.outputPartitioning.numPartitions).toSet ===
            Set(expected))

          checkAnswer(df, Seq(Row(0, 0), Row(1, 1), Row(3, 3)))
        }
      }
    }
  }

  test("SPARK-56241: scan with KeyedPartitioning reports key-derived outputOrdering") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(3, 'cc', 30.0, cast('2021-01-01' as timestamp)), " +
      "(1, 'aa', 10.0, cast('2022-01-01' as timestamp)), " +
      "(2, 'bb', 20.0, cast('2022-01-01' as timestamp))")

    val df = sql(s"SELECT id, name FROM testcat.ns.$items")
    val plan = df.queryExecution.executedPlan
    val scans = collectScans(plan)
    assert(scans.size === 1)
    // The scan derives an ascending sort on the partition key `id`. identity transforms are
    // unwrapped to AttributeReferences by V2ExpressionUtils.
    val ordering = scans.head.outputOrdering
    assert(ordering.length === 1)
    assert(ordering.head.direction === Ascending)
    val keyExpr = ordering.head.child
    assert(keyExpr.isInstanceOf[AttributeReference])
    assert(keyExpr.asInstanceOf[AttributeReference].name === "id")
    // With the config disabled, ordering derivation is suppressed.
    withSQLConf(SQLConf.V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED.key -> "false") {
      assert(scans.head.outputOrdering.isEmpty)
    }
  }

  test("SPARK-56241: GroupPartitionsExec non-coalescing passes through child ordering, " +
      "no pre-join SortExec needed before SortMergeJoin") {
    // Non-identical key sets force GroupPartitionsExec to be inserted on both sides align them,
    // but each group has exactly one partition — no coalescing.
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 10.0, cast('2021-01-01' as timestamp)), " +
      "(2, 'bb', 20.0, cast('2021-01-01' as timestamp)), " +
      "(3, 'cc', 30.0, cast('2021-01-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 100.0, cast('2021-01-01' as timestamp)), " +
      "(2, 200.0, cast('2021-01-01' as timestamp))")

    // GroupPartitionsExec passes through the child's key-derived outputOrdering.
    // EnsureRequirements checks outputOrdering directly so no SortExec should be inserted before
    // the SMJ.
    withSQLConf(SQLConf.V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED.key -> "true") {
      val df = sql(
        s"""
           |${selectWithMergeJoinHint("i", "p")}
           |i.id, i.name
           |FROM testcat.ns.$items i JOIN testcat.ns.$purchases p ON p.item_id = i.id
           |""".stripMargin)

      checkAnswer(df, Seq(Row(1, "aa"), Row(2, "bb")))

      val plan = df.queryExecution.executedPlan
      val groupPartitions = collectGroupPartitions(plan)
      assert(groupPartitions.nonEmpty, "expected GroupPartitionsExec in plan")
      assert(groupPartitions.forall(_.groupedPartitions.forall(_._2.size <= 1)),
        "expected non-coalescing GroupPartitionsExec")
      val smjs = collect(plan) { case j: SortMergeJoinExec => j }
      assert(smjs.nonEmpty, "expected SortMergeJoinExec in plan")
      smjs.foreach { smj =>
        val sorts = smj.children.flatMap(child => collect(child) { case s: SortExec => s })
        assert(sorts.isEmpty, "should not add SortExec before SMJ when ordering passes through " +
          "non-coalescing GroupPartitions")
      }
    }
  }

  test("SPARK-56241: GroupPartitionsExec coalescing derives ordering from key expressions, " +
      "no pre-join SortExec needed before SortMergeJoin") {
    // Duplicate key 1 on both sides causes coalescing.
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 10.0, cast('2021-01-01' as timestamp)), " +
      "(1, 'ab', 11.0, cast('2021-06-01' as timestamp)), " +
      "(2, 'bb', 20.0, cast('2021-01-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 100.0, cast('2021-01-01' as timestamp)), " +
      "(1, 110.0, cast('2021-06-01' as timestamp)), " +
      "(2, 200.0, cast('2021-01-01' as timestamp))")

    // GroupPartitionsExec derives outputOrdering from the key expressions after coalescing.
    // EnsureRequirements checks outputOrdering directly so no SortExec should be inserted before
    // the SMJ.
    withSQLConf(
      SQLConf.V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_PRESERVE_KEY_ORDERING_ON_COALESCE_ENABLED.key -> "true") {
      val df = sql(
        s"""
           |${selectWithMergeJoinHint("i", "p")}
           |i.id, i.name
           |FROM testcat.ns.$items i JOIN testcat.ns.$purchases p ON p.item_id = i.id
           |""".stripMargin)

      checkAnswer(df, Seq(
        Row(1, "aa"), Row(1, "aa"), Row(1, "ab"), Row(1, "ab"),
        Row(2, "bb")))

      val plan = df.queryExecution.executedPlan
      val groupPartitions = collectGroupPartitions(plan)
      assert(groupPartitions.nonEmpty, "expected GroupPartitionsExec in plan")
      assert(groupPartitions.exists(_.groupedPartitions.exists(_._2.size > 1)),
        "expected coalescing GroupPartitionsExec")
      val smjs = collect(plan) { case j: SortMergeJoinExec => j }
      assert(smjs.nonEmpty, "expected SortMergeJoinExec in plan")
      smjs.foreach { smj =>
        val sorts = smj.children.flatMap(child => collect(child) { case s: SortExec => s })
        assert(sorts.isEmpty, "should not add SortExec before SMJ when ordering is derived " +
          "from coalesced partition key")
      }
    }
  }

  test("SPARK-55715: preserve outputOrdering when coalescing partitions with sorted merge") {
    // Both tables are partitioned by their id column and report ordering [id ASC, price ASC]
    // via SupportsReportOrdering. Each has two rows with id=1 (two splits), so GroupPartitionsExec
    // must coalesce them. We join on (id, price) = (item_id, price) using SMJ.
    //
    // With config enabled:  SortedMergeCoalescedRDD performs a k-way merge preserving the full
    //   [id ASC, price ASC] ordering -> EnsureRequirements is satisfied -> no SortExec added.
    // With config disabled: simple CoalescedRDD concatenates the splits and only the key-derived
    //   [id ASC] ordering survives -> price ordering is lost -> SortExec is added for price.
    val itemOrdering = Array(
      sort(FieldReference("id"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST),
      sort(FieldReference("arrive_time"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST))
    createTable(items, itemsColumns, Array(identity("id")), itemOrdering)
    // Rows inserted out of order: id values are interleaved and arrive_time is not monotone
    // within each id group, so ordering by [id ASC, arrive_time ASC] is non-trivial.
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(2, 'cc', 30.0, cast('2023-06-15' as timestamp)), " +
      "(1, 'bb', 20.0, cast('2022-03-10' as timestamp)), " +
      "(3, 'dd', 40.0, cast('2024-01-01' as timestamp)), " +
      "(1, 'aa', 10.0, cast('2021-05-20' as timestamp)), " +
      "(2, 'ee', 50.0, cast('2025-09-01' as timestamp))")

    val purchaseOrdering = Array(
      sort(FieldReference("item_id"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST),
      sort(FieldReference("time"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST))
    createTable(purchases, purchasesColumns, Array(identity("item_id")), purchaseOrdering)
    // Also inserted out of order
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(2, 50.0, cast('2025-09-01' as timestamp)), " +
      "(1, 10.0, cast('2021-05-20' as timestamp)), " +
      "(3, 40.0, cast('2024-01-01' as timestamp)), " +
      "(2, 30.0, cast('2023-06-15' as timestamp)), " +
      "(1, 20.0, cast('2022-03-10' as timestamp))")

    Seq(true, false).foreach { preserveOrdering =>
      withSQLConf(
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key ->
            preserveOrdering.toString) {
        val df = sql(
          s"""
             |${selectWithMergeJoinHint("i", "p")}
             |i.id, i.name
             |FROM testcat.ns.$items i
             |JOIN testcat.ns.$purchases p ON p.item_id = i.id AND p.time = i.arrive_time
             |""".stripMargin)
        checkAnswer(df, Seq(
          Row(1, "aa"), Row(1, "bb"), Row(2, "cc"), Row(2, "ee"), Row(3, "dd")))

        val plan = df.queryExecution.executedPlan
        assert(collectAllShuffles(plan).isEmpty, "should not contain any shuffle")

        val groupPartitions = collectAllGroupPartitions(plan)
        assert(groupPartitions.nonEmpty, "should contain GroupPartitionsExec for coalescing")
        assert(groupPartitions.exists(_.groupedPartitions.exists(_._2.size > 1)),
          "expected coalescing GroupPartitionsExec")

        val smjs = collect(plan) { case j: SortMergeJoinExec => j }
        assert(smjs.nonEmpty, "expected SortMergeJoinExec in plan")
        smjs.foreach { smj =>
          val sorts = smj.children.flatMap(child => collect(child) { case s: SortExec => s })
          if (preserveOrdering) {
            assert(sorts.isEmpty,
              "config enabled: SortedMergeCoalescedRDD preserves [id ASC, arrive_time ASC], " +
                "no SortExec should be added before SMJ")

            // Also verify the k-way merge RDD is actually used
            val coalescingGP = groupPartitions.filter(_.groupedPartitions.exists(_._2.size > 1))
            coalescingGP.foreach { gp =>
              assert(gp.execute().isInstanceOf[SortedMergeCoalescedRDD[_]],
                "config enabled: should use SortedMergeCoalescedRDD")
            }
          } else {
            assert(sorts.nonEmpty,
              "config disabled: simple coalescing loses arrive_time ordering, " +
                "SortExec should be added before SMJ")
          }
        }
      }
    }
  }

  test("SPARK-55715: preserve outputOrdering when coalescing transform-partitioned splits") {
    // Both tables are partitioned by years("arrive_time") / years("time") and report ordering
    // [arrive_time ASC] / [time ASC]. Two rows share the same year bucket (2022 and 2023), so
    // GroupPartitionsExec coalesces two splits per year. We join solely on
    // p.time = i.arrive_time (the partition key expression) using SMJ.
    //
    // With config enabled:  SortedMergeCoalescedRDD k-way merge preserves [arrive_time ASC]
    //   ordering -> EnsureRequirements is satisfied -> no SortExec added.
    // With config disabled: simple CoalescedRDD only preserves the key-derived year ordering ->
    //   arrive_time ordering within a year is lost -> SortExec is added.
    val itemOrdering = Array(
      sort(FieldReference("arrive_time"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST))
    createTable(items, itemsColumns, Array(years("arrive_time")), itemOrdering)
    // Inserted out of order: within year 2022, September is before March in insertion order
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(2, 'bb', 20.0, cast('2022-09-20' as timestamp)), " +
      "(4, 'dd', 40.0, cast('2023-11-05' as timestamp)), " +
      "(1, 'aa', 10.0, cast('2022-03-15' as timestamp)), " +
      "(3, 'cc', 30.0, cast('2023-01-10' as timestamp))")

    val purchaseOrdering = Array(
      sort(FieldReference("time"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST))
    createTable(purchases, purchasesColumns, Array(years("time")), purchaseOrdering)
    // Also inserted out of order
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(2, 20.0, cast('2022-09-20' as timestamp)), " +
      "(4, 40.0, cast('2023-11-05' as timestamp)), " +
      "(1, 10.0, cast('2022-03-15' as timestamp)), " +
      "(3, 30.0, cast('2023-01-10' as timestamp))")

    Seq(true, false).foreach { preserveOrdering =>
      withSQLConf(
          SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key ->
            preserveOrdering.toString) {
        val df = sql(
          s"""
             |${selectWithMergeJoinHint("i", "p")}
             |i.id, i.name
             |FROM testcat.ns.$items i
             |JOIN testcat.ns.$purchases p ON p.time = i.arrive_time
             |""".stripMargin)
        checkAnswer(df, Seq(Row(1, "aa"), Row(2, "bb"), Row(3, "cc"), Row(4, "dd")))

        val plan = df.queryExecution.executedPlan
        assert(collectAllShuffles(plan).isEmpty, "should not contain any shuffle")

        val groupPartitions = collectAllGroupPartitions(plan)
        assert(groupPartitions.nonEmpty, "should contain GroupPartitionsExec for coalescing")
        assert(groupPartitions.exists(_.groupedPartitions.exists(_._2.size > 1)),
          "expected coalescing GroupPartitionsExec")

        val smjs = collect(plan) { case j: SortMergeJoinExec => j }
        assert(smjs.nonEmpty, "expected SortMergeJoinExec in plan")
        smjs.foreach { smj =>
          val sorts = smj.children.flatMap(child => collect(child) { case s: SortExec => s })
          if (preserveOrdering) {
            assert(sorts.isEmpty,
              "config enabled: SortedMergeCoalescedRDD preserves [arrive_time ASC], " +
                "no SortExec should be added before SMJ")

            val coalescingGP = groupPartitions.filter(_.groupedPartitions.exists(_._2.size > 1))
            coalescingGP.foreach { gp =>
              assert(gp.execute().isInstanceOf[SortedMergeCoalescedRDD[_]],
                "config enabled: should use SortedMergeCoalescedRDD")
            }
          } else {
            assert(sorts.nonEmpty,
              "config disabled: simple coalescing loses arrive_time ordering within a year, " +
                "SortExec should be added before SMJ")
          }
        }
      }
    }
  }

  test("SPARK-59995: a scan's output ordering drops sort orders that hold a partition transform") {
    // `t1` reports a transform in the middle, so the leading run of its ordering stops there.
    // `t2` reports a transform key first. Each split holds a single key, so the sort order on `id`
    // after it still holds. `t3` reports no ordering, so the scan derives one from its keys. `t4`
    // reports only a transform key. Nothing of the report is left, so the scan falls back to its
    // keys (SPARK-59981). In each case a sort on `id` right above the scan needs no `SortExec`. A
    // `GROUP BY id` plans a `SortAggregateExec`. The query selects `ts`, so the transform's column
    // stays in the scan output. Otherwise SPARK-59899's pruned-column handling would give the same
    // orderings even without this fix.
    val table1 = "transform_order_t1"
    val table2 = "transform_order_t2"
    val table3 = "transform_order_t3"
    val table4 = "transform_order_t4"
    def asc(expr: Expression): SortOrder = sort(expr, SortDirection.ASCENDING)
    createTable(table1, columns, Array(identity("id")),
      Array(asc(FieldReference("id")), asc(years("ts")), asc(FieldReference("data"))))
    createTable(table2, columns, Array(years("ts"), identity("id")),
      Array(asc(years("ts")), asc(FieldReference("id"))))
    createTable(table3, columns, Array(days("ts"), identity("id")))
    createTable(table4, columns, Array(years("ts"), identity("id")),
      Array(asc(years("ts"))))
    withSQLConf(
        SQLConf.V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED.key -> "true",
        SQLConf.REPLACE_HASH_WITH_SORT_AGG_ENABLED.key -> "true") {
      Seq(table1, table2, table3, table4).foreach { table =>
        sql(s"INSERT INTO testcat.ns.$table VALUES (1, 'aa', cast('2020-01-01' as timestamp))")
        val df = sql(s"SELECT id, data, ts FROM testcat.ns.$table")
        val scan = collectScans(df.queryExecution.executedPlan).head
        assert(scan.output.exists(_.name == "ts"), s"test setup: ts stays in the output of $table")
        assert(scan.outputOrdering.map(_.child.sql) === Seq("id"), table)
        val sorted = df.sortWithinPartitions("id").queryExecution.executedPlan
        assert(collect(sorted) { case s: SortExec => s }.isEmpty, table)
        val aggregated = sql(s"SELECT id, max(ts) FROM testcat.ns.$table GROUP BY id")
          .queryExecution.executedPlan
        assert(collect(aggregated) { case a: SortAggregateExec => a }.nonEmpty, table)
      }
    }
  }

  /**
   * Inserts three items, two of them with `id` 1 on their own splits, so grouping the splits by
   * `id` coalesces them. Then joins `items` with `purchases` on `joinCondition` and checks that
   * the plan k-way merges over `expectedOrdering`, the columns the scan's ordering keeps before
   * its transform. The query selects `arrive_time`, so the transform's column stays in the scan
   * output. Otherwise SPARK-59899's pruned-column handling would drop the transform even without
   * this fix.
   */
  private def checkKWayMergeBeforeTransform(
      joinCondition: String,
      expectedOrdering: Seq[String]): Unit = {
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 10.0, cast('2021-01-01' as timestamp)), " +
      "(1, 'ab', 11.0, cast('2022-01-01' as timestamp)), " +
      "(2, 'bb', 20.0, cast('2021-01-01' as timestamp))")
    val df = sql(
      s"""
         |${selectWithMergeJoinHint("i", "p")}
         |i.id, i.name, i.arrive_time
         |FROM testcat.ns.$items i JOIN testcat.ns.$purchases p ON $joinCondition
         |""".stripMargin)
    checkAnswer(df, Seq(
      Row(1, "aa", Timestamp.valueOf("2021-01-01 00:00:00")),
      Row(1, "ab", Timestamp.valueOf("2022-01-01 00:00:00")),
      Row(2, "bb", Timestamp.valueOf("2021-01-01 00:00:00"))))
    val merging = collectAllGroupPartitions(df.queryExecution.executedPlan)
      .filter(_.enableSortedMerge)
    assert(merging.length == 1, "expected one k-way merge")
    assert(merging.head.child.output.exists(_.name == "arrive_time"),
      "test setup: arrive_time stays in the scan output")
    assert(merging.head.outputOrdering.map(_.child.sql) == expectedOrdering)
    assert(merging.head.execute().isInstanceOf[SortedMergeCoalescedRDD[_]])
  }

  test("SPARK-59995: k-way merge over a reported ordering with a partition transform") {
    // The join on (id, name) needs the merge, since the key ordering on id alone is not enough.
    // The scan reports [id, name, years(arrive_time)] and keeps [id, name].
    val itemOrdering = Array(
      sort(FieldReference("id"), SortDirection.ASCENDING),
      sort(FieldReference("name"), SortDirection.ASCENDING),
      sort(years("arrive_time"), SortDirection.ASCENDING))
    createTable(items, itemsColumns, Array(identity("id")), itemOrdering)
    val namedPurchasesColumns = Array(
      Column.create("item_id", LongType),
      Column.create("name", StringType))
    createTable(purchases, namedPurchasesColumns, Array(identity("item_id")))
    sql(s"INSERT INTO testcat.ns.$purchases VALUES (1, 'aa'), (1, 'ab'), (2, 'bb')")

    withSQLConf(
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
        SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "true") {
      checkKWayMergeBeforeTransform("p.item_id = i.id AND p.name = i.name", Seq("id", "name"))
    }
  }

  test("SPARK-59995: k-way merge over an ordering derived from a partition transform key") {
    // The scan reports no ordering, so it derives [id] from its keys, leaving out
    // days(arrive_time). The merge must not call the transform's function. Spark cannot call this
    // `days` at all, since `DaysFunction` implements neither `invoke` nor `produceResult`. The join
    // on id projects the keys to id. With preserveKeyOrderingOnCoalesce off, the coalesced
    // partitions keep no ordering on id unless they are merged.
    createTable(items, itemsColumns, Array(identity("id"), days("arrive_time")))
    createTable(purchases, purchasesColumns, Array(identity("item_id")))
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 10.0, cast('2021-01-01' as timestamp)), " +
      "(2, 20.0, cast('2021-01-01' as timestamp))")

    withSQLConf(
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PRESERVE_KEY_ORDERING_ON_COALESCE_ENABLED.key -> "false") {
      checkKWayMergeBeforeTransform("p.item_id = i.id", Seq("id"))
    }
  }

  test("SPARK-56549: k-way merge enabled only when parent requires ordering") {
    // Dynamic gate: with the config enabled, k-way merge must be activated only when the parent
    // actually requires ordering (SMJ), and must stay off when the parent does not (hash join).
    createOrderedIdTables()

    withSQLConf(
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
        SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "true"
    ) {
      val hashDf = sql(
        s"""
           |SELECT /*+ SHUFFLE_HASH(i, p) */ i.id, i.name
           |FROM testcat.ns.$items i
           |JOIN testcat.ns.$purchases p ON p.item_id = i.id AND p.time = i.arrive_time
           |""".stripMargin)
      checkAnswer(hashDf, orderedIdJoinRows)
      val hashPlan = hashDf.queryExecution.executedPlan
      assert(collect(hashPlan) { case j: ShuffledHashJoinExec => j }.nonEmpty,
        "expected ShuffledHashJoinExec")
      assert(collectAllShuffles(hashPlan).isEmpty, "should not shuffle for compatible partitioning")
      val hashCoalescing =
        collectAllGroupPartitions(hashPlan).filter(_.groupedPartitions.exists(_._2.size > 1))
      assert(hashCoalescing.nonEmpty, "expected coalescing GroupPartitionsExec")
      hashCoalescing.foreach { gp =>
        assert(!gp.enableSortedMerge,
          "hash join does not require ordering: enableSortedMerge must stay false")
        assert(!gp.execute().isInstanceOf[SortedMergeCoalescedRDD[_]],
          "hash join does not require ordering: must use simple CoalescedRDD")
      }

      val smjDf = sql(
        s"""
           |${selectWithMergeJoinHint("i", "p")}
           |i.id, i.name
           |FROM testcat.ns.$items i
           |JOIN testcat.ns.$purchases p ON p.item_id = i.id AND p.time = i.arrive_time
           |""".stripMargin)
      checkAnswer(smjDf, orderedIdJoinRows)
      val smjPlan = smjDf.queryExecution.executedPlan
      assert(collectAllShuffles(smjPlan).isEmpty, "should not shuffle for compatible partitioning")
      val smjCoalescing =
        collectAllGroupPartitions(smjPlan).filter(_.groupedPartitions.exists(_._2.size > 1))
      assert(smjCoalescing.nonEmpty, "expected coalescing GroupPartitionsExec")
      smjCoalescing.foreach { gp =>
        assert(gp.enableSortedMerge,
          "sort-merge join requires ordering: enableSortedMerge must be true")
        assert(gp.execute().isInstanceOf[SortedMergeCoalescedRDD[_]],
          "sort-merge join requires ordering: must use SortedMergeCoalescedRDD")
      }
    }
  }

  test("SPARK-59279: a planned k-way merge survives a later config change") {
    // The plan is built with the config on, so the k-way merge delivers the child's full ordering
    // and EnsureRequirements adds no SortExec below the sort-merge join. Turning the config off
    // afterwards must not change what the already planned node does. If it did, the join would read
    // concatenated partitions as if they were still sorted and silently drop rows.
    //
    // Both AQE modes are covered, because a fresh node instance is minted at a different point in
    // each. Without AQE, `CollapseCodegenStages` puts a `WholeStageCodegenExec` under this node
    // during `prepareForExecution`. With AQE, the wrappers go in when the result stage is created,
    // which is after the flip below.
    createOrderedIdTables()

    Seq(true, false).foreach { aqeEnabled =>
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqeEnabled.toString,
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
          SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "true") {
        val df = sql(
          s"""
             |${selectWithMergeJoinHint("i", "p")}
             |i.id, i.name
             |FROM testcat.ns.$items i
             |JOIN testcat.ns.$purchases p ON p.item_id = i.id AND p.time = i.arrive_time
             |""".stripMargin)
        // Force the plan without executing it, so the k-way merge is decided under this config.
        val plan = df.queryExecution.executedPlan
        assert(collectAllShuffles(plan).isEmpty, "should not shuffle for compatible partitioning")
        val coalescing =
          collectAllGroupPartitions(plan).filter(_.groupedPartitions.exists(_._2.size > 1))
        assert(coalescing.nonEmpty, "expected coalescing GroupPartitionsExec")
        coalescing.foreach { gp =>
          assert(gp.enableSortedMerge,
            "sort-merge join requires ordering: enableSortedMerge must be true")
        }
        val smjs = collect(plan) { case j: SortMergeJoinExec => j }
        assert(smjs.nonEmpty, "expected SortMergeJoinExec")
        assert(smjs.flatMap(_.children).forall(c => collect(c) { case s: SortExec => s }.isEmpty),
          "the k-way merge satisfies the ordering, so no SortExec should be added")

        // Flip only the ordering config. The plan above is already committed.
        withSQLConf(SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "false") {
          // Without `checkToRDD`, so only the committed plan runs, not a newly planned one.
          QueryTest.checkAnswer(df, orderedIdJoinRows, checkToRDD = false)
          // Re-collected, because under AQE `executedPlan` only reaches the final plan's nodes
          // once the query has run.
          val executed =
            collectAllGroupPartitions(df.queryExecution.executedPlan)
              .filter(_.groupedPartitions.exists(_._2.size > 1))
          assert(executed.nonEmpty, "expected coalescing GroupPartitionsExec")
          executed.foreach { gp =>
            assert(gp.execute().isInstanceOf[SortedMergeCoalescedRDD[_]],
              "the planned k-way merge must not be dropped by a config change")
          }
        }
      }
    }
  }

  /**
   * The setup of the SPARK-60044 tests. Creates `items`, which reports no ordering, so the scan
   * derives [id, name] from its partition keys and drops the transform between them. The splits
   * are sorted by the full key, so within id 1 the 'bb' split comes before the 'aa' one. Returns a
   * window query that groups by id and orders by name. Under `kWayMergeWindowConfs` a k-way merge
   * delivers that ordering, so EnsureRequirements adds no SortExec. The query selects
   * `arrive_time`, so the transform's column stays in the scan output.
   */
  private def createKWayMergeWindowQuery(): String = {
    createTable(items, itemsColumns, Array(identity("id"), days("arrive_time"), identity("name")))
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'bb', 10.0, cast('2021-01-01' as timestamp)), " +
      "(1, 'aa', 20.0, cast('2022-01-01' as timestamp)), " +
      "(2, 'cc', 30.0, cast('2021-01-01' as timestamp))")
    s"""SELECT id, name, arrive_time, ROW_NUMBER() OVER (PARTITION BY id ORDER BY name) AS rn
       |FROM testcat.ns.$items
       |""".stripMargin
  }

  private val kWayMergeWindowConfs = Seq(
    SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
    SQLConf.V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED.key -> "true",
    SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "true")

  private val kWayMergeWindowRows = Seq(
    Row(1, "aa", Timestamp.valueOf("2022-01-01 00:00:00"), 1),
    Row(1, "bb", Timestamp.valueOf("2021-01-01 00:00:00"), 2),
    Row(2, "cc", Timestamp.valueOf("2021-01-01 00:00:00"), 1))

  test("SPARK-60044: a planned k-way merge keeps its ordering after a later config change") {
    // Turning partitionKeyOrdering off after planning empties the scan's ordering. The planned
    // merge must still merge by [id, name]. Otherwise the window numbers the rows of id 1 in split
    // order.
    //
    // Both AQE modes are covered, see the SPARK-59279 test above.
    val query = createKWayMergeWindowQuery()
    Seq(true, false).foreach { aqeEnabled =>
      val confs = (SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqeEnabled.toString) +:
        kWayMergeWindowConfs
      withSQLConf(confs: _*) {
        val df = sql(query)
        // Force the plan without executing it, so the k-way merge is decided under this config.
        val plan = df.queryExecution.executedPlan
        val merging = collectAllGroupPartitions(plan).filter(_.enableSortedMerge)
        assert(merging.length == 1, "expected one k-way merge")
        assert(merging.head.outputOrdering.map(_.child.sql) == Seq("id", "name"))
        assert(collect(plan) { case s: SortExec => s }.isEmpty,
          "the k-way merge satisfies the window's ordering, so no SortExec should be added")

        // Flip only the key ordering config. The plan above is already committed.
        withSQLConf(SQLConf.V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED.key -> "false") {
          assert(merging.head.child.outputOrdering.isEmpty,
            "test setup: the scan no longer derives an ordering from its keys")
          // Without `checkToRDD`, so only the committed plan runs, not a newly planned one.
          QueryTest.checkAnswer(df, kWayMergeWindowRows, checkToRDD = false)
          // Re-collected, because under AQE `executedPlan` only reaches the final plan's nodes
          // once the query has run.
          val executed = collectAllGroupPartitions(df.queryExecution.executedPlan)
          assert(executed.map(_.outputOrdering.map(_.child.sql)) == Seq(Seq("id", "name")),
            "the planned k-way merge must keep the ordering it was planned with")
        }
      }
    }
  }

  test("SPARK-60044: the debug() helper runs a planned k-way merge") {
    // Without AQE, `debug()` wraps every node of the executed plan in a `DebugExec`, including the
    // nodes under a merging `GroupPartitionsExec`. That wrapper must not stop the planned merge.
    import org.apache.spark.sql.execution.debug._
    val query = createKWayMergeWindowQuery()
    val confs = (SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") +: kWayMergeWindowConfs
    withSQLConf(confs: _*) {
      val df = sql(query)
      val plan = df.queryExecution.executedPlan
      assert(collectAllGroupPartitions(plan).exists(_.enableSortedMerge),
        "test setup: the plan has a k-way merge")
      df.debug()

      // `debug()` returns nothing, so the merge is also checked under a `DebugExec` child.
      val planned = collectAllGroupPartitions(plan).filter(_.enableSortedMerge).head
      val wrapped = planned.withNewChildren(Seq(DebugExec(planned.child)))
      assert(wrapped.execute().isInstanceOf[SortedMergeCoalescedRDD[_]])
    }
  }

  test("SPARK-46367: partition key alias in subquery projects KeyedPartitioning") {
    // A subquery that renames a partition key (id -> pk) creates a ProjectExec between the scan and
    // the join. This test verifies that KeyedPartitioning expressions are correctly projected
    // through aliases so that SPJ still works without a shuffle. Both sides have the same partition
    // key sequence so no GroupPartitionsExec is needed.
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 11.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 19.5, cast('2020-02-01' as timestamp))")

    val df = sql(
      s"""
         |${selectWithMergeJoinHint("sub", "p")}
         |sub.pk, p.price AS purchase_price
         |FROM (SELECT id AS pk FROM testcat.ns.$items) sub
         |JOIN testcat.ns.$purchases p
         |ON sub.pk = p.item_id
         |ORDER BY pk, purchase_price
         |""".stripMargin)

    val shuffles = collectShuffles(df.queryExecution.executedPlan)
    assert(shuffles.isEmpty, "should not add shuffle when partition key is aliased in subquery")

    checkAnswer(df, Seq(Row(1, 42.0f), Row(2, 11.0f), Row(3, 19.5f)))
  }

  test("SPARK-46367: narrowing projection requires allowKeysSubsetOfPartitionKeys") {
    // items is partitioned by (id, name). The subquery projects away 'name', narrowing
    // KeyedPartitioning([id, name]) -> KeyedPartitioning([id]) with isCollapsed=true.
    // Because id=1 maps to two original partitions ("aa" and "bb"), isGrouped=false.
    // GroupPartitionsExec would merge them, carrying the same skew risk as subset partition
    // keys -- so SPJ requires allowKeysSubsetOfPartitionKeys to be enabled.
    val items_partitions = Array(identity("id"), identity("name"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      s"(1, 'bb', 41.0, cast('2020-01-01' as timestamp)), " +
      s"(2, 'cc', 10.0, cast('2020-01-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
      s"(2, 11.0, cast('2020-01-01' as timestamp))")

    Seq(true, false).foreach { allowSubset =>
      withSQLConf(
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key ->
          allowSubset.toString) {

        val df = sql(
          s"""
             |${selectWithMergeJoinHint("sub", "p")}
             |sub.id, p.price AS purchase_price
             |FROM (SELECT id FROM testcat.ns.$items WHERE name >= 'aa') sub
             |JOIN testcat.ns.$purchases p
             |ON sub.id = p.item_id
             |ORDER BY sub.id, purchase_price
             |""".stripMargin)

        val shuffles = collectShuffles(df.queryExecution.executedPlan)
        if (allowSubset) {
          assert(shuffles.isEmpty, "SPJ should be triggered with config enabled")
        } else {
          assert(shuffles.nonEmpty, "SPJ should not be triggered without config")
        }

        checkAnswer(df, Seq(Row(1, 42.0f), Row(1, 42.0f), Row(2, 11.0f)))
      }
    }
  }

  test("SPARK-46367: narrowing projection with distinct projected keys does not require " +
      "allowKeysSubsetOfPartitionKeys") {
    // items is partitioned by (id, name) but each id value is unique, so projecting away 'name'
    // produces KeyedPartitioning([id]) with isGrouped=true and isCollapsed=false. No two original
    // partitions share the same projected key, so the projection lost no distinct key and
    // GroupPartitionsExec would merge nothing. There is no skew risk, so SPJ works without config.
    val items_partitions = Array(identity("id"), identity("name"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 11.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 19.5, cast('2020-02-01' as timestamp))")

    withSQLConf(
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "false") {
      val df = sql(
        s"""
           |${selectWithMergeJoinHint("sub", "p")}
           |sub.id, p.price AS purchase_price
           |FROM (SELECT id FROM testcat.ns.$items WHERE name >= 'aa') sub
           |JOIN testcat.ns.$purchases p
           |ON sub.id = p.item_id
           |ORDER BY sub.id, purchase_price
           |""".stripMargin)

      val shuffles = collectShuffles(df.queryExecution.executedPlan)
      assert(shuffles.isEmpty,
        "should not add shuffle: the projected KP stays grouped, so there is no skew risk")

      checkAnswer(df, Seq(Row(1, 42.0f), Row(2, 11.0f), Row(3, 19.5f)))
    }
  }

  test("SPARK-46367: aggregate with GROUP BY subset of partition keys uses GroupPartitionsExec " +
      "with allowKeysSubsetOfPartitionKeys") {
    // Table partitioned by (id, name): id=1 maps to two distinct partition keys (1,'aa') and
    // (1,'bb'). The partial HashAggregate (a PartitioningPreservingUnaryExecNode) projects away
    // 'name', collapsing KP([id,name]) to KP([id], isCollapsed=true, isGrouped=false).
    // By default a shuffle is required; with allowKeysSubsetOfPartitionKeys enabled,
    // EnsureRequirements inserts GroupPartitionsExec to coalesce both id=1 partitions so the final
    // aggregate sees all id=1 partial results in one task -- correct and shuffle-free.
    val items_partitions = Array(identity("id"), identity("name"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      s"(1, 'bb', 41.0, cast('2020-01-01' as timestamp)), " +
      s"(2, 'cc', 10.0, cast('2020-01-01' as timestamp))")

    // Use MAX(name) so that 'name' stays in the scan output and is not column-pruned away.
    // Without it, V2ScanPartitioningAndOrdering drops KP([id,name]) when 'name' is absent
    // from the output, making the scan report UnknownPartitioning and always shuffling for
    // a different reason -- which would mask the narrowing behaviour we are testing here.
    val query =
      s"SELECT id, MAX(name) AS max_name, COUNT(*) AS cnt FROM testcat.ns.$items GROUP BY id"
    val expected = Seq(Row(1L, "bb", 2L), Row(2L, "cc", 1L))

    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val df = sql(query)
      checkAnswer(df, expected)
      assert(collectAllShuffles(df.queryExecution.executedPlan).nonEmpty,
        "shuffle required: KP([id,name]) does not satisfy ClusteredDistribution([id])")

      withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
        val subsetDf = sql(query)
        checkAnswer(subsetDf, expected)
        assert(collectAllGroupPartitions(subsetDf.queryExecution.executedPlan).nonEmpty,
          "GroupPartitionsExec expected to coalesce partitions sharing the narrowed key [id]")
      }
    }
  }

  test("SPARK-46367: window with PARTITION BY subset of partition keys uses GroupPartitionsExec " +
      "with allowKeysSubsetOfPartitionKeys") {
    // Same narrowing mechanism as the aggregate test: the partial HashAggregate (a
    // PartitioningPreservingUnaryExecNode) for the inner GROUP BY id, price projects away 'name',
    // collapsing KP([id,name]) to KP([id], isCollapsed=true, isGrouped=false). With
    // allowKeysSubsetOfPartitionKeys enabled, EnsureRequirements inserts GroupPartitionsExec to
    // coalesce both id=1 partitions for the final aggregate. The window PARTITION BY id then sees
    // KP([id], isGrouped=true) from the aggregate output and needs no further exchange.
    //
    // MAX(name) in the subquery keeps 'name' in the scan output so that
    // V2ScanPartitioningAndOrdering does not drop the KP before PartitioningPreservingUnaryExecNode
    // narrowing can happen.
    val items_partitions = Array(identity("id"), identity("name"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      s"(1, 'aa', 10.0, cast('2020-01-01' as timestamp)), " +
      s"(1, 'bb', 20.0, cast('2020-01-01' as timestamp)), " +
      s"(2, 'cc', 30.0, cast('2020-01-01' as timestamp))")

    val query =
      s"""SELECT id, SUM(price) OVER (PARTITION BY id ORDER BY price) AS running_sum, max_name
         |FROM (SELECT id, MAX(name) AS max_name, price FROM testcat.ns.$items GROUP BY id, price)
         |""".stripMargin
    val expected = Seq(Row(1L, 10.0, "aa"), Row(1L, 30.0, "bb"), Row(2L, 30.0, "cc"))

    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val df = sql(query)
      checkAnswer(df, expected)
      assert(collectAllShuffles(df.queryExecution.executedPlan).nonEmpty,
        "shuffle required: KP([id,name]) does not satisfy ClusteredDistribution([id])")

      withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
        val subsetDf = sql(query)
        checkAnswer(subsetDf, expected)
        assert(collectAllGroupPartitions(subsetDf.queryExecution.executedPlan).nonEmpty,
          "GroupPartitionsExec expected to coalesce partitions sharing the narrowed key [id]")
      }
    }
  }

  test("SPARK-50593: cross-function truncate vs bucket should NOT trigger SPJ") {
    val partitions1 = Array(
      Expressions.apply("truncate", Expressions.column("data"), Expressions.literal(3))
    )
    val partitions2 = Array(
      Expressions.bucket(4, "data")
    )

    createTable("trunc_cross1", columns, partitions1)
    sql("INSERT INTO testcat.ns.trunc_cross1 VALUES " +
      "(0, 'aaa', CAST('2022-01-01' AS timestamp)), " +
      "(1, 'bbb', CAST('2021-01-01' AS timestamp))")

    createTable("trunc_cross2", columns2, partitions2)
    sql("INSERT INTO testcat.ns.trunc_cross2 VALUES " +
      "(1, 5, 'aaa'), " +
      "(5, 10, 'bbb')")

    withSQLConf(
      SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {

      val df = sql(
        s"""
           |${selectWithMergeJoinHint("trunc_cross1", "trunc_cross2")}
           |trunc_cross1.id, trunc_cross2.store_id
           |FROM testcat.ns.trunc_cross1 JOIN testcat.ns.trunc_cross2
           |ON trunc_cross1.data = trunc_cross2.data
           |ORDER BY trunc_cross1.id
           |""".stripMargin)

      // Different functions (truncate vs bucket) are not mutually reducible, so a shuffle
      // must still be planned.
      val shuffles = collectShuffles(df.queryExecution.executedPlan)
      assert(shuffles.nonEmpty,
        "truncate vs bucket are not compatible - a shuffle should be present, " +
          "but none was planned")
      checkAnswer(df, Seq(Row(0, 1), Row(1, 5)))
    }
  }

  test("SPARK-50593: a bucket paired with a parameterless function keeps the reduce onto it") {
    // `flip_low_bit`'s keys reduce onto the bucket's, as its `reducer(ReducibleFunction)` says, and
    // the bucket's returns null, so both sides join without a shuffle, in either order.
    withFunction(UnboundLegacyBucketFunction, FlipLowBitOntoBucketFunction) {
      val cols = Array(Column.create("id", LongType))
      createTable("b4", cols, Array(bucket(4, "id")))
      createTable("fl", cols, Array(Expressions.apply("flip_low_bit", Expressions.column("id"))))
      Seq("b4", "fl").foreach { t =>
        sql(s"INSERT INTO testcat.ns.$t VALUES " + (0 until 12).map(i => s"($i)").mkString(", "))
      }
      withReducingJoinConfs {
        for ((left, right) <- Seq("b4" -> "fl", "fl" -> "b4"); aqe <- Seq("false", "true")) {
          withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
            val df = sql(
              s"""${selectWithMergeJoinHint(left, right)}
                 |$left.id FROM testcat.ns.$left JOIN testcat.ns.$right ON $left.id = $right.id
                 |""".stripMargin)
            checkAnswer(df, (0 until 12).map(i => Row(i.toLong)))
            val plan = stripAQEPlan(df.queryExecution.executedPlan)
            assert(collectAllShuffles(plan).isEmpty, s"$left, $right, AQE $aqe:\n$plan")
          }
        }
      }
    }
  }

  test("SPARK-50593: layouts over expressions that differ only in a signed zero are not paired") {
    // Each broadcast join expands its scan's layout over `CAST(... / a AS STRING)`, one over 0.0D
    // and one over -0.0D, which put a row under different keys: `0.0` and `-0.0` swap between
    // them. Paired, the outer join would read the wrong partitions and lose both rows. Over the
    // same literal on both sides, the layouts still pair with no shuffle.
    val cols = Array(Column.create("k", StringType), Column.create("id", IntegerType))
    val layouts = Seq(
      "bucket" -> bucket(8, "k"),
      "truncate" -> Expressions.apply("truncate", Expressions.column("k"), Expressions.literal(3)))
    for ((kind, layout) <- layouts; side <- Seq("l1", "r1", "s1", "t1")) {
      createTable(s"${side}_$kind", cols, Array(layout))
      val keys = if (side == "l1" || side == "r1") {
        "('0.0', 1), ('-0.0', 2)"
      } else {
        "('2.0', 1), ('-2.0', 2)"
      }
      sql(s"INSERT INTO testcat.ns.${side}_$kind VALUES $keys")
    }
    Seq("l2", "r2").foreach { table =>
      createTable(table, Array(Column.create("a", IntegerType)), Array.empty)
      sql(s"INSERT INTO testcat.ns.$table VALUES (1), (-1)")
    }
    def joined(left: String, leftKey: String, right: String, rightKey: String): DataFrame = sql(
      s"""SELECT /*+ SHUFFLE_MERGE(R) */ L.a, L.id, R.id FROM
         |(SELECT /*+ BROADCAST(l2) */ l2.a, t.id FROM testcat.ns.$left t
         |  JOIN testcat.ns.l2 l2 ON t.k = CAST($leftKey AS STRING)) L
         |JOIN
         |(SELECT /*+ BROADCAST(r2) */ r2.a, t.id FROM testcat.ns.$right t
         |  JOIN testcat.ns.r2 r2 ON t.k = CAST($rightKey AS STRING)) R
         |ON L.a = R.a""".stripMargin)
    for ((kind, _) <- layouts; aqe <- Seq("false", "true")) {
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
        val zeros = joined(s"l1_$kind", "0.0D / l2.a", s"r1_$kind", "-0.0D / r2.a")
        checkAnswer(zeros, Seq(Row(1, 1, 2), Row(-1, 2, 1)))
        assert(collectAllShuffles(stripAQEPlan(zeros.queryExecution.executedPlan)).size == 2,
          s"$kind, AQE $aqe")
        val same = joined(s"s1_$kind", "2.0D * l2.a", s"t1_$kind", "2.0D * r2.a")
        checkAnswer(same, Seq(Row(1, 1, 1), Row(-1, 2, 2)))
        assert(collectAllShuffles(stripAQEPlan(same.queryExecution.executedPlan)).isEmpty,
          s"$kind, AQE $aqe")
      }
    }
  }

  test("SPARK-50593: a truncate scan keeps SPJ through an alias of its column and a constant " +
      "of its width") {
    // `2 AS w` has the width's value, so an alias projection that mapped the width to `w` would
    // put `w` in the width's place, which `TransformExpression` refuses, failing planning.
    // FoldablePropagation would move the constant above the join, so it is excluded.
    val partitions = Array(
      Expressions.apply("truncate", Expressions.column("data"), Expressions.literal(2)))
    Seq("ta", "tb").foreach { table =>
      createTable(table, columns, partitions)
      sql(s"INSERT INTO testcat.ns.$table VALUES " +
        "(0, 'apple', CAST('2022-01-01' AS timestamp)), " +
        "(1, 'applx', CAST('2021-01-01' AS timestamp)), " +
        "(2, 'banana', CAST('2020-01-01' AS timestamp))")
    }
    withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
        "org.apache.spark.sql.catalyst.optimizer.FoldablePropagation") {
      val df = sql(
        s"""${selectWithMergeJoinHint("a", "b")}
           |a.d, a.w, a.id, b.id AS right_id
           |FROM (SELECT data AS d, 2 AS w, id FROM testcat.ns.ta) a
           |JOIN testcat.ns.tb b ON a.d = b.data
           |""".stripMargin)
      checkAnswer(df,
        Seq(Row("apple", 2, 0, 0), Row("applx", 2, 1, 1), Row("banana", 2, 2, 2)))
      val plan = stripAQEPlan(df.queryExecution.executedPlan)
      assert(collectAllShuffles(plan).isEmpty, plan)
      // The projection that creates the aliases, not the join's output above it.
      val projected = collect(plan) {
        case p: ProjectExec if p.projectList.collect { case a: Alias => a.name }.contains("w") => p
      }
      assert(projected.size == 1, plan)
      val layouts = PartitioningCollection.flatten(projected.head.outputPartitioning)
        .collect { case k: KeyedPartitioning => k.expressions }
      assert(layouts.nonEmpty, plan)
      layouts.foreach {
        case Seq(t: TransformExpression) =>
          assert(t.literalParameters == Seq(Literal(2)), t)
          assert(t.references.map(_.name).toSeq == Seq("d"), t)
        case other => fail(s"Expected one transform, got $other")
      }
    }
  }

  test("SPARK-50593: truncate(3) vs truncate(5) triggers SPJ via width reducer") {
    // Exercises the Literal[]-based reducer path end-to-end: truncate widths 3 and 5
    // are mutually reducible (reduce the larger to the smaller), so SPJ must avoid the shuffle.
    // `apple` and `applx` differ at width 5 and share a width-3 prefix, so the reduce also has to
    // merge their two partitions into one.
    val table1 = "trunc_three"
    val table2 = "trunc_five"

    val partitions1 = Array(
      Expressions.apply("truncate", Expressions.column("data"), Expressions.literal(3)))
    val partitions2 = Array(
      Expressions.apply("truncate", Expressions.column("data"), Expressions.literal(5)))

    createTable(table1, columns, partitions1)
    sql(s"INSERT INTO testcat.ns.$table1 VALUES " +
      "(0, 'apple', CAST('2022-01-01' AS timestamp)), " +
      "(1, 'applx', CAST('2021-01-01' AS timestamp)), " +
      "(2, 'banana', CAST('2020-01-01' AS timestamp))")

    createTable(table2, columns, partitions2)
    sql(s"INSERT INTO testcat.ns.$table2 VALUES " +
      "(10, 'apple', CAST('2022-01-01' AS timestamp)), " +
      "(20, 'applx', CAST('2021-01-01' AS timestamp)), " +
      "(30, 'banana', CAST('2020-01-01' AS timestamp))")

    withSQLConf(
      SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {

      val df = sql(
        s"""
           |${selectWithMergeJoinHint(table1, table2)}
           |$table1.id AS left_id, $table2.id AS right_id
           |FROM testcat.ns.$table1 JOIN testcat.ns.$table2
           |ON $table1.data = $table2.data
           |ORDER BY $table1.id
           |""".stripMargin)

      val shuffles = collectShuffles(df.queryExecution.executedPlan)
      assert(shuffles.isEmpty,
        "truncate(3) vs truncate(5) should avoid shuffle via the width reducer, " +
          "but a shuffle was planned")
      checkAnswer(df, Seq(Row(0, 10), Row(1, 20), Row(2, 30)))
      // Both sides group onto `app` and `ban`, the width-5 side by reducing its three keys.
      val plan = stripAQEPlan(df.queryExecution.executedPlan)
      val groups = collectGroupPartitions(plan)
      assert(groups.size == 2 && groups.forall(_.outputPartitioning.numPartitions == 2), plan)
      assert(groups.count(_.reducers.exists(_.exists(_.isDefined))) == 1, plan)
    }
  }

  // A table partitioned by `truncate(id, width)` over the int `id`, with ids 0 to 23,
  // `Int.MinValue`, whose truncated key wraps around for a width that is not a power of 2, and a
  // null.
  private def createIntTruncateTable(name: String, width: Int): Unit = {
    createTable(name, columns,
      Array(Expressions.apply("truncate", Expressions.column("id"), Expressions.literal(width))))
    val rows = (intTruncateIds :+ Int.MinValue).map(i =>
      s"($i, 'v$i', CAST('2022-01-01' AS timestamp))") :+
      "(null, 'null', CAST('2022-01-01' AS timestamp))"
    sql(s"INSERT INTO testcat.ns.$name VALUES ${rows.mkString(", ")}")
  }

  private val intTruncateIds = 0 until 24

  private def joinOnId(left: String, right: String): DataFrame = sql(
    s"""
       |${selectWithMergeJoinHint(left, right)}
       |$left.id FROM testcat.ns.$left JOIN testcat.ns.$right ON $left.id = $right.id
       |""".stripMargin)

  test("SPARK-50593: integer truncate widths that both reduce join without a shuffle") {
    // truncate(4) and truncate(6) both reduce onto their lcm, 12, so the two sides end up in a key
    // space neither transform describes, which is what reducedTogetherWith records.
    createIntTruncateTable("it4", 4)
    createIntTruncateTable("it6", 6)
    withReducingJoinConfs {
      val df = joinOnId("it4", "it6")
      assert(collectShuffles(df.queryExecution.executedPlan).isEmpty)
      checkAnswer(df, (intTruncateIds :+ Int.MinValue).map(Row(_)))
    }
  }

  test("SPARK-50593: a join above a both-sides integer truncate reduce is correct") {
    // The output of truncate(4) against truncate(6) carries the reduced key space; joining it with
    // truncate(8) must pair the right partitions whether or not it shuffles.
    createIntTruncateTable("it4", 4)
    createIntTruncateTable("it6", 6)
    createIntTruncateTable("it8", 8)
    withReducingJoinConfs {
      val df = sql(
        s"""
           |SELECT /*+ MERGE(it4, it6, it8) */ it4.id FROM testcat.ns.it4
           |JOIN testcat.ns.it6 ON it4.id = it6.id
           |JOIN testcat.ns.it8 ON it4.id = it8.id
           |""".stripMargin)
      checkAnswer(df, (intTruncateIds :+ Int.MinValue).map(Row(_)))
    }
  }

  test("SPARK-50593: an identity side reduces onto integer truncate without a shuffle") {
    createTable("iid", columns, Array(Expressions.identity("id")))
    val rows = (0 until 24).map(i => s"($i, 'v$i', CAST('2022-01-01' AS timestamp))")
    sql(s"INSERT INTO testcat.ns.iid VALUES ${rows.mkString(", ")}")
    createIntTruncateTable("it4", 4)
    withReducingJoinConfs {
      val df = joinOnId("iid", "it4")
      assert(collectShuffles(df.queryExecution.executedPlan).isEmpty)
      checkAnswer(df, (0 until 24).map(Row(_)))
    }
  }

  test("SPARK-50593: an unpartitioned side is shuffled onto integer truncate") {
    createIntTruncateTable("it6", 6)
    createTable("plain", columns, Array.empty)
    // Null ids among the shuffled rows: the shuffle evaluates truncate on each of them.
    val rows = (0 until 24).flatMap { i =>
      Seq(s"($i, 'v$i', CAST('2022-01-01' AS timestamp))",
        s"(null, 'n$i', CAST('2022-01-01' AS timestamp))")
    }
    sql(s"INSERT INTO testcat.ns.plain VALUES ${rows.mkString(", ")}")
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      val df = joinOnId("it6", "plain")
      assert(collectShuffles(df.queryExecution.executedPlan).size == 1)
      checkAnswer(df, (0 until 24).map(Row(_)))
    }
  }

  test("SPARK-50593: a sorted bucket with no sort columns resolves as a bucket") {
    // The catalog registers `bucket` only. A sort-free `sorted_bucket` is the same partitioning,
    // so it must resolve to that function and pair with a `bucket` table without a shuffle.
    val sortFree = SortedBucketTransform(
      LogicalExpressions.literal(4, IntegerType), Seq(FieldReference("id")))
    createTable("sb_sorted", columns, Array(sortFree))
    sql("INSERT INTO testcat.ns.sb_sorted VALUES " +
      "(1, 'a', CAST('2022-01-01' AS timestamp)), (5, 'b', CAST('2022-01-01' AS timestamp))")
    createTable("sb_plain", columns, Array(bucket(4, "id")))
    sql("INSERT INTO testcat.ns.sb_plain VALUES " +
      "(1, 'c', CAST('2022-01-01' AS timestamp)), (5, 'd', CAST('2022-01-01' AS timestamp))")
    val df = sql(
      s"""
         |${selectWithMergeJoinHint("sb_sorted", "sb_plain")}
         |sb_sorted.id FROM testcat.ns.sb_sorted JOIN testcat.ns.sb_plain
         |ON sb_sorted.id = sb_plain.id
         |""".stripMargin)
    assert(collectShuffles(df.queryExecution.executedPlan).isEmpty)
    checkAnswer(df, Seq(Row(1), Row(5)))
  }

  test("SPARK-50593: the integer truncate test function refuses a grid wider than an int") {
    // 65536 and 65537 are coprime, so their common grid does not fit an int; wrapping it would
    // hand Spark a negative width.
    val a = attr("id")
    val wide = TransformExpression(IntegerTruncateFunction, Seq(a, Literal(65536)), BitSet(1))
    val wider = TransformExpression(IntegerTruncateFunction, Seq(a, Literal(65537)), BitSet(1))
    assert(wide.pairReducers(wider) == ((None, None)))
    val narrow = TransformExpression(IntegerTruncateFunction, Seq(a, Literal(4)), BitSet(1))
    val narrower = TransformExpression(IntegerTruncateFunction, Seq(a, Literal(6)), BitSet(1))
    assert(narrow.pairReducers(narrower) == ((Some(IntTruncateReducer(12, 4)),
      Some(IntTruncateReducer(12, 6)))))
  }

  test("SPARK-50593: the truncate test functions take a null key") {
    // A one-side shuffle onto a truncate layout evaluates the function on every row of the
    // shuffled side, and an outer join before it gives those rows null keys.
    val nullKey = TransformExpression(TruncateFunction,
      Seq(Literal(null, StringType), Literal(3)), BitSet(0, 1))
    assert(nullKey.eval(InternalRow.empty) == null)
    assert(TruncateReducer(2).reduce(null) == null)
    // The integer one is called with one reused row, so a null right after a value must not read
    // as that value.
    val intTruncate = TransformExpression(IntegerTruncateFunction,
      Seq(org.apache.spark.sql.catalyst.expressions.BoundReference(0, IntegerType, nullable = true),
        Literal(4)), BitSet(1))
    assert(intTruncate.eval(InternalRow(7)) == 4)
    assert(intTruncate.eval(InternalRow(null)) == null)
    assert(IntTruncateReducer(4, 2).reduce(null) == null)
  }

  test("SPARK-50593: an aggregate and a window over a truncate scan do not shuffle") {
    createTable("ta", columns, Array(Expressions.apply("truncate", Expressions.column("data"),
      Expressions.literal(3))))
    sql("INSERT INTO testcat.ns.ta VALUES (1, 'aaa1', CAST('2022-01-01' AS timestamp)), " +
      "(2, 'aaa2', CAST('2022-01-01' AS timestamp)), (3, 'bbb3', CAST('2022-01-01' AS timestamp))")
    Seq("false", "true").foreach { aqe =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
        val agg = sql("SELECT data, count(*) FROM testcat.ns.ta GROUP BY data")
        checkAnswer(agg, Seq(Row("aaa1", 1L), Row("aaa2", 1L), Row("bbb3", 1L)))
        assert(collectAllShuffles(agg.queryExecution.executedPlan).isEmpty, s"AQE $aqe")
        // One partition per partition key: "aaa" and "bbb".
        assert(agg.queryExecution.toRdd.getNumPartitions == 2, s"AQE $aqe")
        val window = sql("SELECT id, row_number() OVER (PARTITION BY data ORDER BY id) " +
          "FROM testcat.ns.ta")
        checkAnswer(window, Seq(Row(1, 1), Row(2, 1), Row(3, 1)))
        assert(collectAllShuffles(window.queryExecution.executedPlan).isEmpty, s"AQE $aqe")
        assert(window.queryExecution.toRdd.getNumPartitions == 2, s"AQE $aqe")
      }
    }
  }

  test("SPARK-50593: identical truncate widths trigger SPJ under the default config") {
    val table1 = "trunc_same_a"
    val table2 = "trunc_same_b"
    val partitions = Array(
      Expressions.apply("truncate", Expressions.column("data"), Expressions.literal(3)))

    createTable(table1, columns, partitions)
    sql(s"INSERT INTO testcat.ns.$table1 VALUES " +
      "(0, 'apple', CAST('2022-01-01' AS timestamp)), " +
      "(1, 'grape', CAST('2021-01-01' AS timestamp)), " +
      "(2, 'orange', CAST('2020-01-01' AS timestamp))")

    createTable(table2, columns, partitions)
    sql(s"INSERT INTO testcat.ns.$table2 VALUES " +
      "(10, 'apple', CAST('2022-01-01' AS timestamp)), " +
      "(20, 'grape', CAST('2021-01-01' AS timestamp)), " +
      "(30, 'orange', CAST('2020-01-01' AS timestamp))")

    // No withSQLConf: identical widths are the same transform, so this has to work on the
    // default config, where allowCompatibleTransforms is off.
    val df = sql(
      s"""
         |${selectWithMergeJoinHint(table1, table2)}
         |$table1.id AS left_id, $table2.id AS right_id
         |FROM testcat.ns.$table1 JOIN testcat.ns.$table2
         |ON $table1.data = $table2.data
         |ORDER BY $table1.id
         |""".stripMargin)

    assert(collectShuffles(df.queryExecution.executedPlan).isEmpty,
      "identical truncate widths are the same function, so no shuffle is needed")
    checkAnswer(df, Seq(Row(0, 10), Row(1, 20), Row(2, 30)))
  }

  test("SPARK-50593: existing bucket SPJ still works with Literal[] API") {
    // Exercises the Literal[]-based reducer path end-to-end: bucket(4) and
    // bucket(2) differ, so SPJ can only avoid the shuffle if BucketFunction's reducer
    // (implemented via Literal[] params) correctly returns a GCD-based Reducer.
    // BucketFunction overrides only the new API, which the dispatch tries first, so no fallback to
    // the deprecated overload is involved.
    val table1 = "bucket_compat1"
    val table2 = "bucket_compat2"

    val partitions1 = Array(Expressions.bucket(4, "id"))
    val partitions2 = Array(Expressions.bucket(2, "store_id"))

    createTable(table1, columns, partitions1)
    sql(s"INSERT INTO testcat.ns.$table1 VALUES " +
      "(0, 'aaa', CAST('2022-01-01' AS timestamp)), " +
      "(1, 'bbb', CAST('2021-01-01' AS timestamp)), " +
      "(2, 'ccc', CAST('2020-01-01' AS timestamp)), " +
      "(3, 'ddd', CAST('2019-01-01' AS timestamp))")

    createTable(table2, columns2, partitions2)
    sql(s"INSERT INTO testcat.ns.$table2 VALUES " +
      "(0, 5, 'aaa'), " +
      "(1, 10, 'bbb'), " +
      "(2, 15, 'ccc'), " +
      "(3, 20, 'ddd')")

    withSQLConf(
      SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      val df = sql(
        s"""
           |${selectWithMergeJoinHint(table1, table2)}
           |$table1.id, $table2.store_id
           |FROM testcat.ns.$table1 JOIN testcat.ns.$table2
           |ON $table1.id = $table2.store_id
           |ORDER BY $table1.id
           |""".stripMargin)

      val shuffles = collectShuffles(df.queryExecution.executedPlan)
      assert(shuffles.isEmpty,
        "bucket(4) vs bucket(2) should avoid shuffle via the GCD reducer, " +
          "but a shuffle was planned")
      checkAnswer(df, Seq(Row(0, 0), Row(1, 1), Row(2, 2), Row(3, 3)))
    }
  }

  test("SPARK-50593: bucket(4) vs bucket(3) - no common divisor, must shuffle") {
    // GCD(4, 3) = 1 -- BucketFunction.reducer returns null. Spark must NOT enable SPJ.
    // Regression guard: a buggy null-handling in TransformExpression's reducer dispatch (e.g.,
    // Some(...) instead of Option(...)) would treat null as Some(null),
    // enable SPJ, and produce wrong join results for incompatible bucket layouts.
    val table1 = "bucket_gcd1_a"
    val table2 = "bucket_gcd1_b"

    val partitions1 = Array(Expressions.bucket(4, "id"))
    val partitions2 = Array(Expressions.bucket(3, "store_id"))

    createTable(table1, columns, partitions1)
    sql(s"INSERT INTO testcat.ns.$table1 VALUES " +
      "(0, 'aaa', CAST('2022-01-01' AS timestamp)), " +
      "(1, 'bbb', CAST('2021-01-01' AS timestamp)), " +
      "(2, 'ccc', CAST('2020-01-01' AS timestamp))")

    createTable(table2, columns2, partitions2)
    sql(s"INSERT INTO testcat.ns.$table2 VALUES " +
      "(0, 5, 'aaa'), " +
      "(1, 10, 'bbb'), " +
      "(2, 15, 'ccc')")

    withSQLConf(
      SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      val df = sql(
        s"""
           |${selectWithMergeJoinHint(table1, table2)}
           |$table1.id, $table2.store_id
           |FROM testcat.ns.$table1 JOIN testcat.ns.$table2
           |ON $table1.id = $table2.store_id
           |ORDER BY $table1.id
           |""".stripMargin)

      val shuffles = collectShuffles(df.queryExecution.executedPlan)
      assert(shuffles.nonEmpty,
        "bucket(4) vs bucket(3) have no common divisor (GCD=1), so the reducer " +
          "returns null. SPJ must NOT be enabled; a shuffle is required.")
      checkAnswer(df, Seq(Row(0, 0), Row(1, 1), Row(2, 2)))
    }
  }

  test("SPARK-50593: isSameFunction is a structural per-position walk, not a literal bag") {
    import org.apache.spark.sql.catalyst.expressions.{Add, Expression, GetStructField}
    val a = attr("a")
    val b = attr("b")
    def bucket(n: Int, e: Expression): TransformExpression =
      bucketTransform(BucketFunction, n, e)
    def years(e: Expression): TransformExpression = TransformExpression(
      YearsFunction, Seq(e), BitSet.empty)
    def days(e: Expression): TransformExpression = TransformExpression(
      DaysFunction, Seq(e), BitSet.empty)

    // Column identity is ignored -- it is reconciled separately, via keyPositions.
    assert(bucket(4, a).isSameFunction(bucket(4, b)))
    assert(!bucket(4, a).isSameFunction(bucket(2, b)))

    // Nested transforms are compared recursively, although both literal lists here are [4].
    // supportsExpressions rejects nested shapes for SPJ, but isCompatible and ValidateRequirements
    // consult identity too.
    assert(!bucket(4, years(a)).isSameFunction(bucket(4, days(a))),
      "a different nested transform is a different function")
    assert(bucket(4, years(a)).isSameFunction(bucket(4, years(b))),
      "the same nested transform over a different column is still the same function")
    assert(!bucket(4, years(a)).isSameFunction(bucket(2, years(a))), "the literal still matters")

    // An expression argument is compared by its shape, the same rule the join's pairing uses.
    val ra = AttributeReference("a", IntegerType)()
    val rb = AttributeReference("b", IntegerType)()
    val add = bucket(4, Add(ra, Literal(1)))
    assert(add.isSameFunction(bucket(4, Add(rb, Literal(1)))), "the same shape over another column")
    assert(!add.isSameFunction(bucket(4, ra)), "an expression is not a bare column")

    // A struct field is an expression over one column, so it is compared by its shape: the same
    // field of another struct column of the same type is the same function, the struct itself is
    // not.
    val structType = StructType(Seq(StructField("f", IntegerType)))
    val s = AttributeReference("s", structType)()
    val t = AttributeReference("t", structType)()
    assert(bucket(4, GetStructField(s, 0)).isSameFunction(bucket(4, GetStructField(t, 0))))
    assert(!bucket(4, GetStructField(s, 0)).isSameFunction(bucket(4, s)))
  }

  test("SPARK-50593: generalized identity is strictly more discriminating than " +
      "bucket-only identity") {
    // Identity must separate truncate widths, and still separate everything a bucket count alone
    // separated.
    val a = attr("a")
    import org.apache.spark.sql.catalyst.expressions.Expression
    def truncate(e: Expression, width: Int): TransformExpression =
      TransformExpression(TruncateFunction, Seq(e, Literal(width)), BitSet(1))
    def bucket(n: Int, e: Expression): TransformExpression =
      bucketTransform(BucketFunction, n, e)

    // Truncate widths are distinguished.
    assert(!truncate(a, 3).isSameFunction(truncate(a, 5)))
    assert(truncate(a, 3).isSameFunction(truncate(a, 3)))

    // Bucket counts and function names are still distinguished, and the column is still ignored.
    assert(bucket(4, a).isSameFunction(bucket(4, attr("b"))), "bucket count equal, column ignored")
    assert(!bucket(4, a).isSameFunction(bucket(8, a)), "bucket count differs")
    assert(!TransformExpression(DaysFunction, Seq(a), BitSet.empty).isSameFunction(
      TransformExpression(YearsFunction, Seq(a), BitSet.empty)), "different function name")
  }

  test("SPARK-50593: supportsExpressions admits flat parameterized transforms, " +
      "rejects nested and non-reference slots") {
    import org.apache.spark.sql.catalyst.expressions.{Add, Expression}
    val a = AttributeReference("a", IntegerType)()
    val b = AttributeReference("b", IntegerType)()
    def bucket(n: Int, e: Expression): TransformExpression =
      bucketTransform(BucketFunction, n, e)

    // Flat parameterized transform over a bare column -> admitted (one column argument, a column).
    assert(physical.KeyedPartitioning.supportsExpressions(Seq(bucket(4, a))))
    // Bare identity column -> admitted.
    assert(physical.KeyedPartitioning.supportsExpressions(Seq(a)))

    // Nested transform -> rejected: the column argument is a transform, not a column reference.
    // SPJ reasons about a transform via its function and literal params alone, which is unsound
    // when the remaining argument is itself a transform.
    val nested = bucket(4, TransformExpression(YearsFunction, Seq(a), BitSet.empty))
    assert(!physical.KeyedPartitioning.supportsExpressions(Seq(nested)))

    // Value-changing slot (a + 1) -> rejected: not a plain column reference.
    assert(!physical.KeyedPartitioning.supportsExpressions(Seq(bucket(4, Add(a, Literal(1))))))

    // Two column arguments -> rejected: a partition expression must map to exactly one
    // clustering column (the positional keyPositions model needs a single column per transform).
    assert(!physical.KeyedPartitioning.supportsExpressions(
      Seq(TransformExpression(BucketFunction, Seq(Literal(4), a, b), BitSet(0)))))

    // The shape is asked before the type, so a refused shape does not call `resultType()`, and a
    // function whose result type cannot be read does not fail a scan it does not partition.
    val unreadable = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, IntegerType, IntegerType)
      override def resultType(): DataType = throw new IllegalStateException("not asked")
      override def name(): String = "unreadable"
      override def canonicalName(): String = name()
    }
    assert(!physical.KeyedPartitioning.supportsExpressions(
      Seq(TransformExpression(unreadable, Seq(Literal(4), a, b), BitSet(0)))))
  }

  test("SPARK-50593: integer truncate is reducible via lcm (generalized reducer, non-bucket)") {
    // A second reducible transform exercising the generalized Literal[] reducer API with reducer
    // math distinct from bucket (GCD) and string truncate (prefix-min): integer truncate snaps to
    // a coarser grid, so truncate(v, W1) and truncate(v, W2) reduce onto multiples of lcm(W1, W2).
    import org.apache.spark.sql.catalyst.expressions.Expression
    val id = attr("id")
    def itrunc(e: Expression, w: Int): TransformExpression =
      TransformExpression(IntegerTruncateFunction, Seq(e, Literal(w)), BitSet(1))

    // Same width -> same function (no reduction needed).
    assert(itrunc(id, 4).isSameFunction(itrunc(id, 4)))

    // W2 is a multiple of W1: the finer side (W1=2) reduces onto the coarser grid (W2=4).
    assert(itrunc(id, 2).isCompatible(itrunc(id, 4)))
    val r = itrunc(id, 2).reducers(itrunc(id, 4))
    assert(r.isDefined, "truncate(2) must reduce onto truncate(4)")
    val red = r.get.asInstanceOf[Reducer[Integer, Integer]]
    // truncate(.,2) values snapped to multiples of 4: 6 -> 4, 2 -> 0, 8 -> 8
    assert(red.reduce(6) == 4 && red.reduce(2) == 0 && red.reduce(8) == 8)
    // The coarser side (4) is already the common grid -> no reducer.
    assert(itrunc(id, 4).reducers(itrunc(id, 2)).isEmpty)

    // Neither divides the other: both sides reduce to the lcm grid.
    assert(itrunc(id, 6).isCompatible(itrunc(id, 4)))          // lcm(6, 4) = 12
    assert(itrunc(id, 6).reducers(itrunc(id, 4)).isDefined)
    assert(itrunc(id, 4).reducers(itrunc(id, 6)).isDefined)
    assert(itrunc(id, 3).isCompatible(itrunc(id, 5)))          // coprime -> lcm(3, 5) = 15
  }

  test("SPARK-50593: deprecated int reducer API still works (legacy connector backward compat)") {
    // The dispatch falls back to the deprecated reducer(int, func, int) when the generalized
    // overload is not implemented, so a ReducibleFunction that does not implement the generalized
    // one still reduces.
    // This mirrors how Iceberg 1.10.0 (and earlier) ship -- they predate the Literal[] API.
    val bucketExpr4 = bucketTransform(LegacyBucketFunction, 4, attr("id"))
    val bucketExpr2 = bucketTransform(LegacyBucketFunction, 2, attr("id"))

    val reducer = bucketExpr4.reducers(bucketExpr2)
    assert(reducer.isDefined, "Expected a reducer for legacy_bucket(4) on legacy_bucket(2)")

    // Verify the returned Reducer actually reduces bucket 4 -> bucket 2 (GCD = 2).
    // bucket(4, x) produces values in [0, 4); reducing by GCD=2 gives v % 2.
    val r = reducer.get.asInstanceOf[Reducer[Integer, Integer]]
    assert(r.reduce(3) == 1, s"Expected reduce(3) == 1, got ${r.reduce(3)}")
    assert(r.reduce(2) == 0, s"Expected reduce(2) == 0, got ${r.reduce(2)}")
  }

  test("SPARK-50593: a connector that modifies the parameter arrays does not change later " +
      "answers") {
    val id = attr("id")
    val b8 = bucketTransform(ArrayMutatingBucketFunction, 8, id)
    val b4 = bucketTransform(ArrayMutatingBucketFunction, 4, id)
    assert(b8.reducers(b4) == Some(BucketReducer(4)))
    assert(b8.reducers(b4) == Some(BucketReducer(4)), "asked again, the answer is the same")
  }

  test("SPARK-50593: the deprecated int reducer is offered only a pair of V2 bucket transforms") {
    // BucketLogicTruncateFunction inherits a bucket-style deprecated overload that does not check
    // the other function. Whatever layout its truncate has, width first as Iceberg writes it or
    // width last, a pair of them must not be offered that overload: the gcd reducer it returns
    // would merge keys from different key spaces. Only a transform resolved from a V2 `bucket`
    // is a bucket; the argument layout cannot tell `bucket(n, c)` from `truncate(w, c)`.
    val id = attr("id")
    def truncate(args: org.apache.spark.sql.catalyst.expressions.Expression*): TransformExpression =
      TransformExpression(BucketLogicTruncateFunction, args,
        BitSet(args.indices.filter(args(_).isInstanceOf[Literal]): _*))
    assert(truncate(id, Literal(4)).reducers(truncate(id, Literal(2))).isEmpty)
    assert(truncate(Literal(8), id).reducers(truncate(Literal(4), id)).isEmpty)
    assert(!truncate(Literal(8), id).isCompatible(truncate(Literal(4), id)))
    // A bucket of the same function still reaches it.
    assert(bucketTransform(BucketLogicTruncateFunction, 8, id)
      .reducers(bucketTransform(BucketLogicTruncateFunction, 4, id)).isDefined)
  }

  test("SPARK-50593: the deprecated int reducer is offered two different bucket functions") {
    // Any two transforms resolved from a V2 bucket are offered the deprecated
    // overload, e.g. a connector binding one bucket function per input type, as Iceberg does, whose
    // implementations accept each other. Whether the other function is compatible is for the
    // connector to say.
    def legacyBucket(canonical: String): ScalarFunction[Int] with ReducibleFunction[Int, Int] =
      new ScalarFunction[Int] with ReducibleFunction[Int, Int] {
        override def inputTypes(): Array[DataType] = Array(IntegerType, LongType)
        override def resultType(): DataType = IntegerType
        override def name(): String = "bucket"
        override def canonicalName(): String = canonical
        override def produceResult(input: InternalRow): Int = 0
        override def reducer(
            thisNumBuckets: Int,
            otherFunc: ReducibleFunction[_, _],
            otherNumBuckets: Int): Reducer[Int, Int] =
          BucketFunction.gcdReducer(thisNumBuckets, otherNumBuckets)
      }
    val b8 = bucketTransform(legacyBucket("test.bucket(int)"), 8, attr("id"))
    val b4 = bucketTransform(legacyBucket("test.bucket(bigint)"), 4, attr("id"))
    assert(b8.pairReducers(b4) == ((Some(BucketReducer(4)), None)))
  }

  test("SPARK-50593: a literal type mismatch does not route a non-bucket to the deprecated " +
      "reducer") {
    // A width-first truncate that implements the generalized overload, which answers "not
    // reducible", but declares its width as BIGINT against the INT literal the transform carries.
    // The mismatch means Spark does not ask the generalized overload, and must not then ask the
    // deprecated one it inherits, which would answer with a gcd reducer.
    val truncateLike = new ScalarFunction[Int] with ReducibleFunction[Int, Int] {
      override def inputTypes(): Array[DataType] = Array(LongType, LongType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "truncate"
      override def canonicalName(): String = "truncate"
      override def produceResult(input: InternalRow): Int = 0
      override def reducer(
          thisParams: Array[org.apache.spark.sql.connector.expressions.Literal[_]],
          otherFunc: ReducibleFunction[_, _],
          otherParams: Array[org.apache.spark.sql.connector.expressions.Literal[_]])
          : Reducer[Int, Int] = null
      override def reducer(
          thisWidth: Int,
          otherFunc: ReducibleFunction[_, _],
          otherWidth: Int): Reducer[Int, Int] = {
        val gcd = BigInt(thisWidth).gcd(BigInt(otherWidth)).toInt
        if (gcd > 1 && gcd != thisWidth) BucketReducer(gcd) else null
      }
    }
    val t6 = TransformExpression(truncateLike, Seq(Literal(6), attr("id")), BitSet(0))
    val t3 = TransformExpression(truncateLike, Seq(Literal(3), attr("id")), BitSet(0))
    val logs = transformExpressionLogs {
      assert(t6.pairReducers(t3) == ((None, None)))
      assert(!t6.isCompatible(t3))
    }
    // The connector implements the generalized overload, so it is told why Spark did not ask it,
    // not to override it.
    val messages = logs.map(_.getMessage.getFormattedMessage)
    assert(messages.exists(_.contains("declares other input types")), messages)
    assert(!messages.exists(_.contains("implements no reducer")), messages)
  }

  test("SPARK-50593: a scan marks a bucket transform as one, and no other transform") {
    // The mark is what offers the deprecated reducer, so it must come from the V2 transform the
    // scan reports, not from the bound function.
    def reported(partitions: Array[Transform]): Seq[TransformExpression] = {
      catalog.clearTables()
      createTable(table, columns2, partitions)
      sql(s"SELECT * FROM testcat.ns.$table").queryExecution.optimizedPlan.collect {
        case r: DataSourceV2ScanRelation => r.keyGroupedPartitioning.toSeq.flatten
      }.flatten.collect { case t: TransformExpression => t }
    }
    assert(reported(Array(bucket(4, "store_id"))).map(_.fromBucketTransform) == Seq(true))
    assert(reported(Array(Expressions.apply("truncate", Expressions.column("data"),
      Expressions.literal(2)))).map(_.fromBucketTransform) == Seq(false))
  }


  test("SPARK-50593: the deprecated int reducer does not depend on the declared count type") {
    // The literal-type check guards only the generalized overload, which reads literals by type.
    // The deprecated one gets the count as an int, so a bucket declaring BIGINT for it, or only
    // the column, still reduces.
    val id = attr("id")
    Seq(Array[DataType](LongType, LongType), Array[DataType](LongType)).foreach { declared =>
      val fn = new LegacyBucketDeclaring(declared)
      val b8 = bucketTransform(fn, 8, id)
      val b4 = bucketTransform(fn, 4, id)
      assert(b8.reducers(b4).isDefined, s"declared ${declared.mkString(", ")}")
    }
  }

  test("SPARK-50593: truncate over a string and over an int are different transforms") {
    // The two partition data differently, so they must not share a canonical name.
    val strTrunc = TransformExpression(TruncateFunction, Seq(attr("data"), Literal(3)), BitSet(1))
    val intTrunc = TransformExpression(
      IntegerTruncateFunction, Seq(attr("id"), Literal(3)), BitSet(1))
    assert(!strTrunc.isSameFunction(intTrunc) && !intTrunc.isSameFunction(strTrunc))
  }

  test("SPARK-50593: a non-IntegerType param (DateType) does not reach the deprecated " +
      "int reducer") {
    // DateType is stored as a boxed Integer (epoch days) internally, so the reducer dispatch must
    // key off the DataType, not the runtime class -- otherwise a DateType param is mistaken for the
    // bucket-style int param and routed to the deprecated reducer(int, ...). LegacyBucketFunction
    // reads a parameter only through that deprecated method, so with a DateType param it must be
    // unreachable, leaving the pair not reducible (rather than producing a bogus GCD reducer over
    // epoch-days).
    val l = TransformExpression(
      LegacyBucketFunction, Seq(Literal(8, DateType), attr("id")), BitSet(0),
      fromBucketTransform = true)
    val r = TransformExpression(
      LegacyBucketFunction, Seq(Literal(4, DateType), attr("id")), BitSet(0),
      fromBucketTransform = true)
    assert(!l.isSameFunction(r))
    assert(!l.isCompatible(r), "a DateType param must not reach the deprecated int reducer")
    assert(l.reducers(r).isEmpty && r.reducers(l).isEmpty)
  }

  test("SPARK-50593: a nested transform argument is compared by its identity, as functionId does") {
    // Two scans can bind `years` to two instances of the same function. The arguments line up when
    // the nested transforms are the same function, whatever instance each is bound to, and not when
    // they are different functions.
    def nested(canonical: String): ScalarFunction[Int] = new ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(TimestampType)
      override def resultType(): DataType = IntegerType
      override def name(): String = canonical
      override def canonicalName(): String = canonical
      override def produceResult(input: InternalRow): Int = 0
    }
    val c = AttributeReference("c", TimestampType)()
    val d = AttributeReference("d", TimestampType)()
    def over(n: Int, inner: ScalarFunction[Int], col: AttributeReference): TransformExpression =
      TransformExpression(BucketFunction,
        Seq(Literal(n), TransformExpression(inner, Seq(col), BitSet.empty)), BitSet(0))
    assert(over(8, nested("years"), c).reducers(over(4, nested("years"), d)).isDefined)
    assert(over(8, nested("years"), c).reducers(over(4, nested("days"), d)).isEmpty)
  }

  test("SPARK-50593: struct-field arguments reach the reducer only over the same field") {
    import org.apache.spark.sql.catalyst.expressions.{Expression, GetStructField}
    // `sameArgumentLayout` uses the shapes identity tells apart: `s.a` and `t.a` are the same
    // expression of one column, `s.a` and `s.b` are not. BucketFunction reduces any pair of bucket
    // counts, so a None here comes from Spark.
    val structType = StructType(Seq(StructField("a", LongType), StructField("b", LongType)))
    val s = AttributeReference("s", structType)()
    val t = AttributeReference("t", structType)()
    def bucket(n: Int, arg: Expression): TransformExpression =
      bucketTransform(BucketFunction, n, arg)
    assert(bucket(8, GetStructField(s, 0)).reducers(bucket(4, GetStructField(t, 0))).isDefined,
      "the same field of another struct column reaches the reducer")
    assert(bucket(8, GetStructField(s, 0)).reducers(bucket(4, GetStructField(s, 1))).isEmpty,
      "a different field does not")
  }

  test("SPARK-50593: mismatched column/literal argument layout is not reducible") {
    // Both transforms pass the strict gate (one column argument, a column reference), but the
    // column and literal sit in swapped positions: truncate(id, 2) is (col, lit) while
    // truncate(4, sid) is (lit, col). The reducer only sees the literal positions ([2] vs [4]), so
    // without an argument-layout check it would wrongly reduce these and co-locate non-matching
    // rows.
    // IntegerTruncateFunction has two same-typed (Int) args, which makes this layout reachable.
    val l = TransformExpression(IntegerTruncateFunction, Seq(attr("id"), Literal(2)), BitSet(1))
    val r = TransformExpression(
      IntegerTruncateFunction, Seq(Literal(4), attr("store_id")), BitSet(0))
    assert(!l.isSameFunction(r))
    assert(!l.isCompatible(r), "swapped column/literal layout must not be reducible")
    assert(l.reducers(r).isEmpty && r.reducers(l).isEmpty)

    // Control: same layout (col, lit) on both sides remains reducible via lcm(2, 4).
    val a = TransformExpression(IntegerTruncateFunction, Seq(attr("id"), Literal(2)), BitSet(1))
    val b = TransformExpression(
      IntegerTruncateFunction, Seq(attr("store_id"), Literal(4)), BitSet(1))
    assert(a.isCompatible(b), "aligned (col, lit) layout must remain reducible")
  }

  test("SPARK-50593: a dual-API connector reduces via the generalized overload") {
    // DualApiBucketFunction implements both overloads: the deprecated reducer(int, ...) returns
    // null, the generalized reducer(Literal[], ...) returns a valid GCD reducer. Generalized-first
    // dispatch reduces via the generalized overload directly; the deprecated overload is not
    // consulted (its null is irrelevant).
    val l = bucketTransform(DualApiBucketFunction, 4, attr("id"))
    val r = bucketTransform(DualApiBucketFunction, 2, attr("store_id"))
    assert(l.isCompatible(r), "the generalized overload must produce a reducer")
    val red = l.reducers(r)
    assert(red.isDefined, "generalized reducer must be reached")
    assert(red.get.asInstanceOf[Reducer[Integer, Integer]].reduce(3) == 1)
  }

  test("SPARK-50593: the generalized overload's null is authoritative, no deprecated fallback") {
    // DualApiGeneralizedNullFunction's generalized reducer returns null (not reducible) for a
    // single-int pair its deprecated reducer WOULD reduce (gcd). Under generalized-first dispatch
    // the generalized null is authoritative: Spark must not fall back to the deprecated overload,
    // so the pair is not reducible. (Deprecated-first would instead co-partition via gcd(4,2)=2.)
    val l = bucketTransform(DualApiGeneralizedNullFunction, 4, attr("id"))
    val r = bucketTransform(DualApiGeneralizedNullFunction, 2, attr("store_id"))
    assert(l.reducers(r).isEmpty,
      "a generalized null must not fall back to the deprecated overload")
    assert(r.reducers(l).isEmpty, "symmetric")
  }

  test("SPARK-50593: a complex (non-scalar) literal param is not reducible") {
    // Reducer parameters must not carry Catalyst-internal containers. ArrayParamFunction's
    // generalized reducer returns a reducer unconditionally, so reaching it at all is the leak; the
    // guard must refuse the ArrayData-backed literal param first. Different array values keep
    // isSameFunction false, forcing the reducer path where the guard applies.
    val l = TransformExpression(ArrayParamFunction,
      Seq(Literal.create(Array(1, 2, 3), ArrayType(IntegerType)), attr("id")), BitSet(0))
    val r = TransformExpression(ArrayParamFunction,
      Seq(Literal.create(Array(4, 5, 6), ArrayType(IntegerType)), attr("store_id")), BitSet(0))
    assert(!l.isSameFunction(r))
    assert(!l.isCompatible(r), "a complex literal param must not be reducible")
    assert(l.reducers(r).isEmpty && r.reducers(l).isEmpty)
  }

  test("SPARK-50593: a UDT-typed literal param is not reducible (complex-type guard)") {
    // literalParamsPassable rejects a UDT-typed literal param by its DataType. UdtParamFunction
    // declares the UDT as its literal input type, so literalParamsMatchInputTypes passes (UDT ==
    // UDT) and only the complex-type guard can reject it. UdtParamFunction reduces unconditionally,
    // so reaching its reducer is the leak (here a StructBackedUDT, whose value is an InternalRow).
    val udt = new StructBackedUDT
    val l = TransformExpression(UdtParamFunction,
      Seq(Literal(udt.serialize(new StructBacked(1)), udt), attr("id")), BitSet(0))
    val r = TransformExpression(UdtParamFunction,
      Seq(Literal(udt.serialize(new StructBacked(2)), udt), attr("store_id")), BitSet(0))
    assert(!l.isSameFunction(r))
    assert(!l.isCompatible(r), "a UDT-typed literal param must not be reducible")
    assert(l.reducers(r).isEmpty && r.reducers(l).isEmpty)
  }

  test("SPARK-50593: bundled reducers tolerate a length-mismatched params call (no AIOOBE)") {
    // sameArgumentLayout is arity-less, so a 0-vs-1-parameter pair (e.g. truncate(col) vs
    // truncate(col, w), whose column slots align) reaches the connector reducer with
    // mismatched-length param arrays. The bundled reducers model the documented contract by
    // length-checking before indexing -- returning null rather than throwing
    // ArrayIndexOutOfBounds, which would fail the query.
    val empty = Array.empty[org.apache.spark.sql.connector.expressions.Literal[_]]
    val one = Array[org.apache.spark.sql.connector.expressions.Literal[_]](literal(3))
    assert(BucketFunction.reducer(empty, BucketFunction, one) == null)
    assert(TruncateFunction.reducer(empty, TruncateFunction, one) == null)
    assert(IntegerTruncateFunction.reducer(empty, IntegerTruncateFunction, one) == null)
  }

  test("SPARK-50593: a parameterless pair is offered the generalized overload first") {
    // GeneralizedShimFunction implements only the generalized overload and forwards a
    // parameterless pair to the parameterless one. If that default delegated back, this would
    // recurse until StackOverflowError, which `Try` does not catch.
    val a = attr("a")
    val l = TransformExpression(GeneralizedShimFunction, Seq(a), BitSet.empty)
    val r = TransformExpression(DaysFunction, Seq(a), BitSet.empty)
    assert(l.reducers(r).isEmpty)
    // A function implementing only the parameterless overload still reduces through the fallback.
    val days = TransformExpression(DaysFunction, Seq(a), BitSet.empty)
    val years = TransformExpression(YearsFunction, Seq(a), BitSet.empty)
    assert(days.reducers(years).isDefined)
  }

  test("SPARK-50593: a connector with only the deprecated reducer still gets SPJ") {
    // The path a shipped connector such as Iceberg takes: V2ExpressionUtils marks the bucket
    // transforms, the dispatch falls back to the deprecated reducer, and the join reduces both
    // sides onto the common bucket count. Also for a connector that keeps canonicalName()'s
    // default, a fresh name on every call: what offers the deprecated reducer is that both
    // transforms were resolved from a V2 bucket, not their names.
    for {
      unbound <- Seq(UnboundLegacyBucketFunction, UnboundDefaultNameLegacyBucketFunction)
      (b1, b2) <- Seq((4, 2), (2, 4), (6, 4))
    } withFunction(unbound) {
      catalog.clearTables()
      createTable("t1", columns2, Array(bucket(b1, "store_id")))
      createTable("t2", columns2, Array(bucket(b2, "store_id")))
      val rows = (0 until 8).map(i => s"($i, 0, 'x$i')").mkString(", ")
      sql(s"INSERT INTO testcat.ns.t1 VALUES $rows")
      sql(s"INSERT INTO testcat.ns.t2 VALUES $rows")
      withReducingJoinConfs {
        val df = sql(
          s"""${selectWithMergeJoinHint("t1", "t2")}
             |t1.store_id, t1.data, t2.data
             |FROM testcat.ns.t1 t1 JOIN testcat.ns.t2 t2 ON t1.store_id = t2.store_id
             |""".stripMargin)
        assert(collectShuffles(df.queryExecution.executedPlan).isEmpty,
          s"${unbound.bind(null)} ($b1, $b2)")
        checkAnswer(df, (0 until 8).map(i => Row(i, s"x$i", s"x$i")))
      }
    }
  }

  test("SPARK-50593: reporting a scan's partitioning does not ask for the canonical name") {
    // Only comparing two transforms needs their identity. An aggregate over one scan compares
    // nothing, so a function whose canonicalName() fails does not fail it.
    withFunction(UnboundThrowingNameBucketFunction) {
      createTable("cn", columns, Array(bucket(4, "id")))
      sql("INSERT INTO testcat.ns.cn VALUES (1, 'a', CAST('2022-01-01' AS timestamp)), " +
        "(5, 'b', CAST('2022-01-01' AS timestamp))")
      Seq("false", "true").foreach { aqe =>
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
          val df = sql("SELECT id, count(*) FROM testcat.ns.cn GROUP BY id")
          checkAnswer(df, Seq(Row(1, 1L), Row(5, 1L)))
          assert(collectAllShuffles(df.queryExecution.executedPlan).isEmpty, s"AQE $aqe")
        }
      }
    }
  }

  test("SPARK-50593: a reducing join does not need the connector's input types") {
    // A bucket pair can reduce through the deprecated overload alone. A function whose
    // `inputTypes()` cannot be read is not asked the generalized overload, and its deprecated one
    // still reduces.
    withFunction(UnboundThrowingInputTypesBucketFunction) {
      val ids = (0 until 12).map(i => s"($i, 'v$i', CAST('2022-01-01' AS timestamp))")
      createTable("it4", columns, Array(bucket(4, "id")))
      sql(s"INSERT INTO testcat.ns.it4 VALUES ${ids.mkString(", ")}")
      createTable("it2", columns, Array(bucket(2, "id")))
      sql(s"INSERT INTO testcat.ns.it2 VALUES ${ids.mkString(", ")}")
      Seq("false", "true").foreach { aqe =>
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
          withReducingJoinConfs {
            val df = sql(s"${selectWithMergeJoinHint("it4", "it2")} it4.id " +
              "FROM testcat.ns.it4 JOIN testcat.ns.it2 ON it4.id = it2.id")
            checkAnswer(df, (0 until 12).map(i => Row(i)))
            assert(collectAllShuffles(df.queryExecution.executedPlan).isEmpty, s"AQE $aqe")
          }
        }
      }
    }
  }

  test("SPARK-50593: a reducer that throws in one direction fails the query") {
    // DirectionalBucketFunction reduces bucket(16) onto bucket(12) by gcd 4 from the finer side and
    // throws when asked from the coarser one. An exception other than
    // UnsupportedOperationException fails the query.
    // Read as "this direction is not reducible", it would leave a one-side reduce: the 16 side
    // reduced by % 4 against the 12 side's raw keys, 16 of 48 rows.
    val id = attr("id")
    val b16 = bucketTransform(DirectionalBucketFunction, 16, id)
    val b12 = bucketTransform(DirectionalBucketFunction, 12, id)
    assert(b16.reducers(b12).isDefined, "the finer side alone does reduce")
    intercept[IllegalArgumentException](b16.pairReducers(b12))

    withFunction(UnboundDirectionalBucketFunction) {
      val ids = (0 until 48).map(i => s"($i, 'v$i', CAST('2022-01-01' AS timestamp))")
      createTable("dir16", columns, Array(bucket(16, "id")))
      sql(s"INSERT INTO testcat.ns.dir16 VALUES ${ids.mkString(", ")}")
      createTable("dir12", columns, Array(bucket(12, "id")))
      sql(s"INSERT INTO testcat.ns.dir12 VALUES ${ids.mkString(", ")}")
      withReducingJoinConfs {
        val df = sql(
          s"""
             |${selectWithMergeJoinHint("dir16", "dir12")}
             |dir16.id FROM testcat.ns.dir16 JOIN testcat.ns.dir12 ON dir16.id = dir12.id
             |""".stripMargin)
        val e = intercept[Throwable](df.collect())
        val causes = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null)
        assert(causes.exists(c => Option(c.getMessage).exists(_.contains("from the coarser side"))),
          e)
      }
    }
  }

  test("SPARK-50593: a missing reducer is not reported for a pair of the same function") {
    // LiteralFirstIntFunction implements no reducer. Two scans of the same transform need none,
    // so telling the connector to override one "to enable SPJ" would be wrong; a pair of two
    // different transforms of it, which does need one, is reported.
    def messages(l: TransformExpression, r: TransformExpression): Seq[String] =
      transformExpressionLogs(l.pairReducers(r)).map(_.getMessage.getFormattedMessage)
    def transform(width: Int, column: String): TransformExpression =
      TransformExpression(LiteralFirstIntFunction, Seq(Literal(width), attr(column)), BitSet(0))
    assert(transform(4, "id").isSameFunction(transform(4, "store_id")), "test setup")
    assert(!messages(transform(4, "id"), transform(4, "store_id"))
      .exists(_.contains("implements no reducer")))
    assert(messages(transform(4, "id"), transform(2, "store_id"))
      .exists(_.contains("implements no reducer")))
  }

  test("SPARK-50593: a literal type mismatch is reported against the side that has it") {
    // Only the truncate side carries a literal, a SMALLINT width against its declared INT, so the
    // message must name truncate, whichever side asks.
    val days = TransformExpression(DaysFunction, Seq(attr("ts")), BitSet.empty)
    val truncate = TransformExpression(TruncateFunction,
      Seq(attr("ts"), Literal(3.toShort, ShortType)), BitSet(1))
    val differ = transformExpressionLogs {
      assert(days.pairReducers(truncate) == ((None, None)))
    }.map(_.getMessage.getFormattedMessage)
      .filter(_.contains("declares other input types"))
    assert(differ.nonEmpty)
    assert(differ.forall(_.contains(TruncateFunction.getClass.getName)), differ)
    assert(!differ.exists(_.contains(DaysFunction.getClass.getName)), differ)
  }

  test("SPARK-50593: a deprecated reducer counts only if the other direction answered") {
    // Both declare a BIGINT count against the INT literal, so neither generalized overload is
    // asked. `careless` answers through the deprecated overload with a gcd reducer for any pair;
    // `silent` implements none. A gcd reducer is two-sided, so the pair must not reduce.
    def bucketLike(canonical: String, reduce: Boolean): ScalarFunction[Int] =
      new ScalarFunction[Int] with ReducibleFunction[Int, Int] {
        override def inputTypes(): Array[DataType] = Array(LongType, LongType)
        override def resultType(): DataType = IntegerType
        override def name(): String = "bucket"
        override def canonicalName(): String = canonical
        override def produceResult(input: InternalRow): Int = 0
        override def reducer(thisNumBuckets: Int, otherFunc: ReducibleFunction[_, _],
            otherNumBuckets: Int): Reducer[Int, Int] =
          if (!reduce) super.reducer(thisNumBuckets, otherFunc, otherNumBuckets)
          else BucketFunction.gcdReducer(thisNumBuckets, otherNumBuckets)
      }
    val id = AttributeReference("id", LongType)()
    def b(f: ScalarFunction[Int], n: Int): TransformExpression =
      TransformExpression(f, Seq(Literal(n), id), BitSet(0), fromBucketTransform = true)
    val careless = b(bucketLike("bucket", reduce = true), 8)
    val silent = b(bucketLike("other.bucket", reduce = false), 12)
    assert(careless.reducers(silent).isDefined, "test setup: one direction alone reduces")
    val appender = new LogAppender("a reducer vetoed while the literal types differ")
    withLogAppender(appender, loggerNames = Seq(classOf[TransformExpression].getName),
        level = Some(Level.INFO)) {
      assert(careless.pairReducers(silent) == ((None, None)))
      assert(!careless.isCompatible(silent))
      assert(silent.pairReducers(careless) == ((None, None)))
      assert(!silent.isCompatible(careless))
    }
    // `silent` implements no reducer, but it was not asked its generalized overload, since its
    // literal types differ, so the line's advice to return a reducer from it would be wrong; the
    // literal-types warning says why instead.
    assert(!appender.loggingEvents.exists(
      _.getMessage.getFormattedMessage.contains("does not use the reducer")))
  }

  test("SPARK-50593: a reducer counts only if the other direction answered") {
    // `careless` returns a gcd reducer for any pair without checking the other function, and
    // `silent`, bound by another catalog, implements no reducer. Reading that as a one-side reduce
    // would reduce bucket(8) by % 4 and report it as bucket(12), against the 12 side's raw keys:
    // 16 of 48 rows. A gcd reducer is two-sided; only an answer from the other side, `null` or a
    // reducer, says otherwise, so the pair is not reducible.
    def bucketLike(canonical: String, reduce: Boolean): ScalarFunction[Int] =
      new ScalarFunction[Int] with ReducibleFunction[Int, Int] {
        override def inputTypes(): Array[DataType] = Array(IntegerType, LongType)
        override def resultType(): DataType = IntegerType
        override def name(): String = "bucket"
        override def canonicalName(): String = canonical
        override def produceResult(input: InternalRow): Int = 0
        override def reducer(
            thisParams: Array[org.apache.spark.sql.connector.expressions.Literal[_]],
            otherFunc: ReducibleFunction[_, _],
            otherParams: Array[org.apache.spark.sql.connector.expressions.Literal[_]])
            : Reducer[Int, Int] = if (!reduce) super.reducer(thisParams, otherFunc, otherParams)
          else BucketFunction.gcdReducer(
            thisParams(0).value().asInstanceOf[Int], otherParams(0).value().asInstanceOf[Int])
      }
    val data = AttributeReference("id", LongType)()
    def spec(t: TransformExpression): physical.KeyedShuffleSpec = physical.KeyedShuffleSpec(
      physical.KeyedPartitioning(Seq(t), Seq.empty), physical.ClusteredDistribution(Seq(data)))
    val careless = bucketTransform(bucketLike("bucket", reduce = true), 8, data)
    val silent = bucketTransform(bucketLike("other_catalog.bucket", reduce = false), 12, data)
    assert(careless.reducers(silent).isDefined, "test setup: one direction alone reduces")
    assert(careless.pairReducers(silent) == ((None, None)))
    assert(!careless.isCompatible(silent) && !silent.isCompatible(careless))
    withReducingJoinConfs {
      assert(!spec(careless).areKeysCompatible(spec(silent), allowReduce = true))
      assert(spec(careless).reducersBothWays(spec(silent)) == ((None, None)))
    }
  }

  test("SPARK-50593: a literal type mismatch is reported when the deprecated reducer finds " +
      "nothing") {
    // A bucket whose generalized overload is skipped for a BIGINT count against its INT literal,
    // and that implements no deprecated overload either. It does implement the generalized one,
    // so it must be told that the types differ, not to implement it.
    val generalizedOnly = new ScalarFunction[Int] with ReducibleFunction[Int, Int] {
      override def inputTypes(): Array[DataType] = Array(LongType, LongType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "bucket_long_count"
      override def canonicalName(): String = name()
      override def produceResult(input: InternalRow): Int = 0
      override def reducer(
          thisParams: Array[org.apache.spark.sql.connector.expressions.Literal[_]],
          otherFunc: ReducibleFunction[_, _],
          otherParams: Array[org.apache.spark.sql.connector.expressions.Literal[_]])
          : Reducer[Int, Int] = null
    }
    val logs = transformExpressionLogs {
      bucketTransform(generalizedOnly, 8, attr("id"))
        .pairReducers(bucketTransform(generalizedOnly, 4, attr("id")))
    }.map(_.getMessage.getFormattedMessage)
    assert(logs.exists(_.contains("declares other input types")), logs)
    assert(!logs.exists(_.contains("implements no reducer")), logs)
  }

  test("SPARK-50593: a transform with no literal parameter does not ask the connector for its " +
      "input types") {
    // The literal-type check has nothing to compare for `days`-like transforms, so it does not call
    // inputTypes(): a connector whose inputTypes() fails would otherwise be read as declaring
    // other types, and not reduce.
    val noInputTypes = new ScalarFunction[Int] with ReducibleFunction[Int, Int] {
      override def inputTypes(): Array[DataType] = throw new IllegalStateException("inputTypes")
      override def resultType(): DataType = IntegerType
      override def name(): String = "no_input_types_days"
      override def canonicalName(): String = name()
      override def produceResult(input: InternalRow): Int = 0
      override def reducer(otherFunc: ReducibleFunction[_, _]): Reducer[Int, Int] =
        if (otherFunc == YearsFunction) DaysToYearsReducer() else null
    }
    val days = TransformExpression(noInputTypes, Seq(attr("ts")), BitSet.empty)
    val years = TransformExpression(YearsFunction, Seq(attr("ts")), BitSet.empty)
    assert(days.literalParamsMatchInputTypes)
    assert(days.pairReducers(years)._1.isDefined, "days still reduces onto years")
  }

  test("SPARK-50593: a missing reducer is logged once for a function with the default name") {
    // canonicalName()'s default is a fresh name on every call, so the once-per-function WARN is
    // keyed by the function's class: five checks of one pair log it at most once, not ten times.
    val defaultName = new ScalarFunction[Int] with ReducibleFunction[Int, Int] {
      override def inputTypes(): Array[DataType] = Array(IntegerType, LongType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "default_name_bucket"
      override def produceResult(input: InternalRow): Int = 0
    }
    // A pair is decided once per expression, so each check builds the transforms afresh, as a
    // later planning pass does.
    def b8: TransformExpression = TransformExpression(
      defaultName, Seq(Literal(8), attr("id")), BitSet(0))
    def b4: TransformExpression = TransformExpression(
      defaultName, Seq(Literal(4), attr("id")), BitSet(0))
    val logs = transformExpressionLogs {
      (1 to 5).foreach(_ => assert(!b8.isCompatible(b4)))
    }
    def noReducer(level: Level): Int = logs.count { e =>
      e.getLevel == level && e.getMessage.getFormattedMessage.contains("implements no reducer")
    }
    assert(noReducer(Level.WARN) <= 1, "at most once per function")
    assert(noReducer(Level.DEBUG) == 10, "both directions, five times")
    // Named by name() and class, not the canonical name, which is new on every call.
    assert(logs.map(_.getMessage.getFormattedMessage).filter(_.contains("implements no reducer"))
      .forall(_.contains("default_name_bucket")))
  }

  test("SPARK-50593: deprecated overload is not probed once the generalized one reduces") {
    // Generalized-first dispatch: the generalized reducer is tried first, and the deprecated int
    // overload must not be probed once it reduced. Here the generalized reducer succeeds and the
    // deprecated one throws, so a probe of the deprecated overload would fail the call.
    val l = bucketTransform(GeneralizedOkDeprecatedThrowsFunction, 4, attr("id"))
    val r = bucketTransform(GeneralizedOkDeprecatedThrowsFunction, 2, attr("store_id"))
    assert(l.reducers(r).isDefined, "the generalized reducer must produce a reducer")
  }

  test("SPARK-50593: a throwing generalized overload is surfaced, not masked by the deprecated " +
      "one") {
    // DeprecatedOkGeneralizedThrowsFunction implements both: the generalized overload throws, the
    // deprecated one would reduce. The generalized overload's answer is authoritative, so its
    // exception fails the query rather than a silent reduce through the deprecated overload, which
    // would mask the new-API bug.
    val l = bucketTransform(DeprecatedOkGeneralizedThrowsFunction, 4, attr("id"))
    val r = bucketTransform(DeprecatedOkGeneralizedThrowsFunction, 2, attr("store_id"))
    val e = intercept[RuntimeException](l.reducers(r))
    assert(e.getMessage.contains("boom from generalized overload"), e)
  }

  test("SPARK-50593: a typed-null integer param is not routed to the deprecated int reducer") {
    // LegacyIntReducerFunction implements only the deprecated int reducer and accepts any int. A
    // typed-null parameter would reach it as null.asInstanceOf[Int], a fabricated 0, so Spark
    // refuses null parameters before asking any overload.
    val col = AttributeReference("id", IntegerType)()
    val l = TransformExpression(
      LegacyIntReducerFunction, Seq(Literal(null, IntegerType), col), BitSet(0),
      fromBucketTransform = true)
    val r = TransformExpression(
      LegacyIntReducerFunction, Seq(Literal(null, IntegerType), col), BitSet(0),
      fromBucketTransform = true)
    assert(l.reducers(r).isEmpty,
      "a typed-null int param must not reach the deprecated int fallback")
  }

  test("SPARK-50593: a typed-null literal param does not reach the generalized reducer either") {
    // BucketFunction implements the generalized overload and reads its parameter with
    // `value().asInstanceOf[Int]`, which turns null into 0; gcd(0, 4) would then give a reducer.
    val col = AttributeReference("id", IntegerType)()
    val nullBucket = TransformExpression(
      BucketFunction, Seq(Literal(null, IntegerType), col), BitSet(0),
      fromBucketTransform = true)
    val bucket4 = bucketTransform(BucketFunction, 4, col)
    assert(nullBucket.reducers(bucket4).isEmpty && bucket4.reducers(nullBucket).isEmpty)
    assert(!nullBucket.isCompatible(bucket4))
  }

  test("SPARK-50593: an identity side is not reduced onto a transform whose column Spark cannot " +
      "pass to its function") {
    // A join `a = b` on BIGINT keys: identity(a) against truncate(b, 4) bound to a function that
    // declares (INT, INT). The width has its declared type, but the identity reduce would evaluate
    // the transform over a BIGINT column, which no cast narrows, so the pair shuffles.
    val a = AttributeReference("a", LongType)()
    val b = AttributeReference("b", LongType)()
    val identity = physical.KeyedPartitioning(Seq(a), Seq.empty)
    val truncated = physical.KeyedPartitioning(
      Seq(TransformExpression(IntegerTruncateFunction, Seq(b, Literal(4)), BitSet(1))), Seq.empty)
    val idSpec = physical.KeyedShuffleSpec(identity, physical.ClusteredDistribution(Seq(a)))
    val trSpec = physical.KeyedShuffleSpec(truncated, physical.ClusteredDistribution(Seq(b)))
    withReducingJoinConfs {
      assert(!idSpec.areKeysCompatible(trSpec, allowReduce = true))
      assert(!trSpec.areKeysCompatible(idSpec, allowReduce = true), "symmetric")
    }
  }

  test("SPARK-50593: an identity side is not reduced onto an arity-flexible transform with more " +
      "arguments than its function declares") {
    // ZeroOrOneParamFunction declares one input type but admits a transform with a column and a
    // literal. Spark calls a function with exactly its declared arguments, so it cannot evaluate
    // the two-argument transform, and the pair shuffles. (The transform-vs-transform reducer keeps
    // its mixed-arity flexibility, see the zero-vs-one test below, since it evaluates nothing.)
    val col = AttributeReference("id", IntegerType)()
    val identity = physical.KeyedPartitioning(Seq(col), Seq.empty)
    val arityFlexible = physical.KeyedPartitioning(
      Seq(TransformExpression(ZeroOrOneParamFunction, Seq(col, Literal(2)), BitSet(1))), Seq.empty)
    val idSpec = physical.KeyedShuffleSpec(identity, physical.ClusteredDistribution(Seq(col)))
    val afSpec = physical.KeyedShuffleSpec(arityFlexible, physical.ClusteredDistribution(Seq(col)))
    withReducingJoinConfs {
      assert(!idSpec.areKeysCompatible(afSpec, allowReduce = true))
    }
  }

  test("SPARK-50593: zero-param vs one-param transforms reach the reducer (no arity block)") {
    // raw(id) has children [id]; withParam(id, 2) has children [id, 2]. Both pass
    // supportsExpressions (one column ref each). The dispatch must not require equal child counts
    // before the reducer: ZeroOrOneParamFunction is reducible across the 0-vs-1-parameter shape, so
    // the pair must reach it (the column slots align under zip; the extra parameter is reconciled
    // by the reducer).
    val raw = TransformExpression(ZeroOrOneParamFunction, Seq(attr("id")), BitSet.empty)
    val withParam = TransformExpression(
      ZeroOrOneParamFunction, Seq(attr("id"), Literal(2)), BitSet(1))
    assert(!raw.isSameFunction(withParam)) // different arity -> not the "same" transform
    assert(raw.isCompatible(withParam),
      "zero-param vs one-param must reach the connector reducer, not be blocked by arity")
    assert(raw.reducers(withParam).isDefined && withParam.reducers(raw).isDefined)
  }

  test("SPARK-50593: mixed-arity transforms whose arguments do not line up are not reducible") {
    // Arguments are aligned by position before the connector is asked, so a zero-parameter
    // transform cannot be offered one whose literal comes first: `raw(id)` against
    // `withParam(2, id)` puts the column against the literal. ZeroOrOneParamFunction would reduce
    // any pair whose parameter counts differ, so a None here comes from Spark, not the connector.
    val raw = TransformExpression(ZeroOrOneParamFunction, Seq(attr("id")), BitSet.empty)
    val literalFirst = TransformExpression(
      ZeroOrOneParamFunction, Seq(Literal(2), attr("id")), BitSet(0))
    assert(!raw.isCompatible(literalFirst))
    assert(raw.reducers(literalFirst).isEmpty && literalFirst.reducers(raw).isEmpty)
  }

  test("SPARK-50593: CalendarIntervalType literal param is reducible (not treated as complex)") {
    // CalendarIntervalType is non-complex but not an AtomicType; its literal param must not be
    // rejected as a complex container before the reducer is consulted. IntervalParamFunction is
    // reducible; differing interval params keep isSameFunction false, forcing the reducer path.
    val l = TransformExpression(IntervalParamFunction,
      Seq(attr("id"), Literal(new CalendarInterval(1, 0, 0), CalendarIntervalType)), BitSet(1))
    val r = TransformExpression(IntervalParamFunction,
      Seq(attr("id"), Literal(new CalendarInterval(2, 0, 0), CalendarIntervalType)), BitSet(1))
    assert(!l.isSameFunction(r))
    assert(l.isCompatible(r), "a CalendarIntervalType param must reach the connector reducer")
    assert(l.reducers(r).isDefined)
  }

  // Runs `f` with partition values pushed down, no partially clustered distribution, and
  // compatible transforms allowed, so that a join may reduce its two sides' keys.
  private def withReducingJoinConfs(f: => Unit): Unit = withSQLConf(
      SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
      SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true")(f)

  // Builds (identity spec, truncate(col, <width>) spec) on the same column, for truncate's
  // declared (StringType, IntegerType).
  private def idVsTruncateSpecs(width: Literal)
      : (physical.KeyedShuffleSpec, physical.KeyedShuffleSpec) = {
    val data = AttributeReference("data", StringType)()
    // One key each, so that `canEvaluatePartitioning` answers for the transform alone: an empty
    // layout cannot receive a shuffled child whatever its transform.
    val key = Seq(InternalRow(UTF8String.fromString("ab")))
    val identity = physical.KeyedPartitioning(Seq(data), key)
    val truncated = physical.KeyedPartitioning(
      Seq(TransformExpression(TruncateFunction, Seq(data, width), BitSet(1))), key)
    val dist = physical.ClusteredDistribution(Seq(data))
    (physical.KeyedShuffleSpec(identity, dist), physical.KeyedShuffleSpec(truncated, dist))
  }

  test("SPARK-50593: a literal parameter Spark cannot pass to its function keeps a transform " +
      "from being evaluated") {
    // Where Spark evaluates a transform, its literal parameters are arguments like the column. A
    // BIGINT width against truncate's INT slot cannot be narrowed, so an identity side is not
    // reduced onto it, and no side is shuffled onto it; a SMALLINT width is widened, so both are.
    val (idSpec, trSpec) = idVsTruncateSpecs(Literal(2L, LongType))
    withReducingJoinConfs {
      assert(!idSpec.areKeysCompatible(trSpec, allowReduce = true))
      assert(!trSpec.areKeysCompatible(idSpec, allowReduce = true), "symmetric")
    }
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      assert(!trSpec.canEvaluatePartitioning)
    }

    val (idSpecShort, trSpecShort) = idVsTruncateSpecs(Literal(2.toShort, ShortType))
    withReducingJoinConfs {
      assert(idSpecShort.areKeysCompatible(trSpecShort, allowReduce = true))
    }
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      assert(trSpecShort.canEvaluatePartitioning)
    }
  }

  test("SPARK-50593: a literal param whose type differs from the declared input type is not " +
      "reducible (transform-vs-transform)") {
    // Both sides are truncate transforms whose width literal is ShortType, while the function
    // declares (StringType, IntegerType). A literal whose type differs from the declared input type
    // is treated as not reducible (no coercion), so the pair falls back to a shuffle. Uses a
    // type-tolerant reducer (reads the width via Number) so emptiness is attributable to the gate,
    // not to an incidental ClassCastException in the connector. The same widths typed as
    // IntegerType remain reducible (control).
    val data = AttributeReference("data", StringType)()
    def trunc(w: Short): TransformExpression =
      TransformExpression(TypeTolerantTruncateFunction, Seq(data, Literal(w, ShortType)), BitSet(1))
    assert(trunc(4).reducers(trunc(3)).isEmpty,
      "mismatched-type (Short) width params must not be reducible")
    assert(trunc(3).reducers(trunc(4)).isEmpty)

    // Control: IntegerType widths (matching the declared input type) still reduce.
    def itrunc(w: Int): TransformExpression =
      TransformExpression(TypeTolerantTruncateFunction, Seq(data, Literal(w)), BitSet(1))
    val reduced = itrunc(4).reducers(itrunc(3))
    assert(reduced.isDefined, "IntegerType widths must remain reducible")
    assert(reduced.get.asInstanceOf[Reducer[Any, Any]]
      .reduce(UTF8String.fromString("abcd")) == UTF8String.fromString("abc"))
  }

  test("SPARK-58988: v2 bucketed table with subset join keys joining v1 table") {
    // The v2 table is partitioned by an extra identity key `dt` plus `bucket(16, c1)`, while the
    // join is only on `c1`. allowKeysSubsetOfPartitionKeys lets the cluster key `c1` be a subset
    // of the partition keys `[dt, bucket(16, c1)]`, so EnsureRequirements projects the keyed side
    // to `[bucket(16, c1)]`. v2BucketingShuffleEnabled then re-shuffles only the v1 side using that
    // projected KeyedPartitioning. ShuffledJoin wraps the two output partitionings into a
    // PartitioningCollection, which requires all KeyedPartitionings to share equal partitionKeys.
    // The v2 side's keys are sorted by GroupPartitionsExec, while the keys re-used for the v1 side
    // keep their first-occurrence order from createShuffleSpec, so the two sequences disagree and
    // the collection construction used to fail.
    val cols = Array(
      Column.create("c1", LongType),
      Column.create("c2", StringType),
      Column.create("dt", StringType))
    val partitions = Array(identity("dt"), bucket(16, "c1"))

    createTable("iceberg_t2", cols, partitions)
    sql("INSERT INTO testcat.ns.iceberg_t2 VALUES (2, 'cc', '2020'), (1, 'aa', '2021')")

    withTable("t1") {
      sql("CREATE TABLE t1 (c1 BIGINT, c2 STRING) USING parquet")
      sql("INSERT INTO t1 VALUES (1, 'aa'), (2, 'cc')")

      withSQLConf(
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql("SELECT * FROM testcat.ns.iceberg_t2 t0 JOIN t1 ON t0.c1 = t1.c1")
        val plan = df.queryExecution.executedPlan
        // Only the v1 side is re-shuffled; the v2 side is regrouped onto the join key instead.
        assert(collectShuffles(plan).length == 1)
        assert(collectGroupPartitions(plan).length == 1)
        checkAnswer(df, Seq(
          Row(1L, "aa", "2021", 1L, "aa"),
          Row(2L, "cc", "2020", 2L, "cc")))
      }
    }
  }

  test("SPARK-58968: a window over reduced partition keys coalesces partitions") {
    // The window keyed on `a.ts` is a subset of the partition keys, so it needs a node that
    // projects the keys to position 0 and merges the partitions that share the projected key.
    // Here the two rows do share a `ts` but sit on separate partitions of the join's (year,
    // bucket) grouping, so without the projection the result is wrong.
    //
    // The join reduces the identity side onto the year key space, which leaves keys the left
    // partitioning's expressions no longer describe, `IntegerType` years under `identity(ts)`.
    // Reading them at the expression's type threw at planning until SPARK-59120 made every reader
    // take its types from the keys.
    val cols = Array(
      Column.create("id", IntegerType),
      Column.create("ts", TimestampType),
      Column.create("v", IntegerType))
    withTable("t_identity", "t_years") {
      createTable("t_identity", cols, Array(identity("ts"), bucket(4, "id")))
      createTable("t_years", cols, Array(years("ts"), bucket(4, "id")))
      Seq("t_identity", "t_years").foreach { t =>
        sql(s"INSERT INTO testcat.ns.$t VALUES " +
          s"(1, cast('2020-01-01' as timestamp), 10), (2, cast('2020-01-01' as timestamp), 20)")
      }

      val query =
        """SELECT /*+ MERGE(a, b) */ a.id, b.v,
          |  SUM(b.v) OVER (PARTITION BY a.ts) AS s
          |FROM testcat.ns.t_identity a JOIN testcat.ns.t_years b
          |ON a.ts = b.ts AND a.id = b.id
          |""".stripMargin

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
        val df = sql(query)
        val plan = df.queryExecution.executedPlan
        assert(collectAllShuffles(plan).isEmpty, "should not contain any shuffle")
        assert(plan.outputPartitioning.numPartitions == 1,
          "projecting to the year column merges the two partitions that share a ts")
        checkAnswer(df, Seq(Row(1, 10, 30), Row(2, 20, 30)))
      }
    }
  }

  test("SPARK-58968: no GroupPartitionsExec when a join collection member needs none") {
    // An inner join reports `PartitioningCollection(left, right)`, and unlike a projection it does
    // not enumerate the mixed combinations, so the two members are all there is. A window keyed on
    // a.k1 with b.k2 and b.k3 therefore sees one member covering position 0 only (a.k1 is the
    // cluster key, a.k2 and a.k3 are not) and one covering positions 1 and 2.
    //
    // Every partition holds a distinct k1, so rows sharing (k1, k2, k3) share a partition and the
    // left member satisfies the window's distribution as it is. Projecting the right member to
    // (k2, k3) would merge the two partitions holding (9, 9) instead, for nothing. The member that
    // needs no node has to win even though the other one covers more cluster keys.
    val cols = Array(
      Column.create("k1", IntegerType),
      Column.create("k2", IntegerType),
      Column.create("k3", IntegerType),
      Column.create("v", IntegerType))
    val partitions = Array(identity("k1"), identity("k2"), identity("k3"))
    withTable("t1", "t2") {
      createTable("t1", cols, partitions)
      createTable("t2", cols, partitions)
      Seq("t1", "t2").foreach { t =>
        sql(s"INSERT INTO testcat.ns.$t VALUES (1, 9, 9, 10), (2, 9, 9, 20), " +
          s"(3, 8, 8, 30), (4, 7, 7, 40)")
      }

      // Selecting every key column keeps a pruning `ProjectExec` out of the plan. One would rebuild
      // the collection as the cross-product of the per-position alternatives, which does contain a
      // member covering all three positions, and the question would not arise.
      val query =
        """SELECT /*+ MERGE(a, b) */ a.k1, a.k2, a.k3, a.v, b.k1, b.k2, b.k3, b.v,
          |  SUM(b.v) OVER (PARTITION BY a.k1, b.k2, b.k3) AS s
          |FROM testcat.ns.t1 a JOIN testcat.ns.t2 b
          |ON a.k1 = b.k1 AND a.k2 = b.k2 AND a.k3 = b.k3
          |""".stripMargin

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
        val df = sql(query)
        val plan = df.queryExecution.executedPlan
        assert(collectAllShuffles(plan).isEmpty, "should not contain any shuffle")
        assert(collectAllGroupPartitions(plan).isEmpty,
          "the join's left member satisfies the window's distribution as it is")
        assert(plan.outputPartitioning.numPartitions == 4,
          "coalescing on (k2, k3) would leave 3 partitions and merge nothing that had to merge")
        checkAnswer(df, Seq(
          Row(1, 9, 9, 10, 1, 9, 9, 10, 10),
          Row(2, 9, 9, 20, 2, 9, 9, 20, 20),
          Row(3, 8, 8, 30, 3, 8, 8, 30, 30),
          Row(4, 7, 7, 40, 4, 7, 7, 40, 40)))
      }
    }
  }

  test("SPARK-58968: window top-k over PARTITION BY subset of partition keys coalesces " +
      "partitions") {
    // items is partitioned by (id, name). A top-k window that ranks by PARTITION BY id (a subset of
    // the partition keys) must coalesce the (1,'aa') and (1,'bb') partitions before ranking so that
    // id=1 is ranked across both rows and yields a single row. Otherwise each partition is ranked
    // independently and id=1 surfaces twice.
    //
    // The second spec repeats the key, so the required clustering carries a duplicate. The
    // projection is decided per partition expression, so a duplicate in the clustering cannot
    // change it - that case does not fail on its own, it only pins that the duplicate is harmless.
    val items_partitions = Array(identity("id"), identity("name"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      s"(1, 'aa', 10.0, cast('2020-01-01' as timestamp)), " +
      s"(1, 'bb', 20.0, cast('2020-01-01' as timestamp)), " +
      s"(2, 'cc', 30.0, cast('2020-01-01' as timestamp))")

    val expected = Seq(Row(1L, "bb", 20.0f), Row(2L, "cc", 30.0f))

    Seq("id", "id, id").foreach { partitionSpec =>
      val query =
        s"""SELECT id, name, price FROM (
           |  SELECT id, name, price,
           |    ROW_NUMBER() OVER (PARTITION BY $partitionSpec ORDER BY price DESC) rn
           |  FROM testcat.ns.$items
           |) t WHERE rn = 1
           |""".stripMargin

      // Result correctness does not depend on AQE: EnsureRequirements also runs in AQE's
      // queryStagePreparationRules and likewise skips the GroupPartitionsExec, ranking id=1
      // per-partition. Verify the wrong result under the default (AQE on) configuration.
      withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
        checkAnswer(sql(query), expected)
      }

      // The plan-shape assertion needs a static, fully-planned tree, so disable AQE here.
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
        val groupPartitions = collectAllGroupPartitions(sql(query).queryExecution.executedPlan)
        // The node has to project down to [id], not only coalesce: `name` is a partition key the
        // window does not group by, so coalescing on (id, name) would merge nothing.
        assert(groupPartitions.map(_.joinKeyPositions) == Seq(Some(Seq(0))),
          s"PARTITION BY $partitionSpec: GroupPartitionsExec expected to project to the subset " +
            "key [id] and coalesce the partitions sharing it")
      }
    }
  }

  test("SPARK-58968: window top-k over union output partitioning coalesces partitions") {
    // t1 and t2 are both partitioned by (id, name). With union output partitioning enabled, the
    // union reports a KeyedPartitioning over (id, name), so a top-k window over PARTITION BY id (a
    // strict subset) must still coalesce the (1,'aa') and (1,'bb') partitions coming from t1.
    val partitions = Array(identity("id"), identity("name"))
    withTable("t1", "t2") {
      createTable("t1", itemsColumns, partitions)
      sql("INSERT INTO testcat.ns.t1 VALUES " +
        "(1, 'aa', 10.0, cast('2020-01-01' as timestamp)), " +
        "(1, 'bb', 20.0, cast('2020-01-01' as timestamp))")
      createTable("t2", itemsColumns, partitions)
      sql("INSERT INTO testcat.ns.t2 VALUES (2, 'cc', 30.0, cast('2020-01-01' as timestamp))")

      val query =
        """SELECT id, name, price FROM (
          |  SELECT id, name, price,
          |    ROW_NUMBER() OVER (PARTITION BY id ORDER BY price DESC) rn
          |  FROM (
          |    SELECT id, name, price FROM testcat.ns.t1
          |    UNION ALL
          |    SELECT id, name, price FROM testcat.ns.t2
          |  )
          |) t WHERE rn = 1
          |""".stripMargin
      val expected = Seq(Row(1L, "bb", 20.0f), Row(2L, "cc", 30.0f))

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true") {
        val df = sql(query)
        checkAnswer(df, expected)
        assert(collectAllGroupPartitions(df.queryExecution.executedPlan).nonEmpty,
          "GroupPartitionsExec expected to coalesce union partitions sharing the key [id]")
      }
    }
  }

  test("SPARK-59492: remove the partial window group limit below a GroupPartitionsExec") {
    // (1, 'aa') is stored in two splits, so the reported KeyedPartitioning is not grouped and
    // EnsureRequirements coalesces the two splits with a GroupPartitionsExec to satisfy the final
    // WindowGroupLimit's clustered distribution. The partial limit node is below that grouping, so
    // it is not redundant in the work it saves and goes only where its own local sort goes with it:
    // every partition the final node ranks is a union of partitions the partial node ranked, and
    // the ordering the final node needs is re-established by a sort above the grouping.
    val partitions = Array(identity("id"), identity("name"))
    val orderedItems = "ordered_items"
    createTable(items, itemsColumns, partitions)
    // The same layout, with the source reporting the ordering the window below asks for.
    createTable(orderedItems, itemsColumns, partitions,
      ordering = Array(
        sort(column("id"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST),
        sort(column("name"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST),
        sort(column("price"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST)))
    Seq(items, orderedItems).foreach { table =>
      sql(s"INSERT INTO testcat.ns.$table VALUES " +
        s"(1, 'aa', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 20.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'cc', 30.0, cast('2020-01-01' as timestamp))")
    }

    def limitModes(plan: SparkPlan): Seq[WindowGroupLimitMode] =
      collect(plan) { case w: WindowGroupLimitExec => w.mode }

    def finalChild(plan: SparkPlan): SparkPlan =
      collectFirst(plan) { case w: WindowGroupLimitExec => w.child }.get

    // A stage boundary below the sort shows up as codegen wrappers around the grouping, and the
    // scan's projection sits between a limit node and the scan it reads.
    // One limit node is left, with one local sort in the whole plan and no global one.
    def assertFinalAloneWithOneLocalSort(plan: SparkPlan): Unit = {
      val limits = limitModes(plan)
      val sorts = collect(plan) { case s: SortExec => s }
      assert(limits == Seq(Final), s"expected the final limit alone, got $limits:\n$plan")
      assert(sorts.length == 1, s"expected one sort in total, got ${sorts.length}:\n$plan")
      assert(!sorts.head.global, s"expected the sort to be local:\n$plan")
    }

    // How many sort orders the scan reports: the two of the partition keys, or the source's own.
    def scanOrderingLength(plan: SparkPlan): Int =
      collect(plan) { case s: BatchScanExec => s }.head.outputOrdering.length

    // `price` is projected by both the window and the outer select: every row of a group shares its
    // (id, name), and answers are compared as multisets, so a row ranked in the wrong order is only
    // visible through the column that ranks it.
    def topKQuery(table: String, orderCol: String): DataFrame = sql(
      s"""SELECT id, name, price FROM (
         |  SELECT id, name, price, RANK() OVER (PARTITION BY id, name ORDER BY $orderCol) rk
         |  FROM testcat.ns.$table
         |) t WHERE rk = 1
         |""".stripMargin)

    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_PRESERVE_KEY_ORDERING_ON_COALESCE_ENABLED.key -> "true") {
      // Ranking by a partition key leaves no sort between the two limit nodes: the coalesced
      // partitions keep an ordering over the partition keys. With nothing above the grouping to
      // order the rows the final node ranks, the sort that fed the partial node is the one carrying
      // that ordering and stays where it is.
      // Every row of a group ties on the key it is ranked by, so all of them rank first.
      val byKey = topKQuery(items, "name")
      checkAnswer(byKey,
        Seq(Row(1L, "aa", 10.0f), Row(1L, "aa", 20.0f), Row(2L, "cc", 30.0f)))
      val byKeyPlan = byKey.queryExecution.executedPlan
      assertFinalAloneWithOneLocalSort(byKeyPlan)
      finalChild(byKeyPlan) match {
        case g: GroupPartitionsExec =>
          assert(unwrapWrappers(g.child).isInstanceOf[SortExec],
            s"expected the sort that fed the partial node below the grouping:\n$byKeyPlan")
        case other =>
          fail(s"expected the final limit to read the grouping, got $other:\n$byKeyPlan")
      }

      // Ranking by a non-key column loses the ordering when the splits are concatenated, so a sort
      // sits between the two limit nodes. That one orders the rows the final node ranks, which
      // makes the partial node's own sort dead: both the partial node and its sort go.
      val byPrice = topKQuery(items, "price")
      checkAnswer(byPrice, Seq(Row(1L, "aa", 10.0f), Row(2L, "cc", 30.0f)))
      val byPricePlan = byPrice.queryExecution.executedPlan
      assertFinalAloneWithOneLocalSort(byPricePlan)
      assert(unwrapWrappers(finalChild(byPricePlan)).isInstanceOf[SortExec],
        s"expected the sort above the grouping to be the one left:\n$byPricePlan")

      // A source that reports the ordering the window needs leaves the partial node without a sort
      // of its own. It is then the only cardinality reducer between the scan and the sort the
      // grouping forces above it, so removing it would hand that sort the whole scan: it stays.
      val reported = topKQuery(orderedItems, "price")
      val reportedPlan = reported.queryExecution.executedPlan
      checkAnswer(reported, Seq(Row(1L, "aa", 10.0f), Row(2L, "cc", 30.0f)))
      assert(scanOrderingLength(reportedPlan) == 3,
        s"expected the scan to report the source's own three sort orders:\n$reportedPlan")
      assert(limitModes(reportedPlan) == Seq(Final, Partial),
        s"expected both limit nodes, got ${limitModes(reportedPlan)}:\n$reportedPlan")
      assert(collectFirst(reportedPlan) {
        case w: WindowGroupLimitExec if w.mode == Partial => unwrapWrappers(w.child)
      }.exists(_.isInstanceOf[BatchScanExec]),
        s"expected the partial node to read the scan, with no sort of its own:\n$reportedPlan")
      assert(unwrapWrappers(finalChild(reportedPlan)).isInstanceOf[SortExec],
        s"expected the sort above the grouping to be the one left:\n$reportedPlan")
    }
  }

  test("SPARK-59564: combine adjacent aggregates across a GroupPartitionsExec") {
    // (1, 'aa') is stored in two splits, so the table's reported KeyedPartitioning is not grouped
    // and EnsureRequirements coalesces the two splits with a GroupPartitionsExec to satisfy the
    // final aggregate's clustered distribution. The partial and final aggregates are therefore not
    // adjacent, and the rule has to look through the grouping to reach the pair.
    val partitions = Array(identity("id"), identity("name"))
    createTable(items, itemsColumns, partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 10.0, cast('2020-01-01' as timestamp)), " +
      "(1, 'aa', 20.0, cast('2020-01-01' as timestamp)), " +
      "(2, 'bb', 30.0, cast('2020-01-01' as timestamp))")

    // Grouping on the partition keys themselves keeps the partial aggregate from projecting any of
    // them away, which is what lets the grouping be re-parented onto the scan it was reading.
    val query = s"SELECT id, name, count(*) FROM testcat.ns.$items GROUP BY id, name"
    val expected = Seq(Row(1L, "aa", 2L), Row(2L, "bb", 1L))

    def aggregates(plan: SparkPlan): Seq[BaseAggregateExec] =
      collect(plan) { case agg: BaseAggregateExec => agg }

    // The same pair over a `collect_set`, whose answer is order-insensitive, so the two plans can
    // be compared.
    val objectHashQuery =
      s"SELECT id, name, sort_array(collect_set(price)) FROM testcat.ns.$items GROUP BY id, name"

    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val objectHashExpected = withSQLConf(
          SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "false") {
        val plan = sql(query).queryExecution.executedPlan
        val aggs = aggregates(plan)
        assert(aggs.size == 2, s"expected the pair to be planned separately:\n$plan")
        assert(collectAllGroupPartitions(plan).nonEmpty,
          s"the grouping is what makes the pair non-adjacent:\n$plan")
        sql(objectHashQuery).collect()
      }

      withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "true") {
        val df = sql(query)
        checkAnswer(df, expected)
        val plan = df.queryExecution.executedPlan
        val aggs = aggregates(plan)
        assert(aggs.size == 1, s"expected one combined aggregate, got ${aggs.size}:\n$plan")
        assert(aggs.head.aggregateExpressions.forall(_.mode == Complete),
          s"expected the combined aggregate to be complete:\n$plan")
        // The grouping stays, and reads the scan the partial aggregate was reading: the combine
        // only drops the partial aggregate, which was the grouping's child.
        val grouping = collectAllGroupPartitions(plan)
        assert(grouping.size == 1, s"expected the grouping to stay, got ${grouping.size}:\n$plan")
        assert(unwrapWrappers(grouping.head.child).isInstanceOf[BatchScanExec],
          s"expected the grouping to read the scan:\n$plan")
        assert(ValidateRequirements.validate(plan), s"the combined plan has to hold up:\n$plan")

        // `ReplaceHashWithSortAgg` plans the combined aggregate sort-based once the regrouping
        // reports an ordering that satisfies the grouping, which the ordering the source derives
        // gives it, so the kind is the planner's to pick here.
        val objectHash = sql(objectHashQuery)
        checkAnswer(objectHash, objectHashExpected)
        val objectHashPlan = objectHash.queryExecution.executedPlan
        val objectHashAggs = aggregates(objectHashPlan)
        assert(objectHashAggs.size == 1 &&
          objectHashAggs.head.aggregateExpressions.forall(_.mode == Complete),
          s"expected one combined aggregate in complete mode:\n$objectHashPlan")
        assert(unwrapWrappers(collectAllGroupPartitions(objectHashPlan).head.child)
          .isInstanceOf[BatchScanExec],
          s"expected the grouping to read the scan:\n$objectHashPlan")
      }

      // AQE runs the rule from its stage-preparation rules, on a plan whose grouping was inserted
      // by the stage-preparation `EnsureRequirements` rather than by the initial planning pass, and
      // re-runs `EnsureRequirements` over the folded plan.
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
          SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "true") {
        val df = sql(query)
        checkAnswer(df, expected)
        val plan = df.queryExecution.executedPlan
        val aggs = aggregates(plan)
        assert(aggs.size == 1, s"expected one combined aggregate, got ${aggs.size}:\n$plan")
        assert(aggs.head.aggregateExpressions.forall(_.mode == Complete),
          s"expected the combined aggregate to be complete:\n$plan")
        val grouping = collectAllGroupPartitions(plan)
        assert(grouping.size == 1, s"expected the grouping to stay, got ${grouping.size}:\n$plan")
        assert(unwrapWrappers(grouping.head.child).isInstanceOf[BatchScanExec],
          s"expected the grouping to read the scan:\n$plan")
        assert(ValidateRequirements.validate(plan), s"the combined plan has to hold up:\n$plan")
      }
    }
  }

  test("SPARK-59564: combine across a grouping the partial aggregate narrowed") {
    // (1, 'aa') and (2, 'aa') are two splits sharing `name`. Grouping by `name` alone makes the
    // partial aggregate project `id` away, collapsing the scan's KP([id, name]) to
    // KP([name], isCollapsed = true), and the grouping coalesces the two splits on that narrowed
    // key. That key sits at position 0 of the narrowing but at position 1 of the scan's, so
    // re-parenting the grouping has to translate the positions it projects: keeping them would have
    // it group by `id`, where the two 'aa' rows land in different partitions and the final
    // aggregate returns a row per partition, a wrong answer rather than a slower plan.
    //
    // `max(id)` is what makes the shape: it keeps `id` in the scan's output, so the scan reports
    // the full KP([id, name]) and the narrowing happens at the partial aggregate, the node the fold
    // takes away. The narrowed key being collapsed is what `allowKeysSubsetOfPartitionKeys` is
    // needed for, the same way the SPARK-46367 test does.
    val partitions = Array(identity("id"), identity("name"))
    createTable(items, itemsColumns, partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 10.0, cast('2020-01-01' as timestamp)), " +
      "(2, 'aa', 20.0, cast('2020-01-01' as timestamp)), " +
      "(3, 'cc', 30.0, cast('2020-01-01' as timestamp))")

    val query = s"SELECT name, max(id), count(*) FROM testcat.ns.$items GROUP BY name"
    val expected = Seq(Row("aa", 2L, 2L), Row("cc", 3L, 1L))

    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "false") {
        val df = sql(query)
        checkAnswer(df, expected)
        assert(collectAllGroupPartitions(df.queryExecution.executedPlan).nonEmpty,
          s"expected the grouping the pair is separated by:\n${df.queryExecution.executedPlan}")
      }

      withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "true") {
        val df = sql(query)
        checkAnswer(df, expected)
        val plan = df.queryExecution.executedPlan
        val aggs = collect(plan) { case agg: BaseAggregateExec => agg }
        assert(aggs.size == 1, s"expected one combined aggregate, got ${aggs.size}:\n$plan")
        assert(aggs.head.aggregateExpressions.forall(_.mode == Complete),
          s"expected the combined aggregate to be complete:\n$plan")
        // The grouping stays, reading the scan with `name` translated to the position it holds
        // there, which is what keeps the coalescing the same one it did before.
        val grouping = collectAllGroupPartitions(plan)
        assert(grouping.size == 1, s"expected the grouping to stay, got ${grouping.size}:\n$plan")
        assert(grouping.head.joinKeyPositions == Some(Seq(1)),
          s"expected `name` translated to position 1 of the scan:\n$plan")
        assert(unwrapWrappers(grouping.head.child).isInstanceOf[BatchScanExec],
          s"expected the grouping to read the scan:\n$plan")
        assert(ValidateRequirements.validate(plan), s"the combined plan has to hold up:\n$plan")
      }
    }
  }

  test("SPARK-59564: combine where the scan reports the narrowed partitioning itself") {
    // Nothing references `id`, so the pruning takes it out of the scan's output and the scan
    // reports the keyed partitioning projected down to `name` on its own: the scan narrows, rather
    // than the partial aggregate under it. The grouping was therefore planned against that same
    // space, and re-parenting it changes no position, unlike the case above.
    val partitions = Array(identity("id"), identity("name"))
    createTable(items, itemsColumns, partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 10.0, cast('2020-01-01' as timestamp)), " +
      "(2, 'aa', 20.0, cast('2020-01-01' as timestamp)), " +
      "(3, 'cc', 30.0, cast('2020-01-01' as timestamp))")

    val query = s"SELECT name, count(*) FROM testcat.ns.$items GROUP BY name"
    val expected = Seq(Row("aa", 2L), Row("cc", 1L))

    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "false") {
        val plan = sql(query).queryExecution.executedPlan
        val aggs = collect(plan) { case agg: BaseAggregateExec => agg }
        assert(aggs.size == 2, s"expected the pair to be planned separately:\n$plan")
        // The scan reports `name` alone, and its keyed partitioning with it.
        val scan = collect(plan) { case s: BatchScanExec => s }.head
        assert(scan.output.map(_.name) == Seq("name"),
          s"expected `id` to be pruned out of the scan:\n$plan")
        scan.outputPartitioning match {
          case kp: KeyedPartitioning =>
            assert(kp.expressions == scan.output,
              s"expected the scan to report the narrowed keyed partitioning:\n$plan")
          case other => fail(s"expected a keyed partitioning, got $other:\n$plan")
        }
        assert(collectAllGroupPartitions(plan).nonEmpty,
          s"expected the grouping the pair is separated by:\n$plan")
      }

      withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "true") {
        val df = sql(query)
        checkAnswer(df, expected)
        val plan = df.queryExecution.executedPlan
        val aggs = collect(plan) { case agg: BaseAggregateExec => agg }
        assert(aggs.size == 1, s"expected one combined aggregate, got ${aggs.size}:\n$plan")
        assert(aggs.head.aggregateExpressions.forall(_.mode == Complete),
          s"expected the combined aggregate to be complete:\n$plan")
        val grouping = collectAllGroupPartitions(plan)
        assert(grouping.size == 1, s"expected the grouping to stay, got ${grouping.size}:\n$plan")
        // Nothing to translate: the positions index the space the scan reports already.
        assert(grouping.head.joinKeyPositions.isEmpty,
          s"expected the grouping to keep the positions it was planned with:\n$plan")
        assert(unwrapWrappers(grouping.head.child).isInstanceOf[BatchScanExec],
          s"expected the grouping to read the scan:\n$plan")
        assert(ValidateRequirements.validate(plan), s"the combined plan has to hold up:\n$plan")
      }
    }
  }

  test("SPARK-59564: the fold projects what the planner projects without a partial aggregate") {
    // With `bypassPartialAggregation`, the planner runs one `Complete` aggregate and has
    // `EnsureRequirements` satisfy its distribution, which for a grouping on part of the partition
    // keys gives a `GroupPartitionsExec` over the scan. That plan is what the fold has to reproduce
    // when the partial aggregation is planned and then taken away, so the positions come from the
    // planner rather than from this rule's own arithmetic.
    val partitions = Array(identity("id"), identity("name"))
    createTable(items, itemsColumns, partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 10.0, cast('2020-01-01' as timestamp)), " +
      "(2, 'aa', 20.0, cast('2020-01-01' as timestamp)), " +
      "(3, 'cc', 30.0, cast('2020-01-01' as timestamp))")

    val query = s"SELECT name, max(id), count(*) FROM testcat.ns.$items GROUP BY name"
    val expected = Seq(Row("aa", 2L, 2L), Row("cc", 3L, 1L))

    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      def projections(plan: SparkPlan): Seq[Option[Seq[Int]]] =
        collectAllGroupPartitions(plan).map(_.joinKeyPositions)

      // Plan and collect inside each block: `executedPlan` is lazy, so asking for it outside would
      // plan under the default config and the toggle would do nothing.
      val planned = withSQLConf(SQLConf.BYPASS_PARTIAL_AGGREGATION.key -> "true") {
        val df = sql(query)
        checkAnswer(df, expected)
        val plan = df.queryExecution.executedPlan
        val aggs = collect(plan) { case agg: BaseAggregateExec => agg }
        assert(aggs.size == 1 && aggs.head.aggregateExpressions.forall(_.mode == Complete),
          s"expected the planner to run one complete aggregate:\n$plan")
        assert(projections(plan).nonEmpty,
          s"expected the planner to satisfy the distribution with a grouping:\n$plan")
        projections(plan)
      }

      val folded = withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "true") {
        // The combined answer is asserted by the narrowed-grouping test, which runs the same query.
        // This one is about the plan the fold leaves, so that a wrong projection fails here rather
        // than being caught by the answer.
        val plan = sql(query).queryExecution.executedPlan
        assert(collect(plan) { case agg: BaseAggregateExec => agg }.size == 1,
          s"expected one combined aggregate:\n$plan")
        projections(plan)
      }

      assert(folded == planned,
        s"expected the fold to project what the planner does without a partial: $planned")
    }
  }

  test("SPARK-59564: combine adjacent sort aggregates across a GroupPartitionsExec") {
    // `max` over a string column cannot be planned as a hash aggregate, so the pair is a pair of
    // SortAggregateExecs, each of which needs its input ordered by the grouping keys. The ordering
    // the scan derives from its partition keys is that grouping, and the regrouping reports the key
    // ordering it keeps, so neither aggregate holds a sort of its own and none lands between the
    // pair: the fold takes the partial aggregate away and the regrouping reads the scan.
    val partitions = Array(identity("id"), identity("name"))
    createTable(items, itemsColumns, partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 10.0, cast('2020-01-01' as timestamp)), " +
      "(1, 'aa', 20.0, cast('2020-01-01' as timestamp)), " +
      "(2, 'bb', 30.0, cast('2020-01-01' as timestamp))")

    val query =
      s"SELECT id, name, max(cast(price as string)) FROM testcat.ns.$items GROUP BY id, name"
    val expected = Seq(Row(1L, "aa", "20.0"), Row(2L, "bb", "30.0"))

    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "false") {
        val plan = sql(query).queryExecution.executedPlan
        val aggs = collect(plan) { case agg: BaseAggregateExec => agg }
        assert(aggs.size == 2 && aggs.forall(_.isInstanceOf[SortAggregateExec]),
          s"expected a pair of sort aggregates:\n$plan")
        assert(collectAllGroupPartitions(plan).nonEmpty,
          s"the grouping is what makes the pair non-adjacent:\n$plan")
        // The source orders both, so neither aggregate holds a sort.
        assert(collect(plan) { case sort: SortExec => sort }.isEmpty,
          s"expected no sort feeding the pair:\n$plan")
      }

      withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "true") {
        val df = sql(query)
        checkAnswer(df, expected)
        val plan = df.queryExecution.executedPlan
        val aggs = collect(plan) { case agg: BaseAggregateExec => agg }
        assert(aggs.size == 1, s"expected one combined aggregate, got ${aggs.size}:\n$plan")
        assert(aggs.head.aggregateExpressions.forall(_.mode == Complete),
          s"expected the combined aggregate to be complete:\n$plan")
        assert(collect(plan) { case sort: SortExec => sort }.isEmpty,
          s"expected no sort left in the pair:\n$plan")
        val grouping = collectAllGroupPartitions(plan)
        assert(grouping.size == 1, s"expected the grouping to stay:\n$plan")
        assert(unwrapWrappers(grouping.head.child).isInstanceOf[BatchScanExec],
          s"expected the grouping to read the scan:\n$plan")
        assert(ValidateRequirements.validate(plan), s"the combined plan has to hold up:\n$plan")
      }

      // The sort handling is for the shape both orderings off leaves: the partial aggregate holds a
      // sort of its own and the regrouping reports none, so the final aggregate needs one as well,
      // and the fold takes the partial aggregate's sort with the aggregate.
      withSQLConf(
          SQLConf.V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_PRESERVE_KEY_ORDERING_ON_COALESCE_ENABLED.key -> "false") {
        withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "false") {
          val plan = sql(query).queryExecution.executedPlan
          // Two sorts, one for the partial aggregate and one the final one reads.
          assert(collect(plan) { case sort: SortExec => sort }.size == 2,
            s"expected two sorts feeding the pair:\n$plan")
        }

        withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "true") {
          val df = sql(query)
          checkAnswer(df, expected)
          val plan = df.queryExecution.executedPlan
          val aggs = collect(plan) { case agg: BaseAggregateExec => agg }
          assert(aggs.size == 1, s"expected one combined aggregate, got ${aggs.size}:\n$plan")
          assert(aggs.head.aggregateExpressions.forall(_.mode == Complete),
            s"expected the combined aggregate to be complete:\n$plan")
          val sorts = collect(plan) { case sort: SortExec => sort }
          assert(sorts.size == 1 && !sorts.head.global,
            s"expected the sort above the grouping to be the one left:\n$plan")
          assert(unwrapWrappers(sorts.head.child).isInstanceOf[GroupPartitionsExec],
            s"expected the sort to read the grouping:\n$plan")
          assert(collectAllGroupPartitions(plan).size == 1,
            s"expected the grouping to stay:\n$plan")
          assert(ValidateRequirements.validate(plan), s"the combined plan has to hold up:\n$plan")
        }
      }

      // The bail's shape has a sort between the pair, which needs the regrouping not to report the
      // ordering it kept: the derived ordering still leaves the partial aggregate no sort to give
      // up, so the pair is left alone rather than handing the sort the whole scan.
      withSQLConf(
          SQLConf.V2_BUCKETING_PRESERVE_KEY_ORDERING_ON_COALESCE_ENABLED.key -> "false",
          SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "true") {
        val df = sql(query)
        checkAnswer(df, expected)
        val plan = df.queryExecution.executedPlan
        val aggs = collect(plan) { case agg: BaseAggregateExec => agg }
        assert(aggs.size == 2,
          s"the derived ordering leaves the partial aggregate no sort to give up either:\n$plan")
        // One sort, the one the grouping forced above itself, and the partial aggregate reads the
        // scan directly.
        val sorts = collect(plan) { case sort: SortExec => sort }
        assert(sorts.size == 1 && !sorts.head.global, s"expected one local sort:\n$plan")
        assert(unwrapWrappers(sorts.head.child).isInstanceOf[GroupPartitionsExec],
          s"expected the sort to read the grouping:\n$plan")
        assert(aggs.exists { agg =>
          unwrapWrappers(agg.child).isInstanceOf[BatchScanExec]
        }, s"expected the partial aggregate to read the scan, with no sort of its own:\n$plan")
      }
    }
  }

  test("SPARK-59564: combine adjacent sort aggregates across a narrowed grouping") {
    // `max(cast(id as string))` cannot be planned as a hash aggregate, and keeps `id` in the scan's
    // output, so the grouping is handed the full keyed partitioning and the positions it projects
    // have to be translated onto `name`. The sort feeding the partial aggregate stays under it: the
    // ordering the scan derives is `(id, name)`, which does not order `name`, while the regrouping
    // reports the key ordering it kept, which does, so nothing lands between the pair.
    val partitions = Array(identity("id"), identity("name"))
    createTable(items, itemsColumns, partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 10.0, cast('2020-01-01' as timestamp)), " +
      "(2, 'aa', 20.0, cast('2020-01-01' as timestamp)), " +
      "(3, 'cc', 30.0, cast('2020-01-01' as timestamp))")

    val query = s"SELECT name, max(cast(id as string)) FROM testcat.ns.$items GROUP BY name"
    val expected = Seq(Row("aa", "2"), Row("cc", "3"))

    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "false") {
        val plan = sql(query).queryExecution.executedPlan
        val aggs = collect(plan) { case agg: BaseAggregateExec => agg }
        assert(aggs.size == 2 && aggs.forall(_.isInstanceOf[SortAggregateExec]),
          s"expected a pair of sort aggregates:\n$plan")
        assert(collectAllGroupPartitions(plan).nonEmpty,
          s"expected the grouping the pair is separated by:\n$plan")
        // One sort, the one the partial aggregate reads.
        assert(collect(plan) { case sort: SortExec => sort }.size == 1,
          s"expected one sort feeding the pair:\n$plan")
      }

      withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "true") {
        val df = sql(query)
        checkAnswer(df, expected)
        val plan = df.queryExecution.executedPlan
        val aggs = collect(plan) { case agg: BaseAggregateExec => agg }
        assert(aggs.size == 1, s"expected one combined aggregate, got ${aggs.size}:\n$plan")
        assert(aggs.head.aggregateExpressions.forall(_.mode == Complete),
          s"expected the combined aggregate to be complete:\n$plan")
        val grouping = collectAllGroupPartitions(plan)
        assert(grouping.size == 1, s"expected the grouping to stay, got ${grouping.size}:\n$plan")
        assert(grouping.head.joinKeyPositions == Some(Seq(1)),
          s"expected `name` translated to position 1 of the scan:\n$plan")
        // The sort the partial aggregate read stays under the regrouping, which is what orders the
        // rows the combined aggregate reads.
        val sorts = collect(plan) { case sort: SortExec => sort }
        assert(sorts.size == 1 && !sorts.head.global,
          s"expected one local sort:\n$plan")
        assert(unwrapWrappers(grouping.head.child).isInstanceOf[SortExec],
          s"expected the sort to stay under the grouping:\n$plan")
        assert(ValidateRequirements.validate(plan), s"the combined plan has to hold up:\n$plan")
      }
    }
  }

  test("SPARK-59564: keep the pair where the source already orders the aggregate's input") {
    // The source reports the ordering the sort aggregate needs, so the partial aggregate holds no
    // sort of its own. With the regrouping reporting no ordering, a sort still lands between the
    // pair: removing the partial aggregate would then hand that sort the whole scan instead of the
    // partial aggregate's output, which is the trade
    // `spark.sql.execution.pushDownLocalSort.throughCardinalityReducer` declines by default. The
    // grouping report is what the bail's shape needs, so it is turned off here; the same pair over
    // an unordered source keeps its own sort below the partial aggregate and is the shape the sort
    // aggregate test above combines.
    val partitions = Array(identity("id"), identity("name"))
    val orderedItems = "ordered_aggregate_items"
    createTable(orderedItems, itemsColumns, partitions,
      ordering = Array(
        sort(column("id"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST),
        sort(column("name"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST),
        sort(column("price"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST)))
    sql(s"INSERT INTO testcat.ns.$orderedItems VALUES " +
      "(1, 'aa', 10.0, cast('2020-01-01' as timestamp)), " +
      "(1, 'aa', 20.0, cast('2020-01-01' as timestamp)), " +
      "(2, 'bb', 30.0, cast('2020-01-01' as timestamp))")

    val query =
      s"SELECT id, name, max(cast(price as string)) FROM testcat.ns.$orderedItems GROUP BY id, name"
    val expected = Seq(Row(1L, "aa", "20.0"), Row(2L, "bb", "30.0"))

    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_PRESERVE_KEY_ORDERING_ON_COALESCE_ENABLED.key -> "false") {
      withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "false") {
        checkAnswer(sql(query), expected)
      }

      withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "true") {
        val df = sql(query)
        checkAnswer(df, expected)
        val plan = df.queryExecution.executedPlan
        val aggs = collect(plan) { case agg: BaseAggregateExec => agg }
        assert(aggs.size == 2, s"expected the pair to be kept, got ${aggs.size}:\n$plan")
        // One sort, the one the grouping forced above itself, and the partial aggregate reads the
        // scan directly.
        val sorts = collect(plan) { case sort: SortExec => sort }
        assert(sorts.size == 1 && !sorts.head.global, s"expected one local sort:\n$plan")
        assert(unwrapWrappers(sorts.head.child).isInstanceOf[GroupPartitionsExec],
          s"expected the sort to read the grouping:\n$plan")
        assert(collect(plan) { case agg: BaseAggregateExec => agg }.exists { agg =>
          unwrapWrappers(agg.child).isInstanceOf[BatchScanExec]
        }, s"expected the partial aggregate to read the scan, with no sort of its own:\n$plan")
      }
    }
  }

  test("SPARK-59564: keep the sort below the partial aggregate where no sort is crossed") {
    // A hash pair needs no ordering above it, so no sort lands between the aggregates and the one
    // the partial aggregate reads is the only one in the pair. Folding takes that aggregate away
    // and leaves the sort where it is, under the regrouping.
    //
    // `SORT BY` in the subquery is that sort. It survives the optimizer because a `sum` over a
    // float is order sensitive, and the aggregate is a hash aggregate, so nothing above the pair
    // asks for an ordering and none is inserted between them.
    val partitions = Array(identity("id"), identity("name"))
    createTable(items, itemsColumns, partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 10.0, cast('2020-01-01' as timestamp)), " +
      "(1, 'aa', 20.0, cast('2020-01-01' as timestamp)), " +
      "(2, 'bb', 30.0, cast('2020-01-01' as timestamp))")

    val query = s"SELECT id, name, sum(price) FROM " +
      s"(SELECT * FROM testcat.ns.$items SORT BY price) GROUP BY id, name"
    val expected = Seq(Row(1L, "aa", 30.0d), Row(2L, "bb", 30.0d))

    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "false") {
        val plan = sql(query).queryExecution.executedPlan
        val aggs = collect(plan) { case agg: BaseAggregateExec => agg }
        assert(aggs.size == 2 && aggs.forall(_.isInstanceOf[HashAggregateExec]),
          s"expected a pair of hash aggregates:\n$plan")
        assert(collectAllGroupPartitions(plan).nonEmpty,
          s"the grouping is what makes the pair non-adjacent:\n$plan")
        // One sort, the one the partial aggregate reads.
        assert(collect(plan) { case sort: SortExec => sort }.size == 1,
          s"expected one sort feeding the partial aggregate:\n$plan")
      }

      withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "true") {
        val df = sql(query)
        checkAnswer(df, expected)
        val plan = df.queryExecution.executedPlan
        val aggs = collect(plan) { case agg: BaseAggregateExec => agg }
        assert(aggs.size == 1, s"expected one combined aggregate, got ${aggs.size}:\n$plan")
        assert(aggs.head.aggregateExpressions.forall(_.mode == Complete),
          s"expected the combined aggregate to be complete:\n$plan")
        val sorts = collect(plan) { case sort: SortExec => sort }
        assert(sorts.size == 1 && !sorts.head.global, s"expected one local sort:\n$plan")
        val grouping = collectAllGroupPartitions(plan)
        assert(grouping.size == 1, s"expected the grouping to stay, got ${grouping.size}:\n$plan")
        assert(unwrapWrappers(grouping.head.child).isInstanceOf[SortExec],
          s"expected the sort to stay under the grouping:\n$plan")
        assert(ValidateRequirements.validate(plan), s"the combined plan has to hold up:\n$plan")
      }
    }
  }

  test("SPARK-59022: keyed shuffle follows the declared partition key order") {
    val cols = Array(
      Column.create("id", LongType),
      Column.create("dt", StringType))
    val partitions = Array[Transform](identity("dt"), identity("id"))

    createTable("nt", cols, partitions)
    // The scan reports its keys sorted on the full key: [('2020', 2), ('2021', 1)]. Narrowing them
    // to `[id]` gives [2, 1], which is not sorted -- projecting a sorted sequence onto a subset of
    // key positions does not preserve sortedness.
    sql("INSERT INTO testcat.ns.nt VALUES (2, '2020'), (1, '2021')")

    withTable("t1") {
      sql("CREATE TABLE t1 (id BIGINT, data STRING) USING parquet")
      sql("INSERT INTO t1 VALUES (1, 'a'), (2, 'b')")

      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "false",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        // `length(dt) > 2` is not pushed down, so `dt` reaches the scan while the projection above
        // it drops the column, narrowing the KeyedPartitioning to `[identity(id)]`.
        val df = sql(
          """
            |SELECT nt.id, t1.data
            |FROM (SELECT id FROM testcat.ns.nt WHERE length(dt) > 2) nt
            |JOIN t1 ON nt.id = t1.id
            |""".stripMargin)
        val plan = df.queryExecution.executedPlan
        // Only the v1 side is shuffled, onto the narrowed KeyedPartitioning of the v2 side, and
        // nothing re-groups the v2 side -- so the shuffle is the only thing that can align them.
        assert(collectShuffles(plan).length == 1)
        assert(collectGroupPartitions(plan).isEmpty)
        checkAnswer(df, Seq(Row(1L, "a"), Row(2L, "b")))
      }
    }
  }

  test("SPARK-59022: keyed shuffle follows the declared partition key order over a union") {
    val cols = Array(
      Column.create("id", LongType),
      Column.create("data", StringType))
    val partitions = Array[Transform](identity("id"))

    createTable("nt1", cols, partitions)
    createTable("nt2", cols, partitions)
    // `UnionExec` concatenates its children's partition keys in child order, so the merged keys are
    // [3, 4] ++ [1, 2]. They are unique, hence grouped, and no projection is involved, hence not
    // narrowed -- but they are not sorted.
    sql("INSERT INTO testcat.ns.nt1 VALUES (3, 'c'), (4, 'd')")
    sql("INSERT INTO testcat.ns.nt2 VALUES (1, 'a'), (2, 'b')")

    withTable("t1") {
      sql("CREATE TABLE t1 (id BIGINT, x STRING) USING parquet")
      sql("INSERT INTO t1 VALUES (1, 'x'), (2, 'x'), (3, 'x'), (4, 'x')")

      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(
          """
            |SELECT u.id, u.data, t1.x
            |FROM (SELECT * FROM testcat.ns.nt1 UNION ALL SELECT * FROM testcat.ns.nt2) u
            |JOIN t1 ON u.id = t1.id
            |""".stripMargin)
        val plan = df.queryExecution.executedPlan
        // Only the v1 side is shuffled, onto the union's KeyedPartitioning, and nothing re-groups
        // the union -- so the shuffle is the only thing that can align them.
        assert(collectShuffles(plan).length == 1)
        assert(collectGroupPartitions(plan).isEmpty)
        checkAnswer(df, Seq(
          Row(1L, "a", "x"), Row(2L, "b", "x"), Row(3L, "c", "x"), Row(4L, "d", "x")))
      }

      // The plan-shape assertions above need AQE off, but the wrong results were live in the
      // default configuration, so pin the answer with AQE on as well.
      withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
        checkAnswer(
          sql(
            """
              |SELECT u.id, u.data, t1.x
              |FROM (SELECT * FROM testcat.ns.nt1 UNION ALL SELECT * FROM testcat.ns.nt2) u
              |JOIN t1 ON u.id = t1.id
              |""".stripMargin),
          Seq(Row(1L, "a", "x"), Row(2L, "b", "x"), Row(3L, "c", "x"), Row(4L, "d", "x")))
      }
    }
  }

  test("SPARK-59027: v2 bucketed table with subset join keys left-outer joining v1 table") {
    // Same shape as the SPARK-58988 test above, but LEFT OUTER: `ShuffledJoin` then exposes only
    // the left side's partitioning, so no `PartitioningCollection` invariant compares the two
    // sides' declared keys at planning time. If the order declared by `createShuffleSpec` and the
    // physical layouts of the two sides (`GroupPartitionsExec` on the keyed side, the shuffle
    // partitioner on the other) ever diverged, this join would silently lose matches instead of
    // failing planning, so the answer check is the guard here. The unmatched row distinguishes a
    // legitimate outer-join null from a lost match.
    val cols = Array(
      Column.create("c1", LongType),
      Column.create("c2", StringType),
      Column.create("dt", StringType))
    val partitions = Array(identity("dt"), bucket(16, "c1"))

    createTable("iceberg_t3", cols, partitions)
    sql("INSERT INTO testcat.ns.iceberg_t3 VALUES " +
      "(2, 'cc', '2020'), (1, 'aa', '2021'), (3, 'ee', '2022')")

    withTable("t1") {
      sql("CREATE TABLE t1 (c1 BIGINT, c2 STRING) USING parquet")
      sql("INSERT INTO t1 VALUES (1, 'aa'), (2, 'cc')")

      withSQLConf(
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql("SELECT * FROM testcat.ns.iceberg_t3 t0 LEFT JOIN t1 ON t0.c1 = t1.c1")
        val plan = df.queryExecution.executedPlan
        // Only the v1 side is re-shuffled; the v2 side is regrouped onto the join key instead.
        assert(collectShuffles(plan).length == 1)
        assert(collectGroupPartitions(plan).length == 1)
        checkAnswer(df, Seq(
          Row(1L, "aa", "2021", 1L, "aa"),
          Row(2L, "cc", "2020", 2L, "cc"),
          Row(3L, "ee", "2022", null, null)))
      }
    }
  }

  test("SPARK-58968: non-grouped KeyedPartitioning with PARTITION BY subset of partition keys " +
      "coalesces partitions") {
    // `numRowsPerSplit = 1`, so the two rows sharing (1, 'aa') produce two splits for that key and
    // the scan reports a non-grouped KeyedPartitioning([id, name]). A plain window (no
    // WindowGroupLimit above it) is the only operator requiring ClusteredDistribution([id]) here,
    // so the GroupPartitionsExec inserted for it must both coalesce the duplicate (1, 'aa') splits
    // and project down to [id]. Coalescing alone leaves id=1 on two partitions.
    val items_partitions = Array(identity("id"), identity("name"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      s"(1, 'aa', 10.0, cast('2020-01-01' as timestamp)), " +
      s"(1, 'aa', 15.0, cast('2020-01-01' as timestamp)), " +
      s"(1, 'bb', 20.0, cast('2020-01-01' as timestamp)), " +
      s"(2, 'cc', 30.0, cast('2020-01-01' as timestamp))")

    val query =
      s"""SELECT id, name, price, SUM(price) OVER (PARTITION BY id) AS s
         |FROM testcat.ns.$items
         |""".stripMargin
    val expected = Seq(
      Row(1L, "aa", 10.0f, 45.0), Row(1L, "aa", 15.0f, 45.0), Row(1L, "bb", 20.0f, 45.0),
      Row(2L, "cc", 30.0f, 30.0))

    withSQLConf(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      checkAnswer(sql(query), expected)
    }

    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val groupPartitions =
        collectAllGroupPartitions(sql(query).queryExecution.executedPlan)
      assert(groupPartitions.map(_.joinKeyPositions) == Seq(Some(Seq(0))),
        "the GroupPartitionsExec must project to the cluster key [id], not only coalesce the " +
          "duplicate (id, name) splits")
    }
  }

  test("SPARK-58968: no GroupPartitionsExec when projecting to the cluster keys coalesces " +
      "nothing") {
    // Every id has exactly one name, so projecting KeyedPartitioning([id, name]) down to [id]
    // leaves the same number of partitions. Every id already lives on a single partition, so the
    // partitioning satisfies ClusteredDistribution([id]) as it is. Inserting a GroupPartitionsExec
    // would only add a CoalescedRDD layer and narrow the reported partitioning to [id].
    val items_partitions = Array(identity("id"), identity("name"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      s"(1, 'aa', 10.0, cast('2020-01-01' as timestamp)), " +
      s"(2, 'bb', 20.0, cast('2020-01-01' as timestamp)), " +
      s"(3, 'cc', 30.0, cast('2020-01-01' as timestamp))")

    val query =
      s"""SELECT id, name, price, SUM(price) OVER (PARTITION BY id) AS s
         |FROM testcat.ns.$items
         |""".stripMargin
    val expected = Seq(
      Row(1L, "aa", 10.0f, 10.0), Row(2L, "bb", 20.0f, 20.0), Row(3L, "cc", 30.0f, 30.0))

    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val df = sql(query)
      checkAnswer(df, expected)
      val plan = df.queryExecution.executedPlan
      assert(collectAllGroupPartitions(plan).isEmpty,
        "projecting to [id] coalesces nothing, so no GroupPartitionsExec is needed")
      assert(collectAllShuffles(plan).isEmpty, "no shuffle either")
    }
  }

  test("SPARK-57881: storage-partitioned join leverages union output KeyedPartitioning to " +
      "avoid shuffle") {
    val cols = Array(
      Column.create("id", LongType),
      Column.create("data", StringType))
    val partitions = Array(identity("id"))
    withTable("t1", "t2", "t3") {
      createTable("t1", cols, partitions)
      sql("INSERT INTO testcat.ns.t1 VALUES (1, 'a1'), (2, 'a2')")
      createTable("t2", cols, partitions)
      sql("INSERT INTO testcat.ns.t2 VALUES (2, 'b2'), (3, 'b3')")
      createTable("t3", cols, partitions)
      sql("INSERT INTO testcat.ns.t3 VALUES (1, 'c1'), (2, 'c2'), (3, 'c3')")

      // Disable AQE for a deterministic, fully-planned tree to inspect.
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true") {
        val df = sql(
          """SELECT /*+ MERGE(u, t3) */ u.id, u.data, t3.data AS t3data
            |FROM (
            |  SELECT id, data FROM testcat.ns.t1
            |  UNION ALL
            |  SELECT id, data FROM testcat.ns.t2
            |) u
            |JOIN testcat.ns.t3 ON u.id = t3.id
            |""".stripMargin)
        val plan = df.queryExecution.executedPlan
        // The union reports a KeyedPartitioning over `id`, which the SMJ leverages for a
        // storage-partitioned join, so no shuffle is needed.
        assert(collectShuffles(plan).isEmpty)
        checkAnswer(df,
          Seq(Row(1, "a1", "c1"), Row(2, "a2", "c2"), Row(2, "b2", "c2"), Row(3, "b3", "c3")))
      }
    }
  }

  test("SPARK-57881: storage-partitioned join over union: compatible expressions, " +
      "disjoint child partition keys") {
    // Both children are partitioned by identity(id) (compatible expressions) but hold
    // disjoint key sets: t1=[1,2], t2=[3,4]. The union merges the keys into [1,2,3,4];
    // because no key repeats across children, the merged KeyedPartitioning is already
    // grouped, so no GroupPartitionsExec is needed on the union side. t3 carries the same
    // keys in the same order, so SPJ matches the two legs directly without a shuffle.
    val cols = Array(Column.create("id", LongType), Column.create("data", StringType))
    val partitions = Array(identity("id"))
    withTable("t1", "t2", "t3") {
      createTable("t1", cols, partitions)
      sql("INSERT INTO testcat.ns.t1 VALUES (1, 'a1'), (2, 'a2')")
      createTable("t2", cols, partitions)
      sql("INSERT INTO testcat.ns.t2 VALUES (3, 'b3'), (4, 'b4')")
      createTable("t3", cols, partitions)
      sql("INSERT INTO testcat.ns.t3 VALUES (1, 'c1'), (2, 'c2'), (3, 'c3'), (4, 'c4')")

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true") {
        val df = sql(
          """SELECT /*+ MERGE(u, t3) */ u.id, u.data, t3.data AS t3data
            |FROM (
            |  SELECT id, data FROM testcat.ns.t1
            |  UNION ALL
            |  SELECT id, data FROM testcat.ns.t2
            |) u
            |JOIN testcat.ns.t3 ON u.id = t3.id
            |""".stripMargin)
        val plan = df.queryExecution.executedPlan

        // The merged descriptor carries the concatenation of the children's keys; disjoint
        // keys leave it grouped, which the SMJ consumes directly.
        val union = collect(plan) { case u: UnionExec => u }.head
        val kp = union.outputPartitioning.asInstanceOf[physical.KeyedPartitioning]
        assert(kp.numPartitions == 4, "one key per physical partition of the concatenation")
        assert(kp.isGrouped, "disjoint child keys merge without duplicates")

        assert(collectShuffles(plan).isEmpty, "no shuffle: merged grouped keys match t3")
        assert(collectGroupPartitions(plan).isEmpty,
          "no GroupPartitionsExec: merged keys are already grouped and aligned")
        checkAnswer(df, Seq(
          Row(1, "a1", "c1"), Row(2, "a2", "c2"), Row(3, "b3", "c3"), Row(4, "b4", "c4")))
      }
    }
  }

  test("SPARK-57881: storage-partitioned join over union: compatible expressions, " +
      "union keys are a strict subset of the other leg") {
    // Expressions are compatible (both identity(id)), but the join legs carry different
    // partition key sets: the union (t1=[1,2] UNION t2=[2,3]) groups to [1,2,3] while t3
    // holds [1,2,3,4,5]. The merged KeyedPartitioning has a duplicate key (2 from both
    // children), so isGrouped=false and EnsureRequirements inserts a GroupPartitionsExec.
    // With pushPartValues enabled, SPJ computes the superset [1,2,3,4,5] and pads the union
    // side with empty partitions for the missing keys 4 and 5, avoiding a shuffle. With
    // pushPartValues disabled the key mismatch cannot be reconciled, so both legs shuffle.
    val cols = Array(Column.create("id", LongType), Column.create("data", StringType))
    val partitions = Array(identity("id"))
    withTable("t1", "t2", "t3") {
      createTable("t1", cols, partitions)
      sql("INSERT INTO testcat.ns.t1 VALUES (1, 'a1'), (2, 'a2')")
      createTable("t2", cols, partitions)
      sql("INSERT INTO testcat.ns.t2 VALUES (2, 'b2'), (3, 'b3')")
      createTable("t3", cols, partitions)
      sql("INSERT INTO testcat.ns.t3 VALUES (1, 'c1'), (2, 'c2'), (3, 'c3'), (4, 'c4'), (5, 'c5')")

      // (pushPartValues, partition filtering, expected alignment of both legs; a shuffled leg
      // has none): filtering narrows the 5-key superset to the [1,2,3] intersection.
      Seq((true, false, 5), (true, true, 3), (false, false, 0), (false, true, 0)).foreach {
        case (pushPartValues, filter, expected) =>
          withSQLConf(
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
              SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
              SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushPartValues.toString,
              SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> filter.toString) {
            val df = sql(
              """SELECT /*+ MERGE(u, t3) */ u.id, u.data, t3.data AS t3data
                |FROM (
                |  SELECT id, data FROM testcat.ns.t1
                |  UNION ALL
                |  SELECT id, data FROM testcat.ns.t2
                |) u
                |JOIN testcat.ns.t3 ON u.id = t3.id
                |""".stripMargin)
            val plan = df.queryExecution.executedPlan

            // The merged descriptor is ungrouped regardless of the pushPartValues flag, since
            // key 2 is duplicated across the two children.
            val union = collect(plan) { case u: UnionExec => u }.head
            val kp = union.outputPartitioning.asInstanceOf[physical.KeyedPartitioning]
            assert(!kp.isGrouped, "overlapping child keys merge with duplicates")

            val shuffles = collectShuffles(plan)
            val groupPartitions = collectGroupPartitions(plan)
            if (pushPartValues) {
              // Narrowing the pushed-down key groups never brings a shuffle back.
              assert(shuffles.isEmpty, "no shuffle: keys pushed to both legs, filtered or not")
              assert(groupPartitions.nonEmpty &&
                groupPartitions.forall(_.outputPartitioning.numPartitions === expected),
                s"both legs aligned to the $expected-key list")
            } else {
              assert(shuffles.length == 2,
                "both legs shuffled when keys mismatch and pushPartValues is off")
              assert(groupPartitions.isEmpty,
                "GroupPartitionsExec is dropped once a shuffle is inserted")
            }
            // Inner join: keys 4 and 5 have no match on the union side.
            checkAnswer(df, Seq(
              Row(1, "a1", "c1"), Row(2, "a2", "c2"), Row(2, "b2", "c2"), Row(3, "b3", "c3")))
          }
      }
    }
  }

  test("SPARK-57881: storage-partitioned join over union: compatible expressions, " +
      "the other leg is a strict subset of the union keys") {
    // Expressions compatible (identity(id)); partition keys mismatch in the other direction:
    // the union (t1=[1,2] UNION t2=[2,3,4]) groups to [1,2,3,4] while t3 only holds [2,3].
    // SPJ pushes the superset [1,2,3,4] to t3, padding keys 1 and 4 with empty partitions.
    // No shuffle.
    val cols = Array(Column.create("id", LongType), Column.create("data", StringType))
    val partitions = Array(identity("id"))
    withTable("t1", "t2", "t3") {
      createTable("t1", cols, partitions)
      sql("INSERT INTO testcat.ns.t1 VALUES (1, 'a1'), (2, 'a2')")
      createTable("t2", cols, partitions)
      sql("INSERT INTO testcat.ns.t2 VALUES (2, 'b2'), (3, 'b3'), (4, 'b4')")
      createTable("t3", cols, partitions)
      sql("INSERT INTO testcat.ns.t3 VALUES (2, 'c2'), (3, 'c3')")

      // (partition filtering, expected alignment of both legs): the [1,2,3,4] superset, or the
      // [2,3] intersection when filtering drops the groups t3 cannot match.
      Seq(4 -> false, 2 -> true).foreach {
        case (expected, filter) =>
          withSQLConf(
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
              SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
              SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> filter.toString) {
            val df = sql(
              """SELECT /*+ MERGE(u, t3) */ u.id, u.data, t3.data AS t3data
                |FROM (
                |  SELECT id, data FROM testcat.ns.t1
                |  UNION ALL
                |  SELECT id, data FROM testcat.ns.t2
                |) u
                |JOIN testcat.ns.t3 ON u.id = t3.id
                |""".stripMargin)
            val plan = df.queryExecution.executedPlan

            // Narrowing the pushed-down key groups never brings a shuffle back.
            assert(collectShuffles(plan).isEmpty, "no shuffle: keys pushed to the t3 leg")
            val groupPartitions = collectGroupPartitions(plan)
            assert(groupPartitions.nonEmpty &&
              groupPartitions.forall(_.outputPartitioning.numPartitions === expected),
              s"both legs aligned to the $expected-key list")
            // Inner join: only ids 2 and 3 match.
            checkAnswer(df, Seq(
              Row(2, "a2", "c2"), Row(2, "b2", "c2"), Row(3, "b3", "c3")))
          }
      }
    }
  }

  test("SPARK-57881: storage-partitioned join over union: bucket transform partitioning") {
    val cols = Array(Column.create("id", LongType), Column.create("data", StringType))
    val partitions = Array(bucket(4, "id"))
    withTable("t1", "t2", "t3") {
      createTable("t1", cols, partitions)
      sql("INSERT INTO testcat.ns.t1 VALUES (1, 'a1'), (2, 'a2')")
      createTable("t2", cols, partitions)
      sql("INSERT INTO testcat.ns.t2 VALUES (2, 'b2'), (3, 'b3')")
      createTable("t3", cols, partitions)
      sql("INSERT INTO testcat.ns.t3 VALUES (1, 'c1'), (2, 'c2'), (3, 'c3')")

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true") {
        val df = sql(
          """SELECT /*+ MERGE(u, t3) */ u.id, u.data, t3.data AS t3data
            |FROM (
            |  SELECT id, data FROM testcat.ns.t1
            |  UNION ALL
            |  SELECT id, data FROM testcat.ns.t2
            |) u
            |JOIN testcat.ns.t3 ON u.id = t3.id
            |""".stripMargin)
        val plan = df.queryExecution.executedPlan

        // The union reports a KeyedPartitioning whose expression is the `bucket(4, id)` transform.
        val union = collect(plan) { case u: UnionExec => u }.head
        val kp = union.outputPartitioning.asInstanceOf[physical.KeyedPartitioning]
        assert(kp.expressions.length == 1 && kp.expressions.head.isInstanceOf[TransformExpression],
          "merged KeyedPartitioning carries the bucket transform expression")

        assert(collectShuffles(plan).isEmpty, "no shuffle: SPJ over the bucket transform")
        checkAnswer(df,
          Seq(Row(1, "a1", "c1"), Row(2, "a2", "c2"), Row(2, "b2", "c2"), Row(3, "b3", "c3")))
      }
    }
  }

  test("SPARK-57881: storage-partitioned join over union: a union leg is entirely " +
      "runtime-pruned") {
    // The merged descriptor is built from each leg's unfiltered `inputPartitions`, while the union
    // RDD concatenates each leg's `filteredPartitions` (pruned splits kept as `None`). Here dynamic
    // partition filtering prunes the entire t1 leg (only t3 ids [3, 4] survive), so this guards
    // that the per-leg partition-count == partitionKeys.length alignment holds under pruning.
    val cols = Array(Column.create("id", LongType), Column.create("data", StringType))
    val partitions = Array(identity("id"))
    withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
        SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
        SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "false",
        SQLConf.DYNAMIC_PARTITION_PRUNING_FALLBACK_FILTER_RATIO.key -> "10") {
      withTable("t1", "t2", "t3") {
        createTable("t1", cols, partitions)
        sql("INSERT INTO testcat.ns.t1 VALUES (1, 'a1'), (2, 'a2')")
        createTable("t2", cols, partitions)
        sql("INSERT INTO testcat.ns.t2 VALUES (3, 'b3'), (4, 'b4')")
        createTable("t3", cols, partitions)
        sql("INSERT INTO testcat.ns.t3 VALUES (1, 'c1'), (2, 'c2'), (3, 'c3'), (4, 'c4')")

        val df = sql(
          """SELECT /*+ MERGE(u, t3) */ u.id, u.data, t3.data AS t3data
            |FROM (
            |  SELECT id, data FROM testcat.ns.t1
            |  UNION ALL
            |  SELECT id, data FROM testcat.ns.t2
            |) u
            |JOIN testcat.ns.t3 ON u.id = t3.id
            |WHERE t3.data IN ('c3', 'c4')
            |""".stripMargin)
        val plan = df.queryExecution.executedPlan

        // The merged descriptor carries the concatenation of both legs' unfiltered keys
        // ([1, 2] ++ [3, 4]), independent of runtime pruning.
        val union = collect(plan) { case u: UnionExec => u }.head
        val kp = union.outputPartitioning.asInstanceOf[physical.KeyedPartitioning]
        assert(kp.numPartitions == 4,
          "merged descriptor keeps one key per unfiltered physical partition of both legs")

        assert(collectShuffles(plan).isEmpty, "no shuffle: merged grouped keys match t3")

        // Force execution, then verify the t1 leg is entirely runtime-pruned (all `None`) while
        // its keys still live in the merged descriptor above.
        checkAnswer(df, Seq(Row(3, "b3", "c3"), Row(4, "b4", "c4")))
        val unionScans = collectScans(union)
        assert(unionScans.exists(_.filteredPartitions.forall(_.isEmpty)),
          "one union leg must be entirely pruned to None while its keys remain in the descriptor")
      }
    }
  }

  test("SPARK-58558: SPJ on a join key column partitioned by multiple transforms") {
    // Partition expressions outnumber the join keys because `id` is partitioned twice, but
    // every join key is covered, so SPJ works with default configs.
    val items_partitions = Array(bucket(8, "id"), identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        "(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        "(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(bucket(8, "item_id"), identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(1, 42.0, cast('2020-01-01' as timestamp)), " +
        "(2, 19.5, cast('2020-02-01' as timestamp))")

    val df = createJoinTestDF(Seq("id" -> "item_id"))
    val shuffles = collectShuffles(df.queryExecution.executedPlan)
    assert(shuffles.isEmpty, "should not contain any shuffle")
    checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0), Row(2, "bb", 10.0, 19.5)))
  }

  test("SPARK-58974: the collapse skew guard applies regardless of requireAllClusterKeys") {
    // Same shape as "SPARK-46367: narrowing projection requires allowKeysSubsetOfPartitionKeys":
    // items is partitioned by (id, name) and id=1 maps to two of its partitions, so projecting
    // `name` away narrows [id, name] to [id] and collapses the keys to [1, 1, 2].
    //
    // The collapse skew guard describes a risk that does not depend on which key sets count as
    // matching, so it must apply for either value of `requireAllClusterKeys`. It used to sit inside
    // the `requireAllClusterKeys = false` arm of the key matching, so with that setting enabled
    // such a partitioning was grouped anyway -- taking exactly the exposure
    // `allowKeysSubsetOfPartitionKeys` exists to gate, with nobody opting in.
    createTable(items, itemsColumns, Array(identity("id"), identity("name")))
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      s"(1, 'bb', 41.0, cast('2020-01-01' as timestamp)), " +
      s"(2, 'cc', 10.0, cast('2020-01-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array(identity("item_id")))
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
      s"(2, 11.0, cast('2020-01-01' as timestamp))")

    val query =
      s"""
         |${selectWithMergeJoinHint("sub", "p")}
         |sub.id, p.price AS purchase_price
         |FROM (SELECT id FROM testcat.ns.$items WHERE name >= 'aa') sub
         |JOIN testcat.ns.$purchases p
         |ON sub.id = p.item_id
         |""".stripMargin
    val expected = Seq(Row(1, 42.0), Row(1, 42.0), Row(2, 11.0))

    for {
      requireAll <- Seq(true, false)
      allowSubset <- Seq(true, false)
      keyedShuffle <- Seq(true, false)
    } {
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_DISTRIBUTION.key -> requireAll.toString,
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> keyedShuffle.toString,
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key ->
            allowSubset.toString) {
        val settings = s"requireAllClusterKeys=$requireAll, v2BucketingShuffle=$keyedShuffle"
        val df = sql(query)
        val plan = df.queryExecution.executedPlan

        val collapsed = keyedPartitioningsOf(collect(plan) { case p: ProjectExec => p })
          .filter(_.isCollapsed)
        assert(collapsed.exists(!_.isGrouped),
          "this test needs a collapsed, ungrouped partitioning to be meaningful")

        // Count over the whole plan, so a shuffle or a grouping anywhere in it is caught, not
        // only the ones inside the join subtree.
        val groupPartitions = collectAllGroupPartitions(plan)
        val shuffles = collectAllShuffles(plan)
        if (allowSubset) {
          // The opt-in is the only way to keep the coalescing, and it must work for either value
          // of `requireAllClusterKeys` -- before the fix it was reachable only for `false`.
          assert(groupPartitions.nonEmpty, s"$settings: the opt-in must restore the coalescing")
          assert(shuffles.isEmpty, s"$settings: the opt-in must avoid the shuffles")
        } else {
          // `requireAllClusterKeys` says which key sets count as matching; it does not authorise
          // coalescing a collapsed partitioning, so the guard behaves the same either way.
          assert(groupPartitions.isEmpty,
            s"$settings must not coalesce a collapsed partitioning without " +
              "allowKeysSubsetOfPartitionKeys")
          // Both sides are shuffled, unless `v2BucketingShuffleEnabled` lets the refused side be
          // laid out on the other side's declared partition keys.
          val expectedShuffles = if (keyedShuffle) 1 else 2
          assert(shuffles.size == expectedShuffles,
            s"$settings must shuffle instead, on $expectedShuffles side(s)")
        }
        checkAnswer(df, expected)
      }
    }
  }

  private def createTsTable(name: String, partitions: Array[Transform]): Unit = {
    createTable(name, columns, partitions)
    sql(s"INSERT INTO testcat.ns.$name VALUES " +
      s"(1, 'aa', cast('2020-01-01' as timestamp)), " +
      s"(2, 'bb', cast('2021-06-01' as timestamp))")
  }

  test("SPARK-59120: reduced partition keys are read at the types they were built with") {
    // The join reduces the identity side onto the year key space, so its keys become `IntegerType`
    // years while the partitioning still reports `identity(ts)`, declaring `TimestampType`. With
    // the subset opt-in on, AQE re-runs `EnsureRequirements` over the already reduced children,
    // and its `createShuffleSpec` projects and sorts those keys. The mechanism is in
    // `ShuffleSpecSuite`'s "createShuffleSpec sorts the projected keys at their built-with types".
    withTable("t_identity", "t_years") {
      createTsTable("t_identity", Array(identity("ts")))
      createTsTable("t_years", Array(years("ts")))

      val query =
        s"""${selectWithMergeJoinHint("a", "b")} a.id, b.data
           |FROM testcat.ns.t_identity a JOIN testcat.ns.t_years b ON a.ts = b.ts
           |""".stripMargin

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
        val df = sql(query)
        checkAnswer(df, Seq(Row(1, "aa"), Row(2, "bb")))
        assert(collectShuffles(df.queryExecution.executedPlan).isEmpty,
          "the two sides are reduced onto one key space, so they stay co-partitioned")
      }
    }
  }

  test("SPARK-59120: a second join with a non-reducing side plans on the reduced keys") {
    // The first join reduces the identity side onto the year key space and reports the reduced
    // expression `years(a.ts)`, so the second join's identity side reduces onto it as well and
    // the whole query plans without a shuffle.
    withTable("t_identity", "t_years", "t_identity2") {
      createTsTable("t_identity", Array(identity("ts")))
      createTsTable("t_years", Array(years("ts")))
      createTsTable("t_identity2", Array(identity("ts")))

      val query =
        """SELECT /*+ MERGE(a, b), MERGE(a, c) */ a.id, c.data
          |FROM testcat.ns.t_identity a JOIN testcat.ns.t_years b ON a.ts = b.ts
          |JOIN testcat.ns.t_identity2 c ON a.ts = c.ts
          |""".stripMargin

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
        val df = sql(query)
        checkAnswer(df, Seq(Row(1, "aa"), Row(2, "bb")))
        assert(collectAllShuffles(df.queryExecution.executedPlan).isEmpty,
          "the second join reduces onto the type-correct reported expression")
      }
    }
  }

  test("SPARK-59120: another child is shuffled onto the type-correct reduced keys") {
    // The reduced side's expression is reported as `years(a.ts)`, which describes the reduced
    // keys, so `canCreatePartitioning`'s shape gate accepts the reduced layout and only the
    // unpartitioned side is shuffled onto it.
    withTable("t_identity", "t_years", "t_plain") {
      createTsTable("t_identity", Array(identity("ts")))
      createTsTable("t_years", Array(years("ts")))
      createTsTable("t_plain", Array.empty[Transform])

      val query =
        """SELECT /*+ MERGE(a, b), MERGE(c) */ a.id, c.data
          |FROM testcat.ns.t_identity a JOIN testcat.ns.t_years b ON a.ts = b.ts
          |JOIN testcat.ns.t_plain c ON a.ts = c.ts
          |""".stripMargin

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
        val df = sql(query)
        checkAnswer(df, Seq(Row(1, "aa"), Row(2, "bb")))
        assert(collectAllShuffles(df.queryExecution.executedPlan).size == 1,
          "the second join shuffles only the unpartitioned side, onto the years(ts) layout")
      }
    }
  }
  test("SPARK-59057: several splits per partition key are grouped without " +
      "allowKeysSubsetOfPartitionKeys") {
    // The scan reports one partition key per split, so a table with two splits for the same
    // (id, dept) value already has duplicate keys before any projection. Dropping dept maps
    // (1, 'x'), (1, 'x') onto 1 and (2, 'y') onto 2: two distinct keys before, two after, so the
    // projection collapsed nothing. Grouping merges only the two splits that already shared a key,
    // which is what happens for any partitioning that never went through a projection, so it must
    // not need the opt-in.
    val cols = Array(
      Column.create("id", LongType),
      Column.create("dept", StringType),
      Column.create("data", StringType))
    val t2cols = Array(Column.create("id", LongType), Column.create("data", StringType))
    withTable("t1", "t2") {
      createTable("t1", cols, Array(identity("id"), identity("dept")))
      sql("INSERT INTO testcat.ns.t1 VALUES (1, 'x', 'a1'), (1, 'x', 'a2'), (2, 'y', 'a3')")
      createTable("t2", t2cols, Array(identity("id")))
      sql("INSERT INTO testcat.ns.t2 VALUES (1, 'b1'), (2, 'b2')")

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "false") {
        // `dept RLIKE ...` has no V2 translation, so the scan must output dept and the Project
        // above the Filter is what drops it.
        val df = sql(
          """SELECT /*+ MERGE(u, t2) */ u.id, t2.data
            |FROM (SELECT id FROM testcat.ns.t1 WHERE dept RLIKE 'x|y') u
            |JOIN testcat.ns.t2 ON u.id = t2.id
            |""".stripMargin)
        val plan = df.queryExecution.executedPlan

        val projected = keyedPartitioningsOf(collect(plan) { case p: ProjectExec => p })
        assert(projected.exists(kp => !kp.isGrouped && !kp.isCollapsed),
          "this test needs an ungrouped partitioning that the projection did not collapse")

        assert(collectAllGroupPartitions(plan).nonEmpty,
          "the duplicate splits must be grouped, no opt-in needed")
        assert(collectAllShuffles(plan).isEmpty, "grouping must replace the shuffles")
        checkAnswer(df, Seq(Row(1, "b1"), Row(1, "b1"), Row(2, "b2")))
      }
    }
  }

  test("SPARK-59057: filtering partition keys out is not a key collapse") {
    // With partition filtering on, an inner join plans both sides on the intersection of their
    // partition keys, so a side that had more keys ends up with fewer than it reported. That is
    // pruning rather than merging, and counting it as a collapse would make the sticky flag refuse
    // grouping further up the plan. Note that these nodes neither project nor reduce, so this pins
    // the gate that keeps a pruning-only node from reporting a collapse at all. The node that does
    // prune a collapsed key is the next test.
    val cols = Array(Column.create("id", LongType), Column.create("data", StringType))
    withTable("t1", "t2", "t3") {
      createTable("t1", cols, Array(identity("id")))
      sql("INSERT INTO testcat.ns.t1 VALUES (1, 'a1'), (2, 'a2'), (3, 'a3')")
      createTable("t2", cols, Array(identity("id")))
      sql("INSERT INTO testcat.ns.t2 VALUES (1, 'b1'), (2, 'b2')")
      createTable("t3", cols, Array(identity("id")))
      sql("INSERT INTO testcat.ns.t3 VALUES (1, 'c1'), (2, 'c2')")

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "false") {
        val df = sql(
          """SELECT id, count(*) AS cnt FROM (
            |  SELECT /*+ MERGE(t1, t2) */ t1.id FROM testcat.ns.t1 JOIN testcat.ns.t2
            |  ON t1.id = t2.id
            |  UNION ALL
            |  SELECT id FROM testcat.ns.t3
            |) GROUP BY id
            |""".stripMargin)
        val plan = df.queryExecution.executedPlan

        val groupPartitions = collectAllGroupPartitions(plan)
        val keyed = keyedPartitioningsOf(groupPartitions)
        assert(keyed.nonEmpty, "the join must be planned as a storage-partitioned join")
        assert(keyed.forall(!_.isCollapsed),
          "key 3 was filtered out, not merged into another partition")
        assert(collectAllShuffles(plan).isEmpty,
          "nothing collapsed, so the aggregate above the union must not need a shuffle")
        checkAnswer(df, Seq(Row(1, 2), Row(2, 2)))
      }
    }
  }

  test("SPARK-59057: a shuffle built from a template that collapsed nothing needs no opt-in") {
    // The chain apache#58316 built for the shuffle-template path, with the expectation the collapse
    // semantics call for. items is partitioned by (id, name) with *unique* ids, so projecting
    // `name` away drops a key position but loses no distinct key, so nothing collapsed. purchases
    // reports no partitioning, so with v2BucketingShuffleEnabled its side is shuffled using the
    // projected partitioning as the template, still true under SPARK-59050: the shuffled output
    // carries the unknown-keys marker and the join's right-outer arm exposes it. That leg declares
    // every key t3 declares, so the union merges the keys and carries the marker onto them, and
    // the final aggregate groups the union's partitions instead of re-shuffling them. What stays
    // exercised for 58316: the template carries no collapse and needs no opt-in either way.
    createTable(items, itemsColumns, Array(identity("id"), identity("name")))
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
      s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
      s"(2, 11.0, cast('2020-01-01' as timestamp)), " +
      s"(3, 19.5, cast('2020-02-01' as timestamp))")

    createTable("t3", Array(Column.create("id", LongType)), Array(identity("id")))
    sql("INSERT INTO testcat.ns.t3 VALUES (1), (2)")

    val query =
      s"""
         |SELECT id, COUNT(*) AS cnt FROM (
         |  ${selectWithMergeJoinHint("sub", "p")}
         |  p.item_id AS id
         |  FROM (SELECT id FROM testcat.ns.$items WHERE name >= 'aa') sub
         |  RIGHT OUTER JOIN testcat.ns.$purchases p
         |  ON sub.id = p.item_id
         |  UNION ALL
         |  SELECT id FROM testcat.ns.t3
         |) GROUP BY id
         |""".stripMargin

    Seq(false, true).foreach { allowSubset =>
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> allowSubset.toString) {
        val df = sql(query)
        checkAnswer(df, Seq(Row(1L, 2L), Row(2L, 2L), Row(3L, 1L)))
        val plan = df.queryExecution.executedPlan

        // The template the shuffled side is laid out on carries no collapse, the point this
        // test was written for, independent of the opt-in.
        val keyed = collectAllShuffles(plan).map(_.outputPartitioning).collect {
          case kp: physical.KeyedPartitioning => kp
        }
        assert(keyed.size == 1,
          s"allowSubset=$allowSubset: the purchases side re-shuffles onto the template")
        assert(!keyed.head.isCollapsed,
          "the ids were unique, so dropping `name` collapsed nothing for the template")
        assert(keyed.head.mayContainUnknownPartitionKeys,
          "the re-shuffled output may hold keys outside the declared set (SPARK-59050)")
        // The marked leg reaches the union through the right-outer arm. It declares {1, 2, 3},
        // which covers t3's {1, 2}, so the keys merge and the marker travels onto them; the
        // aggregate then groups those partitions rather than paying an exchange.
        val union = collect(plan) { case u: UnionExec => u }.head
        val merged = union.outputPartitioning match {
          case kp: physical.KeyedPartitioning => kp
          case other => fail(s"the union should merge the legs' keys, got $other")
        }
        assert(merged.mayContainUnknownPartitionKeys,
          s"the merged layout must carry the marked leg's marker, got $merged")
        assert(collectAllGroupPartitions(plan).size == 1,
          s"allowSubset=$allowSubset: the aggregate groups the union's partitions:\n$plan")
        assert(collectAllShuffles(plan).size == 1,
          s"allowSubset=$allowSubset: the template re-shuffle is the only exchange:\n$plan")
      }
    }
  }

  test("SPARK-59057: a collapse is reported when the splits are distributed, not replicated") {
    // Under partially clustered distribution `GroupPartitionsExec` spreads a key's splits over one
    // partition each instead of replicating them, so the partitions it emits never hold more than
    // one split. The collapse has to be read off the key groups it keeps, or this whole mode
    // silently reports nothing collapsed. Here dropping `name` maps the distinct keys (1, 'aa')
    // and (1, 'bb') onto key 1, which is exactly the state the gate exists for.
    createTable(items, itemsColumns, Array(identity("id"), identity("name")))
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      s"(1, 'bb', 41.0, cast('2020-01-01' as timestamp)), " +
      s"(2, 'cc', 10.0, cast('2020-01-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array(identity("item_id")))
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
      s"(1, 44.0, cast('2020-01-02' as timestamp)), " +
      s"(2, 11.0, cast('2020-01-01' as timestamp))")

    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true") {
      val df = sql(s"${selectWithMergeJoinHint("i", "p")} i.id, i.name, p.price " +
        s"FROM testcat.ns.$items i JOIN testcat.ns.$purchases p ON p.item_id = i.id")
      val plan = df.queryExecution.executedPlan

      val distributing = collectAllGroupPartitions(plan).filter(_.distributePartitions)
      assert(distributing.nonEmpty, "this test needs a distributing GroupPartitionsExec")
      val keyed = keyedPartitioningsOf(distributing)
      assert(keyed.nonEmpty && keyed.forall(_.isCollapsed),
        "dropping `name` merged two distinct keys, however the splits are laid out afterwards")
      checkAnswer(df, Seq(Row(1, "aa", 42.0), Row(1, "aa", 44.0),
        Row(1, "bb", 42.0), Row(1, "bb", 44.0), Row(2, "cc", 11.0)))
    }
  }

  test("SPARK-59057: a collapse confined to keys the other side filters out is not one") {
    // items is partitioned by `identity(id)` with ids 0, 4, 5 and purchases by `bucket(4, item_id)`
    // holding only bucket 1, so items' keys are reduced onto buckets [0, 0, 1], three distinct ids
    // onto two buckets. Bucket 0 is then dropped by partition filtering, since purchases has
    // no rows for it, so the only key the grouping outputs is bucket 1, covering the single id 5.
    // Counting distinct keys before the filtering reports a collapse (2 < 3) for a partitioning
    // where nothing was merged, and the flag is sticky, so it would keep saying so downstream.
    createTable(items, itemsColumns, Array(identity("id")))
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      s"(0, 'aa', 39.0, cast('2020-01-01' as timestamp)), " +
      s"(4, 'bb', 40.0, cast('2020-01-01' as timestamp)), " +
      s"(5, 'cc', 41.0, cast('2020-01-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array(bucket(4, "item_id")))
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      s"(5, 42.0, cast('2020-01-01' as timestamp))")

    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "false") {
      val df = sql(s"${selectWithMergeJoinHint("i", "p")} i.id, p.price " +
        s"FROM testcat.ns.$items i JOIN testcat.ns.$purchases p ON p.item_id = i.id")
      val plan = df.queryExecution.executedPlan

      val keyed = keyedPartitioningsOf(collectAllGroupPartitions(plan))
      assert(keyed.nonEmpty, "the reduced join must be planned as a storage-partitioned join")
      assert(keyed.forall(!_.isCollapsed),
        "the only surviving key covers one source id, so nothing was merged")
      checkAnswer(df, Seq(Row(5, 42.0)))
    }
  }

  test("SPARK-59057: reducing keys onto a coarser transform collapses keys") {
    // `identity(item_id)` reduced onto `bucket(4, id)` maps several ids onto one bucket, so keys
    // that were distinct in the source land on the same key. One output partition then covers what
    // were separate id partitions. That is a collapse, and unlike a projection it drops no key
    // position, so the old provenance flag missed it.
    createTable(items, itemsColumns, Array(bucket(4, "id")))
    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      s"(0, 'aa', 39.0, cast('2020-01-01' as timestamp)), " +
      s"(4, 'bb', 40.0, cast('2020-01-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array(identity("item_id")))
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      s"(0, 42.0, cast('2020-01-01' as timestamp)), " +
      s"(4, 44.0, cast('2020-01-15' as timestamp))")

    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      val df = sql(s"${selectWithMergeJoinHint("i", "p")} i.id, p.price " +
        s"FROM testcat.ns.$items i JOIN testcat.ns.$purchases p ON p.item_id = i.id")
      val plan = df.queryExecution.executedPlan

      val keyed = keyedPartitioningsOf(collectAllGroupPartitions(plan))
      assert(keyed.nonEmpty, "the reduced join must be planned as a storage-partitioned join")
      assert(keyed.exists(_.isCollapsed),
        "the side whose keys were reduced onto a coarser transform reports a collapse")
      checkAnswer(df, Seq(Row(0, 42.0), Row(4, 44.0)))
    }
  }

  /**
   * Asserts that the plan's shuffles (in tree order) are all `KeyedPartitioning`s carrying the
   * given `mayContainUnknownPartitionKeys` flags (a `KeyedPartitioning` produced by
   * `KeyedShuffleSpec.createPartitioning` always carries the marker).
   */
  private def assertShuffleMayContainUnknownPartitionKeys(
      plan: SparkPlan,
      expected: Seq[Boolean]): Unit = {
    val shuffles = collectAllShuffles(plan)
    assert(shuffles.size === expected.size,
      s"expected ${expected.size} shuffles, got ${shuffles.size}:\n$plan")
    shuffles.zip(expected).foreach { case (shuffle, hasUnknown) =>
      shuffle.outputPartitioning match {
        case k: KeyedPartitioning =>
          assert(k.mayContainUnknownPartitionKeys === hasUnknown,
            s"expected shuffle output mayContainUnknownPartitionKeys=$hasUnknown, got " +
              s"${k.mayContainUnknownPartitionKeys}:\n$plan")
        case p =>
          fail(s"expected a KeyedPartitioning shuffle, got $p:\n$plan")
      }
    }
  }

  /**
   * Asserts that the plan's single join of `joinType` reports a keyed output partitioning whose
   * leaves all carry the given `mayContainUnknownPartitionKeys` state.
   */
  private def assertJoinMayContainUnknownPartitionKeys(
      plan: SparkPlan,
      joinType: JoinType,
      expected: Boolean): Unit = {
    val joins = collect(plan) { case j: ShuffledJoin if j.joinType == joinType => j }
    assert(joins.size === 1, s"expected one ${joinType.sql} join:\n$plan")
    val leaves = physical.PartitioningCollection.flatten(joins.head.outputPartitioning)
      .collect { case k: KeyedPartitioning => k }
    assert(leaves.nonEmpty && leaves.forall(_.mayContainUnknownPartitionKeys === expected),
      s"expected ${joinType.sql} output mayContainUnknownPartitionKeys=$expected, got " +
        s"$leaves:\n$plan")
  }

  test("SPARK-59050: SPJ: one-side shuffle with out-of-set keys loses matches in a following " +
    "SPJ join") {
    // a: keyed on id, keys {1, 2}. t: v1 parquet, keys {1, 2, 3}. u: keyed on id, keys {1, 2, 3}.
    // With shuffle.enabled, a RIGHT OUTER JOIN t shuffles t onto a's declared keys {1, 2}; t's
    // id=3 row is out-of-set, so the join output's partitioning has unknown keys. A following
    // storage-partitioned join against u must not trust it and falls back to a shuffle.
    createTable("a", columns, Array(identity("id")))
    createTable("u", columns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.a VALUES (1, 'a1', NULL), (2, 'a2', NULL)")
    sql("INSERT INTO testcat.ns.u VALUES (1, 'u1', NULL), (2, 'u2', NULL), (3, 'u3', NULL)")

    withTable("t") {
      sql("CREATE TABLE t (id INT, data STRING) USING parquet")
      sql("INSERT INTO t VALUES (1, 't1'), (2, 't2'), (3, 't3')")

      val query =
        """
          |SELECT r.id, u.data
          |FROM (SELECT t.id AS id FROM testcat.ns.a a RIGHT OUTER JOIN t ON a.id = t.id) r
          |JOIN testcat.ns.u u ON r.id = u.id
          |""".stripMargin
      val expected = Seq(Row(1, "u1"), Row(2, "u2"), Row(3, "u3"))

      // Baseline: no SPJ -> all three rows.
      withSQLConf(SQLConf.V2_BUCKETING_ENABLED.key -> "false") {
        checkAnswer(sql(query), expected)
      }

      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(query)
        checkAnswer(df, expected)
        // Two one-side shuffles: t onto a's keys, then the first join's output (unknown-keyed)
        // onto u's keys. Both are keyed with unknown partition keys; neither join GPEs.
        assertShuffleMayContainUnknownPartitionKeys(df.queryExecution.executedPlan,
          Seq(true, true))
        assert(collectGroupPartitions(df.queryExecution.executedPlan).isEmpty,
          s"second join must not storage-partition on an unknown-keyed layout, got: " +
            df.queryExecution.executedPlan)
      }
    }
  }

  test("SPARK-59050: SPJ: preserved non-keyed side of outer join falls back to shuffle " +
    "downstream") {
    // Same hazard for every outer join type whose preserved side is the non-keyed table: the
    // one-side shuffle marks the preserved side's partitioning as having unknown keys, so a
    // downstream storage-partitioned join against a larger key set must fall back to a shuffle.
    createTable("a", columns, Array(identity("id")))
    createTable("u", columns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.a VALUES (1, 'a1', NULL), (2, 'a2', NULL)")
    sql("INSERT INTO testcat.ns.u VALUES (1, 'u1', NULL), (2, 'u2', NULL), (3, 'u3', NULL)")

    withTable("t") {
      sql("CREATE TABLE t (id INT, data STRING) USING parquet")
      sql("INSERT INTO t VALUES (1, 't1'), (2, 't2'), (3, 't3')")

      val expected = Seq(Row(1, "u1"), Row(2, "u2"), Row(3, "u3"))

      // RIGHT OUTER preserves the non-keyed t on the right.
      val rightQuery =
        """
          |SELECT r.id, u.data
          |FROM (SELECT t.id AS id FROM testcat.ns.a a RIGHT OUTER JOIN t ON a.id = t.id) r
          |JOIN testcat.ns.u u ON r.id = u.id
          |""".stripMargin
      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(rightQuery)
        checkAnswer(df, expected)
        assertShuffleMayContainUnknownPartitionKeys(df.queryExecution.executedPlan,
          Seq(true, true))
        assert(collectGroupPartitions(df.queryExecution.executedPlan).isEmpty,
          s"downstream join must not storage-partition on an unknown-keyed layout, got: " +
            df.queryExecution.executedPlan)
      }

      // The merged key retains t's undeclared id=3, which u declares in its own partition.
      val fullQuery =
        """
          |SELECT r.id, u.data
          |FROM (SELECT coalesce(a.id, t.id) AS id
          |      FROM testcat.ns.a a FULL OUTER JOIN t ON a.id = t.id) r
          |JOIN testcat.ns.u u ON r.id = u.id
          |""".stripMargin
      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(fullQuery)
        checkAnswer(df, expected)
        val plan = df.queryExecution.executedPlan
        assertJoinMayContainUnknownPartitionKeys(plan, FullOuter, expected = true)
        assertShuffleMayContainUnknownPartitionKeys(plan, Seq(true, true))
        assert(collectGroupPartitions(plan).isEmpty, plan)
      }

      // t LEFT OUTER JOIN a preserves the non-keyed t on the left.
      val leftQuery =
        """
          |SELECT r.id, u.data
          |FROM (SELECT t.id AS id FROM t LEFT OUTER JOIN testcat.ns.a a ON t.id = a.id) r
          |JOIN testcat.ns.u u ON r.id = u.id
          |""".stripMargin
      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(leftQuery)
        checkAnswer(df, expected)
        assertShuffleMayContainUnknownPartitionKeys(df.queryExecution.executedPlan,
          Seq(true, true))
        assert(collectGroupPartitions(df.queryExecution.executedPlan).isEmpty,
          s"downstream join must not storage-partition on an unknown-keyed layout, got: " +
            df.queryExecution.executedPlan)
      }
    }
  }

  test("SPARK-59050: SPJ: keyed preserved side of outer join still uses the one-side shuffle") {
    // a (keyed) preserved on the left, t (non-keyed) nullable on the right: t is shuffled onto
    // a's keys (its partitioning is marked as having unknown keys), but the LEFT OUTER join exposes
    // only a's accurate partitioning, so the one-side shuffle stays sound and the downstream SPJ
    // still runs (no shuffle for the second join).
    createTable("a", columns, Array(identity("id")))
    createTable("u", columns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.a VALUES (1, 'a1', NULL), (2, 'a2', NULL)")
    sql("INSERT INTO testcat.ns.u VALUES (1, 'u1', NULL), (2, 'u2', NULL), (3, 'u3', NULL)")

    withTable("t") {
      sql("CREATE TABLE t (id INT, data STRING) USING parquet")
      sql("INSERT INTO t VALUES (1, 't1'), (2, 't2'), (3, 't3')")

      val query =
        """
          |SELECT r.id, u.data
          |FROM (SELECT a.id AS id FROM testcat.ns.a a LEFT OUTER JOIN t ON a.id = t.id) r
          |JOIN testcat.ns.u u ON r.id = u.id
          |""".stripMargin
      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(query)
        checkAnswer(df, Seq(Row(1, "u1"), Row(2, "u2")))
        assertShuffleMayContainUnknownPartitionKeys(df.queryExecution.executedPlan,
          Seq(true))
        assert(collectGroupPartitions(df.queryExecution.executedPlan).nonEmpty,
          s"downstream join should storage-partition on the accurate keyed layout, got: " +
            df.queryExecution.executedPlan)
      }
    }
  }

  test("SPARK-59050: SPJ: one-side shuffle with out-of-set keys loses matches in a following " +
      "SPJ join (bucket)") {
    // Same hazard as the identity variant, but the keyed sides are partitioned by bucket(4, id):
    // a covers buckets {0, 1, 2} (ids 0, 1, 2), while t holds id 3 (bucket 3), which a does
    // not, so the one-side shuffle misplaces t's bucket-3 row while still declaring a's layout.
    // `id` is LONG because `BucketFunction` binds its value argument to LongType.
    val cols = Array(Column.create("id", LongType), Column.create("data", StringType))
    createTable("a", cols, Array(bucket(4, "id")))
    createTable("u", cols, Array(bucket(4, "id")))
    sql("INSERT INTO testcat.ns.a VALUES (0, 'a0'), (1, 'a1'), (2, 'a2')")
    sql("INSERT INTO testcat.ns.u VALUES (0, 'u0'), (1, 'u1'), (2, 'u2'), (3, 'u3')")

    withTable("t") {
      sql("CREATE TABLE t (id BIGINT, data STRING) USING parquet")
      sql("INSERT INTO t VALUES (0, 't0'), (1, 't1'), (2, 't2'), (3, 't3')")

      val query =
        """
          |SELECT r.id, u.data
          |FROM (SELECT t.id AS id FROM testcat.ns.a a RIGHT OUTER JOIN t ON a.id = t.id) r
          |JOIN testcat.ns.u u ON r.id = u.id
          |""".stripMargin
      val expected = Seq(Row(0L, "u0"), Row(1L, "u1"), Row(2L, "u2"), Row(3L, "u3"))

      // Baseline: no SPJ -> all four rows.
      withSQLConf(SQLConf.V2_BUCKETING_ENABLED.key -> "false") {
        checkAnswer(sql(query), expected)
      }

      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(query)
        checkAnswer(df, expected)
        assertShuffleMayContainUnknownPartitionKeys(df.queryExecution.executedPlan,
          Seq(true, true))
        assert(collectGroupPartitions(df.queryExecution.executedPlan).isEmpty,
          s"second join must not storage-partition on an unknown-keyed layout, got: " +
            df.queryExecution.executedPlan)
      }
    }
  }

  test("SPARK-59050: SPJ: unknown-keyed partitioning still joins a subset-keyed partner") {
    // r (from a RIGHT OUTER JOIN t) has unknown partition keys {1, 2}, but the downstream u is
    // keyed on a subset {1}, so the storage-partitioned join stays compatible and works: every
    // key u can have is co-located on r's declared layout.
    createTable("a", columns, Array(identity("id")))
    createTable("u", columns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.a VALUES (1, 'a1', NULL), (2, 'a2', NULL)")
    sql("INSERT INTO testcat.ns.u VALUES (1, 'u1', NULL)")

    withTable("t") {
      sql("CREATE TABLE t (id INT, data STRING) USING parquet")
      sql("INSERT INTO t VALUES (1, 't1'), (2, 't2'), (3, 't3')")

      val query =
        """
          |SELECT r.id, u.data
          |FROM (SELECT t.id AS id FROM testcat.ns.a a RIGHT OUTER JOIN t ON a.id = t.id) r
          |JOIN testcat.ns.u u ON r.id = u.id
          |""".stripMargin
      // SPARK-59272: both settings of partition filtering plan the same join. Were the merge free
      // to narrow a marked layout, the inner join would keep only the [1] intersection, one group
      // over r's two input partitions, and pruning the other would make r give up its keyed claim.
      Seq(false, true).foreach { partitionFilter =>
        withSQLConf(
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
            SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> partitionFilter.toString) {
          val df = sql(query)
          checkAnswer(df, Seq(Row(1, "u1")))
          // Only the first join's one-side shuffle remains; the second join storage-partitions.
          assertShuffleMayContainUnknownPartitionKeys(df.queryExecution.executedPlan,
            Seq(true))
          assert(collectGroupPartitions(df.queryExecution.executedPlan).nonEmpty,
            s"subset-keyed partner should still storage-partition join, got: " +
              df.queryExecution.executedPlan)
        }
      }
    }
  }

  test("SPARK-59050: SPJ: project dropping a key position drops the unknown-keyed claim") {
    // The first join's output is keyed on (id, k) and may contain unknown keys (t's rows are all
    // out-of-set: a holds k=x, t holds k=z). The Project below the second join drops the k
    // position, so the declared key set coarsens from {(1, x) ... (4, x)} to {1, 2, 3, 4}, and
    // an out-of-set (id, k) can then land inside the projected declared set. The keyed claim must
    // be dropped entirely, otherwise the second join trusts the coarsened layout and silently
    // loses the misplaced rows' matches.
    val cols = Array(
      Column.create("id", IntegerType),
      Column.create("k", StringType),
      Column.create("data", StringType))
    createTable("a", cols, Array(identity("id"), identity("k")))
    createTable("u", cols, Array(identity("id")))
    sql("INSERT INTO testcat.ns.a VALUES " +
      "(1, 'x', 'a1'), (2, 'x', 'a2'), (3, 'x', 'a3'), (4, 'x', 'a4')")
    sql("INSERT INTO testcat.ns.u VALUES " +
      "(1, NULL, 'u1'), (2, NULL, 'u2'), (3, NULL, 'u3'), (4, NULL, 'u4')")

    withTable("t") {
      sql("CREATE TABLE t (id INT, k STRING, data STRING) USING parquet")
      sql("INSERT INTO t VALUES (1, 'z', 't1'), (2, 'z', 't2'), (3, 'z', 't3'), (4, 'z', 't4')")

      val query =
        """
          |SELECT r.id, u.data
          |FROM (SELECT t.id AS id FROM testcat.ns.a a RIGHT OUTER JOIN t
          |      ON a.id = t.id AND a.k = t.k) r
          |JOIN testcat.ns.u u ON r.id = u.id
          |""".stripMargin
      val expected = Seq(Row(1, "u1"), Row(2, "u2"), Row(3, "u3"), Row(4, "u4"))

      // Baseline: no SPJ -> all four rows.
      withSQLConf(SQLConf.V2_BUCKETING_ENABLED.key -> "false") {
        checkAnswer(sql(query), expected)
      }

      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(query)
        checkAnswer(df, expected)
        // The projection drops the unknown-keyed claim, so the second join shuffles: two one-side
        // shuffles, both keyed with unknown partition keys, and no GroupPartitionsExec.
        assertShuffleMayContainUnknownPartitionKeys(df.queryExecution.executedPlan,
          Seq(true, true))
        assert(collectGroupPartitions(df.queryExecution.executedPlan).isEmpty,
          s"second join must not storage-partition on the coarsened layout, got: " +
            df.queryExecution.executedPlan)
      }
    }
  }

  test("SPARK-59050: SPJ: union of an unknown-keyed leg drops the merged keyed partitioning") {
    // The union's merged keys concatenate every leg's keys, a superset, possibly equal, of each
    // leg's declared set. When a leg may contain unknown partition keys, another leg can declare
    // exactly the key that leg holds out-of-set, so the merged claim would promise co-location
    // the marked leg cannot honor. Legs that declare the same key set would in fact tolerate
    // keeping the marker (its out-of-set row rides its own leg's partition into that partition's
    // group); this check does not try to tell that case from the rest, and refuses.
    createTable("a", columns, Array(identity("id")))
    createTable("s", columns, Array(identity("id")))
    createTable("u", columns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.a VALUES (1, 'a1', NULL), (2, 'a2', NULL)")
    sql("INSERT INTO testcat.ns.s VALUES (4, 's4', NULL), (5, 's5', NULL)")
    sql("INSERT INTO testcat.ns.u VALUES (1, 'u1', NULL), (2, 'u2', NULL), (3, 'u3', NULL), " +
      "(4, 'u4', NULL), (5, 'u5', NULL)")

    // Disjoint-keyed second leg: the union's merged keys {1, 2, 4, 5} do not cover t's out-of-set
    // id=3, but the merged claim would still be a superset of the unknown-keyed leg's
    // declared keys.
    withTable("t") {
      sql("CREATE TABLE t (id INT, data STRING) USING parquet")
      sql("INSERT INTO t VALUES (1, 't1'), (2, 't2'), (3, 't3')")

      val query =
        """
          |SELECT r.id, u.data
          |FROM (SELECT t.id AS id FROM testcat.ns.a a RIGHT OUTER JOIN t ON a.id = t.id
          |      UNION ALL
          |      SELECT id FROM testcat.ns.s) r
          |JOIN testcat.ns.u u ON r.id = u.id
          |""".stripMargin
      val expected = Seq(Row(1, "u1"), Row(2, "u2"), Row(3, "u3"), Row(4, "u4"), Row(5, "u5"))

      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(query)
        checkAnswer(df, expected)
        // The first join's one-side shuffle, then the union side re-shuffles onto u's layout for
        // the second join: the union exposes no keyed partitioning, so no GroupPartitionsExec.
        assertShuffleMayContainUnknownPartitionKeys(df.queryExecution.executedPlan,
          Seq(true, true))
        assert(collectGroupPartitions(df.queryExecution.executedPlan).isEmpty,
          s"second join must not storage-partition on the merged layout, got: " +
            df.queryExecution.executedPlan)
      }
    }

    // Overlapping second leg: s declares exactly the key {3} that the unknown-keyed leg holds
    // out-of-set, so the union's merged keys {1, 2, 3} equal u's keys and the second join would
    // storage-partition with no exchange, silently losing t's id=3 match.
    sql("DROP TABLE IF EXISTS testcat.ns.s")
    sql("DROP TABLE IF EXISTS testcat.ns.u")
    createTable("s", columns, Array(identity("id")))
    createTable("u", columns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.s VALUES (3, 's3', NULL)")
    sql("INSERT INTO testcat.ns.u VALUES (1, 'u1', NULL), (2, 'u2', NULL), (3, 'u3', NULL)")
    withTable("t") {
      sql("CREATE TABLE t (id INT, data STRING) USING parquet")
      sql("INSERT INTO t VALUES (1, 't1'), (2, 't2'), (3, 't3')")

      val query =
        """
          |SELECT r.id, u.data
          |FROM (SELECT t.id AS id FROM testcat.ns.a a RIGHT OUTER JOIN t ON a.id = t.id
          |      UNION ALL
          |      SELECT id FROM testcat.ns.s) r
          |JOIN testcat.ns.u u ON r.id = u.id
          |""".stripMargin
      // id=3 matches u once via t and once via s.
      val expected = Seq(Row(1, "u1"), Row(2, "u2"), Row(3, "u3"), Row(3, "u3"))

      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(query)
        checkAnswer(df, expected)
        assertShuffleMayContainUnknownPartitionKeys(df.queryExecution.executedPlan,
          Seq(true, true))
        assert(collectGroupPartitions(df.queryExecution.executedPlan).isEmpty,
          s"second join must not storage-partition on the merged layout, got: " +
            df.queryExecution.executedPlan)
      }
    }
  }

  test("SPARK-60277: SPJ: a union merges a marked leg that declares what the other legs " +
      "declare") {
    // The marked leg is `a RIGHT OUTER JOIN t`: t reports no partitioning, so its side is
    // shuffled onto a's declared keys {1, 2, 3}, and the right-outer arm exposes that marked
    // layout, holding t's id=4 rows out-of-set. The second leg `s` declares {1, 2}, a subset, so
    // the keys merge and the marker travels onto them; the out-of-set rows ride one partition of
    // the marked leg, so they stay together in its group, which is what the counts assert.
    createTable("a", columns, Array(identity("id")))
    createTable("s", columns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.a VALUES (1, 'a1', NULL), (2, 'a2', NULL), (3, 'a3', NULL)")
    sql("INSERT INTO testcat.ns.s VALUES (1, 's1', NULL), (2, 's2', NULL)")

    withTable("t") {
      sql("CREATE TABLE t (id INT, data STRING) USING parquet")
      sql("INSERT INTO t VALUES (1, 't1'), (2, 't2'), (4, 't4'), (4, 't4b')")

      val query =
        """
          |SELECT id, count(*) AS cnt
          |FROM (SELECT t.id AS id FROM testcat.ns.a a RIGHT OUTER JOIN t ON a.id = t.id
          |      UNION ALL
          |      SELECT id FROM testcat.ns.s)
          |GROUP BY id
          |""".stripMargin
      val expected = Seq(Row(1, 2), Row(2, 2), Row(4, 2))

      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(query)
        checkAnswer(df, expected)
        val plan = df.queryExecution.executedPlan
        val union = collect(plan) { case u: UnionExec => u }.head
        val merged = union.outputPartitioning match {
          case kp: physical.KeyedPartitioning => kp
          case other => fail(s"the union should merge the legs' keys, got $other")
        }
        assert(merged.mayContainUnknownPartitionKeys,
          s"the merged layout must carry the marked leg's marker, got $merged")
        assert(!merged.unknownKeysRouted,
          s"an ungrouped concatenation gives the routing up, got $merged")
        // The regrouping leaves every key's rows in one group, so the plan satisfies the
        // aggregate's distribution; that is what keeps AQE's rules from discarding it.
        assert(ValidateRequirements.validate(plan),
          s"the plan must satisfy its requirements:\n$plan")
        assert(collectAllShuffles(plan).size == 1,
          s"the join's one-side shuffle should be the only exchange:\n$plan")
      }

      // Negative control: `s` declares the very key the marked leg holds out-of-set, so the
      // merged claim would promise co-location for id=4 that the marked leg cannot honor. The
      // keys must not merge, and the aggregate pays its own exchange.
      sql("DROP TABLE IF EXISTS testcat.ns.s")
      createTable("s", columns, Array(identity("id")))
      sql("INSERT INTO testcat.ns.s VALUES (4, 's4', NULL)")

      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(query)
        checkAnswer(df, Seq(Row(1, 1), Row(2, 1), Row(4, 3)))
        val plan = df.queryExecution.executedPlan
        val union = collect(plan) { case u: UnionExec => u }.head
        assert(union.outputPartitioning.isInstanceOf[physical.UnknownPartitioning],
          s"a leg declaring an out-of-set key must stop the merge, got " +
            union.outputPartitioning)
        assert(collectAllShuffles(plan).size == 2,
          s"the one-side shuffle plus the aggregate's own exchange:\n$plan")
      }
    }
  }

  test("SPARK-60277: SPJ: a join above a merged marked union pairs when the keys line up") {
    // The merged layout is marked and ungrouped, which `resolveChild` admits and wraps in a
    // `GroupPartitionsExec`. Coalescing the partitions that share a key keeps every key's rows in
    // the group named for it, so the node reports a keyed layout whose routing is lost, and the
    // join pairs it with the other side's scan instead of re-shuffling it. The marked leg's
    // out-of-set id=4 rows sit in a declared key's group, and the scan holds no id=4 row, so they
    // match nothing.
    createTable("ja", columns, Array(identity("id")))
    createTable("js", columns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.ja VALUES (1, 'a1', NULL), (2, 'a2', NULL), (3, 'a3', NULL)")
    sql("INSERT INTO testcat.ns.js VALUES (1, 's1', NULL), (2, 's2', NULL)")

    withTable("jt") {
      sql("CREATE TABLE jt (id INT, data STRING) USING parquet")
      sql("INSERT INTO jt VALUES (1, 't1'), (2, 't2'), (4, 't4'), (4, 't4b')")

      val query =
        """
          |SELECT u.id, count(*) AS cnt FROM (
          |  SELECT jt.id AS id FROM testcat.ns.ja a RIGHT OUTER JOIN jt ON a.id = jt.id
          |  UNION ALL
          |  SELECT id FROM testcat.ns.js) u
          |JOIN testcat.ns.ja a2 ON u.id = a2.id
          |GROUP BY u.id
          |""".stripMargin

      Seq(false, true).foreach { aqe =>
        withSQLConf(
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
            SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
          val df = sql(query)
          checkAnswer(df, Seq(Row(1, 2), Row(2, 2)))
          if (!aqe) {
            // The merge is what puts the union's layout in front of the join's grouping; under
            // AQE the plan is rewritten around the stages, so the counts above carry that arm.
            val plan = df.queryExecution.executedPlan
            val union = collect(plan) { case u: UnionExec => u }.head
            union.outputPartitioning match {
              case kp: physical.KeyedPartitioning =>
                assert(kp.mayContainUnknownPartitionKeys,
                  s"the merged layout must carry the marked leg's state, got $kp")
              case other =>
                fail(s"the union should merge the legs' keys, got $other")
            }
            val grouped = collectAllGroupPartitions(plan)
            assert(grouped.size == 1, s"the join pairs through the grouping:\n$plan")
            grouped.head.outputPartitioning match {
              case kp: physical.KeyedPartitioning =>
                assert(kp.isGrouped && kp.mayContainUnknownPartitionKeys &&
                  !kp.unknownKeysRouted,
                  s"the grouping keeps the claim and loses the routing, got $kp")
              case other =>
                fail(s"the grouping should keep the keyed claim, got $other")
            }
            assert(collectAllShuffles(plan).size == 1,
              s"the join pairs instead of re-shuffling the union side:\n$plan")
          }
          // A partner holding a subset of the declared keys pairs too. The join aligns both sides
          // to the merged keys. That only coalesces the union side and pads the partner, so the
          // union side keeps the claim with its routing lost, as above.
          val smaller = sql(query.replace("JOIN testcat.ns.ja a2", "JOIN testcat.ns.js a2"))
          checkAnswer(smaller, Seq(Row(1, 2), Row(2, 2)))
          if (!aqe) {
            val plan = smaller.queryExecution.executedPlan
            assert(ValidateRequirements.validate(plan))
            assert(keyedPartitioningsOf(collectAllGroupPartitions(plan)).exists(kp =>
              kp.isGrouped && kp.mayContainUnknownPartitionKeys && !kp.unknownKeysRouted),
              s"the union side keeps the claim and loses the routing:\n$plan")
            assert(collectAllShuffles(plan).size == 1,
              s"the join pairs through the alignment instead of re-shuffling:\n$plan")
          }
        }
      }
    }
  }

  test("SPARK-60277: a window above a merged marked union keeps its sort") {
    // The grouping coalesces the partitions of one declared key, and one of them may also hold an
    // undeclared key's rows, so the key ordering is not constant across the merged partition. The
    // window needs the sort its required ordering asks for.
    createTable("wa", columns, Array(identity("id")))
    createTable("ws", columns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.wa VALUES (1, 'a1', NULL), (2, 'a2', NULL), (3, 'a3', NULL)")
    sql("INSERT INTO testcat.ns.ws VALUES (1, 's1', NULL), (2, 's2', NULL), (3, 's3', NULL)")

    withTable("wt") {
      sql("CREATE TABLE wt (id INT, data STRING) USING parquet")
      sql("INSERT INTO wt VALUES (1, 't1'), (2, 't2'), (3, 't3'), (4, 't4')")

      val union =
        """
          |SELECT wt.id AS id FROM testcat.ns.wa a RIGHT OUTER JOIN wt ON a.id = wt.id
          |UNION ALL
          |SELECT id FROM testcat.ns.ws
          |""".stripMargin
      val expected = Seq(
        Row(1, 2), Row(1, 2), Row(2, 2), Row(2, 2), Row(3, 2), Row(3, 2), Row(4, 1))

      Seq(false, true).foreach { preserveKeyOrdering =>
        withSQLConf(
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
            SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
            SQLConf.V2_BUCKETING_PRESERVE_KEY_ORDERING_ON_COALESCE_ENABLED.key ->
              preserveKeyOrdering.toString) {
          val df = sql(union).sortWithinPartitions("id")
            .selectExpr("id", "count(1) OVER (PARTITION BY id) AS cnt")
          val mismatch = QueryTest.sameRows(expected, df.collect().toSeq)
          assert(mismatch.isEmpty, mismatch.getOrElse(""))
          val plan = df.queryExecution.executedPlan
          val grouping = collectAllGroupPartitions(plan)
          assert(grouping.size == 1, s"the union should be grouped once:\n$plan")
          assert(grouping.head.groupedPartitions.exists(_._2.size > 1))
          assert(grouping.head.outputPartitioning.asInstanceOf[physical.KeyedPartitioning]
            .mayContainUnknownPartitionKeys)
          assert(grouping.head.outputOrdering.isEmpty)
          assert(collect(plan) {
            case s: SortExec if unwrapWrappers(s.child) == grouping.head => s
          }.size == 1, s"the window needs a sort above the grouping:\n$plan")
          assert(ValidateRequirements.validate(plan))
        }
      }
    }
  }

  test("SPARK-60277: SPJ: two marked legs route the keys they do not declare alike") {
    // Both legs are marked and declare {1, 2, 3}, so each is shuffled onto those keys and each
    // right-outer arm exposes the marked layout. id=4 is out-of-set on both, and both route it by
    // the same hash over a count the shared declaration fixes, so its rows are counted once; a
    // different routing would split them, which the count asserts.
    createTable("a", columns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.a VALUES (1, 'a1', NULL), (2, 'a2', NULL), (3, 'a3', NULL)")

    withTable("t1", "t2") {
      sql("CREATE TABLE t1 (id INT, data STRING) USING parquet")
      sql("INSERT INTO t1 VALUES (1, 'x1'), (4, 'x4'), (4, 'x4b')")
      sql("CREATE TABLE t2 (id INT, data STRING) USING parquet")
      sql("INSERT INTO t2 VALUES (2, 'y2'), (4, 'y4'), (5, 'y5')")

      val query =
        """
          |SELECT id, count(*) AS cnt
          |FROM (SELECT t1.id AS id FROM testcat.ns.a a RIGHT OUTER JOIN t1 ON a.id = t1.id
          |      UNION ALL
          |      SELECT t2.id AS id FROM testcat.ns.a a RIGHT OUTER JOIN t2 ON a.id = t2.id)
          |GROUP BY id
          |""".stripMargin

      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(query)
        checkAnswer(df, Seq(Row(1, 1), Row(2, 1), Row(4, 3), Row(5, 1)))
        val plan = df.queryExecution.executedPlan
        val union = collect(plan) { case u: UnionExec => u }.head
        val merged = union.outputPartitioning match {
          case kp: physical.KeyedPartitioning => kp
          case other => fail(s"the union should merge the legs' keys, got $other")
        }
        assert(merged.mayContainUnknownPartitionKeys,
          s"the merged layout must carry the legs' marker, got $merged")
        assert(collectAllShuffles(plan).size == 2,
          s"one one-side shuffle per leg should be the whole exchange count:\n$plan")
        assert(collectAllGroupPartitions(plan).nonEmpty,
          s"the aggregate should group the union's partitions:\n$plan")
      }
    }
  }

  Seq("different-orders", "lost-pairing", "lost-union").foreach { shape =>
    val scenario = shape match {
      case "different-orders" =>
        "aggregating marked legs with different declared orders preserves undeclared rows"
      case "lost-pairing" =>
        "joining marked unions with lost routing preserves undeclared matches"
      case "lost-union" =>
        "a union rejects marked legs with identical declarations but different routing"
    }
    test(s"SPARK-60277: SPJ: $scenario") {
      Seq(
        "a1" -> Seq(3, 4),
        "a2" -> Seq(1, 2),
        "a3" -> Seq(1, 2, 3, 4),
        "s1" -> Seq(1, 2),
        "s2" -> Seq(1, 2)).foreach { case (name, ids) =>
        createTable(name, columns, Array(identity("id")))
        val values = ids.map(id => s"($id, '$name$id', NULL)").mkString(", ")
        sql(s"INSERT INTO testcat.ns.$name VALUES $values")
      }

      withTable("t1", "t2") {
        Seq("t1", "t2").foreach { name =>
          sql(s"CREATE TABLE $name (id INT) USING parquet")
          sql(s"INSERT INTO $name SELECT CAST(id AS INT) FROM range(1, 41)")
        }
        val producers =
          """
            |WITH leg1 AS (
            |  SELECT t1.id FROM (
            |    SELECT id FROM testcat.ns.a1
            |    UNION ALL
            |    SELECT id FROM testcat.ns.a2) a
            |  RIGHT OUTER JOIN t1 ON a.id = t1.id),
            |leg2 AS (
            |  SELECT t2.id FROM testcat.ns.a3 a
            |  RIGHT OUTER JOIN t2 ON a.id = t2.id)
            |""".stripMargin
        val query = producers + (if (shape == "lost-pairing") {
          """
            |SELECT l.id, count(*) AS cnt FROM (
            |  SELECT id FROM leg1
            |  UNION ALL
            |  SELECT id FROM testcat.ns.s1) l
            |JOIN (
            |  SELECT id FROM leg2
            |  UNION ALL
            |  SELECT id FROM testcat.ns.s2) r ON l.id = r.id
            |GROUP BY l.id
            |""".stripMargin
        } else if (shape == "lost-union") {
          """
            |SELECT id, count(*) AS cnt FROM (
            |  SELECT id FROM (
            |    SELECT id, count(*) AS c FROM (
            |      SELECT id FROM leg1
            |      UNION ALL
            |      SELECT id FROM testcat.ns.s1) merged
            |    GROUP BY id) grouped
            |  UNION ALL
            |  SELECT id FROM leg2) u
            |GROUP BY id
            |""".stripMargin
        } else {
          """
            |SELECT id, count(*) AS cnt FROM (
            |  SELECT id FROM leg1
            |  UNION ALL
            |  SELECT id FROM leg2) u
            |GROUP BY id
            |""".stripMargin
        })
        val expected = (1 to 40).map { id =>
          val count = if (shape != "lost-pairing") {
            2L
          } else if (id <= 2) {
            4L
          } else {
            1L
          }
          Row(id, count)
        }

        Seq(false, true).foreach { aqe =>
          withSQLConf(
              SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
              SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
            val df = sql(query)
            checkAnswer(df, expected)
            if (!aqe) {
              val plan = df.queryExecution.executedPlan
              val markedProducers = collect(plan) {
                case j: ShuffledJoin if j.joinType == RightOuter =>
                  PartitioningCollection.representativeOf(j.outputPartitioning).get
              }
              assert(markedProducers.size == 2, s"both producers must remain:\n$plan")
              assert(markedProducers.forall(_.unknownKeysRouted),
                s"the producers must retain hash routing: $markedProducers")
              val orders = markedProducers.map(_.partitionKeys.map(_.row.getInt(0)))
              assert(orders.toSet == Set(Seq(3, 4, 1, 2), Seq(1, 2, 3, 4)),
                s"the same declared key set must arrive in different orders: $orders")
              val unions = collect(plan) { case u: UnionExec => u }
              if (shape == "lost-union") {
                val outer = unions.head
                val legs = outer.children.map { child =>
                  PartitioningCollection.representativeOf(child.outputPartitioning).get
                }
                assert(legs.forall(_.partitionKeys.map(_.row.getInt(0)) == Seq(1, 2, 3, 4)),
                  s"the outer legs must have identical declarations: $legs")
                assert(legs.map(_.unknownKeysOrigin).toSet ==
                  Set(Some(ROUTING_LOST), Some(HASH_ROUTING)),
                  s"only one outer leg must retain routing: $legs")
                assert(outer.outputPartitioning.isInstanceOf[physical.UnknownPartitioning],
                  s"the outer union must reject lost/routed marked legs:\n$plan")
                assert(ValidateRequirements.validate(plan))
              } else if (shape == "lost-pairing") {
                val markedUnions = unions.flatMap { u =>
                  PartitioningCollection.representativeOf(u.outputPartitioning)
                    .filter(_.mayContainUnknownPartitionKeys)
                }
                assert(markedUnions.size == 2,
                  s"both single-marked-leg unions must merge:\n$plan")
                assert(markedUnions.forall(kp => !kp.isGrouped &&
                  kp.layout.unknownKeysOrigin.contains(ROUTING_LOST)),
                  s"concatenation must lose both unions' routing: $markedUnions")
                assert(collectAllShuffles(plan).size == 4,
                  s"two producer shuffles plus two join-side shuffles are required:\n$plan")
              } else {
                assert(unions.size == 2, s"the producer and outer unions must remain:\n$plan")
                assert(unions.head.outputPartitioning.isInstanceOf[physical.UnknownPartitioning],
                  s"the outer union must reject differing declared orders:\n$plan")
                assert(collectAllShuffles(plan).size == 3,
                  s"two producer shuffles plus the aggregate shuffle are required:\n$plan")
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-60277: marked legs must declare their keys in one order to be merged") {
    // Both legs send a key K no leg declares to `nonNegativeMod(K.hashCode, 3)`, so legs
    // declaring [1, 2, 3] and [2, 3, 1] send it to a different named group and K's rows split.
    // The gate compares the key lists, not the key sets; a differing multiplicity is refused for
    // the same reason. Hand-built to isolate order and routing from planner choices.
    val attrA = AttributeReference("a", IntegerType)()
    val attrB = AttributeReference("b", IntegerType)()
    def rows(values: Int*): Seq[InternalRow] = values.map(InternalRow(_))
    def markedLeg(
        e: AttributeReference,
        keys: Seq[InternalRow],
        routed: Boolean = true): ShuffleExchangeExec =
      ShuffleExchangeExec(
        KeyedPartitioning(Seq(e), keys)
          .withLayout(_.copy(
            unknownKeysOrigin = Some(if (routed) HASH_ROUTING else ROUTING_LOST))),
        new LocalTableScanExec(Seq(e), Nil, None, false))
    def accurateLeg(e: AttributeReference, keys: Seq[InternalRow]): ShuffleExchangeExec =
      ShuffleExchangeExec(
        KeyedPartitioning(Seq(e), keys),
        new LocalTableScanExec(Seq(e), Nil, None, false))

    withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true") {
      val sameOrder = UnionExec(Seq(
        markedLeg(attrA, rows(1, 2, 3)), markedLeg(attrB, rows(1, 2, 3))))
      sameOrder.outputPartitioning match {
        case kp: physical.KeyedPartitioning =>
          assert(kp.mayContainUnknownPartitionKeys, s"the merged layout must stay marked: $kp")
          assert(kp.numPartitions === 6, s"the merge concatenates the legs' keys: $kp")
        case other => fail(s"one order should merge, got $other")
      }

      Seq(
        "a different order" -> rows(2, 3, 1),
        "a different multiplicity" -> rows(1, 2, 2, 3)).foreach { case (label, keys) =>
        val union = UnionExec(Seq(markedLeg(attrA, rows(1, 2, 3)), markedLeg(attrB, keys)))
        assert(union.outputPartitioning.isInstanceOf[physical.UnknownPartitioning],
          s"$label must stop the merge, got ${union.outputPartitioning}")
      }

      // A lost leg names a key no leg declares by an earlier layout's order, which its key list
      // does not show, so two lost legs cannot be shown to agree on where it goes.
      val lostUnion = UnionExec(Seq(
        markedLeg(attrA, rows(1, 2, 3), routed = false),
        markedLeg(attrB, rows(1, 2, 3), routed = false)))
      assert(lostUnion.outputPartitioning.isInstanceOf[physical.UnknownPartitioning],
        s"a lost routing must stop the merge, got ${lostUnion.outputPartitioning}")

      // A routed and a lost leg cannot be shown to agree either.
      val mixedUnion = UnionExec(Seq(
        markedLeg(attrA, rows(1, 2, 3)),
        markedLeg(attrB, rows(1, 2, 3), routed = false)))
      assert(mixedUnion.outputPartitioning.isInstanceOf[physical.UnknownPartitioning],
        s"a routed and a lost leg must stop the merge, got ${mixedUnion.outputPartitioning}")

      // One marked leg needs no agreement: its undeclared rows reach one group either way.
      val oneLostUnion = UnionExec(Seq(
        markedLeg(attrA, rows(1, 2, 3), routed = false), accurateLeg(attrB, rows(1))))
      oneLostUnion.outputPartitioning match {
        case kp: physical.KeyedPartitioning =>
          assert(kp.mayContainUnknownPartitionKeys && !kp.unknownKeysRouted,
            s"a single marked leg merges and keeps its state, got $kp")
        case other => fail(s"a single marked leg should merge, got $other")
      }

      // A grouped concatenation keeps the routing: the marked leg holds every partition.
      val groupedUnion = UnionExec(Seq(markedLeg(attrA, rows(1, 2, 3)), accurateLeg(attrB, Nil)))
      groupedUnion.outputPartitioning match {
        case kp: physical.KeyedPartitioning =>
          assert(kp.isGrouped && kp.mayContainUnknownPartitionKeys && kp.unknownKeysRouted,
            s"a grouped concatenation keeps the hash routing, got $kp")
        case other => fail(s"a grouped concatenation should merge, got $other")
      }
    }
  }

  test("SPARK-59050: SPJ: join-key projection of an unknown-keyed layout drops the claim") {
    // Like the key-dropping-project repro, but the projection keeps both key positions: the
    // coarsening happens when the second join projects the declared keys down to its join key
    // (`id`) instead. A key that was out-of-set in the full key space lands inside the projected
    // declared set, so the unknown-keyed spec must be refused and the second join must shuffle.
    val cols = Array(
      Column.create("id", IntegerType),
      Column.create("k", StringType),
      Column.create("data", StringType))
    createTable("a", cols, Array(identity("id"), identity("k")))
    createTable("u", cols, Array(identity("id")))
    sql("INSERT INTO testcat.ns.a VALUES " +
      "(1, 'x', 'a1'), (2, 'x', 'a2'), (3, 'x', 'a3'), (4, 'x', 'a4')")
    sql("INSERT INTO testcat.ns.u VALUES " +
      "(1, NULL, 'u1'), (2, NULL, 'u2'), (3, NULL, 'u3'), (4, NULL, 'u4')")

    withTable("t") {
      sql("CREATE TABLE t (id INT, k STRING, data STRING) USING parquet")
      sql("INSERT INTO t VALUES (1, 'z', 't1'), (2, 'z', 't2'), (3, 'z', 't3'), (4, 'z', 't4')")

      val query =
        """
          |SELECT r.id, r.k, u.data
          |FROM (SELECT t.id AS id, t.k AS k FROM testcat.ns.a a RIGHT OUTER JOIN t
          |      ON a.id = t.id AND a.k = t.k) r
          |JOIN testcat.ns.u u ON r.id = u.id
          |""".stripMargin
      val expected = Seq(Row(1, "z", "u1"), Row(2, "z", "u2"), Row(3, "z", "u3"), Row(4, "z", "u4"))

      // Baseline: no SPJ -> all four rows.
      withSQLConf(SQLConf.V2_BUCKETING_ENABLED.key -> "false") {
        checkAnswer(sql(query), expected)
      }

      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(query)
        checkAnswer(df, expected)
        // The second join refuses the projected unknown-keyed spec and shuffles instead: the
        // first join's one-side shuffle plus the re-shuffle of the first join's output.
        assertShuffleMayContainUnknownPartitionKeys(df.queryExecution.executedPlan,
          Seq(true, true))
      }
    }
  }

  test("SPARK-59050: SPJ: spurious marker of an inner join keeps the reduced SPJ") {
    // The spurious marker on the inner join's collection is cleared at construction (see
    // `ShuffledJoin`), so a following reduced storage-partitioned join (bucket(4) onto
    // bucket(2)) must still work. Reading the marker with `exists` used to make the
    // GroupPartitionsExec give up with a zero-partition UnknownPartitioning, which threw at
    // planning when a parent asked for the partitioning.
    val cols = Array(Column.create("id", LongType), Column.create("data", StringType))
    createTable("a", cols, Array(bucket(4, "id")))
    createTable("u", cols, Array(bucket(2, "id")))
    sql("INSERT INTO testcat.ns.a VALUES (0, 'a0'), (1, 'a1'), (2, 'a2'), (3, 'a3')")
    sql("INSERT INTO testcat.ns.u VALUES (0, 'u0'), (1, 'u1'), (2, 'u2'), (3, 'u3')")

    withTable("t") {
      sql("CREATE TABLE t (id BIGINT, data STRING) USING parquet")
      sql("INSERT INTO t VALUES (0, 't0'), (1, 't1'), (2, 't2'), (3, 't3')")

      val query =
        """
          |SELECT a.id, u.data
          |FROM testcat.ns.a a JOIN t ON a.id = t.id
          |JOIN testcat.ns.u u ON a.id = u.id
          |""".stripMargin
      val expected = Seq(Row(0L, "u0"), Row(1L, "u1"), Row(2L, "u2"), Row(3L, "u3"))

      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(query)
        checkAnswer(df, expected)
        // The reduced SPJ still runs: the first join's one-side shuffle is the only shuffle.
        assertShuffleMayContainUnknownPartitionKeys(df.queryExecution.executedPlan, Seq(true))
      }
    }
  }

  test("SPARK-59050: SPJ: inner join with in-set rows keeps the sound SPJ downstream") {
    // Same shape as the one-side-shuffle repro, but the inner join's second side holds only
    // in-set rows: the marker is spurious and cleared at construction (see `ShuffledJoin`), so
    // the following storage-partitioned join must not pay a shuffle for it.
    val cols = Array(
      Column.create("id", IntegerType),
      Column.create("k", StringType),
      Column.create("data", StringType))
    createTable("a", cols, Array(identity("id"), identity("k")))
    createTable("u", cols, Array(identity("id")))
    sql("INSERT INTO testcat.ns.a VALUES " +
      "(1, 'x', 'a1'), (2, 'x', 'a2'), (3, 'x', 'a3'), (4, 'x', 'a4')")
    sql("INSERT INTO testcat.ns.u VALUES " +
      "(1, NULL, 'u1'), (2, NULL, 'u2'), (3, NULL, 'u3'), (4, NULL, 'u4')")

    withTable("t") {
      sql("CREATE TABLE t (id INT, k STRING, data STRING) USING parquet")
      sql("INSERT INTO t VALUES (1, 'x', 't1'), (2, 'x', 't2'), (3, 'x', 't3'), (4, 'x', 't4')")

      val query =
        """
          |SELECT r.id, u.data
          |FROM (SELECT t.id AS id FROM testcat.ns.a a JOIN t ON a.id = t.id AND a.k = t.k) r
          |JOIN testcat.ns.u u ON r.id = u.id
          |""".stripMargin
      val expected = Seq(Row(1, "u1"), Row(2, "u2"), Row(3, "u3"), Row(4, "u4"))

      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(query)
        checkAnswer(df, expected)
        // Only the first join's one-side shuffle: the second join co-partitions on the
        // spurious-marker-free layout without paying a shuffle.
        assertShuffleMayContainUnknownPartitionKeys(df.queryExecution.executedPlan, Seq(true))
      }
    }
  }

  test("SPARK-59050: SPJ: inner join clears the spurious marker on both member orders") {
    // `t`'s id=3 can match nothing on `a` (keys {1, 2}), so the inner join's marker is spurious
    // and cleared at construction (see `ShuffledJoin`). If it survived, the subset gate in
    // `areKeysCompatible` would refuse `u`'s wider key set and cost a shuffle no sibling order
    // can rescue. Both join orders must plan master's shape: the single first-join shuffle
    // plus a `GroupPartitionsExec` on each side of the storage-partitioned second join.
    createTable("a", columns, Array(identity("id")))
    createTable("u", columns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.a VALUES (1, 'a1', NULL), (2, 'a2', NULL)")
    sql("INSERT INTO testcat.ns.u VALUES (1, 'u1', NULL), (2, 'u2', NULL), (3, 'u3', NULL)")

    withTable("t") {
      sql("CREATE TABLE t (id INT, data STRING) USING parquet")
      sql("INSERT INTO t VALUES (1, 't1'), (2, 't2'), (3, 't3')")

      // `t` first puts the marked member ahead of its unmarked sibling in the collection;
      // `a` first is the mirror order.
      for (side <- Seq("t", "a")) {
        val query = if (side == "t") {
          """
            |SELECT t.id, u.data
            |FROM t JOIN testcat.ns.a a ON a.id = t.id
            |JOIN testcat.ns.u u ON t.id = u.id
            |""".stripMargin
        } else {
          """
            |SELECT a.id, u.data
            |FROM testcat.ns.a a JOIN t ON a.id = t.id
            |JOIN testcat.ns.u u ON a.id = u.id
            |""".stripMargin
        }
        withSQLConf(
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
            "spark.sql.autoBroadcastJoinThreshold" -> "-1",
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
          val df = sql(query)
          checkAnswer(df, Seq(Row(1, "u1"), Row(2, "u2")))
          assertShuffleMayContainUnknownPartitionKeys(df.queryExecution.executedPlan, Seq(true))
          assert(collectGroupPartitions(df.queryExecution.executedPlan).nonEmpty,
            s"side=$side: the second join should storage-partition, got: " +
              df.queryExecution.executedPlan)
        }
      }
    }
  }

  test("SPARK-62666: a left semi join's cleared marker keeps the following " +
    "storage-partitioned join") {
    // `t`'s id=3 matches nothing on `a` (keys {1, 2}), so the semi join's marker is spurious
    // and cleared at construction (see `ShuffledJoin`). The following join against `u`
    // (keys {1, 2, 3}) then pairs through the push-down instead of shuffling the semi join's
    // output: the semi join's one-side shuffle is the only shuffle. `LeftAnti` keeps the marker
    // for the rows that matched nothing, and the same fixture pins the extra shuffle it costs.
    createTable("a", columns, Array(identity("id")))
    createTable("u", columns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.a VALUES (1, 'a1', NULL), (2, 'a2', NULL)")
    sql("INSERT INTO testcat.ns.u VALUES (1, 'u1', NULL), (2, 'u2', NULL), (3, 'u3', NULL)")

    withTable("t") {
      sql("CREATE TABLE t (id INT, data STRING) USING parquet")
      sql("INSERT INTO t VALUES (1, 't1'), (2, 't2'), (3, 't3')")

      def query(joinType: String): String =
        s"""
           |SELECT s.id, u.data
           |FROM (SELECT t.id AS id FROM t $joinType JOIN testcat.ns.a a ON a.id = t.id) s
           |JOIN testcat.ns.u u ON s.id = u.id
           |""".stripMargin

      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "false",
          "spark.sql.autoBroadcastJoinThreshold" -> "-1",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val semi = sql(query("LEFT SEMI"))
        checkAnswer(semi, Seq(Row(1, "u1"), Row(2, "u2")))
        val semiPlan = semi.queryExecution.executedPlan
        assertShuffleMayContainUnknownPartitionKeys(semiPlan, Seq(true))
        assertJoinMayContainUnknownPartitionKeys(semiPlan, LeftSemi, expected = false)

        val anti = sql(query("LEFT ANTI"))
        checkAnswer(anti, Seq(Row(3, "u3")))
        val antiPlan = anti.queryExecution.executedPlan
        assertShuffleMayContainUnknownPartitionKeys(antiPlan, Seq(true, true))
        assertJoinMayContainUnknownPartitionKeys(antiPlan, LeftAnti, expected = true)
      }
    }
  }

  test("SPARK-62666: a left semi join with a marked right side keeps the left's unmarked " +
    "layout") {
    // The mirror of the test above: the left is the accurate keyed side and the right carries
    // the marker. A semi join outputs only left rows, so the right's marker must not leak onto
    // the output: it stays the left's unmarked layout, and the join still pairs through the
    // push-down while the right side's own one-side shuffle remains the only shuffle. The base
    // already returns the unmarked left here, so this is a guard against returning or merging the
    // right's marker, not a discriminator for the clearing arm.
    createTable("a", columns, Array(identity("id")))
    createTable("b", columns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.a VALUES (1, 'a1', NULL), (2, 'a2', NULL)")
    sql("INSERT INTO testcat.ns.b VALUES (1, 'b1', NULL), (2, 'b2', NULL), (3, 'b3', NULL)")

    withTable("t") {
      sql("CREATE TABLE t (id INT, data STRING) USING parquet")
      sql("INSERT INTO t VALUES (1, 't1'), (2, 't2'), (3, 't3'), (4, 't4')")

      val query =
        """
          |SELECT a.id, a.data
          |FROM testcat.ns.a a
          |LEFT SEMI JOIN (
          |  SELECT tt.id AS id FROM testcat.ns.b b RIGHT OUTER JOIN t tt ON b.id = tt.id
          |) m ON a.id = m.id
          |""".stripMargin

      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "false",
          "spark.sql.autoBroadcastJoinThreshold" -> "-1",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(query)
        checkAnswer(df, Seq(Row(1, "a1"), Row(2, "a2")))
        val plan = df.queryExecution.executedPlan
        // Only the right side's one-side shuffle; the semi join itself pairs.
        assertShuffleMayContainUnknownPartitionKeys(plan, Seq(true))
        // The right side's marker must not leak onto the semi join's output.
        assertJoinMayContainUnknownPartitionKeys(plan, LeftSemi, expected = false)
      }
    }
  }

  test("SPARK-59050: SPJ: inner join keeps the marker beside a keyless sibling") {
    // A keyless sibling makes no keyed claim about its rows, so it cannot prove the marked
    // side's out-of-set rows away: the join equality can still match them, and they stay where
    // the claim pins them. `representativeOf` returns `None` for a keyless input, which drops
    // out of the marker comparison rather than supplying an unmarked keyed member. Treating it
    // as unmarked would incorrectly clear the marker.
    val attrA = AttributeReference("a", IntegerType)()
    val attrB = AttributeReference("b", IntegerType)()
    val keys = Seq(InternalRow(1), InternalRow(2))
    def markedExchange(e: AttributeReference): ShuffleExchangeExec =
      ShuffleExchangeExec(
        KeyedPartitioning(Seq(e), keys)
          .withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING))),
        new LocalTableScanExec(Seq(e), Nil, None, false))
    def keylessExchange(e: AttributeReference): ShuffleExchangeExec =
      ShuffleExchangeExec(physical.HashPartitioning(Seq(e), keys.length),
        new LocalTableScanExec(Seq(e), Nil, None, false))
    val joins = Seq(
      SortMergeJoinExec(attrA :: Nil, attrB :: Nil, Inner, None,
        markedExchange(attrA), keylessExchange(attrB)),
      SortMergeJoinExec(attrA :: Nil, attrB :: Nil, Inner, None,
        keylessExchange(attrB), markedExchange(attrA)))
    joins.zipWithIndex.foreach { case (join, idx) =>
      val leaves = physical.PartitioningCollection.flatten(join.outputPartitioning)
        .collect { case k: KeyedPartitioning => k }
      assert(leaves.size == 1, s"order $idx: $leaves")
      assert(leaves.forall(_.mayContainUnknownPartitionKeys),
        s"order $idx: a keyless sibling must not clear the marker: $leaves")
    }
  }

  test("SPARK-62666: a left semi join clears the spurious marker of its marked left") {
    // A `LeftSemi` join emits only the left rows that match on the join keys, which determine the
    // partition keys. With an unmarked right side every right row's key is declared, so an
    // undeclared left key matches nothing and is filtered: the marker is spurious on the output.
    // `LeftAnti` keeps it, since it emits every left row that matched nothing, undeclared ones
    // included, and a keyless right side proves nothing either way.
    val attrA = AttributeReference("a", IntegerType)()
    val attrB = AttributeReference("b", IntegerType)()
    val keys = Seq(InternalRow(1), InternalRow(2))
    def markedExchange(e: AttributeReference): ShuffleExchangeExec =
      ShuffleExchangeExec(
        KeyedPartitioning(Seq(e), keys)
          .withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING))),
        new LocalTableScanExec(Seq(e), Nil, None, false))
    def unmarkedExchange(e: AttributeReference): ShuffleExchangeExec =
      ShuffleExchangeExec(KeyedPartitioning(Seq(e), keys),
        new LocalTableScanExec(Seq(e), Nil, None, false))
    val subsetKeys = Seq(InternalRow(1))
    def unmarkedSubsetExchange(e: AttributeReference): ShuffleExchangeExec =
      ShuffleExchangeExec(KeyedPartitioning(Seq(e), subsetKeys),
        new LocalTableScanExec(Seq(e), Nil, None, false))
    val unrelatedKeys = Seq(InternalRow(3), InternalRow(4))
    def unrelatedExchange(e: AttributeReference): ShuffleExchangeExec =
      ShuffleExchangeExec(KeyedPartitioning(Seq(e), unrelatedKeys),
        new LocalTableScanExec(Seq(e), Nil, None, false))
    val supersetKeys = Seq(InternalRow(1), InternalRow(2), InternalRow(3))
    def supersetExchange(e: AttributeReference): ShuffleExchangeExec =
      ShuffleExchangeExec(KeyedPartitioning(Seq(e), supersetKeys),
        new LocalTableScanExec(Seq(e), Nil, None, false))
    def keylessExchange(e: AttributeReference): ShuffleExchangeExec =
      ShuffleExchangeExec(physical.HashPartitioning(Seq(e), keys.length),
        new LocalTableScanExec(Seq(e), Nil, None, false))
    def leaves(join: ShuffledJoin): Seq[KeyedPartitioning] =
      physical.PartitioningCollection.flatten(join.outputPartitioning)
        .collect { case k: KeyedPartitioning => k }

    val semi = SortMergeJoinExec(attrA :: Nil, attrB :: Nil, LeftSemi, None,
      markedExchange(attrA), unmarkedExchange(attrB))
    assert(leaves(semi).nonEmpty && leaves(semi).forall(!_.mayContainUnknownPartitionKeys),
      s"an unmarked right side clears the marked left: ${leaves(semi)}")
    // The cleared partitioning is fixed for the node: a re-read returns the same instance instead
    // of re-walking the keys. The two sides' key lists are equal but distinct objects, since each
    // `KeyedPartitioning.apply` maps its keys afresh, so this takes the containment path.
    assert(semi.outputPartitioning eq semi.outputPartitioning,
      "the left semi output partitioning is computed once per node")

    // The planner commits a paired join's two sides onto one key sequence before the node is
    // built, so a strict subset is a unit-level shape here that is never executed: only the node's
    // `outputPartitioning` is read, and it pins the containment the arm checks. A witness declaring
    // a key the left does not (unrelated or superset) cannot reach a planned node either, but the
    // arm keeps the conservative claim if one is fabricated, which the negatives below pin.
    val subset = SortMergeJoinExec(attrA :: Nil, attrB :: Nil, LeftSemi, None,
      markedExchange(attrA), unmarkedSubsetExchange(attrB))
    assert(leaves(subset).nonEmpty &&
      leaves(subset).forall(!_.mayContainUnknownPartitionKeys),
      s"a strict-subset witness clears the marked left: ${leaves(subset)}")
    val unrelated = SortMergeJoinExec(attrA :: Nil, attrB :: Nil, LeftSemi, None,
      markedExchange(attrA), unrelatedExchange(attrB))
    assert(leaves(unrelated).nonEmpty &&
      leaves(unrelated).forall(_.mayContainUnknownPartitionKeys),
      s"a witness declaring a key outside the left's keeps the marker: ${leaves(unrelated)}")
    // A superset witness separates "contained in" from an intersection or superset-tolerant
    // predicate: its declared key 3 is not the left's, and an undeclared left key 3 could match it.
    val superset = SortMergeJoinExec(attrA :: Nil, attrB :: Nil, LeftSemi, None,
      markedExchange(attrA), supersetExchange(attrB))
    assert(leaves(superset).nonEmpty &&
      leaves(superset).forall(_.mayContainUnknownPartitionKeys),
      s"a witness declaring a superset of the left's keys keeps the marker: ${leaves(superset)}")

    val bothMarked = SortMergeJoinExec(attrA :: Nil, attrB :: Nil, LeftSemi, None,
      markedExchange(attrA), markedExchange(attrB))
    assert(leaves(bothMarked).nonEmpty &&
      leaves(bothMarked).forall(_.mayContainUnknownPartitionKeys),
      s"an undeclared key can match the marked right side: ${leaves(bothMarked)}")

    val keylessRight = SortMergeJoinExec(attrA :: Nil, attrB :: Nil, LeftSemi, None,
      markedExchange(attrA), keylessExchange(attrB))
    assert(leaves(keylessRight).nonEmpty &&
      leaves(keylessRight).forall(_.mayContainUnknownPartitionKeys),
      s"a keyless right side proves nothing: ${leaves(keylessRight)}")

    val anti = SortMergeJoinExec(attrA :: Nil, attrB :: Nil, LeftAnti, None,
      markedExchange(attrA), unmarkedExchange(attrB))
    assert(leaves(anti).nonEmpty &&
      leaves(anti).forall(_.mayContainUnknownPartitionKeys),
      s"the unmatched rows include the undeclared ones: ${leaves(anti)}")
  }

  test("SPARK-59050: SPJ: inner join marker clearing reaches nested collections") {
    // `ShuffledJoin`'s `InnerLike` arm passes each child's partitioning into the joined
    // collection as reported, so the next inner join can find marked members nested inside a
    // collection inherited from an all-marked inner join below. SQL can produce that shape:
    // two one-side-shuffled RIGHT OUTER joins with the same declared keys each expose a marked
    // output, joining those two keeps an all-marked collection, and a following join against an
    // accurate keyed table supplies the unmarked sibling (the end-to-end counterpart below
    // pins that path). The nodes are hand-built here to isolate the shape from planner
    // choices, through the same exchange-leaf idiom used above.
    val attrA = AttributeReference("a", IntegerType)()
    val attrB = AttributeReference("b", IntegerType)()
    val keys = Seq(InternalRow(1), InternalRow(2))
    def markedKP(e: AttributeReference): KeyedPartitioning =
      KeyedPartitioning(Seq(e), keys)
        .withLayout(_.copy(unknownKeysOrigin = Some(HASH_ROUTING)))
    def markedExchange(e: AttributeReference): ShuffleExchangeExec =
      ShuffleExchangeExec(markedKP(e), new LocalTableScanExec(Seq(e), Nil, None, false))
    def plainExchange(e: AttributeReference): ShuffleExchangeExec =
      ShuffleExchangeExec(KeyedPartitioning(Seq(e), keys),
        new LocalTableScanExec(Seq(e), Nil, None, false))
    // The first join: two marked children, no unmarked sibling -> its collection stays marked.
    val inner1 = SortMergeJoinExec(attrA :: Nil, attrA :: Nil, Inner, None,
      markedExchange(attrA), markedExchange(attrA))
    // The second join nests that collection next to an unmarked sibling -> the clearing must
    // reach inside it.
    val inner2 = SortMergeJoinExec(attrA :: Nil, attrB :: Nil, Inner, None,
      inner1, plainExchange(attrB))
    val cleared = physical.PartitioningCollection.flatten(inner2.outputPartitioning)
      .collect { case k: KeyedPartitioning => k }
    assert(cleared.size == 3, cleared.toString)
    assert(cleared.forall(!_.mayContainUnknownPartitionKeys),
      s"the unmarked sibling must clear every marked member: $cleared")
    // And a marked sibling of an all-marked nested collection excuses nothing: all stay marked.
    val inner3 = SortMergeJoinExec(attrA :: Nil, attrB :: Nil, Inner, None,
      markedExchange(attrA), inner1)
    val kept = physical.PartitioningCollection.flatten(inner3.outputPartitioning)
      .collect { case k: KeyedPartitioning => k }
    assert(kept.size == 3, kept.toString)
    assert(kept.forall(_.mayContainUnknownPartitionKeys),
      s"an all-marked chain must keep its markers: $kept")
  }

  test("SPARK-59050: SPJ: marker clearing reaches a nested all-marked collection built by SQL") {
    // End-to-end counterpart to the hand-built test above. The first two RIGHT OUTER joins
    // one-side-shuffle `t` and `u` onto `a`'s and `b`'s declared keys {1, 2}; their id=3 rows
    // are out-of-set, so both join outputs are marked. The inner join of those two outputs
    // pairs marked against marked on equal key sequences, so its collection stays all-marked.
    // The final join against the accurate keyed table `w` then supplies the unmarked sibling:
    // the clearing must reach inside the nested collection, and id=3's rows, dropped by `w`,
    // must not cost the plan its storage-partitioned final join.
    createTable("a", columns, Array(identity("id")))
    createTable("b", columns, Array(identity("id")))
    createTable("w", columns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.a VALUES (1, 'a1', NULL), (2, 'a2', NULL)")
    sql("INSERT INTO testcat.ns.b VALUES (1, 'b1', NULL), (2, 'b2', NULL)")
    sql("INSERT INTO testcat.ns.w VALUES (1, 'w1', NULL), (2, 'w2', NULL)")

    withTable("t", "u") {
      sql("CREATE TABLE t (id INT, data STRING) USING parquet")
      sql("INSERT INTO t VALUES (1, 't1'), (2, 't2'), (3, 't3')")
      sql("CREATE TABLE u (id INT, data STRING) USING parquet")
      sql("INSERT INTO u VALUES (1, 'u1'), (2, 'u2'), (3, 'u3')")

      val query =
        """
          |SELECT r3.id, w.data
          |FROM (
          |  SELECT r1.id FROM (
          |    SELECT tt.id AS id FROM testcat.ns.a RIGHT OUTER JOIN t tt ON a.id = tt.id
          |  ) r1
          |  JOIN (
          |    SELECT uu.id AS id FROM testcat.ns.b RIGHT OUTER JOIN u uu ON b.id = uu.id
          |  ) r2 ON r1.id = r2.id
          |) r3
          |JOIN testcat.ns.w ON r3.id = w.id
          |""".stripMargin
      val expected = Seq(Row(1, "w1"), Row(2, "w2"))

      // Baseline without SPJ.
      withSQLConf(SQLConf.V2_BUCKETING_ENABLED.key -> "false") {
        checkAnswer(sql(query), expected)
      }

      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          "spark.sql.autoBroadcastJoinThreshold" -> "-1",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(query)
        checkAnswer(df, expected)
        // Only the two one-side shuffles carry the marker: the final join storage-partitions
        // without a re-shuffle (a third shuffle here would mean the marked-vs-marked pairing
        // was refused).
        assertShuffleMayContainUnknownPartitionKeys(df.queryExecution.executedPlan,
          Seq(true, true))
        // The clearing reached the nested collection: every keyed leaf of the final output is
        // unmarked.
        val leaves = physical.PartitioningCollection
          .flatten(df.queryExecution.executedPlan.outputPartitioning)
          .collect { case k: KeyedPartitioning => k }
        assert(leaves.nonEmpty, s"expected keyed leaves in the final output: " +
          df.queryExecution.executedPlan)
        assert(leaves.forall(!_.mayContainUnknownPartitionKeys),
          s"the unmarked sibling must clear the nested collection: $leaves")
      }
    }
  }

  test("SPARK-59050: SPJ: inner join drops out-of-set rows before the cleared marker is trusted") {
    // Data-level companion to the spurious-marker tests: `t` here genuinely holds an out-of-set
    // row (5, 'z') that a's declared keys cannot match. The inner join drops it, so every row
    // reaching the cleared-marker layout carries a declared key; the downstream storage-
    // partitioned join must then return exactly the matched rows: ids 1..4, and NOT id=5 even
    // though u holds it. If the marker were cleared for a shape that keeps out-of-set rows,
    // this query would silently lose or misplace matches.
    val cols = Array(
      Column.create("id", IntegerType),
      Column.create("k", StringType),
      Column.create("data", StringType))
    createTable("a", cols, Array(identity("id"), identity("k")))
    createTable("u", cols, Array(identity("id")))
    sql("INSERT INTO testcat.ns.a VALUES " +
      "(1, 'x', 'a1'), (2, 'x', 'a2'), (3, 'x', 'a3'), (4, 'x', 'a4')")
    sql("INSERT INTO testcat.ns.u VALUES (1, NULL, 'u1'), (2, NULL, 'u2'), (3, NULL, 'u3'), " +
      "(4, NULL, 'u4'), (5, NULL, 'u5')")

    withTable("t") {
      sql("CREATE TABLE t (id INT, k STRING, data STRING) USING parquet")
      sql("INSERT INTO t VALUES (1, 'x', 't1'), (2, 'x', 't2'), (3, 'x', 't3'), " +
        "(4, 'x', 't4'), (5, 'z', 't5')")

      val query =
        """
          |SELECT r.id, u.data
          |FROM (SELECT t.id AS id FROM t JOIN testcat.ns.a a ON a.id = t.id AND a.k = t.k) r
          |JOIN testcat.ns.u u ON r.id = u.id
          |""".stripMargin
      // id=5 dropped by the inner join (a has no (5, *)); u's id=5 row has no partner.
      val expected = Seq(Row(1, "u1"), Row(2, "u2"), Row(3, "u3"), Row(4, "u4"))

      // Baseline without SPJ.
      withSQLConf(SQLConf.V2_BUCKETING_ENABLED.key -> "false") {
        checkAnswer(sql(query), expected)
      }

      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(query)
        checkAnswer(df, expected)
        // The marker cleared, so the second join storage-partitions: only the first join's
        // one-side shuffle remains.
        assertShuffleMayContainUnknownPartitionKeys(df.queryExecution.executedPlan, Seq(true))
      }
    }
  }

  test("SPARK-59050: SPJ: genuine unknown keys survive an inner join on a key subset") {
    // Adversarial shape against the spurious-marker clearing: the RIGHT OUTER output `r` is a
    // single unknown-keyed KP carrying a GENUINE unknown row (1, 'zz'); it inner-joins `x`
    // (a keyed table declaring the same key set) on a strict subset of the key columns; the
    // join to `u` below matches on the full (id, k). The (1,'zz','xa','uz') match must survive:
    // clearing markers only applies to mixed collections where every row already carries a
    // declared key,
    // and here the planner re-shuffles `r`'s side onto u's layout (the (id)-only claim cannot
    // pair with the (id,k) spec), routing (1,'zz') by its full tuple into its own partition.
    val cols = Array(
      Column.create("id", IntegerType),
      Column.create("k", StringType),
      Column.create("data", StringType))
    createTable("a", cols, Array(identity("id"), identity("k")))
    createTable("x", cols, Array(identity("id"), identity("k")))
    createTable("u", cols, Array(identity("id"), identity("k")))
    sql("INSERT INTO testcat.ns.a VALUES (1, 'x', 'a1'), (2, 'x', 'a2')")
    sql("INSERT INTO testcat.ns.x VALUES (1, 'x', 'xa'), (2, 'x', 'xb')")
    sql("INSERT INTO testcat.ns.u VALUES (1, 'x', 'ux'), (2, 'x', 'ub'), (1, 'zz', 'uz')")

    withTable("t") {
      sql("CREATE TABLE t (id INT, k STRING, data STRING) USING parquet")
      sql("INSERT INTO t VALUES (1, 'x', 't1'), (2, 'x', 't2'), (1, 'zz', 't3')")

      val query =
        """
          |SELECT r.id, r.k, x.data, u.data
          |FROM (SELECT t.id AS id, t.k AS k FROM testcat.ns.a a RIGHT OUTER JOIN t
          |      ON a.id = t.id AND a.k = t.k) r
          |JOIN testcat.ns.x x ON r.id = x.id
          |JOIN testcat.ns.u u ON r.id = u.id AND r.k = u.k
          |""".stripMargin
      val expected = Seq(Row(1, "x", "xa", "ux"), Row(2, "x", "xb", "ub"),
        Row(1, "zz", "xa", "uz"))

      withSQLConf(SQLConf.V2_BUCKETING_ENABLED.key -> "false") {
        checkAnswer(sql(query), expected)
      }
      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(query)
        checkAnswer(df, expected)
        // Pin the total exchange count so later silent shuffles surface: the marked (id, k)
        // side refuses to pair on the subset key, cascading one-side shuffles around it.
        // The three exchanges shuffle t onto a's (id, k) layout, r onto x's (id) layout, and
        // the marked side onto u's (id, k) layout. x itself does not shuffle: its key k is
        // pruned from its scan output and the surviving (id) projection still pairs
        // (SPARK-59248).
        val plan = df.queryExecution.executedPlan
        val shuffles = collectAllShuffles(plan)
        assert(shuffles.size == 3, s"expected 3 exchanges, got ${shuffles.size}:\n$plan")
      }
    }
  }

  test("SPARK-59050: SPJ: a window keyed on a subset of an unknown-keyed layout must shuffle") {
    // The right-outer join preserves pt's out-of-set row (1, 9): the surviving layout declares
    // (id, k) pairs (1, 0)..(4, 0) only. A window keyed on `id` alone must not run
    // partition-locally on it: the declared (1, 0) row and the hash-placed (1, 9) row can
    // sit in different partitions, splitting the count for id=1 into two groups of 1.
    // `keysSatisfy` refuses the subset relaxation for an unknown-keyed layout.
    val cols = Array(
      Column.create("id", IntegerType),
      Column.create("k", IntegerType),
      Column.create("data", StringType))
    createTable("pa", cols, Array(identity("id"), identity("k")))
    sql("INSERT INTO testcat.ns.pa VALUES " +
      "(1, 0, 'a1'), (2, 0, 'a2'), (3, 0, 'a3'), (4, 0, 'a4')")
    withTable("pt") {
      sql("CREATE TABLE pt (id INT, k INT, data STRING) USING parquet")
      sql("INSERT INTO pt VALUES " +
        "(1, 0, 't1'), (2, 0, 't2'), (3, 0, 't3'), (4, 0, 't4'), (1, 9, 'u1')")
      val query =
        """
          |SELECT id, k, COUNT(*) OVER (PARTITION BY id) FROM (
          |  SELECT /*+ MERGE */ pt.id AS id, pt.k AS k FROM testcat.ns.pa pa
          |  RIGHT OUTER JOIN pt ON pa.id = pt.id AND pa.k = pt.k) r
          |""".stripMargin
      // AQE off pins the plan shape; AQE on replans the same query over stage outputs and must
      // still return correct counts (the marker survives `ShuffleQueryStageExec`).
      for (adaptive <- Seq(false, true)) {
        withSQLConf(
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
            "spark.sql.autoBroadcastJoinThreshold" -> "-1",
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString) {
          val df = sql(query)
          checkAnswer(df, Seq(Row(1, 0, 2), Row(2, 0, 1), Row(3, 0, 1), Row(4, 0, 1),
            Row(1, 9, 2)))
          if (!adaptive) {
            // Two shuffles: the first join's one-side shuffle plus the window's exchange.
            val plan = df.queryExecution.executedPlan
            val shuffles = collectAllShuffles(plan)
            assert(shuffles.size == 2, s"the window must pay an exchange, got:\n$plan")
            assert(shuffles.exists(!_.outputPartitioning.isInstanceOf[KeyedPartitioning]),
              s"expected a non-keyed (window) exchange, got:\n$plan")
          }
        }
      }
    }
  }

  test("SPARK-59050: SPJ: a window keyed on the full key of an unknown-keyed layout does not " +
    "shuffle") {
    // Positive control for the marked branch of `keysSatisfy`: whole declared keys co-locate, so
    // a window keyed on the COMPLETE partition key of a marked layout still runs
    // partition-locally. A gate that over-rejects (e.g. also refusing full-key clustering) keeps
    // every wrong-results test green and only silently adds shuffles; this test would not.
    val cols = Array(
      Column.create("id", IntegerType),
      Column.create("k", IntegerType),
      Column.create("data", StringType))
    createTable("qa", cols, Array(identity("id"), identity("k")))
    sql("INSERT INTO testcat.ns.qa VALUES (1, 0, 'a1'), (2, 0, 'a2'), (3, 0, 'a3')")
    withTable("qt") {
      sql("CREATE TABLE qt (id INT, k INT, data STRING) USING parquet")
      sql("INSERT INTO qt VALUES (1, 0, 't1'), (2, 0, 't2'), (3, 0, 't3'), (1, 9, 'u1')")
      val query =
        """
          |SELECT id, k, COUNT(*) OVER (PARTITION BY id, k) FROM (
          |  SELECT /*+ MERGE */ qt.id AS id, qt.k AS k FROM testcat.ns.qa qa
          |  RIGHT OUTER JOIN qt ON qa.id = qt.id AND qa.k = qt.k) r
          |""".stripMargin
      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          "spark.sql.autoBroadcastJoinThreshold" -> "-1",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(query)
        checkAnswer(df, Seq(Row(1, 0, 1), Row(2, 0, 1), Row(3, 0, 1), Row(1, 9, 1)))
        val plan = df.queryExecution.executedPlan
        val shuffles = collectAllShuffles(plan)
        // Only the first join's one-side shuffle; the window rides the marked layout.
        assert(shuffles.size == 1, s"the full-key window must not shuffle, got:\n$plan")
      }
    }
  }

  test("SPARK-59050: SPJ: a global ORDER BY over an unknown-keyed layout must " +
    "range-partition") {
    // The right-outer join preserves obt's out-of-set id=4, which the KeyGroupedPartitioner
    // hash-placed into the partition declaring id=1; without a range exchange the global sort
    // degrades to per-partition sorting and emits [1, 4, 2]. `keysSatisfy` rejects the ordering
    // claim of a marked layout with more than one partition.
    createTable("oba", columns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.oba VALUES (1, 'x', NULL), (2, 'x', NULL)")
    withTable("obt") {
      sql("CREATE TABLE obt (id INT, data STRING) USING parquet")
      sql("INSERT INTO obt VALUES (1, 'p1'), (2, 'p2'), (4, 'p4')")
      val query =
        """
          |SELECT /*+ MERGE */ obt.id FROM testcat.ns.oba ba RIGHT OUTER JOIN obt
          |ON ba.id = obt.id
          |ORDER BY id
          |""".stripMargin
      withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_SORTING_ENABLED.key -> "true",
          "spark.sql.autoBroadcastJoinThreshold" -> "-1",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(query)
        // compare `collect` directly: checkAnswer would sort both sides and hide the order.
        val ordered = df.collect().map(_.getInt(0)).toSeq
        assert(ordered == Seq(1, 2, 4), s"global order broken: $ordered")
        val plan = df.queryExecution.executedPlan
        val shuffles = collectAllShuffles(plan)
        // Two exchanges: the first join's one-side shuffle plus the range partitioning.
        assert(shuffles.size == 2, s"expected 2 exchanges, got ${shuffles.size}:\n$plan")
        assert(shuffles.exists(_.outputPartitioning.isInstanceOf[physical.RangePartitioning]),
          s"a range exchange must precede the global sort, got:\n$plan")
      }
    }
  }

  test("SPARK-59289: a grouping over a keyed shuffle stage survives an AQE round") {
    // `GroupPartitionsExec` carries its grouping and its reported partitioning as constructor
    // fields, so a child rewrite no longer re-derives them. AQE is where a child gets rewritten
    // under a node that is already planned, so this runs the shape under it with every shuffle
    // read rule on: the second join's grouping sits over the first join, whose own right leg is
    // a keyed shuffle stage.
    //
    // What this does NOT do is get a rewrite applied to that stage, and the reason is structural.
    // `CoalesceShufflePartitions` only coalesces a group whose leaves are all query stages, and
    // `OptimizeShuffleWithLocalRead` needs the stage to be a broadcast join's own probe side. A
    // storage-partitioned join always keeps one side as a scan, which is neither. So this test
    // still passes with the gate in `GroupPartitionsExec.outputPartitioning` removed: it is
    // coverage of the SPJ-under-AQE shape, and the gate itself is pinned by
    // `GroupPartitionsExecSuite`'s "the keyed claim goes when the child no longer reports what
    // was planned", which does fail without it.
    val cols = Array(Column.create("id", IntegerType), Column.create("data", StringType))
    createTable("aqeka", cols, Array(identity("id")))
    createTable("aqekb", cols, Array(identity("id")))
    sql("INSERT INTO testcat.ns.aqeka VALUES (1, 'a1'), (2, 'a2'), (3, 'a3'), (4, 'a4')")
    sql("INSERT INTO testcat.ns.aqekb VALUES (1, 'b1'), (2, 'b2'), (3, 'b3')")

    withTable("aqept") {
      sql("CREATE TABLE aqept (id INT, data STRING) USING parquet")
      sql("INSERT INTO aqept VALUES (1,'p1'),(2,'p2'),(3,'p3'),(4,'p4'),(5,'p5')")

      val query =
        """
          |SELECT j.id, b.data
          |FROM (
          |  SELECT a.id AS id FROM testcat.ns.aqeka a JOIN aqept t ON a.id = t.id
          |) j
          |JOIN testcat.ns.aqekb b ON j.id = b.id
          |""".stripMargin
      val expected = Seq(Row(1, "b1"), Row(2, "b2"), Row(3, "b3"))

      // The broadcast threshold is off so both joins stay shuffle joins, which is what keeps the
      // keyed shuffle and the grouping in the plan at all.
      Seq(false, true).foreach { aqeEnabled =>
        withSQLConf(
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqeEnabled.toString,
            SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
            SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1",
            SQLConf.LOCAL_SHUFFLE_READER_ENABLED.key -> "true",
            "spark.sql.autoBroadcastJoinThreshold" -> "-1") {
          val df = sql(query)
          checkAnswer(df, expected)
          val plan = df.queryExecution.executedPlan
          assert(ValidateRequirements.validate(plan),
            s"aqe=$aqeEnabled: the executed plan must satisfy every required distribution:\n$plan")

          // The shape the test exists for. Without these the assertions above would pass on a
          // plan that had lost the storage-partitioned join entirely.
          val groupings = collectAllGroupPartitions(plan)
          assert(groupings.size == 2,
            s"aqe=$aqeEnabled: the second join groups both of its sides:\n$plan")
          groupings.foreach { grouping =>
            assert(grouping.outputPartitioning.isInstanceOf[physical.KeyedPartitioning],
              s"aqe=$aqeEnabled: each still claims the layout it was planned for:\n$plan")
          }
          val keyed = collectAllShuffles(plan)
            .filter(_.outputPartitioning.isInstanceOf[physical.KeyedPartitioning])
          assert(keyed.size == 1,
            s"aqe=$aqeEnabled: one keyed shuffle, under the grouping:\n$plan")
        }
      }
    }
  }

  test("SPARK-59289: a second pass leaves a storage-partitioned join this rule planned alone") {
    // `EnsureRequirements` runs again on a plan it produced: it sits in the preparation batch
    // `AdaptiveSparkPlanExec` re-applies to every re-planned query stage. This PR decides the
    // co-partitioned child once, so a second pass has to recognise its own work rather than peel
    // it apart and rebuild something else, and `keepArrivedPairing` is that recognition. It is an
    // explicit decision here, not a property of reusing a node the old code found at depth, so it
    // gets asserted rather than measured.
    //
    // One query per way the rule can plan a storage-partitioned join, including a partially
    // clustered one so the replicating path runs. Each case also pins the shape it exercises:
    // idempotency over a plan the rule left alone proves nothing.
    val rule = new EnsureRequirements()
    val idCols = Array(Column.create("id", IntegerType), Column.create("data", StringType))
    val deptCols = Array(Column.create("id", IntegerType), Column.create("dept", IntegerType),
      Column.create("data", StringType))
    createTable("ip1", idCols, Array(identity("id")))
    createTable("ip2", idCols, Array(identity("id")))
    createTable("ip3", idCols, Array(identity("id")))
    createTable("ip4", deptCols, Array(identity("id"), identity("dept")))
    sql("INSERT INTO testcat.ns.ip1 VALUES (1, 'x1'), (2, 'x2'), (3, 'x3')")
    sql("INSERT INTO testcat.ns.ip2 VALUES (1, 'y1'), (2, 'y2'), (3, 'y3')")
    // Key 1 twice, so it holds two splits and the side is not grouped. `createTable` puts one row
    // per split, and that is what partially clustered distribution replicates the other side
    // against. The key sets also differ ({1,2,3} vs {1,2,4}), which is what the push branch is for.
    sql("INSERT INTO testcat.ns.ip3 VALUES (1, 'z1'), (1, 'z1b'), (2, 'z2'), (4, 'z4')")
    sql("INSERT INTO testcat.ns.ip4 VALUES (1, 10, 'w1'), (2, 20, 'w2'), (3, 30, 'w3')")

    withTable("ippt") {
      sql("CREATE TABLE ippt (id INT, data STRING) USING parquet")
      sql("INSERT INTO ippt VALUES (1,'p1'),(2,'p2'),(3,'p3')")

      val common = Seq(
        SQLConf.V2_BUCKETING_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        "spark.sql.autoBroadcastJoinThreshold" -> "-1")

      val cases = Seq(
        ("aligned as they stand",
          Seq.empty[(String, String)],
          "SELECT a.id FROM testcat.ns.ip1 a JOIN testcat.ns.ip2 b ON a.id = b.id",
          (p: SparkPlan) =>
            assert(collectAllShuffles(p).isEmpty && collectAllGroupPartitions(p).isEmpty,
              "the two sides already line up, so the rule adds nothing")),
        ("pushed common partition values",
          Seq(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true"),
          "SELECT a.id FROM testcat.ns.ip1 a JOIN testcat.ns.ip3 b ON a.id = b.id",
          (p: SparkPlan) => {
            assert(collectAllShuffles(p).isEmpty, "the merged keys are pushed, not shuffled")
            assert(collectAllGroupPartitions(p).size == 2, "one grouping a side")
          }),
        ("partially clustered",
          Seq(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true"),
          "SELECT a.id FROM testcat.ns.ip1 a JOIN testcat.ns.ip3 b ON a.id = b.id",
          (p: SparkPlan) =>
            assert(collectAllGroupPartitions(p).exists(_.distributePartitions),
              "one side keeps its splits while the other is replicated across them")),
        ("one side shuffled onto the other's keys",
          Seq(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true"),
          "SELECT a.id FROM testcat.ns.ip1 a JOIN ippt t ON a.id = t.id",
          (p: SparkPlan) =>
            assert(collectAllShuffles(p).count(
              _.outputPartitioning.isInstanceOf[physical.KeyedPartitioning]) == 1,
              "the plain side is shuffled onto the keyed one")),
        ("join keys a subset of the partition keys",
          Seq(SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
            SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false"),
          // `dept` is selected so column pruning keeps it: without it the scan reports a layout
          // already narrowed to `id` and there is no subset left for the rule to project.
          "SELECT a.id, a.dept FROM testcat.ns.ip4 a JOIN testcat.ns.ip1 b ON a.id = b.id",
          (p: SparkPlan) =>
            assert(collectAllGroupPartitions(p).exists(_.joinKeyPositions.isDefined),
              s"the two-key side is projected onto the join key:\n${p.treeString}")),
        // The shape `keepArrivedPairing` exists for, and the only one of these that needs it: a
        // projecting grouping over the keyed side and a keyed shuffle over the other. On a second
        // pass the peel hands the pairing a raw left that projects again, so it stops looking
        // co-partitioned as it stands, and both sides get aligned to a key set they already hold.
        ("a projecting grouping beside a keyed shuffle",
          Seq(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
            SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false"),
          "SELECT a.id, a.dept FROM testcat.ns.ip4 a JOIN ippt t ON a.id = t.id",
          (p: SparkPlan) => {
            assert(collectAllGroupPartitions(p).exists(_.joinKeyPositions.isDefined),
              s"the keyed side keeps its own layout with a projection:\n${p.treeString}")
            assert(collectAllShuffles(p).count(
              _.outputPartitioning.isInstanceOf[physical.KeyedPartitioning]) == 1,
              s"and the plain side is shuffled onto it:\n${p.treeString}")
          }))

      cases.foreach { case (name, confs, query, checkShape) =>
        withSQLConf(common ++ confs: _*) {
          val planned = rule.apply(sql(query).queryExecution.sparkPlan)
          checkShape(planned)
          assert(rule.apply(planned) == planned,
            s"$name: a second pass must leave this rule's own plan alone:\n${planned.treeString}")
        }
      }
    }
  }

  test("SPARK-59050: SPJ: marked layouts in different key orders still shuffle before they join") {
    // The union declares keys in child order [3, 4, 1, 2]. The first join one-side-shuffles rt's
    // out-of-set id=5 onto it at hash(5) % 4 and marks the layout. The second join aligns rs to
    // that order, so the marked side keeps its routing. b is an independent one-side-shuffled
    // marked layout [1, 2, 3, 4] with id=5 at hash(5) % 4. The two id=5 rows sit at the same index
    // but under different keys. Pairing the sides would align one to the other's key order and move
    // its id=5 row, so the final marked-vs-marked join must shuffle.
    val cols = Array(Column.create("id", IntegerType), Column.create("data", StringType))
    createTable("rp", cols, Array(identity("id")))
    createTable("rq", cols, Array(identity("id")))
    createTable("rs", cols, Array(identity("id")))
    createTable("ra2", cols, Array(identity("id")))
    sql("INSERT INTO testcat.ns.rp VALUES (3, 'p3'), (4, 'p4')")
    sql("INSERT INTO testcat.ns.rq VALUES (1, 'q1'), (2, 'q2')")
    sql("INSERT INTO testcat.ns.rs VALUES (1, 's1'), (2, 's2'), (3, 's3'), (4, 's4')")
    sql("INSERT INTO testcat.ns.ra2 VALUES (1, 'x1'), (2, 'x2'), (3, 'x3'), (4, 'x4')")

    withTable("rt", "rt2") {
      sql("CREATE TABLE rt (id INT, data STRING) USING parquet")
      sql("INSERT INTO rt VALUES (1,'t1'),(2,'t2'),(3,'t3'),(4,'t4'),(5,'t5')")
      sql("CREATE TABLE rt2 (id INT, data STRING) USING parquet")
      sql("INSERT INTO rt2 VALUES (1,'y1'),(2,'y2'),(3,'y3'),(4,'y4'),(5,'y5')")

      val query =
        """
          |SELECT r2.id, b.data
          |FROM (
          |  SELECT r1.id FROM (
          |    SELECT tt.id AS id FROM (
          |      SELECT id FROM testcat.ns.rp UNION ALL SELECT id FROM testcat.ns.rq
          |    ) u RIGHT OUTER JOIN rt tt ON u.id = tt.id
          |  ) r1 LEFT OUTER JOIN testcat.ns.rs ss ON r1.id = ss.id
          |) r2
          |JOIN (
          |  SELECT tt2.id AS id, tt2.data AS data FROM testcat.ns.ra2 aa
          |  RIGHT OUTER JOIN rt2 tt2 ON aa.id = tt2.id
          |) b ON r2.id = b.id
          |""".stripMargin
      val expected = Seq(Row(1, "y1"), Row(2, "y2"), Row(3, "y3"), Row(4, "y4"), Row(5, "y5"))

      // Baseline: no SPJ -> all five rows.
      withSQLConf(SQLConf.V2_BUCKETING_ENABLED.key -> "false") {
        checkAnswer(sql(query), expected)
      }
      Seq(false, true).foreach { aqe =>
        withSQLConf(
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
            SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
            "spark.sql.autoBroadcastJoinThreshold" -> "-1",
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
          val df = sql(query)
          checkAnswer(df, expected)
          val plan = stripAQEPlan(df.queryExecution.executedPlan)
          // Three one-side shuffles, all keyed with unknown partition keys: rt onto the union,
          // rt2 onto ra2, and the final join's one-side shuffle of b onto r2. Before SPARK-59050
          // the final join storage-partitioned (only the first two shuffles) and silently lost the
          // id=5 row.
          //
          // The second join needs no shuffle (SPARK-59575). rs is aligned to the marked side's key
          // order, and it holds only keys the marked side declares. The validation assert pins
          // that both sides still satisfy the join's distribution.
          assert(ValidateRequirements.validate(plan),
            s"aqe=$aqe: the executed plan must satisfy every operator's required distribution")
          assertShuffleMayContainUnknownPartitionKeys(plan, Seq(true, true, true))
        }
      }
    }
  }

  /** Whether the cached scans in `plan` all report a marked layout whose routing still holds. */
  private def cachedScansAreRoutedMarked(plan: SparkPlan): Boolean = {
    val scans = collect(plan) { case s: InMemoryTableScanExec => s }
    scans.nonEmpty && scans.forall { s =>
      keyedPartitioningsOf(Seq(s)).exists(kp =>
        kp.mayContainUnknownPartitionKeys && kp.unknownKeysRouted)
    }
  }

  test("SPARK-59575: SPJ: a cached marked layout that partial clustering replicates shuffles") {
    // A cached plan carries a marked layout into a later join, where partial clustering can make
    // it the side that replicates. That alignment gives the keyed claim up, so the pairing gate
    // declines and the join shuffles both sides, which keeps the plan valid.
    val cols = Array(Column.create("id", IntegerType), Column.create("data", StringType))
    createTable("gm", cols, Array(identity("id")))
    createTable("gu", cols, Array.empty)
    createTable("gp", cols, Array(identity("id")))
    sql("INSERT INTO testcat.ns.gm VALUES (1, 'm1'), (2, 'm2'), (3, 'm3')")
    sql("INSERT INTO testcat.ns.gu VALUES (1, 'u1'), (2, 'u2'), (3, 'u3'), (5, 'u5')")
    sql("INSERT INTO testcat.ns.gp VALUES " +
      (1 to 10).flatMap(i => Seq(s"(1, 'p$i')", s"(2, 'p$i')")).mkString(", "))
    val expected = for (id <- 1 to 2; i <- 1 to 10) yield Row(id, s"u$id", s"p$i")

    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        "spark.sql.autoBroadcastJoinThreshold" -> "-1") {
      // The left join one-side-shuffles gu onto gm's [1, 2, 3], and its id=5 row is undeclared.
      val marked = sql("SELECT /*+ MERGE(gm, gu) */ gu.id AS id, gu.data AS d " +
        "FROM testcat.ns.gu LEFT JOIN testcat.ns.gm ON gm.id = gu.id")
      marked.cache()
      try {
        marked.count()
        marked.createOrReplaceTempView("gc")
        withSQLConf(
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true") {
          Seq(false, true).foreach { aqe =>
            withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
              val appender = new LogAppender("the pairing gate")
              withLogAppender(appender, loggerNames = Seq(classOf[EnsureRequirements].getName),
                  level = Some(Level.INFO)) {
                val df =
                  sql("SELECT gc.id, gc.d, gp.data FROM gc JOIN testcat.ns.gp ON gc.id = gp.id")
                checkAnswer(df, expected)
                if (!aqe) {
                  val plan = df.queryExecution.executedPlan
                  assert(cachedScansAreRoutedMarked(plan), s"the cached side is marked:\n$plan")
                  assert(ValidateRequirements.validate(plan))
                  assert(collectAllShuffles(plan).size == 2,
                    s"the gate declines the pairing and both sides shuffle:\n$plan")
                }
              }
              // Every earlier refusal in `checkKeyGroupCompatible` gives the same two shuffles,
              // so the log is what shows that the gate itself declined.
              assert(appender.loggingEvents.exists(_.getMessage.getFormattedMessage
                .contains("Not storage-partitioning this join after all")),
                s"aqe=$aqe: the pairing gate declines the join")
            }
          }
        }
      } finally {
        marked.unpersist()
        spark.catalog.dropTempView("gc")
      }
    }
  }

  test("SPARK-59575: SPJ: two cached marked layouts in a union's key order pair as they stand") {
    // Two marked sides pair only while both route their undeclared rows by the hash. Each cached
    // side declares the union's key order [3, 4, 1, 2]. Partial clustering pushes the merged keys
    // to both, in that declared order, so neither alignment moves a partition. Both keep their
    // routing, and the join needs no shuffle.
    val cols = Array(Column.create("id", IntegerType), Column.create("data", StringType))
    createTable("hp", cols, Array(identity("id")))
    createTable("hq", cols, Array(identity("id")))
    createTable("ht1", cols, Array.empty)
    createTable("ht2", cols, Array.empty)
    sql("INSERT INTO testcat.ns.hp VALUES (3, 'p3'), (4, 'p4')")
    sql("INSERT INTO testcat.ns.hq VALUES (1, 'q1'), (2, 'q2')")
    sql("INSERT INTO testcat.ns.ht1 VALUES " + (1 to 5).map(i => s"($i, 'a$i')").mkString(", "))
    sql("INSERT INTO testcat.ns.ht2 VALUES " + (1 to 5).map(i => s"($i, 'b$i')").mkString(", "))
    val expected = (1 to 5).map(i => Row(i, s"a$i", s"b$i"))

    withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
        "spark.sql.autoBroadcastJoinThreshold" -> "-1") {
      // Each right join one-side-shuffles its table onto the union, and its id=5 row is undeclared.
      def markedSide(t: String): DataFrame = sql(s"SELECT tt.id AS id, tt.data AS d FROM (" +
        "SELECT id FROM testcat.ns.hp UNION ALL SELECT id FROM testcat.ns.hq" +
        s") u RIGHT OUTER JOIN testcat.ns.$t tt ON u.id = tt.id")
      var sides = Seq.empty[DataFrame]
      try {
        Seq("ht1" -> "hc1", "ht2" -> "hc2").foreach { case (t, view) =>
          val side = markedSide(t)
          sides :+= side
          side.cache()
          side.count()
          side.createOrReplaceTempView(view)
        }
        withSQLConf(
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true",
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
          val df = sql("SELECT hc1.id, hc1.d, hc2.d FROM hc1 JOIN hc2 ON hc1.id = hc2.id")
          checkAnswer(df, expected)
          val plan = df.queryExecution.executedPlan
          assert(cachedScansAreRoutedMarked(plan), s"both cached sides are marked:\n$plan")
          assert(ValidateRequirements.validate(plan))
          assert(collectAllShuffles(plan).isEmpty, s"the two sides pair as they stand:\n$plan")
        }
      } finally {
        sides.foreach(_.unpersist())
        Seq("hc1", "hc2").foreach(spark.catalog.dropTempView)
      }
    }
  }

  test("SPARK-59575: SPJ: a marked side aligned in its own key order stays a shuffle template") {
    // The union declares keys in child order [3, 4, 1, 2], and the first join marks st's
    // one-side-shuffled layout in that order. The second join aligns ss to it rather than to the
    // sorted keys, so the marked side keeps its hash routing. The third join then shuffles only
    // the unkeyed t3 onto it. Aligned to the sorted keys, the marked side would lose its routing,
    // and the third join would shuffle the second join's whole output as well. The marked side is
    // the second join's left side in one query and its right side in the other.
    val cols = Array(Column.create("id", IntegerType), Column.create("data", StringType))
    createTable("sp", cols, Array(identity("id")))
    createTable("sq", cols, Array(identity("id")))
    createTable("ss", cols, Array(identity("id")))
    sql("INSERT INTO testcat.ns.sp VALUES (3, 'p3'), (4, 'p4')")
    sql("INSERT INTO testcat.ns.sq VALUES (1, 'q1'), (2, 'q2')")
    sql("INSERT INTO testcat.ns.ss VALUES (1, 's1'), (2, 's2'), (3, 's3'), (4, 's4')")

    withTable("st", "st3") {
      sql("CREATE TABLE st (id INT, data STRING) USING parquet")
      sql("INSERT INTO st VALUES (1,'t1'),(2,'t2'),(3,'t3'),(4,'t4'),(5,'t5')")
      sql("CREATE TABLE st3 (id INT, data STRING) USING parquet")
      sql("INSERT INTO st3 VALUES (1,'y1'),(2,'y2'),(3,'y3'),(4,'y4'),(5,'y5')")

      val marked =
        """SELECT tt.id AS id FROM (
          |  SELECT id FROM testcat.ns.sp UNION ALL SELECT id FROM testcat.ns.sq
          |) u RIGHT OUTER JOIN st tt ON u.id = tt.id""".stripMargin
      val queries = Seq(
        "marked side on the left" ->
          s"""SELECT r2.id, t3.data
             |FROM (
             |  SELECT r1.id FROM ($marked) r1 LEFT OUTER JOIN testcat.ns.ss ss ON r1.id = ss.id
             |) r2
             |JOIN st3 t3 ON r2.id = t3.id""".stripMargin,
        "marked side on the right" ->
          s"""SELECT r2.id, t3.data
             |FROM (
             |  SELECT r1.id FROM testcat.ns.ss ss RIGHT OUTER JOIN ($marked) r1 ON ss.id = r1.id
             |) r2
             |JOIN st3 t3 ON r2.id = t3.id""".stripMargin)
      val expected = (1 to 5).map(i => Row(i, s"y$i"))

      queries.foreach { case (clue, query) =>
        withClue(s"$clue: ") {
          withSQLConf(SQLConf.V2_BUCKETING_ENABLED.key -> "false") {
            checkAnswer(sql(query), expected)
          }
          withSQLConf(
              SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
              SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
              SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
              "spark.sql.autoBroadcastJoinThreshold" -> "-1",
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
            val df = sql(query)
            checkAnswer(df, expected)
            val plan = df.queryExecution.executedPlan
            assert(ValidateRequirements.validate(plan))
            // st onto the union, and st3 onto the marked side. Both are keyed one-side shuffles.
            assertShuffleMayContainUnknownPartitionKeys(plan, Seq(true, true))
          }
        }
      }
    }
  }

  test("SPARK-59575: SPJ: a marked side read twice pairs over a reused exchange") {
    // Each branch of the UNION ALL aligns a different keyed table to the same marked side, so the
    // second branch reuses the first one's shuffle of st. A `ReusedExchangeExec` reports that
    // shuffle's partitioning remapped onto its own output, and the `GroupPartitionsExec` above it
    // has to accept that as the partitioning it was planned over. The union is in both key orders:
    // the sorted one failed this way before the declared-order merge too.
    val cols = Array(Column.create("id", IntegerType), Column.create("data", StringType))
    Seq("sp", "sq", "ss", "ssub").foreach(t => createTable(t, cols, Array(identity("id"))))
    sql("INSERT INTO testcat.ns.sp VALUES (3, 'p3'), (4, 'p4')")
    sql("INSERT INTO testcat.ns.sq VALUES (1, 'q1'), (2, 'q2')")
    sql("INSERT INTO testcat.ns.ss VALUES (1, 's1'), (2, 's2'), (3, 's3'), (4, 's4')")
    sql("INSERT INTO testcat.ns.ssub VALUES (2, 'u2'), (4, 'u4')")

    withTable("st") {
      sql("CREATE TABLE st (id INT, data STRING) USING parquet")
      sql("INSERT INTO st VALUES (1,'t1'),(2,'t2'),(3,'t3'),(4,'t4'),(5,'t5')")
      val expected = (1 to 5).flatMap(i => Seq.fill(2)(Row(i, s"t$i")))

      Seq("sp" -> "sq", "sq" -> "sp").foreach { case (first, second) =>
        def side(other: String): String =
          s"""SELECT m.id, m.data FROM (
             |  SELECT tt.id, tt.data FROM (
             |    SELECT id FROM testcat.ns.$first UNION ALL SELECT id FROM testcat.ns.$second
             |  ) u RIGHT OUTER JOIN st tt ON u.id = tt.id
             |) m LEFT OUTER JOIN testcat.ns.$other s ON m.id = s.id""".stripMargin
        val query = side("ss") + "\nUNION ALL\n" + side("ssub")
        Seq(false, true).foreach { aqe =>
          withClue(s"$first first, aqe=$aqe: ") {
            withSQLConf(
                SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
                SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
                SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
                SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
                "spark.sql.autoBroadcastJoinThreshold" -> "-1",
                SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
              val df = sql(query)
              checkAnswer(df, expected)
              val plan = stripAQEPlan(df.queryExecution.executedPlan)
              assert(collect(plan) { case r: ReusedExchangeExec => r }.nonEmpty,
                s"the second branch reuses the shuffle of st:\n$plan")
              assert(collectAllShuffles(plan).size === 1, s"one shuffle of st:\n$plan")
              assert(ValidateRequirements.validate(plan))
            }
          }
        }
      }
    }
  }

  test("SPARK-59050: SPJ: a reducer-free identity regrouping keeps the unknown-keyed claim") {
    // The first join one-side-shuffles pt onto pa's sorted keys [1, 2, 3] and marks the layout
    // (pt's id=4 is out-of-set). The second join aligns that marked [1, 2, 3] superset with pb's
    // [1, 2] by pushing the merged keys [1, 2, 3] to both sides. The marked side already holds
    // exactly the merged keys, so its GroupPartitionsExec is a reducer-free identity grouping and
    // must keep the claim; only the subset side pads. This pins that the identity branch is
    // reachable, not dead code.
    val cols = Array(Column.create("id", IntegerType), Column.create("data", StringType))
    createTable("pa", cols, Array(identity("id")))
    createTable("pb", cols, Array(identity("id")))
    sql("INSERT INTO testcat.ns.pa VALUES (1, 'a1'), (2, 'a2'), (3, 'a3')")
    sql("INSERT INTO testcat.ns.pb VALUES (1, 'b1'), (2, 'b2')")
    withTable("pt") {
      sql("CREATE TABLE pt (id INT, data STRING) USING parquet")
      sql("INSERT INTO pt VALUES (1, 't1'), (2, 't2'), (3, 't3'), (4, 't4')")
      val query =
        """
          |SELECT r.id, pb.data
          |FROM (SELECT pt.id AS id FROM testcat.ns.pa RIGHT OUTER JOIN pt ON pa.id = pt.id) r
          |JOIN testcat.ns.pb ON r.id = pb.id
          |""".stripMargin
      val expected = Seq(Row(1, "b1"), Row(2, "b2"))

      // Baseline: no SPJ.
      withSQLConf(SQLConf.V2_BUCKETING_ENABLED.key -> "false") {
        checkAnswer(sql(query), expected)
      }
      // SPARK-59272: partition filtering must not take this join away. On the `true` arm the merge
      // would otherwise intersect down to [1, 2], two groups over the marked side's three input
      // partitions. Pruning the third would forfeit the claim and make the pairing gate decline.
      // Both arms plan the same join.
      Seq(false, true).foreach { partitionFilter =>
        withSQLConf(
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
            "spark.sql.autoBroadcastJoinThreshold" -> "-1",
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
            SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> partitionFilter.toString) {
          val df = sql(query)
          checkAnswer(df, expected)
          val plan = df.queryExecution.executedPlan
          assert(ValidateRequirements.validate(plan),
            s"the executed plan must satisfy every operator's required distribution:\n$plan")
          val secondJoin = collect(plan) { case j: SortMergeJoinExec => j }.head
          assert(collectAllShuffles(plan).size == 1, s"only the first join shuffles:\n$plan")
          // Look only through the second join's wrappers, not into the first join.
          def alignment(plan: SparkPlan): Option[GroupPartitionsExec] = plan match {
            case g: GroupPartitionsExec => Some(g)
            case s: SortExec => alignment(s.child)
            case w: WholeStageCodegenExec => alignment(w.child)
            case i: InputAdapter => alignment(i.child)
            case p: ProjectExec => alignment(p.child)
            case _ => None
          }
          val identityGpe = alignment(secondJoin.left)
          assert(identityGpe.exists(g => g.reducers.isEmpty && g.grouping.isIdentity),
            s"expected a reducer-free identity GroupPartitionsExec, got:\n$plan")
          identityGpe.get.outputPartitioning match {
            case k: KeyedPartitioning =>
              assert(k.mayContainUnknownPartitionKeys,
                "the identity grouping must keep the unknown-keyed claim")
              assert(k.numPartitions === 3,
                s"the marked side keeps all three of its declared keys:\n$plan")
            case other =>
              fail(s"expected a KeyedPartitioning output, got $other")
          }
          assert(secondJoin.right.outputPartitioning.numPartitions == 3,
            s"the other side is padded to the marked side's three keys:\n$plan")
        }
      }
    }
  }

  test("SPARK-59671: a partially clustered join leaves AQE's shuffle coalescing alone") {
    // AQE validates a stage's whole candidate plan before accepting a shuffle-read change: on the
    // base, a storage-partitioned join whose sides are aligned but not grouped kept every shuffle
    // in its stage uncoalesced, unrelated ones included. Partially clustered distribution plans
    // such a pair: the side that keeps its splits spreads them, and the other replicates its
    // group across them, so both report repeated keys on purpose. The assertions below pin the
    // read that the join's presence must leave alone.
    val idCols = Array(Column.create("id", IntegerType), Column.create("data", StringType))
    createTable("pc1", idCols, Array(identity("id")))
    createTable("pc2", idCols, Array(identity("id")))
    sql("INSERT INTO testcat.ns.pc1 VALUES (1, 'a1'), (2, 'a2'), (3, 'a3')")
    // Key 1 twice: the side holding it keeps and spreads its two splits, which is what makes the
    // pair ungrouped while its keys still line up.
    sql("INSERT INTO testcat.ns.pc2 VALUES (1, 'b1'), (1, 'b1b'), (2, 'b2'), (4, 'b4')")

    withSQLConf(
        SQLConf.V2_BUCKETING_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true",
        "spark.sql.autoBroadcastJoinThreshold" -> "-1") {
      val df = sql(
        s"""
           |SELECT /*+ MERGE(a) */ a.id, b.data
           |FROM testcat.ns.pc1 a JOIN testcat.ns.pc2 b ON a.id = b.id
           |UNION ALL
           |SELECT count(*), cast(id % 2 AS STRING)
           |FROM testcat.ns.pc1 GROUP BY id % 2
           |""".stripMargin)
      checkAnswer(df, Seq(Row(1, "b1"), Row(1, "b1b"), Row(2, "b2"), Row(2, "1"), Row(1, "0")))

      val plan = stripAQEPlan(df.queryExecution.executedPlan)
      val joins = collect(plan) { case j: ShuffledJoin => j }
      assert(joins.size == 1, s"test setup: one storage-partitioned join:\n$plan")
      assert(collectGroupPartitions(plan).exists { g =>
        PartitioningCollection.representativeOf(g.outputPartitioning).exists(!_.isGrouped)
      }, s"test setup: the pair is spread, so a side repeats its keys:\n$plan")
      // The join's side shuffles nothing (this suite's `collectShuffles` counts the exchanges a
      // join reads through), and the chain shuffles once, for the aggregate: the stage holding
      // both is the one whose read the join's presence could have kept uncoalesced.
      assert(collectShuffles(plan).isEmpty, s"the join shuffles nothing:\n$plan")
      assert(collectAllShuffles(plan).size === 1,
        s"and the chain shuffles once, for the aggregate:\n$plan")
      val aqeReads = collect(df.queryExecution.executedPlan) { case r: AQEShuffleReadExec => r }
      assert(aqeReads.size === 1 && aqeReads.head.hasCoalescedPartition,
        s"the aggregate's shuffle read must coalesce:\n${df.queryExecution.executedPlan}")

      // And the two share a stage, which is what makes the coalesce a decision the join can
      // block: a read in a stage of its own would coalesce whatever the join did.
      val finalStage = collect(df.queryExecution.executedPlan) {
        case s: ResultQueryStageExec => s
      }
      assert(finalStage.size === 1 && finalStage.head.plan.exists {
        case j: ShuffledJoin => true
        case _ => false
      }, s"test setup: the join is in the stage the read belongs to:\n" +
        s"${df.queryExecution.executedPlan}")
    }
  }

  test("SPARK-59671: a three-table chain keeps its AQE coalescing") {
    val idCols = Array(Column.create("id", IntegerType), Column.create("data", StringType))
    createTable("p3a", idCols, Array(identity("id")))
    createTable("p3b", idCols, Array(identity("id")))
    createTable("p3c", idCols, Array(identity("id")))
    sql("INSERT INTO testcat.ns.p3a VALUES (1, 'a1'), (2, 'a2')")
    sql("INSERT INTO testcat.ns.p3b VALUES (1, 'b1'), (1, 'b1b'), (2, 'b2')")
    sql("INSERT INTO testcat.ns.p3c VALUES (1, 'c1'), (2, 'c2')")
    withSQLConf(
        SQLConf.V2_BUCKETING_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true",
        "spark.sql.autoBroadcastJoinThreshold" -> "-1") {
      val df = sql(
        s"""
           |SELECT /*+ MERGE(a, b), MERGE(a, c) */ a.id AS aid, b.id AS bid, c.data
           |FROM testcat.ns.p3a a JOIN testcat.ns.p3b b ON a.id = b.id
           |JOIN testcat.ns.p3c c ON a.id = c.id
           |UNION ALL
           |SELECT count(*), 0, 'x' FROM testcat.ns.p3a GROUP BY id % 2
           |""".stripMargin)
      // The union coerces the join's `id` and the aggregate's `count(*)` to one type, bigint.
      checkAnswer(df, Seq(Row(1L, 1, "c1"), Row(1L, 1, "c1"), Row(2L, 2, "c2"),
        Row(1L, 0, "x"), Row(1L, 0, "x")))
      val plan = stripAQEPlan(df.queryExecution.executedPlan)
      assert(collectShuffles(plan).isEmpty, s"the chain must not shuffle:\n$plan")
      assert(plan.exists(p => keyedPartitioningsOf(Seq(p)).size >= 2),
        s"test setup: a side reports one keyed member per join key column:\n$plan")
      assert(ValidateRequirements.validate(plan), s"the chain's pairing holds up:\n$plan")
      // Each join zips a spread side against a repeating side: the collection it reports agrees
      // on no origin, so nothing above may read the pair's claim off it, while the groupings
      // below it hold the two complementary stamps.
      val joins = collect(plan) { case j: ShuffledJoin => j }
      assert(joins.nonEmpty, s"test setup: a storage-partitioned chain:\n$plan")
      assert(joins.forall(j => keyedPartitioningsOf(Seq(j)).forall(_.ungroupingOrigin.isEmpty)),
        s"a zipped pair reports no claim of its own:\n$plan")
      val origins = collectAllGroupPartitions(plan).flatMap(_.ungroupingOrigin).distinct
      assert(origins.contains(SPLIT_FOR_JOIN) && origins.contains(REPLICATED_FOR_JOIN),
        s"one side spreads and the other repeats, got $origins:\n$plan")
      assert(collect(df.queryExecution.executedPlan) { case r: AQEShuffleReadExec => r }
        .exists(_.hasCoalescedPartition),
        s"the aggregate's shuffle read must coalesce:\n${df.queryExecution.executedPlan}")
    }
  }

  test("SPARK-59671: an AQE local read over a split scan does not lose matches") {
    // A lower join with a non-bucketed side cannot align, so it hash-shuffles the bucketed scan
    // as its source reports it: ungrouped, with one key's rows across splits. AQE broadcasts the
    // narrow side on its runtime size, and the wide side's shuffle, now a broadcast join's probe
    // side, becomes a local read. A local read reports the partitioning from *before* the shuffle,
    // which is that ungrouped keyed layout. The upper join then reads two layouts that agree key
    // by key while neither holds a key's whole group: consuming them as an aligned pair would zip
    // split i against split i and drop every match that crosses mappers. Validation has to refuse
    // the pair so that AQE keeps the full shuffle read instead.
    val idCols = Array(Column.create("id", IntegerType), Column.create("data", StringType))
    createTable("lrt", idCols, Array(identity("id")))
    createTable("lrs1", idCols, Array.empty[Transform])
    createTable("lrs2", idCols, Array.empty[Transform])
    // Key 1 in two splits, so that no single mapper holds all of its rows. The padding keeps the
    // relation over the runtime broadcast threshold, which is what keeps the upper join a sort
    // merge join reading both lower joins.
    val pad = "x" * 4096
    sql(s"INSERT INTO testcat.ns.lrt VALUES (1, 't1a$pad')")
    sql(s"INSERT INTO testcat.ns.lrt VALUES (1, 't1b$pad')")
    sql("INSERT INTO testcat.ns.lrt VALUES (2, 't2a')")
    sql("INSERT INTO testcat.ns.lrs1 VALUES (1, 's1a'), (2, 's1b')")
    sql("INSERT INTO testcat.ns.lrs2 VALUES (1, 's2a'), (2, 's2b')")

    withSQLConf(
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        // Nothing broadcasts at plan time, so both lower joins plan as sort merge joins and
        // shuffle their sides; AQE broadcasts the narrow sides on their runtime size alone.
        "spark.sql.autoBroadcastJoinThreshold" -> "-1",
        SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "1k",
        // Coalescing would merge the wide side's shuffle into one slot first, and a local read
        // over a single slot holds every row and loses nothing. Off, the read stays one slot per
        // mapper, which is the shape that reports the scan's own ungrouped layout.
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        // More reducer slots than the wide side has mappers, which is when a local read keeps one
        // partition per mapper.
        SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
      val df = sql(
        """
          |SELECT substring(a.data, 1, 3), substring(b.data, 1, 3)
          |FROM (SELECT t1.id AS id, t1.data AS data FROM testcat.ns.lrt t1
          |      JOIN testcat.ns.lrs1 s1 ON t1.id = s1.id) a
          |JOIN (SELECT t2.id AS id, t2.data AS data FROM testcat.ns.lrt t2
          |      JOIN testcat.ns.lrs2 s2 ON t2.id = s2.id) b
          |ON a.id = b.id
          |""".stripMargin)
      // Every pair of key 1's rows across the two relations, and key 2's one pair. A read that
      // kept one partition per mapper and paired them index by index would find only the two
      // same-split pairs of key 1 and key 2's one.
      checkAnswer(df, Seq(Row("t1a", "t1a"), Row("t1a", "t1b"), Row("t1b", "t1a"),
        Row("t1b", "t1b"), Row("t2a", "t2a")))

      // The shape the answer is about, so that it is not read as an accident: the wide side's
      // shuffle carries a scan that reports one key across splits, and both narrow sides ended up
      // broadcast, which is what turned the wide side's shuffle into a local-read candidate.
      val plan = df.queryExecution.executedPlan
      val shuffles = collectAllShuffles(plan)
      // The two wide sides are one scan, so they share one exchange by reuse; each narrow side
      // keeps its own, read whole as its broadcast's build input.
      assert(shuffles.size == 3,
        s"one shared wide-side shuffle and one per narrow side:\n${plan.treeString}")
      val splitScans = shuffles
        .flatMap(s => keyedPartitioningsOf(Seq(s.child))).filter(!_.isGrouped)
      assert(splitScans.nonEmpty,
        s"test setup: a shuffled scan reports a key across splits:\n${plan.treeString}")
      assert(collect(plan) { case j: BroadcastHashJoinExec => j }.size == 2,
        s"test setup: both lower joins broadcast at runtime:\n${plan.treeString}")

      // The refusal this test exists for: no local read may hand out the wide side's ungrouped
      // keyed layout. A local read building a broadcast reads the whole relation and reports the
      // scan's own unknown partitioning, which pairs nothing and is harmless.
      assert(collect(plan) { case r: AQEShuffleReadExec if r.isLocalRead => r }
        .forall(r => keyedPartitioningsOf(Seq(r)).isEmpty),
        s"no local read reports a keyed layout:\n${plan.treeString}")
      // And nothing re-pairs a partial read: the plan holds no grouping node at all.
      assert(collectAllGroupPartitions(plan).isEmpty,
        s"nothing re-pairs a partial read:\n${plan.treeString}")
    }
  }

  test("SPARK-59671: an ungrouped sort branch leaves AQE's shuffle coalescing alone") {
    // The sort branch keeps the scan's splits as they stand: the catalog hands the partition keys
    // over sorted, so no node settles them and the layout stays ungrouped under the sort. An
    // ordering reads the keys without pairing anything, so that layout answers for itself.
    // Before this, the finished plan failed validation on it and AQE kept the aggregate
    // branch's shuffle read uncoalesced: the stage-wide symptom this PR is motivated by.
    val idCols = Array(Column.create("id", IntegerType), Column.create("data", StringType))
    createTable("sot", idCols, Array(identity("id")))
    // Key 1 across two splits, so the layout the sort reads is ungrouped.
    sql("INSERT INTO testcat.ns.sot VALUES (2, 'o2')")
    sql("INSERT INTO testcat.ns.sot VALUES (1, 'o1a')")
    sql("INSERT INTO testcat.ns.sot VALUES (1, 'o1b')")

    withTable("sos") {
      sql("CREATE TABLE sos (k INT) USING parquet")
      sql("INSERT INTO sos VALUES (1), (1), (2), (2), (3)")
      withSQLConf(
          SQLConf.V2_BUCKETING_SORTING_ENABLED.key -> "true",
          SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
          SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1") {
        val df = sql(
          """
            |(SELECT id FROM testcat.ns.sot ORDER BY id)
            |UNION ALL
            |(SELECT count(*) FROM sos GROUP BY k)
            |""".stripMargin)
        // The union coerces the branch outputs to bigint.
        val collected = df.collect().map(_.getLong(0)).toSeq
        // The ordered branch comes first and stays ordered, its key's splits apart.
        assert(collected.take(3) == Seq(1L, 1L, 2L),
          s"the ordered branch keeps its order:\n${df.queryExecution.executedPlan}")
        assert(collected.drop(3).sorted == Seq(1L, 2L, 2L), "one row per key group")

        val plan = df.queryExecution.executedPlan
        // The symptom: the aggregate's shuffle read coalesces even though the finished plan
        // holds an ungrouped layout.
        assert(collect(plan) { case r: AQEShuffleReadExec => r }.exists(_.hasCoalescedPartition),
          s"the aggregate's shuffle read coalesces:\n$plan")
        // The shape it coalesces on: the sort reads the scan's own ungrouped layout with no
        // grouping node in between, which is what the old validation refused the plan for.
        assert(collectScans(plan).exists(s => s.outputPartitioning match {
          case k: KeyedPartitioning => !k.isGrouped
          case _ => false
        }), s"test setup: the sort branch keeps an ungrouped layout:\n$plan")
        assert(collectAllGroupPartitions(plan).isEmpty,
          s"test setup: nothing settles the sort branch's keys:\n$plan")
      }
    }
  }

  test("SPARK-59671: an aggregate over a left outer join's spread side groups it") {
    // A left outer join reports its left side verbatim, and the producer's duplication gate
    // makes that side the spread one: its layout holds a key's rows across partitions and
    // carries the alignment stamp. The stamp vouches for the pair the join consumed and for
    // nothing else, so the aggregate above must not read the layout as clustered: it gets a
    // grouping node first, or key 1's two splits come out as two groups.
    val idCols = Array(Column.create("id", IntegerType), Column.create("data", StringType))
    createTable("lo1", idCols, Array(identity("id")))
    createTable("lo2", idCols, Array(identity("id")))
    // The left side holds three splits against two, so the heuristic replicates the right and
    // the left spreads, the only side a LeftOuter may duplicate.
    sql("INSERT INTO testcat.ns.lo1 VALUES (1, 'l1a')")
    sql("INSERT INTO testcat.ns.lo1 VALUES (1, 'l1b')")
    sql("INSERT INTO testcat.ns.lo1 VALUES (2, 'l2')")
    sql("INSERT INTO testcat.ns.lo2 VALUES (1, 'r1'), (2, 'r2')")

    withSQLConf(
        SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        "spark.sql.autoBroadcastJoinThreshold" -> "-1") {
      val df = sql(
        s"""
           |SELECT id, count(*) FROM (
           |  ${selectWithMergeJoinHint("l", "r")} l.id AS id
           |  FROM testcat.ns.lo1 l LEFT OUTER JOIN testcat.ns.lo2 r ON l.id = r.id
           |) GROUP BY id
           |""".stripMargin)
      checkAnswer(df, Seq(Row(1, 2L), Row(2, 1L)))

      // The shape: the join reports its spread side verbatim, stamp included, and a grouping
      // node settles it before the aggregate reads it.
      val plan = stripAQEPlan(df.queryExecution.executedPlan)
      val joins = collect(plan) { case j: ShuffledJoin => j }
      assert(joins.size == 1, s"test setup: one storage-partitioned join:\n$plan")
      assert(keyedPartitioningsOf(Seq(joins.head)).exists(k =>
        !k.isGrouped && k.ungroupingOrigin.contains(SPLIT_FOR_JOIN)),
        s"test setup: the join reports its spread side verbatim:\n$plan")
      assert(collectAllGroupPartitions(plan).exists(g =>
        g.child.collectFirst { case _: SortMergeJoinExec => () }.isDefined &&
          (g.outputPartitioning match {
            case k: KeyedPartitioning => k.isGrouped && k.ungroupingOrigin.isEmpty
            case _ => false
          })),
        s"the aggregate's side is grouped over the join:\n$plan")
    }
  }

  test("SPARK-62263: a foldable alias over a multi-key SPJ does not crowd out KeyedPartitioning") {
    val cols = (1 to 5).map(i => Column.create(s"b$i", IntegerType)).toArray
    val partitions = (1 to 5).map(i => identity(s"b$i")).toArray
    createTable("spj_5k", cols, partitions)
    sql("INSERT INTO testcat.ns.spj_5k VALUES (1, 1, 1, 1, 1), (2, 2, 2, 2, 2)")

    val l = spark.range(5).selectExpr((1 to 5).map(i => s"cast(id as int) as a$i"): _*)
    val t = spark.table("testcat.ns.spj_5k")
    val joined = l.join(t, (1 to 5).map(i => l(s"a$i") + 1 === t(s"b$i")).reduce(_ && _))
      .selectExpr("*", "1 as one")
      .observe("m", count(lit(1)))
    val expected = Seq(
      Row(0, 0, 0, 0, 0, 1, 1, 1, 1, 1, 1, 1),
      Row(1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 1, 1))

    Seq(false, true).foreach { aqeEnabled =>
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqeEnabled.toString,
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
          SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
        // Keep all columns (no narrowing `.select(...)`) so ColumnPruning keeps `1 as one`
        // alive. Partition by scan keys (`b1..b5`, which 3^5 combinations would drop) and
        // alias-spelled join keys (`a_i + one`, kept by `observe`).
        Seq(
          (1 to 5).map(i => col(s"b$i")),
          (1 to 5).map(i => col(s"a$i") + col("one"))).foreach { partCols =>
          val w = Window.partitionBy(partCols: _*).orderBy("a1")
          val df = joined.withColumn("rn", row_number().over(w))
          checkAnswer(df, expected)
          val plan = df.queryExecution.executedPlan
          val shuffles = collectAllShuffles(plan)
          assert(shuffles.size == 1, s"aqe=$aqeEnabled, cols=$partCols:\n$plan")
        }
      }
    }
  }

  test("SPARK-62737: a pairing that gives up two pairs is not searched") {
    // `l` is a one-side shuffle's marked `[a, a]` with declared key (2, 2). `r` reports
    // `[x, y, z]` with partition keys (2, 2, 2) and (3, 2, 2) from a broadcast join. The top join
    // names `a` against all three.
    //
    // The preferred pairing, `a -> x` and `a -> y`, projects `r` onto `[x, y]`, whose keys are
    // (2, 2) and (3, 2); (3, 2) is not within `l`'s declared keys. Giving up one pair gives
    // `[y, x]`, (2, 2) and (2, 3), or `[x, z]`, (2, 2) and (3, 2); both are refused too. Giving
    // up both pairs takes `[y, z]`, which is (2, 2) for both partitions, but that gives up two
    // pairs of the preferred one, and the pair step gives up at most one. So the top join
    // shuffles, and the query takes two: the one-side shuffle and the top join's.
    withTable("testcat.ns.k2", "testcat.ns.p2", "testcat.ns.s3", "testcat.ns.b3") {
      createTable("k2", Array(Column.create("u", LongType), Column.create("v", LongType)),
        Array(identity("u"), identity("v")))
      sql("INSERT INTO testcat.ns.k2 VALUES (2, 2)")
      createTable("p2", Array(Column.create("a", LongType)), Array.empty)
      sql("INSERT INTO testcat.ns.p2 VALUES (1), (2)")
      createTable("s3", Array(Column.create("c0", LongType), Column.create("c1", LongType),
        Column.create("c2", LongType)), Array(identity("c0"), identity("c1"), identity("c2")))
      sql("INSERT INTO testcat.ns.s3 VALUES (2, 2, 2), (3, 2, 2)")
      createTable("b3", Array(Column.create("x", LongType), Column.create("y", LongType),
        Column.create("z", LongType)), Array.empty)
      sql("INSERT INTO testcat.ns.b3 VALUES (2, 2, 2), (3, 2, 2)")
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false") {
        val df = sql(
          """SELECT l.a, r.x, r.y, r.z FROM
            |  (SELECT p.a FROM testcat.ns.k2 k RIGHT JOIN testcat.ns.p2 p
            |   ON k.u = p.a AND k.v = p.a) l
            |JOIN
            |  (SELECT /*+ BROADCAST(b) */ b.x, b.y, b.z FROM testcat.ns.s3 s
            |   JOIN testcat.ns.b3 b ON s.c0 = b.x AND s.c1 = b.y AND s.c2 = b.z) r
            |ON l.a = r.x AND l.a = r.y AND l.a = r.z""".stripMargin)
        checkAnswer(df, Seq(Row(2L, 2L, 2L, 2L)))
        val plan = df.queryExecution.executedPlan
        assert(collectAllShuffles(plan).size === 2,
          s"the top join is not paired and shuffles:\n$plan")
        assert(satisfiesRequirements(plan))
      }
    }
  }

  Seq(
    ("SMJ", "MERGE(l, r)", false, classOf[SortMergeJoinExec]),
    ("SHJ", "SHUFFLE_HASH(r)", false, classOf[ShuffledHashJoinExec]),
    ("AQE", "MERGE(l, r)", true, classOf[SortMergeJoinExec]))
    .foreach { case (name, hint, adaptive, joinClass) =>
      test(s"FULL OUTER keyed partitioning: USING aggregate with $name") {
        withSQLConf(fullOuterKeyedConfs(adaptive): _*) {
          val cols = Array(Column.create("id", IntegerType))
          createTable("fo1", cols, Array(identity("id")))
          createTable("fo2", cols, Array(identity("id")))
          sql("INSERT INTO testcat.ns.fo1 VALUES (NULL), (1), (2), (2)")
          sql("INSERT INTO testcat.ns.fo2 VALUES (NULL), (2), (3)")
          val df = sql(
            s"""SELECT /*+ $hint */ id, count(*)
               |FROM testcat.ns.fo1 l FULL OUTER JOIN testcat.ns.fo2 r USING (id)
               |GROUP BY id""".stripMargin)
          checkAnswer(df, Seq(Row(null, 2L), Row(1, 1L), Row(2, 2L), Row(3, 1L)))
          val plan = df.queryExecution.executedPlan
          val joins = collect(plan) { case j: ShuffledJoin => j }
          assert(joins.size == 1 && joinClass.isInstance(joins.head), plan)
          assert(allExchanges(plan).isEmpty, plan)
          val ps = keyedPartitioningsOf(joins)
          assert(ps.nonEmpty && ps.forall(_.numPartitions > 1), plan)
          assert(satisfiesRequirements(plan), plan)
        }
      }
    }

  Seq(
    ("bucket", bucket(4, "k"), LongType, (0 to 5).map(_.toString)),
    ("days", days("k"), TimestampType, Seq(
      "TIMESTAMP '2020-01-01 01:00:00'", "TIMESTAMP '2020-01-01 02:00:00'",
      "TIMESTAMP '2020-01-02 00:00:00'", "TIMESTAMP '2020-01-03 00:00:00'",
      "TIMESTAMP '2020-01-04 00:00:00'", "TIMESTAMP '2020-01-05 00:00:00'")))
    .foreach { case (name, partition, keyType, keys) =>
      test(s"FULL OUTER keyed partitioning: $name transform and merged-key consumers") {
        withSQLConf(fullOuterKeyedConfs(): _*) {
          val cols = Array(Column.create("k", keyType))
          Seq("fo1", "fo2", "fo3").foreach(createTable(_, cols, Array(partition)))
          sql(s"INSERT INTO testcat.ns.fo1 VALUES " +
            s"(${keys(0)}), (${keys(1)}), (${keys(2)}), (${keys(2)})")
          sql(s"INSERT INTO testcat.ns.fo2 VALUES " +
            s"(${keys(2)}), (${keys(3)}), (${keys(4)})")
          sql(s"INSERT INTO testcat.ns.fo3 VALUES (${keys(1)}), (${keys(3)}), (${keys(5)})")
          val join = "FROM testcat.ns.fo1 l FULL OUTER JOIN testcat.ns.fo2 r ON l.k = r.k"
          Seq("coalesce(l.k, r.k)", "coalesce(r.k, l.k)").foreach { merged =>
            val joined = s"SELECT $merged AS k $join"
            checkFullOuterKeyedQuery(s"SELECT k, count(*) FROM ($joined) GROUP BY k")
          }
          val joined = s"SELECT coalesce(l.k, r.k) AS k $join"
          checkFullOuterKeyedQuery(
            s"SELECT k, count(*) OVER (PARTITION BY k) FROM ($joined)")
          checkFullOuterKeyedQuery(s"SELECT k, count(*) FROM ($joined) j " +
            "FULL OUTER JOIN testcat.ns.fo3 USING (k) GROUP BY k")
        }
      }
    }

  test("FULL OUTER keyed partitioning serves a join directly on the merged key") {
    // Remove the override when SPARK-62614 counts the expression itself as a cluster key.
    // https://github.com/apache/spark/pull/61174
    withSQLConf(fullOuterKeyedConfs() :+
        (SQLConf.V2_BUCKETING_REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false"): _*) {
      val cols = Array(Column.create("id", IntegerType))
      Seq("fo1", "fo2", "fo3").foreach(createTable(_, cols, Array(identity("id"))))
      sql("INSERT INTO testcat.ns.fo1 VALUES (1), (2)")
      sql("INSERT INTO testcat.ns.fo2 VALUES (2), (3)")
      sql("INSERT INTO testcat.ns.fo3 VALUES (1), (2), (3), (4)")
      val df = sql(
        """SELECT l.id, r.id, t.id
          |FROM testcat.ns.fo1 l FULL OUTER JOIN testcat.ns.fo2 r ON l.id = r.id
          |JOIN testcat.ns.fo3 t ON coalesce(l.id, r.id) = t.id""".stripMargin)
      checkAnswer(df, Seq(Row(1, null, 1), Row(2, 2, 2), Row(null, 3, 3)))
      val plan = df.queryExecution.executedPlan
      assert(allExchanges(plan).isEmpty, plan)
      assert(satisfiesRequirements(plan), plan)
    }
  }

  test("FULL OUTER keyed partitioning retains unknown keys and shuffles a subset aggregate") {
    withSQLConf(fullOuterKeyedConfs() ++ Seq(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true"): _*) {
      val cols = Array(Column.create("id", IntegerType), Column.create("g", IntegerType))
      createTable("fo1", cols, Array(identity("id"), identity("g")))
      sql("INSERT INTO testcat.ns.fo1 VALUES (1, 1), (2, 1)")
      withTable("fo_unknown") {
        sql("CREATE TABLE fo_unknown (id INT, g INT) USING parquet")
        sql("INSERT INTO fo_unknown VALUES (2, 1), (3, 1), (4, 1), (5, 1), (3, 2)")
        val joined = "testcat.ns.fo1 FULL OUTER JOIN fo_unknown USING (id, g)"
        val fullKeys = sql(s"SELECT id, g, count(*) FROM $joined GROUP BY id, g")
        checkAnswer(fullKeys, Seq(
          Row(1, 1, 1L), Row(2, 1, 1L), Row(3, 1, 1L),
          Row(4, 1, 1L), Row(5, 1, 1L), Row(3, 2, 1L)))
        val fullPlan = fullKeys.queryExecution.executedPlan
        assert(allExchanges(fullPlan).size == 1, fullPlan)
        val ps = keyedPartitioningsOf(collect(fullPlan) { case j: ShuffledJoin => j })
        assert(ps.nonEmpty && ps.forall(_.unknownKeysOrigin.contains(HASH_ROUTING)), fullPlan)
        assert(satisfiesRequirements(fullPlan), fullPlan)

        val subset = sql(s"SELECT g, count(*) FROM $joined GROUP BY g")
        checkAnswer(subset, Seq(Row(1, 5L), Row(2, 1L)))
        val subsetPlan = subset.queryExecution.executedPlan
        assert(allExchanges(subsetPlan).size == 2, subsetPlan)
        assert(satisfiesRequirements(subsetPlan), subsetPlan)
      }
    }
  }

  // The next two tests depend on SPARK-63130. Join equality ignores struct field names,
  // but checkpoint analysis requires compatible field names in Coalesce.
  // https://github.com/apache/spark/pull/61685
  test("FULL OUTER keyed partitioning allows checkpointing with different struct field names") {
    withSQLConf(fullOuterKeyedConfs(): _*) {
      createTable("fo1", Array(Column.create("id", structA)), Array(identity("id")))
      createTable("fo2", Array(Column.create("id", structB)), Array(identity("id")))
      sql("INSERT INTO testcat.ns.fo1 VALUES (named_struct('a', 1)), (named_struct('a', 2))")
      sql("INSERT INTO testcat.ns.fo2 VALUES (named_struct('b', 2)), (named_struct('b', 3))")
      Seq("SHUFFLE_HASH(r)" -> classOf[ShuffledHashJoinExec],
        "MERGE(l, r)" -> classOf[SortMergeJoinExec]).foreach { case (hint, joinClass) =>
        val joined = sql(
          s"""SELECT /*+ $hint */ l.id AS lk, r.id AS rk
             |FROM testcat.ns.fo1 l FULL OUTER JOIN testcat.ns.fo2 r ON l.id = r.id""".stripMargin)
        val plan = joined.queryExecution.executedPlan
        assert(allExchanges(plan).isEmpty, plan)
        val joins = collect(plan) { case j: ShuffledJoin => j }
        assert(joins.size == 1 && joinClass.isInstance(joins.head), plan)
        checkAnswer(joined.localCheckpoint(), Seq(
          Row(Row(1), null), Row(Row(2), Row(2)), Row(null, Row(3))))
        assert(joins.head.outputPartitioning == physical.UnknownPartitioning(3), plan)
        assert(joins.head.outputOrdering.isEmpty, plan)
      }
    }
  }

  test("FULL OUTER keyed partitioning survives broadcast expansion before checkpointing") {
    withSQLConf(fullOuterKeyedConfs() :+
        (SQLConf.BROADCAST_HASH_JOIN_OUTPUT_PARTITIONING_EXPAND_LIMIT.key -> "8"): _*) {
      Seq("fo1", "fo2").foreach { table =>
        createTable(table, Array(Column.create("id", structA)), Array(identity("id")))
        sql(s"INSERT INTO testcat.ns.$table VALUES (named_struct('a', 1)), (named_struct('a', 2))")
      }
      createTable("dim", Array(Column.create("id", structB)), Array.empty)
      sql("INSERT INTO testcat.ns.dim VALUES (named_struct('b', 1)), (named_struct('b', 2))")
      withTempView("joined") {
        // Keep the full outer join intact when the inner join filters out NULL left keys.
        sql("SELECT l.id AS lk, r.id AS rk FROM testcat.ns.fo1 l " +
          "FULL OUTER JOIN testcat.ns.fo2 r ON l.id = r.id").cache().createTempView("joined")
        val df = sql("SELECT /*+ BROADCAST(d) */ d.id, j.rk FROM joined j " +
          "JOIN testcat.ns.dim d ON j.lk = d.id")
        val plan = df.queryExecution.executedPlan
        val joins = collect(plan) { case j: BroadcastHashJoinExec => j }
        assert(joins.size == 1 && keyedPartitioningsOf(joins).nonEmpty, plan)
        // Substituting d.id for lk in coalesce(lk, rk) would mix struct<b> and struct<a>.
        checkAnswer(df.localCheckpoint(), Seq(Row(Row(1), Row(1)), Row(Row(2), Row(2))))
        assert(plan.outputPartitioning == physical.UnknownPartitioning(2), plan)
      }
    }
  }

  test("FULL OUTER keyed partitioning survives checkpointing non-nullable inputs") {
    withSQLConf(fullOuterKeyedConfs(): _*) {
      val cols = Array(Column.create("id", IntegerType, false))
      createTable("fo1", cols, Array(identity("id")))
      createTable("fo2", cols, Array(identity("id")))
      sql("INSERT INTO testcat.ns.fo1 VALUES (1), (2)")
      sql("INSERT INTO testcat.ns.fo2 VALUES (2), (3), (4)")
      val joined = sql("SELECT l.id AS lk, r.id AS rk FROM testcat.ns.fo1 l " +
        "FULL OUTER JOIN testcat.ns.fo2 r ON l.id = r.id")
      val join = collect(joined.queryExecution.executedPlan) { case j: ShuffledJoin => j }.head
      assert((join.left.output ++ join.right.output).forall(!_.nullable), join)
      assert(allExchanges(joined.queryExecution.executedPlan).isEmpty)
      val checkpointed = joined.localCheckpoint()
      val ps = keyedPartitioningsOf(collect(checkpointed.queryExecution.executedPlan) {
        case r: RDDScanExec => r
      })
      // LogicalRDD.fromDataset retains only the first partitioning alternative.
      assert(ps.size == 1 && ps.head.numPartitions == 4, checkpointed.queryExecution)

      // The recorded claim must not simplify coalesce(lk, rk) to the formerly non-nullable lk.
      val byLeft = checkpointed.groupBy("lk").count()
      checkAnswer(byLeft, Seq(Row(1, 1L), Row(2, 1L), Row(null, 2L)))
      assert(allExchanges(byLeft.queryExecution.executedPlan).size == 1)
      val byMerged = checkpointed.groupBy(coalesce(col("lk"), col("rk"))).count()
      checkAnswer(byMerged, Seq(Row(1, 1L), Row(2, 1L), Row(3, 1L), Row(4, 1L)))
      assert(allExchanges(byMerged.queryExecution.executedPlan).isEmpty)
      assert(satisfiesRequirements(byMerged.queryExecution.executedPlan))
    }
  }

  private def fullOuterKeyedConfs(adaptive: Boolean = false): Seq[(String, String)] = Seq(
    SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
    SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
    SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
    SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
    SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_DISTRIBUTION.key -> "false",
    SQLConf.V2_BUCKETING_ENABLED.key -> "true",
    SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
    SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
    SQLConf.SHUFFLE_PARTITIONS.key -> "5")

  private def checkFullOuterKeyedQuery(query: String): Unit = {
    // Disable storage partitioning for the reference answer so it cannot reuse the same claim.
    val expected = withSQLConf(SQLConf.V2_BUCKETING_ENABLED.key -> "false") {
      sql(query).collect().toSeq
    }
    val df = sql(query)
    checkAnswer(df, expected)
    val plan = df.queryExecution.executedPlan
    val joins = collect(plan) { case j: ShuffledJoin if j.joinType == FullOuter => j }
    assert(joins.nonEmpty, plan)
    assert(joins.forall(j => keyedPartitioningsOf(Seq(j)).nonEmpty), plan)
    assert(joins.forall(_.outputPartitioning.numPartitions > 1), plan)
    assert(allExchanges(plan).isEmpty, plan)
    assert(satisfiesRequirements(plan), plan)
  }

}

/**
 * Runs the runtime filtering tests against a catalog whose scans take runtime filters as connector
 * predicates, via [[org.apache.spark.sql.connector.read.SupportsRuntimeFiltering]].
 */
@DataSourceV2Test
class KeyGroupedPartitioningRuntimeFilterSuite
  extends KeyGroupedPartitioningSuiteBase with KeyGroupedPartitioningRuntimeFilterTests {

  after {
    catalog.clearTables()
  }

  gridTest("SPARK-62532: standalone DPP on bounded keys in a V1 runtime-filter scan")(
      Seq((VarcharType(2, "UTF8_BINARY_RTRIM"), false), (CharType(3), false),
        (CharType(3), true))) { case (keyType, readPadding) =>
    val binary = keyType.isUTF8BinaryCollation
    val key = Column.create("k", keyType)
    createTable("fact", Array(key, Column.create("id", IntegerType)), Array(identity("k")))
    createTable("dim", Array(key, Column.create("fallback", keyType),
      Column.create("flag", IntegerType)), Array.empty)
    withSQLConf(
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
        SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
      sql("INSERT INTO testcat.ns.fact VALUES ('it', 1), ('hr', 2)")
      if (binary) {
        sql("INSERT INTO testcat.ns.fact VALUES ('it ', 3)")
      }
      val storedKey = if (binary) "it" else "it "
      sql(s"INSERT INTO testcat.ns.dim VALUES (NULL, '$storedKey', 1), ('hr', NULL, 0)")
    }

    Seq(false, true).foreach { dpp =>
      withSQLConf(
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
          SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true",
          SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
          SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> "true",
          SQLConf.READ_SIDE_CHAR_PADDING.key -> readPadding.toString,
          SQLConf.LEGACY_NO_CHAR_PADDING_IN_PREDICATE.key -> "true",
          SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> dpp.toString,
          SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "false",
          SQLConf.DYNAMIC_PARTITION_PRUNING_FALLBACK_FILTER_RATIO.key -> "10",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
        // COALESCE avoids replacing two bare collated attributes with binary CollationKeys.
        val df = sql(
          """SELECT f.id FROM testcat.ns.fact f JOIN testcat.ns.dim d
            |ON f.k = coalesce(d.k, d.fallback) WHERE d.flag = 1""".stripMargin)
        val expected = if (readPadding) Seq(Row(1), Row(3)) else Seq(Row(1))
        QueryTest.checkAnswer(df, expected, checkToRDD = false)
        val plan = df.queryExecution.executedPlan
        val Seq(fact) = collectScans(plan).filter(_.table.name().endsWith("fact"))
        val filters = fact.runtimeFilters.collect {
          case DynamicPruningExpression(in: InSubqueryExec) => in
        }
        assert(filters.size == (if (dpp) 1 else 0), plan)
        filters.foreach { in =>
          assert(in.plan.isInstanceOf[SubqueryExec], plan)
          // With read padding, both stored CHAR keys match the normalized build value; the
          // padded probe expression is not a bare column that can be pushed as a V1 IN.
          assert(in.child.isInstanceOf[AttributeReference] == !readPadding, plan)
          if (!readPadding) assert(in.child.dataType == keyType, plan)
          val buildValue = if (binary && !readPadding) "it" else "it "
          assert(in.values().exists(_.map(_.toString).toSeq == Seq(buildValue)), plan)
        }
        val pruned = if (dpp && binary && !readPadding) 2 else 0
        assert(fact.filteredPartitions.count(_.isEmpty) == pruned, plan)
      }
    }
  }
}

/**
 * Runs the runtime filtering tests against a catalog whose scans take runtime filters as connector
 * predicates, via [[org.apache.spark.sql.connector.read.SupportsRuntimeV2Filtering]]. Over a
 * single identity partition column they filter themselves in place on `=` and `IN`, so one node's
 * runtime filter prunes a scan it shares with another node (SPARK-60752).
 */
@DataSourceV2Test
class KeyGroupedPartitioningV2FilterRuntimeFilterSuite
  extends KeyGroupedPartitioningSuiteBase with KeyGroupedPartitioningRuntimeFilterTests {

  override protected def catalogClassName: String =
    classOf[InMemoryWithV2FilterCatalog].getName

  after {
    catalog.clearTables()
  }
}

/**
 * Runs the runtime filtering tests against a catalog whose scans take runtime filters as Catalyst
 * expressions, via
 * [[org.apache.spark.sql.internal.connector.SupportsRuntimeCatalystFiltering]].
 */
@DataSourceV2Test
class KeyGroupedPartitioningCatalystRuntimeFilterSuite
  extends KeyGroupedPartitioningSuiteBase with KeyGroupedPartitioningRuntimeFilterTests {

  override protected def catalogClassName: String =
    classOf[InMemoryCatalystRuntimeFilterCatalog].getName

  after {
    catalog.clearTables()
    catalog.clearFunctions()
  }

  test("SPARK-60702: a storage-partitioned join gets the bloom filter that its dropped dpp " +
    "filter used to keep out") {
    // The scan offers the source column of `bucket(4, id)` for runtime filtering, so
    // `PartitionPruning` adds a DPP filter on `f.id`. Nothing can broadcast its build plan, so
    // physical planning plans it as `true`. The key gets a bloom filter instead, and the join
    // still shuffles neither side.
    catalog.createFunction(Identifier.of(Array.empty, UnboundBucketFunction.name()),
      UnboundBucketFunction)
    createTable("fact", Array(Column.create("id", LongType), Column.create("v", IntegerType)),
      Array(bucket(4, "id")))
    sql("INSERT INTO testcat.ns.fact VALUES " +
      (0 until 16).map(i => s"($i, ${i * 10})").mkString(", "))
    createTable("dim", Array(Column.create("id", LongType), Column.create("flag", IntegerType)),
      Array(bucket(4, "id")))
    sql("INSERT INTO testcat.ns.dim VALUES (1, 1), (2, 0), (3, 1), (5, 1), (6, 0), (9, 1)")
    Seq(true, false).foreach { adaptive =>
      withSQLConf(
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.RUNTIME_BLOOM_FILTER_APPLICATION_SIDE_SCAN_SIZE_THRESHOLD.key -> "0",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString) {
        val df = sql("SELECT f.id, f.v FROM testcat.ns.fact f JOIN testcat.ns.dim d " +
          "ON f.id = d.id WHERE d.flag = 1")
        checkAnswer(df, Seq(Row(1, 10), Row(3, 30), Row(5, 50), Row(9, 90)))
        val plan = df.queryExecution.executedPlan
        val runtimeFilters = collectScans(plan)
          .filter(_.table.name().endsWith("fact"))
          .flatMap(_.runtimeFilters)
        assert(runtimeFilters.exists(_.exists(_.isInstanceOf[BloomFilterMightContain])), plan)
        assert(runtimeFilters.contains(DynamicPruningExpression(Literal.TrueLiteral)), plan)
        assert(collect(plan) { case s: ShuffleExchangeLike => s }.isEmpty, plan)
      }
    }
  }
}

/**
 * An in-memory catalog whose scans report the partitioning and ordering set on the catalog instead
 * of the table's own, so a test can report keys on columns the table does not have.
 */
class CustomReportingCatalog extends InMemoryTableCatalog {
  var reportedKeys: Seq[Expression] = Seq.empty
  var reportedOrdering: Seq[SortOrder] = Seq.empty

  // scalastyle:off argcount
  override protected def newInMemoryTable(
      name: String,
      columns: Array[Column],
      partitioning: Array[Transform],
      properties: java.util.Map[String, String],
      constraints: Array[Constraint],
      distribution: Distribution,
      ordering: Array[SortOrder],
      requiredNumPartitions: Option[Int],
      advisoryPartitionSize: Option[Long],
      distributionStrictlyRequired: Boolean,
      numRowsPerSplit: Int,
      id: String,
      schemaAlignmentConfig: SchemaAlignmentConfig): InMemoryBaseTable = {
    // scalastyle:on argcount
    new InMemoryTable(name, columns, partitioning, properties, constraints, distribution,
        ordering, requiredNumPartitions, advisoryPartitionSize, distributionStrictlyRequired,
        numRowsPerSplit, id, schemaAlignmentConfig) {
      override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
        new InMemoryScanBuilder(schema(), options) {
          override def build(): Scan =
            CustomReportingScan(super.build(), reportedKeys, reportedOrdering)
        }
    }
  }
}

case class CustomReportingScan(
    inner: Scan,
    keys: Seq[Expression],
    ordering: Seq[SortOrder]) extends SupportsReportPartitioning with SupportsReportOrdering {
  override def readSchema(): StructType = inner.readSchema()
  override def toBatch: Batch = inner.toBatch
  override def description(): String = inner.description()
  override def outputPartitioning(): Partitioning = new KeyGroupedPartitioning(
    keys.toArray,
    inner.asInstanceOf[SupportsReportPartitioning].outputPartitioning().numPartitions())
  override def outputOrdering(): Array[SortOrder] = ordering.toArray
}

/**
 * An in-memory catalog whose scans declare `UNSUPPORTED` as their columnar support mode, so
 * `supportsColumnar` answers without planning the scan's partitions.
 */
class UnsupportedColumnarModeCatalog extends InMemoryTableCatalog {
  // scalastyle:off argcount
  override protected def newInMemoryTable(
      name: String,
      columns: Array[Column],
      partitioning: Array[Transform],
      properties: java.util.Map[String, String],
      constraints: Array[Constraint],
      distribution: Distribution,
      ordering: Array[SortOrder],
      requiredNumPartitions: Option[Int],
      advisoryPartitionSize: Option[Long],
      distributionStrictlyRequired: Boolean,
      numRowsPerSplit: Int,
      id: String,
      schemaAlignmentConfig: SchemaAlignmentConfig): InMemoryBaseTable = {
    // scalastyle:on argcount
    new InMemoryTable(name, columns, partitioning, properties, constraints, distribution,
        ordering, requiredNumPartitions, advisoryPartitionSize, distributionStrictlyRequired,
        numRowsPerSplit, id, schemaAlignmentConfig) {
      override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
        new InMemoryScanBuilder(schema(), options) {
          override protected def createScan(
              partitions: Seq[InputPartition],
              readSchema: StructType,
              tableSchema: StructType,
              options: CaseInsensitiveStringMap): BatchScanBaseClass =
            new InMemoryBatchScan(partitions, readSchema, tableSchema, options) {
              override def columnarSupportMode(): Scan.ColumnarSupportMode =
                Scan.ColumnarSupportMode.UNSUPPORTED
            }
        }
    }
  }
}

/**
 * A connector-defined transform whose `children()` differs from its `arguments()`, which the
 * default `Transform.children()` returns.
 */
case class ChildrenOverridingTransform(
    name: String,
    args: Seq[Expression],
    childExprs: Seq[Expression]) extends Transform {
  override def arguments(): Array[Expression] = args.toArray
  override def children(): Array[Expression] = childExprs.toArray
}

/**
 * A connector-defined sort order whose `children()` differs from `{expression()}`, which the
 * default `SortOrder.children()` returns.
 */
case class ChildrenOverridingSortOrder(
    expression: Expression,
    childExprs: Seq[Expression]) extends SortOrder {
  override def direction(): SortDirection = SortDirection.ASCENDING
  override def nullOrdering(): NullOrdering = NullOrdering.NULLS_FIRST
  override def children(): Array[Expression] = childExprs.toArray
}
