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

package org.apache.spark.sql.execution.adaptive

import java.io.File
import java.net.URI
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

import scala.concurrent.Future
import scala.concurrent.duration._

import org.apache.logging.log4j.Level
import org.scalatest.PrivateMethodTester

import org.apache.spark.{MapOutputStatistics, SparkException}
import org.apache.spark.rdd.RDD
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerJobStart}
import org.apache.spark.shuffle.sort.SortShuffleManager
import org.apache.spark.sql.{DataFrame, Dataset, Row, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Ascending, Attribute, AttributeReference, BindReferences, EqualTo, Expression, IsNull, LessThan, Literal, Or, SortOrder}
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight, EliminateLimits, PropagateEmptyRelation}
import org.apache.spark.sql.catalyst.plans.{ExistenceJoin, FullOuter, Inner, LeftAnti, LeftOuter,
  LeftSemi, LeftSingle}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, EmptyRelation, GlobalLimit, Join, JoinHint, LeafNode, LocalRelation, LogicalPlan, Statistics, Union}
import org.apache.spark.sql.catalyst.plans.physical.{CoalescedNullAwareHashPartitioning, SinglePartition}
import org.apache.spark.sql.classic.Strategy
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.aggregate.BaseAggregateExec
import org.apache.spark.sql.execution.columnar.{InMemoryTableScanExec, InMemoryTableScanLike}
import org.apache.spark.sql.execution.command.DataWritingCommandExec
import org.apache.spark.sql.execution.datasources.noop.NoopDataSource
import org.apache.spark.sql.execution.datasources.v2.V2TableWriteExec
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeExec, ENSURE_REQUIREMENTS, EnsureRequirements, Exchange, ORDERED_LIMIT, REPARTITION_BY_COL, REPARTITION_BY_NUM, ReusedExchangeExec, ShuffleExchangeExec, ShuffleExchangeLike, ShuffleOrigin, ValidateRequirements}
import org.apache.spark.sql.execution.joins.{BaseJoinExec, BroadcastHashJoinExec, BroadcastNestedLoopJoinExec, BroadcastRangeJoinExec, HashedRelationBroadcastMode, IntervalIndexKind, PointIndexKind, RangeRelationBroadcastMode, ShuffledHashJoinExec, ShuffledJoin, SortMergeJoinExec}
import org.apache.spark.sql.execution.metric.SQLShuffleReadMetricsReporter
import org.apache.spark.sql.execution.streaming.runtime.{MemoryStream, StreamingQueryWrapper}
import org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider
import org.apache.spark.sql.execution.ui.{SparkListenerSQLAdaptiveExecutionUpdate, SparkListenerSQLAdaptiveSQLMetricUpdates, SparkListenerSQLExecutionStart}
import org.apache.spark.sql.execution.window.WindowExec
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.{ADAPTIVE_CONVERT_SORT_MERGE_JOIN_TO_SHUFFLED_HASH_JOIN_LOOK_THROUGH_OPERATORS_ENABLED => LOOK_THROUGH_OPERATORS}
import org.apache.spark.sql.internal.SQLConf.PartitionOverwriteMode
import org.apache.spark.sql.streaming.{OutputMode, StatefulProcessor, TimeMode, TimerValues, TTLConfig, ValueState}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.test.SQLTestData.TestData
import org.apache.spark.sql.types.{IntegerType, StructType}
import org.apache.spark.sql.util.QueryExecutionListener
import org.apache.spark.tags.SlowSQLTest
import org.apache.spark.util.{SparkFatalException, ThreadUtils, Utils}
import org.apache.spark.util.ArrayImplicits._

/**
 * A leaf whose cost estimate under-counts its structural row bound. Used by SPARK-57956 to verify
 * that an unmaterialized query stage exposes the structural `maxRows` instead of an estimate.
 */
private case class UnderCountLeaf(output: Seq[Attribute]) extends LeafNode {
  override def maxRows: Option[Long] = Some(2L)
  override def computeStats(): Statistics =
    Statistics(sizeInBytes = BigInt(1), rowCount = Some(BigInt(0)))
}

@SlowSQLTest
class AdaptiveQueryExecSuite
  extends SharedSparkSession
  with AdaptiveSparkPlanHelper
  with PrivateMethodTester {

  import testImplicits._

  setupTestData()

  // Short alias for the long config key, to keep the SMJ-to-SHJ conversion tests within the line
  // length limit.
  private val lookThroughOperatorsKey = LOOK_THROUGH_OPERATORS.key

  override protected def sparkConf =
    super.sparkConf.set(SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key, "0")

  private def runAdaptiveAndVerifyResult(query: String,
      skipCheckAnswer: Boolean = false): (SparkPlan, SparkPlan) = {
    var finalPlanCnt = 0
    var hasMetricsEvent = false
    val listener = new SparkListener {
      override def onOtherEvent(event: SparkListenerEvent): Unit = {
        event match {
          case SparkListenerSQLAdaptiveExecutionUpdate(_, _, sparkPlanInfo) =>
            if (sparkPlanInfo.simpleString.startsWith(
              "AdaptiveSparkPlan isFinalPlan=true")) {
              finalPlanCnt += 1
            }
          case _: SparkListenerSQLAdaptiveSQLMetricUpdates =>
            hasMetricsEvent = true
          case _ => // ignore other events
        }
      }
    }
    spark.sparkContext.addSparkListener(listener)

    val dfAdaptive = sql(query)
    val planBefore = dfAdaptive.queryExecution.executedPlan
    assert(planBefore.toString.startsWith("AdaptiveSparkPlan isFinalPlan=false"))
    val result = dfAdaptive.collect()
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      if (!skipCheckAnswer) {
        val df = sql(query)
        checkAnswer(df, result.toImmutableArraySeq)
      }
    }
    val planAfter = dfAdaptive.queryExecution.executedPlan
    assert(planAfter.toString.startsWith("AdaptiveSparkPlan isFinalPlan=true"))
    val adaptivePlan = stripAQEPlan(planAfter)

    spark.sparkContext.listenerBus.waitUntilEmpty()
    assert(finalPlanCnt == 1)
    spark.sparkContext.removeSparkListener(listener)

    val expectedMetrics = findInMemoryTable(planAfter).nonEmpty ||
      subqueriesAll(planAfter).nonEmpty
    assert(hasMetricsEvent == expectedMetrics)

    val exchanges = adaptivePlan.collect {
      case e: Exchange => e
    }
    assert(exchanges.isEmpty, "The final plan should not contain any Exchange node.")
    (dfAdaptive.queryExecution.sparkPlan, adaptivePlan)
  }

  private def findTopLevelBroadcastHashJoin(plan: SparkPlan): Seq[BroadcastHashJoinExec] = {
    collect(plan) {
      case j: BroadcastHashJoinExec => j
    }
  }

  def findTopLevelBroadcastNestedLoopJoin(plan: SparkPlan): Seq[BaseJoinExec] = {
    collect(plan) {
      case j: BroadcastNestedLoopJoinExec => j
    }
  }

  private def findTopLevelSortMergeJoin(plan: SparkPlan): Seq[SortMergeJoinExec] = {
    collect(plan) {
      case j: SortMergeJoinExec => j
    }
  }

  private def findTopLevelShuffledHashJoin(plan: SparkPlan): Seq[ShuffledHashJoinExec] = {
    collect(plan) {
      case j: ShuffledHashJoinExec => j
    }
  }

  private def findTopLevelBaseJoin(plan: SparkPlan): Seq[BaseJoinExec] = {
    collect(plan) {
      case j: BaseJoinExec => j
    }
  }

  private def findTopLevelSort(plan: SparkPlan): Seq[SortExec] = {
    collect(plan) {
      case s: SortExec => s
    }
  }

  private def findTopLevelAggregate(plan: SparkPlan): Seq[BaseAggregateExec] = {
    collect(plan) {
      case agg: BaseAggregateExec => agg
    }
  }

  private def findTopLevelLimit(plan: SparkPlan): Seq[CollectLimitExec] = {
    collect(plan) {
      case l: CollectLimitExec => l
    }
  }

  private def findTopLevelUnion(plan: SparkPlan): Seq[UnionExec] = {
    collect(plan) {
      case l: UnionExec => l
    }
  }

  private def findReusedExchange(plan: SparkPlan): Seq[ReusedExchangeExec] = {
    collectWithSubqueries(plan) {
      case ShuffleQueryStageExec(_, e: ReusedExchangeExec, _) => e
      case BroadcastQueryStageExec(_, e: ReusedExchangeExec, _) => e
    }
  }

  private def findReusedSubquery(plan: SparkPlan): Seq[ReusedSubqueryExec] = {
    collectWithSubqueries(plan) {
      case e: ReusedSubqueryExec => e
    }
  }

  private def findInMemoryTable(plan: SparkPlan): Seq[InMemoryTableScanExec] = {
    collect(plan) {
      case c: InMemoryTableScanExec
          if c.relation.cachedPlan.isInstanceOf[AdaptiveSparkPlanExec] => c
    }
  }

  private def checkNumLocalShuffleReads(
      plan: SparkPlan, numShufflesWithoutLocalRead: Int = 0): Unit = {
    val numShuffles = collect(plan) {
      case s: ShuffleQueryStageExec => s
    }.length

    val numLocalReads = collect(plan) {
      case read: AQEShuffleReadExec if read.isLocalRead => read
    }
    numLocalReads.foreach { r =>
      val rdd = r.execute()
      val parts = rdd.partitions
      assert(parts.forall(rdd.preferredLocations(_).nonEmpty))
    }
    assert(numShuffles === (numLocalReads.length + numShufflesWithoutLocalRead))
  }

  private def checkInitialPartitionNum(df: Dataset[_], numPartition: Int): Unit = {
    // repartition obeys initialPartitionNum when adaptiveExecutionEnabled
    val plan = df.queryExecution.executedPlan
    assert(plan.isInstanceOf[AdaptiveSparkPlanExec])
    val shuffle = plan.asInstanceOf[AdaptiveSparkPlanExec].executedPlan.collect {
      case s: ShuffleExchangeExec => s
    }
    assert(shuffle.size == 1)
    assert(shuffle(0).outputPartitioning.numPartitions == numPartition)
  }

  test("Change merge join to broadcast join") {
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80") {
      val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
        "SELECT * FROM testData join testData2 ON key = a where value = '1'")
      val smj = findTopLevelSortMergeJoin(plan)
      assert(smj.size == 1)
      val bhj = findTopLevelBroadcastHashJoin(adaptivePlan)
      assert(bhj.size == 1)
      checkNumLocalShuffleReads(adaptivePlan)
    }
  }

  test("Change broadcast join to merge join") {
    withTable("t1", "t2") {
      withSQLConf(
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "10000",
          SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
        sql("CREATE TABLE t1 USING PARQUET AS SELECT 1 c1")
        sql("CREATE TABLE t2 USING PARQUET AS SELECT 1 c1")
        val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
          """
            |SELECT * FROM (
            | SELECT distinct c1 from t1
            | ) tmp1 JOIN (
            |  SELECT distinct c1 from t2
            | ) tmp2 ON tmp1.c1 = tmp2.c1
            |""".stripMargin)
        assert(findTopLevelBroadcastHashJoin(plan).size == 1)
        assert(findTopLevelBroadcastHashJoin(adaptivePlan).isEmpty)
        assert(findTopLevelSortMergeJoin(adaptivePlan).size == 1)
      }
    }
  }

  test("Reuse the parallelism of coalesced shuffle in local shuffle read") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80",
      SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "10") {
      val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
        "SELECT * FROM testData join testData2 ON key = a where value = '1'")
      val smj = findTopLevelSortMergeJoin(plan)
      assert(smj.size == 1)
      val bhj = findTopLevelBroadcastHashJoin(adaptivePlan)
      assert(bhj.size == 1)
      val localReads = collect(adaptivePlan) {
        case read: AQEShuffleReadExec if read.isLocalRead => read
      }
      assert(localReads.length == 2)
      val localShuffleRDD0 = localReads(0).execute().asInstanceOf[ShuffledRowRDD]
      val localShuffleRDD1 = localReads(1).execute().asInstanceOf[ShuffledRowRDD]
      // The pre-shuffle partition size is [0, 0, 0, 72, 0]
      // We exclude the 0-size partitions, so only one partition, advisoryParallelism = 1
      // the final parallelism is
      // advisoryParallelism = 1 since advisoryParallelism < numMappers
      // and the partitions length is 1
      assert(localShuffleRDD0.getPartitions.length == 1)
      // The pre-shuffle partition size is [0, 72, 0, 72, 126]
      // We exclude the 0-size partitions, so only 3 partition, advisoryParallelism = 3
      // the final parallelism is
      // advisoryParallelism / numMappers: 3/2 = 1 since advisoryParallelism >= numMappers
      // and the partitions length is 1 * numMappers = 2
      assert(localShuffleRDD1.getPartitions.length == 2)
    }
  }

  test("Reuse the default parallelism in local shuffle read") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80",
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false") {
      val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
        "SELECT * FROM testData join testData2 ON key = a where value = '1'")
      val smj = findTopLevelSortMergeJoin(plan)
      assert(smj.size == 1)
      val bhj = findTopLevelBroadcastHashJoin(adaptivePlan)
      assert(bhj.size == 1)
      val localReads = collect(adaptivePlan) {
        case read: AQEShuffleReadExec if read.isLocalRead => read
      }
      assert(localReads.length == 2)
      val localShuffleRDD0 = localReads(0).execute().asInstanceOf[ShuffledRowRDD]
      val localShuffleRDD1 = localReads(1).execute().asInstanceOf[ShuffledRowRDD]
      // the final parallelism is math.max(1, numReduces / numMappers): math.max(1, 5/2) = 2
      // and the partitions length is 2 * numMappers = 4
      assert(localShuffleRDD0.getPartitions.length == 4)
      // the final parallelism is math.max(1, numReduces / numMappers): math.max(1, 5/2) = 2
      // and the partitions length is 2 * numMappers = 4
      assert(localShuffleRDD1.getPartitions.length == 4)
    }
  }

  test("Empty stage coalesced to 1-partition RDD") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_OPTIMIZER_EXCLUDED_RULES.key -> AQEPropagateEmptyRelation.ruleName) {
      val df1 = spark.range(10).withColumn("a", $"id")
      val df2 = spark.range(10).withColumn("b", $"id")
      withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
        val testDf = df1.where($"a" > 10)
          .join(df2.where($"b" > 10), Seq("id"), "left_outer")
          .groupBy($"a").count()
        checkAnswer(testDf, Seq())
        val plan = testDf.queryExecution.executedPlan
        assert(find(plan)(_.isInstanceOf[SortMergeJoinExec]).isDefined)
        val coalescedReads = collect(plan) {
          case r: AQEShuffleReadExec => r
        }
        assert(coalescedReads.length == 3)
        coalescedReads.foreach(r => assert(r.partitionSpecs.length == 1))
      }

      withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1") {
        val testDf = df1.where($"a" > 10)
          .join(df2.where($"b" > 10), Seq("id"), "left_outer")
          .groupBy($"a").count()
        checkAnswer(testDf, Seq())
        val plan = testDf.queryExecution.executedPlan
        assert(find(plan)(_.isInstanceOf[BroadcastHashJoinExec]).isDefined)
        val coalescedReads = collect(plan) {
          case r: AQEShuffleReadExec => r
        }
        assert(coalescedReads.length == 3, s"$plan")
        coalescedReads.foreach(r => assert(r.isLocalRead || r.partitionSpecs.length == 1))
      }
    }
  }

  test("non-empty global aggregate stage eliminates conditionless semi joins") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
      val globalAggregate = spark.range(1).where("id < 0").repartition(2)
        .agg(count("*").as("c"))
      val df = testData.join(globalAggregate, Seq.empty[String], "left_semi")

      val logicalJoin = df.queryExecution.optimizedPlan.collectFirst {
        case join: Join => join
      }.getOrElse(fail("expected a conditionless semi join before adaptive execution"))
      assert(logicalJoin.joinType == LeftSemi)
      assert(logicalJoin.condition.isEmpty)

      val initialPlan = df.queryExecution.executedPlan
        .asInstanceOf[AdaptiveSparkPlanExec].initialPlan
      assert(findTopLevelBaseJoin(initialPlan).size == 1)

      val aggregate = collect(initialPlan) {
        case aggregate: BaseAggregateExec if aggregate.groupingExpressions.isEmpty => aggregate
      }.headOption.getOrElse(fail("expected a global aggregate in the initial adaptive plan"))
      val emptyStage = TestExchangeQueryStageExec(
        0,
        aggregate.child,
        aggregate.child.canonicalized,
        runtimeRowCount = Some(BigInt(0)))
      emptyStage.resultOption.set(Some(()))
      val aggregateStage = LogicalQueryStage(
        logicalJoin.right, aggregate.withNewChildren(Seq(emptyStage)))
      val rewrittenJoin = AQEPropagateEmptyRelation(logicalJoin.copy(right = aggregateStage))
      assert(rewrittenJoin.fastEquals(logicalJoin.left), rewrittenJoin)

      checkAnswer(df, testData.collect().toSeq)

      val finalPlan = stripAQEPlan(df.queryExecution.executedPlan)
      assert(findTopLevelBaseJoin(finalPlan).isEmpty, finalPlan)
    }
  }

  test("global aggregate over empty filtered input preserves its single output row") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
      withTempView("empty_rows") {
        spark.range(1).where("id < 0").createOrReplaceTempView("empty_rows")

        val globalAggregate = sql(
          "SELECT count(*) AS c FROM " +
            "(SELECT /*+ REPARTITION(2) */ id FROM empty_rows ORDER BY id) sorted_empty_rows")
        checkAnswer(globalAggregate, Row(0L))
        val finalAggregatePlan = stripAQEPlan(globalAggregate.queryExecution.executedPlan)
        assert(!finalAggregatePlan.isInstanceOf[EmptyRelationExec])

        val df = sql(
          "SELECT l.* FROM testData l LEFT ANTI JOIN " +
            "(SELECT count(*) AS c FROM empty_rows HAVING count(*) = 0) r " +
            "ON l.key = r.c + 1")

        checkAnswer(df, testData.filter($"key" =!= 1).collect().toSeq)
      }
    }
  }

  test("sort and limit wrappers propagate only provably empty query stages") {
    val getEstimatedRowCount =
      PrivateMethod[Option[BigInt]](Symbol("getEstimatedRowCount"))
    val scan = LocalTableScanExec(Nil, Nil, None)

    val unknownStage = TestExchangeQueryStageExec(0, scan, scan)
    val emptyStage = TestExchangeQueryStageExec(
      1, scan, scan, runtimeRowCount = Some(BigInt(0)))
    emptyStage.resultOption.set(Some(()))
    val nonEmptyStage = TestExchangeQueryStageExec(
      2, scan, scan, runtimeRowCount = Some(BigInt(10)))
    nonEmptyStage.resultOption.set(Some(()))

    def estimatedRowCount(plan: SparkPlan): Option[BigInt] =
      AQEPropagateEmptyRelation.invokePrivate(getEstimatedRowCount(plan))

    assert(estimatedRowCount(LocalLimitExec(0, unknownStage)).contains(BigInt(0)))
    assert(estimatedRowCount(GlobalLimitExec(0, unknownStage)).contains(BigInt(0)))

    assert(estimatedRowCount(LocalLimitExec(5, emptyStage)).contains(BigInt(0)))
    assert(estimatedRowCount(GlobalLimitExec(5, emptyStage)).contains(BigInt(0)))
    assert(estimatedRowCount(GlobalLimitExec(5, emptyStage, offset = 2)).contains(BigInt(0)))
    assert(estimatedRowCount(GlobalLimitExec(-1, emptyStage, offset = 2)).contains(BigInt(0)))

    assert(estimatedRowCount(LocalLimitExec(5, unknownStage)).isEmpty)
    assert(estimatedRowCount(GlobalLimitExec(5, unknownStage)).isEmpty)
    assert(estimatedRowCount(LocalLimitExec(1, nonEmptyStage)).isEmpty)
    assert(estimatedRowCount(GlobalLimitExec(1, nonEmptyStage, offset = 99)).isEmpty)

    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.TOP_K_SORT_FALLBACK_THRESHOLD.key -> "1",
      SQLConf.ORDERING_AWARE_LIMIT_OFFSET.key -> "true",
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false") {
      val sorted = spark.range(0, 10, 1, numPartitions = 2)
        .where("id < 0")
        .orderBy($"id" % 8)
        .limit(2)
        .distinct()
      val initialPlan = sorted.queryExecution.executedPlan
        .asInstanceOf[AdaptiveSparkPlanExec].initialPlan
      val (plannedSort, plannedShuffle) = initialPlan.collectFirst {
        case GlobalLimitExec(_, sort @ SortExec(_, false, shuffle: ShuffleExchangeExec, _), _)
            if sort.logicalLink.exists(logical =>
              shuffle.logicalLink.exists(_ eq logical)) => (sort, shuffle)
      }.getOrElse(fail("expected a logically linked sort above the middle-limit shuffle"))

      val emptySortStage = TestExchangeQueryStageExec(
        3,
        plannedShuffle,
        plannedShuffle.canonicalized,
        runtimeRowCount = Some(BigInt(0)))
      emptySortStage.resultOption.set(Some(()))
      val sortedEmptyStage = plannedSort.withNewChildren(Seq(emptySortStage))

      Seq(sortedEmptyStage, LocalLimitExec(5, sortedEmptyStage)).foreach { physicalPlan =>
        val logicalStage = LogicalQueryStage(plannedSort.logicalLink.get, physicalPlan)
        assert(AQEPropagateEmptyRelation(logicalStage).isInstanceOf[EmptyRelation])
      }

      checkAnswer(sorted.toDF(), Seq.empty)
    }
  }

  test("obsolete stage cancellation preserves shared reused exchange stages") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      val df = spark.sql("SELECT * FROM testData join testData2 ON key = a")
      val adaptivePlan = df.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
      val cancelObsoleteStages =
        PrivateMethod[Seq[Int]](Symbol("cancelObsoleteStages"))
      val replacementPlan = LocalTableScanExec(Nil, Nil, None)

      val sharedStage = TestExchangeQueryStageExec(
        0, LocalTableScanExec(Nil, Nil, None), LocalTableScanExec(Nil, Nil, None))
      adaptivePlan.context.markSharedStageResult(sharedStage.resultOption)

      val sharedCancelledIds = adaptivePlan.invokePrivate(
        cancelObsoleteStages(replacementPlan, Seq(sharedStage)))
      assert(sharedCancelledIds.isEmpty)
      assert(!sharedStage.cancelled)

      val materializedStage = TestExchangeQueryStageExec(
        1, LocalTableScanExec(Nil, Nil, None), LocalTableScanExec(Nil, Nil, None))
      materializedStage.resultOption.set(Some(()))
      val materializedCancelledIds = adaptivePlan.invokePrivate(
        cancelObsoleteStages(replacementPlan, Seq(materializedStage)))
      assert(materializedCancelledIds.isEmpty)
      assert(!materializedStage.cancelled)

      val retainedStage = TestExchangeQueryStageExec(
        2, LocalTableScanExec(Nil, Nil, None), LocalTableScanExec(Nil, Nil, None))
      val retainedCancelledIds = adaptivePlan.invokePrivate(
        cancelObsoleteStages(retainedStage, Seq(retainedStage)))
      assert(retainedCancelledIds.isEmpty)
      assert(!retainedStage.cancelled)

      val reusedStage = TestExchangeQueryStageExec(
        3, LocalTableScanExec(Nil, Nil, None), LocalTableScanExec(Nil, Nil, None))
      val reusedReplacementStage = reusedStage.newReuseInstance(4, reusedStage.output)
      val reusedCancelledIds = adaptivePlan.invokePrivate(
        cancelObsoleteStages(reusedReplacementStage, Seq(reusedStage)))
      assert(reusedCancelledIds.isEmpty)
      assert(!reusedStage.cancelled)

      val unsharedStage = TestExchangeQueryStageExec(
        5, LocalTableScanExec(Nil, Nil, None), LocalTableScanExec(Nil, Nil, None))
      adaptivePlan.context.stageCache.put(unsharedStage.plan.canonicalized, unsharedStage)
      val unsharedCancelledIds = adaptivePlan.invokePrivate(
        cancelObsoleteStages(replacementPlan, Seq(unsharedStage)))
      assert(unsharedCancelledIds == Seq(unsharedStage.id))
      assert(unsharedStage.cancelled)
      assert(!adaptivePlan.context.stageCache.contains(unsharedStage.plan.canonicalized))

      val failedStage = TestExchangeQueryStageExec(
        6,
        LocalTableScanExec(Nil, Nil, None),
        LocalTableScanExec(Nil, Nil, None),
        cancelFailure = Some(new IllegalStateException("test stage cancellation failed")))
      adaptivePlan.context.stageCache.put(failedStage.plan.canonicalized, failedStage)
      val failedCancelledIds = adaptivePlan.invokePrivate(
        cancelObsoleteStages(replacementPlan, Seq(failedStage)))
      assert(failedCancelledIds.isEmpty)
      assert(!failedStage.cancelled)
      assert(adaptivePlan.context.stageCache.get(failedStage.plan.canonicalized)
        .exists(_ eq failedStage))
    }
  }

  test("obsolete same-plan reused exchange aliases are cancelled only when all are removed") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true") {
      val adaptivePlan = spark.sql("SELECT * FROM testData JOIN testData2 ON key = a")
        .queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
      val exchange = adaptivePlan.initialPlan.collectFirst {
        case shuffle: ShuffleExchangeExec => shuffle
      }.getOrElse(fail("expected a shuffle exchange in the initial adaptive plan"))

      val createNonResultQueryStages =
        PrivateMethod[Any](Symbol("createNonResultQueryStages"))
      def acquireStage(): ExchangeQueryStageExec = {
        adaptivePlan.invokePrivate(createNonResultQueryStages(exchange))
          .asInstanceOf[Product].productElement(0).asInstanceOf[ExchangeQueryStageExec]
      }

      val originalStage = acquireStage()
      val reusedStage = acquireStage()
      assert(originalStage.id != reusedStage.id)
      assert(originalStage.resultOption.eq(reusedStage.resultOption))

      val cancelObsoleteStages =
        PrivateMethod[Seq[Int]](Symbol("cancelObsoleteStages"))
      val candidateStages = Seq(originalStage, reusedStage)

      // Retaining either alias keeps the shared physical exchange alive.
      assert(adaptivePlan.invokePrivate(
        cancelObsoleteStages(reusedStage, candidateStages)).isEmpty)
      assert(adaptivePlan.context.stageCache.get(originalStage.plan.canonicalized)
        .exists(_.resultOption.eq(originalStage.resultOption)))

      val emptyReplacement = LocalTableScanExec(Nil, Nil, None)
      val cancelledIds = adaptivePlan.invokePrivate(
        cancelObsoleteStages(emptyReplacement, candidateStages))
      assert(cancelledIds.toSet == Set(originalStage.id, reusedStage.id))
      assert(cancelledIds.distinct.size == candidateStages.size)
      assert(!adaptivePlan.context.stageCache.contains(originalStage.plan.canonicalized))

      val shouldIgnoreObsoleteStageFailure =
        PrivateMethod[Boolean](Symbol("shouldIgnoreObsoleteStageFailure"))
      val cancellationFailure = new IllegalStateException("obsolete reused exchange was cancelled")
      candidateStages.foreach { stage =>
        assert(adaptivePlan.invokePrivate(shouldIgnoreObsoleteStageFailure(
          stage, cancellationFailure, cancelledIds.toSet)))
        assert(!adaptivePlan.invokePrivate(shouldIgnoreObsoleteStageFailure(
          stage, new SparkFatalException(new OutOfMemoryError("fatal obsolete alias")),
          cancelledIds.toSet)))
      }

      val unrelatedStage = TestExchangeQueryStageExec(
        412, exchange, exchange.canonicalized)
      assert(!adaptivePlan.invokePrivate(shouldIgnoreObsoleteStageFailure(
        unrelatedStage, cancellationFailure, cancelledIds.toSet)))
    }
  }

  test("obsolete exchange cancellation preserves reuse by another adaptive subquery plan") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true") {
      val adaptivePlan = spark.sql("SELECT * FROM testData JOIN testData2 ON key = a")
        .queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
      val exchange = adaptivePlan.initialPlan.collectFirst {
        case shuffle: ShuffleExchangeExec => shuffle
      }.getOrElse(fail("expected a shuffle exchange in the initial adaptive plan"))

      val createNonResultQueryStages =
        PrivateMethod[Any](Symbol("createNonResultQueryStages"))
      def acquireStage(plan: AdaptiveSparkPlanExec): ExchangeQueryStageExec = {
        plan.invokePrivate(createNonResultQueryStages(exchange))
          .asInstanceOf[Product].productElement(0).asInstanceOf[ExchangeQueryStageExec]
      }

      val originalStage = acquireStage(adaptivePlan)
      val samePlanAlias = acquireStage(adaptivePlan)
      val subqueryPlan = adaptivePlan.copy(isSubquery = true)
      assert(subqueryPlan ne adaptivePlan)
      assert(subqueryPlan == adaptivePlan)
      assert(subqueryPlan.context eq adaptivePlan.context)

      val subqueryAlias = acquireStage(subqueryPlan)
      assert(originalStage.resultOption.eq(samePlanAlias.resultOption))
      assert(originalStage.resultOption.eq(subqueryAlias.resultOption))

      val cancelObsoleteStages =
        PrivateMethod[Seq[Int]](Symbol("cancelObsoleteStages"))
      val emptyReplacement = LocalTableScanExec(Nil, Nil, None)
      assert(adaptivePlan.invokePrivate(cancelObsoleteStages(
        emptyReplacement, Seq(originalStage, samePlanAlias))).isEmpty)
      assert(adaptivePlan.context.stageCache.get(originalStage.plan.canonicalized)
        .exists(_.resultOption.eq(subqueryAlias.resultOption)))

      val shouldIgnoreObsoleteStageFailure =
        PrivateMethod[Boolean](Symbol("shouldIgnoreObsoleteStageFailure"))
      val requiredStageFailure = new IllegalStateException("required subquery exchange failed")
      assert(!adaptivePlan.invokePrivate(shouldIgnoreObsoleteStageFailure(
        originalStage, requiredStageFailure, Set.empty[Int])))
      assert(!adaptivePlan.invokePrivate(shouldIgnoreObsoleteStageFailure(
        samePlanAlias, requiredStageFailure, Set.empty[Int])))
    }
  }

  test("failed obsolete exchange cancellation is not retried after same-plan reuse") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true") {
      val adaptivePlan = spark.sql("SELECT * FROM testData JOIN testData2 ON key = a")
        .queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
      val exchange = adaptivePlan.initialPlan.collectFirst {
        case shuffle: ShuffleExchangeExec => shuffle
      }.getOrElse(fail("expected a shuffle exchange in the initial adaptive plan"))

      val cancellationAttempts = new AtomicInteger()
      val originalStage = TestExchangeQueryStageExec(
        413,
        exchange,
        exchange.canonicalized,
        cancelCallback = Some(() => {
          if (cancellationAttempts.incrementAndGet() == 1) {
            throw new IllegalStateException("first stage cancellation failed")
          }
        }))
      adaptivePlan.context.registerStageOwner(originalStage.resultOption, adaptivePlan)
      adaptivePlan.context.stageCache.put(exchange.canonicalized, originalStage)

      val cancelObsoleteStages =
        PrivateMethod[Seq[Int]](Symbol("cancelObsoleteStages"))
      val emptyReplacement = LocalTableScanExec(Nil, Nil, None)
      assert(adaptivePlan.invokePrivate(
        cancelObsoleteStages(emptyReplacement, Seq(originalStage))).isEmpty)
      assert(cancellationAttempts.get() == 1)
      assert(!originalStage.cancelled)
      assert(adaptivePlan.context.stageCache.get(exchange.canonicalized).contains(originalStage))

      val createNonResultQueryStages =
        PrivateMethod[Any](Symbol("createNonResultQueryStages"))
      val reusedStage = adaptivePlan.invokePrivate(createNonResultQueryStages(exchange))
        .asInstanceOf[Product].productElement(0).asInstanceOf[ExchangeQueryStageExec]
      assert(originalStage.id != reusedStage.id)
      assert(originalStage.resultOption.eq(reusedStage.resultOption))
      assert(!adaptivePlan.context.isSharedStageResult(originalStage.resultOption))

      assert(adaptivePlan.invokePrivate(
        cancelObsoleteStages(emptyReplacement, Seq(reusedStage))).isEmpty)
      assert(cancellationAttempts.get() == 1,
        "a failed exchange cancellation must never be retried for another local alias")
      assert(!originalStage.cancelled)
      assert(adaptivePlan.context.stageCache.get(exchange.canonicalized).contains(originalStage))

      val shouldIgnoreObsoleteStageFailure =
        PrivateMethod[Boolean](Symbol("shouldIgnoreObsoleteStageFailure"))
      val fatalFailure = new SparkFatalException(new OutOfMemoryError("fatal failed cancellation"))
      Seq(originalStage, reusedStage).foreach { stage =>
        assert(!adaptivePlan.invokePrivate(shouldIgnoreObsoleteStageFailure(
          stage, fatalFailure, Set.empty[Int])))
      }

      val obsoleteFailure = new IllegalStateException("uncancelled obsolete exchange failed")
      Seq(originalStage, reusedStage).foreach { stage =>
        assert(adaptivePlan.invokePrivate(shouldIgnoreObsoleteStageFailure(
          stage, obsoleteFailure, Set.empty[Int])))
      }
      assert(cancellationAttempts.get() == 1)
    }
  }

  test("obsolete reused exchange cancellation includes aliases dropped by an earlier plan") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true") {
      val adaptivePlan = spark.sql("SELECT * FROM testData JOIN testData2 ON key = a")
        .queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
      val exchange = adaptivePlan.initialPlan.collectFirst {
        case shuffle: ShuffleExchangeExec => shuffle
      }.getOrElse(fail("expected a shuffle exchange in the initial adaptive plan"))

      val createNonResultQueryStages =
        PrivateMethod[Any](Symbol("createNonResultQueryStages"))
      def acquireStage(): ExchangeQueryStageExec = {
        adaptivePlan.invokePrivate(createNonResultQueryStages(exchange))
          .asInstanceOf[Product].productElement(0).asInstanceOf[ExchangeQueryStageExec]
      }

      val originalStage = acquireStage()
      val previouslyDroppedAlias = acquireStage()
      val lastRemainingAlias = acquireStage()
      val allAliases = Seq(originalStage, previouslyDroppedAlias, lastRemainingAlias)
      assert(allAliases.map(_.id).distinct.size == allAliases.size)
      assert(allAliases.forall(_.resultOption.eq(originalStage.resultOption)))

      val cancelObsoleteStages =
        PrivateMethod[Seq[Int]](Symbol("cancelObsoleteStages"))
      assert(adaptivePlan.invokePrivate(
        cancelObsoleteStages(lastRemainingAlias, allAliases)).isEmpty)

      val emptyReplacement = LocalTableScanExec(Nil, Nil, None)
      val cancelledIds = adaptivePlan.invokePrivate(
        cancelObsoleteStages(emptyReplacement, Seq(lastRemainingAlias)))
      assert(cancelledIds.toSet == allAliases.map(_.id).toSet)
      assert(cancelledIds.distinct.size == allAliases.size)
      assert(!adaptivePlan.context.stageCache.contains(originalStage.plan.canonicalized))

      val shouldIgnoreObsoleteStageFailure =
        PrivateMethod[Boolean](Symbol("shouldIgnoreObsoleteStageFailure"))
      val cancellationFailure = new IllegalStateException("previously dropped exchange failed")
      allAliases.foreach { alias =>
        assert(adaptivePlan.invokePrivate(shouldIgnoreObsoleteStageFailure(
          alias, cancellationFailure, cancelledIds.toSet)))
      }
    }
  }

  test("cancelling a submitted reused shuffle alias preserves its underlying shuffle cleanup ID") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
      val owner = org.apache.spark.sql.classic.Dataset.ofRows(
        spark, spark.range(16).repartition(2).logicalPlan, DoNotCleanup)
      val adaptivePlan = owner.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
      assert(adaptivePlan.context.qe.shuffleCleanupMode == DoNotCleanup)
      val exchange = adaptivePlan.initialPlan.collectFirst {
        case shuffle: ShuffleExchangeExec => shuffle
      }.getOrElse(fail("expected a shuffle exchange in the initial adaptive plan"))

      val createNonResultQueryStages =
        PrivateMethod[Any](Symbol("createNonResultQueryStages"))
      def acquireStage(): ShuffleQueryStageExec = {
        adaptivePlan.invokePrivate(createNonResultQueryStages(exchange))
          .asInstanceOf[Product].productElement(0).asInstanceOf[ShuffleQueryStageExec]
      }

      val originalStage = acquireStage()
      val reusedStage = acquireStage()
      assert(reusedStage.shuffle eq originalStage.shuffle)
      assert(reusedStage.plan.isInstanceOf[ReusedExchangeExec])
      ThreadUtils.awaitResult(originalStage.materialize(), 30.seconds)
      assert(originalStage.shuffle.futureAction.get().isDefined)
      assert(!originalStage.isMaterialized)

      val shuffleId = originalStage.shuffle.shuffleId
      adaptivePlan.context.shuffleIds.remove(shuffleId)
      val cancelObsoleteStages =
        PrivateMethod[Seq[Int]](Symbol("cancelObsoleteStages"))
      val emptyReplacement = LocalTableScanExec(Nil, Nil, None)
      val cancelledIds = adaptivePlan.invokePrivate(
        cancelObsoleteStages(emptyReplacement, Seq(reusedStage)))

      assert(cancelledIds.toSet == Set(originalStage.id, reusedStage.id))
      assert(adaptivePlan.context.shuffleIds.containsKey(shuffleId),
        "a reused exchange leaf must not hide its submitted underlying shuffle from cleanup")
      assert(!adaptivePlan.context.stageCache.contains(originalStage.plan.canonicalized))
    }
  }

  test("obsolete stage cancellation includes stages from previous adaptive plan adoptions") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true") {
      val adaptivePlan = spark.sql("SELECT * FROM testData JOIN testData2 ON key = a")
        .queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
      val exchanges = adaptivePlan.initialPlan.collect {
        case exchange: ShuffleExchangeExec => exchange
      }
      assert(exchanges.size >= 2, "expected two shuffle exchanges in the initial adaptive plan")
      val previousExchange = exchanges.head
      val latestExchange = exchanges.find(exchange =>
        !exchange.canonicalized.fastEquals(previousExchange.canonicalized))
        .getOrElse(fail("expected independently cached shuffle exchanges"))

      val previouslyRetainedStage = TestExchangeQueryStageExec(
        410, previousExchange, previousExchange.canonicalized)
      val latestStage = TestExchangeQueryStageExec(
        411, latestExchange, latestExchange.canonicalized)
      val oldPhysicalPlan = UnionExec(Seq(previouslyRetainedStage, latestStage))
      val latestStages = Seq(latestStage)
      adaptivePlan.context.stageCache.put(previousExchange.canonicalized, previouslyRetainedStage)
      adaptivePlan.context.stageCache.put(latestExchange.canonicalized, latestStage)

      val obsoleteStageCandidates =
        PrivateMethod[Seq[QueryStageExec]](Symbol("obsoleteStageCandidates"))
      val candidates = adaptivePlan.invokePrivate(
        obsoleteStageCandidates(oldPhysicalPlan, latestStages))

      assert(!latestStages.exists(_.id == previouslyRetainedStage.id))
      assert(candidates.map(_.id).toSet == Set(previouslyRetainedStage.id, latestStage.id))
      assert(candidates.count(_.id == latestStage.id) == 1)

      val cancelObsoleteStages =
        PrivateMethod[Seq[Int]](Symbol("cancelObsoleteStages"))
      val cancelledIds = adaptivePlan.invokePrivate(cancelObsoleteStages(latestStage, candidates))
      assert(cancelledIds == Seq(previouslyRetainedStage.id))
      assert(previouslyRetainedStage.cancelled)
      assert(!latestStage.cancelled)
      assert(!adaptivePlan.context.stageCache.contains(previousExchange.canonicalized))
      assert(adaptivePlan.context.stageCache.get(latestExchange.canonicalized)
        .exists(_ eq latestStage))

      val shouldIgnoreObsoleteStageFailure =
        PrivateMethod[Boolean](Symbol("shouldIgnoreObsoleteStageFailure"))
      val stageFailure = new IllegalStateException("obsolete stage failed after cancellation")
      assert(adaptivePlan.invokePrivate(shouldIgnoreObsoleteStageFailure(
        previouslyRetainedStage, stageFailure, cancelledIds.toSet)))
      assert(!adaptivePlan.invokePrivate(shouldIgnoreObsoleteStageFailure(
        latestStage, stageFailure, cancelledIds.toSet)))
    }
  }

  test("obsolete broadcast stages are not cancelled or initialized") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      val df = spark.sql(
        "SELECT /*+ BROADCAST(r) */ * FROM testData l JOIN testData2 r ON l.key = r.a")
      val adaptivePlan = df.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
      val exchange = adaptivePlan.initialPlan.collectFirst {
        case broadcast: BroadcastExchangeExec => broadcast
      }.getOrElse(fail("expected an uninitialized broadcast exchange"))

      val stage = BroadcastQueryStageExec(400, exchange, exchange.canonicalized)
      adaptivePlan.context.stageCache.put(exchange.canonicalized, stage)
      val cancelObsoleteStages =
        PrivateMethod[Seq[Int]](Symbol("cancelObsoleteStages"))
      val replacementPlan = LocalTableScanExec(Nil, Nil, None)

      assert(adaptivePlan.invokePrivate(cancelObsoleteStages(replacementPlan, Seq(stage))).isEmpty)
      assert(stage.resultOption.get().isEmpty)
      assert(adaptivePlan.context.stageCache.get(exchange.canonicalized).exists(_ eq stage))
    }
  }

  test("fatal obsolete stage failures are never ignored") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      val df = spark.sql("SELECT * FROM testData JOIN testData2 ON key = a")
      val adaptivePlan = df.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
      val shouldIgnoreObsoleteStageFailure =
        PrivateMethod[Boolean](Symbol("shouldIgnoreObsoleteStageFailure"))
      val scan = LocalTableScanExec(Nil, Nil, None)
      val stage = TestExchangeQueryStageExec(401, scan, scan)
      val cancelledStageIds = Set(stage.id)
      val wrappedFatal = new SparkFatalException(new OutOfMemoryError("fatal stage failure"))
      val rawFatal = new OutOfMemoryError("fatal stage failure")
      val cancellationFailure = new java.util.concurrent.CancellationException("stage cancelled")

      assert(!adaptivePlan.invokePrivate(
        shouldIgnoreObsoleteStageFailure(stage, wrappedFatal, cancelledStageIds)))
      assert(!adaptivePlan.invokePrivate(
        shouldIgnoreObsoleteStageFailure(stage, rawFatal, cancelledStageIds)))
      assert(adaptivePlan.invokePrivate(
        shouldIgnoreObsoleteStageFailure(stage, cancellationFailure, cancelledStageIds)))
      assert(!adaptivePlan.invokePrivate(
        shouldIgnoreObsoleteStageFailure(stage, cancellationFailure, Set.empty[Int])))

      val failedStage = TestExchangeQueryStageExec(
        402,
        scan,
        scan,
        cancelFailure = Some(new IllegalStateException("stage cancellation failed")))
      adaptivePlan.context.stageCache.put(scan.canonicalized, failedStage)
      val cancelObsoleteStages =
        PrivateMethod[Seq[Int]](Symbol("cancelObsoleteStages"))
      assert(adaptivePlan.invokePrivate(cancelObsoleteStages(scan, Seq(failedStage))).isEmpty)

      failedStage.error.set(Some(wrappedFatal))
      assert(!adaptivePlan.invokePrivate(
        shouldIgnoreObsoleteStageFailure(failedStage, wrappedFatal, Set.empty[Int])))
      assert(!adaptivePlan.invokePrivate(
        shouldIgnoreObsoleteStageFailure(failedStage, rawFatal, Set.empty[Int])))
      assert(adaptivePlan.context.stageCache.get(scan.canonicalized).exists(_ eq failedStage))

      failedStage.error.set(Some(cancellationFailure))
      assert(adaptivePlan.invokePrivate(
        shouldIgnoreObsoleteStageFailure(failedStage, cancellationFailure, Set.empty[Int])))
      assert(!adaptivePlan.context.stageCache.contains(scan.canonicalized))
    }
  }

  test("obsolete shuffle stage cancellation records only submitted shuffles for cleanup") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
      val cancelObsoleteStages =
        PrivateMethod[Seq[Int]](Symbol("cancelObsoleteStages"))
      val replacementPlan = LocalTableScanExec(Nil, Nil, None)

      val unsubmitted = spark.range(8).repartition(2)
      val unsubmittedPlan =
        unsubmitted.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
      val unsubmittedExchange = unsubmittedPlan.initialPlan.collectFirst {
        case exchange: ShuffleExchangeExec => exchange
      }.getOrElse(fail("expected an unsubmitted shuffle exchange"))
      val unsubmittedStage = TestExchangeQueryStageExec(
        200, unsubmittedExchange, unsubmittedExchange.canonicalized)
      unsubmittedPlan.context.stageCache.put(unsubmittedExchange.canonicalized, unsubmittedStage)

      assert(unsubmittedExchange.futureAction.get().isEmpty)
      assert(unsubmittedPlan.invokePrivate(
        cancelObsoleteStages(replacementPlan, Seq(unsubmittedStage))) == Seq(unsubmittedStage.id))
      assert(unsubmittedPlan.context.shuffleIds.isEmpty)
      assert(unsubmittedExchange.futureAction.get().isEmpty)

      val submitted = spark.range(8).repartition(2)
      submitted.collect()
      val submittedPlan = submitted.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
      val submittedExchange = collect(submittedPlan) {
        case stage: ShuffleQueryStageExec if stage.shuffle.futureAction.get().isDefined =>
          stage.shuffle
      }.headOption.getOrElse(fail("expected a submitted shuffle exchange"))
      val submittedShuffleId = submittedExchange.shuffleId
      submittedPlan.context.shuffleIds.remove(submittedShuffleId)
      val submittedStage = TestExchangeQueryStageExec(
        201, submittedExchange, submittedExchange.canonicalized)
      submittedPlan.context.stageCache.put(submittedExchange.canonicalized, submittedStage)

      assert(submittedPlan.invokePrivate(
        cancelObsoleteStages(replacementPlan, Seq(submittedStage))) == Seq(submittedStage.id))
      assert(submittedPlan.context.shuffleIds.containsKey(submittedShuffleId))

      submittedPlan.context.shuffleIds.remove(submittedShuffleId)
      val failedSubmittedStage = TestExchangeQueryStageExec(
        202,
        submittedExchange,
        submittedExchange.canonicalized,
        cancelFailure = Some(new IllegalStateException("submitted stage cancellation failed")))
      submittedPlan.context.stageCache.put(submittedExchange.canonicalized, failedSubmittedStage)

      assert(submittedPlan.invokePrivate(
        cancelObsoleteStages(replacementPlan, Seq(failedSubmittedStage))).isEmpty)
      assert(submittedPlan.context.shuffleIds.containsKey(submittedShuffleId))
      assert(submittedPlan.context.stageCache.get(submittedExchange.canonicalized)
        .exists(_ eq failedSubmittedStage))

      val delegatedExchange = org.apache.spark.sql.MyShuffleExchangeExec(
        submittedExchange.asInstanceOf[ShuffleExchangeExec])
      val delegatedStage = ShuffleQueryStageExec(
        203, delegatedExchange, delegatedExchange.canonicalized)
      submittedPlan.context.stageCache.put(delegatedExchange.canonicalized, delegatedStage)

      assert(submittedExchange.futureAction.get().isDefined)
      assert(delegatedExchange.futureAction.get().isEmpty)
      assert(submittedPlan.invokePrivate(
        cancelObsoleteStages(replacementPlan, Seq(delegatedStage))).isEmpty)
      assert(submittedPlan.context.stageCache.get(delegatedExchange.canonicalized)
        .exists(_ eq delegatedStage))

      submittedPlan.context.shuffleIds.remove(submittedShuffleId)
      val shouldIgnoreObsoleteStageFailure =
        PrivateMethod[Boolean](Symbol("shouldIgnoreObsoleteStageFailure"))
      val delegatedFailure = new IllegalStateException("opaque delegated shuffle failed")
      delegatedStage.error.set(Some(delegatedFailure))
      assert(!submittedPlan.invokePrivate(shouldIgnoreObsoleteStageFailure(
        delegatedStage, delegatedFailure, Set.empty[Int])))
      assert(!submittedPlan.context.shuffleIds.containsKey(submittedShuffleId))
      assert(submittedExchange.futureAction.get().exists(!_.isCancelled))
      assert(submittedPlan.context.stageCache.get(delegatedExchange.canonicalized)
        .exists(_ eq delegatedStage))
    }
  }

  test("obsolete submitted shuffle stages are not cancelled before shuffle-file cleanup") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
      val cancelObsoleteStages =
        PrivateMethod[Seq[Int]](Symbol("cancelObsoleteStages"))
      val replacementPlan = LocalTableScanExec(Nil, Nil, None)

      val submitted = spark.range(8).repartition(2)
      submitted.collect()
      val submittedPlan = submitted.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
      val submittedExchange = collect(submittedPlan) {
        case stage: ShuffleQueryStageExec if stage.shuffle.futureAction.get().isDefined =>
          stage.shuffle
      }.headOption.getOrElse(fail("expected a submitted shuffle exchange"))
      val submittedAction = submittedExchange.futureAction.get().get

      val cleanup = org.apache.spark.sql.classic.Dataset.ofRows(
        spark, spark.range(16).repartition(2).logicalPlan, RemoveShuffleFiles)
      val cleanupPlan = cleanup.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
      assert(cleanupPlan.context.qe.shuffleCleanupMode == RemoveShuffleFiles)

      val submittedStage = ShuffleQueryStageExec(
        300, submittedExchange, submittedExchange.canonicalized)
      cleanupPlan.context.stageCache.put(submittedExchange.canonicalized, submittedStage)

      assert(!submittedAction.isCancelled)
      assert(cleanupPlan.invokePrivate(
        cancelObsoleteStages(replacementPlan, Seq(submittedStage))).isEmpty)
      assert(!submittedAction.isCancelled)
      assert(cleanupPlan.context.stageCache.get(submittedExchange.canonicalized)
        .exists(_ eq submittedStage))

      val shouldIgnoreObsoleteStageFailure =
        PrivateMethod[Boolean](Symbol("shouldIgnoreObsoleteStageFailure"))
      val fatalFailure = new SparkFatalException(new OutOfMemoryError("fatal shuffle failure"))
      assert(!cleanupPlan.invokePrivate(shouldIgnoreObsoleteStageFailure(
        submittedStage, fatalFailure, Set.empty[Int])))

      val stageFailure = new IllegalStateException("obsolete submitted shuffle failed")
      submittedStage.error.set(Some(stageFailure))
      assert(cleanupPlan.invokePrivate(shouldIgnoreObsoleteStageFailure(
        submittedStage, stageFailure, Set.empty[Int])))
      assert(cleanupPlan.context.shuffleIds.containsKey(submittedExchange.shuffleId))
      assert(!cleanupPlan.context.stageCache.contains(submittedExchange.canonicalized))
      assert(!submittedAction.isCancelled)

      val unsubmittedExchange = cleanupPlan.initialPlan.collectFirst {
        case exchange: ShuffleExchangeExec => exchange
      }.getOrElse(fail("expected an unsubmitted shuffle exchange"))
      val unsubmittedStage = ShuffleQueryStageExec(
        301, unsubmittedExchange, unsubmittedExchange.canonicalized)
      cleanupPlan.context.stageCache.put(unsubmittedExchange.canonicalized, unsubmittedStage)

      assert(unsubmittedExchange.futureAction.get().isEmpty)
      assert(cleanupPlan.invokePrivate(
        cancelObsoleteStages(replacementPlan, Seq(unsubmittedStage))) == Seq(unsubmittedStage.id))
      assert(unsubmittedExchange.futureAction.get().isEmpty)
      assert(!cleanupPlan.context.stageCache.contains(unsubmittedExchange.canonicalized))
    }
  }

  test("concurrent exchange reuse and obsolete cancellation coordinate by stage") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true") {
      val createNonResultQueryStages =
        PrivateMethod[Any](Symbol("createNonResultQueryStages"))
      val cancelObsoleteStages =
        PrivateMethod[Seq[Int]](Symbol("cancelObsoleteStages"))
      val ignoreFailedObsoleteStageFailure =
        PrivateMethod[Boolean](Symbol("ignoreFailedObsoleteStageFailure"))
      val replacementPlan = LocalTableScanExec(Nil, Nil, None)

      def newPlanAndExchange(): (AdaptiveSparkPlanExec, ShuffleExchangeExec) = {
        val df = spark.sql("SELECT * FROM testData JOIN testData2 ON key = a")
        val adaptivePlan = df.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
        val exchange = adaptivePlan.initialPlan.collectFirst {
          case shuffle: ShuffleExchangeExec => shuffle
        }.getOrElse(fail("expected a shuffle exchange in the initial adaptive plan"))
        (adaptivePlan, exchange)
      }

      def acquireStage(
          adaptivePlan: AdaptiveSparkPlanExec,
          exchange: ShuffleExchangeExec): ExchangeQueryStageExec = {
        adaptivePlan.invokePrivate(createNonResultQueryStages(exchange))
          .asInstanceOf[Product].productElement(0).asInstanceOf[ExchangeQueryStageExec]
      }

      type LifecycleWorker = (Thread, AtomicReference[Throwable])

      def startWorker(name: String)(body: => Unit): LifecycleWorker = {
        val started = new CountDownLatch(1)
        val failure = new AtomicReference[Throwable]()
        val worker = new Thread(name) {
          override def run(): Unit = {
            started.countDown()
            try {
              spark.withActive {
                body
              }
            } catch {
              case error: Throwable => failure.set(error)
            }
          }
        }
        worker.setDaemon(true)
        worker.start()
        assert(started.await(30, TimeUnit.SECONDS), s"$name did not start")
        (worker, failure)
      }

      def waitForWorker(worker: LifecycleWorker): Unit = {
        worker._1.join(TimeUnit.SECONDS.toMillis(30))
      }

      def checkWorker(worker: LifecycleWorker): Unit = {
        assert(!worker._1.isAlive, s"${worker._1.getName} did not finish")
        Option(worker._2.get()).foreach(throw _)
      }

      {
        val (adaptivePlan, exchange) = newPlanAndExchange()
        val reuseEntered = new CountDownLatch(1)
        val releaseReuse = new CountDownLatch(1)
        val existingStage = TestExchangeQueryStageExec(
          100,
          exchange,
          exchange.canonicalized,
          reuseCallback = Some(() => {
            reuseEntered.countDown()
            assert(releaseReuse.await(30, TimeUnit.SECONDS), "stage reuse was not released")
          }))
        adaptivePlan.context.stageCache.put(exchange.canonicalized, existingStage)

        val acquiredStage = new AtomicReference[ExchangeQueryStageExec]()
        val cancelledIds = new AtomicReference[Seq[Int]]()
        val reuseWorker = startWorker("aqe-stage-reuse-first") {
          acquiredStage.set(acquireStage(adaptivePlan, exchange))
        }
        var cancellationWorker: Option[LifecycleWorker] = None

        try {
          assert(reuseEntered.await(30, TimeUnit.SECONDS), "exchange reuse did not start")
          cancellationWorker = Some(startWorker("aqe-stage-cancellation-after-reuse") {
            cancelledIds.set(adaptivePlan.invokePrivate(
              cancelObsoleteStages(replacementPlan, Seq(existingStage))))
          })
          eventually(timeout(10.seconds), interval(10.milliseconds)) {
            assert(cancellationWorker.get._1.getState == Thread.State.BLOCKED)
          }
        } finally {
          releaseReuse.countDown()
          waitForWorker(reuseWorker)
          cancellationWorker.foreach(waitForWorker)
        }

        checkWorker(reuseWorker)
        cancellationWorker.foreach(checkWorker)
        assert(cancelledIds.get().isEmpty)
        assert(!existingStage.cancelled)
        assert(acquiredStage.get().resultOption.eq(existingStage.resultOption))
        assert(adaptivePlan.context.isSharedStageResult(existingStage.resultOption))
        assert(adaptivePlan.context.stageCache.get(exchange.canonicalized)
          .exists(_ eq existingStage))
      }

      {
        val (adaptivePlan, exchange) = newPlanAndExchange()
        val unrelatedExchange = adaptivePlan.initialPlan.collectFirst {
          case candidate: ShuffleExchangeExec
              if !candidate.canonicalized.fastEquals(exchange.canonicalized) => candidate
        }.getOrElse(fail("expected an unrelated shuffle exchange in the initial adaptive plan"))
        val cancellationEntered = new CountDownLatch(1)
        val releaseCancellation = new CountDownLatch(1)
        val obsoleteStage = TestExchangeQueryStageExec(
          101,
          exchange,
          exchange.canonicalized,
          cancelCallback = Some(() => {
            cancellationEntered.countDown()
            assert(releaseCancellation.await(30, TimeUnit.SECONDS),
              "stage cancellation was not released")
          }))
        adaptivePlan.context.stageCache.put(exchange.canonicalized, obsoleteStage)

        val acquiredStage = new AtomicReference[ExchangeQueryStageExec]()
        val unrelatedStage = new AtomicReference[ExchangeQueryStageExec]()
        val unrelatedAcquired = new CountDownLatch(1)
        val cancelledIds = new AtomicReference[Seq[Int]]()
        val cancellationWorker = startWorker("aqe-stage-cancellation-first") {
          cancelledIds.set(adaptivePlan.invokePrivate(
            cancelObsoleteStages(replacementPlan, Seq(obsoleteStage))))
        }
        var reuseWorker: Option[LifecycleWorker] = None
        var unrelatedWorker: Option[LifecycleWorker] = None

        try {
          assert(cancellationEntered.await(30, TimeUnit.SECONDS),
            "obsolete stage cancellation did not start")
          reuseWorker = Some(startWorker("aqe-stage-reuse-after-cancellation") {
            acquiredStage.set(acquireStage(adaptivePlan, exchange))
          })
          eventually(timeout(10.seconds), interval(10.milliseconds)) {
            assert(Set(Thread.State.BLOCKED, Thread.State.WAITING, Thread.State.TIMED_WAITING)
              .contains(reuseWorker.get._1.getState))
            assert(acquiredStage.get() == null)
          }

          unrelatedWorker = Some(startWorker("aqe-unrelated-stage-during-cancellation") {
            unrelatedStage.set(acquireStage(adaptivePlan, unrelatedExchange))
            unrelatedAcquired.countDown()
          })
          assert(unrelatedAcquired.await(10, TimeUnit.SECONDS),
            "an unrelated exchange was blocked while stage cancellation was running")
          assert(unrelatedStage.get().resultOption.ne(obsoleteStage.resultOption))
          assert(acquiredStage.get() == null)
        } finally {
          releaseCancellation.countDown()
          waitForWorker(cancellationWorker)
          reuseWorker.foreach(waitForWorker)
          unrelatedWorker.foreach(waitForWorker)
        }

        checkWorker(cancellationWorker)
        reuseWorker.foreach(checkWorker)
        unrelatedWorker.foreach(checkWorker)
        assert(cancelledIds.get() == Seq(obsoleteStage.id))
        assert(obsoleteStage.cancelled)
        assert(acquiredStage.get().resultOption.ne(obsoleteStage.resultOption))
        assert(adaptivePlan.context.stageCache.get(acquiredStage.get().plan.canonicalized)
          .exists(_ eq acquiredStage.get()))
        assert(adaptivePlan.context.stageCache.get(unrelatedStage.get().plan.canonicalized)
          .exists(_ eq unrelatedStage.get()))
      }

      {
        val (adaptivePlan, obsoleteExchange) = newPlanAndExchange()
        val unrelatedExchange = adaptivePlan.initialPlan.collectFirst {
          case exchange: ShuffleExchangeExec
              if !exchange.canonicalized.fastEquals(obsoleteExchange.canonicalized) => exchange
        }.getOrElse(fail("expected an unrelated shuffle exchange in the initial adaptive plan"))
        val obsoleteStage = ShuffleQueryStageExec(
          104, obsoleteExchange, obsoleteExchange.canonicalized)
        adaptivePlan.context.stageCache.put(obsoleteExchange.canonicalized, obsoleteStage)

        val monitorEntered = new CountDownLatch(1)
        val releaseMonitor = new CountDownLatch(1)
        val monitorWorker = startWorker("aqe-obsolete-shuffle-monitor-held") {
          obsoleteExchange.synchronized {
            monitorEntered.countDown()
            assert(releaseMonitor.await(30, TimeUnit.SECONDS),
              "obsolete shuffle monitor was not released")
          }
        }

        val cancelledIds = new AtomicReference[Seq[Int]]()
        val acquiredStage = new AtomicReference[ExchangeQueryStageExec]()
        val unrelatedAcquired = new CountDownLatch(1)
        var cancellationWorker: Option[LifecycleWorker] = None
        var unrelatedWorker: Option[LifecycleWorker] = None

        try {
          assert(monitorEntered.await(30, TimeUnit.SECONDS),
            "obsolete shuffle monitor was not acquired")
          cancellationWorker = Some(startWorker("aqe-shuffle-cancellation-waits-for-monitor") {
            cancelledIds.set(adaptivePlan.invokePrivate(
              cancelObsoleteStages(replacementPlan, Seq(obsoleteStage))))
          })
          eventually(timeout(10.seconds), interval(10.milliseconds)) {
            assert(cancellationWorker.get._1.getState == Thread.State.BLOCKED)
          }

          unrelatedWorker = Some(startWorker("aqe-unrelated-stage-acquisition") {
            acquiredStage.set(acquireStage(adaptivePlan, unrelatedExchange))
            unrelatedAcquired.countDown()
          })
          assert(unrelatedAcquired.await(10, TimeUnit.SECONDS),
            "an unrelated exchange was blocked by obsolete shuffle cancellation")
          assert(acquiredStage.get().resultOption.ne(obsoleteStage.resultOption))
          assert(adaptivePlan.context.stageCache.get(acquiredStage.get().plan.canonicalized)
            .exists(_ eq acquiredStage.get()))
        } finally {
          releaseMonitor.countDown()
          waitForWorker(monitorWorker)
          cancellationWorker.foreach(waitForWorker)
          unrelatedWorker.foreach(waitForWorker)
        }

        checkWorker(monitorWorker)
        cancellationWorker.foreach(checkWorker)
        unrelatedWorker.foreach(checkWorker)
        assert(cancelledIds.get() == Seq(obsoleteStage.id))
        assert(!adaptivePlan.context.stageCache.contains(obsoleteExchange.canonicalized))
      }

      {
        val (adaptivePlan, exchange) = newPlanAndExchange()
        val cancellationEntered = new CountDownLatch(1)
        val releaseCancellation = new CountDownLatch(1)
        val obsoleteStage = TestExchangeQueryStageExec(
          105,
          exchange,
          exchange.canonicalized,
          cancelCallback = Some(() => {
            cancellationEntered.countDown()
            assert(releaseCancellation.await(30, TimeUnit.SECONDS),
              "failed stage cancellation was not released")
            throw new IllegalStateException("test concurrent stage cancellation failed")
          }))
        adaptivePlan.context.stageCache.put(exchange.canonicalized, obsoleteStage)

        val cancelledIds = new AtomicReference[Seq[Int]]()
        val acquiredStage = new AtomicReference[ExchangeQueryStageExec]()
        val cancellationWorker = startWorker("aqe-failed-stage-cancellation") {
          cancelledIds.set(adaptivePlan.invokePrivate(
            cancelObsoleteStages(replacementPlan, Seq(obsoleteStage))))
        }
        var reuseWorker: Option[LifecycleWorker] = None

        try {
          assert(cancellationEntered.await(30, TimeUnit.SECONDS),
            "failing stage cancellation did not start")
          reuseWorker = Some(startWorker("aqe-stage-reuse-after-failed-cancellation") {
            acquiredStage.set(acquireStage(adaptivePlan, exchange))
          })
          eventually(timeout(10.seconds), interval(10.milliseconds)) {
            assert(Set(Thread.State.BLOCKED, Thread.State.WAITING, Thread.State.TIMED_WAITING)
              .contains(reuseWorker.get._1.getState))
            assert(acquiredStage.get() == null)
          }
        } finally {
          releaseCancellation.countDown()
          waitForWorker(cancellationWorker)
          reuseWorker.foreach(waitForWorker)
        }

        checkWorker(cancellationWorker)
        reuseWorker.foreach(checkWorker)
        assert(cancelledIds.get().isEmpty)
        assert(!obsoleteStage.cancelled)
        assert(acquiredStage.get().resultOption.eq(obsoleteStage.resultOption))
        assert(adaptivePlan.context.isSharedStageResult(obsoleteStage.resultOption))
        assert(adaptivePlan.context.stageCache.get(exchange.canonicalized)
          .exists(_ eq obsoleteStage))
      }

      {
        val (adaptivePlan, exchange) = newPlanAndExchange()
        val obsoleteStage = TestExchangeQueryStageExec(
          102,
          exchange,
          exchange.canonicalized,
          cancelFailure = Some(new IllegalStateException("test stage cancellation failed")))
        adaptivePlan.context.stageCache.put(exchange.canonicalized, obsoleteStage)

        val cancelledIds = adaptivePlan.invokePrivate(
          cancelObsoleteStages(replacementPlan, Seq(obsoleteStage)))
        assert(cancelledIds.isEmpty)
        assert(!obsoleteStage.cancelled)
        assert(adaptivePlan.context.stageCache.get(exchange.canonicalized)
          .exists(_ eq obsoleteStage))

        val reusedStage = acquireStage(adaptivePlan, exchange)
        assert(reusedStage.resultOption.eq(obsoleteStage.resultOption))
        assert(adaptivePlan.context.isSharedStageResult(obsoleteStage.resultOption))

        obsoleteStage.error.set(Some(new IllegalStateException("shared stage failed")))
        assert(!adaptivePlan.invokePrivate(ignoreFailedObsoleteStageFailure(obsoleteStage)))
        assert(adaptivePlan.context.stageCache.get(exchange.canonicalized)
          .exists(_ eq obsoleteStage))
      }

      {
        val (adaptivePlan, exchange) = newPlanAndExchange()
        val obsoleteStage = TestExchangeQueryStageExec(
          103,
          exchange,
          exchange.canonicalized,
          cancelFailure = Some(new IllegalStateException("test stage cancellation failed")))
        adaptivePlan.context.stageCache.put(exchange.canonicalized, obsoleteStage)

        val cancelledIds = adaptivePlan.invokePrivate(
          cancelObsoleteStages(replacementPlan, Seq(obsoleteStage)))
        assert(cancelledIds.isEmpty)
        assert(adaptivePlan.context.stageCache.get(exchange.canonicalized)
          .exists(_ eq obsoleteStage))

        obsoleteStage.error.set(Some(new IllegalStateException("obsolete stage failed")))
        assert(adaptivePlan.invokePrivate(ignoreFailedObsoleteStageFailure(obsoleteStage)))
        assert(!adaptivePlan.context.stageCache.contains(exchange.canonicalized))
      }
    }
  }

  test("Scalar subquery") {
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80") {
      val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
        "SELECT * FROM testData join testData2 ON key = a " +
        "where value = (SELECT max(a) from testData3)")
      val smj = findTopLevelSortMergeJoin(plan)
      assert(smj.size == 1)
      val bhj = findTopLevelBroadcastHashJoin(adaptivePlan)
      assert(bhj.size == 1)
      checkNumLocalShuffleReads(adaptivePlan)
    }
  }

  test("Scalar subquery in later stages") {
    // `(value + a) = (SELECT ...)` adds a string to a number, which can fail in ANSI mode, so its
    // copy on the other side of the join, which makes it small enough to broadcast, is only
    // inferred with the legacy configuration.
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.LEGACY_INFER_FAILABLE_FILTERS_FROM_CONSTRAINTS.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80") {
      val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
        "SELECT * FROM testData join testData2 ON key = a " +
        "where (value + a) = (SELECT max(a) from testData3)")
      val smj = findTopLevelSortMergeJoin(plan)
      assert(smj.size == 1)
      val bhj = findTopLevelBroadcastHashJoin(adaptivePlan)
      assert(bhj.size == 1)

      checkNumLocalShuffleReads(adaptivePlan)
    }
  }

  test("multiple joins") {
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80") {
      val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
        """
          |WITH t4 AS (
          |  SELECT * FROM lowercaseData t2 JOIN testData3 t3 ON t2.n = t3.a where t2.n = '1'
          |)
          |SELECT * FROM testData
          |JOIN testData2 t2 ON key = t2.a
          |JOIN t4 ON t2.b = t4.a
          |WHERE value = 1
        """.stripMargin)
      val smj = findTopLevelSortMergeJoin(plan)
      assert(smj.size == 3)
      val bhj = findTopLevelBroadcastHashJoin(adaptivePlan)
      assert(bhj.size == 3)

      // A possible resulting query plan:
      // BroadcastHashJoin
      // +- BroadcastExchange
      //    +- AQEShuffleRead local*
      //       +- ShuffleExchange
      //          +- BroadcastHashJoin
      //             +- BroadcastExchange
      //                +- AQEShuffleRead local*
      //                   +- ShuffleExchange
      //             +- AQEShuffleRead local*
      //                +- ShuffleExchange
      // +- BroadcastHashJoin
      //    +- AQEShuffleRead local*
      //       +- ShuffleExchange
      //    +- BroadcastExchange
      //       +-AQEShuffleRead local*
      //             +- ShuffleExchange

      // After applied the 'OptimizeShuffleWithLocalRead' rule, we can convert all the four
      // shuffle read to local shuffle read in the bottom two 'BroadcastHashJoin'.
      // For the top level 'BroadcastHashJoin', the probe side is not shuffle query stage
      // and the build side shuffle query stage is also converted to local shuffle read.
      checkNumLocalShuffleReads(adaptivePlan)
    }
  }

  test("multiple joins with aggregate") {
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80") {
      val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
        """
          |WITH t4 AS (
          |  SELECT * FROM lowercaseData t2 JOIN (
          |    select a, sum(b) from testData3 group by a
          |  ) t3 ON t2.n = t3.a where t2.n = '1'
          |)
          |SELECT * FROM testData
          |JOIN testData2 t2 ON key = t2.a
          |JOIN t4 ON t2.b = t4.a
          |WHERE value = 1
        """.stripMargin)
      val smj = findTopLevelSortMergeJoin(plan)
      assert(smj.size == 3)
      val bhj = findTopLevelBroadcastHashJoin(adaptivePlan)
      assert(bhj.size == 3)

      // A possible resulting query plan:
      // BroadcastHashJoin
      // +- BroadcastExchange
      //    +- AQEShuffleRead local*
      //       +- ShuffleExchange
      //          +- BroadcastHashJoin
      //             +- BroadcastExchange
      //                +- AQEShuffleRead local*
      //                   +- ShuffleExchange
      //             +- AQEShuffleRead local*
      //                +- ShuffleExchange
      // +- BroadcastHashJoin
      //    +- AQEShuffleRead local*
      //       +- ShuffleExchange
      //    +- BroadcastExchange
      //       +-HashAggregate
      //          +- AQEShuffleRead coalesced
      //             +- ShuffleExchange

      // The shuffle added by Aggregate can't apply local read.
      checkNumLocalShuffleReads(adaptivePlan, 1)
    }
  }

  test("multiple joins with aggregate 2") {
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "500") {
      val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
        """
          |WITH t4 AS (
          |  SELECT * FROM lowercaseData t2 JOIN (
          |    select a, max(b) b from testData2 group by a
          |  ) t3 ON t2.n = t3.b
          |)
          |SELECT * FROM testData
          |JOIN testData2 t2 ON key = t2.a
          |JOIN t4 ON value = t4.a
          |WHERE value = 1
        """.stripMargin)
      val smj = findTopLevelSortMergeJoin(plan)
      assert(smj.size == 3)
      val bhj = findTopLevelBroadcastHashJoin(adaptivePlan)
      assert(bhj.size == 3)

      // A possible resulting query plan:
      // BroadcastHashJoin
      // +- BroadcastExchange
      //    +- AQEShuffleRead local*
      //       +- ShuffleExchange
      //          +- BroadcastHashJoin
      //             +- BroadcastExchange
      //                +- AQEShuffleRead local*
      //                   +- ShuffleExchange
      //             +- AQEShuffleRead local*
      //                +- ShuffleExchange
      // +- BroadcastHashJoin
      //    +- Filter
      //       +- HashAggregate
      //          +- AQEShuffleRead coalesced
      //             +- ShuffleExchange
      //    +- BroadcastExchange
      //       +-AQEShuffleRead local*
      //           +- ShuffleExchange

      // The shuffle added by Aggregate can't apply local read.
      checkNumLocalShuffleReads(adaptivePlan, 1)
    }
  }

  test("Exchange reuse") {
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80") {
      val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
        "SELECT value FROM testData join testData2 ON key = a " +
        "join (SELECT value v from testData join testData3 ON key = a) on value = v")
      val smj = findTopLevelSortMergeJoin(plan)
      assert(smj.size == 3)
      val bhj = findTopLevelBroadcastHashJoin(adaptivePlan)
      assert(bhj.size == 2)
      // There is still a SMJ, and its two shuffles can't apply local read.
      checkNumLocalShuffleReads(adaptivePlan, 2)
      // Even with local shuffle read, the query stage reuse can also work.
      val ex = findReusedExchange(adaptivePlan)
      assert(ex.size == 1)
    }
  }

  test("SPARK-62957: Exchange reuse across table cache query stages") {
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      withTempView("cached") {
        sql("CACHE TABLE cached AS SELECT id % 3 AS k, id % 2 AS v FROM range(0, 6, 1, 2)")
        val (_, plan) = runAdaptiveAndVerifyResult(
          "SELECT l.k, r.k FROM cached l JOIN cached r ON l.k = r.k")
        assert(findReusedExchange(plan).size == 1, plan)
        assert(collect(plan) { case s: TableCacheQueryStageExec => s }.size == 1)

        // Scans of different columns of the same type must not share a shuffle.
        val (_, differentScans) = runAdaptiveAndVerifyResult(
          "SELECT l.k, r.v FROM cached l JOIN cached r ON l.k = r.v")
        assert(findReusedExchange(differentScans).isEmpty, differentScans)

        // Scans of the same columns with different predicates must not share a shuffle.
        val (_, differentFilters) = runAdaptiveAndVerifyResult(
          "SELECT l.k, l.v, r.k, r.v FROM cached l JOIN cached r ON l.k = r.k " +
            "WHERE l.v = 0 AND r.v = 1")
        assert(findReusedExchange(differentFilters).isEmpty, differentFilters)
      }
    }
  }

  private def checkCacheBuildJobs(query: String, tables: String*): SparkPlan = {
    val cacheBuilders = tables.map { table =>
      spark.sharedState.cacheManager.lookupCachedData(spark.table(table))
        .get.cachedRepresentation.cacheBuilder
    }
    cacheBuilders.foreach(b => assert(!b.isCachedColumnBuffersLoaded))
    val cacheBuildJobs = cacheBuilders.map { builder =>
      builder.cachedColumnBuffers.id -> new AtomicInteger()
    }.toMap
    assert(cacheBuildJobs.size == tables.size)

    val listener = new SparkListener {
      override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
        // Only count jobs whose result stage targets the cache RDD itself.
        for {
          stage <- jobStart.stageInfos if stage.shuffleDepId.isEmpty
          rdd <- stage.rddInfos.headOption
          count <- cacheBuildJobs.get(rdd.id)
        } count.incrementAndGet()
      }
    }
    spark.sparkContext.addSparkListener(listener)
    try {
      val (_, plan) = runAdaptiveAndVerifyResult(query)
      cacheBuildJobs.foreach { case (id, count) =>
        assert(count.get() == 1, s"Expected one cache build job for RDD $id")
      }
      cacheBuilders.foreach(b => assert(b.isCachedColumnBuffersLoaded))
      plan
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
  }

  test("SPARK-63168: Share the cache build across lazy table cache query stages") {
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      def checkQuery(query: String, expectReuse: Boolean): Unit = withTempView("cached") {
        sql("CACHE LAZY TABLE cached AS SELECT id % 3 AS k, id % 2 AS v FROM range(0, 6, 1, 2)")
        val plan = checkCacheBuildJobs(query, "cached")
        val cacheStages = collect(plan) { case s: TableCacheQueryStageExec => s }
        assert(cacheStages.size == (if (expectReuse) 1 else 2), plan)
        assert(findReusedExchange(plan).size == (if (expectReuse) 1 else 0), plan)
      }

      // SPARK-62957: Only identical scans can also share the exchange.
      checkQuery("SELECT l.k, r.k FROM cached l JOIN cached r ON l.k = r.k", expectReuse = true)
      checkQuery("SELECT l.k, r.v FROM cached l JOIN cached r ON l.k = r.v", expectReuse = false)
    }
  }

  test("SPARK-63168: Build distinct lazy table caches in separate jobs") {
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      withTempView("t1", "t2") {
        sql("CACHE LAZY TABLE t1 AS SELECT id % 3 AS k FROM range(0, 6, 1, 2)")
        sql("CACHE LAZY TABLE t2 AS SELECT id % 2 AS k FROM range(0, 4, 1, 2)")
        checkCacheBuildJobs("SELECT t1.k, t2.k FROM t1 JOIN t2 ON t1.k = t2.k", "t1", "t2")
      }
    }
  }

  test("Exchange reuse with subqueries") {
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80") {
      val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
        "SELECT a FROM testData join testData2 ON key = a " +
        "where value = (SELECT max(a) from testData join testData2 ON key = a)")
      val smj = findTopLevelSortMergeJoin(plan)
      assert(smj.size == 1)
      val bhj = findTopLevelBroadcastHashJoin(adaptivePlan)
      assert(bhj.size == 1)
      checkNumLocalShuffleReads(adaptivePlan)
      // Even with local shuffle read, the query stage reuse can also work.
      val ex = findReusedExchange(adaptivePlan)
      assert(ex.size == 1)
    }
  }

  test("Exchange reuse across subqueries") {
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80",
        SQLConf.SUBQUERY_REUSE_ENABLED.key -> "false") {
      val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
        "SELECT a FROM testData join testData2 ON key = a " +
        "where value >= (SELECT max(a) from testData join testData2 ON key = a) " +
        "and a <= (SELECT max(a) from testData join testData2 ON key = a)")
      val smj = findTopLevelSortMergeJoin(plan)
      assert(smj.size == 1)
      val bhj = findTopLevelBroadcastHashJoin(adaptivePlan)
      assert(bhj.size == 1)
      checkNumLocalShuffleReads(adaptivePlan)
      // Even with local shuffle read, the query stage reuse can also work.
      val ex = findReusedExchange(adaptivePlan)
      assert(ex.nonEmpty)
      val sub = findReusedSubquery(adaptivePlan)
      assert(sub.isEmpty)
    }
  }

  test("Subquery reuse") {
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80") {
      val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
        "SELECT a FROM testData join testData2 ON key = a " +
        "where value >= (SELECT max(a) from testData join testData2 ON key = a) " +
        "and a <= (SELECT max(a) from testData join testData2 ON key = a)")
      val smj = findTopLevelSortMergeJoin(plan)
      assert(smj.size == 1)
      val bhj = findTopLevelBroadcastHashJoin(adaptivePlan)
      assert(bhj.size == 1)
      checkNumLocalShuffleReads(adaptivePlan)
      // Even with local shuffle read, the query stage reuse can also work.
      val ex = findReusedExchange(adaptivePlan)
      assert(ex.isEmpty)
      val sub = findReusedSubquery(adaptivePlan)
      assert(sub.nonEmpty)
    }
  }

  test("Broadcast exchange reuse across subqueries") {
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "20000000",
        SQLConf.SUBQUERY_REUSE_ENABLED.key -> "false") {
      val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
        "SELECT a FROM testData join testData2 ON key = a " +
        "where value >= (" +
        "SELECT /*+ broadcast(testData2) */ max(key) from testData join testData2 ON key = a) " +
        "and a <= (" +
        "SELECT /*+ broadcast(testData2) */ max(value) from testData join testData2 ON key = a)")
      val smj = findTopLevelSortMergeJoin(plan)
      assert(smj.size == 1)
      val bhj = findTopLevelBroadcastHashJoin(adaptivePlan)
      assert(bhj.size == 1)
      checkNumLocalShuffleReads(adaptivePlan)
      // Even with local shuffle read, the query stage reuse can also work.
      val ex = findReusedExchange(adaptivePlan)
      assert(ex.nonEmpty)
      assert(ex.head.child.isInstanceOf[BroadcastExchangeExec])
      val sub = findReusedSubquery(adaptivePlan)
      assert(sub.isEmpty)
    }
  }

  test("Union/Except/Intersect queries") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      runAdaptiveAndVerifyResult(
        """
          |SELECT * FROM testData
          |EXCEPT
          |SELECT * FROM testData2
          |UNION ALL
          |SELECT * FROM testData
          |INTERSECT ALL
          |SELECT * FROM testData2
        """.stripMargin)
    }
  }

  test("Subquery de-correlation in Union queries") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      withTempView("a", "b") {
        Seq("a" -> 2, "b" -> 1).toDF("id", "num").createTempView("a")
        Seq("a" -> 2, "b" -> 1).toDF("id", "num").createTempView("b")

        runAdaptiveAndVerifyResult(
          """
            |SELECT id,num,source FROM (
            |  SELECT id, num, 'a' as source FROM a
            |  UNION ALL
            |  SELECT id, num, 'b' as source FROM b
            |) AS c WHERE c.id IN (SELECT id FROM b WHERE num = 2)
          """.stripMargin)
      }
    }
  }

  test("Avoid plan change if cost is greater") {
    val origPlan = sql("SELECT * FROM testData " +
      "join testData2 t2 ON key = t2.a " +
      "join testData2 t3 on t2.a = t3.a where t2.b = 1").queryExecution.executedPlan

    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80",
      SQLConf.BROADCAST_HASH_JOIN_OUTPUT_PARTITIONING_EXPAND_LIMIT.key -> "0") {
      val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
        "SELECT * FROM testData " +
          "join testData2 t2 ON key = t2.a " +
          "join testData2 t3 on t2.a = t3.a where t2.b = 1")
      val smj = findTopLevelSortMergeJoin(plan)
      assert(smj.size == 2)
      val smj2 = findTopLevelSortMergeJoin(adaptivePlan)
      assert(smj2.size == 2, origPlan.toString)
    }
  }

  test("Change merge join to broadcast join without local shuffle read") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.LOCAL_SHUFFLE_READER_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "40") {
      val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
        """
          |SELECT * FROM testData t1 join testData2 t2
          |ON t1.key = t2.a join testData3 t3 on t2.a = t3.a
          |where t1.value = 1
        """.stripMargin
      )
      val smj = findTopLevelSortMergeJoin(plan)
      assert(smj.size == 2)
      val bhj = findTopLevelBroadcastHashJoin(adaptivePlan)
      assert(bhj.size == 1)
      // There is still a SMJ, and its two shuffles can't apply local read.
      checkNumLocalShuffleReads(adaptivePlan, 2)
    }
  }

  test("Avoid changing merge join to broadcast join if too many empty partitions on build plan") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.NON_EMPTY_PARTITION_RATIO_FOR_BROADCAST_JOIN.key -> "0.5") {
      // `testData` is small enough to be broadcast but has empty partition ratio over the config.
      withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80") {
        val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
          "SELECT * FROM testData join testData2 ON key = a where value = '1'")
        val smj = findTopLevelSortMergeJoin(plan)
        assert(smj.size == 1)
        val bhj = findTopLevelBroadcastHashJoin(adaptivePlan)
        assert(bhj.isEmpty)
      }
      // It is still possible to broadcast `testData2`.
      withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "2000") {
        val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
          "SELECT * FROM testData join testData2 ON key = a where value = '1'")
        val smj = findTopLevelSortMergeJoin(plan)
        assert(smj.size == 1)
        val bhj = findTopLevelBroadcastHashJoin(adaptivePlan)
        assert(bhj.size == 1)
        assert(bhj.head.buildSide == BuildRight)
      }
    }
  }
  test("SPARK-37753: Allow changing outer join to broadcast join even if too many empty" +
    " partitions on broadcast side") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.NON_EMPTY_PARTITION_RATIO_FOR_BROADCAST_JOIN.key -> "0.5") {
      // `testData` is small enough to be broadcast but has empty partition ratio over the config.
      withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80") {
        val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
          "SELECT * FROM (select * from testData where value = '1') td" +
            " right outer join testData2 ON key = a")
        val smj = findTopLevelSortMergeJoin(plan)
        assert(smj.size == 1)
        val bhj = findTopLevelBroadcastHashJoin(adaptivePlan)
        assert(bhj.size == 1)
      }
    }
  }

  test("SPARK-37753: Inhibit broadcast in left outer join when there are many empty" +
    " partitions on outer/left side") {
    // if the right side is completed first and the left side is still being executed,
    // the right side does not know whether there are many empty partitions on the left side,
    // so there is no demote, and then the right side is broadcast in the planning stage.
    // so apply `slow_udf` to delay right side to avoid unit test failure.
    withUserDefinedFunction("slow_udf" -> true) {
      spark.udf.register("slow_udf", (x: Int) => {
        Thread.sleep(300)
        x
      })

      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.NON_EMPTY_PARTITION_RATIO_FOR_BROADCAST_JOIN.key -> "0.5") {
        // `testData` is small enough to be broadcast but has empty partition ratio over the config.
        withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "200") {
          val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
            "SELECT * FROM (select * from testData where value = '1') td" +
              " left outer join (select slow_udf(a) as a, b from testData2) as td2" +
              " ON td.key = td2.a")
          val smj = findTopLevelSortMergeJoin(plan)
          assert(smj.size == 1)
          val bhj = findTopLevelBroadcastHashJoin(adaptivePlan)
          assert(bhj.isEmpty)
        }
      }
    }
  }

  test("SPARK-29906: AQE should not introduce extra shuffle for outermost limit") {
    var numStages = 0
    val listener = new SparkListener {
      override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
        numStages = jobStart.stageInfos.length
      }
    }
    try {
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
        spark.sparkContext.addSparkListener(listener)
        spark.range(0, 100, 1, numPartitions = 10).take(1)
        spark.sparkContext.listenerBus.waitUntilEmpty()
        // Should be only one stage since there is no shuffle.
        assert(numStages == 1)
      }
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
  }

  test("SPARK-30524: Do not optimize skew join if introduce additional shuffle") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.SKEW_JOIN_SKEWED_PARTITION_THRESHOLD.key -> "100",
      SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "100") {
      withTempView("skewData1", "skewData2") {
        spark
          .range(0, 1000, 1, 10)
          .selectExpr("id % 3 as key1", "id as value1")
          .createOrReplaceTempView("skewData1")
        spark
          .range(0, 1000, 1, 10)
          .selectExpr("id % 1 as key2", "id as value2")
          .createOrReplaceTempView("skewData2")

        def checkSkewJoin(query: String, optimizeSkewJoin: Boolean): Unit = {
          val (_, innerAdaptivePlan) = runAdaptiveAndVerifyResult(query)
          val innerSmj = findTopLevelSortMergeJoin(innerAdaptivePlan)
          assert(innerSmj.size == 1 && innerSmj.head.isSkewJoin == optimizeSkewJoin)
        }

        checkSkewJoin(
          "SELECT key1 FROM skewData1 JOIN skewData2 ON key1 = key2", true)
        // Additional shuffle introduced, so disable the "OptimizeSkewedJoin" optimization
        checkSkewJoin(
          "SELECT key1 FROM skewData1 JOIN skewData2 ON key1 = key2 GROUP BY key1", false)
      }
    }
  }

  test("SPARK-60458: skip only the skewed join whose split the plan cannot take") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.SKEW_JOIN_SKEWED_PARTITION_THRESHOLD.key -> "100",
      SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "100") {
      withTempView("skewData1", "skewData2") {
        spark
          .range(0, 1000, 1, 10)
          .selectExpr("id % 3 as key1", "id as value1")
          .createOrReplaceTempView("skewData1")
        spark
          .range(0, 1000, 1, 10)
          .selectExpr("id % 1 as key2", "id as value2")
          .createOrReplaceTempView("skewData2")

        val query =
          """
            |SELECT key1, count(*) FROM skewData1 JOIN skewData2 ON key1 = key2 GROUP BY key1
            |UNION ALL
            |SELECT key1, 1 FROM skewData1 JOIN skewData2 ON key1 = key2
            |""".stripMargin

        // The aggregate above the first join needs its input on `key1`, which the split breaks.
        // The second join feeds the union directly, so its split breaks nothing: it is kept.
        val (_, adaptivePlan) = runAdaptiveAndVerifyResult(query)

        // key2 is always 0, so only the 334 rows of key1 = 0 join, each against all 1000 rows of
        // the other side: the aggregated branch collapses them into one row, the other keeps one
        // row per joined row.
        val rows = sql(query).collect()
        assert(rows.length == 334001)
        assert(rows.count(_ == Row(0L, 334000L)) == 1)
        assert(rows.count(_ == Row(0L, 1L)) == 334000)

        val rejectedJoins = collect(adaptivePlan) {
          case agg: BaseAggregateExec => findTopLevelSortMergeJoin(agg)
        }.flatten.distinct
        assert(rejectedJoins.size == 1, adaptivePlan.toString)
        val rejected = rejectedJoins.head
        assert(!rejected.isSkewJoin)
        // The rejected join does not lose partition coalescing to the kept split.
        val rejectedReads = collect(rejected) { case r: AQEShuffleReadExec => r }
        assert(rejectedReads.size == 2 && rejectedReads.forall(_.hasCoalescedPartition),
          adaptivePlan.toString)

        val keptJoins = findTopLevelSortMergeJoin(adaptivePlan).filterNot(_ eq rejected)
        assert(keptJoins.size == 1, adaptivePlan.toString)
        assert(keptJoins.head.isSkewJoin)
        assert(collect(keptJoins.head) {
          case r: AQEShuffleReadExec => r
        }.exists(_.hasSkewedPartition))
        assert(ValidateRequirements.validate(adaptivePlan))

        // Turning the fallback off gives the plan back to the all-or-nothing path.
        withSQLConf(SQLConf.SKEW_JOIN_PER_JOIN_FALLBACK_ENABLED.key -> "false") {
          val (_, withoutFallback) = runAdaptiveAndVerifyResult(query)
          val joins = findTopLevelSortMergeJoin(withoutFallback)
          assert(joins.size == 2 && joins.forall(!_.isSkewJoin), withoutFallback.toString)
        }
      }
    }
  }

  test("SPARK-61296: skew join handling does not split an ordered limit shuffle") {
    // The synthetic statistics mark the query stages as materialized: `ShuffleStage` only matches
    // a stage with map statistics, and the stages here are never run.
    val child = spark.range(0, 80, 1, 8).queryExecution.executedPlan
    def stage(shuffleOrigin: ShuffleOrigin): ShuffleQueryStageExec = {
      val exchange = ShuffleExchangeExec(SinglePartition, child, shuffleOrigin)
      val queryStage = ShuffleQueryStageExec(0, exchange, exchange.canonicalized)
      queryStage.resultOption.set(Some(new MapOutputStatistics(0, Array(1L))))
      queryStage
    }
    val shuffleStage = OptimizeSkewedJoin(EnsureRequirements()).ShuffleStage.unapply _
    assert(shuffleStage(stage(ENSURE_REQUIREMENTS)).isDefined)
    assert(shuffleStage(stage(ORDERED_LIMIT)).isEmpty)
  }

  test("SPARK-60458: keep the layout a union passes through") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.SKEW_JOIN_SKEWED_PARTITION_THRESHOLD.key -> "100",
      SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "100") {
      withTempView("skewData1", "skewData2") {
        spark
          .range(0, 1000, 1, 10)
          .selectExpr("id % 3 as key1", "id as value1")
          .createOrReplaceTempView("skewData1")
        spark
          .range(0, 1000, 1, 10)
          .selectExpr("id % 1 as key2", "id as value2")
          .createOrReplaceTempView("skewData2")

        def splitJoins(query: String): Seq[SortMergeJoinExec] = {
          val (_, adaptivePlan) = runAdaptiveAndVerifyResult(query)
          assert(ValidateRequirements.validate(adaptivePlan))
          val joins = findTopLevelSortMergeJoin(adaptivePlan)
          assert(joins.size == 2, adaptivePlan.toString)
          joins
        }

        val union =
          """
            |SELECT key1 AS k, value1 AS v FROM skewData1 JOIN skewData2 ON key1 = key2
            |UNION ALL
            |SELECT key1 AS k, value1 AS v FROM skewData1 JOIN skewData2 ON key1 = key2
            |""".stripMargin
        val windowedQuery =
          s"SELECT k, rank() OVER (PARTITION BY k ORDER BY v) FROM ($union) u"

        // Both branches report the join's hash layout, so the union claims it and the window above
        // depends on it: a split takes the claim away from both branches. The all-at-once attempt
        // rejects this plan too; this arm pins that the per-join fallback keeps no split the claim
        // cannot take, and the arm below that the same splits are kept when nothing reads the
        // claim.
        val windowed = splitJoins(windowedQuery)
        assert(windowed.forall(j => !j.isSkewJoin))
        // Each branch holds the 334000 joined rows of key1 = 0, so across the union every v of
        // 0, 3, ..., 999 appears 2000 times and shares its rank with its duplicates.
        val windowedRows = sql(windowedQuery).collect()
        assert(windowedRows.length == 668000)
        assert(windowedRows.forall(_.getLong(0) == 0L))
        assert(windowedRows.groupBy(_.getInt(1)).view.mapValues(_.length).toMap ==
          (1 to 666001 by 2000).map(_ -> 2000).toMap)

        // Nothing above reads the union's layout, so the same splits break nothing and are kept.
        val plain = splitJoins(union)
        assert(plain.forall(_.isSkewJoin))
        val plainRows = sql(union).collect()
        assert(plainRows.length == 668000)
        assert(plainRows.groupBy(_.getLong(1)).view.mapValues(_.length).toMap ==
          (0L until 1000L by 3).map(_ -> 2000).toMap)
      }
    }
  }

  test("SPARK-60458: split a join nested in a broadcast join's build side") {
    // A broadcast-hash join constrains only its streamed side, so another candidate can sit in
    // its build side. Replacing the outer join must keep the inner split instead of dropping the
    // outer one and carrying the original build subtree.
    val k1 = AttributeReference("k1", IntegerType)()
    val k2 = AttributeReference("k2", IntegerType)()
    val innerJoin = SortMergeJoinExec(
      Seq(k1), Seq(k2), Inner, None,
      LocalTableScanExec(Seq(k1), Nil, None),
      LocalTableScanExec(Seq(k2), Nil, None))
    val bhj = BroadcastHashJoinExec(
      Seq(k2), Seq(k2), Inner, BuildRight, None,
      LocalTableScanExec(Seq(k2), Nil, None),
      BroadcastExchangeExec(HashedRelationBroadcastMode(Seq(k2)), innerJoin))
    val rule = OptimizeSkewedJoin(EnsureRequirements())

    val result = rule.applySkewJoins(bhj, Seq(
      SkewJoinCandidate(innerJoin, innerJoin.copy(isSkewJoin = true)),
      SkewJoinCandidate(bhj, bhj.copy(isSkewJoin = true))))

    assert(result.isInstanceOf[BroadcastHashJoinExec])
    assert(result.asInstanceOf[BroadcastHashJoinExec].isSkewJoin)
    val innerJoins = findTopLevelSortMergeJoin(result)
    assert(innerJoins.size == 1 && innerJoins.head.isSkewJoin)
  }

  test("SPARK-58099: Remove local sort dangling below the shuffle added by skew join") {
    // A ShuffledHashJoin feeding a SortMergeJoin in the same stage. When the SHJ is skewed and
    // skew-join optimization is force-applied, an extra shuffle is inserted between the two joins.
    // The local sort that used to feed the SMJ is then left dangling right below that new shuffle,
    // computed in the wrong stage for nothing. `RemoveRedundantSorts` should strip it.

    // Collect local sorts sitting directly below a shuffle. In the final plan the sort may be
    // wrapped in a WholeStageCodegenExec, so unwrap it before matching.
    def collectDanglingSorts(plan: SparkPlan): Seq[SortExec] = {
      def unwrap(p: SparkPlan): SparkPlan = p match {
        case w: WholeStageCodegenExec => unwrap(w.child)
        case other => other
      }
      collect(plan) {
        case sh: ShuffleExchangeLike if unwrap(sh.child).isInstanceOf[SortExec] &&
          !unwrap(sh.child).asInstanceOf[SortExec].global =>
          unwrap(sh.child).asInstanceOf[SortExec]
      }
    }

    def runQuery(): SparkPlan = {
      val q =
        """
          |SELECT /*+ SHUFFLE_HASH(skewData2), MERGE(data3) */ skewData1.key1
          |FROM skewData1 JOIN skewData2 ON skewData1.key1 = skewData2.key2 - 100
          |JOIN data3 ON skewData1.key1 = data3.key3 - 200
          |""".stripMargin
      val (_, adaptivePlan) = runAdaptiveAndVerifyResult(q)
      adaptivePlan
    }

    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.ADAPTIVE_FORCE_OPTIMIZE_SKEWED_JOIN.key -> "true",
      SQLConf.SKEW_JOIN_SKEWED_PARTITION_THRESHOLD.key -> "100",
      SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "100",
      SQLConf.SHUFFLE_PARTITIONS.key -> "10",
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false") {
      withTempView("skewData1", "skewData2", "data3") {
        spark.range(0, 300, 1, 10)
          .selectExpr("id % 3 as key1", "id as value1").createOrReplaceTempView("skewData1")
        spark.range(0, 300, 1, 10)
          .selectExpr("(id % 3) + 100 as key2", "id as value2")
          .createOrReplaceTempView("skewData2")
        spark.range(0, 300, 1, 10)
          .selectExpr("(id % 3) + 200 as key3", "id as value3")
          .createOrReplaceTempView("data3")

        // Both joins should be optimized as skew joins so that the extra shuffle is introduced.
        val disabledPlan = withSQLConf(SQLConf.REMOVE_REDUNDANT_SORTS_ENABLED.key -> "false") {
          runQuery()
        }
        assert(collect(disabledPlan) { case j: ShuffledHashJoinExec => j }.exists(_.isSkewJoin))
        assert(collect(disabledPlan) { case j: SortMergeJoinExec => j }.exists(_.isSkewJoin))
        // Without the rule, a local sort dangles right below the shuffle added on top of the SHJ.
        assert(collectDanglingSorts(disabledPlan).nonEmpty)

        val enabledPlan = withSQLConf(SQLConf.REMOVE_REDUNDANT_SORTS_ENABLED.key -> "true") {
          runQuery()
        }
        assert(collect(enabledPlan) { case j: ShuffledHashJoinExec => j }.exists(_.isSkewJoin))
        assert(collect(enabledPlan) { case j: SortMergeJoinExec => j }.exists(_.isSkewJoin))
        // With the rule, the dangling local sort below the shuffle is removed.
        assert(collectDanglingSorts(enabledPlan).isEmpty)
      }
    }
  }

  test("SPARK-29544: adaptive skew join with different join types") {
    Seq("SHUFFLE_MERGE", "SHUFFLE_HASH").foreach { joinHint =>
      def getJoinNode(plan: SparkPlan): Seq[ShuffledJoin] = if (joinHint == "SHUFFLE_MERGE") {
        findTopLevelSortMergeJoin(plan)
      } else {
        findTopLevelShuffledHashJoin(plan)
      }
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1",
        SQLConf.SHUFFLE_PARTITIONS.key -> "100",
        SQLConf.SKEW_JOIN_SKEWED_PARTITION_THRESHOLD.key -> "800",
        SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "800",
        SQLConf.SCALAR_SUBQUERY_USE_SINGLE_JOIN.key -> "true") {
        withTempView("skewData1", "skewData2", "skewData3") {
          spark
            .range(0, 1000, 1, 10)
            .select(
              when($"id" < 250, 249)
                .when($"id" >= 750, 1000)
                .otherwise($"id").as("key1"),
              $"id" as "value1")
            .createOrReplaceTempView("skewData1")
          spark
            .range(0, 1000, 1, 10)
            .select(
              when($"id" < 250, 249)
                .otherwise($"id").as("key2"),
              $"id" as "value2")
            .createOrReplaceTempView("skewData2")
          // one row per key, as a left single join errors on a second match
          spark
            .range(0, 1000, 1, 10)
            .select($"id" as "key3", $"id" as "value3")
            .createOrReplaceTempView("skewData3")

          def checkSkewJoin(
              joins: Seq[ShuffledJoin],
              leftSkewNum: Int,
              rightSkewNum: Int): Unit = {
            assert(joins.size == 1 && joins.head.isSkewJoin)
            assert(joins.head.left.collect {
              case r: AQEShuffleReadExec => r
            }.head.partitionSpecs.collect {
              case p: PartialReducerPartitionSpec => p.reducerIndex
            }.distinct.length == leftSkewNum)
            assert(joins.head.right.collect {
              case r: AQEShuffleReadExec => r
            }.head.partitionSpecs.collect {
              case p: PartialReducerPartitionSpec => p.reducerIndex
            }.distinct.length == rightSkewNum)
          }

          // skewed inner join optimization
          val (_, innerAdaptivePlan) = runAdaptiveAndVerifyResult(
            s"SELECT /*+ $joinHint(skewData1) */ * FROM skewData1 " +
              "JOIN skewData2 ON key1 = key2")
          val inner = getJoinNode(innerAdaptivePlan)
          checkSkewJoin(inner, 2, 1)

          // skewed left outer join optimization
          val (_, leftAdaptivePlan) = runAdaptiveAndVerifyResult(
            s"SELECT /*+ $joinHint(skewData2) */ * FROM skewData1 " +
              "LEFT OUTER JOIN skewData2 ON key1 = key2")
          val leftJoin = getJoinNode(leftAdaptivePlan)
          checkSkewJoin(leftJoin, 2, 0)

          // skewed right outer join optimization
          val (_, rightAdaptivePlan) = runAdaptiveAndVerifyResult(
            s"SELECT /*+ $joinHint(skewData1) */ * FROM skewData1 " +
              "RIGHT OUTER JOIN skewData2 ON key1 = key2")
          val rightJoin = getJoinNode(rightAdaptivePlan)
          checkSkewJoin(rightJoin, 0, 1)

          // skewed existence join optimization, splitting the left side like a left outer join
          val (_, existenceAdaptivePlan) = runAdaptiveAndVerifyResult(
            s"SELECT * FROM skewData1 WHERE EXISTS (SELECT /*+ $joinHint(skewData2) */ 1 " +
              "FROM skewData2 WHERE key1 = key2) OR value1 < 0")
          val existenceJoin = getJoinNode(existenceAdaptivePlan)
          assert(existenceJoin.head.joinType.isInstanceOf[ExistenceJoin])
          checkSkewJoin(existenceJoin, 2, 0)

          // skewed left single join optimization, hash join only as it cannot sort-merge
          if (joinHint == "SHUFFLE_HASH") {
            val (_, singleAdaptivePlan) = runAdaptiveAndVerifyResult(
              s"SELECT key1, value1, (SELECT /*+ $joinHint(skewData3) */ value3 " +
                "FROM skewData3 WHERE key3 = key1) FROM skewData1")
            val singleJoin = getJoinNode(singleAdaptivePlan)
            assert(singleJoin.head.joinType == LeftSingle)
            checkSkewJoin(singleJoin, 2, 0)
          }
        }
      }
    }
  }

  test("SPARK-30291: AQE should catch the exceptions when doing materialize") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      withTable("bucketed_table") {
        val df1 =
          (0 until 50).map(i => (i % 5, i % 13, i.toString)).toDF("i", "j", "k").as("df1")
        df1.write.format("parquet").bucketBy(8, "i").saveAsTable("bucketed_table")
        val warehouseFilePath = new URI(spark.sessionState.conf.warehousePath).getPath
        val tableDir = new File(warehouseFilePath, "bucketed_table")
        Utils.deleteRecursively(tableDir)
        df1.write.parquet(tableDir.getAbsolutePath)

        val aggregated = spark.table("bucketed_table").groupBy("i").count()
        val error = intercept[SparkException] {
          aggregated.count()
        }
        assert(error.getCondition === "INVALID_BUCKET_FILE")
        assert(error.getMessage contains "Invalid bucket file")
      }
    }
  }

  test("SPARK-47148: AQE should avoid to submit shuffle job on cancellation") {
    def createJoinedDF(): DataFrame = {
      // Use subquery expression containing `slow_udf` to delay the submission of shuffle jobs.
      val df = sql("SELECT id, (SELECT slow_udf() FROM range(2)) FROM range(5)")
      val df2 = sql("SELECT id FROM range(10)").coalesce(2)
      val df3 = sql("SELECT id, (SELECT slow_udf() FROM range(2)) FROM range(15) WHERE id > 2")
      df.join(df2, Seq("id")).join(df3, Seq("id"))
    }

    withUserDefinedFunction("slow_udf" -> true) {
      // `slow_udf` sits in scalar subqueries on the `df`/`df3` shuffle stages to delay their
      // submission, so that the `df2` coalesce stage (which has no subquery) submits its shuffle
      // job and fails with "coalesce test error" first, while the two delayed stages are still
      // sleeping and thus get cancelled before submission. The test asserts exactly that ordering.
      // A short delay makes this timing-dependent: under a loaded CI runner the coalesce stage's
      // map task can be slow enough that a delayed stage is submitted, or the coalesce stage is
      // itself cancelled, before "coalesce test error" is thrown -- making the error disappear from
      // the failure chain and flaking the test. Use a generous sleep so the coalesce stage reliably
      // wins the race; the per-test timeout is 20 minutes, so this adds no meaningful cost.
      spark.udf.register("slow_udf", () => {
        Thread.sleep(15000)
        1
      })

      try {
        spark.experimental.extraStrategies = TestProblematicCoalesceStrategy :: Nil
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
          val joined = createJoinedDF()

          val error = intercept[SparkException] {
            joined.collect()
          }
          val errMsgList = (error :: error.getCause :: error.getSuppressed.toList)
            .filter(e => e != null && e.getMessage != null)
            .map(_.getMessage)

          assert(errMsgList.exists(_.contains("coalesce test error")),
            s"""
               |The error message should contain 'coalesce test error', but got:
               |${errMsgList.mkString("======\n", "\n", "\n======")}
               |""".stripMargin)
          val adaptivePlan = joined.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]

          // All QueryStages should be based on ShuffleQueryStageExec
          val shuffleQueryStageExecs = collect(adaptivePlan) {
            case sqse: ShuffleQueryStageExec => sqse
          }
          assert(shuffleQueryStageExecs.length == 3, s"Physical Plan should include " +
            s"3 ShuffleQueryStages. Physical Plan: $adaptivePlan")
          // First ShuffleQueryStage is cancelled before shuffle job is submitted.
          assert(shuffleQueryStageExecs(0).shuffle.futureAction.get.isEmpty)
          // Second ShuffleQueryStage has submitted the shuffle job but it failed.
          assert(shuffleQueryStageExecs(1).shuffle.futureAction.get.isDefined,
            "Materialization should be started but it is failed.")
          // Third ShuffleQueryStage is cancelled before shuffle job is submitted.
          assert(shuffleQueryStageExecs(2).shuffle.futureAction.get.isEmpty)
        }
      } finally {
        spark.experimental.extraStrategies = Nil
        // `slow_udf` runs inside scalar-subquery jobs on the `df`/`df3` shuffle stages. These jobs
        // are submitted asynchronously and run to completion (they are not the cancelled stages),
        // so each `slow_udf` invocation sleeps the full 15s while holding one of the test session's
        // task slots (`local[2]`) -- and a task can even start running only after this test body
        // has already returned. `QueryTest.withTempDir` runs a task drain (`waitForTasksToFinish`,
        // a 10s `numRunningTasks <= 0` wait) after each test, so a later `withTempDir` test
        // scheduled within that window would see these leftover tasks still occupying slots and
        // time out its drain. Wait here, within this test's own scope, for those jobs to finish so
        // they cannot bleed into a sibling test. We poll `getActiveJobIds` (not `numRunningTasks`):
        // the subquery jobs are already submitted when this block runs even though their tasks may
        // not have started yet, so a running-task count can race ahead and return early, whereas
        // the job stays active until it completes. The timeout outlasts the 15s sleep.
        eventually(timeout(60.seconds), interval(500.milliseconds)) {
          assert(spark.sparkContext.statusTracker.getActiveJobIds().isEmpty,
            "slow_udf scalar-subquery jobs are still running")
        }
      }
    }
  }

  test("SPARK-30403: AQE should handle InSubquery") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.DECORRELATE_PREDICATE_SUBQUERIES_IN_JOIN_CONDITION.key -> "false") {
      runAdaptiveAndVerifyResult("SELECT * FROM testData LEFT OUTER join testData2" +
        " ON key = a  AND key NOT IN (select a from testData3) where value = '1'"
      )
    }
  }

  test("force apply AQE") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_EXECUTION_FORCE_APPLY.key -> "true") {
      val plan = sql("SELECT * FROM testData").queryExecution.executedPlan
      assert(plan.isInstanceOf[AdaptiveSparkPlanExec])
    }
  }

  test("SPARK-30719: do not log warning if intentionally skip AQE") {
    val testAppender = new LogAppender("aqe logging warning test when skip")
    withLogAppender(testAppender) {
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
        val plan = sql("SELECT * FROM testData").queryExecution.executedPlan
        assert(!plan.isInstanceOf[AdaptiveSparkPlanExec])
      }
    }
    assert(!testAppender.loggingEvents
      .exists(msg => msg.getMessage.getFormattedMessage.contains(
        s"${SQLConf.ADAPTIVE_EXECUTION_ENABLED.key} is" +
        s" enabled but is not supported for")))
  }

  test("test log level") {
    def verifyLog(expectedLevel: Level): Unit = {
      val logAppender = new LogAppender("adaptive execution")
      logAppender.setThreshold(expectedLevel)
      withLogAppender(
        logAppender,
        loggerNames = Seq(AdaptiveSparkPlanExec.getClass.getName.dropRight(1)),
        level = Some(Level.TRACE)) {
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80") {
          sql("SELECT * FROM testData join testData2 ON key = a where value = '1'").collect()
        }
      }
      Seq("Plan changed", "Final plan").foreach { msg =>
        assert(
          logAppender.loggingEvents.exists { event =>
            event.getMessage.getFormattedMessage.contains(msg) && event.getLevel == expectedLevel
          })
      }
    }

    // Verify default log level
    verifyLog(Level.DEBUG)

    // Verify custom log level
    val levels = Seq(
      "TRACE" -> Level.TRACE,
      "trace" -> Level.TRACE,
      "DEBUG" -> Level.DEBUG,
      "debug" -> Level.DEBUG,
      "INFO" -> Level.INFO,
      "info" -> Level.INFO,
      "WARN" -> Level.WARN,
      "warn" -> Level.WARN,
      "ERROR" -> Level.ERROR,
      "error" -> Level.ERROR,
      "deBUG" -> Level.DEBUG)

    levels.foreach { level =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_LOG_LEVEL.key -> level._1) {
        verifyLog(level._2)
      }
    }
  }

  test("aqe in stateless streaming query") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_EXECUTION_FORCE_APPLY.key -> "true") {
      withTempView("test") {
        val input = MemoryStream[Int]
        val stream = input.toDF().select(col("value"), (col("value") * 3) as "three")

        // join a table with a stream
        val joined = spark.table("testData").join(stream, Seq("value")).where("three > 40")
        val query = joined.writeStream.format("memory").queryName("test").start()
        input.addData(1, 10, 20, 40, 50)
        try {
          query.processAllAvailable()
        } finally {
          query.stop()
        }

        // aqe should be enabled in a stateless streaming query
        val plan = query.asInstanceOf[StreamingQueryWrapper]
          .streamingQuery.lastExecution.executedPlan
        val ret = plan.find {
          case _: AdaptiveSparkPlanExec | _: QueryStageExec => true
          case _ => false
        }
        assert(ret.nonEmpty,
          s"expected AQE to take effect but can't find AQE node, plan: $plan")
        // aqe config should still be enabled
        assert(query.sparkSession.sessionState.conf.adaptiveExecutionEnabled)
      }
    }
  }

  test("no aqe in stateless streaming query if stateless streaming config is disabled") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_EXECUTION_FORCE_APPLY.key -> "true",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED_IN_STATELESS_STREAMING.key -> "false") {
      withTempView("test") {
        val input = MemoryStream[Int]
        val stream = input.toDF().select(col("value"), (col("value") * 3) as "three")

        // join a table with a stream
        val joined = spark.table("testData").join(stream, Seq("value")).where("three > 40")
        val query = joined.writeStream.format("memory").queryName("test").start()
        input.addData(1, 10, 20, 40, 50)
        try {
          query.processAllAvailable()
        } finally {
          query.stop()
        }

        // aqe should not be enabled in a stateless streaming query
        val plan = query.asInstanceOf[StreamingQueryWrapper]
          .streamingQuery.lastExecution.executedPlan
        val ret = plan.find {
          case _: AdaptiveSparkPlanExec | _: QueryStageExec => true
          case _ => false
        }
        assert(ret.isEmpty,
          s"expected AQE to not in effect but AQE node exists, plan: $plan")
      }
    }
  }

  test("no aqe in stateful streaming query - aggregation") {
    testNoAqeInStatefulStreamingQuery(OutputMode.Update()) { input =>
      val stream = input.toDF().select(col("value"), (col("value") * 3) as "three")
      stream.groupBy("value").agg(sum("three"))
    }
  }

  test("no aqe in stateful streaming query - deduplication") {
    testNoAqeInStatefulStreamingQuery(OutputMode.Append()) { input =>
      val stream = input.toDF().select(col("value"), (col("value") * 3) as "three")
      stream.dropDuplicates("value", "three")
    }
  }

  test("no aqe in stateful streaming query - stream-stream join") {
    testNoAqeInStatefulStreamingQuery(OutputMode.Append()) { input =>
      val inputDf = input.toDF()
      val stream1 = inputDf.select(col("value") as "left", (col("value") * 2) as "two")
      val stream2 = inputDf.select(col("value") as "right", (col("value") * 3) as "three")

      stream1.join(stream2, expr("left = right"))
    }
  }

  test("no aqe in stateful streaming query - transformWithState") {
    class RunningCountStatefulProcessorInt
      extends StatefulProcessor[Int, Int, (Int, Long)] {

      import implicits._
      @transient protected var _countState: ValueState[Long] = _

      override def init(
          outputMode: OutputMode,
          timeMode: TimeMode): Unit = {
        _countState = getHandle.getValueState[Long]("countState", TTLConfig.NONE)
      }

      override def handleInputRows(
          key: Int,
          inputRows: Iterator[Int],
          timerValues: TimerValues): Iterator[(Int, Long)] = {
        val count = Option(_countState.get()).getOrElse(0L) + 1

        if (count == 3) {
          _countState.clear()
          Iterator.empty
        } else {
          _countState.update(count)
          Iterator((key, count))
        }
      }
    }

    testNoAqeInStatefulStreamingQuery(OutputMode.Append()) { input =>
      input.toDS()
        .groupByKey(x => x)
        .transformWithState(new RunningCountStatefulProcessorInt,
          TimeMode.None(),
          OutputMode.Append()
        ).toDF()
    }
  }

  private def testNoAqeInStatefulStreamingQuery(
      outputMode: OutputMode)(fn: MemoryStream[Int] => DataFrame): Unit = {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_EXECUTION_FORCE_APPLY.key -> "true",
      SQLConf.STATE_STORE_PROVIDER_CLASS.key -> classOf[RocksDBStateStoreProvider].getName) {

      val input = MemoryStream[Int]

      val df = fn(input)
      val query = df.writeStream.format("noop").outputMode(outputMode).start()
      input.addData(1, 2, 3, 4, 5)
      try {
        query.processAllAvailable()
      } finally {
        query.stop()
      }

      // aqe should not be enabled in a stateful streaming query
      val plan = query.asInstanceOf[StreamingQueryWrapper]
        .streamingQuery.lastExecution.executedPlan
      val ret = plan.find {
        case _: AdaptiveSparkPlanExec | _: QueryStageExec => true
        case _ => false
      }
      assert(ret.isEmpty)
    }
  }

  test("tree string output") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      val df = sql("SELECT * FROM testData join testData2 ON key = a where value = '1'")
      val planBefore = df.queryExecution.executedPlan
      assert(!planBefore.toString.contains("== Current Plan =="))
      assert(!planBefore.toString.contains("== Initial Plan =="))
      df.collect()
      val planAfter = df.queryExecution.executedPlan
      assert(planAfter.toString.contains("== Final Plan =="))
      assert(planAfter.toString.contains("== Initial Plan =="))
    }
  }

  test("SPARK-31384: avoid NPE in OptimizeSkewedJoin when there's 0 partition plan") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      withTempView("t2") {
        // create DataFrame with 0 partition
        spark.createDataFrame(sparkContext.emptyRDD[Row], new StructType().add("b", IntegerType))
          .createOrReplaceTempView("t2")
        // should run successfully without NPE
        runAdaptiveAndVerifyResult("SELECT * FROM testData2 t1 left semi join t2 ON t1.a=t2.b")
      }
    }
  }

  test("SPARK-34682: AQEShuffleReadExec operating on canonicalized plan") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      val (_, adaptivePlan) = runAdaptiveAndVerifyResult(
        "SELECT key FROM testData GROUP BY key")
      val reads = collect(adaptivePlan) {
        case r: AQEShuffleReadExec => r
      }
      assert(reads.length == 1)
      val read = reads.head
      val c = read.canonicalized.asInstanceOf[AQEShuffleReadExec]
      // we can't just call execute() because that has separate checks for canonicalized plans
      checkError(
        exception = intercept[SparkException] {
          val doExecute = PrivateMethod[Unit](Symbol("doExecute"))
          c.invokePrivate(doExecute())
        },
        condition = "INTERNAL_ERROR",
        parameters = Map("message" -> "operating on canonicalized plan"))
    }
  }

  test("metrics of the shuffle read") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      val (_, adaptivePlan) = runAdaptiveAndVerifyResult(
        "SELECT key FROM testData GROUP BY key")
      val reads = collect(adaptivePlan) {
        case r: AQEShuffleReadExec => r
      }
      assert(reads.length == 1)
      val read = reads.head
      assert(!read.isLocalRead)
      assert(!read.hasSkewedPartition)
      assert(read.hasCoalescedPartition)
      assert(read.metrics.keys.toSeq.sorted == Seq(
        "numCoalescedPartitions", "numEmptyPartitions", "numPartitions", "partitionDataSize"))
      assert(read.metrics("numCoalescedPartitions").value == 1)
      assert(read.metrics("numPartitions").value == read.partitionSpecs.length)
      assert(read.metrics("partitionDataSize").value > 0)

      withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80") {
        val (_, adaptivePlan) = runAdaptiveAndVerifyResult(
          "SELECT * FROM testData join testData2 ON key = a where value = '1'")
        val join = collect(adaptivePlan) {
          case j: BroadcastHashJoinExec => j
        }.head
        assert(join.buildSide == BuildLeft)

        val reads = collect(join.right) {
          case r: AQEShuffleReadExec => r
        }
        assert(reads.length == 1)
        val read = reads.head
        assert(read.isLocalRead)
        assert(read.metrics.keys.toSeq == Seq("numPartitions", "numEmptyPartitions"))
        assert(read.metrics("numPartitions").value == read.partitionSpecs.length)
      }

      withSQLConf(
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.SHUFFLE_PARTITIONS.key -> "100",
        SQLConf.SKEW_JOIN_SKEWED_PARTITION_THRESHOLD.key -> "800",
        SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "900") {
        withTempView("skewData1", "skewData2") {
          spark
            .range(0, 1000, 1, 10)
            .select(
              when($"id" < 250, 249)
                .when($"id" >= 750, 1000)
                .otherwise($"id").as("key1"),
              $"id" as "value1")
            .createOrReplaceTempView("skewData1")
          spark
            .range(0, 1000, 1, 10)
            .select(
              when($"id" < 250, 249)
                .otherwise($"id").as("key2"),
              $"id" as "value2")
            .createOrReplaceTempView("skewData2")
          val (_, adaptivePlan) = runAdaptiveAndVerifyResult(
            "SELECT * FROM skewData1 join skewData2 ON key1 = key2")
          val reads = collect(adaptivePlan) {
            case r: AQEShuffleReadExec => r
          }
          reads.foreach { read =>
            assert(!read.isLocalRead)
            assert(read.hasCoalescedPartition)
            assert(read.hasSkewedPartition)
            assert(read.metrics.contains("numSkewedPartitions"))
          }
          assert(reads(0).metrics("numSkewedPartitions").value == 2)
          assert(reads(0).metrics("numSkewedSplits").value == 11)
          assert(reads(1).metrics("numSkewedPartitions").value == 1)
          assert(reads(1).metrics("numSkewedSplits").value == 9)
        }
      }
    }
  }

  test("control a plan explain mode in listeners via SQLConf") {

    def checkPlanDescription(mode: String, expected: Seq[String]): Unit = {
      var checkDone = false
      val listener = new SparkListener {
        override def onOtherEvent(event: SparkListenerEvent): Unit = {
          event match {
            case SparkListenerSQLAdaptiveExecutionUpdate(_, planDescription, _) =>
              assert(expected.forall(planDescription.contains))
              checkDone = true
            case _ => // ignore other events
          }
        }
      }
      spark.sparkContext.addSparkListener(listener)
      withSQLConf(SQLConf.UI_EXPLAIN_MODE.key -> mode,
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80") {
        val dfAdaptive = sql("SELECT * FROM testData JOIN testData2 ON key = a WHERE value = '1'")
        try {
          checkAnswer(dfAdaptive, Row(1, "1", 1, 1) :: Row(1, "1", 1, 2) :: Nil)
          spark.sparkContext.listenerBus.waitUntilEmpty()
          assert(checkDone)
        } finally {
          spark.sparkContext.removeSparkListener(listener)
        }
      }
    }

    Seq(("simple", Seq("== Physical Plan ==")),
        ("extended", Seq("== Parsed Logical Plan ==", "== Analyzed Logical Plan ==",
          "== Optimized Logical Plan ==", "== Physical Plan ==")),
        ("codegen", Seq("WholeStageCodegen subtrees")),
        ("cost", Seq("== Optimized Logical Plan ==", "Statistics(sizeInBytes")),
        ("formatted", Seq("== Physical Plan ==", "Output", "Arguments")),
        ("none", Seq(SQLExecution.NO_PLAN_DESCRIPTION))).foreach {
      case (mode, expected) =>
        checkPlanDescription(mode, expected)
    }
  }

  test("SPARK-30953: InsertAdaptiveSparkPlan should apply AQE on child plan of v2 write commands") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_EXECUTION_FORCE_APPLY.key -> "true") {
      var plan: SparkPlan = null
      val listener = new QueryExecutionListener {
        override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
          plan = qe.executedPlan
        }
        override def onFailure(
          funcName: String, qe: QueryExecution, exception: Exception): Unit = {}
      }
      spark.listenerManager.register(listener)
      withTable("t1") {
        val format = classOf[NoopDataSource].getName
        Seq((0, 1)).toDF("x", "y").write.format(format).mode("overwrite").save()

        sparkContext.listenerBus.waitUntilEmpty()
        assert(plan.isInstanceOf[V2TableWriteExec])
        assert(plan.asInstanceOf[V2TableWriteExec].child.isInstanceOf[AdaptiveSparkPlanExec])

        spark.listenerManager.unregister(listener)
      }
    }
  }

  test("SPARK-37287: apply AQE on child plan of a v1 write command") {
    Seq(true, false).foreach { enabled =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_FORCE_APPLY.key -> "true",
        SQLConf.PLANNED_WRITE_ENABLED.key -> enabled.toString) {
        withTable("t1") {
          var checkDone = false
          val listener = new SparkListener {
            override def onOtherEvent(event: SparkListenerEvent): Unit = {
              event match {
                case SparkListenerSQLAdaptiveExecutionUpdate(_, _, planInfo) =>
                  if (enabled) {
                    assert(planInfo.nodeName == "AdaptiveSparkPlan")
                    assert(planInfo.children.size == 1)
                    assert(planInfo.children.head.nodeName == "ResultQueryStage")
                    assert(planInfo.children.head.children.size == 1)
                    assert(planInfo.children.head.children.head.nodeName ==
                      "Execute InsertIntoHadoopFsRelationCommand")
                  } else {
                    assert(planInfo.nodeName == "Execute InsertIntoHadoopFsRelationCommand")
                  }
                  checkDone = true
                case _ => // ignore other events
              }
            }
          }
          spark.sparkContext.addSparkListener(listener)
          try {
            sql("CREATE TABLE t1 USING parquet AS SELECT 1 col").collect()
            spark.sparkContext.listenerBus.waitUntilEmpty()
            assert(checkDone)
          } finally {
            spark.sparkContext.removeSparkListener(listener)
          }
        }
      }
    }
  }

  test("AQE should set active session during execution") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      val df = spark.range(10).select(sum($"id"))
      assert(df.queryExecution.executedPlan.isInstanceOf[AdaptiveSparkPlanExec])
      SparkSession.setActiveSession(null)
      checkAnswer(df, Seq(Row(45)))
      SparkSession.setActiveSession(spark) // recover the active session.
    }
  }

  test("No deadlock in UI update") {
    object TestStrategy extends Strategy {
      def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
        case _: Aggregate =>
          withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
            SQLConf.ADAPTIVE_EXECUTION_FORCE_APPLY.key -> "true") {
            spark.range(5).rdd
          }
          Nil
        case _ => Nil
      }
    }

    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_EXECUTION_FORCE_APPLY.key -> "true") {
      try {
        spark.experimental.extraStrategies = TestStrategy :: Nil
        val df = spark.range(10).groupBy($"id").count()
        df.collect()
      } finally {
        spark.experimental.extraStrategies = Nil
      }
    }
  }

  test("SPARK-31658: SQL UI should show write commands") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_EXECUTION_FORCE_APPLY.key -> "true") {
      withTable("t1") {
        var commands: Seq[SparkPlanInfo] = Seq.empty
        val listener = new SparkListener {
          override def onOtherEvent(event: SparkListenerEvent): Unit = {
            event match {
              case start: SparkListenerSQLExecutionStart =>
                commands = commands ++ Seq(start.sparkPlanInfo)
              case _ => // ignore other events
            }
          }
        }
        spark.sparkContext.addSparkListener(listener)
        try {
          sql("CREATE TABLE t1 USING parquet AS SELECT 1 col").collect()
          spark.sparkContext.listenerBus.waitUntilEmpty()
          assert(commands.size == 3)
          assert(commands.head.nodeName == "Execute CreateDataSourceTableAsSelectCommand")
          assert(commands(1).nodeName == "AdaptiveSparkPlan")
          assert(commands(1).children.size == 1)
          assert(commands(1).children.head.nodeName == "Execute InsertIntoHadoopFsRelationCommand")
          assert(commands(2).nodeName == "CommandResult")
        } finally {
          spark.sparkContext.removeSparkListener(listener)
        }
      }
    }
  }

  test("SPARK-31220, SPARK-32056: repartition by expression with AQE") {
    Seq(true, false).foreach { enableAQE =>
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> enableAQE.toString,
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
        SQLConf.COALESCE_PARTITIONS_INITIAL_PARTITION_NUM.key -> "10",
        SQLConf.SHUFFLE_PARTITIONS.key -> "10") {

        val df1 = spark.range(10).repartition($"id")
        val df2 = spark.range(10).repartition($"id" + 1)

        val partitionsNum1 = df1.rdd.collectPartitions().length
        val partitionsNum2 = df2.rdd.collectPartitions().length

        if (enableAQE) {
          assert(partitionsNum1 < 10)
          assert(partitionsNum2 < 10)

          checkInitialPartitionNum(df1, 10)
          checkInitialPartitionNum(df2, 10)
        } else {
          assert(partitionsNum1 === 10)
          assert(partitionsNum2 === 10)
        }


        // Don't coalesce partitions if the number of partitions is specified.
        val df3 = spark.range(10).repartition(10, $"id")
        val df4 = spark.range(10).repartition(10)
        assert(df3.rdd.collectPartitions().length == 10)
        assert(df4.rdd.collectPartitions().length == 10)
      }
    }
  }

  test("SPARK-31220, SPARK-32056: repartition by range with AQE") {
    Seq(true, false).foreach { enableAQE =>
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> enableAQE.toString,
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
        SQLConf.COALESCE_PARTITIONS_INITIAL_PARTITION_NUM.key -> "10",
        SQLConf.SHUFFLE_PARTITIONS.key -> "10") {

        val df1 = spark.range(10).toDF().repartitionByRange($"id".asc)
        val df2 = spark.range(10).toDF().repartitionByRange(($"id" + 1).asc)

        val partitionsNum1 = df1.rdd.collectPartitions().length
        val partitionsNum2 = df2.rdd.collectPartitions().length

        if (enableAQE) {
          assert(partitionsNum1 < 10)
          assert(partitionsNum2 < 10)

          checkInitialPartitionNum(df1, 10)
          checkInitialPartitionNum(df2, 10)
        } else {
          assert(partitionsNum1 === 10)
          assert(partitionsNum2 === 10)
        }

        // Don't coalesce partitions if the number of partitions is specified.
        val df3 = spark.range(10).repartitionByRange(10, $"id".asc)
        assert(df3.rdd.collectPartitions().length == 10)
      }
    }
  }

  test("SPARK-31220, SPARK-32056: repartition using sql and hint with AQE") {
    Seq(true, false).foreach { enableAQE =>
      withTempView("test") {
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> enableAQE.toString,
          SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
          SQLConf.COALESCE_PARTITIONS_INITIAL_PARTITION_NUM.key -> "10",
          SQLConf.SHUFFLE_PARTITIONS.key -> "10") {

          spark.range(10).toDF().createTempView("test")

          val df1 = spark.sql("SELECT /*+ REPARTITION(id) */ * from test")
          val df2 = spark.sql("SELECT /*+ REPARTITION_BY_RANGE(id) */ * from test")
          val df3 = spark.sql("SELECT * from test DISTRIBUTE BY id")
          val df4 = spark.sql("SELECT * from test CLUSTER BY id")

          val partitionsNum1 = df1.rdd.collectPartitions().length
          val partitionsNum2 = df2.rdd.collectPartitions().length
          val partitionsNum3 = df3.rdd.collectPartitions().length
          val partitionsNum4 = df4.rdd.collectPartitions().length

          if (enableAQE) {
            assert(partitionsNum1 < 10)
            assert(partitionsNum2 < 10)
            assert(partitionsNum3 < 10)
            assert(partitionsNum4 < 10)

            checkInitialPartitionNum(df1, 10)
            checkInitialPartitionNum(df2, 10)
            checkInitialPartitionNum(df3, 10)
            checkInitialPartitionNum(df4, 10)
          } else {
            assert(partitionsNum1 === 10)
            assert(partitionsNum2 === 10)
            assert(partitionsNum3 === 10)
            assert(partitionsNum4 === 10)
          }

          // Don't coalesce partitions if the number of partitions is specified.
          val df5 = spark.sql("SELECT /*+ REPARTITION(10, id) */ * from test")
          val df6 = spark.sql("SELECT /*+ REPARTITION_BY_RANGE(10, id) */ * from test")
          assert(df5.rdd.collectPartitions().length == 10)
          assert(df6.rdd.collectPartitions().length == 10)
        }
      }
    }
  }

  test("SPARK-32573: Eliminate NAAJ when BuildSide is HashedRelationWithAllNullKeys") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> Long.MaxValue.toString) {
      val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
        "SELECT * FROM testData2 t1 WHERE t1.b NOT IN (SELECT b FROM testData3)")
      val bhj = findTopLevelBroadcastHashJoin(plan)
      assert(bhj.size == 1)
      val join = findTopLevelBaseJoin(adaptivePlan)
      assert(join.isEmpty)
      checkNumLocalShuffleReads(adaptivePlan)
    }
  }

  test("LogicalQueryStageStrategy keeps hashed broadcast modes separate") {
    val left = LocalRelation(AttributeReference("l", IntegerType)())
    val right = LocalRelation(AttributeReference("r", IntegerType)())

    def broadcastStage(plan: LocalRelation, isNullAware: Boolean): LogicalQueryStage = {
      val scan = LocalTableScanExec(plan.output, Nil, None)
      val exchange = BroadcastExchangeExec(
        HashedRelationBroadcastMode(plan.output, isNullAware), scan)
      LogicalQueryStage(plan, BroadcastQueryStageExec(0, exchange, exchange))
    }

    val equiJoin = Join(
      broadcastStage(left, isNullAware = false),
      right,
      Inner,
      Some(EqualTo(left.output.head, right.output.head)),
      JoinHint.NONE)
    assert(LogicalQueryStageStrategy(equiJoin).head.isInstanceOf[BroadcastHashJoinExec])

    val equiJoinWithNullAwareStage = equiJoin.copy(
      left = broadcastStage(left, isNullAware = true))
    assert(LogicalQueryStageStrategy(equiJoinWithNullAwareStage).isEmpty)

    val naajCondition = Or(
      EqualTo(left.output.head, right.output.head),
      IsNull(EqualTo(left.output.head, right.output.head)))
    val nullAwareAntiJoin = Join(
      left,
      broadcastStage(right, isNullAware = true),
      LeftAnti,
      Some(naajCondition),
      JoinHint.NONE)
    val naaj = LogicalQueryStageStrategy(nullAwareAntiJoin).head
      .asInstanceOf[BroadcastHashJoinExec]
    assert(naaj.isNullAwareAntiJoin)

    val nullAwareAntiJoinWithRegularStage = nullAwareAntiJoin.copy(
      right = broadcastStage(right, isNullAware = false))
    assert(LogicalQueryStageStrategy(nullAwareAntiJoinWithRegularStage).isEmpty)
  }

  test("LogicalQueryStageStrategy reuses a range broadcast only for the same keys") {
    val leftAttr = AttributeReference("a", IntegerType)()
    val lo = AttributeReference("lo", IntegerType)()
    val hi = AttributeReference("hi", IntegerType)()
    val left = LocalRelation(leftAttr)
    val right = LocalRelation(lo, hi)
    val cond = LessThan(leftAttr, lo)

    def stage(mode: RangeRelationBroadcastMode): LogicalQueryStage = {
      val scan = LocalTableScanExec(right.output, Nil, None)
      val exchange = BroadcastExchangeExec(mode, scan)
      LogicalQueryStage(right, BroadcastQueryStageExec(0, exchange, exchange))
    }

    def modeFor(buildKey: AttributeReference): RangeRelationBroadcastMode = {
      val bound: Expression = BindReferences.bindReference(buildKey, right.output)
      RangeRelationBroadcastMode(Seq(bound), PointIndexKind)
    }

    withSQLConf(SQLConf.BROADCAST_RANGE_JOIN_ENABLED.key -> "true") {
      val join = Join(left, stage(modeFor(lo)), Inner, Some(cond), JoinHint.NONE)
      val planned = LogicalQueryStageStrategy(join).head.asInstanceOf[BroadcastRangeJoinExec]
      assert(planned.rightKeys.head.semanticEquals(lo))
      assert(planned.buildSide == BuildRight)

      val mismatched = join.copy(right = stage(modeFor(hi)))
      assert(LogicalQueryStageStrategy(mismatched).isEmpty)

      val boundLo: Expression = BindReferences.bindReference(lo, right.output)
      val wrongKindMode = RangeRelationBroadcastMode(Seq(boundLo), IntervalIndexKind)
      val mismatchedKind = join.copy(right = stage(wrongKindMode))
      assert(LogicalQueryStageStrategy(mismatchedKind).isEmpty)
    }
  }

  test("LogicalQueryStageStrategy reuses a left-side range broadcast only for the same keys") {
    // Mirror of the right-stage test above: BuildLeft reuse (inner with a left stage,
    // or right outer) must keep matching against the left keys and refuse a mismatched
    // mode or an unsupported join type over that stage.
    val leftLo = AttributeReference("lo", IntegerType)()
    val leftHi = AttributeReference("hi", IntegerType)()
    val rightAttr = AttributeReference("a", IntegerType)()
    val left = LocalRelation(leftLo, leftHi)
    val right = LocalRelation(rightAttr)
    val cond = LessThan(rightAttr, leftLo)

    def stage(mode: RangeRelationBroadcastMode): LogicalQueryStage = {
      val scan = LocalTableScanExec(left.output, Nil, None)
      val exchange = BroadcastExchangeExec(mode, scan)
      LogicalQueryStage(left, BroadcastQueryStageExec(0, exchange, exchange))
    }

    def modeFor(buildKey: AttributeReference): RangeRelationBroadcastMode = {
      val bound: Expression = BindReferences.bindReference(buildKey, left.output)
      RangeRelationBroadcastMode(Seq(bound), PointIndexKind)
    }

    withSQLConf(SQLConf.BROADCAST_RANGE_JOIN_ENABLED.key -> "true") {
      val join = Join(stage(modeFor(leftLo)), right, Inner, Some(cond), JoinHint.NONE)
      val planned = LogicalQueryStageStrategy(join).head.asInstanceOf[BroadcastRangeJoinExec]
      assert(planned.leftKeys.head.semanticEquals(leftLo))
      assert(planned.buildSide == BuildLeft)

      val mismatched = join.copy(left = stage(modeFor(leftHi)))
      assert(LogicalQueryStageStrategy(mismatched).isEmpty)

      val boundLo: Expression = BindReferences.bindReference(leftLo, left.output)
      val wrongKindMode = RangeRelationBroadcastMode(Seq(boundLo), IntervalIndexKind)
      val mismatchedKind = join.copy(left = stage(wrongKindMode))
      assert(LogicalQueryStageStrategy(mismatchedKind).isEmpty)

      // Left outer never builds the left side, so a left stage must not be reused.
      val leftOuter = Join(stage(modeFor(leftLo)), right, LeftOuter, Some(cond), JoinHint.NONE)
      assert(LogicalQueryStageStrategy(leftOuter).isEmpty)
    }
  }

  test("LogicalQueryStageStrategy binds range broadcast keys to the physical stage output, " +
      "not the logical query stage output") {
    // The mode's bound key is an ordinal against the exchange input, which puts
    // `hi` before `lo` here (ordinal 1). The `LogicalQueryStage` wraps the original
    // `right` fragment, whose output puts `lo` first (ordinal 0): the stage and the
    // logical fragment it replaces can disagree on column order after AQE re-plans.
    // Binding buildKeys against that logical order would fail to reproduce the mode
    // and lose the range join, so the check binds against `bqs.output`, keeping the
    // ordinals on the order the broadcast was actually keyed on.
    val leftAttr = AttributeReference("a", IntegerType)()
    val lo = AttributeReference("lo", IntegerType)()
    val hi = AttributeReference("hi", IntegerType)()
    val left = LocalRelation(leftAttr)
    val right = LocalRelation(lo, hi)
    val cond = LessThan(leftAttr, lo)

    val physicalOutput = Seq(hi, lo)
    val bound: Expression = BindReferences.bindReference(lo, physicalOutput)
    val mode = RangeRelationBroadcastMode(Seq(bound), PointIndexKind)
    val scan = LocalTableScanExec(physicalOutput, Nil, None)
    val exchange = BroadcastExchangeExec(mode, scan)
    val bqs = BroadcastQueryStageExec(0, exchange, exchange)
    assert(bqs.output == physicalOutput)

    val join = Join(left, LogicalQueryStage(right, bqs), Inner, Some(cond), JoinHint.NONE)
    withSQLConf(SQLConf.BROADCAST_RANGE_JOIN_ENABLED.key -> "true") {
      val planned = LogicalQueryStageStrategy(join).head.asInstanceOf[BroadcastRangeJoinExec]
      assert(planned.rightKeys.head.semanticEquals(lo))
    }
  }

  test("range broadcast satisfies its distribution after AQE changes nullability") {
    // The exchange was built when lo was non-nullable. AQE rewrites the stage
    // output to nullable. Reuse must still satisfy BroadcastDistribution: the
    // strategy and EnsureRequirements have to agree on key identity.
    val leftAttr = AttributeReference("a", IntegerType)()
    val lo = AttributeReference("lo", IntegerType, nullable = false)()
    val loNullable = lo.withNullability(true)
    val left = LocalRelation(leftAttr)
    val right = LocalRelation(loNullable)
    val cond = LessThan(leftAttr, loNullable)
    val built: Expression = BindReferences.bindReference(lo, Seq(lo))
    val mode = RangeRelationBroadcastMode(Seq(built), PointIndexKind)
    val scan = LocalTableScanExec(right.output, Nil, None)
    val exchange = BroadcastExchangeExec(mode, scan)
    val stage = BroadcastQueryStageExec(0, exchange, exchange)
    val planned = withSQLConf(SQLConf.BROADCAST_RANGE_JOIN_ENABLED.key -> "true") {
      LogicalQueryStageStrategy(
        Join(left, LogicalQueryStage(right, stage), Inner, Some(cond), JoinHint.NONE))
        .head.asInstanceOf[BroadcastRangeJoinExec]
        .copy(right = stage)
    }

    assert(planned.buildSide == BuildRight)
    assert(stage.outputPartitioning.satisfies(planned.requiredChildDistribution(1)))
  }

  test("ValidateSparkPlan accepts a range-join broadcast stage only on the build side") {
    val leftAttr = AttributeReference("a", IntegerType)()
    val lo = AttributeReference("lo", IntegerType)()
    val left = LocalRelation(leftAttr)
    val right = LocalRelation(lo)
    val cond = LessThan(leftAttr, lo)
    val bound: Expression = BindReferences.bindReference(lo, right.output)
    val mode = RangeRelationBroadcastMode(Seq(bound), PointIndexKind)
    val scan = LocalTableScanExec(right.output, Nil, None)
    val exchange = BroadcastExchangeExec(mode, scan)
    val stage = BroadcastQueryStageExec(0, exchange, exchange)
    // planLater leaves a placeholder. Put the real broadcast stage on the build side,
    // which is what AQE replanning produces.
    val planned = withSQLConf(SQLConf.BROADCAST_RANGE_JOIN_ENABLED.key -> "true") {
      LogicalQueryStageStrategy(
        Join(left, LogicalQueryStage(right, stage), Inner, Some(cond), JoinHint.NONE))
        .head.asInstanceOf[BroadcastRangeJoinExec]
        .copy(right = stage)
    }

    ValidateSparkPlan(planned)

    // The same stage on the probe side is not a legal broadcast join.
    intercept[InvalidAQEPlanException[_]] {
      ValidateSparkPlan(planned.copy(buildSide = BuildLeft))
    }
  }

  test("SPARK-32717: AQEOptimizer should respect excludedRules configuration") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> Long.MaxValue.toString,
      // This test is a copy of test(SPARK-32573), in order to test the configuration
      // `spark.sql.adaptive.optimizer.excludedRules` works as expect.
      SQLConf.ADAPTIVE_OPTIMIZER_EXCLUDED_RULES.key -> AQEPropagateEmptyRelation.ruleName) {
      val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
        "SELECT * FROM testData2 t1 WHERE t1.b NOT IN (SELECT b FROM testData3)")
      val bhj = findTopLevelBroadcastHashJoin(plan)
      assert(bhj.size == 1)
      val join = findTopLevelBaseJoin(adaptivePlan)
      // this is different compares to test(SPARK-32573) due to the rule
      // `EliminateUnnecessaryJoin` has been excluded.
      assert(join.nonEmpty)
      checkNumLocalShuffleReads(adaptivePlan)
    }
  }

  test("SPARK-32649: Eliminate inner and semi join to empty relation") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80") {
      Seq(
        // inner join (small table at right side)
        "SELECT * FROM testData t1 join testData3 t2 ON t1.key = t2.a WHERE t2.b = 1",
        // inner join (small table at left side)
        "SELECT * FROM testData3 t1 join testData t2 ON t1.a = t2.key WHERE t1.b = 1",
        // left semi join
        "SELECT * FROM testData t1 left semi join testData3 t2 ON t1.key = t2.a AND t2.b = 1"
      ).foreach(query => {
        val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(query)
        val smj = findTopLevelSortMergeJoin(plan)
        assert(smj.size == 1)
        val join = findTopLevelBaseJoin(adaptivePlan)
        assert(join.isEmpty)
        checkNumLocalShuffleReads(adaptivePlan)
      })
    }
  }

  test("SPARK-34533: Eliminate left anti join to empty relation") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      Seq(
        // broadcast non-empty right side
        ("SELECT /*+ broadcast(testData3) */ * FROM testData LEFT ANTI JOIN testData3", true),
        // broadcast empty right side
        ("SELECT /*+ broadcast(emptyTestData) */ * FROM testData LEFT ANTI JOIN emptyTestData",
          true),
        // broadcast left side
        ("SELECT /*+ broadcast(testData) */ * FROM testData LEFT ANTI JOIN testData3", false)
      ).foreach { case (query, isEliminated) =>
        val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(query)
        assert(findTopLevelBaseJoin(plan).size == 1)
        assert(findTopLevelBaseJoin(adaptivePlan).isEmpty == isEliminated)
      }
    }
  }

  test("SPARK-34781: Eliminate left semi/anti join to its left side") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      Seq(
        // left semi join and non-empty right side
        ("SELECT * FROM testData LEFT SEMI JOIN testData3", true),
        // left semi join, non-empty right side and non-empty join condition
        ("SELECT * FROM testData t1 LEFT SEMI JOIN testData3 t2 ON t1.key = t2.a", false),
        // left anti join and empty right side
        ("SELECT * FROM testData LEFT ANTI JOIN emptyTestData", true),
        // left anti join, empty right side and non-empty join condition
        ("SELECT * FROM testData t1 LEFT ANTI JOIN emptyTestData t2 ON t1.key = t2.key", true)
      ).foreach { case (query, isEliminated) =>
        val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(query)
        assert(findTopLevelBaseJoin(plan).size == 1)
        assert(findTopLevelBaseJoin(adaptivePlan).isEmpty == isEliminated)
      }
    }
  }

  test("SPARK-35455: Unify empty relation optimization between normal and AQE optimizer " +
    "- single join") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      Seq(
        // left semi join and empty left side
        ("SELECT * FROM (SELECT * FROM testData WHERE value = '0')t1 LEFT SEMI JOIN " +
          "testData2 t2 ON t1.key = t2.a", true),
        // left anti join and empty left side
        ("SELECT * FROM (SELECT * FROM testData WHERE value = '0')t1 LEFT ANTI JOIN " +
          "testData2 t2 ON t1.key = t2.a", true),
        // left outer join and empty left side
        ("SELECT * FROM (SELECT * FROM testData WHERE key = 0)t1 LEFT JOIN testData2 t2 ON " +
          "t1.key = t2.a", true),
        // left outer join and non-empty left side
        ("SELECT * FROM testData t1 LEFT JOIN testData2 t2 ON " +
          "t1.key = t2.a", false),
        // right outer join and empty right side
        ("SELECT * FROM testData t1 RIGHT JOIN (SELECT * FROM testData2 WHERE b = 0)t2 ON " +
          "t1.key = t2.a", true),
        // right outer join and non-empty right side
        ("SELECT * FROM testData t1 RIGHT JOIN testData2 t2 ON " +
          "t1.key = t2.a", false),
        // full outer join and both side empty
        ("SELECT * FROM (SELECT * FROM testData WHERE key = 0)t1 FULL JOIN " +
          "(SELECT * FROM testData2 WHERE b = 0)t2 ON t1.key = t2.a", true),
        // full outer join and left side empty right side non-empty
        ("SELECT * FROM (SELECT * FROM testData WHERE key = 0)t1 FULL JOIN " +
          "testData2 t2 ON t1.key = t2.a", true)
      ).foreach { case (query, isEliminated) =>
        val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(query)
        assert(findTopLevelBaseJoin(plan).size == 1)
        assert(findTopLevelBaseJoin(adaptivePlan).isEmpty == isEliminated, adaptivePlan)
      }
    }
  }

  test("SPARK-35455: Unify empty relation optimization between normal and AQE optimizer " +
    "- multi join") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      Seq(
        """
         |SELECT * FROM testData t1
         | JOIN (SELECT * FROM testData2 WHERE b = 0) t2 ON t1.key = t2.a
         | LEFT JOIN testData2 t3 ON t1.key = t3.a
         |""".stripMargin,
        """
         |SELECT * FROM (SELECT * FROM testData WHERE key = 0) t1
         | LEFT ANTI JOIN testData2 t2
         | FULL JOIN (SELECT * FROM testData2 WHERE b = 0) t3 ON t1.key = t3.a
         |""".stripMargin,
        """
         |SELECT * FROM testData t1
         | LEFT SEMI JOIN (SELECT * FROM testData2 WHERE b = 0)
         | RIGHT JOIN testData2 t3 on t1.key = t3.a
         |""".stripMargin
      ).foreach { query =>
        val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(query)
        assert(findTopLevelBaseJoin(plan).size == 2)
        assert(findTopLevelBaseJoin(adaptivePlan).isEmpty)
      }
    }
  }

  test("SPARK-49460: NPE in EmptyRelationExec.cleanupResources") {
    withTable("t1left", "t1right", "t1empty") {
      spark.sql("create table t1left (a int, b int);")
      spark.sql("insert into t1left values (1, 1), (2,2), (3,3);")
      spark.sql("create table t1right (a int, b int);")
      spark.sql("create table t1empty (a int, b int);")
      spark.sql("insert into t1right values (2,20), (4, 40);")

      spark.sql("""
                  |with leftT as (
                  |  with erp as (
                  |    select
                  |      *
                  |    from
                  |      t1left
                  |      join t1empty on t1left.a = t1empty.a
                  |      join t1right on t1left.a = t1right.a
                  |  )
                  |  SELECT
                  |    CASE
                  |      WHEN COUNT(*) = 0 THEN 4
                  |      ELSE NULL
                  |    END AS a
                  |  FROM
                  |    erp
                  |  HAVING
                  |    COUNT(*) = 0
                  |)
                  |select
                  |  /*+ MERGEJOIN(t1right) */
                  |  *
                  |from
                  |  leftT
                  |  join t1right on leftT.a = t1right.a""".stripMargin).collect()
    }
  }

  test("SPARK-35585: Support propagate empty relation through project/filter") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      val (plan1, adaptivePlan1) = runAdaptiveAndVerifyResult(
        "SELECT key FROM testData WHERE key = 0 ORDER BY key, value")
      assert(findTopLevelSort(plan1).size == 1)
      assert(stripAQEPlan(adaptivePlan1).isInstanceOf[EmptyRelationExec])

      val (plan2, adaptivePlan2) = runAdaptiveAndVerifyResult(
       "SELECT key FROM (SELECT * FROM testData WHERE value = 'no_match' ORDER BY key)" +
         " WHERE key > rand()")
      assert(findTopLevelSort(plan2).size == 1)
      assert(stripAQEPlan(adaptivePlan2).isInstanceOf[EmptyRelationExec])
    }
  }

  test("SPARK-35442: Support propagate empty relation through aggregate") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      val (plan1, adaptivePlan1) = runAdaptiveAndVerifyResult(
        "SELECT key, count(*) FROM testData WHERE value = 'no_match' GROUP BY key")
      assert(!plan1.isInstanceOf[EmptyRelationExec])
      assert(stripAQEPlan(adaptivePlan1).isInstanceOf[EmptyRelationExec])

      val (plan2, adaptivePlan2) = runAdaptiveAndVerifyResult(
        "SELECT key, count(*) FROM testData WHERE value = 'no_match' GROUP BY key limit 1")
      assert(!plan2.isInstanceOf[EmptyRelationExec])
      assert(stripAQEPlan(adaptivePlan2).isInstanceOf[EmptyRelationExec])

      val (plan3, adaptivePlan3) = runAdaptiveAndVerifyResult(
        "SELECT count(*) FROM testData WHERE value = 'no_match'")
      assert(!plan3.isInstanceOf[EmptyRelationExec])
      assert(!stripAQEPlan(adaptivePlan3).isInstanceOf[EmptyRelationExec])
    }
  }

  test("SPARK-35442: Support propagate empty relation through union") {
    def checkNumUnion(plan: SparkPlan, numUnion: Int): Unit = {
      assert(
        collect(plan) {
          case u: UnionExec => u
        }.size == numUnion)
    }

    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      val (plan1, adaptivePlan1) = runAdaptiveAndVerifyResult(
        """
          |SELECT key, count(*) FROM testData WHERE value = 'no_match' GROUP BY key
          |UNION ALL
          |SELECT key, 1 FROM testData
          |""".stripMargin)
      checkNumUnion(plan1, 1)
      checkNumUnion(adaptivePlan1, 0)
      assert(!stripAQEPlan(adaptivePlan1).isInstanceOf[EmptyRelationExec])

      val (plan2, adaptivePlan2) = runAdaptiveAndVerifyResult(
        """
          |SELECT key, count(*) FROM testData WHERE value = 'no_match' GROUP BY key
          |UNION ALL
          |SELECT /*+ REPARTITION */ key, 1 FROM testData WHERE value = 'no_match'
          |""".stripMargin)
      checkNumUnion(plan2, 1)
      checkNumUnion(adaptivePlan2, 0)
      assert(stripAQEPlan(adaptivePlan2).isInstanceOf[EmptyRelationExec])
    }
  }

  test("SPARK-32753: Only copy tags to node with no tags") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      withTempView("v1") {
        spark.range(10).union(spark.range(10)).createOrReplaceTempView("v1")

        val (_, adaptivePlan) = runAdaptiveAndVerifyResult(
          "SELECT id FROM v1 GROUP BY id DISTRIBUTE BY id")
        assert(collect(adaptivePlan) {
          case s: ShuffleExchangeExec => s
        }.length == 1)
      }
    }
  }

  test("Logging plan changes for AQE") {
    val testAppender = new LogAppender("plan changes")
    withLogAppender(testAppender) {
      withSQLConf(
          SQLConf.PLAN_CHANGE_LOG_LEVEL.key -> "INFO",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80") {
        sql("SELECT * FROM testData JOIN testData2 ON key = a " +
          "WHERE value = (SELECT max(a) FROM testData3)").collect()
      }
      Seq("=== Result of Batch AQE Preparations ===",
          "=== Result of Batch AQE Post Stage Creation ===",
          "=== Result of Batch AQE Replanning ===",
          "=== Result of Batch AQE Query Stage Optimization ===",
          "Output Information:").foreach { expectedMsg =>
        assert(testAppender.loggingEvents.exists(
          _.getMessage.getFormattedMessage.contains(expectedMsg)))
      }
    }
  }

  test("SPARK-32932: Do not use local shuffle read at final stage on write command") {
    withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> PartitionOverwriteMode.DYNAMIC.toString,
      SQLConf.SHUFFLE_PARTITIONS.key -> "5",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      val data = for (
        i <- 1L to 10L;
        j <- 1L to 3L
      ) yield (i, j)

      val df = data.toDF("i", "j").repartition($"j")
      var noLocalread: Boolean = false
      val listener = new QueryExecutionListener {
        override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
          stripAQEPlan(qe.executedPlan) match {
            case plan @ (_: DataWritingCommandExec | _: V2TableWriteExec) =>
              noLocalread = collect(plan) {
                case exec: AQEShuffleReadExec if exec.isLocalRead => exec
              }.isEmpty
            case _ => // ignore other events
          }
        }
        override def onFailure(funcName: String, qe: QueryExecution,
          exception: Exception): Unit = {}
      }
      spark.listenerManager.register(listener)

      withTable("t") {
        df.write.partitionBy("j").saveAsTable("t")
        sparkContext.listenerBus.waitUntilEmpty()
        assert(noLocalread)
        noLocalread = false
      }

      // Test DataSource v2
      val format = classOf[NoopDataSource].getName
      df.write.format(format).mode("overwrite").save()
      sparkContext.listenerBus.waitUntilEmpty()
      assert(noLocalread)
      noLocalread = false

      spark.listenerManager.unregister(listener)
    }
  }

  test("SPARK-33494: Do not use local shuffle read for repartition") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      val df = spark.table("testData").repartition($"key")
      df.collect()
      // local shuffle read breaks partitioning and shouldn't be used for repartition operation
      // which is specified by users.
      checkNumLocalShuffleReads(df.queryExecution.executedPlan, numShufflesWithoutLocalRead = 1)
    }
  }

  private def hasRepartitionShuffle(plan: SparkPlan): Boolean = {
    find(plan) {
      case s: ShuffleExchangeLike =>
        s.shuffleOrigin == REPARTITION_BY_COL || s.shuffleOrigin == REPARTITION_BY_NUM
      case _ => false
    }.isDefined
  }

  test("SPARK-62490: respect an elided repartition below mapPartitions over a union") {
    withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.LOCAL_SHUFFLE_READER_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_APPLY_FINAL_STAGE_SHUFFLE_OPTIMIZATIONS.key -> "true",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
        SQLConf.COALESCE_PARTITIONS_PARALLELISM_FIRST.key -> "false",
        SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "1MB",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "1MB",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_SPREAD_NULL_JOIN_KEYS_ENABLED.key -> "false",
        SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
        SQLConf.SHUFFLE_PARTITIONS.key -> "5") {
      val source = spark.sparkContext.parallelize(Seq((0, 1), (5, 1), (5, 2)), 2)
        .toDF("g", "k")
      val counts = source.groupBy("k").count()
      val branch = source.join(counts, Seq("k"), "left")
        .where($"g" =!= coalesce($"count", lit(0))).select("k")
      val union = branch.union(branch)
      // Emit one row per partition, including empty ones. A local read on the probe side
      // of the broadcast joins can split a key across partitions.
      def summarize(
          input: DataFrame,
          repartitioned: Boolean): Dataset[(Boolean, Seq[(Int, Int)])] = {
        input.as[Int].mapPartitions { rows =>
          val sizes = rows.toList.groupBy(identity).toSeq.map { case (k, vs) => (k, vs.size) }
          Iterator.single((repartitioned, sizes))
        }
      }

      def check(input: DataFrame, expectedPartitions: Int): Unit = {
        val result = summarize(input, repartitioned = true)
          .union(summarize(union, repartitioned = false))
        val (grouped, other) = result.collect().partition(_._1)
        assert(grouped.flatMap(_._2).sorted.toSeq == Seq((1, 4), (2, 2)))
        assert(grouped.length == expectedPartitions)
        assert(other.flatMap(_._2).map(_._2).sum == 6)
        val plan = result.queryExecution.executedPlan
        assert(!hasRepartitionShuffle(plan))
        // The sibling without a repartition can still use local reads in the same stage.
        assert(find(plan) {
          case read: AQEShuffleReadExec => read.isLocalRead
          case _ => false
        }.isDefined)
      }

      check(union.repartition($"k"), expectedPartitions = 1)
      check(union.repartition(5, $"k"), expectedPartitions = 5)
    }
  }

  test("SPARK-33551: Do not use AQE shuffle read for repartition") {
    def checkBHJ(
        df: Dataset[Row],
        optimizeOutRepartition: Boolean,
        probeSideLocalRead: Boolean,
        probeSideCoalescedRead: Boolean): Unit = {
      df.collect()
      val plan = df.queryExecution.executedPlan
      // There should be only one shuffle that can't do local read, which is either the top shuffle
      // from repartition, or BHJ probe side shuffle.
      checkNumLocalShuffleReads(plan, 1)
      assert(hasRepartitionShuffle(plan) == !optimizeOutRepartition)
      val bhj = findTopLevelBroadcastHashJoin(plan)
      assert(bhj.length == 1)

      // Build side should do local read.
      val buildSide = find(bhj.head.left)(_.isInstanceOf[AQEShuffleReadExec])
      assert(buildSide.isDefined)
      assert(buildSide.get.asInstanceOf[AQEShuffleReadExec].isLocalRead)

      val probeSide = find(bhj.head.right)(_.isInstanceOf[AQEShuffleReadExec])
      if (probeSideLocalRead || probeSideCoalescedRead) {
        assert(probeSide.isDefined)
        if (probeSideLocalRead) {
          assert(probeSide.get.asInstanceOf[AQEShuffleReadExec].isLocalRead)
        } else {
          assert(probeSide.get.asInstanceOf[AQEShuffleReadExec].hasCoalescedPartition)
        }
      } else {
        assert(probeSide.isEmpty)
      }
    }

    def checkSMJ(
        df: Dataset[Row],
        optimizeOutRepartition: Boolean,
        optimizeSkewJoin: Boolean,
        coalescedRead: Boolean): Unit = {
      df.collect()
      val plan = df.queryExecution.executedPlan
      assert(hasRepartitionShuffle(plan) == !optimizeOutRepartition)
      val smj = findTopLevelSortMergeJoin(plan)
      assert(smj.length == 1)
      assert(smj.head.isSkewJoin == optimizeSkewJoin)
      val aqeReads = collect(smj.head) {
        case c: AQEShuffleReadExec => c
      }
      if (coalescedRead || optimizeSkewJoin) {
        assert(aqeReads.length == 2)
        if (coalescedRead) assert(aqeReads.forall(_.hasCoalescedPartition))
      } else {
        assert(aqeReads.isEmpty)
      }
    }

    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.SHUFFLE_PARTITIONS.key -> "5",
      // Disabling cleanup as the test assertions depend on them
      SQLConf.CLASSIC_SHUFFLE_DEPENDENCY_FILE_CLEANUP_ENABLED.key -> "false") {
      val df = sql(
        """
          |SELECT * FROM (
          |  SELECT * FROM testData WHERE key = 1
          |)
          |RIGHT OUTER JOIN testData2
          |ON CAST(value AS INT) = b
        """.stripMargin)

      def checkRepartitionOptimization(
          df: Dataset[Row],
          useNullAwarePartitioning: Boolean): Unit = {
        val optimizeDefaultRepartition = !useNullAwarePartitioning
        withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80") {
          // Repartition with no partition num specified.
          checkBHJ(df.repartition($"b"),
            optimizeOutRepartition = optimizeDefaultRepartition,
            probeSideLocalRead = useNullAwarePartitioning,
            probeSideCoalescedRead = !useNullAwarePartitioning)

          // Repartition with default partition num (5 in test env) specified.
          checkBHJ(df.repartition(5, $"b"),
            optimizeOutRepartition = optimizeDefaultRepartition,
            probeSideLocalRead = useNullAwarePartitioning,
            probeSideCoalescedRead = false)

          // Repartition with non-default partition num specified.
          checkBHJ(df.repartition(4, $"b"),
            optimizeOutRepartition = false,
            probeSideLocalRead = true,
            probeSideCoalescedRead = true)

          // Repartition by col and project away the partition cols
          checkBHJ(df.repartition($"b").select($"key"),
            optimizeOutRepartition = false,
            probeSideLocalRead = true,
            probeSideCoalescedRead = true)
        }

        // Force skew join
        withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.SKEW_JOIN_ENABLED.key -> "true",
          SQLConf.SKEW_JOIN_SKEWED_PARTITION_THRESHOLD.key -> "1",
          SQLConf.SKEW_JOIN_SKEWED_PARTITION_FACTOR.key -> "0",
          SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "10") {
          // Repartition with no partition num specified.
          checkSMJ(df.repartition($"b"),
            optimizeOutRepartition = optimizeDefaultRepartition,
            optimizeSkewJoin = useNullAwarePartitioning,
            coalescedRead = !useNullAwarePartitioning)

          // Repartition with default partition num (5 in test env) specified.
          checkSMJ(df.repartition(5, $"b"),
            optimizeOutRepartition = optimizeDefaultRepartition,
            optimizeSkewJoin = useNullAwarePartitioning,
            coalescedRead = false)

          // Repartition with non-default partition num specified.
          checkSMJ(df.repartition(4, $"b"),
            optimizeOutRepartition = false, optimizeSkewJoin = true, coalescedRead = false)

          // Repartition by col and project away the partition cols
          checkSMJ(df.repartition($"b").select($"key"),
            optimizeOutRepartition = false, optimizeSkewJoin = true, coalescedRead = false)
        }
      }

      checkRepartitionOptimization(df, useNullAwarePartitioning = false)
      withSQLConf(SQLConf.SHUFFLE_SPREAD_NULL_JOIN_KEYS_ENABLED.key -> "true") {
        // Null-aware join output partitioning is not equivalent to ordinary hash repartitioning.
        val nullablePreservedSideDf = sql(
          """
            |SELECT * FROM (
            |  SELECT * FROM testData WHERE key = 1
            |)
            |RIGHT OUTER JOIN (
            |  SELECT a, b FROM testData2
            |  UNION ALL
            |  SELECT CAST(NULL AS INT) AS a, CAST(NULL AS INT) AS b
            |)
            |ON CAST(value AS INT) = b
          """.stripMargin)
        checkRepartitionOptimization(nullablePreservedSideDf, useNullAwarePartitioning = true)
      }
    }
  }

  test("SPARK-34091: Batch shuffle fetch in AQE partition coalescing") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.SHUFFLE_PARTITIONS.key -> "10",
      SQLConf.FETCH_SHUFFLE_BLOCKS_IN_BATCH.key -> "true") {
      withTable("t1") {
        spark.range(100).selectExpr("id + 1 as a").write.format("parquet").saveAsTable("t1")
        val query = "SELECT SUM(a) FROM t1 GROUP BY a"
        val (_, adaptivePlan) = runAdaptiveAndVerifyResult(query)
        val metricName = SQLShuffleReadMetricsReporter.LOCAL_BLOCKS_FETCHED
        val blocksFetchedMetric = collectFirst(adaptivePlan) {
          case p if p.metrics.contains(metricName) => p.metrics(metricName)
        }
        assert(blocksFetchedMetric.isDefined)
        val blocksFetched = blocksFetchedMetric.get.value
        withSQLConf(SQLConf.FETCH_SHUFFLE_BLOCKS_IN_BATCH.key -> "false") {
          val (_, adaptivePlan2) = runAdaptiveAndVerifyResult(query)
          val blocksFetchedMetric2 = collectFirst(adaptivePlan2) {
            case p if p.metrics.contains(metricName) => p.metrics(metricName)
          }
          assert(blocksFetchedMetric2.isDefined)
          val blocksFetched2 = blocksFetchedMetric2.get.value
          assert(blocksFetched < blocksFetched2)
        }
      }
    }
  }

  test("SPARK-33933: Materialize BroadcastQueryStage first in AQE") {
    val testAppender = new LogAppender("aqe query stage materialization order test")
    testAppender.setThreshold(Level.DEBUG)
    val df = spark.range(1000).select($"id" % 26, $"id" % 10)
      .toDF("index", "pv")
    val dim = Range(0, 26).map(x => (x, ('a' + x).toChar.toString))
      .toDF("index", "name")
    val testDf = df.groupBy("index")
      .agg(sum($"pv").alias("pv"))
      .join(dim, Seq("index"))
    val loggerNames =
      Seq(classOf[BroadcastQueryStageExec].getName, classOf[ShuffleQueryStageExec].getName)
    withLogAppender(testAppender, loggerNames, level = Some(Level.DEBUG)) {
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
        val result = testDf.collect()
        assert(result.length == 26)
      }
    }
    val materializeLogs = testAppender.loggingEvents
      .map(_.getMessage.getFormattedMessage)
      .filter(_.startsWith("Materialize query stage"))
      .toArray
    assert(materializeLogs(0).startsWith("Materialize query stage: BroadcastQueryStageExec-1"))
    assert(materializeLogs(1).startsWith("Materialize query stage: ShuffleQueryStageExec-0"))
  }

  test("SPARK-34899: Use origin plan if we can not coalesce shuffle partition") {
    def checkNoCoalescePartitions(ds: Dataset[Row], origin: ShuffleOrigin): Unit = {
      assert(collect(ds.queryExecution.executedPlan) {
        case s: ShuffleExchangeExec if s.shuffleOrigin == origin && s.numPartitions == 2 => s
      }.size == 1)
      ds.collect()
      val plan = ds.queryExecution.executedPlan
      assert(collect(plan) {
        case c: AQEShuffleReadExec => c
      }.isEmpty)
      assert(collect(plan) {
        case s: ShuffleExchangeExec if s.shuffleOrigin == origin && s.numPartitions == 2 => s
      }.size == 1)
      checkAnswer(ds, testData)
    }

    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
      // Pick a small value so that no coalesce can happen.
      SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "100",
      SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
      val df = spark.sparkContext.parallelize(
        (1 to 100).map(i => TestData(i, i.toString)), 10).toDF()

      // partition size [1420, 1420]
      checkNoCoalescePartitions(df.repartition($"key"), REPARTITION_BY_COL)
      // partition size [1140, 1119]
      checkNoCoalescePartitions(df.sort($"key"), ENSURE_REQUIREMENTS)
    }
  }

  test("SPARK-34980: Support coalesce partition through union") {
    def checkResultPartition(
        df: Dataset[Row],
        numUnion: Int,
        numShuffleReader: Int,
        numPartition: Int): Unit = {
      df.collect()
      assert(collect(df.queryExecution.executedPlan) {
        case u: UnionExec => u
      }.size == numUnion)
      assert(collect(df.queryExecution.executedPlan) {
        case r: AQEShuffleReadExec => r
      }.size === numShuffleReader)
      assert(df.rdd.partitions.length === numPartition)
    }

    Seq(true, false).foreach { combineUnionEnabled =>
      val combineUnionConfig = if (combineUnionEnabled) {
        SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> ""
      } else {
        SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
          "org.apache.spark.sql.catalyst.optimizer.CombineUnions"
      }
      // advisory partition size 1048576 has no special meaning, just a big enough value
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
          SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
          SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "1048576",
          SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1",
          SQLConf.SHUFFLE_PARTITIONS.key -> "10",
          combineUnionConfig) {
        withTempView("t1", "t2") {
          spark.sparkContext.parallelize((1 to 10).map(i => TestData(i, i.toString)), 2)
            .toDF().createOrReplaceTempView("t1")
          spark.sparkContext.parallelize((1 to 10).map(i => TestData(i, i.toString)), 4)
            .toDF().createOrReplaceTempView("t2")

          // positive test that could be coalesced
          checkResultPartition(
            sql("""
                |SELECT key, count(*) FROM t1 GROUP BY key
                |UNION ALL
                |SELECT * FROM t2
              """.stripMargin),
            numUnion = 1,
            numShuffleReader = 1,
            numPartition = 1 + 4)

          checkResultPartition(
            sql("""
                |SELECT key, count(*) FROM t1 GROUP BY key
                |UNION ALL
                |SELECT * FROM t2
                |UNION ALL
                |SELECT * FROM t1
              """.stripMargin),
            numUnion = if (combineUnionEnabled) 1 else 2,
            numShuffleReader = 1,
            numPartition = 1 + 4 + 2)

          checkResultPartition(
            sql("""
                |SELECT /*+ merge(t2) */ t1.key, t2.key FROM t1 JOIN t2 ON t1.key = t2.key
                |UNION ALL
                |SELECT key, count(*) FROM t2 GROUP BY key
                |UNION ALL
                |SELECT * FROM t1
              """.stripMargin),
            numUnion = if (combineUnionEnabled) 1 else 2,
            numShuffleReader = 3,
            // SPARK-52921
            // If `combineUnionEnabled` is false, there are 2 unions.
            // The inner union has 1 partition because its children have the same partitioning:
            // CoalescedHashPartitioning(HashPartitioning(key, 10), CoalescedBoundary(0,10)).
            // The outer union has 1 (inner union) + 2 (t1) partitions.
            //
            // If `combineUnionEnabled` is true, there is only 1 union. As the children have
            // different partitioning, the union will have sum of children partitions.
            numPartition = if (combineUnionEnabled) 1 + 1 + 2 else 1 + 2)

          // negative test
          checkResultPartition(
            sql("SELECT * FROM t1 UNION ALL SELECT * FROM t2"),
            numUnion = if (combineUnionEnabled) 1 else 1,
            numShuffleReader = 0,
            numPartition = 2 + 4
          )
        }
      }
    }
  }

  test("SPARK-35239: Coalesce shuffle partition should handle empty input RDD") {
    withTable("t") {
      withSQLConf(SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.ADAPTIVE_OPTIMIZER_EXCLUDED_RULES.key -> AQEPropagateEmptyRelation.ruleName) {
        spark.sql("CREATE TABLE t (c1 int) USING PARQUET")
        val (_, adaptive) = runAdaptiveAndVerifyResult("SELECT c1, count(*) FROM t GROUP BY c1")
        assert(
          collect(adaptive) {
            case c @ AQEShuffleReadExec(_, partitionSpecs) if partitionSpecs.length == 1 =>
              assert(c.hasCoalescedPartition)
              c
          }.length == 1
        )
      }
    }
  }

  test("SPARK-35264: Support AQE side broadcastJoin threshold") {
    withTempView("t1", "t2") {
      def checkJoinStrategy(shouldBroadcast: Boolean): Unit = {
        withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
          val (origin, adaptive) = runAdaptiveAndVerifyResult(
            "SELECT t1.c1, t2.c1 FROM t1 JOIN t2 ON t1.c1 = t2.c1")
          assert(findTopLevelSortMergeJoin(origin).size == 1)
          if (shouldBroadcast) {
            assert(findTopLevelBroadcastHashJoin(adaptive).size == 1)
          } else {
            assert(findTopLevelSortMergeJoin(adaptive).size == 1)
          }
        }
      }

      // t1: 1600 bytes
      // t2: 160 bytes
      spark.sparkContext.parallelize(
        (1 to 100).map(i => TestData(i, i.toString)), 10)
        .toDF("c1", "c2").createOrReplaceTempView("t1")
      spark.sparkContext.parallelize(
        (1 to 10).map(i => TestData(i, i.toString)), 5)
        .toDF("c1", "c2").createOrReplaceTempView("t2")

      checkJoinStrategy(false)
      withSQLConf(SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
        checkJoinStrategy(false)
      }

      withSQLConf(SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "160") {
        checkJoinStrategy(true)
      }
    }
  }

  test("SPARK-35264: Support AQE side shuffled hash join formula") {
    withTempView("t1", "t2") {
      def checkJoinStrategy(shouldShuffleHashJoin: Boolean): Unit = {
        Seq("100", "100000").foreach { size =>
          withSQLConf(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> size) {
            val (origin1, adaptive1) = runAdaptiveAndVerifyResult(
              "SELECT t1.c1, t2.c1 FROM t1 JOIN t2 ON t1.c1 = t2.c1")
            assert(findTopLevelSortMergeJoin(origin1).size === 1)
            if (shouldShuffleHashJoin && size.toInt < 100000) {
              val shj = findTopLevelShuffledHashJoin(adaptive1)
              assert(shj.size === 1)
              assert(shj.head.buildSide == BuildRight)
            } else {
              assert(findTopLevelSortMergeJoin(adaptive1).size === 1)
            }
          }
        }
        // respect user specified join hint
        val (origin2, adaptive2) = runAdaptiveAndVerifyResult(
          "SELECT /*+ MERGE(t1) */ t1.c1, t2.c1 FROM t1 JOIN t2 ON t1.c1 = t2.c1")
        assert(findTopLevelSortMergeJoin(origin2).size === 1)
        assert(findTopLevelSortMergeJoin(adaptive2).size === 1)
      }

      spark.sparkContext.parallelize(
        (1 to 100).map(i => TestData(i, i.toString)), 10)
        .toDF("c1", "c2").createOrReplaceTempView("t1")
      spark.sparkContext.parallelize(
        (1 to 10).map(i => TestData(i, i.toString)), 5)
        .toDF("c1", "c2").createOrReplaceTempView("t2")

      // t1 partition size: [926, 729, 731]
      // t2 partition size: [318, 120, 0]
      withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "3",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "true") {
        // check default value
        checkJoinStrategy(false)
        withSQLConf(SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "400") {
          checkJoinStrategy(true)
        }
        withSQLConf(SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "300") {
          checkJoinStrategy(false)
        }
        withSQLConf(SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "1000") {
          checkJoinStrategy(true)
        }
      }
    }
  }

  test("SPARK-58084: Convert sort merge join to shuffled hash join through operators") {
    withTempView("t1", "t2", "t3") {
      spark.sparkContext.parallelize(
        (1 to 100).map(i => TestData(i, i.toString)), 10)
        .toDF("c1", "c2").createOrReplaceTempView("t1")
      spark.sparkContext.parallelize(
        (1 to 10).map(i => TestData(i, i.toString)), 5)
        .toDF("c1", "c2").createOrReplaceTempView("t2")

      // The t2 side has a non-shuffle operator (aggregate, optionally with a filter) between the
      // join and its input shuffle, so the default direct-shuffle path does not reach the shuffle;
      // only the look-through mode converts it.
      val queries = Seq(
        "SELECT t1.c1, x.cnt FROM t1 JOIN " +
          "(SELECT c1, count(*) AS cnt FROM t2 GROUP BY c1) x ON t1.c1 = x.c1",
        "SELECT t1.c1, x.cnt FROM t1 JOIN " +
          "(SELECT c1, count(*) AS cnt FROM t2 GROUP BY c1 HAVING count(*) >= 0) x " +
          "ON t1.c1 = x.c1")

      // t1 partition size: [926, 729, 731]; t2 (aggregated) side: [372, 126, 0]. With a small
      // advisory partition size and a local map threshold of 500, only the t2 side has all
      // partitions within the threshold, so the join is converted with the t2 side as build side.
      withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "3",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "100",
        SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "500") {
        queries.foreach { query =>
          // Look-through enabled: the sort merge join is converted to a shuffled hash join.
          withSQLConf(
            lookThroughOperatorsKey -> "true") {
            val (origin, adaptive) = runAdaptiveAndVerifyResult(query)
            assert(findTopLevelSortMergeJoin(origin).size === 1)
            val shj = findTopLevelShuffledHashJoin(adaptive)
            assert(shj.size === 1, s"expected a shuffled hash join for query: $query")
            assert(shj.head.buildSide == BuildRight)
            assert(findTopLevelSortMergeJoin(adaptive).isEmpty)
          }
          // Look-through disabled (default): the aggregate blocks the direct-shuffle path, so the
          // join stays a sort merge join.
          withSQLConf(
            lookThroughOperatorsKey -> "false") {
            val (_, adaptive) = runAdaptiveAndVerifyResult(query)
            assert(findTopLevelShuffledHashJoin(adaptive).isEmpty,
              s"expected no shuffled hash join for query: $query")
            assert(findTopLevelSortMergeJoin(adaptive).size === 1,
              s"expected a sort merge join for query: $query")
          }
        }
      }
    }
  }

  test("SPARK-58084: Do not convert when an operator adds a variable-width column") {
    withTempView("t1", "t2") {
      spark.sparkContext.parallelize(
        (1 to 100).map(i => TestData(i, i.toString)), 10)
        .toDF("c1", "c2").createOrReplaceTempView("t1")
      spark.sparkContext.parallelize(
        (1 to 10).map(i => TestData(i, i.toString)), 5)
        .toDF("c1", "c2").createOrReplaceTempView("t2")

      // The shuffle below the aggregate is tiny, but the aggregate widens each build row with a
      // large variable-width string (`repeat(max(c2), 500)`), so the shuffle bytes badly
      // under-estimate the non-spillable hash-map build size. The traversal must stop at that
      // widening operator and leave the join as a sort merge join, even though the shuffle looks
      // small enough for a local hash map. The wide column is selected in the output so column
      // pruning cannot drop it before the join.
      val query =
        "SELECT t1.c1, x.wide FROM t1 JOIN " +
          "(SELECT c1, repeat(max(c2), 500) AS wide FROM t2 GROUP BY c1) x ON t1.c1 = x.c1"

      withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "3",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "100",
        SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "500",
        lookThroughOperatorsKey -> "true") {
        val (_, adaptive) = runAdaptiveAndVerifyResult(query)
        assert(findTopLevelShuffledHashJoin(adaptive).isEmpty,
          "a widening aggregate above the shuffle must keep the join as a sort merge join")
        assert(findTopLevelSortMergeJoin(adaptive).size === 1)
      }
    }
  }

  test("SPARK-58084: Convert through size-bounded (non-widening) operators") {
    withTempView("t1", "t2") {
      spark.sparkContext.parallelize(
        (1 to 100).map(i => TestData(i, i.toString)), 10)
        .toDF("c1", "c2").createOrReplaceTempView("t1")
      spark.sparkContext.parallelize(
        (1 to 10).map(i => TestData(i, i.toString)), 5)
        .toDF("c1", "c2").createOrReplaceTempView("t2")

      // The aggregate emits a variable-width string column, but only through size-bounded
      // expressions: `max` selects an existing value, `cast` and `substring` cannot widen it. The
      // traversal must look through them and still convert the join, unlike the `repeat(...)` case.
      val query =
        "SELECT t1.c1, x.m, x.s FROM t1 JOIN " +
          "(SELECT c1, substring(max(c2), 1, 1) AS m, cast(count(*) AS string) AS s " +
          "FROM t2 GROUP BY c1) x ON t1.c1 = x.c1"

      withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "3",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "100",
        SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "100000",
        lookThroughOperatorsKey -> "true") {
        val (_, adaptive) = runAdaptiveAndVerifyResult(query)
        val shj = findTopLevelShuffledHashJoin(adaptive)
        assert(shj.size === 1,
          "size-bounded operators above the shuffle must not block the conversion")
        assert(shj.head.buildSide == BuildRight)
        assert(findTopLevelSortMergeJoin(adaptive).isEmpty)
      }
    }
  }

  test("SPARK-58084: MinWideningFactor makes the size bound more conservative") {
    withTempView("t1", "t2") {
      spark.sparkContext.parallelize(
        (1 to 100).map(i => TestData(i, i.toString)), 10)
        .toDF("c1", "c2").createOrReplaceTempView("t1")
      spark.sparkContext.parallelize(
        (1 to 10).map(i => TestData(i, i.toString)), 5)
        .toDF("c1", "c2").createOrReplaceTempView("t2")

      // The t2 (aggregated) build side fits the local map threshold at the default widening factor,
      // so the join converts. A large minWideningFactor scales the estimated build size past the
      // threshold, so the conversion is rejected and the join stays a sort merge join.
      val query =
        "SELECT t1.c1, x.cnt FROM t1 JOIN " +
          "(SELECT c1, count(*) AS cnt FROM t2 GROUP BY c1) x ON t1.c1 = x.c1"

      def convertsWith(minWideningFactor: String): Boolean = {
        var converted = false
        withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "3",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "100",
          SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "500",
          lookThroughOperatorsKey -> "true",
          SQLConf.ADAPTIVE_CONVERT_SORT_MERGE_JOIN_TO_SHUFFLED_HASH_JOIN_MIN_WIDENING_FACTOR.key ->
            minWideningFactor) {
          val (_, adaptive) = runAdaptiveAndVerifyResult(query)
          converted = findTopLevelShuffledHashJoin(adaptive).nonEmpty
        }
        converted
      }

      // Default factor: the build side fits, so the join converts.
      assert(convertsWith("1.0"), "the join should convert at the default widening factor")
      // A large factor scales the estimated build size past the threshold, rejecting the
      // conversion.
      assert(!convertsWith("1000.0"), "a large minWideningFactor should reject the conversion")
    }
  }

  test("SPARK-58084: Widening factor uses the input shuffle's row width, not the join child's") {
    withTempView("t1", "t2") {
      spark.sparkContext.parallelize(
        (1 to 100).map(i => TestData(i, i.toString)), 10)
        .toDF("c1", "c2").createOrReplaceTempView("t1")
      spark.sparkContext.parallelize(
        (1 to 10).map(i => TestData(i, i.toString)), 5)
        .toDF("c1", "c2").createOrReplaceTempView("t2")

      // The aggregate widens each build row through a size-bounded `cast(count(*) AS string)`:
      // the input shuffle row is (c1: int, count: long) = 20 bytes/row, while the build output is
      // (c1: int, s: string) = 32 bytes/row, so the true widening factor is 32/20 = 1.6. The build
      // side's largest shuffle partition is 372 bytes; scaled by 1.6 it is ~595, above the 500-byte
      // local-map threshold, so the conversion must be rejected. If `wideningFactor` were computed
      // against the join child's own output (factor 1.0), the unscaled 372 would fit and the join
      // would wrongly convert -- this test pins that the input shuffle's width is used.
      val query =
        "SELECT t1.c1, x.s FROM t1 JOIN " +
          "(SELECT c1, cast(count(*) AS string) AS s FROM t2 GROUP BY c1) x ON t1.c1 = x.c1"

      withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "3",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "100",
        SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "500",
        lookThroughOperatorsKey -> "true") {
        val (_, adaptive) = runAdaptiveAndVerifyResult(query)
        assert(findTopLevelShuffledHashJoin(adaptive).isEmpty,
          "the widened build side exceeds the threshold, so the join must stay a sort merge join")
        assert(findTopLevelSortMergeJoin(adaptive).size === 1)
      }
    }
  }

  test("SPARK-58084: Convert sort merge join keeps required ordering valid") {
    withTempView("small1", "small2", "big") {
      spark.sparkContext.parallelize(
        (1 to 20).map(i => TestData(i, i.toString)), 4)
        .toDF("c1", "c2").createOrReplaceTempView("small1")
      spark.sparkContext.parallelize(
        (1 to 20).map(i => TestData(i, i.toString)), 4)
        .toDF("c1", "c2").createOrReplaceTempView("small2")
      spark.sparkContext.parallelize(
        (1 to 4000).map(i => TestData(i % 20 + 1, i.toString)), 4)
        .toDF("c1", "c2").createOrReplaceTempView("big")

      // The inner join over the two small tables is convertible to a shuffled hash join. The outer
      // join is pinned to a sort merge join with a MERGE hint, and it requires its (left) child
      // ordered on the join key. When the inner join is converted to a shuffled hash join
      // (ordering Nil), EnsureRequirements must re-insert the sort above it so the outer sort merge
      // join's required ordering is still satisfied and the result is correct.
      val query = "SELECT /*+ MERGE(big) */ small1.c1 FROM " +
        "small1 JOIN small2 ON small1.c1 = small2.c1 " +
        "JOIN big ON small1.c1 = big.c1"

      withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "3",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "100",
        SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "100000",
        SQLConf.ADAPTIVE_CONVERT_SORT_MERGE_JOIN_TO_SHUFFLED_HASH_JOIN_ENABLED.key -> "true") {
        val (_, adaptive) = runAdaptiveAndVerifyResult(query)
        // The inner join is converted; the outer join stays a sort merge join whose (left) child
        // ordering is re-established by EnsureRequirements, so the plan remains valid.
        val smj = findTopLevelSortMergeJoin(adaptive)
        assert(smj.size === 1)
        assert(smj.head.left.outputOrdering.nonEmpty,
          "outer sort merge join must keep its left child ordered on the join key")
        assert(findTopLevelShuffledHashJoin(adaptive).size === 1)
      }
    }
  }

  test("SPARK-58084: SimpleCostEvaluator counts local sorts as a lower-priority tiebreaker") {
    def leaf: SparkPlan = CostTestLeafExec()
    def shuffle(child: SparkPlan): SparkPlan = ShuffleExchangeExec(SinglePartition, child)
    def localSort(child: SparkPlan): SparkPlan =
      SortExec(SortOrder(child.output.head, Ascending) :: Nil, global = false, child)

    val evaluator = SimpleCostEvaluator(
      forceOptimizeSkewedJoin = false, countLocalSort = true, pushDownShuffleThroughUnion = false)
    def cost(plan: SparkPlan): Cost = evaluator.evaluateCost(plan)

    // Same number of shuffles: fewer local sorts is cheaper.
    val oneShuffleTwoSorts = localSort(localSort(shuffle(leaf)))
    val oneShuffleOneSort = localSort(shuffle(leaf))
    val oneShuffleNoSort = shuffle(leaf)
    assert(cost(oneShuffleOneSort).compare(cost(oneShuffleTwoSorts)) < 0)
    assert(cost(oneShuffleNoSort).compare(cost(oneShuffleOneSort)) < 0)

    // The number of shuffles dominates: a plan with more shuffles is costlier even with no sorts.
    val twoShufflesNoSort = shuffle(shuffle(leaf))
    assert(cost(oneShuffleTwoSorts).compare(cost(twoShufflesNoSort)) < 0)

    // When countLocalSort is disabled, local sorts do not affect the cost.
    val noSortEvaluator = SimpleCostEvaluator(
      forceOptimizeSkewedJoin = false, countLocalSort = false, pushDownShuffleThroughUnion = false)
    assert(noSortEvaluator.evaluateCost(oneShuffleTwoSorts)
      .compare(noSortEvaluator.evaluateCost(oneShuffleNoSort)) === 0)

    // Skew join dominates, ahead of shuffles and sorts: with forceOptimizeSkewedJoin, a plan with
    // a skew join is cheaper than one without, even if the skew-join plan has more shuffles and
    // local sorts.
    def join(l: SparkPlan, r: SparkPlan, isSkew: Boolean): SparkPlan =
      SortMergeJoinExec(l.output.take(1), r.output.take(1), Inner, None, l, r, isSkewJoin = isSkew)
    val skewEvaluator = SimpleCostEvaluator(
      forceOptimizeSkewedJoin = true, countLocalSort = true, pushDownShuffleThroughUnion = false)
    // Skew-join plan: 1 skew join, 3 shuffles, 2 local sorts.
    val withSkewJoin = skewEvaluator.evaluateCost(
      join(localSort(shuffle(shuffle(leaf))), localSort(shuffle(leaf)), isSkew = true))
    // Non-skew plan: 0 skew joins, 2 shuffles, 0 local sorts.
    val withoutSkewJoin = skewEvaluator.evaluateCost(
      join(shuffle(leaf), shuffle(leaf), isSkew = false))
    assert(withSkewJoin.compare(withoutSkewJoin) < 0)
  }

  test("SPARK-58084: Do not convert sort merge join when it adds local sorts") {
    withTempView("big", "small") {
      spark.sparkContext.parallelize(
        (1 to 2000).map(i => TestData(i % 20 + 1, i.toString)), 4)
        .toDF("k", "v").createOrReplaceTempView("big")
      spark.sparkContext.parallelize(
        (1 to 10).map(i => TestData(i, i.toString)), 4)
        .toDF("k", "v").createOrReplaceTempView("small")

      // Both join sides are sort aggregates grouped by the join key, so each child is already
      // ordered on the key for free and the sort merge join needs no explicit child sort. A parent
      // window partitions by the right join key. A sort merge inner join keeps both sides' key
      // orderings, satisfying the window; a shuffled hash join with build-right keeps only the left
      // ordering (see HashJoin.outputOrdering), so converting it forces an extra local sort above
      // the window. The conversion is therefore only beneficial without counting local sorts.
      val query =
        "SELECT l.k, count(*) OVER (PARTITION BY r.k) c " +
          "FROM (SELECT k, count(*) c FROM big GROUP BY k) l " +
          "JOIN (SELECT k, count(*) c FROM small GROUP BY k) r ON l.k = r.k"

      def countLocalSorts(plan: SparkPlan): Int = collect(plan) {
        case s: SortExec if !s.global => s
      }.size

      // Force sort aggregate so each join child is ordered on the key for free.
      withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "3",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.USE_HASH_AGG.key -> "false",
        SQLConf.USE_OBJECT_HASH_AGG.key -> "false",
        SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "100",
        SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "500",
        lookThroughOperatorsKey -> "true") {
        // Not counting local sorts: the conversion is adopted even though it adds a local sort.
        withSQLConf(SQLConf.ADAPTIVE_COST_EVALUATOR_COUNT_LOCAL_SORT_ENABLED.key -> "false") {
          val (_, adaptive) = runAdaptiveAndVerifyResult(query)
          assert(findTopLevelShuffledHashJoin(adaptive).size === 1)
          assert(findTopLevelSortMergeJoin(adaptive).isEmpty)
          assert(countLocalSorts(adaptive) == 5)
        }
        // Counting local sorts: the converted plan has more local sorts, so it is rejected and the
        // sort merge join is kept.
        withSQLConf(SQLConf.ADAPTIVE_COST_EVALUATOR_COUNT_LOCAL_SORT_ENABLED.key -> "true") {
          val (_, adaptive) = runAdaptiveAndVerifyResult(query)
          assert(findTopLevelShuffledHashJoin(adaptive).isEmpty)
          assert(findTopLevelSortMergeJoin(adaptive).size === 1)
          assert(countLocalSorts(adaptive) == 4)
        }
      }
    }
  }

  test("SPARK-58084: Do not convert sort merge join with non-binary-stable (collated) keys") {
    withTempView("t1", "t2") {
      spark.sparkContext.parallelize(
        (1 to 100).map(i => TestData(i, s"v$i")), 10)
        .toDF("c1", "c2").createOrReplaceTempView("t1")
      spark.sparkContext.parallelize(
        (1 to 10).map(i => TestData(i, s"v$i")), 5)
        .toDF("c1", "c2").createOrReplaceTempView("t2")

      // A UTF8_LCASE key is orderable (so a sort merge join is planned) but not binary-stable. When
      // the equi-condition wraps the key (here `concat(...)`), `RewriteCollationJoin` does not
      // inject a `CollationKey`, so the physical join keys stay non-binary-stable. A shuffled hash
      // join matches keys by `UnsafeRow` binary equality, which would return wrong results, so the
      // conversion must skip such joins even with the config enabled - mirroring the
      // `hashJoinSupported` guard on the other SHJ-planning paths.
      val query =
        "SELECT t1.c2 FROM t1 JOIN t2 ON " +
          "concat(cast(t1.c2 AS STRING COLLATE UTF8_LCASE), 'x') = " +
          "concat(cast(t2.c2 AS STRING COLLATE UTF8_LCASE), 'x')"

      withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "3",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "100",
        SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "100000",
        SQLConf.ADAPTIVE_CONVERT_SORT_MERGE_JOIN_TO_SHUFFLED_HASH_JOIN_ENABLED.key -> "true") {
        val (_, adaptive) = runAdaptiveAndVerifyResult(query)
        assert(findTopLevelShuffledHashJoin(adaptive).isEmpty,
          "non-binary-stable collated keys must keep the join as a sort merge join")
        assert(findTopLevelSortMergeJoin(adaptive).size === 1)
      }
    }
  }

  test("SPARK-58084: Do not convert sort merge join requested with an explicit MERGE hint") {
    withTempView("t1", "t2") {
      spark.sparkContext.parallelize(
        (1 to 100).map(i => TestData(i, i.toString)), 10)
        .toDF("c1", "c2").createOrReplaceTempView("t1")
      spark.sparkContext.parallelize(
        (1 to 10).map(i => TestData(i, i.toString)), 5)
        .toDF("c1", "c2").createOrReplaceTempView("t2")

      // The join is convertible by size, but the user explicitly asked for a sort merge join with
      // a MERGE hint. The conversion must respect the hint and keep the sort merge join, never
      // overriding an existing SHUFFLE_MERGE join strategy hint.
      val query = "SELECT /*+ MERGE(t1, t2) */ t1.c1, t2.c2 FROM t1 JOIN t2 ON t1.c1 = t2.c1"

      withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "3",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "100",
        SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "100000",
        SQLConf.ADAPTIVE_CONVERT_SORT_MERGE_JOIN_TO_SHUFFLED_HASH_JOIN_ENABLED.key -> "true") {
        val (_, adaptive) = runAdaptiveAndVerifyResult(query)
        assert(findTopLevelShuffledHashJoin(adaptive).isEmpty,
          "an explicit MERGE hint must keep the join as a sort merge join")
        assert(findTopLevelSortMergeJoin(adaptive).size === 1)
      }
    }
  }

  test("SPARK-58084: Do not convert when a project adds a large folded constant") {
    withTempView("t1", "t2") {
      spark.sparkContext.parallelize(
        (1 to 100).map(i => TestData(i, i.toString)), 10)
        .toDF("c1", "c2").createOrReplaceTempView("t1")
      spark.sparkContext.parallelize(
        (1 to 10).map(i => TestData(i, i.toString)), 5)
        .toDF("c1", "c2").createOrReplaceTempView("t2")

      val query =
        "SELECT t1.c1, x.wide FROM t1 JOIN " +
          "(SELECT c2, coalesce(c2, repeat('x', 100)) AS wide FROM t2 GROUP BY c2) x " +
          "ON t1.c2 = x.c2"

      withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "3",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "100",
        SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "500",
        lookThroughOperatorsKey -> "true") {
        val (_, adaptive) = runAdaptiveAndVerifyResult(query)
        assert(findTopLevelShuffledHashJoin(adaptive).isEmpty,
          "a large folded constant above the shuffle must keep the join as a sort merge join")
        assert(findTopLevelSortMergeJoin(adaptive).size === 1)
      }
    }
  }

  test("SPARK-58084: Convert still fires when DemoteBroadcastHashJoin adds NO_BROADCAST_HASH") {
    withTempView("t1", "t2") {
      // Both inputs have empty partitions. DemoteBroadcastHashJoin only matches a direct
      // LogicalQueryStage child, so it cannot demote the t1 side (behind the aggregate) and
      // instead tags the t2 side with a NO_BROADCAST_HASH hint. That hint only forbids
      // broadcasting and must not block converting the sort merge join to a shuffled hash join.
      // DemoteBroadcastHashJoin is left enabled (unlike the other conversion tests) so the
      // interaction is exercised.
      spark.sparkContext.parallelize(
        (1 to 2).map(i => TestData(i, i.toString)), 5)
        .toDF("c1", "c2").createOrReplaceTempView("t1")
      spark.sparkContext.parallelize(
        (1 to 2).map(i => TestData(i, i.toString)), 10)
        .toDF("c1", "c2").createOrReplaceTempView("t2")

      // An aggregate sits between the join and t1's input shuffle, so the logical
      // DemoteBroadcastHashJoin rule cannot see a direct shuffle child and only the physical rule
      // can convert - which is exactly the look-through case this rule adds.
      val query =
        "SELECT x.c1, t2.c1 FROM " +
          "(SELECT c1, count(*) AS cnt FROM t1 GROUP BY c1) x JOIN t2 ON x.c1 = t2.c1"

      withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "6",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.NON_EMPTY_PARTITION_RATIO_FOR_BROADCAST_JOIN.key -> "1",
        SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "100",
        SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "100000",
        lookThroughOperatorsKey -> "true") {
        val (_, adaptive) = runAdaptiveAndVerifyResult(query)
        assert(findTopLevelShuffledHashJoin(adaptive).size === 1,
          "a NO_BROADCAST_HASH hint must not block the conversion")
        assert(findTopLevelSortMergeJoin(adaptive).isEmpty)
      }
    }
  }

  test("SPARK-35650: Coalesce number of partitions by AEQ") {
    withSQLConf(SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1") {
      Seq("REPARTITION", "REBALANCE(key)")
        .foreach {repartition =>
          val query = s"SELECT /*+ $repartition */ * FROM testData"
          val (_, adaptivePlan) = runAdaptiveAndVerifyResult(query)
          collect(adaptivePlan) {
            case r: AQEShuffleReadExec => r
          } match {
            case Seq(aqeShuffleRead) =>
              assert(aqeShuffleRead.partitionSpecs.size === 1)
              assert(!aqeShuffleRead.isLocalRead)
            case _ =>
              fail("There should be a AQEShuffleReadExec")
          }
        }
    }
  }

  test("SPARK-35650: Use local shuffle read if can not coalesce number of partitions") {
    withSQLConf(SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false") {
      val query = "SELECT /*+ REPARTITION */ * FROM testData"
      val (_, adaptivePlan) = runAdaptiveAndVerifyResult(query)
      collect(adaptivePlan) {
        case r: AQEShuffleReadExec => r
      } match {
        case Seq(aqeShuffleRead) =>
          assert(aqeShuffleRead.partitionSpecs.size === 4)
          assert(aqeShuffleRead.isLocalRead)
        case _ =>
          fail("There should be a AQEShuffleReadExec")
      }
    }
  }

  test("SPARK-35725: Support optimize skewed partitions in RebalancePartitions") {
    withTempView("v") {
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_OPTIMIZE_SKEWS_IN_REBALANCE_PARTITIONS_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.SHUFFLE_PARTITIONS.key -> "5",
        SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1") {

        spark.sparkContext.parallelize(
          (1 to 10).map(i => TestData(if (i > 4) 5 else i, i.toString)), 3)
          .toDF("c1", "c2").createOrReplaceTempView("v")

        def checkPartitionNumber(
            query: String, skewedPartitionNumber: Int, totalNumber: Int): Unit = {
          val (_, adaptive) = runAdaptiveAndVerifyResult(query)
          val read = collect(adaptive) {
            case read: AQEShuffleReadExec => read
          }
          assert(read.size == 1)
          assert(read.head.partitionSpecs.count(_.isInstanceOf[PartialReducerPartitionSpec]) ==
            skewedPartitionNumber)
          assert(read.head.partitionSpecs.size == totalNumber)
        }

        withSQLConf(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "150") {
          // partition size [0,258,72,72,72]
          checkPartitionNumber("SELECT /*+ REBALANCE(c1) */ * FROM v", 2, 4)
          // partition size [144,72,144,72,72,144,72]
          checkPartitionNumber("SELECT /*+ REBALANCE */ * FROM v", 6, 7)
        }

        // no skewed partition should be optimized
        withSQLConf(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "10000") {
          checkPartitionNumber("SELECT /*+ REBALANCE(c1) */ * FROM v", 0, 1)
        }
      }
    }
  }

  test("SPARK-57993: Use specified advisory partition size in REBALANCE_BY_SIZE") {
    withTempView("v") {
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_OPTIMIZE_SKEWS_IN_REBALANCE_PARTITIONS_ENABLED.key -> "true",
        SQLConf.SHUFFLE_PARTITIONS.key -> "5",
        SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1",
        SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "10000") {

        spark.sparkContext.parallelize(
          (1 to 10).map(i => TestData(if (i > 4) 5 else i, i.toString)), 3)
          .toDF("c1", "c2").createOrReplaceTempView("v")

        val (_, adaptive) =
          runAdaptiveAndVerifyResult("SELECT /*+ REBALANCE_BY_SIZE('150b', c1) */ * FROM v")
        val read = collect(adaptive) {
          case read: AQEShuffleReadExec => read
        }
        assert(read.size == 1)
        assert(read.head.partitionSpecs.count(_.isInstanceOf[PartialReducerPartitionSpec]) == 2)
        assert(read.head.partitionSpecs.size == 4)
      }
    }
  }

  test("SPARK-35888: join with a 0-partition table") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.ADAPTIVE_OPTIMIZER_EXCLUDED_RULES.key -> AQEPropagateEmptyRelation.ruleName) {
      withTempView("t2") {
        // create a temp view with 0 partition
        spark.createDataFrame(sparkContext.emptyRDD[Row], new StructType().add("b", IntegerType))
          .createOrReplaceTempView("t2")
        val (_, adaptive) =
          runAdaptiveAndVerifyResult("SELECT * FROM testData2 t1 left semi join t2 ON t1.a=t2.b")
        val aqeReads = collect(adaptive) {
          case c: AQEShuffleReadExec => c
        }
        assert(aqeReads.length == 2)
        aqeReads.foreach { c =>
          val stats = c.child.asInstanceOf[QueryStageExec].getRuntimeStatistics
          assert(stats.sizeInBytes >= 0)
          assert(stats.rowCount.get >= 0)
        }
      }
    }
  }

  test("SPARK-33832: Support optimize skew join even if introduce extra shuffle") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_OPTIMIZE_SKEWS_IN_REBALANCE_PARTITIONS_ENABLED.key -> "false",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.SKEW_JOIN_SKEWED_PARTITION_THRESHOLD.key -> "100",
      SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "100",
      SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1",
      SQLConf.SHUFFLE_PARTITIONS.key -> "10",
      SQLConf.ADAPTIVE_FORCE_OPTIMIZE_SKEWED_JOIN.key -> "true") {
      withTempView("skewData1", "skewData2") {
        spark
          .range(0, 1000, 1, 10)
          .selectExpr("id % 3 as key1", "id as value1")
          .createOrReplaceTempView("skewData1")
        spark
          .range(0, 1000, 1, 10)
          .selectExpr("id % 1 as key2", "id as value2")
          .createOrReplaceTempView("skewData2")

        // check if optimized skewed join does not satisfy the required distribution
        Seq(true, false).foreach { hasRequiredDistribution =>
          Seq(true, false).foreach { hasPartitionNumber =>
            val repartition = if (hasRequiredDistribution) {
              s"/*+ repartition(${ if (hasPartitionNumber) "10," else ""}key1) */"
            } else {
              ""
            }

            // check required distribution and extra shuffle
            val (_, adaptive1) =
              runAdaptiveAndVerifyResult(s"SELECT $repartition key1 FROM skewData1 " +
                s"JOIN skewData2 ON key1 = key2 GROUP BY key1")
            val shuffles1 = collect(adaptive1) {
              case s: ShuffleExchangeExec => s
            }
            assert(shuffles1.size == 3)
            // shuffles1.head is the top-level shuffle under the Aggregate operator
            assert(shuffles1.head.shuffleOrigin == ENSURE_REQUIREMENTS)
            val smj1 = findTopLevelSortMergeJoin(adaptive1)
            assert(smj1.size == 1 && smj1.head.isSkewJoin)

            // only check required distribution
            val (_, adaptive2) =
              runAdaptiveAndVerifyResult(s"SELECT $repartition key1 FROM skewData1 " +
                s"JOIN skewData2 ON key1 = key2")
            val shuffles2 = collect(adaptive2) {
              case s: ShuffleExchangeExec => s
            }
            if (hasRequiredDistribution) {
              assert(shuffles2.size == 3)
              val finalShuffle = shuffles2.head
              if (hasPartitionNumber) {
                assert(finalShuffle.shuffleOrigin == REPARTITION_BY_NUM)
              } else {
                assert(finalShuffle.shuffleOrigin == REPARTITION_BY_COL)
              }
            } else {
              assert(shuffles2.size == 2)
            }
            val smj2 = findTopLevelSortMergeJoin(adaptive2)
            assert(smj2.size == 1 && smj2.head.isSkewJoin)
          }
        }
      }
    }
  }

  test("SPARK-35968: AQE coalescing should not produce too small partitions by default") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      val (_, adaptive) =
        runAdaptiveAndVerifyResult("SELECT sum(id) FROM RANGE(10) GROUP BY id % 3")
      val coalesceRead = collect(adaptive) {
        case r: AQEShuffleReadExec if r.hasCoalescedPartition => r
      }
      assert(coalesceRead.length == 1)
      // RANGE(10) is a very small dataset and AQE coalescing should produce one partition.
      assert(coalesceRead.head.partitionSpecs.length == 1)
    }
  }

  test("AQE preserves coalesced null-aware partitioning for outer equi-join") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
      SQLConf.SHUFFLE_PARTITIONS.key -> "8",
      SQLConf.SHUFFLE_SPREAD_NULL_JOIN_KEYS_ENABLED.key -> "true",
      SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "1048576") {
      val nullableLeft = Seq(
        (Integer.valueOf(1), "left-1"),
        (null.asInstanceOf[Integer], "left-null-1"),
        (null.asInstanceOf[Integer], "left-null-2")).toDF("k", "lv")
      val nullableRight = Seq(
        (Integer.valueOf(1), "right-1"),
        (null.asInstanceOf[Integer], "right-null")).toDF("k", "rv")
      val df = nullableLeft.join(
        nullableRight, nullableLeft("k") === nullableRight("k"), "left_outer")

      checkAnswer(df, Seq(
        Row(1, "left-1", 1, "right-1"),
        Row(null, "left-null-1", null, null),
        Row(null, "left-null-2", null, null)))

      val coalescedNullAwareReads = collect(df.queryExecution.executedPlan) {
        case read: AQEShuffleReadExec
            if read.hasCoalescedPartition &&
              read.outputPartitioning.isInstanceOf[CoalescedNullAwareHashPartitioning] =>
          read
      }
      assert(coalescedNullAwareReads.nonEmpty)
    }
  }

  test("AQE preserves coalesced null-aware partitioning for left anti equi-join") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
      SQLConf.SHUFFLE_PARTITIONS.key -> "8",
      SQLConf.SHUFFLE_SPREAD_NULL_JOIN_KEYS_ENABLED.key -> "true",
      SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "1048576") {
      val nullableLeft = Seq(
        (Integer.valueOf(1), "left-1"),
        (Integer.valueOf(2), "left-2"),
        (null.asInstanceOf[Integer], "left-null-1"),
        (null.asInstanceOf[Integer], "left-null-2")).toDF("k", "lv")
      val nullableRight = Seq(
        (Integer.valueOf(1), "right-1"),
        (null.asInstanceOf[Integer], "right-null")).toDF("k", "rv")
      val df = nullableLeft.join(
        nullableRight, nullableLeft("k") === nullableRight("k"), "left_anti")

      checkAnswer(df, Seq(
        Row(2, "left-2"),
        Row(null, "left-null-1"),
        Row(null, "left-null-2")))

      val coalescedNullAwareReads = collect(df.queryExecution.executedPlan) {
        case read: AQEShuffleReadExec
            if read.hasCoalescedPartition &&
              read.outputPartitioning.isInstanceOf[CoalescedNullAwareHashPartitioning] =>
          read
      }
      assert(coalescedNullAwareReads.nonEmpty)
    }
  }

  test("SPARK-35794: Allow custom plugin for cost evaluator") {
    CostEvaluator.instantiate(
      classOf[SimpleShuffleSortCostEvaluator].getCanonicalName, spark.sparkContext.getConf)
    intercept[IllegalArgumentException] {
      CostEvaluator.instantiate(
        classOf[InvalidCostEvaluator].getCanonicalName, spark.sparkContext.getConf)
    }

    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "80") {
      val query = "SELECT * FROM testData join testData2 ON key = a where value = '1'"

      withSQLConf(SQLConf.ADAPTIVE_CUSTOM_COST_EVALUATOR_CLASS.key ->
        "org.apache.spark.sql.execution.adaptive.SimpleShuffleSortCostEvaluator") {
        val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(query)
        val smj = findTopLevelSortMergeJoin(plan)
        assert(smj.size == 1)
        val bhj = findTopLevelBroadcastHashJoin(adaptivePlan)
        assert(bhj.size == 1)
        checkNumLocalShuffleReads(adaptivePlan)
      }

      withSQLConf(SQLConf.ADAPTIVE_CUSTOM_COST_EVALUATOR_CLASS.key ->
        "org.apache.spark.sql.execution.adaptive.InvalidCostEvaluator") {
        intercept[IllegalArgumentException] {
          runAdaptiveAndVerifyResult(query)
        }
      }
    }
  }

  test("SPARK-36020: Check logical link in remove redundant projects") {
    withTempView("t") {
      spark.range(10).selectExpr("id % 10 as key", "cast(id * 2 as int) as a",
        "cast(id * 3 as int) as b", "array(id, id + 1, id + 3) as c").createOrReplaceTempView("t")
      withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "800") {
        val query =
          """
            |WITH tt AS (
            | SELECT key, a, b, explode(c) AS c FROM t
            |)
            |SELECT t1.key, t1.c, t2.key, t2.c
            |FROM (SELECT a, b, c, key FROM tt WHERE a > 1) t1
            |JOIN (SELECT a, b, c, key FROM tt) t2
            |  ON t1.key = t2.key
            |""".stripMargin
        val (origin, adaptive) = runAdaptiveAndVerifyResult(query)
        assert(findTopLevelSortMergeJoin(origin).size == 1)
        assert(findTopLevelBroadcastHashJoin(adaptive).size == 1)
      }
    }
  }

  test("SPARK-35874: AQE Shuffle should wait for its subqueries to finish before materializing") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      val query = "SELECT b FROM testData2 DISTRIBUTE BY (b, (SELECT max(key) FROM testData))"
      runAdaptiveAndVerifyResult(query)
    }
  }

  test("SPARK-36032: Use inputPlan instead of currentPhysicalPlan to initialize logical link") {
    withTempView("v") {
      spark.sparkContext.parallelize(
        (1 to 10).map(i => TestData(i, i.toString)), 2)
        .toDF("c1", "c2").createOrReplaceTempView("v")

      Seq("-1", "10000").foreach { aqeBhj =>
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> aqeBhj,
          SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
          val (origin, adaptive) = runAdaptiveAndVerifyResult(
            """
              |SELECT * FROM v t1 JOIN (
              | SELECT c1 + 1 as c3 FROM v
              |)t2 ON t1.c1 = t2.c3
              |SORT BY c1
          """.stripMargin)
          if (aqeBhj.toInt < 0) {
            // 1 sort since spark plan has no shuffle for SMJ
            assert(findTopLevelSort(origin).size == 1)
            // 2 sorts in SMJ
            assert(findTopLevelSort(adaptive).size == 2)
          } else {
            assert(findTopLevelSort(origin).size == 1)
            // 1 sort at top node and BHJ has no sort
            assert(findTopLevelSort(adaptive).size == 1)
          }
        }
      }
    }
  }

  test("SPARK-36424: Support eliminate limits in AQE Optimizer") {
    withTempView("v") {
      spark.sparkContext.parallelize(
        (1 to 10).map(i => TestData(i, if (i > 2) "2" else i.toString)), 2)
        .toDF("c1", "c2").createOrReplaceTempView("v")

      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.SHUFFLE_PARTITIONS.key -> "3") {
        val (origin1, adaptive1) = runAdaptiveAndVerifyResult(
          """
            |SELECT c2, sum(c1) FROM v GROUP BY c2 LIMIT 5
          """.stripMargin)
        assert(findTopLevelLimit(origin1).size == 1)
        assert(findTopLevelLimit(adaptive1).isEmpty)

        // eliminate limit through filter
        val (origin2, adaptive2) = runAdaptiveAndVerifyResult(
          """
            |SELECT c2, sum(c1) FROM v GROUP BY c2 HAVING sum(c1) > 1 LIMIT 5
          """.stripMargin)
        assert(findTopLevelLimit(origin2).size == 1)
        assert(findTopLevelLimit(adaptive2).isEmpty)

        // The strategy of Eliminate Limits batch should be fixedPoint
        val (origin3, adaptive3) = runAdaptiveAndVerifyResult(
          """
            |SELECT * FROM (SELECT c1 + c2 FROM (SELECT DISTINCT * FROM v LIMIT 10086)) LIMIT 20
          """.stripMargin
        )
        assert(findTopLevelLimit(origin3).size == 1)
        assert(findTopLevelLimit(adaptive3).isEmpty)
      }
    }
  }

  test("SPARK-57956: unmaterialized query stage exposes structural maxRows, not the estimate") {
    // Build a LogicalQueryStage whose underlying stage is never materialized. Its computeStats()
    // falls back to the logical plan's cost estimate - here an under-count of 0 rows - which must
    // NOT be promoted to a hard maxRows bound. Otherwise EliminateLimits would drop a LIMIT that
    // still needs to be applied once the stage runs (SPARK-57956).
    val output = Seq(AttributeReference("a", IntegerType)())
    val logical = UnderCountLeaf(output)
    val scan = LocalTableScanExec(output, Nil, None)
    val exchange = BroadcastExchangeExec(
      HashedRelationBroadcastMode(output, isNullAware = false), scan)
    val queryStage = LogicalQueryStage(logical, BroadcastQueryStageExec(0, exchange, exchange))

    assert(!queryStage.isMaterialized)
    // The under-counted estimate is what computeStats() surfaces...
    assert(queryStage.stats.rowCount.contains(BigInt(0)))
    // ...but maxRows must remain the structural bound (2), not the estimate (0).
    assert(queryStage.maxRows.contains(2L),
      "an unmaterialized stage must expose its structural maxRows, not the row-count estimate")

    // Since the structural bound (2) exceeds the limit (1), the LIMIT must be retained. With the
    // estimate wrongly promoted (maxRows = 0), EliminateLimits would instead drop it.
    val limited = GlobalLimit(Literal(1), queryStage)
    assert(EliminateLimits(limited).isInstanceOf[GlobalLimit],
      "LIMIT must be retained when the child's structural row bound exceeds the limit")
  }

  test("SPARK-48037: Fix SortShuffleWriter lacks shuffle write related metrics " +
    "resulting in potentially inaccurate data") {
    withTable("t3") {
      // It would take many extra memory to keep track the checksums for large number of shuffle
      // partitions, which is 16777216 in this case. Instead of keep increasing the test memory in
      // CI jobs, disable order independent shuffle checksum to avoid OOM during test.
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.SHUFFLE_PARTITIONS.key -> (SortShuffleManager
          .MAX_SHUFFLE_OUTPUT_PARTITIONS_FOR_SERIALIZED_MODE + 1).toString,
        SQLConf.SHUFFLE_ORDER_INDEPENDENT_CHECKSUM_ENABLED.key -> "false",
        SQLConf.SHUFFLE_CHECKSUM_MISMATCH_FULL_RETRY_ENABLED.key -> "false") {
        sql("CREATE TABLE t3 USING PARQUET AS SELECT id FROM range(2)")
        val (plan, adaptivePlan) = runAdaptiveAndVerifyResult(
          """
            |SELECT id, count(*)
            |FROM t3
            |GROUP BY id
            |LIMIT 1
            |""".stripMargin, skipCheckAnswer = true)
        // The shuffle stage produces two rows and the limit operator should not been optimized out.
        assert(findTopLevelLimit(plan).size == 1)
        assert(findTopLevelLimit(adaptivePlan).size == 1)
      }
    }
  }

  test("SPARK-37063: OptimizeSkewInRebalancePartitions support optimize non-root node") {
    withTempView("v") {
      withSQLConf(
        SQLConf.ADAPTIVE_OPTIMIZE_SKEWS_IN_REBALANCE_PARTITIONS_ENABLED.key -> "true",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1") {
        spark.sparkContext.parallelize(
          (1 to 10).map(i => TestData(if (i > 2) 2 else i, i.toString)), 2)
          .toDF("c1", "c2").createOrReplaceTempView("v")

        def checkRebalance(query: String, numShufflePartitions: Int): Unit = {
          val (_, adaptive) = runAdaptiveAndVerifyResult(query)
          assert(adaptive.collect {
            case sort: SortExec => sort
          }.size == 1)
          val read = collect(adaptive) {
            case read: AQEShuffleReadExec => read
          }
          assert(read.size == 1)
          assert(read.head.partitionSpecs.forall(_.isInstanceOf[PartialReducerPartitionSpec]))
          assert(read.head.partitionSpecs.size == numShufflePartitions)
        }

        withSQLConf(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "50") {
          checkRebalance("SELECT /*+ REBALANCE(c1) */ * FROM v SORT BY c1", 2)
          checkRebalance("SELECT /*+ REBALANCE */ * FROM v SORT BY c1", 2)
        }
      }
    }
  }

  test("SPARK-37357: Add small partition factor for rebalance partitions") {
    withTempView("v") {
      withSQLConf(
        SQLConf.ADAPTIVE_OPTIMIZE_SKEWS_IN_REBALANCE_PARTITIONS_ENABLED.key -> "true",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
        spark.sparkContext.parallelize(
          (1 to 8).map(i => TestData(if (i > 2) 2 else i, i.toString)), 3)
          .toDF("c1", "c2").createOrReplaceTempView("v")

        def checkAQEShuffleReadExists(query: String, exists: Boolean): Unit = {
          val (_, adaptive) = runAdaptiveAndVerifyResult(query)
          assert(
            collect(adaptive) {
              case read: AQEShuffleReadExec => read
            }.nonEmpty == exists)
        }

        withSQLConf(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "200") {
          withSQLConf(SQLConf.ADAPTIVE_REBALANCE_PARTITIONS_SMALL_PARTITION_FACTOR.key -> "0.5") {
            // block size: [88, 97, 97]
            checkAQEShuffleReadExists("SELECT /*+ REBALANCE(c1) */ * FROM v", false)
          }
          withSQLConf(SQLConf.ADAPTIVE_REBALANCE_PARTITIONS_SMALL_PARTITION_FACTOR.key -> "0.2") {
            // block size: [88, 97, 97]
            checkAQEShuffleReadExists("SELECT /*+ REBALANCE(c1) */ * FROM v", true)
          }
        }
      }
    }
  }

  test("SPARK-37742: AQE reads invalid InMemoryRelation stats and mistakenly plans BHJ") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "1048584",
      SQLConf.ADAPTIVE_OPTIMIZER_EXCLUDED_RULES.key -> AQEPropagateEmptyRelation.ruleName) {
      // Spark estimates a string column as 20 bytes so with 60k rows, these relations should be
      // estimated at ~120m bytes which is greater than the broadcast join threshold.
      val joinKeyOne = "00112233445566778899"
      val joinKeyTwo = "11223344556677889900"
      Seq.fill(60000)(joinKeyOne).toDF("key")
        .createOrReplaceTempView("temp")
      Seq.fill(60000)(joinKeyTwo).toDF("key")
        .createOrReplaceTempView("temp2")

      Seq(joinKeyOne).toDF("key").createOrReplaceTempView("smallTemp")
      spark.sql("SELECT key as newKey FROM temp").persist()

      // This query is trying to set up a situation where there are three joins.
      // The first join will join the cached relation with a smaller relation.
      // The first join is expected to be a broadcast join since the smaller relation will
      // fit under the broadcast join threshold.
      // The second join will join the first join with another relation and is expected
      // to remain as a sort-merge join.
      // The third join will join the cached relation with another relation and is expected
      // to remain as a sort-merge join.
      val query =
      s"""
         |SELECT t3.newKey
         |FROM
         |  (SELECT t1.newKey
         |  FROM (SELECT key as newKey FROM temp) as t1
         |        JOIN
         |        (SELECT key FROM smallTemp) as t2
         |        ON t1.newKey = t2.key
         |  ) as t3
         |  JOIN
         |  (SELECT key FROM temp2) as t4
         |  ON t3.newKey = t4.key
         |UNION
         |SELECT t1.newKey
         |FROM
         |    (SELECT key as newKey FROM temp) as t1
         |    JOIN
         |    (SELECT key FROM temp2) as t2
         |    ON t1.newKey = t2.key
         |""".stripMargin
      val df = spark.sql(query)
      df.collect()
      val adaptivePlan = df.queryExecution.executedPlan
      val bhj = findTopLevelBroadcastHashJoin(adaptivePlan)
      assert(bhj.length == 1)
    }
  }

  test("SPARK-37328: skew join with 3 tables") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.SKEW_JOIN_SKEWED_PARTITION_THRESHOLD.key -> "100",
      SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "100",
      SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1",
      SQLConf.SHUFFLE_PARTITIONS.key -> "10") {
      withTempView("skewData1", "skewData2", "skewData3") {
        spark
          .range(0, 1000, 1, 10)
          .selectExpr("id % 3 as key1", "id % 3 as value1")
          .createOrReplaceTempView("skewData1")
        spark
          .range(0, 1000, 1, 10)
          .selectExpr("id % 1 as key2", "id as value2")
          .createOrReplaceTempView("skewData2")
        spark
          .range(0, 1000, 1, 10)
          .selectExpr("id % 1 as key3", "id as value3")
          .createOrReplaceTempView("skewData3")

        // skewedJoin doesn't happen in last stage
        val (_, adaptive1) =
          runAdaptiveAndVerifyResult("SELECT key1 FROM skewData1 JOIN skewData2 ON key1 = key2 " +
            "JOIN skewData3 ON value2 = value3")
        val shuffles1 = collect(adaptive1) {
          case s: ShuffleExchangeExec => s
        }
        assert(shuffles1.size == 4)
        val smj1 = findTopLevelSortMergeJoin(adaptive1)
        assert(smj1.size == 2 && smj1.last.isSkewJoin && !smj1.head.isSkewJoin)

        // Query has two skewJoin in two continuous stages.
        val (_, adaptive2) =
          runAdaptiveAndVerifyResult("SELECT key1 FROM skewData1 JOIN skewData2 ON key1 = key2 " +
            "JOIN skewData3 ON value1 = value3")
        val shuffles2 = collect(adaptive2) {
          case s: ShuffleExchangeExec => s
        }
        assert(shuffles2.size == 4)
        val smj2 = findTopLevelSortMergeJoin(adaptive2)
        assert(smj2.size == 2 && smj2.forall(_.isSkewJoin))
      }
    }
  }

  test("SPARK-37652: optimize skewed join through union") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.SKEW_JOIN_SKEWED_PARTITION_THRESHOLD.key -> "100",
      SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "100") {
      withTempView("skewData1", "skewData2") {
        spark
          .range(0, 1000, 1, 10)
          .selectExpr("id % 3 as key1", "id as value1")
          .createOrReplaceTempView("skewData1")
        spark
          .range(0, 1000, 1, 10)
          .selectExpr("id % 1 as key2", "id as value2")
          .createOrReplaceTempView("skewData2")

        def checkSkewJoin(query: String, joinNums: Int, optimizeSkewJoinNums: Int): Unit = {
          val (_, innerAdaptivePlan) = runAdaptiveAndVerifyResult(query)
          val joins = findTopLevelSortMergeJoin(innerAdaptivePlan)
          val optimizeSkewJoins = joins.filter(_.isSkewJoin)
          assert(joins.size == joinNums && optimizeSkewJoins.size == optimizeSkewJoinNums)
        }

        // skewJoin union skewJoin
        checkSkewJoin(
          "SELECT key1 FROM skewData1 JOIN skewData2 ON key1 = key2 " +
            "UNION ALL SELECT key2 FROM skewData1 JOIN skewData2 ON key1 = key2", 2, 2)

        // skewJoin union aggregate
        checkSkewJoin(
          "SELECT key1 FROM skewData1 JOIN skewData2 ON key1 = key2 " +
            "UNION ALL SELECT key2 FROM skewData2 GROUP BY key2", 1, 1)

        // skewJoin1 union (skewJoin2 join aggregate)
        // skewJoin2's split would break the join above it, so only skewJoin2 is skipped
        checkSkewJoin(
          "SELECT key1 FROM skewData1 JOIN skewData2 ON key1 = key2 UNION ALL " +
            "SELECT key1 from (SELECT key1 FROM skewData1 JOIN skewData2 ON key1 = key2) tmp1 " +
            "JOIN (SELECT key2 FROM skewData2 GROUP BY key2) tmp2 ON key1 = key2", 3, 1)
      }
    }
  }

  test("SPARK-38162: Optimize one row plan in AQE Optimizer") {
    withTempView("v") {
      spark.sparkContext.parallelize(
        (1 to 4).map(i => TestData(i, i.toString)), 2)
        .toDF("c1", "c2").createOrReplaceTempView("v")

      // remove sort
      val (origin1, adaptive1) = runAdaptiveAndVerifyResult(
        """
          |SELECT * FROM v where c1 = 1 order by c1, c2
          |""".stripMargin)
      assert(findTopLevelSort(origin1).size == 1)
      assert(findTopLevelSort(adaptive1).isEmpty)

      // convert group only aggregate to project
      val (origin2, adaptive2) = runAdaptiveAndVerifyResult(
        """
          |SELECT distinct c1 FROM (SELECT /*+ repartition(c1) */ * FROM v where c1 = 1)
          |""".stripMargin)
      assert(findTopLevelAggregate(origin2).size == 2)
      assert(findTopLevelAggregate(adaptive2).isEmpty)

      // remove distinct in aggregate
      val (origin3, adaptive3) = runAdaptiveAndVerifyResult(
        """
          |SELECT sum(distinct c1) FROM (SELECT /*+ repartition(c1) */ * FROM v where c1 = 1)
          |""".stripMargin)
      assert(findTopLevelAggregate(origin3).size == 4)
      assert(findTopLevelAggregate(adaptive3).size == 2)

      // do not optimize if the aggregate is inside query stage
      val (origin4, adaptive4) = runAdaptiveAndVerifyResult(
        """
          |SELECT distinct c1 FROM v where c1 = 1
          |""".stripMargin)
      assert(findTopLevelAggregate(origin4).size == 2)
      assert(findTopLevelAggregate(adaptive4).size == 2)

      val (origin5, adaptive5) = runAdaptiveAndVerifyResult(
        """
          |SELECT sum(distinct c1) FROM v where c1 = 1
          |""".stripMargin)
      assert(findTopLevelAggregate(origin5).size == 4)
      assert(findTopLevelAggregate(adaptive5).size == 4)
    }
  }

  test("SPARK-39551: Invalid plan check - invalid broadcast query stage") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      val (_, adaptivePlan) = runAdaptiveAndVerifyResult(
        """
          |SELECT /*+ BROADCAST(t3) */ t3.b, count(t3.a) FROM testData2 t1
          |INNER JOIN testData2 t2
          |ON t1.b = t2.b AND t1.a = 0
          |RIGHT OUTER JOIN testData2 t3
          |ON t1.a > t3.a
          |GROUP BY t3.b
        """.stripMargin
      )
      assert(findTopLevelBroadcastNestedLoopJoin(adaptivePlan).size == 1)
    }
  }

  test("SPARK-48155: AQEPropagateEmptyRelation check remained child for join") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      // Before SPARK-48155, since the AQE will call ValidateSparkPlan,
      // all AQE optimize rule won't work and return the origin plan.
      // After SPARK-48155, Spark avoid invalid propagate of empty relation.
      // Then the UNION first child empty relation can be propagate correctly
      // and the JOIN won't be propagated since will generated a invalid plan.
      val (_, adaptivePlan) = runAdaptiveAndVerifyResult(
        """
          |SELECT /*+ BROADCAST(t3) */ t3.b, count(t3.a) FROM testData2 t1
          |INNER JOIN (
          |  SELECT * FROM testData2
          |  WHERE b = 0
          |  UNION ALL
          |  SELECT * FROM testData2
          |  WHErE b != 0
          |) t2
          |ON t1.b = t2.b AND t1.a = 0
          |RIGHT OUTER JOIN testData2 t3
          |ON t1.a > t3.a
          |GROUP BY t3.b
        """.stripMargin
      )
      assert(findTopLevelBroadcastNestedLoopJoin(adaptivePlan).size == 1)
      assert(findTopLevelUnion(adaptivePlan).isEmpty)
    }

    withSQLConf(
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "100") {
      withTempView("t1", "t2", "t3", "t4") {
        Seq(1).toDF().createOrReplaceTempView("t1")
        spark.range(100).createOrReplaceTempView("t2")
        spark.range(2).createOrReplaceTempView("t3")
        spark.range(2).createOrReplaceTempView("t4")
        val (_, adaptivePlan) = runAdaptiveAndVerifyResult(
          """
            |SELECT tt2.value
            |FROM (
            |  SELECT value
            |  FROM t1
            |  WHERE NOT EXISTS (
            |      SELECT 1
            |      FROM (
            |        SELECT t2.id
            |        FROM t2
            |          JOIN t3 ON t2.id = t3.id
            |        AND t2.id > 100
            |      ) tt
            |      WHERE t1.value = tt.id
            |    )
            |    AND t1.value = 1
            |) tt2
            |  LEFT JOIN t4 ON tt2.value = t4.id
            |""".stripMargin
        )
        assert(findTopLevelBroadcastNestedLoopJoin(adaptivePlan).size == 1)
      }
    }
  }

  test("SPARK-53618: AQEPropagateEmptyRelation keeps a false full outer join over a " +
    "broadcast stage") {
    // Exclude the regular rule so that the join is still there when AQE re-optimizes.
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> PropagateEmptyRelation.ruleName) {
      Seq("t1" -> BuildLeft, "t2" -> BuildRight).foreach { case (broadcastSide, buildSide) =>
        val df = sql(
          s"""
             |SELECT /*+ BROADCAST($broadcastSide) */ * FROM testData2 t1
             |FULL OUTER JOIN testData3 t2 ON false
           """.stripMargin)
        val logicalJoin = df.queryExecution.optimizedPlan.collectFirst {
          case join: Join => join
        }.getOrElse(fail("expected the full outer join to survive the regular optimizer"))
        assert(logicalJoin.joinType == FullOuter)
        assert(logicalJoin.condition.contains(Literal.FalseLiteral))

        checkAnswer(df,
          testData2.collect().map(r => Row(r(0), r(1), null, null)).toSeq ++
            testData3.collect().map(r => Row(null, null, r(0), r(1))))

        val adaptivePlan = stripAQEPlan(df.queryExecution.executedPlan)
        val joins = findTopLevelBroadcastNestedLoopJoin(adaptivePlan)
        assert(joins.size == 1)
        val join = joins.head.asInstanceOf[BroadcastNestedLoopJoinExec]
        assert(join.buildSide == buildSide)
        val broadcastStage = (if (buildSide == BuildLeft) join.left else join.right) match {
          case stage: BroadcastQueryStageExec => stage
          case other => fail(s"expected a broadcast query stage but got $other")
        }

        // A broadcast stage can't be executed without the join, on whichever side it is. The
        // rule is called directly as AQE silently falls back to the previous plan when
        // re-optimization produces an invalid one.
        val stagedJoin = if (buildSide == BuildLeft) {
          logicalJoin.copy(left = LogicalQueryStage(logicalJoin.left, broadcastStage))
        } else {
          logicalJoin.copy(right = LogicalQueryStage(logicalJoin.right, broadcastStage))
        }
        assert(AQEPropagateEmptyRelation(stagedJoin).fastEquals(stagedJoin))

        // Without a broadcast stage the same join is still rewritten.
        val rewritten = AQEPropagateEmptyRelation(logicalJoin)
        assert(rewritten.isInstanceOf[Union], rewritten)
        assert(rewritten.output == logicalJoin.output)
      }
    }
  }

  test("SPARK-39915: Dataset.repartition(N) may not create N partitions") {
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "6") {
      // partitioning:  HashPartitioning
      // shuffleOrigin: REPARTITION_BY_NUM
      assert(spark.range(0).repartition(5, $"id").rdd.getNumPartitions == 5)
      // shuffleOrigin: REPARTITION_BY_COL
      // The minimum partition number after AQE coalesce is 1
      assert(spark.range(0).repartition($"id").rdd.getNumPartitions == 1)
      // through project
      assert(spark.range(0).selectExpr("id % 3 as c1", "id % 7 as c2")
        .repartition(5, $"c1").select($"c2").rdd.getNumPartitions == 5)

      // partitioning:  RangePartitioning
      // shuffleOrigin: REPARTITION_BY_NUM
      // The minimum partition number of RangePartitioner is 1
      assert(spark.range(0).repartitionByRange(5, $"id").rdd.getNumPartitions == 1)
      // shuffleOrigin: REPARTITION_BY_COL
      assert(spark.range(0).repartitionByRange($"id").rdd.getNumPartitions == 1)

      // partitioning:  RoundRobinPartitioning
      // shuffleOrigin: REPARTITION_BY_NUM
      assert(spark.range(0).repartition(5).rdd.getNumPartitions == 5)
      // shuffleOrigin: REBALANCE_PARTITIONS_BY_NONE
      assert(spark.range(0).repartition().rdd.getNumPartitions == 1)
      // through project
      assert(spark.range(0).selectExpr("id % 3 as c1", "id % 7 as c2")
        .repartition(5).select($"c2").rdd.getNumPartitions == 5)

      // partitioning:  SinglePartition
      assert(spark.range(0).repartition(1).rdd.getNumPartitions == 1)
    }
  }

  test("SPARK-39915: Ensure the output partitioning is user-specified") {
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "3",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      val df1 = spark.range(1).selectExpr("id as c1")
      val df2 = spark.range(1).selectExpr("id as c2")
      val df = df1.join(df2, col("c1") === col("c2")).repartition(3, col("c1"))
      assert(df.rdd.getNumPartitions == 3)
    }
  }

  test("SPARK-42778: QueryStageExec should respect supportsRowBased") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_FORCE_APPLY.key -> "true") {
      withTempView("t") {
        Seq(1).toDF("c1").createOrReplaceTempView("t")
        spark.catalog.cacheTable("t")
        val df = spark.table("t")
        df.collect()
        assert(collect(df.queryExecution.executedPlan) {
          case c: ColumnarToRowExec => c
        }.isEmpty)
      }
    }
  }

  test("SPARK-42101: Apply AQE if contains nested AdaptiveSparkPlanExec") {
    withSQLConf(SQLConf.CAN_CHANGE_CACHED_PLAN_OUTPUT_PARTITIONING.key -> "true") {
      val df = spark.range(3).repartition().cache()
      assert(df.sortWithinPartitions("id")
        .queryExecution.executedPlan.isInstanceOf[AdaptiveSparkPlanExec])
    }
  }

  test("SPARK-42101: Make AQE support InMemoryTableScanExec") {
    withSQLConf(
        SQLConf.CAN_CHANGE_CACHED_PLAN_OUTPUT_PARTITIONING.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      val df1 = spark.range(10).selectExpr("cast(id as string) c1")
      val df2 = spark.range(10).selectExpr("cast(id as string) c2")
      val cached = df1.join(df2, $"c1" === $"c2").cache()

      def checkShuffleAndSort(firstAccess: Boolean): Unit = {
        val df = cached.groupBy("c1").agg(max($"c2"))
        val initialExecutedPlan = df.queryExecution.executedPlan
        assert(collect(initialExecutedPlan) {
          case s: ShuffleExchangeLike => s
        }.size == (if (firstAccess) 1 else 0))
        assert(collect(initialExecutedPlan) {
          case s: SortExec => s
        }.size == (if (firstAccess) 2 else 0))
        assert(collect(initialExecutedPlan) {
          case i: InMemoryTableScanLike => i
        }.head.isMaterialized != firstAccess)

        df.collect()
        val finalExecutedPlan = df.queryExecution.executedPlan
        assert(collect(finalExecutedPlan) {
          case s: ShuffleExchangeLike => s
        }.isEmpty)
        assert(collect(finalExecutedPlan) {
          case s: SortExec => s
        }.isEmpty)
        assert(collect(initialExecutedPlan) {
          case i: InMemoryTableScanLike => i
        }.head.isMaterialized)
      }

      // first access cache
      checkShuffleAndSort(firstAccess = true)

      // access a materialized cache
      checkShuffleAndSort(firstAccess = false)
    }
  }

  test("SPARK-42101: Do not coalesce shuffle partition if other side is TableCacheQueryStage") {
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "3",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.CAN_CHANGE_CACHED_PLAN_OUTPUT_PARTITIONING.key -> "true",
        SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1") {
      withTempView("v1", "v2") {
        Seq(1, 2).toDF("c1").repartition(3, $"c1").cache().createOrReplaceTempView("v1")
        Seq(1, 2).toDF("c2").createOrReplaceTempView("v2")

        val df = spark.sql("SELECT * FROM v1 JOIN v2 ON v1.c1 = v2.c2")
        df.collect()
        val finalPlan = df.queryExecution.executedPlan
        assert(collect(finalPlan) {
          case q: ShuffleQueryStageExec => q
        }.size == 1)
        assert(collect(finalPlan) {
          case r: AQEShuffleReadExec => r
        }.isEmpty)
      }
    }
  }

  test("SPARK-42101: Coalesce shuffle partition with union even if exists TableCacheQueryStage") {
    withSQLConf(SQLConf.CAN_CHANGE_CACHED_PLAN_OUTPUT_PARTITIONING.key -> "true",
        SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1") {
      val cached = Seq(1).toDF("c").cache()
      val df = Seq(2).toDF("c").repartition($"c").unionAll(cached)
      df.collect()
      assert(collect(df.queryExecution.executedPlan) {
        case r @ AQEShuffleReadExec(_: ShuffleQueryStageExec, _) => r
      }.size == 1)
      assert(collect(df.queryExecution.executedPlan) {
        case c: TableCacheQueryStageExec => c
      }.size == 1)
    }
  }

  test("SPARK-43026: Apply AQE with non-exchange table cache") {
    Seq(true, false).foreach { canChangeOP =>
      withSQLConf(SQLConf.CAN_CHANGE_CACHED_PLAN_OUTPUT_PARTITIONING.key -> canChangeOP.toString) {
        // No exchange, no need for AQE
        val df = spark.range(0).cache()
        df.collect()
        assert(!df.queryExecution.executedPlan.isInstanceOf[AdaptiveSparkPlanExec])
        // Has exchange, apply AQE
        val df2 = spark.range(0).repartition(1).cache()
        df2.collect()
        assert(df2.queryExecution.executedPlan.isInstanceOf[AdaptiveSparkPlanExec])
      }
    }
  }

  test("SPARK-43376: Improve reuse subquery with table cache") {
    withSQLConf(SQLConf.CAN_CHANGE_CACHED_PLAN_OUTPUT_PARTITIONING.key -> "true") {
      withTable("t1", "t2") {
        withCache("t1") {
          Seq(1).toDF("c1").cache().createOrReplaceTempView("t1")
          Seq(2).toDF("c2").createOrReplaceTempView("t2")

          val (_, adaptive) = runAdaptiveAndVerifyResult(
            "SELECT * FROM t1 WHERE c1 < (SELECT c2 FROM t2)")
          assert(findReusedSubquery(adaptive).size == 1)
        }
      }
    }
  }

  test("SPARK-44040: Fix compute stats when AggregateExec nodes above QueryStageExec") {
    val emptyDf = spark.range(1).where("false")
    val aggDf1 = emptyDf.agg(sum("id").as("id")).withColumn("name", lit("df1"))
    val aggDf2 = emptyDf.agg(sum("id").as("id")).withColumn("name", lit("df2"))
    val unionDF = aggDf1.union(aggDf2)
    checkAnswer(unionDF.select("id").distinct(), Seq(Row(null)))
  }

  test("Collect twice on the same dataframe with no AQE plan changes") {
    val df = spark.sql("SELECT * FROM testData join testData2 ON key = a")
    df.collect()
    val plan1 = df.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec].executedPlan
    df.collect()
    val plan2 = df.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec].executedPlan
    assert(plan1.isInstanceOf[ResultQueryStageExec])
    assert(plan2.isInstanceOf[ResultQueryStageExec])
    assert(plan1 ne plan2)
    assert(plan1.asInstanceOf[ResultQueryStageExec].plan
      .fastEquals(plan2.asInstanceOf[ResultQueryStageExec].plan))
  }

  test("Two different collect actions on same dataframe") {
    val df = spark.sql("SELECT * FROM testData join testData2 ON key = a")
    val adaptivePlan = df.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
    val res1 = adaptivePlan.execute().collect()
    val plan1 = adaptivePlan.executedPlan
    val res2 = adaptivePlan.executeTake(1)
    val plan2 = adaptivePlan.executedPlan
    assert (res1.length != res2.length)
    assert(plan1.isInstanceOf[ResultQueryStageExec])
    assert(plan2.isInstanceOf[ResultQueryStageExec])
    assert(plan1 ne plan2)
    assert(plan1.asInstanceOf[ResultQueryStageExec].plan
      .fastEquals(plan2.asInstanceOf[ResultQueryStageExec].plan))
  }

  test("SPARK-47247: coalesce differently for BNLJ") {
    Seq(true, false).foreach { expectCoalesce =>
      val minPartitionSize = if (expectCoalesce) "64MB" else "1B"
      withSQLConf(
        SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "64MB",
        SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_SIZE.key -> minPartitionSize) {
        val (_, adaptivePlan) = runAdaptiveAndVerifyResult(
          "SELECT /*+ broadcast(testData2) */ * " +
            "FROM (SELECT value v, max(key) k from testData group by value) " +
            "JOIN testData2 ON k + a > 0")
        val bnlj = findTopLevelBroadcastNestedLoopJoin(adaptivePlan)
        assert(bnlj.size == 1)
        val coalescedReads = collect(adaptivePlan) {
          case read: AQEShuffleReadExec if read.isCoalescedRead => read
        }
        assert(coalescedReads.nonEmpty == expectCoalesce)
      }
    }
  }

  test("coalesce shuffle partitions under a broadcast range join") {
    // Same shape as the BNLJ coalesce test: a shuffled aggregate probes a tiny build side.
    // The join multiplies rows, so the target size is the minimum partition size.
    Seq(true, false).foreach { expectCoalesce =>
      val minPartitionSize = if (expectCoalesce) "64MB" else "1B"
      withSQLConf(
        SQLConf.BROADCAST_RANGE_JOIN_ENABLED.key -> "true",
        SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "64MB",
        SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_SIZE.key -> minPartitionSize) {
        val (_, adaptivePlan) = runAdaptiveAndVerifyResult(
          "SELECT * FROM (SELECT value v, max(key) k FROM testData GROUP BY value) t " +
            "JOIN (SELECT id AS a FROM range(1)) u ON t.k > u.a")
        assert(collect(adaptivePlan) {
          case j: BroadcastRangeJoinExec => j
        }.size == 1, adaptivePlan)
        val coalescedReads = collect(adaptivePlan) {
          case read: AQEShuffleReadExec if read.isCoalescedRead => read
        }
        assert(coalescedReads.nonEmpty == expectCoalesce, adaptivePlan)
      }
    }
  }

  test("coalesce shuffle partitions under a broadcast range join over a union") {
    // A range join does not need compatible child partitioning, so its streamed side's
    // shuffle stages are still coalesced when the streamed side is a union of a shuffled
    // aggregate and a branch that is not a query stage. Without the range join's case in
    // childrenNeedCompatiblePartitioning, the whole subtree would fall to `case _ =>
    // Seq.empty` and no shuffle would be coalesced.
    Seq(true, false).foreach { expectCoalesce =>
      val minPartitionSize = if (expectCoalesce) "64MB" else "1B"
      withSQLConf(
        SQLConf.BROADCAST_RANGE_JOIN_ENABLED.key -> "true",
        SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "64MB",
        SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_SIZE.key -> minPartitionSize) {
        val (_, adaptivePlan) = runAdaptiveAndVerifyResult(
          "SELECT * FROM ((SELECT value v, max(key) k FROM testData GROUP BY value) " +
            "UNION ALL (SELECT 'x' v, id k FROM range(10))) t " +
            "JOIN (SELECT id AS a FROM range(1)) u ON t.k > u.a")
        assert(collect(adaptivePlan) {
          case j: BroadcastRangeJoinExec => j
        }.size == 1, adaptivePlan)
        val coalescedReads = collect(adaptivePlan) {
          case read: AQEShuffleReadExec if read.isCoalescedRead => read
        }
        assert(coalescedReads.nonEmpty == expectCoalesce, adaptivePlan)
      }
    }
  }

  test("SPARK-49979: AQE hang forever when collecting twice on a failed AQE plan") {
    val func: Long => Boolean = (i : Long) => {
      throw new Exception("SPARK-49979")
    }
    withUserDefinedFunction("func" -> true) {
      spark.udf.register("func", func)
      val df1 = spark.range(1024).select($"id".as("key1"))
      val df2 = spark.range(2048).select($"id".as("key2"))
        .withColumn("group_key", $"key2" % 1024)
      val df = df1.filter(expr("func(key1)")).hint("MERGE").join(df2, $"key1" === $"key2")
        .groupBy($"group_key").agg("key1" -> "count")
      intercept[Throwable] {
        df.collect()
      }
      // second collect should not hang forever
      intercept[Throwable] {
        df.collect()
      }
    }
  }

  test("SPARK-50258: Fix output column order changed issue after AQE optimization") {
    withTable("t") {
      sql("SELECT course, year, earnings FROM courseSales").write.saveAsTable("t")
      val df = sql(
        """
          |SELECT year, course, earnings, SUM(earnings) OVER (ORDER BY year, course) AS balance
          |FROM t ORDER BY year, course
          |LIMIT 100
          |""".stripMargin)
      df.collect()

      val plan = df.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
      assert(plan.inputPlan.isInstanceOf[TakeOrderedAndProjectExec])
      assert(plan.finalPhysicalPlan.isInstanceOf[WindowExec])
      plan.inputPlan.output.zip(plan.finalPhysicalPlan.output).foreach { case (o1, o2) =>
        assert(o1.semanticEquals(o2), "Different output column order after AQE optimization")
      }
    }
  }

  test("SPARK-42322: STAGE_MATERIALIZATION_MULTIPLE_FAILURES error class validation") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {

      withTempView("test_table1", "test_table2") {
        import java.lang.reflect.InvocationTargetException

        // Create datasets
        spark.range(100).selectExpr("id", "id % 10 as group_col")
          .createOrReplaceTempView("test_table1")
        spark.range(100).selectExpr("id", "id % 5 as group_col")
          .createOrReplaceTempView("test_table2")

        // Create a simple query to get the plan
        val df = spark.sql("""
          SELECT t1.group_col, COUNT(*) as cnt
          FROM test_table1 t1
          JOIN test_table2 t2 ON t1.group_col = t2.group_col
          GROUP BY t1.group_col
        """)

        // Instead of trying to trigger actual failures, let's directly test the error creation
        val adaptivePlan = df.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]

        // Access the private method to test error creation logic
        val errors = Seq(
          new RuntimeException("Stage 1 materialization failed"),
          new RuntimeException("Stage 2 materialization failed")
        )

        // Use reflection to access and test the cleanUpAndThrowException method
        val cleanUpMethod = classOf[AdaptiveSparkPlanExec].getDeclaredMethod(
          "cleanUpAndThrowException", classOf[Seq[Throwable]], classOf[Option[Int]])
        cleanUpMethod.setAccessible(true)

        val exception = intercept[InvocationTargetException] {
          cleanUpMethod.invoke(adaptivePlan, errors, None)
        }

        // Verify that we get the expected error class for multiple stage failures
        val cause = exception.getCause.asInstanceOf[SparkException]
        assert(cause.getCondition == "STAGE_MATERIALIZATION_MULTIPLE_FAILURES",
          s"Expected STAGE_MATERIALIZATION_MULTIPLE_FAILURES, " +
            s"got: ${cause.getCondition}")
        val errorMessage = cause.getMessage
        assert(errorMessage.contains("Multiple failures (2) in stage materialization:"),
          s"Error message should contain failure count, got: $errorMessage")
        assert(errorMessage.contains("1. RuntimeException: Stage 1 materialization failed"),
          s"Error message should contain first error details, got: $errorMessage")
        assert(errorMessage.contains("2. RuntimeException: Stage 2 materialization failed"),
          s"Error message should contain second error details, got: $errorMessage")
      }
    }
  }

  test("SPARK-52921: Specify outputPartitioning for UnionExec for same output partitoning") {
    def checkResultPartition(
        df: Dataset[Row],
        numUnion: Int,
        numShuffleReader: Int,
        numPartition: Int): Unit = {
      df.collect()
      assert(collect(df.queryExecution.executedPlan) {
        case u: UnionExec => u
      }.size == numUnion)
      assert(collect(df.queryExecution.executedPlan) {
        case r: AQEShuffleReadExec => r
      }.size === numShuffleReader)
      assert(df.rdd.partitions.length === numPartition)
    }

    Seq(true, false).foreach { combineUnionEnabled =>
      val combineUnionConfig = if (combineUnionEnabled) {
        SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> ""
      } else {
        SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
          "org.apache.spark.sql.catalyst.optimizer.CombineUnions"
      }
      // advisory partition size 1048576 has no special meaning, just a big enough value
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
        SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "1048576",
        SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1",
        SQLConf.SHUFFLE_PARTITIONS.key -> "10",
        combineUnionConfig) {
        withTempView("t1", "t2") {
          spark.sparkContext.parallelize((1 to 10).map(i => TestData(i, i.toString)), 2)
            .toDF().createOrReplaceTempView("t1")
          spark.sparkContext.parallelize((1 to 10).map(i => TestData(i, i.toString)), 4)
            .toDF().createOrReplaceTempView("t2")

          val query =
            """
              |SELECT /*+ merge(t2) */ t1.key, t2.key FROM t1 JOIN t2 ON t1.key = t2.key
              |UNION ALL
              |SELECT key, count(*) FROM t2 GROUP BY key
              |UNION ALL
              |SELECT * FROM t1
              |""".stripMargin

          val correctResults = withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "false") {
            checkResultPartition(
              sql(query),
              numUnion = if (combineUnionEnabled) 1 else 2,
              numShuffleReader = 3,
              numPartition = 1 + 1 + 2)

            sql(query).collect()
          }

          withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true") {
            checkResultPartition(
              sql(query),
              numUnion = if (combineUnionEnabled) 1 else 2,
              numShuffleReader = 3,
              // If `combineUnionEnabled` is false, there are 2 unions.
              // The inner union has 1 partition because its children have the same partitioning:
              // CoalescedHashPartitioning(HashPartitioning(key, 10), CoalescedBoundary(0,10)).
              // The outer union has 1 (inner union) + 2 (t1) partitions.
              //
              // If `combineUnionEnabled` is true, there is only 1 union. As the children have
              // different partitioning, the union will have sum of children partitions.
              numPartition = if (combineUnionEnabled) 1 + 1 + 2 else 1 + 2)

            checkAnswer(sql(query), correctResults)
          }
        }
      }
    }
  }

  test("SPARK-57996: CoalesceShufflePartitions should coalesce partitioning-aware UnionExec " +
    "children as a single group") {
    // A UNION ALL of two aggregates on the same key, feeding a downstream aggregate on that key.
    // With UNION_OUTPUT_PARTITIONING on, the union reports the shared HashPartitioning that the
    // outer aggregate relies on. The two children have very different data sizes, so coalescing
    // them independently would produce different partition counts, breaking co-partitioning and
    // causing AQE to revert the coalescing. They must be coalesced together as a single group.
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
      SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "1048576",
      SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "2",
      SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_SIZE.key -> "1",
      SQLConf.SHUFFLE_PARTITIONS.key -> "10") {
      withTable("t1", "t2") {
        sql("CREATE TABLE t1 USING parquet AS SELECT id AS c1, uuid() AS c2 FROM range(10)")
        sql("CREATE TABLE t2 USING parquet AS SELECT id AS c1, uuid() AS c2 FROM range(100)")

        val query =
          """
            |SELECT c1, c2 FROM (
            |  SELECT c1, c2 FROM t1 GROUP BY c1, c2
            |  UNION ALL
            |  SELECT c1, c2 FROM t2 GROUP BY c1, c2
            |) GROUP BY c1, c2
            |""".stripMargin

        val correctResults = withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "false") {
          sql(query).collect()
        }

        withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true") {
          val df = sql(query)
          df.collect()
          val reads = collect(df.queryExecution.executedPlan) {
            case r: AQEShuffleReadExec => r
          }
          // Both union children are coalesced (the plan is not reverted) and to the same number
          // of partitions, so they remain co-partitioned.
          assert(reads.size === 2)
          assert(reads.forall(_.hasCoalescedPartition))
          assert(reads.map(_.partitionSpecs.length).distinct.length === 1)
          checkAnswer(df, correctResults)
        }
      }
    }
  }

  test("SPARK-59122: query stage preparation keeps the union barriers around EnsureRequirements") {
    // `EnsureRequirements` asks a `UnionExec` what it reports, and `StampUnionDecisions` freezes
    // that answer so every rule below it and the execution read what the exchanges were planned
    // against. `SnapshotUnionPreparationConf` has to run first, or the value the stamp reads
    // is whatever `conf` says by then rather than the one `EnsureRequirements` saw. Shuffle
    // push-down runs under that snapshot before the stamp fixes the rebuilt unions. An injected
    // rule cannot land between these preparation rules, but an edit to the list can. AQE builds
    // its own list, and `UnionCodegenSuite` covers the one `QueryExecution` builds when AQE is off.
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      // The repartition exchanges are what bring AQE in, with the aggregate's distribution
      // requirement as a second reason: `InsertAdaptiveSparkPlan` tests for either and leaves a
      // plain union of ranges alone.
      val df = spark.range(0, 20, 1, 2).selectExpr("id % 5 AS k").repartition(4, col("k"))
        .union(spark.range(20, 40, 1, 2).selectExpr("id % 5 AS k").repartition(4, col("k")))
        .groupBy("k").count()
      val aqe = df.queryExecution.executedPlan.collectFirst {
        case a: AdaptiveSparkPlanExec => a
      }
      assert(aqe.isDefined, s"expected an AdaptiveSparkPlanExec:\n${df.queryExecution}")
      val rules = aqe.get.queryStagePreparationRules
      val snapshot = rules.indexWhere(_.isInstanceOf[SnapshotUnionPreparationConf])
      val ensureRequirements = rules.indexWhere(_.isInstanceOf[EnsureRequirements])
      // Both barriers, not the first one: the list ends with a second `StampUnionDecisions` for a
      // union an injected prep rule created, and asking only for the first index would let that one
      // stand in for the barrier behind `EnsureRequirements`.
      val stamps = rules.zipWithIndex.collect {
        case (rule, i) if rule.isInstanceOf[StampUnionDecisions] => i
      }
      assert(snapshot >= 0 && snapshot == ensureRequirements - 1,
        s"expected the conf snapshot right before EnsureRequirements at $ensureRequirements, " +
          s"got $snapshot")
      val pushDown = rules.indexWhere(_.isInstanceOf[PushDownShuffleExchangeThroughUnion])
      assert(pushDown == ensureRequirements + 1,
        s"expected shuffle push-down after EnsureRequirements, got $pushDown")
      assert(stamps.headOption.contains(pushDown + 1),
        s"expected the union stamp after shuffle push-down at $pushDown, got $stamps")
      assert(stamps.last == rules.length - 1,
        s"expected the trailing stamp last of ${rules.length} rules, got $stamps")
    }
  }

  test("SPARK-44065: Optimize BroadcastHashJoin skew") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "1000",
      SQLConf.LOCAL_SHUFFLE_READER_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "10",
      SQLConf.SKEW_JOIN_SKEWED_PARTITION_THRESHOLD.key -> "600",
      SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "600") {
      withTempView("skewData", "smallData") {
        spark
          .range(0, 1000, 1, 10)
          .selectExpr("if(id >= 5, 5, id) as key1", "id as value1")
          .createOrReplaceTempView("skewData1")
        spark
          .range(0, 5, 1, 10)
          .selectExpr("id key2", "id as value2")
          .createOrReplaceTempView("smallData")

        Seq(true, false).foreach { localShuffleReader =>
          withSQLConf(SQLConf.LOCAL_SHUFFLE_READER_ENABLED.key -> localShuffleReader.toString) {
            val sqlText =
              s"""
                 |select * from skewData1 a join smallData b on a.key1 = b.key2
                 |""".stripMargin
            val (_, plan) = runAdaptiveAndVerifyResult(sqlText)
            val bhjs = findTopLevelBroadcastHashJoin(plan)
            assert(bhjs.nonEmpty)

            if (localShuffleReader) {
              val localShuffleReaders = collect(plan) {
                case c: AQEShuffleReadExec if c.isLocalRead => c
              }
              assert(localShuffleReaders.nonEmpty)
            } else {
              val skewedShuffleReaders = collect(plan) {
                case c: AQEShuffleReadExec if c.hasSkewedPartition => c
              }
              assert(skewedShuffleReaders.nonEmpty)
            }
          }
        }

        withSQLConf(SQLConf.ADAPTIVE_FORCE_OPTIMIZE_SKEWED_JOIN.key -> "true") {
          val sqlText =
            s"""
               |select a.key1, count(*) from skewData1 a join smallData b
               | on a.key1 = b.key2 group by a.key1
               |""".stripMargin
          val (_, plan) = runAdaptiveAndVerifyResult(sqlText)
          val bhjs = findTopLevelBroadcastHashJoin(plan)
          assert(bhjs.nonEmpty)

          val skewedBroadcastHashJoins = collect(plan) {
            case c: BroadcastHashJoinExec if c.isSkewJoin => c
          }
          assert(skewedBroadcastHashJoins.nonEmpty)
        }
      }
    }
  }
}

private case class TestExchangeQueryStageExec(
    override val id: Int,
    override val plan: SparkPlan,
    override val _canonicalized: SparkPlan,
    runtimeRowCount: Option[BigInt] = None,
    cancelFailure: Option[Throwable] = None,
    reuseCallback: Option[() => Unit] = None,
    cancelCallback: Option[() => Unit] = None) extends ExchangeQueryStageExec {
  @volatile var cancelled: Boolean = false

  override protected def doMaterialize(): Future[Any] = Future.successful(())

  override def getRuntimeStatistics: org.apache.spark.sql.catalyst.plans.logical.Statistics =
    org.apache.spark.sql.catalyst.plans.logical.Statistics(
      sizeInBytes = BigInt(0), rowCount = runtimeRowCount)

  override protected def doCancel(reason: String): Unit = {
    cancelFailure.foreach { failure =>
      throw failure
    }
    cancelCallback.foreach(_())
    cancelled = true
  }

  override def newReuseInstance(
      newStageId: Int,
      newOutput: Seq[Attribute]): ExchangeQueryStageExec = {
    reuseCallback.foreach(_())
    val reuse = copy(id = newStageId)
    reuse._resultOption = this._resultOption
    reuse._error = this._error
    reuse
  }
}

/**
 * A minimal leaf plan with a single output attribute, used to build tiny plans for cost tests.
 */
private case class CostTestLeafExec() extends LeafExecNode {
  override protected def doExecute(): RDD[InternalRow] =
    throw SparkException.internalError("should not be executed")
  override def output: Seq[Attribute] =
    AttributeReference("a", org.apache.spark.sql.types.IntegerType)() :: Nil
}

/**
 * Invalid implementation class for [[CostEvaluator]].
 */
private class InvalidCostEvaluator() {}

/**
 * A simple [[CostEvaluator]] to count number of [[ShuffleExchangeLike]] and [[SortExec]].
 */
private case class SimpleShuffleSortCostEvaluator() extends CostEvaluator {
  override def evaluateCost(plan: SparkPlan): Cost = {
    val cost = plan.collect {
      case s: ShuffleExchangeLike => s
      case s: SortExec => s
    }.size
    SimpleCost(numSkewJoins = 0, numShuffles = cost, numLocalSorts = 0)
  }
}

/**
 * Helps to simulate ExchangeQueryStageExec materialization failure.
 */
private object TestProblematicCoalesceStrategy extends Strategy {
  private case class TestProblematicCoalesceExec(numPartitions: Int, child: SparkPlan)
    extends UnaryExecNode {
    override protected def doExecute(): RDD[InternalRow] = {
      child.execute().mapPartitions { _ =>
        throw new RuntimeException("coalesce test error")
      }
    }
    override def output: Seq[Attribute] = child.output
    override protected def withNewChildInternal(newChild: SparkPlan): TestProblematicCoalesceExec =
      copy(child = newChild)
  }

  override def apply(plan: LogicalPlan): Seq[SparkPlan] = {
    plan match {
      case org.apache.spark.sql.catalyst.plans.logical.Repartition(
      numPartitions, false, child) =>
        TestProblematicCoalesceExec(numPartitions, planLater(child)) :: Nil
      case _ => Nil
    }
  }
}
