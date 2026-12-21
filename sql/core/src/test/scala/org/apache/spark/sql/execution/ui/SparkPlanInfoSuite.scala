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

package org.apache.spark.sql.execution.ui

import scala.concurrent.duration._

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.execution.SparkPlanInfo
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class SparkPlanInfoSuite extends SharedSparkSession {

  import testImplicits._

  private def collectSparkPlanInfo(sparkPlanInfo: SparkPlanInfo): Seq[SparkPlanInfo] = {
    sparkPlanInfo +: sparkPlanInfo.children.flatMap(collectSparkPlanInfo)
  }

  private def findSparkPlanInfo(sparkPlanInfo: SparkPlanInfo, nodeName: String): SparkPlanInfo = {
    collectSparkPlanInfo(sparkPlanInfo)
      .find(_.nodeName == nodeName)
      .getOrElse(fail(s"Could not find $nodeName in ${sparkPlanInfo.simpleString}"))
  }

  private def collectSparkPlanGraphMetrics(
      df: DataFrame): (SparkPlanGraph, Map[Long, String]) = {
    val statusStore = spark.sharedState.statusStore
    spark.sparkContext.listenerBus.waitUntilEmpty(10000)
    val previousExecutionIds = statusStore.executionsList().map(_.executionId).toSet

    df.collect()
    spark.sparkContext.listenerBus.waitUntilEmpty(10000)

    eventually(timeout(10.seconds), interval(10.milliseconds)) {
      assert(statusStore.executionsList().map(_.executionId).toSet
        .diff(previousExecutionIds).size === 1)
    }
    val executionIds = statusStore.executionsList().map(_.executionId).toSet
      .diff(previousExecutionIds)
    val executionId = executionIds.head
    eventually(timeout(10.seconds), interval(10.milliseconds)) {
      assert(statusStore.execution(executionId).exists(_.metricValues != null))
    }

    (statusStore.planGraph(executionId), statusStore.executionMetrics(executionId))
  }

  def validateSparkPlanInfo(sparkPlanInfo: SparkPlanInfo): Unit = {
    sparkPlanInfo.nodeName match {
      case "InMemoryTableScan" => assert(sparkPlanInfo.children.length == 1)
      case _ => sparkPlanInfo.children.foreach(validateSparkPlanInfo)
    }
  }

  test("SparkPlanInfo creation from SparkPlan with InMemoryTableScan node") {
    val dfWithCache = Seq(
      (1, 1),
      (2, 2)
    ).toDF().filter("_1 > 1").cache().repartition(10)

    val planInfoResult = SparkPlanInfo.fromSparkPlan(dfWithCache.queryExecution.executedPlan)

    validateSparkPlanInfo(planInfoResult)
  }

  test("SPARK-47017: SparkPlanInfo and SQL UI include SQL plan inside RDDScanExec") {
    val source = spark.range(10).where($"id" > 3).select($"id".as("age"))
    val recreated = spark.createDataFrame(source.rdd, source.schema)

    val planInfo = SparkPlanInfo.fromSparkPlan(recreated.queryExecution.executedPlan)
    val rddScanInfo = findSparkPlanInfo(planInfo, "Scan ExistingRDD")
    val internalRDDPlanInfos = rddScanInfo.children.flatMap(collectSparkPlanInfo)
    val filterInfo = internalRDDPlanInfos
      .find(_.nodeName == "Filter")
      .getOrElse(fail(s"Could not find Filter under Scan ExistingRDD in ${planInfo.simpleString}"))

    assert(rddScanInfo.children.nonEmpty)
    assert(filterInfo.metrics.exists(_.name == "number of output rows"))

    val unionRDD = spark.sparkContext.union(source.rdd, source.rdd)
    val unionPlanInfo = SparkPlanInfo.fromSparkPlan(
      spark.createDataFrame(unionRDD, source.schema).queryExecution.executedPlan)
    val unionRDDScanInfo = findSparkPlanInfo(unionPlanInfo, "Scan ExistingRDD")

    assert(unionRDDScanInfo.children.size === 1)

    val nested = spark.createDataFrame(recreated.rdd, recreated.schema)
    val nestedPlanInfo = SparkPlanInfo.fromSparkPlan(nested.queryExecution.executedPlan)
    val nestedRDDScanInfo = findSparkPlanInfo(nestedPlanInfo, "Scan ExistingRDD")

    assert(nestedRDDScanInfo.children.size === 1)
    assert(collectSparkPlanInfo(nestedRDDScanInfo.children.head).exists(_.nodeName == "Filter"))

    val (planGraph, metricValues) = collectSparkPlanGraphMetrics(recreated)
    val filterNode = planGraph.allNodes
      .find(_.name == "Filter")
      .getOrElse(fail(s"Could not find Filter in ${recreated.queryExecution.executedPlan}"))
    val filterMetric = filterNode.metrics
      .find(_.name == "number of output rows")
      .getOrElse(fail("Could not find number of output rows metric for Filter"))
    val filterMetricValue = metricValues
      .getOrElse(filterMetric.accumulatorId, fail("Could not find Filter metric value"))
    val outputRows = "\\d+".r.findFirstIn(filterMetricValue.replace(",", ""))
      .map(_.toLong)
      .getOrElse(fail(s"Could not parse Filter metric value $filterMetricValue"))

    assert(outputRows === 6L)
  }

  private def inMemoryTableScans(planInfo: SparkPlanInfo): Seq[SparkPlanInfo] =
    collectSparkPlanInfo(planInfo).filter(_.nodeName == "InMemoryTableScan")

  // Returns, for each InMemoryTableScan node of the graph, the nodes with an edge to it.
  private def inMemoryTableScanInputs(graph: SparkPlanGraph): Seq[Set[Long]] =
    graph.allNodes.filter(_.name == "InMemoryTableScan").map { node =>
      graph.edges.filter(_.toId == node.id).map(_.fromId).toSet
    }.toSeq

  test("SPARK-62629: SparkPlanInfo and SQL UI graph include a cached plan read more than once " +
      "once") {
    // Each cache reads the previous one twice, so including the cached plan under every read
    // would make the plan info of the last one grow exponentially with the number of caches. The
    // repartition makes every cached plan adaptive.
    withSQLConf(
        SQLConf.DATAFRAME_CACHE_PLAN_INFO_ONCE_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.CAN_CHANGE_CACHED_PLAN_OUTPUT_PARTITIONING.key -> "true") {
      try {
        val numCaches = 8
        var df = spark.range(10).toDF("id").repartition(2).cache()
        df.count()
        val sizes = (1 to numCaches).map { n =>
          if (n > 1) {
            df = df.union(df.select($"id" + 1)).repartition(2).cache()
            df.count()
          }
          val plan = df.queryExecution.executedPlan
          val planInfo = SparkPlanInfo.fromSparkPlan(plan)

          // Each of the n cached plans is included under one read, the first one, and the
          // other reads refer to it by its id.
          val scans = inMemoryTableScans(planInfo)
          assert(scans.size === 2 * n - 1)
          val cachedPlanIds = scans.map(_.metadata(SparkPlanInfo.CACHED_PLAN_ID_KEY))
          val (included, referring) = scans.zip(cachedPlanIds).partition(_._1.children.nonEmpty)
          assert(included.size === n)
          assert(included.map(_._2).distinct.size === n)
          assert(referring.map(_._2).toSet.subsetOf(included.map(_._2).toSet))

          // The graph draws each cached plan once, with an edge to every read of it.
          val graph = SparkPlanGraph(planInfo)
          val inputs = inMemoryTableScanInputs(graph)
          assert(inputs.size === 2 * n - 1)
          assert(inputs.forall(_.nonEmpty))
          assert(inputs.distinct.size === n)

          // Without the config, the plan info includes the cached plans under every read, so
          // it grows exponentially, but the graph has the same SQL metrics.
          withSQLConf(SQLConf.DATAFRAME_CACHE_PLAN_INFO_ONCE_ENABLED.key -> "false") {
            val fullPlanInfo = SparkPlanInfo.fromSparkPlan(plan)
            assert(inMemoryTableScans(fullPlanInfo).size === (1 << n) - 1)
            val fullGraph = SparkPlanGraph(fullPlanInfo)
            assert(fullGraph.allNodes.flatMap(_.metrics).map(_.accumulatorId).toSet ===
              graph.allNodes.flatMap(_.metrics).map(_.accumulatorId).toSet)
          }
          (collectSparkPlanInfo(planInfo).size, graph.allNodes.size)
        }

        // Every cache adds the same number of nodes.
        assert(sizes.sliding(2).map { case Seq(a, b) => (b._1 - a._1, b._2 - a._2) }
          .toSeq.tail.distinct.size === 1, sizes)
      } finally {
        spark.catalog.clearCache()
      }
    }
  }

  test("SPARK-62629: SQL UI graph matches a reused exchange that reads a cached plan") {
    withSQLConf(
        SQLConf.DATAFRAME_CACHE_PLAN_INFO_ONCE_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true") {
      try {
        val cached = spark.range(10).toDF("id").cache()
        cached.count()
        val agg = cached.groupBy("id").count()
        val plan = agg.join(agg, "id").queryExecution.executedPlan
        assert(plan.collect { case r: ReusedExchangeExec => r }.size === 1, plan)

        // The reused exchange reads the cached plan again, which must not make its plan info
        // differ from the one of the exchange it reuses.
        val graph = SparkPlanGraph(SparkPlanInfo.fromSparkPlan(plan))
        assert(!graph.allNodes.exists(_.name == "ReusedExchange"))
        assert(graph.allNodes.count(_.name == "InMemoryTableScan") === 1)
      } finally {
        spark.catalog.clearCache()
      }
    }
  }

  test("SPARK-62629: SparkPlanInfo includes a cached plan under every read unless enabled") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      try {
        // A union of a cached DataFrame with itself reads the same cached plan twice.
        val cached = spark.range(10).toDF("id").cache()
        cached.count()
        val plan = cached.union(cached).queryExecution.executedPlan

        Seq(true, false).foreach { enabled =>
          withSQLConf(SQLConf.DATAFRAME_CACHE_PLAN_INFO_ONCE_ENABLED.key -> enabled.toString) {
            val planInfo = SparkPlanInfo.fromSparkPlan(plan)
            val scans = inMemoryTableScans(planInfo)
            assert(scans.size === 2)
            val inputs = inMemoryTableScanInputs(SparkPlanGraph(planInfo))
            assert(inputs.size === 2)
            assert(inputs.forall(_.nonEmpty))
            if (enabled) {
              assert(scans.count(_.children.nonEmpty) === 1)
              assert(scans.map(_.metadata(SparkPlanInfo.CACHED_PLAN_ID_KEY)).distinct.size === 1)
              assert(inputs.distinct.size === 1)
            } else {
              // Without the config, the plan info and the graph are unchanged: the cached plan
              // is included under every read, which has no cached plan id.
              assert(scans.forall(_.children.size == 1))
              assert(scans.forall(_.metadata.isEmpty))
              assert(inputs.distinct.size === 2)
            }
          }
        }
      } finally {
        spark.catalog.clearCache()
      }
    }
  }
}
