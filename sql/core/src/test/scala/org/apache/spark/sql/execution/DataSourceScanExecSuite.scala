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

package org.apache.spark.sql.execution

import java.nio.charset.StandardCharsets
import java.nio.file.Files

import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.catalyst.expressions.{DynamicPruningExpression, Literal}
import org.apache.spark.sql.catalyst.plans.physical.SinglePartition
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class DataSourceScanExecSuite extends QueryTest with SharedSparkSession
  with AdaptiveSparkPlanHelper {
  import testImplicits._

  private def findFileScan(plan: SparkPlan): FileSourceScanExec = {
    collectFirst(plan) { case f: FileSourceScanExec => f }
      .getOrElse(fail(s"Expected FileSourceScanExec in:\n$plan"))
  }

  test("SPARK-62376: staticNumPartitions returns None when dynamic pruning filters are present") {
    withTable("dpp_fact", "dpp_dim") {
      spark.range(0, 40, 1, 2)
        .select(($"id" % 4).as("p"), $"id".as("v"))
        .write
        .format("parquet")
        .partitionBy("p")
        .saveAsTable("dpp_fact")
      spark.range(0, 2).select($"id".as("k")).write.format("parquet").saveAsTable("dpp_dim")

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
          SQLConf.DYNAMIC_PARTITION_PRUNING_USE_STATS.key -> "false") {
        val df = sql("SELECT f.v FROM dpp_fact f JOIN dpp_dim d ON f.p = d.k WHERE d.k < 1")
        val factScan = collect(df.queryExecution.executedPlan) {
          case f: FileSourceScanExec if f.relation.partitionSchema.nonEmpty => f
        }.head
        assert(factScan.partitionFilters.exists(_.isInstanceOf[DynamicPruningExpression]))
        assert(factScan.staticNumPartitions.isEmpty)

        // Also cover the dataFilters branch of the dynamic pruning guard.
        val dataFiltered = factScan.copy(
          partitionFilters = Nil,
          dataFilters = factScan.partitionFilters)
        assert(dataFiltered.staticNumPartitions.isEmpty)

        // Replacing the subquery with a non-PlanExpression literal restores static counting.
        val withoutSubquery = factScan.copy(
          partitionFilters = Seq(DynamicPruningExpression(Literal.TrueLiteral)),
          dataFilters = Nil)
        assert(withoutSubquery.staticNumPartitions.nonEmpty)
      }
    }
  }

  test("SPARK-62376: staticNumPartitions returns Some(1) for single-task and unsplittable scans") {
    withTempDir { dir =>
      // 1. Single-task execution over a splittable text file that would otherwise split into 2
      // partitions on local[2] (MarkSingleTaskExecution skips when leafNodeDefaultParallelism is
      // explicitly overridden).
      val singleTaskDir = dir.toPath.resolve("single-task")
      Files.createDirectories(singleTaskDir)
      val payload = (0 until 400).map(i => f"row-$i%05d").mkString("\n") + "\n"
      Files.write(singleTaskDir.resolve("part-00000.txt"), payload.getBytes(StandardCharsets.UTF_8))

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.USE_V1_SOURCE_LIST.key -> "text",
          SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "0",
          SQLConf.SINGLE_TASK_EXECUTION_ENABLED.key -> "false") {
        val regularScan = findFileScan(
          spark.read.text(singleTaskDir.toString).queryExecution.executedPlan)
        assert(!regularScan.useSingleTaskExecution)
        assert(regularScan.staticNumPartitions.contains(2))
      }

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.USE_V1_SOURCE_LIST.key -> "text",
          SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "0",
          SQLConf.SINGLE_TASK_EXECUTION_ENABLED.key -> "true") {
        val singleTaskPlan = spark.read.text(singleTaskDir.toString)
          .groupBy("value")
          .count()
          .queryExecution
          .executedPlan
        val singleTaskScan = findFileScan(singleTaskPlan)
        assert(singleTaskScan.useSingleTaskExecution)
        assert(singleTaskScan.outputPartitioning == SinglePartition)
        assert(singleTaskScan.staticNumPartitions.contains(1))
        assert(singleTaskScan.execute().getNumPartitions == 1)
      }

      // 2. Unsplittable gzipped text file returns Some(1) even with higher parallelism.
      val gzDir = dir.toPath.resolve("gz-input").toString
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.USE_V1_SOURCE_LIST.key -> "text",
          SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "0",
          SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> "4",
          SQLConf.SINGLE_TASK_EXECUTION_ENABLED.key -> "false") {
        spark.range(0, 500, 1, 1)
          .selectExpr("concat('line-', cast(id as string)) as value")
          .write
          .option("compression", "gzip")
          .text(gzDir)
        val gzScan = findFileScan(spark.read.text(gzDir).queryExecution.executedPlan)
        assert(!gzScan.useSingleTaskExecution)
        assert(gzScan.staticNumPartitions.contains(1))
        assert(gzScan.execute().getNumPartitions == 1)
      }
    }
  }

  test("SPARK-62376: staticNumPartitions handles bucketed scans with and without coalescing") {
    withTable("bucket_8", "bucket_4") {
      // Write from 1 partition so fewer than 8 files exist; bin-packing alone would yield 1 split,
      // verifying that staticNumPartitions uses bucket counts rather than computeReadPartitions.
      spark.range(0, 40, 1, 1)
        .select(($"id" % 3).as("k"), $"id".as("v"))
        .write
        .format("parquet")
        .bucketBy(8, "k")
        .saveAsTable("bucket_8")
      spark.range(0, 40, 1, 1)
        .select(($"id" % 3).as("k"), $"id".as("w"))
        .write
        .format("parquet")
        .bucketBy(4, "k")
        .saveAsTable("bucket_4")

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.BUCKETING_ENABLED.key -> "true",
          SQLConf.AUTO_BUCKETED_SCAN_ENABLED.key -> "false",
          SQLConf.COALESCE_BUCKETS_IN_JOIN_ENABLED.key -> "true",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
        // Without coalesced buckets: reports all 8 buckets.
        val uncoalescedPlan = spark.table("bucket_8")
          .groupBy("k")
          .count()
          .queryExecution
          .executedPlan
        val uncoalescedScan = findFileScan(uncoalescedPlan)
        assert(uncoalescedScan.bucketedScan)
        assert(uncoalescedScan.optionalNumCoalescedBuckets.isEmpty)
        assert(uncoalescedScan.staticNumPartitions.contains(8))
        assert(uncoalescedScan.execute().getNumPartitions == 8)

        // With coalesced buckets: 8-bucket table coalesced to 4 buckets to match bucket_4.
        val joinPlan = sql("SELECT a.v, b.w FROM bucket_8 a JOIN bucket_4 b ON a.k = b.k")
          .queryExecution
          .executedPlan
        val coalescedScans = collect(joinPlan) {
          case f: FileSourceScanExec if f.relation.bucketSpec.exists(_.numBuckets == 8) => f
        }
        assert(coalescedScans.size == 1)
        val coalescedScan = coalescedScans.head
        assert(coalescedScan.bucketedScan)
        assert(coalescedScan.optionalNumCoalescedBuckets.contains(4))
        assert(coalescedScan.staticNumPartitions.contains(4))
        assert(coalescedScan.execute().getNumPartitions == 4)
      }
    }
  }

  test("SPARK-62376: staticNumPartitions does not cache splits across parallelism changes") {
    withTempDir { dir =>
      val inputDir = dir.toPath.resolve("splittable")
      Files.createDirectories(inputDir)
      val payload = (0 until 600).map(i => f"item-$i%05d").mkString("\n") + "\n"
      Files.write(inputDir.resolve("part-00000.txt"), payload.getBytes(StandardCharsets.UTF_8))

      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.USE_V1_SOURCE_LIST.key -> "text",
          SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "0",
          SQLConf.SINGLE_TASK_EXECUTION_ENABLED.key -> "false",
          SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> "2") {
        val plannedWithStaticCheck = findFileScan(
          spark.read.text(inputDir.toString).queryExecution.executedPlan)
        val plannedWithoutStaticCheck = findFileScan(
          spark.read.text(inputDir.toString).queryExecution.executedPlan)

        // Evaluate staticNumPartitions while parallelism is 2 (simulating planning before all
        // executors register).
        assert(plannedWithStaticCheck.staticNumPartitions.contains(2))

        // Once parallelism rises at execution time, createReadRDD must still compute fresh splits
        // matching the scan where staticNumPartitions was never called.
        withSQLConf(SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> "6") {
          val partitionsAfterCheck = plannedWithStaticCheck.execute().getNumPartitions
          val partitionsBaseline = plannedWithoutStaticCheck.execute().getNumPartitions
          assert(partitionsBaseline == 6)
          assert(partitionsAfterCheck == partitionsBaseline)
        }
      }
    }
  }
}
