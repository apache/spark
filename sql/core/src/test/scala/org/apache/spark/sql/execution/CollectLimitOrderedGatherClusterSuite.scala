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

import org.apache.spark.{LocalSparkContext, SparkConf, SparkContext, SparkEnv, SparkFunSuite,
  TestUtils}
import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.execution.metric.SQLShuffleReadMetricsReporter
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf

/**
 * Runs the ordered `CollectLimitExec` gather on two executors. In local mode, all map outputs are
 * local and arrive in map index order. Here, when the map outputs are on both executors, the
 * gather also fetches those of the other executor, so some map outputs can arrive before their
 * turn, and the unordered gather can return other rows.
 */
class CollectLimitOrderedGatherClusterSuite
    extends SparkFunSuite with LocalSparkContext with SQLConfHelper {

  import CollectLimitOrderedGatherSuite.{executedCollectLimit, gatherRDD, isOrderedGather}

  private val numRows = 20000L
  private val numPartitions = 20

  // With `readHostLocalDisk`, the map outputs of the other executor, which runs on the same host,
  // are read from its disk. Otherwise they are fetched from it.
  for (readHostLocalDisk <- Seq(true, false); aqe <- Seq(false, true)) {
    test("SPARK-61296: ordered gather returns the sorted rows when map outputs arrive before " +
      s"their turn (readHostLocalDisk = $readHostLocalDisk, AQE = $aqe)") {
      sc = new SparkContext(new SparkConf()
        .setMaster("local-cluster[2,1,1024]")
        .setAppName("test")
        .set("spark.shuffle.readHostLocalDisk", readHostLocalDisk.toString)
        // So that the tasks are spread over both executors, instead of waiting for the executor
        // that holds the most input.
        .set("spark.locality.wait", "0")
        .set("spark.shuffle.reduceLocality.enabled", "false"))
      // Otherwise the first executor to start could run all tasks, so that every map output would
      // be local and arrive in order.
      TestUtils.waitUntilExecutorsUp(sc, 2, 60000)
      val spark = new SparkSession(sc)
      // The plan runs through `execute()` rather than through a query execution, which would make
      // the session active.
      spark.withActive {
        withSQLConf(
          SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
          // Keep the partitions of the sort with AQE, so that the gather reads them all.
          SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
          SQLConf.SHUFFLE_PARTITIONS.key -> numPartitions.toString,
          // So that a LIMIT + OFFSET of a sort is not planned as a top-K sort.
          SQLConf.TOP_K_SORT_FALLBACK_THRESHOLD.key -> "1000") {
          val sorted = spark.range(0, numRows, 1, numPartitions).orderBy(col("id").desc)
          val ids = (0L until numRows).reverse
          for ((df, expected) <- Seq(
              sorted.offset(15000).limit(100) -> ids.slice(15000, 15100),
              sorted.offset(19900) -> ids.drop(19900))) {
            // With AQE, this runs the final plan, whose root is the CollectLimitExec.
            val rdd = df.queryExecution.executedPlan.execute()
            assert(rdd.map(_.getLong(0)).collect().toSeq === expected)
            // Some map outputs can only arrive before their turn if they are on both executors.
            val gather = gatherRDD(rdd)
            assert(isOrderedGather(gather))
            val executorIds = SparkEnv.get.mapOutputTracker
              .getMapSizesByExecutorId(gather.dependency.shuffleId, 0)
              .map(_._1.executorId).toSet
            assert(executorIds.size === 2, s"Map outputs on executors $executorIds")
            // Only with remote reads is a network fetch guaranteed: reading the disk of the other
            // executor on the same host counts as a host-local, not a remote, fetch.
            if (!readHostLocalDisk) {
              sc.listenerBus.waitUntilEmpty()
              val remoteBlocks = executedCollectLimit(df)
                .metrics(SQLShuffleReadMetricsReporter.REMOTE_BLOCKS_FETCHED).value
              assert(remoteBlocks > 0, s"Expected a remote fetch, got $remoteBlocks")
            }
          }
        }
      }
    }
  }
}
