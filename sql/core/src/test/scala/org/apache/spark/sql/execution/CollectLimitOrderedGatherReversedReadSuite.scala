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

import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.{SparkConf, SparkEnv, TaskContext}
import org.apache.spark.internal.config.{REDUCER_MAX_SIZE_IN_FLIGHT, SHUFFLE_MANAGER}
import org.apache.spark.shuffle.{BaseShuffleHandle, BlockStoreShuffleReader, ShuffleHandle,
  ShuffleReader, ShuffleReadMetricsReporter}
import org.apache.spark.shuffle.sort.SortShuffleManager
import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.classic.DataFrame
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/**
 * Runs the `CollectLimitExec` gather with a shuffle reader that returns the map outputs in reverse
 * map index order. In local mode, the map outputs otherwise arrive in map index order, so the
 * unordered gather would return the same rows as the ordered one.
 */
class CollectLimitOrderedGatherReversedReadSuite extends QueryTest with SharedSparkSession {
  import CollectLimitOrderedGatherSuite.{collectViaExecute, executedCollectLimit,
    localIteratorCollect}

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SHUFFLE_MANAGER.key, classOf[ReversedBlockOrderShuffleManager].getName)

  // The ordered gather opens the readers of up to maxMapOutputsInFlight map outputs at a time, and
  // up to spark.reducer.maxSizeInFlight bytes ahead of the one being returned. The map outputs
  // here are small, so 0 MiB opens one map output ahead at a time, and 1 and 3 map outputs in
  // flight make the gather open more readers as it returns the map outputs.
  for (aqe <- Seq(false, true);
       (maxMapOutputsInFlight, maxSizeInFlight) <- Seq((100, "48m"), (1, "48m"), (3, "48m"),
         (100, "0m"))) {
    test("SPARK-61296: ordered gather returns the sorted rows when map outputs arrive in " +
      s"reverse (AQE = $aqe, maxMapOutputsInFlight = $maxMapOutputsInFlight, " +
      s"maxSizeInFlight = $maxSizeInFlight)") {
      // The gather reads spark.reducer.maxSizeInFlight from the conf of the `SparkEnv`.
      withSparkEnvConfs(REDUCER_MAX_SIZE_IN_FLIGHT.key -> maxSizeInFlight) {
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
          SQLConf.SHUFFLE_PARTITIONS.key -> "8",
          SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
          SQLConf.COLLECT_LIMIT_ORDERED_GATHER_MAX_MAP_OUTPUTS_IN_FLIGHT.key ->
            maxMapOutputsInFlight.toString,
          // So that a LIMIT of a sort is not planned as a top-K sort.
          SQLConf.TOP_K_SORT_FALLBACK_THRESHOLD.key -> "1") {
          val ids = (0L until 80L).reverse
          for ((name, query, expected) <- Seq[(String, DataFrame => DataFrame, Seq[Long])](
              ("OFFSET", _.offset(19), ids.drop(19)),
              ("OFFSET + LIMIT", _.offset(10).limit(30), ids.slice(10, 40)),
              ("LIMIT", _.limit(30), ids.take(30)))) {
            // Plans the query again for each conf, as a plan keeps some of the conf it ran with.
            def sorted: DataFrame = spark.range(0, 80, 1, 8).toDF().orderBy(col("id").desc)
            withSQLConf(SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "true") {
              assert(collectViaExecute(query(sorted)) === expected, name)
              assert(localIteratorCollect(query(sorted)) === expected, name)
            }
            // The unordered gather returns the map outputs in the order they arrive, here in
            // reverse, so it returns other rows.
            withSQLConf(SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "false") {
              assert(collectViaExecute(query(sorted)) !== expected, name)
            }
          }
        }
      }
    }
  }

  test("SPARK-61296: ordered gather reads each map output with its own shuffle reader") {
    // Without a shuffle below the OFFSET, the gather is the only shuffle read. The ordered gather
    // reads each of the 8 map outputs with its own reader, and the unordered gather reads them
    // all with one.
    for ((enabled, expectedReaders) <- Seq((true, 8), (false, 1))) {
      withSQLConf(SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> enabled.toString) {
        val df = spark.sql("SELECT id FROM range(0, 80, 1, 8) OFFSET 19")
        ReversedBlockOrderShuffleManager.numReaders.set(0)
        val values = localIteratorCollect(df)
        assert(ReversedBlockOrderShuffleManager.numReaders.get === expectedReaders,
          s"ordered gather enabled: $enabled")
        if (enabled) {
          assert(values === (0L until 80L).drop(19))
          val metric = executedCollectLimit(df).metrics("numMapOutputsReadInOrder")
          assert(metric.value === expectedReaders)
        }
      }
    }
  }
}

/**
 * A sort-based shuffle manager whose readers list the blocks of each address in reverse map index
 * order. In local mode, all blocks are local and are read in the order they are listed, so the map
 * outputs arrive in reverse map index order. It also counts the readers it creates.
 */
private[spark] class ReversedBlockOrderShuffleManager(conf: SparkConf)
    extends SortShuffleManager(conf) {

  override def getReader[K, C](
      handle: ShuffleHandle,
      startMapIndex: Int,
      endMapIndex: Int,
      startPartition: Int,
      endPartition: Int,
      context: TaskContext,
      metrics: ShuffleReadMetricsReporter): ShuffleReader[K, C] = {
    ReversedBlockOrderShuffleManager.numReaders.incrementAndGet()
    val blocksByAddress = SparkEnv.get.mapOutputTracker
      .getMapSizesByExecutorId(
        handle.shuffleId, startMapIndex, endMapIndex, startPartition, endPartition)
      .map { case (address, blocks) => (address, blocks.reverse) }
    new BlockStoreShuffleReader(
      handle.asInstanceOf[BaseShuffleHandle[K, _, C]], blocksByAddress, context, metrics)
  }
}

private[spark] object ReversedBlockOrderShuffleManager {
  /** The number of readers created. Local mode runs all tasks in this JVM. */
  val numReaders = new AtomicInteger(0)
}
