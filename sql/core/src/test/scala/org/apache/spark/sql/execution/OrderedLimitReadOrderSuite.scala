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

import org.apache.spark.{SparkConf, TaskContext}
import org.apache.spark.shuffle.{ShuffleHandle, ShuffleReader, ShuffleReadMetricsReporter}
import org.apache.spark.shuffle.sort.SortShuffleManager
import org.apache.spark.sql.catalyst.plans.physical.MapIndexPartitioning
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.metric.SQLShuffleReadMetricsReporter
import org.apache.spark.sql.functions.udf
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/**
 * Serves a reader request that spans several reducers as the concatenation of one real reader per
 * reducer, in descending reducer order; a one-reducer request is served as is. The ordered read of
 * a map-index shuffle only issues one-reducer requests, so it is unaffected, while a read that
 * fetched a reducer range through one reader comes back with its reducers reversed. In local mode
 * blocks otherwise arrive in map-index order, which would hide a regression of the ordered read.
 */
class ReversingShuffleManager(conf: SparkConf) extends SortShuffleManager(conf) {
  override def getReader[K, C](
      handle: ShuffleHandle,
      startMapIndex: Int,
      endMapIndex: Int,
      startPartition: Int,
      endPartition: Int,
      context: TaskContext,
      metrics: ShuffleReadMetricsReporter): ShuffleReader[K, C] = {
    if (endPartition - startPartition <= 1) {
      super.getReader(handle, startMapIndex, endMapIndex, startPartition, endPartition, context,
        metrics)
    } else {
      val perReducer = (startPartition until endPartition).reverse.map { r =>
        super.getReader[K, C](handle, startMapIndex, endMapIndex, r, r + 1, context, metrics)
      }
      new ShuffleReader[K, C] {
        override def read(): Iterator[Product2[K, C]] = perReducer.iterator.flatMap(_.read())
      }
    }
  }
}

/**
 * The ordered read of a map-index shuffle yields reducer i's rows before reducer i + 1's even when
 * the shuffle manager serves multi-reducer requests in reverse (`ReversingShuffleManager`). A
 * control shows the manager does perturb a plain coalesced read of the same dependency, so the
 * main assertion is not vacuous.
 */
class OrderedLimitReadOrderSuite extends SharedSparkSession {
  import testImplicits._

  override protected def sparkConf: SparkConf =
    super.sparkConf.set("spark.shuffle.manager", classOf[ReversingShuffleManager].getName)

  private val keepAll = udf((_: Long) => true).asNondeterministic()

  private def withOrderedLimit(aqe: Boolean)(f: => Unit): Unit = withSQLConf(
      SQLConf.ORDERING_AWARE_LIMIT_OFFSET.key -> "true",
      SQLConf.TOP_K_SORT_FALLBACK_THRESHOLD.key -> "1",
      SQLConf.SHUFFLE_PARTITIONS.key -> "12",
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString)(f)

  // A bare OFFSET keeps all but one row, so the whole concatenation order is observable. The
  // nondeterministic filter above it keeps it a middle OFFSET, planned as GlobalLimitExec over the
  // map-index shuffle; a root OFFSET would be a CollectLimitExec, which reads partitions in index
  // order on its own and would make these tests vacuous.
  private def query = spark.range(0, 2400, 1, 8).orderBy($"id".desc).toDF()
    .offset(1).filter(keepAll($"id"))

  Seq(true, false).foreach { aqe =>
    test(s"the ordered read survives reversed multi-reducer service, AQE = $aqe") {
      withOrderedLimit(aqe) {
        val ids = query.collect().map(_.getLong(0)).toSeq
        assert(ids == (2398L to 0L by -1), s"Got ${ids.take(20)}...")
      }
    }
  }

  test("control: a plain coalesced read of the same dependency is reversed by the manager") {
    withOrderedLimit(aqe = false) {
      val df = query
      df.collect()
      val exchange = df.queryExecution.executedPlan.collect {
        case s: ShuffleExchangeExec if s.outputPartitioning == MapIndexPartitioning => s
      }.head
      val n = exchange.shuffleDependency.partitioner.numPartitions
      assert(n == 12)
      val orderedIds = exchange.execute().map(_.getLong(0)).collect().toSeq
      // The same dependency through one plain reader over all reducers: what a regression to a
      // single CoalescedPartitionSpec, or a lost per-reducer path, would read. Built directly,
      // since the exchange's `getShuffleRDD` refuses such a read of a map-index shuffle.
      val plainIds = new ShuffledRowRDD(
          exchange.shuffleDependency,
          SQLShuffleReadMetricsReporter.createShuffleReadMetrics(spark.sparkContext),
          Array[ShufflePartitionSpec](CoalescedPartitionSpec(0, n)))
        .map(_.getLong(0)).collect().toSeq
      assert(orderedIds == orderedIds.sorted.reverse, "the ordered read lost the order")
      assert(plainIds.toSet == orderedIds.toSet)
      assert(plainIds != orderedIds, "the control did not perturb the order; the test is vacuous")
    }
  }
}
