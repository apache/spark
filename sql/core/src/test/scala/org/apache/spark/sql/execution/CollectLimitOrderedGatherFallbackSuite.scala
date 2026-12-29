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

import org.apache.spark.{LocalSparkContext, ShuffleDependency, SparkConf, SparkContext,
  SparkFunSuite, TaskContext}
import org.apache.spark.internal.config
import org.apache.spark.internal.config.Tests.IS_TESTING
import org.apache.spark.rdd.RDD
import org.apache.spark.shuffle.{BlockingShuffleManager, ShuffleBlockResolver, ShuffleHandle,
  ShuffleReader, ShuffleReadMetricsReporter, ShuffleWriteMetricsReporter, ShuffleWriter}
import org.apache.spark.shuffle.sort.SortShuffleManager
import org.apache.spark.sql.catalyst.{InternalRow, SQLConfHelper}
import org.apache.spark.sql.catalyst.plans.physical.SinglePartition
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.execution.exchange.{ORDERED_LIMIT, ShuffleExchangeExec}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf

/**
 * A shuffle manager that serves shuffles with the sort shuffle without being one, as a shuffle
 * plugin might, so that the ordered gather does not read its shuffles.
 */
class DelegatingSortShuffleManager(conf: SparkConf) extends BlockingShuffleManager {
  private val sortShuffleManager = new SortShuffleManager(conf)

  override def registerShuffle[K, V, C](
      shuffleId: Int,
      dependency: ShuffleDependency[K, V, C]): ShuffleHandle =
    sortShuffleManager.registerShuffle(shuffleId, dependency)

  override def getWriter[K, V](
      handle: ShuffleHandle,
      mapId: Long,
      context: TaskContext,
      metrics: ShuffleWriteMetricsReporter): ShuffleWriter[K, V] =
    sortShuffleManager.getWriter(handle, mapId, context, metrics)

  override def getReader[K, C](
      handle: ShuffleHandle,
      startMapIndex: Int,
      endMapIndex: Int,
      startPartition: Int,
      endPartition: Int,
      context: TaskContext,
      metrics: ShuffleReadMetricsReporter): ShuffleReader[K, C] =
    sortShuffleManager.getReader(handle, startMapIndex, endMapIndex, startPartition, endPartition,
      context, metrics)

  override def unregisterShuffle(shuffleId: Int): Boolean =
    sortShuffleManager.unregisterShuffle(shuffleId)

  override def shuffleBlockResolver: ShuffleBlockResolver =
    sortShuffleManager.shuffleBlockResolver

  override def stop(): Unit = sortShuffleManager.stop()
}

/** Runs the `CollectLimitExec` gather with a shuffle manager other than the sort shuffle. */
class CollectLimitOrderedGatherFallbackSuite
    extends SparkFunSuite with LocalSparkContext with SQLConfHelper {

  import CollectLimitOrderedGatherSuite.{gatherRDD, isOrderedGather, physicalPlan}

  test("SPARK-61296: ordered limit exchange warns only when its fallback read is built") {
    sc = new SparkContext(new SparkConf()
      .setMaster("local[2]")
      .setAppName("test")
      // Push-based shuffle merging is enabled, so that the ordered exchange check is not vacuous.
      .set(config.PUSH_BASED_SHUFFLE_ENABLED, true)
      .set(IS_TESTING, true)
      .set(config.IO_ENCRYPTION_ENABLED, false)
      .set(config.SERIALIZER, "org.apache.spark.serializer.KryoSerializer")
      .set("spark.shuffle.manager", classOf[DelegatingSortShuffleManager].getName))
    val spark = new SparkSession(sc)
    spark.withActive {
      withSQLConf(
        SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val child = spark.range(0, 80, 1, 8).queryExecution.executedPlan
        // A control: the setup allows merging an ordinary exchange, so the ordered one really
        // disables it.
        assert(ShuffleExchangeExec(SinglePartition, child).shuffleDependency.shuffleMergeAllowed)
        val exchange = ShuffleExchangeExec(SinglePartition, child, ORDERED_LIMIT)
        assert(!exchange.shuffleDependency.shuffleMergeAllowed)
        val appender = new LogAppender("ordered exchange fallback")
        ShuffledRowRDD.arrivalOrderGatherLogged.set(false)
        withLogAppender(appender, loggerNames = Seq(classOf[ShuffledRowRDD].getName)) {
          assert(exchange.metrics.nonEmpty)
        }
        assert(!appender.loggingEvents.exists(
          _.getMessage.getFormattedMessage.contains("in arrival order")))
        var rdd: RDD[InternalRow] = null
        withLogAppender(appender, loggerNames = Seq(classOf[ShuffledRowRDD].getName)) {
          rdd = exchange.execute()
        }
        assert(appender.loggingEvents.exists(
          _.getMessage.getFormattedMessage.contains("in arrival order")))
        assert(!isOrderedGather(rdd.asInstanceOf[ShuffledRowRDD]))
        assert(!exchange.shuffleDependency.shuffleMergeAllowed)
        assert(rdd.map(_.getLong(0)).collect().toSeq === (0L until 80L))
      }
    }
  }

  test("SPARK-61296: gather reads in arrival order with a shuffle manager other than the sort " +
    "shuffle") {
    sc = new SparkContext(new SparkConf()
      .setMaster("local[2]")
      .setAppName("test")
      .set("spark.shuffle.manager", classOf[DelegatingSortShuffleManager].getName))
    val spark = new SparkSession(sc)
    spark.withActive {
      withSQLConf(
        SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
        val df = spark.range(0, 1000, 1, 4).orderBy(col("id")).offset(990)
        val appender = new LogAppender("ordered gather fallback")
        var collectLimit: CollectLimitExec = null
        var rdd: RDD[InternalRow] = null
        // The warning is logged once per JVM, so let this query log it.
        ShuffledRowRDD.arrivalOrderGatherLogged.set(false)
        // Building the plan, reading metrics, and collecting on the driver do not gather.
        withLogAppender(appender,
            loggerNames = Seq(classOf[ShuffledRowRDD].getName)) {
          collectLimit = df.queryExecution.executedPlan match {
            case collectLimit: CollectLimitExec => collectLimit
            case other => fail(s"Expected a CollectLimitExec, found:\n$other")
          }
          assert(!collectLimit.metrics.contains("numMapOutputsFetchedInOrder"))
          assert(collectLimit.executeCollect().map(_.getLong(0)).toSeq === (990L until 1000L))
        }
        assert(!appender.loggingEvents.exists(
          _.getMessage.getFormattedMessage.contains("in arrival order")))
        withLogAppender(appender,
            loggerNames = Seq(classOf[ShuffledRowRDD].getName)) {
          rdd = collectLimit.execute()
        }
        assert(InsertSortForLimitAndOffset.readsSortedInput(physicalPlan(collectLimit.child)))
        assert(appender.loggingEvents.exists(
          _.getMessage.getFormattedMessage.contains("in arrival order")))
        // The plan does not show the ordered gather metric for a gather that did not order.
        assert(!collectLimit.metrics.contains("numMapOutputsFetchedInOrder"))
        // The gather reads the shuffle as with the flag disabled.
        assert(!isOrderedGather(gatherRDD(rdd)))
        // Local mode reads the map outputs in map index order, so the arrival order is right here.
        assert(rdd.map(_.getLong(0)).collect().toSeq === (990L until 1000L))
      }
    }
  }

  test("SPARK-63432: tail gather falls back with a non-sort shuffle manager") {
    sc = new SparkContext(new SparkConf()
      .setMaster("local[2]")
      .setAppName("test")
      .set("spark.shuffle.manager", classOf[DelegatingSortShuffleManager].getName))
    val spark = new SparkSession(sc)
    spark.withActive {
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "4",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "false",
        SQLConf.COLLECT_TAIL_ORDERED_GATHER_ENABLED.key -> "true",
        SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "false",
        SQLConf.COLLECT_LIMIT_ORDERED_GATHER_MAX_MAP_OUTPUTS_IN_FLIGHT.key -> "100") {
        val sorted = spark.range(0, 80, 1, 4).orderBy(col("id"))
        val tail = CollectTailExec(15, physicalPlan(sorted.queryExecution.executedPlan))
        val appender = new LogAppender("tail gather fallback")
        ShuffledRowRDD.arrivalOrderGatherLogged.set(false)
        withLogAppender(appender, loggerNames = Seq(classOf[ShuffledRowRDD].getName)) {
          assert(!tail.metrics.contains(ShuffledRowRDD.NUM_MAP_OUTPUTS_FETCHED_IN_ORDER))
        }
        assert(!appender.loggingEvents.exists(
          _.getMessage.getFormattedMessage.contains("in arrival order")))
        var rdd: RDD[InternalRow] = null
        withLogAppender(appender, loggerNames = Seq(classOf[ShuffledRowRDD].getName)) {
          rdd = tail.execute()
          CollectTailExec(15, tail.child).execute()
        }
        assert(appender.loggingEvents.count(
          _.getMessage.getFormattedMessage.contains("in arrival order")) === 1)
        assert(!isOrderedGather(gatherRDD(rdd)))
        assert(!tail.metrics.contains(ShuffledRowRDD.NUM_MAP_OUTPUTS_FETCHED_IN_ORDER))
        assert(rdd.map(_.getLong(0)).collect().length === 15)
      }
    }
  }
}
