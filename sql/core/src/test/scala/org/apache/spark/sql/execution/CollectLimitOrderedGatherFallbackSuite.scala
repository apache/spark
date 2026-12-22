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
import org.apache.spark.rdd.RDD
import org.apache.spark.shuffle.{BlockingShuffleManager, ShuffleBlockResolver, ShuffleHandle,
  ShuffleReader, ShuffleReadMetricsReporter, ShuffleWriteMetricsReporter, ShuffleWriter}
import org.apache.spark.shuffle.sort.SortShuffleManager
import org.apache.spark.sql.catalyst.{InternalRow, SQLConfHelper}
import org.apache.spark.sql.classic.SparkSession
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

  import CollectLimitOrderedGatherSuite.{gatherRDD, isOrderedGather}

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
        OrderedGatherShuffledRowRDD.arrivalOrderGatherLogged.set(false)
        // The gather decides when the plan is built or executed, whichever reads it first.
        withLogAppender(appender,
            loggerNames = Seq(classOf[OrderedGatherShuffledRowRDD].getName)) {
          collectLimit = df.queryExecution.executedPlan match {
            case collectLimit: CollectLimitExec => collectLimit
            case other => fail(s"Expected a CollectLimitExec, found:\n$other")
          }
          rdd = collectLimit.execute()
        }
        assert(collectLimit.childMayBeOrdered)
        assert(appender.loggingEvents.exists(
          _.getMessage.getFormattedMessage.contains("in arrival order")))
        // The plan does not show the ordered gather metric for a gather that did not order.
        assert(!collectLimit.metrics.contains("numMapOutputsReadInOrder"))
        // The gather reads the shuffle as with the flag disabled.
        assert(!isOrderedGather(gatherRDD(rdd)))
        // Local mode reads the map outputs in map index order, so the arrival order is right here.
        assert(rdd.map(_.getLong(0)).collect().toSeq === (990L until 1000L))
      }
    }
  }
}
