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

import org.apache.spark.{LocalSparkContext, ShuffleDependency, SparkConf, SparkContext, SparkEnv,
  SparkException, SparkFunSuite, TaskContext, TestUtils}
import org.apache.spark.rdd.RDD
import org.apache.spark.shuffle.{BlockingShuffleManager, ShuffleBlockResolver, ShuffleHandle,
  ShuffleReader, ShuffleReadMetricsReporter, ShuffleWriteMetricsReporter, ShuffleWriter}
import org.apache.spark.shuffle.sort.SortShuffleManager
import org.apache.spark.sql.Dataset
import org.apache.spark.sql.catalyst.{InternalRow, SQLConfHelper}
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf

/**
 * Runs the ordered `CollectLimitExec` gather on two executors. In local mode, all map outputs are
 * local and arrive in map index order. Here, when the map outputs are on both executors, the
 * gather also reads those of the other executor, which arrive after its own ones, so some map
 * outputs arrive before their turn.
 */
class CollectLimitOrderedGatherClusterSuite
    extends SparkFunSuite with LocalSparkContext with SQLConfHelper {

  private val numRows = 20000L
  private val numPartitions = 20

  /**
   * Returns the `CollectLimitExec` that `df` was executed with. With AQE, this is the one of the
   * final plan, which is planned again with the completed query stages.
   */
  private def executedCollectLimit(df: Dataset[_]): CollectLimitExec = {
    val executedPlan = df.queryExecution.executedPlan match {
      // With AQE, the final plan runs as a result query stage.
      case adaptive: AdaptiveSparkPlanExec => adaptive.executedPlan match {
        case stage: QueryStageExec => stage.plan
        case plan => plan
      }
      case plan => plan
    }
    executedPlan match {
      case collectLimit: CollectLimitExec => collectLimit
      case other => fail(s"Expected a CollectLimitExec, found:\n$other")
    }
  }

  /** Returns the `ShuffledRowRDD` that `rdd` gathers its rows with in partition order. */
  private def orderedGatherRDD(rdd: RDD[_]): ShuffledRowRDD = {
    def find(rdd: RDD[_]): Option[ShuffledRowRDD] = rdd match {
      case shuffled: ShuffledRowRDD if shuffled.isOrderedGather => Some(shuffled)
      case _ => rdd.dependencies.iterator.flatMap(dependency => find(dependency.rdd)).nextOption()
    }
    find(rdd).getOrElse(fail(s"No ordered gather in:\n${rdd.toDebugString}"))
  }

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
            val collectLimit = executedCollectLimit(df)
            assert(collectLimit.childMayBeOrdered)
            // Some map outputs can only arrive before their turn if they are on both executors.
            val gather = orderedGatherRDD(rdd)
            val executorIds = SparkEnv.get.mapOutputTracker
              .getMapSizesByExecutorId(gather.dependency.shuffleId, 0)
              .map(_._1.executorId).toSet
            assert(executorIds.size === 2, s"Map outputs on executors $executorIds")
            // The map outputs that arrived before their turn were spooled.
            assert(collectLimit.metrics("orderedGatherSpoolSize").value > 0)
          }
        }
      }
    }
  }
}

/**
 * A sort shuffle whose reader is not a `BlockStoreShuffleReader`, as with a shuffle plugin, so that
 * the ordered gather cannot read its map outputs separately.
 */
class ArrivalOrderOnlyShuffleManager(conf: SparkConf) extends SortShuffleManager(conf) {
  override def getReader[K, C](
      handle: ShuffleHandle,
      startMapIndex: Int,
      endMapIndex: Int,
      startPartition: Int,
      endPartition: Int,
      context: TaskContext,
      metrics: ShuffleReadMetricsReporter): ShuffleReader[K, C] = {
    val reader = super.getReader[K, C](handle, startMapIndex, endMapIndex, startPartition,
      endPartition, context, metrics)
    new ShuffleReader[K, C] {
      override def read(): Iterator[Product2[K, C]] = reader.read()
    }
  }
}

/** Runs the ordered `CollectLimitExec` gather with a shuffle reader that cannot read in order. */
class CollectLimitOrderedGatherUnsupportedReaderSuite
    extends SparkFunSuite with LocalSparkContext with SQLConfHelper {

  /** The error of the check that the gather fails in. */
  protected def expectedError: String =
    "The ordered CollectLimitExec gather requires a BlockStoreShuffleReader"

  test("ordered gather fails with a shuffle reader that cannot read in order") {
    sc = new SparkContext(new SparkConf()
      .setMaster("local[2]")
      .setAppName("test")
      .set("spark.shuffle.manager", classOf[ArrivalOrderOnlyShuffleManager].getName))
    val spark = new SparkSession(sc)
    spark.withActive {
      withSQLConf(
        SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
        val df = spark.range(0, 1000, 1, 4).orderBy(col("id")).offset(990)
        val collectLimit = df.queryExecution.executedPlan match {
          case collectLimit: CollectLimitExec => collectLimit
          case other => fail(s"Expected a CollectLimitExec, found:\n$other")
        }
        assert(collectLimit.childMayBeOrdered)
        // Reading in arrival order instead could return wrong rows for a sorted child.
        val e = intercept[SparkException] {
          SQLExecution.withSQLConfPropagated(spark) {
            collectLimit.execute().map(_.getLong(0)).collect()
          }
        }
        assert(e.getMessage.contains(expectedError))
      }
    }
  }
}

/**
 * A shuffle manager that serves shuffles with the sort shuffle without being one, as a shuffle
 * plugin might, so that the ordered gather does not know how to read its shuffles.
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

/** Runs the `CollectLimitExec` gather with a shuffle manager the ordered gather cannot read. */
class CollectLimitOrderedGatherFallbackSuite
    extends SparkFunSuite with LocalSparkContext with SQLConfHelper {

  test("gather reads in arrival order with a shuffle manager the ordered gather cannot read") {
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
        // The gather decides when the plan is built or executed, whichever reads it first.
        withLogAppender(appender, loggerNames = Seq(classOf[ShuffledRowRDD].getName)) {
          collectLimit = df.queryExecution.executedPlan match {
            case collectLimit: CollectLimitExec => collectLimit
            case other => fail(s"Expected a CollectLimitExec, found:\n$other")
          }
          rdd = collectLimit.execute()
        }
        assert(collectLimit.childMayBeOrdered)
        assert(appender.loggingEvents.exists(
          _.getMessage.getFormattedMessage.contains("in arrival order")))
        // The query profile does not show ordered gather metrics for a gather that did not order.
        assert(!collectLimit.metrics.contains("orderedGatherNumBatches"))
        // The gather reads the shuffle as without the flag, without requesting ordered reads.
        val gather = rdd.dependencies.head.rdd.asInstanceOf[ShuffledRowRDD]
        assert(!gather.isOrderedGather)
        // Local mode reads the map outputs in map index order, so the arrival order is right here.
        assert(rdd.map(_.getLong(0)).collect().toSeq === (990L until 1000L))
      }
    }
  }
}
