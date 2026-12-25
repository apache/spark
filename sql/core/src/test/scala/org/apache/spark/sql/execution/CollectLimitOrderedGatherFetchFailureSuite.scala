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

import org.apache.spark.{LocalSparkContext, SparkConf, SparkContext, SparkEnv, SparkFunSuite,
  TaskContext}
import org.apache.spark.internal.config
import org.apache.spark.scheduler.{SparkListener, SparkListenerStageSubmitted}
import org.apache.spark.shuffle.{FetchFailedException, ShuffleHandle, ShuffleReader,
  ShuffleReadMetricsReporter}
import org.apache.spark.shuffle.sort.SortShuffleManager
import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.classic.{DataFrame, SparkSession}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.storage.ShuffleBlockId

/**
 * Runs the ordered `CollectLimitExec` gather when reading a map output fails with a fetch failure,
 * as when the executor that holds it is lost. Each test has its own `SparkContext`, since the
 * scheduler handles the fetch failure by removing the map outputs of that executor.
 */
class CollectLimitOrderedGatherFetchFailureSuite
    extends SparkFunSuite with LocalSparkContext with SQLConfHelper {

  import CollectLimitOrderedGatherSuite.{gatherRDD, isOrderedGather}

  /**
   * Collects `query` of the range [0, 80) in 8 partitions through `CollectLimitExec.doExecute`,
   * while reading map output `failMapIndex` fails in the first attempt of its stage.
   *
   * @return the values returned, the number of fetch failures raised, the number of retried
   *         stage attempts, the number of failing readers opened, and the fetched-output metric.
   */
  private def collectWithFailingMapOutput(
      failMapIndex: Int)(query: DataFrame => DataFrame): (Seq[Long], Int, Int, Int, Long) = {
    sc = new SparkContext(new SparkConf()
      .setMaster("local[2]")
      .setAppName("test")
      .set(config.REDUCER_MAX_REQS_IN_FLIGHT.key, "8")
      .set(config.REDUCER_MAX_SIZE_IN_FLIGHT.key, "48m")
      .set("spark.shuffle.manager", classOf[FailingReadShuffleManager].getName))
    val retriedStages = new AtomicInteger(0)
    sc.addSparkListener(new SparkListener {
      override def onStageSubmitted(stageSubmitted: SparkListenerStageSubmitted): Unit = {
        if (stageSubmitted.stageInfo.attemptNumber() > 0) {
          retriedStages.incrementAndGet()
        }
      }
    })
    FailingReadShuffleManager.failMapIndex.set(failMapIndex)
    FailingReadShuffleManager.numFailures.set(0)
    FailingReadShuffleManager.numFailingReadersOpened.set(0)
    val spark = new SparkSession(sc)
    spark.withActive {
      withSQLConf(
        SQLConf.COLLECT_LIMIT_ORDERED_GATHER_ENABLED.key -> "true",
        SQLConf.COLLECT_LIMIT_ORDERED_GATHER_MAX_MAP_OUTPUTS_IN_FLIGHT.key -> "8",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val plan = query(spark.range(0, 80, 1, 8).toDF()).queryExecution.executedPlan
        val rdd = plan.execute()
        assert(isOrderedGather(gatherRDD(rdd)))
        val values = rdd.map(_.getLong(0)).collect().toSeq
        sc.listenerBus.waitUntilEmpty()
        (values, FailingReadShuffleManager.numFailures.get, retriedStages.get,
          FailingReadShuffleManager.numFailingReadersOpened.get,
          plan.metrics("numMapOutputsFetchedInOrder").value)
      }
    }
  }

  test("SPARK-61296: ordered gather returns the right rows after a fetch failure") {
    val (values, numFailures, retriedStages, readersOpened, _) =
      collectWithFailingMapOutput(3)(_.offset(19))
    assert(values === (19L until 80L))
    // The scheduler recomputes the lost map output and runs the gather again.
    assert(numFailures === 1)
    assert(retriedStages > 0)
    assert(readersOpened > 0)
  }

  test("SPARK-61296: ordered gather ignores a failing map output after the limit") {
    // Map output 0 holds the 5 rows of the LIMIT, so map output 7 is opened ahead but never read.
    val (values, numFailures, retriedStages, readersOpened, fetchedOutputs) =
      collectWithFailingMapOutput(7)(_.limit(5))
    assert(values === (0L until 5L))
    assert(numFailures === 0)
    assert(retriedStages === 0)
    assert(readersOpened > 0)
    assert(fetchedOutputs === 8L)
  }
}

/**
 * A sort shuffle manager whose reader of map output `FailingReadShuffleManager.failMapIndex`
 * fails with a fetch failure when it is read in the first attempt of its stage. It is only opened
 * with the ordered gather, which reads each map output on its own.
 */
private[spark] class FailingReadShuffleManager(conf: SparkConf) extends SortShuffleManager(conf) {

  override def getReader[K, C](
      handle: ShuffleHandle,
      startMapIndex: Int,
      endMapIndex: Int,
      startPartition: Int,
      endPartition: Int,
      context: TaskContext,
      metrics: ShuffleReadMetricsReporter): ShuffleReader[K, C] = {
    val failMapIndex = FailingReadShuffleManager.failMapIndex.get
    if (startMapIndex != failMapIndex || endMapIndex != failMapIndex + 1 ||
        context.stageAttemptNumber() > 0) {
      super.getReader(handle, startMapIndex, endMapIndex, startPartition, endPartition, context,
        metrics)
    } else {
      val (address, blocks) = SparkEnv.get.mapOutputTracker
        .getMapSizesByExecutorId(
          handle.shuffleId, startMapIndex, endMapIndex, startPartition, endPartition)
        .next()
      val mapId = blocks.head._1.asInstanceOf[ShuffleBlockId].mapId
      new ShuffleReader[K, C] {
        // A real fetcher surfaces a failed fetch on iteration, not when its reader is opened.
        override def read(): Iterator[Product2[K, C]] = {
          FailingReadShuffleManager.numFailingReadersOpened.incrementAndGet()
          new Iterator[Product2[K, C]] {
            override def hasNext: Boolean = true
            override def next(): Product2[K, C] = {
              FailingReadShuffleManager.numFailures.incrementAndGet()
              throw new FetchFailedException(address, handle.shuffleId, mapId, startMapIndex,
                startPartition, "Injected fetch failure")
            }
          }
        }
      }
    }
  }
}

private[spark] object FailingReadShuffleManager {
  /** The map index of the map output whose reader fails. Local mode runs all tasks in this JVM. */
  val failMapIndex = new AtomicInteger(-1)
  /** The number of fetch failures raised. */
  val numFailures = new AtomicInteger(0)
  /** The number of failing readers opened. */
  val numFailingReadersOpened = new AtomicInteger(0)
}
