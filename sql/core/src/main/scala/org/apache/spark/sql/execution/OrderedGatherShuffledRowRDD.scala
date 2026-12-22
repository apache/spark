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

import java.util.concurrent.atomic.AtomicBoolean

import org.apache.spark.{Partition, ShuffleDependency, SparkEnv, TaskContext}
import org.apache.spark.internal.{config, Logging}
import org.apache.spark.internal.LogKeys.CLASS_NAME
import org.apache.spark.shuffle.ShuffleManager
import org.apache.spark.shuffle.sort.SortShuffleManager
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLShuffleReadMetricsReporter}

/**
 * Reads a single-partition shuffle into one partition with an [[OrderedGatherIterator]], which
 * returns the map outputs in map index order instead of the order they arrive in. Each map output
 * is read by its own shuffle reader, with the map index range reads of the shuffle manager, so
 * the shuffle code is the same as for any other read. See `CollectLimitExec`.
 *
 * @param dep the single-partition shuffle to read.
 * @param readMetrics the SQL shuffle read metrics.
 * @param maxMapOutputsInFlight the maximum number of map outputs read at a time. The task also
 *                              keeps at most `spark.reducer.maxReqsInFlight` of them in flight,
 *                              as each is read with at most one request.
 * @param numMapOutputsRead counts the map outputs read.
 */
private[execution] class OrderedGatherShuffledRowRDD(
    dep: ShuffleDependency[Int, InternalRow, InternalRow],
    readMetrics: Map[String, SQLMetric],
    maxMapOutputsInFlight: Int,
    numMapOutputsRead: SQLMetric)
  extends ShuffledRowRDD(dep, readMetrics, Array(CoalescedPartitionSpec(0, 1))) {

  // With more than one output partition, each would only hold part of every map output.
  require(dep.partitioner.numPartitions == 1,
    "The ordered gather requires a single-partition shuffle")
  // Each map output is read on its own, which never reads merged map outputs, so merging them
  // would be wasted work.
  dep.setShuffleMergeAllowed(false)

  // Read on the driver: the dependency does not keep its parent RDD in the task.
  private val numMaps = dep.rdd.getNumPartitions

  override def compute(split: Partition, context: TaskContext): Iterator[InternalRow] = {
    val tempMetrics = context.taskMetrics().createTempShuffleReadMetrics()
    val sqlMetricsReporter = new SQLShuffleReadMetricsReporter(tempMetrics, readMetrics)
    // The sizes bound the bytes read ahead. Empty map outputs are not listed, and keep size 0.
    val mapSizes = new Array[Long](numMaps)
    SparkEnv.get.mapOutputTracker
      .getMapSizesByExecutorId(dependency.shuffleId, 0, numMaps, 0, 1)
      .foreach { case (_, blocks) =>
        blocks.foreach { case (_, size, mapIndex) => mapSizes(mapIndex) += size }
      }
    val conf = SparkEnv.get.conf
    // Note: we use getSizeAsMb when no suffix is provided for backwards compatibility
    val maxBytesInFlight = conf.get(config.REDUCER_MAX_SIZE_IN_FLIGHT) * 1024 * 1024
    // Each map output is read with at most one request, so this also keeps the task within
    // spark.reducer.maxReqsInFlight. TODO: spark.reducer.maxBlocksInFlightPerAddress is enforced by
    // each reader on its own, not across them, so the task can have more blocks in flight from one
    // address than it allows. Counting the open readers per address here would enforce it.
    val maxInFlight = math.min(maxMapOutputsInFlight, conf.get(config.REDUCER_MAX_REQS_IN_FLIGHT))
    val shuffleManager = SparkEnv.get.shuffleManagerFor(dependency)
    new OrderedGatherIterator(mapSizes, maxBytesInFlight, maxInFlight, mapIndex => {
      numMapOutputsRead += 1
      shuffleManager
        .getReader[Int, InternalRow](
          dependency.shuffleHandle, mapIndex, mapIndex + 1, 0, 1, context, sqlMetricsReporter)
        .read()
        .map(_._2)
    })
  }
}

private[execution] object OrderedGatherShuffledRowRDD extends Logging {

  /**
   * Whether the ordered gather can read the shuffles of `shuffleManager`. It reads one map output
   * at a time, which the sort shuffle supports. A shuffle manager that ignored the map index
   * range, such as the streaming shuffle, would return every row once per map output.
   */
  def supportsOrderedGather(shuffleManager: ShuffleManager): Boolean =
    shuffleManager.isInstanceOf[SortShuffleManager]

  // Whether `logArrivalOrderGather` has logged. The shuffle manager is the same for every query of
  // the JVM, so its warning says the same each time.
  private[execution] val arrivalOrderGatherLogged = new AtomicBoolean(false)

  /**
   * Logs, once per JVM, that the `CollectLimitExec` gather returns the child partitions in arrival
   * order, since the ordered gather cannot read the shuffles of `shuffleManager`.
   */
  def logArrivalOrderGather(shuffleManager: ShuffleManager): Unit = {
    if (arrivalOrderGatherLogged.compareAndSet(false, true)) {
      logWarning(log"The CollectLimitExec gather returns the child partitions in arrival order: " +
        log"the ordered gather only reads the shuffles of the sort shuffle manager, not of " +
        log"${MDC(CLASS_NAME, shuffleManager.getClass.getName)}. This warning is logged once.")
    }
  }
}
