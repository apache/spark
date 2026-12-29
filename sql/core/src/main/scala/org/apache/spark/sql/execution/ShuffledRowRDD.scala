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

import java.util.Arrays
import java.util.concurrent.atomic.AtomicBoolean

import org.apache.spark._
import org.apache.spark.internal.{config, Logging}
import org.apache.spark.internal.LogKeys.CLASS_NAME
import org.apache.spark.rdd.RDD
import org.apache.spark.shuffle.ShuffleManager
import org.apache.spark.shuffle.sort.SortShuffleManager
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLShuffleReadMetricsReporter}
import org.apache.spark.sql.internal.SQLConf

sealed trait ShufflePartitionSpec

// A partition that reads data of one or more reducers, from `startReducerIndex` (inclusive) to
// `endReducerIndex` (exclusive).
case class CoalescedPartitionSpec(
    startReducerIndex: Int,
    endReducerIndex: Int,
    @transient dataSize: Option[Long] = None) extends ShufflePartitionSpec

object CoalescedPartitionSpec {
  def apply(startReducerIndex: Int,
            endReducerIndex: Int,
            dataSize: Long): CoalescedPartitionSpec = {
    CoalescedPartitionSpec(startReducerIndex, endReducerIndex, Some(dataSize))
  }
}

// A partition that reads partial data of one reducer, from `startMapIndex` (inclusive) to
// `endMapIndex` (exclusive).
case class PartialReducerPartitionSpec(
    reducerIndex: Int,
    startMapIndex: Int,
    endMapIndex: Int,
    @transient dataSize: Long) extends ShufflePartitionSpec

// A partition that reads partial data of one mapper, from `startReducerIndex` (inclusive) to
// `endReducerIndex` (exclusive).
case class PartialMapperPartitionSpec(
    mapIndex: Int,
    startReducerIndex: Int,
    endReducerIndex: Int) extends ShufflePartitionSpec

// TODO(SPARK-36234): Consider mapper location and shuffle block size when coalescing mappers
case class CoalescedMapperPartitionSpec(
    startMapIndex: Int,
    endMapIndex: Int,
    numReducers: Int) extends ShufflePartitionSpec

// A partition that reads the map outputs of reducer 0 of a single-partition shuffle in map index
// order, with one reader per map output and up to `maxMapOutputsInFlight` fetched at a time.
case class OrderedMapOutputsPartitionSpec(
    numMaps: Int,
    maxMapOutputsInFlight: Int) extends ShufflePartitionSpec

/**
 * The [[Partition]] used by [[ShuffledRowRDD]].
 */
private[execution] final case class ShuffledRowRDDPartition(
  index: Int, spec: ShufflePartitionSpec) extends Partition

/**
 * A Partitioner that might group together one or more partitions from the parent.
 *
 * @param parent a parent partitioner
 * @param partitionStartIndices indices of partitions in parent that should create new partitions
 *   in child (this should be an array of increasing partition IDs). For example, if we have a
 *   parent with 5 partitions, and partitionStartIndices is [0, 2, 4], we get three output
 *   partitions, corresponding to partition ranges [0, 1], [2, 3] and [4] of the parent partitioner.
 */
class CoalescedPartitioner(val parent: Partitioner, val partitionStartIndices: Array[Int])
  extends Partitioner {

  @transient private lazy val parentPartitionMapping: Array[Int] = {
    val n = parent.numPartitions
    val result = new Array[Int](n)
    for (i <- partitionStartIndices.indices) {
      val start = partitionStartIndices(i)
      val end = if (i < partitionStartIndices.length - 1) partitionStartIndices(i + 1) else n
      for (j <- start until end) {
        result(j) = i
      }
    }
    result
  }

  override def numPartitions: Int = partitionStartIndices.length

  override def getPartition(key: Any): Int = {
    parentPartitionMapping(parent.getPartition(key))
  }

  override def equals(other: Any): Boolean = other match {
    case c: CoalescedPartitioner =>
      c.parent == parent && Arrays.equals(c.partitionStartIndices, partitionStartIndices)
    case _ =>
      false
  }

  override def hashCode(): Int = 31 * parent.hashCode() + Arrays.hashCode(partitionStartIndices)
}

/**
 * This is a specialized version of [[org.apache.spark.rdd.ShuffledRDD]] that is optimized for
 * shuffling rows instead of Java key-value pairs. Note that something like this should eventually
 * be implemented in Spark core, but that is blocked by some more general refactorings to shuffle
 * interfaces / internals.
 *
 * This RDD takes a [[ShuffleDependency]] (`dependency`),
 * and an array of [[ShufflePartitionSpec]] as input arguments.
 *
 * The `dependency` has the parent RDD of this RDD, which represents the dataset before shuffle
 * (i.e. map output). Elements of this RDD are (partitionId, Row) pairs.
 * Partition ids should be in the range [0, numPartitions - 1].
 * `dependency.partitioner` is the original partitioner used to partition
 * map output, and `dependency.partitioner.numPartitions` is the number of pre-shuffle partitions
 * (i.e. the number of partitions of the map output).
 */
class ShuffledRowRDD(
    var dependency: ShuffleDependency[Int, InternalRow, InternalRow],
    metrics: Map[String, SQLMetric],
    partitionSpecs: Array[ShufflePartitionSpec])
  extends RDD[InternalRow](dependency.rdd.context, Nil)
  with org.apache.spark.rdd.ShuffleReducePartitionMapping {

  /**
   * The reduce partition this RDD's partition reads, taken from its spec rather than assumed to be
   * the partition index: only a width-1 `CoalescedPartitionSpec` and a
   * `PartialReducerPartitionSpec` name a single reducer. An `OrderedMapOutputsPartitionSpec`
   * reads reducer 0. A coalesced range covers several, and a `PartialMapperPartitionSpec`
   * reads a mapper range rather than one reducer, so both report None (the scheduler then keeps
   * every reduce partition live instead of dropping records). See
   * `org.apache.spark.rdd.ShuffleReducePartitionMapping`.
   */
  override def reducePartitionIndex(partitionIndex: Int): Option[Int] = {
    if (partitionIndex < 0 || partitionIndex >= partitionSpecs.length) {
      None
    } else {
      partitionSpecs(partitionIndex) match {
        case CoalescedPartitionSpec(start, end, _) if end - start == 1 => Some(start)
        case PartialReducerPartitionSpec(reducerIndex, _, _, _) => Some(reducerIndex)
        case _: OrderedMapOutputsPartitionSpec => Some(0)
        case _ => None
      }
    }
  }

  def this(
      dependency: ShuffleDependency[Int, InternalRow, InternalRow],
      metrics: Map[String, SQLMetric]) = {
    this(dependency, metrics,
      Array.tabulate(dependency.partitioner.numPartitions)(i => CoalescedPartitionSpec(i, i + 1)))
  }

  dependency.rdd.context.setLocalProperty(
    SortShuffleManager.FETCH_SHUFFLE_BLOCKS_IN_BATCH_ENABLED_KEY,
    SQLConf.get.fetchShuffleBlocksInBatch.toString)

  override def getDependencies: Seq[Dependency[_]] = List(dependency)

  override val partitioner: Option[Partitioner] =
    if (partitionSpecs.length == 1 &&
        partitionSpecs.head.isInstanceOf[OrderedMapOutputsPartitionSpec]) {
      Some(new CoalescedPartitioner(dependency.partitioner, Array(0)))
    } else if (partitionSpecs.forall(_.isInstanceOf[CoalescedPartitionSpec])) {
      val indices = partitionSpecs.map(_.asInstanceOf[CoalescedPartitionSpec].startReducerIndex)
      // TODO this check is based on assumptions of callers' behavior but is sufficient for now.
      if (indices.toSet.size == partitionSpecs.length) {
        Some(new CoalescedPartitioner(dependency.partitioner, indices))
      } else {
        None
      }
    } else {
      None
    }

  override def getPartitions: Array[Partition] = {
    Array.tabulate[Partition](partitionSpecs.length) { i =>
      ShuffledRowRDDPartition(i, partitionSpecs(i))
    }
  }

  override def getPreferredLocations(partition: Partition): Seq[String] = {
    val tracker = SparkEnv.get.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
    partition.asInstanceOf[ShuffledRowRDDPartition].spec match {
      case CoalescedPartitionSpec(startReducerIndex, endReducerIndex, _) =>
        // TODO order by partition size.
        startReducerIndex.until(endReducerIndex).flatMap { reducerIndex =>
          tracker.getPreferredLocationsForShuffle(dependency, reducerIndex)
        }

      case PartialReducerPartitionSpec(_, startMapIndex, endMapIndex, _) =>
        tracker.getMapLocation(dependency, startMapIndex, endMapIndex)

      case PartialMapperPartitionSpec(mapIndex, _, _) =>
        tracker.getMapLocation(dependency, mapIndex, mapIndex + 1)

      case CoalescedMapperPartitionSpec(startMapIndex, endMapIndex, numReducers) =>
        tracker.getMapLocation(dependency, startMapIndex, endMapIndex)

      case _: OrderedMapOutputsPartitionSpec =>
        tracker.getPreferredLocationsForShuffle(dependency, 0)
    }
  }

  override def compute(split: Partition, context: TaskContext): Iterator[InternalRow] = {
    val tempMetrics = context.taskMetrics().createTempShuffleReadMetrics()
    // `SQLShuffleReadMetricsReporter` will update its own metrics for SQL exchange operator,
    // as well as the `tempMetrics` for basic shuffle metrics.
    val spec = split.asInstanceOf[ShuffledRowRDDPartition].spec
    val sqlMetricsReporter = spec match {
      case _: OrderedMapOutputsPartitionSpec =>
        // The readers' fetch callbacks update the remote request durations on Netty threads,
        // each holding only its own reader's lock, so those updates are serialized here.
        new SQLShuffleReadMetricsReporter(tempMetrics, metrics) {
          override def incRemoteReqsDuration(v: Long): Unit =
            synchronized { super.incRemoteReqsDuration(v) }
          override def incRemoteMergedReqsDuration(v: Long): Unit =
            synchronized { super.incRemoteMergedReqsDuration(v) }
        }
      case _ => new SQLShuffleReadMetricsReporter(tempMetrics, metrics)
    }
    spec match {
      case CoalescedPartitionSpec(startReducerIndex, endReducerIndex, _) =>
        SparkEnv.get.shuffleManagerFor(dependency).getReader[Int, InternalRow](
          dependency.shuffleHandle,
          startReducerIndex,
          endReducerIndex,
          context,
          sqlMetricsReporter).read().map(_._2)

      case PartialReducerPartitionSpec(reducerIndex, startMapIndex, endMapIndex, _) =>
        SparkEnv.get.shuffleManagerFor(dependency).getReader[Int, InternalRow](
          dependency.shuffleHandle,
          startMapIndex,
          endMapIndex,
          reducerIndex,
          reducerIndex + 1,
          context,
          sqlMetricsReporter).read().map(_._2)

      case PartialMapperPartitionSpec(mapIndex, startReducerIndex, endReducerIndex) =>
        SparkEnv.get.shuffleManagerFor(dependency).getReader[Int, InternalRow](
          dependency.shuffleHandle,
          mapIndex,
          mapIndex + 1,
          startReducerIndex,
          endReducerIndex,
          context,
          sqlMetricsReporter).read().map(_._2)

      case CoalescedMapperPartitionSpec(startMapIndex, endMapIndex, numReducers) =>
        SparkEnv.get.shuffleManagerFor(dependency).getReader[Int, InternalRow](
          dependency.shuffleHandle,
          startMapIndex,
          endMapIndex,
          0,
          numReducers,
          context,
          sqlMetricsReporter).read().map(_._2)

      case OrderedMapOutputsPartitionSpec(numMaps, maxMapOutputsInFlight) =>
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
        // Each map output is read with at most one request, so this keeps the task within
        // spark.reducer.maxReqsInFlight when positive. With a nonpositive limit, the fetcher
        // still allows its first request.
        // TODO: spark.reducer.maxBlocksInFlightPerAddress is enforced by each reader on its own,
        // not across them, so the task can have more blocks in flight from one remote address
        // than it allows. Counting the open readers of remote map outputs per address, taken
        // from the map statuses looked up above, would enforce it.
        val maxInFlight = math.max(1, math.min(maxMapOutputsInFlight,
          conf.get(config.REDUCER_MAX_REQS_IN_FLIGHT)))
        val shuffleManager = SparkEnv.get.shuffleManagerFor(dependency)
        new OrderedGatherIterator(mapSizes, maxBytesInFlight, maxInFlight, mapIndex => {
          metrics.get(ShuffledRowRDD.NUM_MAP_OUTPUTS_FETCHED_IN_ORDER).foreach(_ += 1)
          shuffleManager
            .getReader[Int, InternalRow](
              dependency.shuffleHandle, mapIndex, mapIndex + 1, 0, 1, context, sqlMetricsReporter)
            .read()
            .map(_._2)
        })
    }
  }

  override def clearDependencies(): Unit = {
    super.clearDependencies()
    dependency = null
  }
}

private[execution] object ShuffledRowRDD extends Logging {
  val NUM_MAP_OUTPUTS_FETCHED_IN_ORDER = "numMapOutputsFetchedInOrder"

  /** Returns a single-partition shuffle read in map index order. */
  def orderedGather(
      dependency: ShuffleDependency[Int, InternalRow, InternalRow],
      metrics: Map[String, SQLMetric],
      maxMapOutputsInFlight: Int): ShuffledRowRDD = {
    // With more than one output partition, each would only hold part of every map output.
    require(dependency.partitioner.numPartitions == 1,
      "The ordered gather requires a single-partition shuffle")
    // Each map output is read on its own, which never reads merged map outputs, so merging them
    // would be wasted work.
    dependency.setShuffleMergeAllowed(false)
    // Read on the driver: the dependency does not keep its parent RDD in the task.
    val numMaps = dependency.rdd.getNumPartitions
    new ShuffledRowRDD(dependency, metrics,
      Array(OrderedMapOutputsPartitionSpec(numMaps, maxMapOutputsInFlight)))
  }

  /**
   * Whether the ordered gather can read the shuffles of `shuffleManager`. It reads each map output
   * with its own reader over a one-map index range, which the sort shuffle supports. A shuffle
   * manager that ignored the map index range would return every row once per map output.
   */
  def supportsOrderedGather(shuffleManager: ShuffleManager): Boolean =
    shuffleManager.isInstanceOf[SortShuffleManager]

  /**
   * Builds the single-partition shuffle read. When `ordered` is true and the blocking shuffle
   * manager supports it (see `supportsOrderedGather`), it reads the map outputs in map index
   * order, with `orderedGather`. Otherwise it reads them in arrival order, and when `ordered`
   * was wanted, logs that it is unsupported (see `logArrivalOrderGather`). `metrics` is passed to
   * the read as is.
   */
  def gather(
      dependency: ShuffleDependency[Int, InternalRow, InternalRow],
      metrics: Map[String, SQLMetric],
      maxMapOutputsInFlight: Int,
      ordered: Boolean): ShuffledRowRDD = {
    val shuffleManager = SparkEnv.get.blockingShuffleManager
    if (ordered && supportsOrderedGather(shuffleManager)) {
      orderedGather(dependency, metrics, maxMapOutputsInFlight)
    } else {
      if (ordered) {
        logArrivalOrderGather(shuffleManager)
      }
      new ShuffledRowRDD(dependency, metrics)
    }
  }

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
