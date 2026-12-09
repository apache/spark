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

import scala.concurrent.duration._

import org.apache.spark._
import org.apache.spark.internal.{Logging, LogKeys, LogThrottler}
import org.apache.spark.rdd.RDD
import org.apache.spark.shuffle.{BlockStoreShuffleReader, ShuffleManager}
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

/**
 * The [[Partition]] used by [[ShuffledRowRDD]].
 */
private final case class ShuffledRowRDDPartition(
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
   * `PartialReducerPartitionSpec`
   * name a single reducer. A coalesced range covers several, and a `PartialMapperPartitionSpec`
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

  // Set when the map outputs must be returned in map index order. See `enableOrderedGather`.
  private var orderedGather: Option[(OrderedGatherOptions, OrderedGatherMetrics)] = None

  /** Makes this single-partition RDD return the map outputs in map index order. */
  private[execution] def enableOrderedGather(
      options: OrderedGatherOptions,
      gatherMetrics: OrderedGatherMetrics): this.type = {
    // The ordered gather reads all map outputs into this RDD's only partition, in map index order.
    // With more than one output partition, each would only hold part of every map output.
    require(partitionSpecs.length == 1 && dependency.partitioner.numPartitions == 1,
      "The ordered gather requires a single-partition shuffle")
    // Merged map outputs would lose the map index of their rows.
    dependency.setShuffleMergeAllowed(false)
    orderedGather = Some((options, gatherMetrics))
    this
  }

  private[execution] def isOrderedGather: Boolean = orderedGather.isDefined

  dependency.rdd.context.setLocalProperty(
    SortShuffleManager.FETCH_SHUFFLE_BLOCKS_IN_BATCH_ENABLED_KEY,
    SQLConf.get.fetchShuffleBlocksInBatch.toString)

  override def getDependencies: Seq[Dependency[_]] = List(dependency)

  override val partitioner: Option[Partitioner] =
    if (partitionSpecs.forall(_.isInstanceOf[CoalescedPartitionSpec])) {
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
    }
  }

  /**
   * Reads this RDD's only partition with an [[OrderedGatherIterator]], which returns the map
   * outputs in map index order instead of the order they arrive in. It reads them in batches of map
   * index ranges, each through its own shuffle reader, which this method creates.
   */
  private def computeOrderedGather(
      options: OrderedGatherOptions,
      gatherMetrics: OrderedGatherMetrics,
      context: TaskContext): Iterator[InternalRow] = {
    val tempMetrics = context.taskMetrics().createTempShuffleReadMetrics()
    val sqlMetricsReporter = new SQLShuffleReadMetricsReporter(tempMetrics, metrics)
    val readMapOutputs = (startMapIndex: Int, endMapIndex: Int) => {
      val reader = SparkEnv.get.shuffleManagerFor(dependency).getReader(
        dependency.shuffleHandle,
        startMapIndex,
        endMapIndex,
        0,
        1,
        context,
        sqlMetricsReporter)
      reader match {
        case blockReader: BlockStoreShuffleReader[_, _] =>
          val (mapIndexes, mapOutputs) = blockReader.readMapOutputs()
          new MapOutputBatch(mapIndexes, mapOutputs.map { case (mapIndex, records) =>
            (mapIndex, records.map(_._2.asInstanceOf[InternalRow]))
          })
        case _ =>
          // Without per-map reads, the map outputs could not be returned in order. Fail rather
          // than read them in arrival order: once `topKSortFallbackThreshold` is lowered, sorted
          // LIMIT and OFFSET queries that run as a top-K sort today, with the right rows, are
          // gathered here, and reading them in arrival order would return wrong rows silently.
          throw SparkException.internalError(
            "The ordered CollectLimitExec gather requires a BlockStoreShuffleReader, but got " +
              s"${reader.getClass.getName}.", category = "SHUFFLE")
      }
    }
    new OrderedGatherIterator(
      context, options, gatherMetrics, dependency.serializer, readMapOutputs)
  }

  override def compute(split: Partition, context: TaskContext): Iterator[InternalRow] = {
    orderedGather match {
      case Some((options, gatherMetrics)) =>
        // The CollectLimitExec gather returns the map outputs in map index order, so that LIMIT
        // and OFFSET apply to the same rows as driver collection. See `enableOrderedGather`.
        return computeOrderedGather(options, gatherMetrics, context)
      case None =>
    }
    val tempMetrics = context.taskMetrics().createTempShuffleReadMetrics()
    // `SQLShuffleReadMetricsReporter` will update its own metrics for SQL exchange operator,
    // as well as the `tempMetrics` for basic shuffle metrics.
    val sqlMetricsReporter = new SQLShuffleReadMetricsReporter(tempMetrics, metrics)
    val reader = split.asInstanceOf[ShuffledRowRDDPartition].spec match {
      case CoalescedPartitionSpec(startReducerIndex, endReducerIndex, _) =>
        SparkEnv.get.shuffleManagerFor(dependency).getReader(
          dependency.shuffleHandle,
          startReducerIndex,
          endReducerIndex,
          context,
          sqlMetricsReporter)

      case PartialReducerPartitionSpec(reducerIndex, startMapIndex, endMapIndex, _) =>
        SparkEnv.get.shuffleManagerFor(dependency).getReader(
          dependency.shuffleHandle,
          startMapIndex,
          endMapIndex,
          reducerIndex,
          reducerIndex + 1,
          context,
          sqlMetricsReporter)

      case PartialMapperPartitionSpec(mapIndex, startReducerIndex, endReducerIndex) =>
        SparkEnv.get.shuffleManagerFor(dependency).getReader(
          dependency.shuffleHandle,
          mapIndex,
          mapIndex + 1,
          startReducerIndex,
          endReducerIndex,
          context,
          sqlMetricsReporter)

      case CoalescedMapperPartitionSpec(startMapIndex, endMapIndex, numReducers) =>
        SparkEnv.get.shuffleManagerFor(dependency).getReader(
          dependency.shuffleHandle,
          startMapIndex,
          endMapIndex,
          0,
          numReducers,
          context,
          sqlMetricsReporter)
    }
    reader.read().asInstanceOf[Iterator[Product2[Int, InternalRow]]].map(_._2)
  }

  override def clearDependencies(): Unit = {
    super.clearDependencies()
    dependency = null
  }
}

object ShuffledRowRDD extends Logging {

  // The shuffle manager is the same for every query of the JVM, so the warning of
  // `logArrivalOrderGather` says the same each time.
  private val arrivalOrderGatherLogThrottler =
    new LogThrottler(bucketSize = 1, tokenRecoveryInterval = 1.hour)

  /**
   * Logs that the `CollectLimitExec` gather returns the child partitions in arrival order, since
   * the ordered gather cannot read the shuffles of `shuffleManager`. At most once an hour.
   */
  private[execution] def logArrivalOrderGather(shuffleManager: ShuffleManager): Unit =
    arrivalOrderGatherLogThrottler.throttled { skipped =>
      logWarning(log"The CollectLimitExec gather returns the child partitions in arrival " +
        log"order: the ordered gather cannot read the shuffles of " +
        log"${MDC(LogKeys.CLASS_NAME, shuffleManager.getClass.getName)} (" +
        log"${MDC(LogKeys.NUM_SKIPPED, skipped)} warnings skipped since the last one).")
    }

  /** Whether the ordered gather can read the shuffles of `shuffleManager` in map index order. */
  private[execution] def supportsOrderedGather(shuffleManager: ShuffleManager): Boolean =
    shuffleManager match {
      case _: SortShuffleManager => true
      case _ => false
    }
}
