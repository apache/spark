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

package org.apache.spark.sql.execution.datasources.v2

import java.util.Objects

import org.apache.spark.{SparkContext, TaskContext}
import org.apache.spark.internal.{Logging, LogKeys}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, SortOrder}
import org.apache.spark.sql.connector.read.{InputPartition, PartitionReader, PartitionReaderFactory, Scan}
import org.apache.spark.sql.connector.read.streaming.{MicroBatchStream, Offset, PartitionOffset, SupportsRealTimeMode, SupportsRealTimeRead}
import org.apache.spark.sql.connector.read.streaming.SupportsRealTimeRead.RecordStatus
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.LeafExecNode
import org.apache.spark.sql.internal.connector.PartitionOffsetWithIndex
import org.apache.spark.util.{Clock, CollectionAccumulator, SystemClock, TaskCompletionListener, Utils}
import org.apache.spark.util.ArrayImplicits._

/* The singleton object to control the time in testing */
object LowLatencyClock {
  private var clock: Clock = new SystemClock

  def getClock: Clock = clock

  def getTimeMillis(): Long = {
    clock.getTimeMillis()
  }

  def waitTillTime(targetTime: Long): Unit = {
    clock.waitTillTime(targetTime)
  }

  def setClock(inputClock: Clock): Unit = {
    clock = inputClock
  }
}

/** A finite source response has one resume position after all of its rows are consumed. */
private[sql] trait SupportsRealTimeBatchRead extends PartitionReader[InternalRow] {
  def partitionIndex: Int
  def readNext(deadlineMs: Long): Boolean
  def hasPendingRecords: Boolean
  def stopPolling(): Unit
  def completedOffset: Option[PartitionOffset]
  private[sql] def onBatchReadCompletion(successful: Boolean): Unit = {}
}

private[sql] class RealTimeBatchReaderWrap(
    reader: SupportsRealTimeBatchRead,
    deadlineMs: Long,
    offsets: CollectionAccumulator[PartitionOffsetWithIndex]) extends PartitionReader[InternalRow] {
  private var finished = false
  private var preparedRow = false
  private var firstFailure: Option[Throwable] = None
  private var closed = false

  TaskContext.get().addTaskPreCompletionListener(new TaskCompletionListener {
    override def onTaskCompletion(context: TaskContext): Unit = {
      if (!context.isInterrupted() && !context.isFailed()) finish()
    }
  })

  private def retainingFailure[T](body: => T): T = {
    firstFailure.foreach(throw _)
    try body catch {
      case error: Throwable =>
        reader.onBatchReadCompletion(successful = false)
        if (firstFailure.isEmpty) firstFailure = Some(error)
        throw error
    }
  }

  // Successful cleanup may complete a trailer but must not discard an unread row. Rows are
  // forwarded at get(), not at sink acknowledgement. An unread row prevents offset reporting.
  private def finish(): Unit = retainingFailure {
    val context = TaskContext.get()
    def successful: Boolean = !context.isInterrupted() && !context.isFailed()
    if (!finished && successful) {
      reader.stopPolling()
      if (successful && preparedRow) {
        throw QueryExecutionErrors.realTimeSourceUnconsumedRowsError(reader.partitionIndex)
      }
      while (successful && reader.hasPendingRecords) {
        val unread = reader.readNext(0L)
        if (successful && unread) {
          throw QueryExecutionErrors.realTimeSourceUnconsumedRowsError(reader.partitionIndex)
        }
      }
      if (successful) {
        val completed = reader.completedOffset
        if (successful) {
          completed.foreach { offset =>
            offsets.add(PartitionOffsetWithIndex(reader.partitionIndex, offset))
          }
          finished = true
          reader.onBatchReadCompletion(successful = true)
        }
      }
    }
  }

  override def next(): Boolean = retainingFailure {
    if (preparedRow) {
      throw QueryExecutionErrors.realTimeSourceUnconsumedRowsError(reader.partitionIndex)
    }
    if (finished) {
      false
    } else {
      var available = false
      while (!available &&
          (reader.hasPendingRecords || LowLatencyClock.getTimeMillis() < deadlineMs)) {
        available = reader.readNext(deadlineMs)
      }
      if (available) preparedRow = true else finish()
      available
    }
  }

  override def get(): InternalRow = retainingFailure {
    val row = reader.get()
    preparedRow = false
    row
  }

  override def close(): Unit = Utils.tryWithSafeFinally {
    firstFailure.foreach(throw _)
    val context = TaskContext.get()
    if (!context.isInterrupted() && !context.isFailed()) finish()
  } {
    if (!closed) {
      closed = true
      val context = TaskContext.get()
      if (!finished || preparedRow || firstFailure.nonEmpty ||
          context.isInterrupted() || context.isFailed()) {
        reader.onBatchReadCompletion(successful = false)
      }
      try reader.close() catch {
        case error: Throwable =>
          reader.onBatchReadCompletion(successful = false)
          if (firstFailure.isEmpty) firstFailure = Some(error)
          throw error
      }
    }
  }
}

/**
 * A wrap reader that turns a Partition Reader extending SupportsRealTimeRead to a
 * normal PartitionReader and follow the task termination time `lowLatencyEndTime`, and
 * report end offsets in the end to `endOffsets`.
 */
case class LowLatencyReaderWrap(
    reader: SupportsRealTimeRead[InternalRow],
    lowLatencyEndTime: Long,
    endOffsets: CollectionAccumulator[PartitionOffsetWithIndex])
    extends PartitionReader[InternalRow] {

  override def next(): Boolean = {
    val curTime = LowLatencyClock.getTimeMillis()
    val ret = if (curTime >= lowLatencyEndTime) {
      RecordStatus.newStatusWithoutArrivalTime(false)
    } else {
      reader.nextWithTimeout(curTime, lowLatencyEndTime - curTime)
    }

    if (!ret.hasRecord) {
      // The way of using TaskContext.get().partitionId() to map to a partition
      // may be fragile as it relies on thread locals.
      endOffsets.add(
        new PartitionOffsetWithIndex(TaskContext.get().partitionId(), reader.getOffset)
      )
    }
    ret.hasRecord
  }

  override def get(): InternalRow = {
    reader.get()
  }

  override def close(): Unit = {
    reader.close()
  }
}

/**
 * Wrapper factory that creates RealTimeBatchReaderWrap for a reader that implements
 * SupportsRealTimeBatchRead, and LowLatencyReaderWrap for a reader that implements
 * SupportsRealTimeRead.
 */
case class LowLatencyReaderFactoryWrap(
    partitionReaderFactory: PartitionReaderFactory,
    lowLatencyEndTime: Long,
    endOffsets: CollectionAccumulator[PartitionOffsetWithIndex])
    extends PartitionReaderFactory
    with Logging {
  override def createReader(partition: InputPartition): PartitionReader[InternalRow] = {
    val rowReader = partitionReaderFactory.createReader(partition)
    rowReader match {
      case batch: SupportsRealTimeBatchRead =>
        return new RealTimeBatchReaderWrap(batch, lowLatencyEndTime, endOffsets)
      case _ =>
    }
    assert(rowReader.isInstanceOf[SupportsRealTimeRead[InternalRow]])
    logInfo(
      log"Creating low latency PartitionReader, stopping at " +
      log"${MDC(LogKeys.TO_TIME, lowLatencyEndTime)}"
    )
    LowLatencyReaderWrap(
      rowReader.asInstanceOf[SupportsRealTimeRead[InternalRow]],
      lowLatencyEndTime,
      endOffsets
    )
  }
}

/**
 * Physical plan node for Real-time Mode to scan/read data from a data source.
 */
case class RealTimeStreamScanExec(
    output: Seq[Attribute],
    @transient scan: Scan,
    @transient stream: MicroBatchStream,
    @transient start: Offset,
    batchDurationMs: Long)
    extends LeafExecNode with DataSourceV2ScanExecBase {

  assert(stream.isInstanceOf[SupportsRealTimeMode])

  override def keyGroupedPartitioning: Option[Seq[Expression]] = None

  override def ordering: Option[Seq[SortOrder]] = None

  val endOffsetsAccumulator: CollectionAccumulator[PartitionOffsetWithIndex] = {
    SparkContext.getActive.map(_.collectionAccumulator[PartitionOffsetWithIndex]).get
  }

  override def equals(other: Any): Boolean = other match {
    case other: RealTimeStreamScanExec =>
      this.stream == other.stream &&
      this.batchDurationMs == other.batchDurationMs
    case _ => false
  }

  override def hashCode(): Int = Objects.hashCode(stream, batchDurationMs)

  override lazy val readerFactory: PartitionReaderFactory = stream.createReaderFactory()

  override lazy val inputPartitions: Seq[InputPartition] = {
    val lls = stream.asInstanceOf[SupportsRealTimeMode]
    assert(lls != null)
    lls.planInputPartitions(start).toImmutableArraySeq
  }

  override def simpleString(maxFields: Int): String =
    s"${super.simpleString(maxFields)} [batchDurationMs=${batchDurationMs}ms]"

  override lazy val inputRDD: RDD[InternalRow] = {

    val inputRDD = new DataSourceRDD(
      sparkContext,
      partitions,
      LowLatencyReaderFactoryWrap(
        readerFactory,
        LowLatencyClock.getTimeMillis() + batchDurationMs,
        endOffsetsAccumulator
      ),
      supportsColumnar,
      customMetrics
    )
    postDriverMetrics(scan.reportDriverMetrics())
    inputRDD
  }
}
