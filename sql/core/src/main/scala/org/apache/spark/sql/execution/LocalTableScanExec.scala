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

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, UnsafeProjection}
import org.apache.spark.sql.catalyst.plans.physical.{Partitioning, SinglePartition, UnknownPartitioning}
import org.apache.spark.sql.catalyst.util.CharVarcharReadNormalization
import org.apache.spark.sql.connector.read.streaming.SparkDataStream
import org.apache.spark.sql.execution.metric.SQLMetrics
import org.apache.spark.util.ArrayImplicits._


/**
 * Physical plan node for scanning data from a local collection.
 *
 * The local rows stay on the driver; the input `Seq` need not be serializable.
 */
case class LocalTableScanExec(
    output: Seq[Attribute],
    @transient private val inputRows: Seq[InternalRow],
    @transient stream: Option[SparkDataStream],
    // When true, the relation is scanned in a single partition, so this node reports a
    // `SinglePartition` output partitioning. Set by the `MarkSingleTaskExecution` optimizer rule.
    useSingleTask: Boolean = false,
    normalization: Option[CharVarcharReadNormalization] = None)
  extends LeafExecNode
  with StreamSourceAwareSparkPlan
  with InputRDDCodegen {

  override lazy val metrics = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"))

  /** Rows as returned by the scan, without forcing a projection just to inspect the plan. */
  @transient lazy val rows: Seq[InternalRow] = if (normalization.isEmpty) {
    inputRows
  } else {
    new IndexedSeq[InternalRow] {
      override lazy val length: Int = inputRows.length
      override def apply(i: Int): InternalRow = unsafeRows(i)
    }
  }

  @transient private lazy val unsafeRows: Array[InternalRow] = {
    if (inputRows.isEmpty) {
      Array.empty
    } else {
      val raw = UnsafeProjection.create(output, output)
      // LocalScan first materializes the raw rows, including their lazy getters. Only padding
      // that cannot fail is scan-owned here; failable checks remain in the consuming Project.
      val project = normalization.fold[InternalRow => InternalRow](raw) { norm =>
        val pad = norm.rowProjection(output)
        pad.initialize(0)
        row => pad(raw(row))
      }
      inputRows.map(row => project(row).copy()).toArray
    }
  }

  @transient private lazy val rdd: RDD[InternalRow] = {
    if (inputRows.isEmpty) {
      if (useSingleTask) {
        // Produce a single empty partition to match the `SinglePartition` reported by
        // `outputPartitioning`. `emptyRDD` has zero partitions, and running e.g. a global
        // aggregation on a zero-partition RDD with the shuffle elided would return no rows
        // instead of the single row expected on empty input.
        sparkContext.parallelize(Seq.empty[InternalRow], 1)
      } else {
        sparkContext.emptyRDD
      }
    } else {
      val numSlices = if (useSingleTask) {
        1
      } else {
        math.min(unsafeRows.length, session.leafNodeDefaultParallelism)
      }
      sparkContext.parallelize(unsafeRows.toImmutableArraySeq, numSlices)
    }
  }

  override def outputPartitioning: Partitioning = {
    if (useSingleTask) {
      SinglePartition
    } else {
      UnknownPartitioning(0)
    }
  }

  protected override def doExecute(): RDD[InternalRow] = {
    val numOutputRows = longMetric("numOutputRows")
    rdd.map { r =>
      numOutputRows += 1
      r
    }
  }

  override protected def stringArgs: Iterator[Any] = {
    if (inputRows.isEmpty) {
      Iterator("<empty>", output)
    } else {
      Iterator(output)
    }
  }

  override def executeCollect(): Array[InternalRow] = {
    longMetric("numOutputRows").add(unsafeRows.length)
    sendDriverMetrics()
    unsafeRows
  }

  override def executeTake(limit: Int): Array[InternalRow] = {
    val taken = unsafeRows.take(limit)
    longMetric("numOutputRows").add(taken.length)
    sendDriverMetrics()
    taken
  }

  override def executeTail(limit: Int): Array[InternalRow] = {
    val taken: Seq[InternalRow] = unsafeRows.takeRight(limit).toImmutableArraySeq
    longMetric("numOutputRows").add(taken.size)
    sendDriverMetrics()
    taken.toArray
  }

  // Input is already UnsafeRows.
  override protected val createUnsafeProjection: Boolean = false

  override def inputRDD: RDD[InternalRow] = rdd

  override def getStream: Option[SparkDataStream] = stream

  private def sendDriverMetrics(): Unit = {
    val executionId = sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY)
    SQLMetrics.postDriverMetricUpdates(sparkContext, executionId, metrics.values.toSeq)
  }

  // Don't care about `stream` when canonicalizing.
  override protected def doCanonicalize(): SparkPlan = {
    super.doCanonicalize().asInstanceOf[LocalTableScanExec].copy(stream = None)
  }
}

object LocalTableScanExec {
  // Keep the original extractor, but expose the scan's output rows, not its constructor input.
  def unapply(scan: LocalTableScanExec)
      : Option[(Seq[Attribute], Seq[InternalRow], Option[SparkDataStream], Boolean)] =
    Option(scan).map(s => (s.output, s.rows, s.stream, s.useSingleTask))
}
