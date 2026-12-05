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
import org.apache.spark.sql.catalyst.expressions.{And, Attribute, Expression, Predicate, UnsafeProjection}
import org.apache.spark.sql.catalyst.plans.QueryPlan
import org.apache.spark.sql.catalyst.plans.physical.{Partitioning, SinglePartition, UnknownPartitioning}
import org.apache.spark.sql.catalyst.util.CharVarcharReadNormalization
import org.apache.spark.sql.connector.read.streaming.SparkDataStream
import org.apache.spark.sql.execution.metric.SQLMetrics
import org.apache.spark.util.ArrayImplicits._


/**
 * Physical plan node for scanning data from a local collection.
 *
 * `Seq` may not be serializable and ideally we should not send `rows` and `unsafeRows`
 * to the executors. Thus marking them as transient.
 */
case class LocalTableScanExec(
    output: Seq[Attribute],
    @transient rows: Seq[InternalRow],
    @transient stream: Option[SparkDataStream],
    // When true, the relation is scanned in a single partition, so this node reports a
    // `SinglePartition` output partitioning. Set by the `MarkSingleTaskExecution` optimizer rule.
    useSingleTask: Boolean = false,
    normalization: Option[CharVarcharReadNormalization] = None,
    preNormalizationFilters: Seq[Expression] = Nil)
  extends LeafExecNode
  with StreamSourceAwareSparkPlan
  with InputRDDCodegen {

  override lazy val metrics = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"))

  @transient private lazy val unsafeRows: Array[InternalRow] = {
    if (rows.isEmpty) {
      Array.empty
    } else {
      val proj = UnsafeProjection.create(output, output)
      rows.map(r => proj(r).copy()).toArray
    }
  }

  // Both the driver fast paths and the RDD (including whole-stage codegen) normalize only as
  // their consumer advances. A limit may stop before a row that fails a guard or length check.
  private def normalizeRows(
      norm: CharVarcharReadNormalization,
      index: Int,
      input: Iterator[InternalRow]): Iterator[InternalRow] = {
    val kept = preNormalizationFilters.reduceOption(And).fold(input) { condition =>
      val predicate = Predicate.create(condition, output)
      predicate.initialize(index)
      input.filter(predicate.eval)
    }
    val projection = norm.rowProjection(output)
    projection.initialize(index)
    kept.map(row => projection(row).copy())
  }

  @transient private lazy val rdd: RDD[InternalRow] = {
    if (rows.isEmpty) {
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
      val raw = sparkContext.parallelize(unsafeRows.toImmutableArraySeq, numSlices)
      normalization.fold(raw) { norm =>
        raw.mapPartitionsWithIndexInternal((index, iter) => normalizeRows(norm, index, iter))
      }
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
    if (rows.isEmpty) {
      Iterator("<empty>", output)
    } else {
      Iterator(output)
    }
  }

  override def executeCollect(): Array[InternalRow] = {
    val result = normalization.fold(unsafeRows) { norm =>
      normalizeRows(norm, 0, rows.iterator).toArray
    }
    longMetric("numOutputRows").add(result.length)
    sendDriverMetrics()
    result
  }

  override def executeTake(limit: Int): Array[InternalRow] = {
    val taken = normalization.fold(unsafeRows.take(limit)) { norm =>
      normalizeRows(norm, 0, rows.iterator).take(limit).toArray
    }
    longMetric("numOutputRows").add(taken.length)
    sendDriverMetrics()
    taken
  }

  override def executeTail(limit: Int): Array[InternalRow] = {
    val taken = normalization.fold(unsafeRows.takeRight(limit)) { norm =>
      normalizeRows(norm, 0, rows.reverseIterator).take(limit).toArray.reverse
    }
    longMetric("numOutputRows").add(taken.length)
    sendDriverMetrics()
    taken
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
    copy(
      output = output.map(QueryPlan.normalizeExpressions(_, output)),
      stream = None,
      preNormalizationFilters =
        preNormalizationFilters.map(QueryPlan.normalizeExpressions(_, output)))
  }
}
