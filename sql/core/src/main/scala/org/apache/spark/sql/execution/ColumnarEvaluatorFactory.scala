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

import scala.jdk.CollectionConverters._

import org.apache.spark.{PartitionEvaluator, PartitionEvaluatorFactory, TaskContext}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, UnsafeProjection}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.execution.vectorized.{OffHeapColumnVector, OnHeapColumnVector, WritableColumnVector}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.CompletionIterator

class ColumnarToRowEvaluatorFactory(
    childOutput: Seq[Attribute],
    numOutputRows: SQLMetric,
    numInputBatches: SQLMetric,
    filter: Option[FilterEvaluatorFactory] = None)
    extends PartitionEvaluatorFactory[ColumnarBatch, InternalRow] {

  override def createEvaluator(): PartitionEvaluator[ColumnarBatch, InternalRow] = {
    new ColumnarToRowEvaluator
  }

  private class ColumnarToRowEvaluator extends PartitionEvaluator[ColumnarBatch, InternalRow] {
    override def eval(
        partitionIndex: Int,
        inputs: Iterator[ColumnarBatch]*): Iterator[InternalRow] = {
      assert(inputs.length == 1)
      val toUnsafe = UnsafeProjection.create(childOutput, childOutput)
      // Releases each batch once all its rows have been returned, before the next batch is
      // fetched, as the generated code of ColumnarToRowExec does in advanceBatch: flatMap checks
      // the iterator of the current batch, which runs its completion, before the next batch.
      val rows = inputs.head.flatMap { input =>
        numInputBatches += 1
        numOutputRows += input.numRows()
        CompletionIterator[InternalRow, Iterator[InternalRow]](
          input.rowIterator().asScala, input.closeIfFreeable())
      }
      // The row view reads columns on demand. A rejected row must not have the CHAR/VARCHAR
      // values of columns the filter never reads padded or checked. Materialize only the rows it
      // returns.
      filter.fold(rows)(_.createEvaluator().eval(partitionIndex, rows)).map(toUnsafe)
    }
  }
}

class RowToColumnarEvaluatorFactory(
    enableOffHeapColumnVector: Boolean,
    numRows: Int,
    schema: StructType,
    numInputRows: SQLMetric,
    numOutputBatches: SQLMetric)
    extends PartitionEvaluatorFactory[InternalRow, ColumnarBatch] {

  override def createEvaluator(): PartitionEvaluator[InternalRow, ColumnarBatch] = {
    new RowToColumnarEvaluator
  }

  private class RowToColumnarEvaluator extends PartitionEvaluator[InternalRow, ColumnarBatch] {
    override def eval(
        partitionIndex: Int,
        inputs: Iterator[InternalRow]*): Iterator[ColumnarBatch] = {
      assert(inputs.length == 1)
      val rowIterator = inputs.head
      new Iterator[ColumnarBatch] {
        private lazy val converters = new RowToColumnConverter(schema)
        private lazy val vectors: Array[WritableColumnVector] = if (enableOffHeapColumnVector) {
          OffHeapColumnVector.allocateColumns(numRows, schema).toArray
        } else {
          OnHeapColumnVector.allocateColumns(numRows, schema).toArray
        }
        private lazy val cb: ColumnarBatch = new ColumnarBatch(vectors.toArray)

        TaskContext.get().addTaskCompletionListener[Unit] { _ =>
          cb.close()
        }

        override def hasNext: Boolean = {
          rowIterator.hasNext
        }

        override def next(): ColumnarBatch = {
          cb.setNumRows(0)
          vectors.foreach(_.reset())
          var rowCount = 0
          while (rowCount < numRows && rowIterator.hasNext) {
            val row = rowIterator.next()
            converters.convert(row, vectors)
            rowCount += 1
          }
          cb.setNumRows(rowCount)
          numInputRows += rowCount
          numOutputBatches += 1
          cb
        }
      }
    }
  }
}
