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

import java.io.IOException

import org.apache.arrow.vector.IntVector

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.read.{Batch, InputPartition, PartitionReader, PartitionReaderFactory, Scan}
import org.apache.spark.sql.connector.read.Scan.ColumnarSupportMode
import org.apache.spark.sql.execution.vectorized.ReusedArrowColumnVector
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.sql.vectorized.{ArrowColumnVector, ColumnarBatch, ColumnVector}
import org.apache.spark.tags.DataSourceV2Test

@DataSourceV2Test
class BatchScanExecSuite extends SparkFunSuite {

  private def withReusedBatch(
      sizes: Iterator[Int])(f: PartitionReader[InternalRow] => Unit): Unit = {
    val values = new IntVector("id", ArrowUtils.rootAllocator)
    values.allocateNew(2)
    // The delegate refills the same batch and first vector, but transfers ownership of a
    // fresh second vector with every batch, including empty ones.
    val columns = Array[ColumnVector](new ReusedArrowColumnVector(values), null)
    val batch = new ColumnarBatch(columns)
    var owned: IntVector = null
    var closedWithLiveBatch = false
    val delegate = new PartitionReader[ColumnarBatch] {
      private var id = 0

      override def next(): Boolean = {
        assert(owned == null || owned.getValueCapacity == 0, "previous batch leaked a vector")
        if (!sizes.hasNext) return false
        val size = sizes.next()
        assert(values.getValueCapacity > 0, "batch released before the reader could refill it")
        owned = new IntVector("owned", ArrowUtils.rootAllocator)
        owned.allocateNew(2)
        owned.setValueCount(size)
        columns(1) = new ArrowColumnVector(owned)
        (0 until size).foreach { i =>
          values.set(i, id)
          id += 1
        }
        values.setValueCount(size)
        batch.setNumRows(size)
        true
      }

      override def get(): ColumnarBatch = batch

      override def close(): Unit = {
        closedWithLiveBatch = values.getValueCapacity > 0 &&
          (owned == null || owned.getValueCapacity == 0)
        if (owned != null && owned.getValueCapacity > 0) owned.close()
        values.close()
      }
    }
    val reader = new BatchRowsReader(delegate)
    try f(reader) finally reader.close()
    assert(closedWithLiveBatch)
    assert(values.getValueCapacity == 0)
  }

  test("read rows from a reused Arrow batch across empty and nonempty batches") {
    withReusedBatch(Iterator(2, 0, 1)) { reader =>
      assert(reader.next())
      val first = reader.get()
      assert(first.getInt(0) == 0)
      assert(reader.get() eq first)
      assert(reader.next())
      assert(reader.get().getInt(0) == 1)
      assert(reader.next())
      assert(reader.get().getInt(0) == 2)
      assert(!reader.next())
    }
  }

  test("leave a partially consumed batch for the delegate to close") {
    withReusedBatch(Iterator(2)) { reader =>
      assert(reader.next())
      assert(reader.get().getInt(0) == 0)
    }
  }

  test("leave the batch for the delegate to close after a read failure") {
    val failure = new IOException("reading the next batch")
    val sizes = Iterator.single(1) ++ Iterator.continually(throw failure)
    withReusedBatch(sizes) { reader =>
      assert(reader.next())
      assert(intercept[IOException](reader.next()) eq failure)
    }
  }

  test("checking fixed columnar support does not plan partitions or create a reader factory") {
    Seq(ColumnarSupportMode.SUPPORTED, ColumnarSupportMode.UNSUPPORTED).foreach { mode =>
      val scan = new Scan with Batch {
        override def readSchema(): StructType = new StructType()
        override def columnarSupportMode(): ColumnarSupportMode = mode
        override def toBatch(): Batch = this
        override def planInputPartitions(): Array[InputPartition] = fail("planned partitions")
        override def createReaderFactory(): PartitionReaderFactory = fail("created reader factory")
      }
      val plan = BatchScanExec(Nil, scan, Nil, table = null)
      assert(plan.supportsColumnar == (mode == ColumnarSupportMode.SUPPORTED))
    }
  }
}
