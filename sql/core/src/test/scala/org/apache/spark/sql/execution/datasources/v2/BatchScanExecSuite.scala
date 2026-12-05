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

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.UnsafeProjection
import org.apache.spark.sql.connector.read.{Batch, InputPartition, PartitionReader, PartitionReaderFactory, Scan}
import org.apache.spark.sql.connector.read.Scan.ColumnarSupportMode
import org.apache.spark.sql.execution.vectorized.ConstantColumnVector
import org.apache.spark.sql.types.{DataType, IntegerType, StringType, StructType}
import org.apache.spark.sql.vectorized.{ColumnarBatch, ColumnVector}
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.unsafe.types.UTF8String

@DataSourceV2Test
class BatchScanExecSuite extends SparkFunSuite {

  // Each batch owns its first vector. The reader owns the second and reuses it across batches.
  private class Batches(sizes: Int*) extends PartitionReader[ColumnarBatch] {
    val events = ArrayBuffer.empty[String]
    private val shared = new ConstantColumnVector(sizes.max, StringType)
    shared.setUtf8String(UTF8String.fromString("shared"))
    private val batches = sizes.iterator.zipWithIndex.map { case (size, index) =>
      val owned = new ConstantColumnVector(size, IntegerType) {
        override def closeIfFreeable(): Unit = {
          events += s"release $index"
          super.close()
        }
      }
      new ColumnarBatch(Array[ColumnVector](owned, shared), size)
    }
    private var current: ColumnarBatch = _

    override def next(): Boolean = {
      events += "next"
      current = if (batches.hasNext) batches.next() else null
      current != null
    }

    override def get(): ColumnarBatch = current

    override def close(): Unit = {
      events += "close"
      shared.close()
    }

    def rowReader: PartitionReader[InternalRow] = {
      val projection = UnsafeProjection.create(Array[DataType](IntegerType, StringType))
      new BatchRowsReader(this, None, projection)
    }
  }

  test("release each batch before advancing, including empty and final batches") {
    val batches = new Batches(1, 0, 1)
    val reader = batches.rowReader
    try {
      assert(reader.next())
      assert(reader.get().getUTF8String(1).toString == "shared")
      assert(reader.next())
      assert(reader.get().getUTF8String(1).toString == "shared")
      assert(!reader.next())
      assert(batches.events ==
        Seq("next", "release 0", "next", "release 1", "next", "release 2", "next"))
    } finally {
      reader.close()
    }
    assert(batches.events.takeRight(2) == Seq("next", "close"))
  }

  test("closing a partially consumed batch releases it before closing the reader") {
    val batches = new Batches(2, 1)
    val reader = batches.rowReader
    try {
      assert(reader.next())
      assert(reader.get().getUTF8String(1).toString == "shared")
      assert(batches.events == Seq("next"))
    } finally {
      reader.close()
    }
    assert(batches.events == Seq("next", "release 0", "close"))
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
