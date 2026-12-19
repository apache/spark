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

package org.apache.spark.util.io

import java.nio.ByteBuffer

import scala.collection.mutable.ArrayBuffer
import scala.util.Random

import org.scalatest.PrivateMethodTester

import org.apache.spark.SparkFunSuite


class ChunkedByteBufferOutputStreamSuite extends SparkFunSuite with PrivateMethodTester {

  test("empty output") {
    val o = new ChunkedByteBufferOutputStream(1024, ByteBuffer.allocate)
    o.close()
    assert(o.toChunkedByteBuffer.size === 0)
  }

  test("write a single byte") {
    val o = new ChunkedByteBufferOutputStream(1024, ByteBuffer.allocate)
    o.write(10)
    o.close()
    val chunkedByteBuffer = o.toChunkedByteBuffer
    assert(chunkedByteBuffer.getChunks().length === 1)
    assert(chunkedByteBuffer.getChunks().head.array().toSeq === Seq(10.toByte))
  }

  test("write a single near boundary") {
    val o = new ChunkedByteBufferOutputStream(10, ByteBuffer.allocate)
    o.write(new Array[Byte](9))
    o.write(99)
    o.close()
    val chunkedByteBuffer = o.toChunkedByteBuffer
    assert(chunkedByteBuffer.getChunks().length === 1)
    assert(chunkedByteBuffer.getChunks().head.array()(9) === 99.toByte)
  }

  test("write a single at boundary") {
    val o = new ChunkedByteBufferOutputStream(10, ByteBuffer.allocate)
    o.write(new Array[Byte](10))
    o.write(99)
    o.close()
    val arrays = o.toChunkedByteBuffer.getChunks().map(_.array())
    assert(arrays.length === 2)
    assert(arrays(1).length === 1)
    assert(arrays(1)(0) === 99.toByte)
  }

  test("single chunk output") {
    val ref = new Array[Byte](8)
    Random.nextBytes(ref)
    val o = new ChunkedByteBufferOutputStream(10, ByteBuffer.allocate)
    o.write(ref)
    o.close()
    val arrays = o.toChunkedByteBuffer.getChunks().map(_.array())
    assert(arrays.length === 1)
    assert(arrays.head.length === ref.length)
    assert(arrays.head.toSeq === ref.toSeq)
  }

  test("single chunk output at boundary size") {
    val ref = new Array[Byte](10)
    Random.nextBytes(ref)
    val o = new ChunkedByteBufferOutputStream(10, ByteBuffer.allocate)
    o.write(ref)
    o.close()
    val arrays = o.toChunkedByteBuffer.getChunks().map(_.array())
    assert(arrays.length === 1)
    assert(arrays.head.length === ref.length)
    assert(arrays.head.toSeq === ref.toSeq)
  }

  test("multiple chunk output") {
    val ref = new Array[Byte](26)
    Random.nextBytes(ref)
    val o = new ChunkedByteBufferOutputStream(10, ByteBuffer.allocate)
    o.write(ref)
    o.close()
    val arrays = o.toChunkedByteBuffer.getChunks().map(_.array())
    assert(arrays.length === 3)
    assert(arrays(0).length === 10)
    assert(arrays(1).length === 10)
    assert(arrays(2).length === 6)

    assert(arrays(0).toSeq === ref.slice(0, 10))
    assert(arrays(1).toSeq === ref.slice(10, 20))
    assert(arrays(2).toSeq === ref.slice(20, 26))
  }

  test("multiple chunk output at boundary size") {
    val ref = new Array[Byte](30)
    Random.nextBytes(ref)
    val o = new ChunkedByteBufferOutputStream(10, ByteBuffer.allocate)
    o.write(ref)
    o.close()
    val arrays = o.toChunkedByteBuffer.getChunks().map(_.array())
    assert(arrays.length === 3)
    assert(arrays(0).length === 10)
    assert(arrays(1).length === 10)
    assert(arrays(2).length === 10)

    assert(arrays(0).toSeq === ref.slice(0, 10))
    assert(arrays(1).toSeq === ref.slice(10, 20))
    assert(arrays(2).toSeq === ref.slice(20, 30))
  }

  test("SPARK-36464: size returns correct positive number even with over 2GB data") {
    val data4M = 1024 * 1024 * 4
    val writeTimes = 513
    val ref = new Array[Byte](data4M)
    val o = new ChunkedByteBufferOutputStream(data4M, ByteBuffer.allocate)
    (0 until writeTimes).foreach(_ => o.write(ref))
    o.close()
    assert(o.size > 0L) // make sure it is not overflowing
    assert(o.size == ref.length.toLong * writeTimes)
  }

  test("SPARK-62048: chunk ownership during disposal and transfer") {
    val chunks = PrivateMethod[ArrayBuffer[ByteBuffer]](Symbol("chunks"))
    val allocated = new ArrayBuffer[ByteBuffer]
    def allocate(size: Int): ByteBuffer = {
      val buffer = ByteBuffer.allocate(size)
      allocated += buffer
      buffer
    }
    def assertOwned(stream: ChunkedByteBufferOutputStream, expected: Seq[ByteBuffer]): Unit = {
      val owned = stream.invokePrivate(chunks()).toVector
      assert(owned.size === expected.size)
      owned.zip(expected).foreach { case (actual, original) => assert(actual eq original) }
    }

    val discarded = new ChunkedByteBufferOutputStream(10, allocate)
    discarded.write(new Array[Byte](15))
    assertOwned(discarded, allocated.toSeq)
    discarded.dispose()
    assertOwned(discarded, Seq.empty)

    allocated.clear()
    val allocationFailure = new ChunkedByteBufferOutputStream(10, size => {
      if (size != 10) throw new IllegalStateException("allocation failed")
      allocate(size)
    })
    allocationFailure.write(new Array[Byte](15))
    allocationFailure.close()
    intercept[IllegalStateException](allocationFailure.toChunkedByteBuffer)
    assertOwned(allocationFailure, allocated.toSeq)
    allocationFailure.dispose()
    assertOwned(allocationFailure, Seq.empty)

    allocated.clear()
    val data = (1 to 15).map(_.toByte).toArray
    val transferred = new ChunkedByteBufferOutputStream(10, allocate)
    transferred.write(data)
    transferred.close()
    val buffer = transferred.toChunkedByteBuffer
    assertOwned(transferred, Seq.empty)
    assert(buffer.chunks(0) eq allocated(0))
    assert(buffer.chunks(1) eq allocated(2))
    transferred.dispose()
    assertOwned(transferred, Seq.empty)
    assert(buffer.toArray.toSeq === data.toSeq)
    buffer.dispose()

    allocated.clear()
    val failing = new ChunkedByteBufferOutputStream(10, size => {
      val buffer = allocate(size)
      // Make the constructor reject the first chunk after the trimmed chunk has been allocated.
      if (size != 10) allocated.head.position(1)
      buffer
    })
    failing.write(new Array[Byte](15))
    failing.close()
    intercept[IllegalArgumentException](failing.toChunkedByteBuffer)
    assertOwned(failing, Seq(allocated(0), allocated(2)))
    failing.dispose()
    assertOwned(failing, Seq.empty)
  }

  test("SPARK-62048: dispose does not allocate") {
    var allocations = 0
    val allocator = (size: Int) => {
      allocations += 1
      ByteBuffer.allocate(size)
    }
    val o = new ChunkedByteBufferOutputStream(10, allocator)
    o.write(new Array[Byte](15))
    assert(allocations === 2)
    o.dispose()
    o.dispose()
    assert(allocations === 2)
    intercept[IllegalArgumentException](o.toChunkedByteBuffer)

    // dispose() still works when toChunkedByteBuffer fails to allocate the trimmed last chunk.
    val failingAllocator = (size: Int) => {
      if (size != 10) throw new IllegalStateException("allocation failed")
      ByteBuffer.allocate(size)
    }
    val o2 = new ChunkedByteBufferOutputStream(10, failingAllocator)
    o2.write(new Array[Byte](15))
    o2.close()
    intercept[IllegalStateException](o2.toChunkedByteBuffer)
    o2.dispose()
  }
}
