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

package org.apache.spark.storage

import java.io.{FilterOutputStream, IOException, NotSerializableException, OutputStream}
import java.nio.ByteBuffer
import java.util.concurrent.atomic.AtomicInteger
import java.util.zip.Checksum

import scala.language.implicitConversions
import scala.reflect.ClassTag
import scala.util.Random

import com.esotericsoftware.kryo.{KryoException, KryoSerializable}
import com.esotericsoftware.kryo.io.{Input => KryoInput, Output => KryoOutput}
import org.mockito.{ArgumentMatchers, Mockito}
import org.scalatest._

import org.apache.spark._
import org.apache.spark.internal.config._
import org.apache.spark.internal.config.Tests.TEST_USE_COMPRESSED_OOPS_KEY
import org.apache.spark.io.{FailureGuardedLZFOutputStream, ZStdCompressionCodec}
import org.apache.spark.memory.{MemoryMode, UnifiedMemoryManager}
import org.apache.spark.serializer.{JavaSerializer, KryoSerializer, Serializer, SerializerManager}
import org.apache.spark.storage.memory.{BlockEvictionHandler, MemoryStore, PartiallySerializedBlock, PartiallyUnrolledIterator}
import org.apache.spark.util._
import org.apache.spark.util.io.ChunkedByteBuffer

case class OffHeapValue(override val estimatedSize: Long) extends KnownSizeEstimation

class MemoryStoreSuite
  extends SparkFunSuite
  with PrivateMethodTester
  with ResetSystemProperties {

  val conf: SparkConf = new SparkConf(false)
    .set(STORAGE_UNROLL_MEMORY_THRESHOLD, 512L)
    .set(MEMORY_OFFHEAP_ENABLED, true)
    .set(MEMORY_OFFHEAP_SIZE, 12000L)
    .set(MEMORY_STORAGE_FRACTION, 0.5)

  // Reuse a serializer across tests to avoid creating a new thread-local buffer on each test
  val serializer = new KryoSerializer(
    new SparkConf(false).set(Kryo.KRYO_SERIALIZER_BUFFER_SIZE.key, "1m"))

  val serializerManager = new SerializerManager(serializer, conf)

  // Implicitly convert strings to BlockIds for test clarity.
  implicit def StringToBlockId(value: String): BlockId = new TestBlockId(value)
  def rdd(rddId: Int, splitId: Int): RDDBlockId = RDDBlockId(rddId, splitId)

  // Save modified system properties so that we can restore them after tests.
  val originalCompressedOops = System.getProperty(TEST_USE_COMPRESSED_OOPS_KEY)

  def reinitializeSizeEstimator(useCompressedOops: String): Unit = {
    def set(k: String, v: String): Unit = {
      if (v == null) {
        System.clearProperty(k)
      } else {
        System.setProperty(k, v)
      }
    }
    set(TEST_USE_COMPRESSED_OOPS_KEY, useCompressedOops)
    val initialize = PrivateMethod[Unit](Symbol("initialize"))
    SizeEstimator invokePrivate initialize()
  }

  override def beforeEach(): Unit = {
    super.beforeEach()
    // Set compressedOops to true to get a deterministic test-case.
    reinitializeSizeEstimator("true")
  }

  override def afterEach(): Unit = {
    super.afterEach()
    // Restore system properties and SizeEstimator to their original states.
    reinitializeSizeEstimator(originalCompressedOops)
  }

  def makeMemoryStore(
      maxMem: Long,
      serializerManager: SerializerManager = serializerManager)
      : (MemoryStore, BlockInfoManager) = {
    val memManager = new UnifiedMemoryManager(conf, maxMem, maxMem / 2, 1)
    val blockInfoManager = new BlockInfoManager
    var memoryStore: MemoryStore = null
    val blockEvictionHandler = new BlockEvictionHandler {
      override private[storage] def dropFromMemory[T: ClassTag](
          blockId: BlockId,
          data: () => Either[Array[T], ChunkedByteBuffer]): StorageLevel = {
        memoryStore.remove(blockId)
        StorageLevel.NONE
      }
    }
    memoryStore =
      new MemoryStore(conf, blockInfoManager, serializerManager, memManager, blockEvictionHandler)
    memManager.setMemoryStore(memoryStore)
    (memoryStore, blockInfoManager)
  }

  /** The serializers to test the compression stream handling with. */
  private def testSerializers: Seq[Serializer] =
    Seq(new JavaSerializer(new SparkConf(false)), new KryoSerializer(new SparkConf(false)))

  /**
   * Returns a SerializerManager that serializes with `ser` and compresses RDD blocks with
   * [[CloseTrackingCompressionCodec]], after resetting the codec's counters.
   */
  private def closeTrackingSerializerManager(
      failOnClose: Boolean = false,
      ser: Serializer = new JavaSerializer(new SparkConf(false))): SerializerManager = {
    CloseTrackingCompressionCodec.reset(failOnClose)
    val compressionConf = conf.clone
      .set(IO_COMPRESSION_CODEC, classOf[CloseTrackingCompressionCodec].getName)
      .set(RDD_COMPRESS, true)
    new SerializerManager(ser, compressionConf)
  }

  /** An iterator over `numValues` byte arrays that throws `error` instead of returning the last. */
  private def failingIterator(numValues: Int, error: Throwable): Iterator[Any] = {
    (1 to numValues).iterator.map { i =>
      if (i == numValues) throw error
      new Array[Byte](10)
    }
  }

  private def assertSameContents[T](expected: Seq[T], actual: Seq[T], hint: String): Unit = {
    assert(actual.length === expected.length, s"wrong number of values returned in $hint")
    expected.iterator.zip(actual.iterator).foreach { case (e, a) =>
      assert(e === a, s"$hint did not return original values!")
    }
  }

  test("reserve/release unroll memory") {
    val (memoryStore, _) = makeMemoryStore(12000)
    assert(memoryStore.currentUnrollMemory === 0)
    assert(memoryStore.currentUnrollMemoryForThisTask === 0)

    def reserveUnrollMemoryForThisTask(memory: Long): Boolean = {
      memoryStore.reserveUnrollMemoryForThisTask(TestBlockId(""), memory, MemoryMode.ON_HEAP)
    }

    // Reserve
    assert(reserveUnrollMemoryForThisTask(100))
    assert(memoryStore.currentUnrollMemoryForThisTask === 100)
    assert(reserveUnrollMemoryForThisTask(200))
    assert(memoryStore.currentUnrollMemoryForThisTask === 300)
    assert(reserveUnrollMemoryForThisTask(500))
    assert(memoryStore.currentUnrollMemoryForThisTask === 800)
    assert(!reserveUnrollMemoryForThisTask(1000000))
    assert(memoryStore.currentUnrollMemoryForThisTask === 800) // not granted
    // Release
    memoryStore.releaseUnrollMemoryForThisTask(MemoryMode.ON_HEAP, 100)
    assert(memoryStore.currentUnrollMemoryForThisTask === 700)
    memoryStore.releaseUnrollMemoryForThisTask(MemoryMode.ON_HEAP, 100)
    assert(memoryStore.currentUnrollMemoryForThisTask === 600)
    // Reserve again
    assert(reserveUnrollMemoryForThisTask(4400))
    assert(memoryStore.currentUnrollMemoryForThisTask === 5000)
    assert(!reserveUnrollMemoryForThisTask(20000))
    assert(memoryStore.currentUnrollMemoryForThisTask === 5000) // not granted
    // Release again
    memoryStore.releaseUnrollMemoryForThisTask(MemoryMode.ON_HEAP, 1000)
    assert(memoryStore.currentUnrollMemoryForThisTask === 4000)
    memoryStore.releaseUnrollMemoryForThisTask(MemoryMode.ON_HEAP) // release all
    assert(memoryStore.currentUnrollMemoryForThisTask === 0)
  }

  test("safely unroll blocks") {
    val smallList = List.fill(40)(new Array[Byte](100))
    val bigList = List.fill(40)(new Array[Byte](1000))
    val ct = implicitly[ClassTag[Array[Byte]]]
    val (memoryStore, blockInfoManager) = makeMemoryStore(12000)
    assert(memoryStore.currentUnrollMemoryForThisTask === 0)

    def putIteratorAsValues[T](
        blockId: BlockId,
        iter: Iterator[T],
        classTag: ClassTag[T]): Either[PartiallyUnrolledIterator[T], Long] = {
      assert(blockInfoManager.lockNewBlockForWriting(
        blockId,
        new BlockInfo(StorageLevel.MEMORY_ONLY, classTag, tellMaster = false)))
      val res = memoryStore.putIteratorAsValues(blockId, iter, MemoryMode.ON_HEAP, classTag)
      blockInfoManager.unlock(blockId)
      res
    }

    // Unroll with all the space in the world. This should succeed.
    var putResult = putIteratorAsValues("unroll", smallList.iterator, ClassTag.Any)
    assert(putResult.isRight)
    assert(memoryStore.currentUnrollMemoryForThisTask === 0)
    assertSameContents(smallList, memoryStore.getValues("unroll").get.toSeq, "getValues")
    blockInfoManager.lockForWriting("unroll")
    assert(memoryStore.remove("unroll"))
    blockInfoManager.removeBlock("unroll")

    // Unroll with not enough space. This should succeed after kicking out someBlock1.
    assert(putIteratorAsValues("someBlock1", smallList.iterator, ct).isRight)
    assert(putIteratorAsValues("someBlock2", smallList.iterator, ct).isRight)
    putResult = putIteratorAsValues("unroll", smallList.iterator, ClassTag.Any)
    assert(putResult.isRight)
    assert(memoryStore.currentUnrollMemoryForThisTask === 0)
    assert(memoryStore.contains("someBlock2"))
    assert(!memoryStore.contains("someBlock1"))
    assertSameContents(smallList, memoryStore.getValues("unroll").get.toSeq, "getValues")
    blockInfoManager.lockForWriting("unroll")
    assert(memoryStore.remove("unroll"))
    blockInfoManager.removeBlock("unroll")

    // Unroll huge block with not enough space. Even after ensuring free space of 12000 * 0.4 =
    // 4800 bytes, there is still not enough room to unroll this block. This returns an iterator.
    // In the meantime, however, we kicked out someBlock2 before giving up.
    assert(putIteratorAsValues("someBlock3", smallList.iterator, ct).isRight)
    putResult = putIteratorAsValues("unroll", bigList.iterator, ClassTag.Any)
    assert(memoryStore.currentUnrollMemoryForThisTask > 0) // we returned an iterator
    assert(!memoryStore.contains("someBlock2"))
    assert(putResult.isLeft)
    assertSameContents(bigList, putResult.swap.getOrElse(fail()).toSeq, "putIterator")
    // The unroll memory was freed once the iterator returned by putIterator() was fully traversed.
    assert(memoryStore.currentUnrollMemoryForThisTask === 0)
  }

  def testPutIteratorAsValues[T](
      smallListValue: () => T,
      bigListValue: () => T,
      storageLevel: StorageLevel): Unit = {
    val (memoryStore, blockInfoManager) = makeMemoryStore(12000)
    val smallList = List.fill(40)(smallListValue())
    val bigList = List.fill(40)(bigListValue())
    def smallIterator: Iterator[Any] = smallList.iterator.asInstanceOf[Iterator[Any]]
    def bigIterator: Iterator[Any] = bigList.iterator.asInstanceOf[Iterator[Any]]
    assert(memoryStore.currentUnrollMemoryForThisTask === 0)

    def putIteratorAsValues[T](
        blockId: BlockId,
        iter: Iterator[T],
        classTag: ClassTag[T]): Either[PartiallyUnrolledIterator[T], Long] = {
      assert(blockInfoManager.lockNewBlockForWriting(
        blockId,
        new BlockInfo(storageLevel, classTag, tellMaster = false)))
      val res = memoryStore.putIteratorAsValues(blockId, iter, storageLevel.memoryMode, classTag)
      blockInfoManager.unlock(blockId)
      res
    }

    // Unroll with plenty of space. This should succeed and cache both blocks.
    val result1 = putIteratorAsValues("b1", smallIterator, ClassTag.Any)
    val result2 = putIteratorAsValues("b2", smallIterator, ClassTag.Any)
    assert(memoryStore.contains("b1"))
    assert(memoryStore.contains("b2"))
    assert(result1.isRight) // unroll was successful
    assert(result2.isRight)
    assert(memoryStore.currentUnrollMemoryForThisTask === 0)

    // Re-put these two blocks so block manager knows about them too. Otherwise, block manager
    // would not know how to drop them from memory later.
    blockInfoManager.lockForWriting("b1")
    memoryStore.remove("b1")
    blockInfoManager.removeBlock("b1")
    blockInfoManager.lockForWriting("b2")
    memoryStore.remove("b2")
    blockInfoManager.removeBlock("b2")
    putIteratorAsValues("b1", smallIterator, ClassTag.Any)
    putIteratorAsValues("b2", smallIterator, ClassTag.Any)

    // Unroll with not enough space. This should succeed but kick out b1 in the process.
    val result3 = putIteratorAsValues("b3", smallIterator, ClassTag.Any)
    assert(result3.isRight)
    assert(!memoryStore.contains("b1"))
    assert(memoryStore.contains("b2"))
    assert(memoryStore.contains("b3"))
    assert(memoryStore.currentUnrollMemoryForThisTask === 0)
    blockInfoManager.lockForWriting("b3")
    assert(memoryStore.remove("b3"))
    blockInfoManager.removeBlock("b3")
    putIteratorAsValues("b3", smallIterator, ClassTag.Any)

    // Unroll huge block with not enough space. This should fail and kick out b2 in the process.
    val result4 = putIteratorAsValues("b4", bigIterator, ClassTag.Any)
    assert(result4.isLeft) // unroll was unsuccessful
    assert(!memoryStore.contains("b1"))
    assert(!memoryStore.contains("b2"))
    assert(memoryStore.contains("b3"))
    assert(!memoryStore.contains("b4"))
    assert(memoryStore.currentUnrollMemoryForThisTask > 0) // we returned an iterator
    result4.swap.getOrElse(fail()).close()
    assert(memoryStore.currentUnrollMemoryForThisTask === 0) // close released the unroll memory
  }

  test("safely unroll blocks through putIteratorAsValues") {
    testPutIteratorAsValues(() => new Array[Byte](100), () => new Array[Byte](1000),
      StorageLevel.MEMORY_ONLY)
  }

  test("safely unroll blocks through putIteratorAsValues off-heap") {
    // Size the values so the sequence of block drops matches the one in the on-heap test. The
    // values are different since the sizes here are exact, vs. being estimated for on-heap.
    testPutIteratorAsValues(() => OffHeapValue(110), () => OffHeapValue(1500),
      StorageLevel(false, true, useOffHeap = true, deserialized = true, 1))
  }

  test("safely unroll blocks through putIteratorAsBytes") {
    val (memoryStore, blockInfoManager) = makeMemoryStore(8400)
    val smallList = List.fill(40)(new Array[Byte](100))
    val bigList = List.fill(40)(new Array[Byte](1000))
    def smallIterator: Iterator[Any] = smallList.iterator.asInstanceOf[Iterator[Any]]
    def bigIterator: Iterator[Any] = bigList.iterator.asInstanceOf[Iterator[Any]]
    assert(memoryStore.currentUnrollMemoryForThisTask === 0)

    def putIteratorAsBytes[T](
        blockId: BlockId,
        iter: Iterator[T],
        classTag: ClassTag[T]): Either[PartiallySerializedBlock[T], Long] = {
      assert(blockInfoManager.lockNewBlockForWriting(
        blockId,
        new BlockInfo(StorageLevel.MEMORY_ONLY_SER, classTag, tellMaster = false)))
      val res = memoryStore.putIteratorAsBytes(blockId, iter, classTag, MemoryMode.ON_HEAP)
      blockInfoManager.unlock(blockId)
      res
    }

    // Unroll with plenty of space. This should succeed and cache both blocks.
    val result1 = putIteratorAsBytes("b1", smallIterator, ClassTag.Any)
    val result2 = putIteratorAsBytes("b2", smallIterator, ClassTag.Any)
    assert(memoryStore.contains("b1"))
    assert(memoryStore.contains("b2"))
    assert(result1.isRight) // unroll was successful
    assert(result2.isRight)
    assert(memoryStore.currentUnrollMemoryForThisTask === 0)

    // Re-put these two blocks so block manager knows about them too. Otherwise, block manager
    // would not know how to drop them from memory later.
    blockInfoManager.lockForWriting("b1")
    memoryStore.remove("b1")
    blockInfoManager.removeBlock("b1")
    blockInfoManager.lockForWriting("b2")
    memoryStore.remove("b2")
    blockInfoManager.removeBlock("b2")
    putIteratorAsBytes("b1", smallIterator, ClassTag.Any)
    putIteratorAsBytes("b2", smallIterator, ClassTag.Any)

    // Unroll with not enough space. This should succeed but kick out b1 in the process.
    val result3 = putIteratorAsBytes("b3", smallIterator, ClassTag.Any)
    assert(result3.isRight)
    assert(!memoryStore.contains("b1"))
    assert(memoryStore.contains("b2"))
    assert(memoryStore.contains("b3"))
    assert(memoryStore.currentUnrollMemoryForThisTask === 0)
    blockInfoManager.lockForWriting("b3")
    assert(memoryStore.remove("b3"))
    blockInfoManager.removeBlock("b3")
    putIteratorAsBytes("b3", smallIterator, ClassTag.Any)

    // Unroll huge block with not enough space. This should fail and kick out b2 in the process.
    val result4 = putIteratorAsBytes("b4", bigIterator, ClassTag.Any)
    assert(result4.isLeft) // unroll was unsuccessful
    assert(!memoryStore.contains("b1"))
    assert(!memoryStore.contains("b2"))
    assert(memoryStore.contains("b3"))
    assert(!memoryStore.contains("b4"))
    assert(memoryStore.currentUnrollMemoryForThisTask > 0) // we returned an iterator
    result4.swap.getOrElse(fail()).discard()
    assert(memoryStore.currentUnrollMemoryForThisTask === 0) // discard released the unroll memory
  }

  test("PartiallySerializedBlock.valuesIterator") {
    val (memoryStore, blockInfoManager) = makeMemoryStore(12000)
    val bigList = List.fill(40)(new Array[Byte](1000))
    def bigIterator: Iterator[Any] = bigList.iterator.asInstanceOf[Iterator[Any]]

    // Unroll huge block with not enough space. This should fail.
    assert(blockInfoManager.lockNewBlockForWriting(
      "b1",
      new BlockInfo(StorageLevel.MEMORY_ONLY_SER, ClassTag.Any, tellMaster = false)))
    val res = memoryStore.putIteratorAsBytes("b1", bigIterator, ClassTag.Any, MemoryMode.ON_HEAP)
    blockInfoManager.unlock("b1")
    assert(res.isLeft)
    assert(memoryStore.currentUnrollMemoryForThisTask > 0)
    val valuesReturnedFromFailedPut = res.swap.getOrElse(fail())
      .valuesIterator.toSeq // force materialization
    assertSameContents(
      bigList, valuesReturnedFromFailedPut, "PartiallySerializedBlock.valuesIterator()")
    // The unroll memory was freed once the iterator was fully traversed.
    assert(memoryStore.currentUnrollMemoryForThisTask === 0)
  }

  test("PartiallySerializedBlock.finishWritingToStream") {
    val (memoryStore, blockInfoManager) = makeMemoryStore(12000)
    val bigList = List.fill(40)(new Array[Byte](1000))
    def bigIterator: Iterator[Any] = bigList.iterator.asInstanceOf[Iterator[Any]]

    // Unroll huge block with not enough space. This should fail.
    assert(blockInfoManager.lockNewBlockForWriting(
      "b1",
      new BlockInfo(StorageLevel.MEMORY_ONLY_SER, ClassTag.Any, tellMaster = false)))
    val res = memoryStore.putIteratorAsBytes("b1", bigIterator, ClassTag.Any, MemoryMode.ON_HEAP)
    blockInfoManager.unlock("b1")
    assert(res.isLeft)
    assert(memoryStore.currentUnrollMemoryForThisTask > 0)
    val bos = new ByteBufferOutputStream()
    res.swap.getOrElse(fail()).finishWritingToStream(bos)
    // The unroll memory was freed once the block was fully written.
    assert(memoryStore.currentUnrollMemoryForThisTask === 0)
    val deserializedValues = serializerManager.dataDeserializeStream[Any](
      "b1", new ByteBufferInputStream(bos.toByteBuffer))(ClassTag.Any).toSeq
    assertSameContents(
      bigList, deserializedValues, "PartiallySerializedBlock.finishWritingToStream()")
  }

  test("SPARK-62048: partial blocks release their streams before task completion") {
    val compressionConf = conf.clone.set(IO_COMPRESSION_CODEC, "lz4").set(RDD_COMPRESS, true)
    val manager = new SerializerManager(new KryoSerializer(compressionConf), compressionConf)
    val (memoryStore, _) = makeMemoryStore(12000, manager)
    val getStream = PrivateMethod[org.apache.spark.serializer.SerializationStream](
      Symbol("serializationStream"))
    val random = new Random(42)
    val values = Seq.fill(100) {
      val bytes = new Array[Byte](1000)
      random.nextBytes(bytes)
      bytes
    }
    val tc = TaskContext.empty()
    TaskContext.setTaskContext(tc)
    try {
      val blocks = (0 until 16).map { i =>
        val blockId = rdd(0, i)
        val partial = memoryStore.putIteratorAsBytes(
          blockId, values.iterator, ClassTag.Any, MemoryMode.ON_HEAP).swap.getOrElse(fail())
        val out = new ByteBufferOutputStream()
        partial.finishWritingToStream(out)
        val actual = manager.dataDeserializeStream[Any](
          blockId, new ByteBufferInputStream(out.toByteBuffer))(ClassTag.Any).toSeq
        assertSameContents(values, actual, "partial block disk fallback")
        partial
      }
      blocks.foreach { block =>
        assert(block.invokePrivate(getStream()) == null)
      }
      tc.asInstanceOf[TaskContextImpl].markTaskCompleted(None)
    } finally {
      TaskContext.unset()
    }
  }

  test("multiple unrolls by the same thread") {
    val (memoryStore, _) = makeMemoryStore(12000)
    val smallList = List.fill(40)(new Array[Byte](100))
    def smallIterator: Iterator[Any] = smallList.iterator.asInstanceOf[Iterator[Any]]
    assert(memoryStore.currentUnrollMemoryForThisTask === 0)

    def putIteratorAsValues(
        blockId: BlockId,
        iter: Iterator[Any]): Either[PartiallyUnrolledIterator[Any], Long] = {
       memoryStore.putIteratorAsValues(blockId, iter, MemoryMode.ON_HEAP, ClassTag.Any)
    }

    // All unroll memory used is released because putIterator did not return an iterator
    assert(putIteratorAsValues("b1", smallIterator).isRight)
    assert(memoryStore.currentUnrollMemoryForThisTask === 0)
    assert(putIteratorAsValues("b2", smallIterator).isRight)
    assert(memoryStore.currentUnrollMemoryForThisTask === 0)

    // Unroll memory is not released because putIterator returned an iterator
    // that still depends on the underlying vector used in the process
    assert(putIteratorAsValues("b3", smallIterator).isLeft)
    val unrollMemoryAfterB3 = memoryStore.currentUnrollMemoryForThisTask
    assert(unrollMemoryAfterB3 > 0)

    // The unroll memory owned by this thread builds on top of its value after the previous unrolls
    assert(putIteratorAsValues("b4", smallIterator).isLeft)
    val unrollMemoryAfterB4 = memoryStore.currentUnrollMemoryForThisTask
    assert(unrollMemoryAfterB4 > unrollMemoryAfterB3)

    // ... but only to a certain extent (until we run out of free space to grant new unroll memory)
    assert(putIteratorAsValues("b5", smallIterator).isLeft)
    val unrollMemoryAfterB5 = memoryStore.currentUnrollMemoryForThisTask
    assert(putIteratorAsValues("b6", smallIterator).isLeft)
    val unrollMemoryAfterB6 = memoryStore.currentUnrollMemoryForThisTask
    assert(putIteratorAsValues("b7", smallIterator).isLeft)
    val unrollMemoryAfterB7 = memoryStore.currentUnrollMemoryForThisTask
    assert(unrollMemoryAfterB5 === unrollMemoryAfterB4)
    assert(unrollMemoryAfterB6 === unrollMemoryAfterB4)
    assert(unrollMemoryAfterB7 === unrollMemoryAfterB4)
  }

  test("lazily create a big ByteBuffer to avoid OOM if it cannot be put into MemoryStore") {
    val (memoryStore, blockInfoManager) = makeMemoryStore(12000)
    val blockId = BlockId("rdd_3_10")
    blockInfoManager.lockNewBlockForWriting(
      blockId, new BlockInfo(StorageLevel.MEMORY_ONLY, ClassTag.Any, tellMaster = false))
    memoryStore.putBytes(blockId, 13000, MemoryMode.ON_HEAP, () => {
      fail("A big ByteBuffer that cannot be put into MemoryStore should not be created")
    })
  }

  test("put a small ByteBuffer to MemoryStore") {
    val (memoryStore, _) = makeMemoryStore(12000)
    val blockId = BlockId("rdd_3_10")
    var bytes: ChunkedByteBuffer = null
    memoryStore.putBytes(blockId, 10000, MemoryMode.ON_HEAP, () => {
      bytes = new ChunkedByteBuffer(ByteBuffer.allocate(10000))
      bytes
    })
    assert(memoryStore.getSize(blockId) === 10000)
  }

  test("SPARK-22083: Release all locks in evictBlocksToFreeSpace") {
    // Setup a memory store with many blocks cached, and then one request which leads to multiple
    // blocks getting evicted.  We'll make the eviction throw an exception, and make sure that
    // all locks are released.
    val ct = implicitly[ClassTag[Array[Byte]]]
    val numInitialBlocks = 10
    val memStoreSize = 100
    val bytesPerSmallBlock = memStoreSize / numInitialBlocks
    def testFailureOnNthDrop(numValidBlocks: Int, readLockAfterDrop: Boolean): Unit = {
      val tc = TaskContext.empty()
      val memManager = new UnifiedMemoryManager(conf, memStoreSize, memStoreSize.toInt / 2, 1)
      val blockInfoManager = new BlockInfoManager
      blockInfoManager.registerTask(tc.taskAttemptId)
      var droppedSoFar = 0
      var memoryStore: MemoryStore = null
      val blockEvictionHandler = new BlockEvictionHandler {

        override private[storage] def dropFromMemory[T: ClassTag](
            blockId: BlockId,
            data: () => Either[Array[T], ChunkedByteBuffer]): StorageLevel = {
          if (droppedSoFar < numValidBlocks) {
            droppedSoFar += 1
            memoryStore.remove(blockId)
            if (readLockAfterDrop) {
              // for testing purposes, we act like another thread gets the read lock on the new
              // block
              StorageLevel.DISK_ONLY
            } else {
              StorageLevel.NONE
            }
          } else {
            throw new RuntimeException(s"Mock error dropping block $droppedSoFar")
          }
        }
      }
      memoryStore = new MemoryStore(conf, blockInfoManager, serializerManager, memManager,
          blockEvictionHandler) {
        override def afterDropAction(blockId: BlockId): Unit = {
          if (readLockAfterDrop) {
            // pretend that we get a read lock on the block (now on disk) in another thread
            TaskContext.setTaskContext(tc)
            blockInfoManager.lockForReading(blockId)
            TaskContext.unset()
          }
        }
      }

      memManager.setMemoryStore(memoryStore)

      // Put in some small blocks to fill up the memory store
      (1 to numInitialBlocks).foreach { id =>
        val blockId = BlockId(s"rdd_1_$id")
        val blockInfo = new BlockInfo(StorageLevel.MEMORY_ONLY, ct, tellMaster = false)
        val initialWriteLock = blockInfoManager.lockNewBlockForWriting(blockId, blockInfo)
        assert(initialWriteLock)
        val success = memoryStore.putBytes(blockId, bytesPerSmallBlock, MemoryMode.ON_HEAP, () => {
          new ChunkedByteBuffer(ByteBuffer.allocate(bytesPerSmallBlock))
        })
        assert(success)
        blockInfoManager.unlock(blockId, None)
      }
      assert(blockInfoManager.size === numInitialBlocks)


      // Add one big block, which will require evicting everything in the memorystore.  However our
      // mock BlockEvictionHandler will throw an exception -- make sure all locks are cleared.
      val largeBlockId = BlockId(s"rdd_2_1")
      val largeBlockInfo = new BlockInfo(StorageLevel.MEMORY_ONLY, ct, tellMaster = false)
      val initialWriteLock = blockInfoManager.lockNewBlockForWriting(largeBlockId, largeBlockInfo)
      assert(initialWriteLock)
      if (numValidBlocks < numInitialBlocks) {
        val exc = intercept[RuntimeException] {
          memoryStore.putBytes(largeBlockId, memStoreSize, MemoryMode.ON_HEAP, () => {
            new ChunkedByteBuffer(ByteBuffer.allocate(memStoreSize))
          })
        }
        assert(exc.getMessage().startsWith("Mock error dropping block"), exc)
        // BlockManager.doPut takes care of releasing the lock for the newly written block -- not
        // testing that here, so do it manually
        blockInfoManager.removeBlock(largeBlockId)
      } else {
        memoryStore.putBytes(largeBlockId, memStoreSize, MemoryMode.ON_HEAP, () => {
          new ChunkedByteBuffer(ByteBuffer.allocate(memStoreSize))
        })
        // BlockManager.doPut takes care of releasing the lock for the newly written block -- not
        // testing that here, so do it manually
        blockInfoManager.unlock(largeBlockId)
      }

      val largeBlockInMemory = if (numValidBlocks == numInitialBlocks) 1 else 0
      val expBlocks = numInitialBlocks +
        (if (readLockAfterDrop) 0 else -numValidBlocks) +
        largeBlockInMemory
      assert(blockInfoManager.size === expBlocks)

      val blocksStillInMemory = blockInfoManager.entries.filter { case (id, info) =>
        assert(info.writerTask === BlockInfo.NO_WRITER, id)
        // in this test, all the blocks in memory have no reader, but everything dropped to disk
        // had another thread read the block.  We shouldn't lose the other thread's reader lock.
        if (memoryStore.contains(id)) {
          assert(info.readerCount === 0, id)
          true
        } else {
          assert(info.readerCount === 1, id)
          false
        }
      }
      assert(blocksStillInMemory.size ===
        (numInitialBlocks - numValidBlocks + largeBlockInMemory))
    }

    Seq(0, 3, numInitialBlocks).foreach { failAfterDropping =>
      Seq(true, false).foreach { readLockAfterDropping =>
        testFailureOnNthDrop(failAfterDropping, readLockAfterDropping)
      }
    }
  }

  test("put user-defined objects to MemoryStore and remove") {
    val (memoryStore, _) = makeMemoryStore(12000)
    val allocator = DummyAllocator()
    val nativeObjList = List.fill(40)(NativeObject(allocator, 100))
    def nativeObjIterator: Iterator[Any] = nativeObjList.iterator.asInstanceOf[Iterator[Any]]
    def putIteratorAsValues[T](
        blockId: BlockId,
        iter: Iterator[T],
        classTag: ClassTag[T]): Either[PartiallyUnrolledIterator[T], Long] = {
      memoryStore.putIteratorAsValues(blockId, iter, MemoryMode.ON_HEAP, classTag)
    }

    // Unroll with plenty of space. This should succeed and cache both blocks.
    assert(putIteratorAsValues("b1", nativeObjIterator, ClassTag.Any).isRight)
    assert(putIteratorAsValues("b2", nativeObjIterator, ClassTag.Any).isRight)

    memoryStore.remove("b1")
    memoryStore.remove("b2")

    // Check if allocator was cleared.
    while (allocator.getAllocatedMemory > 0) {
      Thread.sleep(500)
    }
    assert(allocator.getAllocatedMemory == 0)
  }

  test("put user-defined objects to MemoryStore and clear") {
    val (memoryStore, _) = makeMemoryStore(12000)
    val allocator = DummyAllocator()
    val nativeObjList = List.fill(40)(NativeObject(allocator, 100))
    def nativeObjIterator: Iterator[Any] = nativeObjList.iterator.asInstanceOf[Iterator[Any]]
    def putIteratorAsValues[T](
        blockId: BlockId,
        iter: Iterator[T],
        classTag: ClassTag[T]): Either[PartiallyUnrolledIterator[T], Long] = {
      memoryStore.putIteratorAsValues(blockId, iter, MemoryMode.ON_HEAP, classTag)
    }

    // Unroll with plenty of space. This should succeed and cache both blocks.
    assert(putIteratorAsValues("b1", nativeObjIterator, ClassTag.Any).isRight)
    assert(putIteratorAsValues("b2", nativeObjIterator, ClassTag.Any).isRight)

    memoryStore.clear()
    // Check if allocator was cleared.
    while (allocator.getAllocatedMemory > 0) {
      Thread.sleep(500)
    }
    assert(allocator.getAllocatedMemory == 0)
  }

  /**
   * A SerializerManager that compresses RDD blocks with the parallel LZF failure guard around a
   * stand-in for PLZFOutputStream, whose first close() throws `failure`.
   */
  private class FailingParallelLzfManager(ser: Serializer, failure: Throwable)
    extends SerializerManager(ser, conf.clone
      .set(IO_COMPRESSION_CODEC, "lzf")
      .set(IO_COMPRESSION_LZF_PARALLEL, true)
      .set(RDD_COMPRESS, true)) {
    var codecCloseCalls = 0
    var sinkCloseCalls = 0

    override def wrapForCompression(blockId: BlockId, sink: OutputStream): OutputStream = {
      val trackedSink = new FilterOutputStream(sink) {
        override def close(): Unit = {
          sinkCloseCalls += 1
          out.close()
        }
      }
      // Stand in for PLZFOutputStream failing before it reaches its final sink flush.
      val codec = new FilterOutputStream(trackedSink) {
        private var closed = false
        override def close(): Unit = {
          codecCloseCalls += 1
          if (codecCloseCalls == 1) throw failure
          if (!closed) {
            closed = true
            out.close()
          }
        }
      }
      new FailureGuardedLZFOutputStream(codec, trackedSink)
    }

    def assertClosedAfterRetry(interrupted: Boolean): Unit = {
      assert(sinkCloseCalls === 1, s"interrupted=$interrupted")
      if (interrupted) {
        assert(codecCloseCalls === 1)
      } else {
        assert(codecCloseCalls >= 2)
      }
    }
  }

  private def closeFailure(interrupted: Boolean): Exception = {
    if (interrupted) {
      new RuntimeException(new InterruptedException("buffer pool interrupted"))
    } else {
      new IOException("writer failed")
    }
  }

  // Kryo ignores an IOException from closing its output stream, so cover it as well as Java.
  for (interrupted <- Seq(false, true); ser <- testSerializers) {
    test("SPARK-62048: MemoryStore retries parallel lzf close, " +
        s"interrupted=$interrupted, ${ser.getClass.getSimpleName}") {
      val failure = closeFailure(interrupted)
      val manager = new FailingParallelLzfManager(ser, failure)
      val (memoryStore, _) = makeMemoryStore(12000, manager)
      val blockId = rdd(0, 0)
      val thrown = intercept[Exception] {
        memoryStore.putIteratorAsBytes(
          blockId, Iterator[Any](1), ClassTag.Any, MemoryMode.ON_HEAP)
      }
      assert(thrown eq failure)
      assert(!memoryStore.contains(blockId))
      manager.assertClosedAfterRetry(interrupted)
    }
  }

  for (interrupted <- Seq(false, true); ser <- testSerializers;
      action <- Seq("discard", "finishWritingToStream")) {
    test(s"SPARK-62048: a partial block with parallel lzf retries a failed close in $action, " +
        s"interrupted=$interrupted, ${ser.getClass.getSimpleName}") {
      val failure = closeFailure(interrupted)
      val manager = new FailingParallelLzfManager(ser, failure)
      val (memoryStore, _) = makeMemoryStore(12000, manager)
      val random = new Random(42)
      // The values do not fit in the store, so the put returns a partially serialized block.
      val values = Iterator.fill[Any](100) {
        val bytes = new Array[Byte](1000)
        random.nextBytes(bytes)
        bytes
      }
      val tc = TaskContext.empty()
      TaskContext.setTaskContext(tc)
      try {
        val partial = memoryStore.putIteratorAsBytes(
          rdd(0, 0), values, ClassTag.Any, MemoryMode.ON_HEAP).swap.getOrElse(fail())
        // Nothing has closed the stream yet, so the failure comes from the partial block.
        assert(manager.codecCloseCalls === 0)
        val thrown = intercept[Exception] {
          if (action == "discard") {
            partial.discard()
          } else {
            partial.finishWritingToStream(new ByteBufferOutputStream())
          }
        }
        assert(thrown eq failure)
        manager.assertClosedAfterRetry(interrupted)
        if (action == "discard") {
          assert(memoryStore.currentUnrollMemoryForThisTask === 0)
        }
      } finally {
        tc.asInstanceOf[TaskContextImpl].markTaskCompleted(None)
        TaskContext.unset()
      }
    }
  }

  for (failAt <- Seq("flush", "close"); ser <- testSerializers) {
    test(s"SPARK-62048: MemoryStore retries parallel lzf after final sink $failAt failure, " +
        ser.getClass.getSimpleName) {
      val failure = new IOException(s"sink $failAt failed")
      var sinkCloseCalls = 0
      val compressionConf = conf.clone
        .set(IO_COMPRESSION_CODEC, "lzf")
        .set(IO_COMPRESSION_LZF_PARALLEL, true)
        .set(RDD_COMPRESS, true)
      val manager = new SerializerManager(ser, compressionConf) {
        override def wrapForChecksum(checksum: Option[Checksum], sink: OutputStream)
            : OutputStream = {
          // Inject a sink failure inside the real PLZFOutputStream's final flush or close.
          new FilterOutputStream(sink) {
            override def flush(): Unit = {
              if (failAt == "flush") throw failure
              out.flush()
            }
            override def close(): Unit = {
              sinkCloseCalls += 1
              if (failAt == "close") throw failure
              out.close()
            }
          }
        }
      }
      val (memoryStore, _) = makeMemoryStore(12000, manager)
      val thrown = intercept[IOException] {
        memoryStore.putIteratorAsBytes(
          rdd(0, 0), Iterator[Any](1), ClassTag.Any, MemoryMode.ON_HEAP)
      }
      assert(thrown eq failure)
      assert(thrown.getSuppressed.isEmpty)
      assert(sinkCloseCalls === 1, failAt)
    }
  }

  test("SPARK-62048: putIteratorAsBytes closes the compression stream when the input iterator " +
      "throws") {
    for (memoryMode <- Seq(MemoryMode.ON_HEAP, MemoryMode.OFF_HEAP); ser <- testSerializers) {
      val hint = s"($memoryMode, ${ser.getClass.getSimpleName})"
      val (memoryStore, _) = makeMemoryStore(12000, closeTrackingSerializerManager(ser = ser))
      val error = new IllegalStateException("iterator failed")
      val blockId = rdd(0, 0)
      val e = intercept[IllegalStateException] {
        memoryStore.putIteratorAsBytes(
          blockId, failingIterator(5, error), ClassTag.Any, memoryMode)
      }
      assert(e eq error, s"original error should propagate unchanged $hint")
      assert(e.getSuppressed.isEmpty, hint)
      assert(CloseTrackingCompressionCodec.opened.get === 1, hint)
      assert(CloseTrackingCompressionCodec.closed.get === 1,
        s"compression stream should be closed on failure $hint")
      assert(!memoryStore.contains(blockId), hint)
    }
  }

  test("SPARK-62048: putIteratorAsBytes closes the compression stream when serializing a value " +
      "fails") {
    Seq(
      new JavaSerializer(new SparkConf(false)) -> classOf[NotSerializableException],
      new KryoSerializer(new SparkConf(false)) -> classOf[KryoException]
    ).foreach { case (ser, expectedError) =>
      val (memoryStore, _) = makeMemoryStore(12000, closeTrackingSerializerManager(ser = ser))
      val values = Iterator[Any](new Array[Byte](10), new UnserializableValue)
      val blockId = rdd(0, 0)
      val e = intercept[Exception] {
        memoryStore.putIteratorAsBytes(blockId, values, ClassTag.Any, MemoryMode.ON_HEAP)
      }
      assert(e.getClass === expectedError)
      assert(CloseTrackingCompressionCodec.opened.get === 1)
      assert(CloseTrackingCompressionCodec.closed.get === 1)
      assert(!memoryStore.contains(blockId))
    }
  }

  test("SPARK-62048: putIteratorAsBytes closes the compression stream when creating the " +
      "serialization stream fails") {
    // Kryo instances are created when the stream is, so a missing registrator fails at that point.
    val ser = new KryoSerializer(
      new SparkConf(false).set(Kryo.KRYO_USER_REGISTRATORS, Seq("this.class.does.not.exist")))
    val (memoryStore, _) = makeMemoryStore(12000, closeTrackingSerializerManager(ser = ser))
    val e = intercept[SparkException] {
      memoryStore.putIteratorAsBytes(
        rdd(0, 0), Iterator.fill[Any](10)(new Array[Byte](10)), ClassTag.Any, MemoryMode.ON_HEAP)
    }
    assert(e.getMessage.contains("Failed to register classes with Kryo"))
    assert(CloseTrackingCompressionCodec.opened.get === 1)
    assert(CloseTrackingCompressionCodec.closed.get === 1)
    assert(!memoryStore.contains(rdd(0, 0)))
  }

  test("SPARK-62048: putIteratorAsBytes keeps the original error when closing the stream fails") {
    val (memoryStore, _) =
      makeMemoryStore(12000, closeTrackingSerializerManager(failOnClose = true))
    val error = new IllegalStateException("iterator failed")
    val e = intercept[IllegalStateException] {
      memoryStore.putIteratorAsBytes(
        rdd(0, 0), failingIterator(5, error), ClassTag.Any, MemoryMode.ON_HEAP)
    }
    assert(e eq error)
    assert(e.getSuppressed.map(_.getMessage).toSeq ===
      Seq(CloseTrackingCompressionCodec.closeFailureMessage))
    assert(CloseTrackingCompressionCodec.closed.get === 1)
  }

  test("SPARK-62048: putIteratorAsBytes closes the compression stream when the task is killed " +
      "while unrolling") {
    // The store is large enough that unrolling does not stop before the kill.
    val (memoryStore, _) = makeMemoryStore(1 << 20, closeTrackingSerializerManager())
    val tc = TaskContext.empty()
    TaskContext.setTaskContext(tc)
    try {
      // Task.kill() marks the context as interrupted before it interrupts the task thread. The
      // kill happens inside the iterator, after enough random data has been written that the
      // compression stream has emitted output into the buffer, so the discarded block is not empty.
      val random = new Random(42)
      var produced = 0
      val values = Iterator.fill[Any](400) {
        produced += 1
        if (produced == 300) {
          tc.markInterrupted("test kill")
          Thread.currentThread().interrupt()
        }
        val bytes = new Array[Byte](1000)
        random.nextBytes(bytes)
        bytes
      }
      val e = intercept[TaskKilledException] {
        memoryStore.putIteratorAsBytes(rdd(0, 0), values, ClassTag.Any, MemoryMode.ON_HEAP)
      }
      // Unrolling stopped at the interrupt check after the 300th value.
      assert(produced === 300)
      assert(e.reason === "test kill")
      assert(e.getSuppressed.isEmpty)
      assert(CloseTrackingCompressionCodec.opened.get === 1)
      assert(CloseTrackingCompressionCodec.closed.get === 1)
      assert(!memoryStore.contains(rdd(0, 0)))
      // Checked while the task context is set, since unroll memory is tracked per task.
      assert(memoryStore.currentUnrollMemoryForThisTask === 0)
    } finally {
      Thread.interrupted()
      TaskContext.unset()
    }
  }

  test("SPARK-62048: a killed put closes compression when discarding the serializer fails") {
    val ser = new KryoSerializer(new SparkConf(false))
    val (memoryStore, _) = makeMemoryStore(12000, closeTrackingSerializerManager(ser = ser))
    val tc = TaskContext.empty()
    TaskContext.setTaskContext(tc)
    try {
      // Kryo buffers this value, so the injected write failure occurs during discard's close.
      val values = Iterator.fill[Any](10) {
        tc.markInterrupted("test kill")
        Thread.currentThread().interrupt()
        CloseTrackingCompressionCodec.failWrites = true
        new Array[Byte](10)
      }
      val e = intercept[TaskKilledException] {
        memoryStore.putIteratorAsBytes(rdd(0, 0), values, ClassTag.Any, MemoryMode.ON_HEAP)
      }
      assert(e.reason === "test kill")
      assert(e.getSuppressed.length === 1)
      assert(e.getSuppressed.head.getMessage.contains(
        CloseTrackingCompressionCodec.writeFailureMessage))
      assert(CloseTrackingCompressionCodec.opened.get === 1)
      assert(CloseTrackingCompressionCodec.closed.get === 1)
      assert(memoryStore.currentUnrollMemoryForThisTask === 0)
    } finally {
      CloseTrackingCompressionCodec.failWrites = false
      Thread.interrupted()
      TaskContext.unset()
    }
  }

  test("SPARK-62048: putIteratorAsBytes closes the compression stream when closing the " +
      "serializer fails") {
    // Kryo buffers its output until close, so a write failure surfaces when the serializer is
    // closed. Java serialization writes each object out as it goes, so the failure would surface
    // in writeObject instead, which is not what this test covers.
    val ser = new KryoSerializer(new SparkConf(false))
    val (memoryStore, _) = makeMemoryStore(12000, closeTrackingSerializerManager(ser = ser))
    val error = new IllegalStateException("iterator failed")
    // The values are small, so Kryo still buffers them. The iterator then makes writes to the
    // compression stream fail, so closing the serializer fails while it flushes.
    val values = (1 to 3).iterator.map { i =>
      if (i == 3) {
        CloseTrackingCompressionCodec.failWrites = true
        throw error
      }
      new Array[Byte](10)
    }
    val blockId = rdd(0, 0)
    val e = intercept[IllegalStateException] {
      memoryStore.putIteratorAsBytes(blockId, values, ClassTag.Any, MemoryMode.ON_HEAP)
    }
    assert(e eq error)
    assert(e.getSuppressed.length === 1)
    assert(e.getSuppressed.head.getMessage.contains(
      CloseTrackingCompressionCodec.writeFailureMessage))
    assert(CloseTrackingCompressionCodec.opened.get === 1)
    assert(CloseTrackingCompressionCodec.closed.get === 1,
      "compression stream should be closed once when the serializer fails to close")
    assert(!memoryStore.contains(blockId))
  }

  test("SPARK-62048: failed partial block handoff releases its resources") {
    val (memoryStore, _) = makeMemoryStore(12000, closeTrackingSerializerManager())
    // Inject a listener-registration failure without mocking the memory store or codec.
    val tc = Mockito.spy(TaskContext.empty())
    val error = new IllegalStateException("listener registration failed")
    Mockito.doThrow(error).when(tc).addTaskCompletionListener(
      ArgumentMatchers.any(classOf[TaskCompletionListener]))
    TaskContext.setTaskContext(tc)
    try {
      val random = new Random(42)
      val values = Iterator.fill[Any](400) {
        val bytes = new Array[Byte](1000)
        random.nextBytes(bytes)
        bytes
      }
      val thrown = intercept[IllegalStateException] {
        memoryStore.putIteratorAsBytes(rdd(0, 0), values, ClassTag.Any, MemoryMode.ON_HEAP)
      }
      assert(thrown eq error)
      assert(memoryStore.currentUnrollMemoryForThisTask === 0)
      assert(CloseTrackingCompressionCodec.opened.get === 1)
      assert(CloseTrackingCompressionCodec.closed.get === 1)
    } finally {
      memoryStore.releaseUnrollMemoryForThisTask(MemoryMode.ON_HEAP)
      TaskContext.unset()
    }
  }

  test("SPARK-62048: a failed first serializer close still closes compression") {
    val ser = new KryoSerializer(new SparkConf(false))
    val (memoryStore, _) = makeMemoryStore(12000, closeTrackingSerializerManager(ser = ser))
    val values = (1 to 3).iterator.map { i =>
      if (i == 3) CloseTrackingCompressionCodec.failWrites = true
      new Array[Byte](10)
    }
    try {
      val error = intercept[KryoException] {
        memoryStore.putIteratorAsBytes(rdd(0, 0), values, ClassTag.Any, MemoryMode.ON_HEAP)
      }
      assert(error.getMessage.contains(CloseTrackingCompressionCodec.writeFailureMessage))
      assert(CloseTrackingCompressionCodec.opened.get === 1)
      assert(CloseTrackingCompressionCodec.closed.get === 1)
    } finally {
      CloseTrackingCompressionCodec.failWrites = false
    }
  }

  test("SPARK-62048: putIteratorAsBytes closes the compression stream when the input iterator " +
      "throws after the buffer has chunks") {
    // Random data does not compress, so the compressed output fills chunks before the throw. Only
    // on-heap memory is tested: the suite's off-heap pool is too small for unrolling to reach
    // the throw, so the block is returned as partially serialized instead.
    val memoryMode = MemoryMode.ON_HEAP
    for (ser <- testSerializers) {
      val hint = s"($memoryMode, ${ser.getClass.getSimpleName})"
      val (memoryStore, _) = makeMemoryStore(1 << 20, closeTrackingSerializerManager(ser = ser))
      val random = new Random(42)
      val error = new IllegalStateException("iterator failed")
      val values = (1 to 400).iterator.map { i =>
        if (i == 300) throw error
        val bytes = new Array[Byte](1000)
        random.nextBytes(bytes)
        bytes
      }
      val blockId = rdd(0, 0)
      val e = intercept[IllegalStateException] {
        memoryStore.putIteratorAsBytes(blockId, values, ClassTag.Any, memoryMode)
      }
      assert(e eq error, hint)
      assert(e.getSuppressed.isEmpty, hint)
      assert(CloseTrackingCompressionCodec.opened.get === 1, hint)
      assert(CloseTrackingCompressionCodec.closed.get === 1,
        s"compression stream should be closed on failure $hint")
      assert(!memoryStore.contains(blockId), hint)
    }
  }

  test("SPARK-62048: putIteratorAsBytes hands the compression stream off on success and on " +
      "partial unroll") {
    val (memoryStore, _) = makeMemoryStore(8400, closeTrackingSerializerManager())

    // Success: the stream is closed once the block has been fully unrolled and stored.
    val smallValues = Iterator.fill[Any](10)(new Array[Byte](10))
    assert(memoryStore.putIteratorAsBytes(
      rdd(0, 0), smallValues, ClassTag.Any, MemoryMode.ON_HEAP).isRight)
    assert(memoryStore.contains(rdd(0, 0)))
    assert(CloseTrackingCompressionCodec.opened.get === 1)
    assert(CloseTrackingCompressionCodec.closed.get === 1)

    // Partial unroll: the still-open stream is owned by the PartiallySerializedBlock and is
    // closed only when that block is discarded. zstd buffers its input before writing compressed
    // blocks, so write enough incompressible data for the block to outgrow the memory store.
    val random = new Random(42)
    val bigValues = Iterator.fill[Any](400) {
      val bytes = new Array[Byte](1000)
      random.nextBytes(bytes)
      bytes
    }
    val partial = memoryStore.putIteratorAsBytes(
      rdd(0, 1), bigValues, ClassTag.Any, MemoryMode.ON_HEAP).swap.getOrElse(fail())
    assert(CloseTrackingCompressionCodec.opened.get === 2)
    assert(CloseTrackingCompressionCodec.closed.get === 1)
    assert(memoryStore.currentUnrollMemoryForThisTask > 0)
    partial.discard()
    assert(CloseTrackingCompressionCodec.closed.get === 2)
    assert(memoryStore.currentUnrollMemoryForThisTask === 0)
  }
}

/**
 * A zstd codec that counts the compressed output streams it opens and closes, so tests can check
 * that callers close them. It is instantiated by class name, so it must be top-level.
 */
private class CloseTrackingCompressionCodec(conf: SparkConf) extends ZStdCompressionCodec(conf) {
  import CloseTrackingCompressionCodec._

  override def compressedOutputStream(s: OutputStream): OutputStream = {
    val zstdStream = super.compressedOutputStream(s)
    opened.incrementAndGet()
    new FilterOutputStream(zstdStream) {
      override def write(b: Int): Unit = {
        if (failWrites) throw new IOException(writeFailureMessage)
        out.write(b)
      }

      override def write(b: Array[Byte], off: Int, len: Int): Unit = {
        if (failWrites) throw new IOException(writeFailureMessage)
        out.write(b, off, len)
      }

      override def close(): Unit = {
        closed.incrementAndGet()
        super.close()
        if (failOnClose) throw new IOException(closeFailureMessage)
      }
    }
  }
}

/** A value that both Java serialization and Kryo fail to write. */
private class UnserializableValue extends KryoSerializable {
  override def write(kryo: com.esotericsoftware.kryo.Kryo, output: KryoOutput): Unit =
    throw new KryoException("write failed")

  override def read(kryo: com.esotericsoftware.kryo.Kryo, input: KryoInput): Unit = {}
}

private object CloseTrackingCompressionCodec {
  val closeFailureMessage = "close failed"
  val writeFailureMessage = "write failed"
  val opened = new AtomicInteger(0)
  val closed = new AtomicInteger(0)
  @volatile var failOnClose = false
  @volatile var failWrites = false

  def reset(failOnClose: Boolean): Unit = {
    opened.set(0)
    closed.set(0)
    this.failOnClose = failOnClose
    this.failWrites = false
  }
}

private case class DummyAllocator() {
  private var allocated: Int = 0
  def alloc(size: Int): Unit = synchronized {
    allocated += size
  }
  def release(size: Int): Unit = synchronized {
    allocated -= size
  }
  def getAllocatedMemory: Int = synchronized {
    allocated
  }
}

private case class NativeObject(alloc: DummyAllocator, size: Int) extends KnownSizeEstimation
  with AutoCloseable {
  alloc.alloc(size)
  var allocated_size: Int = size
  override def estimatedSize: Long = allocated_size
  override def close(): Unit = synchronized {
    alloc.release(allocated_size)
    allocated_size = 0
  }
}
