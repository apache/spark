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

import java.io.OutputStream
import java.nio.ByteBuffer
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicReference

import scala.reflect.ClassTag

import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito
import org.mockito.Mockito.atLeastOnce
import org.mockito.invocation.InvocationOnMock
import org.scalatest.PrivateMethodTester
import org.scalatest.concurrent.Eventually.{eventually, timeout}
import org.scalatest.time.SpanSugar._

import org.apache.spark.{SparkConf, SparkException, SparkFunSuite, TaskContext, TaskContextImpl}
import org.apache.spark.memory.MemoryMode
import org.apache.spark.serializer.{JavaSerializer, SerializationStream, SerializerManager}
import org.apache.spark.storage.memory.{MemoryStore, PartiallySerializedBlock, RedirectableOutputStream}
import org.apache.spark.util.{ByteBufferInputStream, ByteBufferOutputStream}
import org.apache.spark.util.io.{ChunkedByteBuffer, ChunkedByteBufferOutputStream}

class PartiallySerializedBlockSuite
    extends SparkFunSuite
    with PrivateMethodTester {

  private val blockId = new TestBlockId("test")
  private val conf = new SparkConf()
  // The buffer stream of the latest partiallyUnroll() call, to verify how discard() frees it.
  private var lastBbos: ChunkedByteBufferOutputStream = _
  private val memoryStore = Mockito.mock(classOf[MemoryStore], Mockito.RETURNS_SMART_NULLS)
  private val serializerManager = new SerializerManager(new JavaSerializer(conf), conf)

  private val getSerializationStream =
    PrivateMethod[SerializationStream](Symbol("serializationStream"))
  private val getRedirectableOutputStream =
    PrivateMethod[RedirectableOutputStream](Symbol("redirectableOutputStream"))

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    Mockito.reset(memoryStore)
  }

  private def partiallyUnroll[T: ClassTag](
      iter: Iterator[T],
      numItemsToBuffer: Int): PartiallySerializedBlock[T] = {

    val bbos: ChunkedByteBufferOutputStream = {
      val spy = Mockito.spy[ChunkedByteBufferOutputStream](
        new ChunkedByteBufferOutputStream(128, ByteBuffer.allocate))
      Mockito.doAnswer { (invocationOnMock: InvocationOnMock) =>
        Mockito.spy[ChunkedByteBuffer](
          invocationOnMock.callRealMethod().asInstanceOf[ChunkedByteBuffer])
      }.when(spy).toChunkedByteBuffer
      spy
    }
    lastBbos = bbos

    val serializer = serializerManager
      .getSerializer(implicitly[ClassTag[T]], autoPick = true).newInstance()
    val redirectableOutputStream = Mockito.spy[RedirectableOutputStream](
      new RedirectableOutputStream)
    redirectableOutputStream.setOutputStream(bbos)
    val serializationStream = Mockito.spy[SerializationStream](
      serializer.serializeStream(redirectableOutputStream))

    (1 to numItemsToBuffer).foreach { _ =>
      assert(iter.hasNext)
      serializationStream.writeObject[T](iter.next())
    }

    val unrollMemory = bbos.size
    new PartiallySerializedBlock[T](
      memoryStore,
      serializerManager,
      blockId,
      serializationStream = serializationStream,
      redirectableOutputStream,
      unrollMemory = unrollMemory,
      memoryMode = MemoryMode.ON_HEAP,
      bbos,
      rest = iter,
      classTag = implicitly[ClassTag[T]])
  }

  // Runs the redirect check once for each write overload that a codec thread can call. Each run
  // has its own paused sink and latches.
  private def testRedirectWaitsForInFlightWrite(
      writeName: String)(write: RedirectableOutputStream => Unit): Unit = {
    test(s"SPARK-62048: redirect waits for an in-flight $writeName") {
      redirectWaitsForInFlightWrite(write)
    }
  }

  testRedirectWaitsForInFlightWrite("write(int)")(_.write(1))
  testRedirectWaitsForInFlightWrite("write(byte[])")(_.write(Array[Byte](1)))
  testRedirectWaitsForInFlightWrite("write(byte[], int, int)")(_.write(Array[Byte](1), 0, 1))

  private def redirectWaitsForInFlightWrite(
      write: RedirectableOutputStream => Unit): Unit = {
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val detached = new CountDownLatch(1)
    val error = new AtomicReference[Throwable]()
    val stream = new RedirectableOutputStream
    // Pauses every overload, so that the check fails if the redirect does not wait for any of them.
    stream.setOutputStream(new OutputStream {
      private def pause(): Unit = {
        entered.countDown()
        assert(release.await(30, TimeUnit.SECONDS))
      }
      override def write(b: Int): Unit = pause()
      override def write(b: Array[Byte], off: Int, len: Int): Unit = pause()
    })
    val writer = new Thread(() => {
      try write(stream) catch { case t: Throwable => error.set(t) }
    })
    val redirect = new Thread(() => {
      try {
        stream.setOutputStream(OutputStream.nullOutputStream())
        detached.countDown()
      } catch { case t: Throwable => error.set(t) }
    })
    writer.setDaemon(true)
    redirect.setDaemon(true)
    writer.start()
    try {
      assert(entered.await(10, TimeUnit.SECONDS))
      redirect.start()
      eventually(timeout(10.seconds)) {
        assert(redirect.getState === Thread.State.BLOCKED)
      }
      assert(detached.getCount === 1)
    } finally {
      release.countDown()
      writer.join(10000)
      redirect.join(10000)
    }
    assert(!writer.isAlive && !redirect.isAlive)
    assert(error.get() == null)
    assert(detached.getCount === 0)
  }

  test("valuesIterator() and finishWritingToStream() cannot be called after discard() is called") {
    val partiallySerializedBlock = partiallyUnroll((1 to 10).iterator, 2)
    partiallySerializedBlock.discard()
    intercept[SparkException] {
      partiallySerializedBlock.finishWritingToStream(null)
    }
    intercept[SparkException] {
      partiallySerializedBlock.valuesIterator
    }
  }

  test("discard() can be called more than once") {
    val partiallySerializedBlock = partiallyUnroll((1 to 10).iterator, 2)
    partiallySerializedBlock.discard()
    partiallySerializedBlock.discard()
  }

  test("SPARK-62048: discard() disposes the unrolled buffer when it was already created") {
    val partiallySerializedBlock = partiallyUnroll((1 to 10).iterator, 2)
    // Evaluate the lazy unrolled buffer, which hands the chunks to a ChunkedByteBuffer.
    val unrolled = partiallySerializedBlock.getUnrolledChunkedByteBuffer
    partiallySerializedBlock.discard()
    // The buffer that owns the chunks is disposed, not the output stream they came from.
    Mockito.verify(unrolled).dispose()
    Mockito.verify(lastBbos, Mockito.never()).dispose()
    Mockito.verify(lastBbos, Mockito.times(1)).toChunkedByteBuffer
    Mockito.verify(memoryStore).releaseUnrollMemoryForThisTask(
      MemoryMode.ON_HEAP, partiallySerializedBlock.unrollMemory)
  }

  test("cannot call valuesIterator() more than once") {
    val partiallySerializedBlock = partiallyUnroll((1 to 10).iterator, 2)
    partiallySerializedBlock.valuesIterator
    intercept[SparkException] {
      partiallySerializedBlock.valuesIterator
    }
  }

  test("cannot call finishWritingToStream() more than once") {
    val partiallySerializedBlock = partiallyUnroll((1 to 10).iterator, 2)
    partiallySerializedBlock.finishWritingToStream(new ByteBufferOutputStream())
    intercept[SparkException] {
      partiallySerializedBlock.finishWritingToStream(new ByteBufferOutputStream())
    }
  }

  test("cannot call finishWritingToStream() after valuesIterator()") {
    val partiallySerializedBlock = partiallyUnroll((1 to 10).iterator, 2)
    partiallySerializedBlock.valuesIterator
    intercept[SparkException] {
      partiallySerializedBlock.finishWritingToStream(new ByteBufferOutputStream())
    }
  }

  test("cannot call valuesIterator() after finishWritingToStream()") {
    val partiallySerializedBlock = partiallyUnroll((1 to 10).iterator, 2)
    partiallySerializedBlock.finishWritingToStream(new ByteBufferOutputStream())
    intercept[SparkException] {
      partiallySerializedBlock.valuesIterator
    }
  }

  test("buffers are deallocated in a TaskCompletionListener") {
    try {
      TaskContext.setTaskContext(TaskContext.empty())
      val partiallySerializedBlock = partiallyUnroll((1 to 10).iterator, 2)
      val redirectableOutputStream =
        partiallySerializedBlock.invokePrivate(getRedirectableOutputStream())
      Mockito.clearInvocations(redirectableOutputStream)
      TaskContext.get().asInstanceOf[TaskContextImpl].markTaskCompleted(None)
      // A block that was never consumed frees its chunks without building the trimmed buffer,
      // which allocates. The sink is detached first, so a codec thread cannot write to them.
      val inOrder = Mockito.inOrder(redirectableOutputStream, lastBbos)
      inOrder.verify(redirectableOutputStream).setOutputStream(any(classOf[OutputStream]))
      inOrder.verify(lastBbos).dispose()
      Mockito.verify(lastBbos, Mockito.never()).toChunkedByteBuffer
      Mockito.verifyNoMoreInteractions(memoryStore)
    } finally {
      TaskContext.unset()
    }
  }

  test("SPARK-62048: the TaskCompletionListener disposes the unrolled buffer of a block that " +
    "was not drained") {
    try {
      TaskContext.setTaskContext(TaskContext.empty())
      val partiallySerializedBlock = partiallyUnroll((1 to 10).iterator, 2)
      // valuesIterator() creates the unrolled buffer, but the iterator is never read.
      partiallySerializedBlock.valuesIterator
      val unrolled = partiallySerializedBlock.getUnrolledChunkedByteBuffer
      val redirectableOutputStream =
        partiallySerializedBlock.invokePrivate(getRedirectableOutputStream())
      Mockito.clearInvocations(redirectableOutputStream)
      TaskContext.get().asInstanceOf[TaskContextImpl].markTaskCompleted(None)
      // The listener must detach the sink and then free the buffer that was created, not the
      // output stream's chunks.
      val inOrder = Mockito.inOrder(redirectableOutputStream, unrolled)
      inOrder.verify(redirectableOutputStream).setOutputStream(any(classOf[OutputStream]))
      inOrder.verify(unrolled).dispose()
      Mockito.verify(lastBbos, Mockito.never()).dispose()
    } finally {
      TaskContext.unset()
    }
  }

  test("SPARK-62048: the TaskCompletionListener frees the chunks after " +
    "toChunkedByteBuffer() failed") {
    try {
      TaskContext.setTaskContext(TaskContext.empty())
      val partiallySerializedBlock = partiallyUnroll((1 to 10).iterator, 2)
      // Stub the conversion to fail, like an allocation failure while copying the last chunk. The
      // real dispose() under test still runs on the spy.
      Mockito.doThrow(new OutOfMemoryError("direct memory")).when(lastBbos).toChunkedByteBuffer
      intercept[OutOfMemoryError] {
        partiallySerializedBlock.getUnrolledChunkedByteBuffer
      }
      val redirectableOutputStream =
        partiallySerializedBlock.invokePrivate(getRedirectableOutputStream())
      Mockito.clearInvocations(redirectableOutputStream)
      // The listener must not evaluate the buffer again, which would throw again.
      TaskContext.get().asInstanceOf[TaskContextImpl].markTaskCompleted(None)
      val inOrder = Mockito.inOrder(redirectableOutputStream, lastBbos)
      inOrder.verify(redirectableOutputStream).setOutputStream(any(classOf[OutputStream]))
      inOrder.verify(lastBbos).dispose()
      Mockito.verify(lastBbos, Mockito.times(1)).toChunkedByteBuffer
    } finally {
      TaskContext.unset()
    }
  }

  private def testUnroll[T: ClassTag](
      testCaseName: String,
      items: Seq[T],
      numItemsToBuffer: Int): Unit = {

    test(s"$testCaseName with discard() and numBuffered = $numItemsToBuffer") {
      val partiallySerializedBlock = partiallyUnroll(items.iterator, numItemsToBuffer)
      val serializationStream = partiallySerializedBlock.invokePrivate(getSerializationStream())
      partiallySerializedBlock.discard()

      Mockito.verify(memoryStore).releaseUnrollMemoryForThisTask(
        MemoryMode.ON_HEAP, partiallySerializedBlock.unrollMemory)
      Mockito.verify(serializationStream).close()
      assert(partiallySerializedBlock.invokePrivate(getSerializationStream()) == null)
      Mockito.verify(partiallySerializedBlock.invokePrivate(getRedirectableOutputStream())).close()
      Mockito.verifyNoMoreInteractions(memoryStore)
      // discard() frees the chunks without building the trimmed ChunkedByteBuffer, which allocates.
      Mockito.verify(lastBbos).dispose()
      Mockito.verify(lastBbos, Mockito.never()).toChunkedByteBuffer
    }

    test(s"$testCaseName with finishWritingToStream() and numBuffered = $numItemsToBuffer") {
      val partiallySerializedBlock = partiallyUnroll(items.iterator, numItemsToBuffer)
      val serializationStream = partiallySerializedBlock.invokePrivate(getSerializationStream())
      val bbos = Mockito.spy[ByteBufferOutputStream](new ByteBufferOutputStream())
      partiallySerializedBlock.finishWritingToStream(bbos)

      Mockito.verify(memoryStore).releaseUnrollMemoryForThisTask(
        MemoryMode.ON_HEAP, partiallySerializedBlock.unrollMemory)
      Mockito.verify(serializationStream).close()
      assert(partiallySerializedBlock.invokePrivate(getSerializationStream()) == null)
      Mockito.verify(partiallySerializedBlock.invokePrivate(getRedirectableOutputStream())).close()
      Mockito.verify(bbos).close()
      Mockito.verifyNoMoreInteractions(memoryStore)
      Mockito.verify(partiallySerializedBlock.getUnrolledChunkedByteBuffer, atLeastOnce).dispose()

      val serializer = serializerManager
        .getSerializer(implicitly[ClassTag[T]], autoPick = true).newInstance()
      val deserialized =
        serializer.deserializeStream(new ByteBufferInputStream(bbos.toByteBuffer)).asIterator.toSeq
      assert(deserialized === items)
    }

    test(s"$testCaseName with valuesIterator() and numBuffered = $numItemsToBuffer") {
      val partiallySerializedBlock = partiallyUnroll(items.iterator, numItemsToBuffer)
      val serializationStream = partiallySerializedBlock.invokePrivate(getSerializationStream())
      val valuesIterator = partiallySerializedBlock.valuesIterator
      Mockito.verify(serializationStream).close()
      assert(partiallySerializedBlock.invokePrivate(getSerializationStream()) == null)
      Mockito.verify(partiallySerializedBlock.invokePrivate(getRedirectableOutputStream())).close()

      val deserializedItems = valuesIterator.toArray.toSeq
      Mockito.verify(memoryStore).releaseUnrollMemoryForThisTask(
        MemoryMode.ON_HEAP, partiallySerializedBlock.unrollMemory)
      Mockito.verifyNoMoreInteractions(memoryStore)
      Mockito.verify(partiallySerializedBlock.getUnrolledChunkedByteBuffer, atLeastOnce).dispose()
      assert(deserializedItems === items)
    }
  }

  testUnroll("basic numbers", 1 to 1000, numItemsToBuffer = 50)
  testUnroll("basic numbers", 1 to 1000, numItemsToBuffer = 0)
  testUnroll("basic numbers", 1 to 1000, numItemsToBuffer = 1000)
  testUnroll("case classes", (1 to 1000).map(x => MyCaseClass(x.toString)), numItemsToBuffer = 50)
  testUnroll("case classes", (1 to 1000).map(x => MyCaseClass(x.toString)), numItemsToBuffer = 0)
  testUnroll("case classes", (1 to 1000).map(x => MyCaseClass(x.toString)), numItemsToBuffer = 1000)
  testUnroll("empty iterator", Seq.empty[String], numItemsToBuffer = 0)
}

private case class MyCaseClass(str: String)
