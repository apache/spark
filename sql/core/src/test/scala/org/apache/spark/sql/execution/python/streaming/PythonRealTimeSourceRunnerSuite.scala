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

package org.apache.spark.sql.execution.python.streaming

import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.DataOutputStream
import java.io.EOFException
import java.io.InputStream
import java.io.InterruptedIOException
import java.io.IOException
import java.io.PipedInputStream
import java.io.PipedOutputStream
import java.nio.channels.Channels
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters._

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.ipc.ArrowStreamWriter

import org.apache.spark.{SparkException, SparkFunSuite}
import org.apache.spark.api.python.{PythonWorkerUtils, SpecialLengths}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.arrow.ArrowWriter
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.util.ThreadUtils

class PythonRealTimeSourceRunnerSuite extends SparkFunSuite {
  private val schema = StructType.fromDDL("id INT")

  test("Arrow rows are available before the next batch is written") {
    val input = new PipedInputStream(1024 * 1024)
    val output = new PipedOutputStream(input)
    val firstBatchWritten = new CountDownLatch(1)
    val writeSecondBatch = new CountDownLatch(1)
    val secondBatchWritten = new CountDownLatch(1)
    val writerFailure = new AtomicReference[Throwable]()
    val writerThread = new Thread("python-rtm-arrow-test-writer") {
      override def run(): Unit = {
        try {
          withArrowWriter(output) { (streamWriter, arrowWriter) =>
            writeBatch(streamWriter, arrowWriter, Seq(1))
            firstBatchWritten.countDown()
            assert(writeSecondBatch.await(10, TimeUnit.SECONDS))
            writeBatch(streamWriter, arrowWriter, Seq(2))
            secondBatchWritten.countDown()
          }
        } catch {
          case error: Throwable => writerFailure.set(error)
        }
      }
    }
    writerThread.start()

    val allocator = newReaderAllocator()
    val rows = IncrementalArrowRows(input, allocator, schema)
    val executionContext = ExecutionContext.fromExecutorService(
      ThreadUtils.newDaemonSingleThreadExecutor("python-rtm-arrow-row-test"))
    val firstRow = Future(rows.nextRow())(executionContext)
    try {
      assert(firstBatchWritten.await(10, TimeUnit.SECONDS))
      assert(ThreadUtils.awaitResult(firstRow, 10.seconds).map(_.getInt(0)).contains(1))
      assert(secondBatchWritten.getCount == 1)
      writeSecondBatch.countDown()
      assert(secondBatchWritten.await(10, TimeUnit.SECONDS))
      assert(rows.nextRow().map(_.getInt(0)).contains(2))
      assert(rows.nextRow().isEmpty)
    } finally {
      writeSecondBatch.countDown()
      ThreadUtils.awaitReady(firstRow, 10.seconds)
      rows.close()
      writerThread.join(10000)
      allocator.close()
      output.close()
      input.close()
      executionContext.shutdown()
      assert(executionContext.awaitTermination(10, TimeUnit.SECONDS))
    }
    assert(!writerThread.isAlive)
    Option(writerFailure.get()).foreach(error => throw error)
  }

  test("Arrow rows skip empty batches in the same stream") {
    val bytes = arrowStreamBytes(Seq(Seq.empty, Seq(7)))
    val allocator = newReaderAllocator()
    val rows = IncrementalArrowRows(new ByteArrayInputStream(bytes), allocator, schema)
    try {
      assert(rows.nextRow().map(_.getInt(0)).contains(7))
      assert(rows.nextRow().isEmpty)
    } finally {
      rows.close()
      allocator.close()
    }
  }

  test("Arrow rows close vectors after a read error") {
    val (bytes, firstBatchEnd) = arrowStreamBytesWithFirstBatchEnd(Seq(1), Seq(2))
    val allocator = newReaderAllocator()
    val rows = IncrementalArrowRows(
      new FailingInputStream(bytes, firstBatchEnd), allocator, schema)
    try {
      assert(rows.nextRow().map(_.getInt(0)).contains(1))
      intercept[IOException](rows.nextRow())
      assert(allocator.getAllocatedMemory == 0L)
    } finally {
      rows.close()
      allocator.close()
    }
  }

  test("Arrow rows reject transport EOF after a valid batch") {
    val bytesWithoutEndMarker = arrowStreamBytes(Seq(Seq(1))).dropRight(8)
    val allocator = newReaderAllocator()
    val rows = IncrementalArrowRows(
      new ByteArrayInputStream(bytesWithoutEndMarker), allocator, schema)
    try {
      assert(rows.nextRow().map(_.getInt(0)).contains(1))
      intercept[EOFException](rows.nextRow())
      assert(allocator.getAllocatedMemory == 0L)
    } finally {
      rows.close()
      allocator.close()
    }
  }

  test("Arrow rows close vectors when an active response is closed") {
    val bytes = arrowStreamBytes(Seq(Seq(1), Seq(2)))
    val allocator = newReaderAllocator()
    val rows = IncrementalArrowRows(new ByteArrayInputStream(bytes), allocator, schema)
    try {
      assert(rows.nextRow().nonEmpty)
      assert(allocator.getAllocatedMemory > 0L)
      rows.close()
      assert(allocator.getAllocatedMemory == 0L)
      intercept[IllegalStateException](rows.nextRow())
    } finally {
      rows.close()
      allocator.close()
    }
  }

  test("Arrow rows close vectors after a schema mismatch") {
    val bytes = arrowStreamBytes(Seq(Seq(1)))
    val input = new CloseTrackingInputStream(bytes)
    val allocator = newReaderAllocator()
    try {
      val error = intercept[SparkException] {
        IncrementalArrowRows(
          input, allocator, StructType.fromDDL("id STRING"))
      }
      assert(error.getCondition == "ARROW_TYPE_MISMATCH")
      assert(input.closed)
      assert(allocator.getAllocatedMemory == 0L)
    } finally {
      allocator.close()
    }
  }

  test("interrupted stop wait defers cleanup until the stop thread exits") {
    val drainStarted = new CountDownLatch(1)
    val releaseDrain = new CountDownLatch(1)
    val drainExited = new CountDownLatch(1)
    val cleanupFinished = new CountDownLatch(1)
    val cleanupThread = new AtomicReference[Thread]()
    val events = new ConcurrentLinkedQueue[String]()
    val stopThread = new Thread("python-rtm-interrupted-drain-test") {
      override def run(): Unit = {
        drainStarted.countDown()
        var interrupted = false
        try {
          while (releaseDrain.getCount > 0) {
            try {
              releaseDrain.await()
            } catch {
              case _: InterruptedException => interrupted = true
            }
          }
        } finally {
          events.add("stop exited")
          drainExited.countDown()
          if (interrupted) {
            Thread.currentThread().interrupt()
          }
        }
      }
    }
    stopThread.start()
    assert(drainStarted.await(10, TimeUnit.SECONDS))

    def deferCleanup(thread: Thread): Unit = {
      events.add("defer cleanup")
      val cleanup = new Thread("python-rtm-interrupted-cleanup-test") {
        override def run(): Unit = {
          var interrupted = false
          while (thread.isAlive) {
            try {
              thread.join()
            } catch {
              case _: InterruptedException => interrupted = true
            }
          }
          assert(drainExited.getCount == 0)
          events.add("cleanup")
          cleanupFinished.countDown()
          if (interrupted) {
            Thread.currentThread().interrupt()
          }
        }
      }
      cleanupThread.set(cleanup)
      cleanup.start()
    }

    Thread.currentThread().interrupt()
    try {
      intercept[InterruptedException] {
        PythonRealTimeStopUtils.awaitThread(
          stopThread,
          timeoutMs = 10000L,
          stopWorker = () => {
            events.add("stop worker")
          },
          deferCleanup)
      }
      assert(Thread.currentThread().isInterrupted)
      cleanupThread.get().interrupt()
      assert(cleanupFinished.getCount == 1)
      assert(stopThread.isAlive)
    } finally {
      Thread.interrupted()
      releaseDrain.countDown()
      stopThread.join(10000L)
      Option(cleanupThread.get()).foreach(_.join(10000L))
    }
    assert(cleanupFinished.getCount == 0)
    assert(events.asScala.toSeq == Seq(
      "defer cleanup", "stop worker", "stop exited", "cleanup"))
  }

  test("poll completion requires an explicit success trailer") {
    val success = new ByteArrayOutputStream()
    val successOut = new DataOutputStream(success)
    successOut.writeInt(0)
    PythonWorkerUtils.writeUTF("null", successOut)
    assert(PythonRealTimePollCompletion.read(new DataInputStream(
      new ByteArrayInputStream(success.toByteArray))) == "null")
    (4 until success.size()).foreach { length =>
      intercept[EOFException] {
        PythonRealTimePollCompletion.read(new DataInputStream(
          new ByteArrayInputStream(success.toByteArray.take(length))))
      }
    }
    (0 to 3).foreach { length =>
      intercept[EOFException] {
        PythonRealTimePollCompletion.read(
          new DataInputStream(new ByteArrayInputStream(Array.fill(length)(0.toByte))))
      }
    }

    val output = new ByteArrayOutputStream()
    val dataOut = new DataOutputStream(output)
    dataOut.writeInt(SpecialLengths.PYTHON_EXCEPTION_THROWN)
    PythonWorkerUtils.writeUTF("serialization failed", dataOut)
    val error = intercept[SparkException] {
      PythonRealTimePollCompletion.read(
        new DataInputStream(new ByteArrayInputStream(output.toByteArray)))
    }
    assert(error.getCondition == "PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR")
    assert(error.getMessageParameters.get("action") == "complete poll")
    assert(error.getMessageParameters.get("msg") == "serialization failed")
  }

  test("Arrow frames preserve bytes and process permission requests between chunks") {
    import PythonStreamingSourceRunner._
    val output = new ByteArrayOutputStream()
    val dataOut = new DataOutputStream(output)
    dataOut.writeInt(REQUEST_POLL_PERMISSION)
    dataOut.writeInt(POLL_DATA)
    PythonWorkerUtils.writeBytes(Array[Byte](1, 2), dataOut)
    dataOut.writeInt(REQUEST_POLL_PERMISSION)
    dataOut.writeInt(POLL_DATA)
    PythonWorkerUtils.writeBytes(Array[Byte](3), dataOut)
    dataOut.writeInt(POLL_DATA_END)
    dataOut.writeInt(42)
    val dataIn = new DataInputStream(new ByteArrayInputStream(output.toByteArray))
    var permissions = 0
    val input = new PythonRealTimeArrowInput(dataIn, () => permissions += 1)
    val bytes = new Array[Byte](8)
    assert(input.read(bytes, 0, 8) == 2)
    assert(bytes.take(2).toSeq == Seq[Byte](1, 2))
    assert(permissions == 1)
    assert(input.read() == 3)
    assert(permissions == 2)
    assert(input.read() == -1)
    assert(input.read(bytes, 0, 0) == 0)
    assert(dataIn.readInt() == 42)
  }

  test("Arrow frames reject incomplete chunks and connector errors") {
    import PythonStreamingSourceRunner._
    val output = new ByteArrayOutputStream()
    val dataOut = new DataOutputStream(output)
    dataOut.writeInt(POLL_DATA)
    dataOut.writeInt(2)
    dataOut.writeByte(1)
    val input = new PythonRealTimeArrowInput(
      new DataInputStream(new ByteArrayInputStream(output.toByteArray)), () => fail())
    assert(input.read() == 1)
    intercept[EOFException](input.read())
    Seq(0, -7).foreach { length =>
      val invalid = new ByteArrayOutputStream()
      val invalidOut = new DataOutputStream(invalid)
      invalidOut.writeInt(POLL_DATA)
      invalidOut.writeInt(length)
      intercept[Exception] {
        new PythonRealTimeArrowInput(new DataInputStream(
          new ByteArrayInputStream(invalid.toByteArray)), () => fail()).read()
      }
    }
    val error = new ByteArrayOutputStream()
    val errorOut = new DataOutputStream(error)
    errorOut.writeInt(SpecialLengths.PYTHON_EXCEPTION_THROWN)
    PythonWorkerUtils.writeUTF("later poll failed", errorOut)
    assert(intercept[SparkException] {
      new PythonRealTimeArrowInput(new DataInputStream(
        new ByteArrayInputStream(error.toByteArray)), () => fail()).read()
    }.getMessage.contains("later poll failed"))
  }

  test("cancellation during a coalesced poll permission request closes Arrow vectors") {
    import PythonStreamingSourceRunner._
    val (bytes, firstBatchEnd) = arrowStreamBytesWithFirstBatchEnd(Seq(1, 2), Seq(3))
    val output = new ByteArrayOutputStream()
    val dataOut = new DataOutputStream(output)
    dataOut.writeInt(POLL_DATA)
    PythonWorkerUtils.writeBytes(bytes.take(firstBatchEnd), dataOut)
    dataOut.writeInt(REQUEST_POLL_PERMISSION)
    val canceled = new InterruptedIOException("task canceled during coalescing")
    val input = new PythonRealTimeArrowInput(new DataInputStream(
      new ByteArrayInputStream(output.toByteArray)), () => throw canceled)
    val allocator = newReaderAllocator()
    val rows = IncrementalArrowRows(input, allocator, schema)
    try {
      assert(rows.nextRow().get.getInt(0) == 1)
      assert(rows.nextRow().get.getInt(0) == 2)
      assert(intercept[InterruptedIOException](rows.nextRow()) eq canceled)
      assert(allocator.getAllocatedMemory == 0L)
    } finally {
      rows.close()
      allocator.close()
    }
  }

  private def dataInput(value: Int): DataInputStream = {
    val output = new ByteArrayOutputStream()
    val dataOut = new DataOutputStream(output)
    dataOut.writeInt(value)
    new DataInputStream(new ByteArrayInputStream(output.toByteArray))
  }

  private def newReaderAllocator(): BufferAllocator =
    ArrowUtils.rootAllocator.newChildAllocator("Python RTM Arrow rows test", 0, Long.MaxValue)

  private def arrowStreamBytes(batches: Seq[Seq[Int]]): Array[Byte] = {
    val output = new ByteArrayOutputStream()
    withArrowWriter(output) { (streamWriter, arrowWriter) =>
      batches.foreach(values => writeBatch(streamWriter, arrowWriter, values))
    }
    output.toByteArray
  }

  private def arrowStreamBytesWithFirstBatchEnd(
      firstBatch: Seq[Int],
      secondBatch: Seq[Int]): (Array[Byte], Int) = {
    val output = new ByteArrayOutputStream()
    var firstBatchEnd = 0
    withArrowWriter(output) { (streamWriter, arrowWriter) =>
      writeBatch(streamWriter, arrowWriter, firstBatch)
      firstBatchEnd = output.size()
      writeBatch(streamWriter, arrowWriter, secondBatch)
    }
    (output.toByteArray, firstBatchEnd)
  }

  private def withArrowWriter(output: java.io.OutputStream)(
      body: (ArrowStreamWriter, ArrowWriter) => Unit): Unit = {
    val allocator = ArrowUtils.rootAllocator.newChildAllocator(
      "Python RTM Arrow writer test", 0, Long.MaxValue)
    val root = VectorSchemaRoot.create(
      ArrowUtils.toArrowSchema(schema, "UTC", largeVarTypes = false), allocator)
    val arrowWriter = ArrowWriter.create(root)
    val streamWriter = new ArrowStreamWriter(root, null, Channels.newChannel(output))
    try {
      streamWriter.start()
      body(streamWriter, arrowWriter)
      streamWriter.end()
    } finally {
      streamWriter.close()
      root.close()
      allocator.close()
    }
  }

  private def writeBatch(
      streamWriter: ArrowStreamWriter,
      arrowWriter: ArrowWriter,
      values: Seq[Int]): Unit = {
    values.foreach(value => arrowWriter.write(InternalRow(value)))
    arrowWriter.finish()
    streamWriter.writeBatch()
    arrowWriter.reset()
  }

  private class FailingInputStream(bytes: Array[Byte], failAt: Int) extends InputStream {
    private var position = 0

    override def read(): Int = {
      if (position >= failAt) throw new IOException("injected Arrow read failure")
      val result = bytes(position) & 0xff
      position += 1
      result
    }

    override def read(destination: Array[Byte], offset: Int, length: Int): Int = {
      if (position >= failAt) throw new IOException("injected Arrow read failure")
      val count = math.min(length, failAt - position)
      System.arraycopy(bytes, position, destination, offset, count)
      position += count
      count
    }
  }

  private class CloseTrackingInputStream(bytes: Array[Byte]) extends ByteArrayInputStream(bytes) {
    var closed = false

    override def close(): Unit = {
      closed = true
      super.close()
    }
  }
}
