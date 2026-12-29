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
import java.net.InetSocketAddress
import java.nio.channels.{Channel, Channels, ServerSocketChannel, SocketChannel}
import java.util.{ArrayList, HashMap}
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicLong, AtomicReference}

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters._

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.ipc.ArrowStreamWriter
import org.mockito.ArgumentMatchers.{any, anyLong, eq => eqTo}
import org.mockito.Mockito.{doAnswer, mock, verify, when}
import org.mockito.invocation.InvocationOnMock

import org.apache.spark.{LocalSparkContext, SparkConf, SparkContext, SparkException, SparkFunSuite, TaskContext, TaskContextImpl}
import org.apache.spark.api.python.{PythonWorker, PythonWorkerFactory, PythonWorkerUtils, SimplePythonFunction, SpecialLengths}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.arrow.ArrowWriter
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.util.{CollectionAccumulator, ThreadUtils}

class PythonRealTimeSourceRunnerSuite extends SparkFunSuite with LocalSparkContext {
  private val schema = StructType.fromDDL("id INT")
  private val scriptedMonitors = ArrayBuffer.empty[Thread]

  override def afterAll(): Unit = {
    try {
      val deadline = System.nanoTime() + 10.seconds.toNanos
      scriptedMonitors.foreach { monitor =>
        val remaining = deadline - System.nanoTime()
        if (remaining > 0) monitor.join(math.max(1L, TimeUnit.NANOSECONDS.toMillis(remaining)))
        assert(!monitor.isAlive, s"Fixture monitor ${monitor.threadId()} is still alive")
      }
      logInfo(s"Verified termination of ${scriptedMonitors.size} fixture-owned RTM monitors " +
        s"(thread IDs: ${scriptedMonitors.map(_.threadId()).mkString(", ")})")
    } finally {
      super.afterAll()
    }
  }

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

  test("rows from one Arrow batch stay valid after the next row is read") {
    // The batch's row iterator reuses one row view, so each returned row must be a copy.
    val bytes = arrowStreamBytes(Seq(Seq(1, 2)))
    val allocator = newReaderAllocator()
    val rows = IncrementalArrowRows(new ByteArrayInputStream(bytes), allocator, schema)
    try {
      val first = rows.nextRow().get
      val second = rows.nextRow().get
      assert(first.getInt(0) == 1)
      assert(second.getInt(0) == 2)
      assert(!(first eq second))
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

  test("RTM runner output wait expiry returns normally and performs its own cleanup") {
    val stopObservedNs = new AtomicLong()
    val stopObserved = new CountDownLatch(1)
    withOutputWaitRunner(
      stopObservedNs = stopObservedNs,
      stopObserved = stopObserved) { (deadlineNs, _) =>
      assert(stopObserved.getCount == 0)
      val observedNs = stopObservedNs.get()
      assert(deadlineNs - observedNs <= TimeUnit.SECONDS.toNanos(10))
      val remainingNs = deadlineNs - System.nanoTime()
      assert(remainingNs > 0 && remainingNs <= TimeUnit.SECONDS.toNanos(10))
      TimeUnit.NANOSECONDS.sleep(remainingNs)
      false
    } { (runner, _, events) =>
      runner.init()
      val start = System.nanoTime()
      runner.stop()
      val elapsed = System.nanoTime() - start
      assert(elapsed >= TimeUnit.SECONDS.toNanos(9))
      assert(elapsed < TimeUnit.SECONDS.toNanos(20))
      assert(events.asScala.toSeq == Seq("output wait", "stop worker", "stop factory"))
    }
  }

  test("RTM runner invalid acknowledgement skips the output wait and forces cleanup") {
    withOutputWaitRunner(terminalStatus = 99)((_, _) => fail("Unexpected output wait")) {
      (runner, _, events) =>
        runner.init()
        checkProtocolError("stop", "Expected status -4, got 99")(runner.stop())
        assert(events.asScala.toSeq == Seq("stop worker", "stop factory"))
    }
  }

  Seq("failed", "cancelled").foreach { state =>
    test(s"RTM runner skips the additional output wait for an already $state task") {
      withOutputWaitRunner()((_, _) => fail("Unsuccessful task must not wait for output")) {
        (runner, context, events) =>
          runner.init()
          if (state == "failed") context.markTaskFailed(new IOException("task already failed"))
          else context.markInterrupted("already cancelled")
          runner.stop()
          assert(events.asScala.toSeq == Seq("stop worker", "stop factory"))
      }
    }
  }

  test("RTM runner output wait responds to a flag-only kill without caller interruption") {
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    withOutputWaitRunner() { (_, keepWaiting) =>
      entered.countDown()
      while (keepWaiting() && release.getCount != 0) release.await(10, TimeUnit.MILLISECONDS)
      false
    } { (runner, context, events) =>
      runner.init()
      val failure = new AtomicReference[Throwable]()
      val caller = new Thread(() => {
        try runner.stop() catch { case error: Throwable => failure.set(error) }
      })
      caller.start()
      try {
        assert(entered.await(5, TimeUnit.SECONDS))
        context.markInterrupted("flag-only test kill")
        caller.join(2000L)
        assert(!caller.isAlive)
        assert(!caller.isInterrupted)
        assert(failure.get() == null)
        assert(release.getCount == 1)
        assert(events.asScala.toSeq == Seq("output wait", "stop worker", "stop factory"))
      } finally {
        release.countDown()
        caller.join(10000L)
      }
    }
  }

  test("RTM runner output wait interruption preserves primary, flag and cleanup failures") {
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val killFailure = new IOException("forced worker cleanup failed")
    val factoryFailure = new IOException("factory finally failed")
    withOutputWaitRunner(
      cleanupFailure = Some(killFailure), factoryFailure = Some(factoryFailure)) {
      (_, _) =>
        entered.countDown()
        release.await()
        true
    } { (runner, _, events) =>
      runner.init()
      val observed = new AtomicReference[Throwable]()
      val flag = new AtomicReference[Boolean]()
      val caller = new Thread(() => {
        try runner.stop() catch {
          case error: Throwable =>
            observed.set(error)
            flag.set(Thread.currentThread().isInterrupted)
        }
      })
      caller.start()
      try {
        assert(entered.await(5, TimeUnit.SECONDS))
        caller.interrupt()
        caller.join(10000L)
        assert(!caller.isAlive)
        assert(observed.get().isInstanceOf[InterruptedException])
        assert(observed.get().getSuppressed.toSeq == Seq(killFailure, factoryFailure))
        assert(flag.get())
        assert(events.asScala.toSeq == Seq("output wait", "stop worker", "stop factory"))
      } finally {
        release.countDown()
        caller.join(10000L)
      }
    }
  }

  private def withOutputWaitRunner(
      terminalStatus: Int = SpecialLengths.END_OF_STREAM,
      cleanupFailure: Option[Throwable] = None,
      factoryFailure: Option[Throwable] = None,
      stopObservedNs: AtomicLong = new AtomicLong(),
      stopObserved: CountDownLatch = new CountDownLatch(1))(
      waitForOutput: (Long, () => Boolean) => Boolean)(
      check: (PythonRealTimeSourceRunner, TaskContextImpl,
        ConcurrentLinkedQueue[String]) => Unit): Unit = {
    sc = new SparkContext(new SparkConf().setMaster("local[1]")
      .setAppName("RTM output wait stop control").set("spark.ui.enabled", "false"))
    val previousContext = TaskContext.get()
    val previousThreads = Thread.getAllStackTraces.keySet().asScala.toSet
    val channels = ArrayBuffer.empty[Channel]
    val context = TaskContext.empty()
    val events = new ConcurrentLinkedQueue[String]()
    var runner: PythonRealTimeSourceRunner = null
    var factory: PythonWorkerFactory = null
    var worker: PythonWorker = null
    var peerThread: Thread = null
    val peerFailure = new AtomicReference[Throwable]()
    var failure: Throwable = null
    def cleanup(action: => Unit): Unit = {
      try action catch {
        case error: Throwable =>
          if (failure == null) failure = error else if (failure ne error) {
            failure.addSuppressed(error)
          }
      }
    }
    try {
      val server = ServerSocketChannel.open()
      channels += server
      server.bind(new InetSocketAddress("127.0.0.1", 0))
      val channel = SocketChannel.open(server.getLocalAddress)
      channels += channel
      val peer = server.accept()
      channels += peer
      peer.socket().setSoTimeout(5000)
      worker = PythonWorker(channel)
      // The runner and its socket bytes are real. A mocked factory controls worker launch
      // and the output wait.
      factory = mock(classOf[PythonWorkerFactory])
      when(factory.createSimpleWorker(blockingMode = true)).thenReturn((worker, None))
      when(factory.awaitSimpleWorkerOutput(eqTo(worker), anyLong(), any[() => Boolean]()))
        .thenAnswer { invocation: InvocationOnMock =>
          events.add("output wait")
          waitForOutput(invocation.getArgument[Long](1), invocation.getArgument[() => Boolean](2))
        }
      doAnswer { _: InvocationOnMock =>
        events.add("stop worker")
        worker.stop()
        cleanupFailure.foreach(error => throw error)
        null
      }.when(factory).stopWorker(worker)
      doAnswer { _: InvocationOnMock =>
        events.add("stop factory")
        factoryFailure.foreach(error => throw error)
        null
      }.when(factory).stop()
      val function = SimplePythonFunction(Seq.empty, new HashMap[String, String],
        new ArrayList[String], "unused", "3.12", new ArrayList,
        new CollectionAccumulator[Array[Byte]])
      TaskContext.setTaskContext(context)
      runner = new PythonRealTimeSourceRunner(
        function, schema, 100, Array.emptyByteArray, 0, None, Map.empty, 0L) {
        override private[streaming] def createWorkerFactory(): PythonWorkerFactory = factory
      }
      peerThread = new Thread(() => {
        try {
          // Socket input honors SO_TIMEOUT; the channel input stream has no read timeout.
          val input = new DataInputStream(peer.socket().getInputStream)
          val output = new DataOutputStream(Channels.newOutputStream(peer))
          // Consume the real initialization frames before acknowledging either request.
          PythonWorkerUtils.readUTF(input) // Python version
          PythonWorkerUtils.readUTF(input) // Task context
          PythonWorkerUtils.readUTF(input) // Spark files directory
          assert(input.readInt() == 0) // No includes
          assert(!input.readBoolean()) // No broadcast decryption server
          assert(input.readInt() == 0) // No broadcasts
          assert(PythonWorkerUtils.readBytes(input).isEmpty) // Empty scripted function
          assert(PythonWorkerUtils.readUTF(input) == schema.json)
          assert(input.readInt() == 100)
          assert(input.readLong() == 0L)
          output.writeInt(0)
          output.flush()
          assert(input.readInt() ==
            PythonStreamingSourceRunner.INITIALIZE_REAL_TIME_PARTITION_FUNC_ID)
          assert(PythonWorkerUtils.readBytes(input).isEmpty)
          output.writeInt(0)
          output.flush()
          assert(input.readInt() == PythonStreamingSourceRunner.STOP_FUNC_ID)
          assert(input.readInt() == SpecialLengths.END_OF_STREAM)
          // This timestamp is taken after STOP arrives and before its ACK can be observed.
          stopObservedNs.set(System.nanoTime())
          stopObserved.countDown()
          output.writeInt(0) // Accumulator update count
          output.writeInt(terminalStatus)
          output.flush()
        } catch {
          case _: EOFException if context.isInterrupted() => ()
          case error: Throwable => peerFailure.set(error)
        } finally {
          // End the runner's read even if the peer rejected an initialization frame.
          try peer.shutdownOutput() catch { case _: IOException => () }
        }
      }, "RTM output wait scripted peer")
      peerThread.start()
      check(runner, context, events)
    } catch {
      case error: Throwable => failure = error
    } finally {
      if (runner != null) cleanup(runner.stop())
      if (worker != null) cleanup(worker.stop())
      // Give the peer a bounded chance to observe remote EOF before closing its own endpoint.
      if (peerThread != null) cleanup(peerThread.join(5000L))
      cleanup(context.markTaskCompleted(None))
      cleanup {
        if (previousContext == null) TaskContext.unset()
        else TaskContext.setTaskContext(previousContext)
      }
      channels.reverseIterator.foreach(channel => cleanup(channel.close()))
      if (peerThread != null) cleanup {
        peerThread.join(10000L)
        assert(!peerThread.isAlive)
        Option(peerFailure.get()).foreach(error => throw error)
      }
      val monitors = Thread.getAllStackTraces.keySet().asScala.filter { thread =>
        !previousThreads.contains(thread) &&
          thread.getName == "Python real-time source worker monitor for partition 0"
      }
      monitors.foreach { thread => cleanup {
        thread.join(5000L)
        assert(!thread.isAlive)
      } }
      if (worker != null && factory != null) {
        cleanup(verify(factory).stopWorker(worker))
        cleanup(verify(factory).stop())
        cleanup(assert(!worker.channel.isOpen))
      }
    }
    if (failure != null) throw failure
  }

  test("RTM stop uses an expired shared deadline without an unbounded join") {
    val release = new CountDownLatch(1)
    val waiter = new Thread(() => {
      try release.await() catch { case _: InterruptedException => () }
    })
    waiter.start()
    try {
      var forced = false
      intercept[java.util.concurrent.TimeoutException] {
        PythonRealTimeStopUtils.awaitThreadUntil(waiter, System.nanoTime() - 1,
          () => forced = true)
      }
      assert(forced)
    } finally {
      release.countDown()
      waiter.join(10000L)
    }
  }

  test("completed stop wait leaves the worker running until caller cleanup") {
    val stopThread = new Thread(() => ())
    stopThread.start()
    stopThread.join(10000L)
    assert(!stopThread.isAlive)
    PythonRealTimeStopUtils.awaitThreadUntil(stopThread,
      System.nanoTime() + TimeUnit.SECONDS.toNanos(10), () => fail("Unexpected worker stop"))
  }

  Seq(false, true).foreach { interrupted =>
    test(s"stop wait terminates the worker and preserves errors - interrupted=$interrupted") {
      val started = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val events = new ConcurrentLinkedQueue[String]()
      val stopFailure = new IOException("worker termination failed")
      val stopThread = new Thread(() => {
        started.countDown()
        try release.await() catch { case _: InterruptedException => () }
      })
      stopThread.start()
      try {
        assert(started.await(10, TimeUnit.SECONDS))
        if (interrupted) Thread.currentThread().interrupt()
        val error = intercept[Exception] {
          PythonRealTimeStopUtils.awaitThreadUntil(stopThread,
            System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(10), () => {
              events.add("stop worker")
              throw stopFailure
            })
        }
        if (interrupted) {
          assert(error.isInstanceOf[InterruptedException])
          assert(Thread.currentThread().isInterrupted)
        } else {
          assert(error.isInstanceOf[java.util.concurrent.TimeoutException])
        }
        assert(error.getSuppressed.toSeq == Seq(stopFailure))
        assert(events.asScala.toSeq == Seq("stop worker"))
      } finally {
        Thread.interrupted()
        release.countDown()
        stopThread.join(10000L)
        assert(!stopThread.isAlive)
      }
    }
  }

  test("Arrow frames preserve bytes across short reads without permission requests") {
    import PythonStreamingSourceRunner._
    val output = new ByteArrayOutputStream()
    val dataOut = new DataOutputStream(output)
    dataOut.writeInt(POLL_DATA)
    PythonWorkerUtils.writeBytes(Array[Byte](1, 2), dataOut)
    dataOut.writeInt(POLL_DATA)
    PythonWorkerUtils.writeBytes(Array[Byte](3), dataOut)
    dataOut.writeInt(POLL_DATA_END)
    dataOut.writeInt(42)
    val shortReads = new ByteArrayInputStream(output.toByteArray) {
      override def read(bytes: Array[Byte], offset: Int, length: Int): Int =
        super.read(bytes, offset, math.min(length, 1))
    }
    val dataIn = new DataInputStream(shortReads)
    val input = new PythonRealTimeArrowInput(dataIn)
    val bytes = new Array[Byte](8)
    val received = ArrayBuffer.empty[Byte]
    while (received.size < 3) {
      val count = input.read(bytes, 0, bytes.length)
      assert(count > 0)
      received ++= bytes.take(count)
    }
    assert(received.toSeq == Seq[Byte](1, 2, 3))
    assert(input.read() == -1)
    assert(input.read(bytes, 0, 0) == 0)
    assert(dataIn.readInt() == 42)
  }

  test("Arrow frames reject the removed permission request frame") {
    import PythonStreamingSourceRunner._
    val output = new ByteArrayOutputStream()
    val dataOut = new DataOutputStream(output)
    dataOut.writeInt(POLL_DATA)
    PythonWorkerUtils.writeBytes(Array[Byte](1), dataOut)
    dataOut.writeInt(1)
    val input = new PythonRealTimeArrowInput(
      new DataInputStream(new ByteArrayInputStream(output.toByteArray)))
    assert(input.read() == 1)
    val error = intercept[SparkException](input.read())
    assert(error.getMessage.contains("Unknown real-time Arrow frame 1"))
  }

  test("Arrow frames reject incomplete chunks and connector errors") {
    import PythonStreamingSourceRunner._
    val output = new ByteArrayOutputStream()
    val dataOut = new DataOutputStream(output)
    dataOut.writeInt(POLL_DATA)
    dataOut.writeInt(2)
    dataOut.writeByte(1)
    val input = new PythonRealTimeArrowInput(
      new DataInputStream(new ByteArrayInputStream(output.toByteArray)))
    assert(input.read() == 1)
    intercept[EOFException](input.read())
    Seq(0, -7).foreach { length =>
      val invalid = new ByteArrayOutputStream()
      val invalidOut = new DataOutputStream(invalid)
      invalidOut.writeInt(POLL_DATA)
      invalidOut.writeInt(length)
      checkProtocolError("poll data length",
        s"Expected positive Arrow chunk length (> 0), got $length") {
        new PythonRealTimeArrowInput(new DataInputStream(
          new ByteArrayInputStream(invalid.toByteArray))).read()
      }
    }
    val error = new ByteArrayOutputStream()
    val errorOut = new DataOutputStream(error)
    errorOut.writeInt(SpecialLengths.PYTHON_EXCEPTION_THROWN)
    PythonWorkerUtils.writeUTF("later poll failed", errorOut)
    assert(intercept[SparkException] {
      new PythonRealTimeArrowInput(new DataInputStream(
        new ByteArrayInputStream(error.toByteArray))).read()
    }.getMessage.contains("later poll failed"))
  }

  test("cancellation in the middle of a multi-poll response closes Arrow vectors") {
    import PythonStreamingSourceRunner._
    val (bytes, firstBatchEnd) = arrowStreamBytesWithFirstBatchEnd(Seq(1, 2), Seq(3))
    val output = new ByteArrayOutputStream()
    val dataOut = new DataOutputStream(output)
    dataOut.writeInt(POLL_DATA)
    PythonWorkerUtils.writeBytes(bytes.take(firstBatchEnd), dataOut)
    val canceled = new InterruptedIOException("task canceled during a later poll")
    val frames = output.toByteArray
    val transport = new ByteArrayInputStream(frames) {
      override def read(bytes: Array[Byte], offset: Int, length: Int): Int = {
        if (available() == 0) throw canceled
        super.read(bytes, offset, length)
      }
    }
    val input = new PythonRealTimeArrowInput(new DataInputStream(transport))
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

  private def stream(write: DataOutputStream => Unit): DataInputStream = {
    val output = new ByteArrayOutputStream()
    write(new DataOutputStream(output))
    new DataInputStream(new ByteArrayInputStream(output.toByteArray))
  }

  private def writeSuccessTrailer(out: DataOutputStream, offset: String): Unit = {
    out.writeInt(PythonStreamingSourceRunner.POLL_COMPLETED)
    PythonWorkerUtils.writeUTF(offset, out)
  }

  /**
   * Builds an EMPTY poll response followed by `trailer`, reads the EMPTY status as `poll()`
   * does, and returns the response input and the worker stream positioned for completion.
   */
  private def emptyResponse(
      extraData: Array[Byte] = Array.empty)(
      trailer: DataOutputStream => Unit): (DataInputStream, DataInputStream) = {
    import PythonStreamingSourceRunner._
    val dataIn = stream { out =>
      val data = new ByteArrayOutputStream()
      new DataOutputStream(data).writeInt(EMPTY_PYARROW_RECORD_BATCHES)
      data.write(extraData)
      out.writeInt(POLL_DATA)
      PythonWorkerUtils.writeBytes(data.toByteArray, out)
      out.writeInt(POLL_DATA_END)
      trailer(out)
    }
    val responseInput = new DataInputStream(new PythonRealTimeArrowInput(dataIn))
    assert(responseInput.readInt() == EMPTY_PYARROW_RECORD_BATCHES)
    (responseInput, dataIn)
  }

  private val earlierCompletions = Seq(None, Some("null"), Some("""{"k":1}"""))

  test("a skipped poll window keeps every earlier completion state") {
    import PythonStreamingSourceRunner._
    earlierCompletions.foreach { earlier =>
      val (skippedResponse, skippedIn) = emptyResponse()(_.writeInt(POLL_SKIPPED))
      assert(PythonRealTimePollCompletion.complete(
        skippedResponse, skippedIn, hadData = false, earlier) == earlier)
      assert(skippedIn.read() == -1)
      val (completedResponse, completedIn) = emptyResponse()(writeSuccessTrailer(_, "3"))
      assert(PythonRealTimePollCompletion.complete(
        completedResponse, completedIn, hadData = false, earlier).contains("3"))
      assert(completedIn.read() == -1)
    }
  }

  test("a skipped poll window cannot follow poll data") {
    import PythonStreamingSourceRunner._
    val (responseInput, dataIn) = emptyResponse()(_.writeInt(POLL_SKIPPED))
    checkProtocolError("complete poll",
      "Expected hadData=false for POLL_SKIPPED (1), got hadData=true") {
      PythonRealTimePollCompletion.complete(responseInput, dataIn, hadData = true, Some("1"))
    }
  }

  test("poll window completion rejects an unknown status") {
    Seq(false, true).foreach { hadData =>
      val (responseInput, dataIn) = emptyResponse()(_.writeInt(7))
      val error = intercept[SparkException] {
        PythonRealTimePollCompletion.complete(responseInput, dataIn, hadData, Some("1"))
      }
      assert(error.getMessage.contains("Unknown real-time poll completion 7"))
    }
  }

  test("a skipped poll window consumes only its status before the next response") {
    import PythonStreamingSourceRunner._
    val (responseInput, dataIn) = emptyResponse() { out =>
      out.writeInt(POLL_SKIPPED)
      out.writeInt(POLL_RESULT)
      out.writeInt(42)
    }
    assert(PythonRealTimePollCompletion.complete(
      responseInput, dataIn, hadData = false, Some("1")).contains("1"))
    PythonRealTimePollCompletion.readResponseStart(dataIn)
    assert(dataIn.readInt() == 42)
  }

  test("an offset after a skipped poll window is rejected at the next response") {
    import PythonStreamingSourceRunner._
    // A trailer that starts with int 0 cannot be told apart from the next response start.
    val (responseInput, dataIn) = emptyResponse() { out =>
      out.writeInt(POLL_SKIPPED)
      PythonWorkerUtils.writeUTF("null", out)
    }
    assert(PythonRealTimePollCompletion.complete(
      responseInput, dataIn, hadData = false, None).isEmpty)
    checkProtocolError("poll", "Expected status 0, got 4") {
      PythonRealTimePollCompletion.readResponseStart(dataIn)
    }
  }

  test("poll completion rejects bytes after the Arrow response") {
    import PythonStreamingSourceRunner._
    val (emptyInput, emptyIn) = emptyResponse(Array[Byte](9))(writeSuccessTrailer(_, "1"))
    checkProtocolError("complete poll",
      "Expected end of framed Arrow response (-1), got trailing byte 9") {
      PythonRealTimePollCompletion.complete(emptyInput, emptyIn, hadData = false, None)
    }

    val dataIn = stream { out =>
      val data = new ByteArrayOutputStream()
      val dataOut = new DataOutputStream(data)
      dataOut.writeInt(NON_EMPTY_PYARROW_RECORD_BATCHES)
      dataOut.writeInt(SpecialLengths.START_ARROW_STREAM)
      data.write(arrowStreamBytes(Seq(Seq(1, 2))))
      data.write(9)
      out.writeInt(POLL_DATA)
      PythonWorkerUtils.writeBytes(data.toByteArray, out)
      out.writeInt(POLL_DATA_END)
      writeSuccessTrailer(out, "2")
    }
    val responseInput = new DataInputStream(new PythonRealTimeArrowInput(dataIn))
    assert(responseInput.readInt() == NON_EMPTY_PYARROW_RECORD_BATCHES)
    assert(responseInput.readInt() == SpecialLengths.START_ARROW_STREAM)
    val allocator = newReaderAllocator()
    val rows = IncrementalArrowRows(responseInput, allocator, schema)
    try {
      assert(rows.nextRow().map(_.getInt(0)).contains(1))
      assert(rows.nextRow().map(_.getInt(0)).contains(2))
      assert(rows.nextRow().isEmpty)
    } finally {
      rows.close()
      allocator.close()
    }
    checkProtocolError("complete poll",
      "Expected end of framed Arrow response (-1), got trailing byte 9") {
      PythonRealTimePollCompletion.complete(responseInput, dataIn, hadData = true, None)
    }
  }

  test("poll completion requires an explicit success trailer") {
    val success = new ByteArrayOutputStream()
    writeSuccessTrailer(new DataOutputStream(success), "null")
    val (responseInput, dataIn) = emptyResponse()(_.write(success.toByteArray))
    assert(PythonRealTimePollCompletion.complete(
      responseInput, dataIn, hadData = false, None).contains("null"))
    (4 until success.size()).foreach { length =>
      intercept[EOFException] {
        PythonRealTimePollCompletion.readWindow(new DataInputStream(
          new ByteArrayInputStream(success.toByteArray.take(length))), hadData = false)
      }
    }
    (0 to 3).foreach { length =>
      intercept[EOFException] {
        PythonRealTimePollCompletion.readWindow(
          new DataInputStream(new ByteArrayInputStream(Array.fill(length)(0.toByte))),
          hadData = false)
      }
    }

    val output = new ByteArrayOutputStream()
    val dataOut = new DataOutputStream(output)
    dataOut.writeInt(SpecialLengths.PYTHON_EXCEPTION_THROWN)
    PythonWorkerUtils.writeUTF("serialization failed", dataOut)
    val error = intercept[SparkException] {
      PythonRealTimePollCompletion.readWindow(
        new DataInputStream(new ByteArrayInputStream(output.toByteArray)), hadData = false)
    }
    assert(error.getCondition == "PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR")
    assert(error.getMessageParameters.get("action") == "complete poll")
    assert(error.getMessageParameters.get("msg") == "serialization failed")
  }

  private def checkProtocolError(action: String, message: String)(read: => Any): Unit = {
    val error = intercept[SparkException](read)
    assert(error.getCondition == "PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR")
    assert(error.getMessageParameters.asScala.toMap == Map("action" -> action, "msg" -> message))
  }

  private def writePythonError(out: DataOutputStream): Unit = {
    out.writeInt(SpecialLengths.PYTHON_EXCEPTION_THROWN)
    PythonWorkerUtils.writeUTF("original worker message", out)
  }

  test("RTM protocol error: status and count readers preserve subsequent fields") {
    import PythonStreamingSourceRunner._
    Seq(
      ("initialize real-time reader", 0),
      ("initialize real-time partition", 0),
      ("poll", SpecialLengths.START_ARROW_STREAM),
      ("stop", SpecialLengths.END_OF_STREAM)).foreach { case (action, expected) =>
      val accepted = stream { out => out.writeInt(expected); out.writeInt(42) }
      readExpectedStatus(accepted, action, expected)
      assert(accepted.readInt() == 42)
      val malformed = stream { out => out.writeInt(7); out.writeInt(42) }
      checkProtocolError(action, s"Expected status $expected, got 7") {
        readExpectedStatus(malformed, action, expected)
      }
      assert(malformed.readInt() == 42)
      val pythonError = stream { out => writePythonError(out); out.writeInt(42) }
      checkProtocolError(action, "original worker message") {
        readExpectedStatus(pythonError, action, expected)
      }
      assert(pythonError.readInt() == 42)
      intercept[EOFException](readExpectedStatus(stream(_.writeShort(0)), action, expected))
    }
    Seq("close partition" -> "accumulator-update count",
      "plan real-time partitions" -> "partition count").foreach { case (action, name) =>
      Seq(0, 1).foreach { count =>
        val accepted = stream { out => out.writeInt(count); out.writeInt(42) }
        assert(readNonnegativeCount(accepted, action, name) == count)
        assert(accepted.readInt() == 42)
      }
      val malformed = stream { out => out.writeInt(-7); out.writeInt(42) }
      checkProtocolError(action, s"Expected nonnegative $name (>= 0), got -7") {
        readNonnegativeCount(malformed, action, name)
      }
      assert(malformed.readInt() == 42)
      val pythonError = stream { out => writePythonError(out); out.writeInt(42) }
      checkProtocolError(action, "original worker message") {
        readNonnegativeCount(pythonError, action, name)
      }
      assert(pythonError.readInt() == 42)
      intercept[EOFException](readNonnegativeCount(stream(_.writeShort(0)), action, name))
    }
  }

  test("RTM protocol error: driver preparation and poll start read one status") {
    import PythonStreamingSourceRunner._
    Seq[(String, DataInputStream => Unit)](
      "prepare real-time mode" -> readRealTimePreparation,
      "poll" -> PythonRealTimePollCompletion.readResponseStart).foreach { case (action, read) =>
      val accepted = stream { out => out.writeInt(0); out.writeInt(42) }
      read(accepted)
      assert(accepted.readInt() == 42)
      val malformed = stream { out => out.writeInt(7); out.writeInt(42) }
      checkProtocolError(action, "Expected status 0, got 7")(read(malformed))
      assert(malformed.readInt() == 42)
      val pythonError = stream { out => writePythonError(out); out.writeInt(42) }
      checkProtocolError(action, "original worker message")(read(pythonError))
      assert(pythonError.readInt() == 42)
      (0 to 3).foreach { length =>
        intercept[EOFException] {
          read(new DataInputStream(new ByteArrayInputStream(Array.fill[Byte](length)(0))))
        }
      }
    }
  }

  test("RTM protocol error: driver partition count preserves payloads and failures") {
    import PythonStreamingSourceRunner._
    Seq(0, 1).foreach { count =>
      val input = stream { out =>
        out.writeInt(count)
        if (count == 1) PythonWorkerUtils.writeBytes(Array[Byte](5, 6), out)
        out.writeInt(42)
      }
      val partitions = readRealTimePartitions(input)
      assert(partitions.length == count)
      if (count == 1) assert(partitions.head.toSeq == Seq[Byte](5, 6))
      assert(input.readInt() == 42)
    }
    val invalid = stream { out => out.writeInt(-7); out.writeInt(42) }
    checkProtocolError("plan real-time partitions",
      "Expected nonnegative partition count (>= 0), got -7")(readRealTimePartitions(invalid))
    assert(invalid.readInt() == 42)
    val pythonError = stream { out => writePythonError(out); out.writeInt(42) }
    checkProtocolError("plan real-time partitions", "original worker message") {
      readRealTimePartitions(pythonError)
    }
    assert(pythonError.readInt() == 42)
    intercept[EOFException](readRealTimePartitions(stream(_.writeShort(0))))
  }

  test("RTM protocol error: Arrow lengths preserve the next field and Python errors") {
    import PythonStreamingSourceRunner._
    Seq(0, -7).foreach { length =>
      val input = stream { out =>
        out.writeInt(POLL_DATA)
        out.writeInt(length)
        out.writeInt(42)
      }
      checkProtocolError("poll data length",
        s"Expected positive Arrow chunk length (> 0), got $length") {
        new PythonRealTimeArrowInput(input).read()
      }
      assert(input.readInt() == 42)
    }
    val pythonError = stream { out =>
      out.writeInt(POLL_DATA)
      writePythonError(out)
      out.writeInt(42)
    }
    checkProtocolError("poll data length", "original worker message") {
      new PythonRealTimeArrowInput(pythonError).read()
    }
    assert(pythonError.readInt() == 42)
    val truncated = stream { out => out.writeInt(POLL_DATA); out.writeShort(0) }
    intercept[EOFException](new PythonRealTimeArrowInput(truncated).read())
  }

  test("RTM protocol error: completion consumes one byte and preserves trailers") {
    import PythonStreamingSourceRunner._
    val trailer = stream { out => writeSuccessTrailer(out, "3"); out.writeInt(42) }
    val extra = stream { out => out.writeByte(9); out.writeInt(42) }
    checkProtocolError("complete poll",
      "Expected end of framed Arrow response (-1), got trailing byte 9") {
      PythonRealTimePollCompletion.complete(extra, trailer, hadData = true, None)
    }
    assert(extra.readInt() == 42)
    assert(PythonRealTimePollCompletion.complete(
      new ByteArrayInputStream(Array.emptyByteArray), trailer, hadData = true, None).contains("3"))
    assert(trailer.readInt() == 42)
    val truncated = new PythonRealTimeArrowInput(stream(_.writeShort(0)))
    intercept[EOFException] {
      PythonRealTimePollCompletion.complete(truncated, stream(_ => ()), hadData = false, None)
    }
    val skipped = stream { out => out.writeInt(POLL_SKIPPED); out.writeInt(42) }
    checkProtocolError("complete poll",
      "Expected hadData=false for POLL_SKIPPED (1), got hadData=true") {
      PythonRealTimePollCompletion.readWindow(skipped, hadData = true)
    }
    assert(skipped.readInt() == 42)
  }

  private def withScriptedRunner(
      write: DataOutputStream => Unit,
      channels: ArrayBuffer[Channel] = ArrayBuffer.empty)(
      check: (PythonRealTimeSourceRunner, CollectionAccumulator[Array[Byte]]) => Unit): Unit = {
    val previousContext = TaskContext.get()
    val earlierThreads = Thread.getAllStackTraces.keySet().asScala.toSet
    val fixtureMonitors = ArrayBuffer.empty[Thread]
    var context: org.apache.spark.TaskContextImpl = null
    var runner: PythonRealTimeSourceRunner = null
    var factory: PythonWorkerFactory = null
    var worker: PythonWorker = null
    var contextInstalled = false
    var workerCreated = false
    var failure: Throwable = null
    def cleanup(action: => Unit): Unit = {
      try action catch {
        case error: Throwable =>
          if (failure == null) failure = error else if (failure ne error) {
            failure.addSuppressed(error)
          }
      }
    }
    try {
      val server = ServerSocketChannel.open()
      channels += server
      server.bind(new InetSocketAddress("127.0.0.1", 0))
      val channel = SocketChannel.open(server.getLocalAddress)
      channels += channel
      val peer = server.accept()
      channels += peer
      context = TaskContext.empty()
      val accumulator = new CollectionAccumulator[Array[Byte]]
      val function = SimplePythonFunction(Seq.empty, new HashMap[String, String],
        new ArrayList[String], "unused", "3.12", new ArrayList, accumulator)
      // Socket exchanges are real; process launch and factory shutdown are mocked.
      // The fixture closes its real channels after stopping the runner.
      factory = mock(classOf[PythonWorkerFactory])
      worker = PythonWorker(channel)
      when(factory.createSimpleWorker(blockingMode = true)).thenAnswer { _ =>
        workerCreated = true
        (worker, None)
      }
      contextInstalled = true
      TaskContext.setTaskContext(context)
      runner = new PythonRealTimeSourceRunner(
        function, schema, 100, Array.emptyByteArray, 0, None, Map.empty, 0L) {
        override private[streaming] def createWorkerFactory(): PythonWorkerFactory = factory

        override def init(): Unit = {
          try super.init() finally cleanup {
            // Capture identities before the caller can stop an initialized runner.
            val monitors = Thread.getAllStackTraces.keySet().asScala.filter { thread =>
              !earlierThreads.contains(thread) && !fixtureMonitors.contains(thread) &&
                thread.getName == "Python real-time source worker monitor for partition 0"
            }
            fixtureMonitors ++= monitors
            scriptedMonitors ++= monitors
          }
        }
      }
      val output = new DataOutputStream(Channels.newOutputStream(peer))
      write(output)
      output.flush()
      peer.shutdownOutput()
      check(runner, accumulator)
    } catch {
      case error: Throwable =>
        if (failure != null && (failure ne error)) error.addSuppressed(failure)
        failure = error
    } finally {
      if (workerCreated) cleanup {
        assert(fixtureMonitors.size == 1,
          s"Expected one fixture monitor, got ${fixtureMonitors.size}")
      }
      if (runner != null) cleanup(runner.stop())
      if (context != null) cleanup(context.markTaskCompleted(None))
      if (contextInstalled) cleanup {
        if (previousContext == null) TaskContext.unset()
        else TaskContext.setTaskContext(previousContext)
      }
      channels.reverseIterator.foreach(channel => cleanup(channel.close()))
      if (workerCreated) {
        cleanup(verify(factory).stopWorker(worker))
        cleanup(verify(factory).stop())
      }
    }
    if (failure != null) throw failure
  }

  test("RTM protocol error: fixture preserves pre-init failures and releases every channel") {
    sc = new SparkContext(new SparkConf().setMaster("local[1]")
      .setAppName("RTM protocol fixture cleanup").set("spark.ui.enabled", "false"))
    Seq(false, true).foreach { failCompletion =>
      val channels = ArrayBuffer.empty[Channel]
      val previousContext = TaskContext.get()
      val original = new IOException("scripted writer failed before init")
      val error = intercept[IOException] {
        withScriptedRunner({ _ =>
          if (failCompletion) {
            TaskContext.get().addTaskCompletionListener[Unit] { _ =>
              throw new IOException("injected completion failure")
            }
          }
          throw original
        }, channels) { (_, _) => fail("Writer failure must prevent initialization") }
      }
      assert(error eq original)
      assert(channels.size == 3)
      assert(channels.forall(!_.isOpen))
      assert(TaskContext.get() eq previousContext)
      if (failCompletion) {
        assert(error.getSuppressed.exists(_.getMessage.contains("injected completion failure")))
      } else {
        assert(error.getSuppressed.isEmpty)
      }
    }
  }

  test("RTM protocol error: executor initialization uses each reply exactly once") {
    sc = new SparkContext(new SparkConf().setMaster("local[1]")
      .setAppName("RTM protocol initialization").set("spark.ui.enabled", "false"))
    withScriptedRunner { out =>
      out.writeInt(0)
      out.writeInt(0)
      out.writeInt(7)
    } { (runner, _) =>
      runner.init()
      checkProtocolError("poll", "Expected status 0, got 7")(runner.poll(Long.MaxValue))
    }
    Seq("initialize real-time reader", "initialize real-time partition").foreach { action =>
      Seq("malformed", "python", "eof").foreach { reply =>
        withClue(s"$action / $reply: ") {
          withScriptedRunner { out =>
            if (action == "initialize real-time partition") out.writeInt(0)
            reply match {
              case "malformed" => out.writeInt(7)
              case "python" => writePythonError(out)
              case "eof" => out.writeShort(0)
            }
          } { (runner, _) =>
            reply match {
              case "malformed" =>
                checkProtocolError(action, "Expected status 0, got 7")(runner.init())
              case "python" =>
                checkProtocolError(action, "original worker message")(runner.init())
              case "eof" => intercept[EOFException](runner.init())
            }
          }
        }
      }
    }
  }

  test("RTM protocol error: Arrow start is checked by the executor poll path") {
    import PythonStreamingSourceRunner._
    sc = new SparkContext(new SparkConf().setMaster("local[1]")
      .setAppName("RTM protocol Arrow start").set("spark.ui.enabled", "false"))
    Seq("malformed", "accepted", "python", "eof").foreach { reply =>
      withClue(s"$reply: ") {
        withScriptedRunner { out =>
          out.writeInt(0)
          out.writeInt(0)
          out.writeInt(POLL_RESULT)
          val body = new ByteArrayOutputStream()
          val bodyOut = new DataOutputStream(body)
          bodyOut.writeInt(NON_EMPTY_PYARROW_RECORD_BATCHES)
          reply match {
            case "malformed" => bodyOut.writeInt(7)
            case "python" => writePythonError(bodyOut)
            case "eof" => bodyOut.writeShort(0)
            case "accepted" =>
              bodyOut.writeInt(SpecialLengths.START_ARROW_STREAM)
              body.write(arrowStreamBytes(Seq(Seq(8))))
          }
          out.writeInt(POLL_DATA)
          PythonWorkerUtils.writeBytes(body.toByteArray, out)
          if (reply != "eof") {
            out.writeInt(POLL_DATA_END)
            writeSuccessTrailer(out, "3")
            out.writeInt(0)
            out.writeInt(SpecialLengths.END_OF_STREAM)
          }
        } { (runner, _) =>
          runner.init()
          reply match {
            case "malformed" =>
              checkProtocolError("poll", "Expected status -6, got 7") {
                runner.poll(Long.MaxValue)
              }
            case "python" =>
              checkProtocolError("poll", "original worker message")(runner.poll(Long.MaxValue))
            case "eof" => intercept[EOFException](runner.poll(Long.MaxValue))
            case "accepted" =>
              assert(runner.poll(Long.MaxValue).get.getInt(0) == 8)
              assert(runner.poll(Long.MaxValue).isEmpty)
              assert(runner.getOffset().contains("""{"partition":0,"offset":3}"""))
          }
        }
      }
    }
  }

  test("RTM protocol error: stop thread rethrows count and acknowledgment errors then cleans up") {
    sc = new SparkContext(new SparkConf().setMaster("local[1]")
      .setAppName("RTM protocol stop").set("spark.ui.enabled", "false"))
    Seq(0, 1).foreach { updates =>
      withScriptedRunner { out =>
        out.writeInt(0)
        out.writeInt(0)
        out.writeInt(updates)
        if (updates == 1) PythonWorkerUtils.writeBytes(Array[Byte](5, 6), out)
        out.writeInt(SpecialLengths.END_OF_STREAM)
      } { (runner, accumulator) =>
        runner.init()
        runner.stop()
        val expected = if (updates == 1) Seq(Seq[Byte](5, 6)) else Seq.empty
        assert(accumulator.value.asScala.map(_.toSeq).toSeq == expected)
      }
    }
    Seq("close partition", "stop").foreach { action =>
      Seq("malformed", "python", "eof").foreach { reply =>
        withClue(s"$action / $reply: ") {
          withScriptedRunner { out =>
            out.writeInt(0)
            out.writeInt(0)
            if (action == "stop") out.writeInt(0)
            reply match {
              case "malformed" => out.writeInt(if (action == "stop") 7 else -7)
              case "python" => writePythonError(out)
              case "eof" => out.writeShort(0)
            }
          } { (runner, _) =>
            runner.init()
            reply match {
              case "malformed" =>
                val message = if (action == "stop") "Expected status -4, got 7" else {
                  "Expected nonnegative accumulator-update count (>= 0), got -7"
                }
                checkProtocolError(action, message)(runner.stop())
              case "python" =>
                checkProtocolError(action, "original worker message")(runner.stop())
              case "eof" => intercept[EOFException](runner.stop())
            }
          }
        }
      }
    }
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
