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
import java.util.concurrent.atomic.AtomicReference

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters._

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.ipc.ArrowStreamWriter

import org.apache.spark.{LocalSparkContext, SparkConf, SparkContext, SparkException, SparkFunSuite, TaskContext, TaskContextImpl}
import org.apache.spark.api.python.{PythonWorker, PythonWorkerHandle, PythonWorkerUtils, SimplePythonFunction, SpecialLengths}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.arrow.ArrowWriter
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.util.{CollectionAccumulator, ThreadUtils, Utils}

class PythonRealTimeSourceRunnerSuite extends SparkFunSuite with LocalSparkContext {
  private val schema = StructType.fromDDL("id INT")
  private val scriptedMonitors = ArrayBuffer.empty[Thread]

  private def effectiveDaemon(useDaemon: Boolean): Boolean = useDaemon && !Utils.isWindows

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

  test("RTM runner invalid acknowledgement forces cleanup") {
    val killFailure = new IOException("forced worker cleanup failed")
    val arrowFailure = new IOException("Arrow cleanup failed")
    withStopRunner(
      response = StopResponse(terminalStatus = 99),
      cleanupFailure = Some(killFailure),
      arrowFailure = Some(arrowFailure)) {
      (runner, _, events) =>
        runner.init()
        val error = checkProtocolError("stop", "Expected status -4, got 99")(runner.stop())
        assert(error.getSuppressed.toSeq == Seq(killFailure, arrowFailure))
        assert(events.asScala.toSeq == Seq("stop worker", "close Arrow"))
    }
  }

  Seq("failed", "cancelled").foreach { state =>
    test(s"RTM runner cleans up an already $state task") {
      withStopRunner() {
        (runner, context, events) =>
          runner.init()
          if (state == "failed") context.markTaskFailed(new IOException("task already failed"))
          else context.markInterrupted("already cancelled")
          runner.stop()
          assert(events.asScala.toSeq == Seq("close Arrow", "stop worker"))
      }
    }
  }

  Seq(Seq.empty[Boolean], Seq(false), Seq(true), Seq(false, true), Seq(true, false)).foreach {
    signals =>
      test(s"RTM release requires successful finite consumption - signals=$signals") {
        if (signals == Seq(true)) assume(effectiveDaemon(useDaemon = true))
        withStopRunner() { (runner, _, events) =>
          runner.init()
          runner.stopPolling()
          signals.foreach(runner.onBatchReadCompletion)
          runner.stop()
          runner.stop()
          val expected = if (signals == Seq(true)) "release worker" else "stop worker"
          assert(events.asScala.toSeq == Seq("close Arrow", expected))
        }
      }
  }

  Seq("invalid ACK", "truncated ACK", "negative accumulators", "partial accumulator",
    "end of data").foreach { mode =>
    test(s"RTM unhealthy STOP destroys an otherwise eligible worker - $mode") {
      withStopRunner(response = StopResponse(
        terminalStatus = if (mode == "end of data") SpecialLengths.END_OF_DATA_SECTION else
          if (mode == "invalid ACK") 99 else SpecialLengths.END_OF_STREAM,
        accumulatorCount = if (mode == "negative accumulators") -1 else
          if (mode == "partial accumulator") 1 else 0,
        incompleteAccumulator = mode == "partial accumulator",
        truncateAck = mode == "truncated ACK")) { (runner, _, events) =>
        runner.init()
        runner.stopPolling()
        runner.onBatchReadCompletion(successful = true)
        intercept[Exception](runner.stop())
        assert(events.asScala.count(_ == "stop worker") == 1)
        assert(!events.contains("release worker"))
      }
    }
  }

  test("RTM Arrow cleanup failure denies release and preserves the cleanup error") {
    val original = new IOException("Arrow close failed")
    withStopRunner(arrowFailure = Some(original)) { (runner, _, events) =>
      runner.init()
      runner.stopPolling()
      runner.onBatchReadCompletion(successful = true)
      assert(intercept[IOException](runner.stop()) eq original)
      assert(events.asScala.toSeq == Seq("close Arrow", "stop worker"))
    }
  }

  Seq(false, true).foreach { release =>
    test("RTM throwing terminal API is never followed by the other disposition - " +
        s"release=$release") {
      if (release) assume(effectiveDaemon(useDaemon = true))
      val original = new IOException("terminal API failed")
      withStopRunner(cleanupFailure = if (release) None else Some(original),
        releaseFailure = if (release) Some(original) else None) { (runner, _, events) =>
        runner.init()
        runner.stopPolling()
        runner.onBatchReadCompletion(successful = release)
        assert(intercept[IOException](runner.stop()) eq original)
        runner.stop()
        val expected = if (release) "release worker" else "stop worker"
        assert(events.asScala.toSeq == Seq("close Arrow", expected))
      }
    }
  }

  test("RTM init failure before acquisition keeps the original error and has no disposition") {
    val original = new IOException("acquisition failed")
    withStopRunner(acquisitionHook = () => throw original) { (runner, _, events) =>
      assert(intercept[IOException](runner.init()) eq original)
      runner.stop()
      assert(events.asScala.toSeq == Seq("close Arrow"))
    }
  }

  test("RTM init failure after acquisition destroys once and suppresses cleanup failure") {
    val cleanup = new IOException("init cleanup failed")
    withStopRunner(response = StopResponse(readerInitStatus = 99), cleanupFailure = Some(cleanup)) {
      (runner, _, events) =>
        val error = intercept[SparkException](runner.init())
        assert(error.getCondition == "PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR")
        assert(error.getMessage.contains("Expected status 0, got 99"))
        assert(error.getSuppressed.toSeq == Seq(cleanup))
        runner.stop()
        assert(events.asScala.toSeq == Seq("stop worker", "close Arrow"))
    }
  }

  test("RTM acquisition returned after stop is destroyed without initializing") {
    val acquired = new CountDownLatch(1)
    val proceed = new CountDownLatch(1)
    withStopRunner(acquisitionHook = () => {
      acquired.countDown()
      assert(proceed.await(10, TimeUnit.SECONDS))
    }) { (runner, _, events) =>
      val error = new AtomicReference[Throwable]()
      val initializer = new Thread(() => {
        try runner.init() catch { case failure: Throwable => error.set(failure) }
      })
      initializer.start()
      try {
        assert(acquired.await(10, TimeUnit.SECONDS))
        runner.stop()
      } finally {
        proceed.countDown()
        initializer.join(10000L)
      }
      assert(!initializer.isAlive)
      assert(events.asScala.count(_ == "stop worker") == 1,
        "Worker acquired after stop must be destroyed once")
      assert(error.get().getMessage.contains("stopped during Python worker acquisition"))
      assert(events.asScala.toSeq == Seq("close Arrow", "stop worker"))
    }
  }

  test("RTM monitor loses after release claim and concurrent completion writes no second STOP") {
    assume(effectiveDaemon(useDaemon = true))
    val claimed = new CountDownLatch(1)
    val proceed = new CountDownLatch(1)
    withStopRunner(releaseHook = () => {
      claimed.countDown()
      assert(proceed.await(10, TimeUnit.SECONDS))
    }) { (runner, context, events) =>
      runner.init()
      runner.stopPolling()
      runner.onBatchReadCompletion(successful = true)
      context.addTaskCompletionListener[Unit](_ => runner.stop())
      val failure = new AtomicReference[Throwable]()
      val stopper = new Thread(() => {
        try runner.stop() catch { case error: Throwable => failure.set(error) }
      })
      stopper.start()
      try {
        assert(claimed.await(10, TimeUnit.SECONDS))
        runner.abortWorker()
        runner.stop()
        context.markTaskCompleted(None)
      } finally {
        proceed.countDown()
        stopper.join(10000L)
      }
      assert(!stopper.isAlive && failure.get() == null)
      assert(events.asScala.toSeq == Seq("close Arrow", "release worker"))
    }
  }

  test("RTM monitor destroys a cancelled worker blocked in a poll read") {
    val entered = new CountDownLatch(1)
    withStopRunner(pollStarted = Some(entered)) { (runner, context, events) =>
      runner.init()
      val failure = new AtomicReference[Throwable]()
      val poller = new Thread(() => {
        try runner.poll(System.currentTimeMillis() + 30000L) catch {
          case error: Throwable => failure.set(error)
        }
      })
      poller.start()
      try {
        assert(entered.await(10, TimeUnit.SECONDS))
        context.markInterrupted("cancel blocked poll")
        poller.join(10000L)
        assert(!poller.isAlive && failure.get() != null)
        val original = failure.get()
        assert(intercept[Throwable](runner.poll(Long.MaxValue)) eq original)
        assert(runner.getOffset().isEmpty)
      } finally {
        runner.abortWorker()
        poller.join(10000L)
      }
      runner.stop()
      assert(events.asScala.toSeq == Seq("stop worker", "close Arrow"))
    }
  }

  test("RTM destruction while graceful STOP is in flight cannot subsequently release") {
    val entered = new CountDownLatch(1)
    val proceed = new CountDownLatch(1)
    withStopRunner(stopBarrier = Some((entered, proceed))) { (runner, _, events) =>
      runner.init()
      runner.stopPolling()
      runner.onBatchReadCompletion(successful = true)
      val failure = new AtomicReference[Throwable]()
      val stopper = new Thread(() => {
        try runner.stop() catch { case error: Throwable => failure.set(error) }
      })
      stopper.start()
      try {
        assert(entered.await(10, TimeUnit.SECONDS))
        runner.abortWorker()
      } finally {
        proceed.countDown()
        stopper.join(10000L)
      }
      assert(!stopper.isAlive && failure.get() != null)
      assert(!events.contains("release worker"))
      assert(events.asScala.count(_ == "stop worker") == 1)
    }
  }

  test("RTM STOP timeout destroys exactly once and never releases") {
    val entered = new CountDownLatch(1)
    val proceed = new CountDownLatch(1)
    withStopRunner(stopBarrier = Some((entered, proceed))) { (runner, _, events) =>
      runner.init()
      runner.stopPolling()
      runner.onBatchReadCompletion(successful = true)
      val failure = new AtomicReference[Throwable]()
      val stopper = new Thread(() => {
        try runner.stop() catch { case error: Throwable => failure.set(error) }
      })
      stopper.start()
      try {
        assert(entered.await(10, TimeUnit.SECONDS))
        stopper.join(15000L)
        assert(!stopper.isAlive)
        assert(failure.get().isInstanceOf[java.util.concurrent.TimeoutException])
        assert(events.asScala.toSeq == Seq("stop worker", "close Arrow"))
      } finally {
        proceed.countDown()
        runner.abortWorker()
        stopper.join(10000L)
      }
    }
  }

  test("RTM ten pooled tasks use one factory and complete blocking cycles") {
    import org.apache.spark.SparkEnv
    import org.apache.spark.sql.IntegratedUDFTestUtils.shouldTestPandasUDFs
    import scala.util.Try

    assume(shouldTestPandasUDFs)
    assume(effectiveDaemon(useDaemon = true))
    sc = new SparkContext(new SparkConf().setMaster("local[1]")
      .setAppName("RTM shared factory").set("spark.ui.enabled", "false")
      .set("spark.python.worker.reuse", "true").set("spark.python.use.daemon", "true"))
    val (function, partitions) = PythonRealTimeReuseTest.prepare(1 to 10)
    val marker = java.util.UUID.randomUUID().toString
    val results = partitions.zipWithIndex.map { case (partition, index) =>
      val result = Try(PythonRealTimeReuseTest.run(sc, function, partition, index + 1, marker))
      assert(result.isSuccess, s"Blocking RTM cycle must succeed: $result")
      result.get
    }
    assert(results.forall(result => result.blocking && result.error.isEmpty))
    assert(results.map(_.pid).distinct.size == 1)
    val field = classOf[SparkEnv].getDeclaredFields.find(_.getName == "pythonWorkers").get
    field.setAccessible(true)
    val factories = field.get(SparkEnv.get).asInstanceOf[scala.collection.Map[Any, Any]]
      .filter { case (key, _) =>
        key.asInstanceOf[Product].productElement(3).asInstanceOf[Map[String, String]]
          .get("SPARK_RTM_REUSE_TEST").contains(marker)
      }
    assert(factories.size == 1)
    val factory = factories.values.head.asInstanceOf[AnyRef]
    val monitors = Thread.getAllStackTraces.keySet().asScala.filter { thread =>
      thread.getName.startsWith("Idle Worker Monitor for ") &&
        thread.getClass.getDeclaredFields.exists { outer =>
          outer.setAccessible(true)
          outer.get(thread) eq factory
        }
    }
    assert(monitors.size == 1)
    info(s"RTM key factory entries=${factories.size}, owned monitors=${monitors.size}")
  }

  test("R2 effective SQL diagnostics settings override core fallback before freezing the key") {
    import org.apache.spark.sql.internal.SQLConf
    val faultKey = "spark.sql.execution.pyspark.udf.faulthandler.enabled"
    val intervalKey = "spark.sql.execution.pyspark.udf.tracebackDumpIntervalSeconds"
    val inherited = Map("PYTHON_FAULTHANDLER_DIR" -> "stale",
      "PYTHON_TRACEBACK_DUMP_INTERVAL_SECONDS" -> "999")
    for (enabled <- Seq(false, true); interval <- Seq(0, 3600); overrideSQL <- Seq(false, true)) {
      val settings = new SQLConf
      settings.setConfString("spark.python.worker.faulthandler.enabled", (!enabled).toString)
      settings.setConfString("spark.python.worker.tracebackDumpIntervalSeconds",
        (if (interval == 0) 3600 else 0).toString)
      if (overrideSQL) {
        settings.setConfString(faultKey, enabled.toString)
        settings.setConfString(intervalKey, interval.toString)
      }
      val effectiveEnabled = if (overrideSQL) enabled else !enabled
      val effectiveInterval = if (overrideSQL) interval else if (interval == 0) 3600 else 0
      SQLConf.withExistingConf(settings) {
        withStopRunner(response = StopResponse(inheritedEnvironment = inherited)) {
          (runner, _, _) =>
          runner.init()
          val environment = runner.workerEnvironment
          assert(environment.get("PYTHON_FAULTHANDLER_DIR") ==
            (if (effectiveEnabled) {
              Some(org.apache.spark.api.python.BasePythonRunner.faultHandlerLogDir.toString)
            } else None))
          assert(environment.get("PYTHON_TRACEBACK_DUMP_INTERVAL_SECONDS") ==
            (if (effectiveInterval > 0) Some(effectiveInterval.toString) else None))
          assert(inherited("PYTHON_FAULTHANDLER_DIR") == "stale")
        }
      }
      sc.stop()
      sc = null
    }
  }

  private def diagnosticHandle(read: () => Option[String]): PythonWorkerHandle =
    new PythonWorkerHandle {
      override def isAlive(): Boolean = false
      override def destroy(): Boolean = fail("Diagnostics must not control worker disposition")
      override def terminationDiagnostics(): Option[String] = read()
    }

  test("R2 diagnostic decoder preserves causes and excludes local or terminal failures") {
    import java.nio.channels.ClosedChannelException
    var reads = 0
    val handle = diagnosticHandle(() => { reads += 1; Some("synthetic diagnostic") })
    withStopRunner(response = StopResponse(handle = Some(handle))) { (runner, context, _) =>
      runner.init()
      val original = new EOFException("peer ended")
      val decorated = runner.diagnosticError("poll", original)
      assert(decorated.getMessage.contains("synthetic diagnostic"),
        "Retained handle must supply the non-empty diagnostic")
      assert(decorated.getCause eq original, "Diagnostic must retain original I/O cause")
      assert(reads == 1)
      Seq(new ClosedChannelException, new InterruptedException("local"),
        new RuntimeException("connector")).foreach { error =>
        assert(runner.diagnosticError("poll", error) eq error)
      }
      Thread.currentThread().interrupt()
      try assert(runner.diagnosticError("poll", original) eq original)
      finally Thread.interrupted()
      runner.stopPolling()
      runner.onBatchReadCompletion(successful = true)
      runner.stop()
      assert(runner.diagnosticError("poll", original) eq original)
      context.markTaskFailed(new IOException("failed task"))
      assert(runner.diagnosticError("poll", original) eq original)
      assert(reads == 1, "Local and terminal failures must not decode worker diagnostics")
    }
  }

  Seq("failed", "interrupted").foreach { state =>
    test(s"R2 task teardown excludes diagnostic decoding before terminal claim - $state") {
      var reads = 0
      val handle = diagnosticHandle(() => { reads += 1; Some("must not be read") })
      withStopRunner(response = StopResponse(handle = Some(handle))) { (runner, context, _) =>
        runner.init()
        if (state == "failed") context.markTaskFailed(new IOException("task failed"))
        else context.markInterrupted("task interrupted")
        val original = new EOFException("teardown EOF")
        assert(runner.diagnosticError("poll", original) eq original)
        assert(reads == 0)
      }
    }
  }

  test("R2 empty or throwing decoder preserves original error identity") {
    val lookupFailure = new IOException("diagnostic lookup failed")
    Seq((None, false), (Some(diagnosticHandle(() => None)), false),
      (Some(diagnosticHandle(() => throw lookupFailure)), true)).foreach { case (handle, fails) =>
      withStopRunner(response = StopResponse(handle = handle)) { (runner, _, _) =>
        runner.init()
        val original = new EOFException("peer ended")
        assert(runner.diagnosticError("poll", original) eq original,
          "A diagnostic failure must not replace the primary I/O error")
        assert(original.getSuppressed.toSeq == (if (fails) Seq(lookupFailure) else Seq.empty))
      }
      sc.stop()
      sc = null
    }
  }

  test("R2 init and poll peer EOF decode once before abort or sticky failure") {
    sc = new SparkContext(new SparkConf().setMaster("local[1]")
      .setAppName("RTM diagnostic boundaries").set("spark.ui.enabled", "false"))
    Seq(false, true).foreach { initialized =>
      var reads = 0
      val handle = diagnosticHandle(() => { reads += 1; Some("synthetic peer EOF") })
      withScriptedRunner({ output =>
        if (initialized) { output.writeInt(0); output.writeInt(0) }
      }, handle = Some(handle)) { (runner, _) =>
        if (initialized) runner.init()
        val error = intercept[SparkException] {
          if (initialized) runner.poll(System.currentTimeMillis() + 10000) else runner.init()
        }
        assert(error.getCause.isInstanceOf[EOFException])
        assert(error.getMessage.contains("synthetic peer EOF"))
        if (initialized) {
          assert(intercept[SparkException] {
            runner.poll(System.currentTimeMillis() + 10000)
          } eq error, "Repeated poll must rethrow the same canonical diagnostic failure")
        }
        assert(reads == 1)
        runner.stop()
        assert(reads == 1)
      }
    }
  }

  test("R2 STOP peer EOF decodes before one destroy without release") {
    var reads = 0
    val handle = diagnosticHandle(() => { reads += 1; Some("synthetic STOP EOF") })
    withStopRunner(response = StopResponse(truncateAck = true, handle = Some(handle))) {
      (runner, _, events) =>
        runner.init()
        runner.stopPolling()
        runner.onBatchReadCompletion(successful = true)
        val error = intercept[SparkException](runner.stop())
        assert(error.getCause.isInstanceOf[EOFException])
        assert(error.getMessage.contains("synthetic STOP EOF"))
        assert(reads == 1)
        assert(events.asScala.toSeq == Seq("stop worker", "close Arrow"))
        runner.stop()
        assert(reads == 1)
    }
  }

  private case class StopResponse(
      terminalStatus: Int = SpecialLengths.END_OF_STREAM,
      accumulatorCount: Int = 0,
      incompleteAccumulator: Boolean = false,
      truncateAck: Boolean = false,
      readerInitStatus: Int = 0,
      handle: Option[PythonWorkerHandle] = None,
      inheritedEnvironment: Map[String, String] = Map.empty)

  private def withStopRunner(
      response: StopResponse = StopResponse(),
      cleanupFailure: Option[Throwable] = None,
      arrowFailure: Option[Throwable] = None,
      releaseFailure: Option[Throwable] = None,
      acquisitionHook: () => Unit = () => (),
      releaseHook: () => Unit = () => (),
      pollStarted: Option[CountDownLatch] = None,
      stopBarrier: Option[(CountDownLatch, CountDownLatch)] = None)(
      check: (PythonRealTimeSourceRunner, TaskContextImpl,
        ConcurrentLinkedQueue[String]) => Unit): Unit = {
    import response._

    sc = new SparkContext(new SparkConf().setMaster("local[1]")
      .setAppName("RTM stop control").set("spark.ui.enabled", "false")
      .set("spark.python.worker.reuse", "true").set("spark.python.use.daemon", "true")
      .set("spark.python.task.killTimeout", "0ms"))
    val previousContext = TaskContext.get()
    val previousThreads = Thread.getAllStackTraces.keySet().asScala.toSet
    val channels = ArrayBuffer.empty[Channel]
    val context = TaskContext.empty()
    val events = new ConcurrentLinkedQueue[String]()
    var runner: PythonRealTimeSourceRunner = null
    var worker: PythonWorker = null
    var acquired = false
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
      val function = SimplePythonFunction(Seq.empty,
        new HashMap[String, String](inheritedEnvironment.asJava),
        new ArrayList[String], "unused", "3.12", new ArrayList,
        new CollectionAccumulator[Array[Byte]])
      TaskContext.setTaskContext(context)
      runner = new PythonRealTimeSourceRunner(
        function, schema, 100, Array.emptyByteArray, 0, None, inheritedEnvironment, 0L) {
        // Only acquisition/disposition are substituted; runner protocol and ownership are real.
        override private[streaming] def acquireWorker(
            environment: Map[String, String]): (PythonWorker, Option[PythonWorkerHandle]) = {
          acquisitionHook()
          acquired = true
          (worker, handle)
        }
        override private[streaming] def releaseWorker(pythonWorker: PythonWorker): Unit = {
          events.add("release worker")
          releaseHook()
          releaseFailure.foreach(error => throw error)
        }
        override private[streaming] def destroyWorker(pythonWorker: PythonWorker): Unit = {
          events.add("stop worker")
          pythonWorker.stop()
          cleanupFailure.foreach(error => throw error)
        }
        override private[streaming] def closeArrowResources(): Unit = {
          super.closeArrowResources()
          events.add("close Arrow")
          arrowFailure.foreach(error => throw error)
        }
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
          output.writeInt(readerInitStatus)
          output.flush()
          assert(input.readInt() ==
            PythonStreamingSourceRunner.INITIALIZE_REAL_TIME_PARTITION_FUNC_ID)
          assert(PythonWorkerUtils.readBytes(input).isEmpty)
          output.writeInt(0)
          output.flush()
          val command = input.readInt()
          if (command == PythonStreamingSourceRunner.POLL_FUNC_ID && pollStarted.nonEmpty) {
            assert(input.readLong() > 0L)
            pollStarted.get.countDown()
            assert(input.read() == -1)
          } else {
            assert(command == PythonStreamingSourceRunner.STOP_FUNC_ID)
            assert(input.readInt() == SpecialLengths.END_OF_STREAM)
            stopBarrier.foreach { case (entered, proceed) =>
              entered.countDown()
              assert(proceed.await(20, TimeUnit.SECONDS))
            }
            output.writeInt(accumulatorCount)
            if (incompleteAccumulator) {
              output.writeInt(20)
              output.write(Array[Byte](1, 2))
            } else if (!truncateAck) {
              output.writeInt(terminalStatus)
            }
            output.flush()
            if (!truncateAck && !incompleteAccumulator) {
              assert(input.read() == -1, "A second STOP was written")
            }
          }
        } catch {
          case _: IOException if !acquired || context.isInterrupted() ||
              events.contains("stop worker") || events.contains("release worker") => ()
          case error: Throwable => peerFailure.set(error)
        } finally {
          // End the runner's read even if the peer rejected an initialization frame.
          try peer.shutdownOutput() catch { case _: IOException => () }
        }
      }, "RTM stop scripted peer")
      peerThread.start()
      check(runner, context, events)
      assert(function.envVars.asScala.toMap == inheritedEnvironment)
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
      if (worker != null) {
        cleanup(assert(events.asScala.count(event =>
          event == "stop worker" || event == "release worker") == (if (acquired) 1 else 0)))
        cleanup(assert(events.asScala.count(_ == "close Arrow") == 1))
        cleanup(assert(!worker.channel.isOpen))
      }
    }
    if (failure != null) throw failure
  }

  test("RTM stop uses an expired deadline without an unbounded join") {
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

  test("Arrow frames reject unknown frame codes") {
    import PythonStreamingSourceRunner._
    val output = new ByteArrayOutputStream()
    val dataOut = new DataOutputStream(output)
    dataOut.writeInt(POLL_DATA)
    PythonWorkerUtils.writeBytes(Array[Byte](1), dataOut)
    dataOut.writeInt(99)
    val input = new PythonRealTimeArrowInput(
      new DataInputStream(new ByteArrayInputStream(output.toByteArray)))
    assert(input.read() == 1)
    val error = intercept[SparkException](input.read())
    assert(error.getMessage.contains("Unknown real-time Arrow frame 99"))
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

  private def checkProtocolError(action: String, message: String)(read: => Any): SparkException = {
    val error = intercept[SparkException](read)
    assert(error.getCondition == "PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR")
    assert(error.getMessageParameters.asScala.toMap == Map("action" -> action, "msg" -> message))
    error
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
      channels: ArrayBuffer[Channel] = ArrayBuffer.empty,
      handle: Option[PythonWorkerHandle] = None)(
      check: (PythonRealTimeSourceRunner, CollectionAccumulator[Array[Byte]]) => Unit): Unit = {
    val previousContext = TaskContext.get()
    val earlierThreads = Thread.getAllStackTraces.keySet().asScala.toSet
    val fixtureMonitors = ArrayBuffer.empty[Thread]
    var context: org.apache.spark.TaskContextImpl = null
    var runner: PythonRealTimeSourceRunner = null
    var worker: PythonWorker = null
    var contextInstalled = false
    var workerCreated = false
    var peerThread: Thread = null
    val peerFailure = new AtomicReference[Throwable]()
    var destroys = 0
    var releases = 0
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
      // Socket exchanges and ownership are real; the seam substitutes process launch only.
      worker = PythonWorker(channel)
      contextInstalled = true
      TaskContext.setTaskContext(context)
      runner = new PythonRealTimeSourceRunner(
        function, schema, 100, Array.emptyByteArray, 0, None, Map.empty, 0L) {
        override private[streaming] def acquireWorker(
            environment: Map[String, String]): (PythonWorker, Option[PythonWorkerHandle]) = {
          workerCreated = true
          (worker, handle)
        }
        override private[streaming] def releaseWorker(pythonWorker: PythonWorker): Unit = {
          releases += 1
        }
        override private[streaming] def destroyWorker(pythonWorker: PythonWorker): Unit = {
          destroys += 1
          assert(destroys == 1)
          pythonWorker.stop()
        }

      }
      // Build replies synchronously so writer failures still precede initialization.
      val replies = new ByteArrayOutputStream()
      val output = new DataOutputStream(replies)
      write(output)
      output.flush()
      peer.socket().setSoTimeout(5000)
      peerThread = new Thread(() => {
        try {
          // Initialization writes only after starting its monitor. Hold the reply until that
          // monitor is retained: an init failure can then terminate it before init() returns.
          assert(peer.socket().getInputStream.read() != -1)
          val monitors = Thread.getAllStackTraces.keySet().asScala.filter { thread =>
            !earlierThreads.contains(thread) &&
              thread.getName == "Python real-time source worker monitor for partition 0"
          }
          assert(monitors.size == 1, s"Expected one fixture monitor, got ${monitors.size}")
          fixtureMonitors ++= monitors
          scriptedMonitors ++= monitors
          val response = new DataOutputStream(Channels.newOutputStream(peer))
          response.write(replies.toByteArray)
          response.flush()
        } catch {
          case error: Throwable => peerFailure.set(error)
        } finally {
          try peer.shutdownOutput() catch { case _: IOException => () }
        }
      }, "RTM scripted initialization reply")
      peerThread.start()
      check(runner, accumulator)
    } catch {
      case error: Throwable =>
        if (failure != null && (failure ne error)) error.addSuppressed(failure)
        failure = error
    } finally {
      if (runner != null) cleanup(runner.stop())
      if (context != null) cleanup(context.markTaskCompleted(None))
      if (contextInstalled) cleanup {
        if (previousContext == null) TaskContext.unset()
        else TaskContext.setTaskContext(previousContext)
      }
      channels.reverseIterator.foreach(channel => cleanup(channel.close()))
      if (peerThread != null) cleanup {
        peerThread.join(5000L)
        assert(!peerThread.isAlive)
        Option(peerFailure.get()).foreach(throw _)
      }
      if (workerCreated) cleanup {
        assert(fixtureMonitors.size == 1,
          s"Expected one fixture monitor, got ${fixtureMonitors.size}")
      }
      if (workerCreated) cleanup {
        assert(destroys == 1 && releases == 0,
          "An unhealthy scripted worker must be destroyed once without release")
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

  test("RTM pending Arrow data cannot become reusable when Arrow cleanup clears it") {
    import PythonStreamingSourceRunner._
    sc = new SparkContext(new SparkConf().setMaster("local[1]")
      .setAppName("RTM pending response").set("spark.ui.enabled", "false")
      .set("spark.python.worker.reuse", "true").set("spark.python.use.daemon", "true"))
    withScriptedRunner { out =>
      out.writeInt(0)
      out.writeInt(0)
      out.writeInt(POLL_RESULT)
      val body = new ByteArrayOutputStream()
      val bodyOut = new DataOutputStream(body)
      bodyOut.writeInt(NON_EMPTY_PYARROW_RECORD_BATCHES)
      bodyOut.writeInt(SpecialLengths.START_ARROW_STREAM)
      body.write(arrowStreamBytes(Seq(Seq(8, 9))))
      out.writeInt(POLL_DATA)
      PythonWorkerUtils.writeBytes(body.toByteArray, out)
      out.writeInt(POLL_DATA_END)
      writeSuccessTrailer(out, "3")
    } { (runner, _) =>
      runner.init()
      assert(runner.poll(Long.MaxValue).get.getInt(0) == 8)
      assert(runner.hasPendingRecords)
      runner.stopPolling()
      runner.onBatchReadCompletion(successful = true)
      runner.stop()
      assert(runner.getOffset().isEmpty)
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
