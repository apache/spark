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

package org.apache.spark.api.python

import java.io.{ByteArrayOutputStream, DataInputStream, DataOutputStream, File, PrintStream}
import java.net.SocketTimeoutException
import java.nio.channels.Channels
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, NoSuchFileException}
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import scala.collection.mutable
// scalastyle:off executioncontextglobal
import scala.concurrent.ExecutionContext.Implicits.global
// scalastyle:on executioncontextglobal
import scala.concurrent.Future
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import org.apache.spark.SharedSparkContext
import org.apache.spark.SparkException
import org.apache.spark.SparkFunSuite
import org.apache.spark.util.{ThreadUtils, Utils}

// Tests for PythonWorkerFactory.
class PythonWorkerFactorySuite extends SparkFunSuite with SharedSparkContext {

  Seq("stdout", "stderr").foreach { selected =>
    test(s"RTM output wait includes delayed $selected without holding the factory lock") {
      withOutputGate(selected, 6) { (factory, worker, release, _) =>
        // An exited process is not evidence that the redirect has delivered its tail.
        assert(!factory.awaitSimpleWorkerOutput(worker, System.nanoTime() - 1, () => true))
        val result = new AtomicReference[Either[Throwable, Boolean]]()
        val waiting = new Thread(() => {
          try {
            result.set(Right(factory.awaitSimpleWorkerOutput(worker,
              System.nanoTime() + TimeUnit.SECONDS.toNanos(5), () => true)))
          } catch {
            case error: Throwable => result.set(Left(error))
          }
        })
        waiting.start()
        try {
          ThreadUtils.awaitResult(Future {
            val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
            while (waiting.getState != Thread.State.TIMED_WAITING &&
                waiting.isAlive && System.nanoTime() < deadline) {
              Thread.sleep(1)
            }
            assert(waiting.getState == Thread.State.TIMED_WAITING)
            // Completion must release the factory monitor before joining the redirect.
            factory.synchronized { assert(result.get() == null) }
          }, 5.seconds)
          release.countDown()
          waiting.join(10000L)
          assert(!waiting.isAlive)
          assert(result.get() == Right(true))
        } finally {
          release.countDown()
          waiting.join(10000L)
        }
      }
    }
  }

  test("RTM output wait expiry permits forced cleanup of a delayed stderr reader") {
    withOutputGate("stderr", 6) { (factory, worker, release, _) =>
      val start = System.nanoTime()
      assert(!factory.awaitSimpleWorkerOutput(worker,
        start + TimeUnit.MILLISECONDS.toNanos(100), () => true))
      val elapsed = System.nanoTime() - start
      assert(elapsed >= TimeUnit.MILLISECONDS.toNanos(75))
      assert(elapsed < TimeUnit.SECONDS.toNanos(3))
      assert(release.getCount == 1)
      // Forced cleanup can still take the factory lock after the output wait's deadline passes.
      ThreadUtils.awaitResult(Future { factory.stopWorker(worker) }, 5.seconds)
      release.countDown()
    }
  }

  Seq(4, 5).foreach { arity =>
    test(s"RTM output wait leaves legacy constructor $arity non-opted-in") {
      withOutputGate("stderr", arity) { (factory, worker, release, _) =>
        assert(factory.awaitSimpleWorkerOutput(worker, System.nanoTime() - 1, () => true))
        release.countDown()
      }
    }
  }

  test("RTM output wait observes a flag-only cancellation with a held redirect") {
    withOutputGate("stdout", 6) { (factory, worker, release, _) =>
      assert(!factory.awaitSimpleWorkerOutput(worker,
        System.nanoTime() + TimeUnit.SECONDS.toNanos(10), () => false))
      val active = new AtomicBoolean(true)
      val entered = new CountDownLatch(1)
      val activeChecks = new AtomicInteger()
      val result = new AtomicReference[Either[Throwable, Boolean]]()
      val caller = new Thread(() => {
        try {
          result.set(Right(factory.awaitSimpleWorkerOutput(worker,
            System.nanoTime() + TimeUnit.SECONDS.toNanos(10), () => {
              val observedActive = active.get()
              if (observedActive && activeChecks.incrementAndGet() == 2) {
                assert(release.getCount == 1)
                entered.countDown()
              }
              observedActive
            })))
        } catch {
          case error: Throwable => result.set(Left(error))
        }
      })
      caller.start()
      try {
        assert(entered.await(5, TimeUnit.SECONDS))
        active.set(false)
        caller.join(2000L)
        assert(!caller.isAlive)
        assert(result.get() == Right(false))
        assert(!caller.isInterrupted)
        assert(release.getCount == 1)
      } finally {
        active.set(false)
        release.countDown()
        caller.join(10000L)
      }
    }
  }

  private class OutputRecords {
    private val received = mutable.Map.empty[String, ByteArrayOutputStream]
    private val forwarded = mutable.Map.empty[String, ByteArrayOutputStream]
    val delivered = new CountDownLatch(2)

    private def append(
        buffers: mutable.Map[String, ByteArrayOutputStream],
        stream: String,
        bytes: Array[Byte],
        offset: Int,
        length: Int): Boolean = {
      val buffer = buffers.getOrElseUpdate(stream, new ByteArrayOutputStream())
      val before = completeLines(buffer).count(_ == s"rtm-output-$stream")
      buffer.write(bytes, offset, length)
      before == 0 && completeLines(buffer).contains(s"rtm-output-$stream")
    }

    private def completeLines(buffer: ByteArrayOutputStream): Seq[String] = {
      val text = buffer.toString(StandardCharsets.UTF_8)
      text.take(text.lastIndexOf('\n') + 1).linesIterator.toVector
    }

    def receive(stream: String, bytes: Array[Byte], offset: Int, length: Int): Boolean =
      synchronized { append(received, stream, bytes, offset, length) }

    def forward(stream: String, bytes: Array[Byte], offset: Int, length: Int): Unit =
      synchronized {
        if (append(forwarded, stream, bytes, offset, length)) delivered.countDown()
      }

    def records(stream: String): Seq[String] = synchronized {
      forwarded.get(stream).map(completeLines).getOrElse(Seq.empty)
    }
  }

  test("RTM output wait oracle accepts split records independently for each pipe") {
    val stdout = "rtm-output-stdout\n".getBytes(StandardCharsets.UTF_8)
    val stderr = "rtm-output-stderr\n".getBytes(StandardCharsets.UTF_8)
    for (split <- 1 until stdout.length) {
      val records = new OutputRecords
      assert(!records.receive("stdout", stdout, 0, split))
      records.forward("stdout", stdout, 0, split)
      assert(records.receive("stderr", stderr, 0, stderr.length))
      records.forward("stderr", stderr, 0, stderr.length)
      assert(records.receive("stdout", stdout, split, stdout.length - split))
      records.forward("stdout", stdout, split, stdout.length - split)
      assert(records.delivered.getCount == 0)
      assert(records.records("stdout") == Seq("rtm-output-stdout"))
      assert(records.records("stderr") == Seq("rtm-output-stderr"))
    }
  }

  private def withOwnedFactoryMonitor(factory: PythonWorkerFactory)(body: => Unit): Unit = {
    var monitors = List.empty[Thread]
    def joinMonitors(remaining: List[Thread]): Unit = remaining match {
      case monitor :: rest =>
        Utils.tryWithSafeFinally {
          monitor.join(5000L)
          assert(!monitor.isAlive, "Owned factory monitor did not terminate")
          logInfo(s"RTM fixture terminated monitor identity=${System.identityHashCode(monitor)}")
        } {
          joinMonitors(rest)
        }
      case Nil =>
    }
    Utils.tryWithSafeFinally {
      // The inner monitor retains its factory. Match that object, never a shared thread name.
      Thread.getAllStackTraces.keySet().asScala.foreach { thread =>
        val isMonitor =
          thread.getClass.getName == classOf[PythonWorkerFactory].getName + "$MonitorThread"
        if (isMonitor && thread.getClass.getDeclaredFields.exists { field =>
            if (field.getType == classOf[PythonWorkerFactory]) {
              field.setAccessible(true)
              field.get(thread) eq factory
            } else false
          }) {
          monitors = thread :: monitors
        }
      }
      assert(monitors.size == 1, "Expected exactly one monitor owned by this factory")
      body
    } {
      Utils.tryWithSafeFinally(factory.stop()) {
        monitors.foreach(_.interrupt())
        joinMonitors(monitors)
      }
    }
  }

  private def withOutputGate(selected: String, arity: Int)(
      check: (PythonWorkerFactory, PythonWorker, CountDownLatch,
        OutputRecords) => Unit): Unit = {
    withTempDir { directory =>
      Files.writeString(new File(directory, "rtm_output_probe.py").toPath,
        """import sys
          |from pyspark.serializers import read_int, write_int
          |from pyspark.worker_util import get_sock_file_to_executor
          |with get_sock_file_to_executor(timeout=None) as stream:
          |    read_int(stream)
          |    print("rtm-output-stdout", flush=True)
          |    print("rtm-output-stderr", file=sys.stderr, flush=True)
          |    write_int(1, stream)
          |    stream.flush()
          |""".stripMargin)
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val records = new OutputRecords
      val previous = System.err
      // Redirect chunks can split a line, and stdout/stderr must retain separate oracles.
      val gate = new PrintStream(previous, true, StandardCharsets.UTF_8) {
        override def write(bytes: Array[Byte], offset: Int, length: Int): Unit = {
          val name = Thread.currentThread().getName
          val stream = Seq("stdout", "stderr").find(p => name.startsWith(p + " reader for "))
          stream.foreach { pipe =>
            if (records.receive(pipe, bytes, offset, length) && pipe == selected) {
              entered.countDown()
              assert(release.await(10, TimeUnit.SECONDS))
            }
          }
          previous.write(bytes, offset, length)
          stream.foreach(records.forward(_, bytes, offset, length))
        }
      }
      val environment = Map("PYTHONPATH" -> PythonUtils.mergePythonPaths(
        directory.getCanonicalPath,
        getWorkspaceFilePath("python").toFile.getCanonicalPath,
        getWorkspaceFilePath("python", "lib", PythonUtils.PY4J_ZIP_NAME).toFile.getCanonicalPath),
        "SPARK_PYTHON_RUNTIME" -> "PYTHON_WORKER")
      val python = sys.env.getOrElse("PYSPARK_PYTHON", "python3")
      val factory = arity match {
        case 4 => new PythonWorkerFactory(python, "rtm_output_probe", environment, false)
        case 5 => new PythonWorkerFactory(python, "rtm_output_probe", "pyspark.daemon",
          environment, false)
        case 6 => new PythonWorkerFactory(python, "rtm_output_probe", "pyspark.daemon",
          environment, false, isRealTimeSourceWorker = true)
        case other => throw new IllegalArgumentException(s"Unexpected constructor $other")
      }
      System.setErr(gate)
      try {
        withOwnedFactoryMonitor(factory) {
          val (worker, _) = factory.createSimpleWorker(blockingMode = true)
          val reply = new AtomicReference[Either[Throwable, Int]]()
          val responseThread = new Thread(() => {
            try {
              val response = new DataInputStream(Channels.newInputStream(worker.channel))
              reply.set(Right(response.readInt()))
            } catch {
              case error: Throwable => reply.set(Left(error))
            }
          })
          try {
            val request = new DataOutputStream(Channels.newOutputStream(worker.channel))
            request.writeInt(1)
            request.flush()
            responseThread.start()
            responseThread.join(10000L)
            assert(!responseThread.isAlive, "Probe did not acknowledge within ten seconds")
            reply.get() match {
              case Right(value) => assert(value == 1)
              case Left(error) => throw error
            }
            assert(entered.await(10, TimeUnit.SECONDS))
            check(factory, worker, release, records)
            release.countDown()
            assert(records.delivered.await(10, TimeUnit.SECONDS))
            assert(records.records("stdout") == Seq("rtm-output-stdout"))
            assert(records.records("stderr") == Seq("rtm-output-stderr"))
          } finally {
            release.countDown()
            // Close the channel ourselves so a stalled read is unblocked even if stop throws.
            try worker.stop() finally {
              try factory.stopWorker(worker) finally {
                responseThread.join(10000L)
                assert(!responseThread.isAlive)
              }
            }
          }
        }
      } finally {
        release.countDown()
        System.setErr(previous)
      }
    }
  }

  test("SPARK-62000: No copies are made for an application without Python modules") {
    assert(sc.env.globalPythonModulesDirectory.isEmpty)
  }

  test("SPARK-62000: A failed copy of the application's Python modules leaves no directory") {
    val conf = sc.getConf
    val dir = Utils.createTempDir()
    val module = new File(dir, "copy_ok.py")
    Files.writeString(module.toPath, "value = 'ok'")
    val missing = new File(dir, "copy_missing.py")
    try {
      val localDir = new File(Utils.getLocalDir(conf))
      def copyDirs: Set[String] =
        localDir.listFiles().map(_.getName).filter(_.startsWith("pyfiles")).toSet
      val before = copyDirs
      intercept[NoSuchFileException] {
        PythonWorkerFactory.copyGlobalPythonModules(conf, Seq(module, missing))
      }
      assert(copyDirs === before)
    } finally {
      Utils.deleteRecursively(dir)
    }
  }

  test("createSimpleWorker() fails with a timeout error if worker does not connect back") {
    // It verifies that server side times out in accept(), if the worker does not connect back.
    // E.g. the worker might fail at the beginning before it tries to connect back.

    val workerFactory = new PythonWorkerFactory(
      "python3", "pyspark.testing.non_existing_worker_module", Map.empty, false
    )

    // Create the worker in a separate thread so that if there is a bug where it does not
    // return (accept() used to be blocking), the test doesn't hang for a long time.
    val createFuture = Future {
      val ex = intercept[SparkException] {
        workerFactory.createSimpleWorker(blockingMode = true) // blockingMode doesn't matter.
        // NOTE: This takes 10 seconds (which is the accept timeout in PythonWorkerFactory).
        // That makes this a bit longish test.
      }
      assert(ex.getMessage.contains("Python worker failed to connect back"))
      assert(ex.getCause.isInstanceOf[SocketTimeoutException])
    }

    // Timeout ensures that the test fails in 5 minutes if createSimplerWorker() doesn't return.
    ThreadUtils.awaitReady(createFuture, 5.minutes)
  }

  test("idle worker pool is unbounded when idleWorkerMaxPoolSize is not set") {
    sc.conf.remove("spark.python.factory.idleWorkerMaxPoolSize")

    val factory = new PythonWorkerFactory("python3", "pyspark.worker", Map.empty, true)

    assert(factory.idleWorkers.size === 0)

    val mockWorkers: mutable.Queue[PythonWorker] = mutable.Queue.empty
    try {
      (1 to 3).foreach { _ =>
        val mockChannel = java.nio.channels.SocketChannel.open()
        mockChannel.configureBlocking(false)
        mockWorkers.enqueue(PythonWorker(mockChannel))
      }
      mockWorkers.foreach(factory.releaseWorker)
      assert(factory.idleWorkers.size === 3)

    } finally {
      mockWorkers.foreach(factory.stopWorker)
    }
  }

  test("SPARK-57931: refreshNonBlocking normalizes a blocking channel and opens a selector") {
    // The pipelined Python UDF path switches a borrowed worker's channel to blocking mode
    // and does not restore it, so a worker returned to the idle pool can be left blocking.
    // create() calls refreshNonBlocking() when reusing a pooled worker; it must return the
    // channel to non-blocking mode and re-open the selector, otherwise a later task on the
    // selector path would NPE on a null worker.selector / worker.selectionKey.
    val channel = java.nio.channels.SocketChannel.open()
    try {
      val worker = PythonWorker(channel)

      // Simulate the state the pipelined path leaves behind: a blocking channel whose
      // refresh() opens no selector.
      channel.configureBlocking(true)
      worker.refresh()
      assert(worker.selector === null, "precondition: blocking channel has no selector")
      assert(worker.selectionKey === null)

      // Reuse normalization must restore non-blocking mode with a live selector.
      worker.refreshNonBlocking()
      assert(!worker.channel.isBlocking, "channel should be normalized to non-blocking")
      assert(worker.selector != null, "a non-blocking channel should have a selector")
      assert(worker.selectionKey != null, "a non-blocking channel should have a selection key")

      // refreshNonBlocking on an already non-blocking channel is a no-op for the mode.
      worker.refreshNonBlocking()
      assert(!worker.channel.isBlocking)
      assert(worker.selector != null)
    } finally {
      channel.close()
    }
  }

  test("idle worker pool is bounded when idleWorkerMaxPoolSize is set") {
    sc.conf.set("spark.python.factory.idleWorkerMaxPoolSize", "2")

    val factory = new PythonWorkerFactory("python3", "pyspark.worker", Map.empty, true)

    assert(factory.idleWorkers.size === 0)
    val mockWorkers: mutable.Queue[PythonWorker] = mutable.Queue.empty
    try {
      (1 to 2).foreach { _ =>
        val mockChannel = java.nio.channels.SocketChannel.open()
        mockChannel.configureBlocking(false)
        mockWorkers.enqueue(PythonWorker(mockChannel))
      }
      mockWorkers.foreach(factory.releaseWorker)
      assert(factory.idleWorkers.size === 2)


      val worker3 = {
        val mockChannel = java.nio.channels.SocketChannel.open()
        mockChannel.configureBlocking(false)
        PythonWorker(mockChannel)
      }
      mockWorkers.enqueue(worker3)
      factory.releaseWorker(worker3)
      assert(factory.idleWorkers.size === 2)
    } finally {
      mockWorkers.foreach(factory.stopWorker)
    }
  }
}
