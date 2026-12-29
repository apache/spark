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

import java.io.File
import java.net.SocketTimeoutException
import java.nio.file.{Files, NoSuchFileException}

import scala.collection.mutable
// scalastyle:off executioncontextglobal
import scala.concurrent.ExecutionContext.Implicits.global
// scalastyle:on executioncontextglobal
import scala.concurrent.Future
import scala.concurrent.duration._

import org.apache.spark.SharedSparkContext
import org.apache.spark.SparkException
import org.apache.spark.SparkFunSuite
import org.apache.spark.util.{ThreadUtils, Utils}

// Tests for PythonWorkerFactory.
class PythonWorkerFactorySuite extends SparkFunSuite with SharedSparkContext {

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

  test("an idle worker whose channel is closed is discarded instead of reused") {
    val factory = new PythonWorkerFactory("python3", "pyspark.worker", Map.empty, true)
    // The processes of both workers are alive.
    val aliveHandle = new PythonWorkerHandle {
      override def isAlive(): Boolean = true
      override def destroy(): Boolean = true
      override def terminationDiagnostics(): Option[String] = None
    }
    // The pipelined Python UDF path leaves the channels in blocking mode. An interrupt of its
    // writer thread during a write closes the channel of a worker that may already be idle.
    val workers = Seq.fill(2) {
      val channel = java.nio.channels.SocketChannel.open()
      channel.configureBlocking(true)
      PythonWorker(channel)
    }
    val Seq(closedWorker, openWorker) = workers
    try {
      factory.synchronized {
        workers.foreach(factory.daemonWorkers.put(_, aliveHandle))
      }
      workers.foreach(factory.releaseWorker)
      closedWorker.channel.close()

      // Reusing the closed worker would fail with a ClosedChannelException.
      val (worker, handle) = factory.create()
      assert(worker eq openWorker)
      assert(handle.contains(aliveHandle))
      assert(!worker.channel.isBlocking)
      assert(factory.idleWorkers.isEmpty)
    } finally {
      workers.foreach(factory.stopWorker)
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
