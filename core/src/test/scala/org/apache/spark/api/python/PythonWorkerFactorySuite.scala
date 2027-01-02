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
import java.util.UUID

import scala.collection.mutable
// scalastyle:off executioncontextglobal
import scala.concurrent.ExecutionContext.Implicits.global
// scalastyle:on executioncontextglobal
import scala.concurrent.Future
import scala.concurrent.duration._
import scala.sys.process.Process
import scala.util.Try

import org.scalatest.concurrent.Eventually.{eventually, interval, timeout}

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

  // SPARK-61998: the Python worker factories of a session that has ended.

  private val pythonExec = sys.env.getOrElse("PYSPARK_PYTHON", "python3")
  private val workerModule = "pyspark.worker"
  private val daemonModule = PythonWorkerFactory.defaultDaemonModule

  // PySpark's sources, as the workers of these tests run without a build of pyspark.zip.
  private lazy val pysparkPath = {
    val sparkHome = sys.props.getOrElse("spark.test.home", sys.env("SPARK_HOME"))
    Seq(Seq(sparkHome, "python", "lib", PythonUtils.PY4J_ZIP_NAME), Seq(sparkHome, "python"))
      .map(_.mkString(File.separator)).mkString(File.pathSeparator)
  }

  private lazy val isPySparkAvailable = Try {
    Process(Seq(pythonExec, "-c", "import pyspark"), None, "PYTHONPATH" -> pysparkPath).!!
    true
  }.getOrElse(false)

  private def sessionEnvVars(uuid: String): Map[String, String] =
    Map(
      "SPARK_JOB_ARTIFACT_UUID" -> uuid,
      "PYTHONPATH" -> pysparkPath,
      // As the Python runners set it, without which pyspark.worker does not start.
      "SPARK_PYTHON_RUNTIME" -> "PYTHON_WORKER")

  /** A test that starts Python workers, so it needs a Python that can import PySpark. */
  private def testWithPySpark(name: String)(body: => Unit): Unit = test(name) {
    assume(isPySparkAvailable, s"$pythonExec cannot import pyspark")
    body
  }

  private def createWorker(uuid: String, useDaemon: Boolean = true): PythonWorker =
    createWorkerAndHandle(uuid, useDaemon)._1

  private def createWorkerAndHandle(
      uuid: String,
      useDaemon: Boolean = true): (PythonWorker, PythonWorkerHandle) = {
    // The factory does not use the daemon on Windows.
    assume(!useDaemon || !Utils.isWindows, "the Python daemon is not used on Windows")
    val (worker, handle) = sc.env.createPythonWorker(
      pythonExec, workerModule, daemonModule, sessionEnvVars(uuid), useDaemon)
    (worker, handle.get)
  }

  private def releaseWorker(uuid: String, worker: PythonWorker): Unit =
    sc.env.releasePythonWorker(pythonExec, workerModule, daemonModule, sessionEnvVars(uuid), worker)

  private def destroyWorker(uuid: String, worker: PythonWorker): Unit =
    sc.env.destroyPythonWorker(pythonExec, workerModule, daemonModule, sessionEnvVars(uuid), worker)

  private def closeWorker(uuid: String, worker: PythonWorker): Unit =
    sc.env.closePythonWorker(pythonExec, workerModule, daemonModule, sessionEnvVars(uuid), worker)

  /** The only factory of the session with the given UUID. */
  private def factoryOf(uuid: String): PythonWorkerFactory = {
    val factories = sc.env.pythonWorkerFactories(uuid)
    assert(factories.size === 1)
    factories.head
  }

  /** The daemon that forked the worker with the given handle. */
  private def daemonOf(handle: PythonWorkerHandle): PythonWorkerHandle = handle match {
    case local: LocalPythonWorkerHandle =>
      PythonWorkerHandle.of(ProcessHandle.of(local.pid).get().parent().get().pid()).get
    case other => fail(s"Unexpected worker handle $other")
  }

  /** Asserts that the factory has stopped, and that its monitor thread and `processes` end. */
  private def assertStopped(factory: PythonWorkerFactory, processes: PythonWorkerHandle*): Unit = {
    assert(factory.isStopped)
    eventually(timeout(30.seconds), interval(100.milliseconds)) {
      assert(factory.monitorThreadState === Thread.State.TERMINATED)
      processes.foreach(process => assert(!process.isAlive()))
    }
  }

  testWithPySpark("SPARK-61998: Releasing the workers of a session without a worker in use " +
      "stops its factory") {
    val uuid = UUID.randomUUID().toString
    val (worker, handle) = createWorkerAndHandle(uuid)
    val daemon = daemonOf(handle)
    releaseWorker(uuid, worker)
    val factory = factoryOf(uuid)
    assert(factory.idleWorkers.size === 1)

    sc.env.releasePythonWorkers(uuid)
    assert(sc.env.pythonWorkerFactories(uuid).isEmpty)
    assert(factory.idleWorkers.isEmpty)
    // The idle worker as well as the daemon end.
    assertStopped(factory, daemon, handle)
  }

  Seq[(String, (String, PythonWorker) => Unit)](
    "released" -> releaseWorker,
    "destroyed" -> destroyWorker,
    "closed" -> closeWorker).foreach { case (howReturned, giveBack) =>
    testWithPySpark(
        s"SPARK-61998: A factory with a worker in use stops once the worker is $howReturned") {
      val uuid = UUID.randomUUID().toString
      val (worker, handle) = createWorkerAndHandle(uuid)
      val daemon = daemonOf(handle)
      val factory = factoryOf(uuid)

      sc.env.releasePythonWorkers(uuid)
      // The factory is kept, so that the worker can come back to it.
      assert(sc.env.pythonWorkerFactories(uuid) === Seq(factory))
      assert(!factory.isStopped)
      assert(daemon.isAlive())

      giveBack(uuid, worker)
      assert(sc.env.pythonWorkerFactories(uuid).isEmpty)
      // A worker that comes back to a factory that is to stop is not kept for reuse.
      assert(factory.idleWorkers.isEmpty)
      assertStopped(factory, daemon)
    }
  }

  Seq[(String, (String, PythonWorker) => Unit)](
    "released" -> releaseWorker,
    "destroyed" -> destroyWorker,
    "closed" -> closeWorker).foreach { case (howReturned, giveBack) =>
    testWithPySpark(s"SPARK-61998: A factory with two workers in use stops once both are back, " +
        s"the first $howReturned") {
      val uuid = UUID.randomUUID().toString
      val (first, firstHandle) = createWorkerAndHandle(uuid)
      val (second, secondHandle) = createWorkerAndHandle(uuid)
      val daemon = daemonOf(firstHandle)
      val factory = factoryOf(uuid)
      sc.env.releasePythonWorkers(uuid)

      giveBack(uuid, first)
      // The factory keeps running for the other worker, which its daemon forked.
      assert(sc.env.pythonWorkerFactories(uuid) === Seq(factory))
      assert(!factory.isStopped)
      assert(daemon.isAlive())
      assert(secondHandle.isAlive())
      // The first worker is not kept for reuse.
      assert(!first.channel.isOpen)
      assert(factory.idleWorkers.isEmpty)

      releaseWorker(uuid, second)
      assert(sc.env.pythonWorkerFactories(uuid).isEmpty)
      assert(!second.channel.isOpen)
      assertStopped(factory, daemon)
    }
  }

  Seq[(String, (String, PythonWorker) => Unit, (String, PythonWorker) => Unit)](
    ("destroyed, then closed", destroyWorker, closeWorker),
    ("closed, then destroyed", closeWorker, destroyWorker)).foreach {
    case (howReturned, giveBack, giveBackAgain) =>
      testWithPySpark("SPARK-61998: A worker that comes back twice leaves its factory running " +
          s"for another worker in use, $howReturned") {
        val uuid = UUID.randomUUID().toString
        val (first, firstHandle) = createWorkerAndHandle(uuid)
        val (second, secondHandle) = createWorkerAndHandle(uuid)
        val daemon = daemonOf(firstHandle)
        val factory = factoryOf(uuid)
        sc.env.releasePythonWorkers(uuid)

        // As when a task that was killed has its worker destroyed and closed.
        giveBack(uuid, first)
        giveBackAgain(uuid, first)
        assert(!first.channel.isOpen)
        assert(sc.env.pythonWorkerFactories(uuid) === Seq(factory))
        assert(!factory.isStopped)
        assert(daemon.isAlive())
        assert(secondHandle.isAlive())

        releaseWorker(uuid, second)
        assert(sc.env.pythonWorkerFactories(uuid).isEmpty)
        assertStopped(factory, daemon)
      }
  }

  testWithPySpark("SPARK-61998: Releasing a session stops all of its factories") {
    val uuid = UUID.randomUUID().toString
    // Two worker environments of the session that differ in another entry.
    val envs = Seq(sessionEnvVars(uuid), sessionEnvVars(uuid) + ("SPARK_TEST_ENTRY" -> "1"))
    envs.foreach { env =>
      val (worker, _) = sc.env.createPythonWorker(
        pythonExec, workerModule, daemonModule, env, useDaemon = true)
      sc.env.releasePythonWorker(pythonExec, workerModule, daemonModule, env, worker)
    }
    val factories = sc.env.pythonWorkerFactories(uuid)
    assert(factories.size === 2)

    sc.env.releasePythonWorkers(uuid)
    assert(sc.env.pythonWorkerFactories(uuid).isEmpty)
    factories.foreach(assertStopped(_))
  }

  testWithPySpark("SPARK-61998: Releasing a session stops the factories that carry its UUID " +
      "only for worker logging") {
    assume(!Utils.isWindows, "the Python daemon is not used on Windows")
    val uuid = UUID.randomUUID().toString
    // As the SQL runners set it with worker logging, for a worker started without the session's
    // artifact state.
    val loggingEnv = sessionEnvVars("default") + ("PYSPARK_SPARK_SESSION_UUID" -> uuid)
    try {
      val (worker, handle) = sc.env.createPythonWorker(
        pythonExec, workerModule, daemonModule, loggingEnv, useDaemon = true)
      val daemon = daemonOf(handle.get)
      sc.env.releasePythonWorker(pythonExec, workerModule, daemonModule, loggingEnv, worker)
      releaseWorker("default", createWorker("default"))
      val factory = factoryOf(uuid)
      // The factory without a session UUID; the session's factory carries "default" as well.
      val defaultFactories = sc.env.pythonWorkerFactories("default").filterNot(_ eq factory)
      assert(defaultFactories.size === 1)
      val defaultFactory = defaultFactories.head

      sc.env.releasePythonWorkers(uuid)
      assert(sc.env.pythonWorkerFactories(uuid).isEmpty)
      assertStopped(factory, daemon)
      assert(factoryOf("default") eq defaultFactory)
      assert(!defaultFactory.isStopped)
    } finally {
      // Leave no factory of the session to the other tests.
      sc.env.releasePythonWorkers(uuid)
    }
  }

  testWithPySpark("SPARK-61998: A factory without the daemon stops once its worker in use is " +
      "closed") {
    val uuid = UUID.randomUUID().toString
    val (worker, handle) = createWorkerAndHandle(uuid, useDaemon = false)
    val factory = factoryOf(uuid)

    sc.env.releasePythonWorkers(uuid)
    assert(sc.env.pythonWorkerFactories(uuid) === Seq(factory))
    assert(!factory.isStopped)
    assert(handle.isAlive())

    closeWorker(uuid, worker)
    assert(sc.env.pythonWorkerFactories(uuid).isEmpty)
    assertStopped(factory, handle)
  }

  testWithPySpark("SPARK-61998: A new worker cancels the requested stop of its factory") {
    // So that the pool keeps both workers, whatever an earlier test set.
    sc.conf.remove("spark.python.factory.idleWorkerMaxPoolSize")
    val uuid = UUID.randomUUID().toString
    val first = createWorker(uuid)
    val factory = factoryOf(uuid)
    sc.env.releasePythonWorkers(uuid)

    val second = createWorker(uuid)
    assert(factoryOf(uuid) eq factory)
    releaseWorker(uuid, first)
    releaseWorker(uuid, second)
    // Both are kept for reuse, and the factory keeps running.
    assert(factory.idleWorkers.size === 2)
    assert(!factory.isStopped)
    assert(sc.env.pythonWorkerFactories(uuid) === Seq(factory))

    sc.env.releasePythonWorkers(uuid)
    assert(sc.env.pythonWorkerFactories(uuid).isEmpty)
    assertStopped(factory)
  }

  testWithPySpark("SPARK-61998: Releasing the workers of a session leaves the factories of the " +
      "others") {
    val (released, kept) = (UUID.randomUUID().toString, UUID.randomUUID().toString)
    Seq(released, kept, "default").foreach { uuid =>
      releaseWorker(uuid, createWorker(uuid))
    }
    val keptFactory = factoryOf(kept)
    val defaultFactory = factoryOf("default")

    sc.env.releasePythonWorkers(released)
    sc.env.releasePythonWorkers("default")
    assert(sc.env.pythonWorkerFactories(released).isEmpty)
    assert(factoryOf(kept) eq keptFactory)
    assert(factoryOf("default") eq defaultFactory)
    assert(!keptFactory.isStopped)
    assert(!defaultFactory.isStopped)

    sc.env.releasePythonWorkers(kept)
    assertStopped(keptFactory)
  }

  test("SPARK-61998: Stopping a factory ends its monitor thread, and stopping it again does " +
      "nothing") {
    val factory = new PythonWorkerFactory(pythonExec, workerModule, Map.empty, true)
    // Once the thread sleeps between its checks of the idle workers.
    eventually(timeout(10.seconds), interval(10.milliseconds)) {
      assert(factory.monitorThreadState === Thread.State.TIMED_WAITING)
    }
    factory.stop()
    // Well within the 10 seconds that the thread sleeps between its checks.
    eventually(timeout(5.seconds), interval(50.milliseconds)) {
      assert(factory.monitorThreadState === Thread.State.TERMINATED)
    }
    factory.stop()
    assert(factory.isStopped)
  }

  test("SPARK-61998: A stopped factory closes a worker that is released instead of keeping it") {
    // As when a task finishes after SparkEnv.stop() stopped the factories: nothing would close
    // a worker kept in the idle pool, as the monitor thread has ended.
    val factory = new PythonWorkerFactory(pythonExec, workerModule, Map.empty, true)
    factory.stop()
    val channel = java.nio.channels.SocketChannel.open()
    try {
      factory.releaseWorker(PythonWorker(channel))
      assert(factory.idleWorkers.isEmpty)
      assert(!channel.isOpen)
    } finally {
      channel.close()
    }
  }

  Seq[(String, (String, PythonWorker) => Unit)](
    "released" -> releaseWorker,
    "destroyed" -> destroyWorker,
    "closed" -> closeWorker).foreach { case (howReturned, giveBack) =>
    testWithPySpark(s"SPARK-61998: Workers $howReturned after their factory stopped are closed") {
      // As after SparkEnv.stop(), which stops the factories while their workers can be in use.
      val uuid = UUID.randomUUID().toString
      val (first, second) = (createWorker(uuid), createWorker(uuid))
      val factory = factoryOf(uuid)
      factory.stop()
      giveBack(uuid, first)
      // The first one makes SparkEnv forget the stopped factory.
      assert(sc.env.pythonWorkerFactories(uuid).isEmpty)
      giveBack(uuid, second)
      assert(!first.channel.isOpen)
      assert(!second.channel.isOpen)
      assert(factory.idleWorkers.isEmpty)
    }
  }
}
