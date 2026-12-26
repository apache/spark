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

import java.io.{DataInputStream, DataOutputStream, EOFException, File, InputStream}
import java.net.{InetAddress, InetSocketAddress, SocketException, StandardProtocolFamily, UnixDomainSocketAddress}
import java.net.SocketTimeoutException
import java.nio.channels._
import java.nio.file.Files
import java.util.{Arrays, Locale}
import java.util.UUID
import java.util.concurrent.TimeUnit
import javax.annotation.concurrent.GuardedBy

import scala.collection.mutable
import scala.jdk.CollectionConverters._

import org.apache.spark._
import org.apache.spark.errors.SparkCoreErrors
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys._
import org.apache.spark.internal.config.{JARS, SUBMIT_PYTHON_FILES}
import org.apache.spark.internal.config.Python.{PYTHON_FACTORY_IDLE_WORKER_MAX_POOL_SIZE, PYTHON_ISOLATED_SESSION_GLOBAL_PY_FILES_ENABLED}
import org.apache.spark.security.SocketAuthHelper
import org.apache.spark.util.{RedirectThread, Utils}

case class PythonWorker(channel: SocketChannel) {

  private[this] var selectorOpt: Option[Selector] = None
  private[this] var selectionKeyOpt: Option[SelectionKey] = None

  def selector: Selector = selectorOpt.orNull
  def selectionKey: SelectionKey = selectionKeyOpt.orNull

  private def closeSelector(): Unit = {
    selectionKeyOpt.foreach(_.cancel())
    selectorOpt.foreach(_.close())
  }

  def refresh(): this.type = synchronized {
    closeSelector()
    if (channel.isBlocking) {
      selectorOpt = None
      selectionKeyOpt = None
    } else {
      val selector = Selector.open()
      selectorOpt = Some(selector)
      selectionKeyOpt =
        Some(channel.register(selector, SelectionKey.OP_READ | SelectionKey.OP_WRITE))
    }
    this
  }

  /**
   * Normalizes the channel to non-blocking mode and then refreshes. Used when a worker is
   * taken from the idle pool: the pipelined Python UDF path (SPARK-56642) may have switched
   * the channel to blocking mode without restoring it, and refresh() only opens a selector
   * for a non-blocking channel. Restoring non-blocking mode here keeps the invariant that a
   * pooled daemon worker is handed out non-blocking, so selector-path code does not hit a
   * null selector / selectionKey (SPARK-57931).
   */
  def refreshNonBlocking(): this.type = synchronized {
    if (channel.isBlocking) {
      channel.configureBlocking(false)
    }
    refresh()
  }

  def stop(): Unit = synchronized {
    closeSelector()
    Option(channel).foreach(_.close())
  }
}

private[spark] class PythonWorkerFactory(
    pythonExec: String,
    workerModule: String,
    daemonModule: String,
    envVars: Map[String, String],
    val useDaemonEnabled: Boolean)
  extends Logging { self =>

  def this(
      pythonExec: String,
      workerModule: String,
      envVars: Map[String, String],
      useDaemonEnabled: Boolean) =
    this(pythonExec, workerModule, PythonWorkerFactory.defaultDaemonModule,
      envVars, useDaemonEnabled)

  import PythonWorkerFactory._

  // Because forking processes from Java is expensive, we prefer to launch a single Python daemon,
  // pyspark/daemon.py (by default) and tell it to fork new workers for our tasks. This daemon
  // currently only works on UNIX-based systems now because it uses signals for child management,
  // so we can also fall back to launching workers, pyspark/worker.py (by default) directly.
  private val useDaemon = {
    // This flag is ignored on Windows as it's unable to fork.
    !Utils.isWindows && useDaemonEnabled
  }

  private val conf = SparkEnv.get.conf
  private val authHelper = new SocketAuthHelper(conf)
  private val isUnixDomainSock = authHelper.isUnixDomainSock

  // The factory carries everything faulthandler-related through envVars (which is how it reaches
  // the worker process): PYTHON_FAULTHANDLER_DIR is set by the runner iff faulthandler should be
  // surfaced for this worker, so a worker handle created here binds that directory (None = off).
  private val faultHandlerLogDir: Option[File] =
    envVars.get("PYTHON_FAULTHANDLER_DIR").map(new File(_))

  @GuardedBy("self")
  private var daemon: Process = null
  val daemonHost = InetAddress.getLoopbackAddress()
  @GuardedBy("self")
  private var daemonPort: Int = 0
  @GuardedBy("self")
  private val daemonWorkers = new mutable.WeakHashMap[PythonWorker, PythonWorkerHandle]()
  @GuardedBy("self")
  private var daemonSockPath: String = _
  @GuardedBy("self")
  // Visible for testing
  private[spark] val idleWorkers = new mutable.Queue[PythonWorker]()
  @GuardedBy("self")
  private val maxIdleWorkerPoolSize =
    conf.get(PYTHON_FACTORY_IDLE_WORKER_MAX_POOL_SIZE)
  @GuardedBy("self")
  private var lastActivityNs = 0L

  /**
   * SPARK-61998: The workers that [[create]] handed out and that have not come back through
   * [[releaseWorker]], [[stopWorker]] or [[closeWorker]] yet. A factory that is asked to stop
   * while some are in use stops when the last of them comes back, see [[stopWhenUnused]].
   */
  @GuardedBy("self")
  private val workersInUse = new mutable.HashSet[PythonWorker]()
  // Whether the factory stops when no worker is in use any more.
  @GuardedBy("self")
  private var stopRequested = false
  // Written under `self`, read without it by the monitor thread and `isStopped`.
  @volatile private var stopped = false

  private val pythonPath = PythonUtils.mergePythonPaths(
    PythonUtils.sparkPythonPath,
    envVars.getOrElse("PYTHONPATH", ""),
    sys.env.getOrElse("PYTHONPATH", ""))

  // Before the monitor thread starts, because it can fail.
  private val globalPythonPath = globalPythonFilesPath

  private val monitorThread = new MonitorThread()
  monitorThread.start()

  @GuardedBy("self")
  private val simpleWorkers = new mutable.WeakHashMap[PythonWorker, Process]()

  /**
   * SPARK-62000: The Python path of the Python files that the application was started with, for
   * the workers of a session with artifact isolation, like the global JARs that the class loader
   * of such a session inherits (SPARK-51537). The workers get it in `SPARK_GLOBAL_PYTHON_PATH`
   * and add it when they set up the files of a task. They add the session's folder and archives
   * after it, each in front of the entries already added, so the session's own files come first.
   * It is not on the PYTHONPATH that the workers start with, so a file named like a module of the
   * standard library cannot stop them from starting.
   *
   * It takes the copies of these files in the default files directory, so that it works on every
   * host that has them; the core migration guide lists the deployments that do. It adds only the
   * modules and the archives with PySpark's extensions, not the rest of that directory, which
   * PySpark puts on its path. It leaves out a `.jar` that is also a JVM jar of the application
   * (`spark.jars`), which is almost always for the JVM only and would cost each worker the time
   * and memory to read its index. It also leaves out an archive that the PYTHONPATH the workers
   * start with already names, as YARN's does on its executors, so that the workers read it once.
   */
  private def globalPythonFilesPath: String = {
    val jobArtifactUUID = envVars.getOrElse("SPARK_JOB_ARTIFACT_UUID", "default")
    if (jobArtifactUUID == "default" ||
        !conf.get(PYTHON_ISOLATED_SESSION_GLOBAL_PY_FILES_ENABLED)) {
      ""
    } else {
      val files = globalPythonFiles(conf, new File(SparkFiles.getRootDirectory()))
      val startPath = pythonPath.split(File.pathSeparator).map(new File(_))
        .filter(_.isAbsolute).map(_.getCanonicalPath).toSet
      // Such as the jars that --packages resolves for the Spark Connect server.
      val jvmJars = conf.get(JARS).map(fileName).toSet
      val packages = files.filter { file =>
        val name = file.getName.toLowerCase(Locale.ROOT)
        Seq(".zip", ".egg", ".jar").exists(name.endsWith) &&
          !(name.endsWith(".jar") && jvmJars.contains(file.getName)) &&
          !startPath.contains(file.getCanonicalPath)
      }
      // A package is imported from its archive, and a module from a directory, which holds
      // only the modules.
      PythonUtils.mergePythonPaths(
        packages.map(_.getPath) ++ SparkEnv.get.globalPythonModulesDirectory.map(_.getPath): _*)
    }
  }

  /**
   * Hands out a worker, which the caller gives back through [[releaseWorker]], [[stopWorker]] or
   * [[closeWorker]]. A worker given back through [[stopWorker]] or [[closeWorker]] may come back
   * once more through either of them, as when a task that was killed has its worker destroyed and
   * closed in either order, and that only kills or closes it again; a worker released for reuse
   * must not come back. Cancels a requested stop, see [[stopWhenUnused]]. The caller must not call
   * it concurrently with [[stopWhenUnused]], nor with a give-back while a stop is requested, which
   * could stop the factory before the new worker counts as in use; `SparkEnv` makes all of these
   * calls under its lock.
   */
  def create(): (PythonWorker, Option[PythonWorkerHandle]) = {
    val created = createWorker()
    self.synchronized {
      workersInUse += created._1
      stopRequested = false
    }
    created
  }

  private def createWorker(): (PythonWorker, Option[PythonWorkerHandle]) = {
    if (useDaemon) {
      self.synchronized {
        // Pull from idle workers until we get one that is alive, otherwise create a new one.
        while (idleWorkers.nonEmpty) {
          val worker = idleWorkers.dequeue()
          daemonWorkers.get(worker).foreach { workerHandle =>
            if (workerHandle.isAlive()) {
              try {
                // A daemon worker is always handed out in non-blocking mode (see
                // createWorker below). The pipelined Python UDF path temporarily switches
                // the channel to blocking mode and does not restore it, so normalize here
                // before reuse; otherwise refresh() would not open a selector and the next
                // task on the selector path would NPE on worker.selector (SPARK-57931).
                return (worker.refreshNonBlocking(), Some(workerHandle))
              } catch {
                case _: CancelledKeyException => /* pass */
              }
            }
          }
          logWarning(log"Worker ${MDC(WORKER, worker)} " +
            log"process from idle queue is dead, discarding.")
          killWorker(worker)
        }
      }
      createThroughDaemon()
    } else {
      createSimpleWorker(blockingMode = false)
    }
  }

  /**
   * Connect to a worker launched through pyspark/daemon.py (by default), which forks python
   * processes itself to avoid the high cost of forking from Java. This currently only works
   * on UNIX-based systems.
   */
  private def createThroughDaemon(): (PythonWorker, Option[PythonWorkerHandle]) = {

    def createWorker(): (PythonWorker, Option[PythonWorkerHandle]) = {
      val socketChannel = if (isUnixDomainSock) {
        SocketChannel.open(UnixDomainSocketAddress.of(daemonSockPath))
      } else {
        SocketChannel.open(new InetSocketAddress(daemonHost, daemonPort))
      }

      val serverSelector = Selector.open()
      try {
        val timeOutMs = 60 * 1000
        socketChannel.configureBlocking(false)
        socketChannel.register(serverSelector, SelectionKey.OP_READ)
        if (serverSelector.select(timeOutMs) == 0) {
          throw new SocketTimeoutException(
            s"Timed out while waiting for the Python worker to connect back after $timeOutMs ms"
          )
        }
      } finally {
        serverSelector.close()
      }
      socketChannel.configureBlocking(true)

      // These calls are blocking.
      val pid = new DataInputStream(Channels.newInputStream(socketChannel)).readInt()
      if (pid < 0) {
        throw new IllegalStateException("Python daemon failed to launch worker with code " + pid)
      }
      val processHandle = PythonWorkerHandle.of(pid, faultHandlerLogDir).getOrElse(
        throw new IllegalStateException("Python daemon failed to launch worker.")
      )
      authHelper.authToServer(socketChannel)
      socketChannel.configureBlocking(false)
      val worker = PythonWorker(socketChannel)
      daemonWorkers.put(worker, processHandle)
      (worker.refresh(), Some(processHandle))
    }

    self.synchronized {
      // Start the daemon if it hasn't been started
      startDaemon()

      // Attempt to connect, restart and retry once if it fails
      try {
        createWorker()
      } catch {
        case exc: SocketException =>
          logWarning("Failed to open socket to Python daemon:", exc)
          logWarning("Assuming that daemon unexpectedly quit, attempting to restart")
          stopDaemon()
          startDaemon()
          createWorker()
        case exc: SocketTimeoutException =>
          logWarning(exc.toString)
          logWarning("Lost connection to Python daemon, attempting to restart")
          stopDaemon()
          startDaemon()
          createWorker()
      }
    }
  }

  /**
   * Launch a worker by executing worker.py (by default) directly and telling it to connect to us.
   */
  private[spark] def createSimpleWorker(
      blockingMode: Boolean): (PythonWorker, Option[PythonWorkerHandle]) = {
    var serverSocketChannel: ServerSocketChannel = null
    lazy val sockPath = new File(
      authHelper.sockDir,
      s".${UUID.randomUUID()}.sock")
    try {
      if (isUnixDomainSock) {
        serverSocketChannel = ServerSocketChannel.open(StandardProtocolFamily.UNIX)
        sockPath.deleteOnExit()
        serverSocketChannel.bind(UnixDomainSocketAddress.of(sockPath.getPath))
      } else {
        serverSocketChannel = ServerSocketChannel.open()
        serverSocketChannel.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 1)
      }

      // Create and start the worker
      val pb = new ProcessBuilder(Arrays.asList(pythonExec, "-m", workerModule))
      val jobArtifactUUID = envVars.getOrElse("SPARK_JOB_ARTIFACT_UUID", "default")
      if (jobArtifactUUID != "default") {
        val f = new File(SparkFiles.getRootDirectory(), jobArtifactUUID)
        f.mkdir()
        pb.directory(f)
      }
      val workerEnv = pb.environment()
      workerEnv.putAll(envVars.asJava)
      workerEnv.put("PYTHONPATH", pythonPath)
      if (globalPythonPath.nonEmpty) {
        workerEnv.put("SPARK_GLOBAL_PYTHON_PATH", globalPythonPath)
      }
      // This is equivalent to setting the -u flag; we use it because ipython doesn't support -u:
      workerEnv.put("PYTHONUNBUFFERED", "YES")
      if (isUnixDomainSock) {
        workerEnv.put("PYTHON_WORKER_FACTORY_SOCK_PATH", sockPath.getPath)
        workerEnv.put("PYTHON_UNIX_DOMAIN_ENABLED", "True")
      } else {
        workerEnv.put("PYTHON_WORKER_FACTORY_PORT", serverSocketChannel.socket().getLocalPort
          .toString)
        workerEnv.put("PYTHON_WORKER_FACTORY_SECRET", authHelper.secret)
      }
      if (Utils.preferIPv6) {
        workerEnv.put("SPARK_PREFER_IPV6", "True")
      }
      val workerProcess = pb.start()

      // Redirect worker stdout and stderr
      redirectStreamsToStderr(workerProcess.getInputStream, workerProcess.getErrorStream)

      // Wait for it to connect to our socket, and validate the auth secret.
      try {
        // Wait up to 10 seconds for client to connect.
        serverSocketChannel.configureBlocking(false)
        val serverSelector = Selector.open()
        serverSocketChannel.register(serverSelector, SelectionKey.OP_ACCEPT)
        val socketChannel =
          if (serverSelector.select(10 * 1000) > 0) { // Wait up to 10 seconds.
            serverSocketChannel.accept()
          } else {
            throw new SocketTimeoutException(
              "Timed out while waiting for the Python worker to connect back")
          }
        authHelper.authClient(socketChannel)
        // TODO: When we drop JDK 8, we can just use workerProcess.pid()
        val pid = new DataInputStream(Channels.newInputStream(socketChannel)).readInt()
        if (pid < 0) {
          throw new IllegalStateException("Python failed to launch worker with code " + pid)
        }
        if (!blockingMode) {
          socketChannel.configureBlocking(false)
        }
        val worker = PythonWorker(socketChannel)
        self.synchronized {
          simpleWorkers.put(worker, workerProcess)
        }
        (worker.refresh(), PythonWorkerHandle.of(pid, faultHandlerLogDir))
      } catch {
        case e: Exception =>
          throw new SparkException("Python worker failed to connect back.", e)
      }
    } finally {
      if (serverSocketChannel != null) {
        serverSocketChannel.close()
        if (isUnixDomainSock) sockPath.delete()
      }
    }
  }

  private def startDaemon(): Unit = {
    self.synchronized {
      // Is it already running?
      if (daemon != null) {
        return
      }

      try {
        // Create and start the daemon
        val command = Arrays.asList(pythonExec, "-m", daemonModule, workerModule)
        val pb = new ProcessBuilder(command)
        val jobArtifactUUID = envVars.getOrElse("SPARK_JOB_ARTIFACT_UUID", "default")
        if (jobArtifactUUID != "default") {
          val f = new File(SparkFiles.getRootDirectory(), jobArtifactUUID)
          f.mkdir()
          pb.directory(f)
        }
        val workerEnv = pb.environment()
        workerEnv.putAll(envVars.asJava)
        workerEnv.put("PYTHONPATH", pythonPath)
        if (globalPythonPath.nonEmpty) {
          workerEnv.put("SPARK_GLOBAL_PYTHON_PATH", globalPythonPath)
        }
        if (isUnixDomainSock) {
          workerEnv.put(
            "PYTHON_WORKER_FACTORY_SOCK_DIR",
            authHelper.sockDir)
          workerEnv.put("PYTHON_UNIX_DOMAIN_ENABLED", "True")
        } else {
          workerEnv.put("PYTHON_WORKER_FACTORY_SECRET", authHelper.secret)
        }
        if (Utils.preferIPv6) {
          workerEnv.put("SPARK_PREFER_IPV6", "True")
        }
        // This is equivalent to setting the -u flag; we use it because ipython doesn't support -u:
        workerEnv.put("PYTHONUNBUFFERED", "YES")
        daemon = pb.start()

        val in = new DataInputStream(daemon.getInputStream)
        try {
          if (isUnixDomainSock) {
            daemonSockPath = PythonWorkerUtils.readUTF(in)
          } else {
            daemonPort = in.readInt()
          }
        } catch {
          case _: EOFException if daemon.isAlive =>
            throw SparkCoreErrors.eofExceptionWhileReadPortNumberError(
              daemonModule)
          case _: EOFException =>
            throw SparkCoreErrors.
              eofExceptionWhileReadPortNumberError(daemonModule, Some(daemon.exitValue))
        }

        // test that the returned port number is within a valid range.
        // note: this does not cover the case where the port number
        // is arbitrary data but is also coincidentally within range
        val isMalformedPort = !isUnixDomainSock && (daemonPort < 1 || daemonPort > 0xffff)
        val isMalformedSockPath = isUnixDomainSock && !new File(daemonSockPath).exists()
        val errorMsg =
          if (isUnixDomainSock) daemonSockPath else f"$daemonPort (0x$daemonPort%08x)"
        if (isMalformedPort || isMalformedSockPath) {
          val exceptionMessage = f"""
            |Bad data in $daemonModule's standard output. Invalid port number/socket path:
            |  $errorMsg
            |Python command to execute the daemon was:
            |  ${command.asScala.mkString(" ")}
            |Check that you don't have any unexpected modules or libraries in
            |your PYTHONPATH:
            |  $pythonPath
            |Also, check if you have a sitecustomize.py module in your python path,
            |or in your python installation, that is printing to standard output"""
          throw new SparkException(exceptionMessage.stripMargin)
        }

        // Redirect daemon stdout and stderr
        redirectStreamsToStderr(in, daemon.getErrorStream)
      } catch {
        case e: Exception =>

          // If the daemon exists, wait for it to finish and get its stderr
          val stderr = Option(daemon)
            .flatMap { d => Utils.getStderr(d, PROCESS_WAIT_TIMEOUT_MS) }
            .getOrElse("")

          stopDaemon()

          if (stderr != "") {
            val formattedStderr = stderr.replace("\n", "\n  ")
            val errorMessage = s"""
              |Error from python worker:
              |  $formattedStderr
              |PYTHONPATH was:
              |  $pythonPath
              |$e"""

            // Append error message from python daemon, but keep original stack trace
            val wrappedException = new SparkException(errorMessage.stripMargin)
            wrappedException.setStackTrace(e.getStackTrace)
            throw wrappedException
          } else {
            throw e
          }
      }

      // Important: don't close daemon's stdin (daemon.getOutputStream) so it can correctly
      // detect our disappearance.
    }
  }

  private val workerLogCapture =
    envVars.get("PYSPARK_SPARK_SESSION_UUID").map(new PythonWorkerLogCapture(_))

  /**
   * Redirect the given streams to our stderr in separate threads.
   */
  private def redirectStreamsToStderr(stdout: InputStream, stderr: InputStream): Unit = {
    try {
      new RedirectThread(workerLogCapture.map(_.wrapInputStream(stdout)).getOrElse(stdout),
        System.err, "stdout reader for " + pythonExec).start()
      new RedirectThread(stderr, System.err, "stderr reader for " + pythonExec).start()
    } catch {
      case e: Exception =>
        logError("Exception in redirecting streams", e)
    }
  }

  /**
   * Monitor all the idle workers, kill them after timeout.
   */
  private class MonitorThread extends Thread(s"Idle Worker Monitor for $pythonExec") {

    setDaemon(true)

    override def run(): Unit = {
      try {
        while (!stopped) {
          self.synchronized {
            if (IDLE_WORKER_TIMEOUT_NS < System.nanoTime() - lastActivityNs) {
              cleanupIdleWorkers()
              lastActivityNs = System.nanoTime()
            }
          }
          Thread.sleep(10000)
        }
      } catch {
        case _: InterruptedException => // stop() interrupts the thread to end it.
      }
    }
  }

  private def cleanupIdleWorkers(): Unit = {
    while (idleWorkers.nonEmpty) {
      val worker = idleWorkers.dequeue()
      try {
        worker.stop()
      } catch {
        case e: Exception =>
          logWarning("Failed to stop worker socket", e)
      }
    }
  }

  private def stopDaemon(): Unit = {
    self.synchronized {
      if (useDaemon) {
        cleanupIdleWorkers()

        // Request shutdown of existing daemon by sending SIGTERM
        if (daemon != null) {
          daemon.destroy()
        }

        daemon = null
        daemonPort = 0
        daemonSockPath = null
      } else {
        simpleWorkers.values.foreach(_.destroy())
      }
    }
  }

  /**
   * Stops the daemon or the simple workers, the idle workers and the monitor thread. It does not
   * wait for the processes to exit. Calls after the first do nothing.
   */
  def stop(): Unit = {
    val first = self.synchronized {
      val first = !stopped
      stopped = true
      first
    }
    if (first) {
      monitorThread.interrupt()
      try {
        workerLogCapture.foreach(_.closeAllWriters())
      } finally {
        stopDaemon()
      }
    }
  }

  def isStopped: Boolean = stopped

  // Visible for testing
  private[spark] def monitorThreadState: Thread.State = monitorThread.getState

  /**
   * SPARK-61998: Stops the factory now if no worker it handed out is in use, and otherwise when
   * the last of them comes back. Until then the workers that come back are closed instead of
   * kept for reuse. A later [[create]] cancels the request. The caller must not call it
   * concurrently with [[create]]. [[isStopped]] tells whether the factory has stopped.
   */
  def stopWhenUnused(): Unit = self.synchronized {
    stopRequested = true
    stopIfRequestedAndUnused()
  }

  @GuardedBy("self")
  private def stopIfRequestedAndUnused(): Unit = {
    if (stopRequested && workersInUse.isEmpty) {
      stop()
    }
  }

  /** Marks a worker that [[create]] handed out as no longer in use. */
  private def workerReturned(worker: PythonWorker): Unit = self.synchronized {
    workersInUse -= worker
    stopIfRequestedAndUnused()
  }

  /** Kills the worker's process, for a worker that is broken or no longer wanted. */
  def stopWorker(worker: PythonWorker): Unit = {
    try {
      killWorker(worker)
    } finally {
      workerReturned(worker)
    }
  }

  /**
   * Closes the connection to a worker that is not given back for reuse, as at the end of a task
   * that does not reuse its worker. The worker's process is left to exit by itself.
   */
  def closeWorker(worker: PythonWorker): Unit = {
    try {
      worker.stop()
    } finally {
      workerReturned(worker)
    }
  }

  private def killWorker(worker: PythonWorker): Unit = {
    self.synchronized {
      if (useDaemon) {
        if (daemon != null) {
          daemonWorkers.get(worker).collect { case l: LocalPythonWorkerHandle => l.pid }
            .foreach { pid =>
            // tell daemon to kill worker by pid
            val output = new DataOutputStream(daemon.getOutputStream)
            output.writeInt(pid.toInt)
            output.flush()
            daemon.getOutputStream.flush()
          }
        }
      } else {
        simpleWorkers.get(worker).foreach(_.destroy())
      }
    }
    worker.stop()
  }

  /**
   * Takes back a worker that finished its task cleanly. With the daemon, the worker is kept for
   * reuse, unless the factory has stopped or is to stop (see [[stopWhenUnused]]); otherwise it
   * is closed.
   */
  def releaseWorker(worker: PythonWorker): Unit = self.synchronized {
    workersInUse -= worker
    if (useDaemon && !stopRequested && !stopped) {
      lastActivityNs = System.nanoTime()
      if (maxIdleWorkerPoolSize.exists(idleWorkers.size >= _)) {
        val oldestWorker = idleWorkers.dequeue()
        try {
          killWorker(oldestWorker)
        } catch {
          case e: Exception =>
            logWarning("Failed to stop evicted worker", e)
        }
      }
      idleWorkers.enqueue(worker)
    } else {
      try {
        worker.stop()
      } catch {
        case e: Exception =>
          logWarning("Failed to close worker", e)
      } finally {
        stopIfRequestedAndUnused()
      }
    }
  }

  def isWorkerStopped(worker: PythonWorker): Boolean = {
    assert(!useDaemon, "isWorkerStopped() is not supported for daemon mode")
    simpleWorkers.get(worker).exists(!_.isAlive)
  }
}

private[spark] object PythonWorkerFactory {
  val PROCESS_WAIT_TIMEOUT_MS = 10000
  val IDLE_WORKER_TIMEOUT_NS = TimeUnit.MINUTES.toNanos(1)  // kill idle workers after 1 minute

  private[spark] val defaultDaemonModule = "pyspark.daemon"

  private def fileName(path: String): String = new File(Utils.resolveURI(path).getPath).getName

  /**
   * The copies in the default files directory `rootDir` of the Python files that the application
   * was started with (`spark.submit.pyFiles`), for those that have one.
   */
  private[spark] def globalPythonFiles(conf: SparkConf, rootDir: File): Seq[File] = {
    val dir = rootDir.getAbsoluteFile
    conf.get(SUBMIT_PYTHON_FILES).map(path => new File(dir, fileName(path))).distinct
      .filter(_.isFile)
  }

  /**
   * Creates a directory under the local directory that holds copies of `modules`, the
   * application's Python modules, and nothing else, like `__pyfiles__` on YARN.
   */
  private[spark] def copyGlobalPythonModules(conf: SparkConf, modules: Seq[File]): File = {
    val dir = Utils.createTempDir(Utils.getLocalDir(conf), "pyfiles")
    try {
      modules.foreach { module =>
        Files.copy(module.toPath, dir.toPath.resolve(module.getName))
      }
    } catch {
      case e: Throwable =>
        try Utils.deleteRecursively(dir) catch { case d: Throwable => e.addSuppressed(d) }
        throw e
    }
    dir
  }
}
