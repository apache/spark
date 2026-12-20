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

package org.apache.spark.shuffle.streaming

import java.util.Properties
import java.util.concurrent.{
  CompletableFuture,
  CountDownLatch,
  LinkedBlockingQueue,
  Semaphore,
  TimeoutException,
  TimeUnit
}
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration._
import scala.reflect.ClassTag

import io.netty.buffer.Unpooled
import org.apache.logging.log4j.Level
import org.apache.logging.log4j.core.LogEvent
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.Property
import org.mockito.Mockito.when
import org.scalatest.concurrent.Eventually.{eventually, interval, timeout}
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.mockito.MockitoSugar

import org.apache.spark._
import org.apache.spark.LocalSparkContext.withSpark
import org.apache.spark.internal.config.SHUFFLE_MANAGER_INCREMENTAL
import org.apache.spark.memory.{TaskMemoryManager, TestMemoryManager}
import org.apache.spark.metrics.MetricsSystem
import org.apache.spark.network.client.TransportClient
import org.apache.spark.network.shuffle.streaming.{DataMessage, StreamingShuffleMessage, TerminationControlMessage}
import org.apache.spark.rpc.{RpcAddress, RpcEndpointRef, RpcTimeout}
import org.apache.spark.shuffle.ShuffleHandle
import org.apache.spark.shuffle.streaming.StreamingShuffleManager.QUERY_ID_PROPERTY_KEY
import org.apache.spark.util.ThreadUtils

/**
 * Reader-side unit tests that do not require a shuffle writer. End-to-end writer <-> reader
 * behavior is covered by `StreamingShuffleSuite` in the tests PR of this stack.
 */
class StreamingShuffleReaderSuite
  extends SparkFunSuite
  with LocalSparkContext
  with Matchers
  with MockitoSugar {

  private def newConf(): SparkConf =
    // StreamingShuffleManager is pipelined, so it belongs in the incremental slot (the default
    // spark.shuffle.manager must be a BlockingShuffleManager). This is what initializes the
    // streaming output tracker that the reader constructor asserts.
    new SparkConf().set(SHUFFLE_MANAGER_INCREMENTAL, classOf[StreamingShuffleManager].getName)

  private def createTaskContext(conf: SparkConf, partitionId: Int): TaskContextImpl = {
    val properties = new Properties()
    properties.setProperty(QUERY_ID_PROPERTY_KEY, "test-query-id")
    val taskMemoryManager = new TaskMemoryManager(new TestMemoryManager(conf), 0)
    new TaskContextImpl(
      stageId = 0,
      stageAttemptNumber = 0,
      partitionId,
      taskAttemptId = 0,
      attemptNumber = 0,
      numPartitions = 1,
      taskMemoryManager = taskMemoryManager,
      localProperties = properties,
      metricsSystem = mock[MetricsSystem],
      cpuAmount = 1)
  }

  // A minimal DataMessage that is only used to exercise the iterator factory's type dispatch;
  // its contents are never decoded here because handleDataMessage is stubbed in these tests.
  private def emptyDataMessage(): DataMessage =
    new DataMessage(0, 0, 0, Unpooled.EMPTY_BUFFER, 0L)

  // The iterator factory drives four collaborators; these tests supply in-memory fakes for all of
  // them so the reader's consumer-loop control flow can be verified without Netty or a SparkEnv.
  private val factory = new StreamingShuffleReaderIteratorFactory()

  // Counts the log events at `level` whose message contains `substring`. Unlike LogAppender it
  // keeps no events and has no cap, so it can count a high-rate stream of identical messages.
  private class CountingAppender(substring: String, level: Level)
      extends AbstractAppender("countingAppender", null, null, true, Property.EMPTY_ARRAY) {
    val count = new AtomicInteger(0)
    override def append(event: LogEvent): Unit = {
      if (event.getLevel == level && event.getMessage.getFormattedMessage.contains(substring)) {
        count.incrementAndGet()
      }
    }
  }

  // Constructs a reader for `shuffleId` (its task-discovery thread starts polling the tracker
  // right away), runs `f`, then completes the task so the discovery thread is shut down.
  private def withReader(sc: SparkContext, shuffleId: Int)(f: => Unit): Unit = {
    val rdd = sc.parallelize(1 to 4).map(x => (x, x))
    val dep = new ShuffleDependency[Int, Int, Int](rdd, new HashPartitioner(2))
    val handle = new StreamingShuffleHandle(shuffleId, dep)
    val context = createTaskContext(sc.conf, 0)
    try {
      new StreamingShuffleManager().getReader[Int, Int](handle, 0, 1, 0, 1, context, null)
      f
    } finally {
      context.markTaskCompleted(None)
    }
  }

  // Waits for the first event counted by `appender`, then returns how many more it counts
  // within `window`. Used to check that a periodic log is not emitted on every poll.
  private def countAfterFirst(appender: CountingAppender, window: FiniteDuration): Int = {
    eventually(timeout(10.seconds), interval(10.milliseconds)) {
      assert(appender.count.get() > 0)
    }
    val start = appender.count.get()
    Thread.sleep(window.toMillis)
    appender.count.get() - start
  }

  test("iterator emits all rows from data messages then stops on termination") {
    val queue = new LinkedBlockingQueue[StreamingShuffleMessage]()
    queue.put(emptyDataMessage())
    queue.put(emptyDataMessage())
    queue.put(new TerminationControlMessage(0, 0))

    // Each data message yields a fixed pair of rows; the single termination message ends the read.
    val rowsPerMessage = Seq(Iterator((1, 1), (2, 2)), Iterator((3, 3), (4, 4)))
    val nextRows = rowsPerMessage.iterator
    val it = factory.create[Int, Int](
      queue,
      handleTerminationMessage = _ => true,
      handleDataMessage = _ => nextRows.next(),
      checkTaskFailure = () => ())

    it.toSeq should contain theSameElementsInOrderAs Seq((1, 1), (2, 2), (3, 3), (4, 4))
  }

  test("iterator does not stop until handleTerminationMessage returns true") {
    val queue = new LinkedBlockingQueue[StreamingShuffleMessage]()
    // Two writers: the first termination message must not end the read, only the second.
    queue.put(new TerminationControlMessage(0, 0))
    queue.put(emptyDataMessage())
    queue.put(new TerminationControlMessage(1, 0))

    var terminationsSeen = 0
    val it = factory.create[Int, Int](
      queue,
      handleTerminationMessage = _ => {
        terminationsSeen += 1
        terminationsSeen == 2 // only the second termination completes the read
      },
      handleDataMessage = _ => Iterator((1, 1)),
      checkTaskFailure = () => ())

    it.toSeq should contain theSameElementsInOrderAs Seq((1, 1))
    terminationsSeen should be(2)
  }

  test("iterator surfaces a background error before dequeuing the next message") {
    val queue = new LinkedBlockingQueue[StreamingShuffleMessage]()
    // A message is available in the queue, but a background error has already been recorded
    // (e.g. the channelInactive premature-disconnect path). Because checkTaskFailure runs before
    // every dequeue, the iterator must throw before this message is dequeued and handled, rather
    // than emitting stale data and only failing later.
    queue.put(emptyDataMessage())

    var dataHandled = false
    val it = factory.create[Int, Int](
      queue,
      handleTerminationMessage = _ => true,
      handleDataMessage = _ => {
        dataHandled = true
        Iterator((1, 1))
      },
      checkTaskFailure = () => throw new SparkException("background failure"))

    val e = intercept[SparkException] {
      it.hasNext
    }
    e.getMessage should include("background failure")
    // The pending message must not have been processed: the error was surfaced first. This is
    // what would keep the reader from emitting rows after a writer has already failed.
    dataHandled should be(false)
  }

  test("getReader routes to a StreamingShuffleReader wired with the given context and reduce " +
      "partition") {
    // A construction/routing smoke test: the manager must dispatch to the streaming reader (not a
    // fallback shuffle reader), the reader must construct successfully (its constructor asserts the
    // output tracker, starts the task-discovery and client-creation executors, and registers the
    // task-completion listener), and it must be wired with the context we passed in. The task runs
    // at partition 2 but reads reduce partition 1, as in a Union stage whose shuffled child is not
    // its first child, so the reader must take its reduce partition from getReader.
    withSpark(new SparkContext("local", "StreamingShuffleReaderSuite", newConf())) { sc =>
      SparkEnv.get.streamingShuffleOutputTracker.get
        .asInstanceOf[StreamingShuffleOutputTrackerMaster]
        .registerShuffle(shuffleId = 0, numMaps = 1, numReduces = 2, jobId = 0)
      val rdd = sc.parallelize(1 to 4).map(x => (x, x))
      val dep = new ShuffleDependency[Int, Int, Int](rdd, new HashPartitioner(2))
      val handle = new StreamingShuffleHandle(0, dep)
      val context = createTaskContext(sc.conf, 2)
      try {
        val reader = new StreamingShuffleManager()
          .getReader[Int, Int](handle, 0, 1, 1, 2, context, null)
        reader shouldBe a[StreamingShuffleReader[_, _]]
        val streamingReader = reader.asInstanceOf[StreamingShuffleReader[_, _]]
        streamingReader.context should be theSameInstanceAs context
        streamingReader.reducePartitionId should be(1)
      } finally {
        // Constructing the reader starts a background task-discovery thread; the task-completion
        // listener (cleanupResources) shuts it down.
        context.markTaskCompleted(None)
      }
    }
  }

  test("getReader rejects a range of more than one reduce partition") {
    // A reader connects to the writers as a single reduce partition, so it cannot serve a range.
    // The check runs before the reader is constructed, so no SparkEnv is needed.
    val handle = new ShuffleHandle(0) {}
    val e = intercept[SparkException] {
      new StreamingShuffleManager().getReader[Int, Int](handle, 0, 1, 0, 2, null, null)
    }
    checkError(
      e,
      condition = "INTERNAL_ERROR",
      parameters = Map("message" -> ("Streaming shuffle 0 must be read one reduce partition at a " +
        "time, but got reduce partitions [0, 2)")))
  }

  test("task discovery backs off while the shuffle is unknown to the tracker") {
    // The tracker returns None for a shuffle it does not know, e.g. one that was unregistered
    // (ContextCleaner / RDD.cleanShuffleDependencies) while a reader task of a cancelled job is
    // still running. Task discovery must not re-poll the tracker in a tight loop then: on an
    // executor every poll is an RPC to the driver, and the driver logs a warning per poll.
    withSpark(new SparkContext("local", "StreamingShuffleReaderSuite", newConf())) { sc =>
      val trackerWarnings = new CountingAppender("that hasn't been registered", Level.WARN)
      val readerWarnings = new CountingAppender(
        "is not registered with the streaming shuffle output tracker", Level.WARN)
      withLogAppender(trackerWarnings,
          loggerNames = Seq(classOf[StreamingShuffleOutputTrackerMaster].getName),
          level = Some(Level.WARN)) {
        withLogAppender(readerWarnings,
            loggerNames = Seq(classOf[StreamingShuffleReader[_, _]].getName),
            level = Some(Level.WARN)) {
          withReader(sc, shuffleId = 42) {
            // Each tracker poll logs one warning on the driver. With a 10 ms back-off there are
            // about 50 polls in 500 ms; the bounds allow for scheduling jitter. A tight loop polls
            // over a million times here, and a reader that stopped polling would poll 0 times.
            val polls = countAfterFirst(trackerWarnings, 500.milliseconds)
            assert(polls >= 10 && polls <= 100, s"$polls tracker polls in 500 ms")
            // The reader warns once every 100 polls, i.e. about once a second.
            val warnings = countAfterFirst(readerWarnings, 1500.milliseconds)
            assert(warnings <= 3, s"$warnings reader warnings in 1.5 s")
          }
        }
      }
    }
  }

  test("task discovery logs progress while waiting for shuffle writers") {
    // The shuffle is registered with one writer that never shows up, so discovery keeps
    // waiting and must periodically report that it is still doing so, once every 100 polls
    // (about once a second) rather than on every poll.
    withSpark(new SparkContext("local", "StreamingShuffleReaderSuite", newConf())) { sc =>
      SparkEnv.get.streamingShuffleOutputTracker.get
        .asInstanceOf[StreamingShuffleOutputTrackerMaster]
        .registerShuffle(shuffleId = 0, numMaps = 1, numReduces = 1, jobId = 0)
      val progress = new CountingAppender("Got the location of", Level.INFO)
      withLogAppender(progress, loggerNames = Seq(classOf[StreamingShuffleReader[_, _]].getName)) {
        withReader(sc, shuffleId = 0) {
          val logs = countAfterFirst(progress, 1500.milliseconds)
          assert(logs <= 3, s"$logs progress logs in 1.5 s")
        }
      }
    }
  }

  test("SPARK-62724: task discovery stopped while waiting for a shuffle writer does not report " +
      "an error") {
    withSpark(new SparkContext("local", "StreamingShuffleReaderSuite", newConf())) { sc =>
      // The only shuffle writer never registers, so task discovery keeps waiting for it.
      SparkEnv.get.streamingShuffleOutputTracker.get
        .asInstanceOf[StreamingShuffleOutputTrackerMaster]
        .registerShuffle(shuffleId = 0, numMaps = 1, numReduces = 1, jobId = 0)
      val rdd = sc.parallelize(1 to 4).map(x => (x, x))
      val dep = new ShuffleDependency[Int, Int, Int](rdd, new HashPartitioner(1))
      val context = createTaskContext(sc.conf, 0)
      val appender = new LogAppender("task discovery")
      withLogAppender(appender, loggerNames = Seq(classOf[StreamingShuffleReader[_, _]].getName)) {
        val reader = new StreamingShuffleReader[Int, Int](
          new StreamingShuffleHandle(0, dep), context, reducePartitionId = 0)
        try {
          // Discovery reserves the reader's memory once it learns the number of writers, right
          // before it starts waiting for the missing one.
          eventually(timeout(10.seconds), interval(10.milliseconds)) {
            assert(context.taskMemoryManager.getMemoryConsumptionForThisTask > 0)
          }
        } finally {
          // Completing the task stops discovery, which interrupts it while it waits.
          context.markTaskCompleted(None)
        }
        assert(reader.taskDiscoveryExecutor.isTerminated)
        assert(!appender.loggingEvents.exists(
          _.getMessage.getFormattedMessage.contains("Task discovery thread failed.")))
        assert(reader.errorNotifier.getError().isEmpty)
      }
    }
  }

  test("SPARK-62724: task discovery stopped while waiting for the tracker on an executor does " +
      "not report an error") {
    val conf = newConf()
    // On an executor, task discovery asks the driver's tracker over RPC. This fake driver
    // endpoint never replies, so discovery keeps waiting in the RPC.
    val asked = new CountDownLatch(1)
    val tracker = new StreamingShuffleOutputTrackerWorker(conf)
    tracker.trackerEndpoint = new RpcEndpointRef(conf) {
      override def address: RpcAddress = null
      override def name: String = StreamingShuffleOutputTracker.ENDPOINT_NAME
      override def send(message: Any): Unit = {}
      override def ask[T: ClassTag](message: Any, timeout: RpcTimeout): Future[T] = {
        asked.countDown()
        Promise[T]().future
      }
    }
    // The reader takes only its conf, security manager and tracker from SparkEnv, so a mock with
    // those three stands in for an executor's SparkEnv. Only the dependency's map count is
    // needed to size the client pool while the reader waits for the tracker.
    val env = mock[SparkEnv]
    when(env.conf).thenReturn(conf)
    when(env.securityManager).thenReturn(new SecurityManager(conf))
    when(env.streamingShuffleOutputTracker).thenReturn(Some(tracker))
    val handle = new StreamingShuffleHandle(0, mock[ShuffleDependency[Int, Int, Int]])
    val context = createTaskContext(conf, 0)
    val appender = new LogAppender("task discovery")
    withLogAppender(appender, loggerNames = Seq(classOf[StreamingShuffleReader[_, _]].getName)) {
      SparkEnv.set(env)
      val reader = try {
        new StreamingShuffleReader[Int, Int](handle, context, reducePartitionId = 0)
      } finally {
        SparkEnv.set(null)
      }
      try {
        assert(asked.await(10, TimeUnit.SECONDS))
      } finally {
        // Completing the task stops discovery, which interrupts the RPC. The tracker wraps the
        // InterruptedException in a SparkException.
        context.markTaskCompleted(None)
      }
      assert(reader.taskDiscoveryExecutor.isTerminated)
      assert(!appender.loggingEvents.exists(
        _.getMessage.getFormattedMessage.contains("Task discovery thread failed.")))
      assert(reader.errorNotifier.getError().isEmpty)
    }
  }

  test("SPARK-62724: client creation stopped while connecting to a shuffle writer does not " +
      "report an error") {
    withSpark(new SparkContext("local", "StreamingShuffleReaderSuite", newConf())) { sc =>
      // The only shuffle writer has registered, so task discovery creates a client for it.
      val tracker = SparkEnv.get.streamingShuffleOutputTracker.get
        .asInstanceOf[StreamingShuffleOutputTrackerMaster]
      tracker.registerShuffle(shuffleId = 0, numMaps = 1, numReduces = 1, jobId = 0)
      val location = StreamingShuffleTaskLocation("exec-1", "localhost", 1)
      tracker.registerShuffleWriterTask(shuffleId = 0, mapId = 0, location = location)
      val rdd = sc.parallelize(1 to 4).map(x => (x, x))
      val dep = new ShuffleDependency[Int, Int, Int](rdd, new HashPartitioner(1))
      val context = createTaskContext(sc.conf, 0)
      val connecting = new CountDownLatch(1)
      val appender = new LogAppender("client creation")
      withLogAppender(appender) {
        val reader = new StreamingShuffleReader[Int, Int](
            new StreamingShuffleHandle(0, dep), context, reducePartitionId = 0) {
          // Stands in for a connection to the shuffle writer that is still being set up.
          override protected def createClient(
              mapId: Int,
              remoteHost: String,
              remotePort: Int): TransportClient = {
            connecting.countDown()
            Thread.sleep(60000)
            throw new IllegalStateException("The client creation was not interrupted.")
          }
        }
        try {
          assert(connecting.await(10, TimeUnit.SECONDS))
        } finally {
          // Completing the task stops discovery and then interrupts the client creation.
          context.markTaskCompleted(None)
        }
        assert(reader.clientCreationExecutor.isTerminated)
        assert(!appender.loggingEvents.exists(
          _.getMessage.getFormattedMessage.contains("Error creating transport client")))
        assert(reader.errorNotifier.getError().isEmpty)
      }
    }
  }

  test("SPARK-62779: reader of a shuffle with no writers returns no records") {
    withSpark(new SparkContext("local", "StreamingShuffleReaderSuite", newConf())) { sc =>
      SparkEnv.get.streamingShuffleOutputTracker.get
        .asInstanceOf[StreamingShuffleOutputTrackerMaster]
        .registerShuffle(shuffleId = 0, numMaps = 0, numReduces = 1, jobId = 0)
      val dep =
        new ShuffleDependency[Int, Int, Int](sc.emptyRDD[(Int, Int)], new HashPartitioner(1))
      val context = createTaskContext(sc.conf, 0)
      try {
        val reader = new StreamingShuffleReader[Int, Int](
          new StreamingShuffleHandle(0, dep), context, reducePartitionId = 0)
        eventually(timeout(10.seconds), interval(10.milliseconds)) {
          assert(reader.taskDiscoveryExecutor.getCompletedTaskCount == 1)
        }
        val records = Future(reader.read().toSeq)(ExecutionContext.global)
        ThreadUtils.awaitResult(records, 10.seconds) shouldBe empty
      } finally {
        context.markTaskCompleted(None)
      }
    }
  }

  test("SPARK-62779: reader does not finish while the number of writers is unknown") {
    withSpark(new SparkContext("local", "StreamingShuffleReaderSuite", newConf())) { sc =>
      val dep =
        new ShuffleDependency[Int, Int, Int](sc.emptyRDD[(Int, Int)], new HashPartitioner(1))
      val context = createTaskContext(sc.conf, 0)
      try {
        val reader = new StreamingShuffleReader[Int, Int](
          new StreamingShuffleHandle(0, dep), context, reducePartitionId = 0)
        val records = Future(reader.read().toSeq)(ExecutionContext.global)
        intercept[TimeoutException](ThreadUtils.awaitResult(records, 500.milliseconds))
        SparkEnv.get.streamingShuffleOutputTracker.get
          .asInstanceOf[StreamingShuffleOutputTrackerMaster]
          .registerShuffle(shuffleId = 0, numMaps = 0, numReduces = 1, jobId = 0)
        ThreadUtils.awaitResult(records, 10.seconds) shouldBe empty
      } finally {
        context.markTaskCompleted(None)
      }
    }
  }

  test("reader surfaces error and task failure recorded while waiting on term-ack semaphore") {
    val boom = new SparkException("term-ack failure")
    val triggers: Seq[
        (String, (StreamingShuffleReader[Int, Int], TaskContextImpl) => Unit)] = Seq(
      ("errorNotifier", (reader, _) => reader.errorNotifier.markError(boom)),
      ("taskFailure", (_, ctx) => ctx.markTaskFailed(boom)))

    for ((label, trigger) <- triggers) {
      withClue(s"trigger=$label: ") {
        withSpark(new SparkContext("local", "StreamingShuffleReaderSuite", newConf())) { sc =>
          val tracker = SparkEnv.get.streamingShuffleOutputTracker.get
            .asInstanceOf[StreamingShuffleOutputTrackerMaster]
          tracker.registerShuffle(shuffleId = 0, numMaps = 1, numReduces = 1, jobId = 0)
          tracker.registerShuffleWriterTask(
            shuffleId = 0,
            mapId = 0L,
            location = StreamingShuffleTaskLocation("exec-1", "localhost", 1))
          val dep =
            new ShuffleDependency[Int, Int, Int](sc.emptyRDD[(Int, Int)], new HashPartitioner(1))
          val context = createTaskContext(sc.conf, 0)
          try {
            // Stub createClient with an inert TransportClient mock so task discovery records one
            // connected writer without opening a socket, leaving allTermAcksSentNotice at zero
            // permits when the final TerminationControlMessage is dequeued.
            val reader = new StreamingShuffleReader[Int, Int](
                new StreamingShuffleHandle(0, dep), context, reducePartitionId = 0) {
              // A safety poll must not be able to satisfy the five-second wakeup bound.
              override private[streaming] def ackWaitIntervalMs: Long = 60000L

              override protected def createClient(
                  mapId: Int,
                  remoteHost: String,
                  remotePort: Int): TransportClient = mock[TransportClient]
            }
            eventually(timeout(10.seconds), interval(10.milliseconds)) {
              assert(reader.taskDiscoveryExecutor.getCompletedTaskCount == 1)
            }

            reader.messageQueue.put(new TerminationControlMessage(0, 0))
            val readError = new CompletableFuture[Throwable]()
            val readerThread = new Thread(() => {
              try {
                reader.read().hasNext
                readError.complete(null)
              } catch {
                case t: Throwable => readError.complete(t)
              }
            })
            readerThread.setDaemon(true)
            readerThread.start()

            eventually(timeout(10.seconds), interval(10.milliseconds)) {
              assert(readerThread.getState == Thread.State.TIMED_WAITING)
              assert(readerThread.getStackTrace.exists(frame =>
                frame.getClassName == classOf[Semaphore].getName &&
                  frame.getMethodName == "tryAcquire"))
            }
            assert(!readError.isDone)

            // Both listeners release allTermAcksSentNotice; checkTaskFailure() after tryAcquire
            // must throw boom instead of letting handleTerminationMessage return true.
            trigger(reader, context)
            try {
              readError.get(5, TimeUnit.SECONDS) should be theSameInstanceAs boom
            } catch {
              case _: TimeoutException => fail("Reader did not wake on the term-ack semaphore")
            } finally {
              readerThread.interrupt()
              readerThread.join(5000L)
            }
          } finally {
            context.markTaskCompleted(None)
          }
        }
      }
    }
  }
}
