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

import java.io.IOException
import java.net.{ConnectException, InetAddress, Socket}
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.security.PrivilegedExceptionAction
import java.util.Properties
import java.util.concurrent.TimeoutException
import java.util.zip.CRC32C

import scala.concurrent.Future
import scala.jdk.CollectionConverters._
import scala.reflect.ClassTag

import io.netty.buffer.{ByteBuf, Unpooled}
import io.netty.channel.{Channel, ChannelConfig, ChannelFuture}
import io.netty.util.concurrent.GenericFutureListener
import org.apache.hadoop.security.UserGroupInformation
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.{doReturn, spy, when}
import org.scalatest.concurrent.Eventually.eventually
import org.scalatest.concurrent.PatienceConfiguration.Timeout
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.SpanSugar._
import org.scalatestplus.mockito.MockitoSugar

import org.apache.spark._
import org.apache.spark.LocalSparkContext.withSpark
import org.apache.spark.internal.config.{
  AUTH_SECRET,
  NETWORK_AUTH_ENABLED,
  SHUFFLE_MANAGER_INCREMENTAL,
  STREAMING_SHUFFLE_CHECKSUM_ENABLED,
  STREAMING_SHUFFLE_NETWORK_BUFFER_MAX_WAIT_TIME_MS,
  STREAMING_SHUFFLE_NETWORK_BUFFER_SIZE,
  STREAMING_SHUFFLE_WRITER_CONNECTION_TIMEOUT_MS}
import org.apache.spark.memory.{TaskMemoryManager, TestMemoryManager}
import org.apache.spark.metrics.MetricsSystem
import org.apache.spark.network.TransportContext
import org.apache.spark.network.client.TransportClient
import org.apache.spark.network.netty.SparkTransportConf
import org.apache.spark.network.server.NoOpRpcHandler
import org.apache.spark.network.shuffle.streaming.{CreditControlMessage, DataMessage, StreamingShuffleMessage, TerminationAckMessage, TerminationControlMessage}
import org.apache.spark.network.ssl.SslSampleConfigs
import org.apache.spark.rpc.{RpcAddress, RpcEndpointRef, RpcTimeout}
import org.apache.spark.shuffle.streaming.StreamingShuffleManager.QUERY_ID_PROPERTY_KEY
import org.apache.spark.util.ErrorNotifier

/**
 * Writer-side unit tests that do not require a shuffle reader. End-to-end writer <-> reader
 * behavior is covered by `StreamingShuffleSuite` in the tests PR of this stack.
 */
class StreamingShuffleWriterSuite
  extends SparkFunSuite
  with LocalSparkContext
  with Matchers
  with MockitoSugar {

  private def newConf(): SparkConf =
    // StreamingShuffleManager is pipelined, so it belongs in the incremental slot (the default
    // spark.shuffle.manager must be a BlockingShuffleManager). This is what initializes the
    // streaming output tracker that the writer constructor asserts.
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

  test("getWriter returns a StreamingShuffleWriter") {
    withSpark(new SparkContext("local", "StreamingShuffleWriterSuite", newConf())) { sc =>
      SparkEnv.get.streamingShuffleOutputTracker.get
        .asInstanceOf[StreamingShuffleOutputTrackerMaster]
        .registerShuffle(shuffleId = 0, numMaps = 1, numReduces = 1, jobId = 0)
      val rdd = sc.parallelize(1 to 4).map(x => (x, x))
      val dep = new ShuffleDependency[Int, Int, Int](rdd, new HashPartitioner(1))
      val handle = new StreamingShuffleHandle(0, dep)
      val context = createTaskContext(sc.conf, 0)
      try {
        val writer = new StreamingShuffleManager()
          .getWriter[Int, Int](handle, 0, context, null)
        writer shouldBe a[StreamingShuffleWriter[_, _]]
      } finally {
        // Constructing the writer starts a Netty server; the task-completion listener
        // (cleanupResources) tears it down.
        context.markTaskCompleted(None)
      }
    }
  }

  test("writer rejects a memory budget that overflows the Int range") {
    // With a large network buffer size, numPartitions * BUFFER_SIZE * 2 exceeds Int.MaxValue
    // for even a handful of readers. The writer must reject this up front rather than let the
    // 32-bit product wrap negative and hang on a semaphore that can never grant permits. The
    // guard fires in the constructor before the Netty server is started, so nothing to clean up.
    val conf = newConf().set(STREAMING_SHUFFLE_NETWORK_BUFFER_SIZE, 256 * 1024 * 1024)
    withSpark(new SparkContext("local", "StreamingShuffleWriterSuite", conf)) { sc =>
      SparkEnv.get.streamingShuffleOutputTracker.get
        .asInstanceOf[StreamingShuffleOutputTrackerMaster]
        .registerShuffle(shuffleId = 0, numMaps = 1, numReduces = 16, jobId = 0)
      val rdd = sc.parallelize(1 to 4).map(x => (x, x))
      val dep = new ShuffleDependency[Int, Int, Int](rdd, new HashPartitioner(16))
      val handle = new StreamingShuffleHandle(0, dep)
      val context = createTaskContext(sc.conf, 0)
      val e = intercept[IllegalArgumentException] {
        new StreamingShuffleWriter[Int, Int](handle, 0, context)
      }
      assert(e.getMessage.contains("memory budget"))
    }
  }

  test("SPARK-62911: writer closes its transport context when its constructor fails") {
    def reloaderThreads(): Int = Thread.getAllStackTraces.keySet.asScala
      .count(_.getName == "Truststore reloader thread")
    val conf = newConf()
      .set("spark.ssl.rpc.enabled", "true")
      .set("spark.ssl.rpc.keyStore", SslSampleConfigs.keyStorePath)
      .set("spark.ssl.rpc.keyStorePassword", "password")
      .set("spark.ssl.rpc.keyPassword", "password")
      .set("spark.ssl.rpc.trustStore", SslSampleConfigs.trustStorePath)
      .set("spark.ssl.rpc.trustStorePassword", "password")
      .set("spark.ssl.rpc.trustStoreReloadingEnabled", "true")
      .set("spark.streaming-shuffle-writer-0-0.io.mode", "invalid")
    withSpark(new SparkContext("local", "StreamingShuffleWriterSuite", conf)) { sc =>
      val numThreads = reloaderThreads()
      val e = intercept[IllegalArgumentException] {
        newWriter(sc, createTaskContext(sc.conf, 0))
      }
      assert(e.getMessage.contains("IOMode"))
      reloaderThreads() should be(numThreads)
    }
  }

  test("SPARK-62911: writer closes its server when it fails to register the server") {
    withSpark(new SparkContext("local", "StreamingShuffleWriterSuite", newConf())) { sc =>
      // On an executor, the writer registers its server with the driver's tracker over RPC. This
      // fake driver endpoint fails that RPC, which the writer sends after binding the server.
      var port = -1
      val tracker = new StreamingShuffleOutputTrackerWorker(sc.conf)
      tracker.trackerEndpoint = new RpcEndpointRef(sc.conf) {
        override def address: RpcAddress = null
        override def name: String = StreamingShuffleOutputTracker.ENDPOINT_NAME
        override def send(message: Any): Unit = {}
        override def ask[T: ClassTag](message: Any, timeout: RpcTimeout): Future[T] = {
          port = message.asInstanceOf[UpdateStreamingShuffleTaskLocation].location.port
          Future.failed(new TimeoutException("Registration timed out"))
        }
      }
      // A spy of the driver's SparkEnv that returns this tracker stands in for an executor's.
      val env = SparkEnv.get
      val executorEnv = spy(env)
      doReturn(Some(tracker), Seq.empty: _*).when(executorEnv).streamingShuffleOutputTracker
      val rdd = sc.parallelize(1 to 4).map(x => (x, x))
      val dep = new ShuffleDependency[Int, Int, Int](rdd, new HashPartitioner(1))
      SparkEnv.set(executorEnv)
      val e = try {
        intercept[SparkException] {
          new StreamingShuffleWriter[Int, Int](
            new StreamingShuffleHandle(0, dep), 0, createTaskContext(sc.conf, 0))
        }
      } finally {
        SparkEnv.set(env)
      }
      assert(e.getMessage.contains("Error communicating with StreamingShuffleOutputTracker"))
      assert(port > 0)
      intercept[ConnectException] {
        new Socket(InetAddress.getLoopbackAddress, port).close()
      }
    }
  }

  test("SPARK-62911: writer cancels its shards' connection futures when its server fails " +
    "to start") {
    val conf = newConf().set("spark.streaming-shuffle-writer-0-0.io.mode", "invalid")
    withSpark(new SparkContext("local", "StreamingShuffleWriterSuite", conf)) { sc =>
      val rdd = sc.parallelize(1 to 4).map(x => (x, x))
      val dep = new ShuffleDependency[Int, Int, Int](rdd, new HashPartitioner(1))
      val context = createTaskContext(sc.conf, 0)
      // The constructor fails, so pass the handler to see the future the shard waits on.
      val handler = new StreamingShuffleServerHandler(
        (_: Int, _: Long) => (), 0, 1, context, new ErrorNotifier())
      intercept[IllegalArgumentException] {
        new StreamingShuffleWriter[Int, Int](
          new StreamingShuffleHandle(0, dep), 0, context, Some(handler))
      }
      assert(handler.futureClients(0).isCompletedExceptionally)
    }
  }

  // Builds a single-partition writer against a freshly registered shuffle. The caller must run
  // this inside a withSpark block and must eventually call context.markTaskCompleted(None) to
  // tear down the Netty server the writer starts in its constructor.
  private def newWriter(
      sc: SparkContext,
      context: TaskContext,
      errorNotifier: ErrorNotifier = new ErrorNotifier(),
      numPartitions: Int = 1,
      ackWaitIntervalMs: Long = 100L): StreamingShuffleWriter[Int, Int] = {
    SparkEnv.get.streamingShuffleOutputTracker.get
      .asInstanceOf[StreamingShuffleOutputTrackerMaster]
      .registerShuffle(shuffleId = 0, numMaps = 1, numReduces = numPartitions, jobId = 0)
    val rdd = sc.parallelize(1 to 4).map(x => (x, x))
    val dep = new ShuffleDependency[Int, Int, Int](rdd, new HashPartitioner(numPartitions))
    val handle = new StreamingShuffleHandle(0, dep)
    new StreamingShuffleWriter[Int, Int](
      handle,
      0,
      context,
      errorNotifier = errorNotifier,
      ackWaitIntervalMs = ackWaitIntervalMs)
  }

  // A mock TransportClient whose send(ByteBuf) invokes `onSend` and then completes the write
  // successfully (its returned ChannelFuture reports isSuccess = true so the writer's normal
  // done()/buffer-recycling path runs). Binding it into a shard's futureClients makes the shard
  // send directly to this mock instead of over the network.
  private def bindMockClient(
      writer: StreamingShuffleWriter[Int, Int],
      shardId: Int)(onSend: ByteBuf => Unit): Unit = {
    val client = mock[TransportClient]
    val channel = mock[Channel]
    val channelConfig = mock[ChannelConfig]
    when(client.getChannel).thenReturn(channel)
    when(channel.config).thenReturn(channelConfig)
    val succeededFuture = mock[ChannelFuture]
    when(succeededFuture.isSuccess).thenReturn(true)
    when(succeededFuture.addListener(any[GenericFutureListener[ChannelFuture]]))
      .thenAnswer { invocation =>
        invocation.getArgument[GenericFutureListener[ChannelFuture]](0)
          .operationComplete(succeededFuture)
        succeededFuture
      }
    when(client.send(any[ByteBuf])).thenAnswer { invocation =>
      val sent = invocation.getArgument[ByteBuf](0)
      onSend(sent)
      // Emulate the transport's ownership transfer: the real send(ByteBuf) releases the buffer
      // once the write completes, dropping the composite's retainedSlice on the data buffer so
      // rawBuffer.refCnt() is back to 1 at the done() callback (the normal recycling path).
      sent.release()
      succeededFuture
    }
    writer.transportServerHandler.futureClients(shardId).complete(client)
  }

  test("a synchronous send failure is surfaced through the ErrorNotifier") {
    withSpark(new SparkContext("local", "StreamingShuffleWriterSuite", newConf())) { sc =>
      val context = createTaskContext(sc.conf, 0)
      val errorNotifier = new ErrorNotifier()
      try {
        val writer = newWriter(sc, context, errorNotifier)
        // Bind a client whose send throws synchronously; the shard's send must record the failure
        // via the ErrorNotifier and rethrow.
        val client = mock[TransportClient]
        val channel = mock[Channel]
        val channelConfig = mock[ChannelConfig]
        when(client.getChannel).thenReturn(channel)
        when(channel.config).thenReturn(channelConfig)
        when(client.send(any[ByteBuf])).thenThrow(new RuntimeException("send failed"))
        writer.transportServerHandler.futureClients(0).complete(client)

        intercept[RuntimeException] {
          writer.shards(0).send(new TerminationControlMessage(0, 0))
        }
        // The failure is recorded synchronously on this thread (the future is already complete).
        writer.errorNotifier.getError() shouldBe defined
        writer.errorNotifier.getError().get.getMessage should include("send failed")
      } finally {
        context.markTaskCompleted(None)
      }
    }
  }

  test("an asynchronous write failure is surfaced through the ErrorNotifier") {
    withSpark(new SparkContext("local", "StreamingShuffleWriterSuite", newConf())) { sc =>
      val context = createTaskContext(sc.conf, 0)
      val errorNotifier = new ErrorNotifier()
      try {
        val writer = newWriter(sc, context, errorNotifier)
        // Bind a client whose send is accepted but whose write completes unsuccessfully (the
        // common network-failure case). The shard's send-completion listener must record the
        // future's cause via the ErrorNotifier.
        val client = mock[TransportClient]
        val channel = mock[Channel]
        val channelConfig = mock[ChannelConfig]
        when(client.getChannel).thenReturn(channel)
        when(channel.config).thenReturn(channelConfig)
        val failedFuture = mock[ChannelFuture]
        when(failedFuture.isSuccess).thenReturn(false)
        when(failedFuture.cause()).thenReturn(new RuntimeException("write failed"))
        when(failedFuture.addListener(any[GenericFutureListener[ChannelFuture]]))
          .thenAnswer { invocation =>
            invocation.getArgument[GenericFutureListener[ChannelFuture]](0)
              .operationComplete(failedFuture)
            failedFuture
          }
        when(client.send(any[ByteBuf])).thenAnswer { invocation =>
          // The transport frees the buffer on completion, including on a failed write.
          invocation.getArgument[ByteBuf](0).release()
          failedFuture
        }
        writer.transportServerHandler.futureClients(0).complete(client)

        writer.shards(0).send(new TerminationControlMessage(0, 0))

        writer.errorNotifier.getError() shouldBe defined
        writer.errorNotifier.getError().get.getMessage should include("write failed")
      } finally {
        context.markTaskCompleted(None)
      }
    }
  }

  test("SPARK-62720: an exception on a connection that is not a registered reader " +
    "does not fail the writer") {
    withSpark(new SparkContext("local", "StreamingShuffleWriterSuite", newConf())) { sc =>
      val context = createTaskContext(sc.conf, 0)
      try {
        val writer = newWriter(sc, context)
        // The reader of partition 0 is already registered on its own connection.
        bindMockClient(writer, 0)(_ => ())
        // A client of another service that reaches this port after the OS reused it sends bytes
        // that are not a Spark frame, so the frame decoder fails on that connection.
        val socket = new Socket(InetAddress.getLoopbackAddress, writer.server.getPort)
        try {
          socket.setSoTimeout(10000)
          socket.getOutputStream.write("GET / HTTP/1.1\r\n\r\n".getBytes(UTF_8))
          // The server closes the connection after the handler sees the exception.
          socket.getInputStream.read() should be(-1)
        } finally {
          socket.close()
        }
        writer.errorNotifier.getError() shouldBe empty
      } finally {
        context.markTaskCompleted(None)
      }
    }
  }

  test("SPARK-62720: an exception on a registered reader's connection is surfaced " +
    "through the ErrorNotifier") {
    withSpark(new SparkContext("local", "StreamingShuffleWriterSuite", newConf())) { sc =>
      val context = createTaskContext(sc.conf, 0)
      try {
        val writer = newWriter(sc, context)
        bindMockClient(writer, 0)(_ => ())
        val client = writer.transportServerHandler.futureClients(0).join()

        writer.transportServerHandler.exceptionCaught(new IOException("Connection reset"), client)

        writer.errorNotifier.getError() shouldBe defined
        writer.errorNotifier.getError().get.getMessage should include("Connection reset")
      } finally {
        context.markTaskCompleted(None)
      }
    }
  }

  // Runs `f` with a new connection to the writer that runs no client bootstrap, as a client that
  // does not know the authentication secret would.
  private def withConnection(writer: StreamingShuffleWriter[Int, Int])(
      f: TransportClient => Unit): Unit = {
    val transportContext = new TransportContext(
      SparkTransportConf.fromSparkConf(new SparkConf(), "test"), new NoOpRpcHandler())
    val clientFactory = transportContext.createClientFactory()
    try {
      f(clientFactory.createClient(
        InetAddress.getLoopbackAddress.getHostAddress, writer.server.getPort))
    } finally {
      clientFactory.close()
      transportContext.close()
    }
  }

  private def encode(message: StreamingShuffleMessage): ByteBuf = {
    val buf = Unpooled.compositeBuffer().capacity(message.headerLength())
    message.encode(buf)
    buf
  }

  private def terminationAck(seqNum: Long): TerminationAckMessage = {
    val ack = new TerminationAckMessage(0, 0)
    ack.setSeqNum(seqNum)
    ack
  }

  test("SPARK-62760: with spark.authenticate, a client without the secret can neither " +
    "register as a reader nor fail the writer") {
    val conf = newConf().set(NETWORK_AUTH_ENABLED, true).set(AUTH_SECRET, "secret")
    // A local SparkContext stores its auth secret in the current user's credentials, which
    // outlive this test, so run it as a test user.
    val connectWithoutSecret: PrivilegedExceptionAction[Unit] = () =>
      withSpark(new SparkContext("local", "StreamingShuffleWriterSuite", conf)) { sc =>
        val context = createTaskContext(sc.conf, 0)
        try {
          val writer = newWriter(sc, context)
          withConnection(writer) { client =>
            client.send(encode(new CreditControlMessage(0, 0, 1))).sync()
            client.send(encode(terminationAck(12345L))).sync()
            // The writer handles the messages of a connection in order, so once it fails this
            // request, it has handled the messages above.
            intercept[RuntimeException](client.sendRpcSync(ByteBuffer.allocate(1), 10000))
          }
          writer.transportServerHandler.futureClients(0).isDone shouldBe false
          writer.errorNotifier.getError() shouldBe empty
        } finally {
          context.markTaskCompleted(None)
        }
      }
    UserGroupInformation.createUserForTesting("authTest", Array()).doAs(connectWithoutSecret)
  }

  test("SPARK-62760: without spark.authenticate, a reader registers without a handshake") {
    val conf = newConf().set(NETWORK_AUTH_ENABLED, false)
    withSpark(new SparkContext("local", "StreamingShuffleWriterSuite", conf)) { sc =>
      val context = createTaskContext(sc.conf, 0)
      try {
        val writer = newWriter(sc, context)
        withConnection(writer) { client =>
          client.send(encode(new CreditControlMessage(0, 0, 1))).sync()
          eventually(Timeout(10.seconds)) {
            writer.transportServerHandler.futureClients(0).isDone shouldBe true
          }
        }
        writer.transportServerHandler.futureClients(0).isCompletedExceptionally shouldBe false
      } finally {
        context.markTaskCompleted(None)
      }
    }
  }

  // Sends `payload` on a connection that is not the one registered as the reader of partition 0,
  // and checks that the writer closes that connection without failing or acting for the reader.
  private def checkRejectedFromAnotherConnection(payload: => ByteBuf): Unit = {
    val conf = newConf().set(NETWORK_AUTH_ENABLED, false)
    withSpark(new SparkContext("local", "StreamingShuffleWriterSuite", conf)) { sc =>
      val context = createTaskContext(sc.conf, 0)
      try {
        val writer = newWriter(sc, context)
        bindMockClient(writer, 0)(_ => ())
        val reader = writer.transportServerHandler.futureClients(0).join()
        withConnection(writer) { client =>
          client.send(payload).sync()
          eventually(Timeout(10.seconds)) {
            client.isActive shouldBe false
          }
        }
        writer.transportServerHandler.futureClients(0).join() should be theSameInstanceAs reader
        writer.allAcksReceived.getCount shouldBe 1
        writer.errorNotifier.getError() shouldBe empty
      } finally {
        context.markTaskCompleted(None)
      }
    }
  }

  test("SPARK-62760: a connection that is not the reader's cannot ack termination for it") {
    // The sequence number matches what the writer has sent to the reader so far.
    checkRejectedFromAnotherConnection(encode(terminationAck(-1L)))
  }

  test("SPARK-62760: a connection cannot register as a reader that is already registered") {
    checkRejectedFromAnotherConnection(encode(new CreditControlMessage(0, 0, 1)))
  }

  test("SPARK-62760: a registration with an out-of-range reader id does not fail the writer") {
    checkRejectedFromAnotherConnection(encode(new CreditControlMessage(0, 1, 1)))
  }

  test("SPARK-62760: an undecodable message from a connection that is not a reader's " +
    "does not fail the writer") {
    checkRejectedFromAnotherConnection(Unpooled.copyInt(0))
  }

  test("writer fails when a reader does not connect before timeout") {
    val conf = newConf()
      .set(STREAMING_SHUFFLE_WRITER_CONNECTION_TIMEOUT_MS, 100L)
    withSpark(new SparkContext("local", "StreamingShuffleWriterSuite", conf)) { sc =>
      val context = createTaskContext(sc.conf, 0)
      try {
        val writer = newWriter(sc, context)
        val error = intercept[SparkRuntimeException] {
          writer.write(Iterator.empty)
        }
        checkError(
          exception = error,
          condition = "STREAMING_SHUFFLE_WRITER_CONNECTION_TIMEOUT",
          sqlState = "XXKST",
          parameters = Map(
            "shuffleId" -> "0",
            "writerId" -> "0",
            "readerId" -> "0",
            "timeoutMs" -> "100"))
      } finally {
        context.markTaskCompleted(None)
      }
    }
  }

  test("writer surfaces a reader connection timeout from the flush thread") {
    val timeoutMs = 100L
    val flushIntervalMs = 200L
    val conf = newConf()
      .set(STREAMING_SHUFFLE_WRITER_CONNECTION_TIMEOUT_MS, timeoutMs)
      .set(STREAMING_SHUFFLE_NETWORK_BUFFER_MAX_WAIT_TIME_MS, flushIntervalMs)
    withSpark(new SparkContext("local", "StreamingShuffleWriterSuite", conf)) { sc =>
      val context = createTaskContext(sc.conf, 0)
      try {
        val writer = newWriter(sc, context)
        val records = Iterator((1, 1), (2, 2)).map { record =>
          if (record._1 == 2) {
            // Block before yielding the second record until the flush thread observes the
            // connection timeout while sending the first record.
            eventually(Timeout(10.seconds)) {
              writer.errorNotifier.getError() shouldBe defined
            }
          }
          record
        }
        val error = intercept[SparkRuntimeException] {
          writer.write(records)
        }
        checkError(
          exception = error,
          condition = "STREAMING_SHUFFLE_WRITER_CONNECTION_TIMEOUT",
          sqlState = "XXKST",
          parameters = Map(
            "shuffleId" -> "0",
            "writerId" -> "0",
            "readerId" -> "0",
            "timeoutMs" -> timeoutMs.toString))
      } finally {
        context.markTaskCompleted(None)
      }
    }
  }

  test("cleanupResources releases queued pooled buffers") {
    withSpark(new SparkContext("local", "StreamingShuffleWriterSuite", newConf())) { sc =>
      val context = createTaskContext(sc.conf, 0)
      val writer = newWriter(sc, context)
      val buf = Unpooled.buffer(16)
      writer.bufferPool.offerLast(buf)
      buf.refCnt() should be(1)
      writer.bufferPool.size() should be(1)

      // cleanupResources is idempotent; call it directly so we can observe the buffer's refcount.
      writer.cleanupResources()

      writer.bufferPool.size() should be(0)
      buf.refCnt() should be(0)
      // The task-completion listener will call cleanupResources again (a no-op now).
      context.markTaskCompleted(None)
    }
  }

  test("checksum is computed and embedded in the DataMessage sent on the wire") {
    val conf = newConf().set(STREAMING_SHUFFLE_CHECKSUM_ENABLED, true)
    withSpark(new SparkContext("local", "StreamingShuffleWriterSuite", conf)) { sc =>
      val context = createTaskContext(sc.conf, 0)
      try {
        val writer = newWriter(sc, context)
        val sentBuffers = new java.util.concurrent.CopyOnWriteArrayList[ByteBuf]()
        // Capture a copy of every buffer the writer sends (the original is released by the
        // transport layer after the write completes). The send completes synchronously since the
        // client future is already resolved.
        bindMockClient(writer, 0) { buf => sentBuffers.add(buf.copy()) }

        // Send two frames on the same shard to check that each starts a fresh checksum.
        for (value <- Seq(2, 3)) {
          val tsBuffer = writer.TimestampedBuffer(Unpooled.directBuffer(1024))
          tsBuffer.serializationStream.writeKey(1.asInstanceOf[Any])
          tsBuffer.serializationStream.writeValue(value.asInstanceOf[Any])
          tsBuffer.serializationStream.flush()
          writer.shards(0).send(tsBuffer)
        }

        sentBuffers.size() should be(2)
        sentBuffers.forEach { buf =>
          val decoded = StreamingShuffleMessage.decode(buf)
          try {
            decoded shouldBe a[DataMessage]
            val dataMessage = decoded.asInstanceOf[DataMessage]
            val payload = dataMessage.getRecordData()
            val expectedCrc = new CRC32C()
            expectedCrc.update(payload.nioBuffer(payload.readerIndex(), payload.readableBytes()))
            dataMessage.checksum should be(expectedCrc.getValue)
            dataMessage.checksum should not be 0L
          } finally {
            decoded.release()
            buf.release()
          }
        }
        // The mock released the sent buffer (as the transport would), so the writer's normal
        // recycling path ran (rawBuffer.refCnt() == 1) and recorded no error.
        writer.errorNotifier.getError() shouldBe empty
      } finally {
        context.markTaskCompleted(None)
      }
    }
  }

  test("write wakes promptly on final termination ack without busy-waiting") {
    withSpark(new SparkContext("local", "StreamingShuffleWriterSuite", newConf())) { sc =>
      val context = createTaskContext(sc.conf, 0)
      try {
        // Use a 1-minute fallback wait interval so write() can only finish within 5s via
        // notifyAckOrError() rather than periodic wait expiry.
        val writer = newWriter(sc, context, numPartitions = 2, ackWaitIntervalMs = 60000L)
        bindMockClient(writer, 0)(_ => ())
        bindMockClient(writer, 1)(_ => ())

        val writeDone = new java.util.concurrent.CompletableFuture[Unit]()
        val writeThread = new Thread(() => {
          try {
            writer.write(Iterator((0, 10), (1, 20)))
            writeDone.complete(())
          } catch {
            case t: Throwable => writeDone.completeExceptionally(t)
          }
        })
        writeThread.setDaemon(true)
        writeThread.start()

        eventually(Timeout(5.seconds)) {
          writer.shards(0).lastSentSequenceNum.get() should be(1L)
          writer.shards(1).lastSentSequenceNum.get() should be(1L)
          writeThread.getState should be(Thread.State.TIMED_WAITING)
        }
        writer.onTerminationAckReceived(0, 1L)
        writeDone.isDone should be(false)
        eventually(Timeout(5.seconds)) {
          writeThread.getState should be(Thread.State.TIMED_WAITING)
        }

        writer.onTerminationAckReceived(1, 1L)
        writeDone.get(5, java.util.concurrent.TimeUnit.SECONDS)
        writeThread.join(5000L)
      } finally {
        context.markTaskCompleted(None)
      }
    }
  }

  test("write wakes promptly from final termination-ack wait on ErrorNotifier and task failure") {
    val boom = new SparkException("boom")
    val triggers: Seq[
        (String, (StreamingShuffleWriter[Int, Int], TaskContextImpl) => Unit)] = Seq(
      ("errorNotifier", (writer, _) => writer.errorNotifier.markError(boom)),
      ("taskFailure", (_, ctx) => ctx.markTaskFailed(boom)))

    for ((label, trigger) <- triggers) {
      withClue(s"trigger=$label: ") {
        withSpark(new SparkContext("local", "StreamingShuffleWriterSuite", newConf())) { sc =>
          val context = createTaskContext(sc.conf, 0)
          try {
            val writer = newWriter(sc, context, numPartitions = 1, ackWaitIntervalMs = 60000L)
            bindMockClient(writer, 0)(_ => ())

            val writeError = new java.util.concurrent.CompletableFuture[Throwable]()
            val writeThread = new Thread(() => {
              try {
                writer.write(Iterator((0, 10)))
                writeError.complete(null)
              } catch {
                case t: Throwable => writeError.complete(t)
              }
            })
            writeThread.setDaemon(true)
            writeThread.start()

            eventually(Timeout(5.seconds)) {
              writer.shards(0).lastSentSequenceNum.get() should be(1L)
              writeThread.getState should be(Thread.State.TIMED_WAITING)
            }
            trigger(writer, context)

            val caught = writeError.get(5, java.util.concurrent.TimeUnit.SECONDS)
            caught should be theSameInstanceAs boom
            writeThread.join(5000L)
          } finally {
            context.markTaskCompleted(None)
          }
        }
      }
    }
  }

  test("write exits final termination-ack wait on cooperative task kill without thread interrupt") {
    withSpark(new SparkContext("local", "StreamingShuffleWriterSuite", newConf())) { sc =>
      val context = createTaskContext(sc.conf, 0)
      try {
        val writer = newWriter(sc, context, numPartitions = 1)
        bindMockClient(writer, 0)(_ => ())

        val writeError = new java.util.concurrent.CompletableFuture[Throwable]()
        val writeThread = new Thread(() => {
          try {
            writer.write(Iterator((0, 10)))
            writeError.complete(null)
          } catch {
            case t: Throwable => writeError.complete(t)
          }
        })
        writeThread.setDaemon(true)
        writeThread.start()

        eventually(Timeout(5.seconds)) {
          writer.shards(0).lastSentSequenceNum.get() should be(1L)
        }
        // Mark the task context interrupted cooperatively without interrupting writeThread.
        context.markInterrupted("cancelled cooperatively")

        val caught = writeError.get(5, java.util.concurrent.TimeUnit.SECONDS)
        caught shouldBe a[TaskKilledException]
        caught.asInstanceOf[TaskKilledException].reason should be("cancelled cooperatively")
        writeThread.join(5000L)
      } finally {
        context.markTaskCompleted(None)
      }
    }
  }

  test("writer exits backpressure wait when task is interrupted") {
    val conf = newConf().set(STREAMING_SHUFFLE_NETWORK_BUFFER_SIZE, 1024)
    withSpark(new SparkContext("local", "StreamingShuffleWriterSuite", conf)) { sc =>
      val context = createTaskContext(sc.conf, 0)
      try {
        val writer = newWriter(sc, context)
        // Bind a client whose writes stay in flight (never firing the completion listener that
        // releases semaphore permits), so the writer blocks on backpressure in newBuffer().
        val client = mock[TransportClient]
        val channel = mock[Channel]
        val channelConfig = mock[ChannelConfig]
        val pendingFuture = mock[ChannelFuture]
        val inFlight = new java.util.concurrent.CopyOnWriteArrayList[ByteBuf]()
        val buffersSent = new java.util.concurrent.CountDownLatch(2)
        when(client.getChannel).thenReturn(channel)
        when(channel.config).thenReturn(channelConfig)
        when(pendingFuture.addListener(any[GenericFutureListener[ChannelFuture]]))
          .thenReturn(pendingFuture)
        when(client.send(any[ByteBuf])).thenAnswer { invocation =>
          inFlight.add(invocation.getArgument[ByteBuf](0))
          buffersSent.countDown()
          pendingFuture
        }
        writer.transportServerHandler.futureClients(0).complete(client)

        val interruptor = new Thread(() => {
          buffersSent.await(10, java.util.concurrent.TimeUnit.SECONDS)
          Thread.sleep(50)
          context.markInterrupted("job group cancelled")
        })
        interruptor.setDaemon(true)
        interruptor.start()
        try {
          val error = intercept[TaskKilledException] {
            writer.write((1 to 5000).iterator.map(i => (i, i)))
          }
          assert(error.reason == "job group cancelled")
        } finally {
          inFlight.forEach(_.release())
        }
      } finally {
        context.markTaskCompleted(None)
      }
    }
  }

  test("writer exits termination-ack wait when task is interrupted") {
    withSpark(new SparkContext("local", "StreamingShuffleWriterSuite", newConf())) { sc =>
      val context = createTaskContext(sc.conf, 0)
      try {
        val writer = newWriter(sc, context)
        val termSent = new java.util.concurrent.CountDownLatch(1)
        bindMockClient(writer, 0) { buf =>
          val decoded = StreamingShuffleMessage.decode(buf.copy())
          try {
            if (decoded.isInstanceOf[TerminationControlMessage]) {
              termSent.countDown()
            }
          } finally {
            decoded.release()
          }
        }
        val interruptor = new Thread(() => {
          termSent.await(10, java.util.concurrent.TimeUnit.SECONDS)
          Thread.sleep(50)
          context.markInterrupted("job group cancelled")
        })
        interruptor.setDaemon(true)
        interruptor.start()
        val error = intercept[TaskKilledException] {
          writer.write(Iterator.single((1, 2)))
        }
        assert(error.reason == "job group cancelled")
      } finally {
        context.markTaskCompleted(None)
      }
    }
  }
}
