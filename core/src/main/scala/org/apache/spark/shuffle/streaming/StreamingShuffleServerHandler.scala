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

import java.nio.ByteBuffer
import java.util.concurrent.CompletableFuture

import io.netty.buffer.{ByteBuf, Unpooled}

import org.apache.spark.TaskContext
import org.apache.spark.internal.LogKeys
import org.apache.spark.network.client.{RpcResponseCallback, TransportClient}
import org.apache.spark.network.server.{OneForOneStreamManager, RpcHandler, StreamManager}
import org.apache.spark.network.shuffle.streaming.{CreditControlMessage, StreamingShuffleMessage, TerminationAckMessage}
import org.apache.spark.util.ErrorNotifier

/**
 * The workflow of the server handler is the following:
 *
 * 1. Unfulfilled futures are created for each reader client.
 *
 * 2. Shuffle writer receives credit control message from shuffle reader A.
 *    This allows shuffle writer to know that this channel is for communication
 *    with shuffle reader A, allowing the relevant client future to be fulfilled.
 *    This synchronously triggers any pending completion stages; the writer will
 *    queue messages as completion stages until a connection is established.
 *
 *  3. The StreamingShuffleWriter will chain completion stages until it notices
 *     that the future is complete. When it does, it will invoke TransportClient.send directly.
 *
 *  4. The StreamingShuffleWriter limits the number of in-flight messages by acquiring
 *     a semaphore when new buffers are allocated, releasing it when the netty callback
 *     for that buffer is invoked.
 */
class StreamingShuffleServerHandler(
    onTerminationAckReceived: (Int, Long) => Unit,
    shuffleId: Int,
    // One reader per reduce partition, so this equals the writer's numPartitions.
    numReaders: Int,
    val context: TaskContext,
    errorNotifier: ErrorNotifier) extends RpcHandler with TaskContextAwareLogging {

  val futureClients: Array[CompletableFuture[TransportClient]] =
    Array.fill(numReaders)(new CompletableFuture[TransportClient]())

  private val streamManager = new OneForOneStreamManager()

  setShuffleIdForLogging(shuffleId)

  private def isConnectionOf(readerId: Int, client: TransportClient): Boolean = {
    val f = futureClients(readerId)
    f.isDone && !f.isCompletedExceptionally && (f.join() eq client)
  }

  private def isRegisteredReader(client: TransportClient): Boolean =
    futureClients.indices.exists(isConnectionOf(_, client))

  override def receive(
      client: TransportClient,
      message: ByteBuffer,
      callback: RpcResponseCallback): Unit = {
    var buf: ByteBuf = null
    var shuffleMessage: StreamingShuffleMessage = null
    try {
      buf = Unpooled.wrappedBuffer(message)
      shuffleMessage = StreamingShuffleMessage.decode(buf)

      shuffleMessage match {
        case creditControlMessage: CreditControlMessage =>
          val readerId = creditControlMessage.shuffleReaderId
          if (!isConnectionOf(readerId, client) && !futureClients(readerId).complete(client)) {
            throw new IllegalStateException(s"Shuffle reader $readerId cannot register on this " +
              "connection: it is registered on another connection or no longer awaited.")
          }
        case terminationAck: TerminationAckMessage =>
          if (!isConnectionOf(terminationAck.shuffleReaderId, client)) {
            throw new IllegalStateException("Termination ack for shuffle reader " +
              s"${terminationAck.shuffleReaderId} is not from the connection of that reader.")
          }
          logInfo(
            log"Received termination ack message from shuffle reader " +
              log"${MDC(LogKeys.SHUFFLE_READER_ID, terminationAck.shuffleReaderId)}"
          )
          onTerminationAckReceived(terminationAck.shuffleReaderId, terminationAck.getSeqNum)
        case _ =>
          throw new IllegalArgumentException(
            s"Unexpected message type in ShuffleServerHandler: " +
              s"${shuffleMessage.messageType()}"
          )
      }
    } catch {
      case (ex: Throwable) if isRegisteredReader(client) =>
        logError(log"Streaming shuffle server handler receive failed", ex)
        errorNotifier.markError(ex)
      case (ex: Throwable) =>
        logWarning(log"Streaming shuffle server handler closes the connection from " +
          log"${MDC(LogKeys.SOCKET_ADDRESS, client.getSocketAddress)}, which is not a registered " +
          log"shuffle reader, after a message on it failed: ${MDC(LogKeys.ERROR, ex)}")
        client.getChannel.close()
    } finally {
      if (shuffleMessage != null) {
        shuffleMessage.release()
      }
      if (buf != null) {
        buf.release()
      }
    }
  }

  override def exceptionCaught(cause: Throwable, client: TransportClient): Unit = {
    // Only an error on a registered reader's connection fails the writer. Any other connection,
    // e.g. a client of another service that reached this port after the OS reused it, carries
    // none of this writer's data. The transport layer closes it after this call, so a reader
    // that has not registered yet sees the close and fails its own task.
    if (isRegisteredReader(client)) {
      logError(log"Streaming shuffle server handler caught exception.", cause)
      errorNotifier.markError(cause)
    } else {
      logWarning(log"Streaming shuffle server handler ignored an exception in connection from " +
        log"${MDC(LogKeys.SOCKET_ADDRESS, client.getSocketAddress)}, which is not a registered " +
        log"shuffle reader. The connection will be closed.")
    }
  }

  // not needed for streaming shuffle
  // cannot throw UnsupportedException because this function will be called
  // even if this feature is not used.
  // It must not be null either: with authentication, it is called when a connection closes.
  override def getStreamManager: StreamManager = streamManager
}
