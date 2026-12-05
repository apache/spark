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
package org.apache.spark.sql.connect.client

import java.util.concurrent.atomic.AtomicBoolean

import scala.jdk.CollectionConverters._

import com.google.protobuf.GeneratedMessage
import com.google.rpc.ErrorInfo
import io.grpc.{Status, StatusRuntimeException}
import io.grpc.protobuf.StatusProto
import io.grpc.stub.StreamObserver

import org.apache.spark.internal.Logging
import org.apache.spark.sql.util.{CloseableIterator, WrappedCloseableIterator}

// This is common logic to be shared between different stub instances to keep the server-side
// session id and to validate responses as seen by the client.
class ResponseValidator extends Logging {

  // Server side session ID, used to detect if the server side session changed. This is set upon
  // receiving the first response from the server. This value is used only for executions that
  // do not use server-side streaming.
  @volatile private var serverSideSessionId: Option[String] = None

  // A session becomes inactive if it changes, is closed by the server, or is no longer found
  // after the client has observed its server-side ID.
  private val isSessionActive: AtomicBoolean = new AtomicBoolean(true)

  // Returns the server side session ID, used to send it back to the server in the follow-up
  // requests so the server can validate it session id against the previous requests.
  def getServerSideSessionId: Option[String] = serverSideSessionId

  /**
   * Hijacks the stored server side session ID with the given suffix. Used for testing to make
   * sure that server is validating the session ID.
   */
  private[sql] def hijackServerSideSessionIdForTesting(suffix: String): Unit = {
    serverSideSessionId = Some(serverSideSessionId.getOrElse("") + suffix)
  }

  /**
   * Returns the locally tracked session validity without contacting the server. A true result
   * does not guarantee that the server-side session is still available.
   */
  private[sql] def isSessionValid: Boolean = {
    // An active session is considered valid.
    isSessionActive.getAcquire
  }

  private[client] def invalidateSessionOnError(error: Throwable): Unit = error match {
    case e: StatusRuntimeException if e.getStatus.getCode == Status.Code.INTERNAL =>
      val errorClass = Option(StatusProto.fromThrowable(e)).flatMap { status =>
        status.getDetailsList.asScala
          .find(_.is(classOf[ErrorInfo]))
          .map(_.unpack(classOf[ErrorInfo]).getMetadataOrDefault("errorClass", ""))
      }
      errorClass match {
        case Some("INVALID_HANDLE.SESSION_CHANGED" | "INVALID_HANDLE.SESSION_CLOSED") =>
          isSessionActive.setRelease(false)
        case Some("INVALID_HANDLE.SESSION_NOT_FOUND") if serverSideSessionId.isDefined =>
          isSessionActive.setRelease(false)
        case _ =>
      }
    case _ =>
  }

  private def withSessionErrorHandling[T](fn: => T): T = {
    try {
      fn
    } catch {
      case e: StatusRuntimeException =>
        invalidateSessionOnError(e)
        throw e
    }
  }

  def verifyResponse[RespT <: GeneratedMessage](fn: => RespT): RespT = {
    val response = withSessionErrorHandling(fn)
    val field = response.getDescriptorForType.findFieldByName("server_side_session_id")
    // If the field does not exist, we ignore it. New / Old message might not contain it and this
    // behavior allows us to be compatible.
    if (field != null && response.hasField(field)) {
      val value = response.getField(field).asInstanceOf[String]
      // Ignore, if the value is unset.
      if (value != null && value.nonEmpty) {
        serverSideSessionId match {
          case Some(id) =>
            if (value != id) {
              isSessionActive.setRelease(false)
              throw new IllegalStateException(
                s"Server side session ID changed from $id to $value")
            }
          case _ =>
            synchronized {
              serverSideSessionId = Some(value)
            }
        }
      }
    } else {
      logDebug("Server side session ID field not found in response - Ignoring.")
    }
    response
  }

  /**
   * Wraps an existing iterator with another closeable iterator that verifies the response. This
   * is needed for server-side streaming calls that are converted to iterators.
   */
  def wrapIterator[T <: GeneratedMessage, V <: CloseableIterator[T]](
      inner: V): WrappedCloseableIterator[T] = {
    new WrappedCloseableIterator[T] {

      override def innerIterator: Iterator[T] = inner

      override def hasNext: Boolean = withSessionErrorHandling(innerIterator.hasNext)

      override def next(): T = {
        verifyResponse {
          innerIterator.next()
        }
      }
    }
  }

  /**
   * Wraps an existing stream observer with another stream observer that verifies the response.
   * This is necessary for client-side streaming calls.
   */
  def wrapStreamObserver[T <: GeneratedMessage](inner: StreamObserver[T]): StreamObserver[T] = {
    new StreamObserver[T] {
      private val innerObserver = inner
      override def onNext(value: T): Unit = {
        try {
          innerObserver.onNext(verifyResponse(value))
        } catch {
          case e: Exception =>
            onError(e)
        }
      }
      override def onError(t: Throwable): Unit = {
        innerObserver.onError(t)
      }
      override def onCompleted(): Unit = {
        innerObserver.onCompleted()
      }
    }
  }

}
