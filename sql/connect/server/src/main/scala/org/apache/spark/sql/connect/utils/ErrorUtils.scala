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

package org.apache.spark.sql.connect.utils

import java.util.UUID

import scala.annotation.tailrec
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._
import scala.util.Try
import scala.util.control.NonFatal

import com.google.protobuf.{Any => ProtoAny}
import com.google.rpc.{Code => RPCCode, ErrorInfo, Status => RPCStatus}
import io.grpc.{Metadata, ServerCall, Status, StatusRuntimeException}
import io.grpc.protobuf.StatusProto
import io.grpc.stub.StreamObserver
import org.json4s.JsonDSL._
import org.json4s.jackson.JsonMethods

import org.apache.spark.{QueryContextType, SparkEnv, SparkException, SparkThrowable, SparkThrowableHelper}
import org.apache.spark.api.python.PythonException
import org.apache.spark.connect.proto.FetchErrorDetailsResponse
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.{OP_TYPE, SESSION_ID, USER_ID}
import org.apache.spark.internal.config.ConfigEntry
import org.apache.spark.sql.connect.config.Connect
import org.apache.spark.sql.connect.service.{ExecuteEventsManager, SessionHolder, SessionKey, SparkConnectService}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.Utils

private[connect] object ErrorUtils extends Logging {

  private def compatibleErrorClass(error: SparkThrowable): (String, Map[String, String]) = {
    val parameters = Option(error.getMessageParameters)
      .map(_.asScala.toMap)
      .getOrElse(Map.empty[String, String])
    if (error.getCondition == "FAILED_JDBC.WRITE") {
      // Connect clients have no negotiated error-catalog capability. Keep the URL supplied
      // by the WRITE error; it has already been redacted by JDBCOptions.
      (
        "FAILED_JDBC.UNCLASSIFIED",
        Map(
          "url" -> parameters.getOrElse("url", "jdbc:"),
          "message" -> s"Write rows to the table ${parameters.getOrElse("tableName", "")}."))
    } else {
      (error.getCondition, parameters)
    }
  }

  private def compatibleErrorMessage(error: Throwable): String = error match {
    case sparkThrowable: SparkThrowable if sparkThrowable.getCondition == "FAILED_JDBC.WRITE" =>
      val (errorClass, parameters) = compatibleErrorClass(sparkThrowable)
      // Python clients retain the server message, while Scala clients render the condition.
      // Both channels must name the projected condition that an older client can reconstruct.
      SparkThrowableHelper.getMessage(errorClass, parameters)
    case _ => error.getMessage
  }

  private def allClasses(cl: Class[_]): Seq[Class[_]] = {
    val classes = ArrayBuffer.empty[Class[_]]
    if (cl != null && !cl.equals(classOf[java.lang.Object])) {
      classes.append(cl) // Includes itself.
    }

    @tailrec
    def appendSuperClasses(clazz: Class[_]): Unit = {
      if (clazz == null || clazz.equals(classOf[java.lang.Object])) return
      classes.append(clazz.getSuperclass)
      appendSuperClasses(clazz.getSuperclass)
    }

    appendSuperClasses(cl)
    classes.toSeq
  }

  // The maximum length of the error chain.
  private[connect] val MAX_ERROR_CHAIN_LENGTH = 5

  /**
   * Convert Throwable to a sequence of protobuf Error messages.
   * @param st
   *   the Throwable to be converted
   * @param serverStackTraceEnabled
   *   whether to return the server stack trace.
   * @return
   *   A tuple of (rootErrorIdx, sequence of FetchErrorDetailsResponse.Error)
   */
  private[connect] def throwableToProtoErrors(
      st: Throwable,
      serverStackTraceEnabled: Boolean = false): (Int, Seq[FetchErrorDetailsResponse.Error]) = {

    var currentError = st
    val buffer = mutable.Buffer.empty[FetchErrorDetailsResponse.Error]

    while (buffer.size < MAX_ERROR_CHAIN_LENGTH && currentError != null) {
      val builder = FetchErrorDetailsResponse.Error
        .newBuilder()
        .setMessage(
          Option(compatibleErrorMessage(currentError))
            .filter(_.nonEmpty)
            .getOrElse(currentError.getClass.getName))
        .addAllErrorTypeHierarchy(
          ErrorUtils.allClasses(currentError.getClass).map(_.getName).asJava)

      if (serverStackTraceEnabled) {
        builder.addAllStackTrace(
          currentError.getStackTrace
            .map { stackTraceElement =>
              val stackTraceBuilder = FetchErrorDetailsResponse.StackTraceElement
                .newBuilder()
                .setDeclaringClass(stackTraceElement.getClassName)
                .setMethodName(stackTraceElement.getMethodName)
                .setLineNumber(stackTraceElement.getLineNumber)

              if (stackTraceElement.getFileName != null) {
                stackTraceBuilder.setFileName(stackTraceElement.getFileName)
              }

              stackTraceBuilder.build()
            }
            .toImmutableArraySeq
            .asJava)
      }

      currentError match {
        case sparkThrowable: SparkThrowable =>
          val sparkThrowableBuilder = FetchErrorDetailsResponse.SparkThrowable
            .newBuilder()
          val (errorClass, parameters) = compatibleErrorClass(sparkThrowable)
          if (errorClass != null) {
            sparkThrowableBuilder.setErrorClass(errorClass)
          }
          for (queryCtx <- sparkThrowable.getQueryContext) {
            val builder = FetchErrorDetailsResponse.QueryContext
              .newBuilder()
            val context = if (queryCtx.contextType() == QueryContextType.SQL) {
              builder
                .setContextType(FetchErrorDetailsResponse.QueryContext.ContextType.SQL)
                .setObjectType(queryCtx.objectType())
                .setObjectName(queryCtx.objectName())
                .setStartIndex(queryCtx.startIndex())
                .setStopIndex(queryCtx.stopIndex())
                .setFragment(queryCtx.fragment())
                .setSummary(queryCtx.summary())
                .build()
            } else {
              builder
                .setContextType(FetchErrorDetailsResponse.QueryContext.ContextType.DATAFRAME)
                .setFragment(queryCtx.fragment())
                .setCallSite(queryCtx.callSite())
                .setSummary(queryCtx.summary())
                .build()
            }
            sparkThrowableBuilder.addQueryContexts(context)
          }
          if (sparkThrowable.getSqlState != null) {
            sparkThrowableBuilder.setSqlState(sparkThrowable.getSqlState)
          }
          // Add breaking change info if present
          if (sparkThrowable.getBreakingChangeInfo != null) {
            val breakingChangeInfo = sparkThrowable.getBreakingChangeInfo
            val breakingChangeInfoBuilder = FetchErrorDetailsResponse.BreakingChangeInfo
              .newBuilder()
            import scala.jdk.CollectionConverters._
            breakingChangeInfoBuilder
              .addAllMigrationMessage(breakingChangeInfo.migrationMessage.asJava)
            if (breakingChangeInfo.mitigationConfig.isDefined) {
              val mitigationConfig = breakingChangeInfo.mitigationConfig.get
              val mitigationConfigBuilder = FetchErrorDetailsResponse.MitigationConfig
                .newBuilder()
                .setKey(mitigationConfig.key)
                .setValue(mitigationConfig.value)
              breakingChangeInfoBuilder.setMitigationConfig(mitigationConfigBuilder.build())
            }
            breakingChangeInfoBuilder.setNeedsAudit(breakingChangeInfo.needsAudit)
            sparkThrowableBuilder.setBreakingChangeInfo(breakingChangeInfoBuilder.build())
          }
          // The SparkThrowable interface's default getMessageParameters returns an empty
          // map, but a faulty override may return null. Guard against that so the
          // FetchErrorDetails RPC doesn't crash with a NullPointerException.
          val messageParameters = sparkThrowable.getMessageParameters
          if (messageParameters != null) {
            sparkThrowableBuilder.putAllMessageParameters(parameters.asJava)
          }
          builder.setSparkThrowable(sparkThrowableBuilder.build())
        case _ =>
      }

      val causeIdx = buffer.size + 1

      if (causeIdx < MAX_ERROR_CHAIN_LENGTH && currentError.getCause != null) {
        builder.setCauseIdx(causeIdx)
      }

      buffer.append(builder.build())

      currentError = currentError.getCause
    }

    (0, buffer.toSeq)
  }

  /**
   * Convert Throwable to a protobuf message FetchErrorDetailsResponse.
   * @param st
   *   the Throwable to be converted
   * @param serverStackTraceEnabled
   *   whether to return the server stack trace.
   * @return
   *   FetchErrorDetailsResponse
   */
  private[connect] def throwableToFetchErrorDetailsResponse(
      st: Throwable,
      serverStackTraceEnabled: Boolean = false): FetchErrorDetailsResponse = {

    val (rootErrorIdx, errors) = throwableToProtoErrors(st, serverStackTraceEnabled)

    FetchErrorDetailsResponse
      .newBuilder()
      .setRootErrorIdx(rootErrorIdx)
      .addAllErrors(errors.asJava)
      .build()
  }

  /**
   * This is a helper method that can be used by any GRPC handler to convert existing Throwables
   * into GRPC conform status objects.
   *
   * @param st
   * @param sessionHolderOpt
   * @return
   */
  private[connect] def buildStatusFromThrowable(
      st: Throwable,
      sessionHolderOpt: Option[SessionHolder]): RPCStatus = {
    val errorInfo = ErrorInfo
      .newBuilder()
      .setReason(st.getClass.getName)
      .setDomain("org.apache.spark")
      .putMetadata(
        "classes",
        JsonMethods.compact(JsonMethods.render(allClasses(st.getClass).map(_.getName))))

    val maxMetadataSize = SparkEnv.get.conf.get(Connect.CONNECT_GRPC_MAX_METADATA_SIZE)
    // Add the SQL State and Error Class to the response metadata of the ErrorInfoObject.
    st match {
      case e: SparkThrowable =>
        val state = e.getSqlState
        if (state != null && state.nonEmpty) {
          errorInfo.putMetadata("sqlState", state)
        }
        val errorClass = e.getCondition
        if (errorClass != null && errorClass.nonEmpty) {
          val (compatibleClass, compatibleParameters) = compatibleErrorClass(e)
          val messageParameters =
            JsonMethods.compact(JsonMethods.render(map2jvalue(compatibleParameters)))
          if (messageParameters.length <= maxMetadataSize) {
            errorInfo.putMetadata("errorClass", compatibleClass)
            errorInfo.putMetadata("messageParameters", messageParameters)
          }
        }
      case _ =>
    }

    // The SQLConf of a session throws on every access if it could not be built, e.g. when the
    // server has an invalid value for a SQL config. Such a session has no configs of its own, so
    // read the server's Spark config instead of failing again and hiding the original error.
    def isEnabled(entry: ConfigEntry[Boolean]): Boolean = sessionHolderOpt.exists { holder =>
      Try(holder.session.sqlConf.getConf(entry))
        .orElse(Try(SparkEnv.get.conf.get(entry)))
        .getOrElse(false)
    }
    val enrichErrorEnabled = isEnabled(Connect.CONNECT_ENRICH_ERROR_ENABLED)
    if (enrichErrorEnabled) {
      // Generate a new unique key for this exception.
      val errorId = UUID.randomUUID().toString

      errorInfo.putMetadata("errorId", errorId)

      sessionHolderOpt.get.errorIdToError
        .put(errorId, st)
    }

    lazy val stackTrace = Option(Utils.stackTraceToString(st))
    val stackTraceEnabled = isEnabled(SQLConf.PYSPARK_JVM_STACKTRACE_ENABLED)
    val withStackTrace =
      if (stackTraceEnabled && stackTrace.nonEmpty) {
        val maxSize = Math.min(
          SparkEnv.get.conf.get(Connect.CONNECT_JVM_STACK_TRACE_MAX_SIZE),
          maxMetadataSize)
        errorInfo.putMetadata("stackTrace", Utils.abbreviate(stackTrace.get, maxSize.toInt))
      } else {
        errorInfo
      }

    RPCStatus
      .newBuilder()
      .setCode(RPCCode.INTERNAL_VALUE)
      .addDetails(ProtoAny.pack(withStackTrace.build()))
      .setMessage(errorDescription(st))
      .build()
  }

  private def isPythonExecutionException(se: SparkException): Boolean = {
    // See also pyspark.errors.exceptions.captured.convert_exception in PySpark.
    se.getCause != null && se.getCause
      .isInstanceOf[PythonException] && se.getCause.getStackTrace
      .exists(_.toString.contains("org.apache.spark.sql.execution.python"))
  }

  /**
   * Returns a non-empty description for the given throwable: its abbreviated message when one is
   * present, and its fully qualified class name otherwise. Both the INTERNAL status built for a
   * non-fatal throwable and the UNKNOWN fallback status use this, so that a client never receives
   * an error whose description is empty.
   */
  private def errorDescription(e: Throwable): String = {
    val message = compatibleErrorMessage(e)
    if (message != null && message.nonEmpty) {
      Utils.abbreviate(message, 2048)
    } else {
      e.getClass.getName
    }
  }

  /**
   * Process an error by retrieving session context, converting to gRPC status, logging, posting
   * events, and executing callbacks. This is the core error handling logic shared by both
   * StreamObserver and ServerCall variants.
   *
   * @param opType
   *   The operation type (analysis, execution, planDecompression, etc.)
   * @param userId
   *   The user id
   * @param sessionId
   *   The session id
   * @param st
   *   The throwable to process
   * @param events
   *   Optional ExecuteEventsManager to report failures (None for interceptors)
   * @param isInterrupted
   *   Whether the error was caused by interruption
   * @param callback
   *   Optional callback to execute after processing
   * @return
   *   Tuple of (original throwable, wrapped StatusRuntimeException)
   */
  private def processErrorCommon(
      opType: String,
      userId: String,
      sessionId: String,
      st: Throwable,
      events: Option[ExecuteEventsManager] = None,
      isInterrupted: Boolean = false,
      callback: Option[() => Unit] = None): (Throwable, StatusRuntimeException) = {

    // SessionHolder may not be present, e.g. if the session was already closed.
    // When SessionHolder is not present error details will not be available for FetchErrorDetails.
    val sessionHolderOpt =
      SparkConnectService.sessionManager.getIsolatedSessionIfPresent(
        SessionKey(userId, sessionId))
    if (sessionHolderOpt.isEmpty) {
      logWarning(
        log"SessionHolder not found during error handling for " +
          log"${MDC(OP_TYPE, opType)}. " +
          log"UserId: ${MDC(USER_ID, userId)}, SessionId: ${MDC(SESSION_ID, sessionId)}. " +
          log"Error details will not be available for FetchErrorDetails.")
    }

    def fallbackStatus(e: Throwable): StatusRuntimeException = {
      Status.UNKNOWN.withCause(e).withDescription(errorDescription(e)).asRuntimeException()
    }

    // Convert throwable to StatusRuntimeException with appropriate error metadata
    val wrapped: StatusRuntimeException = st match {
      case se: SparkException if isPythonExecutionException(se) =>
        StatusProto.toStatusRuntimeException(
          buildStatusFromThrowable(se.getCause, sessionHolderOpt))

      case e: Throwable if e.isInstanceOf[SparkThrowable] || NonFatal.apply(e) =>
        StatusProto.toStatusRuntimeException(buildStatusFromThrowable(e, sessionHolderOpt))

      // Linkage errors are excluded by NonFatal but still need structured JVM error details.
      case e: LinkageError =>
        try {
          StatusProto.toStatusRuntimeException(buildStatusFromThrowable(e, sessionHolderOpt))
        } catch {
          // Preserve the original error if constructing structured details also fails.
          case NonFatal(_) | _: LinkageError => fallbackStatus(e)
        }

      case e: Throwable => fallbackStatus(e)
    }

    // Log the error based on context
    if (events.isDefined) {
      // Errors thrown inside execution are user query errors, return then as INFO.
      logInfo(
        log"Spark Connect error during: ${MDC(OP_TYPE, opType)}. " +
          log"UserId: ${MDC(USER_ID, userId)}. SessionId: ${MDC(SESSION_ID, sessionId)}.",
        st)
    } else {
      // Other errors are server RPC errors, return them as ERROR.
      logError(
        log"Spark Connect RPC error during: ${MDC(OP_TYPE, opType)}. " +
          log"UserId: ${MDC(USER_ID, userId)}. SessionId: ${MDC(SESSION_ID, sessionId)}.",
        st)
    }

    // If ExecuteEventsManager is present, this is an execution error that needs to be
    // posted to it.
    events.foreach { executeEventsManager =>
      if (isInterrupted) {
        executeEventsManager.postCanceled()
      } else {
        executeEventsManager.postFailed(wrapped.getMessage)
      }
    }

    // Execute callback if present
    callback.foreach(_.apply())

    (st, wrapped)
  }

  /**
   * Common exception handling function for RPC methods. Closes the stream after the error has
   * been sent.
   *
   * @param opType
   *   String value indicating the operation type (analysis, execution)
   * @param observer
   *   The GRPC response observer.
   * @param userId
   *   The user id.
   * @param sessionId
   *   The session id.
   * @param events
   *   The ExecuteEventsManager if present to report about failures.
   * @param isInterrupted
   *   Whether the error is caused by an interruption or during execution.
   * @param callback
   *   Optional callback to be called after the error has been sent that allows to caller to
   *   execute additional cleanup logic.
   * @tparam V
   * @return
   */
  def handleError[V](
      opType: String,
      observer: StreamObserver[V],
      userId: String,
      sessionId: String,
      events: Option[ExecuteEventsManager] = None,
      isInterrupted: Boolean = false,
      callback: Option[() => Unit] = None): PartialFunction[Throwable, Unit] = {
    { case st: Throwable =>
      val (_, wrapped) =
        processErrorCommon(opType, userId, sessionId, st, events, isInterrupted, callback)
      observer.onError(wrapped)
    }
  }

  /**
   * Common exception handling function for interceptor-level errors. Closes the ServerCall after
   * the error has been sent.
   *
   * Note: Interceptors typically pass events=None since ExecuteEventsManager is not available at
   * the interceptor level.
   *
   * @param opType
   *   String value indicating the operation type (planDecompression, etc.)
   * @param call
   *   The ServerCall to close with error status
   * @param userId
   *   The user id
   * @param sessionId
   *   The session id
   * @tparam ReqT
   *   Request type
   * @tparam RespT
   *   Response type
   * @return
   *   PartialFunction for error handling
   */
  def handleError[ReqT, RespT](
      opType: String,
      call: ServerCall[ReqT, RespT],
      userId: String,
      sessionId: String): PartialFunction[Throwable, Unit] = { { case st: Throwable =>
    // Include method name in opType for better error logging
    val methodName = call.getMethodDescriptor.getBareMethodName
    val opTypeWithMethod = s"$opType [$methodName]"
    val (_, wrapped) = processErrorCommon(opTypeWithMethod, userId, sessionId, st)

    // Close ServerCall with error status and trailers
    val status = wrapped.getStatus
    val trailers = Option(wrapped.getTrailers).getOrElse(new Metadata())
    call.close(status, trailers)
  }
  }
}
