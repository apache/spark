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

package org.apache.spark.sql.execution.externalUDF

import java.nio.file.Paths

import org.apache.spark.udf.worker.{DirectWorker, ProcessCallable, UDFProtoCommunicationPattern,
  UDFWorkerDataFormat, UDFWorkerProperties, UDFWorkerSpecification, UnixDomainSocket,
  WorkerCapabilities, WorkerConnectionSpec, WorkerEnvironment}
import org.apache.spark.udf.worker.grpc.testing.EchoGrpcWorkerMain

/**
 * A worker process for scalar external UDFs in tests: [[EchoGrpcWorkerMain]], which returns each
 * input value, so a UDF that runs in it is the identity on its single argument.
 */
object EchoExternalUDFWorker {

  /** Whether the worker can start here. Pass to `assume` with [[unavailableMessage]]. */
  def available: Boolean = EchoGrpcWorkerMain.udsTransportAvailable

  val unavailableMessage: String =
    "Netty UDS native transport (epoll on Linux or kqueue on macOS) is required"

  /** The specification of a worker that runs [[EchoGrpcWorkerMain]] in a new JVM. */
  def spec: UDFWorkerSpecification = {
    val runner = ProcessCallable.newBuilder()
      .addCommand(Paths.get(System.getProperty("java.home"), "bin", "java").toString)
      .addCommand("-cp")
      .addCommand(System.getProperty("java.class.path"))
      .addCommand(classOf[EchoGrpcWorkerMain.type].getName.stripSuffix("$"))
    UDFWorkerSpecification.newBuilder()
      .setEnvironment(WorkerEnvironment.newBuilder())
      .setCapabilities(WorkerCapabilities.newBuilder()
        .addSupportedDataFormats(UDFWorkerDataFormat.ARROW)
        .addSupportedCommunicationPatterns(UDFProtoCommunicationPattern.BIDIRECTIONAL_STREAMING))
      .setDirect(DirectWorker.newBuilder()
        .setRunner(runner)
        .setProperties(UDFWorkerProperties.newBuilder()
          .setConnection(WorkerConnectionSpec.newBuilder()
            .setUnixDomainSocket(UnixDomainSocket.getDefaultInstance))
          .setInitializationTimeoutMs(30000)))
      .build()
  }
}
