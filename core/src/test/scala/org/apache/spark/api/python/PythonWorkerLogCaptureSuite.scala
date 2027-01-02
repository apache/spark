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

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets
import java.util.UUID

import org.apache.spark.{SharedSparkContext, SparkEnv, SparkFunSuite}
import org.apache.spark.storage.{PythonWorkerLogBlockId, PythonWorkerLogLine}
import org.apache.spark.util.ManualClock

class PythonWorkerLogCaptureSuite extends SparkFunSuite with SharedSparkContext {

  test("SPARK-61998: A worker's lines on both sides of closing all writers are kept") {
    val sessionId = UUID.randomUUID.toString
    val clock = new ManualClock(1000L)
    val capture = new PythonWorkerLogCapture(sessionId, clock = clock)
    val marker = "PYTHON_WORKER_LOGGING:42"
    val output = Seq(
      s"""$marker:{"n":1}""", "out 1",
      s"""$marker:{"n":2}""", s"$marker:", "out 2",
      s"""$marker:{"n":3}""", s"$marker:", "out 3")
    val in = capture.wrapInputStream(
      new ByteArrayInputStream(output.mkString("", "\n", "\n").getBytes(StandardCharsets.UTF_8)))
    val buffer = new Array[Byte](1024)
    // Each read processes the log lines before the next plain line and returns that line.
    def readPlainLine(): String = {
      val n = in.read(buffer)
      new String(buffer, 0, n, StandardCharsets.UTF_8).stripLineEnd
    }

    assert(readPlainLine() === "out 1")
    // As when a factory stop detaches the worker's writer while the worker is still logging: the
    // next line goes into a new writer, whose block is saved at the end marker in the same
    // millisecond as the detached writer's block.
    capture.closeAllWriters()
    assert(readPlainLine() === "out 2")
    // After the end marker, the worker's lines go into a new block too.
    clock.setTime(2000L)
    assert(readPlainLine() === "out 3")
    assert(in.read(buffer) === -1)

    val blockManager = SparkEnv.get.blockManager
    val blockIds = blockManager.getMatchingBlockIds {
      case id: PythonWorkerLogBlockId => id.sessionId == sessionId
      case _ => false
    }.distinct.map(_.asInstanceOf[PythonWorkerLogBlockId]).sortBy(_.lastLogTime)
    assert(blockIds.map(_.lastLogTime) === Seq(1000L, 1001L, 2000L))
    assert(blockIds.map(_.workerId).toSet === Set("42"))
    val messages = blockIds.map { id =>
      blockManager.get[PythonWorkerLogLine](id).get.data.toSeq
        .map(_.asInstanceOf[PythonWorkerLogLine].message)
    }
    assert(messages === Seq(Seq("""{"n":1}"""), Seq("""{"n":2}"""), Seq("""{"n":3}""")))
  }
}
