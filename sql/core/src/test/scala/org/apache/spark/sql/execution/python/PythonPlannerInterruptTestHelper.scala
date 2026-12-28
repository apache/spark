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

package org.apache.spark.sql.execution.python

import java.io.File
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration._

import org.scalatest.concurrent.Eventually._

import org.apache.spark.SparkFunSuite

/**
 * Checks that an interrupt of the thread that runs a Python planning call ends the call.
 *
 * The Python code of the call writes the pid of its worker to a marker file and then blocks, as a
 * slow call to an external system would.
 */
trait PythonPlannerInterruptTestHelper { self: SparkFunSuite =>

  /**
   * Runs `plan` on a new thread, waits until its Python planning call writes its worker's pid to
   * `marker`, and interrupts the thread. Checks that the thread ends at once with an
   * `InterruptedException`, and that the Python worker exits. Fails at once if `plan` ends before
   * the marker holds a pid, with the failure of `plan` as the cause, if it has one.
   */
  protected def checkInterruptEndsPlanning(marker: File)(plan: => Unit): Unit = {
    val failure = new AtomicReference[Throwable]()
    val planner = new Thread(() => {
      try {
        plan
      } catch {
        case t: Throwable => failure.set(t)
      }
    })
    planner.start()
    try {
      val deadline = System.nanoTime() + 60.seconds.toNanos
      var workerPid = -1L
      while (workerPid < 0) {
        // The marker is read before the thread is checked, so a call that wrote it and then
        // ended is not taken for one that ended without it.
        val content = if (marker.exists()) Files.readString(marker.toPath).trim else ""
        if (content.nonEmpty) {
          workerPid = content.toLong
        } else if (!planner.isAlive) {
          Option(failure.get) match {
            case Some(cause) => fail("the planning call failed before it wrote the marker", cause)
            case None => fail("the planning call returned before it wrote the marker")
          }
        } else {
          assert(System.nanoTime() < deadline, "the planning call did not write the marker")
          Thread.sleep(100)
        }
      }
      planner.interrupt()
      planner.join(10000)
      assert(!planner.isAlive, "the planning thread did not end after its interrupt")
      eventually(timeout(30.seconds), interval(100.milliseconds)) {
        assert(
          !ProcessHandle.of(workerPid).filter(_.isAlive).isPresent,
          s"the Python worker $workerPid still runs")
      }
    } finally {
      // Without the interrupt handling, the thread ends only when the blocking call returns.
      planner.interrupt()
      planner.join(120000)
    }
    val causes = Iterator.iterate(failure.get)(_.getCause).takeWhile(_ != null).toSeq
    assert(causes.exists(_.isInstanceOf[InterruptedException]), s"unexpected failure: $causes")
  }
}
