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

package org.apache.spark.sql.execution.datasources.jdbc

import java.sql.{Connection, SQLException, Statement}
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import org.apache.logging.log4j.Level
import org.mockito.Mockito.{doAnswer, doThrow, mock, never, verify}

import org.apache.spark.SparkFunSuite

/**
 * Tests the cancel wait and the cap on running statement cancels in [[JdbcInterruptCleanup]].
 * The JDBC statements and connections are mocks, so that a test can make a cancel block or fail
 * on purpose.
 */
class JdbcInterruptCleanupSuite extends SparkFunSuite {

  private val cancelWaitMs = 5000L

  /** Runs `body` and returns the warnings the cleanup logged meanwhile. */
  private def cleanupWarnings(body: => Unit): Seq[String] = {
    val appender = new LogAppender("JDBC interrupt cleanup warnings")
    withLogAppender(
        appender,
        loggerNames = Seq(JdbcInterruptCleanup.getClass.getName.stripSuffix("$")),
        level = Some(Level.WARN)) {
      body
    }
    appender.loggingEvents.filter(_.getLevel == Level.WARN)
      .map(_.getMessage.getFormattedMessage).toSeq
  }

  /** A statement whose `cancel()` opens `entered` and then blocks until `release` opens. */
  private def blockingStatement(entered: CountDownLatch, release: CountDownLatch): Statement = {
    val stmt = mock(classOf[Statement])
    doAnswer { _ =>
      entered.countDown()
      release.await(60, TimeUnit.SECONDS)
      null
    }.when(stmt).cancel()
    stmt
  }

  test("SPARK-62967: past the running-cancel cap, the cleanup closes without cancelling") {
    val runningCancels = new AtomicInteger(0)
    val cancelEntered = new CountDownLatch(1)
    val releaseCancel = new CountDownLatch(1)
    val stuckStmt = blockingStatement(cancelEntered, releaseCancel)
    val stuckConn = mock(classOf[Connection])
    val first = new Thread(() => JdbcInterruptCleanup.cancelAndClose(
      stuckStmt, stuckConn, cancelWaitMs, runningCancels, maxRunningCancels = 1))
    first.setDaemon(true)
    first.start()
    try {
      assert(cancelEntered.await(10, TimeUnit.SECONDS), "the first cleanup should cancel")
      val stmt = mock(classOf[Statement])
      val conn = mock(classOf[Connection])
      val warnings = cleanupWarnings {
        JdbcInterruptCleanup.cancelAndClose(
          stmt, conn, cancelWaitMs, runningCancels, maxRunningCancels = 1)
      }
      verify(stmt, never()).cancel()
      verify(conn).close()
      assert(runningCancels.get == 1, "only the blocked cancel should still be counted")
      assert(warnings.exists(_.contains("cancels may run at once")), s"warnings: $warnings")
    } finally {
      releaseCancel.countDown()
      first.join(cancelWaitMs + 10000)
    }
    assert(!first.isAlive)
    verify(stuckConn).close()
  }

  test("SPARK-62967: a cancel that returned or failed no longer counts toward the cap") {
    val runningCancels = new AtomicInteger(0)
    val failingStmt = mock(classOf[Statement])
    doThrow(new SQLException("cancel failed")).when(failingStmt).cancel()
    JdbcInterruptCleanup.cancelAndClose(
      failingStmt, mock(classOf[Connection]), cancelWaitMs, runningCancels, maxRunningCancels = 1)
    val stmt = mock(classOf[Statement])
    JdbcInterruptCleanup.cancelAndClose(
      stmt, mock(classOf[Connection]), cancelWaitMs, runningCancels, maxRunningCancels = 1)
    verify(failingStmt).cancel()
    verify(stmt).cancel()
    assert(runningCancels.get == 0)
  }

  test("SPARK-62967: a cancel that outlasts the wait is logged and the connection still closes") {
    val cancelEntered = new CountDownLatch(1)
    val releaseCancel = new CountDownLatch(1)
    val stmt = blockingStatement(cancelEntered, releaseCancel)
    val conn = mock(classOf[Connection])
    try {
      val warnings = cleanupWarnings {
        JdbcInterruptCleanup.cancelAndClose(
          stmt, conn, cancelWaitMs = 100, new AtomicInteger(0), maxRunningCancels = 1)
      }
      verify(conn).close()
      assert(warnings.exists(_.contains("did not return within 100 ms")), s"warnings: $warnings")
    } finally {
      releaseCancel.countDown()
    }
  }

  test("SPARK-62967: a cancel wait of 0 closes the connection at once and does not warn") {
    val cancelEntered = new CountDownLatch(1)
    val releaseCancel = new CountDownLatch(1)
    val stmt = blockingStatement(cancelEntered, releaseCancel)
    val conn = mock(classOf[Connection])
    try {
      val warnings = cleanupWarnings {
        JdbcInterruptCleanup.cancelAndClose(
          stmt, conn, cancelWaitMs = 0, new AtomicInteger(0), maxRunningCancels = 1)
      }
      // The cancel cannot have returned yet, because releaseCancel is still closed.
      verify(conn).close()
      assert(cancelEntered.await(10, TimeUnit.SECONDS), "the cleanup should still cancel")
      assert(warnings.isEmpty, s"warnings: $warnings")
    } finally {
      releaseCancel.countDown()
    }
  }

  test("SPARK-62967: a running-cancel cap of 0 closes without cancelling and does not warn") {
    val runningCancels = new AtomicInteger(0)
    val stmt = mock(classOf[Statement])
    val conn = mock(classOf[Connection])
    val warnings = cleanupWarnings {
      JdbcInterruptCleanup.cancelAndClose(
        stmt, conn, cancelWaitMs, runningCancels, maxRunningCancels = 0)
    }
    verify(stmt, never()).cancel()
    verify(conn).close()
    assert(runningCancels.get == 0)
    assert(warnings.isEmpty, s"warnings: $warnings")
  }
}
