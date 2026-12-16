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

import java.sql.{Connection, Statement}
import java.util.concurrent.{CountDownLatch, ThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import scala.util.control.NonFatal

import org.apache.spark.TaskContext
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.{COUNT, TIMEOUT}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.{TaskInterruptListener, ThreadUtils}

/**
 * Cancels a killed JDBC task's statement and closes its connection off the kill path.
 *
 * Task interrupt listeners run inside `Task.kill`, under the JVM-wide `TaskContext` lock and
 * before the task thread is interrupted. JDBC driver calls can block there. Oracle's `isClosed()`
 * and `close()` wait for the connection lock that the task thread holds for its whole socket read,
 * and SQL Server's `close()` can wait for the server's next byte. While the listener waits, every
 * other task kill on the executor waits for the lock, and the task reaper never reaches its kill
 * timeout. So the listener only hands the cleanup to a daemon pool. `Statement.cancel()` comes
 * first: JDBC defines it for cancelling a statement that another thread is running, so it does not
 * wait for that thread, and it asks the server to abort the statement, which unblocks the read.
 * Closing the connection alone can leave the statement running on the server. A driver's
 * `cancel()` can itself block (MySQL sends KILL QUERY over a new connection), so the connection
 * is closed after the cancel returns or after the cancel wait, whichever comes first.
 *
 * A cancel that never returns keeps its pool thread, and for MySQL the connection it opened. The
 * pool is unbounded on purpose: with a bound, one stuck cleanup would delay every later one. So
 * only a limited number of cancels run at once; past that the cleanup only closes the connection.
 */
private[jdbc] object JdbcInterruptCleanup extends Logging {

  private lazy val cleanupPool: ThreadPoolExecutor =
    ThreadUtils.newDaemonCachedThreadPool("jdbc-interrupt-cleanup")

  /** The statement cancels running on this executor. Visible for tests. */
  private[jdbc] val runningCancels = new AtomicInteger(0)

  /**
   * Registers the cleanup listener. Call it on the task thread: it reads the cancel confs here,
   * because the listener runs on the killing thread, where SQLConf does not reflect the task's
   * session. Then check for a kill: if the task is already killed, the listener runs at once and
   * its cleanup races the task thread's next JDBC call, so the task must not start its query or
   * write.
   *
   * @param statement read when the task is killed, so a caller can register before it creates
   *                  the statement. Returns null when there is no statement yet.
   * @param finished read when the task is killed. True once the caller has closed the connection
   *                 itself, so there is nothing left to clean up.
   */
  def register(
      context: TaskContext,
      conn: Connection,
      statement: () => Statement,
      finished: () => Boolean): Unit = {
    val conf = SQLConf.get
    val cancelWaitMs = conf.getConf(SQLConf.JDBC_INTERRUPT_CLEANUP_CANCEL_WAIT_MS)
    val maxRunningCancels = conf.getConf(SQLConf.JDBC_INTERRUPT_CLEANUP_MAX_RUNNING_CANCELS)
    context.addTaskInterruptListener(new TaskInterruptListener {
      override def onTaskInterrupted(context: TaskContext, reason: String): Unit = {
        if (!finished()) {
          val stmt = statement()
          cleanupPool.execute(() =>
            cancelAndClose(stmt, conn, cancelWaitMs, runningCancels, maxRunningCancels))
        }
      }
    })
  }

  /**
   * Cancels `stmt` unless `maxRunningCancels` cancels counted by `runningCancels` are still
   * running, then closes `conn` once the cancel returns or after `cancelWaitMs`. A
   * `maxRunningCancels` of 0 never cancels, and a `cancelWaitMs` of 0 does not wait. Neither logs
   * a warning, since the conf asked for it. Tests pass their own counter.
   */
  private[jdbc] def cancelAndClose(
      stmt: Statement,
      conn: Connection,
      cancelWaitMs: Long,
      runningCancels: AtomicInteger,
      maxRunningCancels: Int): Unit = {
    try {
      if (stmt != null && maxRunningCancels > 0) {
        if (runningCancels.incrementAndGet() > maxRunningCancels) {
          runningCancels.decrementAndGet()
          logWarning(log"At most ${MDC(COUNT, maxRunningCancels)} JDBC statement cancels may " +
            log"run at once; closing the connection without cancelling its statement")
        } else {
          val cancelReturned = new CountDownLatch(1)
          try {
            cleanupPool.execute(() => {
              try {
                stmt.cancel()
              } catch {
                case NonFatal(e) =>
                  logWarning("Exception cancelling JDBC statement on task interrupt", e)
              } finally {
                runningCancels.decrementAndGet()
                cancelReturned.countDown()
              }
            })
          } catch {
            case t: Throwable =>
              runningCancels.decrementAndGet()
              throw t
          }
          if (cancelWaitMs > 0 && !cancelReturned.await(cancelWaitMs, TimeUnit.MILLISECONDS)) {
            logWarning(log"JDBC statement cancel did not return within " +
              log"${MDC(TIMEOUT, cancelWaitMs)} ms; closing the connection anyway")
          }
        }
      }
    } finally {
      try {
        conn.close()
      } catch {
        case NonFatal(e) =>
          logWarning("Exception closing JDBC connection on task interrupt", e)
      }
    }
  }
}
