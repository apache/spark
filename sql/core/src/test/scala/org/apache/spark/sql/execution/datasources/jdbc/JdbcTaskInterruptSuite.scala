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

import java.sql.{Connection, DatabaseMetaData, PreparedStatement, ResultSet, SQLException, SQLFeatureNotSupportedException}
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import scala.concurrent.duration._
import scala.util.control.NonFatal

import org.mockito.ArgumentMatchers._
import org.mockito.Mockito
import org.mockito.Mockito._

import org.apache.spark.{TaskContext, TaskContextImpl, TaskKilledException}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.util.CaseInsensitiveMap
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.jdbc.{JdbcDialect, JdbcDialects}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{IntegerType, StringType, StructField, StructType}

/**
 * Tests for JDBC task interrupt handling (SPARK-56019, SPARK-62967):
 * write path (`JdbcUtils.savePartition`) and read path (`JDBCRDD.compute`).
 * When a Spark task is killed, native JDBC socket reads (e.g. socketRead0) do not respond
 * to `Thread.interrupt()`; cancelling the statement and closing the JDBC connection, which the
 * `TaskInterruptListener` hands to a cleanup thread, unblocks the thread by causing the socket
 * to throw.
 */
class JdbcTaskInterruptSuite extends SharedSparkSession {

  private val testJdbcUrl = "jdbc:taskinterrupt:test"

  private def newWriteOptions(extra: Map[String, String] = Map.empty): JdbcOptionsInWrite = {
    new JdbcOptionsInWrite(CaseInsensitiveMap(Map(
      "url" -> testJdbcUrl,
      "dbtable" -> "t",
      "driver" -> "org.h2.Driver"
    ) ++ extra))
  }

  private def registerDialect(dialect: JdbcDialect): Unit = {
    JdbcDialects.unregisterDialect(dialect)
    JdbcDialects.registerDialect(dialect)
  }

  test("SPARK-56019: savePartition closes JDBC connection when task is interrupted") {
    val conn = mock(classOf[Connection])
    val metaData = mock(classOf[DatabaseMetaData])
    when(metaData.supportsTransactions()).thenReturn(false)
    when(conn.getMetaData).thenReturn(metaData)
    doNothing().when(conn).setAutoCommit(anyBoolean())
    doNothing().when(conn).setTransactionIsolation(anyInt())
    val stmt = mock(classOf[PreparedStatement])
    when(conn.prepareStatement(anyString())).thenReturn(stmt)
    doNothing().when(stmt).setQueryTimeout(anyInt())
    doNothing().when(stmt).setNull(anyInt(), anyInt())
    doNothing().when(stmt).setInt(anyInt(), anyInt())
    doNothing().when(stmt).setString(anyInt(), anyString())
    doNothing().when(stmt).addBatch()
    doNothing().when(stmt).close()

    // Block inside executeBatch to simulate a thread stuck in a native JDBC socket read.
    val blockInExecuteBatch = new CountDownLatch(1)
    val enteredExecuteBatch = new CountDownLatch(1)
    when(stmt.executeBatch()).thenAnswer { _ =>
      enteredExecuteBatch.countDown()
      blockInExecuteBatch.await(60, TimeUnit.SECONDS)
      // Simulate real driver behaviour: executeBatch throws when the connection is closed
      // underneath it (the interrupt listener calls conn.close() while this is blocking).
      throw new SQLException("Connection closed by interrupt")
    }

    val connClosedLatch = new CountDownLatch(1)
    doAnswer { _ => connClosedLatch.countDown(); null }.when(conn).close()

    val dialect = new JdbcDialect {
      override def canHandle(url: String): Boolean = url == testJdbcUrl
      override def createConnectionFactory(options: JDBCOptions): Int => Connection = _ => conn
    }
    registerDialect(dialect)
    try {
      val options = newWriteOptions()
      val schema = StructType(Seq(
        StructField("a", IntegerType),
        StructField("b", StringType)))
      val insertStmt = "INSERT INTO t (a, b) VALUES (?, ?)"
      val context = TaskContext.empty()
      var thrown: Option[Throwable] = None
      val saveThread = new Thread(() => {
        TaskContext.setTaskContext(context)
        try {
          JdbcUtils.savePartition(
            "t",
            Iterator(Row(1, "x")),
            schema,
            insertStmt,
            batchSize = 1,
            dialect,
            Connection.TRANSACTION_READ_COMMITTED,
            options)
        } catch {
          case e: Throwable => thrown = Some(e)
        } finally {
          TaskContext.unset()
        }
      })
      saveThread.start()
      assert(
        enteredExecuteBatch.await(10, TimeUnit.SECONDS),
        "savePartition should reach executeBatch")
      context.markInterrupted("test")
      assert(
        connClosedLatch.await(10, TimeUnit.SECONDS),
        "interrupt listener should close the JDBC connection")
      blockInExecuteBatch.countDown()
      saveThread.join(5000)
      assert(thrown.isDefined, "savePartition should throw after connection is closed")
      assert(
        thrown.get.isInstanceOf[SQLException] &&
          thrown.get.getMessage.contains("Connection closed by interrupt"),
        s"Expected SQLException from closed connection, got: ${thrown.get}")
    } finally {
      JdbcDialects.unregisterDialect(dialect)
    }
  }

  test("SPARK-56019: savePartition handles rollback exception when connection already closed") {
    val conn = mock(classOf[Connection])
    val metaData = mock(classOf[DatabaseMetaData])
    when(metaData.supportsTransactions()).thenReturn(true)
    when(metaData.getDefaultTransactionIsolation).thenReturn(Connection.TRANSACTION_READ_COMMITTED)
    when(metaData.supportsTransactionIsolationLevel(anyInt())).thenReturn(true)
    when(conn.getMetaData).thenReturn(metaData)
    when(conn.getAutoCommit).thenReturn(true)
    doNothing().when(conn).setAutoCommit(anyBoolean())
    doNothing().when(conn).setTransactionIsolation(anyInt())

    val stmt = mock(classOf[PreparedStatement])
    when(conn.prepareStatement(anyString())).thenReturn(stmt)
    doNothing().when(stmt).setQueryTimeout(anyInt())
    doNothing().when(stmt).setNull(anyInt(), anyInt())
    doNothing().when(stmt).setInt(anyInt(), anyInt())
    doNothing().when(stmt).setString(anyInt(), anyString())
    doNothing().when(stmt).addBatch()
    doNothing().when(stmt).close()

    var closedByListener = false
    val listenerClosed = new CountDownLatch(1)
    doAnswer { _ =>
      closedByListener = true
      listenerClosed.countDown()
      null
    }.when(conn).close()
    when(conn.isClosed).thenAnswer { _ => closedByListener }
    doThrow(new SQLException("Connection is closed")).when(conn).rollback()

    val blockBeforeExecuteBatch = new CountDownLatch(1)
    val enteredExecuteBatch = new CountDownLatch(1)
    when(stmt.executeBatch()).thenAnswer { _ =>
      enteredExecuteBatch.countDown()
      blockBeforeExecuteBatch.await(60, TimeUnit.SECONDS)
      throw new SQLException("executeBatch failed")
    }

    val dialect = new JdbcDialect {
      override def canHandle(url: String): Boolean = url == testJdbcUrl
      override def createConnectionFactory(options: JDBCOptions): Int => Connection = _ => conn
    }
    registerDialect(dialect)
    try {
      val options = newWriteOptions()
      val schema = StructType(Seq(
        StructField("a", IntegerType),
        StructField("b", StringType)))
      val insertStmt = "INSERT INTO t (a, b) VALUES (?, ?)"
      val context = TaskContext.empty()
      var thrown: Option[Throwable] = None
      val saveThread = new Thread(() => {
        TaskContext.setTaskContext(context)
        try {
          JdbcUtils.savePartition(
            "t",
            Iterator(Row(1, "x")),
            schema,
            insertStmt,
            batchSize = 1,
            dialect,
            Connection.TRANSACTION_READ_COMMITTED,
            options)
        } catch {
          case e: Throwable => thrown = Some(e)
        } finally {
          TaskContext.unset()
        }
      })
      saveThread.start()
      assert(
        enteredExecuteBatch.await(10, TimeUnit.SECONDS),
        "savePartition should reach executeBatch")
      context.markInterrupted("test")
      // The listener closes the connection on another thread. Wait for it, so that the rollback
      // check sees a closed connection.
      assert(listenerClosed.await(10, TimeUnit.SECONDS), "the listener should close the connection")
      blockBeforeExecuteBatch.countDown()
      saveThread.join(5000)
      assert(
        closedByListener,
        "TaskInterruptListener should close the connection before executeBatch can finish")
      verify(conn, atLeast(1)).close()
      assert(thrown.isDefined, "savePartition should throw")
      assert(
        thrown.get.isInstanceOf[SQLException] &&
          thrown.get.getMessage.contains("executeBatch failed"),
        s"Original executeBatch exception should propagate, not rollback: ${thrown.get}")
    } finally {
      JdbcDialects.unregisterDialect(dialect)
    }
  }

  test("SPARK-56019: JDBCRDD.compute closes JDBC connection when task is interrupted") {
    val metadataConn = mock(classOf[Connection])
    val metadataMetaData = mock(classOf[DatabaseMetaData])
    when(metadataConn.getMetaData).thenReturn(metadataMetaData)
    when(metadataMetaData.getDatabaseMajorVersion).thenReturn(1)
    when(metadataMetaData.getDatabaseMinorVersion).thenReturn(0)
    when(metadataMetaData.getDriverMajorVersion).thenReturn(1)
    when(metadataMetaData.getDriverMinorVersion).thenReturn(0)
    when(metadataMetaData.getDatabaseProductName).thenReturn("Test")
    when(metadataMetaData.getDriverName).thenReturn("Test Driver")

    val partitionConn = mock(classOf[Connection])
    val part = JDBCPartition(whereClause = "1=1", idx = 0)
    val getConnection: Int => Connection = {
      case -1 => metadataConn
      case 0 => partitionConn
      case i => throw new IllegalArgumentException(s"Unexpected partition index: $i")
    }
    val metaData = mock(classOf[DatabaseMetaData])
    when(partitionConn.getMetaData).thenReturn(metaData)
    when(partitionConn.getAutoCommit).thenReturn(true)
    val stmt = mock(classOf[PreparedStatement])
    when(partitionConn.prepareStatement(anyString(), anyInt(), anyInt())).thenReturn(stmt)
    doNothing().when(stmt).setFetchSize(anyInt())
    doNothing().when(stmt).setQueryTimeout(anyInt())
    val rs = mock(classOf[ResultSet])
    when(stmt.executeQuery()).thenReturn(rs)
    val blockInNext = new CountDownLatch(1)
    val enteredNext = new CountDownLatch(1)
    when(rs.next()).thenAnswer { _ =>
      enteredNext.countDown()
      blockInNext.await(60, TimeUnit.SECONDS)
      false
    }
    doNothing().when(rs).close()
    doNothing().when(stmt).close()

    val connClosedLatch = new CountDownLatch(1)
    doAnswer { _ => connClosedLatch.countDown(); null }.when(partitionConn).close()

    val schema = StructType(Seq(
      StructField("a", IntegerType),
      StructField("b", StringType)))
    val options = new JDBCOptions(Map(
      "url" -> testJdbcUrl,
      "dbtable" -> "t",
      "driver" -> "org.h2.Driver"))
    val dialect = new JdbcDialect {
      override def canHandle(url: String): Boolean = url == testJdbcUrl
    }
    registerDialect(dialect)
    try {
      val rdd = new JDBCRDD(
        sc = spark.sparkContext,
        getConnection = getConnection,
        schema = schema,
        columns = Array("a", "b"),
        predicates = Array.empty,
        partitions = Array(part),
        url = testJdbcUrl,
        options = options,
        databaseMetadata = JDBCDatabaseMetadata.fromJDBCConnectionFactory(getConnection),
        groupByColumns = None,
        sampleClause = None,
        limit = 0,
        sortOrders = Array.empty,
        offset = 0,
        additionalMetrics = Map.empty)
      val context = TaskContext.empty()
      val computeThread = new Thread(() => {
        TaskContext.setTaskContext(context)
        try {
          val iter = rdd.compute(part, context)
          iter.hasNext
        } catch {
          case NonFatal(_) => // expected when connection is closed
        } finally {
          TaskContext.unset()
        }
      })
      computeThread.start()
      assert(
        enteredNext.await(10, TimeUnit.SECONDS),
        "compute should reach rs.next()")
      context.markInterrupted("test")
      assert(
        connClosedLatch.await(10, TimeUnit.SECONDS),
        "interrupt listener should close the JDBC connection")
      blockInNext.countDown()
      computeThread.join(5000)
    } finally {
      JdbcDialects.unregisterDialect(dialect)
    }
  }

  /** A `JDBCRDD` partition whose `rs.next()` blocks until `releaseDriver` opens. */
  private case class BlockingRead(
      rdd: JDBCRDD,
      part: JDBCPartition,
      conn: Connection,
      stmt: PreparedStatement,
      enteredRead: CountDownLatch,
      releaseDriver: CountDownLatch)

  private def newBlockingRead(): BlockingRead = {
    val metadataConn = mock(classOf[Connection])
    val metadataMetaData = mock(classOf[DatabaseMetaData])
    when(metadataConn.getMetaData).thenReturn(metadataMetaData)
    when(metadataMetaData.getDatabaseMajorVersion).thenReturn(1)
    when(metadataMetaData.getDatabaseMinorVersion).thenReturn(0)
    when(metadataMetaData.getDriverMajorVersion).thenReturn(1)
    when(metadataMetaData.getDriverMinorVersion).thenReturn(0)
    when(metadataMetaData.getDatabaseProductName).thenReturn("Test")
    when(metadataMetaData.getDriverName).thenReturn("Test Driver")

    val conn = mock(classOf[Connection])
    val part = JDBCPartition(whereClause = "1=1", idx = 0)
    val getConnection: Int => Connection = {
      case -1 => metadataConn
      case 0 => conn
      case i => throw new IllegalArgumentException(s"Unexpected partition index: $i")
    }
    when(conn.getMetaData).thenReturn(mock(classOf[DatabaseMetaData]))
    when(conn.getAutoCommit).thenReturn(true)
    val stmt = mock(classOf[PreparedStatement])
    when(conn.prepareStatement(anyString(), anyInt(), anyInt())).thenReturn(stmt)
    val rs = mock(classOf[ResultSet])
    when(stmt.executeQuery()).thenReturn(rs)
    val enteredRead = new CountDownLatch(1)
    val releaseDriver = new CountDownLatch(1)
    when(rs.next()).thenAnswer { _ =>
      enteredRead.countDown()
      releaseDriver.await(60, TimeUnit.SECONDS)
      false
    }

    // No dialect is registered for testJdbcUrl, so the read uses NoopDialect.
    val rdd = new JDBCRDD(
      sc = spark.sparkContext,
      getConnection = getConnection,
      schema = StructType(Seq(StructField("a", IntegerType), StructField("b", StringType))),
      columns = Array("a", "b"),
      predicates = Array.empty,
      partitions = Array(part),
      url = testJdbcUrl,
      options = new JDBCOptions(Map(
        "url" -> testJdbcUrl,
        "dbtable" -> "t",
        "driver" -> "org.h2.Driver")),
      databaseMetadata = JDBCDatabaseMetadata.fromJDBCConnectionFactory(getConnection),
      groupByColumns = None,
      sampleClause = None,
      limit = 0,
      sortOrders = Array.empty,
      offset = 0,
      additionalMetrics = Map.empty)
    BlockingRead(rdd, part, conn, stmt, enteredRead, releaseDriver)
  }

  /**
   * Makes the connection block like Oracle's: `isClosed()` and `close()` wait for the connection
   * lock that the reading task thread holds until `releaseDriver` opens. Returns a latch that
   * opens when `close()` is entered.
   */
  private def blockConnectionLikeOracle(
      conn: Connection,
      releaseDriver: CountDownLatch): CountDownLatch = {
    val closeEntered = new CountDownLatch(1)
    doAnswer { _ =>
      closeEntered.countDown()
      releaseDriver.await(60, TimeUnit.SECONDS)
      null
    }.when(conn).close()
    when(conn.isClosed).thenAnswer { _ =>
      releaseDriver.await(60, TimeUnit.SECONDS)
      false
    }
    closeEntered
  }

  private def startCompute(read: BlockingRead, context: TaskContextImpl): Thread = {
    val thread = new Thread(() => {
      TaskContext.setTaskContext(context)
      try {
        read.rdd.compute(read.part, context).hasNext
      } catch {
        case NonFatal(_) =>
      } finally {
        TaskContext.unset()
      }
    })
    thread.setDaemon(true)
    thread.start()
    thread
  }

  /** Kills the task on a new thread, as the task reaper does. The latch opens when it returns. */
  private def killAsync(context: TaskContextImpl): CountDownLatch = {
    val returned = new CountDownLatch(1)
    val thread = new Thread(() => {
      context.markInterrupted("test")
      returned.countDown()
    })
    thread.setDaemon(true)
    thread.start()
    returned
  }

  test("SPARK-62967: JDBCRDD kill does not wait for a blocked driver") {
    val read = newBlockingRead()
    val closeEntered = blockConnectionLikeOracle(read.conn, read.releaseDriver)
    val context = TaskContext.empty()
    val computeThread = startCompute(read, context)
    try {
      assert(read.enteredRead.await(10, TimeUnit.SECONDS), "compute should reach rs.next()")
      assert(killAsync(context).await(10, TimeUnit.SECONDS),
        "the kill should return while the driver is still blocked")
      assert(closeEntered.await(10, TimeUnit.SECONDS),
        "the cleanup should close the connection")
    } finally {
      read.releaseDriver.countDown()
      computeThread.join(10000)
    }
    assert(!computeThread.isAlive)
    val order = inOrder(read.stmt, read.conn)
    order.verify(read.stmt).cancel()
    order.verify(read.conn, atLeastOnce()).close()
  }

  test("SPARK-62967: JDBCRDD task killed before its query starts does not run the query") {
    val read = newBlockingRead()
    val closed = new CountDownLatch(1)
    doAnswer { _ => closed.countDown(); null }.when(read.conn).close()
    val context = TaskContext.empty()
    context.markInterrupted("killed before the query")
    TaskContext.withTaskContext(context) {
      intercept[TaskKilledException] {
        read.rdd.compute(read.part, context)
      }
    }
    assert(closed.await(10, TimeUnit.SECONDS), "the cleanup should close the connection")
    verify(read.stmt, never()).executeQuery()
  }

  test("SPARK-62967: a JDBCRDD task killed after its read has finished is not cleaned up") {
    val read = newBlockingRead()
    read.releaseDriver.countDown()
    val connClosed = new AtomicBoolean(false)
    doAnswer { _ => connClosed.set(true); null }.when(read.conn).close()
    when(read.conn.isClosed).thenAnswer { _ => connClosed.get() }
    val context = TaskContext.empty()
    TaskContext.withTaskContext(context) {
      assert(!read.rdd.compute(read.part, context).hasNext)
    }
    assert(connClosed.get(), "the end of the read should close the connection")
    // The task goes on after the read, e.g. writing shuffle output, and is killed there.
    context.markInterrupted("killed after the read")
    verify(read.stmt, Mockito.after(500).never()).cancel()
    verify(read.conn, times(1)).close()
  }

  /**
   * Runs a JDBCRDD read whose statement `cancel()` is stubbed by `stubCancel`, kills it, and
   * returns once `close()` has been entered, or fails if it is not entered within `closeWaitMs`.
   * With `cancelEntered`, which the stubbed `cancel()` opens and then blocks, also checks that
   * `close()` waits for that cancel instead of running at once. `confs` are set for the task.
   * Returns the statement.
   */
  private def assertKillClosesConnection(
      closeWaitMs: Long,
      cancelEntered: Option[CountDownLatch] = None,
      confs: Map[String, String] = Map.empty)(
      stubCancel: PreparedStatement => Unit): PreparedStatement = {
    val read = newBlockingRead()
    stubCancel(read.stmt)
    val closed = new CountDownLatch(1)
    doAnswer { _ => closed.countDown(); null }.when(read.conn).close()
    val context = TaskContext.empty()
    // Task threads read SQLConf from the task's local properties.
    confs.foreach { case (key, value) => context.getLocalProperties.setProperty(key, value) }
    val computeThread = startCompute(read, context)
    try {
      assert(read.enteredRead.await(10, TimeUnit.SECONDS), "compute should reach rs.next()")
      assert(killAsync(context).await(10, TimeUnit.SECONDS))
      cancelEntered.foreach { entered =>
        assert(entered.await(10, TimeUnit.SECONDS), "the cleanup should cancel the statement")
        assert(!closed.await(1, TimeUnit.SECONDS),
          "the cleanup should wait for the blocked cancel before closing the connection")
      }
      assert(closed.await(closeWaitMs, TimeUnit.MILLISECONDS),
        "the cleanup should close the connection")
    } finally {
      read.releaseDriver.countDown()
      computeThread.join(10000)
    }
    read.stmt
  }

  test("SPARK-62967: the connection is still closed when the statement cancel fails") {
    assertKillClosesConnection(closeWaitMs = 10000) { stmt =>
      doThrow(new SQLFeatureNotSupportedException("cancel")).when(stmt).cancel()
    }
  }

  test("SPARK-62967: the connection is closed while the statement cancel is still blocked") {
    val cancelEntered = new CountDownLatch(1)
    val releaseCancel = new CountDownLatch(1)
    val blockCancel: PreparedStatement => Unit = { stmt =>
      doAnswer { _ =>
        cancelEntered.countDown()
        releaseCancel.await(60, TimeUnit.SECONDS)
        null
      }.when(stmt).cancel()
    }
    try {
      // The close comes about 2 s after the cancel starts. With the default 5 s wait it would
      // come too late for closeWaitMs, so this also checks that the task's cancel wait is used.
      assertKillClosesConnection(
        closeWaitMs = 3000,
        cancelEntered = Some(cancelEntered),
        confs = Map(SQLConf.JDBC_INTERRUPT_CLEANUP_CANCEL_WAIT_MS.key -> "2000ms")
      )(blockCancel)
    } finally {
      releaseCancel.countDown()
    }
  }

  test("SPARK-62967: with maxRunningCancels at 0, the cleanup only closes the connection") {
    val stmt = assertKillClosesConnection(
      closeWaitMs = 10000,
      confs = Map(SQLConf.JDBC_INTERRUPT_CLEANUP_MAX_RUNNING_CANCELS.key -> "0")
    )(_ => ())
    // The cleanup decides whether to cancel before it closes, so this check is not racy.
    verify(stmt, never()).cancel()
  }

  test("SPARK-62967: the cancel cap is shared by the cleanups of every killed task") {
    // Every registered cleanup counts its cancel in the same executor-wide counter. Wait for the
    // cancels that earlier tests released to finish, so that this test starts from 0.
    eventually(timeout(10.seconds)) {
      assert(JdbcInterruptCleanup.runningCancels.get == 0)
    }
    val confs = Map(SQLConf.JDBC_INTERRUPT_CLEANUP_MAX_RUNNING_CANCELS.key -> "1")
    val first = newBlockingRead()
    val firstCancelEntered = new CountDownLatch(1)
    val releaseFirstCancel = new CountDownLatch(1)
    doAnswer { _ =>
      firstCancelEntered.countDown()
      releaseFirstCancel.await(60, TimeUnit.SECONDS)
      null
    }.when(first.stmt).cancel()
    val second = newBlockingRead()
    val secondClosed = new CountDownLatch(1)
    doAnswer { _ => secondClosed.countDown(); null }.when(second.conn).close()
    val firstContext = TaskContext.empty()
    val secondContext = TaskContext.empty()
    // Task threads read SQLConf from the task's local properties.
    Seq(firstContext, secondContext).foreach { context =>
      confs.foreach { case (key, value) => context.getLocalProperties.setProperty(key, value) }
    }
    val firstThread = startCompute(first, firstContext)
    val secondThread = startCompute(second, secondContext)
    try {
      assert(first.enteredRead.await(10, TimeUnit.SECONDS), "the first read should start")
      assert(second.enteredRead.await(10, TimeUnit.SECONDS), "the second read should start")
      assert(killAsync(firstContext).await(10, TimeUnit.SECONDS))
      assert(firstCancelEntered.await(10, TimeUnit.SECONDS),
        "the cleanup of the first task should cancel its statement")
      // The first cancel is still blocked, so it holds the only cancel the cap allows.
      assert(killAsync(secondContext).await(10, TimeUnit.SECONDS))
      assert(secondClosed.await(10, TimeUnit.SECONDS),
        "the cleanup of the second task should close its connection")
      // The cleanup decides whether to cancel before it closes, so this check is not racy.
      verify(second.stmt, never()).cancel()
    } finally {
      releaseFirstCancel.countDown()
      first.releaseDriver.countDown()
      second.releaseDriver.countDown()
      firstThread.join(10000)
      secondThread.join(10000)
    }
    assert(!firstThread.isAlive && !secondThread.isAlive)
    eventually(timeout(10.seconds)) {
      assert(JdbcInterruptCleanup.runningCancels.get == 0,
        "the released cancel should no longer count toward the cap")
    }
  }

  /** A `savePartition` target whose `executeBatch()` runs `onExecuteBatch`. */
  private case class MockWrite(conn: Connection, stmt: PreparedStatement, dialect: JdbcDialect)

  private def newMockWrite(supportsTransactions: Boolean)(
      onExecuteBatch: => Array[Int]): MockWrite = {
    val conn = mock(classOf[Connection])
    val metaData = mock(classOf[DatabaseMetaData])
    when(metaData.supportsTransactions()).thenReturn(supportsTransactions)
    when(metaData.getDefaultTransactionIsolation).thenReturn(Connection.TRANSACTION_READ_COMMITTED)
    when(metaData.supportsTransactionIsolationLevel(anyInt())).thenReturn(true)
    when(conn.getMetaData).thenReturn(metaData)
    val stmt = mock(classOf[PreparedStatement])
    when(conn.prepareStatement(anyString())).thenReturn(stmt)
    when(stmt.executeBatch()).thenAnswer { _ => onExecuteBatch }
    val dialect = new JdbcDialect {
      override def canHandle(url: String): Boolean = url == testJdbcUrl
      override def createConnectionFactory(options: JDBCOptions): Int => Connection = _ => conn
    }
    MockWrite(conn, stmt, dialect)
  }

  private def withDialect[T](dialect: JdbcDialect)(body: => T): T = {
    registerDialect(dialect)
    try body finally JdbcDialects.unregisterDialect(dialect)
  }

  private def savePartitionOneRow(write: MockWrite): Unit =
    savePartitionRows(write, Seq(Row(1, "x")))

  /** Writes `rows` through `write` at `batchSize = 1`, so each row is its own batch. */
  private def savePartitionRows(write: MockWrite, rows: Seq[Row]): Unit = {
    JdbcUtils.savePartition(
      "t",
      rows.iterator,
      StructType(Seq(StructField("a", IntegerType), StructField("b", StringType))),
      "INSERT INTO t (a, b) VALUES (?, ?)",
      batchSize = 1,
      write.dialect,
      Connection.TRANSACTION_READ_COMMITTED,
      newWriteOptions())
  }

  /** Runs `savePartitionRows` on a new thread bound to `context`; records what it throws. */
  private def startSave(
      write: MockWrite,
      context: TaskContextImpl,
      rows: Seq[Row] = Seq(Row(1, "x"))): (Thread, AtomicReference[Throwable]) = {
    val thrown = new AtomicReference[Throwable]()
    val thread = new Thread(() => {
      TaskContext.setTaskContext(context)
      try {
        savePartitionRows(write, rows)
      } catch {
        case e: Throwable => thrown.set(e)
      } finally {
        TaskContext.unset()
      }
    })
    thread.setDaemon(true)
    thread.start()
    (thread, thrown)
  }

  test("SPARK-62967: savePartition kill does not wait for a blocked driver") {
    val enteredExecuteBatch = new CountDownLatch(1)
    val releaseDriver = new CountDownLatch(1)
    val write = newMockWrite(supportsTransactions = false) {
      enteredExecuteBatch.countDown()
      releaseDriver.await(60, TimeUnit.SECONDS)
      throw new SQLException("Statement cancelled")
    }
    val closeEntered = blockConnectionLikeOracle(write.conn, releaseDriver)
    withDialect(write.dialect) {
      val context = TaskContext.empty()
      val (saveThread, _) = startSave(write, context)
      try {
        assert(enteredExecuteBatch.await(10, TimeUnit.SECONDS),
          "savePartition should reach executeBatch")
        assert(killAsync(context).await(10, TimeUnit.SECONDS),
          "the kill should return while the driver is still blocked")
        assert(closeEntered.await(10, TimeUnit.SECONDS),
          "the cleanup should close the connection")
      } finally {
        releaseDriver.countDown()
        saveThread.join(10000)
      }
      assert(!saveThread.isAlive)
      val order = inOrder(write.stmt, write.conn)
      order.verify(write.stmt).cancel()
      order.verify(write.conn, atLeastOnce()).close()
    }
  }

  test("SPARK-62967: a savePartition write killed after its last batch does not commit") {
    val enteredExecuteBatch = new CountDownLatch(1)
    val releaseBatch = new CountDownLatch(1)
    val write = newMockWrite(supportsTransactions = true) {
      enteredExecuteBatch.countDown()
      releaseBatch.await(60, TimeUnit.SECONDS)
      Array(1)
    }
    withDialect(write.dialect) {
      val context = TaskContext.empty()
      val (saveThread, thrown) = startSave(write, context)
      try {
        assert(enteredExecuteBatch.await(10, TimeUnit.SECONDS),
          "savePartition should reach executeBatch")
        assert(killAsync(context).await(10, TimeUnit.SECONDS))
      } finally {
        // The batch completes after the kill, as when the driver answers before the cleanup runs.
        releaseBatch.countDown()
        saveThread.join(10000)
      }
      assert(!saveThread.isAlive)
      assert(thrown.get().isInstanceOf[TaskKilledException], s"got ${thrown.get()}")
      verify(write.conn, never()).commit()
      verify(write.conn).rollback()
    }
  }

  /**
   * Writes two rows at `batchSize = 1` and kills the task while the first `executeBatch()` blocks.
   * The batch then returns normally, as when the driver answers before the cleanup runs, so only
   * the kill check before the next `executeBatch()` stops the write. Returns the write.
   */
  private def assertTwoBatchWriteStopsAfterFirstBatch(supportsTransactions: Boolean): MockWrite = {
    val executeBatchCalls = new AtomicInteger(0)
    val enteredExecuteBatch = new CountDownLatch(1)
    val releaseBatch = new CountDownLatch(1)
    val write = newMockWrite(supportsTransactions) {
      if (executeBatchCalls.incrementAndGet() == 1) {
        enteredExecuteBatch.countDown()
        releaseBatch.await(60, TimeUnit.SECONDS)
      }
      Array(1)
    }
    withDialect(write.dialect) {
      val context = TaskContext.empty()
      val (saveThread, thrown) =
        startSave(write, context, rows = Seq(Row(1, "x"), Row(2, "y")))
      try {
        assert(enteredExecuteBatch.await(10, TimeUnit.SECONDS),
          "savePartition should reach the first executeBatch")
        assert(killAsync(context).await(10, TimeUnit.SECONDS))
      } finally {
        releaseBatch.countDown()
        saveThread.join(10000)
      }
      assert(!saveThread.isAlive)
      // TaskKilledException has no error condition, so checkError does not apply.
      thrown.get() match {
        case e: TaskKilledException => assert(e.reason == "test")
        case other => fail(s"expected TaskKilledException, got $other")
      }
      assert(executeBatchCalls.get() == 1,
        "the kill check before executeBatch should stop the second batch")
    }
    write
  }

  test("SPARK-62967: a killed savePartition write without transactions sends no more batches") {
    assertTwoBatchWriteStopsAfterFirstBatch(supportsTransactions = false)
  }

  test("SPARK-62967: a killed savePartition write with transactions sends no more batches") {
    val write = assertTwoBatchWriteStopsAfterFirstBatch(supportsTransactions = true)
    verify(write.conn, never()).commit()
    verify(write.conn, times(1)).rollback()
  }

  test("SPARK-62967: a savePartition task killed after its write has finished is not cleaned up") {
    val write = newMockWrite(supportsTransactions = true)(Array(1))
    withDialect(write.dialect) {
      val context = TaskContext.empty()
      TaskContext.withTaskContext(context) {
        savePartitionOneRow(write)
      }
      verify(write.conn).commit()
      verify(write.conn, times(1)).close()
      // The task goes on after the write, e.g. reporting its result, and is killed there.
      context.markInterrupted("killed after the write")
      verify(write.stmt, Mockito.after(500).never()).cancel()
      verify(write.conn, times(1)).close()
    }
  }

  test("SPARK-62967: savePartition task killed before it starts writing does not write") {
    val write = newMockWrite(supportsTransactions = false)(Array(1))
    val closed = new CountDownLatch(1)
    val taskThread = Thread.currentThread()
    val closedOnTaskThread = new AtomicBoolean(false)
    doAnswer { _ =>
      if (Thread.currentThread() eq taskThread) closedOnTaskThread.set(true)
      closed.countDown()
      null
    }.when(write.conn).close()
    withDialect(write.dialect) {
      val context = TaskContext.empty()
      context.markInterrupted("killed before the write")
      TaskContext.withTaskContext(context) {
        intercept[TaskKilledException] {
          savePartitionOneRow(write)
        }
      }
      assert(closedOnTaskThread.get(),
        "the task thread should close the connection too, not only the cleanup")
      assert(closed.await(10, TimeUnit.SECONDS), "the cleanup should close the connection")
      verify(write.conn, never()).prepareStatement(anyString())
      verify(write.stmt, never()).cancel()
    }
  }
}
