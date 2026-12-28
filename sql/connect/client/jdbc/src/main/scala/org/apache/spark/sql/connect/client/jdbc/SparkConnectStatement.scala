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

package org.apache.spark.sql.connect.client.jdbc

import java.sql.{Array => _, _}

import org.apache.spark.sql.Row
import org.apache.spark.sql.connect.client.SparkResult
import org.apache.spark.sql.connect.client.jdbc.util.JdbcErrorUtils
import org.apache.spark.sql.types.{LongType, StructType}

class SparkConnectStatement(conn: SparkConnectConnection) extends Statement {

  private var operationId: String = _
  private var resultSet: SparkConnectResultSet = _
  private var updateCount: Long = 0L

  private var maxRows: Int = 0

  private var resultsExhausted: Boolean = false

  @volatile private var closed: Boolean = false

  override def isClosed: Boolean = closed

  override def close(): Unit = synchronized {
    if (!closed) {
      if (operationId != null) {
        try {
          conn.spark.interruptOperation(operationId)
        } catch {
          case _: java.net.ConnectException =>
            // Ignore ConnectExceptions during cleanup as the operation may have already completed
            // or the server may be unavailable. The important part is marking this statement
            // as closed to prevent further use.
        }
        operationId = null
      }
      if (resultSet != null) {
        resultSet.close()
        resultSet = null
      }
      closed = true
    }
  }

  private[jdbc] def checkOpen(): Unit = {
    if (closed) {
      throw new SQLException("JDBC Statement is closed.")
    }
  }

  override def executeQuery(sql: String): ResultSet = {
    val hasResultSet = execute(sql)
    if (hasResultSet) {
      assert(resultSet != null)
      resultSet
    } else {
      throw new SQLException("The query does not produce a ResultSet.")
    }
  }

  private def toIntCount(count: Long): Int = math.min(count, Int.MaxValue.toLong).toInt

  override def executeUpdate(sql: String): Int = toIntCount(executeLargeUpdate(sql))

  override def executeLargeUpdate(sql: String): Long = {
    val hasResultSet = execute(sql)
    if (hasResultSet) {
      // user are not expected to access the result set in this case,
      // we must close it to avoid memory leak.
      resultSet.close()
      throw new SQLException("The query produces a ResultSet.")
    } else {
      assert(resultSet == null)
      getLargeUpdateCount
    }
  }

  private def hasResultSet(sparkResult: SparkResult[_], isCommandResult: Boolean): Boolean = {
    val schema = sparkResult.schema
    schema.nonEmpty && !(isCommandResult && SparkConnectStatement.isUpdateCountSchema(schema))
  }

  // Reads the affected-row count from a command result.
  // Returns 0 when the count is absent or unknown.
  private def extractUpdateCount(sparkResult: SparkResult[_]): Long = {
    val countIndex = SparkConnectStatement.updateCountIndex(sparkResult.schema)
    if (countIndex < 0) return 0L
    val rows = sparkResult.toArray
    if (rows.isEmpty) return 0L
    val row = rows(0).asInstanceOf[Row]
    if (row.isNullAt(countIndex)) 0L else math.max(row.getLong(countIndex), 0L)
  }

  override def execute(sql: String): Boolean = {
    checkOpen()

    // stmt can be reused to execute more than one queries,
    // reset before executing new query
    operationId = null
    resultSet = null
    resultsExhausted = false
    updateCount = 0L

    JdbcErrorUtils.mapToSQLException {
      val (plainDf, isCommandResult) = conn.spark.sqlWithCommandFlag(sql)
      val df = if (maxRows > 0) plainDf.limit(maxRows) else plainDf
      val sparkResult = df.collectResult()
      operationId = sparkResult.operationId
      if (hasResultSet(sparkResult, isCommandResult)) {
        resultSet = new SparkConnectResultSet(sparkResult, this)
        true
      } else {
        try {
          updateCount = extractUpdateCount(sparkResult)
        } finally {
          sparkResult.close()
        }
        false
      }
    }
  }

  override def getResultSet: ResultSet = {
    checkOpen()
    resultSet
  }

  override def getMaxFieldSize: Int =
    throw new SQLFeatureNotSupportedException

  override def setMaxFieldSize(max: Int): Unit =
    throw new SQLFeatureNotSupportedException

  override def getMaxRows: Int = {
    checkOpen()
    this.maxRows
  }

  override def setMaxRows(max: Int): Unit = {
    checkOpen()

    if (max < 0) {
      throw new SQLException("The max rows must be zero or a positive integer.")
    }
    this.maxRows = max
  }

  override def setEscapeProcessing(enable: Boolean): Unit =
    throw new SQLFeatureNotSupportedException

  override def getQueryTimeout: Int = {
    checkOpen()
    0
  }

  // This driver does not apply a query timeout; validate and silently drop the value.
  override def setQueryTimeout(seconds: Int): Unit = {
    checkOpen()
    if (seconds < 0) {
      throw new SQLException("Query timeout must be zero or a positive integer.")
    }
  }

  override def cancel(): Unit = {
    checkOpen()

    if (operationId != null) {
      conn.spark.interruptOperation(operationId)
    }
  }

  override def getWarnings: SQLWarning = null

  override def clearWarnings(): Unit = {}

  override def setCursorName(name: String): Unit =
    throw new SQLFeatureNotSupportedException

  override def getUpdateCount: Int = toIntCount(getLargeUpdateCount)

  override def getLargeUpdateCount: Long = {
    checkOpen()

    if (resultsExhausted || resultSet != null) {
      -1L
    } else {
      updateCount
    }
  }

  // a single result per execute(), so there is no next one: close the current
  // ResultSet and mark exhausted, flipping getUpdateCount() to -1 so drain loops end
  override def getMoreResults: Boolean = {
    checkOpen()
    if (resultSet != null) {
      resultSet.close()
      resultSet = null
    }
    resultsExhausted = true
    false
  }

  override def setFetchDirection(direction: Int): Unit = {
    checkOpen()
    if (direction != ResultSet.FETCH_FORWARD) {
      throw new SQLException(
        s"Fetch direction ${JdbcErrorUtils.stringifyFetchDirection(direction)} is not supported.")
    }
  }

  override def getFetchDirection: Int = {
    checkOpen()
    ResultSet.FETCH_FORWARD
  }

  // This driver does not apply a fetch size hint; validate and silently drop the value.
  override def setFetchSize(rows: Int): Unit = {
    checkOpen()
    if (rows < 0) {
      throw new SQLException("Fetch size must be zero or a positive integer.")
    }
  }

  override def getFetchSize: Int = {
    checkOpen()
    0
  }

  override def getResultSetConcurrency: Int = {
    checkOpen()
    ResultSet.CONCUR_READ_ONLY
  }

  override def getResultSetType: Int = {
    checkOpen()
    ResultSet.TYPE_FORWARD_ONLY
  }

  override def addBatch(sql: String): Unit =
    throw new SQLFeatureNotSupportedException

  override def clearBatch(): Unit =
    throw new SQLFeatureNotSupportedException

  override def executeBatch(): Array[Int] =
    throw new SQLFeatureNotSupportedException

  override def getConnection: Connection = {
    checkOpen()
    conn
  }

  override def getMoreResults(current: Int): Boolean =
    throw new SQLFeatureNotSupportedException

  override def getGeneratedKeys: ResultSet =
    throw new SQLFeatureNotSupportedException

  override def executeUpdate(sql: String, autoGeneratedKeys: Int): Int =
    throw new SQLFeatureNotSupportedException

  override def executeUpdate(sql: String, columnIndexes: Array[Int]): Int =
    throw new SQLFeatureNotSupportedException

  override def executeUpdate(sql: String, columnNames: Array[String]): Int =
    throw new SQLFeatureNotSupportedException

  override def executeLargeUpdate(sql: String, autoGeneratedKeys: Int): Long =
    throw new SQLFeatureNotSupportedException

  override def executeLargeUpdate(sql: String, columnIndexes: Array[Int]): Long =
    throw new SQLFeatureNotSupportedException

  override def executeLargeUpdate(sql: String, columnNames: Array[String]): Long =
    throw new SQLFeatureNotSupportedException

  override def execute(sql: String, autoGeneratedKeys: Int): Boolean =
    throw new SQLFeatureNotSupportedException

  override def execute(sql: String, columnIndexes: Array[Int]): Boolean =
    throw new SQLFeatureNotSupportedException

  override def execute(sql: String, columnNames: Array[String]): Boolean =
    throw new SQLFeatureNotSupportedException

  override def getResultSetHoldability: Int =
    throw new SQLFeatureNotSupportedException

  override def setPoolable(poolable: Boolean): Unit = {
    checkOpen()

    if (poolable) {
      throw new SQLFeatureNotSupportedException("Poolable statement is not supported")
    }
  }

  override def isPoolable: Boolean = {
    checkOpen()
    false
  }

  override def closeOnCompletion(): Unit = {
    checkOpen()
  }

  override def isCloseOnCompletion: Boolean = {
    checkOpen()
    false
  }

  override def unwrap[T](iface: Class[T]): T = if (isWrapperFor(iface)) {
    iface.asInstanceOf[T]
  } else {
    throw new SQLException(s"${this.getClass.getName} not unwrappable from ${iface.getName}")
  }

  override def isWrapperFor(iface: Class[_]): Boolean = iface.isInstance(this)
}

private[jdbc] object SparkConnectStatement {
  private[jdbc] def updateCountIndex(schema: StructType): Int = {
    schema.fields.indexWhere(f => f.name == "num_affected_rows" && f.dataType == LongType)
  }

  // A command result with a BIGINT num_affected_rows column is an update count.
  private[jdbc] def isUpdateCountSchema(schema: StructType): Boolean = updateCountIndex(schema) >= 0
}
