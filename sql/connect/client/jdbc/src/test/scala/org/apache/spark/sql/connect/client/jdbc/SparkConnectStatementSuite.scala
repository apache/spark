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

import scala.util.Using

import io.grpc.{CallOptions, Channel, ClientCall, ClientInterceptor, ForwardingClientCall, ForwardingClientCallListener, Metadata, MethodDescriptor}

import org.apache.spark.connect.proto
import org.apache.spark.sql.connect.SparkSession
import org.apache.spark.sql.connect.client.SparkConnectClient
import org.apache.spark.sql.connect.client.jdbc.test.JdbcHelper
import org.apache.spark.sql.connect.test.{ConnectFunSuite, RemoteSparkSession, SQLHelper}
import org.apache.spark.sql.types.StructType

class SparkConnectStatementSuite extends ConnectFunSuite with RemoteSparkSession
  with JdbcHelper with SQLHelper {

  override def jdbcUrl: String = s"jdbc:sc://localhost:$serverPort"

  test("returned result set and update count of execute* methods") {
    withTable("t1", "t2", "t3") {
      withStatement { stmt =>
        // CREATE TABLE
        assert(!stmt.execute("CREATE TABLE t1 (id INT) USING Parquet"))
        assert(stmt.getUpdateCount === 0)
        assert(stmt.getResultSet === null)

        var se = intercept[SQLException] {
          stmt.executeQuery("CREATE TABLE t2 (id INT) USING Parquet")
        }
        assert(se.getMessage === "The query does not produce a ResultSet.")

        assert(stmt.executeUpdate("CREATE TABLE t3 (id INT) USING Parquet") === 0)
        assert(stmt.getResultSet === null)

        // INSERT INTO
        assert(!stmt.execute("INSERT INTO t1 VALUES (1)"))
        assert(stmt.getUpdateCount === 0)
        assert(stmt.getResultSet === null)

        se = intercept[SQLException] {
          stmt.executeQuery("INSERT INTO t1 VALUES (1)")
        }
        assert(se.getMessage === "The query does not produce a ResultSet.")

        assert(stmt.executeUpdate("INSERT INTO t1 VALUES (1)") === 0)
        assert(stmt.getResultSet === null)

        // SELECT
        assert(stmt.execute("SELECT id FROM t1"))
        assert(stmt.getUpdateCount === -1)
        Using.resource(stmt.getResultSet) { rs =>
          assert(rs !== null)
        }

        Using.resource(stmt.executeQuery("SELECT id FROM t1")) { rs =>
          assert(stmt.getUpdateCount === -1)
          assert(rs !== null)
        }

        se = intercept[SQLException] {
          stmt.executeUpdate("SELECT id FROM t1")
        }
        assert(se.getMessage === "The query produces a ResultSet.")
      }
    }
  }

  test("executeUpdate returns the affected row count of DSv2 writes") {
    withConnection { conn =>
      val spark = conn.asInstanceOf[SparkConnectConnection].spark
      // the catalyst test jar is not on this classpath, but the testing connect server has it
      spark.conf.set(
        "spark.sql.catalog.testcat",
        "org.apache.spark.sql.connector.catalog.InMemoryRowLevelOperationTableCatalog")
      Using.resource(conn.createStatement()) { stmt =>
        assert(stmt.executeUpdate(
          "CREATE TABLE testcat.t (pk INT NOT NULL, dep STRING) PARTITIONED BY (dep)") === 0)

        assert(!stmt.execute("INSERT INTO testcat.t VALUES (1, 'hr'), (2, 'hr'), (3, 'it')"))
        assert(stmt.getUpdateCount === 3)
        assert(stmt.getLargeUpdateCount === 3L)
        assert(stmt.getResultSet === null)

        assert(stmt.executeLargeUpdate("INSERT INTO testcat.t VALUES (20, 'hr')") === 1L)
        assert(!stmt.getMoreResults)
        assert(stmt.getLargeUpdateCount === -1L)
        val largeUpdateError = intercept[SQLException] {
          stmt.executeLargeUpdate("SELECT * FROM testcat.t")
        }
        assert(largeUpdateError.getMessage === "The query produces a ResultSet.")

        val se = intercept[SQLException] {
          stmt.executeQuery("INSERT INTO testcat.t VALUES (4, 'it')")
        }
        assert(se.getMessage === "The query does not produce a ResultSet.")

        // a max rows limit does not change the update count of a DSv2 INSERT
        Using.resource(conn.createStatement()) { limitedStmt =>
          limitedStmt.setMaxRows(5)
          assert(limitedStmt.executeUpdate(
            "INSERT INTO testcat.t VALUES (10, 'hr'), (11, 'hr'), (12, 'it')") === 3)
          assert(limitedStmt.getUpdateCount === 3)
          assert(limitedStmt.getResultSet === null)
        }

        assert(stmt.executeUpdate("UPDATE testcat.t SET dep = 'it' WHERE pk <= 2") === 2)
        assert(stmt.getUpdateCount === 2)

        // a range condition makes this a row-level DELETE, which reports its count
        assert(stmt.executeUpdate("DELETE FROM testcat.t WHERE pk < 2") === 1)
        assert(stmt.getUpdateCount === 1)

        // pk 2 is updated and pk 5 is inserted
        assert(stmt.executeUpdate(
          """MERGE INTO testcat.t AS target
            |USING (SELECT * FROM VALUES (2, 'hr'), (5, 'hr') AS s(pk, dep)) AS source
            |ON target.pk = source.pk
            |WHEN MATCHED THEN UPDATE SET *
            |WHEN NOT MATCHED THEN INSERT *""".stripMargin) === 2)
        assert(stmt.getUpdateCount === 2)

        assert(stmt.executeUpdate("INSERT OVERWRITE testcat.t VALUES (6, 'hr')") === 1)
        assert(stmt.executeUpdate("CREATE TABLE testcat.t2 AS SELECT * FROM testcat.t") === 1)

        // a DELETE without a condition is a metadata-only delete, which returns -1, reported as 0
        assert(spark.sql("DELETE FROM testcat.t2").collect().map(_.getLong(0)).toSeq === Seq(-1L))
        assert(stmt.executeUpdate("DELETE FROM testcat.t") === 0)
        assert(stmt.getUpdateCount === 0)
      }
    }
  }

  test("queries return result sets even if their columns are named like command counts") {
    withStatement { stmt =>
      Seq(
        "SELECT 3L AS num_affected_rows",
        "SELECT 3L AS num_affected_rows, 1L AS num_inserted_rows",
        "SELECT 3L AS num_affected_rows, 1L AS num_updated_rows, 1L AS num_deleted_rows, " +
          "1L AS num_inserted_rows",
        "SELECT 3 AS num_affected_rows",
        "SELECT 3L AS num_affected_rows, 1L AS other").foreach { query =>
        assert(stmt.execute(query), query)
        assert(stmt.getUpdateCount === -1, query)
        Using.resource(stmt.getResultSet) { rs =>
          assert(rs.next(), query)
          assert(rs.getString(1) === "3", query)
        }
        Using.resource(stmt.executeQuery(query)) { rs =>
          assert(rs.next(), query)
        }
      }
    }
  }

  test("SQL scripts returning count-like columns are result sets") {
    withStatement { stmt =>
      Seq(
        "BEGIN SELECT 3L AS num_affected_rows; END",
        "BEGIN SELECT 3L AS num_affected_rows, 1L AS num_inserted_rows; END").foreach { script =>
        assert(stmt.execute(script), script)
        assert(stmt.getUpdateCount === -1, script)
        Using.resource(stmt.getResultSet) { rs =>
          assert(rs.next(), script)
          assert(rs.getString(1) === "3", script)
        }
        Using.resource(stmt.executeQuery(script)) { rs =>
          assert(rs.next(), script)
        }
      }
    }
  }

  test("a result is not a command result if the server doesn't set the flag") {
    // Clears the flag from the server's responses, as an older server leaves it unset.
    val clearCommandFlag = new ClientInterceptor {
      override def interceptCall[ReqT, RespT](
          method: MethodDescriptor[ReqT, RespT],
          options: CallOptions,
          next: Channel): ClientCall[ReqT, RespT] = {
        new ForwardingClientCall.SimpleForwardingClientCall[ReqT, RespT](
            next.newCall(method, options)) {
          override def start(listener: ClientCall.Listener[RespT], headers: Metadata): Unit = {
            super.start(
              new ForwardingClientCallListener.SimpleForwardingClientCallListener[RespT](
                  listener) {
                override def onMessage(message: RespT): Unit = message match {
                  case response: proto.ExecutePlanResponse if response.hasSqlCommandResult =>
                    val result = response.getSqlCommandResult.toBuilder.clearIsCommand()
                    val cleared = response.toBuilder.setSqlCommandResult(result).build()
                    super.onMessage(cleared.asInstanceOf[RespT])
                  case _ => super.onMessage(message)
                }
              },
              headers)
          }
        }
      }
    }
    assert(spark.sqlWithCommandFlag("SHOW TABLES")._2)
    val session = SparkSession.builder()
      .client(SparkConnectClient.builder().port(serverPort).interceptor(clearCommandFlag).build())
      .create()
    try {
      assert(!session.sqlWithCommandFlag("SHOW TABLES")._2)
    } finally {
      session.close()
    }
  }

  test("commands that return rows are not update counts") {
    withStatement { stmt =>
      assert(!stmt.execute("CREATE TEMP VIEW v_jdbc_cmds AS SELECT 1 AS id"))

      // SET returns a (key, value) row
      assert(stmt.execute("SET spark.sql.shuffle.partitions = 4"))
      assert(stmt.getUpdateCount === -1)
      Using.resource(stmt.getResultSet) { rs =>
        assert(rs.next())
        assert(rs.getString(1) === "spark.sql.shuffle.partitions")
        assert(rs.getString(2) === "4")
      }

      // SHOW TABLES lists the temp view
      assert(stmt.execute("SHOW TABLES"))
      assert(stmt.getUpdateCount === -1)
      Using.resource(stmt.getResultSet) { rs =>
        val tableNames = Iterator
          .continually(rs.next())
          .takeWhile(identity)
          .map(_ => rs.getString(2))
          .toSeq
        assert(tableNames.contains("v_jdbc_cmds"), tableNames)
      }

      assert(!stmt.execute("DROP VIEW v_jdbc_cmds"))

      Seq(
        "num_affected_rows BIGINT",
        "num_affected_rows BIGINT, num_inserted_rows BIGINT",
        "num_affected_rows BIGINT, num_updated_rows BIGINT, num_deleted_rows BIGINT, " +
          "num_inserted_rows BIGINT",
        "num_affected_rows BIGINT, num_deleted_rows BIGINT, num_inserted_rows BIGINT",
        "num_affected_rows BIGINT, message STRING",
        "num_affected_rows BIGINT, other BIGINT").foreach { schema =>
        assert(SparkConnectStatement.isUpdateCountSchema(StructType.fromDDL(schema)), schema)
      }
      assert(!SparkConnectStatement.isUpdateCountSchema(
        StructType.fromDDL("num_affected_rows INT")))
      assert(!SparkConnectStatement.isUpdateCountSchema(
        StructType.fromDDL("num_inserted_rows BIGINT")))
    }
  }

  test("max rows from SparkConnectStatement") {
    def verifyMaxRows(
        expectedRows: Int, query: String)(stmt: Statement): Unit = {
      Using(stmt.executeQuery(query)) { rs =>
        (0 until expectedRows).foreach { _ =>
          assert(rs.next())
        }
        assert(!rs.next())
      }
    }

    withStatement { stmt =>
      // by default, it has no max rows limitation
      assert(stmt.getMaxRows === 0)
      verifyMaxRows(10, "SELECT id FROM range(10)")(stmt)

      val se = intercept[SQLException] {
        stmt.setMaxRows(-1)
      }
      assert(se.getMessage === "The max rows must be zero or a positive integer.")

      stmt.setMaxRows(5)
      assert(stmt.getMaxRows === 5)
      verifyMaxRows(5, "SELECT id FROM range(10)")(stmt)

      // set max rows for query that has LIMIT
      stmt.setMaxRows(5)
      assert(stmt.getMaxRows === 5)
      verifyMaxRows(3, "SELECT id FROM range(10) LIMIT 3")(stmt)
      verifyMaxRows(5, "SELECT id FROM range(10) LIMIT 8")(stmt)

      // set max rows for one statement won't affect others
      withStatement { stmt2 =>
        assert(stmt2.getMaxRows === 0)
        verifyMaxRows(10, "SELECT id FROM range(10)")(stmt2)
      }
    }
  }

  test("fetch size, fetch direction, result set type and query timeout accessors") {
    withStatement { stmt =>
      // fetch size: validated then silently dropped, always reads back as 0
      assert(stmt.getFetchSize === 0)
      stmt.setFetchSize(42)
      assert(stmt.getFetchSize === 0)
      val se1 = intercept[SQLException] {
        stmt.setFetchSize(-1)
      }
      assert(se1.getMessage === "Fetch size must be zero or a positive integer.")

      // fetch direction: only FETCH_FORWARD is supported
      stmt.setFetchDirection(ResultSet.FETCH_FORWARD)
      assert(stmt.getFetchDirection === ResultSet.FETCH_FORWARD)
      intercept[SQLException] {
        stmt.setFetchDirection(ResultSet.FETCH_REVERSE)
      }

      // result set type is forward-only
      assert(stmt.getResultSetType === ResultSet.TYPE_FORWARD_ONLY)

      // query timeout: validated then silently dropped, always reads back as 0
      assert(stmt.getQueryTimeout === 0)
      stmt.setQueryTimeout(30)
      assert(stmt.getQueryTimeout === 0)
      val se2 = intercept[SQLException] {
        stmt.setQueryTimeout(-1)
      }
      assert(se2.getMessage === "Query timeout must be zero or a positive integer.")
    }
  }

  test("getMoreResults terminates JDBC drain loops") {
    // A typical JDBC result-draining loop. With getMoreResults throwing (or not
    // flipping getUpdateCount to -1) this would spin forever; assert it returns.
    def drain(stmt: Statement): Unit = {
      while (stmt.getMoreResults || stmt.getUpdateCount != -1) {}
    }

    withTable("t_drain") {
      withStatement { stmt =>
        // result-bearing command
        assert(stmt.execute("SELECT id FROM range(3)"))
        assert(stmt.getUpdateCount === -1)
        drain(stmt)
        assert(stmt.getResultSet === null)
        assert(stmt.getUpdateCount === -1)

        // result-less command
        assert(!stmt.execute("CREATE TABLE t_drain (id INT) USING Parquet"))
        assert(stmt.getUpdateCount === 0)
        drain(stmt)
        assert(stmt.getUpdateCount === -1)
      }
    }
  }

  test("execute throws SQLException with server-provided SQLState on query failure") {
    withStatement { stmt =>
      val e = intercept[SQLException] {
        stmt.execute("SELECT * FROM this_table_does_not_exist")
      }
      // TABLE_OR_VIEW_NOT_FOUND
      assert(e.getSQLState === "42P01")
      assert(!e.isInstanceOf[SQLNonTransientConnectionException])
      assert(!e.isInstanceOf[SQLTransientConnectionException])
      assert(e.getCause != null)
    }
  }
}
