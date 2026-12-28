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

package org.apache.spark.sql.jdbc.v2.join

import java.sql.{Connection, SQLException}
import java.util.Locale

import scala.util.Using

import com.microsoft.sqlserver.jdbc.SQLServerConnectionPoolDataSource

import org.apache.spark.sql.Row
import org.apache.spark.sql.execution.datasources.jdbc.JDBCOptions
import org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTableCatalog
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.jdbc.{DockerJDBCIntegrationSuite, JdbcDialect, MsSQLServerDatabaseOnDocker, MsSqlServerDialect}
import org.apache.spark.sql.jdbc.v2.JDBCV2JoinPushdownIntegrationSuiteBase
import org.apache.spark.tags.DockerTest

/**
 * To run this test suite for a specific version (e.g., 2022-CU15-ubuntu-22.04):
 * {{{
 *   ENABLE_DOCKER_INTEGRATION_TESTS=1
 *   MSSQLSERVER_DOCKER_IMAGE_NAME=mcr.microsoft.com/mssql/server:2022-CU15-ubuntu-22.04
 *     ./build/sbt -Pdocker-integration-tests "testOnly *v2*MsSqlServerIntegrationSuite"
 * }}}
 */
@DockerTest
class MsSqlServerJoinPushdownIntegrationSuite
  extends DockerJDBCIntegrationSuite
    with JDBCV2JoinPushdownIntegrationSuiteBase {
  override val db = new MsSQLServerDatabaseOnDocker

  override lazy val url = db.getJdbcUrl(dockerIp, externalPort)

  override val jdbcDialect: JdbcDialect = MsSqlServerDialect()

  override def caseConvert(identifier: String): String = identifier.toUpperCase(Locale.ROOT)

  // This method comes from DockerJDBCIntegrationSuite
  override def dataPreparation(connection: Connection): Unit = {
    super.dataPreparation()
  }

  override protected def supportsConflictingCollationJoin: Boolean = true

  override protected def prepareConflictingCollationJoin(): (String, String) = {
    val schema = quoteSchemaName(namespace)
    withConnection { conn =>
      Seq(
        s"CREATE TABLE $schema.COLLATION_CI " +
          "(ID INT, NAME VARCHAR(20) COLLATE Latin1_General_CI_AS)",
        s"CREATE TABLE $schema.COLLATION_CS " +
          "(ID INT, NAME VARCHAR(20) COLLATE Latin1_General_CS_AS)",
        s"INSERT INTO $schema.COLLATION_CI VALUES (1, 'a'), (2, 'B'), (3, 'c')",
        s"INSERT INTO $schema.COLLATION_CS VALUES (2, 'B'), (3, 'c'), (4, 'd')"
      ).foreach(conn.prepareStatement(_).executeUpdate())
    }
    val sqlQuery =
      s"""
         |SELECT a.ID, b.ID FROM $catalogAndNamespace.COLLATION_CI a
         |JOIN $catalogAndNamespace.COLLATION_CS b ON a.NAME = b.NAME
         |""".stripMargin
    val remoteQuery =
      s"SELECT a.ID, b.ID FROM $schema.COLLATION_CI a " +
        s"JOIN $schema.COLLATION_CS b ON a.NAME = b.NAME"
    (sqlQuery, remoteQuery)
  }

  test("Cross-database join with a memory-optimized table falls back to Spark") {
    withConnection { conn =>
      Seq(
        "CREATE DATABASE xs_mem",
        "ALTER DATABASE xs_mem ADD FILEGROUP xs_mem_fg CONTAINS MEMORY_OPTIMIZED_DATA",
        "ALTER DATABASE xs_mem ADD FILE " +
          "(NAME='xs_mem_data', FILENAME='/var/opt/mssql/data/xs_mem_data') " +
          "TO FILEGROUP xs_mem_fg",
        "CREATE DATABASE xs_disk"
      ).foreach(conn.prepareStatement(_).executeUpdate())
      conn.setCatalog("xs_mem")
      Seq(
        "CREATE TABLE dbo.t1 (id INT NOT NULL PRIMARY KEY NONCLUSTERED, v INT) " +
          "WITH (MEMORY_OPTIMIZED=ON, DURABILITY=SCHEMA_ONLY)",
        "CREATE TABLE dbo.same_db (id INT, w INT)",
        "INSERT INTO dbo.t1 VALUES (1, 10), (2, 20)",
        "INSERT INTO dbo.same_db VALUES (1, 100), (3, 300)"
      ).foreach(conn.prepareStatement(_).executeUpdate())
      conn.setCatalog("xs_disk")
      Seq(
        "CREATE TABLE dbo.t2 (id INT, w INT)",
        "INSERT INTO dbo.t2 VALUES (1, 100), (3, 300)"
      ).foreach(conn.prepareStatement(_).executeUpdate())
    }

    val remoteQuery =
      "SELECT a.id, a.v, b.w FROM xs_mem.dbo.t1 a " +
        "JOIN xs_disk.dbo.t2 b ON a.id = b.id"
    val error = intercept[SQLException] {
      withConnection(_.prepareStatement(remoteQuery).executeQuery())
    }
    assert(error.getErrorCode == 41317)

    val memoryTable = s"$catalogName.xs_mem.dbo.t1"
    val diskTable = s"$catalogName.xs_disk.dbo.t2"
    val joinQuery =
      s"SELECT a.id, a.v, b.w FROM $memoryTable a JOIN $diskTable b ON a.id = b.id"
    checkAnswer(sql(s"SELECT id, v FROM $memoryTable"), Seq(Row(1, 10), Row(2, 20)))
    checkAnswer(sql(s"SELECT id, w FROM $diskTable"), Seq(Row(1, 100), Row(3, 300)))
    withSQLConf(SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "false") {
      checkAnswer(sql(joinQuery), Seq(Row(1, 10, 100)))
    }
    withSQLConf(
        SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "true",
        SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN_VALIDATION.key -> "true") {
      val sameDatabaseQuery =
        s"SELECT a.id, a.v, b.w FROM $memoryTable a " +
          s"JOIN $catalogName.xs_mem.dbo.same_db b ON a.id = b.id"
      val df = sql(sameDatabaseQuery)
      checkJoinPushed(df)
      checkAnswer(df, Seq(Row(1, 10, 100)))
    }
    withSQLConf(
        SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "true",
        SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN_VALIDATION.key -> "false") {
      val df = sql(joinQuery)
      checkJoinPushed(df)
      val failure = intercept[Exception] { df.collect() }
      val sqlError = Iterator.iterate(failure: Throwable)(_.getCause)
        .takeWhile(_ != null)
        .collectFirst { case e: SQLException => e }
      assert(sqlError.exists(_.getErrorCode == 41317))
    }
    withSQLConf(
        SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "true",
        SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN_VALIDATION.key -> "true") {
      val df = sql(joinQuery)
      checkJoinNotPushed(df)
      checkAnswer(df, Seq(Row(1, 10, 100)))
    }

    def sessionId(conn: Connection): Int = {
      Using.resource(conn.createStatement()) { statement =>
        Using.resource(statement.executeQuery("SELECT @@SPID, 123")) { result =>
          assert(result.next())
          assert(result.getInt(2) == 123)
          result.getInt(1)
        }
      }
    }

    val dataSource = new SQLServerConnectionPoolDataSource()
    dataSource.setURL(url)
    val pool = dataSource.getPooledConnection
    try {
      val firstSessionId = Using.resource(pool.getConnection) { conn =>
        val id = sessionId(conn)
        val quotedQuery =
          "(SELECT N'O''Brien' AS label, 1/(id-id) AS value FROM xs_disk.dbo.t2) q"
        val validationQuery = jdbcDialect.getJoinValidationQuery(quotedQuery).get
        Using.resource(conn.prepareStatement(validationQuery)) { statement =>
          Using.resource(statement.executeQuery()) { result =>
            assert(result.getMetaData.getColumnCount == 2)
            assert(!result.next())
          }
        }
        assert(sessionId(conn) == id)

        val rejectedQuery = jdbcDialect.getJoinValidationQuery(s"($remoteQuery) q").get
        val rejection = intercept[SQLException] {
          Using.resource(conn.prepareStatement(rejectedQuery))(_.executeQuery())
        }
        assert(rejection.getErrorCode == 41317)
        assert(sessionId(conn) == id)
        id
      }
      Using.resource(pool.getConnection) { conn =>
        assert(sessionId(conn) == firstSessionId)
      }
    } finally {
      pool.close()
    }
  }

  test("Join validation declines a nonempty prepareQuery") {
    val options = Map("url" -> url, "dbtable" -> "unused")
    assert(jdbcDialect.canValidateJoin(new JDBCOptions(options)))
    assert(jdbcDialect.canValidateJoin(new JDBCOptions(options + ("prepareQuery" -> ""))))
    Seq(" ", "WITH prep AS (SELECT 1 AS id)", "SELECT 1 AS id INTO #temp").foreach { prefix =>
      assert(!jdbcDialect.canValidateJoin(new JDBCOptions(options + ("prepareQuery" -> prefix))))
    }

    val prefixCatalog = "prepare_join_catalog"
    withSQLConf(
        s"spark.sql.catalog.$prefixCatalog" -> classOf[JDBCTableCatalog].getName,
        s"spark.sql.catalog.$prefixCatalog.url" -> url,
        s"spark.sql.catalog.$prefixCatalog.pushDownJoin" -> "true",
        s"spark.sql.catalog.$prefixCatalog.caseSensitive" -> "false",
        s"spark.sql.catalog.$prefixCatalog.prepareQuery" -> "WITH prep AS (SELECT 1 AS id)",
        SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "true",
        SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN_VALIDATION.key -> "true") {
      val namespaceName = caseConvert(namespace)
      val query =
        s"""
           |SELECT a.ID, b.NEXT_ID FROM $prefixCatalog.$namespaceName.$casedJoinTableName1 a
           |JOIN $prefixCatalog.$namespaceName.$casedJoinTableName2 b ON a.ID = b.ID
           |""".stripMargin
      val expected = withSQLConf(SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "false") {
        sql(query).collect().toSeq
      }
      val df = sql(query)
      checkJoinNotPushed(df)
      checkAnswer(df, expected)
    }
  }
}
