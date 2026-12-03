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

import java.sql.Connection

import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.jdbc.{DockerJDBCIntegrationSuite, JdbcDialect, PostgresDatabaseOnDocker, PostgresDialect}
import org.apache.spark.sql.jdbc.v2.JDBCV2JoinPushdownIntegrationSuiteBase
import org.apache.spark.tags.DockerTest

/**
 * To run this test suite for a specific version (e.g., postgres:18.2-alpine)
 * {{{
 *   ENABLE_DOCKER_INTEGRATION_TESTS=1 POSTGRES_DOCKER_IMAGE_NAME=postgres:18.2-alpine
 *     ./build/sbt -Pdocker-integration-tests "testOnly *v2.PostgresIntegrationSuite"
 * }}}
 */
@DockerTest
class PostgresJoinPushdownIntegrationSuite
  extends DockerJDBCIntegrationSuite
    with JDBCV2JoinPushdownIntegrationSuiteBase {
  override val db = new PostgresDatabaseOnDocker

  override lazy val url = db.getJdbcUrl(dockerIp, externalPort)

  override val jdbcDialect: JdbcDialect = PostgresDialect()

  // This method comes from DockerJDBCIntegrationSuite
  override def dataPreparation(connection: Connection): Unit = {
    super.dataPreparation()
  }

  test("Join on columns with conflicting collations is not pushed down") {
    val schema = quoteSchemaName(namespace)
    withConnection { conn =>
      Seq(
        s"""CREATE TABLE $schema."collation_posix" (id INT, name VARCHAR(20) COLLATE "POSIX")""",
        s"""CREATE TABLE $schema."collation_c" (id INT, name VARCHAR(20) COLLATE "C")""",
        s"""INSERT INTO $schema."collation_posix" VALUES (1, 'a'), (2, 'B'), (3, 'c')""",
        s"""INSERT INTO $schema."collation_c" VALUES (2, 'B'), (3, 'c'), (4, 'd')""",
        // Postgres reports the conflict while planning only when the tables have statistics.
        s"""ANALYZE $schema."collation_posix"""",
        s"""ANALYZE $schema."collation_c""""
      ).foreach(conn.prepareStatement(_).executeUpdate())
    }
    val sqlQuery =
      s"""
         |SELECT a.id, b.id FROM $catalogAndNamespace.collation_posix a
         |JOIN $catalogAndNamespace.collation_c b ON a.name = b.name
         |""".stripMargin
    val expected = withSQLConf(SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "false") {
      sql(sqlQuery).collect().toSeq
    }
    withSQLConf(
        SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "true",
        SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN_VALIDATION.key -> "true") {
      val df = sql(sqlQuery)
      checkJoinNotPushed(df)
      checkAnswer(df, expected)
    }
  }
}
