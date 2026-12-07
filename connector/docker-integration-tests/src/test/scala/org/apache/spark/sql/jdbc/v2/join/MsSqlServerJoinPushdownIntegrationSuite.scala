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
import java.util.Locale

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
}
