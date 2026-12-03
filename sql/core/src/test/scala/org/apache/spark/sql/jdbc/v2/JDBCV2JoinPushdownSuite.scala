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

package org.apache.spark.sql.jdbc.v2

import java.util.Locale

import org.apache.spark.SparkConf
import org.apache.spark.sql.ExplainSuiteHelper
import org.apache.spark.sql.connector.DataSourcePushdownTestUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.jdbc.{H2Dialect, JdbcDialect, JdbcDialects}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.util.Utils

@DataSourceV2Test
class JDBCV2JoinPushdownSuite
  extends SharedSparkSession
  with ExplainSuiteHelper
  with DataSourcePushdownTestUtils
  with JDBCV2JoinPushdownIntegrationSuiteBase {
  val tempDir = Utils.createTempDir()
  override val url = s"jdbc:h2:${tempDir.getCanonicalPath};user=testUser;password=testPass"

  override val jdbcDialect: JdbcDialect = H2Dialect()

  override def sparkConf: SparkConf = super.sparkConf
    .set(s"spark.sql.catalog.$catalogName.driver", "org.h2.Driver")

  override def caseConvert(identifier: String): String = identifier.toUpperCase(Locale.ROOT)

  override def beforeAll(): Unit = {
    Utils.classForName("org.h2.Driver")
    super.beforeAll()
    dataPreparation()
    // Registering the dialect because of CI running multiple tests. For example, in
    // QueryExecutionErrorsSuite H2 dialect is being registered, and somewhere it is
    // not registered back. The suite should be fixed, but to be safe for now, we are
    // always registering H2 dialect before test execution.
    JdbcDialects.registerDialect(H2Dialect())
  }

  override def afterAll(): Unit = {
    Utils.deleteRecursively(tempDir)
    super.afterAll()
  }

  test("Join is not pushed down when the remote database rejects the join validation query") {
    // Stands in for a remote database that rejects the pushed join SQL while planning it.
    val rejectingDialect = new H2Dialect() {
      override def getJoinValidationQuery(query: String): String =
        s"SELECT * FROM $query WHERE NO_SUCH_COLUMN = 1"
    }
    val sqlQuery =
      s"""
         |SELECT a.id, b.next_id FROM $catalogAndNamespace.$casedJoinTableName1 a
         |JOIN $catalogAndNamespace.$casedJoinTableName2 b ON a.id = b.id
         |""".stripMargin
    val expected = withSQLConf(SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "false") {
      sql(sqlQuery).collect().toSeq
    }
    JdbcDialects.unregisterDialect(H2Dialect())
    try {
      JdbcDialects.registerDialect(rejectingDialect)
      withSQLConf(
          SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "true",
          SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN_VALIDATION.key -> "true") {
        val df = sql(sqlQuery)
        checkJoinNotPushed(df)
        checkAnswer(df, expected)
      }
      withSQLConf(
          SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "true",
          SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN_VALIDATION.key -> "false") {
        val df = sql(sqlQuery)
        checkJoinPushed(df)
        checkAnswer(df, expected)
      }
    } finally {
      JdbcDialects.unregisterDialect(rejectingDialect)
      JdbcDialects.registerDialect(H2Dialect())
    }
  }
}
