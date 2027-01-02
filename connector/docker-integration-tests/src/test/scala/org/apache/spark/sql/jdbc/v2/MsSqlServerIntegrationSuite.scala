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

import java.sql.Connection

import scala.util.Using

import org.apache.spark.{SparkConf, SparkException, SparkSQLFeatureNotSupportedException}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{AnalysisException, DataFrame, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.{RowDataSourceScanExec, SparkPlan}
import org.apache.spark.sql.execution.datasources.jdbc.JDBCRDD
import org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTableCatalog
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.jdbc.MsSQLServerDatabaseOnDocker
import org.apache.spark.sql.types._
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
class MsSqlServerIntegrationSuite extends DockerJDBCIntegrationV2Suite with V2JDBCTest {

  object JdbcClientTypes {
    val INTEGER = "int"
    val STRING = "nvarchar"
  }

  def getExternalEngineQuery(executedPlan: SparkPlan): String = {
    getExternalEngineRdd(executedPlan).asInstanceOf[JDBCRDD].getExternalEngineQuery
  }

  def getExternalEngineRdd(executedPlan: SparkPlan): RDD[InternalRow] = {
    val queryNode = executedPlan.collect { case r: RowDataSourceScanExec =>
      r
    }.head
    queryNode.rdd
  }

  // Following tests are disabled for both single and multiple partition read
  override def excluded: Seq[String] = Seq(
    "simple scan with OFFSET (false)",
    "simple scan with OFFSET (true)",
    "simple scan with LIMIT and OFFSET (false)",
    "simple scan with LIMIT and OFFSET (true)",
    "simple scan with paging: top N and OFFSET (false)",
    "simple scan with paging: top N and OFFSET (true)",
    "scan with aggregate push-down: VAR_POP with DISTINCT (false)",
    "scan with aggregate push-down: VAR_POP with DISTINCT (true)",
    "scan with aggregate push-down: COVAR_POP with DISTINCT (false)",
    "scan with aggregate push-down: COVAR_POP with DISTINCT (true)",
    "scan with aggregate push-down: COVAR_POP without DISTINCT (false)",
    "scan with aggregate push-down: COVAR_POP without DISTINCT (true)",
    "scan with aggregate push-down: COVAR_SAMP with DISTINCT (false)",
    "scan with aggregate push-down: COVAR_SAMP with DISTINCT (true)",
    "scan with aggregate push-down: COVAR_SAMP without DISTINCT (false)",
    "scan with aggregate push-down: COVAR_SAMP without DISTINCT (true)",
    "scan with aggregate push-down: CORR with DISTINCT (false)",
    "scan with aggregate push-down: CORR with DISTINCT (true)",
    "scan with aggregate push-down: CORR without DISTINCT (false)",
    "scan with aggregate push-down: CORR without DISTINCT (true)",
    "scan with aggregate push-down: REGR_INTERCEPT with DISTINCT (false)",
    "scan with aggregate push-down: REGR_INTERCEPT with DISTINCT (true)",
    "scan with aggregate push-down: REGR_INTERCEPT without DISTINCT (false)",
    "scan with aggregate push-down: REGR_INTERCEPT without DISTINCT (true)",
    "scan with aggregate push-down: REGR_SLOPE with DISTINCT (false)",
    "scan with aggregate push-down: REGR_SLOPE with DISTINCT (true)",
    "scan with aggregate push-down: REGR_SLOPE without DISTINCT (false)",
    "scan with aggregate push-down: REGR_SLOPE without DISTINCT (true)",
    "scan with aggregate push-down: REGR_R2 with DISTINCT (false)",
    "scan with aggregate push-down: REGR_R2 with DISTINCT (true)",
    "scan with aggregate push-down: REGR_R2 without DISTINCT (false)",
    "scan with aggregate push-down: REGR_R2 without DISTINCT (true)",
    "scan with aggregate push-down: REGR_SXY with DISTINCT (false)",
    "scan with aggregate push-down: REGR_SXY with DISTINCT (true)",
    "scan with aggregate push-down: REGR_SXY without DISTINCT (false)",
    "scan with aggregate push-down: REGR_SXY without DISTINCT (true)")

  override val catalogName: String = "mssql"
  override val db = new MsSQLServerDatabaseOnDocker

  // MsSqlServer has no boolean type, so IS [NOT] NULL over a predicate is not pushed down.
  override protected def supportsIsNullOverPredicate: Boolean = false

  override def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.catalog.mssql", classOf[JDBCTableCatalog].getName)
    .set("spark.sql.catalog.mssql.url", db.getJdbcUrl(dockerIp, externalPort))
    .set("spark.sql.catalog.mssql.pushDownAggregate", "true")
    .set("spark.sql.catalog.mssql.pushDownLimit", "true")

  override def tablePreparation(connection: Connection): Unit = {
    connection.prepareStatement(
      "CREATE TABLE employee (dept INT, name VARCHAR(32), salary NUMERIC(20, 2), bonus FLOAT)")
      .executeUpdate()
    connection.prepareStatement(
      s"""CREATE TABLE pattern_testing_table (
         |pattern_testing_col VARCHAR(50)
         |)
                   """.stripMargin
    ).executeUpdate()
  }

  override def testRenameColumn(tbl: String): Unit = {
    sql(s"ALTER TABLE $tbl RENAME COLUMN ID TO RENAMED")
    val t = spark.table(s"$tbl")
    val expectedSchema = new StructType()
      .add("RENAMED", StringType, true, defaultMetadata(StringType, JdbcClientTypes.STRING))
      .add("ID1", StringType, true, defaultMetadata(StringType, JdbcClientTypes.STRING))
      .add("ID2", StringType, true, defaultMetadata(StringType, JdbcClientTypes.STRING))
    assert(t.schema === expectedSchema)
  }

  override def notSupportsTableComment: Boolean = true

  override def testUpdateColumnType(tbl: String): Unit = {
    sql(s"CREATE TABLE $tbl (ID INTEGER)")
    var t = spark.table(tbl)
    var expectedSchema = new StructType()
      .add("ID", IntegerType, true, defaultMetadata(IntegerType, JdbcClientTypes.INTEGER))
    assert(t.schema === expectedSchema)
    sql(s"ALTER TABLE $tbl ALTER COLUMN id TYPE STRING")
    t = spark.table(tbl)
    expectedSchema = new StructType()
      .add("ID", StringType, true, defaultMetadata(StringType, JdbcClientTypes.STRING))
    assert(t.schema === expectedSchema)
    // Update column type from STRING to INTEGER
    val sql1 = s"ALTER TABLE $tbl ALTER COLUMN id TYPE INTEGER"
    checkError(
      exception = intercept[AnalysisException] {
        sql(sql1)
      },
      condition = "NOT_SUPPORTED_CHANGE_COLUMN",
      parameters = Map(
        "originType" -> "\"STRING\"",
        "newType" -> "\"INT\"",
        "newName" -> "`ID`",
        "originName" -> "`ID`",
        "table" -> s"`$catalogName`.`alt_table`"),
      context = ExpectedContext(fragment = sql1, start = 0, stop = 55)
    )
  }

  override def testUpdateColumnNullability(tbl: String): Unit = {
    sql(s"CREATE TABLE $tbl (ID STRING NOT NULL)")
    // Update nullability is unsupported for mssql db.
    checkError(
      exception = intercept[SparkSQLFeatureNotSupportedException] {
        sql(s"ALTER TABLE $tbl ALTER COLUMN ID DROP NOT NULL")
      },
      condition = "UNSUPPORTED_FEATURE.UPDATE_COLUMN_NULLABILITY")
  }

  test("SPARK-47440: SQLServer does not support boolean expression in binary comparison") {
    val df1 = sql("SELECT name FROM " +
      s"$catalogName.employee WHERE ((name LIKE 'am%') = (name LIKE '%y'))")
    checkFilterPushed(df1)
    assert(df1.collect().length == 4)

    val df2 = sql("SELECT name FROM " +
      s"$catalogName.employee " +
      "WHERE ((name NOT LIKE 'am%') = (name NOT LIKE '%y'))")
    checkFilterPushed(df2)
    assert(df2.collect().length == 4)

    val df3 = sql("SELECT name FROM " +
      s"$catalogName.employee " +
      "WHERE (dept > 1 AND ((name LIKE 'am%') = (name LIKE '%y')))")
    checkFilterPushed(df3)
    assert(df3.collect().length == 3)
  }

  test("SPARK-47994: SQLServer does not support 1 or 0 as boolean type in CASE WHEN filter") {
    val df = sql(
      s"""
        |WITH tbl AS (
        |SELECT CASE
        |WHEN e.dept = 1 THEN 'first' WHEN e.dept = 2 THEN 'second' ELSE 'third' END
        |AS deptString FROM $catalogName.employee as e)
        |SELECT * FROM tbl
        |WHERE deptString = 'first'
        |""".stripMargin)
    checkFilterPushed(df)
    assert(df.collect().length == 2)
  }

  test("SPARK-50087: SqlServer handle booleans in CASE WHEN test") {
    val df = sql(
      s"""|SELECT * FROM $catalogName.employee
          |WHERE CASE WHEN name = 'Legolas' THEN name = 'Elf' ELSE NOT (name = 'Wizard') END
          |""".stripMargin
    )

    checkFilterPushed(df)
    // scalastyle:off
    assert(getExternalEngineQuery(df.queryExecution.executedPlan) ==
      """SELECT  "dept","name","salary","bonus" FROM "employee" WHERE (CASE WHEN ("name" = 'Legolas') THEN IIF(("name" = 'Elf'), 1, 0) ELSE IIF(("name" <> 'Wizard'), 1, 0) END = 1)  """
    )
    // scalastyle:on
    df.collect()
  }

  test("SPARK-50087: SqlServer handle booleans in CASE WHEN with always true test") {
    val df = sql(
      s"""|SELECT * FROM $catalogName.employee
          |WHERE CASE WHEN (name = 'Legolas') THEN (name = 'Elf') ELSE (1=1) END
          |""".stripMargin
    )

    checkFilterPushed(df)
    // scalastyle:off
    assert(getExternalEngineQuery(df.queryExecution.executedPlan) ==
      """SELECT  "dept","name","salary","bonus" FROM "employee" WHERE (CASE WHEN ("name" = 'Legolas') THEN IIF(("name" = 'Elf'), 1, 0) ELSE 1 END = 1)  """
    )
    // scalastyle:on
    df.collect()
  }

  test("SPARK-50087: SqlServer handle booleans in nested CASE WHEN test") {
    val df = sql(
      s"""|SELECT * FROM $catalogName.employee
          |WHERE CASE WHEN (name = 'Legolas') THEN
          | CASE WHEN (name = 'Elf') THEN (name = 'Elrond') ELSE (name = 'Gandalf') END
          | ELSE (name = 'Sauron') END
          |""".stripMargin
    )

    checkFilterPushed(df)
    // scalastyle:off
    assert(getExternalEngineQuery(df.queryExecution.executedPlan) ==
      """SELECT  "dept","name","salary","bonus" FROM "employee" WHERE (CASE WHEN ("name" = 'Legolas') THEN IIF((CASE WHEN ("name" = 'Elf') THEN IIF(("name" = 'Elrond'), 1, 0) ELSE IIF(("name" = 'Gandalf'), 1, 0) END = 1), 1, 0) ELSE IIF(("name" = 'Sauron'), 1, 0) END = 1)  """
    )
    // scalastyle:on
    df.collect()
  }

  test("SPARK-50087: SqlServer handle non-booleans in nested CASE WHEN test") {
    val df = sql(
      s"""|SELECT * FROM $catalogName.employee
          |WHERE CASE WHEN (name = 'Legolas') THEN
          | CASE WHEN (name = 'Elf') THEN 'Elf' ELSE 'Wizard' END
          | ELSE 'Sauron' END = name
          |""".stripMargin
    )

    checkFilterPushed(df)
    // scalastyle:off
    assert(getExternalEngineQuery(df.queryExecution.executedPlan) ==
      """SELECT  "dept","name","salary","bonus" FROM "employee" WHERE ("name" IS NOT NULL) AND ((CASE WHEN "name" = 'Legolas' THEN CASE WHEN "name" = 'Elf' THEN 'Elf' ELSE 'Wizard' END ELSE 'Sauron' END) = "name")  """
    )
    // scalastyle:on
    df.collect()
  }

  test("SPARK-51321: SQLServer pushdown for RPAD expression on string column") {
    val df = sql(
      s"""|SELECT name FROM $catalogName.employee
          |WHERE rpad(name, 10, 'x') = 'amyxxxxxxx'
          |""".stripMargin
    )
    checkFilterPushed(df)
    val rows = df.collect()
    assert(rows.length == 1)
    assert(rows(0).getString(0) === "amy")
  }

  test("SPARK-51321: SQLServer pushdown for LPAD expression on string column") {
    val df = sql(
      s"""|SELECT name FROM $catalogName.employee
          |WHERE lpad(name, 10, 'x') = 'xxxxxxxamy'
          |""".stripMargin
    )
    checkFilterPushed(df)
    val rows = df.collect()
    assert(rows.length == 1)
    assert(rows(0).getString(0) === "amy")
  }

  test("SPARK-62136: CAST to STRING from types MsSqlServer renders differently is not pushed") {
    val table = s"$catalogName.cast_to_string"
    val tsTable = s"$catalogName.cast_ts_bin_to_string"
    withTable(table, tsTable) {
      sql(s"CREATE TABLE $table (id INT, d DOUBLE, r FLOAT, b BOOLEAN, s STRING)")
      sql(s"INSERT INTO $table VALUES (1, 1.5, 1.5, true, '1.5'), " +
        "(2, 100.0, 100.0, false, '100.0'), (3, 123.456789, 123.4567, true, '123.456789'), " +
        "(4, 1234567.0, 1234567.0, false, '100')")
      sql(s"CREATE TABLE $tsTable (id INT, ts TIMESTAMP, bin BINARY, s STRING)")
      sql(s"INSERT INTO $tsTable VALUES " +
        "(1, TIMESTAMP '2024-01-01 00:00:00', X'616263', '2024-01-01 00:00:00'), " +
        "(2, TIMESTAMP '2024-06-15 12:30:45', X'78797A', 'abc')")
      // If pushed, MsSqlServer would render d as '1.5', '100', '123.457' and '1.23457e+006',
      // r as '123.457', b as '1' or '0', ts as 'Jan  1 2024 12:00AM' and bin as UTF-16 text,
      // so each of these queries would return wrong rows.
      val cases = Seq(
        s"SELECT id FROM $table WHERE CAST(d AS STRING) = '100.0'" -> Seq(Row(2)),
        s"SELECT id FROM $table WHERE CAST(d AS STRING) = '123.456789'" -> Seq(Row(3)),
        s"SELECT id FROM $table WHERE startswith(CAST(d AS STRING), '1234567')" -> Seq(Row(4)),
        s"SELECT id FROM $table WHERE CAST(d AS STRING) = s" -> Seq(Row(1), Row(2), Row(3)),
        s"SELECT id FROM $table WHERE lpad(CAST(d AS STRING), 6, 'v') = 'v100.0'" -> Seq(Row(2)),
        s"SELECT id FROM $table WHERE d LIKE '1.%'" -> Seq(Row(1)),
        s"SELECT MAX(CAST(d AS STRING)), MIN(CAST(d AS STRING)) FROM $table" ->
          Seq(Row("1234567.0", "1.5")),
        s"SELECT x.id, y.id FROM $table x JOIN $table y ON CAST(x.d AS STRING) = y.s" ->
          Seq(Row(1, 1), Row(2, 2), Row(3, 3)),
        s"SELECT id FROM $table WHERE CAST(r AS STRING) = '123.4567'" -> Seq(Row(3)),
        s"SELECT id FROM $table WHERE CAST(b AS STRING) = 'true'" -> Seq(Row(1), Row(3)),
        s"SELECT id FROM $table WHERE CAST(b AS STRING) = 'false'" -> Seq(Row(2), Row(4)),
        s"SELECT id FROM $table WHERE CAST(b AS STRING) IN ('true', 'false')" ->
          Seq(Row(1), Row(2), Row(3), Row(4)),
        s"SELECT id FROM $tsTable WHERE CAST(ts AS STRING) = '2024-01-01 00:00:00'" ->
          Seq(Row(1)),
        s"SELECT id FROM $tsTable WHERE startswith(CAST(ts AS STRING), '2024-06')" -> Seq(Row(2)),
        s"SELECT MAX(CAST(ts AS STRING)) FROM $tsTable" -> Seq(Row("2024-06-15 12:30:45")),
        s"SELECT x.id, y.id FROM $tsTable x JOIN $tsTable y ON CAST(x.ts AS STRING) = y.s" ->
          Seq(Row(1, 1)),
        s"SELECT id FROM $tsTable WHERE CAST(bin AS STRING) = 'abc'" -> Seq(Row(1)),
        s"SELECT x.id, y.id FROM $tsTable x JOIN $tsTable y ON CAST(x.bin AS STRING) = y.s" ->
          Seq(Row(1, 2)))
      withSQLConf(SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "true") {
        cases.foreach { case (query, expected) =>
          val df = sql(query)
          // The plan before AQE, so every scan is found under an aggregate or a join too.
          val remoteQueries = df.queryExecution.sparkPlan.collect {
            case scan: RowDataSourceScanExec =>
              scan.rdd.asInstanceOf[JDBCRDD].getExternalEngineQuery
          }
          assert(remoteQueries.nonEmpty, query)
          assert(!remoteQueries.exists(_.contains("NVARCHAR")), s"$query: $remoteQueries")
          checkAnswer(df, expected)
        }
      }
    }
  }

  test("SPARK-62136: CAST to STRING from decimals is pushed only for columns with scale <= 6") {
    val table = s"$catalogName.cast_decimal_to_string"
    withTable(table) {
      sql(s"CREATE TABLE $table " +
        "(id INT, c DECIMAL(38, 0), d DECIMAL(38, 6), z DECIMAL(20, 10))")
      sql(s"INSERT INTO $table VALUES (1, 3, 0.5, 0), (2, 1, 0.25, 1)")
      // MONEY and SMALLMONEY columns, which Spark reads as decimals, can only be created here.
      Using.resource(getConnection()) { conn =>
        conn.prepareStatement(
          "CREATE TABLE cast_money_to_string (id INT, m MONEY, sm SMALLMONEY)").executeUpdate()
        conn.prepareStatement("INSERT INTO cast_money_to_string VALUES " +
          "(1, 123.4567, 214748.3647), (2, 1.5, 2.25)").executeUpdate()
      }
      try {
        def remoteQueries(df: DataFrame): Seq[String] = df.queryExecution.sparkPlan.collect {
          case scan: RowDataSourceScanExec =>
            scan.rdd.asInstanceOf[JDBCRDD].getExternalEngineQuery
        }
        val money = s"$catalogName.cast_money_to_string"
        // Decimal columns with a scale up to 6 are pushed, cast to Spark's DECIMAL(p, s) first,
        // so MONEY values keep their 4 fractional digits instead of SQL Server's 2.
        Seq(
          s"SELECT id FROM $table WHERE CAST(d AS STRING) = '0.500000'" -> Seq(Row(1)),
          s"SELECT id FROM $money WHERE CAST(sm AS STRING) = '214748.3647'" -> Seq(Row(1)),
          s"SELECT MAX(CAST(m AS STRING)) FROM $money" -> Seq(Row("123.4567"))
        ).foreach { case (query, expected) =>
          val df = sql(query)
          assert(remoteQueries(df).exists(_.contains("AS DECIMAL(")),
            s"$query: ${remoteQueries(df)}")
          checkAnswer(df, expected)
        }
        // A computed decimal is typed by SQL Server's own rules (it prints 3 + 0.5 as '4'), and
        // with ANSI mode off Spark can print decimals with a scale above 6 in exponent notation.
        Seq(
          (s"SELECT id FROM $table WHERE CAST(c + d AS STRING) = '3.500000'", "true", Row(1)),
          (s"SELECT id FROM $table WHERE CAST(z AS STRING) = '0E-10'", "false", Row(1))
        ).foreach { case (query, ansi, expected) =>
          withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
            val df = sql(query)
            assert(remoteQueries(df).nonEmpty, query)
            assert(!remoteQueries(df).exists(_.contains("NVARCHAR")),
              s"$query: ${remoteQueries(df)}")
            checkAnswer(df, Seq(expected))
          }
        }
      } finally {
        Using.resource(getConnection()) { conn =>
          conn.prepareStatement("DROP TABLE cast_money_to_string").executeUpdate()
        }
      }
    }
  }

  test("SPARK-60479: CHAR read-side padding with NULL") {
    val table = s"$catalogName.char_pad"
    withTable(table) {
      sql(s"CREATE TABLE $table (id INT, flag CHAR(5))")
      sql(s"INSERT INTO $table VALUES (1, 'Y'), (2, NULL), (3, 'YES')")
      val eq = sql(s"SELECT id FROM $table WHERE flag = 'Y'")
      checkFilterPushed(eq)
      val eqRows = eq.collect()
      assert(eqRows.length === 1)
      assert(eqRows(0).getInt(0) === 1)
      val isNull = sql(s"SELECT id FROM $table WHERE flag IS NULL")
      checkFilterPushed(isNull)
      val nullRows = isNull.collect()
      assert(nullRows.length === 1)
      assert(nullRows(0).getInt(0) === 2)
      val notIn = sql(s"SELECT id FROM $table WHERE flag NOT IN ('Y', 'N')")
      checkFilterPushed(notIn)
      val notInRows = notIn.collect().map(_.getInt(0)).toSet
      assert(notInRows === Set(3))
      val cnt = sql(s"SELECT COUNT(flag) FROM $table")
      assert(cnt.collect()(0).getLong(0) === 2)
      val grp = sql(s"SELECT flag IS NULL, COUNT(*) FROM $table GROUP BY flag")
      val grpRows = grp.collect().map(r => (r.getBoolean(0), r.getLong(1))).toSet
      assert(grpRows === Set((false, 1L), (true, 1L)))
    }
  }

  test("SPARK-63226: boolean literals in IN are pushed down as 1 and 0") {
    withSQLConf(SQLConf.LEGACY_MSSQLSERVER_BOOLEAN_IN_PUSHDOWN_ENABLED.key -> "false") {
      val table = s"$catalogName.bit_in"
      withTable(table) {
        sql(s"CREATE TABLE $table (id INT, b BOOLEAN)")
        sql(s"INSERT INTO $table VALUES (1, true), (2, false), (3, NULL)")
        val df = sql(s"SELECT id FROM $table WHERE b IN (true, false)")
        checkFilterPushed(df)
        val query = getExternalEngineQuery(df.queryExecution.executedPlan)
        assert(query.contains("\"b\" IN (1, 0)"), query)
        checkAnswer(df, Seq(Row(1), Row(2)))
        // Pushed, the NULL row would match as IIF("b" IN (1, 0), 1, 0) = 0.
        val nullSafe = sql(s"SELECT id FROM $table WHERE (b IN (true, false)) <=> false")
        checkFilterPushed(nullSafe, false)
        checkAnswer(nullSafe, Seq.empty)

        // `inputFiles` pushes the filter under the legacy conf. Recompiled in the tasks without
        // it, the filter would be refused and drop out of the WHERE clause.
        val legacy =
          withSQLConf(SQLConf.LEGACY_MSSQLSERVER_BOOLEAN_IN_PUSHDOWN_ENABLED.key -> "true") {
            val df = sql(s"SELECT id FROM $table WHERE (b IN (true, false)) <=> false")
            df.inputFiles
            df
          }
        // SQL Server rejects the legacy SQL, so the error shows the filter reached it.
        val e = intercept[SparkException](legacy.collect())
        assert(e.getMessage.contains("Incorrect syntax"), e.getMessage)
      }
    }
  }

  test("SPARK-58372: pushed integral casts of MONEY values truncate like Spark") {
    val tableName = "money_cast"
    val table = s"$catalogName.$tableName"
    withTable(table) {
      Using.resource(getConnection()) { conn =>
        conn.prepareStatement(
          s"CREATE TABLE $tableName (m MONEY, sm SMALLMONEY, label VARCHAR(8))").executeUpdate()
        conn.prepareStatement(
          s"INSERT INTO $tableName VALUES (1.6, 1.6, 'a'), (2.6, 2.6, 'b'), (-1.6, -1.6, 'c')")
          .executeUpdate()
      }
      // SQL Server's own cast rounds MONEY, which would match 1.6 and sum to 2 + 3 + (-2) = 3.
      checkIntegralCastsTruncate(table, Seq("m", "sm"))
    }
  }
}
