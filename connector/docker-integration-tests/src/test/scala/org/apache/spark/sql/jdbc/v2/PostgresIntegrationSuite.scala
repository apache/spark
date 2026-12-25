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

import org.apache.spark.{SparkConf, SparkSQLException}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException
import org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTableCatalog
import org.apache.spark.sql.jdbc.PostgresDatabaseOnDocker
import org.apache.spark.sql.types._
import org.apache.spark.tags.DockerTest

/**
 * To run this test suite for a specific version (e.g., postgres:18.2-alpine)
 * {{{
 *   ENABLE_DOCKER_INTEGRATION_TESTS=1 POSTGRES_DOCKER_IMAGE_NAME=postgres:18.2-alpine
 *     ./build/sbt -Pdocker-integration-tests "testOnly *v2.PostgresIntegrationSuite"
 * }}}
 */
@DockerTest
class PostgresIntegrationSuite extends DockerJDBCIntegrationV2Suite with V2JDBCTest {
  override val catalogName: String = "postgresql"
  override val db = new PostgresDatabaseOnDocker
  override def roundsIntegralCast: Boolean = true
  // Spark 4.4 spelled a BIGINT cast target `long`, which Postgres rejects.
  override def acceptsLegacyIntegralCast(target: String): Boolean = target != "BIGINT"

  object JdbcClientTypes {
    val INTEGER = "int4"
    val STRING = "text"
  }

  override def defaultMetadata(
      dataType: DataType = StringType,
      jdbcClientType: String = JdbcClientTypes.STRING): Metadata =
    new MetadataBuilder()
      .putLong("scale", 0)
      .putBoolean("isTimestampNTZ", false)
      .putBoolean("preferTimestampNanos", false)
      .putBoolean("isSigned", dataType.isInstanceOf[NumericType])
      .putString("jdbcClientType", jdbcClientType)
      .build()

  override def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.catalog.postgresql", classOf[JDBCTableCatalog].getName)
    .set("spark.sql.catalog.postgresql.url", db.getJdbcUrl(dockerIp, externalPort))
    .set("spark.sql.catalog.postgresql.pushDownTableSample", "true")
    .set("spark.sql.catalog.postgresql.pushDownLimit", "true")
    .set("spark.sql.catalog.postgresql.pushDownAggregate", "true")
    .set("spark.sql.catalog.postgresql.pushDownOffset", "true")

  override def tablePreparation(connection: Connection): Unit = {
    connection.prepareStatement(
      "CREATE TABLE employee (dept INTEGER, name VARCHAR(32), salary NUMERIC(20, 2)," +
        " bonus double precision)").executeUpdate()
    connection.prepareStatement(
      s"""CREATE TABLE pattern_testing_table (
         |pattern_testing_col VARCHAR(50)
         |)
                   """.stripMargin
    ).executeUpdate()

    connection.prepareStatement("CREATE TABLE array_test_table (int_array int[]," +
      "float_array FLOAT8[], timestamp_array TIMESTAMP[], string_array TEXT[]," +
      "datetime_array TIMESTAMPTZ[], array_of_int_arrays INT[][])").executeUpdate()

    val query =
      """
        INSERT INTO array_test_table
        (int_array, float_array, timestamp_array, string_array,
        datetime_array, array_of_int_arrays)
        VALUES
        (
            ARRAY[1, 2, 3],                       -- Array of integers
            ARRAY[1.1, 2.2, 3.3],                 -- Array of floats
            ARRAY['2023-01-01 12:00'::timestamp, '2023-06-01 08:30'::timestamp],
            ARRAY['hello', 'world'],              -- Array of strings
            ARRAY['2023-10-04 12:00:00+00'::timestamptz,
            '2023-12-01 14:15:00+00'::timestamptz],
            ARRAY[ARRAY[1, 2]]    -- Array of arrays of integers
        ),
        (
            ARRAY[10, 20, 30],                    -- Another set of data
            ARRAY[10.5, 20.5, 30.5],
            ARRAY['2022-01-01 09:15'::timestamp, '2022-03-15 07:45'::timestamp],
            ARRAY['postgres', 'arrays'],
            ARRAY['2022-11-22 09:00:00+00'::timestamptz,
            '2022-12-31 23:59:59+00'::timestamptz],
            ARRAY[ARRAY[10, 20]]
        );
      """
    connection.prepareStatement(query).executeUpdate()

    connection.prepareStatement("CREATE TABLE array_int (col int[])").executeUpdate()
    connection.prepareStatement("CREATE TABLE array_bigint(col bigint[])").executeUpdate()
    connection.prepareStatement("CREATE TABLE array_smallint (col smallint[])").executeUpdate()
    connection.prepareStatement("CREATE TABLE array_boolean (col boolean[])").executeUpdate()
    connection.prepareStatement("CREATE TABLE array_float (col real[])").executeUpdate()
    connection.prepareStatement("CREATE TABLE array_double (col float8[])").executeUpdate()
    connection.prepareStatement("CREATE TABLE array_timestamp (col timestamp[])").executeUpdate()
    connection.prepareStatement("CREATE TABLE array_timestamptz (col timestamptz[])")
      .executeUpdate()

    connection.prepareStatement("INSERT INTO array_int VALUES (array[10]), (array[array[10]])")
      .executeUpdate()
    connection.prepareStatement("INSERT INTO array_bigint VALUES (array[10]), " +
      "(array[array[10]])").executeUpdate()
    connection.prepareStatement("INSERT INTO array_smallint VALUES (array[10]), " +
      "(array[array[10]])").executeUpdate()
    connection.prepareStatement("INSERT INTO array_boolean VALUES (array[true]), " +
      "(array[array[true]])").executeUpdate()
    connection.prepareStatement("INSERT INTO array_float VALUES (array[10.5]), " +
      "(array[array[10.5]])").executeUpdate()
    connection.prepareStatement("INSERT INTO array_double VALUES (array[10.1]), " +
      "(array[array[10.1]])").executeUpdate()
    connection.prepareStatement("INSERT INTO array_timestamp VALUES " +
      "(array['2022-01-01 09:15'::timestamp]), " +
      "(array[array['2022-01-01 09:15'::timestamp]])").executeUpdate()
    connection.prepareStatement("INSERT INTO array_timestamptz VALUES " +
      "(array['2022-01-01 09:15'::timestamptz]), " +
      "(array[array['2022-01-01 09:15'::timestamptz]])").executeUpdate()
    connection.prepareStatement(
    "CREATE TABLE datetime (name VARCHAR(32), date1 DATE, time1 TIMESTAMP)")
    .executeUpdate()

    connection.prepareStatement("CREATE TABLE array_of_int (col int[])")
      .executeUpdate()
    connection.prepareStatement("INSERT INTO array_of_int " +
      "VALUES (array[1])").executeUpdate()
    connection.prepareStatement("CREATE TABLE ctas_array_of_int " +
      "AS SELECT * FROM array_of_int").executeUpdate()

    connection.prepareStatement("CREATE TABLE array_of_array_of_int (col int[][])")
      .executeUpdate()
    connection.prepareStatement("INSERT INTO array_of_array_of_int " +
      "VALUES (array[array[1],array[2]])").executeUpdate()
    connection.prepareStatement("CREATE TABLE ctas_array_of_array_of_int " +
      "AS SELECT * FROM array_of_array_of_int").executeUpdate()

    connection.prepareStatement("CREATE TABLE unsupported_array_of_array_of_int (col int[][])")
      .executeUpdate()
    connection.prepareStatement("INSERT INTO unsupported_array_of_array_of_int " +
      "VALUES (array[array[1],array[2]]), (array[3])").executeUpdate()

    connection.prepareStatement(
      "CREATE TABLE ts_filter (id INTEGER, tstz TIMESTAMPTZ, ts TIMESTAMP)").executeUpdate()
    timestampFilterRows.foreach { case (id, ts) =>
      connection.prepareStatement(
        s"INSERT INTO ts_filter VALUES ($id, '$ts+00', '$ts')").executeUpdate()
    }
  }

  test("Test multi-dimensional column types") {
    // This test is used to verify that the multi-dimensional
    // column types are supported by the JDBC V2 data source.
    // We do not verify any result output
    //
    val df = spark.read.format("jdbc")
      .option("url", jdbcUrl)
      .option("dbtable", "array_test_table")
      .load()
    df.collect()

    val array_tables = Array(
      ("array_int", "\"ARRAY<INT>\""),
      ("array_bigint", "\"ARRAY<BIGINT>\""),
      ("array_smallint", "\"ARRAY<SMALLINT>\""),
      ("array_boolean", "\"ARRAY<BOOLEAN>\""),
      ("array_float", "\"ARRAY<FLOAT>\""),
      ("array_double", "\"ARRAY<DOUBLE>\""),
      ("array_timestamp", "\"ARRAY<TIMESTAMP>\""),
      ("array_timestamptz", "\"ARRAY<TIMESTAMP>\"")
    )

    array_tables.foreach { case (dbtable, arrayType) =>
      checkError(
        exception = intercept[SparkSQLException] {
          val df = spark.read.format("jdbc")
            .option("url", jdbcUrl)
            .option("dbtable", dbtable)
            .load()
          df.collect()
        },
        condition = "COLUMN_ARRAY_ELEMENT_TYPE_MISMATCH",
        parameters = Map("pos" -> "0", "type" -> arrayType),
        sqlState = Some("0A000")
      )
    }
  }

  override def dataPreparation(connection: Connection): Unit = {
    super.dataPreparation(connection)
    connection.prepareStatement("INSERT INTO datetime VALUES " +
      "('amy', '2022-05-19', '2022-05-19 00:00:00')").executeUpdate()
    connection.prepareStatement("INSERT INTO datetime VALUES " +
      "('alex', '2022-05-18', '2022-05-18 00:00:00')").executeUpdate()
    // '2022-01-01' is Saturday and is in ISO year 2021.
    connection.prepareStatement("INSERT INTO datetime VALUES " +
      "('tom', '2022-01-01', '2022-01-01 00:00:00')").executeUpdate()
  }

  override def testUpdateColumnType(tbl: String): Unit = {
    sql(s"CREATE TABLE $tbl (ID INTEGER)")
    var t = spark.table(tbl)
    var expectedSchema = new StructType()
      .add("ID", IntegerType, true, defaultMetadata(IntegerType, JdbcClientTypes.INTEGER))
    assert(t.schema === expectedSchema)
    sql(s"ALTER TABLE $tbl ALTER COLUMN id TYPE STRING")
    t = spark.table(tbl)
    expectedSchema = new StructType()
      .add("ID", StringType, true, defaultMetadata())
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
      context = ExpectedContext(fragment = sql1, start = 0, stop = 60)
    )
  }

  override def testCreateTableWithProperty(tbl: String): Unit = {
    sql(s"CREATE TABLE $tbl (ID INT)" +
      s" TBLPROPERTIES('TABLESPACE'='pg_default')")
    val t = spark.table(tbl)
    val expectedSchema = new StructType()
      .add("ID", IntegerType, true, defaultMetadata(IntegerType, JdbcClientTypes.INTEGER))
    assert(t.schema === expectedSchema)
  }

  override def supportsTableSample: Boolean = true

  override def supportsTableSampleSystem: Boolean = true

  override def supportsIndex: Boolean = true

  override def indexOptions: String = "FILLFACTOR=70"

  override def timestampFilterColumns: Seq[String] = Seq("tstz", "ts")

  test("SPARK-42964: SQLState: 42P07 - duplicated table") {
    val t1 = s"$catalogName.t1"
    val t2 = s"$catalogName.t2"
    withTable(t1, t2) {
      sql(s"CREATE TABLE $t1(c int)")
      sql(s"CREATE TABLE $t2(c int)")
      checkError(
        exception = intercept[TableAlreadyExistsException](sql(s"ALTER TABLE $t1 RENAME TO t2")),
        condition = "TABLE_OR_VIEW_ALREADY_EXISTS",
        parameters = Map("relationName" -> "`t2`")
      )
    }
  }

  test("SPARK-49695: Postgres fix xor push-down") {
    val df = spark.sql(s"select dept, name from $catalogName.employee where dept ^ 6 = 0")
    val rows = df.collect()
    checkFilterPushed(df)
    assert(rows.length == 1)
    assert(rows(0).getInt(0) === 6)
    assert(rows(0).getString(1) === "jen")
  }

  override def testDatetime(tbl: String): Unit = {
    val df1 = sql(s"SELECT name FROM $tbl WHERE " +
      "dayofyear(date1) > 100 AND dayofmonth(date1) > 10 ")
    checkFilterPushed(df1)
    val rows1 = df1.collect()
    assert(rows1.length === 2)
    assert(rows1(0).getString(0) === "amy")
    assert(rows1(1).getString(0) === "alex")

    val df2 = sql(s"SELECT name FROM $tbl WHERE year(date1) = 2022 AND quarter(date1) = 2")
    checkFilterPushed(df2)
    val rows2 = df2.collect()
    assert(rows2.length === 2)
    assert(rows2(0).getString(0) === "amy")
    assert(rows2(1).getString(0) === "alex")

    val df3 = sql(s"SELECT name FROM $tbl WHERE second(time1) = 0 AND month(date1) = 5")
    checkFilterPushed(df3)
    val rows3 = df3.collect()
    assert(rows3.length === 2)
    assert(rows3(0).getString(0) === "amy")
    assert(rows3(1).getString(0) === "alex")

    val df4 = sql(s"SELECT name FROM $tbl WHERE hour(time1) = 0 AND minute(time1) = 0")
    checkFilterPushed(df4)
    val rows4 = df4.collect()
    assert(rows4.length === 3)
    assert(rows4(0).getString(0) === "amy")
    assert(rows4(1).getString(0) === "alex")
    assert(rows4(2).getString(0) === "tom")

    val df5 = sql(s"SELECT name FROM $tbl WHERE " +
      "extract(WEEK from date1) > 10 AND extract(YEAR from date1) = 2022")
    checkFilterPushed(df5)
    val rows5 = df5.collect()
    assert(rows5.length === 3)
    assert(rows5(0).getString(0) === "amy")
    assert(rows5(1).getString(0) === "alex")
    assert(rows5(2).getString(0) === "tom")

    val df6 = sql(s"SELECT name FROM $tbl WHERE date_add(date1, 1) = date'2022-05-20' " +
      "AND datediff(date1, '2022-05-10') > 0")
    checkFilterPushed(df6, false)
    val rows6 = df6.collect()
    assert(rows6.length === 1)
    assert(rows6(0).getString(0) === "amy")

    val df7 = sql(s"SELECT name FROM $tbl WHERE weekday(date1) = 2")
    checkFilterPushed(df7)
    val rows7 = df7.collect()
    assert(rows7.length === 1)
    assert(rows7(0).getString(0) === "alex")

    withClue("dayofweek") {
      val dow = sql(s"SELECT dayofweek(date1) FROM $tbl WHERE name = 'alex'")
        .collect().head.getInt(0)
      val df = sql(s"SELECT name FROM $tbl WHERE dayofweek(date1) = $dow")
      checkFilterPushed(df)
      val rows = df.collect()
      assert(rows.length === 1)
      assert(rows(0).getString(0) === "alex")
    }

    withClue("yearofweek") {
      val yow = sql(s"SELECT extract(YEAROFWEEK from date1) FROM $tbl WHERE name = 'tom'")
        .collect().head.getInt(0)
      val df = sql(s"SELECT name FROM $tbl WHERE extract(YEAROFWEEK from date1) = $yow")
      checkFilterPushed(df)
      val rows = df.collect()
      assert(rows.length === 1)
      assert(rows(0).getString(0) === "tom")
    }

    val df9 = sql(s"SELECT name FROM $tbl WHERE " +
      "dayofyear(date1) > 100 order by dayofyear(date1) limit 1")
    checkFilterPushed(df9)
    val rows9 = df9.collect()
    assert(rows9.length === 1)
    assert(rows9(0).getString(0) === "alex")

    // Postgres does not support
    val df10 = sql(s"SELECT name FROM $tbl WHERE trunc(date1, 'week') = date'2022-05-16'")
    checkFilterPushed(df10, false)
    val rows10 = df10.collect()
    assert(rows10.length === 2)
    assert(rows10(0).getString(0) === "amy")
    assert(rows10(1).getString(0) === "alex")
  }

  test("Test reading 2d array from table created via CTAS command - positive test") {
    val dfNoCTASTable = sql(s"SELECT * FROM $catalogName.array_of_int")
    val dfWithCTASTable = sql(s"SELECT * FROM $catalogName.ctas_array_of_int")

    checkAnswer(dfWithCTASTable, dfNoCTASTable.collect())
  }

  test("Test reading 2d array from table created via CTAS command - negative test") {
    val dfNoCTASTable = sql(s"SELECT * FROM $catalogName.array_of_int")

    checkError(
      exception = intercept[org.apache.spark.SparkSQLException] {
        // This should fail as only 1D CTAS tables are supported
        sql(s"SELECT * FROM $catalogName.ctas_array_of_array_of_int").collect()
      },
      condition = "COLUMN_ARRAY_ELEMENT_TYPE_MISMATCH",
      parameters = Map("pos" -> "0", "type" -> "\"ARRAY<INT>\"")
    )
  }

  test("Test reading multiple dimension array from table created via CTAS command") {
    checkError(
      exception = intercept[org.apache.spark.SparkSQLException] {
        sql(s"SELECT * FROM $catalogName.unsupported_array_of_array_of_int").collect()
      },
      condition = "COLUMN_ARRAY_ELEMENT_TYPE_MISMATCH",
      parameters = Map("pos" -> "0", "type" -> "\"ARRAY<ARRAY<INT>>\"")
    )
  }

  test("SPARK-51321: Postgres pushdown for RPAD expression on string column") {
    val df = sql(
      s"""|SELECT name FROM $catalogName.employee
          |WHERE rpad(name, 10, 'x') = 'amyxxxxxxx'
          |""".stripMargin
    )
    checkFilterPushed(df)
    val rows = df.collect()
    assert(rows.length === 1)
    assert(rows(0).getString(0) === "amy")
  }

  test("SPARK-51321: Postgres pushdown for LPAD expression on string column") {
    val df = sql(
      s"""|SELECT name FROM $catalogName.employee
          |WHERE lpad(name, 10, 'x') = 'xxxxxxxamy'
          |""".stripMargin
    )
    checkFilterPushed(df)
    val rows = df.collect()
    assert(rows.length === 1)
    assert(rows(0).getString(0) === "amy")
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
    }
  }

  test("SPARK-60479: Postgres internal char maps to STRING") {
    val tableName = "char_internal"
    val table = s"$catalogName.$tableName"
    withTable(table) {
      Using.resource(getConnection()) { conn =>
        conn.prepareStatement(
          s"""CREATE TABLE $tableName (id INT, c "char")""").executeUpdate()
        conn.prepareStatement(
          s"INSERT INTO $tableName VALUES (1, ''), (2, 'a'), (3, ' ')").executeUpdate()
      }
      assert(spark.table(table).schema("c").dataType === StringType)
      val eqSpace = sql(s"SELECT id FROM $table WHERE c = ' '")
      assert(eqSpace.collect().map(_.getInt(0)).toSet === Set(3))
      val eqEmpty = sql(s"SELECT id FROM $table WHERE c = ''")
      assert(eqEmpty.collect().map(_.getInt(0)).toSet === Set(1))
      val neqSpace = sql(s"SELECT id FROM $table WHERE c <> ' '")
      assert(neqSpace.collect().map(_.getInt(0)).toSet === Set(1, 2))
    }
  }

  test("SPARK-63317: LIKE on columns of non-character types") {
    val tableName = "like_non_character"
    val table = s"$catalogName.$tableName"
    withTable(table) {
      Using.resource(getConnection()) { conn =>
        conn.prepareStatement("DROP TYPE IF EXISTS like_mood").executeUpdate()
        conn.prepareStatement("CREATE TYPE like_mood AS ENUM ('happy', 'sad')").executeUpdate()
        conn.prepareStatement(s"CREATE TABLE $tableName (id INT, u UUID, j JSONB, js JSON, " +
          "m like_mood, c CHAR(5), t TEXT)").executeUpdate()
        conn.prepareStatement(s"INSERT INTO $tableName VALUES " +
          "(1, '6f1c2a5e-0000-4000-8000-000000000001', '{\"a\": 1}', '{\"a\": 1}', " +
          "'happy', 'ab', 'ab'), " +
          "(2, '0a1b2c3d-0000-4000-8000-000000000002', '{\"b\": 2}', '{\"b\": 2}', " +
          "'sad', 'cd', 'cd')").executeUpdate()
      }
      try {
        // PostgreSQL has no LIKE operator for these types, so Spark evaluates the predicate.
        Seq(
          "u LIKE '6f1c%'" -> Set(1),
          "u LIKE '%0002'" -> Set(2),
          "j LIKE '%\"a\"%'" -> Set(1),
          "js LIKE '%\"b\"%'" -> Set(2),
          "m LIKE 'ha%'" -> Set(1),
          "startswith(m, 's')" -> Set(2)
        ).foreach { case (predicate, expected) =>
          val df = sql(s"SELECT id FROM $table WHERE $predicate")
          checkFilterPushed(df, pushed = false)
          assert(df.collect().map(_.getInt(0)).toSet === expected, predicate)
        }
        // Character columns and other predicates are still pushed down.
        Seq(
          "t LIKE 'a%'" -> Set(1),
          // Spark reads CHAR(5) padded, so the value does not end with 'b'.
          "c LIKE '%b'" -> Set.empty[Int],
          "c LIKE 'a%'" -> Set(1),
          "u IS NOT NULL" -> Set(1, 2),
          "m = 'sad'" -> Set(2)
        ).foreach { case (predicate, expected) =>
          val df = sql(s"SELECT id FROM $table WHERE $predicate")
          checkFilterPushed(df)
          assert(df.collect().map(_.getInt(0)).toSet === expected, predicate)
        }
      } finally {
        sql(s"DROP TABLE IF EXISTS $table")
        Using.resource(getConnection()) { conn =>
          conn.prepareStatement("DROP TYPE IF EXISTS like_mood").executeUpdate()
        }
      }
    }
  }
}
