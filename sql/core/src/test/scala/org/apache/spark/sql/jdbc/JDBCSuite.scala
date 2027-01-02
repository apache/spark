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

package org.apache.spark.sql.jdbc

import java.math.BigDecimal
import java.sql.{Connection, Date, DriverManager, ResultSet, SQLException, Statement, Timestamp}
import java.time.{Instant, LocalDate, LocalDateTime}
import java.time.format.DateTimeFormatter
import java.util.{Calendar, GregorianCalendar, Locale, Properties, TimeZone}
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}

import scala.jdk.CollectionConverters._
import scala.util.Random

import org.apache.logging.log4j.Level
import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers._
import org.mockito.Mockito._

import org.apache.spark.{
  SparkArithmeticException, SparkException,
  SparkIllegalArgumentException, SparkSQLException, TaskContext
}
import org.apache.spark.executor.InputMetrics
import org.apache.spark.sql.{AnalysisException, DataFrame, Observation, Row}
import org.apache.spark.sql.catalyst.{analysis, TableIdentifier}
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.logical.ShowCreateTable
import org.apache.spark.sql.catalyst.util.{CaseInsensitiveMap, CharVarcharUtils, DateTimeTestUtils, DateTimeUtils}
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.connector.expressions.{Cast => V2Cast, Expression => V2Expression, FieldReference, GeneralScalarExpression, LiteralValue, NullOrdering, SortDirection, SortValue}
import org.apache.spark.sql.connector.expressions.aggregate.{Aggregation, Sum}
import org.apache.spark.sql.connector.expressions.filter.{AlwaysFalse, AlwaysTrue, Predicate}
import org.apache.spark.sql.execution.{DataSourceScanExec, ExtendedMode, FilterExec, ProjectExec}
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.execution.command.{ExplainCommand, ShowCreateTableCommand}
import org.apache.spark.sql.execution.datasources.{LogicalRelation, LogicalRelationWithTable}
import org.apache.spark.sql.execution.datasources.jdbc.{JDBCOptions, JDBCPartition, JDBCRDD, JDBCRelation, JdbcUtils}
import org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCScanBuilder
import org.apache.spark.sql.execution.metric.InputOutputMetricsHelper
import org.apache.spark.sql.functions.{lit, percentile_approx}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources._
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.Utils

class JDBCSuite extends SharedSparkSession {
  import testImplicits._

  val url = "jdbc:h2:mem:testdb0"
  val urlWithUserAndPass = "jdbc:h2:mem:testdb0;user=testUser;password=testPass"
  var conn: java.sql.Connection = null

  val testBytes = Array[Byte](99.toByte, 134.toByte, 135.toByte, 200.toByte, 205.toByte) ++
    Array.fill(15)(0.toByte)

  val testH2Dialect = new JdbcDialect {
    override def canHandle(url: String): Boolean = url.startsWith("jdbc:h2")
    override def getCatalystType(
        sqlType: Int, typeName: String, size: Int, md: MetadataBuilder): Option[DataType] =
      Some(StringType)
  }

  val testH2DialectTinyInt = new JdbcDialect {
    override def canHandle(url: String): Boolean = url.startsWith("jdbc:h2")
    override def getCatalystType(
        sqlType: Int,
        typeName: String,
        size: Int,
        md: MetadataBuilder): Option[DataType] = {
      sqlType match {
        case java.sql.Types.TINYINT => Some(ByteType)
        case _ => None
      }
    }
  }

  object JdbcClientTypes {
    val INTEGER = "INTEGER"
    val STRING = "CHARACTER VARYING"
  }

  def defaultMetadata(
      dataType: DataType,
      jdbcClientType: String): Metadata = new MetadataBuilder()
    .putLong("scale", 0)
    .putBoolean("isTimestampNTZ", false)
    .putBoolean("preferTimestampNanos", false)
    .putBoolean("isSigned", dataType.isInstanceOf[NumericType])
    .putString("jdbcClientType", jdbcClientType)
    .build()

  override def beforeAll(): Unit = {
    super.beforeAll()
    Utils.classForName("org.h2.Driver")
    // Extra properties that will be specified for our database. We need these to test
    // usage of parameters from OPTIONS clause in queries.
    val properties = new Properties()
    properties.setProperty("user", "testUser")
    properties.setProperty("password", "testPass")

    conn = DriverManager.getConnection(url, properties)
    val batchStmt = conn.createStatement()

    batchStmt.addBatch("create schema test")

    batchStmt.addBatch("create table test.people (name TEXT(32) NOT NULL, " +
      "theid INTEGER NOT NULL)")
    batchStmt.addBatch("insert into test.people values ('fred', 1)")
    batchStmt.addBatch("insert into test.people values ('mary', 2)")
    batchStmt.addBatch("insert into test.people values ('joe ''foo'' \"bar\"', 3)")

    batchStmt.addBatch("create table test.inttypes (a INT, b BOOLEAN, c TINYINT, " +
      "d SMALLINT, e BIGINT)")
    batchStmt.addBatch("insert into test.inttypes values (1, false, 3, 4, 1234567890123)")
    batchStmt.addBatch("insert into test.inttypes values (null, null, null, null, null)")

    batchStmt.addBatch("create table test.timetypes (a TIME, b DATE, c TIMESTAMP(7))")
    batchStmt.addBatch("insert into test.timetypes values " +
      "('12:34:56', '1996-01-01', '2002-02-20 11:22:33.543543543')")
    batchStmt.addBatch("insert into test.timetypes values " +
      "('12:34:56', null, '2002-02-20 11:22:33.543543543')")

    batchStmt.addBatch("CREATE TABLE test.timezone (tz TIMESTAMP WITH TIME ZONE) " +
      "AS SELECT '1999-01-08 04:05:06.543543543-08:00'")

    batchStmt.addBatch("CREATE TABLE test.array_table (ar Integer ARRAY) " +
      "AS SELECT ARRAY[1, 2, 3]")

    batchStmt.addBatch("create table test.flttypes (a DOUBLE, b REAL, c DECIMAL(38, 18))")
    batchStmt.addBatch("insert into test.flttypes values " +
      "(1.0000000000000002220446049250313080847263336181640625, " +
      "1.00000011920928955078125, 123456789012345.543215432154321)")

    batchStmt.addBatch("create table test.nulltypes (a INT, b BOOLEAN, c TINYINT, " +
      "d BINARY(20), e VARCHAR(20), f VARCHAR_IGNORECASE(20), g CHAR(20), h BLOB, i CLOB, " +
      "j TIME, k DATE, l TIMESTAMP, m DOUBLE, n REAL, o DECIMAL(38, 18))")
    batchStmt.addBatch("insert into test.nulltypes values " +
      "(null, null, null, null, null, null, null, null, null, null, null, null, null, null, null)")

    batchStmt.addBatch("create table test.emp(name TEXT(32) NOT NULL, theid INTEGER, " +
      "\"Dept\" INTEGER)")
    batchStmt.addBatch("insert into test.emp values ('fred', 1, 10)")
    batchStmt.addBatch("insert into test.emp values ('mary', 2, null)")
    batchStmt.addBatch("insert into test.emp values ('joe ''foo'' \"bar\"', 3, 30)")
    batchStmt.addBatch("insert into test.emp values ('kathy', null, null)")

    batchStmt.addBatch("create table test.seq(id INTEGER)")
    (0 to 6).foreach { value =>
      batchStmt.addBatch(s"insert into test.seq values ($value)")
    }
    batchStmt.addBatch("insert into test.seq values (null)")

    batchStmt.addBatch("create table test.\"mixedCaseCols\" (\"Name\" TEXT(32), " +
      "\"Id\" INTEGER NOT NULL)")
    batchStmt.addBatch("""insert into test."mixedCaseCols" values ('fred', 1)""")
    batchStmt.addBatch("""insert into test."mixedCaseCols" values ('mary', 2)""")
    batchStmt.addBatch("""insert into test."mixedCaseCols" values (null, 3)""")

    batchStmt.addBatch("CREATE TABLE test.partition (THEID INTEGER, `THE ID` INTEGER) " +
      "AS SELECT 1, 1")

    batchStmt.addBatch("CREATE TABLE test.datetime (d DATE, t TIMESTAMP)")
    batchStmt.addBatch("INSERT INTO test.datetime VALUES " +
      "('2018-07-06', '2018-07-06 05:50:00.0')")
    batchStmt.addBatch("INSERT INTO test.datetime VALUES " +
      "('2018-07-06', '2018-07-06 08:10:08.0')")
    batchStmt.addBatch("INSERT INTO test.datetime VALUES " +
      "('2018-07-08', '2018-07-08 13:32:01.0')")
    batchStmt.addBatch("INSERT INTO test.datetime VALUES " +
      "('2018-07-12', '2018-07-12 09:51:15.0')")

    batchStmt.addBatch("CREATE TABLE test.composite_name (`last name` TEXT(32) NOT NULL, " +
      "id INTEGER NOT NULL)")
    batchStmt.addBatch("INSERT INTO test.composite_name VALUES ('smith', 1)")
    batchStmt.addBatch("INSERT INTO test.composite_name VALUES ('jones', 2)")

    batchStmt.executeBatch()

    conn
      .prepareStatement("create table test.strtypes" +
        "(a BINARY(20), b VARCHAR(20), c VARCHAR_IGNORECASE(20), d CHAR(20), e BLOB, f CLOB)")
      .executeUpdate()
    val strtypesStmt = conn.prepareStatement("insert into test.strtypes values (?, ?, ?, ?, ?, ?)")
    strtypesStmt.setBytes(1, testBytes)
    strtypesStmt.setString(2, "Sensitive")
    strtypesStmt.setString(3, "Insensitive")
    strtypesStmt.setString(4, "Twenty-byte CHAR")
    strtypesStmt.setBytes(5, testBytes)
    strtypesStmt.setString(6, "I am a clob!")
    strtypesStmt.executeUpdate()

    // Spark SQL views creation
    sql(
      s"""
        |CREATE OR REPLACE TEMPORARY VIEW foobar
        |USING org.apache.spark.sql.jdbc
        |OPTIONS (url '$url', dbtable 'TEST.PEOPLE', user 'testUser', password 'testPass')
       """.stripMargin.replaceAll("\n", " "))

    sql(
      s"""
        |CREATE OR REPLACE TEMPORARY VIEW fetchtwo
        |USING org.apache.spark.sql.jdbc
        |OPTIONS (url '$url', dbtable 'TEST.PEOPLE', user 'testUser', password 'testPass',
        |         ${JDBCOptions.JDBC_BATCH_FETCH_SIZE} '2')
       """.stripMargin.replaceAll("\n", " "))

    sql(
      s"""
        |CREATE OR REPLACE TEMPORARY VIEW parts
        |USING org.apache.spark.sql.jdbc
        |OPTIONS (url '$url', dbtable 'TEST.PEOPLE', user 'testUser', password 'testPass',
        |         partitionColumn 'THEID', lowerBound '1', upperBound '4', numPartitions '3')
       """.stripMargin.replaceAll("\n", " "))

    sql(
      s"""
        |CREATE OR REPLACE TEMPORARY VIEW partsoverflow
        |USING org.apache.spark.sql.jdbc
        |OPTIONS (url '$url', dbtable 'TEST.PEOPLE', user 'testUser', password 'testPass',
        |         partitionColumn 'THEID', lowerBound '-9223372036854775808',
        |         upperBound '9223372036854775807', numPartitions '3')
       """.stripMargin.replaceAll("\n", " "))

    sql(
      s"""
        |CREATE OR REPLACE TEMPORARY VIEW inttypes
        |USING org.apache.spark.sql.jdbc
        |OPTIONS (url '$url', dbtable 'TEST.INTTYPES', user 'testUser', password 'testPass')
       """.stripMargin.replaceAll("\n", " "))

    sql(
      s"""
        |CREATE OR REPLACE TEMPORARY VIEW strtypes
        |USING org.apache.spark.sql.jdbc
        |OPTIONS (url '$url', dbtable 'TEST.STRTYPES', user 'testUser', password 'testPass')
       """.stripMargin.replaceAll("\n", " "))

    sql(
      s"""
        |CREATE OR REPLACE TEMPORARY VIEW timetypes
        |USING org.apache.spark.sql.jdbc
        |OPTIONS (url '$url', dbtable 'TEST.TIMETYPES', user 'testUser', password 'testPass')
       """.stripMargin.replaceAll("\n", " "))

    sql(
      s"""
        |CREATE OR REPLACE TEMPORARY VIEW flttypes
        |USING org.apache.spark.sql.jdbc
        |OPTIONS (url '$url', dbtable 'TEST.FLTTYPES', user 'testUser', password 'testPass')
       """.stripMargin.replaceAll("\n", " "))

    sql(
      s"""
         |CREATE OR REPLACE TEMPORARY VIEW nulltypes
         |USING org.apache.spark.sql.jdbc
         |OPTIONS (url '$url', dbtable 'TEST.NULLTYPES', user 'testUser', password 'testPass')
       """.stripMargin.replaceAll("\n", " "))

    sql(
      s"""
        |CREATE OR REPLACE TEMPORARY VIEW nullparts
        |USING org.apache.spark.sql.jdbc
        |OPTIONS (url '$url', dbtable 'TEST.EMP', user 'testUser', password 'testPass',
        |partitionColumn '"Dept"', lowerBound '1', upperBound '4', numPartitions '3')
       """.stripMargin.replaceAll("\n", " "))

    sql(
      s"""
        |CREATE OR REPLACE TEMPORARY VIEW mixedCaseCols
        |USING org.apache.spark.sql.jdbc
        |OPTIONS (url '$url', dbtable 'TEST."mixedCaseCols"', user 'testUser', password 'testPass')
       """.stripMargin.replaceAll("\n", " "))

    sql(
      s"""
        |CREATE OR REPLACE TEMPORARY VIEW composite_name
        |USING org.apache.spark.sql.jdbc
        |OPTIONS (url '$url', dbtable 'TEST.COMPOSITE_NAME', user 'testUser', password 'testPass')
       """.stripMargin.replaceAll("\n", " "))

    // Untested: IDENTITY, OTHER, UUID, ARRAY, and GEOMETRY types.
  }

  override def afterAll(): Unit = {
    conn.close()
    super.afterAll()
  }

  // Check whether the tables are fetched in the expected degree of parallelism
  def checkNumPartitions(df: DataFrame, expectedNumPartitions: Int): Unit = {
    val jdbcRelations = df.queryExecution.analyzed.collect {
      case LogicalRelationWithTable(r: JDBCRelation, _) => r
    }
    assert(jdbcRelations.length == 1)
    assert(jdbcRelations.head.parts.length == expectedNumPartitions,
      s"Expecting a JDBCRelation with $expectedNumPartitions partitions, but got:`$jdbcRelations`")
  }

  private def checkPushdown(df: DataFrame): DataFrame = {
    val parentPlan = df.queryExecution.executedPlan
    // Check if SparkPlan Filter is removed in a physical plan and
    // the plan only has PhysicalRDD to scan JDBCRelation.
    assert(parentPlan.isInstanceOf[org.apache.spark.sql.execution.WholeStageCodegenExec])
    val node = parentPlan.asInstanceOf[org.apache.spark.sql.execution.WholeStageCodegenExec]
    val child = node.child match {
      case ProjectExec(_, c) => c
      case o => o
    }
    assert(child.isInstanceOf[org.apache.spark.sql.execution.DataSourceScanExec])
    assert(child.asInstanceOf[DataSourceScanExec].nodeName.contains("JDBCRelation"))
    df
  }

  private def checkNotPushdown(df: DataFrame): DataFrame = {
    val parentPlan = df.queryExecution.executedPlan
    // Check if SparkPlan Filter is not removed in a physical plan because JDBCRDD
    // cannot compile given predicates.
    assert(parentPlan.isInstanceOf[org.apache.spark.sql.execution.WholeStageCodegenExec])
    val node = parentPlan.asInstanceOf[org.apache.spark.sql.execution.WholeStageCodegenExec]
    assert(node.child.isInstanceOf[org.apache.spark.sql.execution.FilterExec])
    df
  }

  test("SELECT *") {
    assert(sql("SELECT * FROM foobar").collect().length === 3)
  }

  test("SELECT * WHERE (simple predicates)") {
    assert(checkPushdown(sql("SELECT * FROM foobar WHERE THEID < 1")).collect().length == 0)
    assert(checkPushdown(sql("SELECT * FROM foobar WHERE THEID != 2")).collect().length == 2)
    assert(checkPushdown(sql("SELECT * FROM foobar WHERE THEID = 1")).collect().length == 1)
    assert(checkPushdown(sql("SELECT * FROM foobar WHERE NAME = 'fred'")).collect().length == 1)
    assert(checkPushdown(sql("SELECT * FROM foobar WHERE NAME <=> 'fred'")).collect().length == 1)
    assert(checkPushdown(sql("SELECT * FROM foobar WHERE NAME > 'fred'")).collect().length == 2)
    assert(checkPushdown(sql("SELECT * FROM foobar WHERE NAME != 'fred'")).collect().length == 2)

    assert(checkPushdown(sql("SELECT * FROM foobar WHERE NAME IN ('mary', 'fred')"))
      .collect().length == 2)
    assert(checkPushdown(sql("SELECT * FROM foobar WHERE NAME NOT IN ('fred')"))
      .collect().length == 2)
    assert(checkPushdown(sql("SELECT * FROM foobar WHERE THEID = 1 OR NAME = 'mary'"))
      .collect().length == 2)
    assert(checkPushdown(sql("SELECT * FROM foobar WHERE THEID = 1 OR NAME = 'mary' "
      + "AND THEID = 2")).collect().length == 2)
    assert(checkPushdown(sql("SELECT * FROM foobar WHERE NAME LIKE 'fr%'")).collect().length == 1)
    assert(checkPushdown(sql("SELECT * FROM foobar WHERE NAME LIKE '%ed'")).collect().length == 1)
    assert(checkPushdown(sql("SELECT * FROM foobar WHERE NAME LIKE '%re%'")).collect().length == 1)
    assert(checkPushdown(sql("SELECT * FROM nulltypes WHERE A IS NULL")).collect().length == 1)
    assert(checkPushdown(sql("SELECT * FROM nulltypes WHERE A IS NOT NULL")).collect().length == 0)

    // This is a test to reflect discussion in SPARK-12218.
    // The older versions of spark have this kind of bugs in parquet data source.
    val df1 = sql("SELECT * FROM foobar WHERE NOT (THEID != 2) OR NOT (NAME != 'mary')")
    assert(df1.collect().toSet === Set(Row("mary", 2)))

    // SPARK-22548: Incorrect nested AND expression pushed down to JDBC data source
    val df2 = sql("SELECT * FROM foobar " +
      "WHERE (THEID > 0 AND TRIM(NAME) = 'mary') OR (NAME = 'fred')")
    assert(df2.collect().toSet === Set(Row("fred", 1), Row("mary", 2)))

    val df3 = sql("SELECT * FROM foobar WHERE (THEID + 1) < 2")
    assert(checkNotPushdown(df3).collect().length == 0)
    val df4 = sql("SELECT * FROM foobar WHERE (THEID + 2) != 4")
    assert(checkNotPushdown(df4).collect().length == 2)
  }

  test("SELECT COUNT(1) WHERE (predicates)") {
    // Check if an answer is correct when Filter is removed from operations such as count() which
    // does not require any columns. In some data sources, e.g., Parquet, `requiredColumns` in
    // org.apache.spark.sql.sources.interfaces is not given in logical plans, but some filters
    // are applied for columns with Filter producing wrong results. On the other hand, JDBCRDD
    // correctly handles this case by assigning `requiredColumns` properly. See PR 10427 for more
    // discussions.
    assert(sql("SELECT COUNT(1) FROM foobar WHERE NAME = 'mary'").collect().toSet === Set(Row(1)))
  }

  test("SELECT * WHERE (quoted strings)") {
    val df = sql("select * from foobar").where($"NAME" === "joe 'foo' \"bar\"")
    assert(df.collect().length === 1)
  }

  test("SELECT first field") {
    val names = sql("SELECT NAME FROM foobar").collect().map(x => x.getString(0)).sortWith(_ < _)
    assert(names.length === 3)
    assert(names(0).equals("fred"))
    assert(names(1).equals("joe 'foo' \"bar\""))
    assert(names(2).equals("mary"))
  }

  test("SELECT first field when fetchsize is two") {
    val names = sql("SELECT NAME FROM fetchtwo").collect().map(x => x.getString(0)).sortWith(_ < _)
    assert(names.length === 3)
    assert(names(0).equals("fred"))
    assert(names(1).equals("joe 'foo' \"bar\""))
    assert(names(2).equals("mary"))
  }

  test("SELECT second field") {
    val ids = sql("SELECT THEID FROM foobar").collect().map(x => x.getInt(0)).sortWith(_ < _)
    assert(ids.length === 3)
    assert(ids(0) === 1)
    assert(ids(1) === 2)
    assert(ids(2) === 3)
  }

  test("SELECT second field when fetchsize is two") {
    val ids = sql("SELECT THEID FROM fetchtwo").collect().map(x => x.getInt(0)).sortWith(_ < _)
    assert(ids.length === 3)
    assert(ids(0) === 1)
    assert(ids(1) === 2)
    assert(ids(2) === 3)
  }

  test("SELECT * partitioned") {
    val df = sql("SELECT * FROM parts")
    checkNumPartitions(df, expectedNumPartitions = 3)
    assert(df.collect().length == 3)
  }

  test("SELECT WHERE (simple predicates) partitioned") {
    val df1 = sql("SELECT * FROM parts WHERE THEID < 1")
    checkNumPartitions(df1, expectedNumPartitions = 3)
    assert(df1.collect().length === 0)

    val df2 = sql("SELECT * FROM parts WHERE THEID != 2")
    checkNumPartitions(df2, expectedNumPartitions = 3)
    assert(df2.collect().length === 2)

    val df3 = sql("SELECT THEID FROM parts WHERE THEID = 1")
    checkNumPartitions(df3, expectedNumPartitions = 3)
    assert(df3.collect().length === 1)
  }

  test("SELECT second field partitioned") {
    val ids = sql("SELECT THEID FROM parts").collect().map(x => x.getInt(0)).sortWith(_ < _)
    assert(ids.length === 3)
    assert(ids(0) === 1)
    assert(ids(1) === 2)
    assert(ids(2) === 3)
  }

  test("SPARK-34843: columnPartition should generate the correct stride size" +
    " and also realign the first partition for better distribution") {
    val schema = StructType(Seq(
      StructField("PartitionColumn", DateType)
    ))

    val numPartitions = 1000
    val partitionConfig = Map(
      "lowerBound" -> "1930-01-01",
      "upperBound" -> "2020-12-31",
      "numPartitions" -> numPartitions.toString,
      "partitionColumn" -> "PartitionColumn"
    )

    val partitions = JDBCRelation.columnPartition(
      schema,
      analysis.caseInsensitiveResolution,
      TimeZone.getDefault.toZoneId.toString,
      new JDBCOptions(url, "table", partitionConfig)
    )

    val firstPredicate = partitions.head.asInstanceOf[JDBCPartition].whereClause
    val lastPredicate = partitions(numPartitions - 1).asInstanceOf[JDBCPartition].whereClause

    // 152 days (exclusive) to lower bound
    assert(firstPredicate == """"PartitionColumn" < '1930-06-02' or "PartitionColumn" is null""")
    // 152 days (inclusive) to upper bound
    assert(lastPredicate == """"PartitionColumn" >= '2020-08-02'""")
  }

  test("columnPartition supports TimestampNTZType partition column") {
    val schema = StructType(Seq(
      StructField("PartitionColumn", TimestampNTZType)
    ))

    // (lowerBound, upperBound, numPartitions, expected where clauses in partition order).
    val cases = Seq(
      ("2018-07-06 10:00:00", "2018-07-06 16:00:00", "3", Seq(
        """"PartitionColumn" < '2018-07-06 12:00:00' or "PartitionColumn" is null""",
        """"PartitionColumn" >= '2018-07-06 12:00:00' AND """ +
          """"PartitionColumn" < '2018-07-06 14:00:00'""",
        """"PartitionColumn" >= '2018-07-06 14:00:00'""")),
      // Fractional-second bounds parse, and the zoneless midpoint keeps sub-second precision.
      ("2018-07-06 10:00:00.100", "2018-07-06 10:00:00.300", "2", Seq(
        """"PartitionColumn" < '2018-07-06 10:00:00.2' or "PartitionColumn" is null""",
        """"PartitionColumn" >= '2018-07-06 10:00:00.2'"""))
    )

    // NTZ bounds are zoneless, so the generated predicates must be identical regardless of the
    // session time zone (unlike TimestampType, which shifts by the zone).
    Seq("UTC", "America/Los_Angeles", "Asia/Kolkata").foreach { tz =>
      cases.foreach { case (lowerBound, upperBound, numPartitions, expected) =>
        val partitions = JDBCRelation.columnPartition(
          schema,
          analysis.caseInsensitiveResolution,
          tz,
          new JDBCOptions(url, "table", Map(
            "lowerBound" -> lowerBound,
            "upperBound" -> upperBound,
            "numPartitions" -> numPartitions,
            "partitionColumn" -> "PartitionColumn")))

        val clauses = partitions.map(_.asInstanceOf[JDBCPartition].whereClause)
        assert(clauses === expected.toArray,
          s"NTZ partition clauses should be time-zone independent, but differed for tz=$tz " +
            s"(bounds $lowerBound..$upperBound)")
      }
    }
  }

  test("columnPartition rejects zoned bounds for a TimestampNTZType partition column") {
    val schema = StructType(Seq(
      StructField("PartitionColumn", TimestampNTZType)
    ))
    // allowTimeZone = false: a bound carrying a zone offset is rejected rather than silently
    // shifted, so NTZ bounds stay zoneless.
    val e = intercept[SparkIllegalArgumentException] {
      JDBCRelation.columnPartition(
        schema,
        analysis.caseInsensitiveResolution,
        "America/Los_Angeles",
        new JDBCOptions(url, "table", Map(
          "lowerBound" -> "2018-07-06 10:00:00+05:00",
          "upperBound" -> "2018-07-06 16:00:00+05:00",
          "numPartitions" -> "2",
          "partitionColumn" -> "PartitionColumn")))
    }
    checkError(
      exception = e,
      condition = "INVALID_JDBC_PARTITION_BOUND",
      sqlState = Some("42616"),
      parameters = Map(
        "option" -> "\"lowerBound\"",
        "value" -> "\"2018-07-06 10:00:00+05:00\"",
        "dataType" -> "\"TIMESTAMP_NTZ\""))
  }

  test("overflow of partition bound difference does not give negative stride") {
    val df = sql("SELECT * FROM partsoverflow")
    checkNumPartitions(df, expectedNumPartitions = 3)
    assert(df.collect().length == 3)
  }

  test("Register JDBC query with renamed fields") {
    // Regression test for bug SPARK-7345
    sql(
      s"""
        |CREATE OR REPLACE TEMPORARY VIEW renamed
        |USING org.apache.spark.sql.jdbc
        |OPTIONS (url '$url', dbtable '(select NAME as NAME1, NAME as NAME2 from TEST.PEOPLE)',
        |user 'testUser', password 'testPass')
       """.stripMargin.replaceAll("\n", " "))

    val df = sql("SELECT * FROM renamed")
    assert(df.schema.fields.length == 2)
    assert(df.schema.fields(0).name == "NAME1")
    assert(df.schema.fields(1).name == "NAME2")
  }

  test("Basic API") {
    assert(spark.read.jdbc(
      urlWithUserAndPass, "TEST.PEOPLE", new Properties()).collect().length === 3)
  }

  test("Missing partition columns") {
    withView("tempPeople") {
      val e = intercept[IllegalArgumentException] {
        sql(
          s"""
             |CREATE OR REPLACE TEMPORARY VIEW tempPeople
             |USING org.apache.spark.sql.jdbc
             |OPTIONS (
             |  url 'jdbc:h2:mem:testdb0;user=testUser;password=testPass',
             |  dbtable 'TEST.PEOPLE',
             |  lowerBound '0',
             |  upperBound '52',
             |  numPartitions '53',
             |  fetchSize '10000' )
           """.stripMargin.replaceAll("\n", " "))
      }.getMessage
      assert(e.contains("When reading JDBC data sources, users need to specify all or none " +
        "for the following options: 'partitionColumn', 'lowerBound', 'upperBound', and " +
        "'numPartitions'"))
    }
  }

  test("Basic API with FetchSize") {
    (0 to 4).foreach { size =>
      val properties = new Properties()
      properties.setProperty(JDBCOptions.JDBC_BATCH_FETCH_SIZE, size.toString)
      assert(spark.read.jdbc(
        urlWithUserAndPass, "TEST.PEOPLE", properties).collect().length === 3)
    }
  }

  test("SPARK-56251: Dialect getFetchSize is applied when user does not specify fetchsize") {
    JDBCSuite.capturedFetchSize = -1

    val testDialect = new JdbcDialect {
      override def canHandle(url: String): Boolean = url.startsWith("jdbc:h2")
      override def getFetchSize(options: JDBCOptions): Int = {
        val result = options.parameters.get(JDBCOptions.JDBC_BATCH_FETCH_SIZE) match {
          case Some(v) => v.toInt
          case None => 100
        }
        JDBCSuite.capturedFetchSize = result
        result
      }
    }

    JdbcDialects.registerDialect(testDialect)
    try {
      val df = spark.read.jdbc(urlWithUserAndPass, "TEST.PEOPLE", new Properties())
      assert(df.collect().length === 3)
      assert(JDBCSuite.capturedFetchSize === 100,
        s"Expected getFetchSize to return 100 (dialect default), " +
          s"got ${JDBCSuite.capturedFetchSize}")
    } finally {
      JdbcDialects.unregisterDialect(testDialect)
    }
  }

  test("SPARK-56251: User-specified fetchsize takes precedence over dialect getFetchSize") {
    JDBCSuite.capturedFetchSize = -1

    val testDialect = new JdbcDialect {
      override def canHandle(url: String): Boolean = url.startsWith("jdbc:h2")
      override def getFetchSize(options: JDBCOptions): Int = {
        val result = options.parameters.get(JDBCOptions.JDBC_BATCH_FETCH_SIZE) match {
          case Some(v) => v.toInt
          case None => 100
        }
        JDBCSuite.capturedFetchSize = result
        result
      }
    }

    JdbcDialects.registerDialect(testDialect)
    try {
      val properties = new Properties()
      properties.setProperty(JDBCOptions.JDBC_BATCH_FETCH_SIZE, "42")
      val df = spark.read.jdbc(urlWithUserAndPass, "TEST.PEOPLE", properties)
      assert(df.collect().length === 3)
      assert(JDBCSuite.capturedFetchSize === 42,
        s"Expected getFetchSize to return 42 (user-specified), " +
          s"got ${JDBCSuite.capturedFetchSize}")
    } finally {
      JdbcDialects.unregisterDialect(testDialect)
    }
  }

  test("Partitioning via JDBCPartitioningInfo API") {
    val df = spark.read.jdbc(urlWithUserAndPass, "TEST.PEOPLE", "THEID", 0, 4, 3, new Properties())
    checkNumPartitions(df, expectedNumPartitions = 3)
    assert(df.collect().length === 3)
  }

  test("Partitioning via list-of-where-clauses API") {
    val parts = Array[String]("THEID < 2", "THEID >= 2")
    val df = spark.read.jdbc(urlWithUserAndPass, "TEST.PEOPLE", parts, new Properties())
    checkNumPartitions(df, expectedNumPartitions = 2)
    assert(df.collect().length === 3)
  }

  test("Partitioning on column that might have null values.") {
    val df = spark.read.jdbc(urlWithUserAndPass, "TEST.EMP", "theid", 0, 4, 3, new Properties())
    checkNumPartitions(df, expectedNumPartitions = 3)
    assert(df.collect().length === 4)

    val df2 = spark.read.jdbc(urlWithUserAndPass, "TEST.EMP", "THEID", 0, 4, 3, new Properties())
    checkNumPartitions(df2, expectedNumPartitions = 3)
    assert(df2.collect().length === 4)

    // partitioning on a nullable quoted column
    assert(
      spark.read.jdbc(urlWithUserAndPass, "TEST.EMP", """"Dept"""", 0, 4, 3, new Properties())
        .collect().length === 4)
  }

  test("Partitioning on column where numPartitions is zero") {
    val res = spark.read.jdbc(
      url = urlWithUserAndPass,
      table = "TEST.seq",
      columnName = "id",
      lowerBound = 0,
      upperBound = 4,
      numPartitions = 0,
      connectionProperties = new Properties()
    )
    checkNumPartitions(res, expectedNumPartitions = 1)
    assert(res.count() === 8)
  }

  test("Partitioning on column where numPartitions are more than the number of total rows") {
    val res = spark.read.jdbc(
      url = urlWithUserAndPass,
      table = "TEST.seq",
      columnName = "id",
      lowerBound = 1,
      upperBound = 5,
      numPartitions = 10,
      connectionProperties = new Properties()
    )
    checkNumPartitions(res, expectedNumPartitions = 4)
    assert(res.count() === 8)
  }

  test("Partitioning on column where lowerBound is equal to upperBound") {
    val res = spark.read.jdbc(
      url = urlWithUserAndPass,
      table = "TEST.seq",
      columnName = "id",
      lowerBound = 5,
      upperBound = 5,
      numPartitions = 4,
      connectionProperties = new Properties()
    )
    checkNumPartitions(res, expectedNumPartitions = 1)
    assert(res.count() === 8)
  }

  test("Partitioning on column where lowerBound is larger than upperBound") {
    val e = intercept[IllegalArgumentException] {
      spark.read.jdbc(
        url = urlWithUserAndPass,
        table = "TEST.seq",
        columnName = "id",
        lowerBound = 5,
        upperBound = 1,
        numPartitions = 3,
        connectionProperties = new Properties()
      )
    }.getMessage
    assert(e.contains("Operation not allowed: the lower bound of partitioning column " +
      "is larger than the upper bound. Lower bound: 5; Upper bound: 1"))
  }

  test("SELECT * on partitioned table with a nullable partition column") {
    val df = sql("SELECT * FROM nullparts")
    checkNumPartitions(df, expectedNumPartitions = 3)
    assert(df.collect().length == 4)
  }

  test("H2 integral types") {
    val rows = sql("SELECT * FROM inttypes WHERE A IS NOT NULL").collect()
    assert(rows.length === 1)
    assert(rows(0).getInt(0) === 1)
    assert(rows(0).getBoolean(1) === false)
    assert(rows(0).getInt(2) === 3)
    assert(rows(0).getInt(3) === 4)
    assert(rows(0).getLong(4) === 1234567890123L)
  }

  test("H2 null entries") {
    val rows = sql("SELECT * FROM inttypes WHERE A IS NULL").collect()
    assert(rows.length === 1)
    assert(rows(0).isNullAt(0))
    assert(rows(0).isNullAt(1))
    assert(rows(0).isNullAt(2))
    assert(rows(0).isNullAt(3))
    assert(rows(0).isNullAt(4))
  }

  test("H2 string types") {
    val rows = sql("SELECT * FROM strtypes").collect()
    assert(rows(0).getAs[Array[Byte]](0).sameElements(testBytes))
    assert(rows(0).getString(1).equals("Sensitive"))
    assert(rows(0).getString(2).equals("Insensitive"))
    assert(rows(0).getString(3).equals("Twenty-byte CHAR    "))
    assert(rows(0).getAs[Array[Byte]](4).sameElements(testBytes))
    assert(rows(0).getString(5).equals("I am a clob!"))
  }

  test("H2 time types") {
    // With timeType.enabled=true (default in tests), TIME columns use TimeType
    val rows = sql("SELECT * FROM timetypes").collect()
    assert(rows(0).getAs[java.time.LocalTime](0) === java.time.LocalTime.of(12, 34, 56))
    // DATE and TIMESTAMP columns unchanged
    val cal = new GregorianCalendar(java.util.Locale.ROOT)
    cal.setTime(rows(0).getAs[java.sql.Timestamp](1))
    assert(cal.get(Calendar.YEAR) === 1996)
    assert(cal.get(Calendar.MONTH) === 0)
    assert(cal.get(Calendar.DAY_OF_MONTH) === 1)
    cal.setTime(rows(0).getAs[java.sql.Timestamp](2))
    assert(cal.get(Calendar.YEAR) === 2002)
    assert(cal.get(Calendar.MONTH) === 1)
    assert(cal.get(Calendar.DAY_OF_MONTH) === 20)
    assert(cal.get(Calendar.HOUR) === 11)
    assert(cal.get(Calendar.MINUTE) === 22)
    assert(cal.get(Calendar.SECOND) === 33)
    assert(cal.get(Calendar.MILLISECOND) === 543)
    assert(rows(0).getAs[java.sql.Timestamp](2).getNanos === 543543000)
  }

  test("SPARK-34357: test TIME types") {
    withSQLConf(SQLConf.TIME_TYPE_ENABLED.key -> "false") {
      val rows = spark.read.jdbc(
        urlWithUserAndPass, "TEST.TIMETYPES", new Properties()).collect()
      val cachedRows = spark.read.jdbc(urlWithUserAndPass, "TEST.TIMETYPES", new Properties())
        .cache().collect()
      val expectedTimeAtEpoch = java.sql.Timestamp.valueOf("1970-01-01 12:34:56.0")
      assert(rows(0).getAs[java.sql.Timestamp](0) === expectedTimeAtEpoch)
      assert(rows(1).getAs[java.sql.Timestamp](0) === expectedTimeAtEpoch)
      assert(cachedRows(0).getAs[java.sql.Timestamp](0) === expectedTimeAtEpoch)
    }
  }

  test("SPARK-47396: TIME WITHOUT TIME ZONE preferTimestampNTZ") {
    withSQLConf(SQLConf.TIME_TYPE_ENABLED.key -> "false") {
      spark.catalog.clearCache()
      val df = spark.read.format("jdbc")
        .option("preferTimestampNTZ", true)
        .option("url", urlWithUserAndPass)
        .option("query", "SELECT A FROM TEST.TIMETYPES limit 1")
        .load()
      assert(df.head().get(0).isInstanceOf[LocalDateTime])
    }
  }

  test("SPARK-57555: JDBC TIME maps to TimeType when timeType.enabled") {
    val df = spark.read.jdbc(
      urlWithUserAndPass, "TEST.TIMETYPES", new Properties())
    // With timeType.enabled=true (default in tests), TIME column maps to TimeType
    assert(df.schema("A").dataType.isInstanceOf[TimeType])
    val rows = df.collect()
    assert(rows(0).getAs[java.time.LocalTime](0) === java.time.LocalTime.of(12, 34, 56))
  }

  test("SPARK-57555: legacy.jdbc.timeMapping escape hatch keeps TIME as TimestampType") {
    // The escape hatch forces the legacy TIME-to-timestamp mapping even when the TIME type is
    // enabled, so workloads relying on the old behavior are not silently broken.
    withSQLConf(
      SQLConf.TIME_TYPE_ENABLED.key -> "true",
      SQLConf.LEGACY_JDBC_TIME_MAPPING_ENABLED.key -> "true") {
      val df = spark.read.jdbc(urlWithUserAndPass, "TEST.TIMETYPES", new Properties())
      assert(df.schema("A").dataType === TimestampType)
    }
    // Sanity check: without the escape hatch the column is read as TimeType.
    withSQLConf(
      SQLConf.TIME_TYPE_ENABLED.key -> "true",
      SQLConf.LEGACY_JDBC_TIME_MAPPING_ENABLED.key -> "false") {
      val df = spark.read.jdbc(urlWithUserAndPass, "TEST.TIMETYPES", new Properties())
      assert(df.schema("A").dataType.isInstanceOf[TimeType])
    }
    // The escape hatch has no effect when the TIME type is disabled: the column is read as
    // TimestampType regardless of the escape hatch.
    withSQLConf(
      SQLConf.TIME_TYPE_ENABLED.key -> "false",
      SQLConf.LEGACY_JDBC_TIME_MAPPING_ENABLED.key -> "true") {
      val df = spark.read.jdbc(urlWithUserAndPass, "TEST.TIMETYPES", new Properties())
      assert(df.schema("A").dataType === TimestampType)
    }
  }

  test("SPARK-57555: JDBC TIME write round-trip") {
    val url = urlWithUserAndPass
    val tableName = "TEST.TIME_ROUNDTRIP"
    val time1 = java.time.LocalTime.of(9, 30, 0)
    val time2 = java.time.LocalTime.of(23, 59, 59, 123456000)
    val schema = new StructType().add("t", TimeType(TimeType.DEFAULT_PRECISION))
    val rows = Seq(
      Row(time1),
      Row(time2)
    )
    val df = spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)
    df.write.jdbc(url, tableName, new Properties())
    try {
      val readBack = spark.read.jdbc(url, tableName, new Properties())
      assert(readBack.schema.fields(0).dataType.isInstanceOf[TimeType])
      val result = readBack.orderBy(readBack.columns(0)).collect()
      assert(result(0).getAs[java.time.LocalTime](0) === time1)
      assert(result(1).getAs[java.time.LocalTime](0) === time2)
    } finally {
      val conn = java.sql.DriverManager.getConnection(url)
      conn.createStatement().execute(s"DROP TABLE IF EXISTS $tableName")
      conn.close()
    }
  }

  test("SPARK-57555: JDBC TIME preserves sub-second precision") {
    val conn = java.sql.DriverManager.getConnection(urlWithUserAndPass)
    try {
      conn.createStatement().execute(
        "CREATE TABLE TEST.TIME_PRECISION (t TIME(6))")
      conn.createStatement().execute(
        "INSERT INTO TEST.TIME_PRECISION VALUES (TIME '14:30:45.123456')")
      val df = spark.read.jdbc(urlWithUserAndPass, "TEST.TIME_PRECISION", new Properties())
      val result = df.collect()
      assert(result(0).getAs[java.time.LocalTime](0) ===
        java.time.LocalTime.of(14, 30, 45, 123456000))
    } finally {
      conn.createStatement().execute("DROP TABLE IF EXISTS TEST.TIME_PRECISION")
      conn.close()
    }
  }

  test("SPARK-57460: JDBC TIMESTAMP keeps microsecond mapping by default") {
    // Without preferTimestampNanos, a driver TIMESTAMP(9) still infers as microsecond
    // TimestampType even when the nanos preview feature is enabled.
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      val conn = java.sql.DriverManager.getConnection(urlWithUserAndPass)
      try {
        conn.createStatement().execute("CREATE TABLE TEST.TS_DEFAULT (t TIMESTAMP(9))")
        conn.createStatement().execute(
          "INSERT INTO TEST.TS_DEFAULT VALUES (TIMESTAMP '2020-02-02 04:13:14.123456789')")
        val df = spark.read.jdbc(urlWithUserAndPass, "TEST.TS_DEFAULT", new Properties())
        assert(df.schema("T").dataType === TimestampType)
      } finally {
        conn.createStatement().execute("DROP TABLE IF EXISTS TEST.TS_DEFAULT")
        conn.close()
      }
    }
  }

  test("SPARK-57460: JDBC TIMESTAMP reads nanosecond LTZ precision when requested") {
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      val conn = java.sql.DriverManager.getConnection(urlWithUserAndPass)
      try {
        conn.createStatement().execute("CREATE TABLE TEST.TS_NANOS_LTZ (t TIMESTAMP(9))")
        conn.createStatement().execute(
          "INSERT INTO TEST.TS_NANOS_LTZ VALUES (TIMESTAMP '2020-02-02 04:13:14.123456789')")
        val df = spark.read
          .option("preferTimestampNanos", "true")
          .jdbc(urlWithUserAndPass, "TEST.TS_NANOS_LTZ", new Properties())
        assert(df.schema("T").dataType === TimestampLTZNanosType(9))
        val result = df.collect()
        // H2 stores TIMESTAMP as local wall-clock; the LTZ read binds it to the session zone.
        val expected = java.time.LocalDateTime.of(2020, 2, 2, 4, 13, 14, 123456789)
          .atZone(java.time.ZoneId.systemDefault()).toInstant
        assert(result(0).getAs[java.time.Instant](0) === expected)
      } finally {
        conn.createStatement().execute("DROP TABLE IF EXISTS TEST.TS_NANOS_LTZ")
        conn.close()
      }
    }
  }

  test("SPARK-57460: JDBC TIMESTAMP reads nanosecond NTZ precision when requested") {
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      val conn = java.sql.DriverManager.getConnection(urlWithUserAndPass)
      try {
        conn.createStatement().execute("CREATE TABLE TEST.TS_NANOS_NTZ (t TIMESTAMP(8))")
        conn.createStatement().execute(
          "INSERT INTO TEST.TS_NANOS_NTZ VALUES (TIMESTAMP '2020-02-02 04:13:14.123456789')")
        val df = spark.read
          .option("preferTimestampNanos", "true")
          .option("preferTimestampNTZ", "true")
          .jdbc(urlWithUserAndPass, "TEST.TS_NANOS_NTZ", new Properties())
        // Reported scale 8 -> precision 8. H2 rounds the stored value to 8 fractional digits
        // (.123456789 -> .12345679); Spark's read path only floors to precision, so the value is
        // preserved at 8 digits.
        assert(df.schema("T").dataType === TimestampNTZNanosType(8))
        val result = df.collect()
        assert(result(0).getAs[java.time.LocalDateTime](0) ===
          java.time.LocalDateTime.of(2020, 2, 2, 4, 13, 14, 123456790))
      } finally {
        conn.createStatement().execute("DROP TABLE IF EXISTS TEST.TS_NANOS_NTZ")
        conn.close()
      }
    }
  }

  test("test DATE types") {
    val rows = spark.read.jdbc(
      urlWithUserAndPass, "TEST.TIMETYPES", new Properties()).collect()
    val cachedRows = spark.read.jdbc(urlWithUserAndPass, "TEST.TIMETYPES", new Properties())
      .cache().collect()
    assert(rows(0).getAs[java.sql.Date](1) === java.sql.Date.valueOf("1996-01-01"))
    assert(rows(1).getAs[java.sql.Date](1) === null)
    assert(cachedRows(0).getAs[java.sql.Date](1) === java.sql.Date.valueOf("1996-01-01"))
  }

  test("test DATE types in cache") {
    withTempView("mycached_date") {
      val rows = spark.read.jdbc(urlWithUserAndPass, "TEST.TIMETYPES", new Properties()).collect()
      spark.read.jdbc(urlWithUserAndPass, "TEST.TIMETYPES", new Properties())
        .cache().createOrReplaceTempView("mycached_date")
      val cachedRows = sql("select * from mycached_date").collect()
      assert(rows(0).getAs[java.sql.Date](1) === java.sql.Date.valueOf("1996-01-01"))
      assert(cachedRows(0).getAs[java.sql.Date](1) === java.sql.Date.valueOf("1996-01-01"))
    }
  }

  test("test types for null value") {
    val rows = spark.read.jdbc(
      urlWithUserAndPass, "TEST.NULLTYPES", new Properties()).collect()
    assert((0 to 14).forall(i => rows(0).isNullAt(i)))
  }

  test("H2 floating-point types") {
    val rows = sql("SELECT * FROM flttypes").collect()
    assert(rows(0).getDouble(0) === 1.00000000000000022)
    assert(rows(0).getDouble(1) === 1.00000011920928955)
    assert(rows(0).getAs[BigDecimal](2) ===
      new BigDecimal("123456789012345.543215432154321000"))
    assert(rows(0).schema.fields(2).dataType === DecimalType(38, 18))
    val result = sql("SELECT C FROM flttypes where C > C - 1").collect()
    assert(result(0).getAs[BigDecimal](0) ===
      new BigDecimal("123456789012345.543215432154321000"))
  }

  test("SQL query as table name") {
    sql(
      s"""
        |CREATE OR REPLACE TEMPORARY VIEW hack
        |USING org.apache.spark.sql.jdbc
        |OPTIONS (url '$url', dbtable '(SELECT B, B*B FROM TEST.FLTTYPES)',
        |         user 'testUser', password 'testPass')
       """.stripMargin.replaceAll("\n", " "))
    val rows = sql("SELECT * FROM hack").collect()
    assert(rows(0).getDouble(0) === 1.00000011920928955) // Yes, I meant ==.
    // For some reason, H2 computes this square incorrectly...
    assert(math.abs(rows(0).getDouble(1) - 1.00000023841859331) < 1e-12)
  }

  test("Remap types via JdbcDialects") {
    JdbcDialects.registerDialect(testH2Dialect)
    val df = spark.read.jdbc(urlWithUserAndPass, "TEST.PEOPLE", new Properties())
    assert(!df.schema.exists(_.dataType != org.apache.spark.sql.types.StringType))
    val rows = df.collect()
    assert(rows(0).get(0).isInstanceOf[String])
    assert(rows(0).get(1).isInstanceOf[String])
    JdbcDialects.unregisterDialect(testH2Dialect)
  }

  test("Map TINYINT to ByteType via JdbcDialects") {
    JdbcDialects.registerDialect(testH2DialectTinyInt)
    val df = spark.read.jdbc(urlWithUserAndPass, "test.inttypes", new Properties())
    val rows = df.collect()
    assert(rows.length === 2)
    assert(rows(0).get(2).isInstanceOf[Byte])
    assert(rows(0).getByte(2) === 3)
    assert(rows(1).isNullAt(2))
    JdbcDialects.unregisterDialect(testH2DialectTinyInt)
  }

  test("Default jdbc dialect registration") {
    assert(JdbcDialects.get("jdbc:mysql://127.0.0.1/db") === MySQLDialect())
    assert(JdbcDialects.get("jdbc:postgresql://127.0.0.1/db") === PostgresDialect())
    assert(JdbcDialects.get("jdbc:db2://127.0.0.1/db") === DB2Dialect())
    assert(JdbcDialects.get("jdbc:sqlserver://127.0.0.1/db") === MsSqlServerDialect())
    assert(JdbcDialects.get("jdbc:derby:db") === DerbyDialect())
    assert(JdbcDialects.get("test.invalid") === NoopDialect)
  }

  test("Get built-in JDBC dialects by name") {
    Seq(
      "mysql" -> "jdbc:mysql:",
      "postgresql" -> "jdbc:postgresql:",
      "db2" -> "jdbc:db2:",
      "sqlserver" -> "jdbc:sqlserver:",
      "derby" -> "jdbc:derby:",
      "oracle" -> "jdbc:oracle:",
      "teradata" -> "jdbc:teradata:",
      "h2" -> "jdbc:h2:",
      "snowflake" -> "jdbc:snowflake:",
      "databricks" -> "jdbc:databricks:"
    ).foreach { case (name, url) =>
      val dialect = JdbcDialects.getBuiltInDialect(name)
      assert(dialect eq JdbcDialects.get(url))
      assert(dialect eq JdbcDialects.getBuiltInDialect(name.toUpperCase(Locale.ROOT)))
    }

    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        JdbcDialects.getBuiltInDialect("unknown")
      },
      condition = "UNSUPPORTED_BUILT_IN_JDBC_DIALECT",
      parameters = Map(
        "name" -> "unknown",
        "supportedNames" ->
          "databricks, db2, derby, h2, mysql, oracle, postgresql, snowflake, sqlserver, teradata"))
  }

  test("Register existing JDBC dialects for additional URL prefixes") {
    val mysqlPrefix = "jdbc:aws-wrapper:mysql:"
    val postgresPrefix = "jdbc:aws-wrapper:postgresql:"
    val mysqlUrl = "jdbc:aws-wrapper:mysql://127.0.0.1/db"
    val postgresUrl = "jdbc:aws-wrapper:postgresql://127.0.0.1/db"
    assert(JdbcDialects.get(mysqlUrl) === NoopDialect)
    assert(JdbcDialects.get(postgresUrl) === NoopDialect)
    try {
      JdbcDialects.registerDialectForUrlPrefix(
        mysqlPrefix, JdbcDialects.getBuiltInDialect("mysql"))
      JdbcDialects.registerDialectForUrlPrefix(
        postgresPrefix, JdbcDialects.getBuiltInDialect("postgresql"))
      assert(JdbcDialects.get(mysqlUrl) === MySQLDialect())
      assert(JdbcDialects.get(postgresUrl) === PostgresDialect())
      assert(JdbcDialects.get(mysqlUrl.toUpperCase(Locale.ROOT)) === MySQLDialect())

      JdbcDialects.registerDialectForUrlPrefix(
        mysqlPrefix, JdbcDialects.getBuiltInDialect("postgresql"))
      assert(JdbcDialects.get(mysqlUrl) === PostgresDialect())
    } finally {
      JdbcDialects.unregisterDialectForUrlPrefix(mysqlPrefix)
      JdbcDialects.unregisterDialectForUrlPrefix(postgresPrefix)
    }
    assert(JdbcDialects.get(mysqlUrl) === NoopDialect)
    assert(JdbcDialects.get(postgresUrl) === NoopDialect)
  }

  test("A registered JDBC dialect takes precedence over an additional URL prefix") {
    val prefix = "jdbc:aws-wrapper:mysql:"
    val dialect = new JdbcDialect {
      override def canHandle(url: String): Boolean =
        url.toLowerCase(Locale.ROOT).startsWith(prefix)
    }
    JdbcDialects.registerDialectForUrlPrefix(
      prefix, JdbcDialects.getBuiltInDialect("mysql"))
    JdbcDialects.registerDialect(dialect)
    try {
      assert(JdbcDialects.get("jdbc:aws-wrapper:mysql://127.0.0.1/db") === dialect)
    } finally {
      JdbcDialects.unregisterDialect(dialect)
      JdbcDialects.unregisterDialectForUrlPrefix(prefix)
    }
  }

  test("The longest registered JDBC dialect URL prefix takes precedence") {
    val shortPrefix = "jdbc:test:"
    val longPrefix = "jdbc:test:mysql:"
    try {
      JdbcDialects.registerDialectForUrlPrefix(
        longPrefix, JdbcDialects.getBuiltInDialect("mysql"))
      JdbcDialects.registerDialectForUrlPrefix(
        shortPrefix, JdbcDialects.getBuiltInDialect("postgresql"))
      assert(JdbcDialects.get("jdbc:test:mysql://127.0.0.1/db") === MySQLDialect())
    } finally {
      JdbcDialects.unregisterDialectForUrlPrefix(shortPrefix)
      JdbcDialects.unregisterDialectForUrlPrefix(longPrefix)
    }
  }

  test("Register JDBC dialect URL prefixes concurrently") {
    val numPrefixes = 16
    val prefixes = (0 until numPrefixes).map(i => s"jdbc:concurrent-$i:")
    val pool = Executors.newFixedThreadPool(numPrefixes)
    val startLatch = new CountDownLatch(1)
    try {
      val registrations = prefixes.map { prefix =>
        pool.submit(new Runnable {
          override def run(): Unit = {
            startLatch.await()
            JdbcDialects.registerDialectForUrlPrefix(
              prefix, JdbcDialects.getBuiltInDialect("mysql"))
          }
        })
      }
      startLatch.countDown()
      registrations.foreach(_.get(30, TimeUnit.SECONDS))

      prefixes.foreach { prefix =>
        assert(JdbcDialects.get(s"${prefix}//127.0.0.1/db") === MySQLDialect())
      }
    } finally {
      prefixes.foreach(JdbcDialects.unregisterDialectForUrlPrefix)
      pool.shutdownNow()
    }
  }

  test("JDBC dialect URL prefix validation") {
    Seq("mysql:", "jdbc:mysql").foreach { prefix =>
      val error = intercept[IllegalArgumentException] {
        JdbcDialects.registerDialectForUrlPrefix(
          prefix, JdbcDialects.getBuiltInDialect("mysql"))
      }
      assert(error.getMessage.contains("URL prefixes must start with 'jdbc:' and end with ':'"))
    }
  }

  test("JDBC dialect matching does not inspect the URL authority or path") {
    assert(JdbcDialects.get("jdbc:unknown:mysql://127.0.0.1/db") === NoopDialect)
    assert(JdbcDialects.get("jdbc:p6spy:mysql://127.0.0.1/db") === NoopDialect)
    assert(JdbcDialects.get("jdbc:postgresql://host.mysql.com/db") === PostgresDialect())
    assert(JdbcDialects.get("jdbc:mysql://host.postgresql.com/db") === MySQLDialect())
  }

  test("SPARK-57447: (H2|MySQL|Postgres)Dialect escape a single quote in indexExists") {
    // indexExists builds a lookup query with the index name as a SQL string literal, so a single
    // quote in the name must be escaped to keep the WHERE clause well-formed.
    Seq(
      "jdbc:h2:mem:testdb0" -> "INDEX_NAME = 'i''1'",
      "jdbc:mysql://127.0.0.1/db" -> "key_name = 'i''1'",
      "jdbc:postgresql://127.0.0.1/db" -> "indexname = 'i''1'"
    ).foreach { case (jdbcUrl, expectedClause) =>
      val dialect = JdbcDialects.get(jdbcUrl)
      val conn = mock(classOf[Connection])
      val stmt = mock(classOf[Statement])
      val rs = mock(classOf[ResultSet])
      when(conn.createStatement()).thenReturn(stmt)
      when(stmt.executeQuery(anyString())).thenReturn(rs)

      val options = new JDBCOptions(jdbcUrl, "test.people", Map.empty[String, String])
      dialect.indexExists(conn, "i'1", Identifier.of(Array("test"), "people"), options)

      val sqlCaptor = ArgumentCaptor.forClass(classOf[String])
      verify(stmt).executeQuery(sqlCaptor.capture())
      assert(sqlCaptor.getValue.contains(expectedClause),
        s"Unexpected lookup SQL for $jdbcUrl: ${sqlCaptor.getValue}")
    }
  }

  test("SPARK-57960: (H2|Postgres)Dialect escape a single quote in indexExists table/schema name") {
    // indexExists also embeds the table (and, for H2, schema) name as a SQL string literal, so a
    // single quote in the identifier must be escaped too, consistent with the index-name escaping.
    val ident = Identifier.of(Array("sch'ema"), "ta'ble")
    Seq(
      "jdbc:h2:mem:testdb0" -> Seq("TABLE_SCHEMA = 'sch''ema'", "TABLE_NAME = 'ta''ble'"),
      "jdbc:postgresql://127.0.0.1/db" -> Seq("tablename = 'ta''ble'")
    ).foreach { case (jdbcUrl, expectedClauses) =>
      val dialect = JdbcDialects.get(jdbcUrl)
      val conn = mock(classOf[Connection])
      val stmt = mock(classOf[Statement])
      val rs = mock(classOf[ResultSet])
      when(conn.createStatement()).thenReturn(stmt)
      when(stmt.executeQuery(anyString())).thenReturn(rs)

      val options = new JDBCOptions(jdbcUrl, "test.people", Map.empty[String, String])
      dialect.indexExists(conn, "idx", ident, options)

      val sqlCaptor = ArgumentCaptor.forClass(classOf[String])
      verify(stmt).executeQuery(sqlCaptor.capture())
      expectedClauses.foreach { expectedClause =>
        assert(sqlCaptor.getValue.contains(expectedClause),
          s"Unexpected lookup SQL for $jdbcUrl: ${sqlCaptor.getValue}")
      }
    }
  }

  test("rename table query quotes the new table name by jdbc dialect") {
    // The base JdbcDialect.renameTable quotes both sides; the Postgres and Derby overrides left
    // the new name unquoted, so a name needing quotes could not be renamed to.
    val ident = (ns: String, name: String) => Identifier.of(Array(ns), name)
    assert(JdbcDialects.get("jdbc:postgresql://127.0.0.1/db")
      .renameTable(ident("s", "t1"), ident("s", "new tbl")) ===
      "ALTER TABLE \"s\".\"t1\" RENAME TO \"new tbl\"")
    assert(JdbcDialects.get("jdbc:derby:memory:db")
      .renameTable(ident("s", "t1"), ident("s", "new tbl")) ===
      "RENAME TABLE \"s\".\"t1\" TO \"new tbl\"")
  }

  test("MySQLDialect quotes the table name in dropIndex and listIndexes") {
    // createIndex and indexExists put the table name at identifier position via quoteIdentifier;
    // dropIndex and listIndexes build the same position and now match them.
    val dialect = JdbcDialects.get("jdbc:mysql://127.0.0.1/db")
    val ident = Identifier.of(Array.empty[String], "ta ble")

    assert(dialect.dropIndex("i 1", ident) === "DROP INDEX `i 1` ON `ta ble`")

    val conn = mock(classOf[Connection])
    val stmt = mock(classOf[Statement])
    val rs = mock(classOf[ResultSet])
    when(conn.createStatement()).thenReturn(stmt)
    when(stmt.executeQuery(anyString())).thenReturn(rs)

    val options =
      new JDBCOptions("jdbc:mysql://127.0.0.1/db", "ta ble", Map.empty[String, String])
    dialect.listIndexes(conn, ident, options)

    val sqlCaptor = ArgumentCaptor.forClass(classOf[String])
    verify(stmt).executeQuery(sqlCaptor.capture())
    assert(sqlCaptor.getValue.contains("SHOW INDEXES FROM `ta ble`"),
      s"Unexpected listIndexes SQL: ${sqlCaptor.getValue}")
  }

  test("MsSqlServerDialect escapes a single quote in the renamed column name") {
    // getRenameColumnQuery passes the qualified "table.column" name to sp_rename as a SQL string
    // literal, so a single quote in the column name must be escaped to keep the literal
    // well-formed. The table name arrives already quoted from JDBCTableCatalog.
    val dialect = JdbcDialects.get("jdbc:sqlserver://127.0.0.1;databaseName=db")
    assert(dialect.getRenameColumnQuery("\"tbl\"", "it's", "fine", 0) ===
      "EXEC sp_rename '\"tbl\".\"it''s\"', \"fine\", 'COLUMN'")
    // A name without a single quote produces the same statement as before.
    assert(dialect.getRenameColumnQuery("\"db\".\"tbl\"", "ID", "RENAMED", 0) ===
      "EXEC sp_rename '\"db\".\"tbl\".\"ID\"', \"RENAMED\", 'COLUMN'")
  }

  test("quote column names by jdbc dialect") {
    val mySQLDialect = JdbcDialects.get("jdbc:mysql://127.0.0.1/db")
    val postgresDialect = JdbcDialects.get("jdbc:postgresql://127.0.0.1/db")
    val derbyDialect = JdbcDialects.get("jdbc:derby:db")
    val oracleDialect = JdbcDialects.get("jdbc:oracle:thin:@//localhost:1521/orcl")
    val databricksDialect = JdbcDialects.get("jdbc:databricks://host/db")

    val columns = Seq("abc", "key", "double_quote\"", "back`")
    val mySQLColumns = columns.map(mySQLDialect.quoteIdentifier)
    val postgresColumns = columns.map(postgresDialect.quoteIdentifier)
    val derbyColumns = columns.map(derbyDialect.quoteIdentifier)
    val oracleColumns = columns.map(oracleDialect.quoteIdentifier)
    val databricksColumns = columns.map(databricksDialect.quoteIdentifier)
    assertResult(Seq("`abc`", "`key`", "`double_quote\"`", "`back```"))(mySQLColumns)
    assertResult(Seq("\"abc\"", "\"key\"", "\"double_quote\"\"\"", "\"back`\""))(postgresColumns)
    assertResult(Seq("\"abc\"", "\"key\"", "\"double_quote\"\"\"", "\"back`\""))(derbyColumns)
    assertResult(Seq("\"abc\"", "\"key\"", "\"double_quote\"\"\"", "\"back`\""))(oracleColumns)
    assertResult(Seq("`abc`", "`key`", "`double_quote\"`", "`back```"))(databricksColumns)
  }

  test("compile filters") {
    def doCompileFilter(f: Filter): String =
      JdbcDialects.get("jdbc:").compileExpression(f.toV2).getOrElse("")

    Seq(("col0", "col1"), ("`col0`", "`col1`")).foreach { case(col0, col1) =>
      assert(doCompileFilter(EqualTo(col0, 3)) === """"col0" = 3""")
      assert(doCompileFilter(Not(EqualTo(col1, "abc"))) === """NOT ("col1" = 'abc')""")
      assert(doCompileFilter(And(EqualTo(col0, 0), EqualTo(col1, "def")))
        === """("col0" = 0) AND ("col1" = 'def')""")
      assert(doCompileFilter(Or(EqualTo(col0, 2), EqualTo(col1, "ghi")))
        === """("col0" = 2) OR ("col1" = 'ghi')""")
      assert(doCompileFilter(LessThan(col0, 5)) === """"col0" < 5""")
      assert(doCompileFilter(LessThan(col0,
        Timestamp.valueOf("1995-11-21 00:00:00.0"))) === """"col0" < '1995-11-21 00:00:00.0'""")
      assert(doCompileFilter(LessThan(col0,
        LocalDateTime.parse("2007-12-03 10:15:30",
          DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))))
        === """"col0" < '2007-12-03 10:15:30'""")
      assert(doCompileFilter(LessThan(col0, Date.valueOf("1983-08-04")))
        === """"col0" < '1983-08-04'""")
      assert(doCompileFilter(LessThanOrEqual(col0, 5)) === """"col0" <= 5""")
      assert(doCompileFilter(GreaterThan(col0, 3)) === """"col0" > 3""")
      assert(doCompileFilter(GreaterThanOrEqual(col0, 3)) === """"col0" >= 3""")
      assert(doCompileFilter(In(col1, Array("jkl"))) === """"col1" IN ('jkl')""")
      assert(doCompileFilter(In(col1, Array.empty)) ===
        """CASE WHEN "col1" IS NULL THEN NULL ELSE FALSE END""")
      assert(doCompileFilter(Not(In(col1, Array("mno", "pqr"))))
        === """NOT ("col1" IN ('mno', 'pqr'))""")
      assert(doCompileFilter(IsNull(col1)) === """"col1" IS NULL""")
      assert(doCompileFilter(IsNotNull(col1)) === """"col1" IS NOT NULL""")
      assert(doCompileFilter(And(EqualNullSafe(col0, "abc"), EqualTo(col1, "def")))
        === """((("col0" IS NOT NULL AND 'abc' IS NOT NULL AND "col0" = 'abc') """ +
          """OR ("col0" IS NULL AND 'abc' IS NULL))) AND ("col1" = 'def')""")
    }
    assert(doCompileFilter(EqualTo("col0.nested", 3)).isEmpty)
  }

  test("SPARK-53454: AlwaysTrue/AlwaysFalse compile to portable SQL in JDBCSQLBuilder") {
    val dialect = JdbcDialects.get("jdbc:")
    assert(dialect.compileExpression(new AlwaysTrue).get === "(1 = 1)")
    assert(dialect.compileExpression(new AlwaysFalse).get === "(1 = 0)")

    // The result must stay valid when AlwaysTrue/AlwaysFalse is nested as an operand
    // of a larger expression, not just as a standalone WHERE predicate. Without the
    // surrounding parentheses the bare `1 = 1` would inline into invalid SQL such as
    // `a = 1 = 1`.
    val ref = FieldReference("a")
    val eqTrue = new Predicate("=", Array[V2Expression](ref, new AlwaysTrue))
    val eqFalse = new Predicate("=", Array[V2Expression](ref, new AlwaysFalse))
    assert(dialect.compileExpression(eqTrue).get === "\"a\" = (1 = 1)")
    assert(dialect.compileExpression(eqFalse).get === "\"a\" = (1 = 0)")
  }

  test("SPARK-57243: IS [NOT] NULL parenthesizes a predicate operand") {
    val dialect = JdbcDialects.get("jdbc:")
    val msSqlServer = JdbcDialects.get("jdbc:sqlserver://127.0.0.1/db")
    val a = FieldReference("a")
    val b = FieldReference("b")

    // Every binary comparison operand is parenthesized for both IS NULL and IS NOT NULL, and is
    // not pushed down on MsSqlServer (no boolean type), so Spark evaluates it locally.
    for (op <- Seq("=", "<>", "<", "<=", ">", ">=");
         (isNullOp, keyword) <- Seq("IS_NULL" -> "IS NULL", "IS_NOT_NULL" -> "IS NOT NULL")) {
      val cmp = new Predicate(op, Array[V2Expression](a, b))
      val expr = new Predicate(isNullOp, Array[V2Expression](cmp))
      assert(dialect.compileExpression(expr).get === s"""("a" $op "b") $keyword""")
      assert(msSqlServer.compileExpression(expr).isEmpty)
    }

    // `<=>` (null-safe equal) is also a comparison, so the operand is parenthesized; it never
    // returns NULL so IS NULL over it is always false, but the rendering is still wrapped.
    val nullSafeIsNull =
      new Predicate("IS_NULL", Array[V2Expression](new Predicate("<=>", Array[V2Expression](a, b))))
    val nullSafeSql = dialect.compileExpression(nullSafeIsNull).get
    assert(nullSafeSql.startsWith("(") && nullSafeSql.endsWith(") IS NULL"))
    assert(msSqlServer.compileExpression(nullSafeIsNull).isEmpty)

    // A bare column reference is not parenthesized and is pushed down even on MsSqlServer.
    val bareIsNull = new Predicate("IS_NULL", Array[V2Expression](a))
    assert(dialect.compileExpression(bareIsNull).get === "\"a\" IS NULL")
    assert(msSqlServer.compileExpression(bareIsNull).get === "\"a\" IS NULL")
  }

  test("SPARK-63226: MsSqlServer compiles boolean literals in IN as 1 and 0") {
    withSQLConf(SQLConf.LEGACY_MSSQLSERVER_BOOLEAN_IN_PUSHDOWN_ENABLED.key -> "false") {
      val msSqlServer = JdbcDialects.get("jdbc:sqlserver://127.0.0.1/db")
      def in(operands: V2Expression*): Predicate = new Predicate("IN", operands.toArray)
      val f = FieldReference("f")
      val bitIn = in(f, new AlwaysTrue, new AlwaysFalse)
      assert(msSqlServer.compileExpression(bitIn) === Some("\"f\" IN (1, 0)"))
      assert(msSqlServer.compileExpression(new Predicate("NOT", Array[V2Expression](in(f,
        new AlwaysTrue)))) === Some("NOT (\"f\" IN (1))"))
      val intIn =
        in(FieldReference("a"), LiteralValue(1, IntegerType), LiteralValue(2, IntegerType))
      assert(msSqlServer.compileExpression(intIn) === Some("\"a\" IN (1, 2)"))
      val withNull = in(f, new AlwaysTrue, LiteralValue(null, BooleanType))
      assert(msSqlServer.compileExpression(withNull) === Some("\"f\" IN (1, NULL)"))
      assert(msSqlServer.compileExpression(in(new AlwaysTrue, f)) === Some("1 IN (\"f\")"))

      // IIF(p, 1, 0) turns an UNKNOWN p into 0, so other operands leave the IN to Spark.
      val gt =
        new Predicate(">", Array[V2Expression](FieldReference("a"), LiteralValue(5, IntegerType)))
      val boolCast = new V2Cast(FieldReference("n"), IntegerType, BooleanType)
      Seq(in(gt, new AlwaysTrue), in(boolCast, new AlwaysTrue), in(f, new AlwaysTrue, gt))
        .foreach(e => assert(msSqlServer.compileExpression(e).isEmpty, e))
      // So does a value that holds such an IN.
      Seq(bitIn, new Predicate("AND", Array[V2Expression](gt, bitIn))).foreach { value =>
        val nullSafeFalse = new Predicate("<=>", Array[V2Expression](value, new AlwaysFalse))
        assert(msSqlServer.compileExpression(nullSafeFalse).isEmpty, value)
      }
      def caseWhen(result: V2Expression): Predicate =
        new Predicate("CASE_WHEN", Array[V2Expression](bitIn, result, new AlwaysFalse))
      assert(msSqlServer.compileExpression(caseWhen(gt)).isEmpty)
      assert(msSqlServer.compileExpression(caseWhen(new AlwaysTrue)) ===
        Some("CASE WHEN (\"f\" IN (1, 0)) THEN 1 ELSE 0 END = 1"))

      withSQLConf(SQLConf.LEGACY_MSSQLSERVER_BOOLEAN_IN_PUSHDOWN_ENABLED.key -> "true") {
        assert(msSqlServer.compileExpression(bitIn) === Some("\"f\" IN ((1 = 1), (1 = 0))"))
        val nullSafeFalse = new Predicate("<=>", Array[V2Expression](bitIn, new AlwaysFalse))
        assert(msSqlServer.compileExpression(nullSafeFalse).isDefined)
      }
      assert(JdbcDialects.get("jdbc:").compileExpression(bitIn) ===
        Some("\"f\" IN ((1 = 1), (1 = 0))"))
    }
  }

  test("SPARK-62136: MsSqlServer pushes down CAST to STRING only from types it renders as Spark") {
    val msSqlServer = JdbcDialects.get("jdbc:sqlserver://127.0.0.1/db")
    def compileCast(dialect: JdbcDialect, from: DataType, to: DataType): Option[String] =
      dialect.compileExpression(new V2Cast(FieldReference("c"), from, to))
    val stringTargets = Seq(StringType, CharType(5), VarcharType(5))
    val refusedSources = Seq(FloatType, DoubleType, BooleanType, TimestampType, TimestampNTZType,
      BinaryType, DecimalType(20, 10), DecimalType(10, 7))
    refusedSources.foreach { from =>
      stringTargets.foreach { to =>
        assert(compileCast(msSqlServer, from, to).isEmpty, s"$from -> $to")
      }
    }
    Seq(ByteType, ShortType, IntegerType, LongType, DateType, StringType).foreach { from =>
      assert(compileCast(msSqlServer, from, StringType) ===
        Some("CAST(\"c\" AS NVARCHAR(MAX))"), from)
    }
    // Decimal columns with a scale up to 6 are cast to Spark's DECIMAL(p, s) first.
    Seq(DecimalType(38, 0), DecimalType(10, 4), DecimalType(20, 6)).foreach { d =>
      assert(compileCast(msSqlServer, d, StringType) === Some(
        s"""CAST(CAST("c" AS DECIMAL(${d.precision},${d.scale})) AS NVARCHAR(MAX))"""), d)
    }
    // A computed decimal is not cast to a string remotely.
    val decimalSum = new GeneralScalarExpression(
      "+", Array[V2Expression](FieldReference("a"), FieldReference("b")))
    stringTargets.foreach { to =>
      assert(msSqlServer.compileExpression(
        new V2Cast(decimalSum, DecimalType(38, 6), to)).isEmpty, to)
    }
    assert(JdbcDialects.get("jdbc:").compileExpression(
      new V2Cast(decimalSum, DecimalType(38, 6), StringType)).isDefined)
    // Only casts to STRING are refused, also for a computed decimal.
    assert(msSqlServer.compileExpression(
      new V2Cast(decimalSum, DecimalType(38, 6), IntegerType)).isDefined)
    Seq(FloatType, DoubleType, BooleanType).foreach { from =>
      Seq(IntegerType, DecimalType(10, 2)).foreach { to =>
        assert(compileCast(msSqlServer, from, to).isDefined, s"$from -> $to")
      }
    }
    // Other dialects keep pushing these casts.
    refusedSources.foreach { from =>
      assert(compileCast(JdbcDialects.get("jdbc:"), from, StringType).isDefined, from)
    }
  }

  test("SPARK-63225: a CAST to a collated string is not pushed down with Spark's type name") {
    def compileCast(url: String, to: DataType, from: DataType = StringType): Option[String] =
      JdbcDialects.get(url).compileExpression(new V2Cast(FieldReference("c"), from, to))
    val collated = Seq(StringType("UTF8_LCASE"), StringType("UNICODE_CI"))
    Seq("jdbc:", "jdbc:sqlserver://127.0.0.1/db", "jdbc:postgresql://127.0.0.1/db",
        "jdbc:mysql://127.0.0.1/db", "jdbc:oracle://127.0.0.1/db", "jdbc:db2://127.0.0.1/db",
        "jdbc:h2:mem:db").foreach { url =>
      collated.foreach { to =>
        assert(compileCast(url, to).isEmpty, s"$url $to")
      }
      assert(compileCast(url, StringType).isDefined, url)
    }
    assert(compileCast("jdbc:sqlserver://127.0.0.1/db", StringType) ===
      Some("CAST(\"c\" AS NVARCHAR(MAX))"))
    val postgres = "jdbc:postgresql://127.0.0.1/db"
    assert(compileCast(postgres, ArrayType(collated.head), ArrayType(StringType)).isEmpty)
    assert(compileCast(postgres, ArrayType(StringType), ArrayType(StringType)) ===
      Some("CAST(\"c\" AS TEXT[])"))
    val aggregated = new AggregatedDialect(
      List(JdbcDialects.get("jdbc:databricks://127.0.0.1/db"), NoopDialect))
    assert(aggregated.compileExpression(
      new V2Cast(FieldReference("c"), StringType, collated.head)).isDefined)
    // The remote side of the Databricks dialect is Spark SQL, which parses the type name.
    collated.foreach { to =>
      assert(compileCast("jdbc:databricks://127.0.0.1/db", to) ===
        Some(s"CAST(`c` AS string collate ${to.collationName})"))
    }
  }

  test("SPARK-58372: fractional to integral cast pushdown is wrapped in the dialect truncating " +
    "function when needed") {
    val cast = new V2Cast(FieldReference("a"), DoubleType, IntegerType)
    val decimalCast = new V2Cast(FieldReference("a"), DecimalType(10, 2), LongType)

    // A dialect that doesn't say how to truncate keeps the cast in Spark.
    assert(JdbcDialects.get("jdbc:").compileExpression(cast).isEmpty)
    // These databases' casts already truncate.
    Seq("jdbc:db2://127.0.0.1/db", "jdbc:derby:memory:db", "jdbc:teradata://127.0.0.1/db")
      .foreach { url =>
        assert(JdbcDialects.get(url).compileExpression(cast).get === """CAST("a" AS INTEGER)""")
      }
    assert(JdbcDialects.get("jdbc:databricks://127.0.0.1/db").compileExpression(cast).get ===
      "CAST(`a` AS INTEGER)")

    assert(JdbcDialects.get("jdbc:postgresql://127.0.0.1/db").compileExpression(cast).get ===
      """CAST(TRUNC("a") AS INTEGER)""")
    assert(JdbcDialects.get("jdbc:oracle://127.0.0.1/db").compileExpression(cast).get ===
      """CAST(TRUNC("a") AS NUMBER(10))""")
    assert(JdbcDialects.get("jdbc:snowflake://127.0.0.1/db").compileExpression(cast).get ===
      """CAST(TRUNC("a") AS INTEGER)""")
    assert(JdbcDialects.get("jdbc:mysql://127.0.0.1/db").compileExpression(decimalCast).get ===
      "CAST(TRUNCATE(`a`, 0) AS SIGNED)")
    // SQL Server rounds only MONEY and SMALLMONEY, which Spark reads as DECIMAL.
    assert(JdbcDialects.get("jdbc:sqlserver://127.0.0.1/db").compileExpression(cast).get ===
      """CAST("a" AS INTEGER)""")
    assert(JdbcDialects.get("jdbc:sqlserver://127.0.0.1/db").compileExpression(decimalCast).get ===
      """CAST(ROUND("a", 0, 1) AS BIGINT)""")

    // The legacy conf restores the previous pushed SQL, including Spark's type names.
    withSQLConf(SQLConf.LEGACY_JDBC_ROUND_INTEGRAL_CAST_PUSHDOWN.key -> "true") {
      assert(JdbcDialects.get("jdbc:postgresql://127.0.0.1/db").compileExpression(cast).get ===
        """CAST("a" AS integer)""")
      assert(JdbcDialects.get("jdbc:oracle://127.0.0.1/db").compileExpression(cast).get ===
        """CAST("a" AS NUMBER(10))""")
      assert(JdbcDialects.get("jdbc:snowflake://127.0.0.1/db").compileExpression(cast).get ===
        """CAST("a" AS INTEGER)""")
      assert(JdbcDialects.get("jdbc:mysql://127.0.0.1/db").compileExpression(cast).get ===
        "CAST(`a` AS INTEGER)")
      assert(JdbcDialects.get("jdbc:mysql://127.0.0.1/db").compileExpression(decimalCast).get ===
        "CAST(`a` AS BIGINT)")
      assert(JdbcDialects.get("jdbc:sqlserver://127.0.0.1/db").compileExpression(cast).get ===
        """CAST("a" AS integer)""")
      val fromTimestamp = new V2Cast(FieldReference("a"), TimestampType, LongType)
      assert(JdbcDialects.get("jdbc:sqlserver://127.0.0.1/db").compileExpression(fromTimestamp)
        .get === """CAST("a" AS long)""")
    }
  }

  test("SPARK-58372: fractional to integral casts truncate through AggregatedDialect") {
    val custom = new JdbcDialect {
      override def canHandle(url: String): Boolean = url.startsWith("jdbc:postgresql")
    }
    val cast = new V2Cast(FieldReference("a"), DoubleType, IntegerType)
    Seq(
      new AggregatedDialect(List(custom, PostgresDialect())),
      new AggregatedDialect(List(PostgresDialect(), custom))
    ).foreach { d =>
      assert(d.compileExpression(cast).get === """CAST(TRUNC("a") AS INTEGER)""", s"dialect=$d")
    }
    assert(new AggregatedDialect(List(custom, NoopDialect)).compileExpression(cast).isEmpty)
    assert(new AggregatedDialect(List(custom, DB2Dialect())).compileExpression(cast).get ===
      """CAST("a" AS INTEGER)""")

    val fromTimestamp = new V2Cast(FieldReference("a"), TimestampType, LongType)
    Seq(
      new AggregatedDialect(List(custom, DatabricksDialect())),
      new AggregatedDialect(List(DatabricksDialect(), custom))
    ).foreach { d =>
      assert(d.castsDatetimeToNumericLikeSpark, s"dialect=$d")
      assert(d.compileExpression(fromTimestamp).isDefined, s"dialect=$d")
    }
    Seq(
      new AggregatedDialect(List(custom, PostgresDialect())),
      new AggregatedDialect(List(custom, NoopDialect))
    ).foreach { d =>
      assert(!d.castsDatetimeToNumericLikeSpark, s"dialect=$d")
      assert(d.compileExpression(fromTimestamp).isEmpty, s"dialect=$d")
    }
  }

  test("SPARK-58372: numeric casts of datetime sources are pushed down only to Databricks") {
    val casts = for (from <- Seq(TimestampType, TimestampNTZType, DateType, TimeType());
         to <- Seq(ByteType, ShortType, IntegerType, LongType, FloatType, DecimalType(20, 6)))
      yield new V2Cast(FieldReference("a"), from, to)
    Seq("jdbc:", "jdbc:postgresql://127.0.0.1/db", "jdbc:sqlserver://127.0.0.1/db",
      "jdbc:db2://127.0.0.1/db", "jdbc:oracle://127.0.0.1/db", "jdbc:h2:mem:testdb0",
      "jdbc:mysql://127.0.0.1/db", "jdbc:snowflake://127.0.0.1/db", "jdbc:derby:memory:db",
      "jdbc:teradata://127.0.0.1/db"
    ).foreach { url =>
      casts.foreach { cast =>
        assert(JdbcDialects.get(url).compileExpression(cast).isEmpty, s"$url: $cast")
      }
    }
    val databricks = JdbcDialects.get("jdbc:databricks://127.0.0.1/db")
    casts.foreach(cast => assert(databricks.compileExpression(cast).isDefined, s"$cast"))
    assert(databricks.compileExpression(new V2Cast(FieldReference("a"), TimestampType, LongType))
      .get === "CAST(`a` AS long)")
  }

  test("SPARK-58372: H2 truncates fractional to integral casts") {
    val h2 = JdbcDialects.get("jdbc:h2:mem:testdb0")
    Seq(DoubleType, DecimalType(10, 2)).foreach { from =>
      val cast = new V2Cast(FieldReference("a"), from, IntegerType)
      assert(h2.compileExpression(cast).get === """CAST(TRUNC("a") AS INTEGER)""")
      withSQLConf(SQLConf.LEGACY_JDBC_ROUND_INTEGRAL_CAST_PUSHDOWN.key -> "true") {
        assert(h2.compileExpression(cast).get === """CAST("a" AS INTEGER)""")
      }
    }
  }

  test("SPARK-58372: only casts that drop a fraction are truncated") {
    val postgres = JdbcDialects.get("jdbc:postgresql://127.0.0.1/db")
    val oracle = JdbcDialects.get("jdbc:oracle://127.0.0.1/db")
    def cast(from: DataType, to: DataType): V2Cast = new V2Cast(FieldReference("a"), from, to)

    // A DECIMAL without a scale has no fraction to drop.
    assert(postgres.compileExpression(cast(DecimalType(10, 0), IntegerType)).get ===
      """CAST("a" AS INTEGER)""")
    assert(oracle.compileExpression(cast(DecimalType(19, 0), LongType)).get ===
      """CAST("a" AS NUMBER(19))""")
    // A cast to a non-integral type keeps its fraction.
    assert(postgres.compileExpression(cast(DoubleType, DecimalType(10, 2))).get ===
      """CAST("a" AS NUMERIC(10,2))""")
    assert(postgres.compileExpression(cast(DoubleType, StringType)).get ===
      """CAST("a" AS TEXT)""")
    assert(postgres.compileExpression(cast(DecimalType(10, 2), IntegerType)).get ===
      """CAST(TRUNC("a") AS INTEGER)""")
  }

  test("SPARK-58372: casts between arrays follow the rules for their elements") {
    val postgres = JdbcDialects.get("jdbc:postgresql://127.0.0.1/db")
    def cast(from: DataType, to: DataType): V2Cast = new V2Cast(FieldReference("a"), from, to)
    val doublesToInts = cast(ArrayType(DoubleType), ArrayType(IntegerType))

    Seq(doublesToInts, cast(ArrayType(DecimalType(10, 2)), ArrayType(LongType)),
      cast(ArrayType(ArrayType(DoubleType)), ArrayType(ArrayType(IntegerType))),
      cast(ArrayType(TimestampType), ArrayType(LongType))
    ).foreach(c => assert(postgres.compileExpression(c).isEmpty, s"$c"))
    assert(postgres.compileExpression(cast(ArrayType(DecimalType(10, 0)), ArrayType(IntegerType)))
      .get === """CAST("a" AS INTEGER[])""")
    assert(postgres.compileExpression(cast(ArrayType(DoubleType), ArrayType(DecimalType(10, 2))))
      .get === """CAST("a" AS NUMERIC(10,2)[])""")
    withSQLConf(SQLConf.LEGACY_JDBC_ROUND_INTEGRAL_CAST_PUSHDOWN.key -> "true") {
      assert(postgres.compileExpression(doublesToInts).get === """CAST("a" AS INTEGER[])""")
    }

    val castAlreadyTruncates = new JdbcDialect {
      override def canHandle(url: String): Boolean = false
      override def getJDBCType(dt: DataType): Option[JdbcType] =
        Some(JdbcType("INTEGER[]", java.sql.Types.ARRAY))
      override def truncateFractionalValue(expr: String, from: NumericType): Option[String] =
        Some(expr)
    }
    assert(castAlreadyTruncates.compileExpression(doublesToInts).get ===
      """CAST("a" AS INTEGER[])""")
  }

  test("SPARK-58372: fractional casts to unmapped SMALLINT and BIGINT targets use SQL type names") {
    val decimal = DecimalType(10, 0)
    val toBigint = new V2Cast(FieldReference("a"), decimal, LongType)
    Seq("jdbc:", "jdbc:postgresql://127.0.0.1/db", "jdbc:sqlserver://127.0.0.1/db",
      "jdbc:db2://127.0.0.1/db", "jdbc:derby:memory:db", "jdbc:teradata://127.0.0.1/db"
    ).foreach { url =>
      assert(JdbcDialects.get(url).compileExpression(toBigint).get === """CAST("a" AS BIGINT)""")
    }
    val toSmallint = new V2Cast(FieldReference("a"), decimal, ShortType)
    Seq("jdbc:", "jdbc:teradata://127.0.0.1/db").foreach { url =>
      assert(
        JdbcDialects.get(url).compileExpression(toSmallint).get === """CAST("a" AS SMALLINT)""")
    }
    // Casts from other types keep the previous SQL.
    Seq(IntegerType, StringType).foreach { from =>
      val cast = new V2Cast(FieldReference("a"), from, LongType)
      assert(JdbcDialects.get("jdbc:").compileExpression(cast).get === """CAST("a" AS long)""")
    }
  }

  test("SPARK-58372: MySQL pushes fractional casts only from DECIMALs that fit the target") {
    val mysql = JdbcDialects.get("jdbc:mysql://127.0.0.1/db")
    def compile(from: DataType, to: DataType): Option[String] =
      mysql.compileExpression(new V2Cast(FieldReference("a"), from, to))

    // (source, target, whether every source value fits the target). BIGINT UNSIGNED is
    // DECIMAL(20, 0).
    Seq(
      (DecimalType(4, 2), ByteType, true), (DecimalType(3, 0), ByteType, false),
      (DecimalType(6, 2), ShortType, true), (DecimalType(5, 0), ShortType, false),
      (DecimalType(11, 2), IntegerType, true), (DecimalType(10, 0), IntegerType, false),
      (DecimalType(18, 0), LongType, true), (DecimalType(20, 2), LongType, true),
      (DecimalType(19, 0), LongType, false), (DecimalType(20, 0), LongType, false),
      (DecimalType(38, 10), LongType, false)
    ).foreach { case (from, to, fits) =>
      val value = if (from.scale == 0) "`a`" else "TRUNCATE(`a`, 0)"
      val expected = if (fits) Some(s"CAST($value AS SIGNED)") else None
      assert(compile(from, to) === expected, s"$from -> $to")
    }
    // MariaDB clamps FLOAT and DOUBLE values beyond 64 bits where Spark raises an overflow error.
    for (from <- Seq(FloatType, DoubleType);
         to <- Seq(ByteType, ShortType, IntegerType, LongType)) {
      assert(compile(from, to).isEmpty)
    }
    Seq(IntegerType, LongType).foreach(to => assert(compile(TimestampType, to).isEmpty))
    // Casts from other types keep the previous SQL.
    Seq(StringType, IntegerType, BooleanType).foreach { from =>
      assert(compile(from, IntegerType).get === "CAST(`a` AS INTEGER)")
      assert(compile(from, LongType).get === "CAST(`a` AS BIGINT)")
    }
  }

  test("SPARK-57988: IS [NOT] NULL parenthesizes IN and other non-comparison predicate operands") {
    val dialect = JdbcDialects.get("jdbc:")
    val h2 = JdbcDialects.get("jdbc:h2:mem:testdb0")
    val msSqlServer = JdbcDialects.get("jdbc:sqlserver://127.0.0.1/db")
    val a = FieldReference("a")
    val b = FieldReference("b")
    val one = LiteralValue(1, IntegerType)
    val two = LiteralValue(2, IntegerType)

    // An IN operand must be parenthesized: `"a" IN (1, 2) IS NULL` is invalid SQL (PostgreSQL,
    // for example, rejects it), and BooleanSimplification produces IsNotNull(In(...)) from
    // `x IN (...) OR x NOT IN (...)`. MsSqlServer has no boolean type, so IS [NOT] NULL over any
    // predicate operand is not pushed down there at all.
    val in = new Predicate("IN", Array[V2Expression](a, one, two))
    for ((isNullOp, keyword) <- Seq("IS_NULL" -> "IS NULL", "IS_NOT_NULL" -> "IS NOT NULL")) {
      val expr = new Predicate(isNullOp, Array[V2Expression](in))
      assert(dialect.compileExpression(expr).get === s"""("a" IN (1, 2)) $keyword""")
      assert(msSqlServer.compileExpression(expr).isEmpty)
    }

    // The boolean connectives are parenthesized as well.
    val eqA = new Predicate("=", Array[V2Expression](a, one))
    val eqB = new Predicate("=", Array[V2Expression](b, two))
    val and = new Predicate("AND", Array[V2Expression](eqA, eqB))
    val or = new Predicate("OR", Array[V2Expression](eqA, eqB))
    val not = new Predicate("NOT", Array[V2Expression](eqA))
    assert(dialect.compileExpression(new Predicate("IS_NULL", Array[V2Expression](and))).get ===
      """(("a" = 1) AND ("b" = 2)) IS NULL""")
    assert(dialect.compileExpression(new Predicate("IS_NOT_NULL", Array[V2Expression](or))).get ===
      """(("a" = 1) OR ("b" = 2)) IS NOT NULL""")
    assert(dialect.compileExpression(new Predicate("IS_NULL", Array[V2Expression](not))).get ===
      """(NOT ("a" = 1)) IS NULL""")
    Seq(and, or, not).foreach { p =>
      val isNull = new Predicate("IS_NULL", Array[V2Expression](p))
      assert(msSqlServer.compileExpression(isNull).isEmpty)
    }

    // LIKE-family operators render with a trailing ESCAPE clause and must be delimited too.
    // LiteralValue for StringType must use UTF8String (Spark's internal string type).
    for ((op, pattern) <- Seq(
        "STARTS_WITH" -> "abc%", "ENDS_WITH" -> "%abc", "CONTAINS" -> "%abc%")) {
      val like = new Predicate(op,
        Array[V2Expression](a, LiteralValue(UTF8String.fromString("abc"), StringType)))
      val isNullLike = new Predicate("IS_NULL", Array[V2Expression](like))
      assert(dialect.compileExpression(isNullLike).get ===
        raw"""("a" LIKE '$pattern' ESCAPE '\') IS NULL""")
      assert(msSqlServer.compileExpression(isNullLike).isEmpty)
    }

    // Arithmetic operands are parenthesized; they are value expressions, not predicates, so
    // MsSqlServer still pushes them down.
    val plus = new GeneralScalarExpression("+", Array[V2Expression](a, b))
    val isNullPlus = new Predicate("IS_NULL", Array[V2Expression](plus))
    assert(dialect.compileExpression(isNullPlus).get === """("a" + "b") IS NULL""")
    assert(msSqlServer.compileExpression(isNullPlus).get === """("a" + "b") IS NULL""")

    // Self-delimiting operands are left unwrapped: function calls render as `f(...)` already.
    val abs = new GeneralScalarExpression("ABS", Array[V2Expression](a))
    assert(h2.compileExpression(new Predicate("IS_NULL", Array[V2Expression](abs))).get ===
      """ABS("a") IS NULL""")
  }

  test("SPARK-57332: escape backslash in LIKE pattern for STARTS_WITH/ENDS_WITH/CONTAINS") {
    // Default dialect: standard SQL string literals take backslash verbatim, so the LIKE escape
    // character `\` appears once in the ESCAPE clause and a literal backslash in the value is
    // doubled once (by escapeSpecialCharsForLikePattern) to be matched literally.
    val defaultDialect = JdbcDialects.get("jdbc:")
    def defaultSQL(f: Filter): String = defaultDialect.compileExpression(f.toV2).getOrElse("")
    // "c" LIKE 'ab\\%' ESCAPE '\'
    assert(defaultSQL(StringStartsWith("c", "ab\\")) === """"c" LIKE 'ab\\%' ESCAPE '\'""")
    // "c" LIKE '%\\ab' ESCAPE '\'
    assert(defaultSQL(StringEndsWith("c", "\\ab")) === """"c" LIKE '%\\ab' ESCAPE '\'""")
    // "c" LIKE '%a\\b%' ESCAPE '\'
    assert(defaultSQL(StringContains("c", "a\\b")) === """"c" LIKE '%a\\b%' ESCAPE '\'""")

    val mySQLDialect = JdbcDialects.get("jdbc:mysql://127.0.0.1/db")
    def mySQLSQL(f: Filter): String = mySQLDialect.compileExpression(f.toV2).getOrElse("")
    assert(mySQLSQL(StringStartsWith("c", "ab\\")) ===
      """`c` LIKE REPLACE('ab\\%', '\\', LEFT('\\', 1)) ESCAPE '!'""")
    assert(mySQLSQL(StringEndsWith("c", "\\ab")) ===
      """`c` LIKE REPLACE('%\\ab', '\\', LEFT('\\', 1)) ESCAPE '!'""")
    assert(mySQLSQL(StringContains("c", "a\\b")) ===
      """`c` LIKE REPLACE('%a\\b%', '\\', LEFT('\\', 1)) ESCAPE '!'""")
    assert(mySQLSQL(StringStartsWith("c", "a%b_!")) ===
      "`c` LIKE 'a!%b!_!!%' ESCAPE '!'")
  }

  test("SPARK-57500: push down MySQL string literals containing a backslash") {
    val mySQLDialect = JdbcDialects.get("jdbc:mysql://127.0.0.1/db")
    assert(mySQLDialect.compileExpression(EqualTo("c", "a'\\b").toV2) ===
      Some("""`c` = REPLACE('a''\\b', '\\', LEFT('\\', 1))"""))
  }

  test("SPARK-57446: escape single quotes in JDBC comment queries") {
    val defaultDialect = JdbcDialects.get("jdbc:")
    assert(defaultDialect.getTableCommentQuery("t", "a'b") ===
      "COMMENT ON TABLE t IS 'a''b'")
    assert(defaultDialect.getSchemaCommentQuery("s", "a'b") ===
      """COMMENT ON SCHEMA "s" IS 'a''b'""")

    // MySQL overrides getTableCommentQuery with its own ALTER TABLE syntax.
    val mySQLDialect = JdbcDialects.get("jdbc:mysql://127.0.0.1/db")
    assert(mySQLDialect.getTableCommentQuery("t", "a'b") ===
      "ALTER TABLE t COMMENT = 'a''b'")
  }

  test("Dialect unregister") {
    JdbcDialects.unregisterDialect(H2Dialect())
    try {
      JdbcDialects.registerDialect(testH2Dialect)
      JdbcDialects.unregisterDialect(testH2Dialect)
      assert(JdbcDialects.get(urlWithUserAndPass) == NoopDialect)
    } finally {
      JdbcDialects.registerDialect(H2Dialect())
    }
  }

  test("Aggregated dialects") {
    val agg = new AggregatedDialect(List(new JdbcDialect {
      override def canHandle(url: String) : Boolean = url.startsWith("jdbc:h2:")
      override def getCatalystType(
          sqlType: Int, typeName: String, size: Int, md: MetadataBuilder): Option[DataType] =
        if (sqlType % 2 == 0) {
          Some(LongType)
        } else {
          None
        }
      override def quoteIdentifier(colName: String): String = {
        s"My $colName quoteIdentifier"
      }
      override def getTableExistsQuery(table: String): String = {
        s"My $table Table"
      }
      override def getSchemaQuery(table: String): String = {
        s"My $table Schema"
      }
      override def isCascadingTruncateTable(): Option[Boolean] = Some(true)
    }, testH2Dialect))
    assert(agg.canHandle("jdbc:h2:xxx"))
    assert(!agg.canHandle("jdbc:h2"))
    assert(agg.getCatalystType(0, "", 1, null) === Some(LongType))
    assert(agg.getCatalystType(1, "", 1, null) === Some(StringType))
    assert(agg.isCascadingTruncateTable() === Some(true))
    assert(agg.quoteIdentifier ("Dummy") === "My Dummy quoteIdentifier")
    assert(agg.getTableExistsQuery ("Dummy") === "My Dummy Table")
    assert(agg.getSchemaQuery ("Dummy") === "My Dummy Schema")
  }

  test("Aggregated dialects: isCascadingTruncateTable") {
    def genDialect(cascadingTruncateTable: Option[Boolean]): JdbcDialect = new JdbcDialect {
      override def canHandle(url: String): Boolean = true
      override def getCatalystType(
        sqlType: Int,
        typeName: String,
        size: Int,
        md: MetadataBuilder): Option[DataType] = None
      override def isCascadingTruncateTable(): Option[Boolean] = cascadingTruncateTable
    }

    def testDialects(cascadings: List[Option[Boolean]], expected: Option[Boolean]): Unit = {
      val dialects = cascadings.map(genDialect(_))
      val agg = new AggregatedDialect(dialects)
      assert(agg.isCascadingTruncateTable() === expected)
    }

    testDialects(List(Some(true), Some(false), None), Some(true))
    testDialects(List(Some(true), Some(true), None), Some(true))
    testDialects(List(Some(false), Some(false), None), None)
    testDialects(List(Some(true), Some(true)), Some(true))
    testDialects(List(Some(false), Some(false)), Some(false))
    testDialects(List(None, None), None)
  }

  test("DB2Dialect type mapping") {
    val db2Dialect = JdbcDialects.get("jdbc:db2://127.0.0.1/db")
    assert(db2Dialect.getJDBCType(StringType).map(_.databaseTypeDefinition).get == "CLOB")
    assert(db2Dialect.getJDBCType(BooleanType).map(_.databaseTypeDefinition).get == "BOOLEAN")
    assert(db2Dialect.getJDBCType(ShortType).map(_.databaseTypeDefinition).get == "SMALLINT")
    assert(db2Dialect.getJDBCType(ByteType).map(_.databaseTypeDefinition).get == "SMALLINT")
    // test db2 dialect mappings on read
    assert(db2Dialect.getCatalystType(java.sql.Types.REAL, "REAL", 1, null) == Option(FloatType))
    assert(db2Dialect.getCatalystType(java.sql.Types.OTHER, "DECFLOAT", 1, null) ==
      Option(DecimalType(38, 18)))
    assert(db2Dialect.getCatalystType(java.sql.Types.OTHER, "XML", 1, null) == Option(StringType))
    assert(db2Dialect.getCatalystType(java.sql.Types.OTHER, "TIMESTAMP WITH TIME ZONE", 1, null) ==
      Option(TimestampType))
  }

  test("MySQLDialect catalyst type mapping") {
    val mySqlDialect = JdbcDialects.get("jdbc:mysql")
    val metadata = new MetadataBuilder().putBoolean("isSigned", value = true)
    assert(mySqlDialect.getCatalystType(java.sql.Types.VARBINARY, "BIT", 2, metadata) ===
      Some(BinaryType))
    assert(metadata.build().contains("binarylong"))
    withSQLConf(SQLConf.LEGACY_MYSQL_BIT_ARRAY_MAPPING_ENABLED.key -> "true") {
      metadata.remove("binarylong")
      assert(mySqlDialect.getCatalystType(java.sql.Types.VARBINARY, "BIT", 2, metadata) ===
        Some(LongType))
      assert(metadata.build().contains("binarylong"))
    }
    assert(mySqlDialect.getCatalystType(java.sql.Types.VARBINARY, "BIT", 1, metadata) == None)
    assert(mySqlDialect.getCatalystType(java.sql.Types.TINYINT, "TINYINT", 1, metadata) ==
      Some(ByteType))
    assert(mySqlDialect.getCatalystType(java.sql.Types.REAL, "FLOAT", 1, metadata) ===
      Some(FloatType))
    assert(mySqlDialect.getCatalystType(java.sql.Types.FLOAT, "FLOAT", 1, metadata) ===
      Some(FloatType))
    metadata.putBoolean("isSigned", value = false)
    assert(mySqlDialect.getCatalystType(java.sql.Types.TINYINT, "TINYINT", 1, metadata) ===
      Some(ShortType))
    assert(mySqlDialect.getCatalystType(java.sql.Types.REAL, "FLOAT", 1, metadata) ===
      Some(DoubleType))
    assert(mySqlDialect.getCatalystType(java.sql.Types.FLOAT, "FLOAT", 1, metadata) ===
      Some(DoubleType))
    assert(mySqlDialect.getCatalystType(java.sql.Types.CHAR, "JSON", Int.MaxValue, metadata) ===
      Some(StringType))
    assert(mySqlDialect.getCatalystType(java.sql.Types.TIMESTAMP, "DATETIME", 1,
      metadata.putBoolean("isTimestampNTZ", false)) === Some(TimestampType))
    assert(mySqlDialect.getCatalystType(java.sql.Types.TIMESTAMP, "DATETIME", 1,
      metadata.putBoolean("isTimestampNTZ", true)) === Some(TimestampNTZType))
    withSQLConf(SQLConf.LEGACY_MYSQL_TIMESTAMPNTZ_MAPPING_ENABLED.key -> "true") {
      // in legacy mode, fallback to common mapping
      assert(mySqlDialect.getCatalystType(java.sql.Types.TIMESTAMP, "TIMESTAMP", 1,
        metadata.putBoolean("isTimestampNTZ", true)) === None)
      mySqlDialect.getJDBCType(TimestampNTZType).foreach { jdbcType =>
        assert(jdbcType.databaseTypeDefinition === "TIMESTAMP")
      }
    }
    withSQLConf(SQLConf.LEGACY_MYSQL_TIMESTAMPNTZ_MAPPING_ENABLED.key -> "false") {
      Seq(true, false).foreach(isTimestampNTZ => {
        assert(mySqlDialect.getCatalystType(java.sql.Types.TIMESTAMP, "TIMESTAMP", 1,
          metadata.putBoolean("isTimestampNTZ", isTimestampNTZ)) === Some(TimestampType))
      })
      mySqlDialect.getJDBCType(TimestampNTZType).foreach { jdbcType =>
        assert(jdbcType.databaseTypeDefinition === "DATETIME")
      }
    }
  }

  test("SPARK-35446: MySQLDialect type mapping of float") {
    val mySqlDialect = JdbcDialects.get("jdbc:mysql://127.0.0.1/db")
    assert(mySqlDialect.getJDBCType(FloatType).map(_.databaseTypeDefinition).get == "FLOAT")
  }

  test("MySQL blocks casts to double") {
    val dialect = MySQLDialect()
    val cast = new V2Cast(FieldReference("value"), IntegerType, DoubleType)

    assert(dialect.compileExpression(cast).isEmpty)
  }

  test("PostgresDialect type mapping") {
    val Postgres = JdbcDialects.get("jdbc:postgresql://127.0.0.1/db")
    val md = new MetadataBuilder().putLong("scale", 0).putBoolean("isTimestampNTZ", false)
    assert(Postgres.getCatalystType(java.sql.Types.OTHER, "json", 1, null) === Some(StringType))
    assert(Postgres.getCatalystType(java.sql.Types.OTHER, "jsonb", 1, null) === Some(StringType))
    assert(Postgres.getCatalystType(java.sql.Types.ARRAY, "_numeric", 0, md) ==
      Some(ArrayType(DecimalType.SYSTEM_DEFAULT)))
    assert(Postgres.getCatalystType(java.sql.Types.ARRAY, "_bpchar", 64, md) ==
      Some(ArrayType(CharType(64))))
    assert(Postgres.getCatalystType(java.sql.Types.CHAR, "char", 1, md) === Some(StringType))
    assert(Postgres.getCatalystType(java.sql.Types.CHAR, "bpchar", 5, md) === None)
    assert(Postgres.getCatalystType(java.sql.Types.ARRAY, "_char", 1, md) ==
      Some(ArrayType(StringType)))
    assert(Postgres.getJDBCType(FloatType).map(_.databaseTypeDefinition).get == "FLOAT4")
    assert(Postgres.getJDBCType(DoubleType).map(_.databaseTypeDefinition).get == "FLOAT8")
    assert(Postgres.getJDBCType(ByteType).map(_.databaseTypeDefinition).get == "SMALLINT")
  }

  test("DerbyDialect jdbc type mapping") {
    val derbyDialect = JdbcDialects.get("jdbc:derby:db")
    assert(derbyDialect.getJDBCType(StringType).map(_.databaseTypeDefinition).get == "CLOB")
    assert(derbyDialect.getJDBCType(ByteType).map(_.databaseTypeDefinition).get == "SMALLINT")
    assert(derbyDialect.getJDBCType(BooleanType).map(_.databaseTypeDefinition).get == "BOOLEAN")
  }

  test("SPARK-39604: DerbyDialect catalyst type mapping") {
    val derbyDialect = JdbcDialects.get("jdbc:derby:db")
    val metadata = new MetadataBuilder().putString("name", "test_column")
    assert(derbyDialect.getCatalystType(java.sql.Types.REAL, "real",
      0, metadata) == Some(FloatType))
  }

  test("OracleDialect classifies broken synonyms and invalid objects as not selectable") {
    val dialect = OracleDialect()
    val notSelectable = Seq(
      new SQLException("ORA-00980: synonym translation is no longer valid", "42000", 980),
      new SQLException(
        "ORA-04044: procedure, function, package, or type is not allowed here", "42000", 4044),
      new SQLException(
        "ORA-04063: view \"S.V\" has errors", "72000", 4063))
    notSelectable.foreach { e =>
      assert(dialect.isNotSelectableObjectException(e), e.getMessage)
      assert(!dialect.isObjectNotFoundException(e), e.getMessage)
    }

    // Missing objects and genuine syntax errors are not classified as not selectable.
    val tableNotFound = new SQLException("ORA-00942: table or view does not exist", "42000", 942)
    assert(!dialect.isNotSelectableObjectException(tableNotFound))
    assert(dialect.isObjectNotFoundException(tableNotFound))
    val syntaxError = new SQLException("ORA-00900: invalid SQL statement", "42000", 900)
    assert(!dialect.isNotSelectableObjectException(syntaxError))
    assert(dialect.isSyntaxErrorBestEffort(syntaxError))
  }

  private def resolveTableWithError(
      jdbcUrl: String,
      error: SQLException,
      ident: Option[Identifier]): SparkException = {
    val conn = mock(classOf[Connection])
    when(conn.prepareStatement(anyString())).thenThrow(error)
    val options = new JDBCOptions(Map("url" -> jdbcUrl, "dbtable" -> "restricted.t"))
    intercept[SparkException] {
      JDBCRDD.resolveTable(options, conn, ident, Some("pg"))
    }
  }

  test("SPARK-61982: Postgres permission denied during schema resolution") {
    val error = new SQLException("ERROR: permission denied for table t.", "42501")
    Seq(None, Some(Identifier.of(Array("restricted"), "t"))).foreach { ident =>
      val e = resolveTableWithError("jdbc:postgresql://localhost/db", error, ident)
      checkError(
        exception = e,
        condition = "JDBC_EXTERNAL_ENGINE_PERMISSION_ERROR.DURING_OUTPUT_SCHEMA_RESOLUTION",
        sqlState = "42501",
        parameters = Map(
          "jdbcQuery" -> "SELECT * FROM restricted.t WHERE 1=0",
          "externalEngineSqlState" -> "42501",
          "externalEngineError" -> "ERROR: permission denied for table t"))
      assert(e.getCause eq error)
    }
  }

  test("SPARK-61982: permission error through an aggregated Postgres dialect") {
    // AggregatedDialect inherits the base isObjectNotFoundException, which matches any 42xxx.
    val customDialect = new JdbcDialect {
      override def canHandle(url: String): Boolean = url.startsWith("jdbc:postgresql")
    }
    JdbcDialects.registerDialect(customDialect)
    try {
      val error = new SQLException("ERROR: permission denied for table t", "42501")
      val e = resolveTableWithError(
        "jdbc:postgresql://localhost/db", error, Some(Identifier.of(Array("restricted"), "t")))
      checkError(
        exception = e,
        condition = "JDBC_EXTERNAL_ENGINE_PERMISSION_ERROR.DURING_OUTPUT_SCHEMA_RESOLUTION",
        sqlState = "42501",
        parameters = Map(
          "jdbcQuery" -> "SELECT * FROM restricted.t WHERE 1=0",
          "externalEngineSqlState" -> "42501",
          "externalEngineError" -> "ERROR: permission denied for table t"))
    } finally {
      JdbcDialects.unregisterDialect(customDialect)
    }
  }

  test("SPARK-61982: H2 keeps its syntax-error classification for SQLSTATE 42501") {
    val error = new SQLException("Not enough rights for object", "42501")
    checkError(
      exception = resolveTableWithError(url, error, None),
      condition = "JDBC_EXTERNAL_ENGINE_SYNTAX_ERROR.DURING_OUTPUT_SCHEMA_RESOLUTION",
      sqlState = "42000",
      parameters = Map(
        "jdbcQuery" -> "SELECT * FROM restricted.t WHERE 1=0",
        "externalEngineSqlState" -> "42501",
        "externalEngineError" -> "Not enough rights for object"))
  }

  test("OracleDialect jdbc type mapping") {
    val oracleDialect = JdbcDialects.get("jdbc:oracle")
    val metadata = new MetadataBuilder().putString("name", "test_column").putLong("scale", -127)
    // Bare NUMBER (precision=0) uses DEFAULT_SCALE (18) by default
    assert(oracleDialect.getCatalystType(java.sql.Types.NUMERIC, "numeric", 0, null) ==
      Some(DecimalType(DecimalType.MAX_PRECISION, DecimalType.DEFAULT_SCALE)))
    // FLOAT (scale=-127) also uses DEFAULT_SCALE
    assert(oracleDialect.getCatalystType(java.sql.Types.NUMERIC, "float", 1, metadata) ==
      Some(DecimalType(DecimalType.MAX_PRECISION, DecimalType.DEFAULT_SCALE)))
    // Explicit precision/scale columns are NOT affected (falls through to None)
    assert(oracleDialect.getCatalystType(java.sql.Types.NUMERIC, "numeric", 10, null) == None)
    assert(oracleDialect.getCatalystType(OracleDialect.BINARY_FLOAT, "BINARY_FLOAT", 0, null) ==
      Some(FloatType))
    assert(oracleDialect.getCatalystType(OracleDialect.BINARY_DOUBLE, "BINARY_DOUBLE", 0, null) ==
      Some(DoubleType))
    assert(oracleDialect.getCatalystType(OracleDialect.TIMESTAMP_TZ, "TIMESTAMP", 0, null) ==
      Some(TimestampType))
    assert(oracleDialect.getCatalystType(OracleDialect.TIMESTAMP_LTZ, "TIMESTAMP", 0, null) ==
      Some(TimestampType))
  }

  test("SPARK-57925: Oracle bare NUMBER legacy config restores scale=10") {
    val oracleDialect = JdbcDialects.get("jdbc:oracle")
    val metadata = new MetadataBuilder().putString("name", "test_column").putLong("scale", -127)
    withSQLConf(SQLConf.LEGACY_ORACLE_NUMBER_MAPPING_ENABLED.key -> "true") {
      assert(oracleDialect.getCatalystType(java.sql.Types.NUMERIC, "numeric", 0, null) ==
        Some(DecimalType(DecimalType.MAX_PRECISION, 10)))
      assert(oracleDialect.getCatalystType(java.sql.Types.NUMERIC, "float", 1, metadata) ==
        Some(DecimalType(DecimalType.MAX_PRECISION, 10)))
    }
  }

  test("SPARK-57925: Oracle bare NUMBER boundary - fraction preserved, large int overflows") {
    val oracleDialect = JdbcDialects.get("jdbc:oracle")
    val result = oracleDialect.getCatalystType(java.sql.Types.NUMERIC, "numeric", 0, null)
    assert(result == Some(DecimalType(DecimalType.MAX_PRECISION, DecimalType.DEFAULT_SCALE)))
    val p = DecimalType.MAX_PRECISION
    val newScale = DecimalType.DEFAULT_SCALE // 18
    val oldScale = 10

    // High-precision fraction: 18 fractional digits (14 significant).
    // New Decimal(38,18) preserves it; old Decimal(38,10) would truncate to 10 digits.
    val highPrecFraction = new java.math.BigDecimal("0.000012345678912345")
    val preserved = Decimal(highPrecFraction, p, newScale)
    assert(preserved.toBigDecimal.scale == newScale)
    assert(preserved.toString == "0.000012345678912345")

    // Large integer: 23 digits.
    // Old Decimal(38,10) fits (28 integer digits);
    // new Decimal(38,18) overflows (20 integer digits).
    val largeInt = new java.math.BigDecimal("12345678901234567890123")
    // Old mapping: fits
    val legacyDecimal = Decimal(largeInt, p, oldScale)
    assert(legacyDecimal.toString.startsWith("12345678901234567890123"))
    // New mapping: overflows
    val ex = intercept[SparkArithmeticException] {
      Decimal(largeInt, p, newScale)
    }
    assert(ex.getCondition == "NUMERIC_VALUE_OUT_OF_RANGE.WITH_ROUND_ATTEMPT")

    // Legacy config restores 28 integer digits via type mapping
    withSQLConf(SQLConf.LEGACY_ORACLE_NUMBER_MAPPING_ENABLED.key -> "true") {
      val legacyResult = oracleDialect.getCatalystType(
        java.sql.Types.NUMERIC, "numeric", 0, null)
      val legacyDt = legacyResult.get.asInstanceOf[DecimalType]
      assert(legacyDt.precision - legacyDt.scale == 28,
        "legacy integer range should be 28 digits")
    }
  }

  test("SPARK-58876: Oracle NTZ wall-clock follows the legacy flag, even wrapped") {
    val custom = new JdbcDialect {
      override def canHandle(url: String): Boolean = url.startsWith("jdbc:oracle")
    }
    val dialects = Seq[JdbcDialect](
      OracleDialect(),
      new AggregatedDialect(List(custom, OracleDialect())),
      new AggregatedDialect(List(OracleDialect(), custom)))
    withSQLConf(SQLConf.LEGACY_ORACLE_TIMESTAMP_NTZ_MAPPING_ENABLED.key -> "false") {
      dialects.foreach(d => assert(d.timestampNTZAsWallClock, s"dialect=$d"))
    }
    withSQLConf(SQLConf.LEGACY_ORACLE_TIMESTAMP_NTZ_MAPPING_ENABLED.key -> "true") {
      dialects.foreach(d => assert(!d.timestampNTZAsWallClock, s"dialect=$d"))
    }
    // Dialects that don't opt in keep the java.sql.Timestamp conversion.
    assert(!NoopDialect.timestampNTZAsWallClock)
    assert(!new AggregatedDialect(List(custom, NoopDialect)).timestampNTZAsWallClock)
  }

  test("SPARK-58876: Oracle NTZ mapping, preferTimestampNTZ and zonelessTimestampAsNTZ") {
    def resolve(preferTimestampNTZ: Boolean, zoneless: Option[Boolean]): StructField = {
      val rsmd = mock(classOf[java.sql.ResultSetMetaData])
      when(rsmd.getColumnCount).thenReturn(1)
      when(rsmd.getColumnLabel(anyInt())).thenReturn("T")
      when(rsmd.getColumnType(anyInt())).thenReturn(java.sql.Types.TIMESTAMP)
      when(rsmd.getColumnTypeName(anyInt())).thenReturn("TIMESTAMP")
      when(rsmd.getPrecision(anyInt())).thenReturn(0)
      when(rsmd.getScale(anyInt())).thenReturn(0)
      when(rsmd.isSigned(anyInt())).thenReturn(false)
      when(rsmd.isNullable(anyInt())).thenReturn(java.sql.ResultSetMetaData.columnNullable)
      val rs = mock(classOf[ResultSet])
      when(rs.getMetaData).thenReturn(rsmd)
      val options = new JDBCOptions("jdbc:oracle:thin:@//host:1521/db", "t",
        Map("preferTimestampNTZ" -> preferTimestampNTZ.toString) ++
          zoneless.map("zonelessTimestampAsNTZ" -> _.toString))
      JdbcUtils.getSchema(mock(classOf[Connection]), rs, OracleDialect(), options).fields.head
    }

    // zonelessTimestampAsNTZ, defaulting to !legacy, maps to NTZ regardless of preferTimestampNTZ;
    // otherwise the shared mapping honors preferTimestampNTZ.
    for {
      legacy <- Seq(true, false)
      prefer <- Seq(true, false)
      zoneless <- Seq(None, Some(true), Some(false))
    } {
      withSQLConf(SQLConf.LEGACY_ORACLE_TIMESTAMP_NTZ_MAPPING_ENABLED.key -> legacy.toString) {
        val field = resolve(prefer, zoneless)
        val expectedType =
          if (zoneless.getOrElse(!legacy) || prefer) TimestampNTZType else TimestampType
        val hint = s"legacy=$legacy prefer=$prefer zoneless=$zoneless"
        assert(field.dataType === expectedType, hint)
      }
    }
  }

  test("SPARK-58876: Oracle NTZ reads wall-clock via frozen options after a flag flip") {
    val schema = new StructType().add("t", TimestampNTZType, nullable = true)
    val options = withSQLConf(
        SQLConf.LEGACY_ORACLE_TIMESTAMP_NTZ_MAPPING_ENABLED.key -> "false") {
      new JDBCOptions("jdbc:oracle:thin:@//host:1521/db", "t", Map.empty[String, String])
    }
    val ldt = LocalDateTime.of(1991, 11, 9, 0, 0, 0)
    withSQLConf(SQLConf.LEGACY_ORACLE_TIMESTAMP_NTZ_MAPPING_ENABLED.key -> "true") {
      val rs = mock(classOf[ResultSet])
      when(rs.next()).thenReturn(true, false)
      when(rs.getObject(1, classOf[java.time.LocalDateTime])).thenReturn(ldt)
      val rows = JdbcUtils.resultSetToSparkInternalRows(
        rs, OracleDialect(), schema, new InputMetrics, options = Some(options)).toArray
      assert(rows.length === 1)
      assert(rows.head.getLong(0) === DateTimeUtils.localDateTimeToMicros(ldt))
    }
  }

  test("SPARK-58876: Oracle NTZ writes pick the setter from the snapshotted options") {
    val ldt = LocalDateTime.of(1991, 11, 9, 0, 0, 0)
    val schema = new StructType().add("t", TimestampNTZType, nullable = true)
    for {
      legacy <- Seq(true, false)
      wallClock <- Seq(None, Some(true), Some(false))
    } {
      val options = withSQLConf(
          SQLConf.LEGACY_ORACLE_TIMESTAMP_NTZ_MAPPING_ENABLED.key -> legacy.toString) {
        new JDBCOptions("jdbc:oracle:thin:@//host:1521/db", "t",
          wallClock.map("timestampNTZAsWallClock" -> _.toString).toMap)
      }
      val stmt = mock(classOf[java.sql.PreparedStatement])
      val conn = mock(classOf[Connection])
      when(conn.prepareStatement(anyString())).thenReturn(stmt)
      val dialect = new JdbcDialect {
        override def canHandle(url: String): Boolean = false
        override def createConnectionFactory(options: JDBCOptions): Int => Connection = _ => conn
      }
      TaskContext.setTaskContext(TaskContext.empty())
      try {
        JdbcUtils.savePartition("t", Iterator(Row(ldt)), schema, "INSERT INTO t VALUES (?)",
          batchSize = 1, dialect, Connection.TRANSACTION_NONE, options)
      } finally {
        TaskContext.unset()
      }
      if (wallClock.getOrElse(!legacy)) {
        verify(stmt).setObject(1, ldt)
        verify(stmt, never()).setTimestamp(anyInt(), any())
      } else {
        verify(stmt).setTimestamp(1, dialect.convertTimestampNTZToJavaTimestamp(ldt))
        verify(stmt, never()).setObject(anyInt(), any())
      }
    }
  }

  test("SPARK-59273: read CHAR/VARCHAR values and arrays") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val charArray = mock(classOf[java.sql.Array])
      when(charArray.getArray).thenReturn(Array[AnyRef]("c", "dd"))
      val varcharArray = mock(classOf[java.sql.Array])
      when(varcharArray.getArray).thenReturn(Array[AnyRef]("e", "ff"))
      val rs = mock(classOf[ResultSet])
      when(rs.next()).thenReturn(true, false)
      when(rs.getString(1)).thenReturn("a  ")
      when(rs.getString(2)).thenReturn("bb")
      when(rs.getArray(3)).thenReturn(charArray)
      when(rs.getArray(4)).thenReturn(varcharArray)
      val schema = StructType(Seq(
        StructField("c", CharType(3)),
        StructField("v", VarcharType(3)),
        StructField("ca", ArrayType(CharType(2))),
        StructField("va", ArrayType(VarcharType(2)))))

      val rows = JdbcUtils.resultSetToSparkInternalRows(
        rs, NoopDialect, schema, new InputMetrics, options = None).toArray
      assert(rows.length === 1)
      assert(rows.head.getUTF8String(0).toString === "a  ")
      assert(rows.head.getUTF8String(1).toString === "bb")
      assert(rows.head.getArray(2).toObjectArray(CharType(2)).map(_.toString).toSeq ===
        Seq("c", "dd"))
      assert(rows.head.getArray(3).toObjectArray(VarcharType(2)).map(_.toString).toSeq ===
        Seq("e", "ff"))
    }
  }

  test("SPARK-59273: first-class modes take precedence in JDBC schema inference") {
    Seq(
      SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key,
      SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key).foreach { firstClassConfig =>
      withSQLConf(
          firstClassConfig -> "true",
          SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "true") {
        val df = spark.read.format("jdbc")
          .option("url", urlWithUserAndPass)
          .option("dbtable", "TEST.STRTYPES")
          .load()

        assert(df.schema("B").dataType === VarcharType(20))
        assert(df.schema("D").dataType === CharType(20))
        checkAnswer(df.select("B", "D"), Row("Sensitive", "Twenty-byte CHAR    "))
      }
    }
  }

  test("SPARK-59273: write CHAR/VARCHAR values") {
    withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val tableName = "char_varchar_write"
      sql("SELECT CAST('a' AS CHAR(3)) AS c, CAST('bb' AS VARCHAR(3)) AS v")
        .write.format("jdbc")
        .mode("overwrite")
        .option("url", urlWithUserAndPass)
        .option("dbtable", tableName)
        .save()

      val rs = conn.createStatement().executeQuery(s"""SELECT "c", "v" FROM $tableName""")
      assert(rs.next())
      assert(rs.getString(1) === "a  ")
      assert(rs.getString(2) === "bb")
      rs.close()
    }
  }

  test("SPARK-58876: Oracle compileValue renders a LocalDateTime as a JDBC timestamp literal") {
    // Filters on an NTZ-mapped Oracle column push down a LocalDateTime; it must become a valid
    // Oracle literal rather than LocalDateTime.toString.
    val oracleDialect = JdbcDialects.get("jdbc:oracle")
    assert(oracleDialect.compileValue(LocalDateTime.of(2018, 7, 6, 6, 0, 0)) ===
      "{ts '2018-07-06 06:00:00.0'}")
  }

  test("SPARK-58876: Oracle TIMESTAMP(7-9) resolves to nanosecond NTZ under the nanos preview") {
    // scale/preferTimestampNanos reach the dialect only as metadata getSchema stamps, so resolve a
    // mocked Oracle TIMESTAMP column via getSchema for each (scale, option, preview) combination.
    def resolve(scale: Int, preferNanos: Boolean, nanosEnabled: Boolean): StructField = {
      val rsmd = mock(classOf[java.sql.ResultSetMetaData])
      when(rsmd.getColumnCount).thenReturn(1)
      when(rsmd.getColumnLabel(anyInt())).thenReturn("T")
      when(rsmd.getColumnType(anyInt())).thenReturn(java.sql.Types.TIMESTAMP)
      when(rsmd.getColumnTypeName(anyInt())).thenReturn("TIMESTAMP")
      when(rsmd.getPrecision(anyInt())).thenReturn(0)
      when(rsmd.getScale(anyInt())).thenReturn(scale)
      when(rsmd.isSigned(anyInt())).thenReturn(false)
      when(rsmd.isNullable(anyInt())).thenReturn(java.sql.ResultSetMetaData.columnNullable)
      val rs = mock(classOf[ResultSet])
      when(rs.getMetaData).thenReturn(rsmd)
      withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> nanosEnabled.toString) {
        val options = new JDBCOptions("jdbc:oracle:thin:@//host:1521/db", "t",
          Map("preferTimestampNanos" -> preferNanos.toString))
        JdbcUtils.getSchema(mock(classOf[Connection]), rs, OracleDialect(), options).fields.head
      }
    }
    // Sub-microsecond scales (7-9) widen to the nanosecond NTZ type only when both the read option
    // and the preview are on; every coarser scale and either flag off stays microsecond NTZ.
    (TimestampNTZNanosType.MIN_PRECISION to TimestampNTZNanosType.MAX_PRECISION).foreach { s =>
      val f = resolve(s, preferNanos = true, nanosEnabled = true)
      assert(f.dataType === TimestampNTZNanosType(s), s"scale=$s")
    }
    Seq(
      resolve(6, preferNanos = true, nanosEnabled = true),
      resolve(9, preferNanos = false, nanosEnabled = true),
      resolve(9, preferNanos = true, nanosEnabled = false)).foreach { f =>
      assert(f.dataType === TimestampNTZType)
    }
  }

  test("SPARK-42469: OracleDialect Limit query test") {
    // JDBC url is a required option but is not used in this test.
    val options = new JDBCOptions(Map("url" -> "jdbc:h2://host:port", "dbtable" -> "test"))
    assert(
      OracleDialect()
        .getJdbcSQLQueryBuilder(options)
        .withColumns(Array("a", "b"))
        .withLimit(123)
        .build()
        .trim() ==
      "SELECT tab.* FROM (SELECT a,b FROM test    ) tab WHERE rownum <= 123")
  }

  test("SPARK-56504: JdbcSQLQueryBuilder preserves table sample in pushed join sides") {
    // JDBC url is a required option but is not used in this test.
    val options = new JDBCOptions(Map("url" -> "jdbc:h2://host:port", "dbtable" -> "test"))
    val dialect = JdbcDialects.get("jdbc:h2://host:port")
    val left = dialect
      .getJdbcSQLQueryBuilder(options)
      .withColumns(Array("a"))
      .withTableSampleClause("TABLESAMPLE SYSTEM (50)")
    val right = dialect
      .getJdbcSQLQueryBuilder(options)
      .withColumns(Array("b"))
      .withTableSampleClause("TABLESAMPLE BERNOULLI (25)")

    val query = dialect
      .getJdbcSQLQueryBuilder(options)
      .withJoin(left, right, "L", "R", Array("a", "b"), "INNER JOIN", "L.a = R.b")
      .build()
      .replaceAll("\\s+", " ")

    assert(query.contains("SELECT a FROM test TABLESAMPLE SYSTEM (50)"))
    assert(query.contains("SELECT b FROM test TABLESAMPLE BERNOULLI (25)"))
    assert(query.contains("INNER JOIN"))
    assert(query.contains("ON L.a = R.b"))
  }

  test("MsSqlServerDialect jdbc type mapping") {
    val msSqlServerDialect = JdbcDialects.get("jdbc:sqlserver")
    assert(msSqlServerDialect.getJDBCType(TimestampType).map(_.databaseTypeDefinition).get ==
      "DATETIME")
    assert(msSqlServerDialect.getJDBCType(StringType).map(_.databaseTypeDefinition).get ==
      "NVARCHAR(MAX)")
    assert(msSqlServerDialect.getJDBCType(BooleanType).map(_.databaseTypeDefinition).get ==
      "BIT")
    assert(msSqlServerDialect.getJDBCType(BinaryType).map(_.databaseTypeDefinition).get ==
      "VARBINARY(MAX)")
    Seq(true, false).foreach { flag =>
      withSQLConf(SQLConf.LEGACY_MSSQLSERVER_NUMERIC_MAPPING_ENABLED.key -> s"$flag") {
        if (SQLConf.get.legacyMsSqlServerNumericMappingEnabled) {
          assert(msSqlServerDialect.getJDBCType(ShortType).map(_.databaseTypeDefinition).isEmpty)
        } else {
          assert(msSqlServerDialect.getJDBCType(ShortType).map(_.databaseTypeDefinition).get ==
            "SMALLINT")
        }
      }
    }
  }

  test("SPARK-28152: MsSqlServerDialect catalyst type mapping") {
    val msSqlServerDialect = JdbcDialects.get("jdbc:sqlserver")
    val metadata = new MetadataBuilder().putLong("scale", 1)

    Seq(true, false).foreach { flag =>
      withSQLConf(SQLConf.LEGACY_MSSQLSERVER_NUMERIC_MAPPING_ENABLED.key -> s"$flag") {
        if (SQLConf.get.legacyMsSqlServerNumericMappingEnabled) {
          assert(msSqlServerDialect.getCatalystType(java.sql.Types.SMALLINT, "SMALLINT", 1,
            metadata).isEmpty)
          assert(msSqlServerDialect.getCatalystType(java.sql.Types.REAL, "REAL", 1,
            metadata).isEmpty)
        } else {
          assert(msSqlServerDialect.getCatalystType(java.sql.Types.SMALLINT, "SMALLINT", 1,
            metadata).get == ShortType)
          assert(msSqlServerDialect.getCatalystType(java.sql.Types.REAL, "REAL", 1,
            metadata).get == FloatType)
        }
      }
    }
  }

  test("MsSqlServerDialect maps native JSON JDBC type to StringType") {
    val msSqlServerDialect = JdbcDialects.get("jdbc:sqlserver")
    val metadata = new MetadataBuilder()
    assert(msSqlServerDialect.getCatalystType(
      MsSqlServerDialect.JSON, "json", 0, metadata).get == StringType)
    assert(msSqlServerDialect.getCatalystType(
      java.sql.Types.OTHER, "json", 0, metadata).isEmpty)
  }

  test("SPARK-42469: MsSqlServerDialect Limit query test") {
    // JDBC url is a required option but is not used in this test.
    val options = new JDBCOptions(Map("url" -> "jdbc:h2://host:port", "dbtable" -> "test"))
    assert(
      MsSqlServerDialect()
        .getJdbcSQLQueryBuilder(options)
        .withColumns(Array("a", "b"))
        .withLimit(123)
        .build()
        .trim() ==
      "SELECT TOP (123) a,b FROM test")
  }

  test("SPARK-42534: DB2Dialect Limit query test") {
    // JDBC url is a required option but is not used in this test.
    val options = new JDBCOptions(Map("url" -> "jdbc:db2://host:port", "dbtable" -> "test"))
    assert(
      DB2Dialect()
        .getJdbcSQLQueryBuilder(options)
        .withColumns(Array("a", "b"))
        .withLimit(123)
        .build()
        .trim() ==
      "SELECT a,b FROM test     FETCH FIRST 123 ROWS ONLY")
  }

  test("table exists query by jdbc dialect") {
    val MySQL = JdbcDialects.get("jdbc:mysql://127.0.0.1/db")
    val Postgres = JdbcDialects.get("jdbc:postgresql://127.0.0.1/db")
    val db2 = JdbcDialects.get("jdbc:db2://127.0.0.1/db")
    val h2 = JdbcDialects.get(url)
    val derby = JdbcDialects.get("jdbc:derby:db")
    val table = "weblogs"
    val defaultQuery = s"SELECT 1 FROM $table WHERE 1=0"
    assert(MySQL.getTableExistsQuery(table) == defaultQuery)
    assert(Postgres.getTableExistsQuery(table) == defaultQuery)
    assert(db2.getTableExistsQuery(table) == defaultQuery)
    assert(h2.getTableExistsQuery(table) == defaultQuery)
    assert(derby.getTableExistsQuery(table) == defaultQuery)
  }

  test("truncate table query by jdbc dialect") {
    val mysql = JdbcDialects.get("jdbc:mysql://127.0.0.1/db")
    val postgres = JdbcDialects.get("jdbc:postgresql://127.0.0.1/db")
    val db2 = JdbcDialects.get("jdbc:db2://127.0.0.1/db")
    val h2 = JdbcDialects.get(url)
    val derby = JdbcDialects.get("jdbc:derby:db")
    val oracle = JdbcDialects.get("jdbc:oracle://127.0.0.1/db")
    val teradata = JdbcDialects.get("jdbc:teradata://127.0.0.1/db")

    val table = "weblogs"
    val defaultQuery = s"TRUNCATE TABLE $table"
    val postgresQuery = s"TRUNCATE TABLE ONLY $table"
    val teradataQuery = s"DELETE FROM $table ALL"
    val db2Query = s"TRUNCATE TABLE $table IMMEDIATE"

    Seq(mysql, h2, derby).foreach{ dialect =>
      assert(dialect.getTruncateQuery(table, Some(true)) == defaultQuery)
    }

    assert(postgres.getTruncateQuery(table) == postgresQuery)
    assert(oracle.getTruncateQuery(table) == defaultQuery)
    assert(teradata.getTruncateQuery(table) == teradataQuery)
    assert(db2.getTruncateQuery(table) == db2Query)
  }

  test("SPARK-22880: Truncate table with CASCADE by jdbc dialect") {
    // cascade in a truncate should only be applied for databases that support this,
    // even if the parameter is passed.
    val mysql = JdbcDialects.get("jdbc:mysql://127.0.0.1/db")
    val postgres = JdbcDialects.get("jdbc:postgresql://127.0.0.1/db")
    val db2 = JdbcDialects.get("jdbc:db2://127.0.0.1/db")
    val h2 = JdbcDialects.get(url)
    val derby = JdbcDialects.get("jdbc:derby:db")
    val oracle = JdbcDialects.get("jdbc:oracle://127.0.0.1/db")
    val teradata = JdbcDialects.get("jdbc:teradata://127.0.0.1/db")

    val table = "weblogs"
    val defaultQuery = s"TRUNCATE TABLE $table"
    val postgresQuery = s"TRUNCATE TABLE ONLY $table CASCADE"
    val oracleQuery = s"TRUNCATE TABLE $table CASCADE"
    val teradataQuery = s"DELETE FROM $table ALL"
    val db2Query = s"TRUNCATE TABLE $table IMMEDIATE"

    Seq(mysql, h2, derby).foreach{ dialect =>
      assert(dialect.getTruncateQuery(table, Some(true)) == defaultQuery)
    }
    assert(postgres.getTruncateQuery(table, Some(true)) == postgresQuery)
    assert(oracle.getTruncateQuery(table, Some(true)) == oracleQuery)
    assert(teradata.getTruncateQuery(table, Some(true)) == teradataQuery)
    assert(db2.getTruncateQuery(table, Some(true)) == db2Query)
  }

  test("Test DataFrame.where for Date and Timestamp") {
    // Regression test for bug SPARK-11788
    val timestamp = java.sql.Timestamp.valueOf("2001-02-20 11:22:33.543543");
    val date = java.sql.Date.valueOf("1995-01-01")
    val jdbcDf = spark.read.jdbc(urlWithUserAndPass, "TEST.TIMETYPES", new Properties())
    val rows = jdbcDf.where($"B" > date && $"C" > timestamp).collect()
    assert(rows(0).getAs[java.sql.Date](1) === java.sql.Date.valueOf("1996-01-01"))
    assert(rows(0).getAs[java.sql.Timestamp](2)
      === java.sql.Timestamp.valueOf("2002-02-20 11:22:33.543543"))
  }

  test("SPARK-61543: Instant JDBC literals agree with Timestamp across time zones") {
    val instant = Instant.parse("2026-06-26T05:00:00.123456Z")
    val dialects = Seq(
      "jdbc:postgresql://localhost/test",
      "jdbc:h2:mem:test",
      "jdbc:mysql://localhost/test",
      "jdbc:derby:memory:test")
    for (jvmZone <- Seq(DateTimeTestUtils.UTC, DateTimeTestUtils.LA)) {
      DateTimeTestUtils.withDefaultTimeZone(jvmZone) {
        for (sessionZone <- Seq("UTC", "America/Chicago", "Asia/Tokyo")) {
          withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> sessionZone) {
            dialects.foreach { url =>
              val dialect = JdbcDialects.get(url)
              assert(dialect.compileValue(instant) ===
                dialect.compileValue(Timestamp.from(instant)),
                s"$url, JVM=$jvmZone, session=$sessionZone")
            }
          }
        }
      }
    }
  }

  test("SPARK-61543: JDBC timestamp pushdown is independent of the datetime API") {
    DateTimeTestUtils.withDefaultTimeZone(DateTimeTestUtils.UTC) {
      val testUrl = "jdbc:h2:mem:instant_timezone"
      val connection = DriverManager.getConnection(testUrl)
      try {
        val statement = connection.createStatement()
        try {
          statement.execute("SET TIME ZONE 'UTC'")
          statement.execute("CREATE TABLE events (id INT, ts TIMESTAMP WITH TIME ZONE)")
          statement.execute(
            """INSERT INTO events VALUES
              |(1, TIMESTAMP WITH TIME ZONE '2026-06-26 00:00:00+00:00'),
              |(2, TIMESTAMP WITH TIME ZONE '2026-06-26 04:00:00+00:00'),
              |(3, TIMESTAMP WITH TIME ZONE '2026-06-26 05:30:00+00:00'),
              |(4, TIMESTAMP WITH TIME ZONE '2026-06-26 23:00:00+00:00'),
              |(5, TIMESTAMP WITH TIME ZONE '2026-06-27 04:59:00+00:00'),
              |(6, TIMESTAMP WITH TIME ZONE '2026-06-27 05:00:00+00:00')""".stripMargin)
        } finally {
          statement.close()
        }
        val start = Instant.parse("2026-06-26T05:00:00Z")
        val end = Instant.parse("2026-06-27T05:00:00Z")
        for {
          java8Api <- Seq(false, true)
          pushDown <- Seq(false, true)
        } {
          withSQLConf(
            SQLConf.DATETIME_JAVA8API_ENABLED.key -> java8Api.toString,
            SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Chicago") {
            val input = spark.read.format("jdbc")
              .option("url", testUrl)
              .option("dbtable", "events")
              .option("sessionInitStatement", "SET TIME ZONE 'UTC'")
              .option("pushDownPredicate", pushDown.toString)
              .load()
            withClue(s"java8Api=$java8Api, pushDown=$pushDown") {
              checkAnswer(
                input.where($"TS" >= lit(start) && $"TS" < lit(end)).select("ID"),
                Seq(Row(3), Row(4), Row(5)))
            }
          }
        }
      } finally {
        connection.close()
      }
    }
  }

  test("SPARK-33867: Test DataFrame.where for LocalDate and Instant") {
    // Test for SPARK-33867
    val timestamp = Instant.parse("2001-02-20T11:22:33.543543Z")
    val date = LocalDate.parse("1995-01-01")
    withSQLConf(SQLConf.DATETIME_JAVA8API_ENABLED.key -> "true") {
      val jdbcDf = spark.read.jdbc(urlWithUserAndPass, "TEST.TIMETYPES", new Properties())
      val rows = jdbcDf.where($"B" > date && $"C" > timestamp).collect()
      assert(rows(0).getAs[LocalDate](1) === LocalDate.parse("1996-01-01"))
      // 8 hour difference since saved time was America/Los_Angeles and Instant is GMT
      assert(rows(0).getAs[Instant](2) === Instant.parse("2002-02-20T19:22:33.543543Z"))
    }
  }

  test("SPARK-61543: compileValue formats an Instant in the JVM time zone") {
    val instant = Instant.parse("2026-06-26T05:00:00Z")
    // The suite's JVM zone is America/Los_Angeles; the session zone must differ from it.
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Chicago") {
      // No trailing ".0": Teradata TIMESTAMP(0) columns reject it.
      Seq("jdbc:", "jdbc:postgresql:", "jdbc:mysql:", "jdbc:db2:", "jdbc:h2:", "jdbc:derby:",
          "jdbc:teradata:").foreach { url =>
        assert(JdbcDialects.get(url).compileValue(instant) === "'2026-06-25 22:00:00'", url)
      }
      assert(JdbcDialects.get("jdbc:oracle:").compileValue(instant) ===
        "{ts '2026-06-25 22:00:00'}")
      val nanosInstant = Instant.parse("2026-06-26T05:00:00.123456789Z")
      assert(JdbcDialects.get("jdbc:").compileValue(nanosInstant) ===
        "'2026-06-25 22:00:00.123456789'")
      assert(JdbcDialects.get("jdbc:oracle:").compileValue(nanosInstant) ===
        "{ts '2026-06-25 22:00:00.123456789'}")
      // SQL Server keeps the session zone: datetimeoffset reads zoneless text as UTC.
      assert(JdbcDialects.get("jdbc:sqlserver:").compileValue(instant) ===
        "'2026-06-26 00:00:00'")
      withSQLConf(SQLConf.LEGACY_JDBC_SESSION_ZONE_TIMESTAMP_LITERAL.key -> "true") {
        assert(JdbcDialects.get("jdbc:").compileValue(instant) === "'2026-06-26 00:00:00'")
        assert(JdbcDialects.get("jdbc:oracle:").compileValue(instant) === instant)
      }
    }
  }

  test("SPARK-61543: pushed timestamp filters match Spark's own evaluation") {
    val conn = java.sql.DriverManager.getConnection(urlWithUserAndPass)
    try {
      conn.createStatement().execute(
        "CREATE TABLE TEST.TS_FILTER (ID INT, TS TIMESTAMP, TSTZ TIMESTAMP WITH TIME ZONE)")
      Seq("2026-06-25 20:00:00", "2026-06-26 02:00:00", "2026-06-26 05:00:00",
          "2026-06-26 12:00:00", "2026-06-26 20:00:00", "2026-06-26 23:00:00",
          "2026-06-27 03:00:00", "2026-06-27 05:00:00").zipWithIndex.foreach { case (ts, id) =>
        conn.createStatement().execute(s"INSERT INTO TEST.TS_FILTER VALUES " +
          s"($id, TIMESTAMP '$ts', TIMESTAMP WITH TIME ZONE '$ts+00:00')")
      }
      // H2 keeps the JVM zone it saw first (America/Los_Angeles), so only the session zone varies.
      for (sessionTz <- Seq("UTC", "America/Chicago"); java8Api <- Seq(true, false);
           col <- Seq("TS", "TSTZ")) {
        withSQLConf(
            SQLConf.SESSION_LOCAL_TIMEZONE.key -> sessionTz,
            SQLConf.DATETIME_JAVA8API_ENABLED.key -> java8Api.toString) {
          val filter = s"$col >= DATE '2026-06-26' AND $col < DATE '2026-06-27'"
          def read(pushDown: Boolean): DataFrame =
            spark.read.option("pushDownPredicate", pushDown.toString)
              .jdbc(urlWithUserAndPass, "TEST.TS_FILTER", new Properties())
              .where(filter).select("ID")
          val pushed = checkPushdown(read(pushDown = true))
          val expected = read(pushDown = false)
          assert(expected.queryExecution.executedPlan.exists(_.isInstanceOf[FilterExec]))
          withClue(s"session=$sessionTz java8API=$java8Api col=$col") {
            checkAnswer(pushed, expected)
          }
        }
      }
    } finally {
      conn.createStatement().execute("DROP TABLE IF EXISTS TEST.TS_FILTER")
      conn.close()
    }
  }

  test("test credentials in the properties are not in plan output") {
    val df = sql("SELECT * FROM parts")
    val explain = ExplainCommand(df.queryExecution.logical, ExtendedMode)
    spark.sessionState.executePlan(explain).executedPlan.executeCollect().foreach {
      r => assert(!List("testPass", "testUser").exists(r.toString.contains))
    }
    // test the JdbcRelation toString output
    df.queryExecution.analyzed.collect {
      case r: LogicalRelation =>
        assert(r.relation.toString == "JDBCRelation(TEST.PEOPLE) [numPartitions=3]")
    }
  }

  test("test credentials in the connection url are not in the plan output") {
    val df = spark.read.jdbc(urlWithUserAndPass, "TEST.PEOPLE", new Properties())
    val explain = ExplainCommand(df.queryExecution.logical, ExtendedMode)
    spark.sessionState.executePlan(explain).executedPlan.executeCollect().foreach {
      r => assert(!List("testPass", "testUser").exists(r.toString.contains))
    }
  }

  test("hide credentials in create and describe a persistent/temp table") {
    val password = "testPass"
    val tableName = "tab1"
    Seq("TABLE", "TEMPORARY VIEW").foreach { tableType =>
      withTable(tableName) {
        val df = sql(
          s"""
             |CREATE $tableType $tableName
             |USING org.apache.spark.sql.jdbc
             |OPTIONS (
             | url '$urlWithUserAndPass',
             | dbtable 'TEST.PEOPLE',
             | user 'testUser',
             | password '$password')
           """.stripMargin)

        val explain = ExplainCommand(df.queryExecution.logical, ExtendedMode)
        spark.sessionState.executePlan(explain).executedPlan.executeCollect().foreach { r =>
          assert(!r.toString.contains(password))
        }

        sql(s"DESC FORMATTED $tableName").collect().foreach { r =>
          assert(!r.toString().contains(password))
        }
      }
    }
  }

  test("Hide credentials in show create table") {
    val userName = "testUser"
    val password = "testPass"
    val tableName = "tab1"
    val dbTable = "TEST.PEOPLE"
    withTable(tableName) {
      sql(
        s"""
           |CREATE TABLE $tableName
           |USING org.apache.spark.sql.jdbc
           |OPTIONS (
           | url '$urlWithUserAndPass',
           | dbtable '$dbTable',
           | user '$userName',
           | password '$password')
         """.stripMargin)

      val show = ShowCreateTableCommand(TableIdentifier(tableName), ShowCreateTable.getoutputAttrs)
      spark.sessionState.executePlan(show).executedPlan.executeCollectPublic().foreach { r =>
        assert(!r.toString.contains(password))
        assert(r.toString.contains(dbTable))
        assert(r.toString.contains(userName))
      }

      sql(s"SHOW CREATE TABLE $tableName").collect().foreach { r =>
        assert(!r.toString.contains(password))
        assert(r.toString.contains(dbTable))
        assert(r.toString.contains(userName))
      }

      withSQLConf(SQLConf.SQL_OPTIONS_REDACTION_PATTERN.key -> "(?i)dbtable|user") {
        spark.sessionState.executePlan(show).executedPlan.executeCollectPublic().foreach { r =>
          assert(!r.toString.contains(password))
          assert(!r.toString.contains(dbTable))
          assert(!r.toString.contains(userName))
        }
      }
    }
  }

  test("Replace CatalogUtils.maskCredentials with SQLConf.get.redactOptions") {
    val password = "testPass"
    val tableName = "tab1"
    withTable(tableName) {
      sql(
        s"""
           |CREATE TABLE $tableName
           |USING org.apache.spark.sql.jdbc
           |OPTIONS (
           | url '$urlWithUserAndPass',
           | dbtable 'TEST.PEOPLE',
           | user 'testUser',
           | password '$password')
         """.stripMargin)

      val storageProps = sql(s"DESC FORMATTED $tableName")
        .filter("col_name = 'Storage Properties'")
        .select("data_type").collect()
      assert(storageProps.length === 1)
      storageProps.foreach { r =>
        assert(r.getString(0).contains(s"url=${Utils.REDACTION_REPLACEMENT_TEXT}"))
        assert(r.getString(0).contains(s"password=${Utils.REDACTION_REPLACEMENT_TEXT}"))
      }

      val information = sql(s"SHOW TABLE EXTENDED LIKE '$tableName'")
        .select("information").collect()
      assert(information.length === 1)
      information.foreach { r =>
        assert(r.getString(0).contains(s"url=${Utils.REDACTION_REPLACEMENT_TEXT}"))
        assert(r.getString(0).contains(s"password=${Utils.REDACTION_REPLACEMENT_TEXT}"))
      }

      val createTabStmt = sql(s"SHOW CREATE TABLE $tableName")
        .select("createtab_stmt").collect()
      assert(createTabStmt.length === 1)
      createTabStmt.foreach { r =>
        assert(r.getString(0).contains(s"'url' = '${Utils.REDACTION_REPLACEMENT_TEXT}'"))
        assert(r.getString(0).contains(s"'password' = '${Utils.REDACTION_REPLACEMENT_TEXT}'"))
      }
    }
  }

  test("SPARK 12941: The data type mapping for StringType to Oracle") {
    val oracleDialect = JdbcDialects.get("jdbc:oracle://127.0.0.1/db")
    assert(oracleDialect.getJDBCType(StringType).
      map(_.databaseTypeDefinition).get == "VARCHAR2(255)")
  }

  test("SPARK-16625: General data types to be mapped to Oracle") {

    def getJdbcType(dialect: JdbcDialect, dt: DataType): String = {
      dialect.getJDBCType(dt).orElse(JdbcUtils.getCommonJDBCType(dt)).
        map(_.databaseTypeDefinition).get
    }

    val oracleDialect = JdbcDialects.get("jdbc:oracle://127.0.0.1/db")
    assert(getJdbcType(oracleDialect, BooleanType) == "NUMBER(1)")
    assert(getJdbcType(oracleDialect, IntegerType) == "NUMBER(10)")
    assert(getJdbcType(oracleDialect, LongType) == "NUMBER(19)")
    assert(getJdbcType(oracleDialect, FloatType) == "NUMBER(19, 4)")
    assert(getJdbcType(oracleDialect, DoubleType) == "NUMBER(19, 4)")
    assert(getJdbcType(oracleDialect, ByteType) == "NUMBER(3)")
    assert(getJdbcType(oracleDialect, ShortType) == "NUMBER(5)")
    assert(getJdbcType(oracleDialect, StringType) == "VARCHAR2(255)")
    assert(getJdbcType(oracleDialect, VarcharType(100)) == "VARCHAR2(100)")
    assert(getJdbcType(oracleDialect, BinaryType) == "BLOB")
    assert(getJdbcType(oracleDialect, DateType) == "DATE")
    assert(getJdbcType(oracleDialect, TimestampType) == "TIMESTAMP WITH LOCAL TIME ZONE")
    withSQLConf(SQLConf.LEGACY_ORACLE_TIMESTAMP_MAPPING_ENABLED.key -> "true") {
      assert(getJdbcType(oracleDialect, TimestampType) == "TIMESTAMP")
    }
    assert(getJdbcType(oracleDialect, TimestampNTZType) == "TIMESTAMP")
  }

  test("SPARK-60479: dialects compile CHAR_READ_SIDE_PADDING") {
    val pad = new GeneralScalarExpression(CharVarcharUtils.V2_CHAR_READ_SIDE_PADDING,
      Array[V2Expression](
        FieldReference("flag"),
        LiteralValue(5, IntegerType),
        LiteralValue(UTF8String.fromString(" "), StringType)))
    val eq = new Predicate("=",
      Array[V2Expression](pad, LiteralValue(UTF8String.fromString("Y    "), StringType)))
    val rpad = new GeneralScalarExpression("RPAD",
      Array[V2Expression](
        FieldReference("flag"),
        LiteralValue(5, IntegerType),
        LiteralValue(UTF8String.fromString(" "), StringType)))
    val rpadEq = new Predicate("=",
      Array[V2Expression](rpad, LiteralValue(UTF8String.fromString("Y    "), StringType)))

    Seq(
      "jdbc:h2:mem:testdb0",
      "jdbc:postgresql://127.0.0.1/db",
      "jdbc:sqlserver://127.0.0.1/db",
      "jdbc:oracle://127.0.0.1/db").foreach { url =>
      assert(
        JdbcDialects.get(url).compileExpression(eq).get === """("flag") = 'Y    '""", url)
    }
    Seq(
      "jdbc:mysql://127.0.0.1/db",
      "jdbc:db2://127.0.0.1/db",
      "jdbc:derby:memory:db").foreach { url =>
      assert(JdbcDialects.get(url).compileExpression(eq).isEmpty, url)
    }

    val h2 = JdbcDialects.get("jdbc:h2:mem:testdb0")
    assert(h2.compileExpression(rpadEq).get === """(RPAD("flag", 5, ' ')) = 'Y    '""")

    val oracle = JdbcDialects.get("jdbc:oracle://127.0.0.1/db")
    assert(oracle.compileExpression(rpadEq).isEmpty)

    val y = LiteralValue(UTF8String.fromString("Y    "), StringType)
    val n = LiteralValue(UTF8String.fromString("N    "), StringType)
    val inSmall = new Predicate("IN", Array[V2Expression](pad, y, n))
    assert(oracle.compileExpression(inSmall).get === """"flag" IN ('Y    ', 'N    ')""")
    val notIn = new Predicate("NOT", Array[V2Expression](inSmall))
    assert(oracle.compileExpression(notIn).get === """NOT ("flag" IN ('Y    ', 'N    '))""")

    val many = (1 to 1001).map { i =>
      LiteralValue(UTF8String.fromString(f"$i%05d"), StringType)
    }
    val inLarge = new Predicate("IN", (pad +: many).toArray[V2Expression])
    val largeSql = oracle.compileExpression(inLarge).get
    assert(largeSql.startsWith("(") && largeSql.endsWith(")"))
    assert(largeSql.contains(" OR "))
    assert(" IN \\(".r.findAllMatchIn(largeSql).length === 2)
    many.foreach { lit =>
      assert(largeSql.contains(lit.value.toString))
    }

    val leftoverEq = new Predicate("=",
      Array[V2Expression](pad, LiteralValue(UTF8String.fromString("Y    "), StringType)))
    val isNull = new Predicate("IS_NULL", Array[V2Expression](FieldReference("flag")))
    val caseWhen = new GeneralScalarExpression("CASE_WHEN",
      Array[V2Expression](leftoverEq, LiteralValue(1, IntegerType)))
    val agg = new Aggregation(Array(new Sum(caseWhen, false)), Array.empty)
    val sort = SortValue(leftoverEq, SortDirection.ASCENDING, NullOrdering.NULLS_LAST)
    val options = new JDBCOptions("jdbc:derby:memory:db", "t", Map.empty[String, String])
    val builder = JDBCScanBuilder(spark, new StructType().add("flag", StringType), options)
    val logAppender = new LogAppender("compile V2")
    withLogAppender(logAppender, level = Some(Level.WARN)) {
      val leftover = builder.pushPredicates(Array(leftoverEq, isNull))
      assert(leftover.exists(_.name() == "="))
      assert(!leftover.exists(_.name() == "IS_NULL"))
      assert(builder.pushedPredicates().exists(_.name() == "IS_NULL"))
      assert(!builder.pushAggregation(agg))
      assert(!builder.pushTopN(Array(sort), 1))
    }
    assert(!logAppender.loggingEvents.exists { ev =>
      ev.getMessage.getFormattedMessage.contains("Error occurs while compiling V2 expression")
    })
  }

  test("Oracle TRUNC pushdown should map Spark format strings to Oracle format") {
    val oracleDialect = JdbcDialects.get("jdbc:oracle://127.0.0.1/db")
    val dateRef = FieldReference("d")

    // LiteralValue for StringType must use UTF8String (Spark's internal string type)
    // to match what V2ExpressionBuilder produces in the real pushdown path.
    def truncExpr(fmt: String): GeneralScalarExpression = new GeneralScalarExpression("TRUNC",
      Array[V2Expression](dateRef, LiteralValue(UTF8String.fromString(fmt), StringType)))

    val monthSql = oracleDialect.compileExpression(truncExpr("MONTH")).get
    assert(monthSql.contains("'MM'"),
      s"trunc(d, 'MONTH') should produce Oracle 'MM', got: $monthSql")
    assert(!monthSql.contains("'IW'"),
      s"trunc(d, 'MONTH') should NOT produce 'IW', got: $monthSql")

    val weekSql = oracleDialect.compileExpression(truncExpr("WEEK")).get
    assert(weekSql.contains("'IW'"),
      s"trunc(d, 'WEEK') should produce Oracle 'IW', got: $weekSql")

    val yearSql = oracleDialect.compileExpression(truncExpr("YEAR")).get
    assert(yearSql.contains("'YYYY'"),
      s"trunc(d, 'YEAR') should produce Oracle 'YYYY', got: $yearSql")

    val quarterSql = oracleDialect.compileExpression(truncExpr("QUARTER")).get
    assert(quarterSql.contains("'Q'"),
      s"trunc(d, 'QUARTER') should produce Oracle 'Q', got: $quarterSql")

    // Case-insensitive: lowercase formats must also map correctly
    val weekLowerSql = oracleDialect.compileExpression(truncExpr("week")).get
    assert(weekLowerSql.contains("'IW'"),
      s"trunc(d, 'week') (lowercase) should produce Oracle 'IW', got: $weekLowerSql")

    // Unmapped formats should NOT be pushed down (compileExpression returns None)
    assert(oracleDialect.compileExpression(truncExpr("DAY")).isEmpty,
      "Unmapped format 'DAY' should not be pushed down (compileExpression should return None)")

    // Alias formats (MM, MON, YYYY, YY) should also map correctly
    val mmSql = oracleDialect.compileExpression(truncExpr("MM")).get
    assert(mmSql.contains("'MM'"), s"trunc(d, 'MM') should produce Oracle 'MM', got: $mmSql")
    val yySql = oracleDialect.compileExpression(truncExpr("YY")).get
    assert(yySql.contains("'YYYY'"), s"trunc(d, 'YY') should produce Oracle 'YYYY', got: $yySql")
  }

  private def assertEmptyQuery(sqlString: String): Unit = {
    assert(sql(sqlString).collect().isEmpty)
  }

  test("SPARK-15916: JDBC filter operator push down should respect operator precedence") {
    val TRUE = "NAME != 'non_exists'"
    val FALSE1 = "THEID > 1000000000"
    val FALSE2 = "THEID < -1000000000"

    assertEmptyQuery(s"SELECT * FROM foobar WHERE ($TRUE OR $FALSE1) AND $FALSE2")
    assertEmptyQuery(s"SELECT * FROM foobar WHERE $FALSE1 AND ($FALSE2 OR $TRUE)")

    // Tests JDBCPartition whereClause clause push down.
    withTempView("tempFrame") {
      val jdbcPartitionWhereClause = s"$FALSE1 OR $TRUE"
      val df = spark.read.jdbc(
        urlWithUserAndPass,
        "TEST.PEOPLE",
        predicates = Array[String](jdbcPartitionWhereClause),
        new Properties())

      df.createOrReplaceTempView("tempFrame")
      assertEmptyQuery(s"SELECT * FROM tempFrame where $FALSE2")
    }
  }

  test("SPARK-16387: Reserved SQL words are not escaped by JDBC writer") {
    val df = spark.createDataset(Seq("a", "b", "c")).toDF("order")
    val schema = JdbcUtils.schemaString(
      JdbcDialects.get("jdbc:mysql://localhost:3306/temp"),
      df.schema,
      df.sparkSession.sessionState.conf.caseSensitiveAnalysis)
    assert(schema.contains("`order` LONGTEXT"))
  }

  test("SPARK-18141: Predicates on quoted column names in the jdbc data source") {
    assert(sql("SELECT * FROM mixedCaseCols WHERE Id < 1").collect().length == 0)
    assert(sql("SELECT * FROM mixedCaseCols WHERE Id <= 1").collect().length == 1)
    assert(sql("SELECT * FROM mixedCaseCols WHERE Id > 1").collect().length == 2)
    assert(sql("SELECT * FROM mixedCaseCols WHERE Id >= 1").collect().length == 3)
    assert(sql("SELECT * FROM mixedCaseCols WHERE Id = 1").collect().length == 1)
    assert(sql("SELECT * FROM mixedCaseCols WHERE Id != 2").collect().length == 2)
    assert(sql("SELECT * FROM mixedCaseCols WHERE Id <=> 2").collect().length == 1)
    assert(sql("SELECT * FROM mixedCaseCols WHERE Name LIKE 'fr%'").collect().length == 1)
    assert(sql("SELECT * FROM mixedCaseCols WHERE Name LIKE '%ed'").collect().length == 1)
    assert(sql("SELECT * FROM mixedCaseCols WHERE Name LIKE '%re%'").collect().length == 1)
    assert(sql("SELECT * FROM mixedCaseCols WHERE Name IS NULL").collect().length == 1)
    assert(sql("SELECT * FROM mixedCaseCols WHERE Name IS NOT NULL").collect().length == 2)
    assert(sql("SELECT * FROM mixedCaseCols").filter($"Name".isin()).collect().length == 0)
    assert(sql("SELECT * FROM mixedCaseCols WHERE Name IN ('mary', 'fred')").collect().length == 2)
    assert(sql("SELECT * FROM mixedCaseCols WHERE Name NOT IN ('fred')").collect().length == 1)
    assert(sql("SELECT * FROM mixedCaseCols WHERE Id = 1 OR Name = 'mary'").collect().length == 2)
    assert(sql("SELECT * FROM mixedCaseCols WHERE Name = 'mary' AND Id = 2").collect().length == 1)
  }

  test("SPARK-18419: Fix `asConnectionProperties` to filter case-insensitively") {
    val parameters = Map(
      "url" -> "jdbc:mysql://localhost:3306/temp",
      "dbtable" -> "t1",
      "numPartitions" -> "10")
    assert(new JDBCOptions(parameters).asConnectionProperties.isEmpty)
    assert(new JDBCOptions(CaseInsensitiveMap(parameters)).asConnectionProperties.isEmpty)
  }

  test("SPARK-16848: jdbc API throws an exception for user specified schema") {
    val schema = StructType(Seq(
      StructField(
        "name",
        StringType,
        false,
        defaultMetadata(StringType, JdbcClientTypes.STRING)),
      StructField(
        "theid",
        IntegerType,
        false,
        defaultMetadata(IntegerType, JdbcClientTypes.INTEGER))
    ))
    val parts = Array[String]("THEID < 2", "THEID >= 2")
    checkError(
      exception = intercept[AnalysisException] {
        spark.read.schema(schema).jdbc(urlWithUserAndPass, "TEST.PEOPLE", parts, new Properties())
      },
      condition = "USER_SPECIFIED_SCHEMA_NOT_SUPPORTED",
      sqlState = "0A000",
      parameters = Map("operation" -> "jdbc"))

    checkError(
      exception = intercept[AnalysisException] {
        spark.read.schema(schema).jdbc(urlWithUserAndPass, "TEST.PEOPLE", new Properties())
      },
      condition = "USER_SPECIFIED_SCHEMA_NOT_SUPPORTED",
      sqlState = "0A000",
      parameters = Map("operation" -> "jdbc"))
  }

  test("jdbc API support custom schema") {
    val parts = Array[String]("THEID < 2", "THEID >= 2")
    val customSchema = "NAME VARCHAR(32), THEID INT"
    val props = new Properties()
    props.put("customSchema", customSchema)
    val df = spark.read.jdbc(urlWithUserAndPass, "TEST.PEOPLE", parts, props)
    assert(df.schema.size === 2)
    val structType = CatalystSqlParser.parseTableSchema(customSchema)
    val sparkToRemoteDataType: Map[DataType, String] = Map(
      IntegerType -> JdbcClientTypes.INTEGER,
      StringType -> JdbcClientTypes.STRING,
      VarcharType(32) -> JdbcClientTypes.STRING)
    val expectedSchema = new StructType(structType.map(
      f => StructField(
        f.name,
        f.dataType,
        f.nullable,
        defaultMetadata(f.dataType, sparkToRemoteDataType(f.dataType)))
    ).toArray)
    assert(df.schema === CharVarcharUtils.replaceCharVarcharWithStringInSchema(expectedSchema))
    assert(df.count() === 3)
  }

  test("jdbc API custom schema DDL-like strings.") {
    withTempView("people_view") {
      val customSchema = "NAME VARCHAR(32), THEID INT"
      sql(
        s"""
           |CREATE TEMPORARY VIEW people_view
           |USING org.apache.spark.sql.jdbc
           |OPTIONS (uRl '$url', DbTaBlE 'TEST.PEOPLE', User 'testUser', PassWord 'testPass',
           |customSchema '$customSchema')
        """.stripMargin.replaceAll("\n", " "))
      val df = sql("select * from people_view")
      assert(df.schema.length === 2)
      val sparkToRemoteDataType: Map[DataType, String] = Map(
        IntegerType -> JdbcClientTypes.INTEGER,
        StringType -> JdbcClientTypes.STRING,
        VarcharType(32) -> JdbcClientTypes.STRING)
      val expectedSchema = new StructType(CatalystSqlParser.parseTableSchema(customSchema)
        .map(f => StructField(
          f.name,
          f.dataType,
          f.nullable,
          defaultMetadata(f.dataType, sparkToRemoteDataType(f.dataType)))
        ).toArray)

      assert(df.schema === CharVarcharUtils.replaceCharVarcharWithStringInSchema(expectedSchema))
      assert(df.count() === 3)
    }
  }

  test("SPARK-48399: TeradataDialect jdbc data mapping") {
    val dialect = JdbcDialects.get("jdbc:teradata://127.0.0.1/db")
    assert(dialect.getJDBCType(StringType).map(_.databaseTypeDefinition).get == "VARCHAR(255)")
    assert(dialect.getJDBCType(BooleanType).map(_.databaseTypeDefinition).get == "CHAR(1)")
    assert(dialect.getJDBCType(ByteType).map(_.databaseTypeDefinition).get == "BYTEINT")
  }

  test("SPARK-38846: TeradataDialect catalyst type mapping") {
    val teradataDialect = JdbcDialects.get("jdbc:teradata")
    val metadata = new MetadataBuilder().putString("name", "test_column").putLong("scale", 0)
    // When Number(*)/Number is specified, default DecimalType should be returned
    val flexiblePrecision = 40
    assert(teradataDialect.getCatalystType(java.sql.Types.NUMERIC, "NUMBER",
      flexiblePrecision, metadata) == Some(DecimalType.SYSTEM_DEFAULT))
    val specifiedScale = 10
    val specifiedPrecision = 10
    metadata.putLong("scale", specifiedScale)
    // Both precision and scale is set explicitly
    assert(teradataDialect.getCatalystType(java.sql.Types.NUMERIC, "NUMBER",
      specifiedPrecision, metadata) == Some(DecimalType(specifiedPrecision, specifiedScale)))
    // When precision is not specified, MAX_PRECISION should be used
    assert(teradataDialect.getCatalystType(java.sql.Types.NUMERIC, "NUMBER",
      flexiblePrecision, metadata) == Some(DecimalType(DecimalType.MAX_PRECISION, specifiedScale)))
    // When precision and scale is set explicitly and scale is 0
    metadata.putLong("scale", 0)
    assert(teradataDialect.getCatalystType(java.sql.Types.NUMERIC, "NUMBER",
      specifiedPrecision, metadata) == Some(DecimalType(specifiedPrecision, 0)))
    // When MetadataBuilder is null, default DecimalType should be returned
    assert(teradataDialect.getCatalystType(java.sql.Types.NUMERIC, "NUMBER",
      specifiedPrecision, null) == Some(DecimalType.SYSTEM_DEFAULT))
  }

    test("Checking metrics correctness with JDBC") {
    val foobarCnt = spark.table("foobar").count()
    val res = InputOutputMetricsHelper.run(sql("SELECT * FROM foobar").toDF())
    assert(res === (foobarCnt, 0L, foobarCnt) :: Nil)
  }

  test("unsupported types") {
    checkError(
      exception = intercept[SparkSQLException] {
        spark.read.jdbc(urlWithUserAndPass, "TEST.ARRAY_TABLE", new Properties()).collect()
      },
      condition = "UNRECOGNIZED_SQL_TYPE",
      parameters = Map("typeName" -> "INTEGER ARRAY", "jdbcType" -> "ARRAY"))
  }


  test("SPARK-47394: Convert TIMESTAMP WITH TIME ZONE to TimestampType") {
    Seq(true, false).foreach { prefer =>
      val df = spark.read
        .option("preferTimestampNTZ", prefer)
        .jdbc(urlWithUserAndPass, "TEST.TIMEZONE", new Properties())
      val expected = sql("select timestamp'1999-01-08 04:05:06.543544-08:00'")
      checkAnswer(df, expected)
    }
  }

  test("SPARK-19318: Connection properties keys should be case-sensitive.") {
    def testJdbcOptions(options: JDBCOptions): Unit = {
      // Spark JDBC data source options are case-insensitive
      assert(options.tableOrQuery == "t1")
      // When we convert it to properties, it should be case-sensitive.
      assert(options.asProperties.size == 3)
      assert(options.asProperties.get("customkey") == null)
      assert(options.asProperties.get("customKey") == "a-value")
      assert(options.asConnectionProperties.size == 1)
      assert(options.asConnectionProperties.get("customkey") == null)
      assert(options.asConnectionProperties.get("customKey") == "a-value")
    }

    val parameters = Map("url" -> url, "dbTAblE" -> "t1", "customKey" -> "a-value")
    testJdbcOptions(new JDBCOptions(parameters))
    testJdbcOptions(new JDBCOptions(CaseInsensitiveMap(parameters)))
    // test add/remove key-value from the case-insensitive map
    var modifiedParameters =
      (CaseInsensitiveMap(Map.empty) ++ parameters).asInstanceOf[Map[String, String]]
    testJdbcOptions(new JDBCOptions(modifiedParameters))
    modifiedParameters -= "dbtable"
    assert(modifiedParameters.get("dbTAblE").isEmpty)
    modifiedParameters -= "customkey"
    assert(modifiedParameters.get("customKey").isEmpty)
    modifiedParameters += ("customKey" -> "a-value")
    modifiedParameters += ("dbTable" -> "t1")
    testJdbcOptions(new JDBCOptions(modifiedParameters))
    assert ((modifiedParameters -- parameters.keys).isEmpty)
  }

  test("SPARK-19318: jdbc data source options should be treated case-insensitive.") {
    val df = spark.read.format("jdbc")
      .option("Url", urlWithUserAndPass)
      .option("DbTaBle", "TEST.PEOPLE")
      .load()
    assert(df.count() == 3)

    withTempView("people_view") {
      sql(
        s"""
          |CREATE TEMPORARY VIEW people_view
          |USING org.apache.spark.sql.jdbc
          |OPTIONS (uRl '$url', DbTaBlE 'TEST.PEOPLE', User 'testUser', PassWord 'testPass')
        """.stripMargin.replaceAll("\n", " "))

      assert(sql("select * from people_view").count() == 3)
    }
  }

  test("SPARK-21519: option sessionInitStatement, run SQL to initialize the database session.") {
    val initSQL1 = "SET @MYTESTVAR 21519"
    val df1 = spark.read.format("jdbc")
      .option("url", urlWithUserAndPass)
      .option("dbtable", "(SELECT NVL(@MYTESTVAR, -1))")
      .option("sessionInitStatement", initSQL1)
      .load()
    assert(df1.collect() === Array(Row(21519)))

    val initSQL2 = "SET SCHEMA DUMMY"
    val df2 = spark.read.format("jdbc")
      .option("url", urlWithUserAndPass)
      .option("dbtable", "TEST.PEOPLE")
      .option("sessionInitStatement", initSQL2)
      .load()
    val e = intercept[SparkException] {df2.collect()}.getMessage
    assert(e.contains("""Schema "DUMMY" not found"""))

    sql(
      s"""
         |CREATE OR REPLACE TEMPORARY VIEW test_sessionInitStatement
         |USING org.apache.spark.sql.jdbc
         |OPTIONS (url '$urlWithUserAndPass',
         |dbtable '(SELECT NVL(@MYTESTVAR1, -1), NVL(@MYTESTVAR2, -1))',
         |sessionInitStatement 'SET @MYTESTVAR1 21519; SET @MYTESTVAR2 1234')
       """.stripMargin)

      val df3 = sql("SELECT * FROM test_sessionInitStatement")
      assert(df3.collect() === Array(Row(21519, 1234)))
    }

  test("jdbc data source shouldn't have unnecessary metadata in its schema") {
    var schema = StructType(Seq(
      StructField(
        "NAME",
        VarcharType(32),
        true,
        defaultMetadata(VarcharType(32), JdbcClientTypes.STRING)),
      StructField("THEID",
        IntegerType,
        true,
        defaultMetadata(IntegerType, JdbcClientTypes.INTEGER))))
    schema = CharVarcharUtils.replaceCharVarcharWithStringInSchema(schema)
    val df = spark.read.format("jdbc")
      .option("Url", urlWithUserAndPass)
      .option("DbTaBle", "TEST.PEOPLE")
      .load()
    assert(df.schema === schema)

    withTempView("people_view") {
      sql(
        s"""
          |CREATE TEMPORARY VIEW people_view
          |USING org.apache.spark.sql.jdbc
          |OPTIONS (uRl '$url', DbTaBlE 'TEST.PEOPLE', User 'testUser', PassWord 'testPass')
        """.stripMargin.replaceAll("\n", " "))

      assert(sql("select * from people_view").schema === schema)
    }
  }

  test("SPARK-23856 Spark jdbc setQueryTimeout option") {
    val numJoins = 100
    val longRunningQuery =
      s"SELECT t0.NAME AS c0, ${(1 to numJoins).map(i => s"t$i.NAME AS c$i").mkString(", ")} " +
        s"FROM test.people t0 ${(1 to numJoins).map(i => s"join test.people t$i").mkString(" ")}"
    val df = spark.read.format("jdbc")
      .option("Url", urlWithUserAndPass)
      .option("dbtable", s"($longRunningQuery)")
      .option("queryTimeout", 1)
      .load()
    val errMsg = intercept[SparkException] {
      df.collect()
    }.getMessage
    assert(errMsg.contains("Statement was canceled or the session timed out"))
  }

  test("SPARK-24327 verify and normalize a partition column based on a JDBC resolved schema") {
    def testJdbcPartitionColumn(partColName: String, expectedColumnName: String): Unit = {
      val df = spark.read.format("jdbc")
        .option("url", urlWithUserAndPass)
        .option("dbtable", "TEST.PARTITION")
        .option("partitionColumn", partColName)
        .option("lowerBound", 1)
        .option("upperBound", 4)
        .option("numPartitions", 3)
        .load()

      val quotedPrtColName = testH2Dialect.quoteIdentifier(expectedColumnName)
      df.logicalPlan match {
        case LogicalRelationWithTable(JDBCRelation(_, parts, _, _), _) =>
          val whereClauses = parts.map(_.asInstanceOf[JDBCPartition].whereClause).toSet
          assert(whereClauses === Set(
            s"$quotedPrtColName < 2 or $quotedPrtColName is null",
            s"$quotedPrtColName >= 2 AND $quotedPrtColName < 3",
            s"$quotedPrtColName >= 3"))
      }
    }

    testJdbcPartitionColumn("THEID", "THEID")
    testJdbcPartitionColumn("\"THEID\"", "THEID")
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      testJdbcPartitionColumn("ThEiD", "THEID")
    }
    testJdbcPartitionColumn("THE ID", "THE ID")

    def testIncorrectJdbcPartitionColumn(partColName: String): Unit = {
      val errMsg = intercept[AnalysisException] {
        testJdbcPartitionColumn(partColName, "THEID")
      }.getMessage
      assert(errMsg.contains(s"User-defined partition column $partColName not found " +
        "in the JDBC relation:"))
    }

    testIncorrectJdbcPartitionColumn("NoExistingColumn")
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      testIncorrectJdbcPartitionColumn(testH2Dialect.quoteIdentifier("ThEiD"))
    }
  }

  test("query JDBC option - negative tests") {
    val query = "SELECT * FROM  test.people WHERE theid = 1"
    // load path
    val e1 = intercept[RuntimeException] {
      val df = spark.read.format("jdbc")
        .option("Url", urlWithUserAndPass)
        .option("query", query)
        .option("dbtable", "test.people")
        .load()
    }.getMessage
    assert(e1.contains("Both 'dbtable' and 'query' can not be specified at the same time."))

    // jdbc api path
    val properties = new Properties()
    properties.setProperty(JDBCOptions.JDBC_QUERY_STRING, query)
    val e2 = intercept[RuntimeException] {
      spark.read.jdbc(urlWithUserAndPass, "TEST.PEOPLE", properties).collect()
    }.getMessage
    assert(e2.contains("Both 'dbtable' and 'query' can not be specified at the same time."))

    val e3 = intercept[RuntimeException] {
      sql(
        s"""
         |CREATE OR REPLACE TEMPORARY VIEW queryOption
         |USING org.apache.spark.sql.jdbc
         |OPTIONS (url '$url', query '$query', dbtable 'TEST.PEOPLE',
         |         user 'testUser', password 'testPass')
       """.stripMargin.replaceAll("\n", " "))
      }.getMessage
    assert(e3.contains("Both 'dbtable' and 'query' can not be specified at the same time."))

    val e4 = intercept[RuntimeException] {
      val df = spark.read.format("jdbc")
        .option("Url", urlWithUserAndPass)
        .option("query", "")
        .load()
    }.getMessage
    assert(e4.contains("Option `query` can not be empty."))

    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        spark.read.format("jdbc").option("Url", urlWithUserAndPass).load()
      },
      condition = "_LEGACY_ERROR_TEMP_2079",
      parameters = Map("jdbcTableName" -> "dbtable", "jdbcQueryString" -> "query"))

    // Option query and partitioncolumn are not allowed together.
    val expectedErrorMsg =
      s"""
         |Options 'query' and 'partitionColumn' can not be specified together.
         |Please define the query using `dbtable` option instead and make sure to qualify
         |the partition columns using the supplied subquery alias to resolve any ambiguity.
         |Example :
         |spark.read.format("jdbc")
         |  .option("url", jdbcUrl)
         |  .option("dbtable", "(select c1, c2 from t1) as subq")
         |  .option("partitionColumn", "c1")
         |  .option("lowerBound", "1")
         |  .option("upperBound", "100")
         |  .option("numPartitions", "3")
         |  .load()
     """.stripMargin
    val e5 = intercept[RuntimeException] {
      sql(
        s"""
           |CREATE OR REPLACE TEMPORARY VIEW queryOption
           |USING org.apache.spark.sql.jdbc
           |OPTIONS (url '$url', query '$query', user 'testUser', password 'testPass',
           |         partitionColumn 'THEID', lowerBound '1', upperBound '4', numPartitions '3')
       """.stripMargin.replaceAll("\n", " "))
    }.getMessage
    assert(e5.contains(expectedErrorMsg))
  }

  test("query JDBC option") {
    val query = "SELECT name, theid FROM  test.people WHERE theid = 1"
    // query option to pass on the query string.
    val df = spark.read.format("jdbc")
      .option("Url", urlWithUserAndPass)
      .option("query", query)
      .load()
    checkAnswer(
      df,
      Row("fred", 1) :: Nil)

    // query option in the create table path.
    sql(
      s"""
         |CREATE OR REPLACE TEMPORARY VIEW queryOption
         |USING org.apache.spark.sql.jdbc
         |OPTIONS (url '$url', query '$query', user 'testUser', password 'testPass')
       """.stripMargin.replaceAll("\n", " "))

    checkAnswer(
      sql("select name, theid from queryOption"),
      Row("fred", 1) :: Nil)
  }

  test("SPARK-22814 support date/timestamp types in partitionColumn") {
    val expectedResult = Seq(
      ("2018-07-06", "2018-07-06 05:50:00.0"),
      ("2018-07-06", "2018-07-06 08:10:08.0"),
      ("2018-07-08", "2018-07-08 13:32:01.0"),
      ("2018-07-12", "2018-07-12 09:51:15.0")
    ).map { case (date, timestamp) =>
      Row(Date.valueOf(date), Timestamp.valueOf(timestamp))
    }

    // DateType partition column
    val df1 = spark.read.format("jdbc")
      .option("url", urlWithUserAndPass)
      .option("dbtable", "TEST.DATETIME")
      .option("partitionColumn", "d")
      .option("lowerBound", "2018-07-06")
      .option("upperBound", "2018-07-20")
      .option("numPartitions", 3)
      .load()

    df1.logicalPlan match {
      case LogicalRelationWithTable(JDBCRelation(_, parts, _, _), _) =>
        val whereClauses = parts.map(_.asInstanceOf[JDBCPartition].whereClause).toSet
        assert(whereClauses === Set(
          """"D" < '2018-07-11' or "D" is null""",
          """"D" >= '2018-07-11' AND "D" < '2018-07-15'""",
          """"D" >= '2018-07-15'"""))
    }
    checkAnswer(df1, expectedResult)

    // TimestampType partition column
    val df2 = spark.read.format("jdbc")
      .option("url", urlWithUserAndPass)
      .option("dbtable", "TEST.DATETIME")
      .option("partitionColumn", "t")
      .option("lowerBound", "2018-07-04 03:30:00.0")
      .option("upperBound", "2018-07-27 14:11:05.0")
      .option("numPartitions", 2)
      .load()

    df2.logicalPlan match {
      case LogicalRelationWithTable(JDBCRelation(_, parts, _, _), _) =>
        val whereClauses = parts.map(_.asInstanceOf[JDBCPartition].whereClause).toSet
        assert(whereClauses === Set(
          """"T" < '2018-07-15 20:50:32.5' or "T" is null""",
          """"T" >= '2018-07-15 20:50:32.5'"""))
    }
    checkAnswer(df2, expectedResult)
  }

  test("support TimestampNTZType partition column end-to-end") {
    val tableName = "timestamp_ntz_partition_table"
    // Write a genuine TimestampNTZType column through Spark so it round-trips as a zoneless
    // wall-clock value (a raw JDBC TIMESTAMP column would pick up a JVM-time-zone shift on read).
    val df = Seq(
      "2018-07-06T05:50:00",
      "2018-07-06T08:10:08",
      "2018-07-08T13:32:01",
      "2018-07-12T09:51:15"
    ).map(LocalDateTime.parse).toDF("t")
    df.write.format("jdbc")
      .mode("overwrite")
      .option("url", urlWithUserAndPass)
      .option("dbtable", tableName)
      .save()

    // Bounds are zoneless, so both the generated predicates and the results must be identical
    // regardless of the JVM default time zone.
    DateTimeTestUtils.outstandingZoneIds.foreach { zoneId =>
      DateTimeTestUtils.withDefaultTimeZone(zoneId) {
        val readDf = spark.read.format("jdbc")
          .option("url", urlWithUserAndPass)
          .option("dbtable", tableName)
          .option("preferTimestampNTZ", true)
          .option("partitionColumn", "t")
          .option("lowerBound", "2018-07-04 03:30:00")
          .option("upperBound", "2018-07-27 14:11:05")
          .option("numPartitions", 2)
          .load()

        assert(readDf.schema("t").dataType === TimestampNTZType)

        readDf.logicalPlan match {
          case LogicalRelationWithTable(JDBCRelation(_, parts, _, _), _) =>
            val whereClauses = parts.map(_.asInstanceOf[JDBCPartition].whereClause).toSet
            assert(whereClauses === Set(
              """"t" < '2018-07-15 20:50:32.5' or "t" is null""",
              """"t" >= '2018-07-15 20:50:32.5'"""),
              s"NTZ partition predicates should be time-zone independent, but differed for " +
                s"zone=$zoneId")
        }
        checkAnswer(readDf, df)
      }
    }
  }

  test("throws an exception for unsupported partition column types") {
    val errMsg = intercept[AnalysisException] {
      spark.read.format("jdbc")
        .option("url", urlWithUserAndPass)
        .option("dbtable", "TEST.PEOPLE")
        .option("partitionColumn", "name")
        .option("lowerBound", "aaa")
        .option("upperBound", "zzz")
        .option("numPartitions", 2)
        .load()
    }.getMessage
    assert(errMsg.contains(
      "Partition column type should be numeric, date, or timestamp, but string found."))
  }

  test("SPARK-24288: Enable preventing predicate pushdown") {
    val table = "test.people"

    val df = spark.read.format("jdbc")
      .option("Url", urlWithUserAndPass)
      .option("dbTable", table)
      .option("pushDownPredicate", false)
      .load()
      .filter("theid = 1")
      .select("name", "theid")
    checkAnswer(
      checkNotPushdown(df),
      Row("fred", 1) :: Nil)

    // pushDownPredicate option in the create table path.
    sql(
      s"""
         |CREATE OR REPLACE TEMPORARY VIEW predicateOption
         |USING org.apache.spark.sql.jdbc
         |OPTIONS (url '$urlWithUserAndPass', dbTable '$table', pushDownPredicate 'false')
       """.stripMargin.replaceAll("\n", " "))
    checkAnswer(
      checkNotPushdown(sql("SELECT name, theid FROM predicateOption WHERE theid = 1")),
      Row("fred", 1) :: Nil)
  }

  test(
    "SPARK-36574: pushDownPredicate=false should prevent push down filters to JDBC data source") {
    val df = spark.read.format("jdbc")
      .option("Url", urlWithUserAndPass)
      .option("dbTable", "test.people")
    val df1 = df
      .option("pushDownPredicate", false)
      .load()
      .filter("theid = 1")
      .select("name", "theid")
    val df2 = df
      .option("pushDownPredicate", true)
      .load()
      .filter("theid = 1")
      .select("name", "theid")
    val df3 = df
      .load()
      .select("name", "theid")

    def getRowCount(df: DataFrame): Long = {
      val queryExecution = df.queryExecution
      val rawPlan = queryExecution.executedPlan.collect {
        case p: DataSourceScanExec => p
      } match {
        case Seq(p) => p
        case _ => fail(s"More than one PhysicalRDD found\n$queryExecution")
      }
      rawPlan.execute().count()
    }

    assert(getRowCount(df1) == df3.count())
    assert(getRowCount(df2) < df3.count())
  }

  test("SPARK-26383 throw FAILED_JDBC.CONNECTION if wrong kind of driver to the given url") {
    val url = "jdbc:mysql://localhost/db"
    checkError(
      exception = intercept[AnalysisException] {
        val opts = Map(
          "url" -> url,
          "dbtable" -> "table",
          "driver" -> "org.postgresql.Driver"
        )
        spark.read.format("jdbc").options(opts).load()
      },
      condition = "FAILED_JDBC.CONNECTION",
      // getRedactUrl() keeps only the "jdbc:<subprotocol>:" prefix and redacts the rest.
      parameters = Map("url" -> s"jdbc:mysql:${Utils.REDACTION_REPLACEMENT_TEXT}")
    )
  }

  test("support casting patterns for lower/upper bounds of TimestampType") {
    DateTimeTestUtils.outstandingTimezonesIds.foreach { timeZone =>
      withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> timeZone) {
        Seq(
          ("1972-07-04 03:30:00", "1972-07-15 20:50:32.5", "1972-07-27 14:11:05"),
          ("2019-01-20 12:00:00.502", "2019-01-20 12:00:00.751", "2019-01-20 12:00:01.000"),
          ("2019-01-20T00:00:00.123456", "2019-01-20 00:05:00.123456",
            "2019-01-20T00:10:00.123456"),
          ("1500-01-20T00:00:00.123456", "1500-01-20 00:05:00.123456", "1500-01-20T00:10:00.123456")
        ).foreach { case (lower, middle, upper) =>
          val df = spark.read.format("jdbc")
            .option("url", urlWithUserAndPass)
            .option("dbtable", "TEST.DATETIME")
            .option("partitionColumn", "t")
            .option("lowerBound", lower)
            .option("upperBound", upper)
            .option("numPartitions", 2)
            .load()

          df.logicalPlan match {
            case lr: LogicalRelation if lr.relation.isInstanceOf[JDBCRelation] =>
              val jdbcRelation = lr.relation.asInstanceOf[JDBCRelation]
              val whereClauses = jdbcRelation.parts.map(_.asInstanceOf[JDBCPartition].whereClause)
              assert(whereClauses.toSet === Set(
                s""""T" < '$middle' or "T" is null""",
                s""""T" >= '$middle'"""))
          }
        }
      }
    }
  }

  test("Add exception when isolationLevel is Illegal") {
    val e = intercept[IllegalArgumentException] {
      spark.read.format("jdbc")
        .option("Url", urlWithUserAndPass)
        .option("dbTable", "test.people")
        .option("isolationLevel", "test")
        .load()
    }.getMessage
    assert(e.contains(
      "Invalid value `test` for parameter `isolationLevel`. This can be " +
      "`NONE`, `READ_UNCOMMITTED`, `READ_COMMITTED`, `REPEATABLE_READ` or `SERIALIZABLE`."))
  }

  test("SPARK-28552: Case-insensitive database URLs in JdbcDialect") {
    assert(JdbcDialects.get("jdbc:mysql://localhost/db") === MySQLDialect())
    assert(JdbcDialects.get("jdbc:MySQL://localhost/db") === MySQLDialect())
    assert(JdbcDialects.get("jdbc:postgresql://localhost/db") === PostgresDialect())
    assert(JdbcDialects.get("jdbc:postGresql://localhost/db") === PostgresDialect())
    assert(JdbcDialects.get("jdbc:db2://localhost/db") === DB2Dialect())
    assert(JdbcDialects.get("jdbc:DB2://localhost/db") === DB2Dialect())
    assert(JdbcDialects.get("jdbc:sqlserver://localhost/db") === MsSqlServerDialect())
    assert(JdbcDialects.get("jdbc:sqlServer://localhost/db") === MsSqlServerDialect())
    assert(JdbcDialects.get("jdbc:derby://localhost/db") === DerbyDialect())
    assert(JdbcDialects.get("jdbc:derBy://localhost/db") === DerbyDialect())
    assert(JdbcDialects.get("jdbc:oracle://localhost/db") === OracleDialect())
    assert(JdbcDialects.get("jdbc:Oracle://localhost/db") === OracleDialect())
    assert(JdbcDialects.get("jdbc:teradata://localhost/db") === TeradataDialect())
    assert(JdbcDialects.get("jdbc:Teradata://localhost/db") === TeradataDialect())
  }

  test("SQLContext.jdbc (deprecated)") {
    val sqlContext = spark.sqlContext
    var jdbcDF = sqlContext.jdbc(urlWithUserAndPass, "TEST.PEOPLE")
    checkAnswer(jdbcDF, Row("fred", 1) :: Row("mary", 2) :: Row ("joe 'foo' \"bar\"", 3) :: Nil)

    jdbcDF = sqlContext.jdbc(urlWithUserAndPass, "TEST.PEOPLE", "THEID", 0, 4, 3)
    checkNumPartitions(jdbcDF, 3)
    checkAnswer(jdbcDF, Row("fred", 1) :: Row("mary", 2) :: Row ("joe 'foo' \"bar\"", 3) :: Nil)

    val parts = Array[String]("THEID = 2")
    jdbcDF = sqlContext.jdbc(urlWithUserAndPass, "TEST.PEOPLE", parts)
    checkAnswer(jdbcDF, Row("mary", 2) :: Nil)
  }

  test("SPARK-32364: JDBCOption constructor") {
    val extraOptions = CaseInsensitiveMap[String](Map("UrL" -> "url1", "dBTable" -> "table1"))
    val connectionProperties = new Properties()
    connectionProperties.put("url", "url2")
    connectionProperties.put("dbtable", "table2")

    // connection property should override the options in extraOptions
    val params = extraOptions ++ connectionProperties.asScala
    assert(params.size == 2)
    assert(params.get("uRl").contains("url2"))
    assert(params.get("DbtaBle").contains("table2"))

    // JDBCOptions constructor parameter should overwrite the existing conf
    val options = new JDBCOptions(url, "table3", params)
    assert(options.asProperties.size == 2)
    assert(options.asProperties.get("url") == url)
    assert(options.asProperties.get("dbtable") == "table3")
  }

  test("SPARK-34379: Map JDBC RowID to StringType rather than LongType") {
    val mockRsmd = mock(classOf[java.sql.ResultSetMetaData])
    when(mockRsmd.getColumnCount).thenReturn(1)
    when(mockRsmd.getColumnLabel(anyInt())).thenReturn("rowid")
    when(mockRsmd.getColumnType(anyInt())).thenReturn(java.sql.Types.ROWID)
    when(mockRsmd.getColumnTypeName(anyInt())).thenReturn("rowid")
    when(mockRsmd.getPrecision(anyInt())).thenReturn(0)
    when(mockRsmd.getScale(anyInt())).thenReturn(0)
    when(mockRsmd.isSigned(anyInt())).thenReturn(false)
    when(mockRsmd.isNullable(anyInt())).thenReturn(java.sql.ResultSetMetaData.columnNoNulls)

    val mockConn = mock(classOf[java.sql.Connection])
    val mockRs = mock(classOf[java.sql.ResultSet])
    when(mockRs.getMetaData).thenReturn(mockRsmd)

    val mockDialect = mock(classOf[JdbcDialect])
    when(mockDialect.getCatalystType(anyInt(), anyString(), anyInt(), any[MetadataBuilder]))
      .thenReturn(None)

    val options = new JDBCOptions(url, "t", Map.empty[String, String])
    val schema = JdbcUtils.getSchema(mockConn, mockRs, mockDialect, options)
    val fields = schema.fields
    assert(fields.length === 1)
    assert(fields(0).dataType === StringType)
  }

  test("SPARK-39339: Handle TimestampNTZType null values") {
    val tableName = "timestamp_ntz_null_table"

    val df = Seq(null.asInstanceOf[LocalDateTime]).toDF("col1")

    df.write.format("jdbc")
      .option("url", urlWithUserAndPass)
      .option("dbtable", tableName).save()

    val readDf = spark.read.format("jdbc")
      .option("url", urlWithUserAndPass)
      .option("dbtable", tableName)

    val timestampTypes = Seq(
      SQLConf.TimestampTypes.TIMESTAMP_NTZ.toString,
      SQLConf.TimestampTypes.TIMESTAMP_LTZ.toString)

    timestampTypes.foreach { timestampType =>
      val inferTimestampNTZ = timestampType == SQLConf.TimestampTypes.TIMESTAMP_NTZ.toString
      val tsType = if (inferTimestampNTZ) {
        TimestampNTZType
      } else {
        TimestampType
      }
      val res = readDf.option("preferTimestampNTZ", inferTimestampNTZ).load()
      checkAnswer(res, Seq(Row(null)))
      assert(res.schema.fields.head.dataType == tsType)
      withSQLConf(SQLConf.TIMESTAMP_TYPE.key -> timestampType) {
        val res2 = readDf.load()
        checkAnswer(res2, Seq(Row(null)))
        assert(res2.schema.fields.head.dataType == tsType)
      }
    }
  }

  test("SPARK-39339: TimestampNTZType with different local time zones") {
    val tableName = "timestamp_ntz_diff_tz_support_table"

    DateTimeTestUtils.outstandingZoneIds.foreach { zoneId =>
      DateTimeTestUtils.withDefaultTimeZone(zoneId) {
        Seq(
          "1972-07-04 03:30:00",
          "2019-01-20 12:00:00.502",
          "2019-01-20T00:00:00.123456",
          "1500-01-20T00:00:00.123456"
        ).foreach { case datetime =>
          val df = spark.sql(s"select timestamp_ntz '$datetime'")
          df.write.format("jdbc")
            .mode("overwrite")
            .option("url", urlWithUserAndPass)
            .option("dbtable", tableName)
            .save()
          val zoneId = DateTimeTestUtils.outstandingZoneIds(
          Random.nextInt(DateTimeTestUtils.outstandingZoneIds.length))
          DateTimeTestUtils.withDefaultTimeZone(zoneId) {
            // Infer TimestmapNTZ column with data source option
            val res = spark.read.format("jdbc")
              .option("preferTimestampNTZ", "true")
              .option("url", urlWithUserAndPass)
              .option("dbtable", tableName)
              .load()
            checkAnswer(res, df)

            withSQLConf(
              SQLConf.TIMESTAMP_TYPE.key -> SQLConf.TimestampTypes.TIMESTAMP_NTZ.toString) {
              val res2 = spark.read.format("jdbc")
                .option("url", urlWithUserAndPass)
                .option("dbtable", tableName)
                .load()
              checkAnswer(res2, df)
            }
          }
        }
      }
    }
  }

  test("SPARK-41990: Filter with composite name") {
    val df = sql("SELECT * FROM composite_name WHERE `last name` = 'smith'")
    assert(df.collect().toSet === Set(Row("smith", 1)))
  }

  test("SPARK-44866: SnowflakeDialect BOOLEAN type mapping") {
    val snowflakeDialect = JdbcDialects.get("jdbc:snowflake://account.snowflakecomputing.com")
    assert(snowflakeDialect.getJDBCType(BooleanType).map(_.databaseTypeDefinition).get == "BOOLEAN")
  }

  test("SPARK-45139: DatabricksDialect url handling") {
    assert(JdbcDialects.get("jdbc:databricks://account.cloud.databricks.com") ===
      DatabricksDialect())
  }

  test("SPARK-45139: DatabricksDialect catalyst type mapping") {
    val databricksDialect = JdbcDialects.get("jdbc:databricks://account.cloud.databricks.com")
    assert(databricksDialect
      .getCatalystType(java.sql.Types.TINYINT, "", 1, null) == Some(ByteType))
    assert(databricksDialect
      .getCatalystType(java.sql.Types.SMALLINT, "", 1, null) == Some(ShortType))
    assert(databricksDialect
      .getCatalystType(java.sql.Types.REAL, "", 1, null) == Some(FloatType))
  }

  test("SPARK-45139: DatabricksDialect JDBC type mapping") {
    val databricksDialect = JdbcDialects.get("jdbc:databricks://account.cloud.databricks.com")
    assert(databricksDialect
      .getJDBCType(BooleanType).map(_.databaseTypeDefinition).get == "BOOLEAN")
    assert(databricksDialect
      .getJDBCType(DoubleType).map(_.databaseTypeDefinition).get == "DOUBLE")
    assert(databricksDialect
      .getJDBCType(StringType).map(_.databaseTypeDefinition).get == "STRING")
    assert(databricksDialect
      .getJDBCType(BinaryType).map(_.databaseTypeDefinition).get == "BINARY")
  }

  test("SPARK-58193: DatabricksDialect syntax error detection") {
    val dialect = DatabricksDialect()
    assert(dialect.isSyntaxErrorBestEffort(
      new SQLException("[parse_syntax_error] Syntax error at or near 'SQL'", "07000")))
    assert(!dialect.isSyntaxErrorBestEffort(new SQLException("Connection reset", "08001")))
  }

  test("SPARK-45425: Mapped TINYINT to ShortType for MsSqlServerDialect") {
    val msSqlServerDialect = JdbcDialects.get("jdbc:sqlserver")
    val metadata = new MetadataBuilder().putLong("scale", 1)

    Seq(true, false).foreach { flag =>
      withSQLConf(SQLConf.LEGACY_MSSQLSERVER_NUMERIC_MAPPING_ENABLED.key -> s"$flag") {
        if (SQLConf.get.legacyMsSqlServerNumericMappingEnabled) {
          assert(msSqlServerDialect.getCatalystType(java.sql.Types.TINYINT, "TINYINT", 1,
            metadata).isEmpty)
        } else {
          assert(msSqlServerDialect.getCatalystType(java.sql.Types.TINYINT, "TINYINT", 1,
            metadata).get == ShortType)
        }
      }
    }
  }

  test("SPARK-45475: saving a table via JDBC should work with observe API") {
    val tableName = "test_table"
    val namedObservation = Observation("named")
    val observed_df = spark.range(100).observe(
      namedObservation, percentile_approx($"id", lit(0.5), lit(100)).as("percentile_approx_val"))

    observed_df.write.format("jdbc")
      .option("url", urlWithUserAndPass)
      .option("dbtable", tableName).save()

    val expected = Map("percentile_approx_val" -> 49)
    assert(namedObservation.get === expected)
  }

  test("SPARK-47496: ServiceLoader support for JDBC dialects") {
    var dialect = JdbcDialects.get("jdbc:dummy:dummy_host:dummy_port/dummy_db")
    assert(dialect.isInstanceOf[DummyDatabaseDialect])
    JdbcDialects.unregisterDialect(dialect)
    dialect = JdbcDialects.get("jdbc:dummy:dummy_host:dummy_port/dummy_db")
    assert(dialect === NoopDialect)
  }

  test("SPARK-47882: createTableColumnTypes need to be mapped to database types") {
    val dialect = JdbcDialects.get("jdbc:oracle:dummy_host:dummy_port/dummy_db")
    val schema = new StructType().add("b", "boolean")
    val schemaStr =
      JdbcUtils.schemaString(dialect, schema, caseSensitive = false, Some("b boolean"))
    assert(schemaStr === """"b" NUMBER(1) """)
  }

  test("SPARK-50666: reading hint test") {
    // hint format check
    Seq("INDEX(test idx1) */", "/*+ INDEX(test idx1)", "").foreach { hint =>
      val e = intercept[IllegalArgumentException] {
        val options = new JDBCOptions(Map("url" -> url, "dbtable" -> "test",
          "hint" -> hint))
      }.getMessage
      assert(e.contains(s"Invalid value `$hint` for option `hint`." +
        s" It should start with `/*+ ` and end with ` */`," +
        s" for example `/*+ INDEX(t1 id_idx) */`."))
    }

    // dialect supported check
    val baseParameters = CaseInsensitiveMap(
      Map("dbtable" -> "test", "hint" -> "/*+ INDEX(test idx1) */"))
    // supported
    Seq("jdbc:oracle:thin:@", "jdbc:mysql:", "jdbc:databricks:").foreach { prefix =>
      val url = s"$prefix//host:port"
      val options = new JDBCOptions(baseParameters + ("url" -> url))
      val dialect = JdbcDialects.get(url)
      assert(dialect.getJdbcSQLQueryBuilder(options)
        .withColumns(Array("a", "b"))
        .build().trim() == "SELECT /*+ INDEX(test idx1) */ a,b FROM test")
    }
    // not supported
    Seq(
      "jdbc:db2://host:port", "jdbc:derby:memory", "jdbc:h2://host:port",
      "jdbc:sqlserver://host:port", "jdbc:postgresql://host:5432/postgres",
      "jdbc:snowflake://host:443?account=test", "jdbc:teradata://host:port").foreach { url =>
      val options = new JDBCOptions(baseParameters + ("url" -> url))
      val dialect = JdbcDialects.get(url)
      checkError(
        exception = intercept[SparkIllegalArgumentException] {
          dialect.getJdbcSQLQueryBuilder(options)
            .withColumns(Array("a", "b"))
            .build().trim()
        },
        condition = "HINT_UNSUPPORTED_FOR_JDBC_DIALECT",
        parameters = Map("jdbcDialect" -> dialect.getClass.getSimpleName))
    }
  }

  private def withCharRetypeTable(f: => Unit): Unit = {
    conn.prepareStatement("CREATE TABLE TEST.CHAR_RETYPE (ID INTEGER, C CHAR(5))").executeUpdate()
    conn.prepareStatement("INSERT INTO TEST.CHAR_RETYPE VALUES (1, 'ab'), (2, 'abcde')")
      .executeUpdate()
    conn.commit()
    try {
      withTable("jc")(f)
    } finally {
      conn.prepareStatement("DROP TABLE TEST.CHAR_RETYPE").executeUpdate()
      conn.commit()
    }
  }

  private def createCharRetypeTable(): Unit = {
    sql(
      s"""
        |CREATE TABLE jc
        |USING org.apache.spark.sql.jdbc
        |OPTIONS (url '$urlWithUserAndPass', dbtable 'TEST.CHAR_RETYPE')
       """.stripMargin.replaceAll("\n", " "))
  }

  private val charVarcharAsString = Seq(
    SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
    SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false")

  private def readsCachedData(query: String): Boolean =
    sql(query).queryExecution.withCachedData.exists(_.isInstanceOf[InMemoryRelation])

  test("SPARK-62940: a V1 JDBC table stored with CHAR as STRING is read after a CHAR/VARCHAR " +
    "typing change in a session that read it") {
    withCharRetypeTable {
      val rows = Seq(Row(1, "ab   "), Row(2, "abcde"))
      withSQLConf(charVarcharAsString: _*) {
        createCharRetypeTable()
        val field =
          spark.sessionState.catalog.getTableRawMetadata(TableIdentifier("jc")).schema("C")
        assert(field.dataType === StringType)
        assert(CharVarcharUtils.getRawType(field.metadata) === Some(CharType(5)))
        sql("CACHE TABLE jc")
        checkAnswer(sql("SELECT * FROM jc"), rows)
      }
      withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
        checkAnswer(sql("SELECT * FROM jc"), rows)
        sql("REFRESH TABLE jc")
      }
    }
  }

  test("SPARK-62940: a cached V1 JDBC table uses its CACHE TABLE entry again after a " +
    "CHAR/VARCHAR typing change and back") {
    withCharRetypeTable {
      val rows = Seq(Row(1, "ab   "), Row(2, "abcde"))
      withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
        createCharRetypeTable()
      }
      withSQLConf(charVarcharAsString: _*) {
        sql("CACHE TABLE jc")
        assert(readsCachedData("SELECT * FROM jc"))
      }
      withSQLConf(SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
        val df = sql("SELECT * FROM jc")
        assert(df.schema("C").dataType === CharType(5))
        checkAnswer(df, rows)
      }
      withSQLConf(charVarcharAsString: _*) {
        assert(readsCachedData("SELECT * FROM jc"))
        checkAnswer(sql("SELECT * FROM jc"), rows)
      }
    }
  }

  test("FAILED_JDBC.CONNECTION") {
    val testUrls = Seq(
      "jdbc:mysql",
      "jdbc:postgresql",
      "jdbc:sqlserver",
      "jdbc:db2",
      "jdbc:h2",
      "jdbc:teradata",
      "jdbc:databricks"
    )

    testUrls.foreach { connectionUrl =>
      val url = s"$connectionUrl://invalid_url/"
      val options = new JDBCOptions(Map(
        "url" -> url,
        "dbtable" -> "invalid_table"
      ))
      checkError(
        exception = intercept[AnalysisException] {
          JdbcUtils.withConnection(options) { conn =>
            conn.getMetaData
          }
        },
        condition = "FAILED_JDBC.CONNECTION",
        // getRedactUrl() keeps only the "jdbc:<subprotocol>:" prefix and redacts the rest.
        parameters = Map("url" -> s"$connectionUrl:${Utils.REDACTION_REPLACEMENT_TEXT}")
      )
    }
  }
}

object JDBCSuite {
  // SPARK-56251: Spark tasks use deserialized dialect instances, so closure-captured variables
  // from the test method won't be updated. Use a companion object singleton to pass values instead.
  @volatile var capturedFetchSize: Int = -1
}
