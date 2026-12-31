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

import java.lang.reflect.Proxy
import java.sql.{Connection, DatabaseMetaData, DriverManager}
import java.util.{HexFormat, Properties, TimeZone, UUID}
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import test.org.apache.spark.sql.connector.catalog.functions.JavaStrLen.JavaStrLenStaticMagic

import org.apache.spark.{SparkConf, SparkException, SparkIllegalArgumentException}
import org.apache.spark.sql.{AnalysisException, Column, DataFrame, ExplainSuiteHelper, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{CannotReplaceMissingTableException, IndexAlreadyExistsException, NoSuchIndexException}
import org.apache.spark.sql.catalyst.expressions.{BloomFilterMightContain, CheckOverflow}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, GlobalLimit, Join, LocalLimit, Offset, Sort}
import org.apache.spark.sql.connector.{IntegralAverage, NondeterministicIntegralAverage, StrLen}
import org.apache.spark.sql.connector.catalog.{Catalogs, Identifier, TableCatalog}
import org.apache.spark.sql.connector.catalog.functions.{ScalarFunction, UnboundFunction}
import org.apache.spark.sql.connector.catalog.index.SupportsIndex
import org.apache.spark.sql.connector.expressions.Expression
import org.apache.spark.sql.execution.{FormattedMode, RowDataSourceScanExec}
import org.apache.spark.sql.execution.datasources.jdbc.{JDBCDatabaseMetadata, JDBCOptions, JDBCRDD}
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2ScanRelation, V1ScanWrapper}
import org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTableCatalog
import org.apache.spark.sql.functions.{abs, acos, asin, atan, atan2, avg, ceil, coalesce, cos, cosh, cot, count, count_distinct, degrees, exp, floor, lit, log => logarithm, log10, not, pow, radians, round, signum, sin, sinh, sqrt, sum, tan, tanh, try_avg, try_sum, udf, when}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{DataType, DecimalType, IntegerType, StringType}
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.Utils

@DataSourceV2Test
class JDBCV2Suite extends SharedSparkSession with ExplainSuiteHelper {
  import testImplicits._

  val tempDir = Utils.createTempDir()
  val url = s"jdbc:h2:${tempDir.getCanonicalPath};user=testUser;password=testPass"
  val testBytes = Array[Byte](99.toByte, 134.toByte, 135.toByte, 200.toByte, 205.toByte) ++
    Array.fill(15)(0.toByte)

  private val h2Dialect = JdbcDialects.get(url).asInstanceOf[H2Dialect]

  val testH2Dialect = new JdbcDialect {
    val h2 = JdbcDialects.get(url).asInstanceOf[H2Dialect]

    override def canHandle(url: String): Boolean = h2.canHandle(url)

    override def supportsLimit: Boolean = false

    override def supportsOffset: Boolean = false

    class H2SQLBuilder extends JDBCSQLBuilder {
      override def visitUserDefinedScalarFunction(
          funcName: String, canonicalName: String, inputs: Array[String]): String = {
        canonicalName match {
          case "h2.char_length" =>
            s"$funcName(${inputs.mkString(", ")})"
          case "h2.char_length_magic" =>
            s"CHAR_LENGTH(${inputs.mkString(", ")})"
          case "strlen" =>
            s"CHAR_LENGTH(${inputs.mkString(", ")})"
          case _ => super.visitUserDefinedScalarFunction(funcName, canonicalName, inputs)
        }
      }

      override def visitUserDefinedAggregateFunction(
          funcName: String,
          canonicalName: String,
          isDistinct: Boolean,
          inputs: Array[String]): String = {
        canonicalName match {
          case "h2.iavg" =>
            if (isDistinct) {
              s"AVG(DISTINCT ${inputs.mkString(", ")})"
            } else {
              s"AVG(${inputs.mkString(", ")})"
            }
          case _ =>
            super.visitUserDefinedAggregateFunction(funcName, canonicalName, isDistinct, inputs)
        }
      }
    }

    override def compileExpression(expr: Expression): Option[String] = {
      val h2SQLBuilder = new H2SQLBuilder()
      try {
        Some(h2SQLBuilder.build(expr))
      } catch {
        case NonFatal(e) =>
          logWarning("Error occurs while compiling V2 expression", e)
          None
      }
    }

    override def functions: Seq[(String, UnboundFunction)] = h2.functions
  }

  case object CharLength extends ScalarFunction[Int] {
    override def inputTypes(): Array[DataType] = Array(StringType)
    override def resultType(): DataType = IntegerType
    override def name(): String = "CHAR_LENGTH"
    override def canonicalName(): String = "h2.char_length"

    override def produceResult(input: InternalRow): Int = {
      val s = input.getString(0)
      s.length
    }
  }

  case object CharLengthWithMagicMethod extends ScalarFunction[Int] {
    def invoke(str: UTF8String): Int = str.toString.length
    override def inputTypes(): Array[DataType] = Array(StringType)
    override def resultType(): DataType = IntegerType
    override def name(): String = "CHAR_LENGTH_MAGIC"
    override def canonicalName(): String = "h2.char_length_magic"
    override def produceResult(input: InternalRow): Int = {
      val s = input.getString(0)
      s.length
    }
  }

  override def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.catalog.h2", classOf[JDBCTableCatalog].getName)
    .set("spark.sql.catalog.h2.url", url)
    .set("spark.sql.catalog.h2.driver", "org.h2.Driver")
    .set("spark.sql.catalog.h2.pushDownAggregate", "true")
    .set("spark.sql.catalog.h2.pushDownLimit", "true")
    .set("spark.sql.catalog.h2.pushDownOffset", "true")
    .set("spark.sql.catalog.h2.pushDownJoin", "true")
    // A `pushDownAggregate=false` catalog, since a catalog's push-down options are fixed
    // the first time it is initialized and do not react to later `withSQLConf` changes.
    .set("spark.sql.catalog.h2NoAggPushDown", classOf[JDBCTableCatalog].getName)
    .set("spark.sql.catalog.h2NoAggPushDown.url", url)
    .set("spark.sql.catalog.h2NoAggPushDown.driver", "org.h2.Driver")
    .set("spark.sql.catalog.h2NoAggPushDown.pushDownAggregate", "false")

  private def withConnection[T](f: Connection => T): T = {
    val conn = DriverManager.getConnection(url, new Properties())
    try {
      f(conn)
    } finally {
      conn.close()
    }
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    Utils.classForName("org.h2.Driver")
    withConnection { conn =>

      val batchStmt = conn.createStatement()
      batchStmt.addBatch("CREATE SCHEMA \"test\"")

      batchStmt.addBatch(
        "CREATE TABLE \"test\".\"empty_table\" (name TEXT(32) NOT NULL, id INTEGER NOT NULL)")

      batchStmt.addBatch(
        "CREATE TABLE \"test\".\"people\" (name TEXT(32) NOT NULL, id INTEGER NOT NULL)")
      batchStmt.addBatch("INSERT INTO \"test\".\"people\" VALUES ('fred', 1)")
      batchStmt.addBatch("INSERT INTO \"test\".\"people\" VALUES ('mary', 2)")

      batchStmt.addBatch(
        "CREATE TABLE \"test\".\"employee\" (dept INTEGER, name TEXT(32), salary NUMERIC(20, 2)," +
          " bonus DOUBLE, is_manager BOOLEAN)")
      batchStmt.addBatch("INSERT INTO \"test\".\"employee\" VALUES (1, 'amy', 10000, 1000, true)")
      batchStmt.addBatch("INSERT INTO \"test\".\"employee\" VALUES (2, 'alex', 12000, 1200, false)")
      batchStmt.addBatch("INSERT INTO \"test\".\"employee\" VALUES (1, 'cathy', 9000, 1200, false)")
      batchStmt.addBatch("INSERT INTO \"test\".\"employee\" VALUES (2, 'david', 10000, 1300, true)")
      batchStmt.addBatch("INSERT INTO \"test\".\"employee\" VALUES (6, 'jen', 12000, 1200, true)")

      batchStmt.addBatch(
        "CREATE TABLE \"test\".\"dept\" (\"dept id\" INTEGER NOT NULL, \"dept.id\" INTEGER)")
      batchStmt.addBatch("INSERT INTO \"test\".\"dept\" VALUES (1, 1)")
      batchStmt.addBatch("INSERT INTO \"test\".\"dept\" VALUES (2, 1)")

      // scalastyle:off
      batchStmt.addBatch("CREATE TABLE \"test\".\"person\" (\"名\" INTEGER NOT NULL)")
      // scalastyle:on
      batchStmt.addBatch("INSERT INTO \"test\".\"person\" VALUES (1)")
      batchStmt.addBatch("INSERT INTO \"test\".\"person\" VALUES (2)")

      batchStmt.addBatch(
        """CREATE TABLE "test"."view1" ("|col1" INTEGER, "|col2" INTEGER)""")
      batchStmt.addBatch(
        """CREATE TABLE "test"."view2" ("|col1" INTEGER, "|col3" INTEGER)""")

      batchStmt.addBatch(
        "CREATE TABLE \"test\".\"item\" (id INTEGER, name TEXT(32), price NUMERIC(23, 3))")
      batchStmt.addBatch("INSERT INTO \"test\".\"item\"" +
        "VALUES (1, 'bottle', 11111111111111111111.123)")
      batchStmt.addBatch("INSERT INTO \"test\".\"item\"" +
        "VALUES (1, 'bottle', 99999999999999999999.123)")

      batchStmt.addBatch(
        "CREATE TABLE \"test\".\"datetime\" (name TEXT(32), date1 DATE, time1 TIMESTAMP)")
      batchStmt.addBatch("INSERT INTO \"test\".\"datetime\"" +
        "VALUES ('amy', '2022-05-19', '2022-05-19 00:00:00')")
      batchStmt.addBatch("INSERT INTO \"test\".\"datetime\"" +
        "VALUES ('alex', '2022-05-18', '2022-05-18 00:00:00')")

      batchStmt.addBatch(
        "CREATE TABLE \"test\".\"address\" (email TEXT(32) NOT NULL)")
      batchStmt.addBatch("INSERT INTO \"test\".\"address\" VALUES ('abc_def@gmail.com')")
      batchStmt.addBatch("INSERT INTO \"test\".\"address\" VALUES ('abc%def@gmail.com')")
      batchStmt.addBatch("INSERT INTO \"test\".\"address\" VALUES ('abc%_def@gmail.com')")
      batchStmt.addBatch("INSERT INTO \"test\".\"address\" VALUES ('abc_%def@gmail.com')")
      batchStmt.addBatch("INSERT INTO \"test\".\"address\" VALUES ('abc_''%def@gmail.com')")
      batchStmt.addBatch(
        "INSERT INTO \"test\".\"address\" VALUES ('abc\\def@gmail.com')")

      batchStmt.addBatch("CREATE TABLE \"test\".\"employee_bonus\" " +
        "(name TEXT(32), salary NUMERIC(20, 2), bonus DOUBLE, factor DOUBLE)")
      batchStmt.addBatch("INSERT INTO \"test\".\"employee_bonus\"" +
        "VALUES ('amy', 10000, 1000, 0.1)")
      batchStmt.addBatch("INSERT INTO \"test\".\"employee_bonus\"" +
        "VALUES ('alex', 12000, 1200, 0.1)")
      batchStmt.addBatch("INSERT INTO \"test\".\"employee_bonus\"" +
        "VALUES ('cathy', 8000, 1200, 0.15)")
      batchStmt.addBatch("INSERT INTO \"test\".\"employee_bonus\"" +
        "VALUES ('david', 10000, 1300, 0.13)")
      batchStmt.addBatch("INSERT INTO \"test\".\"employee_bonus\"" +
        "VALUES ('jen', 12000, 2400, 0.2)")

      batchStmt.addBatch(
        "CREATE TABLE \"test\".\"strings_with_nulls\" (str TEXT(32))")
      batchStmt.addBatch("INSERT INTO \"test\".\"strings_with_nulls\" VALUES ('abc')")
      batchStmt.addBatch("INSERT INTO \"test\".\"strings_with_nulls\" VALUES ('a a a')")
      batchStmt.addBatch("INSERT INTO \"test\".\"strings_with_nulls\" VALUES (null)")

      batchStmt.addBatch(
        "CREATE TABLE \"test\".\"null_literal\" (s TEXT(32))")
      batchStmt.addBatch("INSERT INTO \"test\".\"null_literal\" VALUES ('keep')")
      batchStmt.addBatch("INSERT INTO \"test\".\"null_literal\" VALUES ('')")
      batchStmt.addBatch("INSERT INTO \"test\".\"null_literal\" VALUES (null)")

      batchStmt.executeBatch()

      conn
        .prepareStatement("CREATE TABLE \"test\".\"binary_tab\" (name TEXT(32),b BINARY(20))")
        .executeUpdate()
      val stmt = conn.prepareStatement("INSERT INTO \"test\".\"binary_tab\" VALUES (?, ?)")
      stmt.setString(1, "jen")
      stmt.setBytes(2, testBytes)
      stmt.executeUpdate()
    }
    h2Dialect.registerFunction("my_avg", IntegralAverage)
    h2Dialect.registerFunction("my_nondeterministic_avg", NondeterministicIntegralAverage)
    h2Dialect.registerFunction("my_strlen", StrLen(CharLength))
    h2Dialect.registerFunction("my_strlen_magic", StrLen(CharLengthWithMagicMethod))
    h2Dialect.registerFunction(
      "my_strlen_static_magic", StrLen(new JavaStrLenStaticMagic()))
  }

  override def afterAll(): Unit = {
    h2Dialect.clearFunctions()
    Utils.deleteRecursively(tempDir)
    super.afterAll()
  }

  test("SPARK-62609: UUID casts stay in Spark while unrelated filters push down") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true", SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("h2.test.uuid_filter") {
        val id = "00112233-4455-6677-8899-aabbccddeeff"
        val other = "00000000-0000-0000-0000-000000000000"
        sql("CREATE TABLE h2.test.uuid_filter (k INT, s STRING)")
        sql(s"INSERT INTO h2.test.uuid_filter VALUES (1, '$id'), (2, '$id'), " +
          s"(1, NULL), (1, '$other')")
        for ((predicate, expected) <- Seq(
            s"CAST(s AS UUID) = UUID '$id'" -> Seq(Row(id)),
            "CAST(s AS UUID) IS NOT NULL" -> Seq(Row(id), Row(other)))) {
          val df = sql(s"SELECT s FROM h2.test.uuid_filter WHERE k = 1 AND $predicate")
          checkAnswer(df, expected)
          checkFiltersRemoved(df, removed = false)
          val pushed = scanOf(df).scan.asInstanceOf[V1ScanWrapper].pushedDownOperators
          val filters = pushed.pushedPredicates.map(_.toString)
          assert(filters.contains("k = 1"))
          assert(!filters.exists(_.contains("CAST(")))
        }
      }
    }
  }

  test("SPARK-62609: JDBC must not interpret bare UUID literals as subtraction") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTable("h2.test.uuid_literals") {
        sql("CREATE TABLE h2.test.uuid_literals (k INT, j INT)")
        sql("INSERT INTO h2.test.uuid_literals VALUES (1, 1), (2, 2)")
        // These UUIDs are distinct but evaluate to the same number if treated as arithmetic.
        val a = "10000000-0000-0000-0000-000000000001"
        val b = "10000000-0000-0000-0001-000000000000"
        val c = "20000000-0000-0000-0000-000000000000"
        val d = "30000000-0000-0000-0000-000000000000"
        val hex = "00112233-4455-6677-8899-aabbccddeeff"
        def filter(left: String, right: String): String =
          s"IF(k = 1, UUID '$left', UUID '$c') = IF(j = 1, UUID '$right', UUID '$d')"

        for (ansi <- Seq("true", "false")) {
          withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
            val query = "SELECT k FROM h2.test.uuid_literals WHERE "
            val df = sql(query + filter(a, b))
            checkAnswer(df, Seq.empty[Row])
            checkFiltersRemoved(df, removed = false)
            checkAnswer(sql(query + filter(hex, hex)), Row(1))
            val partial = sql(query + filter(a, b) + " AND j > 0")
            checkAnswer(partial, Seq.empty[Row])
            val pushed = scanOf(partial).scan.asInstanceOf[V1ScanWrapper].pushedDownOperators
            val filters = pushed.pushedPredicates.map(_.toString)
            assert(filters.contains("j > 0"))
            assert(filters.forall(f => f == "j > 0" || f == "j IS NOT NULL"))

            val lhs = when($"k" === 1, lit(UUID.fromString(a))).otherwise(lit(UUID.fromString(c)))
            val rhs = when($"j" === 1, lit(UUID.fromString(b))).otherwise(lit(UUID.fromString(d)))
            checkAnswer(spark.table("h2.test.uuid_literals").filter(lhs === rhs), Seq.empty[Row])
          }
        }
      }
    }
  }

  test("COALESCE with Boolean cast pushes down") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      withTable("h2.test.boolean_cast_coalesce") {
        sql("CREATE TABLE h2.test.boolean_cast_coalesce (c INT)")
        sql("INSERT INTO h2.test.boolean_cast_coalesce VALUES (0), (1)")
        val df = sql("SELECT c FROM h2.test.boolean_cast_coalesce " +
          "WHERE COALESCE(NOT CAST(c AS BOOLEAN), false)")
        checkFiltersRemoved(df)
        checkPushedInfo(df, "PushedFilters: [COALESCE(NOT (CAST(c AS boolean)), FALSE)]")
        checkAnswer(df, Seq(Row(0)))
      }
    }
  }

  test("simple scan") {
    checkAnswer(sql("SELECT * FROM h2.test.empty_table"), Seq())
    checkAnswer(sql("SELECT * FROM h2.test.people"), Seq(Row("fred", 1), Row("mary", 2)))
    checkAnswer(sql("SELECT name, id FROM h2.test.people"), Seq(Row("fred", 1), Row("mary", 2)))
  }

  private def checkPushedInfo(df: DataFrame, expectedPlanFragment: String*): Unit = {
    withSQLConf(SQLConf.MAX_METADATA_STRING_LENGTH.key -> "1000") {
      df.queryExecution.optimizedPlan.collect {
        case _: DataSourceV2ScanRelation =>
          checkKeywordsExistsInExplain(df, expectedPlanFragment: _*)
      }
    }
  }

  test("SPARK-57243: IS [NOT] NULL over a composite operand is pushed down and runs on H2") {
    val df1 = sql("SELECT name FROM h2.test.employee WHERE (salary = 10000) IS NOT NULL")
    checkFiltersRemoved(df1)
    checkPushedInfo(df1, "PushedFilters: [SALARY IS NOT NULL, (SALARY = 10000.00) IS NOT NULL]")
    checkAnswer(df1, Seq(Row("amy"), Row("alex"), Row("cathy"), Row("david"), Row("jen")))

    val df2 = sql("SELECT name FROM h2.test.employee WHERE (salary = 10000) IS NULL")
    checkFiltersRemoved(df2)
    checkPushedInfo(df2, "PushedFilters: [(SALARY = 10000.00) IS NULL]")
    checkAnswer(df2, Seq.empty)
  }

  test("SPARK-57988: IS [NOT] NULL over an IN operand is pushed down and runs on H2") {
    // Without the parentheses around the IN operand the pushed SQL would be
    // `SALARY IN (...) IS NOT NULL`, which databases reject as a syntax error.
    val df1 =
      sql("SELECT name FROM h2.test.employee WHERE (salary IN (10000, 12000)) IS NOT NULL")
    checkFiltersRemoved(df1)
    checkPushedInfo(df1, "PushedFilters: [(SALARY IN (10000.00, 12000.00)) IS NOT NULL]")
    checkAnswer(df1, Seq(Row("amy"), Row("alex"), Row("cathy"), Row("david"), Row("jen")))

    val df2 = sql("SELECT name FROM h2.test.employee WHERE (salary IN (10000, 12000)) IS NULL")
    checkFiltersRemoved(df2)
    checkPushedInfo(df2, "PushedFilters: [(SALARY IN (10000.00, 12000.00)) IS NULL]")
    checkAnswer(df2, Seq.empty)
  }

  // TABLESAMPLE ({integer_expression | decimal_expression} PERCENT) and
  // TABLESAMPLE (BUCKET integer_expression OUT OF integer_expression)
  // are tested in JDBC dialect tests because TABLESAMPLE is not supported by all the DBMS
  test("TABLESAMPLE (integer_expression ROWS) is the same as LIMIT") {
    val df = sql("SELECT NAME FROM h2.test.employee TABLESAMPLE (3 ROWS)")
    checkSchemaNames(df, Seq("NAME"))
    checkPushedInfo(df,
      "PushedFilters: []",
      "PushedLimit: LIMIT 3")
    checkAnswer(df, Seq(Row("amy"), Row("alex"), Row("cathy")))
  }

  private def scanOf(df: DataFrame): DataSourceV2ScanRelation =
    df.queryExecution.optimizedPlan.collectFirst { case r: DataSourceV2ScanRelation => r }
      .getOrElse(fail(s"no scan in:\n${df.queryExecution.optimizedPlan}"))

  private def checkSchemaNames(df: DataFrame, names: Seq[String]): Unit = {
    val scan = scanOf(df)
    assert(scan.schema.names.sameElements(names))
  }

  private def checkLimitRemoved(df: DataFrame, removed: Boolean = true): Unit = {
    val limits = df.queryExecution.optimizedPlan.collectFirst {
      case g: GlobalLimit => g
      case limit: LocalLimit => limit
    }
    if (removed) {
      assert(limits.isEmpty)
    } else {
      assert(limits.nonEmpty)
    }
  }

  test("simple scan with LIMIT") {
    val df1 = spark.read.table("h2.test.employee")
      .where($"dept" === 1).limit(1)
    checkLimitRemoved(df1)
    checkPushedInfo(df1,
      "PushedFilters: [DEPT IS NOT NULL, DEPT = 1]",
      "PushedLimit: LIMIT 1")
    checkAnswer(df1, Seq(Row(1, "amy", 10000.00, 1000.0, true)))

    val df2 = spark.read
      .option("partitionColumn", "dept")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "2")
      .table("h2.test.employee")
      .filter($"dept" > 1)
      .limit(1)
    checkLimitRemoved(df2, false)
    checkPushedInfo(df2,
      "PushedFilters: [DEPT IS NOT NULL, DEPT > 1]",
      "PushedLimit: LIMIT 1")
    checkAnswer(df2, Seq(Row(2, "alex", 12000.00, 1200.0, false)))

    val df3 = sql("SELECT name FROM h2.test.employee WHERE dept > 1 LIMIT 1")
    checkSchemaNames(df3, Seq("NAME"))
    checkLimitRemoved(df3)
    checkPushedInfo(df3,
      "PushedFilters: [DEPT IS NOT NULL, DEPT > 1]",
      "PushedLimit: LIMIT 1")
    checkAnswer(df3, Seq(Row("alex")))

    val df4 = spark.read
      .table("h2.test.employee")
      .groupBy("DEPT").sum("SALARY")
      .limit(1)
    checkAggregateRemoved(df4)
    checkLimitRemoved(df4)
    checkPushedInfo(df4,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedGroupByExpressions: [DEPT]",
      "PushedFilters: []",
      "PushedLimit: LIMIT 1")
    checkAnswer(df4, Seq(Row(1, 19000.00)))

    val name = udf { (x: String) => x.matches("cat|dav|amy") }
    val sub = udf { (x: String) => x.substring(0, 3) }
    val df5 = spark.read
      .table("h2.test.employee")
      .select($"SALARY", $"BONUS", sub($"NAME").as("shortName"))
      .filter(name($"shortName"))
      .limit(1)
    checkLimitRemoved(df5, false)
    // LIMIT is pushed down only if all the filters are pushed down
    checkPushedInfo(df5, "PushedFilters: []")
    checkAnswer(df5, Seq(Row(10000.00, 1000.0, "amy")))

    JdbcDialects.unregisterDialect(h2Dialect)
    try {
      JdbcDialects.registerDialect(testH2Dialect)
      val df6 = spark.read.table("h2.test.employee")
        .where($"dept" === 1).limit(1)
      checkLimitRemoved(df6, false)
      checkPushedInfo(df6, "PushedFilters: [DEPT IS NOT NULL, DEPT = 1]")
      checkAnswer(df6, Seq(Row(1, "amy", 10000.00, 1000.0, true)))
    } finally {
      JdbcDialects.unregisterDialect(testH2Dialect)
      JdbcDialects.registerDialect(h2Dialect)
    }
  }

  private def checkOffsetRemoved(df: DataFrame, removed: Boolean = true): Unit = {
    val offsets = df.queryExecution.optimizedPlan.collectFirst {
      case offset: Offset => offset
    }
    if (removed) {
      assert(offsets.isEmpty)
    } else {
      assert(offsets.nonEmpty)
    }
  }

  test("null value for option exception") {
    val df = spark.read
      .option("pushDownOffset", null)
      .table("h2.test.employee")
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        df.collect()
      },
      condition = "NULL_DATA_SOURCE_OPTION",
      parameters = Map(
        "option" -> "pushDownOffset")
    )
  }

  test("simple scan with OFFSET") {
    val df1 = spark.read
      .table("h2.test.employee")
      .where($"dept" === 1)
      .offset(1)
    checkOffsetRemoved(df1)
    checkPushedInfo(df1,
      "PushedFilters: [DEPT IS NOT NULL, DEPT = 1]",
      "PushedOffset: OFFSET 1")
    checkAnswer(df1, Seq(Row(1, "cathy", 9000.00, 1200.0, false)))

    val df2 = spark.read
      .option("pushDownOffset", "false")
      .table("h2.test.employee")
      .where($"dept" === 1)
      .offset(1)
    checkOffsetRemoved(df2, false)
    checkPushedInfo(df2,
      "PushedFilters: [DEPT IS NOT NULL, DEPT = 1]",
      "ReadSchema:")
    checkAnswer(df2, Seq(Row(1, "cathy", 9000.00, 1200.0, false)))

    val df3 = spark.read
      .table("h2.test.employee")
      .where($"dept" === 1)
      .sort($"salary")
      .offset(1)
    checkOffsetRemoved(df3, false)
    checkPushedInfo(df3,
      "PushedFilters: [DEPT IS NOT NULL, DEPT = 1]",
      "ReadSchema:")
    checkAnswer(df3, Seq(Row(1, "amy", 10000.00, 1000.0, true)))

    val df4 = spark.read
      .option("partitionColumn", "dept")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "2")
      .table("h2.test.employee")
      .filter($"dept" > 1)
      .offset(1)
    checkOffsetRemoved(df4, false)
    checkPushedInfo(df4,
      "PushedFilters: [DEPT IS NOT NULL, DEPT > 1]",
      "ReadSchema:")
    checkAnswer(df4, Seq(Row(2, "david", 10000, 1300, true), Row(6, "jen", 12000, 1200, true)))

    val df5 = spark.read
      .table("h2.test.employee")
      .groupBy("DEPT").sum("SALARY")
      .offset(1)
    checkAggregateRemoved(df5)
    checkLimitRemoved(df5)
    checkPushedInfo(df5,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedGroupByExpressions: [DEPT]",
      "PushedFilters: []",
      "PushedOffset: OFFSET 1")
    checkAnswer(df5, Seq(Row(2, 22000.00), Row(6, 12000.00)))

    val name = udf { (x: String) => x.matches("cat|dav|amy") }
    val sub = udf { (x: String) => x.substring(0, 3) }
    val df6 = spark.read
      .table("h2.test.employee")
      .select($"SALARY", $"BONUS", sub($"NAME").as("shortName"))
      .filter(name($"shortName"))
      .offset(1)
    checkOffsetRemoved(df6, false)
    // OFFSET is pushed down only if all the filters are pushed down
    checkPushedInfo(df6, "PushedFilters: []")
    checkAnswer(df6, Seq(Row(10000.00, 1300.0, "dav"), Row(9000.00, 1200.0, "cat")))

    JdbcDialects.unregisterDialect(h2Dialect)
    try {
      JdbcDialects.registerDialect(testH2Dialect)
      val df7 = spark.read
        .table("h2.test.employee")
        .where($"dept" === 1)
        .offset(1)
      checkOffsetRemoved(df7, false)
      checkPushedInfo(df7,
        "PushedFilters: [DEPT IS NOT NULL, DEPT = 1]")
      checkAnswer(df7, Seq(Row(1, "cathy", 9000.00, 1200.0, false)))
    } finally {
      JdbcDialects.unregisterDialect(testH2Dialect)
      JdbcDialects.registerDialect(h2Dialect)
    }
  }

  test("simple scan with LIMIT and OFFSET") {
    val df1 = spark.read
      .table("h2.test.employee")
      .where($"dept" === 1)
      .limit(2)
      .offset(1)
    checkLimitRemoved(df1)
    checkOffsetRemoved(df1)
    checkPushedInfo(df1,
      "PushedFilters: [DEPT IS NOT NULL, DEPT = 1]",
      "PushedLimit: LIMIT 2",
      "PushedOffset: OFFSET 1")
    checkAnswer(df1, Seq(Row(1, "cathy", 9000.00, 1200.0, false)))

    val df2 = spark.read
      .option("pushDownLimit", "false")
      .table("h2.test.employee")
      .where($"dept" === 1)
      .limit(2)
      .offset(1)
    checkLimitRemoved(df2, false)
    checkOffsetRemoved(df2, false)
    checkPushedInfo(df2,
      "PushedFilters: [DEPT IS NOT NULL, DEPT = 1]",
      "ReadSchema:")
    checkAnswer(df2, Seq(Row(1, "cathy", 9000.00, 1200.0, false)))

    val df3 = spark.read
      .option("pushDownOffset", "false")
      .table("h2.test.employee")
      .where($"dept" === 1)
      .limit(2)
      .offset(1)
    checkLimitRemoved(df3)
    checkOffsetRemoved(df3, false)
    checkPushedInfo(df3,
      "PushedFilters: [DEPT IS NOT NULL, DEPT = 1]",
      "PushedLimit: LIMIT 2",
      "ReadSchema:")
    checkAnswer(df3, Seq(Row(1, "cathy", 9000.00, 1200.0, false)))

    val df4 = spark.read
      .option("pushDownLimit", "false")
      .option("pushDownOffset", "false")
      .table("h2.test.employee")
      .where($"dept" === 1)
      .limit(2)
      .offset(1)
    checkLimitRemoved(df4, false)
    checkOffsetRemoved(df4, false)
    checkPushedInfo(df4,
      "PushedFilters: [DEPT IS NOT NULL, DEPT = 1]",
      " ReadSchema:")
    checkAnswer(df4, Seq(Row(1, "cathy", 9000.00, 1200.0, false)))

    val df5 = spark.read
      .table("h2.test.employee")
      .where($"dept" === 1)
      .sort($"salary")
      .limit(2)
      .offset(1)
    checkLimitRemoved(df5)
    checkOffsetRemoved(df5)
    checkPushedInfo(df5,
      "PushedFilters: [DEPT IS NOT NULL, DEPT = 1]",
      "PushedOffset: OFFSET 1",
      "PushedTopN: ORDER BY [SALARY ASC NULLS FIRST] LIMIT 2",
      "ReadSchema:")
    checkAnswer(df5, Seq(Row(1, "amy", 10000.00, 1000.0, true)))

    val df6 = spark.read
      .option("pushDownLimit", "false")
      .table("h2.test.employee")
      .where($"dept" === 1)
      .sort($"salary")
      .limit(2)
      .offset(1)
    checkLimitRemoved(df6, false)
    checkOffsetRemoved(df6, false)
    checkPushedInfo(df6,
      "PushedFilters: [DEPT IS NOT NULL, DEPT = 1]",
      "ReadSchema:")
    checkAnswer(df6, Seq(Row(1, "amy", 10000.00, 1000.0, true)))

    val df7 = spark.read
      .option("pushDownOffset", "false")
      .table("h2.test.employee")
      .where($"dept" === 1)
      .sort($"salary")
      .limit(2)
      .offset(1)
    checkLimitRemoved(df7)
    checkOffsetRemoved(df7, false)
    checkPushedInfo(df7,
      "PushedFilters: [DEPT IS NOT NULL, DEPT = 1]",
      "PushedTopN: ORDER BY [SALARY ASC NULLS FIRST] LIMIT 2",
      "ReadSchema:")
    checkAnswer(df7, Seq(Row(1, "amy", 10000.00, 1000.0, true)))

    val df8 = spark.read
      .option("pushDownLimit", "false")
      .option("pushDownOffset", "false")
      .table("h2.test.employee")
      .where($"dept" === 1)
      .sort($"salary")
      .limit(2)
      .offset(1)
    checkLimitRemoved(df8, false)
    checkOffsetRemoved(df8, false)
    checkPushedInfo(df8,
      "PushedFilters: [DEPT IS NOT NULL, DEPT = 1]",
      "ReadSchema:")
    checkAnswer(df8, Seq(Row(1, "amy", 10000.00, 1000.0, true)))

    val df9 = spark.read
      .option("partitionColumn", "dept")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "2")
      .table("h2.test.employee")
      .filter($"dept" > 1)
      .limit(2)
      .offset(1)
    checkLimitRemoved(df9, false)
    checkOffsetRemoved(df9, false)
    checkPushedInfo(df9,
      "PushedFilters: [DEPT IS NOT NULL, DEPT > 1]",
      "PushedLimit: LIMIT 2", " ReadSchema:")
    checkAnswer(df9, Seq(Row(2, "david", 10000.00, 1300.0, true)))

    val df10 = spark.read
      .table("h2.test.employee")
      .groupBy("DEPT").sum("SALARY")
      .limit(2)
      .offset(1)
    checkAggregateRemoved(df10)
    checkLimitRemoved(df10)
    checkOffsetRemoved(df10)
    checkPushedInfo(df10,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedGroupByExpressions: [DEPT]",
      "PushedFilters: []",
      "PushedLimit: LIMIT 2",
      "PushedOffset: OFFSET 1")
    checkAnswer(df10, Seq(Row(2, 22000.00)))

    val name = udf { (x: String) => x.matches("cat|dav|amy") }
    val sub = udf { (x: String) => x.substring(0, 3) }
    val df11 = spark.read
      .table("h2.test.employee")
      .select($"SALARY", $"BONUS", sub($"NAME").as("shortName"))
      .filter(name($"shortName"))
      .limit(2)
      .offset(1)
    checkLimitRemoved(df11, false)
    checkOffsetRemoved(df11, false)
    checkPushedInfo(df11, "PushedFilters: []")
    checkAnswer(df11, Seq(Row(9000.00, 1200.0, "cat")))
  }

  test("simple scan with OFFSET and LIMIT") {
    val df1 = spark.read
      .table("h2.test.employee")
      .where($"dept" === 1)
      .offset(1)
      .limit(1)
    checkLimitRemoved(df1)
    checkOffsetRemoved(df1)
    checkPushedInfo(df1,
      "[DEPT IS NOT NULL, DEPT = 1]",
      "PushedLimit: LIMIT 2",
      " PushedOffset: OFFSET 1")
    checkAnswer(df1, Seq(Row(1, "cathy", 9000.00, 1200.0, false)))

    val df2 = spark.read
      .option("pushDownOffset", "false")
      .table("h2.test.employee")
      .where($"dept" === 1)
      .offset(1)
      .limit(1)
    checkLimitRemoved(df2)
    checkOffsetRemoved(df2, false)
    checkPushedInfo(df2,
      "[DEPT IS NOT NULL, DEPT = 1]",
      "PushedLimit: LIMIT 2",
      "ReadSchema:")
    checkAnswer(df2, Seq(Row(1, "cathy", 9000.00, 1200.0, false)))

    val df3 = spark.read
      .option("pushDownLimit", "false")
      .table("h2.test.employee")
      .where($"dept" === 1)
      .offset(1)
      .limit(1)
    checkLimitRemoved(df3, false)
    checkOffsetRemoved(df3)
    checkPushedInfo(df3,
      "[DEPT IS NOT NULL, DEPT = 1]",
      "PushedOffset: OFFSET 1",
      "ReadSchema:")
    checkAnswer(df3, Seq(Row(1, "cathy", 9000.00, 1200.0, false)))

    val df4 = spark.read
      .option("pushDownOffset", "false")
      .option("pushDownLimit", "false")
      .table("h2.test.employee")
      .where($"dept" === 1)
      .offset(1)
      .limit(1)
    checkLimitRemoved(df4, false)
    checkOffsetRemoved(df4, false)
    checkPushedInfo(df4,
      "[DEPT IS NOT NULL, DEPT = 1]",
      "ReadSchema:")
    checkAnswer(df4, Seq(Row(1, "cathy", 9000.00, 1200.0, false)))

    val df5 = spark.read
      .table("h2.test.employee")
      .where($"dept" === 1)
      .sort($"salary")
      .offset(1)
      .limit(1)
    checkLimitRemoved(df5)
    checkOffsetRemoved(df5)
    checkPushedInfo(df5,
      "PushedFilters: [DEPT IS NOT NULL, DEPT = 1]",
      "PushedOffset: OFFSET 1",
      "PushedTopN: ORDER BY [SALARY ASC NULLS FIRST] LIMIT 2",
      "ReadSchema:")
    checkAnswer(df5, Seq(Row(1, "amy", 10000.00, 1000.0, true)))

    val df6 = spark.read
      .option("pushDownOffset", "false")
      .table("h2.test.employee")
      .where($"dept" === 1)
      .sort($"salary")
      .offset(1)
      .limit(1)
    checkLimitRemoved(df6)
    checkOffsetRemoved(df6, false)
    checkPushedInfo(df6,
      "[DEPT IS NOT NULL, DEPT = 1]",
      "PushedTopN: ORDER BY [SALARY ASC NULLS FIRST] LIMIT 2",
      "ReadSchema:")
    checkAnswer(df6, Seq(Row(1, "amy", 10000.00, 1000.0, true)))

    val df7 = spark.read
      .option("pushDownLimit", "false")
      .table("h2.test.employee")
      .where($"dept" === 1)
      .sort($"salary")
      .offset(1)
      .limit(1)
    checkLimitRemoved(df7, false)
    checkOffsetRemoved(df7, false)
    checkPushedInfo(df7,
      "PushedFilters: [DEPT IS NOT NULL, DEPT = 1]",
      "ReadSchema:")
    checkAnswer(df7, Seq(Row(1, "amy", 10000.00, 1000.0, true)))

    val df8 = spark.read
      .option("pushDownOffset", "false")
      .option("pushDownLimit", "false")
      .table("h2.test.employee")
      .where($"dept" === 1)
      .sort($"salary")
      .offset(1)
      .limit(1)
    checkLimitRemoved(df8, false)
    checkOffsetRemoved(df8, false)
    checkPushedInfo(df8,
      "PushedFilters: [DEPT IS NOT NULL, DEPT = 1]",
      "ReadSchema:")
    checkAnswer(df8, Seq(Row(1, "amy", 10000.00, 1000.0, true)))

    val df9 = spark.read
      .option("partitionColumn", "dept")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "2")
      .table("h2.test.employee")
      .filter($"dept" > 1)
      .offset(1)
      .limit(1)
    checkLimitRemoved(df9, false)
    checkOffsetRemoved(df9, false)
    checkPushedInfo(df9,
      "PushedFilters: [DEPT IS NOT NULL, DEPT > 1]",
      "PushedLimit: LIMIT 2",
      "ReadSchema:")
    checkAnswer(df9, Seq(Row(2, "david", 10000.00, 1300.0, true)))

    val df10 = sql("SELECT dept, sum(salary) FROM h2.test.employee group by dept LIMIT 1 OFFSET 1")
    checkAggregateRemoved(df10)
    checkLimitRemoved(df10)
    checkOffsetRemoved(df10)
    checkPushedInfo(df10,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedGroupByExpressions: [DEPT]",
      "PushedFilters: []",
      "PushedLimit: LIMIT 2",
      "PushedOffset: OFFSET 1")
    checkAnswer(df10, Seq(Row(2, 22000.00)))

    val name = udf { (x: String) => x.matches("cat|dav|amy") }
    val sub = udf { (x: String) => x.substring(0, 3) }
    val df11 = spark.read
      .table("h2.test.employee")
      .select($"SALARY", $"BONUS", sub($"NAME").as("shortName"))
      .filter(name($"shortName"))
      .offset(1)
      .limit(1)
    checkLimitRemoved(df11, false)
    checkOffsetRemoved(df11, false)
    checkPushedInfo(df11, "PushedFilters: []")
    checkAnswer(df11, Seq(Row(9000.00, 1200.0, "cat")))
  }

  private def checkSortRemoved(df: DataFrame, removed: Boolean = true): Unit = {
    val sorts = df.queryExecution.optimizedPlan.collectFirst {
      case s: Sort => s
    }
    if (removed) {
      assert(sorts.isEmpty)
    } else {
      assert(sorts.nonEmpty)
    }
  }

  test("simple scan with top N") {
    val df1 = spark.read
      .table("h2.test.employee")
      .sort("salary")
      .limit(1)
    checkSortRemoved(df1)
    checkLimitRemoved(df1)
    checkPushedInfo(df1,
      "PushedFilters: []",
      "PushedTopN: ORDER BY [SALARY ASC NULLS FIRST] LIMIT 1")
    checkAnswer(df1, Seq(Row(1, "cathy", 9000.00, 1200.0, false)))

    val df2 = spark.read
      .option("partitionColumn", "dept")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "1")
      .table("h2.test.employee")
      .where($"dept" === 1)
      .orderBy($"salary")
      .limit(1)
    checkSortRemoved(df2)
    checkLimitRemoved(df2)
    checkPushedInfo(df2,
      "PushedFilters: [DEPT IS NOT NULL, DEPT = 1]",
      "PushedTopN: ORDER BY [SALARY ASC NULLS FIRST] LIMIT 1")
    checkAnswer(df2, Seq(Row(1, "cathy", 9000.00, 1200.0, false)))

    val df3 = spark.read
      .option("partitionColumn", "dept")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "2")
      .table("h2.test.employee")
      .filter($"dept" > 1)
      .orderBy($"salary".desc)
      .limit(1)
    checkSortRemoved(df3, false)
    checkLimitRemoved(df3, false)
    checkPushedInfo(df3,
      "PushedFilters: [DEPT IS NOT NULL, DEPT > 1]",
      "PushedTopN: ORDER BY [SALARY DESC NULLS LAST] LIMIT 1")
    checkAnswer(df3, Seq(Row(2, "alex", 12000.00, 1200.0, false)))

    val df4 =
      sql("SELECT name FROM h2.test.employee WHERE dept > 1 ORDER BY salary NULLS LAST LIMIT 1")
    checkSchemaNames(df4, Seq("NAME"))
    checkSortRemoved(df4)
    checkLimitRemoved(df4)
    checkPushedInfo(df4,
      "PushedFilters: [DEPT IS NOT NULL, DEPT > 1]",
      "PushedTopN: ORDER BY [SALARY ASC NULLS LAST] LIMIT 1")
    checkAnswer(df4, Seq(Row("david")))

    val df5 = spark.read.table("h2.test.employee")
      .where($"dept" === 1).orderBy($"salary")
    checkSortRemoved(df5, false)
    checkPushedInfo(df5, "PushedFilters: [DEPT IS NOT NULL, DEPT = 1]")
    checkAnswer(df5,
      Seq(Row(1, "cathy", 9000.00, 1200.0, false), Row(1, "amy", 10000.00, 1000.0, true)))

    val name = udf { (x: String) => x.matches("cat|dav|amy") }
    val sub = udf { (x: String) => x.substring(0, 3) }
    val df6 = spark.read
      .table("h2.test.employee")
      .select($"SALARY", $"BONUS", sub($"NAME").as("shortName"))
      .filter(name($"shortName"))
      .sort($"SALARY".desc)
      .limit(1)
    // LIMIT is pushed down only if all the filters are pushed down
    checkSortRemoved(df6, false)
    checkLimitRemoved(df6, false)
    checkPushedInfo(df6, "PushedFilters: []")
    checkAnswer(df6, Seq(Row(10000.00, 1000.0, "amy")))

    val df7 = spark.read
      .table("h2.test.employee")
      .sort(sub($"NAME"))
      .limit(1)
    checkSortRemoved(df7, false)
    checkLimitRemoved(df7, false)
    checkPushedInfo(df7, "PushedFilters: []")
    checkAnswer(df7, Seq(Row(2, "alex", 12000.00, 1200.0, false)))

    val df8 = spark.read
      .table("h2.test.employee")
      .select($"DEPT", $"name", $"SALARY",
        when(($"SALARY" > 8000).and($"SALARY" < 10000), $"salary").otherwise(0).as("key"))
      .sort("key", "dept", "SALARY")
      .limit(3)
    checkSortRemoved(df8)
    checkLimitRemoved(df8)
    checkPushedInfo(df8,
      "PushedFilters: []",
      "PushedTopN: ORDER BY " +
        "[CASE WHEN (SALARY > 8000.00) AND (SALARY < 10000.00) THEN SALARY ELSE 0.00 END" +
        " ASC NULLS FIRST, DEPT ASC NULLS FIRST, SALARY ASC NULLS FIRST] LIMIT 3")
    checkAnswer(df8,
      Seq(Row(1, "amy", 10000, 0), Row(2, "david", 10000, 0), Row(2, "alex", 12000, 0)))

    val df9 = spark.read
      .option("partitionColumn", "dept")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "2")
      .table("h2.test.employee")
      .select($"DEPT", $"name", $"SALARY",
        when(($"SALARY" > 8000).and($"SALARY" < 10000), $"salary").otherwise(0).as("key"))
      .orderBy($"key", $"dept", $"SALARY")
      .limit(3)
    checkSortRemoved(df9, false)
    checkLimitRemoved(df9, false)
    checkPushedInfo(df9,
      "PushedFilters: []",
      "PushedTopN: ORDER BY " +
        "[CASE WHEN (SALARY > 8000.00) AND (SALARY < 10000.00) THEN SALARY ELSE 0.00 END " +
        "ASC NULLS FIRST, DEPT ASC NULLS FIRST, SALARY ASC NULLS FIRST] LIMIT 3")
    checkAnswer(df9,
      Seq(Row(1, "amy", 10000, 0), Row(2, "david", 10000, 0), Row(2, "alex", 12000, 0)))
  }

  test("simple scan with top N: order by with alias") {
    val df1 = spark.read
      .table("h2.test.employee")
      .select($"NAME", $"SALARY".as("mySalary"))
      .sort("mySalary")
      .limit(1)
    checkSortRemoved(df1)
    checkPushedInfo(df1,
      "PushedFilters: []",
      "PushedTopN: ORDER BY [SALARY ASC NULLS FIRST] LIMIT 1")
    checkAnswer(df1, Seq(Row("cathy", 9000.00)))

    val df2 = spark.read
      .table("h2.test.employee")
      .select($"DEPT", $"NAME", $"SALARY".as("mySalary"))
      .filter($"DEPT" > 1)
      .sort("mySalary")
      .limit(1)
    checkSortRemoved(df2)
    checkPushedInfo(df2,
      "PushedFilters: [DEPT IS NOT NULL, DEPT > 1]",
      "PushedTopN: ORDER BY [SALARY ASC NULLS FIRST] LIMIT 1")
    checkAnswer(df2, Seq(Row(2, "david", 10000.00)))
  }

  test("SPARK-61870: a scan with a pushed aggregate reads the same rows again") {
    val agg = spark.read.table("h2.test.employee").groupBy("DEPT").sum("SALARY")
    checkAggregateRemoved(agg)
    val scan = scanOf(agg)
    assert(scan.repeatableRead && !scan.onlyRowWisePushdowns)
  }

  test("SPARK-61870: a scan with a pushed aggregate function that is not deterministic does not " +
    "read the same rows again") {
    JdbcDialects.unregisterDialect(h2Dialect)
    try {
      JdbcDialects.registerDialect(testH2Dialect)
      withTempPath { dir =>
        val factPath = dir.getCanonicalPath
        spark.range(10).selectExpr("id", "IF(id % 2 = 0, 'fred', 'mary') AS name")
          .write.parquet(factPath)
        // A JDBC scan reports no statistics, so a small default size lets it be a creation side.
        withSQLConf(SQLConf.DEFAULT_SIZE_IN_BYTES.key -> "1000",
            SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
            SQLConf.RUNTIME_BLOOM_FILTER_APPLICATION_SIDE_SCAN_SIZE_THRESHOLD.key -> "1",
            SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "false") {
          Seq("my_avg" -> true, "my_nondeterministic_avg" -> false).foreach {
            case (f, repeatable) =>
              val df = sql(s"SELECT name, h2.$f(id) AS v FROM h2.test.people GROUP BY name")
              checkAggregateRemoved(df)
              assert(scanOf(df).isRepeatableRead == repeatable, f)
              // `v > 0` keeps every group but is a selective `Filter` above the scan, and the
              // bloom filter's subquery would read the scan again.
              val joined = df.where("v > 0").join(spark.read.parquet(factPath), "name")
              val plan = joined.queryExecution.optimizedPlan
              val hasBloomFilter = plan.exists(_.expressions.exists(_.exists {
                case _: BloomFilterMightContain => true
                case _ => false
              }))
              assert(hasBloomFilter == repeatable, s"$f:\n$plan")
          }
        }
      }
    } finally {
      JdbcDialects.unregisterDialect(testH2Dialect)
      JdbcDialects.registerDialect(h2Dialect)
    }
  }

  test("scan with aggregate push-down, top N push-down and offset push-down") {
    val df1 = spark.read
      .table("h2.test.employee")
      .groupBy("DEPT").sum("SALARY")
      .orderBy("DEPT")

    val paging1 = df1.offset(1).limit(1)
    checkSortRemoved(paging1)
    checkLimitRemoved(paging1)
    checkPushedInfo(paging1,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedGroupByExpressions: [DEPT]",
      "PushedFilters: []",
      "PushedOffset: OFFSET 1",
      "PushedTopN: ORDER BY [DEPT ASC NULLS FIRST] LIMIT 2")
    checkAnswer(paging1, Seq(Row(2, 22000.00)))

    val topN1 = df1.limit(1)
    checkSortRemoved(topN1)
    checkLimitRemoved(topN1)
    // A pushed top N lets the source pick other rows on a second read.
    assert(!scanOf(topN1).isRepeatableRead)
    checkPushedInfo(topN1,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedGroupByExpressions: [DEPT]",
      "PushedFilters: []",
      "PushedTopN: ORDER BY [DEPT ASC NULLS FIRST] LIMIT 1")
    checkAnswer(topN1, Seq(Row(1, 19000.00)))

    val df2 = spark.read
      .table("h2.test.employee")
      .select($"DEPT".cast("string").as("my_dept"), $"SALARY")
      .groupBy("my_dept").sum("SALARY")
      .orderBy("my_dept")

    val paging2 = df2.offset(1).limit(1)
    checkSortRemoved(paging2)
    checkLimitRemoved(paging2)
    checkPushedInfo(paging2,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedGroupByExpressions: [CAST(DEPT AS string)]",
      "PushedFilters: []",
      "PushedOffset: OFFSET 1",
      "PushedTopN: ORDER BY [CAST(DEPT AS string) ASC NULLS FIRST] LIMIT 2")
    checkAnswer(paging2, Seq(Row("2", 22000.00)))

    val topN2 = df2.limit(1)
    checkSortRemoved(topN2)
    checkLimitRemoved(topN2)
    checkPushedInfo(topN2,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedGroupByExpressions: [CAST(DEPT AS string)]",
      "PushedFilters: []",
      "PushedTopN: ORDER BY [CAST(DEPT AS string) ASC NULLS FIRST] LIMIT 1")
    checkAnswer(topN2, Seq(Row("1", 19000.00)))

    val df3 = spark.read
      .table("h2.test.employee")
      .groupBy("dept").sum("SALARY")
      .orderBy($"dept".cast("string"))

    val paging3 = df3.offset(1).limit(1)
    checkSortRemoved(paging3)
    checkLimitRemoved(paging3)
    checkPushedInfo(paging3,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedGroupByExpressions: [DEPT]",
      "PushedFilters: []",
      "PushedOffset: OFFSET 1",
      "PushedTopN: ORDER BY [CAST(DEPT AS string) ASC NULLS FIRST] LIMIT 2")
    checkAnswer(paging3, Seq(Row(2, 22000.00)))

    val topN3 = df3.limit(1)
    checkSortRemoved(topN3)
    checkLimitRemoved(topN3)
    checkPushedInfo(topN3,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedGroupByExpressions: [DEPT]",
      "PushedFilters: []",
      "PushedTopN: ORDER BY [CAST(DEPT AS string) ASC NULLS FIRST] LIMIT 1")
    checkAnswer(topN3, Seq(Row(1, 19000.00)))

    val df4 = spark.read
      .table("h2.test.employee")
      .groupBy("DEPT", "IS_MANAGER").sum("SALARY")
      .orderBy("DEPT", "IS_MANAGER")

    val paging4 = df4.offset(1).limit(1)
    checkSortRemoved(paging4)
    checkLimitRemoved(paging4)
    checkPushedInfo(paging4,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedGroupByExpressions: [DEPT, IS_MANAGER]",
      "PushedFilters: []",
      "PushedOffset: OFFSET 1",
      "PushedTopN: ORDER BY [DEPT ASC NULLS FIRST, IS_MANAGER ASC NULLS FIRST] LIMIT 2")
    checkAnswer(paging4, Seq(Row(1, true, 10000.00)))

    val topN4 = df4.limit(1)
    checkSortRemoved(topN4)
    checkLimitRemoved(topN4)
    checkPushedInfo(topN4,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedGroupByExpressions: [DEPT, IS_MANAGER]",
      "PushedFilters: []",
      "PushedTopN: ORDER BY [DEPT ASC NULLS FIRST, IS_MANAGER ASC NULLS FIRST] LIMIT 1")
    checkAnswer(topN4, Seq(Row(1, false, 9000.00)))

    val df5 = spark.read
      .table("h2.test.employee")
      .select($"SALARY", $"IS_MANAGER", $"DEPT".cast("string").as("my_dept"))
      .groupBy("my_dept", "IS_MANAGER").sum("SALARY")
      .orderBy("my_dept", "IS_MANAGER")

    val paging5 = df5.offset(1).limit(1)
    checkSortRemoved(paging5)
    checkLimitRemoved(paging5)
    checkPushedInfo(paging5,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedGroupByExpressions: [CAST(DEPT AS string), IS_MANAGER]",
      "PushedFilters: []",
      "PushedOffset: OFFSET 1",
      "PushedTopN: " +
        "ORDER BY [CAST(DEPT AS string) ASC NULLS FIRST, IS_MANAGER ASC NULLS FIRST] LIMIT 2")
    checkAnswer(paging5, Seq(Row("1", true, 10000.00)))

    val topN5 = df5.limit(1)
    checkSortRemoved(topN5)
    checkLimitRemoved(topN5)
    checkPushedInfo(topN5,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedGroupByExpressions: [CAST(DEPT AS string), IS_MANAGER]",
      "PushedFilters: []",
      "PushedTopN: " +
        "ORDER BY [CAST(DEPT AS string) ASC NULLS FIRST, IS_MANAGER ASC NULLS FIRST] LIMIT 1")
    checkAnswer(topN5, Seq(Row("1", false, 9000.00)))

    val df6 = spark.read
      .table("h2.test.employee")
      .select($"DEPT", $"SALARY")
      .groupBy("dept").agg(sum("SALARY"))
      .orderBy(sum("SALARY"))

    val paging6 = df6.offset(1).limit(1)
    checkSortRemoved(paging6)
    checkLimitRemoved(paging6)
    checkPushedInfo(paging6,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedGroupByExpressions: [DEPT]",
      "PushedFilters: []",
      "PushedOffset: OFFSET 1",
      "PushedTopN: ORDER BY [SUM(SALARY) ASC NULLS FIRST] LIMIT 2")
    checkAnswer(paging6, Seq(Row(1, 19000.00)))

    val topN6 = df6.limit(1)
    checkSortRemoved(topN6)
    checkLimitRemoved(topN6)
    checkPushedInfo(topN6,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedGroupByExpressions: [DEPT]",
      "PushedFilters: []",
      "PushedTopN: ORDER BY [SUM(SALARY) ASC NULLS FIRST] LIMIT 1")
    checkAnswer(topN6, Seq(Row(6, 12000.00)))

    val df7 = spark.read
      .table("h2.test.employee")
      .select($"DEPT", $"SALARY")
      .groupBy("dept").agg(sum("SALARY").as("total"))
      .orderBy("total")

    val paging7 = df7.offset(1).limit(1)
    checkSortRemoved(paging7)
    checkLimitRemoved(paging7)
    checkPushedInfo(paging7,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedGroupByExpressions: [DEPT]",
      "PushedFilters: []",
      "PushedOffset: OFFSET 1",
      "PushedTopN: ORDER BY [SUM(SALARY) ASC NULLS FIRST] LIMIT 2")
    checkAnswer(paging7, Seq(Row(1, 19000.00)))

    val topN7 = df7.limit(1)
    checkSortRemoved(topN7)
    checkLimitRemoved(topN7)
    checkPushedInfo(topN7,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedGroupByExpressions: [DEPT]",
      "PushedFilters: []",
      "PushedTopN: ORDER BY [SUM(SALARY) ASC NULLS FIRST] LIMIT 1")
    checkAnswer(topN7, Seq(Row(6, 12000.00)))
  }

  test("scan with filter push-down") {
    val df = spark.table("h2.test.people").filter($"id" > 1)
    checkFiltersRemoved(df)
    checkPushedInfo(df, "PushedFilters: [ID IS NOT NULL, ID > 1]")
    checkAnswer(df, Row("mary", 2))

    val df2 = spark.table("h2.test.employee").filter($"name".isin("amy", "cathy"))
    checkFiltersRemoved(df2)
    checkPushedInfo(df2, "PushedFilters: [NAME IN ('amy', 'cathy')]")
    checkAnswer(df2, Seq(Row(1, "amy", 10000, 1000, true), Row(1, "cathy", 9000, 1200, false)))

    val df3 = spark.table("h2.test.employee").filter($"name".startsWith("a"))
    checkFiltersRemoved(df3)
    checkPushedInfo(df3, raw"PushedFilters: [NAME IS NOT NULL, NAME LIKE 'a%' ESCAPE '\']")
    checkAnswer(df3, Seq(Row(1, "amy", 10000, 1000, true), Row(2, "alex", 12000, 1200, false)))

    val df4 = spark.table("h2.test.employee").filter($"is_manager")
    checkFiltersRemoved(df4)
    checkPushedInfo(df4, "PushedFilters: [IS_MANAGER IS NOT NULL, IS_MANAGER = true]")
    checkAnswer(df4, Seq(Row(1, "amy", 10000, 1000, true), Row(2, "david", 10000, 1300, true),
      Row(6, "jen", 12000, 1200, true)))

    val df5 = spark.table("h2.test.employee").filter($"is_manager".and($"salary" > 10000))
    checkFiltersRemoved(df5)
    checkPushedInfo(df5,
      "PushedFilters: [IS_MANAGER IS NOT NULL, SALARY IS NOT NULL",
      "IS_MANAGER = true, SALARY > 10000.00]")
    checkAnswer(df5, Seq(Row(6, "jen", 12000, 1200, true)))

    val df6 = spark.table("h2.test.employee").filter($"is_manager".or($"salary" > 10000))
    checkFiltersRemoved(df6)
    checkPushedInfo(df6, "PushedFilters: [(IS_MANAGER = true) OR (SALARY > 10000.00)]")
    checkAnswer(df6, Seq(Row(1, "amy", 10000, 1000, true), Row(2, "alex", 12000, 1200, false),
      Row(2, "david", 10000, 1300, true), Row(6, "jen", 12000, 1200, true)))

    val df7 = spark.table("h2.test.employee").filter(not($"is_manager") === true)
    checkFiltersRemoved(df7)
    checkPushedInfo(df7, "PushedFilters: [IS_MANAGER IS NOT NULL, NOT (IS_MANAGER = true)]")
    checkAnswer(df7, Seq(Row(1, "cathy", 9000, 1200, false), Row(2, "alex", 12000, 1200, false)))

    val df8 = spark.table("h2.test.employee").filter($"is_manager" === true)
    checkFiltersRemoved(df8)
    checkPushedInfo(df8, "PushedFilters: [IS_MANAGER IS NOT NULL, IS_MANAGER = true]")
    checkAnswer(df8, Seq(Row(1, "amy", 10000, 1000, true),
      Row(2, "david", 10000, 1300, true), Row(6, "jen", 12000, 1200, true)))

    val df9 = spark.table("h2.test.employee")
      .filter(when($"dept" > 1, true).when($"is_manager", false).otherwise($"dept" > 3))
    checkFiltersRemoved(df9)
    checkPushedInfo(df9,
      "PushedFilters: [CASE WHEN DEPT > 1 THEN TRUE",
      "WHEN IS_MANAGER = true THEN FALSE ELSE DEPT > 3 END]")
    checkAnswer(df9, Seq(Row(2, "alex", 12000, 1200, false),
      Row(2, "david", 10000, 1300, true), Row(6, "jen", 12000, 1200, true)))

    val df10 = spark.table("h2.test.people")
      .select($"NAME".as("myName"), $"ID".as("myID"))
      .filter($"myID" > 1)
    checkFiltersRemoved(df10)
    checkPushedInfo(df10, "PushedFilters: [ID IS NOT NULL, ID > 1]")
    checkAnswer(df10, Row("mary", 2))

    // RAND(1) is non-deterministic, so (SPARK-58207) it is not pushed down and stays as a
    // post-scan filter. RAND(1) < bonus is trivially true for the matching row (bonus = 1300 >= 1).
    val df11 = sql(
      """
        |SELECT * FROM h2.test.employee
        |WHERE GREATEST(bonus, 1100) > 1200 AND RAND(1) < bonus
        |""".stripMargin)
    checkFiltersRemoved(df11, removed = false)
    checkPushedInfo(df11, "PushedFilters: " +
      "[BONUS IS NOT NULL, (GREATEST(BONUS, 1100.0)) > 1200.0]")
    checkAnswer(df11, Row(2, "david", 10000, 1300, true))

    val df12 = sql(
      """
        |SELECT * FROM h2.test.employee
        |WHERE IF(SALARY > 10000, SALARY, LEAST(SALARY, 1000)) > 1200
        |""".stripMargin)
    checkFiltersRemoved(df12)
    checkPushedInfo(df12, "PushedFilters: " +
      "[(CASE WHEN SALARY > 10000.00 THEN SALARY ELSE LEAST(SALARY, 1000.00) END) > 1200.00]")
    checkAnswer(df12, Seq(Row(2, "alex", 12000, 1200, false), Row(6, "jen", 12000, 1200, true)))

    val df13 = spark.table("h2.test.employee")
      .filter(logarithm($"bonus") > 7)
      .filter(exp($"bonus") > 0)
      .filter(pow($"bonus", 2) === 1440000)
      .filter(sqrt($"bonus") > 34)
      .filter(floor($"bonus") === 1200)
      .filter(ceil($"bonus") === 1200)
    checkFiltersRemoved(df13)
    checkPushedInfo(df13, "PushedFilters: " +
      "[BONUS IS NOT NULL, LN(BONUS) > 7.0, EXP(BONUS) > 0.0, (POWER(BONUS, 2.0)) = 1440000.0, " +
      "SQRT(BONUS) > 34.0, FLOOR(BONUS) = 1200, CEIL(BONUS) = 1200],")
    checkAnswer(df13, Seq(Row(1, "cathy", 9000, 1200, false),
      Row(2, "alex", 12000, 1200, false), Row(6, "jen", 12000, 1200, true)))

    // H2 does not support width_bucket
    val df14 = sql(
      """
        |SELECT * FROM h2.test.employee
        |WHERE width_bucket(bonus, 1, 6, 3) > 4
        |""".stripMargin)
    checkFiltersRemoved(df14, false)
    checkPushedInfo(df14, "PushedFilters: [BONUS IS NOT NULL]")
    checkAnswer(df14, Seq.empty[Row])

    val df15 = spark.table("h2.test.employee")
      .filter(logarithm(2, $"bonus") > 10)
      .filter(log10($"bonus") > 3)
      .filter(round($"bonus") === 1200)
      .filter(degrees($"bonus") > 68754)
      .filter(radians($"bonus") > 20)
      .filter(signum($"bonus") === 1)
    checkFiltersRemoved(df15)
    checkPushedInfo(df15, "PushedFilters: " +
      "[BONUS IS NOT NULL, (LOG(2.0, BONUS)) > 10.0, LOG10(BONUS) > 3.0, " +
      "(ROUND(BONUS, 0)) = 1200.0, DEGREES(BONUS) > 68754.0, RADIANS(BONUS) > 20.0, " +
      "SIGN(BONUS) = 1.0],")
    checkAnswer(df15, Seq(Row(1, "cathy", 9000, 1200, false),
      Row(2, "alex", 12000, 1200, false), Row(6, "jen", 12000, 1200, true)))

    val df16 = spark.table("h2.test.employee_bonus")
      .filter(sin($"bonus") < -0.08)
      .filter(sinh($"bonus") > 200)
      .filter(cos($"bonus") > 0.9)
      .filter(cosh($"bonus") > 200)
      .filter(tan($"bonus") < -0.08)
      .filter(tanh($"bonus") === 1)
      .filter(cot($"bonus") < -11)
      .filter(asin($"factor") > 0.13)
      .filter(acos($"factor") < 1.47)
      .filter(atan($"bonus") > 1.4)
      .filter(atan2($"bonus", $"bonus") > 0.7)
    checkFiltersRemoved(df16)
    checkPushedInfo(df16, "PushedFilters: [" +
      "BONUS IS NOT NULL, FACTOR IS NOT NULL, SIN(BONUS) < -0.08, SINH(BONUS) > 200.0, " +
      "COS(BONUS) > 0.9, COSH(BONUS) > 200.0, TAN(BONUS) < -0.08, TANH(BONUS) = 1.0, " +
      "COT(BONUS) < -11.0, ASIN(FACTOR) > 0.13, ACOS(FACTOR) < 1.47, ATAN(BONUS) > 1.4, " +
      "(ATAN2(BONUS, BONUS)) > 0.7],")
    checkAnswer(df16, Seq(Row("cathy", 8000, 1200, 0.15)))

    // H2 does not support log2, asinh, acosh, atanh, cbrt
    val df17 = sql(
      """
        |SELECT * FROM h2.test.employee
        |WHERE log2(dept) > 2.5
        |AND asinh(bonus / salary) > 0.09
        |AND acosh(dept) > 2.4
        |AND atanh(bonus / salary) > 0.1
        |AND cbrt(dept) > 1.8
        |""".stripMargin)
    checkFiltersRemoved(df17, false)
    checkPushedInfo(df17,
      "PushedFilters: [DEPT IS NOT NULL, BONUS IS NOT NULL, SALARY IS NOT NULL]")
    checkAnswer(df17, Seq(Row(6, "jen", 12000, 1200, true)))
  }

  test("SPARK-48943: arguments for asin and acos are invalid (< -1 || > 1) in H2") {
    val df1 = spark.table("h2.test.employee").filter(acos($"bonus") > 1.4)
    val e1 = intercept[SparkException] {
      checkAnswer(df1, Seq(Row(1, "cathy", 9000, 1200, false)))
    }
    assert(e1.getCause.getClass === classOf[org.h2.jdbc.JdbcSQLDataException])
    assert(e1.getCause.getMessage.contains("Invalid value")
      && e1.getCause.getMessage.contains("ACOS"))

    val df2 = spark.table("h2.test.employee").filter(asin($"bonus") > 0.1)
    val e2 = intercept[SparkException] {
      checkAnswer(df2, Seq(Row(1, "cathy", 9000, 1200, false)))
    }
    assert(e2.getCause.getClass === classOf[org.h2.jdbc.JdbcSQLDataException])
    assert(e2.getCause.getMessage.contains("Invalid value")
      && e2.getCause.getMessage.contains("ASIN"))
  }

  test("SPARK-38432: escape the single quote, _ and % for DS V2 pushdown") {
    val df1 = spark.table("h2.test.address").filter($"email".startsWith("abc_"))
    checkFiltersRemoved(df1)
    checkPushedInfo(df1, raw"PushedFilters: [EMAIL IS NOT NULL, EMAIL LIKE 'abc\_%' ESCAPE '\']")
    checkAnswer(df1,
      Seq(Row("abc_%def@gmail.com"), Row("abc_'%def@gmail.com"), Row("abc_def@gmail.com")))

    val df2 = spark.table("h2.test.address").filter($"email".startsWith("abc%"))
    checkFiltersRemoved(df2)
    checkPushedInfo(df2, raw"PushedFilters: [EMAIL IS NOT NULL, EMAIL LIKE 'abc\%%' ESCAPE '\']")
    checkAnswer(df2, Seq(Row("abc%_def@gmail.com"), Row("abc%def@gmail.com")))

    val df3 = spark.table("h2.test.address").filter($"email".startsWith("abc%_"))
    checkFiltersRemoved(df3)
    checkPushedInfo(df3, raw"PushedFilters: [EMAIL IS NOT NULL, EMAIL LIKE 'abc\%\_%' ESCAPE '\']")
    checkAnswer(df3, Seq(Row("abc%_def@gmail.com")))

    val df4 = spark.table("h2.test.address").filter($"email".startsWith("abc_%"))
    checkFiltersRemoved(df4)
    checkPushedInfo(df4, raw"PushedFilters: [EMAIL IS NOT NULL, EMAIL LIKE 'abc\_\%%' ESCAPE '\']")
    checkAnswer(df4, Seq(Row("abc_%def@gmail.com")))

    val df5 = spark.table("h2.test.address").filter($"email".startsWith("abc_'%"))
    checkFiltersRemoved(df5)
    checkPushedInfo(df5,
      raw"PushedFilters: [EMAIL IS NOT NULL, EMAIL LIKE 'abc\_''\%%' ESCAPE '\']")
    checkAnswer(df5, Seq(Row("abc_'%def@gmail.com")))

    val df6 = spark.table("h2.test.address").filter($"email".endsWith("_def@gmail.com"))
    checkFiltersRemoved(df6)
    checkPushedInfo(df6,
      raw"PushedFilters: [EMAIL IS NOT NULL, EMAIL LIKE '%\_def@gmail.com' ESCAPE '\']")
    checkAnswer(df6, Seq(Row("abc%_def@gmail.com"), Row("abc_def@gmail.com")))

    val df7 = spark.table("h2.test.address").filter($"email".endsWith("%def@gmail.com"))
    checkFiltersRemoved(df7)
    checkPushedInfo(df7,
      raw"PushedFilters: [EMAIL IS NOT NULL, EMAIL LIKE '%\%def@gmail.com' ESCAPE '\']")
    checkAnswer(df7,
      Seq(Row("abc%def@gmail.com"), Row("abc_%def@gmail.com"), Row("abc_'%def@gmail.com")))

    val df8 = spark.table("h2.test.address").filter($"email".endsWith("%_def@gmail.com"))
    checkFiltersRemoved(df8)
    checkPushedInfo(df8,
      raw"PushedFilters: [EMAIL IS NOT NULL, EMAIL LIKE '%\%\_def@gmail.com' ESCAPE '\']")
    checkAnswer(df8, Seq(Row("abc%_def@gmail.com")))

    val df9 = spark.table("h2.test.address").filter($"email".endsWith("_%def@gmail.com"))
    checkFiltersRemoved(df9)
    checkPushedInfo(df9,
      raw"PushedFilters: [EMAIL IS NOT NULL, EMAIL LIKE '%\_\%def@gmail.com' ESCAPE '\']")
    checkAnswer(df9, Seq(Row("abc_%def@gmail.com")))

    val df10 = spark.table("h2.test.address").filter($"email".endsWith("_'%def@gmail.com"))
    checkFiltersRemoved(df10)
    checkPushedInfo(df10,
      raw"PushedFilters: [EMAIL IS NOT NULL, EMAIL LIKE '%\_''\%def@gmail.com' ESCAPE '\']")
    checkAnswer(df10, Seq(Row("abc_'%def@gmail.com")))

    val df11 = spark.table("h2.test.address").filter($"email".contains("c_d"))
    checkFiltersRemoved(df11)
    checkPushedInfo(df11, raw"PushedFilters: [EMAIL IS NOT NULL, EMAIL LIKE '%c\_d%' ESCAPE '\']")
    checkAnswer(df11, Seq(Row("abc_def@gmail.com")))

    val df12 = spark.table("h2.test.address").filter($"email".contains("c%d"))
    checkFiltersRemoved(df12)
    checkPushedInfo(df12, raw"PushedFilters: [EMAIL IS NOT NULL, EMAIL LIKE '%c\%d%' ESCAPE '\']")
    checkAnswer(df12, Seq(Row("abc%def@gmail.com")))

    val df13 = spark.table("h2.test.address").filter($"email".contains("c%_d"))
    checkFiltersRemoved(df13)
    checkPushedInfo(df13,
      raw"PushedFilters: [EMAIL IS NOT NULL, EMAIL LIKE '%c\%\_d%' ESCAPE '\']")
    checkAnswer(df13, Seq(Row("abc%_def@gmail.com")))

    val df14 = spark.table("h2.test.address").filter($"email".contains("c_%d"))
    checkFiltersRemoved(df14)
    checkPushedInfo(df14,
      raw"PushedFilters: [EMAIL IS NOT NULL, EMAIL LIKE '%c\_\%d%' ESCAPE '\']")
    checkAnswer(df14, Seq(Row("abc_%def@gmail.com")))

    val df15 = spark.table("h2.test.address").filter($"email".contains("c_'%d"))
    checkFiltersRemoved(df15)
    checkPushedInfo(df15,
      raw"PushedFilters: [EMAIL IS NOT NULL, EMAIL LIKE '%c\_''\%d%' ESCAPE '\']")
    checkAnswer(df15, Seq(Row("abc_'%def@gmail.com")))

    // Backslash in the value must be escaped since '\' is the LIKE escape character
    val df16 = spark.table("h2.test.address").filter($"email".startsWith("abc\\"))
    checkFiltersRemoved(df16)
    checkPushedInfo(df16,
      raw"PushedFilters: [EMAIL IS NOT NULL, EMAIL LIKE 'abc\\%' ESCAPE '\']")
    checkAnswer(df16, Seq(Row("abc\\def@gmail.com")))

    val df17 = spark.table("h2.test.address").filter($"email".endsWith("\\def@gmail.com"))
    checkFiltersRemoved(df17)
    checkPushedInfo(df17,
      raw"PushedFilters: [EMAIL IS NOT NULL, EMAIL LIKE '%\\def@gmail.com' ESCAPE '\']")
    checkAnswer(df17, Seq(Row("abc\\def@gmail.com")))

    val df18 = spark.table("h2.test.address").filter($"email".contains("c\\d"))
    checkFiltersRemoved(df18)
    checkPushedInfo(df18,
      raw"PushedFilters: [EMAIL IS NOT NULL, EMAIL LIKE '%c\\d%' ESCAPE '\']")
    checkAnswer(df18, Seq(Row("abc\\def@gmail.com")))
  }

  test("SPARK-57500: startsWith with a column pattern is evaluated in Spark") {
    val df = spark.table("h2.test.address").filter($"email".startsWith($"email"))
    checkFiltersRemoved(df, false)
    checkAnswer(df, spark.table("h2.test.address"))
  }

  test("SPARK-62676: exact decimal comparisons keep a pushed rounding cast comparison") {
    withConnection { conn =>
      conn.prepareStatement(
        "CREATE TABLE \"test\".\"decimal_compare\" (id INTEGER, a NUMERIC(38, 6), " +
          "b NUMERIC(38, 3))").executeUpdate()
      conn.prepareStatement("INSERT INTO \"test\".\"decimal_compare\" VALUES " +
        "(0, 1.000500, 1.001), (1, 1.001000, 1.001), (2, 1.500000, 1.000), " +
        "(3, 2.000000, 2.500)").executeUpdate()
    }
    try {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.LEGACY_RETAIN_FRACTION_DIGITS_FIRST.key -> "false") {
        Seq(
          ("a = b", Seq(1), "CAST(A AS decimal(38,3)) = B"),
          ("a < b", Seq(0, 3), "CAST(A AS decimal(38,3)) <= B"),
          ("a > b", Seq(2), "CAST(A AS decimal(38,3)) >= B"),
          ("a = CAST(1.5 AS DECIMAL(38, 2))", Seq(2), "CAST(A AS decimal(38,2)) = 1.50"),
          ("a IN (CAST(1.5 AS DECIMAL(38, 2)), CAST(2.5 AS DECIMAL(38, 2)))", Seq(2),
            "CAST(A AS decimal(38,2)) IN (1.50, 2.50)"),
          ("a IN (b, 1.5)", Seq(1, 2), "CAST(A AS decimal(38,3)) IN (B, 1.500)")
        ).foreach { case (predicate, ids, pushed) =>
          val df = sql(s"SELECT id FROM h2.test.decimal_compare WHERE $predicate")
          checkAnswer(df, ids.map(Row(_)))
          // The source evaluates the rounding cast comparison, and Spark the exact one.
          checkFiltersRemoved(df, removed = false)
          checkPushedInfo(df, pushed)
        }
      }
    } finally {
      withConnection { conn =>
        conn.prepareStatement("DROP TABLE \"test\".\"decimal_compare\"").executeUpdate()
      }
    }
  }

  test("scan with filter push-down with ansi mode") {
    Seq(false, true).foreach { ansiMode =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiMode.toString) {
        val df = spark.table("h2.test.people").filter($"id" + 1 > 1)
        checkFiltersRemoved(df, ansiMode)
        val expectedPlanFragment = if (ansiMode) {
          "PushedFilters: [ID IS NOT NULL, (ID + 1) > 1]"
        } else {
          "PushedFilters: [ID IS NOT NULL]"
        }
        checkPushedInfo(df, expectedPlanFragment)
        checkAnswer(df, Seq(Row("fred", 1), Row("mary", 2)))

        val df2 = spark.table("h2.test.people").filter($"id" + Int.MaxValue > 1)
        checkFiltersRemoved(df2, ansiMode)
        val expectedPlanFragment2 = if (ansiMode) {
          "PushedFilters: [ID IS NOT NULL, (ID + 2147483647) > 1], "
        } else {
          "PushedFilters: [ID IS NOT NULL], "
        }
        checkPushedInfo(df2, expectedPlanFragment2)
        if (ansiMode) {
          val e = intercept[SparkException] {
            checkAnswer(df2, Seq.empty)
          }
          assert(e.getMessage.contains(
            "org.h2.jdbc.JdbcSQLDataException: Numeric value out of range: \"2147483648\""))
        } else {
          checkAnswer(df2, Seq.empty)
        }

        val df3 = sql(
          """
            |SELECT * FROM h2.test.employee
            |WHERE (CASE WHEN SALARY > 10000 THEN BONUS ELSE BONUS + 200 END) > 1200
            |""".stripMargin)

        checkFiltersRemoved(df3, ansiMode)
        val expectedPlanFragment3 = if (ansiMode) {
          "PushedFilters: [(CASE WHEN SALARY > 10000.00 THEN BONUS" +
            " ELSE BONUS + 200.0 END) > 1200.0]"
        } else {
          "PushedFilters: []"
        }
        checkPushedInfo(df3, expectedPlanFragment3)
        checkAnswer(df3,
          Seq(Row(1, "cathy", 9000, 1200, false), Row(2, "david", 10000, 1300, true)))

        val df4 = spark.table("h2.test.employee")
          .filter(($"salary" > 1000d).and($"salary" < 12000d))
        checkFiltersRemoved(df4, ansiMode)
        val expectedPlanFragment4 = if (ansiMode) {
          "PushedFilters: [SALARY IS NOT NULL, " +
            "CAST(SALARY AS double) > 1000.0, CAST(SALARY AS double) < 12000.0], "
        } else {
          "PushedFilters: [SALARY IS NOT NULL], "
        }
        checkPushedInfo(df4, expectedPlanFragment4)
        checkAnswer(df4, Seq(Row(1, "amy", 10000, 1000, true),
          Row(1, "cathy", 9000, 1200, false), Row(2, "david", 10000, 1300, true)))

        val df5 = spark.table("h2.test.employee")
          .filter(abs($"dept" - 3) > 1)
          .filter(coalesce($"salary", $"bonus") > 2000)
        checkFiltersRemoved(df5, ansiMode)
        val expectedPlanFragment5 = if (ansiMode) {
          "PushedFilters: [DEPT IS NOT NULL, ABS(DEPT - 3) > 1, " +
            "(COALESCE(CAST(SALARY AS double), BONUS)) > 2000.0]"
        } else {
          "PushedFilters: [DEPT IS NOT NULL]"
        }
        checkPushedInfo(df5, expectedPlanFragment5)
        checkAnswer(df5, Seq(Row(1, "amy", 10000, 1000, true),
          Row(1, "cathy", 9000, 1200, false), Row(6, "jen", 12000, 1200, true)))

        val df6 = sql(
          """
            |SELECT * FROM h2.test.employee
            |WHERE cast(bonus as string) like '%30%'
            |AND cast(dept as byte) > 1
            |AND cast(dept as short) > 1
            |AND cast(bonus as decimal(20, 2)) > 1200""".stripMargin)
        checkFiltersRemoved(df6, ansiMode)
        val expectedPlanFragment6 = if (ansiMode) {
          "PushedFilters: [BONUS IS NOT NULL, DEPT IS NOT NULL, " +
            raw"CAST(BONUS AS string) LIKE '%30%' ESCAPE '\', CAST(DEPT AS byte) > 1, " +
            "CAST(DEPT AS short) > 1, CAST(BONUS AS decimal(20,2)) > 1200.00]"
        } else {
          "PushedFilters: [BONUS IS NOT NULL, " +
            raw"DEPT IS NOT NULL, CAST(BONUS AS string) LIKE '%30%' ESCAPE '\']"
        }
        checkPushedInfo(df6, expectedPlanFragment6)
        checkAnswer(df6, Seq(Row(2, "david", 10000, 1300, true)))
      }
    }
  }

  test("SPARK-58372: fractional to integral cast pushed down to H2 truncates like Spark") {
    withSQLConf(
        SQLConf.ANSI_ENABLED.key -> "true",
        // `salary / 8000` is a decimal division, which is pushed down only under this conf.
        SQLConf.LEGACY_PUSH_DOWN_DECIMAL_ARITHMETIC_IGNORING_RESULT_SCALE.key -> "true") {
      // Each value is between 1 and 2 (bonus / 800 up to 1.625, salary / 8000 up to 1.5), so
      // truncation gives 1 everywhere while H2's own cast rounds some of them to 2.
      Seq("bonus / 800", "salary / 8000").foreach { expr =>
        val filtered = sql(s"SELECT name FROM h2.test.employee WHERE CAST($expr AS INT) = 1")
        checkFiltersRemoved(filtered)
        checkAnswer(filtered,
          Seq(Row("amy"), Row("alex"), Row("cathy"), Row("david"), Row("jen")))

        val aggregated = sql(s"SELECT SUM(CAST($expr AS INT)) FROM h2.test.employee")
        checkAggregateRemoved(aggregated)
        checkAnswer(aggregated, Seq(Row(5L)))
      }
    }
  }

  test("SPARK-58372: tasks compile pushed filters as pushdown did") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val allRows = Seq(Row("amy"), Row("alex"), Row("cathy"), Row("david"), Row("jen"))
      val df = withSQLConf(SQLConf.LEGACY_JDBC_ROUND_INTEGRAL_CAST_PUSHDOWN.key -> "false") {
        val df = sql("SELECT name FROM h2.test.employee WHERE CAST(bonus / 800 AS INT) = 1")
        checkFiltersRemoved(df)
        checkAnswer(df, allRows)
        df
      }
      // Recompiling in the tasks under the legacy conf would drop TRUNC, so H2 would round.
      withSQLConf(SQLConf.LEGACY_JDBC_ROUND_INTEGRAL_CAST_PUSHDOWN.key -> "true") {
        checkAnswer(df, allRows)
      }

      // `inputFiles` pushes the filter down without planning the scan. Recompiling the filter
      // without the legacy conf would refuse it, so it would drop out of the WHERE clause.
      val datetimeDf =
        withSQLConf(SQLConf.LEGACY_JDBC_ROUND_INTEGRAL_CAST_PUSHDOWN.key -> "true") {
          val df = sql("SELECT name FROM h2.test.datetime WHERE CAST(time1 AS BIGINT) < 0")
          df.inputFiles
          df
        }
      withSQLConf(SQLConf.LEGACY_JDBC_ROUND_INTEGRAL_CAST_PUSHDOWN.key -> "false") {
        // H2 rejects the legacy SQL, so the error shows the filter reached the database.
        val e = intercept[SparkException](datetimeDf.collect())
        assert(e.getMessage.contains("TIMESTAMP to BIGINT"))
      }
    }
  }

  test("SPARK-62936: decimal arithmetic that Spark rounds to its result scale is not pushed down") {
    withSQLConf(
        SQLConf.ANSI_ENABLED.key -> "true",
        // The result types below, and so the rows Spark returns, assume precision loss is allowed.
        SQLConf.DECIMAL_OPERATIONS_ALLOW_PREC_LOSS.key -> "true") {
      withTable("h2.test.decimal_arith") {
        withConnection { conn =>
          conn.prepareStatement("CREATE TABLE \"test\".\"decimal_arith\" (id INTEGER, " +
            "total NUMERIC(10, 2), p NUMERIC(38, 18), q NUMERIC(38, 18), r NUMERIC(38, 18), " +
            "n INTEGER)").executeUpdate()
          conn.prepareStatement("INSERT INTO \"test\".\"decimal_arith\" VALUES " +
            "(1, 2.50, 0.3333333, 3, 1, 5), (2, 1.00, 2.5, 4, 10, 4)").executeUpdate()
        }
        def read(filter: String): DataFrame =
          sql(s"SELECT id FROM h2.test.decimal_arith WHERE $filter")
        // Spark rounds each result to the scale of its type: DECIMAL(14, 6) for `total / 3`,
        // DECIMAL(38, 6) for `p * q` and DECIMAL(38, 17) for `r - ...` and `r + ...`. H2 computes
        // them with its own scale, so it matches fewer rows. Each is compared with a value whose
        // common type with it fits in 38 digits, so the filter is a single comparison.
        val rounded = Seq(
          "total / 3 = 0.833333" -> Seq(Row(1)),
          "p * q = 1" -> Seq(Row(1)),
          "r - 0.000000000000000004 = 1" -> Seq(Row(1)),
          "r + 0.000000000000000004 = 1" -> Seq(Row(1)))
        rounded.foreach { case (filter, rows) =>
          withClue(filter) {
            val df = read(filter)
            checkFiltersRemoved(df, removed = false)
            checkAnswer(df, rows)
          }
        }
        checkPushedInfo(read("total / 3 = 0.833333"), "PushedFilters: [TOTAL IS NOT NULL]")

        val aggregated = sql("SELECT SUM(total / 3) FROM h2.test.decimal_arith")
        checkAggregateRemoved(aggregated, removed = false)
        checkAnswer(aggregated, Seq(Row(BigDecimal("1.166666"))))
        val topN = sql("SELECT id FROM h2.test.decimal_arith ORDER BY total / 3 LIMIT 1")
        checkSortRemoved(topN, removed = false)
        checkAnswer(topN, Seq(Row(2)))

        // Exact decimal arithmetic, and a division of integers, which is a DOUBLE division, give
        // the same values in H2.
        Seq("total * 2 = 5.00 AND total - 1 = 1.50 AND total + 1 = 3.50", "n / 2 = 2.5")
          .foreach { filter =>
            withClue(filter) {
              val df = read(filter)
              checkFiltersRemoved(df)
              checkAnswer(df, Seq(Row(1)))
            }
          }

        withSQLConf(
            SQLConf.LEGACY_PUSH_DOWN_DECIMAL_ARITHMETIC_IGNORING_RESULT_SCALE.key -> "true") {
          // H2 compares its own unrounded results, so the legacy push-down matches no row.
          rounded.foreach { case (filter, _) =>
            withClue(filter) {
              val df = read(filter)
              checkFiltersRemoved(df)
              checkAnswer(df, Nil)
            }
          }
          checkAggregateRemoved(sql("SELECT SUM(total / 3) FROM h2.test.decimal_arith"))
        }
      }
    }
  }

  test("SPARK-61543: casts between TIMESTAMP and wall-clock values are pushed only when the " +
      "session and JVM zones have the same rules") {
    withTable("h2.test.ts_cast") {
      sql("CREATE TABLE h2.test.ts_cast (id INT, s VARCHAR(32), d DATE, ts TIMESTAMP)")
      // Inserted in the America/Los_Angeles session; row 1's `ts` is already June 26 in UTC.
      sql("INSERT INTO h2.test.ts_cast VALUES " +
        "(1, '2026-06-25 18:00:00', DATE '2026-06-25', TIMESTAMP '2026-06-25 18:00:00'), " +
        "(2, '2026-06-26 01:00:00', DATE '2026-06-26', TIMESTAMP '2026-06-26 01:00:00')")
      val filters = Seq(
        "s >= TIMESTAMP '2026-06-26 00:00:00'",
        "d IN (TIMESTAMP '2026-06-26 00:00:00', TIMESTAMP '2026-06-27 00:00:00')",
        "CAST(s AS TIMESTAMP_NTZ) IN " +
          "(TIMESTAMP '2026-06-26 01:00:00', TIMESTAMP '2026-06-27 00:00:00')",
        "CAST(ts AS DATE) = d")
      def read(filter: String, pushDown: Boolean): DataFrame =
        spark.read.option("pushDownPredicate", pushDown.toString).table("h2.test.ts_cast")
          .where(filter).select("id")
      def check(filter: String, pushed: Boolean): Unit = {
        val df = read(filter, pushDown = true)
        checkFiltersRemoved(df, removed = pushed)
        val expected = read(filter, pushDown = false)
        assert(!expected.isEmpty)
        checkAnswer(df, expected)
      }

      // The test JVM zone is America/Los_Angeles; US/Pacific has the same rules.
      for (sessionTz <- Seq("UTC", "America/Los_Angeles", "US/Pacific");
           java8Api <- Seq(true, false); filter <- filters) {
        withSQLConf(
            SQLConf.ANSI_ENABLED.key -> "true",
            SQLConf.SESSION_LOCAL_TIMEZONE.key -> sessionTz,
            SQLConf.DATETIME_JAVA8API_ENABLED.key -> java8Api.toString) {
          withClue(s"session=$sessionTz java8API=$java8Api filter=$filter") {
            check(filter, pushed = sessionTz != "UTC")
          }
        }
      }

      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
          SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
        check("CAST(s AS TIMESTAMP_LTZ(9)) >= CAST('2026-06-26 00:00:00' AS TIMESTAMP_LTZ(9))",
          pushed = false)
      }

      // The legacy flag writes session-zone literals, so it keeps the casts compared with them,
      // but only when the Data Source V2 legacy conf also translates casts in another zone.
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
          SQLConf.DATETIME_JAVA8API_ENABLED.key -> "true",
          SQLConf.LEGACY_JDBC_SESSION_ZONE_TIMESTAMP_LITERAL.key -> "true") {
        filters.take(3).foreach { filter =>
          withClue(s"legacy filter=$filter") { check(filter, pushed = false) }
        }
        withSQLConf(SQLConf.LEGACY_PUSH_DOWN_DATETIME_IGNORING_TIME_ZONE.key -> "true") {
          filters.take(3).foreach { filter =>
            withClue(s"legacy filter=$filter") { check(filter, pushed = true) }
          }
        }
      }

      // Tasks compile the pushed cast and its literal under the flag the scan was planned with.
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> "true",
          SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC",
          SQLConf.DATETIME_JAVA8API_ENABLED.key -> "true") {
        val df = withSQLConf(
            SQLConf.LEGACY_JDBC_SESSION_ZONE_TIMESTAMP_LITERAL.key -> "true",
            SQLConf.LEGACY_PUSH_DOWN_DATETIME_IGNORING_TIME_ZONE.key -> "true") {
          val df = read(filters.head, pushDown = true)
          checkFiltersRemoved(df)
          df
        }
        checkAnswer(df, Seq(Row(2)))
      }

      // Tasks running in another session time zone must not drop the cast the scan pushed.
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        val df = withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
          val df = sql(s"SELECT id FROM h2.test.ts_cast WHERE ${filters.head}")
          checkFiltersRemoved(df)
          df
        }
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
          checkAnswer(df, Seq(Row(2)))
        }
      }
    }
  }

  test("scan with filter push-down with date time functions") {
    val df1 = sql("SELECT name FROM h2.test.datetime WHERE " +
      "dayofyear(date1) > 100 AND dayofmonth(date1) > 10 ")
    checkFiltersRemoved(df1)
    val expectedPlanFragment1 =
      "PushedFilters: [DATE1 IS NOT NULL, EXTRACT(DAY_OF_YEAR FROM DATE1) > 100, " +
        "EXTRACT(DAY FROM DATE1) > 10]"
    checkPushedInfo(df1, expectedPlanFragment1)
    checkAnswer(df1, Seq(Row("amy"), Row("alex")))

    val df2 = sql("SELECT name FROM h2.test.datetime WHERE " +
      "year(date1) = 2022 AND quarter(date1) = 2")
    checkFiltersRemoved(df2)
    val expectedPlanFragment2 =
      "[DATE1 IS NOT NULL, EXTRACT(YEAR FROM DATE1) = 2022, " +
        "EXTRACT(QUARTER FROM DATE1) = 2]"
    checkPushedInfo(df2, expectedPlanFragment2)
    checkAnswer(df2, Seq(Row("amy"), Row("alex")))

    val df3 = sql("SELECT name FROM h2.test.datetime WHERE " +
      "second(time1) = 0 AND month(date1) = 5")
    checkFiltersRemoved(df3)
    val expectedPlanFragment3 =
      "PushedFilters: [TIME1 IS NOT NULL, DATE1 IS NOT NULL, " +
        "EXTRACT(SECOND FROM TIME1) = 0, EXTRACT(MONTH FROM DATE1) = 5]"
    checkPushedInfo(df3, expectedPlanFragment3)
    checkAnswer(df3, Seq(Row("amy"), Row("alex")))

    val df4 = sql("SELECT name FROM h2.test.datetime WHERE " +
      "hour(time1) = 0 AND minute(time1) = 0")
    checkFiltersRemoved(df4)
    val expectedPlanFragment4 =
      "PushedFilters: [TIME1 IS NOT NULL, EXTRACT(HOUR FROM TIME1) = 0, " +
        "EXTRACT(MINUTE FROM TIME1) = 0]"
    checkPushedInfo(df4, expectedPlanFragment4)
    checkAnswer(df4, Seq(Row("amy"), Row("alex")))

    val df5 = sql("SELECT name FROM h2.test.datetime WHERE " +
      "extract(WEEk from date1) > 10 AND extract(YEAROFWEEK from date1) = 2022")
    checkFiltersRemoved(df5)
    val expectedPlanFragment5 =
      "PushedFilters: [DATE1 IS NOT NULL, EXTRACT(WEEK FROM DATE1) > 10, " +
        "EXTRACT(YEAR_OF_WEEK FROM DATE1) = 2022]"
    checkPushedInfo(df5, expectedPlanFragment5)
    checkAnswer(df5, Seq(Row("alex"), Row("amy")))

    // H2 does not support
    val df6 = sql("SELECT name FROM h2.test.datetime WHERE " +
      "trunc(date1, 'week') = date'2022-05-16' AND date_add(date1, 1) = date'2022-05-20' " +
      "AND datediff(date1, '2022-05-10') > 0")
    checkFiltersRemoved(df6, false)
    val expectedPlanFragment6 =
      "PushedFilters: [DATE1 IS NOT NULL]"
    checkPushedInfo(df6, expectedPlanFragment6)
    checkAnswer(df6, Seq(Row("amy")))

    val df7 = sql("SELECT name FROM h2.test.datetime WHERE " +
      "weekday(date1) = 2")
    checkFiltersRemoved(df7)
    val expectedPlanFragment7 =
      "PushedFilters: [DATE1 IS NOT NULL, (EXTRACT(DAY_OF_WEEK FROM DATE1) - 1) = 2]"
    checkPushedInfo(df7, expectedPlanFragment7)
    checkAnswer(df7, Seq(Row("alex")))

    val df8 = sql("SELECT name FROM h2.test.datetime WHERE " +
      "dayofweek(date1) = 4")
    checkFiltersRemoved(df8)
    val expectedPlanFragment8 =
      "PushedFilters: [DATE1 IS NOT NULL, ((EXTRACT(DAY_OF_WEEK FROM DATE1) % 7) + 1) = 4]"
    checkPushedInfo(df8, expectedPlanFragment8)
    checkAnswer(df8, Seq(Row("alex")))

    val df9 = sql("SELECT name FROM h2.test.datetime WHERE " +
      "dayofyear(date1) > 100 order by dayofyear(date1) limit 1")
    checkFiltersRemoved(df9)
    val expectedPlanFragment9 =
      "PushedFilters: [DATE1 IS NOT NULL, EXTRACT(DAY_OF_YEAR FROM DATE1) > 100], " +
      "PushedTopN: ORDER BY [EXTRACT(DAY_OF_YEAR FROM DATE1) ASC NULLS FIRST] LIMIT 1,"
    checkPushedInfo(df9, expectedPlanFragment9)
    checkAnswer(df9, Seq(Row("alex")))
  }

  // time1 is midnight in the JVM default zone (America/Los_Angeles in tests), which is 21:00 of the
  // previous day in Pacific/Honolulu. A zone-dependent field of a TIMESTAMP must be evaluated in
  // the session time zone, not pushed to the source (which evaluates it in its own zone).
  // ANSI is pinned because `dayofmonth(time1)` casts `time1` to DATE and only an ANSI cast is
  // translated to a V2 cast: without it the cast is never pushed, whatever the time zone.
  private def checkDatetimeFieldsInSessionTimeZone(fixed: Boolean): Unit = {
    assert(TimeZone.getDefault.getID == "America/Los_Angeles")
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "Pacific/Honolulu",
        SQLConf.ANSI_ENABLED.key -> "true") {
      // hour(time1) is 21 for both rows in Honolulu (midnight LA -> 21:00 of the previous day).
      val hour = sql("SELECT name FROM h2.test.datetime WHERE hour(time1) = 21")
      checkFiltersRemoved(hour, removed = !fixed)
      checkAnswer(hour, if (fixed) Seq(Row("amy"), Row("alex")) else Seq.empty)
      // dayofmonth(time1) reads CAST(time1 AS DATE); in Honolulu amy -> 18, alex -> 17.
      val day = sql("SELECT name FROM h2.test.datetime WHERE dayofmonth(time1) = 18")
      checkFiltersRemoved(day, removed = !fixed)
      checkAnswer(day, if (fixed) Seq(Row("amy")) else Seq(Row("alex")))
      // date1 fields do not depend on the time zone: still pushed either way, same correct rows.
      val date = sql("SELECT name FROM h2.test.datetime WHERE dayofmonth(date1) = 18")
      checkFiltersRemoved(date, removed = true)
      checkAnswer(date, Seq(Row("alex")))
    }
  }

  test("SPARK-61560: datetime fields of a timestamp are evaluated in the session time zone") {
    checkDatetimeFieldsInSessionTimeZone(fixed = true)
  }

  test("SPARK-61560: datetime fields of a timestamp are evaluated in the session time zone " +
      "(gate off reproduces the bug)") {
    // The JDBC dialect also refuses the TIMESTAMP to DATE cast unless its literals are legacy.
    withSQLConf(
        SQLConf.LEGACY_PUSH_DOWN_DATETIME_IGNORING_TIME_ZONE.key -> "true",
        SQLConf.LEGACY_JDBC_SESSION_ZONE_TIMESTAMP_LITERAL.key -> "true") {
      checkDatetimeFieldsInSessionTimeZone(fixed = false)
    }
  }

  test("scan with filter push-down with misc functions") {
    val df1 = sql("SELECT name FROM h2.test.binary_tab WHERE " +
      "md5(b) = '4371fe0aa613bcb081543a37d241adcb'")
    checkFiltersRemoved(df1)
    val expectedPlanFragment1 = "PushedFilters: [B IS NOT NULL, " +
      "MD5(B) = '4371fe0aa613bcb081543a37d241adcb']"
    checkPushedInfo(df1, expectedPlanFragment1)
    checkAnswer(df1, Seq(Row("jen")))

    val df2 = sql("SELECT name FROM h2.test.binary_tab WHERE " +
      "sha1(b) = 'cf355e86e8666f9300ef12e996acd5c629e0b0a1'")
    checkFiltersRemoved(df2)
    val expectedPlanFragment2 = "PushedFilters: [B IS NOT NULL, " +
      "SHA1(B) = 'cf355e86e8666f9300ef12e996acd5c629e0b0a1'],"
    checkPushedInfo(df2, expectedPlanFragment2)
    checkAnswer(df2, Seq(Row("jen")))

    val df3 = sql("SELECT name FROM h2.test.binary_tab WHERE " +
      "sha2(b, 256) = '911732d10153f859dec04627df38b19290ec707ff9f83910d061421fdc476109'")
    checkFiltersRemoved(df3)
    val expectedPlanFragment3 = "PushedFilters: [B IS NOT NULL, (SHA2(B, 256)) = " +
      "'911732d10153f859dec04627df38b19290ec707ff9f83910d061421fdc476109']"
    checkPushedInfo(df3, expectedPlanFragment3)
    checkAnswer(df3, Seq(Row("jen")))

    val df4 = sql("SELECT * FROM h2.test.employee WHERE crc32(name) = '142689369'")
    checkFiltersRemoved(df4, false)
    val expectedPlanFragment4 = "PushedFilters: [NAME IS NOT NULL], "
    checkPushedInfo(df4, expectedPlanFragment4)
    checkAnswer(df4, Seq(Row(6, "jen", 12000, 1200, true)))

    val df5 = sql("SELECT name FROM h2.test.employee WHERE " +
      "aes_encrypt(name, '1234567812345678') != 'spark'")
    checkFiltersRemoved(df5, false)
    val expectedPlanFragment5 = "PushedFilters: [NAME IS NOT NULL], "
    checkPushedInfo(df5, expectedPlanFragment5)
    checkAnswer(df5, Seq(Row("amy"), Row("cathy"), Row("alex"), Row("david"), Row("jen")))

    val df6 = sql("SELECT name FROM h2.test.employee WHERE " +
      "aes_decrypt(cast(null as binary), name) is null")
    checkFiltersRemoved(df6) // removed by null intolerant opt
    val expectedPlanFragment6 = "PushedFilters: [], "
    checkPushedInfo(df6, expectedPlanFragment6)
    checkAnswer(df6, Seq(Row("amy"), Row("cathy"), Row("alex"), Row("david"), Row("jen")))
  }

  test("scan with filter push-down with UDF") {
    JdbcDialects.unregisterDialect(h2Dialect)
    try {
      JdbcDialects.registerDialect(testH2Dialect)
      val df1 = sql("SELECT * FROM h2.test.people where h2.my_strlen(name) > 2")
      checkFiltersRemoved(df1)
      checkPushedInfo(df1, "PushedFilters: [CHAR_LENGTH(NAME) > 2],")
      checkAnswer(df1, Seq(Row("fred", 1), Row("mary", 2)))

      val df2 = sql(
        """
          |SELECT *
          |FROM h2.test.people
          |WHERE h2.my_strlen(CASE WHEN NAME = 'fred' THEN NAME ELSE "abc" END) > 2
          """.stripMargin)
      checkFiltersRemoved(df2)
      checkPushedInfo(df2,
        "PushedFilters: [CHAR_LENGTH(CASE WHEN NAME = 'fred' THEN NAME ELSE 'abc' END) > 2],")
      checkAnswer(df2, Seq(Row("fred", 1), Row("mary", 2)))
    } finally {
      JdbcDialects.unregisterDialect(testH2Dialect)
      JdbcDialects.registerDialect(h2Dialect)
    }
  }

  test("scan with filter push-down with UDF that has magic method") {
    JdbcDialects.unregisterDialect(h2Dialect)
    try {
      JdbcDialects.registerDialect(testH2Dialect)
      val df1 = sql("SELECT * FROM h2.test.people where h2.my_strlen_magic(name) > 2")
      checkFiltersRemoved(df1)
      checkPushedInfo(df1, "PushedFilters: [CHAR_LENGTH_MAGIC(NAME) > 2],")
      checkAnswer(df1, Seq(Row("fred", 1), Row("mary", 2)))

      val df2 = sql(
        """
          |SELECT *
          |FROM h2.test.people
          |WHERE h2.my_strlen_magic(CASE WHEN NAME = 'fred' THEN NAME ELSE "abc" END) > 2
          """.stripMargin)
      checkFiltersRemoved(df2)
      checkPushedInfo(df2,
        "PushedFilters: [CHAR_LENGTH_MAGIC(CASE WHEN NAME = 'fred' " +
          "THEN NAME ELSE 'abc' END) > 2],")
      checkAnswer(df2, Seq(Row("fred", 1), Row("mary", 2)))
    } finally {
      JdbcDialects.unregisterDialect(testH2Dialect)
      JdbcDialects.registerDialect(h2Dialect)
    }
  }

  test("scan with filter push-down with UDF that has static magic method") {
    JdbcDialects.unregisterDialect(h2Dialect)
    try {
      JdbcDialects.registerDialect(testH2Dialect)
      val df1 = sql("SELECT * FROM h2.test.people where h2.my_strlen_static_magic(name) > 2")
      checkFiltersRemoved(df1)
      checkPushedInfo(df1, "PushedFilters: [strlen(NAME) > 2],")
      checkAnswer(df1, Seq(Row("fred", 1), Row("mary", 2)))

      val df2 = sql(
        """
          |SELECT *
          |FROM h2.test.people
          |WHERE h2.my_strlen_static_magic(CASE WHEN NAME = 'fred' THEN NAME ELSE "abc" END) > 2
          """.stripMargin)
      checkFiltersRemoved(df2)
      checkPushedInfo(df2,
        "PushedFilters: [strlen(CASE WHEN NAME = 'fred' " +
          "THEN NAME ELSE 'abc' END) > 2],")
      checkAnswer(df2, Seq(Row("fred", 1), Row("mary", 2)))
    } finally {
      JdbcDialects.unregisterDialect(testH2Dialect)
      JdbcDialects.registerDialect(h2Dialect)
    }
  }

  test("scan with column pruning") {
    val df = spark.table("h2.test.people").select("id")
    checkSchemaNames(df, Seq("ID"))
    checkAnswer(df, Seq(Row(1), Row(2)))
  }

  test("scan with filter push-down and column pruning") {
    val df = spark.table("h2.test.people").filter($"id" > 1).select("name")
    checkFiltersRemoved(df)
    checkSchemaNames(df, Seq("NAME"))
    checkAnswer(df, Row("mary"))
  }

  test("read/write with partition info") {
    withTable("h2.test.abc") {
      sql("CREATE TABLE h2.test.abc AS SELECT * FROM h2.test.people")
      val df1 = Seq(("evan", 3), ("cathy", 4), ("alex", 5)).toDF("NAME", "ID")
      val e = intercept[IllegalArgumentException] {
        df1.write
          .option("partitionColumn", "id")
          .option("lowerBound", "0")
          .option("upperBound", "3")
          .option("numPartitions", "0")
          .insertInto("h2.test.abc")
      }.getMessage
      assert(e.contains("Invalid value `0` for parameter `numPartitions` in table writing " +
        "via JDBC. The minimum value is 1."))

      df1.write
        .option("partitionColumn", "id")
        .option("lowerBound", "0")
        .option("upperBound", "3")
        .option("numPartitions", "3")
        .insertInto("h2.test.abc")

      val df2 = spark.read
        .option("partitionColumn", "id")
        .option("lowerBound", "0")
        .option("upperBound", "3")
        .option("numPartitions", "2")
        .table("h2.test.abc")

      assert(df2.rdd.getNumPartitions === 2)
      assert(df2.count() === 5)
    }
  }

  test("show tables") {
    checkAnswer(sql("SHOW TABLES IN h2.test"),
      Seq(Row("test", "address", false), Row("test", "people", false),
        Row("test", "empty_table", false), Row("test", "employee", false),
        Row("test", "item", false), Row("test", "dept", false),
        Row("test", "null_literal", false), Row("test", "person", false),
        Row("test", "view1", false), Row("test", "view2", false),
        Row("test", "datetime", false), Row("test", "binary_tab", false),
        Row("test", "employee_bonus", false),
        Row("test", "strings_with_nulls", false)))
  }

  test("SQL API: create table as select") {
    withTable("h2.test.abc") {
      sql("CREATE TABLE h2.test.abc AS SELECT * FROM h2.test.people")
      checkAnswer(sql("SELECT name, id FROM h2.test.abc"), Seq(Row("fred", 1), Row("mary", 2)))
    }
  }

  test("DataFrameWriterV2: create table as select") {
    withTable("h2.test.abc") {
      spark.table("h2.test.people").writeTo("h2.test.abc").create()
      checkAnswer(sql("SELECT name, id FROM h2.test.abc"), Seq(Row("fred", 1), Row("mary", 2)))
    }
  }

  test("SQL API: replace table as select") {
    withTable("h2.test.abc") {
      intercept[CannotReplaceMissingTableException] {
        sql("REPLACE TABLE h2.test.abc AS SELECT 1 as col")
      }
      sql("CREATE OR REPLACE TABLE h2.test.abc AS SELECT 1 as col")
      checkAnswer(sql("SELECT col FROM h2.test.abc"), Row(1))
      sql("REPLACE TABLE h2.test.abc AS SELECT * FROM h2.test.people")
      checkAnswer(sql("SELECT name, id FROM h2.test.abc"), Seq(Row("fred", 1), Row("mary", 2)))
    }
  }

  test("DataFrameWriterV2: replace table as select") {
    withTable("h2.test.abc") {
      intercept[CannotReplaceMissingTableException] {
        sql("SELECT 1 AS col").writeTo("h2.test.abc").replace()
      }
      sql("SELECT 1 AS col").writeTo("h2.test.abc").createOrReplace()
      checkAnswer(sql("SELECT col FROM h2.test.abc"), Row(1))
      spark.table("h2.test.people").writeTo("h2.test.abc").replace()
      checkAnswer(sql("SELECT name, id FROM h2.test.abc"), Seq(Row("fred", 1), Row("mary", 2)))
    }
  }

  test("SQL API: insert and overwrite") {
    withTable("h2.test.abc") {
      sql("CREATE TABLE h2.test.abc AS SELECT * FROM h2.test.people")

      sql("INSERT INTO h2.test.abc SELECT 'lucy', 3")
      checkAnswer(
        sql("SELECT name, id FROM h2.test.abc"),
        Seq(Row("fred", 1), Row("mary", 2), Row("lucy", 3)))

      sql("INSERT OVERWRITE h2.test.abc SELECT 'bob', 4")
      checkAnswer(sql("SELECT name, id FROM h2.test.abc"), Row("bob", 4))
    }
  }

  test("DataFrameWriterV2: insert and overwrite") {
    withTable("h2.test.abc") {
      sql("CREATE TABLE h2.test.abc AS SELECT * FROM h2.test.people")

      // `DataFrameWriterV2` is by-name.
      sql("SELECT 3 AS ID, 'lucy' AS NAME").writeTo("h2.test.abc").append()
      checkAnswer(
        sql("SELECT name, id FROM h2.test.abc"),
        Seq(Row("fred", 1), Row("mary", 2), Row("lucy", 3)))

      sql("SELECT 'bob' AS NAME, 4 AS ID").writeTo("h2.test.abc").overwrite(lit(true))
      checkAnswer(sql("SELECT name, id FROM h2.test.abc"), Row("bob", 4))
    }
  }

  test("DataFrameWriterV2: truncate closes JDBC connections") {
    JdbcDialects.unregisterDialect(h2Dialect)
    try {
      ConnectionTrackingH2Dialect.clearConnections()
      JdbcDialects.registerDialect(ConnectionTrackingH2Dialect)
      withTable("h2.test.abc") {
        sql("CREATE TABLE h2.test.abc AS SELECT * FROM h2.test.people")
        sql("SELECT 'bob' AS NAME, 4 AS ID").writeTo("h2.test.abc").overwrite(lit(true))
        assert(ConnectionTrackingH2Dialect.hasTrackedConnections)
        assert(ConnectionTrackingH2Dialect.allConnectionsClosed)
      }
    } finally {
      JdbcDialects.unregisterDialect(ConnectionTrackingH2Dialect)
      JdbcDialects.registerDialect(h2Dialect)
    }
  }

  private def checkAggregateRemoved(df: DataFrame, removed: Boolean = true): Unit = {
    val aggregates = df.queryExecution.optimizedPlan.collectFirst {
      case agg: Aggregate => agg
    }
    if (removed) {
      assert(aggregates.isEmpty)
    } else {
      assert(aggregates.nonEmpty)
    }
  }

  test("scan with filter push-down with string functions") {
    val df1 = sql("SELECT * FROM h2.test.employee WHERE " +
      "substr(name, 2, 1) = 'e'" +
      " AND upper(name) = 'JEN' AND lower(name) = 'jen' ")
    checkFiltersRemoved(df1)
    val expectedPlanFragment1 =
      "PushedFilters: [NAME IS NOT NULL, (SUBSTRING(NAME, 2, 1)) = 'e', " +
      "UPPER(NAME) = 'JEN', LOWER(NAME) = 'jen']"
    checkPushedInfo(df1, expectedPlanFragment1)
    checkAnswer(df1, Seq(Row(6, "jen", 12000, 1200, true)))

    val df2 = sql("SELECT * FROM h2.test.employee WHERE " +
      "trim(name) = 'jen' AND trim('j', name) = 'en'" +
      "AND translate(name, 'e', 1) = 'j1n'")
    checkFiltersRemoved(df2)
    val expectedPlanFragment2 =
      "PushedFilters: [NAME IS NOT NULL, TRIM(BOTH FROM NAME) = 'jen', " +
      "(TRIM(BOTH 'j' FROM NAME)) = 'en', (TRANSLATE(NAME, 'e', '1')) = 'j1n']"
    checkPushedInfo(df2, expectedPlanFragment2)
    checkAnswer(df2, Seq(Row(6, "jen", 12000, 1200, true)))

    val df3 = sql("SELECT * FROM h2.test.employee WHERE " +
      "ltrim(name) = 'jen' AND ltrim('j', name) = 'en'")
    checkFiltersRemoved(df3)
    val expectedPlanFragment3 =
      "PushedFilters: [TRIM(LEADING FROM NAME) = 'jen', " +
      "(TRIM(LEADING 'j' FROM NAME)) = 'en']"
    checkPushedInfo(df3, expectedPlanFragment3)
    checkAnswer(df3, Seq(Row(6, "jen", 12000, 1200, true)))

    val df4 = sql("SELECT * FROM h2.test.employee WHERE " +
      "rtrim(name) = 'jen' AND rtrim('n', name) = 'je'")
    checkFiltersRemoved(df4)
    val expectedPlanFragment4 =
      "PushedFilters: [TRIM(TRAILING FROM NAME) = 'jen', " +
      "(TRIM(TRAILING 'n' FROM NAME)) = 'je']"
    checkPushedInfo(df4, expectedPlanFragment4)
    checkAnswer(df4, Seq(Row(6, "jen", 12000, 1200, true)))

    // H2 does not support OVERLAY
    val df5 = sql("SELECT * FROM h2.test.employee WHERE OVERLAY(NAME, '1', 2, 1) = 'j1n'")
    checkFiltersRemoved(df5, false)
    val expectedPlanFragment5 =
      "PushedFilters: [NAME IS NOT NULL]"
    checkPushedInfo(df5, expectedPlanFragment5)
    checkAnswer(df5, Seq(Row(6, "jen", 12000, 1200, true)))

    val df6 = sql("SELECT * FROM h2.test.employee WHERE bit_length(name) = 40")
    checkFiltersRemoved(df6)
    checkPushedInfo(df6, "[NAME IS NOT NULL, BIT_LENGTH(NAME) = 40]")
    checkAnswer(df6, Seq(Row(1, "cathy", 9000, 1200, false), Row(2, "david", 10000, 1300, true)))

    val df7 = sql("SELECT * FROM h2.test.employee WHERE char_length(name) = 5")
    checkFiltersRemoved(df7)
    checkPushedInfo(df7, "[NAME IS NOT NULL, CHAR_LENGTH(NAME) = 5]")
    checkAnswer(df6, Seq(Row(1, "cathy", 9000, 1200, false), Row(2, "david", 10000, 1300, true)))

    val df8 = sql("SELECT * FROM h2.test.employee WHERE " +
      "concat(name, ',' , cast(salary as string)) = 'cathy,9000.00'")
    checkFiltersRemoved(df8)
    checkPushedInfo(df8, "[(CONCAT(NAME, ',', CAST(SALARY AS string))) = 'cathy,9000.00']")
    checkAnswer(df8, Seq(Row(1, "cathy", 9000, 1200, false)))

    val df9 = sql("SELECT * FROM h2.test.employee WHERE " +
      "lpad(name, 5, '*') = '**amy'")
    checkPushedInfo(df9, "[NAME IS NOT NULL, (LPAD(NAME, 5, '*')) = '**amy']")
    checkAnswer(df9, Seq(Row(1, "amy", 10000, 1000, true)))

    val df10 = sql("SELECT * FROM h2.test.employee WHERE " +
      "rpad(name, 5, '*') = 'jen**'")
    checkPushedInfo(df10, "[NAME IS NOT NULL, (RPAD(NAME, 5, '*')) = 'jen**']")
    checkAnswer(df10, Seq(Row(6, "jen", 12000, 1200, true)))
  }

  test("SPARK-63225: a filter with a CAST to a collated string is evaluated by Spark") {
    // H2 would reject the pushed `CAST(NAME AS string collate UTF8_LCASE)`.
    val df = sql("SELECT * FROM h2.test.employee WHERE " +
      "CAST(name AS STRING COLLATE UTF8_LCASE) = 'JEN'")
    checkFiltersRemoved(df, false)
    checkPushedInfo(df, "PushedFilters: [NAME IS NOT NULL]")
    checkAnswer(df, Seq(Row(6, "jen", 12000, 1200, true)))
  }

  test("CHAR padding preserves JDBC row selection before a throwable projection") {
    val table = "h2.test.char_raw"
    withTable(table) {
      sql(s"CREATE TABLE $table (id INT, c CHAR(3))")
      sql(s"INSERT INTO $table VALUES (0, 'a'), (1, 'a')")
      for (inScan <- Seq("false", "true")) {
        withSQLConf(SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> inScan,
            SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
            SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
            SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
            SQLConf.DATA_SOURCE_V2_JOIN_PUSHDOWN.key -> "true",
            SQLConf.ANSI_ENABLED.key -> "true") {
          val topN = "ORDER BY id DESC LIMIT 1"
          val queries = Seq(
            s"SELECT c, 1 DIV id FROM $table $topN" -> Row("a  ", 1L),
            s"SELECT c, 1 DIV id FROM $table WHERE c = 'a' $topN" -> Row("a  ", 1L),
            s"SELECT q FROM (SELECT id, c, 1 DIV id AS q FROM $table) t WHERE c = 'a' $topN" ->
              Row(1L))
          queries.foreach { case (query, expected) =>
            val top = sql(query)
            checkAnswer(top, expected)
            checkFiltersRemoved(top)
            checkSortRemoved(top)
            checkLimitRemoved(top)
          }

          val aggregate = sql(s"SELECT max(id) FROM $table")
          checkAggregateRemoved(aggregate)
          checkAnswer(aggregate, Row(1))

          val joined = sql(s"SELECT l.id FROM $table l JOIN $table r ON l.id = r.id")
          assert(!joined.queryExecution.optimizedPlan.exists(_.isInstanceOf[Join]))
          checkAnswer(joined, Seq(Row(0), Row(1)))
        }
      }
    }
  }

  test("SPARK-60479: CHAR equality is pushed down with read-side padding") {
    val table = "h2.test.char_pad"
    withTable(table) {
      sql(s"CREATE TABLE $table (id INT, flag CHAR(5))")
      // scalastyle:off nonascii
      sql(s"INSERT INTO $table VALUES (1, 'Y'), (2, 'N'), (3, 'YES'), (4, NULL), (5, 'ä')")

      val eq = sql(s"SELECT id FROM $table WHERE flag = 'Y'")
      checkFiltersRemoved(eq)
      checkPushedInfo(eq,
        "PushedFilters: [flag IS NOT NULL, (CHAR_READ_SIDE_PADDING(flag, 5, ' ')) = 'Y    ']")
      checkAnswer(eq, Seq(Row(1)))

      val in = sql(s"SELECT id FROM $table WHERE flag IN ('Y', 'N')")
      checkFiltersRemoved(in)
      checkPushedInfo(in,
        "PushedFilters: [CHAR_READ_SIDE_PADDING(flag, 5, ' ') IN ('Y    ', 'N    ')]")
      checkAnswer(in, Seq(Row(1), Row(2)))

      withSQLConf(SQLConf.OPTIMIZER_INSET_CONVERSION_THRESHOLD.key -> "2") {
        val inSetQ = sql(s"SELECT id FROM $table WHERE flag IN ('Y', 'N', 'X')")
        checkFiltersRemoved(inSetQ)
        checkPushedInfo(inSetQ,
          "CHAR_READ_SIDE_PADDING(flag, 5, ' ') IN",
          "'Y    '",
          "'N    '",
          "'X    '")
        checkAnswer(inSetQ, Seq(Row(1), Row(2)))
      }

      val isNull = sql(s"SELECT id FROM $table WHERE flag IS NULL")
      checkFiltersRemoved(isNull)
      checkPushedInfo(isNull, "PushedFilters: [flag IS NULL]")
      checkAnswer(isNull, Seq(Row(4)))

      val notIn = sql(s"SELECT id FROM $table WHERE flag NOT IN ('Y', 'N')")
      checkFiltersRemoved(notIn)
      checkPushedInfo(notIn,
        "PushedFilters: [NOT (CHAR_READ_SIDE_PADDING(flag, 5, ' ') IN ('Y    ', 'N    '))]")
      checkAnswer(notIn, Seq(Row(3), Row(5)))

      val orPred = sql(s"SELECT id FROM $table WHERE flag = 'Y' OR flag = 'N'")
      checkFiltersRemoved(orPred)
      checkAnswer(orPred, Seq(Row(1), Row(2)))

      val nseq = sql(s"SELECT id FROM $table WHERE flag <=> 'Y'")
      checkFiltersRemoved(nseq)
      checkPushedInfo(nseq,
        "CHAR_READ_SIDE_PADDING(flag, 5, ' ')) = 'Y    '",
        "IS NULL AND 'Y    ' IS NULL")
      checkAnswer(nseq, Seq(Row(1)))

      val notNseq = sql(s"SELECT id FROM $table WHERE NOT (flag <=> 'Y')")
      checkFiltersRemoved(notNseq)
      checkPushedInfo(notNseq,
        "NOT ((((CHAR_READ_SIDE_PADDING(flag, 5, ' ')) IS NOT NULL",
        "IS NULL AND 'Y    ' IS NULL")
      checkAnswer(notNseq, Seq(Row(2), Row(3), Row(4), Row(5)))

      val neq = sql(s"SELECT id FROM $table WHERE flag <> 'Y'")
      checkFiltersRemoved(neq)
      checkPushedInfo(neq,
        "PushedFilters: [flag IS NOT NULL, " +
          "NOT ((CHAR_READ_SIDE_PADDING(flag, 5, ' ')) = 'Y    ')]")
      checkAnswer(neq, Seq(Row(2), Row(3), Row(5)))

      val longLit = sql(s"SELECT id FROM $table WHERE flag = 'YYYYYY'")
      checkFiltersRemoved(longLit, removed = false)
      checkAnswer(longLit, Seq.empty)

      val range = sql(s"SELECT id FROM $table WHERE flag > 'A'")
      checkFiltersRemoved(range, removed = false)
      checkAnswer(range, Seq(Row(1), Row(2), Row(3), Row(5)))

      val likeFam = sql(s"SELECT id FROM $table WHERE flag LIKE 'Y%'")
      checkFiltersRemoved(likeFam, removed = false)
      checkAnswer(likeFam, Seq(Row(1), Row(3)))

      val likeEq = sql(s"SELECT id FROM $table WHERE flag LIKE 'Y'")
      checkFiltersRemoved(likeEq, removed = false)
      checkAnswer(likeEq, Seq.empty)

      val likeEnd = sql(s"SELECT id FROM $table WHERE flag LIKE '%Y'")
      checkFiltersRemoved(likeEnd, removed = false)
      checkAnswer(likeEnd, Seq.empty)

      val vsCols = "h2.test.char_vs_vc"
      withTable(vsCols) {
        sql(s"CREATE TABLE $vsCols (flag CHAR(5), v VARCHAR(5))")
        sql(s"INSERT INTO $vsCols VALUES ('Y', 'Y')")
        val vsVarchar = sql(s"SELECT v FROM $vsCols WHERE flag = v")
        checkFiltersRemoved(vsVarchar, removed = false)
        checkAnswer(vsVarchar, Seq.empty)
      }

      val rpadNest = sql(s"SELECT id FROM $table WHERE rpad(flag, 10, 'x') = 'Y    xxxxx'")
      checkFiltersRemoved(rpadNest, removed = false)
      checkAnswer(rpadNest, Seq(Row(1)))

      val cnt = sql(s"SELECT COUNT(flag) FROM $table")
      checkAggregateRemoved(cnt, removed = false)
      checkAnswer(cnt, Seq(Row(4)))

      for (inScan <- Seq(false, true)) {
        withSQLConf(
            SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> inScan.toString) {
          val caseSum = sql(
            s"SELECT SUM(CASE WHEN flag = 'Y' THEN 1 ELSE 0 END) FROM $table")
          // Both modes expose the padding expression to the JDBC aggregate pushdown.
          checkAggregateRemoved(caseSum)
          checkAnswer(caseSum, Seq(Row(1)))

          withSQLConf(SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
            val std = sql(s"SELECT id FROM $table WHERE flag = CAST('Y' AS CHAR(5))")
            checkFiltersRemoved(std, removed = false)
            checkPushedInfo(std, "PushedFilters: [flag IS NOT NULL]")
            checkAnswer(std, Seq(Row(1)))
          }
        }
      }

      val grp = sql(s"SELECT flag, COUNT(*) FROM $table GROUP BY flag")
      checkAggregateRemoved(grp, removed = false)
      checkAnswer(grp, Seq(
        Row("Y    ", 1), Row("N    ", 1), Row("YES  ", 1), Row(null, 1), Row("ä    ", 1)))
      // scalastyle:on nonascii

      val topN = sql(s"SELECT id FROM $table WHERE flag IS NOT NULL ORDER BY flag LIMIT 1")
      checkSortRemoved(topN, removed = false)
      checkAnswer(topN, Seq(Row(2)))

      withSQLConf(SQLConf.READ_SIDE_CHAR_PADDING.key -> "false") {
        val padFalse = sql(s"SELECT id FROM $table WHERE flag = 'Y'")
        checkFiltersRemoved(padFalse)
        checkPushedInfo(padFalse,
          "PushedFilters: [flag IS NOT NULL, (RPAD(flag, 5, ' ')) = 'Y    ']")
        checkAnswer(padFalse, Seq(Row(1)))
      }
    }
  }

  test("SPARK-62531: JDBC pushes a padded CHAR predicate with either read setting") {
    val table = "h2.test.char_scan_pad"
    withTable(table) {
      sql(s"CREATE TABLE $table (id INT, c CHAR(5))")
      sql(s"INSERT INTO $table VALUES (1, 'Y'), (2, 'N'), (3, NULL)")
      for (inScan <- Seq(false, true)) {
        withSQLConf(
            SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> inScan.toString,
            SQLConf.READ_SIDE_CHAR_PADDING.key -> "true",
            SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false") {
          val df = sql(s"SELECT id, c FROM $table WHERE c IN ('Y', 'Z')")
          checkFiltersRemoved(df)
          checkPushedInfo(df, "CHAR_READ_SIDE_PADDING(c, 5, ' ') IN ('Y    ', 'Z    ')")
          checkAnswer(df, Seq(Row(1, "Y    ")))
        }
      }
    }
  }

  test("SPARK-62531: a shared JDBC filter leaf does not reorder an ANSI residual") {
    val table = "h2.test.residual_guard"
    withTable(table) {
      sql(s"CREATE TABLE $table (a INT, b INT, n INT, payload BINARY)")
      sql(s"INSERT INTO $table VALUES (0, 1, 0, X'78'), (1, 1, 1, X'78')")
      withSQLConf(SQLConf.PRESERVE_QUERY_FILTER_ORDER.key -> "false",
          SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false",
          SQLConf.ANSI_ENABLED.key -> "true") {
        // H2 accepts the first OR and returns the second. Its residual must stay ahead of the
        // untranslated DIV; sharing a = 1 does not make the second OR a rewrite of the first.
        val df = sql(s"SELECT n FROM $table WHERE 1 DIV n > 0 AND (a = 1 OR b = 1) " +
          "AND ((a = 1 AND n > 0) OR crc32(payload) = 0)")
        checkAnswer(df, Row(1))
      }
    }
  }

  test("scan with aggregate push-down: MAX AVG with filter and group by") {
    val df = sql("SELECT MAX(SaLaRY), AVG(BONUS) FROM h2.test.employee WHERE dept > 0" +
      " GROUP BY DePt")
    checkFiltersRemoved(df)
    checkAggregateRemoved(df)
    checkPushedInfo(df,
      "PushedAggregates: [MAX(SALARY), AVG(BONUS)]",
      "PushedFilters: [DEPT IS NOT NULL, DEPT > 0]",
      "PushedGroupByExpressions: [DEPT]")
    checkAnswer(df, Seq(Row(10000, 1100.0), Row(12000, 1250.0), Row(12000, 1200.0)))
  }

  private def checkFiltersRemoved(df: DataFrame, removed: Boolean = true): Unit = {
    val filters = df.queryExecution.optimizedPlan.collectFirst {
      case f: Filter => f
    }
    if (removed) {
      assert(filters.isEmpty)
    } else {
      assert(filters.nonEmpty)
    }
  }

  test("scan with aggregate push-down: MAX AVG with filter without group by") {
    val df = sql("SELECT MAX(ID), AVG(ID) FROM h2.test.people WHERE id > 0")
    checkFiltersRemoved(df)
    checkAggregateRemoved(df)
    checkPushedInfo(df,
      "PushedAggregates: [MAX(ID), AVG(ID)]",
      "PushedFilters: [ID IS NOT NULL, ID > 0]",
      "PushedGroupByExpressions: []")
    checkAnswer(df, Seq(Row(2, 1.5)))
  }

  test("partitioned scan with aggregate push-down: complete push-down only") {
    withTempView("v") {
      spark.read
        .option("partitionColumn", "dept")
        .option("lowerBound", "0")
        .option("upperBound", "2")
        .option("numPartitions", "2")
        .table("h2.test.employee")
        .createTempView("v")
      val df = sql("select AVG(SALARY) FROM v GROUP BY name")
      // Partitioned JDBC Scan doesn't support complete aggregate push-down, and AVG requires
      // complete push-down so aggregate is not pushed at the end.
      checkAggregateRemoved(df, removed = false)
      checkAnswer(df, Seq(Row(9000.0), Row(10000.0), Row(10000.0), Row(12000.0), Row(12000.0)))
    }
  }

  test("scan with aggregate push-down: aggregate + number") {
    val df = sql("SELECT MAX(SALARY) + 1 FROM h2.test.employee")
    checkAggregateRemoved(df)
    df.queryExecution.optimizedPlan.collect {
      case _: DataSourceV2ScanRelation =>
        val expected_plan_fragment =
          "PushedAggregates: [MAX(SALARY)]"
        checkKeywordsExistsInExplain(df, expected_plan_fragment)
    }
    checkPushedInfo(df, "PushedAggregates: [MAX(SALARY)]")
    checkAnswer(df, Seq(Row(12001)))
  }

  test("scan with aggregate push-down: COUNT(*)") {
    val df = sql("SELECT COUNT(*) FROM h2.test.employee")
    checkAggregateRemoved(df)
    checkPushedInfo(df, "PushedAggregates: [COUNT(*)]")
    checkAnswer(df, Seq(Row(5)))
  }

  test("scan with aggregate push-down: GROUP BY without aggregate functions") {
    val df = sql("SELECT name FROM h2.test.employee GROUP BY name")
    checkAggregateRemoved(df)
    checkPushedInfo(df,
      "PushedAggregates: []",
      "PushedFilters: []",
      "PushedGroupByExpressions: [NAME]")
    checkAnswer(df, Seq(Row("alex"), Row("amy"), Row("cathy"), Row("david"), Row("jen")))

    val df2 = spark.read
      .option("partitionColumn", "dept")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "2")
      .table("h2.test.employee")
      .groupBy($"name")
      .agg(Map.empty[String, String])
    checkAggregateRemoved(df2, false)
    checkPushedInfo(df2,
      "PushedAggregates: []",
      "PushedFilters: []",
      "PushedGroupByExpressions: [NAME]")
    checkAnswer(df2, Seq(Row("alex"), Row("amy"), Row("cathy"), Row("david"), Row("jen")))

    val df3 = sql("SELECT CASE WHEN SALARY > 8000 AND SALARY < 10000 THEN SALARY ELSE 0 END as" +
      " key FROM h2.test.employee GROUP BY key")
    checkAggregateRemoved(df3)
    checkPushedInfo(df3,
      """
        |PushedAggregates: [],
        |PushedFilters: [],
        |PushedGroupByExpressions:
        |[CASE WHEN (SALARY > 8000.00) AND (SALARY < 10000.00) THEN SALARY ELSE 0.00 END],
        |""".stripMargin.replaceAll("\n", " "))
    checkAnswer(df3, Seq(Row(0), Row(9000)))

    val df4 = spark.read
      .option("partitionColumn", "dept")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "2")
      .table("h2.test.employee")
      .groupBy(when(($"SALARY" > 8000).and($"SALARY" < 10000), $"SALARY").otherwise(0).as("key"))
      .agg(Map.empty[String, String])
    checkAggregateRemoved(df4, false)
    checkPushedInfo(df4,
      """
        |PushedAggregates: [],
        |PushedFilters: [],
        |PushedGroupByExpressions:
        |[CASE WHEN (SALARY > 8000.00) AND (SALARY < 10000.00) THEN SALARY ELSE 0.00 END],
        |""".stripMargin.replaceAll("\n", " "))
    checkAnswer(df4, Seq(Row(0), Row(9000)))
  }

  test("scan with aggregate push-down: COUNT(col)") {
    val df = sql("SELECT COUNT(DEPT) FROM h2.test.employee")
    checkAggregateRemoved(df)
    checkPushedInfo(df, "PushedAggregates: [COUNT(DEPT)]")
    checkAnswer(df, Seq(Row(5)))
  }

  test("scan with aggregate push-down: COUNT(DISTINCT col)") {
    val df = sql("SELECT COUNT(DISTINCT DEPT) FROM h2.test.employee")
    checkAggregateRemoved(df)
    checkPushedInfo(df, "PushedAggregates: [COUNT(DISTINCT DEPT)]")
    checkAnswer(df, Seq(Row(3)))
  }

  test("scan with aggregate push-down: cannot partial push down COUNT(DISTINCT col)") {
    val df = spark.read
      .option("partitionColumn", "dept")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "2")
      .table("h2.test.employee")
      .agg(count_distinct($"DEPT"))
    checkAggregateRemoved(df, false)
    checkAnswer(df, Seq(Row(3)))
  }

  test("scan with aggregate push-down: SUM without filer and group by") {
    val df = sql("SELECT SUM(SALARY) FROM h2.test.employee")
    checkAggregateRemoved(df)
    checkPushedInfo(df, "PushedAggregates: [SUM(SALARY)]")
    checkAnswer(df, Seq(Row(53000)))
  }

  test("scan with aggregate push-down: DISTINCT SUM without filer and group by") {
    val df = sql("SELECT SUM(DISTINCT SALARY) FROM h2.test.employee")
    checkAggregateRemoved(df)
    checkPushedInfo(df, "PushedAggregates: [SUM(DISTINCT SALARY)]")
    checkAnswer(df, Seq(Row(31000)))
  }

  test("scan with aggregate push-down: SUM with group by") {
    val df1 = sql("SELECT SUM(SALARY) FROM h2.test.employee GROUP BY DEPT")
    checkAggregateRemoved(df1)
    checkPushedInfo(df1,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedFilters: []",
      "PushedGroupByExpressions: [DEPT]")
    checkAnswer(df1, Seq(Row(19000), Row(22000), Row(12000)))

    val df2 = sql(
      """
        |SELECT CASE WHEN SALARY > 8000 AND SALARY < 10000 THEN SALARY ELSE 0 END as key,
        |  SUM(SALARY) FROM h2.test.employee GROUP BY key""".stripMargin)
    checkAggregateRemoved(df2)
    checkPushedInfo(df2,
      """
        |PushedAggregates: [SUM(SALARY)],
        |PushedFilters: [],
        |PushedGroupByExpressions:
        |[CASE WHEN (SALARY > 8000.00) AND (SALARY < 10000.00) THEN SALARY ELSE 0.00 END],
        |""".stripMargin.replaceAll("\n", " "))
    checkAnswer(df2, Seq(Row(0, 44000), Row(9000, 9000)))

    val df3 = spark.read
      .option("partitionColumn", "dept")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "2")
      .table("h2.test.employee")
      .groupBy(when(($"SALARY" > 8000).and($"SALARY" < 10000), $"SALARY").otherwise(0).as("key"))
      .agg(sum($"SALARY"))
    checkAggregateRemoved(df3, false)
    checkPushedInfo(df3,
      """
        |PushedAggregates: [SUM(SALARY)],
        |PushedFilters: [],
        |PushedGroupByExpressions:
        |[CASE WHEN (SALARY > 8000.00) AND (SALARY < 10000.00) THEN SALARY ELSE 0.00 END],
        |""".stripMargin.replaceAll("\n", " "))
    checkAnswer(df3, Seq(Row(0, 44000), Row(9000, 9000)))

    val df4 = sql(
      """
        |SELECT DEPT, CASE WHEN SALARY > 8000 AND SALARY < 10000 THEN SALARY ELSE 0 END as key,
        |  SUM(SALARY) FROM h2.test.employee GROUP BY DEPT, key""".stripMargin)
    checkAggregateRemoved(df4)
    checkPushedInfo(df4,
      """
        |PushedAggregates: [SUM(SALARY)],
        |PushedFilters: [],
        |PushedGroupByExpressions:
        |[DEPT, CASE WHEN (SALARY > 8000.00) AND (SALARY < 10000.00) THEN SALARY ELSE 0.00 END],
        |""".stripMargin.replaceAll("\n", " "))
    checkAnswer(df4, Seq(Row(1, 0, 10000), Row(1, 9000, 9000), Row(2, 0, 22000), Row(6, 0, 12000)))

    val df5 = spark.read
      .option("partitionColumn", "dept")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "2")
      .table("h2.test.employee")
      .groupBy($"DEPT",
        when(($"SALARY" > 8000).and($"SALARY" < 10000), $"SALARY").otherwise(0)
          .as("key"))
      .agg(sum($"SALARY"))
    checkAggregateRemoved(df5, false)
    checkPushedInfo(df5,
      """
        |PushedAggregates: [SUM(SALARY)],
        |PushedFilters: [],
        |PushedGroupByExpressions:
        |[DEPT, CASE WHEN (SALARY > 8000.00) AND (SALARY < 10000.00) THEN SALARY ELSE 0.00 END],
        |""".stripMargin.replaceAll("\n", " "))
    checkAnswer(df5, Seq(Row(1, 0, 10000), Row(1, 9000, 9000), Row(2, 0, 22000), Row(6, 0, 12000)))

    val df6 = sql(
      """
        |SELECT CASE WHEN SALARY > 8000 AND is_manager <> false THEN SALARY ELSE 0 END as key,
        |  SUM(SALARY) FROM h2.test.employee GROUP BY key""".stripMargin)
    checkAggregateRemoved(df6)
    checkPushedInfo(df6,
      """
        |PushedAggregates: [SUM(SALARY)],
        |PushedFilters: [],
        |PushedGroupByExpressions:
        |[CASE WHEN (SALARY > 8000.00) AND (IS_MANAGER = true) THEN SALARY ELSE 0.00 END],
        |""".stripMargin.replaceAll("\n", " "))
    checkAnswer(df6, Seq(Row(0, 21000), Row(10000, 20000), Row(12000, 12000)))

    val df7 = sql(
      """
        |SELECT CASE WHEN SALARY > 8000 OR is_manager <> false THEN SALARY ELSE 0 END as key,
        |  SUM(SALARY) FROM h2.test.employee GROUP BY key""".stripMargin)
    checkAggregateRemoved(df7)
    checkPushedInfo(df7,
      """
        |PushedAggregates: [SUM(SALARY)],
        |PushedFilters: [],
        |PushedGroupByExpressions:
        |[CASE WHEN (SALARY > 8000.00) OR (IS_MANAGER = true) THEN SALARY ELSE 0.00 END],
        |""".stripMargin.replaceAll("\n", " "))
    checkAnswer(df7, Seq(Row(10000, 20000), Row(12000, 24000), Row(9000, 9000)))

    val df8 = sql(
      """
        |SELECT CASE WHEN NOT(is_manager <> false) THEN SALARY ELSE 0 END as key,
        |  SUM(SALARY) FROM h2.test.employee GROUP BY key""".stripMargin)
    checkAggregateRemoved(df8)
    checkPushedInfo(df8,
      """
        |PushedAggregates: [SUM(SALARY)],
        |PushedFilters: [],
        |PushedGroupByExpressions:
        |[CASE WHEN NOT (IS_MANAGER = true) THEN SALARY ELSE 0.00 END],
        |""".stripMargin.replaceAll("\n", " "))
    checkAnswer(df8, Seq(Row(0, 32000), Row(12000, 12000), Row(9000, 9000)))
  }

  test("SPARK-62455: partial push-down compensation does not mis-rewrite an aggregate " +
      "argument that is itself a GROUP BY key") {
    // `is_manager` is both `count`'s argument and the GROUP BY key, so the compensation
    // rewrite must replace the whole `count(is_manager)` aggregate before it ever looks at
    // its `is_manager` child, instead of first replacing that child with the pushed GROUP BY
    // output. Grouping by `is_manager` (rather than e.g. `name`) matters: every JDBC
    // partition's own partial COUNT already needs to combine more than one row per group
    // (3 `true` and 2 `false` rows, all in the same `dept >= 1` partition), so a compensation
    // that silently dropped back to 1 row per group would be caught instead of accidentally
    // producing the right answer.
    val df = spark.read
      .option("partitionColumn", "dept")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "2")
      .table("h2.test.employee")
      .groupBy($"is_manager")
      .agg(count($"is_manager").as("cnt"))
    checkAggregateRemoved(df, false)
    checkPushedInfo(df,
      "PushedAggregates: [COUNT(IS_MANAGER)]",
      "PushedGroupByExpressions: [IS_MANAGER]")
    checkAnswer(df, Seq(Row(false, 2), Row(true, 3)))
  }

  test("SPARK-62455: partial push-down compensation does not mis-rewrite a GROUP BY " +
      "expression that itself contains another GROUP BY key") {
    // `DEPT` is both a standalone GROUP BY key and referenced inside the `CASE WHEN` GROUP BY
    // key, so the compensation rewrite must replace the whole `CASE WHEN` expression before
    // it ever looks at the `DEPT` reference nested inside it.
    val df = spark.read
      .option("partitionColumn", "dept")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "2")
      .table("h2.test.employee")
      .groupBy($"DEPT", when($"DEPT" > 1, $"SALARY").otherwise(0).as("key"))
      .agg(sum($"SALARY"))
    checkAggregateRemoved(df, false)
    checkPushedInfo(df,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedGroupByExpressions: [DEPT, CASE WHEN DEPT > 1 THEN SALARY ELSE 0.00 END]")
    checkAnswer(df, Seq(
      Row(1, 0, 19000), Row(2, 12000, 12000), Row(2, 10000, 10000), Row(6, 12000, 12000)))
  }

  test("scan with aggregate push-down: DISTINCT SUM with group by") {
    val df = sql("SELECT SUM(DISTINCT SALARY) FROM h2.test.employee GROUP BY DEPT")
    checkAggregateRemoved(df)
    checkPushedInfo(df,
      "PushedAggregates: [SUM(DISTINCT SALARY)]",
      "PushedFilters: []",
      "PushedGroupByExpressions: [DEPT]")
    checkAnswer(df, Seq(Row(19000), Row(22000), Row(12000)))
  }

  test("scan with aggregate push-down: with multiple group by columns") {
    val df = sql("SELECT MAX(SALARY), MIN(BONUS) FROM h2.test.employee WHERE dept > 0" +
      " GROUP BY DEPT, NAME")
    checkFiltersRemoved(df)
    checkAggregateRemoved(df)
    checkPushedInfo(df,
      "PushedAggregates: [MAX(SALARY), MIN(BONUS)]",
      "PushedFilters: [DEPT IS NOT NULL, DEPT > 0]",
      "PushedGroupByExpressions: [DEPT, NAME]")
    checkAnswer(df, Seq(Row(9000, 1200), Row(12000, 1200), Row(10000, 1300),
      Row(10000, 1000), Row(12000, 1200)))
  }

  test("scan with aggregate push-down: with concat multiple group key in project") {
    val df1 = sql("SELECT concat_ws('#', DEPT, NAME), MAX(SALARY) FROM h2.test.employee" +
      " WHERE dept > 0 GROUP BY DEPT, NAME")
    val filters1 = df1.queryExecution.optimizedPlan.collectFirst {
      case f: Filter => f
    }
    assert(filters1.isEmpty)
    checkAggregateRemoved(df1)
    checkPushedInfo(df1,
      "PushedAggregates: [MAX(SALARY)]",
      "PushedFilters: [DEPT IS NOT NULL, DEPT > 0]",
      "PushedGroupByExpressions: [DEPT, NAME]")
    checkAnswer(df1, Seq(Row("1#amy", 10000), Row("1#cathy", 9000), Row("2#alex", 12000),
      Row("2#david", 10000), Row("6#jen", 12000)))

    val df2 = sql("SELECT concat_ws('#', DEPT, NAME), MAX(SALARY) + MIN(BONUS)" +
      " FROM h2.test.employee WHERE dept > 0 GROUP BY DEPT, NAME")
    val filters2 = df2.queryExecution.optimizedPlan.collectFirst {
      case f: Filter => f
    }
    assert(filters2.isEmpty)
    checkAggregateRemoved(df2)
    checkPushedInfo(df2,
      "PushedAggregates: [MAX(SALARY), MIN(BONUS)]",
      "PushedFilters: [DEPT IS NOT NULL, DEPT > 0]",
      "PushedGroupByExpressions: [DEPT, NAME]")
    checkAnswer(df2, Seq(Row("1#amy", 11000), Row("1#cathy", 10200), Row("2#alex", 13200),
      Row("2#david", 11300), Row("6#jen", 13200)))

    val df3 = sql("SELECT concat_ws('#', DEPT, NAME), MAX(SALARY) + MIN(BONUS)" +
      " FROM h2.test.employee WHERE dept > 0 GROUP BY concat_ws('#', DEPT, NAME)")
    checkFiltersRemoved(df3)
    checkAggregateRemoved(df3, false)
    checkPushedInfo(df3, "PushedFilters: [DEPT IS NOT NULL, DEPT > 0]")
    checkAnswer(df3, Seq(Row("1#amy", 11000), Row("1#cathy", 10200), Row("2#alex", 13200),
      Row("2#david", 11300), Row("6#jen", 13200)))
  }

  test("scan with aggregate push-down: with having clause") {
    val df = sql("SELECT MAX(SALARY), MIN(BONUS) FROM h2.test.employee WHERE dept > 0" +
      " GROUP BY DEPT having MIN(BONUS) > 1000")
    // filter over aggregate not push down
    checkFiltersRemoved(df, false)
    checkAggregateRemoved(df)
    checkPushedInfo(df,
      "PushedAggregates: [MAX(SALARY), MIN(BONUS)]",
      "PushedFilters: [DEPT IS NOT NULL, DEPT > 0]",
      "PushedGroupByExpressions: [DEPT]")
    checkAnswer(df, Seq(Row(12000, 1200), Row(12000, 1200)))
  }

  test("scan with aggregate push-down: alias over aggregate") {
    val df = sql("SELECT * FROM h2.test.employee")
      .groupBy($"DEPT")
      .min("SALARY").as("total")
    checkAggregateRemoved(df)
    checkPushedInfo(df,
      "PushedAggregates: [MIN(SALARY)]",
      "PushedFilters: []",
      "PushedGroupByExpressions: [DEPT]")
    checkAnswer(df, Seq(Row(1, 9000), Row(2, 10000), Row(6, 12000)))
  }

  test("scan with aggregate push-down: order by alias over aggregate") {
    val df = spark.table("h2.test.employee")
    val query = df.select($"DEPT", $"SALARY")
      .filter($"DEPT" > 0)
      .groupBy($"DEPT")
      .agg(sum($"SALARY").as("total"))
      .filter($"total" > 1000)
      .orderBy($"total")
    checkFiltersRemoved(query, false)// filter over aggregate not pushed down
    checkAggregateRemoved(query)
    checkPushedInfo(query,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedFilters: [DEPT IS NOT NULL, DEPT > 0]",
      "PushedGroupByExpressions: [DEPT]")
    checkAnswer(query, Seq(Row(6, 12000), Row(1, 19000), Row(2, 22000)))
  }

  test("scan with aggregate push-down: udf over aggregate") {
    val df = spark.table("h2.test.employee")
    val decrease = udf { (x: Double, y: Double) => x - y }
    val query = df.select(decrease(sum($"SALARY"), sum($"BONUS")).as("value"))
    checkAggregateRemoved(query)
    checkPushedInfo(query, "PushedAggregates: [SUM(SALARY), SUM(BONUS)]")
    checkAnswer(query, Seq(Row(47100.0)))
  }

  test("scan with aggregate push-down: partition columns are same as group by columns") {
    val df = spark.read
      .option("partitionColumn", "dept")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "2")
      .table("h2.test.employee")
      .groupBy($"dept")
      .count()
    checkAggregateRemoved(df)
    checkAnswer(df, Seq(Row(1, 2), Row(2, 2), Row(6, 1)))
  }

  test("scan with aggregate push-down: VAR_POP VAR_SAMP with filter and group by") {
    val df = sql(
      """
        |SELECT
        |  VAR_POP(bonus),
        |  VAR_POP(DISTINCT bonus),
        |  VAR_SAMP(bonus),
        |  VAR_SAMP(DISTINCT bonus)
        |FROM h2.test.employee WHERE dept > 0 GROUP BY DePt""".stripMargin)
    checkFiltersRemoved(df)
    checkAggregateRemoved(df)
    checkPushedInfo(df,
      """
        |PushedAggregates: [VAR_POP(BONUS), VAR_POP(DISTINCT BONUS),
        |VAR_SAMP(BONUS), VAR_SAMP(DISTINCT BONUS)],
        |PushedFilters: [DEPT IS NOT NULL, DEPT > 0],
        |PushedGroupByExpressions: [DEPT],
        |""".stripMargin.replaceAll("\n", " "))
    checkAnswer(df, Seq(Row(10000d, 10000d, 20000d, 20000d),
      Row(2500d, 2500d, 5000d, 5000d), Row(0d, 0d, null, null)))
  }

  test("scan with aggregate push-down: STDDEV_POP STDDEV_SAMP with filter and group by") {
    val df = sql(
      """
        |SELECT
        |  STDDEV_POP(bonus),
        |  STDDEV_POP(DISTINCT bonus),
        |  STDDEV_SAMP(bonus),
        |  STDDEV_SAMP(DISTINCT bonus)
        |FROM h2.test.employee WHERE dept > 0 GROUP BY DePt""".stripMargin)
    checkFiltersRemoved(df)
    checkAggregateRemoved(df)
    checkPushedInfo(df,
      """
        |PushedAggregates: [STDDEV_POP(BONUS), STDDEV_POP(DISTINCT BONUS),
        |STDDEV_SAMP(BONUS), STDDEV_SAMP(DISTINCT BONUS)],
        |PushedFilters: [DEPT IS NOT NULL, DEPT > 0],
        |PushedGroupByExpressions: [DEPT],
        |""".stripMargin.replaceAll("\n", " "))
    checkAnswer(df, Seq(Row(100d, 100d, 141.4213562373095d, 141.4213562373095d),
      Row(50d, 50d, 70.71067811865476d, 70.71067811865476d), Row(0d, 0d, null, null)))
  }

  test("scan with aggregate push-down: COVAR_POP COVAR_SAMP with filter and group by") {
    val df1 = sql("SELECT COVAR_POP(bonus, bonus), COVAR_SAMP(bonus, bonus)" +
      " FROM h2.test.employee WHERE dept > 0 GROUP BY DePt")
    checkFiltersRemoved(df1)
    checkAggregateRemoved(df1)
    checkPushedInfo(df1,
      "PushedAggregates: [COVAR_POP(BONUS, BONUS), COVAR_SAMP(BONUS, BONUS)]",
      "PushedFilters: [DEPT IS NOT NULL, DEPT > 0]",
      "PushedGroupByExpressions: [DEPT]")
    checkAnswer(df1, Seq(Row(10000d, 20000d), Row(2500d, 5000d), Row(0d, null)))

    val df2 = sql("SELECT COVAR_POP(DISTINCT bonus, bonus), COVAR_SAMP(DISTINCT bonus, bonus)" +
      " FROM h2.test.employee WHERE dept > 0 GROUP BY DePt")
    checkFiltersRemoved(df2)
    checkAggregateRemoved(df2, false)
    checkPushedInfo(df2, "PushedFilters: [DEPT IS NOT NULL, DEPT > 0]")
    checkAnswer(df2, Seq(Row(10000d, 20000d), Row(2500d, 5000d), Row(0d, null)))
  }

  test("scan with aggregate push-down: CORR with filter and group by") {
    val df1 = sql("SELECT CORR(bonus, bonus) FROM h2.test.employee WHERE dept > 0" +
      " GROUP BY DePt")
    checkFiltersRemoved(df1)
    checkAggregateRemoved(df1)
    checkPushedInfo(df1,
      "PushedAggregates: [CORR(BONUS, BONUS)]",
      "PushedFilters: [DEPT IS NOT NULL, DEPT > 0]",
      "PushedGroupByExpressions: [DEPT]")
    checkAnswer(df1, Seq(Row(1d), Row(1d), Row(null)))

    val df2 = sql("SELECT CORR(DISTINCT bonus, bonus) FROM h2.test.employee WHERE dept > 0" +
      " GROUP BY DePt")
    checkFiltersRemoved(df2)
    checkAggregateRemoved(df2, false)
    checkPushedInfo(df2, "PushedFilters: [DEPT IS NOT NULL, DEPT > 0]")
    checkAnswer(df2, Seq(Row(1d), Row(1d), Row(null)))
  }

  test("scan with aggregate push-down: linear regression functions with filter and group by") {
    val df1 = sql(
      """
        |SELECT
        |  REGR_INTERCEPT(bonus, bonus),
        |  REGR_R2(bonus, bonus),
        |  REGR_SLOPE(bonus, bonus),
        |  REGR_SXY(bonus, bonus)
        |FROM h2.test.employee WHERE dept > 0 GROUP BY DePt""".stripMargin)
    checkFiltersRemoved(df1)
    checkAggregateRemoved(df1)
    checkPushedInfo(df1,
      """
        |PushedAggregates: [REGR_INTERCEPT(BONUS, BONUS), REGR_R2(BONUS, BONUS),
        |REGR_SLOPE(BONUS, BONUS), REGR_SXY(BONUS, BONUS)],
        |PushedFilters: [DEPT IS NOT NULL, DEPT > 0],
        |PushedGroupByExpressions: [DEPT],
        |""".stripMargin.replaceAll("\n", " "))
    checkAnswer(df1,
      Seq(Row(0.0, 1.0, 1.0, 20000.0), Row(0.0, 1.0, 1.0, 5000.0), Row(null, null, null, 0.0)))

    val df2 = sql(
      """
        |SELECT
        |  REGR_INTERCEPT(DISTINCT bonus, bonus),
        |  REGR_R2(DISTINCT bonus, bonus),
        |  REGR_SLOPE(DISTINCT bonus, bonus),
        |  REGR_SXY(DISTINCT bonus, bonus)
        |FROM h2.test.employee WHERE dept > 0 GROUP BY DePt""".stripMargin)
    checkFiltersRemoved(df2)
    checkAggregateRemoved(df2, false)
    checkPushedInfo(df2,
      "PushedFilters: [DEPT IS NOT NULL, DEPT > 0]",
      "ReadSchema:")
    checkAnswer(df2,
      Seq(Row(0.0, 1.0, 1.0, 20000.0), Row(0.0, 1.0, 1.0, 5000.0), Row(null, null, null, 0.0)))

    val df3 = sql(
      """
        |SELECT
        |  REGR_AVGX(bonus, bonus),
        |  REGR_AVGY(bonus, bonus)
        |FROM h2.test.employee WHERE dept > 0 GROUP BY DePt""".stripMargin)
    checkFiltersRemoved(df3)
    checkAggregateRemoved(df3)
    checkPushedInfo(df3,
      """
        |PushedAggregates: [AVG(CASE WHEN BONUS IS NOT NULL THEN BONUS ELSE NULL END)],
        |PushedFilters: [DEPT IS NOT NULL, DEPT > 0],
        |PushedGroupByExpressions: [DEPT],
        |""".stripMargin.replaceAll("\n", " "))
    checkAnswer(df3, Seq(Row(1100.0, 1100.0), Row(1200.0, 1200.0), Row(1250.0, 1250.0)))

    val df4 = sql(
      """
        |SELECT
        |  REGR_AVGX(DISTINCT bonus, bonus),
        |  REGR_AVGY(DISTINCT bonus, bonus)
        |FROM h2.test.employee WHERE dept > 0 GROUP BY DePt""".stripMargin)
    checkFiltersRemoved(df4)
    checkAggregateRemoved(df4)
    checkPushedInfo(df4,
      """
        |PushedAggregates: [AVG(DISTINCT CASE WHEN BONUS IS NOT NULL THEN BONUS ELSE NULL END)],
        |PushedFilters: [DEPT IS NOT NULL, DEPT > 0],
        |PushedGroupByExpressions: [DEPT],
        |""".stripMargin.replaceAll("\n", " "))
    checkAnswer(df4, Seq(Row(1100.0, 1100.0), Row(1200.0, 1200.0), Row(1250.0, 1250.0)))
  }

  test("scan with aggregate push-down: MODE with filter and group by") {
    val df1 = sql(
      """
        |SELECT
        |  dept,
        |  MODE(salary, true)
        |FROM h2.test.employee WHERE dept > 0 GROUP BY DePt""".stripMargin)
    checkFiltersRemoved(df1)
    checkAggregateRemoved(df1)
    checkPushedInfo(df1,
      """
        |PushedAggregates: [MODE() WITHIN GROUP (ORDER BY SALARY ASC NULLS FIRST)],
        |PushedFilters: [DEPT IS NOT NULL, DEPT > 0],
        |PushedGroupByExpressions: [DEPT],
        |""".stripMargin.replaceAll("\n", " "))
    checkAnswer(df1, Seq(Row(1, 9000.00), Row(2, 10000.00), Row(6, 12000.00)))

    val df2 = sql(
      """
        |SELECT
        |  dept,
        |  MODE(salary)
        |FROM h2.test.employee WHERE dept > 0 GROUP BY DePt""".stripMargin)
    checkFiltersRemoved(df2)
    checkAggregateRemoved(df2, false)
    checkPushedInfo(df2,
      """
        |PushedFilters: [DEPT IS NOT NULL, DEPT > 0],
        |""".stripMargin.replaceAll("\n", " "))
    checkAnswer(df2, Seq(Row(1, 10000.00), Row(2, 10000.00), Row(6, 12000.00)))

    val df3 = sql(
      """
        |SELECT
        |  dept,
        |  MODE() WITHIN GROUP (ORDER BY salary)
        |FROM h2.test.employee WHERE dept > 0 GROUP BY DePt""".stripMargin)
    checkFiltersRemoved(df3)
    checkAggregateRemoved(df3)
    checkPushedInfo(df3,
      """
        |PushedAggregates: [MODE() WITHIN GROUP (ORDER BY SALARY ASC NULLS FIRST)],
        |PushedFilters: [DEPT IS NOT NULL, DEPT > 0],
        |PushedGroupByExpressions: [DEPT],
        |""".stripMargin.replaceAll("\n", " "))
    checkAnswer(df3, Seq(Row(1, 9000.00), Row(2, 10000.00), Row(6, 12000.00)))

    val df4 = sql(
      """
        |SELECT
        |  dept,
        |  MODE() WITHIN GROUP (ORDER BY salary DESC)
        |FROM h2.test.employee WHERE dept > 0 GROUP BY DePt""".stripMargin)
    checkFiltersRemoved(df4)
    checkAggregateRemoved(df4)
    checkPushedInfo(df4,
      """
        |PushedAggregates: [MODE() WITHIN GROUP (ORDER BY SALARY DESC NULLS LAST)],
        |PushedFilters: [DEPT IS NOT NULL, DEPT > 0],
        |PushedGroupByExpressions: [DEPT],
        |""".stripMargin.replaceAll("\n", " "))
    checkAnswer(df4, Seq(Row(1, 10000.00), Row(2, 12000.00), Row(6, 12000.00)))
  }

  test("scan with aggregate push-down: PERCENTILE & PERCENTILE_DISC with filter and group by") {
    val df1 = sql(
      """
        |SELECT
        |  dept,
        |  PERCENTILE(salary, 0.5)
        |FROM h2.test.employee WHERE dept > 0 GROUP BY DePt""".stripMargin)
    checkFiltersRemoved(df1)
    checkAggregateRemoved(df1)
    checkPushedInfo(df1,
      """
        |PushedAggregates: [PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY SALARY ASC NULLS FIRST)],
        |PushedFilters: [DEPT IS NOT NULL, DEPT > 0],
        |PushedGroupByExpressions: [DEPT],
        |""".stripMargin.replaceAll("\n", " "))
    checkAnswer(df1, Seq(Row(1, 9500.00), Row(2, 11000.00), Row(6, 12000.00)))

    val df2 = sql(
      """
        |SELECT
        |  dept,
        |  PERCENTILE_CONT(0.3) WITHIN GROUP (ORDER BY SALARY),
        |  PERCENTILE_CONT(0.3) WITHIN GROUP (ORDER BY SALARY DESC)
        |FROM h2.test.employee WHERE dept > 0 GROUP BY DePt""".stripMargin)
    checkFiltersRemoved(df2)
    checkAggregateRemoved(df2)
    checkPushedInfo(df2,
      """
        |PushedAggregates: [PERCENTILE_CONT(0.3) WITHIN GROUP (ORDER BY SALARY ASC NULLS FIRST),
        |PERCENTILE_CONT(0.3) WITHIN GROUP (ORDER BY SALARY DESC NULLS LAST)],
        |PushedFilters: [DEPT IS NOT NULL, DEPT > 0],
        |PushedGroupByExpressions: [DEPT],
        |""".stripMargin.replaceAll("\n", " "))
    checkAnswer(df2,
      Seq(Row(1, 9300.0, 9700.0), Row(2, 10600.0, 11400.0), Row(6, 12000.0, 12000.0)))

    val df3 = sql(
      """
        |SELECT
        |  dept,
        |  PERCENTILE_DISC(0.3) WITHIN GROUP (ORDER BY SALARY),
        |  PERCENTILE_DISC(0.3) WITHIN GROUP (ORDER BY SALARY DESC)
        |FROM h2.test.employee WHERE dept > 0 GROUP BY DePt""".stripMargin)
    checkFiltersRemoved(df3)
    checkAggregateRemoved(df3)
    checkPushedInfo(df3,
      """
        |PushedAggregates: [PERCENTILE_DISC(0.3) WITHIN GROUP (ORDER BY SALARY ASC NULLS FIRST),
        |PERCENTILE_DISC(0.3) WITHIN GROUP (ORDER BY SALARY DESC NULLS LAST)],
        |PushedFilters: [DEPT IS NOT NULL, DEPT > 0],
        |PushedGroupByExpressions: [DEPT],
        |""".stripMargin.replaceAll("\n", " "))
    checkAnswer(df3,
      Seq(Row(1, 9000.0, 10000.0), Row(2, 10000.0, 12000.0), Row(6, 12000.0, 12000.0)))
  }

  test("scan with aggregate push-down: aggregate over alias push down") {
    val cols = Seq("a", "b", "c", "d", "e")
    val df1 = sql("SELECT * FROM h2.test.employee").toDF(cols: _*)
    val df2 = df1.groupBy().sum("c")
    checkAggregateRemoved(df2)
    df2.queryExecution.optimizedPlan.collect {
      case relation: DataSourceV2ScanRelation =>
        val expectedPlanFragment =
          "PushedAggregates: [SUM(SALARY)], PushedFilters: [], PushedGroupByExpressions: []"
        checkKeywordsExistsInExplain(df2, expectedPlanFragment)
        relation.scan match {
          case v1: V1ScanWrapper =>
            assert(v1.pushedDownOperators.aggregation.nonEmpty)
      }
    }
    checkAnswer(df2, Seq(Row(53000.00)))
  }

  test("scan with aggregate push-down: aggregate with partially pushed down filters" +
    "will NOT push down") {
    val df = spark.table("h2.test.employee")
    val name = udf { (x: String) => x.matches("cat|dav|amy") }
    val sub = udf { (x: String) => x.substring(0, 3) }
    val query = df.select($"SALARY", $"BONUS", sub($"NAME").as("shortName"))
      .filter("SALARY > 100")
      .filter(name($"shortName"))
      .agg(sum($"SALARY").as("sum_salary"))
    checkAggregateRemoved(query, false)
    query.queryExecution.optimizedPlan.collect {
      case relation: DataSourceV2ScanRelation => relation.scan match {
        case v1: V1ScanWrapper =>
          assert(v1.pushedDownOperators.aggregation.isEmpty)
      }
    }
    checkAnswer(query, Seq(Row(29000.0)))
  }

  test("scan with aggregate push-down: aggregate function with CASE WHEN") {
    val df = sql(
      """
        |SELECT
        |  COUNT(CASE WHEN SALARY > 8000 AND SALARY < 10000 THEN SALARY ELSE 0 END),
        |  COUNT(CASE WHEN SALARY > 8000 AND SALARY <= 13000 THEN SALARY ELSE 0 END),
        |  COUNT(CASE WHEN SALARY > 11000 OR SALARY < 10000 THEN SALARY ELSE 0 END),
        |  COUNT(CASE WHEN SALARY >= 12000 OR SALARY < 9000 THEN SALARY ELSE 0 END),
        |  COUNT(CASE WHEN SALARY >= 12000 OR NOT(SALARY >= 9000) THEN SALARY ELSE 0 END),
        |  MAX(CASE WHEN NOT(SALARY > 10000) AND SALARY >= 8000 THEN SALARY ELSE 0 END),
        |  MAX(CASE WHEN NOT(SALARY > 9000) OR SALARY > 10000 THEN SALARY ELSE 0 END),
        |  MAX(CASE WHEN NOT(SALARY > 10000) AND NOT(SALARY < 8000) THEN SALARY ELSE 0 END),
        |  MAX(CASE WHEN NOT(SALARY != 0) OR NOT(SALARY < 8000) THEN SALARY ELSE 0 END),
        |  MAX(CASE WHEN NOT(SALARY > 8000 AND SALARY < 10000) THEN 0 ELSE SALARY END),
        |  MIN(CASE WHEN NOT(SALARY > 8000 OR SALARY IS NULL) THEN SALARY ELSE 0 END),
        |  SUM(CASE WHEN SALARY > 10000 THEN 2 WHEN SALARY > 8000 THEN 1 END),
        |  AVG(CASE WHEN NOT(SALARY > 8000 OR SALARY IS NOT NULL) THEN SALARY ELSE 0 END)
        |FROM h2.test.employee GROUP BY DEPT
      """.stripMargin)
    checkAggregateRemoved(df)
    checkPushedInfo(df,
      "PushedAggregates: " +
        "[COUNT(CASE WHEN (SALARY > 8000.00) AND (SALARY < 10000.00) THEN SALARY ELSE 0.00 END), " +
        "COUNT(CASE WHEN (SALARY > 8000.00) AND (SALARY <= 13000.00) THEN SALARY ELSE 0.00 END), " +
        "COUNT(CASE WHEN (SALARY > 11000.00) OR (SALARY < 10000.00) THEN SALARY ELSE 0.00 END), " +
        "COUNT(CASE WHEN (SALARY >= 12000.00) OR (SALARY < 9000.00) THEN SALARY ELSE 0.00 END), " +
        "MAX(CASE WHEN (SALARY <= 10000.00) AND (SALARY >= 8000.00) THEN SALARY ELSE 0.00 END), " +
        "MAX(CASE WHEN (SALARY <= 9000.00) OR (SALARY > 10000.00) THEN SALARY ELSE 0.00 END), " +
        "MAX(CASE WHEN (SALARY = 0.00) OR (SALARY >= 8000.00) THEN SALARY ELSE 0.00 END), " +
        "MAX(CASE WHEN (SALARY <= 8000.00) OR (SALARY >= 10000.00) THEN 0.00 ELSE SALARY END), " +
        "MIN(CASE WHEN (SALARY <= 8000.00) AND (SALARY IS NOT NULL) THEN SALARY ELSE 0.00 END), " +
        "SUM(CASE WHEN SALARY > 10000.00 THEN 2 WHEN SALARY > 8000.00 THEN 1 END), " +
        "AVG(CASE WHEN (SALARY <= 8000.00) AND (SALARY IS NULL) THEN SALARY ELSE 0.00 END)]",
        "PushedFilters: []",
        "PushedGroupByExpressions: [DEPT],")
    checkAnswer(df, Seq(Row(1, 1, 1, 1, 1, 0d, 12000d, 0d, 12000d, 0d, 0d, 2, 0d),
      Row(2, 2, 2, 2, 2, 10000d, 12000d, 10000d, 12000d, 0d, 0d, 3, 0d),
      Row(2, 2, 2, 2, 2, 10000d, 9000d, 10000d, 10000d, 9000d, 0d, 2, 0d)))
  }

  test("scan with aggregate push-down: aggregate function with binary arithmetic") {
    Seq(false, true).foreach { ansiMode =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiMode.toString) {
        val df = sql("SELECT SUM(2147483647 + DEPT) FROM h2.test.employee")
        checkAggregateRemoved(df, ansiMode)
        val expectedPlanFragment = if (ansiMode) {
          "PushedAggregates: [SUM(DEPT + 2147483647)], " +
            "PushedFilters: [], " +
            "PushedGroupByExpressions: []"
        } else {
          "PushedFilters: []"
        }
        checkPushedInfo(df, expectedPlanFragment)
        if (ansiMode) {
          val e = intercept[SparkException] {
            checkAnswer(df, Seq(Row(-10737418233L)))
          }
          assert(e.getMessage.contains(
            "org.h2.jdbc.JdbcSQLDataException: Numeric value out of range: \"2147483648\""))
        } else {
          checkAnswer(df, Seq(Row(-10737418233L)))
        }
      }
    }
  }

  test("scan with aggregate push-down: aggregate function with UDF") {
    val df = spark.table("h2.test.employee")
    val decrease = udf { (x: Double, y: Double) => x - y }
    val query = df.select(sum(decrease($"SALARY", $"BONUS")).as("value"))
    checkAggregateRemoved(query, false)
    checkPushedInfo(query, "PushedFilters: []")
    checkAnswer(query, Seq(Row(47100.0)))
  }

  test("scan with aggregate push-down: partition columns with multi group by columns") {
    val df = spark.read
      .option("partitionColumn", "dept")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "2")
      .table("h2.test.employee")
      .groupBy($"dept", $"name")
      .count()
    checkAggregateRemoved(df, false)
    checkAnswer(df, Seq(Row(1, "amy", 1), Row(1, "cathy", 1),
      Row(2, "alex", 1), Row(2, "david", 1), Row(6, "jen", 1)))
  }

  test("scan with aggregate push-down: partition columns is different from group by columns") {
    val df = spark.read
      .option("partitionColumn", "dept")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "2")
      .table("h2.test.employee")
      .groupBy($"name")
      .count()
    checkAggregateRemoved(df, false)
    checkAnswer(df,
      Seq(Row("alex", 1), Row("amy", 1), Row("cathy", 1), Row("david", 1), Row("jen", 1)))
  }

  test("column name with composite field") {
    checkAnswer(sql("SELECT `dept id`, `dept.id` FROM h2.test.dept"), Seq(Row(1, 1), Row(2, 1)))

    val df1 = sql("SELECT COUNT(`dept id`) FROM h2.test.dept")
    checkPushedInfo(df1, "PushedAggregates: [COUNT(`dept id`)]")
    checkAnswer(df1, Seq(Row(2)))

    val df2 = sql("SELECT `dept.id`, COUNT(`dept id`) FROM h2.test.dept GROUP BY `dept.id`")
    checkPushedInfo(df2,
      "PushedGroupByExpressions: [`dept.id`]",
      "PushedAggregates: [COUNT(`dept id`)]")
    checkAnswer(df2, Seq(Row(1, 2)))

    val df3 = sql("SELECT `dept id`, COUNT(`dept.id`) FROM h2.test.dept GROUP BY `dept id`")
    checkPushedInfo(df3,
      "PushedGroupByExpressions: [`dept id`]",
      "PushedAggregates: [COUNT(`dept.id`)]")
    checkAnswer(df3, Seq(Row(1, 1), Row(2, 1)))
  }

  test("column name with non-ascii") {
    // scalastyle:off
    checkAnswer(sql("SELECT `名` FROM h2.test.person"), Seq(Row(1), Row(2)))
    val df = sql("SELECT COUNT(`名`) FROM h2.test.person")
    checkAggregateRemoved(df)
    checkPushedInfo(df, "PushedAggregates: [COUNT(`名`)]")
    checkAnswer(df, Seq(Row(2)))
    // scalastyle:on
  }

  test("scan with aggregate push-down: complete push-down SUM, AVG, COUNT") {
    val df = spark.read
      .option("partitionColumn", "dept")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "1")
      .table("h2.test.employee")
      .agg(sum($"SALARY").as("sum"), avg($"SALARY").as("avg"), count($"SALARY").as("count"))
    checkAggregateRemoved(df)
    checkPushedInfo(df, "PushedAggregates: [SUM(SALARY), AVG(SALARY), COUNT(SALARY)]")
    checkAnswer(df, Seq(Row(53000.00, 10600.000000, 5)))

    val df2 = spark.read
      .option("partitionColumn", "dept")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "1")
      .table("h2.test.employee")
      .groupBy($"name")
      .agg(sum($"SALARY").as("sum"), avg($"SALARY").as("avg"), count($"SALARY").as("count"))
    checkAggregateRemoved(df)
    checkPushedInfo(df, "PushedAggregates: [SUM(SALARY), AVG(SALARY), COUNT(SALARY)]")
    checkAnswer(df2, Seq(
      Row("alex", 12000.00, 12000.000000, 1),
      Row("amy", 10000.00, 10000.000000, 1),
      Row("cathy", 9000.00, 9000.000000, 1),
      Row("david", 10000.00, 10000.000000, 1),
      Row("jen", 12000.00, 12000.000000, 1)))
  }

  test("scan with aggregate push-down: partial push-down SUM, AVG, COUNT") {
    val df = spark.read
      .option("partitionColumn", "dept")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "2")
      .table("h2.test.employee")
      .agg(sum($"SALARY").as("sum"), avg($"SALARY").as("avg"), count($"SALARY").as("count"))
    checkAggregateRemoved(df, false)
    checkPushedInfo(df, "PushedAggregates: [SUM(SALARY), COUNT(SALARY)]")
    checkAnswer(df, Seq(Row(53000.00, 10600.000000, 5)))

    val df2 = spark.read
      .option("partitionColumn", "dept")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "2")
      .table("h2.test.employee")
      .groupBy($"name")
      .agg(sum($"SALARY").as("sum"), avg($"SALARY").as("avg"), count($"SALARY").as("count"))
    checkAggregateRemoved(df, false)
    checkPushedInfo(df, "PushedAggregates: [SUM(SALARY), COUNT(SALARY)]")
    checkAnswer(df2, Seq(
      Row("alex", 12000.00, 12000.000000, 1),
      Row("amy", 10000.00, 10000.000000, 1),
      Row("cathy", 9000.00, 9000.000000, 1),
      Row("david", 10000.00, 10000.000000, 1),
      Row("jen", 12000.00, 12000.000000, 1)))
  }

  test("SPARK-37895: JDBC push down with delimited special identifiers") {
    val df = sql(
      """SELECT h2.test.view1.`|col1`, h2.test.view1.`|col2`, h2.test.view2.`|col3`
        |FROM h2.test.view1 LEFT JOIN h2.test.view2
        |ON h2.test.view1.`|col1` = h2.test.view2.`|col1`""".stripMargin)
    checkAnswer(df, Seq.empty[Row])
  }

  test("scan with aggregate push-down: complete push-down aggregate with alias") {
    val df = spark.table("h2.test.employee")
      .select($"DEPT", $"SALARY".as("mySalary"))
      .groupBy($"DEPT")
      .agg(sum($"mySalary").as("total"))
      .filter($"total" > 1000)
    checkAggregateRemoved(df)
    checkPushedInfo(df,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedFilters: []",
      "PushedGroupByExpressions: [DEPT]")
    checkAnswer(df, Seq(Row(1, 19000.00), Row(2, 22000.00), Row(6, 12000.00)))

    val df2 = spark.table("h2.test.employee")
      .select($"DEPT".as("myDept"), $"SALARY".as("mySalary"))
      .groupBy($"myDept")
      .agg(sum($"mySalary").as("total"))
      .filter($"total" > 1000)
    checkAggregateRemoved(df2)
    checkPushedInfo(df2,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedFilters: []",
      "PushedGroupByExpressions: [DEPT]")
    checkAnswer(df2, Seq(Row(1, 19000.00), Row(2, 22000.00), Row(6, 12000.00)))
  }

  test("scan with aggregate push-down: partial push-down aggregate with alias") {
    val df = spark.read
      .option("partitionColumn", "DEPT")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "2")
      .table("h2.test.employee")
      .select($"NAME", $"SALARY".as("mySalary"))
      .groupBy($"NAME")
      .agg(sum($"mySalary").as("total"))
      .filter($"total" > 1000)
    checkAggregateRemoved(df, false)
    checkPushedInfo(df,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedFilters: []",
      "PushedGroupByExpressions: [NAME]")
    checkAnswer(df, Seq(Row("alex", 12000.00), Row("amy", 10000.00),
      Row("cathy", 9000.00), Row("david", 10000.00), Row("jen", 12000.00)))

    val df2 = spark.read
      .option("partitionColumn", "DEPT")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "2")
      .table("h2.test.employee")
      .select($"NAME".as("myName"), $"SALARY".as("mySalary"))
      .groupBy($"myName")
      .agg(sum($"mySalary").as("total"))
      .filter($"total" > 1000)
    checkAggregateRemoved(df2, false)
    checkPushedInfo(df2,
      "PushedAggregates: [SUM(SALARY)]",
      "PushedFilters: []",
      "PushedGroupByExpressions: [NAME]")
    checkAnswer(df2, Seq(Row("alex", 12000.00), Row("amy", 10000.00),
      Row("cathy", 9000.00), Row("david", 10000.00), Row("jen", 12000.00)))
  }

  test("scan with aggregate push-down: partial push-down SUM does not overflow " +
    "when a single JDBC partition's own partial sum already needs extra precision") {
    // `h2` pushes the aggregate down (partially, since numPartitions > 1); `h2NoAggPushDown`
    // never pushes it down, so Spark computes the whole SUM itself. Both must agree on the
    // correct answer: only `h2`'s compensation path exercises the fix under test, but
    // cross-checking against the never-pushed-down catalog guards against the fix
    // accidentally changing the answer instead of just avoiding the overflow.
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        Seq("h2" -> true, "h2NoAggPushDown" -> false).foreach { case (catalog, pushedDown) =>
          val df = spark.read
            .option("partitionColumn", "id")
            .option("lowerBound", "0")
            .option("upperBound", "2")
            .option("numPartitions", "2")
            .table(s"$catalog.test.item")
            .agg(sum($"PRICE").as("sum"))
          checkAggregateRemoved(df, false)
          if (pushedDown) {
            checkPushedInfo(df, "PushedAggregates: [SUM(PRICE)]")
          }
          checkAnswer(df, Seq(Row(new java.math.BigDecimal("111111111111111111110.246"))))
        }
      }
    }
  }

  test("scan with aggregate push-down: partial push-down SUM over a small-precision " +
    "DECIMAL(7, 2) column does not overflow when a single JDBC partition's own partial " +
    "sum already needs extra precision") {
    // Unlike `item`'s DECIMAL(23, 3), `small_item`'s DECIMAL(7, 2) has a SUM result type,
    // DECIMAL(17, 2), within `Decimal.MAX_LONG_DIGITS`. So Spark's own SUM over it, which
    // `h2NoAggPushDown` runs, takes the `DecimalAggregates` unscaled-Long path, while the
    // partial push-down re-sums the DECIMAL(17, 2) partial sums in decimal and narrows the
    // total back to DECIMAL(17, 2).
    withTable("h2.test.small_item") {
      withConnection { conn =>
        conn.prepareStatement(
          "CREATE TABLE \"test\".\"small_item\" (id INTEGER, price NUMERIC(7, 2))")
          .executeUpdate()
        conn.prepareStatement(
          "INSERT INTO \"test\".\"small_item\" VALUES (1, 99999.99), (1, 99999.99)")
          .executeUpdate()
      }
      Seq(true, false).foreach { ansiEnabled =>
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
          Seq("h2" -> true, "h2NoAggPushDown" -> false).foreach { case (catalog, pushedDown) =>
            val df = spark.read
              .option("partitionColumn", "id")
              .option("lowerBound", "0")
              .option("upperBound", "2")
              .option("numPartitions", "2")
              .table(s"$catalog.test.small_item")
              .agg(sum($"PRICE").as("sum"))
            checkAggregateRemoved(df, false)
            if (pushedDown) {
              checkPushedInfo(df, "PushedAggregates: [SUM(PRICE)]")
            }
            checkAnswer(df, Seq(Row(new java.math.BigDecimal("199999.98"))))
          }
        }
      }
    }
  }

  test("SPARK-62455: partial push-down SUM narrows via a CheckOverflow using SUM's own " +
      "eval mode") {
    def narrowingCheckOverflow(df: DataFrame): CheckOverflow = {
      val checkOverflows = df.queryExecution.optimizedPlan.collect {
        case agg: Aggregate => agg.aggregateExpressions
      }.flatten.flatMap(_.collect { case c: CheckOverflow => c })
      assert(checkOverflows.size == 1, checkOverflows)
      checkOverflows.head
    }

    def read(agg: Column): DataFrame = spark.read
      .option("partitionColumn", "id")
      .option("lowerBound", "0")
      .option("upperBound", "2")
      .option("numPartitions", "2")
      .table("h2.test.item")
      .agg(agg.as("res"))

    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        // Plain SUM and AVG take their eval mode (and so whether they throw or return null on
        // overflow) from ANSI_ENABLED, same as the un-pushed-down aggregates they compensate for.
        for (agg <- Seq(sum($"PRICE"), avg($"PRICE"))) {
          val co = narrowingCheckOverflow(read(agg))
          assert(co.dataType === DecimalType(33, 3))
          assert(co.nullOnOverflow === !ansiEnabled)
        }

        // TRY_SUM and TRY_AVG always return null on overflow, regardless of ANSI_ENABLED.
        for (agg <- Seq(try_sum($"PRICE"), try_avg($"PRICE"))) {
          val co = narrowingCheckOverflow(read(agg))
          assert(co.dataType === DecimalType(33, 3))
          assert(co.nullOnOverflow)
        }
      }
    }
  }

  test("SPARK-62455: partial push-down over a precision >= 28 decimal skips CheckOverflow " +
      "and handles cross-partition overflow per eval mode") {
    // For DECIMAL(37, 0), `sum.dataType` is already capped at DECIMAL(38, 0), so the
    // re-aggregation `Sum` also has DECIMAL(38, 0) and needs no outer `CheckOverflow`.
    val v = "9" + "0" * 36
    withTable("h2.test.large_item") {
      withConnection { conn =>
        conn.prepareStatement(
          "CREATE TABLE \"test\".\"large_item\" (id INTEGER, price NUMERIC(37, 0))")
          .executeUpdate()
        // Partition 0 (id = 0) and partition 1 (id = 1) each sum to 2.7e37 (38 digits: needs
        // extra precision over DECIMAL(37, 0), fits in DECIMAL(38, 0)); total = 5.4e37.
        conn.prepareStatement(
          "INSERT INTO \"test\".\"large_item\" VALUES " +
            s"(0, $v), (0, $v), (0, $v), (1, $v), (1, $v), (1, $v)")
          .executeUpdate()
      }
      def read(catalog: String, agg: Column): DataFrame = spark.read
        .option("partitionColumn", "id")
        .option("lowerBound", "0")
        .option("upperBound", "2")
        .option("numPartitions", "2")
        .table(s"$catalog.test.large_item")
        .agg(agg.as("res"))

      val pushedDf = read("h2", sum($"PRICE"))
      val checkOverflows = pushedDf.queryExecution.optimizedPlan.collect {
        case agg: Aggregate => agg.aggregateExpressions
      }.flatten.flatMap(_.collect { case c: CheckOverflow => c })
      assert(checkOverflows.isEmpty, checkOverflows)

      val expectedSum = new java.math.BigDecimal("54" + "0" * 36)
      Seq(true, false).foreach { ansiEnabled =>
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
          Seq("h2" -> true, "h2NoAggPushDown" -> false).foreach { case (catalog, pushedDown) =>
            val df = read(catalog, sum($"PRICE"))
            checkAggregateRemoved(df, false)
            if (pushedDown) {
              checkPushedInfo(df, "PushedAggregates: [SUM(PRICE)]")
            }
            checkAnswer(df, Seq(Row(expectedSum)))
          }
        }
      }

      // Add 3 more rows per partition: each partition's partial sum is now 5.4e37 (still fits
      // in DECIMAL(38, 0)), while the cross-partition total is 1.08e38 (39 digits: overflows
      // DECIMAL(38, 0)).
      withConnection { conn =>
        conn.prepareStatement(
          "INSERT INTO \"test\".\"large_item\" VALUES " +
            s"(0, $v), (0, $v), (0, $v), (1, $v), (1, $v), (1, $v)")
          .executeUpdate()
      }
      Seq(true, false).foreach { ansiEnabled =>
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
          Seq("h2", "h2NoAggPushDown").foreach { catalog =>
            for (agg <- Seq(sum($"PRICE"), avg($"PRICE"))) {
              val df = read(catalog, agg)
              if (ansiEnabled) {
                intercept[ArithmeticException](df.collect())
              } else {
                checkAnswer(df, Seq(Row(null)))
              }
            }
            for (agg <- Seq(try_sum($"PRICE"), try_avg($"PRICE"))) {
              checkAnswer(read(catalog, agg), Seq(Row(null)))
            }
          }
        }
      }
    }
  }

  test("scan with aggregate push-down: partial push-down AVG does not overflow " +
    "when a single JDBC partition's own partial sum already needs extra precision") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf((SQLConf.ANSI_ENABLED.key, ansiEnabled.toString)) {
        val df = spark.read
          .option("partitionColumn", "id")
          .option("lowerBound", "0")
          .option("upperBound", "2")
          .option("numPartitions", "2")
          .table("h2.test.item")
          .agg(avg($"PRICE").as("avg"))
        checkAggregateRemoved(df, false)
        checkPushedInfo(df, "PushedAggregates: [COUNT(PRICE), SUM(PRICE)]")
        checkAnswer(df, Seq(Row(new java.math.BigDecimal("55555555555555555555.1230000"))))
      }
    }
  }

  test("register h2Dialect specific functions") {
    JdbcDialects.unregisterDialect(h2Dialect)
    try {
      JdbcDialects.registerDialect(testH2Dialect)
      val df = sql("SELECT h2.my_avg(id) FROM h2.test.people")
      checkAggregateRemoved(df)
      checkAnswer(df, Row(1) :: Nil)
      checkError(
        exception = intercept[AnalysisException] {
          checkAnswer(sql("SELECT h2.test.my_avg2(id) FROM h2.test.people"), Seq.empty)
        },
        condition = "UNRESOLVED_ROUTINE",
        parameters = Map(
          "routineName" -> "`h2`.`test`.`my_avg2`",
          "searchPath" -> "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]"),
        context = ExpectedContext(
          fragment = "h2.test.my_avg2(id)",
          start = 7,
          stop = 25))
      checkError(
        exception = intercept[AnalysisException] {
          checkAnswer(sql("SELECT h2.my_avg2(id) FROM h2.test.people"), Seq.empty)
        },
        condition = "UNRESOLVED_ROUTINE",
        parameters = Map(
          "routineName" -> "`h2`.`my_avg2`",
          "searchPath" -> "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]"),
        context = ExpectedContext(
          fragment = "h2.my_avg2(id)",
          start = 7,
          stop = 20))
      // Multi-part namespace should also result in UNRESOLVED_ROUTINE
      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT * FROM h2.test.people where h2.db_name.schema_name.function_name()")
        },
        condition = "UNRESOLVED_ROUTINE",
        parameters = Map(
          "routineName" -> "`h2`.`db_name`.`schema_name`.`function_name`",
          "searchPath" -> "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]"),
        context = ExpectedContext(
          fragment = "h2.db_name.schema_name.function_name()",
          start = 35,
          stop = 72))
    } finally {
      JdbcDialects.unregisterDialect(testH2Dialect)
      JdbcDialects.registerDialect(h2Dialect)
    }
  }

  test("scan with aggregate push-down: complete push-down UDAF") {
    JdbcDialects.unregisterDialect(h2Dialect)
    try {
      JdbcDialects.registerDialect(testH2Dialect)
      val df1 = sql("SELECT h2.my_avg(id) FROM h2.test.people")
      checkAggregateRemoved(df1)
      checkPushedInfo(df1,
        "PushedAggregates: [iavg(ID)]",
        "PushedFilters: []",
        "PushedGroupByExpressions: []")
      checkAnswer(df1, Seq(Row(1)))

      val df2 = sql("SELECT name, h2.my_avg(id) FROM h2.test.people group by name")
      checkAggregateRemoved(df2)
      checkPushedInfo(df2,
        "PushedAggregates: [iavg(ID)]",
        "PushedFilters: []",
        "PushedGroupByExpressions: [NAME]")
      checkAnswer(df2, Seq(Row("fred", 1), Row("mary", 2)))
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        val df3 = sql(
          """
            |SELECT
            |  h2.my_avg(CASE WHEN NAME = 'fred' THEN id + 1 ELSE id END)
            |FROM h2.test.people
          """.stripMargin)
        checkAggregateRemoved(df3)
        checkPushedInfo(df3,
          "PushedAggregates: [iavg(CASE WHEN NAME = 'fred' THEN ID + 1 ELSE ID END)]",
          "PushedFilters: []",
          "PushedGroupByExpressions: []")
        checkAnswer(df3, Seq(Row(2)))

        val df4 = sql(
          """
            |SELECT
            |  name,
            |  h2.my_avg(CASE WHEN NAME = 'fred' THEN id + 1 ELSE id END)
            |FROM h2.test.people
            |GROUP BY name
          """.stripMargin)
        checkAggregateRemoved(df4)
        checkPushedInfo(df4,
          "PushedAggregates: [iavg(CASE WHEN NAME = 'fred' THEN ID + 1 ELSE ID END)]",
          "PushedFilters: []",
          "PushedGroupByExpressions: [NAME]")
        checkAnswer(df4, Seq(Row("fred", 2), Row("mary", 2)))
      }
    } finally {
      JdbcDialects.unregisterDialect(testH2Dialect)
      JdbcDialects.registerDialect(h2Dialect)
    }
  }

  test("Test INDEX Using SQL") {
    val loaded = Catalogs.load("h2", conf)
    val jdbcTable = loaded.asInstanceOf[TableCatalog]
      .loadTable(Identifier.of(Array("test"), "people"))
      .asInstanceOf[SupportsIndex]
    assert(jdbcTable != null)
    assert(jdbcTable.indexExists("people_index") == false)
    val indexes1 = jdbcTable.listIndexes()
    assert(indexes1.isEmpty)

    sql(s"CREATE INDEX people_index ON TABLE h2.test.people (id)")
    checkError(
      exception = intercept[IndexAlreadyExistsException] {
        sql(s"CREATE INDEX people_index ON TABLE h2.test.people (id)")
      },
      condition = "INDEX_ALREADY_EXISTS",
      parameters = Map(
        "indexName" -> "`people_index`",
        "tableName" -> "`test`.`people`"
      )
    )
    assert(jdbcTable.indexExists("people_index"))
    val indexes2 = jdbcTable.listIndexes()
    assert(!indexes2.isEmpty)
    assert(indexes2.size == 1)
    val tableIndex = indexes2.head
    assert(tableIndex.indexName() == "people_index")

    sql(s"DROP INDEX people_index ON TABLE h2.test.people")
    checkError(
      exception = intercept[NoSuchIndexException] {
        sql(s"DROP INDEX people_index ON TABLE h2.test.people")
      },
      condition = "INDEX_NOT_FOUND",
      parameters = Map("indexName" -> "`people_index`", "tableName" -> "`test`.`people`")
    )
    assert(jdbcTable.indexExists("people_index") == false)
    val indexes3 = jdbcTable.listIndexes()
    assert(indexes3.isEmpty)
  }

  test("Explain shows executed SQL query") {
    val df = sql("SELECT max(id) FROM h2.test.people WHERE id > 1")
    val explained = getNormalizedExplain(df, FormattedMode)
    assert(explained.contains("External engine query:"))
  }

  test("Test not nullSafeEqual") {
    val df = sql("SELECT str FROM h2.test.strings_with_nulls WHERE NOT str <=> 'abc'")
    val rows = df.collect()

    assert(rows.length == 2)
    assert(rows.contains(Row(null)))
    assert(rows.contains(Row("a a a")))
  }

  test("SPARK-50792: Format binary data as a binary literal in JDBC.") {
    val hexBinary = HexFormat.of().withUpperCase().formatHex(testBytes)
    val binary = "X'" + hexBinary + "'"
    val df = sql(s"SELECT * FROM h2.test.binary_tab WHERE b = $binary")
    checkFiltersRemoved(df)
    checkPushedInfo(df, s"PushedFilters: [B IS NOT NULL, B = 0x$hexBinary]")
    checkAnswer(df,
      Row("jen", Array(99, -122, -121, -56, -51, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)))
  }

  test("SPARK-52730: Database metadata is available in JDBCRDD") {
    val df = sql("SELECT * FROM h2.test.people")
    // Force query execution as metadata is stored during execution
    df.collect()

    val jdbcRdd = df.queryExecution.executedPlan
      .collect { case r: RowDataSourceScanExec => r }
      .head.rdd.asInstanceOf[JDBCRDD]

    // This is the Metadata for the testing H2 database
    val expectedMetadata = JDBCDatabaseMetadata(
      databaseMajorVersion = Some(2),
      databaseMinorVersion = Some(3),
      databaseDriverMajorVersion = Some(2),
      databaseDriverMinorVersion = Some(3)
    )

    assertResult(expectedMetadata) { jdbcRdd.getDatabaseMetadata }
  }

  test("SPARK-60507: JDBC read opens one driver connection") {
    val driverConnections = new AtomicInteger()
    val countingDialect = new H2Dialect() {
      override def createConnectionFactory(options: JDBCOptions): Int => Connection = {
        val factory = super.createConnectionFactory(options)
        partitionId => {
          if (partitionId == -1) driverConnections.incrementAndGet()
          factory(partitionId)
        }
      }
    }
    JdbcDialects.unregisterDialect(h2Dialect)
    try {
      JdbcDialects.registerDialect(countingDialect)
      val reads = Seq[(String, () => Unit)](
        "v1" -> { () =>
          val df = spark.read.jdbc(url, "\"test\".\"people\"", new Properties())
          df.count()
          df.collect()
        },
        "v2" -> (() => sql("SELECT * FROM h2.test.people").collect()))
      // Single-pass loads the table and then falls back, opening extra connections; pin to the
      // fixed-point analyzer.
      withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
        reads.foreach { case (name, read) =>
          driverConnections.set(0)
          read()
          assert(driverConnections.get() == 1, s"$name read opened ${driverConnections.get()}")
        }
      }
    } finally {
      JdbcDialects.unregisterDialect(countingDialect)
      JdbcDialects.registerDialect(h2Dialect)
    }
  }

  test("SPARK-60507: Per-read connection override reads its own database metadata") {
    val overrideUrl = s"$url;IFEXISTS=TRUE"
    val overrideMajorVersion = Int.box(42)
    val metadataConnectionUrls = new ConcurrentLinkedQueue[String]()
    val overrideDialect = new H2Dialect() {
      private def delegatingProxy[T](
          iface: Class[T],
          target: T,
          methodName: String,
          value: AnyRef): T = {
        Proxy.newProxyInstance(iface.getClassLoader, Array[Class[_]](iface), (_, method, args) =>
          if (method.getName == methodName) {
            value
          } else {
            method.invoke(target, Option(args).getOrElse(Array.empty[AnyRef]): _*)
          }
        ).asInstanceOf[T]
      }

      override def createConnectionFactory(options: JDBCOptions): Int => Connection = {
        val factory = super.createConnectionFactory(options)
        partitionId => {
          if (partitionId == -1) metadataConnectionUrls.add(options.url)
          val conn = factory(partitionId)
          if (options.url != overrideUrl) {
            conn
          } else {
            val metadata = delegatingProxy(classOf[DatabaseMetaData], conn.getMetaData,
              "getDatabaseMajorVersion", overrideMajorVersion)
            delegatingProxy(classOf[Connection], conn, "getMetaData", metadata)
          }
        }
      }
    }
    def scanMetadata(df: DataFrame): JDBCDatabaseMetadata = {
      df.collect()
      df.queryExecution.executedPlan
        .collect { case r: RowDataSourceScanExec => r }
        .head.rdd.asInstanceOf[JDBCRDD].getDatabaseMetadata
    }
    JdbcDialects.unregisterDialect(h2Dialect)
    try {
      JdbcDialects.registerDialect(overrideDialect)
      // Single-pass loads the table and then falls back, opening extra connections; pin to the
      // fixed-point analyzer.
      withSQLConf(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
        val sameConnection = spark.read.option("fetchsize", "10").table("h2.test.people")
        assert(scanMetadata(sameConnection).databaseMajorVersion === Some(2))
        assert(metadataConnectionUrls.asScala.toSeq === Seq(url))

        metadataConnectionUrls.clear()
        val overridden = spark.read.option("url", overrideUrl).table("h2.test.people")
        assert(scanMetadata(overridden).databaseMajorVersion === Some(42))
        assert(metadataConnectionUrls.asScala.toSeq === Seq(url, overrideUrl))
      }
    } finally {
      JdbcDialects.unregisterDialect(overrideDialect)
      JdbcDialects.registerDialect(h2Dialect)
    }
  }

  test("SPARK-58782: null literal in aggregate should render as NULL not 'null'") {
    val df = sql("SELECT NULLIF(s, '') AS g, COUNT(*) FROM h2.test.null_literal GROUP BY g")

    checkAggregateRemoved(df)
    checkPushedInfo(df,
      "PushedAggregates: [COUNT(*)]",
      "PushedGroupByExpressions: [CASE WHEN S = '' THEN NULL ELSE S END]")

    // The '' row should collapse into the NULL group, not create a separate 'null' string group
    checkAnswer(df, Seq(Row("keep", 1), Row(null, 2)))
  }

}

private object ConnectionTrackingH2Dialect extends JdbcDialect {
  private val connections = new ConcurrentLinkedQueue[Connection]()

  def clearConnections(): Unit = connections.clear()

  def hasTrackedConnections: Boolean = !connections.isEmpty

  def allConnectionsClosed: Boolean = connections.asScala.forall(_.isClosed)

  override def canHandle(url: String): Boolean = H2Dialect().canHandle(url)

  override def createConnectionFactory(options: JDBCOptions): Int => Connection = {
    val connectionFactory = H2Dialect().createConnectionFactory(options)
    (partitionId: Int) => {
      val connection = connectionFactory(partitionId)
      connections.add(connection)
      connection
    }
  }
}
