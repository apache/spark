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

package org.apache.spark.sql

import java.time.Instant
import java.util
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}

import org.apache.spark.{SparkArithmeticException, SparkRuntimeException, SparkThrowable}
import org.apache.spark.sql.catalyst.{InternalRow, QueryPlanningTracker}
import org.apache.spark.sql.catalyst.analysis.TableOutputResolver
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Between, Divide, Expression, LeafExpression, Literal, NullIf, Rand, TypeOf}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan, UpdateTable, V2WriteCommand}
import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, DateTimeUtils, ResolveDefaultColumns}
import org.apache.spark.sql.connector.catalog.{BufferedRows, Column => ColumnV2, InMemoryBaseTable, InMemoryRowLevelOperationTableCatalog, InMemoryTable, InMemoryTableCatalog, TableCapability}
import org.apache.spark.sql.connector.catalog.constraints.Constraint
import org.apache.spark.sql.connector.distributions.Distribution
import org.apache.spark.sql.connector.expressions.{SortOrder, Transform}
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, LogicalWriteInfoImpl, WriteBuilder}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.SchemaAlignmentConfig
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{BooleanType, DataType, DoubleType, IntegerType, LongType, MetadataBuilder, StringType, StructField, StructType}

class ResolveDefaultColumnsSuite extends SharedSparkSession {
  test("column without default value defined (null as default)") {
    withTable("t") {
      sql("create table t(c1 timestamp, c2 timestamp) using parquet")

      // INSERT with user-defined columns
      sql("insert into t (c2) values (timestamp'2020-12-31')")
      checkAnswer(spark.table("t"),
        sql("select null, timestamp'2020-12-31'").collect().head)
      sql("truncate table t")
      sql("insert into t (c1) values (timestamp'2020-12-31')")
      checkAnswer(spark.table("t"),
        sql("select timestamp'2020-12-31', null").collect().head)

      // INSERT without user-defined columns
      sql("truncate table t")
      checkError(
        exception = intercept[AnalysisException] {
          sql("insert into t values (timestamp'2020-12-31')")
        },
        condition = "INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
        parameters = Map(
          "tableName" -> "`spark_catalog`.`default`.`t`",
          "tableColumns" -> "`c1`, `c2`",
          "dataColumns" -> "`col1`"))
    }
  }

  test("column with default value defined") {
    withTable("t") {
      sql("create table t(c1 timestamp DEFAULT timestamp'2020-01-01', " +
        "c2 timestamp DEFAULT timestamp'2020-01-01') using parquet")

      // INSERT with user-defined columns
      sql("insert into t (c1) values (timestamp'2020-12-31')")
      checkAnswer(spark.table("t"),
        sql("select timestamp'2020-12-31', timestamp'2020-01-01'").collect().head)
      sql("truncate table t")
      sql("insert into t (c2) values (timestamp'2020-12-31')")
      checkAnswer(spark.table("t"),
        sql("select timestamp'2020-01-01', timestamp'2020-12-31'").collect().head)

      // INSERT without user-defined columns
      sql("truncate table t")
      checkError(
        exception = intercept[AnalysisException] {
          sql("insert into t values (timestamp'2020-12-31')")
        },
        condition = "INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
        parameters = Map(
          "tableName" -> "`spark_catalog`.`default`.`t`",
          "tableColumns" -> "`c1`, `c2`",
          "dataColumns" -> "`col1`"))
    }
  }

  test("INSERT into partitioned tables") {
    withTable("t") {
      sql("create table t(c1 int, c2 int, c3 int, c4 int) using parquet partitioned by (c3, c4)")

      // INSERT without static partitions
      checkError(
        exception = intercept[AnalysisException] {
          sql("insert into t values (1, 2, 3)")
        },
        condition = "INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
        parameters = Map(
          "tableName" -> "`spark_catalog`.`default`.`t`",
          "tableColumns" -> "`c1`, `c2`, `c3`, `c4`",
          "dataColumns" -> "`col1`, `col2`, `col3`"))

      // INSERT without static partitions but with column list
      sql("truncate table t")
      sql("insert into t (c2, c1, c4) values (1, 2, 3)")
      checkAnswer(spark.table("t"), Row(2, 1, null, 3))

      // INSERT with static partitions
      sql("truncate table t")
      checkError(
        exception = intercept[AnalysisException] {
          sql("insert into t partition(c3=3, c4=4) values (1)")
        },
        condition = "INSERT_PARTITION_COLUMN_ARITY_MISMATCH",
        parameters = Map(
          "tableName" -> "`spark_catalog`.`default`.`t`",
          "tableColumns" -> "`c1`, `c2`, `c3`, `c4`",
          "dataColumns" -> "`col1`",
          "staticPartCols" -> "`c3`, `c4`"))

      // INSERT with static partitions and with column list
      sql("truncate table t")
      sql("insert into t partition(c3=3, c4=4) (c2) values (1)")
      checkAnswer(spark.table("t"), Row(null, 1, 3, 4))

      // INSERT with partial static partitions
      sql("truncate table t")
      checkError(
        exception = intercept[AnalysisException] {
          sql("insert into t partition(c3=3, c4) values (1, 2)")
        },
        condition = "INSERT_PARTITION_COLUMN_ARITY_MISMATCH",
        parameters = Map(
          "tableName" -> "`spark_catalog`.`default`.`t`",
          "tableColumns" -> "`c1`, `c2`, `c3`, `c4`",
          "dataColumns" -> "`col1`, `col2`",
          "staticPartCols" -> "`c3`"))

      // INSERT with partial static partitions and with column list is not allowed
      intercept[AnalysisException](sql("insert into t partition(c3=3, c4) (c1) values (1, 4)"))
    }
  }

  test("SPARK-43085: Column DEFAULT assignment for target tables with multi-part names") {
    withDatabase("demos") {
      sql("create database demos")
      withTable("demos.test_ts") {
        sql("create table demos.test_ts (id int, ts timestamp) using parquet")
        sql("insert into demos.test_ts(ts) values (timestamp'2023-01-01')")
        checkAnswer(spark.table("demos.test_ts"),
          sql("select null, timestamp'2023-01-01'"))
      }
      withTable("demos.test_ts") {
        sql("create table demos.test_ts (id int, ts timestamp) using parquet")
        sql("use database demos")
        sql("insert into test_ts(ts) values (timestamp'2023-01-01')")
        checkAnswer(spark.table("demos.test_ts"),
          sql("select null, timestamp'2023-01-01'"))
      }
    }
  }

  test("SPARK-43313: Column default values with implicit coercion from provided values") {
    withDatabase("demos") {
      sql("create database demos")
      withTable("demos.test_ts") {
        // If the provided default value is a literal of a wider type than the target column, but
        // the literal value fits within the narrower type, just coerce it for convenience.
        sql(
          """create table demos.test_ts (
            |a int default 42L,
            |b timestamp_ntz default '2022-01-02',
            |c date default '2022-01-03',
            |f float default 0D
            |) using parquet""".stripMargin)
        sql("insert into demos.test_ts(a) values (default)")
        checkAnswer(spark.table("demos.test_ts"),
          sql("select 42, timestamp_ntz'2022-01-02', date'2022-01-03', 0f"))
        // If the provided default value is a literal of a different type than the target column
        // such that no coercion is possible, throw an error.
        checkError(
          exception = intercept[AnalysisException] {
            sql("create table demos.test_ts_other (a int default 'abc') using parquet")
          },
          condition = "INVALID_DEFAULT_VALUE.DATA_TYPE",
          parameters = Map(
            "statement" -> "CREATE TABLE",
            "colName" -> "`a`",
            "expectedType" -> "\"INT\"",
            "defaultValue" -> "'abc'",
            "actualType" -> "\"STRING\""))
        checkError(
          exception = intercept[AnalysisException] {
            sql("create table demos.test_ts_other (a timestamp default 'invalid') using parquet")
          },
          condition = "INVALID_DEFAULT_VALUE.DATA_TYPE",
          parameters = Map(
            "statement" -> "CREATE TABLE",
            "colName" -> "`a`",
            "expectedType" -> "\"TIMESTAMP\"",
            "defaultValue" -> "'invalid'",
            "actualType" -> "\"STRING\""))
        checkError(
          exception = intercept[AnalysisException] {
            sql("create table demos.test_ts_other (a boolean default 'true') using parquet")
          },
          condition = "INVALID_DEFAULT_VALUE.DATA_TYPE",
          parameters = Map(
            "statement" -> "CREATE TABLE",
            "colName" -> "`a`",
            "expectedType" -> "\"BOOLEAN\"",
            "defaultValue" -> "'true'",
            "actualType" -> "\"STRING\""))
        checkError(
          exception = intercept[AnalysisException] {
            sql("create table demos.test_ts_other (a int default true) using parquet")
          },
          condition = "INVALID_DEFAULT_VALUE.DATA_TYPE",
          parameters = Map(
            "statement" -> "CREATE TABLE",
            "colName" -> "`a`",
            "expectedType" -> "\"INT\"",
            "defaultValue" -> "true",
            "actualType" -> "\"BOOLEAN\""))
      }
    }
  }

  test("SPARK-46949: DDL with valid default char/varchar values") {
    withTable("t") {
      val ddl =
        s"""
           |CREATE TABLE t(
           |  key int,
           |  v VARCHAR(6) DEFAULT 'apache',
           |  c CHAR(5) DEFAULT 'spark')
           |USING parquet""".stripMargin
      sql(ddl)
      sql("INSERT INTO t (key) VALUES(1)")
      checkAnswer(sql("select * from t"), Row(1, "apache", "spark"))
    }
  }

  test("SPARK-46949: DDL with invalid default char/varchar values") {
    Seq("CHAR", "VARCHAR").foreach { typeName =>
      checkError(
        exception = intercept[SparkRuntimeException](
          sql(s"CREATE TABLE t(c $typeName(3) DEFAULT 'spark') USING parquet")),
        condition = "EXCEED_LIMIT_LENGTH",
        parameters = Map("limit" -> "3"))
    }
  }

  test("SPARK-46949: DDL with default char/varchar values need padding") {
    withTable("t") {
      val ddl =
        s"""
           |CREATE TABLE t(
           |  key int,
           |  v VARCHAR(6) DEFAULT 'apache',
           |  c CHAR(6) DEFAULT 'spark')
           |USING parquet""".stripMargin
      sql(ddl)
      sql("INSERT INTO t (key) VALUES(1)")
      checkAnswer(sql("select * from t"), Row(1, "apache", "spark "))
    }
  }

  test("SPARK-46958: timestamp should have timezone for resolvable if default values castable") {
    val defaults = Seq("timestamp '2018-11-17'", "CAST(timestamp '2018-11-17' AS STRING)")
    defaults.foreach { default =>
      withTable("t") {
        sql(s"CREATE TABLE t(key int, c STRING DEFAULT $default) " +
          s"USING parquet")
        sql("INSERT INTO t (key) VALUES(1)")
        checkAnswer(sql("select * from t"), Row(1, "2018-11-17 00:00:00"))
      }
    }
  }

  test("SPARK-46958: timestamp should have timezone for resolvable when default values fit") {
    withTable("t") {
      // If the provided default value is a literal of a wider type than the target column, but
      // the literal value fits within the narrower type, just coerce it for convenience.
      sql(s"CREATE TABLE t(key int, c timestamp DEFAULT '2018-11-17 13:33:33') " +
        s"USING parquet")
      sql("INSERT INTO t (key) VALUES(1)")
      checkAnswer(sql("select CAST(c as STRING) from t"), Row("2018-11-17 13:33:33"))
    }
  }

  test("SPARK-48033: default columns using runtime replaceable expression works") {
    withTable("t") {
      sql("CREATE TABLE t(v VARIANT DEFAULT parse_json('1')) USING PARQUET")
      sql("INSERT INTO t VALUES(DEFAULT)")
      checkAnswer(sql("select v from t"), sql("select parse_json('1')").collect())
    }
  }

  test("SPARK-49054: Create table with current_user() default") {
    val tableName = "test_current_user"
    val user = spark.sparkContext.sparkUser
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName(i int, s string default current_user()) USING parquet")
      sql(s"INSERT INTO $tableName (i) VALUES ((0))")
      checkAnswer(sql(s"SELECT * FROM $tableName"), Seq(Row(0, user)))
    }
  }

  test("SPARK-49054: Alter table with current_user() default") {
    val tableName = "test_current_user"
    val user = spark.sparkContext.sparkUser
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName(i int, s string) USING parquet")
      sql(s"ALTER TABLE $tableName ALTER COLUMN s SET DEFAULT current_user()")
      sql(s"INSERT INTO $tableName (i) VALUES ((0))")
      checkAnswer(sql(s"SELECT * FROM $tableName"), Seq(Row(0, user)))
    }
  }

  test("SPARK-57187: current_user() as default for CHAR column should not throw INTERNAL_ERROR") {
    val tableName = "test_current_user_char"
    val user = spark.sparkContext.sparkUser
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName(i int, s CHAR(100) DEFAULT current_user()) USING parquet")
      sql(s"INSERT INTO $tableName (i) VALUES (1)")
      val result = sql(s"SELECT i, TRIM(s) FROM $tableName").collect()
      assert(result.length == 1)
      assert(result.head.getInt(0) == 1)
      assert(result.head.getString(1) == user)
    }
  }

  test("SPARK-57187: current_user() as default for VARCHAR column") {
    val tableName = "test_current_user_varchar"
    val user = spark.sparkContext.sparkUser
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName(i int, s VARCHAR(100) DEFAULT current_user()) USING parquet")
      sql(s"INSERT INTO $tableName (i) VALUES (1)")
      checkAnswer(sql(s"SELECT * FROM $tableName"), Seq(Row(1, user)))
    }
  }

  test("SPARK-57187: ALTER TABLE with current_user() default for CHAR column") {
    val tableName = "test_current_user_char_alter"
    val user = spark.sparkContext.sparkUser
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName(id INT, created_by CHAR(100)) USING parquet")
      sql(s"ALTER TABLE $tableName ALTER COLUMN created_by SET DEFAULT current_user()")
      sql(s"INSERT INTO $tableName (id) VALUES (1)")
      val result = sql(s"SELECT id, TRIM(created_by) FROM $tableName").collect()
      assert(result.length == 1)
      assert(result.head.getInt(0) == 1)
      assert(result.head.getString(1) == user)
    }
  }

  test("SPARK-57187: foldable default exceeding CHAR/VARCHAR length fails at DDL time") {
    // Foldable expressions are still validated eagerly at DDL time (existing behavior)
    Seq("CHAR", "VARCHAR").foreach { typeName =>
      checkError(
        exception = intercept[SparkRuntimeException](
          sql(s"CREATE TABLE t(c $typeName(3) DEFAULT 'toolong') USING parquet")),
        condition = "EXCEED_LIMIT_LENGTH",
        parameters = Map("limit" -> "3"))
    }
  }

  test("SPARK-57187: non-foldable default exceeding CHAR/VARCHAR length fails at INSERT time " +
      "(implicit default)") {
    // current_user() exceeds CHAR(1)/VARCHAR(1) -- DDL succeeds because the expression is
    // non-foldable, but INSERT should fail at runtime with EXCEED_LIMIT_LENGTH.
    Seq("CHAR", "VARCHAR").foreach { typeName =>
      withTable("t") {
        sql(s"CREATE TABLE t(i INT, s $typeName(1) DEFAULT current_user()) USING parquet")
        checkError(
          exception = intercept[SparkRuntimeException](
            sql("INSERT INTO t (i) VALUES (1)")),
          condition = "EXCEED_LIMIT_LENGTH",
          parameters = Map("limit" -> "1"))
      }
    }
  }

  test("SPARK-57187: non-foldable default exceeding CHAR/VARCHAR length fails at INSERT time " +
      "(explicit DEFAULT keyword)") {
    // Using the explicit DEFAULT keyword in VALUES goes through the checkField path.
    Seq("CHAR", "VARCHAR").foreach { typeName =>
      withTable("t") {
        sql(s"CREATE TABLE t(i INT, s $typeName(1) DEFAULT current_user()) USING parquet")
        checkError(
          exception = intercept[SparkRuntimeException](
            sql("INSERT INTO t VALUES (1, DEFAULT)")),
          condition = "EXCEED_LIMIT_LENGTH",
          parameters = Map("limit" -> "1"))
      }
    }
  }

  test("SPARK-57187: by-position default fill applies the CHAR/VARCHAR length check") {
    // The by-position fill path (resolveColumnsByPosition under RECURSE / V2 schema evolution)
    // shares the same applyDefaultWithLengthCheck helper as the by-name path. This drives that
    // path directly and asserts the trailing default column is wrapped with the write-side
    // length check, so an oversized non-foldable default is caught at runtime there too.
    // Expected schema: (i INT, s CHAR(100) DEFAULT current_user()). CHAR is stored as StringType
    // plus the raw-type metadata, exactly as the catalog represents it. CHAR(100) is wide enough
    // that the resolved default does not trip the eager DDL-time length check, so we observe the
    // write-side runtime check that the by-position fill path now adds.
    val charMeta = new MetadataBuilder()
      .putString(CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, "char(100)")
      .putString(ResolveDefaultColumns.CURRENT_DEFAULT_COLUMN_METADATA_KEY, "current_user()")
      .build()
    val expected = Seq(
      AttributeReference("i", IntegerType)(),
      AttributeReference("s", StringType, nullable = true, metadata = charMeta)())
    // A by-position INSERT that supplies only the leading column, omitting the trailing CHAR one.
    val query = LocalRelation(AttributeReference("i", IntegerType)())

    val resolved = TableOutputResolver.resolveOutputColumns(
      "t", expected, query, byName = false, spark.sessionState.conf,
      TableOutputResolver.DefaultValueFillMode.RECURSE)

    val hasLengthCheck = resolved.expressions.exists(_.exists {
      case s: StaticInvoke => s.functionName == "charTypeWriteSideCheck"
      case _ => false
    })
    assert(hasLengthCheck,
      "by-position default fill must apply the CHAR/VARCHAR write-side length check")
  }

  test("SPARK-60029: a default using NULLIF or BETWEEN is constant") {
    // NULLIF and BETWEEN build a `With`, which is not foldable. The conf pins that form.
    withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false",
        "spark.sql.catalog.testcat" -> classOf[InMemoryTableCatalog].getName) {
      Seq("t" -> "parquet", "testcat.ns.t" -> "foo").foreach { case (t, provider) =>
        withTable(t) {
          sql(s"CREATE TABLE $t (id INT, a INT DEFAULT nullif(1, 3), " +
            s"b BOOLEAN DEFAULT (1 + 1) BETWEEN 1 AND nullif(3, 4)) USING $provider")
          sql(s"INSERT INTO $t (id) VALUES (1)")
          sql(s"ALTER TABLE $t ADD COLUMN c INT DEFAULT nullif(nullif(abs(-2), 3), 4)")
          sql(s"ALTER TABLE $t ALTER COLUMN a SET DEFAULT nullif(2, 3)")
          sql(s"INSERT INTO $t (id) VALUES (2)")
          sql(s"INSERT INTO $t VALUES (3, DEFAULT, DEFAULT, DEFAULT)")
          checkAnswer(spark.table(t),
            Seq(Row(1, 1, true, 2), Row(2, 2, true, 2), Row(3, 2, true, 2)))
        }
      }
      // A connector may store an existence default that is not folded yet.
      val field = StructField("c", IntegerType, metadata = new MetadataBuilder()
        .putString(ResolveDefaultColumns.CURRENT_DEFAULT_COLUMN_METADATA_KEY, "nullif(1, 3)")
        .putString(ResolveDefaultColumns.EXISTS_DEFAULT_COLUMN_METADATA_KEY, "nullif(1, 3)")
        .build())
      assert(ResolveDefaultColumns.getExistenceDefaultValue(field) == 1)
    }
  }

  /** Runs `f` on the name of a new [[IdentityColumnGeneratingTable]] of `schema` and `clauses`. */
  private def withIdentityColumnTable(schema: String, clauses: String = "")(
      f: String => Unit): Unit = {
    withSQLConf("spark.sql.catalog.identitycat" ->
        classOf[IdentityColumnGeneratingTableCatalog].getName) {
      val t = "identitycat.ns.t"
      withTable(t) {
        sql(s"CREATE TABLE $t ($schema) USING foo $clauses")
        f(t)
      }
    }
  }

  /** Analyzes `statement` without running it. */
  private def analyze(statement: String): LogicalPlan = {
    val parsed = spark.sessionState.sqlParser.parsePlan(statement)
    spark.sessionState.analyzer.executeAndCheck(parsed, new QueryPlanningTracker)
  }

  /**
   * Checks that the INSERT `statement` analyzes into a write of the columns `columns`, by name if
   * `byName` is true and by position otherwise, with schema evolution if `withSchemaEvolution`.
   */
  private def checkWrite(statement: String, byName: Boolean, columns: Seq[String],
      withSchemaEvolution: Boolean = false): Unit = analyze(statement) match {
    case write: V2WriteCommand =>
      assert(write.isByName == byName, write)
      assert(write.query.output.map(_.name) == columns, write)
      assert(write.withSchemaEvolution == withSchemaEvolution, write)
    case other => fail(s"Expected a write, but got:\n$other")
  }

  /** The values that the UPDATE `statement` analyzes into. */
  private def updateValues(statement: String): Seq[Expression] = analyze(statement) match {
    case update: UpdateTable => update.assignments.map(_.value)
    case other => fail(s"Expected an UPDATE, but got:\n$other")
  }

  /**
   * Checks that the INSERT, or with `statementType` UPDATE, `statement` fails for a DEFAULT of the
   * identity column `colName`.
   */
  private def checkIdentityColumnDefaultError(
      statement: String, colName: String = "`id`", statementType: String = "INSERT"): Unit = {
    checkError(
      exception = intercept[AnalysisException](sql(statement)),
      condition = s"IDENTITY_COLUMNS_DEFAULT_PLACEMENT_INVALID.$statementType",
      sqlState = Some("42608"),
      parameters = Map("colName" -> colName))
  }

  /** Checks that `statement` fails with `condition`, `parameters` and the context `fragment`. */
  private def checkStatementError(
      statement: String, condition: String, parameters: Map[String, String],
      fragment: String = ""): Unit = {
    checkError(
      exception = intercept[AnalysisException](sql(statement)),
      condition = condition,
      parameters = parameters,
      queryContext = Array(ExpectedContext(fragment)).filter(_.fragment.nonEmpty))
  }

  // The key of SQLConf.LEGACY_RESOLVE_IDENTITY_COLUMN_DEFAULT_TO_NULL, as users set it.
  private val legacyDefaultToNullKey = "spark.sql.legacy.resolveIdentityColumnDefaultToNull"

  // FROM clauses that take one and two more passes of the analyzer to resolve, so that the
  // function calls of the SELECT list are already resolved when the rule first sees the list.
  private val laterFromClauses = Seq("FROM (SELECT upper('a') AS u)",
    "FROM (SELECT upper(x) AS u FROM (SELECT upper('a') AS x))")

  /** Inserts the names `a` to `f` into `t`: `a` without `id`, the others with `id` as DEFAULT. */
  private def insertIdentityColumnDefaults(t: String): Unit = {
    // The table generates the value of an identity column that an INSERT omits.
    sql(s"INSERT INTO $t (name) VALUES ('a')")
    // A DEFAULT for the identity column means the same, in each form of INSERT.
    sql(s"INSERT INTO $t VALUES (DEFAULT, 'b')")
    sql(s"INSERT INTO $t (name, id) VALUES ('c', DEFAULT)")
    sql(s"INSERT INTO $t VALUES (DEFAULT, 'd'), (DEFAULT, 'e')")
    sql(s"INSERT INTO $t SELECT DEFAULT, 'f'")
  }

  test("DEFAULT for a GENERATED BY DEFAULT identity column, nullable or not, generates the next " +
      "value") {
    Seq("", "NOT NULL").foreach { notNull =>
      val schema = s"id BIGINT $notNull GENERATED BY DEFAULT AS IDENTITY, name STRING"
      withIdentityColumnTable(schema) { t =>
        // The INSERT writes the other columns by name, and with a value for `id` all by position.
        checkWrite(s"INSERT INTO $t VALUES (DEFAULT, 'a')", byName = true, Seq("name"))
        checkWrite(s"INSERT INTO $t (name, id) VALUES ('a', DEFAULT)", byName = true, Seq("name"))
        checkWrite(s"INSERT INTO $t SELECT DEFAULT, 'a'", byName = true, Seq("name"))
        checkWrite(s"INSERT INTO $t VALUES (5L, 'a')", byName = false, Seq("col1", "col2"))
        insertIdentityColumnDefaults(t)
        // An explicit value is written as it is.
        sql(s"INSERT INTO $t VALUES (100L, 'g')")
        checkAnswer(spark.table(t),
          "abcdef".zipWithIndex.map { case (name, i) => Row(i + 1L, name.toString) } :+
            Row(100L, "g"))
      }
    }
  }

  test("DEFAULT for a GENERATED ALWAYS identity column generates the next value") {
    withIdentityColumnTable("id BIGINT GENERATED ALWAYS AS IDENTITY, name STRING") { t =>
      insertIdentityColumnDefaults(t)
      // An explicit value is rejected.
      val e = intercept[IllegalArgumentException](sql(s"INSERT INTO $t VALUES (100L, 'g')"))
      assert(e.getMessage.contains("GENERATED ALWAYS AS IDENTITY column id"))
      checkAnswer(spark.table(t),
        "abcdef".zipWithIndex.map { case (name, i) => Row(i + 1L, name.toString) })
    }
  }

  test("DEFAULT for a generated identity column fails where the INSERT cannot omit the column") {
    Seq("BY DEFAULT", "ALWAYS").foreach { generated =>
      withIdentityColumnTable(s"id BIGINT GENERATED $generated AS IDENTITY, name STRING") { t =>
        Seq(
          // Rows that give the identity column both as DEFAULT and as a value.
          s"INSERT INTO $t VALUES (DEFAULT, 'a'), (5L, 'b')",
          s"INSERT INTO $t (name, id) VALUES ('a', DEFAULT), ('b', 5L)",
          // Lists that are not directly under the INSERT.
          s"INSERT INTO $t SELECT DEFAULT, 'a' LIMIT 1",
          s"INSERT INTO $t SELECT DEFAULT, 'a' ORDER BY 2",
          s"INSERT INTO $t SELECT DEFAULT, 'a' SORT BY 2",
          s"INSERT INTO $t SELECT DEFAULT, 'a' OFFSET 0",
          s"INSERT INTO $t SELECT * FROM VALUES (DEFAULT, 'a')",
          s"INSERT INTO $t VALUES (DEFAULT, 'a') AS v(x, y)",
          // A VALUES list under a SELECT list that decides which column each value gives, where
          // every DEFAULT fails, also one at the position of `name` in the VALUES list.
          s"INSERT INTO $t SELECT col2, col1 FROM VALUES ('a', DEFAULT)",
          s"INSERT INTO $t (id, name) SELECT col2, col1 FROM VALUES ('a', DEFAULT)",
          s"INSERT INTO $t SELECT col1, col2 FROM VALUES (5L, DEFAULT)",
          s"INSERT INTO $t SELECT v.* FROM VALUES (5L, DEFAULT) AS v(a, b)",
          s"INSERT INTO $t SELECT col1, max(col2) FROM VALUES (5L, DEFAULT) GROUP BY col1",
          // An INSERT with BY NAME, which cannot have a column list.
          s"INSERT INTO $t BY NAME SELECT DEFAULT, 'a' AS name",
          // No other column to write.
          s"INSERT INTO $t (id) VALUES (DEFAULT)").foreach(checkIdentityColumnDefaultError(_))
        checkAnswer(spark.table(t), Nil)
      }
    }
  }

  test("The error for a DEFAULT of a generated identity column says that a static partition " +
      "value is not another column") {
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, p STRING",
        "PARTITIONED BY (p)") { t =>
      val message = intercept[AnalysisException](
        sql(s"INSERT INTO $t PARTITION (p = 'x') VALUES (DEFAULT)")).getMessage
      Seq("The DEFAULT keyword cannot give a value for the identity column `id`",
        "A static PARTITION value does not count as another column.",
        "list the partition column in the column list and give its value in the rows instead."
      ).foreach(text => assert(message.contains(text), message))
      // The INSERT that the message suggests omits the identity column.
      sql(s"INSERT INTO $t (p) VALUES ('x')")
      checkAnswer(spark.table(t), Row(1L, "x"))
    }
  }

  test("The error for a DEFAULT of a generated identity column says how to leave the column " +
      "out, also with BY NAME") {
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING") { t =>
      val message = intercept[AnalysisException](
        sql(s"INSERT INTO $t BY NAME SELECT DEFAULT, 'a' AS name")).getMessage
      Seq("the INSERT can have a column list, which, for example, one with BY NAME, REPLACE ON " +
          "or REPLACE USING cannot;",
        "under a SELECT list other than a single unqualified *, every DEFAULT counts as one for " +
          "`id`",
        "not a VALUES list under a SELECT, and not a list with an alias, such as a pipe query " +
          "that ends in |> AS, or under ORDER BY, SORT BY, LIMIT or OFFSET;",
        "when that list writes `id`, or may write it because one of its items, such as a star, a " +
          "multi-alias or a function call without an alias, can give several columns",
        "for example by listing only the other columns in its column list, or, with BY NAME, by " +
          "leaving `id` out of its SELECT list, and the data source generates its values."
      ).foreach(text => assert(message.contains(text), message))
      // The INSERT with BY NAME that the message suggests omits the identity column.
      sql(s"INSERT INTO $t BY NAME SELECT 'a' AS name")
      checkAnswer(spark.table(t), Row(1L, "a"))
    }
  }

  test("DEFAULT for a generated identity column fails in a SELECT list under an alias, such as a " +
      "pipe query that ends in |> AS") {
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING") { t =>
      checkIdentityColumnDefaultError(
        s"INSERT INTO $t SELECT 1 AS one |> SELECT DEFAULT, 'a' |> AS s")
      // Without the alias, the list is under the INSERT, which omits the identity column.
      sql(s"INSERT INTO $t SELECT 1 AS one |> SELECT DEFAULT, 'a'")
      checkAnswer(spark.table(t), Row(1L, "a"))
    }
  }

  test("DEFAULT for a generated identity column in rows narrower than the table omits the column " +
      "from the columns that the rows give") {
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING, " +
        "note STRING") { t =>
      // The rows give the first columns, so the INSERT lists the other ones among them.
      checkWrite(s"INSERT INTO $t VALUES (DEFAULT, 'a')", byName = true, Seq("name"))
      sql(s"INSERT INTO $t VALUES (DEFAULT, 'a')")
      sql(s"INSERT INTO $t SELECT DEFAULT, 'b'")
      // No other column, a value for the column in another row, or a VALUES list under a SELECT
      // list that writes the column.
      Seq(s"INSERT INTO $t VALUES (DEFAULT)", s"INSERT INTO $t VALUES (DEFAULT, 'c'), (5L, 'd')",
        s"INSERT INTO $t (id, name, note) SELECT col2, col1, 'x' FROM VALUES ('e', DEFAULT)"
      ).foreach(checkIdentityColumnDefaultError(_))
      checkAnswer(spark.table(t), Seq(Row(1L, "a", null), Row(2L, "b", null)))
    }
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING, " +
        "note STRING, p STRING", "PARTITIONED BY (p)") { t =>
      sql(s"INSERT INTO $t PARTITION (p = 'x') VALUES (DEFAULT, 'a')")
      checkIdentityColumnDefaultError(s"INSERT INTO $t PARTITION (p = 'x') VALUES (DEFAULT)")
      checkAnswer(spark.table(t), Row(1L, "a", null, "x"))
    }
  }

  test("DEFAULT for a generated identity column next to a generator is for the column that it " +
      "writes once the generator is expanded") {
    // Without a FROM clause, the rule waits for ResolveFunctions to resolve the generator.
    val fromClauses = "" +: laterFromClauses
    withIdentityColumnTable("pos INT, col INT, id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
      // A bare generator, one with an alias of several names and a column list, an outer one, and
      // one of a scalar subquery, which resolves a pass later.
      val statements = fromClauses.flatMap { from => Seq(
        s"INSERT INTO $t SELECT posexplode(array(10, 20)), DEFAULT $from",
        s"INSERT INTO $t (pos, col, id) SELECT posexplode(array(10, 20)) AS (p, c), DEFAULT $from",
        s"INSERT INTO $t SELECT posexplode_outer(array(10, 20)), DEFAULT $from")
      } :+ s"INSERT INTO $t SELECT posexplode((SELECT array(10, 20))), DEFAULT"
      statements.foreach { statement =>
        checkWrite(statement, byName = true, Seq("pos", "col"))
        sql(statement)
      }
      checkAnswer(spark.table(t), (0L until 2L * statements.length).map { n =>
        Row((n % 2).toInt, (10 * (n % 2 + 1)).toInt, n + 1)
      })
      // Under ORDER BY, the INSERT cannot omit the column of the DEFAULT.
      checkIdentityColumnDefaultError(
        s"INSERT INTO $t SELECT posexplode(array(10, 20)), DEFAULT ORDER BY 1")
    }
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, pos INT, col INT") { t =>
      fromClauses.foreach { from =>
        sql(s"INSERT INTO $t SELECT DEFAULT, posexplode(array(10, 20)) $from")
        sql(s"INSERT INTO $t (id, pos, col) SELECT DEFAULT, posexplode(array(10, 20)) AS (pos, " +
          s"col) $from")
      }
      checkAnswer(spark.table(t), (0L until 12L).map { n =>
        Row(n + 1, (n % 2).toInt, (10 * (n % 2 + 1)).toInt)
      })
      // A function that gives one column leaves the list narrower than the column list.
      fromClauses.foreach { from =>
        checkStatementError(s"INSERT INTO $t (id, pos, col) SELECT DEFAULT, abs(1) $from",
          "INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
          Map("tableName" -> "`identitycat`.`ns`.`t`", "tableColumns" -> "`id`, `pos`, `col`",
            "dataColumns" -> "`DEFAULT`, `abs(1)`"))
      }
    }
    // A map, a generator of the output of an earlier one, whose arguments refer to a column that
    // resolves only once ExtractGenerator pulls the earlier one out of the list, and a DEFAULT for
    // a column with a default value.
    Seq(
      ("k STRING, v STRING", "explode(map('a', 'b')) AS (k, v)", Row("a", "b", 1L)),
      ("e ARRAY<INT>, pos INT, col INT", "explode(array(array(10))) AS e, posexplode(e)",
        Row(Seq(10), 0, 10, 1L)),
      ("pos INT, col INT, x INT DEFAULT 7", "posexplode(array(10)), DEFAULT", Row(0, 10, 7, 1L))
    ).foreach { case (columns, items, row) =>
      withIdentityColumnTable(s"$columns, id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
        sql(s"INSERT INTO $t SELECT $items, DEFAULT")
        checkAnswer(spark.table(t), row)
      }
    }
  }

  /** The rows that `count` INSERTs of `posexplode(array(10, 20))` write, with generated ids. */
  private def posexplodeRows(count: Int, idFirst: Boolean): Seq[Row] =
    (0L until 2L * count).map { n =>
      val (pos, col) = ((n % 2).toInt, (10 * (n % 2 + 1)).toInt)
      if (idFirst) Row(n + 1, pos, col) else Row(pos, col, n + 1)
    }

  test("DEFAULT for a generated identity column next to a generator called through the " +
      "IDENTIFIER clause is for the column that it writes once the generator is expanded") {
    withIdentityColumnTable("pos INT, col INT, id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
      sql("DECLARE VARIABLE generatorName STRING DEFAULT 'posexplode'")
      try {
        // A literal, an expression and a session variable as the identifier, a column list, and
        // an alias of several names.
        val statements = Seq(
          s"INSERT INTO $t SELECT IDENTIFIER('posexplode')(array(10, 20)), DEFAULT",
          s"INSERT INTO $t (pos, col, id) SELECT IDENTIFIER('posexplode')(array(10, 20)), " +
            "DEFAULT",
          s"INSERT INTO $t SELECT IDENTIFIER('pos' || 'explode')(array(10, 20)), DEFAULT",
          s"INSERT INTO $t SELECT IDENTIFIER(generatorName)(array(10, 20)), DEFAULT",
          s"INSERT INTO $t (pos, col, id) SELECT IDENTIFIER('posexplode')(array(10, 20)) " +
            "AS (p, c), DEFAULT")
        statements.foreach { statement =>
          checkWrite(statement, byName = true, Seq("pos", "col"))
          sql(statement)
        }
        // A parameter marker as the identifier.
        spark.sql(s"INSERT INTO $t SELECT IDENTIFIER(:name)(array(10, 20)), DEFAULT",
          Map("name" -> "posexplode"))
        checkAnswer(spark.table(t), posexplodeRows(statements.length + 1, idFirst = false))
        // An identifier that refers to a missing column, and a table function, fail as for any
        // other table.
        checkStatementError(s"INSERT INTO $t SELECT IDENTIFIER(missing)(array(10, 20)), DEFAULT",
          "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION", Map("objectName" -> "`missing`"), "missing")
        checkStatementError(s"INSERT INTO $t SELECT IDENTIFIER('range')(1, 3), DEFAULT",
          "NOT_A_SCALAR_FUNCTION", Map("functionName" -> "`range`"), "IDENTIFIER('range')(1, 3)")
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS generatorName")
      }
    }
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, pos INT, col INT") { t =>
      // A DEFAULT before the generator.
      Seq(s"INSERT INTO $t SELECT DEFAULT, IDENTIFIER('posexplode')(array(10, 20))",
        s"INSERT INTO $t (id, pos, col) SELECT DEFAULT, IDENTIFIER('posexplode')(array(10, 20))"
      ).foreach { statement =>
        checkWrite(statement, byName = true, Seq("pos", "col"))
        sql(statement)
      }
      checkAnswer(spark.table(t), posexplodeRows(2, idFirst = true))
    }
  }

  test("DEFAULT for a generated identity column next to a generator over an optional reference " +
      "that resolves to NULL is for the column that it writes once the generator is expanded") {
    withSQLConf(SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
      withTempView("src") {
        sql("CREATE TEMPORARY VIEW src AS SELECT 1 AS c")
        withIdentityColumnTable("pos INT, col INT, " +
            "id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
          // ResolveOptionalReferences replaces `missing?` with NULL after the Resolution batch,
          // and the generator is resolved only then.
          val items = "posexplode(coalesce(missing?, array(10, 20))), DEFAULT FROM src"
          Seq(s"INSERT INTO $t SELECT $items", s"INSERT INTO $t (pos, col, id) SELECT $items")
            .foreach { statement =>
              checkWrite(statement, byName = true, Seq("pos", "col"))
              sql(statement)
            }
          checkAnswer(spark.table(t), posexplodeRows(2, idFirst = false))
          // An optional reference whose qualifier matches nothing fails as for any other table.
          val qualified = s"INSERT INTO $t SELECT " +
            "posexplode(coalesce(s.missing?, array(10, 20))), DEFAULT FROM src"
          Seq("false", "true").foreach { legacy =>
            withSQLConf(legacyDefaultToNullKey -> legacy) {
              checkStatementError(qualified, "UNRESOLVED_COLUMN.WITH_SUGGESTION",
                Map("objectName" -> "`s`.`missing`", "proposal" -> "`src`.`c`"), "s.missing?")
            }
          }
          checkAnswer(spark.table(t), posexplodeRows(2, idFirst = false))
        }
      }
    }
  }

  test("DEFAULT for a generated identity column next to a call over a parameter marker waits for " +
      "the call only while a parameterized query can bind the marker") {
    val posColId = "pos INT, col INT, id BIGINT GENERATED BY DEFAULT AS IDENTITY"
    withSQLConf(SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> "true") {
      withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING") { t =>
        // Without arguments, the parser keeps the marker, which no parameterized query binds, so
        // the INSERT fails as for any other table.
        checkError(
          exception = intercept[AnalysisException] {
            spark.sql(s"INSERT INTO $t SELECT DEFAULT, upper(:p)")
          },
          condition = "UNBOUND_SQL_PARAMETER",
          parameters = Map("name" -> "p"),
          context = ExpectedContext(":p"))
        checkAnswer(spark.table(t), Nil)
      }
      // With arguments, BindParameters binds the markers on the first pass, and the rule waits for
      // the generator.
      withIdentityColumnTable(posColId) { t =>
        spark.sql(s"INSERT INTO $t SELECT posexplode(array(:a, :b)), DEFAULT",
          Map("a" -> 10, "b" -> 20))
        checkAnswer(spark.table(t), posexplodeRows(1, idFirst = false))
      }
    }
    // An optional named marker without a value is NULL, in both parameter modes.
    Seq("true", "false").foreach { constantsOnly =>
      withSQLConf(SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> constantsOnly,
          SQLConf.OPTIONAL_REFERENCES_ENABLED.key -> "true") {
        withIdentityColumnTable(posColId) { t =>
          spark.sql(s"INSERT INTO $t SELECT posexplode(coalesce(:p?, array(10, 20))), DEFAULT")
          checkAnswer(spark.table(t), posexplodeRows(1, idFirst = false))
        }
      }
    }
  }

  test("DEFAULT for a generated identity column next to a generator in a pipe SELECT is for " +
      "the column that it writes once the generator is expanded") {
    withIdentityColumnTable("pos INT, col INT, id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
      // Over a query and over a VALUES list, with a column list, an outer generator, a generator
      // called through the IDENTIFIER clause, and an alias of several names.
      val statements = Seq(
        s"INSERT INTO $t SELECT 1 AS one |> SELECT posexplode(array(10, 20)), DEFAULT",
        s"INSERT INTO $t (pos, col, id) SELECT 1 AS one |> " +
          "SELECT posexplode(array(10, 20)), DEFAULT",
        s"INSERT INTO $t VALUES (1) AS v(one) |> SELECT posexplode(array(10, 20)), DEFAULT",
        s"INSERT INTO $t SELECT 1 AS one |> SELECT posexplode_outer(array(10, 20)), DEFAULT",
        s"INSERT INTO $t SELECT 1 AS one |> " +
          "SELECT IDENTIFIER('posexplode')(array(10, 20)), DEFAULT",
        s"INSERT INTO $t SELECT 1 AS one |> SELECT posexplode(array(10, 20)) AS (p, c), DEFAULT")
      statements.foreach { statement =>
        checkWrite(statement, byName = true, Seq("pos", "col"))
        sql(statement)
      }
      checkAnswer(spark.table(t), posexplodeRows(statements.length, idFirst = false))
    }
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, pos INT, col INT") { t =>
      // A DEFAULT before the generator.
      Seq(s"INSERT INTO $t SELECT 1 AS one |> SELECT DEFAULT, posexplode(array(10, 20))",
        s"INSERT INTO $t (id, pos, col) SELECT 1 AS one |> " +
          "SELECT DEFAULT, posexplode(array(10, 20))").foreach { statement =>
        checkWrite(statement, byName = true, Seq("pos", "col"))
        sql(statement)
      }
      checkAnswer(spark.table(t), posexplodeRows(2, idFirst = true))
    }
    withIdentityColumnTable("a INT, b INT, id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
      // A generator that type coercion resolves.
      sql(s"INSERT INTO $t SELECT 1 AS one |> SELECT stack(2, 1, null, 2, 3), DEFAULT")
      checkAnswer(spark.table(t), Seq(Row(1, null, 1L), Row(2, 3, 2L)))
    }
  }

  test("DEFAULT for a generated identity column after a call to the output of a later " +
      "generator is for the column that it writes once the generators are expanded") {
    withIdentityColumnTable("pos INT, col INT, e ARRAY<INT>, " +
        "id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
      val items = "posexplode(e), explode(array(array(10, 20))) AS e, DEFAULT"
      Seq(s"INSERT INTO $t SELECT $items", s"INSERT INTO $t (pos, col, e, id) SELECT $items")
        .foreach { statement =>
          checkWrite(statement, byName = true, Seq("pos", "col", "e"))
          sql(statement)
        }
      checkAnswer(spark.table(t), (0L until 4L).map { n =>
        Row((n % 2).toInt, (10 * (n % 2 + 1)).toInt, Seq(10, 20), n + 1)
      })
    }
    // A call that never resolves, before or after a generator, also one of an aggregate function,
    // fails as for any other table: the wait for the call ends once ExtractGenerator pulls the
    // generator out of the list, or GlobalAggregates makes an aggregation of the list.
    withTable("src") {
      sql("CREATE TABLE src (c STRING) USING parquet")
      sql("INSERT INTO src VALUES ('p'), ('q')")
      Seq(
        ("pos INT, col INT, u STRING", "posexplode(array(1, 2)), upper(missing), DEFAULT",
          "`pos`, `col`"),
        ("u STRING, pos INT, col INT", "upper(missing), posexplode(array(1, 2)), DEFAULT",
          "`pos`, `col`"),
        ("col STRING, u STRING", "explode(collect_list(c)), upper(missing), DEFAULT FROM src",
          "`c`"),
        ("u STRING, col STRING", "upper(missing), explode(collect_list(c)), DEFAULT FROM src",
          "`c`")
      ).foreach { case (columns, items, proposal) =>
        withIdentityColumnTable(s"$columns, id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
          checkStatementError(s"INSERT INTO $t SELECT $items", "UNRESOLVED_COLUMN.WITH_SUGGESTION",
            Map("objectName" -> "`missing`", "proposal" -> proposal), "missing")
          checkAnswer(spark.table(t), Nil)
        }
      }
    }
  }

  test("DEFAULT for a generated identity column next to a generator and lateral column aliases " +
      "is for the column that it writes, where the SELECT list works without the INSERT") {
    // Lateral column aliases before and after the generator.
    Seq(
      ("n INT, m INT, pos INT, col INT", "10 AS n, n + 1 AS m, posexplode(array(1, 2))",
        Seq(Row(10, 11, 0, 1, 1L), Row(10, 11, 1, 2, 2L))),
      ("pos INT, col INT, n INT, m INT", "posexplode(array(1, 2)), 10 AS n, n + 1 AS m",
        Seq(Row(0, 1, 10, 11, 1L), Row(1, 2, 10, 11, 2L)))
    ).foreach { case (columns, items, rows) =>
      withIdentityColumnTable(s"$columns, id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
        sql(s"INSERT INTO $t SELECT $items, DEFAULT")
        checkAnswer(spark.table(t), rows)
      }
    }
    // A lateral column alias in a generator of two columns. Spark fails such a SELECT list
    // without the INSERT. This guards that the INSERT fails the same way while Spark does, and
    // that it writes generated values for the identity column once Spark does not.
    withIdentityColumnTable("n INT, pos INT, col INT, " +
        "id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
      val items = "10 AS n, posexplode(array(n))"
      Try(sql(s"SELECT $items").collect()) match {
        case Failure(selectError: SparkThrowable) =>
          intercept[Exception](sql(s"INSERT INTO $t SELECT $items, DEFAULT")) match {
            case insertError: SparkThrowable =>
              assert(insertError.getCondition == selectError.getCondition, insertError)
            case other => fail(s"Expected ${selectError.getCondition}", other)
          }
          checkAnswer(spark.table(t), Nil)
        case Failure(other) => throw other
        case Success(_) =>
          sql(s"INSERT INTO $t SELECT $items, DEFAULT")
          checkAnswer(spark.table(t), Row(10, 0, 10, 1L))
      }
    }
  }

  test("A DEFAULT that waits for a call that may be a generator gives the default of its column, " +
      "not a lateral column alias named default") {
    // While the rule waits for upper(...), ResolveAliases names the earlier literal `default`.
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, a STRING, b STRING, " +
        "c STRING DEFAULT 'z'") { t =>
      Seq(
        s"INSERT INTO $t SELECT DEFAULT, 'default', upper('x'), DEFAULT",
        s"INSERT INTO $t SELECT DEFAULT, 'DEFAULT', upper('x'), DEFAULT",
        // Lists under LIMIT and ORDER BY, which give no DEFAULT for the identity column.
        s"INSERT INTO $t (a, b, c) SELECT 'default', upper('y'), DEFAULT LIMIT 1",
        s"INSERT INTO $t (a, b, c) SELECT 'default', upper('w'), DEFAULT ORDER BY 1"
      ).foreach(sql)
      checkAnswer(spark.table(t), Seq(Row(1L, "default", "X", "z"), Row(2L, "DEFAULT", "X", "z"),
        Row(3L, "default", "Y", "z"), Row(4L, "default", "W", "z")))
    }
    // A DEFAULT nested in an expression fails, as for any other table, and does not keep the
    // INSERT waiting.
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, a STRING, b STRING, " +
        "c STRING") { t =>
      checkStatementError(
        s"INSERT INTO $t SELECT DEFAULT, 'default', concat(DEFAULT, 'x'), upper('y')",
        "DEFAULT_PLACEMENT_INVALID", Map.empty)
      checkAnswer(spark.table(t), Nil)
    }
  }

  test("A DEFAULT that waits for a generator gives the default of its column, not a generator " +
      "column named default") {
    // A struct field named `default` names a column of an unaliased generator, and the call to the
    // output of the generator waits until ExtractGenerator pulls the generator out of the list.
    withIdentityColumnTable("n INT DEFAULT 7, d INT, b STRING, u STRING, " +
        "id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
      sql(s"INSERT INTO $t SELECT DEFAULT, " +
        "inline(array(named_struct('default', 1, 'b', 'x'))), upper(b)")
      checkAnswer(spark.table(t), Row(7, 1, "x", "X", 1L))
    }
    // The same DEFAULT for the identity column, whose values the data source then generates.
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, d BIGINT, b STRING, " +
        "u STRING") { t =>
      val statement = s"INSERT INTO $t SELECT DEFAULT, " +
        "inline(array(named_struct('default', 7L, 'b', 'x'))), upper(b)"
      checkWrite(statement, byName = true, Seq("d", "b", "u"))
      sql(statement)
      checkAnswer(spark.table(t), Row(1L, 7L, "x", "X"))
    }
    // A generator with an alias of several names, one of them `default`.
    withIdentityColumnTable("n INT DEFAULT 7, p INT, v INT, u STRING, " +
        "id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
      sql(s"INSERT INTO $t SELECT DEFAULT, posexplode(array(10, 20)) AS (`default`, v), upper(v)")
      checkAnswer(spark.table(t), Seq(Row(7, 0, 10, "10", 1L), Row(7, 1, 20, "20", 2L)))
    }
  }

  test("DEFAULT for a generated identity column next to an aggregate, window or scalar " +
      "function generates the next value") {
    withTable("src") {
      sql("CREATE TABLE src (name STRING) USING parquet")
      sql("INSERT INTO src VALUES ('a'), ('b')")
      withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, n BIGINT") { t =>
        // GlobalAggregates makes an aggregation of a SELECT list with aggregate functions.
        Seq(
          s"INSERT INTO $t SELECT DEFAULT, count(1) FROM src",
          s"INSERT INTO $t (n, id) SELECT count(1), DEFAULT FROM src",
          s"INSERT INTO $t SELECT DEFAULT, count(1) ${laterFromClauses.head}",
          s"INSERT INTO $t SELECT DEFAULT, count(1)",
          s"INSERT INTO $t SELECT DEFAULT, count(1) OVER () FROM src"
        ).foreach { statement =>
          checkWrite(statement, byName = true, Seq("n"))
          sql(statement)
        }
        checkAnswer(spark.table(t),
          Seq(2L, 2L, 1L, 1L, 2L, 2L).zipWithIndex.map { case (n, i) => Row(i + 1L, n) })
      }
      // A generator in a list with an aggregate function.
      withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, x INT, n BIGINT") { t =>
        sql(s"INSERT INTO $t SELECT DEFAULT, explode(array(1, 2)), count(1) FROM src")
        checkAnswer(spark.table(t), Seq(Row(1L, 1, 2L), Row(2L, 2, 2L)))
      }
      // A lateral column alias in a function call.
      withIdentityColumnTable("m BIGINT, n BIGINT, " +
          "id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
        sql(s"INSERT INTO $t SELECT 10L AS m, abs(m), DEFAULT")
        checkAnswer(spark.table(t), Row(10L, 10L, 1L))
      }
      // A DEFAULT for another column next to an aggregate function, over a FROM clause that
      // resolves a pass later. The rule resolves the DEFAULTs of an aggregation without grouping
      // only for a table with generated identity columns: for any other table, this INSERT fails
      // with UNRESOLVED_COLUMN for the DEFAULT.
      withIdentityColumnTable("n BIGINT, name STRING DEFAULT 'z', " +
          "id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
        sql(s"INSERT INTO $t SELECT count(1), DEFAULT ${laterFromClauses.head}")
        checkAnswer(spark.table(t), Row(1L, "z", 1L))
      }
    }
  }

  test("A bare DEFAULT of a pipe AGGREGATE fails with UNRESOLVED_COLUMN for a table with " +
      "generated identity columns, as for any other table") {
    withSQLConf(SQLConf.OPERATOR_PIPE_SYNTAX_ENABLED.key -> "true") {
      withTable("src") {
        sql("CREATE TABLE src (name STRING) USING parquet")
        sql("INSERT INTO src VALUES ('a')")
        // The parser wraps each item of |> AGGREGATE, a bare DEFAULT too, in a PipeExpression, so
        // that no rule resolves the DEFAULT: at the position of `name` and at the position of
        // `id`, on tables with and without identity columns, and with the legacy configuration.
        val withIdentity = "n BIGINT, name STRING DEFAULT 'z', " +
          "id BIGINT GENERATED BY DEFAULT AS IDENTITY"
        val withoutIdentity = "n BIGINT, name STRING DEFAULT 'z', id BIGINT"
        Seq((withIdentity, "false"), (withoutIdentity, "false"), (withIdentity, "true")).foreach {
          case (schema, legacy) =>
            withSQLConf(legacyDefaultToNullKey -> legacy) {
              withIdentityColumnTable(schema) { t =>
                Seq(
                  s"INSERT INTO $t SELECT name FROM src |> AGGREGATE count(1) AS n, DEFAULT",
                  s"INSERT INTO $t SELECT name FROM src |> AGGREGATE count(1) AS n, " +
                    "max(name) AS m, DEFAULT"
                ).foreach(checkStatementError(_, "UNRESOLVED_COLUMN.WITH_SUGGESTION",
                  Map("objectName" -> "`DEFAULT`", "proposal" -> "`name`"), "DEFAULT"))
                checkAnswer(spark.table(t), Nil)
              }
            }
        }
        // The same aggregation without the pipe operator resolves its DEFAULT.
        withIdentityColumnTable("n BIGINT, name STRING DEFAULT 'z', " +
            "id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
          sql(s"INSERT INTO $t SELECT count(1) AS n, DEFAULT FROM src")
          checkAnswer(spark.table(t), Row(1L, "z", 1L))
        }
      }
      // A DEFAULT in a VALUES list under a pipe AGGREGATE fails for `id` where the aggregation
      // writes `id`, or may write it, as one of its items may give several columns.
      withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING") { t =>
        Seq(s"INSERT INTO $t VALUES (DEFAULT, 'a') |> AGGREGATE max(col1) AS m, max(col2) AS n",
          s"INSERT INTO $t VALUES (DEFAULT, 'a') |> AGGREGATE max(col1), max(col2)")
          .foreach(checkIdentityColumnDefaultError(_))
        checkAnswer(spark.table(t), Nil)
      }
      // An aggregation that writes no identity column resolves its VALUES list as for any other
      // table, and the data source generates `id`.
      withIdentityColumnTable("name STRING DEFAULT 'n', note STRING, " +
          "id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
        sql(s"INSERT INTO $t VALUES (DEFAULT, 'a') |> AGGREGATE max(col1) AS m, max(col2) AS n")
        checkAnswer(spark.table(t), Row("n", "a", 1L))
      }
    }
  }

  test("DEFAULT for a generated identity column keeps the error of a column list that names a " +
      "column twice") {
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING") { t =>
      def checkColumnAlreadyExists(statement: String): Unit = checkError(
        exception = intercept[AnalysisException](sql(statement)),
        condition = "COLUMN_ALREADY_EXISTS",
        parameters = Map("columnName" -> "`id`"))
      checkColumnAlreadyExists(s"INSERT INTO $t (id, name, id) VALUES (DEFAULT, 'a', 5L)")
      checkColumnAlreadyExists(s"INSERT INTO $t (id, id, name) VALUES (DEFAULT, 5L, 'a')")
      // A column list that names `id` in another case names it twice without case sensitivity.
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        checkColumnAlreadyExists(s"INSERT INTO $t (id, name, ID) VALUES (DEFAULT, 'a', DEFAULT)")
      }
      checkAnswer(spark.table(t), Nil)
    }
  }

  test("DEFAULT for a generated identity column keeps the error of an INSERT that fails for " +
      "another reason") {
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING, " +
        "note STRING") { t =>
      val tableName = Map("tableName" -> "`identitycat`.`ns`.`t`")
      def notEnough(dataColumns: String): (String, Map[String, String]) =
        ("INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS", tableName ++
          Map("tableColumns" -> "`id`, `name`, `note`", "dataColumns" -> dataColumns))
      val unresolved = ("UNRESOLVED_COLUMN.WITHOUT_SUGGESTION", Map("objectName" -> "`DEFAULT`"))
      def numColumns(expected: String, actual: String): (String, Map[String, String]) =
        ("INVALID_INLINE_TABLE.NUM_COLUMNS_MISMATCH",
          Map("expectedNumCols" -> expected, "actualNumCols" -> actual, "rowIndex" -> "1"))
      val nested = ("DEFAULT_PLACEMENT_INVALID", Map.empty[String, String])
      val missing = ("UNRESOLVED_COLUMN.WITHOUT_SUGGESTION", Map("objectName" -> "`missing`"))
      // Each statement, its error for any table, and the fragment of the error's query context.
      Seq(
        // Rows of another width than the column list.
        (s"INSERT INTO $t (id, name, note) VALUES (DEFAULT, 'a')",
          notEnough("`col1`, `col2`"), ""),
        (s"INSERT INTO $t (id, name, note) SELECT DEFAULT, 'a'", notEnough("`DEFAULT`, `a`"), ""),
        (s"INSERT INTO $t (id, name, note) SELECT DEFAULT, 'a' LIMIT 1",
          notEnough("`DEFAULT`, `a`"), ""),
        // Rows wider than the column list or the table, whose DEFAULTs are not resolved, also
        // once generators are expanded.
        (s"INSERT INTO $t (id, name) VALUES (DEFAULT, 'a', 'b')", unresolved, "DEFAULT"),
        (s"INSERT INTO $t VALUES (DEFAULT, 'a', 'b', 'c')", unresolved, "DEFAULT"),
        (s"INSERT INTO $t SELECT DEFAULT, posexplode(array(10, 20)), 'a'",
          ("UNRESOLVED_COLUMN.WITH_SUGGESTION",
            Map("objectName" -> "`DEFAULT`", "proposal" -> "`col`, `pos`")), "DEFAULT"),
        // VALUES rows of different widths.
        (s"INSERT INTO $t VALUES (DEFAULT, 'a', 'x'), (DEFAULT, 'b')", numColumns("3", "2"),
          s"INSERT INTO $t"),
        (s"INSERT INTO $t (id, name) VALUES (DEFAULT, 'a'), (DEFAULT)", numColumns("2", "1"),
          s"INSERT INTO $t (id, name)"),
        // The same under a SELECT list, where a DEFAULT may give any column.
        (s"INSERT INTO $t SELECT col1, col2 FROM VALUES (5L, DEFAULT), (6L)", numColumns("2", "1"),
          s"INSERT INTO $t"),
        (s"INSERT INTO $t SELECT col1 FROM VALUES (5L, DEFAULT, 'a', 'b')", unresolved, "DEFAULT"),
        // A PARTITION clause that names a column that is not a partition column.
        (s"INSERT INTO $t PARTITION (note = 'x') VALUES (DEFAULT)",
          ("NON_PARTITION_COLUMN", Map("columnName" -> "`note`")), ""),
        // A DEFAULT nested in an expression, next to a DEFAULT for `id`.
        (s"INSERT INTO $t VALUES (DEFAULT, 'a'), (DEFAULT + 1, 'b')", nested, ""),
        (s"INSERT INTO $t SELECT * FROM VALUES (DEFAULT, 'a'), (DEFAULT + 1, 'b')", nested, ""),
        (s"INSERT INTO $t SELECT DEFAULT, DEFAULT + 1", nested, ""),
        (s"INSERT INTO $t SELECT DEFAULT, DEFAULT + 1 ORDER BY 2", nested, ""),
        // A function call next to a DEFAULT that cannot resolve.
        (s"INSERT INTO $t SELECT DEFAULT, nosuchfunction(1)", ("UNRESOLVED_ROUTINE",
          Map("routineName" -> "`nosuchfunction`",
            "searchPath" -> "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]")),
          "nosuchfunction(1)"),
        (s"INSERT INTO $t SELECT DEFAULT, upper(missing)", missing, "missing"),
        (s"INSERT INTO $t SELECT upper(missing), DEFAULT", missing, "missing"),
        (s"INSERT INTO $t SELECT DEFAULT, explode(5)", ("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
          Map("inputSql" -> "\"5\"", "inputType" -> "\"INT\"", "paramIndex" -> "first",
            "requiredType" -> "(\"ARRAY\" or \"MAP\")", "sqlExpr" -> "\"explode(5)\"")),
          "explode(5)"),
        // A call with a scalar subquery that never resolves. The rule waits for such a call, as
        // it cannot tell it from one whose subquery resolves on a later pass, so the error is for
        // the DEFAULT, where a table without identity columns reports the error of the subquery.
        (s"INSERT INTO $t SELECT DEFAULT, upper((SELECT missing))", unresolved, "DEFAULT"),
        (s"INSERT INTO $t SELECT DEFAULT, upper((SELECT name FROM nosuchtable))", unresolved,
          "DEFAULT")
      ).foreach { case (statement, (condition, parameters), fragment) =>
        checkStatementError(statement, condition, parameters, fragment)
      }
      checkAnswer(spark.table(t), Nil)
    }
  }

  test("The error for a DEFAULT of a generated identity column quotes the column name") {
    // Names with a dot and with a backtick, which are one name part.
    Seq("`i.d`", "`a``b`").foreach { column =>
      val schema = s"$column BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING"
      withIdentityColumnTable(schema) { t =>
        checkIdentityColumnDefaultError(s"INSERT INTO $t VALUES (DEFAULT, 'x'), (1L, 'y')", column)
      }
    }
  }

  test("DEFAULT for a generated identity column renames struct fields as the column list does") {
    // The INSERT is analyzed as the INSERT with the column list that omits `id`, which renames the
    // fields of a struct value by position after the fields of its column.
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, " +
        "s STRUCT<a: INT, b: INT>") { t =>
      val struct = "named_struct('b', 1, 'a', 2)"
      Seq(
        s"INSERT INTO $t (s) VALUES ($struct)",
        s"INSERT INTO $t VALUES (DEFAULT, $struct)",
        s"INSERT INTO $t SELECT DEFAULT, $struct").foreach { statement =>
        // The struct type that the data source receives.
        val written = analyze(statement).asInstanceOf[V2WriteCommand].query.schema("s").dataType
        assert(written.asInstanceOf[StructType].fieldNames.toSeq == Seq("a", "b"), statement)
        sql(statement)
      }
      checkAnswer(spark.table(t), (1L to 3L).map(Row(_, Row(1, 2))))
    }
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, s STRUCT<x: INT>") { t =>
      // Renaming the first field to `x` makes a second field `x`.
      Seq(
        s"INSERT INTO $t (s) SELECT named_struct('y', 2, 'x', 3)",
        s"INSERT INTO $t SELECT DEFAULT, named_struct('y', 2, 'x', 3)").foreach { statement =>
        checkError(
          exception = intercept[AnalysisException](sql(statement)),
          condition = "INCOMPATIBLE_DATA_FOR_TABLE.AMBIGUOUS_COLUMN_NAME",
          parameters = Map("tableName" -> "`identitycat`.`ns`.`t`", "colName" -> "`s`.`x`"))
      }
      checkAnswer(spark.table(t), Nil)
    }
  }

  test("DEFAULT for the other columns of a table that generates identity values gives their " +
      "default values") {
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, " +
        "name STRING DEFAULT 'n', note STRING") { t =>
      sql(s"INSERT INTO $t VALUES (DEFAULT, DEFAULT, DEFAULT)")
      sql(s"INSERT INTO $t VALUES (5L, DEFAULT, 'x')")
      sql(s"INSERT INTO $t (note, name) VALUES (DEFAULT, DEFAULT)")
      // In a VALUES list under a single `*`, which keeps the positions, or under a SELECT list
      // that writes no identity column.
      sql(s"INSERT INTO $t SELECT * FROM VALUES (6L, DEFAULT, 'y')")
      sql(s"INSERT INTO $t SELECT * FROM VALUES (7L, DEFAULT, 'z') AS v(a, b, c)")
      sql(s"INSERT INTO $t (name) SELECT col1 FROM VALUES (DEFAULT)")
      checkAnswer(spark.table(t), Seq(Row(1L, "n", null), Row(5L, "n", "x"), Row(2L, "n", null),
        Row(6L, "n", "y"), Row(7L, "n", "z"), Row(3L, "n", null)))
    }
  }

  test("DEFAULT in a VALUES list under a SELECT list fails for a generated identity column only " +
      "where that list writes the column or has an item that may give several columns") {
    withIdentityColumnTable("name STRING DEFAULT 'n', note STRING, " +
        "id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
      // Lists whose items give one column each, so that they write the columns before `id`: a
      // DEFAULT gives the default of the column at its position in the VALUES list, as for any
      // other table, also under GROUP BY, in a pipe SELECT, and in a list under one that writes
      // no identity column.
      val rows = Seq(Row("n", "a", 1L), Row("N", "b", 2L), Row("n", "c", 3L), Row("N", "d", 4L),
        Row("n", "e", 5L))
      Seq(
        s"INSERT INTO $t SELECT col1, col2 FROM VALUES (DEFAULT, 'a')",
        s"INSERT INTO $t SELECT upper(col1) AS u, col2 FROM VALUES (DEFAULT, 'b')",
        s"INSERT INTO $t SELECT col1, max(col2) AS m FROM VALUES (DEFAULT, 'c') GROUP BY col1",
        s"INSERT INTO $t VALUES (DEFAULT, 'd') |> SELECT upper(col1) AS u, col2",
        s"INSERT INTO $t SELECT a, 'e' FROM (SELECT col1 AS a FROM VALUES (DEFAULT))"
      ).foreach(sql)
      checkAnswer(spark.table(t), rows)
      // Items that may give several columns, so that the list may write `id`: a function call
      // without an alias, which may be a generator, also in a pipe SELECT and through the
      // IDENTIFIER clause, a star and a multi-alias.
      Seq(s"INSERT INTO $t SELECT upper(col1), col2 FROM VALUES (DEFAULT, 'f')",
        s"INSERT INTO $t VALUES (DEFAULT, 'g') |> SELECT upper(col1), col2",
        s"INSERT INTO $t SELECT IDENTIFIER('upper')(col1), col2 FROM VALUES (DEFAULT, 'h')",
        s"INSERT INTO $t SELECT col1, * FROM VALUES (DEFAULT, 'i')",
        s"INSERT INTO $t SELECT explode(array(col1)) AS (e) FROM VALUES (DEFAULT)"
      ).foreach(checkIdentityColumnDefaultError(_))
      // A list narrower than the column list fails for its shape.
      checkStatementError(s"INSERT INTO $t (id, name, note) SELECT col1 FROM VALUES (DEFAULT)",
        "INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
        Map("tableName" -> "`identitycat`.`ns`.`t`", "tableColumns" -> "`id`, `name`, `note`",
          "dataColumns" -> "`col1`"))
      checkAnswer(spark.table(t), rows)
    }
    // A list wider than the table writes every column, `id` among them.
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING") { t =>
      checkIdentityColumnDefaultError(s"INSERT INTO $t SELECT col1, col2, col1 FROM VALUES " +
        "(DEFAULT, 'a')")
      checkAnswer(spark.table(t), Nil)
    }
    // A list under another SELECT list that writes `id`, which decides which column each value
    // gives.
    withIdentityColumnTable("name STRING, id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
      checkIdentityColumnDefaultError(
        s"INSERT INTO $t SELECT 'x', a FROM (SELECT col1 AS a FROM VALUES (DEFAULT))")
      checkAnswer(spark.table(t), Nil)
    }
  }

  test("DEFAULT nested in an expression of a SELECT list over a VALUES list fails as for any " +
      "other table before a DEFAULT of the VALUES list fails for a generated identity column") {
    val identity = "id BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING"
    withSQLConf(SQLConf.OPERATOR_PIPE_SYNTAX_ENABLED.key -> "true") {
      // The VALUES list is not resolved yet when the rule first sees the INSERT, so the rule
      // checks the items of the list above it first: also with a column list, through an alias of
      // the VALUES list, in a pipe SELECT, and in a pipe SET or EVAL, whose `*` it checks as the
      // item that replaces a column, where a bare DEFAULT is nested too, as the parser gives the
      // item an alias. The same fails so on a table without identity columns and with the legacy
      // configuration.
      Seq((identity, "false"), ("id BIGINT, name STRING", "false"), (identity, "true")).foreach {
        case (schema, legacy) =>
          withSQLConf(legacyDefaultToNullKey -> legacy) {
            withIdentityColumnTable(schema) { t =>
              Seq(
                s"INSERT INTO $t SELECT col1 + DEFAULT, col2 FROM VALUES (DEFAULT, 'a')",
                s"INSERT INTO $t (id, name) SELECT col1 + DEFAULT, col2 " +
                  "FROM VALUES (DEFAULT, 'a')",
                s"INSERT INTO $t SELECT a + DEFAULT, b FROM VALUES (DEFAULT, 'a') AS v(a, b)",
                s"INSERT INTO $t VALUES (DEFAULT, 'a') |> SELECT col1 + DEFAULT, col2",
                s"INSERT INTO $t VALUES (DEFAULT, 'a') |> SET col2 = concat(col2, DEFAULT)",
                s"INSERT INTO $t VALUES (DEFAULT, 'a') |> EVAL col2 = concat(col2, DEFAULT)",
                s"INSERT INTO $t VALUES (DEFAULT, 'a') |> SET col2 = DEFAULT"
              ).foreach(checkStatementError(_, "DEFAULT_PLACEMENT_INVALID", Map.empty))
              checkAnswer(spark.table(t), Nil)
            }
          }
      }
    }
    withIdentityColumnTable(identity) { t =>
      // A DEFAULT that may be a name once the VALUES list is resolved, a column of the VALUES list
      // or a lateral column alias named default, is left as it is, and the DEFAULT of the VALUES
      // list fails for `id`.
      Seq(
        s"INSERT INTO $t SELECT default + 1, name " +
          "FROM VALUES (DEFAULT, 'a') AS v(`default`, name)",
        s"INSERT INTO $t SELECT col1 AS `default`, concat(col2, DEFAULT) " +
          "FROM VALUES (DEFAULT, 'a')"
      ).foreach(checkIdentityColumnDefaultError(_))
      // So is one that may be a variable named default. A variable takes every DEFAULT of its
      // name, also the one of the VALUES list, so only a case-sensitive name keeps the latter.
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        sql("DECLARE VARIABLE `default` BIGINT DEFAULT 3")
        try {
          checkIdentityColumnDefaultError(
            s"INSERT INTO $t SELECT col1 + default, col2 FROM VALUES (DEFAULT, 'a')")
        } finally {
          sql("DROP TEMPORARY VARIABLE IF EXISTS `default`")
        }
      }
      // An aggregation with GROUP BY is no SELECT list for the rule, which resolves none of its
      // DEFAULTs, as for any other table, so the DEFAULT of the VALUES list fails first.
      checkIdentityColumnDefaultError(s"INSERT INTO $t SELECT col1 + DEFAULT, max(col2) " +
        "FROM VALUES (DEFAULT, 'a') GROUP BY col1")
      checkAnswer(spark.table(t), Nil)
    }
    // An INSERT whose VALUES list fails for another reason keeps that error, as for any other
    // table: rows of different widths, and a VALUES list without a DEFAULT.
    def errorOf(schema: String, query: String): (String, Map[String, String]) = {
      var error: (String, Map[String, String]) = null
      withIdentityColumnTable(schema) { t =>
        val e = intercept[AnalysisException](sql(s"INSERT INTO $t $query"))
        error = (e.getCondition, e.getMessageParameters.asScala.toMap)
        checkAnswer(spark.table(t), Nil)
      }
      error
    }
    Seq(
      "SELECT col1 + DEFAULT, col2 FROM VALUES (DEFAULT, 'a'), (5L)",
      "SELECT col1 + DEFAULT, col2 FROM VALUES (nosuch, 'a')").foreach { query =>
      val error = errorOf(identity, query)
      assert(error == errorOf("id BIGINT, name STRING", query), query)
      assert(error._1 != "DEFAULT_PLACEMENT_INVALID", query)
    }
    // Controls for a pipe SET or EVAL, where the DEFAULT of the VALUES list still fails for `id`
    // first, each with the error of a table without identity columns: an item of the `*` named
    // default, which counts as a lateral column alias (conservatively), and two assignments, which
    // are two lists, so that the first one, with a nested DEFAULT, is a list in between with a
    // DEFAULT, which the rule never resolves, under the nested DEFAULT of the second one.
    withSQLConf(SQLConf.OPERATOR_PIPE_SYNTAX_ENABLED.key -> "true") {
      Seq(
        "VALUES (DEFAULT) |> EVAL `default` = concat('x', DEFAULT)" ->
          ("DEFAULT_PLACEMENT_INVALID", None),
        "VALUES (DEFAULT, 'a') |> SET col2 = concat(col2, DEFAULT), col1 = col1 + DEFAULT" ->
          ("UNRESOLVED_COLUMN.WITH_SUGGESTION", Some("`DEFAULT`"))
      ).foreach { case (query, otherError) =>
        withIdentityColumnTable(identity) { t =>
          checkIdentityColumnDefaultError(s"INSERT INTO $t $query")
          checkAnswer(spark.table(t), Nil)
        }
        val (condition, parameters) = errorOf("id BIGINT, name STRING", query)
        assert((condition, parameters.get("objectName")) == otherError, query)
      }
    }
  }

  test("DEFAULT nested in an expression of a SELECT list over other SELECT lists over a VALUES " +
      "list fails as for any other table before a DEFAULT of the VALUES list fails for a " +
      "generated identity column") {
    val identity = "id BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING"
    val noIdentity = "id BIGINT, name STRING"
    // The rule checks the items of the SELECT list of the INSERT with the names of the columns of
    // its child, which a list in between gives: its aliases, multi-aliases and columns, and with a
    // `*`, also a qualified one or one with EXCEPT, the names under it; also with a column list,
    // under GROUP BY and in pipe syntax.
    val queries = Seq(
      "SELECT a + DEFAULT, b FROM (SELECT col1 AS a, col2 AS b FROM VALUES (DEFAULT, 'a'))",
      "(id, name) SELECT a + DEFAULT, b " +
        "FROM (SELECT col1 AS a, col2 AS b FROM VALUES (DEFAULT, 'a'))",
      "SELECT col1 + DEFAULT, col2 FROM (SELECT col1, col2 FROM VALUES (DEFAULT, 'a'))",
      "SELECT a + DEFAULT, b " +
        "FROM (SELECT stack(1, col1, col2) AS (a, b) FROM VALUES (DEFAULT, 'a'))",
      "SELECT col1 + DEFAULT, col2 FROM (SELECT * FROM VALUES (DEFAULT, 'a'))",
      "SELECT col1 + DEFAULT, col2 FROM (SELECT v.* FROM VALUES (DEFAULT, 'a') AS v)",
      "SELECT col1 + DEFAULT, col2 " +
        "FROM (SELECT * EXCEPT (col2), col2 FROM VALUES (DEFAULT, 'a'))",
      "SELECT a + DEFAULT, b " +
        "FROM (SELECT * FROM (SELECT col1 AS a, col2 AS b FROM VALUES (DEFAULT, 'a')))",
      "SELECT a + DEFAULT, b " +
        "FROM (SELECT col1 AS a, max(col2) AS b FROM VALUES (DEFAULT, 'a') GROUP BY col1)",
      "VALUES (DEFAULT, 'a') |> SELECT col1 AS a, col2 AS b |> SELECT a + DEFAULT, b")
    withSQLConf(SQLConf.OPERATOR_PIPE_SYNTAX_ENABLED.key -> "true") {
      // The same fails so on a table without identity columns and with the legacy configuration.
      Seq((identity, "false"), (noIdentity, "false"), (identity, "true")).foreach {
        case (schema, legacy) =>
          withSQLConf(legacyDefaultToNullKey -> legacy) {
            withIdentityColumnTable(schema) { t =>
              queries.foreach { query =>
                checkStatementError(
                  s"INSERT INTO $t $query", "DEFAULT_PLACEMENT_INVALID", Map.empty)
              }
              checkAnswer(spark.table(t), Nil)
            }
          }
      }
      // Controls, where the DEFAULT of the VALUES list still fails for `id` first, each with what
      // a table without identity columns gives: the row that it stores, or its error.
      Seq[(String, Either[(String, Option[String]), Row])](
        // The nested DEFAULT may be an item named default of the list in between.
        "SELECT default + 1, b " +
          "FROM (SELECT col1 AS `default`, col2 AS b FROM VALUES (DEFAULT, 'a'))" ->
          Right(Row(null, "a")),
        // It may be a column named default under a `*`.
        "SELECT default + 1, name " +
          "FROM (SELECT * FROM VALUES (DEFAULT, 'a') AS v(`default`, name))" ->
          Right(Row(null, "a")),
        // It may be a field named default of a struct that a `*` expands.
        "SELECT default + 1, name FROM (SELECT s.* FROM " +
          "(SELECT named_struct('default', col1, 'name', col2) AS s FROM VALUES (DEFAULT, 'a')))" ->
          Right(Row(null, "a")),
        // The name of a function call without an alias is not known before ResolveAliases.
        "SELECT col1 + DEFAULT, 'x' FROM (SELECT col1, upper(col2) FROM VALUES (DEFAULT, 'a'))" ->
          Left(("DEFAULT_PLACEMENT_INVALID", None)),
        // Nor is that of a literal without an alias, which ResolveAliases may name default.
        "SELECT col1, concat(default, 'x') " +
          "FROM (SELECT col1, 'default' FROM VALUES (DEFAULT, 'a'))" ->
          Right(Row(null, "defaultx")),
        // A list in between has a DEFAULT, which the rule never resolves.
        "SELECT a + DEFAULT, b FROM (SELECT col1 AS a, DEFAULT AS b FROM VALUES (DEFAULT, 'a'))" ->
          Left(("UNRESOLVED_COLUMN.WITH_SUGGESTION", Some("`DEFAULT`"))),
        // So has a pipe SET under another list, in the expression that replaces a column.
        "VALUES (DEFAULT, 'a') |> SET col2 = DEFAULT |> SELECT col1 AS a, col2 AS b " +
          "|> SELECT a + DEFAULT, b" ->
          Left(("UNRESOLVED_COLUMN.WITH_SUGGESTION", Some("`DEFAULT`")))
      ).foreach { case (query, outcome) =>
        withIdentityColumnTable(identity) { t =>
          checkIdentityColumnDefaultError(s"INSERT INTO $t $query")
          checkAnswer(spark.table(t), Nil)
        }
        withIdentityColumnTable(noIdentity) { t =>
          outcome match {
            case Right(row) =>
              sql(s"INSERT INTO $t $query")
              checkAnswer(spark.table(t), row)
            case Left(error) =>
              val e = intercept[AnalysisException](sql(s"INSERT INTO $t $query"))
              assert((e.getCondition, e.getMessageParameters.asScala.get("objectName")) == error,
                query)
              checkAnswer(spark.table(t), Nil)
          }
        }
      }
    }
  }

  test("DEFAULT for one of two generated identity columns omits only that column") {
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, " +
        "id2 BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 100), name STRING") { t =>
      checkWrite(s"INSERT INTO $t VALUES (DEFAULT, 5L, 'a')", byName = true, Seq("id2", "name"))
      sql(s"INSERT INTO $t VALUES (DEFAULT, 5L, 'a')")
      sql(s"INSERT INTO $t VALUES (DEFAULT, DEFAULT, 'b')")
      checkIdentityColumnDefaultError(
        s"INSERT INTO $t VALUES (DEFAULT, DEFAULT, 'c'), (DEFAULT, 7L, 'd')", "`id2`")
      checkAnswer(spark.table(t), Seq(Row(1L, 5L, "a"), Row(2L, 100L, "b")))
    }
  }

  test("DEFAULT for a generated identity column in a SELECT list over a table generates the next " +
      "value, also next to a star") {
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING") { t =>
      withTable("src") {
        sql("CREATE TABLE src (name STRING) USING parquet")
        sql("INSERT INTO src VALUES ('a'), ('b')")
        checkWrite(s"INSERT INTO $t SELECT DEFAULT, upper(name) FROM src", byName = true,
          Seq("name"))
        sql(s"INSERT INTO $t SELECT DEFAULT, upper(name) FROM src")
        sql(s"INSERT INTO $t (name, id) SELECT name, DEFAULT FROM src WHERE name = 'a'")
        checkAnswer(spark.table(t).select("name"), Seq(Row("A"), Row("B"), Row("a")))
        checkAnswer(spark.table(t).selectExpr("sort_array(collect_list(id))"), Row(Seq(1L, 2L, 3L)))
      }
    }
    // A `*` in the SELECT list, which the rule sees expanded.
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING, " +
        "note STRING") { t =>
      withTable("src1", "src2") {
        sql("CREATE TABLE src1 (name STRING) USING parquet")
        sql("INSERT INTO src1 VALUES ('a')")
        sql("CREATE TABLE src2 (name STRING, note STRING) USING parquet")
        sql("INSERT INTO src2 VALUES ('b', 'c')")
        checkWrite(s"INSERT INTO $t (id, name, note) SELECT DEFAULT, * FROM src2", byName = true,
          Seq("name", "note"))
        sql(s"INSERT INTO $t SELECT DEFAULT, * FROM src1")
        sql(s"INSERT INTO $t (id, name, note) SELECT DEFAULT, * FROM src2")
        checkStatementError(s"INSERT INTO $t (id, name, note) SELECT DEFAULT, * FROM src1",
          "INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS",
          Map("tableName" -> "`identitycat`.`ns`.`t`", "tableColumns" -> "`id`, `name`, `note`",
            "dataColumns" -> "`DEFAULT`, `name`"))
        checkAnswer(spark.table(t), Seq(Row(1L, "a", null), Row(2L, "b", "c")))
      }
    }
  }

  test("DEFAULT for a generated identity column next to a star and a generator over a column of " +
      "the FROM clause is for the column that it writes once the generator is expanded") {
    withTable("src") {
      sql("CREATE TABLE src (x INT, arr ARRAY<INT>) USING parquet")
      sql("INSERT INTO src VALUES (1, array(10, 20))")
      // The rows that `count` INSERTs of `x, arr, posexplode(arr)` from `src` write, with ids.
      def rows(count: Int, idFirst: Boolean): Seq[Row] = (0L until 2L * count).map { n =>
        val values = Seq(1, Seq(10, 20), (n % 2).toInt, (10 * (n % 2 + 1)).toInt)
        Row.fromSeq(if (idFirst) (n + 1) +: values else values :+ (n + 1))
      }
      // In the pass in which ResolveReferences expands a star, it tries no other name of the list,
      // so the rule waits until it has resolved `arr` and the generator: next to a star, a
      // qualified star and with a column list, as for the list without a star, also where the
      // column at the written position of the DEFAULT has a default value, and for a GENERATED
      // ALWAYS column, which rejects an explicit value.
      Seq(("col INT", "BY DEFAULT"), ("col INT DEFAULT 7", "BY DEFAULT"), ("col INT", "ALWAYS"))
        .foreach { case (col, generated) =>
          withIdentityColumnTable(s"x INT, arr ARRAY<INT>, pos INT, $col, " +
              s"id BIGINT GENERATED $generated AS IDENTITY") { t =>
            val statements = Seq(
              s"INSERT INTO $t SELECT x, arr, posexplode(arr), DEFAULT FROM src",
              s"INSERT INTO $t SELECT *, posexplode(arr), DEFAULT FROM src",
              s"INSERT INTO $t SELECT src.*, posexplode(arr), DEFAULT FROM src",
              s"INSERT INTO $t (x, arr, pos, col, id) SELECT *, posexplode(arr), DEFAULT FROM src")
            statements.foreach { statement =>
              checkWrite(statement, byName = true, Seq("x", "arr", "pos", "col"))
              sql(statement)
            }
            checkAnswer(spark.table(t), rows(statements.length, idFirst = false))
          }
        }
      // A DEFAULT before the star, with and without a column list.
      withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, x INT, " +
          "arr ARRAY<INT>, pos INT, col INT") { t =>
        val statements = Seq(
          s"INSERT INTO $t (id, x, arr, pos, col) SELECT DEFAULT, *, posexplode(arr) FROM src",
          s"INSERT INTO $t SELECT DEFAULT, *, posexplode(arr) FROM src")
        statements.foreach { statement =>
          checkWrite(statement, byName = true, Seq("x", "arr", "pos", "col"))
          sql(statement)
        }
        // A missing column after the DEFAULT fails for that column, not for the DEFAULT: the rule
        // does not wait for a name that ResolveReferences cannot resolve, also not in the
        // identifier of a call over a column that it resolves on the pass after the star.
        Seq("posexplode(nosuch)" -> "nosuch", "IDENTIFIER(missing)(arr)" -> "missing").foreach {
          case (call, name) =>
            checkStatementError(s"INSERT INTO $t SELECT DEFAULT, *, $call FROM src",
              "UNRESOLVED_COLUMN.WITH_SUGGESTION",
              Map("objectName" -> s"`$name`", "proposal" -> "`arr`, `x`"), name)
        }
        checkAnswer(spark.table(t), rows(statements.length, idFirst = true))
      }
      // A star in `struct(*)`, which the parser makes a struct constructor, not a function call.
      withIdentityColumnTable("s STRUCT<x: INT, arr: ARRAY<INT>>, pos INT, col INT, " +
          "id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
        val statement = s"INSERT INTO $t SELECT struct(*) AS s, posexplode(arr), DEFAULT FROM src"
        checkWrite(statement, byName = true, Seq("s", "pos", "col"))
        sql(statement)
        checkAnswer(spark.table(t),
          Seq(Row(Row(1, Seq(10, 20)), 0, 10, 1L), Row(Row(1, Seq(10, 20)), 1, 20, 2L)))
      }
      withIdentityColumnTable("x INT, arr ARRAY<INT>, pos INT, col INT, " +
          "id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
        // A call through the IDENTIFIER clause whose identifier is a session variable, which
        // ResolveReferences resolves on the pass after it expands the star, also over an array
        // literal, where the variable is the only name of the call.
        sql("DECLARE VARIABLE generatorName STRING DEFAULT 'posexplode'")
        try {
          Seq(s"INSERT INTO $t SELECT *, IDENTIFIER(generatorName)(arr), DEFAULT FROM src",
            s"INSERT INTO $t SELECT *, IDENTIFIER(generatorName)(array(10, 20)), DEFAULT FROM src"
          ).foreach { statement =>
            checkWrite(statement, byName = true, Seq("x", "arr", "pos", "col"))
            sql(statement)
          }
        } finally {
          sql("DROP TEMPORARY VARIABLE IF EXISTS generatorName")
        }
        // A missing column, also in the identifier of a call next to a column that resolves on the
        // pass after the star is expanded, fails for that column, as for any other table.
        checkStatementError(s"INSERT INTO $t SELECT *, posexplode(nosuch), DEFAULT FROM src",
          "UNRESOLVED_COLUMN.WITH_SUGGESTION",
          Map("objectName" -> "`nosuch`", "proposal" -> "`arr`, `x`"), "nosuch")
        checkStatementError(s"INSERT INTO $t SELECT *, IDENTIFIER(missing)(arr), DEFAULT FROM src",
          "UNRESOLVED_COLUMN.WITH_SUGGESTION",
          Map("objectName" -> "`missing`", "proposal" -> "`arr`, `x`"), "missing")
        checkAnswer(spark.table(t), rows(2, idFirst = false))
      }
    }
    // A DEFAULT next to a star is the DEFAULT keyword, also where two columns of the FROM clause
    // are named default.
    withTable("l", "r") {
      sql("CREATE TABLE l (`default` INT, a INT) USING parquet")
      sql("INSERT INTO l VALUES (1, 2)")
      sql("CREATE TABLE r (`default` INT, b INT) USING parquet")
      sql("INSERT INTO r VALUES (3, 2)")
      withIdentityColumnTable("d1 INT, a INT, d2 INT, b INT, " +
          "id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
        val statement = s"INSERT INTO $t SELECT *, DEFAULT FROM l JOIN r ON l.a = r.b"
        checkWrite(statement, byName = true, Seq("d1", "a", "d2", "b"))
        sql(statement)
        checkAnswer(spark.table(t), Row(1, 2, 3, 2, 1L))
      }
    }
    // A name of the list that is ambiguous next to a star fails as for any other table, after a
    // DEFAULT nested in an expression, which fails first.
    withTable("p", "q") {
      sql("CREATE TABLE p (name STRING, x INT) USING parquet")
      sql("INSERT INTO p VALUES ('p', 1)")
      sql("CREATE TABLE q (name STRING, y INT) USING parquet")
      sql("INSERT INTO q VALUES ('q', 1)")
      withIdentityColumnTable("pn STRING, x INT, qn STRING, y INT, n STRING, m STRING, " +
          "id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
        val join = "FROM p JOIN q ON p.x = q.y"
        checkStatementError(s"INSERT INTO $t SELECT *, name, DEFAULT, DEFAULT + 1 $join",
          "DEFAULT_PLACEMENT_INVALID", Map.empty)
        checkStatementError(s"INSERT INTO $t SELECT *, name, DEFAULT $join", "AMBIGUOUS_REFERENCE",
          Map("name" -> "`name`", "referenceNames" ->
            "[`spark_catalog`.`default`.`p`.`name`, `spark_catalog`.`default`.`q`.`name`]"),
          "name")
        checkAnswer(spark.table(t), Nil)
      }
    }
  }

  test("DEFAULT for a generated identity column next to a star in an aggregation and a " +
      "generator over a column is for the column that it writes once the generator is expanded") {
    // GlobalAggregates makes an aggregation of the list for count(1) before the FROM clause is
    // resolved. Once it is, ResolveReferences expands the star of `struct(*)` in the pass in which
    // it tries no other name of the list, and the rule waits until it has resolved `u` and the
    // generator. The rule does not wait for `max(struct(u))` in an expression.
    withIdentityColumnTable("m BIGINT, b BOOLEAN, pos INT, col STRING, " +
        "id BIGINT GENERATED BY DEFAULT AS IDENTITY") { t =>
      val statement = s"INSERT INTO $t SELECT count(1) AS m, max(struct(*)) IS NOT NULL AS b, " +
        s"posexplode(collect_list(u)), DEFAULT ${laterFromClauses.head}"
      checkWrite(statement, byName = true, Seq("m", "b", "pos", "col"))
      sql(statement)
      checkAnswer(spark.table(t), Row(1L, true, 0, "A", 1L))
    }
  }

  test("DEFAULT for an identity column resolves as before for a table that does not generate " +
      "its values") {
    // A table that does not accept any schema, for which Spark fills an omitted column with NULL.
    withSQLConf("spark.sql.catalog.testcat" -> classOf[InMemoryTableCatalog].getName) {
      val t = "testcat.ns.t"
      withTable(t) {
        sql(s"CREATE TABLE $t (id BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING) USING foo")
        checkWrite(s"INSERT INTO $t VALUES (DEFAULT, 'a')", byName = false, Seq("id", "name"))
        sql(s"INSERT INTO $t VALUES (DEFAULT, 'a'), (5L, 'b')")
        sql(s"INSERT INTO $t SELECT DEFAULT, 'c' LIMIT 1")
        sql(s"INSERT INTO $t (id) VALUES (DEFAULT)")
        checkAnswer(spark.table(t),
          Seq(Row(null, "a"), Row(5L, "b"), Row(null, "c"), Row(null, null)))
        assert(updateValues(s"UPDATE $t SET id = DEFAULT") == Seq(Literal(null, LongType)))
      }
    }
    // A table that accepts any schema but has no identity columns.
    withIdentityColumnTable("id BIGINT, name STRING") { t =>
      checkWrite(s"INSERT INTO $t VALUES (DEFAULT, 'a')", byName = false, Seq("col1", "col2"))
      sql(s"INSERT INTO $t VALUES (DEFAULT, 'a'), (5L, 'b')")
      sql(s"INSERT INTO $t SELECT DEFAULT, 'c' LIMIT 1")
      checkAnswer(spark.table(t), Seq(Row(null, "a"), Row(5L, "b"), Row(null, "c")))
      assert(updateValues(s"UPDATE $t SET id = DEFAULT") == Seq(Literal(null, LongType)))
    }
  }

  test("DEFAULT for a generated identity column resolves to NULL with the legacy conf") {
    withSQLConf(legacyDefaultToNullKey -> "true",
        SQLConf.INSERT_INTO_REPLACE_ON_ENABLED.key -> "true",
        SQLConf.INSERT_INTO_REPLACE_USING_ENABLED.key -> "true") {
      withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING") { t =>
        checkWrite(s"INSERT INTO $t VALUES (DEFAULT, 'a')", byName = false, Seq("col1", "col2"))
        // Each form that fails without the conf runs, and writes NULL for `id`.
        Seq(
          s"INSERT INTO $t VALUES (DEFAULT, 'a'), (5L, 'b')",
          s"INSERT INTO $t SELECT DEFAULT, 'c' ORDER BY 2",
          s"INSERT INTO $t SELECT DEFAULT, 'd' SORT BY 2",
          s"INSERT INTO $t SELECT DEFAULT, 'e' LIMIT 1",
          s"INSERT INTO $t SELECT DEFAULT, 'f' OFFSET 0",
          s"INSERT INTO $t VALUES (DEFAULT, 'g') AS v(x, y)",
          s"INSERT INTO $t SELECT * FROM VALUES (DEFAULT, 'h')",
          s"INSERT INTO $t SELECT col2, col1 FROM VALUES ('i', DEFAULT)",
          s"INSERT INTO $t SELECT col1, col2 FROM VALUES (6L, DEFAULT)",
          s"INSERT INTO $t BY NAME SELECT DEFAULT, 'j' AS name",
          s"INSERT INTO $t (id) VALUES (DEFAULT)",
          s"INSERT INTO $t SELECT 1 AS one |> SELECT DEFAULT, 'l' |> AS s").foreach(sql)
        checkAnswer(spark.table(t), Seq(Row(null, "a"), Row(5L, "b")) ++
          "cdefghi".map(name => Row(null, name.toString)) ++
          Seq(Row(6L, null), Row(null, "j"), Row(null, null), Row(null, "l")))
        assert(updateValues(s"UPDATE $t SET id = DEFAULT") == Seq(Literal(null, LongType)))
        // REPLACE ON and REPLACE USING fail as for any other DSv2 table.
        Seq(s"INSERT INTO $t REPLACE USING (name) VALUES (DEFAULT, 'k')",
          s"INSERT INTO $t AS x REPLACE ON x.name = 'k' VALUES (DEFAULT, 'k')").foreach {
          checkStatementError(_, "UNSUPPORTED_FEATURE.TABLE_OPERATION",
            Map("tableName" -> "`identitycat`.`ns`.`t`",
              "operation" -> "INSERT INTO ... REPLACE ON/USING"))
        }
      }
      withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING, p STRING",
          "PARTITIONED BY (p)") { t =>
        withSQLConf(SQLConf.INSERT_INTO_REPLACE_WHERE_COLUMN_LIST_ENABLED.key -> "false") {
          sql(s"INSERT INTO $t REPLACE WHERE p = 'x' VALUES (DEFAULT, 'a', 'x')")
        }
        checkAnswer(spark.table(t), Row(null, "a", "x"))
      }
      withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, s STRUCT<x: INT>") { t =>
        // A write by position, which does not rename the fields of the struct value.
        sql(s"INSERT INTO $t SELECT DEFAULT, named_struct('y', 2, 'x', 3)")
        checkAnswer(spark.table(t), Row(null, Row(2)))
      }
      withIdentityColumnTable("id BIGINT NOT NULL GENERATED BY DEFAULT AS IDENTITY, " +
          "name STRING") { t =>
        checkStatementError(s"INSERT INTO $t VALUES (DEFAULT, 'a')",
          "NO_DEFAULT_COLUMN_VALUE_AVAILABLE", Map("colName" -> "`id`"))
      }
      withIdentityColumnTable("id BIGINT GENERATED ALWAYS AS IDENTITY, name STRING") { t =>
        // The data source rejects the NULL written for the column.
        val e = intercept[IllegalArgumentException](sql(s"INSERT INTO $t VALUES (DEFAULT, 'a')"))
        assert(e.getMessage.contains("GENERATED ALWAYS AS IDENTITY column id"))
      }
    }
  }

  test("DEFAULT for a generated identity column generates the next value with static " +
      "partitions, in INSERT OVERWRITE and with schema evolution") {
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING, p STRING",
        "PARTITIONED BY (p)") { t =>
      checkWrite(s"INSERT INTO $t PARTITION (p = 'x') VALUES (DEFAULT, 'a')", byName = true,
        Seq("name", "p"))
      // The PARTITION clause may name the column in another case than the table does.
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        sql(s"INSERT INTO $t PARTITION (P = 'x') VALUES (DEFAULT, 'a')")
      }
      sql(s"INSERT INTO $t PARTITION (p = 'y') (name, id) VALUES ('b', DEFAULT)")
      checkAnswer(spark.table(t), Seq(Row(1L, "a", "x"), Row(2L, "b", "y")))
      sql(s"INSERT OVERWRITE $t PARTITION (p = 'x') VALUES (DEFAULT, 'c')")
      checkAnswer(spark.table(t), Seq(Row(3L, "c", "x"), Row(2L, "b", "y")))
      // In dynamic partition overwrite mode, the INSERT replaces the partitions that it writes.
      withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> "dynamic") {
        checkWrite(s"INSERT OVERWRITE $t VALUES (DEFAULT, 'd', 'x')", byName = true,
          Seq("name", "p"))
        sql(s"INSERT OVERWRITE $t VALUES (DEFAULT, 'd', 'x')")
      }
      checkAnswer(spark.table(t), Seq(Row(4L, "d", "x"), Row(2L, "b", "y")))
    }
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING") { t =>
      sql(s"INSERT INTO $t VALUES (DEFAULT, 'a')")
      sql(s"INSERT OVERWRITE $t VALUES (DEFAULT, 'b')")
      checkAnswer(spark.table(t), Row(2L, "b"))
      withSQLConf(SQLConf.PARTITION_OVERWRITE_MODE.key -> "dynamic") {
        checkWrite(s"INSERT OVERWRITE $t VALUES (DEFAULT, 'c')", byName = true, Seq("name"))
        sql(s"INSERT OVERWRITE $t VALUES (DEFAULT, 'c')")
      }
      checkAnswer(spark.table(t), Row(3L, "c"))
      // The INSERT without the identity column keeps WITH SCHEMA EVOLUTION.
      val evolution = s"INSERT WITH SCHEMA EVOLUTION INTO $t VALUES (DEFAULT, 'd')"
      checkWrite(evolution, byName = true, Seq("name"), withSchemaEvolution = true)
      sql(evolution)
      checkAnswer(spark.table(t), Seq(Row(3L, "c"), Row(4L, "d")))
    }
  }

  test("DEFAULT for a generated identity column in INSERT ... REPLACE WHERE generates the next " +
      "value only where REPLACE WHERE can have a column list") {
    withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING") { t =>
      val replaceWhere = s"INSERT INTO $t REPLACE WHERE id > 0 VALUES (DEFAULT, 'a')"
      withSQLConf(SQLConf.INSERT_INTO_REPLACE_WHERE_COLUMN_LIST_ENABLED.key -> "true") {
        checkWrite(replaceWhere, byName = true, Seq("name"))
      }
      // Without column lists for REPLACE WHERE, the INSERT cannot omit the column.
      withSQLConf(SQLConf.INSERT_INTO_REPLACE_WHERE_COLUMN_LIST_ENABLED.key -> "false") {
        checkIdentityColumnDefaultError(replaceWhere)
      }
    }
    // A newly created table for each INSERT, whose REPLACE WHERE condition the table can apply.
    Seq(
      "REPLACE WHERE p = 'x' VALUES (DEFAULT, 'a', 'x')",
      "(name, p) REPLACE WHERE p = 'x' VALUES ('a', 'x')").foreach { clauses =>
      withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING, " +
          "p STRING", "PARTITIONED BY (p)") { t =>
        withSQLConf(SQLConf.INSERT_INTO_REPLACE_WHERE_COLUMN_LIST_ENABLED.key -> "true") {
          checkWrite(s"INSERT INTO $t $clauses", byName = true, Seq("name", "p"))
          sql(s"INSERT INTO $t $clauses")
          checkAnswer(spark.table(t), Row(1L, "a", "x"))
        }
      }
    }
  }

  test("DEFAULT for a generated identity column fails in INSERT ... REPLACE ON and REPLACE " +
      "USING, and in IF NOT EXISTS where another row gives a value for the column") {
    withSQLConf(SQLConf.INSERT_INTO_REPLACE_ON_ENABLED.key -> "true",
        SQLConf.INSERT_INTO_REPLACE_USING_ENABLED.key -> "true") {
      withIdentityColumnTable("id BIGINT GENERATED BY DEFAULT AS IDENTITY, name STRING, " +
          "p STRING", "PARTITIONED BY (p)") { t =>
        val tableName = Map("tableName" -> "`identitycat`.`ns`.`t`")
        Seq(
          // REPLACE ON and REPLACE USING cannot have a column list, so the INSERT cannot omit `id`.
          s"INSERT INTO $t REPLACE USING (name) VALUES (DEFAULT, 'a', 'x')",
          s"INSERT INTO $t REPLACE USING (name) VALUES (DEFAULT, 'a', 'x'), (5L, 'b', 'y')",
          s"INSERT INTO $t REPLACE USING (name) SELECT DEFAULT, 'a', 'x'",
          s"INSERT INTO $t AS x REPLACE ON x.name = 'a' VALUES (DEFAULT, 'a', 'x')",
          s"INSERT INTO $t AS x REPLACE ON x.name = 'a' VALUES (DEFAULT, 'a', 'x'), (5L, 'b', 'y')",
          // IF NOT EXISTS can, but not where another row gives a value for `id`.
          s"INSERT OVERWRITE $t PARTITION (p = 'x') IF NOT EXISTS VALUES (DEFAULT, 'a'), (5L, 'b')"
        ).foreach(checkIdentityColumnDefaultError(_))
        // A DEFAULT for another column, and an INSERT that omits `id`, fail as for any DSv2 table.
        checkStatementError(s"INSERT INTO $t REPLACE USING (name) VALUES (5L, DEFAULT, 'x')",
          "UNSUPPORTED_FEATURE.TABLE_OPERATION",
          tableName + ("operation" -> "INSERT INTO ... REPLACE ON/USING"))
        checkStatementError(
          s"INSERT OVERWRITE $t PARTITION (p = 'x') IF NOT EXISTS VALUES (DEFAULT, 'a')",
          "UNSUPPORTED_FEATURE.INSERT_PARTITION_SPEC_IF_NOT_EXISTS", tableName)
        checkAnswer(spark.table(t), Nil)
      }
    }
  }

  test("UPDATE fails to set a generated identity column to DEFAULT") {
    Seq("BY DEFAULT", "ALWAYS").foreach { generated =>
      withIdentityColumnTable(s"id BIGINT GENERATED $generated AS IDENTITY, " +
          "name STRING DEFAULT 'n'") { t =>
        checkIdentityColumnDefaultError(s"UPDATE $t SET id = DEFAULT", statementType = "UPDATE")
        // The SET clause may name the column in another case than the table does.
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
          checkIdentityColumnDefaultError(s"UPDATE $t AS x SET name = 'a', x.ID = DEFAULT",
            statementType = "UPDATE")
        }
        assert(intercept[AnalysisException](sql(s"UPDATE $t SET id = DEFAULT")).getMessage
          .contains("Leave `id` out of the SET clause to keep its values."))
        // DEFAULT for another column resolves as before.
        assert(updateValues(s"UPDATE $t SET name = DEFAULT") == Seq(Literal("n")))
      }
    }
  }

  test("SPARK-60029: UPDATE and MERGE set a default using NULLIF or BETWEEN") {
    // The conf pins the `With` form of NULLIF and BETWEEN.
    withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false",
        "spark.sql.catalog.cat" -> classOf[InMemoryRowLevelOperationTableCatalog].getName) {
      withTable("cat.ns.t") {
        sql("CREATE TABLE cat.ns.t (id INT, a INT DEFAULT nullif(1, 3), " +
          "b BOOLEAN DEFAULT (1 + 1) BETWEEN 1 AND 3) USING foo")
        sql("INSERT INTO cat.ns.t VALUES (1, 5, false), (2, 5, false)")
        sql("UPDATE cat.ns.t SET a = DEFAULT, b = DEFAULT WHERE id = 1")
        sql("MERGE INTO cat.ns.t AS t USING (SELECT 2 AS id) AS s ON t.id = s.id " +
          "WHEN MATCHED THEN UPDATE SET a = DEFAULT, b = DEFAULT")
        checkAnswer(spark.table("cat.ns.t"), Seq(Row(1, 1, true), Row(2, 1, true)))
      }
    }
  }

  /**
   * Analyzes, as a default read from column metadata, the expression that `build` makes over a
   * foldable integer counting its evaluations, and returns the result and the count.
   */
  private def analyzeCounting(dataType: DataType)(
      build: Expression => Expression): (Try[Expression], Int) = {
    val evaluations = new AtomicInteger()
    val field = StructField("c", dataType, metadata = new MetadataBuilder()
      .putExpression(ResolveDefaultColumns.CURRENT_DEFAULT_COLUMN_METADATA_KEY, "default",
        Some(build(CountingIntLiteral(2, evaluations))))
      .build())
    (Try(ResolveDefaultColumns.analyze(field, "INSERT")), evaluations.get)
  }

  test("SPARK-60029: a default using NULLIF or BETWEEN evaluates its input at most once") {
    // The conf pins the `With` form of NULLIF and BETWEEN, which they build when it is false.
    withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false") {
      // Each NULLIF reads the level below twice, in the comparison and as the result, and so does
      // BETWEEN. Copying the definitions instead would evaluate the counted leaf 2^11 times.
      val (nested, nestedCount) = analyzeCounting(BooleanType) { leaf =>
        val nullIfs = (3 to 12).foldLeft(leaf)((e, i) => new NullIf(e, Literal(i)))
        Between(nullIfs, Literal(1), Literal(3))
      }
      assert(nested.get == Literal(true))
      assert(nestedCount == 1)
      // A default whose comparison reads `rand()` or fails to evaluate is rejected, and the leaf
      // is evaluated once on the way.
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        Seq[Expression => Expression](
          leaf => new NullIf(leaf, Rand(Literal(0L))),
          leaf => new NullIf(leaf, Divide(Literal(1), Literal(0)))).foreach { build =>
          val (rejected, rejectedCount) = analyzeCounting(IntegerType)(build)
          checkError(
            exception = intercept[AnalysisException](rejected.get),
            condition = "INVALID_DEFAULT_VALUE.NOT_CONSTANT",
            parameters = Map("statement" -> "INSERT", "colName" -> "`c`",
              "defaultValue" -> "default"))
          assert(rejectedCount == 1)
        }
      }
      // `typeof` reads only the type of its argument, so the leaf is not evaluated.
      val (typeName, typeNameCount) =
        analyzeCounting(StringType)(leaf => TypeOf(new NullIf(leaf, Literal(3))))
      assert(typeName.get == Literal("int"))
      assert(typeNameCount == 0)
    }
  }

  test("SPARK-60029: a default using NULLIF that does not fold is rejected") {
    // The conf pins the `With` form of NULLIF, which leaves `1 / 0` in a conditional branch.
    withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false",
        "spark.sql.catalog.testcat" -> classOf[InMemoryTableCatalog].getName) {
      // DDL rejects a nondeterministic default before it is folded.
      Seq("t" -> "parquet", "testcat.ns.t" -> "foo").foreach { case (t, provider) =>
        withTable(t) {
          checkError(
            exception = intercept[AnalysisException] {
              sql(s"CREATE TABLE $t (id INT, c DOUBLE DEFAULT nullif(rand(), 0.5)) " +
                s"USING $provider")
            },
            condition = "INVALID_DEFAULT_VALUE.NON_DETERMINISTIC",
            parameters = Map("statement" -> "CREATE TABLE", "colName" -> "`c`",
              "defaultValue" -> "nullif(rand(), 0.5)"))
        }
      }
      // A default read from a catalog is checked only by `analyze`.
      val field = StructField("c", DoubleType, metadata = new MetadataBuilder()
        .putString(ResolveDefaultColumns.CURRENT_DEFAULT_COLUMN_METADATA_KEY,
          "nullif(rand(), 0.5)")
        .build())
      checkError(
        exception = intercept[AnalysisException](ResolveDefaultColumns.analyze(field, "INSERT")),
        condition = "INVALID_DEFAULT_VALUE.NOT_CONSTANT",
        parameters = Map("statement" -> "INSERT", "colName" -> "`c`",
          "defaultValue" -> "nullif(rand(), 0.5)"))
      // A `With` that fails to fold is left in place, so the default is rejected as before.
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        withTable("t") {
          checkError(
            exception = intercept[AnalysisException] {
              sql("CREATE TABLE t (id INT, c INT DEFAULT nullif(1, 1 / 0)) USING parquet")
            },
            condition = "INVALID_DEFAULT_VALUE.NOT_CONSTANT",
            parameters = Map("statement" -> "CREATE TABLE", "colName" -> "`c`",
              "defaultValue" -> "nullif(1, 1 / 0)"))
        }
      }
    }
  }

  test("SPARK-60029: BETWEEN in a default short-circuits, and NULLIF fails as 1 / 0 does") {
    // ALWAYS_INLINE_COMMON_EXPR pins the `With` form of NULLIF and BETWEEN.
    withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true") {
      // `1 / 0` is not evaluated, as in `1 >= 5 AND 1 <= 1 / 0`.
      withTable("t") {
        sql("CREATE TABLE t (id INT, b BOOLEAN DEFAULT 1 BETWEEN 5 AND 1 / 0) USING parquet")
        sql("INSERT INTO t (id) VALUES (1)")
        checkAnswer(spark.table("t"), Row(1, false))
      }
      // The division fails as `DEFAULT 1 / 0` does.
      val ddl = "CREATE TABLE t (id INT, c DOUBLE DEFAULT nullif(1, 2) / 0) USING parquet"
      val fragment = "nullif(1, 2) / 0"
      val start = ddl.indexOf(fragment)
      withTable("t") {
        checkError(
          exception = intercept[SparkArithmeticException](sql(ddl)),
          condition = "DIVIDE_BY_ZERO",
          parameters = Map("config" -> "\"spark.sql.ansi.enabled\""),
          context = ExpectedContext(fragment, start, start + fragment.length - 1))
      }
    }
  }

  test("TIMESTAMP existence defaults keep their instants in every reader session") {
    // The rows written before ALTER TABLE ADD COLUMNS read the existence defaults, which must be
    // the instants that the ALTER TABLE statement evaluated, as the rows written after it hold.
    // The second one is 01:30 PST on the fall-back day of America/Los_Angeles, whose wall clock
    // there also denotes 01:30 PDT, one hour earlier. TIMESTAMP_NTZ values have no time zone.
    val june = DateTimeUtils.instantToMicros(Instant.parse("2024-06-01T16:00:00Z"))
    val fallBack = DateTimeUtils.instantToMicros(Instant.parse("2024-11-03T09:30:00Z"))
    Seq("parquet", "orc", "json").foreach { format =>
      withTable("t") {
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
          sql(s"CREATE TABLE t(id INT) USING $format")
          sql("INSERT INTO t VALUES (1)")
          sql("ALTER TABLE t ADD COLUMNS (" +
            "ts TIMESTAMP DEFAULT TIMESTAMP '2024-06-01 09:00:00', " +
            "dst TIMESTAMP DEFAULT TIMESTAMP '2024-11-03 09:30:00Z', " +
            "ntz TIMESTAMP_NTZ DEFAULT TIMESTAMP_NTZ '2024-06-01 09:00:00')")
          sql("INSERT INTO t (id) VALUES (2)")
        }
        for {
          timeZone <- Seq("UTC", "America/Los_Angeles", "Asia/Kathmandu")
          timestampType <- Seq("TIMESTAMP_LTZ", "TIMESTAMP_NTZ")
        } {
          withSQLConf(
              SQLConf.SESSION_LOCAL_TIMEZONE.key -> timeZone,
              SQLConf.TIMESTAMP_TYPE.key -> timestampType) {
            checkAnswer(
              sql("SELECT id, unix_micros(ts), unix_micros(dst), CAST(ntz AS STRING) FROM t"),
              Seq(1, 2).map(Row(_, june, fallBack, "2024-06-01 09:00:00")))
          }
        }
      }
    }
  }
}

/** A foldable integer that counts how many times it is evaluated. */
private case class CountingIntLiteral(value: Int, evaluations: AtomicInteger)
  extends LeafExpression with CodegenFallback {
  override def dataType: DataType = IntegerType

  override def nullable: Boolean = false

  override def foldable: Boolean = true

  override def eval(input: InternalRow): Any = {
    evaluations.incrementAndGet()
    value
  }
}

/** A catalog of [[IdentityColumnGeneratingTable]]s. */
class IdentityColumnGeneratingTableCatalog extends InMemoryTableCatalog {
  // scalastyle:off argcount
  override protected def newInMemoryTable(
      name: String,
      columns: Array[ColumnV2],
      partitioning: Array[Transform],
      properties: util.Map[String, String],
      constraints: Array[Constraint],
      distribution: Distribution,
      ordering: Array[SortOrder],
      requiredNumPartitions: Option[Int],
      advisoryPartitionSize: Option[Long],
      distributionStrictlyRequired: Boolean,
      numRowsPerSplit: Int,
      id: String,
      schemaAlignmentConfig: SchemaAlignmentConfig): InMemoryBaseTable = {
    // scalastyle:on argcount
    new IdentityColumnGeneratingTable(name, columns, partitioning, properties)
  }
}

/**
 * A table that handles identity columns as a connector that generates their values on write
 * does. It accepts a write of any schema and aligns it with the table columns: by name when all
 * the written columns are table columns, and by position otherwise. It rejects a write that
 * provides an identity column that does not allow explicit inserts, and generates the values of
 * the identity columns that a write does not provide.
 */
class IdentityColumnGeneratingTable(
    name: String,
    tableColumns: Array[ColumnV2],
    partitioning: Array[Transform],
    properties: util.Map[String, String])
  extends InMemoryTable(name, tableColumns, partitioning, properties) {

  private var writeSchema: StructType = _
  private val nextIdentityValues = mutable.Map.empty[String, Long]

  override def capabilities(): util.Set[TableCapability] =
    (super.capabilities().asScala.toSet + TableCapability.ACCEPT_ANY_SCHEMA).asJava

  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = {
    writeSchema = info.schema()
    columns().foreach { col =>
      val identity = col.identityColumnSpec()
      if (identity != null && !identity.isAllowExplicitInsert && writePosition(col).isDefined) {
        throw new IllegalArgumentException(
          s"Providing values for GENERATED ALWAYS AS IDENTITY column ${col.name} is not supported")
      }
    }
    // The table stores rows of its own columns, which `withData` makes from the written rows.
    super.newWriteBuilder(LogicalWriteInfoImpl(info.queryId, schema(), info.options))
  }

  /** The position of `col` in the written rows, if the write provides it. */
  private def writePosition(col: ColumnV2): Option[Int] = {
    if (writeSchema.fieldNames.forall(name => columns().exists(_.name == name))) {
      writeSchema.getFieldIndex(col.name)
    } else {
      Some(columns().indexWhere(_.name == col.name)).filter(_ < writeSchema.length)
    }
  }

  /** The row of the table columns for the written `row`, with `omitted(col)` where it has none. */
  private def tableRow(row: InternalRow)(omitted: ColumnV2 => Any): InternalRow =
    InternalRow.fromSeq(columns().toSeq.map { col =>
      writePosition(col).map(i => row.get(i, writeSchema(i).dataType)).getOrElse(omitted(col))
    })

  // A dynamic partition overwrite takes the partition keys of the written rows from this method.
  override protected def getKey(row: InternalRow): Seq[Any] =
    getKey(tableRow(row)(_ => null), schema())

  override def withData(data: Array[BufferedRows]): InMemoryTable = {
    val tableRows = data.map { written =>
      val rows = new BufferedRows(written.key, written.schema)
      written.rows.foreach { row =>
        rows.withRow(tableRow(row) { col =>
          val identity = col.identityColumnSpec()
          if (identity == null) {
            null
          } else {
            val value = nextIdentityValues.getOrElse(col.name, identity.getStart)
            nextIdentityValues(col.name) = value + identity.getStep
            value
          }
        })
      }
      rows
    }
    super.withData(tableRows)
  }
}
