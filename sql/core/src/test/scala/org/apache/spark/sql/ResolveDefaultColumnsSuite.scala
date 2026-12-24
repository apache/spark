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
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

import scala.jdk.CollectionConverters._
import scala.util.Try

import org.apache.spark.{SparkArithmeticException, SparkRuntimeException}
import org.apache.spark.sql.catalyst.{CurrentUserContext, InternalRow, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis.TableOutputResolver
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Between, Divide, Expression, LeafExpression, Literal, NullIf, Rand, TypeOf}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.plans.logical.LocalRelation
import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, DateTimeUtils, ResolveDefaultColumns}
import org.apache.spark.sql.connector.catalog.{CatalogV2Util, Identifier, InMemoryRowLevelOperationTableCatalog, InMemoryTableCatalog, Table}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{BooleanType, DataType, DoubleType, IntegerType, MetadataBuilder, StringType, StructField, StructType}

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

  // The legacy config that folds current_catalog(), current_schema() and current_path() in a
  // default with the default catalog and its default namespace.
  private val legacyIgnoreCurrentContextKey =
    "spark.sql.legacy.defaultColumn.ignoreCurrentCatalogAndNamespace"

  /** The EXISTS_DEFAULT metadata of `column` of the session catalog table `table`. */
  private def existsDefault(table: TableIdentifier, column: String): String = {
    spark.sessionState.catalog.getTableMetadata(table).schema(column).metadata
      .getString(ResolveDefaultColumns.EXISTS_DEFAULT_COLUMN_METADATA_KEY)
  }

  test("a current_schema() default takes the schema of the session that inserts the row") {
    withDatabase("s1") {
      sql("CREATE DATABASE s1")
      sql("CREATE TABLE s1.t (i INT, sch STRING DEFAULT current_schema()) USING parquet")
      sql("USE s1")
      sql("INSERT INTO t (i) VALUES (1)")
      checkAnswer(sql("SELECT i, sch FROM s1.t"), Row(1, "s1"))
    }
  }

  test("current_schema() and current_database() defaults of a v1 table on each INSERT form") {
    withDatabase("s1", "s2") {
      sql("CREATE DATABASE s1")
      sql("CREATE DATABASE s2")
      sql("CREATE TABLE s1.t (i INT, sch STRING DEFAULT current_schema(), " +
        "db STRING DEFAULT current_database()) USING parquet")
      sql("USE s1")
      // The columns that an INSERT with a column list omits, from VALUES and from a query.
      sql("INSERT INTO t (i) VALUES (1)")
      sql("INSERT INTO t (i) SELECT 2")
      // An explicit DEFAULT, in VALUES and in a query. A v1 table rejects a by-position INSERT
      // of fewer columns than it has, see "column with default value defined".
      sql("INSERT INTO t VALUES (3, DEFAULT, DEFAULT)")
      sql("INSERT INTO t SELECT 4, DEFAULT, DEFAULT")
      // The schema of the session counts, not the schema of the table.
      sql("USE s2")
      sql("INSERT INTO s1.t (i) VALUES (5)")
      sql("INSERT INTO s1.t VALUES (6, DEFAULT, DEFAULT)")
      checkAnswer(sql("SELECT i, sch, db FROM s1.t"),
        (1 to 4).map(Row(_, "s1", "s1")) ++ (5 to 6).map(Row(_, "s2", "s2")))
    }
  }

  test("current-like defaults of a v1 table take the current catalog of the session") {
    withSQLConf("spark.sql.catalog.testcat" -> classOf[InMemoryTableCatalog].getName) {
      withDatabase("s1") {
        sql("CREATE DATABASE s1")
        sql("CREATE TABLE s1.t (i INT, cat STRING DEFAULT current_catalog(), " +
          "sch STRING DEFAULT current_schema()) USING parquet")
        sql("CREATE NAMESPACE IF NOT EXISTS testcat.ns")
        withCurrentCatalogAndNamespace {
          sql("USE testcat.ns")
          sql("INSERT INTO spark_catalog.s1.t (i) VALUES (1)")
          sql("INSERT INTO spark_catalog.s1.t VALUES (2, DEFAULT, DEFAULT)")
        }
        checkAnswer(sql("SELECT i, cat, sch FROM s1.t"),
          Seq(Row(1, "testcat", "ns"), Row(2, "testcat", "ns")))
      }
    }
  }

  test("a current_path() default takes the path of the session that applies it") {
    withDatabase("s1") {
      sql("CREATE DATABASE s1")
      sql("CREATE TABLE s1.t (i INT, p STRING DEFAULT current_path()) USING parquet")
      sql("USE s1")
      val sessionPath = sql("SELECT current_path()").head().getString(0)
      assert(sessionPath.contains("spark_catalog.s1"))
      sql("INSERT INTO t (i) VALUES (1)")
      withSQLConf(SQLConf.PATH_ENABLED.key -> "true") {
        sql("SET PATH = spark_catalog.s1, system.builtin")
        try {
          val setPath = sql("SELECT current_path()").head().getString(0)
          assert(setPath == "spark_catalog.s1,system.builtin")
          sql("INSERT INTO spark_catalog.s1.t (i) VALUES (2)")
          sql("INSERT INTO spark_catalog.s1.t VALUES (3, DEFAULT)")
          checkAnswer(sql("SELECT i, p FROM spark_catalog.s1.t"),
            Seq(Row(1, sessionPath), Row(2, setPath), Row(3, setPath)))
        } finally {
          sql("SET PATH = DEFAULT_PATH")
        }
      }
    }
  }

  test("current-like defaults of a v2 table on each INSERT form") {
    // The conf lets INSERT WITH SCHEMA EVOLUTION fill the trailing columns of a by-position
    // INSERT of fewer columns than the table has.
    withSQLConf("spark.sql.catalog.testcat" -> classOf[InMemoryTableCatalog].getName,
        SQLConf.INSERT_INTO_NESTED_TYPE_COERCION_ENABLED.key -> "true") {
      withTable("testcat.ns.t") {
        sql("CREATE TABLE testcat.ns.t (i INT, cat STRING DEFAULT current_catalog(), " +
          "sch STRING DEFAULT current_schema()) USING foo")
        withCurrentCatalogAndNamespace {
          sql("USE testcat.ns")
          sql("INSERT INTO t (i) VALUES (1)")
          sql("INSERT INTO t (i) SELECT 2")
          sql("INSERT INTO t VALUES (3, DEFAULT, DEFAULT)")
          sql("INSERT INTO t SELECT 4, DEFAULT, DEFAULT")
          sql("INSERT WITH SCHEMA EVOLUTION INTO t VALUES (5)")
          sql("INSERT WITH SCHEMA EVOLUTION INTO t SELECT 6")
        }
        checkAnswer(spark.table("testcat.ns.t"), (1 to 6).map(Row(_, "testcat", "ns")))
      }
    }
  }

  test("UPDATE and MERGE apply current-like defaults with the session's catalog and namespace") {
    withSQLConf(
        "spark.sql.catalog.cat" -> classOf[InMemoryRowLevelOperationTableCatalog].getName) {
      withTable("cat.ns.t") {
        sql("CREATE TABLE cat.ns.t (i INT, cur_cat STRING DEFAULT current_catalog(), " +
          "cur_sch STRING DEFAULT current_schema()) USING foo")
        sql("INSERT INTO cat.ns.t VALUES (1, 'x', 'y'), (2, 'x', 'y')")
        withCurrentCatalogAndNamespace {
          sql("USE cat.ns")
          sql("UPDATE t SET cur_cat = DEFAULT, cur_sch = DEFAULT WHERE i = 1")
          sql("MERGE INTO t USING (SELECT 2 AS i) AS s ON t.i = s.i " +
            "WHEN MATCHED THEN UPDATE SET cur_cat = DEFAULT, cur_sch = DEFAULT")
          sql("MERGE INTO t USING (SELECT 3 AS i) AS s ON t.i = s.i " +
            "WHEN NOT MATCHED THEN INSERT (i) VALUES (s.i)")
          sql("MERGE INTO t USING (SELECT 4 AS i) AS s ON t.i = s.i " +
            "WHEN NOT MATCHED THEN INSERT (i, cur_cat, cur_sch) VALUES (s.i, DEFAULT, DEFAULT)")
        }
        checkAnswer(spark.table("cat.ns.t"), (1 to 4).map(Row(_, "cat", "ns")))
      }
    }
  }

  test("SET VAR = DEFAULT evaluates a current_schema() default in the schema of the session") {
    withDatabase("s1") {
      sql("CREATE DATABASE s1")
      withSessionVariable("v", "w") {
        // DECLARE evaluates its default in the statement, as any expression of a query.
        sql("DECLARE VARIABLE v STRING DEFAULT current_schema()")
        checkAnswer(sql("SELECT v"), Row("default"))
        sql("USE s1")
        sql("DECLARE VARIABLE w STRING DEFAULT current_schema()")
        checkAnswer(sql("SELECT w"), Row("s1"))
        sql("SET VAR v = DEFAULT")
        checkAnswer(sql("SELECT v"), Row("s1"))
      }
    }
  }

  test("a v1 existence default of current_schema() is the schema of the DDL session") {
    withDatabase("s1") {
      sql("CREATE DATABASE s1")
      sql("CREATE TABLE s1.t2 (i INT) USING parquet")
      sql("INSERT INTO s1.t2 VALUES (1)")
      sql("USE s1")
      sql("CREATE TABLE t (i INT, sch STRING DEFAULT current_schema()) USING parquet")
      sql("ALTER TABLE t2 ADD COLUMNS (sch STRING DEFAULT current_schema())")
      sql("USE default")
      assert(existsDefault(TableIdentifier("t", Some("s1")), "sch") == "'s1'")
      assert(existsDefault(TableIdentifier("t2", Some("s1")), "sch") == "'s1'")
      // The row written before ADD COLUMNS reads the existence default in any session.
      checkAnswer(sql("SELECT i, sch FROM s1.t2"), Row(1, "s1"))
    }
  }

  test("a v2 existence default of current_schema() is the namespace of the DDL session") {
    withSQLConf("spark.sql.catalog.testcat" -> classOf[InMemoryTableCatalog].getName) {
      withTable("testcat.ns.t2") {
        sql("CREATE TABLE testcat.ns.t2 (i INT) USING foo")
        sql("INSERT INTO testcat.ns.t2 VALUES (1)")
        withCurrentCatalogAndNamespace {
          sql("USE testcat.ns")
          sql("ALTER TABLE t2 ADD COLUMNS (cat STRING DEFAULT current_catalog(), " +
            "sch STRING DEFAULT current_schema())")
        }
        checkAnswer(spark.table("testcat.ns.t2"), Row(1, "testcat", "ns"))
      }
    }
  }

  test("an existence default that is not folded yet reads the built-in context in any session") {
    // A catalog may store an existence default that is not folded yet. Every reader, in a task or
    // in the analysis of a statement after any USE, must read the same value from it.
    val field = StructField("sch", StringType, metadata = new MetadataBuilder()
      .putString(ResolveDefaultColumns.CURRENT_DEFAULT_COLUMN_METADATA_KEY, "current_schema()")
      .putString(ResolveDefaultColumns.EXISTS_DEFAULT_COLUMN_METADATA_KEY, "current_schema()")
      .build())
    // What the analysis of a statement reads: the existence default that `Table.columns` of a V1
    // table computes, the existence default of the field, and its current default.
    val probed = new ConcurrentLinkedQueue[(String, String, Expression)]()
    withSQLConf(
        "spark.sql.catalog.probecat" -> classOf[ExistenceDefaultProbeCatalog].getName) {
      withDatabase("s1") {
        sql("CREATE DATABASE s1")
        sql("USE s1")
        // A task reads it outside of any analysis.
        assert(ResolveDefaultColumns.getExistenceDefaultValue(field).toString == "default")
        withTable("probecat.ns.t") {
          sql("CREATE TABLE probecat.ns.t (i INT) USING foo")
          ExistenceDefaultProbeCatalog.probe.set { () =>
            val column = CatalogV2Util.structTypeToV2Columns(StructType(Seq(field))).head
            probed.add((column.defaultValue().getValue.value().toString,
              ResolveDefaultColumns.getExistenceDefaultValue(field).toString,
              ResolveDefaultColumns.analyze(field, "INSERT")))
          }
          try {
            sql("SELECT * FROM probecat.ns.t").collect()
          } finally {
            ExistenceDefaultProbeCatalog.probe.set(() => ())
          }
        }
      }
    }
    // The analyzer of the session loaded the table, where the current default is evaluated in the
    // session. Tables are also loaded outside of it, for example to refresh them after the
    // analysis, where no session context applies.
    assert(probed.asScala.exists(_._3 == Literal("s1")))
    probed.asScala.foreach { case (columnsExistsDefault, existsDefault, _) =>
      assert(columnsExistsDefault == "default")
      assert(existsDefault == "default")
    }
  }

  test("a current_user() default reads the same user as SELECT current_user()") {
    val testUser = "default_column_test_user"
    withTable("t") {
      sql("CREATE TABLE t (i INT, u STRING DEFAULT current_user()) USING parquet")
      sql("INSERT INTO t (i) VALUES (1)")
      val user = sql("SELECT current_user()").head().getString(0)
      val previous = CurrentUserContext.CURRENT_USER.get()
      CurrentUserContext.CURRENT_USER.set(testUser)
      try {
        assert(sql("SELECT current_user()").head().getString(0) == testUser)
        sql("INSERT INTO t (i) VALUES (2)")
        sql("INSERT INTO t VALUES (3, DEFAULT)")
      } finally {
        CurrentUserContext.CURRENT_USER.set(previous)
      }
      checkAnswer(spark.table("t"), Seq(Row(1, user), Row(2, testUser), Row(3, testUser)))
    }
  }

  test("with the legacy config, current-like defaults ignore the current catalog and namespace") {
    withSQLConf(legacyIgnoreCurrentContextKey -> "true",
        "spark.sql.catalog.testcat" -> classOf[InMemoryTableCatalog].getName) {
      withDatabase("s1") {
        sql("CREATE DATABASE s1")
        sql("CREATE TABLE s1.t (i INT, cat STRING DEFAULT current_catalog(), " +
          "sch STRING DEFAULT current_schema()) USING parquet")
        sql("CREATE TABLE s1.t2 (i INT) USING parquet")
        sql("INSERT INTO s1.t2 VALUES (1)")
        withTable("testcat.ns.t") {
          sql("CREATE TABLE testcat.ns.t (i INT, cat STRING DEFAULT current_catalog(), " +
            "sch STRING DEFAULT current_schema()) USING foo")
          withCurrentCatalogAndNamespace {
            sql("USE s1")
            sql("INSERT INTO t (i) VALUES (1)")
            sql("CREATE TABLE t3 (i INT, sch STRING DEFAULT current_schema()) USING parquet")
            sql("ALTER TABLE t2 ADD COLUMNS (sch STRING DEFAULT current_schema())")
            sql("USE testcat.ns")
            sql("INSERT INTO t (i) VALUES (1)")
          }
          checkAnswer(spark.table("testcat.ns.t"), Row(1, "spark_catalog", "default"))
        }
        checkAnswer(sql("SELECT i, cat, sch FROM s1.t"), Row(1, "spark_catalog", "default"))
        assert(existsDefault(TableIdentifier("t3", Some("s1")), "sch") == "'default'")
        assert(existsDefault(TableIdentifier("t2", Some("s1")), "sch") == "'default'")
        checkAnswer(sql("SELECT i, sch FROM s1.t2"), Row(1, "default"))
      }
    }
  }

  // The configs that keep CHAR and VARCHAR as types. A default is then coerced to the CHAR or
  // VARCHAR type of its column or variable, and one too long for it is of a wrong type.
  private val charVarcharAsTypesKeys = Seq(
    "spark.sql.preserveCharVarcharTypeInfo", "spark.sql.charVarchar.standardSemantics.enabled")

  /** Checks that `f` fails as the current_schema() default of `name` is too long for its type. */
  private def checkDefaultTooLongForType(name: String, dataType: String)(f: => Unit): Unit = {
    checkError(
      exception = intercept[AnalysisException](f),
      condition = "INVALID_DEFAULT_VALUE.DATA_TYPE",
      parameters = Map(
        "statement" -> "INSERT",
        "colName" -> s"`$name`",
        "defaultValue" -> "current_schema()",
        "expectedType" -> ("\"" + dataType + "\""),
        "actualType" -> "\"STRING\""))
  }

  test("an INSERT of a current_schema() default too long for its CHAR or VARCHAR column fails") {
    withDatabase("analytics_prod", "s1") {
      sql("CREATE DATABASE analytics_prod")
      sql("CREATE DATABASE s1")
      withTable("default.t", "default.tc") {
        sql("CREATE TABLE default.t (i INT, sch VARCHAR(10) DEFAULT current_schema()) " +
          "USING parquet")
        sql("CREATE TABLE default.tc (i INT, sch CHAR(10) DEFAULT current_schema()) USING parquet")
        withCurrentCatalogAndNamespace {
          // The value of the defaults, 'analytics_prod', has 14 characters.
          sql("USE analytics_prod")
          val inserts = Seq("default.t" -> "VARCHAR(10)", "default.tc" -> "CHAR(10)").flatMap {
            case (t, dataType) =>
              Seq(s"INSERT INTO $t (i) VALUES (1)", s"INSERT INTO $t VALUES (1, DEFAULT)")
                .map(_ -> dataType)
          }
          inserts.foreach { case (insert, _) =>
            withClue(insert) {
              checkError(
                exception = intercept[SparkRuntimeException](sql(insert)),
                condition = "EXCEED_LIMIT_LENGTH",
                parameters = Map("limit" -> "10"))
            }
          }
          charVarcharAsTypesKeys.foreach { key =>
            withSQLConf(key -> "true") {
              inserts.foreach { case (insert, dataType) =>
                withClue(s"$key: $insert") {
                  checkDefaultTooLongForType("sch", dataType)(sql(insert))
                }
              }
            }
          }
          withSQLConf(legacyIgnoreCurrentContextKey -> "true") {
            sql("INSERT INTO default.t (i) VALUES (2)")
            sql("INSERT INTO default.tc (i) VALUES (2)")
          }
          sql("USE s1")
          sql("INSERT INTO default.t (i) VALUES (3)")
          sql("INSERT INTO default.tc (i) VALUES (3)")
        }
        checkAnswer(spark.table("default.t"), Seq(Row(2, "default"), Row(3, "s1")))
        checkAnswer(spark.table("default.tc"), Seq(Row(2, "default   "), Row(3, "s1        ")))
      }
    }
  }

  test("a by-name DataFrame write of a current_schema() default too long for its CHAR or " +
      "VARCHAR column fails") {
    import testImplicits._
    withSQLConf("spark.sql.catalog.testcat" -> classOf[InMemoryTableCatalog].getName) {
      withNamespace("testcat.analytics_prod") {
        // The tables are in the empty namespace, where the source of `save` finds them.
        val tables = Seq("testcat.t" -> "VARCHAR(10)", "testcat.tc" -> "CHAR(10)")
        withTable(tables.map(_._1): _*) {
          tables.foreach { case (t, dataType) =>
            sql(s"CREATE TABLE $t (i INT, sch $dataType DEFAULT current_schema()) USING foo " +
              "PARTITIONED BY (i)")
          }
          sql("CREATE NAMESPACE IF NOT EXISTS testcat.ns")
          sql("CREATE NAMESPACE testcat.analytics_prod")
          // The by-name writes of a row `i` without the column `sch`. The overwrites replace the
          // rows of that `i`, so each write keeps the rows of the others.
          def data(i: Int): DataFrame = Seq(i).toDF("i")
          val source = classOf[connector.CatalogSupportingInMemoryTableProvider].getName
          val writes = Seq[(String, (String, Int) => Unit)](
            "writeTo.append" -> ((t, i) => data(i).writeTo(t).append()),
            "writeTo.overwrite" -> ((t, i) => data(i).writeTo(t).overwrite($"i" === i)),
            "writeTo.overwritePartitions" -> ((t, i) => data(i).writeTo(t).overwritePartitions()),
            "write.saveAsTable" -> ((t, i) => data(i).write.mode("append").saveAsTable(t)),
            "write.save" -> ((t, i) => data(i).write.format(source).option("catalog", "testcat")
              .option("name", t.stripPrefix("testcat.")).mode("append").save()))
          withCurrentCatalogAndNamespace {
            // The value of the defaults, 'analytics_prod', has 14 characters.
            sql("USE testcat.analytics_prod")
            for ((t, dataType) <- tables; (name, write) <- writes) {
              withClue(s"$name: $t") {
                checkError(
                  exception = intercept[SparkRuntimeException](write(t, 0)),
                  condition = "EXCEED_LIMIT_LENGTH",
                  parameters = Map("limit" -> "10"))
              }
              charVarcharAsTypesKeys.foreach { key =>
                withSQLConf(key -> "true") {
                  withClue(s"$key, $name: $t") {
                    checkDefaultTooLongForType("sch", dataType)(write(t, 0))
                  }
                }
              }
            }
            withSQLConf(legacyIgnoreCurrentContextKey -> "true") {
              for ((t, _) <- tables; ((_, write), i) <- writes.zipWithIndex) write(t, 1 + i)
            }
            sql("USE testcat.ns")
            for ((t, _) <- tables; ((_, write), i) <- writes.zipWithIndex) write(t, 11 + i)
          }
          checkAnswer(spark.table("testcat.t"),
            (1 to 5).map(Row(_, "default")) ++ (11 to 15).map(Row(_, "ns")))
          checkAnswer(spark.table("testcat.tc"),
            (1 to 5).map(Row(_, "default   ")) ++ (11 to 15).map(Row(_, "ns        ")))
        }
      }
    }
  }

  test("UPDATE and MERGE that set a CHAR or VARCHAR column to a too long current_schema() " +
      "default fail") {
    withSQLConf(
        "spark.sql.catalog.cat" -> classOf[InMemoryRowLevelOperationTableCatalog].getName) {
      withNamespace("cat.analytics_prod") {
        withTable("cat.ns.t") {
          sql("CREATE TABLE cat.ns.t (i INT, v VARCHAR(10) DEFAULT current_schema(), " +
            "c CHAR(10) DEFAULT current_schema()) USING foo")
          sql("INSERT INTO cat.ns.t VALUES (1, 'x', 'x')")
          sql("CREATE NAMESPACE cat.analytics_prod")
          withCurrentCatalogAndNamespace {
            sql("USE cat.analytics_prod")
            Seq("v" -> "c", "c" -> "v").foreach { case (col, other) =>
              val statements = Seq(
                s"UPDATE cat.ns.t SET $col = DEFAULT",
                "MERGE INTO cat.ns.t AS t USING (SELECT 1 AS i) AS s ON t.i = s.i " +
                  s"WHEN MATCHED THEN UPDATE SET $col = DEFAULT",
                "MERGE INTO cat.ns.t AS t USING (SELECT 10 AS i) AS s ON t.i = s.i " +
                  s"WHEN NOT MATCHED THEN INSERT (i, $col, $other) VALUES (s.i, DEFAULT, 'x')")
              statements.foreach { statement =>
                withClue(statement) {
                  checkError(
                    exception = intercept[SparkRuntimeException](sql(statement)),
                    condition = "EXCEED_LIMIT_LENGTH",
                    parameters = Map("limit" -> "10"))
                }
              }
              val dataType = if (col == "v") "VARCHAR(10)" else "CHAR(10)"
              charVarcharAsTypesKeys.foreach { key =>
                withSQLConf(key -> "true") {
                  statements.foreach { statement =>
                    withClue(s"$key: $statement") {
                      checkDefaultTooLongForType(col, dataType)(sql(statement))
                    }
                  }
                }
              }
            }
          }
          checkAnswer(spark.table("cat.ns.t"), Row(1, "x", "x         "))
        }
      }
    }
  }

  test("SET VAR = DEFAULT of a current_schema() default too long for its CHAR or VARCHAR " +
      "variable fails") {
    withDatabase("analytics_prod", "s1") {
      sql("CREATE DATABASE analytics_prod")
      sql("CREATE DATABASE s1")
      withSessionVariable("vv", "vc") {
        withCurrentCatalogAndNamespace {
          // DECLARE evaluates the defaults in the schema `default`, where they fit.
          sql("DECLARE VARIABLE vv VARCHAR(10) DEFAULT current_schema()")
          sql("DECLARE VARIABLE vc CHAR(10) DEFAULT current_schema()")
          sql("SET VAR vv = 'x'")
          sql("SET VAR vc = 'x'")
          // A row with a CHAR or VARCHAR value cannot be collected, so the values are cast.
          val values = "SELECT CAST(vv AS STRING), CAST(vc AS STRING)"
          // The value of the defaults, 'analytics_prod', has 14 characters.
          sql("USE analytics_prod")
          Seq("SET VAR vv = DEFAULT", "SET VAR vc = DEFAULT").foreach { set =>
            withClue(set) {
              checkError(
                exception = intercept[SparkRuntimeException](sql(set)),
                condition = "EXCEED_LIMIT_LENGTH",
                parameters = Map("limit" -> "10"))
            }
          }
          charVarcharAsTypesKeys.foreach { key =>
            withSQLConf(key -> "true") {
              Seq("vv" -> "VARCHAR(10)", "vc" -> "CHAR(10)").foreach { case (v, dataType) =>
                withClue(s"$key: SET VAR $v = DEFAULT") {
                  checkDefaultTooLongForType(v, dataType)(sql(s"SET VAR $v = DEFAULT"))
                }
              }
            }
          }
          checkAnswer(sql(values), Row("x", "x         "))
          withSQLConf(legacyIgnoreCurrentContextKey -> "true") {
            sql("SET VAR vv = DEFAULT")
            sql("SET VAR vc = DEFAULT")
          }
          checkAnswer(sql(values), Row("default", "default   "))
          sql("USE s1")
          sql("SET VAR vv = DEFAULT")
          sql("SET VAR vc = DEFAULT")
          checkAnswer(sql(values), Row("s1", "s1        "))
        }
      }
    }
  }

  // The legacy config that lets a MERGE INSERT store the default of a CHAR or VARCHAR column that
  // it omits without the length check.
  private val skipMergeInsertLengthCheckKey =
    "spark.sql.legacy.defaultColumn.skipMergeInsertLengthCheck"

  test("a MERGE INSERT that omits a CHAR or VARCHAR column checks the length of its default") {
    withSQLConf(
        "spark.sql.catalog.cat" -> classOf[InMemoryRowLevelOperationTableCatalog].getName) {
      // A group-based and a delta-based table. A MERGE with only a WHEN NOT MATCHED action is
      // planned as an insert-only merge, one with a WHEN MATCHED action too replaces groups or
      // writes deltas.
      Seq("", "TBLPROPERTIES ('supports-deltas' = 'true')").foreach { properties =>
        withClue(s"properties: '$properties'") {
          withNamespace("cat.analytics_prod") {
            withTable("cat.ns.t") {
              sql("CREATE TABLE cat.ns.t (pk INT NOT NULL, " +
                "v VARCHAR(10) DEFAULT current_schema(), c CHAR(10) DEFAULT current_schema(), " +
                s"n VARCHAR(10)) USING foo $properties")
              sql("CREATE NAMESPACE cat.analytics_prod")
              def merge(pk: Int, insert: String, withMatched: Boolean = false): Unit = {
                val matched = if (withMatched) "WHEN MATCHED THEN UPDATE SET n = 'm' " else ""
                sql(s"MERGE INTO cat.ns.t AS t USING (SELECT $pk AS pk) AS s ON t.pk = s.pk " +
                  s"${matched}WHEN NOT MATCHED THEN INSERT $insert")
              }
              withCurrentCatalogAndNamespace {
                // The defaults fit in the namespace `ns`. A column without a default is NULL.
                sql("USE cat.ns")
                merge(1, "(pk) VALUES (s.pk)")
                merge(2, "(pk) VALUES (s.pk)", withMatched = true)
                // The defaults have 14 characters in the namespace `analytics_prod`.
                sql("USE cat.analytics_prod")
                Seq("(pk, c) VALUES (s.pk, 'x')", "(pk, v) VALUES (s.pk, 'x')").foreach { insert =>
                  Seq(false, true).foreach { withMatched =>
                    withClue(s"INSERT $insert, with a WHEN MATCHED action: $withMatched") {
                      checkError(
                        exception = intercept[SparkRuntimeException] {
                          merge(3, insert, withMatched)
                        },
                        condition = "EXCEED_LIMIT_LENGTH",
                        parameters = Map("limit" -> "10"))
                    }
                  }
                }
                // When CHAR and VARCHAR stay types, the default is of a wrong type, with or without
                // the length check.
                val omitted = Seq(
                  ("v", "VARCHAR(10)", "(pk, c) VALUES (s.pk, 'x')"),
                  ("c", "CHAR(10)", "(pk, v) VALUES (s.pk, 'x')"))
                charVarcharAsTypesKeys.foreach { key =>
                  Seq("false", "true").foreach { skip =>
                    withSQLConf(key -> "true", skipMergeInsertLengthCheckKey -> skip) {
                      omitted.foreach { case (col, dataType, insert) =>
                        Seq(false, true).foreach { withMatched =>
                          withClue(s"$key, skip the check: $skip, INSERT $insert, " +
                              s"with a WHEN MATCHED action: $withMatched") {
                            checkDefaultTooLongForType(col, dataType) {
                              merge(3, insert, withMatched)
                            }
                          }
                        }
                      }
                    }
                  }
                }
                withSQLConf(skipMergeInsertLengthCheckKey -> "true") {
                  merge(4, "(pk) VALUES (s.pk)")
                }
                // A session that treats CHAR and VARCHAR as STRING neither checks nor pads the
                // default, as for an INSERT that omits the column. Nor does it pad a CHAR value
                // that it reads.
                withSQLConf("spark.sql.legacy.charVarcharAsString" -> "true") {
                  sql("USE cat.ns")
                  merge(5, "(pk) VALUES (s.pk)")
                  sql("USE cat.analytics_prod")
                  merge(6, "(pk) VALUES (s.pk)")
                  checkAnswer(spark.table("cat.ns.t").where("pk >= 5"), Seq(
                    Row(5, "ns", "ns", null),
                    Row(6, "analytics_prod", "analytics_prod", null)))
                }
              }
              checkAnswer(spark.table("cat.ns.t"), Seq(
                Row(1, "ns", "ns        ", null),
                Row(2, "ns", "ns        ", null),
                Row(4, "analytics_prod", "analytics_prod", null),
                Row(5, "ns", "ns        ", null),
                Row(6, "analytics_prod", "analytics_prod", null)))
            }
          }
        }
      }
    }
  }

  test("restoring the previous MERGE INSERT fill of a current-like default takes both legacy " +
      "configs") {
    withSQLConf(
        "spark.sql.catalog.cat" -> classOf[InMemoryRowLevelOperationTableCatalog].getName) {
      // A group-based and a delta-based table, see the test above.
      Seq("", "TBLPROPERTIES ('supports-deltas' = 'true')").foreach { properties =>
        withClue(s"properties: '$properties'") {
          withNamespace("cat.analytics_prod") {
            withTable("cat.ns.t") {
              sql("CREATE TABLE cat.ns.t (pk INT NOT NULL, c VARCHAR(10) DEFAULT " +
                "current_catalog(), s VARCHAR(10) DEFAULT current_schema()) " +
                s"USING foo $properties")
              sql("CREATE NAMESPACE cat.analytics_prod")
              def merge(pk: Int, withMatched: Boolean): Unit = {
                val matched = if (withMatched) "WHEN MATCHED THEN UPDATE SET c = 'm' " else ""
                sql(s"MERGE INTO cat.ns.t AS t USING (SELECT $pk AS pk) AS s ON t.pk = s.pk " +
                  s"${matched}WHEN NOT MATCHED THEN INSERT (pk) VALUES (s.pk)")
              }
              withCurrentCatalogAndNamespace {
                // The session gives the defaults 'cat', which fits, and 'analytics_prod', which
                // has 14 characters. The built-in context gives them 'spark_catalog', which has
                // 13 characters, and 'default', which fits.
                sql("USE cat.analytics_prod")
                Seq(false, true).foreach { withMatched =>
                  val base = if (withMatched) 10 else 0
                  withClue(s"with a WHEN MATCHED action: $withMatched") {
                    // Without a legacy config, the value of `s` is too long. With only the config
                    // that ignores the current catalog and namespace, the value of `c` is too long.
                    Seq(Seq.empty, Seq(legacyIgnoreCurrentContextKey -> "true")).foreach { confs =>
                      withClue(s"configs: $confs") {
                        withSQLConf(confs: _*) {
                          checkError(
                            exception = intercept[SparkRuntimeException] {
                              merge(base + 1, withMatched)
                            },
                            condition = "EXCEED_LIMIT_LENGTH",
                            parameters = Map("limit" -> "10"))
                        }
                      }
                    }
                    // Without the length check, the session values are stored unchecked.
                    withSQLConf(skipMergeInsertLengthCheckKey -> "true") {
                      merge(base + 2, withMatched)
                    }
                    // With both configs, the MERGE stores the built-in values unchecked, as it did
                    // before the session values and the length check.
                    withSQLConf(skipMergeInsertLengthCheckKey -> "true",
                        legacyIgnoreCurrentContextKey -> "true") {
                      merge(base + 3, withMatched)
                    }
                  }
                }
              }
              checkAnswer(spark.table("cat.ns.t"), Seq(0, 10).flatMap { base =>
                Seq(
                  Row(base + 2, "cat", "analytics_prod"),
                  Row(base + 3, "spark_catalog", "default"))
              })
            }
          }
        }
      }
    }
  }
}

/**
 * An [[InMemoryTableCatalog]] that runs `probe` on each `loadTable(ident)` call, inside an analysis
 * or not. A load with write privileges or with time travel does not run it.
 */
class ExistenceDefaultProbeCatalog extends InMemoryTableCatalog {
  override def loadTable(ident: Identifier): Table = {
    ExistenceDefaultProbeCatalog.probe.get().apply()
    super.loadTable(ident)
  }
}

object ExistenceDefaultProbeCatalog {
  val probe = new AtomicReference[() => Unit](() => ())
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
