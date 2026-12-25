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
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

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

  // Folds current_catalog(), current_schema() and current_path() in the built-in context.
  private val ignoreContextKey = "spark.sql.legacy.defaultColumn.ignoreCurrentCatalogAndNamespace"

  test("current-like defaults and existence defaults read the context of the session that " +
      "writes or folds them") {
    // The conf lets INSERT WITH SCHEMA EVOLUTION fill the trailing columns of a by-position INSERT.
    withSQLConf(SQLConf.INSERT_INTO_NESTED_TYPE_COERCION_ENABLED.key -> "true",
        "spark.sql.catalog.testcat" -> classOf[InMemoryTableCatalog].getName,
        "spark.sql.catalog.cat" -> classOf[InMemoryRowLevelOperationTableCatalog].getName,
        "spark.sql.catalog.probecat" -> classOf[ExistenceDefaultProbeCatalog].getName) {
      val defaults = Seq("cat" -> "current_catalog()", "sch" -> "current_schema()",
        "db" -> "current_database()", "p" -> "current_path()", "u" -> "current_user()")
      def list(f: ((String, String)) => String): String = defaults.map(f).mkString(", ")
      val (all, xs, sets) = (list(_ => "DEFAULT"), list(_ => "'x'"), list(_._1 + " = DEFAULT"))
      def merge(t: String, i: Int, action: String): String =
        s"MERGE INTO $t AS t USING (SELECT $i AS i) AS s ON t.i = s.i WHEN $action"
      val forms = Seq[(String, Int) => String](
        (t, i) => s"INSERT INTO $t (i) VALUES ($i)",
        (t, i) => s"INSERT INTO $t (i) SELECT $i",
        (t, i) => s"INSERT INTO $t VALUES ($i, $all)",
        (t, i) => s"INSERT INTO $t SELECT $i, $all",
        (t, i) => s"INSERT WITH SCHEMA EVOLUTION INTO $t VALUES ($i)",
        (t, i) => s"INSERT WITH SCHEMA EVOLUTION INTO $t SELECT $i",
        // UPDATE and MERGE UPDATE set the defaults in a row of other values.
        (t, i) => s"INSERT INTO $t VALUES ($i, $xs); UPDATE $t SET $sets WHERE i = $i",
        (t, i) => s"INSERT INTO $t VALUES ($i, $xs); " +
          merge(t, i, s"MATCHED THEN UPDATE SET $sets"),
        (t, i) => merge(t, i, "NOT MATCHED THEN INSERT (i) VALUES (s.i)"),
        (t, i) => merge(t, i, s"NOT MATCHED THEN INSERT (i, ${list(_._1)}) VALUES (s.i, $all)"))
      // Each table and the number of the forms that it supports. A V1 table rejects a by-position
      // INSERT of fewer columns than it has, see "column with default value defined".
      val tables = Seq(("spark_catalog.s1.t", "parquet", 4), ("testcat.ns.t", "foo", 6),
        ("cat.ns.t", "foo", forms.length))
      withNamespace("spark_catalog.s1", "spark_catalog.s2", "testcat.ns", "cat.ns", "probecat.ns") {
        withSessionVariable("v", "w") {
          Seq("s1", "s2").foreach(s => sql(s"CREATE DATABASE $s"))
          val columns = list { case (c, d) => s"$c STRING DEFAULT $d" }
          tables.foreach(t => sql(s"CREATE TABLE ${t._1} (i INT, $columns) USING ${t._2}"))
          sql("CREATE TABLE probecat.ns.t (i INT) USING foo")
          // A row written before the current user is set.
          sql("INSERT INTO spark_catalog.s1.t (i) VALUES (0)")
          // DECLARE evaluates its default in the statement, as any expression of a query.
          sql("DECLARE VARIABLE v STRING DEFAULT current_schema()")
          checkAnswer(sql("SELECT v"), Row("default"))
          val defaultPath = sql("SELECT current_path()").head().getString(0)
          val (testUser, pathKey) = ("default_column_test_user", SQLConf.PATH_ENABLED.key)
          val legacy = Seq(ignoreContextKey -> "true")
          // The USE and the configs of each context, the catalog and schema that the defaults read
          // in it, and their path unless it is the path of the session, as SET PATH sets it last.
          val contexts = Seq[(String, Seq[(String, String)], String, String, Option[String])](
            ("spark_catalog.s1", Nil, "spark_catalog", "s1", None),
            ("spark_catalog.s2", Nil, "spark_catalog", "s2", None),
            ("testcat.ns", Nil, "testcat", "ns", None),
            ("cat.ns", Nil, "cat", "ns", None),
            ("spark_catalog.s1", legacy, "spark_catalog", "default", Some(defaultPath)),
            ("testcat.ns", legacy, "spark_catalog", "default", Some(defaultPath)),
            ("spark_catalog.s1", Seq(pathKey -> "true"), "spark_catalog", "s1",
              Some("spark_catalog.s1,system.builtin")))
          var n = 0
          withCurrentCatalogAndNamespace {
            val previousUser = CurrentUserContext.CURRENT_USER.get()
            CurrentUserContext.CURRENT_USER.set(testUser)
            try {
              for ((use, confs, cat, sch, path) <- contexts) withSQLConf(confs: _*) {
                sql(s"USE $use")
                val sessionPath = sql("SELECT current_path()").head().getString(0)
                assert(sessionPath.contains(use))
                sql("SET VAR v = DEFAULT")
                sql("DECLARE OR REPLACE VARIABLE w STRING DEFAULT current_schema()")
                checkAnswer(sql("SELECT v, w = current_schema(), current_user()"),
                  Row(sch, true, testUser))
                if (confs.contains(pathKey -> "true")) sql(s"SET PATH = ${path.get}")
                for ((t, _, count) <- tables; form <- forms.take(count)) {
                  n += 1
                  val statement = form(t, n)
                  withClue(s"USE $use, $confs: $statement") {
                    statement.split("; ").foreach(sql(_))
                    checkAnswer(sql(s"SELECT * FROM $t WHERE i = $n"),
                      Row(n, cat, sch, sch, path.getOrElse(sessionPath), testUser))
                  }
                }
              }
            } finally {
              CurrentUserContext.CURRENT_USER.set(previousUser)
              withSQLConf(pathKey -> "true")(sql("SET PATH = DEFAULT_PATH"))
            }
            // V1 DDL folds an existence default in the session, or with the legacy config in the
            // built-in context. ADD COLUMNS back-fills the rows written before.
            sql("USE s1")
            sql("CREATE TABLE c1 (i INT, e1 STRING DEFAULT current_schema()) USING parquet")
            sql("ALTER TABLE t ADD COLUMNS (e1 STRING DEFAULT current_schema())")
            withSQLConf(ignoreContextKey -> "true") {
              sql("CREATE TABLE c2 (i INT, e2 STRING DEFAULT current_schema()) USING parquet")
              sql("ALTER TABLE t ADD COLUMNS (e2 STRING DEFAULT current_schema())")
            }
            // A catalog may store an existence default that is not folded yet. Every reader, in a
            // task or in the analysis of a statement after any USE, must read the same value.
            val field = StructField("sch", StringType, metadata = Seq(
              ResolveDefaultColumns.CURRENT_DEFAULT_COLUMN_METADATA_KEY,
              ResolveDefaultColumns.EXISTS_DEFAULT_COLUMN_METADATA_KEY)
              .foldLeft(new MetadataBuilder())(_.putString(_, "current_schema()")).build())
            // A task reads it outside of any analysis.
            assert(ResolveDefaultColumns.getExistenceDefaultValue(field).toString == "default")
            // The analysis of a SELECT loads the table, where the probe reads the existence default
            // as `Table.columns` of a V1 table and the field give it, and the current default.
            val probed = new AtomicReference(Seq.empty[(String, String, Expression)])
            ExistenceDefaultProbeCatalog.probe.set { () =>
              val column = CatalogV2Util.structTypeToV2Columns(StructType(Seq(field))).head
              probed.updateAndGet(_ :+ ((column.defaultValue().getValue.value().toString,
                ResolveDefaultColumns.getExistenceDefaultValue(field).toString,
                ResolveDefaultColumns.analyze(field, "INSERT"))))
            }
            try sql("SELECT * FROM probecat.ns.t").collect()
            finally ExistenceDefaultProbeCatalog.probe.set(() => ())
            // The analyzer evaluates the current default in the session. Tables are also loaded
            // outside of it, for example to refresh them after the analysis.
            assert(probed.get().exists(_._3 == Literal("s1")))
            assert(probed.get().map(p => (p._1, p._2)).toSet == Set(("default", "default")))
            sql("USE testcat.ns")
            sql("ALTER TABLE t ADD COLUMNS (e1 STRING DEFAULT current_catalog(), " +
              "e2 STRING DEFAULT current_schema())")
          }
          assert(Seq("c1", "c2", "t").flatMap(t => spark.sessionState.catalog.getTableMetadata(
            TableIdentifier(t, Some("s1"))).schema.filter(_.name.startsWith("e")).map(f => f.name ->
            f.getExistenceDefaultValue().get)).toSet == Set("e1" -> "'s1'", "e2" -> "'default'"))
          // The rows written before ADD COLUMNS read the existence defaults in any session.
          checkAnswer(sql("SELECT DISTINCT e1, e2 FROM s1.t"), Row("s1", "default"))
          checkAnswer(sql("SELECT DISTINCT e1, e2 FROM testcat.ns.t"), Row("testcat", "ns"))
          checkAnswer(sql("SELECT u FROM s1.t WHERE i = 0"), Row(spark.sparkContext.sparkUser))
        }
      }
    }
  }

  // Lets a MERGE INSERT store the default of a CHAR or VARCHAR column that it omits unchecked.
  private val skipMergeCheckKey = "spark.sql.legacy.defaultColumn.skipMergeInsertLengthCheck"

  /**
   * Checks that `f` fails as the current_schema() default of `name` is too long for `dataType`: by
   * default for its length, and when CHAR and VARCHAR stay types, with `skipMergeCheckKey` set to
   * each of `skips`, as of a wrong type.
   */
  private def checkTooLong(name: String, dataType: String, skips: Seq[String] = Seq("false"))(
      f: => Unit): Unit = {
    checkError(intercept[SparkRuntimeException](f), "EXCEED_LIMIT_LENGTH",
      parameters = Map("limit" -> "10"))
    for (key <- Seq("spark.sql.preserveCharVarcharTypeInfo",
        "spark.sql.charVarchar.standardSemantics.enabled"); skip <- skips) {
      withSQLConf(key -> "true", skipMergeCheckKey -> skip) {
        withClue(s"$key, $skipMergeCheckKey: $skip") {
          checkError(intercept[AnalysisException](f), "INVALID_DEFAULT_VALUE.DATA_TYPE",
            parameters = Map("statement" -> "INSERT", "colName" -> s"`$name`",
              "defaultValue" -> "current_schema()", "expectedType" -> ("\"" + dataType + "\""),
              "actualType" -> "\"STRING\""))
        }
      }
    }
  }

  test("a current_schema() default too long for its CHAR or VARCHAR target fails an INSERT, a " +
      "DataFrame write and SET VAR") {
    import testImplicits._
    withSQLConf("spark.sql.catalog.testcat" -> classOf[InMemoryTableCatalog].getName) {
      // The targets of each type, named `v` or `c` after it: a column of a session catalog table,
      // one of a table in the empty namespace of testcat, where `save` finds it, and a variable.
      withNamespace("testcat.analytics_prod", "testcat.ns") {
        withTable("default.tv", "default.tc", "testcat.tv", "testcat.tc") {
          withSessionVariable("v", "c") {
            Seq("analytics_prod", "ns").foreach(ns => sql(s"CREATE NAMESPACE testcat.$ns"))
            val source = classOf[connector.CatalogSupportingInMemoryTableProvider].getName
            var n = 0
            for ((col, dataType) <- Seq("v" -> "VARCHAR(10)", "c" -> "CHAR(10)")) withClue(col) {
              val (v1, v2) = (s"spark_catalog.default.t$col", s"testcat.t$col")
              Seq(v1 -> "parquet", v2 -> "foo PARTITIONED BY (i)").foreach { case (t, u) =>
                sql(s"CREATE TABLE $t (i INT, $col $dataType DEFAULT current_schema()) USING $u")
                sql(s"INSERT INTO $t VALUES (0, 'x')")
              }
              // DECLARE evaluates the default in the schema `default`, where it fits.
              sql(s"DECLARE VARIABLE $col $dataType DEFAULT current_schema()")
              sql(s"SET VAR $col = 'x'")
              // How to read the value of a target for the row `i`, and the writes of its default.
              // A row with a CHAR or VARCHAR value cannot be collected, so a variable is cast.
              val targets = Seq[(Int => DataFrame, Seq[Int => Any])](
                (i => sql(s"SELECT $col FROM $v1 WHERE i = $i"), Seq(
                  i => sql(s"INSERT INTO $v1 (i) VALUES ($i)"),
                  i => sql(s"INSERT INTO $v1 VALUES ($i, DEFAULT)"))),
                (i => sql(s"SELECT $col FROM $v2 WHERE i = $i"), Seq(
                  i => Seq(i).toDF("i").writeTo(v2).append(),
                  i => Seq(i).toDF("i").writeTo(v2).overwrite($"i" === i),
                  i => Seq(i).toDF("i").writeTo(v2).overwritePartitions(),
                  i => Seq(i).toDF("i").write.mode("append").saveAsTable(v2),
                  i => Seq(i).toDF("i").write.format(source).option("catalog", "testcat")
                    .option("name", v2.stripPrefix("testcat.")).mode("append").save())),
                (_ => sql(s"SELECT string($col)"), Seq(_ => sql(s"SET VAR $col = DEFAULT"))))
              def padded(value: String): Row = Row(if (col == "c") value.padTo(10, ' ') else value)
              withCurrentCatalogAndNamespace {
                // The value of the defaults, 'analytics_prod', has 14 characters.
                sql("USE testcat.analytics_prod")
                for ((read, writes) <- targets; (write, k) <- writes.zipWithIndex) withClue(k) {
                  checkTooLong(col, dataType)(write(0))
                  checkAnswer(read(0), padded("x"))
                }
                // The defaults fit with the legacy config and in the namespace `ns`.
                val fits = Seq(("analytics_prod", Seq(ignoreContextKey -> "true"), "default"),
                  ("ns", Nil, "ns"))
                for ((ns, confs, value) <- fits; (read, writes) <- targets; write <- writes) {
                  sql(s"USE testcat.$ns")
                  n += 1
                  withSQLConf(confs: _*)(write(n))
                  checkAnswer(read(n), padded(value))
                }
              }
            }
          }
        }
      }
    }
  }

  test("UPDATE and MERGE check the length of the current-like default of a CHAR or VARCHAR " +
      "column") {
    withSQLConf(
        "spark.sql.catalog.cat" -> classOf[InMemoryRowLevelOperationTableCatalog].getName) {
      // A group-based and a delta-based table. A MERGE with only a WHEN NOT MATCHED action is
      // planned as an insert-only merge, one with a WHEN MATCHED action too replaces groups or
      // writes deltas.
      for (props <- Seq("", "TBLPROPERTIES ('supports-deltas' = 'true')");
          matched <- Seq("", "WHEN MATCHED THEN UPDATE SET n = 'm' ")) withClue(props + matched) {
        withNamespace("cat.analytics_prod", "cat.ns") {
          sql("CREATE TABLE cat.ns.t (pk INT NOT NULL, cat VARCHAR(10) DEFAULT current_catalog()," +
            " v VARCHAR(10) DEFAULT current_schema(), c CHAR(10) DEFAULT current_schema()," +
            s" n VARCHAR(10)) USING foo $props")
          sql("CREATE NAMESPACE cat.analytics_prod")
          def merge(pk: Int, actions: String): String =
            s"MERGE INTO cat.ns.t AS t USING (SELECT $pk AS pk) AS s ON t.pk = s.pk $actions"
          def insert(pk: Int, values: String = "(pk) VALUES (s.pk)"): String =
            merge(pk, s"${matched}WHEN NOT MATCHED THEN INSERT $values")
          withCurrentCatalogAndNamespace {
            // The defaults fit in the namespace `ns`. A column without a default is NULL.
            sql("USE cat.ns")
            sql(insert(1))
            // The current_schema() defaults have 14 characters in `analytics_prod`.
            sql("USE cat.analytics_prod")
            for ((col, dataType, other) <- Seq(("v", "VARCHAR(10)", "c"), ("c", "CHAR(10)", "v"))) {
              // The statements that set the column to DEFAULT, and a MERGE INSERT that omits it.
              Seq(s"UPDATE cat.ns.t SET $col = DEFAULT",
                merge(1, s"WHEN MATCHED THEN UPDATE SET $col = DEFAULT"),
                insert(2, s"(pk, $col, $other) VALUES (s.pk, DEFAULT, 'x')")).foreach { statement =>
                withClue(statement)(checkTooLong(col, dataType)(sql(statement)))
              }
              checkTooLong(col, dataType, Seq("false", "true")) {
                sql(insert(2, s"(pk, $other) VALUES (s.pk, 'x')"))
              }
            }
            // The current catalog of the built-in context, 'spark_catalog', has 13 characters.
            withSQLConf(ignoreContextKey -> "true") {
              checkError(intercept[SparkRuntimeException](sql(insert(2))), "EXCEED_LIMIT_LENGTH",
                parameters = Map("limit" -> "10"))
            }
            // Without the length check, the MERGE stores the session values unchecked, and with
            // both configs the built-in values, as before the session values and the length check.
            withSQLConf(skipMergeCheckKey -> "true") {
              sql(insert(3))
              withSQLConf(ignoreContextKey -> "true")(sql(insert(4)))
            }
            // A session that treats CHAR and VARCHAR as STRING neither checks nor pads the
            // default, as for an INSERT that omits the column, nor pads a CHAR value it reads.
            withSQLConf("spark.sql.legacy.charVarcharAsString" -> "true") {
              sql(insert(5))
              sql("USE cat.ns")
              sql(insert(6))
              checkAnswer(spark.table("cat.ns.t").where("pk >= 5"), Seq(
                Row(5, "cat", "analytics_prod", "analytics_prod", null),
                Row(6, "cat", "ns", "ns", null)))
            }
          }
          // The failing statements leave row 1 as it was.
          checkAnswer(spark.table("cat.ns.t"),
            Seq(1, 6).map(Row(_, "cat", "ns", "ns        ", null)) ++
            Seq(3, 5).map(Row(_, "cat", "analytics_prod", "analytics_prod", null)) :+
            Row(4, "spark_catalog", "default", "default   ", null))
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
