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

import java.nio.charset.StandardCharsets
import java.sql.{Date, Timestamp}

import scala.reflect.runtime.universe.runtimeMirror
import scala.util.Random

import org.apache.spark.{QueryContextType, SparkArithmeticException, SparkArrayIndexOutOfBoundsException, SparkException, SparkNumberFormatException, SparkRuntimeException}
import org.apache.spark.sql.catalyst.{ExtendedAnalysisException, InternalRow}
import org.apache.spark.sql.catalyst.analysis.FunctionRegistry
import org.apache.spark.sql.catalyst.encoders.ExpressionEncoder
import org.apache.spark.sql.catalyst.expressions.{ArrayExists, AttributeReference, CaseWhen, Expression, If, Literal, RowValueReadInPlace, UnaryExpression, UniformIntegralDraw}
import org.apache.spark.sql.catalyst.expressions.Cast._
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LocalRelation, OneRowRelation, Project, SerializeFromObject}
import org.apache.spark.sql.catalyst.types.DataTypeUtils.toAttributes
import org.apache.spark.sql.catalyst.util.DateTimeTestUtils.{withDefaultTimeZone, UTC}
import org.apache.spark.sql.classic.Dataset
import org.apache.spark.sql.connector.catalog.{BufferedRows, CatalogV2Util, Identifier, InMemoryBaseTable, InMemoryCatalog, TableInfo}
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.{FileSourceScanExec, WholeStageCodegenExec}
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, SortMergeJoinExec}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.tags.ExtendedSQLTest

/**
 * Test suite for functions in [[org.apache.spark.sql.functions]].
 */
@ExtendedSQLTest
class DataFrameFunctionsSuite extends SharedSparkSession {
  import testImplicits._

  test("DataFrame function and SQL function parity") {
    // This test compares the available list of DataFrame functions in
    // org.apache.spark.sql.functions with the SQL function registry. This attempts to verify that
    // the DataFrame functions are a subset of the functions in the SQL function registry (subject
    // to exclusions and expectations). It also produces a list of the differences between the two.
    // See also test_function_parity in test_functions.py.
    //
    // NOTE FOR DEVELOPERS:
    // If this test fails one of the following needs to happen
    // * If a function was added to org.apache.spark.sql.functions but not the function registry
    //     add it to the below expectedOnlyDataFrameFunctions set.
    // * If it's not related to an added function then likely one of the exclusion lists below
    //     needs to be updated.

    val excludedDataFrameFunctions = Set(
      "approxCountDistinct", "bitwiseNOT", "callUDF", "monotonicallyIncreasingId", "shiftLeft",
      "shiftRight", "shiftRightUnsigned", "sumDistinct", "toDegrees", "toRadians",
      // all depreciated
      "asc", "asc_nulls_first", "asc_nulls_last", "desc", "desc_nulls_first", "desc_nulls_last",
      // sorting in sql is not a function
      "bitwise_not", // equivalent to ~expression in sql
      "broadcast", // hints are not done with functions in sql
      "call_udf", // moot in SQL as you just call the function directly
      "col", "column", "expr", "lit", "negate", // first class functionality in SQL
      "countDistinct", "count_distinct", // equivalent to count(distinct foo)
      "sum_distinct", // equivalent to sum(distinct foo)
      "typedLit", "typedlit", // Scala only
      "udaf", "udf", // create function statement in sql
      "call_function", // moot in SQL as you just call the function directly
      "listagg_distinct", // equivalent to listagg(distinct foo)
      "string_agg_distinct" // equivalent to string_agg(distinct foo)
    )

    val excludedSqlFunctions = Set.empty[String]

    val expectedOnlyDataFrameFunctions = Set(
      "bucket", "days", "hours", "months", "years", // Datasource v2 partition transformations
      "product", // Discussed in https://github.com/apache/spark/pull/30745
      "unwrap_udt",
      "wrap_udt",
      "timestamp_add",
      "timestamp_diff"
    )

    // We only consider functions matching this pattern, this excludes symbolic and other
    // functions that are not relevant to this comparison
    val word_pattern = """\w*"""

    // Set of DataFrame functions in org.apache.spark.sql.functions
    val dataFrameFunctions = runtimeMirror(getClass.getClassLoader)
      .reflect(functions)
      .symbol
      .typeSignature
      .decls
      .filter(s => s.isMethod && s.isPublic)
      .map(_.name.toString)
      .toSet
      .filter(_.matches(word_pattern))
      .diff(excludedDataFrameFunctions)

    // Set of SQL functions in the builtin function registry
    val sqlFunctions = FunctionRegistry.functionSet
      .map(f => f.funcName)
      .filter(_.matches(word_pattern))
      .diff(excludedSqlFunctions)

    val onlyDataFrameFunctions = dataFrameFunctions.diff(sqlFunctions)
    val onlySqlFunctions = sqlFunctions.diff(dataFrameFunctions)

    // Check that we did not incorrectly exclude any functions leading to false positives
    assert(onlyDataFrameFunctions.intersect(excludedSqlFunctions).isEmpty)
    assert(onlySqlFunctions.intersect(excludedDataFrameFunctions).isEmpty)

    // Check that only expected functions are left
    assert(onlyDataFrameFunctions === expectedOnlyDataFrameFunctions, "symmetric difference is: "
      + onlyDataFrameFunctions.union(expectedOnlyDataFrameFunctions)
      .diff(onlyDataFrameFunctions.intersect(expectedOnlyDataFrameFunctions))
    )
  }

  test("SPARK-62160: OBJECT column equality uses widening casts") {
    for (ansi <- Seq("true", "false")) {
      withSQLConf(
          SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
          SQLConf.CASE_SENSITIVE.key -> "false",
          SQLConf.ANSI_ENABLED.key -> ansi,
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
          SQLConf.CODEGEN_FACTORY_MODE.key -> "CODEGEN_ONLY") {
        val df = sql("""
          |SELECT id FROM range(3)
          |WHERE object('n', object('x', IF(id = 1, NULL, CAST(id AS INT)))) =
          |      object('n', object('X', IF(id = 1, NULL, id)))
          |""".stripMargin)
        checkAnswer(df, Seq(Row(0L), Row(1L), Row(2L)))
        assert(df.queryExecution.executedPlan.collect {
          case w: WholeStageCodegenExec => w
        }.nonEmpty)
      }
    }
  }

  test("SPARK-62160: OBJECT equality with attributes that differ in name case or nullability") {
    for (mode <- Seq("CODEGEN_ONLY", "NO_CODEGEN")) {
      withSQLConf(
          SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
          SQLConf.CASE_SENSITIVE.key -> "false",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> (mode == "CODEGEN_ONLY").toString,
          SQLConf.CODEGEN_FACTORY_MODE.key -> mode) {
        checkAnswer(
          sql("""
            |SELECT id, object('a', id) = object('A', id),
            |  object('a', id) = object('a', IF(id = 1, NULL, id))
            |FROM range(3)
            |""".stripMargin),
          Seq(Row(0L, true, true), Row(1L, true, false), Row(2L, true, true)))
      }
    }
  }

  test("SPARK-62163: OBJECT joins use equality keys") {
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.CROSS_JOINS_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.OPTIMIZE_NULL_AWARE_ANTI_JOIN.key -> "true",
        SQLConf.NULL_AWARE_ANTI_JOIN_BROADCAST_THRESHOLD.key -> "-1") {
      Seq("=", "<=>").foreach { op =>
        val df = sql(s"""
          |SELECT l.id, r.id FROM
          |  (SELECT id, object('f', IF(id = 0, CAST('-0.0' AS DOUBLE), 1D)) o
          |   FROM range(1)) l
          |JOIN
          |  (SELECT id, object('f', id * 0D) o FROM range(1)) r
          |ON l.o $op r.o
          |""".stripMargin)
        checkAnswer(df, Row(0L, 0L))
        assert(df.queryExecution.executedPlan.collect {
          case j: SortMergeJoinExec => j
        }.nonEmpty)
      }
      val nullSafe = sql("""
        |SELECT l.id, r.id FROM
        |  (SELECT id, IF(id = 1, NULL, object('f', id)) o FROM range(2)) l
        |JOIN
        |  (SELECT id, IF(id = 1, NULL, object('f', id)) o FROM range(2)) r
        |ON l.o <=> r.o
        |""".stripMargin)
      checkAnswer(nullSafe, Seq(Row(0L, 0L), Row(1L, 1L)))
      val mixed = sql("""
        |SELECT l.id FROM
        |  (SELECT id, object('a', id % 2) o FROM range(2)) l
        |JOIN
        |  (SELECT id, object('a', (id + 1) % 2) o FROM range(2)) r
        |ON l.id = r.id AND l.o = r.o
        |""".stripMargin)
      checkAnswer(mixed, Seq.empty[Row])
      val anti = sql("""
        |SELECT l.id FROM
        |  (SELECT id, IF(id = 1, NULL, object('f', -(id * 0D))) o FROM range(2)) l
        |LEFT ANTI JOIN
        |  (SELECT id, IF(id = 1, NULL, object('f', id * 0D)) o FROM range(2)) r
        |ON l.o = r.o OR (l.o = r.o) IS NULL
        |""".stripMargin)
      checkAnswer(anti, Seq.empty[Row])
      assert(anti.queryExecution.executedPlan.collect {
        case b: BroadcastHashJoinExec if b.isNullAwareAntiJoin => b
      }.nonEmpty)
    }
  }

  test("SPARK-62160: OBJECT equality analyzer parity") {
    for (singlePass <- Seq("false", "true")) {
      withSQLConf(
          SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
          SQLConf.CASE_SENSITIVE.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass) {
        val df = sql(
          """SELECT object('a', 1, 'b', 2) = object('a', 1L, 'B', 2),
            |  object('a', 1) <> object('a', 2),
            |  object('a', 1) <=> CAST(NULL AS OBJECT<a INT>),
            |  object('a', 1) IS DISTINCT FROM object('a', 2)""".stripMargin)
        assert(df.collect() === Array(Row(true, true, false, true)))
      }
    }
  }

  test("SPARK-62157: alternating OBJECT calls retain function shadowing") {
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "first") {
      spark.udf.register("object", (name: String, value: Int) => s"$name:$value")
      try {
        checkAnswer(sql("SELECT object('a', 1)"), Row("a:1"))
      } finally {
        spark.sessionState.catalog.dropTempFunction("object", ignoreIfNotExists = true)
      }
    }
  }

  test("SPARK-62157: internal OBJECT rows with both analyzers and codegen modes") {
    Seq(false, true).foreach { singlePass =>
      Seq(("false", "NO_CODEGEN"), ("true", "CODEGEN_ONLY")).foreach {
        case (wholeStage, factoryMode) =>
          withSQLConf(
              SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
              SQLConf.CASE_SENSITIVE.key -> "false",
              SQLConf.ANSI_ENABLED.key -> "true",
              SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage,
              SQLConf.CODEGEN_FACTORY_MODE.key -> factoryMode,
              SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
              SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
              SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString) {
            Seq("object('A', id, 'b', id + 1)", "object(id AS A, (id + 1) AS b)")
              .foreach { expr =>
                val df = sql(s"SELECT $expr AS o FROM range(2)")
                val expected = SqlObjectType(Array(
                  StructField("A", LongType, nullable = false),
                  StructField("b", LongType, nullable = false)))
                assert(df.schema.head.dataType == expected)
                assert(df.queryExecution.optimizedPlan.output.head.dataType == expected)
                val values = df.queryExecution.executedPlan.executeCollect().map { row =>
                  val obj = row.getStruct(0, 2)
                  (obj.getLong(0), obj.getLong(1))
                }.toSeq.sorted
                assert(values == Seq((0L, 1L), (1L, 2L)))
              }
          }
      }
    }
  }

  test("SPARK-62157: alias attributes use the active case-sensitive resolver") {
    Seq(false, true).foreach { singlePass =>
      withSQLConf(
          SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
          SQLConf.CASE_SENSITIVE.key -> "true",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString) {
        val df = sql("SELECT object(1 AS A, 2 AS a) AS o")
        val fields = df.schema.head.dataType.asInstanceOf[SqlObjectType].fields
        assert(fields.map(_.name).toSeq == Seq("A", "a"))
        val result = df.queryExecution.executedPlan.executeCollect()
        val value = result.head.getStruct(0, 2)
        assert(value.getInt(0) == 1 && value.getInt(1) == 2)
      }
    }
  }

  test("SPARK-62157: isolated session keeps the resolved OBJECT attribute names") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true", SQLConf.CASE_SENSITIVE.key -> "false") {
      val isolated = spark.newSession()
      isolated.conf.set(SQLConf.OBJECT_TYPE_ENABLED.key, "true")
      isolated.conf.set(SQLConf.CASE_SENSITIVE.key, "true")
      Seq("object('A', 1, 'a', 2)", "object(1 AS A, 2 AS a)").foreach { expr =>
        val df = isolated.sql(s"SELECT $expr AS o")
        val fields = df.schema.head.dataType.asInstanceOf[SqlObjectType].fields
        assert(fields.map(_.name).toSeq == Seq("A", "a"))
        assert(df.queryExecution.analyzed.toString.nonEmpty)
        val value = df.queryExecution.executedPlan.executeCollect().head.getStruct(0, 2)
        assert(value.getInt(0) == 1 && value.getInt(1) == 2)
      }
    }
  }

  test("SPARK-62157: a view keeps the case sensitivity its OBJECT constructor was created with") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      withView("object_view") {
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
          sql("CREATE VIEW object_view AS SELECT object('A', id, 'a', id + 1) AS o FROM range(2)")
        }
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
          val df = sql("SELECT o FROM object_view WHERE o IS NOT NULL")
          val values = df.queryExecution.executedPlan.executeCollect().map { row =>
            val obj = row.getStruct(0, 2)
            (obj.getLong(0), obj.getLong(1))
          }.toSeq.sorted
          assert(values == Seq((0L, 1L), (1L, 2L)))
        }
      }
    }
  }

  test("SPARK-62157: OBJECT and named_struct infer the same numeric field types") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true", SQLConf.ANSI_ENABLED.key -> "true") {
      val obj = sql("SELECT object('a', 1, 'b', 2.0) AS o")
        .schema.head.dataType.asInstanceOf[SqlObjectType]
      val struct = sql("SELECT named_struct('a', 1, 'b', 2.0) AS s")
        .schema.head.dataType.asInstanceOf[StructType]
      assert(obj.fields.map(_.dataType).toSeq == struct.fields.map(_.dataType).toSeq)
      assert(obj.fields(1).dataType == DecimalType(2, 1))
    }
  }

  test("SPARK-62157: both analyzers gate constructors and validate alias names") {
    Seq(false, true).foreach { singlePass =>
      withSQLConf(
          SQLConf.CASE_SENSITIVE.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString) {
        withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
          Seq(
            "SELECT object('A', 1, 'a', 2)" -> "OBJECT_DUPLICATE_ATTRIBUTE",
            "SELECT object(1 AS A, 2 AS a)" -> "OBJECT_DUPLICATE_ATTRIBUTE",
            "SELECT object(1 AS ``)" -> "OBJECT_EMPTY_ATTRIBUTE_NAME"
          ).foreach { case (query, condition) =>
            assert(intercept[AnalysisException](sql(query)).getCondition == condition)
          }
          val empty = sql("SELECT object() AS o")
          assert(empty.schema.head.dataType == SqlObjectType(Array.empty[StructField]))
          val rows = empty.queryExecution.executedPlan.executeCollect()
          assert(rows.length == 1 && rows.head.getStruct(0, 0).numFields == 0)
        }
        withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
          Seq("SELECT object('a', 1)", "SELECT object(1 AS a)", "SELECT object()")
            .foreach { query =>
              val error = intercept[SparkException] { sql(query) }
              assert(error.getCondition == "FEATURE_NOT_ENABLED")
            }
          QueryTest.checkAnswer(sql("SELECT struct(1 AS a)"), Seq(Row(Row(1))),
            checkToRDD = false)
        }
      }
    }
  }

  test("SPARK-62157: pretyped OBJECT internal rows remain readable with creation disabled") {
    val objType = withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      SqlObjectType(Array(StructField("a", IntegerType, nullable = false)))
    }
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
      val output = AttributeReference("o", objType, nullable = false)()
      val relation = LocalRelation(Seq(output), Seq(InternalRow(InternalRow(7))))
      val df = Dataset.ofRows(spark, relation)
      assert(df.schema.head.dataType == objType)
      val rows = df.queryExecution.executedPlan.executeCollect()
      assert(rows.length == 1)
      assert(rows.head.getStruct(0, 1).getInt(0) == 7)
    }
  }

  test("SPARK-63310: createDataFrame, map and collect with an OBJECT column") {
    // Existing values can be read while the type is disabled, and their names may differ only in
    // case.
    val objType = SqlObjectType(Array(
      StructField("A", LongType, nullable = false),
      StructField("a", StringType, nullable = true)))
    val schema = new StructType().add("o", objType)
    val rows = Seq(Row(Row(1L, "x")), Row(Row(2L, null)), Row(null))
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false",
        SQLConf.CASE_SENSITIVE.key -> "false") {
      Seq(
        spark.createDataFrame(java.util.Arrays.asList(rows: _*), schema),
        spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)).foreach { df =>
        assert(df.schema == schema)
        checkAnswer(df, rows)
        val mapped = df.map((r: Row) => r, df.encoder)
        assert(mapped.schema == schema)
        checkAnswer(mapped, rows)
      }
    }
  }

  test("SPARK-63310: prune STRUCT fields next to an OBJECT column") {
    val objType = SqlObjectType(Array(
      StructField("A", LongType, nullable = false),
      StructField("b", new StructType().add("q", IntegerType).add("r", StringType))))
    val z = new StructType().add("q", IntegerType).add("r", StringType)
    val objRow = Row(1L, Row(2, "x"))
    val s = new StructType().add("o", objType).add("m", MapType(StringType, objType)).add("z", z)
    val schema = new StructType().add("s", s)
    val row = Row(Row(objRow, Map("k" -> objRow), Row(3, "y")))
    withSQLConf(SQLConf.SERIALIZER_NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
      val df = spark.createDataFrame(java.util.Arrays.asList(row), schema)
      val mapped = df.map((r: Row) => r, df.encoder)
      val out = mapped.select($"s.o", $"s.m", $"s.z.r")
      val serialized = out.queryExecution.optimizedPlan.collect {
        case s: SerializeFromObject => s.output.head.dataType.asInstanceOf[StructType]
      }
      assert(serialized.map(_("z").dataType.asInstanceOf[StructType].fieldNames.toSeq) ==
        Seq(Seq("r")))
      assert(out.schema("o").dataType == objType)
      checkAnswer(out, Row(objRow, Map("k" -> objRow), "y"))
    }
  }

  test("SPARK-63310: toJSON and Row.json with an OBJECT column") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      val df = sql("SELECT object('a', 1, 'b', array(object('c', 'x'))) AS o")
      val json = """{"o":{"a":1,"b":[{"c":"x"}]}}"""
      assert(df.toJSON.collect().toSeq == Seq(json))
      assert(df.head().json == json)
    }
  }

  test("SPARK-62158: OBJECT field access with both analyzers and codegen modes") {
    val (objType, casedType) = withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "true") {
      val inner = SqlObjectType(Array(StructField("x", IntegerType, nullable = false)))
      (SqlObjectType(Array(
        StructField("A", LongType, nullable = false),
        StructField("b", StringType, nullable = true),
        StructField("inner", inner, nullable = true))),
        SqlObjectType(Array(
          StructField("C", IntegerType, nullable = false),
          StructField("c", IntegerType, nullable = false))))
    }
    // A LocalRelation keeps the plan within what the single-pass analyzer supports.
    val relation = LocalRelation(
      Seq(AttributeReference("o", objType)(), AttributeReference("k", casedType)()),
      Seq(
        InternalRow(
          InternalRow(1L, org.apache.spark.unsafe.types.UTF8String.fromString("x"), InternalRow(3)),
          InternalRow(5, 6)),
        InternalRow(null, InternalRow(7, 8))))
    val df = Dataset.ofRows(spark, relation)
    val structRelation = LocalRelation(
      Seq(AttributeReference("o", StructType(objType.fields))(),
        AttributeReference("k", StructType(casedType.fields))()),
      relation.data)
    // The single-pass analyzer cannot create views, so the views are created up front.
    withTempView("t", "s") {
      df.createOrReplaceTempView("t")
      Dataset.ofRows(spark, structRelation).createOrReplaceTempView("s")
      for {
        singlePass <- Seq(false, true)
        (wholeStage, factoryMode) <- Seq(("false", "NO_CODEGEN"), ("true", "CODEGEN_ONLY"))
        // Field access needs no OBJECT creation, so it also works on pretyped values while
        // OBJECT is disabled.
        enabled <- Seq("true", "false")
      } withSQLConf(
          SQLConf.OBJECT_TYPE_ENABLED.key -> enabled,
          SQLConf.CASE_SENSITIVE.key -> "false",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage,
          SQLConf.CODEGEN_FACTORY_MODE.key -> factoryMode,
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString) {
        val q = sql("SELECT o.A, o.a, t.o.`b`, o.inner, o.inner.x FROM t")
        assert(q.schema.map(_.dataType) ==
          Seq(LongType, LongType, StringType, objType.fields(2).dataType, IntegerType))
        // The RDD check goes through a deserializer the single-pass analyzer does not support.
        QueryTest.checkAnswer(q,
          Seq(Row(1L, 1L, "x", Row(3), 3), Row(null, null, null, null, null)), checkToRDD = false)
        QueryTest.checkAnswer(
          df.select(col("o.a"), col("o").getField("b"), col("o")("inner")("x")),
          Seq(Row(1L, "x", 3), Row(null, null, null)), checkToRDD = false)
        val missing = intercept[AnalysisException](df.select(col("o").getField("missing")))
        assert(missing.getCondition == "FIELD_NOT_FOUND")
        assert(missing.messageParameters ==
          Map("fieldName" -> "`missing`", "fields" -> "`A`, `b`, `inner`"))
        // Missing, ambiguous and case-mismatched names fail exactly as on a STRUCT view `s`
        // with the same field names.
        def assertStructErrorParity(query: String): Unit = {
          val objectError = intercept[AnalysisException](sql(query.format("t")))
          val structError = intercept[AnalysisException](sql(query.format("s")))
          assert(objectError.getCondition == structError.getCondition, query)
          assert(objectError.messageParameters ==
            structError.messageParameters.map { case (k, v) => k -> v.replace("`s`", "`t`") },
            query)
        }
        assertStructErrorParity("SELECT o.missing FROM %s")
        assertStructErrorParity("SELECT k.c FROM %s")
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
          QueryTest.checkAnswer(sql("SELECT k.C, k.c FROM t"), Seq(Row(5, 6), Row(7, 8)),
            checkToRDD = false)
          assertStructErrorParity("SELECT o.a FROM %s")
        }
      }
    }
  }

  test("SPARK-62158: read attributes of an OBJECT built in a subquery") {
    for ((wholeStage, factoryMode) <- Seq(("false", "NO_CODEGEN"), ("true", "CODEGEN_ONLY"))) {
      withSQLConf(
          SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage,
          SQLConf.CODEGEN_FACTORY_MODE.key -> factoryMode) {
        val subquery = "(SELECT object('a', id, 'b', IF(id = 1, NULL, id * 10)) AS o FROM range(3))"
        checkAnswer(sql(s"SELECT o.b FROM $subquery"), Seq(Row(0L), Row(null), Row(20L)))
        checkAnswer(
          sql(s"SELECT o.a, o.b FROM $subquery WHERE o.a > 0"), Seq(Row(1L, null), Row(2L, 20L)))
      }
    }
  }

  test("SPARK-62158: typed map keeps the whole OBJECT when its fields are accessed") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "false",
        SQLConf.SERIALIZER_NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
      val objType = SqlObjectType(Array(
        StructField("A", LongType, nullable = false),
        StructField("b", StringType, nullable = true)))
      val z = new StructType().add("A", IntegerType).add("b", StringType).add("q", IntegerType)
      Seq(
        new StructType().add("o", objType).add("z", z),
        new StructType().add("z", z).add("o", objType)).foreach { s =>
        val schema = new StructType().add("s", s)
        val sRow = if (s.fieldNames.head == "o") {
          Row(Row(1L, "x"), Row(7, "y", 9))
        } else {
          Row(Row(7, "y", 9), Row(1L, "x"))
        }
        val df = spark.createDataFrame(java.util.Arrays.asList(Row(sRow)), schema)
        val mapped = df.map((r: Row) => r)(df.encoder)
        // The STRUCT sibling is pruned while the OBJECT stays whole, so field ordinals still match.
        val pruned = mapped.select(col("s.o.b"), col("s.o.A"), col("s.z.q"))
        val serializer = pruned.queryExecution.optimizedPlan.collectFirst {
          case p: org.apache.spark.sql.catalyst.plans.logical.SerializeFromObject => p
        }.get
        val prunedType = serializer.output.head.dataType.asInstanceOf[StructType]
        assert(prunedType("o").dataType == objType)
        assert(prunedType("z").dataType == new StructType().add("q", IntegerType))
        checkAnswer(pruned, Row("x", 1L, 9) :: Nil)
        checkAnswer(mapped.select(col("s.o.b")), Row("x") :: Nil)
      }
    }
  }

  test("SPARK-62158: OBJECT fields read through generators and lambdas stay whole") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.CASE_SENSITIVE.key -> "false",
        SQLConf.ANSI_ENABLED.key -> "true") {
      val objType = SqlObjectType(Array(
        StructField("a", IntegerType, nullable = false),
        StructField("b", StringType, nullable = true)))
      val elemType = new StructType().add("o", objType).add("t", IntegerType)
      val schema = new StructType().add("arr", ArrayType(elemType))
        .add("objs", ArrayType(objType))
      val df = spark.createDataFrame(java.util.Arrays.asList(Row(
        Seq(Row(Row(1, "x"), 10), Row(Row(2, "y"), 20)), Seq(Row(3, "z")))), schema)
      // The typed map adds a serializer, so serializer pruning also sees the lambda accesses.
      val mapped = df.map((r: Row) => r)(df.encoder)
      for {
        schemaPruning <- Seq("true", "false")
        exprPruning <- Seq("true", "false")
        serializerPruning <- Seq("true", "false")
        d <- Seq(df, mapped)
      } withSQLConf(
          SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> schemaPruning,
          SQLConf.NESTED_PRUNING_ON_EXPRESSIONS.key -> exprPruning,
          SQLConf.SERIALIZER_NESTED_SCHEMA_PRUNING_ENABLED.key -> serializerPruning) {
        val exploded = d.select(explode(col("arr")).as("c"))
        checkAnswer(exploded.select(col("c.o.a")), Row(1) :: Row(2) :: Nil)
        checkAnswer(exploded.select(col("c.o.b"), col("c.t")), Row("x", 10) :: Row("y", 20) :: Nil)
        checkAnswer(exploded.select(col("c.o.a"), col("c.o")),
          Row(1, Row(1, "x")) :: Row(2, Row(2, "y")) :: Nil)
        checkAnswer(d.select(explode(col("objs")).as("e")).select(col("e.a"), col("e.b")),
          Row(3, "z"))
        checkAnswer(d.selectExpr("transform(arr, x -> x.o.a)"), Row(Seq(1, 2)))
        checkAnswer(d.selectExpr("transform(arr, x -> x.o.a)", "transform(arr, x -> x.o)"),
          Row(Seq(1, 2), Seq(Row(1, "x"), Row(2, "y"))))
        checkAnswer(d.selectExpr("transform(arr, x -> x.o.b)", "arr[0].o.a"),
          Row(Seq("x", "y"), 1))
        checkAnswer(d.selectExpr("filter(arr, x -> x.o.a > 1)", "exists(arr, x -> x.o.b = 'x')"),
          Row(Seq(Row(Row(2, "y"), 20)), true))
        checkAnswer(d.selectExpr("objs.b", "arr.o.a"), Row(Seq("z"), Seq(1, 2)))
      }
    }
  }

  test("SPARK-63537: field access on arrays of OBJECT with both analyzers and codegen modes") {
    val inner = Array(StructField("x", IntegerType, nullable = false))
    def fields(objects: Boolean): Array[StructField] = {
      def element(fields: Array[StructField]): DataType =
        if (objects) SqlObjectType(fields) else StructType(fields)
      Array(
        StructField("A", LongType, nullable = false),
        StructField("b", StringType, nullable = true),
        StructField("o", element(inner), nullable = true),
        StructField("os", ArrayType(element(inner), containsNull = false), nullable = false))
    }
    val data = Seq(
      Row(Seq(Row(1L, "x", Row(3), Seq(Row(4), Row(5))), null, Row(2L, null, null, Nil))),
      Row(Nil),
      Row(null))
    def create(view: String, elementType: DataType): Unit = {
      val schema = new StructType().add("arr", ArrayType(elementType))
      val toRow = ExpressionEncoder(schema).createSerializer()
      // A LocalRelation keeps the plan within what the single-pass analyzer supports.
      Dataset.ofRows(spark, LocalRelation(toAttributes(schema), data.map(toRow(_).copy())))
        .createOrReplaceTempView(view)
    }
    withTempView("t", "s") {
      create("t", SqlObjectType(fields(objects = true)))
      create("s", StructType(fields(objects = false)))
      for {
        singlePass <- Seq(false, true)
        (wholeStage, factoryMode) <- Seq(("false", "NO_CODEGEN"), ("true", "CODEGEN_ONLY"))
        view <- Seq("t", "s")
      } withSQLConf(
          SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
          SQLConf.CASE_SENSITIVE.key -> "false",
          // `arr[0]` of an empty array is NULL.
          SQLConf.ANSI_ENABLED.key -> "false",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage,
          SQLConf.CODEGEN_FACTORY_MODE.key -> factoryMode,
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString) {
        val q = sql(s"SELECT arr.a, $view.arr.`b`, arr.o.x, arr.os[0].x, arr[0].os.x FROM $view")
        assert(q.schema.map(_.dataType) == Seq(
          ArrayType(LongType), ArrayType(StringType), ArrayType(IntegerType),
          ArrayType(IntegerType, containsNull = false),
          ArrayType(IntegerType, containsNull = false)))
        // The RDD check goes through a deserializer the single-pass analyzer does not support.
        QueryTest.checkAnswer(q, Seq(
          Row(Seq(1L, null, 2L), Seq("x", null, null), Seq(3, null, null), Seq(4, 5), Seq(4, 5)),
          Row(Nil, Nil, Nil, null, null),
          Row(null, null, null, null, null)), checkToRDD = false)
        QueryTest.checkAnswer(
          spark.table(view).select(col("arr.a"), col("arr").getField("b"), col("arr")("o")("x")),
          Seq(
            Row(Seq(1L, null, 2L), Seq("x", null, null), Seq(3, null, null)),
            Row(Nil, Nil, Nil),
            Row(null, null, null)), checkToRDD = false)
        val missing = intercept[AnalysisException](
          spark.table(view).select(col("arr").getField("missing")))
        assert(missing.getCondition == "FIELD_NOT_FOUND")
        assert(missing.messageParameters ==
          Map("fieldName" -> "`missing`", "fields" -> "`A`, `b`, `o`, `os`"))
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
          QueryTest.checkAnswer(
            sql(s"SELECT arr.A FROM $view WHERE size(arr) > 0"), Seq(Row(Seq(1L, null, 2L))),
            checkToRDD = false)
          // The analyzers report different errors, for a STRUCT as well.
          val e = intercept[AnalysisException](sql(s"SELECT arr.a FROM $view"))
          assert(e.getCondition ==
            (if (singlePass) "UNRESOLVED_COLUMN.WITH_SUGGESTION" else "FIELD_NOT_FOUND"))
        }
      }
    }
  }

  test("array with column name") {
    val df = Seq((0, 1)).toDF("a", "b")
    val row = df.select(array("a", "b")).first()

    val expectedType = ArrayType(IntegerType, containsNull = false)
    assert(row.schema(0).dataType === expectedType)
    assert(row.getAs[Seq[Int]](0) === Seq(0, 1))
  }

  test("array with column expression") {
    val df = Seq((0, 1)).toDF("a", "b")
    val row = df.select(array(col("a"), col("b") + col("b"))).first()

    val expectedType = ArrayType(IntegerType, containsNull = false)
    assert(row.schema(0).dataType === expectedType)
    assert(row.getSeq[Int](0) === Seq(0, 2))
  }

  test("map with column expressions") {
    val df = Seq(1 -> "a").toDF("a", "b")
    val row = df.select(map($"a" + 1, $"b")).first()

    val expectedType = MapType(IntegerType, StringType, valueContainsNull = true)
    assert(row.schema(0).dataType === expectedType)
    assert(row.getMap[Int, String](0) === Map(2 -> "a"))
  }

  test("map with arrays") {
    val df1 = Seq((Seq(1, 2), Seq("a", "b"))).toDF("k", "v")
    val expectedType = MapType(IntegerType, StringType, valueContainsNull = true)
    val row = df1.select(map_from_arrays($"k", $"v")).first()
    assert(row.schema(0).dataType === expectedType)
    assert(row.getMap[Int, String](0) === Map(1 -> "a", 2 -> "b"))
    checkAnswer(df1.select(map_from_arrays($"k", $"v")), Seq(Row(Map(1 -> "a", 2 -> "b"))))

    val df2 = Seq((Seq(1, 2), Seq(null, "b"))).toDF("k", "v")
    checkAnswer(df2.select(map_from_arrays($"k", $"v")), Seq(Row(Map(1 -> null, 2 -> "b"))))

    val df3 = Seq((null, null)).toDF("k", "v")
    checkAnswer(df3.select(map_from_arrays($"k", $"v")), Seq(Row(null)))

    val df4 = Seq((1, "a")).toDF("k", "v")
    checkError(
      exception = intercept[AnalysisException] {
        df4.select(map_from_arrays($"k", $"v"))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"map_from_arrays(k, v)\"",
        "paramIndex" -> "first",
        "requiredType" -> "\"ARRAY\"",
        "inputSql" -> "\"k\"",
        "inputType" -> "\"INT\""
      ),
      queryContext = Array(
        ExpectedContext(
          fragment = "map_from_arrays",
          callSitePattern = getCurrentClassCallSitePattern))
    )

    val df5 = Seq((Seq("a", null), Seq(1, 2))).toDF("k", "v")
    checkError(
      exception = intercept[SparkRuntimeException] {
        df5.select(map_from_arrays($"k", $"v")).collect()
      },
      condition = "NULL_MAP_KEY",
      parameters = Map.empty
    )

    val df6 = Seq((Seq(1, 2), Seq("a"))).toDF("k", "v")
    val msg2 = intercept[Exception] {
      df6.select(map_from_arrays($"k", $"v")).collect()
    }.getMessage
    assert(msg2.contains("The key array and value array of MapData must have the same length"))
  }

  test("struct with column name") {
    val df = Seq((1, "str")).toDF("a", "b")
    val row = df.select(struct("a", "b")).first()

    val expectedType = StructType(Seq(
      StructField("a", IntegerType, nullable = false),
      StructField("b", StringType)
    ))
    assert(row.schema(0).dataType === expectedType)
    assert(row.getAs[Row](0) === Row(1, "str"))
  }

  test("struct with column expression") {
    val df = Seq((1, "str")).toDF("a", "b")
    val row = df.select(struct((col("a") * 2).as("c"), col("b"))).first()

    val expectedType = StructType(Seq(
      StructField("c", IntegerType, nullable = false),
      StructField("b", StringType)
    ))
    assert(row.schema(0).dataType === expectedType)
    assert(row.getAs[Row](0) === Row(2, "str"))
  }

  test("struct with column expression to be automatically named") {
    val df = Seq((1, "str")).toDF("a", "b")
    val result = df.select(struct((col("a") * 2), col("b")))

    val expectedType = StructType(Seq(
      StructField("col1", IntegerType, nullable = false),
      StructField("b", StringType)
    ))
    assert(result.first().schema(0).dataType === expectedType)
    checkAnswer(result, Row(Row(2, "str")))
  }

  test("struct with literal columns") {
    val df = Seq((1, "str1"), (2, "str2")).toDF("a", "b")
    val result = df.select(struct((col("a") * 2), lit(5.0)))

    val expectedType = StructType(Seq(
      StructField("col1", IntegerType, nullable = false),
      StructField("col2", DoubleType, nullable = false)
    ))

    assert(result.first().schema(0).dataType === expectedType)
    checkAnswer(result, Seq(Row(Row(2, 5.0)), Row(Row(4, 5.0))))
  }

  test("struct with all literal columns") {
    val df = Seq((1, "str1"), (2, "str2")).toDF("a", "b")
    val result = df.select(struct(lit("v"), lit(5.0)))

    val expectedType = StructType(Seq(
      StructField("col1", StringType, nullable = false),
      StructField("col2", DoubleType, nullable = false)
    ))

    assert(result.first().schema(0).dataType === expectedType)
    checkAnswer(result, Seq(Row(Row("v", 5.0)), Row(Row("v", 5.0))))
  }

  test("constant functions") {
    checkAnswer(
      sql("SELECT E()"),
      Row(scala.math.E)
    )
    checkAnswer(
      sql("SELECT PI()"),
      Row(scala.math.Pi)
    )
  }

  test("bitwise_not") {
    checkAnswer(
      testData2.select(bitwiseNOT($"a"), bitwise_not($"a")),
      testData2.collect().toSeq.map(r => Row(~r.getInt(0), ~r.getInt(0))))
  }

  test("bit_count") {
    checkAnswer(testData2.select(bit_count($"a")), testData2.selectExpr("bit_count(a)"))
  }

  test("bit_get") {
    checkAnswer(
      testData2.select(bit_get($"a", lit(0)), bit_get($"a", lit(1)), bit_get($"a", lit(2))),
      testData2.selectExpr("bit_get(a, 0)", "bit_get(a, 1)", "bit_get(a, 2)"))
  }

  test("getbit") {
    checkAnswer(
      testData2.select(getbit($"a", lit(0)), getbit($"a", lit(1)), getbit($"a", lit(2))),
      testData2.selectExpr("getbit(a, 0)", "getbit(a, 1)", "getbit(a, 2)"))
  }

  test("bin") {
    val df = Seq[(Integer, Integer)]((12, null)).toDF("a", "b")
    checkAnswer(
      df.select(bin("a"), bin("b")),
      Row("1100", null))
    checkAnswer(
      df.selectExpr("bin(a)", "bin(b)"),
      Row("1100", null))
  }

  test("ifnull function") {
    val df = Seq[Integer](null).toDF("a")
    checkAnswer(df.selectExpr("ifnull(a, 8)"), Seq(Row(8)))
    checkAnswer(df.select(ifnull(col("a"), lit(8))), Seq(Row(8)))
  }

  test("isnotnull function") {
    val df = Seq[Integer](null).toDF("a")
    checkAnswer(df.selectExpr("isnotnull(a)"), Seq(Row(false)))
    checkAnswer(df.select(isnotnull(col("a"))), Seq(Row(false)))
  }

  test("nullif function") {
    Seq(true, false).foreach { alwaysInlineCommonExpr =>
      withSQLConf(SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> alwaysInlineCommonExpr.toString) {
        Seq(
          "SELECT NULLIF(1, 1)" -> Seq(Row(null)),
          "SELECT NULLIF(1, 2)" -> Seq(Row(1)),
          "SELECT NULLIF(NULL, 1)" -> Seq(Row(null)),
          "SELECT NULLIF(1, NULL)" -> Seq(Row(1)),
          "SELECT NULLIF(NULL, NULL)" -> Seq(Row(null)),
          "SELECT NULLIF('abc', 'abc')" -> Seq(Row(null)),
          "SELECT NULLIF('abc', 'xyz')" -> Seq(Row("abc")),
          "SELECT NULLIF(id, 1) " +
            "FROM range(10) " +
            "GROUP BY NULLIF(id, 1)" -> Seq(Row(null), Row(2), Row(3), Row(4), Row(5), Row(6),
            Row(7), Row(8), Row(9), Row(0)),
          "SELECT NULLIF(id, 1), COUNT(*)" +
            "FROM range(10) " +
            "GROUP BY NULLIF(id, 1) " +
            "HAVING COUNT(*) > 1" -> Seq.empty[Row]
        ).foreach {
          case (sqlText, expected) => checkAnswer(sql(sqlText), expected)
        }

        checkError(
         exception = intercept[AnalysisException] {
           sql("SELECT NULLIF(id, 1), COUNT(*) " +
             "FROM range(10) " +
             "GROUP BY NULLIF(id, 2)")
         },
         condition = "MISSING_AGGREGATION",
         parameters = Map(
           "expression" -> "\"id\"",
           "expressionAnyValue" -> "\"any_value(id)\"")
        )

        val nestedDf = Seq("error_multiple_providers", "openai")
          .toDF("provider")
          .select(struct(col("provider")).as("c"))
        checkAnswer(
          nestedDf.select(nullif(col("c.provider"), lower(lit("ERROR_MULTIPLE_PROVIDERS")))),
          Seq(Row(null), Row("openai")))
      }
    }
  }

  test("nullif keeps the coerced type of its first argument") {
    Seq(true, false).foreach { alwaysInlineCommonExpr =>
      Seq(true, false).foreach { ansiEnabled =>
        withSQLConf(
          SQLConf.ALWAYS_INLINE_COMMON_EXPR.key -> alwaysInlineCommonExpr.toString,
          SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString,
          SQLConf.CONCAT_BINARY_AS_STRING.key -> "true") {
          // The analyzers apply different comparison coercions to binary concat. Exercise result
          // typing under each analyzer independently. Pure single-pass does not support the RDD
          // deserialization check performed by the suite's checkAnswer helper.
          Seq(false, true).foreach { singlePassResolverEnabled =>
            withSQLConf(
              SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
              SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
              SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key ->
                singlePassResolverEnabled.toString) {
              QueryTest.checkAnswer(
                sql("SELECT nullif(concat(X'61', X'62'), 'z')"),
                Row("ab") :: Nil,
                checkToRDD = false)
            }
          }

          val result = sql("SELECT nullif(1, 2.1D)")
          checkAnswer(result, Row(1))
          assert(result.schema.head.dataType == IntegerType)
        }
      }
    }
  }

  test("SPARK-62540: nullifzero evaluates a nondeterministic input once") {
    // Reading the input twice, once to compare it with zero and once to return it, gave each read
    // its own identically seeded generator. The second read skips a draw on every row where the
    // first is zero, so the two fall out of step and 0 comes back. A single partition makes both
    // queries draw the same sequence, and `id` is selected alongside because `checkAnswer` compares
    // rows as a bag. The interpreted path and both code generation paths have code of their own.
    Seq(("false", "NO_CODEGEN"), ("false", "CODEGEN_ONLY"), ("true", "CODEGEN_ONLY")).foreach {
      case (wholeStage, factoryMode) =>
        withSQLConf(
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage,
          SQLConf.CODEGEN_FACTORY_MODE.key -> factoryMode,
          SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "true") {
          val df = spark.range(0, 20, 1, 1)
          val draws = df.selectExpr("id", "CAST(rand(0) * 2 AS INT)").collect()
          checkAnswer(
            df.selectExpr("id", "nullifzero(CAST(rand(0) * 2 AS INT))"),
            draws.map(r => Row(r.getLong(0), if (r.getInt(1) == 0) null else r.getInt(1))).toSeq)
          // Two calls on inputs of one type compare them alike, which subexpression elimination
          // must not share, and an input that reads a lambda variable is read once too.
          val calls = df.selectExpr(
            "nullifzero(CAST(rand(1) * 2 AS INT))",
            "nullifzero(CAST(rand(2) * 2 AS INT))",
            "transform(sequence(1, 20), x -> nullifzero(CAST(rand(3) * 2 AS INT) + x * 0))")
          calls.collect().foreach { r =>
            assert(r.get(0) != 0 && r.get(1) != 0 && !r.getSeq[Any](2).contains(0), r)
          }
        }
    }
  }

  test("SPARK-62540: nullifzero on a nondeterministic input keeps the other filters pushed down") {
    // The input is read where the function is evaluated. Evaluating it in a projection under the
    // filter instead would make that projection nondeterministic, and `p = 1` would no longer
    // reach the scan as a partition filter.
    withTable("t") {
      sql("CREATE TABLE t (v INT, p INT) USING parquet PARTITIONED BY (p)")
      val df = sql(
        "SELECT v FROM t WHERE p = 1 AND nullifzero(CAST(rand(0) * 2 AS INT)) IS NOT NULL")
      val scan = df.queryExecution.sparkPlan.collectFirst { case s: FileSourceScanExec => s }.get
      assert(scan.partitionFilters.nonEmpty, s"no partition filter in ${df.queryExecution}")
    }
  }

  test("SPARK-62540: nullifzero reads a nondeterministic scalar subquery once") {
    // The two copies of the subquery get different expression IDs in analysis. Inlined as its
    // expression, the subquery is evaluated on every row, where two reads fall out of step.
    withSQLConf(SQLConf.OPTIMIZE_ONE_ROW_RELATION_SUBQUERY.key -> "true") {
      checkAnswer(
        sql("SELECT count(*) FROM (SELECT nullifzero((SELECT CAST(rand(0) * 2 AS INT))) AS v " +
          "FROM range(0, 1000, 1, 1)) WHERE v = 0"),
        Row(0))
    }
  }

  test("equal_null function") {
    val df = Seq[(Integer, Integer)]((null, 8)).toDF("a", "b")
    checkAnswer(df.selectExpr("equal_null(a, b)"), Seq(Row(false)))
    checkAnswer(df.select(equal_null(col("a"), col("b"))), Seq(Row(false)))

    checkAnswer(df.selectExpr("equal_null(a, a)"), Seq(Row(true)))
    checkAnswer(df.select(equal_null(col("a"), col("a"))), Seq(Row(true)))
  }

  test("nullifzero function") {
    withTable("t") {
      // Here we exercise a non-nullable, non-foldable column.
      sql("create table t(col int not null) using csv")
      sql("insert into t values (0)")
      val df = sql("select col from t")
      checkAnswer(df.select(nullifzero($"col")), Seq(Row(null)))
    }
    // Here we exercise invalid cases including types that do not support ordering.
    val df = Seq((0)).toDF("a")
    var expr = nullifzero(map(lit(1), lit("a")))
    checkError(
      intercept[AnalysisException](df.select(expr)),
      condition = "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES",
      parameters = Map(
        "left" -> "\"MAP<INT, STRING>\"",
        "right" -> "\"INT\"",
        "sqlExpr" -> "\"(map(1, a) = 0)\""),
      context = ExpectedContext(
        contextType = QueryContextType.DataFrame,
        fragment = "nullifzero",
        objectType = "",
        objectName = "",
        callSitePattern = "",
        startIndex = 0,
        stopIndex = 0))
    expr = nullifzero(array(lit(1), lit(2)))
    checkError(
      intercept[AnalysisException](df.select(expr)),
      condition = "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES",
      parameters = Map(
        "left" -> "\"ARRAY<INT>\"",
        "right" -> "\"INT\"",
        "sqlExpr" -> "\"(array(1, 2) = 0)\""),
      context = ExpectedContext(
        contextType = QueryContextType.DataFrame,
        fragment = "nullifzero",
        objectType = "",
        objectName = "",
        callSitePattern = "",
        startIndex = 0,
        stopIndex = 0))
    expr = nullifzero(Column(Literal.create(20201231, DateType)))
    checkError(
      intercept[AnalysisException](df.select(expr)),
      condition = "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES",
      parameters = Map(
        "left" -> "\"DATE\"",
        "right" -> "\"INT\"",
        "sqlExpr" ->  "\"(DATE '+57279-02-03' = 0)\""),
      context = ExpectedContext(
        contextType = QueryContextType.DataFrame,
        fragment = "nullifzero",
        objectType = "",
        objectName = "",
        callSitePattern = "",
        startIndex = 0,
        stopIndex = 0))
  }

  test("nvl") {
    val df = Seq[(Integer, Integer)]((null, 8)).toDF("a", "b")
    checkAnswer(df.selectExpr("nvl(a, b)"), Seq(Row(8)))
    checkAnswer(df.select(nvl(col("a"), col("b"))), Seq(Row(8)))

    checkAnswer(df.selectExpr("nvl(b, a)"), Seq(Row(8)))
    checkAnswer(df.select(nvl(col("b"), col("a"))), Seq(Row(8)))
  }

  test("nvl2") {
    val df = Seq[(Integer, Integer, Integer)]((null, 8, 9)).toDF("a", "b", "c")
    checkAnswer(df.selectExpr("nvl2(a, b, c)"), Seq(Row(9)))
    checkAnswer(df.select(nvl2(col("a"), col("b"), col("c"))), Seq(Row(9)))

    checkAnswer(df.selectExpr("nvl2(b, a, c)"), Seq(Row(null)))
    checkAnswer(df.select(nvl2(col("b"), col("a"), col("c"))), Seq(Row(null)))
  }

  test("randstr function") {
    withTable("t") {
      sql("create table t(col int not null) using csv")
      sql("insert into t values (0)")
      val df = sql("select col from t")
      checkAnswer(
        df.select(randstr(lit(5), lit(0)).alias("x")).select(length(col("x"))),
        Seq(Row(5)))
      // The random seed is optional.
      checkAnswer(
        df.select(randstr(lit(5)).alias("x")).select(length(col("x"))),
        Seq(Row(5)))
    }
    // Here we exercise some error cases.
    val df = Seq((0)).toDF("a")
    var expr = randstr(lit(10), lit("a"))
    checkError(
      intercept[ExtendedAnalysisException](df.select(expr).collect()),
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"randstr(10, a)\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"a\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "(\"INT\" or \"BIGINT\")"),
      context = ExpectedContext(
        contextType = QueryContextType.DataFrame,
        fragment = "randstr",
        objectType = "",
        objectName = "",
        callSitePattern = "",
        startIndex = 0,
        stopIndex = 0))
    expr = randstr(col("a"), lit(10))
    checkError(
      intercept[AnalysisException](df.select(expr)),
      condition = "DATATYPE_MISMATCH.NON_FOLDABLE_INPUT",
      parameters = Map(
        "inputName" -> "`length`",
        "inputType" -> "integer",
        "inputExpr" -> "\"a\"",
        "sqlExpr" -> "\"randstr(a, 10)\""),
      context = ExpectedContext(
        contextType = QueryContextType.DataFrame,
        fragment = "randstr",
        objectType = "",
        objectName = "",
        callSitePattern = "",
        startIndex = 0,
        stopIndex = 0))
    expr = randstr(lit(-1), lit(0))
    checkError(
      intercept[AnalysisException](df.select(expr)),
      condition = "DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE",
      parameters = Map(
        "sqlExpr" -> "\"randstr(-1, 0)\"",
        "exprName" -> "`length`",
        "valueRange" -> "[0, 2147483647]",
        "currentValue" -> "-1"),
      context = ExpectedContext(
        contextType = QueryContextType.DataFrame,
        fragment = "randstr",
        objectType = "",
        objectName = "",
        callSitePattern = "",
        startIndex = 0,
        stopIndex = 0))
  }

  test("uniform with integral bounds includes both ends of the range") {
    def stats(): DataFrame = spark.range(1000)
      .select(uniform(lit(-1), lit(1), lit(0)).alias("x"))
      .selectExpr("min(x)", "max(x)", "count(DISTINCT x)")
    // The flag is captured when the DataFrame is analyzed, not when it runs. Build both
    // DataFrames in each pass, so that each pass optimizes them under its own flag value.
    Seq("false", "true").foreach { flag =>
      val closed = stats()
      val legacy = withSQLConf(SQLConf.LEGACY_UNIFORM_INTEGRAL_TRUNCATE.key -> "true") {
        stats()
      }
      withSQLConf(SQLConf.LEGACY_UNIFORM_INTEGRAL_TRUNCATE.key -> flag) {
        checkAnswer(closed, Row(-1, 1, 3))
        checkAnswer(legacy, Row(0, 0, 1))
      }
    }
  }

  test("uniform reads its bounds after the optimizer gives them their query values") {
    Seq("true", "false").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        Seq("CAST", "try_cast").foreach { castFunction =>
          val bound = s"datediff($castFunction('today' AS DATE), DATE'2020-01-01')"
          checkAnswer(sql(s"SELECT uniform(0, $bound, 0) IS NOT NULL"), Row(true))
        }
      }
    }
  }

  test("uniform with a typed NULL bound folds to NULL") {
    def draws(df: DataFrame): Int = df.queryExecution.optimizedPlan.flatMap { p =>
      p.expressions.flatMap(_.collect { case _: UniformIntegralDraw => 1 })
    }.sum
    // A filter on the NULL draw prunes the scan.
    val filtered = sql("SELECT * FROM range(10) WHERE uniform(CAST(NULL AS INT), 10, 0) > 5")
    assert(draws(filtered) == 0)
    assert(filtered.queryExecution.optimizedPlan.isInstanceOf[LocalRelation],
      filtered.queryExecution.optimizedPlan)
    checkAnswer(filtered, Seq.empty)
    // A projection of the NULL draw is deterministic, so a filter above it is pushed below it.
    val projected = sql(
      "SELECT * FROM (SELECT id, uniform(CAST(NULL AS INT), 10, 0) AS u FROM range(10)) " +
        "WHERE id = 1")
    assert(draws(projected) == 0)
    assert(projected.queryExecution.optimizedPlan.collectFirst {
      case Project(_, _: Filter) => true
    }.isDefined, projected.queryExecution.optimizedPlan)
    checkAnswer(projected, Row(1L, null))
    // The NULL bound folds the call before constant folding evaluates the failing bound.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      checkAnswer(sql("SELECT uniform(CAST(NULL AS INT), 1 DIV 0, 0)"), Row(null))
    }
  }

  test("uniform with a bound that overflows fails when the query runs") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val df = sql("SELECT uniform(0, 2147483647 + 1, 0) AS u")
      checkError(
        exception = intercept[SparkArithmeticException](df.collect()),
        condition = "ARITHMETIC_OVERFLOW",
        parameters = Map(
          "message" -> "overflow",
          "alternative" -> " Use 'try_add' to tolerate overflow and return NULL instead.",
          "config" -> "\"spark.sql.ansi.enabled\""),
        context = ExpectedContext(fragment = "2147483647 + 1", start = 18, stop = 31))
    }
  }

  test("uniform with a current-time bound reads cached data") {
    val query = "SELECT uniform(0, unix_timestamp(), 7) AS u FROM range(100)"
    val cached = sql(query)
    cached.cache()
    try {
      assert(spark.sharedState.cacheManager.lookupCachedData(sql(query)).isDefined)
    } finally {
      cached.unpersist(blocking = true)
    }
  }

  test("uniform cached under one legacy flag value is not reused under the other") {
    val query = "SELECT uniform(1, 10, 42) AS u FROM range(100)"
    def maxOf(df: DataFrame): DataFrame = df.agg(max("u"))
    Seq(("true", 9, 10), ("false", 10, 9)).foreach { case (cachedFlag, cachedMax, otherMax) =>
      val otherFlag = (!cachedFlag.toBoolean).toString
      val cached = withSQLConf(SQLConf.LEGACY_UNIFORM_INTEGRAL_TRUNCATE.key -> cachedFlag) {
        spark.sql(query)
      }
      cached.cache()
      try {
        checkAnswer(maxOf(cached), Row(cachedMax))
        withSQLConf(SQLConf.LEGACY_UNIFORM_INTEGRAL_TRUNCATE.key -> otherFlag) {
          checkAnswer(maxOf(spark.sql(query)), Row(otherMax))
        }
        val otherSession = spark.newSession()
        otherSession.conf.set(SQLConf.LEGACY_UNIFORM_INTEGRAL_TRUNCATE.key, otherFlag)
        checkAnswer(maxOf(otherSession.sql(query)), Row(otherMax))
      } finally {
        cached.unpersist(blocking = true)
      }
    }
  }

  test("uniform function") {
    withTable("t") {
      sql("create table t(col int not null) using csv")
      sql("insert into t values (0)")
      val df = sql("select col from t")
      checkAnswer(
        df.select(uniform(lit(10), lit(20), lit(0)).alias("x")).selectExpr("x > 5"),
        Seq(Row(true)))
      // The random seed is optional.
      checkAnswer(
        df.select(uniform(lit(10), lit(20)).alias("x")).selectExpr("x > 5"),
        Seq(Row(true)))
    }
    // Here we exercise some error cases.
    val df = Seq((0)).toDF("a")
    var expr = uniform(lit(10), lit("a"), lit(1))
    checkError(
      intercept[AnalysisException](df.select(expr)),
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"uniform(10, a, 1)\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"a\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"NUMERIC\""),
      context = ExpectedContext(
        contextType = QueryContextType.DataFrame,
        fragment = "uniform",
        objectType = "",
        objectName = "",
        callSitePattern = "",
        startIndex = 0,
        stopIndex = 0))
    expr = uniform(col("a"), lit(10), lit(1))
    checkError(
      intercept[AnalysisException](df.select(expr)),
      condition = "DATATYPE_MISMATCH.NON_FOLDABLE_INPUT",
      parameters = Map(
        "inputName" -> "`min`",
        "inputType" -> "integer or floating-point",
        "inputExpr" -> "\"a\"",
        "sqlExpr" -> "\"uniform(a, 10, 1)\""),
      context = ExpectedContext(
        contextType = QueryContextType.DataFrame,
        fragment = "uniform",
        objectType = "",
        objectName = "",
        callSitePattern = "",
        startIndex = 0,
        stopIndex = 0))
  }

  test("zeroifnull function") {
    withTable("t") {
      // Here we exercise a non-nullable, non-foldable column.
      sql("create table t(col int not null) using csv")
      sql("insert into t values (0)")
      val df = sql("select col from t")
      checkAnswer(df.select(zeroifnull($"col")), Seq(Row(0)))
    }
    // Here we exercise invalid cases including types that do not support ordering.
    val df = Seq((0)).toDF("a")
    var expr = zeroifnull(map(lit(1), lit("a")))
    checkError(
      intercept[AnalysisException](df.select(expr)),
      condition = "DATATYPE_MISMATCH.DATA_DIFF_TYPES",
      parameters = Map(
        "functionName" -> "`coalesce`",
        "dataType" -> "(\"MAP<INT, STRING>\" or \"INT\")",
        "sqlExpr" -> "\"coalesce(map(1, a), 0)\""),
      context = ExpectedContext(
        contextType = QueryContextType.DataFrame,
        fragment = "zeroifnull",
        objectType = "",
        objectName = "",
        callSitePattern = "",
        startIndex = 0,
        stopIndex = 0))
    expr = zeroifnull(array(lit(1), lit(2)))
    checkError(
      intercept[AnalysisException](df.select(expr)),
      condition = "DATATYPE_MISMATCH.DATA_DIFF_TYPES",
      parameters = Map(
        "functionName" -> "`coalesce`",
        "dataType" -> "(\"ARRAY<INT>\" or \"INT\")",
        "sqlExpr" -> "\"coalesce(array(1, 2), 0)\""),
      context = ExpectedContext(
        contextType = QueryContextType.DataFrame,
        fragment = "zeroifnull",
        objectType = "",
        objectName = "",
        callSitePattern = "",
        startIndex = 0,
        stopIndex = 0))
    expr = zeroifnull(Column(Literal.create(20201231, DateType)))
    checkError(
      intercept[AnalysisException](df.select(expr)),
      condition = "DATATYPE_MISMATCH.DATA_DIFF_TYPES",
      parameters = Map(
        "functionName" -> "`coalesce`",
        "dataType" -> "(\"DATE\" or \"INT\")",
        "sqlExpr" -> "\"coalesce(DATE '+57279-02-03', 0)\""),
      context = ExpectedContext(
        contextType = QueryContextType.DataFrame,
        fragment = "zeroifnull",
        objectType = "",
        objectName = "",
        callSitePattern = "",
        startIndex = 0,
        stopIndex = 0))
  }

  test("misc md5 function") {
    val df = Seq(("ABC", Array[Byte](1, 2, 3, 4, 5, 6))).toDF("a", "b")
    checkAnswer(
      df.select(md5($"a"), md5($"b")),
      Row("902fbdd2b1df0c4f70b4a5d23525e932", "6ac1e56bc78f031059be7be854522c4c"))

    checkAnswer(
      df.selectExpr("md5(a)", "md5(b)"),
      Row("902fbdd2b1df0c4f70b4a5d23525e932", "6ac1e56bc78f031059be7be854522c4c"))
  }

  test("misc sha1 function") {
    val df = Seq(("ABC", "ABC".getBytes(StandardCharsets.UTF_8))).toDF("a", "b")
    checkAnswer(
      df.select(sha1($"a"), sha1($"b")),
      Row("3c01bdbb26f358bab27f267924aa2c9a03fcfdb8", "3c01bdbb26f358bab27f267924aa2c9a03fcfdb8"))

    val dfEmpty = Seq(("", "".getBytes(StandardCharsets.UTF_8))).toDF("a", "b")
    checkAnswer(
      dfEmpty.selectExpr("sha1(a)", "sha1(b)"),
      Row("da39a3ee5e6b4b0d3255bfef95601890afd80709", "da39a3ee5e6b4b0d3255bfef95601890afd80709"))
  }

  test("misc sha2 function") {
    val df = Seq(("ABC", Array[Byte](1, 2, 3, 4, 5, 6))).toDF("a", "b")
    checkAnswer(
      df.select(sha2($"a", 256), sha2($"b", 256)),
      Row("b5d4045c3f466fa91fe2cc6abe79232a1a57cdf104f7a26e716e0a1e2789df78",
        "7192385c3c0605de55bb9476ce1d90748190ecb32a8eed7f5207b30cf6a1fe89"))

    checkAnswer(
      df.selectExpr("sha2(a, 256)", "sha2(b, 256)"),
      Row("b5d4045c3f466fa91fe2cc6abe79232a1a57cdf104f7a26e716e0a1e2789df78",
        "7192385c3c0605de55bb9476ce1d90748190ecb32a8eed7f5207b30cf6a1fe89"))

    intercept[IllegalArgumentException] {
      df.select(sha2($"a", 1024))
    }
  }

  test("misc crc32 function") {
    val df = Seq(("ABC", Array[Byte](1, 2, 3, 4, 5, 6))).toDF("a", "b")
    checkAnswer(
      df.select(crc32($"a"), crc32($"b")),
      Row(2743272264L, 2180413220L))

    checkAnswer(
      df.selectExpr("crc32(a)", "crc32(b)"),
      Row(2743272264L, 2180413220L))
  }

  test("misc xxh3_64 and xxh3_128 function") {
    val df = Seq(("ABC", Array[Byte](1, 2, 3, 4, 5, 6))).toDF("a", "b")
    checkAnswer(
      df.select(xxh3_64($"a"), xxh3_64($"b")),
      Row(2615927343983396622L, -4044731995552965649L))
    checkAnswer(
      df.select(xxh3_128($"a"), xxh3_128($"b")),
      Row("9e947f00ecd6acb2244da40f405c870e", "866737830f560dbf3e1f439d2d785f44"))

    checkAnswer(
      df.selectExpr("xxh3_64(a)", "xxh3_64(b)"),
      Row(2615927343983396622L, -4044731995552965649L))
    checkAnswer(
      df.selectExpr("xxh3_128(a)", "xxh3_128(b)"),
      Row("9e947f00ecd6acb2244da40f405c870e", "866737830f560dbf3e1f439d2d785f44"))
  }

  test("SPARK-61770: misc farm_fingerprint function") {
    val df = Seq(("ABC", Array[Byte](1, 2, 3, 4, 5, 6)), (null, null))
      .toDF("a", "b")
    val expected = Seq(Row(228873345217803866L, 8673355959317488908L), Row(null, null))
    checkAnswer(df.select(farm_fingerprint($"a"), farm_fingerprint($"b")), expected)
    checkAnswer(df.selectExpr("farm_fingerprint(a)", "farm_fingerprint(b)"), expected)
    // A string and its UTF-8 bytes produce the same fingerprint.
    checkAnswer(
      df.filter($"a".isNotNull).select(farm_fingerprint($"a".cast("binary"))),
      Row(228873345217803866L))
    // Non-ASCII text is hashed as UTF-8: the CJK string U+6570 U+636E, same value as its bytes.
    val cjk = new String(Array(0x6570, 0x636e), 0, 2)
    checkAnswer(Seq(cjk).toDF("s").select(farm_fingerprint($"s")), Row(-7555523796863189993L))
    // Collation is ignored: 'ABC' under UTF8_LCASE hashes like plain 'ABC', not like 'abc'.
    checkAnswer(
      sql("SELECT farm_fingerprint('ABC' COLLATE UTF8_LCASE), farm_fingerprint('abc')"),
      Row(228873345217803866L, 2640714258260161385L))
  }

  test("misc aes function") {
    val key32 = "abcdefghijklmnop12345678ABCDEFGH"
    val encryptedEcb = "9J3iZbIxnmaG+OIA9Amd+A=="
    val encryptedGcm = "y5la3muiuxN2suj6VsYXB+0XUFjtrUD0/zv5eDafsA3U"
    val encryptedCbc = "+MgyzJxhusYVGWCljk7fhhl6C6oUqWmtdqoaG93KvhY="
    val df1 = Seq("Spark").toDF()

    // Successful decryption of fixed values
    Seq(
      (key32, encryptedEcb, "ECB"),
      (key32, encryptedGcm, "GCM"),
      (key32, encryptedCbc, "CBC")).foreach {
      case (key, encryptedText, mode) =>
        checkAnswer(
          df1.selectExpr(
            s"cast(aes_decrypt(unbase64('$encryptedText'), '$key', '$mode') as string)"),
          Seq(Row("Spark")))
        checkAnswer(
          df1.selectExpr(
            s"cast(aes_decrypt(unbase64('$encryptedText'), binary('$key'), '$mode') as string)"),
          Seq(Row("Spark")))
    }
  }

  test("aes IV test function") {
    val key32 = "abcdefghijklmnop12345678ABCDEFGH"
    val gcmIv = "000000000000000000000000"
    val encryptedGcm = "AAAAAAAAAAAAAAAAQiYi+sRNYDAOTjdSEcYBFsAWPL1f"
    val cbcIv = "00000000000000000000000000000000"
    val encryptedCbc = "AAAAAAAAAAAAAAAAAAAAAPSd4mWyMZ5mhvjiAPQJnfg="
    val df1 = Seq("Spark").toDF()
    Seq(
      (key32, encryptedGcm, "GCM", gcmIv),
      (key32, encryptedCbc, "CBC", cbcIv)).foreach {
      case (key, ciphertext, mode, iv) =>
        checkAnswer(
          df1.selectExpr(s"cast(aes_decrypt(unbase64('$ciphertext'), " +
              s"'$key', '$mode', 'DEFAULT') as string)"),
          Seq(Row("Spark")))
        checkAnswer(
          df1.selectExpr(s"cast(aes_decrypt(unbase64('$ciphertext'), " +
            s"binary('$key'), '$mode', 'DEFAULT') as string)"),
          Seq(Row("Spark")))
        checkAnswer(
          df1.selectExpr(
            s"base64(aes_encrypt(value, '$key32', '$mode', 'DEFAULT', unhex('$iv')))"),
          Seq(Row(ciphertext)))
    }
  }

  test("aes IV and AAD test function") {
    val key32 = "abcdefghijklmnop12345678ABCDEFGH"
    val gcmIv = "000000000000000000000000"
    val aad = "This is an AAD mixed into the input"
    val encryptedGcm = "AAAAAAAAAAAAAAAAQiYi+sTLm7KD9UcZ2nlRdYDe/PX4"
    val df1 = Seq("Spark").toDF()
    Seq(
      (key32, encryptedGcm, "GCM", gcmIv, aad)).foreach {
      case (key, ciphertext, mode, iv, aad) =>
        checkAnswer(
          df1.selectExpr(s"cast(aes_decrypt(unbase64('$ciphertext'), " +
            s"'$key', '$mode', 'DEFAULT', '$aad') as string)"),
          Seq(Row("Spark")))
        checkAnswer(
          df1.selectExpr(s"cast(aes_decrypt(unbase64('$ciphertext'), " +
            s"binary('$key'), '$mode', 'DEFAULT', '$aad') as string)"),
          Seq(Row("Spark")))
        checkAnswer(
          df1.selectExpr(
            s"base64(aes_encrypt(value, '$key32', '$mode', 'DEFAULT', unhex('$iv'), '$aad'))"),
          Seq(Row(ciphertext)))
    }
  }

  test("misc aes ECB function") {
    val key16 = "abcdefghijklmnop"
    val key24 = "abcdefghijklmnop12345678"
    val key32 = "abcdefghijklmnop12345678ABCDEFGH"
    val encryptedText16 = "4Hv0UKCx6nfUeAoPZo1z+w=="
    val encryptedText24 = "NeTYNgA+PCQBN50DA//O2w=="
    val encryptedText32 = "9J3iZbIxnmaG+OIA9Amd+A=="
    val encryptedEmptyText16 = "jmTOhz8XTbskI/zYFFgOFQ=="
    val encryptedEmptyText24 = "9RDK70sHNzqAFRcpfGM5gQ=="
    val encryptedEmptyText32 = "j9IDsCvlYXtcVJUf4FAjQQ=="

    val df1 = Seq("Spark", "").toDF()

    // Successful encryption
    Seq(
      (key16, encryptedText16, encryptedEmptyText16, "ECB"),
      (key24, encryptedText24, encryptedEmptyText24, "ECB"),
      (key32, encryptedText32, encryptedEmptyText32, "ECB")).foreach {
      case (key, encryptedText, encryptedEmptyText, mode) =>
        checkAnswer(
          df1.selectExpr(s"base64(aes_encrypt(value, '$key', '$mode'))"),
          Seq(Row(encryptedText), Row(encryptedEmptyText)))
        checkAnswer(
          df1.selectExpr(s"base64(aes_encrypt(binary(value), '$key', '$mode'))"),
          Seq(Row(encryptedText), Row(encryptedEmptyText)))
    }

    // Encryption failure - input or key is null
    Seq(key16, key24, key32).foreach { key =>
      checkAnswer(
        df1.selectExpr(s"aes_encrypt(cast(null as string), '$key')"),
        Seq(Row(null), Row(null)))
      checkAnswer(
        df1.selectExpr(s"aes_encrypt(cast(null as binary), '$key')"),
        Seq(Row(null), Row(null)))
      checkAnswer(
        df1.selectExpr(s"aes_encrypt(cast(null as string), binary('$key'))"),
        Seq(Row(null), Row(null)))
      checkAnswer(
        df1.selectExpr(s"aes_encrypt(cast(null as binary), binary('$key'))"),
        Seq(Row(null), Row(null)))
    }
    checkAnswer(
      df1.selectExpr("aes_encrypt(value, cast(null as string))"),
      Seq(Row(null), Row(null)))
    checkAnswer(
      df1.selectExpr("aes_encrypt(value, cast(null as binary))"),
      Seq(Row(null), Row(null)))

    val df2 = Seq(
      (encryptedText16, encryptedText24, encryptedText32),
      (encryptedEmptyText16, encryptedEmptyText24, encryptedEmptyText32)
    ).toDF("value16", "value24", "value32")

    // Successful decryption
    Seq(
      ("value16", key16),
      ("value24", key24),
      ("value32", key32)).foreach {
      case (colName, key) =>
        checkAnswer(
          df2.selectExpr(s"cast(aes_decrypt(unbase64($colName), '$key', 'ECB') as string)"),
          Seq(Row("Spark"), Row("")))
        checkAnswer(
          df2.selectExpr(s"cast(aes_decrypt(unbase64($colName), binary('$key'), 'ECB') as string)"),
          Seq(Row("Spark"), Row("")))
    }

    // Decryption failure - input or key is null
    Seq(key16, key24, key32).foreach { key =>
      checkAnswer(
        df2.selectExpr(s"aes_decrypt(cast(null as binary), '$key')"),
        Seq(Row(null), Row(null)))
      checkAnswer(
        df2.selectExpr(s"aes_decrypt(cast(null as binary), binary('$key'))"),
        Seq(Row(null), Row(null)))
    }
    Seq("value16", "value24", "value32").foreach { colName =>
      checkAnswer(
        df2.selectExpr(s"aes_decrypt($colName, cast(null as string))"),
        Seq(Row(null), Row(null)))
      checkAnswer(
        df2.selectExpr(s"aes_decrypt($colName, cast(null as binary))"),
        Seq(Row(null), Row(null)))
    }
  }

  test("string function find_in_set") {
    val df = Seq(("abc,b,ab,c,def", "abc,b,ab,c,def")).toDF("a", "b")

    checkAnswer(
      df.selectExpr("find_in_set('ab', a)", "find_in_set('x', b)"),
      Row(3, 0))
  }

  test("conditional function: least") {
    checkAnswer(
      testData2.select(least(lit(-1), lit(0), col("a"), col("b"))).limit(1),
      Row(-1)
    )
    checkAnswer(
      sql("SELECT least(a, 2) as l from testData2 order by l"),
      Seq(Row(1), Row(1), Row(2), Row(2), Row(2), Row(2))
    )
  }

  test("conditional function: greatest") {
    checkAnswer(
      testData2.select(greatest(lit(2), lit(3), col("a"), col("b"))).limit(1),
      Row(3)
    )
    checkAnswer(
      sql("SELECT greatest(a, 2) as g from testData2 order by g"),
      Seq(Row(2), Row(2), Row(2), Row(2), Row(3), Row(3))
    )
  }

  test("pmod") {
    val intData = Seq((7, 3), (-7, 3)).toDF("a", "b")
    checkAnswer(
      intData.select(pmod($"a", $"b")),
      Seq(Row(1), Row(2))
    )
    checkAnswer(
      intData.select(pmod($"a", lit(3))),
      Seq(Row(1), Row(2))
    )
    checkAnswer(
      intData.select(pmod(lit(-7), $"b")),
      Seq(Row(2), Row(2))
    )
    checkAnswer(
      intData.selectExpr("pmod(a, b)"),
      Seq(Row(1), Row(2))
    )
    checkAnswer(
      intData.selectExpr("pmod(a, 3)"),
      Seq(Row(1), Row(2))
    )
    checkAnswer(
      intData.selectExpr("pmod(-7, b)"),
      Seq(Row(2), Row(2))
    )
    val doubleData = Seq((7.2, 4.1)).toDF("a", "b")
    checkAnswer(
      doubleData.select(pmod($"a", $"b")),
      Seq(Row(3.1000000000000005)) // same as hive
    )
    checkAnswer(
      doubleData.select(pmod(lit(2), lit(Int.MaxValue))),
      Seq(Row(2))
    )
  }

  test("array_sort with lambda functions") {

    spark.udf.register("fAsc", (x: Int, y: Int) => {
      if (x < y) -1
      else if (x == y) 0
      else 1
    })

    spark.udf.register("fDesc", (x: Int, y: Int) => {
      if (x < y) 1
      else if (x == y) 0
      else -1
    })

    spark.udf.register("fString", (x: String, y: String) => {
      if (x == null && y == null) 0
      else if (x == null) 1
      else if (y == null) -1
      else if (x < y) 1
      else if (x == y) 0
      else -1
    })

    spark.udf.register("fStringLength", (x: String, y: String) => {
      if (x == null && y == null) 0
      else if (x == null) 1
      else if (y == null) -1
      else if (x.length < y.length) -1
      else if (x.length == y.length) 0
      else 1
    })

    val df1 = Seq(Array[Int](3, 2, 5, 1, 2)).toDF("a")
    checkAnswer(
      df1.select(array_sort(col("a"), (x, y) => call_udf("fAsc", x, y))),
      Seq(
        Row(Seq(1, 2, 2, 3, 5)))
    )

    checkAnswer(
      df1.select(array_sort(col("a"), (x, y) => call_udf("fDesc", x, y))),
      Seq(
        Row(Seq(5, 3, 2, 2, 1)))
    )

    checkAnswer(
      df1.selectExpr("array_sort(a, (x, y) -> fAsc(x, y))"),
      Seq(
        Row(Seq(1, 2, 2, 3, 5)))
    )

    checkAnswer(
      df1.selectExpr("array_sort(a, (x, y) -> fDesc(x, y))"),
      Seq(
        Row(Seq(5, 3, 2, 2, 1)))
    )

    val df2 = Seq(Array[String]("bc", "ab", "dc")).toDF("a")
    checkAnswer(
      df2.select(array_sort(col("a"), (x, y) => call_udf("fString", x, y))),
      Seq(
        Row(Seq("dc", "bc", "ab")))
    )

    checkAnswer(
      df2.selectExpr("array_sort(a, (x, y) -> fString(x, y))"),
      Seq(
        Row(Seq("dc", "bc", "ab")))
    )

    val df3 = Seq(Array[String]("a", "abcd", "abc")).toDF("a")
    checkAnswer(
      df3.select(array_sort(col("a"), (x, y) => call_udf("fStringLength", x, y))),
      Seq(
        Row(Seq("a", "abc", "abcd")))
    )

    checkAnswer(
      df3.selectExpr("array_sort(a, (x, y) -> fStringLength(x, y))"),
      Seq(
        Row(Seq("a", "abc", "abcd")))
    )

    val df4 = Seq((Array[Array[Int]](Array(2, 3, 1), Array(4, 2, 1, 4),
      Array(1, 2)), "x")).toDF("a", "b")
    checkAnswer(
      df4.select(array_sort(col("a"), (x, y) => call_udf("fAsc", size(x), size(y)))),
      Seq(
        Row(Seq[Seq[Int]](Seq(1, 2), Seq(2, 3, 1), Seq(4, 2, 1, 4))))
    )

    checkAnswer(
      df4.selectExpr("array_sort(a, (x, y) -> fAsc(cardinality(x), cardinality(y)))"),
      Seq(
        Row(Seq[Seq[Int]](Seq(1, 2), Seq(2, 3, 1), Seq(4, 2, 1, 4))))
    )

    val df5 = Seq(Array[String]("bc", null, "ab", "dc")).toDF("a")
    checkAnswer(
      df5.select(array_sort(col("a"), (x, y) => call_udf("fString", x, y))),
      Seq(
        Row(Seq("dc", "bc", "ab", null)))
    )

    checkAnswer(
      df5.selectExpr("array_sort(a, (x, y) -> fString(x, y))"),
      Seq(
        Row(Seq("dc", "bc", "ab", null)))
    )

    spark.sql("drop temporary function fAsc")
    spark.sql("drop temporary function fDesc")
    spark.sql("drop temporary function fString")
    spark.sql("drop temporary function fStringLength")
  }

  test("SPARK-38130: array_sort with lambda of non-orderable items") {
    val df6 = Seq((Array[Map[String, Int]](Map("a" -> 1), Map("b" -> 2, "c" -> 3),
      Map()), "x")).toDF("a", "b")
    checkAnswer(
      df6.select(array_sort(col("a"), (x, y) => size(x) - size(y))),
      Seq(
        Row(Seq[Map[String, Int]](Map(), Map("a" -> 1), Map("b" -> 2, "c" -> 3))))
    )

    checkAnswer(
      df6.selectExpr("array_sort(a, (x, y) -> cardinality(x) - cardinality(y))"),
      Seq(
        Row(Seq[Map[String, Int]](Map(), Map("a" -> 1), Map("b" -> 2, "c" -> 3))))
    )
  }

  test("The given function only supports array input") {
    val df = Seq(1, 2, 3).toDF("a")
    checkError(
      exception = intercept[AnalysisException] {
        df.select(array_sort(col("a"), (x, y) => x - y))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> """"array_sort\(a, lambdafunction\(`-`\(x_\d+, y_\d+\), x_\d+, y_\d+\)\)"""",
        "paramIndex" -> "first",
        "requiredType" -> "\"ARRAY\"",
        "inputSql" -> "\"a\"",
        "inputType" -> "\"INT\""
      ),
      matchPVals = true,
      queryContext = Array(
        ExpectedContext(
          fragment = "array_sort",
          callSitePattern = getCurrentClassCallSitePattern))
    )
  }

  test("sort_array/array_sort functions") {
    val df = Seq(
      (Array[Int](2, 1, 3), Array("b", "c", "a")),
      (Array.empty[Int], Array.empty[String]),
      (null, null)
    ).toDF("a", "b")
    checkAnswer(
      df.select(sort_array($"a"), sort_array($"b")),
      Seq(
        Row(Seq(1, 2, 3), Seq("a", "b", "c")),
        Row(Seq.empty[Int], Seq.empty[String]),
        Row(null, null))
    )
    checkAnswer(
      df.select(sort_array($"a", false), sort_array($"b", false)),
      Seq(
        Row(Seq(3, 2, 1), Seq("c", "b", "a")),
        Row(Seq.empty[Int], Seq.empty[String]),
        Row(null, null))
    )
    checkAnswer(
      df.selectExpr("sort_array(a)", "sort_array(b)"),
      Seq(
        Row(Seq(1, 2, 3), Seq("a", "b", "c")),
        Row(Seq.empty[Int], Seq.empty[String]),
        Row(null, null))
    )
    checkAnswer(
      df.selectExpr("sort_array(a, true)", "sort_array(b, false)"),
      Seq(
        Row(Seq(1, 2, 3), Seq("c", "b", "a")),
        Row(Seq.empty[Int], Seq.empty[String]),
        Row(null, null))
    )

    val df2 = Seq((Array[Array[Int]](Array(2), Array(1), Array(2, 4), null), "x")).toDF("a", "b")
    checkAnswer(
      df2.selectExpr("sort_array(a, true)", "sort_array(a, false)"),
      Seq(
        Row(
          Seq[Seq[Int]](null, Seq(1), Seq(2), Seq(2, 4)),
          Seq[Seq[Int]](Seq(2, 4), Seq(2), Seq(1), null)))
    )

    val df3 = Seq(("xxx", "x")).toDF("a", "b")
    val error = intercept[AnalysisException] {
      df3.selectExpr("sort_array(a)").collect()
    }

    checkError(
      exception = error,
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"sort_array(a, true)\"",
        "paramIndex" -> "first",
        "requiredType" -> "\"ARRAY\"",
        "inputSql" -> "\"a\"",
        "inputType" -> "\"STRING\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 12, "sort_array(a)"))
    )

    val df4 = Seq((Array[Int](2, 1, 3), true), (Array.empty[Int], false)).toDF("a", "b")
    checkError(
      exception = intercept[AnalysisException] {
        df4.selectExpr("sort_array(a, b)").collect()
      },
      condition = "DATATYPE_MISMATCH.NON_FOLDABLE_INPUT",
      sqlState = "42K09",
      parameters = Map(
        "inputName" -> "`ascendingOrder`",
        "inputType" -> "\"BOOLEAN\"",
        "inputExpr" -> "\"b\"",
        "sqlExpr" -> "\"sort_array(a, b)\""),
      context = ExpectedContext(fragment = "sort_array(a, b)", start = 0, stop = 15)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df4.selectExpr("sort_array(a, 'A')").collect()
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      sqlState = "42K09",
      parameters = Map(
        "sqlExpr" -> "\"sort_array(a, A)\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"A\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"BOOLEAN\""),
      context = ExpectedContext(fragment = "sort_array(a, 'A')", start = 0, stop = 17)
    )

    checkAnswer(
      df.select(array_sort($"a"), array_sort($"b")),
      Seq(
        Row(Seq(1, 2, 3), Seq("a", "b", "c")),
        Row(Seq.empty[Int], Seq.empty[String]),
        Row(null, null))
    )
    checkAnswer(
      df.selectExpr("array_sort(a)", "array_sort(b)"),
      Seq(
        Row(Seq(1, 2, 3), Seq("a", "b", "c")),
        Row(Seq.empty[Int], Seq.empty[String]),
        Row(null, null))
    )

    checkAnswer(
      df2.selectExpr("array_sort(a)"),
      Seq(Row(Seq[Seq[Int]](Seq(1), Seq(2), Seq(2, 4), null)))
    )

    // scalastyle:off line.size.limit
    checkError(
      exception = intercept[AnalysisException] {
        df3.selectExpr("array_sort(a)").collect()
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      sqlState = None,
      parameters = Map(
        "sqlExpr" -> "\"array_sort(a, lambdafunction((IF(((left IS NULL) AND (right IS NULL)), 0, (IF((left IS NULL), 1, (IF((right IS NULL), -1, (IF((left < right), -1, (IF((left > right), 1, 0)))))))))), left, right))\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"a\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"ARRAY\""),
      context = ExpectedContext(
        fragment = "array_sort(a)",
        start = 0,
        stop = 12))
    // scalastyle:on line.size.limit
  }

  def testSizeOfArray(sizeOfNull: Any): Unit = {
    val df = Seq(
      (Seq[Int](1, 2), "x"),
      (Seq[Int](), "y"),
      (Seq[Int](1, 2, 3), "z"),
      (null, "empty")
    ).toDF("a", "b")

    checkAnswer(df.select(size($"a")), Seq(Row(2), Row(0), Row(3), Row(sizeOfNull)))
    checkAnswer(df.selectExpr("size(a)"), Seq(Row(2), Row(0), Row(3), Row(sizeOfNull)))
    checkAnswer(df.select(cardinality($"a")), Seq(Row(2L), Row(0L), Row(3L), Row(sizeOfNull)))
    checkAnswer(df.selectExpr("cardinality(a)"), Seq(Row(2L), Row(0L), Row(3L), Row(sizeOfNull)))
  }

  test("array size function - legacy") {
    if (!conf.ansiEnabled) {
      withSQLConf(SQLConf.LEGACY_SIZE_OF_NULL.key -> "true") {
        testSizeOfArray(sizeOfNull = -1)
      }
    }
  }

  test("array size function") {
    withSQLConf(SQLConf.LEGACY_SIZE_OF_NULL.key -> "false") {
      testSizeOfArray(sizeOfNull = null)
    }
    // size(null) should return null under ansi mode.
    withSQLConf(
      SQLConf.LEGACY_SIZE_OF_NULL.key -> "true",
      SQLConf.ANSI_ENABLED.key -> "true") {
      testSizeOfArray(sizeOfNull = null)
    }
  }

  test("dataframe arrays_zip function") {
    val df1 = Seq((Seq(9001, 9002, 9003), Seq(4, 5, 6))).toDF("val1", "val2")
    val df2 = Seq((Seq("a", "b"), Seq(true, false), Seq(10, 11))).toDF("val1", "val2", "val3")
    val df3 = Seq((Seq("a", "b"), Seq(4, 5, 6))).toDF("val1", "val2")
    val df4 = Seq((Seq("a", "b", null), Seq(4L))).toDF("val1", "val2")
    val df5 = Seq((Seq(-1), Seq(null), Seq(), Seq(null, null))).toDF("val1", "val2", "val3", "val4")
    val df6 = Seq((Seq(192.toByte, 256.toByte), Seq(1.1), Seq(), Seq(null, null)))
      .toDF("v1", "v2", "v3", "v4")
    val df7 = Seq((Seq(Seq(1, 2, 3), Seq(4, 5)), Seq(1.1, 2.2))).toDF("v1", "v2")
    val df8 = Seq((Seq(Array[Byte](1.toByte, 5.toByte)), Seq(null))).toDF("v1", "v2")

    val expectedValue1 = Row(Seq(Row(9001, 4), Row(9002, 5), Row(9003, 6)))
    checkAnswer(df1.select(arrays_zip($"val1", $"val2")), expectedValue1)
    checkAnswer(df1.selectExpr("arrays_zip(val1, val2)"), expectedValue1)

    val expectedValue2 = Row(Seq(Row("a", true, 10), Row("b", false, 11)))
    checkAnswer(df2.select(arrays_zip($"val1", $"val2", $"val3")), expectedValue2)
    checkAnswer(df2.selectExpr("arrays_zip(val1, val2, val3)"), expectedValue2)

    val expectedValue3 = Row(Seq(Row("a", 4), Row("b", 5), Row(null, 6)))
    checkAnswer(df3.select(arrays_zip($"val1", $"val2")), expectedValue3)
    checkAnswer(df3.selectExpr("arrays_zip(val1, val2)"), expectedValue3)

    val expectedValue4 = Row(Seq(Row("a", 4L), Row("b", null), Row(null, null)))
    checkAnswer(df4.select(arrays_zip($"val1", $"val2")), expectedValue4)
    checkAnswer(df4.selectExpr("arrays_zip(val1, val2)"), expectedValue4)

    val expectedValue5 = Row(Seq(Row(-1, null, null, null), Row(null, null, null, null)))
    checkAnswer(df5.select(arrays_zip($"val1", $"val2", $"val3", $"val4")), expectedValue5)
    checkAnswer(df5.selectExpr("arrays_zip(val1, val2, val3, val4)"), expectedValue5)

    val expectedValue6 = Row(Seq(
      Row(192.toByte, 1.1, null, null), Row(256.toByte, null, null, null)))
    checkAnswer(df6.select(arrays_zip($"v1", $"v2", $"v3", $"v4")), expectedValue6)
    checkAnswer(df6.selectExpr("arrays_zip(v1, v2, v3, v4)"), expectedValue6)

    val expectedValue7 = Row(Seq(
      Row(Seq(1, 2, 3), 1.1), Row(Seq(4, 5), 2.2)))
    checkAnswer(df7.select(arrays_zip($"v1", $"v2")), expectedValue7)
    checkAnswer(df7.selectExpr("arrays_zip(v1, v2)"), expectedValue7)

    val expectedValue8 = Row(Seq(
      Row(Array[Byte](1.toByte, 5.toByte), null)))
    checkAnswer(df8.select(arrays_zip($"v1", $"v2")), expectedValue8)
    checkAnswer(df8.selectExpr("arrays_zip(v1, v2)"), expectedValue8)
  }

  testWithWholeStageCodegenOnAndOff("SPARK-24633: arrays_zip splits input " +
    "processing correctly") { _ =>
    val df = spark.range(1)
    val exprs = (0 to 5).map(x => array($"id" + lit(x)))
    checkAnswer(df.select(arrays_zip(exprs: _*)),
      Row(Seq(Row(0, 1, 2, 3, 4, 5))))
  }

  test("SPARK-35876: arrays_zip should retain field names") {
    val df = Seq((Seq(9001, 9002, 9003), Seq(4, 5, 6))).toDF("val1", "val2")
    val qualifiedDF = df.as("foo")

    // Fields are UnresolvedAttribute
    val zippedDF1 = qualifiedDF.select(arrays_zip($"foo.val1", $"foo.val2") as "zipped")
    val zippedDF1expectedSchema = new StructType()
      .add("zipped", ArrayType(new StructType()
        .add("val1", IntegerType)
        .add("val2", IntegerType)))
    val zippedDF1Schema = zippedDF1.queryExecution.executedPlan.schema.toNullable
    assert(zippedDF1Schema == zippedDF1expectedSchema)

    // Fields are resolved NamedExpression
    val zippedDF2 = df.select(arrays_zip(df("val1"), df("val2")) as "zipped")
    val zippedDF2Schema = zippedDF2.queryExecution.executedPlan.schema.toNullable
    assert(zippedDF1Schema == zippedDF1expectedSchema)

    // Fields are unresolved NamedExpression
    val zippedDF3 = df.select(arrays_zip($"val1" as "val3", $"val2" as "val4") as "zipped")
    val zippedDF3expectedSchema = new StructType()
      .add("zipped", ArrayType(new StructType()
        .add("val3", IntegerType)
        .add("val4", IntegerType)))
    val zippedDF3Schema = zippedDF3.queryExecution.executedPlan.schema.toNullable
    assert(zippedDF3Schema == zippedDF3expectedSchema)

    // Fields are neither UnresolvedAttribute nor NamedExpression
    val zippedDF4 = df.select(arrays_zip(array_sort($"val1"), array_sort($"val2")) as "zipped")
    val zippedDF4expectedSchema = new StructType()
      .add("zipped", ArrayType(new StructType()
        .add("0", IntegerType)
        .add("1", IntegerType)))
    val zippedDF4Schema = zippedDF4.queryExecution.executedPlan.schema.toNullable
    assert(zippedDF4Schema == zippedDF4expectedSchema)
  }

  test("SPARK-40292: arrays_zip should retain field names in nested structs") {
    val df = spark.sql("""
      select
        named_struct(
          'arr_1', array(named_struct('a', 1, 'b', 2)),
          'arr_2', array(named_struct('p', 1, 'q', 2)),
          'field', named_struct(
            'arr_3', array(named_struct('x', 1, 'y', 2))
          )
        ) as obj
      """)

    val res = df.selectExpr("arrays_zip(obj.arr_1, obj.arr_2, obj.field.arr_3) as arr")

    val fieldNames = res.schema.head.dataType.asInstanceOf[ArrayType]
      .elementType.asInstanceOf[StructType].fieldNames
    assert(fieldNames.toSeq === Seq("arr_1", "arr_2", "arr_3"))
  }

  test("SPARK-40470: array_zip should return field names in GetArrayStructFields") {
    val df = spark.read.json(Seq(
      """
      {
        "arr": [
          {
            "obj": {
              "nested": {
                "field1": [1],
                "field2": [2]
              }
            }
          }
        ]
      }
      """).toDS())

    val res = df
      .selectExpr("arrays_zip(arr.obj.nested.field1, arr.obj.nested.field2) as arr")
      .select(col("arr.field1"), col("arr.field2"))

    val fieldNames = res.schema.fieldNames
    assert(fieldNames.toSeq === Seq("field1", "field2"))

    checkAnswer(res, Row(Seq(Seq(1)), Seq(Seq(2))) :: Nil)
  }

  test("SPARK-40470: arrays_zip should return field names in GetMapValue") {
    val df = spark.sql("""
      select
        map(
          'arr_1', array(1, 2),
          'arr_2', array(3, 4)
        ) as map_obj
      """)

    val res = df.selectExpr("arrays_zip(map_obj.arr_1, map_obj.arr_2) as arr")

    val fieldNames = res.schema.head.dataType.asInstanceOf[ArrayType]
      .elementType.asInstanceOf[StructType].fieldNames
    assert(fieldNames.toSeq === Seq("arr_1", "arr_2"))

    checkAnswer(res, Row(Seq(Row(1, 3), Row(2, 4))))
  }

  testWithWholeStageCodegenOnAndOff("arrays_zip with map key expressions") { codegen =>
    val factoryMode = if (codegen.toBoolean) "CODEGEN_ONLY" else "NO_CODEGEN"
    withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> factoryMode) {
      def checkZip(result: DataFrame, names: Seq[String], expected: Seq[Row]): Unit = {
        val fields = names.map(StructField(_, IntegerType, nullable = true))
        val expectedSchema = StructType(Seq(StructField(
          "zipped", ArrayType(StructType(fields), containsNull = false), nullable = true)))
        assert(result.schema === expectedSchema)
        checkAnswer(result, expected)
      }

      // Range keeps the map values and key selection from becoming a local relation.
      val df = spark.range(2).selectExpr(
        "map('temp', array(cast(id as int) + 1, cast(id as int) + 2), " +
          "'hum', array(3, 4)) as readings",
        "if(id = 0, 'temp', 'hum') as metric")
      val dynamicRows = Seq(
        Row(Seq(Row(1, 3), Row(2, 4))),
        Row(Seq(Row(3, 3), Row(4, 4))))
      val tempRows = Seq(
        Row(Seq(Row(1, 3), Row(2, 4))),
        Row(Seq(Row(2, 3), Row(3, 4))))

      checkZip(
        df.selectExpr("arrays_zip(readings[metric], readings['hum']) as zipped"),
        Seq("0", "hum"), dynamicRows)
      checkZip(
        df.selectExpr("arrays_zip(readings[concat('te', 'mp')], readings['hum']) as zipped"),
        Seq("0", "hum"), tempRows)
      checkZip(
        df.selectExpr("arrays_zip(readings[cast(null as string)], readings['hum']) as zipped"),
        Seq("0", "hum"), Seq(Row(null), Row(null)))
      checkZip(
        df.selectExpr("arrays_zip(readings['temp'], readings.hum) as zipped"),
        Seq("temp", "hum"), tempRows)
      checkZip(
        df.select(arrays_zip(expr("readings[metric]").as("selected"),
          expr("readings['hum']")).as("zipped")),
        Seq("selected", "hum"), dynamicRows)

      val typedKeyRows = Seq(
        Row(Seq(Row(1), Row(2))),
        Row(Seq(Row(2), Row(3))))
      Seq("1", "DATE '2020-01-02'", "TIMESTAMP '2020-01-02 03:04:05'", "X'CAFE'")
        .foreach { key =>
          withClue(s"map key: $key") {
            val typedMap = spark.range(2).selectExpr(
              s"map($key, array(cast(id as int) + 1, cast(id as int) + 2)) as readings")
            checkZip(typedMap.selectExpr(s"arrays_zip(readings[$key]) as zipped"),
              Seq("0"), typedKeyRows)
          }
        }
    }
  }

  test("arrays_zip with implicitly collated map keys in views") {
    withSQLConf(
      SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
      SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false") {
      withTable("arrays_zip_names_table") {
        sql("CREATE TABLE arrays_zip_names_table " +
          "(m MAP<STRING COLLATE UTF8_BINARY, ARRAY<INT>>) USING parquet")
        sql("INSERT INTO arrays_zip_names_table VALUES (map('a', array(1)))")
        // The view's default collation adds a cast even to the direct literal key.
        withView("arrays_zip_names_view") {
          sql("CREATE VIEW arrays_zip_names_view DEFAULT COLLATION UTF8_LCASE AS " +
            "SELECT to_json(arrays_zip(m['a'])) AS x FROM arrays_zip_names_table")
          Seq((false, false), (false, true), (true, false)).foreach {
            case (singlePass, tentative) =>
              withSQLConf(
                SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
                SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key ->
                  tentative.toString) {
                withClue(s"singlePass=$singlePass, tentative=$tentative") {
                  // Forced single-pass analysis does not support RDD deserialization.
                  QueryTest.checkAnswer(
                    sql("SELECT x FROM arrays_zip_names_view"),
                    Row("""[{"0":1}]""") :: Nil,
                    checkToRDD = false)
                }
              }
          }
        }
      }
    }
  }

  def testSizeOfMap(sizeOfNull: Any): Unit = {
    val df = Seq(
      (Map[Int, Int](1 -> 1, 2 -> 2), "x"),
      (Map[Int, Int](), "y"),
      (Map[Int, Int](1 -> 1, 2 -> 2, 3 -> 3), "z"),
      (null, "empty")
    ).toDF("a", "b")

    checkAnswer(df.select(size($"a")), Seq(Row(2), Row(0), Row(3), Row(sizeOfNull)))
    checkAnswer(df.selectExpr("size(a)"), Seq(Row(2), Row(0), Row(3), Row(sizeOfNull)))
    checkAnswer(df.select(cardinality($"a")), Seq(Row(2), Row(0), Row(3), Row(sizeOfNull)))
    checkAnswer(df.selectExpr("cardinality(a)"), Seq(Row(2), Row(0), Row(3), Row(sizeOfNull)))
  }

  test("map size function - legacy") {
    if (!conf.ansiEnabled) {
      withSQLConf(SQLConf.LEGACY_SIZE_OF_NULL.key -> "true") {
        testSizeOfMap(sizeOfNull = -1: Int)
      }
    }
  }

  test("map size function") {
    withSQLConf(SQLConf.LEGACY_SIZE_OF_NULL.key -> "false") {
      testSizeOfMap(sizeOfNull = null)
    }
    // size(null) should return null under ansi mode.
    withSQLConf(
      SQLConf.LEGACY_SIZE_OF_NULL.key -> "true",
      SQLConf.ANSI_ENABLED.key -> "true") {
      testSizeOfMap(sizeOfNull = null)
    }
  }

  test("map_keys/map_values function") {
    val df = Seq(
      (Map[Int, Int](1 -> 100, 2 -> 200), "x"),
      (Map[Int, Int](), "y"),
      (Map[Int, Int](1 -> 100, 2 -> 200, 3 -> 300), "z")
    ).toDF("a", "b")
    checkAnswer(
      df.selectExpr("map_keys(a)"),
      Seq(Row(Seq(1, 2)), Row(Seq.empty), Row(Seq(1, 2, 3)))
    )
    checkAnswer(
      df.selectExpr("map_values(a)"),
      Seq(Row(Seq(100, 200)), Row(Seq.empty), Row(Seq(100, 200, 300)))
    )
  }

  test("map_entries") {
    // Primitive-type elements
    val idf = Seq(
      Map[Int, Int](1 -> 100, 2 -> 200, 3 -> 300),
      Map[Int, Int](),
      null
    ).toDF("m")
    val iExpected = Seq(
      Row(Seq(Row(1, 100), Row(2, 200), Row(3, 300))),
      Row(Seq.empty),
      Row(null)
    )

    def testPrimitiveType(): Unit = {
      checkAnswer(idf.select(map_entries($"m")), iExpected)
      checkAnswer(idf.selectExpr("map_entries(m)"), iExpected)
      checkAnswer(idf.selectExpr("map_entries(map(1, null, 2, null))"),
        Seq.fill(iExpected.length)(Row(Seq(Row(1, null), Row(2, null)))))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testPrimitiveType()
    // Test with cached relation, the Project will be evaluated with codegen
    idf.cache()
    testPrimitiveType()

    // Non-primitive-type elements
    val sdf = Seq(
      Map[String, String]("a" -> "f", "b" -> "o", "c" -> "o"),
      Map[String, String]("a" -> null, "b" -> null),
      Map[String, String](),
      null
    ).toDF("m")
    val sExpected = Seq(
      Row(Seq(Row("a", "f"), Row("b", "o"), Row("c", "o"))),
      Row(Seq(Row("a", null), Row("b", null))),
      Row(Seq.empty),
      Row(null)
    )

    def testNonPrimitiveType(): Unit = {
      checkAnswer(sdf.select(map_entries($"m")), sExpected)
      checkAnswer(sdf.selectExpr("map_entries(m)"), sExpected)
    }

    // Test with local relation, the Project will be evaluated without codegen
    testNonPrimitiveType()
    // Test with cached relation, the Project will be evaluated with codegen
    sdf.cache()
    testNonPrimitiveType()
  }

  test("map_contains_key function") {
    val df = Seq(1, 2).toDF("a")
    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("map_contains_key(a, null)").collect()
      },
      condition = "DATATYPE_MISMATCH.NULL_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"map_contains_key(a, NULL)\"",
        "functionName" -> "`map_contains_key`"),
      context = ExpectedContext(
        fragment = "map_contains_key(a, null)",
        start = 0,
        stop = 24
      )
    )
  }

  test("map_concat function") {
    val df1 = Seq(
      (Map[Int, Int](1 -> 100, 2 -> 200), Map[Int, Int](3 -> 300, 4 -> 400)),
      (Map[Int, Int](1 -> 100, 2 -> 200), Map[Int, Int](3 -> 300, 1 -> 400)),
      (null, Map[Int, Int](3 -> 300, 4 -> 400))
    ).toDF("map1", "map2")

    val expected1a = Seq(
      Row(Map(1 -> 100, 2 -> 200, 3 -> 300, 4 -> 400)),
      Row(Map(1 -> 400, 2 -> 200, 3 -> 300)),
      Row(null)
    )

    intercept[SparkRuntimeException](df1.selectExpr("map_concat(map1, map2)").collect())
    intercept[SparkRuntimeException](df1.select(map_concat($"map1", $"map2")).collect())
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.LAST_WIN.toString) {
      checkAnswer(df1.selectExpr("map_concat(map1, map2)"), expected1a)
      checkAnswer(df1.select(map_concat($"map1", $"map2")), expected1a)
    }

    val expected1b = Seq(
      Row(Map(1 -> 100, 2 -> 200)),
      Row(Map(1 -> 100, 2 -> 200)),
      Row(null)
    )

    checkAnswer(df1.selectExpr("map_concat(map1)"), expected1b)
    checkAnswer(df1.select(map_concat($"map1")), expected1b)

    val df2 = Seq(
      (
        Map[Array[Int], Int](Array(1) -> 100, Array(2) -> 200),
        Map[String, Int]("3" -> 300, "4" -> 400)
      )
    ).toDF("map1", "map2")

    val expected2 = Seq(Row(Map()))

    checkAnswer(df2.selectExpr("map_concat()"), expected2)
    checkAnswer(df2.select(map_concat()), expected2)

    val df3 = {
      val schema = StructType(
        StructField("map1", MapType(StringType, IntegerType, true), false)  ::
        StructField("map2", MapType(StringType, IntegerType, false), false) :: Nil
      )
      val data = Seq(
        Row(Map[String, Any]("a" -> 1, "b" -> null), Map[String, Any]("c" -> 3, "d" -> 4)),
        Row(Map[String, Any]("a" -> 1, "b" -> 2), Map[String, Any]("c" -> 3, "d" -> 4))
      )
      spark.createDataFrame(spark.sparkContext.parallelize(data), schema)
    }

    val expected3 = Seq(
      Row(Map[String, Any]("a" -> 1, "b" -> null, "c" -> 3, "d" -> 4)),
      Row(Map[String, Any]("a" -> 1, "b" -> 2, "c" -> 3, "d" -> 4))
    )

    checkAnswer(df3.selectExpr("map_concat(map1, map2)"), expected3)
    checkAnswer(df3.select(map_concat($"map1", $"map2")), expected3)

    checkError(
      exception = intercept[AnalysisException] {
        df2.selectExpr("map_concat(map1, map2)").collect()
      },
      condition = "DATATYPE_MISMATCH.DATA_DIFF_TYPES",
      sqlState = None,
      parameters = Map(
        "sqlExpr" -> "\"map_concat(map1, map2)\"",
        "dataType" -> "(\"MAP<ARRAY<INT>, INT>\" or \"MAP<STRING, INT>\")",
        "functionName" -> "`map_concat`"),
      context = ExpectedContext(
        fragment = "map_concat(map1, map2)",
        start = 0,
        stop = 21)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df2.select(map_concat($"map1", $"map2")).collect()
      },
      condition = "DATATYPE_MISMATCH.DATA_DIFF_TYPES",
      sqlState = None,
      parameters = Map(
        "sqlExpr" -> "\"map_concat(map1, map2)\"",
        "dataType" -> "(\"MAP<ARRAY<INT>, INT>\" or \"MAP<STRING, INT>\")",
        "functionName" -> "`map_concat`"),
      context =
        ExpectedContext(
          fragment = "map_concat",
          callSitePattern = getCurrentClassCallSitePattern)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df2.selectExpr("map_concat(map1, 12)").collect()
      },
      condition = "DATATYPE_MISMATCH.MAP_CONCAT_DIFF_TYPES",
      sqlState = None,
      parameters = Map(
        "sqlExpr" -> "\"map_concat(map1, 12)\"",
        "dataType" -> "[\"MAP<ARRAY<INT>, INT>\", \"INT\"]",
        "functionName" -> "`map_concat`"),
      context = ExpectedContext(
        fragment = "map_concat(map1, 12)",
        start = 0,
        stop = 19)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df2.select(map_concat($"map1", lit(12))).collect()
      },
      condition = "DATATYPE_MISMATCH.MAP_CONCAT_DIFF_TYPES",
      sqlState = None,
      parameters = Map(
        "sqlExpr" -> "\"map_concat(map1, 12)\"",
        "dataType" -> "[\"MAP<ARRAY<INT>, INT>\", \"INT\"]",
        "functionName" -> "`map_concat`"),
      context =
        ExpectedContext(
          fragment = "map_concat",
          callSitePattern = getCurrentClassCallSitePattern)
    )
  }

  test("map_from_entries function") {
    // Test cases with primitive-type keys and values
    val idf = Seq(
      Seq((1, 10), (2, 20), (3, 10)),
      Seq((1, 10), null, (2, 20)),
      Seq.empty,
      null
    ).toDF("a")
    val iExpected = Seq(
      Row(Map(1 -> 10, 2 -> 20, 3 -> 10)),
      Row(null),
      Row(Map.empty),
      Row(null))

    def testPrimitiveType(): Unit = {
      checkAnswer(idf.select(map_from_entries($"a")), iExpected)
      checkAnswer(idf.selectExpr("map_from_entries(a)"), iExpected)
      checkAnswer(idf.selectExpr("map_from_entries(array(struct(1, null), struct(2, null)))"),
        Seq.fill(iExpected.length)(Row(Map(1 -> null, 2 -> null))))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testPrimitiveType()
    // Test with cached relation, the Project will be evaluated with codegen
    idf.cache()
    testPrimitiveType()

    // Test cases with non-primitive-type keys and values
    val sdf = Seq(
      Seq(("a", "aa"), ("b", "bb"), ("c", "aa")),
      Seq(("a", "aa"), null, ("b", "bb")),
      Seq(("a", null), ("b", null)),
      Seq.empty,
      null
    ).toDF("a")
    val sExpected = Seq(
      Row(Map("a" -> "aa", "b" -> "bb", "c" -> "aa")),
      Row(null),
      Row(Map("a" -> null, "b" -> null)),
      Row(Map.empty),
      Row(null))

    def testNonPrimitiveType(): Unit = {
      checkAnswer(sdf.select(map_from_entries($"a")), sExpected)
      checkAnswer(sdf.selectExpr("map_from_entries(a)"), sExpected)
    }

    // Test with local relation, the Project will be evaluated without codegen
    testNonPrimitiveType()
    // Test with cached relation, the Project will be evaluated with codegen
    sdf.cache()
    testNonPrimitiveType()

    val wrongTypeDF = Seq(1, 2).toDF("a")
    checkError(
      exception = intercept[AnalysisException] {
        wrongTypeDF.select(map_from_entries($"a"))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"map_from_entries(a)\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"a\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"ARRAY\" of pair \"STRUCT\""
      ),
      context =
        ExpectedContext(
          fragment = "map_from_entries",
          callSitePattern = getCurrentClassCallSitePattern)
    )
  }

  test("array contains function") {
    val df = Seq(
      (Seq[Int](1, 2), "x", 1),
      (Seq[Int](), "x", 1)
    ).toDF("a", "b", "c")

    // Simple test cases
    checkAnswer(
      df.select(array_contains(df("a"), 1)),
      Seq(Row(true), Row(false))
    )
    checkAnswer(
      df.selectExpr("array_contains(a, 1)"),
      Seq(Row(true), Row(false))
    )
    checkAnswer(
      df.select(array_contains(df("a"), df("c"))),
      Seq(Row(true), Row(false))
    )
    checkAnswer(
      df.selectExpr("array_contains(a, c)"),
      Seq(Row(true), Row(false))
    )

    // In hive, this errors because null has no type information
    checkError(
      exception = intercept[AnalysisException] {
        df.select(array_contains(df("a"), null))
      },
      condition = "DATATYPE_MISMATCH.NULL_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"array_contains(a, NULL)\"",
        "functionName" -> "`array_contains`"
      ),
      context =
        ExpectedContext(
          fragment = "array_contains",
          callSitePattern = getCurrentClassCallSitePattern)
    )
    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("array_contains(a, null)")
      },
      condition = "DATATYPE_MISMATCH.NULL_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"array_contains(a, NULL)\"",
        "functionName" -> "`array_contains`"
      ),
      queryContext = Array(ExpectedContext("", "", 0, 22, "array_contains(a, null)"))
    )
    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("array_contains(null, 1)")
      },
      condition = "DATATYPE_MISMATCH.NULL_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"array_contains(NULL, 1)\"",
        "functionName" -> "`array_contains`"
      ),
      queryContext = Array(ExpectedContext("", "", 0, 22, "array_contains(null, 1)"))
    )

    checkAnswer(
      df.selectExpr("array_contains(array(array(1), null)[0], 1)"),
      Seq(Row(true), Row(true))
    )
    checkAnswer(
      df.selectExpr("array_contains(array(1, null), array(1, null)[0])"),
      Seq(Row(true), Row(true))
    )

    checkAnswer(
      OneRowRelation().selectExpr("array_contains(array(1), 1.23D)"),
      Seq(Row(false))
    )

    checkAnswer(
      OneRowRelation().selectExpr("array_contains(array(1), 1.0D)"),
      Seq(Row(true))
    )

    checkAnswer(
      OneRowRelation().selectExpr("array_contains(array(1.0D), 1)"),
      Seq(Row(true))
    )

    checkAnswer(
      OneRowRelation().selectExpr("array_contains(array(1.23D), 1)"),
      Seq(Row(false))
    )

    checkAnswer(
      OneRowRelation().selectExpr("array_contains(array(array(1)), array(1.0D))"),
      Seq(Row(true))
    )

    checkAnswer(
      OneRowRelation().selectExpr("array_contains(array(array(1)), array(1.23D))"),
      Seq(Row(false))
    )

    checkAnswer(
      OneRowRelation().selectExpr("array_contains(array(1), .01234567890123456790123456780)"),
      Seq(Row(false))
    )

    checkError(
      exception = intercept[AnalysisException] {
        OneRowRelation().selectExpr("array_contains(array(1), 'foo')")
      },
      condition = "DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_contains(array(1), foo)\"",
        "functionName" -> "`array_contains`",
        "dataType" -> "\"ARRAY\"",
        "leftType" -> "\"ARRAY<INT>\"",
        "rightType" -> "\"STRING\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 30,
        "array_contains(array(1), 'foo')"))
    )

    checkError(
      exception = intercept[AnalysisException] {
        OneRowRelation().selectExpr("array_contains('a string', 'foo')")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"array_contains(a string, foo)\"",
        "paramIndex" -> "first",
        "requiredType" -> "\"ARRAY\"",
        "inputSql" -> "\"a string\"",
        "inputType" -> "\"STRING\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 32, "array_contains('a string', 'foo')"))
    )
  }

  test("SPARK-29600: ArrayContains function may return incorrect result for DecimalType") {
    checkAnswer(
      sql("select array_contains(array(1.10), 1.1)"),
      Seq(Row(true))
    )

    checkAnswer(
      sql("SELECT array_contains(array(1.1), 1.10)"),
      Seq(Row(true))
    )

    checkAnswer(
      sql("SELECT array_contains(array(1.11), 1.1)"),
      Seq(Row(false))
    )
  }

  test("arrays_overlap function") {
    val df = Seq(
      (Seq[Option[Int]](Some(1), Some(2)), Seq[Option[Int]](Some(-1), Some(10))),
      (Seq[Option[Int]](Some(1), Some(2)), Seq[Option[Int]](Some(-1), None)),
      (Seq[Option[Int]](Some(3), Some(2)), Seq[Option[Int]](Some(1), Some(2)))
    ).toDF("a", "b")

    val answer = Seq(Row(false), Row(null), Row(true))

    checkAnswer(df.select(arrays_overlap(df("a"), df("b"))), answer)
    checkAnswer(df.selectExpr("arrays_overlap(a, b)"), answer)

    checkAnswer(
      Seq((Seq(1, 2, 3), Seq(2.0, 2.5))).toDF("a", "b").selectExpr("arrays_overlap(a, b)"),
      Row(true))

    checkError(
      exception = intercept[AnalysisException] {
        sql("select arrays_overlap(array(1, 2, 3), array('a', 'b', 'c'))")
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"arrays_overlap(array(1, 2, 3), array(a, b, c))\"",
        "functionName" -> "`arrays_overlap`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"ARRAY<INT>\"",
        "rightType" -> "\"ARRAY<STRING>\""
      ),
      queryContext = Array(ExpectedContext("", "", 7, 58,
        "arrays_overlap(array(1, 2, 3), array('a', 'b', 'c'))"))
    )

    checkError(
      exception = intercept[AnalysisException] {
        sql("select arrays_overlap(null, null)")
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"arrays_overlap(NULL, NULL)\"",
        "functionName" -> "`arrays_overlap`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"VOID\"",
        "rightType" -> "\"VOID\""
      ),
      queryContext = Array(ExpectedContext("", "", 7, 32, "arrays_overlap(null, null)"))
    )

    checkError(
      exception = intercept[AnalysisException] {
        sql("select arrays_overlap(map(1, 2), map(3, 4))")
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"arrays_overlap(map(1, 2), map(3, 4))\"",
        "functionName" -> "`arrays_overlap`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"MAP<INT, INT>\"",
        "rightType" -> "\"MAP<INT, INT>\""
      ),
      queryContext = Array(ExpectedContext("", "", 7, 42,
        "arrays_overlap(map(1, 2), map(3, 4))"))
    )
  }

  test("slice function") {
    val df = Seq(
      Seq(1, 2, 3),
      Seq(4, 5)
    ).toDF("x")

    val answer = Seq(Row(Seq(2, 3)), Row(Seq(5)))

    checkAnswer(df.select(slice(df("x"), 2, 2)), answer)
    checkAnswer(df.select(slice(df("x"), lit(2), lit(2))), answer)
    checkAnswer(df.selectExpr("slice(x, 2, 2)"), answer)

    val answerNegative = Seq(Row(Seq(3)), Row(Seq(5)))
    checkAnswer(df.select(slice(df("x"), -1, 1)), answerNegative)
    checkAnswer(df.select(slice(df("x"), lit(-1), lit(1))), answerNegative)
    checkAnswer(df.selectExpr("slice(x, -1, 1)"), answerNegative)

    val answerStartExpr = Seq(Row(Seq(2)), Row(Seq(4)))
    checkAnswer(df.select(slice(df("x"), size($"x") - 1, lit(1))), answerStartExpr)
    checkAnswer(df.selectExpr("slice(x, size(x) - 1, 1)"), answerStartExpr)

    val answerLengthExpr = Seq(Row(Seq(1, 2)), Row(Seq(4)))
    checkAnswer(df.select(slice(df("x"), lit(1), size($"x") - 1)), answerLengthExpr)
    checkAnswer(df.selectExpr("slice(x, 1, size(x) - 1)"), answerLengthExpr)
  }

  test("array_join function") {
    val df = Seq(
      (Seq[String]("a", "b"), ","),
      (Seq[String]("a", null, "b"), ","),
      (Seq.empty[String], ",")
    ).toDF("x", "delimiter")

    checkAnswer(
      df.select(array_join(df("x"), ";")),
      Seq(Row("a;b"), Row("a;b"), Row(""))
    )
    checkAnswer(
      df.select(array_join(df("x"), ";", "NULL")),
      Seq(Row("a;b"), Row("a;NULL;b"), Row(""))
    )
    checkAnswer(
      df.selectExpr("array_join(x, delimiter)"),
      Seq(Row("a,b"), Row("a,b"), Row("")))
    checkAnswer(
      df.selectExpr("array_join(x, delimiter, 'NULL')"),
      Seq(Row("a,b"), Row("a,NULL,b"), Row("")))

    val idf = Seq(Seq(1, 2, 3)).toDF("x")

    checkAnswer(
      idf.select(array_join(idf("x"), ", ")),
      Seq(Row("1, 2, 3"))
    )
    checkAnswer(
      idf.selectExpr("array_join(x, ', ')"),
      Seq(Row("1, 2, 3"))
    )
    checkError(
      exception = intercept[AnalysisException] {
        idf.selectExpr("array_join(x, 1)")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"array_join(x, 1)\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"1\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"STRING\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 15, "array_join(x, 1)"))
    )
    checkError(
      exception = intercept[AnalysisException] {
        idf.selectExpr("array_join(x, ', ', 1)")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"array_join(x, , , 1)\"",
        "paramIndex" -> "third",
        "inputSql" -> "\"1\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"STRING\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 21, "array_join(x, ', ', 1)"))
    )
  }

  test("array_join with nullable nullReplacement under whole-stage codegen") {
    // With a nullable nullReplacement column and an upstream IsNotNull
    // filter that tightens the array (and delimiter) to non-nullable, whole-stage codegen used to
    // build the joined string but leave ev.isNull = true, discarding every row as NULL. The result
    // must match interpreted eval(). The source is materialized via a cached temp view (an
    // InMemoryRelation), so the plan is not folded to interpreted eval by ConvertToLocalRelation.
    withTempView("array_join_codegen") {
      Seq(
        (Seq[String]("a", null, "b"), ",", "NR"),
        (Seq[String]("a", null, "b"), ",", null),
        (Seq[String]("x", "y"), "-", "NR")
      ).toDF("arr", "delim_col", "repl_col").createOrReplaceTempView("array_join_codegen")
      spark.catalog.cacheTable("array_join_codegen")

      val query =
        "SELECT array_join(arr, delim_col, repl_col) FROM array_join_codegen " +
          "WHERE arr IS NOT NULL AND delim_col IS NOT NULL"

      withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> "CODEGEN_ONLY") {
        val df = sql(query)
        assert(
          df.queryExecution.executedPlan.exists(_.isInstanceOf[WholeStageCodegenExec]),
          "expected the array_join query to run inside whole-stage codegen")
        checkAnswer(df, Seq(Row("a,NR,b"), Row(null), Row("x-y")))
      }

      withSQLConf(
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
          SQLConf.CODEGEN_FACTORY_MODE.key -> "NO_CODEGEN") {
        checkAnswer(sql(query), Seq(Row("a,NR,b"), Row(null), Row("x-y")))
      }
    }
  }

  test("array_min function") {
    val df = Seq(
      Seq[Option[Int]](Some(1), Some(3), Some(2)),
      Seq.empty[Option[Int]],
      Seq[Option[Int]](None),
      Seq[Option[Int]](None, Some(1), Some(-100))
    ).toDF("a")

    val answer = Seq(Row(1), Row(null), Row(null), Row(-100))

    checkAnswer(df.select(array_min(df("a"))), answer)
    checkAnswer(df.selectExpr("array_min(a)"), answer)
  }

  test("array_max function") {
    val df = Seq(
      Seq[Option[Int]](Some(1), Some(3), Some(2)),
      Seq.empty[Option[Int]],
      Seq[Option[Int]](None),
      Seq[Option[Int]](None, Some(1), Some(-100))
    ).toDF("a")

    val answer = Seq(Row(3), Row(null), Row(null), Row(1))

    checkAnswer(df.select(array_max(df("a"))), answer)
    checkAnswer(df.selectExpr("array_max(a)"), answer)
  }

  test("array_size function") {
    val df = Seq(
      Seq[Option[Int]](Some(1), Some(3), Some(2)),
      Seq.empty[Option[Int]],
      null,
      Seq[Option[Int]](None, Some(1))
    ).toDF("a")

    val answer = Seq(Row(3), Row(0), Row(null), Row(2))

    checkAnswer(df.select(array_size(df("a"))), answer)
    checkAnswer(df.selectExpr("array_size(a)"), answer)
  }

  test("cardinality function") {
    val df = Seq(
      Seq[Option[Int]](Some(1), Some(3), Some(2)),
      Seq.empty[Option[Int]],
      null,
      Seq[Option[Int]](None, Some(1))
    ).toDF("a")

    val answer = Seq(Row(3), Row(0), Row(null), Row(2))

    checkAnswer(df.select(array_size(df("a"))), answer)
    checkAnswer(df.selectExpr("array_size(a)"), answer)
  }

  test("sequence") {
    checkAnswer(Seq((-2, 2)).toDF().select(sequence($"_1", $"_2")),
      Seq(Row(Array(-2, -1, 0, 1, 2))))
    checkAnswer(Seq((7, 2, -2)).toDF().select(sequence($"_1", $"_2", $"_3")),
      Seq(Row(Array(7, 5, 3))))

    checkAnswer(
      spark.sql("select sequence(" +
        "   cast('2018-01-01 00:00:00' as timestamp)" +
        ",  cast('2018-01-02 00:00:00' as timestamp)" +
        ",  interval 12 hours)"),
      Seq(Row(Array(
        Timestamp.valueOf("2018-01-01 00:00:00"),
        Timestamp.valueOf("2018-01-01 12:00:00"),
        Timestamp.valueOf("2018-01-02 00:00:00")))))

    withDefaultTimeZone(UTC) {
      checkAnswer(
        spark.sql("select sequence(" +
          "   cast('2018-01-01' as date)" +
          ",  cast('2018-03-01' as date)" +
          ",  interval 1 month)"),
        Seq(Row(Array(
          Date.valueOf("2018-01-01"),
          Date.valueOf("2018-02-01"),
          Date.valueOf("2018-03-01")))))
    }

    // test type coercion
    checkAnswer(
      Seq((1.toByte, 3L, 1)).toDF().select(sequence($"_1", $"_2", $"_3")),
      Seq(Row(Array(1L, 2L, 3L))))

    checkAnswer(
      spark.sql("select sequence(" +
        "   cast('2018-01-01' as date)" +
        ",  cast('2018-01-02 00:00:00' as timestamp)" +
        ",  interval 12 hours)"),
      Seq(Row(Array(
        Timestamp.valueOf("2018-01-01 00:00:00"),
        Timestamp.valueOf("2018-01-01 12:00:00"),
        Timestamp.valueOf("2018-01-02 00:00:00")))))

    // test invalid data types
    val nanosSeqStartType =
      "(\"TIMESTAMP\" or \"TIMESTAMP_NTZ\" or " +
        "\"(TIMESTAMP_LTZ(P) OR TIMESTAMP_NTZ(P) WITH P IN [7, 9])\" or \"DATE\")"
    checkError(
      exception = intercept[AnalysisException] {
        Seq((true, false)).toDF().selectExpr("sequence(_1, _2)")
      },
      condition = "DATATYPE_MISMATCH.SEQUENCE_WRONG_INPUT_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"sequence(_1, _2)\"",
        "functionName" -> "`sequence`",
        "startType" -> nanosSeqStartType,
        "stepType" -> "(\"INTERVAL\" or \"INTERVAL YEAR TO MONTH\" or \"INTERVAL DAY TO SECOND\")",
        "otherStartType" -> "\"INTEGRAL\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 15, "sequence(_1, _2)"))
    )
    checkError(
      exception = intercept[AnalysisException] {
        Seq((true, false, 42)).toDF().selectExpr("sequence(_1, _2, _3)")
      },
      condition = "DATATYPE_MISMATCH.SEQUENCE_WRONG_INPUT_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"sequence(_1, _2, _3)\"",
        "functionName" -> "`sequence`",
        "startType" -> nanosSeqStartType,
        "stepType" -> "(\"INTERVAL\" or \"INTERVAL YEAR TO MONTH\" or \"INTERVAL DAY TO SECOND\")",
        "otherStartType" -> "\"INTEGRAL\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 19, "sequence(_1, _2, _3)"))
    )
    checkError(
      exception = intercept[AnalysisException] {
        Seq((1, 2, 0.5)).toDF().selectExpr("sequence(_1, _2, _3)")
      },
      condition = "DATATYPE_MISMATCH.SEQUENCE_WRONG_INPUT_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"sequence(_1, _2, _3)\"",
        "functionName" -> "`sequence`",
        "startType" -> nanosSeqStartType,
        "stepType" -> "(\"INTERVAL\" or \"INTERVAL YEAR TO MONTH\" or \"INTERVAL DAY TO SECOND\")",
        "otherStartType" -> "\"INTEGRAL\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 19, "sequence(_1, _2, _3)"))
    )
  }

  test("reverse function - string") {
    val oneRowDF = Seq(("Spark", 3215)).toDF("s", "i")
    def testString(): Unit = {
      checkAnswer(oneRowDF.select(reverse($"s")), Seq(Row("krapS")))
      checkAnswer(oneRowDF.selectExpr("reverse(s)"), Seq(Row("krapS")))
      checkAnswer(oneRowDF.select(reverse($"i")), Seq(Row("5123")))
      checkAnswer(oneRowDF.selectExpr("reverse(i)"), Seq(Row("5123")))
      checkAnswer(oneRowDF.selectExpr("reverse(null)"), Seq(Row(null)))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testString()
    // Test with cached relation, the Project will be evaluated with codegen
    oneRowDF.cache()
    testString()
  }

  test("reverse function - binary") {
    val df = Seq(
      Array[Byte](0xCA.toByte, 0xFE.toByte),
      Array[Byte](),
      Array[Byte](0x01.toByte),
      null
    ).toDF("b")

    def testBinary(): Unit = {
      checkAnswer(
        df.select(reverse($"b")),
        Seq(
          Row(Array[Byte](0xFE.toByte, 0xCA.toByte)),
          Row(Array[Byte]()),
          Row(Array[Byte](0x01.toByte)),
          Row(null)))
      checkAnswer(
        df.selectExpr("reverse(b)"),
        Seq(
          Row(Array[Byte](0xFE.toByte, 0xCA.toByte)),
          Row(Array[Byte]()),
          Row(Array[Byte](0x01.toByte)),
          Row(null)))
    }

    testBinary()
    df.cache()
    testBinary()

    // Verify that reverse preserves BinaryType and does not cast to StringType
    val resultType = df.select(reverse($"b")).schema.head.dataType
    assert(resultType === BinaryType,
      s"reverse on BinaryType column should return BinaryType, but got $resultType")
    df.createOrReplaceTempView("binary_test")
    val sqlResultType = spark.sql("SELECT reverse(b) FROM binary_test").schema.head.dataType
    assert(sqlResultType === BinaryType,
      s"reverse(b) via SQL should return BinaryType, but got $sqlResultType")
  }

  test("reverse function - array for primitive type not containing null") {
    val idfNotContainsNull = Seq(
      Seq(1, 9, 8, 7),
      Seq(5, 8, 9, 7, 2),
      Seq.empty,
      null
    ).toDF("i")

    def testArrayOfPrimitiveTypeNotContainsNull(): Unit = {
      checkAnswer(
        idfNotContainsNull.select(reverse($"i")),
        Seq(Row(Seq(7, 8, 9, 1)), Row(Seq(2, 7, 9, 8, 5)), Row(Seq.empty), Row(null))
      )
      checkAnswer(
        idfNotContainsNull.selectExpr("reverse(i)"),
        Seq(Row(Seq(7, 8, 9, 1)), Row(Seq(2, 7, 9, 8, 5)), Row(Seq.empty), Row(null))
      )
    }

    // Test with local relation, the Project will be evaluated without codegen
    testArrayOfPrimitiveTypeNotContainsNull()
    // Test with cached relation, the Project will be evaluated with codegen
    idfNotContainsNull.cache()
    testArrayOfPrimitiveTypeNotContainsNull()
  }

  test("reverse function - array for primitive type containing null") {
    val idfContainsNull = Seq[Seq[Integer]](
      Seq(1, 9, 8, null, 7),
      Seq(null, 5, 8, 9, 7, 2),
      Seq.empty,
      null
    ).toDF("i")

    def testArrayOfPrimitiveTypeContainsNull(): Unit = {
      checkAnswer(
        idfContainsNull.select(reverse($"i")),
        Seq(Row(Seq(7, null, 8, 9, 1)), Row(Seq(2, 7, 9, 8, 5, null)), Row(Seq.empty), Row(null))
      )
      checkAnswer(
        idfContainsNull.selectExpr("reverse(i)"),
        Seq(Row(Seq(7, null, 8, 9, 1)), Row(Seq(2, 7, 9, 8, 5, null)), Row(Seq.empty), Row(null))
      )
    }

    // Test with local relation, the Project will be evaluated without codegen
    testArrayOfPrimitiveTypeContainsNull()
    // Test with cached relation, the Project will be evaluated with codegen
    idfContainsNull.cache()
    testArrayOfPrimitiveTypeContainsNull()
  }

  test("reverse function - array for non-primitive type") {
    val sdf = Seq(
      Seq("c", "a", "b"),
      Seq("b", null, "c", null),
      Seq.empty,
      null
    ).toDF("s")

    def testArrayOfNonPrimitiveType(): Unit = {
      checkAnswer(
        sdf.select(reverse($"s")),
        Seq(Row(Seq("b", "a", "c")), Row(Seq(null, "c", null, "b")), Row(Seq.empty), Row(null))
      )
      checkAnswer(
        sdf.selectExpr("reverse(s)"),
        Seq(Row(Seq("b", "a", "c")), Row(Seq(null, "c", null, "b")), Row(Seq.empty), Row(null))
      )
      checkAnswer(
        sdf.selectExpr("reverse(array(array(1, 2), array(3, 4)))"),
        Seq.fill(sdf.count().toInt)(Row(Seq(Seq(3, 4), Seq(1, 2))))
      )
    }

    // Test with local relation, the Project will be evaluated without codegen
    testArrayOfNonPrimitiveType()
    // Test with cached relation, the Project will be evaluated with codegen
    sdf.cache()
    testArrayOfNonPrimitiveType()
  }

  test("reverse function - data type mismatch") {
    checkError(
      exception = intercept[AnalysisException] {
        sql("select reverse(struct(1, 'a'))")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"reverse(struct(1, a))\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"struct(1, a)\"",
        "inputType" -> "\"STRUCT<col1: INT NOT NULL, col2: STRING NOT NULL>\"",
        "requiredType" -> "(\"STRING\" or \"BINARY\" or \"ARRAY\")"
      ),
      queryContext = Array(ExpectedContext("", "", 7, 29, "reverse(struct(1, 'a'))"))
    )

    checkError(
      exception = intercept[AnalysisException] {
        sql("select reverse(map(1, 'a'))")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"reverse(map(1, a))\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"map(1, a)\"",
        "inputType" -> "\"MAP<INT, STRING>\"",
        "requiredType" -> "(\"STRING\" or \"BINARY\" or \"ARRAY\")"
      ),
      queryContext = Array(ExpectedContext("", "", 7, 26, "reverse(map(1, 'a'))"))
    )
  }

  test("array position function") {
    val df = Seq(
      (Seq[Int](1, 2), "x", 1),
      (Seq[Int](), "x", 1)
    ).toDF("a", "b", "c")

    checkAnswer(
      df.select(array_position(df("a"), 1)),
      Seq(Row(1L), Row(0L))
    )
    checkAnswer(
      df.selectExpr("array_position(a, 1)"),
      Seq(Row(1L), Row(0L))
    )
    checkAnswer(
      df.selectExpr("array_position(a, c)"),
      Seq(Row(1L), Row(0L))
    )
    checkAnswer(
      df.select(array_position(df("a"), df("c"))),
      Seq(Row(1L), Row(0L))
    )
    checkAnswer(
      df.select(array_position(df("a"), null)),
      Seq(Row(null), Row(null))
    )
    checkAnswer(
      df.selectExpr("array_position(a, null)"),
      Seq(Row(null), Row(null))
    )

    checkAnswer(
      OneRowRelation().selectExpr("array_position(array(1), 1.23D)"),
      Seq(Row(0L))
    )

    checkAnswer(
      OneRowRelation().selectExpr("array_position(array(1), 1.0D)"),
      Seq(Row(1L))
    )

    checkAnswer(
      OneRowRelation().selectExpr("array_position(array(1.D), 1)"),
      Seq(Row(1L))
    )

    checkAnswer(
      OneRowRelation().selectExpr("array_position(array(1.23D), 1)"),
      Seq(Row(0L))
    )

    checkAnswer(
      OneRowRelation().selectExpr("array_position(array(array(1)), array(1.0D))"),
      Seq(Row(1L))
    )

    checkAnswer(
      OneRowRelation().selectExpr("array_position(array(array(1)), array(1.23D))"),
      Seq(Row(0L))
    )

    checkAnswer(
      OneRowRelation().selectExpr("array_position(array(array(1), null)[0], 1)"),
      Seq(Row(1L))
    )
    checkAnswer(
      OneRowRelation().selectExpr("array_position(array(1, null), array(1, null)[0])"),
      Seq(Row(1L))
    )

    checkError(
      exception = intercept[AnalysisException] {
        Seq((null, "a")).toDF().selectExpr("array_position(_1, _2)")
      },
      condition = "DATATYPE_MISMATCH.NULL_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"array_position(_1, _2)\"",
        "functionName" -> "`array_position`"
      ),
      queryContext = Array(ExpectedContext("", "", 0, 21, "array_position(_1, _2)"))
    )

    checkError(
      exception = intercept[AnalysisException] {
        Seq(("a string element", null)).toDF().selectExpr("array_position(_1, _2)")
      },
      condition = "DATATYPE_MISMATCH.NULL_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"array_position(_1, _2)\"",
        "functionName" -> "`array_position`"
      ),
      queryContext = Array(ExpectedContext("", "", 0, 21, "array_position(_1, _2)"))
    )

    checkError(
      exception = intercept[AnalysisException] {
        Seq(("a string element", "a")).toDF().selectExpr("array_position(_1, _2)")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"array_position(_1, _2)\"",
        "paramIndex" -> "first",
        "requiredType" -> "\"ARRAY\"",
        "inputSql" -> "\"_1\"",
        "inputType" -> "\"STRING\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 21, "array_position(_1, _2)"))
    )

    checkError(
      exception = intercept[AnalysisException] {
        OneRowRelation().selectExpr("array_position(array(1), '1')")
      },
      condition = "DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_position(array(1), 1)\"",
        "functionName" -> "`array_position`",
        "dataType" -> "\"ARRAY\"",
        "leftType" -> "\"ARRAY<INT>\"",
        "rightType" -> "\"STRING\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 28, "array_position(array(1), '1')"))
    )
  }

  test("SPARK-59992: coalesce over element_at with a null index is not simplified away") {
    // Under ANSI, element_at was marked non-nullable for a non-null array regardless of the
    // index, so the optimizer dropped the coalesce and the null index leaked through.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      checkAnswer(
        sql("SELECT coalesce(element_at(array('a', 'b'), CAST(nullif(id, 0) AS INT)), 'z'), " +
          "coalesce(array('a', 'b')[CAST(nullif(id, 0) AS INT) - 1], 'z') FROM range(2)"),
        Seq(Row("z", "z"), Row("a", "a")))
    }
  }

  test("SPARK-60755: element_at and array index compile when the result is not nullable") {
    // The first element cannot be NULL, but the array can contain NULL.
    val df = spark.range(2).selectExpr("id", "if(id = 0, 'a', NULL) AS s")
    val notNullable = "element_at(array(coalesce(s, 'z'), s), 1)"
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString) {
        checkAnswer(df.selectExpr(notNullable), Seq(Row("a"), Row("z")))
        checkAnswer(df.where(s"$notNullable = 'z'").select("id"), Seq(Row(1)))
        // The ordering of `TakeOrderedAndProjectExec` has no interpreted fallback.
        checkAnswer(df.orderBy(expr(notNullable).desc).limit(1).select("id"), Seq(Row(1)))
      }
    }
    // Under ANSI, an out-of-bounds index raises an error, so the result is not nullable.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      checkError(
        exception = intercept[SparkArrayIndexOutOfBoundsException] {
          df.where("element_at(array(s), 5) = 'x'").collect()
        },
        condition = "INVALID_ARRAY_INDEX_IN_ELEMENT_AT",
        parameters = Map("indexValue" -> "5", "arraySize" -> "1"),
        context = ExpectedContext(fragment = "element_at(array(s), 5)", start = 0, stop = 22))
      checkError(
        exception = intercept[SparkArrayIndexOutOfBoundsException] {
          df.selectExpr("array(s)[5]").collect()
        },
        condition = "INVALID_ARRAY_INDEX",
        parameters = Map("indexValue" -> "5", "arraySize" -> "1"),
        context = ExpectedContext(fragment = "array(s)[5]", start = 0, stop = 10))
    }
  }

  test("element_at function") {
    val df = Seq(
      (Seq[String]("1", "2", "3"), 1),
      (Seq[String](null, ""), -1),
      (Seq[String](), 2)
    ).toDF("a", "b")

    intercept[Exception] {
      checkAnswer(
        df.select(element_at(df("a"), 0)),
        Seq(Row(null), Row(null), Row(null))
      )
    }.getMessage.contains("SQL array indices start at 1")
    intercept[Exception] {
      checkAnswer(
        df.select(element_at(df("a"), 1.1)),
        Seq(Row(null), Row(null), Row(null))
      )
    }
    if (!conf.ansiEnabled) {
      checkAnswer(
        df.select(element_at(df("a"), 4)),
        Seq(Row(null), Row(null), Row(null))
      )
      checkAnswer(
        df.select(element_at(df("a"), df("b"))),
        Seq(Row("1"), Row(""), Row(null))
      )
      checkAnswer(
        df.selectExpr("element_at(a, b)"),
        Seq(Row("1"), Row(""), Row(null))
      )

      checkAnswer(
        df.select(element_at(df("a"), 1)),
        Seq(Row("1"), Row(null), Row(null))
      )
      checkAnswer(
        df.select(element_at(df("a"), -1)),
        Seq(Row("3"), Row(""), Row(null))
      )

      checkAnswer(
        df.selectExpr("element_at(a, 4)"),
        Seq(Row(null), Row(null), Row(null))
      )

      checkAnswer(
        df.selectExpr("element_at(a, 1)"),
        Seq(Row("1"), Row(null), Row(null))
      )
      checkAnswer(
        df.selectExpr("element_at(a, -1)"),
        Seq(Row("3"), Row(""), Row(null))
      )
    }

    checkError(
      exception = intercept[AnalysisException] {
        Seq(("a string element", 1)).toDF().selectExpr("element_at(_1, _2)")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"element_at(_1, _2)\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"_1\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "(\"ARRAY\" or \"MAP\")"
      ),
      queryContext = Array(ExpectedContext("", "", 0, 17, "element_at(_1, _2)"))
    )

    checkAnswer(
      OneRowRelation().selectExpr("element_at(array(2, 1), 2S)"),
      Seq(Row(1))
    )

    checkAnswer(
      OneRowRelation().selectExpr("element_at(array('a', 'b'), 1Y)"),
      Seq(Row("a"))
    )

    checkAnswer(
      OneRowRelation().selectExpr("element_at(array(1, 2, 3), 3)"),
      Seq(Row(3))
    )

    checkError(
      exception = intercept[AnalysisException] {
        OneRowRelation().selectExpr("element_at(array('a', 'b'), 1L)")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"element_at(array(a, b), 1)\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"1\"",
        "inputType" -> "\"BIGINT\"",
        "requiredType" -> "\"INT\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 30, "element_at(array('a', 'b'), 1L)"))
    )

    checkAnswer(
      OneRowRelation().selectExpr("element_at(map(1, 'a', 2, 'b'), 2Y)"),
      Seq(Row("b"))
    )

    checkAnswer(
      OneRowRelation().selectExpr("element_at(map(1, 'a', 2, 'b'), 1S)"),
      Seq(Row("a"))
    )

    checkAnswer(
      OneRowRelation().selectExpr("element_at(map(1, 'a', 2, 'b'), 2)"),
      Seq(Row("b"))
    )

    checkAnswer(
      OneRowRelation().selectExpr("element_at(map(1, 'a', 2, 'b'), 2L)"),
      Seq(Row("b"))
    )

    checkAnswer(
      OneRowRelation().selectExpr("element_at(map(1, 'a', 2, 'b'), 1.0D)"),
      Seq(Row("a"))
    )

    if (!conf.ansiEnabled) {
      checkAnswer(
        OneRowRelation().selectExpr("element_at(map(1, 'a', 2, 'b'), 1.23D)"),
        Seq(Row(null))
      )
    }

    checkError(
      exception = intercept[AnalysisException] {
        OneRowRelation().selectExpr("element_at(map(1, 'a', 2, 'b'), '1')")
      },
      condition = "DATATYPE_MISMATCH.MAP_FUNCTION_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"element_at(map(1, a, 2, b), 1)\"",
        "functionName" -> "`element_at`",
        "dataType" -> "\"MAP\"",
        "leftType" -> "\"MAP<INT, STRING>\"",
        "rightType" -> "\"STRING\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 35, "element_at(map(1, 'a', 2, 'b'), '1')"))
    )
  }

  test("SPARK-40214: get function") {
    val df = Seq(
      (Seq[String]("1", "2", "3"), 2),
      (Seq[String](null, ""), 1),
      (Seq[String](), 2),
      (null, 3)
    ).toDF("a", "b")

    checkAnswer(
      df.select(get(df("a"), lit(-1))),
      Seq(Row(null), Row(null), Row(null), Row(null))
    )
    checkAnswer(
      df.select(get(df("a"), lit(0))),
      Seq(Row("1"), Row(null), Row(null), Row(null))
    )
    checkAnswer(
      df.select(get(df("a"), lit(1))),
      Seq(Row("2"), Row(""), Row(null), Row(null))
    )
    checkAnswer(
      df.select(get(df("a"), lit(2))),
      Seq(Row("3"), Row(null), Row(null), Row(null))
    )
    checkAnswer(
      df.select(get(df("a"), lit(3))),
      Seq(Row(null), Row(null), Row(null), Row(null))
    )
    checkAnswer(
      df.select(get(df("a"), df("b"))),
      Seq(Row("3"), Row(""), Row(null), Row(null))
    )
    checkAnswer(
      df.select(get(df("a"), df("b") - 1)),
      Seq(Row("2"), Row(null), Row(null), Row(null))
    )
  }

  test("array_union functions") {
    val df1 = Seq((Array(1, 2, 3), Array(4, 2))).toDF("a", "b")
    val ans1 = Row(Seq(1, 2, 3, 4))
    checkAnswer(df1.select(array_union($"a", $"b")), ans1)
    checkAnswer(df1.selectExpr("array_union(a, b)"), ans1)

    val df2 = Seq((Array[Integer](1, 2, null, 4, 5), Array(-5, 4, -3, 2, -1))).toDF("a", "b")
    val ans2 = Row(Seq(1, 2, null, 4, 5, -5, -3, -1))
    checkAnswer(df2.select(array_union($"a", $"b")), ans2)
    checkAnswer(df2.selectExpr("array_union(a, b)"), ans2)

    val df3 = Seq((Array(1L, 2L, 3L), Array(4L, 2L))).toDF("a", "b")
    val ans3 = Row(Seq(1L, 2L, 3L, 4L))
    checkAnswer(df3.select(array_union($"a", $"b")), ans3)
    checkAnswer(df3.selectExpr("array_union(a, b)"), ans3)

    val df4 = Seq((Array[java.lang.Long](1L, 2L, null, 4L, 5L), Array(-5L, 4L, -3L, 2L, -1L)))
      .toDF("a", "b")
    val ans4 = Row(Seq(1L, 2L, null, 4L, 5L, -5L, -3L, -1L))
    checkAnswer(df4.select(array_union($"a", $"b")), ans4)
    checkAnswer(df4.selectExpr("array_union(a, b)"), ans4)

    val df5 = Seq((Array("b", "a", "c"), Array("b", null, "a", "g"))).toDF("a", "b")
    val ans5 = Row(Seq("b", "a", "c", null, "g"))
    checkAnswer(df5.select(array_union($"a", $"b")), ans5)
    checkAnswer(df5.selectExpr("array_union(a, b)"), ans5)

    val df6 = Seq((null, Array("a"))).toDF("a", "b")
    checkError(
      exception = intercept[AnalysisException] {
        df6.select(array_union($"a", $"b"))
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_union(a, b)\"",
        "functionName" -> "`array_union`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"VOID\"",
        "rightType" -> "\"ARRAY<STRING>\""),
      context =
        ExpectedContext(
          fragment = "array_union",
          callSitePattern = getCurrentClassCallSitePattern))

    checkError(
      exception = intercept[AnalysisException] {
        df6.selectExpr("array_union(a, b)")
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_union(a, b)\"",
        "functionName" -> "`array_union`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"VOID\"",
        "rightType" -> "\"ARRAY<STRING>\""),
      context = ExpectedContext(
        fragment = "array_union(a, b)",
        start = 0,
        stop = 16
      )
    )

    val df7 = Seq((null, null)).toDF("a", "b")
    checkError(
      exception = intercept[AnalysisException] {
        df7.select(array_union($"a", $"b"))
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_union(a, b)\"",
        "functionName" -> "`array_union`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"VOID\"",
        "rightType" -> "\"VOID\""),
      context = ExpectedContext(
        fragment = "array_union", callSitePattern = getCurrentClassCallSitePattern)
    )
    checkError(
      exception = intercept[AnalysisException] {
        df7.selectExpr("array_union(a, b)")
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_union(a, b)\"",
        "functionName" -> "`array_union`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"VOID\"",
        "rightType" -> "\"VOID\""),
      context = ExpectedContext(
        fragment = "array_union(a, b)",
        start = 0,
        stop = 16
      )
    )

    val df8 = Seq((Array(Array(1)), Array("a"))).toDF("a", "b")
    checkError(
      exception = intercept[AnalysisException] {
        df8.select(array_union($"a", $"b"))
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_union(a, b)\"",
        "functionName" -> "`array_union`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"ARRAY<ARRAY<INT>>\"",
        "rightType" -> "\"ARRAY<STRING>\""),
      queryContext = Array(ExpectedContext(
        fragment = "array_union", callSitePattern = getCurrentClassCallSitePattern))
    )
    checkError(
      exception = intercept[AnalysisException] {
        df8.selectExpr("array_union(a, b)")
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_union(a, b)\"",
        "functionName" -> "`array_union`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"ARRAY<ARRAY<INT>>\"",
        "rightType" -> "\"ARRAY<STRING>\""),
      context = ExpectedContext(
        fragment = "array_union(a, b)",
        start = 0,
        stop = 16
      )
    )
  }

  test("concat function - arrays") {
    val nseqi : Seq[Int] = null
    val nseqs : Seq[String] = null
    val df = Seq(
      (Seq(1), Seq(2, 3), Seq(5L, 6L), nseqi, Seq("a", "b", "c"), Seq("d", "e"), Seq("f"), nseqs),
      (Seq(1, 0), Seq.empty[Int], Seq(2L), nseqi, Seq("a"), Seq.empty[String], Seq(null), nseqs)
    ).toDF("i1", "i2", "i3", "in", "s1", "s2", "s3", "sn")

    // Simple test cases
    def simpleTest(): Unit = {
      if (!conf.ansiEnabled) {
        checkAnswer(
          df.select(concat($"i1", $"s1")),
          Seq(Row(Seq("1", "a", "b", "c")), Row(Seq("1", "0", "a")))
        )
      }
      checkAnswer(
        df.select(concat($"i1", $"i2", $"i3")),
        Seq(Row(Seq(1, 2, 3, 5, 6)), Row(Seq(1, 0, 2)))
      )
      checkAnswer(
        df.selectExpr("concat(array(1, null), i2, i3)"),
        Seq(Row(Seq(1, null, 2, 3, 5, 6)), Row(Seq(1, null, 2)))
      )
      checkAnswer(
        df.select(concat($"s1", $"s2", $"s3")),
        Seq(Row(Seq("a", "b", "c", "d", "e", "f")), Row(Seq("a", null)))
      )
      checkAnswer(
        df.selectExpr("concat(s1, s2, s3)"),
        Seq(Row(Seq("a", "b", "c", "d", "e", "f")), Row(Seq("a", null)))
      )
    }

    // Test with local relation, the Project will be evaluated without codegen
    simpleTest()
    // Test with cached relation, the Project will be evaluated with codegen
    df.cache()
    simpleTest()

    // Null test cases
    def nullTest(): Unit = {
      checkAnswer(
        df.select(concat($"i1", $"in")),
        Seq(Row(null), Row(null))
      )
      checkAnswer(
        df.select(concat($"in", $"i1")),
        Seq(Row(null), Row(null))
      )
      checkAnswer(
        df.select(concat($"s1", $"sn")),
        Seq(Row(null), Row(null))
      )
      checkAnswer(
        df.select(concat($"sn", $"s1")),
        Seq(Row(null), Row(null))
      )
    }

    // Test with local relation, the Project will be evaluated without codegen
    df.unpersist(blocking = true)
    nullTest()
    // Test with cached relation, the Project will be evaluated with codegen
    df.cache()
    nullTest()

    // Type error test cases
    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("concat(i1, i2, null)")
      },
      condition = "DATATYPE_MISMATCH.DATA_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"concat(i1, i2, NULL)\"",
        "functionName" -> "`concat`",
        "dataType" -> "(\"ARRAY<INT>\" or \"ARRAY<INT>\" or \"STRING\")"
      ),
      queryContext = Array(ExpectedContext("", "", 0, 19, "concat(i1, i2, null)"))
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("concat(i1, array(i1, i2))")
      },
      condition = "DATATYPE_MISMATCH.DATA_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"concat(i1, array(i1, i2))\"",
        "functionName" -> "`concat`",
        "dataType" -> "(\"ARRAY<INT>\" or \"ARRAY<ARRAY<INT>>\")"
      ),
      queryContext = Array(ExpectedContext("", "", 0, 24, "concat(i1, array(i1, i2))"))
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("concat(map(1, 2), map(3, 4))")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"concat(map(1, 2), map(3, 4))\"",
        "paramIndex" -> "first",
        "requiredType" -> "(\"STRING\" or \"BINARY\" or \"ARRAY\")",
        "inputSql" -> "\"map(1, 2)\"",
        "inputType" -> "\"MAP<INT, INT>\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 27, "concat(map(1, 2), map(3, 4))"))
    )
  }

  test("SPARK-31227: Non-nullable null type should not coerce to nullable type in concat") {
    val actual = spark.range(1).selectExpr("concat(array(), array(1)) as arr")
    val expected = spark.range(1).selectExpr("array(1) as arr")
    checkAnswer(actual, expected)
    assert(actual.schema === expected.schema)
  }

  test("flatten function") {
    // Test cases with a primitive type
    val intDF = Seq(
      (Seq(Seq(1, 2, 3), Seq(4, 5), Seq(6))),
      (Seq(Seq(1, 2))),
      (Seq(Seq(1), Seq.empty)),
      (Seq(Seq.empty, Seq(1))),
      (Seq(Seq.empty, Seq.empty)),
      (Seq(Seq(1), null)),
      (Seq(null, Seq(1))),
      (Seq(null, null))
    ).toDF("i")

    val intDFResult = Seq(
      Row(Seq(1, 2, 3, 4, 5, 6)),
      Row(Seq(1, 2)),
      Row(Seq(1)),
      Row(Seq(1)),
      Row(Seq.empty),
      Row(null),
      Row(null),
      Row(null))

    def testInt(): Unit = {
      checkAnswer(intDF.select(flatten($"i")), intDFResult)
      checkAnswer(intDF.selectExpr("flatten(i)"), intDFResult)
    }

    // Test with local relation, the Project will be evaluated without codegen
    testInt()
    // Test with cached relation, the Project will be evaluated with codegen
    intDF.cache()
    testInt()

    // Test cases with non-primitive types
    val strDF = Seq(
      (Seq(Seq("a", "b"), Seq("c"), Seq("d", "e", "f"))),
      (Seq(Seq("a", "b"))),
      (Seq(Seq("a", null), Seq(null, "b"), Seq(null, null))),
      (Seq(Seq("a"), Seq.empty)),
      (Seq(Seq.empty, Seq("a"))),
      (Seq(Seq.empty, Seq.empty)),
      (Seq(Seq("a"), null)),
      (Seq(null, Seq("a"))),
      (Seq(null, null))
    ).toDF("s")

    val strDFResult = Seq(
      Row(Seq("a", "b", "c", "d", "e", "f")),
      Row(Seq("a", "b")),
      Row(Seq("a", null, null, "b", null, null)),
      Row(Seq("a")),
      Row(Seq("a")),
      Row(Seq.empty),
      Row(null),
      Row(null),
      Row(null))

    def testString(): Unit = {
      checkAnswer(strDF.select(flatten($"s")), strDFResult)
      checkAnswer(strDF.selectExpr("flatten(s)"), strDFResult)
    }

    // Test with local relation, the Project will be evaluated without codegen
    testString()
    // Test with cached relation, the Project will be evaluated with codegen
    strDF.cache()
    testString()

    val arrDF = Seq((1, "a", Seq(1, 2, 3))).toDF("i", "s", "arr")

    def testArray(): Unit = {
      checkAnswer(
        arrDF.selectExpr("flatten(array(arr, array(null, 5), array(6, null)))"),
        Seq(Row(Seq(1, 2, 3, null, 5, 6, null))))
      checkAnswer(
        arrDF.selectExpr("flatten(array(array(arr, arr), array(arr)))"),
        Seq(Row(Seq(Seq(1, 2, 3), Seq(1, 2, 3), Seq(1, 2, 3)))))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testArray()
    // Test with cached relation, the Project will be evaluated with codegen
    arrDF.cache()
    testArray()

    // Error test cases
    val oneRowDF = Seq((1, "a", Seq(1, 2, 3))).toDF("i", "s", "arr")
    checkError(
      exception = intercept[AnalysisException] {
        oneRowDF.select(flatten($"arr"))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"flatten(arr)\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"arr\"",
        "inputType" -> "\"ARRAY<INT>\"",
        "requiredType" -> "\"ARRAY\" of \"ARRAY\""
      ),
      context = ExpectedContext(
        fragment = "flatten", callSitePattern = getCurrentClassCallSitePattern)
    )
    checkError(
      exception = intercept[AnalysisException] {
        oneRowDF.select(flatten($"i"))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"flatten(i)\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"i\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"ARRAY\" of \"ARRAY\""
      ),
      queryContext = Array(ExpectedContext(
        fragment = "flatten", callSitePattern = getCurrentClassCallSitePattern))
    )
    checkError(
      exception = intercept[AnalysisException] {
        oneRowDF.select(flatten($"s"))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"flatten(s)\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"s\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"ARRAY\" of \"ARRAY\""
      ),
      queryContext = Array(ExpectedContext(
        fragment = "flatten", callSitePattern = getCurrentClassCallSitePattern))
    )
    checkError(
      exception = intercept[AnalysisException] {
        oneRowDF.selectExpr("flatten(null)")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"flatten(NULL)\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"NULL\"",
        "inputType" -> "\"VOID\"",
        "requiredType" -> "\"ARRAY\" of \"ARRAY\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 12, "flatten(null)"))
    )
  }

  test("array_repeat function") {
    val strDF = Seq(
      ("hi", 2),
      (null, 2)
    ).toDF("a", "b")

    val strDFTwiceResult = Seq(
      Row(Seq("hi", "hi")),
      Row(Seq(null, null))
    )

    def testString(): Unit = {
      checkAnswer(strDF.select(array_repeat($"a", 2)), strDFTwiceResult)
      checkAnswer(strDF.select(array_repeat($"a", $"b")), strDFTwiceResult)
      checkAnswer(strDF.selectExpr("array_repeat(a, 2)"), strDFTwiceResult)
      checkAnswer(strDF.selectExpr("array_repeat(a, b)"), strDFTwiceResult)
    }

    // Test with local relation, the Project will be evaluated without codegen
    testString()
    // Test with cached relation, the Project will be evaluated with codegen
    strDF.cache()
    testString()

    val intDF = {
      val schema = StructType(Seq(
        StructField("a", IntegerType),
        StructField("b", IntegerType)))
      val data = Seq(
        Row(3, 2),
        Row(null, 2)
      )
      spark.createDataFrame(spark.sparkContext.parallelize(data), schema)
    }

    val intDFTwiceResult = Seq(
      Row(Seq(3, 3)),
      Row(Seq(null, null))
    )

    def testInt(): Unit = {
      checkAnswer(intDF.select(array_repeat($"a", 2)), intDFTwiceResult)
      checkAnswer(intDF.select(array_repeat($"a", $"b")), intDFTwiceResult)
      checkAnswer(intDF.selectExpr("array_repeat(a, 2)"), intDFTwiceResult)
      checkAnswer(intDF.selectExpr("array_repeat(a, b)"), intDFTwiceResult)
    }

    // Test with local relation, the Project will be evaluated without codegen
    testInt()
    // Test with cached relation, the Project will be evaluated with codegen
    intDF.cache()
    testInt()

    val nullCountDF = {
      val schema = StructType(Seq(
        StructField("a", StringType),
        StructField("b", IntegerType)))
      val data = Seq(
        Row("hi", null),
        Row(null, null)
      )
      spark.createDataFrame(spark.sparkContext.parallelize(data), schema)
    }

    def testNull(): Unit = {
      checkAnswer(
        nullCountDF.select(array_repeat($"a", $"b")),
        Seq(Row(null), Row(null))
      )
    }

    // Test with local relation, the Project will be evaluated without codegen
    testNull()
    // Test with cached relation, the Project will be evaluated with codegen
    nullCountDF.cache()
    testNull()

    // Error test cases
    val invalidTypeDF = Seq(("hi", "1")).toDF("a", "b")

    checkError(
      exception = intercept[AnalysisException] {
        invalidTypeDF.select(array_repeat($"a", $"b"))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"array_repeat(a, b)\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"b\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"INT\""
      ),
      context = ExpectedContext(
        fragment = "array_repeat", callSitePattern = getCurrentClassCallSitePattern)
    )
    checkError(
      exception = intercept[AnalysisException] {
        invalidTypeDF.select(array_repeat($"a", lit("1")))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"array_repeat(a, 1)\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"1\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"INT\""
      ),
      queryContext = Array(ExpectedContext(
        fragment = "array_repeat", callSitePattern = getCurrentClassCallSitePattern))
    )
    checkError(
      exception = intercept[AnalysisException] {
        invalidTypeDF.selectExpr("array_repeat(a, 1.0)")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"array_repeat(a, 1.0)\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"1.0\"",
        "inputType" -> "\"DECIMAL(2,1)\"",
        "requiredType" -> "\"INT\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 19, "array_repeat(a, 1.0)"))
    )
  }

  test("SPARK-41233: array prepend") {
    val df = Seq(
      (Array[Int](2, 3, 4), Array("b", "c", "d"), Array("", ""), 2),
      (Array.empty[Int], Array.empty[String], Array.empty[String], 2),
      (null, null, null, 2)).toDF("a", "b", "c", "d")
    checkAnswer(
      df.select(array_prepend($"a", 1), array_prepend($"b", "a"), array_prepend($"c", "")),
      Seq(
        Row(Seq(1, 2, 3, 4), Seq("a", "b", "c", "d"), Seq("", "", "")),
        Row(Seq(1), Seq("a"), Seq("")),
        Row(null, null, null)))
    checkAnswer(
      df.select(array_prepend($"a", $"d")),
      Seq(
        Row(Seq(2, 2, 3, 4)),
        Row(Seq(2)),
        Row(null)))
    checkAnswer(
      df.selectExpr("array_prepend(a, d)"),
      Seq(
        Row(Seq(2, 2, 3, 4)),
        Row(Seq(2)),
        Row(null)))
    checkAnswer(
      OneRowRelation().selectExpr("array_prepend(array(1, 2), 1.23D)"),
      Seq(
        Row(Seq(1.23, 1.0, 2.0))
      )
    )
    checkAnswer(
      df.selectExpr("array_prepend(a, 1)", "array_prepend(b, \"a\")", "array_prepend(c, \"\")"),
      Seq(
        Row(Seq(1, 2, 3, 4), Seq("a", "b", "c", "d"), Seq("", "", "")),
        Row(Seq(1), Seq("a"), Seq("")),
        Row(null, null, null)))
    checkError(
      exception = intercept[AnalysisException] {
        Seq(("a string element", "a")).toDF().selectExpr("array_prepend(_1, _2)")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "paramIndex" -> "first",
        "sqlExpr" -> "\"array_prepend(_1, _2)\"",
        "inputSql" -> "\"_1\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"ARRAY\""),
      queryContext = Array(ExpectedContext("", "", 0, 20, "array_prepend(_1, _2)")))
    checkError(
      exception = intercept[AnalysisException] {
        OneRowRelation().selectExpr("array_prepend(array(1, 2), '1')")
      },
      condition = "DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_prepend(array(1, 2), 1)\"",
        "functionName" -> "`array_prepend`",
        "dataType" -> "\"ARRAY\"",
        "leftType" -> "\"ARRAY<INT>\"",
        "rightType" -> "\"STRING\""),
      queryContext = Array(ExpectedContext("", "", 0, 30, "array_prepend(array(1, 2), '1')")))
    val df2 = Seq((Array[String]("a", "b", "c"), "d"),
      (null, "d"),
      (Array[String]("x", "y", "z"), null),
      (null, null)
    ).toDF("a", "b")
    checkAnswer(df2.selectExpr("array_prepend(a, b)"),
      Seq(Row(Seq("d", "a", "b", "c")), Row(null), Row(Seq(null, "x", "y", "z")), Row(null)))
    val dataA = Seq[Array[Byte]](
      Array[Byte](5, 6),
      Array[Byte](1, 2),
      Array[Byte](1, 2),
      Array[Byte](5, 6))
    val dataB = Seq[Array[Int]](Array[Int](1, 2), Array[Int](3, 4))
    val df3 = Seq((dataA, dataB)).toDF("a", "b")
    val dataToPrepend = Array[Byte](5, 6)
    checkAnswer(
      df3.select(array_prepend($"a", null), array_prepend($"a", dataToPrepend)),
      Seq(Row(null +: dataA, dataToPrepend +: dataA)))
    checkAnswer(
      df3.select(array_prepend($"b", Array.empty[Int]), array_prepend($"b", Array[Int](5, 6))),
      Seq(Row(
        Seq(Seq.empty[Int], Seq[Int](1, 2), Seq[Int](3, 4)),
        Seq(Seq[Int](5, 6), Seq[Int](1, 2), Seq[Int](3, 4)))))
  }

  test("array remove") {
    val df = Seq(
      (Array[Int](2, 1, 2, 3), Array("a", "b", "c", "a"), Array("", ""), 2),
      (Array.empty[Int], Array.empty[String], Array.empty[String], 2),
      (null, null, null, 2)
    ).toDF("a", "b", "c", "d")
    checkAnswer(
      df.select(array_remove($"a", 2), array_remove($"b", "a"), array_remove($"c", "")),
      Seq(
        Row(Seq(1, 3), Seq("b", "c"), Seq.empty[String]),
        Row(Seq.empty[Int], Seq.empty[String], Seq.empty[String]),
        Row(null, null, null))
    )

    checkAnswer(
      df.select(array_remove($"a", $"d")),
      Seq(
        Row(Seq(1, 3)),
        Row(Seq.empty[Int]),
        Row(null))
    )

    checkAnswer(
      df.selectExpr("array_remove(a, d)"),
      Seq(
        Row(Seq(1, 3)),
        Row(Seq.empty[Int]),
        Row(null))
    )

    checkAnswer(
      OneRowRelation().selectExpr("array_remove(array(1, 2), 1.23D)"),
      Seq(
        Row(Seq(1.0, 2.0))
      )
    )

    checkAnswer(
      OneRowRelation().selectExpr("array_remove(array(1, 2), 1.0D)"),
      Seq(
        Row(Seq(2.0))
      )
    )

    checkAnswer(
      OneRowRelation().selectExpr("array_remove(array(1.0D, 2.0D), 2)"),
      Seq(
        Row(Seq(1.0))
      )
    )

    checkAnswer(
      OneRowRelation().selectExpr("array_remove(array(1.1D, 1.2D), 1)"),
      Seq(
        Row(Seq(1.1, 1.2))
      )
    )

    checkAnswer(
      df.selectExpr("array_remove(a, 2)", "array_remove(b, \"a\")",
        "array_remove(c, \"\")"),
      Seq(
        Row(Seq(1, 3), Seq("b", "c"), Seq.empty[String]),
        Row(Seq.empty[Int], Seq.empty[String], Seq.empty[String]),
        Row(null, null, null))
    )

    checkError(
      exception = intercept[AnalysisException] {
        Seq(("a string element", "a")).toDF().selectExpr("array_remove(_1, _2)")
      },
      condition = "DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_remove(_1, _2)\"",
        "functionName" -> "`array_remove`",
        "dataType" -> "\"ARRAY\"",
        "leftType" -> "\"STRING\"",
        "rightType" -> "\"STRING\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 19, "array_remove(_1, _2)"))
    )

    checkError(
      exception = intercept[AnalysisException] {
        OneRowRelation().selectExpr("array_remove(array(1, 2), '1')")
      },
      condition = "DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_remove(array(1, 2), 1)\"",
        "functionName" -> "`array_remove`",
        "dataType" -> "\"ARRAY\"",
        "leftType" -> "\"ARRAY<INT>\"",
        "rightType" -> "\"STRING\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 29, "array_remove(array(1, 2), '1')"))
    )
  }

  test("array_distinct functions") {
    val df = Seq(
      (Array[Int](2, 1, 3, 4, 3, 5), Array("b", "c", "a", "c", "b", "", "")),
      (Array.empty[Int], Array.empty[String]),
      (null, null)
    ).toDF("a", "b")
    checkAnswer(
      df.select(array_distinct($"a"), array_distinct($"b")),
      Seq(
        Row(Seq(2, 1, 3, 4, 5), Seq("b", "c", "a", "")),
        Row(Seq.empty[Int], Seq.empty[String]),
        Row(null, null))
    )
    checkAnswer(
      df.selectExpr("array_distinct(a)", "array_distinct(b)"),
      Seq(
        Row(Seq(2, 1, 3, 4, 5), Seq("b", "c", "a", "")),
        Row(Seq.empty[Int], Seq.empty[String]),
        Row(null, null))
    )
  }

  // Shuffle expressions should produce same results at retries in the same DataFrame.
  private def checkShuffleResult(df: DataFrame): Unit = {
    checkAnswer(df, df.collect())
  }

  test("shuffle function - array for primitive type not containing null") {
    val idfNotContainsNull = Seq(
      Seq(1, 9, 8, 7),
      Seq(5, 8, 9, 7, 2),
      Seq.empty,
      null
    ).toDF("i")

    def testArrayOfPrimitiveTypeNotContainsNull(): Unit = {
      checkShuffleResult(idfNotContainsNull.select(shuffle($"i")))
      checkShuffleResult(idfNotContainsNull.selectExpr("shuffle(i)"))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testArrayOfPrimitiveTypeNotContainsNull()
    // Test with cached relation, the Project will be evaluated with codegen
    idfNotContainsNull.cache()
    testArrayOfPrimitiveTypeNotContainsNull()
  }

  test("shuffle function - array for primitive type containing null") {
    val idfContainsNull = Seq[Seq[Integer]](
      Seq(1, 9, 8, null, 7),
      Seq(null, 5, 8, 9, 7, 2),
      Seq.empty,
      null
    ).toDF("i")

    def testArrayOfPrimitiveTypeContainsNull(): Unit = {
      checkShuffleResult(idfContainsNull.select(shuffle($"i")))
      checkShuffleResult(idfContainsNull.selectExpr("shuffle(i)"))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testArrayOfPrimitiveTypeContainsNull()
    // Test with cached relation, the Project will be evaluated with codegen
    idfContainsNull.cache()
    testArrayOfPrimitiveTypeContainsNull()
  }

  test("shuffle function - array for non-primitive type") {
    val sdf = Seq(
      Seq("c", "a", "b"),
      Seq("b", null, "c", null),
      Seq.empty,
      null
    ).toDF("s")

    def testNonPrimitiveType(): Unit = {
      checkShuffleResult(sdf.select(shuffle($"s")))
      checkShuffleResult(sdf.selectExpr("shuffle(s)"))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testNonPrimitiveType()
    // Test with cached relation, the Project will be evaluated with codegen
    sdf.cache()
    testNonPrimitiveType()
  }

  test("array_except functions") {
    val df1 = Seq((Array(1, 2, 4), Array(4, 2))).toDF("a", "b")
    val ans1 = Row(Seq(1))
    checkAnswer(df1.select(array_except($"a", $"b")), ans1)
    checkAnswer(df1.selectExpr("array_except(a, b)"), ans1)

    val df2 = Seq((Array[Integer](1, 2, null, 4, 5), Array[Integer](-5, 4, null, 2, -1)))
      .toDF("a", "b")
    val ans2 = Row(Seq(1, 5))
    checkAnswer(df2.select(array_except($"a", $"b")), ans2)
    checkAnswer(df2.selectExpr("array_except(a, b)"), ans2)

    val df3 = Seq((Array(1L, 2L, 4L), Array(4L, 2L))).toDF("a", "b")
    val ans3 = Row(Seq(1L))
    checkAnswer(df3.select(array_except($"a", $"b")), ans3)
    checkAnswer(df3.selectExpr("array_except(a, b)"), ans3)

    val df4 = Seq(
      (Array[java.lang.Long](1L, 2L, null, 4L, 5L), Array[java.lang.Long](-5L, 4L, null, 2L, -1L)))
      .toDF("a", "b")
    val ans4 = Row(Seq(1L, 5L))
    checkAnswer(df4.select(array_except($"a", $"b")), ans4)
    checkAnswer(df4.selectExpr("array_except(a, b)"), ans4)

    val df5 = Seq((Array("c", null, "a", "f"), Array("b", null, "a", "g"))).toDF("a", "b")
    val ans5 = Row(Seq("c", "f"))
    checkAnswer(df5.select(array_except($"a", $"b")), ans5)
    checkAnswer(df5.selectExpr("array_except(a, b)"), ans5)

    val df6 = Seq((null, null)).toDF("a", "b")
    checkError(
      exception = intercept[AnalysisException] {
        df6.select(array_except($"a", $"b"))
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_except(a, b)\"",
        "functionName" -> "`array_except`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"VOID\"",
        "rightType" -> "\"VOID\""
      ),
      context = ExpectedContext(
        fragment = "array_except", callSitePattern = getCurrentClassCallSitePattern)
    )
    checkError(
      exception = intercept[AnalysisException] {
        df6.selectExpr("array_except(a, b)")
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_except(a, b)\"",
        "functionName" -> "`array_except`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"VOID\"",
        "rightType" -> "\"VOID\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 17, "array_except(a, b)"))
    )
    val df7 = Seq((Array(1), Array("a"))).toDF("a", "b")
    checkError(
      exception = intercept[AnalysisException] {
        df7.select(array_except($"a", $"b"))
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_except(a, b)\"",
        "functionName" -> "`array_except`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"ARRAY<INT>\"",
        "rightType" -> "\"ARRAY<STRING>\""
      ),
      queryContext = Array(ExpectedContext(
        fragment = "array_except", callSitePattern = getCurrentClassCallSitePattern))
    )
    checkError(
      exception = intercept[AnalysisException] {
        df7.selectExpr("array_except(a, b)")
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_except(a, b)\"",
        "functionName" -> "`array_except`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"ARRAY<INT>\"",
        "rightType" -> "\"ARRAY<STRING>\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 17, "array_except(a, b)"))
    )
    val df8 = Seq((Array("a"), null)).toDF("a", "b")
    checkError(
      exception = intercept[AnalysisException] {
        df8.select(array_except($"a", $"b"))
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_except(a, b)\"",
        "functionName" -> "`array_except`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"ARRAY<STRING>\"",
        "rightType" -> "\"VOID\""
      ),
      queryContext = Array(ExpectedContext(
        fragment = "array_except", callSitePattern = getCurrentClassCallSitePattern))
    )
    checkError(
      exception = intercept[AnalysisException] {
        df8.selectExpr("array_except(a, b)")
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_except(a, b)\"",
        "functionName" -> "`array_except`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"ARRAY<STRING>\"",
        "rightType" -> "\"VOID\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 17, "array_except(a, b)"))
    )
    val df9 = Seq((null, Array("a"))).toDF("a", "b")
    checkError(
      exception = intercept[AnalysisException] {
        df9.select(array_except($"a", $"b"))
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_except(a, b)\"",
        "functionName" -> "`array_except`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"VOID\"",
        "rightType" -> "\"ARRAY<STRING>\""
      ),
      queryContext = Array(ExpectedContext(
        fragment = "array_except", callSitePattern = getCurrentClassCallSitePattern))
    )
    checkError(
      exception = intercept[AnalysisException] {
        df9.selectExpr("array_except(a, b)")
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_except(a, b)\"",
        "functionName" -> "`array_except`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"VOID\"",
        "rightType" -> "\"ARRAY<STRING>\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 17, "array_except(a, b)"))
    )

    val df10 = Seq(
      (Array[Integer](1, 2), Array[Integer](2)),
      (Array[Integer](1, 2), Array[Integer](1, null)),
      (Array[Integer](1, null, 3), Array[Integer](1, 2)),
      (Array[Integer](1, null), Array[Integer](2, null))
    ).toDF("a", "b")
    val result10 = df10.select(array_except($"a", $"b"))
    val expectedType10 = ArrayType(IntegerType, containsNull = true)
    assert(result10.first().schema(0).dataType === expectedType10)
  }

  test("array_intersect functions") {
    val df1 = Seq((Array(1, 2, 4), Array(4, 2))).toDF("a", "b")
    val ans1 = Row(Seq(2, 4))
    checkAnswer(df1.select(array_intersect($"a", $"b")), ans1)
    checkAnswer(df1.selectExpr("array_intersect(a, b)"), ans1)

    val df2 = Seq((Array[Integer](1, 2, null, 4, 5), Array[Integer](-5, 4, null, 2, -1)))
      .toDF("a", "b")
    val ans2 = Row(Seq(2, null, 4))
    checkAnswer(df2.select(array_intersect($"a", $"b")), ans2)
    checkAnswer(df2.selectExpr("array_intersect(a, b)"), ans2)

    val df3 = Seq((Array(1L, 2L, 4L), Array(4L, 2L))).toDF("a", "b")
    val ans3 = Row(Seq(2L, 4L))
    checkAnswer(df3.select(array_intersect($"a", $"b")), ans3)
    checkAnswer(df3.selectExpr("array_intersect(a, b)"), ans3)

    val df4 = Seq(
      (Array[java.lang.Long](1L, 2L, null, 4L, 5L), Array[java.lang.Long](-5L, 4L, null, 2L, -1L)))
      .toDF("a", "b")
    val ans4 = Row(Seq(2L, null, 4L))
    checkAnswer(df4.select(array_intersect($"a", $"b")), ans4)
    checkAnswer(df4.selectExpr("array_intersect(a, b)"), ans4)

    val df5 = Seq((Array("c", null, "a", "f"), Array("b", "a", null, "g"))).toDF("a", "b")
    val ans5 = Row(Seq(null, "a"))
    checkAnswer(df5.select(array_intersect($"a", $"b")), ans5)
    checkAnswer(df5.selectExpr("array_intersect(a, b)"), ans5)

    val df6 = Seq((null, null)).toDF("a", "b")
    checkError(
      exception = intercept[AnalysisException] {
        df6.select(array_intersect($"a", $"b"))
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_intersect(a, b)\"",
        "functionName" -> "`array_intersect`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"VOID\"",
        "rightType" -> "\"VOID\""
      ),
      context = ExpectedContext(
        fragment = "array_intersect", callSitePattern = getCurrentClassCallSitePattern)
    )
    checkError(
      exception = intercept[AnalysisException] {
        df6.selectExpr("array_intersect(a, b)")
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_intersect(a, b)\"",
        "functionName" -> "`array_intersect`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"VOID\"",
        "rightType" -> "\"VOID\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 20, "array_intersect(a, b)"))
    )

    val df7 = Seq((Array(1), Array("a"))).toDF("a", "b")
    checkError(
      exception = intercept[AnalysisException] {
        df7.select(array_intersect($"a", $"b"))
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_intersect(a, b)\"",
        "functionName" -> "`array_intersect`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"ARRAY<INT>\"",
        "rightType" -> "\"ARRAY<STRING>\""
      ),
      queryContext = Array(ExpectedContext(
        fragment = "array_intersect", callSitePattern = getCurrentClassCallSitePattern))
    )
    checkError(
      exception = intercept[AnalysisException] {
        df7.selectExpr("array_intersect(a, b)")
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_intersect(a, b)\"",
        "functionName" -> "`array_intersect`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"ARRAY<INT>\"",
        "rightType" -> "\"ARRAY<STRING>\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 20, "array_intersect(a, b)"))
    )

    val df8 = Seq((null, Array("a"))).toDF("a", "b")
    checkError(
      exception = intercept[AnalysisException] {
        df8.select(array_intersect($"a", $"b"))
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_intersect(a, b)\"",
        "functionName" -> "`array_intersect`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"VOID\"",
        "rightType" -> "\"ARRAY<STRING>\""
      ),
      queryContext = Array(
        ExpectedContext(
          fragment = "array_intersect",
          callSitePattern = getCurrentClassCallSitePattern))
    )
    checkError(
      exception = intercept[AnalysisException] {
        df8.selectExpr("array_intersect(a, b)")
      },
      condition = "DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"array_intersect(a, b)\"",
        "functionName" -> "`array_intersect`",
        "arrayType" -> "\"ARRAY\"",
        "leftType" -> "\"VOID\"",
        "rightType" -> "\"ARRAY<STRING>\""
      ),
      queryContext = Array(ExpectedContext("", "", 0, 20, "array_intersect(a, b)"))
    )
  }

  test("array_insert functions") {
    val fiveShort: Short = 5

    val df1 = Seq((Array[Integer](3, 2, 5, 1, 2), 6, 3)).toDF("a", "b", "c")
    val df2 = Seq((Array[Short](1, 2, 3, 4), 5, fiveShort)).toDF("a", "b", "c")
    val df3 = Seq((Array[Double](3.0, 2.0, 5.0, 1.0, 2.0), 2, 3.0)).toDF("a", "b", "c")
    val df4 = Seq((Array[Boolean](true, false), 3, false)).toDF("a", "b", "c")
    val df5 = Seq((Array[String]("a", "b", "c"), 0, "d")).toDF("a", "b", "c")
    val df6 = Seq((Array[String]("a", null, "b", "c"), 5, "d")).toDF("a", "b", "c")

    checkAnswer(df1.selectExpr("array_insert(a, b, c)"), Seq(Row(Seq(3, 2, 5, 1, 2, 3))))
    checkAnswer(df2.selectExpr("array_insert(a, b, c)"), Seq(Row(Seq[Short](1, 2, 3, 4, 5))))
    checkAnswer(
      df3.selectExpr("array_insert(a, b, c)"),
      Seq(Row(Seq[Double](3.0, 3.0, 2.0, 5.0, 1.0, 2.0)))
    )
    checkAnswer(df4.selectExpr("array_insert(a, b, c)"), Seq(Row(Seq(true, false, false))))

    checkError(
      exception = intercept[SparkRuntimeException] {
        df5.selectExpr("array_insert(a, b, c)").show()
      },
      condition = "INVALID_INDEX_OF_ZERO",
      parameters = Map.empty,
      context = ExpectedContext(
        fragment = "array_insert(a, b, c)",
        start = 0,
        stop = 20)
    )

    checkAnswer(df5.select(
      array_insert(col("a"), lit(1), col("c"))),
      Seq(Row(Seq("d", "a", "b", "c")))
    )
    // null checks
    checkAnswer(df6.selectExpr("array_insert(a, b, c)"), Seq(Row(Seq("a", null, "b", "c", "d"))))
    checkAnswer(df6.select(
      array_insert(col("a"), col("b"), lit(null).cast("string"))),
      Seq(Row(Seq("a", null, "b", "c", null)))
    )
    checkAnswer(
      df5.select(array_insert(col("a"), lit(null).cast("integer"), col("c"))),
      Seq(Row(null))
    )
    checkAnswer(
      df5.select(array_insert(lit(null).cast("array<string>"), col("b"), col("c"))),
      Seq(Row(null))
    )
    checkAnswer(df1.selectExpr("array_insert(a, 7, c)"), Seq(Row(Seq(3, 2, 5, 1, 2, null, 3))))
    checkAnswer(df1.selectExpr("array_insert(a, -6, c)"), Seq(Row(Seq(3, 3, 2, 5, 1, 2))))

    withSQLConf(SQLConf.LEGACY_NEGATIVE_INDEX_IN_ARRAY_INSERT.key -> "true") {
      checkAnswer(df1.selectExpr("array_insert(a, -6, c)"), Seq(Row(Seq(3, null, 3, 2, 5, 1, 2))))
    }
  }

  test("transform function - array for primitive type not containing null") {
    val df = Seq(
      Seq(1, 9, 8, 7),
      Seq(5, 8, 9, 7, 2),
      Seq.empty,
      null
    ).toDF("i")

    def testArrayOfPrimitiveTypeNotContainsNull(): Unit = {
      checkAnswer(df.selectExpr("transform(i, x -> x + 1)"),
        Seq(
          Row(Seq(2, 10, 9, 8)),
          Row(Seq(6, 9, 10, 8, 3)),
          Row(Seq.empty),
          Row(null)))
      checkAnswer(df.selectExpr("transform(i, (x, i) -> x + i)"),
        Seq(
          Row(Seq(1, 10, 10, 10)),
          Row(Seq(5, 9, 11, 10, 6)),
          Row(Seq.empty),
          Row(null)))
      checkAnswer(df.select(transform(col("i"), x => x + 1)),
        Seq(
          Row(Seq(2, 10, 9, 8)),
          Row(Seq(6, 9, 10, 8, 3)),
          Row(Seq.empty),
          Row(null)))
      checkAnswer(df.select(transform(col("i"), (x, i) => x + i)),
        Seq(
          Row(Seq(1, 10, 10, 10)),
          Row(Seq(5, 9, 11, 10, 6)),
          Row(Seq.empty),
          Row(null)))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testArrayOfPrimitiveTypeNotContainsNull()
    // Test with cached relation, the Project will be evaluated with codegen
    df.cache()
    testArrayOfPrimitiveTypeNotContainsNull()
  }

  test("transform function - array for primitive type containing null") {
    val df = Seq[Seq[Integer]](
      Seq(1, 9, 8, null, 7),
      Seq(5, null, 8, 9, 7, 2),
      Seq.empty,
      null
    ).toDF("i")

    def testArrayOfPrimitiveTypeContainsNull(): Unit = {
      checkAnswer(df.selectExpr("transform(i, x -> x + 1)"),
        Seq(
          Row(Seq(2, 10, 9, null, 8)),
          Row(Seq(6, null, 9, 10, 8, 3)),
          Row(Seq.empty),
          Row(null)))
      checkAnswer(df.selectExpr("transform(i, (x, i) -> x + i)"),
        Seq(
          Row(Seq(1, 10, 10, null, 11)),
          Row(Seq(5, null, 10, 12, 11, 7)),
          Row(Seq.empty),
          Row(null)))
      checkAnswer(df.select(transform(col("i"), x => x + 1)),
        Seq(
          Row(Seq(2, 10, 9, null, 8)),
          Row(Seq(6, null, 9, 10, 8, 3)),
          Row(Seq.empty),
          Row(null)))
      checkAnswer(df.select(transform(col("i"), (x, i) => x + i)),
        Seq(
          Row(Seq(1, 10, 10, null, 11)),
          Row(Seq(5, null, 10, 12, 11, 7)),
          Row(Seq.empty),
          Row(null)))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testArrayOfPrimitiveTypeContainsNull()
    // Test with cached relation, the Project will be evaluated with codegen
    df.cache()
    testArrayOfPrimitiveTypeContainsNull()
  }

  test("transform function - array for non-primitive type") {
    val df = Seq(
      Seq("c", "a", "b"),
      Seq("b", null, "c", null),
      Seq.empty,
      null
    ).toDF("s")

    def testNonPrimitiveType(): Unit = {
      checkAnswer(df.selectExpr("transform(s, x -> concat(x, x))"),
        Seq(
          Row(Seq("cc", "aa", "bb")),
          Row(Seq("bb", null, "cc", null)),
          Row(Seq.empty),
          Row(null)))
      checkAnswer(df.selectExpr("transform(s, (x, i) -> concat(x, i))"),
        Seq(
          Row(Seq("c0", "a1", "b2")),
          Row(Seq("b0", null, "c2", null)),
          Row(Seq.empty),
          Row(null)))
      checkAnswer(df.select(transform(col("s"), x => concat(x, x))),
        Seq(
          Row(Seq("cc", "aa", "bb")),
          Row(Seq("bb", null, "cc", null)),
          Row(Seq.empty),
          Row(null)))
      checkAnswer(df.select(transform(col("s"), (x, i) => concat(x, i))),
        Seq(
          Row(Seq("c0", "a1", "b2")),
          Row(Seq("b0", null, "c2", null)),
          Row(Seq.empty),
          Row(null)))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testNonPrimitiveType()
    // Test with cached relation, the Project will be evaluated with codegen
    df.cache()
    testNonPrimitiveType()
  }

  test("transform function - special cases") {
    val df = Seq(
      Seq("c", "a", "b"),
      Seq("b", null, "c", null),
      Seq.empty,
      null
    ).toDF("arg")

    def testSpecialCases(): Unit = {
      checkAnswer(df.selectExpr("transform(arg, arg -> arg)"),
        Seq(
          Row(Seq("c", "a", "b")),
          Row(Seq("b", null, "c", null)),
          Row(Seq.empty),
          Row(null)))
      checkAnswer(df.selectExpr("transform(arg, arg)"),
        Seq(
          Row(Seq(Seq("c", "a", "b"), Seq("c", "a", "b"), Seq("c", "a", "b"))),
          Row(Seq(
            Seq("b", null, "c", null),
            Seq("b", null, "c", null),
            Seq("b", null, "c", null),
            Seq("b", null, "c", null))),
          Row(Seq.empty),
          Row(null)))
      checkAnswer(df.selectExpr("transform(arg, x -> concat(arg, array(x)))"),
        Seq(
          Row(Seq(Seq("c", "a", "b", "c"), Seq("c", "a", "b", "a"), Seq("c", "a", "b", "b"))),
          Row(Seq(
            Seq("b", null, "c", null, "b"),
            Seq("b", null, "c", null, null),
            Seq("b", null, "c", null, "c"),
            Seq("b", null, "c", null, null))),
          Row(Seq.empty),
          Row(null)))
      checkAnswer(df.select(transform(col("arg"), arg => arg)),
        Seq(
          Row(Seq("c", "a", "b")),
          Row(Seq("b", null, "c", null)),
          Row(Seq.empty),
          Row(null)))
      checkAnswer(df.select(transform(col("arg"), _ => col("arg"))),
        Seq(
          Row(Seq(Seq("c", "a", "b"), Seq("c", "a", "b"), Seq("c", "a", "b"))),
          Row(Seq(
            Seq("b", null, "c", null),
            Seq("b", null, "c", null),
            Seq("b", null, "c", null),
            Seq("b", null, "c", null))),
          Row(Seq.empty),
          Row(null)))
      checkAnswer(df.select(transform(col("arg"), x => concat(col("arg"), array(x)))),
        Seq(
          Row(Seq(Seq("c", "a", "b", "c"), Seq("c", "a", "b", "a"), Seq("c", "a", "b", "b"))),
          Row(Seq(
            Seq("b", null, "c", null, "b"),
            Seq("b", null, "c", null, null),
            Seq("b", null, "c", null, "c"),
            Seq("b", null, "c", null, null))),
          Row(Seq.empty),
          Row(null)))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testSpecialCases()
    // Test with cached relation, the Project will be evaluated with codegen
    df.cache()
    testSpecialCases()
  }

  test("transform function - invalid") {
    val df = Seq(
      (Seq("c", "a", "b"), 1),
      (Seq("b", null, "c", null), 2),
      (Seq.empty, 3),
      (null, 4)
    ).toDF("s", "i")

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("transform(s, (x, y, z) -> x + y + z)")
      },
      condition = "INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH",
      parameters = Map("expectedNumArgs" -> "3", "actualNumArgs" -> "1"),
      context = ExpectedContext(
        fragment = "(x, y, z) -> x + y + z",
        start = 13,
        stop = 34)
    )

    checkError(
      exception = intercept[AnalysisException](df.selectExpr("transform(i, x -> x)")),
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      sqlState = None,
      parameters = Map(
        "sqlExpr" -> "\"transform(i, lambdafunction(x, x))\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"i\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"ARRAY\""),
      context = ExpectedContext(
        fragment = "transform(i, x -> x)",
        start = 0,
        stop = 19))

    checkError(
      exception =
        intercept[AnalysisException](df.selectExpr("transform(a, x -> x)")),
      condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      sqlState = None,
      parameters = Map("objectName" -> "`a`", "proposal" -> "`i`, `s`"),
      context = ExpectedContext(
        fragment = "a",
        start = 10,
        stop = 10))
  }

  test("map_filter") {
    val dfInts = Seq(
      Map(1 -> 10, 2 -> 20, 3 -> 30),
      Map(1 -> -1, 2 -> -2, 3 -> -3),
      Map(1 -> 10, 2 -> 5, 3 -> -3)).toDF("m")

    checkAnswer(dfInts.selectExpr(
      "map_filter(m, (k, v) -> k * 10 = v)", "map_filter(m, (k, v) -> k = -v)"),
      Seq(
        Row(Map(1 -> 10, 2 -> 20, 3 -> 30), Map()),
        Row(Map(), Map(1 -> -1, 2 -> -2, 3 -> -3)),
        Row(Map(1 -> 10), Map(3 -> -3))))

    checkAnswer(dfInts.select(
      map_filter(col("m"), (k, v) => k * 10 === v),
      map_filter(col("m"), (k, v) => k === (v * -1))),
      Seq(
        Row(Map(1 -> 10, 2 -> 20, 3 -> 30), Map()),
        Row(Map(), Map(1 -> -1, 2 -> -2, 3 -> -3)),
        Row(Map(1 -> 10), Map(3 -> -3))))

    val dfComplex = Seq(
      Map(1 -> Seq(Some(1)), 2 -> Seq(Some(1), Some(2)), 3 -> Seq(Some(1), Some(2), Some(3))),
      Map(1 -> null, 2 -> Seq(Some(-2), Some(-2)), 3 -> Seq[Option[Int]](None))).toDF("m")

    checkAnswer(dfComplex.selectExpr(
      "map_filter(m, (k, v) -> k = v[0])", "map_filter(m, (k, v) -> k = size(v))"),
      Seq(
        Row(Map(1 -> Seq(1)), Map(1 -> Seq(1), 2 -> Seq(1, 2), 3 -> Seq(1, 2, 3))),
        Row(Map(), Map(2 -> Seq(-2, -2)))))

    checkAnswer(dfComplex.select(
      map_filter(col("m"), (k, v) => k === element_at(v, 1)),
      map_filter(col("m"), (k, v) => k === size(v))),
      Seq(
        Row(Map(1 -> Seq(1)), Map(1 -> Seq(1), 2 -> Seq(1, 2), 3 -> Seq(1, 2, 3))),
        Row(Map(), Map(2 -> Seq(-2, -2)))))

    // Invalid use cases
    val df = Seq(
      (Map(1 -> "a"), 1),
      (Map.empty[Int, String], 2),
      (null, 3)
    ).toDF("s", "i")

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("map_filter(s, (x, y, z) -> x + y + z)")
      },
      condition = "INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH",
      parameters = Map("expectedNumArgs" -> "3", "actualNumArgs" -> "2"),
      context = ExpectedContext(
        fragment = "(x, y, z) -> x + y + z",
        start = 14,
        stop = 35)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("map_filter(s, x -> x)")
      },
      condition = "INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH",
      parameters = Map("expectedNumArgs" -> "1", "actualNumArgs" -> "2"),
      context = ExpectedContext(
        fragment = "x -> x",
        start = 14,
        stop = 19)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("map_filter(i, (k, v) -> k > v)")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      sqlState = None,
      parameters = Map(
        "sqlExpr" -> "\"map_filter(i, lambdafunction((k > v), k, v))\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"i\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"MAP\""),
      context = ExpectedContext(
        fragment = "map_filter(i, (k, v) -> k > v)",
        start = 0,
        stop = 29))

    checkError(
      exception = intercept[AnalysisException] {
        df.select(map_filter(col("i"), (k, v) => k > v))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      matchPVals = true,
      parameters = Map(
        "sqlExpr" -> """"map_filter\(i, lambdafunction\(`>`\(x_\d+, y_\d+\), x_\d+, y_\d+\)\)"""",
        "paramIndex" -> "first",
        "inputSql" -> "\"i\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"MAP\""),
      queryContext = Array(
        ExpectedContext(fragment = "map_filter", callSitePattern = getCurrentClassCallSitePattern)))

    checkError(
      exception =
        intercept[AnalysisException](df.selectExpr("map_filter(a, (k, v) -> k > v)")),
      condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      sqlState = None,
      parameters = Map("objectName" -> "`a`", "proposal" -> "`i`, `s`"),
      context = ExpectedContext(
        fragment = "a",
        start = 11,
        stop = 11)
    )
  }

  test("SPARK-62959: map_filter codegen") {
    val df = Seq(
      (Some(Map("a" -> 1, "b" -> 2, "c" -> 3)), Some(Map("d" -> 4)), 1),
      (Some(Map("a" -> 1)), Some(Map("c" -> 4)), 2),
      (None, Some(Map("x" -> 5)), 3),
      (Some(Map.empty[String, Int]), Some(Map.empty[String, Int]), 4)
    ).toDF("m1", "m2", "threshold")

    def query: DataFrame = df.selectExpr(
      "map_filter(map_concat(m1, m2), (k, v) -> v > threshold)",
      "map_filter(m1, (k, v) -> length(k) >= threshold)")

    val expected = Seq(
      Row(
        Map[String, Any]("b" -> 2, "c" -> 3, "d" -> 4),
        Map[String, Any]("a" -> 1, "b" -> 2, "c" -> 3)),
      Row(Map[String, Any]("c" -> 4), Map.empty[String, Any]),
      Row(null, null),
      Row(Map.empty[String, Any], Map.empty[String, Any]))

    // A local relation runs the projection inside whole-stage codegen.
    withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true") {
      val codegenQuery = query
      assert(codegenQuery.queryExecution.executedPlan.exists(_.isInstanceOf[WholeStageCodegenExec]),
        "expected the map_filter query to run inside whole-stage codegen")
      checkAnswer(codegenQuery, expected)
    }

    // With whole-stage codegen disabled and NO_CODEGEN, interpreted eval gives the same results.
    withSQLConf(
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
      SQLConf.CODEGEN_FACTORY_MODE.key -> "NO_CODEGEN") {
      checkAnswer(query, expected)
    }
  }

  test("filter function - array for primitive type not containing null") {
    val df = Seq(
      Seq(1, 9, 8, 7),
      Seq(5, 8, 9, 7, 2),
      Seq.empty,
      null
    ).toDF("i")

    def testArrayOfPrimitiveTypeNotContainsNull(): Unit = {
      checkAnswer(df.selectExpr("filter(i, x -> x % 2 == 0)"),
        Seq(
          Row(Seq(8)),
          Row(Seq(8, 2)),
          Row(Seq.empty),
          Row(null)))
      checkAnswer(df.select(filter(col("i"), _ % 2 === 0)),
        Seq(
          Row(Seq(8)),
          Row(Seq(8, 2)),
          Row(Seq.empty),
          Row(null)))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testArrayOfPrimitiveTypeNotContainsNull()
    // Test with cached relation, the Project will be evaluated with codegen
    df.cache()
    testArrayOfPrimitiveTypeNotContainsNull()
  }

  test("filter function - array for primitive type containing null") {
    val df = Seq[Seq[Integer]](
      Seq(1, 9, 8, null, 7),
      Seq(5, null, 8, 9, 7, 2),
      Seq.empty,
      null
    ).toDF("i")

    def testArrayOfPrimitiveTypeContainsNull(): Unit = {
      checkAnswer(df.selectExpr("filter(i, x -> x % 2 == 0)"),
        Seq(
          Row(Seq(8)),
          Row(Seq(8, 2)),
          Row(Seq.empty),
          Row(null)))
      checkAnswer(df.select(filter(col("i"), _ % 2 === 0)),
        Seq(
          Row(Seq(8)),
          Row(Seq(8, 2)),
          Row(Seq.empty),
          Row(null)))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testArrayOfPrimitiveTypeContainsNull()
    // Test with cached relation, the Project will be evaluated with codegen
    df.cache()
    testArrayOfPrimitiveTypeContainsNull()
  }

  test("filter function - array for non-primitive type") {
    val df = Seq(
      Seq("c", "a", "b"),
      Seq("b", null, "c", null),
      Seq.empty,
      null
    ).toDF("s")

    def testNonPrimitiveType(): Unit = {
      checkAnswer(df.selectExpr("filter(s, x -> x is not null)"),
        Seq(
          Row(Seq("c", "a", "b")),
          Row(Seq("b", "c")),
          Row(Seq.empty),
          Row(null)))
      checkAnswer(df.select(filter(col("s"), x => x.isNotNull)),
        Seq(
          Row(Seq("c", "a", "b")),
          Row(Seq("b", "c")),
          Row(Seq.empty),
          Row(null)))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testNonPrimitiveType()
    // Test with cached relation, the Project will be evaluated with codegen
    df.cache()
    testNonPrimitiveType()
  }

  test("filter function - index argument") {
    val df = Seq(
      Seq("c", "a", "b"),
      Seq("b", null, "c", null),
      Seq.empty,
      null
    ).toDF("s")

    def testIndexArgument(): Unit = {
      checkAnswer(df.selectExpr("filter(s, (x, i) -> i % 2 == 0)"),
        Seq(
          Row(Seq("c", "b")),
          Row(Seq("b", "c")),
          Row(Seq.empty),
          Row(null)))
      checkAnswer(df.select(filter(col("s"), (x, i) => i % 2 === 0)),
        Seq(
          Row(Seq("c", "b")),
          Row(Seq("b", "c")),
          Row(Seq.empty),
          Row(null)))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testIndexArgument()
    // Test with cached relation, the Project will be evaluated with codegen
    df.cache()
    testIndexArgument()
  }

  test("filter function - invalid") {
    val df = Seq(
      (Seq("c", "a", "b"), 1),
      (Seq("b", null, "c", null), 2),
      (Seq.empty, 3),
      (null, 4)
    ).toDF("s", "i")

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("filter(s, (x, y, z) -> x + y)")
      },
      condition = "INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH",
      parameters = Map("expectedNumArgs" -> "3", "actualNumArgs" -> "1"),
      context = ExpectedContext(
        fragment = "(x, y, z) -> x + y",
        start = 10,
        stop = 27)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("filter(i, x -> x)")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      sqlState = None,
      parameters = Map(
        "sqlExpr" -> "\"filter(i, lambdafunction(x, x))\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"i\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"ARRAY\""),
      context = ExpectedContext(
        fragment = "filter(i, x -> x)",
        start = 0,
        stop = 16))

    checkError(
      exception = intercept[AnalysisException] {
        df.select(filter(col("i"), x => x))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      matchPVals = true,
      parameters = Map(
        "sqlExpr" -> """"filter\(i, lambdafunction\(x_\d+, x_\d+\)\)"""",
        "paramIndex" -> "first",
        "inputSql" -> "\"i\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"ARRAY\""),
      queryContext = Array(
        ExpectedContext(fragment = "filter", callSitePattern = getCurrentClassCallSitePattern)))

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("filter(s, x -> x)")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"filter(s, lambdafunction(namedlambdavariable(), namedlambdavariable()))\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"lambdafunction(namedlambdavariable(), namedlambdavariable())\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"BOOLEAN\""),
      ExpectedContext(
        fragment = "filter(s, x -> x)",
        start = 0,
        stop = 16))

    checkError(
      exception = intercept[AnalysisException] {
        df.select(filter(col("s"), x => x))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"filter(s, lambdafunction(namedlambdavariable(), namedlambdavariable()))\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"lambdafunction(namedlambdavariable(), namedlambdavariable())\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"BOOLEAN\""),
      context = ExpectedContext(
        fragment = "filter",
        callSitePattern = getCurrentClassCallSitePattern))

    checkError(
      exception =
        intercept[AnalysisException](df.selectExpr("filter(a, x -> x)")),
      condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      sqlState = None,
      parameters = Map("objectName" -> "`a`", "proposal" -> "`i`, `s`"),
      context = ExpectedContext(
        fragment = "a",
        start = 7,
        stop = 7))
  }

  test("exists function - array for primitive type not containing null") {
    val df = Seq(
      Seq(1, 9, 8, 7),
      Seq(5, 9, 7),
      Seq.empty,
      null
    ).toDF("i")

    def testArrayOfPrimitiveTypeNotContainsNull(): Unit = {
      checkAnswer(df.selectExpr("exists(i, x -> x % 2 == 0)"),
        Seq(
          Row(true),
          Row(false),
          Row(false),
          Row(null)))
      checkAnswer(df.select(exists(col("i"), _ % 2 === 0)),
        Seq(
          Row(true),
          Row(false),
          Row(false),
          Row(null)))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testArrayOfPrimitiveTypeNotContainsNull()
    // Test with cached relation, the Project will be evaluated with codegen
    df.cache()
    testArrayOfPrimitiveTypeNotContainsNull()
  }

  test("exists function - array for primitive type containing null") {
    val df = Seq[Seq[Integer]](
      Seq(1, 9, 8, null, 7),
      Seq(1, 3, 5),
      Seq(5, null, null, 9, 7, null),
      Seq.empty,
      null
    ).toDF("i")

    def testArrayOfPrimitiveTypeContainsNull(): Unit = {
      checkAnswer(df.selectExpr("exists(i, x -> x % 2 == 0)"),
        Seq(
          Row(true),
          Row(false),
          Row(null),
          Row(false),
          Row(null)))
      checkAnswer(df.select(exists(col("i"), _ % 2 === 0)),
        Seq(
          Row(true),
          Row(false),
          Row(null),
          Row(false),
          Row(null)))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testArrayOfPrimitiveTypeContainsNull()
    // Test with cached relation, the Project will be evaluated with codegen
    df.cache()
    testArrayOfPrimitiveTypeContainsNull()
  }

  test("exists function - array for non-primitive type") {
    val df = Seq(
      Seq("c", "a", "b"),
      Seq("b", null, "c", null),
      Seq.empty,
      null
    ).toDF("s")

    def testNonPrimitiveType(): Unit = {
      checkAnswer(df.selectExpr("exists(s, x -> x is null)"),
        Seq(
          Row(false),
          Row(true),
          Row(false),
          Row(null)))
      checkAnswer(df.select(exists(col("s"), x => x.isNull)),
        Seq(
          Row(false),
          Row(true),
          Row(false),
          Row(null)))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testNonPrimitiveType()
    // Test with cached relation, the Project will be evaluated with codegen
    df.cache()
    testNonPrimitiveType()
  }

  test("exists function - invalid") {
    val df = Seq(
      (Seq("c", "a", "b"), 1),
      (Seq("b", null, "c", null), 2),
      (Seq.empty, 3),
      (null, 4)
    ).toDF("s", "i")

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("exists(s, (x, y) -> x + y)")
      },
      condition = "INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH",
      parameters = Map("expectedNumArgs" -> "2", "actualNumArgs" -> "1"),
      context = ExpectedContext(
        fragment = "(x, y) -> x + y",
        start = 10,
        stop = 24)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("exists(i, x -> x)")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      sqlState = None,
      parameters = Map(
        "sqlExpr" -> "\"exists(i, lambdafunction(x, x))\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"i\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"ARRAY\""),
      context = ExpectedContext(
        fragment = "exists(i, x -> x)",
        start = 0,
        stop = 16))

    checkError(
      exception = intercept[AnalysisException] {
        df.select(exists(col("i"), x => x))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      matchPVals = true,
      parameters = Map(
        "sqlExpr" -> """"exists\(i, lambdafunction\(x_\d+, x_\d+\)\)"""",
        "paramIndex" -> "first",
        "inputSql" -> "\"i\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"ARRAY\""),
      queryContext = Array(
        ExpectedContext(fragment = "exists", callSitePattern = getCurrentClassCallSitePattern)))

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("exists(s, x -> x)")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"exists(s, lambdafunction(namedlambdavariable(), namedlambdavariable()))\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"lambdafunction(namedlambdavariable(), namedlambdavariable())\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"BOOLEAN\""),
      context = ExpectedContext(
        fragment = "exists(s, x -> x)",
        start = 0,
        stop = 16)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.select(exists(df("s"), x => x))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"exists(s, lambdafunction(namedlambdavariable(), namedlambdavariable()))\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"lambdafunction(namedlambdavariable(), namedlambdavariable())\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"BOOLEAN\""),
      context =
        ExpectedContext(fragment = "exists", callSitePattern = getCurrentClassCallSitePattern))

    checkError(
      exception = intercept[AnalysisException](df.selectExpr("exists(a, x -> x)")),
      condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      sqlState = None,
      parameters = Map("objectName" -> "`a`", "proposal" -> "`i`, `s`"),
      context = ExpectedContext(
        fragment = "a",
        start = 7,
        stop = 7))
  }

  test("forall function - array for primitive type not containing null") {
    val df = Seq(
      Seq(1, 9, 8, 7),
      Seq(2, 4, 6),
      Seq.empty,
      null
    ).toDF("i")

    def testArrayOfPrimitiveTypeNotContainsNull(): Unit = {
      checkAnswer(df.selectExpr("forall(i, x -> x % 2 == 0)"),
        Seq(
          Row(false),
          Row(true),
          Row(true),
          Row(null)))
      checkAnswer(df.select(forall(col("i"), x => x % 2 === 0)),
        Seq(
          Row(false),
          Row(true),
          Row(true),
          Row(null)))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testArrayOfPrimitiveTypeNotContainsNull()
    // Test with cached relation, the Project will be evaluated with codegen
    df.cache()
    testArrayOfPrimitiveTypeNotContainsNull()
  }

  test("forall function - array for primitive type containing null") {
    val df = Seq[Seq[Integer]](
      Seq(1, 9, 8, null, 7),
      Seq(2, null, null, 4, 6, null),
      Seq(2, 4, 6, 8),
      Seq.empty,
      null
    ).toDF("i")

    def testArrayOfPrimitiveTypeContainsNull(): Unit = {
      checkAnswer(df.selectExpr("forall(i, x -> x % 2 == 0 or x is null)"),
        Seq(
          Row(false),
          Row(true),
          Row(true),
          Row(true),
          Row(null)))
      checkAnswer(df.select(forall(col("i"), x => (x % 2 === 0) || x.isNull)),
        Seq(
          Row(false),
          Row(true),
          Row(true),
          Row(true),
          Row(null)))
      checkAnswer(df.selectExpr("forall(i, x -> x % 2 == 0)"),
        Seq(
          Row(false),
          Row(null),
          Row(true),
          Row(true),
          Row(null)))
      checkAnswer(df.select(forall(col("i"), x => x % 2 === 0)),
        Seq(
          Row(false),
          Row(null),
          Row(true),
          Row(true),
          Row(null)))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testArrayOfPrimitiveTypeContainsNull()
    // Test with cached relation, the Project will be evaluated with codegen
    df.cache()
    testArrayOfPrimitiveTypeContainsNull()
  }

  test("forall function - array for non-primitive type") {
    val df = Seq(
      Seq("c", "a", "b"),
      Seq[String](null, null, null, null),
      Seq.empty,
      null
    ).toDF("s")

    def testNonPrimitiveType(): Unit = {
      checkAnswer(df.selectExpr("forall(s, x -> x is null)"),
        Seq(
          Row(false),
          Row(true),
          Row(true),
          Row(null)))
      checkAnswer(df.select(forall(col("s"), _.isNull)),
        Seq(
          Row(false),
          Row(true),
          Row(true),
          Row(null)))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testNonPrimitiveType()
    // Test with cached relation, the Project will be evaluated with codegen
    df.cache()
    testNonPrimitiveType()
  }

  test("forall function - invalid") {
    val df = Seq(
      (Seq("c", "a", "b"), 1),
      (Seq("b", null, "c", null), 2),
      (Seq.empty, 3),
      (null, 4)
    ).toDF("s", "i")

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("forall(s, (x, y) -> x + y)")
      },
      condition = "INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH",
      parameters = Map("expectedNumArgs" -> "2", "actualNumArgs" -> "1"),
      context = ExpectedContext(
        fragment = "(x, y) -> x + y",
        start = 10,
        stop = 24)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("forall(i, x -> x)")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      sqlState = None,
      parameters = Map(
        "sqlExpr" -> "\"forall(i, lambdafunction(x, x))\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"i\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"ARRAY\""),
      context = ExpectedContext(
        fragment = "forall(i, x -> x)",
        start = 0,
        stop = 16))

    checkError(
      exception = intercept[AnalysisException] {
        df.select(forall(col("i"), x => x))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      matchPVals = true,
      parameters = Map(
        "sqlExpr" -> """"forall\(i, lambdafunction\(x_\d+, x_\d+\)\)"""",
        "paramIndex" -> "first",
        "inputSql" -> "\"i\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"ARRAY\""),
      queryContext = Array(
        ExpectedContext(fragment = "forall", callSitePattern = getCurrentClassCallSitePattern)))

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("forall(s, x -> x)")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"forall(s, lambdafunction(namedlambdavariable(), namedlambdavariable()))\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"lambdafunction(namedlambdavariable(), namedlambdavariable())\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"BOOLEAN\""),
      context = ExpectedContext(
        fragment = "forall(s, x -> x)",
        start = 0,
        stop = 16))

    checkError(
      exception = intercept[AnalysisException] {
        df.select(forall(col("s"), x => x))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"forall(s, lambdafunction(namedlambdavariable(), namedlambdavariable()))\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"lambdafunction(namedlambdavariable(), namedlambdavariable())\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"BOOLEAN\""),
      context =
        ExpectedContext(fragment = "forall", callSitePattern = getCurrentClassCallSitePattern))

    checkError(
      exception = intercept[AnalysisException](df.selectExpr("forall(a, x -> x)")),
      condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      sqlState = None,
      parameters = Map("objectName" -> "`a`", "proposal" -> "`i`, `s`"),
      context = ExpectedContext(
        fragment = "a",
        start = 7,
        stop = 7))

    checkError(
      exception = intercept[AnalysisException](df.select(forall(col("a"), x => x))),
      condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      parameters = Map("objectName" -> "`a`", "proposal" -> "`i`, `s`"),
      queryContext = Array(
        ExpectedContext(fragment = "col", callSitePattern = getCurrentClassCallSitePattern)))
  }

  test("aggregate function - array for primitive type not containing null") {
    val df = Seq(
      Seq(1, 9, 8, 7),
      Seq(5, 8, 9, 7, 2),
      Seq.empty,
      null
    ).toDF("i")

    def testArrayOfPrimitiveTypeNotContainsNull(): Unit = {
      Seq("aggregate", "reduce").foreach { agg =>
        checkAnswer(
          df.selectExpr(s"$agg(i, 0, (acc, x) -> acc + x)"),
          Seq(
            Row(25),
            Row(31),
            Row(0),
            Row(null)))
        checkAnswer(
          df.selectExpr(s"$agg(i, 0, (acc, x) -> acc + x, acc -> acc * 10)"),
          Seq(
            Row(250),
            Row(310),
            Row(0),
            Row(null)))
      }
      checkAnswer(df.select(aggregate(col("i"), lit(0), (acc, x) => acc + x)),
        Seq(
          Row(25),
          Row(31),
          Row(0),
          Row(null)))
      checkAnswer(df.select(reduce(col("i"), lit(0), (acc, x) => acc + x)),
        Seq(
          Row(25),
          Row(31),
          Row(0),
          Row(null)))
      checkAnswer(df.select(aggregate(col("i"), lit(0), (acc, x) => acc + x, _ * 10)),
        Seq(
          Row(250),
          Row(310),
          Row(0),
          Row(null)))
      checkAnswer(df.select(reduce(col("i"), lit(0), (acc, x) => acc + x, _ * 10)),
        Seq(
          Row(250),
          Row(310),
          Row(0),
          Row(null)))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testArrayOfPrimitiveTypeNotContainsNull()
    // Test with cached relation, the Project will be evaluated with codegen
    df.cache()
    testArrayOfPrimitiveTypeNotContainsNull()
  }

  test("aggregate function - null array does not evaluate zero expression through CSE") {
    withSQLConf(
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.CODEGEN_FACTORY_MODE.key -> "CODEGEN_ONLY",
        SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "true") {
      checkAnswer(
        spark.range(1).selectExpr(
          """
            |aggregate(
            |  CAST(NULL AS ARRAY<INT>),
            |  (CAST(id AS INT) / 0) + (CAST(id AS INT) / 0),
            |  (acc, x) -> acc + x)
            |""".stripMargin),
        Row(null))
    }
  }

  test("aggregate function - generated code clears accumulator null state within row") {
    withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> "CODEGEN_ONLY") {
      checkAnswer(
        spark.range(1).selectExpr(
          """
            |aggregate(
            |  array(CAST(id AS INT) + 1, CAST(id AS INT) + 2),
            |  CAST(NULL AS INT),
            |  (acc, x) -> coalesce(acc, 0) + x,
            |  acc -> coalesce(acc, -1))
            |""".stripMargin),
        Row(3))
    }
  }

  test("aggregate function - generated code clears accumulator null state across rows") {
    withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> "CODEGEN_ONLY") {
      checkAnswer(
        spark.range(0, 2, 1, 1).selectExpr(
          """
            |aggregate(
            |  CASE WHEN id = 0 THEN array(CAST(NULL AS INT)) ELSE array() END,
            |  0,
            |  (acc, x) -> acc + x,
            |  acc -> coalesce(acc, -1))
            |""".stripMargin),
        Seq(Row(-1), Row(0)))
    }
  }

  test("aggregate function - array for primitive type containing null") {
    val df = Seq[Seq[Integer]](
      Seq(1, 9, 8, 7),
      Seq(5, null, 8, 9, 7, 2),
      Seq.empty,
      null
    ).toDF("i")

    def testArrayOfPrimitiveTypeContainsNull(): Unit = {
      Seq("aggregate", "reduce").foreach { agg =>
        checkAnswer(
          df.selectExpr(s"$agg(i, 0, (acc, x) -> acc + x)"),
          Seq(
            Row(25),
            Row(null),
            Row(0),
            Row(null)))
        checkAnswer(
          df.selectExpr(s"$agg(i, 0, (acc, x) -> acc + x, acc -> coalesce(acc, 0) * 10)"),
          Seq(
            Row(250),
            Row(0),
            Row(0),
            Row(null)))
      }
      checkAnswer(df.select(aggregate(col("i"), lit(0), (acc, x) => acc + x)),
        Seq(
          Row(25),
          Row(null),
          Row(0),
          Row(null)))
      checkAnswer(df.select(reduce(col("i"), lit(0), (acc, x) => acc + x)),
        Seq(
          Row(25),
          Row(null),
          Row(0),
          Row(null)))
      checkAnswer(
        df.select(
          aggregate(col("i"), lit(0), (acc, x) => acc + x, acc => coalesce(acc, lit(0)) * 10)),
        Seq(
          Row(250),
          Row(0),
          Row(0),
          Row(null)))
      checkAnswer(
        df.select(
          reduce(col("i"), lit(0), (acc, x) => acc + x, acc => coalesce(acc, lit(0)) * 10)),
        Seq(
          Row(250),
          Row(0),
          Row(0),
          Row(null)))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testArrayOfPrimitiveTypeContainsNull()
    // Test with cached relation, the Project will be evaluated with codegen
    df.cache()
    testArrayOfPrimitiveTypeContainsNull()
  }

  test("aggregate function - array for non-primitive type") {
    val df = Seq(
      (Seq("c", "a", "b"), "a"),
      (Seq("b", null, "c", null), "b"),
      (Seq.empty, "c"),
      (null, "d")
    ).toDF("ss", "s")

    def testNonPrimitiveType(): Unit = {
      Seq("aggregate", "reduce").foreach { agg =>
        checkAnswer(
          df.selectExpr(s"$agg(ss, s, (acc, x) -> concat(acc, x))"),
          Seq(
            Row("acab"),
            Row(null),
            Row("c"),
            Row(null)))
        checkAnswer(
          df.selectExpr(s"$agg(ss, s, (acc, x) -> concat(acc, x), acc -> coalesce(acc , ''))"),
          Seq(
            Row("acab"),
            Row(""),
            Row("c"),
            Row(null)))
      }
      checkAnswer(df.select(aggregate(col("ss"), col("s"), (acc, x) => concat(acc, x))),
        Seq(
          Row("acab"),
          Row(null),
          Row("c"),
          Row(null)))
      checkAnswer(
        df.select(
          aggregate(col("ss"), col("s"), (acc, x) => concat(acc, x),
            acc => coalesce(acc, lit("")))),
        Seq(
          Row("acab"),
          Row(""),
          Row("c"),
          Row(null)))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testNonPrimitiveType()
    // Test with cached relation, the Project will be evaluated with codegen
    df.cache()
    testNonPrimitiveType()
  }

  test("aggregate function - invalid") {
    val df = Seq(
      (Seq("c", "a", "b"), 1),
      (Seq("b", null, "c", null), 2),
      (Seq.empty, 3),
      (null, 4)
    ).toDF("s", "i")

    Seq(("aggregate", 17, 32), ("reduce", 14, 29)).foreach {
      case (agg, startIndex1, startIndex2) =>
        checkError(
          exception = intercept[AnalysisException] {
            df.selectExpr(s"$agg(s, '', x -> x)")
          },
          condition = "INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH",
          parameters = Map("expectedNumArgs" -> "1", "actualNumArgs" -> "2"),
          context = ExpectedContext(
            fragment = "x -> x",
            start = startIndex1,
            stop = startIndex1 + 5)
        )

        checkError(
          exception = intercept[AnalysisException] {
            df.selectExpr(s"$agg(s, '', (acc, x) -> x, (acc, x) -> x)")
          },
          condition = "INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH",
          parameters = Map("expectedNumArgs" -> "2", "actualNumArgs" -> "1"),
          context = ExpectedContext(
            fragment = "(acc, x) -> x",
            start = startIndex2,
            stop = startIndex2 + 12)
        )
    }

    Seq("aggregate", "reduce").foreach { agg =>
      checkError(
        exception = intercept[AnalysisException] {
          df.selectExpr(s"$agg(i, 0, (acc, x) -> x)")
        },
        condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
        sqlState = None,
        parameters = Map(
          "sqlExpr" -> s""""$agg(i, 0, lambdafunction(x, acc, x), lambdafunction(id, id))"""",
          "paramIndex" -> "first",
          "inputSql" -> "\"i\"",
          "inputType" -> "\"INT\"",
          "requiredType" -> "\"ARRAY\""),
        context = ExpectedContext(
          fragment = s"$agg(i, 0, (acc, x) -> x)",
          start = 0,
          stop = agg.length + 20))
    }

    // scalastyle:off line.size.limit
    checkError(
      exception = intercept[AnalysisException] {
        df.select(aggregate(col("i"), lit(0), (_, x) => x))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      matchPVals = true,
      parameters = Map(
        "sqlExpr" -> """"aggregate\(i, 0, lambdafunction\(y_\d+, x_\d+, y_\d+\), lambdafunction\(x_\d+, x_\d+\)\)"""",
        "paramIndex" -> "first",
        "inputSql" -> "\"i\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"ARRAY\""),
      queryContext = Array(
        ExpectedContext(fragment = "aggregate", callSitePattern = getCurrentClassCallSitePattern)))
    // scalastyle:on line.size.limit

    // scalastyle:off line.size.limit
    Seq("aggregate", "reduce").foreach { agg =>
      checkError(
        exception = intercept[AnalysisException] {
          df.selectExpr(s"$agg(s, 0, (acc, x) -> x)")
        },
        condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
        parameters = Map(
          "sqlExpr" -> s""""$agg(s, 0, lambdafunction(namedlambdavariable(), namedlambdavariable(), namedlambdavariable()), lambdafunction(namedlambdavariable(), namedlambdavariable()))"""",
          "paramIndex" -> "third",
          "inputSql" -> "\"lambdafunction(namedlambdavariable(), namedlambdavariable(), namedlambdavariable())\"",
          "inputType" -> "\"STRING\"",
          "requiredType" -> "\"INT\""
        ),
        context = ExpectedContext(
          fragment = s"$agg(s, 0, (acc, x) -> x)",
          start = 0,
          stop = agg.length + 20))
    }
    // scalastyle:on line.size.limit

    // scalastyle:off line.size.limit
    checkError(
      exception = intercept[AnalysisException] {
        df.select(aggregate(col("s"), lit(0), (acc, x) => x))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> """"aggregate(s, 0, lambdafunction(namedlambdavariable(), namedlambdavariable(), namedlambdavariable()), lambdafunction(namedlambdavariable(), namedlambdavariable()))"""",
        "paramIndex" -> "third",
        "inputSql" -> "\"lambdafunction(namedlambdavariable(), namedlambdavariable(), namedlambdavariable())\"",
        "inputType" -> "\"STRING\"",
        "requiredType" -> "\"INT\""
      ),
      context =
        ExpectedContext(fragment = "aggregate", callSitePattern = getCurrentClassCallSitePattern))
    // scalastyle:on line.size.limit

    Seq("aggregate", "reduce").foreach { agg =>
      checkError(
        exception =
          intercept[AnalysisException](df.selectExpr(s"$agg(a, 0, (acc, x) -> x)")),
        condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        sqlState = None,
        parameters = Map("objectName" -> "`a`", "proposal" -> "`i`, `s`"),
        context = ExpectedContext(
          fragment = "a",
          start = agg.length + 1,
          stop = agg.length + 1))
    }
  }

  test("map_zip_with function - map of primitive types") {
    val df = Seq(
      (Map(8 -> 6L, 3 -> 5L, 6 -> 2L), Map[Integer, Integer]((6, 4), (8, 2), (3, 2))),
      (Map(10 -> 6L, 8 -> 3L), Map[Integer, Integer]((8, 4), (4, null))),
      (Map.empty[Int, Long], Map[Integer, Integer]((5, 1))),
      (Map(5 -> 1L), null)
    ).toDF("m1", "m2")

    checkAnswer(df.selectExpr("map_zip_with(m1, m2, (k, v1, v2) -> k == v1 + v2)"),
      Seq(
        Row(Map(8 -> true, 3 -> false, 6 -> true)),
        Row(Map(10 -> null, 8 -> false, 4 -> null)),
        Row(Map(5 -> null)),
        Row(null)))

    checkAnswer(df.select(map_zip_with(df("m1"), df("m2"), (k, v1, v2) => k === v1 + v2)),
      Seq(
        Row(Map(8 -> true, 3 -> false, 6 -> true)),
        Row(Map(10 -> null, 8 -> false, 4 -> null)),
        Row(Map(5 -> null)),
        Row(null)))
  }

  test("map_zip_with function - map of non-primitive types") {
    val df = Seq(
      (Map("z" -> "a", "y" -> "b", "x" -> "c"), Map("x" -> "a", "z" -> "c")),
      (Map("b" -> "a", "c" -> "d"), Map("c" -> "a", "b" -> null, "d" -> "k")),
      (Map("a" -> "d"), Map.empty[String, String]),
      (Map("a" -> "d"), null)
    ).toDF("m1", "m2")

    checkAnswer(df.selectExpr("map_zip_with(m1, m2, (k, v1, v2) -> (v1, v2))"),
      Seq(
        Row(Map("z" -> Row("a", "c"), "y" -> Row("b", null), "x" -> Row("c", "a"))),
        Row(Map("b" -> Row("a", null), "c" -> Row("d", "a"), "d" -> Row(null, "k"))),
        Row(Map("a" -> Row("d", null))),
        Row(null)))

    checkAnswer(df.select(map_zip_with(col("m1"), col("m2"), (k, v1, v2) => struct(v1, v2))),
      Seq(
        Row(Map("z" -> Row("a", "c"), "y" -> Row("b", null), "x" -> Row("c", "a"))),
        Row(Map("b" -> Row("a", null), "c" -> Row("d", "a"), "d" -> Row(null, "k"))),
        Row(Map("a" -> Row("d", null))),
        Row(null)))
  }

  test("map_zip_with function - invalid") {
    val df = Seq(
      (Map(1 -> 2), Map(1 -> "a"), Map("a" -> "b"), Map(Map(1 -> 2) -> 2), 1)
    ).toDF("mii", "mis", "mss", "mmi", "i")

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("map_zip_with(mii, mis, (x, y) -> x + y)")
      },
      condition = "INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH",
      parameters = Map("expectedNumArgs" -> "2", "actualNumArgs" -> "3"),
      context = ExpectedContext(
        fragment = "(x, y) -> x + y",
        start = 23,
        stop = 37)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("map_zip_with(mis, mmi, (x, y, z) -> concat(x, y, z))")
      },
      condition = "DATATYPE_MISMATCH.MAP_ZIP_WITH_DIFF_TYPES",
      parameters = Map(
        "sqlExpr" -> "\"map_zip_with(mis, mmi, lambdafunction(concat(x, y, z), x, y, z))\"",
        "functionName" -> "`map_zip_with`",
        "leftType" -> "\"INT\"",
        "rightType" -> "\"MAP<INT, INT>\""),
      context = ExpectedContext(
        fragment = "map_zip_with(mis, mmi, (x, y, z) -> concat(x, y, z))",
        start = 0,
        stop = 51))

    // scalastyle:off line.size.limit
    checkError(
      exception = intercept[AnalysisException] {
        df.select(map_zip_with(df("mis"), col("mmi"), (x, y, z) => concat(x, y, z)))
      },
      condition = "DATATYPE_MISMATCH.MAP_ZIP_WITH_DIFF_TYPES",
      matchPVals = true,
      parameters = Map(
        "sqlExpr" -> """"map_zip_with\(mis, mmi, lambdafunction\(concat\(x_\d+, y_\d+, z_\d+\), x_\d+, y_\d+, z_\d+\)\)"""",
        "functionName" -> "`map_zip_with`",
        "leftType" -> "\"INT\"",
        "rightType" -> "\"MAP<INT, INT>\""),
      queryContext = Array(
        ExpectedContext(fragment = "map_zip_with", callSitePattern = getCurrentClassCallSitePattern)))
    // scalastyle:on line.size.limit

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("map_zip_with(i, mis, (x, y, z) -> concat(x, y, z))")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      sqlState = None,
      parameters = Map(
        "sqlExpr" -> "\"map_zip_with(i, mis, lambdafunction(concat(x, y, z), x, y, z))\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"i\"",
        "inputType" -> "\"INT\"", "requiredType" -> "\"MAP\""),
      context = ExpectedContext(
        fragment = "map_zip_with(i, mis, (x, y, z) -> concat(x, y, z))",
        start = 0,
        stop = 49))

    // scalastyle:off line.size.limit
    checkError(
      exception = intercept[AnalysisException] {
        df.select(map_zip_with(col("i"), col("mis"), (x, y, z) => concat(x, y, z)))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      matchPVals = true,
      parameters = Map(
        "sqlExpr" -> """"map_zip_with\(i, mis, lambdafunction\(concat\(x_\d+, y_\d+, z_\d+\), x_\d+, y_\d+, z_\d+\)\)"""",
        "paramIndex" -> "first",
        "inputSql" -> "\"i\"",
        "inputType" -> "\"INT\"", "requiredType" -> "\"MAP\""),
      queryContext = Array(
        ExpectedContext(fragment = "map_zip_with", callSitePattern = getCurrentClassCallSitePattern)))
    // scalastyle:on line.size.limit

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("map_zip_with(mis, i, (x, y, z) -> concat(x, y, z))")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      sqlState = None,
      parameters = Map(
        "sqlExpr" -> "\"map_zip_with(mis, i, lambdafunction(concat(x, y, z), x, y, z))\"",
        "paramIndex" -> "second",
        "inputSql" -> "\"i\"",
        "inputType" -> "\"INT\"", "requiredType" -> "\"MAP\""),
      context = ExpectedContext(
        fragment = "map_zip_with(mis, i, (x, y, z) -> concat(x, y, z))",
        start = 0,
        stop = 49))

    // scalastyle:off line.size.limit
    checkError(
      exception = intercept[AnalysisException] {
        df.select(map_zip_with(col("mis"), col("i"), (x, y, z) => concat(x, y, z)))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      matchPVals = true,
      parameters = Map(
        "sqlExpr" -> """"map_zip_with\(mis, i, lambdafunction\(concat\(x_\d+, y_\d+, z_\d+\), x_\d+, y_\d+, z_\d+\)\)"""",
        "paramIndex" -> "second",
        "inputSql" -> "\"i\"",
        "inputType" -> "\"INT\"", "requiredType" -> "\"MAP\""),
      queryContext = Array(
        ExpectedContext(fragment = "map_zip_with", callSitePattern = getCurrentClassCallSitePattern)))
    // scalastyle:on line.size.limit

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("map_zip_with(mmi, mmi, (x, y, z) -> x)")
      },
      condition = "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE",
      sqlState = None,
      parameters = Map(
        "sqlExpr" -> "\"map_zip_with(mmi, mmi, lambdafunction(x, x, y, z))\"",
        "dataType" -> "\"MAP<INT, INT>\"",
        "functionName" -> "`map_zip_with`"),
      context = ExpectedContext(
        fragment = "map_zip_with(mmi, mmi, (x, y, z) -> x)",
        start = 0,
        stop = 37))
  }

  test("transform keys function - primitive data types") {
    val dfExample1 = Seq(
      Map[Int, Int](1 -> 1, 9 -> 9, 8 -> 8, 7 -> 7)
    ).toDF("i")

    val dfExample2 = Seq(
      Map[Int, Double](1 -> 1.0, 2 -> 1.40, 3 -> 1.70)
    ).toDF("j")

    val dfExample3 = Seq(
      Map[Int, Boolean](25 -> true, 26 -> false)
    ).toDF("x")

    val dfExample4 = Seq(
      Map[Array[Int], Boolean](Array(1, 2) -> false)
    ).toDF("y")


    def testMapOfPrimitiveTypesCombination(): Unit = {
      checkAnswer(dfExample1.selectExpr("transform_keys(i, (k, v) -> k + v)"),
        Seq(Row(Map(2 -> 1, 18 -> 9, 16 -> 8, 14 -> 7))))

      checkAnswer(dfExample1.select(transform_keys(col("i"), (k, v) => k + v)),
        Seq(Row(Map(2 -> 1, 18 -> 9, 16 -> 8, 14 -> 7))))

      checkAnswer(dfExample2.selectExpr("transform_keys(j, " +
        "(k, v) -> map_from_arrays(ARRAY(1, 2, 3), ARRAY('one', 'two', 'three'))[k])"),
        Seq(Row(Map("one" -> 1.0, "two" -> 1.4, "three" -> 1.7))))

      checkAnswer(dfExample2.select(
          transform_keys(
            col("j"),
            (k, v) => element_at(
              map_from_arrays(
                array(lit(1), lit(2), lit(3)),
                array(lit("one"), lit("two"), lit("three"))
              ),
              k
            )
          )
        ),
        Seq(Row(Map("one" -> 1.0, "two" -> 1.4, "three" -> 1.7))))

      checkAnswer(dfExample2.selectExpr("transform_keys(j, (k, v) -> CAST(v * 2 AS BIGINT) + k)"),
        Seq(Row(Map(3 -> 1.0, 4 -> 1.4, 6 -> 1.7))))

      checkAnswer(dfExample2.select(transform_keys(col("j"),
        (k, v) => (v * 2).cast("bigint") + k)),
        Seq(Row(Map(3 -> 1.0, 4 -> 1.4, 6 -> 1.7))))

      checkAnswer(dfExample2.selectExpr("transform_keys(j, (k, v) -> k + v)"),
        Seq(Row(Map(2.0 -> 1.0, 3.4 -> 1.4, 4.7 -> 1.7))))

      checkAnswer(dfExample2.select(transform_keys(col("j"), (k, v) => k + v)),
        Seq(Row(Map(2.0 -> 1.0, 3.4 -> 1.4, 4.7 -> 1.7))))

      intercept[SparkRuntimeException] {
        dfExample3.selectExpr("transform_keys(x, (k, v) ->  k % 2 = 0 OR v)").collect()
      }
      intercept[SparkRuntimeException] {
        dfExample3.select(transform_keys(col("x"), (k, v) => k % 2 === 0 || v)).collect()
      }
      withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.LAST_WIN.toString) {
        checkAnswer(dfExample3.selectExpr("transform_keys(x, (k, v) ->  k % 2 = 0 OR v)"),
          Seq(Row(Map(true -> true, true -> false))))

        checkAnswer(dfExample3.select(transform_keys(col("x"), (k, v) => k % 2 === 0 || v)),
          Seq(Row(Map(true -> true, true -> false))))
      }

      checkAnswer(dfExample3.selectExpr("transform_keys(x, (k, v) -> if(v, 2 * k, 3 * k))"),
        Seq(Row(Map(50 -> true, 78 -> false))))

      checkAnswer(dfExample3.select(transform_keys(col("x"),
        (k, v) => when(v, k * 2).otherwise(k * 3))),
        Seq(Row(Map(50 -> true, 78 -> false))))

      checkAnswer(dfExample4.selectExpr("transform_keys(y, (k, v) -> array_contains(k, 3) AND v)"),
        Seq(Row(Map(false -> false))))

      checkAnswer(dfExample4.select(transform_keys(col("y"),
        (k, v) => array_contains(k, lit(3)) && v)),
        Seq(Row(Map(false -> false))))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testMapOfPrimitiveTypesCombination()
    dfExample1.cache()
    dfExample2.cache()
    dfExample3.cache()
    dfExample4.cache()
    // Test with cached relation, the Project will be evaluated with codegen
    testMapOfPrimitiveTypesCombination()
  }

  test("transform keys function - Invalid lambda functions and exceptions") {
    val dfExample1 = Seq(
      Map[String, String]("a" -> null)
    ).toDF("i")

    val dfExample2 = Seq(
      Seq(1, 2, 3, 4)
    ).toDF("j")

    checkError(
      exception = intercept[AnalysisException] {
        dfExample1.selectExpr("transform_keys(i, k -> k)")
      },
      condition = "INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH",
      parameters = Map("expectedNumArgs" -> "1", "actualNumArgs" -> "2"),
      context = ExpectedContext(
        fragment = "k -> k",
        start = 18,
        stop = 23)
    )

    checkError(
      exception = intercept[AnalysisException] {
        dfExample1.selectExpr("transform_keys(i, (k, v, x) -> k + 1)")
      },
      condition = "INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH",
      parameters = Map("expectedNumArgs" -> "3", "actualNumArgs" -> "2"),
      context = ExpectedContext(
        fragment = "(k, v, x) -> k + 1",
        start = 18,
        stop = 35)
    )

    checkError(
      exception = intercept[SparkRuntimeException] {
        dfExample1.selectExpr("transform_keys(i, (k, v) -> v)").show()
      },
      condition = "NULL_MAP_KEY",
      parameters = Map.empty
    )

    checkError(
      exception = intercept[SparkRuntimeException] {
        dfExample1.select(transform_keys(col("i"), (k, v) => v)).show()
      },
      condition = "NULL_MAP_KEY",
      parameters = Map.empty
    )

    checkError(
      exception = intercept[AnalysisException] {
        dfExample2.selectExpr("transform_keys(j, (k, v) -> k + 1)")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      sqlState = None,
      parameters = Map(
        "sqlExpr" -> "\"transform_keys(j, lambdafunction((k + 1), k, v))\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"j\"",
        "inputType" -> "\"ARRAY<INT>\"",
        "requiredType" -> "\"MAP\""),
      context = ExpectedContext(
        fragment = "transform_keys(j, (k, v) -> k + 1)",
        start = 0,
        stop = 33))
  }

  test("transform values function - test primitive data types") {
    val dfExample1 = Seq(
      Map[Int, Int](1 -> 1, 9 -> 9, 8 -> 8, 7 -> 7)
    ).toDF("i")

    val dfExample2 = Seq(
      Map[Boolean, String](false -> "abc", true -> "def")
    ).toDF("x")

    val dfExample3 = Seq(
      Map[String, Int]("a" -> 1, "b" -> 2, "c" -> 3)
    ).toDF("y")

    val dfExample4 = Seq(
      Map[Int, Double](1 -> 1.0, 2 -> 1.40, 3 -> 1.70)
    ).toDF("z")

    val dfExample5 = Seq(
      Map[Int, Array[Int]](1 -> Array(1, 2))
    ).toDF("c")

    def testMapOfPrimitiveTypesCombination(): Unit = {
      checkAnswer(dfExample1.selectExpr("transform_values(i, (k, v) -> k + v)"),
        Seq(Row(Map(1 -> 2, 9 -> 18, 8 -> 16, 7 -> 14))))

      checkAnswer(dfExample2.selectExpr(
        "transform_values(x, (k, v) -> if(k, v, CAST(k AS String)))"),
        Seq(Row(Map(false -> "false", true -> "def"))))

      checkAnswer(dfExample2.selectExpr("transform_values(x, (k, v) -> NOT k AND v = 'abc')"),
        Seq(Row(Map(false -> true, true -> false))))

      checkAnswer(dfExample3.selectExpr("transform_values(y, (k, v) -> v * v)"),
        Seq(Row(Map("a" -> 1, "b" -> 4, "c" -> 9))))

      checkAnswer(dfExample3.selectExpr(
        "transform_values(y, (k, v) -> k || ':' || CAST(v as String))"),
        Seq(Row(Map("a" -> "a:1", "b" -> "b:2", "c" -> "c:3"))))

      checkAnswer(
        dfExample3.selectExpr("transform_values(y, (k, v) -> concat(k, cast(v as String)))"),
        Seq(Row(Map("a" -> "a1", "b" -> "b2", "c" -> "c3"))))

      checkAnswer(
        dfExample4.selectExpr(
          "transform_values(" +
            "z,(k, v) -> map_from_arrays(ARRAY(1, 2, 3), " +
            "ARRAY('one', 'two', 'three'))[k] || '_' || CAST(v AS String))"),
        Seq(Row(Map(1 -> "one_1.0", 2 -> "two_1.4", 3 ->"three_1.7"))))

      checkAnswer(
        dfExample4.selectExpr("transform_values(z, (k, v) -> k-v)"),
        Seq(Row(Map(1 -> 0.0, 2 -> 0.6000000000000001, 3 -> 1.3))))

      checkAnswer(
        dfExample5.selectExpr("transform_values(c, (k, v) -> k + cardinality(v))"),
        Seq(Row(Map(1 -> 3))))

      checkAnswer(dfExample1.select(transform_values(col("i"), (k, v) => k + v)),
        Seq(Row(Map(1 -> 2, 9 -> 18, 8 -> 16, 7 -> 14))))

      checkAnswer(dfExample2.select(
        transform_values(col("x"), (k, v) => when(k, v).otherwise(k.cast("string")))),
        Seq(Row(Map(false -> "false", true -> "def"))))

      checkAnswer(dfExample2.select(transform_values(col("x"),
        (k, v) => (!k) && v === "abc")),
        Seq(Row(Map(false -> true, true -> false))))

      checkAnswer(dfExample3.select(transform_values(col("y"), (k, v) => v * v)),
        Seq(Row(Map("a" -> 1, "b" -> 4, "c" -> 9))))

      checkAnswer(dfExample3.select(
        transform_values(col("y"), (k, v) => concat(k, lit(":"), v.cast("string")))),
        Seq(Row(Map("a" -> "a:1", "b" -> "b:2", "c" -> "c:3"))))

      checkAnswer(
        dfExample3.select(transform_values(col("y"), (k, v) => concat(k, v.cast("string")))),
        Seq(Row(Map("a" -> "a1", "b" -> "b2", "c" -> "c3"))))

      val testMap = map_from_arrays(
        array(lit(1), lit(2), lit(3)),
        array(lit("one"), lit("two"), lit("three"))
      )

      checkAnswer(
        dfExample4.select(transform_values(col("z"),
          (k, v) => concat(element_at(testMap, k), lit("_"), v.cast("string")))),
        Seq(Row(Map(1 -> "one_1.0", 2 -> "two_1.4", 3 ->"three_1.7"))))

      checkAnswer(
        dfExample4.select(transform_values(col("z"), (k, v) => k - v)),
        Seq(Row(Map(1 -> 0.0, 2 -> 0.6000000000000001, 3 -> 1.3))))

      checkAnswer(
        dfExample5.select(transform_values(col("c"), (k, v) => k + size(v))),
        Seq(Row(Map(1 -> 3))))
    }

    // Test with local relation, the Project will be evaluated without codegen
    testMapOfPrimitiveTypesCombination()
    dfExample1.cache()
    dfExample2.cache()
    dfExample3.cache()
    dfExample4.cache()
    dfExample5.cache()
    // Test with cached relation, the Project will be evaluated with codegen
    testMapOfPrimitiveTypesCombination()
  }

  test("transform values function - test empty") {
    val dfExample1 = Seq(
      Map.empty[Integer, Integer]
    ).toDF("i")

    val dfExample2 = Seq(
      Map.empty[BigInt, String]
    ).toDF("j")

    def testEmpty(): Unit = {
      checkAnswer(dfExample1.selectExpr("transform_values(i, (k, v) -> NULL)"),
        Seq(Row(Map.empty[Integer, Integer])))

      checkAnswer(dfExample1.selectExpr("transform_values(i, (k, v) -> k)"),
        Seq(Row(Map.empty[Integer, Integer])))

      checkAnswer(dfExample1.selectExpr("transform_values(i, (k, v) -> v)"),
        Seq(Row(Map.empty[Integer, Integer])))

      checkAnswer(dfExample1.selectExpr("transform_values(i, (k, v) -> 0)"),
        Seq(Row(Map.empty[Integer, Integer])))

      checkAnswer(dfExample1.selectExpr("transform_values(i, (k, v) -> 'value')"),
        Seq(Row(Map.empty[Integer, String])))

      checkAnswer(dfExample1.selectExpr("transform_values(i, (k, v) -> true)"),
        Seq(Row(Map.empty[Integer, Boolean])))

      checkAnswer(dfExample2.selectExpr("transform_values(j, (k, v) -> k + cast(v as BIGINT))"),
        Seq(Row(Map.empty[BigInt, BigInt])))

      checkAnswer(dfExample1.select(transform_values(col("i"),
        (k, v) => lit(null).cast("int"))),
        Seq(Row(Map.empty[Integer, Integer])))

      checkAnswer(dfExample1.select(transform_values(col("i"), (k, v) => k)),
        Seq(Row(Map.empty[Integer, Integer])))

      checkAnswer(dfExample1.select(transform_values(col("i"), (k, v) => v)),
        Seq(Row(Map.empty[Integer, Integer])))

      checkAnswer(dfExample1.select(transform_values(col("i"), (k, v) => lit(0))),
        Seq(Row(Map.empty[Integer, Integer])))

      checkAnswer(dfExample1.select(transform_values(col("i"), (k, v) => lit("value"))),
        Seq(Row(Map.empty[Integer, String])))

      checkAnswer(dfExample1.select(transform_values(col("i"), (k, v) => lit(true))),
        Seq(Row(Map.empty[Integer, Boolean])))

      checkAnswer(dfExample1.select(transform_values(col("i"), (k, v) => v.cast("bigint"))),
        Seq(Row(Map.empty[BigInt, BigInt])))
    }

    testEmpty()
    dfExample1.cache()
    dfExample2.cache()
    testEmpty()
  }

  test("transform values function - test null values") {
    val dfExample1 = Seq(
      Map[Int, Integer](1 -> 1, 2 -> 2, 3 -> 3, 4 -> 4)
    ).toDF("a")

    val dfExample2 = Seq(
      Map[Int, String](1 -> "a", 2 -> "b", 3 -> null)
    ).toDF("b")

    def testNullValue(): Unit = {
      checkAnswer(dfExample1.selectExpr("transform_values(a, (k, v) -> null)"),
        Seq(Row(Map[Int, Integer](1 -> null, 2 -> null, 3 -> null, 4 -> null))))

      checkAnswer(dfExample2.selectExpr(
        "transform_values(b, (k, v) -> IF(v IS NULL, k + 1, k + 2))"),
        Seq(Row(Map(1 -> 3, 2 -> 4, 3 -> 4))))

      checkAnswer(dfExample1.select(transform_values(col("a"),
        (k, v) => lit(null).cast("int"))),
        Seq(Row(Map[Int, Integer](1 -> null, 2 -> null, 3 -> null, 4 -> null))))

      checkAnswer(dfExample2.select(
        transform_values(col("b"), (k, v) => when(v.isNull, k + 1).otherwise(k + 2))
        ),
        Seq(Row(Map(1 -> 3, 2 -> 4, 3 -> 4))))
    }

    testNullValue()
    dfExample1.cache()
    dfExample2.cache()
    testNullValue()
  }

  test("transform values function - test invalid functions") {
    val dfExample1 = Seq(
      Map[Int, Int](1 -> 1, 9 -> 9, 8 -> 8, 7 -> 7)
    ).toDF("i")

    val dfExample2 = Seq(
      Map[String, String]("a" -> "b")
    ).toDF("j")

    val dfExample3 = Seq(
      Seq(1, 2, 3, 4)
    ).toDF("x")

    def testInvalidLambdaFunctions(): Unit = {

      checkError(
        exception = intercept[AnalysisException] {
          dfExample1.selectExpr("transform_values(i, k -> k)")
        },
        condition = "INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH",
        parameters = Map("expectedNumArgs" -> "1", "actualNumArgs" -> "2"),
        context = ExpectedContext(
          fragment = "k -> k",
          start = 20,
          stop = 25)
      )

      checkError(
        exception = intercept[AnalysisException] {
          dfExample2.selectExpr("transform_values(j, (k, v, x) -> k + 1)")
        },
        condition = "INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH",
        parameters = Map("expectedNumArgs" -> "3", "actualNumArgs" -> "2"),
        context = ExpectedContext(
          fragment = "(k, v, x) -> k + 1",
          start = 20,
          stop = 37)
      )

      checkError(
        exception = intercept[AnalysisException] {
          dfExample3.selectExpr("transform_values(x, (k, v) -> k + 1)")
        },
        condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
        sqlState = None,
        parameters = Map(
          "sqlExpr" -> "\"transform_values(x, lambdafunction((k + 1), k, v))\"",
          "paramIndex" -> "first",
          "inputSql" -> "\"x\"",
          "inputType" -> "\"ARRAY<INT>\"",
          "requiredType" -> "\"MAP\""),
        context = ExpectedContext(
          fragment = "transform_values(x, (k, v) -> k + 1)",
          start = 0,
          stop = 35))

      checkError(
        exception = intercept[AnalysisException] {
          dfExample3.select(transform_values(col("x"), (k, v) => k + 1))
        },
        condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
        matchPVals = true,
        parameters = Map(
          "sqlExpr" ->
              """"transform_values\(x, lambdafunction\(`\+`\(x_\d+, 1\), x_\d+, y_\d+\)\)"""",
          "paramIndex" -> "first",
          "inputSql" -> "\"x\"",
          "inputType" -> "\"ARRAY<INT>\"",
          "requiredType" -> "\"MAP\""),
        queryContext = Array(
          ExpectedContext(
            fragment = "transform_values",
            callSitePattern = getCurrentClassCallSitePattern)))
    }

    testInvalidLambdaFunctions()
    dfExample1.cache()
    dfExample2.cache()
    dfExample3.cache()
    testInvalidLambdaFunctions()
  }

  test("arrays zip_with function - for primitive types") {
    val df1 = Seq[(Seq[Integer], Seq[Integer])](
      (Seq(9001, 9002, 9003), Seq(4, 5, 6)),
      (Seq(1, 2), Seq(3, 4)),
      (Seq.empty, Seq.empty),
      (null, null)
    ).toDF("val1", "val2")
    val df2 = Seq[(Seq[Integer], Seq[Long])](
      (Seq(1, null, 3), Seq(1L, 2L)),
      (Seq(1, 2, 3), Seq(4L, 11L))
    ).toDF("val1", "val2")
    val expectedValue1 = Seq(
      Row(Seq(9005, 9007, 9009)),
      Row(Seq(4, 6)),
      Row(Seq.empty),
      Row(null))
    checkAnswer(df1.selectExpr("zip_with(val1, val2, (x, y) -> x + y)"), expectedValue1)
    checkAnswer(df1.select(zip_with(df1("val1"), df1("val2"), (x, y) => x + y)), expectedValue1)
    val expectedValue2 = Seq(
      Row(Seq(Row(1L, 1), Row(2L, null), Row(null, 3))),
      Row(Seq(Row(4L, 1), Row(11L, 2), Row(null, 3))))
    checkAnswer(df2.selectExpr("zip_with(val1, val2, (x, y) -> (y, x))"), expectedValue2)
    checkAnswer(
      df2.select(zip_with(df2("val1"), df2("val2"), (x, y) => struct(y, x))),
      expectedValue2
    )
  }

  test("arrays zip_with function - for non-primitive types") {
    val df = Seq(
      (Seq("a"), Seq("x", "y", "z")),
      (Seq("a", null), Seq("x", "y")),
      (Seq.empty[String], Seq.empty[String]),
      (Seq("a", "b", "c"), null)
    ).toDF("val1", "val2")
    val expectedValue1 = Seq(
      Row(Seq(Row("x", "a"), Row("y", null), Row("z", null))),
      Row(Seq(Row("x", "a"), Row("y", null))),
      Row(Seq.empty),
      Row(null))
    checkAnswer(
      df.selectExpr("zip_with(val1, val2, (x, y) -> (y, x))"),
      expectedValue1
    )
    checkAnswer(
      df.select(zip_with(col("val1"), col("val2"), (x, y) => struct(y, x))),
      expectedValue1
    )
  }

  test("arrays zip_with function - codegen") {
    val df = Seq(
      (Some(Seq(1, 2, 3)), Some(Seq(10, 20)), 1),
      (Some(Seq.empty[Int]), Some(Seq(10)), 2),
      (None, Some(Seq(10)), 3),
      (Some(Seq(1)), None, 4)
    ).toDF("a1", "a2", "c")

    def query: DataFrame = df.selectExpr(
      "zip_with(a1, a2, (x, y) -> x * y + c)",
      "zip_with(a1, a2, (x, y) -> concat_ws('-', x, y))",
      "zip_with(transform(a1, x -> x + 1), a2, (x, y) -> coalesce(x, 0) + coalesce(y, 0))")

    val expected = Seq(
      Row(Seq(11, 41, null), Seq("1-10", "2-20", "3"), Seq(12, 23, 4)),
      Row(Seq(null), Seq("10"), Seq(10)),
      Row(null, null, null),
      Row(null, null, null))

    withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true") {
      val codegenQuery = query
      assert(codegenQuery.queryExecution.executedPlan.exists(_.isInstanceOf[WholeStageCodegenExec]))
      checkAnswer(codegenQuery, expected)
    }
    withSQLConf(
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
      SQLConf.CODEGEN_FACTORY_MODE.key -> "NO_CODEGEN") {
      checkAnswer(query, expected)
    }
  }

  test("arrays zip_with function - invalid") {
    val df = Seq(
      (Seq("c", "a", "b"), Seq("x", "y", "z"), 1),
      (Seq("b", null, "c", null), Seq("x"), 2),
      (Seq.empty, Seq("x", "z"), 3),
      (null, Seq("x", "z"), 4)
    ).toDF("a1", "a2", "i")
    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("zip_with(a1, a2, x -> x)")
      },
      condition = "INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH",
      parameters = Map(
        "expectedNumArgs" -> "1",
        "actualNumArgs" -> "2"),
      context = ExpectedContext(
        fragment = "x -> x",
        start = 17,
        stop = 22)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("zip_with(a1, a2, (x, x) -> x)")
      },
      condition = "INVALID_LAMBDA_FUNCTION_CALL.DUPLICATE_ARG_NAMES",
      parameters = Map(
        "args" -> "`x`, `x`",
        "caseSensitiveConfig" -> "\"spark.sql.caseSensitive\""),
      context = ExpectedContext(
        fragment = "(x, x) -> x",
        start = 17,
        stop = 27)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("zip_with(a1, a2, (acc, x) -> x, (acc, x) -> x)")
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> toSQLId("zip_with"),
        "expectedNum" -> "3",
        "actualNum" -> "4",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot),
      context = ExpectedContext(
        fragment = "zip_with(a1, a2, (acc, x) -> x, (acc, x) -> x)",
        start = 0,
        stop = 45)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("zip_with(i, a2, (acc, x) -> x)")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      sqlState = None,
      parameters = Map(
        "sqlExpr" -> "\"zip_with(i, a2, lambdafunction(x, acc, x))\"",
        "paramIndex" -> "first",
        "inputSql" -> "\"i\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"ARRAY\""),
      context = ExpectedContext(
        fragment = "zip_with(i, a2, (acc, x) -> x)",
        start = 0,
        stop = 29))

    checkError(
      exception = intercept[AnalysisException] {
        df.select(zip_with(df("i"), df("a2"), (_, x) => x))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      matchPVals = true,
      parameters = Map(
        "sqlExpr" ->
          """"zip_with\(i, a2, lambdafunction\(y_\d+, x_\d+, y_\d+\)\)"""",
        "paramIndex" -> "first",
        "inputSql" -> "\"i\"",
        "inputType" -> "\"INT\"",
        "requiredType" -> "\"ARRAY\""),
      queryContext = Array(
        ExpectedContext(fragment = "zip_with", callSitePattern = getCurrentClassCallSitePattern)))

    checkError(
      exception =
        intercept[AnalysisException](df.selectExpr("zip_with(a1, a, (acc, x) -> x)")),
      condition = "UNRESOLVED_COLUMN.WITH_SUGGESTION",
      sqlState = None,
      parameters = Map("objectName" -> "`a`", "proposal" -> "`a1`, `a2`, `i`"),
      context = ExpectedContext(
        fragment = "a",
        start = 13,
        stop = 13)
    )
  }

  private def assertValuesDoNotChangeAfterCoalesceOrUnion(v: Column): Unit = {
    import DataFrameFunctionsSuite.CodegenFallbackExpr
    for ((codegenFallback, wholeStage) <- Seq((true, false), (false, false), (false, true))) {
      val c = if (codegenFallback) {
        Column(CodegenFallbackExpr(v.expr))
      } else {
        v
      }
      withSQLConf(
        (SQLConf.CODEGEN_FALLBACK.key, codegenFallback.toString),
        (SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key, wholeStage.toString)) {
        val df = spark.range(0, 4, 1, 4).withColumn("c", c)
        val rows = df.collect()
        val rowsAfterCoalesce = df.coalesce(2).collect()
        assert(rows === rowsAfterCoalesce, "Values changed after coalesce when " +
          s"codegenFallback=$codegenFallback and wholeStage=$wholeStage.")

        val df1 = spark.range(0, 2, 1, 2).withColumn("c", c)
        val rows1 = df1.collect()
        val df2 = spark.range(2, 4, 1, 2).withColumn("c", c)
        val rows2 = df2.collect()
        val rowsAfterUnion = df1.union(df2).collect()
        assert(rowsAfterUnion === rows1 ++ rows2, "Values changed after union when " +
          s"codegenFallback=$codegenFallback and wholeStage=$wholeStage.")
      }
    }
  }

  test("SPARK-14393: values generated by non-deterministic functions shouldn't change after " +
    "coalesce or union") {
    Seq(
      monotonically_increasing_id(), spark_partition_id(),
      rand(Random.nextLong()), randn(Random.nextLong())
    ).foreach(assertValuesDoNotChangeAfterCoalesceOrUnion(_))
  }

  test("SPARK-21281 fails if functions have no argument") {
    val df = Seq(1).toDF("a")

    checkError(
      exception = intercept[AnalysisException] {
        df.select(coalesce())
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> "`coalesce`",
        "expectedNum" -> "> 0",
        "actualNum" -> "0",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("coalesce()")
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> "`coalesce`",
        "expectedNum" -> "> 0",
        "actualNum" -> "0",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.select(hash())
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> "`hash`",
        "expectedNum" -> "> 0",
        "actualNum" -> "0",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("hash()")
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> "`hash`",
        "expectedNum" -> "> 0",
        "actualNum" -> "0",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.select(xxhash64())
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> "`xxhash64`",
        "expectedNum" -> "> 0",
        "actualNum" -> "0",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("xxhash64()")
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> "`xxhash64`",
        "expectedNum" -> "> 0",
        "actualNum" -> "0",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.select(greatest())
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> "`greatest`",
        "expectedNum" -> "> 1",
        "actualNum" -> "0",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("greatest()")
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> "`greatest`",
        "expectedNum" -> "> 1",
        "actualNum" -> "0",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.select(least())
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> "`least`",
        "expectedNum" -> "> 1",
        "actualNum" -> "0",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot)
    )

    checkError(
      exception = intercept[AnalysisException] {
        df.selectExpr("least()")
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> "`least`",
        "expectedNum" -> "> 1",
        "actualNum" -> "0",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot)
    )
  }

  test("SPARK-24734: Fix containsNull of Concat for array type") {
    val df = Seq((Seq(1), Seq[Integer](null), Seq("a", "b"))).toDF("k1", "k2", "v")
    checkError(
      exception = intercept[SparkRuntimeException] {
        df.select(map_from_arrays(concat($"k1", $"k2"), $"v")).show()
      },
      condition = "NULL_MAP_KEY",
      parameters = Map.empty
    )
  }

  test("SPARK-26370: Fix resolution of higher-order function for the same identifier") {
    val df = Seq(
      (Seq(1, 9, 8, 7), 1, 2),
      (Seq(5, 9, 7), 2, 2),
      (Seq.empty, 3, 2),
      (null, 4, 2)
    ).toDF("i", "x", "d")

    checkAnswer(df.selectExpr("x", "exists(i, x -> x % d == 0)"),
      Seq(
        Row(1, true),
        Row(2, false),
        Row(3, false),
        Row(4, null)))
    checkAnswer(df.filter("exists(i, x -> x % d == 0)"),
      Seq(Row(Seq(1, 9, 8, 7), 1, 2)))
    checkAnswer(df.select("x").filter("exists(i, x -> x % d == 0)"),
      Seq(Row(1)))
  }

  test("SPARK-29462: Empty array of NullType for array function with no arguments") {
    Seq((true, StringType), (false, NullType)).foreach {
      case (arrayDefaultToString, expectedType) =>
        withSQLConf(SQLConf.LEGACY_CREATE_EMPTY_COLLECTION_USING_STRING_TYPE.key ->
          arrayDefaultToString.toString) {
          val schema = spark.range(1).select(array()).schema
          assert(schema.nonEmpty && schema.head.dataType.isInstanceOf[ArrayType])
          val actualType = schema.head.dataType.asInstanceOf[ArrayType].elementType
          assert(actualType === expectedType)
        }
    }
  }

  test("SPARK-30790: Empty map with NullType as key/value type for map function with no argument") {
    Seq((true, StringType), (false, NullType)).foreach {
      case (mapDefaultToString, expectedType) =>
        withSQLConf(SQLConf.LEGACY_CREATE_EMPTY_COLLECTION_USING_STRING_TYPE.key ->
          mapDefaultToString.toString) {
          val schema = spark.range(1).select(map()).schema
          assert(schema.nonEmpty && schema.head.dataType.isInstanceOf[MapType])
          val actualKeyType = schema.head.dataType.asInstanceOf[MapType].keyType
          val actualValueType = schema.head.dataType.asInstanceOf[MapType].valueType
          assert(actualKeyType === expectedType)
          assert(actualValueType === expectedType)
        }
    }
  }

  test("SPARK-26071: convert map to array and use as map key") {
    val df = Seq(Map(1 -> "a")).toDF("m")
    checkError(
      exception = intercept[AnalysisException] {
        df.select(map($"m", lit(1)))
      },
      condition = "DATATYPE_MISMATCH.INVALID_MAP_KEY_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"map(m, 1)\"",
        "keyType" -> "\"MAP<INT, STRING>\""
      ),
      context =
        ExpectedContext(fragment = "map", callSitePattern = getCurrentClassCallSitePattern)
    )
    checkAnswer(
      df.select(map(map_entries($"m"), lit(1))),
      Row(Map(Seq(Row(1, "a")) -> 1)))
  }

  test("SPARK-34794: lambda variable name issues in nested functions") {
    val df1 = Seq((Seq(1, 2), Seq("a", "b"))).toDF("numbers", "letters")

    checkAnswer(df1.select(flatten(transform($"numbers", (number: Column) =>
      transform($"letters", (letter: Column) =>
        struct(number, letter))))),
      Seq(Row(Seq(Row(1, "a"), Row(1, "b"), Row(2, "a"), Row(2, "b"))))
    )
    checkAnswer(df1.select(flatten(transform($"numbers", (number: Column, i: Column) =>
      transform($"letters", (letter: Column, j: Column) =>
        struct(number + j, concat(letter, i)))))),
      Seq(Row(Seq(Row(1, "a0"), Row(2, "b0"), Row(2, "a1"), Row(3, "b1"))))
    )

    val df2 = Seq((Map("a" -> 1, "b" -> 2), Map("a" -> 2, "b" -> 3))).toDF("m1", "m2")

    checkAnswer(df2.select(map_zip_with($"m1", $"m2", (k1: Column, ov1: Column, ov2: Column) =>
      map_zip_with($"m1", $"m2", (k2: Column, iv1: Column, iv2: Column) =>
        ov1 + iv1 + ov2 + iv2))),
      Seq(Row(Map("a" -> Map("a" -> 6, "b" -> 8), "b" -> Map("a" -> 8, "b" -> 10))))
    )
  }

  test("SPARK-60508: nested higher-order functions capturing lambda variables") {
    // A file source, because a `LocalRelation` is evaluated before the optimizer simplifies the
    // expressions below.
    withTable("t") {
      sql("CREATE TABLE t USING parquet AS " +
        "SELECT array(1, 5) AS xs1, array(3, 2) AS xs2, array(1, 2, 3, 4, 5) AS ys")
      checkAnswer(
        sql("SELECT zip_with(xs1, xs2, (x1, x2) -> " +
          "IF(x1 > x2, filter(ys, y -> y > x1), filter(ys, y -> y > x2))) FROM t"),
        Row(Seq(Seq(4, 5), Seq.empty)))
      checkAnswer(
        sql("SELECT zip_with(xs1, xs2, (x1, x2) -> " +
          "CASE WHEN x1 > x2 THEN filter(ys, y -> y > x1) ELSE filter(ys, y -> y > x2) END) " +
          "FROM t"),
        Row(Seq(Seq(4, 5), Seq.empty)))
      checkAnswer(
        sql("SELECT zip_with(xs1, xs2, (x1, x2) -> " +
          "exists(ys, y -> y > x1) OR exists(ys, y -> y > x2)) FROM t"),
        Row(Seq(true, true)))
      checkAnswer(
        sql("SELECT zip_with(xs1, xs2, (x1, x2) -> " +
          "filter(ys, y -> y > x1) <=> filter(ys, y -> y > x2)) FROM t"),
        Row(Seq(false, false)))

      // The functions capturing the same variable are still simplified into one.
      val df = sql("SELECT transform(xs1, x -> " +
        "exists(ys, y -> y > x) AND exists(ys, y -> y > x)) FROM t")
      checkAnswer(df, Row(Seq(true, false)))
      assert(df.queryExecution.optimizedPlan.expressions.flatMap(_.collect {
        case e: ArrayExists => e
      }).size == 1)
    }
  }

  test("from_json - invalid schema string") {
    checkError(
      exception = intercept[AnalysisException] {
        sql("select from_json('{\"a\":1}', 1)")
      },
      condition = "INVALID_SCHEMA.NON_STRING_LITERAL",
      parameters = Map(
        "inputSchema" -> "\"1\""
      ),
      context = ExpectedContext(
        fragment = "from_json('{\"a\":1}', 1)",
        start = 7,
        stop = 29
      )
    )
  }

  test("mask function") {
    val df = Seq("AbCD123-@$#", "abcd-EFGH-8765-4321").toDF("a")

    checkAnswer(df.selectExpr("mask(a)"),
      Seq(Row("XxXXnnn-@$#"), Row("xxxx-XXXX-nnnn-nnnn")))
    checkAnswer(df.select(mask($"a")),
      Seq(Row("XxXXnnn-@$#"), Row("xxxx-XXXX-nnnn-nnnn")))

    checkAnswer(df.selectExpr("mask(a, 'Y')"),
      Seq(Row("YxYYnnn-@$#"), Row("xxxx-YYYY-nnnn-nnnn")))
    checkAnswer(df.select(mask($"a", lit('Y'))),
      Seq(Row("YxYYnnn-@$#"), Row("xxxx-YYYY-nnnn-nnnn")))

    checkAnswer(df.selectExpr("mask(a, 'Y', 'y')"),
      Seq(Row("YyYYnnn-@$#"), Row("yyyy-YYYY-nnnn-nnnn")))
    checkAnswer(df.select(mask($"a", lit('Y'), lit('y'))),
      Seq(Row("YyYYnnn-@$#"), Row("yyyy-YYYY-nnnn-nnnn")))

    checkAnswer(df.selectExpr("mask(a, 'Y', 'y', 'd')"),
      Seq(Row("YyYYddd-@$#"), Row("yyyy-YYYY-dddd-dddd")))
    checkAnswer(df.select(mask($"a", lit('Y'), lit('y'), lit('d'))),
      Seq(Row("YyYYddd-@$#"), Row("yyyy-YYYY-dddd-dddd")))

    checkAnswer(df.selectExpr("mask(a, 'X', 'x', 'n', null)"),
      Seq(Row("XxXXnnn-@$#"), Row("xxxx-XXXX-nnnn-nnnn")))
    checkAnswer(df.select(mask($"a", lit('X'), lit('x'), lit('n'), lit(null))),
      Seq(Row("XxXXnnn-@$#"), Row("xxxx-XXXX-nnnn-nnnn")))

    checkAnswer(df.selectExpr("mask(a, null, null, null, '*')"),
      Seq(Row("AbCD123****"), Row("abcd*EFGH*8765*4321")))
    checkAnswer(df.select(mask($"a", lit(null), lit(null), lit(null), lit('*'))),
      Seq(Row("AbCD123****"), Row("abcd*EFGH*8765*4321")))
  }

  test("test array_compact") {
    val df = Seq(
      (Array[Integer](null, 1, 2, null, 3, 4),
        Array("a", null, "b", null, "c", "d"), Array("", "")),
      (Array.empty[Integer], Array("1.0", "2.2", "3.0"), Array.empty[String]),
      (Array[Integer](null, null, null), null, null)
    ).toDF("a", "b", "c")

    val df2 = df.select(
      array_compact($"a").alias("a"),
      array_compact($"b").alias("b"),
      array_compact($"c").alias("c"))

    checkAnswer(df2,
      Seq(Row(Seq(1, 2, 3, 4), Seq("a", "b", "c", "d"), Seq("", "")),
        Row(Seq.empty[Integer], Seq("1.0", "2.2", "3.0"), Seq.empty[String]),
        Row(Seq.empty[Integer], null, null))
    )

    val expectedSchema = StructType(
      StructField("a", ArrayType(IntegerType, containsNull = false), true) ::
        StructField("b", ArrayType(StringType, containsNull = false), true) ::
        StructField("c", ArrayType(StringType, containsNull = false), true) :: Nil)
    assert(df2.schema === expectedSchema)

    checkAnswer(
      OneRowRelation().selectExpr("array_compact(array(1.0D, 2.0D, null))"),
      Seq(Row(Seq(1.0, 2.0)))
    )

    // complex data type
    checkAnswer(
      OneRowRelation().
        selectExpr("array_compact(array(array(1, null,3), null, array(null, 2, 3)))"),
      Seq(Row(Seq(Seq(1, null, 3), Seq(null, 2, 3))))
    )

    // unsupported data type
    val invalidDatatypeDF = Seq(1, 2, 3).toDF("a")
    checkError(
      exception = intercept[AnalysisException] {
        invalidDatatypeDF.select(array_compact($"a"))
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"array_compact(a)\"",
        "paramIndex" -> "first",
        "requiredType" -> "\"ARRAY\"",
        "inputSql" -> "\"a\"",
        "inputType" -> "\"INT\""
      ),
      context = ExpectedContext(
        fragment = "array_compact",
        callSitePattern = getCurrentClassCallSitePattern))
  }

  test("array_append -> Unit Test cases for the function ") {
    val df1 = Seq((Array[Int](3, 2, 5, 1, 2), 3)).toDF("a", "b")
    checkAnswer(df1.select(array_append(col("a"), col("b"))), Seq(Row(Seq(3, 2, 5, 1, 2, 3))))
    val df2 = Seq((Array[String]("a", "b", "c"), "d")).toDF("a", "b")
    checkAnswer(df2.select(array_append(col("a"), col("b"))), Seq(Row(Seq("a", "b", "c", "d"))))
    val df3 = Seq((Array[String]("a", "b", "c"), 3)).toDF("a", "b")
    checkError(
      exception = intercept[AnalysisException] {
        df3.select(array_append(col("a"), col("b")))
      },
      condition = "DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES",
      parameters = Map(
        "functionName" -> "`array_append`",
        "dataType" -> "\"ARRAY\"",
        "leftType" -> "\"ARRAY<STRING>\"",
        "rightType" -> "\"INT\"",
        "sqlExpr" -> "\"array_append(a, b)\""),
      context =
        ExpectedContext(fragment = "array_append", callSitePattern = getCurrentClassCallSitePattern)
    )

    checkAnswer(df1.selectExpr("array_append(a, 3)"), Seq(Row(Seq(3, 2, 5, 1, 2, 3))))

    checkAnswer(df2.selectExpr("array_append(a, b)"), Seq(Row(Seq("a", "b", "c", "d"))))

    checkError(
      exception = intercept[AnalysisException] {
        df3.selectExpr("array_append(a, b)")
      },
      condition = "DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES",
      parameters = Map(
        "functionName" -> "`array_append`",
        "leftType" -> "\"ARRAY<STRING>\"",
        "rightType" -> "\"INT\"",
        "sqlExpr" -> "\"array_append(a, b)\"",
        "dataType" -> "\"ARRAY\""
      ),
      context = ExpectedContext(
        fragment = "array_append(a, b)",
        start = 0,
        stop = 17
      )
    )
    // Adding null check Unit Tests
    val df4 = Seq((Array[String]("a", "b", "c"), "d"),
      (null, "d"),
      (Array[String]("x", "y", "z"), null),
      (null, null)
    ).toDF("a", "b")
    checkAnswer(df4.selectExpr("array_append(a, b)"),
      Seq(Row(Seq("a", "b", "c", "d")), Row(null), Row(Seq("x", "y", "z", null)), Row(null)))

    val df5 = Seq((Array[Double](3d, 2d, 5d, 1d, 2d), 3)).toDF("a", "b")
    checkAnswer(df5.selectExpr("array_append(a, b)"),
      Seq(Row(Seq(3d, 2d, 5d, 1d, 2d, 3d))))

    val df6 = Seq(("x", "y")).toDF("a", "b")
    checkError(
      exception = intercept[AnalysisException] {
        df6.selectExpr("array_append(a, b)")
      },
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"array_append(a, b)\"",
        "paramIndex" -> "first",
        "requiredType" -> "\"ARRAY\"",
        "inputSql" -> "\"a\"",
        "inputType" -> "\"STRING\""
      ),
      context = ExpectedContext(
        fragment = "array_append(a, b)",
        start = 0,
        stop = 17
      )
    )

    val df7 = Seq((Array[Int](3, 2, 5, 1, 2), 3d)).toDF("a", "b")
    checkAnswer(df7.select(array_append(col("a"), col("b"))),
      Seq(Row(Seq(3d, 2d, 5d, 1d, 2d, 3d))))

    val df8 = Seq((Array[Double](3d, 2d, 5d, 1d, 2d), 3)).toDF("a", "b")
    checkAnswer(df8.select(array_append(col("a"), col("b"))),
      Seq(Row(Seq(3d, 2d, 5d, 1d, 2d, 3d))))

    val df9 = spark.sql("SELECT array(1, 2, null) as a, CAST(null AS INT) as b")
    checkAnswer(df9.selectExpr("array_append(a, b)"),
      Seq(Row(Seq(1, 2, null, null)))
    )

    val df10 = spark.createDataFrame(
      spark.sparkContext.parallelize(
        Seq(Row(Seq[Integer](1, 2, 3, null), null))),
      StructType(List(
        StructField("a", ArrayType.apply(IntegerType), true),
        StructField("b", IntegerType, true)
      ))
    )

    checkAnswer(df10.selectExpr("array_append(a, b)"),
      Seq(Row(Seq(1, 2, 3, null, null)))
    )
  }

  test("SPARK-42401: array_insert - explicitly insert null") {
    checkAnswer(
      sql("select array_insert(array('b', 'a', 'c'), 2, cast(null as string))"),
      Seq(Row(Seq("b", null, "a", "c")))
    )
  }

  test("SPARK-42401: array_insert - implicitly insert null") {
    checkAnswer(
      sql("select array_insert(array('b', 'a', 'c'), 5, 'q')"),
      Seq(Row(Seq("b", "a", "c", null, "q")))
    )
  }

  test("SPARK-42401: array_append - append null") {
    checkAnswer(
      sql("select array_append(array('b', 'a', 'c'), cast(null as string))"),
      Seq(Row(Seq("b", "a", "c", null)))
    )
  }

  test("function current_catalog, current_database, current_schema") {
    val df = Seq((1, 2), (3, 1)).toDF("a", "b")

    checkAnswer(df.selectExpr("CURRENT_CATALOG()"), df.select(current_catalog()))
    checkAnswer(df.selectExpr("CURRENT_DATABASE()"), df.select(current_database()))
    checkAnswer(df.selectExpr("CURRENT_SCHEMA()"), df.select(current_schema()))
  }

  test("function current_user, user, session_user") {
    val df = Seq((1, 2), (3, 1)).toDF("a", "b")

    checkAnswer(df.selectExpr("CURRENT_USER()"), df.select(current_user()))
    checkAnswer(df.selectExpr("USER()"), df.select(user()))
    checkAnswer(df.selectExpr("SESSION_USER()"), df.select(session_user()))
  }

  test("named_struct function") {
    val df = Seq((1, 2, 3)).toDF("a", "b", "c")
    val expectedSchema = StructType(
      StructField(
        "value",
        StructType(StructField("x", IntegerType, false) ::
          StructField("y", IntegerType, false) :: Nil),
        false) :: Nil)
    val df1 = df.selectExpr("named_struct('x', a, 'y', b) value")
    val df2 = df.select(named_struct(lit("x"), $"a", lit("y"), $"b")).toDF("value")

    checkAnswer(df1, Seq(Row(Row(1, 2))))
    assert(df1.schema === expectedSchema)

    checkAnswer(df2, Seq(Row(Row(1, 2))))
    assert(df2.schema === expectedSchema)
  }

  test("CANNOT_INVOKE_IN_TRANSFORMATIONS - Dataset transformations and actions " +
    "can only be invoked by the driver, not inside of other Dataset transformations") {
    val df1 = Seq((1)).toDF("a")
    val df2 = Seq((4, 5)).toDF("e", "f")
    checkError(
      exception = intercept[SparkException] {
        df1.map(r => df2.count() * r.getInt(0)).collect()
      },
      condition = "CANNOT_INVOKE_IN_TRANSFORMATIONS",
      parameters = Map.empty
    )
  }

  test("call_function") {
    checkAnswer(testData2.select(call_function("avg", $"a")), testData2.selectExpr("avg(a)"))

    withUserDefinedFunction("custom_func" -> true, "custom_sum" -> false) {
      spark.udf.register("custom_func", (i: Int) => { i + 2 })
      checkAnswer(
        testData2.select(call_function("custom_func", $"a")),
        Seq(Row(3), Row(3), Row(4), Row(4), Row(5), Row(5)))
      spark.udf.register("default.custom_func", (i: Int) => { i + 2 })
      checkAnswer(
        testData2.select(call_function("`default.custom_func`", $"a")),
        Seq(Row(3), Row(3), Row(4), Row(4), Row(5), Row(5)))

      sql("CREATE FUNCTION custom_sum AS 'test.org.apache.spark.sql.MyDoubleSum'")
      checkAnswer(
        testData2.select(
          call_function("custom_sum", $"a"),
          call_function("default.custom_sum", $"a"),
          call_function("spark_catalog.default.custom_sum", $"a")),
        Row(12.0, 12.0, 12.0))
    }
  }

  private def isPositiveZero(d: Double): Boolean =
    java.lang.Double.doubleToRawLongBits(d) == 0L

  test("SPARK-54918: array set ops normalize -0.0 and NaN via VALUES inline table") {
    val r = sql("""
      SELECT
        array_distinct(a) AS d,
        array_union(a, b) AS u,
        array_intersect(a, b) AS i,
        array_except(a, b) AS e,
        arrays_overlap(a, b) AS o
      FROM VALUES (array(-0.0d, 0.0d, double('NaN')), array(0.0d, double('NaN')))
      AS t(a, b)
    """).head()

    val distinct = r.getSeq[Double](0)
    assert(distinct.length == 2)
    assert(distinct.exists(isPositiveZero))
    assert(distinct.exists(_.isNaN))

    val union = r.getSeq[Double](1)
    assert(union.length == 2)
    assert(union.exists(isPositiveZero))
    assert(union.exists(_.isNaN))

    val intersect = r.getSeq[Double](2)
    assert(intersect.length == 2)
    assert(intersect.exists(isPositiveZero))
    assert(intersect.exists(_.isNaN))

    val except = r.getSeq[Double](3)
    assert(except.isEmpty)

    assert(r.getBoolean(4))
  }

  test("SPARK-54918: array_distinct normalizes -0.0 to +0.0 - literals") {
    val r1 = Seq(1).toDF()
      .select(array_distinct(typedLit(Array(-0.0d, 0.0d)))).head().getSeq[Double](0)

    assert(r1.length == 1)
    assert(isPositiveZero(r1.head))

    val r2 = Seq(1).toDF()
      .select(array_distinct(
        typedLit(Array(Double.NaN, 0.0d, -0.0d, Double.NaN)))
      ).head().getSeq[Double](0)

    assert(r2.length == 2)
    assert(r2.exists(_.isNaN))
    assert(r2.exists(isPositiveZero))
  }

  test("SPARK-59602: array_distinct normalizes nested floating-point values") {
    val result = Seq(Seq(Seq(-0.0d), Seq(0.0d))).toDF("a")
      .select(array_distinct($"a")).head().getSeq[Seq[Double]](0)

    assert(result.length == 1)
    assert(isPositiveZero(result.head.head))
  }

  test("SPARK-54918: array_distinct normalizes -0.0 to +0.0") {
    val r1 = Seq(Array(-0.0d, 0.0d)).toDF("a")
      .select(array_distinct($"a")).head().getSeq[Double](0)

    assert(r1.length == 1)
    assert(isPositiveZero(r1.head))

    val r2 = Seq(Array(Double.NaN, 0.0d, -0.0d, Double.NaN)).toDF("a")
      .select(array_distinct($"a")).head().getSeq[Double](0)

    assert(r2.length == 2)
    assert(r2.exists(_.isNaN))
    assert(r2.exists(isPositiveZero))
  }

  test("SPARK-54918: array_union normalizes -0.0 to +0.0 - literals") {
    val r = Seq(1).toDF()
      .select(array_union(
        typedLit(Array(-0.0d)),
        typedLit(Array(0.0d)))
      ).head().getSeq[Double](0)

    assert(r.length == 1)
    assert(isPositiveZero(r.head))
  }

  test("SPARK-54918: array_union normalizes -0.0 to +0.0") {
    val r = Seq((Array(-0.0d), Array(0.0d))).toDF("a", "b")
      .select(array_union($"a", $"b")).head().getSeq[Double](0)

    assert(r.length == 1)
    assert(isPositiveZero(r.head))
  }

  test("SPARK-54918: array_intersect normalizes -0.0 to +0.0 - literals") {
    val r = Seq(1).toDF()
      .select(array_intersect(
        typedLit(Array(-0.0d)),
        typedLit(Array(0.0d)))
      ).head().getSeq[Double](0)

    assert(r.length == 1)
    assert(isPositiveZero(r.head))
  }

  test("SPARK-54918: array_intersect normalizes -0.0 to +0.0") {
    val r = Seq((Array(-0.0d), Array(0.0d))).toDF("a", "b")
      .select(array_intersect($"a", $"b")).head().getSeq[Double](0)

    assert(r.length == 1)
    assert(isPositiveZero(r.head))
  }

  test("SPARK-54918: array_except normalizes -0.0 to +0.0 - literals") {
    val r1 = Seq(1).toDF()
      .select(array_except(
        typedLit(Array(-0.0d)),
        typedLit(Array(0.0d)))
      ).head().getSeq[Double](0)

    assert(r1.isEmpty)

    val r2 = Seq(1).toDF()
      .select(array_except(
        typedLit(Array(0.0d)),
        typedLit(Array(-0.0d)))
      ).head().getSeq[Double](0)

    assert(r2.isEmpty)
  }

  test("SPARK-54918: array_except normalizes -0.0 to +0.0") {
    val r1 = Seq((Array(-0.0d), Array(0.0d))).toDF("a", "b")
      .select(array_except($"a", $"b")).head().getSeq[Double](0)

    assert(r1.isEmpty)

    val r2 = Seq((Array(0.0d), Array(-0.0d))).toDF("a", "b")
      .select(array_except($"a", $"b")).head().getSeq[Double](0)

    assert(r2.isEmpty)
  }

  test("SPARK-54918: arrays_overlap normalizes -0.0 to +0.0 - literals") {
    val r = Seq(1).toDF()
      .select(arrays_overlap(
        typedLit(Array(-0.0d)),
        typedLit(Array(0.0d)))
      ).head().getBoolean(0)

    assert(r)
  }

  test("SPARK-54918: arrays_overlap normalizes -0.0 to +0.0") {
    val r = Seq((Array(-0.0d), Array(0.0d))).toDF("a", "b")
      .select(arrays_overlap($"a", $"b")).head().getBoolean(0)

    assert(r)
  }

  test("SPARK-62178: object_pick evaluates its input once per row") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      val calls = spark.sparkContext.longAccumulator("object_pick_calls")
      // Nondeterministic, so the optimizer keeps a single call per row.
      val counted = udf(() => { calls.add(1); 1 }).asNondeterministic()
      spark.udf.register("counted", counted)
      val rows = sql(
        "SELECT object_pick(object('a', counted(), 'b', 2), 'a', 'b') FROM range(5)").collect()
      assert(rows.length == 5)
      assert(calls.value == 5L)

      // The NULL check stays in the plan for a nullable input and must read the same evaluation.
      calls.reset()
      val nullable = sql("SELECT object_pick(CASE WHEN counted() > 0 " +
        "THEN object('a', 1, 'b', 2) END, 'a', 'b') FROM range(5)").collect()
      assert(nullable.toSeq == Seq.fill(5)(Row(Row(1, 2))))
      assert(calls.value == 5L)
    }
  }

  test("SPARK-62179: object_delete evaluates its input once per row and per lambda element") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      val calls = spark.sparkContext.longAccumulator("object_delete_calls")
      spark.udf.register("counted", udf(() => { calls.add(1); 1 }).asNondeterministic())
      Seq("CODEGEN_ONLY" -> "true", "NO_CODEGEN" -> "false").foreach { case (mode, wholeStage) =>
        withSQLConf(
            SQLConf.CODEGEN_FACTORY_MODE.key -> mode,
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage) {
          calls.reset()
          val rows = sql("SELECT object_delete(CASE WHEN counted() > 0 " +
            "THEN object('a', 1, 'b', 2, 'c', 3) END, 'b') FROM range(5)").collect()
          assert(rows.toSeq == Seq.fill(5)(Row(Row(1, 3))), mode)
          assert(calls.value == 5L, mode)

          calls.reset()
          val elements = sql("SELECT transform(array(1, 2, 3), x -> object_delete(" +
            "CASE WHEN counted() > 0 THEN object('a', x, 'b', x, 'c', x) END, 'b')) " +
            "FROM range(5)").collect()
          assert(elements.toSeq == Seq.fill(5)(Row(Seq(1, 2, 3).map(x => Row(x, x)))), mode)
          assert(calls.value == 15L, mode)
        }
      }
    }
  }

  test("SPARK-62178: object_pick evaluates a nondeterministic input once per lambda element") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      val calls = spark.sparkContext.longAccumulator("object_pick_lambda_calls")
      val counted = udf(() => { calls.add(1); 1 }).asNondeterministic()
      spark.udf.register("counted", counted)
      Seq("CODEGEN_ONLY" -> "true", "NO_CODEGEN" -> "false").foreach { case (mode, wholeStage) =>
        withSQLConf(
            SQLConf.CODEGEN_FACTORY_MODE.key -> mode,
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage) {
          Seq("true", "false").foreach { dualRun =>
            withSQLConf(
                SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
                SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
                SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> dualRun) {
              val ids = sql("SELECT transform(array(1, 2, 3), x -> " +
                "object_pick(object('id', uuid(), 'x', x), 'id', 'x')) FROM range(1)")
                .head().getSeq[Row](0).map(_.getString(0))
              assert(ids.distinct.length == 3, mode)
              // An input that reads no lambda variable must not move out of the lambda.
              val idsWithoutX = sql("SELECT transform(array(1, 2, 3), x -> " +
                "object_pick(object('id', uuid()), 'id')) FROM range(1)")
                .head().getSeq[Row](0).map(_.getString(0))
              assert(idsWithoutX.distinct.length == 3, mode)
            }
          }

          calls.reset()
          val rows = sql("SELECT transform(array(1, 2, 3), x -> " +
            "object_pick(CASE WHEN counted() > 0 THEN object('a', x, 'b', x) END, 'b', 'a')) " +
            "FROM range(5)").collect()
          assert(rows.toSeq == Seq.fill(5)(Row(Seq(1, 2, 3).map(x => Row(x, x)))), mode)
          assert(calls.value == 15L, mode)

          // An aggregate function can be next to a nondeterministic input.
          checkAnswer(
            sql("SELECT object_pick(object('a', counted(), 'm', max(id)), 'm', 'a') FROM range(5)"),
            Row(Row(4, 1)))
        }
      }
    }
  }

  test("SPARK-62178: object_pick evaluates a deterministic input once per lambda element") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      val calls = spark.sparkContext.longAccumulator("object_pick_deterministic_calls")
      spark.udf.register("counted_x", (x: Int) => { calls.add(1); x })
      def isMarked(df: DataFrame): Boolean = df.queryExecution.optimizedPlan
        .exists(_.expressions.exists(_.exists(_.isInstanceOf[RowValueReadInPlace])))
      Seq("CODEGEN_ONLY" -> "true", "NO_CODEGEN" -> "false").foreach { case (mode, wholeStage) =>
        withSQLConf(
            SQLConf.CODEGEN_FACTORY_MODE.key -> mode,
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage) {
          Seq(
            "object('a', counted_x(x), 'b', x)",
            "CASE WHEN x > 0 THEN object('a', counted_x(x), 'b', x) END"
          ).foreach { input =>
            calls.reset()
            val rows = sql("SELECT transform(array(1, 2, 3), x -> " +
              s"object_pick($input, 'b', 'a')) FROM range(5)").collect()
            assert(rows.toSeq == Seq.fill(5)(Row(Seq(1, 2, 3).map(x => Row(x, x)))), input)
            assert(calls.value == 15L, s"$mode $input")
          }

          // An input that reads no variable of the enclosing lambda is moved out of the lambda and
          // evaluated once per row. `CollapseProject` moves an OBJECT with a single expensive
          // attribute back, as it does a STRUCT, so that one can be evaluated once per element.
          def counted(array: String): String =
            s"counted_x(size(transform($array, y -> y + 1)))"
          val first = counted("array(CAST(id AS INT))")
          val second = counted("array(CAST(id AS INT), 1)")
          Seq(
            (s"object('a', $first, 'b', $second)", Row(2, 1), 10L),
            (s"object('a', $first, 'b', 1)", Row(1, 1), 15L)
          ).foreach { case (input, element, maxCalls) =>
            calls.reset()
            val once = sql("SELECT transform(array(1, 2, 3), x -> " +
              s"object_pick($input, 'b', 'a')) FROM range(5)")
            assert(!isMarked(once))
            assert(once.collect().toSeq == Seq.fill(5)(Row(Seq.fill(3)(element))), input)
            assert(calls.value <= maxCalls, s"$mode $input")
          }

          val columns = sql("SELECT object_pick(object('a', id + 1, 'b', id), 'a', 'b') " +
            "FROM range(3)")
          assert(!isMarked(columns))
          checkAnswer(columns, Seq(Row(Row(1, 0)), Row(Row(2, 1)), Row(Row(3, 2))))
          val variable = sql(
            "SELECT transform(l, x -> object_pick(x, 'a')) " +
              "FROM (SELECT array(object('a', 1)) AS l)")
          assert(!isMarked(variable))
          checkAnswer(variable, Row(Seq(Row(1))))
        }
      }
    }
  }

  test("SPARK-62178: object_pick result nullability follows its input") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      def pickedFields(query: String): Array[StructField] =
        sql(query).schema("p").dataType.asInstanceOf[SqlObjectType].fields

      val flat = pickedFields(
        "SELECT object_pick(object('x', id, 'y', 1), 'y', 'x') AS p FROM range(2) " +
          "GROUP BY ROLLUP(id)")
      assert(flat.map(f => f.name -> f.nullable).toSeq == Seq("y" -> false, "x" -> true))

      val nested = pickedFields(
        "SELECT object_pick(object('n', object('x', id)), 'n') AS p FROM range(2) " +
          "GROUP BY ROLLUP(id)")
      assert(nested.head.dataType.asInstanceOf[SqlObjectType].fields.head.nullable)

      // Nullability inside STRUCT, ARRAY and MAP attributes follows the input too.
      Seq(
        ("named_struct('x', id)", new StructType().add("x", LongType, nullable = true),
          (id: Any) => Row(id)),
        ("array(id)", ArrayType(LongType, containsNull = true), (id: Any) => Seq(id)),
        ("map('k', id)", MapType(StringType, LongType, valueContainsNull = true),
          (id: Any) => Map("k" -> id))
      ).foreach { case (value, expected, result) =>
        val query = s"SELECT object_pick(object('v', $value), 'v') AS p FROM range(1, 2) " +
          "GROUP BY ROLLUP(id)"
        assert(pickedFields(query).head.dataType == expected, value)
        checkAnswer(sql(query), Seq(Row(Row(result(1L))), Row(Row(result(null)))))
      }

      // The NULL guard is optimized away for an input that cannot be NULL.
      val plan = sql("SELECT object_pick(object('a', id, 'b', 2), 'a') FROM range(3)")
        .queryExecution.optimizedPlan
      assert(!plan.expressions.exists(_.exists {
        case _: CaseWhen | _: If => true
        case _ => false
      }))
    }
  }

  test("SPARK-62178: object_pick reads an OBJECT column whole") {
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        "spark.sql.catalog.testcat" -> classOf[InMemoryCatalog].getName) {
      for {
        nullable <- Seq(false, true)
        schemaPruning <- Seq("true", "false")
        serializerPruning <- Seq("true", "false")
      } {
        withSQLConf(
            SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> schemaPruning,
            SQLConf.SERIALIZER_NESTED_SCHEMA_PRUNING_ENABLED.key -> serializerPruning) {
          withTable("testcat.picked") {
            val objectType = SqlObjectType(Array(
              StructField("a", IntegerType, nullable = false),
              StructField("b", IntegerType, nullable = false)))
            // The in-memory table reads its first column as an INT key.
            val schema = new StructType().add("id", IntegerType).add("o", objectType, nullable)
            // A nullable column also has a NULL.
            val numRows = if (nullable) 4 else 3
            val dataset = spark.range(numRows).map { id =>
              val i = id.toInt
              Row(i, if (i == 3) null else Row(i, 10 * i))
            }(Encoders.row(schema))

            val table = spark.sessionState.catalogManager.catalog("testcat").asTableCatalog
              .createTable(
                Identifier.of(Array.empty, "picked"),
                new TableInfo.Builder()
                  .withColumns(CatalogV2Util.structTypeToV2Columns(schema)).build())
            val rows = new BufferedRows(Seq.empty, schema)
            (0 until numRows).foreach { i =>
              rows.withRow(InternalRow(i, if (i == 3) null else InternalRow(i, 10 * i)))
            }
            table.asInstanceOf[InMemoryBaseTable].withData(Array(rows))

            Seq[(String, (Int, Int) => Row, Boolean)](
              ("object_pick(o, 'b')", (a: Int, b: Int) => Row(b), false),
              ("object_pick(o, 'b')", (a: Int, b: Int) => Row(b), true),
              ("object_pick(o, 'b', 'a')", (a: Int, b: Int) => Row(b, a), false),
              ("object_delete(o, 'a')", (a: Int, b: Int) => Row(b), true)
            ).foreach { case (call, result, withColumn) =>
              Seq(dataset.toDF(), spark.table("testcat.picked")).foreach { df =>
                withClue(s"$call, nullable=$nullable, schemaPruning=$schemaPruning, " +
                    s"serializerPruning=$serializerPruning: ") {
                  val expected = (0 until numRows).map { i =>
                    val value = if (i == 3) null else result(i, 10 * i)
                    val column = if (i == 3) null else Row(i, 10 * i)
                    if (withColumn) Row(value, column) else Row(value)
                  }
                  val columns = if (withColumn) Seq(call, "o") else Seq(call)
                  checkAnswer(df.selectExpr(columns: _*), expected)
                }
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-62178: Row-encoded OBJECT keeps its declared attribute types") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      val objectType = SqlObjectType(Array(
        StructField("s", StringType("UTF8_LCASE")),
        StructField("d", DayTimeIntervalType(DayTimeIntervalType.HOUR))))
      val schema = new StructType().add("o", objectType)
      val ds = spark.createDataset(
        Seq(Row(Row("a", java.time.Duration.ofHours(3)))))(Encoders.row(schema))
      assert(ds.schema("o").dataType == objectType)
      checkAnswer(
        ds.selectExpr(
          "o = object('s', 'A' COLLATE UTF8_LCASE, 'd', INTERVAL '3' HOUR)",
          "CAST(o AS OBJECT<s STRING COLLATE UTF8_LCASE, d INTERVAL HOUR>) = o"),
        Row(true, true))
    }
  }

  test("SPARK-62180: object_append evaluates its input once per row") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      val calls = spark.sparkContext.longAccumulator("object_append_calls")
      // Nondeterministic, so the optimizer keeps a single call per row.
      val counted = udf(() => { calls.add(1); 1 }).asNondeterministic()
      spark.udf.register("counted", counted)
      // The input is nullable, so both the NULL check and the attributes read it.
      val rows = sql("SELECT object_append(CASE WHEN counted() > 0 " +
        "THEN object('a', 1, 'b', 2) END, 'c', 3) FROM range(5)").collect()
      assert(rows.toSeq == Seq.fill(5)(Row(Row(1, 2, 3))))
      assert(calls.value == 5L)
    }
  }

  test("SPARK-62180: object_append evaluates a nondeterministic input once per lambda element") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      val calls = spark.sparkContext.longAccumulator("object_append_lambda_calls")
      val counted = udf(() => { calls.add(1); 1 }).asNondeterministic()
      spark.udf.register("counted", counted)
      Seq("CODEGEN_ONLY" -> "true", "NO_CODEGEN" -> "false").foreach { case (mode, wholeStage) =>
        withSQLConf(
            SQLConf.CODEGEN_FACTORY_MODE.key -> mode,
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage) {
          Seq("true", "false").foreach { dualRun =>
            withSQLConf(
                SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
                SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
                SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> dualRun) {
              // The first input reads no lambda variable, and must not move out of the lambda.
              Seq("object('id', uuid())", "object('id', uuid(), 'y', x)").foreach { input =>
                val ids = sql("SELECT transform(array(1, 2, 3), x -> " +
                  s"object_append($input, 'x', x)) FROM range(1)")
                  .head().getSeq[Row](0).map(_.getString(0))
                assert(ids.distinct.length == 3, s"$mode $input")
              }
            }
          }

          calls.reset()
          val rows = sql("SELECT transform(array(1, 2, 3), x -> " +
            "object_append(CASE WHEN counted() > 0 THEN object('a', x, 'b', x) END, 'c', 0)) " +
            "FROM range(5)").collect()
          assert(rows.toSeq == Seq.fill(5)(Row(Seq(1, 2, 3).map(x => Row(x, x, 0)))), mode)
          assert(calls.value == 15L, mode)

          // An aggregate function can be next to a nondeterministic input.
          checkAnswer(
            sql("SELECT object_append(object('a', counted(), 'm', max(id)), 'c', count(*)) " +
              "FROM range(5)"),
            Row(Row(1, 4, 5)))
        }
      }
    }
  }

  test("SPARK-62180: object_append evaluates a deterministic input once per lambda element") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      val calls = spark.sparkContext.longAccumulator("object_append_deterministic_calls")
      spark.udf.register("counted_x", (x: Int) => { calls.add(1); x })
      def isMarked(df: DataFrame): Boolean = df.queryExecution.optimizedPlan
        .exists(_.expressions.exists(_.exists(_.isInstanceOf[RowValueReadInPlace])))
      Seq("CODEGEN_ONLY" -> "true", "NO_CODEGEN" -> "false").foreach { case (mode, wholeStage) =>
        withSQLConf(
            SQLConf.CODEGEN_FACTORY_MODE.key -> mode,
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage) {
          Seq(
            "object('a', counted_x(x), 'b', x)",
            "CASE WHEN x > 0 THEN object('a', counted_x(x), 'b', x) END"
          ).foreach { input =>
            calls.reset()
            val rows = sql("SELECT transform(array(1, 2, 3), x -> " +
              s"object_append($input, 'c', 0)) FROM range(5)").collect()
            assert(rows.toSeq == Seq.fill(5)(Row(Seq(1, 2, 3).map(x => Row(x, x, 0)))), input)
            assert(calls.value == 15L, s"$mode $input")
          }

          // An input that reads no variable of the enclosing lambda is moved out of the lambda and
          // evaluated once per row. `CollapseProject` moves an OBJECT with a single expensive
          // attribute back, as it does a STRUCT, so that one can be evaluated once per element.
          def counted(array: String): String =
            s"counted_x(size(transform($array, y -> y + 1)))"
          val first = counted("array(CAST(id AS INT))")
          val second = counted("array(CAST(id AS INT), 1)")
          Seq(
            (s"object('a', $first, 'b', $second)", Row(1, 2, 0), 10L),
            (s"object('a', $first, 'b', 1)", Row(1, 1, 0), 15L)
          ).foreach { case (input, element, maxCalls) =>
            calls.reset()
            val once = sql("SELECT transform(array(1, 2, 3), x -> " +
              s"object_append($input, 'c', 0)) FROM range(5)")
            assert(!isMarked(once))
            assert(once.collect().toSeq == Seq.fill(5)(Row(Seq.fill(3)(element))), input)
            assert(calls.value <= maxCalls, s"$mode $input")
          }

          val columns = sql("SELECT object_append(object('a', id + 1, 'b', id), 'c', 0) " +
            "FROM range(3)")
          assert(!isMarked(columns))
          checkAnswer(columns, Seq(Row(Row(1, 0, 0)), Row(Row(2, 1, 0)), Row(Row(3, 2, 0))))
          val variable = sql(
            "SELECT transform(l, x -> object_append(x, 'c', 0)) " +
              "FROM (SELECT array(object('a', 1)) AS l)")
          assert(!isMarked(variable))
          checkAnswer(variable, Row(Seq(Row(1, 0))))
        }
      }
    }
  }

  test("SPARK-62180: object_append reads an OBJECT column whole") {
    withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        "spark.sql.catalog.testcat" -> classOf[InMemoryCatalog].getName) {
      for {
        nullable <- Seq(false, true)
        schemaPruning <- Seq("true", "false")
        serializerPruning <- Seq("true", "false")
      } {
        withSQLConf(
            SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> schemaPruning,
            SQLConf.SERIALIZER_NESTED_SCHEMA_PRUNING_ENABLED.key -> serializerPruning) {
          withTable("testcat.appended") {
            val objectType = SqlObjectType(Array(
              StructField("a", IntegerType, nullable = false),
              StructField("b", IntegerType, nullable = false)))
            // The in-memory table reads its first column as an INT key.
            val schema = new StructType().add("id", IntegerType).add("o", objectType, nullable)
            // A nullable column also has a NULL.
            val numRows = if (nullable) 4 else 3
            val dataset = spark.range(numRows).map { id =>
              val i = id.toInt
              Row(i, if (i == 3) null else Row(i, 10 * i))
            }(Encoders.row(schema))

            val table = spark.sessionState.catalogManager.catalog("testcat").asTableCatalog
              .createTable(
                Identifier.of(Array.empty, "appended"),
                new TableInfo.Builder()
                  .withColumns(CatalogV2Util.structTypeToV2Columns(schema)).build())
            val rows = new BufferedRows(Seq.empty, schema)
            (0 until numRows).foreach { i =>
              rows.withRow(InternalRow(i, if (i == 3) null else InternalRow(i, 10 * i)))
            }
            table.asInstanceOf[InMemoryBaseTable].withData(Array(rows))

            Seq[(String, (Int, Int) => Row, Boolean)](
              ("object_append(o, 'c', 5)", (a: Int, b: Int) => Row(a, b, 5), false),
              ("object_append(o, 'c', 5)", (a: Int, b: Int) => Row(a, b, 5), true),
              ("object_append(o, 'a', 7, true)", (a: Int, b: Int) => Row(7, b), false)
            ).foreach { case (call, result, withColumn) =>
              Seq(dataset.toDF(), spark.table("testcat.appended")).foreach { df =>
                withClue(s"$call, nullable=$nullable, schemaPruning=$schemaPruning, " +
                    s"serializerPruning=$serializerPruning: ") {
                  val expected = (0 until numRows).map { i =>
                    val value = if (i == 3) null else result(i, 10 * i)
                    val column = if (i == 3) null else Row(i, 10 * i)
                    if (withColumn) Row(value, column) else Row(value)
                  }
                  val columns = if (withColumn) Seq(call, "o") else Seq(call)
                  checkAnswer(df.selectExpr(columns: _*), expected)
                }
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-62180: an object_append update keeps the ANSI mode it is resolved with") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      withTable("t") {
        sql("CREATE TABLE t(s STRING) USING parquet")
        sql("INSERT INTO t VALUES ('abc')")
        val query = "SELECT object_append(object('a', 1), 'a', s, true) AS o FROM t"
        val legacy = withSQLConf(SQLConf.ANSI_ENABLED.key -> "false")(sql(query))
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
          checkAnswer(legacy, Row(Row(null)))
          // The self-join copies the resolved call.
          checkAnswer(legacy.crossJoin(legacy), Row(Row(null), Row(null)))
        }
        // An entry cached in one mode does not answer the query in the other one.
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "false")(sql(query).cache())
        try {
          withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
            val e = intercept[SparkNumberFormatException](sql(query).collect())
            assert(e.getCondition == "CAST_INVALID_INPUT")
          }
        } finally {
          spark.catalog.clearCache()
        }
      }
    }
  }

  test("SPARK-62180: an object_append update keeps the VARIANT cast setting it is resolved with") {
    val setting = SQLConf.LEGACY_VARIANT_CAST_ALLOW_NON_NULLABLE_TARGET.key
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      withTable("t") {
        sql("CREATE TABLE t(v VARIANT, s STRING) USING parquet")
        sql("INSERT INTO t SELECT parse_json('[1, null]'), '[1, null]'")
        Seq("v", "parse_json(s)").foreach { value =>
          val df = withSQLConf(setting -> "false") {
            sql(s"SELECT object_append(object('n', array(1)), 'n', $value, true) AS o FROM t")
          }
          withSQLConf(setting -> "true") {
            checkAnswer(df, Row(Row(Seq(1, null))))
            checkAnswer(df.crossJoin(df), Row(Row(Seq(1, null)), Row(Seq(1, null))))
          }
        }
      }
    }
  }

  test("SPARK-62180: an object_append update keeps the time zone it is resolved with") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      withTable("t") {
        sql("CREATE TABLE t(s STRING) USING parquet")
        sql("INSERT INTO t VALUES ('2020-01-01 00:00:00')")
        val df = withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
          sql("SELECT object_append(object('t', TIMESTAMP'2000-01-01 00:00:00'), 't', s, true) " +
            "AS o FROM t")
        }
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
          val expected = Row(
            java.sql.Timestamp.from(java.time.Instant.parse("2020-01-01T08:00:00Z")))
          checkAnswer(df, Row(expected))
          checkAnswer(df.crossJoin(df), Row(expected, expected))
        }
      }
    }
  }
}

object DataFrameFunctionsSuite {
  case class CodegenFallbackExpr(child: Expression) extends UnaryExpression with CodegenFallback {
    override def nullable: Boolean = child.nullable
    override def dataType: DataType = child.dataType
    override lazy val resolved = child.resolved
    override def eval(input: InternalRow): Any = child.eval(input)
    override protected def withNewChildInternal(newChild: Expression): CodegenFallbackExpr =
      copy(child = newChild)
  }
}
