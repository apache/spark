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

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Random

import org.apache.spark.SparkRuntimeException
import org.apache.spark.sql.catalyst.expressions.{CodegenObjectFactoryMode, ExpressionEvalHelper, Literal}
import org.apache.spark.sql.catalyst.expressions.variant.{VariantExplode, VariantExpressionEvalUtils, VariantGet}
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, DateTimeUtils, GenericArrayData}
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.errors.QueryExecutionErrors.toSQLId
import org.apache.spark.sql.execution.WholeStageCodegenExec
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.types.variant.VariantUtil._
import org.apache.spark.unsafe.types.{UTF8String, VariantVal}
import org.apache.spark.util.ArrayImplicits._

class VariantSuite extends SharedSparkSession with ExpressionEvalHelper {
  import testImplicits._

  test("SPARK-62609: UUID casts preserve the native VARIANT tag and all 128 bits") {
    val values = Seq(
      "00000000-0000-0000-0000-000000000000",
      "00112233-4455-6677-8899-aabbccddeeff",
      "ffffffff-ffff-ffff-ffff-ffffffffffff")
    for (ansi <- Seq("true", "false")) {
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true", SQLConf.ANSI_ENABLED.key -> ansi) {
        val ids = values.toDS().repartition(2).toDF("s")
        val variants = ids.selectExpr("CAST(CAST(s AS UUID) AS VARIANT) AS v")
        checkAnswer(
          variants.selectExpr("schema_of_variant(v)", "CAST(v AS UUID)", "CAST(v AS STRING)"),
          values.map(s => Row("UUID", java.util.UUID.fromString(s), s)))
        checkAnswer(
          sql("SELECT CAST(parse_json('\"00112233445566778899AABBCCDDEEFF\"') AS UUID)"),
          Row(java.util.UUID.fromString(values(1))))
        checkAnswer(sql("SELECT CAST(CAST(NULL AS UUID) AS VARIANT), " +
          "CAST(CAST(NULL AS VARIANT) AS UUID), CAST(parse_json('null') AS UUID)"),
          Row(null, null, null))
      }
    }
  }

  test("SPARK-62609: UUIDs in VARIANT arrays and objects") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val id = java.util.UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
      val df = sql(s"SELECT to_variant_object(named_struct('a', array(UUID '$id', NULL))) AS v")
      checkAnswer(df.select(variant_get($"v", "$.a[0]", "UUID"),
        try_variant_get($"v", "$.a[1]", "UUID")), Row(id, null))
      checkAnswer(df.selectExpr(
        "variant_get(v, '$.a[0]', 'UUID')",
        "schema_of_variant(variant_get(v, '$.a[0]'))",
        "CAST(variant_get(v, '$.a') AS ARRAY<UUID>)",
        "try_variant_get(v, '$.a[1]', 'UUID')"), Row(id, "UUID", Seq(id, null), null))
    }
  }

  test("SPARK-62609: invalid VARIANT to UUID conversions follow VARIANT error handling") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      for (value <- Seq("'\"bad\"'", "'1'", "'true'", "'[]'", "'{}'")) {
        val v = s"parse_json($value)"
        for (ansi <- Seq("true", "false")) {
          withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
            val err = intercept[SparkRuntimeException](sql(s"SELECT CAST($v AS UUID)").collect())
            assert(err.getCondition == "INVALID_VARIANT_CAST")
            checkAnswer(sql(s"SELECT TRY_CAST($v AS UUID), try_variant_get($v, '$$', 'UUID')"),
              Row(null, null))
          }
        }
      }
      checkAnswer(sql("SELECT TRY_CAST(CAST(X'00112233445566778899aabbccddeeff' " +
        "AS VARIANT) AS UUID)"), Row(null))
    }
  }

  test("SPARK-62609: extracting UUIDs from VARIANT with and without Parquet pushdown") {
    val id = java.util.UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.VARIANT_WRITE_SHREDDING_ENABLED.key -> "true",
        SQLConf.VARIANT_ALLOW_READING_SHREDDED.key -> "true",
        SQLConf.VARIANT_FORCE_SHREDDING_SCHEMA_FOR_TEST.key -> "u string") {
      withTempPath { path =>
        // The native UUID stays in the residual, while the string uses the shredded field.
        sql(s"""SELECT to_variant_object(named_struct('u', UUID '$id')) AS v
               |UNION ALL SELECT parse_json('{"u":"$id"}')
               |UNION ALL SELECT parse_json('{"u":"bad"}')""".stripMargin)
          .write.parquet(path.getCanonicalPath)
        for (pushDown <- Seq("true", "false")) {
          withSQLConf(SQLConf.PUSH_VARIANT_INTO_SCAN.key -> pushDown) {
            val df = spark.read.parquet(path.getCanonicalPath)
            checkAnswer(df.selectExpr("try_variant_get(v, '$.u', 'UUID')"),
              Seq(Row(id), Row(id), Row(null)))
            val error = intercept[Exception] {
              df.selectExpr("variant_get(v, '$.u', 'UUID')").collect()
            }
            // A cast pushed into the scan can be wrapped in a file read failure.
            assert(Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).exists {
              case e: SparkRuntimeException => e.getCondition == "INVALID_VARIANT_CAST"
              case _ => false
            }, error)
          }
        }
      }
    }
  }

  test("SPARK-62609: direct UUID casts from a Parquet VARIANT column") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTempPath { path =>
        val id = java.util.UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
        sql(s"""SELECT CAST(UUID '$id' AS VARIANT) AS v
               |UNION ALL SELECT CAST('$id' AS VARIANT)""".stripMargin)
          .write.parquet(path.getCanonicalPath)
        for (pushDown <- Seq("true", "false")) {
          withSQLConf(SQLConf.PUSH_VARIANT_INTO_SCAN.key -> pushDown) {
            val df = spark.read.parquet(path.getCanonicalPath)
            checkAnswer(df.selectExpr("CAST(v AS UUID)"), Seq(Row(id), Row(id)))
          }
        }
      }
    }
  }

  test("SPARK-62609: PIVOT rejects implicit VARIANT to UUID conversions in both analyzers") {
    for (singlePass <- Seq("true", "false")) {
      withSQLConf(
          SQLConf.UUID_TYPE_ENABLED.key -> "true",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
        val err = intercept[AnalysisException] {
          sql("""SELECT * FROM VALUES (CAST(NULL AS ARRAY<UUID>))
                |PIVOT (COUNT(1) FOR col1 IN (parse_json('["bad"]')))""".stripMargin)
        }
        assert(err.getCondition == "PIVOT_VALUE_DATA_TYPE_MISMATCH")
      }
    }
  }

  test("SPARK-62609: existing rows retain UUIDs in a VARIANT column default") {
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.USE_V1_SOURCE_LIST.key -> "parquet") {
      withTable("uuid_defaults") {
        val id = "00112233-4455-6677-8899-aabbccddeeff"
        sql("CREATE TABLE uuid_defaults (i INT) USING parquet")
        sql("INSERT INTO uuid_defaults VALUES (1)")
        sql(s"""ALTER TABLE uuid_defaults ADD COLUMNS (
               |  v VARIANT DEFAULT CAST(UUID '$id' AS VARIANT),
               |  obj VARIANT DEFAULT to_variant_object(named_struct(
               |    'ids', array(UUID '$id', NULL), 'label', 'abc')),
               |  s STRUCT<v: VARIANT> DEFAULT named_struct('v', CAST(UUID '$id' AS VARIANT))
               |)""".stripMargin)
        sql("INSERT INTO uuid_defaults (i) VALUES (2)")
        val json = s"""{"ids":["$id",null],"label":"abc"}"""
        for (vectorized <- Seq("true", "false"); enabled <- Seq("true", "false")) {
          withSQLConf(
              SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> vectorized,
              SQLConf.UUID_TYPE_ENABLED.key -> enabled) {
            val df = sql("SELECT schema_of_variant(v), CAST(v AS STRING), " +
              "schema_of_variant(variant_get(obj, '$.ids[0]')), " +
              "CAST(obj AS STRING), schema_of_variant(s.v), CAST(s.v AS STRING) " +
              "FROM uuid_defaults")
            checkAnswer(df, Seq.fill(2)(Row("UUID", id, "UUID", json, "UUID", id)))
            assert(spark.sessionState.conf.isUuidTypeEnabled == enabled.toBoolean)
          }
        }
        withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
          assert(sql("DESCRIBE TABLE uuid_defaults").collect().exists(_.getString(0) == "v"))
          sql("ALTER TABLE uuid_defaults SET TBLPROPERTIES ('description' = 'defaults')")
          assert(!spark.sessionState.conf.isUuidTypeEnabled)
          val e = intercept[AnalysisException](sql("INSERT INTO uuid_defaults (i) VALUES (3)"))
          assert(e.getCondition == "INVALID_DEFAULT_VALUE.UNRESOLVED_EXPRESSION", e)
          checkAnswer(sql("SELECT schema_of_variant(s.v) FROM uuid_defaults"),
            Seq.fill(2)(Row("UUID")))
        }
      }
    }
  }

  test("basic tests") {
    def verifyResult(df: DataFrame): Unit = {
      val result = df.collect()
        .map(_.get(0).asInstanceOf[VariantVal].toString)
        .sorted
        .toSeq
      val expected = (1 until 10).map(id => "1".repeat(id))
      assert(result == expected)
    }

    val query = spark.sql("select parse_json(repeat('1', id)) as v from range(1, 10)")
    verifyResult(query)

    // Write into and read from Parquet.
    withTempDir { dir =>
      val tempDir = new File(dir, "files").getCanonicalPath
      query.write.parquet(tempDir)
      verifyResult(spark.read.parquet(tempDir))
    }
  }

  test("basic try_parse_json alias") {
    val df = spark.createDataFrame(Seq(Row("""{ "a" : 1 }"""), Row("""{ a : 1 }""")).asJava,
      new StructType().add("json", StringType))
    val actual = df.select(to_json(try_parse_json(col("json")))).collect()

    assert(actual(0)(0) == """{"a":1}""")
    assert(actual(1)(0) == null)
  }

  test("basic parse_json alias") {
    val df = spark.createDataFrame(Seq(Row("""{ "a" : 1 }""")).asJava,
      new StructType().add("json", StringType))
    val actual = df.select(
      to_json(parse_json(col("json"))),
      to_json(parse_json(lit("""{"b": [{"c": "str2"}]}""")))).collect().head

    assert(actual.getString(0) == """{"a":1}""")
    assert(actual.getString(1) == """{"b":[{"c":"str2"}]}""")
  }

  test("expression alias") {
    val df = Seq("""{ "a" : 1 }""", """{ "b" : 2 }""").toDF("json")
    val v = parse_json(col("json"))

    def rows(results: Any*): Seq[Row] = results.map(Row(_))

    checkAnswer(df.select(is_variant_null(v)), rows(false, false))
    checkAnswer(df.select(schema_of_variant(v)), rows("OBJECT<a: BIGINT>", "OBJECT<b: BIGINT>"))
    checkAnswer(df.select(schema_of_variant_agg(v)), rows("OBJECT<a: BIGINT, b: BIGINT>"))

    checkAnswer(df.select(variant_get(v, "$.a", "int")), rows(1, null))
    checkAnswer(df.select(variant_get(v, "$.b", "int")), rows(null, 2))
    checkAnswer(df.select(variant_get(v, "$.a", "double")), rows(1.0, null))
    checkError(
      exception = intercept[SparkRuntimeException] {
        df.select(variant_get(v, "$.a", "binary")).collect()
      },
      condition = "INVALID_VARIANT_CAST",
      parameters = Map("value" -> "1", "dataType" -> "\"BINARY\"")
    )

    checkAnswer(df.select(try_variant_get(v, "$.a", "int")), rows(1, null))
    checkAnswer(df.select(try_variant_get(v, "$.b", "int")), rows(null, 2))
    checkAnswer(df.select(try_variant_get(v, "$.a", "double")), rows(1.0, null))
    checkAnswer(df.select(try_variant_get(v, "$.a", "binary")), rows(null, null))
  }

  test("variant colon paths with escapes") {
    val df = Seq("""{"a'b":1,"a\"b":2,"a\\b":3,"items":[{"a'b":4}]}""")
      .toDF("json").select(parse_json($"json").as("v"))
    withSQLConf(SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL.key -> "false") {
      checkAnswer(
        df.selectExpr("""v:['a\'b']::int""", """v:["a\"b"]::int""",
          """v:items[0]['a\'b']::int"""),
        Row(1, 2, 4))
      // Colon paths decode escapes independently of SQL string literal settings.
      Seq(false, true).foreach { escapedStringLiterals =>
        withSQLConf(SQLConf.ESCAPED_STRING_LITERALS.key -> escapedStringLiterals.toString) {
          checkAnswer(df.selectExpr("""v:['a\\b']::int"""), Row(3))
        }
      }
    }
  }

  test("variant colon path names with a bracket key '*'") {
    withTempView("star_v") {
      Seq("""{"a":{"*":[1]}}""").toDF("json").select(parse_json($"json").as("v"))
        .createOrReplaceTempView("star_v")
      withSQLConf(SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL.key -> "false") {
        assert(sql("SELECT v:a['*'], v:a['*'][0], v:['*'] FROM star_v").columns.toSeq ==
          Seq("*", "*", "*"))
        checkAnswer(sql("SELECT to_json(`*`) FROM (SELECT v:a['*'] FROM star_v)"), Row("[1]"))
      }
      // The legacy mode restores the names of the JSON path parser, which read `['*']` as a
      // wildcard.
      withSQLConf(SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL.key -> "true") {
        assert(sql("SELECT v:a['*'], v:a['*'][0] FROM star_v").columns.toSeq == Seq("a", "a"))
        checkAnswer(sql("SELECT to_json(a) FROM (SELECT v:a['*'] FROM star_v)"), Row("[1]"))
        checkAnswer(sql("SELECT a::int FROM (SELECT v:a['*'][0] FROM star_v)"), Row(1))
      }
    }
  }

  test("variant_get and colon paths with [*]") {
    withTempView("wildcard_v") {
      Seq(
        (1, """{"a":[{"b":1},{"c":2},{"b":3}]}""", "$.a[*].b"),
        (2, """{"a":[{"b":"x"},{"b":null}]}""", "$.a[*]"),
        (3, """{"a":5}""", "$.a[*]"),
        (4, """[[1,2],[3]]""", "$[*][*]"),
        (5, null, "$[*]")
      ).toDF("id", "json", "path").select($"id", parse_json($"json").as("v"), $"path")
        .createOrReplaceTempView("wildcard_v")
      Seq("CODEGEN_ONLY", "NO_CODEGEN").foreach { codegenMode =>
        withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> codegenMode) {
          val colon = sql(
            """SELECT to_json(v:a[*].b), v:a[*].b::string, v:a[*]['b']::array<string>,
              |  to_json(v:[*][*]), v:[*][0]::array<int>
              |FROM wildcard_v ORDER BY id""".stripMargin)
          assert(sql("SELECT v:a[*].b, v:a[*] FROM wildcard_v").columns.toSeq == Seq("b", "a"))
          checkAnswer(colon, Seq(
            Row("[1,3]", "[1,3]", Seq("1", "3"), null, null),
            Row("""["x",null]""", """["x",null]""", Seq("x", null), null, null),
            Row(null, null, null, null, null),
            Row(null, null, null, "[1,2,3]", Seq(1, 3)),
            Row(null, null, null, null, null)))
          checkAnswer(
            sql(
              """SELECT to_json(variant_get(v, '$.a[*].b')),
                |  try_variant_get(v, '$.a[*].b', 'array<int>'),
                |  try_variant_get(v, '$.a[*].b', 'int'),
                |  to_json(variant_get(v, path))
                |FROM wildcard_v ORDER BY id""".stripMargin),
            Seq(
              Row("[1,3]", Seq(1, 3), null, "[1,3]"),
              Row("""["x",null]""", Seq(null, null), null, """[{"b":"x"},{"b":null}]"""),
              Row(null, null, null, null),
              Row(null, null, null, "[1,2,3]"),
              Row(null, null, null, null)))
        }
      }
    }
  }

  test("variant colon paths retain the parse-time legacy mode") {
    for (legacy <- Seq(false, true); singlePass <- Seq(false, true)) {
      val plan = withSQLConf(
          SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL.key -> legacy.toString) {
        spark.sessionState.sqlParser.parsePlan(
          """SELECT v:['a\nb'], v:["a\nb"]
            |FROM (SELECT parse_json(r'{"a\nb":1,"a\\nb":2}') AS v)
            |""".stripMargin)
      }
      // Reuse the parsed plan with both the original setting and the opposite setting.
      Seq(false, true).foreach { analysisLegacy =>
        withSQLConf(
          SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL.key -> analysisLegacy.toString,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
          val result = classic.Dataset.ofRows(spark, plan)
          val name = if (legacy) """a\nb""" else "a\nb"
          assert(result.columns.toSeq == Seq(name, name))
          val expected = VariantExpressionEvalUtils.parseJson(
            UTF8String.fromString(if (legacy) "2" else "1"))
          // The single-pass analyzer does not support the RDD deserializer.
          QueryTest.checkAnswer(result, Seq(Row(expected, expected)), checkToRDD = false)
        }
      }
    }
  }

  test("non-literal variant_get") {
    def rows(results: Any*): Seq[Row] = results.map(Row(_))

    Seq("CODEGEN_ONLY", "NO_CODEGEN").foreach { codegenMode =>
      withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> codegenMode) {
        // The first three rows have valid paths while the final row has an invalid path
        val df = Seq(("""{"a" : 1}""", "$.a", 2), ("""{"b" : 2}""", "$", 1),
          ("""{"c" : 3}""", null, 1), (null, null, 1), (null, "$.a", 1),
          ("""{"d" : 3}""", "abc", 0)).toDF("json", "path", "valid")
        val v = parse_json(col("json"))
        val df1 = df.where($"valid" > 0).select(variant_get(v, col("path"), "string"))
        checkAnswer(df1, rows("1", """{"b":2}""", null, null, null))
        assert(df1.queryExecution.executedPlan.isInstanceOf[WholeStageCodegenExec] ==
          (codegenMode == "CODEGEN_ONLY"))
        // Invalid path
        val df2 = df.select(variant_get(v, col("path"), "string"))
        checkError(
          exception = intercept[SparkRuntimeException] { df2.collect() },
          condition = "INVALID_VARIANT_GET_PATH",
          parameters = Map("path" -> "abc", "functionName" -> toSQLId("variant_get")))
        assert(df2.queryExecution.executedPlan.isInstanceOf[WholeStageCodegenExec] ==
          (codegenMode == "CODEGEN_ONLY"))
        // Invalid cast
        val df3 = df.where($"valid" > 1).select(variant_get(v, col("path"), "binary"))
        checkError(
          exception = intercept[SparkRuntimeException] { df3.collect() },
          condition = "INVALID_VARIANT_CAST",
          parameters = Map("value" -> "1", "dataType" -> "\"BINARY\"")
        )
        assert(df3.queryExecution.executedPlan.isInstanceOf[WholeStageCodegenExec] ==
          (codegenMode == "CODEGEN_ONLY"))

        // try_variant_get
        val df4 = df.where($"valid" > 0).select(try_variant_get(v, col("path"), "string"))
        checkAnswer(df4, rows("1", """{"b":2}""", null, null, null))
        assert(df4.queryExecution.executedPlan.isInstanceOf[WholeStageCodegenExec] ==
          (codegenMode == "CODEGEN_ONLY"))
        // Invalid path
        val df5 = df.select(try_variant_get(v, col("path"), "string"))
        checkError(
          exception = intercept[SparkRuntimeException] { df5.collect() },
          condition = "INVALID_VARIANT_GET_PATH",
          parameters = Map("path" -> "abc", "functionName" -> toSQLId("try_variant_get")))
        assert(df5.queryExecution.executedPlan.isInstanceOf[WholeStageCodegenExec] ==
          (codegenMode == "CODEGEN_ONLY"))
        // Invalid cast
        val df6 = df.where($"valid" > 1).select(try_variant_get(v, col("path"), "binary"))
        checkAnswer(df6, rows(null))
        assert(df6.queryExecution.executedPlan.isInstanceOf[WholeStageCodegenExec] ==
          (codegenMode == "CODEGEN_ONLY"))

        // SQL API
        withTable("t") {
          df.withColumn("v", parse_json(col("json"))).write.saveAsTable("t")
          // variant_get
          checkAnswer(sql("select variant_get(v, path, 'string') from t where valid > 0"),
            rows("1", """{"b":2}""", null, null, null))
          checkError(
            exception = intercept[SparkRuntimeException] {
              sql("select variant_get(v, path, 'string') from t").collect()
            },
            condition = "INVALID_VARIANT_GET_PATH",
            parameters = Map("path" -> "abc", "functionName" -> toSQLId("variant_get")))
          checkError(
            exception = intercept[SparkRuntimeException] {
              sql("select variant_get(v, path, 'binary') from t where valid > 1").collect()
            },
            condition = "INVALID_VARIANT_CAST",
            parameters = Map("value" -> "1", "dataType" -> "\"BINARY\"")
          )
          // try_variant_get
          checkAnswer(sql("select try_variant_get(v, path, 'string') from t where valid > 0"),
            rows("1", """{"b":2}""", null, null, null))
          checkError(
            exception = intercept[SparkRuntimeException] {
              sql("select try_variant_get(v, path, 'string') from t").collect()
            },
            condition = "INVALID_VARIANT_GET_PATH",
            parameters = Map("path" -> "abc", "functionName" -> toSQLId("try_variant_get")))
          checkAnswer(sql("select try_variant_get(v, path, 'binary') from t where valid > 1"),
            rows(null))
        }
      }
    }
  }

  test("variant_delete with literal paths") {
    def rows(results: Any*): Seq[Row] = results.map(Row(_))

    checkAnswer(
      sql("SELECT to_json(variant_delete(parse_json('{\"a\": 1, \"b\": 2, \"c\": 3}'), " +
        "'$.a', '$.missing', '$.c'))"),
      rows("""{"b":2}"""))

    checkAnswer(
      sql("SELECT to_json(variant_delete(parse_json('{\"a\": 1, \"b\": 2}'), NULL, '$.a'))"),
      rows("""{"b":2}"""))

    checkAnswer(
      sql("SELECT to_json(variant_delete(parse_json('[1, 2, 3]'), '$[1]'))"),
      rows("[1,3]"))

    Seq(false, true).foreach { legacy =>
      withSQLConf(SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL.key -> legacy.toString) {
        val input = Seq("""{"a\nb":1,"a\\nb":2}""").toDF("json")
        checkAnswer(
          input.selectExpr("""to_json(variant_delete(parse_json(json), r"$['a\nb']"))"""),
          rows(if (legacy) """{"a\nb":1}""" else """{"a\\nb":2}"""))
      }
    }

    checkAnswer(
      sql("SELECT to_json(variant_delete(CAST(NULL AS VARIANT), '$.a'))"),
      rows(null))

    checkError(
      exception = intercept[SparkRuntimeException] {
        sql("SELECT variant_delete(parse_json('{\"a\": 1}'), '$')").collect()
      },
      condition = "INVALID_VARIANT_PATH",
      parameters = Map("path" -> "$", "functionName" -> toSQLId("variant_delete")))

    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT variant_delete(parse_json('{}'))").collect()
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> toSQLId("variant_delete"),
        "expectedNum" -> "> 1",
        "actualNum" -> "1",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot))
  }

  test("non-literal variant_delete") {
    def rows(results: Any*): Seq[Row] = results.map(Row(_))
    val df = Seq(
      ("""{"a": 1, "b": 2}""", "$.a", null, 2),
      ("""{"a": 1, "b": 2, "c": 3}""", "$.a", "$.c", 2),
      ("""{"a": 1}""", "$.missing", null, 2),
      ("""{"a": 1, "b": 2}""", null, null, 2),
      (null, "$.a", null, 2),
      ("""{"a": 1}""", "$", null, 1),
      ("""{"a": 1}""", "abc", null, 0)).toDF("json", "path", "path2", "valid")
    val v = parse_json(col("json"))
    val df1 = df.where($"valid" === 2).select(
      to_json(variant_delete(v, col("path"), col("path2"))))
    checkAnswer(
      df1,
      rows("""{"b":2}""", """{"b":2}""", """{"a":1}""", """{"a":1,"b":2}""", null))

    val dfInvalidRoot = df.where($"valid" === 1).select(
      to_json(variant_delete(v, col("path"))))
    checkError(
      exception = intercept[SparkRuntimeException] { dfInvalidRoot.collect() },
      condition = "INVALID_VARIANT_PATH",
      parameters = Map("path" -> "$", "functionName" -> toSQLId("variant_delete")))

    val df2 = df.where($"valid" === 0).select(to_json(variant_delete(v, col("path"))))
    checkError(
      exception = intercept[SparkRuntimeException] { df2.collect() },
      condition = "INVALID_VARIANT_PATH",
      parameters = Map("path" -> "abc", "functionName" -> toSQLId("variant_delete")))

    withTable("t") {
      df.withColumn("v", parse_json(col("json"))).write.saveAsTable("t")
      checkAnswer(
        sql("select to_json(variant_delete(v, path, path2)) from t where valid = 2"),
        rows("""{"b":2}""", """{"b":2}""", """{"a":1}""", """{"a":1,"b":2}""", null))
      checkError(
        exception = intercept[SparkRuntimeException] {
          sql("select to_json(variant_delete(v, path)) from t where valid = 0").collect()
        },
        condition = "INVALID_VARIANT_PATH",
        parameters = Map("path" -> "abc", "functionName" -> toSQLId("variant_delete")))
    }
  }

  test("variant_delete mixed literal and dynamic paths") {
    def rows(results: Any*): Seq[Row] = results.map(Row(_))
    Seq("CODEGEN_ONLY", "NO_CODEGEN").foreach { codegenMode =>
      withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> codegenMode) {
        val df = Seq(
          ("""{"a": 1, "b": 2, "c": 3}""", "$.c"),
          ("""{"a": 1, "b": 2}""", "$.b"),
          (null, "$.a")
        ).toDF("json", "path")
        val v = parse_json(col("json"))
        val out = df.select(to_json(variant_delete(v, lit("$.a"), col("path"))).alias("r"))
        checkAnswer(out, rows("""{"b":2}""", "{}", null))
      }
    }
  }

  test("variant_insert with literal arguments") {
    def rows(results: Any*): Seq[Row] = results.map(Row(_))

    checkAnswer(
      sql("SELECT to_json(variant_insert(parse_json('{\"a\": 1}'), '$.b', 2))"),
      rows("""{"a":1,"b":2}"""))

    checkAnswer(
      sql("SELECT to_json(variant_insert(parse_json('[\"a\",\"b\",\"c\"]'), '$[1]', 'z'))"),
      rows("""["a","z","b","c"]"""))

    checkAnswer(
      sql("SELECT to_json(variant_insert(parse_json('{}'), '$.a', parse_json('{\"x\":1}')))"),
      rows("""{"a":{"x":1}}"""))

    checkAnswer(
      sql("SELECT to_json(variant_insert(parse_json('{}'), '$.a', parse_json('null')))"),
      rows("""{"a":null}"""))

    checkAnswer(
      sql("SELECT to_json(variant_insert(CAST(NULL AS VARIANT), '$.a', 1))"),
      rows(null))

    checkAnswer(
      sql("SELECT to_json(variant_insert(parse_json('{\"a\": 1}'), '$.b', NULL))"),
      rows(null))

    checkAnswer(
      sql("SELECT to_json(variant_insert(parse_json('{\"a\": 1}'), NULL, 1))"),
      rows(null))

    checkError(
      exception = intercept[SparkRuntimeException] {
        sql("SELECT variant_insert(parse_json('{\"a\": 1}'), '$.a', 2)").collect()
      },
      condition = "VARIANT_DUPLICATE_KEY",
      parameters = Map("key" -> "a"))

    checkError(
      exception = intercept[SparkRuntimeException] {
        sql("SELECT variant_insert(parse_json('{\"a\": 1}'), '$.a.b', 2)").collect()
      },
      condition = "VARIANT_PATH_TYPE_MISMATCH",
      parameters = Map(
        "path" -> "$.a.b", "failedAt" -> "$.a", "functionName" -> toSQLId("variant_insert")))

    checkError(
      exception = intercept[SparkRuntimeException] {
        sql("SELECT variant_insert(parse_json('{}'), '$', 1)").collect()
      },
      condition = "INVALID_VARIANT_PATH",
      parameters = Map("path" -> "$", "functionName" -> toSQLId("variant_insert")))

    // A raw struct/map value is not castable to variant and is rejected at analysis.
    assert(intercept[AnalysisException] {
      sql("SELECT variant_insert(parse_json('{}'), '$.a', named_struct('x', 1))")
    }.getCondition == "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION")
  }

  test("variant_insert with dynamic arguments") {
    def rows(results: Any*): Seq[Row] = results.map(Row(_))
    Seq("CODEGEN_ONLY", "NO_CODEGEN").foreach { codegenMode =>
      withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> codegenMode) {
        val df = Seq(
          ("""{"a": 1}""", "$.b", 2),
          ("""["a","b"]""", "$[0]", 9),
          (null, "$.b", 2)
        ).toDF("json", "path", "val")
        val v = parse_json(col("json"))
        val out = df.select(to_json(variant_insert(v, col("path"), col("val"))).alias("r"))
        checkAnswer(out, rows("""{"a":1,"b":2}""", """[9,"a","b"]""", null))

        // A foldable literal path combined with a dynamic value.
        val objDf = Seq(
          ("""{"a": 1}""", 2),
          ("""{"x": 5}""", 9),
          (null, 2)
        ).toDF("json", "val")
        val objV = parse_json(objDf("json"))
        val out2 = objDf.select(to_json(variant_insert(objV, lit("$.z"), col("val"))).alias("r"))
        checkAnswer(out2, rows("""{"a":1,"z":2}""", """{"x":5,"z":9}""", null))

        // String-path overload of the DataFrame API.
        val out3 = objDf.select(to_json(variant_insert(objV, "$.z", col("val"))).alias("r"))
        checkAnswer(out3, rows("""{"a":1,"z":2}""", """{"x":5,"z":9}""", null))
      }
    }
  }

  test("try_variant_insert with literal arguments") {
    def rows(results: Any*): Seq[Row] = results.map(Row(_))

    checkAnswer(
      sql("SELECT to_json(try_variant_insert(parse_json('{\"a\": 1}'), '$.b', 2))"),
      rows("""{"a":1,"b":2}"""))

    checkAnswer(
      sql("SELECT to_json(try_variant_insert(parse_json('{\"a\": 1}'), '$.a', 2))"),
      rows(null))
    checkAnswer(
      sql("SELECT to_json(try_variant_insert(parse_json('{\"a\": 1}'), '$.a.b', 2))"),
      rows(null))

    checkAnswer(
      sql("SELECT to_json(try_variant_insert(parse_json('{\"a\": 1}'), '$[0]', 2))"),
      rows(null))
    checkAnswer(
      sql("SELECT to_json(try_variant_insert(parse_json('{\"a\": 5}'), '$.a[0]', 2))"),
      rows(null))

    checkAnswer(
      sql("SELECT to_json(try_variant_insert(parse_json('{\"a\": 1}'), '$.b', NULL))"),
      rows(null))

    checkError(
      exception = intercept[SparkRuntimeException] {
        sql("SELECT try_variant_insert(parse_json('{}'), '$', 1)").collect()
      },
      condition = "INVALID_VARIANT_PATH",
      parameters = Map("path" -> "$", "functionName" -> toSQLId("try_variant_insert")))
  }

  test("try_variant_insert with dynamic arguments") {
    def rows(results: Any*): Seq[Row] = results.map(Row(_))
    Seq("CODEGEN_ONLY", "NO_CODEGEN").foreach { codegenMode =>
      withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> codegenMode) {
        val df = Seq(
          ("""{"a": 1}""", "$.b"),
          ("""{"a": 1}""", "$.a"),
          ("""{"a": 1}""", "$.a.b"),
          (null, "$.b")
        ).toDF("json", "path")
        val v = parse_json(col("json"))
        val out = df.select(to_json(try_variant_insert(v, col("path"), lit(2))).alias("r"))
        checkAnswer(out, rows("""{"a":1,"b":2}""", null, null, null))

        val out2 = df.select(to_json(try_variant_insert(v, "$.b", lit(2))).alias("r"))
        checkAnswer(
          out2,
          rows("""{"a":1,"b":2}""", """{"a":1,"b":2}""", """{"a":1,"b":2}""", null))
      }
    }
  }

  test("variant_set with literal arguments") {
    def rows(results: Any*): Seq[Row] = results.map(Row(_))

    // A basic invocation, exercising the SQL parse/registration path end to end.
    checkAnswer(
      sql("SELECT to_json(variant_set(parse_json('{\"a\": 1}'), '$.a', 2))"),
      rows("""{"a":2}"""))

    // The optional create_if_missing arg, positionally and via named-argument syntax.
    checkAnswer(
      sql("SELECT to_json(variant_set(parse_json('{\"a\": 1}'), '$.b', 2, false))"),
      rows("""{"a":1}"""))
    checkAnswer(
      sql("SELECT to_json(variant_set(parse_json('{\"a\": 1}'), '$.a', 2, " +
        "create_if_missing => false))"),
      rows("""{"a":2}"""))

    // NULL-intolerant.
    checkAnswer(
      sql("SELECT to_json(variant_set(CAST(NULL AS VARIANT), '$.a', 1))"),
      rows(null))
    checkAnswer(
      sql("SELECT to_json(variant_set(parse_json('{\"a\": 1}'), '$.b', NULL))"),
      rows(null))
    checkAnswer(
      sql("SELECT to_json(variant_set(parse_json('{\"a\": 1}'), NULL, 1))"),
      rows(null))

    checkError(
      exception = intercept[SparkRuntimeException] {
        sql("SELECT variant_set(parse_json('{\"a\": 1}'), '$.a.b', 2)").collect()
      },
      condition = "VARIANT_PATH_TYPE_MISMATCH",
      parameters = Map(
        "path" -> "$.a.b", "failedAt" -> "$.a", "functionName" -> toSQLId("variant_set")))

    checkError(
      exception = intercept[SparkRuntimeException] {
        sql("SELECT variant_set(parse_json('{}'), '$', 1)").collect()
      },
      condition = "INVALID_VARIANT_PATH",
      parameters = Map("path" -> "$", "functionName" -> toSQLId("variant_set")))

    // A raw struct/map value is not castable to variant and is rejected at analysis.
    assert(intercept[AnalysisException] {
      sql("SELECT variant_set(parse_json('{}'), '$.a', named_struct('x', 1))")
    }.getCondition == "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION")

    // A non-constant create_if_missing is rejected at analysis.
    assert(intercept[AnalysisException] {
      sql("SELECT variant_set(parse_json('{\"a\": 1}'), '$.a', 2, c) FROM VALUES (true) AS t(c)")
    }.getCondition == "DATATYPE_MISMATCH.NON_FOLDABLE_INPUT")
  }

  test("variant_set with dynamic arguments") {
    def rows(results: Any*): Seq[Row] = results.map(Row(_))
    Seq("CODEGEN_ONLY", "NO_CODEGEN").foreach { codegenMode =>
      withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> codegenMode) {
        val df = Seq(
          ("""{"a": 1}""", "$.a", 2),
          ("""["a","b"]""", "$[0]", 9),
          (null, "$.a", 2),
          ("""{"a": 1}""", "$.b", 2)
        ).toDF("json", "path", "val")
        val v = parse_json(col("json"))
        // Default create_if_missing = true: the last row's missing `$.b` target is created.
        checkAnswer(
          df.select(to_json(variant_set(v, col("path"), col("val"))).alias("r")),
          rows("""{"a":2}""", """[9,"b"]""", null, """{"a":1,"b":2}"""))
        // create_if_missing = false (Column-path overload): only the last row differs.
        checkAnswer(
          df.select(to_json(variant_set(v, col("path"), col("val"), false)).alias("r")),
          rows("""{"a":2}""", """[9,"b"]""", null, """{"a":1}"""))

        // String-path overloads, with and without the boolean flag.
        val objDf = Seq(("""{"a": 1}""", 2), (null, 2)).toDF("json", "val")
        val objV = parse_json(objDf("json"))
        checkAnswer(
          objDf.select(to_json(variant_set(objV, "$.a", col("val"))).alias("r")),
          rows("""{"a":2}""", null))
        checkAnswer(
          objDf.select(to_json(variant_set(objV, "$.b", col("val"), false)).alias("r")),
          rows("""{"a":1}""", null))
      }
    }
  }

  test("try_variant_set with literal arguments") {
    def rows(results: Any*): Seq[Row] = results.map(Row(_))

    checkAnswer(
      sql("SELECT to_json(try_variant_set(parse_json('{\"a\": 1}'), '$.a', 2))"),
      rows("""{"a":2}"""))
    checkAnswer(
      sql("SELECT to_json(try_variant_set(parse_json('{\"a\": 1}'), '$.b', 2, false))"),
      rows("""{"a":1}"""))

    checkAnswer(
      sql("SELECT to_json(try_variant_set(parse_json('{\"a\": 1}'), '$.a.b', 2))"),
      rows(null))

    checkAnswer(
      sql("SELECT to_json(try_variant_set(CAST(NULL AS VARIANT), '$.a', 1))"),
      rows(null))

    // A malformed path is still raised.
    checkError(
      exception = intercept[SparkRuntimeException] {
        sql("SELECT try_variant_set(parse_json('{}'), '$', 1)").collect()
      },
      condition = "INVALID_VARIANT_PATH",
      parameters = Map("path" -> "$", "functionName" -> toSQLId("try_variant_set")))
  }

  test("try_variant_set with dynamic arguments") {
    def rows(results: Any*): Seq[Row] = results.map(Row(_))
    Seq("CODEGEN_ONLY", "NO_CODEGEN").foreach { codegenMode =>
      withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> codegenMode) {
        val df = Seq(
          ("""{"a": 1}""", "$.a", 2),
          ("""{"a": 1}""", "$.a.b", 9),
          (null, "$.a", 2)
        ).toDF("json", "path", "val")
        val v = parse_json(col("json"))

        checkAnswer(
          df.select(to_json(try_variant_set(v, col("path"), col("val"))).alias("r")),
          rows("""{"a":2}""", null, null))

        checkAnswer(
          df.select(to_json(try_variant_set(v, "$.b", col("val"), false)).alias("r")),
          rows("""{"a":1}""", """{"a":1}""", null))
      }
    }
  }

  test("variant_array_append with literal arguments") {
    def rows(results: Any*): Seq[Row] = results.map(Row(_))

    // A basic invocation, exercising the SQL parse/registration path end to end.
    checkAnswer(
      sql("SELECT to_json(variant_array_append(parse_json('{\"a\": [1, 2]}'), '$.a', 3))"),
      rows("""{"a":[1,2,3]}"""))
    // The root `$` targets the whole variant.
    checkAnswer(
      sql("SELECT to_json(variant_array_append(parse_json('[1, 2]'), '$', 3))"),
      rows("[1,2,3]"))

    // NULL-intolerant.
    checkAnswer(
      sql("SELECT to_json(variant_array_append(parse_json('[1]'), '$', NULL))"),
      rows(null))

    checkError(
      exception = intercept[SparkRuntimeException] {
        sql("SELECT variant_array_append(parse_json('{\"a\": 1}'), '$.a', 2)").collect()
      },
      condition = "VARIANT_PATH_TYPE_MISMATCH",
      parameters = Map(
        "path" -> "$.a", "failedAt" -> "$.a", "functionName" -> toSQLId("variant_array_append")))
    checkError(
      exception = intercept[SparkRuntimeException] {
        sql("SELECT variant_array_append(parse_json('[]'), 'bad', 1)").collect()
      },
      condition = "INVALID_VARIANT_PATH",
      parameters = Map("path" -> "bad", "functionName" -> toSQLId("variant_array_append")))

    // A raw struct/map value is not castable to variant and is rejected at analysis.
    assert(intercept[AnalysisException] {
      sql("SELECT variant_array_append(parse_json('[]'), '$', named_struct('x', 1))")
    }.getCondition == "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION")
  }

  test("variant_array_append with dynamic arguments") {
    def rows(results: Any*): Seq[Row] = results.map(Row(_))
    Seq("CODEGEN_ONLY", "NO_CODEGEN").foreach { codegenMode =>
      withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> codegenMode) {
        val df = Seq(
          ("""{"a": [1, 2]}""", "$.a", 3),
          ("""[1, 2]""", "$", 9),
          (null, "$", 2)
        ).toDF("json", "path", "val")
        val v = parse_json(col("json"))
        val out = df.select(to_json(variant_array_append(v, col("path"), col("val"))).alias("r"))
        checkAnswer(out, rows("""{"a":[1,2,3]}""", "[1,2,9]", null))

        // String-path overload of the DataFrame API (root array).
        val arrDf = Seq(("[1, 2]", 3), (null, 3)).toDF("json", "val")
        val arrV = parse_json(arrDf("json"))
        checkAnswer(
          arrDf.select(to_json(variant_array_append(arrV, "$", col("val"))).alias("r")),
          rows("[1,2,3]", null))
      }
    }
  }

  test("try_variant_array_append with literal arguments") {
    def rows(results: Any*): Seq[Row] = results.map(Row(_))

    checkAnswer(
      sql("SELECT to_json(try_variant_array_append(parse_json('{\"a\": [1, 2]}'), '$.a', 3))"),
      rows("""{"a":[1,2,3]}"""))
    checkAnswer(
      sql("SELECT to_json(try_variant_array_append(parse_json('[1, 2]'), '$', 3))"),
      rows("[1,2,3]"))

    checkAnswer(
      sql("SELECT to_json(try_variant_array_append(parse_json('{\"a\": 1}'), '$.a', 2))"),
      rows(null))

    checkAnswer(
      sql("SELECT to_json(try_variant_array_append(parse_json('[1]'), '$', NULL))"),
      rows(null))

    checkError(
      exception = intercept[SparkRuntimeException] {
        sql("SELECT try_variant_array_append(parse_json('[]'), 'bad', 1)").collect()
      },
      condition = "INVALID_VARIANT_PATH",
      parameters = Map("path" -> "bad", "functionName" -> toSQLId("try_variant_array_append")))
  }

  test("try_variant_array_append with dynamic arguments") {
    def rows(results: Any*): Seq[Row] = results.map(Row(_))
    Seq("CODEGEN_ONLY", "NO_CODEGEN").foreach { codegenMode =>
      withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> codegenMode) {
        val df = Seq(
          ("""{"a": [1, 2]}""", "$.a", 3),
          ("""{"a": 1}""", "$.a", 9),
          (null, "$", 2)
        ).toDF("json", "path", "val")
        val v = parse_json(col("json"))

        checkAnswer(
          df.select(to_json(try_variant_array_append(v, col("path"), col("val"))).alias("r")),
          rows("""{"a":[1,2,3]}""", null, null))

        val arrDf = Seq(("[1, 2]", 3), (null, 3)).toDF("json", "val")
        val arrV = parse_json(arrDf("json"))
        checkAnswer(
          arrDf.select(to_json(try_variant_array_append(arrV, "$", col("val"))).alias("r")),
          rows("[1,2,3]", null))
      }
    }
  }

  test("variant_strip_nulls with literal arguments") {
    def rows(results: Any*): Seq[Row] = results.map(Row(_))

    checkAnswer(
      sql("SELECT to_json(variant_strip_nulls(parse_json('{\"a\": 1, \"b\": null, \"c\": 3}')))"),
      rows("""{"a":1,"c":3}"""))

    checkAnswer(
      sql("SELECT to_json(variant_strip_nulls(parse_json('[1, null, 3]')))"),
      rows("[1,3]"))

    checkAnswer(
      sql("SELECT to_json(variant_strip_nulls(parse_json(" +
        "'{\"a\": [null, 3, {\"b\": null, \"c\": [null, 1]}], \"d\": null, " +
        "\"e\": {\"f\": null, \"g\": 2}}')))"),
      rows("""{"a":[3,{"c":[1]}],"e":{"g":2}}"""))

    checkAnswer(
      sql("SELECT to_json(variant_strip_nulls(parse_json(" +
        "'{\"a\": 100000, \"b\": null, \"c\": 10000000000, \"d\": \"hello world\"}')))"),
      rows("""{"a":100000,"c":10000000000,"d":"hello world"}"""))

    checkAnswer(
      sql("SELECT to_json(variant_strip_nulls(parse_json('{\"a\": [1, null], \"b\": null}'), " +
        "include_arrays => false))"),
      rows("""{"a":[1,null]}"""))

    // include_arrays = false keeps array null elements but still strips null fields of objects.
    checkAnswer(
      sql("SELECT to_json(variant_strip_nulls(" +
        "parse_json('[{\"a\": 1, \"b\": null}, null, {\"c\": null, \"d\": 4}]'), false))"),
      rows("""[{"a":1},null,{"d":4}]"""))

    // Empty containers are preserved.
    checkAnswer(
      sql("SELECT to_json(variant_strip_nulls(parse_json('{\"a\": null}')))"),
      rows("{}"))

    checkAnswer(
      sql("SELECT to_json(variant_strip_nulls(parse_json('[null, null]')))"),
      rows("[]"))

    // Top-level variant null is unchanged.
    checkAnswer(
      sql("SELECT to_json(variant_strip_nulls(parse_json('null')))"),
      rows("null"))

    checkAnswer(
      sql("SELECT to_json(variant_strip_nulls(CAST(NULL AS VARIANT)))"),
      rows(null))

    assert(intercept[AnalysisException] {
      sql("SELECT variant_strip_nulls(parse_json('{\"a\": null}'), c) FROM VALUES (true) AS t(c)")
    }.getCondition == "DATATYPE_MISMATCH.NON_FOLDABLE_INPUT")
  }

  test("variant_strip_nulls with dynamic arguments") {
    def rows(results: Any*): Seq[Row] = results.map(Row(_))
    val df = Seq(
      """{"a": [1, null], "b": null}""",
      """{"x": null, "y": 2}""",
      null
    ).toDF("json")
    val v = parse_json(col("json"))

    // Single-argument overload defaults include_arrays to true.
    checkAnswer(
      df.select(to_json(variant_strip_nulls(v)).alias("r")),
      rows("""{"a":[1]}""", """{"y":2}""", null))

    // Boolean overload with include_arrays = false preserves array null elements.
    checkAnswer(
      df.select(to_json(variant_strip_nulls(v, false)).alias("r")),
      rows("""{"a":[1,null]}""", """{"y":2}""", null))
  }

  test("variant_pick with literal paths") {
    def rows(results: Any*): Seq[Row] = results.map(Row(_))

    // SQL parse/registration path end to end, including array compaction and the root identity.
    checkAnswer(
      sql("SELECT to_json(variant_pick(parse_json('{\"a\": 1, \"b\": 2, \"c\": 3}'), " +
        "'$.a', '$.c'))"),
      rows("""{"a":1,"c":3}"""))
    checkAnswer(
      sql("SELECT to_json(variant_pick(parse_json('[10, 20, 30, 40]'), '$[2]', '$[0]'))"),
      rows("[10,30]"))
    checkAnswer(
      sql("SELECT to_json(variant_pick(parse_json('{\"a\": 1}'), '$'))"),
      rows("""{"a":1}"""))

    Seq(false, true).foreach { legacy =>
      withSQLConf(SQLConf.LEGACY_VARIANT_PATH_BACKSLASH_AS_LITERAL.key -> legacy.toString) {
        val input = Seq("""{"a\nb":1,"a\\nb":2}""").toDF("json")
        checkAnswer(
          input.selectExpr("""to_json(variant_pick(parse_json(json), r"$['a\nb']"))"""),
          rows(if (legacy) """{"a\\nb":2}""" else """{"a\nb":1}"""))
      }
    }

    // The String* DataFrame-API overload compiles each path to a literal.
    val df = Seq("""{"a": 1, "b": 2, "c": 3}""").toDF("json")
    checkAnswer(
      df.select(to_json(variant_pick(parse_json(col("json")), "$.a", "$.c")).alias("r")),
      rows("""{"a":1,"c":3}"""))

    // A NULL path is skipped; a fully-missing projection yields an empty container.
    checkAnswer(
      sql("SELECT to_json(variant_pick(parse_json('{\"a\": 1, \"b\": 2}'), NULL, '$.a'))"),
      rows("""{"a":1}"""))
    checkAnswer(
      sql("SELECT to_json(variant_pick(parse_json('{\"a\": 1}'), '$.missing'))"),
      rows("{}"))
    checkAnswer(
      sql("SELECT to_json(variant_pick(CAST(NULL AS VARIANT), '$.a'))"),
      rows(null))

    // A malformed path is rejected.
    checkError(
      exception = intercept[SparkRuntimeException] {
        sql("SELECT variant_pick(parse_json('{\"a\": 1}'), 'garbage')").collect()
      },
      condition = "INVALID_VARIANT_PATH",
      parameters = Map("path" -> "garbage", "functionName" -> toSQLId("variant_pick")))

    // At least one path argument is required.
    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT variant_pick(parse_json('{}'))").collect()
      },
      condition = "WRONG_NUM_ARGS.WITHOUT_SUGGESTION",
      sqlState = "42605",
      parameters = Map(
        "functionName" -> toSQLId("variant_pick"),
        "expectedNum" -> "> 1",
        "actualNum" -> "1",
        "docroot" -> QueryCompilationErrors.sqlFunctionsDocumentationRoot))
  }

  test("variant_delete and variant_pick paths with [*]") {
    Seq("CODEGEN_ONLY", "NO_CODEGEN").foreach { codegenMode =>
      withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> codegenMode) {
        val df = Seq(
          ("""{"a":[{"x":1,"y":2},{"x":3}],"b":4}""", "$.a[*].y"),
          ("""{"a":[1,2]}""", "$.a[*]"),
          ("""{"a":5}""", "$.a[*].y"),
          (null, "$.a[*]")
        ).toDF("json", "path")
        val v = parse_json(col("json"))
        // Literal paths.
        checkAnswer(
          df.select(
            to_json(variant_delete(v, "$.a[*].y")),
            to_json(variant_delete(v, "$.a[*]", "$.b")),
            to_json(variant_pick(v, "$.a[*].y")),
            to_json(variant_pick(v, "$.a[*]", "$.b"))),
          Seq(
            Row("""{"a":[{"x":1},{"x":3}],"b":4}""", """{"a":[]}""",
              """{"a":[{"y":2}]}""", """{"a":[{"x":1,"y":2},{"x":3}],"b":4}"""),
            Row("""{"a":[1,2]}""", """{"a":[]}""", "{}", """{"a":[1,2]}"""),
            Row("""{"a":5}""", """{"a":5}""", "{}", "{}"),
            Row(null, null, null, null)))
        // Non-literal paths.
        checkAnswer(
          df.select(
            to_json(variant_delete(v, col("path"))), to_json(variant_pick(v, col("path")))),
          Seq(
            Row("""{"a":[{"x":1},{"x":3}],"b":4}""", """{"a":[{"y":2}]}"""),
            Row("""{"a":[]}""", """{"a":[1,2]}"""),
            Row("""{"a":5}""", "{}"),
            Row(null, null)))
      }
    }
  }

  test("variant_pick with dynamic paths") {
    def rows(results: Any*): Seq[Row] = results.map(Row(_))
    Seq("CODEGEN_ONLY", "NO_CODEGEN").foreach { codegenMode =>
      withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> codegenMode) {
        val df = Seq(
          ("""{"a": 1, "b": 2, "c": 3}""", "$.c", "$.a"),
          ("""{"a": 1, "b": 2}""", "$.b", "$.b"),
          (null, "$.a", "$.a")
        ).toDF("json", "p1", "p2")
        val v = parse_json(col("json"))
        // Dynamic (non-foldable) column paths, collected per row; row 2 has a duplicate path.
        val out = df.select(to_json(variant_pick(v, col("p1"), col("p2"))).alias("r"))
        checkAnswer(out, rows("""{"a":1,"c":3}""", """{"b":2}""", null))
      }
    }
  }

  test("variant_pick with a mix of literal and non-literal paths") {
    def rows(results: Any*): Seq[Row] = results.map(Row(_))
    Seq("CODEGEN_ONLY", "NO_CODEGEN").foreach { codegenMode =>
      withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> codegenMode) {
        val df = Seq(
          ("""{"a": 1, "b": 2, "c": 3}""", "$.b", "$.c"),
          ("""{"a": 1, "b": 2, "c": 3}""", "$.b", null)
        ).toDF("json", "p1", "p2")
        val v = parse_json(col("json"))
        // One literal path followed by two dynamic column paths; the second is NULL in row 2.
        checkAnswer(
          df.select(to_json(variant_pick(v, lit("$.a"), col("p1"), col("p2"))).alias("r")),
          rows("""{"a":1,"b":2,"c":3}""", """{"a":1,"b":2}"""))
        // A dynamic column path followed by two literal paths; the dynamic is NULL in row 2.
        checkAnswer(
          df.select(to_json(variant_pick(v, col("p2"), lit("$.a"), lit("$.b"))).alias("r")),
          rows("""{"a":1,"b":2,"c":3}""", """{"a":1,"b":2}"""))
      }
    }
  }

  test("round trip tests") {
    withSQLConf(SQLConf.VARIANT_INFER_SHREDDING_SCHEMA.key -> "false") {
      val rand = new Random(42)
      val input = Seq.fill(50) {
        if (rand.nextInt(10) == 0) {
          null
        } else {
          val value = new Array[Byte](rand.nextInt(50))
          rand.nextBytes(value)
          val metadata = new Array[Byte](rand.nextInt(50))
          rand.nextBytes(metadata)
          // Generate a valid metadata, otherwise the shredded reader will fail.
          new VariantVal(value, Array[Byte](VERSION, 0, 0) ++ metadata)
        }
      }

      val df = spark.createDataFrame(
        spark.sparkContext.parallelize(input.map(Row(_))),
        StructType.fromDDL("v variant")
      )
      val result = df.collect().map(_.get(0).asInstanceOf[VariantVal])

      def prepareAnswer(values: Seq[VariantVal]): Seq[String] = {
        values.map(v => if (v == null) "null" else v.debugString()).sorted
      }
      assert(prepareAnswer(input) == prepareAnswer(result.toImmutableArraySeq))

      withTempDir { dir =>
        val tempDir = new File(dir, "files").getCanonicalPath
        df.write.parquet(tempDir)
        val readResult = spark.read.parquet(tempDir).collect()
          .map(_.get(0).asInstanceOf[VariantVal])
        assert(prepareAnswer(input) == prepareAnswer(readResult.toImmutableArraySeq))
      }
    }
  }

  test("array of variant") {
    val rand = new Random(42)
    val input = Seq.fill(3) {
      if (rand.nextInt(10) == 0) {
        null
      } else {
        val value = new Array[Byte](rand.nextInt(50))
        rand.nextBytes(value)
        val metadata = new Array[Byte](rand.nextInt(50))
        rand.nextBytes(metadata)
        val numElements = 3 // rand.nextInt(10)
        // Generate a valid metadata, otherwise the shredded reader will fail.
        Seq.fill(numElements)(new VariantVal(value, Array[Byte](VERSION, 0, 0) ++ metadata))
      }
    }

    val df = spark.createDataFrame(
      spark.sparkContext.parallelize(input.map { v =>
        Row.fromSeq(Seq(v))
      }),
      StructType.fromDDL("v array<variant>")
    )

    def prepareAnswer(values: Seq[Row]): Seq[String] = {
      values.map(_.get(0)).map { v =>
        if (v == null) {
          "null"
        } else {
          v.asInstanceOf[mutable.ArraySeq[Any]]
           .map(_.asInstanceOf[VariantVal].debugString()).mkString(",")
        }
      }.sorted
    }

    // Test conversion to UnsafeRow in both codegen and interpreted code paths.
    val codegenModes = Seq(CodegenObjectFactoryMode.NO_CODEGEN.toString,
                           CodegenObjectFactoryMode.FALLBACK.toString)
    codegenModes.foreach { codegen =>
      withTempDir { dir =>
        withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> codegen) {
          val tempDir = new File(dir, "files").getCanonicalPath
          df.write.parquet(tempDir)
          Seq(false, true).foreach { vectorizedReader =>
            withSQLConf(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key ->
                vectorizedReader.toString) {
              val readResult = spark.read.parquet(tempDir).collect().toSeq
              assert(prepareAnswer(df.collect().toSeq) == prepareAnswer(readResult))
            }
          }
        }
      }
    }
  }

  test("write partitioned file") {
    def verifyResult(df: DataFrame): Unit = {
      val result = df.selectExpr("v").collect()
        .map(_.get(0).asInstanceOf[VariantVal].toString)
        .sorted
        .toSeq
      val expected = (1 until 10).map(id => "1".repeat(id))
      assert(result == expected)
    }

    // At this point, JSON parsing logic is not really implemented. We just construct some number
    // inputs that are also valid JSON. This exercises passing VariantVal throughout the system.
    val queryString = "select id, parse_json(repeat('1', id)) as v from range(1, 10)"
    val query = spark.sql(queryString)
    verifyResult(query)

    // Partition by another column should work.
    withTempDir { dir =>
      val tempDir = new File(dir, "files").getCanonicalPath
      query.write.partitionBy("id").parquet(tempDir)
      verifyResult(spark.read.parquet(tempDir))
    }

    // Partitioning by Variant column is not allowed.
    withTempDir { dir =>
      val tempDir = new File(dir, "files").getCanonicalPath
      checkError(
        exception = intercept[AnalysisException] {
          query.write.partitionBy("v").parquet(tempDir)
        },
        condition = "INVALID_PARTITION_COLUMN_DATA_TYPE",
        parameters = Map("type" -> "\"VARIANT\"")
      )
    }

    // Same as above, using saveAsTable
    withTable("t") {
      query.write.partitionBy("id").saveAsTable("t")
      verifyResult(spark.sql("select * from t"))
    }

    withTable("t") {
      checkError(
        exception = intercept[AnalysisException] {
          query.write.partitionBy("v").saveAsTable("t")
        },
        condition = "INVALID_PARTITION_COLUMN_DATA_TYPE",
        parameters = Map("type" -> "\"VARIANT\"")
      )
    }

    // Same as above, using SQL CTAS
    withTable("t") {
      spark.sql(s"CREATE TABLE t USING PARQUET PARTITIONED BY (id) AS $queryString")
      verifyResult(spark.sql("select * from t"))
    }

    withTable("t") {
      checkError(
        exception = intercept[AnalysisException] {
          spark.sql(s"CREATE TABLE t USING PARQUET PARTITIONED BY (v) AS $queryString")
        },
        condition = "INVALID_PARTITION_COLUMN_DATA_TYPE",
        parameters = Map("type" -> "\"VARIANT\"")
      )
    }
  }

  test("SPARK-47546: invalid variant binary") {
    // Write a struct-of-binary that looks like a Variant, but with minor variations that may make
    // it invalid to read.
    // Test cases:
    // 1) A binary that is almost correct, but contains an extra field "paths"
    // 2,3) A binary with incorrect field names
    // 4) Incorrect data typea
    // 5,6) Nullable value or metdata

    // Binary value of empty metadata
    val m = "X'010000'"
    // Binary value of a literal "false"
    val v = "X'8'"
    val cases = Seq(
      (s"named_struct('value', $v)",
        "INVALID_VARIANT_FROM_PARQUET.WRONG_NUM_FIELDS", Map.empty[String, String]),
      (s"named_struct('value', $v, 'metadata', $m, 'paths', $v)",
        "INVALID_VARIANT_FROM_PARQUET.WRONG_NUM_FIELDS", Map.empty[String, String]),
      (s"named_struct('value', $v, 'dictionary', $m)",
        "INVALID_VARIANT_FROM_PARQUET.MISSING_FIELD", Map("field" -> "metadata")),
      (s"named_struct('val', $v, 'metadata', $m)",
        "INVALID_VARIANT_FROM_PARQUET.MISSING_FIELD", Map("field" -> "value")),
      (s"named_struct('value', 8, 'metadata', $m)",
        "INVALID_VARIANT_FROM_PARQUET.NULLABLE_OR_NOT_BINARY_FIELD", Map("field" -> "value")),
      (s"named_struct('value', cast(null as binary), 'metadata', $m)",
        "INVALID_VARIANT_FROM_PARQUET.NULLABLE_OR_NOT_BINARY_FIELD", Map("field" -> "value")),
      (s"named_struct('value', $v, 'metadata', cast(null as binary))",
        "INVALID_VARIANT_FROM_PARQUET.NULLABLE_OR_NOT_BINARY_FIELD", Map("field" -> "metadata"))
    )
    cases.foreach { case (structDef, condition, parameters) =>
      Seq(false, true).foreach { vectorizedReader =>
        withSQLConf(
          SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> vectorizedReader.toString,
          // Invalid variant binary fails during shredding schema inference.
          SQLConf.VARIANT_INFER_SHREDDING_SCHEMA.key -> "false"
        ) {
          withTempDir { dir =>
            val file = new File(dir, "dir").getCanonicalPath
            val df = spark.sql(s"select $structDef as v from range(10)")
            df.write.parquet(file)
            val schema = StructType(Seq(StructField("v", VariantType)))
            val result = spark.read.schema(schema).parquet(file).selectExpr("to_json(v)")
            val e = withSQLConf(SQLConf.VARIANT_ALLOW_READING_SHREDDED.key -> "false",
              SQLConf.PUSH_VARIANT_INTO_SCAN.key -> "false") {
              intercept[org.apache.spark.SparkException](result.collect())
            }
            checkError(
              exception = e.getCause.asInstanceOf[AnalysisException],
              condition = condition,
              parameters = parameters
            )
          }
        }
      }
    }
  }

  test("SPARK-47546: valid variant binary") {
    // Test valid struct-of-binary formats. We don't expect anybody to construct a Variant in this
    // way, but it lets us validate slight variations that could be produced by a different writer.

    // Binary value of empty metadata
    val m = "X'010000'"
    // Binary value of a literal "false"
    val v = "X'8'"
    val cases = Seq(
        s"named_struct('value', $v, 'metadata', $m)",
        s"named_struct('metadata', $m, 'value', $v)"
    )
    cases.foreach { structDef =>
      withTempDir { dir =>
        val file = new File(dir, "dir").getCanonicalPath
        val df = spark.sql(s"select $structDef as v from range(10)")
        df.write.parquet(file)
        val schema = StructType(Seq(StructField("v", VariantType)))
        val result = spark.read.schema(schema).parquet(file).selectExpr("to_json(v)")
        checkAnswer(result, Seq.fill(10)(Row("false")))
      }
    }
  }

  test("json option constraints") {
    withTempDir { dir =>
      val file = new File(dir, "file.json")
      Files.write(file.toPath, "0".getBytes(StandardCharsets.UTF_8))

      // These are valid.
      for ((schema, options) <- Seq(
        ("var variant", Map()),
        ("var variant, _corrupt_record string", Map()),
        ("_corrupt_record string, var variant", Map()),
        ("c string, var variant", Map("columnNameOfCorruptRecord" -> "c"))
      )) {
        spark.read.options(Map("singleVariantColumn" -> "var") ++ options)
          .schema(schema).json(file.getAbsolutePath).collect()
      }

      // These are invalid.
      for ((schema, options) <- Seq(
        ("a variant", Map()),
        ("var int", Map()),
        ("var variant, c string", Map()),
        ("var variant, _corrupt_record int", Map()),
        ("var variant, _corrupt_record string", Map("columnNameOfCorruptRecord" -> "c")),
        ("var variant, var string", Map("columnNameOfCorruptRecord" -> "var"))
      )) {
        checkError(
          exception = intercept[AnalysisException] {
            spark.read.options(Map("singleVariantColumn" -> "var") ++ options)
              .schema(schema).json(file.getAbsolutePath).collect()
          },
          condition = "INVALID_SINGLE_VARIANT_COLUMN",
          parameters = Map("schema" -> s"\"${StructType.fromDDL(schema).sql}\"")
        )
      }
    }
  }

  test("json scan with map schema") {
    withTempDir { dir =>
      val file = new File(dir, "file.json")
      val content = Seq(
        "true",
        """{"v": null}""",
        """{"v": {"a": 1, "b": null}}"""
      ).mkString("\n").getBytes(StandardCharsets.UTF_8)
      Files.write(file.toPath, content)
      checkAnswer(
        spark.read.format("json").schema("v map<string, variant>")
          .load(file.getAbsolutePath)
          .selectExpr("to_json(v)"),
        Seq(Row(null), Row(null), Row("""{"a":1,"b":null}"""))
      )
    }
  }

  test("equality-based aggregates compare Variants by value") {
    // 1, 1.0 and 1.00 are one value in three encodings, and so are the two objects.
    val numbers = Seq("1", "1.0", "1.00", "2", "2").toDF("json")
      .selectExpr("parse_json(json) AS v")
    val objects = Seq("""{"a":1,"b":2}""", """{"b":2,"a":1}""").toDF("json")
      .selectExpr("parse_json(json) AS v")
    def sorted(elements: String, field: String): String =
      s"array_sort(transform($elements, x -> $field(x)))"

    withSQLConf(SQLConf.INSERT_VARIANT_CANONICALIZATION_ENABLED.key -> "true") {
      Seq("collect_set(v)", "collect_set(DISTINCT v)", "collect_union(array(v))").foreach {
        aggregate =>
          checkAnswer(numbers.selectExpr(sorted(aggregate, "to_json")), Row(Seq("1", "2")))
      }
      checkAnswer(numbers.selectExpr("size(collect_set(array(v)))"), Row(2))
      checkAnswer(numbers.selectExpr("size(collect_set(named_struct('v', v)))"), Row(2))
      checkAnswer(numbers.selectExpr("size(collect_set(v) OVER ())"), Seq.fill(5)(Row(2)))
      checkAnswer(numbers.selectExpr("to_json(mode(v))"), Row("1"))
      checkAnswer(objects.selectExpr("size(collect_set(v))"), Row(1))
      // The collected elements are returned in their canonical encoding.
      checkAnswer(
        numbers.selectExpr(sorted("collect_set(v)", "schema_of_variant")),
        Row(Seq("BIGINT", "BIGINT")))
      // Mixing a comparing DISTINCT aggregate with another DISTINCT on the same input must keep
      // a single distinct group through physical planning. Use a coalesced RDD so the plan does
      // not shuffle on Variant before hash support is enabled.
      val singlePartitionNumbers = spark.sparkContext
        .parallelize(Seq("1", "1.0", "1.00", "2", "2"))
        .toDF("json")
        .selectExpr("parse_json(json) AS v")
        .coalesce(1)
      checkAnswer(
        singlePartitionNumbers.selectExpr(
          "size(collect_union(DISTINCT array(v)))", "count(DISTINCT array(v))"),
        Row(2, 2))
      // An aggregate that does not compare its inputs keeps every value as it was written.
      checkAnswer(
        numbers.selectExpr(sorted("collect_list(v)", "schema_of_variant")),
        Row(Seq("BIGINT", "BIGINT", "BIGINT", "DECIMAL(1,0)", "DECIMAL(1,0)")))
    }
    withSQLConf(SQLConf.INSERT_VARIANT_CANONICALIZATION_ENABLED.key -> "false") {
      checkAnswer(numbers.selectExpr("size(collect_set(v))"), Row(4))
      checkAnswer(numbers.selectExpr("to_json(mode(v))"), Row("2"))
      checkAnswer(objects.selectExpr("size(collect_set(v))"), Row(2))
    }
  }

  test("equality-based aggregates canonicalize only the Variants that they read") {
    // A Variant of a primitive type that Spark does not define cannot be canonicalized.
    val unknownType = new VariantVal(
      Array(primitiveHeader(TYPE_INFO_MASK)), Array[Byte](VERSION, 0, 0))
    val rows = Seq(
      Row(1, VariantExpressionEvalUtils.parseJson(UTF8String.fromString("1"))),
      Row(2, VariantExpressionEvalUtils.parseJson(UTF8String.fromString("1.0"))),
      Row(3, unknownType))
    val df = spark.createDataFrame(
      spark.sparkContext.parallelize(rows), StructType.fromDDL("id int, v variant"))

    withSQLConf(SQLConf.INSERT_VARIANT_CANONICALIZATION_ENABLED.key -> "true") {
      checkError(
        exception = intercept[SparkRuntimeException] {
          df.selectExpr("collect_set(v)").collect()
        },
        condition = "UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT",
        parameters = Map("id" -> TYPE_INFO_MASK.toString))
      // The filtered DISTINCT aggregate splits the Aggregate with an Expand, which reads every
      // row. The row that the FILTER of collect_set excludes must still not be canonicalized.
      checkAnswer(
        df.selectExpr(
          "count(DISTINCT id) FILTER (WHERE id > 0)",
          "size(collect_set(v) FILTER (WHERE is_valid_variant(v)))"),
        Row(3, 1))
      // A struct argument is rebuilt from a common expression, which stays inside collect_set as
      // well: parse_json must not read the invalid JSON of the row that the FILTER excludes.
      val json = Seq(("1", 1, true), ("1.0", 1, true), ("{", 2, false)).toDF("s", "i", "ok")
      checkAnswer(
        json.selectExpr(
          "size(collect_set(named_struct('v', parse_json(s), 'i', i)) FILTER (WHERE ok))"),
        Row(1))
    }
  }

  test("equality-based aggregates leave a constant argument as it is written") {
    // An object that repeats a key cannot be canonicalized.
    val repeatedKey = new VariantVal(
      Array[Byte](objectHeader(false, 1, 1), 2, 0, 1, 0, 2, 4,
        primitiveHeader(INT1), 1, primitiveHeader(INT1), 2),
      Array[Byte](VERSION, 2, 0, 1, 2, 'a'.toByte, 'a'.toByte))
    checkError(
      exception = intercept[SparkRuntimeException] {
        VariantExpressionEvalUtils.canonicalizeVariant(repeatedKey)
      },
      condition = "VARIANT_DUPLICATE_KEY",
      parameters = Map("key" -> "a"))
    val df = spark.range(3).withColumn("c", lit(repeatedKey))

    withSQLConf(SQLConf.INSERT_VARIANT_CANONICALIZATION_ENABLED.key -> "true") {
      // Canonicalizing the constant while planning would fail an aggregate that reads no row.
      checkAnswer(df.selectExpr("size(collect_set(c) FILTER (WHERE false))"), Row(0))
      checkAnswer(df.where("id < 0").select(size(collect_set(lit(repeatedKey)))), Row(0))
      checkAnswer(
        df.selectExpr("schema_of_variant(collect_set(parse_json('1.0'))[0])"),
        Row("DECIMAL(1,0)"))
      // collect_union compares the elements of each array, also those of a constant array.
      checkAnswer(
        df.selectExpr("size(collect_union(array(parse_json('1'), parse_json('1.0'))))"),
        Row(1))
    }
  }

  test("group/order/join variant are disabled") {
    checkError(
      exception = intercept[AnalysisException] {
        spark.sql("select parse_json('') group by 1")
      },
      condition = "GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE",
      parameters = Map("sqlExpr" -> "\"parse_json()\"", "dataType" -> "\"VARIANT\""),
      context = ExpectedContext(fragment = "parse_json('')", start = 7, stop = 20)
    )

    checkError(
      exception = intercept[AnalysisException] {
        spark.sql("select parse_json('') v order by 1")
      },
      condition = "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE",
      parameters = Map(
        "functionName" -> "`sortorder`",
        "dataType" -> "\"VARIANT\"",
        "sqlExpr" -> "\"v ASC NULLS FIRST\""),
      context = ExpectedContext(fragment = "order by 1", start = 24, stop = 33)
    )

    checkError(
      exception = intercept[AnalysisException] {
        spark.sql("select parse_json('') v sort by 1")
      },
      condition = "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE",
      parameters = Map(
        "functionName" -> "`sortorder`",
        "dataType" -> "\"VARIANT\"",
        "sqlExpr" -> "\"v ASC NULLS FIRST\""),
      context = ExpectedContext(fragment = "sort by 1", start = 24, stop = 32)
    )

    checkError(
      exception = intercept[AnalysisException] {
        spark.sql("with t as (select 1 as a, parse_json('') as v) " +
          "select rank() over (partition by a order by v) from t")
      },
      condition = "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE",
      parameters = Map(
        "functionName" -> "`sortorder`",
        "dataType" -> "\"VARIANT\"",
        "sqlExpr" -> "\"v ASC NULLS FIRST\""),
      context = ExpectedContext(fragment = "v", start = 91, stop = 91)
    )

    checkError(
      exception = intercept[AnalysisException] {
        spark.sql("with t as (select parse_json('') as v) " +
          "select t1.v from t as t1 join t as t2 on t1.v = t2.v")
      },
      condition = "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE",
      parameters = Map(
        "functionName" -> "`=`",
        "dataType" -> "\"VARIANT\"",
        "sqlExpr" -> "\"(v = v)\""),
      context = ExpectedContext(fragment = "t1.v = t2.v", start = 80, stop = 90)
    )
  }

  test("recursive variant_explode reuses its iterator") {
    val input = VariantExpressionEvalUtils.parseJson(UTF8String.fromString("[1,2]"))
    val output = VariantExplode.variantExplodeRecursive(input, isNull = false)
    val iterator = output.iterator
    assert(!iterator.isEmpty)
    assert(output.iterator eq iterator)
    assert(iterator.size == 2)
  }

  test("variant_explode") {
    def check(input: String, expected: Seq[Row]): Unit = {
      withView("v") {
        Seq(input).toDF("json").createOrReplaceTempView("v")
        checkAnswer(sql("select pos, key, to_json(value) from v, " +
          "lateral variant_explode(parse_json(json))"), expected)
        val expectedOuter = if (expected.isEmpty) Seq(Row(null, null, null)) else expected
        checkAnswer(sql("select pos, key, to_json(value) from v, " +
          "lateral variant_explode_outer(parse_json(json))"), expectedOuter)
      }
    }

    Seq("true", "false").foreach { codegenEnabled =>
      withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegenEnabled) {
        check(null, Nil)
        check("1", Nil)
        check("null", Nil)
        check("""{"a": [1, 2, 3], "b": true}""", Seq(Row(0, "a", "[1,2,3]"), Row(1, "b", "true")))
        check("""[null, "hello", {}]""",
          Seq(Row(0, null, "null"), Row(1, null, "\"hello\""), Row(2, null, "{}")))

        val nonRecursive = sql(
          """SELECT * FROM variant_explode(parse_json('{"a": [1]}'), false)""")
        assert(nonRecursive.schema.fieldNames.toSeq == Seq("pos", "key", "value"))
        checkAnswer(
          nonRecursive.selectExpr("pos", "key", "to_json(value)"),
          Seq(Row(0, "a", "[1]")))

        val recursiveExpected = Seq(
          Row("$.a", 0, "a", """[1,{"b":2}]"""),
          Row("$.a[0]", 0, null, "1"),
          Row("$.a[1]", 1, null, """{"b":2}"""),
          Row("$.a[1].b", 0, "b", "2"),
          Row("$.c", 1, "c", """{"d":[3]}"""),
          Row("$.c.d", 0, "d", "[3]"),
          Row("$.c.d[0]", 0, null, "3"))
        Seq("variant_explode", "variant_explode_outer").foreach { function =>
          checkAnswer(
            sql(s"""
              |SELECT path, pos, key, to_json(value)
              |FROM $function(
              |  parse_json('{"a": [1, {"b": 2}], "c": {"d": [3]}}'),
              |  recursive => true)
              |""".stripMargin),
            recursiveExpected)
        }

        checkAnswer(
          sql("""
            |SELECT path, pos, key, to_json(value)
            |FROM variant_explode(parse_json('[{"a": 1}, 2]'), true)
            |""".stripMargin),
          Seq(
            Row("$[0]", 0, null, """{"a":1}"""),
            Row("$[0].a", 0, "a", "1"),
            Row("$[1]", 1, null, "2")))

        // Keys that are not dot-safe use bracket notation.
        checkAnswer(
          sql("""
            |SELECT path, key, to_json(value)
            |FROM variant_explode(to_variant_object(
            |  map('a.b', 1, 'a[b', 2, 'a."b', 3, '', 4)), true)
            |""".stripMargin),
          Seq(
            Row("""$['a.b']""", "a.b", "1"),
            Row("""$['a[b']""", "a[b", "2"),
            Row("""$['a."b']""", """a."b""", "3"),
            Row("""$['']""", "", "4")))

        // Bracketed keys escape `\` and `'`; `"` is left literal.
        checkAnswer(
          sql("""SELECT path, key FROM variant_explode(
            |  to_variant_object(map('a''b', 1)), true)""".stripMargin),
          Seq(Row("""$['a\'b']""", "a'b")))
        checkAnswer(
          sql("""SELECT path, key FROM variant_explode(
            |  to_variant_object(map('a"''b', 1)), true)""".stripMargin),
          Seq(Row("""$['a"\'b']""", """a"'b""")))
        checkAnswer(
          sql("""SELECT path, key FROM variant_explode(
            |  to_variant_object(map('a\\b', 1)), true)""".stripMargin),
          Seq(Row("""$['a\\b']""", """a\b""")))
        checkAnswer(
          sql("""SELECT path, key FROM variant_explode(
            |  to_variant_object(map('0', 1)), true)""".stripMargin),
          Seq(Row("""$['0']""", "0")))

        // Short control escapes (`\b \t \n \f \r`). The keys hold real control chars, injected
        // into the map so no SQL/JSON escape layer intervenes.
        val (bsp, tabc, lfc, ffc, crc) = ("\b", "\t", "\n", "\f", "\r")
        checkAnswer(
          sql(s"SELECT path FROM variant_explode(to_variant_object(map(" +
            s"'a${bsp}b', 1, 'a${tabc}c', 2, 'a${lfc}d', 3, 'a${ffc}e', 4, 'a${crc}g', 5)), true)"),
          Seq(
            Row("""$['a\bb']"""),
            Row("""$['a\tc']"""),
            Row("""$['a\nd']"""),
            Row("""$['a\fe']"""),
            Row("""$['a\rg']""")))

        // Other controls use `\uXXXX` (vertical tab U+000B, injected as a real char); the expected
        // path is split around `\u` so Scala leaves it literal.
        val vtab = 11.toChar
        checkAnswer(
          sql(s"SELECT path FROM variant_explode(to_variant_object(map('a${vtab}b', 1)), true)"),
          Seq(Row("$['a\\" + "u000bb']")))

        withView("variant_explode_round_trip") {
          Seq(Map(
            "a'\"b" -> Seq(1),
            "a\\nb" -> Seq(2),
            "a\b\f\n\r\tb" -> Seq(3),
            s"a${vtab}b" -> Seq(4),
            "" -> Seq(5),
            "a.b" -> Seq(6))).toDF("input")
            .selectExpr("to_variant_object(input) AS v")
            .createOrReplaceTempView("variant_explode_round_trip")
          Seq("variant_explode", "variant_explode_outer").foreach { function =>
            checkAnswer(
              sql(s"""
                |SELECT to_json(value), to_json(variant_get(v, path, 'variant'))
                |FROM variant_explode_round_trip, LATERAL $function(v, true)
                |""".stripMargin),
              (1 to 6).flatMap { value =>
                Seq(Row(s"[$value]", s"[$value]"), Row(value.toString, value.toString))
              })
          }
        }

        // scalastyle:off nonascii
        checkAnswer(
          sql("""
            |SELECT path, key, to_json(value)
            |FROM variant_explode(parse_json('{"你好": 5}'), true)
            |""".stripMargin),
          Seq(Row("$.你好", "你好", "5")))

        checkAnswer(
          sql("""
            |SELECT path, key, to_json(value)
            |FROM variant_explode(parse_json('{"键.名": 5}'), true)
            |""".stripMargin),
          Seq(Row("""$['键.名']""", "键.名", "5")))
        // scalastyle:on nonascii

        // A single path can mix representations per segment: dot for dot-safe keys, bracket for
        // the rest, and `[i]` for array indices.
        checkAnswer(
          sql("""
            |SELECT path, to_json(value)
            |FROM variant_explode(parse_json('{"a": {"b c": [{"d.e": 1}]}}'), true)
            |""".stripMargin),
          Seq(
            Row("$.a", """{"b c":[{"d.e":1}]}"""),
            Row("""$.a['b c']""", """[{"d.e":1}]"""),
            Row("""$.a['b c'][0]""", """{"d.e":1}"""),
            Row("""$.a['b c'][0]['d.e']""", "1")))

        checkAnswer(
          sql("""
            |SELECT path, to_json(value)
            |FROM variant_explode(parse_json('{"a": {"b''c": {"d e": [1]}}}'), true)
            |""".stripMargin),
          Seq(
            Row("$.a", """{"b'c":{"d e":[1]}}"""),
            Row("""$.a['b\'c']""", """{"d e":[1]}"""),
            Row("""$.a['b\'c']['d e']""", "[1]"),
            Row("""$.a['b\'c']['d e'][0]""", "1")))

        checkAnswer(
          sql("SELECT * FROM variant_explode(parse_json('[]'), true)"),
          Nil)
        Seq(
          "parse_json('[]')",
          "CAST(NULL AS VARIANT)",
          "parse_json('null')",
          "parse_json('1')").foreach { input =>
          checkAnswer(
            sql(s"SELECT * FROM variant_explode_outer($input, true)"),
            Seq(Row(null, null, null, null)))
        }

        val nonFoldable = intercept[AnalysisException] {
          sql("""
            |SELECT *
            |FROM VALUES (true) AS t(recursive),
            |LATERAL variant_explode(parse_json('[1]'), recursive)
            |""".stripMargin)
        }
        assert(nonFoldable.getCondition == "DATATYPE_MISMATCH.NON_FOLDABLE_INPUT")

        val nullRecursive = intercept[AnalysisException] {
          sql("""
            |SELECT *
            |FROM variant_explode(parse_json('[1]'), CAST(NULL AS BOOLEAN))
            |""".stripMargin)
        }
        assert(nullRecursive.getCondition == "DATATYPE_MISMATCH.UNEXPECTED_NULL")
      }
    }
  }

  test("SPARK-48067: default variant columns works") {
    withTable("t") {
      sql("""create table t(
        v1 variant default null,
        v2 variant default parse_json(null),
        v3 variant default cast(null as variant),
        v4 variant default parse_json('1'),
        v5 variant default parse_json('1'),
        v6 variant default parse_json('{\"k\": \"v\"}'),
        v7 variant default cast(5 as int),
        v8 variant default cast('hello' as string),
        v9 variant default parse_json(to_json(parse_json('{\"k\": \"v\"}')))
      ) using parquet""")
      sql("""insert into t values(DEFAULT, DEFAULT, DEFAULT, DEFAULT, DEFAULT, DEFAULT, DEFAULT,
        DEFAULT, DEFAULT)""")

      val expected = sql("""select
        cast(null as variant) as v1,
        parse_json(null) as v2,
        cast(null as variant) as v3,
        parse_json('1') as v4,
        parse_json('1') as v5,
        parse_json('{\"k\": \"v\"}') as v6,
        cast(cast(5 as int) as variant) as v7,
        cast('hello' as variant) as v8,
        parse_json(to_json(parse_json('{\"k\": \"v\"}'))) as v9
      """)
      val actual = sql("select * from t")
      checkAnswer(actual, expected.collect())
    }
  }

  Seq(
    (
      "basic int parse json",
      VariantExpressionEvalUtils.parseJson(UTF8String.fromString("1")),
      VariantType
    ),
    (
      "basic json parse json",
      VariantExpressionEvalUtils.parseJson(UTF8String.fromString("{\"k\": \"v\"}")),
      VariantType
    ),
    (
      "basic null parse json",
      VariantExpressionEvalUtils.parseJson(UTF8String.fromString("null")),
      VariantType
    ),
    (
      "basic null",
      null,
      VariantType
    ),
    (
      "basic array",
      new GenericArrayData(Array[Int](1, 2, 3, 4, 5)),
      new ArrayType(IntegerType, false)
    ),
    (
      "basic string",
      UTF8String.fromString("literal string"),
      StringType
    ),
    (
      "basic timestamp",
      0L,
      TimestampType
    ),
    (
      "basic int",
      0,
      IntegerType
    ),
    (
      "basic struct",
      Literal.default(new StructType().add("col0", StringType)).eval(),
      new StructType().add("col0", StringType)
    ),
    (
      "complex struct with child variant",
      Literal.default(new StructType()
        .add("col0", StringType)
        .add("col1", new StructType().add("col0", VariantType))
        .add("col2", VariantType)
        .add("col3", new ArrayType(VariantType, false))
      ).eval(),
      new StructType()
        .add("col0", StringType)
        .add("col1", new StructType().add("col0", VariantType))
        .add("col2", VariantType)
        .add("col3", new ArrayType(VariantType, false))
    ),
    (
      "basic array with null",
      new GenericArrayData(Array[Any](1, 2, null)),
      new ArrayType(IntegerType, true)
    ),
    (
      "basic map with null",
      new ArrayBasedMapData(
        new GenericArrayData(Array[Any](UTF8String.fromString("k1"), UTF8String.fromString("k2"))),
        new GenericArrayData(Array[Any](1, null))
      ),
      new MapType(StringType, IntegerType, true)
    )
  ).foreach { case (testName, value, dt) =>
    test(s"SPARK-48067: Variant literal `sql` correctly recreates the variant - $testName") {
      val l = Literal.create(
        VariantExpressionEvalUtils.castToVariant(value, dt.asInstanceOf[DataType]), VariantType)
      val jsonString = l.eval().asInstanceOf[VariantVal]
        .toJson(DateTimeUtils.getZoneId(SQLConf.get.sessionLocalTimeZone))
      val expectedSql = s"PARSE_JSON('$jsonString')"
      assert(l.sql == expectedSql)
      val valueFromLiteralSql =
        spark.sql(s"select ${l.sql}").collect()(0).getAs[VariantVal](0)

      // Cast the variants to their specified type to compare for logical equality.
      // Currently, variant equality naively compares its value and metadata binaries. However,
      // variant equality is more complex than this.
      val castVariantExpr = VariantGet(
        l,
        Literal.create(UTF8String.fromString("$"), StringType),
        dt,
        true,
        Some(DateTimeUtils.getZoneId(SQLConf.get.sessionLocalTimeZone).toString())
      )
      val sqlVariantExpr = VariantGet(
        Literal.create(valueFromLiteralSql, VariantType),
        Literal.create(UTF8String.fromString("$"), StringType),
        dt,
        true,
        Some(DateTimeUtils.getZoneId(SQLConf.get.sessionLocalTimeZone).toString())
      )
      checkEvaluation(castVariantExpr, sqlVariantExpr.eval())
    }
  }

  test("variant in a cached row-based df") {
    val query = """select
      parse_json(format_string('{\"a\": %s}', id)) v,
      cast(null as variant) as null_v,
      case when id % 2 = 0 then parse_json(cast(id as string)) else null end as some_null
    from range(0, 10)"""
    val df = spark.sql(query)
    df.cache()

    val expected = spark.sql(query)
    checkAnswer(df, expected.collect())
  }

  test("variant with many keys in a cached row-based df") {
    // The initial size of the buffer backing a cached dataframe column is 128KB.
    // See `ColumnBuilder`.
    val numKeys = 128 * 1024
    val keyIterator = (0 until numKeys).iterator
    val entries = Array.fill(numKeys)(s"""\"${keyIterator.next()}\": \"test\"""")
    val jsonStr = s"{${entries.mkString(", ")}}"
    val query = s"""select parse_json('${jsonStr}') v from range(0, 10)"""
    val df = spark.sql(query)
    df.cache()

    val expected = spark.sql(query)
    checkAnswer(df, expected.collect())
  }

  test("struct of variant in a cached row-based df") {
    val query = """select named_struct(
      'v', parse_json(format_string('{\"a\": %s}', id)),
      'null_v', cast(null as variant),
      'some_null', case when id % 2 = 0 then parse_json(cast(id as string)) else null end
    ) v
    from range(0, 10)"""
    val df = spark.sql(query)
    df.cache()

    val expected = spark.sql(query)
    checkAnswer(df, expected.collect())
  }

  test("array of variant in a cached row-based df") {
    val query = """select array(
      parse_json(cast(id as string)),
      parse_json(format_string('{\"a\": %s}', id)),
      null,
      case when id % 2 = 0 then parse_json(cast(id as string)) else null end) v
    from range(0, 10)"""
    val df = spark.sql(query)
    df.cache()

    val expected = spark.sql(query)
    checkAnswer(df, expected.collect())
  }

  test("array variant with many keys in a cached row-based df") {
    // The initial size of the buffer backing a cached dataframe column is 128KB.
    // See `ColumnBuilder`.
    val numKeys = 128 * 1024
    val keyIterator = (0 until numKeys).iterator
    val entries = Array.fill(numKeys)(s"""\"${keyIterator.next()}\": \"test\"""")
    val jsonStr = s"{${entries.mkString(", ")}}"
    val query = s"""select array(parse_json('${jsonStr}')) v from range(0, 10)"""
    val df = spark.sql(query)
    df.cache()

    val expected = spark.sql(query)
    checkAnswer(df, expected.collect())
  }

  test("map of variant in a cached row-based df") {
    val query = """select map(
      'v', parse_json(format_string('{\"a\": %s}', id)),
      'null_v', cast(null as variant),
      'some_null', case when id % 2 = 0 then parse_json(cast(id as string)) else null end
    ) v
    from range(0, 10)"""
    val df = spark.sql(query)
    df.cache()

    val expected = spark.sql(query)
    checkAnswer(df, expected.collect())
  }

  test("variant in a cached column-based df") {
    withTable("t") {
      val query = """select named_struct(
        'v', parse_json(format_string('{\"a\": %s}', id)),
        'null_v', cast(null as variant),
        'some_null', case when id % 2 = 0 then parse_json(cast(id as string)) else null end
      ) v
      from range(0, 10)"""
      spark.sql(query).write.format("parquet").mode("overwrite").saveAsTable("t")
      val df = spark.sql("select * from t")
      df.cache()

      val expected = spark.sql(query)
      checkAnswer(df, expected.collect())
    }
  }

  test("variant with many keys in a cached column-based df") {
    withTable("t") {
       // The initial size of the buffer backing a cached dataframe column is 128KB.
       // See `ColumnBuilder`.
      val numKeys = 128 * 1024
      // We start in long range because the shredded writer writes int64 by default which wouldn't
      // match narrower binaries.
      val keyIterator = (Int.MaxValue + 1L until Int.MaxValue + 1L + numKeys).iterator
      val entries = Array.fill(numKeys)(s"""\"${keyIterator.next()}\": \"test\"""")
      val jsonStr = s"{${entries.mkString(", ")}}"
      val query = s"""select named_struct(
        'v', parse_json('$jsonStr'),
        'null_v', cast(null as variant),
        'some_null', case when id % 2 = 0 then parse_json(cast(id as string)) else null end
      ) v
      from range(0, 10)"""
      spark.sql(query).write.format("parquet").mode("overwrite").saveAsTable("t")
      val df = spark.sql("select * from t")
      df.cache()

      val expected = spark.sql(query)
      checkAnswer(df, expected.collect())
    }
  }

  test("variant_get size") {
    val largeKey = "x".repeat(1000)
    val df = Seq(s"""{ "$largeKey": {"a" : 1 },
                       "b" : 2,
                       "c": [1,2,3,{"$largeKey": 4}] }""").toDF("json")
            .selectExpr("parse_json(json) as v")

    // Check Variant with approximate bounds to avoid flakiness if we make minor format changes.
    def checkSize(v: VariantVal, minMetadata: Long, maxMetadata: Long,
                  minValue: Long, maxValue: Long): Unit = {
      val mSize = v.getMetadata.length
      assert(mSize >= minMetadata)
      assert(mSize <= maxMetadata)
      val vSize = v.getValue.length
      assert(vSize >= minValue)
      assert(vSize <= maxValue)
    }

    // The full Variant has large metadata (but only one copy of `largeKey`).
    checkSize(df.selectExpr("variant_get(v, '$', 'variant')").collect()(0)
        .getAs[VariantVal](0), 1000, 1050, 20, 40)
    // Extracting Variant or a nested type containing Variant should strip out the large metadata.
    checkSize(df.selectExpr("variant_get(v, '$.b', 'variant')").collect()(0)
        .getAs[VariantVal](0), 2, 4, 2, 4)
    // Behavior is the same without an explicit cast to Variant.
    checkSize(df.selectExpr("variant_get(v, '$.b', 'variant')").collect()(0)
        .getAs[VariantVal](0), 2, 4, 2, 4)
    checkSize(df.selectExpr(s"variant_get(v, '$$.$largeKey', 'variant')").collect()(0)
        .getAs[VariantVal](0), 5, 10, 5, 10)
    checkSize(df.selectExpr(s"variant_get(v, '$$.$largeKey', 'struct<a:variant>')")
        .collect()(0).getStruct(0).getAs[VariantVal](0), 2, 4, 2, 4)
    // Only the array element that contains `largeKey` should be large.
    checkSize(df.selectExpr("variant_get(v, '$.c', 'array<variant>')").collect()(0)
        .getSeq[VariantVal](0)(0), 2, 4, 2, 4)
    checkSize(df.selectExpr("variant_get(v, '$.c', 'array<variant>')").collect()(0)
        .getSeq[VariantVal](0)(3), 1000, 1020, 5, 10)
    // Cast to a nested type containing Variant should also remove metadata.
    val structResult = df.selectExpr(s"cast(v as struct<$largeKey:variant,b:variant>)").collect()(0)
        .getStruct(0)
    checkSize(structResult.getAs[VariantVal](0), 5, 10, 5, 10)
    checkSize(structResult.getAs[VariantVal](1), 2, 4, 2, 4)
  }

  test("schema_of_variant(object)") {
    for (expr <- Seq("schema_of_variant", "schema_of_variant_agg")) {
      val q = s"""select $expr(parse_json('{"STRUCT": {"!special!": true}}'))"""
      checkAnswer(sql(q), Row("""OBJECT<STRUCT: OBJECT<`!special!`: BOOLEAN>>"""))
    }
  }

  private def withVariantEvents(f: => Unit): Unit = withTempView("events") {
    sql("""SELECT event_id, parse_json(j) AS payload FROM VALUES
          |  (1, '{"user_id": 42, "country": "US"}'),
          |  (2, '{"user_id": null, "country": "DE"}'),
          |  (3, '{"country": "FR"}'),
          |  (4, '{"user_id": 0, "country": "JP"}') AS t(event_id, j)""".stripMargin)
      .createOrReplaceTempView("events")
    f
  }

  private val notNullUserIdQuery =
    """SELECT event_id, p.user_id, p.user_id IS NULL FROM (
      |  SELECT DISTINCT event_id, payload::STRUCT<user_id: BIGINT NOT NULL, country: STRING> AS p
      |  FROM events)""".stripMargin

  test("SPARK-61831: cast from variant to a type with a non-nullable nested slot fails analysis") {
    withVariantEvents {
      def assertRejected(
          df: => DataFrame,
          condition: String = "DATATYPE_MISMATCH.CAST_VARIANT_TO_NON_NULLABLE_TARGET"): Unit = {
        val e = intercept[AnalysisException](df.collect())
        assert(e.getCondition == condition, e.getMessage)
        if (condition.endsWith("CAST_VARIANT_TO_NON_NULLABLE_TARGET")) {
          assert(e.getMessageParameters.get("config") ==
            s"\"${SQLConf.LEGACY_VARIANT_CAST_ALLOW_NON_NULLABLE_TARGET.key}\"")
        } else {
          assert(!e.getMessage.contains(SQLConf.LEGACY_VARIANT_CAST_ALLOW_NON_NULLABLE_TARGET.key),
            e.getMessage)
        }
      }
      Seq("true", "false").foreach { ansi =>
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
          // The JSON null (row 2) and the missing key (row 3) would put NULL in user_id.
          assertRejected(sql(notNullUserIdQuery))
          Seq("CAST", "TRY_CAST").foreach { castFn =>
            Seq(
              "STRUCT<user_id: BIGINT NOT NULL, country: STRING>",
              "STRUCT<user_id: BIGINT, c: STRUCT<x: INT NOT NULL>>",
              "ARRAY<STRUCT<user_id: BIGINT NOT NULL>>",
              "MAP<STRING, STRUCT<user_id: BIGINT NOT NULL>>",
              // A nullable FILE field is a valid target, so the other field selects this error.
              "STRUCT<f: FILE, user_id: BIGINT NOT NULL>",
              // A missing key leaves even a VARIANT field NULL.
              "STRUCT<user_id: VARIANT NOT NULL>").foreach { t =>
              assertRejected(sql(s"SELECT $castFn(payload AS $t) FROM events"))
            }
            // A VARIANT nested in a struct goes through the same check. Its cast can fail for other
            // reasons as well, so it reports the generic error.
            assertRejected(sql(s"SELECT $castFn(named_struct('v', payload) AS " +
              "STRUCT<v: STRUCT<user_id: BIGINT NOT NULL>>) FROM events"),
              "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION")
            // VARIANT cannot be cast to a map with an INT key at all, so a non-nullable slot does
            // not select the dedicated error and the legacy conf is not named.
            assertRejected(sql(s"SELECT $castFn(payload AS STRUCT<m: MAP<INT, BIGINT> NOT NULL>) " +
              "FROM events"), "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION")
            // The legacy conf does not allow a FILE in a non-nullable slot, so it is not named.
            Seq("STRUCT<f: FILE NOT NULL>", "STRUCT<f: FILE NOT NULL, user_id: BIGINT NOT NULL>")
              .foreach { t =>
                assertRejected(sql(s"SELECT $castFn(payload AS $t) FROM events"),
                  "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION")
              }
          }
          val intKeyMap = MapType(IntegerType, LongType, valueContainsNull = false)
          Seq(intKeyMap, StructType(Seq(StructField("m", intKeyMap)))).foreach { t =>
            assertRejected(sql("SELECT payload FROM events").select(col("payload").cast(t)),
              "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION")
          }
          // Non-nullable array elements and map values: [1, null] and {"a": null}.
          val arrayDf = sql("SELECT parse_json('[1, null]') AS v")
          val mapDf = sql("""SELECT parse_json('{"a": null}') AS v""")
          assertRejected(arrayDf.select(col("v").cast(ArrayType(LongType, containsNull = false))))
          assertRejected(
            mapDf.select(col("v").cast(MapType(StringType, LongType, valueContainsNull = false))))
          // An element that is an array is NULL for a JSON null, even if its elements are VARIANT.
          assertRejected(sql("SELECT parse_json('[[1], null]') AS v").select(col("v").cast(
            ArrayType(ArrayType(VariantType, containsNull = false), containsNull = false))))

          // A non-nullable VARIANT element or value holds a variant null for a JSON null, so
          // these casts are accepted.
          checkAnswer(arrayDf.select(col("v").cast(ArrayType(VariantType, containsNull = false))
            .as("a")).selectExpr("transform(a, x -> to_json(x))"), Row(Seq("1", "null")))
          checkAnswer(mapDf.select(col("v")
            .cast(MapType(StringType, VariantType, valueContainsNull = false)).as("m"))
            .selectExpr("to_json(m['a'])", "m['a'] IS NULL"), Row("null", false))
          val nestedVariantArray = StructType(Seq(
            StructField("a", ArrayType(VariantType, containsNull = false))))
          checkAnswer(sql("""SELECT parse_json('{"a": [1, null]}') AS v""")
            .select(col("v").cast(nestedVariantArray).as("s"))
            .selectExpr("transform(s.a, x -> to_json(x))"), Row(Seq("1", "null")))

          // Nullable targets are still accepted, keep the NULLs and keep the genuine 0 (row 4).
          val expected =
            Seq(Row(1, 42L, false), Row(2, null, true), Row(3, null, true), Row(4, 0L, false))
          checkAnswer(sql(notNullUserIdQuery.replace("BIGINT NOT NULL", "BIGINT")), expected)
          checkAnswer(sql(
            """SELECT event_id, p.user_id, p.user_id IS NULL FROM (
              |  SELECT DISTINCT event_id, variant_get(payload, '$',
              |    'STRUCT<user_id: BIGINT NOT NULL, country: STRING>') AS p
              |  FROM events)""".stripMargin), expected)
          checkAnswer(sql("SELECT parse_json('[1, null]')::ARRAY<BIGINT>"), Row(Seq(1L, null)))
        }
      }
    }
  }

  test("SPARK-61831: the dedicated error names the variant source and the full target type") {
    val config = s"\"${SQLConf.LEGACY_VARIANT_CAST_ALLOW_NON_NULLABLE_TARGET.key}\""
    withVariantEvents {
      val structTarget = "STRUCT<user_id: BIGINT NOT NULL, country: STRING>"
      val castExpr = s"CAST(payload AS $structTarget)"
      checkError(
        exception = intercept[AnalysisException] {
          sql(s"SELECT $castExpr FROM events").collect()
        },
        condition = "DATATYPE_MISMATCH.CAST_VARIANT_TO_NON_NULLABLE_TARGET",
        sqlState = "42K09",
        parameters = Map(
          "sqlExpr" -> "\"payload\"",
          "srcType" -> "\"VARIANT\"",
          "targetType" -> s"\"${structTarget}\"",
          "config" -> config),
        context = ExpectedContext(fragment = castExpr, start = 7, stop = 6 + castExpr.length))
    }
    checkError(
      exception = intercept[AnalysisException] {
        sql("SELECT parse_json('[1, null]') AS v")
          .select(col("v").cast(ArrayType(LongType, containsNull = false))).collect()
      },
      condition = "DATATYPE_MISMATCH.CAST_VARIANT_TO_NON_NULLABLE_TARGET",
      sqlState = "42K09",
      parameters = Map(
        "sqlExpr" -> "\"v\"",
        "srcType" -> "\"VARIANT\"",
        "targetType" -> "\"ARRAY<BIGINT>\"",
        "config" -> config),
      context =
        ExpectedContext(fragment = "cast", callSitePattern = getCurrentClassCallSitePattern))
  }

  test("SPARK-61831: with the legacy conf, a cast from variant to a non-nullable nested slot " +
      "reads a missing value as 0") {
    withVariantEvents {
      withSQLConf(SQLConf.LEGACY_VARIANT_CAST_ALLOW_NON_NULLABLE_TARGET.key -> "true",
          SQLConf.ANSI_ENABLED.key -> "true") {
        // The NULL user_id of rows 2 and 3 is read as 0 and IS NULL is false, the same as the
        // genuine 0 of row 4.
        checkAnswer(sql(notNullUserIdQuery),
          Seq(Row(1, 42L, false), Row(2, 0L, false), Row(3, 0L, false), Row(4, 0L, false)))
      }
    }
  }

  private def charVarcharJsonInput: DataFrame =
    // `repartition` keeps the cast out of constant folding and local relation conversion.
    Seq((1, """{"a":1}"""), (2, "[1,2]"), (3, "\"XY\"")).toDF("id", "j").repartition(1)

  // Read back as STRING so collecting does not apply the row deserializer's own length check.
  private def charVarcharJsonCast(df: DataFrame, expr: String): Seq[Row] =
    df.selectExpr("id", s"cast($expr as string)", s"length($expr)").collect()
      .sortBy(_.getInt(0)).map(r => Row(r.get(1), r.get(2))).toSeq

  private def withLengths(values: String*): Seq[Row] =
    values.map(v => Row(v, if (v == null) null else v.length))

  test("SPARK-62965: cast variant object or array to CHAR / VARCHAR checks JSON text length") {
    Seq(
      (SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false"),
      (SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "false",
        SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true")
    ).foreach { case (stdConf, preserveConf) =>
      withSQLConf(stdConf, preserveConf) {
        Seq("CODEGEN_ONLY", "NO_CODEGEN").foreach { codegenMode =>
          withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> codegenMode) {
            val df = charVarcharJsonInput.selectExpr("id", "parse_json(j) as v")
            assert(charVarcharJsonCast(df, "try_cast(v as varchar(3))") ==
              withLengths(null, null, "XY"))
            assert(charVarcharJsonCast(df, "try_cast(v as varchar(3) collate utf8_lcase)") ==
              withLengths(null, null, "XY"))
            Seq("cast(v as varchar(3))", "cast(v as char(3))").foreach { expr =>
              val e = intercept[SparkRuntimeException] {
                df.where("id = 1").selectExpr(expr).collect()
              }
              assert(e.getCondition == "INVALID_VARIANT_CAST", e.getMessage)
              assert(e.getMessage.contains("{\"a\":1}"), e.getMessage)
            }
            assert(charVarcharJsonCast(df, "cast(v as varchar(7))") ==
              withLengths("{\"a\":1}", "[1,2]", "XY"))
            assert(charVarcharJsonCast(df, "cast(v as char(8))") ==
              withLengths("{\"a\":1} ", "[1,2]   ", "XY      "))
            assert(charVarcharJsonCast(df, "cast(v as char(8) collate utf8_lcase)") ==
              withLengths("{\"a\":1} ", "[1,2]   ", "XY      "))
            assert(charVarcharJsonCast(df,
              "cast(named_struct('c', v) as struct<c: char(8)>).c") ==
              withLengths("{\"a\":1} ", "[1,2]   ", "XY      "))
            assert(charVarcharJsonCast(df, "cast(v as string)") ==
              withLengths("{\"a\":1}", "[1,2]", "XY"))
          }
        }
        // Constant-folded path (without repartition).
        checkAnswer(
          sql("SELECT try_cast(parse_json('{\"a\":1}') AS VARCHAR(3)), " +
            "length(cast(parse_json('[1,2]') AS CHAR(8)))"),
          Row(null, 8))
        // Map keys with CHAR/VARCHAR are rejected at analysis time by `VariantGet.checkDataType`.
        val e = intercept[AnalysisException] {
          sql("SELECT cast(parse_json('{\"abcd\":1}') AS MAP<VARCHAR(2), INT>)").collect()
        }
        assert(e.getCondition == "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION", e.getMessage)
      }
    }
  }

  test("SPARK-62965: cast shredded variant object or array to CHAR / VARCHAR checks length") {
    Seq("a int", "array<int>").foreach { shreddingSchema =>
      withTempPath { path =>
        withSQLConf(
            SQLConf.VARIANT_WRITE_SHREDDING_ENABLED.key -> "true",
            SQLConf.VARIANT_ALLOW_READING_SHREDDED.key -> "true",
            SQLConf.VARIANT_FORCE_SHREDDING_SCHEMA_FOR_TEST.key -> shreddingSchema) {
          charVarcharJsonInput.selectExpr("id", "parse_json(j) as v")
            .write.parquet(path.getAbsolutePath)
        }
        for (pushDown <- Seq(true, false)) {
          withSQLConf(
              SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
              SQLConf.VARIANT_ALLOW_READING_SHREDDED.key -> "true",
              SQLConf.PUSH_VARIANT_INTO_SCAN.key -> pushDown.toString) {
            val df = spark.read.parquet(path.getAbsolutePath)
            assert(charVarcharJsonCast(df, "try_cast(v as varchar(3))") ==
              withLengths(null, null, "XY"))
            assert(charVarcharJsonCast(df, "cast(v as char(8))") ==
              withLengths("{\"a\":1} ", "[1,2]   ", "XY      "))
            assert(charVarcharJsonCast(df, "cast(v as string)") ==
              withLengths("{\"a\":1}", "[1,2]", "XY"))
            withSQLConf(SQLConf.PUSH_VARIANT_INTO_SCAN_DEFER_CAST_ERROR.key -> "true") {
              assert(charVarcharJsonCast(df,
                "case when id = 3 then cast(v as varchar(3)) end") ==
                withLengths(null, null, "XY"))
              val failId = if (shreddingSchema == "a int") 1 else 2
              val e = intercept[SparkRuntimeException] {
                df.where(s"id = $failId").selectExpr("cast(v as varchar(3))").collect()
              }
              assert(e.getCondition == "INVALID_VARIANT_CAST", e.getMessage)
            }
          }
        }
      }
    }
  }

  test("SPARK-62965: cast shredded variant decimal to CHAR / VARCHAR checks text length") {
    withTempPath { path =>
      withSQLConf(
          SQLConf.VARIANT_WRITE_SHREDDING_ENABLED.key -> "true",
          SQLConf.VARIANT_ALLOW_READING_SHREDDED.key -> "true",
          SQLConf.VARIANT_FORCE_SHREDDING_SCHEMA_FOR_TEST.key -> "decimal(10, 2)") {
        Seq((1, "12.34"), (2, "1.2"), (3, "10.00"))
          .toDF("id", "j").selectExpr("id", "parse_json(j) as v")
          .write.parquet(path.getAbsolutePath)
      }
      for (pushDown <- Seq(true, false)) {
        withSQLConf(
            SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
            SQLConf.VARIANT_ALLOW_READING_SHREDDED.key -> "true",
            SQLConf.PUSH_VARIANT_INTO_SCAN.key -> pushDown.toString) {
          val df = spark.read.parquet(path.getAbsolutePath)
          assert(charVarcharJsonCast(df, "try_cast(v as varchar(3))") ==
            withLengths(null, "1.2", "10"))
          assert(charVarcharJsonCast(df, "cast(v as char(8))") ==
            withLengths("12.34   ", "1.2     ", "10      "))
          assert(charVarcharJsonCast(df, "cast(v as string)") ==
            withLengths("12.34", "1.2", "10"))
          withSQLConf(SQLConf.PUSH_VARIANT_INTO_SCAN_DEFER_CAST_ERROR.key -> "true") {
            assert(charVarcharJsonCast(df,
              "case when id > 1 then cast(v as varchar(3)) end") ==
              withLengths(null, "1.2", "10"))
            val e = intercept[SparkRuntimeException] {
              df.where("id = 1").selectExpr("cast(v as varchar(3))").collect()
            }
            assert(e.getCondition == "INVALID_VARIANT_CAST", e.getMessage)
          }
        }
      }
    }
  }
}
