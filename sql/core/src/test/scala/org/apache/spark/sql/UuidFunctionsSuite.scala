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

import java.util.UUID

import org.apache.spark.sql.catalyst.expressions.{Literal, UuidExtractTimestamp, UuidExtractVersion, UuidV4, UuidV7}
import org.apache.spark.sql.classic.ClassicConversions
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.StreamTest
import org.apache.spark.sql.types._

class UuidFunctionsSuite extends StreamTest {
  import testImplicits._

  private def testWithCodegenModes(name: String)(body: => Unit): Unit = {
    gridTest(name)(Seq("NO_CODEGEN", "CODEGEN_ONLY")) { mode =>
      withSQLConf(
          SQLConf.UUID_TYPE_ENABLED.key -> "true",
          SQLConf.CODEGEN_FACTORY_MODE.key -> mode,
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> (mode == "CODEGEN_ONLY").toString) {
        body
      }
    }
  }

  test("uuidv4 picks a seed once per Column in batch queries") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val id = uuidv4()
      val seed = lit(4294967297L)
      val df = spark.range(0, 8, 1, 2).select(id, id, uuidv4(), uuidv4(seed), uuid(seed))
      assert(df.schema.map(_.dataType) ==
        Seq(UuidType, UuidType, UuidType, UuidType, StringType))
      val rows = df.collect()
      assert(rows.sameElements(df.collect()))
      rows.foreach { row =>
        assert(row.getAs[UUID](0).version() == 4)
        assert(row.get(0) == row.get(1))
        assert(row.get(0) != row.get(2))
        assert(row.getAs[UUID](3).toString == row.getString(4))
      }
    }
  }

  test("UUID column functions respect the preview setting at analysis time") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
      val df = spark.range(1)
      val columns = Seq(uuidv4(), uuidv4(lit(1)), uuidv7(),
        uuid_extract_version(lit(null)), uuid_extract_timestamp(lit(null)))
      columns.foreach { column =>
        withClue(column) {
          val error = intercept[AnalysisException] {
            df.select(column).queryExecution.assertAnalyzed()
          }
          assert(error.getCondition == "UNSUPPORTED_UUID_TYPE")
        }
      }
      checkAnswer(df.select(typeof(uuid()), typeof(uuid(lit(1)))), Row("string", "string"))
    }
  }

  testWithCodegenModes("uuidv4 follows uuid for the same seed, partition and row") {
    val df = spark.range(0, 100, 1, 3).selectExpr(
      "uuidv4(12345)", "uuid(12345)", "uuidv4(4294967297L)", "uuid(4294967297L)",
      "uuidv4()", "uuidv4(NULL)")
    assert(df.schema.map(_.dataType) ==
      Seq(UuidType, StringType, UuidType, StringType, UuidType, UuidType))
    assert(df.schema.forall(!_.nullable))
    assert(df.queryExecution.analyzed.expressions.forall(!_.deterministic))
    val rows = df.collect()
    assert(rows.length == 100)
    rows.foreach { row =>
      assert(row.getAs[UUID](0) == UUID.fromString(row.getString(1)))
      assert(row.getAs[UUID](2) == UUID.fromString(row.getString(3)))
      Seq(0, 2, 4, 5).foreach { index =>
        val value = row.getAs[UUID](index)
        assert(value.version() == 4 && value.variant() == 2)
      }
    }
  }

  test("uuid calls with the same seed remain independent alongside uuidv4 in streaming") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val input = MemoryStream[Int](spark)
      val df = input.toDS().selectExpr(
        "uuid(7)", "uuid(7)", "uuidv4(7)", "uuidv4(43)", "rand(42)", "rand(42)")
      var previous = Set.empty[String]
      def checkBatch(rows: Seq[Row]): Unit = {
        assert(rows.size == 2)
        val ids = rows.flatMap { row =>
          assert(row.getAs[UUID](2) != row.getAs[UUID](3))
          assert(row.getDouble(4) != row.getDouble(5))
          Seq(row.getString(0), row.getString(1), row.getAs[UUID](2).toString)
        }.toSet
        assert(ids.size == 6)
        assert(ids.intersect(previous).isEmpty)
        previous = ids
      }
      testStream(df)(
        AddData(input, 1, 2),
        CheckLastBatch { rows: Seq[Row] => checkBatch(rows) },
        AddData(input, 3, 4),
        CheckLastBatch { rows: Seq[Row] => checkBatch(rows) })
    }
  }

  test("a separately executed scalar subquery keeps its uuidv4 seed across micro-batches") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val input = MemoryStream[Int](spark)
      val df = input.toDS().selectExpr(
        "value", "(SELECT uuidv4() FROM range(1)) AS subquery_id", "uuidv4() AS row_id")
      var seen = Seq.empty[Row]
      def checkBatch(rows: Seq[Row], expected: Seq[Int]): Unit = {
        assert(rows.map(_.getInt(0)).sorted == expected)
        seen = seen ++ rows
        assert(seen.forall(!_.isNullAt(1)))
        assert(seen.map(_.getAs[UUID](1)).distinct.size == 1)
        assert(seen.map(_.getAs[UUID](2)).distinct.size == seen.size)
      }
      testStream(df)(
        AddData(input, 1, 2),
        CheckLastBatch { rows: Seq[Row] => checkBatch(rows, Seq(1, 2)) },
        AddData(input, 3, 4),
        CheckLastBatch { rows: Seq[Row] => checkBatch(rows, Seq(3, 4)) })
    }
  }

  gridTest("independent uuidv7 subqueries are not reused")(Seq(true, false)) { adaptive =>
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.SUBQUERY_REUSE_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString) {
      val subquery = "(SELECT uuidv7() FROM range(1))"
      checkAnswer(sql(s"SELECT $subquery = $subquery"), Row(false))
      val row = sql("SELECT u, u, uuidv7() FROM (SELECT uuidv7() AS u FROM range(1))").head()
      assert(row.get(0) == row.get(1))
      assert(row.get(0) != row.get(2))
    }
  }

  test("a cached uuidv7 projection is reused only by the same query") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      def query: DataFrame = sql("SELECT uuidv7() AS u FROM range(2)")
      val cached = query.cache()
      try {
        val ids = cached.collect().toSet
        assert(ids.size == 2)
        assert(cached.collect().toSet == ids)
        assert(query.collect().toSet.intersect(ids).isEmpty)
      } finally {
        cached.unpersist()
      }
    }
  }

  testWithCodegenModes("uuidv7 encodes an RFC UUID with a millisecond timestamp") {
    val generated = spark.range(0, 32, 1, 2).selectExpr("uuidv7() AS u")
    assert(generated.schema == new StructType().add("u", UuidType, nullable = false))
    assert(!generated.queryExecution.analyzed.expressions.head.deterministic)
    val before = System.currentTimeMillis()
    val rows = generated.selectExpr(
      "u", "uuid_extract_version(u)", "unix_micros(uuid_extract_timestamp(u))").collect()
    val after = System.currentTimeMillis()
    assert(rows.length == 32)
    assert(rows.map(_.getAs[UUID](0)).distinct.length == rows.length)
    rows.foreach { row =>
      val value = row.getAs[UUID](0)
      assert(value.version() == 7 && value.variant() == 2)
      assert(row.getShort(1) == 7)
      assert(!row.isNullAt(2))
      assert(row.getLong(2) == (value.getMostSignificantBits >>> 16) * 1000L)
      val millis = row.getLong(2) / 1000L
      assert(millis >= before && millis <= after)
    }
  }

  testWithCodegenModes("UUID extraction recognizes RFC versions and returns UTC instants") {
    withSQLConf(
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles",
        SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_NTZ") {
      def valid(text: String, version: Short, micros: java.lang.Long = null): Row =
        Row(UUID.fromString(text), version, micros)
      def unknown(text: String): Row = Row(UUID.fromString(text), null, null)

      val instant = 1645557742000000L // 2022-02-22T19:22:22Z
      val expected = Seq(
        valid("c232ab00-9414-11ec-b3c8-9f6bdeced846", 1, instant),
        valid("1ec9414c-232a-6b00-b3c8-9f6bdeced846", 6, instant),
        valid("017f22e2-79b0-7cc3-98c4-dc0c0c07398f", 7, instant),
        valid("017f22e2-79b0-7fff-bfff-ffffffffffff", 7, instant),
        // One 100 ns tick before the epoch floors to -1 microsecond, not zero.
        valid("13813fff-1dd2-11b2-8000-000000000000", 1, -1L),
        valid("1b21dd21-3813-6fff-8000-000000000000", 6, -1L),
        valid("13941687-1dd2-11b2-8000-000000000000", 1, 123456L),
        valid("1b21dd21-3941-6687-8000-000000000000", 6, 123456L),
        // Last millisecond of year 9999, first of year 10000, and maximum 48-bit field.
        valid("e677d21f-dbff-7fff-8000-000000000000", 7, 253402300799999000L),
        valid("e677d21f-dc00-7000-8000-000000000000", 7),
        valid("ffffffff-ffff-7fff-8fff-ffffffffffff", 7),
        valid("00112233-4455-2677-8899-aabbccddeeff", 2),
        valid("00112233-4455-3677-8899-aabbccddeeff", 3),
        valid("550e8400-e29b-41d4-a716-446655440000", 4),
        valid("00112233-4455-5677-8899-aabbccddeeff", 5),
        valid("01890f39-45c7-8abc-8def-0123456789ab", 8),
        unknown("00000000-0000-0000-0000-000000000000"),
        unknown("ffffffff-ffff-ffff-ffff-ffffffffffff"),
        unknown("00112233-4455-0677-8899-aabbccddeeff"),
        unknown("00112233-4455-9677-8899-aabbccddeeff"),
        unknown("017f22e2-79b0-7cc3-2716-446655440000"),
        unknown("c232ab00-9414-11ec-c3c8-9f6bdeced846"),
        unknown("1ec9414c-232a-6b00-f3c8-9f6bdeced846"),
        Row(null, null, null))
      // An RDD avoids evaluating the entire projection in ConvertToLocalRelation.
      val rows = spark.sparkContext.parallelize(expected.map(r => Row(r.get(0))), 2)
      val input = spark.createDataFrame(rows, new StructType().add("u", UuidType))
      val result = input.selectExpr(
        "u", "uuid_extract_version(u) AS v", "uuid_extract_timestamp(u) AS ts")
      assert(result.schema == new StructType()
        .add("u", UuidType).add("v", ShortType).add("ts", TimestampType))
      checkAnswer(result.selectExpr("u", "v", "unix_micros(ts)"), expected)
      checkAnswer(sql("SELECT uuid_extract_version(NULL), uuid_extract_timestamp(NULL)"),
        Row(null, null))
    }
  }

  private def checkFailure(expr: String, condition: String): Unit = withClue(expr) {
    val error = intercept[AnalysisException] {
      spark.range(1).selectExpr(expr).queryExecution.assertAnalyzed()
    }
    assert(error.getCondition == condition)
  }

  test("UUID functions reject wrong arity, invalid seeds and implicit conversions") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      Seq("uuidv4(1, 2)", "uuidv7(1)", "uuid_extract_version()",
        "uuid_extract_timestamp(NULL, NULL)").foreach { expr =>
        checkFailure(expr, "WRONG_NUM_ARGS.WITHOUT_SUGGESTION")
      }
      Seq("id", "'12345'", "1.5", "1 + 2").foreach { seed =>
        checkFailure(s"uuidv4($seed)", "INVALID_PARAMETER_VALUE.LONG")
      }
      for (ansi <- Seq("true", "false")) {
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
          for {
            fn <- Seq("uuid_extract_version", "uuid_extract_timestamp")
            arg <- Seq("'550e8400-e29b-41d4-a716-446655440000'",
              "X'550e8400e29b41d4a716446655440000'", "id", "uuid()")
          } {
            checkFailure(s"$fn($arg)", "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE")
          }
        }
      }
    }
  }

  test("the default search order resolves uuidv7 before a same-named temporary function") {
    withSQLConf(
        SQLConf.PATH_ENABLED.key -> "false",
        SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "second") {
      try {
        sql("CREATE TEMPORARY FUNCTION uuidv7() RETURNS STRING RETURN 'temporary'")
        for (enabled <- Seq(false, true)) {
          withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> enabled.toString) {
            checkAnswer(sql("SELECT system.session.uuidv7()"), Row("temporary"))
            if (enabled) {
              checkAnswer(sql("SELECT typeof(uuidv7())"), Row("uuid"))
            } else {
              val error = intercept[AnalysisException] { sql("SELECT uuidv7()") }
              assert(error.getCondition == "UNSUPPORTED_UUID_TYPE")
            }
            val tableError = intercept[AnalysisException] { sql("SELECT * FROM uuidv7()") }
            assert(tableError.getCondition == "NOT_A_TABLE_FUNCTION")
          }
        }
      } finally {
        sql("DROP TEMPORARY FUNCTION IF EXISTS uuidv7")
      }
    }
  }

  test("disabling UUID also blocks directly constructed Catalyst functions") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
      val u = Literal.create(null, UuidType)
      Seq(UuidExtractVersion(UuidV7()), UuidV4(Some(42L)), UuidV7(),
          UuidExtractVersion(u), UuidExtractTimestamp(u)).foreach { expr =>
        withClue(expr) {
          val error = intercept[AnalysisException] {
            spark.range(1).select(ClassicConversions.column(expr)).queryExecution.assertAnalyzed()
          }
          assert(error.getCondition == "UNSUPPORTED_UUID_TYPE")
        }
      }
    }
  }

  test("disabling UUID blocks typed functions but leaves uuid available") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
      Seq("uuidv4()", "uuidv4(1)", "uuidv7()", "uuid_extract_version(NULL)",
        "uuid_extract_timestamp(NULL)").foreach { expr =>
        checkFailure(expr, "UNSUPPORTED_UUID_TYPE")
      }
      checkAnswer(sql("SELECT typeof(uuid()), typeof(uuid(1))"), Row("string", "string"))
    }
  }
}
