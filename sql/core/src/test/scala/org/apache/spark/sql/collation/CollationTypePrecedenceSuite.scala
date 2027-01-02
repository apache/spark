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

package org.apache.spark.sql.collation

import org.apache.spark.SparkThrowable
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.analysis.CollationTypeCoercion
import org.apache.spark.sql.catalyst.expressions.{
  Cast, Collate, EqualTo, Literal, ResolvedCollation
}
import org.apache.spark.sql.functions.{array_contains, collate, lit, map, map_values}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._

class CollationTypePrecedenceSuite extends SharedSparkSession {

  val dataSource: String = "parquet"
  val UNICODE_COLLATION_NAME = "SYSTEM.BUILTIN.UNICODE"
  val UNICODE_CI_COLLATION_NAME = "SYSTEM.BUILTIN.UNICODE_CI"
  val UTF8_BINARY_COLLATION_NAME = "SYSTEM.BUILTIN.UTF8_BINARY"
  val UTF8_LCASE_COLLATION_NAME = "SYSTEM.BUILTIN.UTF8_LCASE"

  private def assertThrowsError(df: => DataFrame, errorClass: String): Unit = {
    val exception = intercept[SparkThrowable] {
      df.collect()
    }
    assert(exception.getCondition === errorClass)
  }

  private def assertExplicitMismatch(df: => DataFrame): Unit =
    assertThrowsError(df, "COLLATION_MISMATCH.EXPLICIT")

  private def assertIndeterminateCollation(df: => DataFrame): Unit = {
    val exception = intercept[SparkThrowable] {
      df.collect()
    }
    assert(exception.getCondition.startsWith("INDETERMINATE_COLLATION"))
  }

  private def assertQuerySchema(df: => DataFrame, expectedSchema: DataType): Unit = {
    val querySchema = df.schema.fields.head.dataType
    assert(DataType.equalsIgnoreNullability(querySchema, expectedSchema))
  }

  private def assertDataTypeMismatch(df: => DataFrame): Unit = {
    val exception = intercept[SparkThrowable] {
      df.collect()
    }
    assert(exception.getCondition.startsWith("DATATYPE_MISMATCH"))
  }

  private def assertStringType(
      dataType: DataType,
      collation: String,
      constraint: StringConstraint = NoConstraint): Unit = {
    val stringType = dataType.asInstanceOf[StringType]
    assert(stringType.collationName === collation)
    assert(stringType.constraint === constraint)
  }

  // Returns the Casts to a type accepted by `isTarget` in the expressions of the top node of the
  // analyzed plan, which is the Project that holds the tested expression.
  private def analyzedCasts(df: DataFrame)(isTarget: DataType => Boolean): Seq[Cast] = {
    df.queryExecution.analyzed.expressions.flatMap(_.collect {
      case cast: Cast if isTarget(cast.dataType) => cast
    })
  }

  private def testFixedPointAndSinglePass(testName: String)(testBody: => Unit): Unit = {
    test(s"$testName (fixed-point analyzer)") {
      withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
        testBody
      }
    }

    test(s"$testName (single-pass analyzer)") {
      withSQLConf(
        SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "true",
        SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
        testBody
      }
    }
  }

  test("explicit collation propagates up") {
    checkAnswer(
      sql(s"SELECT COLLATION('a' collate unicode)"),
      Row(UNICODE_COLLATION_NAME))

    checkAnswer(
      sql(s"SELECT COLLATION('a' collate unicode || 'b')"),
      Row(UNICODE_COLLATION_NAME))

    checkAnswer(
      sql(s"SELECT COLLATION(SUBSTRING('a' collate unicode, 0, 1))"),
      Row(UNICODE_COLLATION_NAME))

    checkAnswer(
      sql(s"SELECT COLLATION(SUBSTRING('a' collate unicode, 0, 1) || 'b')"),
      Row(UNICODE_COLLATION_NAME))

    assertExplicitMismatch(
      sql(s"SELECT COLLATION('a' collate unicode || 'b' collate utf8_lcase)"))

    assertExplicitMismatch(
      sql(s"""
           |SELECT COLLATION(
           |  SUBSTRING('a' collate unicode, 0, 1) ||
           |  SUBSTRING('b' collate utf8_lcase, 0, 1))
           |""".stripMargin))
  }

  test("implicit collation in columns") {
    val tableName = "implicit_coll_tbl"
    val c1Collation = UNICODE_COLLATION_NAME
    val c2Collation = UNICODE_CI_COLLATION_NAME
    val structCollation = UTF8_LCASE_COLLATION_NAME
    withTable(tableName) {
      sql(s"""
           |CREATE TABLE $tableName (
           |  c1 STRING COLLATE $c1Collation,
           |  c2 STRING COLLATE $c2Collation,
           |  c3 STRUCT<col1: STRING COLLATE $structCollation>)
           |""".stripMargin)
      sql(s"INSERT INTO $tableName VALUES ('a', 'b', named_struct('col1', 'c'))")

      checkAnswer(
        sql(s"SELECT COLLATION(c1 || 'a') FROM $tableName"),
        Seq(Row(c1Collation)))

      checkAnswer(
        sql(s"SELECT COLLATION(c3.col1 || 'a') FROM $tableName"),
        Seq(Row(structCollation)))

      checkAnswer(
        sql(s"SELECT COLLATION(SUBSTRING(c1, 0, 1) || 'a') FROM $tableName"),
        Seq(Row(c1Collation)))

      assertIndeterminateCollation(sql(s"SELECT c1 = c2 FROM $tableName"))
      assertIndeterminateCollation(sql(s"SELECT c1 = c3.col1 FROM $tableName"))
      assertIndeterminateCollation(
        sql(s"SELECT SUBSTRING(c1, 0, 1) = c2 FROM $tableName"))
    }
  }

  test("lateral alias has implicit strength") {
    checkAnswer(
      sql("""
        |SELECT
        |  a collate unicode as col1,
        |  COLLATION(col1 || 'b')
        |FROM VALUES ('a') AS t(a)
        |""".stripMargin),
      Row("a", UNICODE_COLLATION_NAME))

    assertIndeterminateCollation(
      sql("""
        |SELECT
        |  a collate unicode as col1,
        |  a collate utf8_lcase as col2,
        |  col1 = col2
        |FROM VALUES ('a') AS t(a)
        |""".stripMargin))

    checkAnswer(
      sql("""
        |SELECT
        |  a collate unicode as col1,
        |  COLLATION(col1 || 'b' collate UTF8_LCASE)
        |FROM VALUES ('a') AS t(a)
        |""".stripMargin),
      Row("a", UTF8_LCASE_COLLATION_NAME))
  }

  test("outer reference has implicit strength") {
    val tableName = "outer_ref_tbl"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (c STRING COLLATE UNICODE_CI, c1 STRING) USING $dataSource")
      sql(s"INSERT INTO $tableName VALUES ('a', 'a'), ('A', 'A')")

      checkAnswer(
        sql(s"SELECT DISTINCT (SELECT COLLATION(c || 'a')) FROM $tableName"),
        Seq(Row(UNICODE_CI_COLLATION_NAME)))

      assertIndeterminateCollation(
        sql(s"SELECT (SELECT c = c1) FROM $tableName"))

      checkAnswer(
        sql(s"SELECT DISTINCT (SELECT COLLATION(c || 'a' collate utf8_lcase)) FROM $tableName"),
        Seq(Row(UTF8_LCASE_COLLATION_NAME)))
    }
  }

  test("variables have implicit collation") {
    val v1Collation = UTF8_BINARY_COLLATION_NAME
    val v2Collation = UTF8_LCASE_COLLATION_NAME
    withSessionVariable("v1", "a", collation = None) {
      withSessionVariable("v2", "b", collation = Some(v2Collation)) {
        checkAnswer(
          sql(s"SELECT COLLATION(v1 || 'a')"),
          Row(v1Collation))

        checkAnswer(
          sql(s"SELECT COLLATION(v2 || 'a')"),
          Row(v2Collation))

        checkAnswer(
          sql(s"SELECT COLLATION(v2 || 'a' COLLATE UTF8_BINARY)"),
          Row(UTF8_BINARY_COLLATION_NAME))

        checkAnswer(
          sql(s"SELECT COLLATION(SUBSTRING(v2, 0, 1) || 'a')"),
          Row(v2Collation))

        assertIndeterminateCollation(sql(s"SELECT v1 = v2"))
        assertIndeterminateCollation(sql(s"SELECT SUBSTRING(v1, 0, 1) = v2"))
      }
    }
  }

  test("subqueries have implicit collation strength") {
    withTable("t") {
      sql(s"CREATE TABLE t (c STRING COLLATE UTF8_LCASE) USING $dataSource")

      sql(s"SELECT (SELECT 'text' COLLATE UTF8_BINARY) || c collate UTF8_BINARY from t")
      assertIndeterminateCollation(
        sql(s"SELECT (SELECT 'text' COLLATE UTF8_BINARY) = c from t"))
    }

    // Simple subquery with explicit collation
    checkAnswer(
      sql(s"SELECT COLLATION((SELECT 'text' COLLATE UTF8_BINARY) || 'suffix')"),
      Row(UTF8_BINARY_COLLATION_NAME)
    )

    checkAnswer(
      sql(s"SELECT COLLATION((SELECT 'text' COLLATE UTF8_LCASE) || 'suffix')"),
      Row(UTF8_LCASE_COLLATION_NAME)
    )

    // Nested subquery should retain the collation of the deepest expression
    checkAnswer(
      sql(s"SELECT COLLATION((SELECT (SELECT 'inner' COLLATE UTF8_LCASE) || 'outer'))"),
      Row(UTF8_LCASE_COLLATION_NAME)
    )

    checkAnswer(
      sql(s"SELECT COLLATION((SELECT (SELECT 'inner' COLLATE UTF8_BINARY) || 'outer'))"),
      Row(UTF8_BINARY_COLLATION_NAME)
    )

    // Subqueries with mixed collations should follow collation precedence rules
    checkAnswer(
      sql(s"SELECT COLLATION((SELECT 'string1' COLLATE UTF8_LCASE || " +
        s"(SELECT 'string2' COLLATE UTF8_BINARY)))"),
      Row(UTF8_LCASE_COLLATION_NAME)
    )
  }

  testFixedPointAndSinglePass("in subquery expression") {
    val tableName = "subquery_tbl"
    withTable(tableName) {
      sql(s"""
        |CREATE TABLE $tableName (
        | c1 STRING COLLATE UTF8_LCASE,
        | c2 STRING COLLATE UNICODE
        |) USING $dataSource
        |""".stripMargin)

      sql(s"INSERT INTO $tableName VALUES ('a', 'A')")

      assertIndeterminateCollation(
        sql(s"""
          |SELECT * FROM $tableName
          |WHERE c1 IN (SELECT c2 FROM $tableName)
          |""".stripMargin))

      // this fails since subquery expression collation is implicit by default
      assertIndeterminateCollation(
        sql(s"""
          |SELECT * FROM $tableName
          |WHERE c1 IN (SELECT c2 collate unicode FROM $tableName)
          |""".stripMargin))

      checkAnswer(
        sql(s"""
          |SELECT COUNT(*) FROM $tableName
          |WHERE c1 collate utf8_lcase IN (SELECT c2 collate unicode FROM $tableName)
          |""".stripMargin),
        Seq(Row(1)))

      checkAnswer(
        sql(s"""
          |SELECT COUNT(*) FROM $tableName
          |WHERE c1 collate utf8_lcase IN (SELECT c2 FROM $tableName)
          |""".stripMargin),
        Seq(Row(1)))

      checkAnswer(
        sql(s"""
          |SELECT COUNT(*) FROM $tableName
          |WHERE c1 collate unicode IN (SELECT c2 FROM $tableName)
          |""".stripMargin),
        Seq(Row(0)))

      checkAnswer(
        sql(s"""
          |SELECT COUNT(*) FROM $tableName
          |WHERE c1 collate unicode IN (SELECT c2 FROM $tableName
          |  WHERE c2 collate unicode IN (SELECT c1 FROM $tableName))
          |""".stripMargin),
        Seq(Row(0)))
    }
  }

  testFixedPointAndSinglePass("scalar subquery") {
    val tableName = "scalar_subquery_tbl"
    withTable(tableName) {
      sql(s"""
        |CREATE TABLE $tableName (
        | c1 STRING COLLATE UTF8_LCASE,
        | c2 STRING COLLATE UNICODE
        |) USING $dataSource
        |""".stripMargin)

      sql(s"INSERT INTO $tableName VALUES ('a', 'A')")

      assertIndeterminateCollation(
        sql(s"""
          |SELECT * FROM $tableName
          |WHERE c1 = (SELECT MAX(c2) FROM $tableName)
          |""".stripMargin))

      checkAnswer(
        sql(s"""
          |SELECT COUNT(*) FROM $tableName
          |WHERE c1 collate utf8_lcase = (SELECT MAX(c2) collate unicode FROM $tableName)
          |""".stripMargin),
        Seq(Row(1)))

      checkAnswer(
        sql(s"""
          |SELECT COUNT(*) FROM $tableName
          |WHERE c1 collate utf8_lcase = (SELECT MAX(c2) FROM $tableName)
          |""".stripMargin),
        Seq(Row(1)))

      checkAnswer(
        sql(s"""
          |SELECT COUNT(*) FROM $tableName
          |WHERE c1 collate unicode = (SELECT MAX(c2) FROM $tableName)
          |""".stripMargin),
        Seq(Row(0)))
    }
  }

  test("struct test") {
    val tableName = "struct_tbl"
    val c1Collation = "UNICODE_CI"
    val c2Collation = "UNICODE"
    withTable(tableName) {
      sql(s"""
           |CREATE TABLE $tableName (
           |  c1 STRUCT<col1: STRING COLLATE $c1Collation>,
           |  c2 STRUCT<col1: STRUCT<col1: STRING COLLATE $c2Collation>>)
           |USING $dataSource
           |""".stripMargin)
      sql(s"INSERT INTO $tableName VALUES (named_struct('col1', 'a')," +
        s"named_struct('col1', named_struct('col1', 'c')))")

      checkAnswer(
        sql(s"SELECT COLLATION(c2.col1.col1 || 'a') FROM $tableName"),
        Seq(Row(UNICODE_COLLATION_NAME)))

      checkAnswer(
        sql(s"SELECT COLLATION(c1.col1 || 'a') FROM $tableName"),
        Seq(Row(UNICODE_CI_COLLATION_NAME)))

      checkAnswer(
        sql(s"SELECT COLLATION(c1.col1 || 'a' collate UNICODE) FROM $tableName"),
        Seq(Row(UNICODE_COLLATION_NAME)))

      checkAnswer(
        sql(s"SELECT COLLATION(struct('a').col1 || 'a' collate UNICODE) FROM $tableName"),
        Seq(Row(UNICODE_COLLATION_NAME)))

      checkAnswer(
        sql(s"SELECT COLLATION(struct('a' collate UNICODE).col1 || 'a') FROM $tableName"),
        Seq(Row(UNICODE_COLLATION_NAME)))

      checkAnswer(
        sql(s"SELECT COLLATION(struct('a').col1 collate UNICODE || 'a' collate UNICODE) " +
          s"FROM $tableName"),
        Seq(Row(UNICODE_COLLATION_NAME)))

      assertExplicitMismatch(
        sql(s"SELECT COLLATION(struct('a').col1 collate UNICODE || 'a' collate UTF8_LCASE) " +
          s"FROM $tableName"))

      assertExplicitMismatch(
        sql(s"SELECT COLLATION(struct('a' collate UNICODE).col1 || 'a' collate UTF8_LCASE) " +
          s"FROM $tableName"))
    }
  }

  test("array test") {
    val tableName = "array_tbl"
    val columnCollation = "UNICODE"
    val arrayCollation = "UNICODE_CI"
    withTable(tableName) {
      sql(s"""
           |CREATE TABLE $tableName (
           |  c1 STRING COLLATE $columnCollation,
           |  c2 ARRAY<STRING COLLATE $arrayCollation>)
           |USING $dataSource
           |""".stripMargin)

      sql(s"INSERT INTO $tableName VALUES ('a', array('b', 'c'))")

      checkAnswer(
        sql(s"SELECT collation(element_at(array('a', 'b' collate utf8_lcase), 1))"),
        Seq(Row(UTF8_LCASE_COLLATION_NAME)))

      assertExplicitMismatch(
        sql(s"SELECT collation(element_at(array('a' collate unicode, 'b' collate utf8_lcase), 1))")
      )

      checkAnswer(
        sql(s"SELECT collation(element_at(array('a', 'b' collate utf8_lcase), 1) || c1)" +
          s"from $tableName"),
        Seq(Row(UTF8_LCASE_COLLATION_NAME)))

      checkAnswer(
        sql(s"SELECT collation(element_at(array_append(c2, 'd'), 1)) FROM $tableName"),
        Seq(Row(UNICODE_CI_COLLATION_NAME))
      )

      checkAnswer(
        sql(s"SELECT collation(element_at(array_append(c2, 'd' collate utf8_lcase), 1))" +
          s"FROM $tableName"),
        Seq(Row(UTF8_LCASE_COLLATION_NAME))
      )
    }
  }

  test("array cast") {
    val tableName = "array_cast_tbl"
    val columnCollation = "UNICODE"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (c1 ARRAY<STRING COLLATE $columnCollation>) USING $dataSource")
      sql(s"INSERT INTO $tableName VALUES (array('a'))")

      checkAnswer(
        sql(s"SELECT COLLATION(c1[0]) FROM $tableName"),
        Seq(Row(UNICODE_COLLATION_NAME)))

      checkAnswer(
        sql(s"SELECT COLLATION(cast(c1 AS ARRAY<STRING>)[0]) FROM $tableName"),
        Seq(Row(UTF8_BINARY_COLLATION_NAME)))

      checkAnswer(
        sql(s"SELECT COLLATION(cast(c1 AS ARRAY<STRING COLLATE UTF8_LCASE>)[0]) FROM $tableName"),
        Seq(Row(UTF8_LCASE_COLLATION_NAME)))
    }
  }

  test("user defined cast") {
    val tableName = "dflt_coll_tbl"
    val columnCollation = UNICODE_COLLATION_NAME
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (c1 STRING COLLATE $columnCollation) USING $dataSource")
      sql(s"INSERT INTO $tableName VALUES ('a')")

      checkAnswer(
        sql(s"SELECT COLLATION(CAST(5 AS STRING)) FROM $tableName"),
        Seq(Row(UTF8_BINARY_COLLATION_NAME)))

      checkAnswer(
        sql(s"SELECT c1 = cast(5 AS STRING) FROM $tableName"),
        Seq(Row(false)))

      checkAnswer(
        sql(s"SELECT COLLATION(CAST(c1 AS STRING)) FROM $tableName"),
        Seq(Row(UTF8_BINARY_COLLATION_NAME)))

      checkAnswer(
        sql(s"SELECT c1 = cast(c1 as STRING COLLATE UNICODE) FROM $tableName"),
        Seq(Row(true)))

      checkAnswer(
        sql(s"SELECT c1 = cast(5 as STRING COLLATE UNICODE) FROM $tableName"),
        Seq(Row(false)))

      checkAnswer(
        sql(s"SELECT COLLATION(CAST(c1 collate UTF8_LCASE AS STRING)) FROM $tableName"),
        Seq(Row(UTF8_BINARY_COLLATION_NAME)))

      assertIndeterminateCollation(
        sql(s"SELECT c1 = CAST(c1 AS STRING) FROM $tableName"))

      assertIndeterminateCollation(
        sql(s"SELECT c1 = CAST(to_char(DATE'2016-04-08', 'y') AS STRING) FROM $tableName"))
    }
  }

  testFixedPointAndSinglePass("variant_get with a collated target type has implicit strength") {
    val tableName = "variant_get_tbl"
    val viewName = "variant_get_view"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (id INT, c STRING COLLATE UNICODE_CI, p STRING, v VARIANT) " +
        s"USING $dataSource")
      sql(
        s"""
           |INSERT INTO $tableName SELECT id, 'OPEN', 'OPEN', parse_json(j) FROM VALUES
           |  (1, '{"s": "Open", "a": ["Open"]}'),
           |  (2, '{"s": "open", "a": ["open"]}'),
           |  (3, '{"s": "closed", "a": ["closed"]}') AS t(id, j)
           |""".stripMargin)

      Seq("variant_get", "try_variant_get").foreach { fn =>
        val lcase = s"$fn(v, '$$.s', 'STRING COLLATE UTF8_LCASE')"
        val lcaseMap = s"$fn(v, '$$', 'MAP<STRING, STRING COLLATE UTF8_LCASE>')"
        val mixedStruct = s"$fn(v, '$$', 'STRUCT<s: STRING, t: STRING COLLATE UTF8_LCASE>')"
        checkAnswer(
          sql(s"SELECT DISTINCT COLLATION($lcase || 'a') FROM $tableName"),
          Row(UTF8_LCASE_COLLATION_NAME))

        Seq(
          s"$lcase = 'OPEN'",
          s"$lcase IN ('OPEN', 'x')",
          s"startswith($lcase, 'OP')",
          s"array_contains($fn(v, '$$.a', 'ARRAY<STRING COLLATE UTF8_LCASE>'), 'OPEN')",
          s"$fn(v, '$$', 'STRUCT<s: STRING COLLATE UTF8_LCASE>').s = 'OPEN'",
          s"$lcaseMap['s'] = 'OPEN'",
          s"element_at($lcaseMap, 's') = 'OPEN'",
          // The collation of the path does not take part.
          s"$fn(v, '$$.s' COLLATE UNICODE, 'STRING COLLATE UTF8_LCASE') = 'OPEN'").foreach { cond =>
          checkAnswer(sql(s"SELECT id FROM $tableName WHERE $cond"), Seq(Row(1), Row(2)))
        }

        // The UTF8_BINARY field of a partly collated struct stays UTF8_BINARY.
        checkAnswer(sql(s"SELECT id FROM $tableName WHERE $mixedStruct.s = 'OPEN'"), Seq.empty)

        checkAnswer(
          sql(s"SELECT id FROM $tableName WHERE $lcase = 'Open' COLLATE UTF8_BINARY"),
          Seq(Row(1)))

        // Like a column of the target type, it conflicts with other implicit collations.
        Seq(
          s"$lcase = c",
          s"$lcase = p",
          s"$lcase IN (p, 'x')",
          s"$fn(v, '$$.s', 'STRING COLLATE UTF8_BINARY') = c",
          s"$mixedStruct.s = c",
          s"$lcase || p = 'OPEN'",
          s"(CASE WHEN id = 1 THEN $lcase ELSE p END) = 'OPEN'",
          // A cast from VARIANT keeps the Cast rule: default strength, so it conflicts with a
          // literal of another collation.
          s"CAST($fn(v, '$$.s') AS STRING COLLATE UTF8_LCASE) = 'OPEN'",
          s"v:s::STRING COLLATE UTF8_LCASE = 'OPEN'").foreach { cond =>
          assertIndeterminateCollation(sql(s"SELECT id FROM $tableName WHERE $cond"))
        }
        // Combining them gives an indeterminate collation that fails when the result is stored.
        withTable("variant_get_ctas") {
          assertIndeterminateCollation(sql(s"CREATE TABLE variant_get_ctas USING $dataSource " +
            s"AS SELECT coalesce($lcase, p) AS s FROM $tableName"))
        }

        // A target without an explicit collation keeps default strength.
        Seq(
          s"$fn(v, '$$.s', 'STRING') = c",
          s"array_contains($fn(v, '$$.a', 'ARRAY<STRING>'), c)",
          s"CAST($fn(v, '$$.s') AS STRING) = c",
          s"v:s::STRING = c").foreach { cond =>
          checkAnswer(sql(s"SELECT id FROM $tableName WHERE $cond"), Seq(Row(1), Row(2)))
        }

        // Under a default collation, an explicit UTF8_BINARY target keeps UTF8_BINARY, and plain
        // targets keep default strength, through the recolored path or the rewritten cast type.
        withView(viewName) {
          sql(
            s"""
               |CREATE VIEW $viewName DEFAULT COLLATION UTF8_LCASE AS SELECT
               |  $fn(v, '$$.s', 'STRING') = 'OPEN' AS plain,
               |  $fn(v, '$$.s', 'STRING COLLATE UTF8_BINARY') = 'OPEN' AS binary,
               |  v:s::STRING = 'OPEN' AS plain_cast,
               |  $fn(v, '$$.s', 'STRING') = c AS plain_col,
               |  v:s::STRING = c AS plain_cast_col
               |FROM $tableName WHERE id = 1
               |""".stripMargin)
          checkAnswer(sql(s"SELECT * FROM $viewName"), Row(true, false, true, true, true))
        }
      }
    }
  }

  testFixedPointAndSinglePass("collated JSON RETURNING types have implicit strength") {
    val tableName = "json_returning_tbl"
    val viewName = "json_returning_view"
    def jsonFns(json: String, value: String, returning: String): Seq[String] = Seq(
      s"JSON_VALUE($json, '$$.s' RETURNING $returning)",
      s"JSON_QUERY($json, '$$.o' RETURNING $returning)",
      s"JSON_ARRAY($value RETURNING $returning)",
      s"JSON_OBJECT('k' VALUE $value RETURNING $returning)")
    val jsonLit = """'{"s": "Open", "o": {"k": "Open"}}'"""
    val lcase = "STRING COLLATE UTF8_LCASE"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (id INT, c STRING COLLATE UNICODE_CI, p STRING, j STRING) " +
        s"USING $dataSource")
      sql(
        s"""
           |INSERT INTO $tableName SELECT id, 'OPEN', 'OPEN', j FROM VALUES
           |  (1, '{"s": "Open", "o": {"k": "Open"}}'),
           |  (2, '{"s": "open", "o": {"k": "open"}}'),
           |  (3, '{"s": "closed", "o": {"k": "closed"}}') AS t(id, j)
           |""".stripMargin)

      jsonFns("j", "get_json_object(j, '$.s')", lcase).foreach { fn =>
        checkAnswer(
          sql(s"SELECT DISTINCT COLLATION($fn || 'a') FROM $tableName"),
          Row(UTF8_LCASE_COLLATION_NAME))
        checkAnswer(
          sql(s"SELECT id FROM $tableName WHERE contains($fn, 'OPEN')"), Seq(Row(1), Row(2)))
        Seq(s"$fn = c", s"$fn = p").foreach { cond =>
          assertIndeterminateCollation(sql(s"SELECT id FROM $tableName WHERE $cond"))
        }
      }
      jsonFns(jsonLit, "'Open'", lcase).foreach { fn =>
        checkAnswer(sql(s"SELECT contains($fn, 'OPEN')"), Row(true))
      }
      jsonFns("j", "get_json_object(j, '$.s')", "STRING COLLATE UTF8_BINARY").foreach { fn =>
        assertIndeterminateCollation(sql(s"SELECT id FROM $tableName WHERE $fn = c"))
      }

      // A plain RETURNING type keeps default strength, so the column collation wins.
      jsonFns(jsonLit, "'Open'", "STRING").foreach { fn =>
        checkAnswer(sql(s"SELECT DISTINCT contains($fn, c) FROM $tableName"), Row(true))
      }

      // Under a default collation, an explicit UTF8_BINARY RETURNING type keeps UTF8_BINARY.
      withView(viewName) {
        val columns = Seq("STRING", "STRING COLLATE UTF8_BINARY")
          .flatMap(jsonFns(jsonLit, "'Open'", _))
          .zipWithIndex
          .map { case (fn, i) => s"contains($fn, 'OPEN') AS c$i" }
        sql(s"CREATE VIEW $viewName DEFAULT COLLATION UTF8_LCASE AS SELECT " +
          columns.mkString(", "))
        checkAnswer(
          sql(s"SELECT * FROM $viewName"),
          Row(Seq.fill(4)(true) ++ Seq.fill(4)(false): _*))
      }
    }
  }

  test("str fns without params have default strength") {
    val tableName = "str_fns_tbl"
    val columnCollation = "UNICODE"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (c1 STRING COLLATE $columnCollation) USING $dataSource")
      sql(s"INSERT INTO $tableName VALUES ('a')")

      checkAnswer(
        sql(s"SELECT COLLATION('a' collate utf8_lcase || current_database()) FROM $tableName"),
        Seq(Row(UTF8_LCASE_COLLATION_NAME)))

      checkAnswer(
        sql(s"SELECT COLLATION(c1 || current_database()) FROM $tableName"),
        Seq(Row(UNICODE_COLLATION_NAME)))

      checkAnswer(
        sql(s"SELECT COLLATION('a' || current_database()) FROM $tableName"),
        Seq(Row(UTF8_BINARY_COLLATION_NAME)))
    }
  }

  test("functions that contain both string and non string params") {
    checkAnswer(
      sql(s"SELECT COLLATION(elt(2, 'a', 'b'))"),
      Row(UTF8_BINARY_COLLATION_NAME))

    checkAnswer(
      sql(s"SELECT COLLATION(elt(2, 'a' collate UTF8_LCASE, 'b'))"),
      Row(UTF8_LCASE_COLLATION_NAME))

    assertExplicitMismatch(
      sql(s"SELECT COLLATION(elt(2, 'a' collate UTF8_LCASE, 'b' collate UNICODE))"))
  }

  test("named_struct names and values") {
    checkAnswer(
      sql(s"SELECT named_struct('name1', 'value1', 'name2', 'value2')"),
      Row(Row("value1", "value2")))

    checkAnswer(
      sql(s"SELECT named_struct" +
        s"('name1' collate unicode, 'value1', 'name2' collate unicode, 'value2')"),
      Row(Row("value1", "value2")))

    checkAnswer(
      sql(s"SELECT named_struct" +
        s"('name1', 'value1' collate unicode, 'name2', 'value2' collate unicode)"),
      Row(Row("value1", "value2")))

    checkAnswer(
      sql(s"SELECT named_struct('name1' collate utf8_lcase, 'value1' collate unicode," +
        s"'name2' collate utf8_lcase, 'value2' collate unicode)"),
      Row(Row("value1", "value2")))

    checkAnswer(
      sql(s"SELECT named_struct" +
        s"('name1' collate unicode, 'value1', 'name2' collate utf8_lcase, 'value2')"),
      Row(Row("value1", "value2")))

    checkAnswer(
      sql(s"SELECT named_struct" +
        s"('name1', 'value1' collate unicode, 'name2', 'value2' collate utf8_lcase)"),
      Row(Row("value1", "value2")))
  }

  test("coercing structs") {
    assertQuerySchema(
      sql(s"SELECT array(struct(1, 'a'), struct(2, 'b' collate utf8_lcase))"),
      ArrayType(
        StructType(
          Seq(StructField("col1", IntegerType), StructField("col2", StringType("UTF8_LCASE"))))))

    assertQuerySchema(
      sql(s"SELECT array(struct(1, 'a' collate utf8_lcase), struct(2, 'b' collate utf8_lcase))"),
      ArrayType(
        StructType(
          Seq(StructField("col1", IntegerType), StructField("col2", StringType("UTF8_LCASE"))))))

    assertExplicitMismatch(
      sql(s"SELECT array(struct(1, 'a' collate utf8_lcase), struct(2, 'b' collate unicode))"))

    checkAnswer(sql(s"""
           |SELECT array(struct(1, c1), struct(2, c2 as c1))
           |FROM VALUES ('a' collate unicode, 'b' collate utf8_lcase) AS t(c1, c2)
           |""".stripMargin),
      Seq(Row(Seq(Row(1, "a"), Row(2, "b")))))

    assertIndeterminateCollation(sql(s"""
           |SELECT struct(1, 'A' as c1) = array(struct(1, c1), struct(2, c2 as c1))[0]
           |FROM VALUES ('a' collate unicode, 'b' collate utf8_lcase) AS t(c1, c2)
           |""".stripMargin))
  }

  test("coercing maps") {
    assertQuerySchema(
      sql(s"SELECT map('key1', 'val1', 'key2', 'val2')"),
      MapType(StringType, StringType))

    assertQuerySchema(
      sql(s"SELECT map('key1' collate utf8_lcase, 'val1', 'key2', 'val2' collate unicode)"),
      MapType(StringType("UTF8_LCASE"), StringType("UNICODE")))

    assertQuerySchema(
      sql(s"SELECT ARRAY(map('key1', 'val1'), map('key2' collate UNICODE, 'val2'))"),
      ArrayType(MapType(StringType("UNICODE"), StringType)))

    assertExplicitMismatch(
      sql(s"SELECT map('key1', 'val1' collate utf8_lcase, 'key2', 'val2' collate unicode)"))
  }

  test("user defined cast on maps") {
    checkAnswer(
      sql(s"""
        |SELECT map_contains_key(
        |  map('a' collate utf8_lcase, 'b'),
        |  'A' collate utf8_lcase)
        |""".stripMargin),
      Seq(Row(true)))

    checkAnswer(
      sql(s"""
        |SELECT map_contains_key(
        |  CAST(map('a' collate utf8_lcase, 'b') AS MAP<STRING, STRING>),
        |  'A')
        |""".stripMargin),
      Seq(Row(false)))

    checkAnswer(
      sql(s"""
        |SELECT map_contains_key(
        |  CAST(map('a' collate utf8_lcase, 'b') AS MAP<STRING COLLATE UNICODE, STRING>),
        |  'A' COLLATE UNICODE)
        |""".stripMargin),
      Seq(Row(false)))
  }

  test("maps of structs") {
    assertQuerySchema(
      sql(s"SELECT map('key1', struct(1, 'a' collate unicode), 'key2', struct(2, 'b'))"),
      MapType(
        StringType,
        StructType(
          Seq(StructField("col1", IntegerType), StructField("col2", StringType("UNICODE"))))))

    checkAnswer(
      sql(
        s"SELECT map('key1', struct(1, 'a' collate unicode_ci)," +
          s"'key2', struct(2, 'b'))['key1'].col2 = 'A'"),
      Seq(Row(true)))
  }

  test("coercing arrays") {
    assertQuerySchema(sql(s"SELECT array('a', 'b')"), ArrayType(StringType))

    assertQuerySchema(
      sql(s"SELECT array('a' collate utf8_lcase, 'b')"),
      ArrayType(StringType("UTF8_LCASE")))

    assertQuerySchema(
      sql(s"SELECT array('a' collate utf8_lcase, 'b' collate utf8_lcase)"),
      ArrayType(StringType("UTF8_LCASE")))

    assertExplicitMismatch(sql(s"SELECT array('a' collate utf8_lcase, 'b' collate unicode)"))

    assertQuerySchema(
      sql(s"SELECT array(array('a', 'b'), array('c' collate utf8_lcase, 'd'))"),
      ArrayType(ArrayType(StringType("UTF8_LCASE"))))

    checkAnswer(
      sql(s"SELECT array('a', 'b') = array('A' collate utf8_lcase, 'B')"),
      Seq(Row(true)))

    checkAnswer(
      sql(s"SELECT array('a', 'b')[0] = array('A' collate utf8_lcase, 'B')[1]"),
      Seq(Row(false)))

    assertExplicitMismatch(
      sql(s"SELECT array('a', 'b' collate unicode) = array('A' collate utf8_lcase, 'B')"))
  }

  test("user defined cast on arrays") {
    checkAnswer(
      sql(s"""
        |SELECT array_contains(
        |  array('a', 'b' collate utf8_lcase),
        |  'A')
        |""".stripMargin),
      Seq(Row(true)))

    // should be false because ARRAY<STRING> should take precedence
    // over UTF8_LCASE in array creation
    checkAnswer(
      sql(s"""
        |SELECT array_contains(
        |  CAST(array('a', 'b' collate utf8_lcase) AS ARRAY<STRING>),
        |  'A')
        |""".stripMargin),
      Seq(Row(false)))

    checkAnswer(
      sql(s"""
        |SELECT array_contains(
        |  CAST(array('a', 'b' collate utf8_lcase) AS ARRAY<STRING COLLATE UNICODE>),
        |  'A')
        |""".stripMargin),
      Seq(Row(false)))

    checkAnswer(
      sql(s"""
        |SELECT array_contains(
        |  CAST(array('a', 'b' collate utf8_lcase) AS ARRAY<STRING COLLATE UNICODE>),
        |  'A' collate unicode)
        |""".stripMargin),
      Seq(Row(false)))
  }

  test("array of structs") {
    assertQuerySchema(
      sql(s"SELECT array(struct(1, 'a' collate unicode), struct(2, 'b'))[0]"),
      StructType(
        Seq(StructField("col1", IntegerType), StructField("col2", StringType("UNICODE")))))

    checkAnswer(
      sql(s"SELECT array(struct(1, 'a' collate unicode_ci), struct(2, 'b'))[0].col2 = 'A'"),
      Seq(Row(true)))
  }

  test("coercing deeply nested complex types") {
    assertQuerySchema(
      sql(s"""
           |SELECT struct(
           |  struct(1, 'nested' collate unicode),
           |  array(
           |    struct(1, 'a' collate utf8_lcase),
           |    struct(2, 'b' collate utf8_lcase)
           |  )
           |)
           |""".stripMargin),
      StructType(
        Seq(
          StructField(
            "col1",
            StructType(
              Seq(StructField("col1", IntegerType), StructField("col2", StringType("UNICODE"))))),
          StructField(
            "col2",
            ArrayType(
              StructType(Seq(
                StructField("col1", IntegerType),
                StructField("col2", StringType("UTF8_LCASE")))))))))

    assertQuerySchema(
      sql(s"""
           |SELECT struct(
           |  struct(
           |    array(
           |      map('key1' collate utf8_lcase, 'val1',
           |          'key2', 'val2'),
           |      map('key3', 'val3' collate unicode)
           |    )
           |  ),
           |  42
           |)
           |""".stripMargin),
      StructType(
        Seq(
          StructField(
            "col1",
            StructType(
              Seq(StructField(
                "col1",
                ArrayType(MapType(StringType("UTF8_LCASE"), StringType("UNICODE"))))))),
          StructField("col2", IntegerType))))
  }

  test("access collated map via literal") {
    val tableName = "map_with_lit"

    def selectQuery(condition: String): DataFrame =
      sql(s"SELECT c1 FROM $tableName WHERE $condition = 'B'")

    withTable(tableName) {
      withSQLConf(SQLConf.ALLOW_COLLATIONS_IN_MAP_KEYS.key -> "true") {
        sql(
          s"""
             |CREATE TABLE $tableName (
             |  c1 MAP<STRING COLLATE UNICODE_CI, STRING COLLATE UNICODE_CI>,
             |  c2 STRING
             |) USING $dataSource
             |""".stripMargin)

        sql(s"INSERT INTO $tableName VALUES (map('a', 'b'), 'a')")

        Seq("c1['A']",
          "c1['A' COLLATE UNICODE_CI]",
          "c1[c2 COLLATE UNICODE_CI]").foreach { condition =>
          checkAnswer(selectQuery(condition), Seq(Row(Map("a" -> "b"))))
        }

        Seq(
          // different explicit collation
          "c1['A' COLLATE UNICODE]",
          // different implicit collation
          "c1[c2]").foreach { condition =>
          assertThrowsError(selectQuery(condition), "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE")
        }
      }
    }
  }

  test("coercing struct fields with differing non-string types") {
    val left = "named_struct('s', 'a' collate utf8_lcase, 'n', 1)"
    val right = "named_struct('s', 'A', 'n', cast(1 as bigint))"
    val resultType = StructType(Seq(
      StructField("s", StringType("UTF8_LCASE")),
      StructField("n", LongType)))

    Seq("false", "true").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        assertQuerySchema(sql(s"SELECT coalesce($left, $right)"), resultType)
        assertQuerySchema(sql(s"SELECT if(true, $left, $right)"), resultType)
        assertQuerySchema(
          sql(s"SELECT CASE WHEN true THEN $left ELSE $right END"), resultType)
        assertQuerySchema(sql(s"SELECT array($left, $right)"), ArrayType(resultType))

        checkAnswer(sql(s"SELECT coalesce($left, $right)"), Row(Row("a", 1L)))
        checkAnswer(sql(s"SELECT if(true, $left, $right)"), Row(Row("a", 1L)))
        checkAnswer(
          sql(s"SELECT CASE WHEN true THEN $left ELSE $right END"), Row(Row("a", 1L)))
        checkAnswer(
          sql(s"SELECT array($left, $right)"),
          Row(Seq(Row("a", 1L), Row("A", 1L))))
        checkAnswer(sql(s"SELECT $left = $right"), Row(true))
        checkAnswer(sql(s"SELECT $left IN ($right)"), Row(true))

        val lagQuery = """
          |SELECT lag(v, 1, named_struct('s', 'C' collate utf8_lcase, 'n', cast(2 as bigint)))
          |  OVER (ORDER BY k)
          |FROM VALUES
          |  (1, named_struct('s', 'a', 'n', 1)),
          |  (2, named_struct('s', 'b', 'n', 2)) AS t(k, v)
          |""".stripMargin
        val leadQuery = """
          |SELECT lead(v, 1, named_struct('s', 'C' collate utf8_lcase, 'n', cast(2 as bigint)))
          |  OVER (ORDER BY k)
          |FROM VALUES
          |  (1, named_struct('s', 'a', 'n', 1)),
          |  (2, named_struct('s', 'b', 'n', 2)) AS t(k, v)
          |""".stripMargin
        if (ansi == "true") {
          val lag = sql(lagQuery)
          val lead = sql(leadQuery)
          val windowType = StructType(Seq(
            StructField("s", StringType("UTF8_LCASE")),
            StructField("n", IntegerType)))
          assertQuerySchema(lag, windowType)
          assertQuerySchema(lead, windowType)
          checkAnswer(lag, Seq(Row(Row("C", 2)), Row(Row("a", 1))))
          checkAnswer(lead, Seq(Row(Row("b", 2)), Row(Row("C", 2))))
        } else {
          // Without ANSI, implicit casts do not convert a STRUCT default to the input type, with
          // or without collations, so the BIGINT field fails the type check.
          assertThrowsError(sql(lagQuery), "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE")
          assertThrowsError(sql(leadQuery), "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE")
        }
      }
    }
  }

  test("coercing structs containing OBJECT fields") {
    Seq("false", "true").foreach { ansi =>
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> ansi,
          SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
        val query = sql("""
          |SELECT coalesce(
          |  named_struct(
          |    'obj', object('n', 1, 's', 'x' collate utf8_lcase),
          |    's', 'a' collate utf8_lcase, 'n', 1),
          |  named_struct(
          |    'obj', object('n', 2, 's', c),
          |    's', 'A', 'n', cast(2 as bigint)))
          |FROM (SELECT 'y' collate utf8_lcase AS c)
          |""".stripMargin)
        val resultType = query.schema.fields.head.dataType.asInstanceOf[StructType]
        assert(resultType.fields(1).dataType === StringType("UTF8_LCASE"))
        assert(resultType.fields(2).dataType === LongType)
        assert(resultType.fields.head.dataType.isInstanceOf[SqlObjectType])
      }
    }
  }

  testFixedPointAndSinglePass("widening map keys does not give a map constructor a context") {
    // The constructor has no context, as on master. When it is first, the result is false with
    // either key type. Reversing the operands is rejected, as on master for the BIGINT key.
    Seq("false", "true").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        for (key <- Seq("1", "1L")) {
          val mapStruct = s"struct(map($key, 'a' COLLATE UTF8_LCASE))"
          val other = "CAST(NULL AS STRUCT<col1: MAP<BIGINT, STRING>>)"
          val value = s"coalesce($mapStruct, $other).col1[1L]"
          Seq(s"$value = 'A'", s"'A' = $value").foreach { comparison =>
            checkAnswer(sql(s"SELECT $comparison"), Row(false))
          }
          val reversed = s"coalesce($other, $mapStruct).col1[1L]"
          Seq(s"$reversed = 'A'", s"'A' = $reversed").foreach { comparison =>
            assertDataTypeMismatch(sql(s"SELECT $comparison"))
          }
        }
      }
    }
  }

  testFixedPointAndSinglePass("map projections keep the collation of the other argument") {
    Seq("false", "true").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        val joined = "array_join(map_values(map(1, 'a')), 'x' COLLATE UTF8_LCASE)"
        Seq(s"$joined = 'A'", s"'A' = $joined").foreach { comparison =>
          checkAnswer(sql(s"SELECT $comparison"), Row(true))
        }
        checkAnswer(
          sql("SELECT array_contains(map_values(map(1, 'a')), 'A' COLLATE UTF8_LCASE)"),
          Row(true))
      }
    }
  }

  testFixedPointAndSinglePass("map projections in the DataFrame API keep the collation") {
    Seq("false", "true").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        val df = spark.range(1).select(
          array_contains(map_values(map(lit(1), lit("a"))), collate(lit("A"), "UTF8_LCASE")))
        checkAnswer(df, Row(true))
      }
    }
  }

  testFixedPointAndSinglePass("mixed map constructors are rejected in both operand orders") {
    Seq("false", "true").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        val fromArrays = "struct(map_from_arrays(array(1), array('a' COLLATE UTF8_LCASE)))"
        val constructor = "struct(map(1L, 'a'))"
        Seq((fromArrays, constructor), (constructor, fromArrays)).foreach {
          case (left, right) =>
            assertDataTypeMismatch(sql(s"SELECT coalesce($left, $right).col1[1L] = 'A'"))
            assertDataTypeMismatch(sql(s"SELECT 'A' = coalesce($left, $right).col1[1L]"))
        }
      }
    }
  }

  testFixedPointAndSinglePass("explicit collations in different struct fields conflict") {
    Seq("false", "true").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        // Each operand supplies the explicit collation of a different field, and the widening of
        // the last field must not turn the explicit strength of an unchanged field into implicit.
        Seq(
          ("struct('a' COLLATE UTF8_LCASE, 'b', 1)", "struct('a', 'b' COLLATE UTF8_LCASE, 1L)"),
          ("struct('a' COLLATE UTF8_LCASE, 'b', 1)", "struct('a', 'b', 1L)")
        ).foreach { case (first, second) =>
          Seq((first, second), (second, first)).foreach { case (left, right) =>
            val value = s"coalesce($left, $right).col1"
            Seq(s"$value = 'A' COLLATE UNICODE", s"'A' COLLATE UNICODE = $value").foreach {
              comparison => assertExplicitMismatch(sql(s"SELECT $comparison"))
            }
          }
        }

        // The explicit collation of the second field of the second operand reaches the result.
        val implicitFields = "struct('a', 'b', 1)"
        val explicitSecond = "struct('a', 'b' COLLATE UTF8_LCASE, 1L)"
        Seq((implicitFields, explicitSecond), (explicitSecond, implicitFields)).foreach {
          case (left, right) =>
            val value = s"coalesce($left, $right).col2"
            Seq(s"$value = 'B' COLLATE UNICODE", s"'B' COLLATE UNICODE = $value").foreach {
              comparison => assertExplicitMismatch(sql(s"SELECT $comparison"))
            }
        }

        // A changed string position gets implicit strength, so an explicit UNICODE wins.
        val first = "struct('a' COLLATE UTF8_LCASE, 'b', 1)"
        val second = "named_struct('col1', 'a', 'col2', t.b, 'col3', 1L)"
        Seq((first, second), (second, first)).foreach { case (left, right) =>
          val value = s"coalesce($left, $right).col2"
          Seq(s"$value = 'B' COLLATE UNICODE", s"'B' COLLATE UNICODE = $value").foreach {
            comparison =>
              checkAnswer(sql(s"SELECT $comparison FROM (SELECT 'b' COLLATE UTF8_LCASE b) t"),
                Row(false))
          }
        }
      }
    }
  }

  testFixedPointAndSinglePass("analyzer-added casts preserve unchanged scalar string context") {
    Seq("false", "true").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        Seq(false, true).foreach { reverse =>
          def compare(left: Cast, right: Collate): EqualTo = {
            if (reverse) EqualTo(right, left) else EqualTo(left, right)
          }
          val lcase = Collate(Literal("a"), ResolvedCollation("UTF8_LCASE"))
          val unicode = Collate(Literal("A"), ResolvedCollation("UNICODE"))
          val unchanged = Cast(lcase, lcase.dataType)
          val error = intercept[SparkThrowable] {
            CollationTypeCoercion(compare(unchanged, unicode))
          }
          assert(error.getCondition === "COLLATION_MISMATCH.EXPLICIT")

          val changed = Cast(lcase, StringType)
          val userCast = Cast(lcase, lcase.dataType)
          userCast.setTagValue(Cast.USER_SPECIFIED_CAST, ())
          val functionCast = Cast(lcase, lcase.dataType)
          functionCast.setTagValue(Cast.FUNCTION_CAST, ())
          Seq(changed, userCast, functionCast).foreach { cast =>
            val coerced = CollationTypeCoercion(compare(cast, unicode))
            assert(coerced.children.forall(_.dataType == StringType("UNICODE")))
          }
        }
      }
    }
  }

  testFixedPointAndSinglePass("populated OBJECT operands with differing fields are rejected") {
    Seq("false", "true").foreach { ansi =>
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> ansi,
          SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
        val first = "object('n', 1, 's', 'a' COLLATE UTF8_LCASE)"
        val second = "object('n', 1L, 's', 'A')"
        Seq((first, second), (second, first)).foreach { case (left, right) =>
          assertThrowsError(
            sql(s"SELECT $left = $right"), "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES")
        }
      }
    }
  }

  testFixedPointAndSinglePass("widening sibling fields preserves collation strength") {
    Seq("false", "true").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        for (number <- Seq("1", "2", "2L")) {
          val strong = "struct('a' COLLATE UTF8_LCASE, 1)"
          val weak = s"struct('x', $number)"
          Seq((strong, weak, true), (weak, strong, false)).foreach {
            case (left, right, expected) =>
              val value = s"coalesce($left, $right).col1"
              Seq(s"$value = c", s"c = $value").foreach { comparison =>
                checkAnswer(sql(s"SELECT $comparison FROM VALUES ('A') AS t(c)"), Row(expected))
              }
              Seq(s"$value = 'A' COLLATE UNICODE", s"'A' COLLATE UNICODE = $value")
                .foreach(comparison => assertExplicitMismatch(sql(s"SELECT $comparison")))
          }
        }

        // The same rule also preserves explicit strength when both fields already have the same
        // collation and the second field comes from a column with implicit strength.
        val explicit = "struct('a' COLLATE UTF8_LCASE, 1)"
        for (number <- Seq("2", "2L")) {
          val implicitValue = s"named_struct('col1', t.s, 'col2', $number)"
          Seq((explicit, implicitValue, true), (implicitValue, explicit, false)).foreach {
            case (left, right, expected) =>
              val value = s"coalesce($left, $right).col1"
              val from = "FROM (SELECT 'x' COLLATE UTF8_LCASE s, 'A' c) t"
              Seq(s"$value = t.c", s"t.c = $value").foreach { comparison =>
                checkAnswer(sql(s"SELECT $comparison $from"), Row(expected))
              }
          }
        }

        // User-written casts remain collation sources even when only the sibling changes.
        val userCast = "CAST(struct('a' COLLATE UTF8_LCASE, 1) AS " +
          "STRUCT<col1: STRING COLLATE UTF8_LCASE, col2: BIGINT>)"
        Seq(s"$userCast.col1 = c", s"c = $userCast.col1").foreach { comparison =>
          assertThrowsError(
            sql(s"SELECT $comparison FROM VALUES ('A') AS t(c)"),
            "INDETERMINATE_COLLATION_IN_EXPRESSION")
        }
        val changedCast = "CAST('a' COLLATE UTF8_LCASE AS STRING COLLATE UTF8_BINARY)"
        checkAnswer(sql(s"SELECT $changedCast = 'A'"), Row(false))
        checkAnswer(sql(s"SELECT 'A' = $changedCast"), Row(false))
      }
    }
  }

  testFixedPointAndSinglePass("coercing differing fields inside OBJECT operands") {
    Seq("false", "true").foreach { ansi =>
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> ansi,
          SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
        val obj = "object('n', 1, 's', 'a' COLLATE UTF8_LCASE)"
        val other = "CAST(NULL AS OBJECT<n: BIGINT, s: STRING>)"
        Seq((obj, other), (other, obj)).foreach { case (left, right) =>
          checkAnswer(sql(s"SELECT $left = $right"), Row(null))
        }
      }
    }
  }

  test("coercing CHAR and VARCHAR fields with differing non-string types") {
    Seq("false", "true").foreach { ansi =>
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> ansi,
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
          SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
        val query = sql("""
          |SELECT coalesce(
          |  named_struct('s', cast('a' as char(2)) collate utf8_lcase, 'n', 1),
          |  named_struct('s', cast('A' as varchar(4)), 'n', cast(1 as bigint)))
          |""".stripMargin)
        val resultType = query.schema.fields.head.dataType.asInstanceOf[StructType]
        val stringType = resultType.fields.head.dataType.asInstanceOf[StringType]
        assert(stringType.collationName === "UTF8_LCASE")
        assert(resultType.fields(1).dataType === LongType)
      }
    }
  }

  testFixedPointAndSinglePass("coercing nested structs gives the same result in both orders") {
    // Pairs of a weaker operand and an operand with an explicit UTF8_LCASE collation.
    val operands = Seq(
      "struct(struct('a'))" -> "struct(struct('A' collate utf8_lcase))",
      "named_struct('a', named_struct('b', named_struct('c', 'a')))" ->
        "named_struct('a', named_struct('b', named_struct('c', 'A' collate utf8_lcase)))",
      "named_struct('a', array('a', 'b'))" ->
        "named_struct('a', array('A' collate utf8_lcase, 'B'))",
      "named_struct('a', array(array('a')), 'n', 1)" ->
        "named_struct('a', array(array('A' collate utf8_lcase)), 'n', cast(1 as bigint))",
      "named_struct('a', array(named_struct('s', 'a', 'n', 1)))" ->
        ("named_struct('a', array(named_struct('s', 'A' collate utf8_lcase, " +
          "'n', cast(1 as bigint))))"))

    Seq("false", "true").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        operands.foreach { case (weak, strong) =>
          Seq((weak, strong), (strong, weak)).foreach { case (left, right) =>
            checkAnswer(sql(s"SELECT $left = $right"), Row(true))
            checkAnswer(sql(s"SELECT $left IN ($right)"), Row(true))
            checkAnswer(sql(s"SELECT $left <=> $right"), Row(true))
          }
        }
      }
    }
  }

  test("coercing nested array and map fields in structs in both operand orders") {
    val element = StructType(Seq(
      StructField("s", StringType("UTF8_LCASE")),
      StructField("n", LongType)))
    val arrayType = StructType(Seq(StructField("values", ArrayType(element))))
    val mapType = StructType(Seq(StructField("values", MapType(StringType, element))))
    val stringMapType = StructType(Seq(
      StructField("m", MapType(StringType("UTF8_LCASE"), StringType("UTF8_LCASE")))))

    // Pairs of a weaker operand, a strong operand with an explicit UTF8_LCASE collation, the
    // expected common type, and whether the case needs collations in map keys.
    val cases = Seq(
      ("named_struct('values', array(named_struct('s', 'A', 'n', cast(1 as bigint))))",
        "named_struct('values', array(named_struct('s', 'a' collate utf8_lcase, 'n', 1)))",
        arrayType, false),
      ("named_struct('values', map('k', named_struct('s', 'A', 'n', cast(1 as bigint))))",
        "named_struct('values', map('k', named_struct('s', 'a' collate utf8_lcase, 'n', 1)))",
        mapType, false),
      ("named_struct('m', map('k', 'v'))",
        "named_struct('m', map('K' collate utf8_lcase, 'V' collate utf8_lcase))",
        stringMapType, true))

    Seq("false", "true").foreach { ansi =>
      cases.foreach { case (weak, strong, expectedType, collatedMapKeys) =>
        // Pin the default map-key setting for the cases that do not need collated keys.
        withSQLConf(
            SQLConf.ANSI_ENABLED.key -> ansi,
            SQLConf.ALLOW_COLLATIONS_IN_MAP_KEYS.key -> collatedMapKeys.toString) {
          Seq((weak, strong), (strong, weak)).foreach { case (left, right) =>
            assertQuerySchema(sql(s"SELECT coalesce($left, $right)"), expectedType)
            assertQuerySchema(sql(s"SELECT if(true, $left, $right)"), expectedType)
            assertQuerySchema(sql(s"SELECT array($left, $right)"), ArrayType(expectedType))
          }
        }
      }
    }
  }

  test("conflicting collations in struct fields fail in both operand orders") {
    val explicitConflicts = Seq(
      "named_struct('a', array('a' collate unicode))" ->
        "named_struct('a', array('A' collate utf8_lcase))",
      "named_struct('a', array('a' collate unicode), 'n', 1)" ->
        "named_struct('a', array('A' collate utf8_lcase), 'n', cast(1 as bigint))",
      "named_struct('a', named_struct('b', 'a' collate unicode), 'n', 1)" ->
        "named_struct('a', named_struct('b', 'A' collate utf8_lcase), 'n', cast(1 as bigint))",
      "named_struct('a', map('k' collate unicode, 'v'), 'n', 1)" ->
        "named_struct('a', map('k' collate utf8_lcase, 'v'), 'n', cast(1 as bigint))")

    Seq("false", "true").foreach { ansi =>
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> ansi,
          SQLConf.ALLOW_COLLATIONS_IN_MAP_KEYS.key -> "true") {
        explicitConflicts.foreach { case (first, second) =>
          Seq((first, second), (second, first)).foreach { case (left, right) =>
            assertExplicitMismatch(sql(s"SELECT coalesce($left, $right)"))
            assertExplicitMismatch(sql(s"SELECT array($left, $right)"))
          }
        }
        val (first, second) = explicitConflicts.head
        Seq((first, second), (second, first)).foreach { case (left, right) =>
          assertExplicitMismatch(sql(s"SELECT $left = $right"))
        }

        // Both sides have an implicit collation, which are different.
        val implicitConflicts = Seq(
          "named_struct('a', array(c1))" -> "named_struct('a', array(c2))",
          "named_struct('a', array(c1), 'n', 1)" ->
            "named_struct('a', array(c2), 'n', cast(1 as bigint))",
          "named_struct('a', named_struct('b', c1), 'n', 1)" ->
            "named_struct('a', named_struct('b', c2), 'n', cast(1 as bigint))")
        implicitConflicts.foreach { case (first, second) =>
          Seq((first, second), (second, first)).foreach { case (left, right) =>
            assertIndeterminateCollation(sql(
              s"""
                 |SELECT $left = $right
                 |FROM VALUES ('a' collate unicode, 'b' collate utf8_lcase) AS t(c1, c2)
                 |""".stripMargin))
          }
        }
      }
    }
  }

  test("coercing a struct field that is a string in one operand only fails in both orders") {
    Seq("false", "true").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        val left = "struct('a' collate utf8_lcase, 1)"
        val right = "struct('a', '2')"
        Seq((left, right), (right, left)).foreach { case (first, second) =>
          assertThrowsError(
            sql(s"SELECT array($first, $second)"), "DATATYPE_MISMATCH.DATA_DIFF_TYPES")
        }

        val coalesceLeft = "named_struct('s', 'a' collate utf8_lcase, 'x', 1)"
        val coalesceRight = "named_struct('s', 'A', 'x', 'q')"
        Seq((coalesceLeft, coalesceRight), (coalesceRight, coalesceLeft)).foreach {
          case (first, second) =>
            assertDataTypeMismatch(sql(s"SELECT coalesce($first, $second)"))
        }
      }
    }

    Seq("false", "true").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        val withString = "named_struct('a', 'x', 'b', 'p')"
        val withInt = "named_struct('a', 1, 'b', 'q' collate utf8_lcase)"
        val withNull = "named_struct('a', NULL, 'b', 'q' collate utf8_lcase)"
        // A string field paired with a NULL field is not merged in either operand order.
        Seq((withString, withNull), (withNull, withString)).foreach { case (first, second) =>
          assertDataTypeMismatch(sql(s"SELECT coalesce($first, $second)"))
        }
        if (ansi == "false") {
          // A string field paired with an INT field is not merged in either operand order.
          Seq((withString, withInt), (withInt, withString)).foreach { case (first, second) =>
            assertDataTypeMismatch(sql(s"SELECT coalesce($first, $second)"))
          }
        }
      }
    }
  }

  test("coercing a CHAR field with an explicit collation pads the value in both orders") {
    val charStruct = "named_struct('s', cast('a' as char(2)), 'n', 1)"
    val collatedStruct = "named_struct('s', 'A' collate utf8_lcase, 'n', cast(1 as bigint))"

    Seq("false", "true").foreach { ansi =>
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> ansi,
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
          SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
        Seq(
          (charStruct, collatedStruct, Seq(Row("a ", 1L), Row("A", 1L))),
          (collatedStruct, charStruct, Seq(Row("A", 1L), Row("a ", 1L)))
        ).foreach { case (left, right, expectedElements) =>
          val query = sql(s"SELECT array($left, $right)")
          val element = query.schema.head.dataType.asInstanceOf[ArrayType]
            .elementType.asInstanceOf[StructType]
          assert(element.fields.head.dataType.asInstanceOf[StringType].collationName ===
            "UTF8_LCASE")
          assert(element.fields(1).dataType === LongType)
          checkAnswer(query, Row(expectedElements))
        }
      }
    }
  }

  test("coercing nested CHAR and VARCHAR values with the same collation keeps the longer length") {
    val tableName = "char_varchar_tbl"
    Seq("false", "true").foreach { ansi =>
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> ansi,
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
          SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
        withTable(tableName) {
          sql(s"""
               |CREATE TABLE $tableName (
               |  c CHAR(2) COLLATE UTF8_LCASE,
               |  d VARCHAR(4) COLLATE UTF8_LCASE)
               |USING $dataSource
               |""".stripMargin)
          sql(s"INSERT INTO $tableName VALUES ('ab', 'abcd')")

          // The four character value of d must not be cast to the CHAR(2) of c.
          val charArray = "named_struct('a', array(c))"
          val varcharArray = "named_struct('a', array(d))"
          Seq((charArray, varcharArray, Seq(Row(Seq("ab")), Row(Seq("abcd")))),
            (varcharArray, charArray, Seq(Row(Seq("abcd")), Row(Seq("ab"))))).foreach {
            case (left, right, expectedElements) =>
              val query = sql(s"SELECT array($left, $right) FROM $tableName")
              val element = query.schema.head.dataType.asInstanceOf[ArrayType]
                .elementType.asInstanceOf[StructType]
              val valueType = element.fields.head.dataType.asInstanceOf[ArrayType].elementType
              assertStringType(valueType, "UTF8_LCASE", MaxLength(4))
              checkAnswer(query, Row(expectedElements))
          }
        }
      }
    }
  }

  test("coercing CHAR and VARCHAR with the same collation casts a struct or map once") {
    val tableName = "char_varchar_cast_tbl"
    Seq("false", "true").foreach { ansi =>
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> ansi,
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true",
          SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "true") {
        withTable(tableName) {
          sql(s"""
               |CREATE TABLE $tableName (
               |  c CHAR(2) COLLATE UTF8_LCASE,
               |  d VARCHAR(4) COLLATE UTF8_LCASE,
               |  i INT,
               |  mc MAP<INT, CHAR(2) COLLATE UTF8_LCASE>,
               |  md MAP<BIGINT, VARCHAR(4) COLLATE UTF8_LCASE>)
               |USING $dataSource
               |""".stripMargin)
          sql(s"INSERT INTO $tableName SELECT 'ab', 'abcd', 1, map(1, 'ab'), map(1L, 'abcd')")

          val narrowStruct = "named_struct('s', c, 'n', i)"
          val wideStruct = "named_struct('s', d, 'n', cast(i as bigint))"
          Seq((narrowStruct, wideStruct), (wideStruct, narrowStruct)).foreach {
            case (left, right) =>
              val query = sql(s"SELECT coalesce($left, $right) FROM $tableName")
              val resultType = query.schema.head.dataType.asInstanceOf[StructType]
              assertStringType(resultType.fields.head.dataType, "UTF8_LCASE", MaxLength(4))
              assert(resultType.fields(1).dataType === LongType)
              // Collation coercion must not add a cast that type coercion then casts again.
              val casts = analyzedCasts(query)(_.isInstanceOf[StructType])
              assert(casts.length === 1)
              assert(!casts.head.child.isInstanceOf[Cast])
              assert(DataType.equalsIgnoreNullability(casts.head.dataType, resultType))
          }

          Seq(("mc", "md"), ("md", "mc")).foreach { case (left, right) =>
            val query = sql(s"SELECT coalesce($left, $right) FROM $tableName")
            val resultType = query.schema.head.dataType.asInstanceOf[MapType]
            assert(resultType.keyType === LongType)
            assertStringType(resultType.valueType, "UTF8_LCASE", MaxLength(4))
            val casts = analyzedCasts(query)(_.isInstanceOf[MapType])
            assert(casts.length === 1)
            assert(!casts.head.child.isInstanceOf[Cast])
            assert(DataType.equalsIgnoreNullability(casts.head.dataType, resultType))
          }
        }
      }
    }
  }

  testFixedPointAndSinglePass("coercing MAP columns with differing key types and collations") {
    val tableName = "map_collation_tbl"
    val mapType = MapType(LongType, StringType("UTF8_LCASE"))
    val nullMap = "CAST(NULL AS MAP<BIGINT, STRING>)"
    withTable(tableName) {
      sql(s"CREATE TABLE $tableName (m MAP<INT, STRING COLLATE UTF8_LCASE>) USING $dataSource")
      sql(s"INSERT INTO $tableName SELECT map(1, 'a')")

      Seq("false", "true").foreach { ansi =>
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
          // Top level MAP.
          Seq(("m", nullMap), (nullMap, "m")).foreach { case (left, right) =>
            val query = sql(s"SELECT coalesce($left, $right) FROM $tableName")
            assertQuerySchema(query, mapType)
            checkAnswer(query, Row(Map(1L -> "a")))
          }

          // MAP in an ARRAY.
          val arrayNullMap = "CAST(NULL AS ARRAY<MAP<BIGINT, STRING>>)"
          Seq(("array(m)", arrayNullMap), (arrayNullMap, "array(m)")).foreach {
            case (left, right) =>
              val query = sql(s"SELECT coalesce($left, $right) FROM $tableName")
              assertQuerySchema(query, ArrayType(mapType))
              checkAnswer(query, Row(Seq(Map(1L -> "a"))))
          }

          // MAP in a STRUCT field.
          val structNullMap = "CAST(NULL AS STRUCT<m: MAP<BIGINT, STRING>>)"
          Seq(("named_struct('m', m)", structNullMap),
            (structNullMap, "named_struct('m', m)")).foreach { case (left, right) =>
            val query = sql(s"SELECT coalesce($left, $right) FROM $tableName")
            assertQuerySchema(query, StructType(Seq(StructField("m", mapType))))
            checkAnswer(query, Row(Row(Map(1L -> "a"))))
          }
        }
      }
    }
  }

  test("coercing MAP columns with differing value types in both orders") {
    val nullMap = "CAST(NULL AS MAP<STRING, BIGINT>)"
    val expectedType = MapType(StringType("UTF8_LCASE"), LongType)
    Seq("false", "true").foreach { ansi =>
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> ansi,
          SQLConf.ALLOW_COLLATIONS_IN_MAP_KEYS.key -> "true") {
        Seq(("m", nullMap), (nullMap, "m")).foreach { case (left, right) =>
          val query = sql(
            s"SELECT coalesce($left, $right) FROM (SELECT map('a' collate utf8_lcase, 1) AS m)")
          assertQuerySchema(query, expectedType)
          checkAnswer(query, Row(Map("a" -> 1L)))
        }
      }
    }
  }

  private def withSessionVariable(name: String, value: String, collation: Option[String] = None)(
      body: => Unit): Unit = {
    sql(s"DECLARE $name = '$value'" + collation.map(c => s" COLLATE $c").getOrElse(""))
    try {
      body
    } finally {
      sql(s"DROP TEMPORARY VARIABLE $name")
    }
  }
}
